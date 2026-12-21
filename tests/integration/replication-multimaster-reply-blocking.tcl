# Multi-master with reply blocking (bio-aof-offload-enabled, appendonly, appendfsync always).

proc mmrb_waiting {r n} {
    wait_for_condition 50 100 {
        [getInfoProperty [$r info debug] reply_blocking_clients_waiting_ack] == $n
    } else {
        fail "the number of held clients is not $n"
    }
}

proc mmrb_held {r} {
    wait_for_condition 50 100 {
        [getInfoProperty [$r info debug] reply_blocking_clients_waiting_ack] >= 1
    } else {
        fail "no client is held"
    }
}

proc mmrb_reader {level key} {
    set rd [valkey_deferring_client $level]
    $rd select 9
    assert_equal OK [$rd read]
    $rd get $key
    return $rd
}

proc mmrb_no_reply {rd} {
    set fd [$rd channel]
    fconfigure $fd -blocking 0
    set early [read $fd]
    fconfigure $fd -blocking 1
    assert_equal "" $early
}

proc mmrb_aof_has {r text} {
    set dir [lindex [$r config get dir] 1]
    foreach f [glob -nocomplain [file join $dir appendonlydir *.incr.aof] [file join $dir appendonlydir *.base.*]] {
        set fh [open $f r]
        fconfigure $fh -translation binary
        set data [read $fh]
        close $fh
        if {[string first $text $data] >= 0} { return 1 }
    }
    return 0
}

proc mmrb_peer {level} {
    set peer [valkey_deferring_client $level]
    $peer replconf capa rreplay-peer
    assert_equal OK [$peer read]
    $peer replconf uuid 1111111111111111111111111111111111111111
    assert_equal OK [$peer read]
    return $peer
}

set mmrb_overrides {save {} appendonly yes appendfsync always bio-aof-offload-enabled yes active-replica yes multi-master yes replica-read-only no}

start_server [list tags {"repl external:skip"} overrides $mmrb_overrides] {
    set a [srv 0 client]

    test "MM reply blocking: a node without an upstream holds the replies (on)" {
        assert_equal on [s mm_aof_reply_blocking]
    }

    test "MM reply blocking: the ACK of a frame on a peer link waits until the frame is on disk" {
        set peer [mmrb_peer 0]
        $a debug reply-blocking-pause aof
        set ts [clock microseconds]
        $peer rreplay 2222222222222222222222222222222222222222 9 9001 $ts set mmrb:k1 v1
        mmrb_waiting $a 1
        mmrb_no_reply $peer
        $a debug reply-blocking-resume aof
        $a ping
        assert_equal 9001 [$peer read]
        $a select 9
        assert_equal v1 [$a get mmrb:k1]
        $peer close
    }

    test "MM reply blocking: the ACK of a stale frame waits for the newer local write" {
        set peer [mmrb_peer 0]
        set wr [valkey_deferring_client 0]
        $wr select 9
        assert_equal OK [$wr read]
        set old [clock microseconds]
        after 2
        $a debug reply-blocking-pause aof
        $wr set mmrb:k2 local
        mmrb_waiting $a 1
        $peer rreplay 2222222222222222222222222222222222222222 9 9002 $old set mmrb:k2 old
        mmrb_waiting $a 2
        mmrb_no_reply $peer
        mmrb_no_reply $wr
        $a debug reply-blocking-resume aof
        $a ping
        assert_equal 9002 [$peer read]
        assert_equal OK [$wr read]
        assert_equal local [$a get mmrb:k2]
        $peer close
        $wr close
    }

    test "MM reply blocking: the ACK of a copy of a frame waits until the first copy is on disk" {
        set p1 [mmrb_peer 0]
        set p2 [valkey_deferring_client 0]
        $p2 replconf capa rreplay-peer
        assert_equal OK [$p2 read]
        $p2 replconf uuid 3333333333333333333333333333333333333333
        assert_equal OK [$p2 read]
        $a debug reply-blocking-pause aof
        set ts [clock microseconds]
        $p1 rreplay 2222222222222222222222222222222222222222 9 9020 $ts set mmrb:copy c1
        mmrb_waiting $a 1
        $p2 rreplay 2222222222222222222222222222222222222222 9 9020 $ts set mmrb:copy c1
        mmrb_waiting $a 2
        mmrb_no_reply $p2
        $a debug reply-blocking-resume aof
        $a ping
        assert_equal 9020 [$p1 read]
        assert_equal 9020 [$p2 read]
        $p1 close
        $p2 close
    }

    test "MM reply blocking: pipelined frames on a peer link get their ACKs in order after the fsync" {
        set peer [mmrb_peer 0]
        $a debug reply-blocking-pause aof
        set ts [clock microseconds]
        $peer rreplay 2222222222222222222222222222222222222222 9 9003 $ts set mmrb:k3 v3
        $peer rreplay 2222222222222222222222222222222222222222 9 9004 [expr {$ts + 1}] set mmrb:k4 v4
        mmrb_waiting $a 1
        mmrb_no_reply $peer
        $a debug reply-blocking-resume aof
        $a ping
        assert_equal 9003 [$peer read]
        assert_equal 9004 [$peer read]
        $peer close
    }

    test "MM reply blocking: an AOF that the offloaded flush wrote loads with the same MVCC state" {
        for {set i 0} {$i < 50} {incr i} {
            $a set mmrb:aof:$i $i
            $a hset mmrb:h:[expr {$i % 5}] f$i $i
        }
        $a del mmrb:aof:3
        set digest [s mm_digest]
        set entries [s mvcc_key_clock_entries]
        $a debug loadaof
        assert_equal $digest [s mm_digest]
        assert_equal $entries [s mvcc_key_clock_entries]
    }

    start_server [list overrides $mmrb_overrides] {
        set b [srv 0 client]
        set a_host [srv -1 host]
        set a_port [srv -1 port]

        test "MM reply blocking: a held write stays held when the node adds an upstream, and gets its reply after the fsync" {
            assert_equal on [s mm_aof_reply_blocking]
            $b select 9
            set wr [valkey_deferring_client 0]
            $wr select 9
            assert_equal OK [$wr read]
            $b debug reply-blocking-pause aof
            $wr set mmrb:held h
            mmrb_waiting $b 1
            mmrb_no_reply $wr
            $b replicaof add $a_host $a_port
            wait_for_condition 100 100 {
                [s master_link_status] eq {up}
            } else {
                fail "the link did not come up"
            }
            assert_equal on [s mm_aof_reply_blocking]
            mmrb_no_reply $wr
            $b debug reply-blocking-resume aof
            $b ping
            assert_equal OK [$wr read]
            assert_equal 1 [mmrb_aof_has $b mmrb:held]
            assert_equal h [$b get mmrb:held]
            $wr close
            assert_equal 0 [getInfoProperty [$b info debug] reply_blocking_clients_disconnected_before_unblocking]
        }

        test "MM reply blocking: the frames of a node wait in its queue until the upstream has them on disk" {
            wait_for_condition 100 100 {
                [s master_link_status] eq {up} && [s mm_pending_frames] == 0 && [s active_upstream_runtime_links] == 1
            } else {
                fail "the link did not come up"
            }
            $b select 9
            $b set mmrb:b0 x
            wait_for_condition 100 100 {
                [s mm_pending_frames] == 0
            } else {
                fail "the first frame was not acknowledged"
            }
            set acks [s upstream_runtime_replay_ack_frames]
            $a debug reply-blocking-pause aof
            $b set mmrb:b1 y
            mmrb_waiting $a 1
            after 300
            assert_equal 1 [s mm_pending_frames]
            assert_equal $acks [s upstream_runtime_replay_ack_frames]
            $a debug reply-blocking-resume aof
            $a ping
            wait_for_condition 100 100 {
                [s mm_pending_frames] == 0 && [s upstream_runtime_replay_ack_frames] == $acks + 1
            } else {
                fail "the frame was not acknowledged after the fsync"
            }
            assert_equal y [$a get mmrb:b1]
        }

        test "MM reply blocking: a node with an upstream holds a write and the reads of its key until the offloaded AOF write is on disk" {
            assert_equal on [s mm_aof_reply_blocking]
            set flushes [s mm_aof_offloaded_flushes]
            set wr [valkey_deferring_client 0]
            $wr select 9
            assert_equal OK [$wr read]
            $b set mmrb:up:other o
            $b debug reply-blocking-pause aof
            $wr set mmrb:up:k1 v1
            mmrb_held $b
            mmrb_no_reply $wr
            set rd [mmrb_reader 0 mmrb:up:k1]
            after 100
            mmrb_no_reply $rd
            assert_equal o [$b get mmrb:up:other]
            assert_morethan [s mm_aof_offloaded_flushes] $flushes
            assert_equal "" [$a get mmrb:up:k1]
            $b debug reply-blocking-resume aof
            $b ping
            assert_equal OK [$wr read]
            assert_equal v1 [$rd read]
            assert_equal 1 [mmrb_aof_has $b mmrb:up:k1]
            wait_for_condition 100 100 {
                [$a get mmrb:up:k1] eq {v1}
            } else {
                fail "the frame did not reach the upstream after the fsync"
            }
            $wr close
            $rd close
        }

        test "MM reply blocking: a key that is not on disk stays held over a PSYNC with the upstream" {
            set wr [valkey_deferring_client 0]
            $wr select 9
            assert_equal OK [$wr read]
            set partial [s -1 sync_partial_ok]
            $b debug reply-blocking-pause aof
            $wr set mmrb:ps:k p
            mmrb_held $b
            $b client kill type master
            wait_for_condition 100 100 {
                [s master_link_status] eq {up} && [s -1 sync_partial_ok] > $partial
            } else {
                fail "no PSYNC with the upstream"
            }
            set rd [mmrb_reader 0 mmrb:ps:k]
            after 100
            mmrb_no_reply $wr
            mmrb_no_reply $rd
            $b debug reply-blocking-resume aof
            $b ping
            assert_equal OK [$wr read]
            assert_equal p [$rd read]
            $wr close
            $rd close
        }

        test "MM reply blocking: a held write and its key stay held over a full sync with merge" {
            set wr [valkey_deferring_client 0]
            $wr select 9
            assert_equal OK [$wr read]
            set full [s -1 sync_full]
            $b debug reply-blocking-pause aof
            $wr set mmrb:fs:k f
            mmrb_held $b
            $a debug change-repl-id
            $b client kill type master
            $a set mmrb:fs:a a
            wait_for_condition 100 100 {
                [s master_link_status] eq {up} && [s -1 sync_full] > $full
            } else {
                fail "no full sync with the upstream"
            }
            set rd [mmrb_reader 0 mmrb:fs:k]
            after 100
            mmrb_no_reply $wr
            mmrb_no_reply $rd
            assert_equal on [s mm_aof_reply_blocking]
            $b debug reply-blocking-resume aof
            $b ping
            assert_equal OK [$wr read]
            assert_equal f [$rd read]
            wait_for_condition 100 100 {
                [s aof_rewrite_in_progress] == 0 && [s aof_rewrite_scheduled] == 0 && [$b get mmrb:fs:a] eq {a}
            } else {
                fail "the merge is not on disk"
            }
            assert_equal 0 [getInfoProperty [$b info debug] reply_blocking_clients_disconnected_before_unblocking]
            $wr close
            $rd close
        }

        test "MM reply blocking: writes on both nodes converge" {
            $a replicaof add [srv 0 host] [srv 0 port]
            wait_for_condition 100 100 {
                [s -1 master_link_status] eq {up} && [$a get mmrb:held] eq {h}
            } else {
                fail "the link in the other direction did not come up"
            }
            for {set i 0} {$i < 200} {incr i} {
                $a set mmrb:c:$i a$i
                $b set mmrb:c:$i b$i
                $a lpush mmrb:l a$i
                $b rpush mmrb:l b$i
            }
            wait_for_condition 100 100 {
                [dataset_digest $a] eq [dataset_digest $b] && [s mm_pending_frames] == 0
            } else {
                fail "the nodes did not converge"
            }
            assert_equal 400 [$a llen mmrb:l]
        }

        test "MM reply blocking: a node with an upstream that turns multi-master off writes the AOF and sends its held replies" {
            set wr [valkey_deferring_client 0]
            $wr select 9
            assert_equal OK [$wr read]
            $b debug reply-blocking-pause aof
            $wr set mmrb:off:k o
            mmrb_held $b
            mmrb_no_reply $wr
            $b config set multi-master no
            assert_equal sync [s mm_aof_reply_blocking]
            assert_equal OK [$wr read]
            assert_equal 1 [mmrb_aof_has $b mmrb:off:k]
            assert_equal 0 [getInfoProperty [$b info debug] reply_blocking_clients_waiting_ack]
            $b debug reply-blocking-resume aof
            $b config set multi-master yes
            assert_equal on [s mm_aof_reply_blocking]
            $wr close
        }
    }
}

# Two clusters of a primary and a replica each (A: R0 and R1, B: R2 and R3) with reply blocking on all nodes.
mm_start_two_clusters 1 1 1 1 {tags {"repl external:skip cluster"}} {
    set ca [valkey_cluster 127.0.0.1:[srv 0 port]]
    set cb [valkey_cluster 127.0.0.1:[srv -2 port]]

    test "MM cluster reply blocking: two clusters with data merge at the first contact" {
        foreach i {0 1 2 3} {
            R $i CONFIG SET appendonly yes
            R $i CONFIG SET appendfsync always
            R $i CONFIG SET bio-aof-offload-enabled yes
        }
        foreach i {0 1 2 3} {
            wait_for_condition 100 100 {
                [s -$i aof_rewrite_in_progress] == 0 && [s -$i aof_rewrite_scheduled] == 0 && [s -$i aof_enabled] == 1
            } else {
                fail "the AOF of node $i is not on"
            }
        }
        assert_equal on [s 0 mm_aof_reply_blocking]
        assert_equal on [s -2 mm_aof_reply_blocking]
        assert_equal sync [s -1 mm_aof_reply_blocking]
        assert_equal sync [s -3 mm_aof_reply_blocking]
        for {set i 0} {$i < 100} {incr i} {
            $ca set "a:$i" "va$i"
            $cb set "b:$i" "vb$i"
        }
        $ca set both fromA
        after 5
        $cb set both fromB
        R 2 CONFIG SET rdb-key-save-delay 20000
        set merges [s -2 mm_cluster_merges]
        set keys_b [R 3 DBSIZE]
        mm_two_clusters_connect 1 1 1 1
        wait_for_condition 200 50 {
            [s -2 mm_cluster_merges] > $merges && [s -2 aof_rewrite_in_progress] == 1
        } else {
            fail "no merge and AOF rewrite on B"
        }
        assert_equal $keys_b [R 3 DBSIZE]
        R 2 CONFIG SET rdb-key-save-delay 0
        set rewrites [s -2 aof_rewrites]
        set rd [valkey_deferring_client -2]
        $rd get a:7
        wait_for_condition 50 100 {
            [getInfoProperty [R 2 INFO debug] reply_blocking_clients_waiting_ack] >= 1
        } else {
            fail "the read of a merged key was not held"
        }
        mmrb_no_reply $rd
        exec kill -9 [exec pgrep -P [srv -2 pid]]
        wait_for_condition 200 100 {
            [s -2 aof_rewrites] > $rewrites && [s -2 aof_rewrite_in_progress] == 0 &&
            [s -2 aof_last_bgrewrite_status] eq {ok}
        } else {
            fail "no new AOF rewrite after the failed one"
        }
        assert_equal va7 [$rd read]
        $rd close
        wait_for_condition 200 100 {
            [mm_cluster_has_keys $cb a: va 100] && [mm_cluster_has_keys $ca b: vb 100] && [$ca get both] eq "fromB"
        } else {
            fail "the clusters did not merge at the first contact"
        }
        wait_for_condition 100 100 {
            [R 0 DEBUG DIGEST] eq [R 2 DEBUG DIGEST] && [R 1 DEBUG DIGEST] eq [R 0 DEBUG DIGEST] &&
            [R 3 DEBUG DIGEST] eq [R 2 DEBUG DIGEST]
        } else {
            fail "the nodes have different data"
        }
    }

    test "MM cluster reply blocking: the ACK of a frame waits until the peer node has it on disk" {
        $ca set ack:0 x
        wait_for_condition 100 100 {
            [s 0 mm_pending_frames] == 0
        } else {
            fail "the first frame was not acknowledged"
        }
        R 2 DEBUG reply-blocking-pause aof
        $ca set ack:1 y
        wait_for_condition 50 100 {
            [getInfoProperty [R 2 INFO debug] reply_blocking_clients_waiting_ack] == 1
        } else {
            fail "the ACK was not held"
        }
        after 300
        assert_equal 1 [s 0 mm_pending_frames]
        R 2 DEBUG reply-blocking-resume aof
        R 2 PING
        wait_for_condition 100 100 {
            [s 0 mm_pending_frames] == 0
        } else {
            fail "the frame was not acknowledged after the fsync"
        }
        assert_equal y [$cb get ack:1]
    }

    test "MM cluster reply blocking: after a failover the new primary holds the replies and the clusters converge" {
        R 1 CLUSTER FAILOVER
        wait_for_condition 100 100 {
            [lindex [R 1 ROLE] 0] eq "master" && [s -1 multi_master] == 1 && [lindex [R 0 ROLE] 0] eq "slave"
        } else {
            fail "the failover did not complete"
        }
        wait_for_condition 100 100 {
            [mm_cluster_peers_ready 1 1]
        } else {
            fail "the new primary has no link to the peer cluster"
        }
        assert_equal on [s -1 mm_aof_reply_blocking]
        assert_equal sync [s 0 mm_aof_reply_blocking]
        for {set i 0} {$i < 100} {incr i} {
            $ca set "f:$i" "fa$i"
            $cb set "g:$i" "gb$i"
        }
        wait_for_condition 100 100 {
            [mm_cluster_has_keys $cb f: fa 100] && [mm_cluster_has_keys $ca g: gb 100] &&
            [R 1 DEBUG DIGEST] eq [R 2 DEBUG DIGEST] && [R 0 DEBUG DIGEST] eq [R 1 DEBUG DIGEST] &&
            [R 3 DEBUG DIGEST] eq [R 2 DEBUG DIGEST]
        } else {
            fail "the clusters did not converge after the failover: [R 0 DEBUG DIGEST] [R 1 DEBUG DIGEST] [R 2 DEBUG DIGEST] [R 3 DEBUG DIGEST] [R 0 DBSIZE] [R 1 DBSIZE] [R 2 DBSIZE] [R 3 DBSIZE] [s -3 master_link_status]"
        }
        R 2 DEBUG reply-blocking-pause aof
        $ca set ack:2 z
        wait_for_condition 50 100 {
            [getInfoProperty [R 2 INFO debug] reply_blocking_clients_waiting_ack] == 1
        } else {
            fail "the ACK to the new primary was not held"
        }
        assert_equal 1 [s -1 mm_pending_frames]
        R 2 DEBUG reply-blocking-resume aof
        R 2 PING
        wait_for_condition 100 100 {
            [s -1 mm_pending_frames] == 0
        } else {
            fail "the frame of the new primary was not acknowledged"
        }
    }

    $ca close
    $cb close
} 0
