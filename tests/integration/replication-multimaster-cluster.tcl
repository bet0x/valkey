# Multi-master between two clusters (multi-master-peers). See val-specs/specs/008-cluster-mode.md.

# Return 1 if the cluster client gets value<i> for each key <prefix><i>, i < count.
proc mm_cluster_has_keys {cluster prefix value count} {
    for {set i 0} {$i < $count} {incr i} {
        if {[$cluster get "$prefix$i"] ne "$value$i"} { return 0 }
    }
    return 1
}

start_server {tags {"repl external:skip"}} {
    test "MM cluster: multi-master-peers needs cluster mode" {
        catch {r CONFIG SET multi-master-peers 127.0.0.1:7000} err
        assert_match "*requires cluster-enabled yes*" $err
    }
}

# Same layout: A0-B0, A1-B1 and A2-B2 own the same slots. R 3 replicates R 0, R 7 replicates R 4.
mm_start_two_clusters 3 1 3 1 {tags {"repl external:skip cluster"}} {
    set ca [valkey_cluster 127.0.0.1:[srv 0 port]]
    set cb [valkey_cluster 127.0.0.1:[srv -4 port]]

    test "MM cluster: multi-master-peers must be a list of host:port" {
        catch {R 0 CONFIG SET multi-master-peers "127.0.0.1"} err
        assert_match "*list of <host>:<port>*" $err
    }

    test "MM cluster: each primary has one link, to the owner of its slots in the peer cluster" {
        foreach i {0 1 2 4 5 6} {
            set info [R $i INFO replication]
            assert_match "*mm_cluster_peer0:*state=ok,primaries=3,slots=16384,links=1,*" $info
            assert_equal 1 [getInfoProperty $info multi_master]
        }
    }

    test "MM cluster: a replica in a cluster is a plain replica" {
        foreach i {3 7} {
            assert_equal 0 [s -$i multi_master]
            assert_equal 0 [s -$i upstream_runtime_entries]
            assert_equal slave [lindex [R $i ROLE] 0]
        }
    }

    test "MM cluster: writes in each cluster reach the other cluster" {
        for {set i 0} {$i < 300} {incr i} {
            $ca set "a:$i" "va$i"
            $cb set "b:$i" "vb$i"
        }
        wait_for_condition 100 100 {
            [mm_cluster_has_keys $cb a: va 300] && [mm_cluster_has_keys $ca b: vb 300]
        } else {
            fail "the writes of one cluster did not reach the other cluster"
        }
    }

    test "MM cluster: the primaries of each shard pair have the same data" {
        wait_for_condition 100 100 {
            [R 0 DEBUG DIGEST] eq [R 4 DEBUG DIGEST] && [R 1 DEBUG DIGEST] eq [R 5 DEBUG DIGEST] &&
            [R 2 DEBUG DIGEST] eq [R 6 DEBUG DIGEST]
        } else {
            fail "the shard pairs have different data"
        }
    }

    test "MM cluster: a replica gets the frames of the peer cluster from its primary" {
        wait_for_condition 100 100 {
            [R 3 DEBUG DIGEST] eq [R 0 DEBUG DIGEST] && [R 7 DEBUG DIGEST] eq [R 4 DEBUG DIGEST]
        } else {
            fail "a replica does not have the data of its primary"
        }
    }

    test "MM cluster: LWW for a key that both clusters write" {
        $ca set lww fromA
        after 5
        $cb set lww fromB
        wait_for_condition 100 50 {
            [$ca get lww] eq "fromB" && [$cb get lww] eq "fromB"
        } else {
            fail "the clusters did not keep the newer write"
        }
    }

    test "MM cluster: FLUSHALL on a primary flushes only its slots in the peer cluster" {
        set size5 [R 5 DBSIZE]
        set size6 [R 6 DBSIZE]
        assert {[R 4 DBSIZE] > 0 && $size5 > 0 && $size6 > 0}
        R 0 FLUSHALL
        wait_for_condition 100 100 {
            [R 4 DBSIZE] == 0 && [R 7 DBSIZE] == 0
        } else {
            fail "the flush did not reach the peer shard"
        }
        assert_equal $size5 [R 5 DBSIZE]
        assert_equal $size6 [R 6 DBSIZE]
        $cb set "a:0" "after-flush"
        wait_for_condition 100 50 {
            [$ca get "a:0"] eq "after-flush"
        } else {
            fail "a write after the flush did not reach the cluster of the flush"
        }
    }

    test "MM cluster: after a failover the new primary is active and the old primary is not" {
        R 3 CLUSTER FAILOVER
        wait_for_condition 100 100 {
            [lindex [R 3 ROLE] 0] eq "master" && [s -3 multi_master] == 1 && [lindex [R 0 ROLE] 0] eq "slave" &&
            [s 0 multi_master] == 0
        } else {
            fail "the failover did not change the multi-master state"
        }
        wait_for_condition 100 100 {
            [mm_cluster_peers_ready 3 1] && [s 0 upstream_runtime_entries] == 0
        } else {
            fail "the new primary has no link to the peer cluster"
        }
        for {set i 0} {$i < 100} {incr i} {
            $ca set "f:$i" "vf$i"
        }
        wait_for_condition 100 100 {
            [mm_cluster_has_keys $cb f: vf 100]
        } else {
            fail "the writes after the failover did not reach the peer cluster"
        }
    }

    $ca close
    $cb close
}

# Different layouts: A0 0-5461, A1 5462-10922, A2 10923-16383; B0 0-8191, B1 8192-16383.
mm_start_two_clusters 3 0 2 0 {tags {"repl external:skip cluster"}} {
    set ca [valkey_cluster 127.0.0.1:[srv 0 port]]
    set cb [valkey_cluster 127.0.0.1:[srv -3 port]]

    test "MM cluster: a primary has a link to each owner of its slots in the peer cluster" {
        foreach {i links} {0 1 1 2 2 1 3 2 4 2} {
            assert_match "*mm_cluster_peer0:*state=ok,primaries=*,slots=16384,links=$links,*" [R $i INFO replication]
        }
    }

    test "MM cluster: writes go to the owner of their slot in the peer cluster" {
        for {set i 0} {$i < 300} {incr i} {
            $ca set "a:$i" "va$i"
            $cb set "b:$i" "vb$i"
        }
        wait_for_condition 100 100 {
            [mm_cluster_has_keys $cb a: va 300] && [mm_cluster_has_keys $ca b: vb 300]
        } else {
            fail "the writes of one cluster did not reach the other cluster"
        }
        assert_equal 0 [s 0 mm_cluster_moved_frames]
        assert_equal 0 [s -3 mm_cluster_moved_rejected]
    }

    test "MM cluster: a script with keys of two peer nodes goes to each node as one part" {
        set k1 [mm_key_in_slot s1: 6000]
        set k2 [mm_key_in_slot s2: 9000]
        R 1 EVAL "#!lua flags=allow-cross-slot-keys\nserver.call('set', KEYS\[1\], 'x1')\nserver.call('set', ARGV\[1\], 'x2')" 1 $k1 $k2
        wait_for_condition 100 50 {
            [$cb get $k1] eq "x1" && [$cb get $k2] eq "x2"
        } else {
            fail "the parts of the script did not reach the peer nodes"
        }
    }

    test "MM cluster: the cluster refuses one command with keys of two slots, also in a script" {
        set k1 [mm_key_in_slot m1: 6001]
        set k2 [mm_key_in_slot m2: 9001]
        catch {R 1 EVAL "#!lua flags=allow-cross-slot-keys\nserver.call('mset', KEYS\[1\], 'y1', ARGV\[1\], 'y2')" 1 $k1 $k2} err
        assert_match "*non local key*" $err
        assert_equal 0 [R 1 EXISTS $k1]
        assert_equal 0 [R 1 EXISTS $k2]
    }

    test "MM cluster: FLUSHALL on a primary flushes only its slots in the peer cluster" {
        R 1 FLUSHALL
        set inside 0
        set outside 0
        wait_for_condition 100 100 {
            [R 3 CLUSTER COUNTKEYSINSLOT 6000] == 0 && [R 4 CLUSTER COUNTKEYSINSLOT 9000] == 0
        } else {
            fail "the flush did not reach the peer cluster"
        }
        for {set i 0} {$i < 300} {incr i} {
            foreach {prefix value} {a: va b: vb} {
                set slot [::valkey_cluster::hash "$prefix$i"]
                set expected [expr {$slot >= 5462 && $slot <= 10922 ? "" : "$value$i"}]
                if {$expected eq ""} { incr inside } else { incr outside }
                assert_equal $expected [$ca get "$prefix$i"]
                wait_for_condition 50 50 {
                    [$cb get "$prefix$i"] eq $expected
                } else {
                    fail "key $prefix$i in slot $slot: [$cb get $prefix$i], not '$expected'"
                }
            }
        }
        assert {$inside > 0 && $outside > 0}
    }

    test "MM cluster: a frame for a slot that moved in the peer cluster goes to the new owner (-MMMOVED)" {
        for {set i 0} {$i < 5} {incr i} {
            R $i CONFIG SET multi-master-peers-map-interval 3600
        }
        set slot 300
        while {[R 3 CLUSTER COUNTKEYSINSLOT $slot] != 0} { incr slot }
        set b0 [R 3 CLUSTER MYID]
        set b1 [R 4 CLUSTER MYID]
        R 4 CLUSTER SETSLOT $slot IMPORTING $b0
        R 3 CLUSTER SETSLOT $slot MIGRATING $b1
        R 4 CLUSTER SETSLOT $slot NODE $b1
        R 3 CLUSTER SETSLOT $slot NODE $b1
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2]
        } else {
            fail "cluster B did not agree on the new owner"
        }
        set key [mm_key_in_slot moved: $slot]
        $ca set $key moved-value
        wait_for_condition 100 50 {
            [R 4 GET $key] eq "moved-value"
        } else {
            fail "the frame did not reach the new owner"
        }
        assert {[s -3 mm_cluster_moved_rejected] >= 1}
        assert {[s 0 mm_cluster_moved_frames] >= 1}
        assert_match "*mm_cluster_peer0:*links=2,waiting_frames=0,*" [R 0 INFO replication]
        $ca set $key moved-again
        wait_for_condition 100 50 {
            [R 4 GET $key] eq "moved-again"
        } else {
            fail "the next frame did not go to the new owner"
        }
    }

    test "MM cluster: a moved frame is not a copy at a node with newer frames of its origin (REPLCONF mm-moved)" {
        set slot 6100
        while {[R 3 CLUSTER COUNTKEYSINSLOT $slot] != 0} { incr slot }
        set b0 [R 3 CLUSTER MYID]
        set b1 [R 4 CLUSTER MYID]
        R 4 CLUSTER SETSLOT $slot IMPORTING $b0
        R 3 CLUSTER SETSLOT $slot MIGRATING $b1
        R 4 CLUSTER SETSLOT $slot NODE $b1
        R 3 CLUSTER SETSLOT $slot NODE $b1
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2]
        } else {
            fail "cluster B did not agree on the new owner"
        }
        set moved_before [s -1 mm_cluster_moved_frames]
        set k1 [mm_key_in_slot mv1: $slot]
        set k2 [mm_key_in_slot mv2: 9200]
        set rd [valkey_deferring_client -1]
        $rd set $k1 one
        $rd set $k2 two
        assert_equal OK [$rd read]
        assert_equal OK [$rd read]
        $rd close
        wait_for_condition 100 50 {
            [R 4 GET $k1] eq "one" && [R 4 GET $k2] eq "two"
        } else {
            fail "the moved frame was dropped at the new owner"
        }
        assert {[s -1 mm_cluster_moved_frames] > $moved_before}
    }

    test "MM cluster: the queued frames for a peer node stay over a restart (RDB)" {
        set tag [mm_key_in_slot q: 9300]
        exec kill -9 [srv -4 pid]
        wait_for_condition 100 100 {
            [s -1 active_upstream_runtime_links] == 1
        } else {
            fail "the link to the stopped node is still up"
        }
        for {set i 0} {$i < 20} {incr i} {
            R 1 SET "{$tag}:$i" "q$i"
        }
        assert {[s -1 upstream_runtime_replay_pending_frames] >= 20}
        R 1 CONFIG REWRITE
        R 1 SAVE
        restart_server -1 true false
        assert {[s -1 upstream_runtime_replay_pending_frames] >= 20}
        restart_server -4 true false
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2]
        } else {
            fail "cluster B is not ok after the restart"
        }
        wait_for_condition 100 100 {
            [R 4 GET "{$tag}:19"] eq "q19" && [R 4 GET "{$tag}:0"] eq "q0"
        } else {
            fail "the queued frames did not reach the peer node after the restart"
        }
        for {set i 0} {$i < 20} {incr i} {
            assert_equal "q$i" [R 4 GET "{$tag}:$i"]
        }
    }

    test "MM cluster: a seed in the same cluster is refused" {
        set peers [lindex [R 0 CONFIG GET multi-master-peers] 1]
        R 0 CONFIG SET multi-master-peers "127.0.0.1:[srv -1 port]"
        wait_for_log_messages 0 {"*is a node of this cluster*"} 0 100 50
        assert_match "*mm_cluster_peer0:*state=unknown,*links=0,*" [R 0 INFO replication]
        R 0 CONFIG SET multi-master-peers $peers
        wait_for_condition 100 50 {
            [mm_cluster_peers_ready 0 1]
        } else {
            fail "the links did not come back"
        }
    }

    $ca close
    $cb close
}
