start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
        set a [srv -1 client]
        set ah [srv -1 host]
        set ap [srv -1 port]
        set b [srv 0 client]
        set bh [srv 0 host]
        set bp [srv 0 port]

        test {2-node active-active heals after restart and psync} {
            $b replicaof add $ah $ap
            wait_for_condition 100 100 {
                [s 0 master_link_status] eq {up}
            } else {
                fail "replica link was not established"
            }

            $a select 7
            $b select 7
            $a set x 1
            wait_for_condition 100 100 {
                [$b get x] eq {1}
            } else {
                fail "x did not replicate before restart"
            }

            restart_server 0 true false
            set b [srv 0 client]
            $b config set active-replica yes
            $b config set multi-master yes
            $b config set replica-read-only no
            $b select 7

            $a set y 2
            $b replicaof add $ah $ap
            wait_for_condition 100 100 {
                [s 0 master_link_status] eq {up} &&
                [$b get x] eq {1} &&
                [$b get y] eq {2}
            } else {
                fail "replica did not recover expected dataset after restart"
            }
            wait_for_digest_match [list $a $b]
        }
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
        set a [srv -1 client]
        set ah [srv -1 host]
        set ap [srv -1 port]
        set b [srv 0 client]
        set bh [srv 0 host]
        set bp [srv 0 port]

        test {MM restart: a peer that has all of the stream of a restarted node continues it with a PSYNC} {
            $b replicaof add $ah $ap
            $a replicaof add $bh $bp
            wait_for_condition 100 100 {
                [s -1 master_link_status] eq {up} && [s 0 master_link_status] eq {up}
            } else {
                fail "the links did not come up"
            }
            for {set i 0} {$i < 100} {incr i} {
                $a set a:$i v
                $b set b:$i v
            }
            wait_for_condition 100 100 {
                [status $a slave_repl_offset] == [status $b master_repl_offset]
            } else {
                fail "A did not get all of the stream of B"
            }
            set b_offset [status $b master_repl_offset]
            set b_replid [status $b master_replid]

            restart_server 0 true false 1 save
            set b [srv 0 client]
            assert_equal $b_replid [status $b master_replid2]
            assert_equal [expr {$b_offset + 1}] [status $b second_repl_offset]
            wait_for_condition 100 100 {
                [s -1 master_link_status] eq {up} && [s 0 master_link_status] eq {up}
            } else {
                fail "the links did not come up after the restart"
            }
            assert_equal 1 [status $b sync_partial_ok]
            assert_equal 0 [status $b sync_full]
            $a set after a
            $b set after2 b
            wait_for_digest_match [list $a $b]
            assert_equal 1 [status $b sync_partial_ok]
            assert_equal 0 [status $b sync_full]
        }
    }
}

proc mm_aof_last_incr {r} {
    set dir [file join [lindex [$r config get dir] 1] [lindex [$r config get appenddirname] 1]]
    return [lindex [lsort -dictionary [glob -directory $dir *.incr.aof]] end]
}

proc mm_aof_links_up {a b} {
    wait_for_condition 100 100 {
        [status $a master_link_status] eq {up} && [status $b master_link_status] eq {up}
    } else {
        fail "the links did not come up"
    }
}

foreach preamble {yes no} {
    start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
        start_server [list overrides [list save {} appendonly yes aof-use-rdb-preamble $preamble active-replica yes multi-master yes replica-read-only no]] {
            set a [srv -1 client]
            set ah [srv -1 host]
            set ap [srv -1 port]
            set b [srv 0 client]
            set bh [srv 0 host]
            set bp [srv 0 port]

            test "MM restart: after a clean SHUTDOWN with the AOF (aof-use-rdb-preamble $preamble) a peer continues with a PSYNC and no restart repair runs" {
                $b replicaof add $ah $ap
                $a replicaof add $bh $bp
                mm_aof_links_up $a $b
                for {set i 0} {$i < 100} {incr i} {
                    $a set a:$i v
                    $b set b:$i v
                    $b hset h:$i f $i
                }
                wait_for_condition 100 100 {
                    [status $a slave_repl_offset] == [status $b master_repl_offset]
                } else {
                    fail "A did not get all of the stream of B"
                }
                set b_offset [status $b master_repl_offset]
                set b_replid [status $b master_replid]
                set repairs [count_log_message 0 "queued frames can be lost"]
                set marks [count_log_message 0 "the replay queues and the progress state of the node are restored"]

                restart_server 0 true false
                set b [srv 0 client]
                assert_equal 0 [status $b mm_restart_repair]
                assert_equal [expr {$marks + 1}] [count_log_message 0 "the replay queues and the progress state of the node are restored"]
                assert_equal $repairs [count_log_message 0 "queued frames can be lost"]
                assert_equal $b_replid [status $b master_replid2]
                assert_equal [expr {$b_offset + 1}] [status $b second_repl_offset]
                mm_aof_links_up $a $b
                assert_equal 1 [status $b sync_partial_ok]
                assert_equal 0 [status $b sync_full]
                $a set after a
                $b set after2 b
                wait_for_digest_match [list $a $b]
                assert_equal 0 [status $b mm_restart_repair]
                assert_equal 1 [status $b sync_partial_ok]
            }

            if {$preamble eq {yes}} {
                test {MM restart: a crash after a start from the mark of a clean shutdown in the AOF runs the restart repair} {
                    restart_server 0 true false
                    set b [srv 0 client]
                    set repairs [count_log_message 0 "queued frames can be lost"]
                    exec kill -9 [srv 0 pid]
                    restart_server 0 true false
                    set b [srv 0 client]
                    assert_equal [expr {$repairs + 1}] [count_log_message 0 "queued frames can be lost"]
                    assert_equal 0 [status $b sync_partial_ok]
                    mm_aof_links_up $a $b
                    $a set crash:a a
                    $b set crash:b b
                    wait_for_condition 100 100 {
                        [status $b mm_restart_repair] == 0
                    } else {
                        fail "the restart repair did not complete"
                    }
                    wait_for_digest_match [list $a $b]
                    assert_equal 0 [status $b sync_partial_ok]
                }
            } else {
                test {MM restart: an AOF truncated after the mark of a clean shutdown runs the restart repair} {
                    set repairs [count_log_message 0 "queued frames can be lost"]
                    set f [mm_aof_last_incr $b]
                    set pid [srv 0 pid]
                    catch {$b shutdown}
                    wait_for_condition 100 100 {
                        ![is_alive $pid]
                    } else {
                        fail "B did not stop"
                    }
                    set fd [open $f a]
                    puts -nonewline $fd "*3\r\n\$3\r\nSET\r\n\$4\r\ntorn"
                    close $fd
                    restart_server 0 true false
                    set b [srv 0 client]
                    assert_equal 1 [count_log_message 0 "AOF was truncated after the mark of a clean shutdown"]
                    assert_equal [expr {$repairs + 1}] [count_log_message 0 "queued frames can be lost"]
                    assert_equal 0 [status $b sync_partial_ok]
                    mm_aof_links_up $a $b
                    $a set trunc:a a
                    $b set trunc:b b
                    wait_for_condition 100 100 {
                        [status $b mm_restart_repair] == 0
                    } else {
                        fail "the restart repair did not complete"
                    }
                    wait_for_digest_match [list $a $b]
                    assert_equal 0 [status $b sync_partial_ok]
                }
            }
        }
    }
}

# B (primary A, mvcc-rdb-clock-max-entries 10) gets 21 key clocks of a test peer of A in the stream of A, restarts
# cleanly (kind rdb: SHUTDOWN SAVE; kind aof: an AOF rewrite with an RDB base, then SIGTERM) and continues the stream of
# A with a PSYNC. The save keeps all key clocks, so a stale frame for the key with the oldest clock, that A relays in its
# stream, stays stale on B.
proc mm_psync_cap_case {kind} {
    set A [srv -1 client]
    set B [srv 0 client]
    set p [valkey_client -1]
    $p select 9
    assert_equal OK [$p replconf capa rreplay-peer]
    set origin [format %040d [expr {328000 + [string length $kind]}]]
    set ts [clock microseconds]
    set rid 0
    mm_peer_rreplay $p $origin 9 [incr rid] [expr {$ts + 5000}] SET $kind:old new
    for {set i 0} {$i < 20} {incr i} {
        mm_peer_rreplay $p $origin 9 [incr rid] [expr {$ts + 10000 + $i}] SET $kind:k$i v
    }
    $A incr $kind:sentinel
    wait_for_condition 100 100 {
        [$B get $kind:sentinel] eq [$A get $kind:sentinel] && [status $B slave_repl_offset] == [status $A master_repl_offset]
    } else {
        fail "the frames did not reach B"
    }
    set partial [status $A sync_partial_ok]
    set full [status $A sync_full]
    if {$kind eq {aof}} {
        $B bgrewriteaof
        waitForBgrewriteaof $B
        restart_server 0 true false
    } else {
        restart_server 0 true false 1 save
    }
    set B [srv 0 client]
    $B select 9
    wait_for_condition 100 100 {
        [status $B master_link_status] eq {up} && [status $A master_link_status] eq {up}
    } else {
        fail "the links did not come up after the restart"
    }
    assert_equal [list [expr {$partial + 1}] $full] [list [status $A sync_partial_ok] [status $A sync_full]]
    assert_equal 0 [status $B sync_full]
    set stale [status $A rreplay_stale_relayed]
    mm_peer_rreplay $p $origin 9 [incr rid] [expr {$ts + 1000}] SET $kind:old stale
    $p close
    $A incr $kind:sentinel
    wait_for_condition 100 100 {
        [$B get $kind:sentinel] eq [$A get $kind:sentinel]
    } else {
        fail "the frame did not reach B"
    }
    assert_equal [expr {$stale + 1}] [status $A rreplay_stale_relayed]
    assert_equal {new new} [list [$A get $kind:old] [$B get $kind:old]]
    wait_for_digest_match [list $A $B]
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-rdb-clock-max-entries 10}} {
    set A [srv -1 client]
    set B [srv 0 client]
    set h [srv 0 host]
    $A select 9
    $B select 9
    $B replicaof add $h [srv -1 port]
    $A replicaof add $h [srv 0 port]
    mm_aof_links_up $A $B

    test {MM restart: after a SHUTDOWN SAVE a node continues the stream of its primary with a PSYNC, and its RDB keeps all key clocks} {
        mm_psync_cap_case rdb
    }

    test {MM restart: a crash after a start from the RDB of a clean shutdown runs the restart repair with a full sync with merge} {
        set B [srv 0 client]
        $B select 9
        set repairs [count_log_message 0 "queued frames can be lost"]
        set used [count_log_message 0 "an earlier start of this node already used it"]
        $B set crash:b v
        wait_for_condition 100 100 {
            [$A get crash:b] eq {v}
        } else {
            fail "the write of B did not reach A"
        }
        set partial [status $A sync_partial_ok]
        set full [status $A sync_full]
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set B [srv 0 client]
        $B select 9
        wait_for_condition 100 100 {
            [status $B mm_restart_repair] == 0 && [status $B master_link_status] eq {up}
        } else {
            fail "the restart repair did not complete"
        }
        assert_equal [list $partial 1] [list [status $A sync_partial_ok] [expr {[status $A sync_full] > $full}]]
        assert_equal [expr {$repairs + 1}] [count_log_message 0 "queued frames can be lost"]
        assert_equal [expr {$used + 1}] [count_log_message 0 "an earlier start of this node already used it"]
        assert_equal {v} [$B get crash:b]
        wait_for_digest_match [list $A $B]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes aof-use-rdb-preamble yes active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-rdb-clock-max-entries 10}} {
    set A [srv -1 client]
    set B [srv 0 client]
    set h [srv 0 host]
    $A select 9
    $B select 9
    $B replicaof add $h [srv -1 port]
    $A replicaof add $h [srv 0 port]
    mm_aof_links_up $A $B

    test {MM restart: after a clean SHUTDOWN with the AOF a node continues the stream of its primary with a PSYNC, and the RDB base of its AOF keeps all key clocks} {
        mm_psync_cap_case aof
    }
}
}

proc mm_rs_info {n field} {
    set v [getInfoProperty [$n info multimaster] $field]
    expr {$v eq {} ? 0 : $v}
}

# Wait until each node of nodes has its primary link and all its forward links up, and a write on each node is on
# all nodes.
proc mm_rs_ready {nodes key} {
    wait_for_condition 300 100 {
        [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[status $n master_link_status] eq {up} && [mm_rs_info $n active_upstream_runtime_links] == [llength $nodes] - 1}}] 1]] == 0
    } else {
        fail "the mesh did not connect"
    }
    foreach n $nodes { $n incr $key }
    wait_for_condition 200 50 {
        [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[$n get $key] == [llength $nodes] && [status $n mm_pending_frames] == 0}}] 1]] == 0
    } else {
        fail "the writes of the nodes did not apply on all nodes"
    }
}

proc mm_rs_sum {nodes field} {
    set sum 0
    foreach n $nodes { incr sum [status $n $field] }
    return $sum
}

# The time in ms of count sequential writes on n.
proc mm_rs_write_ms {n key count} {
    set t0 [clock milliseconds]
    for {set i 0} {$i < $count} {incr i} { $n incr $key }
    expr {[clock milliseconds] - $t0}
}

# A mesh of 3 nodes with the AOF on, as a demo setup: each node has a primary and forward links to both other nodes.
# The primary of A and C is B, the primary of B is A. After a clean restart a node continues the stream of its own
# primary with a PSYNC too (the mark of a clean shutdown has its position in that stream), so no node does a full sync.
set mm_rs_conf {save {} appendonly yes active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}
start_server [list tags {"repl external:skip"} overrides $mm_rs_conf] {
start_server [list overrides $mm_rs_conf] {
start_server [list overrides $mm_rs_conf] {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set ap [srv -2 port]
    set bp [srv -1 port]
    set cp [srv 0 port]
    set h [srv 0 host]
    $A replicaof add $h $bp
    $A replicaof add $h $cp
    $B replicaof add $h $ap
    $B replicaof add $h $cp
    $C replicaof add $h $bp
    $C replicaof add $h $ap
    set nodes [list $A $B $C]
    mm_rs_ready $nodes rs:ready

    test {MM restart notice: after a clean SHUTDOWN and restart of the primary its replicas continue with a PSYNC to it} {
        assert_equal $bp [status $A master_port]
        assert_equal $bp [status $C master_port]
        assert_equal $ap [status $B master_port]
        for {set i 0} {$i < 200} {incr i} {
            $A set a:$i $i
            $B hset h:$i f $i
            $C incr c:[expr {$i % 10}]
        }
        wait_for_condition 100 100 {
            [status $A slave_repl_offset] == [status $B master_repl_offset] &&
            [status $C slave_repl_offset] == [status $B master_repl_offset] &&
            [status $B slave_repl_offset] == [status $A master_repl_offset]
        } else {
            fail "the replicas did not get all of the stream"
        }
        set full_a [status $A sync_full]
        set full_c [status $C sync_full]
        set partial_a [status $A sync_partial_ok]
        set waits [mm_rs_info $C mm_primary_restart_waits]
        restart_server -1 true false
        set B [srv -1 client]
        set nodes [list $A $B $C]
        mm_rs_ready $nodes rs:after
        assert_equal $bp [status $A master_port]
        assert_equal $bp [status $C master_port]
        assert_equal $ap [status $B master_port]
        assert_equal 0 [status $B sync_full]
        assert_equal 2 [status $B sync_partial_ok]
        assert_equal $full_c [status $C sync_full]
        assert_equal $full_a [status $A sync_full]
        assert_equal [expr {$partial_a + 1}] [status $A sync_partial_ok]
        assert_equal [expr {$waits + 1}] [mm_rs_info $C mm_primary_restart_waits]
        assert_equal 0 [mm_rs_info $C mm_primary_restart_timeouts]
        $A set after:a 1
        $B set after:b 1
        $C set after:c 1
        wait_for_digest_match $nodes
    }

    test {MM restart: a node continues the stream of its primary with a PSYNC after a clean restart, the writes of all nodes during the restart stay, and no node does a full sync} {
        assert_equal $bp [status $C master_port]
        for {set i 0} {$i < 100} {incr i} {
            $A set pre:a:$i $i
            $B set pre:b:$i $i
            $C set pre:c:$i $i
        }
        wait_for_condition 100 100 {
            [status $C slave_repl_offset] == [status $B master_repl_offset] && [status $C mm_pending_frames] == 0
        } else {
            fail "C did not get all of the stream of B"
        }
        set full_a [status $A sync_full]
        set full_b [status $B sync_full]
        set partial_b [status $B sync_partial_ok]
        set repairs [count_log_message 0 "queued frames can be lost"]
        set streams [count_log_message 0 "continues the replication stream of its primary"]
        set pid [srv 0 pid]
        exec kill -TERM $pid
        wait_for_condition 100 50 {
            ![is_alive $pid]
        } else {
            fail "C did not stop"
        }
        for {set i 0} {$i < 200} {incr i} {
            $A incr down:a
            $B incr down:b
            $A set down:a:$i $i
            $B hset down:h:$i f $i
        }
        restart_server 0 true false
        set C [srv 0 client]
        set nodes [list $A $B $C]
        for {set i 0} {$i < 100} {incr i} {
            $C incr up:c
            $A incr up:a
        }
        mm_rs_ready $nodes rs:restart
        assert_equal $bp [status $C master_port]
        assert_equal [list $full_a $full_b 0] [list [status $A sync_full] [status $B sync_full] [status $C sync_full]]
        assert_equal [expr {$partial_b + 1}] [status $B sync_partial_ok]
        assert_equal 0 [status $C mm_restart_repair]
        assert_equal $repairs [count_log_message 0 "queued frames can be lost"]
        assert_equal [expr {$streams + 1}] [count_log_message 0 "continues the replication stream of its primary"]
        foreach n $nodes {
            assert_equal {200 200 100 100} [list [$n get down:a] [$n get down:b] [$n get up:c] [$n get up:a]]
            assert_equal {199 199 99 99 99} [list [$n get down:a:199] [$n hget down:h:199 f] [$n get pre:a:99] [$n get pre:b:99] [$n get pre:c:99]]
        }
        wait_for_digest_match $nodes
    }

    test {MM restart notice: a primary that stops with a notice and does not come back is replaced after multi-master-primary-restart-wait, and writes do not wait} {
        foreach n [list $A $C] { $n config set multi-master-primary-restart-wait 3000 }
        set timeouts [mm_rs_info $C mm_primary_restart_timeouts]
        set pid [srv -1 pid]
        set t0 [clock milliseconds]
        exec kill -TERM $pid
        wait_for_condition 100 50 {
            ![is_alive $pid]
        } else {
            fail "B did not stop"
        }
        after 500
        assert_equal $bp [status $C master_port]
        assert_equal $bp [status $A master_port]
        assert_equal {down} [status $C master_link_status]
        assert_lessthan [mm_rs_write_ms $A w:a 200] 1000
        assert_lessthan [mm_rs_write_ms $C w:c 200] 1000
        assert_equal 0 [mm_rs_info $A mm_flow_holding]
        assert_equal 0 [mm_rs_info $C mm_flow_holding]
        wait_for_condition 100 100 {
            [status $C master_port] == $ap && [status $C master_link_status] eq {up} &&
            [status $A master_port] == $cp && [status $A master_link_status] eq {up}
        } else {
            fail "the nodes did not replace the primary that did not come back"
        }
        set waited [expr {[clock milliseconds] - $t0}]
        assert_morethan_equal $waited 3000
        assert_lessthan $waited 8000
        assert_equal [expr {$timeouts + 1}] [mm_rs_info $C mm_primary_restart_timeouts]
        $A set end:a 1
        $C set end:c 1
        wait_for_condition 100 100 {
            [$A get w:c] == 200 && [$C get w:a] == 200 && [$C get end:a] == 1 && [$A get end:c] == 1
        } else {
            fail "the writes did not converge"
        }
        wait_for_digest_match [list $A $C]
        restart_server -1 true false
    }
}
}
}

# A mesh of 3 nodes with a kept replica. A and B have keys before the links. A replicates from B, then B replicates from
# A: the full sync of B from A is a merge with changes, so B gets a new replication ID and keeps A, its primary and also
# its replica, with the old ID (a kept replica). C replicates from B and A, and A and B also from C.
proc mm_kept_mesh {A B C h ap bp cp} {
    $A set kept:pre:a 1
    $B set kept:pre:b 1
    $A replicaof add $h $bp
    wait_for_condition 100 100 {
        [status $A master_link_status] eq {up}
    } else {
        fail "A did not connect to B"
    }
    $B replicaof add $h $ap
    wait_for_condition 100 100 {
        [status $B master_link_status] eq {up}
    } else {
        fail "B did not connect to A"
    }
    $C replicaof add $h $bp
    $C replicaof add $h $ap
    $A replicaof add $h $cp
    $B replicaof add $h $cp
    mm_rs_ready [list $A $B $C] kept:ready
    assert_equal [list $bp $ap $bp] [list [status $A master_port] [status $B master_port] [status $C master_port]]
    assert_morethan [mm_rs_info $B mm_merge_replid_changes] 0
    assert_equal 1 [mm_rs_info $B mm_kept_replicas]
    wait_for_condition 200 50 {
        [mm_kept_merges_done [list $A $B $C]]
    } else {
        fail "the merges of the mesh setup did not complete"
    }
    mm_kept_settled [list $A $B $C]
}

# The sync state of nodes, or {} while a node syncs: a link is down, a full sync or a merge runs or waits, a replica is
# not online, or an upstream link is not up.
proc mm_kept_sync_state {nodes} {
    if {![mm_kept_merges_done $nodes]} {return {}}
    set state {}
    foreach n $nodes {
        set info [$n info all]
        if {[getInfoProperty $info master_link_status] ne {up} || [getInfoProperty $info master_sync_in_progress] != 0 ||
            [getInfoProperty $info rdb_bgsave_in_progress] != 0 || [getInfoProperty $info mm_restart_repair] != 0 ||
            [getInfoProperty $info active_upstream_runtime_links] != [llength $nodes] - 1 ||
            [regexp {(?n)^slave[0-9]+:.*state=(?!online)} $info]} {
            return {}
        }
        foreach f {master_replid sync_full sync_partial_ok mm_first_contact_requests mm_restart_merge_requests mm_merge_push_requests} {
            lappend state [getInfoProperty $info $f]
        }
    }
    return $state
}

# Wait until the sync state of nodes stays the same for 2 seconds (the merge cron runs each second). A merge with
# changes gives its node a new replication ID, and its replicas then do a full sync: the merges of the setup can start
# such syncs after mm_kept_merges_done is true. The tests count the syncs and need all links at the end of the stream.
proc mm_kept_settled {nodes} {
    set last {}
    set same 0
    for {set i 0} {$i < 120} {incr i} {
        set state [mm_kept_sync_state $nodes]
        if {$state ne {} && $state eq $last} {
            if {[incr same] >= 8} return
        } else {
            set same 0
        }
        set last $state
        after 250
    }
    fail "the mesh did not settle after the setup: [lmap n $nodes {getInfoProperty [$n info replication] master_link_status}]"
}

# 1 if no node of nodes has a merge to do or to ask: no queued merge session (mm_repair_queue) and no request on an
# upstream link that waits (repair_pending). The full sync with merge of C from B asks A to merge from C (merge push);
# a session that is not done when A stops is asked again by C after the restart of A, and C then serves a full sync.
proc mm_kept_merges_done {nodes} {
    foreach n $nodes {
        set info [$n info multimaster]
        if {![regexp {mm_repair_queue:0\r} $info]} {return 0}
        if {[regexp {(?n)^master_[0-9]+:.*repair_pending=1} $info]} {return 0}
    }
    return 1
}

# Writes on all nodes of the kept mesh, then wait until each replica has all of the stream of its primary.
proc mm_kept_writes {A B C prefix} {
    for {set i 0} {$i < 100} {incr i} {
        $A set $prefix:a:$i $i
        $B hset $prefix:h:$i f $i
        $C incr $prefix:c
    }
    wait_for_condition 100 100 {
        [status $A slave_repl_offset] == [status $B master_repl_offset] &&
        [status $B slave_repl_offset] == [status $A master_repl_offset] &&
        [status $C slave_repl_offset] == [status $B master_repl_offset] &&
        [status $A mm_pending_frames] == 0 && [status $B mm_pending_frames] == 0 && [status $C mm_pending_frames] == 0
    } else {
        set got {}
        foreach n [list $A $B $C] name {A B C} {
            lappend got "$name: [lmap f {master_link_status master_repl_offset slave_repl_offset mm_pending_frames sync_full} {status $n $f}]"
        }
        fail "the replicas did not get all of the stream (link, offset, replica offset, pending frames, full syncs): [join $got {; }]"
    }
}

foreach mm_kept_case {clean crash} {
start_server [list tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}] {
start_server [list overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}] {
start_server [list overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}] {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set ap [srv -2 port]
    set bp [srv -1 port]
    set cp [srv 0 port]
    set h [srv 0 host]
    foreach n [list $A $B $C] { $n select 9 }
    mm_kept_mesh $A $B $C $h $ap $bp $cp

    if {$mm_kept_case eq {clean}} {
        test {MM restart: a kept replica continues the stream of its primary with the kept ID after a clean restart, and no node does a full sync} {
            mm_kept_writes $A $B $C pre
            set full [list [status $B sync_full] [status $C sync_full]]
            set partial [status $B sync_partial_ok]
            set kept [mm_rs_info $B mm_kept_replica_psyncs]
            set restarts [mm_rs_info $B mm_kept_replica_restart_psyncs]
            set notes [count_log_message -1 "Its next process can continue with a partial resynchronization"]
            restart_server -2 true false 1 save
            set A [srv -2 client]
            $A select 9
            for {set i 0} {$i < 50} {incr i} {
                $A incr up:a
                $B incr up:b
                $C incr up:c
            }
            mm_rs_ready [list $A $B $C] kept:after
            assert_equal [expr {$notes + 1}] [count_log_message -1 "Its next process can continue with a partial resynchronization"]
            assert_equal [list $bp $ap $bp] [list [status $A master_port] [status $B master_port] [status $C master_port]]
            assert_equal [list 0 {*}$full] [list [status $A sync_full] [status $B sync_full] [status $C sync_full]]
            assert_equal [expr {$partial + 1}] [status $B sync_partial_ok]
            assert_equal [expr {$kept + 1}] [mm_rs_info $B mm_kept_replica_psyncs]
            assert_equal [expr {$restarts + 1}] [mm_rs_info $B mm_kept_replica_restart_psyncs]
            assert_equal 0 [mm_rs_info $B mm_kept_replicas]
            assert_equal 0 [status $A mm_restart_repair]
            foreach n [list $A $B $C] {
                assert_equal {99 99 100 50 50 50} [list [$n get pre:a:99] [$n hget pre:h:99 f] [$n get pre:c] [$n get up:a] [$n get up:b] [$n get up:c]]
            }
            wait_for_digest_match [list $A $B $C]
        }
    } else {
        test {MM restart: a kept replica that crashed does a full sync with merge from its primary} {
            mm_kept_writes $A $B $C pre
            $A save
            mm_kept_writes $A $B $C post
            set full [status $B sync_full]
            set kept [mm_rs_info $B mm_kept_replica_psyncs]
            set restarts [mm_rs_info $B mm_kept_replica_restart_psyncs]
            set repairs [count_log_message -2 "queued frames can be lost"]
            exec kill -9 [srv -2 pid]
            restart_server -2 true false
            set A [srv -2 client]
            $A select 9
            wait_for_condition 100 100 {
                [status $A mm_restart_repair] == 0 && [status $A master_link_status] eq {up}
            } else {
                fail "the restart repair did not complete"
            }
            mm_rs_ready [list $A $B $C] kept:after
            assert_equal [expr {$repairs + 1}] [count_log_message -2 "queued frames can be lost"]
            assert_equal 1 [expr {[status $B sync_full] > $full}]
            assert_equal [list $kept $restarts] [list [mm_rs_info $B mm_kept_replica_psyncs] [mm_rs_info $B mm_kept_replica_restart_psyncs]]
            foreach n [list $A $B $C] {
                assert_equal {99 99 99 99 100} [list [$n get pre:a:99] [$n hget pre:h:99 f] [$n get post:a:99] [$n hget post:h:99 f] [$n get post:c]]
            }
            wait_for_digest_match [list $A $B $C]
        }
    }
}
}
}
}

# A mesh of 3 nodes for the primary switch: the primary of A is B, the primary of B and C is A. When A stops, B switches
# to C and C switches to B (the next upstream of each).
proc mm_sw_mesh {A B C h ap bp cp} {
    $A replicaof add $h $bp
    $A replicaof add $h $cp
    $B replicaof add $h $ap
    $B replicaof add $h $cp
    $C replicaof add $h $ap
    $C replicaof add $h $bp
    mm_rs_ready [list $A $B $C] sw:ready
    assert_equal [list $bp $ap $ap] [list [status $A master_port] [status $B master_port] [status $C master_port]]
}

# Wait until a new write of each node is on all nodes.
proc mm_sw_settled {nodes} {
    set key sw:mark:[incr ::mm_sw_marks]
    foreach n $nodes { $n incr $key }
    wait_for_condition 200 50 {
        [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[$n get $key] == [llength $nodes]}}] 1]] == 0
    } else {
        fail "the writes of the nodes did not apply on all nodes"
    }
}
set ::mm_sw_marks 0

# The frames that n dropped as copies of frames that it processed.
proc mm_sw_dropped {n} {
    set info [$n info all]
    expr {[getInfoProperty $info rreplay_progress_dropped] + [getInfoProperty $info rreplay_range_dropped] + [getInfoProperty $info mm_switch_dropped]}
}

# Kill A and wait until B and C use each other as primary, with writes on B and C during the switch. Return the
# number of write rounds.
proc mm_sw_kill_and_write {apid B C bp cp prefix} {
    exec kill -9 $apid
    set rounds 0
    while {$rounds < 20000} {
        $B incr $prefix:b
        $C incr $prefix:c
        $B set $prefix:b:$rounds $rounds
        $C hset $prefix:h:$rounds f $rounds
        incr rounds
        if {$rounds >= 200 && [status $C master_port] == $bp && [status $C master_link_status] eq {up} &&
            [status $B master_port] == $cp && [status $B master_link_status] eq {up}} break
    }
    assert_equal $bp [status $C master_port]
    assert_equal $cp [status $B master_port]
    return $rounds
}

set mm_sw_conf {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}
start_server [list tags {"repl external:skip"} overrides $mm_sw_conf] {
start_server [list overrides $mm_sw_conf] {
start_server [list overrides $mm_sw_conf] {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set ap [srv -2 port]
    set bp [srv -1 port]
    set cp [srv 0 port]
    set h [srv 0 host]
    mm_sw_mesh $A $B $C $h $ap $bp $cp

    test {MM switch: after its primary is killed a node continues the stream of its new primary without a full sync, while all nodes write} {
        for {set i 0} {$i < 300} {incr i} {
            $A incr sw:a
            $B incr sw:b
            $C incr sw:c
            $A set sw:a:$i $i
            $B hset sw:h:$i f $i
        }
        mm_sw_settled [list $A $B $C]
        set full [list [status $B sync_full] [status $C sync_full]]
        set psyncs [list [mm_rs_info $B mm_switch_psyncs] [mm_rs_info $C mm_switch_psyncs]]
        set conts [list [mm_rs_info $B mm_switch_continues] [mm_rs_info $C mm_switch_continues]]
        set rounds [mm_sw_kill_and_write [srv -2 pid] $B $C $bp $cp up]
        for {set i 0} {$i < 100} {incr i} {
            $B incr after:b
            $C incr after:c
        }
        mm_sw_settled [list $B $C]
        assert_equal $full [list [status $B sync_full] [status $C sync_full]]
        assert_equal [list [expr {[lindex $psyncs 0] + 1}] [expr {[lindex $psyncs 1] + 1}]] [list [mm_rs_info $B mm_switch_psyncs] [mm_rs_info $C mm_switch_psyncs]]
        assert_equal [list [expr {[lindex $conts 0] + 1}] [expr {[lindex $conts 1] + 1}]] [list [mm_rs_info $B mm_switch_continues] [mm_rs_info $C mm_switch_continues]]
        foreach n [list $B $C] {
            assert_equal [list 300 300 300 $rounds $rounds 100 100] [list [$n get sw:a] [$n get sw:b] [$n get sw:c] [$n get up:b] [$n get up:c] [$n get after:b] [$n get after:c]]
            assert_equal [list 299 299 [expr {$rounds - 1}] [expr {$rounds - 1}]] [list [$n get sw:a:299] [$n hget sw:h:299 f] [$n get up:b:[expr {$rounds - 1}]] [$n hget up:h:[expr {$rounds - 1}] f]]
        }
        wait_for_digest_match [list $B $C]
    }
}
}
}

# The backlog of the new primary does not have all frames that the node needs: A writes 40 MB while C is stopped, and A
# is killed before C continues, so C never gets the last writes of A from A, and B has them only before its backlog
# (and in its relays to C).
start_server [list tags {"repl external:skip"} overrides [concat $mm_sw_conf {multi-master-flow-control no}]] {
start_server [list overrides [concat $mm_sw_conf {multi-master-flow-control no repl-backlog-size 1mb}]] {
start_server [list overrides [concat $mm_sw_conf {multi-master-flow-control no}]] {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set ap [srv -2 port]
    set bp [srv -1 port]
    set cp [srv 0 port]
    set h [srv 0 host]
    mm_sw_mesh $A $B $C $h $ap $bp $cp

    test {MM switch: a node does a full sync with merge from its new primary when the backlog of the new primary does not have the frames that it needs} {
        $A set big:pre 1
        mm_sw_settled [list $A $B $C]
        set full [status $B sync_full]
        set refused [mm_rs_info $B mm_switch_refused]
        set psyncs [mm_rs_info $B mm_switch_psyncs]
        exec kill -STOP [srv 0 pid]
        set val [string repeat x 102400]
        for {set i 0} {$i < 400} {incr i} { $A set big:$i $val }
        wait_for_condition 200 50 {
            [$B strlen big:399] == 102400
        } else {
            exec kill -CONT [srv 0 pid]
            fail "B did not get the writes of A"
        }
        exec kill -9 [srv -2 pid]
        exec kill -CONT [srv 0 pid]
        wait_for_condition 200 100 {
            [status $C master_port] == $bp && [status $C master_link_status] eq {up}
        } else {
            fail "C did not switch to B"
        }
        # B relays the writes of A to C too (the link state is not stable while C is stopped). If C got them and the
        # claim of B (REPLCONF mm-relay-data) moved the data cover of A on C before the switch, C needs no frame from
        # the backlog of B and continues. Else it does a full sync with merge.
        if {[status $B sync_full] == $full} {
            assert_equal $refused [mm_rs_info $B mm_switch_refused]
            assert_morethan [status $C mm_data_cover_relay_raises] 0
        } else {
            assert_equal [expr {$full + 1}] [status $B sync_full]
            assert_equal [expr {$refused + 1}] [mm_rs_info $B mm_switch_refused]
            assert_equal $psyncs [mm_rs_info $B mm_switch_psyncs]
        }
        $B set big:post:b 1
        $C set big:post:c 1
        wait_for_condition 100 100 {
            [$B get big:post:c] eq {1} && [$C get big:post:b] eq {1}
        } else {
            fail "B and C did not converge"
        }
        foreach n [list $B $C] { assert_equal [list 1 102400 102400] [list [$n get big:pre] [$n strlen big:0] [$n strlen big:399]] }
        wait_for_digest_match [list $B $C]
    }
}
}
}

# The stream from the switch position has frames that are older than the GC floor of the node (its logs of partial
# writes folded them): the node has them all, so it drops them, and no counter gets a write twice.
start_server [list tags {"repl external:skip"} overrides $mm_sw_conf] {
start_server [list overrides $mm_sw_conf] {
start_server [list overrides $mm_sw_conf] {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set ap [srv -2 port]
    set bp [srv -1 port]
    set cp [srv 0 port]
    set h [srv 0 host]
    mm_sw_mesh $A $B $C $h $ap $bp $cp

    test {MM switch: the stream from the switch position brings frames older than the GC floor of the node, and the node drops them} {
        set off0 [status $B master_repl_offset]
        for {set i 0} {$i < 300} {incr i} {
            $A incrby gc:a 2
            $B incrby gc:b 3
            $C incrby gc:c 5
            $A append gc:s a
            $B append gc:s b
        }
        mm_sw_settled [list $A $B $C]
        set clock [mm_rs_info $C mvcc_clock]
        wait_for_condition 200 100 {
            [mm_rs_info $C mvcc_gc_progress_clock] > $clock
        } else {
            fail "the GC by progress of C did not pass the writes"
        }
        $C debug mm-ops-gc [mm_rs_info $C mvcc_gc_progress_clock]
        assert_morethan [mm_rs_info $C mm_ops_gc_floor] $clock
        $B debug mm-switch-oldest 1
        set full [list [status $B sync_full] [status $C sync_full]]
        set psyncs [mm_rs_info $B mm_switch_psyncs]
        set dropped [mm_sw_dropped $C]
        set lines [count_log_message 0 "without a full sync (primary switch)"]
        set rounds [mm_sw_kill_and_write [srv -2 pid] $B $C $bp $cp up]
        mm_sw_settled [list $B $C]
        $B debug mm-switch-oldest 0
        assert_equal $full [list [status $B sync_full] [status $C sync_full]]
        assert_equal [expr {$psyncs + 1}] [mm_rs_info $B mm_switch_psyncs]
        assert_equal [expr {$lines + 1}] [count_log_message 0 "without a full sync (primary switch)"]
        set line [lindex [split [exec grep "without a full sync (primary switch)" [srv 0 stdout]] "\n"] end]
        regexp {from offset ([0-9]+)} $line -> from
        assert_lessthan_equal $from [expr {$off0 + 1}]
        assert_morethan [mm_sw_dropped $C] [expr {$dropped + 1000}]
        foreach n [list $B $C] {
            assert_equal [list 600 900 1500 600 $rounds $rounds] [list [$n get gc:a] [$n get gc:b] [$n get gc:c] [$n strlen gc:s] [$n get up:b] [$n get up:c]]
        }
        wait_for_digest_match [list $B $C]
    }
}
}
}

# A full sync with merge forgets the positions of the stream for a primary switch. The node notes a new position when
# the link to its primary comes up, not at the next serverCron() (hz 1: up to one second later), so the writes after the
# sync do not go before its first position.
start_server [list tags {"repl external:skip"} overrides $mm_sw_conf] {
start_server [list overrides [concat $mm_sw_conf {hz 1}]] {
    set P [srv -1 client]
    set R [srv 0 client]

    test {MM switch: a node notes a position of its stream for a primary switch when its full sync with merge ends} {
        $P set sw:pos 1
        $R set sw:pos:r 1
        $R replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 5000 1 {
            [status $R master_link_status] eq {up}
        } else {
            fail "R did not sync with P"
        }
        assert_morethan [mm_rs_info $R mm_switch_points] 0
        assert_equal 1 [$R get sw:pos]
    }
}
}

# A mixed write load on each node of nodes (tags: a b c): shared strings, own strings, keys with a short and a long
# TTL, hashes with field TTLs, lists, counters and a set.
proc mm_kc_load {nodes tags prefix rounds} {
    for {set i 0} {$i < $rounds} {incr i} {
        foreach n $nodes t $tags {
            $n set $prefix:s:[expr {$i % 50}] $t$i
            $n set $prefix:own:$t:$i v$i
            $n set $prefix:t:$t:$i v px 300
            $n set $prefix:tl:$t:$i v ex 600
            set hk $prefix:h:[expr {$i % 20}]
            $n hset $hk f$t $i x$t $i y$t $i
            $n hexpire $hk 600 FIELDS 1 x$t
            $n hpexpire $hk 300 FIELDS 1 y$t
            $n lpush $prefix:l:[expr {$i % 10}] $t$i
            $n ltrim $prefix:l:[expr {$i % 10}] 0 20
            $n incrby $prefix:c:[expr {$i % 5}] 1
            $n sadd $prefix:set $t[expr {$i % 30}]
        }
    }
}

# Return 1 if the nodes processed the same frames and have the same data, the same MM digest and the same count of
# key clocks.
proc mm_kc_equal {nodes} {
    set first [lindex $nodes 0]
    foreach n [lrange $nodes 1 end] {
        foreach f {mm_applied_digest mm_digest mvcc_key_clock_entries} {
            if {[status $n $f] ne [status $first $f]} { return 0 }
        }
        if {[$n debug digest] ne [$first debug digest]} { return 0 }
    }
    return 1
}

proc mm_kc_state {nodes} {
    lmap n $nodes {list [status $n mm_digest] [status $n mm_applied_digest] [status $n mvcc_key_clock_entries] [status $n mm_status]}
}

# A 3-node mesh with the primaries of the report of a divergence after a restart (the primary of A is B, the primary of
# B and C is A), a mixed write load on all nodes, then a BGSAVE of C (a snapshot, with a low mvcc-rdb-clock-max-entries
# that older versions applied to it) and a crash of C. The restart repair of C merges the writes after the snapshot from
# its upstreams. The snapshot has all key clocks, so the three nodes get the same MM digest again and find no divergence.
# A save that cut the key clocks left keys without a clock on C: the same frames and the same data, but another digest
# for good (no merge of the restart repair sends these keys, the peers know that C has their writes).
start_server [list tags {"repl external:skip"} overrides [concat $mm_sw_conf {mvcc-rdb-clock-max-entries 10 mm-divergence-confirm-time 2}]] {
start_server [list overrides [concat $mm_sw_conf {mvcc-rdb-clock-max-entries 10 mm-divergence-confirm-time 2}]] {
start_server [list overrides [concat $mm_sw_conf {mvcc-rdb-clock-max-entries 10 mm-divergence-confirm-time 2}]] {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set ap [srv -2 port]
    set bp [srv -1 port]
    set cp [srv 0 port]
    set h [srv 0 host]
    mm_sw_mesh $A $B $C $h $ap $bp $cp

    test {MM restart: a crash restart from an RDB snapshot keeps all key clocks, so the MM digests of the mesh match again} {
        mm_kc_load [list $A $B $C] {a b c} kc 200
        wait_for_condition 200 100 {
            [mm_kc_equal [list $A $B $C]]
        } else {
            fail "the mesh did not converge before the snapshot: [mm_kc_state [list $A $B $C]]"
        }
        assert_morethan [status $C mvcc_key_clock_entries] 1000
        $C bgsave
        waitForBgsave $C
        exec kill -9 [srv 0 pid]
        mm_kc_load [list $A $B] {a b} kd 50
        restart_server 0 true false
        set C [srv 0 client]
        wait_for_condition 200 100 {
            [status $C mm_restart_repair] == 0 && [status $C master_link_status] eq {up}
        } else {
            fail "the restart repair of C did not complete"
        }
        wait_for_condition 300 100 {
            [mm_kc_equal [list $A $B $C]]
        } else {
            fail "the MM digests did not match after the restart of C: [mm_kc_state [list $A $B $C]]"
        }
        after 3000
        assert {[mm_kc_equal [list $A $B $C]]}
        foreach n [list $A $B $C] {
            assert_equal 0 [status $n mm_divergence_detected]
            assert_equal 0 [status $n mvcc_rdb_clock_entries_dropped_last_save]
        }
    }

    test {MM repair: a node without the key clocks of some keys (an RDB of an older version) has a divergence, and the repair gives it the key clocks} {
        set keys {}
        for {set i 0} {$i < 100} {incr i} { lappend keys kc:own:a:$i }
        assert_equal 100 [$C debug mm-keyclock-drop {*}$keys]
        set clocks [status $A mvcc_key_clock_entries]
        assert_equal [expr {$clocks - 100}] [status $C mvcc_key_clock_entries]
        wait_for_condition 100 100 {
            [status $C mm_status] eq {diverged} && [status $A mm_status] eq {diverged} && [status $B mm_status] eq {diverged}
        } else {
            fail "no divergence: [mm_kc_state [list $A $B $C]]"
        }
        assert_equal [$A debug digest] [$C debug digest]
        assert_equal 0 [mm_rs_sum [list $A $B $C] mm_divergence_repairs]
        foreach n [list $A $B $C] { $n config set mm-divergence-repair yes }
        wait_for_condition 300 100 {
            [mm_kc_equal [list $A $B $C]] && [status $A mm_status] eq {ok} && [status $B mm_status] eq {ok} && [status $C mm_status] eq {ok}
        } else {
            fail "the repair did not make the nodes converge: [mm_kc_state [list $A $B $C]]"
        }
        assert_morethan [mm_rs_sum [list $A $B $C] mm_divergence_repairs] 0
        assert_equal $clocks [status $C mvcc_key_clock_entries]
        foreach n [list $A $B $C] { $n config set mm-divergence-repair no }
    }
}
}
}

# A node that finds a divergence repairs it by default: the tests set mm-divergence-repair no in their default config.
start_server {tags {"repl external:skip"} config "minimal.conf"} {
    test {MM repair: mm-divergence-repair is on by default} {
        assert_equal yes [lindex [r config get mm-divergence-repair] 1]
    }
}
