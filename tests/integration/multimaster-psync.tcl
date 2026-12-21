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
        fail "the replicas did not get all of the stream"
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
