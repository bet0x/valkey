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
# The primary of A and C is B, the primary of B is A. The restarted node B itself still asks its primary A for a PSYNC
# with its own replication ID, which A refuses: one full sync of B from A (no change of the data, so no replica of B
# closes).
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
        assert_equal [expr {$full_a + 1}] [status $A sync_full]
        assert_equal [expr {$waits + 1}] [mm_rs_info $C mm_primary_restart_waits]
        assert_equal 0 [mm_rs_info $C mm_primary_restart_timeouts]
        $A set after:a 1
        $B set after:b 1
        $C set after:c 1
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
