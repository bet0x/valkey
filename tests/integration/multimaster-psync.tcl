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
