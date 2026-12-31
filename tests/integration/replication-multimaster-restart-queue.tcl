# A node restarts while its primary, a peer of the mesh that also has this node as upstream, is down. The node knows this
# from repl-masters.local, so a full replay queue does not reject the client writes: it drops frames, and the peer gets
# all data with a merge when it is back. A primary that does not have this node as upstream still rejects.

proc mmrq_restart {level how} {
    if {$how eq {kill}} {
        set pid [srv $level pid]
        exec kill -9 $pid
        wait_for_condition 100 100 {![process_is_alive $pid]} else {fail "the node does not stop"}
    }
    restart_server $level true false
}

proc mmrq_stop {level how} {
    set pid [srv $level pid]
    if {$how eq {kill}} {exec kill -9 $pid} else {exec kill $pid}
    wait_for_condition 100 100 {![process_is_alive $pid]} else {fail "the node does not stop"}
}

# Client writes: 30 new keys, and partial writes to a string, a hash and a sorted set. Return the first error.
proc mmrq_write {node round} {
    for {set i 0} {$i < 30} {incr i} {
        foreach cmd [list [list set $round:$i v] {incr count} {hincrby hash f 1} {zincrby zset 1 m}] {
            if {[catch {$node {*}$cmd} err]} { return $err }
        }
    }
    return {}
}

proc mmrq_values {node} {
    return [list [$node get count] [$node hget hash f] [$node zscore zset m]]
}

proc mmrq_wait_equal {nodes values keys} {
    foreach n $nodes {
        wait_for_condition 300 100 {[mmrq_values $n] eq $values && [$n dbsize] == $keys} else {
            fail "values [mmrq_values $n], not $values; [$n dbsize] keys, not $keys"
        }
    }
    wait_for_condition 100 100 {[status [lindex $nodes 0] mm_digest] eq [status [lindex $nodes 1] mm_digest]} else {
        fail "the digests are different"
    }
}

# data: the peer comes back with its data, or without its dir.
foreach {aof how data} {
    no  stop with
    no  kill with
    yes stop without
    yes kill with
    no  stop without
} {
    set overrides [list save {3600 1000000} appendonly $aof appendfsync always active-replica yes multi-master yes replica-read-only no \
                       repl-diskless-sync-delay 0 rreplay-pending-max-entries 10 mm-divergence-repair no]
    start_server [list tags {"repl external:skip"} overrides $overrides] {
    start_server [list tags {"repl external:skip"} overrides $overrides] {
        test "MM restart queue: a node that restarts ($how, appendonly $aof) while its primary is down takes writes, and the peer gets them ($data its data)" {
            set A [srv 0 client]
            set B [srv -1 client]
            set dirB [lindex [$B config get dir] 1]
            $A replicaof [srv -1 host] [srv -1 port]
            wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "no link"}
            $B replicaof [srv 0 host] [srv 0 port]
            wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $B mm_mesh_closed] == 1} else {fail "the mesh did not close"}
            assert_equal {} [mmrq_write $A r0]
            mmrq_wait_equal [list $A $B] {30 30 30} 33
            after 1100
            if {$aof eq {no}} {$A save}
            $B save

            mmrq_stop -1 stop
            mmrq_restart 0 $how
            set A [srv 0 client]
            assert_equal {} [mmrq_write $A r1]
            assert_morethan [mm_upstream_line_field $A [srv -1 host] [srv -1 port] replay_pending_dropped] 0
            mmrq_restart 0 stop
            set A [srv 0 client]
            assert_equal {} [mmrq_write $A r2]

            if {$data eq {without}} {
                foreach f [glob -nocomplain [file join $dirB *.rdb] [file join $dirB appendonlydir] [file join $dirB mm-node.local]] {
                    file delete -force $f
                }
            }
            restart_server -1 true false
            set B [srv -1 client]
            assert_equal {} [mmrq_write $B r3]
            mmrq_wait_equal [list $A $B] {120 120 120} 123
        }
    }
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {tags {"repl external:skip"} overrides {save {3600 1000000} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 rreplay-pending-max-entries 10}} {
    test "MM restart queue: a node whose primary does not have it as upstream still rejects writes after a restart" {
        set A [srv 0 client]
        $A replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "no link"}
        assert_equal {} [mmrq_write $A r0]
        after 1100
        mmrq_stop -1 stop
        mmrq_restart 0 stop
        set A [srv 0 client]
        assert_match "MMQUEUEFULL*" [mmrq_write $A r1]
    }
}
}

# Four nodes, each with links to all others: D is the primary of A and of B. A crashes with writes that only its AOF has,
# while C is down. A cannot merge from C, but B and D must get these writes from A now, not when C is back. C is the first
# upstream of A that needs a merge session, so B gets them only if C does not hold the repair queue of A.
set overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes replica-read-only no
               repl-diskless-sync-delay 0 mm-divergence-repair yes}
start_server [list tags {"repl external:skip"} overrides $overrides] {
start_server [list tags {"repl external:skip"} overrides $overrides] {
start_server [list tags {"repl external:skip"} overrides $overrides] {
start_server [list tags {"repl external:skip"} overrides $overrides] {
    foreach {name level} {A 0 B -1 C -2 D -3} {
        set level_of($name) $level
        set addr($name) [list [srv $level host] [srv $level port]]
        set node($name) [srv $level client]
    }

    proc mmrq_state {} {
        upvar node node
        return [lmap name {A B D} {list $name [status $node($name) mm_restart_repair] [status $node($name) mm_repair_queue] [status $node($name) mm_status] [$node($name) dbsize]}]
    }

    foreach how {stopped down} {
        test "MM restart queue: the other upstreams merge from a node that crashed while one upstream is $how" {
            if {$how eq {stopped}} {
                foreach {name peers} {A {D C B} B {D A C} C {B A D} D {B A C}} {
                    set peers [lassign $peers first]
                    $node($name) replicaof {*}$addr($first)
                    foreach peer $peers {$node($name) replicaof add {*}$addr($peer)}
                }
            }
            foreach name {A B C D} {
                wait_for_condition 600 100 {
                    [status $node($name) mm_status] eq {ok} && [status $node($name) mm_peers_connected] == 3 && [status $node($name) mm_mesh_closed] == 1
                } else {
                    fail "$name is not ready: [$node($name) info multimaster]"
                }
                $node($name) config rewrite
            }
            set d_port [lindex $addr(D) 1]
            assert_equal [list $d_port $d_port] [list [status $node(A) master_port] [status $node(B) master_port]]

            set pid [srv $level_of(C) pid]
            if {$how eq {stopped}} {pause_process $pid} else {mmrq_stop $level_of(C) kill}
            # B and D refuse the links of A, and A refuses their links.
            foreach name {B D} {
                $node($name) config set primaryauth x
                $node($name) config set requirepass x
            }
            $node(A) config set requirepass y
            foreach name {A B D} {
                foreach type {normal replica} {$node($name) client kill type $type skipme yes}
            }
            $node(A) client kill type master
            wait_for_condition 100 100 {
                [mm_upstream_line_field $node(A) {*}$addr(B) state] ne {up} && [mm_upstream_line_field $node(A) {*}$addr(D) state] ne {up}
            } else {
                fail "a link of A is up"
            }
            $node(A) set only:$how v
            assert_equal {0 0} [list [$node(B) exists only:$how] [$node(D) exists only:$how]]
            mmrq_stop $level_of(A) kill
            foreach name {B D} {
                $node($name) config set requirepass ""
                $node($name) config set primaryauth ""
            }
            wait_for_condition 100 100 {[status $node(B) master_link_status] eq {up} && [status $node(B) master_port] == $d_port} else {fail "B has the primary [status $node(B) master_port] ([status $node(B) master_link_status]), not $d_port"}
            set repairs [count_log_message $level_of(B) "for the repair of a divergence starts"]

            restart_server $level_of(A) true false
            set node(A) [srv $level_of(A) client]
            wait_for_condition 300 100 {[$node(B) exists only:$how] && [$node(D) exists only:$how]} else {
                fail "the writes of A did not get to B and D: [mmrq_state]"
            }
            assert_equal 1 [status $node(A) mm_restart_repair]
            assert_equal 0 [status $node(A) mm_session_fallbacks]

            if {$how eq {stopped}} {
                resume_process $pid
            } else {
                restart_server $level_of(C) true false
                set node(C) [srv $level_of(C) client]
            }
            foreach name {A B C D} {
                wait_for_condition 600 100 {
                    [status $node($name) mm_restart_repair] == 0 && [status $node($name) mm_status] eq {ok} &&
                    [$node($name) exists only:$how] && [status $node($name) mm_digest] eq [status $node(A) mm_digest]
                } else {
                    fail "$name did not converge: [mmrq_state]"
                }
            }
            assert_equal 0 [count_log_message $level_of(A) "for the repair of a divergence starts"]
            assert_equal $repairs [count_log_message $level_of(B) "for the repair of a divergence starts"]
        }
    }
}
}
}
}

# D is the primary of A and of B, and E has links only with A. A crashes while C and E are down: A asks B and D to merge
# early. Then E comes back with a write that only its AOF has. A gets it with a merge, so no frame of it goes to B, and B gets
# it only if A asks B again. C stays down until B has the write.
start_server [list tags {"repl external:skip"} overrides $overrides] {
start_server [list tags {"repl external:skip"} overrides $overrides] {
start_server [list tags {"repl external:skip"} overrides $overrides] {
start_server [list tags {"repl external:skip"} overrides $overrides] {
start_server [list tags {"repl external:skip"} overrides $overrides] {
    test "MM restart queue: a later merge of a restart repair gets to the upstreams that merged early, while one upstream is down" {
        foreach {name level} {A 0 B -1 C -2 D -3 E -4} {
            set level_of($name) $level
            set addr($name) [list [srv $level host] [srv $level port]]
            set node($name) [srv $level client]
        }
        foreach {name peers} {A {D C E B} B {D A C} C {B A D} D {B A C} E {A}} {
            set peers [lassign $peers first]
            $node($name) replicaof {*}$addr($first)
            foreach peer $peers {$node($name) replicaof add {*}$addr($peer)}
        }
        foreach {name peers} {A 4 B 3 C 3 D 3 E 1} {
            wait_for_condition 600 100 {
                [status $node($name) mm_status] eq {ok} && [status $node($name) mm_peers_connected] == $peers && [status $node($name) mm_repair_queue] == 0
            } else {
                fail "$name is not ready: [$node($name) info multimaster]"
            }
            $node($name) config rewrite
        }
        set d_port [lindex $addr(D) 1]
        assert_equal [list $d_port $d_port] [list [status $node(A) master_port] [status $node(B) master_port]]

        mmrq_stop $level_of(C) kill
        mmrq_stop $level_of(A) kill
        $node(E) set only:e v
        mmrq_stop $level_of(E) kill
        assert_equal 0 [$node(B) exists only:e]

        restart_server $level_of(A) true false
        set node(A) [srv $level_of(A) client]
        wait_for_condition 300 100 {
            [count_log_message $level_of(A) "This upstream merges from this node now"] >= 2 &&
            [mm_upstream_line_field $node(A) {*}$addr(B) repair_pending] == 0 && [mm_upstream_line_field $node(A) {*}$addr(D) repair_pending] == 0
        } else {
            fail "B and D did not merge early: [mmrq_state]"
        }
        assert_equal {1 0} [list [status $node(A) mm_restart_repair] [$node(A) exists only:e]]

        restart_server $level_of(E) true false
        set node(E) [srv $level_of(E) client]
        wait_for_condition 300 100 {[$node(A) exists only:e]} else {fail "A did not merge from E: [mmrq_state]"}
        wait_for_condition 300 100 {[$node(B) exists only:e] && [$node(D) exists only:e]} else {
            fail "the write that A got with a later merge did not get to B and D: [mmrq_state]"
        }
        assert_equal {1 0} [list [status $node(A) mm_restart_repair] [status $node(A) mm_session_fallbacks]]
        assert_equal $d_port [status $node(B) master_port]

        restart_server $level_of(C) true false
        set node(C) [srv $level_of(C) client]
        foreach name {A B C D E} {
            wait_for_condition 600 100 {
                [status $node($name) mm_restart_repair] == 0 && [status $node($name) mm_status] eq {ok} &&
                [$node($name) exists only:e] && [status $node($name) mm_digest] eq [status $node(A) mm_digest]
            } else {
                fail "$name did not converge: [mmrq_state]"
            }
        }
    }
}
}
}
}
}
