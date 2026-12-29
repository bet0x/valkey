# mm-dead-node-timeout: a strict majority of the mesh removes a node that gives no sign of life. The removed node keeps
# its data and is a member again when it comes back. A node that is cut off removes no other node.

proc mmdn_listed {n id} {
    regexp -line "^mm_origin_\[0-9\]+:id=$id," [$n info multimaster]
}

proc mmdn_count {n pattern} { llength [$n keys $pattern] }

proc mmdn_equal {nodes} {
    foreach n $nodes {
        if {[status $n mm_digest] ne [status [lindex $nodes 0] mm_digest]} { return 0 }
        if {[lsort [$n keys *]] ne [lsort [[lindex $nodes 0] keys *]]} { return 0 }
    }
    return 1
}

proc mmdn_dump {nodes} {
    join [lmap n $nodes {
        if {[catch {$n info multimaster} info]} {set info down}
        join [regexp -all -inline -line {^(?:mm_origin_[0-9]+:id=[0-9a-f]+|mm_mesh_closed:.|mm_dead_node.*|mm_lsdb_.*|mvcc_tombstones:.*|mm_digest:.*)} $info] " "
    }] "\n"
}

# Return 1 if the link state of each node has the members, and each node is in the majority with all of them.
proc mmdn_ready {nodes members} {
    foreach n $nodes {
        if {[status $n mm_lsdb_stable] != 1 || [status $n mm_lsdb_members] != $members ||
            [status $n mm_dead_node_members] != $members || [status $n mm_dead_node_live_members] != $members} { return 0 }
    }
    return 1
}

# Return the nodes whose data cover of the origin id did not move in the last 2.5 seconds.
proc mmdn_cover_stopped {nodes id} {
    set stopped {}
    foreach n $nodes {
        if {![regexp -line [format {^mm_origin_[0-9]+:id=%s,.*data_cover=([0-9]+)} $id] [$n info multimaster] -> cover]} {set cover 0}
        if {[clock milliseconds] - $cover / 1000 > 2500} {lappend stopped $n}
    }
    return $stopped
}

# Start size nodes behind the proxies, and run body with nodes, net and size. links is a list of pairs "from to", or full.
proc mmdn_mesh {size links overrides body} {
    set code {
        set levels {}
        set nodes {}
        for {set i [expr {$size-1}]} {$i >= 0} {incr i -1} {
            lappend levels [expr {-$i}]
            lappend nodes [srv [expr {-$i}] client]
        }
        set net [mm_net_setup $levels]
        for {set i 0} {$i < $size} {incr i} {
            for {set j 0} {$j < $size} {incr j} {
                if {$i != $j && ($links eq {full} || [list $i $j] in $links)} {[lindex $nodes $i] replicaof add {*}[mm_net_addr $net $j]}
            }
        }
        wait_for_condition 200 100 {[mmdn_ready $nodes $size]} else {fail "the mesh is not ready:\n[mmdn_dump $nodes]"}
    }
    append code $body "\nmm_net_stop \$net\n"
    set overrides [concat {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-backlog-size 16384 mm-divergence-confirm-time 2 mm-dead-node-timeout 10} $overrides]
    for {set i 0} {$i < $size} {incr i} {
        set code [list start_server [list tags {"repl external:skip"} overrides $overrides] $code]
    }
    uplevel 1 [list set size $size]
    uplevel 1 [list set links $links]
    uplevel 1 $code
}

if {[mm_net_supported]} {
mmdn_mesh 3 full {mvcc-tombstone-max-age 0 multi-master-flow-control no} {
    lassign $nodes A B P
    set pid [status $P mm_origin_id]

    test {MM dead node: the majority removes a node that is cut off, its tombstones go by progress, and the node removes no one} {
        for {set i 0} {$i < 20} {incr i} {
            $A set old:$i v
            $B hset oldh:$i f v
            $P set oldp:$i v
            $A set keep:$i v
        }
        foreach n [list $A $B $P] {$n incrby cnt 10}
        $A sadd sset s1 s2
        $A hset shash h1 v h2 v
        $A zadd szset 1 z1 2 z2
        $A rpush slist l1 l2
        wait_for_condition 100 100 {[mmdn_equal $nodes] && [$P dbsize] == 85 && [$P get cnt] == 30} else {fail "no convergence before the cut"}
        after 3000
        wait_for_condition 200 100 {[mmdn_cover_stopped [list $A $B] $pid] eq {} && [mmdn_ready $nodes 3] && [mmdn_equal $nodes]} else {
            fail "the data cover of the third node does not move:\n[mmdn_dump $nodes]"
        }
        foreach n $nodes {$n config set rreplay-pending-max-entries 10}
        mm_net_cut $net {2} {0 1} reject
        set start [clock milliseconds]
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        for {set i 0} {$i < 20} {incr i} {
            $A del old:$i oldp:$i
            $B del oldh:$i
            $P set new:$i p
            $P incr cnt
            $P append str x
            $P hincrby hcnt f 1
            $P sadd set $i
        }
        $P sadd sset p
        $P hset shash p v
        $P zadd szset 3 p
        $P rpush slist p
        after 50
        $A incrby cnt 100
        $A sadd sset a
        $A srem sset s1
        $A hset shash a v
        $A hdel shash h1
        $A zadd szset 4 a
        $A zrem szset z1
        $A rpush slist a
        $A lrem slist 1 l1
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {
            $A set pad $pad
            $B set padb $pad
            $P set padp $pad
        }
        while {[clock milliseconds] - $start < 8000} {after 100}
        if {![mmdn_listed $A $pid] || ![mmdn_listed $B $pid]} {
            fail "the node was removed early, [expr {[clock milliseconds] - $start}] ms after the cut:\n[mmdn_dump $nodes]"
        }
        assert {[status $A mvcc_tombstones] >= 60}
        wait_for_condition 150 100 {
            ![mmdn_listed $A $pid] && ![mmdn_listed $B $pid] && [status $A mvcc_tombstones] == 0 && [status $B mvcc_tombstones] == 0 &&
            [status $A mm_mesh_closed] == 1 && [status $B mm_mesh_closed] == 1
        } else {
            fail "the node was not removed:\n[mmdn_dump $nodes]"
        }
        assert {[status $A mm_dead_node_removed] + [status $B mm_dead_node_removed] >= 1}
        foreach n [list $A $B] {
            assert_equal 1 [status $n mm_lsdb_retired]
            assert_equal 1 [status $n mm_dead_node_can_return]
            assert_equal 2 [status $n mm_dead_node_members]
        }
        assert {[status $A mm_dead_node_last_removed] eq $pid || [status $B mm_dead_node_last_removed] eq $pid}
        wait_for_condition 100 100 {[status $P mm_dead_node_silent] == 2} else {fail "the cut node sees no silence:\n[mmdn_dump $nodes]"}
        after 2000
        assert_equal 0 [status $P mm_dead_node_removed]
        assert_equal 2 [status $P mm_dead_node_refused]
        assert {[mmdn_listed $P [status $A mm_origin_id]] && [mmdn_listed $P [status $B mm_origin_id]]}
        verify_log_message 0 "*does not remove it: it has a live link state with 1 of 3 members*" 0
    }

    test {MM dead node: the removed node comes back with its data, its writes reach the others, and the deleted keys stay deleted} {
        mm_net_heal $net
        wait_for_condition 600 100 {[mmdn_ready $nodes 3] && [mmdn_equal $nodes] && [mmdn_count $A new:*] == 20 && [status $P mm_away_keys_pending] == 0} else {
            fail "no convergence:\n[mmdn_dump $nodes]"
        }
        foreach n $nodes {
            assert_equal {0 20 20} [list [mmdn_count $n old*] [mmdn_count $n keep:*] [mmdn_count $n new:*]]
            assert_equal {150 20 20 20} [list [$n get cnt] [$n strlen str] [$n hget hcnt f] [$n scard set]]
            assert_equal {a p s2} [lsort [$n smembers sset]]
            assert_equal {a h2 p} [lsort [$n hkeys shash]]
            assert_equal {z2 p a} [$n zrange szset 0 -1]
            assert_equal {a l2 p} [lsort [$n lrange slist 0 -1]]
            assert_equal 0 [status $n mm_lsdb_retired]
            assert_equal 0 [status $n mm_dead_node_silent]
        }
        foreach n $nodes {$n set after:[status $n mm_origin_id] v}
        wait_for_condition 100 100 {[mmdn_equal $nodes] && [mmdn_count $A after:*] == 3} else {fail "the writes after the return did not reach all nodes"}
        wait_for_condition 50 100 {[status $A mm_dead_node_can_return] == 0 && [status $B mm_dead_node_can_return] == 0} else {fail "the hold did not end:\n[mmdn_dump $nodes]"}
    }
}

mmdn_mesh 2 full {} {
    test {MM dead node: a mesh of 2 removes no one} {
        lassign $nodes A P
        mm_net_cut $net {1} {0} reject
        foreach n $nodes {
            wait_for_condition 200 100 {[status $n mm_dead_node_refused] == 1} else {fail "no refusal:\n[mmdn_dump $nodes]"}
        }
        after 2000
        foreach n $nodes {assert_equal {0 1 1 2} [list [status $n mm_dead_node_removed] [status $n mm_dead_node_silent] [status $n mm_dead_node_live_members] [status $n mm_dead_node_members]]}
        assert {[mmdn_listed $A [status $P mm_origin_id]] && [mmdn_listed $P [status $A mm_origin_id]]}
        mm_net_heal $net
        wait_for_condition 200 100 {[mmdn_ready $nodes 2]} else {fail "the mesh did not come back:\n[mmdn_dump $nodes]"}
    }
}

mmdn_mesh 3 full {} {
    lassign $nodes A B P
    set pid [status $P mm_origin_id]

    test {MM dead node: a node with links to a part of the mesh is not removed, also if it writes nothing} {
        mm_net_cut $net {2} {0} reject
        after 14000
        foreach n $nodes {assert_equal {0 0 3} [list [status $n mm_dead_node_removed] [status $n mm_dead_node_silent] [status $n mm_dead_node_live_members]]}
        assert {[mmdn_listed $A $pid]}
        mm_net_heal $net
        wait_for_condition 200 100 {[mmdn_ready $nodes 3]} else {fail "the mesh did not come back:\n[mmdn_dump $nodes]"}
    }

    test {MM dead node: a node that did not run for longer than the timeout removes no one, and no one removes it} {
        pause_process [srv -2 pid]
        after 13000
        foreach n [list $B $P] {assert_equal 0 [status $n mm_dead_node_removed]}
        resume_process [srv -2 pid]
        after 3000
        foreach n $nodes {assert_equal {0 0} [list [status $n mm_dead_node_removed] [status $n mm_lsdb_retired]]}
        verify_log_message -2 "*mm-dead-node-timeout: this process did not run for*" 0
        wait_for_condition 200 100 {[mmdn_ready $nodes 3]} else {fail "the mesh did not come back:\n[mmdn_dump $nodes]"}
    }

    test {MM dead node: a restart of a live node starts its time again, and no node removes another node early} {
        mm_net_cut $net {2} {0 1} reject
        set start [clock milliseconds]
        after 4000
        $B config rewrite
        restart_server -1 true false 1 save
        set B [srv -1 client]
        set nodes [list $A $B $P]
        while {[clock milliseconds] - $start < 9000} {
            assert_equal {0 0} [list [status $A mm_dead_node_removed] [status $B mm_dead_node_removed]]
            after 200
        }
        wait_for_condition 250 100 {![mmdn_listed $A $pid] && ![mmdn_listed $B $pid] && [status $A mm_lsdb_retired] == 1 && [status $B mm_lsdb_retired] == 1} else {fail "the node was not removed:\n[mmdn_dump $nodes]"}
        assert_equal 0 [status $B mm_dead_node_removed]
        assert_equal 1 [status $A mm_dead_node_removed]
        mm_net_heal $net
        wait_for_condition 300 100 {[mmdn_ready $nodes 3] && [mmdn_equal $nodes]} else {fail "the node did not come back:\n[mmdn_dump $nodes]"}
    }
}

mmdn_mesh 3 full {mm-dead-node-timeout 0} {
    lassign $nodes A B P
    set pid [status $P mm_origin_id]

    test {MM dead node: 0 turns the removal off, and a value below 10 is refused} {
        assert_error {*at least 10 seconds*} {$A config set mm-dead-node-timeout 9}
        $A set key v
        wait_for_condition 100 100 {[$P get key] eq {v}} else {fail "no convergence"}
        $P save
        $P set late v
        wait_for_condition 100 100 {[$A get late] eq {v}} else {fail "no convergence"}
        catch {exec kill -9 [srv 0 pid]}
        after 13000
        foreach n [list $A $B] {
            assert {[mmdn_listed $n $pid]}
            assert_equal {0 0 0} [list [status $n mm_dead_node_removed] [status $n mm_dead_node_silent] [status $n mm_lsdb_retired]]
        }
    }

    test {MM dead node: the silence before CONFIG SET counts, and MULTIMASTER FORGET ends the wait for the removed node} {
        $A config set mm-dead-node-timeout 10
        wait_for_condition 50 100 {![mmdn_listed $A $pid] && ![mmdn_listed $B $pid]} else {fail "the node was not removed:\n[mmdn_dump [list $A $B]]"}
        assert_equal {1 0} [list [status $A mm_dead_node_removed] [status $B mm_dead_node_removed]]
        wait_for_condition 50 100 {[status $A mm_dead_node_can_return] == 1 && [status $B mm_dead_node_can_return] == 1} else {fail "no hold"}
        $B multimaster forget $pid
        wait_for_condition 50 100 {[status $A mm_dead_node_can_return] == 0 && [status $B mm_dead_node_can_return] == 0} else {fail "the hold did not end"}
        assert_equal {1 1} [list [status $A mm_lsdb_retired] [status $B mm_lsdb_retired]]
    }

    test {MM dead node: a removed node that restarts from an old RDB is a member again} {
        restart_server 0 true false
        set P [srv 0 client]
        set nodes [list $A $B $P]
        assert_equal $pid [status $P mm_origin_id]
        wait_for_condition 300 100 {[status $A mm_lsdb_retired] == 0 && [mmdn_listed $A $pid] && [mmdn_equal $nodes] && [$P get late] eq {v}} else {fail "the node did not come back:\n[mmdn_dump $nodes]"}
        $P set back v
        wait_for_condition 100 100 {[$A get back] eq {v} && [$B get back] eq {v}} else {fail "a write of the node did not reach the others"}
    }
}

mmdn_mesh 5 full {} {
    test {MM dead node: a majority of 3 of 5 removes two nodes that stop at the same time} {
        set ids [lmap n [lrange $nodes 3 4] {status $n mm_origin_id}]
        foreach level {0 -1} {catch {exec kill -9 [srv $level pid]}}
        set live [lrange $nodes 0 2]
        foreach n $live {
            foreach id $ids {
                wait_for_condition 300 100 {![mmdn_listed $n $id] && [status $n mm_lsdb_retired] == 2} else {fail "the nodes were not removed:\n[mmdn_dump $live]"}
            }
            wait_for_condition 100 100 {[status $n mm_mesh_closed] == 1 && [status $n mm_dead_node_members] == 3} else {fail "the mesh is not closed:\n[mmdn_dump $live]"}
        }
    }
}
}

# A node with a clock that moves 1 hour back.
if {[mm_net_supported] && [mm_skew_shim] ne ""} {
    set skew [tmpfile dead_node_skew]
    set overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-dead-node-timeout 10}
    start_server_with_clock_skew $skew [list tags {"repl external:skip"} overrides $overrides] {
    start_server [list overrides $overrides] {
    start_server [list overrides $overrides] {
        test {MM dead node: a step of the clock of a live node removes no one} {
            set nodes [list [srv -2 client] [srv -1 client] [srv 0 client]]
            foreach i {0 1 2} {
                foreach j {0 1 2} {
                    if {$i != $j} {[lindex $nodes $i] replicaof add [srv [expr {$j - 2}] host] [srv [expr {$j - 2}] port]}
                }
            }
            wait_for_condition 200 100 {[mmdn_ready $nodes 3]} else {fail "the mesh is not ready:\n[mmdn_dump $nodes]"}
            foreach usec {-3600000000 0} {
                mm_skew_set $skew $usec
                after 13000
                foreach n $nodes {assert_equal {0 0 3} [list [status $n mm_dead_node_removed] [status $n mm_dead_node_silent] [status $n mm_dead_node_live_members]]}
            }
            verify_log_message -2 "*mm-dead-node-timeout: this process did not run for*" 0
        }
    }
    }
    }
}
