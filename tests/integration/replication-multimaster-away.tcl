# A node that was away until the GC removed the tombstones of its peers (mvcc-tombstone-max-age,
# mvcc-tombstone-max-memory) comes back. The keys that the peers deleted stay deleted, and the writes that only the
# returning node has stay. A missing key is a delete only if the node without the key had each write of it: a node that
# lost data in a crash, or that evicted keys, deletes nothing on its peers.

proc mma_count {n pattern} { llength [$n keys $pattern] }

# Return 1 if all nodes have the same keys and data. Each node is compared with one read of the first node: with a new
# read for each node, a merge between two reads made nodes with different data equal.
proc mma_equal {nodes} {
    set first {}
    foreach n $nodes {
        set state [list [status $n mm_digest] [lsort [$n keys *]]]
        if {$first eq {}} { set first $state }
        if {$state ne $first} { return 0 }
    }
    return 1
}

# Wait until each node knows that it has all writes of its peers up to now (data_cover of each origin): a missing key is a
# delete only with this proof. The heartbeats bring it, one each second.
proc mma_wait_covered {nodes} {
    set now [clock microseconds]
    foreach n $nodes {
        wait_for_condition 100 100 {[mma_count_covered $n $now] >= [llength $nodes] - 1} else {
            fail "a node does not know that it has the writes of its peers up to $now: [$n info multimaster]"
        }
    }
}

# The number of origins of n whose data cover is at least clock.
proc mma_count_covered {n clock} {
    set count 0
    foreach {-> cover} [regexp -all -inline {,data_cover=([0-9]+)} [$n info multimaster]] {
        if {$cover >= $clock} {incr count}
    }
    return $count
}

# Start size nodes behind the proxies in a full mesh, and run body with nodes, net and size. The GC by age removes the
# tombstones also while a peer can lack the deletes (mm-hold-tombstones no), as it does above the memory limit.
proc mma_mesh {size overrides body} {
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
                if {$i != $j} {[lindex $nodes $i] replicaof add {*}[mm_net_addr $net $j]}
            }
        }
        wait_for_condition 100 100 {[lsort -unique [lmap n $nodes {status $n mm_mesh_closed}]] eq 1} else {fail "the mesh did not close"}
    }
    append code $body "\nmm_net_stop \$net\n"
    set overrides [concat {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-backlog-size 16384 mm-divergence-confirm-time 2 mm-hold-tombstones no} $overrides]
    for {set i 0} {$i < $size} {incr i} {
        set code [list start_server [list tags {"repl external:skip"} overrides $overrides] $code]
    }
    uplevel 1 [list set size $size]
    uplevel 1 $code
}

# On two nodes: 20 keys that A deletes while P is cut. The deletes are lost, and the GC of A removed their tombstones.
proc mma_lost_deletes {A P net} {
    for {set i 0} {$i < 20} {incr i} {$A set old:$i v}
    wait_for_condition 100 100 {[$P dbsize] == 20} else {fail "no convergence before the cut"}
    mma_wait_covered [list $A $P]
    mm_net_cut $net {1} {0} reject
    wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
    for {set i 0} {$i < 20} {incr i} {$A del old:$i}
    set pad [string repeat x 500]
    for {set i 0} {$i < 60} {incr i} {
        $A set pad $pad
        $P set padp $pad
    }
    foreach n [list $A $P] {$n config set mvcc-tombstone-max-age 2}
    wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0} else {fail "[status $A mvcc_tombstones] tombstones"}
}

if {[mm_net_supported]} {
foreach {size how aof forkless} {2 age no yes 3 memory yes no} {
    set policy [expr {$forkless ? "prefer-forkless" : "require-fork"}]
    mma_mesh $size [list rreplay-pending-max-entries 10 appendonly $aof forkless-infrastructure-enabled $forkless forkless-policy $policy] {
        test "MM away: keys that the peers deleted while a node was away stay deleted, $size nodes, tombstones removed by $how, $policy" {
            set A [lindex $nodes 0]
            set P [lindex $nodes end]
            set last [expr {$size-1}]
            for {set i 0} {$i < 20} {incr i} {
                $A set old:$i v
                $A hset oldh:$i f1 v f2 v
                $P set oldp:$i v
                $A rpush oldl:$i a b
                $A set keep:$i v
            }
            wait_for_condition 100 100 {[mma_equal $nodes] && [mma_count $P *] == 100} else {fail "no convergence before the cut"}
            mma_wait_covered $nodes
            mm_net_cut $net [list $last] [lrange {0 1} 0 [expr {$size-2}]] reject
            wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
            for {set i 0} {$i < 20} {incr i} {
                $P set new:$i p
                $A del old:$i oldh:$i oldp:$i oldl:$i
            }
            # The replay queues have 10 entries and the backlog has 16 KB, so the deletes are lost.
            set pad [string repeat x 500]
            for {set i 0} {$i < 60} {incr i} {
                $A set pad $pad
                $P set padp $pad
            }
            after 2500
            foreach n $nodes {
                if {$how eq {age}} {$n config set mvcc-tombstone-max-age 2} else {$n config set mvcc-tombstone-max-memory 1}
            }
            foreach n [lrange $nodes 0 end-1] {
                wait_for_condition 100 100 {[status $n mvcc_tombstones] == 0} else {fail "[status $n mvcc_tombstones] tombstones"}
            }
            assert_equal 80 [mma_count $P old*]
            set last_save [status $P rdb_last_save_time]
            if {$forkless} {
                # The first save fails its check (a change without its hook), so the next one uses fork. The full syncs of P use
                # fork (no disk space), so that the save that waits is the save before the removal.
                $P debug mm-snapshot sync-free 1000
                $P debug mm-snapshot pause clocks 1
                $P debug mm-snapshot drop-hook all
            }
            mm_net_heal $net
            if {$forkless} {
                wait_for_condition 300 100 {[string match "table=clocks*" [$P debug mm-snapshot status]]} else {fail "no forkless save before the removal"}
                for {set i 0} {$i < 20} {incr i} {$P set keep:$i w}
                $P debug mm-snapshot resume
                wait_for_condition 100 100 {[status $P mm_snapshot_restarts] == 1} else {fail "the save did not fail"}
                $P debug mm-snapshot drop-hook none
            }
            wait_for_condition 600 100 {[mma_equal $nodes] && [mma_count $P new:*] == 20 && [mma_count $A new:*] == 20 && [status $P mm_away_keys_pending] == 0} else {
                fail "no convergence: [lmap n $nodes {list [mma_count $n old*] [mma_count $n new:*] [status $n mm_digest]}]"
            }
            foreach n $nodes {
                assert_equal {0 20 20} [list [mma_count $n old*] [mma_count $n keep:*] [mma_count $n new:*]]
                $n debug mm-tombstone-check
            }
            assert_equal {} [cmdrstat del $P]
            assert_equal 80 [status $P mm_away_keys_removed]
            assert_equal 0 [status $A mm_away_keys_removed]
            if {$aof} {
                $P debug loadaof
                assert_equal {0 20 20} [list [mma_count $P old*] [mma_count $P keep:*] [mma_count $P new:*]]
            }
        }

        test "MM away: the node saved an RDB with the keys before it removed them, $size nodes, $policy" {
            set files [glob -directory [lindex [$P config get dir] 1] mm-removed-*.rdb]
            assert_equal 1 [llength $files]
            assert_equal 1 [status $P mm_away_saves]
            assert_equal 0 [status $P mm_away_save_errors]
            if {$forkless} {
                assert_equal 1 [status $P mm_snapshot_check_failures]
                assert_equal $last_save [status $P rdb_last_save_time]
                assert_equal none [status $P rdb_last_bgsave_type]
                verify_log_message 0 "*MM merge: a thread saves an RDB*" 0
                verify_log_message 0 "*MM merge: a child saves an RDB*" 0
            }
            assert_match "*RDB looks OK*" [exec src/valkey-check-rdb [lindex $files 0]]
            assert_match "*122 keys read*" [exec src/valkey-check-rdb [lindex $files 0]]
        }
    }
}

mma_mesh 2 {rreplay-pending-max-entries 10 mm-set-conflict add-wins} {
    start_server [list overrides {save {} active-replica no multi-master no repl-diskless-sync-delay 0}] {
        test {MM away: with add-wins an add that no remove saw stays, a removed set stays removed, and a plain replica gets the removes} {
            lassign $nodes A P
            set R [srv 0 client]
            $R replicaof [srv -1 host] [srv -1 port]
            for {set i 0} {$i < 20} {incr i} {
                $A sadd gone:$i m
                $P sadd won:$i m
            }
            wait_for_condition 100 100 {[mma_equal $nodes] && [$P dbsize] == 40 && [$R dbsize] == 40} else {fail "no convergence before the cut"}
            mma_wait_covered $nodes
            mm_net_cut $net {1} {0} reject
            wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
            for {set i 0} {$i < 20} {incr i} {
                $P sadd won:$i x
                $A srem gone:$i m
                $A srem won:$i m
            }
            assert_equal 0 [$A dbsize]
            set pad [string repeat x 500]
            for {set i 0} {$i < 60} {incr i} {
                $A set pad $pad
                $P set padp $pad
            }
            foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
            wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0} else {fail "[status $A mvcc_tombstones] tombstones"}
            mm_net_heal $net
            wait_for_condition 600 100 {[mma_equal $nodes] && [$A dbsize] == 22 && [status $P mm_away_keys_pending] == 0} else {
                fail "no convergence: [lmap n $nodes {list [mma_count $n gone:*] [mma_count $n won:*] [status $n mm_digest]}]"
            }
            for {set i 0} {$i < 20} {incr i} {
                foreach n $nodes {assert_equal 1 [$n sismember won:$i x]}
            }
            assert_equal 20 [status $P mm_away_keys_removed]
            wait_for_condition 100 100 {[$R dbsize] == 22 && [status $R mm_digest] eq [status $P mm_digest]} else {
                fail "the replica has [$R dbsize] keys"
            }
        }
    }
}

# The RDB of the restart has the link to A, so A delays its full syncs until the test removed this link.
mma_mesh 2 {rreplay-pending-max-entries 10} {
    test {MM away: if the save fails the keys stay, no peer takes them back, and a merge after a restart removes them} {
        lassign $nodes A P
        mma_lost_deletes $A $P $net
        # Each child of P needs some seconds. Kill the child that saves the keys, not a child that sends the data to A.
        $P config set rdb-key-save-delay 200000
        mm_net_heal $net
        wait_for_condition 300 100 {[count_log_message 0 "saves an RDB with 20 keys"] == 1} else {fail "no save"}
        exec kill -9 [get_child_pid 0]
        wait_for_condition 100 100 {[status $P mm_away_save_errors] == 1} else {fail "no save error"}
        $P config set rdb-key-save-delay 0
        wait_for_condition 300 100 {[$A exists padp] == 1 && [status $A mm_mesh_closed] == 1} else {fail "A did not merge from P"}
        after 3000
        assert_equal {20 20 0} [list [status $P mm_away_keys_pending] [mma_count $P old:*] [mma_count $A old:*]]
        assert_equal 0 [status $P mm_away_keys_removed]

        $P save
        $A config set repl-diskless-sync-delay 60
        $A replicaof no one
        restart_server 0 true false 1 nosave
        set P [srv 0 client]
        $P replicaof no one
        $A config set repl-diskless-sync-delay 0
        assert_equal {0 20} [list [status $P mm_away_keys_pending] [mma_count $P old:*]]
        $P config set mvcc-tombstone-max-age 2
        $P replicaof add [srv -1 host] [srv -1 port]
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 300 100 {[status $P mm_away_keys_removed] == 20 && [mma_equal [list $A $P]]} else {
            fail "A has [mma_count $A old:*] old keys, P has [mma_count $P old:*], [status $P mm_away_keys_removed] removed"
        }
        assert_equal {0 0} [list [mma_count $A old:*] [mma_count $P old:*]]
    }
}

foreach {where who} {0 {the node that deleted them} 1 {the node that was away}} {
    mma_mesh 2 {rreplay-pending-max-entries 10} {
        test "MM away: with mm-remove-deleted-keys no on $who the keys come back on both nodes" {
            lassign $nodes A P
            [lindex $nodes $where] config set mm-remove-deleted-keys no
            mma_lost_deletes $A $P $net
            mm_net_heal $net
            wait_for_condition 300 100 {[mma_equal $nodes] && [$A dbsize] == 22} else {fail "A has [$A dbsize] keys, P has [$P dbsize]"}
            after 3000
            assert_equal {20 20} [list [mma_count $A old:*] [mma_count $P old:*]]
            foreach n $nodes {
                assert_equal {0 0 0} [list [status $n mm_away_keys_refused] [status $n mm_away_keys_removed] [status $n mm_away_keys_pending]]
            }
        }
    }
}

mma_mesh 2 {rreplay-pending-max-entries 10 mm-divergence-repair yes} {
    test {MM away: mm-remove-deleted-keys no while keys wait for the save keeps them, and yes later does not remove them} {
        lassign $nodes A P
        mma_lost_deletes $A $P $net
        $P config set rdb-key-save-delay 200000
        mm_net_heal $net
        wait_for_condition 300 100 {[status $P mm_away_keys_pending] == 20} else {fail "P found no deleted keys"}
        $P config set mm-remove-deleted-keys no
        assert_equal 0 [status $P mm_away_keys_pending]
        $P config set rdb-key-save-delay 0
        wait_for_condition 600 100 {[mma_equal $nodes] && [$A dbsize] == 22} else {fail "A has [$A dbsize] keys, P has [$P dbsize]"}
        $P config set mm-remove-deleted-keys yes
        $A debug change-repl-id
        $P debug change-repl-id
        after 5000
        wait_for_condition 300 100 {[mma_equal $nodes]} else {fail "no convergence"}
        assert_equal {20 20 0} [list [mma_count $A old:*] [mma_count $P old:*] [status $P mm_away_keys_removed]]
    }
}

mma_mesh 2 {rreplay-pending-max-entries 10} {
    test {MM away: the keys and the elements that a peer deleted stay deleted when the nodes had a flush before} {
        lassign $nodes A P
        $A set flushed v
        wait_for_condition 100 100 {[$P exists flushed] == 1} else {fail "no convergence before the flush"}
        $A flushall
        wait_for_condition 100 100 {[$P dbsize] == 0} else {fail "no flush"}
        for {set i 0} {$i < 100} {incr i} {$A set keep:$i v}
        for {set i 0} {$i < 20} {incr i} {
            $A set old:$i v
            $A hset oldh:$i f v
            $A hset part:$i f v
        }
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        for {set i 0} {$i < 20} {incr i} {
            $A del old:$i oldh:$i part:$i
            $P hset part:$i new p
        }
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {
            $A set pad $pad
            $P set padp $pad
        }
        $A config set mvcc-tombstone-max-age 2
        wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0} else {fail "[status $A mvcc_tombstones] tombstones"}
        # The node that deleted the keys merges first, when the other node still has them.
        $P debug mm-repair-pause 1
        mm_net_heal $net
        wait_for_condition 300 100 {[$A exists padp]} else {fail "no merge"}
        assert_equal 0 [mma_count $A old*]
        $P debug mm-repair-pause 0
        wait_for_condition 300 100 {[mma_equal $nodes] && [$A exists padp] && [status $P mm_away_keys_pending] == 0} else {
            fail "no convergence: old keys [mma_count $A old*] [mma_count $P old*]"
        }
        foreach n $nodes {
            assert_equal {0 100} [list [mma_count $n old*] [mma_count $n keep:*]]
            for {set i 0} {$i < 20} {incr i} {assert_equal {new p} [$n hgetall part:$i]}
        }
    }
}

foreach how {eviction script} {
mma_mesh 2 {maxmemory-policy allkeys-random} {
    test "MM away: a key that a node removed on its own is not a delete for its peer ($how)" {
        lassign $nodes A P
        for {set i 0} {$i < 50} {incr i} {$A set ev:$i v}
        wait_for_condition 100 100 {[mma_count $P ev:*] == 50} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        if {$how eq {script}} {
            $A eval {server.set_repl(server.REPL_NONE); for _, k in ipairs(server.call('keys', 'ev:*')) do server.call('del', k) end} 0
        } else {
            $A config set replica-ignore-maxmemory no
            $A config set maxmemory 1
        }
        wait_for_condition 100 100 {[$A dbsize] == 0} else {fail "[$A dbsize] keys"}
        $A config set maxmemory 0
        $A set after v
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0} else {fail "[status $A mvcc_tombstones] tombstones"}
        $A debug change-repl-id
        $P replicaof no one
        mm_net_heal $net
        $P replicaof add {*}[mm_net_addr $net 0]
        wait_for_condition 300 100 {[$P exists after] == 1 && [status $P mm_mesh_closed] == 1} else {fail "P did not merge from A"}
        after 3000
        assert_equal 51 [$P dbsize]
        assert_equal 0 [expr {[status $P mm_away_keys_removed] + [status $A mm_away_keys_refused]}]
    }
}
}
}

# Add, remove and read an element of a collection. A stream entry has the element as value, and an ID of its own.
proc mma_elem_id {e} { return [dict get {o1 1-1 o2 1-2 k1 1-3 n1 2-1 n2 2-2 a1 3-1 x1 4-1} $e] }
proc mma_elem_add {n type key e} {
    switch $type {
        hash {$n hset $key $e v}
        set {$n sadd $key $e}
        zset {$n zadd $key 1 $e}
        stream {$n xadd $key [mma_elem_id $e] f $e}
        list {$n rpush $key $e}
        pathhash {$n phmset $key /p FIELDS 1 $e v}
    }
}
proc mma_elem_rem {n type key e} {
    switch $type {
        hash {$n hdel $key $e}
        set {$n srem $key $e}
        zset {$n zrem $key $e}
        stream {$n xdel $key [mma_elem_id $e]}
        list {$n lrem $key 0 $e}
        pathhash {$n phdel $key /p $e}
    }
}
proc mma_elems {n type key} {
    switch $type {
        hash {lsort [$n hkeys $key]}
        set {lsort [$n smembers $key]}
        zset {lsort [$n zrange $key 0 -1]}
        stream {lsort [lmap x [$n xrange $key - +] {lindex $x 1 1}]}
        list {lsort [$n lrange $key 0 -1]}
        pathhash {lsort [dict keys [$n phgetall $key /p]]}
    }
}
# Return "" if key has the elements want on each node, else the elements of each node.
proc mma_elems_differ {nodes type key want} {
    set got [lmap n $nodes {mma_elems $n $type $key}]
    foreach g $got {if {$g ne $want} {return "$type $key has $got, not $want"}}
    return ""
}

# Wait until all nodes have all writes up to now, each node knows it, and the GC removed the state of these writes: the
# usual state of nodes that were in sync for some seconds before a cut.
proc mma_wait_settled {nodes} {
    set now [clock microseconds]
    mma_wait_covered $nodes
    foreach n $nodes {
        wait_for_condition 200 100 {[status $n mvcc_gc_progress_clock] >= $now && [status $n mvcc_element_clocks] == 0} else {
            fail "the GC did not pass $now: [status $n mvcc_gc_progress_clock], [status $n mvcc_element_clocks] element clocks"
        }
    }
}

# Two nodes with the elements o1, o2 and k1 in each key that keys gives (a list of type and key). The link is cut, and P
# has n1 as new element of the keys *:early before the writes of A in body, and of the keys *:late after the GC of A.
# Then the GC of A removed all tombstones, and the frames of both nodes are lost. The body can restart the node P.
proc mma_elem_outage {A P net keys body {before_cut {mma_wait_covered [list $A $P]}}} {
    foreach {type key} $keys {foreach e {o1 o2 k1} {mma_elem_add $A $type $key $e}}
    wait_for_condition 100 100 {[mma_equal [list $A $P]]} else {fail "no convergence before the cut"}
    eval $before_cut
    mm_net_cut $net {1} {0} reject
    wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
    foreach {type key} $keys {if {[string match *:early $key]} {mma_elem_add $P $type $key n1}}
    after 10
    uplevel 1 $body
    set P [uplevel 1 {set P}]
    set pad [string repeat x 500]
    for {set i 0} {$i < 60} {incr i} {
        $A set pad $pad
        $P set padp $pad
    }
    $A config set mvcc-tombstone-max-age 2
    wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0 && [status $A mvcc_element_clocks] == 0} else {
        fail "[status $A mvcc_tombstones] tombstones, [status $A mvcc_element_clocks] element clocks"
    }
    foreach {type key} $keys {if {[string match *:late $key]} {mma_elem_add $P $type $key n1}}
}

if {[mm_net_supported]} {
foreach {conflict types} {lww {hash set zset stream list pathhash} add-wins set} {
mma_mesh 2 [list rreplay-pending-max-entries 10 multi-master-flow-control no mm-set-conflict $conflict appendonly yes] {
    start_server [list overrides {save {} appendonly yes active-replica no multi-master no repl-diskless-sync-delay 0}] {
        lassign $nodes A P
        set R [srv 0 client]
        $R replicaof [srv -1 host] [srv -1 port]
        set keys {}
        foreach type $types {
            foreach how {del rem} {foreach when {early late} {lappend keys $type $type:$how:$when}}
            lappend keys $type $type:both:late
        }
        set want {del:early n1 del:late n1 rem:early {k1 n1} rem:late {k1 n1} both:late {a1 n1}}

        test "MM away: the elements that a peer deleted stay deleted in a key that got a new element, and the new element stays ($conflict)" {
            mma_elem_outage $A $P $net $keys {
                foreach {type key} $keys {
                    switch -glob $key {
                        *:del:* {$A del $key}
                        *:rem:* {foreach e {o1 o2} {mma_elem_rem $A $type $key $e}}
                        *:both:* {
                            $A del $key
                            mma_elem_add $A $type $key a1
                        }
                    }
                }
            }
            mm_net_heal $net
            wait_for_condition 300 100 {[status $P mm_mesh_closed] == 1 && [$A exists padp] && [$P exists pad]} else {fail "no merge"}
            wait_for_condition 300 100 {[mma_equal $nodes] && [status $P mm_away_keys_pending] == 0 && [status $P mm_content_digest] eq [status $A mm_content_digest]} else {fail "no convergence"}
            set bad {}
            foreach type $types {
                foreach {key elems} $want {
                    set differ [mma_elems_differ $nodes $type $type:$key $elems]
                    if {$differ ne ""} {lappend bad $differ}
                }
            }
            assert_equal {} $bad
            assert {[status $A mm_away_elements_refused] + [status $P mm_away_elements_removed] > 0}
            foreach n $nodes {$n debug mm-tombstone-check}
        }

        test "MM away: a plain replica and the AOF of both have the removes of the elements ($conflict)" {
            wait_for_condition 100 100 {[$R dbsize] == [$P dbsize] && [status $R mm_digest] eq [status $P mm_digest] && [$R debug digest] eq [$P debug digest]} else {
                fail "the replica has other data than its primary"
            }
            wait_for_condition 300 100 {[status $P aof_rewrite_scheduled] == 0 && [status $P aof_rewrite_in_progress] == 0} else {
                fail "the AOF rewrite after the merge does not end"
            }
            set before [$P debug digest]
            foreach n [list $P $R] {
                waitForBgrewriteaof $n
                $n debug loadaof
                assert_equal $before [$n debug digest]
            }
            foreach type $types {
                foreach {key elems} $want {assert_equal "" [mma_elems_differ [list $P $R] $type $type:$key $elems]}
            }
        }
    }
}
}

mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no} {
    test {MM away: an old element that the returning node wrote again stays, also after a GC that removed the clock of an LSET} {
        lassign $nodes A P
        set keys {hash hash:late zset zset:late list list:late}
        mma_elem_outage $A $P $net $keys {
            foreach {type key} $keys {$A del $key}
            $P hset hash:late o1 v2
            $P zadd zset:late 2 o1
            $P lset list:late 0 o1b
        }
        mm_net_heal $net
        wait_for_condition 300 100 {[$A exists padp] && [mma_equal $nodes] && [status $P mm_away_keys_pending] == 0} else {fail "no convergence"}
        assert_equal "" [mma_elems_differ $nodes hash hash:late {n1 o1}]
        assert_equal "" [mma_elems_differ $nodes zset zset:late {n1 o1}]
        assert_equal "" [mma_elems_differ $nodes list list:late {n1 o1b}]
        foreach n $nodes {
            assert_equal v2 [$n hget hash:late o1]
            assert_equal 2 [$n zscore zset:late o1]
        }

        # The GC of P removes the clock of the LSET. The list does not show which element it wrote, so all of them stay.
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        $P lset list:late 0 o1c
        $A del list:late
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {
            $A set pad $pad
            $P set padp $pad
        }
        $P config set mvcc-tombstone-max-age 2
        foreach n $nodes {wait_for_condition 100 100 {[status $n mvcc_tombstones] == 0 && [status $n mvcc_element_clocks] == 0} else {fail "no GC"}}
        $P rpush list:late n2
        mm_net_heal $net
        wait_for_condition 300 100 {[$A llen list:late] == 3 && [mma_equal $nodes] && [status $P mm_away_keys_pending] == 0} else {
            fail "A has [$A lrange list:late 0 -1], P has [$P lrange list:late 0 -1]"
        }
        after 3000
        assert_equal "" [mma_elems_differ $nodes list list:late {n1 n2 o1c}]
    }
}

mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no aof-use-rdb-preamble no} {
    test {MM away: after a restart from an AOF without an RDB part, a list with an LSET that the GC removed keeps its elements} {
        lassign $nodes A P
        $P config set appendonly yes
        waitForBgrewriteaof $P
        set keys {hash hash:late list list:late}
        mma_elem_outage $A $P $net $keys {
            foreach {type key} $keys {$A del $key}
            $P lset list:late 0 o1b
            $P config set mvcc-tombstone-max-age 2
            wait_for_condition 100 100 {[status $P mvcc_element_clocks] == 0} else {fail "no GC"}
        }
        waitForBgrewriteaof $P
        $P bgrewriteaof
        waitForBgrewriteaof $P
        $P config rewrite
        restart_server 0 true false
        set P [srv 0 client]
        set nodes [list $A $P]
        assert_equal {o1b o2 k1 n1} [$P lrange list:late 0 -1]
        mm_net_heal $net
        wait_for_condition 300 100 {[$A exists padp] && [$P exists pad] && [mma_equal $nodes] && [status $P mm_away_keys_pending] == 0} else {fail "no convergence"}
        after 3000
        assert_equal "" [mma_elems_differ $nodes hash hash:late n1]
        assert_equal "" [mma_elems_differ $nodes list list:late {k1 n1 o1b o2}]
    }
}

# Two nodes. A merges first. Then P merges, and it saves an RDB for about 10 seconds before it removes the elements that A
# deleted. Return when the GC cutoff of P passed all these writes (some heartbeats after the merge). The save still runs.
# gc: the GC of A removes the clocks of the new elements, and the tombstones of the list elements of P that A refused, before
# the merge of P (yes), or not (no), or it can do so (any).
proc mma_slow_save {A P net keys {gc any}} {
    mma_elem_outage $A $P $net $keys {foreach {type key} $keys {$A del $key}}
    set now [clock microseconds]
    if {$gc eq {no}} {$A debug mm-gc-pause 1}
    mm_net_control [lindex $net 1] "heal *"
    wait_for_condition 300 100 {[$A exists padp]} else {fail "A did not merge"}
    if {$gc eq {yes}} {wait_for_condition 100 100 {[status $A mvcc_element_clocks] == 0} else {fail "[status $A mvcc_element_clocks] element clocks"}}
    if {$gc eq {no}} {assert {[status $A mvcc_element_clocks] > 0}}
    $P config set rdb-key-save-delay [expr {10000000 / ([llength $keys] / 2 + 2)}]
    mm_net_heal $net
    wait_for_condition 300 100 {[status $P rdb_bgsave_in_progress] == 1 && [status $P mm_away_keys_pending] == [llength $keys] / 2} else {
        fail "[status $P mm_away_keys_pending] keys wait"
    }
    wait_for_condition 170 50 {[status $P mvcc_gc_progress_clock] > $now} else {fail "the GC of P does not go on"}
    after 500
    assert_equal {1 0} [list [status $P rdb_bgsave_in_progress] [status $P mm_away_elements_removed]]
}

foreach gc {no yes} {
    mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no} {
        test "MM away: the elements that a peer deleted go also after a save that is longer than the period of the GC, GC of the peer before the merge $gc" {
            lassign $nodes A P
            set keys {hash hash:late set set:late zset zset:late stream stream:late pathhash pathhash:late list list:late}
            mma_slow_save $A $P $net $keys $gc
            $P config set rdb-key-save-delay 0
            wait_for_condition 300 100 {[status $P mm_away_keys_pending] == 0 && [$A exists padp] && [mma_equal $nodes]} else {fail "no convergence"}
            foreach {type key} $keys {assert_equal "" [mma_elems_differ $nodes $type $key n1]}
            assert_equal 18 [status $P mm_away_elements_removed]
            $A debug mm-gc-pause 0
            wait_for_condition 100 100 {[status $P mvcc_element_clocks] == 0} else {fail "the GC does not go on with the keys"}
        }
    }
}

mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no} {
    test {MM away: a partial write during a long save keeps its element} {
        lassign $nodes A P
        $A hset hash:late c 5
        mma_slow_save $A $P $net {hash hash:late set set:late}
        $P hincrby hash:late c 1
        after 100
        assert_equal 1 [status $P rdb_bgsave_in_progress]
        $P config set rdb-key-save-delay 0
        wait_for_condition 300 100 {[status $P mm_away_keys_pending] == 0} else {fail "[status $P mm_away_keys_pending] keys wait"}
        assert_equal {6 {c n1}} [list [$P hget hash:late c] [lsort [$P hkeys hash:late]]]
        assert_equal n1 [$P smembers set:late]
    }
}

foreach end {FLUSHALL mm-remove-deleted-keys} {
    mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no} {
        test "MM away: the GC goes on with the keys that waited for the save after $end" {
            lassign $nodes A P
            mma_slow_save $A $P $net {hash hash:late set set:late}
            assert {[status $P mvcc_element_clocks] > 0}
            if {$end eq {FLUSHALL}} {
                $P flushall
                mma_elem_add $P hash hash:late o1
            } else {
                $P config set mm-remove-deleted-keys no
                assert_equal 0 [status $P mm_away_keys_pending]
                wait_for_condition 30 50 {[status $P mvcc_element_clocks] == 0} else {fail "[status $P mvcc_element_clocks] element clocks"}
                assert_equal 1 [status $P rdb_bgsave_in_progress]
            }
            $P config set rdb-key-save-delay 0
            wait_for_condition 300 100 {[status $P mm_away_keys_pending] == 0 && [status $P rdb_bgsave_in_progress] == 0} else {fail "[status $P mm_away_keys_pending] keys wait"}
            wait_for_condition 100 100 {[status $P mvcc_element_clocks] == 0} else {fail "[status $P mvcc_element_clocks] element clocks"}
            assert_equal [expr {$end eq {FLUSHALL} ? {o1} : {k1 n1 o1 o2}}] [mma_elems $P hash hash:late]
        }
    }
}

mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no} {
    test {MM away: a new write on a key that waits for the save keeps only the new element} {
        lassign $nodes A P
        set keys {hash hash:wait set set:wait zset zset:wait stream stream:wait list list:wait hash hash:late}
        mma_elem_outage $A $P $net $keys {foreach {type key} $keys {$A del $key}}
        $P config set rdb-key-save-delay 300000
        mm_net_heal $net
        wait_for_condition 300 100 {[status $P mm_away_keys_pending] == 6 && [status $P rdb_bgsave_in_progress] == 1} else {fail "[status $P mm_away_keys_pending] keys wait"}
        foreach {type key} $keys {mma_elem_add $P $type $key x1}
        $P config set rdb-key-save-delay 0
        wait_for_condition 300 100 {[status $P mm_away_keys_pending] == 0 && [$A exists padp] && [mma_equal $nodes]} else {fail "no convergence"}
        after 3000
        foreach {type key} $keys {
            assert_equal "" [mma_elems_differ $nodes $type $key [expr {[string match *:late $key] ? {n1 x1} : {x1}}]]
        }
    }
}

foreach {where who} {0 {the node that deleted them} 1 {the node that was away}} {
    mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no} {
        test "MM away: with mm-remove-deleted-keys no on $who the old elements come back, and no new element is lost" {
            lassign $nodes A P
            [lindex $nodes $where] config set mm-remove-deleted-keys no
            set keys {hash hash:late set set:late zset zset:late stream stream:late list list:late hash hrem:early set srem:early}
            mma_elem_outage $A $P $net $keys {
                foreach {type key} $keys {
                    if {[string match *:late $key]} {$A del $key} else {mma_elem_rem $A $type $key o1}
                }
            }
            mm_net_heal $net
            wait_for_condition 300 100 {[$A exists padp] && [mma_equal $nodes]} else {fail "no convergence"}
            after 3000
            foreach {type key} $keys {
                assert_equal "" [mma_elems_differ $nodes $type $key [expr {[string match *:late $key] ? {k1 n1 o1 o2} : {k1 n1 o2}}]]
            }
            foreach n $nodes {assert_equal {0 0} [list [status $n mm_away_elements_refused] [status $n mm_away_elements_removed]]}
        }
    }
}

mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no} {
    test {MM away: elements of a key that the peer removed without a delete stay} {
        lassign $nodes A P
        set keys {hash hash:late set set:late zset zset:late stream stream:late list list:late}
        mma_elem_outage $A $P $net $keys {
            $A eval {server.set_repl(server.REPL_NONE); for _, k in ipairs(KEYS) do server.call('del', k) end} 5 hash:late set:late zset:late stream:late list:late
        }
        mm_net_heal $net
        wait_for_condition 300 100 {[$A exists padp] && [mma_equal $nodes]} else {fail "no convergence"}
        after 3000
        foreach {type key} $keys {assert_equal "" [mma_elems_differ $nodes $type $key {k1 n1 o1 o2}]}
        foreach n $nodes {assert_equal {0 0} [list [status $n mm_away_elements_refused] [status $n mm_away_elements_removed]]}
    }
}
}

# The forced GC of P (max-age or max-memory) passes the writes of P in the outage. A key keeps one record of the elements
# whose clocks it removed. The keys incr:hash and incr:zset keep the clock of n1: their logs have an entry for the peer.
proc mma_forced_gc {P how keys} {
    if {$how eq {max-memory}} {
        for {set i 0} {$i < 2000} {incr i} {$P sadd junk member:$i}
        after 2100
        $P sadd junk last
        $P config set mvcc-tombstone-max-memory 200kb
        wait_for_condition 100 100 {[mma_state_bytes $P] <= 204800 && [status $P mvcc_element_records] >= $keys} else {
            fail "[mma_state_bytes $P] bytes, [status $P mvcc_element_records] records"
        }
    } else {
        $P config set mvcc-tombstone-max-age 2
        wait_for_condition 100 100 {[status $P mvcc_element_clocks] <= 2 && [status $P mvcc_element_records] >= $keys} else {
            fail "[status $P mvcc_element_clocks] element clocks, [status $P mvcc_element_records] records"
        }
    }
    $P debug mm-tombstone-check
}
proc mma_state_bytes {n} {
    expr {[status $n mvcc_tombstone_bytes] + [status $n mvcc_element_clock_bytes] + [status $n mvcc_element_record_bytes]}
}

if {[mm_net_supported]} {
# R is a plain replica of P, and A is away. The GC of P removes the partial writes that A lacks from the logs, and keeps their
# GC marks after mvcc-tombstone-max-age. R keeps them too, so after R becomes a node no key is in doubt.
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no multi-master-ops-keep-memory 0} {
    start_server {overrides {save {} active-replica no multi-master no repl-diskless-sync-delay 0}} {
        test {MM away: a plain replica keeps the old GC marks that its primary keeps for a node that is away} {
            lassign $nodes A P
            set R [srv 0 client]
            $R replicaof [srv -1 host] [srv -1 port]
            wait_for_sync $R
            foreach n [list $P $R] {$n config set mvcc-tombstone-max-age 2}
            for {set i 0} {$i < 20} {incr i} {$P incr mark:$i}
            mma_wait_settled $nodes
            mm_net_cut $net {1} {0} reject
            for {set i 0} {$i < 20} {incr i} {$P incrby mark:$i 5}
            for {set i 0} {$i < 20} {incr i} {$P set pad $i}
            after 3000
            for {set round 0} {$round < 3} {incr round} {
                $P incr round
                after 3000
            }
            wait_for_ofs_sync $P $R
            foreach n [list $P $R] {
                set marks {}
                for {set i 0} {$i < 20} {incr i} {lappend marks [$n debug mm-gc-mark mark:$i]}
                lappend all $marks
            }
            assert_match "*[status $P mm_origin_id]*" [lindex $all 0 0]
            assert_equal [lindex $all 0] [lindex $all 1]
        }
    }
}
}

# The GC of the node that was away also passes its own writes of the outage. The keys incr:only and incr:zonly have only
# partial writes in the outage, and the GC removed their element entries before it, as all nodes had them. Keys incr:
# a partial write (HINCRBY, ZINCRBY, INCR) has no clock of its element or key, and it must not get lost.
if {[mm_net_supported]} {
foreach {conflict how restart types} {
    lww max-age no {hash set zset stream list pathhash}
    lww max-memory aof {hash set zset stream list pathhash}
    lww max-age rdb {hash set zset stream list pathhash}
    add-wins max-age no set
} {
mma_mesh 2 [list rreplay-pending-max-entries 10 multi-master-flow-control no mm-set-conflict $conflict] {
    start_server [list overrides {save {} active-replica no multi-master no repl-diskless-sync-delay 0}] {
        lassign $nodes A P
        set R [srv 0 client]
        $R replicaof [srv -1 host] [srv -1 port]
        if {$restart eq {aof}} {
            $P config set appendonly yes
            waitForBgrewriteaof $P
        } elseif {$restart eq {rdb}} {
            $P config set save "3600 1000000"
        }
        $P config rewrite
        set keys {}
        foreach type $types {
            foreach what {del rem both} {lappend keys $type $type:$what:early}
        }

        test "MM away: the elements that a peer deleted stay deleted after a GC by $how on the node that was away, restart $restart ($conflict)" {
            $A hset incr:hash f 1 g 1
            $A zadd incr:zset 1 f 1 g
            for {set i 0} {$i < 10} {incr i} {
                $A hset incr:only$i f 1 g 1
                $A zadd incr:zonly$i 1 f 1 g
                $A incr incr:str$i
            }
            $A set incr:old 1
            $A incr incr:old
            mma_wait_settled $nodes
            mma_elem_outage $A $P $net $keys {
                $P hset incr:hash n1 1
                $P zadd incr:zset 1 n1
                $P hincrby incr:hash f 5
                $P zincrby incr:zset 5 f
                for {set i 0} {$i < 10} {incr i} {
                    $P hincrby incr:only$i f 5
                    $P zincrby incr:zonly$i 5 f
                    $P incrby incr:str$i 5
                    $A del incr:only$i incr:zonly$i incr:str$i
                }
                $A del incr:hash incr:zset incr:old
                foreach {type key} $keys {
                    switch -glob $key {
                        *:del:* {$A del $key}
                        *:rem:* {foreach e {o1 o2} {mma_elem_rem $A $type $key $e}}
                        *:both:* {
                            $A del $key
                            mma_elem_add $A $type $key a1
                        }
                    }
                }
                mma_forced_gc $P $how [llength [lsearch -all -inline -not -exact $types list]]
                if {$restart ne {no}} {
                    restart_server -1 true false
                    set P [srv -1 client]
                    set nodes [list $A $P]
                    $P config set rreplay-pending-max-entries 1000
                    assert {[status $P mvcc_element_records] > 0}
                }
                foreach {type key} $keys {if {[string match *:rem:* $key]} {mma_elem_add $P $type $key n2}}
                after 3000
                $P debug mm-tombstone-check
            }
            mm_net_heal $net
            wait_for_condition 300 100 {[status $P mm_mesh_closed] == 1 && [$A exists padp] && [$P exists pad]} else {fail "no merge"}
            wait_for_condition 300 100 {[mma_equal $nodes] && [status $P mm_away_keys_pending] == 0 && [status $P mm_content_digest] eq [status $A mm_content_digest]} else {fail "no convergence"}
            set bad {}
            foreach {type key} $keys {
                set want [dict get {del n1 rem {k1 n1 n2} both {a1 n1}} [lindex [split $key :] 1]]
                if {$key eq {list:both:early}} {set want a1}
                set differ [mma_elems_differ $nodes $type $key $want]
                if {$differ ne ""} {lappend bad $differ}
            }
            assert_equal {} $bad
            foreach n $nodes {
                assert_equal {f 6 n1 1} [lsort -stride 2 [$n hgetall incr:hash]]
                assert_equal {n1 1 f 6} [$n zrange incr:zset 0 -1 withscores]
                for {set i 0} {$i < 10} {incr i} {
                    assert_equal {{f 6} {f 6} 6} [list [$n hgetall incr:only$i] [$n zrange incr:zonly$i 0 -1 withscores] [$n get incr:str$i]]
                }
                assert_equal 0 [$n exists incr:old]
                $n debug mm-tombstone-check
            }
        }

        test "MM away: a plain replica of that node has the same data, and the records go when all nodes have the writes ($how, restart $restart, $conflict)" {
            wait_for_condition 200 100 {[$R dbsize] == [$P dbsize] && [status $R mm_digest] eq [status $P mm_digest] && [$R debug digest] eq [$P debug digest]} else {
                fail "the replica has other data than its primary"
            }
            foreach n [list $A $P $R] {
                wait_for_condition 200 100 {[status $n mvcc_element_records] == 0 && [status $n mvcc_element_record_bytes] == 0} else {
                    fail "[status $n mvcc_element_records] records, [status $n mvcc_element_record_bytes] bytes"
                }
            }
        }
    }
}
}
}

# The links of the two nodes come back one after the other, so the node first (0: A, 1: P) merges first. The other node merges
# after some full scans of the GC of P, which removes the element clocks again that this merge gave.
proc mma_heal_first {net first A P} {
    set n [lindex [list $A $P] $first]
    mm_net_control [lindex $net [expr {1 - $first}]] "heal *"
    wait_for_condition 300 100 {[$n exists [lindex {padp pad} $first]]} else {fail "the first node did not merge"}
    wait_for_condition 300 100 {[status $P mm_away_keys_pending] == 0} else {fail "[status $P mm_away_keys_pending] keys wait"}
    set scans [status $P mvcc_gc_key_clock_scans]
    wait_for_condition 300 100 {[status $P mvcc_gc_key_clock_scans] >= $scans + 20} else {fail "the GC does not run"}
    mm_net_heal $net
}

# P writes n1 during the cut, then A deletes the key and writes it again with a1. In the keys *:later P writes n2 after that. The
# GC of both nodes removes all these clocks. A never had n1, so it must stay on both nodes in each order of the merges, also
# with a repair. A list keeps the clock of the delete, so its n1 is a deleted element. Keys incr: f has a partial write of P in
# place of n1. The cut waits for the GC of the first writes: else the log of P keeps the clocks of f and g during the cut.
if {[mm_net_supported]} {
foreach {first repair} {1 no 0 no 1 yes} {
mma_mesh 2 [list rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair $repair] {
    lassign $nodes A P
    test "MM away: a new element stays when the peer deleted the key and wrote it again, node [lindex {A P} $first] merges first, repair $repair" {
        set keys {}
        foreach type {hash set zset stream list pathhash} {lappend keys $type $type:first $type $type:later}
        foreach when {first later} {
            $A hset incr:hash:$when f 1 g 1
            $A zadd incr:zset:$when 1 f 1 g
        }
        mma_elem_outage $A $P $net $keys {
            foreach {type key} $keys {mma_elem_add $P $type $key n1}
            foreach when {first later} {
                $P hincrby incr:hash:$when f 5
                $P zincrby incr:zset:$when 5 f
            }
            after 10
            foreach {type key} [concat $keys {hash incr:hash:first hash incr:hash:later zset incr:zset:first zset incr:zset:later}] {
                $A del $key
                mma_elem_add $A $type $key a1
            }
            after 10
            foreach {type key} [concat $keys {hash incr:hash:later zset incr:zset:later}] {
                if {[string match *:later $key]} {mma_elem_add $P $type $key n2}
            }
            $P config set mvcc-tombstone-max-age 2
            wait_for_condition 100 100 {[status $P mvcc_element_clocks] <= 2} else {fail "[status $P mvcc_element_clocks] element clocks"}
        } {mma_wait_settled [list $A $P]}
        mma_heal_first $net $first $A $P
        wait_for_condition 300 100 {[status $P mm_mesh_closed] == 1 && [$A exists padp] && [$P exists pad]} else {fail "no merge"}
        after 5000
        set bad {}
        foreach {type key} $keys {
            set want [expr {$type eq {list} ? {a1} : {a1 n1}}]
            if {[string match *:later $key]} {lappend want n2}
            set differ [mma_elems_differ $nodes $type $key $want]
            if {$differ ne ""} {lappend bad $differ}
        }
        foreach n $nodes w {A P} {foreach {when want} {first {a1 f} later {a1 f n2}} {
            if {[lsort [$n hkeys incr:hash:$when]] ne $want || [$n hget incr:hash:$when f] ne 6} {lappend bad "$w incr:hash:$when [$n hgetall incr:hash:$when]"}
            if {[lsort [$n zrange incr:zset:$when 0 -1]] ne $want || [$n zscore incr:zset:$when f] != 6} {lappend bad "$w incr:zset:$when [$n zrange incr:zset:$when 0 -1 withscores]"}
        }}
        assert_equal {} $bad
        wait_for_condition 300 100 {[mma_equal $nodes] && [status $P mm_content_digest] eq [status $A mm_content_digest]} else {fail "no convergence"}
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}
}
}

# Wait until the clock that all nodes have passed, which moves one time per second, is after now on each node.
proc mma_wait_tick {nodes} {
    set now [clock microseconds]
    foreach n $nodes {wait_for_condition 200 20 {[status $n mvcc_gc_progress_clock] > $now} else {fail "the safe clock does not move"}}
}

# P makes a partial write of an element during the cut, then A deletes the key and writes it again. P merges first and keeps
# the write. A must see in its own merge which element has a write that it never had. passed: all nodes passed the first
# write of the element before the cut, so the GC of P keeps no record of the key. held: they did not, and P runs no forced
# GC, so the element has its old clock and the newer partial write.
if {[mm_net_supported]} {
foreach first_write {passed held} {
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    lassign $nodes A P
    test "MM away: a partial write stays when the peer deleted the key and wrote it again, the first write is $first_write at the cut" {
        if {$first_write eq {held}} {mma_wait_tick $nodes}
        $A hset part:hash f 1 g 1
        $A zadd part:zset 1 f 1 g
        $A set part:str 1
        mma_elem_outage $A $P $net {} {
            $P hincrby part:hash f 5
            $P zincrby part:zset 5 f
            $P incrby part:str 5
            after 10
            $A del part:hash part:zset part:str
            $A hset part:hash a1 v
            $A zadd part:zset 1 a1
            $A incrby part:str 100
            after 10
            if {$first_write eq {passed}} {
                $P config set mvcc-tombstone-max-age 2
                wait_for_condition 100 100 {[status $P mvcc_element_clocks] == 0} else {fail "[status $P mvcc_element_clocks] element clocks"}
            }
        } [expr {$first_write eq {passed} ? {mma_wait_tick [list $A $P]} : {}}]
        mma_heal_first $net 1 $A $P
        wait_for_condition 300 100 {[status $P mm_mesh_closed] == 1 && [$A exists padp] && [$P exists pad]} else {fail "no merge"}
        after 5000
        set got {}
        foreach n $nodes {lappend got [list [lsort -stride 2 [$n hgetall part:hash]] [lsort -stride 2 [$n zrange part:zset 0 -1 withscores]] [$n get part:str]]}
        assert_equal {{{a1 v f 6} {a1 1 f 6} 106} {{a1 v f 6} {a1 1 f 6} 106}} $got
        wait_for_condition 300 100 {[mma_equal $nodes] && [status $P mm_content_digest] eq [status $A mm_content_digest]} else {fail "no convergence"}
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}
}
}

# P merges the counters of A first, and its memory limits then remove the writes of A from its logs. Only the GC mark of the key
# tells A that the value of P has them. Without the mark, A counts its own INCRBY two times in its merge. P has no record of
# the hash, so its old elements stay on both nodes.
if {[mm_net_supported]} {
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    lassign $nodes A P
    test "MM away: a counter has the writes of its own node one time after the peer is above its memory limit" {
        $P config set mvcc-tombstone-max-memory 200
        $A mset count:del 1 count:set 1
        $A hset count:hash f 1 g 1
        mma_elem_outage $A $P $net {} {
            $P incrby count:del 5
            $P incrby count:set 5
            $P hincrby count:hash f 5
            after 10
            $A del count:del count:hash
            $A hset count:hash a1 v
            $A set count:set 0
            $A incrby count:del 100
            $A incrby count:set 100
            $P config set mvcc-tombstone-max-age 2
            wait_for_condition 100 100 {[status $P mvcc_element_clocks] == 0} else {fail "[status $P mvcc_element_clocks] element clocks"}
        }
        mma_heal_first $net 1 $A $P
        wait_for_condition 300 100 {[status $P mm_mesh_closed] == 1 && [$A exists padp] && [$P exists pad]} else {fail "no merge"}
        assert_morethan [status $P mm_ops_kept_dropped] 0
        after 3000
        set want {106 100 {a1 v f 6 g 1}}
        assert_equal [list $want $want] [lmap n $nodes {concat [$n mget count:del count:set] [list [lsort -stride 2 [$n hgetall count:hash]]]}]
        # The marks go when all nodes have the writes.
        wait_for_condition 100 100 {[status $P mm_ops_gc_marks] == 0} else {fail "[status $P mm_ops_gc_marks] marks stay"}
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}
}

# The deletes and overwrites of a node while the frames wait in the queue: the type of the key, the command, and the value
# after it and a later partial write of 5 (field f) of the other node. Before it, a string has 1, and f and g have 1.
set mma_old_writes {
    del       str  {$n del $k}                      5
    unlink    str  {$n unlink $k}                   5
    expire    str  {$n pexpire $k 1}                5
    getdel    str  {$n getdel $k}                   5
    set       str  {$n set $k 100}                  105
    setex     str  {$n set $k 100 ex 1000}          105
    mset      str  {$n mset $k 100 other:$k 1}      105
    copy      str  {$n copy src:str $k replace}     105
    rename    str  {$n copy src:str tmp:$k; $n rename tmp:$k $k} 105
    del       hash {$n del $k}                      {f 5}
    unlink    hash {$n unlink $k}                   {f 5}
    expire    hash {$n pexpire $k 1}                {f 5}
    hdel      hash {$n hdel $k f}                   {f 5 g 1}
    hset      hash {$n hset $k f 100}               {f 105 g 1}
    hpexpire  hash {$n hpexpire $k 1 fields 1 f}    {f 5 g 1}
    copy      hash {$n copy src:hash $k replace}    {f 105}
    del       zset {$n del $k}                      {f 5}
    unlink    zset {$n unlink $k}                   {f 5}
    expire    zset {$n pexpire $k 1}                {f 5}
    zrem      zset {$n zrem $k f}                   {f 5 g 1}
    zadd      zset {$n zadd $k 100 f}               {f 105 g 1}
    zunion    zset {$n zunionstore $k 1 src:zset}   {f 105}
}

proc mma_doubt_value {n type k} {
    switch $type {
        str {return [$n get $k]}
        hash {return [lsort -stride 2 [$n hgetall $k]]}
        zset {
            set v {}
            foreach {m score} [$n zrange $k 0 -1 withscores] {lappend v $m $score}
            return [lsort -stride 2 $v]
        }
    }
}

proc mma_doubt_make {n type k} {
    switch $type {
        str {$n set $k 1}
        hash {$n hset $k f 1 g 1}
        zset {$n zadd $k 1 f 1 g}
    }
}

proc mma_doubt_add {n type k} {
    switch $type {
        str {$n incrby $k 5}
        hash {$n hincrby $k f 5}
        zset {$n zincrby $k 5 f}
    }
}

# The GC of the returning node passed the partial writes that it did during the outage, and no frame was lost: the
# deletes and the overwrites of the other node come after it, and they are older. The GC of the other node removed their
# clocks, so after the heal only the returning node could have the clock of a delete. multi-master-ops-keep-memory 0: the GC
# keeps no partial write for the peer, as above the limit.
# Only P asks for the repairs. R has P as its only upstream, and it has all frames and the GC settings of P, so it has the
# same doubts. With its logs, R would apply the old deletes, and P would ask for one more repair of that real difference. R
# must get the repaired data of P with a full sync after the merge of P, not only from one more repair.
# P merges after the GC of A removed the key clocks with the made-over mark that A got in its merge: P must give its own key clocks
# the mark then, or the key clocks stay different and P asks for a second round.
if {[mm_net_supported]} {
start_server {tags {"repl external:skip"} overrides {save {} appendonly yes active-replica yes multi-master yes multi-master-ops-keep-memory 0}} {
mma_mesh 2 {repl-backlog-size 10mb rreplay-pending-max-entries 10000 mm-divergence-repair yes multi-master-ops-keep-memory 0} {
    lassign $nodes A P
    set R [srv [expr {-$size}] client]
    $P config set appendonly yes
    waitForBgrewriteaof $P
    $R replicaof {*}[mm_net_addr $net 1]

    test "MM away: an old delete, expire, flush or overwrite does not remove a newer partial write that the GC removed from the log" {
        $A set src:str 100
        $A hset src:hash f 100
        $A zadd src:zset 100 f
        foreach {op type cmd want} $mma_old_writes {foreach i {1 2 3} {mma_doubt_make $A $type $op:$type:$i}}
        foreach type {str hash zset} {
            mma_doubt_make $A $type seen:$type
            mma_doubt_add $P $type seen:$type
            $A select 5
            mma_doubt_make $A $type flush:$type
            mma_doubt_make $A $type flushed:$type
            $A select 9
        }
        wait_for_condition 100 100 {[mma_equal $nodes] && [status $R mm_digest] eq [status $P mm_digest]} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        set n $A
        foreach {op type cmd want} $mma_old_writes {foreach i {1 2 3} {
            set k $op:$type:$i
            eval $cmd
        }}
        foreach type {str hash zset} {$A del seen:$type}
        $A select 5
        $A flushdb
        $A select 9
        after 50
        foreach {op type cmd want} $mma_old_writes {foreach i {1 2 3} {mma_doubt_add $P $type $op:$type:$i}}
        $P select 5
        foreach type {str hash zset} {mma_doubt_add $P $type flush:$type}
        $P select 9
        foreach n [list {*}$nodes $R] {$n config set mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[status $P mm_ops_entries] == 0 && [status $R mm_ops_entries] == 0 && [status $A mvcc_tombstones] == 0} else {
            fail "[status $P mm_ops_entries] and [status $R mm_ops_entries] entries in the logs, [status $A mvcc_tombstones] tombstones"
        }
        foreach n [list {*}$nodes $R] {$n config set mvcc-tombstone-max-age 86400}
        $A set last a
        $P set lastp p
        $A config set mm-divergence-repair no
        $P debug mm-repair-pause 1
        mm_net_heal $net
        wait_for_condition 300 100 {[$P get last] eq {a} && [$A get lastp] eq {p}} else {fail "no frames after the cut"}
        wait_for_condition 100 10 {[status $R mm_ops_in_doubt] == [status $P mm_ops_in_doubt]} else {
            fail "[status $P mm_ops_in_doubt] writes in doubt on P, [status $R mm_ops_in_doubt] on its replica"
        }
        foreach type {str hash zset} {assert_equal 0 [$P exists seen:$type]}
        $P select 5
        foreach type {str hash zset} {assert_equal 0 [$P exists flushed:$type]}
        $P select 9
        wait_for_condition 300 100 {[count_log_message [expr {1-$size}] "completed: its lost frames are repaired"] > 0} else {fail "A did not merge from P"}
        wait_for_condition 300 100 {[status $A mvcc_key_clock_entries] < [status $P mvcc_key_clock_entries] - 20} else {
            fail "the GC of A did not remove the key clocks: [status $A mvcc_key_clock_entries], P [status $P mvcc_key_clock_entries]"
        }
        $P debug mm-repair-pause 0
        wait_for_condition 300 100 {[mma_equal $nodes] && [status $P mm_content_digest] eq [status $A mm_content_digest]} else {fail "no convergence"}
        set bad {}
        foreach {op type cmd want} $mma_old_writes {foreach i {1 2 3} {foreach n $nodes {
            set v [mma_doubt_value $n $type $op:$type:$i]
            if {$v ne $want} {lappend bad "$op:$type:$i $v, not $want"}
        }}}
        foreach n $nodes {$n select 5}
        foreach type {str hash zset} {
            set v [mma_doubt_value $A $type flush:$type]
            if {$v ne [mma_doubt_value $P $type flush:$type] || $v ni {5 {f 5}}} {lappend bad "flush:$type $v, [mma_doubt_value $P $type flush:$type]"}
        }
        foreach n $nodes {$n select 9}
        assert_equal {} $bad
        foreach level [list 0 [expr {1-$size}] [expr {-$size}]] {
            assert_equal 0 [count_log_message $level "local keys that the peer deleted later"]
        }
        assert_morethan [status $P mm_ops_in_doubt] 0
    }

    test "MM away: the repair of the writes in doubt runs one time, and a plain replica and the AOF have the same data" {
        wait_for_condition 300 100 {[lsort -unique [lmap n $nodes {status $n mm_diverged_origins}]] eq 0} else {fail "a repair does not end"}
        set repairs [lmap n $nodes {status $n mm_divergence_repairs}]
        set doubts [status $P mm_ops_in_doubt]
        wait_for_condition 100 100 {[$R debug digest] eq [$P debug digest] && [status $R mm_digest] eq [status $P mm_digest]} else {fail "the replica has other data than its primary"}
        assert_equal 0 [count_log_message [expr {-$size}] "for the repair of a divergence starts"]
        assert_equal 0 [count_log_message 0 "ended, but the divergence stays"]
        after 6000
        assert_equal $repairs [lmap n $nodes {status $n mm_divergence_repairs}]
        assert_equal $doubts [status $P mm_ops_in_doubt]
        set before [$P debug digest]
        $P debug loadaof
        assert_equal $before [$P debug digest]
    }

    test "MM away: a delete that is newer than the partial writes that the GC removed applies" {
        foreach type {str hash zset} {foreach i {1 2} {mma_doubt_add $P $type del:$type:$i}}
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence"}
        $P config set mvcc-tombstone-max-age 2
        wait_for_condition 100 100 {[status $P mm_ops_entries] == 0} else {fail "[status $P mm_ops_entries] entries in the logs"}
        foreach type {str hash zset} {$A del del:$type:1 del:$type:2}
        wait_for_condition 100 100 {[$P exists del:str:1 del:str:2 del:hash:1 del:hash:2 del:zset:1 del:zset:2] == 0} else {fail "the deletes did not apply"}
        assert_equal $doubts [status $P mm_ops_in_doubt]
    }
}
}
}

# A is away for longer than mvcc-tombstone-max-age, so P and its replica R remove the progress of A. When A is back, the claims of
# P in its stream are the only ones that tell R the frames of A. R must take them: with a cover that stays 0 on R, no node
# knows that all nodes have the deletes, and each node keeps its tombstones until the age limit.
if {[mm_net_supported]} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes}} {
mma_mesh 2 {rreplay-pending-max-entries 10000} {
    test "MM away: the replica of a peer knows the frames of a node that was away, and all nodes remove the tombstones" {
        lassign $nodes A P
        set R [srv [expr {-$size}] client]
        $R replicaof {*}[mm_net_addr $net 1]
        for {set i 0} {$i < 20} {incr i} {$A set late:$i v}
        wait_for_condition 100 100 {[mma_equal $nodes] && [$R dbsize] == 20} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        for {set i 0} {$i < 20} {incr i} {$A del late:$i}
        foreach n [list $P $R] {$n config set mvcc-tombstone-max-age 2}
        foreach n [list $P $R] {
            wait_for_condition 100 100 {![string match "*id=[status $A mm_origin_id],*" [$n info multimaster]]} else {
                fail "the progress of A is still there"
            }
        }
        foreach n [list $P $R] {$n config set mvcc-tombstone-max-age 86400}
        mm_net_heal $net
        wait_for_condition 300 50 {[$P dbsize] == 0 && [$R dbsize] == 0} else {fail "the deletes did not come"}
        wait_for_condition 150 100 {[lmap n [list $A $P $R] {status $n mvcc_tombstones}] eq {0 0 0}} else {
            fail "tombstones on A, P and R: [lmap n [list $A $P $R] {status $n mvcc_tombstones}], cover [status $R mm_cover_min] on R"
        }
        assert_morethan [status $R mm_cover_min] 0
    }
}
}
}

# The same absence, but the GC of P and R passes the clocks of the deletes by age before they come. The late deletes then make
# tombstones below the cutoffs that the GC of the two nodes reached, and the nodes remove them at other times. The data is equal:
# no node must take the different digests for a divergence. A real difference on R must still be found.
if {[mm_net_supported]} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
mma_mesh 2 {rreplay-pending-max-entries 10000 mm-divergence-repair no mm-divergence-confirm-time 1} {
    test "MM away: late deletes that only one node still has as tombstones are no divergence, and a real one is found" {
        lassign $nodes A P
        set R [srv [expr {-$size}] client]
        $R replicaof {*}[mm_net_addr $net 1]
        for {set i 0} {$i < 20} {incr i} {$A set late:$i v}
        wait_for_condition 100 100 {[mma_equal $nodes] && [$R dbsize] == 20} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        for {set i 0} {$i < 20} {incr i} {$A del late:$i}
        foreach n [list $P $R] {$n config set mvcc-tombstone-max-age 2}
        after 4000
        foreach n [list $P $R] {$n config set mvcc-tombstone-max-age 86400}
        mm_net_heal $net
        wait_for_condition 300 50 {[$P dbsize] == 0 && [$R dbsize] == 0} else {fail "the deletes did not come"}
        wait_for_condition 200 100 {[lmap n [list $A $P $R] {status $n mvcc_tombstones}] eq {0 0 0}} else {
            fail "tombstones on A, P and R: [lmap n [list $A $P $R] {status $n mvcc_tombstones}]"
        }
        after 3000
        assert_equal {0 0 0} [lmap n [list $A $P $R] {status $n mm_divergence_detected}]
        $R eval {server.set_repl(server.REPL_NONE); server.call('set', 'real', '1')} 0
        wait_for_condition 200 100 {[status $P mm_divergence_detected] == 1} else {fail "P did not find the real difference"}
    }
}
}
}

# During an outage A deletes strings, and then P does a partial write on its old value of each one (1 + 5). The GC removes the
# partial writes from the log of P and the tombstones of A. After the heal the partial writes make the keys again on A: 5.
proc mma_strings_made_again {A P net} {
    set keys {}
    foreach {op cmd} {del {$A del $k} unlink {$A unlink $k} expire {$A pexpire $k 1} getdel {$A getdel $k}} {
        foreach i {1 2 3} {
            lappend keys $op:$i
            set cmds($op:$i) $cmd
            $A set $op:$i 1
        }
    }
    wait_for_condition 100 100 {[mma_equal [list $A $P]]} else {fail "no convergence before the cut"}
    mma_wait_covered [list $A $P]
    mm_net_cut $net {1} {0} reject
    wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
    foreach k $keys {eval $cmds($k)}
    after 50
    foreach k $keys {$P incrby $k 5}
    foreach n [list $A $P] {$n config set mvcc-tombstone-max-age 2}
    wait_for_condition 100 100 {[status $P mm_ops_entries] == 0 && [status $A mvcc_tombstones] == 0} else {
        fail "[status $P mm_ops_entries] entries in the logs, [status $A mvcc_tombstones] tombstones"
    }
    foreach n [list $A $P] {$n config set mvcc-tombstone-max-age 86400}
    return $keys
}

proc mma_wrong_strings {names keys} {
    set bad {}
    foreach {name n} $names {foreach k $keys {
        set v [$n get $k]
        if {$v ne {5}} {lappend bad "$name $k $v"}
    }}
    return $bad
}

# A has few keys, no flush clock and no list. Its keys exist only through their logs, which the merge takes away at its start: A
# must not take the old value of P (6) as for a key without local state. The digests would then be equal, so no repair follows. The
# third node, which A does not see during the outage, makes the GC of A keep the logs.
if {[mm_net_supported]} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes}} {
mma_mesh 2 {repl-backlog-size 10mb rreplay-pending-max-entries 10000 mm-divergence-repair yes multi-master-ops-keep-memory 0} {
    lassign $nodes A P
    [srv [expr {-$size}] client] replicaof {*}[mm_net_addr $net 1]
    test "MM away: a merge into a node with few keys compares a key that only its log of partial writes has" {
        set keys [mma_strings_made_again $A $P $net]
        $A config set mm-divergence-repair no
        mm_net_heal $net
        wait_for_condition 300 100 {[count_log_message -1 "MM merge from peer .* completed"] > 0} else {fail "no merge of A"}
        assert_equal {} [mma_wrong_strings [list A $A] $keys]
        assert_equal 1 [count_log_message -1 "MM merge: applied 12 partial writes"]
    }
}
}
}

# The GC of A does not run between the merge of A and its save for P. The key clock of A then has the made-over mark, and the
# value has no value clock. P must not take that clock for a delete after it took the value. No repair comes after the merge of
# P, so a lost key stays lost. Then the GC of A runs: it removes the marked clocks, and all nodes must have the same data and
# the same digest without one more merge.
if {[mm_net_supported]} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes}} {
mma_mesh 2 {repl-backlog-size 10mb rreplay-pending-max-entries 10000 mm-divergence-repair yes multi-master-ops-keep-memory 0} {
    lassign $nodes A P
    set R [srv [expr {-$size}] client]
    $R replicaof {*}[mm_net_addr $net 1]

    test "MM away: a merge does not remove a string that it took from a peer whose GC did not run yet" {
        set names [list A $A P $P R $R]
        set keys [mma_strings_made_again $A $P $net]
        $A config set mm-divergence-repair no
        $A debug mm-gc-pause 1
        mm_net_heal $net
        wait_for_condition 300 100 {[count_log_message 0 "MM merge from peer .* completed"] > 0} else {fail "no merge of P"}
        $P config set mm-divergence-repair no
        wait_for_condition 100 100 {[$R debug digest] eq [$P debug digest] && [status $R master_link_status] eq {up}} else {fail "the replica has other data than its primary"}
        assert_equal {} [mma_wrong_strings $names $keys]
        $A debug mm-gc-pause 0
        wait_for_condition 200 100 {[mma_equal $nodes] && [status $P mm_digest] eq [status $R mm_digest] && [dict get [$A multimaster keyinfo del:1] clock] == 0} else {
            fail "no equal digests after the GC: [lmap n [list $A $P $R] {list [status $n mm_digest] [$n multimaster keyinfo del:1]}]"
        }
        assert_equal {} [mma_wrong_strings $names $keys]
        assert_equal 1 [count_log_message 0 "MM merge from peer .* completed"]
        foreach level [list 0 [expr {1-$size}] [expr {-$size}]] {
            assert_equal 0 [count_log_message $level "local keys that the peer deleted later"]
        }
    }
}
}
}

# A merge does not take a peer clock without a value clock for a delete. So each delete of a string that only partial writes
# made (it has no value clock), also an expire and a delete after a TTL write, must have a value clock on both nodes, and the
# merge of a node that did not get the delete must remove its value.
if {[mm_net_supported]} {
mma_mesh 2 {rreplay-pending-max-entries 10000 mm-divergence-repair yes} {
    lassign $nodes A P
    test "MM away: a delete of a string that only partial writes made has a value clock" {
        set ops {
            expire    {$A pexpire $k 100}
            pexpireat {$A pexpireat $k 1000}
            getex     {$A getex $k pxat 1000}
            set       {$A set $k 1 pxat 1000}
            ttldel    {$A pexpire $k 100000; $A del $k}
            ttlunlink {$A pexpire $k 100000; $A unlink $k}
            ttlgetdel {$A pexpire $k 100000; $A getdel $k}
            rename    {$A pexpire $k 100000; $A rename $k moved:$k}
            move      {$A pexpire $k 100000; $A move $k 5}
            setexp    {$A setex $k 100 1; $A incr $k; $A pexpire $k 100}
            persist   {$A pexpire $k 100000; $A persist $k; $A del $k}
        }
        foreach {op cmd} $ops {$A incr made:$op; $A incr away:$op}
        foreach {op cmd} $ops {$P incr made:$op; $P incr away:$op}
        wait_for_condition 100 100 {[$P get away:persist] eq 2 && [$A get away:persist] eq 2} else {fail "no convergence"}
        mma_wait_covered $nodes
        foreach {op cmd} $ops {set k made:$op; eval $cmd}
        set all {}
        foreach {op cmd} $ops {lappend all made:$op}
        wait_for_condition 100 100 {[$A exists {*}$all] == 0 && [$P exists {*}$all] == 0} else {fail "the keys stay: [$P exists {*}$all]"}
        foreach n $nodes {foreach k $all {
            set info [$n multimaster keyinfo $k]
            assert_equal 1 [dict get $info tombstone]
            assert_equal [dict get $info clock] [dict get $info value_clock]
        }}
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        foreach {op cmd} $ops {set k away:$op; eval $cmd}
        set all {}
        foreach {op cmd} $ops {lappend all away:$op}
        wait_for_condition 100 100 {[$A exists {*}$all] == 0} else {fail "the keys stay"}
        set pad [string repeat x 500]
        for {set i 0} {$i < 80} {incr i} {$A set pad $pad; $P set padp $pad}
        assert_equal [llength $all] [$P exists {*}$all]
        mm_net_heal $net
        wait_for_condition 300 100 {[mma_equal $nodes] && [$P get pad] eq $pad} else {fail "no convergence"}
        assert_equal 0 [$P exists {*}$all]
        assert_equal 0 [$A exists {*}$all]
    }
}
}

# The same with a fixed order: both nodes have all frames, and no log has a partial write any more. P has the elements from
# before the delete, and the record of its GC has a partial write that is newer than the delete. A had all writes, so A gives
# the elements. A merges first: a node that starts to repair makes the other node merge. The GC of A goes on until its log
# is empty: A then has no records, and only the flush clock for the keys of the flush.
if {[mm_net_supported]} {
mma_mesh 2 {repl-backlog-size 10mb rreplay-pending-max-entries 10000 mm-divergence-repair no multi-master-ops-keep-memory 0} {
    lassign $nodes A P
    test "MM away: the node with all writes gives the elements of a key with a delete in doubt" {
        $A set src:str 100
        $A hset src:hash f 100
        $A zadd src:zset 100 f
        set keys {}
        foreach {op type cmd want} $mma_old_writes {
            if {$type eq {str}} continue
            lappend keys 9 $op:$type $type $want
            mma_doubt_make $A $type $op:$type
        }
        foreach type {hash zset} {
            lappend keys 5 flush:$type $type {f 5}
            $A select 5
            mma_doubt_make $A $type flush:$type
            $A select 9
        }
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        set n $A
        foreach {op type cmd want} $mma_old_writes {
            set k $op:$type
            if {$type ne {str}} {eval $cmd}
        }
        $A select 5
        $A flushdb
        $A select 9
        after 50
        foreach {db k type want} $keys {
            $P select $db
            mma_doubt_add $P $type $k
        }
        $P select 9
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[status $P mm_ops_entries] == 0 && [status $A mvcc_tombstones] == 0} else {
            fail "[status $P mm_ops_entries] entries in the logs, [status $A mvcc_tombstones] tombstones"
        }
        foreach n $nodes {$n config set mvcc-tombstone-max-age 86400}
        $P debug mm-gc-pause 1
        $A set last a
        $P set lastp p
        mm_net_heal $net
        wait_for_condition 300 100 {[$P get last] eq {a} && [$A get lastp] eq {p}} else {fail "no frames after the cut"}
        wait_for_condition 100 100 {[status $A mm_ops_entries] == 0} else {fail "[status $A mm_ops_entries] entries in the logs"}
        $A debug mm-gc-pause 1
        assert_morethan [status $P mm_ops_in_doubt] 0
        foreach {db k type want} $keys {
            foreach n $nodes {$n select $db}
            assert_equal "$k $want" "$k [mma_doubt_value $A $type $k]"
        }
        foreach n $nodes {$n select 9}
        foreach node {P A} {
            set n [set $node]
            set merges [status $n mm_divergence_repairs]
            $n config set mm-divergence-repair yes
            wait_for_condition 300 100 {[status $n mm_divergence_repairs] > $merges || [mma_equal $nodes]} else {fail "$node did not merge"}
        }
        wait_for_condition 300 100 {[mma_equal $nodes] && [status $P mm_content_digest] eq [status $A mm_content_digest]} else {fail "no convergence"}
        set bad {}
        foreach {db k type want} $keys {foreach node {A P} {
            [set $node] select $db
            set v [mma_doubt_value [set $node] $type $k]
            if {$v ne $want} {lappend bad "$node $k $v, not $want"}
        }}
        foreach n $nodes {$n select 9}
        assert_equal {} $bad
        foreach n $nodes {
            $n debug mm-gc-pause 0
            $n debug mm-tombstone-check
        }
    }
}
}

# The opposite case: the frames of the partial writes of P are lost (a small queue), so A never had them. First only the link
# that brings the frames of A to P comes back: the deletes and overwrites of A are in doubt on P. Then the nodes merge.
# Nothing proves that A had the partial writes, so they stay on both nodes, on the old value of the element or on the value
# of A. Without a copy and a union.
if {[mm_net_supported]} {
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no multi-master-ops-keep-memory 0} {
    lassign $nodes A P
    test "MM away: a partial write that the peer never had stays after a delete or an overwrite in doubt" {
        set writes {}
        foreach {op type cmd want} $mma_old_writes {
            if {$type eq {str} || $op in {copy zunion}} continue
            lappend writes $op:$type $type $cmd $want
            mma_doubt_make $A $type $op:$type
        }
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        $A config set rreplay-pending-max-entries 10000 repl-backlog-size 10mb
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        set n $A
        foreach {k type cmd want} $writes {eval $cmd}
        after 50
        foreach {k type cmd want} $writes {mma_doubt_add $P $type $k}
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[status $P mm_ops_entries] == 0 && [status $A mvcc_tombstones] == 0} else {
            fail "[status $P mm_ops_entries] entries in the logs, [status $A mvcc_tombstones] tombstones"
        }
        foreach n $nodes {$n config set mvcc-tombstone-max-age 86400}
        $P debug mm-gc-pause 1
        for {set i 0} {$i < 60} {incr i} {$P set padp [string repeat x 500]}
        $A set last a
        mm_net_control [lindex $net 1] "heal *"
        wait_for_condition 300 100 {[$P get last] eq {a}} else {fail "no frames after the cut"}
        assert_morethan [status $P mm_ops_in_doubt] 0
        foreach {k type cmd want} $writes {
            if {[mma_doubt_value $A $type $k] eq $want} {fail "A has the partial write of $k"}
        }
        foreach n $nodes {$n config set mm-divergence-repair yes}
        mm_net_heal $net
        wait_for_condition 300 100 {[$A exists padp] && [mma_equal $nodes]} else {fail "no convergence"}
        set bad {}
        foreach {k type cmd want} $writes {
            set v [mma_doubt_value $A $type $k]
            if {![dict exists $v f] || [dict get $v f] % 10 < 5} {lappend bad "$k $v"}
        }
        assert_equal {} $bad
        foreach n $nodes {
            $n debug mm-gc-pause 0
            $n debug mm-tombstone-check
        }
    }
}

# The frames of the partial writes of P are lost, and its logs keep nothing (multi-master-ops-keep-memory 0). A overwrote the
# keys as a whole before these writes, or flushed the database. The GC mark on P has the origin and the clock of the lost
# writes, so the merge knows that A never had them: the newest write wins, and both nodes get equal data.
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair yes multi-master-ops-keep-memory 0} {
    test "MM away: the newest partial write that the peer never had wins over a full write or a flush, and the nodes converge" {
        lassign $nodes A P
        $A set src:str 100
        $A hset src:hash f 100
        $A zadd src:zset 100 f
        foreach {db keys} {5 {str hash zset} 9 {str copy hash zset}} {
            $A select $db
            foreach k $keys {
                switch $k {
                    str - copy {$A set $k 1}
                    hash {$A hset $k f 1 g 1}
                    zset {$A zadd $k 1 f 1 g}
                }
            }
        }
        mma_wait_settled $nodes
        $A config set rreplay-pending-max-entries 10000 repl-backlog-size 10mb
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        $A set str 100
        $A copy src:str copy replace
        $A copy src:hash hash replace
        $A zunionstore zset 1 src:zset
        $A select 5
        $A flushdb
        $A select 9
        after 50
        foreach db {5 9} {
            $P select $db
            $P incrby str 5
            $P hincrby hash f 5
            $P zincrby zset 5 f
        }
        $P incrby copy 5
        $P config set mvcc-tombstone-max-age 2
        wait_for_condition 100 100 {[status $P mm_ops_entries] == 0} else {fail "[status $P mm_ops_entries] entries in the logs"}
        $P config set mvcc-tombstone-max-age 86400
        $P debug mm-gc-pause 1
        for {set i 0} {$i < 60} {incr i} {$P set padp [string repeat x 500]}
        # First only the frames of A come, so its writes are in doubt on P.
        $A set last a
        mm_net_control [lindex $net 1] "heal *"
        wait_for_condition 300 100 {[$P get last] eq {a}} else {fail "no frames after the cut"}
        assert_morethan [status $P mm_ops_in_doubt] 0
        mm_net_heal $net
        wait_for_condition 300 100 {[$A exists padp] && [mma_equal $nodes]} else {fail "no convergence"}
        foreach n $nodes {
            assert_equal {6 6 6 6} [list [$n get str] [$n get copy] [$n hget hash f] [$n zscore zset f]]
            $n select 5
            assert_equal {6 6 6} [list [$n get str] [$n hget hash f] [$n zscore zset f]]
            $n select 9
            assert_equal 0 [status $n mm_partial_held]
        }
        foreach n $nodes {assert_equal [status $P mm_origin_id] [lindex [split [lindex [$n debug mm-gc-mark str] 0]] 0]}
        $P debug mm-gc-pause 0
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}

# Three nodes A, P and C: C makes partial writes that only P gets, and the GC of P removes them from its log. A overwrites the
# keys at the same time. Then A and P merge without C: A has 100 on hold and P has 8, and C has 8 with its log.
proc mma_third_hold {nodes net} {
    lassign $nodes A P C
    $A set hs 1
    $A hset hh f 1
    $A hset srch f 100
    $C incrby hs 2
    $C hincrby hh f 2
    mma_wait_settled $nodes
    mm_net_cut $net {0} {1 2} reject
    wait_for_condition 100 100 {[status $A connected_upstreams] == 0 || [status $A master_link_status] eq {down}} else {fail "the link is up"}
    $A config set rreplay-pending-max-entries 10000 repl-backlog-size 10mb
    $A set hs 100
    $A copy srch hh replace
    after 50
    $C incrby hs 5
    $C hincrby hh f 5
    wait_for_condition 100 100 {[$P get hs] == 8 && [$P hget hh f] == 8} else {fail "P did not get the writes of C"}
    foreach n [list $A $P] {$n config set multi-master-ops-keep-memory 0 mvcc-tombstone-max-age 2}
    wait_for_condition 100 100 {[status $P mm_ops_entries] == 0} else {fail "[status $P mm_ops_entries] entries"}
    $P config set mvcc-tombstone-max-age 86400
    set pad [string repeat x 500]
    for {set i 0} {$i < 60} {incr i} {
        $C set padc $pad
        $P set padp $pad
    }
    wait_for_condition 100 100 {[$P exists padc]} else {fail "P did not get the last write of C"}
    mm_net_cut $net {2} {0 1} reject
    mm_net_control [lindex $net 0] "heal [dict get [lindex $net 1] src]"
    mm_net_control [lindex $net 1] "heal [dict get [lindex $net 0] src]"
    wait_for_condition 300 100 {[status $A mm_partial_held] == 2} else {
        fail "no hold: [status $A mm_partial_held] [status $P mm_partial_held], [$A get hs] [$P get hs], in doubt [status $P mm_ops_in_doubt]"
    }
    # One repair round at most: the node that asks can know the hold only from it.
    after 14000
    assert_morethan 2 [expr {[status $A mm_divergence_repairs] + [status $P mm_divergence_repairs]}]
    assert_equal {100 100 8 8} [list [$A get hs] [$A hget hh f] [$P get hs] [$P hget hh f]]
}

# C makes partial writes that only P gets, and the GC of P removes them from its log. A overwrites the keys at the same
# time. Then A and P merge without C: the GC mark of P shows a write of C that A does not have, so no node can tell
# the value. Each node keeps its value, with no repair again and again. C has its writes in its log: with the overwrite of A
# it gives the exact value, also if it merges first with P, which has no value of A (A, P: the first link of C). If C does
# not come in time, the newest write wins (time), and C agrees with it later.
foreach {end want} {A 105 P 105 time 8} {
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair yes} {
    test "MM away: a value that only a third node can give waits for it, end by $end" {
        lassign $nodes A P C
        mma_third_hold $nodes $net
        if {$end eq {time}} {
            foreach n $nodes {$n debug mm-partial-hold 1000}
            mm_net_cut $net {1} {0} reject
            after 1500
            mm_net_control [lindex $net 0] "heal [dict get [lindex $net 1] src]"
            mm_net_control [lindex $net 1] "heal [dict get [lindex $net 0] src]"
            $A debug change-repl-id
            $P debug change-repl-id
            wait_for_condition 300 100 {[$A get hs] == 8 && [$P get hs] == 8 && [$A hget hh f] == 8 && [$P hget hh f] == 8} else {
                fail "the hold did not end: [$A get hs] [$P get hs] [$A hget hh f] [$P hget hh f]"
            }
        } else {
            set first [expr {$end eq {A} ? 0 : 1}]
            mm_net_control [lindex $net $first] "heal [dict get [lindex $net 2] src]"
            mm_net_control [lindex $net 2] "heal [dict get [lindex $net $first] src]"
            wait_for_condition 300 100 {[[lindex $nodes $first] get padc2] eq {c} || [catch {$C set padc2 c}]} else {fail "no link of C"}
            after 3000
        }
        mm_net_heal $net
        wait_for_condition 600 100 {[lsort -unique [lmap n $nodes {list [$n get hs] [$n hget hh f]}]] eq [list [list $want $want]]} else {
            fail "the nodes do not have the value $want: [lmap n $nodes {list [$n get hs] [$n hget hh f]}]"
        }
        wait_for_condition 300 100 {[mma_equal $nodes]} else {fail "no convergence"}
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}
}

# A plain replica R of A gets the changes of the merges of A in the stream. A merge starts the hold of two keys and a later one
# ends it: R has the same keys on hold and the same GC marks, also after a load of its AOF.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair yes} {
    test "MM away: a plain replica gets the start and the end of the hold of a key with the keys of the merges" {
        lassign $nodes A P C
        start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0 appendonly yes auto-aof-rewrite-percentage 0}} {
            set R [srv 0 client]
            $R replicaof [srv -3 host] [srv -3 port]
            wait_for_condition 200 100 {[status $R master_link_status] eq {up}} else {fail "no sync of the plain replica"}
            waitForBgrewriteaof $R
            # A has few keys: without this its merge takes the key clocks of the peer as a whole, and R does a full sync.
            $A debug mm-merge-per-key 1
            set full [count_log_message 0 "Full resync from primary"]
            set state {{n} {list [status $n mm_partial_held] [status $n mm_digest] [lsort [split [$n debug mm-gc-mark hs] ,]] [lsort [split [$n debug mm-gc-mark hh] ,]] [$n get hs] [$n hget hh f]}}
            mma_third_hold $nodes $net
            # Each node removes its marks by its own age limit: with another limit than A, R can keep a mark that A removed.
            $A config set mvcc-tombstone-max-age [lindex [$R config get mvcc-tombstone-max-age] 1]
            foreach load {0 1} {
                if {$load} {$R debug loadaof}
                wait_for_condition 100 100 {[apply $state $R] eq [apply $state $A]} else {fail "hold (load $load): [apply $state $A], [apply $state $R]"}
            }
            assert_equal 2 [status $R mm_partial_held]
            mm_net_heal $net
            wait_for_condition 600 100 {[lsort -unique [lmap n $nodes {list [$n get hs] [$n hget hh f]}]] eq {{105 105}} && [mma_equal $nodes]} else {
                fail "no convergence"
            }
            foreach load {0 1} {
                if {$load} {$R debug loadaof}
                wait_for_condition 100 100 {[apply $state $R] eq [apply $state $A]} else {fail "end (load $load): [apply $state $A], [apply $state $R]"}
            }
            assert_equal 0 [status $R mm_partial_held]
            assert_equal $full [count_log_message 0 "Full resync from primary"]
            assert_morethan [status $R mm_merged_applied] 0
        }
    }
}

# The same with a fixed order. P: C merges the data of P before it has the overwrite of A. The value of P does not have that
# overwrite, so C keeps its log, also when the progress of all nodes passes its writes. A: A merges the data of C before C has
# the overwrite. The GC mark of A, from its merge with P, takes the writes out of the log of C, and that log then does not
# show that the value of A is complete.
foreach first {P A} {
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair yes} {
    test "MM away: a node with the only log of a partial write does not lose it in a merge without the overwrite, $first merges first" {
        lassign $nodes A P C
        mma_third_hold $nodes $net
        # The queue of A loses the frames of the overwrites, so C can get them only in a merge.
        $A config set rreplay-pending-max-entries 10
        for {set i 0} {$i < 60} {incr i} {$A set pada $i}
        if {$first eq {P}} {
            mm_net_control [lindex $net 1] "heal [dict get [lindex $net 2] src]"
            wait_for_condition 100 100 {[status $C master_link_status] eq {up}} else {fail "C did not merge from P"}
        } else {
            # P is away, so C becomes the primary of A.
            set syncs [status $C sync_full]
            mm_net_cut $net {1} {0} reject
            mm_net_control [lindex $net 2] "heal [dict get [lindex $net 0] src]"
            wait_for_condition 300 100 {[status $C sync_full] > $syncs && [status $A master_link_status] eq {up}} else {fail "A did not merge from C"}
        }
        assert_equal {8 8} [list [$C get hs] [$C hget hh f]]
        # The progress of all nodes passes the writes of C before the full mesh is back.
        after 300
        mm_net_heal $net
        wait_for_condition 600 100 {[lsort -unique [lmap n $nodes {list [$n get hs] [$n hget hh f]}]] eq {{105 105}}} else {
            fail "a lost write: [lmap n $nodes {list [$n get hs] [$n hget hh f]}]"
        }
        wait_for_condition 300 100 {[mma_equal $nodes]} else {fail "no convergence"}
        assert_equal {0 0 0} [lmap n $nodes {status $n mm_partial_newest_wins}]
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}
}

# A is on hold and has a plain replica. It merges from P after P merged from A: the key clocks are equal, but A keeps its own
# value of the field, and P has the partial writes of C. The element clocks of P are not the clocks of the value of A. C merges
# the data of A before it has the overwrites of A: it must take the field of A, and its own partial write applies on it.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair yes} {
    test "MM away: a hash field on hold does not hide the partial write of the node that merges it" {
        lassign $nodes A P C
        start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
            set R [srv 0 client]
            $R replicaof [srv -3 host] [srv -3 port]
            wait_for_condition 200 100 {[status $R master_link_status] eq {up}} else {fail "no sync of the plain replica"}
            # A has few keys: without this its merge takes the key clocks of the peer as a whole.
            $A debug mm-merge-per-key 1
            mma_third_hold $nodes $net
            # One more merge in each direction, P from A first.
            mm_net_cut $net {1} {0} reject
            foreach n [list $A $P] {
                wait_for_condition 100 100 {[status $n master_link_status] eq {down}} else {fail "the link of A and P is up"}
                $n debug change-repl-id
            }
            foreach {from to} {0 1 1 0} {
                mm_net_control [lindex $net $from] "heal [dict get [lindex $net $to] src]"
                wait_for_condition 300 100 {[status [lindex $nodes $to] master_link_status] eq {up}} else {fail "no merge of node $to from node $from"}
            }
            # The queue of A loses the frames of the overwrites, so C can get them only in a merge.
            $A config set rreplay-pending-max-entries 10
            for {set i 0} {$i < 60} {incr i} {$A set pada $i}
            assert_equal {8 8} [list [$C get hs] [$C hget hh f]]
            mm_net_control [lindex $net 0] "heal [dict get [lindex $net 2] src]"
            wait_for_condition 300 100 {[status $C master_link_status] eq {up}} else {fail "C did not merge from A"}
            assert_equal {105 105} [list [$C get hs] [$C hget hh f]]
            mm_net_heal $net
            wait_for_condition 600 100 {[lsort -unique [lmap n $nodes {list [$n get hs] [$n hget hh f]}]] eq {{105 105}} && [mma_equal $nodes]} else {
                fail "a lost write: [lmap n $nodes {list [$n get hs] [$n hget hh f]}]"
            }
            wait_for_condition 100 100 {[$R get hs] == 105 && [$R hget hh f] == 105} else {fail "the plain replica has [$R get hs] [$R hget hh f]"}
            foreach n $nodes {$n debug mm-tombstone-check}
        }
    }
}

# A evicted a key before, so a partial write that makes a key gives it a state with the clock of the write. That clock is a
# write and no hold: it stays in the GC mark when the key gets another state (here from a second eviction).
mma_mesh 2 {mm-divergence-repair no} {
    test "MM away: the clock of a partial write that made a key stays in the GC mark when the state of the key changes" {
        lassign $nodes A P
        $A set gone v
        wait_for_condition 100 100 {[$P exists gone]} else {fail "P did not get the key"}
        $A config set maxmemory-policy allkeys-random maxmemory 1
        wait_for_condition 100 100 {[$A dbsize] == 0} else {fail "no eviction"}
        $A config set maxmemory 0
        $A incrby cnt 7
        $A hincrby hcnt f 7
        wait_for_condition 100 100 {[$P get cnt] == 7 && [$P hget hcnt f] == 7} else {fail "P did not get the writes"}
        mm_net_cut $net {0} {1} reject
        foreach n $nodes {$n config set multi-master-ops-keep-memory 0 mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[status $A mm_ops_entries] == 0} else {fail "[status $A mm_ops_entries] entries"}
        $A config set mvcc-tombstone-max-age 86400
        foreach k {cnt hcnt} {
            set clock($k) [dict get [$A multimaster keyinfo $k] partial_clock]
            assert_match "*$clock($k)*" [$A debug mm-gc-mark $k]
        }
        assert_equal 0 [status $A mm_partial_held]
        $A config set maxmemory 1
        wait_for_condition 100 100 {[$A dbsize] == 0} else {fail "no second eviction"}
        foreach k {cnt hcnt} {
            assert_morethan [dict get [$A multimaster keyinfo $k] partial_clock] $clock($k)
            assert_match "*$clock($k)*" [$A debug mm-gc-mark $k]
        }
    }
}

# P lost frames for A and can reach A, but A cannot reach P: the proxy of P accepts the connection and closes it, as a proxy in
# front of a node that is down. The merge sessions from P fail without a reply. A stays with its primary C: a change of its primary to P
# would fail too, and the way back to C would be a full sync, again and again.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no} {
    test "MM away: a node keeps its primary while the merge sessions from another peer get no reply" {
        lassign $nodes A
        $A set base 1
        mma_wait_settled $nodes
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "A has no primary"}
        lassign [expr {[status $A master_port] == [lindex [mm_net_addr $net 2] 1] ? {2 1} : {1 2}}] c p
        set C [lindex $nodes $c]
        set P [lindex $nodes $p]
        mm_net_cut $net $p [list 0 $c] reject
        wait_for_condition 100 100 {[status $P mm_peers_connected] == 0} else {fail "a link of P is up"}
        for {set i 0} {$i < 30} {incr i} {$P set p:$i $i}
        set full [status $C sync_full]
        mm_net_control [lindex $net 0] "heal [dict get [lindex $net $p] src]"
        set level [expr {1 - $size}]
        wait_for_condition 400 100 {[count_log_message $level "failed (handshake)"] >= 5 || [count_log_message $level "Changing the primary to peer"]} else {fail "[count_log_message $level "failed (handshake)"] sessions failed"}
        assert_equal 0 [count_log_message $level "Changing the primary to peer"]
        assert_equal [list 0 $full up] [list [status $A mm_session_fallbacks] [status $C sync_full] [status $A master_link_status]]
        mm_net_heal $net
        wait_for_condition 300 100 {[$A exists p:0] && [$C exists p:0] && [mma_equal $nodes]} else {fail "no convergence"}
        assert_equal 30 [llength [$A keys p:*]]
    }
}

# C and P are together, and P relays the overwrites of A to C, so C has the exact value. A puts the keys on hold in its merge
# with P, and P never gets the clock of that hold (no heartbeats of A). A gets RDBs with all keys (mm-merge-cover-off).
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    test "MM away: the end of the hold of a key leaves no clock that looks like a write" {
        lassign $nodes A P C
        $A debug mm-merge-cover-off 1
        $A set hs 1
        $A hset hh f 1
        $A hset srch f 100
        $C incrby hs 2
        $C hincrby hh f 2
        mma_wait_settled $nodes
        mm_net_cut $net {0} {1 2} reject
        wait_for_condition 100 100 {[status $A connected_upstreams] == 0 || [status $A master_link_status] eq {down}} else {fail "the link is up"}
        $A config set rreplay-pending-max-entries 10000 repl-backlog-size 10mb
        $A set hs 100
        $A copy srch hh replace
        after 50
        $C incrby hs 5
        $C hincrby hh f 5
        wait_for_condition 100 100 {[$P get hs] == 8 && [$P hget hh f] == 8} else {fail "P did not get the writes of C"}
        foreach n [list $A $P] {$n config set multi-master-ops-keep-memory 0 mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[status $P mm_ops_entries] == 0} else {fail "[status $P mm_ops_entries] entries"}
        $P config set mvcc-tombstone-max-age 86400
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {
            $C set padc $pad
            $P set padp $pad
        }
        wait_for_condition 100 100 {[$P exists padc]} else {fail "P did not get the last write of C"}
        $A debug mm-heartbeat-off 1
        $A config set mm-divergence-repair yes
        mm_net_control [lindex $net 0] "heal [dict get [lindex $net 1] src]"
        mm_net_control [lindex $net 1] "heal [dict get [lindex $net 0] src]"
        wait_for_condition 3000 10 {[status $A mm_partial_held] == 2} else {fail "no hold"}
        mm_net_cut $net {0} {1 2} reject
        # The keys stay on hold in an RDB, in an AOF with and without a preamble, on a plain replica, and in a merge with a node
        # that does not have them.
        set marks [list [$A debug mm-gc-mark hs] [$A debug mm-gc-mark hh]]
        $A debug reload
        assert_equal [list 2 $marks] [list [status $A mm_partial_held] [list [$A debug mm-gc-mark hs] [$A debug mm-gc-mark hh]]]
        foreach preamble {yes no} {
            $A config set aof-use-rdb-preamble $preamble appendonly yes
            waitForBgrewriteaof $A
            $A debug loadaof
            assert_equal [list 2 $marks] [list [status $A mm_partial_held] [list [$A debug mm-gc-mark hs] [$A debug mm-gc-mark hh]]]
            $A config set appendonly no
        }
        start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
            set D [srv 0 client]
            $A replicaof add [srv 0 host] [srv 0 port]
            wait_for_condition 200 100 {[regexp {sync_full:([0-9]+)} [$D info stats] -> n] && $n > 0 && [status $A master_link_status] eq {up}} else {fail "A did not merge from the empty node"}
            assert_equal 2 [status $A mm_partial_held]
            $A replicaof remove [srv 0 host] [srv 0 port]
        }
        start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
            set R [srv 0 client]
            $R replicaof [srv -3 host] [srv -3 port]
            wait_for_condition 200 100 {[status $R master_link_status] eq {up}} else {fail "no sync of the plain replica"}
            assert_equal [list 2 $marks] [list [status $R mm_partial_held] [list [$R debug mm-gc-mark hs] [$R debug mm-gc-mark hh]]]
        }
        # P and C merge, then A and C.
        foreach n [list $P $C] {$n config set mm-divergence-repair yes}
        wait_for_condition 300 100 {[$P get hs] == 105 && [$P hget hh f] == 105} else {fail "P did not get the value of C"}
        # A continues the stream of C only after a merge (C asks A for no merge here).
        mm_net_cut $net {1} {2} reject
        $C debug mm-repair-request-off 1
        set switch "replica [join [mm_net_addr $net 0] :] after its primary switch"
        set lines [count_log_lines 0]
        $A debug mm-heartbeat-off 0
        mm_net_control [lindex $net 0] "heal [dict get [lindex $net 2] src]"
        mm_net_control [lindex $net 2] "heal [dict get [lindex $net 0] src]"
        wait_for_condition 300 100 {[$A get hs] == 105 && [$A hget hh f] == 105} else {fail "A did not get the value of C"}
        # The merge gives A the value, and A can continue the stream directly after it.
        set log [exec tail -n +[expr {$lines + 1}] [srv 0 stdout]]
        set merged [string first "Upstream [join [mm_net_addr $net 0] :] merged an RDB of this node" $log]
        set switched [string first $switch $log]
        assert {$switched == -1 || ($merged != -1 && $merged < $switched)}
        $C debug mm-repair-request-off 0
        assert_no_match "*[status $A mm_origin_id]*" [$A debug mm-gc-mark hs]
        assert_no_match "*[status $A mm_origin_id]*" [$A debug mm-gc-mark hh]
        # P never had the clock of the hold. Its new writes leave its log.
        $P incrby hs 7
        $P hincrby hh f 7
        $P config set mvcc-tombstone-max-age 2
        wait_for_condition 100 100 {[status $P mm_ops_entries] == 0} else {fail "[status $P mm_ops_entries] entries"}
        for {set i 0} {$i < 60} {incr i} {$P set padp $i}
        $A debug mm-heartbeat-off 1
        mm_net_cut $net {0} {2} reject
        mm_net_control [lindex $net 0] "heal [dict get [lindex $net 1] src]"
        mm_net_control [lindex $net 1] "heal [dict get [lindex $net 0] src]"
        wait_for_condition 200 100 {[$P get hs] == [$A get hs] && [$P hget hh f] == [$A hget hh f] && [$A get hs] != 105} else {fail "no convergence of A and P"}
        $A debug mm-heartbeat-off 0
        mm_net_heal $net
        wait_for_condition 300 100 {[lsort -unique [lmap n $nodes {list [$n get hs] [$n hget hh f]}]] eq {{112 112}}} else {fail "lost"}
        assert_equal {0 0 0} [lmap n $nodes {status $n mm_ops_late_lost}]
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}

# As the test before, but C sends a filtered RDB. The covers of A show all writes of C, and A does not have their values: the
# RDB must have the keys on hold.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    test "MM away: a filtered RDB has the keys that the other node holds" {
        lassign $nodes A P C
        $A set hs 1
        $A hset hh f 1
        $A hset srch f 100
        $C incrby hs 2
        $C hincrby hh f 2
        mma_wait_settled $nodes
        mm_net_cut $net {0} {1 2} reject
        wait_for_condition 100 100 {[status $A connected_upstreams] == 0 || [status $A master_link_status] eq {down}} else {fail "the link is up"}
        $A config set rreplay-pending-max-entries 10000 repl-backlog-size 10mb
        $A set hs 100
        $A copy srch hh replace
        after 50
        $C incrby hs 5
        $C hincrby hh f 5
        wait_for_condition 100 100 {[$P get hs] == 8 && [$P hget hh f] == 8} else {fail "P did not get the writes of C"}
        foreach n [list $A $P] {$n config set multi-master-ops-keep-memory 0 mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[status $P mm_ops_entries] == 0} else {fail "[status $P mm_ops_entries] entries"}
        $P config set mvcc-tombstone-max-age 86400
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {
            $C set padc $pad
            $P set padp $pad
        }
        wait_for_condition 100 100 {[$P exists padc]} else {fail "P did not get the last write of C"}
        $A debug mm-heartbeat-off 1
        $A config set mm-divergence-repair yes
        mm_net_control [lindex $net 0] "heal [dict get [lindex $net 1] src]"
        mm_net_control [lindex $net 1] "heal [dict get [lindex $net 0] src]"
        wait_for_condition 3000 10 {[status $A mm_partial_held] == 2} else {fail "no hold"}
        mm_net_cut $net {0} {1 2} reject
        # P and C merge, then A and C.
        foreach n [list $P $C] {$n config set mm-divergence-repair yes}
        wait_for_condition 300 100 {[$P get hs] == 105 && [$P hget hh f] == 105} else {fail "P did not get the value of C"}
        # A continues the stream of C only after a merge (C asks A for no merge here).
        mm_net_cut $net {1} {2} reject
        $C debug mm-repair-request-off 1
        set switch "replica [join [mm_net_addr $net 0] :] after its primary switch"
        set switches [count_log_message 0 $switch]
        set filtered [status $A mm_merge_filtered]
        set skipped [status $A mm_merge_filtered_skipped]
        $A debug mm-heartbeat-off 0
        mm_net_control [lindex $net 0] "heal [dict get [lindex $net 2] src]"
        mm_net_control [lindex $net 2] "heal [dict get [lindex $net 0] src]"
        wait_for_condition 300 100 {[$A get hs] == 105 && [$A hget hh f] == 105} else {fail "A did not get the value of C"}
        assert_equal $switches [count_log_message 0 $switch]
        assert_equal 1 [expr {[status $A mm_merge_filtered] - $filtered}]
        assert_morethan [status $A mm_merge_filtered_skipped] $skipped
        assert_equal 0 [status $A mm_partial_held]
    }
}

# P loses the DEL and its own newer partial write in a crash: it saved its RDB before the DEL came. The partial write made
# the key again on A, and the GC of A removed the tombstone, so the key has no clock there. The old value of P must not win.
foreach first {P A} {
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair yes} {
    test "MM away: a deleted key that a partial write made again does not get its old value from a node that lost the DEL in a crash, node $first merges first" {
        lassign $nodes A P
        $P config set rreplay-pending-max-entries 10000
        $A set str 5
        $A hset hash f 5 g 5
        $A zadd zset 5 f 5 g
        mma_wait_settled $nodes
        mm_net_cut $net {0} {1} drop
        $A del str hash zset
        after 20
        $P incr str
        $P hincrby hash f 1
        $P zincrby zset 1 f
        $P save
        mm_net_heal $net
        wait_for_condition 200 100 {[lsort -unique [lmap n $nodes {list [$n get str] [$n hgetall hash] [$n zrange zset 0 -1 withscores]}]] eq {{1 {f 1} {f 1}}}} else {
            fail "no convergence before the crash"
        }
        # The DEL leaves the queue and the backlog of A.
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {$A set pad $pad}
        wait_for_condition 200 100 {[status $A mvcc_tombstones] == 0 && [status $A mm_ops_entries] == 0} else {fail "[status $A mvcc_tombstones] tombstones"}
        assert_match {*clock 0 *} [$A multimaster keyinfo str]
        $P config rewrite
        mm_net_cut $net {0} {1} reject
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set P [srv 0 client]
        set nodes [list $A $P]
        mm_net_control [lindex $net [expr {$first eq {P} ? 0 : 1}]] "heal *"
        after 4000
        mm_net_heal $net
        wait_for_condition 300 100 {[status $P mm_restart_repair] == 0 && [status $P mm_mesh_closed] == 1 && [status $A mm_mesh_closed] == 1} else {fail "no repair after the restart"}
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence: [lmap n $nodes {$n get str}]"}
        after 3000
        foreach n $nodes {
            assert_equal {1 {f 1} {f 1}} [list [$n get str] [$n hgetall hash] [$n zrange zset 0 -1 withscores]]
            $n debug mm-tombstone-check
        }
    }
}
}
}

# The frames of the partial writes are lost, and a forced GC passed all writes of the outage. seq: the writes in clock
# order (A or P, then the command), and the value that this order gives, on both nodes.
set mma_lost_deltas {
    set-incr     str  {A {set $k 100} P {incrby $k 5}}                                  105
    set-decr     str  {A {set $k 100} P {incr $k} P {decrby $k 4}}                      97
    set-float    str  {A {set $k 100} P {incrbyfloat $k 5.5}}                           105.5
    incr-set     str  {P {incrby $k 5} A {set $k 100}}                                  100
    incr-both    str  {P {incrby $k 5} A {set $k 100} P {incrby $k 7} A {incrby $k 2}}  109
    incr-incr    str  {A {incrby $k 3} P {incrby $k 5}}                                 9
    hset         hash {A {hset $k f 100} P {hincrby $k f 5} A {hset $k g 7}}            {f 105 g 7}
    hset-float   hash {A {hset $k f 100} P {hincrbyfloat $k f 5.5} A {hset $k g 7}}     {f 105.5 g 7}
    hset-late    hash {P {hincrby $k f 5} A {hset $k f 100} A {hset $k g 7}}            {f 100 g 7}
    hset-other   hash {P {hincrby $k f 5} A {hset $k g 7}}                              {f 6 g 7}
    hset-own     hash {A {hset $k f 100} P {hincrby $k f 5} P {hset $k n 8}}            {f 105 g 1 n 8}
    hset-both    hash {P {hincrby $k f 5} A {hset $k f 100 g 7} P {hincrby $k f 2 } A {hincrby $k f 3}}  {f 105 g 7}
    hpexpire     hash {A {hpexpire $k 1 fields 1 f} P {hincrby $k f 5} A {hset $k g 7}} {f 5 g 7}
    zadd         zset {A {zadd $k 100 f} P {zincrby $k 5 f} A {zadd $k 7 g}}            {f 105 g 7}
    zadd-late    zset {P {zincrby $k 5 f} A {zadd $k 100 f} A {zadd $k 7 g}}            {f 100 g 7}
}

proc mma_lost_step {A P k seq i} {
    if {$i * 2 >= [llength $seq]} return
    [set [lindex $seq [expr {$i * 2}]]] {*}[subst -nocommands [lindex $seq [expr {$i * 2 + 1}]]]
}

# lost: the queue of the returning node drops the frames, or the node restarts and a full sync takes the place of the frames.
# With aof only the GC of the returning node is forced. Else the GC of the other node also removed the clock of the expired
# field: nothing shows that the partial write is newer than the expire, so the field keeps its old value too.
if {[mm_net_supported]} {
foreach lost {queue rdb aof} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica no multi-master no repl-diskless-sync-delay 0}} {
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair yes} {
    lassign $nodes A P
    set R [srv [expr {-$size}] client]
    $R replicaof {*}[mm_net_addr $net 1]
    if {$lost eq {rdb}} {
        $P config set save "3600 1000000"
    } elseif {$lost eq {aof}} {
        $P config set appendonly yes
        waitForBgrewriteaof $P
    }
    $P config rewrite
    set want_of {}
    foreach {name type seq want} $mma_lost_deltas {dict set want_of $name $want}

    test "MM away: an overwrite of a peer keeps the newer partial writes whose frames were lost and that a forced GC passed ($lost)" {
        foreach {name type seq want} $mma_lost_deltas {mma_doubt_make $A $type $name}
        wait_for_condition 100 100 {[mma_equal $nodes] && [$R dbsize] == [$P dbsize]} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        for {set i 0} {$i < 4} {incr i} {
            foreach {name type seq want} $mma_lost_deltas {mma_lost_step $A $P $name $seq $i}
            after 20
        }
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {
            $A set pad $pad
            $P set padp $pad
        }
        foreach n [expr {$lost eq {aof} ? $P : $nodes}] {$n config set mvcc-tombstone-max-age 2}
        after 4500
        if {$lost ne {aof}} {dict set want_of hpexpire {f 6 g 7}}
        if {$lost ne {queue}} {
            restart_server 0 true false
            set P [srv 0 client]
            set nodes [list $A $P]
            $P config set rreplay-pending-max-entries 1000 mvcc-tombstone-max-age 2
            after 2500
        }
        wait_for_condition 100 100 {[$R dbsize] == [$P dbsize] && [$R debug digest] eq [$P debug digest]} else {fail "the replica has other data"}
        mm_net_heal $net
        wait_for_condition 300 100 {[status $P mm_mesh_closed] == 1 && [$A exists padp] && [$P exists pad]} else {fail "no merge"}
        wait_for_condition 300 100 {[mma_equal $nodes] && [status $P mm_content_digest] eq [status $A mm_content_digest]} else {fail "no convergence"}
        set bad {}
        foreach {name type seq want} $mma_lost_deltas {
            foreach n $nodes w {A P} {
                set v [mma_doubt_value $n $type $name]
                if {$v ne [dict get $want_of $name]} {lappend bad "$name on $w: $v, not [dict get $want_of $name]"}
            }
        }
        assert_equal {} $bad
    }

    test "MM away: after that the logs are empty, no repair applies a write two times, and the plain replica has the same data ($lost)" {
        foreach n $nodes {
            wait_for_condition 100 100 {[status $n mm_ops_entries] == 0 && [status $n mm_ops_kept_bytes] == 0 && [status $n mvcc_element_records] == 0} else {
                fail "[status $n mm_ops_entries] entries, [status $n mm_ops_kept_bytes] bytes, [status $n mvcc_element_records] records"
            }
            assert_equal 0 [status $n mm_ops_kept_dropped]
            $n debug mm-tombstone-check
            $n debug mm-ops-check
        }
        mm_net_cut $net {1} {0} reject
        after 500
        for {set i 0} {$i < 60} {incr i} {
            $A set pad $pad$i
            $P set padp $pad$i
        }
        mm_net_heal $net
        wait_for_condition 300 100 {[$P get pad] eq "${pad}59" && [$A get padp] eq "${pad}59" && [status $P mm_mesh_closed] == 1} else {fail "no second merge"}
        foreach {name type seq want} $mma_lost_deltas {foreach n $nodes {assert_equal [dict get $want_of $name] [mma_doubt_value $n $type $name] $name}}
        wait_for_condition 100 100 {[$R debug digest] eq [$P debug digest] && [status $R mm_digest] eq [status $P mm_digest]} else {fail "the replica has other data"}
    }
}
}
}
}

# Above multi-master-ops-keep-memory the oldest entries go, also on the plain replica. The nodes still get equal data: k:7
# gets the value of the newest write (INCR), not the value of the SET and the INCR.
if {[mm_net_supported]} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica no multi-master no repl-diskless-sync-delay 0}} {
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair yes multi-master-ops-keep-memory 100kb} {
    lassign $nodes A P
    set R [srv [expr {-$size}] client]
    $R replicaof {*}[mm_net_addr $net 1]

    test {MM away: the partial writes that stay for a peer keep the memory limit, on the plain replica too} {
        $A set hot 1
        $A hset hash f 1
        for {set i 0} {$i < 1000} {incr i} {$A set k:$i 1}
        wait_for_condition 100 100 {[mma_equal $nodes] && [$R dbsize] == [$P dbsize]} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        $A set hot 100
        $A hset hash f 100
        $A set k:7 100
        for {set i 0} {$i < 2000} {incr i} {$P incr hot}
        for {set i 0} {$i < 1000} {incr i} {
            $P hset hash g:$i 1
            $P incr k:$i
        }
        $P hincrby hash f 5
        $P hset hash last 1
        $P config set mvcc-tombstone-max-age 2
        after 5000
        set kept [status $P mm_ops_entries]
        assert_morethan $kept 100
        assert_morethan [status $P mm_ops_kept_keys] 0
        assert_morethan 102401 [status $P mm_ops_kept_bytes]
        assert_equal [expr {3001 - $kept}] [status $P mm_ops_kept_dropped]
        wait_for_condition 100 100 {[status $R mm_ops_entries] == $kept} else {fail "[status $R mm_ops_entries] entries on the replica, not $kept"}
        $P config set multi-master-ops-keep-memory 0
        wait_for_condition 100 100 {[status $P mm_ops_entries] == 0 && [status $R mm_ops_entries] == 0 && [status $P mm_ops_kept_bytes] == 0} else {
            fail "[status $P mm_ops_entries] and [status $R mm_ops_entries] entries"
        }
        $P debug mm-tombstone-check
        mm_net_heal $net
        wait_for_condition 300 100 {[status $P mm_mesh_closed] == 1 && [$A exists hash] && [$A hexists hash last]} else {fail "no merge"}
        wait_for_condition 300 100 {[mma_equal $nodes] && [status $P mm_content_digest] eq [status $A mm_content_digest]} else {fail "no convergence"}
        assert_equal {2 2} [list [$A get k:8] [$A get k:7]]
    }
}
}
}

# Writes of two elements during a cut, in clock order: {name type start sequence result}. No frame is lost, but each frame comes
# after the forced GC of both nodes, which gave the key the clock of the newest removed element.
set mma_late_writes {
    hincrby      hash   {f 1 g 1} {A {hset $k f 100} P {hincrby $k f 5} A {hset $k g 7}}        {f 105 g 7}
    hincrfloat   hash   {f 1 g 1} {A {hset $k f 100} P {hincrbyfloat $k f 5.5} A {hset $k g 7}} {f 105.5 g 7}
    hincr-first  hash   {f 1 g 1} {P {hincrby $k f 5} A {hset $k f 100} A {hset $k g 7}}        {f 100 g 7}
    hincr-hdel   hash   {f 1 g 1} {P {hincrby $k f 5} A {hdel $k f} A {hset $k g 7}}            {g 7}
    hdel-hincr   hash   {f 1 g 1} {A {hdel $k f} P {hincrby $k f 5} A {hset $k g 7}}            {f 5 g 7}
    hincr-own    hash   {f 1 g 1} {A {hset $k f 100} P {hincrby $k f 5} P {hset $k g 7}}        {f 105 g 7}
    hincr-new    hash   {}        {A {hset $k f 100} P {hincrby $k f 5} A {hset $k g 7}}        {f 105 g 7}
    hset         hash   {f 1 g 1} {P {hset $k f 50} A {hset $k g 7}}                            {f 50 g 7}
    hset-new     hash   {}        {P {hset $k f 50} A {hset $k g 7}}                            {f 50 g 7}
    hset-script  hash   {f 1 g 1} {P {eval {redis.call('hset', KEYS[1], 'f', 50); redis.call('hincrby', KEYS[1], 'f', 5); redis.call('hset', KEYS[1], 'n', 1); redis.call('hset', KEYS[1], 'n', 2)} 1 $k} A {hset $k g 7}} {f 55 g 7 n 2}
    hset-old     hash   {f 1 g 1} {P {hset $k f 50} A {hset $k f 100} A {hset $k g 7}}          {f 100 g 7}
    hset-hdel    hash   {f 1 g 1} {P {hset $k f 50} A {hdel $k f} A {hset $k g 7}}              {g 7}
    hdel-hset    hash   {f 1 g 1} {A {hdel $k f} P {hset $k f 50} A {hset $k g 7}}              {f 50 g 7}
    hdel         hash   {f 1 g 1} {P {hdel $k f} A {hset $k g 7}}                               {g 7}
    zincrby      zset   {1 f 1 g} {A {zadd $k 100 f} P {zincrby $k 5 f} A {zadd $k 7 g}}        {f 105 g 7}
    zincr-zrem   zset   {1 f 1 g} {P {zincrby $k 5 f} A {zrem $k f} A {zadd $k 7 g}}            {g 7}
    zadd         zset   {1 f 1 g} {P {zadd $k 50 f} A {zadd $k 7 g}}                            {f 50 g 7}
    zadd-old     zset   {1 f 1 g} {P {zadd $k 50 f} A {zadd $k 100 f} A {zadd $k 7 g}}          {f 100 g 7}
    zadd-zrem    zset   {1 f 1 g} {P {zadd $k 50 f} A {zrem $k f} A {zadd $k 7 g}}              {g 7}
    zrem         zset   {1 f 1 g} {P {zrem $k f} A {zadd $k 7 g}}                               {g 7}
    sadd         set    {f g}     {P {sadd $k x} A {sadd $k y}}                                 {f g x y}
    sadd-srem    set    {f g}     {P {sadd $k x} A {sadd $k x} A {srem $k x} A {sadd $k y}}     {f g y}
    srem-sadd    set    {f g}     {A {srem $k f} P {srem $k f} P {sadd $k f} A {sadd $k y}}     {f g y}
    srem         set    {f g}     {P {srem $k f} A {sadd $k y}}                                 {g y}
    xadd         stream {1-1 1-2} {P {xadd $k 2-1 e 1} A {xadd $k 3-1 e 1}}                     {1-1 1-2 2-1 3-1}
    xadd-xdel    stream {1-1 1-2} {P {xadd $k 2-1 e 1} A {xadd $k 2-1 e 1} A {xdel $k 2-1} A {xadd $k 3-1 e 1}} {1-1 1-2 3-1}
    xdel         stream {1-1 1-2} {P {xdel $k 1-1} A {xadd $k 3-1 e 1}}                         {1-2 3-1}
}

proc mma_late_make {n type k start} {
    switch $type {
        hash {if {$start ne {}} {$n hset $k {*}$start}}
        zset {$n zadd $k {*}$start}
        set {$n sadd $k {*}$start}
        stream {foreach id $start {$n xadd $k $id e 1}}
    }
}

proc mma_late_value {n type k} {
    switch $type {
        hash {set d [$n hgetall $k]}
        zset {set d [$n zrange $k 0 -1 withscores]}
        set {return [lsort [$n smembers $k]]}
        stream {return [lmap x [$n xrange $k - +] {lindex $x 0}]}
    }
    return [concat {*}[lmap f [lsort [dict keys $d]] {list $f [dict get $d $f]}]]
}

if {[mm_net_supported]} {
foreach restart {no rdb aof} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica no multi-master no repl-diskless-sync-delay 0}} {
mma_mesh 2 {rreplay-pending-max-entries 10000 repl-backlog-size 10mb mm-divergence-repair no} {
    lassign $nodes A P
    set R [srv [expr {-$size}] client]
    $R replicaof {*}[mm_net_addr $net 1]
    if {$restart eq {rdb}} {
        $P config set save "3600 1000000"
    } elseif {$restart eq {aof}} {
        $P config set appendonly yes
        waitForBgrewriteaof $P
    }
    $P config rewrite

    test "MM away: a late write applies if it is newer than the last write of its element, after a forced GC of other elements (restart $restart)" {
        foreach {name type start seq want} $mma_late_writes {mma_late_make $A $type $name $start}
        wait_for_condition 100 100 {[mma_equal $nodes] && [$R dbsize] == [$P dbsize]} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        for {set i 0} {$i < 4} {incr i} {
            foreach {name type start seq want} $mma_late_writes {mma_lost_step $A $P $name $seq $i}
            after 20
        }
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        after 4500
        foreach n $nodes {$n config set mvcc-tombstone-max-age 86400}
        if {$restart ne {no}} {
            restart_server 0 true false
            set P [srv 0 client]
            set nodes [list $A $P]
        }
        wait_for_condition 100 100 {[$R dbsize] == [$P dbsize] && [$R debug digest] eq [$P debug digest]} else {fail "the replica has other data"}
        mm_net_heal $net
        $A set enda 1
        $P set endp 1
        wait_for_condition 300 100 {[status $P mm_mesh_closed] == 1 && [$P exists enda] && [$A exists endp]} else {fail "the frames did not come"}
        after 1000
        set bad {}
        foreach {name type start seq want} $mma_late_writes {
            foreach n [list $A $P $R] w {A P replica} {
                set v [mma_late_value $n $type $name]
                if {$v ne $want} {lappend bad "$name on $w: $v, not $want"}
            }
        }
        assert_equal {} $bad
        wait_for_condition 100 100 {[status $P mm_content_digest] eq [status $A mm_content_digest] && [$R debug digest] eq [$P debug digest]} else {fail "the digests differ"}
        foreach n $nodes {
            assert_equal 0 [status $n mm_divergence_repairs]
            $n debug mm-tombstone-check
            $n debug mm-ops-check
        }
    }
}
}
}
}

# Late writes as in mma_late_writes, for three more kinds of writes: {kind name type start sequence result}. The result of a
# hash has the fields that have a TTL after "ttl". A key with a TTL has "expire" at the end. Each sequence also runs with the two nodes changed ("-back"): only the
# node P restarts, so it gets late frames after the restart, and the other node merges the data of P. A merge has no late
# DEL, so del-incr runs only in the other direction with a restart: nothing shows that the DEL was before the HINCRBY.
set mma_late_kinds {
    del  del-hash     hash   {f 1 g 1} {P {del $k} A {hset $k g 7}}                                {g 7}
    del  del-later    hash   {f 1 g 1} {A {hset $k n 8} P {del $k} P {hset $k f 50} A {hset $k g 7}} {f 50 g 7}
    del  del-incr     hash   {f 1 g 1} {P {del $k} A {hincrby $k f 5} A {hset $k g 7}}             {f 5 g 7}
    del  del-again    hash   {f 1 g 1} {P {del $k} P {hset $k f 50} A {hset $k n 8} A {hset $k g 7}} {f 50 g 7 n 8}
    del  del-hdel     hash   {f 1 g 1} {P {del $k} P {hset $k f 50} A {hdel $k f} A {hset $k g 7}} {g 7}
    del  del-ttl      hash   {f 1 g 1} {A {expire $k 10000} P {del $k} P {hset $k f 50} A {hset $k g 7}} {f 50 g 7}
    del  del-expire   hash   {f 1 g 1} {P {del $k} A {hset $k g 7} A {expire $k 10000}}            {g 7 expire}
    del  del-hexpire  hash   {f 1 g 1} {P {del $k} A {hset $k g 7} A {hexpire $k 10000 fields 1 g}} {g 7 ttl g}
    del  del-zset     zset   {1 f 1 g} {P {del $k} A {zadd $k 7 g}}                                {g 7}
    del  del-set      set    {f g}     {P {del $k} A {sadd $k x}}                                  {x}
    del  del-stream   stream {1-1 1-2} {P {del $k} A {xadd $k 3-1 e 1}}                            {3-1}
    del  del-group    stream {1-1 1-2} {P {del $k} A {xadd $k 3-1 e 1} A {xgroup create $k g1 0}}  {3-1}
    del  del-xdel     stream {1-1 1-2} {P {del $k} A {xadd $k 3-1 e 1} A {xdel $k 3-1}}            {}
    ttl  hset-hexpire hash   {f 1 g 1} {P {hset $k f 50} A {hexpire $k 10000 fields 1 f} A {hset $k g 7}} {f 50 g 7 ttl f}
    ttl  hexpire-hset hash   {f 1 g 1} {A {hexpire $k 10000 fields 1 f} P {hset $k f 50} A {hset $k g 7}} {f 50 g 7}
    ttl  hset-both    hash   {f 1 g 1} {P {hset $k f 50} A {hset $k f 100} A {hexpire $k 10000 fields 1 f}} {f 100 g 1 ttl f}
    ttl  hsetex       hash   {f 1 g 1} {P {hsetex $k ex 10000 fields 1 f 50} A {hexpire $k 10000 fields 1 f} A {hpersist $k fields 1 f} A {hset $k g 7}} {f 50 g 7}
    ttl  hexpire-late hash   {f 1 g 1} {P {hexpire $k 10000 fields 1 f} A {hset $k g 7}}           {f 1 g 7 ttl f}
    ttl  hexpire-old  hash   {f 1 g 1} {P {hexpire $k 10000 fields 1 f} A {hexpire $k 9000 fields 1 f} A {hpersist $k fields 1 f} A {hset $k g 7}} {f 1 g 7}
    ttl  hset-hset    hash   {f 1 g 1} {A {hexpire $k 10000 fields 1 f} P {hset $k f 50} A {hexpire $k 9000 fields 1 g} A {hset $k n 7}} {f 50 g 1 n 7 ttl g}
    ttl  hincrby      hash   {f 1 g 1} {P {hincrby $k f 5} A {hexpire $k 10000 fields 1 f} A {hset $k g 7}} {f 6 g 7 ttl f}
    ttl  hdel-hexpire hash   {f 1 g 1} {P {hdel $k f} A {hexpire $k 10000 fields 1 f} A {hset $k g 7}} {g 7}
    seen srem         set    {f g}     {P {srem $k f} A {sadd $k y}}                               {g y}
    seen srem-seen    set    {f g}     {A {srem $k f} A {sadd $k f} P {srem $k f} A {sadd $k y}}   {f g y}
    seen srem-add     set    {f g}     {P {srem $k f} A {srem $k f} A {sadd $k f} A {sadd $k y}}   {f g y}
    seen srem-both    set    {f g}     {P {srem $k f} A {srem $k f} A {sadd $k y}}                 {g y}
    seen srem-own     set    {f g}     {P {sadd $k x} P {srem $k x} A {sadd $k y}}                 {f g y}
    seen srem-again   set    {f g}     {P {srem $k f} P {sadd $k f} A {srem $k f} A {sadd $k y}}   {f g y}
}

proc mma_late_ttl_value {n type k} {
    set v [mma_late_value $n $type $k]
    set ttl {}
    if {$type eq {hash}} {foreach {f x} $v {if {[$n httl $k fields 1 $f] > 0} {lappend ttl $f}}}
    if {$ttl ne {}} {lappend v ttl {*}$ttl}
    if {[$n ttl $k] > 0} {lappend v expire}
    return $v
}

if {[mm_net_supported]} {
foreach {conflict kinds} {lww {del ttl} add-wins seen} {
foreach restart {no rdb aof} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica no multi-master no repl-diskless-sync-delay 0}} {
mma_mesh 2 [list rreplay-pending-max-entries 10000 repl-backlog-size 10mb mm-divergence-repair no mm-set-conflict $conflict] {
    lassign $nodes A P
    set R [srv [expr {-$size}] client]
    $R replicaof {*}[mm_net_addr $net 1]
    if {$restart eq {rdb}} {
        $P config set save "3600 1000000"
    } elseif {$restart eq {aof}} {
        $P config set appendonly yes
        waitForBgrewriteaof $P
    }
    $P config rewrite
    set cases {}
    foreach {kind name type start seq want} $mma_late_kinds {
        if {$kind ni $kinds} continue
        if {$restart eq {no} || $name ne {del-incr}} {lappend cases $kind $name $type $start $seq $want}
        set back {}
        foreach {n cmd} $seq {lappend back [expr {$n eq {A} ? {P} : {A}}] $cmd}
        lappend cases $kind $name-back $type $start $back $want
    }

    test "MM away: both nodes write during a cut, and the GC of both passes the writes before the frames come (restart $restart, $conflict)" {
        foreach {kind name type start seq want} $cases {mma_late_make $A $type $name $start}
        wait_for_condition 100 100 {[mma_equal $nodes] && [$R dbsize] == [$P dbsize]} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        for {set i 0} {$i < 4} {incr i} {
            foreach {kind name type start seq want} $cases {mma_lost_step $A $P $name $seq $i}
            after 20
        }
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        after 4500
        foreach n $nodes {$n config set mvcc-tombstone-max-age 86400}
        if {$restart ne {no}} {
            restart_server 0 true false
            set P [srv 0 client]
            set nodes [list $A $P]
        }
        wait_for_condition 100 100 {[$R dbsize] == [$P dbsize] && [$R debug digest] eq [$P debug digest]} else {fail "the replica has other data"}
        mm_net_heal $net
        $A set enda 1
        $P set endp 1
        wait_for_condition 300 100 {[status $P mm_mesh_closed] == 1 && [$P exists enda] && [$A exists endp]} else {fail "the frames did not come"}
        after 1000
        foreach n $nodes {
            assert_equal 0 [status $n mm_divergence_repairs]
            $n debug mm-tombstone-check
            $n debug mm-ops-check
        }
    }

    foreach {kind what} {
        del {a late DEL removes the older elements of a key and keeps the newer ones}
        ttl {a late HSET applies before a newer HEXPIRE of the field, which keeps its TTL}
        seen {with add-wins a late SREM removes the member that it saw and keeps a newer add}
    } {
        if {$kind ni $kinds} continue
        test "MM away: $what, after a forced GC (restart $restart)" {
            set bad {}
            foreach {k name type start seq want} $cases {
                if {$k ne $kind} continue
                foreach n [list $A $P $R] w {A P replica} {
                    set v [mma_late_ttl_value $n $type $name]
                    if {$v ne $want} {lappend bad "$name on $w: $v, not $want"}
                }
            }
            assert_equal {} $bad
            wait_for_condition 50 100 {[mma_equal $nodes]} else {fail "the nodes differ"}
            assert_equal [list [$P dbsize] [$P dbsize]] [list [$A dbsize] [$R dbsize]]
            assert_equal [$P debug digest] [$R debug digest]
            if {$kind eq {del} && $restart eq {no}} {
                assert_equal 1 [llength [$A xinfo groups del-group]]
                assert_equal 1 [llength [$P xinfo groups del-group-back]]
            }
        }
    }
}
}
}
}
}

# A stream can be empty and still be a key with a last ID, so each check also reads EXISTS and the last ID. One node
# deletes the key, the other one moves its last ID later (XADD or XSETID) and removes an entry with XDEL 1.2 s after that.
# The GC runs each second, so it passes the write of the last ID before the XDEL. The late DEL then removes the older entries,
# and the stream stays with its last ID, as without a GC. Before, the GC removed the clock of the last ID, and the late
# DEL removed the key on one node only. With a restart, P has this state from its RDB.
if {[mm_net_supported]} {
foreach restart {no rdb} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica no multi-master no repl-diskless-sync-delay 0}} {
mma_mesh 2 {rreplay-pending-max-entries 10000 repl-backlog-size 10mb mm-divergence-repair no} {
    lassign $nodes A P
    set R [srv [expr {-$size}] client]
    $R replicaof {*}[mm_net_addr $net 1]
    if {$restart eq {rdb}} {$P config set save "3600 1000000"}
    $P config rewrite

    test "MM away: a late DEL keeps the last ID of a stream when a forced GC passed the last ID before a newer XDEL (restart $restart)" {
        foreach k {xadd:a xadd:p xsetid:a xsetid:p} {
            foreach id {1-1 1-2} {$A xadd $k $id e 1}
        }
        wait_for_condition 100 100 {[mma_equal $nodes] && [$R dbsize] == [$P dbsize]} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        $P del xadd:a xsetid:a
        $A del xadd:p xsetid:p
        after 20
        foreach {n w} [list $A a $P p] {
            $n xadd xadd:$w 3-1 e 1
            $n xsetid xsetid:$w 9-1
        }
        after 1200
        foreach {n w} [list $A a $P p] {
            $n xdel xadd:$w 3-1
            $n xdel xsetid:$w 1-1
        }
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        after 4500
        foreach n $nodes {$n config set mvcc-tombstone-max-age 86400}
        if {$restart ne {no}} {
            restart_server 0 true false
            set P [srv 0 client]
            set nodes [list $A $P]
        }
        wait_for_condition 100 100 {[$R dbsize] == [$P dbsize] && [$R debug digest] eq [$P debug digest]} else {fail "the replica has other data"}
        mm_net_heal $net
        $A set enda 1
        $P set endp 1
        wait_for_condition 300 100 {[status $P mm_mesh_closed] == 1 && [$P exists enda] && [$A exists endp]} else {fail "the frames did not come"}
        wait_for_condition 100 100 {[$R exists enda] && [$R debug digest] eq [$P debug digest]} else {fail "the replica has other data after the heal"}
        set bad {}
        foreach {n who} [list $A A $P P $R replica] {
            foreach {k last} {xadd:a 3-1 xadd:p 3-1 xsetid:a 9-1 xsetid:p 9-1} {
                set have [list exists [$n exists $k] entries [$n xrange $k - +]]
                if {[$n exists $k]} {lappend have last [dict get [$n xinfo stream $k] last-generated-id]}
                if {$have ne [list exists 1 entries {} last $last]} {lappend bad "$k on $who: $have"}
            }
        }
        assert_equal {} $bad
        assert_equal 1 [mma_equal $nodes]
        foreach n $nodes {
            assert_equal 0 [status $n mm_divergence_repairs]
            $n debug mm-tombstone-check
            $n debug mm-ops-check
        }
    }
}
}
}
}

# The node with the old RDB has a GC cutoff above the writes that it lost. The old RDB has the link to the peer, so the
# peer delays its full syncs until the test removed this link. The test needs the state without tombstones, so mm-hold-tombstones
# is no: a node keeps the tombstones that its last peers can lack, also after REPLICAOF NO ONE, because they can come back.
set mma_overrides {active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 2 save {} mm-divergence-confirm-time 2 mm-hold-tombstones no}
start_server [list tags {"repl external:skip"} overrides $mma_overrides] {
start_server [list overrides $mma_overrides] {
    test {MM away: a node that restarts with an old RDB gets its data back and deletes nothing on its peer} {
        set A [srv -1 client]
        set P [srv 0 client]
        set A_addr [list [srv -1 host] [srv -1 port]]
        $P replicaof add {*}$A_addr
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $P mm_mesh_closed] == 1} else {fail "the mesh did not close"}
        for {set i 0} {$i < 20} {incr i} {$A set base:$i v}
        wait_for_condition 100 100 {[$P dbsize] == 20} else {fail "no convergence"}
        $P save
        for {set i 0} {$i < 50} {incr i} {
            $A set lost:a$i v
            $P set lost:p$i v
        }
        wait_for_condition 100 100 {[$P dbsize] == 120 && [$A dbsize] == 120} else {fail "no convergence"}
        foreach n [list $A $P] {wait_for_condition 100 100 {[status $n mvcc_gc_progress_clock] > 0} else {fail "the safe clock does not move"}}
        # The node runs alone with the old data until the GC of both nodes passed the lost writes.
        $A config set repl-diskless-sync-delay 60
        $A replicaof no one
        restart_server 0 true false 1 nosave
        set P [srv 0 client]
        $P replicaof no one
        assert_equal 20 [$P dbsize]
        $A config set repl-diskless-sync-delay 0
        $P set alone v
        foreach n [list $A $P] {$n set tick v; $n del tick}
        after 4000
        foreach n [list $A $P] {
            wait_for_condition 100 100 {[status $n mvcc_tombstones] == 0} else {fail "[status $n mvcc_tombstones] tombstones"}
        }
        assert_equal 21 [$P dbsize]
        $P replicaof add {*}$A_addr
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 300 100 {
            [$P dbsize] == 121 && [status $A mm_mesh_closed] == 1 && [mma_equal [list $A $P]]
        } else {fail "A has [$A dbsize] keys, P has [$P dbsize] keys"}
        # A later merge in each direction, with deletes whose tombstones are gone.
        $A del base:0
        after 4000
        $A debug change-repl-id
        $P debug change-repl-id
        after 5000
        wait_for_condition 300 100 {[mma_equal [list $A $P]]} else {fail "no convergence after the merges"}
        assert_equal {120 120} [list [$A dbsize] [$P dbsize]]
        foreach n [list $A $P] {
            assert_equal {0 0} [list [status $n mm_away_keys_refused] [status $n mm_away_keys_removed]]
        }
    }
}
}

# Both nodes run alone after REPLICAOF NO ONE. P writes a key, then A deletes it and restarts. The old peer can come back, so A
# keeps the tombstone after the restart too (the peers line of mm-node.local), and the older write of P does not bring the key
# back. A new node with a copy of the RDB of A had no peer: it removes the tombstone by age. MULTIMASTER FORGET of the last
# old peer ends the hold, also after a restart.
foreach restart {rdb aof} {
set overrides [list active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 2 save {} appendonly [expr {$restart eq {aof} ? {yes} : {no}}] mm-divergence-confirm-time 2]
start_server [list tags {"repl external:skip"} overrides $overrides] {
start_server [list overrides $overrides] {
start_server {overrides {active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 2 save {}}} {
    test "MM away: a node without peers keeps its tombstones after a restart, and an old peer does not bring the key back ($restart)" {
        set P [srv -2 client]
        set A [srv -1 client]
        $P replicaof add [srv -1 host] [srv -1 port]
        $A replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $P mm_mesh_closed] == 1} else {fail "the mesh did not close"}
        $A set gone old
        $A set stay v
        mma_wait_covered [list $A $P]
        foreach n [list $A $P] {wait_for_condition 100 100 {[status $n mvcc_gc_progress_clock] > 0} else {fail "the safe clock does not move"}}
        foreach n [list $A $P] {$n replicaof no one}
        wait_for_condition 100 100 {[status $A connected_slaves] == 0 && [status $P connected_slaves] == 0} else {fail "a link is up"}
        $P set gone late
        after 10
        $A del gone
        if {$restart eq {rdb}} {
            $A save
            file copy -force [file join [lindex [$A config get dir] 1] dump.rdb] [file join [lindex [r config get dir] 1] dump.rdb]
            restart_server 0 true false 1 nosave
            assert_equal {1 1} [list [r dbsize] [s mvcc_tombstones]]
        }
        restart_server -1 true false 1 nosave
        set A [srv -1 client]
        assert_equal {1 1} [list [$A dbsize] [status $A mvcc_tombstones]]
        after 5000
        if {$restart eq {rdb}} {
            wait_for_condition 100 100 {[s mvcc_tombstones] == 0} else {fail "a node that had no peer keeps a tombstone"}
        }
        assert_equal 1 [status $A mvcc_tombstones]
        $P replicaof add [srv -1 host] [srv -1 port]
        $A replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 300 100 {[status $A mm_mesh_closed] == 1 && [status $P mm_mesh_closed] == 1 && [mma_equal [list $A $P]]} else {fail "no convergence"}
        foreach n [list $A $P] {assert_equal {stay {}} [list [$n keys *] [$n get gone]]}
        foreach n [list $A $P] {$n replicaof no one}
        $A del stay
        set pid [status $P mm_origin_id]
        catch {$P shutdown nosave}
        restart_server -1 true false 1 nosave
        set A [srv -1 client]
        after 5000
        assert_equal 1 [expr {[status $A mvcc_tombstones] > 0}]
        wait_for_condition 150 100 {![catch {$A multimaster forget $pid}]} else {fail "the old peer is not forgotten"}
        wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0} else {fail "the hold does not end"}
        assert_equal -1 [string first "peers" [exec cat [file join [lindex [$A config get dir] 1] mm-node.local]]]
    }
}
}
}
}

# Return the field of the origin id in INFO multimaster of node n, or 0.
proc mma_origin_field {n id field} {
    if {![regexp -line [format {^mm_origin_[0-9]+:id=%s,.*[,]%s=([0-9]+)} $id $field] [$n info multimaster] -> value]} { return 0 }
    return $value
}

# X writes count keys while its links to the other nodes hold their data: the frames are on the links without an ACK, and
# the queue cap (10) drops the oldest of them from the queue.
proc mma_held_writes {X net prefix count} {
    mm_net_cut $net {2} {0 1} drop
    for {set i 0} {$i < $count} {incr i} {$X set $prefix:$i v}
    foreach peer {0 1} {
        assert {[mm_upstream_line_field $X {*}[mm_net_addr $net $peer] replay_pending_frames] == 10}
    }
}

if {[mm_net_supported]} {
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    lassign $nodes A B X
    set xid [status $X mm_origin_id]

    test "MM away: the data cover of a writer moves on after its queue dropped frames that were on the links" {
        wait_for_condition 100 100 {[mma_origin_field $A $xid data_cover] > 0 && [mma_origin_field $B $xid data_cover] > 0} else {fail "no data cover"}
        mma_held_writes $X $net old 40
        mm_net_heal $net
        foreach n $nodes {wait_for_condition 100 100 {[mma_count $n old:*] == 40} else {fail "the held frames did not arrive"}}
        foreach peer {0 1} {
            foreach field {replay_pending_dropped replay_fullsync_required repair_pending} {
                assert_equal 0 [mm_upstream_line_field $X {*}[mm_net_addr $net $peer] $field]
            }
        }
        set own [status $X mm_data_cover_own]
        foreach n [list $A $B] {
            wait_for_condition 100 100 {[mma_origin_field $n $xid data_cover] >= $own && [status $n mm_data_cover_unanchored] == 0} else {
                fail "the data cover [mma_origin_field $n $xid data_cover] of X does not get to $own: unanchored [status $n mm_data_cover_unanchored]"
            }
        }
    }

    test "MM away: the keys that the peers deleted while that writer was away stay deleted" {
        mm_net_cut $net {2} {0 1} reject
        wait_for_condition 100 100 {[status $X master_link_status] eq {down}} else {fail "the link is up"}
        for {set i 0} {$i < 40} {incr i} {$A del old:$i}
        $X set new v
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {
            foreach n $nodes {$n set pad:[status $n mm_origin_id] $pad}
        }
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        foreach n [list $A $B] {wait_for_condition 100 100 {[status $n mvcc_tombstones] == 0} else {fail "[status $n mvcc_tombstones] tombstones"}}
        mm_net_heal $net
        wait_for_condition 300 100 {[mma_equal $nodes] && [$A get new] eq {v} && [status $X mm_away_keys_pending] == 0} else {fail "no convergence"}
        foreach n $nodes {assert_equal 0 [mma_count $n old:*]}
    }
}

mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    lassign $nodes A B X
    set xid [status $X mm_origin_id]

    test "MM away: the data cover of a writer stays below the frames that its queue dropped and its link lost, until a merge brings them" {
        wait_for_condition 100 100 {[mma_origin_field $A $xid data_cover] > 0 && [mma_origin_field $B $xid data_cover] > 0} else {fail "no data cover"}
        foreach n [list $A $B] {$n debug mm-repair-pause 1}
        set before [status $X mm_data_cover_own]
        mma_held_writes $X $net lost 40
        set own [status $X mm_data_cover_own]
        mm_net_cut $net {2} {0 1} reject
        foreach peer {0 1} {
            wait_for_condition 100 100 {[mm_upstream_line_field $X {*}[mm_net_addr $net $peer] replay_pending_dropped] >= 30} else {fail "no lost frames"}
        }
        mm_net_heal $net
        $X set after v
        foreach n [list $A $B] {
            wait_for_condition 100 100 {[$n get after] eq {v}} else {fail "the link did not come back"}
        }
        after 2500
        foreach n [list $A $B] {
            assert {[mma_count $n lost:*] < 40}
            assert {[mma_origin_field $n $xid data_cover] < $own}
        }
        foreach n [list $A $B] {$n debug mm-repair-pause 0}
        foreach n [list $A $B] {
            wait_for_condition 200 100 {[mma_count $n lost:*] == 40 && [mma_origin_field $n $xid data_cover] >= $own} else {
                fail "[mma_count $n lost:*] keys, data cover [mma_origin_field $n $xid data_cover], own $own"
            }
        }
    }

    test "MM away: a writer that shuts down with frames that its queue dropped and that have no ACK repairs its peers after the restart" {
        wait_for_condition 100 100 {[mma_origin_field $A $xid data_cover] > 0 && [mm_upstream_line_field $X {*}[mm_net_addr $net 0] repair_pending] == 0 && [mm_upstream_line_field $X {*}[mm_net_addr $net 1] repair_pending] == 0} else {fail "the repair did not end"}
        $X config set save "3600 1"
        $X config rewrite
        mma_held_writes $X $net down 40
        restart_server 0 true false
        set X [srv 0 client]
        assert_equal 40 [mma_count $X down:*]
        mm_net_cut $net {2} {0 1} reject
        after 500
        foreach n [list $A $B] {assert_equal 0 [mma_count $n down:*]}
        mm_net_heal $net
        foreach n [list $A $B] {
            wait_for_condition 200 100 {[mma_count $n down:*] == 40} else {fail "[mma_count $n down:*] of 40 keys"}
        }
    }
}
}

# A key that only partial writes made has no clock, in no state of a node.
proc mma_partial_make {n p} {
    $n incr $p:incr
    $n incrbyfloat $p:incrbyfloat 1.5
    $n append $p:append aa
    $n setrange $p:setrange 0 aa
    $n setbit $p:setbit 1 1
    $n pfadd $p:pfadd a
    foreach e {f g} {
        $n hincrby $p:hincrby $e 1
        $n hincrbyfloat $p:hincrbyfloat $e 1.5
        $n zincrby $p:zincrby 1 $e
    }
}

if {[mm_net_supported]} {
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    test "MM away: a key that only partial writes made stays deleted after a long outage, and in doubt it stays" {
        lassign $nodes A P
        foreach {round first} {a 1 b 0 lost 1} {
            mma_partial_make $A $round:old
            mma_partial_make $A $round:own
            $A hincrby $round:part f 1
            $A hincrby $round:part2 f 1
            if {$round eq {b}} {
                # The logs of P still have the writes at the cut, and they hold the clocks of two elements.
                mma_wait_covered $nodes
            } else {
                mma_wait_settled $nodes
            }
            foreach n $nodes {
                wait_for_condition 200 100 {[status $n mm_data_cover_compared] ne 0} else {fail "the nodes did not compare their data"}
            }
            if {$round eq {b}} {assert_morethan [status $P mm_ops_entries] 0}
            mm_net_cut $net {1} {0} reject
            wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
            # The writes that A never has: partial writes, new keys, and elements with a clock in a key without one.
            $P incr $round:own:incr
            $P append $round:own:append bb
            $P hincrby $round:own:hincrby f 5
            $P zincrby $round:own:zincrby 5 f
            $P incr $round:new:incr
            $P hset $round:new:hash f 1
            $P sadd $round:new:set m
            $P zadd $round:new:zset 1 m
            $P rpush $round:new:list m
            $P xadd $round:new:stream 1-1 f v
            $P hset $round:part n 1
            $P hset $round:part2 n 1
            $P hdel $round:part2 n
            after 10
            if {$round eq {lost}} {
                # A loses the keys, no node deletes them.
                $A eval {server.set_repl(server.REPL_NONE); server.call('del', unpack(server.call('keys', 'lost:*')))} 0
            } else {
                $A del {*}[$A keys $round:*]
            }
            if {$round eq {b}} {
                # A clean restart of the node that is away keeps the proof.
                $P config set save "3600 1000000"
                $P config rewrite
                restart_server 0 true false 1 save
                set P [srv 0 client]
                set nodes [list $A $P]
            }
            $A del pad padp
            $P del pad padp
            set pad [string repeat x 500]
            for {set i 0} {$i < 60} {incr i} {
                $A set pad $pad
                $P set padp $pad
            }
            foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
            foreach n $nodes {
                wait_for_condition 100 100 {[status $n mvcc_tombstones] == 0 && [status $n mvcc_element_clocks] <= 2 * ($round eq {b})} else {fail "the GC did not remove the clocks"}
            }
            mma_heal_first $net $first $A $P
            wait_for_condition 300 100 {[status $P mm_mesh_closed] == 1 && [mma_equal $nodes] && [status $P mm_away_keys_pending] == 0} else {
                fail "no convergence: $round [lsort [$A keys *]] / [lsort [$P keys *]]"
            }
            if {$round eq {a}} {
                # P removes the keys only after a save.
                assert_equal 1 [status $P mm_away_saves]
                assert_equal 1 [llength [glob -directory [lindex [$P config get dir] 1] mm-removed-*.rdb]]
            }
            foreach n $nodes {
                if {$round eq {lost}} {
                    assert_equal 9 [mma_count $n lost:old:*]
                } else {
                    assert_equal {} [$n keys $round:old:*]
                    assert_equal [lsort [lmap k {incr append hincrby zincrby} {string cat $round:own:$k}]] [lsort [$n keys $round:own:*]]
                    assert_equal {f 6} [$n hgetall $round:own:hincrby]
                    assert_equal {f 6} [$n zrange $round:own:zincrby 0 -1 withscores]
                }
                assert_equal {2 aabb} [list [$n get $round:own:incr] [$n get $round:own:append]]
                assert_equal 6 [mma_count $n $round:new:*]
                assert_equal 1 [$n hget $round:part n]
                $n debug mm-tombstone-check
                $n config set mvcc-tombstone-max-age 3600
            }
        }
    }
}
# A does not get the partial writes of C, but B does. The GC of B then removes their log entries, so nothing shows them.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair yes} {
    test "MM away: a key that only partial writes of a third node made stays when a node that never had it merges" {
        lassign $nodes A B C
        mma_partial_make $A old
        mma_wait_settled $nodes
        foreach n $nodes {
            wait_for_condition 200 100 {[status $n mm_data_cover_compared] ne 0} else {fail "the nodes did not compare their data"}
        }
        mm_net_cut $net {0} {1 2} reject
        wait_for_condition 100 100 {[status $A connected_upstreams] == 0 || [status $A master_link_status] eq {down}} else {fail "the link is up"}
        mma_partial_make $C new
        wait_for_condition 100 100 {[mma_count $B new:*] == 9} else {fail "B did not get the writes of C"}
        after 10
        $A del {*}[$A keys old:*]
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {
            $A set pad $pad
            $C set padp $pad
            $B set padb $pad
        }
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2 multi-master-ops-keep-memory 0}
        wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0 && [status $B mm_ops_entries] == 0 && [status $C mm_ops_entries] == 0} else {
            fail "the GC did not run: [status $B mm_ops_entries] and [status $C mm_ops_entries] entries"
        }
        # The progress of A goes by age: B and C are then a closed mesh without A, and their safe clock passes the cut.
        set cut [clock microseconds]
        foreach n [list $B $C] {
            wait_for_condition 100 100 {[status $n mm_mesh_closed] == 1 && [status $n mvcc_gc_progress_clock] > $cut} else {fail "the safe clock did not pass the cut"}
        }
        after 1500
        # Only the links between A and B come back.
        mm_net_control [lindex $net 0] "heal [dict get [lindex $net 1] src]"
        mm_net_control [lindex $net 1] "heal [dict get [lindex $net 0] src]"
        wait_for_condition 300 100 {[$A exists padb] && [$B exists pad] && [status $B mm_away_keys_pending] == 0} else {fail "A and B did not merge"}
        after 3000
        foreach n [list $A $B] {assert_equal {0 9} [list [mma_count $n old:*] [mma_count $n new:*]]}
        mm_net_heal $net
        wait_for_condition 300 100 {[lsort -unique [lmap n $nodes {status $n mm_mesh_closed}]] eq 1 && [mma_equal $nodes]} else {
            fail "no convergence: [lmap n $nodes {lsort [$n keys *]}]"
        }
        foreach n $nodes {
            assert_equal 9 [mma_count $n new:*]
            $n debug mm-tombstone-check
        }
    }
}
# A deletes keys while it has no link to B and C, and merges with B first. C has a link to B, and gets its link to A only later.
# hold yes: A keeps the tombstones. hold no: the GC removes them, as above the memory limit of the tombstones. C then merges
# from B while B still has the keys, so the data covers of C pass the deletes. With hold yes, the merge of B closes the link of
# C, and C can get the RDB of B while the elements of the 8 hashes and sorted sets wait on B for the save. Then C has them
# until its merge with A, and removes these keys after a save (8). Else the tombstones of B remove them (0).
foreach {hold repair} {yes no no no no yes} {
    mma_mesh 3 [list rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair $repair mm-hold-tombstones $hold] {
        test "MM away: deleted keys stay deleted when three nodes merge at different times, tombstones stay $hold, repair $repair" {
            lassign $nodes A B C
            mma_partial_make $A old
            for {set i 0} {$i < 5} {incr i} {
                $A set old:set:$i v
                $A hset old:hash:$i a 1 b 2
                $A rpush old:list:$i a b
            }
            mma_wait_settled $nodes
            foreach n $nodes {
                wait_for_condition 200 100 {[status $n mm_data_cover_compared] ne 0} else {fail "the nodes did not compare their data"}
            }
            mm_net_cut $net {0} {1 2} reject
            wait_for_condition 100 100 {[status $A connected_upstreams] == 0 || [status $A master_link_status] eq {down}} else {fail "the link is up"}
            mma_partial_make $C new
            after 10
            $A del {*}[$A keys *]
            after 10
            $C set old:set:0 new
            set pad [string repeat x 500]
            for {set i 0} {$i < 60} {incr i} {
                $A set pad $pad
                $C set padp $pad
                $B set padb $pad
            }
            set cut [clock microseconds]
            foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
            foreach n [list $B $C] {
                wait_for_condition 100 100 {[status $n mm_mesh_closed] == 1 && [status $n mvcc_gc_progress_clock] > $cut} else {fail "the safe clock did not pass the cut"}
            }
            after 3000
            assert_equal [expr {$hold ? 24 : 0}] [status $A mvcc_tombstones]
            mm_net_control [lindex $net 0] "heal [dict get [lindex $net 1] src]"
            mm_net_control [lindex $net 1] "heal [dict get [lindex $net 0] src]"
            wait_for_condition 300 100 {[$A exists padb] && [$B exists pad] && [status $B mm_away_keys_pending] == 0} else {fail "A and B did not merge"}
            after 3000
            foreach n [list $A $B] {assert_equal {old:set:0 9} [list [$n keys old:*] [mma_count $n new:*]]}
            mm_net_heal $net
            wait_for_condition 300 100 {
                [lsort -unique [lmap n $nodes {status $n mm_mesh_closed}]] eq 1 && [mma_equal $nodes] && [status $C mm_away_keys_pending] == 0
            } else {
                fail "no convergence: [lmap n $nodes {lsort [$n keys *]}]"
            }
            foreach n $nodes {
                assert_equal {old:set:0 new 9} [list [$n keys old:*] [$n get old:set:0] [mma_count $n new:*]]
                $n debug mm-tombstone-check
            }
            assert {[status $C mm_away_keys_removed] in [expr {$hold ? {0 8} : 23}]}
            foreach n $nodes {assert {[status $n mm_away_missed] ne 1}}
        }
    }
}
# The deletes of node i of nodes go to node j while no other link is up, and the removal of the keys on j waits for 60 seconds: its
# save fails. level: the server level of j.
proc mma_mark_wait {nodes net i j level} {
    set a [lindex $nodes $i]
    set b [lindex $nodes $j]
    set old [mma_count $a old:*]
    after 10
    $a del {*}[$a keys old:*]
    after 10
    mma_mark_pad $nodes
    foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
    wait_for_condition 100 100 {[status $a mvcc_tombstones] == 0} else {fail "[status $a mvcc_tombstones] tombstones"}
    after 1000
    $b config set rdb-key-save-delay 200000
    mma_mark_link $net $i $j heal
    wait_for_condition 300 100 {[count_log_message $level "saves an RDB with $old keys"] == 1} else {fail "no save"}
    for {set t 0} {$t < 100 && [status $b mm_away_save_errors] == 0} {incr t} {
        catch {exec kill -9 [get_child_pid $level]}
        after 100
    }
    assert_equal [list 1 $old] [list [status $b mm_away_save_errors] [status $b mm_away_keys_pending]]
    $b config set rdb-key-save-delay 0
}

# The queues of the links that are down lose their frames.
proc mma_mark_pad {nodes} {
    set pad [string repeat x 500]
    for {set t 0} {$t < 60} {incr t} {
        foreach n $nodes {$n set pad:[status $n mm_origin_id] $pad}
    }
}

# Cut or heal the links between the nodes i and j.
proc mma_mark_link {net i j how} {
    if {$how eq {cut}} {
        mm_net_cut $net $i $j reject
        return
    }
    mm_net_control [lindex $net $i] "heal [dict get [lindex $net $j] src]"
    mm_net_control [lindex $net $j] "heal [dict get [lindex $net $i] src]"
}

# Return 1 if an RDB of node n names the origin in its mark (mmAwayFromCat()).
proc mma_mark_names {n origin} {
    $n config set rdbcompression no
    wait_for_condition 100 100 {![catch {$n save} err]} else {fail $err}
    set f [open [file join [lindex [$n config get dir] 1] [lindex [$n config get dbfilename] 1]] rb]
    set data [read $f]
    close $f
    return [regexp "$origin:a\[0-9\]+" $data]
}

# A deletes the keys and then gets a second RDB of B, whose keys still wait and whose GC cutoff passed the cover of A for C. The
# keys that B has too many are deletes of A, so A does not take the mark. If A had it, A and C kept it for each other.
# B merges from A only 3 seconds after A merged from B. So the data cover of B for C, and the GC cutoff of B, are above the cover of A
# for C in the second RDB. C wrote nothing in that time, so A lacks no delete of C.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no enable-debug-command yes} {
    test "MM away: the node that deleted the keys does not take the mark of a peer that did not remove them yet" {
        lassign $nodes A B C
        for {set i 0} {$i < 20} {incr i} {$A set old:$i v}
        mma_wait_settled $nodes
        mm_net_cut $net {0} {1 2} reject
        wait_for_condition 100 100 {[status $A connected_upstreams] == 0 || [status $A master_link_status] eq {down}} else {fail "the link is up"}
        after 10
        $A del {*}[$A keys old:*]
        mma_mark_pad $nodes
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0} else {fail "[status $A mvcc_tombstones] tombstones"}
        after 3000
        $B config set rdb-key-save-delay 20000 mvcc-tombstone-max-age 1
        $B debug mm-repair-pause 1
        mma_mark_link $net 0 1 heal
        wait_for_condition 300 100 {[mma_count $A pad:*] == 3} else {fail "A did not merge from B"}
        after 3000
        $B debug mm-repair-pause 0
        wait_for_condition 300 100 {[mma_count $A pad:*] == 3 && [status $B mm_away_keys_removed] == 20} else {fail "B did not remove the keys"}
        $B config set rdb-key-save-delay 0
        mm_net_heal $net
        wait_for_condition 300 100 {
            [lsort -unique [lmap n $nodes {status $n mm_mesh_closed}]] eq 1 && [mma_equal $nodes] && [status $C mm_away_keys_pending] == 0
        } else {
            fail "no convergence: [lmap n $nodes {lsort [$n keys *]}]"
        }
        assert_equal {0 0 0} [lmap n $nodes {mma_count $n old:*}]
        assert_equal 0 [count_log_message -2 "this node can still have keys that another node deleted"]
        assert_equal {0 0 0} [lmap n $nodes {status $n mm_away_missed}]
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}

# C writes nothing, so a data cover for C that is higher than that of the other node shows no write that the other node lacks.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    test "MM away: an origin that wrote nothing does not keep the keys that a peer deleted" {
        lassign $nodes A P C
        mma_wait_covered $nodes
        $P config set multi-master-no-forward yes
        mma_mark_link $net 0 2 cut
        after 2000
        for {set i 0} {$i < 20} {incr i} {$A set old:$i v}
        set now [clock microseconds]
        wait_for_condition 100 100 {[mma_count $P old:*] == 20 && [mma_count_covered $A $now] == 1} else {fail "no convergence before the cut"}
        mma_mark_link $net 0 1 cut
        $A del {*}[$A keys old:*]
        mma_mark_pad [list $A $P]
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0} else {fail "[status $A mvcc_tombstones] tombstones"}
        after 2000
        mma_mark_link $net 1 2 cut
        mma_mark_link $net 0 1 heal
        wait_for_condition 300 100 {[mma_count $A pad:*] == 2 && [mma_count $P pad:*] == 2 && [status $P mm_away_keys_pending] == 0} else {fail "no merge"}
        after 2000
        assert_equal {0 0} [lmap n [list $A $P] {mma_count $n old:*}]
        $P config set multi-master-no-forward no
        mm_net_heal $net
        wait_for_condition 300 100 {[lsort -unique [lmap n $nodes {status $n mm_mesh_closed}]] eq 1 && [mma_equal $nodes]} else {fail "no convergence"}
        assert_equal {0 0 0} [lmap n $nodes {mma_count $n old:*}]
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}

# C joins A, and A merges from it. Then C goes again. P never had C as a peer, so it has no data cover for C, but C wrote nothing.
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no multi-master-auto-mesh no} {
    start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-auto-mesh no}} {
        test "MM away: a removed origin that wrote nothing does not refuse a filtered RDB" {
            lassign $nodes A P
            set C [srv 0 client]
            set C_id [status $C mm_origin_id]
            for {set i 0} {$i < 300} {incr i} {$A set k:$i v}
            $A set x v
            $A del x
            mma_wait_settled $nodes
            $A config set multi-master-no-forward yes
            $C replicaof add {*}[mm_net_addr $net 0]
            $A replicaof remove {*}[mm_net_addr $net 1]
            set syncs [count_log_message -2 "sync: Finished with success"]
            $A replicaof add [srv 0 host] [srv 0 port]
            wait_for_condition 200 100 {[count_log_message -2 "sync: Finished with success"] > $syncs && [$C dbsize] == 300} else {fail "A and C did not merge"}
            $A replicaof add {*}[mm_net_addr $net 1]
            $A replicaof remove [srv 0 host] [srv 0 port]
            $C replicaof remove {*}[mm_net_addr $net 0]
            wait_for_condition 300 100 {[count_log_message -2 "$C_id: its last forward link to this node stopped"] == 1} else {fail "the progress of C did not go"}
            after 2000
            $A config set mvcc-tombstone-max-age 2
            wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0} else {fail "[status $A mvcc_tombstones] tombstones"}
            $A config set mvcc-tombstone-max-age 86400
            mma_wait_covered $nodes
            mma_mark_link $net 0 1 cut
            mma_mark_pad [list $A]
            set filtered [status $P mm_merge_filtered]
            mma_mark_link $net 0 1 heal
            wait_for_condition 300 100 {[mma_count $P pad:*] == 1} else {fail "P did not merge from A"}
            assert_equal 0 [count_log_message -2 "is below the GC limit (origin $C_id"]
            assert_morethan [status $P mm_merge_filtered] $filtered
            assert_lessthan [status $P mm_merge_filtered_keys] 300
        }
    }
}

# The process chain of the node n in its mm-node.local, empty without one.
proc mma_chain {n} {
    set fh [open [file join [lindex [$n config get dir] 1] mm-node.local]]
    set text [read $fh]
    close $fh
    set chain {}
    regexp {\nchain ([^\n]*)} $text -> chain
    return $chain
}

# P is away, and A deletes keys that P has. The GC removes the tombstones, then P starts again two times. A knows only the
# first process of P, so P must tell the clock at the start of each process since then: else the data cover of P is not known,
# and the old keys come back on both nodes.
if {[mm_net_supported]} {
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    test "MM away: keys that a peer deleted stay deleted when the node that was away started again two times" {
        lassign $nodes A P
        mma_lost_deletes $A $P $net
        $P config rewrite
        for {set j 0} {$j < 2} {incr j} {
            restart_server 0 true false 1 save
            set P [srv 0 client]
            $P set own:$j v
        }
        assert_equal 3 [regexp -all {\.[0-9a-f]+} [mma_chain $P]]
        mm_net_heal $net
        wait_for_condition 300 100 {[$A exists padp] && [$P exists pad] && [mma_equal [list $A $P]] && [status $P mm_away_keys_pending] == 0} else {
            fail "no convergence: [lsort [$A keys *]] / [lsort [$P keys *]]"
        }
        foreach n [list $A $P] {assert_equal {0 2} [list [mma_count $n old:*] [mma_count $n own:*]]}
    }
}
}

# C merges two times from B while the keys of B wait, and it starts again from its AOF: no RDB of B shows the deletes of A, so C
# keeps the mark with the name of A. A merge from A shows them. A is the primary of C at the shutdown, so C continues the stream
# of A with a partial resync after the restart, and that stream does not bring the deletes. A node that merges refuses a partial
# resync, so no merge starts before C is connected.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no appendonly yes} {
    test "MM away: a node that can lack a delete keeps the mark until a merge shows the delete, also after a restart" {
        lassign $nodes A B C
        for {set i 0} {$i < 20} {incr i} {$A set old:$i v}
        mma_wait_settled $nodes
        set id [status $A mm_origin_id]
        foreach {i j} {0 1 0 2 1 2} {mma_mark_link $net $i $j cut}
        mma_mark_wait $nodes $net 0 1 -1
        mma_mark_link $net 1 2 heal
        wait_for_condition 200 100 {[status $C mm_away_missed] == 1} else {fail "C did not take the mark"}
        assert_equal 1 [mma_mark_names $C $id]
        mma_mark_link $net 1 2 cut
        mma_mark_pad $nodes
        set merges [count_log_message 0 "changes. New replication ID"]
        mma_mark_link $net 1 2 heal
        wait_for_condition 200 100 {[count_log_message 0 "changes. New replication ID"] > $merges} else {fail "C did not merge again"}
        assert_equal {1 20 20} [list [status $C mm_away_missed] [mma_count $C old:*] [status $B mm_away_keys_pending]]
        mma_mark_link $net 1 2 cut
        after 1500
        $C config rewrite
        foreach i {1 0} {
            wait_for_condition 2000 5 {[status $C master_port] == [lindex [mm_net_addr $net $i] 1]} else {fail "C does not try the link to node $i"}
        }
        restart_server 0 true false
        set C [srv 0 client]
        set nodes [list $A $B $C]
        assert_equal {1 20 1} [list [status $C mm_away_missed] [mma_count $C old:*] [mma_mark_names $C $id]]
        foreach n [list $A $C] {$n debug mm-repair-pause 1}
        mma_mark_link $net 0 2 heal
        wait_for_condition 200 100 {[status $C master_link_status] eq {up} && [count_log_message 0 "has this node as upstream.*lost frames for this node.*is queued"] > 0} else {fail "C is not connected to A"}
        assert_equal {1 1} [list [status $C mm_away_missed] [expr {[count_log_message 0 "without a full sync (primary switch)"] > 0}]]
        foreach n [list $A $C] {$n debug mm-repair-pause 0}
        wait_for_condition 300 100 {[status $C mm_away_missed] == 0 && [mma_count $C old:*] == 0} else {fail "C did not remove the keys: [$C info multimaster]"}
        mm_net_heal $net
        wait_for_condition 900 100 {
            [lsort -unique [lmap n $nodes {status $n mm_mesh_closed}]] eq 1 && [mma_equal $nodes] && [status $B mm_away_keys_pending] == 0
        } else {
            fail "no convergence: [lmap n $nodes {lsort [$n keys *]}]"
        }
        assert_equal {0 0 0} [lmap n $nodes {mma_count $n old:*}]
        assert_equal {0 0 0} [lmap n $nodes {status $n mm_away_missed}]
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}

# A is the only upstream of C. The links of C to A are down and the link of A to C is up, so the merge that A asks for waits for the
# primary link. B is no upstream of C, and its merge is behind it in the queue: it gets its turn after 60 seconds.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    test "MM away: a merge that waits for the primary link does not stop the merges behind it" {
        lassign $nodes A B C
        for {set i 0} {$i < 20} {incr i} {$A set old:$i v}
        mma_wait_settled $nodes
        foreach {i j} {0 1 0 2 1 2} {mma_mark_link $net $i $j cut}
        mma_mark_wait $nodes $net 0 1 -1
        mma_mark_link $net 1 2 heal
        wait_for_condition 200 100 {[status $C mm_away_missed] == 1} else {fail "C did not take the mark"}
        wait_for_condition 200 100 {[status $C mm_repair_queue] == 0} else {fail "a merge of C waits"}
        mma_mark_link $net 1 2 cut
        $C replicaof remove {*}[mm_net_addr $net 1]
        mma_mark_pad $nodes
        $B set behind 1
        set idA [status $A mm_origin_id]
        set idB [status $B mm_origin_id]
        set asked "has this node as upstream.*A merge session from it is queued"
        set a [count_log_message 0 "origin $idA) $asked"]
        set b [count_log_message 0 "origin $idB) $asked"]
        mm_net_control [lindex $net 2] "heal [dict get [lindex $net 0] src]"
        wait_for_condition 200 100 {[count_log_message 0 "origin $idA) $asked"] > $a} else {fail "A did not ask for a merge"}
        mma_mark_link $net 1 2 heal
        wait_for_condition 200 100 {[count_log_message 0 "origin $idB) $asked"] > $b} else {fail "B did not ask for a merge"}
        assert_equal {down 1 2 0} [list [status $C master_link_status] [status $C mm_away_missed] [status $C mm_repair_queue] [$C exists behind]]
        wait_for_condition 900 100 {[$C exists behind] == 1} else {fail "no merge from B: [$C info multimaster]"}
        assert_equal {down} [status $C master_link_status]
        if {[status $C mm_away_missed] == 0} {
            wait_for_condition 100 100 {[mma_count $C old:*] == 0} else {fail "the mark ended and the old keys stay: [$C info multimaster]"}
        }
    }
}

# A starts again from an RDB from before its deletes. B got them, but its keys still wait: the RDB of B does not show A its own
# lost deletes, so A takes the mark for itself.
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    test "MM away: a node that lost its own deletes takes the mark for itself" {
        lassign $nodes A B
        for {set i 0} {$i < 20} {incr i} {$A set old:$i v}
        mma_wait_settled $nodes
        $A save
        set id [status $A mm_origin_id]
        mma_mark_link $net 0 1 cut
        mma_mark_wait $nodes $net 0 1 0
        wait_for_condition 200 100 {[mma_count $A pad:*] == 2} else {fail "A did not merge from B"}
        $A config rewrite
        exec kill -9 [srv -1 pid]
        restart_server -1 true false
        set A [srv -1 client]
        set nodes [list $A $B]
        wait_for_condition 200 100 {[status $A mm_restart_repair] == 0 && [mma_count $A pad:*] == 2} else {fail "no repair after the restart"}
        assert_equal {1 20 20} [list [status $A mm_away_missed] [mma_count $A old:*] [status $B mm_away_keys_pending]]
        assert_equal 1 [mma_mark_names $A $id]
        wait_for_condition 900 100 {[status $B mm_away_keys_pending] == 0} else {fail "the keys of B still wait"}
        mma_mark_link $net 0 1 cut
        mma_mark_pad $nodes
        mma_mark_link $net 0 1 heal
        wait_for_condition 300 100 {[mma_count $A old:*] == 0 && [mma_equal $nodes]} else {
            fail "the deletes are lost: [lmap n $nodes {lsort [$n keys *]}]"
        }
        assert_equal {0 0} [lmap n $nodes {status $n mm_away_missed}]
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}

# After a failed save the node tries again in 60 seconds. The GC cutoff passes the new writes before that, and their log entries
# stay until the removal. The node that deleted the keys takes their old values back with a merge, so both nodes have the same.
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    test "MM away: a key that got a partial write while it waits for its removal stays, also after the GC cutoff passed the write" {
        lassign $nodes A P
        foreach k {new old} {
            $A set $k:set 10
            $A incr $k:incr
            $A hset $k:hset f 1
            $A hincrby $k:hincrby f 1
        }
        mma_wait_settled $nodes
        foreach n $nodes {
            wait_for_condition 200 100 {[status $n mm_data_cover_compared] == 1} else {fail "the nodes did not compare their data"}
        }
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        after 10
        $A del {*}[$A keys *]
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {
            $A set pad $pad
            $P set padp $pad
        }
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0} else {fail "[status $A mvcc_tombstones] tombstones"}
        $P config set rdb-key-save-delay 200000
        mm_net_heal $net
        wait_for_condition 300 100 {[count_log_message 0 "saves an RDB with 8 keys"] == 1} else {fail "no save"}
        # Another child can send the data to A, so go on until the save has its error.
        for {set i 0} {$i < 100 && [status $P mm_away_save_errors] == 0} {incr i} {
            catch {exec kill -9 [get_child_pid 0]}
            after 100
        }
        assert_equal {1 0 8} [list [status $P mm_away_save_errors] [status $P mm_away_saves] [status $P mm_away_keys_pending]]
        $P config set rdb-key-save-delay 0
        wait_for_condition 300 100 {[$A exists padp] == 1 && [status $A mm_mesh_closed] == 1} else {fail "A did not merge from P"}
        foreach k {set incr} {$P incr new:$k}
        foreach k {hset hincrby} {$P hincrby new:$k f 1}
        set now [clock microseconds]
        wait_for_condition 300 100 {[status $P mvcc_gc_progress_clock] > $now} else {fail "the GC of P does not go on"}
        after 2500
        assert_equal {4 8} [list [status $P mm_ops_entries] [status $P mm_away_keys_pending]]
        wait_for_condition 900 100 {[status $P mm_away_keys_pending] == 0} else {fail "the keys still wait"}
        assert_equal {pad padp} [lsort [concat [$P keys old:*] [$P keys pad*]]]
        foreach n $nodes {
            assert_equal {11 2 2 2} [list [$n get new:set] [$n get new:incr] [$n hget new:hset f] [$n hget new:hincrby f]]
        }
        assert_equal 4 [status $P mm_away_keys_removed]
        wait_for_condition 300 100 {[status $P mm_ops_entries] == 0} else {fail "the log has [status $P mm_ops_entries] entries"}
    }
}
}

# Writes that do not make a key: {type start write}. mma_lost_make writes a key of the table on node n.
set ::mma_lost_kinds {
    persist   string {set $k 1 ex 9000}         {persist $k}
    expire    string {set $k 1}                 {expire $k 9000}
    getex     string {set $k 1 ex 9000}         {getex $k persist}
    hexpire   hash   {hset $k f 1 g 1}          {hexpire $k 9000 fields 1 f}
    hpersist  hash   {hsetex $k ex 9000 fields 2 f 1 g 1} {hpersist $k fields 1 f}
    hdel      hash   {hset $k f 1 g 1}          {hdel $k f}
    hash      hash   {hset $k f 1 g 1}          {expire $k 9000}
    srem      set    {sadd $k f g}              {srem $k f}
    set       set    {sadd $k f g}              {expire $k 9000}
    zrem      zset   {zadd $k 1 f 1 g}          {zrem $k f}
    zset      zset   {zadd $k 1 f 1 g}          {expire $k 9000}
    lpop      list   {rpush $k a b c}           {lpop $k}
    lset      list   {rpush $k a b c}           {lset $k 0 z}
    ltrim     list   {rpush $k a b c}           {ltrim $k 0 1}
    list      list   {rpush $k a b c}           {expire $k 9000}
    stream    stream {xadd $k 1-1 f v}          {expire $k 9000}
}

# The nodes remove the keys of the table with a script that does not go to the other nodes: no node deletes them.
proc mma_lose {n} {
    $n eval {server.set_repl(server.REPL_AOF); for _, k in ipairs(server.call('keys', 'lost:*')) do server.call('del', k) end} 0
}

# The value and the expire time of each key of the table on node n.
proc mma_lost_state {n} {
    set state {}
    foreach {name type start write} $::mma_lost_kinds {
        lappend state $name [$n debug digest-value lost:$name] [$n pexpiretime lost:$name]
    }
    return $state
}

# A loses keys without a delete, then P writes them. A gets the frames, but such a write makes no key. The key clock of P is then
# newer than the loss, and A has all writes of P up to it. The keys must stay on P after an outage in which the GC removed all
# clocks, and come back on A with a repair. The keys sure:*, which A deleted, go. early: the GC removes the state of the lost keys
# before the writes of P. A restarts in the outage: with an RDB (no) or an AOF (yes). The GC keeps the clock of a missing key
# with a TTL (6 keys).
if {[mm_net_supported]} {
foreach {first repair early restart} {A no no {} P no yes no {} yes no yes} {
mma_mesh 2 [list rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no appendonly [expr {$restart eq {yes} ? {yes} : {no}}]] {
    test "MM away: a key that a node lost and that got a write of the peer stays after an outage, first merge {$first}, repair $repair, early GC $early, AOF of the restart {$restart}" {
        lassign $nodes A P
        foreach {name type start write} $::mma_lost_kinds {
            set k lost:$name
            $A {*}[subst -nocommands $start]
        }
        for {set i 0} {$i < 5} {incr i} {$A set sure:$i v}
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence before the loss"}
        mma_wait_covered $nodes
        mma_lose $A
        if {$early} {
            $A config set mvcc-tombstone-max-age 1
            after 4000
            $A config set mvcc-tombstone-max-age 3600
        }
        foreach {name type start write} $::mma_lost_kinds {
            set k lost:$name
            $P {*}[subst -nocommands $write]
        }
        for {set i 0} {$i < 5} {incr i} {$P set sure:$i w}
        set state [mma_lost_state $P]
        mma_wait_covered $nodes
        assert_equal {0 16} [list [mma_count $A lost:*] [mma_count $P lost:*]]
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        for {set i 0} {$i < 5} {incr i} {$A del sure:$i}
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {
            $A set pad $pad
            $P set padp $pad
        }
        if {$restart ne {}} {
            $A config set save "3600 1"
            restart_server -1 true false
            set A [srv -1 client]
            set nodes [list $A $P]
            mm_net_assert_cut $net 0 1 1000
            assert_equal 0 [mma_count $A lost:*]
        }
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        after 3000
        foreach n $nodes {
            wait_for_condition 100 100 {[status $n mvcc_tombstones] <= 6} else {fail "[status $n mvcc_tombstones] tombstones"}
        }
        foreach n $nodes {$n config set mm-divergence-repair $repair}
        if {$first ne {}} {
            set at [expr {$first eq {P}}]
            mm_net_control [lindex $net [expr {1 - $at}]] "heal *"
            wait_for_condition 300 100 {[[lindex $nodes $at] exists [lindex {padp pad} $at]]} else {fail "the first node did not merge"}
        }
        mm_net_heal $net
        wait_for_condition 300 100 {[mma_count $A sure:*] == 0 && [mma_count $P sure:*] == 0 && [$A exists padp] && [$P exists pad]} else {
            fail "sure [mma_count $A sure:*] [mma_count $P sure:*]"
        }
        assert_equal $state [mma_lost_state $P]
        foreach n $nodes {$n config set mm-divergence-repair yes}
        wait_for_condition 300 100 {[mma_equal $nodes]} else {
            fail "sure [mma_count $A sure:*] [mma_count $P sure:*], lost [mma_count $A lost:*] [mma_count $P lost:*]"
        }
        foreach n $nodes {assert_equal $state [mma_lost_state $n]}
        if {$restart eq {}} {assert_equal 5 [status $P mm_away_keys_removed]}
    }
}
}

# A loses keys, and only A gets a later write of P to them. A then has the clock of that write without the key. C has the older
# state of the keys: in its merge with A that clock is no delete. Then all nodes get the data of P, also the TTLs.
mma_mesh 3 [list rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no] {
    test "MM away: the clock of a write that came for a lost key is no delete for a third node, and the TTL comes back with the key" {
        lassign $nodes A P C
        foreach {name type start write} $::mma_lost_kinds {
            set k lost:$name
            $A {*}[subst -nocommands $start]
        }
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence before the loss"}
        mma_wait_covered $nodes
        mma_lose $A
        mm_net_cut $net {2} {0 1} reject
        wait_for_condition 100 100 {[status $C mm_mesh_closed] == 0} else {fail "the links are up"}
        foreach {name type start write} $::mma_lost_kinds {
            set k lost:$name
            $P {*}[subst -nocommands $write]
        }
        $P set last 1
        set state [mma_lost_state $P]
        wait_for_condition 100 100 {[$A exists last]} else {fail "A did not get the writes"}
        set pad [string repeat x 500]
        for {set i 0} {$i < 60} {incr i} {foreach n $nodes name {pada padp padc} {$n set $name $pad}}
        mm_net_cut $net {1} {0 2} reject
        after 500
        foreach i {0 2} {mm_net_control [lindex $net $i] "heal [dict get [lindex $net [expr {2 - $i}]] src]"}
        wait_for_condition 300 100 {[$C exists pada]} else {fail "C did not merge"}
        after 1000
        assert_equal 16 [mma_count $C lost:*]
        mm_net_heal $net
        foreach n $nodes {$n config set mm-divergence-repair yes}
        wait_for_condition 300 100 {[mma_equal $nodes]} else {fail "lost [lmap n $nodes {mma_count $n lost:*}]"}
        foreach n $nodes {assert_equal $state [mma_lost_state $n]}
    }
}
}

# Writes of A during a cut and a later DEL of P: {name start write later}. later: a write of A after the DEL.
set ::mma_held_kinds {
    string  {set $k 0}         {set $k 100}      {}
    append  {set $k 0}         {append $k 1}     {}
    incr    {set $k 5}         {incr $k}         {}
    hash    {hset $k f 0}      {hset $k f 100}   {}
    hash2   {hset $k f 0}      {hset $k f 100}   {hset $k g 7}
    hincr   {hset $k f 0}      {hincrby $k f 1}  {}
    set     {sadd $k a}        {sadd $k b}       {}
    set2    {sadd $k a}        {sadd $k b}       {sadd $k c}
    zset    {zadd $k 1 a}      {zadd $k 2 b}     {}
    list    {rpush $k a}       {rpush $k b}      {}
    list2   {rpush $k a}       {rpush $k b}      {rpush $k c}
    stream2 {xadd $k 1-1 f v}  {xadd $k 2-1 f v} {xadd $k 3-1 f v}
    stream  {xadd $k 1-1 f v}  {xadd $k 2-1 f v} {}
}

# During a cut A writes keys, then P deletes them, then A writes some of them again. The age of the tombstones passes on P,
# but A can lack the deletes, so P keeps the tombstones (mm-hold-tombstones, the default). The older writes of A must not
# make the keys again: late frames (lost 0), or a merge after lost frames (lost 1). P restarts with an RDB (no) or an
# AOF (yes). Keys that P emptied with HDEL and LPOP get only the elements that P did not remove. When all nodes have the
# deletes, the tombstones go. The last kind is not in the cases with a restart: a merge leaves an empty stream there. With limit, the tombstones are above the memory limit and go at once.
# With slow, the link of A to P comes back first, and P syncs from A while the elements that P deleted wait on A for a slow
# save (rdb-key-save-delay): the RDB for P still has them, with their old clocks.
if {[mm_net_supported]} {
foreach {lost repair restart limit slow} {0 no {} 0 0 0 no no 0 0 0 yes yes 0 0 1 no {} 0 0 1 yes no 0 0 1 yes no 0 1 0 no {} 1 0} {
set pending [expr {$lost ? 10 : 100000}]
mma_mesh 2 [list rreplay-pending-max-entries $pending repl-backlog-size 10mb multi-master-flow-control no mm-divergence-repair no mm-hold-tombstones yes appendonly [expr {$restart eq {yes} ? {yes} : {no}}]] {
    test "MM away: a write that is older than a delete does not bring the key back after the age of the tombstone, lost frames $lost, repair $repair, AOF of the restart {$restart}, above the memory limit $limit, slow save $slow" {
        lassign $nodes A P
        set kinds $::mma_held_kinds
        if {$restart ne {}} {set kinds [lrange $kinds 0 end-4]}
        foreach {name start write later} $kinds {
            set k late:$name
            $A {*}[subst -nocommands $start]
        }
        $A hset late:part f 1 g 1
        $A rpush late:lpart a b
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        foreach {name start write later} $kinds {
            set k late:$name
            $A {*}[subst -nocommands $write]
        }
        $A hset late:part h 1
        $A rpush late:lpart c
        after 20
        foreach {name start write later} $kinds {$P del late:$name}
        $P hdel late:part f g
        $P lpop late:lpart 2
        after 20
        foreach {name start write later} $kinds {
            set k late:$name
            if {$later ne {}} {$A {*}[subst -nocommands $later]}
        }
        $A set late:new 1
        if {$lost} {
            set pad [string repeat x 500]
            for {set i 0} {$i < 60} {incr i} {
                $A set pad $pad
                $P set padp $pad
            }
        }
        if {$restart ne {}} {
            $P config set save "3600 1"
            $P config rewrite
            restart_server 0 true false
            set P [srv 0 client]
            set nodes [list $A $P]
        }
        if {$limit} {$P config set mvcc-tombstone-max-memory 1}
        $P config set mvcc-tombstone-max-age 2
        after 5000
        if {$limit} {
            wait_for_condition 100 100 {[status $P mvcc_tombstones] == 0} else {fail "[status $P mvcc_tombstones] tombstones"}
        } else {
            assert_equal [expr {[llength $kinds] / 4 + 2}] [status $P mvcc_tombstones]
            assert_equal OK [$P debug mm-tombstone-check]
        }
        foreach n $nodes {$n config set mm-divergence-repair $repair}
        if {$slow} {
            $A config set rdb-key-save-delay 300000
            mm_net_control [lindex $net 1] "heal *"
            wait_for_log_messages -1 {"*a child saves an RDB with*that the peer deleted*"} 0 300 50
            $A config set rdb-key-save-delay 0
        }
        mm_net_heal $net
        if {$slow} {
            wait_for_log_messages 0 {"*elements of keys of the peer are not added: this node had them and deleted them*"} 0 300 50
        }
        if {$limit} {
            wait_for_condition 300 100 {[$P exists late:string] && ![$A exists late:string]} else {fail "the late write did not come"}
        } else {
            wait_for_condition 300 100 {[mma_equal $nodes] && [$P exists late:new]} else {fail "A [lsort [$A keys *]], P [lsort [$P keys *]]"}
            foreach n $nodes {
                assert_equal {late:hash2 late:list2 late:lpart late:new late:part late:set2 late:stream2} [lsort [$n keys late:*]]
                assert_equal {{g 7} c c c {h 1} 3-1} [list [$n hgetall late:hash2] [$n smembers late:set2] [$n lrange late:list2 0 -1] [$n lrange late:lpart 0 -1] [$n hgetall late:part] [lindex [$n xrange late:stream2 - +] 0 0]]
                wait_for_condition 100 100 {[status $n mvcc_tombstones] == 0} else {fail "[status $n mvcc_tombstones] tombstones stay"}
            }
        }
    }
}
}
}

# A write of the full key of A during a cut, with older and newer element writes of P: {name start older full newer newer2 value}.
# value: the value on all nodes.
set ::mma_full_kinds {
    hrestore {hset $k f 0 r 0 o 0} {hset $k o 1 p 1} {restore $k 0 $dh replace}  {hset $k n 1 w 9} {hdel $k r}  {f 100 n 1 w 9}
    hcopy    {hset $k f 0 r 0 o 0} {hset $k o 1 p 1} {copy src:h $k replace}     {hset $k n 1 w 9} {hdel $k r}  {f 100 n 1 w 9}
    hrename  {hset $k f 0 r 0 o 0} {hset $k o 1 p 1} {rename src:rh $k}          {hset $k n 1 w 9} {hdel $k r}  {f 100 n 1 w 9}
    hincr    {hset $k f 0 r 0 o 0} {hset $k o 1 p 1} {restore $k 0 $dh replace}  {hincrby $k f 5}  {hset $k n 1 r 7} {f 105 n 1 r 7 w 100}
    httl     {hset $k f 0 r 0 o 0} {hset $k o 1 p 1} {restore $k 9999999999999 $dh replace absttl} {hset $k n 1} {hset $k w 9} {f 100 n 1 r 100 w 9}
    hexpire  {hset $k f 0 r 0 o 0} {hset $k o 1 p 1} {restore $k 0 $dh replace}  {hexpire $k 9000 fields 1 f} {hset $k n 1} {f 100 n 1 r 100 w 100}
    hpersist {hset $k f 0 r 0 o 0} {hexpire $k 5000 fields 1 f} {restore $k 0 $dt replace} {hpersist $k fields 1 f} {hset $k n 1} {f 100 n 1 w 100}
    hdel     {hset $k f 0 r 0 o 0} {hset $k o 1 p 1} {restore $k 0 $dh replace}  {del $k}          {hset $k n 1} {n 1}
    srestore {sadd $k f r o}       {sadd $k p}       {restore $k 0 $ds replace}  {sadd $k n w}     {srem $k r}  {f n s w}
    sunion   {sadd $k f r o}       {sadd $k p}       {sunionstore $k src:s}      {sadd $k n w}     {srem $k r}  {f n s w}
    zrestore {zadd $k 0 f 0 r 0 o} {zadd $k 1 o 1 p} {restore $k 0 $dz replace}  {zadd $k 1 n 9 w} {zrem $k r}  {n 1 w 9 f 100}
    zunion   {zadd $k 0 f 0 r 0 o} {zadd $k 1 o 1 p} {zunionstore $k 1 src:z}    {zadd $k 1 n 9 w} {zrem $k r}  {n 1 w 9 f 100}
    zincr    {zadd $k 0 f 0 r 0 o} {zadd $k 1 o 1 p} {zunionstore $k 1 src:z}    {zincrby $k 5 f}  {zadd $k 1 n} {n 1 r 100 w 100 f 105}
    stream   {xadd $k 1-1 f 0}     {xadd $k 2-1 p 1} {restore $k 0 $dx replace}  {xadd $k 9-1 n 1} {xadd $k 9-2 n 1} {5-1 9-1 9-2}
    xdel     {xadd $k 1-1 f 0}     {xadd $k 5-1 p 1} {restore $k 0 $dx replace}  {xadd $k 9-1 n 1} {xdel $k 5-1} {9-1}
    pathhash {phmset $k /a FIELDS 1 f 0} {phmset $k /a FIELDS 1 p 1} {restore $k 0 $dp replace} {phmset $k /a FIELDS 1 n 1} {phmset $k /a FIELDS 1 w 9} {}
}

# The value of the key k on node n, with the TTL of the key and of the fields.
proc mma_full_value {n k} {
    set ttls {}
    switch [$n type $k] {
        hash {
            foreach f [lsort [$n hkeys $k]] {
                lappend v $f [$n hget $k $f]
                lappend ttls [$n hpexpiretime $k fields 1 $f]
            }
        }
        set {set v [lsort [$n smembers $k]]}
        zset {set v [$n zrange $k 0 -1 withscores]}
        stream {set v [lmap e [$n xrange $k - +] {lindex $e 0}]}
        default {set v {}}
    }
    return [list $v $ttls [$n pexpiretime $k] [$n debug digest-value $k]]
}

# The GC by age of P passes the writes of P before the write of A comes, so the reset clock of each key is newer than that
# write. The result must be the same as without a GC (gc 0). P restarts before the write comes, and after it, with an RDB
# (no) or an AOF (yes).
if {[mm_net_supported]} {
foreach {gc restart} {0 {} 1 {} 1 no 1 yes} {
mma_mesh 2 [list rreplay-pending-max-entries 100000 repl-backlog-size 10mb multi-master-flow-control no mm-divergence-repair no appendonly [expr {$restart eq {yes} ? {yes} : {no}}]] {
    test "MM away: a late write of the full key applies and keeps the newer elements, forced GC $gc, AOF of the restart {$restart}" {
        lassign $nodes A P
        $A hset src:h f 100 r 100 w 100
        $A hset src:rh f 100 r 100 w 100
        $A hset src:t f 100 w 100
        $A hexpire src:t 9999 fields 2 f w
        $A sadd src:s f r w s
        $A zadd src:z 100 f 100 r 100 w
        $A xadd src:x 5-1 w 100
        $A phmset src:p /a FIELDS 2 f 100 w 100
        foreach {v k} {dh h dt t ds s dz z dx x dp p} {set $v [$A dump src:$k]}
        foreach {name start older full newer newer2 value} $::mma_full_kinds {
            set k full:$name
            $A {*}[subst -nocommands $start]
        }
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        foreach {name start older full newer newer2 value} $::mma_full_kinds {
            set k full:$name
            $P {*}[subst -nocommands $older]
        }
        after 20
        foreach {name start older full newer newer2 value} $::mma_full_kinds {
            set k full:$name
            $A {*}[lmap w $full {subst -nocommands $w}]
        }
        after 20
        foreach {name start older full newer newer2 value} $::mma_full_kinds {
            set k full:$name
            $P {*}[subst -nocommands $newer]
            $P {*}[subst -nocommands $newer2]
        }
        $A set last 1
        if {$gc} {
            $P config set mvcc-tombstone-max-age 2
            after 5000
        }
        if {$restart ne {}} {
            $P config set save "3600 1"
            $P config rewrite
            restart_server 0 true false
            set P [srv 0 client]
            set nodes [list $A $P]
        }
        mm_net_heal $net
        wait_for_condition 300 100 {[$P exists last] && [mma_equal $nodes]} else {
            set bad {}
            foreach {name start older full newer newer2 value} $::mma_full_kinds {
                if {[mma_full_value $A full:$name] ne [mma_full_value $P full:$name]} {lappend bad $name [mma_full_value $A full:$name] [mma_full_value $P full:$name]}
            }
            fail "the nodes differ: $bad"
        }
        set state {}
        foreach {name start older full newer newer2 value} $::mma_full_kinds {
            lappend state [mma_full_value $P full:$name]
            assert_equal [mma_full_value $A full:$name] [lindex $state end]
            assert_equal $value [lindex $state end 0]
        }
        if {$restart ne {}} {
            restart_server 0 true false
            set P [srv 0 client]
            assert_equal $state [lmap {name start older full newer newer2 value} $::mma_full_kinds {mma_full_value $P full:$name}]
        }
    }
}
}
}

if {[mm_net_supported]} {
# The third node leaves the mesh: it removes the peers first. A node keeps the progress of a removed node that still has a link to
# it, and its GC then waits for that node.
proc mma_late_leave {nodes net peers} {
    set C [lindex $nodes 2]
    foreach i $peers {$C replicaof remove {*}[mm_net_addr $net $i]}
    after 500
    foreach i $peers {[lindex $nodes $i] replicaof remove {*}[mm_net_addr $net 2]}
    foreach i $peers {
        wait_for_condition 100 100 {![string match "*id=[status $C mm_origin_id]*" [[lindex $nodes $i] info multimaster]]} else {
            fail "a node still has the progress of the removed node"
        }
    }
}

# C leaves the mesh and writes. The GC of A and B passes the clocks of its writes, because it does not wait for a removed
# node. C comes back to A first, and to B when the GC of A and C removed the late writes from the logs. The late writes count
# one time on each node, with the writes from before the removal, which all nodes had. An APPEND that is older than an APPEND
# that A folded is lost, and the counter tells it.
mma_mesh 3 {mm-divergence-repair no} {
    test "MM away: the partial writes of a removed node apply one time when it comes back, also on a node that it joins later" {
        lassign $nodes A B C
        proc mma_late_state {n} {
            list [$n get cnt] [$n hget h f] [$n zscore z m] [$n get flt] [$n get own] [$n get app] [$n get old] [$n pfcount pf]
        }
        proc mma_late_write {n cnt text} {
            $n incrby cnt $cnt
            $n hincrby h f $cnt
            $n zincrby z $cnt m
            $n incrbyfloat flt $cnt.5
            $n append app $text
            $n pfadd pf $text
        }
        $A set cnt 5
        $A hset h f 5
        $A zadd z 5 m
        $A set flt 5
        $A set app s
        $A set old s
        $A pfadd pf s
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence at the start"}
        mma_late_write $C 1 p
        wait_for_condition 100 100 {[mma_equal $nodes] && [$A get cnt] == 6} else {fail "no convergence before the removal"}
        mma_wait_covered $nodes
        mma_late_leave $nodes $net {0 1}
        $C append old c
        mma_late_write $A 10 a
        $A append old a
        wait_for_condition 100 100 {[mma_equal [list $A $B]]} else {fail "A and B are not equal"}
        mma_late_write $C 100 c
        $C incrby own 7
        set late [clock microseconds]
        after 10
        $A set last 1
        foreach n [list $A $B] {
            wait_for_condition 300 100 {[status $n mm_ops_gc_floor] > $late && [status $n mm_ops_entries] == 0} else {
                fail "the GC did not pass the writes: [$n info multimaster]"
            }
        }
        $A replicaof add {*}[mm_net_addr $net 2]
        $C replicaof add {*}[mm_net_addr $net 0]
        set want {116 116 116 117.5 7 spac sa 4}
        foreach n [list $A $C] {
            wait_for_condition 200 100 {[mma_late_state $n] eq $want} else {fail "after the return to A: [mma_late_state $n]"}
        }
        assert_equal 0 [status $C mm_ops_late_unknown]
        assert_equal 1 [status $C mm_ops_late_lost]
        assert_morethan [status $C mm_ops_late_applied] 5
        foreach n [list $A $C] {
            wait_for_condition 300 100 {[status $n mm_ops_entries] == 0} else {fail "[status $n mm_ops_entries] entries"}
        }
        $B replicaof add {*}[mm_net_addr $net 2]
        $C replicaof add {*}[mm_net_addr $net 1]
        foreach n $nodes {$n config set mm-divergence-repair yes}
        wait_for_condition 300 100 {[mma_late_state $B] eq $want && [mma_equal $nodes]} else {fail "B: [mma_late_state $B]"}
        after 3000
        foreach n $nodes {assert_equal $want [mma_late_state $n]}
    }

    # C leaves again. The GC of C removes its log too, so A and C each have a write that the other never had.
    test "MM away: if both nodes have folded partial writes that the other never had, one of them is lost and the counter tells it" {
        mma_late_leave $nodes $net {0 1}
        $A incrby cnt 1
        $C incrby cnt 2
        set member 0
        after 1100
        $C config set multi-master-ops-keep-memory 0
        $C sadd junk {*}[lmap i [lrepeat 2000 m] {incr member}]
        after 2100
        $C sadd junk last
        $C config set mvcc-tombstone-max-memory 1kb
        $A set last 2
        foreach n $nodes {
            wait_for_condition 300 100 {[status $n mm_ops_entries] == 0} else {fail "[status $n mm_ops_entries] entries"}
        }
        set lost [status $C mm_ops_late_lost]
        $A replicaof add {*}[mm_net_addr $net 2]
        $C replicaof add {*}[mm_net_addr $net 0]
        wait_for_condition 300 100 {[mma_equal [list $A $C]] && [$C get last] eq 2} else {fail "[$A get cnt] [$C get cnt]"}
        assert_equal [expr {$lost + 1}] [status $C mm_ops_late_lost]
        assert {[$A get cnt] in {117 118}}
        $C config set mvcc-tombstone-max-memory 0
        $C config set multi-master-ops-keep-memory 64mb
    }

    # C leaves again and starts with another origin ID. A does not know this origin, and all data of A is in its lists, so A
    # never had the write.
    test "MM away: an old partial write of an origin that the other node does not know applies one time" {
        mma_late_leave $nodes $net 0
        after 1100
        $C config set save "3600 1"
        $C config rewrite
        set old [status $C mm_origin_id]
        set f [open [srv 0 config_file] a]
        puts $f "\nmulti-master-origin-id 0123456789abcdef0123456789abcdef01234567"
        close $f
        restart_server 0 true false
        set C [srv 0 client]
        set nodes [list $A $B $C]
        # B got the frames of C from A, so B still has the old ID as a member: FORGET removes it.
        wait_for_condition 200 100 {![catch {$B multimaster forget $old} err] || [string match *Unknown* $err]} else {fail $err}
        set cnt [$A get cnt]
        set unknown [status $C mm_ops_late_unknown]
        $C incrby cnt 1000
        after 10
        $A set last 3
        set late [clock microseconds]
        after 10
        $A set last 4
        wait_for_condition 300 100 {[status $A mm_ops_gc_floor] > $late} else {fail "the GC did not pass the write"}
        $A replicaof add {*}[mm_net_addr $net 2]
        $C replicaof add {*}[mm_net_addr $net 0]
        wait_for_condition 300 100 {[mma_equal [list $A $C]] && [$C get last] eq 4} else {fail "[$A get cnt] [$C get cnt]"}
        assert_equal [incr cnt 1000] [$C get cnt]
        assert_equal $unknown [status $C mm_ops_late_unknown]
    }
}

# B never gets a write of C that A has. Then C stops, and A and B forget it. The GC floor of B passes the write, and B gets it in
# the merge with A. The write that B had before counts one time, also when C comes back with its log.
mma_mesh 3 {mm-divergence-repair no} {
    test "MM away: a partial write of a forgotten node that only one node has applies on the other node, one time" {
        lassign $nodes A B C
        $A set cnt 10
        $A set str x
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence at the start"}
        $C incrby cnt 5
        $C append str y
        wait_for_condition 100 100 {[mma_equal $nodes] && [$B get cnt] == 15} else {fail "no convergence before the cut"}
        mma_wait_covered $nodes
        $A config set multi-master-no-forward yes
        mm_net_cut $net {1} {2} reject
        wait_for_condition 100 100 {[mm_net_links $net 0 2] > 0 && [mm_net_links $net 2 0] > 0 && [mm_net_links $net 1 2] == 0} else {fail "the links are not as in the test"}
        $C incrby cnt 100
        $C append str z
        set late [clock microseconds]
        wait_for_condition 100 100 {[$A get cnt] == 115 && [$A get str] eq {xyz}} else {fail "A did not get the write"}
        assert_equal {15 xy} [$B mget cnt str]
        set id [status $C mm_origin_id]
        $C config set save "3600 1"
        $C config rewrite
        $C save
        exec kill -9 [srv 0 pid]
        foreach n [list $A $B] {$n replicaof remove {*}[mm_net_addr $net 2]}
        foreach n [list $A $B] {
            wait_for_condition 200 100 {![catch {$n multimaster forget $id} err] || [string match *Unknown* $err]} else {fail $err}
        }
        wait_for_condition 300 100 {[status $B mm_ops_gc_floor] > $late && [status $A mm_ops_entries] == 0} else {fail "the GC did not pass the write"}
        assert_equal {15 xy} [$B mget cnt str]
        $B replicaof remove {*}[mm_net_addr $net 0]
        $B replicaof add {*}[mm_net_addr $net 0]
        wait_for_condition 300 100 {[$B mget cnt str] eq {115 xyz} && [mma_equal [list $A $B]]} else {fail "A has [$A mget cnt str], B has [$B mget cnt str]"}
        mm_net_heal $net
        restart_server 0 true false
        set C [srv 0 client]
        set nodes [list $A $B $C]
        assert_equal {115 xyz} [$C mget cnt str]
        foreach i {0 1} {
            [lindex $nodes $i] replicaof add {*}[mm_net_addr $net 2]
            $C replicaof add {*}[mm_net_addr $net $i]
        }
        wait_for_condition 300 100 {[lsort -unique [lmap n $nodes {status $n mm_mesh_closed}]] eq 1 && [mma_equal $nodes]} else {fail "no convergence after the return"}
        after 2000
        foreach n $nodes {assert_equal {115 xyz} [$n mget cnt str]}
    }
}

# A new node C has writes that A and B do not know, and their GC floor is above these writes. C joins: it adds A and B first and writes
# again, so A and B get a newer write of C before they merge from C. The old writes of C then apply on A and B, one time, also if A
# restarts between the newer write and the merge. C makes the newer writes in one transaction: they must not apply again.
mma_mesh 2 {mm-divergence-repair no} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no}} {
    test "MM away: the writes of a new node from before its join apply, if the other nodes got a newer write of it before the merge" {
        lassign $nodes A B
        set C [srv 0 client]
        $A set cnt 10
        $A set str x
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence at the start"}
        mma_wait_covered $nodes
        $C incrby cnt 5
        $C append str2 y
        set late [clock microseconds]
        after 10
        $A set last 1
        foreach n $nodes {
            wait_for_condition 300 100 {[status $n mm_ops_gc_floor] > $late} else {fail "the GC did not pass the writes"}
        }
        foreach i {0 1} {$C replicaof add {*}[mm_net_addr $net $i]}
        wait_for_condition 100 100 {[status $C active_upstream_runtime_links] == 2} else {fail "C has no links"}
        $C multi
        $C incrby cnt 100
        $C append str2 z
        $C exec
        foreach n $nodes {
            wait_for_condition 100 100 {[$n mget cnt str2] eq {110 z}} else {fail "no newer write of C: [$n mget cnt str2]"}
        }
        $A config set save "3600 1"
        $A config rewrite
        restart_server -2 true false
        set A [srv -2 client]
        assert_equal {110 z} [$A mget cnt str2]
        foreach n [list $A $B] {$n replicaof add [srv 0 host] [srv 0 port]}
        set nodes [list $A $B $C]
        wait_for_condition 300 100 {[mma_equal $nodes] && [$C get last] == 1 && [$A get cnt] == 115} else {
            fail "no convergence: [lmap n $nodes {$n mget cnt str2}]"
        }
        after 2000
        foreach n $nodes {assert_equal {115 yz} [$n mget cnt str2]}
    }
}
}

# A new node C has a write that A, B and E do not know, and their GC floor is above it. They forget D, which wrote after C. C adds
# them, so they know C, but they have no write of it. B stops and starts again, and the node that does not have B as its
# primary merges from B in a merge session. This merge brings no write of C: when the node then merges from C, the old write applies,
# one time.
# The password of C stops the merges from it until then.
mma_mesh 4 {mm-divergence-repair no} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no}} {
    test "MM away: the write of a new node from before its join applies, if the other nodes merged from each other after the join" {
        lassign $nodes A B E D
        set C [srv 0 client]
        $A set cnt 10
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence at the start"}
        mma_wait_covered $nodes
        $C incrby cnt 5
        set late [clock microseconds]
        after 10
        $D incrby cnt 100
        $D set last 1
        foreach n $nodes {
            wait_for_condition 300 100 {[status $n mm_ops_gc_floor] > $late} else {fail "the GC did not pass the write"}
        }
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence before D stops"}
        set gone [status $D mm_origin_id]
        exec kill -9 [srv -1 pid]
        set nodes [list $A $B $E]
        foreach n $nodes {$n replicaof remove {*}[mm_net_addr $net 3]}
        foreach n $nodes {
            wait_for_condition 100 100 {![catch {$n multimaster forget $gone}]} else {fail "D is not forgotten"}
        }
        $C config set requirepass secret
        foreach i {0 1 2} {$C replicaof add {*}[mm_net_addr $net $i]}
        wait_for_condition 100 100 {[status $C active_upstream_runtime_links] == 3} else {fail "C has no links"}
        set id [status $C mm_origin_id]
        foreach n $nodes {
            wait_for_condition 100 100 {[string match "*$id*" [$n info multimaster]]} else {fail "a node does not know C"}
        }
        set done "MM merge from peer .* completed: its lost frames are repaired"
        unset -nocomplain merges
        foreach level {-4 -2} {set merges($level) [count_message_lines [srv $level stdout] $done]}
        $B config set save "3600 1"
        $B config rewrite
        $B save
        exec kill -9 [srv -3 pid]
        restart_server -3 true false
        set B [srv -3 client]
        set nodes [list $A $B $E]
        set x 0
        wait_for_condition 300 100 {
            [foreach level {-4 -2} {if {[count_message_lines [srv $level stdout] $done] > $merges($level)} {set x $level}}; set x] != 0
        } else {
            fail "no node merged from B in a session"
        }
        set X [srv $x client]
        foreach n [list $A $B $E] {assert_equal 110 [$n get cnt]}
        $C config set requirepass {}
        $X replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 300 100 {[$X get cnt] == 115} else {fail "the node does not have the write of C: [$X get cnt]"}
        foreach n $nodes {$n replicaof add [srv 0 host] [srv 0 port]}
        lappend nodes $C
        wait_for_condition 300 100 {[mma_equal $nodes] && [$C get last] == 1} else {fail "no convergence: [lmap n $nodes {$n get cnt}]"}
        after 2000
        foreach n $nodes {assert_equal 115 [$n get cnt]}
    }
}
}

# C has A as its upstream and A does not have C, so A gets the writes of C only as frames. They are in the AOF of A after its base. A
# stops and starts again: the mark of the clean shutdown at the end of the AOF has the lists of A with these writes. When A then merges from
# C, they must not apply again, and the write of C from before its join applies.
mma_mesh 2 {mm-divergence-repair no appendonly yes} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no}} {
    test "MM away: the writes of a node in the AOF after its base do not apply again in a merge after a clean restart" {
        lassign $nodes A B
        set C [srv 0 client]
        $A set cnt 10
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence at the start"}
        mma_wait_covered $nodes
        waitForBgrewriteaof $A
        $C incrby cnt 5
        set late [clock microseconds]
        after 10
        $A set last 1
        wait_for_condition 300 100 {[status $A mm_ops_gc_floor] > $late} else {fail "the GC did not pass the first write"}
        $C replicaof add {*}[mm_net_addr $net 0]
        wait_for_condition 100 100 {[status $C active_upstream_runtime_links] == 1} else {fail "C has no link"}
        $C multi
        $C incrby cnt 100
        $C incrby cnt 200
        $C append str z
        $C exec
        wait_for_condition 100 100 {[$A mget cnt str] eq {310 z}} else {fail "A did not get the writes: [$A mget cnt str]"}
        restart_server -2 true false
        set A [srv -2 client]
        assert_equal {310 z} [$A mget cnt str]
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 300 100 {[mma_equal [list $A $C]] && [$C get last] == 1} else {fail "A has [$A mget cnt str], C has [$C mget cnt str]"}
        after 2000
        foreach n [list $A $C] {assert_equal {315 z} [$n mget cnt str]}
        assert_morethan [count_message_lines [srv -2 stdout] "the AOF ends with the mark of a clean shutdown"] 0
    }
}
}

# D starts from a copy of the RDB of X with its own origin ID: its data has a write of X that no list of D shows. E gets the data of D in
# a merge. D and E forget X, so that their GC floor passes the writes of X. The write from before the copy must not apply again, and the write from
# after the copy must apply.
set overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no}
start_server [list tags {"repl external:skip"} overrides $overrides] {
start_server [list overrides [concat $overrides {multi-master-origin-id abcdefabcdefabcdefabcdefabcdefabcdefabcd}]] {
start_server [list overrides $overrides] {
    test "MM away: a write that came with a copy of the RDB of its node does not apply again, also on a node that merged the copy" {
        set X [srv -2 client]
        set E [srv 0 client]
        $X set cnt 10
        $X set str x
        $X incrby cnt 5
        $X append str y
        $X save
        file copy -force [file join [lindex [$X config get dir] 1] dump.rdb] [file join [lindex [[srv -1 client] config get dir] 1] dump.rdb]
        restart_server -1 true false 1 nosave
        set D [srv -1 client]
        assert_equal {15 xy} [$D mget cnt str]
        $E set own 1
        $E replicaof add [srv -1 host] [srv -1 port]
        $D replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[$E mget cnt str] eq {15 xy} && [$D get own] == 1 && [mma_equal [list $D $E]]} else {fail "D and E are not equal"}
        set id [status $X mm_origin_id]
        foreach n [list $D $E] {
            wait_for_condition 200 100 {![catch {$n multimaster forget $id} err] || [string match *Unknown* $err]} else {fail $err}
        }
        $X incrby cnt 100
        set late [clock microseconds]
        after 10
        $D set last 1
        foreach n [list $D $E] {
            wait_for_condition 300 100 {[status $n mm_ops_gc_floor] > $late} else {fail "the GC did not pass the writes"}
        }
        $X replicaof add [srv 0 host] [srv 0 port]
        $E replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 300 100 {[$X get last] == 1 && [mma_equal [list $X $D $E]]} else {fail "X has [$X mget cnt str], D has [$D mget cnt str], E has [$E mget cnt str]"}
        assert_equal {115 xy} [$X mget cnt str]
        $X replicaof add [srv -1 host] [srv -1 port]
        $D replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 300 100 {[lsort -unique [lmap n [list $X $D $E] {status $n mm_mesh_closed}]] eq 1} else {fail "the mesh did not close"}
        after 2000
        foreach n [list $X $D $E] {assert_equal {115 xy} [$n mget cnt str]}
    }
}
}
}

# C leaves the mesh and makes a partial write of an element, then A deletes the key and writes it again. The GC of A passes the
# clock of the write. A never had the write, so C keeps the element (replicationMMAwayOpKept()): its old write
# applies on the value and mm_ops_late_applied counts it, although the delete is newer. B
# merges with C first, and A gets the write from B: the filter of the RDB of B must count the write of C that came with the merge.
# Without the key in this RDB, A had the data cover of B but not the write, and its delete then won in its merge with C. All
# nodes decide the same without a repair.
mma_mesh 3 {mm-divergence-repair no} {
    test "MM away: the partial write of a removed node applies on an element that stays after a newer delete of the key" {
        lassign $nodes A B C
        $A hset kept:hash f 1 g 1
        $A zadd kept:zset 1 f 1 g
        wait_for_condition 100 100 {[mma_equal $nodes]} else {fail "no convergence at the start"}
        mma_wait_covered $nodes
        mma_late_leave $nodes $net {0 1}
        $C hincrby kept:hash f 5
        $C zincrby kept:zset 5 f
        set late [clock microseconds]
        after 10
        $A del kept:hash kept:zset
        $A hset kept:hash a1 v
        $A zadd kept:zset 7 a1
        foreach n [list $A $B] {$n config set mvcc-tombstone-max-age 2}
        foreach n [list $A $B] {
            wait_for_condition 300 100 {[status $n mm_ops_gc_floor] > $late && [status $n mvcc_tombstones] == 0 && [status $n mvcc_element_clocks] == 0} else {
                fail "the GC did not pass the delete: [$n info multimaster]"
            }
        }
        foreach n $nodes {assert_equal 0 [status $n mm_ops_late_applied]}
        $B replicaof add {*}[mm_net_addr $net 2]
        $C replicaof add {*}[mm_net_addr $net 1]
        wait_for_condition 300 100 {[$C hget kept:hash a1] eq {v} && [$C hexists kept:hash g] == 0 && [$C zscore kept:zset g] eq {}} else {
            fail "C did not merge: [$C hgetall kept:hash]"
        }
        assert_equal {6 {f 6 a1 7}} [list [$C hget kept:hash f] [$C zrange kept:zset 0 -1 withscores]]
        assert_equal 2 [status $C mm_ops_late_applied]
        wait_for_condition 300 100 {[mma_equal $nodes]} else {fail "A did not get the write from B: [lmap n $nodes {$n hgetall kept:hash}]"}
        $A replicaof add {*}[mm_net_addr $net 2]
        $C replicaof add {*}[mm_net_addr $net 0]
        wait_for_condition 300 100 {[lsort -unique [lmap n $nodes {status $n mm_mesh_closed}]] eq 1} else {fail "the mesh did not close"}
        after 2000
        assert_equal 1 [mma_equal $nodes]
        foreach n $nodes {
            assert_equal {6 v} [$n hmget kept:hash f a1]
            assert_equal {f 6 a1 7} [$n zrange kept:zset 0 -1 withscores]
            assert_equal {0 0 0} [list [status $n mm_ops_late_lost] [status $n mm_ops_late_unknown] [status $n mm_divergence_repairs]]
            $n debug mm-tombstone-check
        }
    }
}
}

# The delete of A is lost. A writes the element again, and P gets the write. The GC removes the write from the log of P and not yet from
# the log of A, and A merges first: the write is older than the floor of P, so A must take it with the value of P.
mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    lassign $nodes A P
    test "MM away: a node does not lose its partial write of a removed element that is only in the value of the peer" {
        $A hset h f 1 keep 1
        $A zadd z 1 f 1 keep
        wait_for_condition 100 100 {[mma_equal $nodes] && [$P exists z]} else {fail "the keys did not reach P"}
        mma_wait_settled $nodes
        wait_for_condition 200 100 {[status $A mm_ops_entries] == 0 && [status $P mm_ops_entries] == 0} else {fail "the logs have entries"}
        mm_net_cut $net {1} {0} reject
        wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
        $A hdel h f
        $A zrem z f
        $A config set mvcc-tombstone-max-age 2
        for {set i 0} {$i < 20} {incr i} {
            $A set pad:$i [string repeat v 3000]
            $P set padp:$i [string repeat v 3000]
        }
        wait_for_condition 200 100 {[status $A mvcc_element_clocks] == 0 && [status $A mvcc_tombstones] == 0} else {fail "A has tombstones"}
        $A config set mvcc-tombstone-max-age 86400
        $A debug mm-gc-pause 1
        $A hincrby h f 5
        $A zincrby z 5 f
        $P config set rdb-key-save-delay 200000
        mm_net_control [lindex $net 1] "heal [dict get [lindex $net 0] src]"
        wait_for_condition 400 20 {[status $P rdb_bgsave_in_progress] == 1} else {fail "P does not save its RDB for A"}
        mm_net_heal $net
        wait_for_condition 100 50 {[$P exists pad:19] && [$P hget h f] == 6} else {fail "P did not merge"}
        $P config set rdb-key-save-delay 0
        wait_for_condition 400 100 {[$A exists padp:19] && [status $P mm_ops_entries] == 0} else {fail "A did not merge, or P has log entries"}
        assert_equal 2 [status $A mm_ops_entries]
        $P debug mm-repair-pause 1
        $P config set mm-divergence-repair yes
        wait_for_condition 300 100 {[$A hget h f] != 5} else {fail "A did not merge from P"}
        assert_equal {6 6} [list [$A hget h f] [$A zscore z f]]
        $P debug mm-repair-pause 0
        $A debug mm-gc-pause 0
        wait_for_condition 300 100 {[mma_equal $nodes]} else {fail "no convergence: [lmap n $nodes {list [$n hgetall h] [$n zrange z 0 -1 withscores]}]"}
        foreach n $nodes {assert_equal {6 1 6 1} [list [$n hget h f] [$n hget h keep] [$n zscore z f] [$n zscore z keep]]}
    }
}

# A deleted an element (or a key) while P was away, and its tombstone is gone. A partial write of it keeps the old value on P, and A
# has only the write: P asks A to merge from it, one time. The repair after a divergence is off: it would hide the difference.
foreach when {before after} {
    mma_mesh 2 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
        lassign $nodes A P
        test "MM away: a partial write of a removed element gives the same value on both nodes if it comes $when the merge" {
            $A hset h f 1 keep 1
            $A zadd z 1 f 1 keep
            $A set c 1
            $A hset only f 1
            wait_for_condition 100 100 {[mma_equal $nodes] && [$P exists only]} else {fail "the keys did not reach P"}
            mma_wait_settled $nodes
            wait_for_condition 200 100 {[status $A mm_ops_entries] == 0 && [status $P mm_ops_entries] == 0} else {fail "the logs have entries"}
            mm_net_cut $net {1} {0} reject
            wait_for_condition 100 100 {[status $P master_link_status] eq {down}} else {fail "the link is up"}
            $A hdel h f
            $A zrem z f
            $A del c only
            $A config set mvcc-tombstone-max-age 2
            for {set i 0} {$i < 20} {incr i} {
                $A set pad:$i [string repeat v 3000]
                $P set padp:$i [string repeat v 3000]
            }
            wait_for_condition 200 100 {[status $A mvcc_element_clocks] == 0 && [status $A mvcc_tombstones] == 0} else {fail "A has tombstones"}
            if {$when eq {after}} {
                mm_net_control [lindex $net 1] "heal [dict get [lindex $net 0] src]"
                wait_for_condition 400 100 {[$A exists padp:19] && [status $A mm_merge_in_progress] == 0} else {fail "A did not merge"}
                assert_equal {0 0 1} [list [$A exists c] [$A hexists h f] [$P exists c]]
                $P config set rdb-key-save-delay 400000
                mm_net_heal $net
                wait_for_condition 400 50 {[status $P mm_away_keys_pending] == 4} else {fail "P has [status $P mm_away_keys_pending] keys to remove"}
            }
            $A hincrby h f 5
            $A zincrby z 5 f
            $A incrby c 5
            $A hincrby only f 5
            if {$when eq {before}} {
                $P config set rdb-key-save-delay 200000
                mm_net_control [lindex $net 1] "heal [dict get [lindex $net 0] src]"
                wait_for_condition 400 20 {[status $P rdb_bgsave_in_progress] == 1} else {fail "P does not save its RDB for A"}
                mm_net_heal $net
                wait_for_condition 100 50 {[$P exists pad:19] && [$P get c] == 6} else {fail "P did not merge"}
                assert_equal 1 [status $P rdb_bgsave_in_progress]
                $P config set rdb-key-save-delay 0
            } else {
                wait_for_condition 100 50 {[$P get c] == 6} else {fail "the write did not reach P"}
                assert_equal 4 [status $P mm_away_keys_pending]
                $P config set rdb-key-save-delay 0
            }
            wait_for_condition 400 100 {
                [$A exists padp:19] && [$P exists pad:19] && [status $P mm_away_keys_pending] == 0 && [mma_equal $nodes]
            } else {
                fail "the nodes differ: [lmap n $nodes {list [$n hget h f] [$n zscore z f] [$n get c] [$n hget only f]}]"
            }
            foreach n $nodes {assert_equal {6 6 6 6} [list [$n hget h f] [$n zscore z f] [$n get c] [$n hget only f]]}
            after 3000
            set pushes [lmap n $nodes {status $n mm_merge_push_requests}]
            assert {[lindex $pushes 0] + [lindex $pushes 1] <= 4}
            after 5000
            assert_equal $pushes [lmap n $nodes {status $n mm_merge_push_requests}]
        }

    }
}

# A saves, deletes the keys and crashes; only C has the deletes, and their tombstones are gone. A starts from the save and
# repairs with B alone. It must not tell B that it has all its own writes (mmAwayOwnLost()): A merges from C when the link comes
# back, also if it learned the new process of A from B before, and A removes the keys. B merged from A before that: A makes it
# drop the data cover of A and merge again (mmAwayOwnRemoved()). C is removed for longer than the age limit, so A tells a
# complete data cover before C learns it from B. Without this B keeps the keys for good, and the divergence
# repair brings them back on all nodes.
# A and C send no heartbeat from before the save of A to the cut, because each one raises the clock of B. So the save has the last
# clock of B, and the merge of A from B gives no mark (mm_away_missed): A finds the deletes of C only because it does not count its
# own writes as complete.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no} {
    test "MM away: a node that lost its own deletes does not bring the keys back after a repair with a part of the nodes" {
        lassign $nodes A B C
        for {set i 0} {$i < 20} {incr i} {$A set old:$i v}
        mma_wait_settled $nodes
        foreach n [list $A $C] {$n debug mm-heartbeat-off 1}
        after 1500
        $A save
        foreach {i j} {0 1 1 2} {mma_mark_link $net $i $j cut}
        after 10
        $A del {*}[$A keys old:*]
        wait_for_condition 100 100 {[mma_count $C old:*] == 0} else {fail "C did not get the deletes"}
        mma_mark_link $net 0 2 cut
        after 10
        $A replicaof remove {*}[mm_net_addr $net 2]
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[status $C mvcc_tombstones] == 0} else {fail "[status $C mvcc_tombstones] tombstones"}
        after 1000
        $C debug mm-heartbeat-off 0
        $A config rewrite
        exec kill -9 [srv -2 pid]
        restart_server -2 true false
        set A [srv -2 client]
        assert_equal 20 [mma_count $A old:*]
        catch {$A replicaof remove {*}[mm_net_addr $net 2]}
        mma_mark_link $net 0 1 heal
        wait_for_condition 300 100 {[status $A mm_restart_repair] == 0} else {fail "no repair with B: [$A info multimaster]"}
        after 4000
        foreach n [list $B $C] {$n debug mm-repair-pause 1}
        mma_mark_link $net 1 2 heal
        after 4000
        mma_mark_link $net 1 2 cut
        foreach n [list $B $C] {$n debug mm-repair-pause 0}
        set nodes [list $A $B $C]
        assert_equal {20 20 0} [lmap n $nodes {mma_count $n old:*}]
        $A replicaof add {*}[mm_net_addr $net 2]
        mma_mark_link $net 0 2 heal
        wait_for_condition 300 100 {[status $A mm_mesh_closed] == 1 || [status $C mm_mesh_closed] == 1 || [mma_count $A old:*] == [mma_count $C old:*]} else {fail "A did not merge from C"}
        mm_net_heal $net
        wait_for_condition 900 100 {
            [lsort -unique [lmap n $nodes {status $n mm_mesh_closed}]] eq 1 && [mma_equal $nodes] && [status $B mm_away_keys_pending] == 0
        } else {
            fail "no convergence: [lmap n $nodes {lsort [$n keys *]}]"
        }
        assert_equal {0 0 0} [lmap n $nodes {mma_count $n old:*}]
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}

# A lost own writes in a crash, and C is away, so A can lack own writes in the range from its last save to its start. A has each later
# own write, so its own deletes after the start are proved as before: B, which was cut off until the GC removed the tombstones,
# does not bring them back. In the first round A merges before B, in the second round B merges before A. The keys hash and zset have a
# partial write, the keys plain and zplain have none: no write in the lost range can be in their elements. In the second
# round A starts again cleanly between the writes and the deletes: the writes are not in the range also then, and a damaged line
# in mm-node.local does not stop the start, as the save has the range too.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no} {
    test "MM away: a node that lost own writes in a crash still proves its later deletes" {
        lassign $nodes A B C
        for {set i 0} {$i < 20} {incr i} {$A set old:$i v}
        mma_wait_settled $nodes
        $A save
        foreach {i j} {0 1 1 2} {mma_mark_link $net $i $j cut}
        after 1200
        $A set range:c v
        wait_for_condition 100 100 {[$C exists range:c]} else {fail "C did not get the write"}
        mma_mark_link $net 0 2 cut
        $A replicaof remove {*}[mm_net_addr $net 2]
        $A config rewrite
        exec kill -9 [srv -2 pid]
        restart_server -2 true false
        set A [srv -2 client]
        assert_equal 0 [$A exists range:c]
        mma_mark_link $net 0 1 heal
        wait_for_condition 300 100 {[status $A mm_restart_repair] == 0} else {fail "no repair with B: [$A info multimaster]"}
        foreach r {0 1} {
            after 1200
            for {set i 0} {$i < 20} {incr i} {$A set own:$r:$i v}
            $A incrby own:$r:count 5
            $A hset plain:$r gone 1 stays 1
            $A zadd zplain:$r 1 gone 1 stays
            $A hset hash:$r gone 1 stays 1
            $A hincrby hash:$r gone 4
            $A zadd zset:$r 1 gone 1 stays
            $A zincrby zset:$r 4 gone
            wait_for_condition 300 100 {[mma_equal [list $A $B]] && [mma_count $B own:$r:*] == 21 && [$B exists zset:$r]} else {fail "B did not get the keys of round $r"}
            if {$r} {
                $A config rewrite
                set file [lindex [$A config get dir] 1]/mm-node.local
                catch {$A shutdown save}
                wait_for_condition 100 100 {![process_is_alive [srv -2 pid]]} else {fail "A did not stop"}
                set fd [open $file r]
                set text [read $fd]
                close $fd
                assert_equal 1 [regsub {\nownlost .*} $text "\nownlost 5\n1\n" text]
                set fd [open $file w]
                puts -nonewline $fd $text
                close $fd
                restart_server -2 true false
                set A [srv -2 client]
                wait_for_condition 300 100 {[status $A master_link_status] eq {up}} else {fail "A has no link after the restart"}
            }
            after 1200
            mma_mark_link $net 0 1 cut
            $A del {*}[$A keys own:$r:*]
            foreach k {hash plain} {$A hdel $k:$r gone}
            foreach k {zset zplain} {$A zrem $k:$r gone}
            mma_mark_pad [list $A $B]
            $B set last:$r v
            foreach n [list $A $B] {$n config set mvcc-tombstone-max-age 2}
            wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0} else {fail "[status $A mvcc_tombstones] tombstones"}
            after 2500
            set first [lindex {-2 -1} $r]
            set before [count_log_message $first "MM merge: .*change"]
            mm_net_control [lindex $net [expr {!$r}]] "heal [dict get [lindex $net $r] src]"
            wait_for_condition 300 100 {[count_log_message $first "MM merge: .*change"] > $before} else {fail "no first merge in round $r"}
            after 1000
            mma_mark_link $net 0 1 heal
            wait_for_condition 600 100 {[mma_equal [list $A $B]] && [$A exists last:$r]} else {
                fail "no convergence in round $r: [lsort [$A keys *:$r*]] / [lsort [$B keys *:$r*]]"
            }
            after 3000
            foreach n [list $A $B] {
                assert_equal {0 {stays 1} {stays 1} {stays 1} {stays 1}} [list [mma_count $n own:$r:*] {*}[lmap k {hash plain} {$n hgetall $k:$r}] {*}[lmap k {zset zplain} {$n zrange $k:$r 0 -1 withscores}]]
            }
            foreach n [list $A $B] {$n config set mvcc-tombstone-max-age 86400}
        }
        foreach n [list $A $B] {$n debug mm-tombstone-check}
    }
}

# No node crashed, and C is away. A deletes elements while B is cut off until the GC removed the tombstones, and A merges before B
# (round 0) or B before A (round 1). C is away, so the logs of B still have the partial writes of the elements: these are not newer
# writes, as A had them, and the element clocks of A in the merge are not writes of B. So the elements go. A partial write
# that B got while it was cut off stays, without the value that A deleted.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    test "MM away: an element with partial writes that a node deleted while two nodes were away does not come back" {
        lassign $nodes A B C
        $A set first v
        mma_wait_settled $nodes
        foreach i {0 1} {mma_mark_link $net $i 2 cut}
        $A replicaof remove {*}[mm_net_addr $net 2]
        foreach r {0 1} {
            after 1200
            $A incrby full:$r 5
            foreach k {gone kept} {
                $A hset hash:$k:$r e 1 stays 1
                $A hincrby hash:$k:$r e 4
                $A zadd zset:$k:$r 1 e 1 stays
                $A zincrby zset:$k:$r 4 e
            }
            wait_for_condition 300 100 {[mma_equal [list $A $B]] && [$B exists zset:kept:$r]} else {fail "B did not get the keys of round $r"}
            after 1200
            mma_mark_link $net 0 1 cut
            $A del full:$r
            foreach k {gone kept} {
                $A hdel hash:$k:$r e
                $A zrem zset:$k:$r e
            }
            mma_mark_pad [list $A $B]
            $B hincrby hash:kept:$r e 1
            $B zincrby zset:kept:$r 1 e
            $B set last:$r v
            foreach n [list $A $B] {$n config set mvcc-tombstone-max-age 2}
            wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0} else {fail "[status $A mvcc_tombstones] tombstones"}
            after 2500
            set first [lindex {-2 -1} $r]
            set before [count_log_message $first "MM merge: .*change"]
            mm_net_control [lindex $net [expr {!$r}]] "heal [dict get [lindex $net $r] src]"
            wait_for_condition 300 100 {[count_log_message $first "MM merge: .*change"] > $before} else {fail "no first merge in round $r"}
            after 1000
            mma_mark_link $net 0 1 heal
            set want {0 {stays 1} {stays 1} {e 1 stays 1} {e 1 stays 1}}
            for {set i 0} {$i < 300} {incr i} {
                set got [lmap n [list $A $B] {
                    list [$n exists full:$r] {*}[concat {*}[lmap k {gone kept} {list [lsort -stride 2 [$n hgetall hash:$k:$r]] [$n zrange zset:$k:$r 0 -1 withscores]}]]
                }]
                if {$got eq [list $want $want] && [mma_equal [list $A $B]] && [$A exists last:$r]} break
                after 100
            }
            assert_equal [list $want $want] $got
            assert {[mma_equal [list $A $B]]}
            foreach n [list $A $B] {$n config set mvcc-tombstone-max-age 86400}
        }
        foreach n [list $A $B] {$n debug mm-tombstone-check}
    }
}

# The same loss of A, but C is away for longer than the age limit and merges from B before A merged from C. A repaired with B and
# starts again cleanly in that time. Until it merged from C, A must not tell that it has all its own writes: else C finds no node
# that lacks the deletes, takes the keys back from B, and brings them to all nodes. When A removes the keys, C must keep its
# data cover of A: an RDB that A made just before the removal still has the keys. A and C send no heartbeat from before the save
# of A to the cut, because each one raises the clock of B. So the save has the last clock of B, and the merge of A from B gives no
# mark (mm_away_missed): A finds the deletes of C only because it does not count its own writes as complete. No write of the time
# apart may be lost, also not a new value of a deleted key.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no} {
    test "MM away: the keys that a node deleted before a crash stay deleted when another node comes back after the age limit" {
        lassign $nodes A B C
        for {set i 0} {$i < 20} {incr i} {$A set old:$i v}
        mma_wait_settled $nodes
        foreach n [list $A $C] {$n debug mm-heartbeat-off 1}
        after 1500
        $A save
        foreach {i j} {0 1 1 2} {mma_mark_link $net $i $j cut}
        after 10
        $A del {*}[$A keys old:*]
        wait_for_condition 100 100 {[mma_count $C old:*] == 0} else {fail "C did not get the deletes"}
        mma_mark_link $net 0 2 cut
        after 10
        $A replicaof remove {*}[mm_net_addr $net 2]
        foreach n $nodes {$n config set mvcc-tombstone-max-age 2 mm-divergence-repair yes}
        wait_for_condition 100 100 {[status $C mvcc_tombstones] == 0} else {fail "[status $C mvcc_tombstones] tombstones"}
        after 1000
        $C debug mm-heartbeat-off 0
        $A config rewrite
        exec kill -9 [srv -2 pid]
        restart_server -2 true false
        set A [srv -2 client]
        assert_equal 20 [mma_count $A old:*]
        mma_mark_link $net 0 1 heal
        wait_for_condition 300 100 {[status $A mm_restart_repair] == 0} else {fail "no repair with B: [$A info multimaster]"}
        $A set old:0 again
        after 4000
        restart_server -2 true false 1 save
        set A [srv -2 client]
        set nodes [list $A $B $C]
        foreach n $nodes name {a b c} {$n set new:$name v}
        wait_for_condition 300 100 {[mma_count $A new:*] == 2 && [mma_count $B new:*] == 2} else {fail "no link of A and B after the restart"}
        after 3000
        assert_equal {20 20 0} [lmap n $nodes {mma_count $n old:*}]
        set before [count_log_message 0 "MM merge: .*change"]
        mma_mark_link $net 1 2 heal
        wait_for_condition 300 100 {[count_log_message 0 "MM merge: .*change"] > $before || [mma_count $B old:*] == 1} else {fail "no merge of B and C"}
        $A replicaof add {*}[mm_net_addr $net 2]
        mm_net_heal $net
        wait_for_condition 600 100 {
            [lsort -unique [lmap n $nodes {status $n mm_mesh_closed}]] eq 1 && [mma_equal $nodes] && [mma_count $B new:*] == 3
        } else {
            fail "no convergence: [lmap n $nodes {lsort [$n keys *]}]"
        }
        after 3000
        foreach n $nodes {assert_equal {new:a new:b new:c old:0 again} [list {*}[lsort [$n keys *]] [$n get old:0]]}
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}

# For a mesh of 3: A writes the key lost, which only C gets, and loses it in a crash. Then A repairs with B and starts again cleanly.
# C has no link, and A does not have it as upstream. Return the clients.
proc mma_lost_write {nodes net} {
    lassign $nodes A B C
    for {set i 0} {$i < 20} {incr i} {$A set old:$i v}
    mma_wait_settled $nodes
    $A save
    foreach {i j} {0 1 1 2} {mma_mark_link $net $i $j cut}
    after 1200
    $A set lost v
    wait_for_condition 100 100 {[$C exists lost]} else {fail "C did not get the write"}
    mma_mark_link $net 0 2 cut
    $A replicaof remove {*}[mm_net_addr $net 2]
    $A config rewrite
    exec kill -9 [srv -2 pid]
    restart_server -2 true false
    set A [srv -2 client]
    assert_equal {20 0} [list [mma_count $A old:*] [$A exists lost]]
    mma_mark_link $net 0 1 heal
    wait_for_condition 300 100 {[status $A mm_restart_repair] == 0} else {fail "no repair with B: [$A info multimaster]"}
    after 1200
    $A set later v
    after 1500
    $A config rewrite
    restart_server -2 true false 1 save
    set A [srv -2 client]
    wait_for_condition 300 100 {[status $A master_link_status] eq {up}} else {fail "A has no link after the restart"}
    after 1500
    return [list $A $B $C]
}

# A wrote a key that only C has, lost it in a crash, and repaired with B. Then A starts again cleanly, so its data is from its last
# save: also then C must offer its data, as A can lack own writes of an earlier process. Without the repair of a divergence
# nothing else brings the key back.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    test "MM away: a write that a node lost in a crash comes back also after a clean restart of the node" {
        lassign [mma_lost_write $nodes $net] A B C
        $A replicaof add {*}[mm_net_addr $net 2]
        mm_net_heal $net
        set nodes [list $A $B $C]
        wait_for_condition 600 100 {
            [lsort -unique [lmap n $nodes {status $n mm_mesh_closed}]] eq 1 && [mma_equal $nodes] && [$A exists lost]
        } else {
            fail "the lost write on A, B and C: [lmap n $nodes {$n exists lost}]"
        }
        foreach n $nodes {$n debug mm-tombstone-check}
    }
}

# As before, but C reaches only B. A merged from B before B got the lost write, so A tells B a data cover with all its own writes, and
# the range that it can lack. The RDB of B for A must have the write.
mma_mesh 3 {rreplay-pending-max-entries 10 multi-master-flow-control no mm-divergence-repair no} {
    test "MM away: a write that a node lost in a crash comes back from a peer that got it after the repair of the node" {
        lassign [mma_lost_write $nodes $net] A B C
        mma_mark_pad [list $B $C]
        mma_mark_link $net 1 2 heal
        wait_for_condition 300 100 {[$B exists lost]} else {fail "B did not get the write from C"}
        wait_for_condition 300 100 {[$A exists lost] && [mma_equal [list $A $B]]} else {fail "A did not get its lost write from B"}
        foreach n [list $A $B $C] {$n debug mm-tombstone-check}
    }
}

# Ask the node at level for a full sync with merge, as a replica with the data covers cover and the process tags tags does, and
# return the socket.
proc mma_raw_sync {level cover tags} {
    set s [socket [srv $level host] [srv $level port]]
    fconfigure $s -translation binary -buffering none
    puts -nonewline $s "REPLCONF capa eof capa psync2\r\n"
    assert_equal {+OK} [string trim [gets $s]]
    puts -nonewline $s "PSYNC ? -1 MM-COVER $cover MM-DATA-TAGS $tags\r\n"
    return $s
}

# Return the RDB that the node sends to a socket of mma_raw_sync.
proc mma_raw_rdb {s} {
    fconfigure $s -blocking 0
    set data {}
    wait_for_condition 200 50 {
        [append data [read $s]] ne {} && [regexp {\$EOF:([0-9a-f]{40})\r\n(.*)$} $data -> mark rdb] && [string first $mark $rdb] >= 0
    } else {
        fail "no RDB: [string range $data 0 200]"
    }
    close $s
    return $rdb
}

# Two replicas share one RDB of B, and only one of them can lack own writes of A in a range (the entry b of its process tags). The
# RDB has the write in the range and leaves out the other ones, if this replica asks first and also if it asks last. C stops before the
# writes, so that the GC of B keeps their clocks: without them the RDB has all keys.
mma_mesh 3 {mm-divergence-repair no rdbcompression no} {
    test "MM away: an RDB for two replicas has the writes that only one of them can lack" {
        lassign $nodes A B C
        mma_wait_covered $nodes
        pause_process [s [lindex $levels 2] process_id]
        foreach {key name} {old base lost floor new end} {
            $A set range:$key value-$key
            set now [clock microseconds]
            wait_for_condition 100 100 {[$B exists range:$key] && [mma_count_covered $B $now] >= 1} else {fail "B does not have range:$key"}
            set $name [status $A mm_frame_clock]
        }
        assert {$base < $floor && $floor < $end}
        $B save
        set fd [open [file join [lindex [$B config get dir] 1] [lindex [$B config get dbfilename] 1]] rb]
        set rdb [read $fd]
        close $fd
        assert {[regexp {\|((?:,?[0-9a-f]{40}:[0-9]+)+),\+T,((?:,?[0-9a-f]{40}:[0-9]+:[0-9]+:[0-9]+)+)} $rdb -> cover tags]}
        $B config set repl-diskless-sync-delay 2
        foreach order {{1 0} {0 1}} {
            set rdbs [status $B mm_merge_filter_rdbs]
            set shared [status $B mm_merge_filter_shared]
            set socks {}
            foreach range $order {
                set entry [expr {$range ? ",[status $A mm_origin_id]:b$base:$floor" : {}}]
                lappend socks [mma_raw_sync [lindex $levels 1] $cover $tags$entry]
                wait_for_condition 100 10 {[regexp -all {state=wait_bgsave} [$B info replication]] == [llength $socks]} else {
                    fail "the sync does not wait: [$B info replication]"
                }
            }
            foreach s $socks {
                set rdb [mma_raw_rdb $s]
                assert_equal {0 1 0} [lmap key {old lost new} {expr {[string first value-$key $rdb] >= 0}}]
            }
            assert_equal {1 1} [list [expr {[status $B mm_merge_filter_rdbs] - $rdbs}] [expr {[status $B mm_merge_filter_shared] - $shared}]]
        }
    }
}
