# mm-dead-node-timeout in cluster mode: a primary of a peer cluster that has no replica to take over, and that a majority
# of the primaries of its own cluster reports as failed, is removed. The tombstones of all clusters then go by progress. The
# node keeps its data and is a member again when it comes back. Without that majority no node is removed.

# Return hash tags of slots that node a and node b (R index) own.
proc mmcd_tags {a b count} {
    set tags {}
    for {set t 0} {[llength $tags] < $count && $t < 4000} {incr t} {
        set slot [R $a CLUSTER KEYSLOT "{t$t}"]
        set owners 0
        foreach i [list $a $b] {
            foreach r [R $i CLUSTER SLOTS] {
                if {$slot >= [lindex $r 0] && $slot <= [lindex $r 1] && [lindex $r 2 1] == [srv -$i port]} {incr owners}
            }
        }
        if {$owners == 2} {lappend tags "t$t"}
    }
    return $tags
}

proc mmcd_info {i} {
    if {[catch {R $i info multimaster} info]} {return "R$i down"}
    return "R$i [join [regexp -all -inline -line {^(?:mm_origin_[0-9]+:id=[0-9a-f]+|mm_mesh_closed:.|mm_dead_node.*|mm_restart_repair.*|mm_cluster_claim.*|mm_cluster_synced.*|mm_digest:.*)} $info] { }] tombstones=[s -$i mvcc_tombstones]"
}

proc mmcd_dump {idxs} {join [lmap i $idxs {mmcd_info $i}] "\n"}

proc mmcd_sum {idxs field} {
    set n 0
    foreach i $idxs {incr n [s -$i $field]}
    return $n
}

proc mmcd_xor {idxs} {
    set d 0
    foreach i $idxs {set d [expr {$d ^ [scan [s -$i mm_digest] %llx]}]}
    return $d
}

proc mmcd_closed {idxs} {
    foreach i $idxs {if {[s -$i mm_mesh_closed] != 1} {return 0}}
    return 1
}

proc mmcd_pending {i} {
    set n 0
    foreach {- v} [regexp -all -inline {replay_pending_frames=(\d+)} [R $i info multimaster]] {incr n $v}
    return $n
}

# Node to refuses (on 1) or takes (on 0) the links of the nodes from. It still takes the links of the nodes others.
proc mmcd_refuse {to from others on} {
    foreach i $from {R $i CONFIG SET primaryauth [expr {$on ? "wrong" : ""}]}
    foreach i $others {R $i CONFIG SET primaryauth [expr {$on ? "secret" : ""}]}
    R $to CONFIG SET requirepass [expr {$on ? "secret" : ""}]
    if {$on} {R $to AUTH secret; R $to CLIENT KILL TYPE normal SKIPME yes}
}

set mmcd_tags {tags {"external:skip cluster"}}

proc mmcd_config {n args} {
    for {set i 0} {$i < $n} {incr i} {
        R $i CONFIG SET mm-dead-node-timeout 10
        R $i CONFIG SET mvcc-tombstone-max-age 0
        foreach {k v} $args {R $i CONFIG SET $k $v}
        R $i CONFIG REWRITE
    }
}

# Cluster A: nodes 0 and 1. Cluster B: nodes 2, 3 and 4. Node 3 has slots of node 0 and of node 1.
mm_start_two_clusters 2 0 3 0 $mmcd_tags {
    set live {0 1 2 4}
    set tags [mmcd_tags 0 3 12]
    set other [mmcd_tags 0 2 6]
    lassign $tags cnt own
    set dels [lrange $tags 2 end]

    test "MM cluster dead node: a failed primary without a replica is removed, and the tombstones of all slots go by progress" {
        mmcd_config 5
        wait_for_condition 200 100 {[mmcd_closed {0 1 2 3 4}] && [mmcd_sum {0 1 2 3 4} mm_cluster_claim_frozen] == 0} else {fail "no first contact"}
        after 3000
        foreach t $dels {R 0 SET "{$t}a" v; R 3 SET "{$t}b" v; R 3 HSET "{$t}h" f v}
        foreach t $other {R 0 SET "{$t}o" v}
        R 0 INCRBY "{$cnt}cnt" 10
        R 3 SADD "{$cnt}set" b1 b2
        wait_for_condition 200 100 {[mmcd_xor {0 1 2 3 4}] == 0 && [R 3 GET "{$cnt}cnt"] == 10 && [mmcd_closed {0 1 2 3 4}]} else {
            fail "no convergence:\n[mmcd_dump {0 1 2 3 4}]"
        }
        after 3000

        # Node 0 does not take the links of node 3, and the queue of node 3 is small: node 0 gets these writes of node 3
        # only with a merge after the return. The merge loses them if the clocks of elements went by progress.
        mmcd_refuse 0 3 {2 4} 1
        R 3 CONFIG SET rreplay-pending-max-entries 5
        after 1000
        for {set i 0} {$i < 20} {incr i} {R 3 INCR "{$cnt}cnt"}
        R 3 SADD "{$cnt}set" b3
        R 3 SET "{$own}own" b
        catch {R 3 SHUTDOWN SAVE NOW FORCE}
        wait_for_condition 100 100 {![process_is_alive [srv -3 pid]]} else {fail "node 3 does not stop"}
        set start [clock milliseconds]
        after 100
        R 0 INCRBY "{$cnt}cnt" 100
        R 0 SADD "{$cnt}set" a
        R 0 SREM "{$cnt}set" b1
        foreach t $dels {R 0 DEL "{$t}a" "{$t}b"; R 0 DEL "{$t}h"}
        foreach t $other {R 0 DEL "{$t}o"}
        while {[clock milliseconds] - $start < 8000} {after 100}
        assert_equal 0 [mmcd_sum $live mm_dead_node_removed]
        assert {[s -0 mvcc_tombstones] >= 36}
        wait_for_condition 300 100 {
            [s -0 mm_dead_node_removed] == 1 && [s -1 mm_dead_node_removed] == 1 && [mmcd_sum $live mvcc_tombstones] == 0
        } else {
            fail "the node was not removed:\n[mmcd_dump $live]"
        }
        foreach i {0 1} {
            assert_equal 1 [s -$i mm_dead_node_can_return]
            assert_equal 0 [s -$i mm_cluster_claim_frozen]
            assert_equal 0 [mmcd_pending $i]
            verify_log_message -$i "*is removed as dead*" 0
        }
        assert_equal 0 [mmcd_sum {2 4} mm_dead_node_removed]
    }

    test "MM cluster dead node: new deletes also go by progress while the node is away, and a restart keeps the hold" {
        foreach t $dels {R 0 SET "{$t}n" v}
        foreach t $dels {R 0 DEL "{$t}n"}
        wait_for_condition 100 100 {[mmcd_sum $live mvcc_tombstones] == 0} else {fail "tombstones stay:\n[mmcd_dump $live]"}
        mmcd_refuse 0 {} {2 4} 0
        R 1 CONFIG SET save "3600 1"
        restart_server -1 true false 1 save
        assert_equal 1 [s -1 mm_dead_node_can_return]
        assert_equal 0 [s -1 mm_dead_node_removed]
        wait_for_condition 300 100 {[s -1 mm_dead_node_removed] == 1 && [mmcd_closed $live]} else {
            fail "the node was not removed after the restart:\n[mmcd_dump $live]"
        }
        R 1 SET "{[lindex [mmcd_tags 1 4 1] 0]}x" v
        R 1 DEL "{[lindex [mmcd_tags 1 4 1] 0]}x"
        wait_for_condition 100 100 {[mmcd_sum $live mvcc_tombstones] == 0} else {fail "tombstones stay:\n[mmcd_dump $live]"}
    }

    test "MM cluster dead node: the removed node comes back, is a member again and keeps its writes" {
        restart_server -3 true false
        wait_for_condition 400 100 {
            [mmcd_xor {0 1 2 3 4}] == 0 && [R 0 GET "{$cnt}cnt"] == 130 && [mmcd_closed {0 1 2 3 4}] &&
            [s -0 mm_dead_node_can_return] == 0 && [s -1 mm_dead_node_can_return] == 0
        } else {
            fail "no convergence, cnt [R 0 GET "{$cnt}cnt"] [R 3 GET "{$cnt}cnt"]:\n[mmcd_dump {0 1 2 3 4}]"
        }
        foreach i {0 3} {
            assert_equal 130 [R $i GET "{$cnt}cnt"]
            assert_equal {a b2 b3} [lsort [R $i SMEMBERS "{$cnt}set"]]
            assert_equal b [R $i GET "{$own}own"]
            foreach t $dels {assert_equal 0 [R $i EXISTS "{$t}a" "{$t}b" "{$t}h" "{$t}n"]}
        }
        foreach t $dels {R 3 SET "{$t}z" v}
        foreach t $dels {R 0 SET "{$t}y" v}
        wait_for_condition 100 100 {[mmcd_xor {0 1 2 3 4}] == 0 && [R 3 EXISTS "{[lindex $dels end]}y"]} else {fail "no convergence after the return"}
        foreach t $dels {R 3 DEL "{$t}y"; R 0 DEL "{$t}z"}
        wait_for_condition 100 100 {[mmcd_sum {0 1 2 3 4} mvcc_tombstones] == 0 && [mmcd_xor {0 1 2 3 4}] == 0} else {
            fail "the GC does not go on after the return:\n[mmcd_dump {0 1 2 3 4}]"
        }
    }

    test "MM cluster dead node: a node that only the peer cluster cannot reach is not removed" {
        mmcd_refuse 3 {0 1} {} 1
        foreach i {0 1} {
            wait_for_condition 200 100 {[s -$i mm_dead_node_refused] == 1 && [s -$i mm_dead_node_silent] == 1} else {
                fail "no refusal:\n[mmcd_dump $live]"
            }
        }
        after 5000
        assert_equal 0 [mmcd_sum {1} mm_dead_node_can_return]
        assert_equal 0 [s -0 mm_dead_node_can_return]
        verify_log_message -1 "*but this node does not remove it: a majority*" 0
        mmcd_refuse 3 {0 1} {} 0
        wait_for_condition 300 100 {[mmcd_closed {0 1 2 3 4}] && [mmcd_sum {0 1} mm_dead_node_silent] == 0} else {fail "no heal:\n[mmcd_dump $live]"}
    }

    test "MM cluster dead node: no removal without a live majority of the primaries of the cluster" {
        set before [s -0 mm_dead_node_removed]
        exec kill -9 [srv -3 pid]
        exec kill -9 [srv -2 pid]
        after 25000
        assert_equal $before [s -0 mm_dead_node_removed]
        assert_equal 2 [s -0 mm_dead_node_silent]
        assert_equal 0 [s -0 mm_dead_node_can_return]
    }
}

# Three clusters, each with links to the two others: 0-2, 3-5 and 6-8.
mm_start_clusters {{3 0} {3 0} {3 0}} $mmcd_tags {
    test "MM cluster dead node: each peer cluster of a full mesh of three clusters removes the node" {
        mmcd_config 9 repl-timeout 10
        set tags [mmcd_tags 0 3 10]
        foreach t $tags {R 0 SET "{$t}k" v}
        wait_for_condition 100 100 {[mmcd_xor {0 3 6}] != 0 && [R 6 EXISTS "{[lindex $tags end]}k"] && [mmcd_closed {0 3 6}]} else {fail "no convergence"}
        after 3000
        set id [R 3 CLUSTER MYID]
        exec kill -9 [srv -3 pid]
        foreach t $tags {R 0 DEL "{$t}k"}
        wait_for_condition 400 100 {
            [s -0 mm_dead_node_removed] == 1 && [s -6 mm_dead_node_removed] == 1 && [mmcd_sum {0 6} mvcc_tombstones] == 0
        } else {
            fail "the node was not removed:\n[mmcd_dump {0 6}]"
        }
        assert_equal [s -0 mm_digest] [s -6 mm_digest]
        assert_equal 1 [s -0 mm_dead_node_can_return]
    }

    test "MM cluster dead node: a new owner gets the slots of the removed node with their data, and the hold ends" {
        set tags [mmcd_tags 0 6 10]
        foreach t $tags {R 0 SET "{$t}k" new}
        foreach i {4 5} {R $i CLUSTER FORGET $id}
        R 4 CLUSTER ADDSLOTSRANGE 0 5461
        R 4 CLUSTER BUMPEPOCH
        wait_for_condition 600 100 {
            [mmcd_sum {0 6} mm_dead_node_can_return] == 0 && [mmcd_closed {0 1 2 4 5 6 7 8}] && [llength [R 4 KEYS *]] == 10 &&
            [mmcd_xor {0 1 2 4 5}] == 0 && [mmcd_sum {0 1 2 4 5 6 7 8} mm_cluster_claim_frozen] == 0
        } else {
            fail "the new owner does not have the slots:\n[mmcd_dump {0 6 4}]"
        }
        foreach t $tags {R 4 DEL "{$t}k"}
        wait_for_condition 100 100 {[mmcd_sum {0 4 6} mvcc_tombstones] == 0 && [R 0 DBSIZE] == 0 && [R 6 DBSIZE] == 0} else {
            fail "tombstones stay:\n[mmcd_dump {0 6 4}]"
        }
    }
}

# A chain: cluster 1 (nodes 3-5) relays between cluster 0 (0-2) and cluster 2 (6-8).
mm_start_cluster_chain {{3 0} {3 0} {3 0}} {{0 1} {1 2}} $mmcd_tags {
    test "MM cluster dead node: with a relay the queue of the dead node goes, but its tombstones wait" {
        mmcd_config 9
        set tags [mmcd_tags 0 3 10]
        foreach t $tags {R 0 SET "{$t}k" v}
        wait_for_condition 100 100 {[R 6 EXISTS "{[lindex $tags end]}k"] && [mmcd_closed {0 3 6}]} else {fail "no convergence"}
        after 3000
        exec kill -9 [srv -3 pid]
        foreach t $tags {R 0 DEL "{$t}k"}
        wait_for_condition 400 100 {[s -0 mm_dead_node_removed] == 1} else {fail "the node was not removed:\n[mmcd_dump {0 6}]"}
        after 5000
        assert_equal 0 [mmcd_pending 0]
        assert_equal 0 [s -0 mm_cluster_claim_frozen]
        assert_equal 10 [s -0 mvcc_tombstones]
        verify_log_message 0 "*the GC by progress still waits for it*" 0
        restart_server -3 true false
        wait_for_condition 600 100 {[mmcd_sum {0 3 6} mvcc_tombstones] == 0 && [R 6 EXISTS "{[lindex $tags end]}k"] == 0 && [mmcd_xor {0 3}] == 0} else {
            fail "no convergence after the return:\n[mmcd_dump {0 3 6}]"
        }
    }
}

# Cluster A: node 0 with the replica 3. Cluster B: nodes 4, 5 and 6. The seed of cluster A is node 5: a new primary needs a
# seed that answers.
mm_start_two_clusters 3 1 3 0 $mmcd_tags {
    test "MM cluster dead node: a new primary completes its repair without the dead node" {
        mmcd_config 7
        foreach i {0 1 2 3} {R $i CONFIG SET multi-master-peers "127.0.0.1:[srv -5 port]"}
        wait_for_condition 200 100 {[mmcd_closed {0 1 2}]} else {fail "no links with the other seed"}
        exec kill -9 [srv -4 pid]
        exec kill -9 [srv -0 pid]
        wait_for_condition 400 100 {[s -3 role] eq {master}} else {fail "no failover"}
        assert_equal 1 [expr {[s -3 mm_restart_repair] > 0}]
        wait_for_condition 400 100 {[s -3 mm_dead_node_removed] == 1 && [s -3 mm_restart_repair] == 0 && [s -3 mm_cluster_claim_frozen] == 0} else {
            fail "the repair of the new primary does not end:\n[mmcd_dump {3}]"
        }
    }
}

# Cluster A: nodes 0 and 1. Cluster B: nodes 2, 3 and 4. Node 3 has slots of nodes 0 and 1. Node 0 restarts while node 3 is
# down: the progress of node 3 from the RDB, or from the end of the AOF, must stay, else the GC by progress goes on with the
# other peers.
mm_start_two_clusters 2 0 3 0 $mmcd_tags {
    foreach mode {RDB AOF} {
        test "MM cluster dead node: a restart from the $mode while a peer node is down keeps the partial writes of that node" {
            mmcd_config 5 repl-timeout 10 mm-dead-node-timeout 0
            wait_for_condition 300 100 {[mmcd_closed {0 1 2 3 4}] && [mmcd_sum {0 1 2 3 4} mm_cluster_claim_frozen] == 0} else {
                fail "no first contact:\n[mmcd_dump {0 1 2 3 4}]"
            }
            after 3000
            if {$mode eq {AOF}} {
                R 0 CONFIG SET aof-use-rdb-preamble no
                R 0 CONFIG SET appendonly yes
                R 0 CONFIG REWRITE
                wait_for_condition 100 100 {[s -0 aof_rewrite_in_progress] == 0 && [s -0 aof_rewrite_scheduled] == 0} else {fail "no AOF rewrite"}
            }
            set cnt "{[lindex [mmcd_tags 0 3 1] 0]}$mode"
            R 0 INCRBY $cnt 10
            wait_for_condition 100 100 {[R 3 GET $cnt] == 10 && [mmcd_xor {0 1 2 3 4}] == 0} else {fail "no convergence"}
            after 3000
            mmcd_refuse 0 3 {2 4} 1
            R 3 CONFIG SET rreplay-pending-max-entries 5
            after 1000
            for {set i 0} {$i < 20} {incr i} {R 3 INCR $cnt}
            catch {R 3 SHUTDOWN SAVE NOW FORCE}
            wait_for_condition 100 100 {![process_is_alive [srv -3 pid]]} else {fail "node 3 does not stop"}
            R 0 INCRBY $cnt 100
            after 1500
            mmcd_refuse 0 {} {2 4} 0
            if {$mode eq {RDB}} {
                R 0 CONFIG SET save "3600 1"
                restart_server 0 true false 1 save
            } else {
                restart_server 0 true false
            }
            after 20000
            assert_equal 0 [s -0 mm_restart_repair]
            restart_server -3 true false
            wait_for_condition 300 100 {[string match {*cluster_state:ok*} [R 0 CLUSTER INFO]] && [string match {*cluster_state:ok*} [R 3 CLUSTER INFO]]} else {
                fail "a cluster is down after the restart"
            }
            wait_for_condition 300 100 {[R 0 GET $cnt] == 130 && [R 3 GET $cnt] == 130 && [mmcd_xor {0 1 2 3 4}] == 0} else {
                fail "node 0 has [R 0 GET $cnt], node 3 has [R 3 GET $cnt]:\n[mmcd_dump {0 3}]"
            }
            wait_for_condition 300 100 {[mmcd_closed {0 1}] && [s -0 mvcc_element_clocks] == 0} else {
                fail "the GC by progress does not go on:\n[mmcd_dump {0 1}] elements [s -0 mvcc_element_clocks]"
            }
        }
    }
}
