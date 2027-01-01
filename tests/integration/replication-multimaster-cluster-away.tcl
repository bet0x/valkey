# A cluster that was away until the GC removed the tombstones of its peer cluster (mvcc-tombstone-max-age) comes back.
# The keys that the peer cluster deleted stay deleted, and the writes that only the returning cluster has stay. A
# missing key is a delete only if the node without the key had each write of it. In doubt the key stays: a slot that
# moved without the table of its last owner, an evicted key, a new primary, a node that lost data. See val-specs/specs/027-cluster-deleted-keys.md.
# The GC by age removes the tombstones also while a peer can lack the deletes (mm-hold-tombstones no), as it does above
# the memory limit.

# Return hash tags of slots that node idx (R index) owns.
proc mmca_tags {idx count} {
    set port [srv -$idx port]
    set tags {}
    for {set t 0} {[llength $tags] < $count && $t < 4000} {incr t} {
        set slot [R $idx CLUSTER KEYSLOT "{t$t}"]
        foreach r [R $idx CLUSTER SLOTS] {
            if {$slot >= [lindex $r 0] && $slot <= [lindex $r 1] && [lindex $r 2 1] == $port} {lappend tags "t$t"}
        }
    }
    return $tags
}

proc mmca_count {idxs pattern} {
    set n 0
    foreach i $idxs {incr n [llength [R $i KEYS $pattern]]}
    return $n
}

# Return the sum of an INFO field of the nodes. A field that a node does not have counts as 0.
proc mmca_sum {idxs field} {
    set n 0
    foreach i $idxs {
        set v [s -$i $field]
        if {$v ne {}} {incr n $v}
    }
    return $n
}

proc mmca_equal {as bs} {
    set d 0
    foreach i [concat $as $bs] {set d [expr {$d ^ [scan [s -$i mm_digest] %llx]}]}
    expr {$d == 0 && [mmca_count $as *] == [mmca_count $bs *]}
}

# Stop all links between the two clusters: each cluster gets its own password.
proc mmca_cut {as bs} {
    foreach idxs [list $as $bs] pass {passa passb} {
        foreach i $idxs {
            R $i CONFIG SET primaryauth $pass
            R $i CONFIG SET requirepass $pass
        }
    }
    foreach i [concat $as $bs] {
        R $i CLIENT KILL TYPE normal SKIPME yes
        R $i CONFIG SET rreplay-pending-max-entries 5
    }
    wait_for_condition 100 100 {
        [mmca_sum [concat $as $bs] active_upstream_runtime_links] == 0
    } else {
        fail "a link between the clusters is up"
    }
}

proc mmca_heal {as bs} {
    foreach i [concat $as $bs] {
        R $i CONFIG SET mvcc-tombstone-max-age 86400
        R $i CONFIG SET rreplay-pending-max-entries 0
        R $i CONFIG SET primaryauth ""
        R $i CONFIG SET requirepass ""
    }
}

# Lose frames of the nodes (the queues hold 5 frames), so that the peer nodes merge from them after the heal. Then the GC
# removes the tombstones of idxs.
proc mmca_pad {idxs} {
    foreach i $idxs {
        set tag [lindex [mmca_tags $i 1] 0]
        for {set j 0} {$j < 10} {incr j} {R $i SET "{$tag}pad" $j}
    }
}

proc mmca_gc {idxs} {
    foreach i $idxs {R $i CONFIG SET mvcc-tombstone-max-age 2}
    foreach i $idxs {
        wait_for_condition 100 100 {[s -$i mvcc_tombstones] == 0} else {fail "node $i has [s -$i mvcc_tombstones] tombstones"}
    }
}

# Move the slot of tag between two nodes of a cluster, and wait until the new owner has all keys of it.
proc mmca_move {tag from to} {
    set slot [R $from CLUSTER KEYSLOT "{$tag}"]
    set keys [R $from CLUSTER COUNTKEYSINSLOT $slot]
    R $from CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R $to CLUSTER MYID]
    wait_for_condition 200 50 {
        [R $to CLUSTER COUNTKEYSINSLOT $slot] == $keys && [R $from CLUSTER COUNTKEYSINSLOT $slot] == 0 &&
        [lsearch -exact [mmca_slot_owners $to $slot] [srv -$to port]] >= 0 && [lsearch -exact [mmca_slot_owners $from $slot] [srv -$to port]] >= 0
    } else {
        fail "slot $slot did not move"
    }
}

# The port of the owner of a slot in the view of node i.
proc mmca_slot_owners {i slot} {
    foreach r [R $i CLUSTER SLOTS] {
        if {$slot >= [lindex $r 0] && $slot <= [lindex $r 1]} {return [lindex $r 2 1]}
    }
    return {}
}

# Node to takes the slot from node from without its keys. A ping that node from sent before its DELSLOTS can come after the
# DELSLOTS of node to and give the slot back to node from, so node to takes the slot again until both nodes know it as the owner.
proc mmca_take_slot {from to slot} {
    R $from CLUSTER DELSLOTS $slot
    wait_for_condition 200 50 {
        ([mmca_slot_owners $to $slot] == [srv -$to port] || [catch {R $to CLUSTER DELSLOTS $slot}] + [catch {R $to CLUSTER ADDSLOTS $slot}] >= 0) &&
        [mmca_slot_owners $to $slot] == [srv -$to port] && [mmca_slot_owners $from $slot] == [srv -$to port]
    } else {
        fail "node $to does not get slot $slot"
    }
}

# Wait until each node read the map of the other cluster two times more: the first read can be older than now.
proc mmca_maps_read {idxs} {
    foreach i $idxs {set from($i) [s -$i mm_cluster_map_refreshes]}
    foreach i $idxs {
        wait_for_condition 400 100 {[s -$i mm_cluster_map_refreshes] >= $from($i) + 2} else {fail "node $i reads no map"}
    }
}

# Wait until the merges after a heal are done and both clusters have the same data.
proc mmca_converged {as bs} {
    set all [concat $as $bs]
    wait_for_condition 400 100 {
        [mmca_sum $all mm_repair_queue] == 0 && [mmca_sum $all mm_away_keys_pending] == 0 &&
        [mmca_sum $all mm_cluster_claim_frozen] == 0 && [mmca_sum $all active_upstream_runtime_links] >= [llength $all] &&
        [mmca_equal $as $bs]
    } else {
        fail "no convergence: keys [lmap i $all {R $i DBSIZE}], digests [lmap i $all {s -$i mm_digest}]"
    }
}

# Wait until each primary of a cluster knows that it has all writes up to now of the primaries of the other cluster that own its
# slots: a missing key is a delete only with this proof. The heartbeats bring it.
proc mmca_wait_claimed {as bs} {
    set now [clock microseconds]
    foreach {idxs peers} [list $as $bs $bs $as] {
        set ids [lmap j $peers {s -$j mm_origin_id}]
        foreach i $idxs {
            wait_for_condition 100 100 {[mmca_claim $i $ids] >= $now} else {
                fail "node $i does not know that it has the writes of its peers up to $now: [R $i INFO multimaster]"
            }
        }
    }
}

# Wait until the GC of the nodes removed all element clocks. It does that when a heartbeat tells that the peers have the writes. After a
# cut that comes before this heartbeat, a partial write (HINCRBY) in the log of a key holds the clocks of its other fields.
proc mmca_wait_clocks_gone {idxs} {
    foreach i $idxs {
        wait_for_condition 100 100 {[s -$i mvcc_element_clocks] == 0} else {
            fail "node $i has [s -$i mvcc_element_clocks] element clocks before the cut"
        }
    }
}

# The lowest clock of the heartbeats that node i got from the origins ids (mm_origin_<n>, clock), 0 without one. A node has only
# links to the nodes that own its slots.
proc mmca_claim {i ids} {
    set clocks {}
    foreach {-> id clock} [regexp -all -inline {mm_origin_[0-9]+:id=([0-9a-f]+),[^\r\n]*?,clock=([0-9]+)} [R $i INFO multimaster]] {
        if {$id in $ids} {lappend clocks $clock}
    }
    if {$clocks eq {}} {return 0}
    return [tcl::mathfunc::min {*}$clocks]
}

# Write 10 keys of each kind with prefix p into the slot of each tag: old from cluster A, oldp from cluster B, keep. First
# wait for the merges that follow the add of a peer cluster: a write before their end has no proof that the peer got it.
proc mmca_fill {p tags as bs nodes_a nodes_b} {
    set all [concat $as $bs]
    wait_for_condition 200 100 {
        [mmca_sum $all mm_cluster_claim_frozen] == 0 && [mmca_sum $all mm_repair_queue] == 0 &&
        [mmca_sum $all mm_cluster_synced_origins] >= [llength $all]
    } else {
        fail "the merges of the first contact do not end"
    }
    foreach tag $tags a $nodes_a b $nodes_b {
        for {set i 0} {$i < 10} {incr i} {
            R $a SET "{$tag}$p:old:$i" v
            R $a HSET "{$tag}$p:oldh:$i" f1 v f2 v
            R $a SADD "{$tag}$p:olds:$i" m1 m2
            R $b SET "{$tag}$p:oldp:$i" v
            R $b RPUSH "{$tag}$p:oldl:$i" a b
            R $a SET "{$tag}$p:keep:$i" v
        }
    }
    set want [expr {60 * [llength $tags]}]
    wait_for_condition 100 100 {
        [mmca_count $as "*$p:*"] == $want && [mmca_count $bs "*$p:*"] == $want
    } else {
        fail "the keys of $p did not reach both clusters"
    }
    mmca_wait_claimed $as $bs
}

proc mmca_delete {p tags nodes} {
    foreach tag $tags n $nodes {
        for {set i 0} {$i < 10} {incr i} {
            R $n DEL "{$tag}$p:old:$i" "{$tag}$p:oldh:$i" "{$tag}$p:olds:$i" "{$tag}$p:oldp:$i" "{$tag}$p:oldl:$i"
        }
    }
}

# Cluster A: R0 and R1, R2 replicates R0. Cluster B: R3 and R4, R5 replicates R3. The same layout.
mm_start_two_clusters 2 1 2 1 {tags {"repl external:skip cluster"}} {
    set A {0 1}
    set B {3 4}
    foreach i {0 1 2 3 4 5} {R $i CONFIG SET repl-ping-replica-period 1}
    foreach i {0 1 2 3 4 5} {
        R $i CONFIG SET mm-hold-tombstones no
        R $i CONFIG REWRITE
    }
    set tag0 [lindex [mmca_tags 0 1] 0]
    set tag1 [lindex [mmca_tags 1 1] 0]
    set tags [list $tag0 $tag1]

    test "MM cluster away: keys that the peer cluster deleted while a cluster was away stay deleted" {
        mmca_fill a $tags $A $B $A $B
        mmca_cut {0 1 2} {3 4 5}
        mmca_delete a $tags $A
        foreach tag $tags n $B {
            for {set i 0} {$i < 10} {incr i} {R $n SET "{$tag}a:new:$i" p}
            R $n SET "{$tag}a:keep:0" p
        }
        mmca_pad [concat {0 1} $B]
        mmca_gc {0 1}
        assert_equal 100 [mmca_count $B *a:old*]
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        foreach c [list $A $B] {
            assert_equal {0 20 20} [list [mmca_count $c *a:old*] [mmca_count $c *a:keep:*] [mmca_count $c *a:new:*]]
        }
        assert_equal p [R 0 GET "{$tag0}a:keep:0"]
        assert_equal {100 0} [list [mmca_sum $B mm_away_keys_removed] [mmca_sum $A mm_away_keys_removed]]
        assert_equal 2 [mmca_sum $B mm_away_saves]
        foreach n $B {
            set files [glob -directory [lindex [R $n CONFIG GET dir] 1] mm-removed-*.rdb]
            assert_equal 1 [llength $files]
        }
        wait_for_condition 100 100 {
            [R 5 DBSIZE] == [R 3 DBSIZE] && [R 2 DBSIZE] == [R 0 DBSIZE] && [s -5 mm_digest] eq [s -3 mm_digest]
        } else {
            fail "a replica does not have the data of its primary"
        }
        foreach i {0 1 3 4} {R $i DEBUG MM-TOMBSTONE-CHECK}
    }

    foreach gc {0 1} {
    test "MM cluster away: the elements that the peer cluster deleted stay deleted in a key that got a new element, GC of the cluster that was away $gc" {
        set before [mmca_sum [concat $A $B] mm_away_elements_removed]
        foreach tag $tags n $A {
            foreach k "del$gc rem$gc" {
                R $n HSET "{$tag}h:$k" o1 v o2 v k1 v
                R $n SADD "{$tag}s:$k" o1 o2 k1
                R $n ZADD "{$tag}z:$k" 1 o1 1 o2 1 k1
                foreach {id v} {1-1 o1 1-2 o2 1-3 k1} {R $n XADD "{$tag}x:$k" $id f $v}
                R $n RPUSH "{$tag}l:$k" o1 o2 k1
            }
            R $n HSET "{$tag}ops$gc" f 1 g 1
        }
        wait_for_condition 100 100 {[mmca_equal $A $B]} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed $A $B
        if {$gc} {mmca_wait_clocks_gone $B}
        mmca_cut {0 1 2} {3 4 5}
        foreach tag $tags n $B {
            R $n HSET "{$tag}h:rem$gc" n1 v
            R $n SADD "{$tag}s:rem$gc" n1
            R $n HINCRBY "{$tag}ops$gc" f 5
        }
        foreach tag $tags n $A {
            foreach t {h s z x l} {R $n DEL "{$tag}$t:del$gc"}
            R $n DEL "{$tag}ops$gc"
            R $n HDEL "{$tag}h:rem$gc" o1 o2
            R $n SREM "{$tag}s:rem$gc" o1 o2
            R $n ZREM "{$tag}z:rem$gc" o1 o2
            R $n XDEL "{$tag}x:rem$gc" 1-1 1-2
            R $n LREM "{$tag}l:rem$gc" 0 o1
            R $n LREM "{$tag}l:rem$gc" 0 o2
        }
        mmca_pad [concat {0 1} $B]
        mmca_gc {0 1}
        foreach tag $tags n $B {
            foreach k "del$gc rem$gc" {
                R $n HSET "{$tag}h:$k" n1 v
                R $n SADD "{$tag}s:$k" n1
                R $n ZADD "{$tag}z:$k" 1 n1
                R $n XADD "{$tag}x:$k" 2-1 f n1
                R $n RPUSH "{$tag}l:$k" n1
            }
            R $n HSET "{$tag}ops$gc" n1 1
        }
        if {$gc} {
            foreach i $B {R $i CONFIG SET mvcc-tombstone-max-age 2}
            foreach i $B {
                wait_for_condition 100 100 {[s -$i mvcc_element_clocks] <= 1 && [s -$i mvcc_element_records] >= 8} else {
                    fail "node $i has [s -$i mvcc_element_clocks] element clocks and [s -$i mvcc_element_records] records"
                }
                R $i DEBUG MM-TOMBSTONE-CHECK
            }
        }
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        set bad {}
        foreach nodes [list $A $B] {
            foreach tag $tags n $nodes {
                foreach {k want} [list del$gc n1 rem$gc {k1 n1}] {
                    foreach {t got} [list h [lsort [R $n HKEYS "{$tag}h:$k"]] s [lsort [R $n SMEMBERS "{$tag}s:$k"]] \
                        z [lsort [R $n ZRANGE "{$tag}z:$k" 0 -1]] x [lmap e [R $n XRANGE "{$tag}x:$k" - +] {lindex $e 1 1}] \
                        l [R $n LRANGE "{$tag}l:$k" 0 -1]] {
                        if {$got ne $want} {lappend bad "node $n $t:$k has $got"}
                    }
                }
            }
        }
        assert_equal {} $bad
        foreach nodes [list $A $B] {
            foreach tag $tags n $nodes {assert_equal {f 6 n1 1} [lsort -stride 2 [R $n HGETALL "{$tag}ops$gc"]]}
        }
        foreach i {0 1 2 3 4 5} {
            wait_for_condition 100 100 {[s -$i mvcc_element_records] == 0} else {fail "node $i has [s -$i mvcc_element_records] records"}
        }
        wait_for_condition 100 100 {
            [R 5 DBSIZE] == [R 3 DBSIZE] && [s -5 mm_digest] eq [s -3 mm_digest] && [R 5 DEBUG DIGEST] eq [R 3 DEBUG DIGEST]
        } else {
            fail "a replica does not have the data of its primary"
        }
        assert {[mmca_sum [concat $A $B] mm_away_elements_removed] > $before}
    }
    }

    # Node 4 cannot read the slot map of cluster A after its restart, but node 1 reaches node 4: the request of node 1 comes
    # first. Node 1 does not ask again on the same link, so node 4 keeps the request until it has the map.
    test "MM cluster away: a merge that a peer node asks for before its slot map is known" {
        R 1 SET "{$tag1}early" 0
        wait_for_condition 100 100 {[mmca_equal $A $B]} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed $A $B
        mmca_cut {0 1 2} {3 4 5}
        for {set i 1} {$i <= 10} {incr i} {R 1 SET "{$tag1}early" $i}
        wait_for_condition 100 100 {[s -1 mm_cluster_claim_frozen] == 1} else {fail "node 1 lost no frames"}
        restart_server -4 true false 1 save
        R 4 CONFIG SET primaryauth wrong
        R 4 CONFIG SET requirepass passa
        wait_for_condition 200 100 {[count_log_message -4 "lost frames for this node. A sync from it is queued"] > 0} else {
            fail "node 1 did not ask for a merge"
        }
        set reads [s -4 mm_cluster_map_reads]
        wait_for_condition 100 100 {[s -4 mm_cluster_map_reads] >= $reads + 3} else {fail "node 4 does not read the map"}
        assert_equal 1 [s -4 mm_repair_queue]
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        assert_equal 10 [R 4 GET "{$tag1}early"]
    }

    test "MM cluster away: an old delete, flush or overwrite does not remove a newer partial write that the GC removed from the log" {
        foreach tag $tags n $A {
            foreach k {del set flush} {
                R $n SET "{$tag}doubt:$k" 1
                R $n HSET "{$tag}doubth:$k" f 1 g 1
                R $n ZADD "{$tag}doubtz:$k" 1 f 1 g
            }
        }
        wait_for_condition 100 100 {[mmca_equal $A $B]} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed $A $B
        mmca_cut {0 1 2} {3 4 5}
        foreach i [concat $A $B] {R $i CONFIG SET rreplay-pending-max-entries 0 multi-master-ops-keep-memory 0}
        R 1 FLUSHALL
        R 0 DEL "{$tag0}doubt:del" "{$tag0}doubth:del" "{$tag0}doubtz:del"
        R 0 SET "{$tag0}doubt:set" 100
        R 0 HSET "{$tag0}doubth:set" f 100
        R 0 ZADD "{$tag0}doubtz:set" 100 f
        after 50
        foreach {tag n ks} [list $tag0 3 {del set} $tag1 4 flush] {
            foreach k $ks {
                R $n INCRBY "{$tag}doubt:$k" 5
                R $n HINCRBY "{$tag}doubth:$k" f 5
                R $n ZINCRBY "{$tag}doubtz:$k" 5 f
            }
        }
        mmca_gc [concat $A $B]
        foreach i $B {
            wait_for_condition 100 100 {[s -$i mm_ops_entries] == 0} else {fail "[s -$i mm_ops_entries] entries in the logs"}
        }
        foreach tag $tags n $A {R $n SET "{$tag}doubt:last" 1}
        mmca_heal {0 1 2} {3 4 5}
        wait_for_condition 300 100 {[R 3 GET "{$tag0}doubt:last"] eq {1} && [R 4 GET "{$tag1}doubt:last"] eq {1}} else {fail "no frames of cluster A"}
        assert_equal {6 6 6 6 6} [list [R 3 GET "{$tag0}doubt:del"] [R 3 HGET "{$tag0}doubth:del" f] [R 3 HGET "{$tag0}doubth:set" f] \
            [R 3 GET "{$tag0}doubt:set"] [R 4 GET "{$tag1}doubt:flush"]]
        foreach i [concat $A $B] {R $i CONFIG SET mm-divergence-repair yes}
        set want {5 {f 5} {f 5} 105 {f 105 g 1} {g 1 f 105} 5 {f 5} {f 5} 0}
        foreach side {{0 1} {3 4}} {
            lassign $side n0 n1
            wait_for_condition 400 100 {[set doubt_values($n0) [concat [lmap {n tag t k} [list \
                $n0 $tag0 doubt del $n0 $tag0 doubth del $n0 $tag0 doubtz del \
                $n0 $tag0 doubt set $n0 $tag0 doubth set $n0 $tag0 doubtz set \
                $n1 $tag1 doubt flush $n1 $tag1 doubth flush $n1 $tag1 doubtz flush] {
                    switch $t {
                        doubt {R $n GET "{$tag}$t:$k"}
                        doubth {lsort -stride 2 [R $n HGETALL "{$tag}$t:$k"]}
                        doubtz {R $n ZRANGE "{$tag}$t:$k" 0 -1 WITHSCORES}
                    }
                }] [R $n1 EXISTS "{$tag1}doubt:del"]]] eq $want} else {
                fail "node $n0 and $n1: $doubt_values($n0), not $want"
            }
        }
        assert {[s -3 mm_ops_in_doubt] >= 6 && [s -4 mm_ops_in_doubt] >= 3}
        mmca_converged $A $B
        foreach i [concat $A $B] {R $i CONFIG SET mm-divergence-repair no multi-master-ops-keep-memory 64mb}
    }

    test "MM cluster away: an overwrite of a peer keeps the newer partial writes whose frames were lost and that a forced GC passed" {
        foreach i [concat $A $B] {R $i CONFIG SET mm-divergence-repair yes}
        foreach tag $tags n $A {
            R $n SET "{$tag}delta" 1
            R $n HSET "{$tag}deltah" f 1 g 1
            R $n ZADD "{$tag}deltaz" 1 f 1 g
        }
        wait_for_condition 100 100 {[mmca_equal $A $B]} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed $A $B
        mmca_cut {0 1 2} {3 4 5}
        foreach tag $tags a $A b $B {
            R $a SET "{$tag}delta" 100
            R $a HSET "{$tag}deltah" f 100
            R $a ZADD "{$tag}deltaz" 100 f
            after 20
            R $b INCRBY "{$tag}delta" 5
            R $b HINCRBY "{$tag}deltah" f 5
            R $b ZINCRBY "{$tag}deltaz" 5 f
            after 20
            R $a HSET "{$tag}deltah" g 7
            R $a ZADD "{$tag}deltaz" 7 g
            R $a INCRBY "{$tag}delta" 2
        }
        mmca_pad [concat $A $B]
        mmca_gc [concat $A $B]
        after 2500
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        foreach nodes [list $A $B] {
            foreach tag $tags n $nodes {
                assert_equal {107 {f 105 g 7} {g 7 f 105}} [list [R $n GET "{$tag}delta"] [lsort -stride 2 [R $n HGETALL "{$tag}deltah"]] \
                    [R $n ZRANGE "{$tag}deltaz" 0 -1 WITHSCORES]]
            }
        }
        foreach i {0 1 2 3 4 5} {
            wait_for_condition 100 100 {[s -$i mm_ops_entries] == 0 && [s -$i mm_ops_kept_bytes] == 0} else {fail "node $i has [s -$i mm_ops_entries] entries"}
        }
        wait_for_condition 100 100 {[R 5 DEBUG DIGEST] eq [R 3 DEBUG DIGEST] && [s -5 mm_digest] eq [s -3 mm_digest]} else {
            fail "a replica does not have the data of its primary"
        }
        foreach i [concat $A $B] {R $i CONFIG SET mm-divergence-repair no}
    }

    test "MM cluster away: after a restart of a node of each cluster with a clean shutdown (RDB, AOF), the deleted keys stay deleted" {
        # Node 1 starts from its RDB, node 4 from its AOF with the mark of a clean shutdown.
        R 4 CONFIG SET appendonly yes
        waitForBgrewriteaof [srv -4 client]
        mmca_fill r $tags $A $B $A $B
        foreach i {1 4} {
            R $i CONFIG REWRITE
            restart_server -$i true false 1 save
            R $i CONFIG SET repl-ping-replica-period 1
        }
        wait_for_condition 200 100 {
            [mmca_sum {0 1 3 4} active_upstream_runtime_links] >= 4 && [s -1 cluster_enabled] == 1 && [CI 1 cluster_state] eq "ok" && [CI 4 cluster_state] eq "ok"
        } else {
            fail "the clusters are not ok after the restart"
        }
        mmca_converged $A $B
        mmca_wait_claimed $A $B
        set removed [s -4 mm_away_keys_removed]
        mmca_cut {0 1 2} {3 4 5}
        mmca_delete r $tags $A
        mmca_pad [concat {0 1} $B]
        mmca_gc {0 1}
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        assert_equal {0 0} [list [mmca_count $A *r:old*] [mmca_count $B *r:old*]]
        assert_equal 50 [expr {[s -4 mm_away_keys_removed] - $removed}]
    }

    test "MM cluster away: a key that a node evicted is not a delete for the peer cluster" {
        mmca_fill e [list $tag0] $A $B {0} {3}
        for {set i 0} {$i < 20} {incr i} {R 1 SET "{$tag1}e:ev:$i" v}
        wait_for_condition 100 100 {[mmca_count $B *e:ev:*] == 20} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed $A $B
        set before [mmca_sum $B mm_away_keys_removed]
        mmca_cut {0 1 2} {3 4 5}
        R 1 CONFIG SET maxmemory-policy allkeys-random
        R 1 CONFIG SET maxmemory 1
        wait_for_condition 100 100 {[R 1 DBSIZE] == 0} else {fail "[R 1 DBSIZE] keys"}
        R 1 CONFIG SET maxmemory 0
        mmca_delete e [list $tag0] {0}
        mmca_pad [concat {0 1} $B]
        mmca_gc {0 1}
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        foreach c [list $A $B] {
            assert_equal {0 20} [list [mmca_count $c "{$tag0}e:old*"] [mmca_count $c "{$tag1}e:ev:*"]]
        }
        assert_equal 50 [expr {[mmca_sum $B mm_away_keys_removed] - $before}]
    }

    test "MM cluster away: a node that loads an old RDB with DEBUG RELOAD NOSAVE deletes nothing in the peer cluster" {
        R 1 SET "{$tag1}changed" old
        waitForBgsave [srv -1 client]
        R 1 SAVE
        R 1 SET "{$tag1}changed" new
        mmca_fill reload [list $tag1] $A $B {1} {4}
        set before [mmca_sum $B mm_away_keys_removed]
        mmca_cut {0 1 2} {3 4 5}
        R 1 DEBUG RELOAD NOSAVE
        assert_equal {0 old} [list [mmca_count {1} *reload:*] [R 1 GET "{$tag1}changed"]]
        mmca_pad [concat $A $B]
        mmca_gc $A
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        foreach c [list $A $B] {assert_equal 60 [mmca_count $c *reload:*]}
        foreach n {1 4} {assert_equal new [R $n GET "{$tag1}changed"]}
        assert_equal $before [mmca_sum $B mm_away_keys_removed]
    }

    test "MM cluster away: a key that a node lost and that got a write of the peer cluster is not a delete" {
        mmca_fill zz [list $tag0] $A $B {0} {3}
        for {set i 0} {$i < 10} {incr i} {
            R 1 SET "{$tag1}zz:ls:$i" v EX 9000
            R 1 HSET "{$tag1}zz:lh:$i" f v g v
            R 1 RPUSH "{$tag1}zz:ll:$i" a b c
            R 1 SADD "{$tag1}zz:le:$i" a b
        }
        wait_for_condition 100 100 {[mmca_count $B *zz:l?:*] == 40} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed $A $B
        R 1 EVAL {server.set_repl(server.REPL_NONE); for _, k in ipairs(ARGV) do for i = 0, 9 do server.call('del', KEYS[1] .. 'zz:' .. k .. ':' .. i) end end} 1 "{$tag1}" ls lh ll le
        assert_equal 0 [mmca_count {1} *zz:l?:*]
        for {set i 0} {$i < 10} {incr i} {
            R 4 PERSIST "{$tag1}zz:ls:$i"
            R 4 HDEL "{$tag1}zz:lh:$i" f
            R 4 LPOP "{$tag1}zz:ll:$i"
            R 4 EXPIRE "{$tag1}zz:le:$i" 9000
        }
        mmca_wait_claimed $A $B
        assert_equal 0 [mmca_count {1} *zz:l?:*]
        set before [mmca_sum $B mm_away_keys_removed]
        mmca_cut {0 1 2} {3 4 5}
        mmca_delete zz [list $tag0] {0}
        mmca_pad [concat {0 1} $B]
        foreach i {0 1} {R $i CONFIG SET mvcc-tombstone-max-age 2}
        after 5000
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        foreach c [list $A $B] {
            assert_equal {0 40} [list [mmca_count $c "{$tag0}zz:old*"] [mmca_count $c "{$tag1}zz:l?:*"]]
        }
        assert_equal {b c} [R 1 LRANGE "{$tag1}zz:ll:3" 0 -1]
        assert {[R 1 TTL "{$tag1}zz:le:3"] > 8000 && [R 1 TTL "{$tag1}zz:ls:3"] == -1}
        assert_equal 50 [expr {[mmca_sum $B mm_away_keys_removed] - $before}]
    }

    test "MM cluster away: with the tombstones that a peer can lack, a write that is older than a delete does not bring the key back" {
        foreach i {0 1 2 3 4 5} {R $i CONFIG SET mm-hold-tombstones yes}
        foreach lost {0 1} {
            set p "{$tag0}hold$lost"
            for {set i 0} {$i < 10} {incr i} {
                R 0 SET $p:s:$i 0
                R 0 HSET $p:h:$i f 0
                R 0 RPUSH $p:l:$i a
            }
            wait_for_condition 100 100 {[mmca_count $B *hold$lost:*] == 30} else {fail "the keys did not reach cluster B"}
            mmca_wait_claimed $A $B
            wait_for_condition 100 100 {[s 0 mvcc_tombstones] == 0} else {fail "[s 0 mvcc_tombstones] tombstones of the round before"}
            mmca_cut {0 1 2} {3 4 5}
            if {!$lost} {foreach i {0 1 2 3 4 5} {R $i CONFIG SET rreplay-pending-max-entries 1000}}
            for {set i 0} {$i < 10} {incr i} {
                R 3 SET $p:s:$i 1
                R 3 HSET $p:h:$i f 1
                R 3 RPUSH $p:l:$i b
            }
            after 20
            for {set i 0} {$i < 10} {incr i} {R 0 DEL $p:s:$i $p:h:$i $p:l:$i}
            after 20
            R 3 HSET $p:h:0 g 1
            mmca_pad [concat {0 1} $B]
            foreach i {0 1} {R $i CONFIG SET mvcc-tombstone-max-age 2}
            after 5000
            assert_equal 30 [s 0 mvcc_tombstones]
            mmca_heal {0 1 2} {3 4 5}
            mmca_converged $A $B
            foreach c [list $A $B] {assert_equal 1 [mmca_count $c *hold$lost:*]}
            foreach i {0 3} {assert_equal {g 1} [R $i HGETALL $p:h:0]}
        }
        foreach i {0 1 2 3 4 5} {R $i CONFIG SET mm-hold-tombstones no}
    }

    test "MM cluster away: with mm-remove-deleted-keys no on one cluster the keys come back on both clusters" {
        mmca_fill n $tags $A $B $A $B
        foreach i {0 1 2} {R $i CONFIG SET mm-remove-deleted-keys no}
        set before [list [mmca_sum $B mm_away_keys_removed] [mmca_sum $A mm_away_keys_refused]]
        mmca_cut {0 1 2} {3 4 5}
        mmca_delete n $tags $A
        mmca_pad [concat {0 1} $B]
        mmca_gc {0 1}
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        assert_equal {100 100} [list [mmca_count $A *n:old*] [mmca_count $B *n:old*]]
        assert_equal $before [list [mmca_sum $B mm_away_keys_removed] [mmca_sum $A mm_away_keys_refused]]
        foreach i {0 1 2} {R $i CONFIG SET mm-remove-deleted-keys yes}
    }

    test "MM cluster away: the deleted keys go in a slot that did not move and in a slot that moved in one of the clusters" {
        lassign [mmca_tags 0 3] stay ta tb
        set three [list $stay $ta $tb]
        mmca_fill m $three $A $B {0 0 0} {3 3 3}
        set before [mmca_sum $B mm_away_keys_removed]
        mmca_cut {0 1 2} {3 4 5}
        # The slot of ta moves in cluster A (the side of the deletes), the slot of tb in cluster B (the side that was away).
        foreach from {0 3} to {1 4} tag [list $ta $tb] {
            set slot [R 0 CLUSTER KEYSLOT "{$tag}"]
            R $from CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R $to CLUSTER MYID]
            wait_for_condition 200 50 {[R $to CLUSTER COUNTKEYSINSLOT $slot] == 60 && [R $from CLUSTER COUNTKEYSINSLOT $slot] == 0} else {
                fail "slot $slot did not move"
            }
        }
        mmca_delete m $three {0 1 0}
        mmca_pad [concat {0 1} $B]
        mmca_gc {0 1}
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        foreach c [list $A $B] {
            assert_equal {0 0 0 30} [list [mmca_count $c "{$stay}m:old*"] [mmca_count $c "{$ta}m:old*"] [mmca_count $c "{$tb}m:old*"] [mmca_count $c *m:keep:*]]
        }
        assert_equal 150 [expr {[mmca_sum $B mm_away_keys_removed] - $before}]
    }

    test "MM cluster away: after a failover while a cluster was away no key is removed, and later deletes stay deleted" {
        mmca_fill f $tags $A $B $A $B
        set before [mmca_sum $B mm_away_keys_removed]
        mmca_cut {0 1 2} {3 4 5}
        R 5 CLUSTER FAILOVER
        wait_for_condition 100 100 {[s -5 multi_master] == 1 && [s -3 multi_master] == 0 && [s -3 master_link_status] eq {up}} else {
            fail "the failover did not complete"
        }
        R 2 CLUSTER FAILOVER
        wait_for_condition 100 100 {[s -2 multi_master] == 1 && [s 0 multi_master] == 0 && [s 0 master_link_status] eq {up}} else {
            fail "the failover did not complete"
        }
        mmca_delete f [list $tag0] {2}
        mmca_pad [concat {1 2} {4 5}]
        mmca_gc {1 2}
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged {1 2} {4 5}
        foreach c {{1 2} {4 5}} {assert_equal {100 20} [list [mmca_count $c *f:old*] [mmca_count $c *f:keep:*]]}
        assert_equal 0 [expr {[mmca_sum {5} mm_away_keys_removed] + [mmca_sum {2} mm_away_keys_refused]}]

        wait_for_condition 100 100 {[mmca_sum {1 2 4 5} mm_restart_repair] == 0} else {fail "the repair did not complete"}
        mmca_wait_claimed {1 2} {4 5}
        mmca_fill g [list $tag0] {1 2} {4 5} {2} {5}
        mmca_cut {0 1 2} {3 4 5}
        mmca_delete g [list $tag0] {2}
        mmca_pad [concat {1 2} {4 5}]
        mmca_gc {1 2}
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged {1 2} {4 5}
        foreach c {{1 2} {4 5}} {assert_equal {0 10} [list [mmca_count $c *g:old*] [mmca_count $c *g:keep:*]]}
        assert_equal 50 [s -5 mm_away_keys_removed]
    }

    test "MM cluster away: a node that starts with an old RDB deletes nothing in the peer cluster" {
        mmca_fill q [list $tag1] {1 2} {4 5} {1} {4}
        set before [mmca_sum {4 5} mm_away_keys_removed]
        R 1 CONFIG REWRITE
        R 1 SAVE
        mmca_fill i [list $tag1] {1 2} {4 5} {1} {4}
        mmca_cut {0 1 2} {3 4 5}
        exec kill -9 [srv -1 pid]
        restart_server -1 true false
        wait_for_condition 200 100 {[CI 1 cluster_state] eq "ok"} else {fail "cluster A is not ok"}
        R 1 CONFIG SET requirepass passa
        R 1 CONFIG SET primaryauth passa
        assert_equal {0 60} [list [mmca_count {1} *i:*] [mmca_count {1} *q:*]]
        mmca_pad [concat {1 2} {4 5}]
        mmca_gc {1 2}
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged {1 2} {4 5}
        foreach c {{1 2} {4 5}} {assert_equal {60 60} [list [mmca_count $c *i:*] [mmca_count $c *q:*]]}
        assert_equal $before [mmca_sum {4 5} mm_away_keys_removed]
    }
}

# Cluster A: R0, R1 replicates R0. Cluster B: R2. The merge comes before the GC, so the nodes have the list states.
mm_start_two_clusters 1 1 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster away: the lists that a node evicted come back with the writes after the eviction, also after a failover of the node" {
        foreach failover {0 1} node {0 1} {
            for {set i 0} {$i < 10} {incr i} {R 2 RPUSH l$failover:$i a b c}
            wait_for_condition 100 100 {[mmca_count 0 l$failover:*] == [mmca_count 2 l$failover:*]} else {fail "the lists did not reach cluster A"}
            mmca_cut {0 1} 2
            R 0 CONFIG SET maxmemory-policy allkeys-random
            R 0 CONFIG SET maxmemory 1
            wait_for_condition 100 100 {[R 0 DBSIZE] == 0} else {fail "[R 0 DBSIZE] keys"}
            R 0 CONFIG SET maxmemory 0
            R 0 RPUSH l$failover:0 d
            R 0 LPUSH l$failover:0 z
            R 0 RPUSH l$failover:1 d
            R 0 DEL l$failover:1
            assert_equal {z d} [R 0 LRANGE l$failover:0 0 -1]
            mmca_pad {0 2}
            wait_for_ofs_sync [srv 0 client] [srv -1 client]
            if {$failover} {
                R 1 CLUSTER FAILOVER
                wait_for_condition 200 100 {[s -1 multi_master] == 1 && [s 0 multi_master] == 0} else {fail "no failover"}
            }
            mmca_heal {0 1} 2
            mmca_converged $node 2
            foreach n [list $node 2] {
                assert_equal {z a b c d} [R $n LRANGE l$failover:0 0 -1]
                assert_equal 0 [R $n EXISTS l$failover:1]
                for {set i 2} {$i < 10} {incr i} {assert_equal {a b c} [R $n LRANGE l$failover:$i 0 -1]}
                assert_equal OK [R $n DEBUG MM-DIGEST-CHECK]
            }
        }
    }
}

# The first merge of cluster B (R1) from cluster A (R0) takes about 3 seconds: its RDB is slow.
mm_start_two_clusters 1 0 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster away: a key written during the first merge of two clusters stays deleted after a long cut" {
        foreach i {0 1} {
            R $i CONFIG SET mm-hold-tombstones no
            R $i CONFIG SET mm-divergence-repair no
        }
        for {set i 0} {$i < 30} {incr i} {R 0 SET base:$i v}
        R 0 CONFIG SET rdb-key-save-delay 100000
        mm_two_clusters_connect 1 0 1 0
        wait_for_condition 100 50 {[s 0 rdb_bgsave_in_progress] == 1 && [s 0 active_upstream_runtime_links] == 1} else {fail "no RDB for cluster B"}
        set n 0
        while {[s 0 rdb_bgsave_in_progress] == 1 || [mmca_sum {0 1} mm_cluster_claim_frozen] || [mmca_sum {0 1} mm_repair_queue]} {
            R 0 SET win:$n v
            R 0 HSET winh:$n f v
            incr n
            after 50
            assert_lessthan $n 400
        }
        R 0 CONFIG SET rdb-key-save-delay 0
        assert_morethan $n 40
        wait_for_condition 100 100 {[mmca_count 1 win*] == 2 * $n && [mmca_sum {0 1} mm_cluster_synced_origins] == 2} else {fail "the keys did not reach cluster B"}
        after 2100
        mmca_cut 0 1
        for {set i 0} {$i < $n} {incr i} {
            R 1 DEL win:$i
            R 1 DEL winh:$i
        }
        R 0 SET new v
        mmca_pad {0 1}
        mmca_gc 1
        mmca_heal 0 1
        mmca_converged 0 1
        foreach i {0 1} {assert_equal {0 30 1} [list [mmca_count $i win*] [mmca_count $i base:*] [R $i EXISTS new]]}
        assert_equal [expr {2 * $n}] [s 0 mm_away_keys_removed]
    }
} 0

# Remove the other cluster from multi-master-peers on the nodes idxs, and wait until they have no links.
proc mmca_peers_remove {idxs} {
    foreach i $idxs {R $i CONFIG SET multi-master-peers ""}
    wait_for_condition 100 100 {
        [mmca_sum $idxs active_upstream_runtime_links] == 0
    } else {
        fail "a removed peer cluster has a link"
    }
}

# A peer cluster that is removed from multi-master-peers and added again: the writes between the remove and the add got no
# frame. The clusters merge in both directions at the add. The counters of both clusters have the same value before the
# add, so the digests are equal and the convergence check asks for no merge.
mm_start_two_clusters 1 0 1 0 {tags {"repl external:skip cluster"}} {
    foreach {removed where} {{0 1} "both sides" 0 "the first side" 1 "the second side"} {
        test "Writes between the remove and the add of a peer cluster on $where are on both clusters" {
            foreach i {0 1} {R $i CONFIG SET mm-divergence-repair no}
            R 0 FLUSHALL
            for {set k 0} {$k < 20} {incr k} {
                R 0 INCRBY cnt:$k 10
                R 0 HINCRBY hash:$k f 10
                R 0 RPUSH list:$k base
                R 0 SET str:$k base
                R 0 SET del:$k base
            }
            wait_for_condition 200 100 {
                [mmca_equal 0 1] && [R 1 DBSIZE] == 100 && [mmca_sum {0 1} mm_restart_repair] == 0 &&
                [mmca_sum {0 1} mm_repair_queue] == 0 && [mmca_sum {0 1} mm_cluster_synced_origins] == 2
            } else {
                fail "the clusters are not equal, or a merge of the start is open"
            }
            mmca_peers_remove $removed
            foreach i {0 1} {
                for {set k 0} {$k < 20} {incr k} {
                    R $i INCR cnt:$k
                    R $i HINCRBY hash:$k f 1
                    R $i RPUSH list:$k n$i
                    R $i SET str:$k n$i
                }
            }
            for {set k 0} {$k < 20} {incr k} {R 0 DEL del:$k}
            foreach i $removed {R $i CONFIG SET multi-master-peers "127.0.0.1:[srv -[expr {1 - $i}] port]"}
            wait_for_condition 200 100 {
                [mmca_equal 0 1] && [R 0 GET cnt:0] == 12 && [R 0 GET str:0] eq {n1} && [R 1 EXISTS del:0] == 0 &&
                [s 0 mm_synced] == 1 && [s -1 mm_synced] == 1
            } else {
                fail "not equal: [R 0 GET cnt:0] [R 1 GET cnt:0] [R 0 GET str:0] [R 1 GET str:0]"
            }
            foreach i {0 1} {
                for {set k 0} {$k < 20} {incr k} {
                    assert_equal 12 [R $i GET cnt:$k]
                    assert_equal 12 [R $i HGET hash:$k f]
                    assert_equal {base n0 n1} [lsort [R $i LRANGE list:$k 0 -1]]
                    assert_equal n1 [R $i GET str:$k]
                    assert_equal 0 [R $i EXISTS del:$k]
                }
            }
        }
    }
}

# Give each of the three clusters R0, R1 and R2 its password: only nodes with the same password have links.
proc mmca_groups {passes} {
    foreach i {0 1 2} pass $passes {
        R $i CONFIG SET primaryauth $pass
        R $i CONFIG SET requirepass $pass
        R $i CONFIG SET rreplay-pending-max-entries 5
    }
    foreach i {0 1 2} {R $i CLIENT KILL TYPE normal SKIPME yes}
    mmca_links $passes
}

# Wait until the links are up only between the nodes with the same name in groups.
proc mmca_links {groups} {
    set want -3
    foreach a $groups {foreach b $groups {incr want [expr {$a eq $b}]}}
    wait_for_condition 200 100 {[mmca_sum {0 1 2} active_upstream_runtime_links] == $want} else {
        fail "[mmca_sum {0 1 2} active_upstream_runtime_links] links, $want expected"
    }
}

# Wait for the merges of the first contact of three clusters, then write 40 keys that all of them have.
proc mmca_three_fill {} {
    foreach i {0 1 2} {
        R $i CONFIG SET repl-ping-replica-period 1
        R $i CONFIG SET mm-hold-tombstones no
    }
    wait_for_condition 200 100 {
        [mmca_sum {0 1 2} mm_cluster_claim_frozen] == 0 && [mmca_sum {0 1 2} mm_repair_queue] == 0 && [mmca_sum {0 1 2} mm_cluster_synced_origins] >= 6
    } else {
        fail "the merges of the first contact do not end"
    }
    for {set i 0} {$i < 10} {incr i} {
        R 0 SET "{x}old:s:$i" v
        R 0 HSET "{x}old:h:$i" f v
        R 1 RPUSH "{x}old:l:$i" a b
        R 2 SET "{x}old:c:$i" v
    }
    wait_for_condition 100 100 {[mmca_count {0 1 2} *old:*] == 120} else {fail "the keys did not reach all clusters"}
    after 2100
}

# R0 deletes the 40 keys and removes the tombstones. R2 writes new keys, and a new value of one of the 40 keys.
proc mmca_three_delete {} {
    foreach k [R 0 KEYS *old:*] {R 0 DEL $k}
    for {set i 0} {$i < 10} {incr i} {R 2 SET "{x}new:$i" v}
    R 2 SET "{x}old:s:0" new
    mmca_pad {0 1 2}
}

proc mmca_three_check {} {
    wait_for_condition 300 100 {
        [mmca_sum {0 1 2} mm_repair_queue] == 0 && [mmca_sum {0 1 2} mm_away_keys_pending] == 0 &&
        [mmca_count {0 1 2} *new:*] == 30 && [mmca_equal 0 1] && [mmca_equal 1 2]
    } else {
        fail "no convergence: old [lmap i {0 1 2} {mmca_count $i *old:*}] new [lmap i {0 1 2} {mmca_count $i *new:*}]"
    }
    foreach i {0 1 2} {
        assert_equal [list "{x}old:s:0"] [R $i KEYS *old:*]
        assert_equal new [R $i GET "{x}old:s:0"]
    }
}

# The third cluster merges from a cluster whose keys still wait for their removal, and only later has a link to the
# cluster that deleted them. The slow save of R1 gives the time for the new link: the RDB for R2 starts at its end, before
# R1 removes the keys. If R0 asks R1 for an RDB first, the save of R1 waits for this slow RDB.
mm_start_clusters {{1 0} {1 0} {1 0}} {tags {"repl external:skip cluster"}} {
    test "MM cluster away: deleted keys stay deleted when three clusters merge at different times" {
        foreach i {0 1 2} {R $i CONFIG SET mm-divergence-repair no}
        mmca_three_fill
        mmca_groups {passa passb passb}
        mmca_three_delete
        mmca_gc 0
        foreach i {1 2} {R $i CONFIG SET mvcc-tombstone-max-age 2}
        wait_for_condition 50 100 {[mmca_count 1 *new:*] == 10} else {fail "the new keys did not reach R1"}
        mmca_groups {passa passb passc}
        mmca_pad {0 1 2}
        R 1 CONFIG SET rdb-key-save-delay 400000
        mmca_groups {passa passa passc}
        wait_for_log_messages -1 {"*a child saves an RDB with 39 keys that the peer deleted*"} 0 600 100
        set line [count_log_lines -2]
        mmca_groups {passa passb passb}
        assert_equal 39 [s -1 mm_away_keys_pending]
        R 1 CONFIG SET rdb-key-save-delay 0
        wait_for_log_messages -2 [list "*MM merge from peer 127.0.0.1:[srv -1 port] * completed*"] $line 400 100
        assert_equal 40 [mmca_count 2 *old:*]
        wait_for_condition 300 100 {[s -1 mm_away_keys_pending] == 0} else {fail "R1 does not remove the keys"}
        mmca_groups {passa passa passa}
        mmca_three_check
    }
}

mm_start_clusters {{1 0} {1 0} {1 0}} {tags {"repl external:skip cluster"}} {
    test "MM cluster away: deleted keys stay deleted when a removed cluster comes back to two others" {
        mmca_three_fill
        set peers [lmap i {0 1 2} {lindex [R $i CONFIG GET multi-master-peers] 1}]
        R 0 CONFIG SET multi-master-peers "127.0.0.1:[srv -1 port]"
        R 1 CONFIG SET multi-master-peers "127.0.0.1:[srv 0 port]"
        R 2 CONFIG SET multi-master-peers ""
        mmca_links {a a c}
        mmca_three_delete
        wait_for_condition 100 100 {[mmca_count {0 1} *old:*] == 0} else {fail "the deletes did not reach R1"}
        mmca_gc {0 1}
        foreach i {0 1 2} p $peers {R $i CONFIG SET multi-master-peers $p}
        mmca_links {a a a}
        mmca_three_check
        assert_equal 0 [mmca_sum {0 1 2} mm_away_missed]
    }
}

# Clusters R0 R1, R2 R3 and R4 R5 with the same slots. R4 had no link to R1 before. A slot moves from R0 to R1 while R4 is removed, so
# R1 is a new peer of R4 and of R2. R4 merges from R1 first, before R0 and R2 merge. Orders:
# - first: R1 wrote nothing that R4 has, so R4 must not keep the keys that R0 and R2 deleted for a write of R1
# - again: the same, and after the merge the slot moves back to R0. R1 sends a table with the slot only if it has no merge in
#   its queue
# - own: R1 wrote into the slot, and R2 does not have these writes when R4 merges from it. So R4 keeps its keys: it can have
#   more writes that R2 lacks
foreach ::mmca_order {first again own} {
mm_start_clusters {{2 0} {2 0} {2 0}} {tags {"repl external:skip cluster"}} {
    test "MM cluster away: deleted keys stay deleted when a slot moves to a node that the returning cluster did not know, order $::mmca_order" {
        set all {0 1 2 3 4 5}
        foreach i $all {
            R $i CONFIG SET repl-ping-replica-period 1
            R $i CONFIG SET mm-hold-tombstones no
            R $i CONFIG SET mm-divergence-repair no
        }
        wait_for_condition 300 100 {
            [mmca_sum $all mm_cluster_claim_frozen] == 0 && [mmca_sum $all mm_repair_queue] == 0 && [mmca_sum $all mm_cluster_synced_origins] >= 12
        } else {
            fail "the merges of the first contact do not end"
        }
        lassign [mmca_tags 0 2] tag moved
        for {set i 0} {$i < 20} {incr i} {R 0 SET "{$tag}old:$i" v}
        R 0 SET "{$moved}k" v
        wait_for_condition 100 100 {[mmca_count $all *old:*] == 60} else {fail "the keys did not reach all clusters"}
        after 2100
        set peers [lmap i $all {lindex [R $i CONFIG GET multi-master-peers] 1}]
        foreach i {0 1} {R $i CONFIG SET multi-master-peers "127.0.0.1:[srv -2 port]"}
        foreach i {2 3} {R $i CONFIG SET multi-master-peers "127.0.0.1:[srv 0 port]"}
        foreach i {4 5} {R $i CONFIG SET multi-master-peers ""}
        wait_for_condition 100 100 {[mmca_sum $all active_upstream_runtime_links] == 4} else {fail "cluster R4 R5 has links"}
        foreach k [R 0 KEYS *old:*] {R 0 DEL $k}
        R 4 SET "{$tag}new" v
        mmca_pad $all
        mmca_gc {0 1}
        foreach i {2 3 4 5} {R $i CONFIG SET mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[mmca_count {0 1 2 3} *old:*] == 0 && [mmca_sum $all mvcc_tombstones] == 0} else {fail "the GC did not pass the deletes"}
        set slot [R 0 CLUSTER KEYSLOT "{$moved}"]
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
        wait_for_condition 200 50 {[R 1 CLUSTER COUNTKEYSINSLOT $slot] == 1 && [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0} else {fail "the slot did not move"}
        if {$::mmca_order eq {own}} {
            foreach i {0 1 2 3} {R $i CONFIG SET multi-master-peers ""}
            wait_for_condition 100 100 {[mmca_sum $all active_upstream_runtime_links] == 0} else {fail "a cluster has links"}
            R 1 SET "{$moved}own" v
            R 1 SET "{$moved}k" v2
        }
        set from [count_log_lines -4]
        if {$::mmca_order eq {own}} {
            R 1 CONFIG SET multi-master-peers "127.0.0.1:[srv -4 port]"
            foreach i {4 5} {R $i CONFIG SET multi-master-peers "127.0.0.1:[srv -1 port]"}
        } else {
            foreach i {1 4 5} {R $i CONFIG SET multi-master-peers [lindex $peers $i]}
        }
        wait_for_log_messages -4 [list "*MM merge from peer 127.0.0.1:[srv -1 port] *completed*"] $from 300 50
        if {$::mmca_order eq {again}} {
            wait_for_condition 300 100 {[s -1 mm_repair_queue] == 0} else {fail "the merges of node 1 do not end"}
            set moves [s 0 mm_cluster_known_moves]
            mmca_move $moved 1 0
            assert_equal [expr {$moves + 1}] [s 0 mm_cluster_known_moves]
        }
        if {$::mmca_order eq {own}} {
            foreach i {4 5} {R $i CONFIG SET multi-master-peers [lindex $peers $i]}
            foreach i {2 3} {R $i CONFIG SET multi-master-peers "127.0.0.1:[srv -4 port]"}
            wait_for_log_messages -4 [list "*MM merge from peer 127.0.0.1:[srv -2 port] *completed*"] $from 300 50
            assert_equal {20 1 v2} [list [mmca_count 4 *old:*] [mmca_count 4 *own] [R 4 GET "{$moved}k"]]
        }
        foreach i $all p $peers {R $i CONFIG SET multi-master-peers $p}
        wait_for_condition 400 100 {
            [mmca_count $all *new] == 3 && [mmca_sum $all mm_repair_queue] == 0 && [mmca_sum $all mm_away_keys_pending] == 0 &&
            [mmca_equal {0 1} {2 3}] && [mmca_equal {2 3} {4 5}]
        } else {
            fail "no convergence: old keys [lmap i $all {mmca_count $i *old:*}]"
        }
        if {$::mmca_order eq {own}} {
            assert_equal {3 v2 v2 v2} [concat [mmca_count $all "{$moved}own"] [lmap i {1 2 4} {R $i GET "{$moved}k"}]]
        } else {
            assert_equal 0 [mmca_count $all *old:*]
        }
        assert_equal 3 [mmca_count $all "{$moved}k"]
    }
}
}

mm_start_two_clusters 2 0 2 0 {tags {"repl external:skip cluster"}} {
    set A {0 1}
    set B {2 3}
    lassign [mmca_tags 0 3] pad tag1 tag2
    foreach i {0 1 2 3} {
        R $i CONFIG SET repl-ping-replica-period 1
        R $i CONFIG SET mm-hold-tombstones no
        R $i CONFIG SET mm-divergence-repair no
    }

    # The own table of node 1 proves nothing for the slot that it got. The table of node 0 came with the slot, and a restart
    # keeps it. The writes that only cluster B made are not in it.
    test "MM cluster away: deleted keys stay deleted when their slot moved before the other cluster came back" {
        for {set i 0} {$i < 20} {incr i} {R 0 SET "{$tag1}old:$i" v}
        R 0 HSET "{$tag1}hash" a 1 b 1
        R 0 RPUSH "{$tag1}list" a b
        wait_for_condition 100 100 {[mmca_equal $A $B]} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed $A $B
        mmca_cut $A $B
        foreach k [R 0 KEYS *old:*] {R 0 DEL $k}
        R 0 HDEL "{$tag1}hash" a
        R 0 LREM "{$tag1}list" 0 a
        R 2 SET "{$tag1}old:0" new
        R 2 SET "{$tag1}own" v
        R 2 HSET "{$tag1}hash" c 1
        R 2 RPUSH "{$tag1}list" c
        mmca_pad {0 1 2 3}
        mmca_gc $A
        foreach i $B {R $i CONFIG SET mvcc-tombstone-max-age 2}
        set slot [R 0 CLUSTER KEYSLOT "{$tag1}"]
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
        wait_for_condition 200 50 {[R 1 CLUSTER COUNTKEYSINSLOT $slot] == 2 && [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0} else {fail "the slot did not move"}
        R 1 CONFIG SET primaryauth wrong
        R 1 CONFIG SET requirepass ""
        R 1 CONFIG REWRITE
        restart_server -1 true false 1 save
        R 1 CONFIG SET requirepass passa
        wait_for_condition 100 100 {[string match "*cluster_state:ok*" [R 1 CLUSTER INFO]]} else {fail "cluster A is down"}
        mmca_heal $A $B
        mmca_converged $A $B
        foreach i {1 2} {
            assert_equal [list "{$tag1}old:0"] [R $i KEYS *old:*]
            assert_equal new [R $i GET "{$tag1}old:0"]
            assert_equal v [R $i GET "{$tag1}own"]
            assert_equal {b c} [lsort [R $i HKEYS "{$tag1}hash"]]
            assert_equal {b c} [lsort [R $i LRANGE "{$tag1}list" 0 -1]]
        }
    }

    # Node 0 lost frames of node 2 and got later ones, and its merge from node 2 does not end before the slot moves. So node 0
    # sends no table.
    # Node 1 lost no frame, so it merges only after the digests are different.
    test "MM cluster away: keys that the last owner of a slot never got stay" {
        mmca_wait_claimed $A $B
        mmca_cut $A $B
        R 2 CONFIG SET rdb-key-save-delay 10000000
        for {set i 0} {$i < 20} {incr i} {R 2 SET "{$tag2}lost:$i" v}
        mmca_heal $A $B
        wait_for_condition 200 100 {[R 2 SET "{$tag2}later" v] eq {OK} && [R 0 GET "{$tag2}later"] eq {v}} else {fail "no later frame reached node 0"}
        set got [mmca_count 0 *lost:*]
        assert_lessthan $got 20
        mmca_cut $A $B
        R 2 CONFIG SET rdb-key-save-delay 0
        R 0 DEL "{$tag2}later"
        mmca_pad {0 1 2 3}
        mmca_gc $A
        foreach i $B {R $i CONFIG SET mvcc-tombstone-max-age 2}
        set moves [s -1 mm_cluster_known_moves]
        set slot [R 0 CLUSTER KEYSLOT "{$tag2}"]
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
        wait_for_condition 200 50 {![catch {R 1 EXISTS "{$tag2}lost:0"}]} else {fail "the slot did not move"}
        assert_equal $moves [s -1 mm_cluster_known_moves]
        foreach i {0 1 2 3} {R $i CONFIG SET mm-divergence-repair yes}
        mmca_heal $A $B
        mmca_converged $A $B
        assert_equal {20 20} [list [mmca_count $A *lost:*] [mmca_count $B *lost:*]]
    }
}

# Cluster A: R0 R1 R2, R3 replicates R2. Cluster B: R4. Each slot of cluster A moves in another way while cluster B is away. Only the
# table of a slot that moved one time proves the deletes. With a second move, a return to the first owner and a promotion
# of the replica of the new owner, the keys stay. No write of a node is lost. After the outage, the new primary R3 first has only its
# own link to R4: R4 gets its writes, and must know its cluster before the link of R4 to it is up.
mm_start_clusters {{3 1} {1 0}} {tags {"repl external:skip cluster"}} {
    test "MM cluster away: after a second move, a return of the slot or a failover of the new owner no write is lost" {
        set all {0 1 2 3 4}
        R 3 CLUSTER REPLICATE [R 2 CLUSTER MYID]
        wait_for_condition 200 100 {[mm_cluster_consistent 0 4] && [s -3 master_port] == [srv -2 port] && [s -3 master_link_status] eq {up}} else {fail "R3 does not replicate R2"}
        foreach i $all {
            R $i CONFIG SET repl-ping-replica-period 1
            R $i CONFIG SET mm-hold-tombstones no
        }
        wait_for_condition 300 100 {
            [mmca_sum $all mm_cluster_claim_frozen] == 0 && [mmca_sum $all mm_repair_queue] == 0 && [mmca_sum $all mm_cluster_synced_origins] >= 6
        } else {
            fail "the merges of the first contact do not end"
        }
        lassign [mmca_tags 0 5] - once second return failover
        set paths [list $once 1 {} $second 2 1 $return 1 0 $failover 2 {}]
        foreach {tag -> ->} $paths {for {set i 0} {$i < 20} {incr i} {R 0 SET "{$tag}old:$i" v}}
        wait_for_condition 100 100 {[mmca_equal {0 1 2} 4]} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed {0 1 2} 4
        mmca_cut {0 1 2 3} 4
        foreach {tag first last} $paths {
            for {set i 0} {$i < 10} {incr i} {R 0 DEL "{$tag}old:$i"}
            R 0 SET "{$tag}a:0" v
            R 4 SET "{$tag}old:0" new
            for {set i 0} {$i < 10} {incr i} {R 4 SET "{$tag}b:$i" v}
            mmca_move $tag 0 $first
            for {set i 10} {$i < 20} {incr i} {R $first DEL "{$tag}old:$i"}
            R $first SET "{$tag}a:1" v
            if {$last ne {}} {mmca_move $tag $first $last}
        }
        R 3 CLUSTER FAILOVER
        wait_for_condition 100 100 {[s -3 multi_master] == 1 && [s -2 multi_master] == 0 && [s -2 master_link_status] eq {up}} else {fail "the failover did not complete"}
        R 3 SET "{$failover}a:2" v
        set owners {1 1 0 3}
        foreach {tag -> ->} $paths i $owners {assert_equal [srv -$i port] [mmca_slot_owners 3 [R 0 CLUSTER KEYSLOT "{$tag}"]]}
        assert_equal {2 1 0} [lmap i {1 0 3} {s -$i mm_cluster_known_moves}]
        mmca_pad {0 1 3 4}
        mmca_gc {0 1 3}
        R 4 CONFIG SET mvcc-tombstone-max-age 2
        mmca_heal {0 1} 4
        foreach {name value} {primaryauth "" rreplay-pending-max-entries 0 mvcc-tombstone-max-age 86400} {R 3 CONFIG SET $name $value}
        wait_for_condition 200 100 {[mmca_count {0 1} "{$once}old:*"] == 1 && [mmca_count 4 "{$once}old:*"] == 1} else {
            fail "the deleted keys came back before R4 had a link to R3: [mmca_count {0 1} "{$once}old:*"] [mmca_count 4 "{$once}old:*"]"
        }
        mmca_heal {2 3} 4
        mmca_converged {0 1 3} 4
        foreach {tag -> ->} $paths writes {12 12 12 13} old {1 20 20 20} {
            foreach c {{0 1 3} 4} {
                assert_equal [list $tag $writes] [list $tag [expr {[mmca_count $c "{$tag}a:*"] + [mmca_count $c "{$tag}b:*"]}]]
                assert_equal [list $tag $old] [list $tag [mmca_count $c "{$tag}old:*"]]
            }
            assert_equal new [R 4 GET "{$tag}old:0"]
        }
    }
}

# The slot of taga moves in cluster A, which removes the elements and the keys. The slot of tagb moves in cluster B, which still has
# them. In both, the table of the last owner tells the writes from before the move. What a node of cluster B wrote stays,
# also a write of the new owner after the move, and a partial write into an element that cluster A removed.
mm_start_two_clusters 2 0 2 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster away: removed elements and keys stay removed when their slot moved in one of the clusters" {
        set A {0 1}
        set B {2 3}
        foreach i {0 1 2 3} {
            R $i CONFIG SET repl-ping-replica-period 1
            R $i CONFIG SET mm-hold-tombstones no
            R $i CONFIG SET mm-divergence-repair no
        }
        lassign [mmca_tags 0 3] - taga tagb
        foreach tag [list $taga $tagb] {
            for {set i 0} {$i < 5} {incr i} {
                R 0 HSET "{$tag}h$i" o1 1 o2 1 k1 1
                R 0 SADD "{$tag}s$i" o1 o2 k1
                R 0 ZADD "{$tag}z$i" 1 o1 1 o2 1 k1
                R 0 SET "{$tag}old:$i" v
                R 0 SADD "{$tag}olds:$i" m
            }
            R 0 SET "{$tag}keep" v
        }
        wait_for_condition 100 100 {[mmca_equal $A $B]} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed $A $B
        mmca_wait_clocks_gone $B
        mmca_cut $A $B
        foreach tag [list $taga $tagb] {
            for {set i 0} {$i < 5} {incr i} {
                R 0 HDEL "{$tag}h$i" o1 o2
                R 0 SREM "{$tag}s$i" o1 o2
                R 0 ZREM "{$tag}z$i" o1 o2
                R 0 DEL "{$tag}old:$i" "{$tag}olds:$i"
                R 2 HSET "{$tag}h$i" n1 1
                R 2 SADD "{$tag}s$i" n1
                R 2 ZADD "{$tag}z$i" 1 n1
            }
            R 2 SET "{$tag}old:0" new
            R 2 HINCRBY "{$tag}h1" o1 5
            R 2 SADD "{$tag}olds:1" m2
        }
        mmca_pad {0 1 2 3}
        mmca_gc $A
        foreach i $B {R $i CONFIG SET mvcc-tombstone-max-age 2}
        foreach i $B {
            wait_for_condition 100 100 {[s -$i mvcc_element_clocks] <= 2} else {fail "node $i has [s -$i mvcc_element_clocks] element clocks"}
        }
        mmca_move $taga 0 1
        mmca_move $tagb 2 3
        foreach tag [list $taga $tagb] n {2 3} {
            R $n HSET "{$tag}h0" n2 1
            R $n SADD "{$tag}s0" n2 o1
            R $n ZADD "{$tag}z0" 1 n2
            R $n SET "{$tag}late" v
            R $n HINCRBY "{$tag}h2" o2 5
            for {set i 0} {$i < 10} {incr i} {R $n SET "{$tag}fill" $i}
        }
        mmca_heal $A $B
        mmca_converged $A $B
        set got {}
        foreach tag [list $taga $tagb] name {a b} nodes {{1 2} {0 3}} {
            foreach n $nodes {
                set r {}
                for {set i 0} {$i < 5} {incr i} {
                    lappend r [list [lsort [R $n HKEYS "{$tag}h$i"]] [lsort [R $n SMEMBERS "{$tag}s$i"]] [lsort [R $n ZRANGE "{$tag}z$i" 0 -1]]]
                }
                lappend r [llength [R $n KEYS "{$tag}old:*"]] [R $n GET "{$tag}old:0"] [llength [R $n KEYS "{$tag}olds:*"]] [lsort [R $n SMEMBERS "{$tag}olds:1"]] [R $n MGET "{$tag}keep" "{$tag}late"]
                lappend got [list $name $n $r]
            }
        }
        set want {{{k1 n1 n2} {k1 n1 n2 o1} {k1 n1 n2}} {{k1 n1 o1} {k1 n1} {k1 n1}} {{k1 n1 o2} {k1 n1} {k1 n1}} {{k1 n1} {k1 n1} {k1 n1}} {{k1 n1} {k1 n1} {k1 n1}} 1 new 1 m2 {v v}}
        set bad {}
        foreach g $got {if {[lindex $g 2] ne $want} {lappend bad $g}}
        assert_equal {} $bad
    }
}

# Slots move while the links are up, before the first of two outages. The slot of once has the table of its last owner. The slot of
# back moves two times, so it has no table for the keys from before the moves, and they stay in the first outage. The merges
# after the first outage are later than the moves. So in the second outage the own tables prove the deletes of all these keys.
# The table of a slot goes when the own table proves the same: that of the slot of back. The one of the slot of once stays:
# only it proves the writes of node 0 from before its first merge with cluster B.
mm_start_two_clusters 2 0 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster away: deleted keys stay deleted when their slot moved before the outage" {
        set A {0 1}
        set B 2
        foreach i {0 1 2} {
            R $i CONFIG SET repl-ping-replica-period 1
            R $i CONFIG SET mm-hold-tombstones no
        }
        lassign [mmca_tags 0 4] - once back stay
        set tags [list $once $back $stay]
        wait_for_condition 200 100 {
            [mmca_sum {0 1 2} mm_cluster_claim_frozen] == 0 && [mmca_sum {0 1 2} mm_repair_queue] == 0 && [mmca_sum {0 1 2} mm_cluster_synced_origins] >= 4
        } else {
            fail "the merges of the first contact do not end"
        }
        foreach tag $tags {for {set i 0} {$i < 20} {incr i} {R 0 SET "{$tag}old:$i" v}}
        wait_for_condition 100 100 {[mmca_equal $A $B]} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed $A $B
        mmca_move $once 0 1
        mmca_move $back 0 1
        mmca_move $back 1 0
        set moved [clock seconds]
        mmca_maps_read {0 1 2}
        wait_for_condition 300 100 {
            [mmca_sum {0 1 2} mm_cluster_claim_frozen] == 0 && [mmca_sum {0 1 2} mm_repair_queue] == 0 && [mmca_sum {0 1 2} mm_cluster_synced_origins] >= 4
        } else {
            fail "the merges after the move do not end"
        }
        foreach round {1 2} from {0 10} {
            mmca_wait_claimed $A $B
            mmca_cut $A $B
            foreach tag $tags i {1 0 0} {
                for {set j $from} {$j < $from + 10} {incr j} {R $i DEL "{$tag}old:$j"}
                for {set j 0} {$j < 10} {incr j} {R 2 SET "{$tag}new:$round:$j" v}
            }
            mmca_pad {0 1 2}
            mmca_gc $A
            foreach i $B {R $i CONFIG SET mvcc-tombstone-max-age 2}
            wait_for_condition 700 100 {[clock seconds] > $moved + 62} else {fail "the time does not go on"}
            mmca_heal $A $B
            mmca_converged $A $B
            foreach tag $tags old [lindex {{10 20 10} {0 10 0}} $round-1] {
                foreach c [list $A $B] {
                    assert_equal [list $round $tag $old [expr {10 * $round}]] [list $round $tag [mmca_count $c "{$tag}old:*"] [mmca_count $c "{$tag}new:*"]]
                }
            }
        }
        # The next merges show that no node has a key left that waits for its removal: then a table can go.
        mmca_cut $A $B
        foreach tag $tags {for {set j 0} {$j < 10} {incr j} {R 2 SET "{$tag}new:3:$j" v}}
        mmca_pad {0 1 2}
        mmca_heal $A $B
        mmca_converged $A $B
        assert_equal {0 1} [lmap i $A {s -$i mm_cluster_known_moves}]
    }
}

# Node i needs the password pass (empty: none). Its links go down, and those of the nodes with another primaryauth stay down.
proc mmca_lock {i pass} {
    R $i CONFIG SET requirepass $pass
    R $i CLIENT KILL TYPE normal SKIPME yes
}

# Wait until no node has an open merge.
proc mmca_settled {idxs} {
    wait_for_condition 400 100 {
        [mmca_sum $idxs mm_cluster_claim_frozen] == 0 && [mmca_sum $idxs mm_repair_queue] == 0 && [mmca_sum $idxs mm_away_keys_pending] == 0
    } else {
        fail "the merges do not end: [lmap i $idxs {R $i INFO multimaster}]"
    }
}

# Wait until node i did more merges than before.
proc mmca_merged_more {i before} {
    wait_for_condition 400 100 {[s -$i mm_cluster_merges] > $before && [s -$i mm_repair_queue] == 0} else {fail "node $i did not merge"}
}

# Node i evicts all its keys.
proc mmca_evict_all {i} {
    R $i CONFIG SET maxmemory-policy allkeys-random
    R $i CONFIG SET maxmemory 1
    wait_for_condition 100 100 {[R $i DBSIZE] == 0} else {fail "[R $i DBSIZE] keys"}
    R $i CONFIG SET maxmemory 0
}

# The clock of node 2 is ahead of the clock of node 1. Node 2 writes keys that the old owner of the slot (node 0) gets, and both evict
# them. Then the slot moves to node 1, whose clock is still older than the keys, and only then node 1 gets the clocks of node 2. The
# merge of node 1 from node 2 proves nothing for these own writes of node 2: node 2 lost them. Node 3 gives them back to node 2. Node 3
# merges nothing after the move, else a key that it gives can have an unknown older write.
mm_start_cluster_chain {{2 0} {1 0} {1 0}} {{0 1} {1 2}} {tags {"repl external:skip cluster"}} {
    test "MM cluster away: a write that the peer node evicted before the merge is not a delete of the new owner of its slot" {
        set all {0 1 2 3}
        foreach i $all {
            R $i CONFIG SET repl-ping-replica-period 1
            R $i CONFIG SET mm-hold-tombstones no
            R $i CONFIG SET mm-divergence-repair no
            R $i CONFIG SET rreplay-pending-max-entries 5
        }
        mmca_settled $all
        set tag [mm_key_in_slot k 100]
        mmca_wait_claimed {0 1} 2
        foreach i {0 3} {R $i CONFIG SET primaryauth passb}
        mmca_lock 1 passa
        mmca_lock 2 passb
        foreach i {0 3} {
            wait_for_condition 100 100 {[s -$i active_upstream_runtime_links] == 1 && [s -$i mm_repair_queue] == 0} else {fail "node $i has no link"}
        }
        wait_for_condition 100 100 {[s -2 active_upstream_runtime_links] == 2} else {fail "node 2 has [s -2 active_upstream_runtime_links] links"}
        R 2 DEBUG MM-CLOCK-RAISE [expr {[clock microseconds] + 30000000}]
        for {set j 0} {$j < 20} {incr j} {
            R 2 SET "{$tag}:$j" v
            after 20
        }
        set clock [s -2 mvcc_clock]
        wait_for_condition 200 100 {[mmca_count 0 "{$tag}:*"] == 20 && [mmca_count 3 "{$tag}:*"] == 20} else {fail "the keys did not reach all nodes: [lmap i $all {mmca_count $i "{$tag}:*"}]"}
        mmca_settled {0 2 3}
        R 3 DEBUG MM-REPAIR-PAUSE 1
        foreach i {0 2} {mmca_evict_all $i}
        foreach i {0 1} {R $i CONFIG SET cluster-require-full-coverage no}
        mmca_take_slot 0 1 100
        assert_morethan $clock [s -1 mvcc_clock]
        set moved [clock seconds]
        R 1 CONFIG SET primaryauth passb
        mmca_lock 1 ""
        wait_for_condition 1200 100 {[clock seconds] > $moved + 95} else {fail "the time does not go on"}
        set before [s -1 mm_cluster_merges]
        mmca_lock 1 passa
        mmca_lock 2 passc
        for {set j 0} {$j < 10} {incr j} {R 2 SET "{$tag}pad" $j}
        mmca_lock 1 ""
        mmca_lock 2 passb
        mmca_merged_more 1 $before
        wait_for_condition 200 100 {[mmca_sum {1 2} mm_repair_queue] == 0} else {fail "the merges do not end"}
        mmca_lock 1 passa
        mmca_lock 2 passc
        mmca_lock 3 passc
        mmca_pad {1 2 3}
        for {set j 0} {$j < 10} {incr j} {R 2 SET "{$tag}pad" $j}
        R 3 CONFIG SET primaryauth passc
        mmca_lock 3 ""
        wait_for_condition 400 100 {[mmca_count 2 "{$tag}:*"] == 20} else {fail "node 2 has [mmca_count 2 "{$tag}:*"] keys"}
        mmca_gc {1 2}
        set before [s -1 mm_cluster_merges]
        mmca_lock 1 ""
        mmca_lock 2 passb
        mmca_merged_more 1 $before
        wait_for_condition 100 100 {[s -2 mm_away_keys_pending] == 0 && [s -2 mm_repair_queue] == 0 && [mmca_count 1 "{$tag}:*"] == [mmca_count 2 "{$tag}:*"]} else {fail "no convergence"}
        assert_equal {20 20} [lmap i {1 2} {mmca_count $i "{$tag}:*"}]
    }
}

# Two neighbouring slots move from node 1 to node 0 at the same clock. Node 4 has only the first one, so a merge from it proves the clocks of
# node 0 for that slot only. All nodes but node 6 evicted the keys of the second slot, so the next merge from node 3 proves
# nothing for them, and the proof of the first slot does not count for the second one. Node 6 gives the keys back to node 3.
# The raised clock gives both slots the same start. The pads are in a slot of node 0, so that it loses frames and merges.
mm_start_cluster_chain {{3 0} {1 0} {2 0} {1 0}} {{0 1} {0 2} {1 2} {1 3}} {tags {"repl external:skip cluster"}} {
    test "MM cluster away: the proof of a slot does not count for the next slot, which the peer node does not have" {
        set all {0 1 2 3 4 5 6}
        foreach i $all {
            R $i CONFIG SET repl-ping-replica-period 1
            R $i CONFIG SET mm-hold-tombstones no
            R $i CONFIG SET mm-divergence-repair no
            R $i CONFIG SET rreplay-pending-max-entries 5
        }
        mmca_settled $all
        set tag0 [mm_key_in_slot k 8191]
        set tag [mm_key_in_slot k 8192]
        for {set j 0} {$j < 20} {incr j} {
            R 3 SET "{$tag}:$j" v
            after 20
        }
        wait_for_condition 100 100 {[lmap i {1 3 5 6} {mmca_count $i "{$tag}:*"}] eq {20 20 20 20}} else {fail "the keys did not reach all nodes: [lmap i $all {mmca_count $i "{$tag}:*"}]"}
        set now [clock microseconds]
        foreach i {0 4} {
            wait_for_condition 100 100 {[mmca_claim $i [s -3 mm_origin_id]] >= $now} else {fail "node $i does not know the clock of node 3"}
        }
        mmca_settled $all
        R 6 DEBUG MM-REPAIR-PAUSE 1
        foreach i {1 3 5} {mmca_evict_all $i}
        R 0 DEBUG MM-CLOCK-RAISE [expr {[clock microseconds] + 5000000}]
        R 1 CLUSTER MIGRATESLOTS SLOTSRANGE 8191 8192 NODE [R 0 CLUSTER MYID]
        wait_for_condition 200 50 {[mmca_slot_owners 0 8191] == [srv 0 port] && [mmca_slot_owners 1 8192] == [srv 0 port]} else {fail "the slots did not move"}
        set moved [clock seconds]
        wait_for_condition 800 100 {[clock seconds] > $moved + 68} else {fail "the time does not go on"}
        foreach i {4 3} {
            set before [s 0 mm_cluster_merges]
            mmca_lock 0 passa
            mmca_lock $i passc
            for {set j 0} {$j < 10} {incr j} {R $i SET "{$tag0}pad" $j}
            mmca_lock 0 ""
            mmca_lock $i ""
            mmca_merged_more 0 $before
            wait_for_condition 200 100 {[mmca_sum {0 3 4 5} mm_repair_queue] == 0} else {fail "the merges do not end"}
        }
        mmca_lock 0 passa
        mmca_lock 3 passc
        mmca_lock 6 passc
        mmca_pad {0 3 6}
        R 6 CONFIG SET primaryauth passc
        mmca_lock 6 ""
        wait_for_condition 400 100 {[mmca_count 3 "{$tag}:*"] == 20} else {fail "node 3 has [mmca_count 3 "{$tag}:*"] keys"}
        mmca_gc {0 3}
        set before [s 0 mm_cluster_merges]
        mmca_lock 0 ""
        mmca_lock 3 ""
        mmca_merged_more 0 $before
        wait_for_condition 100 100 {[s -3 mm_away_keys_pending] == 0 && [s -3 mm_repair_queue] == 0 && [mmca_count 0 "{$tag}:*"] == [mmca_count 3 "{$tag}:*"]} else {fail "no convergence"}
        assert_equal {20 20} [lmap i {0 3} {mmca_count $i "{$tag}:*"}]
    }
}

# One cluster removes a field, a member or a key. The other one has a newer partial write of it, and its frame comes before the
# merge: the log of both nodes has the write. The element or the key then keeps its old value with the write on both
# nodes, as with a frame that was lost. The same if the cluster that removed it does the partial write (the names with w). In
# the names with l, it does the write after the other node started to save its RDB: that RDB has the old value without the write.
mm_start_two_clusters 1 0 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster away: a partial write of a removed element gives the same value if its frame comes before the merge" {
        foreach i {0 1} {
            R $i CONFIG SET repl-ping-replica-period 1
            R $i CONFIG SET mm-hold-tombstones no
            R $i CONFIG SET mm-divergence-repair no
        }
        wait_for_condition 200 100 {
            [mmca_sum {0 1} mm_cluster_claim_frozen] == 0 && [mmca_sum {0 1} mm_repair_queue] == 0 && [mmca_sum {0 1} mm_cluster_synced_origins] >= 2
        } else {
            fail "the merges of the first contact do not end"
        }
        foreach w {{} w l} {
            R 0 HSET h$w f 1 keep 1
            R 0 ZADD z$w 1 f 1 keep
            R 0 SET c$w 1
        }
        R 0 SET gone 1
        wait_for_condition 100 100 {[mmca_equal 0 1]} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed 0 1
        mmca_wait_clocks_gone 1
        mmca_cut 0 1
        foreach w {{} w l} {
            R 0 HDEL h$w f
            R 0 ZREM z$w f
            R 0 DEL c$w
        }
        R 0 DEL gone
        mmca_pad {0 1}
        mmca_gc 0
        R 1 CONFIG SET mvcc-tombstone-max-age 2
        wait_for_condition 100 100 {[s -1 mvcc_element_clocks] == 0} else {fail "node 1 has element clocks"}
        foreach i {1 0} w {{} w} {
            R $i HINCRBY h$w f 5
            R $i ZINCRBY z$w 5 f
            R $i INCRBY c$w 5
        }
        R 1 CONFIG SET rdb-key-save-delay 200000
        mmca_heal 0 1
        wait_for_condition 200 50 {[s -1 rdb_bgsave_in_progress] == 1} else {fail "node 1 does not save its RDB for node 0"}
        R 0 HINCRBY hl f 5
        R 0 ZINCRBY zl 5 f
        R 0 INCRBY cl 5
        R 1 CONFIG SET rdb-key-save-delay 0
        mmca_converged 0 1
        foreach i {0 1} {
            foreach w {{} w l} {
                assert_equal [list $i $w 6 6 6] [list $i $w [R $i HGET h$w f] [R $i ZSCORE z$w f] [R $i GET c$w]]
            }
            assert_equal 0 [R $i EXISTS gone]
        }
    }
}

# As before, but node 0 merged without the old values before the write, and node 1 still has them: no frame brings them to node 0.
mm_start_two_clusters 1 0 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster away: a partial write of a removed element gives the same value if it comes before its removal and after the merge of the other node" {
        foreach i {0 1} {
            R $i CONFIG SET repl-ping-replica-period 1
            R $i CONFIG SET mm-hold-tombstones no
            R $i CONFIG SET mm-divergence-repair no
        }
        wait_for_condition 200 100 {
            [mmca_sum {0 1} mm_cluster_claim_frozen] == 0 && [mmca_sum {0 1} mm_repair_queue] == 0 && [mmca_sum {0 1} mm_cluster_synced_origins] >= 2
        } else {
            fail "the merges of the first contact do not end"
        }
        foreach w {{} l} {
            R 0 HSET h$w f 1 keep 1
            R 0 ZADD z$w 1 f 1 keep
            R 0 SET c$w 1
        }
        R 0 SET gone 1
        wait_for_condition 100 100 {[mmca_equal 0 1]} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed 0 1
        mmca_wait_clocks_gone 1
        mmca_cut 0 1
        foreach w {{} l} {
            R 0 HDEL h$w f
            R 0 ZREM z$w f
            R 0 DEL c$w
        }
        R 0 DEL gone
        mmca_pad {0 1}
        mmca_gc 0
        R 1 CONFIG SET mvcc-tombstone-max-age 2
        wait_for_condition 100 100 {[s -1 mvcc_element_clocks] == 0} else {fail "node 1 has element clocks"}
        R 1 CONFIG SET rdb-key-save-delay 400000
        mmca_heal 0 1
        wait_for_condition 200 50 {[s -1 rdb_bgsave_in_progress] == 1} else {fail "node 1 does not save its RDB for node 0"}
        wait_for_condition 900 50 {[s 0 mm_repair_queue] == 0 && [s 0 mm_merge_in_progress] == 0 && [s -1 mm_away_keys_pending] > 0} else {fail "node 0 did not merge"}
        foreach i {0 1} w {{} l} {
            R $i HINCRBY h$w f 5
            R $i ZINCRBY z$w 5 f
            R $i INCRBY c$w 5
        }
        R 1 CONFIG SET rdb-key-save-delay 0
        mmca_converged 0 1
        after 3000
        set pushes [mmca_sum {0 1} mm_merge_push_requests]
        assert {$pushes > 0 && $pushes <= 4}
        foreach i {0 1} {
            foreach w {{} l} {
                assert_equal [list $i $w 6 6 6] [list $i $w [R $i HGET h$w f] [R $i ZSCORE z$w f] [R $i GET c$w]]
            }
            assert_equal 0 [R $i EXISTS gone]
        }
        after 5000
        assert_equal $pushes [mmca_sum {0 1} mm_merge_push_requests]
    }
}

# The links stop for a moment, and the queues overflow. The links are up again and the maps can be read when the slot moves in
# both clusters, before the repair merge of the old owners: the new owners know of the loss only from them. The repair after a divergence is off: it would hide a lost write.
mm_start_two_clusters 2 0 2 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster away: frames that were lost just before the slot moved in both clusters come from the new owners" {
        set all {0 1 2 3}
        foreach i $all {
            R $i CONFIG SET repl-ping-replica-period 1
            R $i CONFIG SET mm-divergence-repair no
        }
        lassign [mmca_tags 0 3] tag ta tb
        set slot [R 0 CLUSTER KEYSLOT "{$tag}"]
        # Nodes 1 and 3 read the maps from each other, so they do not see the cut of nodes 0 and 2.
        R 1 CONFIG SET multi-master-peers "127.0.0.1:[srv -3 port]"
        R 3 CONFIG SET multi-master-peers "127.0.0.1:[srv -1 port]"
        # Each new owner has a slot of the old owner in the other cluster: they have a link and merged before.
        mmca_move $ta 0 1
        mmca_move $tb 2 3
        mmca_maps_read $all
        wait_for_condition 200 100 {[mmca_sum $all active_upstream_runtime_links] == 8 && [mmca_sum $all mm_cluster_synced_origins] == 8 && [mmca_sum $all mm_repair_queue] == 0} else {fail "the links of the new seeds do not come"}
        set links [mmca_sum $all active_upstream_runtime_links]
        set merges [lmap i $all {count_log_message -$i "MM merge from peer .* completed"}]
        foreach i {0 2} pass {passa passb} {
            R $i CONFIG SET primaryauth $pass
            R $i CONFIG SET requirepass $pass
            R $i CONFIG SET rreplay-pending-max-entries 5
        }
        foreach i {0 2} {R $i CLIENT KILL TYPE normal SKIPME yes}
        wait_for_condition 100 50 {[mmca_sum {0 2} active_upstream_runtime_links] == 0} else {fail "nodes 0 and 2 have links"}
        foreach i {0 2} {for {set j 0} {$j < 20} {incr j} {R $i SET "{$tag}w$i:$j" v}}
        foreach i {0 2} {
            R $i CONFIG SET primaryauth ""
            R $i CONFIG SET requirepass ""
        }
        wait_for_condition 200 10 {[mmca_sum $all active_upstream_runtime_links] == $links} else {fail "the links do not come back"}
        foreach from {0 2} to {1 3} {R $from CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R $to CLUSTER MYID]}
        foreach i {1 3} {
            wait_for_condition 100 20 {[mmca_slot_owners $i $slot] == [srv -$i port]} else {fail "the slot did not move to node $i"}
        }
        assert_equal $merges [lmap i $all {count_log_message -$i "MM merge from peer .* completed"}]
        assert {[R 1 CLUSTER COUNTKEYSINSLOT $slot] < 40 && [R 3 CLUSTER COUNTKEYSINSLOT $slot] < 40}
        foreach i {0 2} {R $i CONFIG SET rreplay-pending-max-entries 0}
        wait_for_condition 400 100 {[R 1 CLUSTER COUNTKEYSINSLOT $slot] == 40 && [R 3 CLUSTER COUNTKEYSINSLOT $slot] == 40} else {
            fail "the lost writes did not come: nodes 1 and 3 have [R 1 CLUSTER COUNTKEYSINSLOT $slot] and [R 3 CLUSTER COUNTKEYSINSLOT $slot] of 40 keys"
        }
        mmca_converged {0 1} {2 3}
    }
}

# R1 gets a write of an origin that no other node knows, and loses its proof table: it starts from an AOF after kill -9, so
# its base is new. R2 merges from R1. R0 deleted the keys and has all writes that it can see in the clocks of R2, but it
# did not merge from R1 after that base. So it cannot know that write, and no key of R2 is a delete.
# The write comes after the links are cut: the GC floor of R2, which follows the acks of its peers, stays below its clock.
mm_start_clusters {{1 0} {1 0} {1 0}} {tags {"repl external:skip cluster"}} {
    test "MM cluster away: a key stays if a third cluster can have a write of an unknown origin in it" {
        R 1 CONFIG SET multi-master-no-forward yes
        foreach i {0 1 2} {R $i CONFIG SET multi-master-ops-keep-memory 0}
        R 0 SET "{x}n" 10
        mmca_three_fill
        mmca_groups {passa passb passc}
        set peer [valkey [srv -1 host] [srv -1 port] 0 $::tls]
        $peer auth passb
        $peer replconf capa rreplay-peer uuid [string repeat e 40]
        set t [clock microseconds]
        mm_peer_rreplay $peer [string repeat e 40] 0 1 $t MMOP "{x}n" $t [string repeat e 40] INCRBY 5
        $peer close
        assert_equal {10 15 10} [lmap i {0 1 2} {R $i GET "{x}n"}]
        after 1100
        assert_lessthan [s -2 mm_ops_gc_floor] $t
        foreach k [concat [R 0 KEYS *old:*] [list "{x}n"]] {R 0 DEL $k}
        mmca_pad {0 1 2}
        mmca_gc 0
        foreach i {1 2} {R $i CONFIG SET mvcc-tombstone-max-age 2}
        wait_for_condition 100 100 {[s -1 mm_ops_entries] == 0} else {fail "R1 keeps the log of the write"}
        R 1 CONFIG SET appendonly yes
        waitForBgrewriteaof [srv -1 client]
        foreach o {primaryauth requirepass} {R 1 CONFIG SET $o ""}
        R 1 CONFIG REWRITE
        exec kill -9 [srv -1 pid]
        wait_for_condition 50 100 {![process_is_alive [srv -1 pid]]} else {fail "R1 does not stop"}
        restart_server -1 true false
        wait_for_condition 100 100 {[string match "*cluster_state:ok*" [R 1 CLUSTER INFO]]} else {fail "the cluster of R1 is down"}
        assert_equal 15 [R 1 GET "{x}n"]
        assert_morethan [s -1 mm_cluster_known_base] 0
        mmca_groups {passa passb passb}
        wait_for_condition 100 100 {[mmca_sum 1 mm_cluster_synced_origins] == 1} else {fail "R1 does not merge from R2"}
        mmca_groups {passa passb passc}
        mmca_pad 1
        mmca_groups {passa passb passb}
        wait_for_condition 300 100 {[R 2 GET "{x}n"] == 15 && [mmca_sum {1 2} mm_repair_queue] == 0} else {fail "R1 and R2 have [R 1 GET "{x}n"] and [R 2 GET "{x}n"]"}
        mmca_groups {passa passb passa}
        wait_for_condition 300 100 {[mmca_count 0 *old:*] == 40 && [mmca_equal 0 2]} else {fail "R0 has [mmca_count 0 *old:*] keys, R2 has [mmca_count 2 *old:*]"}
        mmca_groups {passa passa passa}
        wait_for_condition 300 100 {[mmca_sum {0 1 2} mm_repair_queue] == 0 && [mmca_equal 0 1] && [mmca_equal 1 2]} else {fail "no convergence"}
        assert_equal {40 40 40} [lmap i {0 1 2} {mmca_count $i *old:*}]
        assert_equal {15 15 15} [lmap i {0 1 2} {R $i GET "{x}n"}]
    }
}

mm_start_two_clusters 2 1 2 1 {tags {"repl external:skip cluster"}} {
    set A {0 1}
    set B {3 4}
    foreach i {0 1 2 3 4 5} {
        R $i CONFIG SET repl-ping-replica-period 1
        R $i CONFIG SET mm-hold-tombstones no
        R $i CONFIG REWRITE
    }

    test "MM cluster away: the packed records of a forced GC have their state after a restart, a full sync of a replica, a slot export and the merge" {
        lassign [mmca_tags 3 2] tagr tagm
        set tag1 [lindex [mmca_tags 4 1] 0]
        set ktags [list $tagr $tagm $tag1]
        set as {0 0 1}
        foreach tag $ktags n $as {
            for {set i 0} {$i < 5} {incr i} {
                R $n HSET "{$tag}pk:h$i" o1 v o2 v k1 v
                R $n SADD "{$tag}pk:s$i" o1 o2 k1
                R $n ZADD "{$tag}pk:z$i" 1 o1 1 o2 1 k1
            }
        }
        wait_for_condition 100 100 {[mmca_equal $A $B]} else {fail "the keys did not reach cluster B"}
        mmca_wait_claimed $A $B
        R 4 CONFIG SET appendonly no
        R 4 CONFIG REWRITE
        mmca_cut {0 1 2} {3 4 5}
        foreach tag $ktags n $as b {3 3 4} {
            for {set i 0} {$i < 5} {incr i} {
                R $n HDEL "{$tag}pk:h$i" o1 o2
                R $n SREM "{$tag}pk:s$i" o1 o2
                R $n ZREM "{$tag}pk:z$i" o1 o2
                R $b HSET "{$tag}pk:h$i" n1 v
                R $b SADD "{$tag}pk:s$i" n1
                R $b ZADD "{$tag}pk:z$i" 1 n1
            }
        }
        mmca_pad [concat {0 1} $B]
        mmca_gc {0 1}
        foreach i $B {R $i CONFIG SET mvcc-tombstone-max-age 2}
        foreach i $B want {30 15} {
            wait_for_condition 100 100 {[s -$i mvcc_element_clocks] <= 1 && [s -$i mvcc_element_records_packed] == $want && [s -$i mvcc_element_records] == $want} else {
                fail "node $i has [s -$i mvcc_element_clocks] element clocks and [s -$i mvcc_element_records] records, packed [s -$i mvcc_element_records_packed]"
            }
            assert {[s -$i mvcc_element_record_bytes] < 200 * $want}
            R $i DEBUG MM-TOMBSTONE-CHECK
        }

        # A restart of node 4 from its RDB. Its config file has no password, and the links of cluster A send one: they fail.
        set bytes [s -4 mvcc_element_record_bytes]
        restart_server -4 true false 1 save
        R 4 CONFIG SET primaryauth passb
        R 4 CONFIG SET requirepass passb
        wait_for_condition 200 100 {[CI 4 cluster_state] eq "ok"} else {fail "cluster B is not ok after the restart"}
        assert_equal [list 15 15 $bytes] [list [s -4 mvcc_element_records_packed] [s -4 mvcc_element_records] [s -4 mvcc_element_record_bytes]]

        # A full sync of node 5, the plain replica of node 3.
        set syncs [s -3 sync_full]
        R 3 DEBUG CHANGE-REPL-ID
        R 3 CLIENT KILL TYPE replica
        wait_for_condition 200 100 {[s -3 sync_full] > $syncs && [s -5 master_link_status] eq {up} && [s -5 mvcc_element_records_packed] == 30} else {
            fail "node 5 has [s -5 mvcc_element_records_packed] packed records after [expr {[s -3 sync_full] - $syncs}] full syncs"
        }
        assert_equal [s -3 mvcc_element_record_bytes] [s -5 mvcc_element_record_bytes]

        # The export of a slot with packed records from node 3 to node 4.
        set slot [R 3 CLUSTER KEYSLOT "{$tagm}"]
        set bytes [mmca_sum $B mvcc_element_record_bytes]
        R 3 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 4 CLUSTER MYID]
        wait_for_condition 200 50 {[R 4 CLUSTER COUNTKEYSINSLOT $slot] == 15 && [R 3 CLUSTER COUNTKEYSINSLOT $slot] == 0} else {
            fail "slot $slot did not move"
        }
        wait_for_condition 100 100 {[s -4 mvcc_element_records_packed] == 30 && [s -3 mvcc_element_records_packed] == 15 && [s -5 mvcc_element_records_packed] == 15} else {
            fail "packed records after the move: [lmap i {3 4 5} {s -$i mvcc_element_records_packed}]"
        }
        assert_equal [list $bytes [s -3 mvcc_element_record_bytes]] [list [mmca_sum $B mvcc_element_record_bytes] [s -5 mvcc_element_record_bytes]]
        foreach i {3 4 5} {R $i DEBUG MM-TOMBSTONE-CHECK}

        # The SREM of cluster A has the clock of the add that it removed, and the record has it rounded up to 1 ms. So the clocks
        # do not tell that the members of the sets are removed: the table of node 3 for the slot that moved to node 4 tells it.
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        set bad {}
        foreach nodes [list $as {3 4 4}] {
            foreach tag $ktags n $nodes {
                for {set i 0} {$i < 5} {incr i} {
                    foreach {t got} [list h [lsort [R $n HKEYS "{$tag}pk:h$i"]] s [lsort [R $n SMEMBERS "{$tag}pk:s$i"]] z [lsort [R $n ZRANGE "{$tag}pk:z$i" 0 -1]]] {
                        if {$got ne {k1 n1}} {lappend bad "node $n $tag $t$i has $got"}
                    }
                }
            }
        }
        assert_equal {} $bad
        foreach i {0 1 2 3 4 5} {
            wait_for_condition 100 100 {[s -$i mvcc_element_records] == 0 && [s -$i mvcc_element_records_packed] == 0} else {fail "node $i has [s -$i mvcc_element_records] records"}
        }
        wait_for_condition 100 100 {[R 5 DEBUG DIGEST] eq [R 3 DEBUG DIGEST] && [s -5 mm_digest] eq [s -3 mm_digest]} else {
            fail "a replica does not have the data of its primary"
        }
    }
}

# R2 is a new cluster with writes that R0 and R1 do not know, and the GC floor of R0 and R1 is above these writes. R2 adds its peers first and
# writes again, so R0 and R1 get a newer write of R2 before they merge from it. Each write of R2 then applies one time.
mm_start_cluster_chain {{1 0} {1 0} {1 0}} {{0 1}} {tags {"repl external:skip cluster"}} {
    test "MM cluster away: the writes of a new cluster from before its join apply, if the peers got a newer write of it before the merge" {
        set ports [lmap i {0 1 2} {srv -$i port}]
        foreach i {0 1 2} {R $i CONFIG SET repl-ping-replica-period 1}
        R 0 INCRBY "{x}cnt" 10
        wait_for_condition 100 100 {[R 1 GET "{x}cnt"] == 10} else {fail "R1 did not get the write"}
        R 2 INCRBY "{x}cnt" 5
        R 2 INCRBY "{x}own" 7
        set late [clock microseconds]
        after 10
        R 0 SET "{x}last" 1
        foreach i {0 1} {
            wait_for_condition 300 100 {[s -$i mm_ops_gc_floor] > $late} else {fail "the GC of R$i did not pass the writes"}
        }
        R 2 CONFIG SET multi-master-peers "127.0.0.1:[lindex $ports 0] 127.0.0.1:[lindex $ports 1]"
        wait_for_condition 100 100 {[s -2 active_upstream_runtime_links] == 2} else {fail "R2 has no links"}
        R 2 INCRBY "{x}cnt" 100
        foreach i {0 1} {
            wait_for_condition 100 100 {[R $i GET "{x}cnt"] == 110} else {fail "R$i did not get the newer write"}
        }
        R 0 CONFIG SET multi-master-peers "127.0.0.1:[lindex $ports 1] 127.0.0.1:[lindex $ports 2]"
        R 1 CONFIG SET multi-master-peers "127.0.0.1:[lindex $ports 0] 127.0.0.1:[lindex $ports 2]"
        wait_for_condition 300 100 {[lsort -unique [lmap i {0 1 2} {R $i MGET "{x}cnt" "{x}own" "{x}last"}]] eq {{115 7 1}}} else {
            fail "no convergence: [lmap i {0 1 2} {R $i MGET "{x}cnt" "{x}own" "{x}last"}]"
        }
        after 2000
        foreach i {0 1 2} {assert_equal {115 7} [R $i MGET "{x}cnt" "{x}own"]}
    }
}

# The number of merges that the nodes asked for because slots moved while frames could be lost.
proc mmca_move_merges {idxs} {
    set n 0
    foreach i $idxs {incr n [count_log_message -$i "moved to node .* while frames could be lost"]}
    return $n
}

# The same layout as the first pair. Before the cut, the nodes that get the slots have links or merges with the nodes of the
# other cluster, so the new owners are no first contact. The repair after a divergence is off: it would hide a lost write.
mm_start_two_clusters 2 1 2 1 {tags {"repl external:skip cluster"}} {
    test "MM cluster away: the frames that the old owner of a slot lost come from the new owner, also if the nodes merged before" {
        set A {0 1}
        set B {3 4}
        foreach i {0 1 2 3 4 5} {
            R $i CONFIG SET repl-ping-replica-period 1
            R $i CONFIG SET mm-hold-tombstones no
            R $i CONFIG SET mm-divergence-repair no
        }
        lassign [mmca_tags 0 5] stay ta tb tc td
        # The slot of tc stays on R4, so R0 and R4 have a link. The slot of ta goes to R1 and back: R1 and R3 merged, without a link now.
        mmca_move $tc 3 4
        mmca_move $ta 0 1
        wait_for_condition 200 100 {[mmca_sum $A mm_cluster_synced_origins] == 4 && [mmca_sum $B mm_cluster_synced_origins] == 4} else {
            fail "the new links did not merge"
        }
        mmca_move $ta 1 0
        wait_for_condition 200 100 {[mmca_sum {0 1 3 4} active_upstream_runtime_links] == 6} else {fail "the links do not fit the slots"}
        mmca_fill m [list $stay $ta $tb] $A $B {0 0 0} {3 3 3}
        # A move while no frame is lost asks for no merge.
        mmca_maps_read {0 1 3 4}
        set merges [mmca_move_merges {0 1 3 4}]
        mmca_move $td 3 4
        mmca_maps_read {0 1 3 4}
        assert_equal $merges [mmca_move_merges {0 1 3 4}]

        mmca_cut {0 1 2} {3 4 5}
        foreach tag [list $ta $tb] {
            for {set i 0} {$i < 10} {incr i} {
                R 0 SET "{$tag}a:$i" a
                R 3 SET "{$tag}b:$i" b
            }
        }
        mmca_move $ta 0 1
        mmca_move $tb 3 4
        mmca_delete m [list $stay $ta $tb] {0 1 0}
        mmca_pad [concat $A $B]
        mmca_gc $A
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        foreach c [list $A $B] {
            assert_equal {20 20} [list [mmca_count $c "{$ta}\[ab\]:*"] [mmca_count $c "{$tb}\[ab\]:*"]]
            assert_equal {0 50 0 30} [list [mmca_count $c "{$stay}m:old*"] [mmca_count $c "{$ta}m:old*"] [mmca_count $c "{$tb}m:old*"] [mmca_count $c *m:keep:*]]
        }
        assert {[mmca_move_merges {0 1 3 4}] > $merges}
    }

    test "MM cluster away: the same after a clean restart of all primaries between the move of the slots and the return of the links" {
        set both {}
        foreach tag [mmca_tags 0 20] {
            if {[mmca_slot_owners 3 [R 3 CLUSTER KEYSLOT "{$tag}"]] == [srv -3 port] && $tag ne $stay} {lappend both $tag}
        }
        lassign $both tb ta
        # Cluster B starts from the AOF with the mark of a clean shutdown, cluster A from the RDB.
        foreach i $B {
            R $i CONFIG SET appendonly yes
            waitForBgrewriteaof [srv -$i client]
        }
        # A restart reads the config without the passwords of the cut.
        foreach i {0 1 3 4} {R $i CONFIG REWRITE}
        mmca_cut {0 1 2} {3 4 5}
        foreach tag [list $ta $tb] {
            for {set i 0} {$i < 10} {incr i} {
                R 0 SET "{$tag}c:$i" c
                R 3 SET "{$tag}d:$i" d
            }
        }
        mmca_move $ta 0 1
        mmca_move $tb 3 4
        mmca_pad [concat $A $B]
        foreach i {0 1 3 4} pass {passa passa passb passb} {
            restart_server -$i true false 1 save
            R $i CONFIG SET primaryauth $pass
            R $i CONFIG SET requirepass $pass
            wait_for_condition 200 50 {[CI $i cluster_state] eq "ok"} else {fail "the cluster of node $i is not ok"}
            assert_equal 0 [s -$i mm_restart_repair]
            assert_equal [expr {$i in $B}] [count_log_message -$i "the AOF ends with the mark of a clean shutdown .*:"]
            assert_equal 1 [count_log_message -$i "the owners of the slots of this node at the last clean shutdown are loaded"]
        }
        assert_equal 0 [mmca_sum {0 1 3 4} active_upstream_runtime_links]
        mmca_heal {0 1 2} {3 4 5}
        mmca_converged $A $B
        foreach c [list $A $B] {
            assert_equal {20 20} [list [mmca_count $c "{$ta}\[cd\]:*"] [mmca_count $c "{$tb}\[cd\]:*"]]
        }

        # A restart without a move asks for no merge.
        mmca_maps_read {0 1 3 4}
        set merges [mmca_move_merges {0 1 3 4}]
        # A merge with changes needs an AOF rewrite before the next mark.
        R 4 BGREWRITEAOF
        waitForBgrewriteaof [srv -4 client]
        foreach i {0 4} {restart_server -$i true false 1 save}
        wait_for_condition 200 100 {[mmca_sum {0 1 3 4} active_upstream_runtime_links] == 8} else {fail "the links are not up after the restart"}
        assert_equal {0 0} [list [s 0 mm_restart_repair] [s -4 mm_restart_repair]]
        mmca_maps_read {0 4}
        assert_equal $merges [mmca_move_merges {0 1 3 4}]
    }
}
