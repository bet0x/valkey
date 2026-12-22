# Multi-master relay between clusters in a chain (008 C14). See val-specs/specs/008-cluster-mode.md.

proc mm_relay_origin_id {idx} {
    return [getInfoProperty [R $idx INFO multimaster] mm_origin_id]
}

# Return the value of a field of the progress of origin on node idx (INFO mm_origin_N), or {} if there is none.
proc mm_relay_origin_field {idx origin field} {
    foreach line [split [R $idx INFO replication multimaster] "\r\n"] {
        if {[regexp "^mm_origin_\[0-9\]+:id=$origin,(?:.*,)?$field=(\[^,\]+)" $line -> value]} { return $value }
    }
    return {}
}

proc mm_relay_rreplay_calls {idx} {
    if {[regexp {cmdstat_rreplay:calls=(\d+)} [R $idx INFO commandstats] -> calls]} { return $calls }
    return 0
}

proc mm_relay_sum {nodes field} {
    set sum 0
    foreach i $nodes { incr sum [s -$i $field] }
    return $sum
}

# Return 1 if each node has a clock only for its keys (no tombstones).
proc mm_relay_no_tombstones {nodes} {
    foreach i $nodes {
        if {[getInfoProperty [R $i INFO replication multimaster] mvcc_key_clock_entries] != [R $i DBSIZE]} { return 0 }
    }
    return 1
}

# Return 1 if the convergence check of each link {idx peer-idx} has the state.
proc mm_relay_links_digest {links state} {
    foreach {i j} $links {
        if {[mm_relay_origin_field $i [mm_relay_origin_id $j] digest] ne $state} { return 0 }
    }
    return 1
}

# Return 1 if no merge runs or waits on the nodes, and no restart repair runs.
proc mm_relay_merges_done {nodes} {
    foreach i $nodes {
        set info [R $i INFO replication multimaster]
        if {[getInfoProperty $info mm_repair_queue] != 0 || [getInfoProperty $info mm_cluster_merge] ne "none"} { return 0 }
        if {[getInfoProperty $info mm_restart_repair] != 0} { return 0 }
    }
    return 1
}

# Return a hash tag of a slot that node idx owns and in which node other has no keys.
proc mm_relay_own_tag {idx other} {
    for {set i 0} {$i < 1000} {incr i} {
        set tag "{mmown$i}"
        if {[catch {R $idx EXISTS $tag}]} continue
        if {[R $other CLUSTER COUNTKEYSINSLOT [R $idx CLUSTER KEYSLOT $tag]] == 0} { return $tag }
    }
    fail "node $idx owns no slot"
}

# Return a field of the line of the peer cluster with the seed port on node idx (INFO mm_cluster_peerN), or {}.
proc mm_relay_peer_field {idx port field} {
    foreach line [split [R $idx INFO multimaster] "\r\n"] {
        if {[regexp "^mm_cluster_peer\[0-9\]+:seed=\[^,\]*:$port,(?:.*,)?$field=(\[^,\]+)" $line -> value]} { return $value }
    }
    return {}
}

# Delete the slot of tag on node 2 (the only primary of C), and wait until node 1 knows no owner of it in C.
proc mm_relay_slot_without_owner {tag} {
    R 2 CLUSTER DELSLOTS [R 1 CLUSTER KEYSLOT $tag]
    wait_for_condition 100 100 {[mm_relay_peer_field 1 [srv -2 port] slots] == 16383} else {
        fail "B did not read the map of C without the slot of $tag"
    }
}

# A chain of clusters: A (R0), B (R1 and R2, R3 a replica of R1) and C (R4). A and C have no link: cluster B relays.
# At the start only B and C are linked.
set layouts {{1 0} {2 1} {1 0}}
mm_start_cluster_chain $layouts {{1 2}} {tags {"repl external:skip cluster"}} {
    foreach i {0 1 2 3 4} {
        R $i CONFIG SET multi-master-peers-map-interval 1
        R $i CONFIG SET mm-divergence-confirm-time 1
    }
    set cb [valkey_cluster 127.0.0.1:[srv -1 port]]

    test "MM cluster relay: the data of a cluster from before its first link reaches the far end of a chain (merge push)" {
        for {set i 0} {$i < 100} {incr i} { R 0 SET "old:$i" "o$i" }
        mm_cluster_chain_connect $layouts {{0 1} {1 2}}
        wait_for_condition 200 100 {
            [mm_cluster_has_keys $cb old: o 100] && [R 4 DBSIZE] == 100 && [R 4 GET old:99] eq "o99"
        } else {
            fail "the data of cluster A did not reach cluster C: [R 4 INFO replication multimaster]"
        }
        assert_morethan [mm_relay_sum {1 2} mm_cluster_relay_pushes] 0
        assert_equal 0 [s 0 mm_cluster_relay_pushes]
        wait_for_condition 200 100 {
            [mm_relay_merges_done {0 1 2 4}]
        } else {
            fail "the merges did not complete"
        }
    }

    test "MM cluster relay: writes on each end of a chain reach the other end once, and no frame goes back" {
        set calls0 [mm_relay_rreplay_calls 0]
        set calls4 [mm_relay_rreplay_calls 4]
        foreach i {0 4} { set dropped($i) [expr {[s -$i rreplay_progress_dropped] + [s -$i rreplay_range_dropped]}] }
        for {set i 0} {$i < 100} {incr i} {
            R 0 SET "a:$i" "va$i"
            R 4 SET "c:$i" "vc$i"
        }
        wait_for_condition 200 100 {
            [R 4 GET a:99] eq "va99" && [R 0 GET c:99] eq "vc99" && [mm_cluster_has_keys $cb a: va 100] &&
            [mm_cluster_has_keys $cb c: vc 100]
        } else {
            fail "the writes did not reach the other end of the chain"
        }
        for {set i 0} {$i < 100} {incr i} {
            assert_equal "va$i" [R 4 GET "a:$i"]
            assert_equal "vc$i" [R 0 GET "c:$i"]
        }
        assert_equal [R 0 DEBUG DIGEST] [R 4 DEBUG DIGEST]
        assert_morethan [mm_relay_sum {1 2} mm_cluster_relayed_frames] 0
        assert_equal 0 [s 0 mm_cluster_relayed_frames]
        assert_equal 0 [s -4 mm_cluster_relayed_frames]
        after 1000
        assert_equal 100 [expr {[mm_relay_rreplay_calls 0] - $calls0}]
        assert_equal 100 [expr {[mm_relay_rreplay_calls 4] - $calls4}]
        foreach i {0 4} { assert_equal $dropped($i) [expr {[s -$i rreplay_progress_dropped] + [s -$i rreplay_range_dropped]}] }
    }

    test "MM cluster relay: an origin that comes by relay has a progress, and the GC by progress removes its tombstones" {
        set a [mm_relay_origin_id 0]
        set c [mm_relay_origin_id 4]
        wait_for_condition 100 100 {
            [mm_relay_origin_field 4 $a relay_synced] == 1 && [mm_relay_origin_field 0 $c relay_synced] == 1 &&
            [s -4 mm_origin_closed] == 1 && [s 0 mm_origin_closed] == 1
        } else {
            fail "the relayed origins are not synced: [R 4 INFO replication multimaster]"
        }
        assert_equal 0 [mm_relay_origin_field 4 $a direct]
        assert_morethan [mm_relay_origin_field 4 $a relays] 0
        assert_equal 1 [s -4 mm_cluster_relayed_origins]
        assert_equal 1 [s 0 mm_cluster_relayed_origins]
        set before [mm_relay_origin_field 4 $a clock]
        assert_morethan $before 0
        for {set i 0} {$i < 20} {incr i} {
            R 0 DEL "a:$i"
            R 4 DEL "c:$i"
        }
        wait_for_condition 100 100 {
            [R 4 EXISTS a:19] == 0 && [R 0 EXISTS c:19] == 0 && [mm_relay_origin_field 4 $a clock] > $before
        } else {
            fail "the deletes did not reach the other end"
        }
        wait_for_condition 200 100 {
            [mm_relay_no_tombstones {0 1 2 4}]
        } else {
            fail "the tombstones are still there: [R 4 INFO replication multimaster]"
        }
        assert_equal [R 0 DEBUG DIGEST] [R 4 DEBUG DIGEST]
    }

    test "MM cluster relay: the convergence check of each link of a chain is match" {
        wait_for_condition 100 100 {
            [mm_relay_links_digest {0 1 1 0 0 2 2 0 1 4 4 1 2 4 4 2} match]
        } else {
            fail "the convergence check is not match on each link: [R 1 INFO replication multimaster]"
        }
        foreach i {0 1 2 4} { assert_equal 0 [s -$i mm_divergence_detected] }
    }

    test "MM cluster relay: a Pub/Sub message of one end of a chain reaches the other end once" {
        set sub [valkey_deferring_client -4]
        $sub SUBSCRIBE relaynews
        $sub read
        set ch [mm_key_in_slot rch: 9000]
        set ssub [valkey_deferring_client]
        $ssub SSUBSCRIBE $ch
        $ssub read
        set r4 [s -4 mm_publish_received]
        set r0 [s 0 mm_publish_received]
        R 0 PUBLISH relaynews m1
        R 0 PUBLISH relaynews m2
        R 4 SPUBLISH $ch s1
        wait_for_condition 100 50 {
            [s -4 mm_publish_received] == $r4 + 2 && [s 0 mm_publish_received] == $r0 + 1
        } else {
            fail "the messages did not reach the other end of the chain"
        }
        assert_equal {message relaynews m1} [$sub read]
        assert_equal {message relaynews m2} [$sub read]
        assert_equal [list smessage $ch s1] [$ssub read]
        after 500
        assert_equal [expr {$r4 + 2}] [s -4 mm_publish_received]
        assert_equal [expr {$r0 + 1}] [s 0 mm_publish_received]
        assert_morethan [mm_relay_sum {1 2} mm_cluster_relayed_messages] 0
        $sub close
        $ssub close
    }

    test "MM cluster relay: after a failover of a primary of the middle cluster, the new primary relays" {
        R 3 CLUSTER FAILOVER
        wait_for_condition 100 100 {
            [lindex [R 3 ROLE] 0] eq "master" && [s -3 multi_master] == 1 && [lindex [R 1 ROLE] 0] eq "slave"
        } else {
            fail "the failover did not complete"
        }
        wait_for_condition 200 100 {
            [mm_cluster_peers_ready 3 1] && [mm_cluster_peers_ready 0 1] && [mm_cluster_peers_ready 4 1]
        } else {
            fail "the new primary has no links to the peer clusters"
        }
        set k0 [mm_key_in_slot fa: 100]
        for {set i 0} {$i < 50} {incr i} {
            R 0 SET "{$k0}:a:$i" "fa$i"
            R 4 SET "{$k0}:c:$i" "fc$i"
        }
        wait_for_condition 200 100 {
            [R 4 GET "{$k0}:a:49"] eq "fa49" && [R 0 GET "{$k0}:c:49"] eq "fc49"
        } else {
            fail "the writes did not pass the new primary of the middle cluster"
        }
        assert_morethan [s -3 mm_cluster_relayed_frames] 0
        wait_for_condition 200 100 {
            [R 0 DEBUG DIGEST] eq [R 4 DEBUG DIGEST]
        } else {
            fail "the ends of the chain have different data after the failover"
        }
    }

    test "MM cluster relay: after a restart of a node of the middle cluster, its saved queue sends the relayed writes" {
        R 4 CONFIG REWRITE
        R 2 CONFIG REWRITE
        wait_for_condition 200 100 {
            [mm_relay_merges_done {0 2 3 4}]
        } else {
            fail "a merge or a repair does not complete"
        }
        catch {R 4 SHUTDOWN SAVE}
        wait_for_condition 100 100 {
            [s -2 active_upstream_runtime_links] == 1
        } else {
            fail "the link to the stopped node is still up"
        }
        set tag [mm_key_in_slot rq: 9000]
        for {set i 0} {$i < 20} {incr i} { R 0 SET "{$tag}:$i" "rq$i" }
        wait_for_condition 100 50 {
            [R 2 GET "{$tag}:19"] eq "rq19"
        } else {
            fail "the writes of cluster A did not reach the middle node"
        }
        catch {R 2 SHUTDOWN SAVE}
        restart_server -2 true false
        verify_log_message -2 "*not loaded from the last save before a shutdown*" 1
        restart_server -4 true false
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 1 3] && [mm_cluster_consistent 4 1]
        } else {
            fail "the clusters are not ok after the restart"
        }
        wait_for_condition 300 100 {
            [R 4 GET "{$tag}:0"] eq "rq0" && [R 4 GET "{$tag}:19"] eq "rq19"
        } else {
            fail "the far end did not get the relayed writes of the saved queue: [R 2 INFO replication multimaster]"
        }
        assert_equal 0 [s -2 mm_restart_repair]
        assert_equal 0 [s -4 mm_restart_repair]
    }

    test "MM cluster relay: after a crash of a node of the middle cluster, the far end gets the relayed writes that were in its lost queue" {
        set mid 2
        R $mid CONFIG SET appendonly yes
        R $mid CONFIG SET appendfsync always
        waitForBgrewriteaof [srv -$mid client]
        R $mid CONFIG REWRITE
        R 4 CONFIG REWRITE
        wait_for_condition 200 100 {
            [mm_relay_merges_done {0 2 3 4}]
        } else {
            fail "a merge or a repair does not complete"
        }
        catch {R 4 SHUTDOWN SAVE}
        wait_for_condition 100 100 {
            [s -$mid active_upstream_runtime_links] == 1
        } else {
            fail "the link to the stopped node is still up"
        }
        set tag [mm_key_in_slot cr: 9000]
        for {set i 0} {$i < 20} {incr i} { R 0 SET "{$tag}:$i" "cr$i" }
        wait_for_condition 100 50 {
            [R $mid GET "{$tag}:19"] eq "cr19"
        } else {
            fail "the writes of cluster A did not reach the middle node"
        }
        exec kill -9 [srv -$mid pid]
        restart_server -$mid true false
        verify_log_message -$mid "*not loaded from the last save before a shutdown*" 0
        restart_server -4 true false
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 1 3] && [mm_cluster_consistent 4 1]
        } else {
            fail "the clusters are not ok after the restart"
        }
        wait_for_condition 300 100 {
            [R 4 GET "{$tag}:0"] eq "cr0" && [R 4 GET "{$tag}:19"] eq "cr19"
        } else {
            fail "the far end did not get the relayed writes of the lost queue: [R 4 INFO replication multimaster]"
        }
        wait_for_condition 300 100 {
            [s -$mid mm_restart_repair] == 0 && [R 0 DEBUG DIGEST] eq [R 4 DEBUG DIGEST]
        } else {
            fail "the restart repair did not complete: [R $mid INFO replication multimaster]"
        }
        for {set i 0} {$i < 20} {incr i} {
            R 0 SET "{$tag}:a:$i" "ca$i"
            R 4 SET "{$tag}:c:$i" "cc$i"
        }
        wait_for_condition 200 100 {
            [R 4 GET "{$tag}:a:19"] eq "ca19" && [R 0 GET "{$tag}:c:19"] eq "cc19"
        } else {
            fail "the restarted middle node does not relay"
        }
        R $mid CONFIG SET appendonly no
    }

    $cb close
}

# A full mesh of clusters A (R0), B (R1) and C (R2) becomes a chain A - B - C. C holds the frames of A (CLIENT PAUSE
# WRITE) when A and C remove each other from multi-master-peers: these frames of A go with the links of A to C. B now
# relays A to C, and C must get the lost writes from B (a merge push) with no divergence.
mm_start_cluster_chain {{1 0} {1 0} {1 0}} {{0 1} {1 2} {0 2}} {tags {"repl external:skip cluster"}} {
    foreach i {0 1 2} {
        R $i CONFIG SET multi-master-peers-map-interval 1
        R $i CONFIG SET mm-divergence-confirm-time 1
    }

    test "MM cluster relay: when a full mesh becomes a chain, the writes that waited for the removed cluster reach it with no divergence" {
        wait_for_condition 100 100 {
            [s -1 mm_cluster_relay_records] >= 3 && [s 0 mm_cluster_relay_records] >= 3 && [s -2 mm_cluster_relay_records] >= 3
        } else {
            fail "the relay records are not known"
        }
        for {set i 0} {$i < 20} {incr i} { R 0 SET "base:$i" "b$i" }
        wait_for_condition 100 100 {
            [R 2 GET base:19] eq "b19" && [R 1 GET base:19] eq "b19"
        } else {
            fail "the writes of A did not reach B and C"
        }
        foreach i {0 1 2} { set detected($i) [s -$i mm_divergence_detected] }
        set pushes [s -1 mm_cluster_relay_pushes]
        R 2 CLIENT PAUSE 60000 WRITE
        for {set i 0} {$i < 50} {incr i} { R 0 SET "lost:$i" "l$i" }
        wait_for_condition 100 100 {
            [R 1 GET lost:49] eq "l49"
        } else {
            fail "the writes of A did not reach B"
        }
        # Only A and C change their peers: B keeps both.
        R 0 CONFIG SET multi-master-peers "127.0.0.1:[srv -1 port]"
        R 2 CONFIG SET multi-master-peers "127.0.0.1:[srv -1 port]"
        R 2 CLIENT UNPAUSE
        wait_for_condition 100 100 {
            [s -1 mm_cluster_relay_pushes] >= $pushes + 2
        } else {
            fail "B did not push its data to A and C: [R 1 INFO multimaster]"
        }
        for {set i 0} {$i < 20} {incr i} { R 0 SET "after:$i" "a$i" }
        wait_for_condition 200 100 {
            [R 2 GET after:19] eq "a19" && [R 2 GET lost:0] eq "l0" && [R 2 GET lost:49] eq "l49" &&
            [R 0 DEBUG DIGEST] eq [R 2 DEBUG DIGEST] && [mm_relay_links_digest {1 2 2 1} match]
        } else {
            fail "C did not get the writes of A that waited for it: [R 2 INFO replication multimaster]"
        }
        for {set i 0} {$i < 50} {incr i} { assert_equal "l$i" [R 2 GET "lost:$i"] }
        assert_morethan [s -1 mm_cluster_relayed_frames] 0
        foreach i {0 1 2} { assert_equal $detected($i) [s -$i mm_divergence_detected] }
        # A is a relayed origin on C now, and the GC by progress of C runs.
        set a [mm_relay_origin_id 0]
        wait_for_condition 100 100 {
            [mm_relay_origin_field 2 $a direct] == 0 && [mm_relay_origin_field 2 $a relay_synced] == 1 &&
            [s -2 mm_origin_closed] == 1
        } else {
            fail "A is not a relayed origin on C: [R 2 INFO replication multimaster]"
        }
        R 2 DEL lost:0
        wait_for_condition 100 100 {
            [R 0 EXISTS lost:0] == 0 && [mm_relay_no_tombstones {0 1 2}]
        } else {
            fail "the tombstone of the delete is still there: [R 2 INFO replication multimaster]"
        }
    }
}

# Run the command on the node of the list that owns the slot of key (the other nodes reply -MOVED).
proc mm_relay_on_owner {nodes args} {
    set key [lindex $args 1]
    foreach n $nodes {
        if {![catch {R $n {*}$args} r]} { return $r }
    }
    error "no node of $nodes owns $key"
}

# Writes on the ends (pairs {node-list prefix}: the nodes of one end) reach each node of nodes, the deletes of the ends
# too, the GC by progress then removes all tombstones, and the convergence check of each link of links
# ({idx peer-idx ...}) is match. cb is a cluster client of a cluster of the chain.
proc mm_relay_chain_check {cb ends nodes links} {
    foreach {end prefix} $ends {
        for {set k 0} {$k < 100} {incr k} { mm_relay_on_owner $end SET "$prefix:$k" "v$k" }
    }
    wait_for_condition 200 100 {
        [mm_relay_chain_has $cb $ends $nodes 100]
    } else {
        fail "the writes of the ends did not reach each node: [R [lindex $nodes end] INFO replication multimaster]"
    }
    foreach {end prefix} $ends {
        for {set k 0} {$k < 20} {incr k} { mm_relay_on_owner $end DEL "$prefix:$k" }
    }
    wait_for_condition 200 100 {
        [mm_relay_chain_has $cb $ends $nodes 80] && [mm_relay_no_tombstones $nodes]
    } else {
        fail "the deletes did not reach each node, or the tombstones are still there: [R [lindex $nodes end] INFO replication multimaster]"
    }
    wait_for_condition 100 100 {
        [mm_relay_links_digest $links match]
    } else {
        fail "the convergence check of a link of the chain is not match"
    }
}

# Return 1 if the keys of each end (count keys from the last one down) are on the node that owns their slot.
proc mm_relay_chain_has {cb ends nodes count} {
    foreach {i prefix} $ends {
        for {set k [expr {100 - $count}]} {$k < 100} {incr k} {
            if {[$cb get "$prefix:$k"] ne "v$k"} { return 0 }
            foreach n $nodes {
                if {[catch {R $n GET "$prefix:$k"} v]} continue
                if {$v ne "v$k"} { return 0 }
            }
        }
        for {set k 0} {$k < 100 - $count} {incr k} {
            if {[$cb exists "$prefix:$k"]} { return 0 }
            foreach n $nodes {
                if {![catch {R $n EXISTS "$prefix:$k"} e] && $e} { return 0 }
            }
        }
    }
    return 1
}

# A standalone node S (R3, 008 C13) in the middle of a chain: cluster A (R0 and R1) - S - cluster C (R2).
mm_start_cluster_chain {{2 0} {1 0} {1 0 standalone}} {{0 2} {1 2}} {tags {"repl external:skip cluster"}} {
    foreach i {0 1 2 3} {
        R $i CONFIG SET multi-master-peers-map-interval 1
    }
    set cb [valkey_cluster 127.0.0.1:[srv 0 port]]

    test "MM cluster relay: a standalone node in the middle of a chain relays between two clusters" {
        mm_relay_chain_check $cb {{0 1} a 2 c} {0 1 2 3} {0 3 3 0 1 3 3 1 2 3 3 2}
        assert_equal 0 [R 3 EXISTS a:0]
        assert_equal "v99" [R 3 GET c:99]
        assert_equal "v99" [R 2 GET a:99]
        assert_morethan [s -3 mm_cluster_relayed_frames] 0
        foreach i {0 1 2} { assert_equal 0 [s -$i mm_cluster_relayed_frames] }
        assert_equal 2 [s -2 mm_cluster_relayed_origins]
        foreach i {0 1} { assert_equal 1 [s -$i mm_cluster_relayed_origins] }
        set a0 [mm_relay_origin_id 0]
        assert_equal 0 [mm_relay_origin_field 2 $a0 direct]
        assert_equal 1 [mm_relay_origin_field 2 $a0 relay_synced]
    }

    $cb close
}

# A standalone node S (R3) at an end of a chain: cluster A (R0) - cluster B (R1 and R2) - S.
mm_start_cluster_chain {{1 0} {2 0} {1 0 standalone}} {{0 1} {1 2}} {tags {"repl external:skip cluster"}} {
    foreach i {0 1 2 3} {
        R $i CONFIG SET multi-master-peers-map-interval 1
    }
    set cb [valkey_cluster 127.0.0.1:[srv -1 port]]

    test "MM cluster relay: a standalone node at an end of a chain gets the writes of the far cluster" {
        mm_relay_chain_check $cb {0 a 3 s} {0 1 2 3} {0 1 1 0 0 2 2 0 1 3 3 1 2 3 3 2}
        assert_equal "v99" [R 3 GET a:99]
        assert_equal "v99" [R 0 GET s:99]
        assert_morethan [mm_relay_sum {1 2} mm_cluster_relayed_frames] 0
        foreach i {0 3} { assert_equal 0 [s -$i mm_cluster_relayed_frames] }
        foreach i {0 3} { assert_equal 1 [s -$i mm_cluster_relayed_origins] }
        set a [mm_relay_origin_id 0]
        set sa [mm_relay_origin_id 3]
        assert_equal 1 [mm_relay_origin_field 3 $a relay_synced]
        assert_equal 1 [mm_relay_origin_field 0 $sa relay_synced]
    }

    $cb close
}

# A chain A (R0) - B (R1) - C (R2) of clusters of one primary. B relays the frames of A to C. The link of B to C is down
# for a short time (C refuses AUTH), and A sends 60 writes in one pipeline: the queue of B to C passed
# rreplay-pending-max-entries (40), dropped frames that it did not send, and C needed a repair merge from B. Now B stops
# the input of the link of A at 3/4 of the limit while the queue can drain (spec 007 D10 rule 24, also in cluster mode),
# and goes on when the ACKs of C bring the queue below half of the limit. The frames for a slot that has no owner in the
# map of C (CLUSTER DELSLOTS on C) wait for a map in B: they passed the limit there too, and C needed a repair merge. Now
# they hold the link of A and the client writes of B in the same way, until a map with an owner of the slot comes.
mm_start_cluster_chain {{1 0} {1 0} {1 0}} {{0 1} {1 2}} {tags {"repl external:skip cluster"}} {
    foreach i {0 1 2} {
        R $i CONFIG SET multi-master-peers-map-interval 1
    }

    test "MM cluster relay: relayed frames wait near rreplay-pending-max-entries of a link that connects again, without a drop or a repair" {
        R 0 SET ov:ready 1
        wait_for_condition 200 100 {[R 2 GET ov:ready] eq {1}} else {fail "B does not relay the writes of A to C"}
        wait_for_condition 200 100 {[mm_relay_merges_done {0 1 2}]} else {fail "the merges did not complete"}
        R 1 CONFIG SET rreplay-pending-max-entries 40
        set requests [s -1 upstream_runtime_replay_fullsync_requests]
        R 2 CONFIG SET requirepass mmrelaypass
        R 2 CLIENT KILL TYPE NORMAL SKIPME yes
        wait_for_condition 100 50 {[s -1 active_upstream_runtime_links] == 1} else {fail "the link of B to C did not stop"}
        set c [valkey_deferring_client 0]
        for {set i 0} {$i < 60} {incr i} { $c SET ov:$i v }
        wait_for_condition 100 20 {[s -1 upstream_runtime_replay_pending_frames] >= 30} else {
            fail "B did not queue the frames of A: [s -1 upstream_runtime_replay_pending_frames]"
        }
        after 200
        assert_equal 0 [s -1 upstream_runtime_replay_pending_dropped]
        assert_equal 1 [s -1 mm_flow_relay_holding]
        R 2 CONFIG SET requirepass ""
        for {set i 0} {$i < 60} {incr i} { assert_equal OK [$c read] }
        $c close
        wait_for_condition 200 50 {[R 2 GET ov:59] eq {v} && [s -1 mm_flow_relay_holding] == 0} else {
            fail "C did not get the writes of A: [R 1 INFO multimaster]"
        }
        for {set i 0} {$i < 60} {incr i} { assert_equal v [R 2 GET ov:$i] }
        assert_equal 0 [s -1 upstream_runtime_replay_pending_dropped]
        assert_equal $requests [s -1 upstream_runtime_replay_fullsync_requests]
        assert_morethan [s -1 mm_flow_relay_holds] 0
        R 1 CONFIG SET rreplay-pending-max-entries 50000
    }

    test "MM cluster relay: relayed frames for a slot without a known owner wait near rreplay-pending-max-entries, without a drop or a repair" {
        set tag [mm_relay_own_tag 1 2]
        set cport [srv -2 port]
        mm_relay_slot_without_owner $tag
        R 1 CONFIG SET rreplay-pending-max-entries 40
        set lost [s -1 mm_cluster_moved_lost]
        set holds [s -1 mm_flow_relay_holds]
        set c [valkey_deferring_client 0]
        for {set i 0} {$i < 60} {incr i} { $c SET $tag:r$i v }
        wait_for_condition 100 20 {[s -1 mm_flow_relay_holding] == 1} else {
            fail "B did not hold the link of A: [mm_relay_peer_field 1 $cport waiting_frames] frames wait, lost [s -1 mm_cluster_moved_lost]"
        }
        set waiting [mm_relay_peer_field 1 $cport waiting_frames]
        assert {$waiting >= 30 && $waiting <= 40}
        assert_equal $lost [s -1 mm_cluster_moved_lost]
        R 2 CLUSTER ADDSLOTS [R 1 CLUSTER KEYSLOT $tag]
        for {set i 0} {$i < 60} {incr i} { assert_equal OK [$c read] }
        $c close
        wait_for_condition 200 50 {[R 2 GET $tag:r59] eq {v} && [s -1 mm_flow_relay_holding] == 0} else {
            fail "C did not get the writes of A: [R 1 INFO multimaster]"
        }
        for {set i 0} {$i < 60} {incr i} { assert_equal v [R 2 GET $tag:r$i] }
        assert_equal $lost [s -1 mm_cluster_moved_lost]
        assert_morethan [s -1 mm_flow_relay_holds] $holds
        R 1 CONFIG SET rreplay-pending-max-entries 50000
    }

    test "MM cluster relay: client writes for a slot without a known owner in a peer cluster wait near rreplay-pending-max-entries, without a drop or a repair" {
        set tag [mm_relay_own_tag 1 2]
        set cport [srv -2 port]
        mm_relay_slot_without_owner $tag
        R 1 CONFIG SET rreplay-pending-max-entries 40
        set lost [s -1 mm_cluster_moved_lost]
        set postponed [s -1 mm_flow_postponed]
        set c [valkey_deferring_client -1]
        for {set i 0} {$i < 60} {incr i} { $c SET $tag:w$i v }
        wait_for_condition 100 20 {[s -1 mm_flow_holding] == 1 && [mm_relay_peer_field 1 $cport waiting_frames] >= 30} else {
            fail "B did not hold its writes: [mm_relay_peer_field 1 $cport waiting_frames] frames wait, lost [s -1 mm_cluster_moved_lost]"
        }
        after 200
        assert {[mm_relay_peer_field 1 $cport waiting_frames] <= 40}
        assert_equal $lost [s -1 mm_cluster_moved_lost]
        R 2 CLUSTER ADDSLOTS [R 1 CLUSTER KEYSLOT $tag]
        for {set i 0} {$i < 60} {incr i} { assert_equal OK [$c read] }
        $c close
        wait_for_condition 200 50 {[R 2 GET $tag:w59] eq {v}} else { fail "C did not get the writes of B: [R 1 INFO multimaster]" }
        for {set i 0} {$i < 60} {incr i} { assert_equal v [R 2 GET $tag:w$i] }
        assert_equal $lost [s -1 mm_cluster_moved_lost]
        assert_morethan [s -1 mm_flow_postponed] $postponed
        R 1 CONFIG SET rreplay-pending-max-entries 50000
    }
}

# Return the number of tombstones on node idx (key clocks of keys that are not in the data).
proc mm_relay_tombstones {idx} {
    return [expr {[getInfoProperty [R $idx INFO multimaster] mvcc_key_clock_entries] - [R $idx DBSIZE]}]
}

# Return 1 if the GC progress clock of each node is above clock.
proc mm_relay_gc_passed {nodes clock} {
    foreach i $nodes {
        if {[getInfoProperty [R $i INFO multimaster] mvcc_gc_progress_clock] <= $clock} { return 0 }
    }
    return 1
}

# A chain D (R0) - A (R1) - B (R2) - C (R3) of clusters of one primary; each node has the clock skew shim. D holds the
# frames that A relays to it (CLIENT PAUSE WRITE), so D does not have the deletes of C, while A, B and C have the
# progress of all origins past the deletes. The GC clock of B covers the progress of A, but not the progress of D: only
# the relay GC values that B sends to C have the GC clock of D. So C must keep its tombstones with wall clocks of A and
# B that are behind, and with a pause of B longer than the old 10 s limit of a relay GC value.
if {[mm_skew_shim] ne ""} {
    set ::mm_relay_gc_skew [tmpfile relay_gc_skew]
    mm_start_cluster_chain_with_clock_skew $::mm_relay_gc_skew {{1 0} {1 0} {1 0} {1 0}} {{0 1} {1 2} {2 3}} {tags {"repl external:skip cluster"}} {
        foreach i {0 1 2 3} {
            R $i CONFIG SET multi-master-peers-map-interval 1
        }

        test "MM cluster relay: a clock skew or a pause of the middle node does not let a far end remove a tombstone too early" {
            set d [mm_relay_origin_id 0]
            set c [mm_relay_origin_id 3]
            wait_for_condition 100 100 {
                [mm_relay_origin_field 3 $d relay_synced] == 1 && [mm_relay_origin_field 0 $c relay_synced] == 1
            } else {
                fail "the relayed origins are not synced: [R 3 INFO replication multimaster]"
            }
            R 3 SET "{gc}skew" v1
            R 3 SET "{gc}pause" v2
            wait_for_condition 100 100 {
                [R 0 GET "{gc}skew"] eq "v1" && [R 0 GET "{gc}pause"] eq "v2" && [mm_relay_tombstones 3] == 0
            } else {
                fail "the writes of C did not reach D"
            }
            R 0 CLIENT PAUSE 120000 WRITE

            # The wall clocks of A and B are 15 s behind the wall clock of C.
            foreach i {1 2} { mm_skew_set "$::mm_relay_gc_skew.[srv -$i pid]" -15000000 }
            R 3 DEL "{gc}skew"
            set t1 [getInfoProperty [R 3 INFO multimaster] mvcc_clock]
            wait_for_condition 100 100 {
                [mm_relay_gc_passed {2 3} $t1]
            } else {
                fail "the GC progress of B and C did not pass the delete: [R 2 INFO multimaster]"
            }
            after 3000
            assert_equal 1 [mm_relay_tombstones 3]
            foreach i {1 2} { mm_skew_set "$::mm_relay_gc_skew.[srv -$i pid]" 0 }

            # B stops for 13 s.
            R 3 DEL "{gc}pause"
            set t2 [getInfoProperty [R 3 INFO multimaster] mvcc_clock]
            wait_for_condition 100 100 {
                [mm_relay_gc_passed {2 3} $t2]
            } else {
                fail "the GC progress of B and C did not pass the delete: [R 2 INFO multimaster]"
            }
            set pid [srv -2 pid]
            pause_process $pid
            after 13000
            set left [mm_relay_tombstones 3]
            resume_process $pid
            assert_equal 2 $left

            # D gets the deletes, the keys stay deleted on all nodes, and then the GC removes the tombstones.
            R 0 CLIENT UNPAUSE
            wait_for_condition 300 100 {
                [R 0 EXISTS "{gc}skew" "{gc}pause"] == 0 && [mm_relay_no_tombstones {0 1 2 3}]
            } else {
                fail "the tombstones are still there: [R 3 INFO replication multimaster]"
            }
            foreach i {0 1 2 3} { assert_equal 0 [R $i EXISTS "{gc}skew" "{gc}pause"] }
            assert_equal [R 0 DEBUG DIGEST] [R 3 DEBUG DIGEST]
        }
    }
}
