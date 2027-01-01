# Multi-master between two clusters (multi-master-peers). See val-specs/specs/008-cluster-mode.md.

# Return the port of the owner of slot in the CLUSTER SLOTS reply of node idx (R index), or {} if no node owns it.
proc mm_slot_owner_port {idx slot} {
    foreach r [R $idx CLUSTER SLOTS] {
        if {$slot >= [lindex $r 0] && $slot <= [lindex $r 1]} { return [lindex $r 2 1] }
    }
    return ""
}

# Give slot to node idx (R index) and wait until idx and each node in nodes (R index) show idx as its owner.
# The node bumps its config epoch before it takes the slot: a gossip of the old owner with a higher epoch cannot take the slot back. If the node does not own the slot, it takes it again.
proc mm_take_slot {idx slot nodes} {
    set port [srv -$idx port]
    mm_claim_slot $idx $slot
    wait_for_condition 100 50 {
        [mm_slot_taken $idx $slot $port $nodes]
    } else {
        fail "node $idx did not get slot $slot: the owner is [mm_slot_owner_port $idx $slot] on node $idx"
    }
}

proc mm_claim_slot {idx slot} {
    R $idx CLUSTER BUMPEPOCH
    R $idx CLUSTER SETSLOT $slot NODE [R $idx CLUSTER MYID]
}

# Return 1 if node idx and each node in nodes show the owner port of slot. Make node idx take the slot again if it does not own it.
proc mm_slot_taken {idx slot port nodes} {
    if {[mm_slot_owner_port $idx $slot] != $port} {
        mm_claim_slot $idx $slot
        return 0
    }
    foreach n $nodes {
        if {[mm_slot_owner_port $n $slot] != $port} { return 0 }
    }
    return 1
}

# Return the calls of command cmd in INFO commandstats of node idx, or 0.
proc mm_cmdstat_calls {idx cmd} {
    if {[regexp "cmdstat_$cmd:calls=(\\d+)" [R $idx info commandstats] -> calls]} { return $calls }
    return 0
}

# Return {tag slot} for a hash tag whose slot node idx owns, and that is not in skip.
proc mm_tag_on {idx {skip {}}} {
    set port [srv -$idx port]
    for {set t 0} {$t < 2000} {incr t} {
        set slot [R $idx CLUSTER KEYSLOT "{t$t}"]
        if {$slot in $skip} continue
        foreach r [R $idx CLUSTER SLOTS] {
            if {$slot >= [lindex $r 0] && $slot <= [lindex $r 1] && [lindex $r 2 1] == $port} { return [list "t$t" $slot] }
        }
    }
    fail "no hash tag on node $idx"
}

# Return the origin ID of node idx (R index).
proc mm_origin_id_of {idx} {
    return [getInfoProperty [R $idx INFO multimaster] mm_origin_id]
}

# Return the progress clock of origin on node idx (R index), or {} if node idx has no progress for origin.
proc mm_origin_clock {idx origin} {
    foreach line [split [R $idx INFO replication multimaster] "\r\n"] {
        if {[regexp "^mm_origin_\[0-9\]+:id=$origin,.*,clock=(\[0-9\]+)," $line -> clock]} { return $clock }
    }
    return {}
}

# The origin IDs in the progress table of node idx (INFO multimaster mm_origin_N).
proc mm_origin_ids {idx} {
    set ids {}
    foreach {- id} [regexp -all -inline {mm_origin_[0-9]+:id=([0-9a-f]+)} [R $idx INFO replication multimaster]] { lappend ids $id }
    return $ids
}

# Return field (digest, gc_cutoff or waiting) of the progress line of origin on node idx (R index), or {} if there is no line.
proc mm_origin_field {idx origin field} {
    foreach line [split [R $idx INFO replication multimaster] "\r\n"] {
        if {[regexp "^mm_origin_\[0-9\]+:id=$origin,.*,$field=(\[^,\]+)" $line -> value]} { return $value }
    }
    return {}
}

# Return 1 if the convergence check of each link {idx peer-idx} has the state.
proc mm_links_digest {links state} {
    foreach {i j} $links {
        if {[mm_origin_field $i [mm_origin_id_of $j] digest] ne $state} { return 0 }
    }
    return 1
}

# Return 1 if each node first .. first+n-1 (R index) has a clock only for its keys (no tombstones).
proc mm_cluster_no_tombstones {first n} {
    for {set i $first} {$i < $first + $n} {incr i} {
        if {[getInfoProperty [R $i INFO replication multimaster] mvcc_key_clock_entries] != [R $i DBSIZE]} { return 0 }
    }
    return 1
}

# Return 1 if the nodes first .. first+n-1 merged from each linked peer node, and no merge runs or waits. A merge fails
# the slot migrations of its node.
proc mm_cluster_merges_done {first n} {
    for {set i $first} {$i < $first + $n} {incr i} {
        set info [R $i INFO replication multimaster]
        if {[getInfoProperty $info mm_repair_queue] != 0 || [getInfoProperty $info mm_cluster_merge] ne "none"} { return 0 }
        if {[getInfoProperty $info mm_cluster_synced_origins] < [getInfoProperty $info active_upstream_runtime_links]} { return 0 }
    }
    return 1
}

# Same layout: A0-B0, A1-B1 and A2-B2 own the same slots. R 3 replicates R 0, R 7 replicates R 4.
mm_start_two_clusters 3 1 3 1 {tags {"repl external:skip cluster"}} {
    set ca [valkey_cluster 127.0.0.1:[srv 0 port]]
    set cb [valkey_cluster 127.0.0.1:[srv -4 port]]

    test "MM cluster: multi-master-peers must be a list of host:port" {
        catch {R 0 CONFIG SET multi-master-peers "127.0.0.1"} err
        assert_match "*list of <host>:<port>*" $err
    }

    test "MM cluster: each primary has one link, to the owner of its slots in the peer cluster" {
        foreach i {0 1 2 4 5 6} {
            set info [R $i INFO replication multimaster]
            assert_match "*mm_cluster_peer0:*state=ok,primaries=3,slots=16384,links=1,*" $info
            assert_equal 1 [getInfoProperty $info multi_master]
        }
    }

    test "MM cluster: a replica in a cluster is a plain replica" {
        foreach i {3 7} {
            assert_equal 0 [s -$i multi_master]
            assert_equal 0 [s -$i upstream_runtime_entries]
            assert_equal slave [lindex [R $i ROLE] 0]
        }
    }

    test "MM cluster: writes in each cluster reach the other cluster" {
        for {set i 0} {$i < 300} {incr i} {
            $ca set "a:$i" "va$i"
            $cb set "b:$i" "vb$i"
        }
        wait_for_condition 100 100 {
            [mm_cluster_has_keys $cb a: va 300] && [mm_cluster_has_keys $ca b: vb 300]
        } else {
            fail "the writes of one cluster did not reach the other cluster"
        }
    }

    test "MM cluster: the primaries of each shard pair have the same data" {
        wait_for_condition 100 100 {
            [R 0 DEBUG DIGEST] eq [R 4 DEBUG DIGEST] && [R 1 DEBUG DIGEST] eq [R 5 DEBUG DIGEST] &&
            [R 2 DEBUG DIGEST] eq [R 6 DEBUG DIGEST]
        } else {
            fail "the shard pairs have different data"
        }
    }

    test "MM cluster: the convergence check of each shard pair is match" {
        wait_for_condition 100 100 {
            [mm_links_digest {0 4 4 0 1 5 5 1 2 6 6 2} match]
        } else {
            fail "the convergence check is not match on each link: [R 0 INFO replication multimaster]"
        }
        foreach i {0 1 2 4 5 6} { assert_equal 0 [s -$i mm_divergence_detected] }
    }

    test "MM cluster: a replica gets the frames of the peer cluster from its primary" {
        wait_for_condition 100 100 {
            [R 3 DEBUG DIGEST] eq [R 0 DEBUG DIGEST] && [R 7 DEBUG DIGEST] eq [R 4 DEBUG DIGEST]
        } else {
            fail "a replica does not have the data of its primary"
        }
    }

    test "MM cluster: the content terms of each node and each slot are the same as a computation from the data" {
        for {set i 0} {$i < 40} {incr i} {
            $ca hset "c:h:$i" f1 v1 f2 v2
            $cb sadd "c:s:$i" a b c
            $ca zadd "c:z:$i" 1 a 2 b
            $cb xadd "c:x:$i" 1-1 f v
            $ca hdel "c:h:$i" f1
            $cb spop "c:s:$i"
            $ca zremrangebyrank "c:z:$i" 0 0
        }
        wait_for_condition 100 100 {
            [R 0 DEBUG DIGEST] eq [R 4 DEBUG DIGEST] && [R 1 DEBUG DIGEST] eq [R 5 DEBUG DIGEST] &&
            [R 2 DEBUG DIGEST] eq [R 6 DEBUG DIGEST] && [R 3 DEBUG DIGEST] eq [R 0 DEBUG DIGEST] &&
            [R 7 DEBUG DIGEST] eq [R 4 DEBUG DIGEST]
        } else {
            fail "the writes did not replicate"
        }
        for {set i 0} {$i < 8} {incr i} {
            assert_equal OK [R $i DEBUG MM-DIGEST-CHECK]
            assert_equal 0 [s -$i mm_content_recomputes]
        }
        assert_equal 0 [s -0 mm_divergence_detected]
    }

    test "MM cluster: a replica that loads a full sync into temporary databases keeps the content terms" {
        R 3 CONFIG SET repl-diskless-load swapdb
        set full [s -0 sync_full]
        R 0 DEBUG CHANGE-REPL-ID
        R 3 CLIENT KILL TYPE primary
        wait_for_condition 100 100 {
            [s -0 sync_full] > $full && [s -3 master_link_status] eq {up} && [R 3 DEBUG DIGEST] eq [R 0 DEBUG DIGEST]
        } else {
            fail "the replica did not do a full sync"
        }
        verify_log_message -3 "*Swapping active DB with loaded DB*" 0
        assert_equal 0 [s -3 mm_content_recomputes]
        assert_equal OK [R 3 DEBUG MM-DIGEST-CHECK]
        R 3 CONFIG SET repl-diskless-load disabled
    }

    test "MM cluster: the GC by progress removes the tombstones on the replicas too, and not during a pause of the replication" {
        lassign [mm_tag_on 0] tag slot
        assert_equal [srv -4 port] [mm_slot_owner_port 4 $slot]
        R 3 READONLY
        R 7 READONLY
        wait_for_condition 300 100 {
            [mm_cluster_merges_done 0 8]
        } else {
            fail "the first contact merges did not complete"
        }
        R 0 DEBUG MM-GC-PAUSE 1
        for {set i 0} {$i < 10} {incr i} {
            R 0 SET "{$tag}:$i" "v$i"
            R 0 HSET "{$tag}:h" "f$i" "v$i"
        }
        wait_for_condition 100 100 {
            [R 4 GET "{$tag}:9"] eq "v9" && [R 4 HLEN "{$tag}:h"] == 10
        } else {
            fail "the keys did not reach the peer cluster"
        }
        set elems0 [s 0 mvcc_key_elems_entries]
        for {set i 0} {$i < 10} {incr i} { R 0 DEL "{$tag}:$i" }
        R 0 HDEL "{$tag}:h" f0 f1 f2
        wait_for_condition 100 100 {
            [R 4 EXISTS "{$tag}:0"] == 0 && [R 4 HLEN "{$tag}:h"] == 7 && [R 3 HLEN "{$tag}:h"] == 7 && [R 7 HLEN "{$tag}:h"] == 7
        } else {
            fail "the deletes did not reach all nodes"
        }
        R 0 CLIENT PAUSE 10000 WRITE
        R 0 DEBUG MM-GC-PAUSE 0
        after 3000
        assert_morethan [s 0 mvcc_key_clock_entries] [R 0 DBSIZE]
        assert_morethan [s 0 mvcc_gc_progress_clock] 0
        R 0 CLIENT UNPAUSE
        wait_for_condition 300 100 {
            [s 0 mvcc_key_clock_entries] == [R 0 DBSIZE] && [s -4 mvcc_key_clock_entries] == [R 4 DBSIZE] &&
            [s -3 mvcc_key_clock_entries] == [R 3 DBSIZE] && [s -7 mvcc_key_clock_entries] == [R 7 DBSIZE] &&
            [s -3 mvcc_key_elems_entries] == [s 0 mvcc_key_elems_entries] && [s -7 mvcc_key_elems_entries] == [s -4 mvcc_key_elems_entries] &&
            [s 0 mvcc_key_elems_entries] < $elems0 + 1
        } else {
            fail "the tombstones were not removed on each node: R0 [s 0 mvcc_key_clock_entries]/[R 0 DBSIZE] R3 [s -3 mvcc_key_clock_entries]/[R 3 DBSIZE] R4 [s -4 mvcc_key_clock_entries]/[R 4 DBSIZE] R7 [s -7 mvcc_key_clock_entries]/[R 7 DBSIZE] elems [s 0 mvcc_key_elems_entries] [s -3 mvcc_key_elems_entries]"
        }
        wait_for_condition 100 100 {
            [s 0 mm_digest] eq [s -3 mm_digest] && [s -4 mm_digest] eq [s -7 mm_digest] &&
            [R 3 DEBUG DIGEST] eq [R 0 DEBUG DIGEST] && [R 7 DEBUG DIGEST] eq [R 4 DEBUG DIGEST]
        } else {
            fail "a replica does not have the MVCC state of its primary after the GC"
        }
        assert_morethan [s 0 mvcc_gc_progress_clock] 0
        assert_morethan [s -4 mvcc_gc_progress_clock] 0
    }

    test "MM cluster: LWW for a key that both clusters write" {
        $ca set lww fromA
        after 5
        $cb set lww fromB
        wait_for_condition 100 50 {
            [$ca get lww] eq "fromB" && [$cb get lww] eq "fromB"
        } else {
            fail "the clusters did not keep the newer write"
        }
    }

    test "MM cluster: FLUSHALL on a primary flushes only its slots in the peer cluster" {
        set size5 [R 5 DBSIZE]
        set size6 [R 6 DBSIZE]
        assert {[R 4 DBSIZE] > 0 && $size5 > 0 && $size6 > 0}
        R 0 FLUSHALL
        wait_for_condition 100 100 {
            [R 4 DBSIZE] == 0 && [R 7 DBSIZE] == 0
        } else {
            fail "the flush did not reach the peer shard"
        }
        assert_equal $size5 [R 5 DBSIZE]
        assert_equal $size6 [R 6 DBSIZE]
        $cb set "a:0" "after-flush"
        wait_for_condition 100 50 {
            [$ca get "a:0"] eq "after-flush"
        } else {
            fail "a write after the flush did not reach the cluster of the flush"
        }
    }

    test "MM cluster: CLUSTER FLUSHSLOT goes to the peer cluster and to the replica, and an older write does not come back" {
        lassign [mm_tag_on 0] tag slot
        lassign [mm_tag_on 0 $slot] tag2 slot2
        foreach t [list $tag $tag2] {
            $ca set "{$t}:s" v
            $ca hset "{$t}:h" f v
        }
        wait_for_condition 100 50 {
            [R 4 EXISTS "{$tag}:s" "{$tag}:h"] == 2 && [R 4 EXISTS "{$tag2}:s" "{$tag2}:h"] == 2 && [R 3 DBSIZE] == [R 0 DBSIZE]
        } else {
            fail "the keys did not reach the peer cluster and the replica"
        }
        set old [clock microseconds]
        after 5
        assert_equal OK [R 0 CLUSTER FLUSHSLOT $slot]
        wait_for_condition 100 50 {
            [R 4 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [R 3 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [R 7 CLUSTER COUNTKEYSINSLOT $slot] == 0
        } else {
            fail "CLUSTER FLUSHSLOT did not reach the peer cluster and the replicas"
        }
        foreach n {0 3 4 7} {assert_equal 2 [R $n CLUSTER COUNTKEYSINSLOT $slot2]}
        assert_equal 0 [R 1 CLUSTER COUNTKEYSINSLOT $slot]
        assert_equal OK [R 1 CLUSTER FLUSHSLOT $slot2]
        set peer [valkey_client 0]
        assert_equal OK [$peer replconf capa rreplay-peer]
        $peer rreplay 7777777777777777777777777777777777777777 0 1 $old SET "{$tag}:s" old
        $peer rreplay 7777777777777777777777777777777777777777 0 2 $old HSET "{$tag}:h" f old
        $peer close
        assert_equal 0 [R 0 CLUSTER COUNTKEYSINSLOT $slot]
        $ca set "{$tag}:s" new
        wait_for_condition 100 50 {
            [$cb get "{$tag}:s"] eq {new} && [R 3 CLUSTER COUNTKEYSINSLOT $slot] == 1
        } else {
            fail "a write after CLUSTER FLUSHSLOT did not reach the peer cluster"
        }
        foreach n {0 3 4 7} {assert_equal 2 [R $n CLUSTER COUNTKEYSINSLOT $slot2]}
    }

    test "MM cluster: a function library of a primary goes to the owner of its slots in the peer cluster and to its replica" {
        set code "#!lua name=mmcl\nserver.register_function{function_name='mmcl_f', callback=function(keys, args) return 'v1' end, flags={'no-writes'}}"
        R 0 FUNCTION LOAD $code
        wait_for_condition 100 50 {
            [catch {R 4 FCALL_RO mmcl_f 0} r] == 0 && $r eq {v1} && [catch {R 7 FCALL_RO mmcl_f 0} r7] == 0 && $r7 eq {v1}
        } else {
            fail "the library did not reach the peer shard"
        }
        assert_equal {} [R 5 FUNCTION LIST]
        assert_equal {} [R 1 FUNCTION LIST]
        R 4 FUNCTION DELETE mmcl
        wait_for_condition 100 50 {
            [R 0 FUNCTION LIST] eq {} && [R 7 FUNCTION LIST] eq {}
        } else {
            fail "the delete did not reach the shard of the load"
        }
        assert_equal [getInfoProperty [R 0 INFO replication multimaster] mm_functions_digest] [getInfoProperty [R 4 INFO replication multimaster] mm_functions_digest]
    }

    test "MM cluster: after a failover the new primary is active and the old primary is not" {
        R 3 CLUSTER FAILOVER
        wait_for_condition 100 100 {
            [lindex [R 3 ROLE] 0] eq "master" && [s -3 multi_master] == 1 && [lindex [R 0 ROLE] 0] eq "slave" &&
            [s 0 multi_master] == 0
        } else {
            fail "the failover did not change the multi-master state"
        }
        wait_for_condition 100 100 {
            [mm_cluster_peers_ready 3 1] && [s 0 upstream_runtime_entries] == 0
        } else {
            fail "the new primary has no link to the peer cluster"
        }
        for {set i 0} {$i < 100} {incr i} {
            $ca set "f:$i" "vf$i"
        }
        wait_for_condition 100 100 {
            [mm_cluster_has_keys $cb f: vf 100]
        } else {
            fail "the writes after the failover did not reach the peer cluster"
        }
    }

    test "MM cluster: a manual failover while the peer cluster writes into the slots of the shard" {
        set tag ""
        for {set t 0} {$t < 1000} {incr t} {
            set slot [R 4 CLUSTER KEYSLOT "fo$t"]
            if {$slot < 5000} { set tag "fo$t"; break }
        }
        set n 0
        foreach {new old} {0 3 3 0} {
            R $new CLUSTER FAILOVER
            set start $n
            while {[lindex [R $new ROLE] 0] ne "master" || $n - $start < 2000} {
                R 4 SET "{$tag}:$n" $n
                incr n
                if {$n - $start > 200000} { fail "the failover to $new did not complete" }
            }
            assert_equal slave [lindex [R $old ROLE] 0]
            wait_for_condition 100 100 {
                [s -$new multi_master] == 1 && [s -$old multi_master] == 0 && [mm_cluster_peers_ready $new 1]
            } else {
                fail "the new primary $new is not active"
            }
        }
        wait_for_condition 200 100 {
            [R 3 GET "{$tag}:[expr {$n - 1}]"] eq [expr {$n - 1}] && [R 3 DEBUG DIGEST] eq [R 4 DEBUG DIGEST] &&
            [R 0 DEBUG DIGEST] eq [R 3 DEBUG DIGEST]
        } else {
            fail "the shard pair has different data after the failovers"
        }
        for {set i 0} {$i < $n} {incr i 997} {
            assert_equal $i [R 3 GET "{$tag}:$i"]
        }
    }

    # The PING of the replication cron moves the offset of the paused node (repl-ping-replica-period 1: a PING in the
    # window each time), the frames do not.
    test "MM cluster: the frames of the peer cluster wait while a primary is paused (CLIENT PAUSE WRITE)" {
        set tag ""
        for {set t 0} {$t < 1000} {incr t} {
            if {[R 4 CLUSTER KEYSLOT "pz$t"] < 5000} { set tag "pz$t"; break }
        }
        test_config_set {R 3} repl-ping-replica-period 1
        set start [clock milliseconds]
        set offset [s -3 master_repl_offset]
        set clocks [s -3 mvcc_key_clock_entries]
        R 3 CLIENT PAUSE 5000 WRITE
        test_defer {R 3 CLIENT UNPAUSE}
        for {set i 0} {$i < 200} {incr i} {
            R 4 SET "{$tag}:$i" $i
        }
        after 2000
        assert_equal 0 [R 3 EXISTS "{$tag}:199"]
        mm_assert_offset_only_pings [Rn 3] $offset $start
        assert_equal $clocks [s -3 mvcc_key_clock_entries]
        R 3 CLIENT UNPAUSE
        wait_for_condition 100 100 {
            [R 3 GET "{$tag}:199"] eq "199" && [R 3 DEBUG DIGEST] eq [R 4 DEBUG DIGEST] &&
            [R 0 DEBUG DIGEST] eq [R 3 DEBUG DIGEST]
        } else {
            fail "the frames did not apply after the pause"
        }
    }

    test "MM cluster: a paused primary drops the MVCC state of a slot that it lost after the pause" {
        set slot 100
        while {[R 3 CLUSTER COUNTKEYSINSLOT $slot] != 0} { incr slot }
        set key [mm_key_in_slot gone: $slot]
        R 3 SET $key v
        R 3 DEL $key
        set clocks [s -3 mvcc_key_clock_entries]
        R 3 CLIENT PAUSE 10000 WRITE
        mm_take_slot 1 $slot {3}
        after 1000
        assert_equal $clocks [s -3 mvcc_key_clock_entries]
        R 3 CLIENT UNPAUSE
        wait_for_condition 100 100 {
            [s -3 mvcc_key_clock_entries] == $clocks - 1
        } else {
            fail "the node did not drop the MVCC state of the slot after the pause"
        }
        verify_log_message -3 "*dropping the MVCC state of 1 slots that another node owns*" 0
        wait_for_condition 100 100 {[mm_cluster_merges_done 3 1]} else {
            fail "the merge after the pause does not end: [s -3 mm_cluster_merge]"
        }
        mm_take_slot 3 $slot {1}
    }

    test "MM cluster: a merge waits while the primary is paused" {
        R 7 CONFIG SET cluster-replica-no-failover yes
        set merges [s -3 mm_cluster_merges]
        R 3 CLIENT PAUSE 20000 WRITE
        R 4 CONFIG REWRITE
        exec kill -9 [srv -4 pid]
        restart_server -4 true false
        wait_for_condition 200 100 {
            [string match "*state=loading*" [s -3 mm_cluster_merge]] || [s -3 mm_cluster_merges] > $merges
        } else {
            fail "the paused node did not start a merge from the restarted peer node: [s -3 mm_cluster_merge]"
        }
        after 1000
        assert_equal $merges [s -3 mm_cluster_merges]
        assert_match "*state=loading*" [s -3 mm_cluster_merge]
        R 3 CLIENT UNPAUSE
        wait_for_condition 200 100 {
            [s -3 mm_cluster_merges] > $merges && [s -3 mm_cluster_merge] eq "none"
        } else {
            fail "the merge did not complete after the pause"
        }
        wait_for_condition 200 100 {
            [s -3 mm_restart_repair] == 0 && [s -4 mm_restart_repair] == 0 && [R 3 DEBUG DIGEST] eq [R 4 DEBUG DIGEST]
        } else {
            fail "the shard pair has different data after the merge"
        }
    }

    test "MM cluster: REPLCONF mm-repair and mm-merge are refused out of their place" {
        if {[lindex [R 0 ROLE] 0] eq "master"} { lassign {0 3} primary replica } else { lassign {3 0} primary replica }
        assert_equal 1 [s -$primary multi_master]
        assert_equal 0 [s -$replica multi_master]
        catch {R $primary REPLCONF mm-repair 127.0.0.1:7000} err
        assert_match "*valid only on a multi-master peer link*" $err
        catch {R $replica REPLCONF mm-merge "[string repeat a 40]:token"} err
        assert_match "*mm-merge is valid only on a multi-master node*" $err
        catch {R $primary REPLCONF mm-merge abc} err
        assert_match "*mm-merge needs the value <origin-id>:<token>*" $err
        catch {R $primary REPLCONF mm-merge [string repeat a 40]} err
        assert_match "*mm-merge needs the value <origin-id>:<token>*" $err
    }

    test "MM cluster: a peer node that lost frames (queue overflow) merges an RDB of this node, and its replica gets the data" {
        R 7 CONFIG SET cluster-replica-no-failover yes
        R 3 CONFIG SET rreplay-pending-max-entries 10
        set tag [mm_key_in_slot ov: 100]
        R 3 SET "{$tag}:del" gone
        wait_for_condition 100 50 {
            [R 4 GET "{$tag}:del"] eq "gone"
        } else {
            fail "the key did not reach the peer node"
        }
        R 4 CONFIG REWRITE
        R 4 SAVE
        exec kill -9 [srv -4 pid]
        wait_for_condition 100 100 {
            [s -3 active_upstream_runtime_links] == 0
        } else {
            fail "the link to the stopped node is still up"
        }
        R 3 DEL "{$tag}:del"
        for {set i 0} {$i < 30} {incr i} {
            R 3 SET "{$tag}:$i" "ov$i"
        }
        assert_match "*replay_fullsync_required=1*" [R 3 INFO replication multimaster]
        assert_equal 1 [s -3 mm_cluster_claim_frozen]
        restart_server -4 true false
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 4 4]
        } else {
            fail "cluster B is not ok after the restart"
        }
        wait_for_condition 200 100 {
            [R 4 GET "{$tag}:29"] eq "ov29" && [R 4 GET "{$tag}:0"] eq "ov0" && [R 4 EXISTS "{$tag}:del"] == 0
        } else {
            fail "the peer node did not merge the lost frames: [R 4 INFO replication multimaster]"
        }
        for {set i 0} {$i < 30} {incr i} {
            assert_equal "ov$i" [R 4 GET "{$tag}:$i"]
        }
        assert {[s -4 mm_cluster_merges] >= 1}
        assert {[s -3 mm_cluster_merges_served] >= 1}
        wait_for_condition 50 100 {
            ![string match "*repair_pending=1*" [R 3 INFO replication multimaster]] && [s -4 mm_cluster_merge] eq "none"
        } else {
            fail "the repair did not complete"
        }
        wait_for_condition 200 100 {
            [s -7 master_link_status] eq "up" && [R 7 DEBUG DIGEST] eq [R 4 DEBUG DIGEST]
        } else {
            fail "the replica of the peer node does not have the merged data"
        }
        R 3 CONFIG SET rreplay-pending-max-entries 0
    }

    test "MM cluster: a new primary asks the peer nodes to merge from it (frames in the queue of the old primary)" {
        set tag [mm_key_in_slot pr: 200]
        R 4 CONFIG REWRITE
        R 4 SAVE
        exec kill -9 [srv -4 pid]
        wait_for_condition 100 100 {
            [s -3 active_upstream_runtime_links] == 0
        } else {
            fail "the link to the stopped node is still up"
        }
        for {set i 0} {$i < 20} {incr i} {
            R 3 SET "{$tag}:$i" "pr$i"
        }
        wait_for_condition 100 50 {
            [R 0 DEBUG DIGEST] eq [R 3 DEBUG DIGEST]
        } else {
            fail "the replica did not get the writes"
        }
        R 0 CLUSTER FAILOVER
        wait_for_condition 100 100 {
            [lindex [R 0 ROLE] 0] eq "master" && [s 0 multi_master] == 1 && [s -3 multi_master] == 0
        } else {
            fail "the failover did not complete"
        }
        verify_log_message 0 "*this node is a new primary*" 0
        restart_server -4 true false
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 4 4]
        } else {
            fail "cluster B is not ok after the restart"
        }
        wait_for_condition 200 100 {
            [R 4 GET "{$tag}:0"] eq "pr0" && [R 4 GET "{$tag}:19"] eq "pr19"
        } else {
            fail "the peer node did not get the frames of the old primary: [R 4 INFO replication multimaster]"
        }
        for {set i 0} {$i < 20} {incr i} {
            assert_equal "pr$i" [R 4 GET "{$tag}:$i"]
        }
        wait_for_condition 200 100 {
            [s 0 mm_restart_repair] == 0 && [s -4 mm_restart_repair] == 0
        } else {
            fail "the repair did not complete"
        }
        wait_for_condition 100 100 {
            [R 0 DEBUG DIGEST] eq [R 4 DEBUG DIGEST]
        } else {
            fail "the shard pair has different data"
        }
    }

    $ca close
    $cb close

    # A frame of a test origin holds the GC by progress: this test is the last one of the clusters.
    test "MM cluster: a replica makes no full-value repair of a stream: it gets the repair of its primary" {
        if {[lindex [R 0 ROLE] 0] eq "master"} {lassign {0 3} p r} else {lassign {3 0} p r}
        assert_equal slave [lindex [R $r ROLE] 0]
        lassign [mm_tag_on $p] tag slot
        set x "{$tag}:oldtrim"
        set repairs [list [s -$p mvcc_sequence_repairs] [s -$r mvcc_sequence_repairs]]
        set peer [valkey_client -$p]
        assert_equal OK [$peer replconf capa rreplay-peer]
        set ts [clock microseconds]
        set rid 0
        foreach f {{1000 XADD 1-1 f a} {1100 XADD 2-1 f b} {1200 XADD 3-1 f c} {2000 XTRIM MAXLEN 2}} {
            $peer rreplay 4444444444444444444444444444444444444444 0 [incr rid] [expr {$ts + [lindex $f 0]}] [lindex $f 1] $x {*}[lrange $f 2 end]
        }
        $peer close
        R $r readonly
        wait_for_condition 100 50 {
            [R $p xlen $x] == 2 && [R $r xrange $x - +] eq [R $p xrange $x - +] &&
            [s -$p mm_digest] eq [s -$r mm_digest]
        } else {
            fail "the replica differs from its primary: [R $r xrange $x - +] [s -$p mm_digest] [s -$r mm_digest]"
        }
        assert_equal [list [expr {[lindex $repairs 0] + 1}] [lindex $repairs 1]] [list [s -$p mvcc_sequence_repairs] [s -$r mvcc_sequence_repairs]]
    }
}

# Different layouts: A0 0-5461, A1 5462-10922, A2 10923-16383; B0 0-8191, B1 8192-16383.
mm_start_two_clusters 3 0 2 0 {tags {"repl external:skip cluster"}} {
    set ca [valkey_cluster 127.0.0.1:[srv 0 port]]
    set cb [valkey_cluster 127.0.0.1:[srv -3 port]]

    test "MM cluster: a primary has a link to each owner of its slots in the peer cluster" {
        foreach {i links} {0 1 1 2 2 1 3 2 4 2} {
            assert_match "*mm_cluster_peer0:*state=ok,primaries=*,slots=16384,links=$links,*" [R $i INFO replication multimaster]
        }
    }

    test "MM cluster: writes go to the owner of their slot in the peer cluster" {
        for {set i 0} {$i < 300} {incr i} {
            $ca set "a:$i" "va$i"
            $cb set "b:$i" "vb$i"
        }
        wait_for_condition 100 100 {
            [mm_cluster_has_keys $cb a: va 300] && [mm_cluster_has_keys $ca b: vb 300]
        } else {
            fail "the writes of one cluster did not reach the other cluster"
        }
        assert_equal 0 [s 0 mm_cluster_moved_frames]
        assert_equal 0 [s -3 mm_cluster_moved_rejected]
    }

    test "MM cluster: a script with keys of two peer nodes goes to each node as one part" {
        set k1 [mm_key_in_slot s1: 6000]
        set k2 [mm_key_in_slot s2: 9000]
        R 1 EVAL "#!lua flags=allow-cross-slot-keys\nserver.call('set', KEYS\[1\], 'x1')\nserver.call('set', ARGV\[1\], 'x2')" 1 $k1 $k2
        wait_for_condition 100 50 {
            [$cb get $k1] eq "x1" && [$cb get $k2] eq "x2"
        } else {
            fail "the parts of the script did not reach the peer nodes"
        }
    }

    test "MM cluster: the cluster refuses one command with keys of two slots, also in a script" {
        set k1 [mm_key_in_slot m1: 6001]
        set k2 [mm_key_in_slot m2: 9001]
        catch {R 1 EVAL "#!lua flags=allow-cross-slot-keys\nserver.call('mset', KEYS\[1\], 'y1', ARGV\[1\], 'y2')" 1 $k1 $k2} err
        assert_match "*non local key*" $err
        assert_equal 0 [R 1 EXISTS $k1]
        assert_equal 0 [R 1 EXISTS $k2]
    }

    test "MM cluster: FLUSHALL on a primary flushes only its slots in the peer cluster" {
        R 1 FLUSHALL
        set inside 0
        set outside 0
        wait_for_condition 100 100 {
            [R 3 CLUSTER COUNTKEYSINSLOT 6000] == 0 && [R 4 CLUSTER COUNTKEYSINSLOT 9000] == 0
        } else {
            fail "the flush did not reach the peer cluster"
        }
        for {set i 0} {$i < 300} {incr i} {
            foreach {prefix value} {a: va b: vb} {
                set slot [::valkey_cluster::hash "$prefix$i"]
                set expected [expr {$slot >= 5462 && $slot <= 10922 ? "" : "$value$i"}]
                if {$expected eq ""} { incr inside } else { incr outside }
                assert_equal $expected [$ca get "$prefix$i"]
                wait_for_condition 50 50 {
                    [$cb get "$prefix$i"] eq $expected
                } else {
                    fail "key $prefix$i in slot $slot: [$cb get $prefix$i], not '$expected'"
                }
            }
        }
        assert {$inside > 0 && $outside > 0}
    }

    test "MM cluster: GC by progress removes the tombstones, also with different layouts" {
        foreach {owner slot} {0 300 1 6000 1 9000 2 12000} {
            set tag [mm_key_in_slot gc: $slot]
            for {set i 0} {$i < 10} {incr i} { R $owner SET "{$tag}:$i" v }
            for {set i 0} {$i < 10} {incr i} { R $owner DEL "{$tag}:$i" }
        }
        wait_for_condition 200 100 {
            [mm_cluster_no_tombstones 0 5]
        } else {
            fail "the tombstones are still there"
        }
        foreach i {0 1 2 3 4} {
            assert_morethan [getInfoProperty [R $i INFO replication multimaster] mvcc_gc_progress_clock] 0
        }
    }

    set mm_links {0 3 3 0 1 3 3 1 1 4 4 1 2 4 4 2}

    test "MM cluster: the convergence check of each peer link compares the common slots of the link (match)" {
        for {set i 0} {$i < 200} {incr i} {
            $ca set "cv:$i" "a$i"
            $cb set "cv:$i" "b$i"
            if {$i % 3 == 0} { $cb expire "cv:$i" 0 }
        }
        wait_for_condition 100 100 {
            [mm_links_digest $mm_links match]
        } else {
            fail "the convergence check is not match on each link: [R 1 INFO replication multimaster]"
        }
        foreach {i j} $mm_links {
            assert_morethan [mm_origin_field $i [mm_origin_id_of $j] gc_cutoff] 0
        }
        foreach i {0 1 2 3 4} {
            assert_equal 0 [s -$i mm_divergence_detected]
        }
        assert_equal 0 [mm_links_digest {0 4} match]
    }

    test "MM cluster: a common slot keeps its tombstones until each owner in the peer clusters can remove them" {
        wait_for_condition 100 100 {
            [mm_cluster_no_tombstones 0 5]
        } else {
            fail "the tombstones are still there"
        }
        foreach i {0 1 2 3 4} { R $i CONFIG SET mm-divergence-confirm-time 1 }
        set b0 [mm_origin_id_of 3]
        set held [mm_key_in_slot held: 12000]
        R 2 CLIENT PAUSE 60000 WRITE
        R 4 SET $held x
        after 2500
        set cut [mm_origin_field 0 $b0 gc_cutoff]
        set base [R 0 DBSIZE]
        set tag [mm_key_in_slot gcs: 300]
        for {set i 0} {$i < 10} {incr i} { R 0 SET "{$tag}:$i" v }
        for {set i 0} {$i < 10} {incr i} { R 0 DEL "{$tag}:$i" }
        wait_for_condition 100 50 {
            [R 3 EXISTS "{$tag}:9"] == 0 && [getInfoProperty [R 3 INFO replication multimaster] mvcc_key_clock_entries] == [R 3 DBSIZE] + 10
        } else {
            fail "the deletes did not reach B0"
        }
        after 4000
        assert_equal [expr {$base + 10}] [getInfoProperty [R 0 INFO replication multimaster] mvcc_key_clock_entries]
        assert_equal $cut [mm_origin_field 0 $b0 gc_cutoff]
        assert_morethan [getInfoProperty [R 0 INFO replication multimaster] mvcc_gc_progress_clock] [expr {$cut + 3000000}]
        assert_equal 1 [mm_links_digest {0 3 3 0} match]
        assert_equal 1 [mm_links_digest {4 2} unknown] "B1 view of A2: [mm_origin_field 4 [mm_origin_id_of 2] digest], A2 view of B1: [mm_origin_field 2 [mm_origin_id_of 4] digest]"
        R 2 CLIENT UNPAUSE
        wait_for_condition 100 100 {
            [mm_cluster_no_tombstones 0 5] && [mm_links_digest $mm_links match]
        } else {
            fail "the tombstones are still there after the pause"
        }
        foreach i {0 1 2 3 4} { assert_equal 0 [s -$i mm_divergence_detected] }
    }

    test "MM cluster: a difference in the common slots of one link is a divergence only on this link, and the repair merges it" {
        set tag [mm_key_in_slot div: 300]
        set origin 3333333333333333333333333333333333333333
        set now [clock microseconds]
        foreach {idx value ts} [list 0 x $now 3 y [expr {$now + 1}]] {
            set peer [valkey_client -$idx]
            assert_equal OK [$peer replconf capa rreplay-peer]
            $peer rreplay $origin 0 1 $ts SET "{$tag}:div" $value
            $peer close
        }
        wait_for_condition 100 100 {
            [mm_links_digest {0 3 3 0} diverged]
        } else {
            fail "no divergence on the link A0-B0: [mm_origin_field 0 [mm_origin_id_of 3] digest] [mm_origin_field 3 [mm_origin_id_of 0] digest]"
        }
        assert_equal 1 [mm_links_digest {1 3 3 1 1 4 4 1 2 4 4 2} match]
        assert_equal x [R 0 GET "{$tag}:div"]
        assert_equal y [R 3 GET "{$tag}:div"]
        foreach i {0 3} { assert_equal 1 [s -$i mm_divergence_detected] }
        foreach i {1 2 4} { assert_equal 0 [s -$i mm_divergence_detected] }
        foreach i {0 3} { R $i CONFIG SET mm-divergence-repair yes }
        wait_for_condition 200 100 {
            [R 0 GET "{$tag}:div"] eq "y" && [R 3 GET "{$tag}:div"] eq "y" && [mm_links_digest $mm_links match]
        } else {
            fail "the repair did not make the link converge: [R 0 GET {$tag}:div] [mm_origin_field 0 [mm_origin_id_of 3] digest]"
        }
        assert_equal 1 [expr {[s 0 mm_divergence_repairs] + [s -3 mm_divergence_repairs]}]
        foreach i {0 3} { R $i CONFIG SET mm-divergence-repair no }
    }

    test "MM cluster: other elements of a hash with the same key clock in the common slots of one link are a divergence" {
        set tag [mm_key_in_slot cdiv: 300]
        set origin 4444444444444444444444444444444444444444
        set now [clock microseconds]
        foreach {idx frame} [list 0 [list HSET "{$tag}:h" f1 a f2 b] 3 [list HSET "{$tag}:h" f1 a]] {
            set peer [valkey_client -$idx]
            assert_equal OK [$peer replconf capa rreplay-peer]
            $peer rreplay $origin 0 1 $now {*}$frame
            $peer close
        }
        wait_for_condition 100 100 {
            [mm_links_digest {0 3 3 0} diverged]
        } else {
            fail "no divergence on the link A0-B0: [mm_origin_field 0 [mm_origin_id_of 3] digest] [mm_origin_field 3 [mm_origin_id_of 0] digest]"
        }
        assert_equal 1 [mm_links_digest {1 3 3 1 1 4 4 1 2 4 4 2} match]
        foreach i {0 3} { assert_equal 2 [s -$i mm_divergence_detected] }
        foreach i {0 3} { R $i CONFIG SET mm-divergence-repair yes }
        wait_for_condition 200 100 {
            [R 0 HLEN "{$tag}:h"] == [R 3 HLEN "{$tag}:h"] && [mm_links_digest $mm_links match]
        } else {
            fail "the repair did not make the link converge: [R 0 HLEN {$tag}:h] [R 3 HLEN {$tag}:h]"
        }
        foreach i {0 3} {
            R $i CONFIG SET mm-divergence-repair no
            assert_equal OK [R $i DEBUG MM-DIGEST-CHECK]
        }
        foreach i {0 1 2 3 4} { R $i CONFIG SET mm-divergence-confirm-time 10 }
    }

    test "MM cluster: a frame that waits on one peer link holds the progress clock on the other peer links" {
        set a1 [mm_origin_id_of 1]
        set k1 [mm_key_in_slot hold: 6000]
        set k2 [mm_key_in_slot pass: 9000]
        R 3 CLIENT PAUSE 60000 WRITE
        R 1 SET $k1 one
        set c1 [getInfoProperty [R 1 INFO replication multimaster] mvcc_clock]
        R 1 SET $k2 two
        wait_for_condition 100 50 {
            [R 4 GET $k2] eq "two"
        } else {
            fail "the frame did not reach B1"
        }
        after 2500
        assert_morethan $c1 [mm_origin_clock 4 $a1]
        assert_morethan $c1 [getInfoProperty [R 1 INFO replication multimaster] mm_cluster_claim_clock]
        R 3 CLIENT UNPAUSE
        wait_for_condition 100 100 {
            [R 3 GET $k1] eq "one" && [mm_origin_clock 4 $a1] > $c1
        } else {
            fail "the progress clock did not move after the pause"
        }
    }

    test "MM cluster: a frame for a slot that moved in the peer cluster goes to the new owner (-MMMOVED)" {
        for {set i 0} {$i < 5} {incr i} {
            R $i CONFIG SET multi-master-peers-map-interval 3600
        }
        set slot 300
        while {[R 3 CLUSTER COUNTKEYSINSLOT $slot] != 0} { incr slot }
        set b0 [R 3 CLUSTER MYID]
        set b1 [R 4 CLUSTER MYID]
        R 4 CLUSTER SETSLOT $slot NODE $b1
        R 3 CLUSTER SETSLOT $slot NODE $b1
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2]
        } else {
            fail "cluster B did not agree on the new owner"
        }
        set key [mm_key_in_slot moved: $slot]
        $ca set $key moved-value
        wait_for_condition 100 50 {
            [R 4 GET $key] eq "moved-value"
        } else {
            fail "the frame did not reach the new owner"
        }
        assert {[s -3 mm_cluster_moved_rejected] >= 1}
        assert {[s 0 mm_cluster_moved_frames] >= 1}
        assert_match "*mm_cluster_peer0:*links=2,waiting_frames=0,*" [R 0 INFO replication multimaster]
        $ca set $key moved-again
        wait_for_condition 100 50 {
            [R 4 GET $key] eq "moved-again"
        } else {
            fail "the next frame did not go to the new owner"
        }
    }

    test "MM cluster: a moved frame is not a copy at a node with newer frames of its origin (REPLCONF mm-moved)" {
        set slot 6100
        while {[R 3 CLUSTER COUNTKEYSINSLOT $slot] != 0} { incr slot }
        set b0 [R 3 CLUSTER MYID]
        set b1 [R 4 CLUSTER MYID]
        R 4 CLUSTER SETSLOT $slot NODE $b1
        R 3 CLUSTER SETSLOT $slot NODE $b1
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2]
        } else {
            fail "cluster B did not agree on the new owner"
        }
        set moved_before [s -1 mm_cluster_moved_frames]
        set k1 [mm_key_in_slot mv1: $slot]
        set k2 [mm_key_in_slot mv2: 9200]
        set rd [valkey_deferring_client -1]
        $rd set $k1 one
        $rd set $k2 two
        assert_equal OK [$rd read]
        assert_equal OK [$rd read]
        $rd close
        wait_for_condition 100 50 {
            [R 4 GET $k1] eq "one" && [R 4 GET $k2] eq "two"
        } else {
            fail "the moved frame was dropped at the new owner"
        }
        assert {[s -1 mm_cluster_moved_frames] > $moved_before}
    }

    test "MM cluster: the queued frames for a peer node stay over a restart (RDB)" {
        set tag [mm_key_in_slot q: 9300]
        R 4 CONFIG REWRITE
        exec kill -9 [srv -4 pid]
        wait_for_condition 100 100 {
            [s -1 active_upstream_runtime_links] == 1
        } else {
            fail "the link to the stopped node is still up"
        }
        for {set i 0} {$i < 20} {incr i} {
            R 1 SET "{$tag}:$i" "q$i"
        }
        assert {[s -1 upstream_runtime_replay_pending_frames] >= 20}
        R 1 CONFIG REWRITE
        R 1 SAVE
        restart_server -1 true false
        assert {[s -1 upstream_runtime_replay_pending_frames] >= 20}
        restart_server -4 true false
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2]
        } else {
            fail "cluster B is not ok after the restart"
        }
        wait_for_condition 100 100 {
            [R 4 GET "{$tag}:19"] eq "q19" && [R 4 GET "{$tag}:0"] eq "q0"
        } else {
            fail "the queued frames did not reach the peer node after the restart"
        }
        for {set i 0} {$i < 20} {incr i} {
            assert_equal "q$i" [R 4 GET "{$tag}:$i"]
        }
    }

    test "MM cluster: a merge takes only the keys of the slots of the node" {
        R 1 CONFIG SET rreplay-pending-max-entries 10
        set tag [mm_key_in_slot fl: 9500]
        set other [mm_key_in_slot fo: 7000]
        R 4 CONFIG REWRITE
        R 4 SAVE
        exec kill -9 [srv -4 pid]
        wait_for_condition 100 100 {
            [s -1 active_upstream_runtime_links] == 1
        } else {
            fail "the link to the stopped node is still up"
        }
        R 1 SET $other in-b0
        for {set i 0} {$i < 30} {incr i} {
            R 1 SET "{$tag}:$i" "fl$i"
        }
        restart_server -4 true false
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2]
        } else {
            fail "cluster B is not ok after the restart"
        }
        wait_for_condition 200 100 {
            [R 4 GET "{$tag}:29"] eq "fl29" && [R 4 GET "{$tag}:0"] eq "fl0" && [s -4 mm_cluster_merge] eq "none"
        } else {
            fail "the peer node did not merge the lost frames: [R 4 INFO replication multimaster]"
        }
        assert_equal in-b0 [R 3 GET $other]
        assert {[R 1 CLUSTER COUNTKEYSINSLOT 7000] >= 1}
        for {set slot 5462} {$slot <= 8191} {incr slot} {
            if {$slot == 6100} continue
            assert_equal 0 [R 4 CLUSTER COUNTKEYSINSLOT $slot]
        }
        R 1 CONFIG SET rreplay-pending-max-entries 0
    }

    test "MM cluster: frames for a slot without an owner that the cap drops: the new owner merges from this node" {
        foreach i {3 4} { R $i CONFIG SET cluster-require-full-coverage no }
        R 2 CONFIG SET multi-master-peers-map-interval 1
        R 2 CONFIG SET rreplay-pending-max-entries 5
        set slot 12000
        R 4 CLUSTER DELSLOTS $slot
        R 3 CLUSTER DELSLOTS $slot
        wait_for_condition 100 100 {
            [string match "*mm_cluster_peer0:*slots=16383,*" [R 2 INFO replication multimaster]]
        } else {
            fail "the map of the peer cluster still has the slot"
        }
        set lost [s -2 mm_cluster_moved_lost]
        set merges [s -4 mm_cluster_merges]
        set served [s -2 mm_cluster_merges_served]
        set tag [mm_key_in_slot no: $slot]
        for {set i 0} {$i < 20} {incr i} {
            R 2 SET "{$tag}:$i" "no$i"
        }
        assert_equal [expr {$lost + 15}] [s -2 mm_cluster_moved_lost]
        assert_match "*mm_cluster_peer0:*waiting_frames=5,*" [R 2 INFO replication multimaster]
        assert_equal 1 [s -2 mm_cluster_claim_frozen]
        R 4 CLUSTER ADDSLOTS $slot
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2]
        } else {
            fail "cluster B did not agree on the owner"
        }
        wait_for_condition 300 100 {
            [s -2 mm_cluster_claim_frozen] == 0 &&
            [string match "*mm_cluster_peer0:*waiting_frames=0,*" [R 2 INFO replication multimaster]] &&
            [s -4 mm_cluster_merge] eq "none" && [s -4 mm_repair_queue] == 0
        } else {
            fail "the repair of the lost frames did not end: [R 2 INFO replication multimaster] [R 4 INFO replication multimaster]"
        }
        for {set i 0} {$i < 20} {incr i} {
            assert_equal "no$i" [R 4 GET "{$tag}:$i"]
        }
        assert_equal [expr {$lost + 15}] [s -2 mm_cluster_moved_lost]
        assert {[s -4 mm_cluster_merges] > $merges}
        assert {[s -2 mm_cluster_merges_served] > $served}
        R 2 CONFIG SET rreplay-pending-max-entries 0
        R 2 CONFIG SET multi-master-peers-map-interval 3600
    }

    test "MM cluster: a frame that waits for the owner of its slot holds the progress clock" {
        R 2 CONFIG SET multi-master-peers-map-interval 1
        set slot 12001
        R 4 CLUSTER DELSLOTS $slot
        R 3 CLUSTER DELSLOTS $slot
        wait_for_condition 100 100 {
            [string match "*mm_cluster_peer0:*slots=16383,*" [R 2 INFO replication multimaster]] && [s -2 mm_cluster_claim_frozen] == 0
        } else {
            fail "the map of the peer cluster still has the slot, or the claim is held: [R 2 INFO replication multimaster]"
        }
        set tag [mm_key_in_slot park: $slot]
        R 2 SET "{$tag}:0" parked
        set c1 [s -2 mvcc_clock]
        assert_match "*mm_cluster_peer0:*waiting_frames=1,*" [R 2 INFO replication multimaster]
        after 2000
        assert_morethan $c1 [s -2 mm_cluster_claim_clock]
        assert_equal 0 [s -2 mm_cluster_claim_frozen]
        R 4 CLUSTER ADDSLOTS $slot
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2]
        } else {
            fail "cluster B did not agree on the owner"
        }
        wait_for_condition 200 100 {
            [R 4 GET "{$tag}:0"] eq "parked" && [s -2 mm_cluster_claim_clock] > $c1
        } else {
            fail "the frame did not reach the owner, or the claim did not move: [R 2 INFO replication multimaster]"
        }
        R 2 CONFIG SET multi-master-peers-map-interval 3600
    }

    test "MM cluster: after a restart without a shutdown save, the peer nodes merge from the node (lost queue)" {
        R 1 CONFIG SET appendonly yes
        R 1 CONFIG SET appendfsync always
        waitForBgrewriteaof [srv -1 client]
        R 1 CONFIG REWRITE
        R 4 CONFIG REWRITE
        wait_for_condition 200 100 {
            [s -4 mm_restart_repair] == 0
        } else {
            fail "the peer node has a repair that does not complete: [R 4 INFO replication multimaster]"
        }
        catch {R 4 SHUTDOWN SAVE}
        wait_for_condition 100 100 {
            [s -1 active_upstream_runtime_links] == 1
        } else {
            fail "the link to the stopped node is still up"
        }
        set tag [mm_key_in_slot rs: 9600]
        for {set i 0} {$i < 20} {incr i} {
            R 1 SET "{$tag}:$i" "rs$i"
        }
        exec kill -9 [srv -1 pid]
        restart_server -1 true false
        verify_log_message -1 "*not loaded from the last save before a shutdown*" 0
        restart_server -4 true false
        assert_equal 0 [s -4 mm_restart_repair]
        assert_morethan [s -4 mm_cluster_synced_origins] 0
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2] && [mm_cluster_consistent 0 3]
        } else {
            fail "the clusters are not ok after the restart"
        }
        assert_equal rs19 [R 1 GET "{$tag}:19"]
        wait_for_condition 200 100 {
            [R 4 GET "{$tag}:0"] eq "rs0" && [R 4 GET "{$tag}:19"] eq "rs19"
        } else {
            fail "the peer node did not merge from the restarted node: [R 4 INFO replication multimaster]"
        }
        wait_for_condition 200 100 {
            [s -1 mm_restart_repair] == 0
        } else {
            fail "the restart repair did not complete: [R 1 INFO replication multimaster]"
        }
        R 1 CONFIG SET appendonly no
    }

    # Node 4 can also have a merge with another node in the queue (slots that moved before), so the lost confirmations are only
    # those to node 1.
    test "MM cluster: a merge confirmation that a link lost goes again on the next link, and the restart repair ends" {
        R 1 CONFIG REWRITE
        wait_for_condition 200 100 {
            [mm_cluster_peers_ready 0 5] && [mm_cluster_merges_done 0 5] && [s -1 mm_restart_repair] == 0 &&
            [s -4 mm_restart_repair] == 0
        } else {
            fail "the clusters are not stable before the test: [R 4 INFO replication multimaster]"
        }
        set lines1 [count_log_lines -1]
        set lines4 [count_log_lines -4]
        assert_equal OK [R 4 DEBUG MM-MERGED-LOSE 2 [srv -1 port]]
        exec kill -9 [srv -1 pid]
        restart_server -1 true false
        wait_for_log_messages -1 {"*Multi-master repair: each peer node merges from this node*"} $lines1 100 50
        wait_for_log_messages -4 [list "*DEBUG MM-MERGED-LOSE: the merge confirmation * to 127.0.0.1:[srv -1 port] is lost*"] $lines4 200 50
        wait_for_condition 200 50 {
            [s -1 mm_restart_repair] == 0
        } else {
            fail "the restart repair did not end after the lost confirmation: [R 1 INFO replication multimaster]"
        }
        assert_equal OK [R 4 DEBUG MM-MERGED-LOSE 0]
    }

    test "MM cluster: a seed in the same cluster is refused" {
        set peers [lindex [R 0 CONFIG GET multi-master-peers] 1]
        R 0 CONFIG SET multi-master-peers "127.0.0.1:[srv -1 port]"
        wait_for_log_messages 0 {"*is a node of this cluster*"} 0 100 50
        assert_match "*mm_cluster_peer0:*state=unknown,*links=0,*" [R 0 INFO replication multimaster]
        R 0 CONFIG SET multi-master-peers $peers
        wait_for_condition 100 50 {
            [mm_cluster_peers_ready 0 1]
        } else {
            fail "the links did not come back"
        }
    }

    test "MM cluster: the queued frames of a link in no peer cluster map wait for a map once, not again each second" {
        foreach i {0 1 2 3 4} { R $i CONFIG SET multi-master-peers-map-interval 1 }
        set b0 [srv -3 port]
        wait_for_condition 200 100 {
            [mm_cluster_peers_ready 0 3] && [mm_cluster_merges_done 0 5]
        } else {
            fail "the clusters are not stable before the test: [R 1 INFO replication multimaster]"
        }
        set lines [count_log_lines -1]
        test_defer {
            R 3 CLIENT UNPAUSE
            R 3 CONFIG SET cluster-announce-ip ""
        }
        R 3 CONFIG SET cluster-announce-ip localhost
        wait_for_log_messages -1 [list "*Link 127.0.0.1:$b0 removed*"] $lines 200 100
        wait_for_condition 200 100 {
            [s -1 active_upstream_runtime_links] == 2 && [s -1 upstream_runtime_entries] == 2 && [mm_cluster_merges_done 0 5]
        } else {
            fail "A1 has no link to localhost:$b0: [R 1 INFO replication multimaster]"
        }
        set lost [s -1 mm_cluster_moved_lost]
        set tag [mm_key_in_slot nomap: 6200]
        R 3 CLIENT PAUSE 60000 WRITE
        for {set i 0} {$i < 10} {incr i} {
            R 1 SET "{$tag}:$i" "nm$i"
        }
        assert_equal 10 [s -1 upstream_runtime_replay_pending_frames]
        R 3 CONFIG SET cluster-announce-ip ""
        wait_for_condition 200 100 {
            ![string match "*localhost*" [R 3 CLUSTER SLOTS]] && ![string match "*localhost*" [R 4 CLUSTER SLOTS]]
        } else {
            fail "B0 still announces localhost"
        }
        R 1 CONFIG REWRITE
        set lines [count_log_lines -1]
        restart_server -1 true false 1 save
        wait_for_log_messages -1 [list "*Link localhost:$b0 is in no peer cluster map: its 10 queued frames*"] $lines 200 100
        wait_for_condition 100 100 {
            [s -1 upstream_runtime_replay_pending_frames] == 20
        } else {
            fail "the frames of the link in no map did not go to the owner: [s -1 upstream_runtime_replay_pending_frames]"
        }
        after 3000
        assert_equal 20 [s -1 upstream_runtime_replay_pending_frames]
        set log [exec tail -n +[expr {$lines + 1}] [srv -1 stdout]]
        assert_equal 1 [llength [regexp -all -inline {is in no peer cluster map} $log]]
        assert_match "*mm_cluster_peer0:*waiting_frames=0,*" [R 1 INFO replication multimaster]
        R 3 CLIENT UNPAUSE
        wait_for_condition 200 100 {
            [R 3 GET "{$tag}:9"] eq "nm9" && [s -1 upstream_runtime_replay_pending_frames] == 0 && [s -1 upstream_runtime_entries] == 2
        } else {
            fail "the frames did not reach B0, or the link in no map stays: [R 1 INFO replication multimaster]"
        }
        for {set i 0} {$i < 10} {incr i} {
            assert_equal "nm$i" [R 3 GET "{$tag}:$i"]
        }
        assert_equal $lost [s -1 mm_cluster_moved_lost]
    }

    test "MM cluster: a -MMMOVED frame that waits for a map is under rreplay-pending-max-entries, and the owners merge the dropped frames" {
        foreach i {3 4} { R $i CONFIG SET cluster-require-full-coverage no }
        set s1 6300
        set s2 6400
        R 3 CLUSTER DELSLOTS $s1
        R 4 CLUSTER DELSLOTS $s1
        wait_for_condition 200 100 {
            [string match "*mm_cluster_peer0:*slots=16383,*waiting_frames=0,*" [R 1 INFO replication multimaster]] &&
            [mm_cluster_merges_done 0 5]
        } else {
            fail "the map of A1 still has the slot: [R 1 INFO replication multimaster]"
        }
        test_defer {R 1 DEBUG MM-MAP-PAUSE 0}
        R 1 DEBUG MM-MAP-PAUSE 1
        test_config_set {R 1} rreplay-pending-max-entries 40
        set lost [s -1 mm_cluster_moved_lost]
        set t1 [mm_key_in_slot cap1: $s1]
        set t2 [mm_key_in_slot cap2: $s2]
        for {set i 0} {$i < 25} {incr i} {
            R 1 SET "{$t1}:$i" "c$i"
        }
        assert_match "*mm_cluster_peer0:*waiting_frames=25,*" [R 1 INFO replication multimaster]
        test_defer {R 3 CLIENT UNPAUSE}
        R 3 CLIENT PAUSE 60000 WRITE
        for {set i 0} {$i < 19} {incr i} {
            R 1 SET "{$t2}:$i" "m$i"
        }
        assert_equal 19 [s -1 upstream_runtime_replay_pending_frames]
        R 3 CLUSTER DELSLOTS $s2
        R 4 CLUSTER DELSLOTS $s2
        wait_for_condition 200 50 {
            [mm_slot_owner_port 3 $s2] eq "" && [mm_slot_owner_port 4 $s2] eq ""
        } else {
            fail "cluster B still has an owner of slot $s2"
        }
        assert_equal $lost [s -1 mm_cluster_moved_lost]
        set moved [s -1 mm_cluster_moved_frames]
        R 3 CLIENT UNPAUSE
        wait_for_condition 100 50 {
            [s -1 mm_cluster_moved_frames] >= $moved + 19
        } else {
            fail "B0 did not answer -MMMOVED: [R 1 INFO replication multimaster]"
        }
        regexp {mm_cluster_peer0:[^\r\n]*waiting_frames=(\d+),} [R 1 INFO replication multimaster] -> waiting
        assert_range $waiting 0 40
        assert_morethan [s -1 mm_cluster_moved_lost] $lost
        R 1 DEBUG MM-MAP-PAUSE 0
        R 3 CLUSTER ADDSLOTS $s1 $s2
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2]
        } else {
            fail "cluster B did not agree on the owner"
        }
        wait_for_condition 300 100 {
            [s -1 mm_cluster_claim_frozen] == 0 &&
            [string match "*mm_cluster_peer0:*waiting_frames=0,*" [R 1 INFO replication multimaster]] &&
            [s -3 mm_cluster_merge] eq "none" && [s -3 mm_repair_queue] == 0
        } else {
            fail "the repair of the dropped frames did not end: [R 1 INFO replication multimaster] [R 3 INFO replication multimaster]"
        }
        for {set i 0} {$i < 25} {incr i} {
            assert_equal "c$i" [R 3 GET "{$t1}:$i"]
        }
        for {set i 0} {$i < 19} {incr i} {
            assert_equal "m$i" [R 3 GET "{$t2}:$i"]
        }
    }

    $ca close
    $cb close
}

# Different layouts: A0 0-5461, A1 5462-10922, A2 10923-16383; B0 0-8191, B1 8192-16383. The slots 8192-10922 of A1 go
# to A2 while B0 and B1 are paused, so A1 and B1 have no common slot, and B1 removes its link to A1 while a frame of A1
# for B1 is in flight. A1 sends mm-unlink to B1 only when its frame for B0 also arrived: -MMMOVED can send a frame to
# any peer node. A1 keeps 5462-8191, so it stays a primary. Then 5462-8191 of B0 go to B1 while the link of A1 to B0 is
# down (B0 refuses the connection without the password).
mm_start_two_clusters 3 0 2 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster: a removed link keeps the progress of its origin while a frame of the origin is in flight, then mm-unlink removes it" {
        foreach i {0 1 2 3 4} { R $i CONFIG SET multi-master-peers-map-interval 1 }
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 5]
        } else {
            fail "the first contact merges did not complete"
        }
        set a2_id [R 2 CLUSTER MYID]
        set a1 [mm_origin_id_of 1]
        set k [mm_key_in_slot unlink: 9000]
        set k0 [mm_key_in_slot unlink0: 6000]
        R 3 CLIENT PAUSE 60000 WRITE
        R 4 CLIENT PAUSE 60000 WRITE
        R 1 SET $k0 zero
        R 1 SET $k one
        set c1 [getInfoProperty [R 1 INFO replication multimaster] mvcc_clock]
        R 1 CLUSTER MIGRATESLOTS SLOTSRANGE 8192 10922 NODE $a2_id
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 0 3] && [mm_slot_owner_port 0 9000] == [srv -2 port]
        } else {
            fail "the slots did not move to A2: [R 1 CLUSTER GETSLOTMIGRATIONS]"
        }
        wait_for_condition 200 100 {
            [getInfoProperty [R 1 INFO replication multimaster] mm_cluster_unlinks_received] >= 1
        } else {
            fail "B1 did not remove its link to A1"
        }
        after 2000
        assert_not_equal {} [mm_origin_clock 4 $a1]
        assert_morethan $c1 [getInfoProperty [R 4 INFO replication multimaster] mvcc_gc_progress_clock]
        R 4 CLIENT UNPAUSE
        wait_for_condition 200 100 {
            [R 4 GET $k] eq "one"
        } else {
            fail "the frame of A1 did not reach B1"
        }
        after 2000
        assert_not_equal {} [mm_origin_clock 4 $a1]
        R 3 CLIENT UNPAUSE
        wait_for_condition 200 100 {
            [R 3 GET $k0] eq "zero" && [mm_origin_clock 4 $a1] eq {}
        } else {
            fail "A1 did not remove its link to B1 with mm-unlink"
        }
        assert_morethan_equal [getInfoProperty [R 4 INFO replication multimaster] mm_cluster_unlinks_received] 1
        wait_for_condition 100 100 {
            [getInfoProperty [R 4 INFO replication multimaster] mvcc_gc_progress_clock] > $c1
        } else {
            fail "the GC progress of B1 did not move after mm-unlink"
        }
    }

    test "MM cluster: a link that is down when its node no longer owns a common slot waits for the next connection to send mm-unlink" {
        set a1 [mm_origin_id_of 1]
        set b1_id [R 4 CLUSTER MYID]
        assert_not_equal {} [mm_origin_clock 3 $a1]
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 5]
        } else {
            fail "the merges did not complete before the migration"
        }
        R 3 CONFIG SET requirepass mmsecret
        R 3 CLIENT KILL TYPE normal SKIPME yes
        R 3 CLUSTER MIGRATESLOTS SLOTSRANGE 5462 8191 NODE $b1_id
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 3 2] && [mm_slot_owner_port 3 6000] == [srv -4 port]
        } else {
            fail "the slots did not move to B1: [R 3 CLUSTER GETSLOTMIGRATIONS]"
        }
        after 3000
        assert_not_equal {} [mm_origin_clock 3 $a1]
        R 3 CONFIG SET requirepass ""
        wait_for_condition 200 100 {
            [mm_origin_clock 3 $a1] eq {}
        } else {
            fail "A1 did not send mm-unlink to B0 after the next connection"
        }
    }

    test "MM cluster: a peer node with a new origin ID holds the GC until its first contact merge, so its frames from before its link cannot bring back a deleted key" {
        set k "{[mm_key_in_slot rs: 12000]}:k"
        assert_equal [srv -2 port] [mm_slot_owner_port 0 12000]
        assert_equal [srv -4 port] [mm_slot_owner_port 3 12000]
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 5]
        } else {
            fail "the merges did not complete"
        }
        set a2_old [mm_origin_id_of 2]
        R 1 CONFIG SET masterauth mmsecret2
        R 4 CONFIG SET requirepass mmsecret2
        R 4 CLIENT KILL TYPE normal SKIPME yes
        R 2 CONFIG REWRITE
        exec kill -9 [srv -2 pid]
        restart_server -2 true false
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 0 3]
        } else {
            fail "cluster A is not ok after the restart"
        }
        set a2_new [mm_origin_id_of 2]
        assert_not_equal $a2_old $a2_new
        R 2 SET $k old
        after 100
        R 4 SET $k new
        R 4 DEL $k
        wait_for_condition 200 100 {
            [R 2 EXISTS $k] == 0 && $a2_new in [mm_origin_ids 4] && $a2_old ni [mm_origin_ids 4]
        } else {
            fail "the delete of B1 did not reach A2, or B1 does not know the new origin of A2: [mm_origin_ids 4]"
        }
        after 4000
        assert_morethan [s -4 mvcc_key_clock_entries] [R 4 DBSIZE]
        R 4 CONFIG SET requirepass ""
        R 1 CONFIG SET masterauth ""
        wait_for_condition 300 100 {
            [s -2 mm_restart_repair] == 0 && [mm_cluster_merges_done 0 5]
        } else {
            fail "the restart repair of A2 did not complete"
        }
        wait_for_condition 100 100 {
            [R 4 EXISTS $k] == 0 && [R 2 EXISTS $k] == 0
        } else {
            fail "the old write of A2 came back on B1"
        }
        after 1000
        assert_equal 0 [R 4 EXISTS $k]
        assert_equal 0 [R 2 EXISTS $k]
    }
}

# Two clusters with data, then multi-master-peers: each primary merges from its peer nodes at the first contact.
mm_start_two_clusters 2 0 2 0 {tags {"repl external:skip cluster"}} {
    set ca [valkey_cluster 127.0.0.1:[srv 0 port]]
    set cb [valkey_cluster 127.0.0.1:[srv -2 port]]

    test "MM cluster: two clusters with data merge at the first contact" {
        for {set i 0} {$i < 100} {incr i} {
            $ca set "a:$i" "va$i"
            $cb set "b:$i" "vb$i"
        }
        $ca set both fromA
        after 5
        $cb set both fromB
        $ca set adel x
        $cb set adel x
        after 5
        foreach i {2 3} {
            catch {R $i DEL adel}
        }
        assert_equal 0 [$cb exists adel]
        assert_equal 0 [s 0 upstream_runtime_entries]
        mm_two_clusters_connect 2 0 2 0
        wait_for_condition 200 100 {
            [mm_cluster_has_keys $cb a: va 100] && [mm_cluster_has_keys $ca b: vb 100] && [$ca get both] eq "fromB" &&
            [$ca exists adel] == 0
        } else {
            fail "the clusters did not merge at the first contact"
        }
        assert_equal fromB [$cb get both]
        wait_for_condition 100 100 {
            [R 0 DEBUG DIGEST] eq [R 2 DEBUG DIGEST] && [R 1 DEBUG DIGEST] eq [R 3 DEBUG DIGEST]
        } else {
            fail "the shard pairs have different data"
        }
        foreach i {0 1 2 3} {
            assert_equal 1 [s -$i mm_cluster_synced_origins]
        }
    }

    test "MM cluster: the writes of owned keys go to the primary of the slot in the owner cluster" {
        foreach i {0 1 2 3} { R $i CONFIG SET multi-master-owned-keys {own:*} }
        foreach i {0 1} { R $i CONFIG SET multi-master-key-owner self }
        foreach i {2 3} { R $i CONFIG SET multi-master-key-owner "127.0.0.1:[srv 0 port]" }
        set keys {}
        foreach i {0 1} {
            lassign [mm_tag_on $i] tag slot
            lappend keys "own:{$tag}"
        }
        foreach k $keys {
            set replies {}
            for {set j 0} {$j < 50} {incr j} {
                lappend replies [$ca incr $k]
                lappend replies [$cb incr $k]
            }
            assert_equal 100 [llength [lsort -unique $replies]]
            assert_equal 100 [lindex [lsort -integer $replies] end]
            wait_for_condition 100 50 {[$ca get $k] == 100 && [$cb get $k] == 100} else {fail "$k: A=[$ca get $k] B=[$cb get $k]"}
        }
        assert_equal 100 [expr {[s -2 mm_owner_forwarded] + [s -3 mm_owner_forwarded]}]
        assert_morethan [s -2 mm_owner_forwarded] 0
        assert_morethan [s -3 mm_owner_forwarded] 0
        foreach i {0 1} { assert_equal 0 [s -$i mm_owner_forwarded] }
        foreach i {2 3} { R $i CONFIG SET multi-master-owner-timeout 300 }
        foreach k $keys {
            set n [expr {[catch {R 2 rpush $k:l v}] ? 3 : 2}]
            if {$n == 3} {R 3 rpush $k:l v}
            assert_equal [list $k:l v] [R $n blpop $k:l 1]
            assert_equal {} [R $n blpop $k:l 1]
        }
        foreach i {2 3} { R $i CONFIG SET multi-master-owner-timeout 5000 }
        foreach i {0 1 2 3} {
            R $i CONFIG SET multi-master-owned-keys {}
            R $i CONFIG SET multi-master-key-owner {}
        }
    }

    # Cluster A (R 0, R 1) is the owner, and R 2 owns the slot in cluster B. R 2 reads the map only when it must.
    foreach i {0 1 2 3} { R $i CONFIG SET multi-master-owned-keys {own:*} multi-master-peers-map-interval 3600 }
    foreach i {0 1} { R $i CONFIG SET multi-master-key-owner self }
    foreach i {2 3} { R $i CONFIG SET multi-master-key-owner "127.0.0.1:[srv 0 port]" }
    set slot 700
    while {[R 0 CLUSTER COUNTKEYSINSLOT $slot] || [R 2 CLUSTER COUNTKEYSINSLOT $slot]} { incr slot }
    set k [mm_key_in_slot own:mv $slot]

    test "MM cluster: an owned write goes again to the new owner of a slot that moved in the owner cluster" {
        mm_take_slot 1 $slot {0}
        set rd [valkey_deferring_client -2]
        foreach j {1 2 3} { $rd incr $k }
        foreach j {1 2 3} { assert_equal $j [$rd read] }
        assert_equal 3 [R 1 GET $k]
        assert_morethan [s -2 mm_owner_retries] 0
        R 2 DEL $k
        $rd close
    }

    test "MM cluster: a blocking owned command goes again to the new owner when its slot moves in the block" {
        set rd [valkey_deferring_client -2]
        mm_take_slot 1 $slot {0}
        $rd blpop $k 0
        $rd flush
        wait_for_blocked_clients_count 1 300 10 -1
        mm_take_slot 0 $slot {1}
        wait_for_blocked_clients_count 1 100 50 0
        assert_equal 1 [R 2 RPUSH $k v1]
        assert_equal [list $k v1] [$rd read]

        set start [clock milliseconds]
        $rd blpop $k 4
        $rd flush
        wait_for_blocked_clients_count 1 100 10 0
        after 2500
        mm_take_slot 1 $slot {0}
        assert_equal {} [$rd read]
        set ms [expr {[clock milliseconds] - $start}]
        assert {$ms >= 3900 && $ms < 6000}
        $rd close
    }

    test "MM cluster: an owned write that no node of the owner cluster runs gets an error of this node" {
        mm_take_slot 1 $slot {0}
        R 2 CONFIG SET multi-master-peers-map-interval 1
        wait_for_condition 100 50 {
            ![catch {R 2 SET $k 0}] && [R 1 GET $k] eq "0"
        } else {
            fail "R 2 has no map with the new owner"
        }
        R 2 CONFIG SET multi-master-peers-map-interval 3600
        R 2 DEL $k
        R 2 DEBUG MM-MAP-PAUSE 1
        mm_take_slot 0 $slot {1}
        R 2 CONFIG SET multi-master-owner-timeout 500
        assert_error {MMOWNERDOWN*did not run the command: MOVED*} {R 2 INCR $k}
        R 2 CONFIG SET multi-master-owner-timeout 5000
        set rd [valkey_deferring_client -2]
        $rd client id
        set id [$rd read]
        foreach {cmd reason ok want} {blpop timeout 1 {} blpop error 1 UNBLOCKED* incr error 1 UNBLOCKED*} {
            $rd {*}[expr {$cmd eq "blpop" ? [list blpop $k 0] : [list incr $k]}]
            $rd flush
            wait_for_blocked_clients_count 1 100 10 -2
            wait_for_blocked_clients_count 0 100 10 -1
            after 100
            assert_equal $ok [R 2 CLIENT UNBLOCK $id $reason]
            catch {$rd read} e
            assert_match $want $e
        }
        assert_equal 0 [s -2 mm_owner_pending]
        $rd incr $k
        $rd flush
        wait_for_blocked_clients_count 1 100 10 -2
        assert_equal 0 [R 2 CLIENT UNBLOCK $id]
        R 2 DEBUG MM-MAP-PAUSE 0
        assert_equal 1 [$rd read]
        assert_equal 1 [R 0 GET $k]

        R 0 CLUSTER DELSLOTS $slot
        $rd incr $k
        $rd flush
        after 200
        assert_equal 1 [s -2 mm_owner_pending]
        mm_take_slot 0 $slot {1}
        assert_match {[12]} [$rd read]
        $rd close
        assert_equal 0 [s -2 mm_owner_pending]
        foreach i {0 1 2 3} {
            R $i CONFIG SET multi-master-owned-keys {} multi-master-key-owner {} multi-master-peers-map-interval 10
        }
    }

    $ca close
    $cb close
} 0

# Two clusters of one node with a log of INCREX writes on one side: the merge at the first contact runs in the cron.
mm_start_two_clusters 1 0 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster: a merge runs each kept INCREX at its clock, so a TTL before now does not delete the key" {
        R 0 DEBUG MM-GC-PAUSE 1
        R 1 DEBUG MM-GC-PAUSE 1
        R 0 SET ix 0
        for {set i 0} {$i < 5} {incr i} {
            R 0 INCREX ix BYINT 1 PX 300
        }
        R 0 INCREX ix BYINT 1 PERSIST
        assert_equal {6 -1} [list [R 0 GET ix] [R 0 PTTL ix]]
        assert_morethan [s 0 mm_ops_entries] 5
        after 500
        set merges [s 0 mm_cluster_merges]
        mm_two_clusters_connect 1 0 1 0
        wait_for_condition 200 100 {
            [s 0 mm_cluster_merges] > $merges && [s 0 mm_cluster_merge] eq "none" && [s -1 mm_cluster_merge] eq "none"
        } else {
            fail "the nodes did not merge at the first contact: [s 0 mm_cluster_merge]"
        }
        assert_equal {6 -1} [list [R 0 GET ix] [R 0 PTTL ix]]
        wait_for_condition 100 100 {[R 1 GET ix] eq {6}} else {fail "the key did not reach the peer: [R 1 GET ix]"}
        assert_equal -1 [R 1 PTTL ix]
    }
} 0

# Two clusters of one node: the base value of a log has a TTL that ended before the merge and a kept entry removed it.
# The peer has an older delete of the key, so the merge steps after the load also see the key (the tombstone).
mm_start_two_clusters 1 0 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster: a merge keeps the kept entries of a base value whose TTL ended before the merge" {
        R 0 DEBUG MM-GC-PAUSE 1
        R 1 DEBUG MM-GC-PAUSE 1
        R 1 SET bx old
        R 1 DEL bx
        after 10
        R 0 SET bx 0 PX 300
        for {set i 0} {$i < 5} {incr i} {
            R 0 INCREX bx BYINT 1
        }
        R 0 INCREX bx BYINT 1 PERSIST
        R 0 INCREX bx BYINT 1
        assert_equal {7 -1} [list [R 0 GET bx] [R 0 PTTL bx]]
        assert_morethan [s 0 mm_ops_entries] 6
        after 500
        set merges [s 0 mm_cluster_merges]
        mm_two_clusters_connect 1 0 1 0
        wait_for_condition 200 100 {
            [s 0 mm_cluster_merges] > $merges && [s 0 mm_cluster_merge] eq "none" && [s -1 mm_cluster_merge] eq "none"
        } else {
            fail "the nodes did not merge at the first contact: [s 0 mm_cluster_merge]"
        }
        assert_equal {7 -1} [list [R 0 GET bx] [R 0 PTTL bx]]
        wait_for_condition 100 100 {[R 1 GET bx] eq {7}} else {fail "the key did not reach the peer: [R 1 GET bx]"}
        assert_equal -1 [R 1 PTTL bx]
    }
} 0

# The XOR of the clock digests (mm_digest) of the nodes idxs (R index). Each key clock is on one primary of a cluster, so
# the XOR of the primaries of one cluster is the same as the XOR of the primaries of the other cluster.
proc mm_xor_digest {idxs} {
    set d 0
    foreach i $idxs { set d [expr {$d ^ [scan [s -$i mm_digest] %llx]}] }
    return $d
}


proc mm_migration_field {idx slot field} {
    foreach m [R $idx CLUSTER GETSLOTMIGRATIONS] {
        foreach range [dict get $m slot_ranges] {
            lassign [split $range -] start end
            if {$slot >= $start && $slot <= $end} { return [dict get $m $field] }
        }
    }
    return ""
}

# Send 200 writes of tag on the deferring client writer of node idx (R index), with the client ID wid, and return 1 if
# the replication throttler holds the writer (repl-throttling-enabled). nvar counts the writes, so each key is new.
proc mm_nudge_throttled {idx writer wid tag nvar} {
    upvar 1 $nvar n
    for {set i 0} {$i < 200} {incr i} { $writer set "{$tag}:n[incr n]" x }
    set flags ""
    regexp {flags=(\S+)} [R $idx CLIENT LIST ID $wid] -> flags
    string match {*h*} $flags
}

proc mm_migration_state {idx slot} {
    return [mm_migration_field $idx $slot state]
}

proc mm_wait_migration_state {idx slot state} {
    wait_for_condition 200 50 {
        [mm_migration_state $idx $slot] eq $state
    } else {
        fail "the migration of slot $slot on node $idx is not $state: [R $idx CLUSTER GETSLOTMIGRATIONS]"
    }
}

# Strings, a hash with an element tombstone, and a key tombstone, in the slot of tag. The owner in cluster A is R owner.
proc mm_fill_slot {c owner tag} {
    for {set i 0} {$i < 20} {incr i} { $c set "{$tag}:s$i" "v$i" }
    for {set i 0} {$i < 10} {incr i} { $c hset "{$tag}:h" "f$i" "v$i" }
    R $owner HDEL "{$tag}:h" f3
    $c set "{$tag}:gone" x
    R $owner DEL "{$tag}:gone"
}

proc mm_clusters_converged {} {
    expr {[mm_xor_digest {0 1}] == [mm_xor_digest {4 5}] && [s 0 mm_digest] eq [s -2 mm_digest] &&
          [s -1 mm_digest] eq [s -3 mm_digest]}
}

# Cluster A: R0 and R1, R2 replicates R0, R3 replicates R1. Cluster B: R4 and R5. The tests count the MVCC state of
# slots, so the tombstone GC is paused (DEBUG MM-GC-PAUSE), also after a restart.
mm_start_two_clusters 2 2 2 0 {tags {"repl external:skip cluster"}} {
    for {set i 0} {$i < 6} {incr i} { R $i DEBUG MM-GC-PAUSE 1 }
    set ca [valkey_cluster 127.0.0.1:[srv 0 port]]
    set cb [valkey_cluster 127.0.0.1:[srv -4 port]]
    set id0 [R 0 CLUSTER MYID]
    set id1 [R 1 CLUSTER MYID]
    set used {}

    test "MM cluster: legacy slot migration is refused (CLUSTER SETSLOT MIGRATING and IMPORTING)" {
        lassign [mm_tag_on 0] tag slot
        assert_error "*legacy slot migration is not supported*MIGRATESLOTS*" {R 0 CLUSTER SETSLOT $slot MIGRATING $id1}
        assert_error "*legacy slot migration is not supported*MIGRATESLOTS*" {R 1 CLUSTER SETSLOT $slot IMPORTING $id0}
        assert_equal $id0 [lindex [R 0 CLUSTER NODES] 0 0 0]
        assert_equal {} [R 0 CLUSTER GETSLOTMIGRATIONS]
    }

    test "MM cluster: an atomic slot migration moves the MVCC state of the slot (clocks, tombstones, element clocks, flush clock)" {
        R 1 CONFIG SET appendonly yes
        waitForBgrewriteaof [srv -1 client]
        R 0 FLUSHALL
        lassign [mm_tag_on 0] tag slot
        lappend used $slot
        mm_fill_slot $ca 0 $tag
        wait_for_condition 100 100 {
            [mm_clusters_converged] && [$cb hlen "{$tag}:h"] == 9 && [s 0 mvcc_key_clock_entries] == 22
        } else {
            fail "the clusters did not converge before the migration"
        }
        set clocks0 [s 0 mvcc_key_clock_entries]
        set clocks1 [s -1 mvcc_key_clock_entries]
        set flush0 [s 0 mvcc_slot_flush_clocks]
        set flush1 [s -1 mvcc_slot_flush_clocks]
        assert_morethan $flush0 0
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        wait_for_condition 200 50 {
            [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 21 && [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 &&
            [s 0 mvcc_key_clock_entries] == $clocks0 - 22
        } else {
            fail "the slot did not move with its MVCC state"
        }
        assert_equal [expr {$clocks1 + 22}] [s -1 mvcc_key_clock_entries]
        assert_equal 1 [s -1 mvcc_key_elems_entries]
        assert_equal 0 [s 0 mvcc_key_elems_entries]
        assert_equal [expr {$flush1 + 1}] [s -1 mvcc_slot_flush_clocks]
        assert_equal [expr {$flush0 - 1}] [s 0 mvcc_slot_flush_clocks]
        wait_for_condition 100 100 {
            [mm_clusters_converged] && [s -3 mvcc_key_clock_entries] == [s -1 mvcc_key_clock_entries] &&
            [s -2 mvcc_key_clock_entries] == [s 0 mvcc_key_clock_entries]
        } else {
            fail "the clock digests do not match after the migration"
        }
        assert_equal v5 [$cb get "{$tag}:s5"]
        assert_equal v5 [$ca get "{$tag}:s5"]
        assert_equal 9 [$ca hlen "{$tag}:h"]
        verify_log_message 0 "*dropping the MVCC state of 1 slots that another node owns*" 0
    }

    test "MM cluster: the target keeps the migrated MVCC state after a restart from its AOF" {
        set digest1 [s -1 mm_digest]
        set clocks1 [s -1 mvcc_key_clock_entries]
        R 1 CONFIG REWRITE
        exec kill -9 [srv -1 pid]
        restart_server -1 true false
        R 1 DEBUG MM-GC-PAUSE 1
        assert_equal $digest1 [s -1 mm_digest]
        assert_equal $clocks1 [s -1 mvcc_key_clock_entries]
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 0 4] && [s -1 mm_restart_repair] == 0
        } else {
            fail "cluster A is not ok after the restart"
        }
    }

    test "MM cluster: writes of the peer cluster during an atomic slot migration reach the target" {
        lassign [mm_tag_on 0 $used] tag slot
        lappend used $slot
        mm_fill_slot $ca 0 $tag
        wait_for_condition 100 100 {
            [mm_clusters_converged] && [$cb get "{$tag}:s19"] eq "v19"
        } else {
            fail "the clusters did not converge before the migration"
        }
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        mm_wait_migration_state 0 $slot waiting-to-pause
        for {set i 0} {$i < 20} {incr i} { $cb set "{$tag}:b$i" "b$i" }
        $cb hset "{$tag}:h" f3 fromB
        R 4 DEL "{$tag}:s0"
        $ca set "{$tag}:a" fromA
        wait_for_condition 100 50 {
            [R 0 GET "{$tag}:b19"] eq "b19" && [R 0 EXISTS "{$tag}:s0"] == 0 && [R 0 HGET "{$tag}:h" f3] eq "fromB"
        } else {
            fail "the source did not get the writes of cluster B"
        }
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 50 {
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 41
        } else {
            fail "the slot did not move: [R 1 CLUSTER COUNTKEYSINSLOT $slot] keys on the target"
        }
        assert_equal b19 [R 1 GET "{$tag}:b19"]
        assert_equal 0 [R 1 EXISTS "{$tag}:s0"]
        assert_equal fromB [R 1 HGET "{$tag}:h" f3]
        assert_equal fromA [R 1 GET "{$tag}:a"]
        wait_for_condition 100 100 {
            [mm_clusters_converged]
        } else {
            fail "the clock digests do not match after the migration"
        }
    }

    test "MM cluster: an atomic slot migration moves the list IDs, and list writes of both clusters converge" {
        lassign [mm_tag_on 0 $used] tag slot
        lappend used $slot
        set l "{$tag}:list"
        set l2 "{$tag}:list2"
        $ca rpush $l a b c
        $cb rpush $l x
        $ca rpush $l2 a b c
        $cb rpush $l2 x y
        $cb lpop $l2
        wait_for_condition 100 50 {
            [$ca llen $l] == 4 && [$ca lrange $l 0 -1] eq [$cb lrange $l 0 -1] && [$ca llen $l2] == 4 && [$ca lrange $l2 0 -1] eq [$cb lrange $l2 0 -1]
        } else {
            fail "the list did not converge before the migration"
        }
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        mm_wait_migration_state 0 $slot waiting-to-pause
        $ca lpush $l s1
        $cb rpush $l p1
        $ca lpop $l
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 50 {
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 2
        } else {
            fail "the slot did not move"
        }
        $cb rpop $l2
        $cb rpush $l2 z
        R 1 lpush $l2 h
        $ca rpush $l a2
        $cb lpush $l b2
        R 1 lmove $l $l left right
        R 3 readonly
        $cb rpop $l
        wait_for_condition 100 50 {
            [R 1 lrange $l 0 -1] eq [$cb lrange $l 0 -1] && [R 3 lrange $l 0 -1] eq [R 1 lrange $l 0 -1] && [R 1 llen $l] == 6 &&
            [R 1 lrange $l2 0 -1] eq [$cb lrange $l2 0 -1] && [R 3 lrange $l2 0 -1] eq [R 1 lrange $l2 0 -1] && [R 1 llen $l2] == 5
        } else {
            fail "the lists differ after the migration: A=[R 1 lrange $l 0 -1] [R 1 lrange $l2 0 -1] B=[$cb lrange $l 0 -1] [$cb lrange $l2 0 -1]"
        }
        foreach i {1 3 4 5} { assert_equal 0 [s [expr {-$i}] mm_list_resyncs] }
        assert_equal 0 [s -1 mm_list_fallbacks]
    }

    test "MM cluster: an atomic slot migration moves the logs of partial writes, and partial writes of both clusters converge" {
        lassign [mm_tag_on 0 $used] tag slot
        lappend used $slot
        set s "{$tag}:ops"
        set n "{$tag}:cnt"
        set h "{$tag}:hops"
        $ca set $s base
        $ca set $n 0
        $ca hset $h f 0
        wait_for_condition 100 50 {
            [$cb get $s] eq {base} && [$cb get $n] eq {0} && [$cb hget $h f] eq {0}
        } else {
            fail "the keys did not converge before the migration"
        }
        set s2 "{$tag}:ops2"
        set bad "{$tag}:bad"
        $ca set $s2 base
        wait_for_condition 100 50 {[$cb get $s2] eq {base}} else {fail "$s2 did not converge"}
        set tb [clock microseconds]
        after 2
        $ca append $s p
        $cb append $s q
        $ca append $s2 p
        $cb append $s2 q
        wait_for_condition 100 50 {
            [$ca get $s] eq {basepq} && [$cb get $s] eq {basepq} && [$ca get $s2] eq {basepq} && [$cb get $s2] eq {basepq}
        } else {
            fail "the partial writes did not converge before the migration: A=[$ca get $s] B=[$cb get $s]"
        }
        set bidx [expr {[mm_slot_owner_port 4 $slot] == [srv -4 port] ? 4 : 5}]
        set before [s 0 mm_ops_keys]
        set peer [valkey_client 0]
        assert_equal OK [$peer replconf capa rreplay-peer]
        set tbad [clock microseconds]
        $peer rreplay 9999999999999999999999999999999999999999 0 1 $tbad MMOP $bad $tbad 9999999999999999999999999999999999999999 INCRBY notanumber
        $peer close
        assert_equal 0 [R 0 exists $bad]
        set src_keys [s 0 mm_ops_keys]
        assert_equal [expr {$before + 1}] $src_keys
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        mm_wait_migration_state 0 $slot waiting-to-pause
        set t1 [clock microseconds]
        after 2
        foreach c [list $ca $cb $ca $cb] tag2 {a b c d} {
            $c append $s $tag2
            $c incr $n
            $c hincrby $h f 1
        }
        foreach idx [list 0 $bidx] {
            set peer [valkey_client -$idx]
            assert_equal OK [$peer replconf capa rreplay-peer]
            $peer rreplay 5555555555555555555555555555555555555555 0 1 $t1 MMOP $s $t1 5555555555555555555555555555555555555555 APPEND X
            $peer close
        }
        wait_for_condition 100 50 {
            [string first X [R 0 get $s]] == 6
        } else {
            fail "the old partial write did not rewind the source: [R 0 get $s]"
        }
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 50 {
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 4
        } else {
            fail "the slot did not move"
        }
        foreach c [list $ca $cb] tag2 {e f} {
            $c append $s $tag2
            $c incr $n
            $c hincrby $h f 1
        }
        R 1 append $s g
        R 1 incr $n
        R 1 hincrby $h f 1
        set t0 [expr {$t1 - 1}]
        foreach idx [list 1 $bidx] {
            set peer [valkey_client -$idx]
            assert_equal OK [$peer replconf capa rreplay-peer]
            $peer rreplay 6666666666666666666666666666666666666666 0 1 $t0 MMOP $s $t0 6666666666666666666666666666666666666666 APPEND Y
            $peer close
        }
        foreach idx [list 1 $bidx] {
            set peer [valkey_client -$idx]
            assert_equal OK [$peer replconf capa rreplay-peer]
            $peer rreplay 7777777777777777777777777777777777777777 0 1 $tb MMOP $s $tb 7777777777777777777777777777777777777777 APPEND Z
            $peer rreplay 7777777777777777777777777777777777777777 0 2 $tb MMOP $s2 $tb 7777777777777777777777777777777777777777 APPEND W
            $peer close
        }
        R 3 readonly
        wait_for_condition 100 50 {
            [R 1 get $n] == 7 && [$cb get $n] == 7 && [R 3 get $n] == 7 &&
            [R 1 get $s] eq [$cb get $s] && [R 3 get $s] eq [R 1 get $s] && [R 1 strlen $s] == 16 &&
            [R 1 hget $h f] == 7 && [$cb hget $h f] == 7 && [R 3 hget $h f] == 7
        } else {
            fail "the keys differ after the migration: A=[R 1 get $s] [R 1 get $n] [R 1 hget $h f] B=[$cb get $s] [$cb get $n] [$cb hget $h f]"
        }
        assert_equal baseZpqYX [string range [R 1 get $s] 0 8]
        wait_for_condition 100 50 {
            [s 0 mm_ops_keys] == $src_keys - 3
        } else {
            fail "the source kept the logs of the slot that it gave away: [s 0 mm_ops_keys] (before: $src_keys)"
        }
        assert_morethan [s -1 mm_ops_keys] 3
        wait_for_condition 100 50 {
            [R 1 get $s2] eq {baseWpq} && [$cb get $s2] eq {baseWpq} && [R 3 get $s2] eq {baseWpq}
        } else {
            fail "$s2 differs after the migration: A=[R 1 get $s2] B=[$cb get $s2] R3=[R 3 get $s2]"
        }
        assert_equal {a b c d e f g} [lsort [split [string range [R 1 get $s] 9 end] {}]]
    }

    test "MM cluster: during an atomic slot migration a partial write sends only its entry, a rewind only its change, and the target AOF keeps the log" {
        lassign [mm_tag_on 0 $used] tag slot
        lappend used $slot
        set s "{$tag}:long"
        set n "{$tag}:lcnt"
        set h "{$tag}:lh"
        R 1 CONFIG SET appendonly yes
        waitForBgrewriteaof [srv -1 client]
        $ca set $s base
        $ca set $n 0
        $ca hset $h f 0
        wait_for_condition 100 50 {
            [$cb get $s] eq {base} && [$cb get $n] eq {0} && [$cb hget $h f] eq {0}
        } else {
            fail "the keys did not converge before the migration"
        }
        set tl [clock microseconds]
        after 2
        for {set i 0} {$i < 300} {incr i} {
            $ca append $s a
            $ca incr $n
            $ca hincrbyfloat $h f 1
        }
        set bidx [expr {[mm_slot_owner_port 4 $slot] == [srv -4 port] ? 4 : 5}]
        wait_for_condition 100 50 {
            [$cb get $n] == 300 && [$cb hget $h f] == 300
        } else {
            fail "the partial writes did not converge before the migration"
        }
        set tgt_entries [s -1 mm_ops_entries]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        mm_wait_migration_state 0 $slot waiting-to-pause
        set calls [mm_cmdstat_calls 1 mvccstate]
        set aof [s -1 aof_current_size]
        set tm [clock microseconds]
        after 2
        for {set i 0} {$i < 100} {incr i} {
            $ca append $s x
            $ca incr $n
            $ca hincrbyfloat $h f 1
        }
        for {set i 0} {$i < 20} {incr i} {
            $cb incr $n
            $cb hset $h g$i v
        }
        foreach idx [list 0 $bidx] {
            set peer [valkey_client -$idx]
            assert_equal OK [$peer replconf capa rreplay-peer]
            $peer rreplay 4444444444444444444444444444444444444444 0 1 $tl MMOP $s $tl 4444444444444444444444444444444444444444 APPEND X
            $peer rreplay 4444444444444444444444444444444444444444 0 2 $tl MMOP $h $tl 4444444444444444444444444444444444444444 HINCRBYFLOAT f 0.5
            $peer close
        }
        set want [string cat baseX [string repeat a 300] [string repeat x 100]]
        wait_for_condition 100 50 {
            [R 0 get $s] eq $want && [R 0 hget $h f] == 400.5 && [R 0 get $n] == 420 && [R 0 hlen $h] == 21
        } else {
            fail "the source did not apply the writes: [R 0 hget $h f] [R 0 get $n]"
        }
        foreach idx [list 0 $bidx] {
            set peer [valkey_client -$idx]
            assert_equal OK [$peer replconf capa rreplay-peer]
            for {set i 0} {$i < 20} {incr i} {
                set t [expr {$tm + $i}]
                $peer rreplay 4444444444444444444444444444444444444444 0 [expr {$i + 3}] $t MMOP $h $t 4444444444444444444444444444444444444444 HINCRBYFLOAT f 0.125
            }
            $peer close
        }
        wait_for_condition 100 50 {
            [R 0 hget $h f] == 403
        } else {
            fail "the source did not apply the late writes: [R 0 hget $h f]"
        }
        set src_entries [s 0 mm_ops_entries]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 50 {
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 3
        } else {
            fail "the slot did not move"
        }
        wait_for_condition 100 50 {
            [s 0 mm_ops_entries] < $src_entries
        } else {
            fail "the source kept the logs of the slot that it gave away"
        }
        assert_equal [expr {$src_entries - [s 0 mm_ops_entries]}] [expr {[s -1 mm_ops_entries] - $tgt_entries}]
        set tgt_entries [s -1 mm_ops_entries]
        assert_lessthan [expr {[mm_cmdstat_calls 1 mvccstate] - $calls}] 60
        assert_lessthan [expr {[s -1 aof_current_size] - $aof}] 1000000
        assert_equal $want [R 1 get $s]
        assert_equal 403 [R 1 hget $h f]
        assert_equal 420 [R 1 get $n]
        assert_equal 21 [R 1 hlen $h]
        R 1 CONFIG REWRITE
        exec kill -9 [srv -1 pid]
        restart_server -1 true false
        assert_equal $tgt_entries [s -1 mm_ops_entries]
        R 1 DEBUG MM-GC-PAUSE 1
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 0 4] && [s -1 mm_restart_repair] == 0
        } else {
            fail "cluster A is not ok after the restart"
        }
        assert_equal $want [R 1 get $s]
        assert_equal 403 [R 1 hget $h f]
        set t2 [expr {$tl - 1}]
        foreach idx [list 1 $bidx] {
            set peer [valkey_client -$idx]
            assert_equal OK [$peer replconf capa rreplay-peer]
            $peer rreplay 3333333333333333333333333333333333333333 0 1 $t2 MMOP $s $t2 3333333333333333333333333333333333333333 APPEND Y
            $peer rreplay 3333333333333333333333333333333333333333 0 2 $t2 MMOP $h $t2 3333333333333333333333333333333333333333 HINCRBYFLOAT f 0.25
            $peer close
        }
        set want [string cat baseYX [string repeat a 300] [string repeat x 100]]
        R 3 readonly
        wait_for_condition 100 50 {
            [R 1 get $s] eq $want && [$cb get $s] eq $want && [R 3 get $s] eq $want &&
            [R 1 hget $h f] == 403.25 && [$cb hget $h f] == 403.25 && [R 3 hget $h f] == 403.25
        } else {
            fail "the logs differ after the migration: A=[R 1 hget $h f] B=[$cb hget $h f] R3=[R 3 hget $h f]"
        }
    }

    test "MM cluster: an atomic slot migration moves a stream with its consumer group, and stream writes of both clusters converge" {
        lassign [mm_tag_on 0 $used] tag slot
        lappend used $slot
        set x "{$tag}:stream"
        set repairs [list [s 0 mvcc_sequence_repairs] [s -1 mvcc_sequence_repairs] [s -4 mvcc_sequence_repairs]]
        $ca xadd $x * f a1
        $cb xadd $x * f b1
        $ca xadd $x * f a2
        wait_for_condition 100 50 {
            [$ca xlen $x] == 3 && [$cb xlen $x] == 3
        } else {
            fail "the stream did not converge before the migration"
        }
        R 0 xgroup create $x g 0
        R 0 xreadgroup group g c1 count 2 streams $x >
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        mm_wait_migration_state 0 $slot waiting-to-pause
        $ca xadd $x * f a3
        $cb xadd $x * f b2
        R 0 xack $x g [lindex [lindex [R 0 xrange $x - + count 1] 0] 0]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 50 {
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 1
        } else {
            fail "the slot did not move"
        }
        $ca xadd $x * f a4
        $cb xadd $x * f b3
        R 3 readonly
        wait_for_condition 100 50 {
            [R 1 xlen $x] == 7 && [R 1 xrange $x - +] eq [$cb xrange $x - +] && [R 3 xrange $x - +] eq [R 1 xrange $x - +]
        } else {
            fail "the streams differ after the migration: A=[R 1 xrange $x - +] B=[$cb xrange $x - +]"
        }
        assert_equal 1 [lindex [R 1 xpending $x g] 0]
        assert_equal 1 [lindex [R 3 xpending $x g] 0]
        set owners 0
        foreach i {4 5} {
            if {[R $i CLUSTER COUNTKEYSINSLOT $slot] == 0} continue
            incr owners
            assert_equal {} [R $i xinfo groups $x]
        }
        assert_equal 1 $owners
        assert_equal $repairs [list [s 0 mvcc_sequence_repairs] [s -1 mvcc_sequence_repairs] [s -4 mvcc_sequence_repairs]]
    }

    test "MM cluster: the target drops the MVCC state of a cancelled import" {
        lassign [mm_tag_on 0 $used] tag slot
        lappend used $slot
        mm_fill_slot $ca 0 $tag
        wait_for_condition 100 100 {
            [mm_clusters_converged]
        } else {
            fail "the clusters did not converge before the migration"
        }
        set clocks1 [s -1 mvcc_key_clock_entries]
        set digest1 [s -1 mm_digest]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        mm_wait_migration_state 0 $slot waiting-to-pause
        wait_for_condition 100 50 {
            [s -1 mvcc_key_clock_entries] == $clocks1 + 22 && [s -3 mvcc_key_clock_entries] == $clocks1 + 22
        } else {
            fail "the target did not get the MVCC state of the snapshot"
        }
        R 0 CLUSTER CANCELSLOTMIGRATIONS
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 50 {
            [s -1 mvcc_key_clock_entries] == $clocks1 && [s -3 mvcc_key_clock_entries] == $clocks1 &&
            [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 0
        } else {
            fail "the target did not drop the state of the cancelled import: [s -1 mvcc_key_clock_entries] clocks"
        }
        assert_equal $digest1 [s -1 mm_digest]
        assert_equal 21 [R 0 CLUSTER COUNTKEYSINSLOT $slot]
        wait_for_condition 100 100 {
            [mm_clusters_converged]
        } else {
            fail "the clock digests do not match after the cancelled migration"
        }
    }

    test "MM cluster: a flush from the peer cluster during an atomic slot migration fails the migration" {
        lassign [mm_tag_on 0 $used] tag slot
        lappend used $slot
        mm_fill_slot $ca 0 $tag
        wait_for_condition 100 100 {
            [mm_clusters_converged]
        } else {
            fail "the clusters did not converge before the migration"
        }
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        mm_wait_migration_state 0 $slot waiting-to-pause
        R 4 FLUSHALL
        mm_wait_migration_state 0 $slot failed
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 50 {
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 0 &&
            [R 4 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [mm_clusters_converged]
        } else {
            fail "the flush did not remove the keys of the slot on both clusters"
        }
        assert_equal [srv 0 port] [mm_slot_owner_port 0 $slot]
        assert_match "*flushed*" [mm_migration_field 0 $slot message]
    }

    test "MM cluster: a full sync with merge on the source waits for the end of an atomic slot migration, and the slot moves" {
        lassign [mm_tag_on 1 $used] tag slot
        lappend used $slot
        mm_fill_slot $ca 1 $tag
        wait_for_condition 100 100 {
            [mm_clusters_converged] && [s -1 mm_cluster_merge] eq "none"
        } else {
            fail "the clusters did not converge before the migration"
        }
        set merges [s -1 mm_cluster_merges]
        R 1 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 1 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id0
        mm_wait_migration_state 1 $slot waiting-to-pause
        R 5 CONFIG REWRITE
        exec kill -9 [srv -5 pid]
        restart_server -5 true false
        R 5 DEBUG MM-GC-PAUSE 1
        wait_for_condition 200 100 {
            [string match "*state=wait-export*" [s -1 mm_cluster_merge]]
        } else {
            fail "the merge of the source does not wait for the export: [s -1 mm_cluster_merge]"
        }
        after 1500
        assert_equal $merges [s -1 mm_cluster_merges]
        assert_equal waiting-to-pause [mm_migration_state 1 $slot]
        R 1 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        mm_wait_migration_state 1 $slot success
        wait_for_condition 200 100 {
            [s -1 mm_cluster_merges] > $merges && [s -1 mm_cluster_merge] eq "none" && [s -5 mm_restart_repair] == 0 &&
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 21 && [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [mm_clusters_converged]
        } else {
            fail "the clusters did not converge after the migration and the merge"
        }
        assert_equal success [mm_migration_state 0 $slot]
    }

    test "MM cluster: a full sync with merge on the source waits for an atomic slot migration at most repl-timeout, then fails it" {
        lassign [mm_tag_on 1 $used] tag slot
        lappend used $slot
        mm_fill_slot $ca 1 $tag
        wait_for_condition 100 100 {
            [mm_clusters_converged] && [s -1 mm_cluster_merge] eq "none" && [s -5 mm_restart_repair] == 0
        } else {
            fail "the clusters did not converge before the migration"
        }
        set merges [s -1 mm_cluster_merges]
        set timeout [lindex [R 1 CONFIG GET repl-timeout] 1]
        R 1 CONFIG SET repl-timeout 5
        R 1 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 1 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id0
        mm_wait_migration_state 1 $slot waiting-to-pause
        R 5 CONFIG REWRITE
        exec kill -9 [srv -5 pid]
        restart_server -5 true false
        R 5 DEBUG MM-GC-PAUSE 1
        wait_for_condition 300 100 {
            [s -1 mm_cluster_merges] > $merges
        } else {
            fail "the source did not merge from the restarted peer node"
        }
        R 1 CONFIG SET repl-timeout $timeout
        assert_equal failed [mm_migration_state 1 $slot]
        set reason "A multi-master merge waited longer than repl-timeout for the slot export"
        assert_equal $reason [mm_migration_field 1 $slot message]
        R 1 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 100 {
            [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 21 && [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 &&
            [s -5 mm_restart_repair] == 0 && [s -1 mm_cluster_merge] eq "none" && [mm_clusters_converged]
        } else {
            fail "the clusters did not converge after the failed migration"
        }
        set merges [s -1 mm_cluster_merges]
        exec kill -9 [srv -5 pid]
        restart_server -5 true false
        R 5 DEBUG MM-GC-PAUSE 1
        wait_for_condition 200 100 {
            [s -1 mm_cluster_merges] > $merges && [s -1 mm_cluster_merge] eq "none" && [s -5 mm_restart_repair] == 0
        } else {
            fail "the source did not merge again from the restarted peer node"
        }
        assert_equal failed [mm_migration_state 1 $slot]
        assert_equal $reason [mm_migration_field 1 $slot message]
    }

    test "MM cluster: a full sync with merge on the target during an atomic slot migration keeps the import, and the writes of the source during the merge reach the target" {
        lassign [mm_tag_on 0 $used] tag slot
        lappend used $slot
        mm_fill_slot $ca 0 $tag
        wait_for_condition 100 100 {
            [mm_clusters_converged] && [s -5 mm_restart_repair] == 0 && [s -1 mm_cluster_merge] eq "none"
        } else {
            fail "the clusters did not converge before the migration"
        }
        set merges [s -1 mm_cluster_merges]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        mm_wait_migration_state 0 $slot waiting-to-pause
        mm_wait_migration_state 1 $slot waiting-for-paused
        assert_equal 21 [R 1 CLUSTER COUNTKEYSINSLOT $slot]
        R 1 DEBUG MM-MERGE-LOAD-DELAY 3000
        set r5_old [mm_origin_id_of 5]
        R 5 CONFIG REWRITE
        exec kill -9 [srv -5 pid]
        restart_server -5 true false
        R 5 DEBUG MM-GC-PAUSE 1
        wait_for_condition 200 50 {
            [s -1 loading] eq 1
        } else {
            fail "the target does not merge from the restarted peer node"
        }
        for {set i 0} {$i < 10} {incr i} { R 0 SET "{$tag}:m$i" "v$i" }
        wait_for_condition 200 100 {
            [s -1 mm_cluster_merges] > $merges
        } else {
            fail "the merge of the target did not end"
        }
        R 1 DEBUG MM-MERGE-LOAD-DELAY 0
        assert_equal waiting-for-paused [mm_migration_state 1 $slot]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        mm_wait_migration_state 0 $slot success
        mm_wait_migration_state 1 $slot success
        wait_for_condition 200 100 {
            [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 31 && [R 3 CLUSTER COUNTKEYSINSLOT $slot] == 31 &&
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [s -5 mm_restart_repair] == 0 &&
            [s -1 mm_cluster_merge] eq "none" && [mm_clusters_converged]
        } else {
            fail "the clusters did not converge after the migration: [R 1 CLUSTER COUNTKEYSINSLOT $slot] keys on the target"
        }
        assert_equal v9 [R 1 GET "{$tag}:m9"]
        set r5_new [mm_origin_id_of 5]
        assert_not_equal $r5_old $r5_new
        assert {$r5_old ni [mm_origin_ids 1]}
        assert {$r5_new in [mm_origin_ids 1]}
        foreach i {0 1 4 5} {
            assert {[mm_origin_id_of $i] ni [mm_origin_ids $i]}
        }
        wait_for_condition 100 100 {
            [R 3 DEBUG DIGEST] eq [R 1 DEBUG DIGEST]
        } else {
            fail "the replica of the target does not have the same data"
        }
    }

    # R1 throttles the import client of slot x (repl-throttling-enabled, its replica R3 is stopped), and a merge of R1
    # ends while the import client of slot y kept frames (replicationMMQueueHeldLinks()). The end of the merge must not
    # queue the throttled import client again: processUnblockedClients() asserts that a client is not throttled. The
    # throttler lets it go on when it releases it.
    test "MM cluster: the end of a merge does not queue again a slot import that the replication throttler holds" {
        lassign [mm_tag_on 0 $used] tagx slotx
        lappend used $slotx
        lassign [mm_tag_on 0 $used] tagy sloty
        lappend used $sloty
        lassign [mm_tag_on 1 $used] tagw slotw
        lappend used $slotw
        for {set i 0} {$i < 5} {incr i} { $ca set "{$tagx}:k$i" "v$i" }
        for {set i 0} {$i < 5} {incr i} { $ca set "{$tagy}:k$i" "v$i" }
        wait_for_condition 100 100 {
            [mm_clusters_converged] && [s -5 mm_restart_repair] == 0 && [s -1 mm_cluster_merge] eq "none"
        } else {
            fail "the clusters did not converge before the migrations"
        }
        set merges [s -1 mm_cluster_merges]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slotx $slotx NODE $id1
        mm_wait_migration_state 0 $slotx waiting-to-pause
        mm_wait_migration_state 1 $slotx waiting-for-paused
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $sloty $sloty NODE $id1
        mm_wait_migration_state 0 $sloty waiting-to-pause
        mm_wait_migration_state 1 $sloty waiting-for-paused

        set obuf [lindex [R 1 CONFIG GET client-output-buffer-limit] 1]
        R 1 CONFIG SET repl-throttling-enabled yes
        R 1 CONFIG SET client-output-buffer-limit "replica 1024mb 1mb 3600"
        pause_process [srv -3 pid]
        set val [string repeat x 2000]
        set writer [valkey_deferring_client -1]
        $writer CLIENT ID
        set wid [$writer read]
        for {set i 0} {$i < 2500} {incr i} { $writer set "{$tagw}:c$i" $val }
        for {set i 0} {$i < 2500} {incr i} { $writer read }
        wait_for_condition 50 100 {
            [getInfoProperty [R 1 INFO throttling] repl_throttle_rate] >= 0
        } else {
            resume_process [srv -3 pid]
            fail "the replication throttler of R1 did not start"
        }
        set n 0
        wait_for_condition 100 50 {
            [mm_nudge_throttled 1 $writer $wid $tagw n]
        } else {
            resume_process [srv -3 pid]
            fail "the writer of R1 was not throttled"
        }
        wait_for_condition 600 100 {
            [getInfoProperty [R 1 INFO throttling] repl_throttle_rate] < 1
        } else {
            resume_process [srv -3 pid]
            fail "the replication throttler of R1 did not go below 1 command per second"
        }
        for {set i 0} {$i < 200} {incr i} { $ca set "{$tagx}:t$i" $val }
        wait_for_condition 100 50 {
            [regexp {flags=[^ ]*i[^ ]*h|flags=[^ ]*h[^ ]*i} [R 1 CLIENT LIST]]
        } else {
            resume_process [srv -3 pid]
            fail "the import client of slot $slotx on R1 was not throttled"
        }

        R 1 DEBUG MM-MERGE-LOAD-DELAY 3000
        R 5 CONFIG REWRITE
        exec kill -9 [srv -5 pid]
        restart_server -5 true false
        R 5 DEBUG MM-GC-PAUSE 1
        wait_for_condition 200 50 {
            [s -1 loading] eq 1
        } else {
            resume_process [srv -3 pid]
            fail "the target does not merge from the restarted peer node"
        }
        for {set i 0} {$i < 10} {incr i} { R 0 SET "{$tagy}:m$i" "v$i" }
        wait_for_condition 200 100 {
            [s -1 mm_cluster_merges] > $merges
        } else {
            resume_process [srv -3 pid]
            fail "the merge of the target did not end"
        }
        R 1 DEBUG MM-MERGE-LOAD-DELAY 0
        assert_equal 0 [count_log_message -1 "ASSERTION FAILED"]

        R 1 CONFIG SET repl-throttling-enabled no
        R 1 CONFIG SET client-output-buffer-limit $obuf
        resume_process [srv -3 pid]
        $writer close
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        mm_wait_migration_state 0 $slotx success
        mm_wait_migration_state 1 $slotx success
        mm_wait_migration_state 0 $sloty success
        mm_wait_migration_state 1 $sloty success
        wait_for_condition 300 100 {
            [R 1 CLUSTER COUNTKEYSINSLOT $slotx] == 205 && [R 1 CLUSTER COUNTKEYSINSLOT $sloty] == 15 &&
            [R 0 CLUSTER COUNTKEYSINSLOT $slotx] == 0 && [R 0 CLUSTER COUNTKEYSINSLOT $sloty] == 0 &&
            [s -3 master_link_status] eq "up" && [s -5 mm_restart_repair] == 0 &&
            [s -1 mm_cluster_merge] eq "none" && [mm_clusters_converged]
        } else {
            fail "the clusters did not converge after the migrations: [R 1 CLUSTER COUNTKEYSINSLOT $slotx] keys of slot $slotx"
        }
        assert_equal $val [R 1 GET "{$tagx}:t199"]
        assert_equal v9 [R 1 GET "{$tagy}:m9"]
        wait_for_condition 100 100 {
            [R 3 DEBUG DIGEST] eq [R 1 DEBUG DIGEST]
        } else {
            fail "the replica of the target does not have the same data"
        }
    }

    test "MM cluster: an import that fails during a merge of the target removes the keys of the slot after the merge" {
        lassign [mm_tag_on 0 $used] tag slot
        lappend used $slot
        mm_fill_slot $ca 0 $tag
        wait_for_condition 100 100 {
            [mm_clusters_converged] && [s -5 mm_restart_repair] == 0 && [s -1 mm_cluster_merge] eq "none"
        } else {
            fail "the clusters did not converge before the migration"
        }
        set merges [s -1 mm_cluster_merges]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        mm_wait_migration_state 0 $slot waiting-to-pause
        mm_wait_migration_state 1 $slot waiting-for-paused
        assert_equal 21 [R 1 CLUSTER COUNTKEYSINSLOT $slot]
        R 1 DEBUG MM-MERGE-LOAD-DELAY 3000
        R 5 CONFIG REWRITE
        exec kill -9 [srv -5 pid]
        restart_server -5 true false
        R 5 DEBUG MM-GC-PAUSE 1
        wait_for_condition 200 50 {
            [s -1 loading] eq 1
        } else {
            fail "the target does not merge from the restarted peer node"
        }
        R 0 CLUSTER CANCELSLOTMIGRATIONS
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 100 {
            [s -1 mm_cluster_merges] > $merges
        } else {
            fail "the merge of the target did not end"
        }
        R 1 DEBUG MM-MERGE-LOAD-DELAY 0
        mm_wait_migration_state 1 $slot failed
        wait_for_condition 200 100 {
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 21 && [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 0 &&
            [R 3 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [s -5 mm_restart_repair] == 0 &&
            [s -1 mm_cluster_merge] eq "none" && [mm_clusters_converged]
        } else {
            fail "the target did not remove the keys of the failed import: [R 1 CLUSTER COUNTKEYSINSLOT $slot] keys"
        }
        assert_equal [srv 0 port] [mm_slot_owner_port 0 $slot]
    }

    # The restarted peer node R5 merges from R1 (first contact) while R1 imports a slot. The RDB of the session has no
    # slot import (an RDB of the old version of a session cannot store it) and no data of the importing slot.
    test "MM cluster: a node that imports a slot serves the RDB of a merge session at once, without the import and the data of the slot" {
        lassign [mm_tag_on 0 $used] tag slot
        lappend used $slot
        mm_fill_slot $ca 0 $tag
        wait_for_condition 100 100 {
            [mm_clusters_converged] && [s -5 mm_restart_repair] == 0 && [s -1 mm_cluster_merge] eq "none"
        } else {
            fail "the clusters did not converge before the migration"
        }
        set rdbs [s -1 mm_merge_session_import_rdbs]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        mm_wait_migration_state 0 $slot waiting-to-pause
        mm_wait_migration_state 1 $slot waiting-for-paused
        assert_equal 21 [R 1 CLUSTER COUNTKEYSINSLOT $slot]
        R 5 CONFIG REWRITE
        exec kill -9 [srv -5 pid]
        restart_server -5 true false
        R 5 DEBUG MM-GC-PAUSE 1
        wait_for_condition 150 100 {
            [s -5 mm_cluster_merges] > 0 && [s -5 mm_cluster_merge] eq "none" && [s -5 mm_repair_queue] == 0
        } else {
            fail "the restarted peer node did not merge from the node that imports a slot: [s -5 mm_cluster_merge], [s -5 mm_cluster_merge_failures] failures"
        }
        assert_equal 0 [s -5 mm_cluster_merge_failures]
        assert_equal waiting-for-paused [mm_migration_state 1 $slot]
        assert {[s -1 mm_merge_session_import_rdbs] > $rdbs}
        assert_equal {} [R 5 CLUSTER GETSLOTMIGRATIONS]
        assert_equal 0 [R 5 CLUSTER COUNTKEYSINSLOT $slot]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        mm_wait_migration_state 0 $slot success
        mm_wait_migration_state 1 $slot success
        wait_for_condition 200 100 {
            [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 21 && [R 3 CLUSTER COUNTKEYSINSLOT $slot] == 21 &&
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [s -5 mm_restart_repair] == 0 &&
            [s -1 mm_cluster_merge] eq "none" && [s -5 mm_cluster_merge] eq "none" && [mm_clusters_converged]
        } else {
            fail "the clusters did not converge after the migration: [R 1 CLUSTER COUNTKEYSINSLOT $slot] keys on the target"
        }
        assert_equal {} [R 5 CLUSTER GETSLOTMIGRATIONS]
        assert_equal v7 [$cb get "{$tag}:s7"]
        assert_equal 9 [$cb hlen "{$tag}:h"]
        assert_equal 0 [$cb exists "{$tag}:gone"]
    }

    # The source A0 removes the log entries of a counter and an APPEND string with its GC (floor above the writes). The
    # target A1 has a lower floor, and the owner of the slot in cluster B (GC paused, floor 0) keeps its entries. After
    # the migration the merges of A1 with that owner (first contact, and the restart repair of A1 from its AOF) must not
    # apply these entries again.
    test "MM cluster: an atomic slot migration carries the GC marks of the keys, and a merge of the target does not apply again the partial writes that the GC of the source put in the values" {
        R 1 CONFIG SET appendonly yes
        waitForBgrewriteaof [srv -1 client]
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 4 2] && [s -5 mm_restart_repair] == 0
        } else {
            fail "the merges before the test did not complete"
        }
        lassign [mm_tag_on 0 $used] tag slot
        lappend used $slot
        set b [expr {[mm_slot_owner_port 4 $slot] == [srv -4 port] ? 4 : 5}]
        set t0 [expr {[getInfoProperty [R 0 INFO replication multimaster] mvcc_clock] + 1}]
        $ca set "{$tag}:c" 0
        $ca set "{$tag}:a" x
        for {set i 0} {$i < 10} {incr i} {
            $ca incrby "{$tag}:c" 1
            $ca append "{$tag}:a" y
        }
        set want "x[string repeat y 10]"
        wait_for_condition 100 50 {
            [R $b GET "{$tag}:c"] eq 10 && [R $b GET "{$tag}:a"] eq $want
        } else {
            fail "the owner of the slot in cluster B did not get the writes"
        }
        set marks0 [s 0 mm_ops_gc_marks]
        assert_equal OK [R 0 DEBUG MM-OPS-GC [expr {[getInfoProperty [R 0 INFO replication multimaster] mvcc_clock] + 1}]]
        assert {[s 0 mm_ops_gc_marks] >= $marks0 + 2}
        assert_equal OK [R 1 DEBUG MM-OPS-GC $t0]
        R 1 BGREWRITEAOF
        waitForBgrewriteaof [srv -1 client]
        assert_morethan $t0 [s -$b mm_ops_gc_floor]
        assert_morethan [s -$b mm_ops_entries] 0
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        wait_for_condition 200 50 {
            [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 2 && [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0
        } else {
            fail "the slot did not move"
        }
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 4 2]
        } else {
            fail "the merges after the migration did not complete"
        }
        foreach i [list 1 $b] {
            assert_equal 10 [R $i GET "{$tag}:c"]
            assert_equal $want [R $i GET "{$tag}:a"]
        }
        set merges [s -$b mm_cluster_merges]
        R 1 CONFIG REWRITE
        exec kill -9 [srv -1 pid]
        restart_server -1 true false
        R 1 DEBUG MM-GC-PAUSE 1
        wait_for_condition 200 100 {
            [s -1 mm_cluster_merges] >= 1 && [s -$b mm_cluster_merges] > $merges && [s -1 mm_restart_repair] == 0 &&
            [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 4 2]
        } else {
            fail "the restart repair of the target did not complete: [R 1 INFO replication multimaster]"
        }
        foreach i [list 1 $b] {
            assert_equal 10 [R $i GET "{$tag}:c"]
            assert_equal $want [R $i GET "{$tag}:a"]
        }
        wait_for_condition 100 100 {
            [R 3 DEBUG DIGEST] eq [R 1 DEBUG DIGEST]
        } else {
            fail "the replica of the target does not have the same data"
        }
    }

    # A0 loses a slot with large logs of partial writes to A1 (CLUSTER SETSLOT NODE and BUMPEPOCH on A1): the update of
    # the slot config deletes the keys of the dirty slot on A0 (delKeysInSlot() with lazyfree-lazy-server-del). The
    # logs of the keys go with the keys, in the lazy free thread only with lazyfree-lazy-server-del yes.
    test "MM cluster: a node that loses a slot frees the logs of partial writes of its keys with lazyfree-lazy-server-del" {
        set server_del [lindex [R 0 CONFIG GET lazyfree-lazy-server-del] 1]
        foreach flag {yes no} lazy {1 0} {
            lassign [mm_tag_on 0 $used] tag slot
            lappend used $slot
            set b [expr {[mm_slot_owner_port 4 $slot] == [srv -4 port] ? 4 : 5}]
            set keys0 [s 0 mm_ops_keys]
            set entries0 [s 0 mm_ops_entries]
            for {set k 0} {$k < 3} {incr k} {
                for {set i 0} {$i < 200} {incr i} {
                    $ca hincrby "{$tag}:h$k" "f$i" 1
                    $ca zincrby "{$tag}:z$k" 1 "m$i"
                }
            }
            $ca incr "{$tag}:c"
            wait_for_condition 100 50 {
                [R $b HLEN "{$tag}:h2"] == 200 && [R $b ZCARD "{$tag}:z2"] == 200 && [R $b GET "{$tag}:c"] eq 1
            } else {
                fail "the owner of the slot in cluster B did not get the writes"
            }
            assert_equal 7 [R 0 CLUSTER COUNTKEYSINSLOT $slot]
            assert_equal [expr {$keys0 + 7}] [s 0 mm_ops_keys]
            assert_equal [expr {$entries0 + 1201}] [s 0 mm_ops_entries]
            assert_equal OK [R 0 DEBUG MM-OPS-CHECK]
            R 0 CONFIG SET lazyfree-lazy-server-del $flag
            set lf [s 0 mm_ops_lazy_frees]
            mm_take_slot 1 $slot {0}
            wait_for_condition 100 50 {
                [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0
            } else {
                fail "A0 did not delete the keys of the slot that it lost"
            }
            verify_log_message 0 "*Deleting keys in dirty slot $slot *" 0
            assert_equal [expr {$lf + 6 * $lazy}] [s 0 mm_ops_lazy_frees] "lazy frees with lazyfree-lazy-server-del $flag"
            assert_equal $keys0 [s 0 mm_ops_keys]
            assert_equal $entries0 [s 0 mm_ops_entries]
            assert_equal 0 [R 1 CLUSTER COUNTKEYSINSLOT $slot]
            assert_equal 200 [R $b HLEN "{$tag}:h0"]
            wait_for_condition 100 50 {
                [R 2 CLUSTER COUNTKEYSINSLOT $slot] == 0
            } else {
                fail "the replica of A0 did not delete the keys of the slot"
            }
            for {set i 0} {$i < 6} {incr i} {
                wait_for_condition 100 50 {
                    [R $i DEBUG MM-OPS-CHECK] eq {OK}
                } else {
                    fail "DEBUG MM-OPS-CHECK on node $i: [R $i DEBUG MM-OPS-CHECK]"
                }
                assert_equal OK [R $i DEBUG MM-DIGEST-CHECK]
            }
        }
        R 0 CONFIG SET lazyfree-lazy-server-del $server_del
    }

    $ca close
    $cb close
}

# Send the frames {clock command args} of the test origin on the deferring test peer link c in one write. Return
# their replay ids.
proc mm_pf_send {c origin frames} {
    set buf {}
    set rids {}
    foreach f $frames {
        lappend rids [incr ::mm_pf_rid]
        append buf [formatCommand rreplay $origin 0 $::mm_pf_rid {*}$f]
    }
    $c write $buf
    $c flush
    return $rids
}

# Cluster A (A0, A1) without links to the peer cluster: no replayed write without keys applies the pending frames of
# all keys, so the frames on hold stay until the slot drop of the MVCC state.
mm_start_two_clusters 2 0 1 0 {tags {"repl external:skip cluster"}} {
    R 0 DEBUG MM-GC-PAUSE 1
    set used {}

    # A key of a slot of A0 has a log of 100 APPEND entries of a test origin and 100 late SETRANGE frames that wait on
    # hold (DEBUG MM-OPS-HOLD). A0 loses the slot to A1 (CLUSTER SETSLOT NODE and BUMPEPOCH on A1): delKeysInSlot()
    # deletes the key, and its log keeps only the pending frames (a log without its key). The frames must not apply on
    # A0: that made the key again in a slot of A1. With the hold on, the slot drop of the MVCC state (mmOpsDropSlots())
    # frees them (cron); with the hold off at once, the next apply of the pending frames removes them (apply). The
    # entries and the frames go to the lazy free thread only with lazyfree-lazy-server-del yes.
    test "MM cluster: the pending frames of a key in a slot that a node loses do not apply, and go with lazyfree-lazy-server-del" {
        set server_del [lindex [R 0 CONFIG GET lazyfree-lazy-server-del] 1]
        set origin 5555555555555555555555555555555555555555
        foreach flag {yes no} lazy {1 0} {
            foreach mode {cron apply} {
                lassign [mm_tag_on 0 $used] tag slot
                lappend used $slot
                set key "{$tag}:pf"
                set keys0 [s 0 mm_ops_keys]
                set entries0 [s 0 mm_ops_entries]
                set dropped0 [s 0 mm_ops_slot_dropped_frames]
                set t [clock microseconds]
                set frames [list [list $t SET $key [string repeat a 32]]]
                set late {}
                for {set i 1} {$i <= 100} {incr i} {
                    lappend frames [list [expr {$t + 10 * $i}] MMOP $key [expr {$t + 10 * $i}] $origin APPEND x]
                    lappend late [list [expr {$t + 10 * $i + 5}] MMOP $key [expr {$t + 10 * $i + 5}] $origin SETRANGE [expr {32 + $i}] q]
                }
                set c [valkey_deferring_client 0]
                $c replconf capa rreplay-peer
                $c read
                mm_peer_acks $c [mm_pf_send $c $origin $frames]
                assert_equal [expr {$keys0 + 1}] [s 0 mm_ops_keys]
                assert_equal [expr {$entries0 + 100}] [s 0 mm_ops_entries]
                R 0 CONFIG SET lazyfree-lazy-server-del $flag
                R 0 SET "{$tag}:s" v
                assert_equal OK [R 0 DEBUG MM-OPS-HOLD 1]
                set calls [mm_cmdstat_calls 0 rreplay]
                set rids [mm_pf_send $c $origin $late]
                wait_for_condition 100 20 {
                    [mm_cmdstat_calls 0 rreplay] == $calls + 100 && [s 0 mm_ops_held_keys] == 1
                } else {
                    fail "the late frames are not on hold"
                }
                set lf [s 0 mm_ops_lazy_frees]
                set loglines [count_log_lines 0]
                mm_take_slot 1 $slot {0}
                wait_for_log_messages 0 [list "*Deleting keys in dirty slot $slot *"] $loglines 100 50
                if {$mode eq {cron}} {
                    wait_for_condition 50 100 {[s 0 mm_ops_pending_keys] == 0} else {fail "the slot drop did not remove the pending frames"}
                    verify_log_message 0 "*dropping the MVCC state of * slots*" $loglines
                    assert_equal 0 [s 0 mm_ops_held_keys]
                }
                assert_equal OK [R 0 DEBUG MM-OPS-HOLD 0]
                mm_peer_acks $c $rids
                $c close
                assert_equal 0 [R 0 CLUSTER COUNTKEYSINSLOT $slot] "a pending frame made the key again on A0 ($mode)"
                assert_equal 0 [s 0 mm_ops_pending_keys]
                assert_equal $keys0 [s 0 mm_ops_keys]
                assert_equal $entries0 [s 0 mm_ops_entries]
                assert_equal [expr {$dropped0 + 100}] [s 0 mm_ops_slot_dropped_frames]
                assert_equal [expr {$lf + 2 * $lazy}] [s 0 mm_ops_lazy_frees] "lazy frees with lazyfree-lazy-server-del $flag ($mode)"
                assert_equal OK [R 0 DEBUG MM-OPS-CHECK]
                assert_equal OK [R 0 DEBUG MM-DIGEST-CHECK]
            }
        }
        R 0 CONFIG SET lazyfree-lazy-server-del $server_del
    }
} 0

# A0 (R 0) waits for a merge from B0 (R 2), whose RDB is slow. The mesh of B0 is then not closed, and its GC stops, also
# for the slots of A1 (R 1). A1 removed tombstones up to the clock that B0 sent before.
mm_start_two_clusters 2 0 1 0 {tags {"repl external:skip cluster"} overrides {save {} mvcc-tombstone-max-age 0 mm-divergence-confirm-time 1}} {
    test "MM cluster: no divergence while the GC of one node stops before the tombstones that the other owner removed" {
        foreach {a tag} [list 0 [mm_key_in_slot gcw: 100] 1 [mm_key_in_slot gcw: 12000]] {
            for {set i 0} {$i < 100} {incr i} {R $a SET "{$tag}:$i" v}
        }
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 3] && [R 2 DBSIZE] == 200 && [mm_cluster_no_tombstones 0 3] && [mm_links_digest {1 2 2 1 0 2 2 0} match]
        } else {
            fail "the clusters are not equal"
        }
        R 2 DEBUG MM-GC-PAUSE 1
        for {set i 0} {$i < 10} {incr i} {R 1 DEL "{$tag}:$i"}
        wait_for_condition 100 100 {[R 2 DBSIZE] == 190 && [mm_cluster_no_tombstones 1 1]} else {fail "A1 did not remove its tombstones"}
        assert_equal 0 [mm_cluster_no_tombstones 2 1]

        R 2 CONFIG SET rdb-key-save-delay 50000
        R 2 CONFIG SET rreplay-pending-max-entries 5
        R 0 CONFIG SET requirepass other
        R 0 CLIENT KILL TYPE normal
        wait_for_condition 100 50 {[s -2 active_upstream_runtime_links] == 1} else {fail "the link to A0 is up"}
        set lost [mm_key_in_slot gcw: 100]
        for {set i 0} {$i < 20} {incr i} {R 2 SET "{$lost}:$i" w}
        R 0 CONFIG SET requirepass {}
        wait_for_condition 100 50 {[s -2 mvcc_gc_progress_clock] == 0 && [s 0 mm_repair_queue] == 1} else {fail "the mesh of B0 is closed"}
        after 1500
        R 2 DEBUG MM-GC-PAUSE 0
        after 4000
        assert_equal 0 [s -2 mvcc_gc_progress_clock]
        assert_equal 0 [s -2 mvcc_gc_busy]
        assert_equal 0 [mm_cluster_no_tombstones 2 1]
        assert_equal {0 0} [list [s -1 mm_divergence_detected] [s -2 mm_divergence_detected]]
        assert_equal 1 [mm_links_digest {1 2 2 1} differ]
        assert_equal {0 0} [list [mm_origin_field 1 [mm_origin_id_of 2] gc_settled] [mm_origin_field 2 [mm_origin_id_of 1] gc_settled]]
        wait_for_condition 300 100 {
            [mm_cluster_no_tombstones 0 3] && [mm_links_digest {1 2 2 1 0 2 2 0} match] &&
            [mm_origin_field 1 [mm_origin_id_of 2] gc_settled] == 1 && [mm_origin_field 2 [mm_origin_id_of 1] gc_settled] == 1
        } else {
            fail "the nodes are not equal after the merge"
        }
        assert_equal {0 0 0} [list [s 0 mm_divergence_detected] [s -1 mm_divergence_detected] [s -2 mm_divergence_detected]]
    }
}

# The link of B0 (R 2) to A0 (R 0) is down, so B0 keeps the tombstones that A0 can lack also after their age. The other
# owner of the slot, A1 (R 1), has no link to A0 and removes them.
mm_start_two_clusters 2 0 1 0 {tags {"repl external:skip cluster"} overrides {save {} mvcc-tombstone-max-age 0 mm-divergence-confirm-time 1}} {
    test "MM cluster: no divergence while a node keeps the tombstones that a peer can lack and the other owner removed them" {
        set tag [mm_key_in_slot gch: 12000]
        for {set i 0} {$i < 100} {incr i} {R 1 SET "{$tag}:$i" v}
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 3] && [R 2 DBSIZE] == 100 && [mm_cluster_no_tombstones 0 3] && [mm_links_digest {1 2 2 1 0 2 2 0} match]
        } else {
            fail "the clusters are not equal"
        }
        R 0 CONFIG SET requirepass other
        R 0 CLIENT KILL TYPE normal
        wait_for_condition 100 50 {[s -2 active_upstream_runtime_links] == 1} else {fail "the link to A0 is up"}
        foreach i {1 2} {R $i CONFIG SET mvcc-tombstone-max-age 1}
        for {set i 0} {$i < 10} {incr i} {R 1 DEL "{$tag}:$i"}
        wait_for_condition 100 100 {[R 2 DBSIZE] == 90 && [mm_cluster_no_tombstones 1 1]} else {fail "A1 did not remove its tombstones"}
        after 4000
        assert_equal 10 [s -2 mvcc_tombstones]
        assert_equal {0 0} [list [s -1 mm_divergence_detected] [s -2 mm_divergence_detected]]
        assert_equal 1 [mm_links_digest {1 2 2 1} differ]
        assert_equal {0 0} [list [mm_origin_field 1 [mm_origin_id_of 2] gc_settled] [mm_origin_field 2 [mm_origin_id_of 1] gc_settled]]
        R 0 CONFIG SET requirepass {}
        wait_for_condition 300 100 {
            [mm_cluster_no_tombstones 0 3] && [mm_links_digest {1 2 2 1 0 2 2 0} match] &&
            [mm_origin_field 1 [mm_origin_id_of 2] gc_settled] == 1 && [mm_origin_field 2 [mm_origin_id_of 1] gc_settled] == 1
        } else {
            fail "the nodes are not equal after the link is up"
        }
        assert_equal {0 0 0} [list [s 0 mm_divergence_detected] [s -1 mm_divergence_detected] [s -2 mm_divergence_detected]]
    }
}

# R 2 is the replica of A0 (R 0). The merge of A1 (R 1) from B0 (R 3) waits, so the GC of B0 is stopped. The new primary
# does not know which tombstones the old primary removed. The origin of the old primary holds the GC up to repl-timeout.
mm_start_two_clusters 2 1 1 0 {tags {"repl external:skip cluster"} overrides {save {} mvcc-tombstone-max-age 0 mm-divergence-confirm-time 1 repl-timeout 10}} {
    test "MM cluster: a new primary does not know the GC state of its slots until the GC of the peer node passes the failover" {
        set tag [mm_key_in_slot gcf: 100]
        for {set i 0} {$i < 100} {incr i} {R 0 SET "{$tag}:$i" v}
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 3 1] && [R 3 DBSIZE] == 100 && [R 2 DBSIZE] == 100 && [mm_links_digest {0 3 3 0} match]
        } else {
            fail "the clusters are not equal"
        }
        R 3 DEBUG MM-GC-PAUSE 1
        for {set i 0} {$i < 10} {incr i} {R 0 DEL "{$tag}:$i"}
        wait_for_condition 100 100 {[R 3 DBSIZE] == 90 && [mm_cluster_no_tombstones 0 1] && [mm_cluster_no_tombstones 2 1]} else {fail "A0 did not remove its tombstones"}

        R 1 DEBUG MM-REPAIR-PAUSE 1
        R 3 CONFIG SET rreplay-pending-max-entries 5
        R 1 CONFIG SET requirepass other
        R 1 CLIENT KILL TYPE normal
        wait_for_condition 100 50 {[s -3 active_upstream_runtime_links] == 1} else {fail "the link to A1 is up"}
        set lost [mm_key_in_slot gcf: 12000]
        for {set i 0} {$i < 20} {incr i} {R 3 SET "{$lost}:$i" w}
        R 1 CONFIG SET requirepass {}
        wait_for_condition 100 50 {[s -3 mvcc_gc_progress_clock] == 0 && [s -1 mm_repair_queue] == 1} else {fail "the mesh of B0 is closed"}
        after 1500
        R 3 DEBUG MM-GC-PAUSE 0
        R 2 CLUSTER FAILOVER
        wait_for_condition 200 100 {
            [s -2 multi_master] == 1 && [mm_cluster_merges_done 2 2] && [mm_links_digest {2 3 3 2} match]
        } else {
            fail "the merges after the failover did not complete"
        }
        assert_equal 0 [s -3 mvcc_gc_progress_clock]
        assert_equal {0 0} [list [mm_origin_field 2 [mm_origin_id_of 3] gc_settled] [mm_origin_field 3 [mm_origin_id_of 2] gc_settled]]
        assert_equal {0 0} [list [s -2 mm_divergence_detected] [s -3 mm_divergence_detected]]
        R 1 DEBUG MM-REPAIR-PAUSE 0
        wait_for_condition 600 100 {
            [mm_cluster_no_tombstones 1 3] && [mm_links_digest {1 3 3 1 2 3 3 2} match] &&
            [mm_origin_field 2 [mm_origin_id_of 3] gc_settled] == 1 && [mm_origin_field 3 [mm_origin_id_of 2] gc_settled] == 1
        } else {
            fail "the GC does not go on after the merge of A1"
        }
        assert_equal {0 0 0} [list [s -1 mm_divergence_detected] [s -2 mm_divergence_detected] [s -3 mm_divergence_detected]]
    }
}

# The merge of A1 (R 1) from B0 (R 2) waits, so the GC of A1 has no cutoff while a slot goes to A0 (R 0) and comes back.
mm_start_two_clusters 2 0 1 0 {tags {"repl external:skip cluster"} overrides {save {} mvcc-tombstone-max-age 0 mm-divergence-confirm-time 1}} {
    test "MM cluster: a slot that leaves and comes back while the GC has no cutoff has an unknown GC state" {
        set slot 12000
        set tag [mm_key_in_slot gco: $slot]
        for {set i 0} {$i < 20} {incr i} {R 1 SET "{$tag}:$i" v}
        for {set i 0} {$i < 10} {incr i} {R 1 DEL "{$tag}:$i"}
        set a1 [mm_origin_id_of 1]
        set b0 [mm_origin_id_of 2]
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 3] && [R 2 DBSIZE] == 10 && [mm_cluster_no_tombstones 0 3] && [mm_links_digest {1 2 2 1} match] &&
            [mm_origin_field 1 $b0 gc_settled] == 1 && [mm_origin_field 2 $a1 gc_settled] == 1
        } else {
            fail "the GC did not remove the tombstones"
        }

        R 1 DEBUG MM-REPAIR-PAUSE 1
        R 2 CONFIG SET rreplay-pending-max-entries 5
        R 1 CONFIG SET requirepass other
        R 1 CLIENT KILL TYPE normal
        wait_for_condition 100 50 {[s -2 active_upstream_runtime_links] == 1} else {fail "the link to A1 is up"}
        for {set i 0} {$i < 20} {incr i} {R 2 SET "{$tag}:$i" w}
        R 1 CONFIG SET requirepass {}
        wait_for_condition 100 50 {[s -1 mvcc_gc_progress_clock] == 0 && [s -1 mm_repair_queue] == 1} else {fail "the mesh of A1 is closed"}
        after 1500
        assert_equal {1 1} [list [mm_origin_field 1 $b0 gc_settled] [mm_origin_field 2 $a1 gc_settled]]
        foreach {from to} {1 0 0 1} {
            R $from CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R $to CLUSTER MYID]
            mm_wait_migration_state $from $slot success
            wait_for_condition 100 50 {[mm_slot_taken $to $slot [srv -$to port] {0 1}]} else {fail "R$to does not have the slot"}
            after 1500
        }
        assert_equal 0 [s -1 mvcc_gc_progress_clock]
        after 2000
        assert_equal {0 0} [list [mm_origin_field 1 $b0 gc_settled] [mm_origin_field 2 $a1 gc_settled]]
        R 1 DEBUG MM-REPAIR-PAUSE 0
        wait_for_condition 600 100 {
            [mm_cluster_no_tombstones 0 3] && [mm_links_digest {0 2 2 0 1 2 2 1} match] &&
            [mm_origin_field 1 $b0 gc_settled] == 1 && [mm_origin_field 2 $a1 gc_settled] == 1
        } else {
            fail "the GC does not go on after the merge of A1"
        }
        assert_equal {0 0 0} [list [s 0 mm_divergence_detected] [s -1 mm_divergence_detected] [s -2 mm_divergence_detected]]
    }
}

# Two clusters of a primary and a replica each (A: R0 and R1, B: R2 and R3): the convergence check after a restart and after a merge, without new writes.
# A restart after a shutdown save does no merge: the progress values of the check come from the own RDB.
mm_start_two_clusters 1 1 1 1 {tags {"repl external:skip cluster"}} {
    test "MM cluster: the convergence check of a link is match again after a restart, without new writes" {
        for {set i 0} {$i < 100} {incr i} {
            R 0 SET "rs:a$i" $i
            R 2 SET "rs:b$i" $i
        }
        wait_for_condition 100 100 {
            [mm_links_digest {0 2 2 0} match]
        } else {
            fail "the convergence check is not match before the restart"
        }
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 1] && [mm_cluster_merges_done 2 1]
        } else {
            fail "the first contact merges did not complete before the restart"
        }
        R 0 CONFIG REWRITE
        R 2 CONFIG REWRITE
        R 1 CONFIG REWRITE
        R 3 CONFIG REWRITE
        restart_server 0 true false 1 save
        wait_for_condition 200 100 {
            [mm_cluster_peers_ready 0 1] && [mm_cluster_peers_ready 2 1] && [s 0 mm_restart_repair] == 0
        } else {
            fail "the links did not come back after the restart"
        }
        wait_for_condition 100 100 {
            [mm_links_digest {0 2 2 0} match]
        } else {
            fail "the convergence check is not match after the restart: [mm_origin_field 0 [mm_origin_id_of 2] digest] [mm_origin_field 2 [mm_origin_id_of 0] digest]"
        }
        assert_equal 0 [s 0 mm_cluster_merges]
    }

    test "MM cluster: the convergence check of a link is match after the merges of a restart without the RDB, without new writes" {
        set old [mm_origin_id_of 0]
        set dir [lindex [R 0 CONFIG GET dir] 1]
        set rdb [file join $dir [lindex [R 0 CONFIG GET dbfilename] 1]]
        catch {R 0 SHUTDOWN NOSAVE}
        file delete $rdb
        restart_server 0 true false
        assert_not_equal $old [mm_origin_id_of 0]
        wait_for_condition 200 100 {
            [mm_cluster_peers_ready 0 1] && [mm_cluster_peers_ready 2 1] && [s 0 mm_restart_repair] == 0 &&
            [R 0 GET rs:b99] eq {99} && [R 0 GET rs:a99] eq {99}
        } else {
            fail "the node did not get its data back from the merges"
        }
        wait_for_condition 100 100 {
            [mm_links_digest {0 2 2 0} match]
        } else {
            fail "the convergence check is not match after the merges: [mm_origin_field 0 [mm_origin_id_of 2] digest] [mm_origin_field 2 [mm_origin_id_of 0] digest]"
        }
    }

    test "MM cluster: a write with the clock of the last microsecond of the TTL of its key has the same order in both clusters" {
        foreach i {0 1 2 3} { R $i DEBUG SET-ACTIVE-EXPIRE 0 }
        R 1 READONLY
        R 3 READONLY
        set k lastus:h
        R 0 HSET $k x 1
        set when [expr {[clock milliseconds] + 1500}]
        R 0 PEXPIREAT $k $when
        wait_for_condition 100 20 {
            [R 2 PEXPIRETIME $k] == $when
        } else {
            fail "the TTL did not reach the peer cluster"
        }
        set rd [valkey_deferring_client 0]
        $rd DEBUG SLEEP [expr {($when + 300 - [clock milliseconds]) / 1000.0}]
        after 100
        R 2 MULTI
        R 2 DEBUG MM-CLOCK-RAISE [expr {$when * 1000 + 998}]
        R 2 HSET $k f24 v
        assert_equal {OK 1} [R 2 EXEC]
        assert_equal OK [$rd read]
        $rd close
        R 0 EXISTS $k
        R 2 EXISTS $k
        R 0 SET lastus:a done
        R 2 SET lastus:b done
        wait_for_condition 100 20 {
            [R 2 GET lastus:a] eq {done} && [R 0 GET lastus:b] eq {done} &&
            [R 3 GET lastus:a] eq {done} && [R 1 GET lastus:b] eq {done}
        } else {
            fail "the frames did not reach the peer cluster"
        }
        foreach i {0 1 2 3} {
            assert_equal [list $i hash {f24 v} -1] [list $i [R $i TYPE $k] [lsort [R $i HGETALL $k]] [R $i PTTL $k]]
        }
        foreach i {0 1 2 3} { R $i DEBUG SET-ACTIVE-EXPIRE 1 }
    }
}

# The progress values of the convergence check move with a slot (atomic slot migration). Cluster A: R0 and R1, cluster
# B: R2 and R3, same layout. A first migration A0 -> A1 makes the link A1-B0 and its first contact merges. Then B0
# writes into a second slot of A0 before and during its export to A1 (the export pause carries the values, A1 announces
# CAPA mm-applied): the link has no merge, and no write follows. Then A1 acts as a target of an older version (DEBUG
# SLOTMIGRATION MM-NO-APPLIED: no CAPA mm-applied, MVCCSTATE APPLIED refused): a third slot moves without the values.
mm_start_two_clusters 2 0 2 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster: an atomic slot migration moves the progress values of the convergence check, so the check of the new common slots is match without new writes" {
        foreach i {0 1 2 3} { R $i CONFIG SET multi-master-peers-map-interval 1 }
        set id1 [R 1 CLUSTER MYID]
        set b0 [mm_origin_id_of 2]
        lassign [mm_tag_on 0] tag0 slot0
        lassign [mm_tag_on 0 [list $slot0]] tag1 slot1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot0 $slot0 NODE $id1
        wait_for_condition 200 100 {
            [mm_slot_owner_port 1 $slot0] == [srv -1 port] && [mm_origin_field 1 $b0 digest] ne {} &&
            [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 2 2]
        } else {
            fail "the first slot did not move, or the link A1-B0 is not ready: [R 1 INFO replication multimaster]"
        }
        R 2 SET "{$tag0}:b" x
        wait_for_condition 100 100 {
            [R 1 GET "{$tag0}:b"] eq {x} && [mm_links_digest {1 2 2 1} match]
        } else {
            fail "the link A1-B0 is not match after a write of B0: [mm_origin_field 1 $b0 digest]"
        }
        for {set i 0} {$i < 10} {incr i} { R 2 SET "{$tag1}:b$i" $i }
        wait_for_condition 100 100 {
            [R 0 GET "{$tag1}:b9"] eq {9}
        } else {
            fail "A0 did not get the writes of B0"
        }
        set merges [s -1 mm_cluster_merges]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot1 $slot1 NODE $id1
        mm_wait_migration_state 0 $slot1 waiting-to-pause
        for {set i 10} {$i < 20} {incr i} { R 2 SET "{$tag1}:b$i" $i }
        wait_for_condition 100 100 {
            [R 0 GET "{$tag1}:b19"] eq {19}
        } else {
            fail "A0 did not get the writes of B0 during the export"
        }
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 50 {
            [R 1 CLUSTER COUNTKEYSINSLOT $slot1] == 20 && [R 0 CLUSTER COUNTKEYSINSLOT $slot1] == 0 &&
            [mm_slot_owner_port 0 $slot1] == [srv -1 port]
        } else {
            fail "the second slot did not move"
        }
        # The state of a link stays until the next check message, and B0 has the new common slot only after its next
        # map read (each second): wait for both, so the state is not the one from before the migration.
        after 3000
        wait_for_condition 100 100 {
            [mm_links_digest {1 2 2 1 0 2 2 0 1 3 3 1} match]
        } else {
            fail "the convergence check is not match after the migration: A1-B0 [mm_origin_field 1 $b0 digest], B0-A1 [mm_origin_field 2 [mm_origin_id_of 1] digest]"
        }
        assert_equal $merges [s -1 mm_cluster_merges]
        foreach i {0 1 2 3} { assert_equal 0 [s -$i mm_divergence_detected] }
    }

    test "MM cluster: an atomic slot migration to a target that does not announce CAPA mm-applied sends no progress values and succeeds" {
        lassign [mm_tag_on 0] tag2 slot2
        for {set i 0} {$i < 10} {incr i} { R 2 SET "{$tag2}:b$i" $i }
        wait_for_condition 100 100 {
            [R 0 GET "{$tag2}:b9"] eq {9}
        } else {
            fail "A0 did not get the writes of B0"
        }
        set merges [s -1 mm_cluster_merges]
        R 1 DEBUG SLOTMIGRATION MM-NO-APPLIED 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot2 $slot2 NODE $id1
        wait_for_condition 200 50 {
            [R 1 CLUSTER COUNTKEYSINSLOT $slot2] == 10 && [R 0 CLUSTER COUNTKEYSINSLOT $slot2] == 0 &&
            [mm_slot_owner_port 0 $slot2] == [srv -1 port]
        } else {
            fail "the third slot did not move: [R 0 CLUSTER GETSLOTMIGRATIONS]"
        }
        # Without the values of B0 for the third slot the check of the link stays unknown (as before the values moved).
        after 3000
        wait_for_condition 100 100 {
            [mm_links_digest {1 2 2 1} unknown]
        } else {
            fail "A1 has values of the third slot: A1-B0 [mm_origin_field 1 $b0 digest], B0-A1 [mm_origin_field 2 [mm_origin_id_of 1] digest]"
        }
        assert_equal $merges [s -1 mm_cluster_merges]
        foreach i {0 1 2 3} { assert_equal 0 [s -$i mm_divergence_detected] }
        R 1 DEBUG SLOTMIGRATION MM-NO-APPLIED 0
    }
}

# The keys on hold move with their slot, but only to a target that knows them: an older version refuses the MVCCSTATE HELD
# item, and the migration fails (DEBUG SLOTMIGRATION MM-NO-APPLIED: R1 acts as a target of an older version). The AOF of R0
# puts the two keys on hold. The same for the floors of evicted keys (MVCCSTATE EVICTFLOOR): with the floor, a DEL of a
# missing key goes to the peers, so it is a write.
start_cluster 2 0 {tags {external:skip cluster} overrides {save {} appendonly yes appendfsync always aof-use-rdb-preamble no active-replica yes multi-master yes auto-aof-rewrite-percentage 0}} {
    test "MM cluster: a slot with a key on hold moves to a target of an older version, and with its hold to a target of this version" {
        lassign [mm_tag_on 0] tag0 slot0
        lassign [mm_tag_on 0 [list $slot0]] tag1 slot1
        set clock [expr {[clock microseconds] - 1000000}]
        set argv [list MVCCSTATE]
        foreach tag [list $tag0 $tag1] {
            R 0 SET "{$tag}c" 5
            set mk "[string repeat \x00 8]{$tag}c"
            lappend argv PARTIAL $mk $clock HELD $mk $clock 1
        }
        lappend argv EVICTFLOOR [binary format SWSW $slot0 $clock $slot1 $clock]
        set record "*[llength $argv]\r\n"
        foreach arg $argv {append record "\$[string length $arg]\r\n$arg\r\n"}
        set dir [file join [lindex [R 0 CONFIG GET dir] 1] [lindex [R 0 CONFIG GET appenddirname] 1]]
        set fd [open [lindex [lsort [glob -directory $dir *.incr.aof]] end] ab]
        puts -nonewline $fd $record
        close $fd
        R 0 DEBUG LOADAOF
        assert_equal 2 [s 0 mm_partial_held]
        foreach {old tag slot held} [list 1 $tag0 $slot0 0 0 $tag1 $slot1 1] {
            R 1 DEBUG SLOTMIGRATION MM-NO-APPLIED $old
            R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
            wait_for_condition 200 50 {
                [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 1 && [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0
            } else {
                fail "the slot did not move: [R 0 CLUSTER GETSLOTMIGRATIONS]"
            }
            wait_for_condition 100 50 {[catch {R 1 GET "{$tag}c"} value] == 0 && $value == 5} else {fail "the target does not have the key"}
            assert_equal $held [s -1 mm_partial_held]
            assert_equal $clock [dict get [R 1 MULTIMASTER KEYINFO "{$tag}c"] partial_clock]
            set dirty [s -1 rdb_changes_since_last_save]
            R 1 DEL "{$tag}gone"
            assert_equal $held [expr {[s -1 rdb_changes_since_last_save] - $dirty}]
        }
    }
}

# The state of the keys with many elements of the slot export test on node i: the clocks of each element, the field TTLs
# and the clocks of the keys, and the digest of the node.
proc mm_export_state {i tag} {
    set all [list [s -$i mm_digest] [s -$i mvcc_element_clocks]]
    foreach k {h s z d} {
        for {set j 0} {$j < 320} {incr j} {
            set info [R $i MULTIMASTER KEYINFO "{$tag}$k" f$j]
            lappend all [dict remove $info local element_local]
        }
    }
    lappend all [R $i HPEXPIRETIME "{$tag}h" FIELDS 5 f0 f1 f2 f3 f4]
    return $all
}

# In the stream of a slot export, a key with many elements gets one full record and then only the elements that changed.
# R0 exports to R1, R3 is the replica of R1. The first export is cancelled in its stream, so the second one must send the
# full records again. DEBUG LOADAOF of R1 loads the records that the import wrote to its AOF.
start_cluster 2 2 {tags {external:skip cluster} overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes auto-aof-rewrite-percentage 0}} {
    test "MM cluster: the stream of a slot export has only the changed elements of a large key, and the target and its replica have the same state" {
        foreach i {0 1 2 3} { R $i DEBUG MM-GC-PAUSE 1 }
        lassign [mm_tag_on 0] tag slot
        for {set j 0} {$j < 300} {incr j} {
            R 0 HSET "{$tag}h" f$j a
            R 0 SADD "{$tag}s" f$j
            R 0 ZADD "{$tag}z" $j f$j
            R 0 HSET "{$tag}d" f$j a
        }
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        foreach round {1 2} {
            R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
            mm_wait_migration_state 0 $slot waiting-to-pause
            R 0 HSET "{$tag}h" f$round b$round
            R 0 SADD "{$tag}s" new$round
            R 0 ZADD "{$tag}z" 1000 f$round
            set before [s 0 total_net_output_bytes]
            for {set j 0} {$j < 200} {incr j} { R 0 HSET "{$tag}h" f[expr {$j % 20 + 295}] $round }
            assert_lessthan [expr {[s 0 total_net_output_bytes] - $before}] 1000000
            R 0 HDEL "{$tag}h" f1$round f2$round
            R 0 HPEXPIRE "{$tag}h" 100000000 FIELDS 2 f0 f$round
            R 0 HPERSIST "{$tag}h" FIELDS 1 f0
            R 0 SREM "{$tag}s" f1$round f2$round
            R 0 ZREM "{$tag}z" f1$round
            R 0 ZINCRBY "{$tag}z" 5 f3$round
            R 0 DEL "{$tag}d"
            for {set j 0} {$j < 100} {incr j} { R 0 HSET "{$tag}d" f$j c$round }
            R 0 HDEL "{$tag}d" f5$round
            if {$round == 1} {
                R 0 CLUSTER CANCELSLOTMIGRATIONS
                wait_for_condition 100 50 {[R 1 CLUSTER COUNTKEYSINSLOT $slot] == 0} else {fail "the import does not end"}
                R 0 HSET "{$tag}h" f40 between
                R 0 SREM "{$tag}s" f41
            }
        }
        set state [mm_export_state 0 $tag]
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 50 {[mm_slot_owner_port 0 $slot] == [srv -1 port] && [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0} else {
            fail "the slot did not move: [R 0 CLUSTER GETSLOTMIGRATIONS]"
        }
        assert_equal $state [mm_export_state 1 $tag]
        wait_for_ofs_sync [Rn 1] [Rn 3]
        R 3 READONLY
        assert_equal $state [mm_export_state 3 $tag]
        R 1 DEBUG LOADAOF
        assert_equal $state [mm_export_state 1 $tag]
    }
}

# Writes of both clusters (the cluster clients of clients) to keys of all slots: strings, hashes, sets, counters, lists,
# sorted sets, deletes (EXPIRE 0) and keys with a short TTL. With tag, half of the writes go to keys of the slot of the
# tag.
proc mm_epoch_cluster_writes {clients n {tag {}}} {
    for {set i 0} {$i < $n} {incr i} {
        set c [lindex $clients [expr {int(rand() * [llength $clients])}]]
        set k [expr {int(rand() * 2000)}]
        set p ce
        if {$tag ne {} && rand() < 0.5} { set p "{$tag}m" }
        switch [expr {int(rand() * 8)}] {
            0 {$c set $p:s:$k $i}
            1 {$c hset $p:h:[expr {$k % 60}] f[expr {$k % 13}] $i}
            2 {$c sadd $p:set:[expr {$k % 40}] m[expr {$k % 17}]}
            3 {$c incr $p:c:[expr {$k % 30}]}
            4 {$c rpush $p:l:[expr {$k % 20}] $i}
            5 {$c expire $p:s:$k 0}
            6 {$c set $p:t:$k $i px [expr {200 + int(rand() * 1500)}]}
            7 {$c zadd $p:z:[expr {$k % 20}] $i m[expr {$k % 11}]}
        }
    }
    return 1
}

proc mm_epoch_cluster_load {clients seconds {tag {}}} {
    set end [expr {[clock milliseconds] + $seconds * 1000}]
    while {[clock milliseconds] < $end} {
        mm_epoch_cluster_writes $clients 20 $tag
        after 10
    }
}

# The counters <prefix>:c:0 .. 29 of the load (mm_epoch_cluster_writes) that are different in the two clusters.
proc mm_cluster_counters_differ {ca cb prefixes} {
    set out {}
    foreach p $prefixes {
        for {set n 0} {$n < 30} {incr n} {
            set a [$ca get $p:c:$n]
            set b [$cb get $p:c:$n]
            if {$a ne $b} { lappend out "$p:c:$n $a/$b" }
        }
    }
    return $out
}

# Return 1 if the epoch check of each link {idx peer-idx} has the state.
proc mm_links_epoch {links state} {
    foreach {i j} $links {
        if {[mm_origin_field $i [mm_origin_id_of $j] epoch] ne $state} { return 0 }
    }
    return 1
}

# The epoch check state of each link {idx peer-idx}.
proc mm_links_epoch_states {links} {
    set out {}
    foreach {i j} $links { lappend out "$i-$j:[mm_origin_field $i [mm_origin_id_of $j] epoch]" }
    return $out
}

# Epoch check in cluster mode (REPLCONF mm-epoch for each link): each primary keeps the epoch digest for each slot, and
# the two nodes of a link compare the digest of their common slots, also while both clusters write. Cluster A: R0 and
# R1, cluster B: R2 and R3, same layout (links R0-R2 and R1-R3).
mm_start_two_clusters 2 0 2 0 {tags {"repl external:skip cluster"}} {
    set ca [valkey_cluster 127.0.0.1:[srv 0 port]]
    set cb [valkey_cluster 127.0.0.1:[srv -2 port]]
    set clients [list $ca $cb]
    foreach i {0 1 2 3} {
        R $i CONFIG SET mm-divergence-confirm-time 2
        R $i CONFIG SET multi-master-peers-map-interval 1
    }

    test "MM cluster: under writes on all shards of both clusters the epochs of each link close and match" {
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 2 2]
        } else {
            fail "the first contact merges did not complete"
        }
        set compared {}
        foreach i {0 1 2 3} { lappend compared [s -$i mm_epoch_compared] }
        mm_epoch_cluster_load $clients 8
        wait_for_condition 100 100 {
            [mm_epoch_cluster_writes $clients 10] && [mm_links_epoch {0 2 2 0 1 3 3 1} match]
        } else {
            fail "the epoch check of the links is not match: [mm_origin_field 0 [mm_origin_id_of 2] epoch] [mm_origin_field 1 [mm_origin_id_of 3] epoch]"
        }
        wait_for_condition 100 100 {
            [mm_epoch_cluster_writes $clients 10] && [s 0 mm_epoch_compared] > [lindex $compared 0] + 5 &&
            [s -1 mm_epoch_compared] > [lindex $compared 1] + 5 && [s -2 mm_epoch_compared] > [lindex $compared 2] + 5 &&
            [s -3 mm_epoch_compared] > [lindex $compared 3] + 5
        } else {
            fail "the nodes do not compare epochs under writes"
        }
        foreach i {0 1 2 3} {
            assert_equal 0 [s -$i mm_epoch_mismatches]
            assert_equal 0 [s -$i mm_divergence_detected]
            assert_equal 0 [s -$i mm_diverged_origins]
            assert_equal OK [R $i DEBUG MM-DIGEST-CHECK]
        }
    }

    test "MM cluster: a divergence in one slot is confirmed by the epoch check under writes, only on its link, and ends after the fix" {
        lassign [mm_tag_on 0] tag slot
        set start [clock milliseconds]
        R 0 DEBUG POPULATE 40 "{$tag}div"
        assert_equal 1 [R 0 EXISTS "{$tag}div:39"]
        wait_for_condition 200 100 {
            [mm_epoch_cluster_writes $clients 10] && [mm_links_epoch {0 2 2 0} diverged]
        } else {
            fail "the divergence was not confirmed under writes: [mm_origin_field 0 [mm_origin_id_of 2] epoch] [mm_origin_field 2 [mm_origin_id_of 0] epoch]"
        }
        assert_lessthan [expr {[clock milliseconds] - $start}] 15000
        assert_equal diverged [s 0 mm_status]
        assert_equal diverged [s -2 mm_status]
        assert_morethan [s 0 mm_epoch_mismatches] 0
        assert_morethan [s 0 mm_divergence_detected] 0
        mm_epoch_cluster_load $clients 2
        assert_equal 1 [mm_links_epoch {1 3 3 1} match]
        assert_equal 0 [s -1 mm_diverged_origins]
        assert_equal 0 [s -3 mm_diverged_origins]
        assert_equal 0 [s -1 mm_epoch_mismatches]
        assert_equal 0 [s -3 mm_epoch_mismatches]
        # The fix: a DEL of each key on R0 goes to R2 too. Then only the epoch check can see the fix under writes.
        set detected {}
        foreach i {0 1 2 3} { lappend detected [s -$i mm_divergence_detected] }
        for {set i 0} {$i < 40} {incr i} { R 0 DEL "{$tag}div:$i" }
        set start [clock milliseconds]
        wait_for_condition 200 100 {
            [mm_epoch_cluster_writes $clients 10] && [s 0 mm_diverged_origins] == 0 && [s -2 mm_diverged_origins] == 0 &&
            [mm_links_epoch {0 2 2 0} match]
        } else {
            fail "the divergence did not end under writes: [s 0 mm_diverged_origins] [s -2 mm_diverged_origins]"
        }
        assert_lessthan [expr {[clock milliseconds] - $start}] 10000
        mm_epoch_cluster_load $clients 3
        foreach i {0 1 2 3} d $detected {
            assert_equal 0 [s -$i mm_diverged_origins]
            assert_equal $d [s -$i mm_divergence_detected]
        }
    }

    test "MM cluster: an atomic slot migration under writes of both clusters gives no false epoch mismatch, and the new link compares epochs" {
        set id1 [R 1 CLUSTER MYID]
        lassign [mm_tag_on 0] tag slot
        mm_epoch_cluster_load $clients 2 $tag
        set mismatches {}
        set detected {}
        foreach i {0 1 2 3} {
            lappend mismatches [s -$i mm_epoch_mismatches]
            lappend detected [s -$i mm_divergence_detected]
        }
        assert_morethan [R 0 CLUSTER COUNTKEYSINSLOT $slot] 0
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $id1
        wait_for_condition 200 50 {
            [mm_epoch_cluster_writes $clients 10 $tag] && [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 &&
            [mm_slot_owner_port 1 $slot] == [srv -1 port]
        } else {
            fail "the slot did not move: [R 1 CLUSTER GETSLOTMIGRATIONS]"
        }
        set compared [s -1 mm_epoch_compared]
        wait_for_condition 300 100 {
            [mm_epoch_cluster_writes $clients 10 $tag] && [mm_links_epoch {1 2 2 1 0 2 2 0 1 3 3 1} match] &&
            [s -1 mm_epoch_compared] > $compared + 3
        } else {
            fail "the links do not compare epochs after the migration: [mm_links_epoch_states {1 2 2 1 0 2 2 0 1 3 3 1}] compared [s -1 mm_epoch_compared] (was $compared)"
        }
        mm_epoch_cluster_load $clients 3 $tag
        set after {}
        foreach i {0 1 2 3} { lappend after [s -$i mm_epoch_mismatches] }
        if {$after ne $mismatches} {
            fail "epoch mismatches of R0 to R3 during the migration: before $mismatches, after $after, links [mm_links_epoch_states {0 2 2 0 1 2 2 1 1 3 3 1}], slot $slot"
        }
        foreach i {0 1 2 3} m $mismatches d $detected {
            assert_equal $d [s -$i mm_divergence_detected]
            assert_equal 0 [s -$i mm_diverged_origins]
            assert_equal OK [R $i DEBUG MM-DIGEST-CHECK]
        }
        wait_for_condition 50 100 {
            [mm_cluster_counters_differ $ca $cb [list ce "{$tag}m"]] eq {}
        } else {
            fail "counters differ between the clusters: [mm_cluster_counters_differ $ca $cb [list ce "{$tag}m"]]"
        }
    }

    $ca close
    $cb close
}

# The new owner of a slot has no progress of the owner in the other cluster before their link is up. An expire on the new
# owner in that time must go to the other cluster: a newer write there that waits for the link is older than the expire,
# so the new owner drops it, and the other cluster kept the key.
mm_start_two_clusters 2 0 2 0 {tags {"repl external:skip cluster"}} {
    foreach i {0 1 2 3} { R $i CONFIG SET multi-master-peers-map-interval 1 }

    test "MM cluster: an expire on the new owner of a slot goes to the other cluster, also before their link is up" {
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 2 2]
        } else {
            fail "the first contact merges did not complete"
        }
        lassign [mm_tag_on 0] tag slot
        R 0 SET "{$tag}:k" 1
        # The slot goes to R1 and back, so R1 and R2 did their first contact merges before the test.
        foreach {from to} {0 1 1 0} {
            R $from CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R $to CLUSTER MYID]
            wait_for_condition 200 50 {[mm_slot_owner_port $from $slot] == [srv -$to port]} else {fail "the slot did not move to R$to"}
            wait_for_condition 200 100 {
                [mm_origin_field $to [mm_origin_id_of 2] epoch] eq {match} && [mm_origin_field 2 [mm_origin_id_of $to] epoch] eq {match}
            } else {
                fail "R$to and R2 have no link that compares epochs"
            }
        }
        wait_for_condition 200 100 {
            [s -1 active_upstream_runtime_links] == 1 && [s -2 active_upstream_runtime_links] == 1 &&
            [mm_origin_field 1 [mm_origin_id_of 2] clock] eq {}
        } else {
            fail "the link of R1 and R2 stays"
        }
        # R1 cannot link to R2 (a password), and R2 does not see the new owner, so its write waits.
        test_defer {R 2 DEBUG MM-MAP-PAUSE 0; R 2 CONFIG SET requirepass ""}
        R 2 DEBUG MM-MAP-PAUSE 1
        R 2 CONFIG SET requirepass mmtestpass
        R 1 DEBUG SET-ACTIVE-EXPIRE 0
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
        wait_for_condition 200 50 {[mm_slot_owner_port 1 $slot] == [srv -1 port]} else {fail "the slot did not move"}
        R 1 SET "{$tag}:k" r1 PX 200
        after 50
        R 2 SET "{$tag}:k" r2
        after 2500
        assert_equal {} [R 1 GET "{$tag}:k"]
        assert_equal 1 [R 2 EXISTS "{$tag}:k"]
        R 1 DEBUG SET-ACTIVE-EXPIRE 1
        R 2 DEBUG MM-MAP-PAUSE 0
        R 2 CONFIG SET requirepass ""
        wait_for_condition 200 100 {[mm_origin_field 2 [mm_origin_id_of 1] epoch] eq {match}} else {
            fail "R1 and R2 are different: key on R1 [R 1 EXISTS "{$tag}:k"], on R2 [R 2 EXISTS "{$tag}:k"], epoch state [mm_origin_field 2 [mm_origin_id_of 1] epoch]"
        }
        assert_equal {0 0} [list [R 1 EXISTS "{$tag}:k"] [R 2 EXISTS "{$tag}:k"]]
    }
}

# A slot migration A0 -> A1 makes the new link A1-B0 and its first contact merges. Cluster A: R0 and R1, cluster B: R2
# and R3, same layout before the migration. B0 has the log entries of a counter in a slot that does not move (GC paused, low floor), and A1
# has a GC floor above these entries. A1 does not own the slot of the counter, so the merge of B0 from A1 must keep the
# entries: the floor of A1 is not for the keys of that slot.
mm_start_two_clusters 2 0 2 0 {tags {"repl external:skip cluster"}} {
    foreach i {0 1 2 3} { R $i CONFIG SET multi-master-peers-map-interval 1 }

    test "MM cluster: the first contact merge of a new link keeps the partial writes of the keys of slots that the peer node does not own" {
        set ca [valkey_cluster 127.0.0.1:[srv 0 port]]
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 2 2]
        } else {
            fail "the first contact merges did not complete"
        }
        R 2 DEBUG MM-GC-PAUSE 1
        lassign [mm_tag_on 0] tag slot
        lassign [mm_tag_on 0 [list $slot]] ktag kslot
        assert_equal [srv -2 port] [mm_slot_owner_port 2 $kslot]
        $ca set "{$tag}:x" 1
        $ca set "{$ktag}:c" 0
        set t0 [expr {[getInfoProperty [R 2 INFO replication multimaster] mvcc_clock] + 1}]
        for {set i 0} {$i < 10} {incr i} {
            R 2 INCR "{$ktag}:c"
            R 0 INCR "{$ktag}:c"
        }
        wait_for_condition 100 50 {
            [R 0 GET "{$ktag}:c"] eq 20 && [R 2 GET "{$ktag}:c"] eq 20
        } else {
            fail "the counter did not reach 20 on both owners: [R 0 GET "{$ktag}:c"] [R 2 GET "{$ktag}:c"]"
        }
        assert_equal OK [R 1 DEBUG MM-OPS-GC [expr {[getInfoProperty [R 2 INFO replication multimaster] mvcc_clock] + 1}]]
        assert_morethan [s -1 mm_ops_gc_floor] $t0
        assert_morethan $t0 [s -2 mm_ops_gc_floor]
        assert_morethan [s -2 mm_ops_entries] 0
        set merges [s -2 mm_cluster_merges]
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
        wait_for_condition 200 50 {
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 1
        } else {
            fail "the slot did not move: [R 1 CLUSTER GETSLOTMIGRATIONS]"
        }
        wait_for_condition 200 100 {
            [s -2 mm_cluster_merges] > $merges && [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 2 2]
        } else {
            fail "the first contact merge of B0 from A1 did not complete: [R 2 INFO replication multimaster]"
        }
        assert_equal 20 [R 2 GET "{$ktag}:c"]
        assert_equal 20 [R 0 GET "{$ktag}:c"]
        assert_equal 1 [R 2 GET "{$tag}:x"]
        $ca close
    }

    # After the migration A1 owns slots of B0 and B1, and B0 owns slots of A0 and A1.
    test "MM cluster: mm_status is ok with the links to the owners of the slots of the node, and degraded while one is down" {
        wait_for_condition 100 100 {
            [s 0 mm_status] eq "ok" && [s -1 mm_status] eq "ok" && [s -2 mm_status] eq "ok" && [s -3 mm_status] eq "ok"
        } else {
            fail "mm_status is not ok: [s 0 mm_status] [s -1 mm_status] [s -2 mm_status] [s -3 mm_status]"
        }
        foreach i {0 1 2 3} n {1 2 2 1} {
            assert_equal $n [s -$i mm_peers_configured]
            assert_equal $n [s -$i mm_peers_connected]
            assert_equal 1 [s -$i mm_synced]
        }
        R 3 CONFIG REWRITE
        catch {R 3 SHUTDOWN NOSAVE}
        wait_for_condition 100 100 {
            [s -1 mm_status] eq "degraded"
        } else {
            fail "mm_status of A1 is not degraded with the link to B1 down: [s -1 mm_status]"
        }
        assert_equal 2 [s -1 mm_peers_configured]
        assert_equal 1 [s -1 mm_peers_connected]
        assert_equal 0 [s -1 mm_synced]
        assert_equal ok [s 0 mm_status]
        restart_server -3 true false
        wait_for_condition 200 100 {
            [s -1 mm_status] eq "ok" && [s -3 mm_status] eq "ok" && [s -1 mm_peers_connected] == 2
        } else {
            fail "mm_status is not ok after the restart of B1: [s -1 mm_status] [s -3 mm_status]"
        }
    }
}

# Cluster A: R0 and R1, cluster B: R2 and R3, same layout. A slot migration A0 -> A1 makes the new link A1-B0, and B0
# merges from A1, whose GC floor is above the next writes of A0 (GC paused on A0 and B0). A1 does not own the other
# slots of A0, so the merge must not raise the GC floor of B0 for them. B0 then loses frames of A0 (queue overflow while
# B0 is down) and merges from A0 after its restart: the increments of A0 must stay on both nodes.
mm_start_two_clusters 2 0 2 0 {tags {"repl external:skip cluster"}} {
    foreach i {0 1 2 3} { R $i CONFIG SET multi-master-peers-map-interval 1 }

    test "MM cluster: the first contact merge of a new link raises the GC floor only for the keys of the peer node, and a later merge keeps the partial writes of the other slots" {
        set ca [valkey_cluster 127.0.0.1:[srv 0 port]]
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 2 2]
        } else {
            fail "the first contact merges did not complete"
        }
        R 0 DEBUG MM-GC-PAUSE 1
        R 2 DEBUG MM-GC-PAUSE 1
        lassign [mm_tag_on 0] tag slot
        lassign [mm_tag_on 0 [list $slot]] ktag kslot
        assert_equal [srv -2 port] [mm_slot_owner_port 2 $kslot]
        $ca set "{$tag}:x" 1
        $ca incr "{$tag}:c"
        $ca set "{$ktag}:c" 0
        wait_for_condition 100 50 {
            [R 2 GET "{$ktag}:c"] eq 0 && [R 2 GET "{$tag}:c"] eq 1
        } else {
            fail "the keys did not reach B0"
        }
        set floor [expr {[getInfoProperty [R 1 INFO replication multimaster] mvcc_clock] + 120000000}]
        assert_equal OK [R 1 DEBUG MM-OPS-GC $floor]
        set merges [s -2 mm_cluster_merges]
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
        wait_for_condition 200 50 {
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 2
        } else {
            fail "the slot did not move: [R 1 CLUSTER GETSLOTMIGRATIONS]"
        }
        wait_for_condition 200 100 {
            [s -2 mm_cluster_merges] > $merges && [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 2 2]
        } else {
            fail "the first contact merge of B0 from A1 did not complete: [R 2 INFO replication multimaster]"
        }
        R 2 CONFIG REWRITE
        R 2 SAVE
        exec kill -9 [srv -2 pid]
        wait_for_condition 100 100 {
            [s 0 active_upstream_runtime_links] == 0
        } else {
            fail "the link of A0 to the stopped node is still up"
        }
        R 0 CONFIG SET rreplay-pending-max-entries 10
        for {set i 0} {$i < 30} {incr i} {
            R 0 INCR "{$ktag}:c"
        }
        assert_match "*replay_fullsync_required=1*" [R 0 INFO replication multimaster]
        restart_server -2 true false
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 2 2]
        } else {
            fail "cluster B is not ok after the restart"
        }
        wait_for_condition 300 100 {
            [mm_cluster_merges_done 0 2] && [mm_cluster_merges_done 2 2] && [s 0 mm_restart_repair] == 0 &&
            [s -2 mm_restart_repair] == 0 && [s -2 mm_cluster_merges] >= 1 &&
            ![string match "*repair_pending=1*" [R 0 INFO replication multimaster]]
        } else {
            fail "B0 did not merge from A0 after its restart: [R 2 INFO replication multimaster]"
        }
        wait_for_condition 50 100 {
            [R 0 GET "{$ktag}:c"] eq 30 && [R 2 GET "{$ktag}:c"] eq 30
        } else {
            fail "the increments of A0 are lost: A0 [R 0 GET "{$ktag}:c"] B0 [R 2 GET "{$ktag}:c"]"
        }
        assert_equal 1 [R 1 GET "{$tag}:c"]
        assert_equal 1 [R 2 GET "{$tag}:c"]
        assert_equal 1 [R 2 GET "{$tag}:x"]
        R 0 CONFIG SET rreplay-pending-max-entries 0
        $ca close
    }
}

# Three clusters: A (R0, replica R1), B (R2 and R3) and C (R4, replica R5). C0 is a third origin for the link A0-B0.
mm_start_clusters {{1 1} {2 0} {1 1}} {tags {"repl external:skip cluster"}} {
    foreach i {0 2 3 4} {
        R $i CONFIG SET mm-divergence-confirm-time 1
        R $i CONFIG SET multi-master-peers-map-interval 1
    }
    R 2 CONFIG SET cluster-require-full-coverage no
    R 3 CONFIG SET cluster-require-full-coverage no
    wait_for_condition 200 100 {
        [mm_cluster_merges_done 0 1] && [mm_cluster_merges_done 2 3]
    } else {
        fail "the first contact merges did not complete"
    }

    test "MM cluster: a moved frame of a third origin does not make a divergence on a link (mm-waiting)" {
        set slot 9000
        while {[R 3 CLUSTER COUNTKEYSINSLOT $slot] != 0} { incr slot }
        R 4 DEBUG MM-MAP-PAUSE 1
        set b0 [R 2 CLUSTER MYID]
        R 3 CLUSTER SETSLOT $slot NODE $b0
        R 2 CLUSTER SETSLOT $slot NODE $b0
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 2 2]
        } else {
            fail "cluster B did not agree on the new owner"
        }
        wait_for_condition 100 100 {
            [mm_links_digest {0 2 2 0} match]
        } else {
            fail "the convergence check of A0-B0 is not match after the new map"
        }
        set k1 [mm_key_in_slot moved: $slot]
        set k2 [mm_key_in_slot after: 100]
        R 4 SET $k1 one
        wait_for_condition 100 50 {
            [regexp {mm_cluster_peer1:[^\r\n]*waiting_min=[1-9]} [R 4 INFO replication multimaster]]
        } else {
            fail "the frame of C0 did not wait for the map of cluster B"
        }
        R 2 CLIENT PAUSE 10000 WRITE
        R 4 SET $k2 two
        after 1500
        assert_morethan [mm_origin_field 2 [mm_origin_id_of 4] waiting] 0
        R 2 CLIENT UNPAUSE
        wait_for_condition 100 50 {
            [R 2 GET $k2] eq "two" && [R 0 GET $k2] eq "two" && [R 0 GET $k1] eq "one"
        } else {
            fail "the frames of C0 did not arrive"
        }
        assert_equal {} [R 2 GET $k1]
        after 3500
        assert_equal unknown [mm_origin_field 0 [mm_origin_id_of 2] digest]
        assert_equal unknown [mm_origin_field 2 [mm_origin_id_of 0] digest]
        assert_equal 0 [s 0 mm_divergence_detected]
        assert_equal 0 [s -2 mm_divergence_detected]
        R 4 DEBUG MM-MAP-PAUSE 0
        wait_for_condition 100 100 {
            [R 2 GET $k1] eq "one" && [mm_origin_field 2 [mm_origin_id_of 4] waiting] == 0 && [mm_links_digest {0 2 2 0} match]
        } else {
            fail "the convergence check of A0-B0 is not match after the moved frame arrived"
        }
        assert_equal 0 [s 0 mm_divergence_detected]
        assert_equal 0 [s -2 mm_divergence_detected]
    }

    test "MM cluster: a frame of a third origin for a slot without an owner does not make a divergence on a link (mm-waiting)" {
        R 4 DEBUG MM-MAP-PAUSE 0
        set slot 12000
        while {[R 3 CLUSTER COUNTKEYSINSLOT $slot] != 0} { incr slot }
        R 3 CLUSTER DELSLOTS $slot
        R 2 CLUSTER DELSLOTS $slot
        wait_for_condition 1000 50 {
            [mm_slot_owner_port 2 $slot] eq "" && [mm_cluster_consistent 2 2]
        } else {
            fail "cluster B did not remove the owner of the slot"
        }
        wait_for_condition 100 100 {
            [regexp {mm_cluster_peer1:[^\r\n]*slots=16383,} [R 4 INFO replication multimaster]]
        } else {
            fail "C0 does not have the new map of cluster B"
        }
        R 4 DEBUG MM-MAP-PAUSE 1
        R 2 CLUSTER ADDSLOTS $slot
        wait_for_condition 1000 50 {
            [mm_slot_owner_port 3 $slot] == [srv -2 port] && [mm_cluster_consistent 2 2]
        } else {
            fail "cluster B did not agree on the new owner"
        }
        wait_for_condition 100 100 {
            [mm_links_digest {0 2 2 0} match]
        } else {
            fail "the convergence check of A0-B0 is not match after the new map"
        }
        set k3 [mm_key_in_slot parked: $slot]
        set k4 [mm_key_in_slot after: 200]
        R 2 CLIENT PAUSE 10000 WRITE
        set rd [valkey_deferring_client -4]
        $rd SET $k3 three
        $rd SET $k4 four
        $rd read
        $rd read
        $rd close
        after 1500
        assert_morethan [mm_origin_field 2 [mm_origin_id_of 4] waiting] 0
        R 2 CLIENT UNPAUSE
        wait_for_condition 100 50 {
            [R 2 GET $k4] eq "four" && [R 0 GET $k4] eq "four" && [R 0 GET $k3] eq "three"
        } else {
            fail "the frames of C0 did not arrive"
        }
        assert_equal {} [R 2 GET $k3]
        after 3500
        assert_equal unknown [mm_origin_field 0 [mm_origin_id_of 2] digest]
        assert_equal unknown [mm_origin_field 2 [mm_origin_id_of 0] digest]
        assert_equal 0 [s 0 mm_divergence_detected]
        assert_equal 0 [s -2 mm_divergence_detected]
        R 4 DEBUG MM-MAP-PAUSE 0
        wait_for_condition 100 100 {
            [R 2 GET $k3] eq "three" && [mm_origin_field 2 [mm_origin_id_of 4] waiting] == 0 && [mm_links_digest {0 2 2 0} match]
        } else {
            fail "the convergence check of A0-B0 is not match after the parked frame arrived"
        }
        assert_equal 0 [s 0 mm_divergence_detected]
        assert_equal 0 [s -2 mm_divergence_detected]
    }

    test "MM cluster: a full mesh of clusters relays no frame and no message (relay records)" {
        foreach i {0 2 3 4} { assert_equal 4 [s -$i mm_cluster_relay_records] }
        set before {}
        foreach i {0 2 3 4} { lappend before [expr {[s -$i mm_cluster_relayed_frames] + [s -$i mm_cluster_relayed_messages]}] }
        for {set i 0} {$i < 50} {incr i} {
            R 0 SET "{mesh}:a:$i" $i
            R 4 SET "{mesh}:c:$i" $i
        }
        R 0 PUBLISH meshnews hello
        wait_for_condition 100 50 {
            [R 4 GET "{mesh}:a:49"] eq 49 && [R 0 GET "{mesh}:c:49"] eq 49
        } else {
            fail "the writes did not reach the other clusters"
        }
        set after {}
        foreach i {0 2 3 4} { lappend after [expr {[s -$i mm_cluster_relayed_frames] + [s -$i mm_cluster_relayed_messages]}] }
        assert_equal $before $after
        foreach i {0 2 3 4} { assert_equal 0 [s -$i mm_cluster_relayed_origins] }
    }
}

mm_start_two_clusters 1 1 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster: a peer cluster of one node that does not know its own address gets a slot map and links" {
        # The node of cluster B never got a CLUSTER MEET, so it does not know its own address.
        assert_equal {} [lindex [R 2 CLUSTER SLOTS] 0 2 0]
        set info [R 0 INFO multimaster]
        assert_match "*state=ok,primaries=1,slots=16384,*" $info
        set info [R 2 INFO multimaster]
        assert_match "*state=ok,primaries=1,slots=16384,*" $info
        R 1 READONLY
        for {set i 0} {$i < 50} {incr i} {
            R 0 SET "one:a$i" $i
            R 2 SET "one:b$i" $i
        }
        wait_for_condition 100 100 {
            [R 2 GET one:a49] eq {49} && [R 0 GET one:b49] eq {49} && [R 1 GET one:b49] eq {49}
        } else {
            fail "the writes did not reach the other cluster"
        }
        for {set i 0} {$i < 50} {incr i} {
            assert_equal $i [R 2 GET "one:a$i"]
            assert_equal $i [R 0 GET "one:b$i"]
        }
        wait_for_condition 100 100 {
            [s 0 mm_status] eq "ok" && [s -2 mm_status] eq "ok"
        } else {
            fail "mm_status is not ok: [s 0 mm_status] [s -2 mm_status]"
        }
        assert_equal 0 [s 0 mm_divergence_detected]
        assert_equal 0 [s -2 mm_divergence_detected]
    }
}

# Cluster A: A0 owns all slots. Cluster B: B0 0-5461 (R 1), B1 (R 2), B2 (R 3), R 4 replicates B0. A0 has B0 as seed.
mm_start_two_clusters 1 0 3 1 {tags {"repl external:skip cluster"}} {
    test "MM cluster: a link error starts a read of the slot map of the peer cluster at once" {
        R 0 CONFIG SET multi-master-peers-map-interval 3600
        R 0 CONFIG SET repl-timeout 5
        wait_for_condition 100 100 {
            [mm_cluster_peers_ready 0 1] && [s 0 upstream_runtime_entries] == 3 && [s 0 active_upstream_runtime_links] == 3
        } else {
            fail "A0 does not have its three links"
        }
        after 1500
        set reads [s 0 mm_cluster_map_reads]
        set ::mm_gone_origin [mm_origin_id_of 1]
        exec kill -9 [srv -1 pid]
        wait_for_condition 25 100 {
            [s 0 mm_cluster_map_reads] > $reads
        } else {
            fail "the link error did not start a map read: [s 0 mm_cluster_map_reads] reads, $reads before"
        }
    }

    test "MM cluster: the frames for an old primary that does not come back go to the new owner, and its origin no longer holds the GC" {
        set old $::mm_gone_origin
        set tag [mm_key_in_slot gone: 100]
        for {set i 0} {$i < 20} {incr i} {
            R 0 SET "{$tag}:$i" "g$i"
        }
        R 0 SET "{$tag}:del" x
        R 0 DEL "{$tag}:del"
        wait_for_condition 200 100 {
            [lindex [R 4 ROLE] 0] eq "master" && [s -4 multi_master] == 1
        } else {
            fail "the replica of B0 did not become the primary"
        }
        wait_for_condition 200 100 {
            [s 0 upstream_runtime_entries] == 3 && [s 0 active_upstream_runtime_links] == 3 && [R 4 GET "{$tag}:19"] eq "g19"
        } else {
            fail "A0 still has a link to the old primary: [R 0 INFO replication multimaster]"
        }
        for {set i 0} {$i < 20} {incr i} {
            assert_equal "g$i" [R 4 GET "{$tag}:$i"]
        }
        verify_log_message 0 "*is down, and the node owns no slot of this node now: its * queued frames go to the new owners*" 0
        wait_for_condition 300 100 {
            [s 0 mm_mesh_left_dropped] == 1 && [lsearch [mm_origin_ids 0] $old] < 0
        } else {
            fail "the progress of the old primary stays on A0: [R 0 INFO replication multimaster]"
        }
        wait_for_condition 300 100 {
            [mm_cluster_no_tombstones 0 1] && [mm_cluster_no_tombstones 2 3]
        } else {
            fail "the GC by progress does not remove the tombstone: [R 0 INFO replication multimaster]"
        }
        assert_equal {} [R 0 GET "{$tag}:del"]
        assert_equal {} [R 4 GET "{$tag}:del"]
    }
}

# Cluster A: A0 (R 0). Cluster B: B0 owns all slots (R 1, the seed of A0), R 2 replicates B0.
mm_start_two_clusters 1 0 1 1 {tags {"repl external:skip cluster"}} {
    test "MM cluster: a map read uses the replicas of the peer cluster after a failover of a primary that is the seed" {
        R 0 CONFIG SET multi-master-peers-map-interval 3600
        R 2 READONLY
        wait_for_condition 100 100 {
            [mm_cluster_peers_ready 0 1] && [s 0 active_upstream_runtime_links] == 1 && [s -2 master_link_status] eq {up}
        } else {
            fail "A0 does not have its link to B0"
        }
        after 1500
        set before [R 0 INFO replication multimaster]
        exec kill -9 [srv -1 pid]
        R 2 CLUSTER FAILOVER TAKEOVER
        wait_for_condition 200 100 {
            [lindex [R 2 ROLE] 0] eq "master" && [s -2 multi_master] == 1
        } else {
            fail "the replica of B0 did not become the primary"
        }
        wait_for_condition 200 100 {
            [string match "*mm_cluster_peer0:*state=ok,primaries=1,slots=16384,links=1,*" [R 0 INFO replication multimaster]] &&
            [s 0 active_upstream_runtime_links] == 1
        } else {
            fail "A0 did not read the map from the replica address: [R 0 INFO replication multimaster]"
        }
        for {set i 0} {$i < 20} {incr i} {
            R 0 SET "after:$i" "a$i"
        }
        R 2 SET "b:new" "from-b"
        wait_for_condition 100 100 {
            [R 2 GET "after:19"] eq "a19" && [R 0 GET "b:new"] eq "from-b"
        } else {
            fail "the writes of A0 did not reach the new primary of B"
        }
        for {set i 0} {$i < 20} {incr i} {
            assert_equal "a$i" [R 2 GET "after:$i"]
        }
        wait_for_condition 100 100 {
            [R 0 DEBUG DIGEST] eq [R 2 DEBUG DIGEST]
        } else {
            fail "the digests of A0 and the new primary of B differ"
        }
        assert_match "*mm_cluster_peer0:*,replicas=1*" $before
        assert_match "*mm_cluster_peer0:*,replicas=0*" [R 0 INFO replication multimaster]
    }
}

# Cluster A: R0 and R1. Cluster B: R2 and R3. A slot of R0 and R2 moves to R1 in A; R1 sees R2 as its owner in B and
# links to R2. R2 reads the map of A only each hour: its slot moves to R3 before it sees R1 as an owner, so R2 never
# links to R1. R1 then removes its link to R2 and must also remove the progress of R2 (008 C11, mm-unlink-peer).
mm_start_two_clusters 2 0 2 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster: the progress of a peer node that never linked to this node goes with the link of this node" {
        set slot 600
        foreach i {0 1 3} { R $i CONFIG SET multi-master-peers-map-interval 1 }
        R 2 CONFIG SET multi-master-peers-map-interval 3600
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 4] && [s 0 mvcc_gc_progress_clock] > 0 && [s -1 mvcc_gc_progress_clock] > 0 &&
            [s -2 mvcc_gc_progress_clock] > 0 && [s -3 mvcc_gc_progress_clock] > 0
        } else {
            fail "no GC by progress on the four primaries"
        }
        set r2 [mm_origin_id_of 2]
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
        wait_for_condition 200 50 {
            [mm_slot_owner_port 0 $slot] eq [srv -1 port] && [mm_slot_owner_port 1 $slot] eq [srv -1 port]
        } else {
            fail "the slot did not move in A: [R 0 CLUSTER GETSLOTMIGRATIONS]"
        }
        wait_for_condition 200 50 {
            [lsearch [mm_origin_ids 1] $r2] >= 0 && [mm_cluster_merges_done 0 4]
        } else {
            fail "R1 did not link to R2: [R 1 INFO multimaster]"
        }
        R 2 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 3 CLUSTER MYID]
        wait_for_condition 200 50 {
            [mm_slot_owner_port 2 $slot] eq [srv -3 port] && [mm_slot_owner_port 3 $slot] eq [srv -3 port]
        } else {
            fail "the slot did not move in B: [R 2 CLUSTER GETSLOTMIGRATIONS]"
        }
        set clock [s -2 mvcc_clock]
        wait_for_condition 200 100 {
            [lsearch [mm_origin_ids 1] $r2] < 0 && [s -1 mvcc_gc_progress_clock] > $clock && [s -3 mvcc_gc_progress_clock] > $clock
        } else {
            fail "R1 keeps the progress of R2, or the GC by progress of R1 and R3 stops: [R 1 INFO multimaster]"
        }
        assert_equal 1 [s -1 mm_cluster_unlink_peer_drops]
    }
}

mm_start_two_clusters 1 1 1 1 {tags {"repl external:skip cluster"}} {
    test "MM cluster: the replica of a no-forward primary gets the frames of the peer cluster" {
        R 0 CONFIG SET multi-master-no-forward yes
        set cb [valkey_cluster 127.0.0.1:[srv -2 port]]
        for {set i 0} {$i < 200} {incr i} {
            $cb set "nf:b:$i" "vb$i"
        }
        $cb close
        wait_for_condition 100 100 {
            [R 0 DEBUG DIGEST] eq [R 2 DEBUG DIGEST]
        } else {
            fail "the writes of cluster B did not reach the primary of cluster A"
        }
        wait_for_condition 100 100 {
            [R 1 DEBUG DIGEST] eq [R 0 DEBUG DIGEST]
        } else {
            fail "the replica is not a copy of its no-forward primary: [R 1 DBSIZE] keys, the primary [R 0 DBSIZE]"
        }
        assert_equal 200 [R 1 DBSIZE]
        R 0 CONFIG SET multi-master-no-forward no
    }
}

# A frame on the forward link of a peer cluster that the receiver rejects (here DEBUG MM-FRAME-REJECT)
# stays in the replay queue of the sender until its ACK. The first reject closes the link before the frame, and the
# sender sends it again; the same frame rejected again is skipped with its ACK, the link stays, and the sender asks
# the receiver for a merge of the sender (REPLCONF mm-repair), which brings the key. The replica of the receiver gets
# it with the full sync after that merge. Cluster A: R0. Cluster B: R1 (rejects SETNX) and its replica R2.
mm_start_two_clusters_nodes 1 0 1 1 {} {tags {"repl external:skip cluster"}} {
    test "MM cluster link reject: a frame of a peer cluster that the receiver rejects again after a re-send is skipped with its ACK, and a merge of the sender brings its key" {
        R 1 DEBUG MM-FRAME-REJECT setnx
        R 2 READONLY
        R 0 SET clrej:before v
        wait_for_condition 100 100 {[R 1 GET clrej:before] eq {v}} else { fail "R1 does not get the writes of cluster A" }
        set loglines0 [count_log_lines 0]
        set loglines1 [count_log_lines -1]
        assert_equal 1 [R 0 SETNX clrej:k v]
        R 0 SET clrej:after v
        wait_for_condition 100 100 {[R 1 GET clrej:after] eq {v}} else {
            fail "R1 does not get the write after the frame that it rejects: [R 1 INFO multimaster]"
        }
        wait_for_condition 200 100 {
            [R 1 GET clrej:k] eq {v} && [s -1 mm_merge_in_progress] == 0 && [s -1 mm_repair_queue] == 0
        } else {
            fail "R1 does not have the key of the frame that it rejects: [R 1 INFO multimaster]"
        }
        verify_log_message -1 "*on the forward link of peer * is not valid on this node also after a re-send*" $loglines1
        verify_log_message 0 "*rejects the frame * of the forward link of this node also after a re-send*" $loglines0
        assert_equal 1 [s -1 mm_link_rejects]
        assert_equal 1 [s -1 mm_link_reject_resends]
        wait_for_condition 200 100 {
            [R 0 DEBUG DIGEST] eq [R 1 DEBUG DIGEST] && [R 1 DEBUG DIGEST] eq [R 2 DEBUG DIGEST]
        } else {
            fail "the nodes do not converge: R0 [R 0 DBSIZE] R1 [R 1 DBSIZE] R2 [R 2 DBSIZE] keys"
        }
        after 2000
        assert_equal 1 [s -1 mm_link_rejects]
        assert_equal 1 [s -1 mm_link_reject_resends]
        assert_equal v [R 2 GET clrej:k]
    }
}

# A divergence repair between two peer clusters is a merge session in each direction. The node with the lower origin
# ID (L) asks, and the origin (H) queues its session from L. A merge with changes closes the replica connections of its
# node, also the connection that serves the merge session of the other direction, so the two sessions must not run at
# the same time: the session of L waits for the session of H. Cluster A: R0. Cluster B: R1.
mm_start_two_clusters 1 0 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster: the two merge sessions of a divergence repair run one after the other, one in each direction" {
        foreach i {0 1} {
            R $i CONFIG SET mm-divergence-confirm-time 1
            R $i CONFIG SET mm-divergence-repair yes
        }
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 1] && [mm_cluster_merges_done 1 1] && [mm_links_digest {0 1 1 0} match]
        } else {
            fail "the first contact merges did not complete"
        }
        if {[string compare [mm_origin_id_of 0] [mm_origin_id_of 1]] < 0} {
            set L 0; set H 1
        } else {
            set L 1; set H 0
        }
        for {set i 0} {$i < 12} {incr i} { R $L SET mm:fill:$i [string repeat v 20000] }
        wait_for_condition 100 100 {
            [R $H DBSIZE] == [R $L DBSIZE] && [mm_links_digest {0 1 1 0} match]
        } else {
            fail "the fill keys did not reach the peer cluster"
        }
        foreach i {0 1} { R $i CONFIG SET rdbcompression no }
        R $H CONFIG SET rdb-key-save-delay 300000
        set merges_l [s -$L mm_cluster_merges]
        set merges_h [s -$H mm_cluster_merges]
        set failures [list [s -$L mm_cluster_merge_failures] [s -$H mm_cluster_merge_failures]]
        set repairs_l [s -$L mm_divergence_repairs]
        set lines_l [count_log_lines -$L]
        set lines_h [count_log_lines -$H]
        set origin 8888888888888888888888888888888888888888
        set ts [clock microseconds]
        foreach {idx frames} [list $H [list 1 0 k1 old 2 3 k2 new] $L [list 1 1 k1 new 2 2 k2 old]] {
            set peer [valkey_client -$idx]
            assert_equal OK [$peer replconf capa rreplay-peer]
            foreach {rid dt key value} $frames {
                $peer rreplay $origin 0 $rid [expr {$ts + $dt}] SET "mm:rep:$key" $value
            }
            $peer close
        }
        wait_for_condition 100 100 {
            [s -$L mm_divergence_repairs] == $repairs_l + 1
        } else {
            fail "L did not ask for the repair: [mm_origin_field $L [mm_origin_id_of $H] digest]"
        }
        wait_for_condition 400 100 {
            [R $L GET mm:rep:k1] eq {new} && [R $L GET mm:rep:k2] eq {new} &&
            [R $H GET mm:rep:k1] eq {new} && [R $H GET mm:rep:k2] eq {new} &&
            [mm_links_digest {0 1 1 0} match] && [s -$L mm_repair_queue] == 0 && [s -$H mm_repair_queue] == 0 &&
            [s -$L mm_cluster_merge] eq {none} && [s -$H mm_cluster_merge] eq {none}
        } else {
            fail "the repair did not make the clusters converge: L=[R $L MGET mm:rep:k1 mm:rep:k2] H=[R $H MGET mm:rep:k1 mm:rep:k2]"
        }
        after 2000
        R $H CONFIG SET rdb-key-save-delay 0
        foreach i {0 1} { R $i CONFIG SET rdbcompression yes }
        assert_equal $failures [list [s -$L mm_cluster_merge_failures] [s -$H mm_cluster_merge_failures]]
        assert_equal [expr {$merges_l + 1}] [s -$L mm_cluster_merges]
        assert_equal [expr {$merges_h + 1}] [s -$H mm_cluster_merges]
        assert_equal [expr {$repairs_l + 1}] [s -$L mm_divergence_repairs]
        assert_equal 0 [s -$H mm_divergence_repairs]
        foreach {idx lines} [list $L $lines_l $H $lines_h] {
            set log [exec tail -n +[expr {$lines + 1}] < [srv -$idx stdout]]
            foreach bad {{failed (} {Repair again}} {
                if {[string first $bad $log] >= 0} {fail "server $idx log has '$bad' after the divergence"}
            }
        }
        assert_equal 1 [mm_links_digest {0 1 1 0} match]
    }
}

# A merge session tells the peer the version of this node (REPLCONF version), so the peer sends its RDB in the newest
# RDB version that this node reads. Without it the peer sends RDB 11, which cannot hold a hash with field TTLs, and each
# session from a node with such a key fails. Cluster A: R0. Cluster B: R1, connected after the writes (first contact).
mm_start_two_clusters 1 0 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster: a merge session gets a hash with field TTLs from the peer node" {
        R 0 HSET mm:hfe f1 a f2 b
        assert_equal 1 [R 0 HEXPIRE mm:hfe 1000 FIELDS 1 f1]
        R 0 SET mm:plain x
        mm_two_clusters_connect 1 0 1 0
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 1] && [mm_cluster_merges_done 1 1] && [R 1 GET mm:plain] eq {x}
        } else {
            fail "the first contact merges did not complete: failures [s 0 mm_cluster_merge_failures] [s -1 mm_cluster_merge_failures]"
        }
        assert_equal {a b} [R 1 HMGET mm:hfe f1 f2]
        assert_range [lindex [R 1 HTTL mm:hfe FIELDS 1 f1] 0] 900 1000
        assert_equal -1 [lindex [R 1 HTTL mm:hfe FIELDS 1 f2] 0]
        assert_equal 0 [s -1 mm_cluster_merge_failures]
    }
} 0

# The progress values of the convergence check (AUX mm-slot-applied) of an origin that a node has no progress for: the
# old origin ID of the node, or an origin that came only with a merged RDB. They go, so the check of the link is not
# unknown for good.
proc mm_sa_new_origin_id {} {
    set id {}
    for {set i 0} {$i < 40} {incr i} {append id [format %x [expr {int(rand() * 16)}]]}
    return $id
}

mm_start_two_clusters 1 0 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster: a node with a new origin ID drops the progress values of its old ID, so the convergence check is match again" {
        wait_for_condition 200 100 {
            [mm_cluster_consistent 0 1] && [mm_cluster_consistent 1 1]
        } else {
            fail "the clusters are not ok"
        }
        for {set i 0} {$i < 50} {incr i} {
            R 0 SET "{sa$i}:a" a$i
            R 1 SET "{sb$i}:b" b$i
        }
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 1] && [mm_cluster_merges_done 1 1] &&
            [R 0 DEBUG DIGEST] eq [R 1 DEBUG DIGEST] && [mm_links_digest {0 1 1 0} match]
        } else {
            fail "the convergence check is not match before the restart"
        }
        set old [mm_origin_id_of 0]
        set new [mm_sa_new_origin_id]
        R 0 CONFIG REWRITE
        set fp [open [srv 0 config_file] a]
        puts $fp "multi-master-origin-id $new"
        close $fp
        restart_server 0 true false 1 save
        wait_for_condition 200 100 {
            [mm_cluster_consistent 0 1]
        } else {
            fail "A0 is not ok after the restart"
        }
        assert_equal $new [mm_origin_id_of 0]
        verify_log_message 0 "*New origin ID with the data of the old origin ID $old*" 0
        R 0 SET "{sa0}:after" x
        wait_for_condition 300 100 {
            $new in [mm_origin_ids 1] && $old ni [mm_origin_ids 1] && [R 1 GET "{sa0}:after"] eq {x} &&
            [mm_cluster_merges_done 0 1] && [mm_cluster_merges_done 1 1]
        } else {
            fail "B0 did not get the new origin ID of A0: [mm_origin_ids 1]"
        }
        # B0 removed the values of the old ID when the link got the new ID. If A0 keeps them, the check of A0 hashes the
        # old ID and the check of B0 does not, so the two hashes never match.
        wait_for_condition 1500 100 {
            [mm_links_digest {0 1 1 0} match] && [s 0 mm_cluster_slot_applied_origins] == 2 &&
            [s -1 mm_cluster_slot_applied_origins] == 2
        } else {
            fail "the convergence check did not reach match: A0 [mm_origin_field 0 [mm_origin_id_of 1] digest], B0 [mm_origin_field 1 $new digest], values A0 [s 0 mm_cluster_slot_applied_origins], B0 [s -1 mm_cluster_slot_applied_origins]"
        }
        after 3000
        assert {[mm_links_digest {0 1 1 0} match]}
    }

    # The old origin ID has no heartbeat, so its progress (from the mm-cover AUX) held the epoch close for repl-timeout.
    test "MM cluster: a node with a new origin ID has no progress of its old ID after the restart, and closes epochs at once" {
        set old [mm_origin_id_of 0]
        set new [mm_sa_new_origin_id]
        R 0 CONFIG SET repl-timeout 60
        R 0 CONFIG REWRITE
        set fp [open [srv 0 config_file] a]
        puts $fp "multi-master-origin-id $new"
        close $fp
        restart_server 0 true false 1 save
        assert_equal $new [mm_origin_id_of 0]
        set listed [expr {$old in [mm_origin_ids 0]}]
        set closed [s 0 mm_epoch_closed]
        wait_for_condition 150 100 {
            [mm_cluster_consistent 0 1] && [s 0 mm_epoch_closed] > $closed + 2
        } else {
            fail "A0 closes no epoch: closed $closed -> [s 0 mm_epoch_closed], origins [mm_origin_ids 0]"
        }
        assert_equal 0 $listed
        assert {$old ni [mm_origin_ids 0]}
        verify_log_message 0 "*Origin $old is retired by this node*" 0
    }
}

mm_start_two_clusters 1 0 1 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster: the progress values of an origin that came only with a merged RDB go after repl-timeout, so the convergence check is match again" {
        wait_for_condition 200 100 {
            [mm_cluster_consistent 0 1] && [mm_cluster_consistent 1 1]
        } else {
            fail "the clusters are not ok"
        }
        R 1 CONFIG SET multi-master-no-forward yes
        for {set i 0} {$i < 20} {incr i} {
            R 0 SET "{sc$i}:a" a$i
            R 1 SET "{sd$i}:b" b$i
        }
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 1] && [mm_cluster_merges_done 1 1] &&
            [R 0 DEBUG DIGEST] eq [R 1 DEBUG DIGEST] && [mm_links_digest {0 1 1 0} match]
        } else {
            fail "the convergence check is not match before the frame of the other origin"
        }
        # A node that is not a peer of A0 sends a frame to B0. B0 does not forward it, so only a merge brings it to A0.
        set x [mm_sa_new_origin_id]
        set peer [valkey_client -1]
        foreach cmd [list {replconf capa rreplay-peer} [list replconf uuid $x] {replconf mm-boot 1000}] {
            assert_equal OK [$peer {*}$cmd]
        }
        mm_peer_rreplay $peer $x 0 1 [clock microseconds] SET "{sx}:k" fromx
        $peer close
        assert_equal fromx [R 1 GET "{sx}:k"]
        R 0 CONFIG SET repl-timeout 5
        R 0 CONFIG REWRITE
        R 0 SAVE
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        wait_for_condition 200 100 {
            [mm_cluster_consistent 0 1]
        } else {
            fail "A0 is not ok after the restart"
        }
        wait_for_condition 300 100 {
            [R 0 GET "{sx}:k"] eq {fromx} && [s 0 mm_restart_repair] == 0 && [mm_cluster_merges_done 0 1] &&
            [mm_cluster_merges_done 1 1]
        } else {
            fail "A0 did not merge from B0 after the restart"
        }
        assert {$x ni [mm_origin_ids 0]}
        wait_for_condition 300 100 {
            [mm_links_digest {0 1 1 0} match] && [s 0 mm_cluster_slot_applied_origins] == 2
        } else {
            fail "the convergence check did not reach match: A0 [mm_origin_field 0 [mm_origin_id_of 1] digest], B0 [mm_origin_field 1 [mm_origin_id_of 0] digest], values A0 [s 0 mm_cluster_slot_applied_origins]"
        }
        assert_morethan_equal [s 0 mm_cluster_slot_applied_dropped] 1
        verify_log_message 0 "*Origin $x: no progress on this node for 5 seconds*" 0
        after 3000
        assert {[mm_links_digest {0 1 1 0} match]}
    }
}

# A0, A1 (R 0, R 1) and B0, B1 (R 2, R 3): the same slots in the two clusters.
mm_start_two_clusters 2 0 2 0 {tags {"repl external:skip cluster"} overrides {save {} mm-divergence-confirm-time 1 mm-divergence-repair yes maxmemory-policy allkeys-random}} {
    test "MM cluster: the evictions of a node start no divergence, only on the link with common slots" {
        foreach {a tag} [list 0 [mm_key_in_slot evc: 100] 1 [mm_key_in_slot evc: 12000]] {
            for {set i 0} {$i < 1000} {incr i} {R $a SET "{$tag}:$i" [string repeat x 1000]}
        }
        wait_for_condition 200 100 {
            [mm_cluster_merges_done 0 4] && [R 2 DBSIZE] == 1000 && [R 3 DBSIZE] == 1000 && [mm_links_digest {0 2 2 0 1 3 3 1} match]
        } else {
            fail "the clusters are not equal"
        }
        R 0 CONFIG SET maxmemory [expr {[s 0 used_memory] - [s 0 mem_not_counted_for_evict] - 200000}]
        set tag [mm_key_in_slot evc: 100]
        for {set i 0} {$i < 30} {incr i} {
            R 0 SET "{$tag}:w$i" [string repeat x 1000]
            after 100
        }
        assert_morethan [s 0 evicted_keys] 100
        after 2000
        assert_equal 1 [mm_links_digest {0 2 2 0} evicting]
        assert_equal 1 [mm_links_digest {1 3 3 1} match]
        assert_equal 0 [mm_links_digest {0 3} evicting]
        assert_equal {local peer} [list [mm_origin_field 0 [mm_origin_id_of 2] evicting] [mm_origin_field 2 [mm_origin_id_of 0] evicting]]
        assert_equal {1 0 1 0} [lmap i {0 1 2 3} {s -$i mm_evicting_origins}]
        assert_equal {0 0 0 0} [lmap i {0 1 2 3} {s -$i mm_divergence_detected}]
        R 0 CONFIG SET maxmemory 0
        wait_for_condition 300 100 {
            [R 0 DBSIZE] == 1030 && [mm_links_digest {0 2 2 0 1 3 3 1} match]
        } else {
            fail "A0 did not get its keys back: [R 0 DBSIZE]"
        }
    }
}
