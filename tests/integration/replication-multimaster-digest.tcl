# Online convergence check: the digest of the key clocks and the digest of the processed frames in the heartbeat
# (REPLCONF mm-digest), the divergence detection and the repair.

proc mm_digest_state {r id} {
    foreach line [split [$r info multimaster] "\r\n"] {
        if {[regexp "^mm_origin_\[0-9\]+:id=$id,.*,digest=(\[a-z\]+)" $line -> state]} {return $state}
    }
    return {}
}

proc mm_digests_match {a b ida idb} {
    expr {[status $a mm_digest] eq [status $b mm_digest] &&
          [status $a mm_applied_digest] eq [status $b mm_applied_digest] &&
          [mm_digest_state $a $idb] eq {match} && [mm_digest_state $b $ida] eq {match}}
}

# DEBUG DIGEST has only a mark for a key with a TTL, so the tests compare the datasets with dataset_digest
# (tests/support/util.tcl), which also has the key TTLs and the hash field TTLs of all databases.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    test {MM digest: dataset_digest sees another key TTL or hash field TTL that DEBUG DIGEST does not see} {
        set A [srv -1 client]
        set B [srv 0 client]
        set at [expr {[clock milliseconds] + 3600000}]
        foreach n [list $A $B] {
            $n select 9
            $n set dd:k v PXAT $at
            $n hset dd:h f1 a f2 b
            $n hpexpireat dd:h $at FIELDS 1 f1
            $n select 10
            $n set dd:k2 v PXAT $at
            $n select 9
        }
        assert_equal [dataset_digest $A] [dataset_digest $B]
        assert_equal 9 [lindex [regexp -inline {db=(\d+)} [$A client info]] 1]
        wait_for_digest_match [list $A $B] 1
        $B pexpireat dd:k [expr {$at + 1000}]
        assert_equal [$A debug digest] [$B debug digest]
        assert_not_equal [dataset_digest $A] [dataset_digest $B]
        $B pexpireat dd:k $at
        $B hpexpireat dd:h [expr {$at + 1000}] FIELDS 1 f1
        assert_equal [$A debug digest] [$B debug digest]
        assert_not_equal [dataset_digest $A] [dataset_digest $B]
        $B hpexpireat dd:h $at FIELDS 1 f1
        $B select 10
        $B pexpireat dd:k2 [expr {$at + 1000}]
        $B select 9
        assert_equal [$A debug digest] [$B debug digest]
        assert_not_equal [dataset_digest $A] [dataset_digest $B]
        assert_error {*the datasets did not converge*} {wait_for_digest_match [list $A $B] 2 10}
        $B select 10
        $B pexpireat dd:k2 $at
        $B select 9
        assert_equal [dataset_digest $A] [dataset_digest $B]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set nodeA [srv -2 client]
    set nodeA_host [srv -2 host]
    set nodeA_port [srv -2 port]
    set nodeB [srv -1 client]
    set nodeB_host [srv -1 host]
    set nodeB_port [srv -1 port]
    set nodeC [srv 0 client]

    foreach n [list $nodeA $nodeB $nodeC] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n config set mvcc-tombstone-max-age 0
        $n config set mm-divergence-confirm-time 2
        $n select 9
    }
    set idA [status $nodeA mm_origin_id]
    set idB [status $nodeB mm_origin_id]

    test {MM digest: the nodes of a mesh have the same digests after writes} {
        $nodeA replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not connect to nodeB"
        }
        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "the 2-node mesh did not connect"
        }
        $nodeA select 10
        $nodeA set mm:flushed:1 v
        $nodeA hset mm:flushed:2 f v
        $nodeA select 9
        for {set i 0} {$i < 20} {incr i} {
            $nodeA set mm:a:$i $i
            $nodeB hset mm:h f$i $i
        }
        $nodeA del mm:a:0 mm:a:1
        $nodeB hdel mm:h f0
        $nodeA sadd mm:s a b c
        $nodeB srem mm:s b
        $nodeB zadd mm:z 1 a 2 b
        $nodeA rpush mm:l a b
        $nodeB lpush mm:l c
        $nodeA expire mm:a:2 1000
        $nodeB persist mm:a:2
        $nodeA set mm:a:3 v px 50
        $nodeB select 10
        $nodeB flushdb
        $nodeB select 9
        wait_for_condition 100 100 {
            [mm_digests_match $nodeA $nodeB $idA $idB]
        } else {
            fail "the digests are not the same: A=[status $nodeA mm_digest]/[status $nodeA mm_applied_digest] B=[status $nodeB mm_digest]/[status $nodeB mm_applied_digest]"
        }
        assert {[status $nodeA mm_digest] ne {0000000000000000}}
        assert {[status $nodeA mm_applied_digest] ne {0000000000000000}}
        assert_equal 0 [status $nodeA mm_divergence_detected]
        assert_equal 0 [status $nodeB mm_divergence_detected]
    }

    test {MM digest: GC by progress keeps the digests the same} {
        wait_for_condition 100 100 {
            [status $nodeA mvcc_key_clock_entries] == [$nodeA dbsize] &&
            [status $nodeB mvcc_key_clock_entries] == [$nodeB dbsize]
        } else {
            fail "the tombstones were not removed: A=[status $nodeA mvcc_key_clock_entries]/[$nodeA dbsize] B=[status $nodeB mvcc_key_clock_entries]/[$nodeB dbsize]"
        }
        wait_for_condition 100 100 {
            [mm_digests_match $nodeA $nodeB $idA $idB]
        } else {
            fail "the digests are not the same after GC"
        }
    }

    test {MM digest: the digest after a full sync is the same as the incremental digest of the source} {
        $nodeC replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeC master_link_status] eq {up}
        } else {
            fail "nodeC did not connect to nodeA"
        }
        wait_for_condition 100 100 {
            [status $nodeC mm_digest] eq [status $nodeA mm_digest] &&
            [status $nodeC mm_applied_digest] eq [status $nodeA mm_applied_digest]
        } else {
            fail "C=[status $nodeC mm_digest]/[status $nodeC mm_applied_digest] A=[status $nodeA mm_digest]/[status $nodeA mm_applied_digest]"
        }
        $nodeC replicaof no one
    }

    test {MM digest: a difference at the same progress is a divergence after the confirm time} {
        set origin 3333333333333333333333333333333333333333
        set now [clock microseconds]
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward yes}
        set peerA [valkey_client -2]
        set peerB [valkey_client -1]
        foreach p [list $peerA $peerB] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        $peerA rreplay $origin 9 1 $now SET mm:div x
        $peerB rreplay $origin 9 1 [expr {$now + 1}] SET mm:div y
        $peerA close
        $peerB close
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward no}
        wait_for_condition 100 100 {
            [mm_digest_state $nodeA $idB] eq {diverged} && [mm_digest_state $nodeB $idA] eq {diverged}
        } else {
            fail "no divergence: A=[mm_digest_state $nodeA $idB] B=[mm_digest_state $nodeB $idA]"
        }
        assert_equal [status $nodeA mm_applied_digest] [status $nodeB mm_applied_digest]
        assert_equal 1 [status $nodeA mm_divergence_detected]
        assert_equal 1 [status $nodeB mm_divergence_detected]
        assert_equal 1 [status $nodeA mm_diverged_origins]
        verify_log_message -2 "*processed the same frames, but their digests are different*" 0
        after 2000
        assert_equal {x} [$nodeA get mm:div]
        assert_equal {y} [$nodeB get mm:div]
        assert_equal 0 [status $nodeA mm_divergence_repairs]
        assert_equal 0 [status $nodeB mm_divergence_repairs]
        assert_equal 1 [status $nodeA mm_divergence_detected]
    }

    test {MM digest: the repair with a full sync with merge makes the nodes converge} {
        set covers_before 0
        foreach n [list $nodeA $nodeB] {
            incr covers_before [expr {[status $n mm_merge_filter_rdbs] + [status $n mm_merge_filter_refused] + [status $n mm_merge_filtered]}]
        }
        foreach n [list $nodeA $nodeB] {$n config set mm-divergence-repair yes}
        wait_for_condition 200 100 {
            [$nodeA get mm:div] eq {y} && [$nodeB get mm:div] eq {y} && [mm_digests_match $nodeA $nodeB $idA $idB]
        } else {
            fail "the repair did not make the nodes converge: A=[$nodeA get mm:div] B=[$nodeB get mm:div]"
        }
        assert_equal 1 [expr {[status $nodeA mm_divergence_repairs] + [status $nodeB mm_divergence_repairs]}]
        set covers_after 0
        foreach n [list $nodeA $nodeB] {
            incr covers_after [expr {[status $n mm_merge_filter_rdbs] + [status $n mm_merge_filter_refused] + [status $n mm_merge_filtered]}]
        }
        assert_equal $covers_before $covers_after
        assert_equal 0 [status $nodeA mm_diverged_origins]
        assert_equal 0 [status $nodeB mm_diverged_origins]
        assert_equal 1 [status $nodeA mm_divergence_detected]
        assert_equal 19 [$nodeB hlen mm:h]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "the links did not come back"
        }
        $nodeA set mm:after v
        wait_for_condition 100 100 {
            [$nodeB get mm:after] eq {v} && [mm_digests_match $nodeA $nodeB $idA $idB]
        } else {
            fail "the mesh does not replicate after the repair"
        }
        foreach n [list $nodeA $nodeB] {$n config set mm-divergence-repair no}
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    test {MM digest: the processed replay ids and the key clock digest survive a restart} {
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        $peer rreplay 4444444444444444444444444444444444444444 9 7 [clock microseconds] SET mm:k v
        $peer close
        set applied [status r mm_applied_digest]
        set digest [status r mm_digest]
        assert {$applied ne {0000000000000000}}
        assert {$digest ne {0000000000000000}}
        r save
        restart_server 0 true false
        assert_equal $applied [status r mm_applied_digest]
        assert_equal $digest [status r mm_digest]
    }

    test {MM digest: REPLCONF mm-digest is valid only on a peer link} {
        assert_error {*valid only on a multi-master peer link*} {r replconf mm-digest 0:0:0}
    }
}

# The GC of the key clocks: its speed, and the convergence check while it has work (mvcc_gc_busy). Each node removes
# tombstones in its own order and at its own time, so the digests of two nodes that processed the same frames are
# different until the GC of both nodes ends. A test origin sends no heartbeat and stops the progress clock: then the
# age of a tombstone (mvcc-tombstone-max-age) is the cutoff.
proc mm_gc_tombstones {r prefix count} {
    set rd [valkey_deferring_client -1]
    for {set i 0} {$i < $count} {incr i} {
        $rd set $prefix:$i $i
        $rd del $prefix:$i
    }
    for {set i 0} {$i < 2 * $count} {incr i} { $rd read }
    $rd close
}

# count hashes with an element clock, and count list states of deleted lists.
proc mm_gc_elems_and_lists {r count} {
    set rd [valkey_deferring_client -1]
    for {set i 0} {$i < $count} {incr i} {
        $rd hset gce:$i f $i
        $rd rpush gcl:$i a
        $rd del gcl:$i
    }
    for {set i 0} {$i < 3 * $count} {incr i} { $rd read }
    $rd close
}

proc mm_origin_field {r id field} {
    foreach line [split [$r info multimaster] "\r\n"] {
        if {[regexp "^mm_origin_\[0-9\]+:id=$id,.*,$field=(\[^,\]+)" $line -> value]} {return $value}
    }
    return {}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    foreach n [list $nodeA $nodeB] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n config set mm-divergence-confirm-time 1
    }
    set idA [status $nodeA mm_origin_id]
    set idB [status $nodeB mm_origin_id]
    $nodeA replicaof add [srv 0 host] [srv 0 port]
    $nodeB replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
    } else {
        fail "the 2-node mesh did not connect"
    }

    test {MM GC: no divergence while the GC of one node removes tombstones and the GC of the other node is paused} {
        $nodeA debug mm-gc-pause 1
        $nodeB debug mm-gc-pause 1
        mm_gc_tombstones $nodeA gc2 10000
        wait_for_condition 100 100 {
            [mm_digests_match $nodeA $nodeB $idA $idB] && [s -1 mvcc_key_clock_entries] == 10000 && [s 0 mvcc_key_clock_entries] == 10000
        } else {
            fail "the nodes did not converge before the GC"
        }
        $nodeA debug mm-gc-pause 0
        wait_for_condition 50 100 {
            [s -1 mvcc_key_clock_entries] == 0
        } else {
            fail "the GC of A did not run"
        }
        after 3000
        assert_equal 10000 [s 0 mvcc_key_clock_entries]
        assert_equal 1 [s 0 mvcc_gc_busy]
        assert_equal 0 [s -1 mvcc_gc_busy]
        assert_equal 1 [mm_origin_field $nodeA $idB gc_busy]
        assert_equal 0 [mm_origin_field $nodeB $idA gc_busy]
        assert_equal differ [mm_digest_state $nodeA $idB]
        assert_equal 0 [s -1 mm_divergence_detected]
        assert_equal 0 [s 0 mm_divergence_detected]
        $nodeB debug mm-gc-pause 0
        wait_for_condition 50 100 {
            [s 0 mvcc_key_clock_entries] == 0 && [mm_digests_match $nodeA $nodeB $idA $idB] &&
            [s -1 mvcc_gc_busy] == 0 && [s 0 mvcc_gc_busy] == 0
        } else {
            fail "the nodes did not converge after the GC of B"
        }
        assert_equal 0 [s -1 mm_divergence_detected]
        assert_equal 0 [s 0 mm_divergence_detected]
    }

    # A key that a partial write makes again after a DEL: the GC of A removes the tombstone before the write, B gets
    # the write while it has the tombstone. The data is the same: the digests must be the same while B keeps the
    # tombstone (also the epoch digests, for more than the confirm time), and the GC of B must remove it.
    test {MM GC: a partial write that makes a deleted key again leaves the same key clocks on all nodes} {
        $nodeA debug mm-gc-pause 1
        $nodeB debug mm-gc-pause 1
        set before [s -1 mvcc_key_clock_entries]
        $nodeA set gcmade:k 5
        $nodeA del gcmade:k
        wait_for_condition 100 100 {
            [mm_digests_match $nodeA $nodeB $idA $idB] && [s -1 mvcc_key_clock_entries] == $before + 1 &&
            [s 0 mvcc_key_clock_entries] == $before + 1
        } else {
            fail "the tombstone did not get to B"
        }
        $nodeA debug mm-gc-pause 0
        wait_for_condition 50 100 {
            [s -1 mvcc_key_clock_entries] == $before
        } else {
            fail "the GC of A did not remove the tombstone"
        }
        $nodeA incrby gcmade:k 3
        wait_for_condition 100 100 {
            [$nodeB get gcmade:k] eq {3}
        } else {
            fail "the partial writes did not get to B"
        }
        assert_equal [expr {$before + 1}] [s 0 mvcc_key_clock_entries]
        wait_for_condition 50 100 {
            [mm_digests_match $nodeA $nodeB $idA $idB]
        } else {
            fail "the tombstone that the partial write passed is in the digest of B: [s -1 mm_digest] [s 0 mm_digest]"
        }
        after 3000
        assert_equal 0 [s -1 mm_divergence_detected]
        assert_equal 0 [s 0 mm_divergence_detected]
        $nodeB debug mm-gc-pause 0
        wait_for_condition 50 100 {
            [s 0 mvcc_key_clock_entries] == $before && [mm_digests_match $nodeA $nodeB $idA $idB] &&
            [s -1 mvcc_gc_busy] == 0 && [s 0 mvcc_gc_busy] == 0
        } else {
            fail "the key clocks are different: A [s -1 mvcc_key_clock_entries] B [s 0 mvcc_key_clock_entries], digests [s -1 mm_digest] [s 0 mm_digest]"
        }
        assert_equal 0 [s -1 mm_divergence_detected]
        assert_equal 0 [s 0 mm_divergence_detected]
    }

    test {MM GC: a full scan of large tables takes seconds, not minutes} {
        $nodeA debug mm-gc-pause 1
        $nodeB debug mm-gc-pause 1
        mm_gc_tombstones $nodeA gc1 50000
        mm_gc_elems_and_lists $nodeA 30000
        $nodeA set gc:live 1
        wait_for_condition 100 100 {
            [mm_digests_match $nodeA $nodeB $idA $idB] && [s -1 mvcc_key_clock_entries] == 110001 && [s 0 mvcc_key_clock_entries] == 110001
        } else {
            fail "the nodes did not converge before the GC"
        }
        assert_morethan [s -1 mvcc_key_elems_entries] 29999
        assert_morethan [s -1 mm_list_keys] 29999
        set scans [s -1 mvcc_gc_key_clock_scans]
        $nodeA debug mm-gc-pause 0
        $nodeB debug mm-gc-pause 0
        wait_for_condition 50 100 {
            [s -1 mvcc_key_clock_entries] == 30001 && [s 0 mvcc_key_clock_entries] == 30001 &&
            [s -1 mvcc_key_elems_entries] == 0 && [s 0 mvcc_key_elems_entries] == 0 &&
            [s -1 mm_list_keys] == 0 && [s 0 mm_list_keys] == 0
        } else {
            fail "the GC did not remove the old state in 5 seconds: clocks [s -1 mvcc_key_clock_entries] [s 0 mvcc_key_clock_entries], elems [s -1 mvcc_key_elems_entries] [s 0 mvcc_key_elems_entries], lists [s -1 mm_list_keys] [s 0 mm_list_keys]"
        }
        assert_morethan [s -1 mvcc_gc_key_clock_scans] $scans
        wait_for_condition 50 100 {
            [mm_digests_match $nodeA $nodeB $idA $idB] && [s -1 mvcc_gc_busy] == 0 && [s 0 mvcc_gc_busy] == 0
        } else {
            fail "the digests are different after the GC"
        }
        assert_equal 0 [s -1 mm_divergence_detected]
        assert_equal 0 [s 0 mm_divergence_detected]
    }

    # The check at the same progress does not confirm a divergence while a GC has work: it waits for the end of the GC.
    # The epoch check (mm_epoch.c) has no term for a key with a TTL or for a tombstone, so it does not wait for the GC
    # and confirms a divergence of a key without a TTL some seconds after the write, also during the GC. The key of
    # this divergence has a TTL: only the check at the same progress can find it, so the test sees its GC gate.
    test {MM GC: the epoch check finds a divergence of a key with a TTL while the GC is paused} {
        foreach n [list $nodeA $nodeB] {
            $n config set mvcc-tombstone-max-age 1
            $n debug mm-gc-pause 1
        }
        mm_gc_tombstones $nodeA gc3 10000
        wait_for_condition 100 100 {
            [mm_digests_match $nodeA $nodeB $idA $idB] && [s -1 mvcc_key_clock_entries] == 40001
        } else {
            fail "the nodes did not converge before the GC"
        }
        wait_for_condition 100 100 {
            [s -1 mvcc_gc_busy] == 1 && [s 0 mvcc_gc_busy] == 1
        } else {
            fail "the paused GC does not count the tombstones"
        }
        set origin 5555555555555555555555555555555555555555
        set now [clock microseconds]
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward yes}
        set peerA [valkey_client -1]
        set peerB [valkey_client 0]
        foreach p [list $peerA $peerB] {
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        set at [expr {[clock milliseconds] + 3600000}]
        $peerA rreplay $origin 9 1 $now SET mm:gcdiv x PXAT $at
        $peerB rreplay $origin 9 1 [expr {$now + 1}] SET mm:gcdiv y PXAT $at
        $peerA close
        $peerB close
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward no}
        # The key has a TTL: the epoch digest has it with its value and its absolute TTL. The epoch check has no term
        # for a tombstone, so it does not wait for the GC: it confirms the divergence while the GC is paused.
        wait_for_condition 100 100 {
            [mm_origin_field $nodeA $idB epoch] eq {diverged} && [mm_origin_field $nodeB $idA epoch] eq {diverged}
        } else {
            fail "the epoch check did not confirm the divergence: A=[mm_origin_field $nodeA $idB epoch] B=[mm_origin_field $nodeB $idA epoch]"
        }
        assert_equal 1 [s -1 mvcc_gc_busy]
        assert_equal 1 [s 0 mvcc_gc_busy]
        $nodeA debug mm-gc-pause 0
        $nodeB debug mm-gc-pause 0
        wait_for_condition 100 100 {
            [s -1 mvcc_gc_busy] == 0 && [s 0 mvcc_gc_busy] == 0 && [s -1 mvcc_key_clock_entries] == 30002
        } else {
            fail "the GC did not end: [s -1 mvcc_gc_busy] [s 0 mvcc_gc_busy] [s -1 mvcc_key_clock_entries]"
        }
        assert_equal diverged [mm_digest_state $nodeA $idB]
        assert_equal diverged [mm_digest_state $nodeB $idA]
        assert_equal 1 [s -1 mm_divergence_detected]
        assert_equal 1 [s 0 mm_divergence_detected]
    }

    test {MM GC: the flags of REPLCONF mm-digest} {
        set peer [valkey_client -1]
        assert_equal OK [$peer replconf uuid 6666666666666666666666666666666666666666]
        assert_equal OK [$peer replconf capa rreplay-peer]
        assert_equal OK [$peer replconf mm-digest 0:0:2]
        assert_equal 1 [mm_origin_field $nodeA 6666666666666666666666666666666666666666 gc_busy]
        assert_equal OK [$peer replconf mm-digest 0:0:0]
        assert_equal 0 [mm_origin_field $nodeA 6666666666666666666666666666666666666666 gc_busy]
        assert_error {*Invalid REPLCONF mm-digest value*} {$peer replconf mm-digest 0:0:4}
        assert_error {*Invalid REPLCONF mm-digest value*} {$peer replconf mm-digest 0:0:12}
        $peer close
    }
}
}

# Each node removes a tombstone when its own GC cutoff passes the clock of the tombstone, and the cutoffs of two nodes
# move at other times. A frame of a test origin that sends no heartbeat stops the progress clock of both nodes: the GC
# of A removes the tombstones at their age (mvcc-tombstone-max-age 1), and B (no age cutoff) keeps them. The two nodes
# processed the same frames and their GCs have no work, but the digests are different: the check at the same progress
# must wait until the GCs removed the same key clocks (REPLCONF mm-gc).
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    foreach n [list $nodeA $nodeB] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n config set mm-divergence-confirm-time 1
    }
    set idA [status $nodeA mm_origin_id]
    set idB [status $nodeB mm_origin_id]
    $nodeA replicaof add [srv 0 host] [srv 0 port]
    $nodeB replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
        [mm_digests_match $nodeA $nodeB $idA $idB]
    } else {
        fail "the 2-node mesh did not connect"
    }

    test {MM GC: no divergence at the same progress while one node keeps tombstones that the GC of the other removed} {
        $nodeA config set mvcc-tombstone-max-age 1
        $nodeB config set mvcc-tombstone-max-age 0
        set origin 7777777777777777777777777777777777777777
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward yes}
        set now [clock microseconds]
        foreach i {-1 0} {
            set peer [valkey_client $i]
            assert_equal OK [$peer replconf capa rreplay-peer]
            $peer rreplay $origin 9 1 $now SET mm:gcskew:o 1
            $peer close
        }
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward no}
        set before [s 0 mvcc_key_clock_entries]
        for {set i 0} {$i < 100} {incr i} {
            $nodeA set mm:gcskew:$i $i
            $nodeA del mm:gcskew:$i
        }
        wait_for_condition 100 100 {
            [s 0 mvcc_key_clock_entries] == $before + 100 && [status $nodeA mm_applied_digest] eq [status $nodeB mm_applied_digest]
        } else {
            fail "the tombstones did not get to B"
        }
        wait_for_condition 50 100 {
            [s -1 mvcc_key_clock_entries] <= $before
        } else {
            fail "the GC of A did not remove the tombstones"
        }
        after 4000
        assert_equal [expr {$before + 100}] [s 0 mvcc_key_clock_entries]
        assert_equal [status $nodeA mm_applied_digest] [status $nodeB mm_applied_digest]
        assert {[status $nodeA mm_digest] ne [status $nodeB mm_digest]}
        assert_equal 0 [s -1 mvcc_gc_busy]
        assert_equal 0 [s 0 mvcc_gc_busy]
        assert_equal 0 [mm_origin_field $nodeA $idB gc_settled]
        assert_equal 0 [mm_origin_field $nodeB $idA gc_settled]
        assert_equal 0 [s -1 mm_divergence_detected]
        assert_equal 0 [s 0 mm_divergence_detected]
        $nodeB config set mvcc-tombstone-max-age 1
        wait_for_condition 50 100 {
            [s 0 mvcc_key_clock_entries] == [s -1 mvcc_key_clock_entries] && [mm_digests_match $nodeA $nodeB $idA $idB] &&
            [mm_origin_field $nodeA $idB gc_settled] == 1 && [mm_origin_field $nodeB $idA gc_settled] == 1
        } else {
            fail "the GC of B did not remove the tombstones: [s 0 mvcc_key_clock_entries] [s -1 mvcc_key_clock_entries]"
        }
        assert_equal 0 [s -1 mm_divergence_detected]
        assert_equal 0 [s 0 mm_divergence_detected]
    }

    test {MM GC: REPLCONF mm-gc} {
        set peer [valkey_client -1]
        assert_error {*valid only on a multi-master peer link*} {$peer replconf mm-gc 1:0}
        assert_equal OK [$peer replconf uuid 8888888888888888888888888888888888888888]
        assert_equal OK [$peer replconf capa rreplay-peer]
        assert_equal OK [$peer replconf mm-gc 5:0]
        assert_error {*Invalid REPLCONF mm-gc value*} {$peer replconf mm-gc 5}
        assert_error {*Invalid REPLCONF mm-gc value*} {$peer replconf mm-gc 5:x}
        assert_error {*Invalid REPLCONF mm-gc value*} {$peer replconf mm-gc -5:0}
        $peer close
    }
}
}

# A tree: node A forwards its frames to its upstream B and gets the frames of B only in the stream of B. Only B compares
# the digests (A sends REPLCONF mm-digest to B), so A learns of a divergence from the reply of B.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    foreach n [list $nodeA $nodeB] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n config set mvcc-tombstone-max-age 0
        $n config set mm-divergence-confirm-time 1
        $n select 9
    }
    $nodeA replicaof add [srv 0 host] [srv 0 port]
    wait_for_condition 100 100 {[status $nodeA master_link_status] eq {up}} else {fail "no link"}
    set idA [status $nodeA mm_origin_id]

    test {MM digest: a node that does not compare digests itself gets the divergence from its upstream} {
        set origin 7777777777777777777777777777777777777777
        set now [clock microseconds]
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward yes}
        set peerA [valkey_client -1]
        set peerB [valkey_client 0]
        foreach p [list $peerA $peerB] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        $peerA rreplay $origin 9 1 $now SET mm:tree x
        $peerB rreplay $origin 9 1 [expr {$now + 1}] SET mm:tree y
        wait_for_condition 100 100 {[mm_digest_state $nodeB $idA] eq {diverged}} else {
            fail "B found no divergence: [mm_digest_state $nodeB $idA]"
        }
        wait_for_condition 50 100 {[status $nodeA mm_status] eq {diverged}} else {
            fail "A does not show the divergence: [status $nodeA mm_status]"
        }
        assert_equal 1 [status $nodeA mm_diverged_origins]
        assert_equal 1 [status $nodeA mm_divergence_detected]
        verify_log_message -1 "*upstream * processed the same frames as this node, but their digests are different*" 0
        $peerA rreplay $origin 9 2 [expr {$now + 2}] SET mm:tree z
        $peerB rreplay $origin 9 2 [expr {$now + 2}] SET mm:tree z
        $peerA close
        $peerB close
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward no}
        wait_for_condition 100 100 {[status $nodeA mm_diverged_origins] == 0 && [status $nodeA mm_status] eq {ok}} else {
            fail "A still shows the divergence: [status $nodeA mm_status]"
        }
        assert_equal 1 [status $nodeA mm_divergence_detected]
    }

    test {MM digest: a node that compares the digests itself does not take the divergence of its upstream} {
        $nodeA config set mm-divergence-confirm-time 1000
        $nodeB replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $nodeB master_link_status] eq {up}} else {fail "no link"}
        set idB [status $nodeB mm_origin_id]
        wait_for_condition 100 100 {[mm_digest_state $nodeA $idB] eq {match}} else {
            fail "A does not compare the digests: [mm_digest_state $nodeA $idB]"
        }
        set origin 7777777777777777777777777777777777777777
        set now [clock microseconds]
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward yes}
        set peerA [valkey_client -1]
        set peerB [valkey_client 0]
        foreach p [list $peerA $peerB] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        $peerA rreplay $origin 9 3 $now SET mm:tree2 x
        $peerB rreplay $origin 9 3 [expr {$now + 1}] SET mm:tree2 y
        $peerA close
        $peerB close
        wait_for_condition 100 100 {[mm_digest_state $nodeB $idA] eq {diverged}} else {
            fail "B found no divergence: [mm_digest_state $nodeB $idA]"
        }
        after 2000
        assert_equal differ [mm_digest_state $nodeA $idB]
        assert_equal 0 [status $nodeA mm_diverged_origins]
        assert_equal 1 [status $nodeA mm_divergence_detected]
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward no}
    }
}
}

# A plain replica R of a multi-master node N and a replica R2 of R: the replicas keep the content terms of their
# primary, so mm_digest is the same on N, its peer P, R and R2. A replica of a primary without the multi-master rules
# shows no mm_digest.
proc mm_plain_digests_equal {nodes} {
    set d [status [lindex $nodes 0] mm_digest]
    set h [dataset_digest [lindex $nodes 0]]
    if {$d eq {}} {return 0}
    foreach n [lrange $nodes 1 end] {
        if {[status $n mm_digest] ne $d || [dataset_digest $n] ne $h} {return 0}
    }
    return 1
}

proc mm_plain_digests {nodes} {
    set out {}
    foreach n $nodes {lappend out "[status $n mm_digest]/[dataset_digest $n]"}
    return $out
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    set N [srv -3 client]
    set P [srv -2 client]
    set R [srv -1 client]
    set R2 [srv 0 client]
    $N replicaof add [srv -2 host] [srv -2 port]
    $P replicaof add [srv -3 host] [srv -3 port]
    $R replicaof [srv -3 host] [srv -3 port]
    $R2 replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $N master_link_status] eq {up} && [status $P master_link_status] eq {up} &&
        [status $R master_link_status] eq {up} && [status $R2 master_link_status] eq {up}
    } else {
        fail "the links are not up"
    }

    test {MM digest: a plain replica and its replica have the mm_digest of their multi-master primary} {
        foreach n [list $N $P] {
            $n config set mvcc-tombstone-max-age 0
            $n debug mm-gc-pause 1
        }
        for {set i 0} {$i < 10} {incr i} {
            $N set mm:pd:s$i v$i
            $P hset mm:pd:h$i f1 a f2 b
            $N sadd mm:pd:z$i m1 m2 m3
            $P zadd mm:pd:o$i 1 a 2 b
            $N xadd mm:pd:x$i 1-1 f v
            $N rpush mm:pd:l$i a b
        }
        wait_for_condition 100 100 {[mm_plain_digests_equal [list $N $P $R $R2]]} else {
            fail "full writes: [mm_plain_digests [list $N $P $R $R2]]"
        }
        for {set i 0} {$i < 10} {incr i} {
            $N hset mm:pd:h$i f3 c
            $P hdel mm:pd:h$i f1
            $P srem mm:pd:z$i m1
            $N zadd mm:pd:o$i 3 c
            $P zincrby mm:pd:o$i 5 a
            $P append mm:pd:s$i x
            $N setrange mm:pd:s$i 0 w
            $P xadd mm:pd:x$i 2-1 g w
            $P rpush mm:pd:l$i c
            $N incr mm:pd:c$i
        }
        $N set mm:pd:t1 v ex 1000
        $P hset mm:pd:t2 f v
        $N expire mm:pd:t2 1000
        $P persist mm:pd:s0
        $N expire mm:pd:h0 1000
        $P persist mm:pd:h0
        $N del mm:pd:s1 mm:pd:z1
        $P unlink mm:pd:h2
        $N set mm:pd:e v px 100
        after 300
        wait_for_condition 100 100 {[mm_plain_digests_equal [list $N $P $R $R2]]} else {
            fail "partial writes: [mm_plain_digests [list $N $P $R $R2]]"
        }
        assert_morethan [status $R mvcc_key_elems_entries] 0
        foreach n [list $N $P] {$n debug mm-gc-pause 0}
        wait_for_condition 100 100 {
            [status $N mvcc_key_elems_entries] == 0 && [status $N mvcc_gc_busy] == 0 &&
            [status $R2 mvcc_key_elems_entries] == 0
        } else {
            fail "the GC did not end"
        }
        wait_for_condition 100 100 {[mm_plain_digests_equal [list $N $P $R $R2]]} else {
            fail "after the GC: [mm_plain_digests [list $N $P $R $R2]]"
        }
        assert_equal OK [$R debug mm-digest-check]
        assert_equal OK [$R2 debug mm-digest-check]
        foreach n [list $N $P] {$n config set mvcc-tombstone-max-age 86400}
    }

    test {MM digest: a replica of a primary without the multi-master rules shows no mm_digest, a full sync from the multi-master primary gives the mm_digest again} {
        $R replicaof no one
        wait_for_condition 100 100 {[status $R2 mm_rules] == 0 && [status $R2 master_link_status] eq {up}} else {
            fail "R2 did not get the rules of R"
        }
        assert_equal {} [status $R2 mm_digest]
        set full [status $N sync_full]
        $R replicaof [srv -3 host] [srv -3 port]
        wait_for_condition 100 100 {
            [status $R master_link_status] eq {up} && [status $R2 master_link_status] eq {up} && [status $R2 mm_rules] == 1
        } else {
            fail "the replicas did not connect again"
        }
        assert_morethan [status $N sync_full] $full
        $P hset mm:pd:h5 f4 d
        wait_for_condition 100 100 {[mm_plain_digests_equal [list $N $P $R $R2]]} else {
            fail "after the full sync: [mm_plain_digests [list $N $P $R $R2]]"
        }
    }

    test {MM digest: a plain replica has the mm_digest of its primary after a restart from its RDB and from its AOF} {
        foreach mode {rdb aof} {
            if {$mode eq {rdb}} {
                $R save
            } else {
                $R config set appendonly yes
                waitForBgrewriteaof $R
            }
            $R config rewrite
            exec kill -9 [srv -1 pid]
            restart_server -1 true false
            set R [srv -1 client]
            wait_for_condition 100 100 {[status $R master_link_status] eq {up} && [status $R2 master_link_status] eq {up}} else {
                fail "$mode: the replicas did not connect again"
            }
            $N sadd mm:pd:z5 m9
            $P zadd mm:pd:o5 9 z
            wait_for_condition 100 100 {[mm_plain_digests_equal [list $N $P $R $R2]]} else {
                fail "$mode restart: [mm_plain_digests [list $N $P $R $R2]]"
            }
            assert_equal OK [$R debug mm-digest-check]
        }
    }
}
}
}
}

# Elements of a hash and a sorted set that differ on two nodes with the same clocks: the frames of one write of an
# origin (the same replay id and clock) gave each node other elements, and then the GC removed the element clocks of
# both keys (mvcc-tombstone-max-age 1, the write is older). Each node then has the reset clock of the same key clock,
# so the clocks are no help. The merges of the repair must still give both nodes the same elements.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    foreach n [list $nodeA $nodeB] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n config set mvcc-tombstone-max-age 1
        $n config set mm-divergence-confirm-time 1
        $n select 9
    }
    set idA [status $nodeA mm_origin_id]
    set idB [status $nodeB mm_origin_id]
    $nodeA replicaof add [srv 0 host] [srv 0 port]
    $nodeB replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
    } else {
        fail "the 2-node mesh did not connect"
    }

    test {MM digest: the repair makes the nodes converge when the GC removed the element clocks of elements that differ} {
        set origin 5555555555555555555555555555555555555555
        set ts [expr {[clock microseconds] - 5000000}]
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward yes}
        set peerA [valkey_client -1]
        set peerB [valkey_client 0]
        foreach p [list $peerA $peerB] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        $peerA rreplay $origin 9 1 $ts HSET mm:gc:h f a g b
        $peerB rreplay $origin 9 1 $ts HSET mm:gc:h f a
        $peerA rreplay $origin 9 2 [expr {$ts + 1}] ZADD mm:gc:z 1 m 5 n
        $peerB rreplay $origin 9 2 [expr {$ts + 1}] ZADD mm:gc:z 2 m 5 n
        $peerA close
        $peerB close
        foreach n [list $nodeA $nodeB] {$n config set multi-master-no-forward no}
        wait_for_condition 100 100 {
            [status $nodeA mvcc_key_elems_entries] == 0 && [status $nodeB mvcc_key_elems_entries] == 0
        } else {
            fail "the GC did not remove the element clocks: A=[status $nodeA mvcc_key_elems_entries] B=[status $nodeB mvcc_key_elems_entries]"
        }
        assert_equal {f a} [lsort -stride 2 [$nodeB hgetall mm:gc:h]]
        assert_equal {m 1 n 5} [$nodeA zrange mm:gc:z 0 -1 withscores]
        foreach n [list $nodeA $nodeB] {$n config set mm-divergence-repair yes}
        wait_for_condition 300 100 {
            [lsort -stride 2 [$nodeA hgetall mm:gc:h]] eq {f a g b} && [lsort -stride 2 [$nodeB hgetall mm:gc:h]] eq {f a g b} &&
            [$nodeA zrange mm:gc:z 0 -1 withscores] eq {m 2 n 5} && [$nodeB zrange mm:gc:z 0 -1 withscores] eq {m 2 n 5} &&
            [mm_digests_match $nodeA $nodeB $idA $idB]
        } else {
            fail "the repair did not make the nodes converge: A=[$nodeA hgetall mm:gc:h] [$nodeA zrange mm:gc:z 0 -1 withscores] B=[$nodeB hgetall mm:gc:h] [$nodeB zrange mm:gc:z 0 -1 withscores]"
        }
        assert_morethan [expr {[status $nodeA mm_divergence_repairs] + [status $nodeB mm_divergence_repairs]}] 0
        assert_equal OK [$nodeA debug mm-digest-check]
        assert_equal OK [$nodeB debug mm-digest-check]
        foreach n [list $nodeA $nodeB] {$n config set mm-divergence-repair no}
    }
}
}

# A divergence repair is a sync in each direction. The node with the lower origin ID (L) asks, and the newer value of
# the key is on L, so the sync of the other node (H) from L makes the two nodes equal. The sync of L from H then
# changes nothing: it must not run when the digests are equal before it starts.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set n1 [srv -1 client]
    set n2 [srv 0 client]
    foreach n [list $n1 $n2] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n config set mm-divergence-confirm-time 1
        $n config set mm-divergence-repair yes
    }
    $n1 replicaof add [srv 0 host] [srv 0 port]
    $n2 replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $n1 master_link_status] eq {up} && [status $n2 master_link_status] eq {up}
    } else {
        fail "the 2-node mesh did not connect"
    }
    set id1 [status $n1 mm_origin_id]
    set id2 [status $n2 mm_origin_id]
    if {[string compare $id1 $id2] < 0} {
        set L $n1; set H $n2; set idL $id1; set idH $id2; set lidx -1; set hidx 0
    } else {
        set L $n2; set H $n1; set idL $id2; set idH $id1; set lidx 0; set hidx -1
    }

    test {MM repair: a queued repair sync does not start when the digests are equal again} {
        after 2000
        set origin 6666666666666666666666666666666666666666
        set ts [clock microseconds]
        assert_equal OK [$L debug mm-repair-pause 1]
        foreach n [list $L $H] {$n config set multi-master-no-forward yes}
        set peerL [valkey_client $lidx]
        set peerH [valkey_client $hidx]
        foreach p [list $peerL $peerH] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        $peerH rreplay $origin 9 1 $ts SET mm:eq x
        $peerL rreplay $origin 9 1 [expr {$ts + 1}] SET mm:eq y
        $peerL close
        $peerH close
        foreach n [list $L $H] {$n config set multi-master-no-forward no}
        wait_for_condition 100 100 {
            [status $L mm_divergence_repairs] == 1 && [status $L mm_repair_queue] == 1
        } else {
            fail "L did not ask for the repair: repairs=[status $L mm_divergence_repairs] queue=[status $L mm_repair_queue]"
        }
        wait_for_condition 300 100 {
            [$H get mm:eq] eq {y} && [mm_digests_match $L $H $idL $idH] &&
            [status $L master_link_status] eq {up} && [status $H master_link_status] eq {up} &&
            [status $H mm_repair_queue] == 0
        } else {
            fail "the sync of H from L did not make the nodes equal: H=[$H get mm:eq]"
        }
        assert_equal 0 [status $H mm_divergence_repairs]
        assert_equal 1 [status $L mm_repair_queue]
        set syncs_h [status $H sync_full]
        set switches [count_log_message $lidx "for a full sync with merge (repair of a divergence)"]
        assert_equal OK [$L debug mm-repair-pause 0]
        wait_for_condition 100 100 {
            [status $L mm_repair_queue] == 0
        } else {
            fail "the queued repair sync of L stays"
        }
        after 1000
        assert_equal $syncs_h [status $H sync_full]
        assert_equal $switches [count_log_message $lidx "for a full sync with merge (repair of a divergence)"]
        assert_equal 1 [status $L mm_repair_dropped_equal]
        verify_log_message $lidx "*Repair sync from * removed: origin $idH and this node have the same digest again*" 0
        assert_equal {y} [$L get mm:eq]
        assert {[mm_digests_match $L $H $idL $idH]}
    }

    test {MM repair: the two syncs of a divergence repair run one after the other, one in each direction} {
        set origin 7777777777777777777777777777777777777777
        for {set i 0} {$i < 12} {incr i} {$L set mm:fill:$i [string repeat v 20000]}
        wait_for_condition 100 100 {
            [$H dbsize] == [$L dbsize] && [mm_digests_match $L $H $idL $idH]
        } else {
            fail "the fill keys did not replicate"
        }
        foreach n [list $L $H] {$n config set rdbcompression no}
        $H config set rdb-key-save-delay 300000
        set syncs_l [status $L sync_full]
        set syncs_h [status $H sync_full]
        set repairs_l [status $L mm_divergence_repairs]
        set lines_l [count_log_lines $lidx]
        set lines_h [count_log_lines $hidx]
        set ts [clock microseconds]
        foreach n [list $L $H] {$n config set multi-master-no-forward yes}
        set peerL [valkey_client $lidx]
        set peerH [valkey_client $hidx]
        foreach p [list $peerL $peerH] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        $peerH rreplay $origin 9 1 $ts SET mm:k1 old
        $peerL rreplay $origin 9 1 [expr {$ts + 1}] SET mm:k1 new
        $peerL rreplay $origin 9 2 [expr {$ts + 2}] SET mm:k2 old
        $peerH rreplay $origin 9 2 [expr {$ts + 3}] SET mm:k2 new
        $peerL close
        $peerH close
        foreach n [list $L $H] {$n config set multi-master-no-forward no}
        wait_for_condition 100 100 {
            [status $L mm_divergence_repairs] == $repairs_l + 1
        } else {
            fail "L did not ask for the repair"
        }
        wait_for_condition 400 100 {
            [$L get mm:k1] eq {new} && [$L get mm:k2] eq {new} && [$H get mm:k1] eq {new} && [$H get mm:k2] eq {new} &&
            [mm_digests_match $L $H $idL $idH] && [status $L mm_repair_queue] == 0 && [status $H mm_repair_queue] == 0 &&
            [status $L master_link_status] eq {up} && [status $H master_link_status] eq {up}
        } else {
            fail "the repair did not make the nodes converge: L=[$L mget mm:k1 mm:k2] H=[$H mget mm:k1 mm:k2]"
        }
        after 2000
        $H config set rdb-key-save-delay 0
        foreach n [list $L $H] {$n config set rdbcompression yes}
        assert_equal [expr {$syncs_l + 1}] [status $L sync_full]
        assert_equal [expr {$syncs_h + 1}] [status $H sync_full]
        assert_equal [expr {$repairs_l + 1}] [status $L mm_divergence_repairs]
        assert_equal 0 [status $H mm_divergence_repairs]
        foreach {idx lines} [list $lidx $lines_l $hidx $lines_h] {
            set log [exec tail -n +[expr {$lines + 1}] < [srv $idx stdout]]
            foreach bad {{I/O error trying to sync} {Error reading sync payload} {SYNC failed} {Repair again}} {
                if {[string first $bad $log] >= 0} {fail "server $idx log has '$bad' after the divergence"}
            }
        }
        assert {[mm_digests_match $L $H $idL $idH]}
    }
}
}

# L asks H, its primary, for a repair while a full sync from H runs that L started before the ask, with its data
# covers (multi-master-no-forward on H makes it a full sync, not a primary switch). The divergence is outside the
# frames (a write of H that its stream does not carry), so the data cover of H on L includes it, and the RDB of that
# sync leaves out the key. The ask to H is lost, so only L syncs. The repair must wait for the end of that sync and then
# merge from H; it must not take that sync as its repair sync.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set n1 [srv -1 client]
    set n2 [srv 0 client]
    foreach n [list $n1 $n2] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n config set mm-divergence-confirm-time 4
        $n config set mm-divergence-repair yes
    }
    $n1 replicaof add [srv 0 host] [srv 0 port]
    $n2 replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $n1 master_link_status] eq {up} && [status $n2 master_link_status] eq {up}
    } else {
        fail "the 2-node mesh did not connect"
    }
    set id1 [status $n1 mm_origin_id]
    set id2 [status $n2 mm_origin_id]
    if {[string compare $id1 $id2] < 0} {
        set L $n1; set H $n2; set idL $id1; set idH $id2; set lidx -1; set hidx 0
    } else {
        set L $n2; set H $n1; set idL $id2; set idH $id1; set lidx 0; set hidx -1
    }

    test {MM repair: a repair does not use a running full sync from the primary that started before the ask} {
        foreach n [list $L $H] {$n debug populate 40 mm:pop 10}
        $H set mm:old old
        wait_for_condition 100 100 {
            [$L get mm:old] eq {old} && [$H dbsize] == [$L dbsize] && [mm_digests_match $L $H $idL $idH]
        } else {
            fail "the nodes are not equal before the divergence"
        }
        $H config set rdb-key-save-delay 500000
        assert_equal OK [$L debug mm-repair-reply-drop 1]
        set repairs_l [status $L mm_divergence_repairs]
        set lines_l [count_log_lines $lidx]
        $H eval {server.set_repl(server.REPL_NONE); return server.call('set', KEYS[1], 'new')} 1 mm:old
        after 1500
        $H config set multi-master-no-forward yes
        $H debug change-repl-id
        $L client kill type master
        wait_for_log_messages $lidx {"*Full resync from primary*"} $lines_l 100 50
        $H config set multi-master-no-forward no
        assert_equal $repairs_l [status $L mm_divergence_repairs]
        wait_for_condition 200 100 {
            [status $L mm_divergence_repairs] == $repairs_l + 1
        } else {
            fail "L did not ask for the repair"
        }
        wait_for_condition 200 100 {
            [count_log_message $lidx "uses the full sync with merge from it that runs now"] +
            [count_log_message $lidx "waits for the end of the full sync from it that runs now"] > 0
        } else {
            fail "the repair of L did not see the running full sync from H"
        }
        assert_equal 1 [status $L master_sync_in_progress]
        $H config set rdb-key-save-delay 0
        wait_for_condition 600 100 {
            [$L get mm:old] eq {new} && [$H get mm:old] eq {new} && [mm_digests_match $L $H $idL $idH] &&
            [status $L mm_repair_queue] == 0 && [status $H mm_repair_queue] == 0 &&
            [status $L master_link_status] eq {up} && [status $H master_link_status] eq {up}
        } else {
            fail "the repair did not make the nodes converge: L=[$L get mm:old] H=[$H get mm:old]"
        }
        assert_equal OK [$L debug mm-repair-reply-drop 0]
        set log [exec tail -n +[expr {$lines_l + 1}] < [srv $lidx stdout]]
        foreach bad {{uses the full sync with merge from it that runs now} {Repair again}} {
            if {[string first $bad $log] >= 0} {fail "L log has '$bad' after the divergence"}
        }
        assert_equal [expr {$repairs_l + 1}] [status $L mm_divergence_repairs]
        verify_log_message $lidx "*waits for the end of the full sync from it that runs now: that sync started before the ask*" $lines_l
        verify_log_message $lidx "*A merge session from peer * for the repair of a divergence starts*" $lines_l
    }
}
}

# A divergence repair of node A with an upstream Q that is not the primary P of A. The sync of A from Q is cut in the
# middle of its transfer. A must keep its primary and the stream of P: no full sync from P, and the repair is done
# again from Q.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv 0 client]
    set nodes [list $A [srv -1 client] [srv -2 client]]
    foreach n $nodes {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n config set mm-divergence-confirm-time 1
        $n config set mm-divergence-repair yes
    }
    $A replicaof add [srv -1 host] [srv -1 port]
    $A replicaof add [srv -2 host] [srv -2 port]
    [srv -1 client] replicaof add [srv 0 host] [srv 0 port]
    [srv -2 client] replicaof add [srv 0 host] [srv 0 port]
    wait_for_condition 100 100 {
        [status $A master_link_status] eq {up} && [status [srv -1 client] master_link_status] eq {up} &&
        [status [srv -2 client] master_link_status] eq {up}
    } else {
        fail "the 3-node mesh did not connect"
    }
    if {[status $A master_port] == [srv -1 port]} {
        set pidx -1; set qidx -2
    } else {
        set pidx -2; set qidx -1
    }
    set P [srv $pidx client]
    set Q [srv $qidx client]
    set idA [status $A mm_origin_id]
    set idQ [status $Q mm_origin_id]

    test {MM repair: a repair sync from a peer that is not the primary, cut in its transfer, keeps the primary and its stream} {
        for {set i 0} {$i < 12} {incr i} {$A set mm:fill:$i [string repeat v 20000]}
        wait_for_condition 100 100 {
            [$P dbsize] == [$A dbsize] && [$Q dbsize] == [$A dbsize] && [mm_digests_match $A $Q $idA $idQ]
        } else {
            fail "the fill keys did not replicate"
        }
        foreach n $nodes {$n config set rdbcompression no}
        $Q config set rdb-key-save-delay 300000
        set syncs_p [status $P sync_full]
        set lines_a [count_log_lines 0]
        set origin 9999999999999999999999999999999999999999
        set ts [clock microseconds]
        foreach n $nodes {$n config set multi-master-no-forward yes}
        foreach {idx frames} [list 0 {1 1 k1 new 2 2 k2 old} $pidx {1 1 k1 new 2 2 k2 old} $qidx {1 0 k1 old 2 3 k2 new}] {
            set peer [valkey_client $idx]
            $peer select 9
            assert_equal OK [$peer replconf capa rreplay-peer]
            foreach {rid dt key value} $frames {
                $peer rreplay $origin 9 $rid [expr {$ts + $dt}] SET mm:$key $value
            }
            $peer close
        }
        foreach n $nodes {$n config set multi-master-no-forward no}
        wait_for_condition 300 100 {
            [status $Q rdb_bgsave_in_progress] == 1 && [status $A mm_divergence_repairs] + [status $Q mm_divergence_repairs] > 0
        } else {
            fail "the repair sync of A from Q did not start: [status $A mm_divergence_repairs] [status $Q mm_divergence_repairs]"
        }
        after 1000
        assert_equal 1 [status $Q rdb_bgsave_in_progress]
        $Q client kill type replica
        $Q config set rdb-key-save-delay 0
        wait_for_condition 400 100 {
            [$A get mm:k1] eq {new} && [$A get mm:k2] eq {new} && [$Q get mm:k1] eq {new} && [$Q get mm:k2] eq {new} &&
            [$P get mm:k2] eq {new} && [mm_digests_match $A $Q $idA $idQ] &&
            [status $A mm_repair_queue] == 0 && [status $Q mm_repair_queue] == 0 &&
            [status $A master_link_status] eq {up} && [status $P master_link_status] eq {up} && [status $Q master_link_status] eq {up}
        } else {
            fail "the repair did not make the nodes converge: A=[$A mget mm:k1 mm:k2] Q=[$Q mget mm:k1 mm:k2]"
        }
        foreach n $nodes {$n config set rdbcompression yes}
        assert_equal [srv $pidx port] [status $A master_port]
        assert_equal $syncs_p [status $P sync_full]
        set log [exec tail -n +[expr {$lines_a + 1}] < [srv 0 stdout]]
        if {[string first {Partial resynchronization not possible} $log] >= 0} {fail "A did a full sync after the divergence"}
        verify_log_message 0 "*MM merge from peer * failed (transfer)*" $lines_a
    }
}
}
}
