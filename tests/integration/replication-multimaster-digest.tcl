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
        foreach n [list $nodeA $nodeB] {$n config set mm-divergence-repair yes}
        wait_for_condition 200 100 {
            [$nodeA get mm:div] eq {y} && [$nodeB get mm:div] eq {y} && [mm_digests_match $nodeA $nodeB $idA $idB]
        } else {
            fail "the repair did not make the nodes converge: A=[$nodeA get mm:div] B=[$nodeB get mm:div]"
        }
        assert_equal 1 [expr {[status $nodeA mm_divergence_repairs] + [status $nodeB mm_divergence_repairs]}]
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
    test {MM GC: a divergence is found when the GC ends} {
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
        after 3000
        assert_equal 0 [s -1 mm_divergence_detected]
        assert_equal 0 [s 0 mm_divergence_detected]
        $nodeA debug mm-gc-pause 0
        $nodeB debug mm-gc-pause 0
        wait_for_condition 100 100 {
            [mm_digest_state $nodeA $idB] eq {diverged} && [mm_digest_state $nodeB $idA] eq {diverged}
        } else {
            fail "no divergence after the GC: A=[mm_digest_state $nodeA $idB] B=[mm_digest_state $nodeB $idA]"
        }
        assert_equal 30002 [s -1 mvcc_key_clock_entries]
        assert_equal 0 [s -1 mvcc_gc_busy]
        assert_equal match [mm_origin_field $nodeA $idB epoch]
        assert_equal match [mm_origin_field $nodeB $idA epoch]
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
