# Epoch check of the convergence (REPLCONF mm-epoch): the nodes compare the MM digest of the data at a common cut of
# the frames (each second of the MVCC clock), so they find a divergence also while all nodes write. A node that loads,
# merges or repairs is busy: the check does not confirm a divergence then (also the check at the same progress).

# Writes of all nodes to shared keys. A hash, a set, a counter and a list key keep their old key clock after an element
# write, so a write after the boundary of an epoch changes a key of the cut. Some keys get a short TTL.
proc mm_epoch_writes {nodes n} {
    set count [llength $nodes]
    for {set i 0} {$i < $n} {incr i} {
        set r [lindex $nodes [expr {int(rand() * $count)}]]
        set k [expr {int(rand() * 2000)}]
        switch [expr {int(rand() * 10)}] {
            0 {$r set ep:s:$k $i}
            1 {$r hset ep:h:[expr {$k % 60}] f[expr {$k % 13}] $i}
            2 {$r sadd ep:set:[expr {$k % 40}] m[expr {$k % 17}]}
            3 {$r srem ep:set:[expr {$k % 40}] m[expr {$k % 17}]}
            4 {$r incr ep:c:[expr {$k % 30}]}
            5 {$r rpush ep:l:[expr {$k % 20}] $i}
            6 {$r del ep:s:$k}
            7 {$r set ep:t:$k $i px [expr {200 + int(rand() * 1500)}]}
            8 {$r zadd ep:z:[expr {$k % 20}] $i m[expr {$k % 11}]}
            9 {$r persist ep:t:$k}
        }
    }
    return 1
}

# Writes of all nodes for the given seconds.
proc mm_epoch_load {nodes seconds} {
    set end [expr {[clock milliseconds] + $seconds * 1000}]
    while {[clock milliseconds] < $end} {
        mm_epoch_writes $nodes 20
        after 10
    }
}

# Writes of all nodes for the given seconds, with a flush of db 9 at the start and then about each second (at a random
# time of the second), on each node in turn. With all, each fourth flush is a FLUSHALL. Writes to db 11 keep keys that
# only a FLUSHALL removes.
proc mm_epoch_flush_load {nodes seconds all} {
    global mm_epoch_flush_round
    if {![info exists mm_epoch_flush_round]} { set mm_epoch_flush_round 0 }
    set end [expr {[clock milliseconds] + $seconds * 1000}]
    set next [clock milliseconds]
    while {[clock milliseconds] < $end} {
        if {[clock milliseconds] >= $next} {
            set i $mm_epoch_flush_round
            set r [lindex $nodes [expr {$i % [llength $nodes]}]]
            if {$all && $i % 4 == 3} { $r flushall } else { $r flushdb }
            incr mm_epoch_flush_round
            set next [expr {$next + 700 + int(rand() * 600)}]
        }
        mm_epoch_writes $nodes 20
        set r [lindex $nodes [expr {int(rand() * [llength $nodes])}]]
        set k [expr {int(rand() * 200)}]
        $r select 11
        $r set ep:keep:$k $k
        $r hset ep:keep:h:[expr {$k % 10}] f[expr {$k % 7}] $k
        $r select 9
        after 10
    }
}

proc mm_epoch_all_status {nodes status} {
    foreach r $nodes {
        if {[status $r mm_status] ne $status} { return 0 }
    }
    return 1
}

# Wait until the wall clock is between lo and hi milliseconds of a second.
proc mm_epoch_wait_ms {lo hi} {
    while {1} {
        set ms [expr {[clock milliseconds] % 1000}]
        if {$ms >= $lo && $ms <= $hi} { return }
        after 1
    }
}

# Writes of node r to the keys of the late write test: an element of a hash, a set and a sorted set, an append and a
# push to a list.
proc mm_epoch_late_writes {r tag} {
    $r hset ep:late:h f$tag $tag
    $r sadd ep:late:s m$tag
    $r zadd ep:late:z 1 m$tag
    $r append ep:late:a $tag
    $r rpush ep:late:l $tag
}

# Return the value of the INFO field of r, or an empty string if r does not reply (for example while it loads).
proc mm_epoch_try_status {r field} {
    if {[catch {status $r $field} value]} { return {} }
    return $value
}

# Return the origin IDs that the epoch check of r found diverged (epoch=diverged on mm_origin_N).
proc mm_epoch_diverged_origins {r} {
    set ids {}
    foreach line [split [$r info multimaster] "\r\n"] {
        if {[regexp {^mm_origin_[0-9]+:id=([^,]+),.*,epoch=diverged,} $line -> id]} { lappend ids $id }
    }
    return $ids
}

# The epoch counters and the status of each node, for the message of a failed check.
proc mm_epoch_counters {nodes} {
    set out {}
    foreach r $nodes {
        set port [lindex [$r config get port] 1]
        set c {}
        foreach f {mm_status mm_epoch_rebuilds mm_epoch_compared mm_epoch_mismatches mm_epoch_invalid mm_divergence_repairs mm_merge_in_progress mm_repair_queue} {
            lappend c $f=[mm_epoch_try_status $r $f]
        }
        lappend out "$port: [join $c ,]"
    }
    return [join $out "; "]
}

# The lowest epoch that r compared with one of its direct origins (epoch_last of mm_origin_N), or 0 if it has none.
proc mm_epoch_min_compared {r} {
    set min {}
    foreach line [split [$r info multimaster] "\r\n"] {
        if {[regexp {^mm_origin_[0-9]+:.*,direct=1,.*,epoch_last=([0-9]+),} $line -> last]} {
            if {$min eq {} || $last < $min} { set min $last }
        }
    }
    if {$min eq {}} { return 0 }
    return $min
}

# The origin lines (mm_origin_N: digest and epoch state) of each node that is not ok, for the message of a failed check.
proc mm_epoch_origins_not_ok {nodes} {
    set out {}
    foreach r $nodes {
        if {[mm_epoch_try_status $r mm_status] eq {ok}} continue
        set port [lindex [$r config get port] 1]
        foreach line [split [$r info multimaster] "\r\n"] {
            if {[string match {mm_origin_[0-9]*:*} $line]} { lappend out "$port $line" }
        }
    }
    return [join $out "; "]
}

proc mm_epoch_upstream_field {r port field} {
    foreach line [split [$r info multimaster] "\r\n"] {
        if {[regexp "^master_\[0-9\]+:host=\[^,\]*,port=$port,.*$field=(\[^,\]+)" $line -> value]} { return $value }
    }
    return {}
}

if {[mm_net_supported]} {
set mm_epoch_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 2}
start_server [list tags {"repl external:skip"} overrides $mm_epoch_overrides] {
start_server [list overrides $mm_epoch_overrides] {
start_server [list overrides $mm_epoch_overrides] {
    set nodes [list [srv -2 client] [srv -1 client] [srv 0 client]]
    lassign $nodes nodeA nodeB nodeC
    set net [mm_net_setup {-2 -1 0}]

    test {MM epoch: setup of a 3-node mesh through the proxies, the nodes close epochs and compare them} {
        for {set i 0} {$i < 3} {incr i} {
            for {set j 0} {$j < 3} {incr j} {
                if {$i != $j} { [lindex $nodes $i] replicaof add {*}[mm_net_addr $net $j] }
            }
        }
        wait_for_condition 100 100 {
            [status $nodeA mm_mesh_closed] == 1 && [status $nodeB mm_mesh_closed] == 1 && [status $nodeC mm_mesh_closed] == 1
        } else {
            fail "the mesh did not close"
        }
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > 2 && [status $nodeB mm_epoch_compared] > 2 && [status $nodeC mm_epoch_compared] > 2
        } else {
            fail "the nodes do not compare epochs: [$nodeA info multimaster]"
        }
        foreach r $nodes {
            assert_equal 0 [status $r mm_epoch_mismatches]
            assert_equal 0 [status $r mm_convergence_busy]
        }
    }

    test {MM epoch: under writes on all nodes (one node with a long round trip) the epoch digests are equal} {
        set compared {}
        foreach r $nodes { lappend compared [status $r mm_epoch_compared] }
        foreach delay {700 1300} {
            mm_net_control [lindex $net 2] "delay $delay"
            mm_epoch_load $nodes 8
        }
        mm_net_control [lindex $net 2] "delay 0"
        after 3000
        foreach r $nodes c $compared {
            assert_morethan [status $r mm_epoch_compared] [expr {$c + 5}]
            assert_equal 0 [status $r mm_epoch_mismatches]
            assert_equal 0 [status $r mm_divergence_detected]
            assert_equal ok [status $r mm_status]
        }
        foreach r $nodes {
            assert_equal OK [$r debug mm-digest-check]
        }
    }

    test {MM epoch: the writes of a transaction that runs over the boundary of an epoch have the clock of the transaction on all nodes} {
        $nodeA hset ep:slow f0 v
        set compared [status $nodeB mm_epoch_compared]
        set invalid {}
        foreach r $nodes { lappend invalid [status $r mm_epoch_invalid] }
        after 2500
        for {set round 0} {$round < 3} {incr round} {
            while {[clock milliseconds] % 1000 < 600 || [clock milliseconds] % 1000 > 650} { after 1 }
            $nodeA multi
            $nodeA hset ep:slow f$round v
            $nodeA debug sleep 0.6
            $nodeA exec
            after 2500
        }
        wait_for_condition 50 100 {
            [status $nodeB mm_epoch_compared] > $compared + 8
        } else {
            fail "B does not compare epochs"
        }
        foreach r $nodes i $invalid {
            assert_equal 0 [status $r mm_epoch_mismatches]
            assert_equal $i [status $r mm_epoch_invalid]
        }
    }

    test {MM epoch: a write of the last second before a boundary that comes after a newer write is out of the epoch on all nodes} {
        mm_epoch_late_writes $nodeA 0
        after 2500
        set invalid [status $nodeA mm_epoch_invalid]
        set invalid_b [status $nodeB mm_epoch_invalid]
        set compared {}
        foreach r $nodes { lappend compared [status $r mm_epoch_compared] }
        # C writes 300 ms before a boundary and A 100 ms after it. A and B get the write of C after the write of A, C gets
        # the write of A after its own write.
        mm_epoch_wait_ms 650 700
        mm_net_cut $net {2} {0 1} drop
        mm_epoch_late_writes $nodeC c
        mm_epoch_wait_ms 100 150
        assert_equal {} [$nodeA hget ep:late:h fc]
        mm_epoch_late_writes $nodeA a
        after 300
        mm_net_heal $net
        after 2000
        assert_equal $invalid [status $nodeA mm_epoch_invalid]
        # C writes 1400 ms before a boundary: A and B changed the keys after the boundary before they got the write of C,
        # so they cannot know the state of the keys at the cut. Their epoch is not valid.
        mm_epoch_wait_ms 650 700
        mm_net_cut $net {2} {0 1} drop
        mm_epoch_late_writes $nodeC d
        after 500
        mm_epoch_wait_ms 100 150
        assert_equal {} [$nodeA hget ep:late:h fd]
        mm_epoch_late_writes $nodeA e
        after 300
        mm_net_heal $net
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > [lindex $compared 0] + 8 &&
            [status $nodeB mm_epoch_compared] > [lindex $compared 1] + 8 &&
            [status $nodeC mm_epoch_compared] > [lindex $compared 2] + 8
        } else {
            fail "the nodes do not compare epochs after the late writes"
        }
        assert_morethan [status $nodeA mm_epoch_invalid] $invalid
        assert_morethan [status $nodeB mm_epoch_invalid] $invalid_b
        # C writes 1300 ms before a boundary, and A and B get the write after the boundary, without a newer write: the
        # keys are in the cut on all nodes (also the list, whose term changes at the end of the execution unit).
        after 2500
        set invalid [status $nodeA mm_epoch_invalid]
        set invalid_b [status $nodeB mm_epoch_invalid]
        set compared {}
        foreach r $nodes { lappend compared [status $r mm_epoch_compared] }
        mm_epoch_wait_ms 650 700
        mm_net_cut $net {2} {0 1} drop
        mm_epoch_late_writes $nodeC g
        after 1000
        mm_epoch_wait_ms 0 50
        mm_net_heal $net
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > [lindex $compared 0] + 6 &&
            [status $nodeB mm_epoch_compared] > [lindex $compared 1] + 6 &&
            [status $nodeC mm_epoch_compared] > [lindex $compared 2] + 6
        } else {
            fail "the nodes do not compare epochs after the late writes"
        }
        assert_equal $invalid [status $nodeA mm_epoch_invalid]
        assert_equal $invalid_b [status $nodeB mm_epoch_invalid]
        foreach r $nodes {
            assert_equal 0 [status $r mm_epoch_mismatches]
            assert_equal ok [status $r mm_status]
            assert_equal OK [$r debug mm-digest-check]
        }
        assert_equal [lsort [$nodeA hgetall ep:late:h]] [lsort [$nodeC hgetall ep:late:h]]
        assert_equal [$nodeA get ep:late:a] [$nodeB get ep:late:a]
    }

    test {MM epoch: two writes of a key that a node applies in one execution unit more than one second late are in the cut on all nodes} {
        $nodeA zadd ep:late2:z 1 a
        $nodeA hset ep:late2:h f1 1
        after 2500
        set mismatches {}
        set compared {}
        foreach r $nodes {
            lappend mismatches [status $r mm_epoch_mismatches]
            lappend compared [status $r mm_epoch_compared]
        }
        # A writes each key two times in one transaction in the second S. C gets the writes after the boundary T = S+2:
        # they are older than T-1, so they are in the cut of T on all nodes.
        mm_epoch_wait_ms 550 600
        mm_net_cut $net {2} {0 1} drop
        set second [expr {[clock milliseconds] / 1000}]
        $nodeA multi
        $nodeA zadd ep:late2:z 2 b
        $nodeA zadd ep:late2:z 3 c
        $nodeA hset ep:late2:h f2 2
        $nodeA hset ep:late2:h f3 3
        $nodeA exec
        while {[clock milliseconds] < ($second + 2) * 1000 + 200} { after 10 }
        mm_net_heal $net
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > [lindex $compared 0] + 6 &&
            [status $nodeB mm_epoch_compared] > [lindex $compared 1] + 6 &&
            [status $nodeC mm_epoch_compared] > [lindex $compared 2] + 6
        } else {
            fail "the nodes do not compare epochs after the late writes"
        }
        foreach r $nodes m $mismatches {
            assert_equal $m [status $r mm_epoch_mismatches]
            assert_equal OK [$r debug mm-digest-check]
        }
        assert_equal {a b c} [$nodeC zrange ep:late2:z 0 -1]
        assert_equal [lsort [$nodeA hgetall ep:late2:h]] [lsort [$nodeC hgetall ep:late2:h]]
    }

    test {MM epoch: a write of the last second before a boundary and a newer write of a key that a node applies in one execution unit put the key out of the epoch on all nodes} {
        $nodeA set ep:late3:s a
        $nodeA sadd ep:late3:set m1 m2
        after 2500
        set mismatches {}
        set compared {}
        foreach r $nodes {
            lappend mismatches [status $r mm_epoch_mismatches]
            lappend compared [status $r mm_epoch_compared]
        }
        # A writes the keys 300 ms before a boundary T (the key clocks go to the last second before T) and again 100 ms
        # after T. C gets all writes after T.
        mm_epoch_wait_ms 650 700
        mm_net_cut $net {2} {0 1} drop
        $nodeA set ep:late3:s b
        $nodeA srem ep:late3:set m1 m2
        mm_epoch_wait_ms 100 150
        $nodeA set ep:late3:s c
        $nodeA sadd ep:late3:set m3
        after 200
        mm_net_heal $net
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > [lindex $compared 0] + 6 &&
            [status $nodeB mm_epoch_compared] > [lindex $compared 1] + 6 &&
            [status $nodeC mm_epoch_compared] > [lindex $compared 2] + 6
        } else {
            fail "the nodes do not compare epochs after the late writes"
        }
        foreach r $nodes m $mismatches {
            assert_equal $m [status $r mm_epoch_mismatches]
            assert_equal OK [$r debug mm-digest-check]
        }
        assert_equal c [$nodeC get ep:late3:s]
        assert_equal m3 [$nodeC smembers ep:late3:set]
    }

    test {MM epoch: an expire just before a boundary that a peer sends after the boundary is a change before the boundary on all nodes} {
        after 2500
        set mismatches {}
        set compared {}
        foreach r $nodes {
            lappend mismatches [status $r mm_epoch_mismatches]
            lappend compared [status $r mm_epoch_compared]
        }
        # C writes the key with a TTL that ends 5 ms before the boundary T = S+2, and then A writes it without a
        # TTL. C does not get this write, so its key expires, and the expire is newer than the write. C deletes the key and
        # sends the expire only after T: A and B then have the key, and they must not count the delete as a change after T.
        $nodeC debug set-active-expire 0
        mm_epoch_wait_ms 450 500
        mm_net_cut $net {2} {0} drop
        set boundary [expr {([clock milliseconds] / 1000 + 2) * 1000}]
        $nodeC set ep:late6:s c pxat [expr {$boundary - 5}]
        after 50
        $nodeA set ep:late6:s a
        while {[clock milliseconds] < $boundary + 50} { after 5 }
        assert_equal {} [$nodeC get ep:late6:s]
        $nodeC debug set-active-expire 1
        after 100
        mm_net_heal $net
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > [lindex $compared 0] + 6 &&
            [status $nodeB mm_epoch_compared] > [lindex $compared 1] + 6 &&
            [status $nodeC mm_epoch_compared] > [lindex $compared 2] + 6
        } else {
            fail "the nodes do not compare epochs after the late writes"
        }
        foreach r $nodes m $mismatches {
            assert_equal $m [status $r mm_epoch_mismatches]
            assert_equal OK [$r debug mm-digest-check]
            assert_equal 0 [$r exists ep:late6:s]
        }
    }

    test {MM epoch: a late counter write that waits in the pending entries of its key is in the cut on all nodes} {
        $nodeA incr ep:late4:c
        after 2500
        set mismatches {}
        set compared {}
        foreach r $nodes {
            lappend mismatches [status $r mm_epoch_mismatches]
            lappend compared [status $r mm_epoch_compared]
        }
        # A and B write the counter in the second S. C gets the write of B after the boundary T = S+2, then the older write
        # of A with a newer write of A: the write of the counter waits in the pending entries of the key and applies after
        # the frames.
        mm_epoch_wait_ms 550 600
        mm_net_cut $net {2} {0 1} drop
        set second [expr {[clock milliseconds] / 1000}]
        $nodeA incr ep:late4:c
        after 50
        $nodeB incr ep:late4:c
        while {[clock milliseconds] < ($second + 2) * 1000 + 100} { after 10 }
        $nodeA set ep:late4:s new
        mm_net_control [lindex $net 2] "heal [dict get [lindex $net 1] src]"
        mm_net_control [lindex $net 1] "heal [dict get [lindex $net 2] src]"
        after 300
        mm_net_heal $net
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > [lindex $compared 0] + 6 &&
            [status $nodeB mm_epoch_compared] > [lindex $compared 1] + 6 &&
            [status $nodeC mm_epoch_compared] > [lindex $compared 2] + 6
        } else {
            fail "the nodes do not compare epochs after the late writes"
        }
        foreach r $nodes m $mismatches {
            assert_equal $m [status $r mm_epoch_mismatches]
            assert_equal OK [$r debug mm-digest-check]
        }
        assert_equal 3 [$nodeC get ep:late4:c]
    }

    test {MM epoch: a divergence under writes on all nodes is confirmed in a bounded time} {
        set start [clock milliseconds]
        $nodeB debug populate 50 ep:div
        wait_for_condition 200 100 {
            [mm_epoch_writes $nodes 10] && [mm_epoch_all_status $nodes diverged]
        } else {
            fail "the divergence was not confirmed under writes: A=[status $nodeA mm_status] B=[status $nodeB mm_status] C=[status $nodeC mm_status]"
        }
        set elapsed [expr {[clock milliseconds] - $start}]
        assert_lessthan $elapsed 12000
        # B has a divergence with A and with C, A and C only with B.
        wait_for_condition 100 100 {
            [mm_epoch_writes $nodes 10] && [status $nodeA mm_diverged_origins] == 1 &&
            [status $nodeB mm_diverged_origins] == 2 && [status $nodeC mm_diverged_origins] == 1
        } else {
            fail "the divergences are not the expected ones: A=[status $nodeA mm_diverged_origins] B=[status $nodeB mm_diverged_origins] C=[status $nodeC mm_diverged_origins]"
        }
        foreach r $nodes {
            assert_morethan [status $r mm_epoch_mismatches] 0
            assert_morethan [status $r mm_divergence_detected] 0
        }
        verify_log_message -1 "*processed the same frames, but their digests are different for * seconds (epoch *" 0
    }

    test {MM epoch: after the fix of the data the divergence ends under writes in a bounded time} {
        # Without writes the check at the same progress confirms the divergence too. Then only the epoch check can see
        # the fix under writes.
        after 4000
        set detected {}
        foreach r $nodes { lappend detected [status $r mm_divergence_detected] }
        for {set i 0} {$i < 50} {incr i} { $nodeB del ep:div:$i }
        set start [clock milliseconds]
        wait_for_condition 200 100 {
            [mm_epoch_writes $nodes 10] && [mm_epoch_all_status $nodes ok]
        } else {
            fail "the divergence did not end under writes: A=[status $nodeA mm_status] B=[status $nodeB mm_status] C=[status $nodeC mm_status]"
        }
        assert_lessthan [expr {[clock milliseconds] - $start}] 8000
        mm_epoch_load $nodes 4
        after 2000
        foreach r $nodes d $detected {
            assert_equal ok [status $r mm_status]
            assert_equal $d [status $r mm_divergence_detected]
        }
    }

    test {MM epoch: keys with a TTL are in the epoch digest: equal keys match, a difference only in them is confirmed under writes} {
        # A key with a TTL is in the epoch digest with its value and its absolute TTL, up to its expire clock. The same
        # keys with a TTL on all nodes (replicated writes) give equal epoch digests under writes.
        set at [expr {[clock milliseconds] + 120000}]
        set mismatches {}
        set compared {}
        foreach r $nodes {
            lappend mismatches [status $r mm_epoch_mismatches]
            lappend compared [status $r mm_epoch_compared]
        }
        for {set i 0} {$i < 30} {incr i} { [lindex $nodes [expr {$i % 3}]] set ep:ttleq:$i v$i pxat $at }
        mm_epoch_load $nodes 5
        after 2000
        foreach r $nodes m $mismatches c $compared {
            assert_equal $m [status $r mm_epoch_mismatches]
            assert_morethan [status $r mm_epoch_compared] [expr {$c + 6}]
            assert_equal ok [status $r mm_status]
            assert_equal OK [$r debug mm-digest-check]
        }
        # Keys with a TTL that only C has: DEBUG POPULATE goes to no peer, and the PEXPIREAT finds no key on A and B.
        # The epoch check confirms the difference while all nodes write.
        $nodeC multi
        $nodeC debug populate 30 ep:ttlc
        for {set i 0} {$i < 30} {incr i} { $nodeC pexpireat ep:ttlc:$i $at }
        $nodeC exec
        set start [clock milliseconds]
        wait_for_condition 200 100 {
            [mm_epoch_writes $nodes 10] && [llength [mm_epoch_diverged_origins $nodeC]] == 2 &&
            [llength [mm_epoch_diverged_origins $nodeA]] == 1 && [llength [mm_epoch_diverged_origins $nodeB]] == 1
        } else {
            fail "the epoch check did not confirm the difference of the keys with a TTL: A=[mm_epoch_diverged_origins $nodeA] C=[mm_epoch_diverged_origins $nodeC]"
        }
        assert_lessthan [expr {[clock milliseconds] - $start}] 12000
        assert_equal OK [$nodeC debug mm-digest-check]
        for {set i 0} {$i < 30} {incr i} { $nodeC del ep:ttlc:$i }
        wait_for_condition 200 100 {
            [mm_epoch_writes $nodes 10] && [mm_epoch_all_status $nodes ok]
        } else {
            fail "the divergence did not end after the keys went"
        }
    }

    test {MM epoch: the full syncs with merge of a divergence repair give no epoch mismatch} {
        # test_config_set puts mm-divergence-repair back also if the test fails: else the next tests run with repairs.
        set rebuilds [status $nodeA mm_epoch_rebuilds]
        set detected {}
        foreach r $nodes {
            lappend detected [status $r mm_divergence_detected]
            test_config_set $r mm-divergence-repair yes
        }
        # Keys that only B has (DEBUG POPULATE goes to no peer): the repair merges them into A and C. In each pair the
        # node with the lower origin ID asks for the repair, so C can be the only node that asks: after its merge from
        # B, A gets the keys in its full sync from C, and the divergence of A and B ends without a repair of A or B.
        $nodeB debug populate 3000 ep:merge
        wait_for_condition 200 100 {
            [mm_epoch_writes $nodes 5] &&
            [status $nodeA mm_divergence_repairs] + [status $nodeB mm_divergence_repairs] + [status $nodeC mm_divergence_repairs] > 0 &&
            [$nodeA dbsize] == [$nodeB dbsize] && [$nodeC dbsize] == [$nodeB dbsize] &&
            [status $nodeA mm_merge_in_progress] == 0 && [status $nodeB mm_merge_in_progress] == 0 &&
            [status $nodeC mm_merge_in_progress] == 0 && [status $nodeA mm_repair_queue] == 0 &&
            [status $nodeB mm_repair_queue] == 0 && [status $nodeC mm_repair_queue] == 0
        } else {
            fail "the repair did not merge the keys of B: A [$nodeA dbsize] B [$nodeB dbsize] C [$nodeC dbsize]; [mm_epoch_counters $nodes]"
        }
        # The walk that computes the epoch terms again starts in the cron after the merge.
        wait_for_condition 50 100 {
            [status $nodeA mm_epoch_rebuilds] > $rebuilds
        } else {
            fail "A did not compute its epoch terms again after the merge: [mm_epoch_counters $nodes]"
        }
        # Each node must compare an epoch after the repair with each origin: a node keeps the state of a divergence with
        # an origin (mm_status diverged) up to its next equal epoch of that origin. A node compares the epochs of an origin
        # only at the same LSDB digest, so after the new links of the full syncs one origin can compare later than the
        # other.
        set mismatches {}
        set compared {}
        foreach r $nodes {
            lappend mismatches [status $r mm_epoch_mismatches]
            lappend compared [status $r mm_epoch_compared]
        }
        set after [expr {[clock seconds] + 3}]
        wait_for_condition 300 100 {
            [mm_epoch_writes $nodes 10] &&
            [status $nodeA mm_epoch_compared] > [lindex $compared 0] + 6 &&
            [status $nodeB mm_epoch_compared] > [lindex $compared 1] + 6 &&
            [status $nodeC mm_epoch_compared] > [lindex $compared 2] + 6 &&
            [mm_epoch_min_compared $nodeA] > $after && [mm_epoch_min_compared $nodeB] > $after &&
            [mm_epoch_min_compared $nodeC] > $after
        } else {
            fail "the nodes do not compare epochs after the repair: [mm_epoch_counters $nodes]"
        }
        foreach r $nodes m $mismatches {
            assert_equal $m [status $r mm_epoch_mismatches] [mm_epoch_counters $nodes]
            $r config set mm-divergence-repair no
        }
        wait_for_condition 50 100 {
            [mm_epoch_all_status $nodes ok]
        } else {
            fail "the nodes do not see the same data after the repair: [mm_epoch_counters $nodes]; [mm_epoch_origins_not_ok $nodes]"
        }
    }

    test {MM epoch: an upstream that rejects mm-epoch does not stop the link, and a new link sends it again} {
        set bport [dict get [lindex $net 1] proxy_port]
        set inactive [count_log_message -2 "is not multi-master active now"]
        set connects [count_log_message -2 "Connected multi-master peer forwarding link"]
        assert_equal 0 [mm_epoch_upstream_field $nodeA $bport mm_epoch_unsupported]
        $nodeB config set multi-master no
        wait_for_condition 50 100 {
            [mm_epoch_upstream_field $nodeA $bport mm_epoch_unsupported] == 1
        } else {
            fail "A did not see the error reply to mm-epoch"
        }
        after 1500
        assert_equal [expr {$inactive + 1}] [count_log_message -2 "is not multi-master active now"]
        assert_equal 0 [count_log_message -2 "does not support REPLCONF mm-epoch"]
        assert_equal $connects [count_log_message -2 "Connected multi-master peer forwarding link"]
        assert_equal 0 [count_log_message -2 "Error reply on multi-master peer link"]
        $nodeB config set multi-master yes
        $nodeB client kill type normal skipme yes
        wait_for_condition 100 100 {
            [mm_epoch_upstream_field $nodeA $bport mm_epoch_unsupported] == 0
        } else {
            fail "the new link did not reset mm_epoch_unsupported"
        }
    }

    test {MM epoch: under writes and a flush each second on all nodes the epochs close, and a divergence is confirmed} {
        # A flush is an event of the cut: the open epochs stay valid, and the node does not compute the terms again. The
        # flushes of the second part go to db 9; the divergence is in db 10, which they do not remove. The test is the last
        # one of the mesh: after a flush a peer does not merge keys without a key clock into db 9 (they are older than the
        # flush). The mesh first compares epochs again after the new link of the test before.
        set compared {}
        foreach r $nodes { lappend compared [status $r mm_epoch_compared] }
        wait_for_condition 200 100 {
            [mm_epoch_writes $nodes 5] && [mm_epoch_all_status $nodes ok] &&
            [status $nodeA mm_epoch_compared] > [lindex $compared 0] + 2 &&
            [status $nodeB mm_epoch_compared] > [lindex $compared 1] + 2 &&
            [status $nodeC mm_epoch_compared] > [lindex $compared 2] + 2
        } else {
            fail "the nodes do not compare epochs before the flush test"
        }
        set rebuilds {}
        set compared {}
        set flushes {}
        set mismatches {}
        foreach r $nodes {
            lappend rebuilds [status $r mm_epoch_rebuilds]
            lappend compared [status $r mm_epoch_compared]
            lappend flushes [status $r mm_epoch_flushes]
            lappend mismatches [status $r mm_epoch_mismatches]
        }
        mm_epoch_flush_load $nodes 8 1
        mm_epoch_load $nodes 1
        after 2000
        set counters [mm_epoch_counters $nodes]
        foreach r $nodes b $rebuilds c $compared f $flushes m $mismatches {
            assert_equal $b [status $r mm_epoch_rebuilds] "before: rebuilds $rebuilds mismatches $mismatches; now: $counters"
            assert_morethan [status $r mm_epoch_flushes] [expr {$f + 6}]
            assert_morethan [status $r mm_epoch_compared] [expr {$c + 10}]
            assert_equal $m [status $r mm_epoch_mismatches] "before: rebuilds $rebuilds mismatches $mismatches; now: $counters"
            assert_equal ok [status $r mm_status]
            assert_equal OK [$r debug mm-digest-check]
        }
        $nodeB select 10
        $nodeB debug populate 50 ep:fdiv
        $nodeB select 9
        set start [clock milliseconds]
        while {[clock milliseconds] - $start < 20000} {
            mm_epoch_flush_load $nodes 1 0
            if {[llength [mm_epoch_diverged_origins $nodeB]] == 2 && [llength [mm_epoch_diverged_origins $nodeA]] == 1 &&
                [llength [mm_epoch_diverged_origins $nodeC]] == 1} break
        }
        if {[llength [mm_epoch_diverged_origins $nodeB]] != 2} {
            fail "the epoch check did not confirm the divergence under writes and flushes: A=[mm_epoch_diverged_origins $nodeA] B=[mm_epoch_diverged_origins $nodeB] C=[mm_epoch_diverged_origins $nodeC]"
        }
        assert_lessthan [expr {[clock milliseconds] - $start}] 15000
        assert_equal diverged [status $nodeB mm_status]
        assert_equal $b [status $nodeC mm_epoch_rebuilds]
        $nodeB select 10
        $nodeB flushdb
        $nodeB select 9
        wait_for_condition 200 100 {
            [mm_epoch_writes $nodes 10] && [mm_epoch_all_status $nodes ok]
        } else {
            fail "the divergence did not end after the flush of db 10"
        }
    }

    mm_net_stop $net
}
}
}

# The forward link of B to A stops (A keeps its own link to B) after A closed an epoch with a true difference and before
# B sends its result of this epoch. A merges from B, and then gets the result.
set mm_epoch_late {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 3600}
start_server [list tags {"repl external:skip"} overrides $mm_epoch_late] {
start_server [list overrides $mm_epoch_late] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set nodes [list $nodeA $nodeB]
    set net [mm_net_setup {-1 0}]

    test {MM epoch: the result of an epoch from before a merge that comes after the merge gives no mismatch and no second repair} {
        $nodeA replicaof add {*}[mm_net_addr $net 1]
        $nodeB replicaof add {*}[mm_net_addr $net 0]
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > 2 && [status $nodeB mm_epoch_compared] > 2
        } else {
            fail "the nodes do not compare epochs: [mm_epoch_counters $nodes]"
        }
        $nodeB debug populate 3000 ep:late
        wait_for_condition 50 100 {
            [status $nodeA mm_epoch_mismatches] > 0
        } else {
            fail "A does not see the difference: [mm_epoch_counters $nodes]"
        }
        set closed [status $nodeA mm_epoch_closed]
        wait_for_condition 600 5 {
            [status $nodeA mm_epoch_closed] > $closed
        } else {
            fail "A closes no epoch: [mm_epoch_counters $nodes]"
        }
        mm_net_control [lindex $net 0] "cut [dict get [lindex $net 1] src] drop"
        set last [status $nodeA mm_epoch_last]
        assert_lessthan [mm_epoch_min_compared $nodeA] $last
        set rebuilds [status $nodeA mm_epoch_rebuilds]
        wait_for_condition 50 100 {
            [status $nodeB mm_epoch_last] >= $last
        } else {
            fail "B did not close the epoch $last: [mm_epoch_counters $nodes]"
        }
        # B gets the epochs of A and confirms the divergence, so A merges from B. Only B repairs: it always asks.
        $nodeB config set mm-divergence-repair yes
        $nodeB config set mm-divergence-confirm-time 1
        wait_for_condition 150 100 {
            [$nodeA dbsize] == 3000 && [status $nodeA mm_epoch_rebuilds] > $rebuilds &&
            [status $nodeA mm_merge_in_progress] == 0
        } else {
            fail "A did not merge from B: [$nodeA dbsize] keys, [mm_epoch_counters $nodes]"
        }
        set mismatches [status $nodeA mm_epoch_mismatches]
        set repairs [status $nodeA mm_divergence_repairs]
        $nodeB config set mm-divergence-repair no
        $nodeA config set mm-divergence-repair yes
        $nodeA config set mm-divergence-confirm-time 1
        mm_net_heal $net
        wait_for_condition 200 100 {
            [mm_epoch_min_compared $nodeA] > $last + 2 && [mm_epoch_min_compared $nodeB] > $last + 2 &&
            [mm_epoch_all_status $nodes ok]
        } else {
            fail "the nodes do not see the same data after the merge: [mm_epoch_counters $nodes]; [mm_epoch_origins_not_ok $nodes]"
        }
        assert_equal $mismatches [status $nodeA mm_epoch_mismatches] [mm_epoch_counters $nodes]
        assert_equal $repairs [status $nodeA mm_divergence_repairs] [mm_epoch_counters $nodes]
    }
    mm_net_stop $net
}
}

# Without the forward each node gets the writes of a peer only from that peer, so a cut link stops the writes of one node
# only: C gets a newer delete of B before the older write of A.
set mm_epoch_no_forward {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}
start_server [list tags {"repl external:skip"} overrides $mm_epoch_no_forward] {
start_server [list overrides $mm_epoch_no_forward] {
start_server [list overrides $mm_epoch_no_forward] {
    set nodes [list [srv -2 client] [srv -1 client] [srv 0 client]]
    lassign $nodes nodeA nodeB nodeC
    set net [mm_net_setup {-2 -1 0}]

    test {MM epoch: an older write that comes after a newer delete of a key that the node does not have gives no false mismatch} {
        for {set i 0} {$i < 3} {incr i} {
            for {set j 0} {$j < 3} {incr j} {
                if {$i != $j} { [lindex $nodes $i] replicaof add {*}[mm_net_addr $net $j] }
            }
        }
        wait_for_condition 200 100 {
            [status $nodeA mm_epoch_compared] > 4 && [status $nodeB mm_epoch_compared] > 4 && [status $nodeC mm_epoch_compared] > 4
        } else {
            fail "the nodes do not compare epochs"
        }
        # A writes the keys in the second S, and B removes them after the boundary T = S+2: they are in the cut of T. C
        # gets the deletes of B first and then the writes of A, so it never has the keys.
        mm_epoch_wait_ms 550 600
        mm_net_cut $net {2} {0} drop
        set boundary [expr {([clock milliseconds] / 1000 + 2) * 1000}]
        set compared {}
        foreach r $nodes { lappend compared [status $r mm_epoch_compared] }
        $nodeA set ep:late5:s v
        $nodeA sadd ep:late5:set m
        while {[clock milliseconds] < $boundary + 50} { after 5 }
        assert_equal 2 [$nodeB del ep:late5:s ep:late5:set]
        $nodeB set ep:late5:end 1
        wait_for_condition 100 10 {[$nodeC get ep:late5:end] eq 1} else {fail "C did not get the writes of B"}
        mm_net_heal $net
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > [lindex $compared 0] + 8 &&
            [status $nodeB mm_epoch_compared] > [lindex $compared 1] + 8 &&
            [status $nodeC mm_epoch_compared] > [lindex $compared 2] + 8
        } else {
            fail "the nodes do not compare epochs after the late writes"
        }
        foreach r $nodes {
            assert_equal 0 [status $r mm_epoch_mismatches]
            assert_equal OK [$r debug mm-digest-check]
            assert_equal 0 [$r exists ep:late5:s ep:late5:set]
        }
    }

    mm_net_stop $net
}
}
}
} else {
    puts "Skip the MM epoch tests with proxies: the loopback addresses 127.0.0.2 and higher are not available."
}

# A restart of all nodes with AOF: each node merges from each upstream (restart repair). A difference of the data that
# the merges remove is not a divergence: the nodes are busy during the merges.
set mm_epoch_aof {save {} appendonly yes appendfsync always aof-use-rdb-preamble yes active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}
start_server [list tags {"repl external:skip"} overrides $mm_epoch_aof] {
start_server [list overrides $mm_epoch_aof] {
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeB [srv 0 client]
    set nodeB_host [srv 0 host]
    set nodeB_port [srv 0 port]

    test {MM epoch: a restart of all nodes with AOF gives no divergence during the restart repair} {
        foreach r [list $nodeA $nodeB] { $r config set mm-divergence-confirm-time 3600 }
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        for {set i 0} {$i < 200} {incr i} {
            $nodeA set ep:aof:a:$i $i
            $nodeB hset ep:aof:h f$i $i
        }
        wait_for_condition 100 100 {
            [status $nodeA mm_applied_digest] eq [status $nodeB mm_applied_digest] && [$nodeA dbsize] == [$nodeB dbsize]
        } else {
            fail "the nodes did not get the writes"
        }
        # Keys that only A or only B has (DEBUG POPULATE goes to no peer): the merges of the restart repair copy them to
        # the other node. The digests are different during the repair, at the same progress.
        $nodeA debug populate 20000 ep:aof:onlya
        $nodeB debug populate 20000 ep:aof:onlyb
        foreach r [list $nodeA $nodeB] {
            $r bgrewriteaof
            waitForBgrewriteaof $r
        }
        foreach r [list $nodeA $nodeB] {
            $r config set multi-master-merge-step-delay 200000
            $r config rewrite
        }
        exec kill -9 [srv -1 pid]
        exec kill -9 [srv 0 pid]
        restart_server -1 true false
        restart_server 0 true false
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        foreach r [list $nodeA $nodeB] { $r config set mm-divergence-confirm-time 1 }
        # Each node is busy while it merges: its own flag, or the flag that the other node got from it. The merges can
        # run at the same time, and a merging node holds the input of its links, so the check looks at each node in turn.
        set busy {0 0}
        for {set i 0} {$i < 300 && [lsearch $busy 0] >= 0} {incr i} {
            foreach {k r o} [list 0 $nodeA $nodeB 1 $nodeB $nodeA] {
                if {[catch {$o info multimaster} info]} { set info {} }
                if {[mm_epoch_try_status $r mm_convergence_busy] eq {1} || [string match "*,busy=1,*" $info]} { lset busy $k 1 }
            }
            after 50
        }
        assert_equal {1 1} $busy
        wait_for_condition 600 100 {
            [status $nodeA mm_restart_repair] == 0 && [status $nodeB mm_restart_repair] == 0 &&
            [status $nodeA mm_convergence_busy] == 0 && [status $nodeB mm_convergence_busy] == 0 &&
            [$nodeA dbsize] == [$nodeB dbsize]
        } else {
            fail "the restart repair did not complete: A=[$nodeA dbsize] B=[$nodeB dbsize] [$nodeA info multimaster]"
        }
        wait_for_condition 100 100 {
            [status $nodeA mm_digest] eq [status $nodeB mm_digest] && [status $nodeA mm_epoch_compared] > 2
        } else {
            fail "the digests are not the same after the repair"
        }
        after 3000
        foreach r [list $nodeA $nodeB] {
            assert_equal 0 [status $r mm_divergence_detected]
            assert_equal ok [status $r mm_status]
            assert_equal 0 [status $r mm_epoch_mismatches]
            assert_equal OK [$r debug mm-digest-check]
            $r config set multi-master-merge-step-delay 0
        }
    }
}
}

# A node that merges the data of a new upstream is busy: its data changes out of the order of the frames, at the same
# progress as the upstream.
set mm_epoch_new {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}
start_server [list tags {"repl external:skip"} overrides $mm_epoch_new] {
start_server [list overrides $mm_epoch_new] {
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeB [srv 0 client]
    set nodeB_host [srv 0 host]
    set nodeB_port [srv 0 port]

    test {MM epoch: a node that merges the data of a new upstream is busy, and the check does not confirm a divergence} {
        $nodeA debug populate 20000 ep:new
        foreach r [list $nodeA $nodeB] { $r config set mm-divergence-confirm-time 1 }
        $nodeA replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeA mm_convergence_busy] == 0
        } else {
            fail "A did not connect to B"
        }
        $nodeB config set key-load-delay 200
        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 50 {
            [mm_epoch_try_status $nodeB mm_convergence_busy] eq {1}
        } else {
            fail "B is not busy during the merge"
        }
        wait_for_condition 300 100 {
            [mm_epoch_try_status $nodeB mm_convergence_busy] eq {0} && [$nodeB dbsize] == [$nodeA dbsize] &&
            [status $nodeA mm_digest] eq [status $nodeB mm_digest]
        } else {
            fail "B did not merge the data of A"
        }
        $nodeB config set key-load-delay 0
        after 3000
        foreach r [list $nodeA $nodeB] {
            assert_equal 0 [status $r mm_divergence_detected]
            assert_equal ok [status $r mm_status]
        }
    }
}
}

# The walk of the keyspace that computes the epoch terms again after a load, a merge or a flush runs in slices of about
# 1 ms (one in each turn of the event loop): a large keyspace does not stop the event loop. The changes of the keys
# during the walk keep the terms equal to the terms of the data (DEBUG MM-DIGEST-CHECK computes them in another way).
set mm_epoch_walk {save {} active-replica yes multi-master yes replica-read-only no}
start_server [list tags {"repl external:skip"} overrides $mm_epoch_walk] {
    set r [srv 0 client]

    proc mm_epoch_walk_wait {r rebuilds} {
        wait_for_condition 600 50 {
            [status $r mm_epoch_rebuilding] == 0 && [status $r mm_epoch_rebuilds] > $rebuilds
        } else {
            fail "the walk of the epoch terms did not end: [$r info multimaster]"
        }
    }

    test {MM epoch: the walk that computes the epoch terms again runs in slices, not in one stop of the event loop} {
        $r config set latency-monitor-threshold 1
        $r latency reset
        set rebuilds [status $r mm_epoch_rebuilds]
        set slices [status $r mm_epoch_rebuild_slices]
        # One command with more than 100000 changed keys makes the terms not valid.
        $r debug populate 1000000 ep:walk 20
        mm_epoch_walk_wait $r $rebuilds
        assert_morethan [status $r mm_epoch_rebuild_slices] [expr {$slices + 10}]
        set max 0
        foreach ev [$r latency latest] {
            if {[lindex $ev 0] eq {mm-epoch-rebuild}} { set max [lindex $ev 3] }
        }
        assert_morethan $max 0
        if {!$::valgrind} { assert_lessthan $max 100 }
        assert_equal OK [$r debug mm-digest-check]
        $r config set latency-monitor-threshold 0
        $r flushall
    }

    test {MM epoch: writes, expires, deletes and flushes during the walk keep the epoch terms equal to the terms of the data} {
        $r select 0
        $r debug populate 3000 ep:w 10
        for {set i 0} {$i < 200} {incr i} {
            $r hset ep:wh:$i f $i g [expr {$i * 2}]
            $r rpush ep:wl:$i a b c
            $r set ep:wt:$i $i px 100000
        }
        $r select 9
        $r debug populate 500 ep:w9 10
        $r select 0
        # Each key of the walk sleeps 1 ms: the walk of about 4100 keys takes about four seconds, in slices of one key.
        $r config set multi-master-epoch-rebuild-step-delay 1000
        foreach round {writes flushdb flushall} {
            set rebuilds [status $r mm_epoch_rebuilds]
            $r debug reload
            wait_for_condition 100 10 {
                [status $r mm_epoch_rebuilding] == 1
            } else {
                fail "the walk did not start after the load"
            }
            set seen 0
            for {set n 0} {$n < 400} {incr n} {
                set k [expr {int(rand() * 3000)}]
                set h [expr {int(rand() * 200)}]
                switch [expr {$n % 10}] {
                    0 {$r set ep:w:$k x$n}
                    1 {$r del ep:w:$k}
                    2 {$r hset ep:wh:$h f $n}
                    3 {$r rpush ep:wl:$h $n}
                    4 {$r lpop ep:wl:$h}
                    5 {$r set ep:wt:$h $n px [expr {5 + int(rand() * 50)}]}
                    6 {$r persist ep:wt:$h}
                    7 {$r incr ep:wc:$h}
                    8 {$r expire ep:w:$k 100}
                    9 {$r set ep:wn:$n $n}
                }
                if {[status $r mm_epoch_rebuilding] == 1} { incr seen }
                if {$n == 100 && $round ne {writes}} {
                    assert_equal 1 [status $r mm_epoch_rebuilding]
                    if {$round eq {flushdb}} {
                        $r select 9
                        $r flushdb
                        $r select 0
                    } else {
                        $r flushall
                        $r debug populate 2000 ep:w 10
                    }
                }
            }
            assert_morethan $seen 100
            mm_epoch_walk_wait $r $rebuilds
            assert_equal OK [$r debug mm-digest-check]
        }
        $r config set multi-master-epoch-rebuild-step-delay 0
    }
}

# The close of an epoch does not visit each frozen key: a new key, or a key that got a newer key clock, has no part in
# the cut. Only the keys with an old key clock get a lookup, and the frozen keys go to the lazy free thread.
start_server [list tags {"repl external:skip"} overrides $mm_epoch_new] {
start_server [list overrides $mm_epoch_new] {
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeB [srv 0 client]
    set nodeB_host [srv 0 host]
    set nodeB_port [srv 0 port]

    test {MM epoch: the close of an epoch with many new frozen keys does not visit them, and the digests stay equal} {
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > 2 && [status $nodeB mm_epoch_compared] > 2
        } else {
            fail "the nodes do not compare epochs"
        }
        $nodeA hset ep:big:h f0 v0
        after 1500
        set closed [status $nodeA mm_epoch_closed]
        set visits [status $nodeA mm_epoch_close_keys]
        set rb [valkey_deferring_client 0]
        $rb debug sleep 3
        after 1500
        $nodeA eval {for i=1,50000 do server.call('set','ep:big:'..i,i) end server.call('hset','ep:big:h','f1','v1')} 0
        assert_morethan [status $nodeA mm_epoch_keys] 50000
        $rb read
        $rb close
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_closed] > $closed + 3 && [status $nodeA mm_epoch_keys] < 50000
        } else {
            fail "A does not close the epochs: [$nodeA info multimaster]"
        }
        assert_lessthan [expr {[status $nodeA mm_epoch_close_keys] - $visits}] 100
        wait_for_condition 100 100 {
            [$nodeA debug digest] eq [$nodeB debug digest] && [status $nodeA mm_epoch_compared] > [status $nodeA mm_epoch_closed] - 20
        } else {
            fail "A and B differ"
        }
        foreach r [list $nodeA $nodeB] {
            assert_equal 0 [status $r mm_epoch_mismatches]
            assert_equal OK [$r debug mm-digest-check]
        }
    }

    # A peer frame that propagates nothing ends its execution unit with its own pending epoch changes too. Before, its
    # keys waited for the next serverCron() and settled there in one step (about 20000 keys in a heavy write load).
    test {MM epoch: the epoch changes of the frames of a peer settle at the end of each frame, not in serverCron} {
        set cronA [status $nodeA mm_epoch_cron_settled_keys]
        set cronB [status $nodeB mm_epoch_cron_settled_keys]
        for {set i 0} {$i < 100} {incr i} {
            set kv {}
            for {set j 0} {$j < 50} {incr j} { lappend kv ep:unit:$i:$j $j }
            $nodeA mset {*}$kv
            $nodeA hset ep:unit:h:$i f $i
            $nodeA rpush ep:unit:l:[expr {$i % 10}] $i
        }
        wait_for_condition 100 100 {
            [$nodeA debug digest] eq [$nodeB debug digest]
        } else {
            fail "B did not get the writes of A"
        }
        assert_lessthan [expr {[status $nodeB mm_epoch_cron_settled_keys] - $cronB}] 10
        assert_lessthan [expr {[status $nodeA mm_epoch_cron_settled_keys] - $cronA}] 10
        foreach r [list $nodeA $nodeB] {
            assert_equal 0 [status $r mm_epoch_mismatches]
            assert_equal OK [$r debug mm-digest-check]
        }
    }
}
}

# The settle of a key that the execution unit added takes the sum of its changes as its term. Before, each new key of an
# MSET got a walk of its value at the end of the command (mm_epoch_walks), on the node of the client and on the peer
# that applies the frame: a pipeline of 200 MSET of 10 new keys of 1 KB walked 2000 values a second time on each node.
start_server [list tags {"repl external:skip"} overrides $mm_epoch_new] {
start_server [list overrides $mm_epoch_new] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]

    test {MM epoch: the settle of the new keys of a pipeline of MSET does not walk their values} {
        $nodeA replicaof add [srv 0 host] [srv 0 port]
        $nodeB replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > 2 && [status $nodeB mm_epoch_compared] > 2
        } else {
            fail "the nodes do not compare epochs"
        }
        set walksA [status $nodeA mm_epoch_walks]
        set walksB [status $nodeB mm_epoch_walks]
        set value [string repeat v 1024]
        set rd [valkey_deferring_client -1]
        for {set i 0} {$i < 200} {incr i} {
            set kv {}
            for {set j 0} {$j < 10} {incr j} { lappend kv ep:pipe:$i:$j $value }
            $rd mset {*}$kv
        }
        for {set i 0} {$i < 200} {incr i} { assert_equal OK [$rd read] }
        $rd close
        wait_for_condition 100 100 {
            [$nodeA debug digest] eq [$nodeB debug digest]
        } else {
            fail "B did not get the writes of A"
        }
        assert_lessthan [expr {[status $nodeA mm_epoch_walks] - $walksA}] 100
        assert_lessthan [expr {[status $nodeB mm_epoch_walks] - $walksB}] 100
        foreach r [list $nodeA $nodeB] {
            assert_equal 0 [status $r mm_epoch_mismatches]
            assert_equal OK [$r debug mm-digest-check]
        }
    }
}
}

# A load makes the epoch terms not valid up to the end of the walk that computes them again (in the next serverCron).
# A write between the load and the walk is in no exclusion of an epoch: element writes of the last second of an epoch
# to keys with an old key clock (a counter, a set, a list, a hash) must not be in the cut of that epoch on A, as on B,
# which excludes the keys. One pipeline: the load, a sleep up to just after the start of the next second, and the
# writes, with no serverCron between them. The first valid epoch of A is the next one whose last second starts after
# the walk.
start_server [list tags {"repl external:skip"} overrides $mm_epoch_new] {
start_server [list overrides $mm_epoch_new] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]

    test {MM epoch: after a load the first valid epoch starts after the walk of the terms, so the writes before the walk give no mismatch} {
        $nodeA replicaof add [srv 0 host] [srv 0 port]
        $nodeB replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > 2 && [status $nodeB mm_epoch_compared] > 2
        } else {
            fail "the nodes do not compare epochs"
        }
        $nodeA incr ep:reload:c
        $nodeA sadd ep:reload:s a
        $nodeA rpush ep:reload:l a
        $nodeA hset ep:reload:h f0 v0
        wait_for_condition 100 50 {
            [$nodeB hget ep:reload:h f0] eq {v0}
        } else {
            fail "B did not get the keys of A"
        }
        after 2500
        set rebuilds [status $nodeA mm_epoch_rebuilds]
        set rd [valkey_deferring_client -1]
        set now [clock milliseconds]
        set ms [expr {$now % 1000}]
        set last [expr {$now / 1000 + 4}]
        set sleep [format %.3f [expr {(1000 - $ms + 30) / 1000.0}]]
        set cmds [format_command debug reload][format_command debug sleep $sleep][format_command incr ep:reload:c]
        append cmds [format_command sadd ep:reload:s b][format_command rpush ep:reload:l b][format_command hset ep:reload:h f1 v1]
        $rd write $cmds
        $rd flush
        assert_equal {OK OK 2 1 2 1} [list [$rd read] [$rd read] [$rd read] [$rd read] [$rd read] [$rd read]]
        $rd close
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_rebuilds] > $rebuilds && [mm_epoch_min_compared $nodeA] >= $last &&
            [mm_epoch_min_compared $nodeB] >= $last
        } else {
            fail "the nodes do not compare epochs after the load: [mm_epoch_counters [list $nodeA $nodeB]]"
        }
        assert_equal [$nodeA debug digest] [$nodeB debug digest]
        foreach r [list $nodeA $nodeB] {
            assert_equal 0 [status $r mm_epoch_mismatches] "[mm_epoch_counters [list $nodeA $nodeB]]"
            assert_equal OK [$r debug mm-digest-check]
        }
    }
}
}

# A list with a TTL is in the epoch digest with its elements, as other keys with a TTL (the MM digest leaves out the
# content of a key with a TTL). An LSET keeps the key clock of the list, so the elements are the only difference when
# an LSET is lost on one node.
start_server [list tags {"repl external:skip"} overrides [concat $mm_epoch_new {mm-divergence-confirm-time 2}]] {
start_server [list overrides [concat $mm_epoch_new {mm-divergence-confirm-time 2}]] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set nodes [list $nodeA $nodeB]

    test {MM epoch: lists with a TTL are in the epoch digest: equal lists match, a lost LSET on one node is confirmed and repaired} {
        $nodeA replicaof add [srv 0 host] [srv 0 port]
        $nodeB replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > 2 && [status $nodeB mm_epoch_compared] > 2
        } else {
            fail "the nodes do not compare epochs"
        }
        set mismatches {}
        set compared {}
        foreach r $nodes {
            lappend mismatches [status $r mm_epoch_mismatches]
            lappend compared [status $r mm_epoch_compared]
        }
        # Equal lists with a TTL under list writes, TTL changes and expires on both nodes give no mismatch.
        set at [expr {[clock milliseconds] + 3600000}]
        $nodeA rpush ep:ttll a b c d e
        $nodeA pexpireat ep:ttll $at
        set end [expr {[clock milliseconds] + 5000}]
        set i 0
        while {[clock milliseconds] < $end} {
            set r [lindex $nodes [expr {$i % 2}]]
            set k [expr {$i % 10}]
            $r rpush ep:ttll:$k $i
            if {$i % 3 == 0} { $r lset ep:ttll:$k 0 s$i }
            if {$i % 4 == 0} { $r pexpireat ep:ttll:$k $at }
            if {$i % 7 == 0} { $r persist ep:ttll:$k }
            if {$i % 9 == 0} { $r lpop ep:ttll:$k }
            if {$i % 11 == 0} { $r rpush ep:ttll:x:$i a b; $r pexpire ep:ttll:x:$i 300 }
            incr i
            after 10
        }
        after 2000
        foreach r $nodes m $mismatches c $compared {
            assert_equal $m [status $r mm_epoch_mismatches]
            assert_morethan [status $r mm_epoch_compared] [expr {$c + 4}]
            assert_equal ok [status $r mm_status]
            assert_equal OK [$r debug mm-digest-check]
        }
        assert_equal {a b c d e} [$nodeB lrange ep:ttll 0 -1]
        assert_equal $at [$nodeB pexpiretime ep:ttll]
        # An LSET on B that goes to no peer (a script with REPL_NONE): the key clocks and the TTLs stay equal, only the
        # elements differ. The epoch check confirms the difference on both nodes.
        $nodeB eval {server.set_repl(server.REPL_NONE) return server.call('lset', KEYS[1], 2, 'X')} 1 ep:ttll
        assert_equal {a b c d e} [$nodeA lrange ep:ttll 0 -1]
        assert_equal {a b X d e} [$nodeB lrange ep:ttll 0 -1]
        set start [clock milliseconds]
        wait_for_condition 200 100 {
            [llength [mm_epoch_diverged_origins $nodeA]] == 1 && [llength [mm_epoch_diverged_origins $nodeB]] == 1
        } else {
            fail "the epoch check did not confirm the difference of the list with a TTL: [mm_epoch_counters $nodes]"
        }
        assert_lessthan [expr {[clock milliseconds] - $start}] 12000
        foreach r $nodes m $mismatches {
            assert_morethan [status $r mm_epoch_mismatches] $m
            assert_equal OK [$r debug mm-digest-check]
        }
        # The repair makes the lists equal again.
        foreach r $nodes { test_config_set $r mm-divergence-repair yes }
        wait_for_condition 200 100 {
            [$nodeA lrange ep:ttll 0 -1] eq [$nodeB lrange ep:ttll 0 -1] && [mm_epoch_all_status $nodes ok] &&
            [status $nodeA mm_merge_in_progress] == 0 && [status $nodeB mm_merge_in_progress] == 0
        } else {
            fail "the repair did not make the lists equal: A=[$nodeA lrange ep:ttll 0 -1] B=[$nodeB lrange ep:ttll 0 -1]; [mm_epoch_counters $nodes]"
        }
        assert_morethan [expr {[status $nodeA mm_divergence_repairs] + [status $nodeB mm_divergence_repairs]}] 0
        assert_equal $at [$nodeA pexpiretime ep:ttll]
        assert_equal $at [$nodeB pexpiretime ep:ttll]
    }
}
}

# A retired origin ID (the old ID of a node that restarts without its data) keeps a record in the link state for one
# hour or longer. It is not a member and has no edges, so the epochs close and the nodes compare them in that time.
start_server [list tags {"repl external:skip"} overrides $mm_epoch_new] {
start_server [list overrides $mm_epoch_new] {
    set nodeA [srv -1 client]
    set A_addr [list [srv -1 host] [srv -1 port]]
    set B_addr [list [srv 0 host] [srv 0 port]]

    test {MM epoch: the nodes close and compare epochs under writes while the link state has a retired origin ID} {
        set nodeB [srv 0 client]
        $nodeA replicaof add {*}$B_addr
        $nodeB replicaof add {*}$A_addr
        wait_for_condition 100 100 {
            [status $nodeA mm_epoch_compared] > 2 && [status $nodeB mm_epoch_compared] > 2
        } else {
            fail "the nodes do not compare epochs: [$nodeA info multimaster]"
        }
        set old [status $nodeB mm_origin_id]
        catch {exec kill -9 [srv 0 pid]}
        restart_server 0 true false
        set nodeB [srv 0 client]
        assert_not_equal $old [status $nodeB mm_origin_id]
        $nodeB replicaof add {*}$A_addr
        set nodes [list $nodeA $nodeB]
        wait_for_condition 100 100 {
            [status $nodeA mm_lsdb_stable] == 1 && [status $nodeB mm_lsdb_stable] == 1 &&
            [status $nodeA mm_lsdb_members] == 2 && [status $nodeB mm_lsdb_members] == 2 &&
            [status $nodeA mm_lsdb_retired] == 1 && [status $nodeB mm_lsdb_retired] == 1
        } else {
            fail "the old origin ID was not retired: [lmap n $nodes {list [status $n mm_lsdb_stable] [status $n mm_lsdb_members] [status $n mm_lsdb_records] [status $n mm_lsdb_retired]}]"
        }
        set closed [lmap n $nodes {status $n mm_epoch_closed}]
        set compared [lmap n $nodes {status $n mm_epoch_compared}]
        set end [expr {[clock milliseconds] + 15000}]
        set moved 0
        while {!$moved && [clock milliseconds] < $end} {
            mm_epoch_writes $nodes 20
            after 10
            set moved 1
            foreach n $nodes c $closed m $compared {
                if {[status $n mm_epoch_closed] < $c + 3 || [status $n mm_epoch_compared] < $m + 3} { set moved 0 }
            }
        }
        if {!$moved} {
            fail "no epoch closes while the old origin ID is retired: closed $closed -> [lmap n $nodes {status $n mm_epoch_closed}], compared $compared -> [lmap n $nodes {status $n mm_epoch_compared}], invalid [lmap n $nodes {status $n mm_epoch_invalid}]"
        }
        foreach n $nodes {
            assert_equal 1 [status $n mm_lsdb_retired]
            assert_equal 0 [status $n mm_epoch_mismatches]
            assert_equal ok [status $n mm_status]
        }
    }
}
}
