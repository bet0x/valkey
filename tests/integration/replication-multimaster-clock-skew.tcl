if {[mm_skew_shim] eq ""} {
    puts "Skip replication-multimaster-clock-skew: the clock skew shim is not available."
    return
}

set mm_skew_file [file normalize [tmpfile mm_skew]]
set mm_skew_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}

start_server [list tags {"repl external:skip"} overrides $mm_skew_overrides] {
start_server_with_clock_skew $mm_skew_file [list overrides $mm_skew_overrides] {
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeB [srv 0 client]
    set nodeB_host [srv 0 host]
    set nodeB_port [srv 0 port]

    test {MM clock skew: setup of two nodes, each the primary of the other, B with the shim} {
        mm_skew_set $mm_skew_file 0
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        set a [$nodeA time]
        set b [$nodeB time]
        assert_lessthan [expr {abs([lindex $a 0] - [lindex $b 0])}] 2
    }

    foreach {name skew} {{2 s ahead} 2000000 {2 s behind} -2000000} {
        test "MM clock skew: B is $name, all writes converge and no frame is dropped" {
            mm_skew_set $mm_skew_file $skew
            set b_time [lindex [$nodeB time] 0]
            set a_time [lindex [$nodeA time] 0]
            assert_morethan_equal [expr {abs($b_time - $a_time)}] 1
            set ahead_before [status $nodeA mvcc_clock_ahead_frames]

            for {set i 0} {$i < 50} {incr i} {
                $nodeA set mm:skew:$skew:shared:$i a
                $nodeB set mm:skew:$skew:shared:$i b
                $nodeA set mm:skew:$skew:a:$i a
                $nodeB set mm:skew:$skew:b:$i b
                $nodeA hset mm:skew:$skew:h fa$i a
                $nodeB hset mm:skew:$skew:h fb$i b
            }
            wait_for_digest_match [list $nodeA $nodeB]
            foreach n [list $nodeA $nodeB] {
                assert_equal 50 [llength [$n keys mm:skew:$skew:a:*]]
                assert_equal 50 [llength [$n keys mm:skew:$skew:b:*]]
                assert_equal 100 [$n hlen mm:skew:$skew:h]
            }
            if {$skew > 0} {
                assert_morethan [status $nodeA mvcc_clock_ahead_frames] $ahead_before
            }
            mm_skew_set $mm_skew_file 0
        }
    }

    test {MM clock skew: the clock of B steps back 2 s, its MVCC clock does not go back, and a later write still wins} {
        mm_skew_set $mm_skew_file 0
        $nodeA set mm:skew:step a
        wait_for_condition 100 50 {
            [$nodeB get mm:skew:step] eq {a}
        } else {
            fail "B did not get the write of A"
        }
        set clock_before [status $nodeB mvcc_clock]
        mm_skew_set $mm_skew_file -2000000
        $nodeB set mm:skew:step b
        assert_morethan [status $nodeB mvcc_clock] $clock_before
        wait_for_condition 100 50 {
            [$nodeA get mm:skew:step] eq {b}
        } else {
            fail "the later write of B lost after its clock stepped back: A=[$nodeA get mm:skew:step]"
        }
        wait_for_digest_match [list $nodeA $nodeB]
        mm_skew_set $mm_skew_file 0
    }

    test {MM clock skew check: with one peer the median is the middle of the two clocks, so both nodes refuse local writes} {
        foreach n [list $nodeA $nodeB] { $n config set mm-max-clock-skew 1000 }
        mm_skew_set $mm_skew_file 3000000
        wait_for_condition 150 100 {
            [status $nodeA mm_clock_skew_refusing] == 1 && [status $nodeB mm_clock_skew_refusing] == 1
        } else {
            fail "A=[status $nodeA mm_clock_skew_us] us B=[status $nodeB mm_clock_skew_us] us"
        }
        assert_morethan [status $nodeB mm_clock_skew_us] 1000000
        assert_lessthan [status $nodeA mm_clock_skew_us] -1000000
        assert_error {MMCLOCKSKEW*behind*} {$nodeA set mm:cs2 x}
        assert_error {MMCLOCKSKEW*ahead of*} {$nodeB set mm:cs2 x}
        mm_skew_set $mm_skew_file 0
        wait_for_condition 150 100 {
            [status $nodeA mm_clock_skew_refusing] == 0 && [status $nodeB mm_clock_skew_refusing] == 0
        } else {
            fail "the nodes still refuse local writes"
        }
        foreach n [list $nodeA $nodeB] { $n config set mm-max-clock-skew 0 }
    }
}
}

# The clock skew check (Q-19): A and C have the real clock, B has the shim. Each node is a primary of the other two.
set mm_skew_file3 [file normalize [tmpfile mm_skew3]]

# Return field of the master_N line of the upstream host:port of node r.
proc mm_upstream_field {r host port field} {
    foreach line [split [$r info multimaster] "\r\n"] {
        if {![regexp {^master_[0-9]+:(.*)$} $line -> fields]} continue
        set kv [dict create]
        foreach f [split $fields ,] {
            lassign [split $f =] k v
            dict set kv $k $v
        }
        if {[dict get $kv host] eq $host && [dict get $kv port] == $port} { return [dict get $kv $field] }
    }
    return {}
}

start_server [list tags {"repl external:skip"} overrides $mm_skew_overrides] {
start_server [list overrides $mm_skew_overrides] {
start_server_with_clock_skew $mm_skew_file3 [list overrides [concat $mm_skew_overrides {enable-module-command yes}]] {
    set nodes [list [srv -2 client] [srv -1 client] [srv 0 client]]
    lassign $nodes nodeA nodeC nodeB
    set addrs [list [list [srv -2 host] [srv -2 port]] [list [srv -1 host] [srv -1 port]] [list [srv 0 host] [srv 0 port]]]
    lassign [lindex $addrs 2] b_host b_port

    test {MM clock skew check: each node measures the wall clock of its peers} {
        mm_skew_set $mm_skew_file3 0
        foreach n $nodes self $addrs {
            foreach peer $addrs {
                if {$peer ne $self} { $n replicaof add {*}$peer }
            }
        }
        wait_for_condition 100 100 {
            [status $nodeA mm_clock_skew_peers] == 2 && [status $nodeB mm_clock_skew_peers] == 2 &&
            [status $nodeC mm_clock_skew_peers] == 2
        } else {
            fail "the nodes did not measure the clocks of their peers"
        }
        foreach n $nodes {
            assert_lessthan [expr {abs([status $n mm_clock_skew_us])}] 100000
            assert_equal 0 [status $n mm_clock_skew_refusing]
        }
        assert_morethan_equal [mm_upstream_field $nodeA $b_host $b_port clock_rtt_us] 0
        assert_lessthan [expr {abs([mm_upstream_field $nodeA $b_host $b_port clock_offset_us])}] 100000
    }

    test {MM clock skew check: only the node with a clock 3 s ahead has the skew, and with mm-max-clock-skew only it refuses local writes} {
        foreach n $nodes { $n config set mm-max-clock-skew 1000 }
        mm_skew_set $mm_skew_file3 3000000
        set rd [valkey_deferring_client 0]
        for {set i 0} {$i < 8} {incr i} { $rd debug sleep 0.25 }
        for {set i 0} {$i < 8} {incr i} { assert_equal OK [$rd read] }
        $rd close
        after 200
        assert_morethan [mm_upstream_field $nodeA $b_host $b_port clock_rtt_us] 100000
        assert_morethan [mm_upstream_field $nodeA $b_host $b_port clock_offset_us] 2500000
        for {set i 0} {$i < 20} {incr i} {
            assert_morethan [mm_upstream_field $nodeA $b_host $b_port clock_offset_us] 2500000
            after 100
        }
        wait_for_condition 30 100 {
            [status $nodeB mm_clock_skew_refusing] == 1
        } else {
            fail "B does not refuse local writes: skew [status $nodeB mm_clock_skew_us] us"
        }
        assert_morethan [status $nodeB mm_clock_skew_us] 2500000
        foreach n [list $nodeA $nodeC] {
            assert_lessthan [expr {abs([status $n mm_clock_skew_us])}] 100000
            assert_equal 0 [status $n mm_clock_skew_refusing]
        }
        assert_error {MMCLOCKSKEW*ahead of*} {$nodeB set mm:cs:b x}
        assert_error {MMCLOCKSKEW*} {$nodeB eval {return redis.call('set', KEYS[1], 'x')} 1 mm:cs:b}
        assert_error {MMCLOCKSKEW*} {$nodeB eval "#!lua\nreturn redis.call('set', KEYS\[1\], 'x')" 1 mm:cs:b}
        assert_error {MMCLOCKSKEW*} {$nodeB eval "#!lua\nreturn 1" 0}
        assert_equal 1 [$nodeB eval "#!lua flags=no-writes\nreturn 1" 0]
        $nodeB multi
        catch {$nodeB set mm:cs:b x} err
        assert_match {*MMCLOCKSKEW*} $err
        assert_error {EXECABORT*} {$nodeB exec}
        assert_equal {} [$nodeB get mm:cs:b]
        assert_morethan_equal [status $nodeB mm_clock_skew_refused_writes] 4
        set misc_module [file normalize tests/modules/misc.so]
        if {[file exists $misc_module]} {
            $nodeB module load $misc_module
            assert_error {MMCLOCKSKEW*} {$nodeB test.rm_call_flags S set mm:cs:b x}
            assert_equal {} [$nodeB get mm:cs:b]
        }
        verify_log_message 0 "*Local writes are refused until the clock is correct*" 0
        $nodeA set mm:cs:a fromA
        wait_for_condition 100 50 {
            [$nodeB get mm:cs:a] eq {fromA}
        } else {
            fail "B did not apply the frame of A"
        }
    }

    test {MM clock skew check: after the clock is correct, the node accepts local writes again} {
        mm_skew_set $mm_skew_file3 0
        wait_for_condition 150 100 {
            [status $nodeB mm_clock_skew_refusing] == 0
        } else {
            fail "B still refuses local writes: skew [status $nodeB mm_clock_skew_us] us"
        }
        $nodeB set mm:cs:b fromB
        wait_for_condition 100 50 {
            [$nodeA get mm:cs:b] eq {fromB} && [$nodeC get mm:cs:b] eq {fromB}
        } else {
            fail "the write of B did not reach A and C"
        }
        verify_log_message 0 "*Local writes are accepted again*" 0
    }

    test {MM clock skew check: without mm-max-clock-skew a skew is only logged} {
        foreach n $nodes { $n config set mm-max-clock-skew 0 }
        mm_skew_set $mm_skew_file3 -3000000
        wait_for_condition 150 100 {
            [status $nodeB mm_clock_skew_us] < -2500000
        } else {
            fail "B does not have the skew: [status $nodeB mm_clock_skew_us] us"
        }
        wait_for_log_messages 0 {"*behind the median clock of this node and its 2 peers. LWW gives wrong results*"} 0 100 100
        assert_equal 0 [status $nodeB mm_clock_skew_refusing]
        assert_equal OK [$nodeB set mm:cs:late x]
        mm_skew_set $mm_skew_file3 0
        wait_for_digest_match $nodes
    }

    test {MM clock skew check: replies that wait in a queue give no skew, a real skew larger than half of the round trip time stays} {
        mm_skew_set $mm_skew_file3 0
        wait_for_condition 150 100 {
            abs([status $nodeB mm_clock_skew_us]) < 100000
        } else {
            fail "B still has a skew: [status $nodeB mm_clock_skew_us] us"
        }
        foreach n $nodes { $n config set mm-max-clock-skew 1000 }
        set from [count_log_lines 0]
        $nodeB debug mm-wallclock-reply-delay 5000000
        for {set i 0} {$i < 140} {incr i} {
            foreach n $nodes {
                assert_equal 0 [status $n mm_clock_skew_refusing]
                assert_lessthan [expr {abs([status $n mm_clock_skew_us])}] 1000000
            }
            after 100
        }
        verify_no_log_message 0 "*the median clock of this node*" $from
        assert_equal OK [$nodeB set mm:cs:busy x]
        $nodeB debug mm-wallclock-reply-delay 1000000
        mm_skew_set $mm_skew_file3 3000000
        wait_for_condition 150 100 {
            [status $nodeB mm_clock_skew_refusing] == 1
        } else {
            fail "B does not refuse local writes: skew [status $nodeB mm_clock_skew_us] us"
        }
        assert_morethan [status $nodeB mm_clock_skew_us] 2000000
        $nodeB debug mm-wallclock-reply-delay 0
        mm_skew_set $mm_skew_file3 0
        wait_for_condition 150 100 {
            [status $nodeB mm_clock_skew_refusing] == 0
        } else {
            fail "B still refuses local writes: skew [status $nodeB mm_clock_skew_us] us"
        }
        foreach n $nodes { $n config set mm-max-clock-skew 0 }
    }
}
}
}
