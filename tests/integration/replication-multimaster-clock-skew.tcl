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
}
}
