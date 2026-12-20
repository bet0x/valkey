if {![mm_net_supported]} {
    puts "Skip replication-multimaster-partition: the loopback addresses 127.0.0.2 and higher are not available."
    return
}

set mm_part_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-backlog-size 16384}

start_server [list tags {"repl external:skip"} overrides $mm_part_overrides] {
start_server [list overrides $mm_part_overrides] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set net [mm_net_setup {-1 0}]

    test {MM partition: setup of two nodes, each the primary of the other, through the proxies} {
        $nodeA replicaof add {*}[mm_net_addr $net 1]
        $nodeB replicaof add {*}[mm_net_addr $net 0]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [status $nodeA active_upstream_runtime_links] == 1 && [status $nodeB active_upstream_runtime_links] == 1
        } else {
            fail "the nodes did not connect through the proxies"
        }
        $nodeA set mm:part:initA a
        $nodeB set mm:part:initB b
        wait_for_digest_match [list $nodeA $nodeB]
        mm_net_assert_via_proxy $net
        assert_morethan [mm_net_links $net 0 1] 0
        assert_morethan [mm_net_links $net 1 0] 0
    }

    test {MM partition: writes on both sides overflow the backlog, and after the heal no key is lost (D1)} {
        set full_before [expr {[status $nodeA sync_full] + [status $nodeB sync_full]}]
        mm_net_cut $net {0} {1} reject
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {down} && [status $nodeB master_link_status] eq {down}
        } else {
            fail "the links did not go down"
        }
        set pad [string repeat x 500]
        for {set i 0} {$i < 150} {incr i} {
            $nodeA set mm:part:a:$i $pad
            $nodeB set mm:part:b:$i $pad
        }
        assert_morethan [status $nodeA master_repl_offset] 16384
        assert_morethan [status $nodeB master_repl_offset] 16384

        mm_net_heal $net
        wait_for_condition 200 100 {
            [$nodeA dbsize] == 302 && [$nodeB dbsize] == 302
        } else {
            fail "keys were lost after the heal: A=[$nodeA dbsize] B=[$nodeB dbsize]"
        }
        wait_for_digest_match [list $nodeA $nodeB]
        assert_morethan [expr {[status $nodeA sync_full] + [status $nodeB sync_full]}] $full_before
        mm_net_assert_via_proxy $net
    }

    test {MM partition: a silent partition (the data stops, the links stay open) converges after the heal} {
        mm_net_cut $net {0} {1} drop
        for {set i 0} {$i < 50} {incr i} {
            $nodeA set mm:part:silent:$i a
            $nodeB set mm:part:silent:$i b
            $nodeA incr mm:part:counter
            $nodeB incr mm:part:counter
        }
        $nodeA set mm:part:silent:onlyA a
        after 500
        assert_equal 0 [$nodeB exists mm:part:silent:onlyA]
        mm_net_heal $net
        wait_for_digest_match [list $nodeA $nodeB] 200 100
        assert_equal 354 [$nodeA dbsize]
        assert_equal a [$nodeB get mm:part:silent:onlyA]
        mm_net_assert_via_proxy $net
    }

    mm_net_stop $net
}
}

start_server [list tags {"repl external:skip"} overrides $mm_part_overrides] {
start_server [list overrides $mm_part_overrides] {
start_server [list overrides $mm_part_overrides] {
    set nodes [list [srv -2 client] [srv -1 client] [srv 0 client]]
    lassign $nodes nodeA nodeB nodeC
    set net [mm_net_setup {-2 -1 0}]

    test {MM partition: A is cut from B and C in a 3-node mesh, B and C continue, and all converge after the heal} {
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
        mm_net_assert_via_proxy $net

        mm_net_cut $net {0} {1 2} reject
        wait_for_condition 100 100 {
            [mm_net_links $net 1 0] == 0 && [mm_net_links $net 2 0] == 0 &&
            [mm_net_links $net 0 1] == 0 && [mm_net_links $net 0 2] == 0
        } else {
            fail "links between A and the other nodes are still open"
        }
        for {set i 0} {$i < 100} {incr i} {
            $nodeA set mm:part3:a:$i a
            $nodeB set mm:part3:b:$i b
            $nodeC set mm:part3:c:$i c
        }
        $nodeA set mm:part3:shared fromA
        after 10
        $nodeB set mm:part3:shared fromB
        wait_for_condition 100 100 {
            [$nodeB dbsize] == 201 && [$nodeC dbsize] == 201
        } else {
            fail "B and C did not converge during the partition: B=[$nodeB dbsize] C=[$nodeC dbsize]"
        }
        assert_equal 101 [$nodeA dbsize]

        mm_net_heal $net
        wait_for_condition 200 100 {
            [$nodeA dbsize] == 301 && [$nodeB dbsize] == 301 && [$nodeC dbsize] == 301
        } else {
            fail "the nodes did not converge after the heal: A=[$nodeA dbsize] B=[$nodeB dbsize] C=[$nodeC dbsize]"
        }
        wait_for_digest_match $nodes
        foreach n $nodes { assert_equal fromB [$n get mm:part3:shared] }
        mm_net_assert_via_proxy $net
    }

    mm_net_stop $net
}
}
}

# A frame that comes on a peer link after a partition can find a key whose TTL ended during the partition and that no
# command read (active expire is off). The key expires before an old DEL or a type conflict of the frame changes it,
# as for a command of the frame: each node then deletes it (MMEXPIRED), and no node keeps a part of it.
start_server [list tags {"repl external:skip"} overrides $mm_part_overrides] {
start_server [list overrides $mm_part_overrides] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set net [mm_net_setup {-1 0}]
    foreach n [list $nodeA $nodeB] {
        $n config set multi-master-flow-control no
        $n debug set-active-expire 0
    }
    $nodeA replicaof add {*}[mm_net_addr $net 1]
    $nodeB replicaof add {*}[mm_net_addr $net 0]
    wait_for_condition 100 100 {
        [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
        [status $nodeA active_upstream_runtime_links] == 1 && [status $nodeB active_upstream_runtime_links] == 1
    } else {
        fail "the nodes did not connect through the proxies"
    }

    proc mm_part_expired_both {nodeA nodeB} {
        wait_for_condition 100 100 {
            [$nodeA dbsize] == 0 && [$nodeB dbsize] == 0
        } else {
            fail "a node keeps an expired key: A=[$nodeA dbsize] B=[$nodeB dbsize]"
        }
        wait_for_digest_match [list $nodeA $nodeB]
    }

    test {MM partition: an old DEL of a hash whose TTL ended during the partition expires the key first} {
        $nodeA hset mm:ptl:del f a
        wait_for_digest_match [list $nodeA $nodeB]
        mm_net_cut $net {0} {1} drop
        $nodeA del mm:ptl:del
        after 5
        $nodeB hset mm:ptl:del g b
        $nodeB pexpire mm:ptl:del 300
        after 500
        mm_net_heal $net
        mm_part_expired_both $nodeA $nodeB
    }

    test {MM partition: a type conflict with a key whose TTL ended during the partition expires the key first} {
        mm_net_cut $net {0} {1} drop
        $nodeB sadd mm:ptl:type m
        $nodeB pexpire mm:ptl:type 300
        after 5
        $nodeA hset mm:ptl:type f v
        after 500
        mm_net_heal $net
        mm_part_expired_both $nodeA $nodeB
    }

    # B gets a clock 5 s after the wall time (a frame of a peer with that clock), so its PEXPIRE is a TTL write with a
    # clock after its TTL: in clock order it deletes the key at its clock, and a replayed write holds that expire. The
    # old RESTORE of A then comes on the real link after the TTL ended. The replay path sees the key expired, as the
    # active expire would leave it; the view of a primary link (the key is there) kept the newer field of B.
    test {MM partition: an old full write of a hash with a held expire whose TTL ended during the partition sees the key expired} {
        set k mm:ptl:held
        $nodeA hset $k f 1
        $nodeA hset mm:ptl:src r 1
        set payload [$nodeA dump mm:ptl:src]
        $nodeA del mm:ptl:src
        wait_for_digest_match [list $nodeA $nodeB]
        mm_net_cut $net {0} {1} drop
        $nodeA restore $k 0 $payload replace
        after 5
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        $peer rreplay [format %040d 262] 9 1 [expr {[clock microseconds] + 5000000}] SET mm:ptl:ahead 1
        $peer close
        $nodeB hset $k g 2
        $nodeB pexpire $k 300
        after 500
        mm_net_heal $net
        wait_for_condition 100 100 {
            [$nodeA exists $k] == 0 && [$nodeB exists $k] == 0
        } else {
            fail "a node keeps the key: A=[$nodeA hgetall $k] B=[$nodeB hgetall $k]"
        }
        $nodeB del mm:ptl:ahead
        wait_for_digest_match [list $nodeA $nodeB]
    }

    mm_net_stop $net
}
}
