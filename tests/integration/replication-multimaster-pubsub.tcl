# Pub/Sub in a multi-master mesh (MMPUBLISH): a message that a client publishes on a node reaches the subscribers of
# each node of the mesh and of the plain replicas once. A command without the WRITE flag (PFCOUNT) goes only to the
# plain replicas, and no command writes a warning to the log.

# Read n messages of a deferring subscriber and return their payloads, sorted.
proc mm_ps_read {client n} {
    set out {}
    for {set i 0} {$i < $n} {incr i} {
        lappend out [lindex [$client read] end]
    }
    lsort $out
}

# Wait until the node published at least n messages of other nodes (mm_publish_received), so that a read of a
# subscriber of the node does not block.
proc mm_ps_wait {node n} {
    wait_for_condition 50 100 {
        [status $node mm_publish_received] >= $n
    } else {
        fail "the node published [status $node mm_publish_received] messages of other nodes, not $n"
    }
}

# After the messages of a test: wait for late copies, publish a marker on the publisher, and check that the next
# message of each subscriber is the marker (a copy of an earlier message would come before it). pairs: a node and a
# subscriber of the node, for each subscriber.
proc mm_ps_no_copy {publisher pairs channel marker {sharded 0}} {
    after 500
    set before {}
    foreach {n s} $pairs {lappend before [status $n mm_publish_received]}
    if {$sharded} {
        $publisher spublish $channel $marker
    } else {
        $publisher publish $channel $marker
    }
    foreach {n s} $pairs b $before {
        if {$n ne $publisher} {mm_ps_wait $n [expr {$b + 1}]}
        assert_equal $marker [lindex [$s read] end]
    }
}

proc mm_ps_link_up {r} {
    expr {[status $r master_link_status] eq {up} && [status $r master_sync_in_progress] == 0}
}

# Make a mesh of the servers -1 and 0, and wait for both links.
proc mm_ps_pair {} {
    foreach i {-1 0} {
        [srv $i client] config set active-replica yes
        [srv $i client] config set multi-master yes
        [srv $i client] config set replica-read-only no
    }
    [srv -1 client] replicaof add [srv 0 host] [srv 0 port]
    [srv 0 client] replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [mm_ps_link_up [srv -1 client]] && [mm_ps_link_up [srv 0 client]]
    } else {
        fail "the links did not come up"
    }
}

start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    set nodeA [srv -3 client]
    set nodeB [srv -2 client]
    set nodeC [srv -1 client]
    set replica [srv 0 client]
    set mesh [list $nodeA $nodeB $nodeC]
    set idx [list -3 -2 -1]
    foreach n $mesh {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
    }
    foreach i $idx {
        foreach j $idx {
            if {$i != $j} {[srv $i client] replicaof add [srv $j host] [srv $j port]}
        }
    }
    wait_for_condition 100 100 {
        [mm_ps_link_up $nodeA] && [mm_ps_link_up $nodeB] && [mm_ps_link_up $nodeC] &&
        [status $nodeA mm_mesh_closed] == 1 && [status $nodeB mm_mesh_closed] == 1 &&
        [status $nodeC mm_mesh_closed] == 1
    } else {
        fail "the mesh did not form"
    }
    $replica replicaof [srv -3 host] [srv -3 port]
    wait_for_condition 100 100 {
        [mm_ps_link_up $replica]
    } else {
        fail "the plain replica did not sync"
    }

    test {MM pubsub: a message published on any node reaches each node of the mesh and the plain replica once} {
        set subs {}
        set psubs {}
        set ssubs {}
        foreach i {-3 -2 -1 0} {
            set s [valkey_deferring_client $i]
            subscribe $s {ch}
            lappend subs [srv $i client] $s
            set p [valkey_deferring_client $i]
            psubscribe $p {pat:*}
            lappend psubs [srv $i client] $p
            set h [valkey_deferring_client $i]
            ssubscribe $h {sch}
            lappend ssubs [srv $i client] $h
        }
        assert_equal 1 [$nodeA publish ch a1]
        assert_equal 1 [$nodeB publish ch b1]
        assert_equal 1 [$nodeC publish ch c1]
        $nodeB publish pat:x px
        $nodeA spublish sch s1
        $nodeC spublish sch s2
        $nodeB multi
        $nodeB publish ch b2
        $nodeB set mm:ps:k v
        $nodeB exec
        $nodeC eval {server.call('publish', 'ch', 'c2')} 0
        mm_ps_wait $nodeA 6
        mm_ps_wait $nodeB 5
        mm_ps_wait $nodeC 5
        mm_ps_wait $replica 8
        foreach {n s} $subs {
            assert_equal {a1 b1 b2 c1 c2} [mm_ps_read $s 5]
        }
        foreach {n p} $psubs {
            assert_equal {px} [mm_ps_read $p 1]
        }
        foreach {n h} $ssubs {
            assert_equal {s1 s2} [mm_ps_read $h 2]
        }
        mm_ps_no_copy $nodeB $subs ch end
        mm_ps_no_copy $nodeC $psubs pat:end end
        mm_ps_no_copy $nodeA $ssubs sch end 1
        foreach {n c} [concat $subs $psubs $ssubs] {$c close}
        assert_equal 3 [status $nodeA mm_publish_sent]
        assert_equal 4 [status $nodeB mm_publish_sent]
        assert_equal 4 [status $nodeC mm_publish_sent]
        assert_equal 11 [status $replica mm_publish_received]
        foreach n $mesh {
            assert_equal 11 [status $n mm_publish_copies]
        }
        foreach i {-3 -2 -1 0} {
            assert_equal 0 [count_log_message $i "Skipping upstream RREPLAY"]
        }
    }

    test {MM pubsub: PFCOUNT updates the cache of the plain replica, not of the peers, and writes no warning} {
        $nodeA pfadd mm:ps:hll a b c
        wait_for_condition 100 100 {
            [$replica exists mm:ps:hll] && [$nodeB exists mm:ps:hll] && [$nodeC exists mm:ps:hll]
        } else {
            fail "the HyperLogLog did not replicate"
        }
        set before [$nodeB getrange mm:ps:hll 0 15]
        binary scan [string index $before 15] cu flag
        assert {$flag & 0x80}
        assert_equal 3 [$nodeA pfcount mm:ps:hll]
        wait_for_condition 100 100 {
            [$replica getrange mm:ps:hll 0 15] eq [$nodeA getrange mm:ps:hll 0 15]
        } else {
            fail "the plain replica did not get the cache of PFCOUNT"
        }
        $nodeA set mm:ps:after 1
        wait_for_condition 100 100 {
            [$nodeB get mm:ps:after] eq {1} && [$nodeC get mm:ps:after] eq {1}
        } else {
            fail "the peers did not get the write after PFCOUNT"
        }
        assert_equal $before [$nodeB getrange mm:ps:hll 0 15]
        assert_equal $before [$nodeC getrange mm:ps:hll 0 15]
        foreach i {-3 -2 -1 0} {
            assert_equal 0 [count_log_message $i "Skipping upstream RREPLAY"]
        }
    }

    test {MM pubsub: a node relays a message of its primary to an upstream that has no link to the origin} {
        $replica replicaof no one
        foreach n $mesh {$n replicaof no one}
        $nodeB replicaof add [srv -3 host] [srv -3 port]
        wait_for_condition 100 100 {
            [mm_ps_link_up $nodeB]
        } else {
            fail "B did not connect to A"
        }
        $nodeB replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $nodeB mm_lsdb_stable] == 1 && [status $nodeB mm_lsdb_members] == 3
        } else {
            fail "the link state of B did not become stable with A, B and C"
        }
        assert_equal 0 [status $nodeB mm_mesh_closed]
        set subs {}
        foreach i {-3 -2 -1} {
            set s [valkey_deferring_client $i]
            subscribe $s {line}
            lappend subs [srv $i client] $s
        }
        set ra [status $nodeA mm_publish_received]
        set rb [status $nodeB mm_publish_received]
        set rc [status $nodeC mm_publish_received]
        $nodeA publish line fromA
        $nodeB publish line fromB
        mm_ps_wait $nodeA [expr {$ra + 1}]
        mm_ps_wait $nodeB [expr {$rb + 1}]
        mm_ps_wait $nodeC [expr {$rc + 2}]
        foreach {n s} $subs {
            assert_equal {fromA fromB} [mm_ps_read $s 2]
        }
        mm_ps_no_copy $nodeA $subs line end
        foreach {n s} $subs {$s close}
    }

    test {MM pubsub: on a line, a node relays a message only on the tree of its origin} {
        foreach n $mesh {$n replicaof no one}
        $nodeA replicaof add [srv -2 host] [srv -2 port]
        $nodeB replicaof add [srv -3 host] [srv -3 port]
        $nodeB replicaof add [srv -1 host] [srv -1 port]
        $nodeC replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {
            [mm_ps_link_up $nodeA] && [mm_ps_link_up $nodeB] && [mm_ps_link_up $nodeC] &&
            [status $nodeA mm_lsdb_stable] == 1 && [status $nodeA mm_lsdb_members] == 3 &&
            [status $nodeB mm_lsdb_stable] == 1 && [status $nodeB mm_lsdb_members] == 3 &&
            [status $nodeC mm_lsdb_stable] == 1 && [status $nodeC mm_lsdb_members] == 3
        } else {
            fail "the line A-B-C did not become stable"
        }
        assert_equal 0 [status $nodeB mm_mesh_closed]
        set ra [status $nodeA mm_publish_received]
        set rc [status $nodeC mm_publish_received]
        set ca [status $nodeA mm_publish_copies]
        set cc [status $nodeC mm_publish_copies]
        $nodeA publish tree fromA
        $nodeC publish tree fromC
        mm_ps_wait $nodeA [expr {$ra + 1}]
        mm_ps_wait $nodeC [expr {$rc + 1}]
        after 500
        assert_equal [expr {$ca + 1}] [status $nodeA mm_publish_copies]
        assert_equal [expr {$cc + 1}] [status $nodeC mm_publish_copies]
    }
}
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0 rename-command {MMPUBLISH MMPUBLISHX}}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    set old [srv -1 client]
    set node [srv 0 client]
    foreach n [list $old $node] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
    }

    test {MM pubsub: an upstream without MMPUBLISH is logged once and still gets the writes} {
        $node replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [mm_ps_link_up $node]
        } else {
            fail "the link did not come up"
        }
        set s [valkey_deferring_client 0]
        subscribe $s {ch}
        $node publish ch m1
        $node publish ch m2
        $node publish ch m3
        assert_equal {m1 m2 m3} [mm_ps_read $s 3]
        $s close
        $node set mm:ps:old v
        wait_for_condition 100 100 {
            [$old get mm:ps:old] eq {v}
        } else {
            fail "the upstream did not get the write"
        }
        wait_for_log_messages 0 {"*does not support MMPUBLISH*"} 0 100 100
        assert_equal 1 [count_log_message 0 "does not support MMPUBLISH"]
        assert_equal up [status $node master_link_status]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    test {MM pubsub: the messages of a node after its restart reach the peers} {
        mm_ps_pair
        set s [valkey_deferring_client 0]
        subscribe $s {ch}
        for {set i 0} {$i < 5} {incr i} {[srv -1 client] publish ch before$i}
        mm_ps_wait [srv 0 client] 5
        assert_equal {before0 before1 before2 before3 before4} [mm_ps_read $s 5]
        set id [status [srv -1 client] mm_origin_id]
        [srv -1 client] config rewrite
        [srv -1 client] save
        restart_server -1 true false
        assert_equal $id [status [srv -1 client] mm_origin_id]
        mm_ps_pair
        for {set i 0} {$i < 3} {incr i} {[srv -1 client] publish ch after$i}
        mm_ps_wait [srv 0 client] 8
        assert_equal {after0 after1 after2} [mm_ps_read $s 3]
        mm_ps_no_copy [srv -1 client] [list [srv 0 client] $s] ch end
        $s close
    }
}
}
