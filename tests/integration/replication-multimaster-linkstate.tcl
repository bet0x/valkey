# Link state (REPLCONF mm-links): each node knows the links of all nodes and relays a frame of an origin only on the
# shortest-path tree of the origin. While the link state changes, the node floods.

proc mm_lsdb_stable_on {nodes members} {
    foreach n $nodes {
        if {[status $n mm_lsdb_stable] != 1 || [status $n mm_lsdb_members] != $members} {return 0}
    }
    set d [status [lindex $nodes 0] mm_lsdb_digest]
    foreach n $nodes {
        if {[status $n mm_lsdb_digest] ne $d} {return 0}
    }
    return 1
}

proc mm_count_keys {nodes pattern} {
    lmap n $nodes {llength [$n keys $pattern]}
}

proc mm_wait_keys {nodes pattern count} {
    wait_for_condition 100 100 {
        [lsort -unique [mm_count_keys $nodes $pattern]] eq $count
    } else {
        fail "not all nodes have $count keys $pattern: [lmap n $nodes {llength [$n keys $pattern]}]"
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
    set nodeC_host [srv 0 host]
    set nodeC_port [srv 0 port]
    set nodes [list $nodeA $nodeB $nodeC]

    foreach n $nodes {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM link state: a line A-B-C is stable and the stream of B carries the frames, so B relays nothing} {
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeB replicaof add $nodeA_host $nodeA_port
        $nodeB replicaof add $nodeC_host $nodeC_port
        $nodeC replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [status $nodeC master_link_status] eq {up}
        } else {
            fail "the line did not connect"
        }
        wait_for_condition 100 100 {
            [mm_lsdb_stable_on $nodes 3]
        } else {
            fail "the link state is not stable: [lmap n $nodes {list [status $n mm_lsdb_stable] [status $n mm_lsdb_members] [status $n mm_lsdb_digest]}]"
        }
        assert_equal 0 [status $nodeB mm_mesh_closed]
        set skipped [status $nodeB rreplay_relay_tree_skipped]
        for {set i 0} {$i < 50} {incr i} {
            $nodeA set ls:a:$i $i
            $nodeC set ls:c:$i $i
        }
        mm_wait_keys $nodes ls:a:* 50
        mm_wait_keys $nodes ls:c:* 50
        assert_morethan_equal [status $nodeB rreplay_relay_tree_skipped] [expr {$skipped + 100}]
        wait_for_condition 50 100 {
            [$nodeA debug digest] eq [$nodeB debug digest] && [$nodeB debug digest] eq [$nodeC debug digest]
        } else {
            fail "the datasets are not the same"
        }
    }

    test {MM link state: a frame that is stale at B still goes on to the other nodes, so all nodes processed the same frames} {
        set origin 7777777777777777777777777777777777777777
        set peer [valkey_deferring_client -1]
        foreach cmd [list {select 9} {replconf capa rreplay-peer} [list replconf uuid $origin] {replconf mm-boot 1}] {
            $peer {*}$cmd
            assert_equal OK [$peer read]
        }
        set stale [status $nodeB rreplay_stale_relayed]
        set ts [clock microseconds]
        $peer rreplay $origin 9 1 [expr {$ts + 1000}] SET ls:stale new
        assert_equal 1 [$peer read]
        $peer rreplay $origin 9 2 [expr {$ts + 1}] SET ls:stale old
        assert_equal 2 [$peer read]
        assert_equal [expr {$stale + 1}] [status $nodeB rreplay_stale_relayed]
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {$n get ls:stale}]] eq {new}
        } else {
            fail "the newer frame did not reach all nodes: [lmap n $nodes {$n get ls:stale}]"
        }
        wait_for_condition 100 100 {
            [status $nodeA mm_applied_digest] eq [status $nodeB mm_applied_digest] &&
            [status $nodeB mm_applied_digest] eq [status $nodeC mm_applied_digest]
        } else {
            fail "the nodes did not process the same frames: [lmap n $nodes {status $n mm_applied_digest}]"
        }
        $peer close
    }

    test {MM link state: a link change makes the state change, and then stable again with the new links} {
        $nodeB replicaof remove $nodeC_host $nodeC_port
        wait_for_condition 100 100 {
            [status $nodeB mm_lsdb_stable] == 0 || [status $nodeB mm_lsdb_digest] ne [status $nodeC mm_lsdb_digest]
        } else {
            fail "the link state did not change"
        }
        wait_for_condition 100 100 {
            [mm_lsdb_stable_on $nodes 3]
        } else {
            fail "the link state is not stable after the change"
        }
        for {set i 0} {$i < 20} {incr i} {
            $nodeA set ls:b:$i $i
            $nodeC set ls:d:$i $i
        }
        mm_wait_keys $nodes ls:b:* 20
        mm_wait_keys $nodes ls:d:* 20
        foreach n $nodes {$n replicaof no one}
        foreach n $nodes {$n flushall}
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -2 client]
    set nodeA_host [srv -2 host]
    set nodeA_port [srv -2 port]
    set nodeB [srv -1 client]
    set nodeB_host [srv -1 host]
    set nodeB_port [srv -1 port]
    set nodeC [srv 0 client]
    set nodeC_host [srv 0 host]
    set nodeC_port [srv 0 port]
    set nodes [list $nodeA $nodeB $nodeC]

    foreach n $nodes {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM link state: B relays the frames of A to C on the tree, because C has no other path} {
        $nodeB replicaof add $nodeC_host $nodeC_port
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up}
        } else {
            fail "B did not connect to C"
        }
        $nodeB replicaof add $nodeA_host $nodeA_port
        $nodeA replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "the links did not connect"
        }
        wait_for_condition 100 100 {
            [mm_lsdb_stable_on $nodes 3]
        } else {
            fail "the link state is not stable: [lmap n $nodes {list [status $n mm_lsdb_stable] [status $n mm_lsdb_members]}]"
        }
        set skipped [status $nodeB rreplay_relay_tree_skipped]
        for {set i 0} {$i < 50} {incr i} {
            $nodeA set ls:a:$i $i
            $nodeC set ls:c:$i $i
            $nodeB set ls:b:$i $i
        }
        mm_wait_keys $nodes ls:a:* 50
        mm_wait_keys $nodes ls:b:* 50
        mm_wait_keys $nodes ls:c:* 50
        assert_morethan_equal [status $nodeB rreplay_relay_tree_skipped] [expr {$skipped + 50}]
        assert_equal 1 [status $nodeB mm_lsdb_stable]
        wait_for_condition 50 100 {
            [$nodeA debug digest] eq [$nodeB debug digest] && [$nodeB debug digest] eq [$nodeC debug digest]
        } else {
            fail "the datasets are not the same"
        }
    }

    test {MM link state: an upstream that is not a member (its link is down) still gets the relayed frames after a reconnect} {
        catch {$nodeC shutdown nosave}
        wait_for_condition 100 100 {
            [status $nodeB mm_lsdb_stable] == 1 && [status $nodeB mm_lsdb_members] == 2 &&
            [status $nodeA mm_lsdb_stable] == 1 && [status $nodeA mm_lsdb_members] == 2
        } else {
            fail "the link state is not stable without C: [status $nodeB mm_lsdb_stable] [status $nodeB mm_lsdb_members]"
        }
        for {set i 0} {$i < 20} {incr i} {$nodeA set ls:down:$i $i}
        wait_for_condition 100 100 {
            [llength [$nodeB keys ls:down:*]] == 20
        } else {
            fail "B did not get the writes of A"
        }
        restart_server 0 true false
        set nodeC [srv 0 client]
        set nodes [list $nodeA $nodeB $nodeC]
        wait_for_condition 100 100 {
            [llength [$nodeC keys ls:down:*]] == 20
        } else {
            fail "C did not get the frames that A wrote while C was down: [llength [$nodeC keys ls:down:*]]"
        }
        wait_for_condition 100 100 {
            [mm_lsdb_stable_on $nodes 3]
        } else {
            fail "the link state is not stable after the restart of C"
        }
    }

    test {MM link state: the queued frames of other origins of a removed upstream go to the other upstreams} {
        set pid [srv 0 pid]
        pause_process $pid
        for {set i 0} {$i < 20} {incr i} {$nodeA set ls:q:$i $i}
        wait_for_condition 100 100 {
            [llength [$nodeB keys ls:q:*]] == 20
        } else {
            fail "B did not get the writes of A"
        }
        set loglines [count_log_lines -1]
        $nodeB replicaof remove $nodeC_host $nodeC_port
        wait_for_log_messages -1 {"*removed: * queued frames of other origins sent to the other upstreams*"} $loglines 50 100
        resume_process $pid
    }

    test {MM link state: REPLCONF mm-links is valid only on a peer link} {
        assert_error {*valid only on a multi-master peer link*} {$nodeA replconf mm-links 0:-}
    }
}
}
}
