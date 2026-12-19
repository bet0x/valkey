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

proc mm_cover_of {n id} {
    foreach line [split [$n info multimaster] "\r\n"] {
        if {[regexp "^mm_origin_\[0-9\]+:id=$id,.*,cover=(\[0-9\]+)," $line -> cover]} {return $cover}
    }
    return 0
}

proc mm_cover_safe_on {nodes} {
    foreach n $nodes {
        if {[status $n mm_cover_safe_clock] == 0} {return 0}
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

    test {MM link state: GC by progress outside a closed mesh (cover clocks) removes a tombstone on each node of the line} {
        foreach n $nodes {$n config set mvcc-tombstone-max-age 0}
        wait_for_condition 100 100 {
            [status $nodeA mm_cover_safe_clock] > 0 && [status $nodeB mm_cover_safe_clock] > 0 &&
            [status $nodeC mm_cover_safe_clock] > 0
        } else {
            fail "no safe cover clock: [lmap n $nodes {list [status $n mm_cover_min] [status $n mm_cover_safe_clock] [status $n mm_cover_claims_accepted] [status $n mm_cover_claims_ignored]}]"
        }
        assert_equal 0 [status $nodeB mm_mesh_closed]
        set counts [lmap n $nodes {status $n mvcc_key_clock_entries}]
        $nodeA set ls:gc v
        $nodeA del ls:gc
        wait_for_condition 100 100 {
            [status $nodeA mm_applied_digest] eq [status $nodeB mm_applied_digest] &&
            [status $nodeB mm_applied_digest] eq [status $nodeC mm_applied_digest]
        } else {
            fail "the DEL did not get to all nodes"
        }
        wait_for_condition 100 100 {
            [lmap n $nodes {status $n mvcc_key_clock_entries}] eq $counts
        } else {
            fail "the tombstone was not removed: $counts [lmap n $nodes {status $n mvcc_key_clock_entries}] [lmap n $nodes {status $n mvcc_gc_progress_clock}]"
        }
        foreach n $nodes {assert_equal 0 [$n exists ls:gc]}
        assert_morethan [status $nodeC mvcc_gc_progress_clock] 0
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
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -3 client]
    set nodeA_host [srv -3 host]
    set nodeA_port [srv -3 port]
    set nodeB [srv -2 client]
    set nodeC [srv -1 client]
    set nodeC_host [srv -1 host]
    set nodeC_port [srv -1 port]
    set nodeC_pid [srv -1 pid]
    set nodeD_host [srv 0 host]
    set nodeD_port [srv 0 port]

    test {MM link state: while the link state changes, B floods the frames of its primary A, so C gets them} {
        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up}
        } else {
            fail "B did not connect to A"
        }
        $nodeB replicaof add $nodeC_host $nodeC_port
        wait_for_condition 100 100 {
            [status $nodeB mm_lsdb_stable] == 1 && [status $nodeB mm_lsdb_members] == 3
        } else {
            fail "the link state of B did not become stable with A, B and C"
        }
        assert_equal 0 [status $nodeB mm_mesh_closed]

        pause_process $nodeC_pid
        $nodeB replicaof add $nodeD_host $nodeD_port
        wait_for_condition 100 100 {
            [status $nodeB mm_lsdb_members] == 4 && [status $nodeB mm_lsdb_stable] == 0
        } else {
            resume_process $nodeC_pid
            fail "the link state of B did not change with D"
        }
        for {set i 0} {$i < 20} {incr i} {$nodeA set ls:flood:$i $i}
        wait_for_condition 100 50 {
            [llength [$nodeB keys ls:flood:*]] == 20
        } else {
            resume_process $nodeC_pid
            fail "B did not apply the frames of A"
        }
        set unstable [expr {[status $nodeB mm_lsdb_stable] == 0}]
        resume_process $nodeC_pid
        assert_equal 1 $unstable

        wait_for_condition 100 100 {
            [llength [$nodeC keys ls:flood:*]] == 20
        } else {
            fail "C did not get the frames of A that B got while the link state changed: [llength [$nodeC keys ls:flood:*]]"
        }
    }
}
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    set other 9999999999999999999999999999999999999999

    test {MM cover: a claim is taken only if the cover of the origin reaches the start of its run} {
        set peer [valkey_client]
        $peer replconf capa rreplay-peer
        $peer replconf uuid 8888888888888888888888888888888888888888
        set acc [status r mm_cover_claims_accepted]
        set ign [status r mm_cover_claims_ignored]
        assert_equal OK [$peer replconf mm-cover "-|$other:100:500"]
        assert_equal 0 [mm_cover_of r $other]
        assert_equal OK [$peer replconf mm-cover "-|$other:0:300"]
        assert_equal 300 [mm_cover_of r $other]
        assert_equal OK [$peer replconf mm-cover "-|$other:250:500"]
        assert_equal 500 [mm_cover_of r $other]
        assert_equal OK [$peer replconf mm-cover "-|$other:600:900"]
        assert_equal 500 [mm_cover_of r $other]
        assert_equal OK [$peer replconf mm-cover "-|$other:0:400"]
        assert_equal 500 [mm_cover_of r $other]
        assert_equal [expr {$acc + 3}] [status r mm_cover_claims_accepted]
        assert_equal [expr {$ign + 2}] [status r mm_cover_claims_ignored]
        $peer close
    }

    test {MM cover: REPLCONF mm-cover is valid only on a peer link or in the stream of the primary, with a valid value} {
        assert_error {*valid only on a multi-master peer link*} {r replconf mm-cover "-|$other:0:1"}
        set peer [valkey_client]
        $peer replconf capa rreplay-peer
        assert_error {*valid only on a multi-master peer link*} {$peer replconf mm-cover "-|$other:0:1"}
        $peer replconf uuid 8888888888888888888888888888888888888888
        foreach v [list abc "|$other:0:1" "-|xyz" "-|$other:1" "-|$other:a:2" "-|$other:1:2x" "-|$other:1:2,abc"] {
            assert_error {*Invalid REPLCONF mm-cover*} {$peer replconf mm-cover $v}
        }
        assert_equal OK [$peer replconf mm-cover "-|-"]
        $peer close
    }

    test {MM cover: the covers and the stream token stay after a restart from the RDB} {
        set token [status r mm_cover_token]
        assert_equal 500 [mm_cover_of r $other]
        r save
        restart_server 0 true false
        assert_equal $token [status r mm_cover_token]
        assert_equal 500 [mm_cover_of r $other]
    }
}

proc mm_origin_listed {n id} {
    expr {[string first "id=$id," [$n info multimaster]] >= 0}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0}} {
    set nodeA [srv -2 client]
    set nodeB [srv -1 client]
    set nodeC [srv 0 client]
    set nodes [list $nodeA $nodeB $nodeC]
    set addrs [list [srv -2 host] [srv -2 port] [srv -1 host] [srv -1 port] [srv 0 host] [srv 0 port]]
    foreach {i j} {0 1 0 2 1 0 1 2 2 0 2 1} {
        [lindex $nodes $i] replicaof add [lindex $addrs [expr {2 * $j}]] [lindex $addrs [expr {2 * $j + 1}]]
    }

    test {MM link state: a node that restarts without its data retires its old origin ID, so the GC by cover goes on} {
        wait_for_condition 100 100 {
            [mm_lsdb_stable_on $nodes 3] && [mm_cover_safe_on $nodes]
        } else {
            fail "the mesh is not stable: [lmap n $nodes {list [status $n mm_lsdb_stable] [status $n mm_lsdb_members] [status $n mm_cover_safe_clock]}]"
        }
        set old [status $nodeC mm_origin_id]
        catch {exec kill -9 [srv 0 pid]}
        restart_server 0 true false
        set nodeC [srv 0 client]
        set nodes [list $nodeA $nodeB $nodeC]
        assert_not_equal $old [status $nodeC mm_origin_id]
        $nodeC replicaof add [lindex $addrs 0] [lindex $addrs 1]
        $nodeC replicaof add [lindex $addrs 2] [lindex $addrs 3]
        set restart [clock microseconds]
        wait_for_condition 200 100 {
            [mm_lsdb_stable_on $nodes 3] && [status $nodeA mm_cover_safe_clock] > $restart &&
            [status $nodeB mm_cover_safe_clock] > $restart && [status $nodeC mm_cover_safe_clock] > $restart
        } else {
            fail "the GC by cover did not go on after the restart: [lmap n $nodes {list [status $n mm_lsdb_stable] [status $n mm_lsdb_members] [status $n mm_lsdb_records] [status $n mm_lsdb_retired] [status $n mm_cover_safe_clock]}]"
        }
        foreach n $nodes {
            assert_equal 1 [status $n mm_lsdb_retired]
            assert_equal 0 [mm_origin_listed $n $old]
        }
        set counts [lmap n $nodes {status $n mvcc_key_clock_entries}]
        $nodeB set ls:retire v
        $nodeB del ls:retire
        wait_for_condition 100 100 {
            [lmap n $nodes {status $n mvcc_key_clock_entries}] eq $counts
        } else {
            fail "the tombstone was not removed: $counts [lmap n $nodes {status $n mvcc_key_clock_entries}]"
        }
        verify_log_message 0 "*the peers retire it*" 0
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -2 client]
    set nodeB [srv -1 client]
    set nodeC [srv 0 client]
    set nodes [list $nodeA $nodeB $nodeC]
    set addrs [list [srv -2 host] [srv -2 port] [srv -1 host] [srv -1 port] [srv 0 host] [srv 0 port]]
    foreach {i j} {0 1 0 2 1 0 1 2 2 0 2 1} {
        [lindex $nodes $i] replicaof add [lindex $addrs [expr {2 * $j}]] [lindex $addrs [expr {2 * $j + 1}]]
    }

    test {MM link state: a node that restarts without its data claims no cover before its first full sync} {
        wait_for_condition 100 100 {
            [mm_lsdb_stable_on $nodes 3] && [mm_cover_safe_on $nodes]
        } else {
            fail "the mesh is not stable"
        }
        for {set i 0} {$i < 3000} {incr i 100} {
            set kv {}
            for {set j $i} {$j < $i + 100} {incr j} {lappend kv unsynced:$j v$j}
            $nodeA mset {*}$kv
        }
        wait_for_condition 100 100 {
            [lmap n $nodes {$n dbsize}] eq {3000 3000 3000}
        } else {
            fail "the keys did not reach all nodes"
        }
        catch {exec kill -9 [srv 0 pid]}
        restart_server 0 true false
        set nodeC [srv 0 client]
        set nodes [list $nodeA $nodeB $nodeC]
        assert_equal 1 [status $nodeC mm_cover_unsynced]
        assert_equal 0 [$nodeC dbsize]
        $nodeA config set rdb-key-save-delay 3000
        $nodeB config set rdb-key-save-delay 3000
        set restart [clock microseconds]
        $nodeC replicaof add [lindex $addrs 0] [lindex $addrs 1]
        $nodeC replicaof add [lindex $addrs 2] [lindex $addrs 3]
        set seen 0
        for {set i 0} {$i < 60 && [status $nodeC mm_cover_unsynced] == 1} {incr i} {
            $nodeB incr ls:unsynced
            if {[status $nodeC mm_lsdb_members] == 3 && [$nodeC exists ls:unsynced]} {
                incr seen
                assert_equal 0 [status $nodeC mm_cover_min]
                assert_equal 0 [status $nodeC mm_cover_safe_clock]
                assert_morethan_equal $restart [status $nodeA mm_cover_safe_clock]
                assert_morethan_equal $restart [status $nodeB mm_cover_safe_clock]
            }
            after 100
        }
        assert_morethan $seen 3
        $nodeA config set rdb-key-save-delay 0
        $nodeB config set rdb-key-save-delay 0
        wait_for_condition 300 100 {
            [status $nodeC mm_cover_unsynced] == 0 && [mm_lsdb_stable_on $nodes 3] && [status $nodeA mm_cover_safe_clock] > $restart &&
            [status $nodeB mm_cover_safe_clock] > $restart && [status $nodeC mm_cover_safe_clock] > $restart
        } else {
            fail "the GC by cover did not go on after the full sync: [lmap n $nodes {list [status $n mm_cover_unsynced] [status $n mm_cover_safe_clock]}]"
        }
        assert_equal 3001 [$nodeC dbsize]
        verify_log_message 0 "*the first full sync after a start without data is done*" 0
        assert_equal 0 [status $nodeC mm_cover_unsynced]
    }
}
}
}
