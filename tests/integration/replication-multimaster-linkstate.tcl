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
            [dataset_digest $nodeA] eq [dataset_digest $nodeB] && [dataset_digest $nodeB] eq [dataset_digest $nodeC]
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

# The same restart without the data, with multi-master set by CONFIG SET after the start (as the test framework and an
# operator can do): mm-node.local still has the old origin ID when multi-master goes on. Before, the file got the new
# ID and the old ID was not retired: its last record has an edge to A, so it stayed a member for ever, never saw the
# digest, and the link state of both nodes stayed "changing".
start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set A_addr [list [srv -1 host] [srv -1 port]]
    set B_addr [list [srv 0 host] [srv 0 port]]
    proc mm_ls_enable {n} {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
    }

    test {MM link state: a node that restarts without its data and gets multi-master by CONFIG SET retires its old origin ID} {
        mm_ls_enable $nodeA
        mm_ls_enable $nodeB
        $nodeA replicaof add {*}$B_addr
        $nodeB replicaof add {*}$A_addr
        wait_for_condition 100 100 {
            [mm_lsdb_stable_on [list $nodeA $nodeB] 2]
        } else {
            fail "the mesh is not stable: [lmap n [list $nodeA $nodeB] {list [status $n mm_lsdb_stable] [status $n mm_lsdb_members]}]"
        }
        set old [status $nodeB mm_origin_id]
        catch {$nodeB shutdown nosave}
        wait_for_condition 50 100 {![is_alive [srv 0 pid]]} else {fail "B did not stop"}
        restart_server 0 true false
        set nodeB [srv 0 client]
        mm_ls_enable $nodeB
        assert_not_equal $old [status $nodeB mm_origin_id]
        $nodeB replicaof add {*}$A_addr
        wait_for_condition 100 100 {
            [mm_lsdb_stable_on [list $nodeA $nodeB] 2]
        } else {
            fail "the link state did not become stable: [lmap n [list $nodeA $nodeB] {list [status $n mm_lsdb_stable] [status $n mm_lsdb_members] [status $n mm_lsdb_records] [status $n mm_lsdb_retired]}]"
        }
        foreach n [list $nodeA $nodeB] {
            assert_equal 1 [status $n mm_lsdb_retired]
        }
        verify_log_message 0 "*the peers retire it*" 0
        verify_log_message 0 "*old origin ID $old of this node is retired*" 0
    }
}
}

# A node takes the dir of a node that is gone (CONFIG SET dir): the mm-node.local of that dir has the origin ID of the
# other node. Before, the file got the origin ID of this node and the old ID was not retired: its last record has
# edges to A and B, so it stayed a member for ever, never saw the digest, and the link state stayed "changing".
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

    test {MM link state: a node that takes the dir of a node that is gone (CONFIG SET dir) retires the origin ID of that dir} {
        wait_for_condition 100 100 {[mm_lsdb_stable_on $nodes 3]} else {fail "the mesh is not stable"}
        set old [status $nodeC mm_origin_id]
        set dir [lindex [$nodeC config get dir] 1]
        foreach n [list $nodeA $nodeB] { $n replicaof remove [lindex $addrs 4] [lindex $addrs 5] }
        catch {exec kill -9 [srv 0 pid]}
        wait_for_condition 50 100 {![is_alive [srv 0 pid]]} else {fail "C did not stop"}
        set loglines [count_log_lines -1]
        $nodeB config set dir $dir
        wait_for_condition 100 100 {
            [mm_lsdb_stable_on [list $nodeA $nodeB] 2] && ![mm_origin_listed $nodeA $old] && ![mm_origin_listed $nodeB $old]
        } else {
            fail "the link state did not become stable: [lmap n [list $nodeA $nodeB] {list [status $n mm_lsdb_stable] [status $n mm_lsdb_members] [status $n mm_lsdb_records] [status $n mm_lsdb_retired] [mm_origin_listed $n $old]}]"
        }
        foreach n [list $nodeA $nodeB] {
            assert_equal 1 [status $n mm_lsdb_retired]
        }
        verify_log_message -1 "*new dir has the origin ID $old of another node*" $loglines
        verify_log_message -1 "*old origin ID $old of this node is retired*" $loglines
        set fp [open [file join $dir mm-node.local] r]
        assert_equal [status $nodeB mm_origin_id] [string range [read $fp] 0 39]
        close $fp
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

proc mm_origin_field {n id field} {
    foreach line [split [$n info multimaster] "\r\n"] {
        if {![regexp "^mm_origin_\[0-9\]+:(id=$id,.*)" $line -> fields]} continue
        foreach kv [split $fields ,] {
            lassign [split $kv =] k v
            if {$k eq $field} {return $v}
        }
    }
    return {}
}

proc mm_new_origin_id {} {
    set id {}
    for {set i 0} {$i < 40} {incr i} {append id [format %x [expr {int(rand() * 16)}]]}
    return $id
}

proc mm_old_origin_gone {nodes old restart} {
    foreach n $nodes {
        if {[mm_origin_listed $n $old] || [status $n mm_cover_safe_clock] <= $restart} {return 0}
    }
    return 1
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

    test {MM retire: a node that restarts with its RDB and a new origin ID retires the old one, so the mesh is closed again} {
        wait_for_condition 100 100 {
            [mm_lsdb_stable_on $nodes 3] && [mm_cover_safe_on $nodes] && [status $nodeA mm_mesh_closed] == 1
        } else {
            fail "the mesh is not stable"
        }
        for {set i 0} {$i < 100} {incr i} {$nodeC set retire:rdb:$i v$i}
        mm_wait_keys $nodes retire:rdb:* 100
        set old [status $nodeC mm_origin_id]
        set new [mm_new_origin_id]
        set fp [open [srv 0 config_file] a]
        puts $fp "multi-master-origin-id $new"
        close $fp
        set restart [clock microseconds]
        restart_server 0 true false 1 save
        set nodeC [srv 0 client]
        set nodes [list $nodeA $nodeB $nodeC]
        assert_equal $new [status $nodeC mm_origin_id]
        assert_equal 100 [llength [$nodeC keys retire:rdb:*]]
        verify_log_message 0 "*New origin ID with the data of the old origin ID $old*" 0
        wait_for_condition 200 100 {
            [mm_lsdb_stable_on $nodes 3] && [mm_old_origin_gone $nodes $old $restart] &&
            [status $nodeA mm_mesh_closed] == 1 && [status $nodeB mm_mesh_closed] == 1 && [status $nodeC mm_mesh_closed] == 1
        } else {
            fail "the old origin ID was not retired: [lmap n $nodes {list [mm_origin_listed $n $old] [status $n mm_mesh_closed] [status $n mm_cover_safe_clock] [status $n mm_lsdb_retired]}]"
        }
        foreach n $nodes {assert_equal 1 [status $n mm_lsdb_retired]}
        assert_equal 0 [status $nodeC mm_cover_unsynced]
        set counts [lmap n $nodes {status $n mvcc_key_clock_entries}]
        $nodeB set retire:rdb:gc v
        $nodeB del retire:rdb:gc
        wait_for_condition 100 100 {
            [lmap n $nodes {status $n mvcc_key_clock_entries}] eq $counts
        } else {
            fail "the tombstone was not removed: $counts [lmap n $nodes {status $n mvcc_key_clock_entries}]"
        }
    }

    test {MM retire: MULTIMASTER FORGET removes the old origin ID of a node that lost its dir, on all nodes} {
        set old [status $nodeB mm_origin_id]
        set dir [lindex [$nodeB config get dir] 1]
        catch {exec kill -9 [srv -1 pid]}
        foreach f {mm-node.local repl-masters.local mm-mesh.local} {file delete -force [file join $dir $f]}
        restart_server -1 true false
        set nodeB [srv -1 client]
        set nodes [list $nodeA $nodeB $nodeC]
        assert_not_equal $old [status $nodeB mm_origin_id]
        $nodeB replicaof add [lindex $addrs 0] [lindex $addrs 1]
        $nodeB replicaof add [lindex $addrs 4] [lindex $addrs 5]
        set restart [clock microseconds]
        wait_for_condition 200 100 {
            [status $nodeB master_link_status] eq {up} && [llength [$nodeB keys retire:rdb:*]] == 100
        } else {
            fail "B did not join again: [lmap n $nodes {list [status $n mm_lsdb_stable] [status $n mm_lsdb_members]}] [llength [$nodeB keys retire:rdb:*]]"
        }
        after 1500
        assert {[mm_origin_listed $nodeA $old] && [mm_origin_listed $nodeC $old]}
        assert_equal 0 [status $nodeA mm_mesh_closed]
        assert_error {*origin ID of this node*} {$nodeA multimaster forget [status $nodeA mm_origin_id]}
        assert_error {*is live*} {$nodeA multimaster forget [status $nodeC mm_origin_id]}
        assert_error {*is live*} {$nodeA multimaster forget [status $nodeB mm_origin_id]}
        assert_error {*Invalid origin ID*} {$nodeA multimaster forget xyz}
        assert_error {*Unknown origin*} {$nodeA multimaster forget 0123456789abcdef0123456789abcdef01234567}
        wait_for_condition 200 100 {
            ![catch {$nodeA multimaster forget $old}]
        } else {
            fail "MULTIMASTER FORGET of the old origin ID was refused: [catch {$nodeA multimaster forget $old} e] $e"
        }
        wait_for_condition 100 100 {
            [mm_old_origin_gone $nodes $old $restart] && [status $nodeA mm_mesh_closed] == 1 &&
            [status $nodeB mm_mesh_closed] == 1 && [status $nodeC mm_mesh_closed] == 1
        } else {
            fail "the old origin ID is still known: [lmap n $nodes {list [mm_origin_listed $n $old] [status $n mm_mesh_closed] [status $n mm_cover_safe_clock]}]\n[join [lmap n $nodes {regexp -all -inline -line {^(?:mm_origin_[0-9]+:|mm_origin_closed|mm_restart_repair|master_link_status|mm_repair_queue|mm_lsdb_).*$} [$n info multimaster]}] \n]"
        }
        verify_log_message -2 "*origin $old is forgotten*" 0
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0}} {
    set nodeA [srv -2 client]
    set nodeB [srv -1 client]
    set nodeC [srv 0 client]
    set nodes [list $nodeA $nodeB $nodeC]
    set addrs [list [srv -2 host] [srv -2 port] [srv -1 host] [srv -1 port] [srv 0 host] [srv 0 port]]
    foreach {i j} {0 1 1 0 1 2 2 1} {
        [lindex $nodes $i] replicaof add [lindex $addrs [expr {2 * $j}]] [lindex $addrs [expr {2 * $j + 1}]]
    }

    test {MM retire: in a line A-B-C, B and C retire the old origin ID of A after a restart with its RDB and a new origin ID} {
        wait_for_condition 100 100 {
            [mm_lsdb_stable_on $nodes 3] && [mm_cover_safe_on $nodes]
        } else {
            fail "the line is not stable"
        }
        for {set i 0} {$i < 100} {incr i} {$nodeA set retire:line:$i v$i}
        mm_wait_keys $nodes retire:line:* 100
        set old [status $nodeA mm_origin_id]
        set fp [open [srv -2 config_file] a]
        puts $fp "multi-master-origin-id [mm_new_origin_id]"
        close $fp
        set restart [clock microseconds]
        restart_server -2 true false 1 save
        set nodeA [srv -2 client]
        set nodes [list $nodeA $nodeB $nodeC]
        wait_for_condition 200 100 {
            [mm_lsdb_stable_on $nodes 3] && ![mm_origin_listed $nodeB $old] && ![mm_origin_listed $nodeC $old]
        } else {
            fail "the old origin ID of A was not retired (restart $restart): [lmap n $nodes {list [mm_origin_listed $n $old] [status $n mm_lsdb_stable] [status $n mm_lsdb_records] [status $n mm_lsdb_retired] [status $n mm_cover_unsynced] [status $n mm_cover_safe_clock] [status $n mm_cover_min]}]\n[$nodeC info multimaster]"
        }
        foreach n $nodes {assert_equal 1 [status $n mm_lsdb_retired]}
        wait_for_condition 50 100 {
            [mm_old_origin_gone $nodes $old $restart]
        } else {
            fail "the safe cover clock did not pass the restart $restart: [lmap n $nodes {list [mm_origin_listed $n $old] [status $n mm_cover_safe_clock] [status $n mm_cover_min]}]"
        }
        set counts [lmap n $nodes {status $n mvcc_key_clock_entries}]
        $nodeC set retire:line:gc v
        $nodeC del retire:line:gc
        wait_for_condition 50 100 {
            [lmap n $nodes {status $n mvcc_key_clock_entries}] eq $counts
        } else {
            fail "the tombstone was not removed: $counts [lmap n $nodes {status $n mvcc_key_clock_entries}]"
        }
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0}} {
    test {MM retire: a node that gets the old origin ID only by relay keeps it until its cover reaches the clock of the retired record} {
        set old 1111111111111111111111111111111111111111
        set relay 2222222222222222222222222222222222222222
        set self [status r mm_origin_id]
        set peer [valkey_client]
        $peer select 9
        $peer replconf capa rreplay-peer
        $peer replconf uuid $relay
        set ts [clock microseconds]
        for {set i 1} {$i <= 5} {incr i} {
            $peer rreplay $old 9 $i [expr {$ts + $i}] SET retire:relay:$i v$i
        }
        set last [expr {$ts + 5}]
        assert {[mm_origin_listed r $old]}
        assert_equal 0 [mm_origin_field r $old direct]
        assert_match {MMLINKS *} [$peer replconf mm-links [format "0000000000000000:%s.1.0.%sf.0|%s.5.%llx.-.ffffffffffffffff" $relay $self $old $last]]
        assert_equal 1 [status r mm_lsdb_retired]
        after 2500
        assert {[mm_origin_listed r $old]}
        assert_equal 1 [mm_origin_field r $old retiring]
        assert_equal OK [$peer replconf mm-cover "-|$old:0:[expr {$last - 1}]"]
        after 2500
        assert {[mm_origin_listed r $old]}
        assert_equal OK [$peer replconf mm-cover "-|$old:0:$last"]
        wait_for_condition 50 100 {
            ![mm_origin_listed r $old]
        } else {
            fail "the old origin ID stays after the cover reached the clock of the retired record"
        }
        $peer rreplay $old 9 6 [expr {$ts + 6}] SET retire:relay:6 v6
        assert_equal v6 [r get retire:relay:6]
        wait_for_condition 50 100 {
            ![mm_origin_listed r $old]
        } else {
            fail "a late frame of the retired origin made its progress again"
        }
        $peer close
    }
}

proc mm_cover_dump {nodes} {
    lmap n $nodes {
        set covers [lmap line [split [$n info multimaster] "\r\n"] {
            if {![regexp {^mm_origin_[0-9]+:id=([0-9a-f]{6})[^,]*,.*,cover=([0-9]+),max_clock=([0-9]+),} $line -> id cover max]} continue
            list $id $cover $max
        }]
        list [string range [status $n mm_origin_id] 0 5] [status $n mm_cover_min] [status $n mm_cover_safe_clock] \
            [status $n mm_cover_claims_accepted] [status $n mm_cover_claims_ignored] $covers
    }
}

# Three nodes with the links of pairs ({replica primary ...}, 0 is A). Writes on all nodes, then a last write of A, a
# SHUTDOWN SAVE of A and a restart with its RDB and the same origin ID. A full sync with merge after the restart must
# not stop the covers: the safe cover clock of each node passes the restart in 5 s after the links are up and the link
# state is stable, and a tombstone written after the restart goes away by the GC by cover.
proc mm_cover_restart_test {name pairs} {
    set o {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0}
    start_server [list tags {"repl external:skip"} overrides $o] {
    start_server [list overrides $o] {
    start_server [list overrides $o] {
        set nodeA [srv -2 client]
        set nodeB [srv -1 client]
        set nodeC [srv 0 client]
        set nodes [list $nodeA $nodeB $nodeC]
        set addrs [list [srv -2 host] [srv -2 port] [srv -1 host] [srv -1 port] [srv 0 host] [srv 0 port]]
        foreach {i j} $pairs {
            [lindex $nodes $i] replicaof add [lindex $addrs [expr {2 * $j}]] [lindex $addrs [expr {2 * $j + 1}]]
        }

        test "MM cover: in $name, after a restart of A with its RDB the safe cover clock passes the restart in 5 s" {
            wait_for_condition 100 100 {
                [mm_lsdb_stable_on $nodes 3] && [mm_cover_safe_on $nodes]
            } else {
                fail "the links are not stable"
            }
            for {set i 0} {$i < 50} {incr i} {
                foreach n $nodes tag {a b c} {$n set cover:restart:$tag:$i v$i}
            }
            mm_wait_keys $nodes cover:restart:* 150
            after 1500
            $nodeA set cover:restart:last v
            mm_wait_keys $nodes cover:restart:* 151
            set id [status $nodeA mm_origin_id]
            set restart [clock microseconds]
            restart_server -2 true false 1 save
            set nodeA [srv -2 client]
            set nodes [list $nodeA $nodeB $nodeC]
            assert_equal $id [status $nodeA mm_origin_id]
            assert_equal 151 [llength [$nodeA keys cover:restart:*]]
            wait_for_condition 200 100 {
                [lsort -unique [lmap n $nodes {status $n master_link_status}]] eq {up} && [mm_lsdb_stable_on $nodes 3]
            } else {
                fail "the links did not come up again"
            }
            wait_for_condition 50 100 {
                [status $nodeA mm_cover_safe_clock] > $restart && [status $nodeB mm_cover_safe_clock] > $restart &&
                [status $nodeC mm_cover_safe_clock] > $restart
            } else {
                fail "the safe cover clock did not pass the restart $restart in 5 s: [mm_cover_dump $nodes]"
            }
            set counts [lmap n $nodes {status $n mvcc_key_clock_entries}]
            $nodeC set cover:restart:gc v
            $nodeC del cover:restart:gc
            wait_for_condition 50 100 {
                [lmap n $nodes {status $n mvcc_key_clock_entries}] eq $counts
            } else {
                fail "the tombstone was not removed: $counts [lmap n $nodes {status $n mvcc_key_clock_entries}] [mm_cover_dump $nodes]"
            }
            foreach n $nodes {assert_equal 0 [$n exists cover:restart:gc]}
        }
    }
    }
    }
}

mm_cover_restart_test {a line A-B-C} {0 1 1 0 1 2 2 1}

# A node that starts with its RDB and a new origin ID loads the cover of its old ID from the mm-cover AUX. It drops the
# progress of the old ID at the start: the data of the node has all frames of the old ID. Before, the old ID stayed as
# an origin with progress that is not a member when no peer sent its link state record (the node ran alone before), so
# the GC by progress and the epoch close stopped for good, also on a peer that merged the RDB of the node.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set A_addr [list [srv -1 host] [srv -1 port]]
    set B_addr [list [srv 0 host] [srv 0 port]]

    test {MM retire: a node that starts with its RDB and a new origin ID drops the progress of its old ID, also when no peer knows the old ID} {
        for {set i 0} {$i < 50} {incr i} {$nodeB set retire:alone:$i v$i}
        set old [status $nodeB mm_origin_id]
        set new [mm_new_origin_id]
        set fp [open [srv 0 config_file] a]
        puts $fp "multi-master-origin-id $new"
        close $fp
        restart_server 0 true false 1 save
        set nodeB [srv 0 client]
        set nodes [list $nodeA $nodeB]
        assert_equal $new [status $nodeB mm_origin_id]
        assert_equal 50 [llength [$nodeB keys retire:alone:*]]
        verify_log_message 0 "*New origin ID with the data of the old origin ID $old*" 0
        set listed [mm_origin_listed $nodeB $old]
        $nodeA replicaof add {*}$B_addr
        $nodeB replicaof add {*}$A_addr
        wait_for_condition 200 100 {
            [mm_lsdb_stable_on $nodes 2] && [llength [$nodeA keys retire:alone:*]] == 50
        } else {
            fail "the link state is not stable: [lmap n $nodes {list [status $n mm_lsdb_stable] [status $n mm_lsdb_members]}]"
        }
        set closed [lmap n $nodes {status $n mm_epoch_closed}]
        wait_for_condition 100 100 {
            [mm_cover_safe_on $nodes] && [status $nodeA mm_epoch_closed] > [lindex $closed 0] + 2 &&
            [status $nodeB mm_epoch_closed] > [lindex $closed 1] + 2
        } else {
            fail "the GC by progress or the epoch close waits: safe [lmap n $nodes {status $n mm_cover_safe_clock}], closed $closed -> [lmap n $nodes {status $n mm_epoch_closed}], old ID listed [lmap n $nodes {mm_origin_listed $n $old}]"
        }
        assert_equal 0 $listed
        foreach n $nodes {assert {![mm_origin_listed $n $old]}}
    }
}
}

# A record of an origin that is not a member goes one hour after its last change. Each node sends all its records, so the
# nodes gave a removed record back to each other. The clock shim moves the wall clock of the three nodes.
if {[mm_skew_shim] eq ""} {
    puts "The tests of the age of the link-state records need the clock skew shim (skipped)"
} else {
set mm_ls_skew [file normalize [tmpfile mm_ls_skew]]
set mm_ls_options {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0 repl-timeout 1000000}
start_server_with_clock_skew $mm_ls_skew [list tags {repl external:skip} overrides $mm_ls_options] {
start_server_with_clock_skew $mm_ls_skew [list overrides $mm_ls_options] {
start_server_with_clock_skew $mm_ls_skew [list overrides $mm_ls_options] {
    set nodes [list [srv -2 client] [srv -1 client] [srv 0 client]]
    foreach {i j} {0 1 0 2 1 0 1 2 2 0 2 1} {
        [lindex $nodes $i] replicaof add [srv [expr {$j - 2}] host] [srv [expr {$j - 2}] port]
    }
    proc mm_ls_send {uuid records} {
        set peer [valkey_client -2]
        $peer replconf capa active-replica capa rreplay-peer uuid $uuid
        assert_match {MMLINKS *} [$peer replconf mm-links "0000000000000000:$records"]
        $peer close
    }
    proc mm_ls_records {nodes} {
        lmap n $nodes {list [status $n mm_lsdb_records] [status $n mm_lsdb_retired] [status $n mm_lsdb_members]}
    }

    test {MM link state: old records of removed nodes go on all nodes, and an older copy does not make a retired node a member} {
        wait_for_condition 100 100 {[mm_lsdb_stable_on $nodes 3]} else {fail "the mesh is not stable"}
        set uuid [string repeat f 40]
        set retired [string repeat 1 40]
        set removed [string repeat 2 40]
        set self [status [lindex $nodes 0] mm_origin_id]
        set version [clock microseconds]
        mm_ls_send $uuid "$retired.$version.0.-.ffffffffffffffff|$removed.$version.0.-.0"
        wait_for_condition 50 100 {[mm_ls_records $nodes] eq {{5 1 3} {5 1 3} {5 1 3}}} else {fail "the records did not go to all nodes: [mm_ls_records $nodes]"}
        mm_skew_set $mm_ls_skew 3700000000
        wait_for_condition 50 100 {[mm_ls_records $nodes] eq {{3 0 3} {3 0 3} {3 0 3}}} else {fail "the old records stay: [mm_ls_records $nodes]"}
        after 2500
        assert_equal {{3 0 3} {3 0 3} {3 0 3}} [mm_ls_records $nodes]

        mm_ls_send $uuid "$retired.[expr {$version - 1}].0.${self}f.0"
        wait_for_condition 50 100 {[mm_ls_records $nodes] eq {{4 1 3} {3 0 3} {3 0 3}}} else {fail "the retired record did not come back: [mm_ls_records $nodes]"}
        assert {[mm_lsdb_stable_on $nodes 3]}

        mm_ls_send $uuid "$removed.$version.0.-.0"
        after 1500
        assert_equal {{4 1 3} {3 0 3} {3 0 3}} [mm_ls_records $nodes]
        mm_ls_send $uuid "$removed.$version.0.${self}f.0"
        wait_for_condition 50 100 {[mm_ls_records $nodes] eq {{5 1 4} {4 0 4} {4 0 4}}} else {fail "a node with a link to a member is no member: [mm_ls_records $nodes]"}
    }
}}}
}
