# Progress of each origin (direct forward links, REPLCONF mm-clock heartbeats).

proc mm_origin_id {r} {
    return [status $r mm_origin_id]
}

# Return the INFO fields of the progress entry of origin id on node r as a dict, or an empty dict.
proc mm_progress {r id} {
    foreach line [split [$r info multimaster] "\r\n"] {
        if {![string match "mm_origin_*:id=$id,*" $line]} continue
        set fields [dict create]
        foreach kv [split [lindex [split $line :] 1] ,] {
            lassign [split $kv =] k v
            dict set fields $k $v
        }
        return $fields
    }
    return [dict create]
}

proc mm_upstream_field {r field} {
    regexp "$field=(\[^,\r\n\]+)" [status $r master_0] -> value
    return $value
}

start_server {tags {"repl external:skip"}} {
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
    }
    set idA [mm_origin_id $nodeA]
    set idB [mm_origin_id $nodeB]
    set idC [mm_origin_id $nodeC]

    test {MM progress: a 2-node mesh has a direct entry for each peer} {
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
        $nodeA set mm:progress:a 1
        $nodeB set mm:progress:b 1
        wait_for_condition 100 100 {
            [dict get [mm_progress $nodeB $idA] heartbeat] == 1 &&
            [dict get [mm_progress $nodeA $idB] heartbeat] == 1
        } else {
            fail "no heartbeat: [mm_progress $nodeB $idA] [mm_progress $nodeA $idB]"
        }
        set pb [mm_progress $nodeB $idA]
        assert_equal 1 [dict get $pb direct]
        assert_morethan [dict get $pb replay_id] 0
        assert_morethan [dict get $pb clock] 0
        assert_equal 1 [dict get [mm_progress $nodeA $idB] direct]
        assert_equal {} [mm_progress $nodeA $idA]
    }

    test {MM progress: each node learns the origin ID of its upstream} {
        wait_for_condition 100 100 {
            [mm_upstream_field $nodeA origin] eq $idB && [mm_upstream_field $nodeB origin] eq $idA
        } else {
            fail "origin of the upstream not learned: [status $nodeA master_0]"
        }
        assert_morethan [mm_upstream_field $nodeA mm_clock_sent] 0
        assert_equal 0 [mm_upstream_field $nodeA mm_clock_unsupported]
    }

    test {MM progress: the nodes of a closed mesh have the same members digest} {
        wait_for_condition 100 100 {
            [status $nodeA mm_origin_members] eq [status $nodeB mm_origin_members] &&
            [dict get [mm_progress $nodeA $idB] peer_members] eq [status $nodeA mm_origin_members] &&
            [dict get [mm_progress $nodeB $idA] peer_members] eq [status $nodeB mm_origin_members]
        } else {
            fail "digests differ: [status $nodeA mm_origin_members] [status $nodeB mm_origin_members]"
        }
        wait_for_condition 50 100 {
            [status $nodeA mm_origin_closed] == 1 && [status $nodeB mm_origin_closed] == 1 &&
            [dict get [mm_progress $nodeA $idB] peer_closed] == 1 &&
            [dict get [mm_progress $nodeB $idA] peer_closed] == 1
        } else {
            fail "the mesh is not closed: [$nodeA info multimaster]"
        }
    }

    test {MM progress: the heartbeat moves the clock with no writes} {
        set before [dict get [mm_progress $nodeB $idA] clock]
        wait_for_condition 50 100 {
            [dict get [mm_progress $nodeB $idA] clock] > $before
        } else {
            fail "the clock of A on B did not move"
        }
        assert_morethan [dict get [mm_progress $nodeB $idA] peer_min] 0
    }

    test {MM progress: GC by progress removes a tombstone with mvcc-tombstone-max-age 0} {
        foreach n [list $nodeA $nodeB] {$n config set mvcc-tombstone-max-age 0}
        set countA [status $nodeA mvcc_key_clock_entries]
        set countB [status $nodeB mvcc_key_clock_entries]
        $nodeA set mm:progress:gone v
        $nodeA del mm:progress:gone
        wait_for_condition 50 100 {
            [status $nodeB mvcc_key_clock_entries] == $countB + 1
        } else {
            fail "the DEL did not get to B"
        }
        wait_for_condition 100 100 {
            [status $nodeA mvcc_key_clock_entries] == $countA &&
            [status $nodeB mvcc_key_clock_entries] == $countB
        } else {
            fail "the tombstone was not removed: [status $nodeA mvcc_gc_progress_clock] [$nodeA info multimaster]"
        }
        assert_morethan [status $nodeA mvcc_gc_progress_clock] 0
        assert_morethan [status $nodeB mvcc_gc_progress_clock] 0
    }

    test {MM progress: GC by progress removes the element entries of keys that exist} {
        $nodeA set mm:progress:counter 1
        $nodeA incr mm:progress:counter
        $nodeA rpush mm:progress:list a
        wait_for_condition 50 100 {
            [$nodeB get mm:progress:counter] eq {2} && [$nodeB llen mm:progress:list] == 1
        } else {
            fail "the writes did not get to B"
        }
        wait_for_condition 100 100 {
            [status $nodeA mvcc_key_elems_entries] == 0 && [status $nodeB mvcc_key_elems_entries] == 0
        } else {
            fail "the element entries were not removed: A=[status $nodeA mvcc_key_elems_entries] B=[status $nodeB mvcc_key_elems_entries]"
        }
        assert_equal {2} [$nodeA get mm:progress:counter]
        assert_equal {a} [$nodeB lrange mm:progress:list 0 -1]
    }

    test {MM progress: a tombstone stays while a peer is paused} {
        set countA [status $nodeA mvcc_key_clock_entries]
        set pidB [srv -1 pid]
        pause_process $pidB
        after 1100
        set del_clock [status $nodeA mvcc_gc_progress_clock]
        $nodeA set mm:progress:paused v
        $nodeA del mm:progress:paused
        after 3000
        assert_equal [expr {$countA + 1}] [status $nodeA mvcc_key_clock_entries]
        assert_equal $del_clock [status $nodeA mvcc_gc_progress_clock]
        resume_process $pidB
        wait_for_condition 100 100 {
            [status $nodeA mvcc_key_clock_entries] == $countA
        } else {
            fail "the tombstone was not removed after the peer came back"
        }
        foreach n [list $nodeA $nodeB] {$n config set mvcc-tombstone-max-age 86400}
    }

    # C gets the write of A only by relay from B, so its entry of A is not direct. The entry of C on B is direct only
    # from the first clock heartbeat (or own frame) of C on its new forward link to B: C has no own frame, and it sends
    # the heartbeat in replicationCron() (one time each second), so on a busy host it can come after the relayed write
    # got to C. The test waits for it.
    test {MM progress: frames that arrive by relay make an entry that is not direct} {
        $nodeC replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeC master_link_status] eq {up}
        } else {
            fail "nodeC did not connect to nodeB"
        }
        $nodeA set mm:progress:relay 1
        wait_for_condition 100 100 {
            [$nodeC get mm:progress:relay] eq {1}
        } else {
            fail "the write of A did not get to C"
        }
        assert_equal 0 [dict get [mm_progress $nodeC $idA] direct]
        assert_equal 0 [dict get [mm_progress $nodeC $idA] heartbeat]
        wait_for_condition 50 100 {
            [dict get [mm_progress $nodeB $idC] direct] == 1 && [dict get [mm_progress $nodeB $idC] heartbeat] == 1
        } else {
            fail "no heartbeat of C on B: [mm_progress $nodeB $idC]"
        }
        assert {[status $nodeC mm_origin_members] ne [status $nodeB mm_origin_members]}
        assert_equal 0 [status $nodeC mm_origin_closed]
        assert_equal 0 [status $nodeC mvcc_gc_progress_clock]
        assert_equal 0 [status $nodeB mm_mesh_closed]
        set skipped [status $nodeB rreplay_relay_skipped]
        $nodeA set mm:progress:relay2 1
        wait_for_condition 100 100 {
            [$nodeC get mm:progress:relay2] eq {1}
        } else {
            fail "the second write of A did not get to C"
        }
        assert_equal $skipped [status $nodeB rreplay_relay_skipped]
        wait_for_condition 50 100 {
            [dict get [mm_progress $nodeB $idC] peer_closed] == 0
        } else {
            fail "C did not report a view that is not closed"
        }
        $nodeC replicaof no one
    }

    test {MM progress: an upstream that rejects mm-clock does not stop the link} {
        set connects [count_log_message -2 "Connected multi-master peer forwarding link"]
        $nodeB config set multi-master no
        wait_for_condition 50 100 {
            [mm_upstream_field $nodeA mm_clock_unsupported] == 1
        } else {
            fail "nodeA did not see the error reply to mm-clock"
        }
        set sent [mm_upstream_field $nodeA mm_clock_sent]
        after 1500
        assert_equal $sent [mm_upstream_field $nodeA mm_clock_sent]
        assert_equal $connects [count_log_message -2 "Connected multi-master peer forwarding link"]
        assert_equal 0 [count_log_message -2 "Error reply on multi-master peer link"]
        $nodeB config set multi-master yes
        $nodeB client kill type normal skipme yes
        wait_for_condition 100 100 {
            [mm_upstream_field $nodeA mm_clock_unsupported] == 0 &&
            [mm_upstream_field $nodeA mm_clock_sent] > $sent
        } else {
            fail "heartbeats did not start again on the new link"
        }
    }

    test {MM progress: REPLICAOF REMOVE forgets the progress of the upstream} {
        $nodeB replicaof remove $nodeA_host $nodeA_port
        $nodeA replicaof remove $nodeB_host $nodeB_port
        wait_for_condition 50 100 {
            [dict size [mm_progress $nodeA $idB]] == 0
        } else {
            fail "A did not forget the progress of B"
        }
        after 1500
        assert_equal 0 [dict size [mm_progress $nodeA $idB]]
    }

    test {MM progress: REPLICAOF REMOVE before the first heartbeat reply of a new link forgets the progress of the upstream} {
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [mm_upstream_field $nodeA origin] eq $idB && [dict size [mm_progress $nodeA $idB]] > 0
        } else {
            fail "A has no progress of B: [mm_progress $nodeA $idB]"
        }
        # A -> B only: the progress of B on A stays while A has B as upstream.
        $nodeB replicaof remove $nodeA_host $nodeA_port
        wait_for_condition 50 100 {
            [lsearch [split [$nodeA client list] "\n"] {*cmd=rreplay*}] < 0 &&
            [lsearch [split [$nodeA client list] "\n"] {*cmd=replconf*}] < 0
        } else {
            fail "the link of B to A did not close: [$nodeA client list]"
        }
        assert_morethan [dict size [mm_progress $nodeA $idB]] 0
        # The link of A to B connects again while B does not reply: A does not know the origin ID of B on it.
        set line [lsearch -inline [split [$nodeB client list] "\n"] {*cmd=replconf*}]
        if {$line eq {}} {set line [lsearch -inline [split [$nodeB client list] "\n"] {*cmd=rreplay*}]}
        assert {[regexp {id=([0-9]+)} $line -> linkid]}
        set connects [count_log_message -2 "Connected multi-master peer forwarding link"]
        set rd [valkey_deferring_client -1]
        $rd write [format_command client kill id $linkid][format_command debug sleep 3]
        $rd flush
        wait_for_condition 100 20 {
            [count_log_message -2 "Connected multi-master peer forwarding link"] > $connects
        } else {
            fail "the link of A to B did not connect again"
        }
        assert {[mm_upstream_field $nodeA origin] ne $idB}
        $nodeA replicaof remove $nodeB_host $nodeB_port
        assert_equal 0 [dict size [mm_progress $nodeA $idB]]
        $rd read
        $rd read
        $rd close
    }

    test {MM progress: a forward link that stops in the second of its connect comes back at the next cron} {
        set connected "Connected multi-master peer forwarding link"
        $nodeA replicaof add $nodeB_host $nodeB_port
        # replicationCron() of A runs once each second. Move it to the middle of the clock second.
        for {set i 0} {$i < 10} {incr i} {
            wait_for_condition 100 50 {
                [mm_upstream_field $nodeA origin] eq $idB
            } else {
                fail "A did not learn the origin ID of B"
            }
            after 1100
            set connects [count_log_message -2 $connected]
            $nodeB client kill type normal skipme yes
            wait_for_condition 150 20 {
                [count_log_message -2 $connected] > $connects
            } else {
                fail "the link of A to B did not connect again"
            }
            set line [exec grep $connected [srv -2 stdout] | tail -1]
            assert {[regexp {:\d\d\.(\d\d\d) } $line -> ms]}
            scan $ms %d ms
            if {$ms >= 450 && $ms <= 800} break
            $nodeA debug sleep [expr {((1600 - $ms) % 1000) / 1000.0}]
        }
        assert_lessthan $i 10
        $nodeA replicaof remove $nodeB_host $nodeB_port
        set connects [count_log_message -2 $connected]
        after [expr {1000 - [clock milliseconds] % 1000}]
        $nodeA replicaof add $nodeB_host $nodeB_port
        wait_for_condition 40 5 {
            [count_log_message -2 $connected] > $connects
        } else {
            fail "A did not connect to B at once"
        }
        after 50
        set start [clock milliseconds]
        $nodeB client kill type normal skipme yes
        wait_for_condition 150 20 {
            [count_log_message -2 $connected] > $connects + 1
        } else {
            fail "the link of A to B did not connect again"
        }
        assert_lessthan [expr {[clock milliseconds] - $start}] 1100
        $nodeA replicaof remove $nodeB_host $nodeB_port
    }

    test {MM progress: an upstream that gets multi-master active again gets the heartbeats and the first contact of a link that stayed up} {
        # C writes before its one-way link to B, so B needs the first contact (a merge from C) for the write. B turns
        # multi-master off while the link is up and before C asks for it, and turns it on again.
        $nodeC set mm:progress:fc:pre v
        $nodeC replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 50 {
            [mm_upstream_field $nodeC origin] eq $idB
        } else {
            fail "C did not learn the origin ID of B: [status $nodeC master_0]"
        }
        $nodeB config set multi-master no
        wait_for_condition 100 100 {
            [mm_upstream_field $nodeC mm_clock_unsupported] == 1
        } else {
            fail "C did not get the refusal of mm-clock: [status $nodeC master_0]"
        }
        set sent [mm_upstream_field $nodeC mm_clock_sent]
        after 1000
        assert_equal $sent [mm_upstream_field $nodeC mm_clock_sent]
        $nodeB config set multi-master yes
        wait_for_condition 100 100 {
            [mm_upstream_field $nodeC mm_clock_unsupported] == 0 && [mm_upstream_field $nodeC mm_clock_sent] > $sent
        } else {
            fail "the heartbeats of C to B did not start again: [status $nodeC master_0]"
        }
        wait_for_condition 300 100 {
            [$nodeB get mm:progress:fc:pre] eq {v}
        } else {
            fail "B did not merge the write of C from before the link"
        }
        verify_log_message 0 "*Upstream * is not multi-master active now*" 0
        verify_log_message -1 "*Multi-master is active on this node: 1 forward links of peers connect again*" 0
        $nodeC replicaof no one
    }

    test {MM progress: a 3-node closed mesh does not relay and removes tombstones} {
        set nodes [list $nodeA $nodeB $nodeC]
        set hosts [list $nodeA_host $nodeB_host [srv 0 host]]
        set ports [list $nodeA_port $nodeB_port [srv 0 port]]
        foreach n $nodes {
            $n replicaof no one
            $n config set mvcc-tombstone-max-age 0
        }
        for {set i 0} {$i < 3} {incr i} {
            for {set j 0} {$j < 3} {incr j} {
                if {$i == $j} continue
                [lindex $nodes $i] replicaof add [lindex $hosts $j] [lindex $ports $j]
            }
            wait_for_condition 100 100 {
                [status [lindex $nodes $i] master_link_status] eq {up}
            } else {
                fail "node $i did not connect"
            }
        }
        wait_for_condition 100 100 {
            [status $nodeA mm_mesh_closed] == 1 && [status $nodeB mm_mesh_closed] == 1 && [status $nodeC mm_mesh_closed] == 1
        } else {
            fail "the mesh did not close: [$nodeA info multimaster]"
        }
        wait_for_condition 100 100 {
            [status $nodeA mvcc_gc_progress_clock] > 0 && [status $nodeB mvcc_gc_progress_clock] > 0 &&
            [status $nodeC mvcc_gc_progress_clock] > 0
        } else {
            fail "GC by progress did not start in the 3-node mesh"
        }
        after 2000
        set skipped [expr {[status $nodeB rreplay_relay_skipped] + [status $nodeC rreplay_relay_skipped]}]
        set count [status $nodeC mvcc_key_clock_entries]
        $nodeA set mm:progress:mesh v
        $nodeA del mm:progress:mesh
        wait_for_condition 100 100 {
            [status $nodeC mvcc_key_clock_entries] == $count + 1 || [$nodeC exists mm:progress:mesh] == 0
        } else {
            fail "the writes of A did not get to C"
        }
        wait_for_condition 100 100 {
            [expr {[status $nodeB rreplay_relay_skipped] + [status $nodeC rreplay_relay_skipped]}] >= $skipped + 4
        } else {
            fail "the frames were relayed in a closed mesh"
        }
        wait_for_condition 100 100 {
            [status $nodeC mvcc_key_clock_entries] == $count
        } else {
            fail "the tombstone was not removed in the 3-node mesh"
        }
        foreach n $nodes {$n config set mvcc-tombstone-max-age 86400}
        wait_for_digest_match $nodes
    }
}
}
}

start_server {tags {"repl external:skip"}} {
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

    foreach n [list $nodeA $nodeB $nodeC] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set multi-master-no-forward yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM repair: setup of a mesh where A gets to C only on its forward link (C has only B as upstream)} {
        $nodeA replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeA master_port] == $nodeB_port
        } else {
            fail "A did not connect to B"
        }
        $nodeA replicaof add $nodeC_host $nodeC_port
        foreach {n h p} [list $nodeB $nodeA_host $nodeA_port $nodeB $nodeC_host $nodeC_port $nodeC $nodeB_host $nodeB_port] {
            $n replicaof add $h $p
        }
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [status $nodeC master_link_status] eq {up} &&
            [status $nodeC master_port] == $nodeB_port
        } else {
            fail "the mesh did not connect"
        }
        $nodeA set mm:repair:before v
        wait_for_condition 100 50 {
            [$nodeC get mm:repair:before] eq {v}
        } else {
            fail "the write of A did not get to C"
        }
    }

    test {MM repair: lost frames get to the peer with a merge session, also after a restart of the sender} {
        $nodeA config set rreplay-pending-max-entries 5
        $nodeA config set bind 0.0.0.0
        $nodeA config rewrite
        $nodeC config set requirepass mmtestpass
        $nodeC client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeA $nodeC_host $nodeC_port state] ne {up}
        } else {
            fail "the forward link of A to C did not stop"
        }
        for {set i 1} {$i <= 20} {incr i} {
            $nodeA set "mm:repair:$i" "v$i"
        }
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeA $nodeC_host $nodeC_port replay_fullsync_required] == 1
        } else {
            fail "A did not see the overflow: [mm_upstream_line $nodeA $nodeC_host $nodeC_port]"
        }
        assert_equal {} [$nodeC get mm:repair:20]

        $nodeA save
        restart_server -2 true false
        set nodeA [srv -2 client]
        wait_for_condition 100 100 {
            [mm_upstream_line_field $nodeA $nodeC_host $nodeC_port replay_fullsync_required] == 1 ||
            [mm_upstream_line_field $nodeA $nodeC_host $nodeC_port repair_pending] == 1
        } else {
            fail "the repair state was not kept after the restart: [mm_upstream_line $nodeA $nodeC_host $nodeC_port]"
        }
        after 2500
        assert_equal 1 [expr {[mm_upstream_line_field $nodeA $nodeC_host $nodeC_port replay_fullsync_required] ||
                              [mm_upstream_line_field $nodeA $nodeC_host $nodeC_port repair_pending]}]
        assert_equal {} [$nodeC get mm:repair:20]

        set idA [mm_origin_id $nodeA]
        $nodeA config set requirepass mmtestpassA
        $nodeC config set requirepass ""
        wait_for_condition 100 100 {
            [status $nodeC mm_repair_queue] == 1 && [dict get [mm_progress $nodeC $idA] gap] == 1
        } else {
            fail "C did not queue the repair: [mm_progress $nodeC $idA]"
        }
        assert_equal 0 [status $nodeC mm_origin_closed]
        assert_equal 0 [status $nodeC mm_mesh_closed]
        assert_equal 1 [mm_upstream_line_field $nodeA $nodeC_host $nodeC_port repair_pending]
        set frozen [dict get [mm_progress $nodeC $idA] clock]
        $nodeA set mm:repair:during v
        after 1500
        assert_equal $frozen [dict get [mm_progress $nodeC $idA] clock]
        assert_equal {} [$nodeC get mm:repair:20]
        $nodeA config set requirepass ""
        wait_for_condition 200 100 {
            [$nodeC get mm:repair:1] eq {v1} && [$nodeC get mm:repair:20] eq {v20}
        } else {
            fail "C did not get the lost frames"
        }
        wait_for_condition 100 100 {
            [status $nodeC mm_repair_queue] == 0 &&
            [mm_upstream_line_field $nodeA $nodeC_host $nodeC_port repair_pending] == 0
        } else {
            fail "the repair did not complete: [mm_upstream_line $nodeA $nodeC_host $nodeC_port]"
        }
        assert_equal 0 [dict get [mm_progress $nodeC $idA] gap]
        assert_equal {v} [$nodeC get mm:repair:during]
        verify_log_message 0 "*has this node as upstream on a one-way link and lost frames for this node. A merge session from it is queued*" 0
        verify_log_message 0 "*MM merge from peer*completed: its lost frames are repaired*" 0
        assert_equal $nodeB_port [status $nodeC master_port]
        assert_equal $nodeB_host [status $nodeC master_host]
        assert_equal 1 [status $nodeC configured_upstreams]
        assert_equal 0 [string match {*host=0.0.0.0*} [$nodeC info multimaster]]
        wait_for_digest_match [list $nodeA $nodeB $nodeC]
    }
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
    set nodeC_host [srv 0 host]
    set nodeC_port [srv 0 port]

    foreach n [list $nodeA $nodeB $nodeC] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set multi-master-no-forward yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM restart repair: setup (A gets to C only on its forward link)} {
        $nodeA replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeA master_port] == $nodeB_port
        } else {
            fail "A did not connect to B"
        }
        $nodeA replicaof add $nodeC_host $nodeC_port
        foreach {n h p} [list $nodeB $nodeA_host $nodeA_port $nodeB $nodeC_host $nodeC_port $nodeC $nodeB_host $nodeB_port] {
            $n replicaof add $h $p
        }
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [status $nodeC master_link_status] eq {up}
        } else {
            fail "the mesh did not connect"
        }
        $nodeA set mm:crash:before v
        wait_for_condition 100 50 {
            [$nodeC get mm:crash:before] eq {v}
        } else {
            fail "the write of A did not get to C"
        }
        assert_equal 0 [status $nodeA mm_restart_repair]
    }

    # B delays its full syncs until the test read the state of A after the crash: the repair gives A the lost writes again.
    test {MM restart repair: frames without ACK that a crash lost get to all nodes} {
        $nodeA config rewrite
        $nodeA save
        $nodeC config set requirepass mmtestpass
        $nodeC client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeA $nodeC_host $nodeC_port state] ne {up}
        } else {
            fail "the forward link of A to C did not stop"
        }
        for {set i 1} {$i <= 5} {incr i} {
            $nodeA set "mm:crash:$i" "v$i"
        }
        wait_for_condition 100 50 {
            [$nodeB get mm:crash:5] eq {v5}
        } else {
            fail "B did not get the writes of A"
        }
        assert_morethan [mm_upstream_line_field $nodeA $nodeC_host $nodeC_port replay_pending_frames] 0
        set frame_before_crash [status $nodeA mm_frame_clock]

        $nodeB config set repl-diskless-sync-delay 60
        exec kill -9 [srv -2 pid]
        restart_server -2 true false
        set nodeA [srv -2 client]
        assert_equal {} [$nodeA get mm:crash:5]
        assert {[status $nodeA mm_restart_repair] > 0}
        assert_equal 0 [status $nodeA mm_origin_closed]
        verify_log_message -2 "*queued frames can be lost. Repair: a merge from each upstream*" 0

        $nodeB config set repl-diskless-sync-delay 0
        $nodeC config set requirepass ""
        wait_for_condition 200 100 {
            [$nodeA get mm:crash:5] eq {v5} && [$nodeC get mm:crash:5] eq {v5} && [status $nodeA mm_restart_repair] == 0
        } else {
            fail "the restart repair did not complete: A=[$nodeA get mm:crash:5] C=[$nodeC get mm:crash:5] state=[status $nodeA mm_restart_repair]"
        }
        for {set i 1} {$i <= 5} {incr i} {
            assert_equal "v$i" [$nodeC get "mm:crash:$i"]
        }
        verify_log_message -2 "*restart repair completed: all upstreams merged from this node*" 0
        wait_for_digest_match [list $nodeA $nodeB $nodeC]
    }

    test {MM restart repair: the frame clock covers the own writes that the repair merged back} {
        # The RDB of A has the frame clock before the 5 writes. The merge from B gives them back: the frame clock (the
        # own max-clock of mm-cover, the GC limit of the filter for the own origin) must be at least their clocks.
        assert_morethan $frame_before_crash 0
        assert {[status $nodeA mm_frame_clock] >= $frame_before_crash}
    }

    test {MM restart repair: no repair after a shutdown that saves} {
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "A is not connected"
        }
        set repairs [count_log_message -2 "*queued frames can be lost. Repair*"]
        restart_server -2 true false 1 save
        set nodeA [srv -2 client]
        assert_equal 0 [status $nodeA mm_restart_repair]
        assert_equal $repairs [count_log_message -2 "*queued frames can be lost. Repair*"]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "A did not connect after the restart"
        }
    }

    test {MM restart: the own origin of a node that loaded its RDB is not a peer origin, so the node is closed} {
        $nodeC replicaof add $nodeA_host $nodeA_port
        assert_equal [dict create] [mm_progress $nodeA [mm_origin_id $nodeA]]
        wait_for_condition 100 100 {
            [status $nodeA mm_origin_closed] == 1
        } else {
            fail "A is not closed after the restart: [$nodeA info multimaster]"
        }
    }

    test {MM restart: the same with the origin ID from the multi-master-origin-id config} {
        set id [mm_origin_id $nodeA]
        set fp [open [srv -2 config_file] a]
        puts $fp "multi-master-origin-id $id"
        close $fp
        restart_server -2 true false 1 save
        set nodeA [srv -2 client]
        assert_equal $id [mm_origin_id $nodeA]
        assert_equal [dict create] [mm_progress $nodeA $id]
        wait_for_condition 100 100 {
            [status $nodeA mm_origin_closed] == 1
        } else {
            fail "A is not closed after the restart: [$nodeA info multimaster]"
        }
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    test {MM progress: a frame of an origin that is not newer than the progress of its direct link is a copy on each link, also outside the dedupe window} {
        set origin 5555555555555555555555555555555555555555
        set peer [valkey_deferring_client]
        foreach cmd [list {select 9} {replconf capa rreplay-peer} [list replconf uuid $origin] {replconf mm-boot 1}] {
            $peer {*}$cmd
            assert_equal OK [$peer read]
        }
        set ts [clock microseconds]
        set n 10050
        for {set i 1} {$i <= $n} {incr i} {
            $peer rreplay $origin 9 $i [expr {$ts + $i}] RPUSH mm:resend:l $i
        }
        for {set i 1} {$i <= $n} {incr i} {$peer read}
        r select 9
        assert_equal $n [r llen mm:resend:l]
        set dropped [status r rreplay_progress_dropped]
        $peer rreplay $origin 9 5 [expr {$ts + 5}] RPUSH mm:resend:l 5
        assert_equal 5 [$peer read]
        assert_equal $n [r llen mm:resend:l]
        assert_equal [expr {$dropped + 1}] [status r rreplay_progress_dropped]
        set relay [valkey_deferring_client]
        foreach cmd [list {select 9} {replconf capa rreplay-peer}] {
            $relay {*}$cmd
            assert_equal OK [$relay read]
        }
        $relay rreplay $origin 9 7 [expr {$ts + 7}] RPUSH mm:resend:l 7
        assert_equal 7 [$relay read]
        assert_equal $n [r llen mm:resend:l]
        assert_equal [expr {$dropped + 2}] [status r rreplay_progress_dropped]
        $relay close
        $peer close
    }

    test {MM progress: an origin that starts with a lower replay id (REPLCONF mm-boot) sets its progress back, so its new frames are not copies} {
        set origin 5555555555555555555555555555555555555555
        set peer [valkey_deferring_client]
        foreach cmd [list {select 9} {replconf capa rreplay-peer} [list replconf uuid $origin] {replconf mm-boot 100}] {
            $peer {*}$cmd
            assert_equal OK [$peer read]
        }
        wait_for_log_messages 0 {"*Origin 5555555555555555555555555555555555555555 started with replay id 100, not higher than its progress 10050*"} 0 100 100
        r select 9
        set len [r llen mm:resend:l]
        set ts [clock microseconds]
        $peer rreplay $origin 9 100 [expr {$ts + 100}] RPUSH mm:resend:l new
        assert_equal 100 [$peer read]
        assert_equal [expr {$len + 1}] [r llen mm:resend:l]
        assert_equal new [r lindex mm:resend:l -1]
        $peer rreplay $origin 9 99 [expr {$ts + 99}] RPUSH mm:resend:l old
        assert_equal 99 [$peer read]
        assert_equal [expr {$len + 1}] [r llen mm:resend:l]
        $peer close
    }

    proc mmp_link {origin boot} {
        set c [valkey_deferring_client]
        set cmds [list {select 9} {replconf capa rreplay-peer}]
        if {$origin ne {}} {lappend cmds [list replconf uuid $origin] [list replconf mm-boot $boot]}
        foreach cmd $cmds {
            $c {*}$cmd
            assert_equal OK [$c read]
        }
        return $c
    }

    proc mmp_send {c origin ids key ts} {
        foreach i $ids {$c rreplay $origin 9 $i [expr {$ts + $i}] RPUSH $key:$i $i}
        mm_peer_acks $c $ids
    }

    proc mmp_lens {key ids} {
        set l {}
        foreach i $ids {lappend l [r llen $key:$i]}
        return $l
    }

    proc mmp_range {a b} {
        set l {}
        for {set i $a} {$i <= $b} {incr i} {lappend l $i}
        return $l
    }

    test {MM progress: a copy of a frame on the direct link after the dedupe window, when a relay sent the frame first, is not applied again} {
        set origin 7777777777777777777777777777777777777777
        set other 7878787878787878787878787878787878787878
        set direct [mmp_link $origin 1]
        set relay [mmp_link {} 0]
        set ts [clock microseconds]
        r select 9
        set ranges [status r rreplay_ranges]
        mmp_send $relay $origin {5} mm:copy:l $ts
        mmp_send $relay $other [mmp_range 1 10001] mm:copy:other $ts
        assert_equal [expr {$ranges + 2}] [status r rreplay_ranges]
        set dropped [status r rreplay_range_dropped]
        mmp_send $direct $origin {1 2 3 4 5} mm:copy:l $ts
        assert_equal {1 1 1 1 1} [mmp_lens mm:copy:l {1 2 3 4 5}]
        assert_equal [expr {$dropped + 1}] [status r rreplay_range_dropped]
        assert_equal [expr {$ranges + 1}] [status r rreplay_ranges]
        mmp_send $relay $origin {5} mm:copy:l $ts
        assert_equal 1 [r llen mm:copy:l:5]
        $direct close
        $relay close
    }

    test {MM progress: the processed replay ids of an origin without a direct link join in ranges in each order} {
        set origin 7979797979797979797979797979797979797979
        set relay [mmp_link {} 0]
        set ts [clock microseconds]
        r select 9
        set ranges [status r rreplay_ranges]
        mmp_send $relay $origin {10 12} mm:join:l $ts
        assert_equal [expr {$ranges + 2}] [status r rreplay_ranges]
        mmp_send $relay $origin {11} mm:join:l $ts
        assert_equal [expr {$ranges + 1}] [status r rreplay_ranges]
        mmp_send $relay $origin {9 13} mm:join:l $ts
        assert_equal [expr {$ranges + 1}] [status r rreplay_ranges]
        set dropped [status r rreplay_range_dropped]
        mmp_send $relay $origin {9 11 13} mm:join:l $ts
        assert_equal [expr {$dropped + 3}] [status r rreplay_range_dropped]
        assert_equal {1 1 1 1 1} [mmp_lens mm:join:l {9 10 11 12 13}]
        $relay close
    }

    test {MM progress: an origin that starts with a lower replay id forgets the replay ids of its relayed frames from it} {
        set origin 7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a
        set direct [mmp_link $origin 1]
        set relay [mmp_link {} 0]
        set ts [clock microseconds]
        r select 9
        mmp_send $direct $origin [mmp_range 1 300] mm:boot:l $ts
        mmp_send $relay $origin [mmp_range 301 310] mm:boot:l $ts
        assert_equal 1 [r llen mm:boot:l:310]
        $direct close
        set direct [mmp_link $origin 250]
        wait_for_log_messages 0 {"*Origin 7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a started with replay id 250, not higher than its progress 300*"} 0 100 100
        mmp_send $direct $origin {250 305} mm:boot:new [clock microseconds]
        assert_equal {1 1} [mmp_lens mm:boot:new {250 305}]
        $direct close
        $relay close
    }

    test {MM progress: an origin with too many ranges of processed replay ids loses the oldest range} {
        set origin 7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b
        set relay [mmp_link {} 0]
        set ts [clock microseconds]
        r select 9
        set ranges [status r rreplay_ranges]
        set ids {}
        for {set i 1} {$i <= 65537} {incr i} {lappend ids [expr {$i * 2}]}
        foreach i $ids {$relay rreplay $origin 9 $i [expr {$ts + $i}] SET mm:ov:k $i}
        foreach i $ids {assert_equal $i [$relay read]}
        assert_equal 1 [status r rreplay_ranges_overflow]
        assert_equal [expr {$ranges + 65536}] [status r rreplay_ranges]
        set dropped [status r rreplay_range_dropped]
        mmp_send $relay $origin {4} mm:ov:l $ts
        assert_equal [expr {$dropped + 1}] [status r rreplay_range_dropped]
        mmp_send $relay $origin {2} mm:ov:l $ts
        assert_equal [expr {$dropped + 1}] [status r rreplay_range_dropped]
        assert_equal 1 [r llen mm:ov:l:2]
        $relay close
    }

    test {MM progress: REPLCONF mm-boot is valid only on a peer link with an origin ID, and needs a valid replay id} {
        assert_error {*valid only on a multi-master peer link*} {r replconf mm-boot 5}
        set peer [valkey_client]
        $peer replconf capa rreplay-peer
        assert_error {*valid only on a multi-master peer link*} {$peer replconf mm-boot 5}
        $peer replconf uuid 6666666666666666666666666666666666666666
        assert_error {*Invalid REPLCONF mm-boot*} {$peer replconf mm-boot 0}
        assert_error {*Invalid REPLCONF mm-boot*} {$peer replconf mm-boot abc}
        assert_error {*Invalid REPLCONF mm-boot*} {$peer replconf mm-boot -3}
        assert_equal OK [$peer replconf mm-boot 7]
        $peer close
    }
}

proc mmp_rreplay_calls {n} {
    if {[regexp {cmdstat_rreplay:calls=([0-9]+)} [$n info commandstats] -> c]} {return $c}
    return 0
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    test {MM progress: a copy of a frame on the primary link that the ranges find does not go to the replicas} {
        set U [srv -2 client]
        set A [srv -1 client]
        set R [srv 0 client]
        $A replicaof add [srv -2 host] [srv -2 port]
        $R replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $R master_link_status] eq {up}
        } else {
            fail "the links are not up"
        }
        set origin 7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c
        set relayA [valkey_deferring_client -1]
        set relayU [valkey_deferring_client -2]
        foreach c [list $relayA $relayU] {
            foreach cmd [list {select 9} {replconf capa rreplay-peer}] {
                $c {*}$cmd
                assert_equal OK [$c read]
            }
        }
        set ts [clock microseconds]
        $A config set multi-master-no-forward yes
        $relayA rreplay $origin 9 50 [expr {$ts + 50}] RPUSH mm:px:l x
        assert_equal 50 [$relayA read]
        $A config set multi-master-no-forward no
        set calls [mmp_rreplay_calls $R]
        set dropped [status $A rreplay_range_dropped]
        $relayU rreplay $origin 9 50 [expr {$ts + 50}] RPUSH mm:px:l x
        assert_equal 50 [$relayU read]
        $relayU rreplay $origin 9 51 [expr {$ts + 51}] RPUSH mm:px:m y
        assert_equal 51 [$relayU read]
        $R select 9
        wait_for_condition 100 100 {[$R exists mm:px:m]} else {fail "R did not get the last frame"}
        assert_equal [expr {$dropped + 1}] [status $A rreplay_range_dropped]
        assert_equal [expr {$calls + 1}] [mmp_rreplay_calls $R]
        $A select 9
        assert_equal 1 [$A llen mm:px:l]
        $relayA close
        $relayU close
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    test {MM GC: a plain replica and its replica get the GC of the key clocks and element entries of a standalone primary} {
        set A [srv -3 client]
        set B [srv -2 client]
        set R [srv -1 client]
        set R2 [srv 0 client]
        $A replicaof add [srv -2 host] [srv -2 port]
        $B replicaof add [srv -3 host] [srv -3 port]
        $R replicaof [srv -3 host] [srv -3 port]
        $R2 replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} &&
            [status $R master_link_status] eq {up} && [status $R2 master_link_status] eq {up}
        } else {
            fail "the links are not up"
        }
        foreach n [list $A $B] {
            $n config set mvcc-tombstone-max-age 0
            $n debug mm-gc-pause 1
        }
        set fullA [status $A sync_full]
        set fullR [status $R sync_full]
        for {set i 0} {$i < 20} {incr i} {
            $A set mm:gcr:s$i v
            $A del mm:gcr:s$i
            $B set mm:gcr:b$i v
            $B del mm:gcr:b$i
            $A hset mm:gcr:h$i f1 a f2 b
            $B hset mm:gcr:h$i f3 c
            $A hdel mm:gcr:h$i f1
            $A sadd mm:gcr:z$i m1 m2
            $B srem mm:gcr:z$i m1
            $A incr mm:gcr:c$i
            $B rpush mm:gcr:l$i x
        }
        $B set mm:gcr:last 1
        wait_for_condition 100 100 {
            [$R2 exists mm:gcr:last] && [$A exists mm:gcr:last]
        } else {
            fail "the writes did not get to A and R2"
        }
        assert_morethan [status $R mvcc_key_elems_entries] 0
        assert_morethan [status $R2 mvcc_key_elems_entries] 0
        set clocks [status $A mvcc_key_clock_entries]
        foreach n [list $A $B] {$n debug mm-gc-pause 0}
        wait_for_condition 100 100 {
            [status $A mvcc_key_elems_entries] == 0 && [status $A mvcc_gc_busy] == 0 &&
            [status $A mvcc_key_clock_entries] == $clocks - 40
        } else {
            fail "the GC of A did not end: [status $A mvcc_key_clock_entries] [status $A mvcc_key_elems_entries]"
        }
        wait_for_condition 100 100 {
            [status $R mvcc_key_clock_entries] == [status $A mvcc_key_clock_entries] &&
            [status $R mvcc_key_elems_entries] == [status $A mvcc_key_elems_entries] &&
            [status $R2 mvcc_key_clock_entries] == [status $A mvcc_key_clock_entries] &&
            [status $R2 mvcc_key_elems_entries] == [status $A mvcc_key_elems_entries]
        } else {
            fail "the replicas keep MVCC state that A removed: A=[status $A mvcc_key_clock_entries]/[status $A mvcc_key_elems_entries] R=[status $R mvcc_key_clock_entries]/[status $R mvcc_key_elems_entries] R2=[status $R2 mvcc_key_clock_entries]/[status $R2 mvcc_key_elems_entries]"
        }
        assert_equal $fullA [status $A sync_full]
        assert_equal $fullR [status $R sync_full]
        assert_equal [dataset_digest $A] [dataset_digest $R2]
        assert_equal {up} [status $R master_link_status]
        assert_equal {up} [status $R2 master_link_status]
        foreach n [list $A $B] {$n config set mvcc-tombstone-max-age 86400}
    }
}
}
}
}

# A change of the primary for a repair of lost frames cancels a running disk-based full sync. The bio thread that
# receives the RDB to disk is blocked in a socket read (primary P is stopped), and the main thread must not wait for it.
# The repair of lost frames on the two-way link A - R is a merge session; three sessions fail on the way (DEBUG
# MM-SESSION-FAIL), so R does a full sync with merge from A (a primary switch).
# P is the primary of A and R; the writes of A get to R only on the forward link of A to R. P saves the slow RDB without
# compression, so its first value fills the 16 KB write buffer of the RDB child and the bio thread of R starts at once.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
    set nodeP [srv -2 client]
    set nodeP_host [srv -2 host]
    set nodeP_port [srv -2 port]
    set nodeP_pid [srv -2 pid]
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeR [srv 0 client]
    set nodeR_host [srv 0 host]
    set nodeR_port [srv 0 port]

    test {MM repair: a change of the primary for lost frames does not wait for the bio thread of a running full sync} {
        for {set i 1} {$i <= 60} {incr i} {
            $nodeP set "mm:big:$i" [string repeat x 20000]
        }
        $nodeR replicaof add $nodeP_host $nodeP_port
        wait_for_condition 100 100 {
            [status $nodeR master_link_status] eq {up} && [status $nodeR master_port] == $nodeP_port
        } else {
            fail "R did not connect to P"
        }
        $nodeR replicaof add $nodeA_host $nodeA_port
        $nodeA replicaof add $nodeP_host $nodeP_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeA master_port] == $nodeP_port
        } else {
            fail "A did not connect to P"
        }
        $nodeA replicaof add $nodeR_host $nodeR_port
        wait_for_condition 100 100 {
            [mm_upstream_line_field $nodeA $nodeR_host $nodeR_port state] eq {up}
        } else {
            fail "the forward link of A to R is not up"
        }
        $nodeA set mm:lost:before v
        wait_for_condition 100 50 {
            [$nodeR get mm:lost:before] eq {v}
        } else {
            fail "the write of A did not get to R"
        }

        $nodeA config set rreplay-pending-max-entries 5
        $nodeR config set requirepass mmtestpass
        $nodeR client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeA $nodeR_host $nodeR_port state] ne {up}
        } else {
            fail "the forward link of A to R did not stop"
        }
        for {set i 1} {$i <= 20} {incr i} {
            $nodeA set "mm:lost:$i" "v$i"
        }
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeA $nodeR_host $nodeR_port replay_fullsync_required] == 1
        } else {
            fail "A did not see the overflow: [mm_upstream_line $nodeA $nodeR_host $nodeR_port]"
        }

        $nodeP config set rdb-key-save-delay 200000
        $nodeP config set rdbcompression no
        $nodeP debug change-repl-id
        $nodeR debug mm-merge-cover-off 1
        $nodeR debug mm-session-fail 3
        set loglines [count_log_lines 0]
        $nodeR client kill type master
        wait_for_log_messages 0 {"*Replica bio thread*receiving streamed RDB*to disk*"} $loglines 100 100
        pause_process $nodeP_pid
        $nodeR config set requirepass ""

        set max_ms 0
        set deadline [expr {[clock milliseconds] + 40000}]
        while {[clock milliseconds] < $deadline} {
            set t0 [clock milliseconds]
            $nodeR ping
            set port [status $nodeR master_port]
            set dt [expr {[clock milliseconds] - $t0}]
            if {$dt > $max_ms} {set max_ms $dt}
            if {$port == $nodeA_port} break
            after 10
        }
        resume_process $nodeP_pid
        $nodeP config set rdb-key-save-delay 0
        $nodeP config set rdbcompression yes
        assert_equal $nodeA_port [status $nodeR master_port]
        verify_log_message 0 "*Changing the primary to peer*repair of lost frames*" $loglines
        assert_lessthan $max_ms 500
        verify_log_message 0 "*stopped the read of the running full sync in the bio thread*" $loglines

        wait_for_condition 200 100 {
            [$nodeR get mm:lost:1] eq {v1} && [$nodeR get mm:lost:20] eq {v20} &&
            [status $nodeR mm_repair_queue] == 0 && [status $nodeR master_link_status] eq {up}
        } else {
            fail "R did not get the lost frames: [status $nodeR mm_repair_queue]"
        }
        assert_equal 0 [dict get [mm_progress $nodeR [mm_origin_id $nodeA]] gap]
        assert_equal [string repeat x 20000] [$nodeR get mm:big:60]
        wait_for_digest_match [list $nodeA $nodeR]
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM GC: a standalone mesh without plain replicas sends no GC items on its peer links} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the links are not up"
        }
        foreach n [list $A $B] {
            $n config set mvcc-tombstone-max-age 0
            $n debug mm-gc-pause 1
        }
        set keys 400
        for {set i 0} {$i < $keys} {incr i} {
            $A set mm:gcp:$i v
            $A del mm:gcp:$i
        }
        $A set mm:gcp:last 1
        wait_for_condition 100 100 {[$B exists mm:gcp:last]} else {fail "the writes did not get to B"}
        set clocksA [status $A mvcc_key_clock_entries]
        set clocksB [status $B mvcc_key_clock_entries]
        assert_morethan_equal $clocksA $keys
        assert_morethan_equal $clocksB $keys
        set offA [status $A master_repl_offset]
        set offB [status $B master_repl_offset]
        foreach n [list $A $B] {$n debug mm-gc-pause 0}
        wait_for_condition 100 100 {
            [status $A mvcc_key_clock_entries] <= $clocksA - $keys && [status $B mvcc_key_clock_entries] <= $clocksB - $keys
        } else {
            fail "the GC did not remove the tombstones: A=[status $A mvcc_key_clock_entries] B=[status $B mvcc_key_clock_entries]"
        }
        # A GC item is about 50 bytes for each key: the streams get only the heartbeats of the links.
        assert_lessthan [expr {[status $A master_repl_offset] - $offA}] [expr {$keys * 10}]
        assert_lessthan [expr {[status $B master_repl_offset] - $offB}] [expr {$keys * 10}]
        assert_equal {0 0} [list [status $A mvcc_gc_fed_keys] [status $B mvcc_gc_fed_keys]]
        foreach n [list $A $B] {$n config set mvcc-tombstone-max-age 86400}
    }
}
}

# Write keys tombstones and elements (hash fields) on n with the GC paused, and wait until the replica r has them.
proc mm_gcp_writes {n r prefix count} {
    for {set i 0} {$i < $count} {incr i} {
        $n set $prefix:s$i v
        $n del $prefix:s$i
        $n hset $prefix:h$i f1 a f2 b
        $n hdel $prefix:h$i f1
    }
    $n set $prefix:last 1
    wait_for_condition 100 100 {[$r exists $prefix:last]} else {fail "the writes did not get to the replica"}
    wait_for_condition 100 100 {
        [status $r mvcc_key_clock_entries] == [status $n mvcc_key_clock_entries] &&
        [status $r mvcc_key_elems_entries] == [status $n mvcc_key_elems_entries]
    } else {
        fail "the replica does not have the MVCC state of its primary"
    }
}

# Wait until the GC of n removed the old tombstones and element entries.
proc mm_gcp_wait_gc {n clocks count} {
    wait_for_condition 100 100 {
        [status $n mvcc_key_clock_entries] <= $clocks - $count && [status $n mvcc_key_elems_entries] == 0
    } else {
        fail "the GC did not end: [status $n mvcc_key_clock_entries] [status $n mvcc_key_elems_entries]"
    }
}

# The plain replica r comes back (SIGCONT) and continues with a partial sync: it must then have the MVCC state of n.
proc mm_gcp_check_back {n r rpid partial full} {
    exec kill -CONT $rpid
    wait_for_condition 100 100 {[status $r master_link_status] eq {up}} else {fail "the replica did not connect again"}
    $n incr mm:gcp:sentinel
    wait_for_condition 100 100 {[$r get mm:gcp:sentinel] eq [$n get mm:gcp:sentinel]} else {fail "the stream did not get to the replica"}
    assert_equal [list [expr {$partial + 1}] $full 0] [list [status $n sync_partial_ok] [status $n sync_full] [status $n mvcc_gc_psync_refused]]
    wait_for_condition 50 100 {
        [status $r mvcc_key_clock_entries] == [status $n mvcc_key_clock_entries] &&
        [status $r mvcc_key_elems_entries] == [status $n mvcc_key_elems_entries]
    } else {
        fail "the replica keeps MVCC state that its primary removed: n=[status $n mvcc_key_clock_entries]/[status $n mvcc_key_elems_entries] r=[status $r mvcc_key_clock_entries]/[status $r mvcc_key_elems_entries]"
    }
    assert_equal [$n debug digest] [$r debug digest]
}

start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM GC: a plain replica that comes back with a partial sync gets the GC that its primary did while it was away} {
        set R [srv -1 client]
        set rpid [srv -1 pid]
        set N [srv 0 client]
        $R replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the replica did not connect"}
        $N config set mvcc-tombstone-max-age 0
        $N debug mm-gc-pause 1
        mm_gcp_writes $N $R mm:gcb 30
        set clocks [status $N mvcc_key_clock_entries]
        set fed [status $N mvcc_gc_fed_keys]
        set partial [status $N sync_partial_ok]
        set full [status $N sync_full]
        regexp {laddr=([^ ]+)} [$R client list type master] -> raddr
        exec kill -STOP $rpid
        $N client kill addr $raddr
        wait_for_condition 100 100 {[status $N connected_slaves] == 0} else {fail "the replica link did not go away"}
        $N config set mvcc-tombstone-max-age 1
        $N debug mm-gc-pause 0
        mm_gcp_wait_gc $N $clocks 30
        assert_morethan [status $N mvcc_gc_fed_keys] $fed
        mm_gcp_check_back $N $R $rpid $partial $full
        $N config set mvcc-tombstone-max-age 86400
    }
}
}

# The MVCC state of each element of the hash mm:gce, the digests and the number of element clocks of node n.
proc mm_gce_state {n} {
    set all [list [status $n mm_digest] [$n debug digest] [status $n mvcc_element_clocks]]
    foreach f [lsort [$n hkeys mm:gce]] {
        lappend all [dict remove [$n multimaster keyinfo mm:gce $f] local element_local]
    }
    return $all
}

# The GC of n removes the element clocks from before the time (in ms), and count of them then stay on each node of nodes,
# with the same state. The GC sets its cutoff once in a second, so the cutoff is up to about 1 s before or after the
# time. Return the change of mvcc_gc_fed_keys and mvcc_gc_fed_elems, and the bytes of the stream of n.
proc mm_gce_gc {n nodes time count} {
    set before [list [status $n mvcc_gc_fed_keys] [status $n mvcc_gc_fed_elems] [status $n master_repl_offset]]
    $n config set mvcc-tombstone-max-age [expr {([clock milliseconds] - $time) / 1000 + 1}]
    $n debug mm-gc-pause 0
    foreach node $nodes {
        wait_for_condition 100 100 {[status $node mvcc_element_clocks] == $count} else {
            fail "$count element clocks must stay: [status $node mvcc_element_clocks]"
        }
    }
    $n debug mm-gc-pause 1
    $n config set mvcc-tombstone-max-age 86400
    set res {}
    foreach f {mvcc_gc_fed_keys mvcc_gc_fed_elems master_repl_offset} b $before {lappend res [expr {[status $n $f] - $b}]}
    set state [mm_gce_state $n]
    foreach node $nodes {assert_equal $state [mm_gce_state $node]}
    return $res
}

# N has the plain replica R, and R has the replica S. The fields a, b, c and d of the hash are older than the 1000 other
# fields. A replica that sends REPLCONF ACK without MM-ELEMS is a replica of an older version: it is attached to R, and N
# must then send the full state again.
start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0}} {
    test {MM GC: the plain replicas get only the changed elements of a large key, and the same state, also after a promotion} {
        set S [srv -2 client]
        set R [srv -1 client]
        set N [srv 0 client]
        $N debug mm-gc-pause 1
        $R replicaof [srv 0 host] [srv 0 port]
        $S replicaof [srv -1 host] [srv -1 port]
        foreach n [list $R $S] {
            wait_for_condition 100 100 {[status $n master_link_status] eq {up}} else {fail "a replica did not connect"}
        }
        foreach g {a b c d} {
            for {set i 0} {$i < 10} {incr i} {$N hset mm:gce $g$i v}
            after 2000
            set time($g) [clock milliseconds]
            after 2000
        }
        for {set i 0} {$i < 1000} {incr i} {$N hset mm:gce field:$i v}

        lassign [mm_gce_gc $N [list $N $R $S] $time(a) 1030] keys elems full_bytes
        assert_equal {1 0} [list $keys $elems]
        lassign [mm_gce_gc $N [list $N $R $S] $time(b) 1020] keys elems bytes
        assert_morethan $full_bytes 30000
        assert_lessthan $bytes 3000
        assert_equal {1 1} [list $keys $elems]

        set keys [status $N mvcc_gc_fed_keys]
        set old [attach_to_replication_stream_on_connection -1]
        puts -nonewline $old "REPLCONF ACK 1\r\n"
        flush $old
        $N debug mm-gc-pause 0
        wait_for_condition 100 100 {[status $N mvcc_gc_fed_keys] == $keys + 1} else {fail "no full state for a replica of an older version"}
        assert_equal 1 [status $N mvcc_gc_fed_elems]
        $N debug mm-gc-pause 1
        while {[string match -nocase "mvccstate*" [set item [read_from_replication_stream $old]]] == 0} {}
        assert_match "*KEY*mm:gce*" $item
        close_replication_stream $old
        wait_for_ofs_sync $N $R
        assert_equal [mm_gce_state $N] [mm_gce_state $R]

        $R replicaof no one
        $R config set active-replica yes
        $R config set multi-master yes
        $R debug mm-gc-pause 1
        wait_for_condition 100 100 {[status $S master_link_status] eq {up}} else {fail "S did not connect again"}
        assert_equal {1 0} [lrange [mm_gce_gc $R [list $R $S] $time(c) 1010] 0 1]
        lassign [mm_gce_gc $R [list $R $S] $time(d) 1000] keys elems bytes
        assert_equal {1 1} [list $keys $elems]
        assert_lessthan $bytes 3000
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0}} {
    test {MM GC: a plain replica that continues with a partial sync after a restart of its primary gets the GC of the restarted primary} {
        set R [srv -1 client]
        set rpid [srv -1 pid]
        set N [srv 0 client]
        $R replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the replica did not connect"}
        $N debug mm-gc-pause 1
        mm_gcp_writes $N $R mm:gcr 30
        set clocks [status $N mvcc_key_clock_entries]
        catch {$N shutdown save}
        wait_for_condition 100 100 {[status $R master_link_status] eq {down}} else {fail "the primary did not stop"}
        exec kill -STOP $rpid
        restart_server 0 true false
        set N [srv 0 client]
        set partial [status $N sync_partial_ok]
        set full [status $N sync_full]
        $N config set mvcc-tombstone-max-age 1
        mm_gcp_wait_gc $N $clocks 30
        mm_gcp_check_back $N $R $rpid $partial $full
    }
}
}

# A full sync with merge for lost frames sends only the keys that the receiver can lack (PSYNC MM-COVER): the keys with
# a clock above the data cover of the receiver for the origin of the clock. P is the primary of A and R; the writes of A get
# to R only on the forward link of A to R. The hash mm:fh gets a newer write of R after the lost write of A, so its key
# clock is a clock that R has, and only the element clock of the lost field shows that R lacks a write.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeP [srv -2 client]
    set nodeP_host [srv -2 host]
    set nodeP_port [srv -2 port]
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeR [srv 0 client]
    set nodeR_host [srv 0 host]
    set nodeR_port [srv 0 port]

    test {MM repair: the full sync with merge for lost frames sends only the keys that the node can lack, and the data ends equal} {
        $nodeR replicaof add $nodeP_host $nodeP_port
        $nodeA replicaof add $nodeP_host $nodeP_port
        wait_for_condition 100 100 {
            [status $nodeR master_link_status] eq {up} && [status $nodeA master_link_status] eq {up} &&
            [status $nodeR master_port] == $nodeP_port && [status $nodeA master_port] == $nodeP_port
        } else {
            fail "A and R did not connect to P"
        }
        $nodeR replicaof add $nodeA_host $nodeA_port
        $nodeA replicaof add $nodeR_host $nodeR_port
        wait_for_condition 100 100 {
            [mm_upstream_line_field $nodeA $nodeR_host $nodeR_port state] eq {up}
        } else {
            fail "the forward link of A to R is not up"
        }
        for {set i 1} {$i <= 2000} {incr i} {
            $nodeA set "mm:fk:$i" "v$i"
        }
        $nodeA hset mm:fh f1 a1
        wait_for_condition 100 100 {
            [$nodeR dbsize] == 2001 && [$nodeR hget mm:fh f1] eq {a1}
        } else {
            fail "the writes of A did not get to R: [$nodeR dbsize]"
        }
        # A clock heartbeat of A after its writes moves the data cover of A on R past them.
        set idA [mm_origin_id $nodeA]
        wait_for_condition 100 100 {
            [dict get [mm_progress $nodeR $idA] data_cover] >= [dict get [mm_progress $nodeR $idA] max_clock]
        } else {
            fail "the data cover of A on R did not get to its writes: [mm_progress $nodeR $idA]"
        }

        $nodeA config set rreplay-pending-max-entries 5
        $nodeR config set requirepass mmtestpass
        $nodeR client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeA $nodeR_host $nodeR_port state] ne {up}
        } else {
            fail "the forward link of A to R did not stop"
        }
        for {set i 1} {$i <= 20} {incr i} {
            $nodeA set "mm:fl:$i" "v$i"
        }
        $nodeA hset mm:fh f2 a2
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeA $nodeR_host $nodeR_port replay_fullsync_required] == 1
        } else {
            fail "A did not see the overflow: [mm_upstream_line $nodeA $nodeR_host $nodeR_port]"
        }
        $nodeR hset mm:fh f3 r3
        wait_for_condition 100 100 {
            [$nodeA hget mm:fh f3] eq {r3}
        } else {
            fail "the write of R did not get to A"
        }
        assert_equal {} [$nodeR hget mm:fh f2]

        set sent_before [status $nodeA mm_merge_filter_rdbs]
        set merges_before [status $nodeR mm_merge_filtered]
        set kept_before [status $nodeR mm_merge_filtered_keys]
        set skipped_before [status $nodeR mm_merge_filtered_skipped]
        $nodeR config set requirepass ""
        wait_for_condition 200 100 {
            [$nodeR get mm:fl:20] eq {v20} && [status $nodeR mm_repair_queue] == 0 &&
            [status $nodeR master_link_status] eq {up}
        } else {
            fail "R did not get the lost frames: [status $nodeR mm_repair_queue]"
        }
        assert_equal [expr {$sent_before + 1}] [status $nodeA mm_merge_filter_rdbs]
        assert_equal [expr {$merges_before + 1}] [status $nodeR mm_merge_filtered]
        set kept [expr {[status $nodeR mm_merge_filtered_keys] - $kept_before}]
        set skipped [expr {[status $nodeR mm_merge_filtered_skipped] - $skipped_before}]
        assert_range $kept 21 30
        assert_morethan_equal $skipped 2000
        assert_equal [$nodeA dbsize] [expr {$kept + $skipped}]
        assert_equal {a2} [$nodeR hget mm:fh f2]
        assert_equal [lsort [$nodeA hgetall mm:fh]] [lsort [$nodeR hgetall mm:fh]]
        assert_equal [$nodeA dbsize] [$nodeR dbsize]
        wait_for_digest_match [list $nodeA $nodeR]
        assert_equal 0 [dict get [mm_progress $nodeR [mm_origin_id $nodeA]] gap]
    }
}
}
}

# A first contact merge (each node has only its own writes) still sends all keys: the cover of the receiver has no
# frame of the sender.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]

    test {MM merge: a first contact merge sends all keys of the peer} {
        for {set i 1} {$i <= 100} {incr i} {
            $nodeA set "mm:fc:a:$i" "a$i"
            $nodeB set "mm:fc:b:$i" "b$i"
        }
        $nodeA replicaof add [srv 0 host] [srv 0 port]
        $nodeB replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 200 100 {
            [$nodeA dbsize] == 200 && [$nodeB dbsize] == 200 &&
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "the nodes did not get the keys of each other: [$nodeA dbsize] [$nodeB dbsize]"
        }
        foreach n [list $nodeA $nodeB] {
            assert_equal 0 [status $n mm_merge_filtered_skipped]
            assert_equal 0 [status $n mm_merge_filter_rdbs]
        }
        wait_for_digest_match [list $nodeA $nodeB]
    }
}
}

# A crash of an origin loses the frames in its queue for R, and R lacks them. The restart repair of the origin merges its
# data into R with a full sync from it: the RDB is filtered by the data cover of R, and the frames of the new process of
# the origin that get to R first do not move that data cover past the writes that the old process did not send.
# The test checks the loss on A by the key count that A loads at its start: the restart repair of A merges from B at once,
# so B can bring the lost writes back to A before the first command of the test.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -2 client]
    set nodeA_host [srv -2 host]
    set nodeA_port [srv -2 port]
    set nodeB [srv -1 client]
    set nodeB_host [srv -1 host]
    set nodeB_port [srv -1 port]
    set nodeR [srv 0 client]
    set nodeR_host [srv 0 host]
    set nodeR_port [srv 0 port]

    test {MM restart repair: the filtered merge from a crashed origin has its writes that the old process did not send} {
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeA replicaof add $nodeR_host $nodeR_port
        $nodeB replicaof add $nodeA_host $nodeA_port
        $nodeR replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [status $nodeR master_link_status] eq {up} && [status $nodeR master_port] == $nodeA_port &&
            [mm_upstream_line_field $nodeA $nodeR_host $nodeR_port state] eq {up}
        } else {
            fail "the links did not connect"
        }
        for {set i 1} {$i <= 50} {incr i} {
            $nodeA set "mm:dc:$i" "v$i"
        }
        $nodeB set mm:dc:b b
        set idA [mm_origin_id $nodeA]
        set idB [mm_origin_id $nodeB]
        wait_for_condition 100 100 {
            [$nodeR get mm:dc:50] eq {v50} && [$nodeB get mm:dc:50] eq {v50} && [$nodeR get mm:dc:b] eq {b} &&
            [dict get [mm_progress $nodeR $idA] data_cover] >= [dict get [mm_progress $nodeR $idA] max_clock] &&
            [dict get [mm_progress $nodeR $idB] data_cover] >= [dict get [mm_progress $nodeR $idB] max_clock]
        } else {
            fail "the data covers of A and B on R did not get to their writes: [mm_progress $nodeR $idA] [mm_progress $nodeR $idB]"
        }
        $nodeA config rewrite
        $nodeA save

        $nodeR config set primaryauth wrong
        $nodeR client kill type master
        $nodeR config set requirepass mmtestpass
        $nodeR client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeA $nodeR_host $nodeR_port state] ne {up} && [status $nodeR master_link_status] ne {up}
        } else {
            fail "the links of A and R did not stop"
        }
        for {set i 1} {$i <= 5} {incr i} {
            $nodeA set "mm:dc:crash:$i" "v$i"
        }
        wait_for_condition 100 50 {
            [$nodeB get mm:dc:crash:5] eq {v5}
        } else {
            fail "B did not get the writes of A"
        }

        set filtered [status $nodeR mm_merge_filtered]
        set kept [status $nodeR mm_merge_filtered_keys]
        set skipped [status $nodeR mm_merge_filtered_skipped]
        assert_equal 56 [$nodeA dbsize]
        set loglines [count_log_lines -2]
        exec kill -9 [srv -2 pid]
        restart_server -2 true false
        set nodeA [srv -2 client]
        verify_log_message -2 "*Done loading RDB, keys loaded: 51,*" $loglines
        assert {[status $nodeA mm_restart_repair] > 0}
        for {set i 1} {$i <= 5} {incr i} {
            $nodeA set "mm:dc:new:$i" "v$i"
        }
        $nodeR config set requirepass ""
        wait_for_condition 100 100 {
            [$nodeR get mm:dc:new:5] eq {v5}
        } else {
            fail "the forward link of the new process of A did not bring its writes to R"
        }
        $nodeR config set primaryauth ""
        wait_for_condition 300 100 {
            [$nodeA get mm:dc:crash:5] eq {v5} && [$nodeR get mm:dc:crash:5] eq {v5} && [status $nodeA mm_restart_repair] == 0
        } else {
            fail "the restart repair did not complete: A=[$nodeA get mm:dc:crash:5] R=[$nodeR get mm:dc:crash:5] state=[status $nodeA mm_restart_repair]"
        }
        for {set i 1} {$i <= 5} {incr i} {
            assert_equal "v$i" [$nodeR get "mm:dc:crash:$i"]
        }
        assert_morethan [status $nodeR mm_merge_filtered] $filtered
        assert_morethan_equal [expr {[status $nodeR mm_merge_filtered_keys] - $kept}] 5
        assert_morethan_equal [expr {[status $nodeR mm_merge_filtered_skipped] - $skipped}] 51
        assert_equal {v5} [$nodeR get mm:dc:new:5]
        wait_for_digest_match [list $nodeA $nodeB $nodeR]
    }
}
}
}

# In a chain A->B->C, C gets the frames of A only from B (P, the primary of C, has no other link). B tells C the data
# cover of A that its frames on the link carry (REPLCONF mm-relay-data): the data cover of A on C moves without a merge,
# and a repair of the frames that B lost for C sends only the keys of the lost frames. The repair is a merge session (C
# keeps its primary P), and the claims of B count again after it: B starts the data runs of its link to C at the fork
# of the session RDB.
# The test waits for the claims of C on P before it closes the links of C, so the full sync of P from C is filtered.
proc mm_rd_cover_at_max {r id} {
    set p [mm_progress $r $id]
    expr {[dict exists $p data_cover] && [dict get $p max_clock] > 0 && [dict get $p data_cover] >= [dict get $p max_clock]}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeP [srv -3 client]
    set nodeP_host [srv -3 host]
    set nodeP_port [srv -3 port]
    set nodeA [srv -2 client]
    set nodeB [srv -1 client]
    set nodeB_host [srv -1 host]
    set nodeB_port [srv -1 port]
    set nodeC [srv 0 client]
    set nodeC_host [srv 0 host]
    set nodeC_port [srv 0 port]

    test {MM relay data: in a chain the data cover of the first origin on the last node moves with the claims of the relay} {
        $nodeC replicaof add $nodeP_host $nodeP_port
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeB replicaof add $nodeC_host $nodeC_port
        wait_for_condition 100 100 {
            [status $nodeC master_link_status] eq {up} && [status $nodeC master_port] == $nodeP_port
        } else {
            fail "C did not connect to P"
        }
        $nodeC replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port state] eq {up} &&
            [mm_upstream_line_field $nodeC $nodeB_host $nodeB_port state] eq {up}
        } else {
            fail "the chain did not connect"
        }
        $nodeB set mm:rd:b b
        for {set i 1} {$i <= 2000} {incr i} {
            $nodeA set "mm:rd:$i" "v$i"
        }
        $nodeA hset mm:rdh f1 a1
        set idA [mm_origin_id $nodeA]
        wait_for_condition 100 100 {
            [$nodeC dbsize] == 2002 && [dict get [mm_progress $nodeC $idA] data_cover] >= [dict get [mm_progress $nodeC $idA] max_clock]
        } else {
            fail "the data cover of A on C did not get to its writes: [$nodeC dbsize] [mm_progress $nodeC $idA]"
        }
        assert_morethan [status $nodeC mm_data_cover_relay_raises] 0
        set idB [mm_origin_id $nodeB]
        wait_for_condition 100 100 {
            [mm_rd_cover_at_max $nodeP $idA] && [mm_rd_cover_at_max $nodeP $idB]
        } else {
            fail "the claims of C did not move the data covers of A and B on P: [mm_progress $nodeP $idA] [mm_progress $nodeP $idB]"
        }

        $nodeB config set rreplay-pending-max-entries 5
        $nodeC config set requirepass mmtestpass
        $nodeC client kill type normal skipme yes
        $nodeC client kill type replica
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port state] ne {up}
        } else {
            fail "the forward link of B to C did not stop"
        }
        for {set i 1} {$i <= 20} {incr i} {
            $nodeA set "mm:rl:$i" "v$i"
        }
        $nodeA hset mm:rdh f2 a2
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port replay_fullsync_required] == 1
        } else {
            fail "B did not see the overflow: [mm_upstream_line $nodeB $nodeC_host $nodeC_port]"
        }
        set merges_before [status $nodeC mm_merge_filtered]
        set kept_before [status $nodeC mm_merge_filtered_keys]
        set skipped_before [status $nodeC mm_merge_filtered_skipped]
        $nodeC config set requirepass ""
        wait_for_condition 200 100 {
            [$nodeC hget mm:rdh f2] eq {a2} && [$nodeC get mm:rl:20] eq {v20} && [status $nodeC mm_repair_queue] == 0
        } else {
            fail "C did not get the lost frames: [status $nodeC mm_repair_queue]"
        }
        assert_morethan [status $nodeC mm_merge_filtered] $merges_before
        set kept [expr {[status $nodeC mm_merge_filtered_keys] - $kept_before}]
        set skipped [expr {[status $nodeC mm_merge_filtered_skipped] - $skipped_before}]
        assert_range $kept 21 30
        assert_morethan_equal $skipped 2001
        assert_equal $nodeP_port [status $nodeC master_port]
        wait_for_digest_match [list $nodeA $nodeB $nodeC]

        # P has the writes of A only from the claims of C. The writes that C got with the merge are not on the link of C
        # to P: a full sync of P from C, filtered by the data covers of P, must have them.
        set merges_before [status $nodeP mm_merge_filtered]
        $nodeP replicaof add $nodeC_host $nodeC_port
        wait_for_condition 100 100 {
            [status $nodeP master_link_status] eq {up} && [$nodeP get mm:rl:20] eq {v20}
        } else {
            fail "P did not sync from C"
        }
        assert_morethan [status $nodeP mm_merge_filtered] $merges_before
        wait_for_digest_match [list $nodeP $nodeA $nodeB $nodeC]

        for {set i 1} {$i <= 10} {incr i} {
            $nodeA set "mm:ra:$i" "v$i"
        }
        wait_for_condition 100 100 {
            [$nodeC get mm:ra:10] eq {v10} && [dict get [mm_progress $nodeC $idA] data_cover] >= [dict get [mm_progress $nodeC $idA] max_clock]
        } else {
            fail "the data cover of A on C did not move after the repair: [mm_progress $nodeC $idA]"
        }
        wait_for_digest_match [list $nodeP $nodeA $nodeB $nodeC]
    }
}
}
}
}

# The merge counters of each node: merges with changes, merge sessions, full syncs served, filtered merges.
proc mm_push_counters {nodes} {
    set v {}
    foreach n $nodes {
        lappend v [list [status $n mm_merge_replid_changes] [status $n mm_first_contact_merges] [status $n sync_full] [status $n mm_merge_filtered]]
    }
    return $v
}

# Wait until the merge counters of the nodes stay the same for 5 seconds. Return the sum of the merges with changes.
proc mm_push_wait_stable {nodes} {
    set last [mm_push_counters $nodes]
    set since [clock milliseconds]
    set deadline [expr {$since + 60000}]
    while {[clock milliseconds] - $since < 5000} {
        if {[clock milliseconds] > $deadline} {fail "the merges did not stop: $last"}
        after 250
        set now [mm_push_counters $nodes]
        if {$now ne $last} {
            set last $now
            set since [clock milliseconds]
        }
    }
    set sum 0
    foreach c $last {incr sum [lindex $c 0]}
    return $sum
}

# In a chain A->B->C, P (the primary of C) gets the writes of A only from C. A repair merge of C (B lost frames for C)
# brings writes that are not frames on the links of C: C asks P to merge from it, and P gets them without a later write.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeP [srv -3 client]
    set nodeP_host [srv -3 host]
    set nodeP_port [srv -3 port]
    set nodeA [srv -2 client]
    set nodeB [srv -1 client]
    set nodeB_host [srv -1 host]
    set nodeB_port [srv -1 port]
    set nodeC [srv 0 client]
    set nodeC_host [srv 0 host]
    set nodeC_port [srv 0 port]

    test {MM merge push: in a chain the upstream of a node gets the writes that a repair merged into the node} {
        $nodeC replicaof add $nodeP_host $nodeP_port
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeB replicaof add $nodeC_host $nodeC_port
        wait_for_condition 100 100 {
            [status $nodeC master_link_status] eq {up} && [status $nodeC master_port] == $nodeP_port
        } else {
            fail "C did not connect to P"
        }
        $nodeC replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port state] eq {up} &&
            [mm_upstream_line_field $nodeC $nodeB_host $nodeB_port state] eq {up} &&
            [mm_upstream_line_field $nodeC $nodeP_host $nodeP_port state] eq {up}
        } else {
            fail "the chain did not connect"
        }
        $nodeB set mm:mp:b b
        for {set i 1} {$i <= 500} {incr i} {
            $nodeA set "mm:mp:$i" "v$i"
        }
        $nodeA hset mm:mph f1 a1
        set idA [mm_origin_id $nodeA]
        wait_for_condition 100 100 {
            [$nodeP dbsize] == 502 && [$nodeC dbsize] == 502 &&
            [dict get [mm_progress $nodeP $idA] data_cover] >= [dict get [mm_progress $nodeP $idA] max_clock]
        } else {
            fail "P did not get the writes of A: [$nodeP dbsize] [mm_progress $nodeP $idA]"
        }

        $nodeB config set rreplay-pending-max-entries 5
        $nodeC config set requirepass mmtestpass
        $nodeC client kill type normal skipme yes
        $nodeC client kill type replica
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port state] ne {up}
        } else {
            fail "the forward link of B to C did not stop"
        }
        for {set i 1} {$i <= 20} {incr i} {
            $nodeA set "mm:ml:$i" "v$i"
        }
        $nodeA hset mm:mph f2 a2
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port replay_fullsync_required] == 1
        } else {
            fail "B did not see the overflow: [mm_upstream_line $nodeB $nodeC_host $nodeC_port]"
        }
        set pushes [status $nodeC mm_merge_push_requests]
        set filtered [status $nodeP mm_merge_filtered]
        set kept [status $nodeP mm_merge_filtered_keys]
        $nodeC config set requirepass ""
        wait_for_condition 200 100 {
            [$nodeC hget mm:mph f2] eq {a2} && [$nodeC get mm:ml:20] eq {v20} && [status $nodeC mm_repair_queue] == 0
        } else {
            fail "C did not get the lost frames: [status $nodeC mm_repair_queue]"
        }
        wait_for_condition 100 100 {
            [$nodeP hget mm:mph f2] eq {a2} && [$nodeP get mm:ml:20] eq {v20}
        } else {
            fail "P did not get the writes that C merged: [$nodeP get mm:ml:20] [$nodeP hget mm:mph f2]"
        }
        assert_morethan [status $nodeC mm_merge_push_requests] $pushes
        assert_morethan [status $nodeP mm_merge_filtered] $filtered
        # More kept keys are safe: a claim of the relay can come after the start of the session. The filter must still
        # leave out most keys (less than 10% kept).
        assert_range [expr {[status $nodeP mm_merge_filtered_keys] - $kept}] 21 [expr {[$nodeP dbsize] / 10}]
        wait_for_digest_match [list $nodeP $nodeA $nodeB $nodeC]
        mm_push_wait_stable [list $nodeP $nodeA $nodeB $nodeC]
        wait_for_digest_match [list $nodeP $nodeA $nodeB $nodeC]
    }
}
}
}
}

# The chain of the merge push test, but B writes nothing: no frame and no data run of B gets to P, so P has no data cover
# of B. B has no write that P can lack, so the filtered RDB of the push session from C has only the keys of the merge.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeP [srv -3 client]
    set nodeP_host [srv -3 host]
    set nodeP_port [srv -3 port]
    set nodeA [srv -2 client]
    set nodeB [srv -1 client]
    set nodeB_host [srv -1 host]
    set nodeB_port [srv -1 port]
    set nodeC [srv 0 client]
    set nodeC_host [srv 0 host]
    set nodeC_port [srv 0 port]

    test {MM merge push: an origin that wrote nothing does not make the filtered RDB have all keys} {
        $nodeC replicaof add $nodeP_host $nodeP_port
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeB replicaof add $nodeC_host $nodeC_port
        wait_for_condition 100 100 {
            [status $nodeC master_link_status] eq {up} && [status $nodeC master_port] == $nodeP_port
        } else {
            fail "C did not connect to P"
        }
        $nodeC replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port state] eq {up} &&
            [mm_upstream_line_field $nodeC $nodeB_host $nodeB_port state] eq {up} &&
            [mm_upstream_line_field $nodeC $nodeP_host $nodeP_port state] eq {up}
        } else {
            fail "the chain did not connect"
        }
        for {set i 1} {$i <= 500} {incr i} {
            $nodeA set "mm:mz:$i" "v$i"
        }
        $nodeA hset mm:mzh f1 a1
        set idA [mm_origin_id $nodeA]
        wait_for_condition 100 100 {
            [$nodeP dbsize] == 501 && [$nodeC dbsize] == 501 &&
            [dict get [mm_progress $nodeC $idA] data_cover] >= [dict get [mm_progress $nodeC $idA] max_clock] &&
            [dict get [mm_progress $nodeP $idA] data_cover] >= [dict get [mm_progress $nodeP $idA] max_clock]
        } else {
            fail "P and C did not get the writes of A: [$nodeP dbsize] [mm_progress $nodeC $idA] [mm_progress $nodeP $idA]"
        }

        $nodeB config set rreplay-pending-max-entries 5
        $nodeC config set requirepass mmtestpass
        $nodeC client kill type normal skipme yes
        $nodeC client kill type replica
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port state] ne {up}
        } else {
            fail "the forward link of B to C did not stop"
        }
        for {set i 1} {$i <= 20} {incr i} {
            $nodeA set "mm:mzl:$i" "v$i"
        }
        $nodeA hset mm:mzh f2 a2
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port replay_fullsync_required] == 1
        } else {
            fail "B did not see the overflow: [mm_upstream_line $nodeB $nodeC_host $nodeC_port]"
        }
        set filtered [status $nodeP mm_merge_filtered]
        set kept [status $nodeP mm_merge_filtered_keys]
        set refused [status $nodeC mm_merge_filter_refused]
        $nodeC config set requirepass ""
        wait_for_condition 200 100 {
            [$nodeC hget mm:mzh f2] eq {a2} && [$nodeC get mm:mzl:20] eq {v20} && [status $nodeC mm_repair_queue] == 0
        } else {
            fail "C did not get the lost frames: [status $nodeC mm_repair_queue]"
        }
        wait_for_condition 100 100 {
            [$nodeP hget mm:mzh f2] eq {a2} && [$nodeP get mm:mzl:20] eq {v20}
        } else {
            fail "P did not get the writes that C merged: [$nodeP get mm:mzl:20] [$nodeP hget mm:mzh f2]"
        }
        assert_morethan [status $nodeP mm_merge_filtered] $filtered
        # More kept keys are safe: a claim of the relay can come after the start of the session. The filter must still
        # leave out most keys (less than 10% kept).
        assert_range [expr {[status $nodeP mm_merge_filtered_keys] - $kept}] 21 [expr {[$nodeP dbsize] / 10}]
        assert_equal $refused [status $nodeC mm_merge_filter_refused]
        wait_for_digest_match [list $nodeP $nodeA $nodeB $nodeC]
        mm_push_wait_stable [list $nodeP $nodeA $nodeB $nodeC]
        wait_for_digest_match [list $nodeP $nodeA $nodeB $nodeC]
    }
}
}
}
}

# A cycle a -> b -> c -> a (each node has the next as upstream). C is cut off, and B lost the frames of A that it relays
# to C, so C merges from B: the merges that follow (the full syncs of the replicas, the merges that C asks of its
# upstreams) stop when the data is the same.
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

    test {MM merge push: a repair merge in a cycle of three nodes ends with a bounded number of merges} {
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeB replicaof add $nodeC_host $nodeC_port
        $nodeC replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [status $nodeC master_link_status] eq {up} &&
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port state] eq {up}
        } else {
            fail "the cycle did not connect"
        }
        for {set i 1} {$i <= 200} {incr i} {
            $nodeA set "mm:cy:a:$i" "v$i"
            $nodeB set "mm:cy:b:$i" "v$i"
            $nodeC set "mm:cy:c:$i" "v$i"
        }
        wait_for_digest_match [list $nodeA $nodeB $nodeC]
        set before [mm_push_wait_stable [list $nodeA $nodeB $nodeC]]

        $nodeB config set rreplay-pending-max-entries 5
        $nodeC config set primaryauth wrong
        $nodeC client kill type master
        $nodeC config set requirepass mmtestpass
        $nodeC client kill type normal skipme yes
        $nodeC client kill type replica
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port state] ne {up} && [status $nodeC master_link_status] ne {up}
        } else {
            fail "the links of C did not stop"
        }
        for {set i 1} {$i <= 20} {incr i} {
            $nodeA set "mm:cy:lost:$i" "v$i"
        }
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port replay_fullsync_required] == 1
        } else {
            fail "B did not see the overflow: [mm_upstream_line $nodeB $nodeC_host $nodeC_port]"
        }
        set sessions [status $nodeC mm_first_contact_merges]
        $nodeC config set requirepass ""
        $nodeC config set primaryauth ""
        wait_for_condition 200 100 {
            [$nodeC get mm:cy:lost:20] eq {v20} && [status $nodeC mm_first_contact_merges] > $sessions &&
            [status $nodeC mm_repair_queue] == 0 && [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port repair_pending] == 0 &&
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port replay_fullsync_required] == 0
        } else {
            fail "C did not merge the lost frames from B: [status $nodeC mm_repair_queue] [mm_upstream_line $nodeB $nodeC_host $nodeC_port]"
        }
        wait_for_digest_match [list $nodeA $nodeB $nodeC]
        set after [mm_push_wait_stable [list $nodeA $nodeB $nodeC]]
        assert_range [expr {$after - $before}] 0 6
        wait_for_digest_match [list $nodeA $nodeB $nodeC]
    }
}
}
}

# With multi-master-no-forward the stream of the primary has its own writes: its stream claim has its data cover.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeC [srv 0 client]

    test {MM data cover: with multi-master-no-forward the stream claim moves the data cover of the primary, and a full sync sends few keys} {
        $nodeC replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeC master_link_status] eq {up}
        } else {
            fail "C did not connect to A"
        }
        for {set i 1} {$i <= 500} {incr i} {
            $nodeA set "mm:nf:$i" "v$i"
        }
        set own [status $nodeA mm_data_cover_own]
        set idA [mm_origin_id $nodeA]
        wait_for_condition 100 100 {
            [$nodeC dbsize] == 500 && [dict get [mm_progress $nodeC $idA] data_cover] >= $own
        } else {
            fail "the data cover of A on C did not get to its writes: $own [mm_progress $nodeC $idA]"
        }
        set merges [status $nodeC mm_merge_filtered]
        set kept [status $nodeC mm_merge_filtered_keys]
        set skipped [status $nodeC mm_merge_filtered_skipped]
        $nodeA debug change-repl-id
        $nodeC client kill type master
        wait_for_condition 100 100 {
            [status $nodeC mm_merge_filtered] > $merges && [status $nodeC master_link_status] eq {up}
        } else {
            fail "C did not do a filtered full sync"
        }
        assert_lessthan [expr {[status $nodeC mm_merge_filtered_keys] - $kept}] 5
        assert_morethan_equal [expr {[status $nodeC mm_merge_filtered_skipped] - $skipped}] 500
        wait_for_digest_match [list $nodeA $nodeC]
    }
}
}

# A clean restart keeps the frames for a link that is down (the shutdown save) and the data-from clock of the link: the
# upstream moves its data cover of the origin past the frames that the new process sends again, without a merge.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeP [srv -2 client]
    set nodeP_host [srv -2 host]
    set nodeP_port [srv -2 port]
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeR [srv 0 client]
    set nodeR_host [srv 0 host]
    set nodeR_port [srv 0 port]

    test {MM data cover: after a clean restart the queued own frames move the data cover on the upstream without a merge} {
        $nodeR replicaof add $nodeP_host $nodeP_port
        $nodeA replicaof add $nodeP_host $nodeP_port
        wait_for_condition 100 100 {
            [status $nodeR master_link_status] eq {up} && [status $nodeA master_link_status] eq {up}
        } else {
            fail "A and R did not connect to P"
        }
        $nodeR replicaof add $nodeA_host $nodeA_port
        $nodeA replicaof add $nodeR_host $nodeR_port
        wait_for_condition 100 100 {
            [mm_upstream_line_field $nodeA $nodeR_host $nodeR_port state] eq {up}
        } else {
            fail "the forward link of A to R is not up"
        }
        for {set i 1} {$i <= 500} {incr i} {
            $nodeA set "mm:cr:$i" "v$i"
        }
        set idA [mm_origin_id $nodeA]
        wait_for_condition 100 100 {
            [$nodeR dbsize] == 500 && [dict get [mm_progress $nodeR $idA] data_cover] >= [dict get [mm_progress $nodeR $idA] max_clock]
        } else {
            fail "the data cover of A on R did not get to its writes: [mm_progress $nodeR $idA]"
        }
        $nodeR config set requirepass mmtestpass
        $nodeR client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeA $nodeR_host $nodeR_port state] ne {up}
        } else {
            fail "the forward link of A to R did not stop"
        }
        for {set i 1} {$i <= 10} {incr i} {
            $nodeA set "mm:cq:$i" "v$i"
        }
        wait_for_condition 50 100 {
            [$nodeP get mm:cq:10] eq {v10}
        } else {
            fail "P did not get the writes of A"
        }
        set dcover [dict get [mm_progress $nodeR $idA] data_cover]
        restart_server -1 true false 1 save
        set nodeA [srv -1 client]
        assert_equal 0 [status $nodeA mm_restart_repair]
        assert_equal {v10} [$nodeA get mm:cq:10]
        $nodeR config set requirepass ""
        wait_for_condition 100 100 {
            [$nodeR get mm:cq:10] eq {v10} &&
            [dict get [mm_progress $nodeR $idA] data_cover] >= [dict get [mm_progress $nodeR $idA] max_clock] &&
            [dict get [mm_progress $nodeR $idA] data_cover] > $dcover
        } else {
            fail "the data cover of A on R did not get to the frames of the old process: $dcover [mm_progress $nodeR $idA]"
        }

        set merges [status $nodeR mm_merge_filtered]
        set kept [status $nodeR mm_merge_filtered_keys]
        set skipped [status $nodeR mm_merge_filtered_skipped]
        $nodeP debug change-repl-id
        $nodeR client kill type master
        wait_for_condition 100 100 {
            [status $nodeR mm_merge_filtered] > $merges && [status $nodeR master_link_status] eq {up}
        } else {
            fail "R did not do a filtered full sync"
        }
        assert_lessthan [expr {[status $nodeR mm_merge_filtered_keys] - $kept}] 5
        assert_morethan_equal [expr {[status $nodeR mm_merge_filtered_skipped] - $skipped}] 510
        wait_for_digest_match [list $nodeP $nodeA $nodeR]
    }
}
}
}

# A start without data in dir, with the origin ID of multi-master-origin-id: the peers can have frames of that ID that
# this node lacks. Its own data cover stays 0 until the restart repair merged from its upstreams.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-origin-id 0123456789abcdef0123456789abcdef0123a353}} {
    set nodeR [srv -1 client]
    set nodeR_host [srv -1 host]
    set nodeR_port [srv -1 port]
    set nodeA [srv 0 client]
    set nodeA_host [srv 0 host]
    set nodeA_port [srv 0 port]

    test {MM data cover: a start without data and with a configured origin ID waits for the restart repair} {
        $nodeA replicaof add $nodeR_host $nodeR_port
        $nodeR replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeR master_link_status] eq {up}
        } else {
            fail "A and R did not connect"
        }
        for {set i 1} {$i <= 100} {incr i} {
            $nodeA set "mm:ed:$i" "v$i"
        }
        wait_for_condition 100 100 {
            [$nodeR dbsize] == 100
        } else {
            fail "R did not get the writes of A"
        }
        $nodeA config rewrite
        $nodeR config set requirepass mmtestpass
        $nodeR client kill type normal skipme yes
        set dir [lindex [$nodeA config get dir] 1]
        exec kill -9 [srv 0 pid]
        foreach f [glob -nocomplain -directory $dir *.rdb *.local] {
            file delete $f
        }
        restart_server 0 true false
        set nodeA [srv 0 client]
        assert_equal 0 [$nodeA dbsize]
        assert_equal 0123456789abcdef0123456789abcdef0123a353 [mm_origin_id $nodeA]
        assert {[status $nodeA mm_restart_repair] > 0}
        $nodeA set mm:ed:new v
        assert_equal 1 [status $nodeA mm_data_cover_floor_unknown]
        assert_equal 0 [status $nodeA mm_data_cover_own]
        $nodeR config set requirepass ""
        wait_for_condition 300 100 {
            [status $nodeA mm_restart_repair] == 0 && [$nodeA dbsize] == 101 && [$nodeR get mm:ed:new] eq {v}
        } else {
            fail "the restart repair did not complete: [status $nodeA mm_restart_repair] [$nodeA dbsize]"
        }
        assert_equal 0 [status $nodeA mm_data_cover_floor_unknown]
        assert_morethan [status $nodeA mm_data_cover_own] 0
        wait_for_digest_match [list $nodeA $nodeR]
    }
}
}

# X has R as its only upstream (a one-way link), R has the upstream Y. A crash of R after its last save loses the writes
# of X that R applied and ACKed after the save, before R relayed them to Y: the forward link of X does not send them
# again, and the restart repair of R (a merge from Y) does not bring them. After the repair the data cover of X on R
# stays at what R has: the forward link of X moves it only with a data-from clock that X made for the new process of R.
# The merge session that X asks for the new process of R can not connect while X has a password that R does not know;
# when the password goes, R gets the writes.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeX [srv -2 client]
    set nodeY [srv -1 client]
    set nodeY_host [srv -1 host]
    set nodeY_port [srv -1 port]
    set nodeR [srv 0 client]
    set nodeR_host [srv 0 host]
    set nodeR_port [srv 0 port]

    test {MM data cover: after a crash restart from an older RDB and the restart repair, the link of a one-way origin does not raise its data cover past the writes that R lacks} {
        $nodeR replicaof add $nodeY_host $nodeY_port
        $nodeX replicaof add $nodeR_host $nodeR_port
        wait_for_condition 100 100 {
            [status $nodeR master_link_status] eq {up} && [status $nodeX master_link_status] eq {up} &&
            [mm_upstream_line_field $nodeX $nodeR_host $nodeR_port state] eq {up} &&
            [mm_upstream_line_field $nodeR $nodeY_host $nodeY_port state] eq {up}
        } else {
            fail "the links did not connect"
        }
        for {set i 1} {$i <= 20} {incr i} {
            $nodeX set "mm:cr:$i" "v$i"
        }
        set idX [mm_origin_id $nodeX]
        wait_for_condition 100 100 {
            [$nodeR get mm:cr:20] eq {v20} && [$nodeY get mm:cr:20] eq {v20} &&
            [dict get [mm_progress $nodeR $idX] data_cover] >= [dict get [mm_progress $nodeR $idX] max_clock]
        } else {
            fail "the data cover of X on R did not get to its writes: [mm_progress $nodeR $idX]"
        }
        $nodeR config rewrite
        $nodeY config set requirepass mmtestpass
        $nodeY client kill type replica
        $nodeY client kill type normal skipme yes
        wait_for_condition 50 100 {
            [status $nodeR master_link_status] ne {up} && [mm_upstream_line_field $nodeR $nodeY_host $nodeY_port state] ne {up}
        } else {
            fail "the links of R to Y did not stop"
        }
        $nodeR save
        set before [status $nodeX mm_data_cover_own]
        for {set i 1} {$i <= 5} {incr i} {
            $nodeX set "mm:cr:lost:$i" "v$i"
        }
        wait_for_condition 100 100 {
            [$nodeR get mm:cr:lost:5] eq {v5} && [dict get [mm_progress $nodeR $idX] data_cover] > $before
        } else {
            fail "R did not get the writes of X: [mm_progress $nodeR $idX] $before"
        }
        $nodeX config set requirepass mmtestpass
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set nodeR [srv 0 client]
        assert_equal {} [$nodeR get mm:cr:lost:1]
        assert {[status $nodeR mm_restart_repair] > 0}
        $nodeY config set requirepass ""
        wait_for_condition 300 100 {
            [status $nodeR mm_restart_repair] == 0 && [mm_upstream_line_field $nodeX $nodeR_host $nodeR_port state] eq {up}
        } else {
            fail "the restart repair of R did not complete: [status $nodeR mm_restart_repair]"
        }
        $nodeX set mm:cr:after v
        wait_for_condition 100 100 {
            [$nodeR get mm:cr:after] eq {v}
        } else {
            fail "the forward link of X did not bring its new write to R"
        }
        after 2500
        assert_equal {} [$nodeR get mm:cr:lost:1]
        set dc [dict get [mm_progress $nodeR $idX] data_cover]
        if {$dc > $before} {
            fail "the data cover $dc of X on R is above the writes of X that R lacks (their clocks are above $before)"
        }
        assert_morethan [status $nodeR mm_data_cover_fresh_asks] 0
        $nodeX config set requirepass ""
        wait_for_condition 300 100 {
            [$nodeR get mm:cr:lost:5] eq {v5}
        } else {
            fail "the merge session from X did not bring the lost writes to R"
        }
        wait_for_digest_match [list $nodeX $nodeR]
    }
}
}
}

# The same crash of R as above, without a later write and with mm-divergence-repair off: X asks the new process of R
# for a merge session at once (REPLCONF mm-first-contact, when R replies +MMDATAFRESH), so R gets the lost writes of X
# within seconds and not with a later merge.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeX [srv -2 client]
    set nodeY [srv -1 client]
    set nodeY_host [srv -1 host]
    set nodeY_port [srv -1 port]
    set nodeR [srv 0 client]
    set nodeR_host [srv 0 host]
    set nodeR_port [srv 0 port]

    test {MM restart repair: after a crash restart of R, a one-way origin merges its writes that R ACKed after its last save into R at once} {
        $nodeR replicaof add $nodeY_host $nodeY_port
        $nodeX replicaof add $nodeR_host $nodeR_port
        wait_for_condition 100 100 {
            [status $nodeR master_link_status] eq {up} && [status $nodeX master_link_status] eq {up} &&
            [mm_upstream_line_field $nodeX $nodeR_host $nodeR_port state] eq {up} &&
            [mm_upstream_line_field $nodeR $nodeY_host $nodeY_port state] eq {up}
        } else {
            fail "the links did not connect"
        }
        for {set i 1} {$i <= 20} {incr i} {
            $nodeX set "mm:ow:$i" "v$i"
        }
        wait_for_condition 100 100 {
            [$nodeR get mm:ow:20] eq {v20} && [$nodeY get mm:ow:20] eq {v20}
        } else {
            fail "R and Y did not get the writes of X"
        }
        $nodeR config rewrite
        $nodeY config set requirepass mmtestpass
        $nodeY client kill type replica
        $nodeY client kill type normal skipme yes
        wait_for_condition 50 100 {
            [status $nodeR master_link_status] ne {up} && [mm_upstream_line_field $nodeR $nodeY_host $nodeY_port state] ne {up}
        } else {
            fail "the links of R to Y did not stop"
        }
        $nodeR save
        for {set i 1} {$i <= 5} {incr i} {
            $nodeX set "mm:ow:lost:$i" "v$i"
        }
        wait_for_condition 100 100 {
            [$nodeR get mm:ow:lost:5] eq {v5} &&
            [mm_upstream_line_field $nodeX $nodeR_host $nodeR_port replay_pending_frames] == 0
        } else {
            fail "R did not ACK the writes of X"
        }
        assert_equal 0 [status $nodeX mm_restart_merge_requests]
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set nodeR [srv 0 client]
        assert_equal {} [$nodeR get mm:ow:lost:1]
        assert_equal no [lindex [$nodeR config get mm-divergence-repair] 1]
        $nodeY config set requirepass ""
        wait_for_condition 200 100 {
            [$nodeR get mm:ow:lost:5] eq {v5} && [$nodeR get mm:ow:lost:1] eq {v1}
        } else {
            fail "R did not get the writes of X that its old process ACKed: [status $nodeX mm_restart_merge_requests] [status $nodeR mm_first_contact_merges]"
        }
        wait_for_digest_match [list $nodeX $nodeR]
        assert_equal 1 [status $nodeX mm_restart_merge_requests]
        assert_morethan [status $nodeR mm_first_contact_merges] 0
        wait_for_condition 100 100 {
            [mm_upstream_line_field $nodeX $nodeR_host $nodeR_port repair_pending] == 0
        } else {
            fail "X did not get the confirmation of the merge"
        }
    }
}
}
}

# An origin X restarts with clocks that went back (a lower first replay id: rule 7 drops the data cover of X on its
# direct peer P). The replica N of P had the data cover of X at a high clock. N misses a write of the new process of X
# with a clock below that data cover, then gets a filtered full sync from P: the write must be in it. The process tags
# lower the data cover of X on each node that learns of the new process, the replica included.
proc mm_tag_link {level origin boot} {
    set c [valkey_deferring_client $level]
    foreach cmd [list {select 9} {replconf capa rreplay-peer} [list replconf uuid $origin] [list replconf mm-boot $boot]] {
        $c {*}$cmd
        assert_equal OK [$c read]
    }
    return $c
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
    set P [srv -1 client]
    set N [srv 0 client]
    $P select 9
    $N select 9
    set X 6666666666666666666666666666666666666666

    test {MM data cover: after an origin restarts with clocks that went back, a replica that misses a write of the new process gets it in a filtered full sync} {
        $N replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $N master_link_status] eq {up}} else {fail "N has no link to P"}
        wait_for_condition 100 100 {[status $N mm_merge_in_progress] == 0} else {fail "the merge of N does not end"}
        set T [expr {[clock microseconds] - 60000000}]
        set x [mm_tag_link -1 $X 1000000]
        for {set i 0} {$i < 5} {incr i} {
            $x rreplay $X 9 [expr {1000000 + $i}] [expr {$T + $i}] SET mm:tag:old$i v
        }
        for {set i 0} {$i < 5} {incr i} {$x read}
        $x replconf mm-data-from 0
        set reply [$x read]
        if {[regexp {^MMDATAFRESH (\d+)} $reply -> pboot]} {
            $x replconf mm-data-from 0 mm-data-fresh $pboot
            assert_equal OK [$x read]
        }
        $x replconf mm-data-clock [expr {$T + 200}]
        assert_equal OK [$x read]
        wait_for_condition 100 100 {
            [dict get [mm_progress $P $X] data_cover] == $T + 200
        } else {
            fail "the data cover of X on P is [dict get [mm_progress $P $X] data_cover]"
        }
        wait_for_condition 100 100 {
            [dict exists [mm_progress $N $X] data_cover] && [dict get [mm_progress $N $X] data_cover] == $T + 200
        } else {
            fail "the data cover of X on N did not get to [expr {$T + 200}]"
        }
        $x close

        assert_equal OK [$N debug mm-stream-drop 1]
        set x [mm_tag_link -1 $X 500]
        $x rreplay $X 9 500 [expr {$T + 50}] SET mm:tag:new v
        $x read
        assert_equal v [$P get mm:tag:new]
        wait_for_log_messages 0 {"*MM-STREAM-DROP: the last frame to drop*"} 0 50 100
        assert_equal {} [$N get mm:tag:new]
        $x close

        $P debug change-repl-id
        $N client kill type master
        wait_for_condition 100 100 {[status $N master_link_status] eq {up}} else {fail "N has no link to P again"}
        wait_for_condition 100 100 {[status $N mm_merge_in_progress] == 0} else {fail "the merge of N does not end"}
        wait_for_condition 50 100 {[$N get mm:tag:new] eq {v}} else {
            fail "N does not have the write of the new process of X (its clock [expr {$T + 50}] is below the data cover [dict get [mm_progress $N $X] data_cover] of X on N)"
        }
        for {set i 0} {$i < 5} {incr i} {assert_equal v [$N get mm:tag:old$i]}
        assert {[dict get [mm_progress $N $X] data_cover] < $T + 50}
    }
}
}

# A frame of the stream of the primary that the replica rejects (here DEBUG MM-FRAME-REJECT, as a command or a
# module that it does not know) closes the primary link before the frame, so the partial sync sends it
# again. A frame that the replica rejects again is skipped: the link stays, the frame does not go into the stream of the
# replica, the data covers of the later stream claims do not count its write, and a filtered merge session from the
# primary brings its key. The replica of the replica gets the key with the merge, not with the frame. The setup waits
# for a stream claim after the first write of P: the own data cover of P is its MVCC clock, which the clock heartbeat
# of N raises each second, and the next claim carries it, so the data cover of P on N stays one heartbeat below the
# current own data cover of P.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {}}} {
    set P [srv -2 client]
    set N [srv -1 client]
    set R [srv 0 client]
    $N debug mm-frame-reject setnx

    test {MM stream reject: a frame of the stream of the primary that the replica rejects again after a re-send is skipped, and a merge session from the primary brings its key} {
        $N replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {[status $N master_link_status] eq {up}} else {fail "N has no link to P"}
        wait_for_condition 100 100 {[status $N mm_merge_in_progress] == 0} else {fail "the merge of N does not end"}
        $R replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "R has no link to N"}
        set idP [status $P mm_origin_id]
        $P set mm:reject:before v
        set ownP [status $P mm_data_cover_own]
        wait_for_condition 100 100 {
            [$R get mm:reject:before] eq {v} && [status $N mm_data_cover_stream] == 1 &&
            [dict exists [mm_progress $N $idP] data_cover] && [dict get [mm_progress $N $idP] data_cover] >= $ownP
        } else {
            fail "the stream claims of P did not raise the data cover of P on N to $ownP: [$N info multimaster]"
        }
        set loglines [count_log_lines -1]
        set partial [status $P sync_partial_ok]
        set filtered [status $N mm_merge_filtered]
        assert_equal 1 [$P setnx mm:reject:k v]
        $P set mm:reject:after v
        wait_for_condition 100 100 {[$R get mm:reject:after] eq {v}} else {fail "R does not have the write after the frame"}
        set r_has [$R exists mm:reject:k]
        set n_has [$N exists mm:reject:k]
        if {$r_has && !$n_has} {fail "the frame that N rejects went into the stream of N: R has its key, N does not"}
        wait_for_condition 100 100 {
            [$N get mm:reject:k] eq {v} && [status $N mm_stream_reject_repair] == 0 && [status $N mm_merge_in_progress] == 0
        } else {
            fail "N does not have the key of the frame that it rejects: [$N info multimaster]"
        }
        verify_log_message -1 "*is not valid on this node also after a re-send*" $loglines
        verify_log_message -1 "*A merge session from the primary * is queued: it brings the keys of the frame*" $loglines
        assert_equal 1 [status $N mm_stream_rejects]
        assert_equal 1 [status $N mm_stream_reject_resends]
        assert_morethan [status $N mm_data_cover_stream_losses] 0
        assert_morethan [status $N mm_merge_filtered] $filtered
        assert_equal [expr {$partial + 1}] [status $P sync_partial_ok]
        wait_for_condition 100 100 {[$R get mm:reject:k] eq {v}} else {fail "R does not have the key of the frame"}
        wait_for_digest_match [list $P $N $R]
        after 2000
        assert_equal up [status $N master_link_status]
        assert_equal [expr {$partial + 1}] [status $P sync_partial_ok]
        assert_equal 1 [status $N mm_stream_rejects]
        assert_equal 1 [status $N mm_stream_reject_resends]
    }
}
}
}

# A frame that a forward link of a peer sends and the receiver rejects (here DEBUG MM-FRAME-REJECT) stays
# in the replay queue of the sender until its ACK, and the sender sends it again on each new link. The first reject
# closes the link before the frame; the same frame rejected again is skipped: it gets its ACK, the link stays, the
# receiver does not relay it, its data cover of the origin stays below the frame, and the sender merges into the
# receiver (merge push), which brings the key. R has the primary P and the two-way link with S; S writes.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
    set P [srv -2 client]
    set S [srv -1 client]
    set R [srv 0 client]
    $R debug mm-frame-reject setnx

    test {MM link reject: a frame of a forward link that the receiver rejects again after a re-send is skipped with its ACK, and a merge from the sender brings its key} {
        $R replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "R has no link to P"}
        $R replicaof add [srv -1 host] [srv -1 port]
        $S replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $S master_link_status] eq {up}} else {fail "S has no link to R"}
        $S set mm:lreject:before v
        wait_for_condition 100 100 {
            [$P get mm:lreject:before] eq {v} && [status $R mm_merge_in_progress] == 0 && [status $R mm_repair_queue] == 0 &&
            [status $S mm_status] eq {ok} && [status $R mm_status] eq {ok}
        } else {
            fail "the mesh of S and R is not ready: [$R info multimaster]"
        }
        set rport [srv 0 port]
        set loglines_r [count_log_lines 0]
        set loglines_s [count_log_lines -1]
        $S config set repl-diskless-sync-delay 3
        assert_equal 1 [$S setnx mm:lreject:k v]
        $S set mm:lreject:after v
        wait_for_condition 100 100 {[$R get mm:lreject:after] eq {v}} else {
            fail "R does not get the write after the frame that it rejects: [$R info multimaster]"
        }
        wait_for_condition 100 100 {[$P get mm:lreject:after] eq {v}} else {fail "P does not get the write after the frame"}
        assert_equal 0 [$R exists mm:lreject:k]
        assert_equal 0 [$P exists mm:lreject:k]
        assert_equal 1 [status $R mm_link_rejects]
        assert_equal 1 [status $R mm_link_reject_resends]
        assert_equal 1 [status $R mm_link_reject_repair]
        assert_equal syncing [status $R mm_status]
        wait_for_condition 100 100 {
            [$R get mm:lreject:k] eq {v} && [status $R mm_link_reject_repair] == 0 && [status $R mm_repair_queue] == 0
        } else {
            fail "R does not have the key of the frame that it rejects: [$R info multimaster]"
        }
        $S config set repl-diskless-sync-delay 0
        verify_log_message 0 "*on the forward link of peer * is not valid on this node also after a re-send*" $loglines_r
        verify_log_message 0 "*a merge brought the lost frame of origin*" $loglines_r
        verify_log_message -1 "*rejects the frame * of the forward link of this node also after a re-send*" $loglines_s
        wait_for_digest_match [list $P $S $R]
        wait_for_condition 100 100 {
            [status $R mm_status] eq {ok} &&
            [regexp "port=$rport,\[^\r\n\]*replay_pending_frames=0,\[^\r\n\]*repair_pending=0" [$S info multimaster]]
        } else {
            fail "the queue of S for R did not drain or the merge push is not done: [$S info multimaster]"
        }
        after 2000
        assert_equal 1 [status $R mm_link_rejects]
        assert_equal 1 [status $R mm_link_reject_resends]
        assert_equal 0 [status $R mm_stream_rejects]
        assert_equal ok [status $R mm_status]
    }
}
}
}

# One round of the restart tests of a lost frame. R has the primary P and the two-way link with S, and R rejects
# the frames of SETNX (DEBUG MM-FRAME-REJECT).
# S writes a frame that R rejects again after a re-send, so R skips it and keeps a lost clock for S; the merge from S
# waits (repl-diskless-sync-delay on S). R restarts (how: reload is DEBUG RELOAD, rdb is SHUTDOWN SAVE and a start
# from the RDB, aof is a clean shutdown and a start from the AOF). After the start the data cover of S on R must stay
# below the frame (the heartbeats of S do not raise it), R must wait for the merge and ask S for it, and the merge then
# brings the key. P gets the frames of S only by relay from R, so R skipped the frame for P too: the merge with changes
# on R must go on to P (merge push), and all three nodes must have the key. Returns the client of R.
proc mm_lost_restart_round {P S key how} {
    set R [srv 0 client]
    $R debug mm-frame-reject setnx
    set idS [status $S mm_origin_id]
    $S config set repl-diskless-sync-delay 60
    assert_equal 1 [$S setnx $key v]
    $S set $key:after v
    wait_for_condition 100 100 {[$R get $key:after] eq {v} && [status $R mm_link_reject_repair] == 1} else {
        fail "R does not skip the frame of $key: [$R info multimaster]"
    }
    assert_equal 0 [$R exists $key]
    set rport [srv 0 port]
    wait_for_condition 100 100 {[regexp "port=$rport,\[^\r\n\]*replay_pending_frames=0," [$S info multimaster]]} else {
        fail "the queue of S for R does not drain: [$S info multimaster]"
    }
    set lost [dict get [mm_progress $R $idS] data_cover]
    switch $how {
        reload {assert_equal OK [$R debug reload]}
        rdb {restart_server 0 true false 1 save}
        aof {restart_server 0 true false}
    }
    set R [srv 0 client]
    $R select 9
    wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "R has no link to P after the restart ($how)"}
    wait_for_condition 100 100 {
        [regexp "mm_origin_\[0-9\]+:id=$idS,\[^\r\n\]*direct=1" [$R info multimaster]]
    } else {
        fail "the forward link of S to R is not up after the restart ($how): [$R info multimaster]"
    }
    after 1500
    set cover [dict get [mm_progress $R $idS] data_cover]
    if {![$R exists $key] && $cover > $lost} {
        fail "after the restart ($how) the data cover $cover of S on R is past the frame that R lacks (it was $lost)"
    }
    assert_equal 0 [$R exists $key]
    assert_equal 1 [status $R mm_link_reject_repair]
    assert_equal syncing [status $R mm_status]
    $S config set repl-diskless-sync-delay 0
    wait_for_condition 200 100 {
        [$R get $key] eq {v} && [status $R mm_link_reject_repair] == 0 && [status $R mm_merge_in_progress] == 0
    } else {
        fail "the merge after the restart ($how) does not bring the key of the frame that R lacks: [$R info multimaster]"
    }
    wait_for_condition 200 100 {[$P get $key] eq {v}} else {
        fail "P does not get the key of the frame that R lacked after the merge of R ($how): [$R info multimaster]"
    }
    wait_for_digest_match [list $P $S $R]
    return $R
}

# The lost clock of a skipped frame is on the disk (AUX mm-data-cover, the AOF): a restart of the receiver before the
# merge that brings the frame keeps it, so the data cover of the origin stays below the frame and the receiver asks
# the sender again. Without RDB and AOF of the receiver: DEBUG RELOAD and a start from the RDB.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
    set P [srv -2 client]
    set S [srv -1 client]
    set R [srv 0 client]

    test {MM link reject: a restart of the receiver before the merge keeps the lost clock of the skipped frame (DEBUG RELOAD, RDB)} {
        $R replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "R has no link to P"}
        $R replicaof add [srv -1 host] [srv -1 port]
        $S replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $S master_link_status] eq {up}} else {fail "S has no link to R"}
        $S set mm:lost:before v
        wait_for_condition 100 100 {
            [$P get mm:lost:before] eq {v} && [status $R mm_merge_in_progress] == 0 && [status $R mm_repair_queue] == 0 &&
            [status $S mm_status] eq {ok} && [status $R mm_status] eq {ok}
        } else {
            fail "the mesh of S and R is not ready: [$R info multimaster]"
        }
        set R [mm_lost_restart_round $P $S mm:lost:reload reload]
        set R [mm_lost_restart_round $P $S mm:lost:rdb rdb]
    }
}
}
}

# As above, with the AOF on the receiver: a clean shutdown and a start from the AOF.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync everysec active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
    set P [srv -2 client]
    set S [srv -1 client]
    set R [srv 0 client]

    test {MM link reject: a restart of the receiver before the merge keeps the lost clock of the skipped frame (AOF)} {
        $R replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "R has no link to P"}
        $R replicaof add [srv -1 host] [srv -1 port]
        $S replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $S master_link_status] eq {up}} else {fail "S has no link to R"}
        $S set mm:lost:before v
        wait_for_condition 100 100 {
            [$P get mm:lost:before] eq {v} && [status $R mm_merge_in_progress] == 0 && [status $R mm_repair_queue] == 0 &&
            [status $S mm_status] eq {ok} && [status $R mm_status] eq {ok}
        } else {
            fail "the mesh of S and R is not ready: [$R info multimaster]"
        }
        set R [mm_lost_restart_round $P $S mm:lost:aof aof]
    }
}
}
}

# A merge with changes asks the upstreams that get frames of other origins only from this node to merge from it (merge
# push), by the link-state tree of each origin. The record of an origin can be older than its links: a record that S
# sent while its links to R were down stays in a stable LSDB until the next record of S, and its tree does not reach R.
# Such a tree does not tell which upstreams get S only from R, so R floods and pushes. Here R refuses the links of S
# (requirepass) while the merge from S that brings the frame that R skipped waits; P gets the frames of S only by relay
# from R, so P must get the key from a merge push of R.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
    set P [srv -2 client]
    set S [srv -1 client]
    set R [srv 0 client]
    $R debug mm-frame-reject setnx

    test {MM merge push: a merge with changes pushes to an upstream also while the record of the sender does not show its path to this node} {
        $R replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "R has no link to P"}
        $R replicaof add [srv -1 host] [srv -1 port]
        $S replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $S master_link_status] eq {up}} else {fail "S has no link to R"}
        $S set mm:stale:before v
        wait_for_condition 100 100 {
            [$P get mm:stale:before] eq {v} && [status $R mm_merge_in_progress] == 0 && [status $R mm_repair_queue] == 0 &&
            [status $S mm_status] eq {ok} && [status $R mm_status] eq {ok} && [status $R mm_lsdb_stable] == 1
        } else {
            fail "the mesh of S and R is not ready: [$R info multimaster]"
        }
        set digest_mesh [status $R mm_lsdb_digest]
        set loglines_r [count_log_lines 0]
        $S config set repl-diskless-sync-delay 60
        assert_equal 1 [$S setnx mm:stale:k v]
        $S set mm:stale:after v
        wait_for_condition 100 100 {[$R get mm:stale:after] eq {v} && [status $R mm_link_reject_repair] == 1} else {
            fail "R does not skip the frame: [$R info multimaster]"
        }
        wait_for_condition 100 100 {[$P get mm:stale:after] eq {v}} else {fail "P does not get the write after the frame"}
        assert_equal 0 [$P exists mm:stale:k]
        $R config set requirepass mmstalepass
        $R client kill type normal skipme yes
        $R client kill type replica
        wait_for_condition 100 100 {
            [status $S master_link_status] ne {up} && [status $R mm_lsdb_stable] == 1 && [status $P mm_lsdb_stable] == 1 &&
            [status $R mm_lsdb_digest] ne $digest_mesh && [status $R mm_lsdb_digest] eq [status $S mm_lsdb_digest] &&
            [status $R mm_lsdb_digest] eq [status $P mm_lsdb_digest]
        } else {
            fail "the LSDB without the links of S to R is not stable: [$R info multimaster]"
        }
        set pushes [status $R mm_merge_push_requests]
        $S config set repl-diskless-sync-delay 0
        wait_for_condition 200 100 {
            [$R get mm:stale:k] eq {v} && [status $R mm_link_reject_repair] == 0 && [status $R mm_merge_in_progress] == 0
        } else {
            fail "the merge from S does not bring the key of the frame that R lacks: [$R info multimaster]"
        }
        $R config set requirepass ""
        wait_for_condition 100 100 {[status $S master_link_status] eq {up}} else {fail "S has no link to R again"}
        wait_for_condition 200 100 {[$P get mm:stale:k] eq {v}} else {
            fail "P does not get the key that the merge brought to R: R did not push the merge to P (push requests [status $R mm_merge_push_requests], before $pushes)"
        }
        assert_morethan [status $R mm_merge_push_requests] $pushes
        verify_log_message 0 "*it can lack the writes that a merge brought to this node (merge push)*" $loglines_r
        wait_for_digest_match [list $P $S $R]
    }
}
}
}

# A frame of the stream of the primary that the replica skipped after a re-send: a restart of the replica before the
# merge session from the primary keeps the lost clock (the sender is the primary), so the replica queues the merge
# session again after the start, and it brings the key.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync yes repl-diskless-sync-delay 0}} {
    set P [srv -1 client]
    set N [srv 0 client]
    $N debug mm-frame-reject setnx

    test {MM stream reject: a restart of the replica before the merge session keeps the lost clock of the skipped frame and asks the primary again} {
        $N replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $N master_link_status] eq {up}} else {fail "N has no link to P"}
        wait_for_condition 100 100 {[status $N mm_merge_in_progress] == 0} else {fail "the merge of N does not end"}
        $P set mm:slost:before v
        wait_for_condition 100 100 {[$N get mm:slost:before] eq {v}} else {fail "N does not get the write of P"}
        $P config set repl-diskless-sync-delay 60
        assert_equal 1 [$P setnx mm:slost:k v]
        $P set mm:slost:after v
        wait_for_condition 100 100 {
            [$N get mm:slost:after] eq {v} && [status $N mm_stream_reject_repair] == 1 && [status $N mm_stream_rejects] == 1
        } else {
            fail "N does not skip the frame of the stream: [$N info multimaster]"
        }
        assert_equal 0 [$N exists mm:slost:k]
        restart_server 0 true false 1 save
        set N [srv 0 client]
        $N select 9
        wait_for_condition 100 100 {[status $N master_link_status] eq {up}} else {fail "N has no link to P after the restart"}
        wait_for_condition 100 100 {[status $N mm_stream_reject_repair] == 1} else {
            fail "N does not queue the merge session from the primary again after the restart: [$N info multimaster]"
        }
        assert_equal 1 [status $N mm_link_reject_repair]
        assert_equal 0 [$N exists mm:slost:k]
        $P config set repl-diskless-sync-delay 0
        wait_for_condition 200 100 {
            [$N get mm:slost:k] eq {v} && [status $N mm_stream_reject_repair] == 0 && [status $N mm_link_reject_repair] == 0 &&
            [status $N mm_merge_in_progress] == 0
        } else {
            fail "the merge session after the restart does not bring the key of the frame: [$N info multimaster]"
        }
        wait_for_digest_match [list $P $N]
    }
}
}

# A new mesh as in the demo and the container images: three nodes start empty with configured origin IDs and AOF, and
# the mesh comes later with REPLICAOF ADD. The nodes must get ready and take writes without operator action, also when
# one node joins long after the others and when a node has an upstream that it can not reach.
proc mm_fresh_ready {r} {
    wait_for_condition 100 100 {[status $r mm_ready] == 1} else {fail "the node is not ready: [status $r mm_status]"}
}

start_server {tags {"repl external:skip"} overrides {save {} appendonly yes appendfsync everysec active-replica yes multi-master yes replica-read-only no multi-master-origin-id aaaa000000000000000000000000000000000001}} {
start_server {overrides {save {} appendonly yes appendfsync everysec active-replica yes multi-master yes replica-read-only no multi-master-origin-id aaaa000000000000000000000000000000000002}} {
start_server {overrides {save {} appendonly yes appendfsync everysec active-replica yes multi-master yes replica-read-only no multi-master-origin-id aaaa000000000000000000000000000000000003}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set nodes [list $A $B $C]
    set addr [list [list [srv -2 host] [srv -2 port]] [list [srv -1 host] [srv -1 port]] [list [srv 0 host] [srv 0 port]]]

    test {MM fresh mesh: nodes that start empty with configured origin IDs get ready and take writes, also with a late node and an upstream that is down} {
        foreach r $nodes {mm_fresh_ready $r}
        foreach r $nodes {assert_equal OK [$r set mm:fresh:alone:[status $r mm_origin_id] v]}
        assert_equal OK [$C replicaof add 127.0.0.1 [find_available_port 26911 100]]
        $A replicaof add {*}[lindex $addr 1]
        $B replicaof add {*}[lindex $addr 0]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "A and B have no links"
        }
        foreach r [list $A $B $C] {mm_fresh_ready $r}
        assert_equal OK [$A set mm:fresh:ab:a v]
        assert_equal OK [$B set mm:fresh:ab:b v]
        assert_equal OK [$C set mm:fresh:c v]
        wait_for_condition 100 100 {[$B get mm:fresh:ab:a] eq {v} && [$A get mm:fresh:ab:b] eq {v}} else {
            fail "the writes of A and B do not replicate"
        }
        after 3000
        foreach {r i} [list $C 0 $C 1 $A 2 $B 2] {$r replicaof add {*}[lindex $addr $i]}
        wait_for_condition 100 100 {
            [llength [regexp -all -inline {state=up} [$C info multimaster]]] >= 2
        } else {
            fail "C has no links to A and B: [$C info multimaster]"
        }
        foreach r $nodes {mm_fresh_ready $r}
        set i 0
        foreach r $nodes {
            assert_equal OK [$r set mm:fresh:mesh:$i v]
            incr i
        }
        foreach r $nodes {
            foreach k {mm:fresh:ab:a mm:fresh:ab:b mm:fresh:c mm:fresh:mesh:0 mm:fresh:mesh:1 mm:fresh:mesh:2} {
                wait_for_condition 100 100 {[$r get $k] eq {v}} else {fail "$k is not on [status $r mm_origin_id]"}
            }
            foreach id {1 2 3} {
                wait_for_condition 100 100 {[$r get mm:fresh:alone:aaaa00000000000000000000000000000000000$id] eq {v}} else {
                    fail "the write of node $id before the mesh is not on [status $r mm_origin_id]"
                }
            }
        }
        foreach r $nodes {
            assert_equal 1 [status $r mm_ready]
            assert_equal 0 [status $r mm_restart_repair]
        }
    }
}
}
}

# A node keeps the process of its upstream (+MMRELAYDATA) over a new link and over its own clean restart. While it has
# no data run to claim, it sent no claim, so it saw a restart of the upstream only at its first claim with entries, much
# later. Each new link now asks the process again at its first clock heartbeat.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeU [srv -1 client]
    set nodeU_host [srv -1 host]
    set nodeU_port [srv -1 port]
    set nodeA [srv 0 client]
    set nodeA_host [srv 0 host]
    set nodeA_port [srv 0 port]

    test {MM relay data: a new link asks the process of the upstream at once, so a restart of the upstream is seen without a claim with entries} {
        $nodeA replicaof add $nodeU_host $nodeU_port
        $nodeU replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [mm_upstream_line_field $nodeA $nodeU_host $nodeU_port state] eq {up} &&
            [mm_upstream_line_field $nodeA $nodeU_host $nodeU_port mm_clock_sent] >= 3
        } else {
            fail "the forward link of A to U is not up"
        }
        set msg "Upstream $nodeU_host:$nodeU_port runs a new process"
        set sent [mm_upstream_line_field $nodeA $nodeU_host $nodeU_port mm_clock_sent]
        $nodeU client kill type normal skipme yes
        wait_for_condition 100 100 {
            [mm_upstream_line_field $nodeA $nodeU_host $nodeU_port state] eq {up} &&
            [mm_upstream_line_field $nodeA $nodeU_host $nodeU_port mm_clock_sent] >= $sent + 3
        } else {
            fail "the forward link of A to U did not connect again"
        }
        assert_equal 0 [count_log_message 0 $msg]
        set loglines [count_log_lines 0]
        restart_server -1 true false 1 save
        set nodeU [srv -1 client]
        wait_for_log_messages 0 [list "*$msg*"] $loglines 100 100
        assert_equal 1 [count_log_message 0 $msg]
    }
}
}

# A relay asks the process of its upstream (+MMRELAYDATA) at the link up, before the first frame. If the link closes
# before the reply, the data runs stay over the new link while each of their frames is still in the queue: the queue
# sends them again to the process that answers on the new link. Before, the new link ended the runs, and an origin that
# wrote once never got a new run: the data cover of it on the upstream stayed 0. Chain B -> C -> P; P sleeps while the
# first link of C to P comes up and carries the write of B, and C closes that link before P can reply.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeP [srv -2 client]
    set nodeP_host [srv -2 host]
    set nodeP_port [srv -2 port]
    set nodeB [srv -1 client]
    set nodeB_host [srv -1 host]
    set nodeB_port [srv -1 port]
    set nodeC [srv 0 client]
    set nodeC_host [srv 0 host]
    set nodeC_port [srv 0 port]

    test {MM relay data: the data runs stay over a new link that comes before the upstream told its process} {
        $nodeB replicaof add $nodeC_host $nodeC_port
        wait_for_condition 100 100 {
            [mm_upstream_line_field $nodeB $nodeC_host $nodeC_port state] eq {up}
        } else {
            fail "the forward link of B to C did not connect"
        }
        set sleeper [valkey_deferring_client -2]
        $sleeper debug sleep 4
        set loglines [count_log_lines 0]
        $nodeC replicaof add $nodeP_host $nodeP_port
        wait_for_log_messages 0 [list "*Connected multi-master peer forwarding link to $nodeP_host:$nodeP_port*"] $loglines 50 20
        $nodeB set mm:rk:b b
        wait_for_condition 50 20 {
            [$nodeC get mm:rk:b] eq {b} && [mm_upstream_line_field $nodeC $nodeP_host $nodeP_port replay_pending_frames] >= 1
        } else {
            fail "C did not relay the write of B: [mm_upstream_line $nodeC $nodeP_host $nodeP_port]"
        }
        $nodeC client kill addr "$nodeP_host:$nodeP_port"
        assert_equal OK [$sleeper read]
        $sleeper close
        set idB [mm_origin_id $nodeB]
        wait_for_condition 100 100 {
            [$nodeP get mm:rk:b] eq {b} && [mm_rd_cover_at_max $nodeP $idB]
        } else {
            fail "the data cover of B on P did not get to its write: [mm_progress $nodeP $idB]"
        }
        assert_morethan [status $nodeC mm_data_cover_relay_runs_kept] 0
    }
}
}
}

# A fake peer link of server level lvl in db 9: a forward link of origin with its boot, or a relay (origin {}).
proc mmpg_link {lvl origin boot} {
    set c [valkey_deferring_client $lvl]
    set cmds [list {select 9} {replconf capa rreplay-peer}]
    if {$origin ne {}} {lappend cmds [list replconf uuid $origin] [list replconf mm-boot $boot]}
    foreach cmd $cmds {
        $c {*}$cmd
        assert_equal OK [$c read]
    }
    return $c
}

# Send INCRBY d of key as MMOP frames with the replay ids rids on the link c, at the clock ts + rid.
proc mmpg_incr {c origin rids key d ts} {
    foreach i $rids {$c rreplay $origin 9 $i [expr {$ts + $i}] MMOP $key [expr {$ts + $i}] $origin INCRBY $d}
    mm_peer_acks $c $rids
}

# Push the frames of origin out of the dedupe window of the node of the relay link c.
proc mmpg_flush_window {c other ts} {
    set ids {}
    for {set i 1} {$i <= 10001} {incr i} {lappend ids $i}
    foreach i $ids {$c rreplay $other 9 $i [expr {$ts + $i}] SET mm:gone:w $i}
    mm_peer_acks $c $ids
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM progress: a copy of a partial write of an origin whose progress went is not applied again, also on a node that syncs from this node} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        set origin 7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d
        set ts [clock microseconds]
        set direct [mmpg_link -1 $origin 1]
        set relay [mmpg_link -1 {} 0]
        mmpg_incr $direct $origin {1 2 3} mm:gone:c 5 $ts
        assert_equal 15 [$A get mm:gone:c]
        $direct close
        mmpg_flush_window $relay 7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e $ts
        wait_for_condition 150 100 {![catch {$A multimaster forget $origin}]} else {
            fail "the origin was not forgotten"
        }
        assert_equal OK [$A debug mm-ops-gc [expr {$ts + 1000000}]]
        assert_equal 0 [$A debug mm-ops-digest mm:gone:c]
        set dropped [status $A rreplay_range_dropped]
        mmpg_incr $relay $origin {2} mm:gone:c 5 $ts
        assert_equal 15 [$A get mm:gone:c]
        assert_equal [expr {$dropped + 1}] [status $A rreplay_range_dropped]
        $relay close

        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $B master_link_status] eq {up} && [$B get mm:gone:c] eq {15}} else {
            fail "B did not sync from A"
        }
        set relayB [mmpg_link 0 {} 0]
        set dropped [status $B rreplay_range_dropped]
        mmpg_incr $relayB $origin {3} mm:gone:c 5 $ts
        assert_equal 15 [$B get mm:gone:c]
        assert_equal [expr {$dropped + 1}] [status $B rreplay_range_dropped]
        $relayB close
    }

    test {MM progress: a new process of an origin whose progress went, with lower replay ids, gets its new frames applied} {
        set A [srv -1 client]
        $A select 9
        set origin 7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f
        set ts [clock microseconds]
        set direct [mmpg_link -1 $origin 1]
        mmpg_incr $direct $origin {1 2 3} mm:gone:d 5 $ts
        $direct close
        set age [lindex [$A config get mvcc-tombstone-max-age] 1]
        $A config set mvcc-tombstone-max-age 1
        wait_for_condition 100 100 {![string match "*id=$origin*" [$A info multimaster]]} else {
            fail "the progress of the origin did not go"
        }
        $A config set mvcc-tombstone-max-age $age
        set direct [mmpg_link -1 $origin 2]
        wait_for_log_messages -1 [list "*Origin $origin started with replay id 2, not higher than the replay ids of its earlier progress*"] 0 100 100
        mmpg_incr $direct $origin {2} mm:gone:d 7 [clock microseconds]
        assert_equal 22 [$A get mm:gone:d]
        $direct close
    }
}
}

# A 3-node mesh of nodes that start empty with configured origin IDs (as the lab and the container images). N3 is the
# primary of no node, so it never serves an RDB before the cut. Its data cover moves on N1 and N2 with its links from
# the start (spec 007 D15 rule 14), so after a cut of N3 and N1 the RDB of N3 for the repair of N1 leaves out the keys
# that N1 has. N1 then has new data, and its replica N2 does a full sync with merge from it after its
# repl-diskless-sync-delay while N1 takes writes: the GC of N1 stops at the covers of the waiting replica, so that RDB
# is filtered too.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-origin-id 4130000000000000000000000000000000000001}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-origin-id 4130000000000000000000000000000000000002}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-origin-id 4130000000000000000000000000000000000003}} {
    set N1 [srv -2 client]
    set N1_host [srv -2 host]
    set N1_port [srv -2 port]
    set N2 [srv -1 client]
    set N2_host [srv -1 host]
    set N2_port [srv -1 port]
    set N3 [srv 0 client]
    set N3_host [srv 0 host]
    set N3_port [srv 0 port]

    test {MM data cover: an origin that never served an RDB has a data cover on each node, and its repair RDB after a cut is filtered} {
        $N1 replicaof add $N2_host $N2_port
        $N1 replicaof add $N3_host $N3_port
        $N2 replicaof add $N1_host $N1_port
        $N2 replicaof add $N3_host $N3_port
        $N3 replicaof add $N1_host $N1_port
        $N3 replicaof add $N2_host $N2_port
        wait_for_condition 300 100 {
            [s -2 master_link_status] eq {up} && [s -1 master_link_status] eq {up} && [s 0 master_link_status] eq {up} &&
            [s -2 active_upstream_runtime_links] == 2 && [s -1 active_upstream_runtime_links] == 2 &&
            [s 0 active_upstream_runtime_links] == 2 && [s 0 master_port] == $N1_port
        } else {
            fail "the mesh links are not up"
        }
        for {set i 0} {$i < 200} {incr i} {
            $N1 set mm:dc0:1:$i a$i
            $N2 set mm:dc0:2:$i b$i
            $N3 set mm:dc0:3:$i c$i
        }
        set id3 [mm_origin_id $N3]
        wait_for_condition 300 100 {
            [$N1 debug digest] eq [$N2 debug digest] && [$N1 debug digest] eq [$N3 debug digest] &&
            [dict get [mm_progress $N1 $id3] data_cover] >= [dict get [mm_progress $N1 $id3] max_clock] &&
            [dict get [mm_progress $N2 $id3] data_cover] >= [dict get [mm_progress $N2 $id3] max_clock] &&
            [s -2 mvcc_gc_progress_clock] > 0 && [s 0 mvcc_gc_progress_clock] > 0
        } else {
            fail "N1 and N2 have no data cover of N3: [mm_progress $N1 $id3] [mm_progress $N2 $id3]"
        }
        assert_equal 0 [s 0 sync_full]

        # The cut of N3 and N1: N3 cannot log in to N1 (N1 has a password that only N2 has as masterauth), and N2 relays
        # no frame of N3 to N1 (multi-master-no-forward). N2 stays the primary of N1 and a replica of N1.
        $N1 config set repl-diskless-sync-delay 5
        $N3 config set rreplay-pending-max-entries 5
        $N2 config set multi-master-no-forward yes
        $N2 config set masterauth mmtestpass
        $N1 config set requirepass mmtestpass
        $N1 client kill type normal skipme yes
        $N1 client kill type replica
        wait_for_condition 100 100 {
            [mm_upstream_line_field $N3 $N1_host $N1_port state] ne {up} && [s -1 master_link_status] eq {up} &&
            [s -1 master_port] == $N1_port && [s -2 connected_slaves] == 1
        } else {
            fail "the forward link of N3 to N1 did not stop, or N2 is not a replica of N1"
        }
        set dropped [mm_upstream_line_field $N3 $N1_host $N1_port replay_pending_dropped]
        for {set i 0} {$i < 20} {incr i} {
            $N3 set mm:dc0:cut:$i x$i
        }
        mm_wait_lost_frames $N3 $N1_host $N1_port $dropped
        wait_for_condition 100 100 {
            [$N2 get mm:dc0:cut:19] eq {x19}
        } else {
            fail "N2 did not get the writes of N3"
        }
        assert_equal {} [$N1 get mm:dc0:cut:0]
        set rdbs3 [s 0 mm_merge_filter_rdbs]
        set refused3 [s 0 mm_merge_filter_refused]
        set filtered1 [s -2 mm_merge_filtered]
        set filtered2 [s -1 mm_merge_filtered]
        set kept1 [s -2 mm_merge_filtered_keys]
        set refused1 [s -2 mm_merge_filter_refused]
        set rdbs1 [s -2 mm_merge_filter_rdbs]
        set holds1 [s -2 mm_merge_filter_gc_holds]
        # With multi-master-no-forward the stream of N1 has no frames of N3, so the replica N2 cannot switch to the new
        # stream of N1 after its merge (MM-SWITCH): it does a full sync with merge.
        $N1 config set multi-master-no-forward yes
        $N1 config set requirepass ""
        $N2 config set masterauth ""
        $N2 config set multi-master-no-forward no
        wait_for_condition 300 100 {
            [$N1 get mm:dc0:cut:19] eq {x19} && [s -2 mm_merge_filtered] > $filtered1
        } else {
            fail "N1 did not merge the RDB of N3: [s -2 mm_merge_filtered] [s 0 mm_merge_filter_refused]"
        }
        assert_morethan [s 0 mm_merge_filter_rdbs] $rdbs3
        assert_equal $refused3 [s 0 mm_merge_filter_refused]
        assert_range [expr {[s -2 mm_merge_filtered_keys] - $kept1}] 20 [expr {[$N1 dbsize] / 10}]
    }

    test {MM data cover: the full sync of a replica of a node after its merge is filtered, also with writes in the sync delay} {
        if {![info exists holds1]} {fail "the test before did not get to the cut"}
        for {set i 0} {$i < 70} {incr i} {
            $N1 set mm:dc0:delay:$i d$i
            after 100
        }
        wait_for_condition 300 100 {
            [s -1 mm_merge_filtered] > $filtered2 && [s -1 master_link_status] eq {up} && [s -2 rdb_bgsave_in_progress] == 0
        } else {
            fail "N2 did not merge a filtered RDB of N1: [s -1 mm_merge_filtered] [s -2 mm_merge_filter_refused]"
        }
        $N1 config set repl-diskless-sync-delay 0
        $N1 config set multi-master-no-forward no
        wait_for_digest_match [list $N1 $N2 $N3]
        mm_push_wait_stable [list $N1 $N2 $N3]
        wait_for_digest_match [list $N1 $N2 $N3]
        assert_equal $refused1 [s -2 mm_merge_filter_refused]
        assert_morethan [s -2 mm_merge_filter_gc_holds] $holds1
        assert_equal {x19 d69} [list [$N2 get mm:dc0:cut:19] [$N2 get mm:dc0:delay:69]]
    }
}
}
}

# A repair sync that multi-master drops while it is not active must not keep the gap of its origin: when multi-master is
# active again, the peer asks again, and the progress of the origin, the GC by progress and the epoch close go on. B has
# A as upstream on a one-way link, so only B asks for the merge of its writes from before the link.
set mm_drop_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0 enable-debug-command yes}
start_server [list tags {"repl external:skip"} overrides $mm_drop_overrides] {
start_server [list overrides $mm_drop_overrides] {
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeB [srv 0 client]
    set idB [mm_origin_id $nodeB]

    test {MM repair: a sync dropped while multi-master is not active ends the gap of its origin, and the peer asks for it again} {
        assert_equal OK [$nodeA debug mm-repair-pause 1]
        $nodeB set mm:drop:b v
        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 200 100 {
            [count_log_message -1 "origin $idB) has this node as upstream on a one-way link.*A merge session from it is queued"] == 1 &&
            [status $nodeA mm_repair_queue] == 1 && [dict get [mm_progress $nodeA $idB] gap] == 1
        } else {
            fail "A did not queue the merge session from B: [status $nodeA mm_repair_queue] [mm_progress $nodeA $idB]"
        }

        $nodeA config set multi-master no
        wait_for_condition 50 100 {
            [status $nodeA mm_repair_queue] == 0
        } else {
            fail "A did not drop its queue"
        }
        $nodeA config set multi-master yes
        assert_equal OK [$nodeA debug mm-repair-pause 0]

        wait_for_condition 300 100 {
            [status $nodeA mm_repair_queue] == 0 && [dict get [mm_progress $nodeA $idB] gap] == 0 &&
            [$nodeA get mm:drop:b] eq {v} && [mm_upstream_line_field $nodeB $nodeA_host $nodeA_port repair_pending] == 0
        } else {
            fail "the gap of B on A stays: [status $nodeA mm_repair_queue] [mm_progress $nodeA $idB] [mm_upstream_line $nodeB $nodeA_host $nodeA_port]"
        }
        verify_log_message -1 "*the forward link of origin $idB closes, so the peer asks again*" 0
        assert_equal 2 [count_log_message -1 "origin $idB) has this node as upstream on a one-way link.*A merge session from it is queued"]

        set clock [dict get [mm_progress $nodeA $idB] clock]
        set closed [status $nodeA mm_epoch_closed]
        wait_for_condition 100 100 {
            [dict get [mm_progress $nodeA $idB] clock] > $clock && [status $nodeA mm_epoch_closed] > $closed
        } else {
            fail "the progress of B on A or the epoch close of A does not move: [mm_progress $nodeA $idB] [status $nodeA mm_epoch_closed]"
        }
        set count [status $nodeA mvcc_key_clock_entries]
        $nodeA set mm:drop:gone v
        $nodeA del mm:drop:gone
        wait_for_condition 100 100 {
            [status $nodeA mvcc_key_clock_entries] == $count
        } else {
            fail "GC by progress on A does not remove the tombstone: [status $nodeA mvcc_gc_progress_clock]"
        }
        wait_for_digest_match [list $nodeA $nodeB]
    }
}
}

# The data cover of an origin that starts empty with a configured origin ID (it can have had an earlier process), or whose
# upstream starts so, moves with its forward link from the start, also if the origin takes writes before that start is
# complete. DEBUG MM-REPAIR-PAUSE stops the merges into the upstream, so only the link can move the data cover.
set mm_fresh_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}
start_server [list tags {"repl external:skip"} overrides $mm_fresh_overrides] {
start_server [list overrides $mm_fresh_overrides] {
start_server [list overrides [concat $mm_fresh_overrides {multi-master-origin-id 5830000000000000000000000000000000000003}]] {
    set N1 [srv -2 client]
    set N1_host [srv -2 host]
    set N1_port [srv -2 port]
    set N2 [srv -1 client]
    set N2_host [srv -1 host]
    set N2_port [srv -1 port]
    set N3 [srv 0 client]
    set N3_host [srv 0 host]
    set N3_port [srv 0 port]
    set id2 [mm_origin_id $N2]
    set id3 [mm_origin_id $N3]

    test {MM data cover: own writes before the first full sync of an empty origin do not stop its data cover on its upstream} {
        assert_equal OK [$N1 debug mm-repair-pause 1]
        $N1 config set repl-diskless-sync-delay 3
        assert_equal 1 [status $N3 mm_data_cover_floor_unknown]
        $N3 replicaof add $N1_host $N1_port
        wait_for_log_messages 0 [list "*Connected multi-master peer forwarding link to $N1_host:$N1_port*"] 0 100 20
        for {set i 0} {$i < 10} {incr i} {$N3 set mm:fresh:a:$i v$i}
        wait_for_condition 50 20 {
            [$N1 get mm:fresh:a:9] eq {v9}
        } else {
            fail "N1 did not get the writes of N3"
        }
        assert_equal 1 [status $N3 mm_data_cover_floor_unknown]
        wait_for_condition 100 100 {
            [status $N3 mm_data_cover_floor_unknown] == 0
        } else {
            fail "N3 did not complete its full sync"
        }
        wait_for_condition 50 100 {
            [dict get [mm_progress $N1 $id3] data_cover] >= [dict get [mm_progress $N1 $id3] max_clock]
        } else {
            fail "N1 has no data cover of N3: [mm_progress $N1 $id3]"
        }
        assert_equal 0 [status $N3 sync_full]
        $N1 config set repl-diskless-sync-delay 0
        assert_equal OK [$N1 debug mm-repair-pause 0]
    }

    test {MM data cover: own writes before the reply of an upstream that started empty do not stop the data cover on it} {
        wait_for_condition 100 100 {
            [status $N3 master_link_status] eq {up}
        } else {
            fail "the primary link of N3 is not up"
        }
        $N3 replicaof add $N2_host $N2_port
        wait_for_log_messages 0 [list "*Connected multi-master peer forwarding link to $N2_host:$N2_port*"] 0 100 20
        assert_equal 0 [status $N2 mm_frame_clock]
        assert_equal OK [$N3 debug mm-repair-pause 1]
        # N2 connects while N3 sleeps, so its writes come before +MMDATAFRESH.
        set rd [valkey_deferring_client 0]
        $rd debug sleep 2
        $rd flush
        after 200
        $N2 replicaof add $N3_host $N3_port
        wait_for_log_messages -1 [list "*Connected multi-master peer forwarding link to $N3_host:$N3_port*"] 0 100 20
        for {set i 0} {$i < 10} {incr i} {$N2 set mm:fresh:b:$i v$i}
        assert_equal OK [$rd read]
        $rd close
        wait_for_condition 50 100 {
            [$N3 get mm:fresh:b:9] eq {v9} &&
            [dict get [mm_progress $N3 $id2] data_cover] >= [dict get [mm_progress $N3 $id2] max_clock]
        } else {
            fail "N3 has no data cover of N2: [mm_progress $N3 $id2]"
        }
        assert_morethan [status $N3 mm_data_cover_fresh_asks] 0
        assert_equal OK [$N3 debug mm-repair-pause 0]
    }
}
}
}

# The same start of an origin whose earlier process has a write that only N1 has: the data cover of the origin on N2 must
# not go past that write, also with new writes before the full sync of the origin, until N2 merges it.
start_server [list tags {"repl external:skip"} overrides $mm_fresh_overrides] {
start_server [list overrides $mm_fresh_overrides] {
    set N1 [srv -1 client]
    set N1_host [srv -1 host]
    set N1_port [srv -1 port]
    set N2 [srv 0 client]
    set N2_host [srv 0 host]
    set N2_port [srv 0 port]
    set id 5830000000000000000000000000000000000004
    set mm_same_id [concat $mm_fresh_overrides [list multi-master-origin-id $id]]

    start_server [list overrides $mm_same_id] {
        r replicaof add $N1_host $N1_port
        r set mm:fresh:old lost
        wait_for_condition 100 50 {
            [$N1 get mm:fresh:old] eq {lost}
        } else {
            fail "N1 did not get the write of the first process"
        }
    }
    start_server [list overrides $mm_same_id] {
        test {MM data cover: a write of an earlier process of an empty origin stops its data cover on a node that lacks the write} {
            assert_equal OK [$N2 debug mm-repair-pause 1]
            $N1 config set repl-diskless-sync-delay 3
            r replicaof add $N1_host $N1_port
            r replicaof add $N2_host $N2_port
            wait_for_log_messages 0 [list "*Connected multi-master peer forwarding link to $N1_host:$N1_port*"] 0 100 20
            wait_for_log_messages 0 [list "*Connected multi-master peer forwarding link to $N2_host:$N2_port*"] 0 100 20
            for {set i 0} {$i < 10} {incr i} {r set mm:fresh:new:$i v$i}
            wait_for_condition 100 100 {
                [status r mm_data_cover_floor_unknown] == 0 && [r get mm:fresh:old] eq {lost} &&
                [$N2 get mm:fresh:new:9] eq {v9}
            } else {
                fail "the origin did not complete its full sync"
            }
            r set mm:fresh:new:after v
            after 2500
            assert_equal {} [$N2 get mm:fresh:old]
            assert_equal 0 [dict get [mm_progress $N2 $id] data_cover]
            assert_equal OK [$N2 debug mm-repair-pause 0]
            wait_for_condition 300 100 {
                [$N2 get mm:fresh:old] eq {lost} &&
                [dict get [mm_progress $N2 $id] data_cover] >= [dict get [mm_progress $N2 $id] max_clock]
            } else {
                fail "N2 did not merge the write of the earlier process: [mm_progress $N2 $id]"
            }
        }
    }
}
}

# The write of the earlier process is only on N2, and the origin starts empty and has only N1 as upstream: neither the
# origin nor N1 knows of an earlier process. N1 must get the write when it connects to N2, and N2 must keep it.
foreach early {0 1} {
start_server [list tags {"repl external:skip"} overrides $mm_fresh_overrides] {
start_server [list overrides $mm_fresh_overrides] {
    set N1 [srv -1 client]
    set N1_host [srv -1 host]
    set N1_port [srv -1 port]
    set N2 [srv 0 client]
    set N2_host [srv 0 host]
    set N2_port [srv 0 port]
    set id 583000000000000000000000000000000000000[expr {5 + $early}]
    set mm_same_id [concat $mm_fresh_overrides [list multi-master-origin-id $id]]

    start_server [list overrides $mm_same_id] {
        r replicaof add $N2_host $N2_port
        r set mm:fresh:old lost
        wait_for_condition 100 50 {
            [$N2 get mm:fresh:old] eq {lost}
        } else {
            fail "N2 did not get the write of the first process"
        }
    }
    start_server [list overrides $mm_same_id] {
        test "MM data cover: a write of an earlier process that only a third node has gets to a node with a data cover of the new process (writes before the sync: $early)" {
            $N1 config set repl-diskless-sync-delay 2
            r replicaof add $N1_host $N1_port
            if {$early} {r set mm:fresh:early v}
            wait_for_condition 100 100 {
                [status r mm_data_cover_floor_unknown] == 0
            } else {
                fail "the origin did not complete its full sync"
            }
            $N1 config set repl-diskless-sync-delay 0
            r set mm:fresh:new v
            wait_for_condition 50 100 {
                [$N1 get mm:fresh:new] eq {v} && [dict get [mm_progress $N1 $id] data_cover] > 0
            } else {
                fail "N1 has no data cover of the origin: [mm_progress $N1 $id]"
            }
            assert_equal {} [$N1 get mm:fresh:old]
            $N1 replicaof add $N2_host $N2_port
            $N2 replicaof add $N1_host $N1_port
            wait_for_condition 150 100 {
                [$N1 get mm:fresh:old] eq {lost} && [$N2 get mm:fresh:new] eq {v}
            } else {
                fail "N1 did not get the write of the earlier process: [mm_progress $N1 $id]"
            }
            assert_equal lost [$N2 get mm:fresh:old]
        }
    }
}
}
}

# The queue cap of S drops sent frames that still wait for their ACK: own frames, and frames of X that S relays to U. The
# proxy of U holds the data of the link for 3 seconds in each direction, so the frames and the ACKs need 6 seconds. The
# frames are on the link before each later command, so the clock heartbeats and the relay claims go on: U gets its data
# covers of S and X before S gets the first ACK. If the link stops in that time, U did not read the heartbeats that came
# after the lost frames: its data covers stay below the lost writes, and the repair brings them. U refuses frames after
# ACL SETUSER: it reads no command after such a frame, so the refused write does not count as in its data. The links go
# one way (X to S to U): the stream of a primary also brings data covers.
set mm_capped_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-flow-control no}

# Write 5 keys on S and then 20 on X for U, with the link from S to U slow. Return a clock after the writes when the
# queue of S for U has only the last 10 frames. S takes no write while the queue of its primary U is full.
proc mm_capped_writes {X S prefix peer} {
    for {set i 0} {$i < 5} {incr i} {$S set $prefix:s:$i v}
    for {set i 0} {$i < 20} {incr i} {$X set $prefix:x:$i v}
    wait_for_condition 50 20 {[llength [$S keys $prefix:*]] == 25} else {fail "S did not get the writes of X"}
    set clock [expr {[clock microseconds] + 1000}]
    assert_equal 10 [mm_upstream_line_field $S {*}$peer replay_pending_frames]
    return $clock
}

if {[mm_net_supported]} {
start_server [list tags {"repl external:skip"} overrides $mm_capped_overrides] {
start_server [list overrides $mm_capped_overrides] {
start_server [list overrides $mm_capped_overrides] {
    test {MM data cover: the heartbeats and the relay claims go on while sent frames that the queue cap dropped wait for an ACK, and cover no lost frame} {
        set X [srv -2 client]
        set S [srv -1 client]
        set U [srv 0 client]
        set net [mm_net_setup {-2 -1 0}]
        set peer [mm_net_addr $net 2]
        $S config set rreplay-pending-max-entries 10
        set xid [mm_origin_id $X]
        set sid [mm_origin_id $S]
        $X replicaof add {*}[mm_net_addr $net 1]
        $X set first:x v
        $S set first:s v
        wait_for_condition 100 100 {[$S exists first:x] == 1} else {fail "S did not get the write of X"}
        $S replicaof add {*}$peer
        set clock [clock microseconds]
        wait_for_condition 100 100 {
            [$U exists first:x first:s] == 2 && [dict get [mm_progress $U $xid] data_cover] > $clock && [dict get [mm_progress $U $sid] data_cover] > $clock
        } else {
            fail "U has no data cover of X and S: [mm_progress $U $xid] [mm_progress $U $sid]"
        }

        mm_net_control [lindex $net 2] "delay 3000"
        set clock [mm_capped_writes $X $S up $peer]
        wait_for_condition 100 50 {
            [dict get [mm_progress $U $xid] data_cover] > $clock && [dict get [mm_progress $U $sid] data_cover] > $clock
        } else {
            fail "the data covers of X and S on U do not get to $clock: [mm_progress $U $xid] [mm_progress $U $sid]"
        }
        assert_equal 10 [mm_upstream_line_field $S {*}$peer replay_pending_frames]
        assert_equal 25 [llength [$U keys up:*]]
        wait_for_condition 100 100 {[mm_upstream_line_field $S {*}$peer replay_pending_frames] == 0} else {fail "the ACKs did not come"}
        foreach field {replay_pending_dropped replay_fullsync_required repair_pending} {
            assert_equal 0 [mm_upstream_line_field $S {*}$peer $field]
        }

        set sent [mm_upstream_line_field $S {*}$peer mm_clock_sent]
        set before [clock microseconds]
        mm_capped_writes $X $S cut $peer
        wait_for_condition 50 20 {[mm_upstream_line_field $S {*}$peer mm_clock_sent] > $sent} else {fail "no heartbeat"}
        mm_net_cut $net {1} {2} reject
        mm_net_control [lindex $net 2] "delay 0"
        wait_for_condition 50 100 {[mm_upstream_line_field $S {*}$peer replay_pending_dropped] >= 15} else {fail "no lost frames"}
        assert_equal {} [$U keys cut:*]
        foreach id [list $xid $sid] {assert {[dict get [mm_progress $U $id] data_cover] < $before}}
        mm_net_heal $net
        wait_for_condition 200 100 {[llength [$U keys cut:*]] == 25} else {fail "U has [llength [$U keys cut:*]] of 25 keys"}
        wait_for_condition 200 100 {
            [mm_upstream_line_field $S {*}$peer repair_pending] == 0 &&
            [dict get [mm_progress $U $xid] data_cover] > $before && [dict get [mm_progress $U $sid] data_cover] > $before
        } else {
            fail "the data covers of X and S on U do not move after the repair: [mm_progress $U $xid] [mm_progress $U $sid]"
        }

        mm_net_control [lindex $net 2] "delay 1500"
        $U acl setuser default -rreplay
        set before [clock microseconds]
        mm_capped_writes $X $S acl $peer
        wait_for_condition 100 100 {[mm_upstream_line_field $S {*}$peer replay_fullsync_required] == 1 || [mm_upstream_line_field $S {*}$peer repair_pending] == 1} else {fail "U did not refuse the frames"}
        assert_equal {} [$U keys acl:*]
        foreach id [list $xid $sid] {assert {[dict get [mm_progress $U $id] data_cover] < $before}}
        $U acl setuser default +rreplay
        mm_net_control [lindex $net 2] "delay 0"
        wait_for_condition 300 100 {[llength [$U keys acl:*]] == 25} else {fail "U has [llength [$U keys acl:*]] of 25 keys"}
        wait_for_digest_match [list $X $S $U]
        mm_net_stop $net
    }
}
}
}
}
