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
        assert_equal 1 [dict get [mm_progress $nodeB $idC] direct]
        assert {[status $nodeC mm_origin_members] ne [status $nodeB mm_origin_members]}
        assert_equal 0 [status $nodeC mm_origin_closed]
        assert_equal 0 [status $nodeC mvcc_gc_progress_clock]
        wait_for_condition 50 100 {
            [dict get [mm_progress $nodeB $idC] heartbeat] == 1
        } else {
            fail "no heartbeat of C on B"
        }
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

# Return the master_N line of node r for the upstream host:port.
proc mm_upstream_line {r host port} {
    foreach line [split [$r info multimaster] "\r\n"] {
        if {[string match "master_*:host=$host,port=$port,*" $line]} {return $line}
    }
    return {}
}

proc mm_upstream_line_field {r host port field} {
    if {![regexp "$field=(\[^,\r\n\]+)" [mm_upstream_line $r $host $port] -> value]} {return {}}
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

    test {MM repair: lost frames get to the peer with a sync, also after a restart of the sender} {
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
        assert_equal 1 [mm_upstream_line_field $nodeA $nodeC_host $nodeC_port repair_pending]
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
        verify_log_message 0 "*lost frames for this node. A sync from it is queued*" 0
        verify_log_message 0 "*Sync from peer*completed*" 0
        assert_equal $nodeA_port [status $nodeC master_port]
        assert_equal $nodeA_host [status $nodeC master_host]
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

        exec kill -9 [srv -2 pid]
        restart_server -2 true false
        set nodeA [srv -2 client]
        assert_equal {} [$nodeA get mm:crash:5]
        assert {[status $nodeA mm_restart_repair] > 0}
        assert_equal 0 [status $nodeA mm_origin_closed]
        verify_log_message -2 "*queued frames can be lost. Repair: a merge from each upstream*" 0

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
