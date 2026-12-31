start_server {tags {"repl external:skip"}} {
start_server {overrides {save {} active-replica yes multi-master yes}} {
start_server {overrides {save {} active-replica yes multi-master yes}} {
    set replica [srv -2 client]
    set replica_host [srv -2 host]
    set p1 [srv -1 client]
    set p1_host [srv -1 host]
    set p1_port [srv -1 port]
    set p2 [srv 0 client]
    set p2_host [srv 0 host]
    set p2_port [srv 0 port]

    test {REPLICAOF ADD configures first upstream and connects} {
        $replica config set active-replica yes
        $replica config set multi-master yes
        $replica config set replica-read-only no
        $replica replicaof add $p1_host $p1_port

        wait_for_condition 100 100 {
            [s -2 master_link_status] eq {up} &&
            [s -2 master_host] eq $p1_host &&
            [s -2 master_port] == $p1_port &&
            [s -2 configured_upstreams] == 1
        } else {
            fail "failed to connect replica to first upstream"
        }
    }

    test {REPLICAOF ADD appends second upstream} {
        $replica replicaof add $p2_host $p2_port
        wait_for_condition 200 100 {
            [s -2 configured_upstreams] == 2 &&
            [s -2 upstream_runtime_entries] == 2 &&
            [s -2 active_upstream_runtime_links] == 2
        } else {
            fail "replica did not establish forwarding link for second upstream"
        }
    }

    test {ROLE exposes multi-master upstream list} {
        set role_reply [$replica role]
        assert_equal 2 [llength $role_reply]
        assert {[llength [lindex $role_reply 0]] == 5}
        assert {[llength [lindex $role_reply 1]] == 5}
        assert_equal active-replica [lindex [lindex $role_reply 0] 0]
    }

    test {Replication works from first active upstream} {
        $p1 set mm:addremove first-upstream
        wait_for_condition 100 100 {
            [$replica get mm:addremove] eq {first-upstream}
        } else {
            fail "replica did not receive write from first upstream"
        }
    }

    test {Replica writes are forwarded to all configured upstream peers} {
        $replica set mm:fanout from-replica
        wait_for_condition 100 100 {
            [$p1 get mm:fanout] eq {from-replica} &&
            [$p2 get mm:fanout] eq {from-replica}
        } else {
            fail "replica write was not forwarded to all upstream peers"
        }
    }

    test {REPLICAOF REMOVE current upstream switches to next configured upstream} {
        $replica replicaof remove $p1_host $p1_port
        wait_for_condition 200 100 {
            [s -2 master_host] eq $p2_host &&
            [s -2 master_port] == $p2_port &&
            [s -2 master_link_status] eq {up} &&
            [s -2 configured_upstreams] == 1
        } else {
            fail "replica did not switch to second upstream"
        }

        $p2 set mm:addremove second-upstream
        wait_for_condition 100 100 {
            [$replica get mm:addremove] eq {second-upstream}
        } else {
            fail "replica did not receive write from second upstream"
        }
        assert_equal 1 [s -2 upstream_runtime_entries]
        assert_equal 1 [s -2 active_upstream_runtime_links]
    }

    test {INFO multimaster reports multi-master link fields} {
        assert_equal 1 [s -2 connected_masters]
        assert_equal up [s -2 master_global_link_status]
        assert {[s -2 upstream_runtime_replay_tx_frames] >= 1}
        assert {[s -2 upstream_runtime_replay_ack_frames] >= 1}
        assert {[s -2 upstream_runtime_replay_backlog] >= 0}
        set m0 [s -2 master_0]
        assert {[string first "active=1" $m0] >= 0}
        assert {[regexp {offset=-?[0-9]+} $m0]}
        assert {[regexp {last_io_seconds_ago=-?[0-9]+} $m0]}
        assert {[regexp {replay_last_sent=[0-9]+} $m0]}
        assert {[regexp {replay_last_acked=[0-9]+} $m0]}
        assert {[regexp {replay_backlog=[0-9]+} $m0]}
    }

    test {REPLICAOF NO ONE clears configured upstreams} {
        $replica replicaof no one
        assert_equal 0 [s -2 configured_upstreams]
        assert_equal 0 [s -2 upstream_runtime_entries]
        assert_equal 0 [s -2 active_upstream_runtime_links]
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set B_host [srv -1 host]
    set B_port [srv -1 port]
    set C [srv 0 client]
    set C_host [srv 0 host]
    set C_port [srv 0 port]

    test {MM: clients blocked on keys stay blocked when the node gets a primary and changes its primary peer} {
        $A del mm:bz mm:src mm:dst mm:stream
        $A xadd mm:stream 1-0 f v0
        set bz [valkey_deferring_client -2]
        set bl [valkey_deferring_client -2]
        set xr [valkey_deferring_client -2]
        $bz bzpopmin mm:bz 0
        $bl blmove mm:src mm:dst LEFT RIGHT 0
        $xr xread block 0 streams mm:stream \$
        wait_for_blocked_clients_count 3 100 10 -2

        $A replicaof add $B_host $B_port
        $A replicaof add $C_host $C_port
        wait_for_condition 200 100 {
            [s -2 master_host] eq $B_host && [s -2 master_port] == $B_port &&
            [s -2 master_link_status] eq {up} && [s -2 active_upstream_runtime_links] == 2
        } else {
            fail "A did not connect to B and C"
        }
        assert_equal 3 [s -2 blocked_clients]

        $A replicaof remove $B_host $B_port
        wait_for_condition 200 100 {
            [s -2 master_host] eq $C_host && [s -2 master_port] == $C_port && [s -2 master_link_status] eq {up}
        } else {
            fail "A did not switch its primary to C"
        }
        assert_equal 3 [s -2 blocked_clients]

        $C zadd mm:bz 1 peer
        assert_equal {mm:bz peer 1} [$bz read]
        $A rpush mm:src local
        assert_equal local [$bl read]
        $A xadd mm:stream 2-0 f v2
        assert_equal {{mm:stream {{2-0 {f v2}}}}} [$xr read]
        assert_equal 0 [s -2 blocked_clients]
        wait_for_condition 100 100 {
            [$C lrange mm:dst 0 -1] eq {local} && [$C zcard mm:bz] == 0
        } else {
            fail "the served writes of A did not reach C"
        }
        $bz close
        $bl close
        $xr close
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    set A [srv -2 client]
    set A_host [srv -2 host]
    set A_port [srv -2 port]
    set B_host [srv -1 host]
    set B_port [srv -1 port]
    set C [srv 0 client]
    set C_host [srv 0 host]
    set C_port [srv 0 port]

    test {MM upstreams: a REMOVE and ADD of an upstream loses no frame of this node that its stream brings later} {
        $C replicaof $A_host $A_port
        $A replicaof add $B_host $B_port
        $A replicaof add $C_host $C_port
        wait_for_condition 200 100 {
            [s 0 master_link_status] eq {up} && [s -2 master_port] == $B_port &&
            [s -2 master_link_status] eq {up} && [s -2 active_upstream_runtime_links] == 2
        } else {
            fail "the links of A and C are not up"
        }
        for {set i 0} {$i < 100} {incr i} {
            $A sadd mm:hole:s m$i
            $A incr mm:hole:c
        }
        wait_for_condition 100 100 {
            [$C scard mm:hole:s] == 100 && [$C get mm:hole:c] == 100
        } else {
            fail "C did not get the first writes of A"
        }

        # The stream of A to C stops: C can not authenticate to A.
        $C config set primaryauth wrong
        $C client kill type master
        wait_for_condition 100 100 {
            [s 0 master_link_status] eq {down}
        } else {
            fail "the primary link of C did not stop"
        }

        # Writes of A while A has no forward link to C: only the stream of A has them.
        $A replicaof remove $C_host $C_port
        for {set i 100} {$i < 200} {incr i} {
            $A sadd mm:hole:s m$i
            $A incr mm:hole:c
        }
        # The new forward link carries the writes of A from now on, before the stream of A brings the writes above.
        $A replicaof add $C_host $C_port
        for {set i 200} {$i < 300} {incr i} {
            $A sadd mm:hole:s m$i
            $A incr mm:hole:c
        }
        wait_for_condition 100 100 {
            [$C sismember mm:hole:s m299] == 1
        } else {
            fail "the new forward link of A did not bring the last writes"
        }

        $C config set primaryauth ""
        wait_for_condition 200 100 {
            [s 0 master_link_status] eq {up} && [$C scard mm:hole:s] == 300 && [$C get mm:hole:c] == 300
        } else {
            fail "C lost writes of A: [$C scard mm:hole:s] set members, counter [$C get mm:hole:c]"
        }
        wait_for_condition 100 100 {
            [$A debug digest] eq [$C debug digest]
        } else {
            fail "A and C have different data"
        }
        # C found the hole of the new link of A, and the stream of A filled it.
        assert_morethan_equal [getInfoProperty [$C info multimaster] mm_link_holes] 1
        wait_for_condition 50 100 {
            [getInfoProperty [$C info multimaster] mm_link_holes_filled] == [getInfoProperty [$C info multimaster] mm_link_holes]
        } else {
            fail "the hole of the link of A stays open on C"
        }
        $A replicaof remove $C_host $C_port
        $A replicaof remove $B_host $B_port
        $C replicaof no one
    }
}
}
}

# More frames than rreplay-pending-max-entries wait for an ACK on the forward link of A: the cap drops frames that are on
# the link. B gets each of them, so its link from A has no hole. The stream of A to B is stopped (B can not authenticate),
# because a frame that the stream brings first hides the hole.
start_server {tags {"repl external:skip"} overrides {active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 rreplay-pending-max-entries 10 multi-master-flow-control no}} {
    start_server {overrides {active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 rreplay-pending-max-entries 10 multi-master-flow-control no}} {
        test {MM upstreams: the queue cap makes no hole in a forward link that is up} {
            set A [srv -1 client]
            set B [srv 0 client]
            $A replicaof add [srv 0 host] [srv 0 port]
            $B replicaof add [srv -1 host] [srv -1 port]
            wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $B mm_mesh_closed] == 1} else {fail "the mesh did not close"}
            $A set mm:cap:first v
            wait_for_condition 100 100 {[$B exists mm:cap:first] == 1} else {fail "the forward link of A does not work"}
            $B config set primaryauth wrong
            $B client kill type master
            wait_for_condition 100 100 {[status $B master_link_status] eq {down}} else {fail "the primary link of B did not stop"}
            set rd [valkey_deferring_client -1]
            for {set round 0} {$round < 5} {incr round} {
                for {set i 0} {$i < 50} {incr i} {$rd incr mm:cap:c}
                for {set i 0} {$i < 50} {incr i} {assert_equal [expr {$round * 50 + $i + 1}] [$rd read]}
            }
            $rd close
            wait_for_condition 100 100 {[$B get mm:cap:c] == 250} else {fail "B has [$B get mm:cap:c] of 250 writes"}
            assert_equal 0 [status $B mm_link_holes]
            $B config set primaryauth ""
            wait_for_condition 200 100 {[status $B master_link_status] eq {up} && [status $B mm_mesh_closed] == 1} else {fail "the mesh did not close again"}
            assert_equal 0 [status $B mm_link_holes]
            assert_equal [$A debug digest] [$B debug digest]
        }
    }
}

proc mm_hole_origin_field {r id field} {
    if {[regexp "mm_origin_\[0-9\]+:id=$id,\[^\r\n\]*,$field=(\[0-9\]+)" [$r info multimaster] -> v]} {return $v}
    return 0
}

# The stream of the primary does not bring the frames of a hole of the forward link of the primary (DEBUG MM-STREAM-DROP):
# a merge session from the primary closes the hole, and the primary link stays. Its RDB leaves out only the keys whose
# writes the node has by its data cover: a forward link that starts after lost writes does not move the data cover past
# them, and an element of another origin that the node lacks keeps its key in the RDB, also when the key clock is a
# clock that the node has. A session that fails on the way gives the full sync with merge from the primary.
proc mm_hole_primary_client_id {r} {
    if {[regexp {id=([0-9]+)} [$r client list type master] -> id]} {return $id}
    return {}
}
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set A_host [srv -2 host]
    set A_port [srv -2 port]
    set B [srv -1 client]
    set B_host [srv -1 host]
    set B_port [srv -1 port]
    set C [srv 0 client]
    set C_host [srv 0 host]
    set C_port [srv 0 port]

    test {MM upstreams: a hole that the stream of the primary does not fill closes with a filtered merge session from the primary, and the primary link stays} {
        $C replicaof $A_host $A_port
        $A replicaof add $B_host $B_port
        $A replicaof add $C_host $C_port
        wait_for_condition 200 100 {
            [s 0 master_link_status] eq {up} && [s -2 master_port] == $B_port &&
            [s -2 master_link_status] eq {up} && [s -2 active_upstream_runtime_links] == 2
        } else {
            fail "the links of A and C are not up"
        }
        for {set i 0} {$i < 100} {incr i} {
            $A sadd mm:hole:s m$i
            $A incr mm:hole:c
            $A set mm:hole:k:$i v$i
        }
        $A hset mm:hole:h fa a
        $B set mm:hole:b b
        wait_for_condition 100 100 {
            [$C scard mm:hole:s] == 100 && [$C get mm:hole:c] == 100 && [$C hget mm:hole:h fa] eq {a} && [$C get mm:hole:b] eq {b}
        } else {
            fail "C did not get the first writes of A and B"
        }
        set idA [status $A mm_origin_id]
        set idB [status $B mm_origin_id]
        wait_for_condition 100 100 {
            [mm_hole_origin_field $C $idA data_cover] >= [mm_hole_origin_field $C $idA max_clock] &&
            [mm_hole_origin_field $C $idB data_cover] >= [mm_hole_origin_field $C $idB max_clock] &&
            [mm_hole_origin_field $C $idB max_clock] > 0
        } else {
            fail "the data covers of A and B on C did not get to their writes: [$C info multimaster]"
        }

        $C config set primaryauth wrong
        $C client kill type master
        wait_for_condition 100 100 {
            [s 0 master_link_status] eq {down}
        } else {
            fail "the primary link of C did not stop"
        }

        # Writes while A has no forward link to C: only the stream of A has them, and C drops them there.
        $A replicaof remove $C_host $C_port
        for {set i 100} {$i < 200} {incr i} {
            $A sadd mm:hole:s m$i
            $A incr mm:hole:c
        }
        $B hset mm:hole:h fb b
        wait_for_condition 100 100 {
            [$A hget mm:hole:h fb] eq {b}
        } else {
            fail "the write of B did not get to A"
        }
        $A replicaof add $C_host $C_port
        for {set i 200} {$i < 300} {incr i} {
            $A sadd mm:hole:s m$i
            $A incr mm:hole:c
        }
        wait_for_condition 100 100 {
            [$C sismember mm:hole:s m299] == 1
        } else {
            fail "the new forward link of A did not bring the last writes"
        }
        $C hset mm:hole:h fc c

        set merges [getInfoProperty [$C info multimaster] mm_link_hole_merges]
        set filtered [getInfoProperty [$C info multimaster] mm_merge_filtered]
        set kept [getInfoProperty [$C info multimaster] mm_merge_filtered_keys]
        set skipped [getInfoProperty [$C info multimaster] mm_merge_filtered_skipped]
        set loglines [count_log_lines 0]
        $C debug mm-stream-drop 100000
        $C config set primaryauth ""
        wait_for_condition 200 20 {
            [s 0 master_link_status] eq {up}
        } else {
            fail "the primary link of C did not come back"
        }
        set link_id [mm_hole_primary_client_id $C]
        wait_for_condition 300 100 {
            [getInfoProperty [$C info multimaster] mm_link_hole_merges] > $merges &&
            [s 0 master_link_status] eq {up} && [$C scard mm:hole:s] == 300 && [$C get mm:hole:c] == 300
        } else {
            fail "the merge did not close the hole: merges [getInfoProperty [$C info multimaster] mm_link_hole_merges], [$C scard mm:hole:s] set members, counter [$C get mm:hole:c]"
        }
        $C debug mm-stream-drop 0
        assert_equal $link_id [mm_hole_primary_client_id $C]
        wait_for_log_messages 0 {"*did not bring the frames*A merge session from it follows; the primary link stays*"} $loglines 10 100
        wait_for_log_messages 0 {"*MM merge from peer*completed: its lost frames are repaired*"} $loglines 50 100
        assert_equal 0 [count_log_message 0 "A full sync with merge from it follows"]
        assert_equal 0 [status $C mm_session_fallbacks]
        assert_equal {b} [$C hget mm:hole:h fb]
        assert_equal [expr {$filtered + 1}] [getInfoProperty [$C info multimaster] mm_merge_filtered]
        assert_range [expr {[getInfoProperty [$C info multimaster] mm_merge_filtered_keys] - $kept}] 3 10
        assert_morethan_equal [expr {[getInfoProperty [$C info multimaster] mm_merge_filtered_skipped] - $skipped}] 100
        wait_for_condition 100 100 {
            [$A debug digest] eq [$C debug digest] && [$A hget mm:hole:h fc] eq {c}
        } else {
            fail "A and C have different data"
        }
        wait_for_condition 50 100 {
            [getInfoProperty [$C info multimaster] mm_link_holes_filled] == [getInfoProperty [$C info multimaster] mm_link_holes]
        } else {
            fail "the hole of the link of A stays open on C"
        }
    }

    test {MM upstreams: three merge sessions for a hole of the link of the primary that fail on the way give a full sync with merge from the primary} {
        set merges [getInfoProperty [$C info multimaster] mm_link_hole_merges]
        set fallbacks [status $C mm_session_fallbacks]
        $C config set primaryauth wrong
        $C client kill type master
        wait_for_condition 100 100 {
            [s 0 master_link_status] eq {down}
        } else {
            fail "the primary link of C did not stop"
        }
        $A replicaof remove $C_host $C_port
        for {set i 300} {$i < 400} {incr i} {
            $A sadd mm:hole:s m$i
            $A incr mm:hole:c
        }
        $A replicaof add $C_host $C_port
        $A sadd mm:hole:s m400
        $A incr mm:hole:c
        wait_for_condition 100 100 {
            [$C sismember mm:hole:s m400] == 1
        } else {
            fail "the new forward link of A did not bring the last write"
        }
        set loglines [count_log_lines 0]
        assert_equal OK [$C debug mm-session-fail 3]
        $C debug mm-stream-drop 100000
        $C config set primaryauth ""
        wait_for_condition 400 100 {
            [getInfoProperty [$C info multimaster] mm_link_hole_merges] > $merges &&
            [status $C mm_session_fallbacks] > $fallbacks &&
            [s 0 master_link_status] eq {up} && [$C scard mm:hole:s] == 401 && [$C get mm:hole:c] == 401
        } else {
            fail "the full sync did not close the hole: merges [getInfoProperty [$C info multimaster] mm_link_hole_merges], fallbacks [status $C mm_session_fallbacks], [$C scard mm:hole:s] set members, counter [$C get mm:hole:c]"
        }
        $C debug mm-stream-drop 0
        assert_equal [expr {$merges + 1}] [getInfoProperty [$C info multimaster] mm_link_hole_merges]
        wait_for_log_messages 0 {"*MM merge from peer*the peer is an upstream of this node, so a full sync with merge from it follows*"} $loglines 10 100
        wait_for_log_messages 0 {"*did not bring the frames*A full sync with merge from it follows.*"} $loglines 10 100
        wait_for_condition 100 100 {
            [$A debug digest] eq [$C debug digest]
        } else {
            fail "A and C have different data"
        }
        wait_for_condition 50 100 {
            [getInfoProperty [$C info multimaster] mm_link_holes_filled] == [getInfoProperty [$C info multimaster] mm_link_holes]
        } else {
            fail "the hole of the link of A stays open on C"
        }
    }

    # One round: a first hole of the link of the primary A on C, a slow sync from A for it (each kept key of the RDB of A
    # takes 20 ms; fail 0: a merge session; fail 1: three sessions fail, and a full sync with merge from A follows), and a
    # second hole of the same link while that sync runs, with writes of A after the snapshot that only the stream of A
    # has (C drops them there, as lost frames: the stream claims of A after them do not raise the data cover of A on C).
    # The sync closes only the first hole: the second one gets its own merge session, and C gets all writes.
    proc mm_late_hole_round {A C C_host C_port r fail} {
        $C config set primaryauth wrong
        $C client kill type master
        wait_for_condition 100 100 {
            [s 0 master_link_status] eq {down}
        } else {
            fail "the primary link of C did not stop"
        }
        $A replicaof remove $C_host $C_port
        for {set i 0} {$i < 100} {incr i} {
            $A set mm:late:$r:k:$i v$i
        }
        $A replicaof add $C_host $C_port
        $A set mm:late:$r:first 1
        wait_for_condition 100 100 {
            [$C get mm:late:$r:first] eq {1}
        } else {
            fail "the new forward link of A did not bring the write after the first hole"
        }
        $A config set rdb-key-save-delay 20000
        set loglines [count_log_lines 0]
        set done [count_log_message 0 "completed: its lost frames are repaired"]
        set holes [getInfoProperty [$C info multimaster] mm_link_holes]
        if {$fail} {assert_equal OK [$C debug mm-session-fail 3]}
        $C debug mm-stream-drop 100000
        $C config set primaryauth ""
        if {$fail} {
            wait_for_log_messages 0 {"*Full resync from primary*"} $loglines 600 50
        } else {
            wait_for_log_messages 0 {"*MM merge from peer*receiving the RDB*"} $loglines 300 50
        }
        $A config set rdb-key-save-delay 0
        $A replicaof remove $C_host $C_port
        for {set i 0} {$i < 100} {incr i} {
            $A sadd mm:late:$r:s m$i
        }
        $A replicaof add $C_host $C_port
        $A set mm:late:$r:second 1
        wait_for_condition 100 50 {[getInfoProperty [$C info multimaster] mm_link_holes] > $holes} else {fail "no second hole"}
        assert_equal $done [count_log_message 0 "completed: its lost frames are repaired"]
        wait_for_condition 300 100 {
            [count_log_message 0 "completed: its lost frames are repaired"] > $done
        } else {
            fail "the sync for the first hole did not complete"
        }
        wait_for_condition 80 100 {
            [$C scard mm:late:$r:s] == 100 && [$C get mm:late:$r:k:99] eq {v99} && [$C get mm:late:$r:second] eq {1} &&
            [getInfoProperty [$C info multimaster] mm_link_holes_filled] == [getInfoProperty [$C info multimaster] mm_link_holes]
        } else {
            fail "C did not get the writes of the second hole: [$C scard mm:late:$r:s] set members, holes [getInfoProperty [$C info multimaster] mm_link_holes], filled [getInfoProperty [$C info multimaster] mm_link_holes_filled]"
        }
        $C debug mm-stream-drop 0
        wait_for_log_messages 0 {"*are a hole that opened after the start of the merge*"} $loglines 10 50
        wait_for_condition 100 100 {
            [$A debug digest] eq [$C debug digest]
        } else {
            fail "A and C have different data"
        }
    }

    test {MM upstreams: a hole of the link of the primary that opens while the merge session for an older hole runs stays open after that session and gets its own merge} {
        mm_late_hole_round $A $C $C_host $C_port session 0
    }

    test {MM upstreams: a hole of the link of the primary that opens while the full sync with merge for an older hole runs stays open after that sync and gets its own merge} {
        set losses [status $C mm_data_cover_stream_losses]
        mm_late_hole_round $A $C $C_host $C_port fullsync 1
        assert_morethan [status $C mm_data_cover_stream_losses] $losses
        $A replicaof remove $C_host $C_port
        $A replicaof remove $B_host $B_port
        $C replicaof no one
    }
}
}
}

# REPLICAOF REMOVE and ADD of the primary upstream of a node in a 3-node mesh, under writes, with configured origin IDs
# (each node starts without the save of a shutdown, so it asks for fresh data-from clocks). The upstream runs the same
# process: the new forward link continues with the progress and the hole rule. The node asks for no first contact
# merge and no restart merge, no node does a full sync, and the data stays equal.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-origin-id 4210000000000000000000000000000000000001}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-origin-id 4210000000000000000000000000000000000002}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-origin-id 4210000000000000000000000000000000000003}} {
    set N1 [srv -2 client]
    set N1_host [srv -2 host]
    set N1_port [srv -2 port]
    set N2 [srv -1 client]
    set N2_host [srv -1 host]
    set N2_port [srv -1 port]
    set N3 [srv 0 client]
    set N3_host [srv 0 host]
    set N3_port [srv 0 port]

    proc mm_readd_full_syncs {} {
        expr {[s -2 sync_full] + [s -1 sync_full] + [s 0 sync_full]}
    }

    test {MM upstreams: a REMOVE and ADD of an upstream of the same process continues the link without a merge or a full sync} {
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
            $N1 set mm:readd:1:$i a$i
            $N2 set mm:readd:2:$i b$i
            $N3 set mm:readd:3:$i c$i
            $N3 incr mm:readd:c
        }
        wait_for_condition 300 100 {
            [$N1 debug digest] eq [$N2 debug digest] && [$N1 debug digest] eq [$N3 debug digest] &&
            [getInfoProperty [$N1 info multimaster] mm_restart_repair] == 0 &&
            [getInfoProperty [$N2 info multimaster] mm_restart_repair] == 0 &&
            [getInfoProperty [$N3 info multimaster] mm_restart_repair] == 0 &&
            [getInfoProperty [$N1 info multimaster] mm_repair_queue] == 0 &&
            [getInfoProperty [$N2 info multimaster] mm_repair_queue] == 0 &&
            [getInfoProperty [$N3 info multimaster] mm_repair_queue] == 0
        } else {
            fail "the mesh did not converge"
        }
        # The start merges of the mesh end before the relink.
        after 6000
        wait_for_condition 100 100 {
            [$N1 debug digest] eq [$N2 debug digest] && [$N1 debug digest] eq [$N3 debug digest]
        } else {
            fail "the mesh did not converge before the relink"
        }
        set syncs [mm_readd_full_syncs]
        set fc [getInfoProperty [$N3 info multimaster] mm_first_contact_requests]
        set rm [getInfoProperty [$N3 info multimaster] mm_restart_merge_requests]
        set n3_lines [count_log_lines 0]
        set n1_lines [count_log_lines -2]

        set loads [list [start_write_load $N1_host $N1_port 5] [start_write_load $N2_host $N2_port 5] [start_write_load $N3_host $N3_port 5]]
        after 1000
        $N3 replicaof remove $N1_host $N1_port
        for {set i 0} {$i < 100} {incr i} {
            $N3 incr mm:readd:c
            $N3 set mm:readd:w:$i w$i
        }
        $N3 replicaof add $N1_host $N1_port
        for {set i 100} {$i < 200} {incr i} {
            $N3 incr mm:readd:c
            $N3 set mm:readd:w:$i w$i
        }
        wait_load_handlers_disconnected -2
        wait_load_handlers_disconnected -1
        wait_load_handlers_disconnected 0
        foreach h $loads {stop_write_load $h}
        # The first contact request waits up to MM_FIRST_CONTACT_ONE_WAY_WAIT seconds for the type of link.
        after 7000
        wait_for_condition 300 100 {
            [s 0 active_upstream_runtime_links] == 2 && [s 0 master_link_status] eq {up} &&
            [$N1 debug digest] eq [$N2 debug digest] && [$N1 debug digest] eq [$N3 debug digest] &&
            [$N1 get mm:readd:c] == 400
        } else {
            fail "the data is not equal after the relink: counter [$N1 get mm:readd:c] [$N2 get mm:readd:c] [$N3 get mm:readd:c]"
        }
        verify_no_log_message 0 "*runs a new process that can lack writes of this node*" $n3_lines
        verify_no_log_message 0 "*Asked upstream*to merge from this node*" $n3_lines
        verify_no_log_message -2 "*lost frames for this node*" $n1_lines
        assert_equal $fc [getInfoProperty [$N3 info multimaster] mm_first_contact_requests]
        assert_equal $rm [getInfoProperty [$N3 info multimaster] mm_restart_merge_requests]
        assert_equal $syncs [mm_readd_full_syncs]
    }
}
}
}

# The RDB of a multi-master node has its upstreams (repl-master-N) and repl-masters.local has them too. An explicit
# "replicaof no one" in the config or on the command line wins over both: the node starts without upstreams, as after
# REPLICAOF NO ONE (the way to load an RDB of a node in isolation).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    set B [srv -1 client]
    set A [srv 0 client]
    $A replicaof add [srv -1 host] [srv -1 port]
    $B replicaof add [srv 0 host] [srv 0 port]
    wait_for_condition 100 100 {
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
    } else {
        fail "the 2-node mesh did not connect"
    }

    test {MM upstreams: "replicaof no one" in the config starts the node without the upstreams of its RDB and of repl-masters.local} {
        $B set mm:iso v
        wait_for_condition 100 100 {[$A get mm:iso] eq {v}} else {fail "the key did not replicate"}
        assert_equal OK [$A save]
        set dir [lindex [$A config get dir] 1]
        set rdb [file join $dir [lindex [$A config get dbfilename] 1]]
        assert {[file exists [file join $dir repl-masters.local]]}
        file copy -force $rdb $rdb.keep
        set cfg [srv 0 config_file]
        set fd [open $cfg a]
        puts $fd "replicaof no one"
        close $fd
        restart_server 0 true false
        set A [srv 0 client]
        assert_equal {v} [$A get mm:iso]
        after 2000
        assert_equal 0 [status $A configured_upstreams]
        assert_equal 0 [status $A upstream_runtime_entries]
        assert_equal master [status $A role]
        assert_equal {} [status $A master_host]
        assert {![file exists [file join $dir repl-masters.local]]}
        verify_log_message 0 "*\"replicaof no one\" in the config: the node starts without the upstreams of its RDB*" 0

        # The same RDB without the line in the config restores the upstream: the RDB has it.
        set fd [open $cfg r]
        set conf [read $fd]
        close $fd
        regsub -all {\nreplicaof no one\n} $conf "\n" conf
        set fd [open $cfg w]
        puts -nonewline $fd $conf
        close $fd
        catch {$A shutdown nosave}
        file copy -force $rdb.keep $rdb
        restart_server 0 true false
        set A [srv 0 client]
        wait_for_condition 100 100 {
            [status $A configured_upstreams] == 1 && [status $A master_link_status] eq {up}
        } else {
            fail "the upstream of the RDB is not restored without \"replicaof no one\""
        }
        assert_equal [srv -1 port] [status $A master_port]
    }
}
}

# Under overload own frames can leave the queue of a node before each frame, so its link tells a new first replay id
# (REPLCONF mm-from) thousands of times in a minute. The log had one line for each.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes}} {
    test {MM upstreams: many holes of a forward link give one line in the log at once, and then one line for each period} {
        set origin [string repeat a 40]
        set peer [valkey_client]
        foreach cmd [list {select 9} {replconf capa rreplay-peer} [list replconf uuid $origin] {replconf mm-boot 1}] {
            $peer {*}$cmd
        }
        set first "its forward link carries its frames from replay id"
        for {set i 2} {$i <= 201} {incr i} {$peer replconf mm-from $i}
        assert_equal 200 [getInfoProperty [r info multimaster] mm_link_holes]
        assert_equal 1 [count_log_message 0 "$first 2, and this node did not process its frames 1 to 1"]
        assert_equal 1 [count_log_message 0 $first]
        wait_for_log_messages 0 {"*had 199 more holes in the last 1? seconds. This node did not process its frames 1 to 200.*"} 0 150 100

        set ts [clock microseconds]
        for {set i 1} {$i <= 200} {incr i} {mm_peer_rreplay $peer $origin 9 $i [expr {$ts + $i}] SET mm:holes:$i v}
        wait_for_log_messages 0 {"*this node processed its frames 1 to 200, which its forward link did not carry. Its progress moves again.*"} 0 30 100

        for {set i 202} {$i <= 206} {incr i} {
            $peer replconf mm-from $i
            mm_peer_rreplay $peer $origin 9 [expr {$i - 1}] [expr {$ts + $i}] SET mm:holes:$i v
        }
        wait_for_log_messages 0 {"*had 5 more holes in the last 1? seconds, the last one with its frames * to 205. No hole is open now.*"} 0 150 100
        assert_equal 1 [count_log_message 0 $first]
        assert_equal 2 [count_log_message 0 "more holes in the last"]
        assert_equal 1 [count_log_message 0 "Its progress moves again"]
        $peer close
    }
}
