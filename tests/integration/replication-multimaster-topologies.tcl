# Return the field of the master_N line of the upstream host:port in INFO multimaster of node r.
proc mm_topo_upstream_field {r host port field} {
    foreach line [split [$r info multimaster] "\r\n"] {
        if {[string match "master_*:host=$host,port=$port,*" $line] && [regexp "$field=(\[^,\r\n\]+)" $line -> value]} {return $value}
    }
    return {}
}

# 1 if the node has no repair to do: its primary link is up, the link state is stable, no sync is queued or asked, and
# no origin has a gap in its progress (an open hole of lost frames queues a sync later).
proc mm_topo_settled {r} {
    set info [$r info multimaster]
    if {[status $r master_link_status] ne {up}} {return 0}
    if {![regexp {mm_lsdb_stable:1\r} $info]} {return 0}
    if {![regexp {mm_repair_queue:0\r} $info]} {return 0}
    if {[regexp {(?n)^mm_origin_[0-9]+:.*,gap=1,} $info]} {return 0}
    if {[regexp {(?n)^master_[0-9]+:.*repair_pending=1} $info]} {return 0}
    return 1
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
        $n config set replica-read-only no
    }

    test {3-node chain converges with active-replica and no-forward enabled} {
        $nodeB replicaof add $nodeA_host $nodeA_port
        $nodeC replicaof $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [s -1 master_link_status] eq {up} &&
            [s 0 master_link_status] eq {up}
        } else {
            fail "chain links were not established"
        }

        $nodeB config set multi-master-no-forward yes
        $nodeB set mm:nf v1
        wait_for_condition 100 100 {
            [$nodeA get mm:nf] eq {v1}
        } else {
            fail "upstream did not receive replayed update"
        }

        wait_for_condition 100 100 {
            [$nodeC get mm:nf] eq {v1}
        } else {
            fail "downstream did not converge in chain"
        }
        assert {[string first "state=" [s -1 master_0]] >= 0}

        $nodeB config set multi-master-no-forward no
        $nodeB set mm:nf v2
        wait_for_condition 150 100 {
            [$nodeA get mm:nf] eq {v2} &&
            [$nodeB get mm:nf] eq {v2} &&
            [$nodeC get mm:nf] eq {v2}
        } else {
            fail "downstream did not receive replay after re-enabling forwarding"
        }
    }

    test {3-node failover between configured upstreams} {
        foreach n [list $nodeA $nodeB $nodeC] {
            $n replicaof no one
            $n flushall
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
        }

        $nodeB replicaof add $nodeA_host $nodeA_port
        $nodeB replicaof add $nodeC_host $nodeC_port
        wait_for_condition 100 100 {
            [s -1 master_link_status] eq {up} &&
            [s -1 master_host] eq $nodeA_host &&
            [s -1 configured_upstreams] == 2
        } else {
            fail "nodeB did not establish first upstream"
        }

        $nodeB replicaof remove $nodeA_host $nodeA_port
        wait_for_condition 150 100 {
            [s -1 master_link_status] eq {up} &&
            [s -1 master_host] eq $nodeC_host &&
            [s -1 configured_upstreams] == 1
        } else {
            fail "nodeB did not fail over to second upstream"
        }

        $nodeC set mm:failover ok
        wait_for_condition 100 100 {
            [$nodeB get mm:failover] eq {ok}
        } else {
            fail "nodeB did not replicate from failed-over upstream"
        }
    }

    test {3-node full mesh survives churn and converges} {
        foreach n [list $nodeA $nodeB $nodeC] {
            $n replicaof no one
            $n flushall
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
        }

        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeA replicaof add $nodeC_host $nodeC_port
        $nodeB replicaof add $nodeA_host $nodeA_port
        $nodeB replicaof add $nodeC_host $nodeC_port
        $nodeC replicaof add $nodeA_host $nodeA_port
        $nodeC replicaof add $nodeB_host $nodeB_port

        wait_for_condition 200 100 {
            [s -2 configured_upstreams] == 2 &&
            [s -1 configured_upstreams] == 2 &&
            [s 0 configured_upstreams] == 2 &&
            [s -2 active_upstream_runtime_links] >= 1 &&
            [s -1 active_upstream_runtime_links] >= 1 &&
            [s 0 active_upstream_runtime_links] >= 1
        } else {
            fail "full mesh did not establish concurrent upstream runtime links"
        }

        for {set i 1} {$i <= 8} {incr i} {
            set key "mm:churn:$i"
            set val "v$i"
            if {$i % 3 == 1} {
                $nodeA set $key $val
            } elseif {$i % 3 == 2} {
                $nodeB set $key $val
            } else {
                $nodeC set $key $val
            }

            if {$i % 2 == 0} {
                $nodeB replicaof remove $nodeA_host $nodeA_port
                after 25
                $nodeB replicaof add $nodeA_host $nodeA_port
            } else {
                $nodeC replicaof remove $nodeB_host $nodeB_port
                after 25
                $nodeC replicaof add $nodeB_host $nodeB_port
            }
            after 50
        }

        wait_for_condition 300 100 {
            [s -2 configured_upstreams] == 2 &&
            [s -1 configured_upstreams] == 2 &&
            [s 0 configured_upstreams] == 2 &&
            [s -2 active_upstream_runtime_links] >= 1 &&
            [s -1 active_upstream_runtime_links] >= 1 &&
            [s 0 active_upstream_runtime_links] >= 1
        } else {
            fail "mesh did not recover runtime links after churn"
        }

        assert_equal 2 [s -2 configured_upstreams]
        assert_equal 2 [s -1 configured_upstreams]
        assert_equal 2 [s 0 configured_upstreams]
        assert_equal 2 [s -2 upstream_runtime_entries]
        assert_equal 2 [s -1 upstream_runtime_entries]
        assert_equal 2 [s 0 upstream_runtime_entries]
        assert {[s -2 active_upstream_runtime_links] >= 1}
        assert {[s -1 active_upstream_runtime_links] >= 1}
        assert {[s 0 active_upstream_runtime_links] >= 1}
        wait_for_digest_match [list $nodeA $nodeB $nodeC] 300 100
    }

    test {3-node queued replay drains after peer reconnect} {
        foreach n [list $nodeA $nodeB $nodeC] {
            $n replicaof no one
            $n flushall
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
        }

        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeA replicaof add $nodeC_host $nodeC_port

        wait_for_condition 300 100 {
            [s -2 master_host] eq $nodeB_host &&
            [s -2 master_link_status] eq {up} &&
            [s -2 configured_upstreams] == 2 &&
            [s -2 upstream_runtime_entries] == 2 &&
            [s -2 active_upstream_runtime_links] == 2
        } else {
            fail "nodeA did not establish deterministic dual-upstream runtime before queue-down test"
        }

        catch {$nodeC shutdown nosave}
        wait_for_condition 200 50 {
            ![is_alive [dict get [get_srv 0] pid]]
        } else {
            fail "peer process did not stop before queue-down writes"
        }

        for {set i 1} {$i <= 30} {incr i} {
            $nodeA set "mm:queue:$i" "v$i"
        }

        wait_for_condition 200 50 {
            [s -2 upstream_runtime_replay_pending_frames] > 0
        } else {
            fail "nodeA did not accumulate pending replay frames while non-primary peer was down"
        }

        $nodeA config rewrite
        $nodeA save
        restart_server -2 true false
        set nodeA [srv -2 client]
        set nodeA_host [srv -2 host]
        set nodeA_port [srv -2 port]
        $nodeA config set active-replica yes
        $nodeA config set multi-master yes
        $nodeA config set replica-read-only no
        wait_for_condition 200 50 {
            [s -2 upstream_runtime_replay_pending_frames] > 0
        } else {
            fail "nodeA did not restore pending replay queue after restart"
        }

        restart_server 0 true false
        set nodeC [srv 0 client]
        set nodeC_host [srv 0 host]
        set nodeC_port [srv 0 port]
        $nodeC config set active-replica yes
        $nodeC config set multi-master yes
        $nodeC config set replica-read-only no

        wait_for_condition 400 100 {
            [s -2 active_upstream_runtime_links] == 2
        } else {
            fail "nodeA did not restore both upstream runtime links after peer restart"
        }

        wait_for_condition 400 100 {
            [$nodeC get mm:queue:30] eq {v30}
        } else {
            fail "nodeC did not receive queued replay updates after reconnect"
        }

        wait_for_condition 400 100 {
            [s -2 upstream_runtime_replay_pending_frames] == 0
        } else {
            fail "nodeA pending replay queue did not drain after reconnect"
        }
        wait_for_digest_match [list $nodeA $nodeB $nodeC]
    }

    # C does not have A as upstream (a one-way link A -> C). After the overflow of the forward link of A to C, A asks C
    # to merge from A in a separate session (REPLCONF mm-first-contact). C gets all the writes of A and keeps no
    # primary, and A keeps its primary and its upstreams.
    test {3-node peer full sync after pending queue overflow} {
        foreach n [list $nodeA $nodeB $nodeC] {
            $n replicaof no one
            $n flushall
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
        }

        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeA replicaof add $nodeC_host $nodeC_port

        wait_for_condition 300 100 {
            [s -2 master_host] eq $nodeB_host &&
            [s -2 master_link_status] eq {up} &&
            [s -2 configured_upstreams] == 2 &&
            [s -2 active_upstream_runtime_links] == 2
        } else {
            fail "nodeA did not establish deterministic dual-upstream runtime before overflow test"
        }

        $nodeA config set rreplay-pending-max-entries 5
        catch {$nodeC shutdown nosave}
        wait_for_condition 200 50 {
            ![is_alive [dict get [get_srv 0] pid]]
        } else {
            fail "nodeC did not stop before overflow writes"
        }

        for {set i 1} {$i <= 40} {incr i} {
            wait_for_condition 200 10 {
                ![catch {$nodeA set "mm:overflow:$i" "v$i"} err] || ![string match {*MMQUEUEFULL*} $err]
            } else {
                fail "the queue of the primary of nodeA did not drain"
            }
            assert_equal "v$i" [$nodeA get "mm:overflow:$i"]
        }

        wait_for_condition 200 50 {
            [s -2 upstream_runtime_replay_pending_dropped] > 0
        } else {
            fail "nodeA did not drop pending replay frames under queue cap"
        }

        set a_loglines [count_log_lines -2]
        set a_first_contact [s -2 mm_first_contact_requests]
        restart_server 0 true false
        set nodeC [srv 0 client]
        set nodeC_host [srv 0 host]
        set nodeC_port [srv 0 port]
        $nodeC config set active-replica yes
        $nodeC config set multi-master yes
        $nodeC config set replica-read-only no

        wait_for_condition 400 100 {
            [s -2 upstream_runtime_replay_fullsync_requests] > 0
        } else {
            fail "nodeA did not request peer full sync after overflow"
        }

        wait_for_condition 400 100 {
            [s 0 mm_first_contact_merges] == 1 &&
            [mm_topo_upstream_field $nodeA $nodeC_host $nodeC_port replay_fullsync_required] == 0 &&
            [mm_topo_upstream_field $nodeA $nodeC_host $nodeC_port repair_pending] == 0
        } else {
            fail "nodeC did not merge from nodeA after the full sync request: [$nodeA info multimaster]"
        }

        wait_for_condition 400 100 {
            [$nodeC dbsize] == 40
        } else {
            fail "nodeC did not recover full dataset after overflow-triggered full sync"
        }
        for {set i 1} {$i <= 40} {incr i} {
            assert_equal "v$i" [$nodeC get "mm:overflow:$i"]
        }
        wait_for_digest_match [list $nodeA $nodeB $nodeC]
        verify_log_message -2 "*Asked upstream $nodeC_host:$nodeC_port to merge from this node (REPLCONF mm-first-contact*it can miss frames of this node (a one-way link*" $a_loglines
        assert_equal $a_first_contact [s -2 mm_first_contact_requests]
        assert_equal {master} [s 0 role]
        assert_equal 0 [s 0 configured_upstreams]
        assert_equal $nodeB_host [s -2 master_host]
        assert_equal $nodeB_port [s -2 master_port]
        assert_equal 2 [s -2 configured_upstreams]
    }

    foreach mesh_size {2 3} {
        test "$mesh_size-node idle mesh does not send replication traffic again and again" {
            set nodes [list $nodeA $nodeB $nodeC]
            set hosts [list $nodeA_host $nodeB_host $nodeC_host]
            set ports [list $nodeA_port $nodeB_port $nodeC_port]
            set levels {-2 -1 0}

            foreach n $nodes {
                $n replicaof no one
                $n flushall
                $n config set active-replica yes
                $n config set multi-master yes
                $n config set replica-read-only no
                $n config set multi-master-no-forward no
                $n config set rreplay-pending-max-entries 50000
                $n config set repl-ping-replica-period 1
            }

            for {set i 0} {$i < $mesh_size} {incr i} {
                for {set j 0} {$j < $mesh_size} {incr j} {
                    if {$i == $j} continue
                    [lindex $nodes $i] replicaof add [lindex $hosts $j] [lindex $ports $j]
                }
                set level [lindex $levels $i]
                wait_for_condition 100 100 {
                    [status [srv $level client] master_link_status] eq {up}
                } else {
                    fail "node $i link did not come up"
                }
            }

            for {set i 0} {$i < $mesh_size} {incr i} {
                [lindex $nodes $i] set mm:idle:$i v$i
            }
            for {set i 0} {$i < $mesh_size} {incr i} {
                for {set j 0} {$j < $mesh_size} {incr j} {
                    wait_for_condition 100 50 {
                        [[lindex $nodes $j] get mm:idle:$i] eq "v$i"
                    } else {
                        fail "mm:idle:$i did not get to node $j"
                    }
                }
            }

            wait_for_digest_match [lrange $nodes 0 [expr {$mesh_size - 1}]]
            # The nodes keep the progress of the origins of the tests before; the FLUSHALL of a node without links
            # leaves a hole of its frames on the others, which repair it with a full sync with merge. Measure after it.
            set mesh [lrange $nodes 0 [expr {$mesh_size - 1}]]
            wait_for_condition 100 100 {
                [lsearch -exact [lmap n $mesh {mm_topo_settled $n}] 0] < 0
            } else {
                fail "the mesh did not settle: [lmap n $mesh {$n info multimaster}]"
            }
            after 1000
            set before {}
            for {set i 0} {$i < $mesh_size} {incr i} {
                lappend before [status [lindex $nodes $i] master_repl_offset]
            }
            after 3000
            for {set i 0} {$i < $mesh_size} {incr i} {
                set growth [expr {[status [lindex $nodes $i] master_repl_offset] - [lindex $before $i]}]
                assert_lessthan $growth 2000
            }

            foreach n $nodes {
                $n config set repl-ping-replica-period 10
            }
        }
    }


    proc mm_setup_queue_only_path {nodeA nodeB nodeC nodeB_host nodeB_port nodeC_host nodeC_port} {
        foreach n [list $nodeA $nodeB $nodeC] {
            $n replicaof no one
            $n flushall
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
            $n config set multi-master-no-forward no
            $n config set rreplay-pending-max-entries 50000
        }
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeA replicaof add $nodeC_host $nodeC_port
        wait_for_condition 300 100 {
            [status $nodeA master_host] eq $nodeB_host &&
            [status $nodeA master_link_status] eq {up} &&
            [status $nodeA active_upstream_runtime_links] == 2
        } else {
            fail "nodeA did not connect to nodeB (primary) and nodeC (forward link)"
        }
    }

    test {3-node peer delivery continues after the queue cap drops sent frames} {
        mm_setup_queue_only_path $nodeA $nodeB $nodeC $nodeB_host $nodeB_port $nodeC_host $nodeC_port
        $nodeB replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {
            [string match {*replicates_from_us=1*} [status $nodeA master_0]]
        } else {
            fail "nodeA did not see nodeB as its replica: [status $nodeA master_0]"
        }
        $nodeA config set rreplay-pending-max-entries 5

        set rd [valkey_deferring_client -2]
        for {set i 1} {$i <= 300} {incr i} {
            $rd set "mm:cap:$i" "v$i"
        }
        for {set i 1} {$i <= 300} {incr i} {
            $rd read
        }
        $rd close

        wait_for_condition 200 50 {
            [$nodeC dbsize] == 300 && [$nodeC get mm:cap:300] eq {v300}
        } else {
            fail "nodeC did not get all 300 keys: dbsize=[$nodeC dbsize]"
        }
        wait_for_condition 200 50 {
            [status $nodeA upstream_runtime_replay_pending_frames] == 0
        } else {
            fail "nodeA queue did not drain"
        }
        assert_equal 0 [status $nodeA upstream_runtime_replay_pending_dropped]
        assert_equal 0 [status $nodeA upstream_runtime_replay_fullsync_requests]

        $nodeA set mm:cap:after v
        wait_for_condition 100 50 {
            [$nodeC get mm:cap:after] eq {v}
        } else {
            fail "a write after the cap event did not get to nodeC"
        }
        $nodeA config set rreplay-pending-max-entries 50000
        wait_for_digest_match [list $nodeA $nodeB $nodeC]
    }

    test {3-node frames without ACK are sent again after the forward link stops} {
        mm_setup_queue_only_path $nodeA $nodeB $nodeC $nodeB_host $nodeB_port $nodeC_host $nodeC_port

        set rd [valkey_deferring_client 0]
        $rd debug sleep 2
        after 100
        for {set i 1} {$i <= 10} {incr i} {
            $nodeA set "mm:resend:$i" "v$i"
        }
        assert {[regexp "host=$nodeC_host,port=$nodeC_port,\[^\r\n\]*replay_pending_frames=(\[0-9\]+)" [$nodeA info multimaster] -> pending_c]}
        assert_equal 10 $pending_c
        $nodeA client kill addr "$nodeC_host:$nodeC_port"
        $rd read
        $rd close

        wait_for_condition 200 100 {
            [status $nodeA active_upstream_runtime_links] == 2 &&
            [status $nodeA upstream_runtime_replay_pending_frames] == 0
        } else {
            fail "nodeA queue did not drain after reconnect: [status $nodeA upstream_runtime_replay_pending_frames]"
        }
        for {set i 1} {$i <= 10} {incr i} {
            assert_equal "v$i" [$nodeC get "mm:resend:$i"]
        }
        $nodeA set mm:resend:after v
        wait_for_condition 100 50 {
            [$nodeC get mm:resend:after] eq {v}
        } else {
            fail "a write after the reconnect did not get to nodeC"
        }
        assert_equal 0 [status $nodeA upstream_runtime_replay_pending_dropped]
        wait_for_digest_match [list $nodeA $nodeB $nodeC]
    }

}
}
}

start_server {tags {"repl external:skip"}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set n1 [srv -3 client]
    set n1_host [srv -3 host]
    set n1_port [srv -3 port]
    set n2 [srv -2 client]
    set n2_host [srv -2 host]
    set n2_port [srv -2 port]
    set n3 [srv -1 client]
    set n3_host [srv -1 host]
    set n3_port [srv -1 port]
    set r1 [srv 0 client]

    test {A plain replica of a no-forward node of a full mesh gets the writes and messages of all origins} {
        foreach n [list $n1 $n2 $n3] {
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
        }
        $n1 config set multi-master-no-forward yes
        $n1 replicaof add $n2_host $n2_port
        $n1 replicaof add $n3_host $n3_port
        $n2 replicaof add $n1_host $n1_port
        $n2 replicaof add $n3_host $n3_port
        $n3 replicaof add $n1_host $n1_port
        $n3 replicaof add $n2_host $n2_port
        $r1 replicaof $n1_host $n1_port
        wait_for_condition 200 100 {
            [s -3 active_upstream_runtime_links] == 2 &&
            [s -2 active_upstream_runtime_links] == 2 &&
            [s -1 active_upstream_runtime_links] == 2 &&
            [s 0 master_link_status] eq {up}
        } else {
            fail "the mesh and the plain replica did not connect"
        }
        foreach n [list $n1 $n2 $n3] {$n set mm:nf:probe:[$n config get port] 1}
        wait_for_condition 200 100 {
            [$n1 dbsize] == 3 && [$n2 dbsize] == 3 && [$n3 dbsize] == 3
        } else {
            fail "the probe writes did not get to all nodes"
        }

        set rd [valkey_deferring_client 0]
        $rd subscribe mm:nf:ch
        assert_equal {subscribe mm:nf:ch 1} [$rd read]

        set nodes [list $n1 $n2 $n3]
        for {set i 0} {$i < 300} {incr i} {
            set n [lindex $nodes [expr {$i % 3}]]
            $n set mm:nf:key:$i v$i
            $n hset mm:nf:hash:[expr {$i % 7}] f$i v$i
            $n incr mm:nf:count:[expr {$i % 3}]
        }
        $n2 publish mm:nf:ch from-n2
        $n3 publish mm:nf:ch from-n3

        wait_for_digest_match [list $n1 $n2 $n3] 300 100
        wait_for_condition 300 100 {
            [$r1 debug digest] eq [$n1 debug digest]
        } else {
            fail "the plain replica is not a copy of its primary: [$r1 dbsize] keys, the primary [$n1 dbsize]"
        }
        assert_equal [$n1 dbsize] [$r1 dbsize]
        set got [list [lindex [$rd read] 2] [lindex [$rd read] 2]]
        assert_equal {from-n2 from-n3} [lsort $got]
        $rd close
        assert_morethan [status $n1 mm_nofwd_skip_frames] 0
    }
}
}
}
}
