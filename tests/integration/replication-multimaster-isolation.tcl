set mm_iso_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-flow-control no}

proc mm_iso_stop {pids} {
    foreach pid $pids { exec kill -STOP $pid }
}

proc mm_iso_cont {pids} {
    foreach pid $pids { catch {exec kill -CONT $pid} }
}

proc mm_iso_wait_mesh {nodes} {
    wait_for_condition 200 100 {
        [status [lindex $nodes 0] mm_peers_connected] == 2 &&
        [status [lindex $nodes 1] mm_peers_connected] == 2 &&
        [status [lindex $nodes 2] mm_peers_connected] == 2
    } else {
        fail "the mesh did not connect"
    }
}

start_server [list tags {"repl external:skip"} overrides $mm_iso_overrides] {
start_server [list overrides $mm_iso_overrides] {
start_server [list overrides $mm_iso_overrides] {
    set nodeA [srv -2 client]
    set nodeB [srv -1 client]
    set nodeC [srv 0 client]
    set nodes [list $nodeA $nodeB $nodeC]
    set pidB [srv -1 pid]
    set pidC [srv 0 pid]
    set addrs [list [list [srv -2 host] [srv -2 port]] [list [srv -1 host] [srv -1 port]] [list [srv 0 host] [srv 0 port]]]

    test {MM isolation: setup of a 3-node mesh} {
        foreach n $nodes self $addrs {
            foreach peer $addrs {
                if {$peer ne $self} { $n replicaof add {*}$peer }
            }
        }
        mm_iso_wait_mesh $nodes
        assert_equal 0 [lindex [$nodeA config get multi-master-min-peers] 1]
        assert_equal 10 [lindex [$nodeA config get multi-master-min-peers-max-lag] 1]
    }

    test {MM isolation: with multi-master-min-peers 0 (default) mm_reachable_peers counts the peers and drops when a peer stops} {
        wait_for_condition 50 100 {
            [status $nodeA mm_reachable_peers] == 2 &&
            [status $nodeB mm_reachable_peers] == 2 &&
            [status $nodeC mm_reachable_peers] == 2
        } else {
            fail "reachable peers with min-peers 0: [status $nodeA mm_reachable_peers] [status $nodeB mm_reachable_peers] [status $nodeC mm_reachable_peers]"
        }
        $nodeA config set multi-master-min-peers-max-lag 2
        mm_iso_stop [list $pidC]
        set failed [catch {
            wait_for_condition 80 100 {
                [status $nodeA mm_reachable_peers] == 1
            } else {
                fail "A still counts the stopped peer: [status $nodeA mm_reachable_peers]"
            }
            assert_equal 0 [status $nodeA mm_isolated]
            assert_equal OK [$nodeA set mm:iso:count v]
        } err]
        mm_iso_cont [list $pidC]
        $nodeA config set multi-master-min-peers-max-lag 10
        if {$failed} { error $err }
        mm_iso_wait_mesh $nodes
        wait_for_condition 50 100 {
            [status $nodeA mm_reachable_peers] == 2
        } else {
            fail "A does not count C again: [status $nodeA mm_reachable_peers]"
        }
    }

    test {MM isolation: with multi-master-min-peers 0 (default) a node without input from its peers accepts writes} {
        mm_iso_stop [list $pidB $pidC]
        set failed [catch {
            after 3500
            for {set i 0} {$i < 20} {incr i} { assert_equal OK [$nodeA set mm:iso:off:$i v] }
            assert_equal 0 [status $nodeA mm_isolated]
            assert_equal 0 [status $nodeA mm_isolated_rejected]
            assert_equal 1 [status $nodeA mm_ready]
        } err]
        mm_iso_cont [list $pidB $pidC]
        if {$failed} { error $err }
        mm_iso_wait_mesh $nodes
    }

    test {MM isolation: a node without input from its peers for multi-master-min-peers-max-lag refuses client writes with MMISOLATED, serves reads and applies expires} {
        $nodeA config set multi-master-min-peers 1
        $nodeA config set multi-master-min-peers-max-lag 2
        wait_for_condition 50 100 {
            [status $nodeA mm_reachable_peers] == 2
        } else {
            fail "A does not see its 2 peers: [status $nodeA mm_reachable_peers]"
        }
        assert_equal 0 [status $nodeA mm_isolated]
        assert_equal OK [$nodeA set mm:iso:read before]
        assert_equal OK [$nodeA set mm:iso:ttl v px 2500]
        set expired [status $nodeA expired_keys]
        mm_iso_stop [list $pidB $pidC]
        set failed [catch {
            wait_for_condition 80 100 {
                [status $nodeA mm_isolated] == 1
            } else {
                fail "A is not isolated: reachable [status $nodeA mm_reachable_peers]"
            }
            assert_equal 0 [status $nodeA mm_reachable_peers]
            assert_equal isolated [status $nodeA mm_status]
            assert_equal 0 [status $nodeA mm_ready]
            assert_error {MMISOLATED*multi-master-min-peers 1*} {$nodeA set mm:iso:w x}
            assert_error {MMISOLATED*} {$nodeA eval {return redis.call('set', KEYS[1], 'x')} 1 mm:iso:w}
            assert_error {MMISOLATED*} {$nodeA eval "#!lua\nreturn redis.call('set', KEYS\[1\], 'x')" 1 mm:iso:w}
            assert_equal 1 [$nodeA eval "#!lua flags=no-writes\nreturn 1" 0]
            $nodeA multi
            catch {$nodeA set mm:iso:w x} e
            assert_match {*MMISOLATED*} $e
            assert_error {EXECABORT*} {$nodeA exec}
            assert_equal {} [$nodeA get mm:iso:w]
            assert_equal before [$nodeA get mm:iso:read]
            assert_equal OK [$nodeA config set maxmemory-policy noeviction]
            assert_morethan_equal [status $nodeA mm_isolated_rejected] 4
            wait_for_condition 50 100 {
                [status $nodeA expired_keys] > $expired
            } else {
                fail "the expire did not apply on the isolated node"
            }
            assert_equal 0 [$nodeA exists mm:iso:ttl]
            verify_log_message -2 "*Local writes are refused (-MMISOLATED)*" 0
        } err]
        mm_iso_cont [list $pidB $pidC]
        if {$failed} { error $err }
        wait_for_condition 100 100 {
            [status $nodeA mm_isolated] == 0
        } else {
            fail "A stays isolated after its peers are back"
        }
        assert_equal OK [$nodeA set mm:iso:w after]
        verify_log_message -2 "*Local writes are accepted again*" 0
        mm_iso_wait_mesh $nodes
        wait_for_condition 100 100 {
            [$nodeB get mm:iso:w] eq {after} && [$nodeC get mm:iso:w] eq {after} &&
            [$nodeB exists mm:iso:ttl] == 0 && [$nodeC exists mm:iso:ttl] == 0
        } else {
            fail "the peers did not get the writes of A"
        }
    }

    test {MM isolation: a node that reaches fewer peers than multi-master-min-peers still applies the frames of the reachable peer} {
        $nodeA config set multi-master-min-peers 2
        assert_equal 0 [status $nodeA mm_isolated]
        mm_iso_stop [list $pidC]
        set failed [catch {
            wait_for_condition 80 100 {
                [status $nodeA mm_isolated] == 1
            } else {
                fail "A is not isolated: reachable [status $nodeA mm_reachable_peers]"
            }
            assert_equal 1 [status $nodeA mm_reachable_peers]
            assert_error {MMISOLATED*} {$nodeA set mm:iso:p x}
            assert_equal OK [$nodeB set mm:iso:p fromB]
            wait_for_condition 50 100 {
                [$nodeA get mm:iso:p] eq {fromB}
            } else {
                fail "A did not apply the frame of B"
            }
        } err]
        mm_iso_cont [list $pidC]
        if {$failed} { error $err }
        wait_for_condition 100 100 {
            [status $nodeA mm_isolated] == 0
        } else {
            fail "A stays isolated after C is back"
        }
        assert_equal OK [$nodeA set mm:iso:p fromA]
        mm_iso_wait_mesh $nodes
    }

    test {MM isolation: a link stop or a link drop shorter than multi-master-min-peers-max-lag refuses no write} {
        $nodeA config set multi-master-min-peers 1
        $nodeA config set multi-master-min-peers-max-lag 5
        wait_for_condition 50 100 {
            [status $nodeA mm_reachable_peers] == 2
        } else {
            fail "A does not see its 2 peers"
        }
        set rejected [status $nodeA mm_isolated_rejected]
        mm_iso_stop [list $pidB $pidC]
        set failed [catch {
            set end [expr {[clock milliseconds] + 2500}]
            set i 0
            while {[clock milliseconds] < $end} {
                assert_equal OK [$nodeA set mm:iso:short:$i v]
                incr i
                after 50
            }
            assert_equal 0 [status $nodeA mm_isolated]
        } err]
        mm_iso_cont [list $pidB $pidC]
        if {$failed} { error $err }
        mm_iso_wait_mesh $nodes
        foreach n $nodes {
            $n client kill type replica
            $n client kill type master
        }
        set end [expr {[clock milliseconds] + 2500}]
        while {[clock milliseconds] < $end} {
            assert_equal OK [$nodeA set mm:iso:short:$i v]
            incr i
            after 50
        }
        assert_equal 0 [status $nodeA mm_isolated]
        assert_equal $rejected [status $nodeA mm_isolated_rejected]
        mm_iso_wait_mesh $nodes
        $nodeA config set multi-master-min-peers 0
        assert_equal 0 [status $nodeA mm_isolated]
        assert_equal 2 [status $nodeA mm_reachable_peers]
    }
}
}
}
