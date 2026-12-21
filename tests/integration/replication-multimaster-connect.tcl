start_server {tags {"multi-master external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    set replica [srv -3 client]
    set p1 [srv -2 client]
    set p1_host [srv -2 host]
    set p1_port [srv -2 port]
    set p2 [srv -1 client]
    set p2_host [srv -1 host]
    set p2_port [srv -1 port]
    set p3 [srv 0 client]
    set p3_host [srv 0 host]
    set p3_port [srv 0 port]

    test {Connect to first upstream and replicate} {
        $replica replicaof add $p1_host $p1_port
        wait_for_condition 100 100 {
            [s -3 master_link_status] eq {up} &&
            [s -3 master_host] eq $p1_host
        } else {
            fail "replica did not connect to upstream #1"
        }

        $p1 set mmc:key1 v1
        wait_for_condition 100 100 {
            [$replica get mmc:key1] eq {v1}
        } else {
            fail "replica did not receive data from upstream #1"
        }
    }

    test {Connect to additional upstreams} {
        $replica replicaof add $p2_host $p2_port
        $replica replicaof add $p3_host $p3_port
        assert_equal 3 [s -3 configured_upstreams]
    }

    test {Primary link kills: the replica continues the same primary with a PSYNC, no full sync, no lost write} {
        set ups [list $p1 $p2 $p3]
        set primary_port [s -3 master_port]
        assert_equal $p1_port $primary_port
        set full_before 0
        foreach u $ups { incr full_before [status $u sync_full] }
        for {set i 0} {$i < 18} {incr i} {
            set partial_before [status $p1 sync_partial_ok]
            catch {$replica client kill type master}
            $p1 set "mmc:stress:$i" "v$i"
            wait_for_condition 150 100 {
                [status $p1 sync_partial_ok] > $partial_before &&
                [s -3 master_link_status] eq {up}
            } else {
                fail "replica did not continue with a PSYNC during stress loop #$i"
            }
            assert_equal $primary_port [s -3 master_port]
            wait_for_condition 100 100 {
                [$replica get "mmc:stress:$i"] eq "v$i"
            } else {
                fail "replica did not apply key mmc:stress:$i written while its link was down"
            }
        }
        set full_after 0
        foreach u $ups { incr full_after [status $u sync_full] }
        assert_equal $full_before $full_after
    }

    test {Next upstream becomes the primary when the primary stops} {
        set p1_pid [srv -2 pid]
        catch {$p1 shutdown nosave}
        wait_for_condition 100 100 {
            ![is_alive $p1_pid]
        } else {
            fail "upstream #1 did not stop"
        }
        wait_for_condition 150 100 {
            [s -3 master_port] == $p2_port &&
            [s -3 master_link_status] eq {up}
        } else {
            fail "replica did not make upstream #2 its primary after upstream #1 stopped"
        }
        $p2 set mmc:afterstop v2
        wait_for_condition 100 100 {
            [$replica get mmc:afterstop] eq {v2}
        } else {
            fail "replica did not receive data from upstream #2 after upstream #1 stopped"
        }
        for {set i 0} {$i < 18} {incr i} {
            assert_equal "v$i" [$replica get "mmc:stress:$i"]
        }
    }

    test {Switch to second upstream and replicate} {
        $replica replicaof remove $p1_host $p1_port
        wait_for_condition 150 100 {
            [s -3 master_host] eq $p2_host &&
            [s -3 master_link_status] eq {up}
        } else {
            fail "replica did not fail over to upstream #2"
        }

        $p2 set mmc:key2 v2
        wait_for_condition 100 100 {
            [$replica get mmc:key2] eq {v2}
        } else {
            fail "replica did not receive data from upstream #2"
        }
    }

    test {Switch to third upstream and replicate} {
        $replica replicaof remove $p2_host $p2_port
        wait_for_condition 150 100 {
            [s -3 master_host] eq $p3_host &&
            [s -3 master_link_status] eq {up}
        } else {
            fail "replica did not fail over to upstream #3"
        }

        $p3 set mmc:key3 v3
        wait_for_condition 100 100 {
            [$replica get mmc:key3] eq {v3}
        } else {
            fail "replica did not receive data from upstream #3"
        }
    }
}}}}
