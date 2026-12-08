foreach topology {mesh ring} {
start_server {tags {"multi-master external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    for {set j 0} {$j < 4} {incr j} {
        set R($j) [srv [expr 0-$j] client]
        set RH($j) [srv [expr 0-$j] host]
        set RP($j) [srv [expr 0-$j] port]
    }

    if {$topology eq "mesh"} {
        # Star mesh anchored at node0 (stable with current active-upstream runtime).
        $R(1) replicaof add $RH(0) $RP(0)
        $R(2) replicaof add $RH(0) $RP(0)
        $R(3) replicaof add $RH(0) $RP(0)
    } else {
        # Ring-like chain rooted at node0.
        $R(1) replicaof add $RH(0) $RP(0)
        $R(2) replicaof add $RH(1) $RP(1)
        $R(3) replicaof add $RH(2) $RP(2)
    }

    test "$topology all nodes up" {
        for {set j 1} {$j < 4} {incr j} {
            wait_for_condition 100 100 {
                [string match {*master_global_link_status:up*} [$R($j) info replication]]
            } else {
                fail "node $j did not establish replication link"
            }
        }
    }

    test "$topology propagates writes over cycle links" {
        for {set n 1} {$n < 4} {incr n} {
            set key "mm:key:$n"
            set val "v$n"
            $R(0) set $key $val
            wait_for_condition 100 100 {
                [$R($n) get $key] eq $val
            } else {
                fail "node $n did not receive key '$key' from root node"
            }
        }
    }

    test "$topology converges after sequential updates" {
        $R(0) set mm:counter 1
        after 200
        $R(0) set mm:counter 2
        after 200
        $R(0) set mm:counter 3
        wait_for_condition 150 100 {
            [$R(0) get mm:counter] eq [$R(1) get mm:counter] &&
            [$R(1) get mm:counter] eq [$R(2) get mm:counter] &&
            [$R(2) get mm:counter] eq [$R(3) get mm:counter]
        } else {
            fail "cluster did not converge on the same counter value"
        }
    }
}}}}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
    test {MM config: a rewritten config with multi-master-no-forward loads after a restart} {
        r config set active-replica yes
        r config set multi-master yes
        r config set multi-master-no-forward yes
        r config rewrite
        restart_server 0 true false
        assert_equal {active-replica yes} [r config get active-replica]
        assert_equal {multi-master yes} [r config get multi-master]
        assert_equal {multi-master-no-forward yes} [r config get multi-master-no-forward]
        assert_error {*multi-master cannot be disabled*} {r config set multi-master no}
    }
}

test {MM config: the dependencies are still checked at startup} {
    catch {exec src/valkey-server --port 0 --multi-master yes} err
    assert_match {*multi-master requires active-replica yes*} $err
    catch {exec src/valkey-server --port 0 --active-replica yes --multi-master-no-forward yes} err
    assert_match {*multi-master-no-forward requires multi-master yes*} $err
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set nodeA [srv -2 client]
    set nodeA_host [srv -2 host]
    set nodeA_port [srv -2 port]
    set nodeB [srv -1 client]
    set plain [srv 0 client]

    foreach n [list $nodeA $nodeB] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM implicit deletes: setup with an MM peer and a plain replica of the same node} {
        $nodeB replicaof add $nodeA_host $nodeA_port
        $plain replicaof $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [status $plain master_link_status] eq {up}
        } else {
            fail "the replicas did not connect"
        }
    }

    test {MM implicit deletes: a plain replica deletes a key that expired on the MM node} {
        $nodeA set mm:imp:keep v
        $nodeA set mm:imp:ttl v px 300
        wait_for_condition 100 50 {
            [$plain dbsize] == 2 && [$nodeB dbsize] == 2
        } else {
            fail "the keys did not get to the replicas"
        }
        wait_for_condition 100 50 {
            [$nodeA dbsize] == 1 && [$plain dbsize] == 1 && [$nodeB dbsize] == 1
        } else {
            fail "the expired key stays: A=[$nodeA dbsize] plain=[$plain dbsize] B=[$nodeB dbsize]"
        }
        assert_equal {v} [$plain get mm:imp:keep]
    }

    test {MM implicit deletes: a plain replica deletes a hash field that expired on the MM node} {
        $nodeA hset mm:imp:h f1 v f2 v
        $nodeA hpexpire mm:imp:h 300 FIELDS 1 f1
        wait_for_condition 100 50 {
            [$plain exists mm:imp:h] == 1 && [$nodeB exists mm:imp:h] == 1
        } else {
            fail "the hash did not get to the replicas"
        }
        wait_for_condition 100 50 {
            [$nodeA hlen mm:imp:h] == 1 && [$plain hlen mm:imp:h] == 1
        } else {
            fail "the expired field stays on the plain replica: A=[$nodeA hlen mm:imp:h] plain=[$plain hlen mm:imp:h]"
        }
        assert_equal {f2} [$plain hkeys mm:imp:h]
    }

    test {MM implicit deletes: an eviction on the MM node gets to a plain replica, not to an MM peer} {
        $nodeA flushall
        wait_for_condition 100 50 {
            [$plain dbsize] == 0 && [$nodeB dbsize] == 0
        } else {
            fail "FLUSHALL did not get to the replicas"
        }
        set payload [string repeat x 1000]
        for {set i 0} {$i < 300} {incr i} {
            $nodeA set "mm:imp:evict:$i" $payload
        }
        wait_for_condition 100 50 {
            [$plain dbsize] == 300 && [$nodeB dbsize] == 300
        } else {
            fail "the keys did not get to the replicas"
        }
        $nodeA config set maxmemory-policy allkeys-random
        $nodeA config set maxmemory [expr {[s -2 used_memory] - 100000}]
        $nodeA set mm:imp:evict:trigger v
        $nodeA config set maxmemory 0
        assert_morethan 300 [$nodeA dbsize]
        wait_for_condition 100 50 {
            [$plain dbsize] == [$nodeA dbsize]
        } else {
            fail "the plain replica did not get the evictions: A=[$nodeA dbsize] plain=[$plain dbsize]"
        }
        assert_equal [$nodeA debug digest] [$plain debug digest]
        after 500
        assert_equal 301 [$nodeB dbsize]
        $nodeA config set maxmemory-policy noeviction
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set primary [srv -1 client]
    set primary_host [srv -1 host]
    set primary_port [srv -1 port]
    set replica [srv 0 client]

    test {INFO replication: the replica line has uuid only with multi-master} {
        $replica replicaof $primary_host $primary_port
        wait_for_condition 100 100 {
            [string match {*slave0:*state=online*} [$primary info replication]]
        } else {
            fail "the replica did not come online"
        }
        assert_no_match {*uuid=*} [$primary info replication]

        $replica replicaof no one
        foreach n [list $primary $replica] {
            $n config set active-replica yes
            $n config set multi-master yes
        }
        $replica replicaof $primary_host $primary_port
        set id [status $replica mm_origin_id]
        wait_for_condition 100 100 {
            [string match "*slave0:*state=online*uuid=$id*" [$primary info replication]]
        } else {
            fail "the replica line has no uuid with multi-master: [$primary info replication]"
        }
    }
}
}
