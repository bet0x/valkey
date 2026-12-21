start_server {tags {"repl external:skip"}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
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
