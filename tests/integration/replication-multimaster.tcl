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
                [string match {*master_global_link_status:up*} [$R($j) info multimaster]]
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

proc mm_cfg_values {r} {
    set out {}
    foreach name {active-replica multi-master multi-master-no-forward maxmemory} {
        lappend out [lindex [$r config get $name] 1]
    }
    return $out
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
    test {MM config: CONFIG SET of active-replica, multi-master and multi-master-no-forward in one call does not depend on the order} {
        assert_equal OK [r config set multi-master yes active-replica yes]
        assert_equal {yes yes no 0} [mm_cfg_values r]
        assert_equal 1 [s multi_master]
        assert_equal OK [r config set active-replica no multi-master no]
        assert_equal {no no no 0} [mm_cfg_values r]
        assert_equal 0 [s multi_master]
        assert_equal OK [r config set active-replica yes multi-master yes]
        assert_equal OK [r config set multi-master no active-replica no]
        assert_equal {no no no 0} [mm_cfg_values r]
        assert_equal OK [r config set multi-master-no-forward yes multi-master yes active-replica yes]
        assert_equal {yes yes yes 0} [mm_cfg_values r]
        assert_equal 1 [s multi_master]
        assert_equal OK [r config set active-replica no multi-master no multi-master-no-forward no]
        assert_equal {no no no 0} [mm_cfg_values r]
        assert_equal 0 [s multi_master]
    }

    test {MM config: CONFIG SET in one call with an invalid result fails and keeps all values} {
        assert_error {*multi-master requires active-replica yes*} {r config set maxmemory 10mb multi-master yes active-replica no}
        assert_error {*multi-master requires active-replica yes*} {r config set active-replica no multi-master yes maxmemory 10mb}
        assert_error {*multi-master-no-forward requires multi-master yes*} {r config set multi-master-no-forward yes active-replica yes}
        assert_equal {no no no 0} [mm_cfg_values r]
        assert_error {*argument 'maxmemory'*} {r config set active-replica yes multi-master yes maxmemory bad}
        assert_error {*argument 'maxmemory'*} {r config set multi-master-no-forward yes multi-master yes active-replica yes maxmemory bad}
        assert_equal {no no no 0} [mm_cfg_values r]
        assert_equal 0 [s multi_master]

        r config set active-replica yes multi-master yes
        set id [s mm_origin_id]
        assert_error {*active-replica cannot be disabled while multi-master is enabled*} {r config set active-replica no maxmemory 10mb}
        assert_error {*multi-master-no-forward requires multi-master yes*} {r config set multi-master-no-forward yes multi-master no}
        assert_error {*multi-master-no-forward requires multi-master yes*} {r config set multi-master no multi-master-no-forward yes}
        assert_error {*argument 'maxmemory'*} {r config set multi-master no active-replica no maxmemory bad}
        assert_equal {yes yes no 0} [mm_cfg_values r]
        r config set multi-master-no-forward yes
        assert_error {*multi-master cannot be disabled while multi-master-no-forward is enabled*} {r config set multi-master no active-replica no}
        assert_error {*multi-master cannot be disabled while multi-master-no-forward is enabled*} {r config set active-replica no multi-master no}
        assert_equal {yes yes yes 0} [mm_cfg_values r]
        assert_equal 1 [s multi_master]
        assert_equal $id [s mm_origin_id]
        assert_equal 0 [count_log_message 0 "Failed restoring"]
        assert_equal OK [r config set multi-master no multi-master-no-forward no active-replica no]
        assert_equal {no no no 0} [mm_cfg_values r]
    }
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
        $nodeA config set maxmemory [expr {[s -2 used_memory] - [s -2 mem_not_counted_for_evict] - 100000}]
        $nodeA set mm:imp:evict:trigger v
        $nodeA config set maxmemory 0
        assert_morethan 300 [$nodeA dbsize]
        wait_for_condition 100 50 {
            [$plain dbsize] == [$nodeA dbsize]
        } else {
            fail "the plain replica did not get the evictions: A=[$nodeA dbsize] plain=[$plain dbsize]"
        }
        assert_equal [dataset_digest $nodeA] [dataset_digest $plain]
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

proc mm_info_mm_lines {txt} {
    return [regexp -all -inline -line {^(?:mm_|mvcc_|rreplay_|upstream_runtime_|active_replica|multi_master|connected_masters|configured_upstreams|master_global_link_status|master_[0-9]+:).*$} $txt]
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set P [srv -2 client]
    set A [srv -1 client]
    set B [srv 0 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B_host [srv 0 host]
    set B_port [srv 0 port]

    test {INFO multimaster: a node without peers} {
        set info [$A info multimaster]
        assert_match "# Multimaster\r\nmm_status:no_peers\r\nmm_ready:1\r\nmm_synced:0\r\nmm_peers_configured:0\r\nmm_peers_connected:0\r\n*" $info
    }

    test {INFO multimaster: two linked nodes are ready and synced} {
        $A replicaof add $B_host $B_port
        $B replicaof add $A_host $A_port
        foreach r [list $A $B] {
            wait_for_condition 100 100 {
                [status $r mm_status] eq {ok} && [status $r mm_synced] == 1 && [status $r mm_pending_frames] == 0
            } else {
                fail "the node is not synced: [$r info multimaster]"
            }
            assert_equal 1 [status $r mm_ready]
            assert_equal 1 [status $r mm_peers_configured]
            assert_equal 1 [status $r mm_peers_connected]
        }
        $A set mm:info v
        wait_for_condition 100 50 {
            [$B get mm:info] eq {v}
        } else {
            fail "the write did not replicate"
        }
        assert_match "*,origin=[status $A mm_origin_id],*" [$B info multimaster]
    }

    test {INFO multimaster: the multi-master fields are only in this section} {
        foreach r [list $A $B] {
            assert_equal {} [mm_info_mm_lines [$r info replication]]
            assert_no_match {*mm_origin_id*} [$r info server]
            assert_match "*\r\n# Multimaster\r\nmm_status:*" [$r info]
            assert_match "*\r\n# Multimaster\r\nmm_status:*" [$r info everything]
            assert_morethan [llength [mm_info_mm_lines [$r info multimaster]]] 50
        }
    }

    test {INFO multimaster: a peer link that is not up gives degraded} {
        $A replicaof add 127.0.0.1 1
        wait_for_condition 100 100 {
            [status $A mm_status] eq {degraded}
        } else {
            fail "the status is not degraded: [$A info multimaster]"
        }
        assert_equal 1 [status $A mm_ready]
        assert_equal 0 [status $A mm_synced]
        assert_equal 2 [status $A mm_peers_configured]
        assert_equal 1 [status $A mm_peers_connected]
        $A replicaof remove 127.0.0.1 1
        wait_for_condition 100 100 {
            [status $A mm_status] eq {ok} && [status $A mm_synced] == 1
        } else {
            fail "the status did not come back to ok: [$A info multimaster]"
        }
    }

    test {INFO multimaster: no section and no multi-master fields without active-replica} {
        assert_equal {} [$P info multimaster]
        assert_no_match {*# Multimaster*} [$P info]
        assert_no_match {*# Multimaster*} [$P info everything]
        assert_equal {} [mm_info_mm_lines [$P info]]
        assert_no_match {*mm_origin_id*} [$P info server]
    }

    test {INFO multimaster: a plain replica of a multi-master node shows the section as disabled} {
        $P replicaof $A_host $A_port
        wait_for_condition 100 100 {
            [status $P master_link_status] eq {up} && [status $P mm_status] eq {disabled}
        } else {
            fail "the replica has no disabled multi-master section: [$P info multimaster]"
        }
        assert_equal 1 [status $P mm_synced]
        assert_equal {} [mm_info_mm_lines [$P info replication]]
        $P replicaof no one
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]

    test {INFO multimaster: the origin of an upstream is in its master line from the link handshake, before the first heartbeat} {
        $B debug mm-heartbeat-off 1
        $B replicaof add $A_host $A_port
        set origin [status $A mm_origin_id]
        wait_for_condition 100 50 {
            [regexp -line {^master_0:.*} [$B info multimaster] line] && [string match "*,origin=$origin,*" $line]
        } else {
            fail "the master line has no origin of the upstream: [$B info multimaster]"
        }
        assert_match "*,mm_clock_sent=0,*" $line
        $B debug mm-heartbeat-off 0
    }
}
}

# The start log of a test server, up to "Ready to accept connections" (the framework writes the test names after it).
proc mm_start_log {level} {
    set fd [open [srv $level stdout] r]
    set log [read $fd]
    close $fd
    set end [string first "Ready to accept connections" $log]
    if {$end >= 0} {set log [string range $log 0 $end]}
    return $log
}

# The test servers show the logo (the framework reads " PID: " from it), so the path without the logo starts a server
# here and returns its port and its log.
proc mm_start_log_nologo {args} {
    set dir [file normalize [tmpdir mmstartlog]]
    set port [find_available_port $::baseport $::portcount]
    set logfile [file join $dir log]
    set pid [exec $::VALKEY_SERVER_BIN --port $port --dir $dir --save "" --always-show-logo no --logfile $logfile {*}$args &]
    wait_for_condition 100 50 {
        [file exists $logfile] && [string match "*Ready to accept connections*" [exec cat $logfile]]
    } else {
        catch {exec kill $pid}
        fail "the server on port $port did not start"
    }
    exec kill $pid
    wait_for_condition 100 50 {![is_alive $pid]} else {fail "the server on port $port did not stop"}
    return [list $port [exec cat $logfile]]
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mm-divergence-repair no}} {
    test {Start log: a multi-master node adds multi-master to the banner, a multi-master no node logs the upstream text} {
        set log [mm_start_log 0]
        assert {[regexp -line {Running in standalone mode, multi-master$} $log]}
        assert {![regexp -line {Running in standalone mode$} $log]}
        set origin [status [srv 0 client] mm_origin_id]
        assert_match "*Multi-master origin ID: $origin\n*Multi-master summary: origin ID $origin, standalone mode, configured upstreams 0, peer clusters 0, mm-divergence-repair no.*" $log

        set log [mm_start_log -1]
        assert {[regexp -line {Running in standalone mode$} $log]}
        assert {![string match "*multi-master*" $log]}
        assert {![string match "*Multi-master*" $log]}

        lassign [mm_start_log_nologo --active-replica yes --multi-master yes] port log
        assert_match "*Running mode=standalone, multi-master, port=$port.*" $log
        assert_match "*Multi-master summary: origin ID *, standalone mode, configured upstreams 0, peer clusters 0, mm-divergence-repair yes.*" $log

        lassign [mm_start_log_nologo] port log
        assert_match "*Running mode=standalone, port=$port.*" $log
        assert {![string match "*multi-master*" $log]}
        assert {![string match "*Multi-master*" $log]}
    }
}
}
