# Multi-master flow control: a node holds the writes of its clients while a link to a peer lags, and asks the other
# nodes to hold theirs. DEBUG SLEEP on a peer makes its links lag.

proc mmf_info {n field} {
    getInfoProperty [$n info multimaster] $field
}

proc mmf_mesh {nodes} {
    foreach n $nodes {
        foreach m $nodes {
            if {$n ne $m} { [lindex $n 0] replicaof add [lindex $m 1] [lindex $m 2] }
        }
    }
}

# A deferring client that sends DEBUG SLEEP to node idx (the node then does not read its links).
proc mmf_sleep {idx secs} {
    set c [valkey_deferring_client $idx]
    $c debug sleep $secs
    return $c
}

# A deferring client of node idx that sends n writes in one pipeline.
proc mmf_writes {idx n cmd} {
    set c [valkey_deferring_client $idx]
    $c select 9
    $c read
    for {set i 0} {$i < $n} {incr i} { $c {*}[string map [list @ $i] $cmd] }
    return $c
}

# A field of the master_<n> line of the upstream at port of node n.
proc mmf_upstream_field {n port field} {
    foreach line [split [$n info] "\r\n"] {
        if {[regexp {^master_[0-9]+:} $line] && [string match "*,port=$port,*" $line] && [regexp "$field=(\[^,\]+)" $line -> v]} {
            return $v
        }
    }
    return {}
}

proc mmf_read_all {c n} {
    set last {}
    for {set i 0} {$i < $n} {incr i} { set last [$c read] }
    $c close
    return $last
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set nodes [list [list $A [srv -2 host] [srv -2 port]] [list $B [srv -1 host] [srv -1 port]] [list $C [srv 0 host] [srv 0 port]]]
    foreach n [list $A $B $C] { $n select 9 }
    mmf_mesh $nodes
    wait_for_condition 300 100 {
        [mmf_info $A active_upstream_runtime_links] == 2 && [mmf_info $B active_upstream_runtime_links] == 2 &&
        [mmf_info $C active_upstream_runtime_links] == 2
    } else {
        fail "the mesh did not connect"
    }
    $A set f:ready 1
    wait_for_condition 100 100 {[$B get f:ready] eq {1} && [$C get f:ready] eq {1}} else {fail "no replication"}

    test {MM flow: a node holds client writes while the frames to a peer wait for ACK, the mesh holds too, and the writes run when the peer catches up} {
        $A config set rreplay-pending-max-entries 40
        set holds_a [mmf_info $A mm_flow_holds]
        set requests_c [mmf_info $C mm_flow_requests]
        set postponed_c [mmf_info $C mm_flow_postponed]
        set sleeper [mmf_sleep -1 1.5]
        after 100
        set wa [mmf_writes -2 200 {incr f:c}]
        wait_for_condition 50 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold"}
        assert_match "upstream *:[srv -1 port]" [mmf_info $A mm_flow_lag_link]
        assert_morethan [mmf_info $A mm_flow_postponed] 0
        wait_for_condition 50 20 {[mmf_info $C mm_flow_holding] == 1} else {fail "C does not hold"}
        assert_morethan [mmf_info $C mm_flow_requests] $requests_c
        set wc [mmf_writes 0 1 {incr f:d}]
        wait_for_condition 50 20 {[mmf_info $C mm_flow_postponed] > $postponed_c} else {fail "the write on C does not wait"}
        assert_equal 200 [mmf_read_all $wa 200]
        assert_equal 1 [mmf_read_all $wc 1]
        $sleeper read
        $sleeper close
        wait_for_condition 100 50 {
            [mmf_info $A mm_flow_holding] == 0 && [mmf_info $C mm_flow_holding] == 0 &&
            [$B get f:c] == 200 && [$C get f:c] == 200 && [$A get f:d] == 1 && [$B get f:d] == 1
        } else {
            fail "the writes did not reach all nodes"
        }
        assert_morethan [mmf_info $A mm_flow_holds] $holds_a
        assert_equal 0 [count_log_message -2 "Dropped"]
        assert_equal 0 [count_log_message -2 "dropped frames without ACK"]
        $A config set rreplay-pending-max-entries 50000
    }

    test {MM flow: the frames of a peer link run during a hold} {
        $A config set rreplay-pending-max-entries 40
        set sleeper [mmf_sleep -1 1.5]
        after 100
        set wa [mmf_writes -2 200 {incr f:e}]
        wait_for_condition 50 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold"}
        set link [valkey_deferring_client -2]
        foreach cmd [list {select 9} {replconf capa rreplay-peer}] {
            $link {*}$cmd
            assert_equal OK [$link read]
        }
        $link rreplay 7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a 9 1 [clock microseconds] SET f:peer v
        assert_equal 1 [$link read]
        assert_equal v [$A get f:peer]
        assert_equal 1 [mmf_info $A mm_flow_holding]
        $link close
        assert_equal 200 [mmf_read_all $wa 200]
        $sleeper read
        $sleeper close
        wait_for_condition 100 50 {[mmf_info $A mm_flow_holding] == 0 && [$B get f:e] == 200} else {fail "no catch up"}
        $A config set rreplay-pending-max-entries 50000
    }

    test {MM flow: the replication stream to a peer replica holds the writes} {
        $A config set rreplay-pending-max-entries 0
        $A config set client-output-buffer-limit "replica 8mb 2mb 60"
        set sleeper [mmf_sleep -1 2]
        after 100
        set val [string repeat x 100000]
        set wa [mmf_writes -2 200 [list set f:big:@ $val]]
        wait_for_condition 100 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold"}
        assert_match "replica *:[srv -1 port]" [mmf_info $A mm_flow_lag_link]
        assert_equal OK [mmf_read_all $wa 200]
        $sleeper read
        $sleeper close
        wait_for_condition 200 50 {[mmf_info $A mm_flow_holding] == 0 && [$B exists f:big:199] == 1} else {fail "no catch up"}
        assert_equal 0 [count_log_message -2 "output buffer limits"]
        $A config set client-output-buffer-limit "replica 256mb 64mb 60"
        $A config set rreplay-pending-max-entries 50000
    }

    test {MM flow: a link that does not catch up stops to hold the writes} {
        $A config set rreplay-pending-max-entries 40
        set stalls [mmf_info $A mm_flow_stalls]
        set sleeper [mmf_sleep -1 4]
        set t0 [clock milliseconds]
        after 100
        set wa [mmf_writes -2 200 {incr f:s}]
        wait_for_condition 50 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold"}
        wait_for_condition 100 50 {[mmf_info $A mm_flow_stalls] > $stalls && [mmf_info $A mm_flow_holding] == 0} else {
            fail "the link does not stop to hold the writes"
        }
        assert_equal 200 [mmf_read_all $wa 200]
        assert_lessthan [expr {[clock milliseconds] - $t0}] 3800
        $sleeper read
        $sleeper close
        $A config set rreplay-pending-max-entries 50000
        wait_for_condition 300 100 {[$B get f:s] == 200 && [$C get f:s] == 200} else {fail "the nodes did not converge"}
    }

    test {MM flow: an upstream that rejects mm-hold does not stop the link, and a new link sends it again} {
        set bport [srv -1 port]
        set connects [count_log_message -2 "Connected multi-master peer forwarding link"]
        set unsupported [count_log_message -2 "does not support REPLCONF mm-hold"]
        assert_equal 0 [mmf_upstream_field $A $bport mm_hold_unsupported]
        $B config set multi-master no
        $A config set rreplay-pending-max-entries 40
        set sleeper [mmf_sleep 0 1.5]
        after 100
        set wa [mmf_writes -2 200 {incr f:u}]
        wait_for_condition 50 20 {[mmf_upstream_field $A $bport mm_hold_unsupported] == 1} else {
            fail "A did not see the error reply to mm-hold"
        }
        assert_equal 200 [mmf_read_all $wa 200]
        $sleeper read
        $sleeper close
        $A config set rreplay-pending-max-entries 50000
        assert_equal $connects [count_log_message -2 "Connected multi-master peer forwarding link"]
        assert_equal 0 [count_log_message -2 "Error reply on multi-master peer link"]
        assert_equal [expr {$unsupported + 1}] [count_log_message -2 "does not support REPLCONF mm-hold"]
        $B config set multi-master yes
        $B client kill type normal skipme yes
        wait_for_condition 100 100 {
            [mmf_upstream_field $A $bport mm_hold_unsupported] == 0 && [mmf_info $A active_upstream_runtime_links] == 2
        } else {
            fail "the new link did not reset mm_hold_unsupported"
        }
        wait_for_condition 300 100 {[$B get f:u] == 200 && [$C get f:u] == 200} else {fail "the nodes did not converge"}
    }

    test {MM flow: with multi-master-flow-control no the writes do not wait} {
        foreach n [list $A $B $C] { $n config set multi-master-flow-control no }
        $A config set rreplay-pending-max-entries 40
        set holds [mmf_info $A mm_flow_holds]
        set postponed [mmf_info $A mm_flow_postponed]
        set sleeper [mmf_sleep -1 1.5]
        after 100
        set t0 [clock milliseconds]
        set wa [mmf_writes -2 100 {incr f:n}]
        assert_equal 100 [mmf_read_all $wa 100]
        assert_lessthan [expr {[clock milliseconds] - $t0}] 1000
        assert_equal 0 [mmf_info $A mm_flow_holding]
        assert_equal $holds [mmf_info $A mm_flow_holds]
        assert_equal $postponed [mmf_info $A mm_flow_postponed]
        assert_equal 0 [mmf_info $A mm_flow_control]
        $sleeper read
        $sleeper close
        foreach n [list $A $B $C] { $n config set multi-master-flow-control yes }
        $A config set rreplay-pending-max-entries 50000
        wait_for_condition 300 100 {[$B get f:n] == 100 && [$C get f:n] == 100} else {fail "the nodes did not converge"}
    }

    test {MM flow: a hold that a peer asked for ends on time on a node without events} {
        $C config set hz 1
        set link [valkey_deferring_client 0]
        foreach cmd [list {select 9} {replconf capa rreplay-peer}] {
            $link {*}$cmd
            assert_equal OK [$link read]
        }
        for {set i 1} {$i <= 8} {incr i} {
            $link replconf mm-hold 200:1
            wait_for_condition 50 5 {[mmf_info $C mm_flow_holding] == 1} else {fail "C does not hold"}
            set t0 [clock milliseconds]
            set wc [mmf_writes 0 1 {incr f:t}]
            assert_equal $i [mmf_read_all $wc 1]
            assert_lessthan [expr {[clock milliseconds] - $t0}] 300
            after [expr {50 + int(rand() * 200)}]
        }
        $link close
        $C config set hz 10
    }
}
}
}

# X replicates from Y and W (forward links of X to them), Z replicates from X (forward link of Z to X), V replicates
# from Z. Y sleeps: the frames of X to Y wait for ACK.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set X [srv -4 client]
    set Y [srv -3 client]
    set W [srv -2 client]
    set Z [srv -1 client]
    set V [srv 0 client]
    foreach n [list $X $Y $W $Z $V] { $n select 9 }
    $X replicaof add [srv -3 host] [srv -3 port]
    $X replicaof add [srv -2 host] [srv -2 port]
    $Z replicaof add [srv -4 host] [srv -4 port]
    $V replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 300 100 {
        [mmf_info $X active_upstream_runtime_links] == 2 && [mmf_info $Z active_upstream_runtime_links] == 1 &&
        [mmf_info $V active_upstream_runtime_links] == 1
    } else {
        fail "the links did not connect"
    }
    $X set g:ready 1
    wait_for_condition 100 100 {[$Y get g:ready] eq {1} && [$W get g:ready] eq {1} && [$V get g:ready] eq {1}} else {fail "no replication"}

    test {MM flow: a node asks its upstreams and the peers that link to it to hold, they relay the request, and the writes wait instead of MMQUEUEFULL} {
        $X config set rreplay-pending-max-entries 40
        set req [lmap n [list $W $Z $V] {mmf_info $n mm_flow_requests}]
        set sleeper [mmf_sleep -3 1.5]
        after 100
        set wx [mmf_writes -4 200 {incr g:c}]
        wait_for_condition 50 20 {[mmf_info $X mm_flow_holding] == 1} else {fail "X does not hold"}
        wait_for_condition 50 20 {
            [mmf_info $W mm_flow_holding] == 1 && [mmf_info $Z mm_flow_holding] == 1 && [mmf_info $V mm_flow_holding] == 1
        } else {
            fail "the peers do not hold: W [mmf_info $W mm_flow_holding] Z [mmf_info $Z mm_flow_holding] V [mmf_info $V mm_flow_holding]"
        }
        foreach n [list $W $Z $V] r $req { assert_morethan [mmf_info $n mm_flow_requests] $r }
        assert_equal 200 [mmf_read_all $wx 200]
        $sleeper read
        $sleeper close
        wait_for_condition 100 50 {[$Y get g:c] == 200 && [$V get g:c] == 200 && [mmf_info $X mm_flow_holding] == 0} else {
            fail "the writes did not reach all nodes"
        }
        $X config set rreplay-pending-max-entries 50000
    }
}
}
}
}
}

# Without multi-master, the flow control does nothing: a replica that does not read does not hold the writes of the
# primary (the output buffer limit of the replica applies, as before).
start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {}}} {
    test {MM flow: a primary without multi-master does not hold writes} {
        set P [srv -1 client]
        set R [srv 0 client]
        $R replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[s 0 master_link_status] eq {up}} else {fail "the replica did not connect"}
        $P config set client-output-buffer-limit "replica 8mb 2mb 60"
        set sleeper [mmf_sleep 0 1.5]
        after 100
        set val [string repeat x 100000]
        set t0 [clock milliseconds]
        set wp [mmf_writes -1 100 [list set f:big:@ $val]]
        assert_equal OK [mmf_read_all $wp 100]
        assert_lessthan [expr {[clock milliseconds] - $t0}] 1000
        assert_equal 0 [s -1 blocked_clients]
        assert_no_match {*mm_flow*} [$P info multimaster]
        $sleeper read
        $sleeper close
        wait_for_condition 200 50 {[$R exists f:big:99] == 1} else {fail "the replica did not catch up"}
    }
}
}

# A leaf node (X replicates from Y, Y does not replicate from X): the replay queue of its primary Y can be full while X
# holds its client writes, for example with frames of other origins that X relays to Y. A client write then waits for
# the end of the hold. It does not get MMQUEUEFULL (the error is only for a link that does not catch up).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set X [srv -1 client]
    set Y [srv 0 client]
    foreach n [list $X $Y] { $n select 9 }
    $X replicaof add [srv 0 host] [srv 0 port]
    wait_for_condition 300 100 {[mmf_info $X active_upstream_runtime_links] == 1} else {fail "the link did not connect"}
    $X set q:ready 1
    wait_for_condition 100 100 {[$Y get q:ready] eq {1}} else {fail "no replication"}

    test {MM flow: a client write on a leaf node waits while the replay queue of its primary is full, without MMQUEUEFULL} {
        $X config set rreplay-pending-max-entries 40
        set sleeper [mmf_sleep 0 1.2]
        after 100
        set link [valkey_deferring_client -1]
        foreach cmd [list {select 9} {replconf capa rreplay-peer}] {
            $link {*}$cmd
            assert_equal OK [$link read]
        }
        set ts [clock microseconds]
        for {set i 1} {$i <= 60} {incr i} { $link rreplay 7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b 9 $i [expr {$ts + $i}] SET q:r:$i v }
        for {set i 1} {$i <= 60} {incr i} { assert_equal $i [$link read] }
        $link close
        wait_for_condition 50 20 {[mmf_info $X mm_flow_holding] == 1 && [mmf_info $X mm_status] eq {queue_full}} else {
            fail "X does not hold with a full queue: [mmf_info $X mm_flow_holding] [mmf_info $X mm_status]"
        }
        set postponed [mmf_info $X mm_flow_postponed]
        set wx [mmf_writes -1 1 {incr q:c}]
        assert_equal 1 [mmf_read_all $wx 1]
        assert_morethan [mmf_info $X mm_flow_postponed] $postponed
        $sleeper read
        $sleeper close
        $X config set rreplay-pending-max-entries 50000
        wait_for_condition 100 50 {[$Y get q:c] == 1 && [$Y get q:r:60] eq {v}} else {fail "the writes did not reach Y"}
    }
}
}
