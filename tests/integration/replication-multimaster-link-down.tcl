start_server {tags {"repl external:skip"}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set writer [srv -2 client]
    set p1 [srv -1 client]
    set p1_host [srv -1 host]
    set p1_port [srv -1 port]
    set p2 [srv 0 client]
    set p2_host [srv 0 host]
    set p2_port [srv 0 port]

    foreach n [list $writer $p1 $p2] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    # Stop both links of the writer to p1 (the replication link and the forward link with ACK).
    # The writer has no password for p1, so it cannot connect again until the password is removed.
    proc mm_cut_p1 {writer p1} {
        $p1 config set requirepass mmtestpass
        $writer client kill type master
        $p1 client kill type normal skipme yes
    }

    test {MM link down: setup with a primary and a forward link} {
        $writer replicaof add $p1_host $p1_port
        $writer replicaof add $p2_host $p2_port
        wait_for_condition 200 100 {
            [s -2 master_host] eq $p1_host &&
            [s -2 master_link_status] eq {up} &&
            [s -2 active_upstream_runtime_links] == 2
        } else {
            fail "writer did not connect to p1 (primary) and p2 (forward link)"
        }
        $writer set mm:ld:base ok
        wait_for_condition 100 50 {
            [$p1 get mm:ld:base] eq {ok} && [$p2 get mm:ld:base] eq {ok}
        } else {
            fail "write before the outage did not get to both upstreams"
        }
    }

    test {MM link down: own frames to the primary go on a forward link with ACK} {
        $writer set mm:ld:ack ok
        wait_for_condition 100 50 {
            [regexp {replay_last_acked=(\d+)} [s -2 master_0] -> acked] && $acked > 0 &&
            [string match "*host=$p1_host,port=$p1_port,*" [s -2 master_0]] &&
            [string match {*replay_pending_frames=0,*} [s -2 master_0]]
        } else {
            fail "the primary did not send an ACK: [s -2 master_0]"
        }
        $writer client kill type master
        $writer set mm:ld:ack2 ok
        wait_for_condition 100 20 {
            [$p1 get mm:ld:ack2] eq {ok}
        } else {
            fail "a write after the replication link stopped did not get to the primary on the forward link"
        }
        wait_for_condition 100 100 {
            [s -2 master_link_status] eq {up}
        } else {
            fail "primary link did not come back"
        }
    }

    # After a drop of a link that was up the node connects to the same primary again at once, and on localhost the
    # PSYNC can end before the next client command. A CLIENT PAUSE of p1 holds the handshake (PING), so the writes
    # really go while the primary link reconnects.
    test {MM link down: writes while the primary link reconnects get to both upstreams} {
        set psync_ok [status $p1 sync_partial_ok]
        $p1 client pause 2000 all
        $writer client kill type master
        for {set i 1} {$i <= 10} {incr i} {
            $writer set "mm:ld:short:$i" "v$i"
        }
        assert_equal {down} [s -2 master_link_status]
        wait_for_condition 100 100 {
            [s -2 master_link_status] eq {up}
        } else {
            fail "primary link did not come back"
        }
        assert_equal $p1_host [s -2 master_host]
        assert_equal $p1_port [s -2 master_port]
        assert_equal [expr {$psync_ok + 1}] [status $p1 sync_partial_ok]
        wait_for_condition 100 50 {
            [$p1 get mm:ld:short:10] eq {v10} && [$p2 get mm:ld:short:10] eq {v10}
        } else {
            fail "writes during the reconnect did not get to both upstreams"
        }
        for {set i 1} {$i <= 10} {incr i} {
            assert_equal "v$i" [$p1 get "mm:ld:short:$i"]
            assert_equal "v$i" [$p2 get "mm:ld:short:$i"]
        }
        assert_equal 0 [s -2 upstream_runtime_replay_pending_frames]
    }

    test {MM link down: one upstream for the long outage tests} {
        $writer replicaof remove $p2_host $p2_port
        wait_for_condition 200 100 {
            [s -2 master_host] eq $p1_host &&
            [s -2 master_link_status] eq {up} &&
            [s -2 configured_upstreams] == 1
        } else {
            fail "writer did not keep only p1 as its upstream"
        }
    }

    test {MM link down: writes during a long outage get to the primary} {
        mm_cut_p1 $writer $p1
        for {set i 1} {$i <= 100} {incr i} {
            $writer set "mm:ld:long:$i" "v$i"
            if {$i % 10 == 0} { after 100 }
        }
        assert_equal {down} [s -2 master_link_status]
        $p1 config set requirepass ""
        wait_for_condition 100 100 {
            [s -2 master_link_status] eq {up}
        } else {
            fail "primary link did not come back"
        }
        wait_for_condition 100 50 {
            [$p1 get mm:ld:long:100] eq {v100}
        } else {
            fail "writes during the outage did not get to the primary"
        }
        for {set i 1} {$i <= 100} {incr i} {
            assert_equal "v$i" [$p1 get "mm:ld:long:$i"]
        }
        assert_equal 0 [s -2 upstream_runtime_replay_pending_frames]
    }

    test {MM link down: client writes are rejected while the primary queue is full} {
        $writer config set rreplay-pending-max-entries 10
        mm_cut_p1 $writer $p1
        for {set i 1} {$i <= 10} {incr i} {
            $writer set "mm:ld:cap:$i" "v$i"
        }
        assert_error {MMQUEUEFULL*} {$writer set mm:ld:cap:11 v11}
        $writer multi
        assert_error {MMQUEUEFULL*} {$writer set mm:ld:cap:12 v12}
        assert_error {EXECABORT*} {$writer exec}
        assert_equal {v1} [$writer get mm:ld:cap:1]
        assert_equal 0 [s -2 upstream_runtime_replay_pending_dropped]

        $p1 config set requirepass ""
        wait_for_condition 100 100 {
            [s -2 master_link_status] eq {up} && [s -2 upstream_runtime_replay_pending_frames] == 0
        } else {
            fail "primary queue was not sent after the link came back"
        }
        $writer set mm:ld:cap:after ok
        wait_for_condition 100 50 {
            [$p1 get mm:ld:cap:after] eq {ok}
        } else {
            fail "write after the outage did not get to the primary"
        }
        for {set i 1} {$i <= 10} {incr i} {
            assert_equal "v$i" [$p1 get "mm:ld:cap:$i"]
        }
        assert_equal {} [$p1 get mm:ld:cap:11]
        assert_equal {} [$p1 get mm:ld:cap:12]
        $writer config set rreplay-pending-max-entries 50000
    }

    test {MM link down: no reject when the primary also replicates from the node} {
        set writer_host [srv -2 host]
        set writer_port [srv -2 port]
        $p1 replicaof add $writer_host $writer_port
        wait_for_condition 100 100 {
            [s -1 master_link_status] eq {up} && [string match {*replicates_from_us=1*} [s -2 master_0]]
        } else {
            fail "writer did not see p1 as its replica: [s -2 master_0]"
        }
        $writer config set rreplay-pending-max-entries 10
        set full_syncs [list [s -2 sync_full] [s -1 sync_full]]
        mm_cut_p1 $writer $p1
        for {set i 1} {$i <= 30} {incr i} {
            $writer set "mm:ld:mesh:$i" "v$i"
        }
        assert_equal {down} [s -2 master_link_status]
        assert_morethan [s -2 upstream_runtime_replay_pending_dropped] 0
        wait_for_condition 100 50 {
            [$p1 get mm:ld:mesh:30] eq {v30}
        } else {
            fail "p1 did not get the writes on its link from the writer"
        }
        for {set i 1} {$i <= 30} {incr i} {
            assert_equal "v$i" [$p1 get "mm:ld:mesh:$i"]
        }
        $p1 config set requirepass ""
        wait_for_condition 100 100 {
            [s -2 master_link_status] eq {up} && [s -2 upstream_runtime_replay_pending_frames] == 0
        } else {
            fail "primary queue was not sent after the link came back"
        }
        $writer config set rreplay-pending-max-entries 50000
        wait_for_digest_match [list $writer $p1]
        assert_equal $full_syncs [list [s -2 sync_full] [s -1 sync_full]]
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set a [srv -2 client]
    set a_host [srv -2 host]
    set a_port [srv -2 port]
    set b [srv -1 client]
    set b_host [srv -1 host]
    set b_port [srv -1 port]
    set c [srv 0 client]
    set c_host [srv 0 host]
    set c_port [srv 0 port]
    foreach n [list $a $b $c] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM link down: no reject in a full mesh when the primary does not replicate from the node} {
        $a replicaof add $b_host $b_port
        $a replicaof add $c_host $c_port
        $b replicaof add $a_host $a_port
        $b replicaof add $c_host $c_port
        $c replicaof add $a_host $a_port
        $c replicaof add $b_host $b_port
        wait_for_condition 300 100 {
            [s 0 master_host] eq $a_host && [s 0 master_port] == $a_port &&
            [s 0 master_link_status] eq {up} &&
            [s -2 active_upstream_runtime_links] == 2 &&
            [s -1 active_upstream_runtime_links] == 2 &&
            [s 0 active_upstream_runtime_links] == 2 &&
            [string match {*replicates_from_us=0,links_to_us=1,*} [s 0 master_0]]
        } else {
            fail "the mesh did not start: [s 0 master_0]"
        }
        $c config set rreplay-pending-max-entries 10
        $a config set requirepass mmtestpass
        $c client kill type master
        $a client kill type normal skipme yes
        for {set i 1} {$i <= 40} {incr i} {
            $c set "mm:mesh:$i" "v$i"
        }
        assert_morethan [s 0 upstream_runtime_replay_pending_dropped] 0
        $a config set requirepass ""
        wait_for_condition 300 100 {
            [s 0 upstream_runtime_replay_fullsync_requests] > 0 &&
            [$a get mm:mesh:40] eq {v40} && [$b get mm:mesh:40] eq {v40}
        } else {
            fail "the primary did not get the writes after the overflow: [s 0 master_0]"
        }
        for {set i 1} {$i <= 40} {incr i} {
            assert_equal "v$i" [$a get "mm:mesh:$i"]
        }
        $c config set rreplay-pending-max-entries 50000
        wait_for_digest_match [list $a $b $c]
    }
}
}
}

# B listens with tcp-backlog 0 and stops (SIGSTOP): one connection fills its accept queue, so the kernel drops each new
# SYN, as on a network cut. The forward link of A to B closes and its new connect waits in the SYN retries of the
# kernel (after 1, 3, 7, 15 s; with tcp_syn_linear_timeouts 4 after 1, 2, 3, 4, 6, 10, 18 s). B runs again 12 s after
# the close. Before, the link came up only at the next SYN retry, 3 to 7 s later; now a connect that is older than the
# connect timeout (repl-timeout / 20, at least 1 s) closes and a new one starts, so the link comes up soon after B can
# be reached.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no tcp-backlog 0}} {
    set A [srv -1 client]
    set B_host [srv 0 host]
    set B_port [srv 0 port]

    test {MM link down: a forward link whose connect starts while the peer drops SYNs connects soon after the peer can be reached} {
        $A config set repl-timeout 20
        $A replicaof add $B_host $B_port
        wait_for_condition 200 100 {
            [s -1 master_link_status] eq {up} && [s -1 active_upstream_runtime_links] == 1
        } else {
            fail "A did not connect to B"
        }
        set pattern "Connected multi-master peer forwarding link to $B_host:$B_port"
        set connected [count_log_message -1 $pattern]
        set timeouts [count_log_message -1 "Timeout connecting multi-master peer link to $B_host:$B_port"]
        set pid [srv 0 pid]
        pause_process $pid
        set filler [socket $B_host $B_port]
        $A client kill addr "$B_host:$B_port"
        set t_kill [clock milliseconds]
        wait_for_condition 50 100 {[s -1 active_upstream_runtime_links] == 0} else {fail "the forward link of A did not stop"}
        after [expr {12000 - ([clock milliseconds] - $t_kill)}]
        assert_equal $connected [count_log_message -1 $pattern]
        resume_process $pid
        set t_heal [clock milliseconds]
        wait_for_condition 150 100 {[count_log_message -1 $pattern] > $connected} else {fail "the forward link of A did not come back"}
        set up_ms [expr {[clock milliseconds] - $t_heal}]
        close $filler
        assert_lessthan $up_ms 3000
        assert_morethan [count_log_message -1 "Timeout connecting multi-master peer link to $B_host:$B_port"] $timeouts
        wait_for_condition 200 100 {[s -1 master_link_status] eq {up}} else {fail "the primary link of A did not come back"}
    }
}
}

# As above, for the primary link: the sync from a peer that is the primary waits for it. B runs again 24 s after the close:
# with one connect the last SYN retry before repl-timeout (60 s) is then past, and the next one comes 10 s later or more. The
# same primary stays, also with a second upstream.
start_server {tags {"repl external:skip slow"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no tcp-backlog 0}} {
    set A [srv -2 client]
    set B [srv 0 client]
    set B_host [srv 0 host]
    set B_port [srv 0 port]

    test {MM link down: a primary link whose connect starts while the peer drops SYNs connects soon after the peer can be reached} {
        $A replicaof add $B_host $B_port
        $A replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 200 100 {
            [s -2 master_link_status] eq {up} && [s -2 active_upstream_runtime_links] == 2
        } else {
            fail "A did not connect to its upstreams"
        }
        assert_equal $B_port [s -2 master_port]
        set pid [srv 0 pid]
        pause_process $pid
        set filler [socket $B_host $B_port]
        $A client kill type primary
        wait_for_condition 50 100 {[s -2 master_link_status] eq {down}} else {fail "the primary link of A did not stop"}
        after 24000
        assert_equal down [s -2 master_link_status]
        assert_equal $B_port [s -2 master_port]
        resume_process $pid
        set t_heal [clock milliseconds]
        wait_for_condition 450 100 {[s -2 master_link_status] eq {up}} else {fail "the primary link of A did not come back"}
        set up_ms [expr {[clock milliseconds] - $t_heal}]
        close $filler
        assert_lessthan $up_ms 6000
        assert_equal $B_port [s -2 master_port]
        assert_morethan [count_log_message -2 "Timeout connecting to the PRIMARY $B_host:$B_port"] 3
    }
}
}
}

# C has two upstreams: A (its primary, the first upstream runtime) and B. The links of C to A are down, and a write of
# a client of C makes the queue of A pass rreplay-pending-max-entries: the queue drops a frame that it did not send and
# stops (it frees all its frames). The first queue takes the encoded frame of the write, so the stop must not free the
# frame that the next upstreams still get. B must get each frame intact: no wrong value, no error reply, no protocol
# error. With jemalloc the freed bytes often stay intact; a build with libc malloc, ASAN or valgrind shows a reuse.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set a [srv -2 client]
    set a_host [srv -2 host]
    set a_port [srv -2 port]
    set b [srv -1 client]
    set b_host [srv -1 host]
    set b_port [srv -1 port]
    set c [srv 0 client]
    set c_host [srv 0 host]
    set c_port [srv 0 port]
    foreach n [list $a $b $c] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM link down: the frame that overflows the queue of the first upstream on a down link goes intact to the second upstream} {
        $a replicaof add $b_host $b_port
        $a replicaof add $c_host $c_port
        $b replicaof add $a_host $a_port
        $b replicaof add $c_host $c_port
        $c replicaof add $a_host $a_port
        $c replicaof add $b_host $b_port
        wait_for_condition 300 100 {
            [s 0 master_host] eq $a_host && [s 0 master_port] == $a_port &&
            [s 0 master_link_status] eq {up} &&
            [s -2 active_upstream_runtime_links] == 2 &&
            [s -1 active_upstream_runtime_links] == 2 &&
            [s 0 active_upstream_runtime_links] == 2 &&
            [string match "*host=$a_host,port=$a_port,*" [s 0 master_0]] &&
            [string match "*host=$b_host,port=$b_port,*" [s 0 master_1]]
        } else {
            fail "the mesh did not start: [s 0 master_0] [s 0 master_1]"
        }
        $c set mm:ov:ready 1
        wait_for_condition 100 50 {[$a get mm:ov:ready] eq {1} && [$b get mm:ov:ready] eq {1}} else {
            fail "no replication before the outage"
        }
        $c config set rreplay-pending-max-entries 10
        set errors_b [s -1 total_error_replies]
        set stops [count_log_message 0 "(link down) lost frames"]
        set link_errors [count_log_message 0 "Error reply on multi-master peer link $b_host:$b_port"]
        $a config set requirepass mmtestpass
        $c client kill type master
        $a client kill type normal skipme yes
        wait_for_condition 50 100 {[s 0 master_link_status] eq {down}} else {fail "the link of C to A did not stop"}
        for {set i 1} {$i <= 40} {incr i} {
            $c set "mm:ov:$i" "v$i:[string repeat x 300]"
        }
        assert_morethan [s 0 upstream_runtime_replay_pending_dropped] 0
        assert_morethan [count_log_message 0 "(link down) lost frames"] $stops
        assert_equal PONG [$c ping]
        wait_for_condition 100 50 {[$b get mm:ov:40] eq "v40:[string repeat x 300]"} else {
            fail "B did not get the writes of C: [$b get mm:ov:40]"
        }
        for {set i 1} {$i <= 40} {incr i} {
            assert_equal "v$i:[string repeat x 300]" [$b get "mm:ov:$i"]
        }
        assert_equal $errors_b [s -1 total_error_replies]
        assert_equal 0 [count_log_message -1 "Protocol error.*from client"]
        assert_equal $link_errors [count_log_message 0 "Error reply on multi-master peer link $b_host:$b_port"]
        $a config set requirepass ""
        $c config set rreplay-pending-max-entries 50000
        wait_for_condition 300 100 {
            [s 0 master_link_status] eq {up} && [$a get mm:ov:40] eq "v40:[string repeat x 300]"
        } else {
            fail "A did not get the writes of C after the outage: [s 0 master_0]"
        }
        wait_for_digest_match [list $a $b $c]
    }
}
}
}

# A node of a mesh does not reject writes when the queue of its primary is full, also in the first second of the link,
# before its cron sets the flags of the upstream.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-flow-control no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-flow-control no}} {
    test {MM link down: no reject in a mesh when the queue of a new primary link fills at once} {
        set a [srv -1 client]
        set b [srv 0 client]
        $b replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 300 100 {[s 0 master_link_status] eq {up} && [s 0 active_upstream_runtime_links] == 1} else {fail "no link of B"}
        for {set round 1} {$round <= 20} {incr round} {
            $a replicaof add [srv 0 host] [srv 0 port]
            wait_for_condition 500 10 {[s -1 active_upstream_runtime_links] == 1 && [s -1 master_link_status] eq {up}} else {fail "no link of A"}
            $a debug pause-cron 1
            if {[string match {*replicates_from_us=0,links_to_us=0,*} [s -1 master_0]]} break
            $a debug pause-cron 0
            $a replicaof remove [srv 0 host] [srv 0 port]
        }
        assert_lessthan $round 21
        $a config set rreplay-pending-max-entries 10
        set sleeper [valkey_deferring_client]
        $sleeper debug sleep 1
        after 100
        for {set i 1} {$i <= 40} {incr i} {$a set mm:new:$i v$i}
        $a debug pause-cron 0
        assert_equal OK [$sleeper read]
        $sleeper close
        $a config set rreplay-pending-max-entries 50000
        wait_for_condition 300 100 {[$b get mm:new:40] eq {v40}} else {fail "B did not get the writes"}
        wait_for_digest_match [list $a $b]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM link down: the links that a peer refuses each second write one line to the log, and a line when the peer accepts them} {
        set a [srv -1 client]
        set b [srv 0 client]
        set a_addr "[srv -1 host]:[srv -1 port]"
        $b replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 300 100 {[s 0 master_link_status] eq {up} && [s 0 active_upstream_runtime_links] == 1} else {fail "no link of B"}
        set patterns [list "Error reply on multi-master peer link $a_addr: -WRONGPASS" "Unable to AUTH to PRIMARY" \
            "Connected multi-master peer forwarding link to $a_addr" "PRIMARY <-> REPLICA sync started" "PRIMARY $a_addr accepts this node again"]
        $b config set primaryauth wrong loglevel notice
        set before [lmap p $patterns {count_log_message 0 $p}]
        $a config set requirepass mmtestpass
        $a client kill type normal skipme yes
        $b client kill type master
        set rejected [s -1 acl_access_denied_auth]
        wait_for_condition 200 100 {[s -1 acl_access_denied_auth] >= $rejected + 8} else {fail "B did not try its links again"}
        set during [lmap p $patterns b0 $before {expr {[count_log_message 0 $p] - $b0}}]
        assert_equal {1 1 1 1 0} $during
        $b config set primaryauth mmtestpass
        wait_for_condition 200 100 {[s 0 master_link_status] eq {up} && [s 0 active_upstream_runtime_links] == 1} else {fail "the links of B did not come back"}
        wait_for_condition 50 100 {[count_log_message 0 [lindex $patterns 2]] == [lindex $before 2] + 2} else {fail "no line for the new forward link"}
        assert_equal [expr {[lindex $before 4] + 1}] [count_log_message 0 [lindex $patterns 4]]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-flow-control no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 multi-master-flow-control no}} {
    test {MM link down: the limits for normal clients do not close a link with a large queue, and its memory evicts no other client} {
        set a [srv -1 client]
        set b [srv 0 client]
        $a replicaof add [srv 0 host] [srv 0 port]
        $b replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 300 100 {[status $a mm_mesh_closed] == 1 && [status $b mm_mesh_closed] == 1} else {fail "the mesh did not close"}
        foreach n [list $a $b] {$n config set maxmemory-clients 2mb client-output-buffer-limit "normal 2mb 0 0"}
        set pattern "Connected multi-master peer forwarding link"
        pause_process [srv 0 pid]
        foreach type {replica primary normal} {$a client kill type $type skipme yes}
        wait_for_condition 50 100 {[s -1 active_upstream_runtime_links] == 0} else {fail "the forward link did not stop"}
        wait_for_condition 50 100 {[s -1 active_upstream_runtime_links] == 1} else {fail "the forward link did not connect"}
        set connects [count_log_message -1 $pattern]
        set app [valkey_client -1]
        $a eval {for i=1,12000 do redis.call('set','q:'..i,string.rep('x',1000)) end} 0
        after 3000
        set result [list [s -1 evicted_clients] [s -1 client_output_buffer_limit_disconnections] [expr {[count_log_message -1 $pattern] - $connects}]]
        resume_process [srv 0 pid]
        assert_equal {0 0 0} $result
        assert_equal PONG [$app ping]
        $app close
        wait_for_condition 100 100 {[$b dbsize] == 12000} else {fail "the peer has [$b dbsize] keys of 12000"}
        assert_equal $connects [count_log_message -1 $pattern]
        foreach n [list $a $b] {assert_equal {0 0} [list [status $n evicted_clients] [status $n client_output_buffer_limit_disconnections]]}
    }
}
}
