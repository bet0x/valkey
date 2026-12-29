# The guard against clocks far in the future (mm-max-clock-ahead): a frame, a clock heartbeat or an RDB of a peer with a
# clock too far ahead does not change this node. The link waits (no ACK, no skip), and the frame applies when the clock
# is in the limit. The servers omit the line of default.conf that turns the guard off, so they have the real default.

set mm_ca_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}
set ::mm_ca_hour 3600000000
set mm_ca_opts [list tags {"repl external:skip"} omit {mm-max-clock-ahead} overrides $mm_ca_overrides]

# A forward link of origin to the node: the RREPLAY frames on it are frames of a peer.
proc mm_ca_link {origin} {
    set c [valkey_deferring_client]
    foreach cmd [list {select 9} {replconf capa rreplay-peer} [list replconf uuid $origin] [list replconf mm-boot 1]] {
        $c {*}$cmd
        assert_equal OK [$c read]
    }
    return $c
}

# Read the next reply that is not +MMCLOCKAHEAD, +MMAPPLIED or +MMHOLD.
proc mm_ca_reply {c} {
    while 1 {
        set reply [$c read]
        if {![string match MMCLOCKAHEAD* $reply] && ![string match MMAPPLIED* $reply] && ![string match MMHOLD* $reply]} { return $reply }
    }
}

proc mm_ca_wait_held {n} {
    wait_for_condition 100 50 {
        [s mm_clock_ahead_held_links] == $n
    } else {
        fail "[s mm_clock_ahead_held_links] links are on hold, not $n"
    }
}

start_server $mm_ca_opts {
    r select 9

    test {MM clock ahead: the default is 60000 ms} {
        assert_equal {mm-max-clock-ahead 60000} [r config get mm-max-clock-ahead]
    }

    test {MM clock ahead: a frame 1 hour ahead does not change the key, the MVCC clock or the progress, and no frame is lost} {
        set origin [string repeat a 40]
        set other [string repeat b 40]
        set now [clock microseconds]
        set c [mm_ca_link $origin]
        $c rreplay $origin 9 1 $now SET mm:ca:first 1
        assert_equal 1 [mm_ca_reply $c]
        set refused [s mm_clock_ahead_refused]
        $c rreplay $origin 9 2 [expr {$now + $::mm_ca_hour}] SET mm:ca:far far
        $c rreplay $other 9 7 [expr {$now + 5}] SET mm:ca:other 1
        mm_ca_wait_held 1
        assert_match "MMCLOCKAHEAD $origin 35*" [$c read]
        after 1200
        assert_equal [expr {$refused + 1}] [s mm_clock_ahead_refused]
        assert_equal 0 [r exists mm:ca:far mm:ca:other]
        assert {[s mvcc_clock] < [clock microseconds] + 1000000}
        assert_match "*id=$origin,*,replay_id=1,*" [r info multimaster]
        r set mm:ca:far local
        assert_equal local [r get mm:ca:far]
        assert {[s mvcc_clock] < [clock microseconds] + 1000000}
        assert_equal 0 [s mm_link_reject_resends]
        assert_equal 1 [count_log_message 0 "is on hold: a clock of origin $origin"]
        $c close
        mm_ca_wait_held 0

        set c [mm_ca_link $origin]
        $c rreplay $origin 9 2 [expr {$now + $::mm_ca_hour}] SET mm:ca:far far
        $c rreplay $other 9 7 [expr {$now + 5}] SET mm:ca:other 1
        mm_ca_wait_held 1
        assert_equal local [r get mm:ca:far]
        r config set mm-max-clock-ahead 0
        assert_equal 2 [mm_ca_reply $c]
        assert_equal 7 [mm_ca_reply $c]
        assert_equal far [r get mm:ca:far]
        assert_equal 1 [r get mm:ca:other]
        assert_morethan [s mvcc_clock] [expr {[clock microseconds] + $::mm_ca_hour / 2}]
        r config set mm-max-clock-ahead 60000
    }

    test {MM clock ahead: a clock that is not above the MVCC clock of the node is accepted} {
        set c [mm_ca_link [string repeat c 40]]
        $c rreplay [string repeat c 40] 9 1 [s mvcc_clock] SET mm:ca:known 1
        assert_equal 1 [mm_ca_reply $c]
        assert_equal 1 [r get mm:ca:known]
        $c close
    }
}

start_server $mm_ca_opts {
    r select 9

    test {MM clock ahead: a frame above the limit by 2 s applies after 2 s, one time} {
        set origin [string repeat a 40]
        set c [mm_ca_link $origin]
        set start [clock milliseconds]
        $c rreplay $origin 9 1 [expr {[clock microseconds] + 62000000}] RPUSH mm:ca:list x
        mm_ca_wait_held 1
        assert_equal 0 [r exists mm:ca:list]
        assert_equal 1 [mm_ca_reply $c]
        assert_range [expr {[clock milliseconds] - $start}] 1900 6000
        assert_equal x [r lrange mm:ca:list 0 -1]
        assert_equal 1 [s mm_clock_ahead_refused]
        $c close
    }
}

start_server $mm_ca_opts {
    r select 9

    test {MM clock ahead: a relayed batch frame with one command clock 1 hour ahead does not apply} {
        set origin [string repeat d 40]
        set now [clock microseconds]
        set c [mm_ca_link [string repeat a 40]]
        $c rreplay $origin 9 1 $now MULTI 2 9 $now 3 SET mm:ca:b1 1 9 [expr {$now + $::mm_ca_hour}] 3 SET mm:ca:b2 1
        mm_ca_wait_held 1
        assert_match "MMCLOCKAHEAD $origin *" [$c read]
        assert_equal 0 [r exists mm:ca:b1 mm:ca:b2]
        assert {[s mvcc_clock] < [clock microseconds] + 1000000}
        $c close
        mm_ca_wait_held 0
    }

    test {MM clock ahead: a clock heartbeat 1 hour ahead does not move the MVCC clock} {
        set origin [string repeat b 40]
        set c [mm_ca_link $origin]
        $c replconf mm-clock [expr {[clock microseconds] + $::mm_ca_hour}]:1:1:0
        mm_ca_wait_held 1
        assert_match "MMCLOCKAHEAD $origin *" [$c read]
        assert {[s mvcc_clock] < [clock microseconds] + 1000000}
        $c close
        mm_ca_wait_held 0
    }

    test {MM clock ahead: with 0 a frame 1 hour ahead applies} {
        r config set mm-max-clock-ahead 0
        set origin [string repeat c 40]
        set c [mm_ca_link $origin]
        $c rreplay $origin 9 1 [expr {[clock microseconds] + $::mm_ca_hour}] SET mm:ca:zero 1
        assert_equal 1 [mm_ca_reply $c]
        assert_equal 1 [r get mm:ca:zero]
        $c close
    }
}

if {[mm_skew_shim] eq ""} {
    puts "Skip the tests with a real clock skew: the clock skew shim is not available."
    return
}

set ::mm_ca_skew [file normalize [tmpfile mm_ca_skew]]

foreach diskless {disabled on-empty-db} {
start_server $mm_ca_opts {
start_server_with_clock_skew $::mm_ca_skew $mm_ca_opts {
    set A [srv -1 client]
    set B [srv 0 client]
    set B_addr [list [srv 0 host] [srv 0 port]]

    test "MM clock ahead: the RDB of a node 1 hour ahead is not merged, and the full sync does not run again and again (repl-diskless-load $diskless)" {
        mm_skew_set $::mm_ca_skew $::mm_ca_hour
        $A config set repl-diskless-load $diskless
        if {$diskless eq {disabled}} { $A set mm:ca:old a }
        $B set mm:ca:old b
        $B set mm:ca:new b
        $A replicaof add {*}$B_addr
        wait_for_condition 100 100 {
            [status $A mm_clock_ahead_refused] == 1
        } else {
            fail "A did not refuse the RDB of B"
        }
        after 3000
        assert_equal 1 [status $B sync_full]
        assert_equal 1 [status $A mm_clock_ahead_refused]
        assert_equal 0 [$A exists mm:ca:new]
        if {$diskless eq {disabled}} { assert_equal a [$A get mm:ca:old] }
        assert {[status $A mvcc_clock] < [clock microseconds] + 1000000}
        assert_morethan [mm_upstream_line_field $A {*}$B_addr clock_ahead_held_ms] 3000000
    }

    test "MM clock ahead: with 0 the refused RDB is merged (repl-diskless-load $diskless)" {
        $A config set mm-max-clock-ahead 0
        wait_for_condition 100 100 {
            [$A get mm:ca:new] eq {b} && [$A get mm:ca:old] eq {b}
        } else {
            fail "A did not merge the RDB of B"
        }
        mm_skew_set $::mm_ca_skew 0
    }
}}
}

# Nodes A and C have a correct clock. B has the shim. Each node is an upstream of each other node, and B is the primary
# of A, so a frame of B also comes to A in the stream of its primary.
start_server $mm_ca_opts {
start_server $mm_ca_opts {
start_server_with_clock_skew $::mm_ca_skew $mm_ca_opts {
    set A [srv -2 client]
    set C [srv -1 client]
    set B [srv 0 client]
    set A_addr [list [srv -2 host] [srv -2 port]]
    set C_addr [list [srv -1 host] [srv -1 port]]
    set B_addr [list [srv 0 host] [srv 0 port]]
    set nodes [list $A $B $C]

    test {MM clock ahead: setup of a full mesh, B is the primary of A} {
        $A replicaof add {*}$B_addr
        $A replicaof add {*}$C_addr
        $B replicaof add {*}$C_addr
        $B replicaof add {*}$A_addr
        $C replicaof add {*}$A_addr
        $C replicaof add {*}$B_addr
        foreach n $nodes {
            wait_for_condition 300 100 {
                [status $n mm_status] eq {ok}
            } else {
                fail "a node is not ok: [status $n mm_status]"
            }
        }
        assert_equal [lindex $B_addr 1] [status $A master_port]
        # The frames of C come to A as references to the stream of B before the clock of B jumps.
        set i 0
        wait_for_condition 100 50 {
            [$C set mm:ca:warm [incr i]] eq {OK} && [status $C mm_ref_via_sent] > 0
        } else {
            fail "C sends no reference frames through B"
        }
    }

    test {MM clock ahead: the clock of B jumps 1 hour ahead, A and C do not take it, and B shows why} {
        mm_skew_set $::mm_ca_skew $::mm_ca_hour
        for {set i 0} {$i < 100} {incr i} { $B set mm:ca:b:$i b }
        foreach n [list $A $C] {
            wait_for_condition 100 100 {
                [mm_upstream_line_field $n {*}$B_addr clock_ahead_held_ms] > 3000000
            } else {
                fail "a node does not hold the link of B"
            }
        }
        foreach addr [list $A_addr $C_addr] {
            wait_for_condition 100 100 {
                [mm_upstream_line_field $B {*}$addr clock_ahead_refused_ms] > 3000000
            } else {
                fail "B does not know that its link is on hold"
            }
        }
        assert_equal 2 [count_log_message 0 "Correct the clock of this node"]
        assert_equal syncing [status $B mm_status]
        after 3000
        foreach n [list $A $C] {
            assert_equal 0 [llength [$n keys mm:ca:b:*]]
            assert {[status $n mvcc_clock] < [clock microseconds] + 1000000}
            assert_equal 0 [status $n mm_link_reject_resends]
            assert_equal 0 [status $n mm_stream_reject_resends]
        }
    }

    test {MM clock ahead: the other nodes go on while the links of B are on hold} {
        $A set mm:ca:a a
        $C set mm:ca:c c
        foreach n $nodes {
            wait_for_condition 100 50 {
                [$n get mm:ca:a] eq {a} && [$n get mm:ca:c] eq {c}
            } else {
                fail "a node did not get the writes of A and C"
            }
        }
    }

    test {MM clock ahead: no write of B is lost when the peers accept its clock} {
        foreach n [list $A $C] { $n config set mm-max-clock-ahead 0 }
        wait_for_digest_match $nodes
        foreach n $nodes { assert_equal 100 [llength [$n keys mm:ca:b:*]] }
        foreach n $nodes {
            wait_for_condition 300 100 {
                [status $n mm_status] eq {ok} && [status $n mm_clock_ahead_held_links] == 0
            } else {
                fail "a node is not ok: [status $n mm_status]"
            }
        }
    }
}}}

# Cluster 0: R0 primary, R1 a writer replica with a clock 1 hour ahead. Cluster 1: R2. The frame that the writer replica
# forwards waits on its primary, so it goes to no peer cluster.
mm_skew_set $::mm_ca_skew 0
mm_start_cluster_chain_with_clock_skew $::mm_ca_skew {{1 1} {1 0}} {{0 1}} {tags {"repl external:skip cluster"} omit {mm-max-clock-ahead}} {
    test {MM clock ahead: cluster mode, the frame of a writer replica 1 hour ahead waits on its primary and is not lost} {
        R 1 CONFIG SET multi-master-cluster-replica-writes yes
        R 1 READWRITE
        wait_for_condition 200 100 {
            [catch {R 1 SET mm:ca:w0 1}] == 0
        } else {
            fail "R1 does not accept writes"
        }
        wait_for_condition 100 100 {
            [R 2 GET mm:ca:w0] eq {1}
        } else {
            fail "R2 did not get the write of the writer replica"
        }
        mm_skew_set "$::mm_ca_skew.[srv -1 pid]" $::mm_ca_hour
        R 1 SET mm:ca:w1 1
        wait_for_condition 100 100 {
            [s 0 mm_clock_ahead_held_links] == 1
        } else {
            fail "R0 does not hold the link of the writer replica"
        }
        R 0 SET mm:ca:w2 1
        wait_for_condition 100 100 {
            [R 2 GET mm:ca:w2] eq {1}
        } else {
            fail "R2 did not get the write of R0"
        }
        assert_equal {} [R 0 GET mm:ca:w1]
        assert_equal {} [R 2 GET mm:ca:w1]
        assert {[s 0 mvcc_clock] < [clock microseconds] + 1000000}
        R 0 CONFIG SET mm-max-clock-ahead 0
        R 2 CONFIG SET mm-max-clock-ahead 0
        wait_for_condition 100 100 {
            [R 0 GET mm:ca:w1] eq {1} && [R 2 GET mm:ca:w1] eq {1}
        } else {
            fail "the write of the writer replica is lost"
        }
    }
}
