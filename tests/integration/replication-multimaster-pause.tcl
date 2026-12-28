# Multi-master during a pause of the client writes (CLIENT PAUSE WRITE, a shutdown that waits for the replicas, a
# failover): the dataset of the paused node does not change, and its replication offset moves only by the PING of the
# replication cron, as in upstream (repl-ping-replica-period 1 on the paused nodes: a PING in each window of 1 s or
# more). The frames of the peers apply after the pause, and the REPLCONF ACKs of the replicas continue during the
# pause. The same for a busy script: the frames apply after the script.

proc mm_pause_setup {a b topo} {
    set a_addr [list [srv -1 host] [srv -1 port]]
    set b_addr [list [srv 0 host] [srv 0 port]]
    foreach n [list $a $b] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
    if {$topo eq "classic"} {
        $b replicaof {*}$a_addr
    } else {
        $b replicaof add {*}$a_addr
    }
    wait_for_condition 100 100 {
        [status $b master_link_status] eq {up}
    } else {
        fail "B did not connect to A"
    }
    if {$topo eq "mesh"} {
        $a replicaof add {*}$b_addr
        wait_for_condition 100 100 {
            [status $a master_link_status] eq {up}
        } else {
            fail "A did not connect to B"
        }
    }
    $b set pause:probe 1
    wait_for_condition 100 100 {
        [$a get pause:probe] eq {1}
    } else {
        fail "A did not get the writes of B"
    }
}

foreach topo {mesh line classic} {
    start_server {tags {"repl external:skip"} overrides {save {} appendonly yes appendfsync always repl-ping-replica-period 1}} {
    start_server {overrides {save {}}} {
        set a [srv -1 client]
        set b [srv 0 client]
        mm_pause_setup $a $b $topo

        test "MM pause ($topo): the frames of a peer apply after CLIENT PAUSE WRITE, not during it" {
            set start [clock milliseconds]
            set offset [status $a master_repl_offset]
            set keys [$a dbsize]
            $a client pause 3000 write
            for {set i 1} {$i <= 50} {incr i} {
                $b set "pause:$topo:$i" $i
            }
            after 1000
            assert_equal $keys [$a dbsize]
            mm_assert_offset_only_pings $a $offset $start
            assert_equal PONG [$a ping]
            $a client unpause
            wait_for_condition 100 100 {
                [$a dbsize] == [$b dbsize] && [status $a mm_digest] eq [status $b mm_digest]
            } else {
                fail "A did not apply the frames of B after the pause"
            }
            assert_equal 50 [$a get "pause:$topo:50"]
        }

        test "MM pause ($topo): the ACKs of a replica that sends frames continue during the pause" {
            $a client pause 4000 write
            for {set i 1} {$i <= 20} {incr i} {
                $b set "ack:$topo:$i" $i
            }
            wait_for_condition 50 100 {
                [string match "*offset=[status $a master_repl_offset],*" [status $a slave0]]
            } else {
                fail "the replica B did not ACK the offset of A during the pause: [status $a slave0] (offset [status $a master_repl_offset])"
            }
            assert_equal 0 [$a exists "ack:$topo:20"]
            $a client unpause
            wait_for_condition 100 100 {
                [$a get "ack:$topo:20"] eq {20}
            } else {
                fail "A did not apply the frames of B after the pause"
            }
        }

        test "MM busy ($topo): the frames of a peer apply after a busy script, not in the middle of it" {
            $a config set busy-reply-threshold 100
            set rd [valkey_deferring_client -1]
            $rd eval {
                local function now() local t = server.call('time') return t[1] * 1000000 + t[2] end
                local start = now()
                while now() - start < 2500000 do end
                return server.call('get', KEYS[1])
            } 1 "busy:$topo"
            $rd flush
            wait_for_condition 50 20 {
                [catch {$a ping} e] && [string match "BUSY*" $e]
            } else {
                fail "the script of A is not busy"
            }
            $b set "busy:$topo" fromB
            after 1000
            assert_equal {} [$rd read]
            $rd close
            wait_for_condition 100 100 {
                [$a get "busy:$topo"] eq {fromB}
            } else {
                fail "A did not apply the frame of B after the script"
            }
            $a config set busy-reply-threshold 5000
        }
    }
    }
}

proc mm_pause_raw_frame {s origin id key value} {
    set argv [list RREPLAY $origin 9 $id [expr {100 + $id}] SET $key $value]
    set cmd "*[llength $argv]\r\n"
    foreach a $argv {
        append cmd "\$[string length $a]\r\n$a\r\n"
    }
    puts -nonewline $s $cmd
    flush $s
}

start_server {tags {"repl external:skip"} overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes repl-ping-replica-period 1}} {
    test "MM pause: a frame on a replica link waits for the end of CLIENT PAUSE WRITE" {
        set s [attach_to_replication_stream]
        set origin [string repeat a 40]
        mm_pause_raw_frame $s $origin 1 raw:before 1
        wait_for_condition 50 100 {
            [r get raw:before] eq {1}
        } else {
            fail "the frame on the replica link did not apply"
        }
        set start [clock milliseconds]
        set offset [status r master_repl_offset]
        r client pause 3000 write
        mm_pause_raw_frame $s $origin 2 raw:during 2
        after 500
        assert_equal 0 [r exists raw:during]
        mm_assert_offset_only_pings [srv 0 client] $offset $start
        r client unpause
        wait_for_condition 50 100 {
            [r get raw:during] eq {2}
        } else {
            fail "the frame on the replica link did not apply after the pause"
        }
        close $s
    }
}

start_server {tags {"repl external:skip"} overrides {save {} repl-ping-replica-period 1}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set a [srv -2 client]
    set b [srv -1 client]
    set c [srv 0 client]
    set addrs [list [list [srv -2 host] [srv -2 port]] [list [srv -1 host] [srv -1 port]] [list [srv 0 host] [srv 0 port]]]
    set nodes [list $a $b $c]
    foreach n $nodes {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
    foreach n $nodes self $addrs {
        foreach addr $addrs {
            if {$addr ne $self} { $n replicaof add {*}$addr }
        }
    }
    foreach n $nodes {
        wait_for_condition 100 100 {
            [status $n master_link_status] eq {up}
        } else {
            fail "the mesh did not connect"
        }
    }

    test "MM pause: the replication offset of a paused node moves only by the PING of the replication cron while its peers write" {
        $b set cover:probe 1
        wait_for_condition 100 100 {
            [$a get cover:probe] eq {1} && [$c get cover:probe] eq {1}
        } else {
            fail "the mesh did not converge"
        }
        set start [clock milliseconds]
        $a client pause 5000 write
        set offset [status $a master_repl_offset]
        for {set i 1} {$i <= 30} {incr i} {
            $b set "cover:b:$i" $i
            $c set "cover:c:$i" $i
            after 100
        }
        mm_assert_offset_only_pings $a $offset $start
        assert_equal 0 [$a exists cover:b:30]
        $a client unpause
        wait_for_condition 100 100 {
            [$a dbsize] == [$b dbsize] && [$a dbsize] == [$c dbsize] &&
            [status $a mm_digest] eq [status $b mm_digest] && [status $a mm_digest] eq [status $c mm_digest]
        } else {
            fail "the mesh did not converge after the pause"
        }
    }
}
}
}

# MVCC state that the GC can remove: key clock tombstones, logs of partial writes (OPSGC) and list tombstones (LISTGC).
# The GC is stopped (DEBUG MM-GC-PAUSE 1) and the state is older than mvcc-tombstone-max-age when the proc returns.
proc mm_pause_gc_state {n tag} {
    $n debug mm-gc-pause 1
    for {set i 1} {$i <= 20} {incr i} {
        $n set "gc:$tag:t$i" v
        $n del "gc:$tag:t$i"
        $n append "gc:$tag:s$i" x
        $n setrange "gc:$tag:s$i" 0 y
        $n rpush "gc:$tag:l$i" a b
        $n lpop "gc:$tag:l$i"
    }
    $n config set mvcc-tombstone-max-age 1
    after 1500
    assert_morethan [status $n mm_ops_entries] 0
    assert_morethan [status $n mm_list_tombstones] 0
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes hz 100}} {
start_server {overrides {save {}}} {
    set a [srv -1 client]
    set a_pid [srv -1 pid]
    set r [srv 0 client]
    set r_pid [srv 0 pid]
    $r replicaof [srv -1 host] [srv -1 port]
    wait_for_sync $r

    test "MM pause: the GC does not run during a SHUTDOWN that waits for a replica, and the node exits clean" {
        mm_pause_gc_state $a shut
        wait_for_ofs_sync $a $r
        set entries [status $r mm_ops_entries]
        assert_morethan $entries 0
        $a config set shutdown-timeout 300
        pause_process $r_pid
        $a set gc:shut:last 1
        set rd [valkey_deferring_client -1]
        pause_process $a_pid
        $rd debug mm-gc-pause 0
        $rd shutdown
        $rd flush
        resume_process $a_pid
        wait_for_log_messages -1 {"*Waiting for replicas before shutting down*"} 0 100 50
        after 1000
        resume_process $r_pid
        wait_for_log_messages -1 {"*ready to exit, bye bye*"} 0 100 100
        assert_equal 0 [count_log_message -1 "ASSERTION FAILED"]
        assert_equal 1 [$r get gc:shut:last]
        assert_equal $entries [status $r mm_ops_entries]
        $rd close
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes hz 100 repl-ping-replica-period 1}} {
start_server {overrides {save {}}} {
    set a [srv -1 client]
    set r [srv 0 client]
    $r replicaof [srv -1 host] [srv -1 port]
    wait_for_sync $r

    test "MM pause: the GC waits for the end of CLIENT PAUSE WRITE, then runs and reaches the replica" {
        mm_pause_gc_state $a cp
        wait_for_ofs_sync $a $r
        set entries [status $a mm_ops_entries]
        set tombstones [status $a mm_list_tombstones]
        set clocks [status $a mvcc_key_clock_entries]
        assert_morethan [status $r mm_ops_entries] 0
        $a client pause 5000 write
        $a debug mm-gc-pause 0
        set start [clock milliseconds]
        set offset [status $a master_repl_offset]
        after 1500
        mm_assert_offset_only_pings $a $offset $start
        assert_equal $entries [status $a mm_ops_entries]
        assert_equal $tombstones [status $a mm_list_tombstones]
        assert_equal $clocks [status $a mvcc_key_clock_entries]
        assert_equal 1 [status $a mvcc_gc_busy]
        $a client unpause
        wait_for_condition 100 100 {
            [status $a mm_ops_entries] == 0 && [status $a mm_list_tombstones] == 0 &&
            [status $a mvcc_key_clock_entries] < $clocks
        } else {
            fail "the GC did not run after the pause: ops [status $a mm_ops_entries], list tombstones [status $a mm_list_tombstones], clocks [status $a mvcc_key_clock_entries] of $clocks"
        }
        assert_morethan [status $a master_repl_offset] $offset
        wait_for_condition 100 100 {
            [status $r mm_ops_entries] == 0
        } else {
            fail "the replica did not get the OPSGC of the GC: [status $r mm_ops_entries] entries"
        }
    }
}
}
