# Multi-master with AOF (T-104): an AOF load gives the MVCC state of the node before the restart (key clocks,
# tie-breaks, element clocks, flush clocks, origin ID), and the node keeps its upstream list.

# The MVCC state of a node. The digest is mm_digest without the content terms: a node with multi-master off has no content terms.
proc mm_aof_state {r} {
    set all 0x[status $r mm_digest]
    set content 0x[status $r mm_content_digest]
    set clocks [format %016llx [expr {$all ^ $content}]]
    return [list $clocks [status $r mvcc_key_clock_entries] [status $r mvcc_key_tie_break_entries] \
                [status $r mvcc_key_elems_entries] [$r dbsize] [$r debug digest]]
}

proc mm_aof_writes {r tag} {
    $r set "$tag:k" v
    $r pexpire "$tag:k" 100000000
    $r hset "$tag:h" f1 a f2 b f3 c
    $r hdel "$tag:h" f1
    $r sadd "$tag:s" a b c
    $r srem "$tag:s" a
    $r zadd "$tag:z" 1 a 2 b
    $r set "$tag:d" x
    $r del "$tag:d"
    $r rpush "$tag:l" a b
}

# The GC of tombstones and element clocks runs in the cron. Return the state when it stops changing.
proc mm_aof_stable_state {r} {
    set prev {}
    for {set i 0} {$i < 50} {incr i} {
        set cur [mm_aof_state $r]
        if {$cur eq $prev} {
            return $cur
        }
        set prev $cur
        after 300
    }
    fail "the MVCC state does not stop changing"
}

proc mm_aof_crash_restart {} {
    r config rewrite
    exec kill -9 [srv 0 pid]
    restart_server 0 true false
}

start_server {tags {"repl external:skip"} overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes}} {
    test {MM AOF: the MVCC state is the same after a crash (AOF records only, GC and a flush)} {
        r flushall
        mm_aof_writes r a
        # A node without peers does not know the nodes that join later, so it removes tombstones only by age
        # (mvcc-tombstone-max-age), not by cover. The tombstone of a:d goes, and the GC goes into the AOF too.
        assert_equal 0 [status r mm_cover_safe_clock]
        r config set mvcc-tombstone-max-age 1
        wait_for_condition 100 100 {
            [status r mvcc_key_clock_entries] == [r dbsize]
        } else {
            fail "the GC did not remove the tombstone: [status r mvcc_key_clock_entries] clocks, [r dbsize] keys"
        }
        set state [mm_aof_stable_state r]
        assert_morethan [lindex $state 1] 0
        # With multi-master off after the restart, no GC runs: the state is only the state of the AOF records.
        r config set multi-master no
        mm_aof_crash_restart
        assert_equal $state [mm_aof_state r]
        r config set mvcc-tombstone-max-age 86400
        r config set multi-master yes
    }

    test {MM AOF: the MVCC state and the origin ID are the same after a crash (RDB preamble base and AOF records)} {
        r config set aof-use-rdb-preamble yes
        mm_aof_writes r b
        r bgrewriteaof
        waitForBgrewriteaof r
        mm_aof_writes r c
        r hdel b:h f2
        set origin [status r mm_origin_id]
        set state [mm_aof_stable_state r]
        assert_morethan [lindex $state 1] 0
        mm_aof_crash_restart
        assert_equal $state [mm_aof_state r]
        assert_equal $origin [status r mm_origin_id]
    }

    test {MM AOF: the MVCC state is the same after a crash (base without RDB preamble and AOF records)} {
        r config set aof-use-rdb-preamble no
        mm_aof_writes r d
        r flushdb
        mm_aof_writes r e
        r bgrewriteaof
        waitForBgrewriteaof r
        mm_aof_writes r f
        set state [mm_aof_stable_state r]
        assert_morethan [lindex $state 1] 0
        mm_aof_crash_restart
        assert_equal $state [mm_aof_state r]
        r config set aof-use-rdb-preamble yes
    }

    test {MM AOF: MVCCSTATE is refused on a client connection} {
        assert_error "*only for the AOF load*" {r mvccstate CLOCK 1}
    }
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} appendonly yes appendfsync always}} {
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeB [srv 0 client]
    set nodeB_host [srv 0 host]
    set nodeB_port [srv 0 port]

    foreach n [list $nodeA $nodeB] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM AOF: after a crash, a node keeps its writes, the deletes of a peer flush and its upstreams} {
        $nodeA replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "A did not connect to B"
        }
        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up}
        } else {
            fail "B did not connect to A"
        }
        $nodeB set aof:old v
        wait_for_condition 100 50 {
            [$nodeA get aof:old] eq {v}
        } else {
            fail "A did not get the write of B"
        }
        $nodeA flushall
        wait_for_condition 100 50 {
            [$nodeB exists aof:old] == 0
        } else {
            fail "the flush of A did not get to B"
        }
        for {set i 1} {$i <= 10} {incr i} {
            $nodeB set "aof:new:$i" "v$i"
        }
        wait_for_condition 100 50 {
            [$nodeA get aof:new:10] eq {v10}
        } else {
            fail "A did not get the writes of B"
        }
        set digest [status $nodeB mm_digest]

        $nodeB config rewrite
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set nodeB [srv 0 client]
        assert_equal 0 [$nodeB exists aof:old]
        assert_equal v10 [$nodeB get aof:new:10]
        verify_log_message 0 "*queued frames can be lost. Repair: a merge from each upstream*" 0

        wait_for_condition 200 100 {
            [status $nodeB master_link_status] eq {up} && [status $nodeB mm_restart_repair] == 0
        } else {
            fail "the restart repair did not complete: [$nodeB info multimaster]"
        }
        assert_equal 0 [$nodeB exists aof:old]
        for {set i 1} {$i <= 10} {incr i} {
            assert_equal "v$i" [$nodeB get "aof:new:$i"]
        }
        assert_equal $digest [status $nodeB mm_digest]
        wait_for_digest_match [list $nodeA $nodeB]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} appendonly yes appendfsync always}} {
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeB [srv 0 client]

    foreach n [list $nodeA $nodeB] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM AOF: a full sync with merge keeps the AOF on: writes during the next AOF rewrite stay after a crash} {
        $nodeA set aof:a v
        for {set i 0} {$i < 100} {incr i} {
            $nodeB set "aof:b:$i" v
        }
        $nodeB config set rdb-key-save-delay 100000
        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [$nodeB get aof:a] eq {v}
        } else {
            fail "B did not sync from A"
        }
        wait_for_condition 100 100 {
            [s 0 aof_rewrite_in_progress] == 1
        } else {
            fail "B did not start an AOF rewrite after the merge"
        }
        for {set i 1} {$i <= 5} {incr i} {
            $nodeB set "aof:during:$i" "v$i"
        }
        set child [get_child_pid 0]
        $nodeB config set rdb-key-save-delay 0
        $nodeB config rewrite
        $nodeA config set requirepass mmtestpass
        exec kill -9 [srv 0 pid]
        catch {exec kill -9 $child}
        restart_server 0 true false
        set nodeB [srv 0 client]
        for {set i 1} {$i <= 5} {incr i} {
            assert_equal "v$i" [$nodeB get "aof:during:$i"]
        }
        assert_equal 100 [llength [$nodeB keys aof:b:*]]
        $nodeA config set requirepass ""
    }
}
}

# DEBUG LOADAOF while the links are up: the frames of the primary link and of the peer link wait for the end of the
# load, so no frame makes a key that the RDB preamble of the AOF adds later.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    $A select 9
    $B select 9

    test {MM AOF: the frames of the links wait for the end of DEBUG LOADAOF} {
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        set n 2000
        $A eval {for i=0,tonumber(ARGV[1])-1 do server.call('set','la:'..i,'v0') end} 0 $n
        wait_for_condition 100 100 {[$B dbsize] == $n} else {fail "the keys did not replicate"}
        $B bgrewriteaof
        waitForBgrewriteaof $B
        $B config set key-load-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        set rd [valkey_deferring_client]
        $rd debug loadaof
        set j 0
        lassign [mm_load_commands_probe $B {
            for {set w 0} {$w < 20} {incr w} { $A set la:[expr {$j % $n}] v1; incr j }
        }] first last
        assert_equal OK [$rd read]
        $rd close
        $B config set key-load-delay 0
        $B config set loading-process-events-interval-bytes 2097152
        assert {$first >= 0}
        assert_equal $first $last
        assert_morethan $j 100
        wait_for_digest_match [list $A $B]
        assert_equal 0 [count_log_message 0 "Duplicated key"]
    }
}
}
