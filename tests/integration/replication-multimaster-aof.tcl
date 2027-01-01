# Multi-master with AOF (T-104): an AOF load gives the MVCC state of the node before the restart (key clocks,
# tie-breaks, element clocks, flush clocks, origin ID), and the node keeps its upstream list.

# The MVCC state of a node. The digest is mm_digest without the content terms: a node with multi-master off has no content terms.
# A node without active-replica and without an HLC has no multimaster section: its digest is 0.
proc mm_aof_state {r} {
    set all 0x[string cat 0 [status $r mm_digest]]
    set content 0x[string cat 0 [status $r mm_content_digest]]
    set clocks [format %016llx [expr {$all ^ $content}]]
    return [list $clocks [status $r mvcc_key_clock_entries] [status $r mvcc_key_tie_break_entries] \
                [status $r mvcc_key_elems_entries] [$r dbsize] [dataset_digest $r]]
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

# The multi-master state of each element in names of each key in keys (MULTIMASTER KEYINFO), and the TTL of each field of a hash.
proc mm_aof_elements_state {r keys} {
    set all {}
    foreach {key names} $keys {
        foreach name $names {
            lappend all [list $key $name [$r multimaster keyinfo $key $name]]
        }
        if {[$r type $key] eq {hash}} {lappend all [$r hpexpiretime $key FIELDS [llength $names] {*}$names]}
    }
    return $all
}

# The first element whose state (mm_aof_elements_state) is different in a and b, or an empty list.
proc mm_aof_elements_diff {a b} {
    foreach x $a y $b {
        if {$x ne $y} {return [list $x $y]}
    }
    return {}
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
        # With the old tombstone age after the restart, no GC runs: the state is only the state of the AOF records.
        # (A node with multi-master off drops the state of the AOF: replication-multimaster-off-load.tcl.)
        r config set mvcc-tombstone-max-age 86400
        mm_aof_crash_restart
        assert_equal $state [mm_aof_state r]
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

    test {MM AOF: the frame clock after a crash covers the own writes after the base (with and without RDB preamble)} {
        foreach preamble {yes no} {
            r config set aof-use-rdb-preamble $preamble
            r set mm:fc:base 1
            r bgrewriteaof
            waitForBgrewriteaof r
            set base [status r mm_frame_clock]
            r set mm:fc:tail1 1
            r set mm:fc:tail2 2
            set frame [status r mm_frame_clock]
            assert_morethan $frame $base
            mm_aof_crash_restart
            assert_equal 2 [r get mm:fc:tail2]
            assert_morethan_equal [status r mm_frame_clock] $frame
        }
        r config set aof-use-rdb-preamble yes
    }

    # Before, the record of a key had the clocks of all its elements: 136 KB for one HSET of a hash with 50000 fields.
    test {MM AOF: one write of a key with many elements writes only the state of the changed elements, and a crash keeps the state} {
        # The base of the test before has no RDB preamble: it does not keep the origin ID.
        r flushall
        r bgrewriteaof
        waitForBgrewriteaof r
        set n 3000
        set names {}
        set ids {}
        for {set i 1} {$i <= $n} {incr i} {
            lappend names m$i
            lappend ids $i-1
            lappend hset m$i v
            lappend zadd $i m$i
        }
        foreach key {big:h big:h2 big:h3} {r hset $key {*}$hset}
        r sadd big:s {*}$names
        r zadd big:z {*}$zadd
        r multi
        foreach id $ids {r xadd big:x $id f v}
        r exec
        set keys [list big:h $names big:h2 $names big:h3 $names big:s $names big:z $names big:x $ids]

        set far [expr {[clock milliseconds] + 100000000}]
        set size [status r aof_current_size]
        for {set i 1} {$i <= 10} {incr i} {
            r hset big:h m$i w new$i x
            r hdel big:h m[expr {$i + 100}]
            r hpexpireat big:h $far FIELDS 2 m[expr {$i + 200}] m[expr {$i + 300}]
            r hset big:h m[expr {$i + 300}] w
            r hpersist big:h FIELDS 1 m[expr {$i + 200}]
            r srem big:s m$i
            r sadd big:s new$i
            r zadd big:z 5 m$i
            r zrem big:z m[expr {$i + 100}]
            r xdel big:x $i-1
        }
        r pexpireat big:h $far
        set size [expr {[status r aof_current_size] - $size}]
        assert_lessthan $size 100000

        # The state of these keys starts again: a delete, a write of the full key, and a change of most of the elements.
        r del big:h2
        r hset big:h2 m1 a
        r hset big:h2 {*}$hset
        r hset big:h2 m2 b
        r copy big:h big:h3 replace
        r hset big:h3 m3 c
        r hdel big:h2 {*}[lrange $names 100 2500]
        r hset big:h2 m4 d

        set state [mm_aof_stable_state r]
        set elements [mm_aof_elements_state r $keys]
        for {set i 0} {$i < 2} {incr i} {
            mm_aof_crash_restart
            assert_equal $state [mm_aof_state r]
            assert_equal {} [mm_aof_elements_diff $elements [mm_aof_elements_state r $keys]]
        }

        # The same after a rewrite, and after the GC removed the element clocks.
        r hset big:h m5 e
        r bgrewriteaof
        waitForBgrewriteaof r
        r hset big:h m6 e
        r hdel big:h m7
        r config set mvcc-tombstone-max-age 1
        after 1100
        r zadd big:z 7 m8
        wait_for_condition 100 100 {
            [dict get [r multimaster keyinfo big:z] elements] < 10 && [dict get [r multimaster keyinfo big:h] elements] < 10
        } else {
            fail "the GC did not remove the element clocks"
        }
        r config set mvcc-tombstone-max-age 86400
        r hset big:h m8 f
        r zadd big:z 9 m9
        set state [mm_aof_stable_state r]
        set elements [mm_aof_elements_state r $keys]
        mm_aof_crash_restart
        assert_equal $state [mm_aof_state r]
        assert_equal {} [mm_aof_elements_diff $elements [mm_aof_elements_state r $keys]]
        verify_no_log_message 0 "*changes of the elements of a key without its elements*" 0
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

# A plain replica of a multi-master node applies the frames with the multi-master rules (element clocks, tombstones).
# Its AOF keeps this MVCC state (records, and the base of a rewrite with and without the RDB preamble) and the mode of
# its primary, so an AOF load gives the state of the replica before the restart: for a partial sync after the restart,
# and for a replica that becomes a multi-master node.
proc mmr_aof_idle {r} {
    expr {[status $r master_link_status] eq {up} && [status $r aof_rewrite_in_progress] == 0 &&
          [status $r aof_rewrite_scheduled] == 0 && [status $r aof_pending_rewrite] == 0}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync always aof-use-rdb-preamble yes}} {
    set N [srv -1 client]
    set R [srv 0 client]
    $N select 9
    $R select 9
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {[mmr_aof_idle $R]} else {fail "the replica did not connect"}

    # The replica gets the frames of tag on N.
    proc mmr_aof_feed {N R tag} {
        mm_aof_writes $N $tag
        $N hset $tag:h f4 d
        $N hdel $tag:h f4
        $N set mmr:aof:sentinel [incr ::mmr_aof_sentinel]
        wait_for_condition 100 100 {
            [$R get mmr:aof:sentinel] eq [$N get mmr:aof:sentinel]
        } else {
            fail "the frames did not reach the replica"
        }
    }

    # Crash and restart the replica. Its primary waits before the full sync, so the replica has only the state of its AOF.
    proc mmr_aof_crash_restart {N} {
        $N config set repl-diskless-sync-delay 3600
        [srv 0 client] config rewrite
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set R [srv 0 client]
        $R select 9
        return $R
    }

    proc mmr_aof_sync {N R} {
        $N config set repl-diskless-sync-delay 0
        wait_for_condition 100 100 {[mmr_aof_idle $R]} else {fail "the replica did not sync again"}
    }

    test {MM AOF: a plain replica keeps the MVCC state in its AOF (RDB preamble base and records)} {
        mmr_aof_feed $N $R a
        $R bgrewriteaof
        waitForBgrewriteaof $R
        mmr_aof_feed $N $R b
        set state [mm_aof_state $R]
        assert_equal [lrange [mm_aof_state $N] 0 3] [lrange $state 0 3]
        assert_morethan [lindex $state 3] 0
        set R [mmr_aof_crash_restart $N]
        assert_equal $state [mm_aof_state $R]
        assert_equal 1 [status $R mm_rules]
        # A rewrite before the replica has its primary again (no primary client and no cached primary).
        $R bgrewriteaof
        waitForBgrewriteaof $R
        set R [mmr_aof_crash_restart $N]
        assert_equal $state [mm_aof_state $R]
        mmr_aof_sync $N $R
        assert_equal [lrange [mm_aof_state $N] 0 5] [lrange [mm_aof_state $R] 0 5]
    }

    test {MM AOF: a plain replica keeps the MVCC state in its AOF (base without the RDB preamble and records)} {
        $R config set aof-use-rdb-preamble no
        mmr_aof_feed $N $R c
        $R bgrewriteaof
        waitForBgrewriteaof $R
        mmr_aof_feed $N $R d
        set state [mm_aof_state $R]
        set R [mmr_aof_crash_restart $N]
        assert_equal $state [mm_aof_state $R]
        assert_equal 1 [status $R mm_rules]
        mmr_aof_sync $N $R
        $R config set aof-use-rdb-preamble yes
    }

    test {MM AOF: a plain replica keeps the mode of its primary in its AOF} {
        $N config set multi-master no
        wait_for_condition 100 50 {[status $R mm_rules] == 0} else {fail "the replica did not get the mode of the primary"}
        set R [mmr_aof_crash_restart $N]
        assert_equal 0 [status $R mm_rules]
        $N config set multi-master yes
        mmr_aof_sync $N $R
        assert_equal 1 [status $R mm_rules]
    }

    # A plain replica has no list IDs (a node with multi-master makes them from the list writes of its AOF), so the
    # lists go before this test.
    test {MM AOF: a plain replica that becomes a multi-master node keeps the MVCC state after a crash} {
        $N del a:l b:l c:l d:l
        $N hset e:h f1 a f2 b
        $N hdel e:h f1
        $N sadd e:s a b
        $N srem e:s a
        $N set e:d x
        $N del e:d
        $N set mmr:aof:sentinel [incr ::mmr_aof_sentinel]
        wait_for_condition 100 100 {[$R get mmr:aof:sentinel] eq [$N get mmr:aof:sentinel]} else {fail "the frames did not reach the replica"}
        $R replicaof no one
        $R config set active-replica yes
        $R config set multi-master yes
        set state [mm_aof_stable_state $R]
        assert_morethan [lindex $state 3] 0
        $R config rewrite
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set R [srv 0 client]
        $R select 9
        assert_equal $state [mm_aof_state $R]
        $N config set repl-diskless-sync-delay 0
    }
}
}

# A plain replica of a multi-master node that restarts from its RDB continues with a partial sync: the RDB has its MVCC
# state and the mode of its primary (AUX mm-rules), so the next frames apply as on the primary.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {}}} {
    set N [srv -1 client]
    set R [srv 0 client]
    $N select 9
    $R select 9
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the replica did not connect"}

    test {MM RDB: a plain replica restarts from its RDB with the MVCC state and continues with a partial sync} {
        set p [valkey_client -1]
        $p select 9
        assert_equal OK [$p replconf capa rreplay-peer]
        set origin [format %040d 241]
        set ts [clock microseconds]
        $p rreplay $origin 9 1 [expr {$ts + 1000}] HSET rdb:h f a g a
        $p rreplay $origin 9 2 [expr {$ts + 3000}] HDEL rdb:h f
        $N incr rdb:sentinel
        wait_for_condition 100 100 {[$R get rdb:sentinel] eq [$N get rdb:sentinel]} else {fail "the frames did not reach the replica"}
        set state [mm_aof_state $R]
        set partial [status $N sync_partial_ok]
        $R save
        $R config rewrite
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set R [srv 0 client]
        $R select 9
        assert_equal $state [mm_aof_state $R]
        assert_equal 1 [status $R mm_rules]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the replica did not connect again"}
        assert_equal [expr {$partial + 1}] [status $N sync_partial_ok]
        $p rreplay $origin 9 3 [expr {$ts + 2000}] HSET rdb:h f b
        $p close
        $N incr rdb:sentinel
        wait_for_condition 100 100 {[$R get rdb:sentinel] eq [$N get rdb:sentinel]} else {fail "the frame did not reach the replica"}
        assert_equal {g} [$N hkeys rdb:h]
        assert_equal {g} [$R hkeys rdb:h]
        assert_equal [lindex [mm_aof_state $N] 0] [lindex [mm_aof_state $R] 0]
    }
}
}

# A plain replica has no restart repair, and after a restart from its RDB or its AOF it continues with a partial sync.
# So its save keeps all key clocks, also with a low mvcc-rdb-clock-max-entries: a stale frame that its primary relays
# after the restart must not apply on the replica (here the key with the oldest clock, which a cap drops first).
proc mmr_cap_case {N kind save} {
    set p [valkey_client -1]
    $p select 9
    assert_equal OK [$p replconf capa rreplay-peer]
    set origin [format %040d [expr {245000 + [string length $kind]}]]
    set ts [clock microseconds]
    set rid 0
    mm_peer_rreplay $p $origin 9 [incr rid] [expr {$ts + 5000}] SET $kind:old new
    for {set i 0} {$i < 20} {incr i} {
        mm_peer_rreplay $p $origin 9 [incr rid] [expr {$ts + 10000 + $i}] SET $kind:k$i v
    }
    $N incr $kind:sentinel
    set R [srv 0 client]
    wait_for_condition 100 100 {[$R get $kind:sentinel] eq [$N get $kind:sentinel]} else {fail "the frames did not reach the replica"}
    eval $save
    set dropped [status $R mvcc_rdb_clock_entries_dropped_last_save]
    set partial [status $N sync_partial_ok]
    set full [status $N sync_full]
    $R config rewrite
    exec kill -9 [srv 0 pid]
    restart_server 0 true false
    set R [srv 0 client]
    $R select 9
    wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the replica did not connect again"}
    assert_equal [list [expr {$partial + 1}] $full] [list [status $N sync_partial_ok] [status $N sync_full]]
    set stale [status $N rreplay_stale_relayed]
    mm_peer_rreplay $p $origin 9 [incr rid] [expr {$ts + 1000}] SET $kind:old stale
    $p close
    $N incr $kind:sentinel
    wait_for_condition 100 100 {[$R get $kind:sentinel] eq [$N get $kind:sentinel]} else {fail "the frame did not reach the replica"}
    assert_equal [expr {$stale + 1}] [status $N rreplay_stale_relayed]
    assert_equal {new new} [list [$N get $kind:old] [$R get $kind:old]]
    assert_equal 0 $dropped
    assert_equal [lrange [mm_aof_state $N] 0 2] [lrange [mm_aof_state $R] 0 2]
    wait_for_condition 100 100 {[status $R mm_digest] ne {}} else {fail "the replica has no mm_digest"}
    assert_equal [status $N mm_digest] [status $R mm_digest]
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} mvcc-rdb-clock-max-entries 10}} {
    set N [srv -1 client]
    set R [srv 0 client]
    $N select 9
    $R select 9
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the replica did not connect"}

    test {MM RDB: a plain replica keeps all key clocks in its RDB and a relayed stale frame stays stale after a partial sync} {
        mmr_cap_case $N rdb {$R save}
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync always aof-use-rdb-preamble yes aof-replication-offset yes mvcc-rdb-clock-max-entries 10}} {
    set N [srv -1 client]
    set R [srv 0 client]
    $N select 9
    $R select 9
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {[mmr_aof_idle $R]} else {fail "the replica did not connect"}

    test {MM AOF: a plain replica keeps all key clocks in its AOF base and a relayed stale frame stays stale after a partial sync} {
        mmr_cap_case $N aof {$R bgrewriteaof; waitForBgrewriteaof $R}
    }
}
}

# A plain replica of a multi-master node keeps the field TTL registers in its AOF (the base of a rewrite and the
# records). The replica becomes a multi-master node after a restart from its AOF, and a late write that is older than
# a register gives the field the TTL of the clock order.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync always aof-use-rdb-preamble yes}} {
    set N [srv -1 client]
    set R [srv 0 client]
    $N select 9
    $R select 9
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {[mmr_aof_idle $R]} else {fail "the replica did not connect"}

    test {MM AOF: a plain replica keeps the field TTL registers in its AOF} {
        set p [valkey_client -1]
        $p select 9
        assert_equal OK [$p replconf capa rreplay-peer]
        set origin [format %040d 237]
        set t [expr {[clock microseconds] - 5000000}]
        set far [expr {[clock milliseconds] + 1000000}]
        set far2 [expr {$far + 1000}]
        set rid 0
        foreach k {fr:base fr:rec} {
            $p rreplay $origin 9 [incr rid] $t HSETEX $k PXAT $far FIELDS 2 f 1 g 1
            $p rreplay $origin 9 [incr rid] [expr {$t + 1000}] HPERSIST $k FIELDS 1 f
            $N incr fr:sentinel
            wait_for_condition 100 100 {[$R get fr:sentinel] eq [$N get fr:sentinel]} else {fail "the frames did not reach the replica"}
            if {$k eq {fr:base}} {
                $R bgrewriteaof
                waitForBgrewriteaof $R
            }
        }
        $p close
        set R [mmr_aof_crash_restart $N]
        $R replicaof no one
        $R config set active-replica yes
        $R config set multi-master yes
        $N config set repl-diskless-sync-delay 0
        set q [valkey_client 0]
        $q select 9
        assert_equal OK [$q replconf capa rreplay-peer]
        foreach k {fr:base fr:rec} {
            $q rreplay $origin 9 [incr rid] [expr {$t + 100}] HSETEX $k PXAT $far2 FIELDS 1 f 9
            assert_equal [list 9 -1 $far] [list [$R hget $k f] [lindex [$R hpexpiretime $k FIELDS 1 f] 0] [lindex [$R hpexpiretime $k FIELDS 1 g] 0]]
        }
        $q close
    }
}
}

# A late string frame on a peer link can wait for the slices of later event loop turns (mm_ops_pending_keys). Its ACK
# must not go to the peer before the frame applies: the peer then removes the frame from its replay queue, and a crash
# before the frame is in the AOF loses it. Here B is the only upstream of A (A sends its frames to B on its forward link,
# B has no upstream, so no restart repair merges into B): the replay queue of A is the only copy. B turns the direct
# rewind off, so the rewind of each key takes longer than one slice and the keys stay pending for some turns.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} appendonly yes appendfsync always}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n debug mm-gc-pause 1
    }
    $A config set multi-master-no-forward yes
    $B debug mm-ops-rewind-direct 0

    test {MM AOF: a crash before the late string frames of a peer apply does not lose them} {
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "A did not connect to B"}
        set nk 8
        set n 25000
        for {set k 0} {$k < $nk} {incr k} {$A set lk:$k [string repeat a 32]}
        wait_for_condition 100 50 {[$B exists lk:[expr {$nk - 1}]] == 1} else {fail "B did not get the keys of A"}
        wait_for_condition 100 50 {[status $A mm_pending_frames] == 0} else {fail "A did not get the ACKs of B"}

        # A writes the frames in one input batch and then sleeps, so it sends them later. In that time B appends newer
        # entries to the same keys: the frames of A are late on B and need a rewind of each key.
        set sleep 6
        set ca [valkey_deferring_client -1]
        set buf {}
        for {set k 0} {$k < $nk} {incr k} {append buf [formatCommand setrange lk:$k 40 late$k]}
        append buf [formatCommand debug sleep $sleep]
        $ca write $buf
        $ca flush
        set start [clock milliseconds]
        after 200
        set cb [valkey_deferring_client 0]
        set buf {}
        for {set i 0} {$i < $n} {incr i} {
            for {set k 0} {$k < $nk} {incr k} {append buf [formatCommand append lk:$k x]}
        }
        $cb write $buf
        $cb flush
        wait_for_condition 200 50 {[$B strlen lk:[expr {$nk - 1}]] == 32 + $n} else {fail "B did not apply its writes"}
        $cb close
        assert_lessthan [expr {[clock milliseconds] - $start}] [expr {$sleep * 1000 - 500}]

        # Kill B while keys of the frames are pending, after A got the ACKs if they go before the frames apply.
        set dir [file join [lindex [$B config get dir] 1] [lindex [$B config get appenddirname] 1]]
        $B config rewrite
        wait_for_condition 20000 1 {[status $B mm_ops_pending_keys] > 0} else {fail "the late frames did not wait on B: rw [status $B mm_ops_rewinds] b [status $B mm_ops_batched] e [status $B mm_ops_entries] A [status $A mm_pending_frames] it [status $B mm_link_iteration_max_us]"}
        while {[status $A mm_pending_frames] > 0 && [status $B mm_ops_pending_keys] > 4} {}
        exec kill -9 [srv 0 pid]
        for {set k 0} {$k <= $nk} {incr k} {$ca read}
        $ca close
        set aof {}
        foreach f [glob -directory $dir *] {
            set fd [open $f rb]
            append aof [read $fd]
            close $fd
        }
        set missing 0
        for {set k 0} {$k < $nk} {incr k} {
            if {[string first late$k $aof] < 0} {incr missing}
        }
        assert_morethan $missing 0

        restart_server 0 true false
        set B [srv 0 client]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "A did not connect to B again"}
        set want [string cat [string repeat a 32] [string repeat \x00 8] late0 [string repeat x $n]]
        assert_equal $want [$A get lk:0]
        for {set k 0} {$k < $nk} {incr k} {
            wait_for_condition 100 100 {[$B get lk:$k] eq [$A get lk:$k]} else {fail "B lost the late frame of lk:$k"}
        }
        wait_for_condition 100 50 {[status $A mm_pending_frames] == 0} else {fail "A did not get the ACKs of B"}
        wait_for_digest_match [list $A $B]
    }
}
}

# With appendfsync everysec a node sends its ACKs before the fsync, and a write of the AOF can wait while a background
# fsync runs (up to 2 seconds), so a kill -9 can lose frames that the peer already removed from its replay queue. The
# test makes this AOF state without timing: it cuts the AOF of B at its size before the last frames, after the ACKs.
# B continues the AOF with the replication offsets, so the restart restores its replication ID and offset and tries a
# partial sync. The ID is the own ID of B, which A does not have, so A refuses it: B does a full sync with merge, and
# the restart repair gets back the frames of A and the own writes of B that the AOF lost. B sends the data cover of its
# AOF with the PSYNC: a filtered RDB of A has the lost writes (A sends all keys if the cover is below its GC limit).
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} appendonly yes appendfsync everysec aof-replication-offset yes aof-use-rdb-preamble yes}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM AOF: a node that restarts from an AOF without the frames that it ACKed gets them back (everysec)} {
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        foreach n [list $A $B] {
            wait_for_condition 100 100 {[status $n master_link_status] eq {up}} else {fail "the mesh did not connect"}
        }
        for {set i 0} {$i < 50} {incr i} {$A set pre:$i v$i}
        wait_for_condition 100 50 {[$B exists pre:49] == 1} else {fail "B did not get the keys of A"}
        $B bgrewriteaof
        waitForBgrewriteaof $B
        wait_for_condition 100 50 {[status $A mm_pending_frames] == 0 && [status $B aof_buffer_length] == 0} else {
            fail "B did not ACK and write the frames"
        }
        set dir [file join [lindex [$B config get dir] 1] [lindex [$B config get appenddirname] 1]]
        set incr [lindex [lsort [glob -directory $dir *.incr.aof]] end]
        set cut [file size $incr]

        for {set i 0} {$i < 50} {incr i} {
            $A set pa:$i a$i
            $B set pb:$i b$i
        }
        wait_for_condition 100 50 {[$B exists pa:49] == 1 && [$A exists pb:49] == 1} else {fail "the nodes did not get the writes"}
        wait_for_condition 100 50 {[status $A mm_pending_frames] == 0 && [status $B mm_pending_frames] == 0} else {
            fail "the nodes did not get the ACKs"
        }
        assert_morethan [file size $incr] $cut

        $B config rewrite
        exec kill -9 [srv 0 pid]
        assert_equal $incr [lindex [lsort [glob -directory $dir *.incr.aof]] end]
        set fd [open $incr r+]
        chan truncate $fd $cut
        close $fd
        set aof {}
        foreach f [glob -directory $dir *] {
            set fd [open $f rb]
            append aof [read $fd]
            close $fd
        }
        assert_equal -1 [string first pa: $aof]
        assert_equal -1 [string first pb: $aof]

        set partial_ok [status $A sync_partial_ok]
        set full [status $A sync_full]
        set covers [expr {[status $A mm_merge_filter_rdbs] + [status $A mm_merge_filter_refused]}]
        set from [count_log_lines 0]
        set froma [count_log_lines -1]
        restart_server 0 true false
        set B [srv 0 client]
        wait_for_log_messages 0 {"*Restored replication ID*from the append only file*"} $from 1 10
        wait_for_log_messages 0 {"*Multi-master restart repair completed*"} $from 200 100
        wait_for_log_messages 0 {"*Trying a partial resynchronization*"} $from 1 10
        wait_for_log_messages 0 {"*Full resync from primary*"} $from 1 10
        wait_for_log_messages -1 {"*Partial resynchronization not accepted: Replication ID mismatch*"} $froma 1 10
        assert_equal $partial_ok [status $A sync_partial_ok]
        assert_morethan [status $A sync_full] $full
        assert_morethan [expr {[status $A mm_merge_filter_rdbs] + [status $A mm_merge_filter_refused]}] $covers
        if {[status $B mm_merge_filtered] > 0} {
            assert_morethan_equal [status $B mm_merge_filtered_keys] 100
        }
        for {set i 0} {$i < 50} {incr i} {
            assert_equal a$i [$B get pa:$i]
            assert_equal b$i [$B get pb:$i]
            assert_equal b$i [$A get pb:$i]
        }
        wait_for_digest_match [list $A $B]
    }
}
}

# A node sends the ACK of a frame of a peer only when the frame is durable by its own AOF policy: with appendfsync
# everysec after the background fsync of the frame. Here B is the only upstream of A (A sends its frames to B on its
# forward link, B has no upstream, so no restart repair merges into B): the replay queue of A is the only other copy.
# The test stops the fsync of B without timing (no-appendfsync-on-rewrite yes while a BGSAVE child runs): B applies and
# writes the frames of A, but does not fsync them. The AOF of B is cut to its size before them (the disk state of a
# crash of the host) and B restarts: A must still have the frames and send them again. The frames that applied go to A
# as +MMAPPLIED, so the flow control of A sees no apply lag while the ACKs wait.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} appendonly yes appendfsync everysec aof-use-rdb-preamble yes}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
    $B config rewrite

    test {MM AOF: a node with appendfsync everysec sends the ACK of a frame of a peer only after its fsync} {
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "A did not connect to B"}
        for {set i 0} {$i < 50} {incr i} {$A set pre:$i v$i}
        wait_for_condition 100 50 {[$B exists pre:49] == 1} else {fail "B did not get the keys of A"}
        wait_for_condition 100 50 {[status $A mm_pending_frames] == 0 && [status $B aof_buffer_length] == 0} else {
            fail "B did not ACK and write the frames"
        }

        $B config set no-appendfsync-on-rewrite yes
        $B config set rdb-key-save-delay 1000000
        $B bgsave
        wait_for_condition 100 10 {[status $B rdb_bgsave_in_progress] == 1} else {fail "the BGSAVE of B did not start"}
        set child [get_child_pid 0]
        set dir [file join [lindex [$B config get dir] 1] [lindex [$B config get appenddirname] 1]]
        set incr [lindex [lsort [glob -directory $dir *.incr.aof]] end]
        set cut [file size $incr]

        set lags [status $A mm_flow_time_lags]
        for {set i 0} {$i < 50} {incr i} {$A set pa:$i a$i}
        wait_for_condition 100 50 {[$B exists pa:49] == 1 && [status $B aof_buffer_length] == 0} else {fail "B did not apply the frames"}
        after 1500
        assert_morethan_equal [status $A mm_pending_frames] 50
        assert_equal $lags [status $A mm_flow_time_lags]
        assert_morethan [file size $incr] $cut

        exec kill -9 [srv 0 pid]
        catch {exec kill -9 $child}
        set fd [open $incr r+]
        chan truncate $fd $cut
        close $fd
        set aof {}
        foreach f [glob -directory $dir *] {
            set fd [open $f rb]
            append aof [read $fd]
            close $fd
        }
        assert_equal -1 [string first pa: $aof]

        restart_server 0 true false
        set B [srv 0 client]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "A did not connect to B again"}
        for {set i 0} {$i < 50} {incr i} {
            wait_for_condition 100 50 {[$B get pa:$i] eq "a$i"} else {fail "B lost the frame of pa:$i"}
        }
        wait_for_condition 100 50 {[status $A mm_pending_frames] == 0} else {fail "A did not get the ACKs of B"}
        wait_for_digest_match [list $A $B]
    }
}
}

# The same with a closed mesh: A and B replicate from each other, so the forward link of A to B carries only reference
# frames (MMREF) and the payload comes on the stream of A. B sends the ACK of a reference frame only after the fsync of
# the frame from the stream, so A keeps the frames in its replay queue while the fsync of B waits, and a crash of B
# with its AOF cut before them loses no frame.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} appendonly yes appendfsync everysec aof-use-rdb-preamble yes}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
    $B config rewrite

    test {MM AOF: in a closed mesh the ACK of a reference frame waits for the fsync of the frame from the stream} {
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} &&
            [getInfoProperty [$A info multimaster] mm_mesh_closed] == 1 && [getInfoProperty [$B info multimaster] mm_mesh_closed] == 1
        } else {
            fail "the mesh of A and B did not connect"
        }
        for {set i 0} {$i < 50} {incr i} {$A set pre:$i v$i}
        wait_for_condition 100 50 {[$B exists pre:49] == 1} else {fail "B did not get the keys of A"}
        wait_for_condition 100 50 {[status $A mm_pending_frames] == 0 && [status $B aof_buffer_length] == 0} else {
            fail "B did not ACK and write the frames"
        }

        $B config set no-appendfsync-on-rewrite yes
        $B config set rdb-key-save-delay 1000000
        $B bgsave
        wait_for_condition 100 10 {[status $B rdb_bgsave_in_progress] == 1} else {fail "the BGSAVE of B did not start"}
        set child [get_child_pid 0]
        set dir [file join [lindex [$B config get dir] 1] [lindex [$B config get appenddirname] 1]]
        set incr [lindex [lsort [glob -directory $dir *.incr.aof]] end]
        set cut [file size $incr]

        set refs [getInfoProperty [$B info multimaster] mm_rx_ref_frames]
        set peer [getInfoProperty [$B info multimaster] mm_rx_peer_frames]
        set lags [status $A mm_flow_time_lags]
        for {set i 0} {$i < 50} {incr i} {$A set pa:$i a$i}
        wait_for_condition 100 50 {[$B exists pa:49] == 1 && [status $B aof_buffer_length] == 0} else {fail "B did not apply the frames"}
        after 1500
        assert_morethan_equal [expr {[getInfoProperty [$B info multimaster] mm_rx_ref_frames] - $refs}] 50
        assert_equal $peer [getInfoProperty [$B info multimaster] mm_rx_peer_frames]
        assert_morethan_equal [status $A mm_pending_frames] 50
        assert_equal $lags [status $A mm_flow_time_lags]
        assert_morethan [file size $incr] $cut

        exec kill -9 [srv 0 pid]
        catch {exec kill -9 $child}
        set fd [open $incr r+]
        chan truncate $fd $cut
        close $fd
        set aof {}
        foreach f [glob -directory $dir *] {
            set fd [open $f rb]
            append aof [read $fd]
            close $fd
        }
        assert_equal -1 [string first pa: $aof]

        restart_server 0 true false
        set B [srv 0 client]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "A did not connect to B again"}
        for {set i 0} {$i < 50} {incr i} {
            wait_for_condition 100 50 {[$B get pa:$i] eq "a$i"} else {fail "B lost the frame of pa:$i"}
        }
        wait_for_condition 100 50 {[status $A mm_pending_frames] == 0} else {fail "A did not get the ACKs of B"}
        wait_for_digest_match [list $A $B]
    }
}
}

# The FACK offset of a multi-master replica (WAITAOF on its primary) is an offset of the stream of the primary: the
# frames up to it applied and are fsynced in the AOF of the replica. The replica writes the frames with its own
# replication offset, so its fsynced offset is not that offset, and a frame that waits in the pending entries of a key
# is not applied. A writes late string frames in one input batch and then sleeps; in that time B appends many newer
# entries to the same keys (its own offset grows far past the offset of A) and then sleeps past the time when A wakes.
# WAITAOF on A must not count B before B woke and applied and fsynced the late frames.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} appendonly yes appendfsync always}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n config set multi-master-flow-control no
        $n config set rreplay-pending-max-entries 0
        $n debug mm-gc-pause 1
    }

    test {MM AOF: WAITAOF on a primary counts a multi-master replica only for the frames that it applied and fsynced} {
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $B master_link_status] eq {up}} else {fail "B did not connect to A"}
        set nk 8
        set n 25000
        for {set k 0} {$k < $nk} {incr k} {$A set lk:$k [string repeat a 32]}
        wait_for_condition 100 50 {[$B exists lk:[expr {$nk - 1}]] == 1} else {fail "B did not get the keys of A"}

        set sleep 8
        set ca [valkey_deferring_client -1]
        set buf {}
        for {set k 0} {$k < $nk} {incr k} {append buf [formatCommand setrange lk:$k 40 late$k]}
        append buf [formatCommand debug sleep $sleep]
        append buf [formatCommand waitaof 0 1 30000]
        $ca write $buf
        $ca flush
        set start [clock milliseconds]
        after 200
        set cb [valkey_deferring_client 0]
        set buf {}
        for {set i 0} {$i < $n} {incr i} {
            for {set k 0} {$k < $nk} {incr k} {append buf [formatCommand append lk:$k x]}
        }
        $cb write $buf
        $cb flush
        wait_for_condition 200 50 {[$B strlen lk:[expr {$nk - 1}]] == 32 + $n} else {fail "B did not apply its writes"}
        $cb close
        after 1100
        set bsleep [expr {($start + $sleep * 1000 + 1500 - [clock milliseconds]) / 1000.0}]
        assert_morethan $bsleep 1.5
        set cs [valkey_deferring_client 0]
        $cs debug sleep $bsleep
        $cs flush
        set bwake [expr {[clock milliseconds] + int($bsleep * 1000)}]

        for {set k 0} {$k < $nk} {incr k} {$ca read}
        assert_equal OK [$ca read]
        set res [$ca read]
        set done [clock milliseconds]
        $ca close
        $cs read
        $cs close
        assert_equal {0 1} $res
        assert_morethan_equal $done [expr {$bwake - 100}]
        wait_for_condition 100 100 {[status $B mm_ops_pending_keys] == 0} else {fail "pending keys remain on B"}
        for {set k 0} {$k < $nk} {incr k} {
            set want [string cat [string repeat a 32] [string repeat \x00 8] late$k [string repeat x $n]]
            wait_for_condition 100 100 {[$A get lk:$k] eq $want} else {fail "A did not apply the writes of B on lk:$k"}
            wait_for_condition 100 100 {[$B get lk:$k] eq $want} else {fail "B differs on lk:$k"}
        }
    }
}
}

# With appendfsync everysec a late frame moves the replication offset of the node when it comes (the node feeds it to
# its stream), but its AOF data comes later, when its key applies in a later turn (a key on hold). The ACK of the frame
# and the FACK offset must cover that data only after its fsync. A and B replicate from each other (a closed mesh: the
# payload of A comes on the stream of A, the forward link of A brings a reference); A does not send the frames of B back
# to B, so B is quiet when the frame of A comes. A writes a late string frame and sleeps; B appends newer entries to the
# key and fsyncs them. Then the fsync of B stops without timing (no-appendfsync-on-rewrite yes while a BGSAVE child
# runs) and A wakes: B applies the late frame, but must not ACK it, and WAITAOF on A must not count B. When the child
# ends, the fsync goes on and both come.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} appendonly yes appendfsync everysec aof-use-rdb-preamble yes}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n config set multi-master-flow-control no
        $n config set rreplay-pending-max-entries 0
        $n debug mm-gc-pause 1
    }
    $A config set multi-master-no-forward yes
    $B debug mm-ops-rewind-direct 0

    test {MM AOF: with appendfsync everysec the ACK and the FACK of a late frame wait for the fsync of its apply} {
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "A did not connect to B"}
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $B master_link_status] eq {up}} else {fail "B did not connect to A"}
        set n 40000
        $A set lk [string repeat a 32]
        wait_for_condition 100 50 {[$B exists lk] == 1} else {fail "B did not get the key of A"}
        wait_for_condition 100 50 {[status $A mm_pending_frames] == 0} else {fail "A did not get the ACK of B"}

        set sleep 5
        set ca [valkey_deferring_client -1]
        $ca write [string cat [formatCommand setrange lk 40 late] [formatCommand debug sleep $sleep] [formatCommand waitaof 0 1 3000]]
        $ca flush
        set start [clock milliseconds]
        after 200
        set cb [valkey_deferring_client 0]
        set buf {}
        for {set i 0} {$i < $n} {incr i} {append buf [formatCommand append lk x]}
        $cb write $buf
        $cb flush
        wait_for_condition 200 50 {[$B strlen lk] == 32 + $n} else {fail "B did not apply its writes"}
        $cb close
        $B set fsync:mark 1
        assert_equal {1 0} [$B waitaof 1 0 5000]

        $B config set no-appendfsync-on-rewrite yes
        $B config set rdb-key-save-delay 30000000
        $B bgsave
        wait_for_condition 100 10 {[status $B rdb_bgsave_in_progress] == 1} else {fail "the BGSAVE of B did not start"}
        set child [get_child_pid 0]
        assert_lessthan [expr {[clock milliseconds] - $start}] [expr {$sleep * 1000 - 500}]
        set holds [status $B mm_ops_holds]

        assert_equal 44 [$ca read]
        assert_equal OK [$ca read]
        wait_for_condition 100 10 {[status $B mm_ops_pending_keys] == 0 && [status $B mm_ops_holds] > $holds} else {
            fail "the late frame did not wait on B"
        }
        after 500
        set held [status $A mm_pending_frames]
        set res [$ca read]
        assert_equal 1 [status $B rdb_bgsave_in_progress]
        assert_equal {1 {0 0}} [list [expr {$held >= 1}] $res]

        exec kill -9 $child
        wait_for_condition 100 50 {[status $B rdb_bgsave_in_progress] == 0} else {fail "the BGSAVE of B did not end"}
        $B config set rdb-key-save-delay 0
        $ca waitaof 0 1 10000
        assert_equal {0 1} [$ca read]
        $ca close
        wait_for_condition 100 50 {[status $A mm_pending_frames] == 0} else {fail "A did not get the ACK of B"}
        set want [string cat [string repeat a 32] [string repeat \x00 8] late [string repeat x $n]]
        assert_equal $want [$B get lk]
    }
}
}

# A full sync with merge that fails after some keys changed the data keeps the partly merged keys. The merge does not
# write them to the AOF, so the node schedules an AOF rewrite also without reply blocking. When the rewrite ends, a
# clean SHUTDOWN writes the mark of a clean shutdown again, and the restart from the AOF has the data and runs no
# restart repair.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load swapdb}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM AOF: a failed full sync with merge that changed the data rewrites the AOF without reply blocking, and a clean restart runs no restart repair} {
        assert_equal off [status $B mm_aof_reply_blocking]
        set n 3000
        $A eval {for i=0,tonumber(ARGV[1])-1 do server.call('set','mf:a:'..i,'v') end} 0 $n
        for {set i 0} {$i < 50} {incr i} { $B set mf:b:$i v }
        set rewrites [status $B aof_rewrites]
        $A config set rdb-key-save-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        $B replicaof add $A_host $A_port
        wait_for_condition 500 10 {
            [status $B loading] == 1 && [$B dbsize] > 300
        } else {
            fail "B did not merge keys of A"
        }
        $A config set requirepass mmtestpass
        $A client kill type replica
        $A config set rdb-key-save-delay 0
        wait_for_log_messages 0 {"*keeping the partly merged data (multi-master)*"} 0 500 10
        $B config set loading-process-events-interval-bytes 2097152
        set size [$B dbsize]
        assert_morethan $size 300
        assert_lessthan $size [expr {$n + 50}]
        wait_for_condition 100 100 {
            [status $B aof_rewrites] > $rewrites && [status $B aof_rewrite_in_progress] == 0 &&
            [status $B aof_rewrite_scheduled] == 0
        } else {
            fail "B did not rewrite the AOF after the failed merge"
        }
        set digest [$B debug digest]
        $B config rewrite
        set repairs [count_log_message 0 "queued frames can be lost"]
        set marks [count_log_message 0 "the replay queues and the progress state of the node are restored"]
        restart_server 0 true false
        set B [srv 0 client]
        assert_equal 0 [status $B mm_restart_repair]
        assert_equal $repairs [count_log_message 0 "queued frames can be lost"]
        assert_equal [expr {$marks + 1}] [count_log_message 0 "the replay queues and the progress state of the node are restored"]
        assert_equal $size [$B dbsize]
        assert_equal $digest [$B debug digest]
        $A config set requirepass ""
    }
}
}

# A merge does not write its keys to the AOF: the next AOF rewrite does. Merge the new keys of A into B and wait until the
# rewrite of B must put them on disk. key: the new key.
proc mm_aof_stop_merge {A B key} {
    catch {$B replicaof remove [srv -1 host] [srv -1 port]}
    $A set $key v
    $B replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 200 50 {[$B exists $key] == 1 && [status $B mm_merge_in_progress] == 0} else {fail "B did not merge $key"}
}

# Stop B with SIGTERM or with SHUTDOWN and its arguments, and start it again while A does not run, so the data of B comes
# only from its AOF. Return the time of the stop in ms.
proc mm_aof_stop_start {args} {
    set pid [srv 0 pid]
    exec kill -STOP [srv -1 pid]
    set start [clock milliseconds]
    if {$args eq {SIGTERM}} {
        exec kill -TERM $pid
    } else {
        catch {[srv 0 client] shutdown {*}$args}
    }
    wait_for_condition 400 50 {![process_is_alive $pid]} else {fail "B did not stop"}
    set ms [expr {[clock milliseconds] - $start}]
    restart_server 0 true false
    return $ms
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set mark "*the replay queues and the progress state of the node are restored*"

    test {MM AOF: a shutdown during the AOF rewrite after a merge waits for it, so the merged keys are on disk} {
        set B [srv 0 client]
        for {set i 0} {$i < 4} {incr i} {$A set st:$i v}
        $B config set rdb-key-save-delay 400000
        mm_aof_stop_merge $A $B st:new
        wait_for_condition 50 20 {[status $B aof_rewrite_in_progress] == 1} else {fail "no AOF rewrite after the merge"}
        set marks [count_log_message 0 [string trim $mark *]]
        set ms [mm_aof_stop_start SIGTERM]
        set B [srv 0 client]
        assert_equal 5 [$B dbsize]
        assert_equal [expr {$marks + 1}] [count_log_message 0 [string trim $mark *]]
        assert_equal 1 [count_log_message 0 "The shutdown waits for the end of the AOF rewrite"]
        assert_lessthan $ms 9000
        assert_equal 0 [count_log_message 0 "this node stops before an AOF rewrite"]
        exec kill -CONT [srv -1 pid]
    }

    test {MM AOF: a shutdown does not wait for the AOF rewrite after a merge longer than shutdown-timeout, and not with NOW} {
        foreach {opts timeout low high} {{} 1 900 6000 NOW 10 0 6000} {
            set B [srv 0 client]
            wait_for_condition 200 50 {[status $B aof_rewrite_in_progress] == 0 && [status $B aof_rewrite_scheduled] == 0} else {fail "the AOF rewrite does not end"}
            $B config set rdb-key-save-delay 5000000 shutdown-timeout $timeout
            mm_aof_stop_merge $A $B st:limit$opts
            wait_for_condition 50 20 {[status $B aof_rewrite_in_progress] == 1} else {fail "no AOF rewrite after the merge"}
            set marks [count_log_message 0 [string trim $mark *]]
            set warned [count_log_message 0 "this node stops before an AOF rewrite put the changes of the last merge on disk"]
            set ms [mm_aof_stop_start {*}$opts]
            assert_range $ms $low $high
            assert_equal [expr {$warned + 1}] [count_log_message 0 "this node stops before an AOF rewrite put the changes of the last merge on disk"]
            assert_equal $marks [count_log_message 0 [string trim $mark *]]
            assert_equal 0 [[srv 0 client] exists st:limit$opts]
            exec kill -CONT [srv -1 pid]
            wait_for_condition 400 50 {[[srv 0 client] exists st:limit$opts] == 1} else {fail "B did not get the key from its peer after the start"}
        }
    }

    test {MM AOF: a shutdown tries an AOF rewrite that fails one time and does not wait for it} {
        set B [srv 0 client]
        wait_for_condition 200 50 {[status $B aof_rewrite_in_progress] == 0 && [status $B aof_rewrite_scheduled] == 0} else {fail "the AOF rewrite does not end"}
        set dir [lindex [$B config get dir] 1]/[lindex [$B config get appenddirname] 1]
        file attributes $dir -permissions 0555
        mm_aof_stop_merge $A $B st:fail
        set pid [srv 0 pid]
        wait_for_log_messages 0 {"*has repeatedly failed and triggered the limit*"} 0 100 50
        set tries [count_log_message 0 "The rewrite starts again"]
        set start [clock milliseconds]
        catch {$B shutdown}
        wait_for_condition 400 50 {![process_is_alive $pid]} else {fail "B did not stop"}
        assert_lessthan [expr {[clock milliseconds] - $start}] 6000
        assert_equal [expr {$tries + 1}] [count_log_message 0 "The rewrite starts again"]
        file attributes $dir -permissions 0755
        restart_server 0 true false
        wait_for_condition 400 50 {[[srv 0 client] exists st:fail] == 1} else {fail "B did not get the key from its peer after the start"}
    }
}
}

# Wait until each node of nodes has its primary link and all its forward links up, and a write on each node is on all
# nodes.
proc mm_aof_mesh_ready {nodes key} {
    wait_for_condition 300 100 {
        [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[status $n master_link_status] eq {up} && [status $n active_upstream_runtime_links] == [llength $nodes] - 1}}] 1]] == 0
    } else {
        fail "the mesh did not connect"
    }
    foreach n $nodes { $n incr $key }
    wait_for_condition 200 50 {
        [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[$n get $key] == [llength $nodes] && [status $n mm_pending_frames] == 0}}] 1]] == 0
    } else {
        fail "the writes of the nodes did not apply on all nodes"
    }
}

# Wait until the restart repair of node n is complete and the mesh is ready.
proc mm_aof_repair_done {n nodes key} {
    wait_for_condition 300 100 {
        [status $n mm_restart_repair] == 0 && [status $n mm_repair_queue] == 0 && [status $n master_link_status] eq {up}
    } else {
        fail "the restart repair did not complete: [$n info multimaster]"
    }
    mm_aof_mesh_ready $nodes $key
}

# A mesh of 3 nodes. C has an AOF and crashes. Its restart repair merges from A and B (step 1), then A and B merge from
# C (step 2). The data cover of C after the AOF load is the cover of its last data cover record (MVCCSTATE DCOVER), so
# the RDBs of step 1 have only the keys that C does not have. In step 2 the RDB of C goes to A and B in one BGSAVE
# (repl-diskless-sync-delay): it leaves out the keys that both of them have (the lowest cover of each origin).
# In the second test the status of C is not ok in each sample while its restart repair runs, also between the merges
# of step 1 (the primary link is up, and the next merge waits in the repair queue).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set h [srv 0 host]
    set ap [srv -2 port]
    set bp [srv -1 port]
    set cp [srv 0 port]

    test {MM AOF: the restart repair after a crash merges filtered RDBs, also one RDB of the node for two upstreams} {
        $A replicaof add $h $bp
        $B replicaof add $h $ap
        $C replicaof add $h $ap
        $C replicaof add $h $bp
        $A replicaof add $h $cp
        $B replicaof add $h $cp
        mm_aof_mesh_ready [list $A $B $C] rr:ready1
        $C bgrewriteaof
        waitForBgrewriteaof $C
        foreach n [list $A $B $C] tag {a b c} {
            $n eval {for i=0,99 do server.call('set','rr:'..ARGV[1]..':'..i,'v'..i) end} 0 $tag
        }
        mm_aof_mesh_ready [list $A $B $C] rr:ready2
        set records [status $C mm_data_cover_aof_records]
        mm_aof_mesh_ready [list $A $B $C] rr:ready3
        wait_for_condition 100 100 {[status $C mm_data_cover_aof_records] > $records} else {
            fail "C wrote no data cover record to its AOF"
        }
        set af [status $A mm_merge_filtered]
        set bf [status $B mm_merge_filtered]
        $C config set repl-diskless-sync-delay 2
        $C config rewrite
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set C [srv 0 client]
        verify_log_message 0 "*queued frames can be lost. Repair: a merge from each upstream*" 0
        assert_morethan [status $C mm_data_cover_aof_loaded] 0
        mm_aof_repair_done $C [list $A $B $C] rr:ready4
        assert_equal 2 [status $C mm_merge_filtered]
        assert_lessthan [status $C mm_merge_filtered_keys] 20
        assert_morethan_equal [status $C mm_merge_filtered_skipped] 600
        assert_equal {1 1} [list [status $C mm_merge_filter_rdbs] [status $C mm_merge_filter_shared]]
        assert_equal 0 [status $C mm_merge_filter_refused]
        assert_equal [list [expr {$af + 1}] [expr {$bf + 1}]] [list [status $A mm_merge_filtered] [status $B mm_merge_filtered]]
        foreach n [list $A $B $C] {
            assert_equal {v99 v99 v99} [list [$n get rr:a:99] [$n get rr:b:99] [$n get rr:c:99]]
        }
        wait_for_digest_match [list $A $B $C]
    }

    test {MM AOF: the status of a node is not ok while its restart repair runs} {
        $A eval {for i=0,99 do server.call('set','rs:a:'..i,'v'..i) end} 0
        mm_aof_mesh_ready [list $A $B $C] rs:ready1
        $C config set repl-diskless-sync-delay 0
        $C config rewrite
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set C [srv 0 client]
        set samples 0
        set repair_ok {}
        set statuses {}
        while 1 {
            set info [$C info multimaster]
            set repair [getInfoProperty $info mm_restart_repair]
            set st [getInfoProperty $info mm_status]
            if {$repair == 0 && [getInfoProperty $info mm_repair_queue] == 0 && $st eq {ok}} break
            incr samples
            if {$repair != 0 && [lsearch -exact $statuses $st] < 0} { lappend statuses $st }
            if {$repair != 0 && $st eq {ok}} { lappend repair_ok $repair }
            if {$samples > 3000} { fail "the restart repair did not complete: [$C info multimaster]" }
            after 10
        }
        assert_equal {} $repair_ok
        assert_morethan [llength [lsearch -all -exact $statuses syncing]] 0
        mm_aof_repair_done $C [list $A $B $C] rs:ready2
        foreach n [list $A $B $C] {
            assert_equal v99 [$n get rs:a:99]
        }
        wait_for_digest_match [list $A $B $C]
    }
}
}
}

# Two nodes, B with an AOF. In an idle mesh the heartbeats raise the data covers each second, but B writes no new data
# cover record (MVCCSTATE DCOVER) while no write goes into its AOF: the last record stays a lower bound of its data.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    set h [srv 0 host]

    test {MM AOF: an idle node does not write a data cover record each second, a write still gives one} {
        $A replicaof add $h [srv 0 port]
        $B replicaof add $h [srv -1 port]
        mm_aof_mesh_ready [list $A $B] ri:ready1
        after 1500
        set records [status $B mm_data_cover_aof_records]
        set size [status $B aof_current_size]
        set own [status $B mm_data_cover_own]
        after 3500
        assert_morethan [status $B mm_data_cover_own] $own
        assert_equal [list $records $size] [list [status $B mm_data_cover_aof_records] [status $B aof_current_size]]
        $A set ri:write 1
        wait_for_condition 100 50 {[$B get ri:write] eq {1}} else {
            fail "the write of A did not get to B"
        }
        wait_for_condition 100 100 {[status $B mm_data_cover_aof_records] > $records} else {
            fail "B wrote no data cover record after a write"
        }
    }
}
}

# P holds a late INCR of A in the pending entries of its key (DEBUG MM-OPS-HOLD), as a key with a long log does in a
# catch-up. Its data covers count this frame, and other writes of A go into the AOF of P. The queue cap of A drops the
# frame, which has no ACK. After a crash of P only the merge from A brings the INCR, and the merge leaves out the keys
# that the data covers of the AOF count: they must not count the frame. Before, P wrote a data cover record each second
# while the frame waited, and P did not get the INCR back. After the hold, P writes a record again.
if {[mm_net_supported]} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no multi-master-flow-control no}} {
start_server {overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no multi-master-flow-control no}} {
    set A [srv -1 client]
    set P [srv 0 client]
    set net [mm_net_setup {-1 0}]
    $A replicaof add {*}[mm_net_addr $net 1]
    $P replicaof add {*}[mm_net_addr $net 0]
    set aid [status $A mm_origin_id]

    test {MM AOF: after a crash the merge brings a late write that waited for its key when the last data cover record was written} {
        mm_aof_mesh_ready [list $A $P] pc:ready1
        $A set pc:cnt 0
        $A set pc:free 0
        mm_aof_mesh_ready [list $A $P] pc:ready2
        foreach key {pc:free pc:cnt} {
            mm_net_cut $net {0} {1} drop
            $A incr $key
            after 20
            $P incr $key
            if {$key eq {pc:cnt}} {$A config set rreplay-pending-max-entries 10}
            $P debug mm-ops-hold 1
            mm_net_heal $net
            wait_for_condition 100 50 {[status $P mm_ops_pending_keys] == 1} else {fail "the late INCR does not wait"}
            set records [status $P mm_data_cover_aof_records]
            for {set i 0} {$i < 40} {incr i} {$A set pc:$key:$i v}
            after 3300
            assert_equal 1 [status $P mm_ops_pending_keys]
            if {$key eq {pc:cnt}} break
            $P debug mm-ops-hold 0
            wait_for_condition 100 50 {[status $P mm_data_cover_aof_records] > $records && [$P get $key] == 2 && [$A get $key] == 2} else {
                fail "no data cover record after the hold"
            }
        }
        assert_equal 10 [mm_upstream_line_field $A {*}[mm_net_addr $net 1] replay_pending_frames]
        $P config rewrite
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set P [srv 0 client]
        assert_morethan [status $P mm_data_cover_aof_loaded] 0
        wait_for_condition 300 100 {[status $P mm_restart_repair] == 0 && [status $P mm_repair_queue] == 0 && [status $P master_link_status] eq {up}} else {
            fail "the restart repair did not complete"
        }
        $A set pc:end 1
        wait_for_condition 100 100 {[$P get pc:end] eq {1}} else {fail "no replication after the restart"}
        assert_equal {2 2 40} [list [$A get pc:cnt] [$P get pc:cnt] [llength [$P keys pc:pc:cnt:*]]]
        wait_for_digest_match [list $A $P]
    }

    test {MM AOF: after a crash a key stays deleted, if the DEL of a peer waited for its key while the GC of the peer ran} {
        $A config set rreplay-pending-max-entries 10000
        $A set gd:k 5
        mm_aof_mesh_ready [list $A $P] gd:ready
        after 2500
        mm_net_cut $net {0} {1} drop
        $A del gd:k
        set del_clock [clock microseconds]
        after 20
        $P incr gd:k
        $A config set rreplay-pending-max-entries 10
        $P debug mm-ops-hold 1
        mm_net_heal $net
        wait_for_condition 100 50 {[status $P mm_ops_pending_keys] == 1} else {fail "the late DEL does not wait"}
        for {set i 0} {$i < 40} {incr i} {$A set gd:$i v}
        after 3300
        assert_equal 1 [status $P mm_ops_pending_keys]
        set safe [list [status $A mvcc_gc_progress_clock] [status $A mm_cover_safe_clock] [status $P mm_cover_min]]
        $P config rewrite
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set P [srv 0 client]
        wait_for_condition 300 100 {[status $P mm_restart_repair] == 0 && [status $P mm_repair_queue] == 0 && [status $P master_link_status] eq {up}} else {
            fail "the restart repair did not complete"
        }
        $A set gd:end 1
        wait_for_condition 100 100 {[$P get gd:end] eq {1}} else {fail "no replication after the restart"}
        assert_equal {1 1} [list [$A get gd:k] [$P get gd:k]]
        foreach clock $safe {assert_lessthan $clock $del_clock}
        wait_for_digest_match [list $A $P]
    }

    # P tries to write a record each second, but a slow fsync (appendfsync always) can stop its event loop for seconds. So the
    # test waits for the records and for the GC clock of A, not for a time. The key al:seen comes after the INCR on the
    # link: then P has the INCR, and the test knows if its key is on hold. A key on hold that the test does not know
    # stays on hold for the whole test, and P then correctly writes no record. An AOF rewrite applies the keys on hold, so the
    # test first waits for the rewrite after the restart repair of the test before it.
    test {MM AOF: a node that always has frames that wait for their key writes data cover records, and the GC of its peer goes on} {
        $A config set rreplay-pending-max-entries 10000
        mm_aof_mesh_ready [list $A $P] al:ready
        wait_for_condition 200 50 {[status $P aof_rewrite_scheduled] == 0 && [status $P aof_rewrite_in_progress] == 0} else {fail "the AOF rewrite after the restart repair does not end"}
        $P debug mm-ops-hold 1
        set holds [status $P mm_ops_holds]
        set busy [valkey_deferring_client 0]
        set seconds 60
        set first [status $P mm_data_cover_aof_records]
        set records 0
        set gc 0
        set low 1
        set late 0
        set waits {}
        set start [clock microseconds]
        for {set i 0} {($records < 3 || $gc <= $start || $late <= 10) && [clock microseconds] - $start < $seconds * 1000000} {incr i} {
            $busy write "[formatCommand eval {for i = 1, 2000000 do end return 1} 0][formatCommand incr al:$i]"
            $busy flush
            after 3
            $A incr al:$i
            $busy read
            $busy read
            $A set al:seen $i
            wait_for_condition 2000 5 {[$P get al:seen] eq $i} else {fail "the writes of A do not reach P"}
            if {[status $P mm_ops_holds] > $holds + $late} {
                lappend waits al:$i
                incr late
            }
            if {[llength $waits] > 1} {
                assert_equal 2 [$P get [lindex $waits 0]]
                set waits [lrange $waits 1 end]
            }
            if {[llength $waits]} {set low [expr {min($low, [status $P mm_ops_pending_keys])}]}
            after 50
            set records [expr {[status $P mm_data_cover_aof_records] - $first}]
            set gc [status $A mvcc_gc_progress_clock]
        }
        $busy close
        set result "$late late writes in [expr {([clock microseconds] - $start) / 1000}] ms, at least $low waits, $records records, the GC clock of the peer is [expr {($gc - $start) / 1000}] ms after the start"
        if {$::verbose} {puts $result}
        assert_equal 1 $low
        assert_morethan $late 10
        assert_morethan_equal $records 3
        assert_morethan $gc $start
        $P debug mm-ops-hold 0
        wait_for_condition 100 50 {[status $P mm_ops_pending_keys] == 0} else {fail "a frame waits after the hold"}
        wait_for_digest_match [list $A $P]
    }

    mm_net_stop $net
}
}
}

# DEBUG LOADAOF of an AOF of a version before the frame clock: the base is the RDB of the RDB test (20 own writes of
# another origin, no AUX mm-frame-clock), the incremental file has a clock and no MVCCSTATE FRAME item. The load must
# give the frame clock of a start-up load: the clock of the loaded data.
start_server {tags {"repl external:skip"} overrides {save {} appendonly yes active-replica yes multi-master yes replica-read-only no}} {
    test {MM AOF: DEBUG LOADAOF of an AOF without the frame clock (an older version) gives a frame clock at the clock of its data} {
        waitForBgrewriteaof r
        assert_equal 0 [status r mm_frame_clock]
        set aof_dir [file join [lindex [r config get dir] 1] [lindex [r config get appenddirname] 1]]
        set manifest [file join $aof_dir "[lindex [r config get appendfilename] 1].manifest"]
        file copy -force tests/assets/mm-no-frame-clock.rdb [file join $aof_dir [get_cur_base_aof_name $manifest]]
        set fd [open [file join $aof_dir [get_last_incr_aof_name $manifest]] w]
        puts -nonewline $fd [formatCommand mvccstate CLOCK 1797903936731200]
        close $fd
        r debug loadaof
        r select 0
        assert_equal 20 [r dbsize]
        assert_morethan_equal [status r mm_frame_clock] 1797903936731200
    }
}

# A plain replica of a version before this one wrote the remove of an element twice: the command, then the record of its primary.
# propagation-error-behavior is panic in the tests: before, the node did not start with such an AOF.
start_server {tags {"repl external:skip"} overrides {save {} appendonly yes}} {
    test {MM AOF: a plain replica loads an AOF of an older version that has the records of removed elements} {
        waitForBgrewriteaof r
        set aof_dir [file join [lindex [r config get dir] 1] [lindex [r config get appenddirname] 1]]
        set manifest [file join $aof_dir "[lindex [r config get appendfilename] 1].manifest"]
        set fd [open [file join $aof_dir [get_last_incr_aof_name $manifest]] w]
        puts -nonewline $fd [formatCommand select 0]
        puts -nonewline $fd [formatCommand sadd s a b c]
        puts -nonewline $fd [formatCommand multi]
        puts -nonewline $fd [formatCommand srem s a]
        puts -nonewline $fd [formatCommand mvccstate ELEMREM 0 srem s a]
        puts -nonewline $fd [formatCommand exec]
        puts -nonewline $fd [formatCommand sadd s d]
        close $fd
        r debug loadaof
        r select 0
        assert_equal {b c d} [lsort [r smembers s]]
        assert_equal 0 [status r unexpected_error_replies]
    }
}

# A GC mark names its origin by an index in a table with 63 origins. The marks of removed nodes fill it here (their
# lines come from an AOF). When the keys of these marks are gone, a new origin gets an index.
start_server {tags {"repl external:skip"} overrides {active-replica yes multi-master yes replica-read-only no appendonly yes save {} aof-use-rdb-preamble no}} {
    test {MM AOF: the origins of GC marks that no key uses any more do not fill the table of the origins} {
        waitForBgrewriteaof r
        r set first 1
        set cmd {{args} {
            set out "*[llength $args]\r\n"
            foreach a $args {append out "\$[string length $a]\r\n$a\r\n"}
            return $out
        }}
        set now [clock microseconds]
        set data {}
        for {set i 1} {$i <= 63} {incr i} {
            append data [apply $cmd SET old:$i 1] [apply $cmd MVCCSTATE OPSMARK [binary format Wa* 9 old:$i] $now]
            append data "#MMGC:[string repeat [format %02x $i] 20][format %016llx $now]\r\n"
        }
        set fp [open [file join [lindex [r config get dir] 1] appendonlydir [lindex [regexp -inline {file (\S+incr.aof)} [exec cat {*}[glob [lindex [r config get dir] 1]/appendonlydir/*.manifest]]] 1]] a]
        fconfigure $fp -translation binary
        puts -nonewline $fp $data
        close $fp
        r debug loadaof
        assert_equal "[string repeat 3f 20] $now" [lindex [r debug mm-gc-mark old:63] 0]
        for {set i 1} {$i <= 62} {incr i} {r del old:$i}
        wait_for_condition 100 100 {[status r mm_ops_gc_marks] == 1} else {fail "[status r mm_ops_gc_marks] marks"}
        r incr new
        r debug mm-ops-gc [expr {[clock microseconds] + 1000}]
        assert_match "[status r mm_origin_id] *" [lindex [r debug mm-gc-mark new] 0]
        assert_equal "[string repeat 3f 20] $now" [lindex [r debug mm-gc-mark old:63] 0]
    }
}

# The AOF of A tells which writes of other nodes it has (annotation lines #MMSEEN:). Connect A and B in both directions, or
# disconnect them.
proc mm_aof_seen_link {on} {
    foreach {n up} {-1 0 0 -1} {
        [srv $n client] replicaof [expr {$on ? {add} : {remove}}] [srv $up host] [srv $up port]
    }
    if {!$on} return
    wait_for_condition 300 50 {
        [status [srv -1 client] active_upstream_runtime_links] == 1 && [status [srv 0 client] active_upstream_runtime_links] == 1 &&
        [status [srv -1 client] mm_merge_in_progress] == 0 && [status [srv 0 client] mm_merge_in_progress] == 0
    } else {
        fail "the nodes did not connect"
    }
}

# The path of the last INCR file of A (level 0).
proc mm_aof_seen_file {} {
    set dir [lindex [[srv 0 client] config get dir] 1]/[lindex [[srv 0 client] config get appenddirname] 1]
    return [lindex [lsort -dictionary [glob $dir/*.incr.aof]] end]
}

# After a crash of A with the keys sk:0..sk:9: the GC floor of the given nodes goes above the writes of B, the nodes connect, and
# each key must have the value want on both nodes.
proc mm_aof_seen_end {want nodes} {
    foreach n $nodes {
        [srv $n client] debug mm-gc-pause 1
        assert_equal OK [[srv $n client] debug mm-ops-gc [expr {[clock microseconds] - 1}]]
    }
    catch {mm_aof_seen_link 0}
    mm_aof_seen_link 1
    foreach n {-1 0} {
        for {set i 0} {$i < 10} {incr i} {
            wait_for_condition 100 50 {[[srv $n client] get sk:$i] == $want + $i} else {
                fail "node $n: sk:$i is [[srv $n client] get sk:$i], want [expr {$want + $i}]"
            }
        }
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set B [srv -1 client]
    set told "the AOF tells which writes of other nodes it has"

    test {MM AOF: after a crash a node takes the partial writes that its AOF does not have from a peer} {
        mm_aof_seen_link 1
        for {set i 0} {$i < 10} {incr i} {[srv 0 client] set sk:$i $i}
        wait_for_condition 100 50 {[$B get sk:9] == 9} else {fail "B did not get the keys"}
        mm_aof_seen_link 0
        for {set i 0} {$i < 10} {incr i} {$B incrby sk:$i 100}
        after 20
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        mm_aof_seen_end 100 {-1 0}
        assert_equal 1 [count_log_message 0 $told]
        assert_equal {0 0} [list [s mm_ops_late_lost] [s mm_ops_late_unknown]]
    }

    test {MM AOF: after a crash that cut the last item of the AOF, no partial write counts two times} {
        wait_for_condition 200 50 {[s aof_rewrite_in_progress] == 0 && [s aof_rewrite_scheduled] == 0} else {fail "the AOF rewrite does not end"}
        for {set i 0} {$i < 10} {incr i} {$B incrby sk:$i 100}
        wait_for_condition 100 50 {[[srv 0 client] get sk:9] == 209} else {fail "A did not get the writes"}
        set file [mm_aof_seen_file]
        exec kill -9 [srv 0 pid]
        set fd [open $file r+]
        fconfigure $fd -translation binary
        set data [read $fd]
        set cut [string last "#MMSEEN:" $data]
        assert_morethan $cut 0
        chan truncate $fd $cut
        close $fd
        restart_server 0 true false
        assert_equal 209 [[srv 0 client] get sk:9]
        mm_aof_seen_end 200 0
        assert_equal 1 [count_log_message 0 $told]
    }

    # The late SETRANGE changes the value of the APPEND after it, so the AOF gets the whole value (OPSVAL). It has the write
    # of B from the merge, but the log in the AOF does not have that write.
    test {MM AOF: a whole value that goes into the AOF after a merge tells that it can have the merged writes} {
        set A [srv 0 client]
        wait_for_condition 200 50 {[s aof_rewrite_in_progress] == 0 && [s aof_rewrite_scheduled] == 0} else {fail "the AOF rewrite does not end"}
        $A set sw:s xy
        wait_for_condition 100 50 {[$B get sw:s] eq {xy}} else {fail "B did not get the key"}
        mm_aof_seen_link 0
        after 20
        $B append sw:s b
        after 5
        set t [clock microseconds]
        after 20
        $A config set rdb-key-save-delay 10000000
        $A replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 50 {[$A get sw:s] eq {xyb} && [s mm_merge_in_progress] == 0} else {fail "no merge"}
        $A append sw:s a
        set p [valkey_client 0]
        $p select 9
        $p replconf capa rreplay-peer
        mm_peer_rreplay $p [string repeat 7 40] 9 1 $t MMOP sw:s $t [string repeat 7 40] SETRANGE 5 p
        $p close
        set value "xyb\0\0pa"
        assert_equal $value [$A get sw:s]
        set data [exec cat [mm_aof_seen_file]]
        assert_match {*OPSVAL*} $data
        assert {[regexp {#MMSEEN:[^\n]* u([0-9]+)[^\n]*;$} $data -> unlisted]}
        assert_morethan $unlisted $t
        set lost [s -1 mm_ops_late_lost]
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        assert_equal $value [[srv 0 client] get sw:s]
        mm_aof_seen_end 200 0
        foreach n {-1 0} {
            wait_for_condition 100 50 {[[srv $n client] get sw:s] eq $value} else {fail "node $n has [[srv $n client] get sw:s]"}
        }
        assert_equal [list 0 $lost] [list [s mm_ops_late_lost] [s -1 mm_ops_late_lost]]
    }
}
}
