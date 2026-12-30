# BGSAVE and the save points of a multi-master node with forkless-policy prefer-forkless: no fork, and an RDB with the data
# and the multi-master state of the start of the save. A merge or a flush of a peer stops the save, and it starts again.

set mms_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0
    forkless-infrastructure-enabled yes forkless-policy prefer-forkless}

# Each write of one round of the load, to node r: partial writes, elements, lists, full writes, deletes, expires.
# mms_total counts the partial writes of all nodes.
proc mms_round {r n} {
    for {set i 0} {$i < 20} {incr i} {
        set k [randomInt $n]
        $r incr cnt:$k
        $r hincrby h:$k c 1
        $r hset h:$k f$i [randomInt 1000]
        $r rpush l:$k $i
        $r lpop l:$k
        $r sadd s:$k $i
        $r srem s:$k [randomInt 20]
        $r set str:$k [string repeat x [randomInt 1500]]
        $r eval {return redis.call("del", KEYS[1])} 1 str:[randomInt $n]
        $r set ttl:$k v px [expr {100 + [randomInt 2000]}]
        incr ::mms_total
    }
}

proc mms_sum {r n} {
    set sum 0
    set hsum 0
    for {set i 0} {$i < $n} {incr i} {
        set v [$r get cnt:$i]
        if {$v ne {}} {incr sum $v}
        set v [$r hget h:$i c]
        if {$v ne {}} {incr hsum $v}
    }
    return [list $sum $hsum]
}

proc mms_fill {r n} {
    for {set i 0} {$i < $n} {incr i} {
        $r set str:$i [string repeat y 600]
        $r hset h:$i a 1 b 2
        $r rpush l:$i a b c
    }
}

# Return 1 if both nodes have the same data and clocks. A node that loads a merge has no answer.
proc mms_equal {a b} {
    if {[catch {expr {[$a debug digest] eq [$b debug digest] && [status $a mm_digest] eq [status $b mm_digest]}} equal]} {return 0}
    return $equal
}

proc mms_wait_forkless {r saves} {
    wait_for_condition 300 100 {[status $r rdb_saves] > $saves && [status $r rdb_bgsave_in_progress] == 0} else {fail "no save: [$r info persistence]"}
    assert_equal {forkless ok} [list [status $r rdb_last_bgsave_type] [status $r rdb_last_bgsave_status]]
}

start_server [list tags {"repl external:skip"} overrides $mms_overrides] {
start_server [list overrides $mms_overrides] {
    set A [srv -1 client]
    set B [srv 0 client]
    set n 400
    set ::mms_total 0

    test {MM save: BGSAVE and a save point do not fork} {
        mms_fill $B $n
        set saves [status $B rdb_saves]
        assert_match "Background saving started*" [$B bgsave]
        mms_wait_forkless $B $saves
        set saves [status $B rdb_saves]
        $B config set save "1 1"
        $B set point 1
        mms_wait_forkless $B $saves
        $B config set save ""
        assert_equal 0 [status $B total_forks]
        assert_equal 0 [status $B rdb_changes_since_last_save]
        assert_equal 0 [status $B mm_snapshot_restarts]
        $B config set forkless-policy require-fork
        $B bgsave
        waitForBgsave $B
        assert_equal {fork 1} [list [status $B rdb_last_bgsave_type] [status $B total_forks]]
        $B config set forkless-policy prefer-forkless
    }

    test {MM save: a merge stops the save, and it starts again after the merge} {
        $A set only:a 1
        $B config set rdb-key-save-delay 2000
        $B bgsave
        assert_equal forkless [status $B rdb_current_bgsave_type]
        set saves [status $B rdb_saves]
        set last_save [status $B rdb_last_save_time]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $B master_link_status] eq {up} && [$B get only:a] eq {1}} else {fail "no merge"}
        assert_equal 1 [status $B mm_snapshot_restarts]
        $B config set rdb-key-save-delay 0
        mms_wait_forkless $B $saves
        assert_equal 1 [exec src/valkey-check-rdb [file join [lindex [$B config get dir] 1] dump.rdb] | grep -c "RDB looks OK"]
    }

    test {MM save: a full sync of a node with prefer-forkless uses fork} {
        verify_log_message -1 "*Falling back to fork-based save for SYNC: a multi-master node needs fork for a full sync*" 0
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up} && [$A dbsize] == [$B dbsize]} else {fail "no merge"}
        verify_log_message 0 "*Falling back to fork-based save for SYNC: a multi-master node needs fork for a full sync*" 0
    }

    test {MM save: a flush of a peer while the save writes the keys stops it, and it starts again} {
        set restarts [status $B mm_snapshot_restarts]
        $B config set rdb-key-save-delay 2000
        $B bgsave
        wait_for_condition 100 20 {[$B debug mm-snapshot status] eq {}} else {fail "the scan did not end"}
        assert_equal 1 [status $B rdb_bgsave_in_progress]
        set saves [status $B rdb_saves]
        set peer [valkey_client]
        $peer select 9
        $peer replconf capa rreplay-peer
        mm_peer_rreplay $peer [string repeat 5 40] 9 1 [expr {[clock microseconds] - 3600000000}] flushall
        $peer close
        $B config set rdb-key-save-delay 0
        assert_equal [expr {$restarts + 1}] [status $B mm_snapshot_restarts]
        mms_wait_forkless $B $saves
    }

    test {MM save: under writes of two nodes, a node that starts from the RDB of its save gets all data again} {
        $B config set rdb-key-save-delay 500
        set saves [status $B rdb_saves]
        $B bgsave
        set rounds 0
        while {[status $B rdb_bgsave_in_progress] || $rounds < 20} {
            mms_round $A $n
            mms_round $B $n
            incr rounds
        }
        assert_equal {forkless ok} [list [status $B rdb_last_bgsave_type] [status $B rdb_last_bgsave_status]]
        assert_equal 0 [status $B mm_snapshot_check_failures]
        wait_for_condition 200 100 {[mms_equal $A $B]} else {fail "the nodes differ before the restart"}
        assert_equal [list $::mms_total $::mms_total] [mms_sum $B $n]
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set B [srv 0 client]
        wait_for_condition 300 100 {[status $B master_link_status] eq {up} && [status $A master_link_status] eq {up} && [mms_equal $A $B]} else {fail "the nodes differ after the restart"}
        foreach r [list $A $B] {
            assert_equal [list $::mms_total $::mms_total] [mms_sum $r $n]
            assert_equal OK [$r debug mm-digest-check]
        }
    }
}
}

mm_start_two_clusters_nodes 2 0 1 0 {0 {forkless-infrastructure-enabled yes forkless-policy prefer-forkless save {}}} {tags {external:skip cluster}} {
    test {MM save: a save in cluster mode under writes of two clusters, and a restart from its RDB} {
        set n 300
        set ::mms_total 0
        set X [valkey_cluster 127.0.0.1:[srv 0 port]]
        set Y [srv -2 client]
        mms_fill $X $n
        set P [srv 0 client]
        $P config rewrite
        $P config set rdb-key-save-delay 1000
        $P bgsave
        assert_equal forkless [s 0 rdb_current_bgsave_type]
        set rounds 0
        while {[s 0 rdb_bgsave_in_progress] || $rounds < 20} {
            mms_round $X $n
            mms_round $Y $n
            incr rounds
        }
        assert_equal {forkless ok 0} [list [s 0 rdb_last_bgsave_type] [s 0 rdb_last_bgsave_status] [s 0 mm_snapshot_check_failures]]
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set P [srv 0 client]
        wait_for_condition 300 100 {[CI 0 cluster_state] eq {ok} && [CI 1 cluster_state] eq {ok} && [mm_cluster_peers_ready 0 2] && [mm_cluster_peers_ready 2 1]} else {fail "the cluster is not ready after the restart"}
        wait_for_condition 300 100 {[mms_sum $X $n] eq [list $::mms_total $::mms_total] && [mms_sum $Y $n] eq [list $::mms_total $::mms_total]} else {
            fail "writes are lost: $::mms_total [mms_sum $X $n] [mms_sum $Y $n]"
        }
        for {set i 0} {$i < $n} {incr i} {
            foreach {cmd k} [list get str:$i lrange l:$i smembers s:$i hgetall h:$i] {
                set args [expr {$cmd eq {lrange} ? {0 -1} : {}}]
                wait_for_condition 50 100 {[lsort [$X $cmd $k {*}$args]] eq [lsort [$Y $cmd $k {*}$args]]} else {fail "$k differs"}
            }
        }
        assert_equal OK [$P debug mm-digest-check]
        $X close
    }
}
