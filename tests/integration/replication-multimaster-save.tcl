# BGSAVE and the save points of a multi-master node with forkless-policy prefer-forkless: no fork, and an RDB with the data
# and the multi-master state of the start of the save. A merge does not stop the save. A flush of a peer stops it, and it starts again.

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

    # The scan of the state stops until the merge added keys, so the merge changes states, values and keys that the save does
    # not have yet. Then the save goes on in the events of the merge.
    test {MM save: a merge does not stop the save, and the RDB has the data of the start of the save} {
        mms_fill $A $n
        foreach r [list $B $A] {
            for {set i 0} {$i < 200} {incr i} {
                $r incr cnt:$i
                $r hincrby h:$i c 1
                $r hset h:$i [srv -1 port]$i $i
                $r rpush l:$i $r
                $r sadd s:$i $r $i
                $r del str:[expr {$i * 2}]
                incr ::mms_total
            }
            set args {}
            for {set i 0} {$i < 3000} {incr i} {lappend args f$i [string repeat $i 10]}
            $r hset bighash {*}$args
        }
        for {set i 0} {$i < 200} {incr i} {$A set new:$i $i}
        $B debug mm-snapshot verify 1
        $B debug mm-snapshot pause clocks 10
        $B config set key-load-delay 1000
        $B config set rdb-key-save-delay 500
        set t0 [list [$B dbsize] [$B debug digest] [status $B mm_digest]]
        set saves [status $B rdb_saves]
        $B bgsave
        assert_equal forkless [status $B rdb_current_bgsave_type]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 50 {[status $B loading] == 1 && [status $B rdb_last_load_keys_loaded] > 50} else {fail "no merge"}
        assert_match "table=*" [$B debug mm-snapshot status]
        $B debug mm-snapshot resume
        wait_for_condition 25 10 {[$B debug mm-snapshot status] eq {}} else {fail "the save does not go on in the merge"}
        assert_equal 1 [status $B loading]
        wait_for_condition 100 100 {[status $B master_link_status] eq {up} && [status $B loading] == 0} else {fail "the merge did not end"}
        $B config set rdb-key-save-delay 0
        $B config set key-load-delay 0
        $B debug mm-snapshot verify 0
        wait_for_condition 300 100 {[status $B rdb_bgsave_in_progress] == 0} else {fail "the save did not end"}
        assert_equal {forkless ok 0 0} [list [status $B rdb_last_bgsave_type] [status $B rdb_last_bgsave_status] [status $B mm_snapshot_restarts] [status $B mm_snapshot_check_failures]]
        assert_equal [expr {$saves + 1}] [status $B rdb_saves]
        assert {[$B debug digest] ne [lindex $t0 1]}
        assert_equal OK [$B debug mm-digest-check]
        set dir [tmpdir mm-save]
        file copy [file join [lindex [$B config get dir] 1] dump.rdb] $dir
        start_server [list overrides [concat $mms_overrides [list dir $dir]]] {
            assert_equal $t0 [list [r dbsize] [r debug digest] [status r mm_digest]]
        }
    }

    # The peer values replace 10000 keys, and the save must have the old values first. The merge must not let them collect in
    # the queue of the save: the next key that needs the save then stops the main thread until all of them are written.
    test {MM save: a merge that replaces many keys during a slow save does not stop the events} {
        wait_for_condition 100 100 {[status $B loading] == 0 && [status $B rdb_bgsave_in_progress] == 0} else {fail "node B is not ready"}
        $B replicaof remove [srv -1 host] [srv -1 port]
        foreach r [list $B $A] {
            for {set i 0} {$i < 10000} {incr i} {$r set q:$i $r$i; $r hset qh:[expr {$i % 50}] $r$i 1}
        }
        $B config set latency-monitor-threshold 100
        $B latency reset
        $B config set rdb-key-save-delay 1000
        $B bgsave
        assert_equal forkless [status $B rdb_current_bgsave_type]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 300 100 {[status $B master_link_status] eq {up} && [status $B loading] == 0} else {fail "the merge did not end"}
        assert_equal 1 [status $B rdb_bgsave_in_progress]
        $B config set rdb-key-save-delay 0
        set gap 0
        foreach e [$B latency latest] {if {[lindex $e 0] eq {mm-merge-gap}} {set gap [lindex $e 3]}}
        assert_lessthan $gap 500
        wait_for_condition 300 100 {[status $B rdb_bgsave_in_progress] == 0} else {fail "the save did not end"}
        assert_equal {forkless ok} [list [status $B rdb_last_bgsave_type] [status $B rdb_last_bgsave_status]]
        assert_equal OK [$B debug mm-digest-check]
        $B config set latency-monitor-threshold 0
    }

    test {MM save: under writes of two nodes, a node that starts from the RDB of its save gets all data again} {
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up} && [$A dbsize] == [$B dbsize]} else {fail "no merge"}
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

    # The last test of these nodes: the test peer sends no clock, so the GC of the tombstones waits for it.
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
}
}

# Full syncs without a fork: the save goes to a temporary file, and the node sends the file while it grows. A node with
# mm-merge-cover-off asks for an RDB with all keys.
proc mms_counters {r} {
    set l {}
    foreach f {total_forks mm_sync_files mm_sync_file_no_space mm_sync_file_failed mm_sync_file_disk_full} {lappend l [status $r $f]}
    return $l
}

proc mms_wait_files_gone {r} {
    wait_for_condition 100 100 {[status $r mm_sync_files_open] == 0 && [status $r rdb_bgsave_in_progress] == 0} else {fail "a file stays open"}
}

# A replica that reads only what the caller reads. Return its link after +FULLRESYNC.
proc mms_slow_replica {level} {
    set link [valkey_deferring_client $level]
    $link replconf capa eof
    $link read
    $link psync ? -1
    $link flush
    while {[set line [gets [$link channel]]] eq {}} {}
    assert_match "+FULLRESYNC *" $line
    return $link
}

start_server [list tags {"repl external:skip"} overrides $mms_overrides] {
start_server [list overrides $mms_overrides] {
start_server [list overrides $mms_overrides] {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set n 400
    set ::mms_total 0

    test {MM save: two nodes get one full sync with merge without a fork, under writes of all nodes} {
        $A incr marked
        $A debug mm-ops-gc [expr {[clock microseconds] + 1000}]
        set mark [$A debug mm-gc-mark marked]
        assert_match "[status $A mm_origin_id] *" [lindex $mark 0]
        mms_fill $A $n
        foreach r [list $A $B $C] {for {set i 0} {$i < 10} {incr i} {mms_round $r $n}}
        $A config set repl-diskless-sync-delay 1
        $A config set rdb-key-save-delay 1000
        $A debug mm-snapshot verify 1
        $B debug mm-merge-cover-off 1
        $C debug mm-merge-cover-off 1
        $B replicaof add [srv -2 host] [srv -2 port]
        $C replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 50 100 {[status $A rdb_bgsave_in_progress] == 1} else {fail "no save"}
        while {[status $A rdb_bgsave_in_progress]} {foreach r [list $A $B $C] {catch {mms_round $r $n}}}
        $A debug mm-snapshot verify 0
        $A config set rdb-key-save-delay 0
        $A config set repl-diskless-sync-delay 0
        assert_equal {0 1 0 0 0} [mms_counters $A]
        assert_equal 0 [status $A mm_snapshot_check_failures]
        foreach r [list $B $C] {
            wait_for_condition 200 100 {[status $r master_link_status] eq {up}} else {fail "no sync"}
            assert_equal $mark [$r debug mm-gc-mark marked]
        }
        mms_wait_files_gone $A
        $A replicaof add [srv -1 host] [srv -1 port]
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 300 100 {[mms_equal $A $B] && [mms_equal $A $C]} else {fail "the nodes differ"}
        assert_equal [mms_sum $A $n] [mms_sum $B $n]
        assert_equal [mms_sum $A $n] [mms_sum $C $n]
        foreach r [list $A $B $C] {assert_equal OK [$r debug mm-digest-check]}
    }
}
}
}

# The full sync stops when the disk gets full: B loads the RDB while it comes, and has most keys. Each counter of A and of
# B must count one time after the next sync, which uses fork.
start_server [list tags {"repl external:skip"} overrides $mms_overrides] {
start_server [list overrides [concat $mms_overrides {repl-diskless-load swapdb}]] {
    set A [srv -1 client]
    set B [srv 0 client]

    test {MM save: a full disk stops the full sync, the peer keeps no wrong data, and the next full sync uses fork} {
        for {set i 0} {$i < 2000} {incr i} {$A incrby cnt:$i 5; $A set del:$i x; $A set only:$i 1}
        for {set i 0} {$i < 2000} {incr i} {$B incrby cnt:$i 7; $B set del:$i y}
        after 5
        for {set i 0} {$i < 2000} {incr i} {$A del del:$i}
        $A config set rdb-key-save-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        $B debug mm-merge-cover-off 1
        set only {}
        for {set i 0} {$i < 2000} {incr i} {lappend only only:$i}
        set from [count_log_lines 0]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 500 20 {[$B exists {*}$only] > 1200 && [status $A rdb_bgsave_in_progress] == 1} else {fail "B does not load"}
        $A config set requirepass mmtestpass
        $A debug mm-snapshot sync-free 1000
        wait_for_condition 100 50 {[status $A mm_sync_file_failed] == 1} else {fail "the save does not stop"}
        assert_equal {0 1 0 1 1} [mms_counters $A]
        assert_equal 0 [status $A mm_sync_files_open]
        wait_for_log_messages 0 {"*keeping the partly merged data (multi-master)*"} $from 500 10
        $A config set rdb-key-save-delay 0
        assert_equal OK [$B debug mm-digest-check]
        set values {}
        for {set i 0} {$i < 2000} {incr i} {lappend values [$B get cnt:$i]}
        assert_equal {} [lsearch -all -inline -not -regexp $values {^(7|12)$}]
        $A config set requirepass {}
        wait_for_condition 100 100 {[status $B master_link_status] eq {up}} else {fail "no second sync"}
        assert_equal {1 1 0 1 1} [mms_counters $A]
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[mms_equal $A $B]} else {fail "the nodes differ"}
        for {set i 0} {$i < 2000} {incr i} {
            assert_equal {12 0} [list [$B get cnt:$i] [$B exists del:$i]]
        }
        assert_equal OK [$B debug mm-digest-check]
    }

    test {MM save: a FLUSHALL during the full sync, and a failed check of the state, close the link, and the next full sync is correct} {
        $A debug mm-snapshot sync-free -1
        foreach r [list $A $B] {$r replicaof no one}
        foreach {what forks} {flush 0 check 1} {
            for {set i 0} {$i < 500} {incr i} {$A set f:$i $what}
            set before [mms_counters $A]
            set from [count_log_lines -1]
            $A debug mm-snapshot verify 1
            $A debug mm-snapshot pause clocks 10
            $B replicaof [srv -1 host] [srv -1 port]
            wait_for_condition 100 20 {[status $A rdb_bgsave_in_progress] == 1 && [string match {*table=clocks*} [$A debug mm-snapshot status]]} else {fail "no save"}
            if {$what eq {flush}} {
                $A flushall
                $A set f:1 after
            } else {
                $A debug mm-snapshot drop-hook all
                for {set i 0} {$i < 500} {incr i} {$A set f:$i after}
            }
            $A debug mm-snapshot resume
            wait_for_log_messages -1 {"*the full sync without a fork stopped*1 replicas must sync again*"} $from 100 50
            $A debug mm-snapshot drop-hook none
            $A debug mm-snapshot verify 0
            wait_for_condition 100 100 {[status $B master_link_status] eq {up}} else {fail "no second sync after $what"}
            assert_equal $forks [expr {[status $A total_forks] - [lindex $before 0]}] $what
            assert_equal {after 1} [list [$B get f:1] [expr {[$B dbsize] == [$A dbsize]}]] $what
            $B replicaof no one
        }
        assert_equal 1 [status $A mm_snapshot_check_failures]
    }

    test {MM save: with too little free space the full sync uses fork} {
        $A debug mm-snapshot sync-free 1000
        set link [mms_slow_replica -1]
        assert_equal 1 [status $A mm_sync_file_no_space]
        verify_log_message -1 "*the disk has too little free space for the temporary file*" 0
        $A debug mm-snapshot sync-free -1
        $link close
        wait_for_condition 100 100 {[status $A rdb_bgsave_in_progress] == 0} else {fail "the child stays"}
    }

    test {MM save: a slow replica does not hold the slot of the save, and its file goes with it} {
        $A config set rdbcompression no
        $A debug populate 100 big 300000
        set files [status $A mm_sync_files]
        set link [mms_slow_replica -1]
        wait_for_condition 100 50 {[status $A rdb_bgsave_in_progress] == 0} else {fail "the save waits for the replica"}
        assert_equal [expr {$files + 1}] [status $A mm_sync_files]
        assert_equal 1 [status $A mm_sync_files_open]
        assert_morethan [status $A mm_sync_files_bytes] 30000000
        $A bgsave
        waitForBgsave $A
        assert_equal {forkless ok} [list [status $A rdb_last_bgsave_type] [status $A rdb_last_bgsave_status]]
        assert_equal 1 [status $A mm_sync_files_open]
        $A config set repl-timeout 2
        wait_for_condition 100 100 {[status $A mm_sync_files_open] == 0} else {fail "the file stays"}
        $A config set repl-timeout 60
        $link close
    }

    test {MM save: the save of a full sync stops when its last replica goes} {
        $A config set rdb-key-save-delay 10000
        set forks [status $A total_forks]
        set link [mms_slow_replica -1]
        assert_equal 1 [status $A rdb_bgsave_in_progress]
        $link close
        mms_wait_files_gone $A
        $A config set rdb-key-save-delay 0
        assert_equal [list $forks 2] [list [status $A total_forks] [status $A mm_sync_file_failed]]
    }

    test {MM save: a write over the file size limit stops the save or the full sync and not the node} {
        $A config set rdbcompression no
        $A debug populate 100 big 300000
        exec prlimit --pid [srv -1 pid] --fsize=5000000:unlimited
        $A bgsave
        waitForBgsave $A
        assert_equal {forkless err} [list [status $A rdb_last_bgsave_type] [status $A rdb_last_bgsave_status]]
        set forks [status $A total_forks]
        set failed [status $A mm_sync_file_failed]
        set from [count_log_lines -1]
        set link [mms_slow_replica -1]
        wait_for_log_messages -1 {"*write error of the temporary file of a full sync: File too large*"} $from 100 50
        mms_wait_files_gone $A
        $link close
        assert_equal [list $forks [expr {$failed + 1}]] [list [status $A total_forks] [status $A mm_sync_file_failed]]
        exec prlimit --pid [srv -1 pid] --fsize=unlimited:unlimited
        set link [mms_slow_replica -1]
        assert_equal [expr {$forks + 1}] [status $A total_forks]
        $link close
        wait_for_condition 100 100 {[status $A rdb_bgsave_in_progress] == 0} else {fail "the child stays"}
    }
}
}

start_server [list tags {"repl external:skip"} overrides $mms_overrides] {
start_server [list overrides $mms_overrides] {
    test {MM save: two nodes that sync from each other at the same time, under writes, end with equal data} {
        set A [srv -1 client]
        set B [srv 0 client]
        set n 400
        set ::mms_total 0
        mms_fill $A $n
        mms_fill $B $n
        foreach r [list $A $B] {
            for {set i 0} {$i < 10} {incr i} {mms_round $r $n}
            $r config set rdb-key-save-delay 500
            $r debug mm-merge-cover-off 1
        }
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 10 {[status $A rdb_bgsave_in_progress] && [status $B rdb_bgsave_in_progress]} else {fail "the nodes do not save at the same time"}
        for {set i 0} {$i < 100} {incr i} {
            mms_round $A $n
            mms_round $B $n
        }
        foreach r [list $A $B] {
            $r config set rdb-key-save-delay 0
            assert_morethan [status $r mm_sync_files] 0
            assert_equal 0 [status $r mm_snapshot_check_failures]
            assert_equal 0 [status $r mm_sync_file_failed]
        }
        wait_for_condition 300 100 {[mms_equal $A $B]} else {fail "the nodes differ"}
        foreach r [list $A $B] {
            assert_equal [list $::mms_total $::mms_total] [mms_sum $r $n]
            assert_equal OK [$r debug mm-digest-check]
        }
    }
}
}

# Two nodes with the same data ask A for a full sync with merge, with their covers: A leaves out the keys whose writes they
# have. B gets the RDB of a fork and C the RDB without a fork, with the data of the same time. For C, clients change keys of
# each kind before the scan of A has their clocks, and in the time of the values: keys that are left out and keys that are
# not. A must decide with the state of the start for them, so the counts are those of the fork.
start_server [list tags {"repl external:skip"} overrides $mms_overrides] {
start_server [list overrides $mms_overrides] {
start_server [list overrides $mms_overrides] {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set n 300
    set ::mms_total 0
    set big {}
    for {set i 0} {$i < 3000} {incr i} {lappend big f$i [string repeat $i 5]}

    # The filtered RDBs, their keys and the keys that they left out, on node r after the values of before.
    proc mms_filtered {r {before {0 0 0}}} {
        set l {}
        foreach f {mm_merge_filtered mm_merge_filtered_keys mm_merge_filtered_skipped} b $before {lappend l [expr {[status $r $f] - $b}]}
        return $l
    }

    # Return 1 if node r has all writes of $::mms_node, and its cover says so.
    proc mms_covered {r} {
        if {![mms_equal $::mms_node $r]} {return 0}
        set id [status $::mms_node mm_origin_id]
        if {![regexp "mm_origin_\[0-9\]+:id=$id,\[^\r\n\]*" [$r info multimaster] line]} {return 0}
        expr {[regexp {max_clock=(\d+)} $line -> max] && [regexp {data_cover=(\d+)} $line -> cover] && $cover >= $max}
    }

    proc mms_filter_away {r} {
        $r replicaof no one
        wait_for_condition 50 100 {[status $::mms_node connected_slaves] == 0} else {fail "a link stays"}
        $::mms_node debug change-repl-id
    }

    test {MM save: a full sync with merge that leaves out keys does not fork, and the keys are those of a fork, under writes} {
        set ::mms_node $A
        foreach r [list $B $C] {
            $r replicaof add [srv -2 host] [srv -2 port]
            wait_for_condition 100 100 {[status $r master_link_status] eq {up}} else {fail "no link"}
        }
        mms_fill $A $n
        for {set i 0} {$i < $n} {incr i} {
            $A incr cnt:$i
            $A sadd s:$i a b c
            $A zadd z:$i 1 a 2 b
            $A set gone:$i x
        }
        foreach k {left changed early} {$A hset big:$k {*}$big}
        for {set i 0} {$i < 10} {incr i} {$A hset part:$i f 1}
        foreach r [list $B $C] {wait_for_condition 200 100 {[mms_equal $A $r]} else {fail "a node lacks writes"}}
        # A loses these keys on its own and makes them again: it can lack older writes, so the RDB must have them.
        for {set i 0} {$i < 10} {incr i} {
            $A eval {redis.set_repl(redis.REPL_NONE); return redis.call("del", KEYS[1])} 1 part:$i
            $A hset part:$i f 1
            assert_morethan [dict get [$A multimaster keyinfo part:$i] partial_clock] 0
        }
        foreach r [list $B $C] {wait_for_condition 200 100 {[mms_covered $r]} else {fail "a node lacks writes"}}
        $B replicaof no one
        mms_filter_away $C
        for {set i 0} {$i < $n} {incr i 10} {
            $A incr cnt:$i
            $A hset h:$i e new
            $A set str:$i new
            $A del gone:$i
            $A set only:$i 1
        }
        $A hset big:changed f7 new
        $A debug populate 20 plain 10
        set before_b [mms_filtered $B]
        set before_c [mms_filtered $C]

        $A config set forkless-policy require-fork
        $B replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {[status $B master_link_status] eq {up} && [mms_equal $A $B]} else {fail "no sync of B"}
        lassign [mms_filtered $B $before_b] rdbs kept left_out
        assert_equal 1 $rdbs
        assert_morethan $left_out $kept
        waitForBgsave $A
        $A config set forkless-policy prefer-forkless

        set before [mms_counters $A]
        $A debug mm-snapshot verify 1
        $A debug mm-snapshot pause clocks 10
        $A config set rdb-key-save-delay 4000
        $C replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 50 {[string match {*table=clocks*} [$A debug mm-snapshot status]]} else {fail "no scan"}
        for {set i 0} {$i < $n} {incr i 3} {
            $A incr cnt:$i
            $A hset h:$i e scan
            $A append str:$i scan
            $A srem s:$i a
            $A del gone:[expr {$i + 1}]
            $A set plain:$i scan
        }
        for {set i 0} {$i < 5} {incr i} {$A set part:$i scan}
        set waits [valkey_deferring_client -2]
        $waits hset big:early f9 scan
        wait_for_condition 50 20 {[status $A blocked_clients] == 1} else {fail "the write to a large key does not wait"}
        $A debug mm-snapshot resume
        assert_equal 0 [$waits read]
        $waits close
        wait_for_condition 100 20 {[string match {*table=end*} [$A debug mm-snapshot status]]} else {fail "the scan does not end"}
        assert_equal 1 [status $A rdb_bgsave_in_progress]
        for {set i 0} {$i < $n} {incr i 2} {
            $A incr cnt:$i
            $A hincrby h:$i d 1
            $A append str:$i keys
            $A zadd z:$i 5 a
            $A sadd s:$i d
            $A pexpire gone:$i 1
            $A set new:$i keys
        }
        $A hdel big:left f3
        assert_equal 1 [status $A rdb_bgsave_in_progress]
        $A config set rdb-key-save-delay 0
        wait_for_condition 100 100 {[status $C master_link_status] eq {up} && [mms_equal $A $C] && [mms_equal $A $B]} else {fail "the nodes differ"}
        $A debug mm-snapshot verify 0
        assert_equal [list 1 $kept $left_out] [mms_filtered $C $before_c]
        mms_wait_files_gone $A
        assert_equal [lreplace $before 1 1 [expr {[lindex $before 1] + 1}]] [mms_counters $A]
        assert_equal {0 0} [list [status $A mm_snapshot_check_failures] [status $A mm_snapshot_restarts]]
        foreach r [list $A $B $C] {assert_equal OK [$r debug mm-digest-check]}
    }

    test {MM save: a BGSAVE after a full sync that leaves out keys has all keys} {
        set saves [status $A rdb_saves]
        $A bgsave
        mms_wait_forkless $A $saves
        set dir [tmpdir mm-save-all]
        file copy [file join [lindex [$A config get dir] 1] dump.rdb] $dir
        set all [list [$A dbsize] [$A debug digest] [status $A mm_digest]]
        start_server [list overrides [concat $mms_overrides [list dir $dir]]] {
            assert_equal $all [list [r dbsize] [r debug digest] [status r mm_digest]]
        }
    }

    test {MM save: a compressed full sync does not fork, with all keys and with keys left out} {
        foreach r [list $A $B $C] {$r config set repl-compression lz4}
        foreach {cover filtered} {1 0 0 1} {
            set forks [status $A total_forks]
            set files [status $A mm_sync_files]
            set count [status $C mm_merge_filtered]
            wait_for_condition 100 100 {[mms_covered $C]} else {fail "the cover does not move"}
            $B replicaof no one
            mms_filter_away $C
            for {set i 0} {$i < 50} {incr i} {$A set lz:$i [string repeat "$cover text " 300]}
            $C debug mm-merge-cover-off $cover
            $A config set rdb-key-save-delay 200
            $C replicaof add [srv -2 host] [srv -2 port]
            wait_for_condition 100 20 {[status $A rdb_bgsave_in_progress] == 1} else {fail "no save"}
            while {[status $A rdb_bgsave_in_progress]} {mms_round $A $n}
            $A config set rdb-key-save-delay 0
            verify_log_message -2 "*target: temporary file*compression: lz4*method: forkless*" 0
            wait_for_condition 100 100 {[status $C master_link_status] eq {up} && [mms_equal $A $C]} else {fail "the nodes differ"}
            assert_equal [list $forks [expr {$files + 1}] $filtered] [list [status $A total_forks] [status $A mm_sync_files] [expr {[status $C mm_merge_filtered] - $count}]]
            assert_equal OK [$C debug mm-digest-check]
        }
        assert_equal 0 [status $A mm_sync_file_failed]
    }
}
}
}

# A frame that a plain replica applies does not go to a forkless sync by socket, so a key that was sent before lost fields on the
# sub-replica. The keys of DEBUG POPULATE have no key clocks: with key clocks the sync used fork.
start_server [list tags {"repl external:skip"} overrides $mms_overrides] {
start_server [list overrides $mms_overrides] {
start_server {overrides {save {} repl-diskless-sync-delay 0 forkless-infrastructure-enabled yes forkless-policy prefer-forkless}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    test {MM save: a plain replica gives a full sync without a fork to its replica, with the frames of the time of the sync} {
        set A [srv -3 client]
        set B [srv -2 client]
        set P [srv -1 client]
        set S [srv 0 client]
        $B replicaof add [srv -3 host] [srv -3 port]
        $A replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}} else {fail "no links"}
        $A debug populate 400 key 100
        $P replicaof [srv -3 host] [srv -3 port]
        wait_for_condition 100 100 {[status $P master_link_status] eq {up} && [$P dbsize] == 400} else {fail "no replica"}
        $P config set rdb-key-save-delay 5000
        $S replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 20 {[status $P rdb_bgsave_in_progress] == 1} else {fail "no save"}
        set n 0
        while {[status $P rdb_bgsave_in_progress]} {
            set i [expr {$n % 400}]
            $A append key:$i a
            $B hincrby h:$i c 1
            $A hset h:$i f$n 1
            incr n
        }
        assert_morethan $n 800
        wait_for_condition 100 100 {[lsort [$A hgetall h:0]] eq [lsort [$B hgetall h:0]]} else {fail "B lacks writes"}
        wait_for_condition 100 100 {[status $A mm_digest] eq [status $P mm_digest] && [$A debug digest] eq [$P debug digest] && [status $S master_link_status] eq {up}} else {
            fail "A [$A debug digest] P [$P debug digest], hash on A [$A hgetall h:0] on B [$B hgetall h:0], link of S [status $S master_link_status]"
        }
        wait_for_condition 50 100 {[$S debug digest] eq [$A debug digest]} else {fail "the replica of the replica lacks writes"}
        assert_equal [status $P mm_digest] [status $S mm_digest]
        assert_equal {0 1 0 0 0} [mms_counters $P]
        assert_equal OK [$S debug mm-digest-check]
    }
}
}
}
}

start_server [list tags {"repl external:skip"} overrides [concat $mms_overrides {dual-channel-replication-enabled yes}]] {
start_server {overrides {save {} dual-channel-replication-enabled yes}} {
    test {MM save: a replica with a dual channel gets a full sync without a fork, and the writes of the time of the sync} {
        set A [srv -1 client]
        set P [srv 0 client]
        mms_fill $A 400
        $A config set rdb-key-save-delay 1000
        $P replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 20 {[status $A rdb_bgsave_in_progress] == 1} else {fail "no save"}
        while {[status $A rdb_bgsave_in_progress]} {mms_round $A 400}
        verify_log_message 0 "*dual*channel*" 0
        assert_equal {0 1 0 0 0} [mms_counters $A]
        wait_for_condition 100 100 {[status $P master_link_status] eq {up} && [mms_equal $A $P]} else {fail "the replica differs"}
        mms_wait_files_gone $A
        assert_equal 0 [status $A mm_sync_file_failed]
        assert_equal 1 [llength [regexp -all -inline {slave[0-9]+:} [$A info replication]]]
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
        waitForBgsave $P
        $P config set rdb-key-save-delay 1000
        wait_for_condition 100 100 {![catch {$P bgsave}]} else {fail "the full sync for the other cluster does not end"}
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

mm_start_two_clusters_nodes 1 1 1 0 {0 {forkless-infrastructure-enabled yes forkless-policy prefer-forkless save {}} 1 {save {}}} {tags {external:skip cluster}} {
    test {MM save: a cluster replica that starts without data gets a full sync without a fork, under writes of two clusters} {
        set n 300
        set ::mms_total 0
        set X [srv 0 client]
        set Y [srv -2 client]
        mms_fill $X $n
        wait_for_condition 200 100 {[mm_cluster_standalone_merged 1 2]} else {fail "the merges of the first contact do not end"}
        wait_for_condition 100 100 {[status [srv -1 client] master_link_status] eq {up} && [status $X rdb_bgsave_in_progress] == 0} else {fail "no replica"}
        set before [mms_counters $X]
        $X config set rdb-key-save-delay 1000
        # The replica has the RDB file of its first sync. With the same replication ID it needs only the backlog.
        $X debug change-repl-id
        restart_server -1 false false
        wait_for_condition 100 50 {[status $X rdb_bgsave_in_progress] == 1} else {fail "no save"}
        while {[status $X rdb_bgsave_in_progress]} {
            mms_round $X $n
            mms_round $Y $n
        }
        set P [srv -1 client]
        wait_for_condition 100 100 {[status $P master_link_status] eq {up}} else {fail "the replica has no link"}
        assert_equal [lindex $before 0] [status $X total_forks]
        assert_equal [expr {[lindex $before 1] + 1}] [status $X mm_sync_files]
        wait_for_condition 100 100 {[mms_equal $X $P] && [mms_equal $X $Y]} else {fail "the nodes differ"}
        assert_equal OK [$P debug mm-digest-check]
    }
}
