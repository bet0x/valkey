# The AOF rewrite of a multi-master node with forkless-policy prefer-forkless: no fork, and a base with the data and the
# multi-master state of the start of the rewrite. The new INCR file has each write after it, and only these writes.

tags {"aof external:skip"} {

set mmw_overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes replica-read-only no
    repl-diskless-sync-delay 0 rdbcompression no auto-aof-rewrite-percentage 0
    forkless-infrastructure-enabled yes forkless-policy prefer-forkless}

proc mmw_fill {r n} {
    for {set i 0} {$i < $n} {incr i} {
        $r set str:$i [string repeat y 600]
        $r incrby cnt:$i 5
        $r hset h:$i a 1 b 2 c 3
        $r hdel h:$i a
        $r rpush l:$i a b c
        $r lpop l:$i
        $r sadd s:$i a b c
        $r srem s:$i a
        $r zadd z:$i 1 a 2 b
        $r set gone:$i x
        $r del gone:$i
    }
}

# Writes that change each kind of key, that are not idempotent, and that add and delete keys.
proc mmw_write {r n tag} {
    for {set i 0} {$i < $n} {incr i} {
        $r incr cnt:$i
        $r append str:$i $tag
        $r hincrby h:$i b 1
        $r rpush l:$i $tag
        $r srem s:$i b
        $r zincrby z:$i 1 a
        $r set $tag:$i new
        if {$i % 3 == 0} {$r del str:$i}
    }
}

proc mmw_state {r} {
    list [$r dbsize] [$r debug digest] [status $r mm_digest] [status $r mvcc_key_clock_entries] [status $r mm_list_keys] \
        [status $r mm_ops_entries] [status $r mvcc_element_clocks]
}

proc mmw_dir {r} {
    return [file join [lindex [$r config get dir] 1] [lindex [$r config get appenddirname] 1]]
}

proc mmw_base {r} {
    return [file join [mmw_dir $r] [get_cur_base_aof_name [file join [mmw_dir $r] [lindex [$r config get appendfilename] 1].manifest]]]
}

# Start a rewrite and stop its scan of the multi-master state after count key clocks.
proc mmw_start {r count} {
    $r debug mm-snapshot pause clocks $count
    set rewrites [status $r mm_aof_forkless_rewrites]
    $r bgrewriteaof
    assert_equal [list 1 [expr {$rewrites + 1}]] [list [status $r aof_rewrite_in_progress] [status $r mm_aof_forkless_rewrites]]
}

proc mmw_end {r} {
    $r debug mm-snapshot resume
    $r config set rdb-key-save-delay 0
    wait_for_condition 300 50 {[status $r aof_rewrite_in_progress] == 0 && [status $r aof_rewrite_scheduled] == 0} else {fail "no end: [$r info persistence]"}
    assert_equal ok [status $r aof_last_bgrewrite_status]
}

proc mmw_crash {} {
    exec kill -9 [srv 0 pid]
    restart_server 0 true false
    r debug mm-gc-pause 1
}

# The names of the AUX fields of the multi-master state, the replication and the AOF in a base.
proc mmw_fields {file} {
    set fd [open $file rb]
    set buf [read $fd]
    close $fd
    return [lsort -unique [regexp -all -inline {(?:mm|mvcc|repl|rreplay|aof)-[a-z]+(?:-[a-z]+)*} $buf]]
}

start_server [list overrides $mmw_overrides] {
    r debug mm-gc-pause 1

    test {MM AOF rewrite: BGREWRITEAOF does not fork} {
        r set a 1
        r bgrewriteaof
        waitForBgrewriteaof r
        assert_equal {0 ok} [list [s total_forks] [s aof_last_bgrewrite_status]]
    }

    test {MM AOF rewrite: the base has the data and the state of a rewrite with fork} {
        mmw_fill r 200
        set forks [s total_forks]
        r config set forkless-policy require-fork
        r bgrewriteaof
        waitForBgrewriteaof r
        assert_equal [expr {$forks + 1}] [s total_forks]
        set dir [lindex [r config get dir] 1]
        file copy [mmw_base r] $dir/fork.rdb
        r config set forkless-policy prefer-forkless
        mmw_start r 0
        mmw_end r
        assert_equal [expr {$forks + 1}] [s total_forks]
        assert_equal 0 [s mm_snapshot_check_failures]
        file copy [mmw_base r] $dir/forkless.rdb
        assert_equal [mmw_fields $dir/fork.rdb] [mmw_fields $dir/forkless.rdb]
        assert {{aof-base} in [mmw_fields $dir/forkless.rdb]}
        assert_equal {} [glob -nocomplain $dir/temp-*]
        set state [mmw_state r]
        set seen {}
        foreach f {fork forkless} {
            set loaddir [tmpdir mm-aofrw]
            file mkdir $loaddir/appendonlydir
            file copy $dir/$f.rdb $loaddir/appendonlydir/appendonly.aof.1.base.rdb
            set fd [open $loaddir/appendonlydir/appendonly.aof.manifest w]
            puts $fd "file appendonly.aof.1.base.rdb seq 1 type b"
            close $fd
            start_server [list overrides [concat $mmw_overrides [list dir $loaddir]] keep_persistence true] {
                assert_equal OK [r debug mm-digest-check]
                lappend seen [mmw_state r]
            }
        }
        assert_equal [list $state $state] $seen
    }

    test {MM AOF rewrite: writes during the rewrite are in the AOF one time, after a crash too} {
        mmw_start r 50
        r debug mm-snapshot verify 0
        mmw_write r 60 scan
        r config set rdb-key-save-delay 3000
        r debug mm-snapshot resume
        wait_for_condition 100 10 {[r debug mm-snapshot status] eq {}} else {fail "the scan does not end"}
        assert_equal 1 [s aof_rewrite_in_progress]
        mmw_write r 200 keys
        mmw_end r
        mmw_write r 50 after
        set state [mmw_state r]
        mmw_crash
        assert_equal $state [mmw_state r]
        assert_equal OK [r debug mm-digest-check]
        assert_equal 8 [r get cnt:1]
    }

    foreach phase {scan keys complete renamed} {
        test "MM AOF rewrite: kill -9 in the phase $phase loses nothing" {
            set base [mmw_base r]
            mmw_start r 50
            mmw_write r 60 $phase
            if {$phase ne {scan}} {
                if {$phase eq {keys}} {r config set rdb-key-save-delay 5000}
                set lines [count_log_message 0 "created background thread to perform snapshot file close"]
                set state [mmw_state r]
                r debug mm-snapshot resume
                if {$phase eq {keys}} {
                    wait_for_condition 100 10 {[r debug mm-snapshot status] eq {}} else {fail "the scan does not end"}
                    mmw_write r 60 more
                } else {
                    while {[count_log_message 0 "created background thread to perform snapshot file close"] == $lines} {after 1}
                    after 50
                }
            }
            if {$phase in {scan keys}} {
                set state [mmw_state r]
                assert_equal 1 [s aof_rewrite_in_progress]
            }
            set pid [srv 0 pid]
            exec kill -9 $pid
            if {$phase eq {renamed}} {
                regexp {(.*\.)(\d+)(\.base\.rdb)$} $base -> head seq tail
                file rename [file join [file dirname [file dirname $base]] temp-rewriteaof-bg-$pid.aof] $head[expr {$seq + 1}]$tail
            }
            restart_server 0 true false
            r debug mm-gc-pause 1
            assert_equal $base [mmw_base r]
            assert_equal $state [mmw_state r]
            mmw_start r 0
            mmw_end r
            assert {$base ne [mmw_base r]}
            mmw_crash
            assert_equal $state [mmw_state r]
        }
    }

    test {MM AOF rewrite: one place for a save and a rewrite} {
        mmw_start r 10
        assert_error {*already in progress*} {r bgrewriteaof}
        assert_error {*Another child process is active*} {r bgsave}
        assert_error {*not in progress*} {r bgsave cancel}
        assert_equal {0 none} [list [s rdb_bgsave_in_progress] [s rdb_current_bgsave_type]]
        set saves [s rdb_saves]
        assert_match {*scheduled*} [r bgsave schedule]
        assert_equal OK [r save]
        assert_equal 1 [s aof_rewrite_in_progress]
        mmw_end r
        wait_for_condition 100 100 {[s rdb_saves] == $saves + 2 && [s rdb_bgsave_in_progress] == 0} else {fail "no scheduled save"}
        assert_equal {forkless ok} [list [s rdb_last_bgsave_type] [s rdb_last_bgsave_status]]
        r debug mm-snapshot pause clocks 10
        r bgsave
        assert_match {*scheduled*} [r bgrewriteaof]
        assert_equal 0 [s aof_rewrite_in_progress]
        set rewrites [s mm_aof_forkless_rewrites]
        r debug mm-snapshot resume
        wait_for_condition 100 100 {[s mm_aof_forkless_rewrites] == $rewrites + 1} else {fail "no scheduled rewrite"}
        mmw_end r
    }

    test {MM AOF rewrite: the first rewrite after appendonly yes, and appendonly no during a rewrite} {
        r config set appendonly no
        r set only:memory 1
        r debug mm-snapshot pause clocks 10
        r config set appendonly yes
        assert_equal 1 [s aof_rewrite_in_progress]
        assert_error {*Errors trying to SHUTDOWN*} {r shutdown}
        assert_equal 1 [s aof_rewrite_in_progress]
        r config set appendonly no
        assert_equal 0 [s aof_rewrite_in_progress]
        r config set appendonly yes
        wait_for_condition 50 100 {[s aof_rewrite_in_progress] == 1} else {fail "no new rewrite: [r info persistence]"}
        mmw_write r 60 first
        mmw_end r
        mmw_write r 60 first2
        set state [mmw_state r]
        mmw_crash
        assert_equal $state [mmw_state r]
        assert_equal 1 [r get only:memory]
        assert_equal {} [glob -nocomplain [mmw_dir r]/temp-*]
    }

    test {MM AOF rewrite: a rewrite that a flush stops starts again, and after two stops it uses fork} {
        mmw_end r
        set rewrites [s mm_aof_forkless_rewrites]
        set forks [s total_forks]
        set failures [s aof_rewrites_consecutive_failures]
        mmw_start r 0
        r select 10
        r set other 1
        r flushdb
        r select 9
        r flushall
        mmw_fill r 20
        wait_for_condition 100 100 {[s mm_aof_forkless_rewrites] == $rewrites + 2} else {fail "the rewrite does not start again"}
        r flushall
        mmw_fill r 20
        wait_for_condition 100 100 {[s total_forks] == $forks + 1} else {fail "no fork"}
        mmw_end r
        assert_equal $failures [s aof_rewrites_consecutive_failures]
        assert_equal 0 [s rdb_bgsave_in_progress]
        set state [mmw_state r]
        mmw_crash
        assert_equal $state [mmw_state r]
        mmw_start r 0
        mmw_end r
    }

    test {MM AOF rewrite: after a check of the state that fails the next rewrite uses fork} {
        set base [mmw_base r]
        set forks [s total_forks]
        set saves [s rdb_saves]
        r debug mm-snapshot drop-hook all
        mmw_start r 0
        r set dropped 1
        r del str:1
        r debug mm-snapshot resume
        wait_for_condition 100 100 {[s mm_snapshot_check_failures] == 1 && [s total_forks] == $forks + 1} else {fail "no fork: [r info multimaster]"}
        r debug mm-snapshot drop-hook none
        mmw_end r
        assert_equal $saves [s rdb_saves]
        assert {$base ne [mmw_base r]}
        set state [mmw_state r]
        mmw_crash
        assert_equal $state [mmw_state r]
        mmw_start r 0
        mmw_end r
    }

    test {MM AOF rewrite: a base of commands uses fork, an automatic rewrite does not} {
        set forks [s total_forks]
        set rewrites [s mm_aof_forkless_rewrites]
        r config set aof-use-rdb-preamble no
        r bgrewriteaof
        waitForBgrewriteaof r
        assert_equal [list [expr {$forks + 1}] $rewrites] [list [s total_forks] [s mm_aof_forkless_rewrites]]
        r config set aof-use-rdb-preamble yes
        r config set auto-aof-rewrite-min-size 100kb
        r config set auto-aof-rewrite-percentage 50
        for {set i 0} {$i < 200} {incr i} {r set big:$i [string repeat z 2000]}
        wait_for_condition 100 100 {[s mm_aof_forkless_rewrites] > $rewrites} else {fail "no automatic rewrite"}
        r config set auto-aof-rewrite-percentage 0
        mmw_end r
        assert_equal [expr {$forks + 1}] [s total_forks]
    }
}

start_server [list overrides $mmw_overrides] {
start_server [list overrides $mmw_overrides] {
    set A [srv -1 client]
    set B [srv 0 client]

    test {MM AOF rewrite: a merge does not stop the rewrite, and the rewrite after it has the merged keys} {
        mmw_fill $A 100
        mmw_fill $B 100
        mmw_write $A 100 a
        mmw_write $B 100 b
        set rewrites [status $B mm_aof_forkless_rewrites]
        set forks [status $B total_forks]
        mmw_start $B 10
        $B replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $B master_link_status] eq {up}} else {fail "no merge"}
        assert_equal {1 1} [list [status $B aof_rewrite_in_progress] [status $B aof_rewrite_scheduled]]
        mmw_end $B
        assert_equal [list [expr {$rewrites + 2}] $forks] [list [status $B mm_aof_forkless_rewrites] [status $B total_forks]]
        $A replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up} && [$A debug digest] eq [$B debug digest] && [status $A mm_digest] eq [status $B mm_digest]} else {
            fail "the nodes differ"
        }
        mmw_end $A
    }

    test {MM AOF rewrite: under writes of two nodes, a crash of the node loses nothing} {
        $B config set rdb-key-save-delay 300
        $B debug mm-snapshot pause clocks 50
        $B bgrewriteaof
        for {set round 0} {$round < 3} {incr round} {
            mmw_write $A 100 ra$round
            if {$round == 1} {$B debug mm-snapshot resume}
            mmw_write $B 100 rb$round
        }
        mmw_end $B
        mmw_write $A 100 last
        wait_for_condition 100 100 {[$A debug digest] eq [$B debug digest] && [status $A mm_digest] eq [status $B mm_digest]} else {fail "the nodes differ"}
        set state [list [$B dbsize] [$B debug digest] [status $B mm_digest]]
        $B config rewrite
        $B config set masterauth ""
        exec kill -9 [srv 0 pid]
        exec kill -STOP [srv -1 pid]
        restart_server 0 true false
        set B [srv 0 client]
        set loaded [list [$B dbsize] [$B debug digest] [status $B mm_digest]]
        exec kill -CONT [srv -1 pid]
        assert_equal $state $loaded
        wait_for_condition 200 100 {[status $B master_link_status] eq {up} && [status $A master_link_status] eq {up} && [$A debug digest] eq [$B debug digest]} else {fail "the nodes differ after the restart"}
    }

    test {MM AOF rewrite: a FLUSHALL of a peer stops the rewrite, and it starts again} {
        mmw_end $B
        set rewrites [status $B mm_aof_forkless_rewrites]
        mmw_start $B 0
        $A flushall
        $A set after 1
        wait_for_condition 100 100 {[status $B mm_aof_forkless_rewrites] == $rewrites + 2} else {fail "the rewrite does not start again: [$B info persistence]"}
        mmw_end $B
        assert_equal 0 [status $B rdb_bgsave_in_progress]
        assert_equal {1 1} [list [$B dbsize] [$B get after]]
    }
}
}

start_server [list overrides [concat $mmw_overrides {rdbchecksum no aof-integrity-check yes}]] {
    test {MM AOF rewrite: with aof-integrity-check and without rdbchecksum the base has a checksum} {
        r debug mm-gc-pause 1
        mmw_fill r 50
        mmw_start r 10
        mmw_write r 50 integrity
        mmw_end r
        assert_equal 0 [s total_forks]
        set state [mmw_state r]
        mmw_crash
        assert_equal $state [mmw_state r]
        set fd [open [mmw_base r] rb]
        seek $fd -8 end
        assert {[read $fd] ne [string repeat \x00 8]}
        close $fd
    }
}

# Start a rewrite and return when its base is in place and the write of its manifest runs, with DEBUG MM-AOF-MANIFEST args.
proc mmw_manifest {r args} {
    mmw_start $r 0
    $r debug mm-aof-manifest {*}$args
    set lines [count_log_message 0 "Successfully renamed the temporary AOF base file"]
    $r debug mm-snapshot resume
    wait_for_condition 500 10 {[count_log_message 0 "Successfully renamed the temporary AOF base file"] > $lines} else {fail "no new base"}
}

proc mmw_bases {r} {
    return [llength [glob [mmw_dir $r]/*.base.*]]
}

start_server [list overrides $mmw_overrides] {
    r debug mm-gc-pause 1

    test {MM AOF rewrite: the event loop does not wait for the manifest of the new base, and the old files stay until it is on disk} {
        mmw_fill r 50
        set base [mmw_base r]
        mmw_manifest r 3000 0 0
        set start [clock milliseconds]
        mmw_write r 50 open
        assert_error "*already in progress*" {r bgrewriteaof}
        assert_equal {1 0} [list [s aof_rewrite_in_progress] [catch {file size $base}]]
        assert_lessthan [expr {[clock milliseconds] - $start}] 2000
        assert_equal $base [mmw_base r]
        r debug mm-aof-manifest 0 0 0
        waitForBgrewriteaof r
        assert_equal {ok 1} [list [s aof_last_bgrewrite_status] [mmw_bases r]]
        assert {$base ne [mmw_base r]}
    }

    test {MM AOF rewrite: appendonly no, DEBUG LOADAOF and a shutdown wait for the manifest of the new base} {
        foreach op {off load shutdown} {
            set base [mmw_base r]
            mmw_manifest r 1000 0 0
            mmw_write r 50 $op
            set state [mmw_state r]
            switch $op {
                off {r config set appendonly no}
                load {r debug loadaof}
                shutdown {restart_server 0 true false}
            }
            r debug mm-gc-pause 1
            assert_equal [list $state 0 1] [list [mmw_state r] [s aof_rewrite_in_progress] [mmw_bases r]]
            assert {$base ne [mmw_base r]}
            r debug mm-aof-manifest 0 0 0
            r config set appendonly yes
            waitForBgrewriteaof r
        }
    }

    test {MM AOF rewrite: an error of the fsync of the AOF directory keeps the files of both manifests, and the next rewrite removes them} {
        mmw_manifest r 0 0 1
        waitForBgrewriteaof r
        assert_equal {err 2} [list [s aof_last_bgrewrite_status] [mmw_bases r]]
        mmw_write r 50 error
        r debug mm-aof-manifest 0 0 0
        r bgrewriteaof
        waitForBgrewriteaof r
        assert_equal {ok 1} [list [s aof_last_bgrewrite_status] [mmw_bases r]]
    }

    foreach {step delay} {{before the rename} {20000 0 0} {before the fsync of the directory} {0 20000 0}} {
        test "MM AOF rewrite: kill -9 in the write of the manifest of the new base, $step, loses nothing" {
            set base [mmw_base r]
            mmw_manifest r {*}$delay
            mmw_write r 50 crash
            set state [mmw_state r]
            assert_equal {1 2} [list [s aof_rewrite_in_progress] [mmw_bases r]]
            assert_equal [expr {$step eq {before the rename}}] [expr {$base eq [mmw_base r]}]
            mmw_crash
            assert_equal $state [mmw_state r]
            r bgrewriteaof
            waitForBgrewriteaof r
            assert_equal {ok 1} [list [s aof_last_bgrewrite_status] [mmw_bases r]]
        }
    }
}

# A multi-master node keeps its data in a full sync. After multi-master no, a full sync replaces the data: the old
# rewrite must not leave its files in the AOF.
start_server [list overrides $mmw_overrides] {
    start_server [list overrides $mmw_overrides] {
        test {MM AOF rewrite: a full sync that replaces the data waits for the manifest of the new base} {
            mmw_fill r 50
            [srv -1 client] set peer 1
            mmw_manifest r 3000 0 0
            r config set multi-master no active-replica no
            r replicaof [srv -1 host] [srv -1 port]
            assert_equal 1 [s aof_rewrite_in_progress]
            wait_for_condition 200 50 {[s master_link_status] eq {up}} else {fail "no full sync"}
            r debug mm-aof-manifest 0 0 0
            waitForBgrewriteaof r
            wait_for_condition 100 50 {[s aof_rewrite_scheduled] == 0 && [mmw_bases r] == 1} else {fail "old files stay"}
            assert_equal {1 1} [list [r dbsize] [r get peer]]
            assert_equal ok [s aof_last_bgrewrite_status]
            r debug loadaof
            assert_equal {1 1} [list [r dbsize] [r get peer]]
        }
    }
}

# The merged keys are not in the AOF before the rewrite after the merge. The first rewrite fails (its child is killed), and
# then no rewrite can start: a directory has the name of the next INCR file.
start_server [list overrides [concat $mmw_overrides {forkless-policy require-fork}]] {
    start_server [list overrides $mmw_overrides] {
        test {MM AOF rewrite: after a merge the rewrite starts again until one succeeds, and a crash does not lose the merged keys} {
            set peer [srv -1 client]
            for {set i 0} {$i < 100} {incr i} {$peer set merged:$i $i}
            r set own 1
            r config set forkless-policy require-fork rdb-key-save-delay 10000000
            file mkdir [mmw_dir r]/appendonly.aof.3.incr.aof
            r replicaof [srv -1 host] [srv -1 port]
            wait_for_condition 200 50 {[s aof_rewrite_in_progress] == 1 && [r dbsize] == 101} else {fail "no rewrite after the merge"}
            set child [get_child_pid 0]
            r config set rdb-key-save-delay 0
            exec kill -9 $child
            wait_for_condition 200 50 {[s aof_rewrites_consecutive_failures] == 3} else {fail "the rewrite does not start again: [r info persistence]"}
            after 1000
            assert_equal {3 1 err} [list [s aof_rewrites_consecutive_failures] [s aof_rewrite_scheduled] [s aof_last_bgrewrite_status]]
            assert_morethan_equal [s mm_merge_not_in_aof_sec] 1
            r debug mm-aofrw-delay 32 1900
            after 300
            assert_morethan [s mm_aof_rewrite_retry_sec] 1800
            file delete [mmw_dir r]/appendonly.aof.3.incr.aof
            r bgrewriteaof
            waitForBgrewriteaof r
            assert_equal {ok -1} [list [s aof_last_bgrewrite_status] [s mm_merge_not_in_aof_sec]]
            pause_process [srv -1 pid]
            exec kill -9 [srv 0 pid]
            restart_server 0 true false
            assert_equal {101 99} [list [r dbsize] [r get merged:99]]
            resume_process [srv -1 pid]
        }
    }
}

# Reply blocking holds the replies until the rewrite after the merge succeeds. DEBUG MM-AOFRW-DELAY gives the limit a long
# delay that runs, and later the end of its delay.
start_server [list overrides $mmw_overrides] {
    start_server [list overrides [concat $mmw_overrides {bio-aof-offload-enabled yes}]] {
        test {MM AOF rewrite: while replies wait for the rewrite after a merge, the next try comes after 1 minute at most} {
            [srv -1 client] set merged 1
            r set own 1
            file mkdir [mmw_dir r]/appendonly.aof.2.incr.aof
            r replicaof [srv -1 host] [srv -1 port]
            wait_for_condition 200 50 {[s aof_rewrites_consecutive_failures] == 3 && [s mm_aof_rewrite_retry_sec] > 0} else {fail "no limit: [r info persistence]"}
            set reader [valkey_deferring_client]
            $reader get merged
            r debug mm-aofrw-delay 32 1900
            wait_for_condition 100 50 {[s mm_aof_rewrite_retry_sec] <= 60} else {fail "the delay stays [s mm_aof_rewrite_retry_sec] s"}
            r debug mm-aofrw-delay 32 0
            wait_for_condition 100 50 {[s aof_rewrites_consecutive_failures] == 4 && [s mm_aof_rewrite_retry_sec] > 0} else {fail "no next try"}
            assert_lessthan_equal [s mm_aof_rewrite_retry_sec] 60
            fconfigure [$reader channel] -blocking 0
            assert_equal {} [read [$reader channel]]
            fconfigure [$reader channel] -blocking 1
            file delete [mmw_dir r]/appendonly.aof.2.incr.aof
            r debug mm-aofrw-delay 1 0
            assert_equal 1 [$reader read]
            $reader close
            assert_equal {-1 0} [list [s mm_merge_not_in_aof_sec] [s aof_rewrites_consecutive_failures]]
        }
    }
}

start_server {overrides {save {} appendonly yes forkless-infrastructure-enabled yes forkless-policy prefer-forkless}} {
    test {MM AOF rewrite: with multi-master no the rewrite uses fork} {
        r set a 1
        r bgrewriteaof
        waitForBgrewriteaof r
        assert_equal 1 [s total_forks]
        assert_equal ok [s aof_last_bgrewrite_status]
    }
}


start_cluster 2 0 [list tags {external:skip cluster} overrides $mmw_overrides] {
    foreach {op slot} {bgrewriteaof 100 bgsave 101} {
        test "MM AOF rewrite: a slot export waits for the end of a $op without fork" {
            for {set t 0} {[R 0 cluster keyslot "{$t}"] != $slot} {incr t} {}
            set key "k{$t}"
            R 0 set $key v
            R 0 debug mm-snapshot pause clocks 0
            wait_for_condition 100 50 {![catch {R 0 $op}]} else {fail "the child of the last export does not end"}
            R 0 cluster migrateslots slotsrange $slot $slot node [R 1 cluster myid]
            wait_for_condition 100 50 {[dict get [lindex [R 0 cluster getslotmigrations] 0] state] in {waiting-to-snapshot failed}} else {
                fail "the export does not start: [R 0 cluster getslotmigrations]"
            }
            after 300
            assert_equal waiting-to-snapshot [dict get [lindex [R 0 cluster getslotmigrations] 0] state]
            R 0 debug mm-snapshot resume
            wait_for_condition 200 50 {[dict get [lindex [R 0 cluster getslotmigrations] 0] state] eq {success}} else {
                fail "the export did not end: [R 0 cluster getslotmigrations]"
            }
            wait_for_condition 100 50 {![catch {R 1 get $key} v] && $v eq {v}} else {fail "the key did not move"}
            # The drop of the state of the slot stops a running save, which starts again later: an export can run in between.
            wait_for_log_messages 0 [list "*dropping the MVCC state of 1 slots*($slot-$slot)*"] 0 100 50
        }
    }
}
}
