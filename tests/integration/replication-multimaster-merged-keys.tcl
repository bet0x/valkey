# The keys that a merge changed go to the plain replicas in the replication stream (MVCCSTATE MERGED). S is a multi-master node,
# R a plain replica of S with an AOF, Q a replica of R. A write on R or Q itself makes the data different, as a merge of S does:
# it is in no stream. DEBUG MM-MERGED-FEED then sends the keys of S as at the end of a merge.

proc mk_same {nodes} {
    expr {[llength [lsort -unique [lmap n $nodes {$n debug digest}]]] == 1}
}

proc mk_wait_same {nodes} {
    wait_for_condition 100 100 {[mk_same $nodes]} else {fail "different data: [lmap n $nodes {lsort [$n keys *]}]"}
}

# Each type, a key with a TTL and hash fields with a TTL.
proc mk_fill {n v} {
    $n set string $v
    $n set ttl $v px 10000000
    $n rpush list a b $v
    $n hset hash f1 $v f2 $v
    $n hpexpire hash 10000000 fields 1 f1
    $n sadd set a $v
    $n zadd zset 1 a 2 $v
    $n xadd stream 1-1 f $v
    $n xgroup create stream group 0
    $n set counter 5
    $n incrby counter 3
}

tags {"repl external:skip"} {
start_server {overrides {save {} active-replica yes multi-master yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync always replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} replica-read-only no repl-diskless-sync-delay 0}} {
    lassign [list [srv -2 client] [srv -1 client] [srv 0 client]] S R Q
    set keys {string ttl list hash set zset stream counter gone}

    test "MM merged keys: a plain replica and its replica get the keys and the new replication ID in the stream" {
        $R replicaof [srv -2 host] [srv -2 port]
        wait_for_sync $R
        $Q replicaof [srv -1 host] [srv -1 port]
        wait_for_sync $Q
        mk_fill $S v
        $S set other 1
        mk_wait_same [list $S $R $Q]
        foreach n [list $R $Q] {
            $n flushall
            $n set gone x
            $n lpush list wrong
        }
        $R set other 1
        $Q set other 1
        assert {![mk_same [list $S $R]]}
        set full [list [status $S sync_full] [status $R sync_full]]
        set id [status $S master_replid]
        wait_for_condition 50 100 {[string match "*mm_merged*" [$S info multimaster]]} else {fail "no mm_merged fields"}
        after 1500
        $S debug mm-merged-feed {*}$keys
        mk_wait_same [list $S $R $Q]
        assert {[status $S master_replid] ne $id}
        foreach n [list $R $Q] {
            assert_equal [status $S master_replid] [status $n master_replid]
            assert_equal 0 [$n exists gone]
            assert_equal 1 [llength [$n xinfo groups stream]]
            assert_range [$n pttl ttl] 1 10000000
            assert_range [lindex [$n hpttl hash fields 1 f1] 0] 1 10000000
            assert_equal 9 [status $n mm_merged_applied]
        }
        # The state came too: the same frames apply after it.
        $S hdel hash f2
        $S incrby counter 1
        $S rpush list c
        $S sadd set c
        mk_wait_same [list $S $R $Q]
        foreach n [list $R $Q] {assert_equal [status $S mm_digest] [status $n mm_digest]}
        assert_equal $full [list [status $S sync_full] [status $R sync_full]]
    }

    test "MM merged keys: the AOF of the replica has the keys" {
        assert_equal OK [$R debug loadaof]
        assert {[mk_same [list $S $R]]}
        mk_wait_same [list $S $R $Q]
    }

    # An eviction in a merge can remove the state of a key: only the floor of its slot then refuses an older write. S gets the floor
    # from its AOF.
    test "MM merged keys: the replica gets the floors of the evicted keys" {
        $S config set appendonly yes
        waitForBgrewriteaof $S
        set floor [binary format SW 7 [expr {[clock microseconds] - 1000000}]]
        set fd [open [get_last_incr_aof_path $S] ab]
        puts -nonewline $fd "*3\r\n\$9\r\nMVCCSTATE\r\n\$10\r\nEVICTFLOOR\r\n\$10\r\n$floor\r\n"
        close $fd
        $S debug loadaof
        $S config set appendonly no
        mk_wait_same [list $S $R $Q]
        set feeds [status $R mm_merged_applied]
        assert_equal 0 [string match "*EVICTFLOOR*" [read_binary_file [get_last_incr_aof_path $R]]]
        $S debug mm-merged-feed string
        wait_for_condition 50 100 {[status $R mm_merged_applied] == $feeds + 1} else {fail "R did not get the record"}
        mk_wait_same [list $S $R $Q]
        assert_match "*EVICTFLOOR*$floor*" [read_binary_file [get_last_incr_aof_path $R]]
    }

    test "MM merged keys: a replica that was away for two such commands continues the stream" {
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the link is down"}
        after 1500
        set full [status $S sync_full]
        set part [status $S sync_partial_ok]
        set pid [srv -1 pid]
        pause_process $pid
        $S client kill type replica
        foreach v {v2 v3} {
            $S set string $v
            $S debug mm-merged-feed string list
        }
        resume_process $pid
        mk_wait_same [list $S $R $Q]
        assert_equal v3 [$R get string]
        assert_equal [status $S master_replid] [status $R master_replid]
        assert_equal $full [status $S sync_full]
        assert_equal [expr {$part + 1}] [status $S sync_partial_ok]
    }

    test "MM merged keys: a replica that does not know them gets a full sync, and its primary keeps its link" {
        set full [list [status $S sync_full] [status $R sync_full]]
        $Q debug mm-merged-capa 0
        after 2500
        $S debug mm-merged-feed string
        wait_for_condition 100 100 {[status $R sync_full] == [lindex $full 1] + 1 && [status $Q master_link_status] eq {up}} else {fail "no full sync of Q"}
        mk_wait_same [list $S $R $Q]
        assert_equal [lindex $full 0] [status $S sync_full]
        $R debug mm-merged-capa 0
        after 2500
        $S debug mm-merged-feed string
        wait_for_condition 100 100 {[status $S sync_full] == [lindex $full 0] + 1 && [status $R master_link_status] eq {up}} else {fail "no full sync of R"}
        mk_wait_same [list $S $R $Q]
    }

    test "MM merged keys: a replica that does not know them and comes back from before them gets a full sync" {
        wait_for_condition 100 100 {[status $Q master_link_status] eq {up}} else {fail "the link is down"}
        $R debug mm-merged-capa 1
        after 1500
        set full [status $R sync_full]
        set pid [srv 0 pid]
        pause_process $pid
        $R client kill type replica
        $S debug mm-merged-feed string
        wait_for_ofs_sync $S $R
        resume_process $pid
        wait_for_condition 100 100 {[status $R sync_full] == $full + 1 && [status $Q master_link_status] eq {up}} else {fail "no full sync of Q"}
        mk_wait_same [list $S $R $Q]
        $Q debug mm-merged-capa 1
    }
}
}
}
# The same with real merges: S merges from P, and R is a plain replica of S. The merge gives the changed keys to R in the stream,
# and R does no full sync. A merge that cannot go into the stream gives R a full sync, as before.
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {} appendonly yes appendfsync always repl-diskless-sync-delay 0}} {
    lassign [list [srv -2 client] [srv -1 client] [srv 0 client]] S P R
    set saddr [list [srv -2 host] [srv -2 port]]
    set paddr [list [srv -1 host] [srv -1 port]]

    # Cut S from P (it stops the full syncs of S), run code, then merge P into S.
    proc mk_merge {S P paddr code} {
        if {[status $S role] eq {slave}} {$S replicaof no one}
        uplevel 1 $code
        set key end:[clock microseconds]
        $P set $key v
        set before [status $S mm_merge_replid_changes]
        $S replicaof {*}$paddr
        wait_for_condition 200 50 {[$S get $key] eq {v} && [status $S master_link_status] eq {up} && [status $S mm_merge_in_progress] == 0 &&
                                   [status $S mm_merge_replid_changes] > $before} else {
            fail "S did not merge from P"
        }
    }

    # The number of full syncs that R did. S also counts the merge sessions of P.
    proc mk_full {} {count_log_message 0 "Full resync from primary"}

    proc mk_equal {S R} {
        wait_for_condition 100 100 {[$S debug digest] eq [$R debug digest] && [status $S mm_digest] eq [status $R mm_digest] &&
                                    [status $S master_replid] eq [status $R master_replid]} else {
            fail "S [$S debug digest] [status $S mm_digest] [lsort [$S keys *]], R [$R debug digest] [status $R mm_digest] [lsort [$R keys *]]"
        }
    }

    test "MM merged keys: a merge gives its changes to an online plain replica without a full sync" {
        for {set i 0} {$i < 300} {incr i} {$S set own:$i v}
        mk_fill $S s
        $S mset gone 1 both 1
        $S sadd rem a b c
        $S hset hrem a 1 b 2
        $S rpush lrem a b c
        $S select 1
        $S set flushed 1
        $S select 9
        $P replicaof {*}$saddr
        wait_for_sync $P
        $R replicaof {*}$saddr
        wait_for_sync $R
        wait_for_condition 100 50 {[$P debug digest] eq [$S debug digest]} else {fail "P did not get the data of S"}
        $P replicaof no one
        after 1500
        set full [mk_full]
        set feeds [status $S mm_merged_feeds]
        mk_merge $S $P $paddr {
            $P set string p
            $P rpush list p
            $P hset hash f2 p f3 p
            $P sadd set p
            $P zadd zset 5 a 3 p
            $P xadd stream 2-1 f p
            $P xgroup create stream group2 0
            $P incrby counter 100
            $P rename set set2
            $S set both s
            $P set both p
            $P del gone
            $P srem rem a
            $S sadd rem d
            $P hdel hrem a
            $S hset hrem c 3
            $P lrem lrem 1 a
            $S rpush lrem s
            $S incrby counter 10
            $P persist ttl
            $P select 1
            $P flushdb
            $P set after 1
            $P select 9
            $P function load replace {#!lua name=mklib
                server.register_function{function_name='mkf', callback=function() return 1 end, flags={'no-writes'}}}
        }
        mk_equal $S $R
        assert_equal $full [mk_full]
        assert_equal [expr {$feeds + 1}] [status $S mm_merged_feeds]
        assert_equal 0 [status $S mm_merged_fallbacks]
        assert_morethan [status $R mm_merged_applied] 0
        assert_equal 0 [$R exists gone]
        assert_equal {b c d} [lsort [$R smembers rem]]
        assert_equal -1 [$R pttl ttl]
        assert_equal 1 [$R fcall mkf 0]
        $R select 1
        assert_equal {0 1} [list [$R exists flushed] [$R exists after]]
        $R select 9
    }

    test "MM merged keys: the frames after the merge apply on the replica, and its AOF has the merged data" {
        $P sadd rem e
        $P hincrby hrem c 4
        $S incrby counter 1
        $P rpush lrem p
        $S del string
        mk_equal $S $R
        waitForBgrewriteaof $R
        $R debug loadaof
        assert_equal [$S debug digest] [$R debug digest]
        assert_equal [status $S mm_digest] [status $R mm_digest]
        assert_equal $full [mk_full]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the link is down"}
    }

    test "MM merged keys: a replica that was away for two merges continues the stream" {
        after 1500
        set part [status $S sync_partial_ok]
        set pid [srv 0 pid]
        pause_process $pid
        $S client kill type replica
        foreach i {1 2} {mk_merge $S $P $paddr {$P set away $i; $P sadd rem away$i}}
        resume_process $pid
        mk_equal $S $R
        assert_equal 2 [$R get away]
        assert_equal $full [mk_full]
    }

    test "MM merged keys: a full sync that runs during a merge is the only one" {
        $S replicaof no one
        $R replicaof no one
        $R flushall
        $S config set rdb-key-save-delay 20000
        $R replicaof {*}$saddr
        wait_for_condition 100 50 {[status $S rdb_bgsave_in_progress] == 1} else {fail "S did not start the full sync"}
        set full [mk_full]
        set feeds [status $S mm_merged_feeds]
        mk_merge $S $P $paddr {$P set sync 1; $P del both}
        assert_equal 1 [status $S rdb_bgsave_in_progress]
        $S config set rdb-key-save-delay 0
        mk_equal $S $R
        assert_equal {1 0} [list [$R get sync] [$R exists both]]
        assert_equal $full [mk_full]
        assert_equal [expr {$feeds + 1}] [status $S mm_merged_feeds]
    }

    # A merge undoes the partial writes of each key and applies them again, and it compares each list. Without a change, the plain
    # replica does not get these keys again.
    test "MM merged keys: a merge sends only the keys that it changed" {
        after 1500
        mk_merge $S $P $paddr {
            $P incrby same:counter 2
            $P append same:string x
            $P rpush same:list a b
            $P pfadd same:hll a b
            $P hincrby same:hash f 1
            $P zincrby same:zset 1 a
        }
        mk_equal $S $R
        set full [mk_full]
        # The GC takes the writes out of the logs, and the next merge gets that change. mk_merge writes one key itself.
        foreach n [list $S $P] {
            wait_for_condition 100 100 {[status $n mm_ops_entries] == 0} else {fail "[status $n mm_ops_entries] entries in the logs"}
        }
        mk_merge $S $P $paddr {}
        mk_equal $S $R
        after 1500
        $S incrby own:counter 2
        $S append own:string x
        $S rpush own:list a b
        $S pfadd own:hll a b
        $S hincrby own:hash f 1
        $S zincrby own:zset 1 a
        set applied [status $R mm_merged_applied]
        mk_merge $S $P $paddr {$P set one 1}
        mk_equal $S $R
        assert_equal $full [mk_full]
        assert_equal [expr {$applied + 2}] [status $R mm_merged_applied]
    }

    # The undo of the only write of a key removes the key with its TTL, and the log and the value are the same after the merge.
    test "MM merged keys: the replica has the TTL that a key has after the merge" {
        after 1500
        set full [mk_full]
        $S zadd refilled 1 a
        $S pexpire refilled 10000000
        $S zrem refilled a
        $S zincrby refilled 2 b
        mk_merge $S $P $paddr {}
        mk_equal $S $R
        assert_equal [expr {[$S pttl refilled] > 0}] [expr {[$R pttl refilled] > 0}]
        assert_equal $full [mk_full]
    }

    test "MM merged keys: a merge above the limit, or a replica of an older version, gives a full sync" {
        after 1500
        set full [mk_full]
        set feeds [status $S mm_merged_feeds]
        $S config set repl-backlog-size 65536
        mk_merge $S $P $paddr {$P set large [string repeat [randstring 100 100 alpha] 500]}
        mk_equal $S $R
        assert_equal [expr {$full + 1}] [mk_full]
        assert_equal $feeds [status $S mm_merged_feeds]
        assert_equal 1 [status $S mm_merged_fallbacks]
        # The fixed limit of 10 MB applies with a larger backlog too, also to a value that is small in the stream.
        $S config set repl-backlog-size 100mb
        after 2500
        mk_merge $S $P $paddr {$P setrange zeros 12000000 x}
        mk_equal $S $R
        assert_equal [expr {$full + 2}] [mk_full]
        assert_equal 2 [status $S mm_merged_fallbacks]
        $S config set repl-backlog-size 1mb
        $R debug mm-merged-capa 0
        after 2500
        set applied [status $R mm_merged_applied]
        mk_merge $S $P $paddr {$P set old 1}
        mk_equal $S $R
        assert_equal [expr {$full + 3}] [mk_full]
        assert_equal $applied [status $R mm_merged_applied]
        $R debug mm-merged-capa 1
    }

    # The keys of one merge are one MULTI in the AOF of R. An AOF that ends in the middle gives R none of them. R has no position
    # in the stream then, so it does a full sync.
    test "MM merged keys: a crash of the replica in the middle of the merged keys in its AOF leaves none of them" {
        after 2500
        set full [mk_full]
        mk_merge $S $P $paddr {for {set i 0} {$i < 50} {incr i} {$P set own:$i crash}}
        mk_equal $S $R
        assert_equal $full [mk_full]
        set aof [get_last_incr_aof_path $R]
        exec kill -SIGKILL [srv 0 pid]
        wait_for_condition 50 100 {![process_is_alive [srv 0 pid]]} else {fail "R did not stop"}
        set data [read_binary_file $aof]
        set last [string last RESTORE $data]
        set first [string first RESTORE $data [string last MULTI $data $last]]
        assert_morethan $last [expr {$first + 1000}]
        exec truncate -s [expr {($first + $last) / 2}] $aof
        restart_server 0 true false
        set R [srv 0 client]
        set values {}
        for {set i 0} {$i < 50} {incr i} {lappend values [$R get own:$i]}
        assert_equal v [lsort -unique $values]
        $R replicaof {*}$saddr
        mk_equal $S $R
        assert_equal crash [$R get own:49]
        assert_equal [expr {$full + 1}] [mk_full]
    }

    test "MM merged keys: a replica that becomes a multi-master node after a merge has the state of the merged keys" {
        after 2500
        set full [mk_full]
        mk_merge $S $P $paddr {
            $P set promoted 1
            $P del away
            $P srem rem b
        }
        mk_equal $S $R
        assert_equal $full [mk_full]
        $R replicaof no one
        $R config set replica-read-only no
        $R config set active-replica yes
        $R config set multi-master yes
        $R sadd rem r
        $R replicaof {*}$paddr
        $P replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 200 50 {[$P sismember rem r] == 1 && [$R debug digest] eq [$P debug digest] && [$S debug digest] eq [$P debug digest]} else {
            fail "R has [lsort [$R smembers rem]], P has [lsort [$P smembers rem]]"
        }
        assert_equal {0 0 1} [list [$R exists away] [$R sismember rem b] [$R get promoted]]
    }
}
}
}
}
