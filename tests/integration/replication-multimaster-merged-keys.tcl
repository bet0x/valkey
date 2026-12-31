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
}
