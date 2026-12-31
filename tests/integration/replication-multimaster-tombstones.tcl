# The counters of the tombstones and of the element clocks (INFO mvcc_tombstones, mvcc_element_clocks and their bytes)
# and the memory limit mvcc-tombstone-max-memory. DEBUG MM-TOMBSTONE-CHECK counts the state again and compares it.

proc mmt_check {nodes} {
    foreach n $nodes {
        wait_for_condition 50 100 {[catch {$n debug mm-tombstone-check} err] == 0} else {fail $err}
    }
}

proc mmt_used {n} {
    expr {[status $n mvcc_tombstone_bytes] + [status $n mvcc_element_clock_bytes] + [status $n mvcc_element_record_bytes]}
}

# Wait until the replica b has the values of the primary a: it gets what the GC of the primary removed up to 250 ms later.
proc mmt_wait_replica {a b fields} {
    foreach f $fields {
        wait_for_condition 100 50 {[status $a $f] == [status $b $f]} else {fail "$f: primary [status $a $f], replica [status $b $f]"}
    }
}

# Keys of each type: deleted, deleted and made again, expired, and with deleted elements.
proc mmt_writes {n tag} {
    for {set i 0} {$i < 50} {incr i} {$n set $tag:k:$i v}
    for {set i 0} {$i < 20} {incr i} {$n del $tag:k:$i}
    for {set i 0} {$i < 5} {incr i} {$n set $tag:k:$i again}
    $n set $tag:exp v px 10
    $n sadd $tag:s a b c d
    $n srem $tag:s a b
    $n hset $tag:h f1 1 f2 2 f3 3
    $n hdel $tag:h f1
    $n zadd $tag:z 1 a 2 b
    $n zrem $tag:z a b
    $n rpush $tag:l a b c d
    $n lpop $tag:l
    $n lset $tag:l 0 x
    $n rename $tag:k:30 $tag:k:31
    $n set $tag:k:32 v2
    after 20
    $n get $tag:exp
}

set mmt_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0}

start_server [list tags {"repl external:skip"} overrides $mmt_overrides] {
start_server [list overrides $mmt_overrides] {
    set A [srv -1 client]
    set B [srv 0 client]
    set A_addr [list [srv -1 host] [srv -1 port]]

    test {MM tombstones: the counters are exact after deletes, writes, a flush and a reload} {
        assert_equal {0 0} [list [status $A mvcc_tombstones] [status $A mvcc_tombstone_bytes]]
        $A debug mm-gc-pause 1
        $B debug mm-gc-pause 1
        mmt_writes $A a
        mmt_check [list $A]
        # 15 keys, a:exp, a:z and the source of the RENAME.
        assert_equal 18 [status $A mvcc_tombstones]
        assert_morethan [status $A mvcc_tombstone_bytes] 0
        assert_morethan [status $A mvcc_element_clocks] 8
        $A select 3
        mmt_writes $A c
        $A select 9
        mmt_check [list $A]
        assert_equal 36 [status $A mvcc_tombstones]
        set before [list [status $A mvcc_tombstones] [status $A mvcc_tombstone_bytes] [status $A mvcc_element_clocks] [status $A mvcc_element_clock_bytes]]
        $A debug reload
        mmt_check [list $A]
        assert_equal $before [list [status $A mvcc_tombstones] [status $A mvcc_tombstone_bytes] [status $A mvcc_element_clocks] [status $A mvcc_element_clock_bytes]]
    }

    test {MM tombstones: the counters are exact after a merge into an empty node and into a node with data} {
        $B replicaof add {*}$A_addr
        wait_for_condition 100 100 {[status $B master_link_status] eq {up} && [status $B mm_merge_in_progress] == 0} else {
            fail "B did not sync from A"
        }
        assert_morethan [status $B mm_merge_bulk_loads] 0
        mmt_check [list $A $B]
        assert_equal [status $A mvcc_tombstones] [status $B mvcc_tombstones]
        assert_equal [status $A mvcc_tombstone_bytes] [status $B mvcc_tombstone_bytes]

        $B replicaof no one
        mmt_writes $B b
        mmt_writes $B a
        mmt_writes $A a
        $B debug mm-merge-cover-off 1
        $B debug mm-merge-per-key 1
        $A debug change-repl-id
        $B replicaof add {*}$A_addr
        wait_for_condition 100 100 {[status $B master_link_status] eq {up} && [status $B mm_merge_in_progress] == 0} else {
            fail "B did not sync from A again"
        }
        mmt_check [list $A $B]
    }

    test {MM tombstones: FLUSHDB and FLUSHALL remove only the tombstones of their databases} {
        set all [status $B mvcc_tombstones]
        $B select 3
        $B flushdb
        $B select 9
        mmt_check [list $B]
        assert_equal [expr {$all - 18}] [status $B mvcc_tombstones]
        $B flushall async
        mmt_check [list $B]
        assert_equal {0 0} [list [status $B mvcc_tombstones] [status $B mvcc_tombstone_bytes]]
    }
}
}

if {[mm_net_supported]} {
start_server [list tags {"repl external:skip"} overrides $mmt_overrides] {
start_server [list overrides $mmt_overrides] {
    set A [srv -1 client]
    set B [srv 0 client]
    set net [mm_net_setup {-1 0}]

    test {MM tombstones: with a peer down, mvcc-tombstone-max-memory removes the oldest tombstones and keeps the newest} {
        $A replicaof add {*}[mm_net_addr $net 1]
        $B replicaof add {*}[mm_net_addr $net 0]
        wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $B mm_mesh_closed] == 1} else {
            fail "the mesh did not close"
        }
        mm_net_cut $net {0} {1} reject
        wait_for_condition 100 100 {[status $A master_link_status] eq {down}} else {fail "the link is up"}
        $A eval {for i = 1, 5000 do redis.call('set', 'old:' .. i, 'v') redis.call('del', 'old:' .. i) end} 0
        $A eval {for i = 1, 5000 do redis.call('sadd', 'set', i) end redis.call('sadd', 'set', 'last')} 0
        $A eval {for i = 1, 5000 do redis.call('srem', 'set', i) end} 0
        after 5000
        $A eval {for i = 1, 1000 do redis.call('set', 'new:' .. i, 'v') redis.call('del', 'new:' .. i) end} 0
        set used [mmt_used $A]
        assert_equal 6000 [status $A mvcc_tombstones]
        assert_morethan_equal [status $A mvcc_element_clocks] 5001
        assert_equal 0 [status $A mvcc_tombstone_limit_cuts]
        assert_morethan $used 819200

        $A config set mvcc-tombstone-max-memory 400kb
        wait_for_condition 100 100 {[mmt_used $A] <= 409600} else {
            fail "[mmt_used $A] bytes, before $used, cuts [status $A mvcc_tombstone_limit_cuts]"
        }
        after 2500
        assert_equal 1000 [status $A mvcc_tombstones]
        assert_equal {last} [$A smembers set]
        assert_morethan [status $A mvcc_tombstone_limit_cuts] 0
        assert_morethan [status $A mvcc_tombstone_limit_cutoff] 0
        verify_log_message -1 "*more than mvcc-tombstone-max-memory (409600)*" 0
        mmt_check [list $A]
    }

    test {MM tombstones: the limit holds while the deletes continue} {
        for {set k 0} {$k < 10} {incr k} {
            $A eval {for i = 1, 1000 do redis.call('set', KEYS[1] .. i, 'v') redis.call('del', KEYS[1] .. i) end} 1 more:$k:
            after 700
        }
        # The state of the last 2 seconds stays, and a bucket has 2 seconds.
        wait_for_condition 100 100 {[mmt_used $A] <= 409600} else {fail "[mmt_used $A] bytes"}
        assert_morethan [status $A mvcc_tombstones] 0
        mmt_check [list $A]
    }

    # The number of the records is not fixed: the record of the key "set" uses 0 or 32 KB of their limit. The GC stops when
    # the state is below the limit, so the clocks of the last hashes can stay.
    test {MM tombstones: the records of the elements that the GC removed the clocks of use at most half of the limit} {
        for {set k 0} {$k < 30} {incr k} {
            $A eval {for i = 1, 20 do for f = 1, 50 do redis.call('hset', KEYS[1] .. i, f, 'v') end end} 1 hash:$k:
        }
        after 5000
        $A set tick v
        wait_for_condition 100 100 {[mmt_used $A] <= 409600 && [status $A mvcc_element_records_refused] > 0} else {
            fail "[mmt_used $A] bytes, refused [status $A mvcc_element_records_refused]"
        }
        assert_morethan [status $A mvcc_element_record_bytes] 150000
        assert_lessthan_equal [status $A mvcc_element_record_bytes] 204800
        assert_lessthan_equal [status $A mvcc_element_clocks] 2000
        assert_equal 50 [$A hlen hash:0:1]
        mmt_check [list $A]
    }

    mm_net_stop $net
}
}
}

start_server [list tags {"repl external:skip"} overrides $mmt_overrides] {
start_server {overrides {save {} mvcc-tombstone-max-memory 1kb}} {
    set A [srv -1 client]
    set B [srv 0 client]

    test {MM tombstones: a plain replica has the counters of its primary and removes only what its primary removes} {
        $A debug mm-gc-pause 1
        mmt_writes $A before
        $B replicaof [srv -1 host] [srv -1 port]
        wait_for_sync $B
        mmt_writes $A after
        wait_for_ofs_sync $A $B
        mmt_check [list $A $B]
        assert_equal 36 [status $B mvcc_tombstones]
        # The replica keeps an empty element entry with the tombstone of an expired key, so the bytes of the element
        # clocks are not equal.
        mmt_wait_replica $A $B {mvcc_tombstones mvcc_tombstone_bytes mvcc_element_clocks}
        # The limit of the replica itself does nothing.
        after 2500
        assert_equal 36 [status $B mvcc_tombstones]
        assert_equal 0 [status $B mvcc_tombstone_limit_cuts]

        $A config set mvcc-tombstone-max-memory 1kb
        $A debug mm-gc-pause 0
        wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0 && [status $B mvcc_tombstones] == 0} else {
            fail "tombstones: primary [status $A mvcc_tombstones], replica [status $B mvcc_tombstones]"
        }
        wait_for_ofs_sync $A $B
        mmt_check [list $A $B]
        mmt_wait_replica $A $B mvcc_element_clocks
        assert_equal 0 [status $B mvcc_tombstone_limit_cuts]
    }
}
}

start_server [list tags {"repl external:skip"} overrides [concat $mmt_overrides {mm-set-conflict add-wins}]] {
    set A [srv 0 client]

    test {MM tombstones: with add-wins the limit counts a removed set member at the clock of its remove} {
        $A eval {for i = 1, 3000 do redis.call('sadd', 'set', i) end redis.call('sadd', 'set', 'last')} 0
        after 5000
        $A eval {for i = 1, 3000 do redis.call('srem', 'set', i) end} 0
        assert_equal 3001 [status $A mvcc_element_clocks]
        mmt_check [list $A]
        after 5000
        $A config set mvcc-tombstone-max-memory 100kb
        wait_for_condition 150 100 {[mmt_used $A] <= 102400} else {fail "[mmt_used $A] bytes"}
        # One move of the cutoff is sufficient: the clock of the adds is not a step.
        assert_equal 1 [status $A mvcc_tombstone_limit_cuts]
        assert_equal {last} [$A smembers set]
        mmt_check [list $A]
    }
}

mm_start_two_clusters 1 1 1 0 {tags {"repl external:skip cluster"}} {
    test {MM tombstones: in cluster mode the limit holds on a primary and its replica while the peer cluster is down} {
        foreach n {0 1 2} {R $n config set mvcc-tombstone-max-age 0}
        set A [srv 0 client]
        set replica [srv -1 client]
        set pid [srv -2 pid]
        pause_process $pid
        $A eval {for i = 1, 3000 do redis.call('set', '{t}old:' .. i, 'v') redis.call('del', '{t}old:' .. i) end} 1 "{t}"
        after 5000
        $A eval {for i = 1, 500 do redis.call('set', '{t}new:' .. i, 'v') redis.call('del', '{t}new:' .. i) end} 1 "{t}"
        assert_equal 3500 [status $A mvcc_tombstones]
        assert_morethan [mmt_used $A] 102400
        $A config set mvcc-tombstone-max-memory 100kb
        wait_for_condition 100 100 {[mmt_used $A] <= 102400 && [mmt_used $replica] <= 102400} else {
            fail "primary [mmt_used $A] bytes, replica [mmt_used $replica] bytes"
        }
        assert_equal 500 [status $A mvcc_tombstones]
        assert_morethan [status $A mvcc_tombstone_limit_cuts] 0
        wait_for_ofs_sync $A $replica
        mmt_check [list $A $replica]
        assert_equal [status $A mvcc_tombstones] [status $replica mvcc_tombstones]
        resume_process $pid
    }
}
