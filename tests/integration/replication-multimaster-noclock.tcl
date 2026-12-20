# Multi-master merge of keys without a clock (T-127): two nodes write the same keys before multi-master is on, then
# they make a mesh. Neither side has a clock, so the content gives the order: all nodes keep the same value of a key,
# in each merge order. A hash, set or sorted set keeps the union of the elements; for an element on both sides, the
# higher value (score) wins. A key or field TTL goes with the value; with the same value, no TTL wins against a TTL.
# With the same value and TTL (a stream with other consumer groups), the higher dump payload wins.
# A key with a clock wins against a key without a clock. The result stays after a reload from the RDB or the AOF.
# A third node with a key of another type joins after a first merge: the key without a clock that wins keeps all its
# elements (a key without a clock is not an old DEL for the other key).

proc mm_nc_fill {a b} {
    $a set s fromA
    $b set s fromB
    $a set same v
    $b set same v
    $a hset h f1 a1 f2 a2
    $b hset h f1 b1 f3 b3
    $a sadd st a1 x
    $b sadd st b1 x
    $a zadd z 1 a 2 x
    $b zadd z 3 b 4 x
    $a rpush l a1 a2
    $b rpush l b1
    $a xadd x 1-1 f fromA
    $b xadd x 1-1 f fromB
    $a xadd xu 1-1 f a
    $a xadd xu 3-1 f c
    $b xadd xu 2-1 f b
    $a set tc str
    $b rpush tc l1
    $a set ttl v px 100000000
    $b set ttl v
    $a set tv fromA px 100000000
    $b set tv fromB
    $a sadd sttl x
    $a pexpire sttl 100000000
    $b sadd sttl x
    $a hset hf f v g ga
    $a hpexpire hf 100000000 fields 1 f
    $b hset hf f v g gb
    $b hpexpire hf 100000000 fields 1 g
    $a set cw old
    $a xadd xg 1-1 f v
    $a xgroup create xg ga 0
    $b xadd xg 1-1 f v
    $b xgroup create xg gb 0
}

proc mm_nc_enable {n} {
    $n config set active-replica yes
    $n config set multi-master yes
    $n config set replica-read-only no
    $n config set repl-diskless-sync-delay 0
}

proc mm_nc_state {n} {
    set out {}
    lappend out [$n get s] [$n get same] [lsort [$n hgetall h]] [lsort [$n smembers st]] [$n zrange z 0 -1 withscores]
    lappend out [$n lrange l 0 -1] [$n xrange x - +] [$n type tc] [$n pttl ttl] [$n get tv] [$n pttl sttl]
    lappend out [lsort [$n hgetall hf]] [lindex [$n hpttl hf fields 1 f] 0] [expr {[lindex [$n hpttl hf fields 1 g] 0] > 0}] [$n get cw]
    return $out
}

proc mm_nc_wait_aof {n} {
    wait_for_condition 100 100 {
        [status $n aof_rewrite_in_progress] == 0 && [status $n aof_rewrite_scheduled] == 0
    } else {
        fail "The AOF rewrite did not end"
    }
}

foreach persist {rdb aof} {
    foreach order {ab ba both} {
        set overrides [list save {}]
        if {$persist eq "aof"} {
            lappend overrides appendonly yes appendfsync always
        }
        start_server [list tags {"repl external:skip"} overrides $overrides] {
        start_server [list overrides $overrides] {
            set a [srv -1 client]
            set b [srv 0 client]
            set a_host [srv -1 host]
            set a_port [srv -1 port]
            set b_host [srv 0 host]
            set b_port [srv 0 port]

            test "MM no clock ($persist, $order): both nodes keep the same value of each key after the merge" {
                mm_nc_fill $a $b
                mm_nc_enable $a
                mm_nc_enable $b
                $b set cw new
                if {$order eq "ab"} {
                    $a replicaof add $b_host $b_port
                    wait_for_condition 100 100 {[status $a master_link_status] eq {up}} else { fail "A did not link to B" }
                    $b replicaof add $a_host $a_port
                } elseif {$order eq "ba"} {
                    $b replicaof add $a_host $a_port
                    wait_for_condition 100 100 {[status $b master_link_status] eq {up}} else { fail "B did not link to A" }
                    $a replicaof add $b_host $b_port
                } else {
                    $b replicaof add $a_host $a_port
                    $a replicaof add $b_host $b_port
                }
                wait_for_condition 100 100 {
                    [status $a master_link_status] eq {up} && [status $b master_link_status] eq {up}
                } else {
                    fail "The mesh did not come up"
                }
                wait_for_condition 100 100 {
                    [dataset_digest $a] eq [dataset_digest $b]
                } else {
                    fail "The nodes did not converge: A [mm_nc_state $a] B [mm_nc_state $b]"
                }
                assert_equal [mm_nc_state $a] [mm_nc_state $b]
                assert_morethan_equal [status $a sync_full] 1
                assert_morethan_equal [status $b sync_full] 1
            }

            test "MM no clock ($persist, $order): a hash, set, sorted set or stream keeps the union, the higher element value wins, the stream groups stay on each node" {
                foreach n [list $a $b] {
                    assert_equal {a2 b1 b3 f1 f2 f3} [lsort [$n hgetall h]]
                    assert_equal {a1 b1 x} [lsort [$n smembers st]]
                    assert_equal {a 1 b 3 x 4} [$n zrange z 0 -1 withscores]
                    assert_equal v [$n get same]
                    assert_equal new [$n get cw]
                    assert_equal {{1-1 {f v}}} [$n xrange xg - +]
                    assert_equal {{1-1 {f a}} {2-1 {f b}} {3-1 {f c}}} [$n xrange xu - +]
                }
                assert_equal {ga} [dict get [lindex [$a xinfo groups xg] 0] name]
                assert_equal {gb} [dict get [lindex [$b xinfo groups xg] 0] name]
                assert_morethan_equal [lsearch -exact {fromA fromB} [$a get s]] 0
                assert_morethan_equal [lsearch -exact {{a1 a2} b1} [$a lrange l 0 -1]] 0
                assert_morethan_equal [lsearch -exact {string list} [$a type tc]] 0
            }

            test "MM no clock ($persist, $order): a TTL goes with the value, and with the same value no TTL wins" {
                foreach n [list $a $b] {
                    assert_equal -1 [$n pttl ttl]
                    assert_equal -1 [$n pttl sttl]
                    assert_equal {f g gb v} [lsort [$n hgetall hf]]
                    assert_equal -1 [lindex [$n hpttl hf fields 2 f g] 0]
                    assert_morethan [lindex [$n hpttl hf fields 2 f g] 1] 0
                    if {[$n get tv] eq "fromA"} {
                        assert_morethan [$n pttl tv] 0
                    } else {
                        assert_equal -1 [$n pttl tv]
                    }
                }
            }

            test "MM no clock ($persist, $order): the merged data stays after a reload" {
                set before [dataset_digest $a]
                foreach n [list $a $b] {
                    if {$persist eq "aof"} {
                        mm_nc_wait_aof $n
                        $n debug loadaof
                    } else {
                        $n debug reload
                    }
                }
                assert_equal $before [dataset_digest $a]
                assert_equal $before [dataset_digest $b]
            }
        }
        }
    }
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set a [srv -2 client]
    set b [srv -1 client]
    set c [srv 0 client]

    test "MM no clock: a key of another type on a third node does not remove elements of the key that wins" {
        $a hset k f1 a1
        $b hset k f2 b2
        $c set k probe
        set hash_digest [$a debug digest-value k]
        set value {}
        for {set i 0} {$i < 1000} {incr i} {
            $c set k "v$i"
            if {[string compare [$c debug digest-value k] $hash_digest] < 0} {
                set value "v$i"
                break
            }
        }
        assert_not_equal {} $value
        foreach n [list $a $b $c] { mm_nc_enable $n }
        $b replicaof add [srv -2 host] [srv -2 port]
        $a replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $a master_link_status] eq {up} && [status $b master_link_status] eq {up} &&
            [dataset_digest $a] eq [dataset_digest $b]
        } else {
            fail "A and B did not converge"
        }
        assert_equal {a1 b2 f1 f2} [lsort [$a hgetall k]]
        $c replicaof add [srv -2 host] [srv -2 port]
        $a replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $c master_link_status] eq {up} &&
            [dataset_digest $a] eq [dataset_digest $c] && [dataset_digest $a] eq [dataset_digest $b]
        } else {
            fail "The three nodes did not converge: A [$a type k] C [$c type k]"
        }
        foreach n [list $a $b $c] {
            assert_equal hash [$n type k]
            assert_equal {a1 b2 f1 f2} [lsort [$n hgetall k]]
        }
    }
}
}
}
