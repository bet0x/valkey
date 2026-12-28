# Element-level LWW for hashes, sets and sorted sets.
# Each case applies the same RREPLAY frames in all orders, each order to a different key. All keys must have the same final state.

proc mm_perms {l} {
    if {[llength $l] <= 1} {return [list $l]}
    set out {}
    for {set i 0} {$i < [llength $l]} {incr i} {
        foreach p [mm_perms [lreplace $l $i $i]] {
            lappend out [linsert $p 0 [lindex $l $i]]
        }
    }
    return $out
}

proc mm_coll_state {r key} {
    set state [list [$r type $key] [$r debug digest-value $key] [$r pexpiretime $key]]
    if {[$r type $key] eq {hash}} {
        foreach f [lsort [$r hkeys $key]] {
            lappend state $f [lindex [$r hpexpiretime $key FIELDS 1 $f] 0]
        }
    }
    return $state
}

# The frames of the tests below have clocks of some hundred us after 1970. A GC cutoff (mvcc-tombstone-max-age) is far
# above them: a GC step between two frames of a key removes their element clocks, and the next frames then give another
# result. The server starts with mvcc-tombstone-max-age 0 (no GC cutoff), and the GC stays paused after the
# mvcc-tombstone-max-age test, because the GC keeps the old cutoff until the next replication cron (up to 1 s).
start_server {tags {"repl external:skip"} overrides {save {} mvcc-tombstone-max-age 0}} {
    r config set active-replica yes
    r config set multi-master yes
    r config set replica-read-only no
    set peer [valkey_client]
    $peer select 9
    assert_equal OK [$peer replconf capa rreplay-peer]
    set ::mm_origin 2222222222222222222222222222222222222222
    set ::mm_rid 0
    set far [expr {[clock milliseconds] + 3600000}]

    # Apply the frames on the peer link and wait for the ACK of each frame (mm_peer_rreplay).
    proc mm_apply {peer key frames} {
        foreach f $frames {
            incr ::mm_rid
            set cmd [string map [list KEY $key] [lrange $f 1 end]]
            mm_peer_rreplay $peer $::mm_origin 9 $::mm_rid [lindex $f 0] {*}$cmd
        }
    }

    # Apply base, then each order of frames, then the frames of after to the key name:N. Return the state of name:0. Fail if a key differs.
    proc mm_converge {peer name base frames {after {}}} {
        set i 0
        set want {}
        foreach order [mm_perms $frames] {
            set key "$name:$i"
            mm_apply $peer $key $base
            mm_apply $peer $key $order
            mm_apply $peer $key $after
            set got [mm_coll_state r $key]
            if {$i == 0} {
                set want $got
            } elseif {$got ne $want} {
                fail "$name: order $order gives $got, order 0 gives $want"
            }
            incr i
        }
        return $want
    }

    test {MM collections: concurrent HSET of different fields converge} {
        mm_converge $peer c:hf {{100 HSET KEY f0 v0}} {{200 HSET KEY f1 a} {201 HSET KEY f2 b} {202 HDEL KEY f0}}
        assert_equal {f1 a f2 b} [lsort -stride 2 [r hgetall c:hf:0]]
    }

    test {MM collections: same field, newest write wins} {
        mm_converge $peer c:same {{100 HSET KEY f v0}} {{200 HSET KEY f x} {300 HSET KEY f y} {250 HDEL KEY f}}
        assert_equal y [r hget c:same:0 f]
    }

    test {MM collections: newer HDEL wins over older HSET} {
        mm_converge $peer c:hdel {{100 HSET KEY f0 v0}} {{300 HDEL KEY f0} {200 HSET KEY f0 x}}
        assert_equal 0 [r exists c:hdel:0]
    }

    test {MM collections: HSETNX is applied as HSET of the origin} {
        mm_converge $peer c:hsetnx {{100 HSET KEY f0 v0}} {{200 HSETNX KEY f1 a} {150 HSET KEY f1 b}}
        assert_equal a [r hget c:hsetnx:0 f1]
    }

    test {MM collections: a replayed HSETEX with KEEPTTL goes to the AOF as it is} {
        r config set appendonly yes
        wait_for_condition 100 100 {
            [status r aof_rewrite_in_progress] == 0 && [status r aof_rewrite_scheduled] == 0
        } else {
            fail "the AOF rewrite did not end"
        }
        mm_apply $peer c:hkaof {{100 HSET KEY f v0} {200 HSETEX KEY KEEPTTL FIELDS 1 f v1}}
        assert_equal v1 [r hget c:hkaof f]
        set aof [exec cat {*}[glob [lindex [r config get dir] 1]/appendonlydir/*.incr.aof]]
        r config set appendonly no
        assert_match {*KEEPTTL*} $aof
    }

    test {MM collections: HGETDEL is a delete of its fields} {
        mm_converge $peer c:hgetdel {{100 HSET KEY f0 v0 f1 v1 f2 v2}} {{200 HGETDEL KEY FIELDS 2 f0 f2} {150 HSET KEY f0 x} {300 HSET KEY f1 y} {250 HSET KEY f2 z}}
        assert_equal {f1 y f2 z} [lsort -stride 2 [r hgetall c:hgetdel:0]]
        mm_converge $peer c:hgetdel2 {{100 HSET KEY f0 v0 f8 v8}} {{200 HGETDEL KEY FIELDS 1 f8} {250 HSET KEY f0 y} {150 HSET KEY f9 z}}
        assert_equal {f0 y f9 z} [lsort -stride 2 [r hgetall c:hgetdel2:0]]
        mm_converge $peer c:hgetdel3 {{100 HSET KEY f0 v0 f8 v8 f9 v9}} {{200 HGETDEL KEY FIELDS 1 f8} {300 HGETDEL KEY FIELDS 1 f9} {250 HSET KEY f9 q} {150 HSET KEY f8 w}}
        assert_equal {f0 v0} [r hgetall c:hgetdel3:0]
    }

    test {MM collections: old DEL removes only older elements} {
        mm_converge $peer c:del {{100 HSET KEY f0 v0}} {{200 DEL KEY} {300 HSET KEY f1 a} {150 HSET KEY f2 b}}
        assert_equal {f1 a} [r hgetall c:del:0]
    }

    test {MM collections: old DEL keeps newer elements with integer values} {
        mm_converge $peer c:delint {{100 HSET KEY f0 1}} {{200 DEL KEY} {300 HSET KEY f1 2}}
        assert_equal {f1 2} [r hgetall c:delint:0]
    }

    test {MM collections: old DEL keeps newer field TTL} {
        mm_converge $peer c:delttl {{100 HSET KEY f0 v0}} [list {200 DEL KEY} [list 300 HSETEX KEY PXAT $far FIELDS 1 f1 a]]
        assert_equal $far [r hpexpiretime c:delttl:0 FIELDS 1 f1]
    }

    proc mm_dump {args} {
        r del c:dumpsrc
        r {*}[string map {KEY c:dumpsrc} $args]
        set payload [r dump c:dumpsrc]
        r del c:dumpsrc
        return $payload
    }

    test {MM collections: an old RESTORE of a hash keeps the newer element writes} {
        set p [mm_dump HSET KEY g x f0 old h y]
        set got [mm_converge $peer c:rsth {{100 HSET KEY f0 v0 f9 v9}} [list [list 200 RESTORE KEY 0 $p REPLACE] {300 HSET KEY f1 a} {310 HDEL KEY g} {150 HSET KEY f0 z}] {{260 HSET KEY f0 p} {250 HSET KEY f9 q}}]
        assert_equal {f0 p f1 a f9 q h y} [lsort -stride 2 [r hgetall c:rsth:0]]
    }

    test {MM collections: an old RESTORE of a set or a sorted set keeps the newer element writes} {
        set p [mm_dump SADD KEY m0 m9]
        mm_converge $peer c:rsts {{100 SADD KEY m0 m5}} [list [list 200 RESTORE KEY 0 $p REPLACE] {300 SADD KEY m1} {310 SREM KEY m9}]
        assert_equal {m0 m1} [lsort [r smembers c:rsts:0]]
        set p [mm_dump ZADD KEY 1 a 2 b]
        mm_converge $peer c:rstz {{100 ZADD KEY 9 a 9 d}} [list [list 200 RESTORE KEY 0 $p REPLACE] {300 ZADD KEY 7 a} {310 ZREM KEY b} {320 ZADD KEY 3 c}]
        assert_equal {c 3 a 7} [r zrange c:rstz:0 0 -1 withscores]
    }

    test {MM collections: an old RESTORE keeps a newer field TTL, and the TTL of the newest TTL write} {
        set far2 [expr {$far + 1000}]
        set p [mm_dump HSET KEY f0 old]
        mm_converge $peer c:rstttl {{100 HSET KEY f0 v0}} [list [list 200 RESTORE KEY $far $p REPLACE ABSTTL] [list 300 HSETEX KEY PXAT $far2 FIELDS 1 f1 a] [list 150 PEXPIREAT KEY $far2]] [list [list 250 PEXPIREAT KEY $far2]]
        assert_equal $far2 [r pexpiretime c:rstttl:0]
        assert_equal $far2 [r hpexpiretime c:rstttl:0 FIELDS 1 f1]
        mm_converge $peer c:rstttl2 {{100 HSET KEY f0 v0}} [list [list 200 RESTORE KEY $far $p REPLACE ABSTTL] {300 HSET KEY f1 a} {250 PERSIST KEY}]
        assert_equal -1 [r pexpiretime c:rstttl2:0]
        assert_equal {f0 old f1 a} [lsort -stride 2 [r hgetall c:rstttl2:0]]
        mm_converge $peer c:rstttl3 {{100 HSET KEY f0 v0}} [list [list 200 RESTORE KEY $far $p REPLACE ABSTTL] {300 HSET KEY f1 a} [list 150 PEXPIREAT KEY $far2]] [list [list 180 PEXPIREAT KEY $far2]]
        assert_equal $far [r pexpiretime c:rstttl3:0]
    }

    test {MM collections: an old SUNIONSTORE and an old RENAME keep the newer element writes of the written keys} {
        r del c:ssrc
        r sadd c:ssrc s1 s2
        mm_converge $peer c:store {{100 SADD KEY m0}} {{200 SUNIONSTORE KEY c:ssrc} {300 SADD KEY m1} {310 SREM KEY s1}}
        assert_equal {m1 s2} [lsort [r smembers c:store:0]]
        mm_converge $peer c:ren {{100 HSET KEY f0 v0}} {{200 RENAME KEY KEY:dst} {300 HSET KEY f1 a}}
        assert_equal {f1 a} [r hgetall c:ren:0]
        mm_converge $peer c:rendst {{100 HSET KEY f0 v0} {100 HSET KEY:src s1 v1}} {{200 RENAME KEY:src KEY} {300 HSET KEY f1 a}}
        assert_equal {f1 a s1 v1} [lsort -stride 2 [r hgetall c:rendst:0]]
        mm_converge $peer c:copydst {{100 SADD KEY m0} {100 SADD KEY:src s1}} {{200 COPY KEY:src KEY REPLACE} {300 SADD KEY m1}}
        assert_equal {m1 s1} [lsort [r smembers c:copydst:0]]
    }

    test {MM collections: the source keys of SUNIONSTORE and COPY get no clock of the write} {
        mm_converge $peer c:srcs {{100 SADD KEY a b}} {{200 SUNIONSTORE KEY:dst KEY} {150 SREM KEY a}}
        assert_equal {b} [r smembers c:srcs:0]
        mm_converge $peer c:srch {{100 HSET KEY f0 v0 f1 v1}} {{200 COPY KEY KEY:cp} {150 HDEL KEY f0}}
        assert_equal {f1 v1} [r hgetall c:srch:0]
    }

    test {MM collections: an old RESTORE keeps the newer key clock: an old FLUSHDB between them keeps the newer elements} {
        set p [mm_dump HSET KEY g x]
        set orders [list [list [list 200 RESTORE KEY 0 $p REPLACE] {300 HSET KEY f1 a}] [list {300 HSET KEY f1 a} [list 200 RESTORE KEY 0 $p REPLACE]]]
        set got {}
        foreach db {10 11} order $orders {
            foreach f [concat {{100 HSET KEY f0 v0}} $order {{280 FLUSHDB}}] {
                incr ::mm_rid
                $peer rreplay $::mm_origin $db $::mm_rid [lindex $f 0] {*}[string map {KEY c:rstfl} [lrange $f 1 end]]
            }
            r select $db
            lappend got [r hgetall c:rstfl]
            r select 9
        }
        assert_equal {{f1 a} {f1 a}} $got
    }

    test {MM collections: an old RESTORE that is older than the last DEL is lost} {
        set p [mm_dump HSET KEY g x]
        mm_converge $peer c:rstold {{100 HSET KEY f0 v0}} [list [list 200 RESTORE KEY 0 $p REPLACE] {300 DEL KEY} {400 HSET KEY f1 a}]
        assert_equal {f1 a} [r hgetall c:rstold:0]
    }

    test {MM collections: field TTL and value have one clock} {
        mm_converge $peer c:fttl {{100 HSET KEY f0 v0}} [list [list 200 HSETEX KEY PXAT $far FIELDS 1 f0 v0] {150 HSET KEY f0 v1}]
        assert_equal v0 [r hget c:fttl:0 f0]
        assert_equal $far [r hpexpiretime c:fttl:0 FIELDS 1 f0]
    }

    test {MM collections: key TTL and element writes are independent} {
        mm_converge $peer c:kttl {{100 HSET KEY f0 v0}} [list {200 HSET KEY f1 a} [list 150 PEXPIREAT KEY $far] {160 PERSIST KEY}]
        assert_equal -1 [r pexpiretime c:kttl:0]
        assert_equal 2 [r hlen c:kttl:0]
        mm_converge $peer c:kttl2 {{100 HSET KEY f0 v0}} [list {200 HSET KEY f1 a} [list 150 PEXPIREAT KEY $far]]
        assert_equal $far [r pexpiretime c:kttl2:0]
    }

    test {MM collections: concurrent SADD and SREM converge} {
        mm_converge $peer c:set {{100 SADD KEY m0}} {{200 SADD KEY m1} {210 SREM KEY m0} {205 SADD KEY m0 m2}}
        assert_equal {m1 m2} [lsort [r smembers c:set:0]]
    }

    test {MM collections: concurrent ZADD and ZREM converge} {
        mm_converge $peer c:zset {{100 ZADD KEY 1 a}} {{200 ZADD KEY 5 a} {150 ZADD KEY 3 a} {210 ZADD KEY 2 b} {220 ZREM KEY b}}
        assert_equal {a 5} [r zrange c:zset:0 0 -1 withscores]
    }

    test {MM collections: an old element write after a full key write is rejected} {
        mm_apply $peer c:full {{100 HSET KEY f0 v0} {300 DEL KEY} {200 HSET KEY f1 a}}
        assert_equal 0 [r exists c:full]
        mm_apply $peer c:full {{400 HSET KEY f2 b} {350 HSET KEY f3 c} {250 HSET KEY f4 d}}
        assert_equal {f2 b f3 c} [lsort -stride 2 [r hgetall c:full]]
    }

    test {MM collections: an element write older than the key expire time is for the expired key} {
        set now [clock microseconds]
        set exp_ms [expr {($now - 2500000) / 1000}]
        set base [list [list [expr {$now - 10000000}] HSET KEY f0 v0] [list [expr {$now - 9000000}] PEXPIREAT KEY $exp_ms]]
        mm_converge $peer c:exp $base [list [list [expr {$now - 3000000}] HSET KEY f1 a] [list [expr {$now - 2000000}] HSET KEY f2 b]]
        assert_equal {f2 b} [r hgetall c:exp:0]
    }

    test {MM collections: a raw ZADD INCR frame is rejected} {
        set raw [valkey_client]
        $raw select 9
        assert_equal OK [$raw replconf capa rreplay-peer]
        incr ::mm_rid
        catch {$raw rreplay $::mm_origin 9 $::mm_rid 100 ZADD c:zincr INCR 5 a}
        $raw close
        assert_equal 0 [r exists c:zincr]
    }

    proc mm_late_write {peer key ts} {
        mm_apply $peer $key [list [list $ts HSET KEY late x]]
        return [r hexists $key late]
    }

    test {MM collections: mvcc-tombstone-max-age removes old tombstones and keeps old element writes rejected} {
        set now [clock microseconds]
        mm_apply $peer c:gc [list [list [expr {$now - 5000000}] HSET KEY f0 v0] [list [expr {$now - 4900000}] DEL KEY]]
        mm_apply $peer c:gce [list [list [expr {$now - 5000000}] HSET KEY f1 a f2 b] [list [expr {$now - 4900000}] HDEL KEY f1]]
        assert_equal 0 [mm_late_write $peer c:gc [expr {$now - 6000000}]]
        r config set mvcc-tombstone-max-age 2
        wait_for_condition 50 100 {
            [mm_late_write $peer c:gc [expr {$now - 6000000}]] == 1
        } else {
            fail "the DEL tombstone was not removed"
        }
        r config set mvcc-tombstone-max-age 0
        assert_equal OK [r debug mm-gc-pause 1]
        mm_apply $peer c:gce [list [list [expr {$now - 6000000}] HSET KEY f1 old]]
        assert_equal {f2 b} [r hgetall c:gce]
        mm_apply $peer c:gce [list [list [clock microseconds] HSET KEY f1 new]]
        assert_equal new [r hget c:gce f1]
    }

    test {MM collections: the GC of a key with 200000 element clocks runs in steps, and a removed element entry frees its tables in the lazy free thread} {
        set now [clock microseconds]
        set old [expr {$now - 20000000}]
        foreach key {c:gcbig c:gcvic} {
            for {set b 0} {$b < 2} {incr b} {
                set f [list $old HSET KEY]
                for {set i [expr {$b * 100000}]} {$i < [expr {($b + 1) * 100000}]} {incr i} {lappend f f$i v}
                mm_apply $peer $key [list $f]
            }
        }
        mm_apply $peer c:gcbig [list [list [clock microseconds] HSET KEY new v]]
        set resumes [s mvcc_gc_elems_key_resumes]
        set removed [s mvcc_gc_elems_removed]
        set frees [s mvcc_key_elems_lazy_frees]
        assert_equal OK [r debug mm-gc-pause 0]
        r config set mvcc-tombstone-max-age 10
        wait_for_condition 200 50 {
            [s mvcc_gc_elems_removed] >= $removed + 200000 && [s mvcc_gc_elems_big_keys] == 0
        } else {
            fail "the GC did not remove the element clocks of the large key"
        }
        r config set mvcc-tombstone-max-age 0
        assert_equal OK [r debug mm-gc-pause 1]
        assert_morethan [s mvcc_gc_elems_key_resumes] [expr {$resumes + 1}]
        assert_equal [expr {$frees + 1}] [s mvcc_key_elems_lazy_frees]
        assert_equal 200001 [r hlen c:gcbig]
        assert_equal 200000 [r hlen c:gcvic]
        mm_apply $peer c:gcbig [list [list [expr {$old - 1000000}] HSET KEY f5 late]]
        assert_equal v [r hget c:gcbig f5]
        r del c:gcbig c:gcvic
    }

    test {MM type conflict: the newest write gives the type of the key} {
        set before [s mvcc_type_conflicts]
        assert_equal {hash} [lindex [mm_converge $peer t:sh {} {{100 SET KEY x} {200 HSET KEY f v}}] 0]
        assert_equal {string} [lindex [mm_converge $peer t:hs {} {{100 HSET KEY f v} {200 SET KEY x}}] 0]
        assert_equal {hash} [lindex [mm_converge $peer t:seth {} {{100 SADD KEY a} {200 HSET KEY f v}}] 0]
        assert_equal {set} [lindex [mm_converge $peer t:hset {} {{100 HSET KEY f v} {200 SADD KEY a}}] 0]
        assert_equal {list} [lindex [mm_converge $peer t:sl {} {{100 SET KEY x} {200 RPUSH KEY a}}] 0]
        assert_equal {string} [lindex [mm_converge $peer t:ls {} {{100 RPUSH KEY a} {200 SET KEY x}}] 0]
        assert_equal {stream} [lindex [mm_converge $peer t:zx {} {{100 ZADD KEY 1 a} {200 XADD KEY 1-1 f v}}] 0]
        assert_equal {zset} [lindex [mm_converge $peer t:hz {} {{100 HSET KEY f v} {200 ZADD KEY 1 a}}] 0]
        assert_morethan [s mvcc_type_conflicts] $before
    }

    test {MM type conflict: an older write of another type removes the older elements} {
        mm_converge $peer t:old1 {} {{100 SADD KEY a} {300 SADD KEY b} {200 HSET KEY f v}}
        assert_equal {b} [r smembers t:old1:0]
        mm_converge $peer t:old2 {} {{100 HSET KEY a 1} {300 HSET KEY b 2} {200 SET KEY x}}
        assert_equal {b 2} [r hgetall t:old2:0]
        mm_converge $peer t:old3 {} {{100 SET KEY x} {150 HSET KEY f2 v2} {200 HSET KEY f v}}
        assert_equal {f v f2 v2} [lsort -stride 2 [r hgetall t:old3:0]]
        mm_converge $peer t:old4 {} {{100 HSET KEY f v} {200 HDEL KEY f} {150 SADD KEY a}}
        assert_equal 0 [r exists t:old4:0]
    }

    test {MM type conflict: a write to an element of a key of another type is not applied to the wrong type} {
        mm_converge $peer t:del {} {{100 SET KEY x} {200 HDEL KEY f}}
        assert_equal 0 [r exists t:del:0]
        mm_converge $peer t:pop {} {{100 SET KEY x} {200 LPOP KEY}}
        assert_equal 0 [r exists t:pop:0]
    }

    test {MM value and TTL clocks: a newer TTL write does not block an older value write} {
        set far2 [expr {$far + 1000}]
        set st [mm_converge $peer v:str {{100 SET KEY x}} [list [list 300 PEXPIREAT KEY $far] {200 SET KEY y}]]
        assert_equal {y} [r get v:str:0]
        assert_equal $far [lindex $st 2]
        mm_converge $peer v:persist [list [list 100 SET KEY x PXAT $far]] [list {300 PERSIST KEY} [list 200 SET KEY y PXAT $far2]]
        assert_equal {y} [r get v:persist:0]
        assert_equal -1 [r pexpiretime v:persist:0]
        set repairs [s mvcc_sequence_repairs]
        mm_converge $peer v:list {{100 RPUSH KEY a}} [list [list 300 PEXPIREAT KEY $far] {200 RPUSH KEY b}]
        assert_equal {a b} [r lrange v:list:0 0 -1]
        assert_equal $far [r pexpiretime v:list:0]
        assert_equal $repairs [s mvcc_sequence_repairs]
    }

    test {MM value and TTL clocks: the TTL of the last TTL write stays after a DEL} {
        mm_converge $peer v:del {{100 SET KEY x}} [list [list 300 PEXPIREAT KEY $far] {200 DEL KEY} {250 SET KEY y KEEPTTL}]
        assert_equal {y} [r get v:del:0]
        assert_equal $far [r pexpiretime v:del:0]
        mm_converge $peer v:miss {{100 SET KEY x} {150 DEL KEY}} [list [list 300 PEXPIREAT KEY $far] {200 SET KEY y}]
        assert_equal {y} [r get v:miss:0]
        assert_equal $far [r pexpiretime v:miss:0]
        mm_converge $peer v:hash {{100 HSET KEY f v}} [list [list 300 PEXPIREAT KEY $far] {200 DEL KEY} {250 HSET KEY g w}]
        assert_equal {g w} [r hgetall v:hash:0]
        assert_equal $far [r pexpiretime v:hash:0]
    }

    test {MM value and TTL clocks: a write of another type keeps the TTL of the last TTL write} {
        mm_converge $peer v:type {} [list {100 SET KEY x} [list 150 PEXPIREAT KEY $far] {200 HSET KEY f v}]
        assert_equal {f v} [r hgetall v:type:0]
        assert_equal $far [r pexpiretime v:type:0]
    }

    test {MM a replayed write to a database that this node did not use yet} {
        set rid [incr ::mm_rid]
        set ts [clock microseconds]
        $peer rreplay $::mm_origin 13 $rid $ts HSET newdb:h f v
        $peer rreplay $::mm_origin 14 [incr ::mm_rid] [expr {$ts + 2}] PEXPIREAT newdb:k $far
        $peer rreplay $::mm_origin 14 [incr ::mm_rid] [expr {$ts + 1}] SET newdb:k v
        r select 13
        assert_equal {f v} [r hgetall newdb:h]
        r select 14
        assert_equal {v} [r get newdb:k]
        assert_equal $far [r pexpiretime newdb:k]
        r select 9
    }

    test {MM collections: old FLUSHDB removes only older elements} {
        mm_converge $peer c:flush {{100 HSET KEY f0 v0} {101 SET c:flush:str x}} {{200 FLUSHDB} {300 HSET KEY f1 a}}
        assert_equal {f1 a} [r hgetall c:flush:0]
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0}} {
    test {MM element clocks and flush clocks survive a restart} {
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        mm_apply $peer c:rdb {{50 FLUSHDB} {100 HSET KEY f0 v0} {300 HSET KEY f1 a}}
        r save
        $peer close
        restart_server 0 true false
        r select 9
        assert_equal {f0 v0 f1 a} [r hgetall c:rdb]
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        mm_apply $peer c:rdb {{250 HSET KEY f2 b} {90 HSET KEY f0 old}}
        assert_equal b [r hget c:rdb f2]
        assert_equal v0 [r hget c:rdb f0]
        mm_apply $peer c:rdbold {{40 HSET KEY x y}}
        assert_equal 0 [r exists c:rdbold]
        $peer close
    }

    test {MM value and TTL clocks survive a restart} {
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        set far [expr {[clock milliseconds] + 3600000}]
        mm_apply $peer v:rdb [list {1000 SET KEY x} [list 1300 PEXPIREAT KEY $far]]
        r save
        $peer close
        restart_server 0 true false
        r select 9
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        mm_apply $peer v:rdb {{1200 SET KEY y}}
        assert_equal {y} [r get v:rdb]
        assert_equal $far [r pexpiretime v:rdb]
        mm_apply $peer v:rdb {{1250 PERSIST KEY}}
        assert_equal $far [r pexpiretime v:rdb]
        $peer close
    }

    test {MM the type of a key that a write made empty survives a restart} {
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        mm_apply $peer c:empty {{1000 HSET KEY f v} {1200 HDEL KEY f}}
        assert_equal 0 [r exists c:empty]
        r save
        $peer close
        restart_server 0 true false
        r select 9
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        mm_apply $peer c:empty {{1150 SADD KEY a}}
        assert_equal 0 [r exists c:empty]
        mm_apply $peer c:empty {{1300 SADD KEY b}}
        assert_equal {b} [r smembers c:empty]
        $peer close
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
    test {MM full sync merge applies the flush clock of the peer} {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set peerA [valkey_client -1]
        set peerB [valkey_client]
        foreach p [list $peerA $peerB] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        mm_apply $peerA m:h {{100 HSET KEY f0 v0} {300 HSET KEY fa a} {150 SET m:k x}}
        mm_apply $peerB m:h {{200 FLUSHDB}}
        $nodeA select 9
        assert_equal 1 [$nodeA exists m:k]
        $nodeA replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not sync from nodeB"
        }
        assert_equal 0 [$nodeA exists m:k]
        assert_equal {fa a} [$nodeA hgetall m:h]
        $peerA close
        $peerB close
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
    test {MM full sync merge merges collections element by element} {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set peerA [valkey_client -1]
        set peerB [valkey_client]
        foreach p [list $peerA $peerB] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
            mm_apply $p m:h {{100 HSET KEY f0 v0}}
            mm_apply $p m:s {{100 SADD KEY base}}
            mm_apply $p m:t {{100 HSET KEY x 1}}
            mm_apply $p m:u {{100 HSET KEY x 1}}
        }
        mm_apply $peerA m:h {{300 HSET KEY fa A} {320 HDEL KEY f0}}
        mm_apply $peerB m:h {{310 HSET KEY fb B} {330 HSET KEY f0 newB}}
        mm_apply $peerA m:s {{300 SADD KEY a}}
        mm_apply $peerB m:s {{310 SADD KEY b} {320 SREM KEY base}}
        mm_apply $peerA m:t {{150 HSET KEY y 2}}
        mm_apply $peerB m:t {{200 HDEL KEY x}}
        mm_apply $peerA m:u {{150 HDEL KEY x}}
        mm_apply $peerB m:u {{120 HSET KEY z 3}}
        $nodeA select 9
        $nodeA replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not sync from nodeB"
        }
        assert_equal {f0 newB fa A fb B} [lsort -stride 2 [$nodeA hgetall m:h]]
        assert_equal {a b} [lsort [$nodeA smembers m:s]]
        assert_equal {y 2} [$nodeA hgetall m:t]
        assert_equal {z 3} [$nodeA hgetall m:u]
        $peerA close
        $peerB close
    }
}
}

# A delete of a collection that only one side got, and newer element writes and partial writes of the other side on
# the old elements. The keys d:* have the delete on the peer (B) and the newer writes on the local side (A): the
# key clock of A is newer than the tombstone of B. The keys l:* have the delete on A (no element clocks after it) and
# the newer writes on B. The clock order gives only the writes that are newer than the delete, in each case.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
    test {MM full sync merge applies a delete of one side that is older than the newer element writes of the other side} {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set peerA [valkey_client -1]
        set peerB [valkey_client]
        set o $::mm_origin
        set base {
            h {{100 HSET KEY f0 v0 f1 v1}}
            s {{100 SADD KEY a b}}
            z {{100 ZADD KEY 1 a 2 b}}
            x {{100 XADD KEY 1-1 f v}}
            i {{100 HSET KEY f0 v0}}
        }
        set newer [dict create \
            h {{300 HSET KEY f2 v2}} \
            s {{300 SADD KEY c}} \
            z {{300 ZADD KEY 3 c}} \
            x {{300 XADD KEY 3-1 f w}} \
            i [list [list 150 MMOP KEY 150 $o HINCRBY i0 1] [list 300 MMOP KEY 300 $o HINCRBY i1 5]]]
        foreach p [list $peerA $peerB] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        foreach {t frames} $base {
            foreach p [list $peerA $peerB] {
                mm_apply $p d:$t $frames
                mm_apply $p l:$t $frames
            }
            mm_apply $peerB d:$t {{200 DEL KEY}}
            mm_apply $peerA d:$t [dict get $newer $t]
            mm_apply $peerA l:$t {{200 DEL KEY}}
            mm_apply $peerB l:$t [dict get $newer $t]
        }
        $nodeA select 9
        $nodeB select 9
        assert_equal {f0 v0 f1 v1 f2 v2} [lsort -stride 2 [$nodeA hgetall d:h]]
        assert_equal 0 [$nodeA exists l:h]
        $nodeA replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeA mm_merge_in_progress] == 0
        } else {
            fail "nodeA did not sync from nodeB"
        }
        foreach k {d l} {
            assert_equal {f2 v2} [$nodeA hgetall $k:h]
            assert_equal {c} [$nodeA smembers $k:s]
            assert_equal {c 3} [$nodeA zrange $k:z 0 -1 withscores]
            assert_equal {{3-1 {f w}}} [$nodeA xrange $k:x - +]
            assert_equal {i1 5} [$nodeA hgetall $k:i]
        }
        assert_equal OK [$nodeA debug mm-digest-check]
        $peerA close
        $peerB close
    }
}
}

# A delete of a string key that only the peer (B) got, and a newer TTL write or a newer value write that keeps the TTL
# on the local side (A). The local key clock is newer than the tombstone of B, but the value or the TTL of A is older
# than the delete. The replay of the delete removes the older part (a key with an older value goes, an older TTL
# goes), and the merge must give the same result. The key r:v has the delete on A and the newer TTL write on B.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
    test {MM full sync merge applies a delete of the peer that is older than a newer TTL write of a local string} {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set peerA [valkey_client -1]
        set peerB [valkey_client]
        set far [expr {[clock milliseconds] + 3600000}]
        foreach p [list $peerA $peerB] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
            mm_apply $p s:v {{100 SET KEY v}}
            mm_apply $p s:t [list {100 SET KEY v} [list 150 PEXPIREAT KEY $far]]
            mm_apply $p r:v {{100 SET KEY v}}
        }
        mm_apply $peerB s:v {{200 DEL KEY}}
        mm_apply $peerA s:v [list [list 300 PEXPIREAT KEY $far]]
        mm_apply $peerB s:t {{200 DEL KEY}}
        mm_apply $peerA s:t {{300 SET KEY w KEEPTTL}}
        mm_apply $peerA r:v {{200 DEL KEY}}
        mm_apply $peerB r:v [list [list 300 PEXPIREAT KEY $far]]
        $nodeA select 9
        assert_equal v [$nodeA get s:v]
        assert_equal $far [$nodeA pexpiretime s:t]
        $nodeA replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeA mm_merge_in_progress] == 0
        } else {
            fail "nodeA did not sync from nodeB"
        }
        assert_equal 0 [$nodeA exists s:v]
        assert_equal w [$nodeA get s:t]
        assert_equal -1 [$nodeA pexpiretime s:t]
        assert_equal 0 [$nodeA exists r:v]
        assert_equal OK [$nodeA debug mm-digest-check]
        $peerA close
        $peerB close
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
    test {MM full sync merge resolves type conflicts as the replay does} {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set peerA [valkey_client -1]
        set peerB [valkey_client]
        foreach p [list $peerA $peerB] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        set before [status $nodeA mvcc_type_conflicts]
        mm_apply $peerA t:local {{100 SADD KEY a} {300 SADD KEY b}}
        mm_apply $peerB t:local {{200 HSET KEY f v}}
        mm_apply $peerA t:peer {{200 HSET KEY f v}}
        mm_apply $peerB t:peer {{100 SADD KEY a} {300 SADD KEY b}}
        mm_apply $peerA t:str {{100 SET KEY x}}
        mm_apply $peerB t:str {{200 HSET KEY f v}}
        $nodeA select 9
        $nodeA replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not sync from nodeB"
        }
        assert_equal {b} [$nodeA smembers t:local]
        assert_equal {b} [$nodeA smembers t:peer]
        assert_equal {f v} [$nodeA hgetall t:str]
        assert_morethan [status $nodeA mvcc_type_conflicts] $before
        $peerA close
        $peerB close
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
    test {MM full sync merge keeps the TTL of a key that loses a type conflict as the replay does} {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set peerA [valkey_client -1]
        set peerB [valkey_client]
        foreach p [list $peerA $peerB] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        set far [expr {[clock milliseconds] + 3600000}]
        mm_apply $peerA t:ttlpeer {{100 HSET KEY f a} {300 HSET KEY g b}}
        mm_apply $peerB t:ttlpeer [list [list 200 SET KEY s PXAT $far]]
        mm_apply $peerA t:ttllocal [list [list 200 SET KEY s PXAT $far]]
        mm_apply $peerB t:ttllocal {{100 HSET KEY f a} {300 HSET KEY g b}}
        mm_apply $peerA t:keep [list {100 HSET KEY f a} [list 150 PEXPIREAT KEY $far] {300 HSET KEY g b}]
        mm_apply $peerB t:keep {{200 SADD KEY m}}
        $nodeA select 9
        $nodeA replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not sync from nodeB"
        }
        foreach k {t:ttlpeer t:ttllocal t:keep} {
            assert_equal [list $k g $far] [list $k [$nodeA hkeys $k] [$nodeA pexpiretime $k]]
        }
        $peerA close
        $peerB close
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
    test {MM full sync merge takes the value and the TTL from the side with the newer clock of each} {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set peerA [valkey_client -1]
        set peerB [valkey_client]
        foreach p [list $peerA $peerB] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        set far [expr {[clock milliseconds] + 3600000}]
        mm_apply $peerA v:local [list {100 SET KEY x} [list 300 PEXPIREAT KEY $far]]
        mm_apply $peerB v:local {{200 SET KEY y}}
        mm_apply $peerA v:peer {{200 SET KEY y}}
        mm_apply $peerB v:peer [list {100 SET KEY x} [list 300 PEXPIREAT KEY $far]]
        mm_apply $peerA v:tomb {{100 SET KEY x} {200 SET KEY y}}
        mm_apply $peerB v:tomb [list {100 SET KEY x} {150 DEL KEY} [list 300 PEXPIREAT KEY $far]]
        mm_apply $peerA v:gone {{100 SET KEY x}}
        mm_apply $peerB v:gone [list {100 SET KEY x} {250 DEL KEY} [list 300 PEXPIREAT KEY $far]]
        $nodeA select 9
        $nodeA replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not sync from nodeB"
        }
        foreach k {v:local v:peer v:tomb} {
            assert_equal {y} [$nodeA get $k]
            assert_equal $far [$nodeA pexpiretime $k]
        }
        assert_equal 0 [$nodeA exists v:gone]
        set peerA [valkey_client -1]
        $peerA select 9
        assert_equal OK [$peerA replconf capa rreplay-peer]
        mm_apply $peerA v:gone {{260 SET KEY z}}
        assert_equal {z} [$nodeA get v:gone]
        assert_equal $far [$nodeA pexpiretime v:gone]
        $peerA close
        $peerB close
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]
    set B_host [srv 0 host]
    set B_port [srv 0 port]

    proc mmc_hset_bulk {level key prefix n} {
        set c [valkey_deferring_client $level]
        for {set i 0} {$i < $n / 10000} {incr i} {
            set args {}
            for {set j 0} {$j < 10000} {incr j} { lappend args "$prefix[expr {$i * 10000 + $j}]" v }
            $c hset $key {*}$args
        }
        for {set i 0} {$i < $n / 10000} {incr i} { $c read }
        $c close
    }

    proc mmc_calls {r cmd} {
        if {[regexp "cmdstat_$cmd:calls=(\\d+)," [$r info commandstats] -> calls]} {return $calls}
        return 0
    }

    test {MM collections: a node answers clients while it merges a large hash, with mm_status merging also during the load} {
        $A replicaof add $B_host $B_port
        $B replicaof add $A_host $A_port
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        set base 100000
        set extra 600000
        mmc_hset_bulk -1 mmc:big a $base
        wait_for_condition 600 100 {
            [$B hlen mmc:big] == $base
        } else {
            fail "the hash did not replicate: [$B hlen mmc:big]"
        }
        $A replicaof no one
        $B replicaof no one
        mmc_hset_bulk -1 mmc:big n $extra
        $B hset mmc:big b1 v
        $A debug change-repl-id
        set calls [mmc_calls $B hset]
        $B replicaof add $A_host $A_port
        set seen 0
        set max_ms 0
        set done 0
        set status_loading 0
        set deadline [expr {[clock milliseconds] + 120000}]
        while {[clock milliseconds] < $deadline} {
            set t [clock milliseconds]
            set info [$B info replication multimaster]
            set d [expr {[clock milliseconds] - $t}]
            if {$d > $max_ms} { set max_ms $d }
            if {[string match {*mm_merge_in_progress:1*} $info]} { set seen 1 }
            if {[string match {*mm_status:loading*} $info]} { incr status_loading }
            if {[string match {*master_link_status:up*} $info] && ![catch {$B hlen mmc:big} len] && $len == $base + $extra + 1} {
                set done 1
                break
            }
        }
        assert_equal 1 $done
        assert_equal 1 $seen
        assert_equal 0 $status_loading
        assert_morethan [expr {[mmc_calls $B hset] - $calls}] [expr {$extra / 1024 - 1}]
        if {!$::valgrind} { assert_lessthan $max_ms 500 }
        $A replicaof add $B_host $B_port
        wait_for_condition 600 50 {
            [status $A master_link_status] eq {up} && [$A hlen mmc:big] == $base + $extra + 1 && [$A debug digest-value mmc:big] eq [$B debug digest-value mmc:big]
        } else {
            fail "the hash differs after the merge"
        }
        $A del mmc:big
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]
    set B_host [srv 0 host]
    set B_port [srv 0 port]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n select 9
    }
    $A replicaof add $B_host $B_port
    $B replicaof add $A_host $A_port
    wait_for_condition 100 100 {
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
    } else {
        fail "the mesh did not come up"
    }

    test {MM hash field TTL in the past: the field goes on all nodes} {
        $A hset c:past f1 1 f2 2 f3 3 f4 4 f5 5 keep k
        $A hexpire c:past 1000 FIELDS 1 f1
        wait_for_condition 100 50 {
            [$B hlen c:past] == 6
        } else {
            fail "the hash did not replicate"
        }
        assert_equal {2} [$A hpexpireat c:past 1 FIELDS 1 f1]
        assert_equal {2} [$A hexpireat c:past 1 FIELDS 1 f2]
        assert_equal {2} [$A hpexpire c:past 0 FIELDS 1 f3]
        assert_equal {4} [$A hgetex c:past PXAT 1 FIELDS 1 f4]
        assert_equal {-2 -2} [$A hpexpireat c:past 1 FIELDS 2 nosuch f1]
        $A set c:pastk v
        assert_equal 1 [$A expire c:pastk -1]
        assert_equal 0 [$A exists c:pastk]
        assert_equal OK [$A set c:pastk2 v PXAT 1]
        assert_equal 0 [$A exists c:pastk2]
        $A hset c:past after a
        wait_for_condition 100 50 {
            [$B hexists c:past after] == 1
        } else {
            fail "the last write did not replicate"
        }
        assert_equal {f5 5 keep k after a} [$B hgetall c:past]
        assert_equal 0 [$B exists c:pastk]
        assert_equal 0 [$B exists c:pastk2]
        assert_equal [$A hgetall c:past] [$B hgetall c:past]
    }

    test {MM stream: a trim that removes the new entry of XADD removes it on all nodes} {
        $A xadd c:xt 1-1 a 1
        $A xadd c:xt 2-1 b 2
        $A xadd c:xt MAXLEN 0 3-1 c 3
        $A xadd c:xt2 MAXLEN 0 * c 3
        $A xadd c:xt3 1-1 a 1
        $A xadd c:xt3 MINID 9-0 5-1 d 4
        $A xadd c:xt4 1-1 a 1
        $A xadd c:xt4 MAXLEN 1 2-1 b 2
        $A set c:xt:done 1
        wait_for_condition 100 50 {
            [$B exists c:xt:done] == 1
        } else {
            fail "the writes did not replicate"
        }
        foreach k {c:xt c:xt2 c:xt3} {
            assert_equal 0 [$A xlen $k]
            assert_equal 0 [$B xlen $k] "$k on B"
        }
        assert_equal [$A xrange c:xt4 - +] [$B xrange c:xt4 - +]
        assert_equal {{2-1 {b 2}}} [$B xrange c:xt4 - +]
    }

    test {MM: a local delete of a primary in a mesh does not send SELECT back and forth} {
        $A select 5
        $A hset c:loop f1 1 f2 2
        $A hpexpire c:loop 20 FIELDS 1 f1
        $A select 9
        $A set c:loop:k v
        $A pexpire c:loop:k 20
        wait_for_condition 100 50 {
            [status $A expired_fields] >= 1 && [status $A expired_keys] >= 1 && [$B exists c:loop:k] == 0
        } else {
            fail "the field and the key did not expire"
        }
        after 500
        set offA [status $A master_repl_offset]
        set offB [status $B master_repl_offset]
        after 1000
        assert_lessthan [expr {[status $A master_repl_offset] - $offA}] 2000
        assert_lessthan [expr {[status $B master_repl_offset] - $offB}] 2000
        $B select 5
        assert_equal {f2 2} [$B hgetall c:loop]
        $B select 9
    }
}
}

# The element clocks of a large key (and the IDs of a large list) go away with the key: a delete or a write of the full
# key frees them in the lazy free thread, with the same rule as the value (lazyfree-lazy-user-del for DEL, UNLINK always,
# lazyfree-lazy-server-del for an overwrite, the flush option for FLUSHDB). With lazyfree-lazy-user-del no, DEL frees
# them now, as the value.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    $A select 9
    $B select 9
    $A replicaof add [srv 0 host] [srv 0 port]
    $B replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
    } else {
        fail "the 2-node mesh did not connect"
    }

    proc mm_big_hash {n key fields} {
        for {set b 0} {$b < $fields} {incr b 1000} {
            set args {}
            for {set i $b} {$i < $b + 1000 && $i < $fields} {incr i} {lappend args f$i v$i}
            $n hset $key {*}$args
        }
    }

    proc mm_big_list {n key len} {
        for {set b 0} {$b < $len} {incr b 1000} {
            set args {}
            for {set i $b} {$i < $b + 1000 && $i < $len} {incr i} {lappend args e$i}
            $n rpush $key {*}$args
        }
    }

    proc mm_lazy_wait_equal {A B} {
        wait_for_condition 100 100 {
            [$A dbsize] == [$B dbsize] && [$A debug digest] eq [$B debug digest] && [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "the nodes did not converge: [$A dbsize] [$B dbsize]"
        }
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
    }

    # Write the large key with prepare, wait for B, run the delete with run on A, and check the lazy free of the element
    # clocks on both nodes (lazy 1) or on none (lazy 0).
    proc mm_lazy_case {A B key prepare run lazy} {
        uplevel 1 $prepare
        wait_for_condition 100 100 {
            [$B exists $key] && [$B debug digest-value $key] eq [$A debug digest-value $key]
        } else {
            fail "$key did not reach B"
        }
        set fa [status $A mvcc_key_elems_lazy_frees]
        set fb [status $B mvcc_key_elems_lazy_frees]
        set la [status $A lazyfreed_objects]
        uplevel 1 $run
        mm_lazy_wait_equal $A $B
        assert_equal [expr {$fa + $lazy}] [status $A mvcc_key_elems_lazy_frees] "lazy frees of A after: $run"
        assert_equal [expr {$fb + $lazy}] [status $B mvcc_key_elems_lazy_frees] "lazy frees of B after: $run"
        if {$lazy} {
            wait_for_condition 100 50 {
                [status $A lazyfreed_objects] >= $la + 5000
            } else {
                fail "the lazy free thread did not free the element clocks of A: [status $A lazyfreed_objects] $la"
            }
        }
    }

    test {MM: UNLINK, DEL and a full write of a large hash free its element clocks in the lazy free thread} {
        mm_lazy_case $A $B c:lz {mm_big_hash $A c:lz 5000} {$A unlink c:lz} 1
        mm_lazy_case $A $B c:lz {mm_big_hash $A c:lz 5000} {$A del c:lz} 1
        mm_lazy_case $A $B c:lz {mm_big_hash $A c:lz 5000} {$A set c:lz x} 1
        mm_lazy_case $A $B c:lz {$A del c:lz; mm_big_hash $A c:lz 5000} {$A flushdb async} 1
        $A config set lazyfree-lazy-user-del no
        $B config set lazyfree-lazy-user-del no
        mm_lazy_case $A $B c:lz {mm_big_hash $A c:lz 5000} {$A del c:lz} 0
        $A config set lazyfree-lazy-user-del yes
        $B config set lazyfree-lazy-user-del yes
    }

    test {MM: a delete of a large list frees its element IDs in the lazy free thread} {
        mm_big_list $A c:lzl 20000
        wait_for_condition 100 100 {
            [$B llen c:lzl] == 20000
        } else {
            fail "the list did not reach B"
        }
        set fa [status $A mm_list_gc_lazy_frees]
        set fb [status $B mm_list_gc_lazy_frees]
        $A unlink c:lzl
        mm_lazy_wait_equal $A $B
        assert_morethan [status $A mm_list_gc_lazy_frees] $fa
        assert_morethan [status $B mm_list_gc_lazy_frees] $fb
    }
}
}

# A plain replica of a multi-master node has the key clocks and element clocks of its primary. A full sync replaces
# them: with replica-lazy-flush the old tables go to the lazy free thread, without it they are freed at once.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {}}} {
    set P [srv -1 client]
    set R [srv 0 client]
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $R master_link_status] eq {up}
    } else {
        fail "the replica did not connect"
    }

    proc mm_replica_full_sync {P R} {
        set full [status $P sync_full]
        $P debug change-repl-id
        $P client kill type replica
        wait_for_condition 100 100 {
            [status $P sync_full] > $full && [status $R master_link_status] eq {up}
        } else {
            fail "no full sync of the replica"
        }
        wait_for_ofs_sync $P $R
    }

    test {MM: a full sync of a plain replica frees its old key clocks and element clocks in the lazy free thread} {
        for {set i 0} {$i < 2000} {incr i} { $P hset c:rs$i f1 v1 f2 v2 }
        wait_for_ofs_sync $P $R
        assert_morethan_equal [status $R mvcc_key_elems_entries] 2000
        assert_morethan_equal [status $R mvcc_key_clock_entries] 2000
        foreach {flush lazy} {yes 1 no 0} {
            $R config set replica-lazy-flush $flush
            set f [status $R mvcc_key_elems_lazy_frees]
            set l [status $R lazyfreed_objects]
            mm_replica_full_sync $P $R
            assert_equal [expr {$f + $lazy}] [status $R mvcc_key_elems_lazy_frees] "lazy frees with replica-lazy-flush $flush"
            if {$lazy} {
                wait_for_condition 100 50 {
                    [status $R lazyfreed_objects] >= $l + 6000
                } else {
                    fail "the lazy free thread did not free the old tables: [status $R lazyfreed_objects] $l"
                }
            }
            assert_equal [$P debug digest] [$R debug digest]
            assert_equal [status $P mvcc_key_elems_entries] [status $R mvcc_key_elems_entries]
            assert_equal [status $P mvcc_key_clock_entries] [status $R mvcc_key_clock_entries]
        }
        $R config set replica-lazy-flush yes
    }
}
}
