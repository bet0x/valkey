# Content of strings, hashes, sets, sorted sets, streams and path hashes in the MM digest (spec 014, 016): each write keeps the digest equal to
# a computation from the data (DEBUG MM-DIGEST-CHECK), and other elements with the same key clock are a divergence.

proc mmc_run {r cmds} {
    foreach cmd $cmds {
        catch {$r {*}$cmd}
        catch {$r debug mm-digest-check} res
        assert_equal OK $res "after: $cmd"
    }
}

proc mmc_fill_cmds {} {
    set cmds {}
    set h {}
    set s {}
    set i {}
    set z {}
    for {set n 0} {$n < 300} {incr n} {
        lappend h f$n v$n
        lappend s m$n
        lappend i $n
        lappend z $n m$n
    }
    lappend cmds [list hset h:1 {*}$h] [list sadd s:1 {*}$s] [list sadd s:i {*}$i] [list zadd z:1 {*}$z]
    for {set n 1} {$n <= 300} {incr n} { lappend cmds [list xadd x:1 $n-1 f $n] }
    return $cmds
}

proc mmc_hash_cmds {} {
    set far [expr {[clock milliseconds] + 1000000}]
    return [list \
        {hset h:1 f1 v1 f2 2} {hset h:1 f1 v1} {hset h:1 f1 x f1 y} {hmset h:1 f3 3 f4 4} {hsetnx h:1 f1 z} \
        {hsetnx h:1 f5 5} {hincrby h:1 f2 10} {hincrbyfloat h:1 f6 1.5} {hdel h:1 f1 f1 nosuch} \
        {hgetdel h:1 FIELDS 2 f2 nosuch} {hsetex h:1 PX 100000 FIELDS 2 t1 a t2 b} {hsetex h:1 FIELDS 1 t1 c} \
        {hsetex h:1 KEEPTTL FIELDS 1 t2 d} {hgetex h:1 PERSIST FIELDS 1 t2} {hgetex h:1 PX 100000 FIELDS 1 f3} \
        {hexpire h:1 1000 FIELDS 1 f4} {hpexpireat h:1 1 FIELDS 1 f4} {hpersist h:1 FIELDS 2 f3 t1} \
        [list hpexpireat h:1 $far FIELDS 1 f5] {hexpireat h:1 1 FIELDS 1 f5} {hpexpire h:1 100000 NX FIELDS 1 f6} \
        {hset h:1 f6 7} {hset h:2 a 1} {hdel h:2 a} {hsetex h:3 FNX PX 100000 FIELDS 1 a 1} {hdel h:3 a}]
}

proc mmc_set_cmds {} {
    return [list \
        {sadd s:1 a b c 1 2 3} {sadd s:1 a} {srem s:1 a nosuch} {smove s:1 s:2 b} {smove s:1 s:1 c} {smove s:2 s:1 b} \
        {smove s:1 s:3 nosuch} {spop s:1} {spop s:1 2} {spop s:1 0} {sadd s:i 1 2 3 4 5} {spop s:i 3} {spop s:i} \
        {sadd s:4 a b c d e f g h i j} {spop s:4 8} {sadd s:5 x y} {spop s:5 10} {sadd s:6 z} {spop s:6}]
}

proc mmc_zset_cmds {} {
    return [list \
        {zadd z:1 1 a 2 b 3 c 4 d 5 e 6 f 7 g 8 h 9 i 10 j 11 k 12 l} {zadd z:1 NX 9 a 6 nf} {zadd z:1 XX CH 7 a} \
        {zadd z:1 GT 1 a 10 b} {zadd z:1 LT 0 c} {zadd z:1 INCR 2 d} {zadd z:1 0 m -0 n} {zadd z:1 -0 m} \
        {zincrby z:1 3 e} {zincrby z:1 -3 e} {zrem z:1 a nosuch} {zremrangebyrank z:1 0 0} {zremrangebyrank z:1 -1 -1} \
        {zremrangebyscore z:1 (1 3} {zadd z:l 0 a 0 b 0 c 0 d} {zremrangebylex z:l {[b} {(d}} {zpopmin z:1} \
        {zpopmax z:1 2} {zpopmin z:1 0} {bzpopmin z:none z:1 0} {bzpopmax z:1 0} {zmpop 2 z:none z:1 MIN COUNT 2} \
        {bzmpop 0 1 z:1 MAX} {zmpop 1 z:1 MAX COUNT 1000} \
        {geoadd g:1 13.361389 38.115556 palermo 15.087269 37.502669 catania} {geoadd g:1 XX CH 13.5 38.1 palermo}]
}

proc mmc_stream_cmds {} {
    set far [expr {[clock milliseconds] + 1000000}]
    return [list \
        {xadd x:1 1000-1 f v} {xadd x:1 1001-1 f v g w} {xadd x:1 1002-1 a 1} {xadd x:1 MAXLEN 2 1003-1 b 2} \
        {xadd x:1 MAXLEN ~ 1 1004-1 c 3} {xtrim x:1 MAXLEN 1} {xadd x:1 1005-1 d 4} {xadd x:1 1006-1 d 4} \
        {xadd x:1 MINID 1005-1 1007-1 e 5} {xadd x:1 NOMKSTREAM 1008-1 e 5} {xadd x:none NOMKSTREAM 1-1 e 5} \
        {xdel x:1 1005-1 1005-1 1-1} {xgroup create x:1 g 0} {xreadgroup GROUP g c COUNT 1 STREAMS x:1 >} \
        {xdelex x:1 IDS 1 1006-1} {xackdel x:1 g IDS 1 1007-1} {xadd x:1 * a b} {xtrim x:1 MINID ~ 0-1} \
        [list xtrim x:1 MINID = $far-0] {xadd x:2 * f v} {xadd x:2 MAXLEN 0 * f v}]
}

proc mmc_path_cmds {} {
    return [list \
        {phset p:1 /a FIELDS 2 f1 v1 f2 2} {phset p:1 /a FNX FIELDS 1 f1 x} {phset p:1 /a FXX FIELDS 1 f1 y} \
        {phset p:1 /a FXX FIELDS 1 nosuch y} {phset p:1 /b FIELDS 1 f1 z} {phmset p:1 /a FIELDS 1 f3 3 /c FIELDS 2 c1 1 c2 2} \
        {phmset p:1 /a FIELDS 2 f3 4 f3 5} {phdel p:1 /a f1 nosuch} {phdel p:1 /b} {phdel p:1 nosuch} {phpathdel p:1 /c} \
        {phset p:1 /x/1 FIELDS 1 a 1} {phset p:1 /x/2 FIELDS 1 b 2} {phset p:1 /y FIELDS 1 b 2} {phpathdel p:1 /x WITHSUBPATHS} \
        {phset p:2 /a FIELDS 1 a 1} {phset p:2 /b FIELDS 1 a 1} {phpathdel p:2 {} WITHSUBPATHS} {phset p:3 /a FIELDS 1 a 1} \
        {phdel p:3 /a a} {phset p:4 1 FIELDS 1 2 3} {phdel p:4 1 2}]
}

proc mmc_path_fill_cmds {} {
    set cmd [list phmset p:1]
    for {set n 0} {$n < 300} {incr n} { lappend cmd /p[expr {$n % 7}] FIELDS 1 f$n v$n }
    return [list $cmd]
}

proc mmc_key_cmds {} {
    set far [expr {[clock milliseconds] + 1000000}]
    return [list \
        {hset k:1 a 1 b 2} {rename k:1 k:2} {copy k:2 k:3} {copy k:2 k:3 REPLACE} {move k:3 10} {set k:2 str} \
        {sadd k:4 a b} {sunionstore k:5 k:4 s:1} {zunionstore k:6 1 z:1} {sinterstore k:4 k:4 k:5} \
        {zrangestore k:7 z:1 0 2} {geosearchstore k:8 g:1 FROMLONLAT 15 37 BYRADIUS 200 km} {expire k:5 1000} \
        {hset k:9 a 1} {pexpire k:9 100000} {hset k:9 b 2} {hdel k:9 a} {persist k:9} {persist k:5} \
        [list pexpireat k:6 $far] {zadd k:6 99 new} {del k:5 k:6} {unlink k:4} {set k:10 v} {sadd k:11 v} \
        {set k:11 v} {getex k:9 PX 100000} {getdel k:2} {expire k:7 0}]
}

proc mmc_string_cmds {} {
    set big [string repeat abcdefghij 500]
    set many {}
    for {set i 0} {$i < 40} {incr i} {lappend many e$i}
    return [list \
        {set s:1 hello} {append s:1 world} {append s:2 abc} {setrange s:1 3 XYZ} {setrange s:1 100 tail} {setrange s:3 5 x} \
        {setrange s:3 0 {}} {append s:3 {}} {getset s:4 a} {set s:4 b GET} {setex s:5 100 v} {setnx s:6 v} {getex s:6 PX 100000} \
        {setrange s:6 0 w} {getex s:6 PERSIST} {mset s:7 a s:8 b} {msetnx s:9 a} {set n:1 10} {incr n:1} {incrby n:1 1000000000000} \
        {decr n:1} {decrby n:1 5} {incrbyfloat n:1 1.5} {set n:2 5} {increx n:2 BYINT 3} {increx n:2 BYINT 2 PX 100000} \
        {increx n:2 BYINT 1 PERSIST} {incr n:3} {append n:3 7} {incr n:3} {setbit b:1 7 1} {setbit b:1 100000 1} {setbit b:1 7 0} \
        {setbit b:1 x 1} {bitfield b:1 SET i8 0 -5 INCRBY u4 #3 7} {bitfield b:2 SET u16 64 1000} {bitfield b:1 GET u8 0} \
        {bitfield b:1 SET u99 0 1} {bitop or b:3 b:1 b:2} {pfadd h:1 a b c} {pfcount h:1} {pfadd h:1 d e f} {pfmerge h:2 h:1} \
        {pfadd h:2 zz} {pfdebug todense h:1} {pfadd h:1 g} [list pfadd h:1 {*}$many] {pfcount h:1 h:2} {pfadd s:1 x} [list set l:1 $big] {append l:1 xyz} \
        {setrange l:1 5000 ABCDEFG} [list setrange l:1 1000 "[string repeat 0123456789 30]Z"] {setrange l:1 9 Q} {setbit l:1 1 1} {setrange l:1 20000 end} {bitfield l:1 SET u8 #100 7} \
        {expire l:1 1000} {setrange l:1 7 W} {persist l:1} {copy l:1 l:3} {rename l:1 l:2} {append l:3 more} {set l:2 short} \
        [list set y:1 [string repeat x 20]] [list setrange y:1 0 "HYLL\x00\x00\x00\x00"] {setrange y:1 9 Z} {setrange y:1 4 Q} \
        {append y:2 HYLL} [list append y:2 [string repeat "\x00" 12]] {setrange y:2 10 V} {getdel s:2} {del s:1 n:1} {unlink b:2} \
        {set s:k 123456 PX 100000} {set s:k 654321 KEEPTTL} {persist s:k} {set s:k 123457 PX 100000} {incr s:k} \
        {set s:k 7654321 KEEPTTL} [list set s:k [string repeat r 60] KEEPTTL] {persist s:k}]
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9

    test {MM content: the first write after a start can be an element write to a missing key} {
        foreach cmd {{srem mmc:none m} {hdel mmc:none f} {zrem mmc:none m}} {
            assert_equal 0 [r {*}$cmd]
            restart_server 0 true false
            r select 9
        }
        assert_equal PONG [r ping]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM content: each string write keeps the digest equal to a computation from the data} {
        set full [status r mm_content_full_writes]
        set recomputes [status r mm_content_recomputes]
        mmc_run r [mmc_string_cmds]
        assert_equal $full [status r mm_content_full_writes]
        assert_equal $recomputes [status r mm_content_recomputes]
        assert_equal 3 [status r mm_content_large_keys]
        set d [status r mm_content_digest]
        r pfcount h:1
        r pfcount h:1 h:2
        assert_equal $d [status r mm_content_digest]
        r setrange l:3 2 x
        assert_not_equal $d [status r mm_content_digest]
        r setrange l:3 2 c
        assert_equal $d [status r mm_content_digest]
        r set s:x 1
        r pexpire s:x 100000
        assert_equal $d [status r mm_content_digest]
        r flushall
        assert_equal 0 [status r mm_content_large_keys]
    }

    # The polynomial of a string takes four chunks in each step of Horner's rule. The terms must stay the same as with one
    # chunk in each step (a node of the version before is in the same mesh during an upgrade): the value is from that
    # version. The lengths cover the chunks before the first step of four, the bytes after the end and the large keys.
    test {MM content: the string terms of the polynomial in steps of four chunks are the terms of the version before} {
        r flushall
        foreach n {0 1 6 7 8 27 28 29 35 100 1024 4097 9000} {
            set v {}
            for {set i 0} {$i < $n} {incr i} { append v [format %c [expr {33 + ($i * 7 + $n) % 90}]] }
            r set pin:$n $v
        }
        r set pin:hll "HYLL\x01[string repeat x 40]"
        r pfadd pin:pf a b c
        assert_equal 5e14778c3145246e [status r mm_content_digest]
        assert_equal OK [r debug mm-digest-check]
        r flushall
    }

    test {MM content: string writes in transactions and scripts, a reload and an AOF load} {
        r flushall
        r multi
        r append t:1 abc
        r setrange t:1 1 Z
        r incr t:2
        r incr t:2
        r pfadd t:3 a
        r setbit t:4 3 1
        r append t:1 d
        r exec
        assert_equal OK [r debug mm-digest-check]
        r eval {redis.call('append', KEYS[1], 'x'); redis.call('setrange', KEYS[1], 0, 'yy'); redis.call('incr', KEYS[2]); redis.call('pfadd', KEYS[3], 'q'); redis.call('del', KEYS[1]); redis.call('append', KEYS[1], 'n')} 3 t:1 t:2 t:3
        assert_equal OK [r debug mm-digest-check]
        r set t:5 [string repeat z 5000]
        r setrange t:5 4000 abc
        set d [status r mm_content_digest]
        set recomputes [status r mm_content_recomputes]
        r debug reload
        assert_equal $d [status r mm_content_digest]
        assert_equal $recomputes [status r mm_content_recomputes]
        assert_equal OK [r debug mm-digest-check]
        r config set appendonly yes
        waitForBgrewriteaof r
        mmc_run r {{append t:5 more} {incr t:2} {setrange t:1 4 w} {pfadd t:3 b} {setbit t:4 100 1}}
        set d [status r mm_content_digest]
        r debug loadaof
        assert_equal $d [status r mm_content_digest]
        assert_equal $recomputes [status r mm_content_recomputes]
        assert_equal OK [r debug mm-digest-check]
        r config set appendonly no
        r flushall
    }

    test {MM content: each element write keeps the digest equal to a computation from the data (small keys)} {
        set full [status r mm_content_full_writes]
        mmc_run r [mmc_hash_cmds]
        mmc_run r [mmc_set_cmds]
        mmc_run r [mmc_zset_cmds]
        mmc_run r [mmc_stream_cmds]
        mmc_run r [mmc_path_cmds]
        assert_equal $full [status r mm_content_full_writes]
        assert_equal 0 [status r mm_content_large_keys]
    }

    test {MM content: each element write keeps the digest equal to a computation from the data (large keys)} {
        r flushall
        mmc_run r [mmc_fill_cmds]
        assert_equal 5 [status r mm_content_large_keys]
        set full [status r mm_content_full_writes]
        mmc_run r [mmc_hash_cmds]
        mmc_run r [mmc_set_cmds]
        mmc_run r [mmc_zset_cmds]
        mmc_run r [mmc_stream_cmds]
        mmc_run r {{spop s:1 5} {spop s:1 280} {spop s:i 250} {zpopmin z:1 100} {zremrangebyrank z:1 0 50}}
        set large [status r mm_content_large_keys]
        mmc_run r [mmc_path_fill_cmds]
        assert_equal [expr {$large + 1}] [status r mm_content_large_keys]
        mmc_run r [mmc_path_cmds]
        mmc_run r {{phdel p:1 /p3} {phpathdel p:1 /p WITHSUBPATHS}}
        assert_equal $full [status r mm_content_full_writes]
    }

    test {MM content: writes of the full key, deletes, TTL writes and overwrites} {
        r flushall
        mmc_run r [mmc_fill_cmds]
        mmc_run r [mmc_key_cmds]
        mmc_run r {{expire h:1 1000} {hset h:1 a b} {persist h:1} {pexpire s:1 100000} {del s:1} {unlink z:1}
                   {expire x:1 1000} {set x:1 v} {rename h:1 h:9} {copy h:9 h:10} {move h:10 10}}
        set payload [r dump h:9]
        mmc_run r [list [list restore h:11 0 $payload] [list restore h:11 100000 $payload REPLACE] \
                       [list restore h:11 0 $payload REPLACE] {del h:9 h:11 s:i}]
        assert_equal 1 [status r mm_content_large_keys]
        r select 10
        mmc_run r {{hset h:10 extra 1} {del h:10}}
        r select 9
        assert_equal 0 [status r mm_content_large_keys]
    }

    test {MM content: transactions, scripts, flushes and a reload} {
        r flushall
        mmc_run r [mmc_fill_cmds]
        r multi
        r hset t:1 a 1
        r sadd t:2 x
        r zadd t:3 1 a
        r hdel h:1 f1 f2
        r spop s:1 3
        r exec
        assert_equal OK [r debug mm-digest-check]
        r eval {redis.call('hset', KEYS[1], 'a', 'b'); redis.call('hdel', KEYS[1], 'a'); redis.call('sadd', KEYS[2], 'x'); redis.call('spop', KEYS[3], 4); redis.call('zpopmin', KEYS[4], 2)} 4 e:1 e:2 s:1 z:1
        assert_equal OK [r debug mm-digest-check]
        set d [status r mm_digest]
        set recomputes [status r mm_content_recomputes]
        r debug reload
        assert_equal $d [status r mm_digest]
        assert_equal $recomputes [status r mm_content_recomputes]
        assert_equal OK [r debug mm-digest-check]
        mmc_run r {{flushdb} {hset h:a a 1}}
        r select 10
        mmc_run r {{hset h:b a 1} {flushdb}}
        r select 9
        mmc_run r {{flushall}}
    }

    test {MM content: an AOF load and an element write to an expired key} {
        r config set appendonly yes
        waitForBgrewriteaof r
        mmc_run r [mmc_fill_cmds]
        mmc_run r {{hdel h:1 f1} {spop s:1 4} {zpopmax z:1 3} {xtrim x:1 MAXLEN 10}}
        set d [status r mm_digest]
        r debug loadaof
        assert_equal $d [status r mm_digest]
        assert_equal 0 [status r mm_content_recomputes]
        assert_equal OK [r debug mm-digest-check]
        r config set aof-use-rdb-preamble no
        r bgrewriteaof
        waitForBgrewriteaof r
        mmc_run r {{hdel h:1 f2} {spop s:1 2} {zremrangebyrank z:1 0 1} {xtrim x:1 MAXLEN 5} {sadd s:new a b}}
        set d [status r mm_digest]
        r debug loadaof
        assert_equal $d [status r mm_digest]
        assert_equal 0 [status r mm_content_recomputes]
        assert_equal OK [r debug mm-digest-check]
        r config set aof-use-rdb-preamble yes
        r config set appendonly no
        r debug set-active-expire 0
        foreach {key cmd} {k:e1 {hset k:e1 b 2} k:e2 {sadd k:e2 b} k:e3 {zadd k:e3 2 b} k:e4 {xadd k:e4 2-1 b 2}} {
            r del $key
        }
        mmc_run r {{hset k:e1 a 1} {sadd k:e2 a} {zadd k:e3 1 a} {xadd k:e4 1-1 a 1} {persist k:e1}}
        foreach key {k:e1 k:e2 k:e3 k:e4} { r pexpire $key 5 }
        after 20
        mmc_run r {{hset k:e1 b 2} {sadd k:e2 b} {zadd k:e3 2 b} {xadd k:e4 2-1 b 2}}
        assert_equal 1 [r hlen k:e1]
        r debug set-active-expire 1
    }

    test {MM content: a restart loads the terms with the data, without a walk of all keys} {
        r flushall
        mmc_run r [mmc_fill_cmds]
        mmc_run r {{hset h:2 a 1} {sadd s:2 a} {zadd z:2 1 a} {xadd x:2 1-1 a 1} {expire h:2 1000}}
        set d [status r mm_digest]
        r save
        restart_server 0 true false
        r select 9
        assert_equal $d [status r mm_digest]
        assert_equal 0 [status r mm_content_recomputes]
        assert_equal OK [r debug mm-digest-check]
        r config set appendonly yes
        waitForBgrewriteaof r
        r config set aof-use-rdb-preamble no
        r bgrewriteaof
        waitForBgrewriteaof r
        mmc_run r {{hdel h:1 f1} {spop s:1 3} {zpopmin z:1 2} {xtrim x:1 MAXLEN 50}}
        set d [status r mm_digest]
        r config rewrite
        restart_server 0 true false
        r select 9
        assert_equal $d [status r mm_digest]
        assert_equal 0 [status r mm_content_recomputes]
        assert_equal OK [r debug mm-digest-check]
        r config set appendonly no
        r config set aof-use-rdb-preamble yes
        r config rewrite
    }

    test {MM content: a module command that writes elements changes the term with a walk of its keys} {
        set modules {}
        foreach m {hash zset stream misc} { lappend modules [file normalize tests/modules/$m.so] }
        foreach m $modules {
            if {![file exists $m]} { fail "the test module $m is not built (make -C tests/modules)" }
            r module load $m
        }
        r flushall
        mmc_run r [mmc_fill_cmds]
        set full [status r mm_content_full_writes]
        mmc_run r {{hash.set h:1 "" f1 new f2 new2} {hash.set h:m "" a 1 b 2} {hash.set h:m "" a ""} {zset.add z:1 99 m1}
                   {zset.add z:m 1 a} {zset.rem z:1 m2} {zset.incrby z:m a 5} {stream.add x:1 f v} {stream.add x:m f v}
                   {stream.trim x:1 maxlen = 10} {stream.trim x:m maxlen = 0} {test.rm_call hset h:r a 1}
                   {test.rm_call hdel h:1 f3} {test.rm_call sadd s:1 new} {test.rm_call spop s:1 2}}
        assert_morethan [status r mm_content_full_writes] [expr {$full + 9}]
        foreach m {hash zset stream misc} { r module unload $m }
    }

    test {MM content: a module that writes a string in place} {
        set m [file normalize tests/modules/basics.so]
        if {![file exists $m]} { fail "the test module $m is not built (make -C tests/modules)" }
        r module load $m
        r flushall
        r select 0
        set full [status r mm_content_full_writes]
        set recomputes [status r mm_content_recomputes]
        assert_equal OK [r test.string.truncate foo]
        assert_equal [expr {$full + 1}] [status r mm_content_full_writes]
        assert_equal OK [r debug mm-digest-check]
        assert_equal $recomputes [status r mm_content_recomputes]
        r set foo [string repeat q 6000]
        assert_equal OK [r test.string.truncate]
        assert_equal OK [r debug mm-digest-check]
        assert_equal [expr {$recomputes + 1}] [status r mm_content_recomputes]
        r module unload test
        r module load [file normalize tests/modules/misc.so]
        r set foo [string repeat q 6000]
        assert_equal OK [r test.string.dmawrite foo 3000 abc]
        assert_equal OK [r debug mm-digest-check]
        assert_equal [expr {$recomputes + 2}] [status r mm_content_recomputes]
        r test.rm_call append foo xyz
        r test.rm_call setrange foo 10 w
        assert_equal OK [r debug mm-digest-check]
        assert_equal [expr {$recomputes + 2}] [status r mm_content_recomputes]
        foreach mode {set append} {
            r set nest:$mode [string repeat n 6000]
            r set nest:s$mode hello
            assert_equal OK [r test.string.onsetrange $mode]
            r setrange nest:$mode 3000 abc
            r setrange nest:s$mode 1 E
            assert_equal OK [r test.string.onsetrange off]
            assert_equal OK [r debug mm-digest-check] "after a $mode in the notification of a SETRANGE"
        }
        assert_equal replaced-by-the-module [r get nest:sset]
        assert_equal hEllo+module [r get nest:sappend]
        r module unload misc
        r flushall
        r select 9
    }

    test {MM content: late partial writes of a peer (a rewind) keep the string terms} {
        r flushall
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        set o 7777777777777777777777777777777777777777
        set t [clock microseconds]
        set rid 0
        r pfadd o:src x y z
        set src [r get o:src]
        r set o:big [string repeat b 6000]
        foreach {dt key cmd} [list \
            100 o:rw {APPEND abc} 300 o:rw {SETRANGE 1 ZZ} 200 o:rw {APPEND defgh} 150 o:rw {SETRANGE 6 Q} \
            100 o:big {SETRANGE 5000 abc} 300 o:big {APPEND tail} 200 o:big {SETRANGE 5990 XYZXYZXYZXYZXYZXYZXYZ} 250 o:big {SETRANGE 3 q} \
            100 o:hl {PFADD a} 300 o:hl {PFADD b} 200 o:hl [list HLLMERGE $src] 250 o:hl {PFADD c d}] {
            set ts [expr {$t + $dt}]
            $peer rreplay $o 9 [incr rid] $ts MMOP $key $ts $o {*}$cmd
            assert_equal OK [r debug mm-digest-check] "after $key $cmd"
        }
        $peer close
        assert_equal "aZZ\x00\x00\x00Qdefgh" [r get o:rw]
        assert_morethan [s mm_ops_rewinds] 0
        assert_equal 7 [r pfcount o:hl]
    }

    test {MM content: a list with a TTL has no content term} {
        r flushall
        r rpush l:1 a b c
        r lpush l:1 z
        assert_equal OK [r debug mm-digest-check]
        mmc_run r {{expire l:1 1000} {rpush l:1 d} {persist l:1} {pexpire l:1 100000} {lpop l:1}}
    }

    test {MM content: each list write keeps the list terms equal to a computation from the data} {
        r flushall
        r rpush l:src a b c d e f g h
        set payload [r dump l:src]
        r restore l:v 0 $payload
        mmc_run r {
            {lset l:v 1 X} {lset l:v 1 Y} {lset l:v 1 b} {lset l:v 2 Z} {lpush l:v p1 p2} {rpush l:v t1 12345}
            {lset l:v 0 P} {lset l:v -1 999} {linsert l:v BEFORE c mid} {lset l:v 4 M}
            {lrem l:v 1 mid} {lpop l:v} {rpop l:v} {lmove l:v l:v LEFT RIGHT} {rpoplpush l:v l:w}
            {lmpop 1 l:v LEFT COUNT 2} {ltrim l:v 1 -2} {lset l:v 0 again} {blpop l:v 0}
            {lset l:w 0 w0} {lmove l:w l:v RIGHT LEFT} {del l:w}
        }
        set big {}
        for {set i 0} {$i < 300} {incr i} { lappend big $i }
        r rpush l:big {*}$big
        set payload [r dump l:big]
        r del l:big
        r restore l:big 0 $payload
        mmc_run r {{lset l:big 150 x} {lset l:big 10 y} {ltrim l:big 5 -5} {lrem l:big 0 x} {lset l:big 0 150} {lpush l:big n} {lset l:big 0 m}}
    }

    test {MM content: a restart keeps the list terms with changed values} {
        set before [status r mm_digest]
        assert_not_equal {} $before
        r debug reload
        assert_equal $before [status r mm_digest]
        assert_equal OK [r debug mm-digest-check]
        r config set appendonly yes
        waitForBgrewriteaof r
        r debug loadaof
        assert_equal $before [status r mm_digest]
        assert_equal OK [r debug mm-digest-check]
        r config set appendonly no
    }
}

proc mmc_digest_state {r id} {
    foreach line [split [$r info multimaster] "\r\n"] {
        if {[regexp "^mm_origin_\[0-9\]+:id=$id,.*,digest=(\[a-z\]+)" $line -> state]} {return $state}
    }
    return {}
}

# Run body on a new mesh of two nodes: A and B (clients) and idA and idB (origin IDs) are set in the scope of the caller.
# Each repair test has its own mesh: a divergence that a test leaves does not change the next test.
proc mmc_mesh {body} {
    start_server {tags {"repl external:skip"} overrides {save {}}} {
    start_server {overrides {save {}}} {
        uplevel 1 {
            set A [srv -1 client]
            set B [srv 0 client]
            foreach n [list $A $B] {
                $n config set active-replica yes
                $n config set multi-master yes
                $n config set replica-read-only no
                $n config set repl-diskless-sync-delay 0
                $n config set mm-divergence-confirm-time 2
                $n select 9
            }
            $A replicaof add [srv 0 host] [srv 0 port]
            $B replicaof add [srv -1 host] [srv -1 port]
            wait_for_condition 100 100 {
                [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
            } else {
                fail "the mesh did not come up"
            }
            set idA [status $A mm_origin_id]
            set idB [status $B mm_origin_id]
            set ::mmc_rid 0
        }
        uplevel 1 $body
    }
    }
}

# Give frame a of origin to node A and frame b to node B with the same replay id, then the frames of rest to both nodes.
# In a frame, @TS is the clock of the frame and @O the origin (for MMOP).
proc mmc_inject {A B origin ts a b rest} {
    foreach n [list $A $B] {$n config set multi-master-no-forward yes}
    foreach {level frame} [list -1 $a 0 $b] {
        set peer [valkey_client $level]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        set rid $::mmc_rid
        set t $ts
        foreach f [list $frame {*}$rest] {
            incr t
            mm_peer_rreplay $peer $origin 9 [incr rid] $t {*}[string map [list @TS $t @O $origin] $f]
        }
        $peer close
    }
    incr ::mmc_rid [expr {[llength $rest] + 1}]
    foreach n [list $A $B] {$n config set multi-master-no-forward no}
}

proc mmc_wait_state {A B idA idB state} {
    wait_for_condition 100 100 {
        [mmc_digest_state $A $idB] eq $state && [mmc_digest_state $B $idA] eq $state
    } else {
        fail "digest state is not $state: A=[mmc_digest_state $A $idB] B=[mmc_digest_state $B $idA]"
    }
}

# Give the frames of fa to node A and the frames of fb to node B, with the same replay ids. A frame is {ts command}.
proc mmc_inject_frames {A B origin fa fb} {
    foreach n [list $A $B] {$n config set multi-master-no-forward yes}
    foreach {level frames} [list -1 $fa 0 $fb] {
        set peer [valkey_client $level]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        set rid $::mmc_rid
        foreach f $frames {
            mm_peer_rreplay $peer $origin 9 [incr rid] {*}$f
        }
        $peer close
    }
    incr ::mmc_rid [llength $fa]
    foreach n [list $A $B] {$n config set multi-master-no-forward no}
}

# The DUMP payload of the list a b c d.
proc mmc_list_payload {r} {
    $r rpush c:lsrc a b c d
    set payload [$r dump c:lsrc]
    $r del c:lsrc
    return $payload
}

set origin 5555555555555555555555555555555555555555
set base1 "[expr {(1 << 62) + (1 << 20)}]:b"
set base999 "[expr {(1 << 62) + 999 * (1 << 20)}]:b"

mmc_mesh {
    test {MM content: the nodes of a mesh have the same digest after element writes of each type} {
        foreach cmds [list [mmc_hash_cmds] [mmc_set_cmds] [mmc_zset_cmds] [mmc_stream_cmds] [mmc_path_cmds] [mmc_string_cmds]] {
            foreach cmd $cmds { catch {$A {*}$cmd} }
        }
        $B hset h:b a 1
        $B sadd s:b a
        wait_for_condition 100 100 {
            [status $A mm_applied_digest] eq [status $B mm_applied_digest] && [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "the digests differ: A=[status $A mm_digest] B=[status $B mm_digest]"
        }
        mmc_wait_state $A $B $idA $idB match
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
    }

    test {MM content: other elements in a key with a TTL or in a field with a TTL are not a divergence} {
        set far [expr {[clock milliseconds] + 1000000}]
        set before [status $A mm_divergence_detected]
        mmc_inject $A $B $origin [clock microseconds] {HSET c:t f1 a f2 b} {HSET c:t f1 a} [list [list PEXPIREAT c:t $far]]
        mmc_inject $A $B $origin [clock microseconds] [list HSETEX c:f PXAT $far FIELDS 1 f1 a] [list HSETEX c:f PXAT $far FIELDS 1 f1 b] {{HSET c:f f2 c}}
        assert_equal 2 [$A hlen c:t]
        assert_equal 1 [$B hlen c:t]
        assert_not_equal [$A hget c:f f1] [$B hget c:f f1]
        mmc_wait_state $A $B $idA $idB match
        after 3000
        mmc_wait_state $A $B $idA $idB match
        assert_equal $before [status $A mm_divergence_detected]
    }

    test {MM content: a list with other elements and a TTL is not a divergence} {
        $A rpush c:src a b c d e f
        set payload [$A dump c:src]
        $A del c:src
        wait_for_condition 100 50 {
            [$B exists c:src] == 0 && [status $A mm_applied_digest] eq [status $B mm_applied_digest]
        } else {
            fail "the source list did not replicate"
        }
        set far [expr {[clock milliseconds] + 1000000}]
        set before [status $A mm_divergence_detected]
        set ts0 [clock microseconds]
        set ts1 [expr {$ts0 + 1000}]
        set base0 "[expr {1 << 62}]:b"
        set base2 "[expr {(1 << 62) + 2 * (1 << 20)}]:b"
        set base5 "[expr {(1 << 62) + 5 * (1 << 20)}]:b"
        foreach n [list $A $B] {$n config set multi-master-no-forward yes}
        foreach {level gone} [list -1 $base2 0 $base5] {
            set peer [valkey_client $level]
            $peer select 9
            assert_equal OK [$peer replconf capa rreplay-peer]
            set rid $::mmc_rid
            $peer rreplay $origin 9 [incr rid] $ts0 RESTORE c:l $far $payload ABSTTL
            $peer rreplay $origin 9 [incr rid] $ts1 LISTOP c:l $ts1 $origin $ts0 $origin DEL $base0 DEL $gone
            $peer close
        }
        incr ::mmc_rid 2
        foreach n [list $A $B] {$n config set multi-master-no-forward no}
        assert_not_equal [$A lrange c:l 0 -1] [$B lrange c:l 0 -1]
        mmc_wait_state $A $B $idA $idB match
        after 3000
        mmc_wait_state $A $B $idA $idB match
        assert_equal $before [status $A mm_divergence_detected]
    }

    test {MM content: the nodes of a mesh have the same list terms after list writes} {
        $A rpush c:lm a b c d e f
        set payload [$A dump c:lm]
        $A del c:lm
        $A restore c:lm 0 $payload
        foreach cmd {{lset c:lm 1 X} {lpush c:lm p} {lset c:lm 0 P} {linsert c:lm AFTER c ins} {lset c:lm 4 I}
                     {lrem c:lm 1 d} {rpop c:lm} {lset c:lm 1 b} {ltrim c:lm 0 4} {lmove c:lm c:lm LEFT RIGHT}} {
            $A {*}$cmd
        }
        wait_for_condition 100 100 {
            [$A lrange c:lm 0 -1] eq [$B lrange c:lm 0 -1] && [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "the list or the digests differ: A=[$A lrange c:lm 0 -1] B=[$B lrange c:lm 0 -1]"
        }
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
    }

    set ::mmc_lpayload [mmc_list_payload $A]
    test {MM content: the same list values after other LSET writes are not a divergence} {
        set before [status $A mm_divergence_detected]
        set ts0 [clock microseconds]
        set ts1 [expr {$ts0 + 1000}]
        set ts2 [expr {$ts0 + 2000}]
        set ts3 [expr {$ts0 + 3000}]
        set id "777:$ts1:$origin"
        set common [list [list $ts0 RESTORE c:ls 0 $::mmc_lpayload] [list $ts1 LISTOP c:ls $ts1 $origin $ts0 $origin INS 777 n]]
        set fa [concat $common [list [list $ts2 LISTOP c:ls $ts2 $origin $ts0 $origin SET $base1 X SET $id X]]]
        set fb [concat $common [list [list $ts2 LISTOP c:ls $ts2 $origin $ts0 $origin SET $base1 Y SET $id Y]]]
        lappend fa [list $ts3 LISTOP c:ls $ts3 $origin $ts0 $origin SET $base1 b SET $id n]
        lappend fb [list $ts3 LISTOP c:ls $ts3 $origin $ts0 $origin SET $base1 b SET $id n]
        mmc_inject_frames $A $B $origin $fa $fb
        assert_equal {n a b c d} [$A lrange c:ls 0 -1]
        assert_equal {n a b c d} [$B lrange c:ls 0 -1]
        mmc_wait_state $A $B $idA $idB match
        after 3000
        mmc_wait_state $A $B $idA $idB match
        assert_equal $before [status $A mm_divergence_detected]
        assert_equal OK [$A debug mm-digest-check]
    }

    test {MM content: an old DEL after an LSET of a base element keeps the list terms} {
        set ts0 [clock microseconds]
        set ts1 [expr {$ts0 + 1000}]
        set ts2 [expr {$ts0 + 2000}]
        set ts3 [expr {$ts0 + 3000}]
        set frames [list [list $ts0 RESTORE c:lr 0 $::mmc_lpayload] [list $ts2 LISTOP c:lr $ts2 $origin $ts0 $origin SET $base1 X] \
                        [list $ts3 LISTOP c:lr $ts3 $origin $ts0 $origin INS 777 n] [list $ts1 DEL c:lr]]
        mmc_inject_frames $A $B $origin $frames $frames
        assert_equal {n} [$A lrange c:lr 0 -1]
        assert_equal {n} [$B lrange c:lr 0 -1]
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
        mmc_wait_state $A $B $idA $idB match
    }
}

foreach {type a b rest check} {
    hash {HSET c:h f1 a f2 b} {HSET c:h f1 a} {{HSET c:h f3 c}} {hlen c:h}
    set {SADD c:s a b} {SADD c:s a} {{SADD c:s c}} {scard c:s}
    zset {ZADD c:z 1 a 2 b} {ZADD c:z 1 a} {{ZADD c:z 4 c}} {zscore c:z b}
    stream {XADD c:x 1-1 f a} {XADD c:x 1-2 f a} {{XADD c:x 2-1 f c}} {xrange c:x - +}
    pathhash {PHSET c:p /a FIELDS 2 f1 a f2 b} {PHSET c:p /a FIELDS 1 f1 a} {{PHSET c:p /b FIELDS 1 f3 c}} {phgetall c:p /a}
    string {SET c:st a} {SET c:st b} {{SET c:o x}} {get c:st}
    string-gone {SET c:d v} {DEL c:d} {{SET c:o y}} {exists c:d}
    string-gone-on-a {DEL c:d2} {SET c:d2 v} {{SET c:o z}} {exists c:d2}
    append {MMOP c:ap @TS @O APPEND xy} {MMOP c:ap @TS @O APPEND zz} {{MMOP c:ap @TS @O APPEND t}} {get c:ap}
    counter {MMOP c:in @TS @O INCRBY 5} {MMOP c:in @TS @O INCRBY 7} {{MMOP c:in @TS @O INCRBY 1}} {get c:in}
    hll {MMOP c:hl @TS @O PFADD a b} {MMOP c:hl @TS @O PFADD a} {{MMOP c:hl @TS @O PFADD c}} {pfcount c:hl}
} {
    mmc_mesh {
            test "MM content: other elements with the same key clock are a divergence ($type)" {
                set before [status $A mm_divergence_detected]
                mmc_inject $A $B $origin [clock microseconds] $a $b $rest
                assert_not_equal [$A {*}$check] [$B {*}$check]
                mmc_wait_state $A $B $idA $idB diverged
                assert_equal [status $A mm_applied_digest] [status $B mm_applied_digest]
                assert_equal [expr {$before + 1}] [status $A mm_divergence_detected]
            }

            test "MM content: the repair makes the nodes converge ($type)" {
                foreach n [list $A $B] {$n config set mm-divergence-repair yes}
                wait_for_condition 200 100 {
                    [$A {*}$check] eq [$B {*}$check] && [status $A mm_digest] eq [status $B mm_digest] &&
                    [mmc_digest_state $A $idB] eq {match} && [mmc_digest_state $B $idA] eq {match}
                } else {
                    fail "no convergence: A=[$A {*}$check] B=[$B {*}$check]"
                }
                if {[string match string-gone* $type]} {assert_equal {1 1} [list [$A {*}$check] [$B {*}$check]]}
                foreach n [list $A $B] {
                    $n config set mm-divergence-repair no
                    assert_equal OK [$n debug mm-digest-check]
                }
                wait_for_condition 100 100 {
                    [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
                } else {
                    fail "the links did not come back"
                }
            }
    }
}

mmc_mesh {
    test {MM content: a large string with other bytes and the same key clock is a divergence, and the repair makes the nodes converge} {
        set before [status $A mm_divergence_detected]
        set va [string repeat a 9000]
        set vb [string replace $va 5000 5000 b]
        mmc_inject $A $B $origin [clock microseconds] [list SET c:lg $va] [list SET c:lg $vb] {{SETRANGE c:lg 8000 tail}}
        assert_equal [$A strlen c:lg] [$B strlen c:lg]
        mmc_wait_state $A $B $idA $idB diverged
        assert_equal [expr {$before + 1}] [status $A mm_divergence_detected]
        foreach n [list $A $B] {$n config set mm-divergence-repair yes}
        wait_for_condition 200 100 {
            [$A get c:lg] eq [$B get c:lg] && [status $A mm_digest] eq [status $B mm_digest] &&
            [mmc_digest_state $A $idB] eq {match} && [mmc_digest_state $B $idA] eq {match}
        } else {
            fail "no convergence of the large string"
        }
        foreach n [list $A $B] {
            $n config set mm-divergence-repair no
            assert_equal OK [$n debug mm-digest-check]
        }
        assert_equal tail [$A getrange c:lg 8000 8003]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the links did not come back"
        }
    }
}

foreach side {A B} {
    mmc_mesh {
            test "MM content: with equal value clocks the key stays in the repair, also after a newer TTL clock of the side without it (key on $side)" {
                set t [clock microseconds]
                set key c:tg:$side
                set fk [list [list $t SET $key v] [list [expr {$t + 1}] SET c:o $side]]
                set fg [list [list $t DEL $key] [list [expr {$t + 1}] PEXPIREAT $key [expr {[clock milliseconds] + 1000000}]]]
                if {$side eq {A}} {mmc_inject_frames $A $B $origin $fk $fg} else {mmc_inject_frames $A $B $origin $fg $fk}
                assert_equal 1 [[set $side] exists $key]
                mmc_wait_state $A $B $idA $idB diverged
                foreach n [list $A $B] {$n config set mm-divergence-repair yes}
                wait_for_condition 200 100 {
                    [$A exists $key] == 1 && [$B exists $key] == 1 && [status $A mm_digest] eq [status $B mm_digest] &&
                    [mmc_digest_state $A $idB] eq {match} && [mmc_digest_state $B $idA] eq {match}
                } else {
                    fail "no convergence: A=[$A exists $key] B=[$B exists $key]"
                }
                foreach n [list $A $B] {
                    $n config set mm-divergence-repair no
                    assert_equal OK [$n debug mm-digest-check]
                }
                wait_for_condition 100 100 {
                    [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
                } else {
                    fail "the links did not come back"
                }
            }
    }
}

mmc_mesh {
    test {MM content: a repair whose ask to the origin is lost is asked again until the nodes converge} {
        foreach n [list $A $B] {assert_equal OK [$n debug mm-repair-reply-drop 1]}
        set t [clock microseconds]
        set key c:lost
        set fk [list [list $t SET $key v] [list [expr {$t + 1}] SET c:o A]]
        set fg [list [list $t DEL $key] [list [expr {$t + 1}] PEXPIREAT $key [expr {[clock milliseconds] + 1000000}]]]
        mmc_inject_frames $A $B $origin $fk $fg
        mmc_wait_state $A $B $idA $idB diverged
        set asks [expr {[status $A mm_divergence_repairs] + [status $B mm_divergence_repairs]}]
        foreach n [list $A $B] {$n config set mm-divergence-repair yes}
        wait_for_condition 300 100 {
            [$A exists $key] == 1 && [$B exists $key] == 1 && [status $A mm_digest] eq [status $B mm_digest] &&
            [mmc_digest_state $A $idB] eq {match} && [mmc_digest_state $B $idA] eq {match}
        } else {
            fail "no convergence after a lost ask: A=[$A exists $key] B=[$B exists $key]"
        }
        set dropped {DEBUG MM-REPAIR-REPLY-DROP: the ask}
        assert_equal 1 [expr {[count_log_message -1 $dropped] + [count_log_message 0 $dropped]}]
        assert_morethan_equal [expr {[status $A mm_divergence_repairs] + [status $B mm_divergence_repairs]}] [expr {$asks + 2}]
        foreach n [list $A $B] {
            $n config set mm-divergence-repair no
            $n debug mm-repair-reply-drop 0
            assert_equal OK [$n debug mm-digest-check]
        }
    }
}

mmc_mesh {
    test {MM content: with equal clocks the TTL of a key goes with its value in the repair} {
        set t [clock microseconds]
        set far [expr {[clock milliseconds] + 1000000}]
        set fa {}
        set fb {}
        foreach {key va vb} {c:et1 a b c:et2 b a} {
            lappend fa [list $t SET $key $va PXAT [expr {$far + [scan $va %c]}]]
            lappend fb [list $t SET $key $vb PXAT [expr {$far + [scan $vb %c]}]]
            incr t
        }
        lappend fa [list $t SET c:dv a]
        lappend fb [list $t SET c:dv b]
        mmc_inject_frames $A $B $origin $fa $fb
        mmc_wait_state $A $B $idA $idB diverged
        foreach n [list $A $B] {$n config set mm-divergence-repair yes}
        wait_for_condition 200 100 {
            [$A get c:dv] eq [$B get c:dv] && [mmc_digest_state $A $idB] eq {match} && [mmc_digest_state $B $idA] eq {match}
        } else {
            fail "no convergence of c:dv"
        }
        foreach n [list $A $B] {$n config set mm-divergence-repair no}
        foreach n [list $A $B] {
            foreach key {c:et1 c:et2} {
                assert_equal [expr {$far + [scan [$n get $key] %c]}] [$n pexpiretime $key]
            }
        }
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the links did not come back"
        }
    }
}

foreach {kind ins setid other} [list inserted {INS 777 n} "777:%T1%:$origin" {} "inserted, other values" {INS 777 n} "777:%T1%:$origin" Y \
                                     base {} $base1 {} "base, other values" {} $base1 Y] {
    mmc_mesh {
        set ::mmc_lpayload [mmc_list_payload $A]
            test "MM content: a lost LSET of a list element is a divergence ($kind)" {
                set key c:lv:[string map {{ } _ , {}} $kind]
                set before [status $A mm_divergence_detected]
                set ts0 [clock microseconds]
                set ts1 [expr {$ts0 + 1000}]
                set ts2 [expr {$ts0 + 2000}]
                set id [string map [list %T1% $ts1] $setid]
                set common [list [list $ts0 RESTORE $key 0 $::mmc_lpayload] [list $ts1 LISTOP $key $ts1 $origin $ts0 $origin {*}$ins SET $base1 b]]
                set fa [linsert $common end [list $ts2 LISTOP $key $ts2 $origin $ts0 $origin SET $id X]]
                set fb [linsert $common end [list $ts2 LISTOP $key $ts2 $origin $ts0 $origin SET [expr {$other eq {} ? $base999 : $id}] Y]]
                mmc_inject_frames $A $B $origin $fa $fb
                assert_not_equal [$A lrange $key 0 -1] [$B lrange $key 0 -1]
                assert_equal OK [$A debug mm-digest-check]
                assert_equal OK [$B debug mm-digest-check]
                mmc_wait_state $A $B $idA $idB diverged
                assert_equal [status $A mm_applied_digest] [status $B mm_applied_digest]
                assert_equal [expr {$before + 1}] [status $A mm_divergence_detected]
            }

            test "MM content: the repair makes the lists converge ($kind)" {
                foreach n [list $A $B] {$n config set mm-divergence-repair yes}
                wait_for_condition 200 100 {
                    [$A lrange $key 0 -1] eq [$B lrange $key 0 -1] && [status $A mm_digest] eq [status $B mm_digest] &&
                    [mmc_digest_state $A $idB] eq {match} && [mmc_digest_state $B $idA] eq {match}
                } else {
                    fail "no convergence: A=[$A lrange $key 0 -1] B=[$B lrange $key 0 -1]"
                }
                foreach n [list $A $B] {
                    $n config set mm-divergence-repair no
                    assert_equal OK [$n debug mm-digest-check]
                }
                wait_for_condition 100 100 {
                    [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
                } else {
                    fail "the links did not come back"
                }
            }
    }
}

foreach {kind ins setid values} [list "base ID" {} $base1 {X W Q R K} "inserted ID" {INS 777 n} "777:%T1%:$origin" {X}] {
    mmc_mesh {
        set max_age [lindex [$A config get mvcc-tombstone-max-age] 1]
            test "MM content: the repair makes the lists converge after the GC of the set clocks ($kind)" {
                set fa {}
                set fb {}
                set keys {}
                foreach v $values {
                    set key c:lg:[llength $ins]:$v
                    lappend keys $key
                    set ts0 [clock microseconds]
                    set ts1 [expr {$ts0 + 1000}]
                    set ts2 [expr {$ts0 + 2000}]
                    set id [string map [list %T1% $ts1] $setid]
                    set common [list [list $ts0 RESTORE $key 0 $::mmc_lpayload] [list $ts1 LISTOP $key $ts1 $origin $ts0 $origin {*}$ins SET $base1 b]]
                    lappend fa {*}$common [list $ts2 LISTOP $key $ts2 $origin $ts0 $origin SET $id $v]
                    lappend fb {*}$common [list $ts2 LISTOP $key $ts2 $origin $ts0 $origin SET $base999 Y]
                    after 3
                }
                mmc_inject_frames $A $B $origin $fa $fb
                mmc_wait_state $A $B $idA $idB diverged
                set gc [status $A mm_list_gc_removed]
                foreach n [list $A $B] {$n config set mvcc-tombstone-max-age 1}
                wait_for_condition 100 100 {
                    [status $A mm_list_gc_removed] >= $gc + [llength $values]
                } else {
                    fail "the set clocks were not removed"
                }
                foreach n [list $A $B] {$n config set mm-divergence-repair yes}
                wait_for_condition 200 100 {
                    [status $A mm_digest] eq [status $B mm_digest] &&
                    [mmc_digest_state $A $idB] eq {match} && [mmc_digest_state $B $idA] eq {match}
                } else {
                    fail "no convergence: A=[status $A mm_digest] B=[status $B mm_digest]"
                }
                foreach key $keys v $values {
                    assert_equal [$A lrange $key 0 -1] [$B lrange $key 0 -1]
                    if {$ins eq {}} { assert_equal [list a $v c d] [$B lrange $key 0 -1] }
                }
                foreach n [list $A $B] {
                    $n config set mm-divergence-repair no
                    $n config set mvcc-tombstone-max-age $max_age
                    assert_equal OK [$n debug mm-digest-check]
                }
                wait_for_condition 100 100 {
                    [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
                } else {
                    fail "the links did not come back"
                }
            }
    }
}
