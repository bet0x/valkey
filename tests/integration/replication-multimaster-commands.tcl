start_server {tags {"repl external:skip"}} {
start_server {overrides {save {}}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set nodeB_host [srv 0 host]
    set nodeB_port [srv 0 port]

    foreach n [list $nodeA $nodeB] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
    $nodeA replicaof add $nodeB_host $nodeB_port
    wait_for_condition 100 100 {
        [status $nodeA master_link_status] eq {up}
    } else {
        fail "nodeA did not connect to nodeB"
    }

    proc mm_key_state {r key} {
        set ttl [$r pttl $key]
        if {$ttl > 0} {set ttl "has-ttl"}
        set state [list [$r debug digest-value $key] [$r type $key] $ttl]
        if {[$r type $key] eq {hash}} {
            foreach f [lsort [$r hkeys $key]] {
                lappend state "$f:[expr {[lindex [$r httl $key FIELDS 1 $f] 0] > 0}]"
            }
        }
        if {[$r type $key] eq {stream}} {
            catch {lappend state [$r xinfo groups $key]}
        }
        return $state
    }

    proc mm_same_on_peer {nodeA nodeB keys} {
        foreach k $keys {
            if {[mm_key_state $nodeA $k] ne [mm_key_state $nodeB $k]} {return 0}
        }
        return 1
    }

    proc mm_check_command {nodeA nodeB name keys script} {
        test "MM command replicates to the peer: $name" {
            foreach k $keys { $nodeA del $k }
            uplevel 1 $script
            wait_for_condition 50 50 {
                [mm_same_on_peer $nodeA $nodeB $keys]
            } else {
                set detail {}
                foreach k $keys { lappend detail "$k A=[mm_key_state $nodeA $k] B=[mm_key_state $nodeB $k]" }
                fail "$name did not replicate: $detail"
            }
        }
    }

    mm_check_command $nodeA $nodeB {SET EX} {c:setex1} { $nodeA set c:setex1 v EX 100 }
    mm_check_command $nodeA $nodeB {SETEX} {c:setex2} { $nodeA setex c:setex2 100 v }
    mm_check_command $nodeA $nodeB {PSETEX} {c:psetex} { $nodeA psetex c:psetex 100000 v }
    mm_check_command $nodeA $nodeB {EXPIRE} {c:expire} { $nodeA set c:expire v; $nodeA expire c:expire 100 }
    mm_check_command $nodeA $nodeB {PEXPIRE} {c:pexpire} { $nodeA set c:pexpire v; $nodeA pexpire c:pexpire 100000 }
    mm_check_command $nodeA $nodeB {EXPIREAT} {c:expireat} { $nodeA set c:expireat v; $nodeA expireat c:expireat [expr {[clock seconds] + 100}] }
    mm_check_command $nodeA $nodeB {PERSIST} {c:persist} { $nodeA set c:persist v EX 100; $nodeA persist c:persist }
    mm_check_command $nodeA $nodeB {GETEX} {c:getex} { $nodeA set c:getex v; $nodeA getex c:getex EX 100 }
    mm_check_command $nodeA $nodeB {GETDEL} {c:getdel} { $nodeA set c:getdel v; $nodeA getdel c:getdel }
    mm_check_command $nodeA $nodeB {INCR} {c:incr} { $nodeA incr c:incr; $nodeA incr c:incr }
    mm_check_command $nodeA $nodeB {INCRBYFLOAT} {c:incrbyfloat} { $nodeA incrbyfloat c:incrbyfloat 1.5 }
    mm_check_command $nodeA $nodeB {APPEND} {c:append} { $nodeA append c:append ab; $nodeA append c:append cd }
    mm_check_command $nodeA $nodeB {SETRANGE} {c:setrange} { $nodeA set c:setrange hello; $nodeA setrange c:setrange 1 a }
    mm_check_command $nodeA $nodeB {list push and pop} {c:list} { $nodeA rpush c:list a b c; $nodeA lpop c:list }
    mm_check_command $nodeA $nodeB {LMOVE} {c:lsrc c:ldst} { $nodeA rpush c:lsrc a b; $nodeA lmove c:lsrc c:ldst left right }
    mm_check_command $nodeA $nodeB {BLPOP} {c:blpop} { $nodeA rpush c:blpop a b; $nodeA blpop c:blpop 1 }
    mm_check_command $nodeA $nodeB {HSET and HINCRBY} {c:hash} { $nodeA hset c:hash f v n 1; $nodeA hincrby c:hash n 2 }
    mm_check_command $nodeA $nodeB {SADD and SPOP} {c:set} { $nodeA sadd c:set a b c; $nodeA spop c:set }
    mm_check_command $nodeA $nodeB {ZADD and ZINCRBY} {c:zset} { $nodeA zadd c:zset 1 a 2 b; $nodeA zincrby c:zset 5 a }
    mm_check_command $nodeA $nodeB {ZADD INCR} {c:zincr} { $nodeA zadd c:zincr 1 a; $nodeA zadd c:zincr INCR 5 a; $nodeA zadd c:zincr XX INCR 2 a }
    mm_check_command $nodeA $nodeB {XADD} {c:stream} { $nodeA xadd c:stream * f v; $nodeA xadd c:stream * f w }
    mm_check_command $nodeA $nodeB {XDEL and XTRIM} {c:stream2} {
        set id [$nodeA xadd c:stream2 * f v]
        $nodeA xadd c:stream2 * f w
        $nodeA xadd c:stream2 * f x
        $nodeA xdel c:stream2 $id
        $nodeA xtrim c:stream2 maxlen 1
    }
    mm_check_command $nodeA $nodeB {PFADD} {c:hll} { $nodeA pfadd c:hll a b c }
    mm_check_command $nodeA $nodeB {RENAME} {c:ren1 c:ren2} { $nodeA set c:ren1 v; $nodeA rename c:ren1 c:ren2 }
    mm_check_command $nodeA $nodeB {COPY} {c:cp1 c:cp2} { $nodeA set c:cp1 v; $nodeA copy c:cp1 c:cp2 }
    mm_check_command $nodeA $nodeB {SUNIONSTORE} {c:su1 c:su2 c:su3} { $nodeA sadd c:su1 a; $nodeA sadd c:su2 b; $nodeA sunionstore c:su3 c:su1 c:su2 }
    mm_check_command $nodeA $nodeB {MULTI/EXEC} {c:tx1 c:tx2} {
        $nodeA multi
        $nodeA set c:tx1 a
        $nodeA incr c:tx2
        $nodeA exec
    }
    mm_check_command $nodeA $nodeB {EVAL} {c:ev1 c:ev2} {
        $nodeA eval {redis.call('set', KEYS[1], 'x'); redis.call('incr', KEYS[2])} 2 c:ev1 c:ev2
    }
    mm_check_command $nodeA $nodeB {HEXPIRE} {c:hfe} {
        $nodeA hset c:hfe f1 v1 f2 v2
        $nodeA hexpire c:hfe 100 FIELDS 1 f1
    }
    mm_check_command $nodeA $nodeB {HPERSIST} {c:hpersist} {
        $nodeA hset c:hpersist f1 v1
        $nodeA hexpire c:hpersist 100 FIELDS 1 f1
        $nodeA hpersist c:hpersist FIELDS 1 f1
    }
    mm_check_command $nodeA $nodeB {HSETEX} {c:hsetex} { $nodeA hsetex c:hsetex EX 100 FIELDS 1 f1 v1 }
    mm_check_command $nodeA $nodeB {HGETEX} {c:hgetex} {
        $nodeA hset c:hgetex f1 v1 f2 v2
        $nodeA hgetex c:hgetex EX 100 FIELDS 1 f2
    }
    mm_check_command $nodeA $nodeB {stream groups} {c:sgroup} {
        $nodeA xadd c:sgroup 1-1 f v
        $nodeA xadd c:sgroup 2-1 f w
        $nodeA xgroup create c:sgroup g1 0
        $nodeA xreadgroup GROUP g1 alice COUNT 2 STREAMS c:sgroup >
        $nodeA xack c:sgroup g1 1-1
        $nodeA xclaim c:sgroup g1 bob 0 2-1
    }
    mm_check_command $nodeA $nodeB {MOVE} {c:move} {
        $nodeA set c:move v
        $nodeA move c:move 10
    }

    test {MM command replicates to the peer: MOVE target DB} {
        wait_for_condition 50 50 {
            [$nodeB select 10; set v [$nodeB get c:move]; $nodeB select 9; set v] eq {v}
        } else {
            fail "MOVE target key is not on the peer"
        }
    }

    test {MM command replicates to the peer: FLUSHDB} {
        $nodeA set c:flush1 v
        $nodeA set c:flush2 v
        wait_for_condition 50 50 {
            [$nodeB exists c:flush1 c:flush2] == 2
        } else {
            fail "keys did not get to the peer before the flush"
        }
        $nodeA flushdb
        wait_for_condition 50 50 {
            [$nodeB dbsize] == 0
        } else {
            fail "FLUSHDB did not replicate: peer dbsize=[$nodeB dbsize]"
        }
        $nodeA set c:after_flush v
        wait_for_condition 50 50 {
            [$nodeB get c:after_flush] eq {v}
        } else {
            fail "a write after FLUSHDB did not replicate"
        }
    }

    test {MM node with a primary expires keys itself, also keys from an RDB, without a DEL to the peer} {
        $nodeB debug set-active-expire 0
        set before [$nodeA dbsize]
        $nodeB set c:expire v px 1000
        wait_for_condition 50 20 {
            [$nodeA dbsize] == $before + 1
        } else {
            fail "key with TTL did not replicate to nodeA"
        }
        $nodeA debug reload
        wait_for_condition 50 50 {
            [$nodeA dbsize] == $before
        } else {
            fail "nodeA did not expire the key"
        }
        after 200
        assert_equal [expr {$before + 1}] [$nodeB dbsize]
        $nodeB debug set-active-expire 1
    }

    test {MM node without a primary sends its writes with a clock} {
        set t0 [clock microseconds]
        after 2
        $nodeB set c:noprimary fromB
        wait_for_condition 50 20 {
            [$nodeA get c:noprimary] eq {fromB}
        } else {
            fail "write of nodeB did not replicate to nodeA"
        }
        set peer [valkey_client -1]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        catch {$peer rreplay 2222222222222222222222222222222222222222 9 1 $t0 set c:noprimary old}
        $peer close
        assert_equal fromB [$nodeA get c:noprimary]
        assert_equal fromB [$nodeB get c:noprimary]
    }

    test {MM command: SWAPDB is rejected with an error also on a node without a primary} {
        assert_error {MMNOREPL*} {$nodeB swapdb 9 10}
    }

    test {MM command: SWAPDB is rejected with an error} {
        assert_error {MMNOREPL*} {$nodeA swapdb 9 10}
    }
}
}
