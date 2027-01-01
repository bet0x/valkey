start_server {tags {"repl external:skip"} overrides {enable-module-command yes}} {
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
    test {MM command replicates to the peer: stream entries, the consumer groups stay on the node} {
        $nodeA del c:sgroup
        $nodeA xadd c:sgroup 1-1 f v
        $nodeA xadd c:sgroup 2-1 f w
        $nodeA xgroup create c:sgroup g1 0
        $nodeA xreadgroup GROUP g1 alice COUNT 2 STREAMS c:sgroup >
        $nodeA xack c:sgroup g1 1-1
        $nodeA xclaim c:sgroup g1 bob 0 2-1
        $nodeA xadd c:sgroup 3-1 f x
        wait_for_condition 50 50 {
            [$nodeB xrange c:sgroup - +] eq [$nodeA xrange c:sgroup - +]
        } else {
            fail "stream entries did not replicate: [$nodeB xrange c:sgroup - +]"
        }
        assert_equal {} [$nodeB xinfo groups c:sgroup]
        assert_equal {g1} [dict get [lindex [$nodeA xinfo groups c:sgroup] 0] name]
        assert_equal {2-1} [lindex [$nodeA xpending c:sgroup g1] 1]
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

    proc mm_cmdstat_calls {r cmd} {
        if {[regexp "cmdstat_$cmd:calls=(\\d+)" [$r info commandstats] -> n]} {return $n}
        return 0
    }

    test {MM node with a primary expires keys itself, also keys from an RDB, and sends the expire to the peer as MMEXPIRED, not as DEL} {
        $nodeB debug set-active-expire 0
        set before [$nodeA dbsize]
        set received [status $nodeB mm_expire_received]
        set expired [status $nodeB expired_keys]
        set dels [mm_cmdstat_calls $nodeB del]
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
        wait_for_condition 50 20 {
            [status $nodeB mm_expire_received] == $received + 1
        } else {
            fail "nodeB did not get the expire of nodeA"
        }
        assert_equal $before [$nodeB dbsize]
        assert_equal [expr {$expired + 1}] [status $nodeB expired_keys]
        assert_equal $dels [mm_cmdstat_calls $nodeB del]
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

    proc mm_next_rreplay {repl} {
        while 1 {
            set cmd [read_from_replication_stream $repl]
            if {$cmd eq {}} {fail "no RREPLAY frame in the replication stream"}
            if {[string tolower [lindex $cmd 0]] eq {rreplay}} {return $cmd}
        }
    }

    test {MM transaction and script go to the peer as one RREPLAY frame} {
        $nodeB select 9
        set repl [attach_to_replication_stream]
        $nodeB multi
        $nodeB set t:a 1
        $nodeB hset t:h f v
        $nodeB exec
        $nodeB eval {server.call('set', KEYS[1], '1'); server.call('sadd', KEYS[2], 'm')} 2 t:s1 t:s2
        set tx [mm_next_rreplay $repl]
        set script [mm_next_rreplay $repl]
        close_replication_stream $repl
        assert_match {rreplay * 9 * * MULTI 2 9 * 3 set t:a 1 9 * 4 hset t:h f v} $tx
        assert_match {rreplay * 9 * * MULTI 2 9 * 3 set t:s1 1 9 * 3 sadd t:s2 m} $script
        wait_for_condition 50 20 {
            [$nodeA get t:a] eq {1} && [$nodeA hget t:h f] eq {v} && [$nodeA get t:s1] eq {1} && [$nodeA sismember t:s2 m]
        } else {
            fail "the batch of nodeB did not replicate to nodeA"
        }
    }

    test {MM ZADD and GEOADD with NX, XX, GT or LT go to the peer with the changed members only} {
        $nodeB select 9
        $nodeB del c:zg c:geo
        $nodeB zadd c:zg 5 m 1 k
        $nodeB geoadd c:geo 13.361389 38.115556 pa
        set repl [attach_to_replication_stream]
        assert_equal 0 [$nodeB zadd c:zg GT 3 m 4 k]
        assert_equal 1 [$nodeB zadd c:zg NX 9 m 2 p]
        assert_equal 1 [$nodeB zadd c:zg XX CH 8 q 6 m]
        assert_equal 0 [$nodeB zadd c:zg LT 7 k 0 m]
        assert_equal 0 [$nodeB zadd c:zg GT CH -1 m]
        assert_equal 0 [$nodeB geoadd c:geo XX 15.087269 37.502669 ct 13.4 38.2 pa]
        $nodeB set c:zgend 1
        set got {}
        while 1 {
            set f [mm_next_rreplay $repl]
            set cmd [string tolower [lrange $f 5 end]]
            if {[lindex $cmd 1] eq {c:zgend}} break
            lappend got $cmd
        }
        close_replication_stream $repl
        assert_equal 5 [llength $got]
        assert_match {mmop c:zg * zadd gt 4 k} [lindex $got 0]
        assert_equal {zadd c:zg 2 p} [lindex $got 1]
        assert_equal {zadd c:zg 6 m} [lindex $got 2]
        assert_match {mmop c:zg * zadd lt 0 m} [lindex $got 3]
        assert_equal {zadd c:geo} [lrange [lindex $got 4] 0 1]
        assert_equal 4 [llength [lindex $got 4]]
        assert_equal pa [lindex $got 4 3]
        $nodeA select 9
        wait_for_condition 50 50 {
            [$nodeA zrange c:zg 0 -1 withscores] eq [$nodeB zrange c:zg 0 -1 withscores] &&
            [$nodeA debug digest-value c:geo] eq [$nodeB debug digest-value c:geo]
        } else {
            fail "the sorted set writes of nodeB did not replicate to nodeA"
        }
        assert_equal {m 0 p 2 k 4} [$nodeA zrange c:zg 0 -1 withscores]
    }

    test {MM HSETEX with KEEPTTL goes to the peer as HSETEX of each field with the TTL that it has} {
        $nodeB select 9
        $nodeB del c:hk
        set far [expr {[clock milliseconds] + 3600000}]
        $nodeB hsetex c:hk PXAT $far FIELDS 2 f1 a f2 b
        $nodeB hset c:hk f3 c
        set repl [attach_to_replication_stream]
        assert_equal 1 [$nodeB hsetex c:hk KEEPTTL FIELDS 4 f1 x f3 y f4 z f2 w]
        assert_equal 1 [$nodeB hsetex c:hk FXX KEEPTTL FIELDS 1 f3 v]
        set f [mm_next_rreplay $repl]
        set f2 [mm_next_rreplay $repl]
        close_replication_stream $repl
        assert_match "rreplay * 9 * * multi 3 9 * 8 hsetex c:hk pxat $far fields 1 f1 x 9 * 8 hsetex c:hk pxat $far fields 1 f2 w 9 * 8 hsetex c:hk fields 2 f3 y f4 z" [string tolower $f]
        assert_match {rreplay * 9 * * hsetex c:hk fields 1 f3 v} [string tolower $f2]
        $nodeA select 9
        wait_for_condition 50 50 {
            [mm_key_state $nodeA c:hk] eq [mm_key_state $nodeB c:hk] && [$nodeA hget c:hk f3] eq {v}
        } else {
            fail "the HSETEX of nodeB did not replicate to nodeA"
        }
        assert_equal [list $far -1 -1 $far] [$nodeA hpexpiretime c:hk FIELDS 4 f1 f3 f4 f2]
    }

    test {MM RREPLAY batch applies each command with its own clock} {
        set t0 [clock microseconds]
        after 2
        $nodeA set t:b3 local
        set t1 [clock microseconds]
        set peer [valkey_client -1]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        assert_equal 7 [$peer rreplay 3333333333333333333333333333333333333333 9 7 $t0 MULTI 3 9 $t0 3 set t:b3 old 9 $t1 3 set t:b4 new 9 [expr {$t1 + 1}] 3 set t:b5 new]
        $peer close
        assert_equal local [$nodeA get t:b3]
        assert_equal new [$nodeA get t:b4]
        assert_equal new [$nodeA get t:b5]
    }

    test {MM RREPLAY batch with a bad command count is rejected} {
        set ts [clock microseconds]
        set peer [valkey_client -1]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        catch {$peer rreplay 4444444444444444444444444444444444444444 9 1 $ts MULTI 2 9 $ts 3 set t:bad v}
        $peer close
        assert_equal 0 [$nodeA exists t:bad]
    }

    test {MM RREPLAY batch with a payload that does not apply after a valid command is all or nothing} {
        set origin 4545454545454545454545454545454545454545
        set i 0
        foreach bad [list \
            [list 6 MMOP t:half0 1000 $origin NEWOP x] \
            [list 6 MMOP t:half1 1000 {} INCRBY 5] \
            [list 4 MMFOLD t:half2 1000 notilde] \
            [list 3 MMEXPIRED t:half3 notanumber]] {
            set ts [clock microseconds]
            set peer [valkey_client -1]
            $peer select 9
            assert_equal OK [$peer replconf capa rreplay-peer]
            catch {$peer rreplay $origin 9 [incr i] $ts MULTI 2 9 $ts 3 set t:half$i v 9 $ts {*}$bad}
            $peer close
            assert_equal 0 [$nodeA exists t:half$i]
        }
        set ts [clock microseconds]
        set peer [valkey_client -1]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        assert_equal 10 [$peer rreplay $origin 9 10 $ts MULTI 2 9 $ts 3 set t:whole v 9 $ts 6 MMOP t:whole:n $ts $origin INCRBY 5]
        $peer close
        assert_equal v [$nodeA get t:whole]
        assert_equal 5 [$nodeA get t:whole:n]
    }

    # Apply frames to nodeA and nodeB in a different order, without relay between them. Each frame is {node origin ts cmd...}.
    proc mm_seq_frames {frames} {
        foreach n [list $::nodeA_seq $::nodeB_seq] {$n config set multi-master-no-forward yes}
        set peers [list [valkey_client -1] [valkey_client]]
        foreach p $peers {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        foreach f $frames {
            lassign $f node origin ts
            incr ::mm_seq_rid
            mm_peer_rreplay [lindex $peers $node] $origin 9 $::mm_seq_rid $ts {*}[lrange $f 3 end]
        }
        foreach p $peers {$p close}
        foreach n [list $::nodeA_seq $::nodeB_seq] {$n config set multi-master-no-forward no}
    }
    set ::nodeA_seq $nodeA
    set ::nodeB_seq $nodeB
    set ::mm_seq_rid 0
    set o0 5555555555555555555555555555555555555555
    set o1 6666666666666666666666666666666666666666
    set o2 7777777777777777777777777777777777777777

    test {MM concurrent list writes converge with the full value of one node} {
        set t [clock microseconds]
        set repairs [status $nodeB mvcc_sequence_repairs]
        mm_seq_frames [list \
            [list 0 $o0 [expr {$t + 100}] rpush q:l base] [list 1 $o0 [expr {$t + 100}] rpush q:l base] \
            [list 0 $o1 [expr {$t + 200}] lpush q:l a] [list 0 $o2 [expr {$t + 300}] lpush q:l b] \
            [list 1 $o2 [expr {$t + 300}] lpush q:l b] [list 1 $o1 [expr {$t + 200}] lpush q:l a]]
        wait_for_condition 50 20 {
            [$nodeA lrange q:l 0 -1] eq [$nodeB lrange q:l 0 -1]
        } else {
            fail "lists differ: [$nodeA lrange q:l 0 -1] and [$nodeB lrange q:l 0 -1]"
        }
        assert_equal {a b base} [lsort [$nodeA lrange q:l 0 -1]]
        assert_morethan [status $nodeB mvcc_sequence_repairs] $repairs
    }

    test {MM old DEL concurrent with a list write converges} {
        set t [clock microseconds]
        mm_seq_frames [list \
            [list 0 $o0 [expr {$t + 100}] rpush q:d base] [list 1 $o0 [expr {$t + 100}] rpush q:d base] \
            [list 0 $o1 [expr {$t + 200}] del q:d] [list 0 $o2 [expr {$t + 300}] lpush q:d x] \
            [list 1 $o2 [expr {$t + 300}] lpush q:d x] [list 1 $o1 [expr {$t + 200}] del q:d]]
        wait_for_condition 50 20 {
            [$nodeA lrange q:d 0 -1] eq [$nodeB lrange q:d 0 -1]
        } else {
            fail "lists differ: [$nodeA lrange q:d 0 -1] and [$nodeB lrange q:d 0 -1]"
        }
    }

    test {MM write of another type concurrent with list writes converges} {
        set t [clock microseconds]
        mm_seq_frames [list \
            [list 0 $o1 [expr {$t + 200}] hset q:t f v] [list 0 $o0 [expr {$t + 100}] rpush q:t a] \
            [list 0 $o2 [expr {$t + 300}] rpush q:t b] \
            [list 1 $o0 [expr {$t + 100}] rpush q:t a] [list 1 $o2 [expr {$t + 300}] rpush q:t b] \
            [list 1 $o1 [expr {$t + 200}] hset q:t f v]]
        wait_for_condition 50 20 {
            [$nodeA type q:t] eq {list} && [$nodeB type q:t] eq {list} && [$nodeA lrange q:t 0 -1] eq [$nodeB lrange q:t 0 -1]
        } else {
            fail "keys differ: [$nodeA type q:t] [$nodeB type q:t] [$nodeA debug digest-value q:t] [$nodeB debug digest-value q:t]"
        }
        assert_equal {list} [$nodeB type q:t]
    }

    test {MM concurrent stream writes converge with the full value of one node} {
        set t [clock microseconds]
        mm_seq_frames [list \
            [list 0 $o0 [expr {$t + 100}] xadd q:s 1-1 f base] [list 1 $o0 [expr {$t + 100}] xadd q:s 1-1 f base] \
            [list 0 $o1 [expr {$t + 200}] xadd q:s 2-1 f a] [list 0 $o2 [expr {$t + 300}] xadd q:s 3-1 f b] \
            [list 1 $o2 [expr {$t + 300}] xadd q:s 3-1 f b] [list 1 $o1 [expr {$t + 200}] xadd q:s 2-1 f a]]
        wait_for_condition 50 20 {
            [$nodeA xrange q:s - +] eq [$nodeB xrange q:s - +]
        } else {
            fail "streams differ: [$nodeA xrange q:s - +] and [$nodeB xrange q:s - +]"
        }
    }

    test {MM list write older than a full key write is dropped without a repair} {
        set t [clock microseconds]
        set repairs [status $nodeB mvcc_sequence_repairs]
        mm_seq_frames [list \
            [list 0 $o0 [expr {$t + 100}] rpush q:o base] [list 1 $o0 [expr {$t + 100}] rpush q:o base] \
            [list 0 $o1 [expr {$t + 300}] del q:o] [list 1 $o1 [expr {$t + 300}] del q:o] \
            [list 0 $o2 [expr {$t + 200}] lpush q:o x] [list 1 $o2 [expr {$t + 200}] lpush q:o x]]
        assert_equal 0 [$nodeA exists q:o]
        assert_equal 0 [$nodeB exists q:o]
        assert_equal $repairs [status $nodeB mvcc_sequence_repairs]
    }

    test {MM command: SWAPDB is rejected with an error also on a node without a primary} {
        assert_error {MMNOREPL*} {$nodeB swapdb 9 10}
    }

    test {MM command: SWAPDB is rejected with an error} {
        assert_error {MMNOREPL*} {$nodeA swapdb 9 10}
    }

    test {MM command: SWAPDB is rejected also in a transaction, a script and a function} {
        $nodeA select 9
        $nodeA set mm:swap:9 nine
        $nodeA select 10
        $nodeA set mm:swap:10 ten
        $nodeA select 9
        $nodeA multi
        catch {$nodeA swapdb 9 10} err
        assert_match {*MMNOREPL*} $err
        assert_error {EXECABORT*} {$nodeA exec}
        assert_error {*MMNOREPL*} {$nodeA eval {return redis.call('swapdb', 9, 10)} 0}
        assert_error {*MMNOREPL*} {$nodeA eval "#!lua\nreturn redis.call('swapdb', 9, 10)" 0}
        $nodeA function load replace {#!lua name=mmswap
            server.register_function('mmswap', function() return server.call('swapdb', 9, 10) end)
        }
        assert_error {*MMNOREPL*} {$nodeA fcall mmswap 0}
        $nodeA function delete mmswap
        set misc_module [file normalize tests/modules/misc.so]
        if {[file exists $misc_module]} {
            $nodeA module load $misc_module
            assert_error {*MMNOREPL*} {$nodeA test.rm_call swapdb 9 10}
            $nodeA module unload misc
        }
        assert_equal nine [$nodeA get mm:swap:9]
        $nodeA select 10
        assert_equal ten [$nodeA get mm:swap:10]
        $nodeA select 9
    }

    # Apply the frames {cmd...} of origin o0 to one node only, with the clock ts and the replay ids from rid.
    proc mm_inject {node rid ts frames} {
        $node config set multi-master-no-forward yes
        set p [valkey_client [expr {$node eq $::nodeA_seq ? -1 : 0}]]
        $p select 9
        assert_equal OK [$p replconf capa rreplay-peer]
        foreach f $frames {
            mm_peer_rreplay $p $::mm_seq_o0 9 $rid $ts {*}$f
            incr rid
        }
        $p close
        $node config set multi-master-no-forward no
    }

    # Run setup on nodeA, then a write of another origin (frames) and script on nodeA at the same time: the write gets to nodeB before script and to nodeA after it.
    # All keys (db 9) and the keys of db 10 must then be the same on both nodes.
    proc mm_derived_check {nodeA nodeB name keys db10_keys setup frames script} {
        test "MM write from other keys converges with a concurrent write to a source key: $name" {
            foreach k $keys { $nodeA del $k }
            $nodeA select 10
            foreach k $db10_keys { $nodeA del $k }
            $nodeA select 9
            uplevel 1 $setup
            wait_for_condition 50 50 {
                [mm_same_on_peer $nodeA $nodeB $keys]
            } else {
                fail "the setup of $name did not replicate"
            }
            set ts [clock microseconds]
            set rid [incr ::mm_seq_rid]
            incr ::mm_seq_rid [llength $frames]
            after 2
            mm_inject $nodeB $rid $ts $frames
            uplevel 1 $script
            mm_inject $nodeA $rid $ts $frames
            wait_for_condition 50 50 {
                [mm_same_on_peer $nodeA $nodeB $keys] &&
                [$nodeA select 10; $nodeB select 10; set same [mm_same_on_peer $nodeA $nodeB $db10_keys]; $nodeA select 9; $nodeB select 9; set same]
            } else {
                set detail {}
                foreach k $keys { lappend detail "$k A=[mm_key_state $nodeA $k] B=[mm_key_state $nodeB $k]" }
                fail "$name did not converge: $detail"
            }
        }
    }
    set ::mm_seq_o0 $o0

    mm_derived_check $nodeA $nodeB {SUNIONSTORE} {d:s1 d:s2 d:dst} {} {
        $nodeA sadd d:s1 a b
        $nodeA sadd d:s2 c
    } {{sadd d:s1 x} {srem d:s2 c}} {
        $nodeA sunionstore d:dst d:s1 d:s2
        assert_equal {a b c} [lsort [$nodeA smembers d:dst]]
    }
    mm_derived_check $nodeA $nodeB {RENAME of a hash} {d:h1 d:h2} {} {
        $nodeA hset d:h1 f v
    } {{hset d:h1 g w}} {
        $nodeA rename d:h1 d:h2
    }
    mm_derived_check $nodeA $nodeB {SMOVE keeps the concurrent element writes} {d:sm1 d:sm2} {} {
        $nodeA sadd d:sm1 m n
        $nodeA sadd d:sm2 z
    } {{srem d:sm1 m} {sadd d:sm2 y}} {
        $nodeA smove d:sm1 d:sm2 m
    }
    test {MM write from other keys: SMOVE keeps the member that another node added to the destination} {
        assert_equal {m y z} [lsort [$nodeA smembers d:sm2]]
        assert_equal {m y z} [lsort [$nodeB smembers d:sm2]]
        assert_equal {n} [$nodeB smembers d:sm1]
    }
    # A list move of a node without list IDs (as is in the frame) where one key loses a type conflict: the source gets
    # the pop, and the destination the full value of one node (the frame does not have the moved element).
    foreach {name frame src dst popped} {
        lmove {lmove d:lm1 d:lm2 left right} d:lm1 d:lm2 {b c}
        lmove {lmove d:lm1 d:lm2 right left} d:lm1 d:lm2 {a b}
        rpoplpush {rpoplpush d:lm1 d:lm2} d:lm1 d:lm2 {a b}
    } {
        mm_derived_check $nodeA $nodeB "$frame of a node without list IDs and a newer write of another type to the destination" {d:lm1 d:lm2} {} {
            $nodeA rpush d:lm1 a b c
        } [list $frame] {
            $nodeA hset d:lm2 f v
        }
        test "MM write from other keys: $frame where the destination loses a type conflict pops the source" {
            assert_equal [list $popped hash] [list [$nodeA lrange $src 0 -1] [$nodeA type $dst]]
            assert_equal [list $popped hash] [list [$nodeB lrange $src 0 -1] [$nodeB type $dst]]
        }
    }
    mm_derived_check $nodeA $nodeB {RPOPLPUSH of a node without list IDs and a newer write of another type to the source} {d:lm3 d:lm4} {} {
        $nodeA rpush d:lm3 a b
        $nodeA rpush d:lm4 z
    } {{rpoplpush d:lm3 d:lm4}} {
        $nodeA del d:lm3
        $nodeA hset d:lm3 f v
    }
    test {MM write from other keys: RPOPLPUSH where the source loses a type conflict gives the destination of one node} {
        assert_equal {hash z} [list [$nodeA type d:lm3] [$nodeA lrange d:lm4 0 -1]]
        assert_equal {hash z} [list [$nodeB type d:lm3] [$nodeB lrange d:lm4 0 -1]]
    }
    set repairs [status $nodeA mvcc_sequence_repairs]
    mm_derived_check $nodeA $nodeB {LMOVE of a node without list IDs and newer writes of another type to both keys} {d:lm5 d:lm6} {} {
        $nodeA rpush d:lm5 a
    } {{lmove d:lm5 d:lm6 left left}} {
        $nodeA del d:lm5
        $nodeA hset d:lm5 f v
        $nodeA hset d:lm6 g w
    }
    test {MM write from other keys: LMOVE where both keys lose a type conflict changes nothing} {
        assert_equal {hash hash} [list [$nodeA type d:lm5] [$nodeA type d:lm6]]
        assert_equal $repairs [status $nodeA mvcc_sequence_repairs]
    }
    mm_derived_check $nodeA $nodeB {COPY to another database} {d:cp} {d:cp} {
        $nodeA set d:cp v
    } {{set d:cp w}} {
        $nodeA copy d:cp d:cp DB 10
    }
    mm_derived_check $nodeA $nodeB {MOVE} {d:mv} {d:mv} {
        $nodeA set d:mv v
    } {{set d:mv w}} {
        $nodeA move d:mv 10
    }
    mm_derived_check $nodeA $nodeB {SORT STORE and a push in the same transaction} {d:so d:sol} {} {
        $nodeA sadd d:so b a
    } {{sadd d:so x}} {
        $nodeA multi
        $nodeA sort d:so ALPHA STORE d:sol
        $nodeA rpush d:sol z
        $nodeA exec
        assert_equal {a b z} [$nodeA lrange d:sol 0 -1]
    }
    mm_derived_check $nodeA $nodeB {ZUNIONSTORE in a script} {d:z1 d:zdst} {} {
        $nodeA zadd d:z1 1 a 2 b
    } {{zadd d:z1 5 c}} {
        $nodeA eval {server.call('zunionstore', KEYS[2], 1, KEYS[1])} 2 d:z1 d:zdst
    }

    mm_derived_check $nodeA $nodeB {ZPOPMIN with a concurrent ZADD of a lower score} {d:zp} {} {
        $nodeA zadd d:zp 5 a 6 b 7 c
    } {{zadd d:zp 1 low}} {
        assert_equal {a 5 b 6} [$nodeA zpopmin d:zp 2]
    }

    $nodeA sadd d:pay b
    set spay [$nodeA dump d:pay]
    $nodeA del d:pay
    mm_derived_check $nodeA $nodeB {RESTORE of another node and a newer SADD to a key that was a list} {d:wl} {} {
        $nodeA rpush d:wl x y
        $nodeA del d:wl
        $nodeA sadd d:wl a
    } [list [list restore d:wl 0 $spay replace]] {
        $nodeA sadd d:wl c
    }
    test {MM write from other keys: an old RESTORE keeps the newer SADD of a key that was a list} {
        assert_equal {b c} [lsort [$nodeA smembers d:wl]]
        assert_equal {b c} [lsort [$nodeB smembers d:wl]]
    }
    set far [expr {[clock milliseconds] + 3600000}]
    mm_derived_check $nodeA $nodeB {SET with a TTL of another node and a newer RPUSH} {d:tl} {} {
        $nodeA rpush d:tl a
        $nodeA pexpireat d:tl [expr {$far - 1000}]
    } [list [list set d:tl v pxat $far]] {
        $nodeA rpush d:tl b
    }
    test {MM write from other keys: an old SET of another type gives its TTL to a list with a newer RPUSH} {
        assert_equal [list b $far] [list [$nodeA lrange d:tl 0 -1] [$nodeA pexpiretime d:tl]]
        assert_equal [list b $far] [list [$nodeB lrange d:tl 0 -1] [$nodeB pexpiretime d:tl]]
    }
    mm_derived_check $nodeA $nodeB {RESTORE of a set of another node and a newer RPUSH} {d:rl} {} {
        $nodeA rpush d:rl a
        $nodeA pexpireat d:rl $far
    } [list [list restore d:rl 0 $spay replace]] {
        $nodeA rpush d:rl b
    }
    test {MM write from other keys: an old RESTORE of another type is an old delete of a list} {
        assert_equal {b -1} [list [$nodeA lrange d:rl 0 -1] [$nodeA pexpiretime d:rl]]
        assert_equal {b -1} [list [$nodeB lrange d:rl 0 -1] [$nodeB pexpiretime d:rl]]
    }
    mm_derived_check $nodeA $nodeB {ZPOPMAX of all members with a concurrent ZADD} {d:zpa} {} {
        $nodeA zadd d:zpa 1 a 2 b
    } {{zadd d:zpa 9 high}} {
        $nodeA zpopmax d:zpa 5
        assert_equal 0 [$nodeA exists d:zpa]
    }
    mm_derived_check $nodeA $nodeB {ZMPOP and BZPOPMIN with a concurrent ZADD} {d:zm1 d:zm2} {} {
        $nodeA zadd d:zm1 5 a 6 b
        $nodeA zadd d:zm2 5 x 6 y
    } {{zadd d:zm1 1 low} {zadd d:zm2 1 low}} {
        assert_equal {d:zm1 {{a 5}}} [$nodeA zmpop 2 d:zm1 d:zm2 MIN]
        assert_equal {d:zm2 x 5} [$nodeA bzpopmin d:zm2 0]
    }
    mm_derived_check $nodeA $nodeB {ZREMRANGEBYSCORE, BYRANK and BYLEX with concurrent ZADDs} {d:zr d:zl} {} {
        $nodeA zadd d:zr 1 a 2 b 3 c 4 d
        $nodeA zadd d:zl 0 a 0 b 0 c 0 d
    } {{zadd d:zr 2 new} {zadd d:zr 0 first} {zadd d:zl 0 bb}} {
        assert_equal 1 [$nodeA zremrangebyscore d:zr 2 2]
        assert_equal 1 [$nodeA zremrangebyrank d:zr 0 0]
        assert_equal 2 [$nodeA zremrangebylex d:zl {[b} {[c}]
    }
    mm_derived_check $nodeA $nodeB {ZPOPMIN of more than one batch in a transaction} {d:zb} {} {
        set args {}
        for {set i 0} {$i < 2500} {incr i} { lappend args $i m$i }
        $nodeA zadd d:zb {*}$args
    } {{zadd d:zb -1 low}} {
        $nodeA multi
        $nodeA zpopmin d:zb 2100
        $nodeA zremrangebyrank d:zb 0 9
        $nodeA exec
        assert_equal 390 [$nodeA zcard d:zb]
    }

    mm_derived_check $nodeA $nodeB {SETRANGE with a concurrent SET} {d:sr} {} {
        $nodeA set d:sr hello
    } {{set d:sr HELLO-WORLD}} {
        assert_equal 5 [$nodeA setrange d:sr 0 X]
    }
    mm_derived_check $nodeA $nodeB {SETBIT and BITFIELD with a concurrent SET} {d:sb d:bf} {} {
        $nodeA set d:sb a
        $nodeA set d:bf ab
    } {{set d:sb zz} {set d:bf qq}} {
        $nodeA setbit d:sb 0 1
        $nodeA bitfield d:bf INCRBY u8 0 1
    }
    mm_derived_check $nodeA $nodeB {PFADD with a concurrent PFADD} {d:pf} {} {
        $nodeA pfadd d:pf a b
    } {{pfadd d:pf x y z}} {
        assert_equal 1 [$nodeA pfadd d:pf c]
    }

    test {MM command: a partial string write keeps the TTL on the peer} {
        $nodeA set d:st abc PX 100000
        assert_equal 3 [$nodeA setrange d:st 1 Z]
        wait_for_condition 50 50 {
            [$nodeB get d:st] eq {aZc}
        } else {
            fail "SETRANGE did not replicate"
        }
        assert_morethan [$nodeB pttl d:st] 0
    }

    # A script on the origin keeps the cached argument (embstr), as on an upstream primary. The peer gets the command
    # as a replica of an upstream primary gets it.
    test {MM command: a replayed string value has the encoding of the value on the origin} {
        set keys {c:enc:set c:enc:setex c:enc:psetex c:enc:setnx c:enc:getset c:enc:setget c:enc:m1 c:enc:m2 c:enc:mnx1 c:enc:mnx2 c:enc:short c:enc:append c:enc:multi c:enc:lua c:enc:float}
        foreach k $keys { $nodeA del $k }
        $nodeA set c:enc:set 12345
        $nodeA setex c:enc:setex 100 777
        $nodeA psetex c:enc:psetex 100000 -88
        $nodeA setnx c:enc:setnx 4
        $nodeA set c:enc:getset x
        $nodeA getset c:enc:getset 99
        $nodeA set c:enc:setget 5 GET
        $nodeA mset c:enc:m1 42 c:enc:m2 abc
        $nodeA msetnx c:enc:mnx1 7 c:enc:mnx2 8
        $nodeA set c:enc:short "a short value"
        $nodeA append c:enc:append 555
        $nodeA multi
        $nodeA set c:enc:multi 31
        $nodeA exec
        $nodeA eval {redis.call('set', KEYS[1], '64')} 1 c:enc:lua
        $nodeA set c:enc:float 1.5
        wait_for_condition 50 50 {
            [$nodeB get c:enc:float] eq {1.5}
        } else {
            fail "the writes did not replicate"
        }
        set gotA {}
        set gotB {}
        foreach k $keys {
            lappend gotA [$nodeA object encoding $k]
            lappend gotB [$nodeB object encoding $k]
        }
        assert_equal {int int int int int int int embstr int int embstr int int embstr embstr} $gotA
        assert_equal {int int int int int int int embstr int int embstr int int int embstr} $gotB
    }

    test {MM command: the two nodes have the same data} {
        wait_for_digest_match [list $nodeA $nodeB]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    test {MM origin ID stays the same after a restart from RDB} {
        set id [status r mm_origin_id]
        set runid [status r run_id]
        r select 9
        r set o:k v
        r save
        restart_server 0 true false
        assert_equal $id [status r mm_origin_id]
        assert_not_equal $runid [status r run_id]
        r select 9
        assert_equal v [r get o:k]
    }

    test {MM frame of this origin from before the restart is applied, a frame of this process is not} {
        set id [status r mm_origin_id]
        set ts [clock microseconds]
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        $peer rreplay $id 9 1 $ts set o:old v
        $peer rreplay $id 9 [expr {$ts * 4}] $ts set o:new v
        $peer close
        assert_equal v [r get o:old]
        assert_equal 0 [r exists o:new]
    }

    test {MM node uses a new origin ID when a replica announces its ID} {
        set id [status r mm_origin_id]
        set c [valkey_client]
        catch {$c replconf uuid $id}
        $c close
        assert_not_equal $id [status r mm_origin_id]
        verify_log_message 0 "*has the multi-master origin ID of this node*" 0
    }

    test {MM frame with a clock ahead of the local time is applied, counted and logged} {
        set before [status r mvcc_clock_ahead_frames]
        set ts [expr {[clock microseconds] + 10000000}]
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        $peer rreplay 8888888888888888888888888888888888888888 9 1 $ts set o:ahead v
        $peer close
        r select 9
        assert_equal v [r get o:ahead]
        assert_equal [expr {$before + 1}] [status r mvcc_clock_ahead_frames]
        assert_morethan [status r mvcc_clock_ahead_us] 5000000
        verify_log_message 0 "*is * ms ahead of the local time*" 0
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes multi-master-origin-id 0123456789abcdef0123456789abcdef01234567}} {
    test {MM origin ID from the multi-master-origin-id config} {
        assert_equal 0123456789abcdef0123456789abcdef01234567 [status r mm_origin_id]
        assert_error {*multi-master-origin-id*} {r config set multi-master-origin-id 0123456789abcdef0123456789abcdef01234568}
    }
}

proc mm_log_ms {line} {
    if {![regexp {(\d+) (\w+) (\d+) (\d+):(\d+):(\d+)\.(\d+)} $line -> d mon y h m sec ms]} {return -1}
    return [expr {(([scan $h %d] * 60 + [scan $m %d]) * 60 + [scan $sec %d]) * 1000 + [scan $ms %d]}]
}

# The start-up write of mm-node.local waits for the disk (the gen of the process must be on the disk before a link or a
# write), the writes of commands flush in the background. With a flush delay of 3 s the node gets ready only after the
# flush, and the first reply shows the gen of the process as flushed; CONFIG SET dir still returns at once. The node has
# no data and a configured origin ID, so the gen of the next process comes only from mm-node.local.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes enable-protected-configs yes mm-node-fsync-delay 3000000 multi-master-origin-id 7a6e0d3c5b4a39281706f5e4d3c2b1a098877665}} {
    test {MM node: the gen of the process is on the disk before the node takes a link, also after a crash restart} {
        set gen [status r mm_data_gen]
        assert_morethan $gen 0
        assert_equal $gen [status r mm_data_gen_synced]
        set dir [lindex [r config get dir] 1]
        assert_equal "gen $gen" [lindex [split [exec cat $dir/mm-node.local] "\n"] 1]
        assert_equal 0 [file exists $dir/mm-node.local.tmp]
        r set mm:gen:k v
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        assert_equal [expr {$gen + 1}] [status r mm_data_gen]
        assert_equal [expr {$gen + 1}] [status r mm_data_gen_synced]
        set log [srv 0 stdout]
        set init [mm_log_ms [lindex [split [exec grep "Server initialized" $log] "\n"] end]]
        set ready [mm_log_ms [lindex [split [exec grep "Ready to accept connections" $log] "\n"] end]]
        assert_morethan_equal [expr {$ready - $init}] 2900
    }

    test {MM node flushes mm-node.local to the disk in the background after CONFIG SET dir} {
        set dir [lindex [r config get dir] 1]
        assert_equal [status r mm_origin_id] [lindex [split [exec cat $dir/mm-node.local] "\n"] 0]
        set new $dir/moved
        file mkdir $new
        set t0 [clock milliseconds]
        assert_equal OK [r config set dir $new]
        assert_equal PONG [r ping]
        assert_range [expr {[clock milliseconds] - $t0}] 0 1500
        assert_equal [status r mm_origin_id] [lindex [split [exec cat $new/mm-node.local] "\n"] 0]
        r config set mm-node-fsync-delay 0
        r config set dir $dir
    }
}

# A power loss during a write in place of mm-node.local can leave it empty or with a part of the content. The node has no data and
# a configured origin ID, so its gen comes only from the files. Without mm-node.local the count starts again, also if the copy is there.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes multi-master-origin-id 7a6e0d3c5b4a39281706f5e4d3c2b1a098877666}} {
    proc mm_node_damage {code} {
        set file [file join [lindex [r config get dir] 1] mm-node.local]
        exec kill -9 [srv 0 pid]
        set fd [open $file r]
        set text [read $fd]
        close $fd
        uplevel 1 [list apply $code $file $text]
        restart_server 0 true false
    }

    test {MM node: a node with a damaged mm-node.local after a power loss keeps the count of its processes} {
        set gen [status r mm_data_gen]
        mm_node_damage {{file text} {close [open $file w]}}
        assert_equal [expr {$gen + 1}] [status r mm_data_gen]
        verify_log_message 0 "*mm-node.local is damaged*" 0
        mm_node_damage {{file text} {
            set fd [open $file w]
            puts -nonewline $fd [string range $text 0 end-30]
            close $fd
        }}
        assert_equal [expr {$gen + 2}] [status r mm_data_gen]
        set lines [count_log_message 0 "mm-node.local is damaged"]
        mm_node_damage {{file text} {}}
        assert_equal [expr {$gen + 3}] [status r mm_data_gen]
        assert_equal $lines [count_log_message 0 "mm-node.local is damaged"]
        mm_node_damage {{file text} {file delete $file}}
        assert_equal $gen [status r mm_data_gen]
    }
}

# The state files repl-masters.local and mm-mesh.local: with a slow fsync (shim), the commands return at once, the
# writes and removes occur in order in the background, a write goes to the dir of the time of the command, and a
# shutdown waits for the writes (with a shorter delay: the test kills a server that needs 10 s). The unload of the Lua
# engine in the shutdown also waits for the lazy free thread, so the test also checks the log line of the wait (a build
# without Lua has only this wait).
set mm_fsync_file [tmpfile fsync_delay]
start_server_with_fsync_delay $mm_fsync_file {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes}} {
    test {MM node writes its state files in the background, in order, and a shutdown waits for them} {
        set dir [lindex [r config get dir] 1]
        set p1 [find_available_port $::baseport $::portcount]
        set p2 [expr {$p1 + 1}]
        mm_fsync_delay_set $mm_fsync_file 1000000

        set t0 [clock milliseconds]
        assert_equal OK [r replicaof add 127.0.0.1 $p1]
        assert_equal OK [r replicaof remove 127.0.0.1 $p1]
        assert_equal PONG [r ping]
        assert_range [expr {[clock milliseconds] - $t0}] 0 800
        after 3000
        assert_equal 0 [file exists $dir/repl-masters.local.tmp]
        assert_equal 0 [file exists $dir/repl-masters.local]

        set new $dir/moved
        file mkdir $new
        set t0 [clock milliseconds]
        assert_equal OK [r replicaof add 127.0.0.1 $p2]
        assert_equal OK [r config set dir $new]
        assert_range [expr {[clock milliseconds] - $t0}] 0 800
        wait_for_condition 100 100 {
            [file exists $dir/repl-masters.local]
        } else {
            fail "the state file is not in the dir of the time of the command"
        }
        assert_equal "127.0.0.1|$p2" [string trim [exec cat $dir/repl-masters.local]]
        assert_equal 0 [file exists $new/repl-masters.local]
        assert_equal OK [r config set dir $dir]

        set p3 [expr {$p1 + 2}]
        mm_fsync_delay_set $mm_fsync_file 500000
        assert_equal OK [r replicaof add 127.0.0.1 $p1]
        assert_equal OK [r replicaof add 127.0.0.1 $p3]
        assert_equal OK [r replicaof remove 127.0.0.1 $p3]
        set lines [count_log_lines 0]
        restart_server 0 true false
        mm_fsync_delay_set $mm_fsync_file 0
        verify_log_message 0 "*Waiting for the background writes of the multi-master state files*" $lines
        assert_equal "127.0.0.1|$p2\n127.0.0.1|$p1" [string trim [exec cat $dir/repl-masters.local]]
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes enable-protected-configs yes}} {
    start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes enable-protected-configs yes}} {
        set dir0 [lindex [R 0 config get dir] 1]
        set dir1 [lindex [R 1 config get dir] 1]

        test {MM node keeps its origin ID in mm-node.local, also after a new origin ID} {
            assert_equal [status r mm_origin_id] [lindex [split [exec cat $dir0/mm-node.local] "\n"] 0]
            set id [status r mm_origin_id]
            set c [valkey_client]
            catch {$c replconf uuid $id}
            $c close
            assert_not_equal $id [status r mm_origin_id]
            assert_equal [status r mm_origin_id] [lindex [split [exec cat $dir0/mm-node.local] "\n"] 0]
        }

        test {MM node does not start in the dir of another multi-master node} {
            set port [find_available_port $::baseport $::portcount]
            set log $dir0/second.log
            assert_equal 1 [catch {exec $::VALKEY_SERVER_BIN --port $port --dir $dir0 --active-replica yes --multi-master yes --logfile $log}]
            assert_match "*The dir of this node is used by another multi-master node*" [exec cat $log]
            assert_equal PONG [r ping]
        }

        test {MM node refuses CONFIG SET dir and CONFIG SET multi-master yes with the dir of another multi-master node} {
            assert_equal OK [R 0 config set dir $dir0]
            assert_equal OK [R 0 config set dir $dir0/.]
            assert_error "*used by another multi-master node*" {R 0 config set dir $dir1}
            assert_equal $dir0 [lindex [R 0 config get dir] 1]
            assert_equal 0 [count_log_message 0 "Failed restoring"]
            assert_equal [status r mm_origin_id] [lindex [split [exec cat $dir0/mm-node.local] "\n"] 0]
            set new $dir0/moved
            file mkdir $new
            assert_equal OK [R 0 config set dir $new]
            assert_equal [status r mm_origin_id] [lindex [split [exec cat $new/mm-node.local] "\n"] 0]
            assert_equal OK [R 1 config set dir $dir0]
            assert_equal OK [R 1 config set dir $dir1]
            assert_equal OK [R 0 config set dir $dir0]
            assert_equal OK [R 1 config set multi-master no]
            assert_equal OK [R 1 config set dir $dir0]
            assert_error "*used by another multi-master node*" {R 1 config set multi-master yes}
            assert_equal no [lindex [R 1 config get multi-master] 1]
            assert_equal OK [R 1 config set dir $dir1]
            assert_equal OK [R 1 config set multi-master yes]
        }

        test {MM node that fails to lock the dir in CONFIG SET active-replica yes multi-master yes keeps both values} {
            assert_equal OK [R 1 config set multi-master no]
            assert_equal OK [R 1 config set active-replica no]
            assert_equal OK [R 1 config set dir $dir0]
            assert_error "*used by another multi-master node*" {R 1 config set active-replica yes multi-master yes}
            assert_equal no [lindex [R 1 config get active-replica] 1]
            assert_equal no [lindex [R 1 config get multi-master] 1]
            assert_equal 0 [count_log_message -1 "Failed restoring"]
            assert_equal OK [R 1 config set dir $dir1]
            assert_equal OK [R 1 config set active-replica yes multi-master yes]
        }

        test {MM node that loads the RDB of another node keeps its origin ID and does not take its replication ID} {
            set id0 [status r mm_origin_id]
            set id1 [s -1 mm_origin_id]
            R 1 debug populate 100 o:copy
            close_replication_stream [attach_to_replication_stream_on_connection -1]
            assert_equal 1 [s -1 repl_backlog_active]
            R 1 save
            set replid1 [s -1 master_replid]
            exec kill -9 [srv 0 pid]
            file copy -force $dir1/dump.rdb $dir0/dump.rdb
            restart_server 0 true false
            assert_equal $id0 [status r mm_origin_id]
            assert_equal 100 [r dbsize]
            verify_log_message 0 "*The RDB has the multi-master state of another node (origin ID $id1)*This node keeps its origin ID $id0*" 0
            assert_not_equal $replid1 [status r master_replid]
            assert_equal 0000000000000000000000000000000000000000 [status r master_replid2]
        }

        test {MM node that loads the RDB of another node does not take its upstreams} {
            R 1 replicaof add 127.0.0.1 [find_available_port $::baseport $::portcount]
            R 1 save
            exec kill -9 [srv 0 pid]
            file copy -force $dir1/dump.rdb $dir0/dump.rdb
            restart_server 0 true false
            assert_equal master [lindex [r role] 0]
            R 1 replicaof no one
        }

        test {MM node that loads the last save before a shutdown of another node repairs from its own upstreams} {
            R 0 replicaof add 127.0.0.1 [find_available_port $::baseport $::portcount]
            restart_server -1 true false 1 save
            exec kill -9 [srv 0 pid]
            file copy -force $dir1/dump.rdb $dir0/dump.rdb
            set lines [count_log_lines 0]
            restart_server 0 true false
            verify_log_message 0 "*The RDB has the multi-master state of another node*" $lines
            verify_log_message 0 "*not loaded from the last save before a shutdown*Repair: a merge from each upstream*" $lines
            R 0 replicaof no one
        }

        test {MM node starts again while a child of the killed node still runs} {
            R 0 config set rdb-key-save-delay 5000000
            R 0 bgsave
            wait_for_condition 50 100 {
                [get_child_pid 0] ne {}
            } else {
                fail "no child"
            }
            set child [get_child_pid 0]
            exec kill -9 [srv 0 pid]
            set port [find_available_port $::baseport $::portcount]
            set log $dir0/restart.log
            set pid [exec $::VALKEY_SERVER_BIN --port $port --dir $dir0 --save {} --active-replica yes --multi-master yes --logfile $log &]
            wait_for_condition 50 100 {
                ![process_is_alive $pid] || [string match "*Ready to accept connections*" [exec cat $log]]
            } else {
                fail "the node did not start"
            }
            assert_equal 1 [process_is_alive $pid]
            assert_equal 1 [process_is_alive $child]
            exec kill -9 $pid
            exec kill -9 $child
            wait_for_condition 50 100 {![process_is_alive $pid] && ![process_is_alive $child]} else {fail "the processes did not stop"}
            restart_server 0 true false
            assert_equal PONG [r ping]
        }
    }
}

# Conditional writes of peers: two nodes that apply the same frames in another order must have the same data and the
# same mm_digest (it has the key clocks). Each frame comes from its own origin, so it has the same tie-break on both nodes.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0}} {
    set X [srv -1 client]
    set Y [srv 0 client]
    set ::mmq_rid 0
    set far [expr {[clock milliseconds] + 3600000}]
    set far2 [expr {[clock milliseconds] + 7200000}]

    proc mmq_perms {l} {
        if {[llength $l] <= 1} {return [list $l]}
        set out {}
        for {set i 0} {$i < [llength $l]} {incr i} {
            foreach p [mmq_perms [lreplace $l $i $i]] {
                lappend out [linsert $p 0 [lindex $l $i]]
            }
        }
        return $out
    }

    proc mmq_state {r key} {
        set t [$r type $key]
        set state [list $t [$r debug digest-value $key] [$r pexpiretime $key]]
        if {$t eq {hash}} {
            foreach f [lsort [$r hkeys $key]] {lappend state $f [lindex [$r hpexpiretime $key FIELDS 1 $f] 0]}
        }
        if {$t eq {stream}} {lappend state [dict get [$r xinfo stream $key] last-generated-id]}
        return $state
    }

    # Give the frames (each {ts command ...}, KEY is the key name) to node level in the order of the index list seq.
    proc mmq_feed {level key frames seq rid} {
        set peer [valkey_client $level]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        foreach j $seq {
            set f [lindex $frames $j]
            mm_peer_rreplay $peer [format %040d [expr {$j + 1}]] 9 $rid [lindex $f 0] {*}[string map [list KEY $key] [lrange $f 1 end]]
        }
        $peer close
    }

    # Apply base and then frames to the key name:i: on X in the order of the list, on Y in order i. The keys name:i and
    # name:ib must be the same on X and Y, and mm_digest must be the same. Return the state of name:0 and name:0b.
    proc mmq_converge {X Y name base frames} {
        set all [concat $base $frames]
        set nb [llength $base]
        set ids {}
        for {set j 0} {$j < [llength $frames]} {incr j} {lappend ids [expr {$nb + $j}]}
        set baseseq {}
        for {set j 0} {$j < $nb} {incr j} {lappend baseseq $j}
        set i 0
        foreach order [mmq_perms $ids] {
            set key $name:$i
            set rid [incr ::mmq_rid]
            mmq_feed -1 $key $all [concat $baseseq $ids] $rid
            mmq_feed 0 $key $all [concat $baseseq $order] $rid
            foreach k [list $key ${key}b] {
                set sx [mmq_state $X $k]
                set sy [mmq_state $Y $k]
                if {$sx ne $sy} {fail "$name: $k differs with order $order: X $sx Y $sy"}
            }
            if {[status $X mm_digest] ne [status $Y mm_digest]} {fail "$name: mm_digest differs with order $order"}
            incr i
        }
        assert_equal OK [$X debug mm-digest-check]
        assert_equal OK [$Y debug mm-digest-check]
        return [list [mmq_state $X $name:0] [mmq_state $X $name:0b]]
    }

    test {MM conditional writes: SETNX and DEL of peers converge in each order} {
        set s [mmq_converge $X $Y q:setnx {{100 SET KEY base}} {{200 SETNX KEY a} {300 SETNX KEY b} {250 DEL KEY}}]
        assert_equal b [$X get q:setnx:0]
        set s [mmq_converge $X $Y q:setnx2 {} {{200 SETNX KEY a} {300 SETNX KEY b}}]
        assert_equal b [$X get q:setnx2:0]
    }

    test {MM conditional writes: SET with NX, XX, IFEQ or IFNE of peers converges in each order} {
        mmq_converge $X $Y q:setc {{100 SET KEY base}} {{200 SET KEY a NX} {300 SET KEY b XX} {250 SET KEY c IFEQ zz}}
        assert_equal b [$X get q:setc:0]
        mmq_converge $X $Y q:setc2 {{100 SET KEY base}} [list [list 300 SET KEY a IFNE base PXAT $far] {200 SET KEY NX IFEQ NX}]
        assert_equal a [$X get q:setc2:0]
        assert_equal $far [$X pexpiretime q:setc2:0]
    }

    test {MM conditional writes: MSETNX and MSETEX with NX or XX of peers converge key by key} {
        mmq_converge $X $Y q:mset {{100 SET KEY base}} [list {200 MSETNX KEY a KEYb a} {300 MSETEX 1 KEY b XX} [list 250 MSETEX 2 KEYb c KEY c NX PXAT $far]]
        assert_equal b [$X get q:mset:0]
        assert_equal -1 [$X pexpiretime q:mset:0]
        assert_equal c [$X get q:mset:0b]
        assert_equal $far [$X pexpiretime q:mset:0b]
        mmq_converge $X $Y q:mset2 {{100 SET KEY base}} {{300 MSETNX KEY a KEYb a} {250 SET KEYb c}}
        assert_equal {a a} [list [$X get q:mset2:0] [$X get q:mset2:0b]]
    }

    test {MM conditional writes: SET and MSETEX with KEEPTTL keep the TTL of the newest TTL write in each order} {
        mmq_converge $X $Y q:kt {} [list [list 200 SET KEY a PXAT $far] {250 SET KEY c KEEPTTL} [list 150 PEXPIREAT KEY $far2]]
        assert_equal [list c $far] [list [$X get q:kt:0] [$X pexpiretime q:kt:0]]
        mmq_converge $X $Y q:kt2 {} [list {200 SET KEY a} {250 SET KEY c KEEPTTL} [list 150 PEXPIREAT KEY $far2]]
        assert_equal [list c -1] [list [$X get q:kt2:0] [$X pexpiretime q:kt2:0]]
        mmq_converge $X $Y q:kt3 {} [list [list 200 MSETEX 2 KEY a KEYb a PXAT $far] {250 MSETEX 2 KEY c KEYb c KEEPTTL} {220 MSET KEYb d}]
        assert_equal [list c $far c -1] [list [$X get q:kt3:0] [$X pexpiretime q:kt3:0] [$X get q:kt3:0b] [$X pexpiretime q:kt3:0b]]
        mmq_converge $X $Y q:kt4 {} [list [list 200 MSETEX 1 KEY a PXAT $far] [list 250 MSETEX 1 KEY c KEEPTTL] [list 300 PEXPIREAT KEY $far2]]
        assert_equal [list c $far2] [list [$X get q:kt4:0] [$X pexpiretime q:kt4:0]]
        mmq_converge $X $Y q:kt5 {{100 SET KEY base}} [list [list 150 PEXPIREAT KEY $far] {200 SET KEY a KEEPTTL} {250 MSETEX 1 KEY c KEEPTTL}]
        assert_equal [list c $far] [list [$X get q:kt5:0] [$X pexpiretime q:kt5:0]]
    }

    # A RESTORE of a string is a write of the full key with a TTL part, as SET. A derived write (RENAME, COPY, MOVE) goes
    # out as RESTORE <key> <abs-ttl|0> <payload> REPLACE ABSTTL, and its source as DEL. When the RESTORE is older than
    # the value, its TTL part is a TTL write with its clock. An old DEL removes an older TTL of a string that a newer
    # write with KEEPTTL kept. A lost write of another type keeps the TTL. All orders give the clock-order result.
    test {MM conditional writes: RESTORE, DEL and a lost type conflict of a string keep the TTL of the newest TTL write in each order} {
        set p [valkey_client -1]
        set p2 [valkey_client 0]
        set rid [incr ::mmq_rid]
        foreach c [list $p $p2] {
            $c select 9
            assert_equal OK [$c replconf capa rreplay-peer]
            $c rreplay [format %040d 90] 9 $rid 50 MSET q:rsrc hello
            $c rreplay [format %040d 91] 9 $rid 50 HSET q:rhsrc f v
        }
        set dump [$X dump q:rsrc]
        set hdump [$X dump q:rhsrc]
        set rid [incr ::mmq_rid]
        foreach c [list $p $p2] {
            $c rreplay [format %040d 90] 9 $rid 60 DEL q:rsrc q:rhsrc
            $c close
        }
        set base [list {100 SET KEY base} [list 150 PEXPIREAT KEY $far2]]
        mmq_converge $X $Y q:rs1 $base [list [list 200 RESTORE KEY $far $dump REPLACE ABSTTL] {250 SET KEY c KEEPTTL}]
        assert_equal [list c $far] [list [$X get q:rs1:0] [$X pexpiretime q:rs1:0]]
        mmq_converge $X $Y q:rs2 $base [list [list 200 RESTORE KEY 0 $dump REPLACE ABSTTL] {250 SET KEY c KEEPTTL}]
        assert_equal [list c -1] [list [$X get q:rs2:0] [$X pexpiretime q:rs2:0]]
        mmq_converge $X $Y q:rs3 $base [list [list 200 RESTORE KEY 0 $dump] {250 SET KEY c KEEPTTL}]
        assert_equal [list c -1] [list [$X get q:rs3:0] [$X pexpiretime q:rs3:0]]
        set t0 [clock microseconds]
        mmq_converge $X $Y q:rs4 [list [list $t0 SET KEY base] [list [expr {$t0 + 1000}] PEXPIREAT KEY $far2]] \
            [list [list [expr {$t0 + 2000}] RESTORE KEY 3600000 $dump REPLACE IDLETIME 5] [list [expr {$t0 + 3000}] SET KEY c KEEPTTL]]
        assert_equal [list c [expr {$t0 / 1000 + 2 + 3600000}]] [list [$X get q:rs4:0] [$X pexpiretime q:rs4:0]]
        mmq_converge $X $Y q:rs5 {{100 SET KEY base}} [list [list 200 RESTORE KEY $far $dump REPLACE ABSTTL] [list 220 PEXPIREAT KEY $far2] {250 SET KEY c KEEPTTL}]
        assert_equal [list c $far2] [list [$X get q:rs5:0] [$X pexpiretime q:rs5:0]]
        mmq_converge $X $Y q:rs6 [list {100 SET KEY base} [list 230 PEXPIREAT KEY $far2]] [list [list 200 RESTORE KEY $far $dump REPLACE ABSTTL] {250 SET KEY c KEEPTTL}]
        assert_equal [list c $far2] [list [$X get q:rs6:0] [$X pexpiretime q:rs6:0]]
        mmq_converge $X $Y q:rs7 $base {{200 DEL KEY} {250 SET KEY c KEEPTTL}}
        assert_equal [list c -1] [list [$X get q:rs7:0] [$X pexpiretime q:rs7:0]]
        mmq_converge $X $Y q:rs8 $base {{200 UNLINK KEY KEYb} {250 SET KEY c KEEPTTL}}
        assert_equal [list c -1] [list [$X get q:rs8:0] [$X pexpiretime q:rs8:0]]
        mmq_converge $X $Y q:rs9 $base {{200 HSET KEY f a} {250 SET KEY c KEEPTTL}}
        assert_equal [list c $far2] [list [$X get q:rs9:0] [$X pexpiretime q:rs9:0]]
        mmq_converge $X $Y q:rs10 $base [list [list 200 RESTORE KEY $far $hdump REPLACE ABSTTL] {250 SET KEY c KEEPTTL}]
        assert_equal [list c $far] [list [$X get q:rs10:0] [$X pexpiretime q:rs10:0]]
    }

    # A RESTORE without REPLACE of a peer: the origin applied it (the key was missing there), so it wins as a write of
    # the full key, also where the key exists. An older RESTORE loses to the newer value.
    test {MM conditional writes: RESTORE without REPLACE of a peer converges in each order} {
        set p [valkey_client -1]
        set p2 [valkey_client 0]
        set rid [incr ::mmq_rid]
        foreach c [list $p $p2] {
            $c select 9
            assert_equal OK [$c replconf capa rreplay-peer]
            $c rreplay [format %040d 90] 9 $rid 50 SET q:rnsrc hello
        }
        set dump [$X dump q:rnsrc]
        set rid [incr ::mmq_rid]
        foreach c [list $p $p2] {
            $c rreplay [format %040d 90] 9 $rid 60 DEL q:rnsrc
            $c close
        }
        mmq_converge $X $Y q:rn1 {} [list {100 SET KEY base} [list 200 RESTORE KEY $far $dump ABSTTL]]
        assert_equal [list hello $far] [list [$X get q:rn1:0] [$X pexpiretime q:rn1:0]]
        mmq_converge $X $Y q:rn2 {} [list {300 SET KEY base} [list 200 RESTORE KEY $far $dump ABSTTL]]
        assert_equal [list base -1] [list [$X get q:rn2:0] [$X pexpiretime q:rn2:0]]
        mmq_converge $X $Y q:rn3 {} [list {100 HSET KEY f a} [list 200 RESTORE KEY 0 $dump]]
        assert_equal [list string hello] [list [$X type q:rn3:0] [$X get q:rn3:0]]
    }

    # The TTL part of an old RESTORE of a string, and an old DEL of a string with a newer value, are applied only if they
    # are newer than the last TTL write: else the frame is stale.
    test {MM conditional writes: an old RESTORE or DEL of a string with a newer TTL part is applied, else it is a stale frame} {
        set p [valkey_client -1]
        set p2 [valkey_client 0]
        set rid [incr ::mmq_rid]
        foreach c [list $p $p2] {
            $c select 9
            assert_equal OK [$c replconf capa rreplay-peer]
            $c rreplay [format %040d 90] 9 $rid 50 SET q:rtsrc hello
        }
        set dump [$X dump q:rtsrc]
        set j 70
        foreach {frame stale} [list {60 DEL q:rtsrc} 0 {100 SET q:rt base} 0 [list 150 PEXPIREAT q:rt $far2] 0 {300 SET q:rt c KEEPTTL} 0 \
                                    [list 200 RESTORE q:rt $far $dump REPLACE ABSTTL] 0 [list 180 RESTORE q:rt 0 $dump REPLACE ABSTTL] 1 \
                                    {100 SET q:rt2 base} 0 [list 150 PEXPIREAT q:rt2 $far2] 0 {300 SET q:rt2 c KEEPTTL} 0 \
                                    {120 DEL q:rt2} 1 {200 DEL q:rt2} 0 {180 UNLINK q:rt2} 1] {
            set origin [format %040d [incr j]]
            set rid [incr ::mmq_rid]
            foreach n [list $X $Y] c [list $p $p2] {
                set before [status $n rreplay_stale_relayed]
                $c rreplay $origin 9 $rid [lindex $frame 0] {*}[lrange $frame 1 end]
                if {[status $n rreplay_stale_relayed] != $before + $stale} {fail "frame $frame: stale count [status $n rreplay_stale_relayed], before $before"}
            }
        }
        $p close
        $p2 close
        assert_equal [list c $far] [list [$X get q:rt] [$X pexpiretime q:rt]]
        assert_equal [list c $far] [list [$Y get q:rt] [$Y pexpiretime q:rt]]
        assert_equal [list c -1 c -1] [list [$X get q:rt2] [$X pexpiretime q:rt2] [$Y get q:rt2] [$Y pexpiretime q:rt2]]
        assert_equal [status $X mm_digest] [status $Y mm_digest]
    }

    # An old FLUSHDB is an old DEL of each newer key: it removes an older TTL of a string that a newer write with KEEPTTL
    # kept. Database 10, so that the flush clock does not change the keys of the other tests.
    test {MM conditional writes: an old FLUSHDB removes the older TTL of a string with a newer value in each order} {
        set frames [list {100 SET q:fl base} [list 150 PEXPIREAT q:fl $far2] {200 FLUSHDB} {250 SET q:fl c KEEPTTL}]
        set rid [incr ::mmq_rid]
        foreach n [list $X $Y] level {-1 0} seq {{0 1 2 3} {0 1 3 2}} {
            set c [valkey_client $level]
            $c select 10
            assert_equal OK [$c replconf capa rreplay-peer]
            foreach j $seq {
                set f [lindex $frames $j]
                $c rreplay [format %040d [expr {80 + $j}]] 10 $rid [lindex $f 0] {*}[lrange $f 1 end]
            }
            $c close
            $n select 10
            assert_equal [list c -1] [list [$n get q:fl] [$n pexpiretime q:fl]]
            $n select 9
        }
        assert_equal [status $X mm_digest] [status $Y mm_digest]
    }

    # A FLUSHDB removes each value that is not newer than the flush. A TTL write (PERSIST, PEXPIREAT) of a string does not
    # write its value: a node that gets a newer TTL write before an older FLUSHDB must remove the key, as a node that gets
    # the FLUSHDB first (the TTL write then finds no key). Database 10, with clocks after the flush of the test before.
    test {MM conditional writes: a FLUSHDB removes a string with an older value and a newer TTL write in each order} {
        foreach {key ts ttlw} [list q:fp 300 {PERSIST KEY} q:fe 500 [list PEXPIREAT KEY $far2]] {
            set frames [list [list $ts SET KEY base PXAT $far] [list [expr {$ts + 100}] FLUSHDB] [list [expr {$ts + 150}] {*}$ttlw]]
            set rid [incr ::mmq_rid]
            foreach n [list $X $Y] level {-1 0} seq {{0 1 2} {0 2 1}} {
                set c [valkey_client $level]
                $c select 10
                assert_equal OK [$c replconf capa rreplay-peer]
                foreach j $seq {
                    set f [lindex $frames $j]
                    mm_peer_rreplay $c [format %040d [expr {90 + $j}]] 10 $rid [lindex $f 0] {*}[string map [list KEY $key] [lrange $f 1 end]]
                }
                $c close
                $n select 10
                assert_equal 0 [$n exists $key] "$key with the frame order $seq"
                $n select 9
            }
            assert_equal [status $X mm_digest] [status $Y mm_digest] $key
        }
        assert_equal OK [$X debug mm-digest-check]
        assert_equal OK [$Y debug mm-digest-check]
    }

    # A frame of a string write that is older than the value and the TTL of the key changes nothing: it is a stale
    # frame (rreplay_stale_relayed). A frame with a newer TTL part is applied (its TTL clock), so it is not stale.
    test {MM conditional writes: a string write that is older than the value and the TTL of the key is a stale frame} {
        set px [valkey_client -1]
        set py [valkey_client 0]
        foreach p [list $px $py] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        set j 50
        foreach {key frame stale} [list \
            q:st1 {300 SET KEY new} 0 q:st1 {200 SET KEY old} 1 q:st1 {250 MSET KEY old} 1 \
            q:st2 [list 300 SET KEY a PXAT $far] 0 q:st2 {400 SET KEY c KEEPTTL} 0 q:st2 {200 SET KEY old} 1 \
            q:st2 {250 MSET KEY old} 1 q:st2 [list 280 MSETEX 1 KEY old PXAT $far2] 1 \
            q:st3 [list 200 SET KEY a PXAT $far] 0 q:st3 {400 SET KEY c KEEPTTL} 0 q:st3 {300 SET KEY d} 0 \
            q:st3 [list 350 MSETEX 1 KEY e PXAT $far2] 0] {
            set origin [format %040d [incr j]]
            set rid [incr ::mmq_rid]
            foreach n [list $X $Y] p [list $px $py] {
                set before [status $n rreplay_stale_relayed]
                $p rreplay $origin 9 $rid [lindex $frame 0] {*}[string map [list KEY $key] [lrange $frame 1 end]]
                if {[status $n rreplay_stale_relayed] != $before + $stale} {fail "$key: frame $frame: stale count [status $n rreplay_stale_relayed], before $before"}
            }
        }
        $px close
        $py close
        assert_equal [list new -1] [list [$X get q:st1] [$X pexpiretime q:st1]]
        assert_equal [list c $far] [list [$X get q:st2] [$X pexpiretime q:st2]]
        assert_equal [list c $far2] [list [$X get q:st3] [$X pexpiretime q:st3]]
        assert_equal [status $X mm_digest] [status $Y mm_digest]
    }

    # An element write or a delete of a peer that changes nothing (no part of it is newer) is a stale frame
    # (rreplay_stale_relayed) on each node. A delete that removes older elements or records its clock is applied.
    test {MM stale frames: an element write or a delete without a newer part is a stale frame} {
        set px [valkey_client -1]
        set py [valkey_client 0]
        foreach p [list $px $py] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        set j 200
        set secs [expr {$far2 / 1000}]
        foreach {key frame stale} [list \
            q:se:h {300 HSET KEY f new g new} 0 q:se:h {200 HSET KEY f old} 1 q:se:h {210 HSETNX KEY f old} 1 \
            q:se:h {220 HDEL KEY f} 1 q:se:h {350 HDEL KEY x} 0 q:se:h [list 230 HSETEX KEY PXAT $far FIELDS 1 f v] 1 \
            q:se:h [list 400 PEXPIREAT KEY $far] 0 \
            q:se:h [list 330 PEXPIREAT KEY $far2] 1 q:se:h {340 PERSIST KEY} 1 q:se:h [list 345 EXPIREAT KEY $secs] 1 \
            q:se:h {150 MULTI 2 9 150 4 HSET KEY f z 9 150 2 PERSIST KEY} 1 \
            q:se:s {300 SADD KEY m} 0 q:se:s {200 SADD KEY m} 1 q:se:s {210 SREM KEY m} 1 \
            q:se:z {300 ZADD KEY 1 m} 0 q:se:z {200 ZADD KEY 2 m} 1 q:se:z {210 ZREM KEY m} 1 \
            q:se:x {300 XADD KEY 5-1 f a} 0 q:se:x {200 XADD KEY 5-1 f b} 1 q:se:x {210 XDEL KEY 5-1} 1 \
            q:se:x {220 MVCCXADD KEY 0-0 0} 0 q:se:x {215 MVCCXADD KEY 0-0 0} 1 \
            q:se:p {300 PHSET KEY /a FIELDS 1 f v} 0 q:se:p {200 PHSET KEY /a FIELDS 1 f w} 1 q:se:p {210 PHDEL KEY /a f} 1 \
            q:se:d {300 SET KEY v} 0 q:se:d {200 DEL KEY} 1 q:se:d {210 UNLINK KEY} 1 \
            q:se:o {100 HSET KEY a 1} 0 q:se:o {300 HSET KEY b 2} 0 q:se:o {200 DEL KEY} 0 q:se:o {150 DEL KEY} 1] {
            set origin [format %040d [incr j]]
            set rid [incr ::mmq_rid]
            foreach n [list $X $Y] p [list $px $py] {
                set before [status $n rreplay_stale_relayed]
                $p rreplay $origin 9 $rid [lindex $frame 0] {*}[string map [list KEY $key] [lrange $frame 1 end]]
                if {[status $n rreplay_stale_relayed] != $before + $stale} {fail "$key: frame $frame: stale count [status $n rreplay_stale_relayed], before $before"}
            }
        }
        $px close
        $py close
        assert_equal {f new g new} [$X hgetall q:se:h]
        assert_equal $far [$X pexpiretime q:se:h]
        assert_equal {1 b 2} [list [$X exists q:se:o] {*}[$X hgetall q:se:o]]
        assert_equal [status $X mm_digest] [status $Y mm_digest]
    }

    test {MM conditional writes: XSETID of peers gives the same last ID and key clock in each order} {
        mmq_converge $X $Y q:xs {{100 XADD KEY 1-1 f a}} {{200 XSETID KEY 50-0} {210 XSETID KEY 40-0} {205 XADD KEY 45-1 f b}}
        assert_equal 50-0 [dict get [$X xinfo stream q:xs:0] last-generated-id]
        mmq_converge $X $Y q:xs2 {{100 XADD KEY 1-1 f a}} {{150 DEL KEY} {200 MULTI 2 9 199 4 MVCCXADD KEY 0-0 0 9 200 3 XSETID KEY 50-0}}
        assert_equal [list stream 0 50-0] [list [$X type q:xs2:0] [$X xlen q:xs2:0] [dict get [$X xinfo stream q:xs2:0] last-generated-id]]
        mmq_converge $X $Y q:xs3 {{100 XADD KEY 1-1 f a} {300 DEL KEY}} {{200 XSETID KEY 50-0} {400 XADD KEY 2-1 f b}}
        assert_equal 2-1 [dict get [$X xinfo stream q:xs3:0] last-generated-id]
    }

    # The last ID of a stream is the last ID of the clock order of the writes, in each order of the frames: after an
    # old DEL it is the highest ID of the writes that are newer than the DEL (the last-ID register), and an XADD that is
    # older than a newer XDEL of its entry still made the stream and moved its last ID up.
    test {MM streams: the last ID and the key of a stream are the result of the clock order in each order} {
        proc mmq_last {r key} {
            if {[$r exists $key] == 0} {return none}
            list [$r xlen $key] [dict get [$r xinfo stream $key] last-generated-id]
        }
        mmq_converge $X $Y q:sl1 {{100 XADD KEY 10-1 f a}} {{200 DEL KEY} {300 XADD KEY 5-1 f b}}
        assert_equal {1 5-1} [mmq_last $X q:sl1:0]
        mmq_converge $X $Y q:sl2 {{100 XADD KEY 80-1 f a}} {{200 DEL KEY} {300 MULTI 2 9 300 4 MVCCXADD KEY 0-0 0 9 300 3 XSETID KEY 50-0}}
        assert_equal {0 50-0} [mmq_last $X q:sl2:0]
        mmq_converge $X $Y q:sl3 {{100 XADD KEY 1-1 f a}} {{300 XADD KEY 9-1 f b} {400 XDEL KEY 9-1}}
        assert_equal {1 9-1} [mmq_last $X q:sl3:0]
        mmq_converge $X $Y q:sl4 {} {{300 XADD KEY 9-1 f b} {400 XDEL KEY 9-1}}
        assert_equal {0 9-1} [mmq_last $X q:sl4:0]
        mmq_converge $X $Y q:sl5 {{100 XADD KEY 1-1 f a}} {{200 DEL KEY} {300 XADD KEY 9-1 f b} {400 XDEL KEY 9-1}}
        assert_equal {0 9-1} [mmq_last $X q:sl5:0]
        mmq_converge $X $Y q:sl6 {{100 XADD KEY 10-1 f a}} {{200 DEL KEY} {300 XADD KEY 5-1 f b} {250 XDEL KEY 10-1}}
        assert_equal {1 5-1} [mmq_last $X q:sl6:0]
        mmq_converge $X $Y q:sl7 {{100 XADD KEY 10-1 f a}} {{300 XADD KEY 5-1 f b} {250 XADD KEY 7-1 f c} {200 DEL KEY}}
        assert_equal {2 7-1} [mmq_last $X q:sl7:0]
        mmq_converge $X $Y q:sl8 {{100 XADD KEY 10-1 f a} {250 XADD KEY 7-1 f c}} {{300 XADD KEY 5-1 f b} {260 DEL KEY}}
        assert_equal {1 5-1} [mmq_last $X q:sl8:0]
        mmq_converge $X $Y q:sl9 {} {{300 XADD KEY 9-1 f b} {400 XDEL KEY 9-1} {350 DEL KEY}}
        assert_equal none [mmq_last $X q:sl9:0]
        mmq_converge $X $Y q:sl10 {{100 XADD KEY 10-1 f a}} {{200 DEL KEY} {300 MVCCXADD KEY 0-0 0}}
        assert_equal {0 0-0} [mmq_last $X q:sl10:0]
        mmq_converge $X $Y q:sl11 {{100 XADD KEY 1-1 f a}} {{300 XADD KEY 9-1 f b} {300 XADD KEY 9-1 f c} {400 XDEL KEY 9-1}}
        assert_equal {1 9-1} [mmq_last $X q:sl11:0]
    }

    # An XADD that is older than a newer write of its entry changes the last ID or the register: an applied frame. An
    # XADD that changes nothing (a newer write has the same or a higher ID) is a stale frame.
    test {MM streams: an old XADD that moves the last ID up is an applied frame, else a stale frame} {
        set px [valkey_client -1]
        set py [valkey_client 0]
        foreach p [list $px $py] {
            $p select 9
            assert_equal OK [$p replconf capa rreplay-peer]
        }
        set j 120
        foreach {frame stale} [list {400 XDEL q:sls 9-1} 0 {300 XADD q:sls 9-1 f a} 0 {200 XADD q:sls 9-1 f b} 1 \
                                    {500 XADD q:sls2 9-1 f a} 0 {300 XADD q:sls2 9-1 f b} 1 {310 XADD q:sls2 8-1 f b} 0] {
            set origin [format %040d [incr j]]
            set rid [incr ::mmq_rid]
            foreach n [list $X $Y] p [list $px $py] {
                set before [status $n rreplay_stale_relayed]
                $p rreplay $origin 9 $rid [lindex $frame 0] {*}[lrange $frame 1 end]
                if {[status $n rreplay_stale_relayed] != $before + $stale} {fail "frame $frame: stale count [status $n rreplay_stale_relayed], before $before"}
            }
        }
        $px close
        $py close
        assert_equal {0 9-1} [mmq_last $X q:sls]
        assert_equal {2 9-1} [mmq_last $X q:sls2]
        assert_equal [status $X mm_digest] [status $Y mm_digest]
    }

    # The last ID is in the content term of a stream: two nodes with the same entries and another last ID have another
    # mm_digest. Without multi-master a client can make it lower (as upstream).
    # The two nodes get a write with the same clock and origin, and with another last ID.
    test {MM streams: the last ID is in mm_digest} {
        mmq_converge $X $Y q:sld {} {{100 XADD KEY 5-1 f a} {200 MULTI 2 9 200 4 MVCCXADD KEY 0-0 0 9 200 3 XSETID KEY 9-0}}
        assert_equal [status $X mm_digest] [status $Y mm_digest]
        foreach {ts x y} {300 10-0 11-0 400 12-0 12-0} {
            set rid [incr ::mmq_rid]
            foreach {level id} [list -1 $x 0 $y] {
                mmq_feed $level q:sld:0 [list "$ts MULTI 2 9 $ts 4 MVCCXADD KEY 0-0 0 9 $ts 3 XSETID KEY $id"] 0 $rid
            }
            assert_equal [list $x $y] [lmap n [list $X $Y] {dict get [$n xinfo stream q:sld:0] last-generated-id}]
            assert_equal [expr {$x eq $y}] [expr {[status $X mm_digest] eq [status $Y mm_digest]}]
            foreach n [list $X $Y] {assert_equal OK [$n debug mm-digest-check]}
        }
    }

    # The DUMP payload of a key that the commands make (each {command ...}, KEY is the key name). Frames make the key
    # and remove it on both nodes, so the nodes stay the same.
    proc mmq_payload {X name cmds} {
        set key q:pl:$name
        set ts 50
        foreach c [concat $cmds {{DEL KEY}}] {
            incr ts
            set rid [incr ::mmq_rid]
            if {$c eq {DEL KEY}} {set dump [$X dump $key]}
            foreach level {-1 0} {
                set p [valkey_client $level]
                $p select 9
                assert_equal OK [$p replconf capa rreplay-peer]
                mm_peer_rreplay $p [format %040d 91] 9 $rid $ts {*}[string map [list KEY $key] $c]
                $p close
            }
        }
        return $dump
    }

    # A key that was a list keeps its list state after a delete. An old write of the full key of a set, a hash or a
    # sorted set keeps the newer element writes of the key also then.
    test {MM old write of the full key keeps the newer element writes of a key that was a list} {
        set lpay [mmq_payload $X l {{RPUSH KEY x y}}]
        set spay [mmq_payload $X s {{SADD KEY b}}]
        set hpay [mmq_payload $X h {{HSET KEY g b}}]
        set zpay [mmq_payload $X z {{ZADD KEY 2 b}}]
        set wasl [list [list 100 RESTORE KEY 0 $lpay REPLACE] {150 DEL KEY}]
        mmq_converge $X $Y q:owl:s [concat $wasl {{200 SADD KEY a}}] [list [list 300 RESTORE KEY 0 $spay REPLACE] {400 SADD KEY c}]
        assert_equal {b c} [lsort [$X smembers q:owl:s:0]]
        mmq_converge $X $Y q:owl:h [concat $wasl {{200 HSET KEY f a}}] [list [list 300 RESTORE KEY 0 $hpay REPLACE] {400 HSET KEY h c}]
        assert_equal {g b h c} [$X hgetall q:owl:h:0]
        mmq_converge $X $Y q:owl:z [concat $wasl {{200 ZADD KEY 1 a}}] [list [list 300 RESTORE KEY 0 $zpay REPLACE] {400 ZADD KEY 3 c}]
        assert_equal {b 2 c 3} [$X zrange q:owl:z:0 0 -1 WITHSCORES]
    }

    # A write of another type that is older than the newer writes of the key loses the type conflict: it is an old
    # delete of the key with the TTL part of the write. An element write and SET KEEPTTL keep the TTL of the key.
    test {MM lost type conflict: the TTL part of the write is a TTL write with the clock of the write} {
        set ttl [list 60 PEXPIREAT KEY $far]
        foreach {name base frames val exp} [list \
            sadd [list {50 HSET KEY f a} $ttl] {{200 SADD KEY b} {300 HSET KEY g b}} {g b} $far \
            keepttl [list {50 HSET KEY f a} $ttl] {{200 SET KEY v KEEPTTL} {300 HSET KEY g b}} {g b} $far \
            pxat {{50 HSET KEY f a}} [list [list 200 SET KEY v PXAT $far2] {300 HSET KEY g b}] {g b} $far2 \
            nottl [list {50 HSET KEY f a} $ttl] {{200 SET KEY v} {300 HSET KEY g b}} {g b} -1] {
            mmq_converge $X $Y q:ltt:$name $base $frames
            assert_equal [list $val $exp] [list [$X hgetall q:ltt:$name:0] [$X pexpiretime q:ltt:$name:0]]
        }
        mmq_converge $X $Y q:ltt:x [list {50 XADD KEY 5-1 f a} $ttl] [list [list 200 SET KEY v PXAT $far2] {300 XADD KEY 6-1 f b}]
        assert_equal [list {{6-1 {f b}}} $far2] [list [$X xrange q:ltt:x:0 - +] [$X pexpiretime q:ltt:x:0]]
        mmq_converge $X $Y q:ltt:r {{50 SADD KEY a}} [list {300 SREM KEY a} [list 200 SET KEY v PXAT $far2] {400 SADD KEY b}]
        assert_equal [list b $far2] [list [$X smembers q:ltt:r:0] [$X pexpiretime q:ltt:r:0]]
    }

    # An old RESTORE (a derived write of another node) of a payload of another type loses the type conflict as each
    # other write of another type. A fresh RESTORE replaces the key.
    test {MM old RESTORE of another type is a lost type conflict} {
        set spay [mmq_payload $X rs {{SADD KEY b}}]
        set hpay [mmq_payload $X rh {{HSET KEY g b}}]
        set ttl [list 60 PEXPIREAT KEY $far]
        foreach {name base frames} [list \
            h {{50 HSET KEY f a}} [list [list 200 RESTORE KEY 0 $spay REPLACE] {300 HSET KEY g b}] \
            httl [list {50 HSET KEY f a} $ttl] [list [list 200 RESTORE KEY 0 $spay REPLACE ABSTTL] {300 HSET KEY g b}] \
            hpttl {{50 HSET KEY f a}} [list [list 200 RESTORE KEY $far2 $spay REPLACE ABSTTL] {300 HSET KEY g b}] \
            gone {{50 HSET KEY f a}} [list {300 HDEL KEY f} [list 200 RESTORE KEY $far2 $spay REPLACE ABSTTL] {400 HSET KEY g b}]] {
            mmq_converge $X $Y q:ort:$name $base $frames
        }
        assert_equal [list {g b} -1] [list [$X hgetall q:ort:h:0] [$X pexpiretime q:ort:h:0]]
        assert_equal [list {g b} -1] [list [$X hgetall q:ort:httl:0] [$X pexpiretime q:ort:httl:0]]
        assert_equal [list {g b} $far2] [list [$X hgetall q:ort:hpttl:0] [$X pexpiretime q:ort:hpttl:0]]
        assert_equal [list {g b} $far2] [list [$X hgetall q:ort:gone:0] [$X pexpiretime q:ort:gone:0]]
        mmq_converge $X $Y q:ort:x {{50 XADD KEY 5-1 f a}} [list [list 200 RESTORE KEY 0 $hpay REPLACE] {300 XADD KEY 6-1 f b}]
        assert_equal {{6-1 {f b}}} [$X xrange q:ort:x:0 - +]
        mmq_converge $X $Y q:ort:s {{50 SET KEY a}} [list [list 200 RESTORE KEY $far2 $spay REPLACE ABSTTL] {300 SET KEY c KEEPTTL}]
        assert_equal [list c $far2] [list [$X get q:ort:s:0] [$X pexpiretime q:ort:s:0]]
        mmq_converge $X $Y q:ort:f {{50 HSET KEY f a}} [list [list 300 RESTORE KEY 0 $spay REPLACE] {200 HSET KEY g b}]
        assert_equal {b} [$X smembers q:ort:f:0]
        foreach {name cmds} {str {{SET KEY v}} list {{RPUSH KEY x}} stream {{XADD KEY 1-1 f v}}} {
            set pay [mmq_payload $X r$name $cmds]
            mmq_converge $X $Y q:ort:p$name {{50 HSET KEY f a}} [list [list 200 RESTORE KEY 0 $pay REPLACE] {300 HSET KEY g b}]
            assert_equal {g b} [$X hgetall q:ort:p$name:0]
        }
    }

    # An old RESTORE of a stream into a stream key (also the RESTORE ... REPLACE ABSTTL of a RENAME or COPY of another
    # node) keeps the newer entries, removes, the element 0-0 and the last-ID register of the key, as in clock order.
    test {MM old RESTORE of a stream keeps the newer stream writes in each order} {
        set pay [mmq_payload $X rsx {{XADD KEY 7-1 f r} {XADD KEY 8-1 f s}}]
        set base {{100 XADD KEY 1-1 f a}}
        foreach {name frames want last} [list \
            srest [list [list 200 RESTORE KEY 0 $pay REPLACE] {300 XADD KEY 9-1 f b}] {7-1 8-1 9-1} 9-1 \
            xdel [list [list 200 RESTORE KEY 0 $pay REPLACE] {300 XDEL KEY 8-1} {250 XADD KEY 9-1 f b}] {7-1 9-1} 9-1 \
            low [list [list 200 RESTORE KEY 0 $pay REPLACE] {300 XADD KEY 3-1 f b}] {3-1 7-1 8-1} 8-1 \
            setid [list [list 200 RESTORE KEY 0 $pay REPLACE] {300 MULTI 2 9 300 4 MVCCXADD KEY 0-0 0 9 300 3 XSETID KEY 50-0}] {7-1 8-1} 50-0 \
            zero [list [list 200 RESTORE KEY 0 $pay REPLACE] {300 MVCCXADD KEY 0-0 0} {250 DEL KEY}] {} 0-0 \
            rename [list [list 200 MULTI 2 9 200 6 RESTORE KEY 0 $pay REPLACE ABSTTL 9 200 2 DEL KEY:src] {300 XADD KEY 9-1 f b}] {7-1 8-1 9-1} 9-1 \
            copy [list [list 200 RESTORE KEY $far2 $pay REPLACE ABSTTL] {300 XADD KEY 9-1 f b}] {7-1 8-1 9-1} 9-1] {
            mmq_converge $X $Y q:osr:$name $base $frames
            set ids {}
            foreach e [$X xrange q:osr:$name:0 - +] {lappend ids [lindex $e 0]}
            assert_equal [list $want $last] [list $ids [dict get [$X xinfo stream q:osr:$name:0] last-generated-id]]
        }
        assert_equal $far2 [$X pexpiretime q:osr:copy:0]
    }

    # The TTL part of a write that loses a type conflict can expire before a newer write of the key (PXAT 2 expires at
    # the clock 2999). In clock order the key expired before that write: the expire is an old delete at its clock, so the
    # element writes before it go, the newer ones stay, and the TTL goes.
    test {MM lost type conflict: a TTL part that expires before a newer write is an old delete} {
        set spay [mmq_payload $X re {{SADD KEY b}}]
        foreach {name frames} [list \
            set {{200 SET KEY v PXAT 2} {1500 HSET KEY h c} {4000 HSET KEY g b}} \
            restore [list [list 200 RESTORE KEY 2 $spay REPLACE ABSTTL] {1500 HSET KEY h c} {4000 HSET KEY g b}]] {
            mmq_converge $X $Y q:lte:$name {{50 HSET KEY f a}} $frames
            assert_equal [list {g b} -1] [list [$X hgetall q:lte:$name:0] [$X pexpiretime q:lte:$name:0]]
        }
        mmq_converge $X $Y q:lte:x {{50 XADD KEY 5-1 f a}} {{200 SET KEY v PXAT 2} {1500 XADD KEY 6-1 f c} {4000 XADD KEY 7-1 f b}}
        assert_equal [list {{7-1 {f b}}} -1] [list [$X xrange q:lte:x:0 - +] [$X pexpiretime q:lte:x:0]]
    }

    # A write of more keys of its type (MSET, MSETNX, MSETEX) where one key loses a type conflict applies to the other
    # keys, as in clock order. SMOVE of a node that sends it as is applies as SREM and SADD: the origin moved the member,
    # also when the source of a peer does not have it.
    test {MM lost type conflict: a write of more keys applies to the keys that do not lose, in each order} {
        foreach {name base frames} [list \
            mset {{50 SET KEY base}} {{200 MSET KEY v1 KEYb v2} {300 HSET KEY f a}} \
            msetnx {{50 SET KEY base}} {{200 MSETNX KEY v1 KEYb v2} {300 HSET KEY f a}} \
            msetex {{50 SET KEY base}} [list [list 200 MSETEX 2 KEY v1 KEYb v2 PXAT $far] {300 HSET KEY f a}] \
            mset2 {{50 SET KEYb base}} {{200 MSET KEY v1 KEYb v2} {300 HSET KEYb f a} {250 SET KEY v3}} \
            msetold {{50 SET KEY base} {60 SET KEYb base}} {{200 MSET KEY v1 KEYb v2} {300 HSET KEY f a} {400 SET KEYb v3}}] {
            mmq_converge $X $Y q:mk:$name $base $frames
        }
        assert_equal {hash v2 -1} [list [$X type q:mk:mset:0] [$X get q:mk:mset:0b] [$X pexpiretime q:mk:mset:0b]]
        assert_equal {hash v2} [list [$X type q:mk:msetnx:0] [$X get q:mk:msetnx:0b]]
        assert_equal [list hash v2 $far] [list [$X type q:mk:msetex:0] [$X get q:mk:msetex:0b] [$X pexpiretime q:mk:msetex:0b]]
        assert_equal {v3 hash} [list [$X get q:mk:mset2:0] [$X type q:mk:mset2:0b]]
        assert_equal {hash v3} [list [$X type q:mk:msetold:0] [$X get q:mk:msetold:0b]]
        mmq_converge $X $Y q:mk:smd {{50 SADD KEY m n}} {{200 SMOVE KEY KEYb m} {300 HSET KEYb f a}}
        assert_equal {n hash} [list [$X smembers q:mk:smd:0] [$X type q:mk:smd:0b]]
        mmq_converge $X $Y q:mk:sms {{50 SADD KEY m}} {{200 SMOVE KEY KEYb m} {300 HSET KEY f a}}
        assert_equal {hash m} [list [$X type q:mk:sms:0] [$X smembers q:mk:sms:0b]]
        mmq_converge $X $Y q:mk:smc {{50 SADD KEY m n}} {{200 SMOVE KEY KEYb m} {150 SREM KEY m}}
        assert_equal {n m} [list [$X smembers q:mk:smc:0] [$X smembers q:mk:smc:0b]]
        mmq_converge $X $Y q:mk:same {{50 SADD KEY m}} {{200 SMOVE KEY KEY m} {300 SADD KEY n}}
        assert_equal {m n} [lsort [$X smembers q:mk:same:0]]
        foreach {name frames stale} {
            lost {{50 SET KEY base} {300 HSET KEY f a} {400 SET KEYb v3} {200 MSET KEY v1 KEYb v2}} 0
            old {{50 SET KEY base} {300 SET KEY v4} {400 SET KEYb v3} {200 MSET KEY v1 KEYb v2}} 1
        } {
            set before [status $Y rreplay_stale_relayed]
            mmq_feed 0 q:mk:cnt:$name $frames {0 1 2 3} [incr ::mmq_rid]
            assert_equal $stale [expr {[status $Y rreplay_stale_relayed] - $before}]
        }
    }
}
}

# With active-replica and without multi-master, a frame that changes nothing goes on as before: an element write or a
# delete without a newer part is relayed to the replicas of the node, as an applied frame (a stale write of the full key
# stops at the node).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes replica-read-only no}} {
start_server {overrides {save {}}} {
    set N [srv -1 client]
    set R [srv 0 client]
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $R master_link_status] eq {up}
    } else {
        fail "the replica did not connect"
    }

    test {Active replica without multi-master: an element write without a newer part goes on to the replicas} {
        set p [valkey_client -1]
        $p select 9
        assert_equal OK [$p replconf capa rreplay-peer]
        set origin [format %040d 7]
        set ts [clock microseconds]
        $p rreplay $origin 9 1 [expr {$ts + 1000}] HSET q:ar f new
        $p rreplay $origin 9 2 [expr {$ts + 1000}] SET q:ar2 new
        wait_for_condition 100 100 {
            [$R hget q:ar f] eq {new} && [$R get q:ar2] eq {new}
        } else {
            fail "the frames did not reach the replica"
        }
        set offset [status $N master_repl_offset]
        $p rreplay $origin 9 3 [expr {$ts + 1}] HSET q:ar f old
        assert_morethan [status $N master_repl_offset] $offset
        set offset [status $N master_repl_offset]
        $p rreplay $origin 9 4 [expr {$ts + 1}] DEL q:ar2
        assert_morethan [status $N master_repl_offset] $offset
        set offset [status $N master_repl_offset]
        $p rreplay $origin 9 5 [expr {$ts + 1}] SET q:ar2 old
        assert_equal $offset [status $N master_repl_offset]
        $p close
        assert_equal new [$N get q:ar2]
        assert_equal new [$N hget q:ar f]
        assert_equal 0 [status $N rreplay_stale_relayed]
    }

    # The rules of multi-master for RESTORE, for an old DEL of a string and for the last ID of a stream do not apply
    # without multi-master.
    test {Active replica without multi-master: RESTORE without REPLACE, an old DEL of a string and of a stream work as before} {
        set p [valkey_client -1]
        $p select 9
        assert_equal OK [$p replconf capa rreplay-peer]
        set origin [format %040d 8]
        set ts [clock microseconds]
        set far [expr {[clock milliseconds] + 3600000}]
        $N set q:arsrc hello
        set dump [$N dump q:arsrc]
        $p rreplay $origin 9 1 [expr {$ts + 1000}] SET q:ar3 base
        $p rreplay $origin 9 2 [expr {$ts + 2000}] RESTORE q:ar3 0 $dump
        assert_equal base [$N get q:ar3]
        $p rreplay $origin 9 3 [expr {$ts + 1000}] SET q:ar4 base
        $p rreplay $origin 9 4 [expr {$ts + 1500}] PEXPIREAT q:ar4 $far
        $p rreplay $origin 9 5 [expr {$ts + 3000}] SET q:ar4 c KEEPTTL
        $p rreplay $origin 9 6 [expr {$ts + 2000}] DEL q:ar4
        $p rreplay $origin 9 7 [expr {$ts + 2500}] RESTORE q:ar4 0 $dump REPLACE
        $p rreplay $origin 9 8 [expr {$ts + 3000}] MVCCXADD q:ar5 0-0 0
        $p rreplay $origin 9 9 [expr {$ts + 1000}] XADD q:ar5 10-1 f a
        $p rreplay $origin 9 10 [expr {$ts + 1500}] XADD q:ar5 5-1 f b
        $p rreplay $origin 9 11 [expr {$ts + 2000}] DEL q:ar5
        $p rreplay $origin 9 12 [expr {$ts + 1000}] XADD q:ar6 1-1 f a
        $p rreplay $origin 9 13 [expr {$ts + 2000}] XDEL q:ar6 9-1
        $p rreplay $origin 9 14 [expr {$ts + 1500}] XADD q:ar6 9-1 f b
        $p rreplay $origin 9 15 [expr {$ts + 1000}] XADD q:ar7 1-1 f a
        $p rreplay $origin 9 16 [expr {$ts + 2000}] XSETID q:ar7 20-0
        assert_equal [list {1-1} 1-1] [list [lmap e [$N xrange q:ar6 - +] {lindex $e 0}] [dict get [$N xinfo stream q:ar6] last-generated-id]]
        assert_equal [list c $far] [list [$N get q:ar4] [$N pexpiretime q:ar4]]
        assert_equal 0 [status $N mm_stream_last_ids]
        assert_equal 10-1 [dict get [$N xinfo stream q:ar5] last-generated-id]
        assert_equal 20-0 [dict get [$N xinfo stream q:ar7] last-generated-id]
        # A last-ID register that the node made with multi-master on does not keep a stream after multi-master is off.
        $N config set multi-master yes
        $p rreplay $origin 9 17 [expr {$ts + 2500}] XADD q:ar8 9-1 f a
        $p rreplay $origin 9 18 [expr {$ts + 3000}] XDEL q:ar8 9-1
        $N config set multi-master no
        assert_equal 1 [status $N mm_stream_last_ids]
        $p rreplay $origin 9 19 [expr {$ts + 2000}] DEL q:ar8
        $p close
        assert_equal 0 [$N exists q:ar8]
        $N incr q:arsentinel
        wait_for_condition 100 100 {
            [$R get q:arsentinel] eq [$N get q:arsentinel]
        } else {
            fail "the frames did not reach the replica"
        }
        foreach k {q:ar3 q:ar4} {
            assert_equal [list [$N get $k] [$N pexpiretime $k]] [list [$R get $k] [$R pexpiretime $k]]
        }
        foreach k {q:ar5 q:ar6 q:ar7} {
            assert_equal [list [$N xrange $k - +] [dict get [$N xinfo stream $k] last-generated-id]] \
                         [list [$R xrange $k - +] [dict get [$R xinfo stream $k] last-generated-id]]
        }
        assert_equal 0 [$R exists q:ar8]
        assert_equal {0 0} [list [status $N mm_rules] [status $R mm_rules]]
    }
}
}

# A replica applies the frames of its primary with the rules of its primary. A plain replica of a multi-master node
# applies the multi-master rules: it gets the mode of its primary from the RDB of the full sync (AUX mm-rules, also from
# a replica that is itself a replica) and from MVCCSTATE RULES when the mode of the primary changes. An active replica
# without multi-master applies the frames as before.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set N [srv -2 client]
    set R [srv -1 client]
    set R2 [srv 0 client]
    $R replicaof [srv -2 host] [srv -2 port]
    wait_for_condition 100 100 {
        [status $R master_link_status] eq {up}
    } else {
        fail "the replica did not connect"
    }
    $R2 replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $R2 master_link_status] eq {up}
    } else {
        fail "the replica of the replica did not connect"
    }
    $N set mmr:src hello
    set ::mmr_dump [$N dump mmr:src]
    $N sadd mmr:ssrc b
    set ::mmr_sdump [$N dump mmr:ssrc]
    set ::mmr_far [expr {[clock milliseconds] + 3600000}]
    set ::mmr_origin 300

    # Send the frames of one case to N, for keys with the suffix sfx: an old DEL of a string with a newer value and an
    # older TTL (key d), an old RESTORE with a newer TTL part (key t), a RESTORE without REPLACE of an existing key (key
    # r), an XADD that is older than a newer XDEL of its entry (stream x), an old DEL of a stream with a newer entry
    # below the last ID (stream y), an old DEL of a stream with a newer XSETID (stream z), an old RESTORE of a set
    # over a hash with a newer field (key h), and an old SADD over a hash with a TTL and a newer field (key l: the lost
    # type conflict keeps the TTL with the rules, and removes it without them), an old MSET of keys m and n with a newer
    # hash m (n stays with the rules), an old SMOVE from set s to a newer hash sd (s loses the member with the rules), and
    # a late PEXPIREAT of hash p that ends before a newer field (the expire is an old delete with the rules: the hash has
    # only the newer field and no TTL). Return the state of these keys on N, R and R2 when the replicas have the frames.
    proc mmr_case {N R R2 sfx} {
        set p [valkey_client -2]
        $p select 9
        assert_equal OK [$p replconf capa rreplay-peer]
        set origin [format %040d [incr ::mmr_origin]]
        set ts [clock microseconds]
        set rid 0
        foreach f [list {1000 SET d base} [list 1500 PEXPIREAT d $::mmr_far] {3000 SET d c KEEPTTL} {2000 DEL d} \
                        {1000 SET t base} {3000 SET t c KEEPTTL} [list 2000 RESTORE t $::mmr_far $::mmr_dump REPLACE ABSTTL] \
                        {1000 SET r base} [list 2000 RESTORE r 0 $::mmr_dump] \
                        {1000 XADD x 1-1 f a} {2000 XDEL x 9-1} {1500 XADD x 9-1 f b} \
                        {1000 XADD y 10-1 f a} {3000 XADD y 5-1 f b} {2000 DEL y} \
                        {1000 XADD z 10-1 f a} {3000 XSETID z 20-0} {2000 DEL z} \
                        {1000 HSET h f a} {3000 HSET h g b} [list 2000 RESTORE h 0 $::mmr_sdump REPLACE] \
                        {1000 HSET l f a} [list 1500 PEXPIREAT l $::mmr_far] {3000 HSET l g b} {2000 SADD l m} \
                        {1000 SET m base} {3000 HSET m f a} [list 2000 MSET m v1 mmr:n:$sfx v2] \
                        {1000 SADD s x y} {3000 HSET sd f a} [list 2000 SMOVE s mmr:sd:$sfx x] \
                        {-1000000 HSET p f a} {1000000 HSET p g b} [list 0 PEXPIREAT p [expr {$ts / 1000 + 100}]]] {
            catch {mm_peer_rreplay $p $origin 9 [incr rid] [expr {$ts + [lindex $f 0]}] [lindex $f 1] mmr:[lindex $f 2]:$sfx {*}[lrange $f 3 end]}
        }
        $p close
        $N incr mmr:sentinel
        wait_for_condition 100 100 {
            [$R2 get mmr:sentinel] eq [$N get mmr:sentinel]
        } else {
            fail "the frames did not reach the replicas"
        }
        while {[clock milliseconds] <= $ts / 1000 + 150} {after 10}
        set out {}
        foreach n [list $N $R $R2] {
            lappend out [list [$n get mmr:d:$sfx] [$n pexpiretime mmr:d:$sfx] [$n get mmr:t:$sfx] [$n pexpiretime mmr:t:$sfx] [$n get mmr:r:$sfx] \
                             [dict get [$n xinfo stream mmr:x:$sfx] last-generated-id] [dict get [$n xinfo stream mmr:y:$sfx] last-generated-id] \
                             [expr {[$n exists mmr:z:$sfx] ? [dict get [$n xinfo stream mmr:z:$sfx] last-generated-id] : {none}}] \
                             [$n type mmr:h:$sfx] [expr {[$n type mmr:h:$sfx] eq {hash} ? [lsort [$n hkeys mmr:h:$sfx]] : [$n smembers mmr:h:$sfx]}] \
                             [$n hkeys mmr:l:$sfx] [$n pexpiretime mmr:l:$sfx] [$n get mmr:n:$sfx] [lsort [$n smembers mmr:s:$sfx]] \
                             [$n hkeys mmr:p:$sfx] [$n pexpiretime mmr:p:$sfx]]
        }
        return $out
    }

    test {A plain replica of a multi-master node applies the frames with the multi-master rules} {
        assert_equal {1 1 1} [list [status $N mm_rules] [status $R mm_rules] [status $R2 mm_rules]]
        set mm [list c -1 c $::mmr_far hello 9-1 5-1 20-0 hash g g $::mmr_far v2 y g -1]
        assert_equal [list $mm $mm $mm] [mmr_case $N $R $R2 a]
    }

    test {A plain replica follows the mode of its primary: multi-master off, then on again} {
        set old [list c $::mmr_far c -1 base 1-1 10-1 none hash {f g} g -1 {} {x y} {} -2]
        set mm [list c -1 c $::mmr_far hello 9-1 5-1 20-0 hash g g $::mmr_far v2 y g -1]
        $N config set multi-master no
        wait_for_condition 100 50 {
            [status $R mm_rules] == 0 && [status $R2 mm_rules] == 0
        } else {
            fail "the replicas did not get the mode of the primary: [status $R mm_rules] [status $R2 mm_rules]"
        }
        assert_equal [list $old $old $old] [mmr_case $N $R $R2 b]
        $N config set multi-master yes
        wait_for_condition 100 50 {
            [status $R mm_rules] == 1 && [status $R2 mm_rules] == 1
        } else {
            fail "the replicas did not get the mode of the primary: [status $R mm_rules] [status $R2 mm_rules]"
        }
        assert_equal [list $mm $mm $mm] [mmr_case $N $R $R2 c]
    }

    test {An active replica without multi-master applies the frames of a multi-master primary as before, and a node that is not a replica has no rules of a primary} {
        set old [list c $::mmr_far c -1 base 1-1 10-1 none hash {f g} g -1 {} {x y} {} -2]
        set mm [list c -1 c $::mmr_far hello 9-1 5-1 20-0 hash g g $::mmr_far v2 y g -1]
        $R2 config set active-replica yes
        assert_equal 0 [status $R2 mm_rules]
        assert_equal [list $mm $mm $old] [mmr_case $N $R $R2 d]
        $R2 config set active-replica no
        assert_equal 1 [status $R2 mm_rules]
        $R2 replicaof no one
        assert_equal 0 [status $R2 mm_rules]
        $R2 replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $R2 master_link_status] eq {up}
        } else {
            fail "the replica of the replica did not connect again"
        }
        assert_equal 1 [status $R2 mm_rules]
    }

    # The key clock part of mm_digest: a node without multi-master has no content terms.
    proc mmr_clocks {r} {
        set all 0x[status $r mm_digest]
        set content 0x[status $r mm_content_digest]
        format %016llx [expr {$all ^ $content}]
    }

    # Send the frames of a node without list IDs and stream elements that make a multi-master node send a full-value
    # repair of a list or stream key, for keys with the suffix sfx: an old stream trim (key x), an old DEL of a list that
    # such a frame changed (key l), an old list write that is concurrent with a newer one (key c), an old write of another
    # type over such a list (key t), and an LMOVE whose source lost a type conflict (destination md). Return the number of
    # repairs and the key clocks of N, R and R2, and if the keys are the same on the three nodes, when the replicas have
    # the frames.
    proc mmr_repair_case {N R R2 sfx} {
        set p [valkey_client -2]
        $p select 9
        assert_equal OK [$p replconf capa rreplay-peer]
        set origin [format %040d [incr ::mmr_origin]]
        set ts [clock microseconds]
        set rid 0
        set before [list [status $N mvcc_sequence_repairs] [status $R mvcc_sequence_repairs] [status $R2 mvcc_sequence_repairs]]
        foreach f [list {1000 XADD x 1-1 f a} {1100 XADD x 2-1 f b} {1200 XADD x 3-1 f c} {2000 XTRIM x MAXLEN 2} \
                        {100 RPUSH l base} {300 LPUSH l x} {200 DEL l} \
                        {100 RPUSH c base} {300 LPUSH c b} {200 LPUSH c a} \
                        {100 RPUSH t base} {300 LPUSH t x} {200 HSET t f v} \
                        {3000 HSET ms f v} {1000 RPUSH md a} [list 2000 LMOVE ms mmr:md:$sfx LEFT RIGHT]] {
            mm_peer_rreplay $p $origin 9 [incr rid] [expr {$ts + [lindex $f 0]}] [lindex $f 1] mmr:[lindex $f 2]:$sfx {*}[lrange $f 3 end]
        }
        $p close
        $N incr mmr:sentinel
        wait_for_condition 100 100 {
            [$R2 get mmr:sentinel] eq [$N get mmr:sentinel]
        } else {
            fail "the frames did not reach the replicas"
        }
        set repairs {}
        foreach n [list $N $R $R2] b $before {lappend repairs [expr {[status $n mvcc_sequence_repairs] - $b}]}
        set same 1
        foreach k {x l c t ms md} {
            set v [$N debug digest-value mmr:$k:$sfx]
            if {[$R debug digest-value mmr:$k:$sfx] ne $v || [$R2 debug digest-value mmr:$k:$sfx] ne $v} {set same 0}
        }
        return [list $repairs [list [mmr_clocks $N] [mmr_clocks $R] [mmr_clocks $R2]] $same]
    }

    test {A replica of a multi-master node makes no full-value repair of a list or stream key: it gets the repair of its primary} {
        lassign [mmr_repair_case $N $R $R2 e] repairs clocks same
        assert_equal {5 0 0} $repairs
        assert_equal 1 $same
        assert_equal [lrepeat 3 [lindex $clocks 0]] $clocks
    }

    test {An active replica without multi-master makes the full-value repair as before} {
        $R2 config set active-replica yes
        lassign [mmr_repair_case $N $R $R2 f] repairs clocks same
        $R2 config set active-replica no
        assert_equal {5 0} [lrange $repairs 0 1]
        assert_morethan [lindex $repairs 2] 0
        assert_equal [lindex $clocks 0] [lindex $clocks 1]
    }
}
}
}
