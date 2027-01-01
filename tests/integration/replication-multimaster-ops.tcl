# Partial writes in clock order (spec 017): APPEND, SETRANGE, SETBIT, BITFIELD, PFADD, PFMERGE, the INCR commands, INCREX, HINCRBY, HINCRBYFLOAT, ZINCRBY and ZADD INCR go out as MMOP.
# The convergence cases apply the same RREPLAY frames in all orders, each order to a different key. All keys must have the state of the clock order.
# The frames of one origin come out of order, so the servers that get them pause the GC (it removes the entries that are older than the progress of an origin).

proc mmo_perms {l} {
    if {[llength $l] <= 1} {return [list $l]}
    set out {}
    for {set i 0} {$i < [llength $l]} {incr i} {
        foreach p [mmo_perms [lreplace $l $i $i]] {
            lappend out [linsert $p 0 [lindex $l $i]]
        }
    }
    return $out
}

proc mmo_state {r key} {
    list [$r type $key] [$r debug digest-value $key] [$r pexpiretime $key]
}

# The value of a key as one list: the type, the value in a fixed order, and the absolute TTL.
proc mmo_value {n k} {
    set t [$n type $k]
    switch $t {
        hash {set v [lsort -stride 2 [$n hgetall $k]]}
        set {set v [lsort [$n smembers $k]]}
        zset {set v [$n zrange $k 0 -1 withscores]}
        list {set v [$n lrange $k 0 -1]}
        stream {set v [lmap e [$n xrange $k - +] {lindex $e 0}]}
        string {set v [$n get $k]}
        default {set v {}}
    }
    list $t $v [$n pexpiretime $k]
}

# The fields of a hash with their values and their absolute TTLs, in a fixed order, and the TTL of the key.
proc mmo_fields {n k} {
    set out {}
    foreach {f v} [lsort -stride 2 [$n hgetall $k]] {
        lappend out $f $v [lindex [$n hpexpiretime $k FIELDS 1 $f] 0]
    }
    list $out [$n pexpiretime $k]
}

# Apply base, then each order of frames to the hash name:N. Return the fields of name:0 (mmo_fields). Fail if a key differs.
proc mmo_fconverge {peer name base frames} {
    set i 0
    set want {}
    foreach order [mmo_perms $frames] {
        set key "$name:$i"
        mmo_apply $peer $key $base
        mmo_apply $peer $key $order
        set got [mmo_fields r $key]
        if {$i == 0} {
            set want $got
        } elseif {$got ne $want} {
            fail "$name: order $order gives $got, order 0 gives $want"
        }
        incr i
    }
    assert_equal OK [r debug mm-digest-check]
    return $want
}

# The frames of a hash field TTL that ends between partial writes of the field, from the clock t: name, base, frames and
# the fields that the clock order gives (mmo_fields). Field f expires at x, between the writes before and after it.
proc mmo_fexp_cases {t} {
    set x [expr {($t + 3000000) / 1000}]
    set y [expr {($t + 9000000) / 1000}]
    set s "[expr {$t + 100}] HSETEX KEY PXAT $x FIELDS 1 f 1"
    list \
        fe {} [list "$t HSET KEY f 1 g 1" $s "[expr {$t + 5000000}] OP HINCRBY f 5" "[expr {$t + 2000000}] OP HINCRBY f 2"] [list {f 5 -1 g 1 -1} -1] \
        ff [list "$t HSET KEY g 1"] [list "[expr {$t + 100}] HSETEX KEY PXAT $x FIELDS 1 f 1.5" "[expr {$t + 5000000}] OP HINCRBYFLOAT f 0.5" "[expr {$t + 2000000}] OP HINCRBYFLOAT f 2"] [list {f 0.5 -1 g 1 -1} -1] \
        fm [list "$t HSET KEY g 1"] [list $s "[expr {$t + 1000000}] OP HINCRBY f 2" "[expr {$t + 2000000}] OP HINCRBY f 3" "[expr {$t + 5000000}] OP HINCRBY f 5" "[expr {$t + 6000000}] OP HINCRBY f 7"] [list {f 12 -1 g 1 -1} -1] \
        fs [list "$t HSET KEY g 1"] [list $s "[expr {$t + 5000000}] OP HINCRBY f 5" "[expr {$t + 6000000}] HSETEX KEY PXAT $y FIELDS 1 f 7" "[expr {$t + 2000000}] OP HINCRBY f 2"] [list [list f 7 $y g 1 -1] -1]
}

proc mmo_peer {level} {
    set peer [valkey_client $level]
    $peer select 9
    assert_equal OK [$peer replconf capa rreplay-peer]
    return $peer
}

# A frame is {ts CMD args} (a full write of KEY) or {ts OP CMD args} (a partial write of KEY, as MMOP). An origin can follow ts as @origin.
proc mmo_frame {key f} {
    set ts [lindex $f 0]
    set f [lrange $f 1 end]
    set origin $::mmo_origin
    if {[string index [lindex $f 0] 0] eq {@}} {
        set origin [string range [lindex $f 0] 1 end]
        set f [lrange $f 1 end]
    }
    set f [string map [list KEY $key] $f]
    if {[lindex $f 0] eq {OP}} {
        return [list $origin $ts MMOP $key $ts $origin {*}[lrange $f 1 end]]
    }
    return [list $origin $ts {*}$f]
}

proc mmo_apply {peer key frames} {
    foreach f $frames {
        set fr [mmo_frame $key $f]
        mm_peer_rreplay $peer [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
    }
}

# As mmo_apply, with the frames in a pipeline on a new peer link.
proc mmo_apply_fast {key frames} {
    set rd [valkey_deferring_client]
    $rd select 9
    $rd read
    $rd replconf capa rreplay-peer
    $rd read
    set rids {}
    foreach f $frames {
        set fr [mmo_frame $key $f]
        lappend rids [incr ::mmo_rid]
        $rd rreplay [lindex $fr 0] 9 $::mmo_rid [lindex $fr 1] {*}[lrange $fr 2 end]
        if {[llength $rids] == 1000} {
            mm_peer_acks $rd $rids
            set rids {}
        }
    }
    mm_peer_acks $rd $rids
    $rd close
}

# Send the frames {key frame} on a new peer link in one write, so the server reads them in one input batch.
proc mmo_apply_one_batch {kfs} {
    set c [valkey_deferring_client 0]
    $c select 9
    $c read
    $c replconf capa rreplay-peer
    $c read
    set buf {}
    set rids {}
    foreach kf $kfs {
        set fr [mmo_frame [lindex $kf 0] [lindex $kf 1]]
        lappend rids [incr ::mmo_rid]
        append buf [formatCommand rreplay [lindex $fr 0] 9 $::mmo_rid [lindex $fr 1] {*}[lrange $fr 2 end]]
    }
    assert_lessthan [string length $buf] 16000
    fconfigure [$c channel] -buffering full -buffersize 65536
    $c write $buf
    $c flush
    mm_peer_acks $c $rids
    $c close
}

# Apply base, then each of the orders of frames to the key name:N, on a new peer link. Return the state of name:0. Fail if a key differs.
proc mmo_converge_orders {name base orders} {
    set peer [mmo_peer 0]
    set i 0
    foreach order $orders {
        set key "$name:$i"
        mmo_apply $peer $key $base
        mmo_apply $peer $key $order
        set got [mmo_state r $key]
        if {$i == 0} {
            set want $got
        } elseif {$got ne $want} {
            fail "$name: order $order gives $got, order 0 gives $want"
        }
        incr i
    }
    $peer close
    assert_equal OK [r debug mm-digest-check]
    return $want
}

# Apply base, then each order of frames to the key name:N. Return the state of name:0. Fail if a key differs.
proc mmo_converge {peer name base frames} {
    set i 0
    set want {}
    foreach order [mmo_perms $frames] {
        set key "$name:$i"
        mmo_apply $peer $key $base
        mmo_apply $peer $key $order
        set got [mmo_state r $key]
        if {$i == 0} {
            set want $got
        } elseif {$got ne $want} {
            fail "$name: order $order gives $got, order 0 gives $want"
        }
        incr i
    }
    assert_equal OK [r debug mm-digest-check]
    return $want
}

set ::mmo_origin 3333333333333333333333333333333333333333
set ::mmo_origin2 4444444444444444444444444444444444444444
set ::mmo_rid 0
set ::mmo_ocount 0

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9
    r debug mm-gc-pause 1
    set peer [mmo_peer 0]

    test {MM ops: concurrent APPEND converges to the clock order without a rewind} {
        set rw [status r mm_ops_rewinds]
        set cm [status r mm_ops_commuted]
        mmo_converge $peer o:app {{100 SET KEY base}} {{200 OP APPEND a} {300 OP APPEND b} {250 OP APPEND c} {220 OP APPEND {}}}
        assert_equal baseacb [r get o:app:0]
        assert_equal $rw [status r mm_ops_rewinds]
        assert_morethan [status r mm_ops_commuted] $cm
    }

    test {MM ops: a late APPEND before an APPEND that made the key, or after another partial write, converges to the clock order} {
        mmo_converge $peer o:app2 {} {{200 OP APPEND a} {300 OP APPEND b} {150 OP APPEND c}}
        assert_equal cab [r get o:app2:0]
        mmo_converge $peer o:app3 {{100 SET KEY base}} {{200 OP APPEND a} {300 OP SETRANGE 1 Z} {250 OP APPEND c} {350 OP APPEND d}}
        assert_equal bZseacd [r get o:app3:0]
        assert_morethan [status r mm_ops_rewinds] 0
    }

    test {MM ops: a late APPEND or range write that passes the string size limit in the clock order converges to the clock order} {
        r config set proto-max-bulk-len 1048576
        set big [string repeat a 1048571]
        mmo_converge $peer o:lim [list "100 SET KEY $big"] {{200 OP APPEND xyz} {300 OP APPEND abc}}
        assert_equal [expr {1048571 + 3}] [r strlen o:lim:0]
        assert_equal axyz [r getrange o:lim:0 1048570 -1]
        mmo_converge $peer o:lim2 [list "100 SET KEY $big"] {{200 OP SETRANGE 1048575 xy} {300 OP SETBIT 0 1} {150 OP APPEND q}}
        assert_equal [expr {1048571 + 1}] [r strlen o:lim2:0]
        assert_equal {225} [r bitfield_ro o:lim2:0 GET u8 0]
        r config set proto-max-bulk-len 536870912
    }

    test {MM ops: late range writes and APPEND writes before a tail of both go in without a rewind when no length or offset changes} {
        set steps {
            {300 OP SETRANGE 2 QQ} {} {}
            {350 OP APPEND ab} {} {}
            {200 OP APPEND cd} commuted 01QQ456789cdab
            {250 OP SETRANGE 5 Z} commuted 01QQ4Z6789cdab
            {260 OP SETRANGE 11 Y} commuted 01QQ4Z6789cYab
            {270 OP SETRANGE 13 W} rewind "01QQ4Z6789cY\x00Wab"
            {160 OP APPEND !} rewind "01QQ4Z6789!YdWab"
            {150 OP BITFIELD INCRBY u8 0 1} commuted "11QQ4Z6789!YdWab"
            {140 OP APPEND -} rewind "11QQ4Z6789-YcWab"
        }
        mmo_apply $peer o:mix {{100 SET KEY 0123456789}}
        set all {}
        foreach {f kind want} $steps {
            lappend all $f
            set rw [status r mm_ops_rewinds]
            set cm [status r mm_ops_commuted]
            mmo_apply $peer o:mix [list $f]
            if {$kind eq {}} continue
            assert_equal $want [r get o:mix]
            if {$kind eq {commuted}} {
                assert_equal [list $rw [expr {$cm + 1}]] [list [status r mm_ops_rewinds] [status r mm_ops_commuted]]
            } else {
                assert_equal [expr {$rw + 1}] [status r mm_ops_rewinds]
            }
        }
        set mmo_order [lsort -integer -index 0 $all]
        mmo_apply $peer o:mixref [concat [list {100 SET KEY 0123456789}] $mmo_order]
        assert_equal [mmo_state r o:mixref] [mmo_state r o:mix]
        mmo_converge $peer o:mix2 {{100 SET KEY 0123456789}} {{300 OP SETRANGE 2 QQ} {350 OP APPEND ab} {200 OP APPEND cd} {250 OP SETRANGE 5 Z} {260 OP SETBIT 90 1}}
    }

    test {MM ops: SETRANGE with padding and APPEND converge to the clock order} {
        mmo_converge $peer o:rng {{100 SET KEY hello}} {{200 OP SETRANGE 8 xy} {300 OP APPEND zz} {150 OP SETRANGE 0 J}}
        assert_equal "Jello\x00\x00\x00xyzz" [r get o:rng:0]
        mmo_converge $peer o:rng2 {} {{200 OP SETRANGE 3 ab} {300 OP SETRANGE 1 Z} {250 OP APPEND q}}
        assert_equal "\x00Z\x00abq" [r get o:rng2:0]
    }

    test {MM ops: range writes of other bytes of a string apply without a rewind in all orders} {
        set rw [status r mm_ops_rewinds]
        set cm [status r mm_ops_commuted]
        mmo_converge $peer o:rc {{100 SET KEY abcdefgh}} {{200 OP SETBIT 70 1} {300 OP SETRANGE 12 xy} {250 OP BITFIELD SET u8 #20 65} {350 OP SETBIT 3 1}}
        assert_equal "qbcdefgh\x02\x00\x00\x00xy\x00\x00\x00\x00\x00\x00A" [r get o:rc:0]
        assert_equal $rw [status r mm_ops_rewinds]
        assert_morethan [status r mm_ops_commuted] $cm
    }

    test {MM ops: range writes of the same bytes, writes that make the string longer and APPEND converge to the clock order} {
        mmo_converge $peer o:rc2 {{100 SET KEY ab}} {{200 OP SETBIT 30 1} {300 OP SETBIT 31 1} {250 OP BITFIELD INCRBY u8 24 5} {400 OP APPEND zz} {350 OP SETRANGE 2 Q}}
        assert_equal "abQ\x07zz" [r get o:rc2:0]
        mmo_converge $peer o:rc3 {{100 SET KEY ab}} {{200 OP SETRANGE 1 x} {300 OP SETBIT 47 1} {250 OP SETBIT 38 1} {150 OP APPEND tail}}
        assert_equal "axtakm" [r get o:rc3:0]
        mmo_converge $peer o:rc4 {{100 SET KEY ab}} {{200 OP SETBIT 30 0} {300 OP SETRANGE 6 Z} {250 OP BITFIELD OVERFLOW FAIL INCRBY u8 0 200} {150 OP APPEND c}}
        assert_equal "abc\x00\x00\x00Z" [r get o:rc4:0]
        mmo_converge $peer o:rc5 {} {{200 OP SETBIT 10 1} {300 OP SETRANGE 0 Z} {250 OP SETBIT 30 1} {220 OP SETRANGE 5 q}}
        assert_equal "Z \x00\x02\x00q" [r get o:rc5:0]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: random range writes and APPEND in any order give the value of the clock order} {
        set t0 [expr {[clock microseconds] - 3600000000}]
        set cm [status r mm_ops_commuted]
        for {set round 0} {$round < 40} {incr round} {
            expr {srand($round + 1)}
            set frames {}
            for {set i 1} {$i <= 40} {incr i} {
                set ts [expr {$t0 + $round * 1000 + $i * 10}]
                set kind [expr {int(rand() * 12)}]
                set off [expr {int(rand() * 24)}]
                if {$kind < 4} {
                    lappend frames "$ts OP SETBIT [expr {$off * 8 + int(rand() * 8)}] [expr {int(rand() * 2)}]"
                } elseif {$kind < 6} {
                    lappend frames "$ts OP SETRANGE $off [string range abcdefgh 0 [expr {int(rand() * 4)}]]"
                } elseif {$kind < 8} {
                    lappend frames "$ts OP BITFIELD INCRBY u8 [expr {$off * 8 + int(rand() * 8)}] [expr {int(rand() * 200)}]"
                } elseif {$kind < 9} {
                    lappend frames "$ts OP BITFIELD SET u16 [expr {$off * 8}] [expr {int(rand() * 60000)}] GET u8 0"
                } elseif {$kind < 10} {
                    lappend frames "$ts OP BITFIELD OVERFLOW FAIL INCRBY u8 [expr {$off * 8}] 100"
                } elseif {$kind < 11} {
                    lappend frames "$ts OP SETRANGE [expr {$off + 30}] {}"
                } else {
                    lappend frames "$ts OP APPEND [string range xyz 0 [expr {int(rand() * 3)}]]"
                }
            }
            set shuffled [lsort -command {apply {{a b} {expr {int(rand() * 3) - 1}}}} $frames]
            mmo_apply $peer o:rf$round:ref [list "$t0 SET KEY base" {*}$frames]
            mmo_apply $peer o:rf$round [list "$t0 SET KEY base" {*}$shuffled]
            if {[r get o:rf$round] ne [r get o:rf$round:ref]} {
                fail "round $round: [r get o:rf$round] is not the clock order [r get o:rf$round:ref]"
            }
        }
        assert_morethan [status r mm_ops_commuted] $cm
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: SETBIT and BITFIELD with WRAP, SAT and FAIL converge to the clock order} {
        mmo_converge $peer o:bit {} {{200 OP SETBIT 7 1} {250 OP BITFIELD INCRBY u8 0 10} {300 OP BITFIELD OVERFLOW SAT INCRBY u8 0 250} {350 OP BITFIELD OVERFLOW FAIL INCRBY u8 0 1}}
        assert_equal {255} [r bitfield o:bit:0 GET u8 0]
        mmo_converge $peer o:bit2 {{100 SET KEY a}} {{200 OP BITFIELD OVERFLOW WRAP INCRBY u8 0 200 SET u8 16 7} {300 OP SETBIT 30 1} {250 OP BITFIELD INCRBY i8 8 -100}}
        assert_equal {41 -100 7} [r bitfield o:bit2:0 GET u8 0 GET i8 8 GET u8 16]
        assert_equal 1 [r getbit o:bit2:0 30]
    }

    test {MM ops: INCR, INCRBY, DECR, DECRBY and INCRBYFLOAT converge to the clock order} {
        mmo_converge $peer o:int {{100 SET KEY 10}} {{200 OP INCRBY 5} {300 OP DECR} {250 OP INCR} {260 OP DECRBY 3}}
        assert_equal 12 [r get o:int:0]
        mmo_converge $peer o:flt {{100 SET KEY 1.5}} {{200 OP INCRBYFLOAT 0.25} {300 OP INCRBYFLOAT 2}}
        assert_equal 3.75 [r get o:flt:0]
        mmo_converge $peer o:mix {{100 SET KEY 10}} {{200 OP APPEND 0} {300 OP INCR}}
        assert_equal 101 [r get o:mix:0]
    }

    test {MM ops: an INCR that fails in one order and not in the other converges to the clock order} {
        mmo_converge $peer o:fail {{100 SET KEY 5}} {{200 OP APPEND x} {300 OP INCR} {250 OP SETRANGE 1 7}}
        assert_equal 58 [r get o:fail:0]
    }

    test {MM ops: HINCRBY and HINCRBYFLOAT converge to the clock order} {
        mmo_converge $peer o:h {{100 HSET KEY f 1 g 2}} {{200 OP HINCRBY f 10} {300 OP HINCRBY f 100} {250 OP HINCRBYFLOAT g 0.5} {260 OP HINCRBY n 1}}
        assert_equal {f 111 g 2.5 n 1} [lsort -stride 2 [r hgetall o:h:0]]
    }

    test {MM ops: ZINCRBY and ZADD INCR converge to the clock order} {
        mmo_converge $peer o:z {{100 ZADD KEY 1 a}} {{200 OP ZINCRBY 2 a} {300 OP ZADD INCR 10 a} {250 OP ZADD XX INCR 5 b} {260 OP ZINCRBY 1 b}}
        assert_equal {a 13 b 1} [lsort -stride 2 [r zrange o:z:0 0 -1 withscores]]
    }

    test {MM ops: ZADD GT and LT keep the highest and the lowest score, in the clock order} {
        mmo_converge $peer o:zg {{100 ZADD KEY 100 p 5 q}} {{200 OP ZADD GT 200 p} {300 OP ZADD GT 150 p} {250 OP ZADD LT 3 q} {260 OP ZADD LT 4 q}}
        assert_equal {p 200 q 3} [lsort -stride 2 [r zrange o:zg:0 0 -1 withscores]]
        mmo_converge $peer o:zh {{100 ZADD KEY 100 p}} {{200 OP ZADD GT 200 p} {300 ZADD KEY 10 p} {400 OP ZADD GT 50 p} {350 OP ZADD GT XX 9 n} {360 OP ZADD GT 1 m}}
        assert_equal {m 1 p 50} [lsort -stride 2 [r zrange o:zh:0 0 -1 withscores]]
        mmo_converge $peer o:zi {} {{200 OP ZADD GT 7 p} {250 OP ZINCRBY 1 p} {300 OP ZADD GT 7.5 p} {350 ZREM KEY p} {400 OP ZADD LT 9 p}}
        assert_equal {p 9} [r zrange o:zi:0 0 -1 withscores]
    }

    test {MM ops: a client ZADD GT or LT goes out as one operation for each member that it changed} {
        r zadd o:zo 100 a 100 b 100 A
        set repl [attach_to_replication_stream]
        assert_equal 3 [r zadd o:zo GT CH 200 a 50 b 150 A 7 c]
        assert_equal 0 [r zadd o:zo GT CH 10 a 10 b]
        assert_equal 2 [r zadd o:zn LT 5 x 3 x 4 x 1 y]
        assert_error {*not a valid float*} {r zadd o:zo GT 900 a nofloat b}
        assert_equal 0 [r zadd o:zo GT XX 1 n1 2 n2]
        assert_equal 1 [r zadd o:zo GT 1 d]
        r set o:end 1
        set ops {}
        while 1 {
            set cmd [read_from_replication_stream $repl]
            if {$cmd eq {}} {fail "no end frame in the replication stream"}
            set l [string map {\{ { } \} { }} $cmd]
            foreach {- key ts score member} [regexp -all -inline {(o:z[on]) (\d+) [0-9a-f]{40} (?:ZADD|zadd) (?:GT|LT) (?:CH )?(\S+) (\S+)} $l] {
                lappend ops [list $key $score $member]
            }
            if {[string match {*o:end 1*} $cmd]} break
        }
        close_replication_stream $repl
        assert_equal {{o:zo 200 a} {o:zo 150 A} {o:zo 7 c} {o:zn 3 x} {o:zn 1 y} {o:zo 1 d}} $ops
        assert_equal {A 150 a 200 b 100 c 7 d 1} [lsort -stride 2 [r zrange o:zo 0 -1 withscores]]
        assert_equal {x 3 y 1} [lsort -stride 2 [r zrange o:zn 0 -1 withscores]]
    }

    test {MM ops: an older ZADD GT of a peer with a higher score wins over a newer local ZADD GT, for each member} {
        r zadd o:zl 100 p 100 q
        set t [expr {[clock microseconds] + 1000}]
        after 50
        assert_equal 2 [r zadd o:zl GT CH 150 p 150 q]
        mmo_apply $peer o:zl [list "$t OP ZADD GT 200 p" "[expr {$t + 1}] OP ZADD GT 120 q" "[expr {$t + 2}] OP ZADD GT 5 new"]
        assert_equal {new 5 p 200 q 150} [lsort -stride 2 [r zrange o:zl 0 -1 withscores]]
        assert_equal 1 [r zadd o:zm GT 1 a 2 a]
        assert_equal 1 [r zadd o:zm GT 1 b 2 a]
        mmo_apply $peer o:zm [list "$t ZADD KEY 1 z"]
        assert_equal {a 2 b 1 z 1} [lsort -stride 2 [r zrange o:zm 0 -1 withscores]]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: INCREX with NX, XX, LBOUND, UBOUND and SATURATE converges to the clock order} {
        mmo_converge $peer o:ixb {{100 SET KEY 5}} {{200 OP INCREX BYINT 3 UBOUND 9 SATURATE} {220 OP INCREX NX} {250 OP INCR} {280 OP INCREX BYINT 4 UBOUND 10 SATURATE} {300 OP INCREX BYINT -20 LBOUND 0}}
        assert_equal 10 [r get o:ixb:0]
        mmo_converge $peer o:ixf {{100 SET KEY 1.5}} {{200 OP INCREX BYFLOAT 0.25 UBOUND 2} {300 OP INCREX XX BYFLOAT 2 UBOUND 4}}
        assert_equal 3.75 [r get o:ixf:0]
    }

    test {MM ops: INCREX with PXAT, PERSIST and ENX converges to the clock order with the TTL} {
        set f1 [expr {[clock milliseconds] + 100000000}]
        set f2 [expr {$f1 + 1000}]
        set f3 [expr {$f1 + 2000}]
        mmo_converge $peer o:ixt {{100 SET KEY 1}} [list "200 OP INCREX PXAT $f1" "300 OP INCREX BYINT 2 PXAT $f2 ENX" "250 OP INCREX PERSIST" "400 OP INCREX XX PXAT $f3 ENX"]
        assert_equal 6 [r get o:ixt:0]
        assert_equal $f2 [r pexpiretime o:ixt:0]
        mmo_converge $peer o:ixk [list "100 SET KEY 1 PXAT $f1"] {{200 OP INCREX BYINT 2 UBOUND 100} {300 OP INCREX XX}}
        assert_equal 4 [r get o:ixk:0]
        assert_equal $f1 [r pexpiretime o:ixk:0]
    }

    test {MM ops: INCREX with a TTL before the time now but after the time of its entry keeps the key for the newer entries} {
        mmo_converge $peer o:ixp {{100 SET KEY 1}} {{200 OP INCREX PXAT 5000} {300 OP INCREX BYINT 10 PERSIST}}
        assert_equal 12 [r get o:ixp:0]
        assert_equal -1 [r pttl o:ixp:0]
    }

    test {MM ops: PFADD and PFMERGE converge} {
        r pfadd o:hsrc x y
        set hll [r get o:hsrc]
        mmo_converge $peer o:pf {} [list {200 OP PFADD a b} {300 OP PFADD c} [list 250 OP HLLMERGE $hll]]
        assert_equal 5 [r pfcount o:pf:0]
    }

    # Sparse HyperLogLogs: src1 has registers 1 to 4 at 1, src2 has register 0 at 1. Merged in the two orders, the sparse
    # code of Valkey gives different opcodes for the same registers.
    set ::mmo_hll_hdr 48594c4c010000000000000000000080
    set ::mmo_hll_src1 [binary format H* ${::mmo_hll_hdr}00837ffa]
    set ::mmo_hll_src2 [binary format H* ${::mmo_hll_hdr}807ffe]
    set ::mmo_hll_empty [binary format H* ${::mmo_hll_hdr}7fff]

    test {MM ops: HyperLogLog writes that come out of order commute without a rewind and give the same bytes in all orders} {
        set rewinds [status r mm_ops_rewinds]
        set commuted [status r mm_ops_commuted]
        mmo_converge $peer o:pfc [list [list 100 OP HLLMERGE $::mmo_hll_empty]] [list [list 200 OP HLLMERGE $::mmo_hll_src1] [list 300 OP HLLMERGE $::mmo_hll_src2] {250 OP PFADD a}]
        assert_equal $rewinds [status r mm_ops_rewinds]
        assert_morethan [status r mm_ops_commuted] $commuted
        assert_equal sparse [r pfdebug encoding o:pfc:0]
    }

    test {MM ops: a local PFMERGE and PFADD leave the canonical form of the value} {
        r set o:pls1 $::mmo_hll_src1
        r set o:pls2 $::mmo_hll_src2
        r pfmerge o:plm o:pls1
        r pfmerge o:plm o:pls2
        assert_equal [binary format H* ${::mmo_hll_hdr}83807ffa] [r get o:plm]
        r set o:pla $::mmo_hll_src1
        r pfadd o:pla a
        r pfmerge o:pla o:pls2
        r pfadd o:plb a
        r pfmerge o:plb o:pls1 o:pls2
        assert_equal [r get o:plb] [r get o:pla]
    }

    test {MM ops: an older partial write of another kind in a run of HyperLogLog writes gets the value before the run entries after it} {
        mmo_converge $peer o:pfr {{100 OP PFADD seed}} {{200 OP PFADD a} {210 OP PFADD b} {220 OP PFADD c} {205 OP SETRANGE 0 XXXX}}
        r pfadd o:pfr:ref seed a
        assert_equal "XXXX[string range [r get o:pfr:ref] 4 end]" [r get o:pfr:0]
    }

    test {MM ops: the undo of the first entry of a run of HyperLogLog writes sets its value also when the entry changed nothing} {
        mmo_converge $peer o:pfu {{100 OP PFADD seed}} {{200 OP PFADD seed} {210 OP PFADD b} {150 OP SETRANGE 0 XXXX}}
        r pfadd o:pfu:ref seed
        assert_equal "XXXX[string range [r get o:pfu:ref] 4 end]" [r get o:pfu:0]
    }

    test {MM ops: a HyperLogLog write that changed nothing stays in its run: an older HyperLogLog write still commutes} {
        set rewinds [status r mm_ops_rewinds]
        mmo_converge $peer o:pfz {{100 OP PFADD seed}} {{200 OP PFADD seed} {300 OP PFADD x} {150 OP PFADD y}}
        assert_equal $rewinds [status r mm_ops_rewinds]
    }

    test {MM ops: the value before a run entry that a rewind sets has its canonical form} {
        mmo_converge $peer o:pfm [list [list 100 OP HLLMERGE $::mmo_hll_empty]] [list [list 200 OP HLLMERGE $::mmo_hll_src1] [list 210 OP HLLMERGE $::mmo_hll_src2] {220 OP PFADD c} {215 OP SETRANGE 0 XXXX}]
    }

    test {MM ops: a HyperLogLog write after a partial write of another kind keeps the full value before it} {
        mmo_converge $peer o:pfk {{100 OP PFADD seed}} {{205 OP SETRANGE 0 HYLL} {210 OP PFADD b} {220 OP PFADD c} {207 OP SETRANGE 0 XXXX}}
        r pfadd o:pfk:ref seed
        assert_equal "XXXX[string range [r get o:pfk:ref] 4 end]" [r get o:pfk:0]
    }

    test {MM ops: the GC of the first entries of a run of HyperLogLog writes keeps the value before the next entry} {
        set removed [status r mm_ops_gc_removed]
        mmo_apply $peer o:pfg {{100 OP PFADD seed} {200 OP PFADD a} {300 OP PFADD b} {400 OP PFADD c}}
        assert_equal OK [r debug mm-ops-gc 350]
        assert_morethan_equal [status r mm_ops_gc_removed] [expr {$removed + 3}]
        mmo_apply $peer o:pfg {{380 OP SETRANGE 0 XXXX}}
        r pfadd o:pfg:ref seed a b
        assert_equal "XXXX[string range [r get o:pfg:ref] 4 end]" [r get o:pfg]
    }

    test {MM ops: late HyperLogLog writes of a peer on a long local run take no rewind and keep no value for each entry} {
        set elems {}
        for {set i 0} {$i < 6000} {incr i} { lappend elems e$i }
        r pfadd o:pfl:src {*}$elems
        assert_equal dense [r pfdebug encoding o:pfl:src]
        r set o:pfl [r get o:pfl:src]
        set t0 [clock microseconds]
        after 5
        set mem [s used_memory]
        for {set i 0} {$i < 1000} {incr i} { r pfadd o:pfl l$i }
        assert_lessthan [expr {[s used_memory] - $mem}] 3000000
        set rewinds [status r mm_ops_rewinds]
        set commuted [status r mm_ops_commuted]
        set frames {}
        for {set i 0} {$i < 1000} {incr i} { lappend frames [list [expr {$t0 + $i + 1}] OP PFADD p$i] }
        set start [clock milliseconds]
        mmo_apply $peer o:pfl $frames
        assert_lessthan [expr {[clock milliseconds] - $start}] 5000
        assert_equal $rewinds [status r mm_ops_rewinds]
        assert_equal [expr {$commuted + 1000}] [status r mm_ops_commuted]
        r set o:pfl:ref [r get o:pfl:src]
        for {set i 999} {$i >= 0} {incr i -1} { r pfadd o:pfl:ref p$i l$i }
        assert_equal [r get o:pfl:ref] [r get o:pfl]
    }

    test {MM ops: a run of HyperLogLog writes stays after DEBUG RELOAD, and a later rewind gets the value before the run} {
        r set o:pfd [r get o:pfl:src]
        set t0 [clock microseconds]
        after 5
        for {set i 0} {$i < 100} {incr i} { r pfadd o:pfd d$i }
        set entries [status r mm_ops_entries]
        r debug reload
        assert_equal $entries [status r mm_ops_entries]
        mmo_apply $peer o:pfd [list "[expr {$t0 + 1}] OP SETRANGE 0 HYLL"]
        r set o:pfd:ref [r get o:pfl:src]
        for {set i 0} {$i < 100} {incr i} { r pfadd o:pfd:ref d$i }
        assert_equal [r get o:pfd:ref] [r get o:pfd]
        assert_morethan [status r mm_ops_rewinds] 0
    }

    test {MM ops: a full write between partial writes removes the older partial writes} {
        set lost [status r mm_ops_lost]
        mmo_converge $peer o:full {{100 SET KEY base}} {{200 OP APPEND a} {300 SET KEY new} {400 OP APPEND b} {250 OP APPEND c}}
        assert_equal newb [r get o:full:0]
        assert_morethan [status r mm_ops_lost] $lost
    }

    test {MM ops: a partial write older than the last full write is lost} {
        set lost [status r mm_ops_lost]
        mmo_apply $peer o:old {{500 SET KEY base} {400 OP APPEND x} {450 OP INCR}}
        assert_equal base [r get o:old]
        assert_equal [expr {$lost + 2}] [status r mm_ops_lost]
    }

    test {MM ops: a full write of a hash field resets only the partial writes of that field} {
        mmo_converge $peer o:hf {{100 HSET KEY f 1}} {{200 OP HINCRBY f 5} {300 HSET KEY g x} {250 OP HINCRBY f 7} {350 HSET KEY f 100} {400 OP HINCRBY f 1} {320 OP HINCRBY h 2}}
        assert_equal {f 101 g x h 2} [lsort -stride 2 [r hgetall o:hf:0]]
    }

    test {MM ops: a full write of a sorted set member resets only the partial writes of that member} {
        mmo_converge $peer o:zf {{100 ZADD KEY 1 a 1 b}} {{200 OP ZINCRBY 5 a} {300 ZADD KEY 50 a} {250 OP ZINCRBY 7 b} {400 OP ZINCRBY 1 a}}
        assert_equal {a 51 b 8} [lsort -stride 2 [r zrange o:zf:0 0 -1 withscores]]
    }

    test {MM ops: a partial write of another type changes nothing in all orders} {
        mmo_converge $peer o:type {{100 SET KEY 5}} {{200 OP HINCRBY f 1} {300 OP INCR} {250 OP APPEND 1} {260 OP ZINCRBY 1 m}}
        assert_equal 52 [r get o:type:0]
    }

    test {MM ops: a partial write of another type applies after a newer write of its type wins the type conflict, in all orders} {
        mmo_converge $peer o:rt {{100 SET KEY s}} {{200 OP HINCRBYFLOAT g 2.5} {400 OP HINCRBY i 3} {300 HSET KEY f x}}
        assert_equal {f x g 2.5 i 3} [lsort -stride 2 [r hgetall o:rt:0]]
        mmo_converge $peer o:rtz {{100 SET KEY s}} {{200 OP ZINCRBY 2 m} {300 ZADD KEY 1 n}}
        assert_equal {n 1 m 2} [r zrange o:rtz:0 0 -1 withscores]
    }

    test {MM ops: a delete is a full write} {
        mmo_converge $peer o:del {{100 SET KEY 5}} {{200 OP INCR} {300 DEL KEY} {400 OP INCRBY 7} {350 OP APPEND 3}}
        assert_equal 10 [r get o:del:0]
    }

    test {MM ops: a partial write that makes the key again in a rewind gives the value the encoding of a client write} {
        mmo_apply $peer o:enc1 {{100 SET KEY base} {300 OP APPEND 678} {200 DEL KEY}}
        assert_equal 678 [r get o:enc1]
        assert_equal int [r object encoding o:enc1]
        mmo_apply $peer o:enc2 {{100 SET KEY base} {300 OP APPEND -45} {400 OP INCRBY 5} {200 DEL KEY}}
        assert_equal -40 [r get o:enc2]
        assert_equal int [r object encoding o:enc2]
    }

    test {MM ops: a partial write of the log from the RDB that makes the key again in a rewind gives the value the encoding of a client write} {
        mmo_apply $peer o:enc3 {{100 SET KEY base} {300 OP APPEND ab}}
        mmo_apply $peer o:enc4 {{100 SET KEY base} {300 OP APPEND 9012}}
        r debug reload
        mmo_apply $peer o:enc3 {{200 DEL KEY}}
        mmo_apply $peer o:enc4 {{200 DEL KEY}}
        assert_equal ab [r get o:enc3]
        assert_equal embstr [r object encoding o:enc3]
        assert_equal 9012 [r get o:enc4]
        assert_equal int [r object encoding o:enc4]
    }

    test {MM ops: partial writes with the same clock from two origins are in origin order} {
        mmo_converge $peer o:tie {{100 SET KEY _}} [list "200 @$::mmo_origin2 OP APPEND b" "200 @$::mmo_origin OP APPEND a"]
        assert_equal _ab [r get o:tie:0]
    }

    test {MM ops: a frame that the log has is not applied again} {
        mmo_apply $peer o:dup {{100 SET KEY 1} {200 OP INCR}}
        mmo_apply $peer o:dup {{200 OP INCR}}
        assert_equal 2 [r get o:dup]
    }

    test {MM ops: a late counter write is added to the current value without undo and redo} {
        set undone [status r mm_ops_undone]
        set commuted [status r mm_ops_commuted]
        mmo_apply $peer o:cm {{100 SET KEY 10} {300 OP INCRBY 5} {400 OP INCR} {200 OP DECRBY 3} {250 OP INCR}}
        mmo_apply $peer o:hcm {{100 HSET KEY f 1 g 1} {300 OP HINCRBY f 5} {400 OP HINCRBY g 2} {200 OP HINCRBY f 10} {250 OP HINCRBY g -1}}
        assert_equal 14 [r get o:cm]
        assert_equal {f 16 g 2} [lsort -stride 2 [r hgetall o:hcm]]
        assert_equal $undone [status r mm_ops_undone]
        assert_equal [expr {$commuted + 4}] [status r mm_ops_commuted]
        mmo_apply $peer o:cm {{150 OP APPEND 0}}
        assert_equal 104 [r get o:cm]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: a late counter write before a write that made the key converges to the clock order} {
        mmo_converge $peer o:cbar {} {{100 OP INCRBY 1} {200 OP APPEND z} {300 OP INCRBY 5}}
        assert_equal 1z [r get o:cbar:0]
        mmo_converge $peer o:hbar {{50 HSET KEY x 1}} {{100 OP HINCRBY f 1} {200 OP HINCRBYFLOAT f 0.5} {300 OP HINCRBY f 5}}
        assert_equal {f 1.5 x 1} [lsort -stride 2 [r hgetall o:hbar:0]]
    }

    test {MM ops: late counter writes that can overflow in another order converge to the clock order} {
        mmo_converge $peer o:ovf {{100 SET KEY 9223372036854775797}} {{300 OP INCRBY 10} {200 OP INCRBY 5}}
        assert_equal 9223372036854775802 [r get o:ovf:0]
        mmo_converge $peer o:unf {{100 SET KEY -9223372036854775797}} {{300 OP DECRBY 10} {200 OP DECRBY 5}}
        assert_equal -9223372036854775802 [r get o:unf:0]
        mmo_converge $peer o:hovf {{100 HSET KEY f 9223372036854775797}} {{300 OP HINCRBY f 10} {200 OP HINCRBY f 5}}
        assert_equal 9223372036854775802 [r hget o:hovf:0 f]
        mmo_converge $peer o:ovf2 {{100 SET KEY 9223372036854775802}} {{300 OP DECRBY 10} {200 OP INCRBY 12}}
        assert_equal 9223372036854775792 [r get o:ovf2:0]
    }

    test {MM ops: a late counter write is added without a rewind after a full write of an element removed the other entries} {
        mmo_apply $peer o:hrm {{100 HSET KEY f 0 g 0} {300 OP HINCRBY f 9000000000000000000} {301 OP HINCRBY f -9000000000000000000} {305 OP HINCRBYFLOAT f 0.5} {320 OP HINCRBY g 1} {400 HSET KEY f 5}}
        set commuted [status r mm_ops_commuted]
        mmo_apply $peer o:hrm {{200 OP HINCRBY g 1}}
        assert_equal [expr {$commuted + 1}] [status r mm_ops_commuted]
        assert_equal {f 5 g 2} [lsort -stride 2 [r hgetall o:hrm]]
    }

    test {MM ops: long logs in any order give the value of the clock order} {
        set n 1500
        set order {}
        for {set i 0} {$i < $n} {incr i} { lappend order $i }
        set shuffled [lsort -command {apply {{a b} {expr {int(rand() * 3) - 1}}}} $order]
        set want ""
        foreach i $order { append want [format %c [expr {65 + $i % 26}]] }
        set frames {}
        set cframes {}
        foreach i $shuffled {
            set o [expr {$i % 2 ? $::mmo_origin : $::mmo_origin2}]
            lappend frames "[expr {1000 + $i}] @$o OP APPEND [format %c [expr {65 + $i % 26}]]"
            lappend cframes "[expr {1000 + $i}] @$o OP INCRBY [expr {$i + 1}]"
        }
        mmo_apply $peer o:long [concat {{900 SET KEY _}} $frames]
        mmo_apply $peer o:clong [concat {{900 SET KEY 0}} $cframes]
        assert_equal "_$want" [r get o:long]
        assert_equal [expr {$n * ($n + 1) / 2}] [r get o:clong]
        set entries [status r mm_ops_entries]
        r debug reload
        assert_equal $entries [status r mm_ops_entries]
        mmo_apply $peer o:clong {{1200 OP APPEND x} {1200 @9999999999999999999999999999999999999999 SET KEY 7}}
        assert_equal [expr {7 + ($n - 201) * ($n + 202) / 2}] [r get o:clong]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: the GC removes the old part of a long log, and late writes still go to their clock order} {
        set now [clock microseconds]
        set old [expr {$now - 100000000}]
        set new [expr {$now + 100000000}]
        set frames [list "[expr {$old - 1000}] SET KEY _"]
        set cframes [list "[expr {$old - 1000}] SET KEY 0"]
        for {set i 0} {$i < 700} {incr i} {
            lappend frames "[expr {$old + $i}] OP APPEND o" "[expr {$new + 2 * $i}] OP APPEND [format %c [expr {65 + $i % 26}]]"
            lappend cframes "[expr {$old + $i}] OP INCR" "[expr {$new + 2 * $i}] OP INCRBY 2"
        }
        mmo_apply $peer o:gcl $frames
        mmo_apply $peer o:gcc $cframes
        set entries [status r mm_ops_entries]
        r config set mvcc-tombstone-max-age 10
        r debug mm-gc-pause 0
        wait_for_condition 100 50 {[status r mm_ops_entries] <= $entries - 1400} else {
            fail "the GC did not remove the old entries: [status r mm_ops_entries] of $entries"
        }
        assert_morethan_equal [status r mm_ops_entries] 1400
        r debug mm-gc-pause 1
        r config set mvcc-tombstone-max-age 86400
        set late {}
        set clate {}
        for {set i 0} {$i < 700} {incr i 7} {
            lappend late "[expr {$new + 2 * $i + 1}] OP APPEND -"
            lappend clate "[expr {$new + 2 * $i + 1}] OP INCRBY 1000"
        }
        mmo_apply $peer o:gcl [lreverse $late]
        mmo_apply $peer o:gcc [lreverse $clate]
        set want "_[string repeat o 700]"
        for {set i 0} {$i < 700} {incr i} {
            append want [format %c [expr {65 + $i % 26}]]
            if {$i % 7 == 0} {append want -}
        }
        assert_equal $want [r get o:gcl]
        assert_equal [expr {700 + 1400 + 100000}] [r get o:gcc]
        mmo_apply $peer o:gcc [list "[expr {$new + 3}] OP APPEND x"]
        assert_equal 1704x [r get o:gcc]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: a client partial write goes out as MMOP with the clock and the origin of the write} {
        set repl [attach_to_replication_stream]
        r append o:out x
        r incrbyfloat o:outf 1.5
        r hincrby o:outh f 2
        r zadd o:outz INCR 3 m
        r zadd o:outz 1 INCR
        r pfadd o:outp a
        r pfmerge o:outm o:outp
        r decr o:outd
        catch {r incr o:out}
        r set o:end 1
        set frames {}
        while 1 {
            set cmd [read_from_replication_stream $repl]
            if {$cmd eq {}} {fail "no end frame in the replication stream"}
            if {[string tolower [lindex $cmd 0]] ne {rreplay}} continue
            lappend frames [list [lindex $cmd 4] [lrange $cmd 5 end]]
            if {[lrange $cmd 5 end] eq {set o:end 1}} break
        }
        close_replication_stream $repl
        set origin [status r mm_origin_id]
        set want {{APPEND x} {INCRBYFLOAT 1.5} {HINCRBY f 2} {ZADD INCR 3 m}}
        for {set i 0} {$i < 4} {incr i} {
            lassign [lindex $frames $i] ts payload
            assert_equal [lindex $want $i] [list [string toupper [lindex $payload 4]] {*}[lrange $payload 5 end]]
            assert_equal MMOP [lindex $payload 0]
            assert_equal $ts [lindex $payload 2]
            assert_equal $origin [lindex $payload 3]
        }
        assert_equal {zadd o:outz 1 INCR} [lindex $frames 4 1]
        assert {[string match -nocase {MMOP o:outp * PFADD a} [lindex $frames 5 1]]}
        assert_match {MMOP o:outm * HLLMERGE *} [lindex $frames 6 1]
        assert_equal [r get o:outm] [lindex $frames 6 1 end]
        assert_match {MMOP o:outd * INCRBY -1} [lindex $frames 7 1]
        assert_equal {set o:end 1} [lindex $frames 8 1]
        assert_equal 1 [r pfcount o:outm]
    }

    test {MM ops: a client INCREX goes out as a counter write, or as INCREX with an absolute TTL, or as a full write if its TTL is before now} {
        r set o:oxe 1 PX 100000000
        r set o:oxd 5
        set repl [attach_to_replication_stream]
        r increx o:oxp
        r increx o:oxp BYINT 5
        r increx o:oxf BYFLOAT 1.5
        r increx o:oxt EX 100000 BYINT 2
        r increx o:oxn NX
        r increx o:oxb BYINT 2 UBOUND 10
        r increx o:oxt PERSIST
        r increx o:oxe PXAT 5000 ENX
        r increx o:oxd PXAT 5000
        r set o:end 1
        set frames {}
        while 1 {
            set cmd [read_from_replication_stream $repl]
            if {$cmd eq {}} {fail "no end frame in the replication stream"}
            if {[string tolower [lindex $cmd 0]] ne {rreplay}} continue
            lappend frames [lrange $cmd 5 end]
            if {[lrange $cmd 5 end] eq {set o:end 1}} break
        }
        close_replication_stream $repl
        assert_match {MMOP o:oxp * INCRBY 1} [lindex $frames 0]
        assert_match {MMOP o:oxp * INCRBY 5} [lindex $frames 1]
        assert_match {MMOP o:oxf * INCRBYFLOAT 1.5} [lindex $frames 2]
        set f [lindex $frames 3]
        assert_equal {INCREX PXAT} [string toupper [lrange $f 4 5]]
        assert_equal {BYINT 2} [lrange $f 7 8]
        assert_range [lindex $f 6] [expr {[clock milliseconds] + 99000000}] [expr {[clock milliseconds] + 100000000}]
        assert {[string match -nocase {MMOP o:oxn * INCREX NX} [lindex $frames 4]]}
        assert {[string match -nocase {MMOP o:oxb * INCREX BYINT 2 UBOUND 10} [lindex $frames 5]]}
        assert {[string match -nocase {MMOP o:oxt * INCREX PERSIST} [lindex $frames 6]]}
        assert {[string match -nocase {MMOP o:oxe * INCREX PXAT 5000 ENX} [lindex $frames 7]]}
        assert {[string tolower [lindex $frames 8]] in {{del o:oxd} {unlink o:oxd}}}
        assert_equal {set o:end 1} [lindex $frames 9]
        assert_equal 6 [r get o:oxp]
        assert_equal 2 [r get o:oxe]
        assert_equal 0 [r exists o:oxd]
        assert_equal -1 [r pttl o:oxt]
    }

    test {MM ops: MMOP is refused from a normal client} {
        assert_error {*only for the AOF load*} {r mmop o:refused 100 $::mmo_origin APPEND x}
        assert_equal 0 [r exists o:refused]
    }

    test {MM ops: a client full write drops the log of the key} {
        mmo_apply $peer o:drop {{100 SET KEY a} {200 OP APPEND b}}
        set entries [status r mm_ops_entries]
        r set o:drop z
        assert_equal [expr {$entries - 1}] [status r mm_ops_entries]
        r append o:drop y
        mmo_apply $peer o:drop {{150 OP APPEND c}}
        assert_equal zy [r get o:drop]
    }

    test {MM ops: the log of partial writes stays after DEBUG RELOAD} {
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:rdb [list "$t SET KEY base" "[expr {$t + 200}] OP APPEND a" "[expr {$t + 400}] OP APPEND c"]
        set keys [status r mm_ops_keys]
        set entries [status r mm_ops_entries]
        r debug reload
        assert_equal $keys [status r mm_ops_keys]
        assert_equal $entries [status r mm_ops_entries]
        mmo_apply $peer o:rdb [list "[expr {$t + 300}] OP APPEND b"]
        assert_equal baseabc [r get o:rdb]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: INFO has the fields of the logs of partial writes} {
        foreach f {mm_ops_keys mm_ops_entries mm_ops_rewinds mm_ops_key_rewinds mm_ops_undone mm_ops_lost mm_ops_gc_removed} {
            assert_match {[0-9]*} [status r $f]
        }
        assert_morethan [status r mm_ops_keys] 0
    }

    test {MM ops: multi-master no keeps the logs of partial writes and adds the new ones, until MULTIMASTER CLEARSTATE} {
        set keys [status r mm_ops_keys]
        assert_morethan $keys 0
        r config set multi-master no
        assert_equal $keys [status r mm_ops_keys]
        r append o:plain x
        assert_equal [expr {$keys + 1}] [status r mm_ops_keys]
        r multimaster clearstate
        assert_equal 0 [status r mm_ops_keys]
        assert_equal 0 [status r mm_ops_entries]
        r append o:plain x
        assert_equal 0 [status r mm_ops_keys]
        r config set multi-master yes
    }

    test {MM ops: the log of partial writes comes from the RDB after a restart} {
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:rst [list "$t SET KEY base" "[expr {$t + 200}] OP APPEND a" "[expr {$t + 400}] OP APPEND c"]
        mmo_apply $peer o:rsth [list "$t HSET KEY f 1" "[expr {$t + 200}] OP HINCRBY f 10"]
        set keys [status r mm_ops_keys]
        set entries [status r mm_ops_entries]
        assert_morethan $entries 2
        r save
        $peer close
        restart_server 0 true false
        r select 9
        r debug mm-gc-pause 1
        set peer [mmo_peer 0]
        assert_equal $keys [status r mm_ops_keys]
        assert_equal $entries [status r mm_ops_entries]
        mmo_apply $peer o:rst [list "[expr {$t + 300}] OP APPEND b"]
        assert_equal baseabc [r get o:rst]
        mmo_apply $peer o:rsth [list "[expr {$t + 100}] HSET KEY f 5"]
        assert_equal 15 [r hget o:rsth f]
        assert_equal OK [r debug mm-digest-check]
        $peer close
    }

    test {MM ops: a partial write past the end of the string stays in the log after a restart from the RDB} {
        set peer [mmo_peer 0]
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:past [list "$t SET KEY ab" "[expr {$t + 200}] OP SETRANGE 5 X" "[expr {$t + 250}] OP SETBIT 100 1" "[expr {$t + 400}] OP APPEND c"]
        set entries [status r mm_ops_entries]
        r save
        $peer close
        restart_server 0 true false
        r select 9
        r debug mm-gc-pause 1
        set peer [mmo_peer 0]
        assert_equal $entries [status r mm_ops_entries]
        mmo_apply $peer o:past [list "[expr {$t + 300}] OP APPEND b"]
        r set o:pastref ab
        r setrange o:pastref 5 X
        r setbit o:pastref 100 1
        r append o:pastref b
        r append o:pastref c
        assert_equal [r get o:pastref] [r get o:past]
        assert_equal OK [r debug mm-digest-check]
        $peer close
    }

    test {MM ops: a hash field TTL that ends between two partial writes of the field is in the log in any order, also on a node without links} {
        set peer [mmo_peer 0]
        foreach t [list [expr {[clock microseconds] - 10000000}] [expr {[clock microseconds] + 80000000}]] tag {p n} {
            foreach {name base frames want} [mmo_fexp_cases $t] {
                if {$tag eq {p} && $name eq {fs}} continue
                assert_equal $want [mmo_fconverge $peer o:fl$tag:$name $base $frames]
            }
        }
        assert_equal OK [r debug mm-ops-check]
        $peer close
    }

    test {MM ops: the active expire does not remove a hash field that a late frame can need before the GC passes its expire} {
        set peer [mmo_peer 0]
        set t [expr {[clock microseconds] - 10000000}]
        set x [expr {($t + 3000000) / 1000}]
        mmo_apply $peer o:fcron [list "$t HSET KEY g 1" "[expr {$t + 100}] HSETEX KEY PXAT $x FIELDS 1 f 1"]
        mmo_apply $peer o:fcron2 [list "$t HSETEX KEY PXAT $x FIELDS 1 f 1"]
        set n [s expired_fields]
        for {set i 0} {$i < 10 && [s expired_fields] == $n} {incr i} { after 100 }
        mmo_apply $peer o:fcron [list "[expr {$t + 5000000}] OP HINCRBY f 5" "[expr {$t + 2000000}] OP HINCRBY f 3" "[expr {$t + 1000000}] OP HINCRBY f 2" "[expr {$t + 6000000}] OP HINCRBY f 7"]
        assert_equal {{f 12 -1 g 1 -1} -1} [mmo_fields r o:fcron]
        mmo_apply $peer o:fcron2 [list "[expr {$t + 1000000}] OP HINCRBY f 2"]
        assert_equal {{} -1} [mmo_fields r o:fcron2]
        assert_equal 1 [r exists o:fcron2]
        r config set mvcc-tombstone-max-age 1
        r debug mm-gc-pause 0
        wait_for_condition 50 100 {[r exists o:fcron2] == 0} else {
            fail "the hash field expire is not done after the GC passed it"
        }
        r debug mm-gc-pause 1
        r config set mvcc-tombstone-max-age 86400
        assert_equal {{f 12 -1 g 1 -1} -1} [mmo_fields r o:fcron]
        assert_equal OK [r debug mm-ops-check]
        $peer close
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9
    r debug mm-gc-pause 1
    set peer [mmo_peer 0]

    test {MM ops: an old FLUSHALL removes only the older partial writes, and the logs of the removed keys} {
        mmo_apply $peer o:fl {{100 SET KEY a} {200 OP APPEND b} {400 OP APPEND d}}
        mmo_apply $peer o:fl2 {{100 SET KEY a} {150 OP APPEND b} {250 OP APPEND c}}
        assert_equal 2 [status r mm_ops_keys]
        mmo_apply $peer o:fl {{300 FLUSHALL}}
        assert_equal d [r get o:fl]
        assert_equal 0 [r exists o:fl2]
        assert_equal 1 [status r mm_ops_keys]
        assert_equal 1 [status r mm_ops_entries]
    }

    test {MM ops: a client FLUSHALL and FLUSHDB remove the logs of the removed keys} {
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:cf [list "$t SET KEY a" "[expr {$t + 200}] OP APPEND b"]
        set keys [status r mm_ops_keys]
        assert_morethan $keys 0
        r select 8
        r flushdb
        r select 9
        assert_equal $keys [status r mm_ops_keys]
        r flushdb
        assert_equal 0 [status r mm_ops_keys]
        mmo_apply $peer o:cf [list "[expr {$t + 1000}] SET KEY a" "[expr {$t + 1200}] OP APPEND b"]
        assert_equal 1 [status r mm_ops_keys]
        r flushall
        assert_equal 0 [status r mm_ops_keys]
        assert_equal 0 [status r mm_ops_entries]
    }
}

# MMOP arguments after the key (ts origin command args) that are not valid, for the clock t: an empty origin with each
# kind of target, a bad clock, and an inner command that is not a partial write or has a bad arity.
proc mmo_bad_ops {t} {
    set o $::mmo_origin
    list [list $t {} INCR] [list $t {} HINCRBY f 1] [list $t {} ZADD INCR 1 m] [list 0 $o INCR] [list x $o INCR] \
        [list $t $o SET v] [list $t $o NOSUCHCMD] [list $t $o INCRBY] [list $t $o ZADD 1 m]
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9
    r debug mm-gc-pause 1

    test {MM ops: an MMOP of a peer frame that is not valid (empty origin, bad clock, bad inner command) is refused, the node does not crash} {
        set t [clock microseconds]
        set origin [string repeat 5 40]
        set logged [count_log_message 0 "MMOP is not valid"]
        set i 0
        foreach op [mmo_bad_ops $t] {
            set p [mmo_peer 0]
            catch {$p rreplay $origin 9 [incr ::mmo_rid] $t MMOP o:bad:$i {*}$op}
            catch {$p close}
            assert_equal PONG [r ping]
            assert_equal 0 [r exists o:bad:$i]
            incr i
        }
        assert_equal [expr {$logged + $i}] [count_log_message 0 "MMOP is not valid"]
        assert_equal 0 [status r mm_ops_entries]
    }
}

set server_path [tmpdir server.mm-ops-bad.aof]
set aof_dirpath "$server_path/appendonlydir"
set aof_file "$aof_dirpath/appendonly.aof.1$::incr_aof_suffix$::aof_format_suffix"
set aof_manifest_file "$aof_dirpath/appendonly.aof$::manifest_suffix"
set mmo_bad_count [llength [mmo_bad_ops 1]]
create_aof $aof_dirpath $aof_file {
    append_to_aof [formatCommand select 9]
    set i 0
    foreach op [mmo_bad_ops [clock microseconds]] {
        append_to_aof [formatCommand mmop o:bad:$i {*}$op]
        incr i
    }
    append_to_aof [formatCommand set o:bad:after v]
}
create_aof_manifest $aof_dirpath $aof_manifest_file {
    append_to_manifest "file appendonly.aof.1.incr.aof seq 1 type i\n"
}

start_server [list tags {"repl external:skip"} overrides [list active-replica yes multi-master yes replica-read-only no propagation-error-behavior ignore appendonly yes appenddirname appendonlydir appendfilename appendonly.aof auto-aof-rewrite-percentage 0 dir $server_path] keep_persistence true] {
    test {MM ops: the AOF load refuses each MMOP that is not valid (empty origin, bad clock, bad inner command) and goes on} {
        r select 9
        assert_equal v [r get o:bad:after]
        assert_equal $mmo_bad_count [s unexpected_error_replies]
        for {set i 0} {$i < $mmo_bad_count} {incr i} { assert_equal 0 [r exists o:bad:$i] }
        assert_equal 0 [s mm_ops_entries]
    }
}

# The commands of AOF data (RESP arrays), each as a list of its arguments. Annotation lines are not commands.
proc mmo_aof_cmds {data} {
    set out {}
    set i 0
    set n [string length $data]
    while {$i < $n} {
        set e [string first "\r\n" $data $i]
        if {[string index $data $i] eq "#"} {
            set i [expr {$e + 2}]
            continue
        }
        set argc [string range $data [expr {$i + 1}] [expr {$e - 1}]]
        set i [expr {$e + 2}]
        set cmd {}
        for {set a 0} {$a < $argc} {incr a} {
            set e [string first "\r\n" $data $i]
            set len [string range $data [expr {$i + 1}] [expr {$e - 1}]]
            set i [expr {$e + 2}]
            lappend cmd [string range $data $i [expr {$i + $len - 1}]]
            set i [expr {$i + $len + 2}]
        }
        lappend out $cmd
    }
    return $out
}

proc mmo_aof_data {r} {
    set dir [file join [lindex [$r config get dir] 1] [lindex [$r config get appenddirname] 1]]
    set data {}
    foreach f [lsort [glob -nocomplain [file join $dir *.incr.aof]]] {
        set fh [open $f rb]
        append data [read $fh]
        close $fh
    }
    return $data
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no appendonly yes aof-use-rdb-preamble no appendfsync always}} {
    r select 9
    r debug mm-gc-pause 1
    set peer [mmo_peer 0]

    test {MM ops: an AOF load gives the same values and logs, also after a rewind} {
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:aof [list "$t SET KEY base" "[expr {$t + 200}] OP APPEND a" "[expr {$t + 400}] OP APPEND c" "[expr {$t + 300}] OP APPEND b"]
        mmo_apply $peer o:aofh [list "$t HSET KEY f 1" "[expr {$t + 400}] OP HINCRBY f 100" "[expr {$t + 200}] OP HINCRBY f 10" "[expr {$t + 300}] OP HINCRBY g 5"]
        mmo_apply $peer o:aofs [list "[expr {$t + 400}] OP SETRANGE 2 x" "[expr {$t + 200}] OP SETRANGE 0 abcd"]
        r incr o:aofl
        r append o:aofl 0
        set want [list [r get o:aof] [r hgetall o:aofh] [r get o:aofs] [r get o:aofl] [status r mm_ops_entries]]
        assert_equal {baseabc} [lindex $want 0]
        assert_equal {abxd} [lindex $want 2]
        r debug loadaof
        r select 9
        assert_equal $want [list [r get o:aof] [r hgetall o:aofh] [r get o:aofs] [r get o:aofl] [status r mm_ops_entries]]
        mmo_apply $peer o:aof [list "[expr {$t + 250}] OP APPEND _"]
        assert_equal basea_bc [r get o:aof]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: the key TTL before a TTL write stays after an AOF load and an AOF rewrite for a later partial write} {
        set t [expr {[clock microseconds] + 70000000}]
        set m [expr {$t + 1000000}]
        set at [expr {$m / 1000 + 60000}]
        set x "[expr {$t + 100}] OP INCREX BYINT 1 PXAT [expr {$t / 1000 + 50}]"
        set y "[expr {$t + 100000}] OP INCRBY 5"
        mmo_apply $peer o:aofth [list "$t SET KEY 1" "$m PEXPIREAT KEY $at" $x]
        mmo_apply $peer o:aofth2 [list "$t SET KEY 1" "$m PEXPIREAT KEY $at" $x]
        r debug loadaof
        r select 9
        mmo_apply $peer o:aofth [list $y]
        assert_equal [list 5 $at] [list [r get o:aofth] [r pexpiretime o:aofth]]
        r bgrewriteaof
        waitForBgrewriteaof r
        r debug loadaof
        r select 9
        mmo_apply $peer o:aofth2 [list $y]
        assert_equal [list 5 $at] [list [r get o:aofth2] [r pexpiretime o:aofth2]]
        r debug loadaof
        r select 9
        assert_equal [list 5 $at 5 $at] [list [r get o:aofth] [r pexpiretime o:aofth] [r get o:aofth2] [r pexpiretime o:aofth2]]
    }

    test {MM ops: an AOF load gives the same string and log after range writes out of clock order} {
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:aofr [list "$t SET KEY ab" "[expr {$t + 200}] OP SETRANGE 1 x" "[expr {$t + 300}] OP SETBIT 47 1" "[expr {$t + 250}] OP SETBIT 38 1" "[expr {$t + 260}] OP BITFIELD INCRBY u8 40 1"]
        set want [list [r get o:aofr] [status r mm_ops_entries]]
        r debug loadaof
        r select 9
        assert_equal $want [list [r get o:aofr] [status r mm_ops_entries]]
        mmo_apply $peer o:aofr [list "[expr {$t + 150}] OP APPEND tail"]
        assert_equal "axtakm" [r get o:aofr]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: an AOF load gives the same string and log after APPEND writes out of clock order} {
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:aofa [list "$t SET KEY ab" "[expr {$t + 300}] OP APPEND c" "[expr {$t + 400}] OP APPEND d" "[expr {$t + 200}] OP APPEND b" "[expr {$t + 350}] OP APPEND _"]
        assert_equal abbc_d [r get o:aofa]
        set want [list [r get o:aofa] [status r mm_ops_entries]]
        r debug loadaof
        r select 9
        assert_equal $want [list [r get o:aofa] [status r mm_ops_entries]]
        mmo_apply $peer o:aofa [list "[expr {$t + 250}] OP APPEND =" "[expr {$t + 100}] OP APPEND <"]
        assert_equal ab<b=c_d [r get o:aofa]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: a range write that runs again after a late range write keeps only the undo bytes of the old length of the clock order} {
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:trim [list "$t SET KEY ab" "[expr {$t + 300}] OP SETRANGE 4 zz" "[expr {$t + 250}] OP SETRANGE 1 QQQQ"]
        assert_equal aQQQzz [r get o:trim]
        set entries [status r mm_ops_entries]
        r bgrewriteaof
        waitForBgrewriteaof r
        r debug loadaof
        r select 9
        assert_equal $entries [status r mm_ops_entries]
        mmo_apply $peer o:trim [list "[expr {$t + 100}] OP SETRANGE 0 X"]
        assert_equal XQQQzz [r get o:trim]
        mmo_apply $peer o:trim [list "[expr {$t + 280}] OP APPEND !!!"]
        assert_equal XQQQzz!! [r get o:trim]
    }

    test {MM ops: an AOF load gives the same large string after a rewind of its ranges} {
        set t [expr {[clock microseconds] + 5000000}]
        set big [string repeat x 5000]
        assert_equal OK [r debug mm-ops-rewind-direct 0]
        mmo_apply $peer o:big [list "$t SET KEY $big" "[expr {$t + 400}] OP APPEND tail" "[expr {$t + 500}] OP SETRANGE 4990 0123456789ABCDEF" "[expr {$t + 200}] OP SETRANGE 10 abc" "[expr {$t + 300}] OP APPEND mid" "[expr {$t + 250}] OP SETBIT 40007 1"]
        assert_equal OK [r debug mm-ops-rewind-direct 1]
        set want [r get o:big]
        assert_equal "[string repeat x 10]abc[string repeat x 4977]0123456789ABCDEFil" $want
        set aof [mmo_aof_data r]
        assert_equal -1 [string first "RESTORE\r\n\$5\r\no:big" $aof]
        assert_morethan [string first "SETRANGE\r\n\$5\r\no:big" $aof] -1
        assert_morethan [string first "OPSPUT" $aof] -1
        set entries [status r mm_ops_entries]
        r debug loadaof
        r select 9
        assert_equal $want [r get o:big]
        assert_equal $entries [status r mm_ops_entries]
        mmo_apply $peer o:big [list "[expr {$t + 350}] OP APPEND _"]
        assert_equal [string length $want] [expr {[r strlen o:big] - 1}]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: a rewind of a small string with a long log sends its value and the put entries, not the full log} {
        set t [expr {[clock microseconds] + 5000000}]
        set frames [list "$t SET KEY 0"]
        for {set i 1} {$i <= 2000} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP INCRBYFLOAT 0.5"
        }
        mmo_apply $peer o:flt $frames
        set size [status r aof_current_size]
        set late {}
        for {set j 0} {$j < 50} {incr j} {
            lappend late "[expr {$t + 19995 - 10 * $j}] OP INCRBYFLOAT 1"
        }
        mmo_apply $peer o:flt $late
        assert_equal 1050 [r get o:flt]
        assert_lessthan [expr {[status r aof_current_size] - $size}] 1000000
        assert_morethan [string first "OPSVAL" [mmo_aof_data r]] -1
        set entries [status r mm_ops_entries]
        r debug loadaof
        r select 9
        assert_equal 1050 [r get o:flt]
        assert_equal $entries [status r mm_ops_entries]
        mmo_apply $peer o:flt [list "[expr {$t + 15}] OP INCRBYFLOAT 0.25"]
        assert_equal 1050.25 [r get o:flt]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: a rewind of plain string writes runs on the value without a call of each entry, with the same value, log and AOF} {
        set t [expr {[clock microseconds] + 5000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 60} {incr i} {
            switch [expr {$i % 4}] {
                0 {lappend frames "[expr {$t + 100 * $i}] OP APPEND ab"}
                1 {lappend frames "[expr {$t + 100 * $i}] OP SETRANGE [expr {2 * $i}] Z"}
                2 {lappend frames "[expr {$t + 100 * $i}] OP SETBIT [expr {8 * (200 + $i) + 3}] 1"}
                3 {lappend frames "[expr {$t + 100 * $i}] OP SETBIT [expr {8 * (400 + $i) + 5}] 1"}
            }
        }
        lappend frames "[expr {$t + 3050}] OP SETRANGE 9 {}"
        set late [list "[expr {$t + 150}] OP SETRANGE 300 qq" "[expr {$t + 2050}] OP SETBIT 4000 1" "[expr {$t + 5}] OP APPEND !!" "[expr {$t + 4550}] OP SETRANGE 5000 end"]
        set seq [lsort -command {apply {{a b} {expr {[lindex $a 0] < [lindex $b 0] ? -1 : 1}}}} [concat $frames $late]]
        mmo_apply $peer o:drs $seq
        set out {}
        foreach {key direct} {o:dr1 1 o:dr0 0} {
            mmo_apply $peer $key $frames
            set rw [status r mm_ops_rewinds]
            set dr [status r mm_ops_rewinds_direct]
            set from [string length [mmo_aof_data r]]
            assert_equal OK [r debug mm-ops-rewind-direct $direct]
            mmo_apply $peer $key $late
            assert_equal OK [r debug mm-ops-rewind-direct 1]
            assert_equal [expr {$rw + 4}] [status r mm_ops_rewinds]
            assert_equal [expr {$dr + 4 * $direct}] [status r mm_ops_rewinds_direct]
            set items {}
            foreach c [mmo_aof_cmds [string range [mmo_aof_data r] $from end]] {
                if {[string match -nocase mvccstate [lindex $c 0]]} {lappend items [lindex $c 1]}
            }
            lappend out [list [llength [lsearch -all $items OPSREWIND]] [llength [lsearch -all $items OPSPUT]]]
            assert_equal [r get o:drs] [r get $key]
        }
        assert_equal {4 0} [lindex $out 0]
        assert_equal 0 [lindex $out 1 0]
        assert_morethan [lindex $out 1 1] 0
        set want [r get o:drs]
        set log [r debug mm-ops-digest o:drs]
        assert_equal [list $log $log] [list [r debug mm-ops-digest o:dr1] [r debug mm-ops-digest o:dr0]]
        r debug loadaof
        r select 9
        assert_equal [list $want $want] [list [r get o:dr1] [r get o:dr0]]
        assert_equal [list $log $log] [list [r debug mm-ops-digest o:dr1] [r debug mm-ops-digest o:dr0]]
        foreach key {o:dr1 o:dr0 o:drs} {mmo_apply $peer $key [list "[expr {$t + 2550}] OP SETRANGE 600 x"]}
        assert_equal [r get o:drs] [r get o:dr1]
        assert_equal [r get o:drs] [r get o:dr0]
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
        r del o:dr1 o:dr0 o:drs
    }

    test {MM ops: a direct rewind of a long string log writes an AOF record of a size that does not depend on the length of the log} {
        set t [expr {[clock microseconds] + 5000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 3000} {incr i} {
            switch [expr {$i % 3}] {
                0 {lappend frames "[expr {$t + 100 * $i}] OP APPEND ab"}
                1 {lappend frames "[expr {$t + 100 * $i}] OP SETRANGE [expr {$i % 500}] Z"}
                2 {lappend frames "[expr {$t + 100 * $i}] OP SETBIT [expr {8 * ($i % 700) + 3}] 1"}
            }
        }
        mmo_apply_fast o:rwl $frames
        mmo_apply_fast o:rwc $frames
        set rec [status r mm_ops_rewind_records]
        set from [string length [mmo_aof_data r]]
        mmo_apply $peer o:rwl [list "[expr {$t + 150}] OP SETRANGE 3 qq" "[expr {$t + 50}] OP APPEND !!"]
        set grown [expr {[string length [mmo_aof_data r]] - $from}]
        assert_equal [expr {$rec + 2}] [status r mm_ops_rewind_records]
        assert_range $grown 1 2000
        assert_equal OK [r debug mm-ops-rewind-direct 0]
        mmo_apply $peer o:rwc [list "[expr {$t + 150}] OP SETRANGE 3 qq" "[expr {$t + 50}] OP APPEND !!"]
        assert_equal OK [r debug mm-ops-rewind-direct 1]
        set want [list [r get o:rwl] [r debug mm-ops-digest o:rwl]]
        assert_equal $want [list [r get o:rwc] [r debug mm-ops-digest o:rwc]]
        set digest [status r mm_digest]
        set rep [status r mm_ops_rewind_replays]
        set nrec [regexp -all {OPSREWIND} [mmo_aof_data r]]
        r debug loadaof
        r select 9
        assert_equal $want [list [r get o:rwl] [r debug mm-ops-digest o:rwl]]
        assert_equal $want [list [r get o:rwc] [r debug mm-ops-digest o:rwc]]
        assert_equal $digest [status r mm_digest]
        assert_equal [expr {$rep + $nrec}] [status r mm_ops_rewind_replays]
        assert_equal 0 [status r mm_ops_rewind_replay_errors]

        # A rewind while an AOF rewrite runs goes to the new INCR file, after the base of the rewrite (here an RDB).
        r config set aof-use-rdb-preamble yes
        r config set rdb-key-save-delay 200000
        r bgrewriteaof
        wait_for_condition 50 20 {[status r aof_rewrite_in_progress] == 1} else {fail "no AOF rewrite"}
        foreach key {o:rwl o:rwc} {
            assert_equal OK [r debug mm-ops-rewind-direct [expr {$key eq {o:rwl}}]]
            mmo_apply $peer $key [list "[expr {$t + 250150}] OP SETBIT 33 1" "[expr {$t + 250}] OP APPEND tail"]
        }
        assert_equal OK [r debug mm-ops-rewind-direct 1]
        assert_equal 1 [status r aof_rewrite_in_progress]
        r config set rdb-key-save-delay 0
        waitForBgrewriteaof r
        r config set aof-use-rdb-preamble no
        set want [list [r get o:rwl] [r debug mm-ops-digest o:rwl]]
        assert_equal $want [list [r get o:rwc] [r debug mm-ops-digest o:rwc]]
        set digest [status r mm_digest]
        set nrec [regexp -all {OPSREWIND} [mmo_aof_data r]]
        assert_morethan $nrec 0
        r debug loadaof
        r select 9
        assert_equal $want [list [r get o:rwl] [r debug mm-ops-digest o:rwl]]
        assert_equal $want [list [r get o:rwc] [r debug mm-ops-digest o:rwc]]
        assert_equal $digest [status r mm_digest]
        assert_equal 0 [status r mm_ops_rewind_replay_errors]

        restart_server 0 true false
        r select 9
        r debug mm-gc-pause 1
        set peer [mmo_peer 0]
        assert_equal $want [list [r get o:rwl] [r debug mm-ops-digest o:rwl]]
        assert_equal $want [list [r get o:rwc] [r debug mm-ops-digest o:rwc]]
        assert_equal $nrec [status r mm_ops_rewind_replays]
        assert_equal 0 [status r mm_ops_rewind_replay_errors]
        foreach key {o:rwl o:rwc} {mmo_apply $peer $key [list "[expr {$t + 77}] OP SETRANGE 1 late"]}
        assert_equal [r get o:rwc] [r get o:rwl]
        assert_equal [r debug mm-ops-digest o:rwc] [r debug mm-ops-digest o:rwl]
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
        r del o:rwl o:rwc
    }

    test {MM ops: an AOF load drops the log of a key whose direct rewind record does not match its log} {
        set t [expr {[clock microseconds] + 5000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 50} {incr i} {lappend frames "[expr {$t + 100 * $i}] OP APPEND ab"}
        mmo_apply $peer o:rwm $frames
        set from [string length [mmo_aof_data r]]
        set recs [status r mm_ops_rewind_records]
        mmo_apply $peer o:rwm [list "[expr {$t + 150}] OP SETRANGE 5 qq"]
        assert_equal [expr {$recs + 1}] [status r mm_ops_rewind_records]
        set rec {}
        foreach c [mmo_aof_cmds [string range [mmo_aof_data r] $from end]] {
            if {[lrange $c 0 1] eq {MVCCSTATE OPSREWIND}} {set rec $c}
        }
        assert_equal 6 [llength $rec]
        set want [r get o:rwm]
        set dir [file join [lindex [r config get dir] 1] [lindex [r config get appenddirname] 1]]
        set f [lindex [lsort [glob [file join $dir *.incr.aof]]] end]
        set fh [open $f rb]
        set data [read $fh]
        close $fh
        set check [lindex $rec 5]
        set bad [expr {$check eq {1} ? 2 : 1}]
        set data [string map [list "\$[string length $check]\r\n$check\r\n" "\$[string length $bad]\r\n$bad\r\n"] $data]
        set fh [open $f wb]
        puts -nonewline $fh $data
        close $fh
        set errs [status r mm_ops_rewind_replay_errors]
        r debug loadaof
        r select 9
        assert_equal [expr {$errs + 1}] [status r mm_ops_rewind_replay_errors]
        assert_equal $want [r get o:rwm]
        assert_equal 0 [r debug mm-ops-digest o:rwm]
        verify_log_message 0 "*OPSREWIND: the log of the key is not the log of the source*" 0
        r del o:rwm
        r bgrewriteaof
        waitForBgrewriteaof r
    }

    test {MM ops: the late writes of one key in one input batch take one direct rewind and one AOF record, with the same value, log, events and digest as the call path} {
        set t [expr {[clock microseconds] + 5000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 3000} {incr i} {
            switch [expr {$i % 3}] {
                0 {lappend frames "[expr {$t + 100 * $i}] OP APPEND ab"}
                1 {lappend frames "[expr {$t + 100 * $i}] OP SETRANGE [expr {$i % 500}] Z"}
                2 {lappend frames "[expr {$t + 100 * $i}] OP SETBIT [expr {8 * ($i % 700) + 3}] 1"}
            }
        }
        set late {}
        foreach {d f} {50 {SETRANGE 3 qq} 150 {APPEND !!} 151 {SETBIT 77 1} 20050 {SETRANGE 600 yy} 20051 {APPEND x}
                       150050 {SETBIT 9000 1} 150070 {SETRANGE 9 {}} 250050 {SETRANGE 0 Q} 299950 {APPEND end} 299990 {SETBIT 3 0}} {
            lappend late "[expr {$t + $d}] OP $f"
        }
        set late2 [list "[expr {$t + 250150}] OP SETRANGE 12000 xyz" "[expr {$t + 250155}] OP APPEND tail" "[expr {$t + 260000}] OP SETBIT 33 1"]
        set late3 [list "[expr {$t + 77}] OP SETRANGE 7 late" "[expr {$t + 78}] OP APPEND z"]
        mmo_apply_fast o:bbs [lsort -integer -index 0 [concat $frames $late]]
        mmo_apply_fast o:bbs2 [lsort -integer -index 0 [concat $frames $late $late2]]
        mmo_apply_fast o:bbs3 [lsort -integer -index 0 [concat $frames $late $late2 $late3]]
        mmo_apply_fast o:bb1 $frames
        mmo_apply_fast o:bb0 $frames
        r config set notify-keyspace-events KA
        set sub [valkey_deferring_client]
        $sub psubscribe "__keyspace@9__:o:bb*"
        $sub read
        set out {}
        foreach {key direct} {o:bb1 1 o:bb0 0} {
            set c [lmap n {mm_ops_batches mm_ops_batch_rewinds_direct mm_ops_rewinds_direct mm_ops_rewind_records} {status r $n}]
            set from [string length [mmo_aof_data r]]
            assert_equal OK [r debug mm-ops-rewind-direct $direct]
            mmo_apply_one_batch [lmap f $late {list $key $f}]
            assert_equal OK [r debug mm-ops-rewind-direct 1]
            set d [lmap n {mm_ops_batches mm_ops_batch_rewinds_direct mm_ops_rewinds_direct mm_ops_rewind_records} v $c {expr {[status r $n] - $v}}]
            set recs {}
            foreach cmd [mmo_aof_cmds [string range [mmo_aof_data r] $from end]] {
                if {[string match -nocase mvccstate [lindex $cmd 0]]} {lappend recs $cmd}
            }
            lappend out [list $d [lmap rec $recs {lindex $rec 1}] [string length [mmo_aof_data r]] $from $recs]
        }
        r set o:bbmark 1
        set ev [dict create o:bb0 {} o:bb1 {}]
        while 1 {
            set m [$sub read]
            set key [string range [lindex $m 2] [string length "__keyspace@9__:"] end]
            if {$key eq {o:bbmark}} break
            dict lappend ev $key [lindex $m 3]
        }
        $sub close
        r config set notify-keyspace-events {}
        assert_equal [dict get $ev o:bb0] [dict get $ev o:bb1]
        assert_morethan [llength [dict get $ev o:bb1]] 2000
        lassign [lindex $out 0] d1 items1 end1 from1 recs1
        lassign [lindex $out 1] d0 items0
        assert_equal {1 1 1 1} $d1
        assert_equal {1 0 0 0} $d0
        assert_equal {1 0} [list [llength [lsearch -all $items1 OPSREWIND]] [llength [lsearch -all $items1 OPSPUT]]]
        assert_range [expr {$end1 - $from1}] 1 3000
        assert_equal 3000 [lindex [lsearch -inline -index 1 $recs1 OPSREWIND] 4]
        assert_equal 0 [llength [lsearch -all $items0 OPSREWIND]]
        assert_morethan [llength [lsearch -all -regexp $items0 {^OPS(PUT)?$}]] 0
        set want [list [r get o:bbs] [r debug mm-ops-digest o:bbs]]
        assert_equal $want [list [r get o:bb1] [r debug mm-ops-digest o:bb1]]
        assert_equal $want [list [r get o:bb0] [r debug mm-ops-digest o:bb0]]
        set digest [status r mm_digest]
        set rep [status r mm_ops_rewind_replays]
        set errs [status r mm_ops_rewind_replay_errors]
        r debug loadaof
        r select 9
        foreach key {o:bb1 o:bb0 o:bbs} {assert_equal $want [list [r get $key] [r debug mm-ops-digest $key]]}
        assert_equal $digest [status r mm_digest]
        assert_morethan [status r mm_ops_rewind_replays] $rep
        assert_equal $errs [status r mm_ops_rewind_replay_errors]

        # A batch while an AOF rewrite runs goes to the new INCR file, after the base of the rewrite (here an RDB).
        r config set aof-use-rdb-preamble yes
        r config set rdb-key-save-delay 200000
        r bgrewriteaof
        wait_for_condition 50 20 {[status r aof_rewrite_in_progress] == 1} else {fail "no AOF rewrite"}
        set bd [status r mm_ops_batch_rewinds_direct]
        foreach key {o:bb1 o:bb0} {
            assert_equal OK [r debug mm-ops-rewind-direct [expr {$key eq {o:bb1}}]]
            mmo_apply_one_batch [lmap f $late2 {list $key $f}]
        }
        assert_equal OK [r debug mm-ops-rewind-direct 1]
        assert_equal [expr {$bd + 1}] [status r mm_ops_batch_rewinds_direct]
        assert_equal 1 [status r aof_rewrite_in_progress]
        r config set rdb-key-save-delay 0
        waitForBgrewriteaof r
        r config set aof-use-rdb-preamble no
        set want [list [r get o:bbs2] [r debug mm-ops-digest o:bbs2]]
        foreach key {o:bb1 o:bb0} {assert_equal $want [list [r get $key] [r debug mm-ops-digest $key]]}
        set digest [status r mm_digest]
        set nrec [regexp -all {OPSREWIND} [mmo_aof_data r]]
        assert_morethan $nrec 0
        r debug loadaof
        r select 9
        foreach key {o:bb1 o:bb0 o:bbs2} {assert_equal $want [list [r get $key] [r debug mm-ops-digest $key]]}
        assert_equal $digest [status r mm_digest]
        assert_equal $errs [status r mm_ops_rewind_replay_errors]

        restart_server 0 true false
        r select 9
        r debug mm-gc-pause 1
        set peer [mmo_peer 0]
        foreach key {o:bb1 o:bb0 o:bbs2} {assert_equal $want [list [r get $key] [r debug mm-ops-digest $key]]}
        assert_equal $digest [status r mm_digest]
        assert_equal $nrec [status r mm_ops_rewind_replays]
        assert_equal 0 [status r mm_ops_rewind_replay_errors]
        foreach key {o:bb1 o:bb0} {mmo_apply_one_batch [lmap f $late3 {list $key $f}]}
        assert_equal 2 [status r mm_ops_batch_rewinds_direct]
        set want [list [r get o:bbs3] [r debug mm-ops-digest o:bbs3]]
        foreach key {o:bb1 o:bb0} {assert_equal $want [list [r get $key] [r debug mm-ops-digest $key]]}
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
        r del o:bb1 o:bb0 o:bbs o:bbs2 o:bbs3
    }

    test {MM ops: a rewind that applies INCREX again sends the TTL of the key to the AOF} {
        set f1 [expr {[clock milliseconds] + 100000000}]
        set f2 [expr {$f1 + 1000}]
        mmo_apply $peer o:xr [list "100 SET KEY 1" "300 OP INCREX PXAT $f2 ENX" "200 OP INCREX PXAT $f1"]
        mmo_apply $peer o:xr2 [list "100 SET KEY 1 PXAT $f1" "300 OP INCREX XX" "200 OP INCREX PERSIST"]
        set want [list 3 $f1 3 -1]
        assert_equal $want [list [r get o:xr] [r pexpiretime o:xr] [r get o:xr2] [r pttl o:xr2]]
        assert_morethan [string first "OPSTTL" [mmo_aof_data r]] -1
        r debug loadaof
        r select 9
        assert_equal $want [list [r get o:xr] [r pexpiretime o:xr] [r get o:xr2] [r pttl o:xr2]]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: an AOF rewrite keeps the logs of partial writes} {
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:rw [list "$t SET KEY base" "[expr {$t + 200}] OP APPEND a" "[expr {$t + 400}] OP APPEND c"]
        r bgrewriteaof
        waitForBgrewriteaof r
        set entries [status r mm_ops_entries]
        r debug loadaof
        r select 9
        assert_equal $entries [status r mm_ops_entries]
        mmo_apply $peer o:rw [list "[expr {$t + 300}] OP APPEND b"]
        assert_equal baseabc [r get o:rw]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: an AOF load and an AOF rewrite keep the field TTL registers} {
        set t [expr {[clock microseconds] - 5000000}]
        set far [expr {[clock milliseconds] + 1000000}]
        mmo_apply $peer o:fa [list "$t HSET KEY f 1 g 1" "[expr {$t + 100}] OP HINCRBY f 2" "[expr {$t + 200}] HPEXPIREAT KEY $far FIELDS 1 f"]
        set want [list [list f 3 $far g 1 -1] -1]
        assert_equal $want [mmo_fields r o:fa]
        r debug loadaof
        r select 9
        assert_equal $want [mmo_fields r o:fa]
        r bgrewriteaof
        waitForBgrewriteaof r
        r debug loadaof
        r select 9
        assert_equal $want [mmo_fields r o:fa]
        mmo_apply $peer o:fa [list "[expr {$t + 50}] OP HINCRBY f 5" "[expr {$t + 150}] HSET KEY g 4" "[expr {$t + 160}] HPEXPIREAT KEY [expr {$far + 1}] FIELDS 1 f"]
        assert_equal [list [list f 8 $far g 4 -1] -1] [mmo_fields r o:fa]
        assert_equal OK [r debug mm-digest-check]
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9
    r debug mm-gc-pause 1
    set peer [mmo_peer 0]

    test {MM ops: a partial write after the TTL of its key writes a new key in all orders} {
        set t [clock microseconds]
        set at [expr {$t / 1000 + 60000}]
        mmo_converge $peer o:exp [list "$t SET KEY a PXAT $at"] [list "[expr {$t + 1000}] OP APPEND b" "[expr {$t + 61000000}] OP APPEND c" "[expr {$t + 62000000}] OP APPEND d"]
        assert_equal cd [r get o:exp:0]
        assert_equal -1 [r pttl o:exp:0]
        mmo_converge $peer o:exph [list "$t HSET KEY f 1" "$t PEXPIREAT KEY $at"] [list "[expr {$t + 1000}] OP HINCRBY f 1" "[expr {$t + 61000000}] OP HINCRBY f 5"]
        assert_equal {f 5} [r hgetall o:exph:0]
        mmo_converge $peer o:expr [list "$t SET KEY abc PXAT $at"] [list "[expr {$t + 1000}] OP SETRANGE 0 x" "[expr {$t + 61000000}] OP SETBIT 3 1" "[expr {$t + 62000000}] OP SETRANGE 3 z"]
        assert_equal "\x10\x00\x00z" [r get o:expr:0]
    }

    test {MM ops: element writes and partial writes of other elements of a hash or a sorted set converge to the clock order} {
        mmo_converge $peer o:eh {{100 HSET KEY f 1 g 2 h 3}} {{200 OP HINCRBY f 10} {300 HDEL KEY f g} {250 OP HINCRBYFLOAT g 0.5} {350 OP HINCRBY f 1} {320 HSETEX KEY FIELDS 1 h 7}}
        assert_equal {f 1 h 7} [lsort -stride 2 [r hgetall o:eh:0]]
        mmo_converge $peer o:ehd {{100 HSET KEY f 1}} {{200 OP HINCRBY f 2} {300 HGETDEL KEY FIELDS 1 f} {250 OP HINCRBY g 1} {400 OP HINCRBYFLOAT f 3}}
        assert_equal {f 3 g 1} [lsort -stride 2 [r hgetall o:ehd:0]]
        mmo_converge $peer o:ez {{100 ZADD KEY 1 a 2 b 3 c}} {{200 OP ZINCRBY 5 a} {300 ZREM KEY a b} {250 OP ZADD INCR 1 b} {350 OP ZINCRBY 2 a} {320 ZADD KEY 9 c}}
        assert_equal {a 2 c 9} [r zrange o:ez:0 0 -1 withscores]
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a late element write before a partial write that expired the key undoes the entries of all elements} {
        set t [clock microseconds]
        set at [expr {$t / 1000 + 60000}]
        set kr [status r mm_ops_key_rewinds]
        mmo_converge $peer o:exe [list "$t HSET KEY f 1" "$t PEXPIREAT KEY $at"] [list "[expr {$t + 1000}] HSET KEY g 1" "[expr {$t + 61000000}] OP HINCRBY f 5"]
        assert_equal {f 5} [r hgetall o:exe:0]
        mmo_converge $peer o:exz [list "$t ZADD KEY 1 a" "$t PEXPIREAT KEY $at"] [list "[expr {$t + 1000}] ZADD KEY 1 b" "[expr {$t + 61000000}] OP ZINCRBY 5 a"]
        assert_equal {a 5} [r zrange o:exz:0 0 -1 withscores]
        assert_morethan [status r mm_ops_key_rewinds] $kr
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a late write undoes only the entries of its element, also after an old failed entry of another element} {
        set t0 [expr {[clock microseconds] - 3600000000}]
        set kr [status r mm_ops_key_rewinds]
        mmo_apply $peer o:kb [list "$t0 HSET KEY f 1 g x" "[expr {$t0 + 200}] OP HINCRBY g 1"]
        r hset o:kb g 5
        mmo_apply $peer o:kb [list "[expr {$t0 + 100}] OP HINCRBYFLOAT f 2"]
        assert_equal {f 3 g 5} [lsort -stride 2 [r hgetall o:kb]]
        assert_equal $kr [status r mm_ops_key_rewinds]
        mmo_apply $peer o:kb2 [list "$t0 HSET KEY f 1 g x" "[expr {$t0 + 200}] OP HINCRBY g 1" "[expr {$t0 + 100}] OP HINCRBYFLOAT f 2"]
        assert_equal {f 3 g x} [lsort -stride 2 [r hgetall o:kb2]]
        assert_equal [expr {$kr + 1}] [status r mm_ops_key_rewinds]
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: replayed element writes newer than a long log of other elements do not scan the log, and remove the older entries of their elements} {
        set t0 [expr {[clock microseconds] - 3600000000}]
        set n 30000
        set hf [list "$t0 HSET KEY seed 1"]
        set zf [list "$t0 ZADD KEY 1 seed"]
        for {set i 0} {$i < $n} {incr i} {
            lappend hf "[expr {$t0 + 1 + $i}] OP HINCRBYFLOAT f$i 1.5"
            lappend zf "[expr {$t0 + 1 + $i}] OP ZINCRBY 2 m$i"
        }
        mmo_apply_fast o:lh $hf
        mmo_apply_fast o:lz $zf
        set entries [status r mm_ops_entries]
        set t1 [expr {$t0 + 1000000}]
        set hw {}
        set zw {}
        for {set i 0} {$i < 1000} {incr i} {
            lappend hw "[expr {$t1 + 2 * $i}] HSET KEY g$i x" "[expr {$t1 + 2 * $i + 1}] HDEL KEY g$i"
            lappend zw "[expr {$t1 + 2 * $i}] ZADD KEY 1 z$i" "[expr {$t1 + 2 * $i + 1}] ZREM KEY z$i"
        }
        set start [clock milliseconds]
        mmo_apply_fast o:lh $hw
        mmo_apply_fast o:lz $zw
        set ms [expr {[clock milliseconds] - $start}]
        assert_equal $entries [status r mm_ops_entries]
        if {!$::valgrind} { assert_lessthan $ms 3000 }
        set hs {}
        for {set i 1000} {$i < 1100} {incr i} { lappend hs "[expr {$t1 + 5000 + $i}] HSET KEY f$i 7" }
        mmo_apply_fast o:lh $hs
        assert_equal [expr {$entries - 100}] [status r mm_ops_entries]
        assert_equal 7 [r hget o:lh f1000]
        assert_equal 1.5 [r hget o:lh f0]
        assert_equal 1.5 [r hget o:lh f1100]
        mmo_apply $peer o:lz [list "[expr {$t1 + 6000}] DEL KEY"]
        assert_equal [expr {$entries - 100 - $n}] [status r mm_ops_entries]
        assert_equal 0 [r exists o:lz]
        assert_equal OK [r debug mm-ops-check]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: late range writes before a long log of range writes run again only the entries of their bytes, to the work of one rewind in a batch} {
        set n 20000
        set t0 [expr {[clock microseconds] - 3600000000}]
        set script {for i = 1, tonumber(ARGV[1]) do redis.call('SETBIT', KEYS[1], i * 3, 1) end}
        set late {}
        for {set j 1} {$j <= 500} {incr j} {
            lappend late "[expr {$t0 + 10 * $j}] OP SETBIT [expr {$j * 3 + 1}] 1" "[expr {$t0 + 10 * $j + 1}] OP BITFIELD INCRBY u8 [expr {($n + $j) * 8}] 3"
        }
        mmo_apply $peer o:tb [list "$t0 SET KEY x"]
        mmo_apply $peer o:tbr [list "$t0 SET KEY x"]
        r eval $script 1 o:tb $n
        mmo_apply_fast o:tbr $late
        r eval $script 1 o:tbr $n
        set rw [status r mm_ops_rewinds]
        set cm [status r mm_ops_commuted]
        set start [clock milliseconds]
        mmo_apply_fast o:tb $late
        set ms [expr {[clock milliseconds] - $start}]
        assert_lessthan [expr {[status r mm_ops_rewinds] - $rw}] 40
        assert_morethan [expr {[status r mm_ops_commuted] - $cm}] 500
        if {!$::valgrind} { assert_lessthan $ms 1000 }
        assert_equal [r get o:tbr] [r get o:tb]
        r del o:tb o:tbr
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: late APPEND writes before a long log of APPEND writes go in without a rewind, to the work of one rewind in a batch} {
        set n 20000
        set t0 [expr {[clock microseconds] - 3600000000}]
        set script {for i = 1, tonumber(ARGV[1]) do redis.call('APPEND', KEYS[1], 'L') end}
        set late {}
        for {set j 1} {$j <= 500} {incr j} {
            lappend late "[expr {$t0 + 10 * $j}] OP APPEND p$j,"
        }
        mmo_apply $peer o:ta [list "$t0 SET KEY x"]
        mmo_apply $peer o:tar [list "$t0 SET KEY x"]
        r eval $script 1 o:ta $n
        mmo_apply_fast o:tar $late
        r eval $script 1 o:tar $n
        set rw [status r mm_ops_rewinds]
        set cm [status r mm_ops_commuted]
        set start [clock milliseconds]
        mmo_apply_fast o:ta $late
        set ms [expr {[clock milliseconds] - $start}]
        assert_lessthan [expr {[status r mm_ops_rewinds] - $rw}] 20
        assert_morethan [expr {[status r mm_ops_commuted] - $cm}] 250
        if {!$::valgrind} { assert_lessthan $ms 2000 }
        assert_equal [r get o:tar] [r get o:ta]
        mmo_apply $peer o:ta [list "[expr {$t0 + 5}] OP APPEND ="]
        mmo_apply $peer o:tar [list "[expr {$t0 + 5}] OP APPEND ="]
        assert_equal x=p1, [r getrange o:ta 0 4]
        assert_equal [r get o:tar] [r get o:ta]
        r del o:ta o:tar
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: a rewind of range writes and APPEND writes on a long string reads only the changed bytes for the content digest} {
        set t0 [expr {[clock microseconds] - 3600000000}]
        set big [string repeat a 4000000]
        set script {for i = 1, tonumber(ARGV[1]) do redis.call('SETRANGE', KEYS[1], 5, 'x'); redis.call('APPEND', KEYS[1], 'y') end}
        set late {}
        for {set j 1} {$j <= 40} {incr j} { lappend late "[expr {$t0 + 10 * $j}] OP SETRANGE [expr {4000000 + $j}] z" }
        mmo_apply $peer o:tl [list "$t0 SET KEY $big"]
        mmo_apply $peer o:tlr [list "$t0 SET KEY $big"]
        mmo_apply_fast o:tlr $late
        r eval $script 1 o:tlr 150
        r eval $script 1 o:tl 150
        set rw [status r mm_ops_rewinds]
        set start [clock milliseconds]
        mmo_apply_fast o:tl $late
        set ms [expr {[clock milliseconds] - $start}]
        assert_morethan [status r mm_ops_rewinds] $rw
        assert_lessthan [status r mm_ops_rewinds] [expr {$rw + 41}]
        if {!$::valgrind} { assert_lessthan $ms 600 }
        assert_equal [r get o:tlr] [r get o:tl]
        assert_equal OK [r debug mm-digest-check]
        r del o:tl o:tlr
    }

    test {MM ops: late element writes and late partial writes of an element undo only the entries of that element} {
        set n 200000
        set t0 [expr {[clock microseconds] - 3600000000}]
        set script {for i = 1, tonumber(ARGV[1]) do redis.call('HINCRBYFLOAT', KEYS[1], 'f' .. i, 1.5) end}
        set late {}
        for {set j 1} {$j <= 400} {incr j} {
            set ts [expr {$t0 + 10 * $j}]
            lappend late "$ts OP HINCRBYFLOAT x$j 1" "[expr {$ts + 1}] HSET KEY y$j 1" "[expr {$ts + 2}] HDEL KEY f$j" \
                "[expr {$ts + 3}] HSETEX KEY FIELDS 1 z$j 1" "[expr {$ts + 4}] OP HINCRBYFLOAT f[expr {$j + 500}] 1"
        }
        mmo_apply $peer o:th [list "$t0 HSET KEY seed 1"]
        mmo_apply $peer o:tr [list "$t0 HSET KEY seed 1"]
        r eval $script 1 o:th $n
        mmo_apply_fast o:tr $late
        r eval $script 1 o:tr $n
        set kr [status r mm_ops_key_rewinds]
        set start [clock milliseconds]
        mmo_apply_fast o:th $late
        set ms [expr {[clock milliseconds] - $start}]
        assert_equal $kr [status r mm_ops_key_rewinds]
        if {!$::valgrind} { assert_lessthan $ms 1000 }
        assert_equal [r debug digest-value o:tr] [r debug digest-value o:th]
        assert_equal 1.5 [r hget o:th f1]
        assert_equal 2.5 [r hget o:th f501]
        assert_equal 2.5 [r hget o:th f900]
        assert_equal OK [r debug mm-ops-check]
        assert_equal OK [r debug mm-digest-check]
        r del o:th o:tr
    }
}

# Two nodes, each the upstream of the other, as in a mesh: a node with an upstream keeps a key with a TTL that is before
# the clock of the TTL write of a peer (a node without an upstream deletes it). The frames go to node r, which relays them to B.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 appendonly yes aof-use-rdb-preamble no appendfsync always}} {
    set B [srv -1 client]
    r select 9
    $B select 9
    r replicaof add [srv -1 host] [srv -1 port]
    $B replicaof add [srv 0 host] [srv 0 port]
    wait_for_condition 100 100 {
        [status r master_link_status] eq {up} && [status $B master_link_status] eq {up}
    } else {
        fail "the nodes did not connect"
    }
    r debug mm-gc-pause 1
    $B debug mm-gc-pause 1
    set peer [mmo_peer 0]

    # The clocks of the partial writes are after the wall time, the TTL write is newer than all of them, and its TTL is before them. The
    # TTL is far enough in the future (10 minutes): a test with 720 orders can take more than one minute on a slow host.
    proc mmo_ttl_clocks {} {
        set t [expr {[clock microseconds] + 670000000}]
        list $t [expr {[clock milliseconds] + 600000}] [expr {$t + 1000000}]
    }

    test {MM ops: a TTL write that is newer than the partial writes of counters, HyperLogLog writes and elements does not expire the key in any order} {
        lassign [mmo_ttl_clocks] t at m
        set ttl "$m PEXPIREAT KEY $at"
        mmo_converge $peer o:tw:c [list "$t SET KEY 10"] [list "[expr {$t + 100}] OP INCRBY 5" "[expr {$t + 200}] OP DECRBY 2" "[expr {$t + 300}] OP INCR" $ttl]
        assert_equal [list 14 $at] [list [r get o:tw:c:0] [r pexpiretime o:tw:c:0]]
        mmo_converge $peer o:tw:f [list "$t SET KEY 1.5"] [list "[expr {$t + 100}] OP INCRBYFLOAT 1" "[expr {$t + 200}] OP INCRBYFLOAT 2" $ttl]
        assert_equal [list 4.5 $at] [list [r get o:tw:f:0] [r pexpiretime o:tw:f:0]]
        mmo_converge $peer o:tw:p [list "$t OP PFADD a"] [list "[expr {$t + 100}] OP PFADD b c" "[expr {$t + 200}] OP PFADD d" $ttl]
        assert_equal $at [r pexpiretime o:tw:p:0]
        mmo_converge $peer o:tw:h [list "$t HSET KEY f 1"] [list "[expr {$t + 100}] OP HINCRBY f 2" "[expr {$t + 200}] OP HINCRBYFLOAT g 1.5" "[expr {$t + 300}] OP HINCRBY f 4" $ttl]
        assert_equal [list {f 7 g 1.5} $at] [list [lsort -stride 2 [r hgetall o:tw:h:0]] [r pexpiretime o:tw:h:0]]
        mmo_converge $peer o:tw:z [list "$t ZADD KEY 1 a"] [list "[expr {$t + 100}] OP ZINCRBY 2 a" "[expr {$t + 200}] OP ZADD INCR 3 b" "[expr {$t + 300}] OP ZINCRBY 1 a" $ttl]
        assert_equal [list {b 3 a 4} $at] [list [r zrange o:tw:z:0 0 -1 withscores] [r pexpiretime o:tw:z:0]]
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a TTL write that is newer than the partial writes of a string tail does not expire the key in any order} {
        lassign [mmo_ttl_clocks] t at m
        set ttl "$m PEXPIREAT KEY $at"
        mmo_converge $peer o:tw:m [list "$t SET KEY abcdefgh"] [list "[expr {$t + 100}] OP SETRANGE 8 Z" "[expr {$t + 200}] OP APPEND QQ" "[expr {$t + 300}] OP SETBIT 3 1" $ttl]
        assert_equal [list qbcdefghZQQ $at] [list [r get o:tw:m:0] [r pexpiretime o:tw:m:0]]
        mmo_converge $peer o:tw:k [list "$t SET KEY 5"] [list "[expr {$t + 100}] OP APPEND x" "[expr {$t + 200}] OP INCR" "[expr {$t + 300}] OP APPEND y" $ttl]
        assert_equal [list 5xy $at] [list [r get o:tw:k:0] [r pexpiretime o:tw:k:0]]
        mmo_converge $peer o:tw:r [list "$t SET KEY abcdefgh"] [list "[expr {$t + 100}] OP SETRANGE 0 X" "[expr {$t + 200}] OP SETRANGE 4 Y" "[expr {$t + 300}] OP BITFIELD SET u8 #6 65" $ttl]
        assert_equal [list XbcdYfAh $at] [list [r get o:tw:r:0] [r pexpiretime o:tw:r:0]]
        mmo_converge $peer o:tw:a [list "$t SET KEY abc"] [list "[expr {$t + 100}] OP APPEND X" "[expr {$t + 200}] OP APPEND Y" "[expr {$t + 300}] OP APPEND Z" $ttl]
        assert_equal [list abcXYZ $at] [list [r get o:tw:a:0] [r pexpiretime o:tw:a:0]]
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a TTL write that is newer than an INCREX with a TTL gives the key its TTL in any order, also for a newer partial write} {
        lassign [mmo_ttl_clocks] t at m
        set at2 [expr {$at + 200000}]
        mmo_converge $peer o:tw:x [list "$t SET KEY 1"] [list "[expr {$t + 100}] OP INCREX BYINT 1 PXAT $at2" "[expr {$t + 200}] OP INCRBY 3" "$m PEXPIREAT KEY $at"]
        assert_equal [list 5 $at] [list [r get o:tw:x:0] [r pexpiretime o:tw:x:0]]
        mmo_converge $peer o:tw:xp [list "$t SET KEY 1"] [list "[expr {$t + 100}] OP INCREX BYINT 1 PXAT $at2" "[expr {$t + 200}] OP APPEND 0" "$m PERSIST KEY"]
        assert_equal [list 20 -1] [list [r get o:tw:xp:0] [r pexpiretime o:tw:xp:0]]
        set x "[expr {$t + 100}] OP INCREX BYINT 1 PXAT [expr {$t / 1000 + 50}]"
        set y "[expr {$t + 100000}] OP INCRBY 5"
        set w "$m PEXPIREAT KEY $at"
        mmo_converge_orders o:tw:xc [list "$t SET KEY 1"] [list [list $x $y $w] [list $y $w $x] [list $w $y $x] [list $y $x $w] [list $x $w $y] [list $w $x $y]]
        assert_equal [list 5 $at] [list [r get o:tw:xc:0] [r pexpiretime o:tw:xc:0]]
        set x "[expr {$t + 100}] OP INCREX BYINT 1 PXAT [expr {$at + 200000}]"
        set z "[expr {$m + 100}] OP INCRBY 7"
        mmo_converge_orders o:tw:xz [list "$t SET KEY 1"] [list [list $x $w $z] [list $w $z $x] [list $z $w $x] [list $w $x $z] [list $z $x $w] [list $x $z $w]]
        assert_equal [list 7 -1] [list [r get o:tw:xz:0] [r pexpiretime o:tw:xz:0]]
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a late partial write after the end of a TTL that a newer TTL write replaced expires the key in any order} {
        lassign [mmo_ttl_clocks] t at m
        set at [expr {$m / 1000 + 60000}]
        set old [expr {$t / 1000 + 50}]
        set x "[expr {$t + 100}] OP INCREX BYINT 1 PXAT $old"
        set y "[expr {$t + 100000}] OP INCRBY 5"
        set w "$m PEXPIREAT KEY $at"
        mmo_converge $peer o:th:x [list "$t SET KEY 1"] [list $x $y $w]
        assert_equal [list 5 $at] [list [r get o:th:x:0] [r pexpiretime o:th:x:0]]
        set w1 "[expr {$t + 10}] PEXPIREAT KEY $old"
        mmo_converge $peer o:th:w [list "$t SET KEY 1"] [list $w1 $y $w]
        assert_equal [list 5 $at] [list [r get o:th:w:0] [r pexpiretime o:th:w:0]]
        set z "[expr {$t + 200000}] OP INCRBY 7"
        mmo_converge $peer o:th:z [list "$t SET KEY 1"] [list $x $y $z $w]
        assert_equal [list 12 $at] [list [r get o:th:z:0] [r pexpiretime o:th:z:0]]
        foreach {name n} {o:th:x 6 o:th:w 6 o:th:z 24} {
            for {set i 0} {$i < $n} {incr i} {
                wait_for_condition 100 50 {
                    [$B get $name:$i] eq [r get $name:$i] && [$B pexpiretime $name:$i] eq [r pexpiretime $name:$i]
                } else {
                    fail "B differs on $name:$i: [$B get $name:$i] [$B pexpiretime $name:$i]"
                }
            }
        }
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a late full or element write after the end of a TTL that a newer TTL write replaced finds the key expired in any order} {
        lassign [mmo_ttl_clocks] t at m
        set at [expr {$m / 1000 + 60000}]
        set old [expr {$t / 1000 + 50}]
        set w0 "[expr {$t + 10}] PEXPIREAT KEY $old"
        set w "$m PEXPIREAT KEY $at"
        set y [expr {$t + 100000}]
        foreach {name a b want} [list \
            o:tr:h "$t HSET KEY f 1" "$y HSET KEY g 1" [list hash {g 1} $at] \
            o:tr:s "$t SADD KEY f" "$y SADD KEY g" [list set g $at] \
            o:tr:z "$t ZADD KEY 1 f" "$y ZADD KEY 2 g" [list zset {g 2} $at] \
            o:tr:k "$t SET KEY f KEEPTTL" "$y SET KEY g KEEPTTL" [list string g $at]] {
            mmo_converge $peer $name {} [list $a $w0 $w $b]
            assert_equal $want [mmo_value r $name:0]
            for {set i 0} {$i < 24} {incr i} {
                wait_for_condition 100 50 {
                    [mmo_value $B $name:$i] eq [mmo_value r $name:$i]
                } else {
                    fail "B differs on $name:$i: [mmo_value $B $name:$i], A: [mmo_value r $name:$i]"
                }
            }
        }
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: the key TTL before a TTL write stays after DEBUG RELOAD for a later partial write} {
        lassign [mmo_ttl_clocks] t at m
        set at [expr {$m / 1000 + 60000}]
        set x "[expr {$t + 100}] OP INCREX BYINT 1 PXAT [expr {$t / 1000 + 50}]"
        mmo_apply $peer o:th:r [list "$t SET KEY 1" "$m PEXPIREAT KEY $at" $x]
        r debug reload
        r select 9
        mmo_apply $peer o:th:r [list "[expr {$t + 100000}] OP INCRBY 5"]
        assert_equal [list 5 $at] [list [r get o:th:r] [r pexpiretime o:th:r]]
    }

    test {MM ops: a partial write with the time of a TTL write is before or after it by the tie-break in any order} {
        lassign [mmo_ttl_clocks] t at m
        set ob [format "7%039d" [incr ::mmo_ocount]]
        set ow [format "7%039d" [incr ::mmo_ocount]]
        set oa [format "7%039d" [incr ::mmo_ocount]]
        set y "[expr {$t + 100}] OP INCRBY 5"
        set w "$m @$ow PEXPIREAT KEY $at"
        set orders {}
        foreach z [list "$m @$oa OP INCRBY 7" "$m @$ob OP INCRBY 7"] {
            lappend orders [list [list $y $w $z] [list $w $z $y] [list $z $w $y] [list $w $y $z] [list $z $y $w] [list $y $z $w]]
        }
        mmo_converge_orders o:tw:ta [list "$t SET KEY 1"] [lindex $orders 0]
        assert_equal [list 7 -1] [list [r get o:tw:ta:0] [r pexpiretime o:tw:ta:0]]
        mmo_converge_orders o:tw:tb [list "$t SET KEY 1"] [lindex $orders 1]
        assert_equal [list 13 $at] [list [r get o:tw:tb:0] [r pexpiretime o:tw:tb:0]]
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: an expire in the log before a newer TTL write stays when older partial writes come later, and the key gets the TTL of that write} {
        lassign [mmo_ttl_clocks] t at m
        set old [expr {$t / 1000 + 50}]
        set a "[expr {$t + 100}] OP INCRBY 2"
        set b "[expr {$t + 200}] OP APPEND 7"
        set e "[expr {$t + 100000}] OP INCRBY 5"
        set w "$m PEXPIREAT KEY $at"
        mmo_converge_orders o:tw:e [list "$t SET KEY 1 PXAT $old"] [list [list $a $b $e $w] [list $e $w $a $b] [list $e $w $b $a] [list $b $e $w $a] [list $a $e $w $b]]
        assert_equal [list 5 $at] [list [r get o:tw:e:0] [r pexpiretime o:tw:e:0]]
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a TTL write that is newer than the partial writes of a hash keeps the rewind of an element at element level} {
        lassign [mmo_ttl_clocks] t at m
        set kr [status r mm_ops_key_rewinds]
        set rw [status r mm_ops_rewinds]
        mmo_converge $peer o:tw:l [list "$t HSET KEY f 1 g 1" "$m PEXPIREAT KEY $at"] [list "[expr {$t + 100}] OP HINCRBYFLOAT f 1" "[expr {$t + 200}] OP HINCRBY g 2" "[expr {$t + 250}] OP HINCRBYFLOAT g 0.5" "[expr {$t + 300}] OP HINCRBYFLOAT f 2"]
        assert_equal [list {f 4 g 3.5} $at] [list [lsort -stride 2 [r hgetall o:tw:l:0]] [r pexpiretime o:tw:l:0]]
        assert_morethan [status r mm_ops_rewinds] $rw
        assert_equal $kr [status r mm_ops_key_rewinds]
    }

    test {MM ops: an expire before a newer write keeps the fields and members that have only partial writes newer than the expire, and runs no log after a newer write of the key} {
        set t [expr {[clock microseconds] + 70000000}]
        set x [expr {$t / 1000 + 50}]
        set w "[expr {$t + 10}] PEXPIREAT KEY $x"
        set split [status r mm_expire_split]
        mmo_apply $peer o:tw:sh [list "$t HSET KEY f 1" "[expr {$t + 100000}] OP HINCRBY g 2" "[expr {$t + 200000}] OP HINCRBYFLOAT f 0.5" "[expr {$t + 300000}] HSET KEY h 1" $w]
        mmo_apply $peer o:tw:sz [list "$t ZADD KEY 1 a" "[expr {$t + 100000}] OP ZINCRBY 2 b" "[expr {$t + 300000}] ZADD KEY 3 c" $w]
        assert_equal [expr {$split + 2}] [status r mm_expire_split]
        lassign [mmo_ttl_clocks] t at m
        mmo_apply $peer o:tw:sd [list "$t DEL KEY" "[expr {$t + 10}] HSET KEY f 1" "[expr {$t + 100}] OP HINCRBY g 2"]
        set undone [status r mm_ops_undone]
        mmo_apply $peer o:tw:sd [list "$m PEXPIREAT KEY $at"]
        assert_equal [list $undone [expr {$split + 2}]] [list [status r mm_ops_undone] [status r mm_expire_split]]
        assert_equal [list {f 1 g 2} $at] [list [lsort -stride 2 [r hgetall o:tw:sd]] [r pexpiretime o:tw:sd]]
        assert_equal [list {f 0.5 g 2 h 1} -1] [list [lsort -stride 2 [r hgetall o:tw:sh]] [r pexpiretime o:tw:sh]]
        assert_equal [list {b 2 c 3} -1] [list [r zrange o:tw:sz 0 -1 withscores] [r pexpiretime o:tw:sz]]
        wait_for_condition 50 100 {[mmo_state $B o:tw:sh] eq [mmo_state r o:tw:sh] && [mmo_state $B o:tw:sz] eq [mmo_state r o:tw:sz]} else {
            fail "the nodes differ"
        }
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: an expire before a newer write keeps the fields and members that have only partial writes newer than the expire in any order, also after an AOF load} {
        set t [expr {[clock microseconds] + 70000000}]
        set w "[expr {$t + 10}] PEXPIREAT KEY [expr {$t / 1000 + 50}]"
        mmo_converge $peer o:sp:h {} [list "$t HSET KEY f 1" $w "[expr {$t + 100000}] OP HINCRBY g 2" "[expr {$t + 300000}] HSET KEY h 1"]
        mmo_converge $peer o:sp:z {} [list "$t ZADD KEY 1 a" $w "[expr {$t + 100000}] OP ZINCRBY 2 b" "[expr {$t + 300000}] ZADD KEY 3 c"]
        assert_equal {hash {g 2 h 1} -1} [mmo_value r o:sp:h:0]
        assert_equal {zset {b 2 c 3} -1} [mmo_value r o:sp:z:0]
        wait_for_condition 50 100 {[mmo_state $B o:sp:h:5] eq [mmo_state r o:sp:h:5] && [mmo_state $B o:sp:z:5] eq [mmo_state r o:sp:z:5]} else {
            fail "the nodes differ"
        }
        set keys [lsort [r keys o:sp:*]]
        set states [lmap k $keys {mmo_state r $k}]
        r debug loadaof
        r select 9
        assert_equal $states [lmap k $keys {mmo_state r $k}]
    }

    test {MM ops: an old delete that is older than a TTL write with a TTL before its clock runs the newer partial writes before the TTL write in any order, also after an AOF load} {
        lassign [mmo_ttl_clocks] t at m
        set del "[expr {$t + 50}] DEL KEY"
        mmo_converge $peer o:od:h {} [list "$t HSET KEY f 1 g 1" "[expr {$t + 100}] OP HINCRBY g 5" "[expr {$t + 150}] HSET KEY h 1" "[expr {$t + 200}] OP HINCRBY g 7" "$m PEXPIREAT KEY $at" $del]
        mmo_converge $peer o:od:s {} [list "$t SET KEY 10" "[expr {$t + 100}] OP INCRBY 5" "[expr {$t + 200}] OP INCRBY 7" "$m PEXPIREAT KEY $at" $del]
        assert_equal [list hash {g 12 h 1} $at] [mmo_value r o:od:h:0]
        assert_equal [list string 12 $at] [mmo_value r o:od:s:0]
        wait_for_condition 50 100 {[mmo_state $B o:od:h:719] eq [mmo_state r o:od:h:719] && [mmo_state $B o:od:s:119] eq [mmo_state r o:od:s:119]} else {
            fail "the nodes differ"
        }
        set keys [lsort [r keys o:od:*]]
        set states [lmap k $keys {mmo_state r $k}]
        r debug loadaof
        r select 9
        foreach k $keys want $states {
            set got [mmo_state r $k]
            if {$got ne $want} {
                fail "$k after the AOF load: $got, before: $want"
            }
        }
    }

    test {MM ops: the nodes of the mesh and an AOF load have the same keys after TTL writes that are newer than the partial writes, also in one write to the AOF} {
        lassign [mmo_ttl_clocks] t at m
        mmo_apply $peer o:tw:aof [list "$t SET KEY 10" "[expr {$t + 200}] OP INCRBY 1"]
        mmo_apply $peer o:tw:aofx [list "$t SET KEY 1"]
        mmo_apply $peer o:tw:aofy [list "$t SET KEY 1"]
        set links {}
        set at2 [expr {$at + 200000}]
        set far [expr {$t / 1000 + 1000000}]
        foreach {k f} [list o:tw:aof "$m PEXPIREAT KEY $at" o:tw:aof "[expr {$t + 100}] OP INCRBY 2" o:tw:aof "[expr {$t + 300}] OP INCRBYFLOAT 0.5" \
                           o:tw:aofx "$m PEXPIREAT KEY $at" o:tw:aofx "[expr {$t + 100}] OP INCREX BYINT 1 PXAT $at2" \
                           o:tw:aofy "$m PEXPIREAT KEY $far" o:tw:aofy "[expr {$m - 1000}] OP INCREX BYINT 1 PXAT $at2"] {
            set rd [valkey_deferring_client]
            $rd select 9
            $rd read
            $rd replconf capa rreplay-peer
            $rd read
            lappend links $rd [mmo_frame $k $f]
        }
        set sl [valkey_deferring_client]
        $sl debug sleep 0.3
        after 50
        foreach {rd fr} $links {
            $rd rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
            $rd flush
        }
        assert_equal OK [$sl read]
        foreach {rd fr} $links {
            $rd read
            $rd close
        }
        $sl close
        assert_equal [list 13.5 $at] [list [r get o:tw:aof] [r pexpiretime o:tw:aof]]
        assert_equal [list 2 $at] [list [r get o:tw:aofx] [r pexpiretime o:tw:aofx]]
        assert_equal [list 2 $far] [list [r get o:tw:aofy] [r pexpiretime o:tw:aofy]]
        wait_for_digest_match [list [srv 0 client] $B]
        set digest [dataset_digest r]
        set states [lmap k {o:tw:aof o:tw:aofx o:tw:aofy} {mmo_state r $k}]
        r debug loadaof
        r select 9
        assert_equal $digest [dataset_digest r]
        assert_equal $states [lmap k {o:tw:aof o:tw:aofx o:tw:aofy} {mmo_state r $k}]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: a full or element write that is older than a TTL write with a TTL before its clock keeps the key and the TTL in any order} {
        lassign [mmo_ttl_clocks] t at m
        set w "$m PEXPIREAT KEY $at"
        set y [expr {$t + 150}]
        set split [status r mm_expire_split]
        set cases [list \
            h "$t HSET KEY f 1 g 1" "$y HSET KEY g 5" {hash {f 1 g 5}} \
            hd "$t HSET KEY f 1 g 1" "$y HDEL KEY g" {hash {f 1}} \
            z "$t ZADD KEY 1 a" "$y ZADD KEY 2 b" {zset {a 1 b 2}} \
            s "$t SADD KEY a" "$y SADD KEY b" {set {a b}} \
            k "$t SET KEY 1" "$y SET KEY 2 KEEPTTL" {string 2} \
            v "$t SET KEY 1" "$y SET KEY 2" {string 2} \
            l "$t RPUSH KEY a" "$y RPUSH KEY b" {list {a b}} \
            x "$t XADD KEY 1-1 f a" "$y XADD KEY 2-1 f b" {stream {1-1 2-1}} \
            c "$t SADD KEY a" "$y HSET KEY g 5" {hash {g 5}} \
        ]
        foreach {name base late want} $cases {
            mmo_converge $peer o:te:$name [list $base] [list $late $w]
            assert_equal [list {*}$want $at] [mmo_value r o:te:$name:1]
        }
        assert_equal $split [status r mm_expire_split]
        foreach {name base late want} $cases {
            foreach i {0 1} {
                wait_for_condition 50 100 {[mmo_value $B o:te:$name:$i] eq [mmo_value r o:te:$name:$i]} else {
                    fail "o:te:$name:$i differs: r=[mmo_value r o:te:$name:$i] B=[mmo_value $B o:te:$name:$i]"
                }
            }
        }
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a write of another type with a TTL that loses a type conflict to a key with a TTL before the clock of its TTL write removes the older elements in any order} {
        lassign [mmo_ttl_clocks] t at m
        set far [expr {[clock milliseconds] + 1000000}]
        set w "$m PEXPIREAT KEY $at"
        set lost "[expr {$t + 100}] SET KEY v PXAT $far"
        set cases [list \
            h [list "$t HSET KEY f 1" "[expr {$t + 200}] HSET KEY g 1"] [list $lost $w] [list hash {g 1} $at] \
            z [list "$t ZADD KEY 1 f" "[expr {$t + 200}] ZADD KEY 1 g"] [list $lost $w] [list zset {g 1} $at] \
            n [list "$t HSET KEY f 1" "[expr {$t + 200}] HSET KEY g 1"] [list "[expr {$t + 100}] SET KEY v" $w] [list hash {g 1} $at] \
        ]
        foreach {name base frames want} $cases {
            mmo_converge $peer o:tc:$name $base $frames
            assert_equal $want [mmo_value r o:tc:$name:1]
        }
        assert_equal [list [list h 1 $at] $far] [mmo_fconverge $peer o:tc:f [list "$t HSET KEY f 1 g 1" "[expr {$t + 200}] HSET KEY h 1"] [list $lost "$m HPEXPIREAT KEY $at FIELDS 1 h"]]
        foreach {name get} {h mmo_value z mmo_value n mmo_value f mmo_fields} {
            foreach i {0 1} {
                wait_for_condition 50 100 {[$get $B o:tc:$name:$i] eq [$get r o:tc:$name:$i]} else {
                    fail "o:tc:$name:$i differs: r=[$get r o:tc:$name:$i] B=[$get $B o:tc:$name:$i]"
                }
            }
        }
    }

    test {MM ops: a write that makes a key after a TTL write of the missing key with a TTL before the write gives no TTL and no expire} {
        lassign [mmo_ttl_clocks] t at m
        set split [status r mm_expire_split]
        set expired [status r expired_keys]
        mmo_apply $peer o:tk:h [list "$m PEXPIREAT KEY $at" "[expr {$m + 100}] HSET KEY f 1"]
        mmo_apply $peer o:tk:k [list "$m PEXPIREAT KEY $at" "[expr {$m + 100}] SET KEY a KEEPTTL"]
        assert_equal [list hash {f 1} -1] [mmo_value r o:tk:h]
        assert_equal [list string a -1] [mmo_value r o:tk:k]
        assert_equal [list $split $expired] [list [status r mm_expire_split] [status r expired_keys]]
    }

    test {MM ops: a field TTL write does not make the older partial writes of the field old, and the field keeps the TTL in any order} {
        set t [expr {[clock microseconds] - 5000000}]
        set far [expr {[clock milliseconds] + 1000000}]
        set far2 [expr {$far + 1000}]
        set base [list "$t HSET KEY f 1 g 1"]
        set cases [list \
            px $base [list "[expr {$t + 100}] OP HINCRBY f 2" "[expr {$t + 200}] HPEXPIREAT KEY $far FIELDS 1 f" "[expr {$t + 50}] OP HINCRBY f 5"] \
                [list f 8 $far g 1 -1] \
            pp [list "$t HSETEX KEY PXAT $far FIELDS 2 f 1 g 1"] [list "[expr {$t + 100}] OP HINCRBYFLOAT f 0.5" "[expr {$t + 200}] HPERSIST KEY FIELDS 1 f" "[expr {$t + 50}] OP HINCRBY f 5"] \
                [list f 6.5 -1 g 1 $far] \
            hd $base [list "[expr {$t + 100}] HDEL KEY f" "[expr {$t + 200}] HPEXPIREAT KEY $far FIELDS 1 f" "[expr {$t + 300}] OP HINCRBY f 5"] \
                [list f 5 -1 g 1 -1] \
            hs $base [list "[expr {$t + 100}] HSET KEY f 3" "[expr {$t + 200}] HPEXPIREAT KEY $far FIELDS 2 f g" "[expr {$t + 300}] OP HINCRBY f 5"] \
                [list f 8 $far g 1 $far] \
            hn $base [list "[expr {$t + 200}] HPEXPIREAT KEY $far FIELDS 1 f" "[expr {$t + 300}] HSET KEY f 2" "[expr {$t + 100}] OP HINCRBY f 5"] \
                [list f 2 -1 g 1 -1] \
            kt $base [list "[expr {$t + 200}] HPEXPIREAT KEY $far FIELDS 1 f" "[expr {$t + 300}] HSETEX KEY KEEPTTL FIELDS 1 f 5" "[expr {$t + 250}] HPERSIST KEY FIELDS 1 f"] \
                [list f 5 -1 g 1 -1] \
            kk $base [list "[expr {$t + 300}] HSETEX KEY KEEPTTL FIELDS 1 f 5" "[expr {$t + 200}] HPEXPIREAT KEY $far FIELDS 1 f" "[expr {$t + 100}] HPEXPIREAT KEY $far2 FIELDS 1 f"] \
                [list f 5 $far g 1 -1] \
            dl $base [list "[expr {$t + 150}] DEL KEY" "[expr {$t + 200}] HPEXPIREAT KEY $far FIELDS 1 f" "[expr {$t + 300}] OP HINCRBY f 5"] \
                [list f 5 -1] \
            dn $base [list "[expr {$t + 150}] DEL KEY" "[expr {$t + 250}] OP HINCRBY f 5" "[expr {$t + 300}] HPEXPIREAT KEY $far FIELDS 1 f"] \
                [list f 5 $far] \
            dr $base [list "[expr {$t + 100}] HPEXPIREAT KEY $far FIELDS 1 f" "[expr {$t + 200}] DEL KEY" "[expr {$t + 250}] OP HINCRBY f 5" "[expr {$t + 150}] HPEXPIREAT KEY $far2 FIELDS 1 f"] \
                [list f 5 -1] \
        ]
        foreach {name base frames want} $cases {
            assert_equal [list $want -1] [mmo_fconverge $peer o:ft:$name $base $frames]
        }
        foreach {name base frames want} $cases {
            for {set i 0} {$i < [expr {[llength $frames] == 3 ? 6 : 24}]} {incr i} {
                wait_for_condition 50 100 {[mmo_fields $B o:ft:$name:$i] eq [mmo_fields r o:ft:$name:$i]} else {
                    fail "o:ft:$name:$i differs: r=[mmo_fields r o:ft:$name:$i] B=[mmo_fields $B o:ft:$name:$i]"
                }
            }
        }
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a partial write that is older than a field TTL write with a TTL before its clock keeps the field and the TTL in any order} {
        lassign [mmo_ttl_clocks] t at m
        set w "$m HPEXPIREAT KEY $at FIELDS 1 f"
        set base [list "$t HSET KEY f 1 g 1"]
        assert_equal [list [list f 6 $at g 1 -1] -1] [mmo_fconverge $peer o:fl:a $base [list "[expr {$t + 100}] OP HINCRBY f 5" $w]]
        assert_equal [list [list f 8 $at g 1 -1] -1] [mmo_fconverge $peer o:fl:b $base [list "[expr {$t + 100}] OP HINCRBY f 5" "[expr {$t + 200}] OP HINCRBY f 2" $w]]
        assert_equal [list [list f 3 -1 g 1 -1] -1] [mmo_fconverge $peer o:fl:c $base [list "[expr {$t + 100}] OP HINCRBY f 5" $w "[expr {$m + 100}] OP HINCRBY f 3"]]
        assert_equal [list [list f 3 $at g 1 -1] -1] [mmo_fconverge $peer o:fl:d $base [list "[expr {$t + 100}] HSET KEY f 3" $w]]
        set lp [lindex [r config get hash-max-listpack-entries] 1]
        foreach n [list r $B] {$n config set hash-max-listpack-entries 0}
        assert_equal [list [list f 8 $at g 1 -1] -1] [mmo_fconverge $peer o:fl:e $base [list "[expr {$t + 100}] OP HINCRBY f 5" "[expr {$t + 200}] OP HINCRBY f 2" $w]]
        assert_encoding hashtable o:fl:e:0
        foreach n [list r $B] {$n config set hash-max-listpack-entries $lp}
        assert_equal [list [list f 3 $at g 5 -1] -1] [mmo_fconverge $peer o:fl:f [list "$t HSET KEY f 1"] [list $w "[expr {$t + 100}] HSET KEY g 5" "[expr {$t + 50}] OP HINCRBY f 2"]]
        assert_equal [list [list g 1 -1] -1] [mmo_fconverge $peer o:fl:g $base [list $w "[expr {$t + 100}] HDEL KEY f"]]
        assert_equal [list [list g 1 -1] -1] [mmo_fconverge $peer o:fl:h $base [list $w "[expr {$t + 100}] HGETDEL KEY FIELDS 1 f"]]
        foreach {name n} {a 2 b 6 c 6 d 2 e 6 f 6 g 2 h 2} {
            for {set i 0} {$i < $n} {incr i} {
                wait_for_condition 50 100 {[mmo_fields $B o:fl:$name:$i] eq [mmo_fields r o:fl:$name:$i]} else {
                    fail "o:fl:$name:$i differs: r=[mmo_fields r o:fl:$name:$i] B=[mmo_fields $B o:fl:$name:$i]"
                }
            }
        }
    }

    test {MM ops: an old delete of a hash keeps a newer field with a newer field TTL write with a TTL before its clock in any order, also with newer partial writes} {
        lassign [mmo_ttl_clocks] t at m
        set x [expr {($t + 150000) / 1000}]
        set r "$m HPEXPIREAT KEY $at FIELDS 1 h"
        set i "[expr {$t + 400000}] OP HINCRBY h 5"
        set base [list "$t HSET KEY f 1 g 1" "[expr {$t + 200000}] HSET KEY h 1"]
        set cases [list \
            p [list "[expr {$t + 100000}] PEXPIREAT KEY $x" $r] [list h 1 $at] \
            d [list "[expr {$t + 100000}] DEL KEY" $r] [list h 1 $at] \
            s [list "[expr {$t + 100000}] SET KEY v PXAT $x" $r] [list h 1 $at] \
            pi [list "[expr {$t + 100000}] PEXPIREAT KEY $x" $r $i] [list h 6 $at] \
            di [list "[expr {$t + 100000}] DEL KEY" $r $i] [list h 6 $at] \
            si [list "[expr {$t + 100000}] SET KEY v PXAT $x" $r $i] [list h 6 $at] \
        ]
        foreach {name frames want} $cases {
            assert_equal [list $want -1] [mmo_fconverge $peer o:fo:$name $base $frames]
        }
        foreach {name n} {p 2 d 2 s 2 pi 6 di 6 si 6} {
            for {set j 0} {$j < $n} {incr j} {
                wait_for_condition 50 100 {[mmo_fields $B o:fo:$name:$j] eq [mmo_fields r o:fo:$name:$j]} else {
                    fail "o:fo:$name:$j differs: r=[mmo_fields r o:fo:$name:$j] B=[mmo_fields $B o:fo:$name:$j]"
                }
            }
        }
    }

    test {MM ops: an element write with the time of a TTL write with a TTL before it is before or after it by the tie-break in any order} {
        lassign [mmo_ttl_clocks] t at m
        set ob [format "7%039d" [incr ::mmo_ocount]]
        set ow [format "7%039d" [incr ::mmo_ocount]]
        set oa [format "7%039d" [incr ::mmo_ocount]]
        set w "$m @$ow PEXPIREAT KEY $at"
        set za "$m @$oa HSET KEY g 5"
        set zb "$m @$ob HSET KEY g 5"
        mmo_converge_orders o:tt:a [list "$t HSET KEY f 1"] [list [list $w $za] [list $za $w]]
        assert_equal [list hash {g 5} -1] [mmo_value r o:tt:a:0]
        mmo_converge_orders o:tt:b [list "$t HSET KEY f 1"] [list [list $zb $w] [list $w $zb]]
        assert_equal [list hash {f 1 g 5} $at] [mmo_value r o:tt:b:0]
    }

    test {MM ops: a write that is newer than a TTL write with a TTL before the clock of the TTL write expires the key at that clock in any order} {
        lassign [mmo_ttl_clocks] t at m
        set w "$m PEXPIREAT KEY $at"
        set y [expr {$t + 150}]
        set z [expr {$m + 150}]
        set cases [list \
            h "$t HSET KEY f 1" [list "$z HSET KEY g 5" "$y HSET KEY e 1" $w] {hash {g 5}} \
            z "$t ZADD KEY 1 a" [list "$z ZADD KEY 5 b" "$y ZADD KEY 2 c" $w] {zset {b 5}} \
            s "$t SADD KEY a" [list "$z SADD KEY b" "$y SADD KEY c" $w] {set b} \
            k "$t SET KEY 1" [list "$z SET KEY 2 KEEPTTL" "$y SET KEY 3 KEEPTTL" $w] {string 2} \
            o "$t HSET KEY f 1" [list "[expr {$m + 100}] OP HINCRBY g 5" "$y HSET KEY e 1" $w] {hash {g 5}} \
            p "$t HSET KEY f 1" [list "$z HSET KEY g 5" "$y OP HINCRBY e 1" $w] {hash {g 5}} \
        ]
        foreach {name base frames want} $cases {
            mmo_converge $peer o:tn:$name [list $base] $frames
            assert_equal [list {*}$want -1] [mmo_value r o:tn:$name:0]
        }
        foreach {name base frames want} $cases {
            wait_for_condition 50 100 {[mmo_value $B o:tn:$name:0] eq [mmo_value r o:tn:$name:0]} else {
                fail "o:tn:$name:0 differs: r=[mmo_value r o:tn:$name:0] B=[mmo_value $B o:tn:$name:0]"
            }
        }
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a key-level rewind across an entry that expired the key keeps the newer element writes in any order} {
        set t [expr {[clock microseconds] + 70000000}]
        set w "[expr {$t + 10}] PEXPIREAT KEY [expr {$t / 1000 + 50}]"
        set cases [list \
            sh [list "$t HSET KEY f 1"] [list $w "[expr {$t + 100000}] OP HINCRBY g 2" "[expr {$t + 200000}] OP HINCRBYFLOAT f 0.5" "[expr {$t + 300000}] HSET KEY h 1"] {hash {f 0.5 g 2 h 1}} \
            hl [list "$t HSET KEY f 1"] [list $w "[expr {$t + 100000}] OP HINCRBY g 2" "[expr {$t + 200000}] HSET KEY h 1" "[expr {$t + 60000}] OP HINCRBY g 5"] {hash {g 7 h 1}} \
            hd [list "$t HSET KEY f 1 h 9"] [list $w "[expr {$t + 100000}] OP HINCRBY g 2" "[expr {$t + 150000}] HSET KEY h 1" "[expr {$t + 200000}] HDEL KEY h" "[expr {$t + 60000}] OP HINCRBY g 5"] {hash {g 7}} \
            zl [list "$t ZADD KEY 1 a"] [list $w "[expr {$t + 100000}] OP ZINCRBY 2 b" "[expr {$t + 200000}] ZADD KEY 1 c" "[expr {$t + 60000}] OP ZINCRBY 5 b"] {zset {c 1 b 7}} \
            ex [list "$t HSET KEY f 1"] [list $w "[expr {$t + 40000}] HSET KEY e 1" "[expr {$t + 100000}] OP HINCRBY g 2" "[expr {$t + 200000}] HSET KEY h 1" "[expr {$t + 60000}] OP HINCRBY g 5"] {hash {g 7 h 1}} \
        ]
        foreach {name base frames want} $cases {
            mmo_converge $peer o:kx:$name $base $frames
            assert_equal [list {*}$want -1] [mmo_value r o:kx:$name:0]
        }
        foreach {name base frames want} $cases {
            wait_for_condition 50 100 {[mmo_value $B o:kx:$name:0] eq [mmo_value r o:kx:$name:0]} else {
                fail "o:kx:$name:0 differs: r=[mmo_value r o:kx:$name:0] B=[mmo_value $B o:kx:$name:0]"
            }
        }
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a hash field TTL that ends between two partial writes of the field is in the log in any order} {
        set cases [mmo_fexp_cases [expr {[clock microseconds] + 80000000}]]
        foreach {name base frames want} $cases {
            assert_equal $want [mmo_fconverge $peer o:fx:$name $base $frames]
        }
        foreach {name base frames want} $cases {
            set n [llength [mmo_perms $frames]]
            for {set i 0} {$i < $n} {incr i} {
                wait_for_condition 50 100 {[mmo_fields $B o:fx:$name:$i] eq $want} else {
                    fail "o:fx:$name:$i on B: [mmo_fields $B o:fx:$name:$i], want $want"
                }
            }
        }
        assert_equal OK [r debug mm-ops-check]
    }
}}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set R [srv -2 client]
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
    foreach n [list $A $B $R] { $n select 9 }
    $A replicaof add [srv 0 host] [srv 0 port]
    $B replicaof add [srv -1 host] [srv -1 port]
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} && [status $R master_link_status] eq {up}
    } else {
        fail "the nodes did not connect"
    }

    proc mmo_same {nodes key} {
        set want [mmo_state [lindex $nodes 0] $key]
        foreach n [lrange $nodes 1 end] {
            if {[mmo_state $n $key] ne $want} {return 0}
        }
        return 1
    }

    # Give frames of a new origin to node B, then run script on node A, then give the frames to node A: the frames are concurrent with the script.
    proc mmo_concurrent {A B key frames script} {
        set ts [clock microseconds]
        set origin [format "7%039d" [incr ::mmo_ocount]]
        after 2
        set rid [incr ::mmo_rid]
        incr ::mmo_rid [llength $frames]
        foreach {node level} [list $B 0 SCRIPT {} $A -1] {
            if {$node eq {SCRIPT}} {
                uplevel 1 $script
                continue
            }
            if {$node eq $B} {$node config set multi-master-no-forward yes}
            set p [mmo_peer $level]
            set r $rid
            foreach f $frames {
                set fr [mmo_frame $key [list $ts @$origin {*}$f]]
                mm_peer_rreplay $p [lindex $fr 0] 9 [incr r] [lindex $fr 1] {*}[lrange $fr 2 end]
            }
            $p close
            $node config set multi-master-no-forward no
        }
    }

    proc mmo_parallel {specs} {
        set clients {}
        foreach spec $specs {
            lassign $spec level cmds
            set c [valkey_deferring_client $level]
            foreach cmd $cmds { $c {*}$cmd }
            lappend clients [list $c [llength $cmds]]
        }
        foreach entry $clients {
            lassign $entry c n
            for {set i 0} {$i < $n} {incr i} { catch {$c read} }
            $c close
        }
    }

    test {MM ops: concurrent partial writes on two nodes lose no update} {
        set ca {}
        set cb {}
        for {set i 0} {$i < 1000} {incr i} {
            lappend ca [list incr m:n] [list hincrby m:h f 1] [list zincrby m:z 1 m] [list append m:a a] [list incrbyfloat m:f 0.5]
            lappend cb [list incr m:n] [list hincrby m:h f 1] [list zincrby m:z 1 m] [list append m:a b] [list incrbyfloat m:f 0.5]
        }
        mmo_parallel [list [list -1 $ca] [list 0 $cb]]
        wait_for_condition 100 100 {
            [$A get m:n] == 2000 && [$B get m:n] == 2000 && [$R get m:n] == 2000
        } else {
            fail "updates were lost: A=[$A get m:n] B=[$B get m:n] R=[$R get m:n]"
        }
        foreach k {m:n m:h m:z m:a m:f} {
            wait_for_condition 100 100 {[mmo_same [list $A $B $R] $k]} else {fail "$k differs"}
        }
        assert_equal 2000 [$A hget m:h f]
        assert_equal 2000 [$A zscore m:z m]
        assert_equal 1000 [$A get m:f]
        assert_equal 2000 [$A strlen m:a]
        assert_equal 1000 [regexp -all a [$A get m:a]]
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
    }

    test {MM ops: concurrent INCREX on two nodes loses no update, and converges with bounds and TTL on both nodes and the replica} {
        set at [expr {[clock milliseconds] + 100000000}]
        set ca {}
        set cb {}
        for {set i 0} {$i < 500} {incr i} {
            lappend ca [list increx m:x] [list increx m:xf BYFLOAT 0.5] [list increx m:xb BYINT 3 UBOUND 1000 SATURATE] [list increx m:xt PXAT [expr {$at + $i}]]
            lappend cb [list increx m:x BYINT 2] [list increx m:xf BYFLOAT 0.5] [list increx m:xb BYINT 2 UBOUND 1000 SATURATE] [list increx m:xt EX 200000 ENX]
        }
        mmo_parallel [list [list -1 $ca] [list 0 $cb]]
        foreach k {m:x m:xf m:xb m:xt} {
            wait_for_condition 100 100 {[mmo_same [list $A $B $R] $k]} else {fail "$k differs: A=[$A get $k] B=[$B get $k] R=[$R get $k]"}
        }
        assert_equal 1500 [$A get m:x]
        assert_equal 500 [$A get m:xf]
        assert_equal 1000 [$A get m:xb]
        assert_equal 1000 [$A get m:xt]
        assert_morethan [$A pttl m:xt] 0
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
    }

    test {MM ops: concurrent SETRANGE, SETBIT and PFADD on two nodes converge on both nodes and the replica} {
        set ca {}
        set cb {}
        for {set i 0} {$i < 500} {incr i} {
            lappend ca [list setrange m:r [expr {$i % 37}] a$i] [list setbit m:b [expr {$i * 3}] 1] [list pfadd m:p a$i] [list bitfield m:bf INCRBY u8 0 1]
            lappend cb [list setrange m:r [expr {$i % 41}] b$i] [list setbit m:b [expr {$i * 5}] 1] [list pfadd m:p b$i] [list bitfield m:bf INCRBY u8 0 1]
        }
        mmo_parallel [list [list -1 $ca] [list 0 $cb]]
        foreach k {m:r m:b m:p m:bf} {
            wait_for_condition 100 100 {[mmo_same [list $A $B $R] $k]} else {fail "$k differs"}
        }
        assert_equal {232} [$A bitfield m:bf GET u8 0]
        assert_equal [$A bitcount m:b] [$R bitcount m:b]
    }

    test {MM ops: the tombstone GC removes the logs on the nodes and the replica} {
        wait_for_condition 100 100 {
            [status $A mm_ops_entries] == 0 && [status $B mm_ops_entries] == 0 && [status $R mm_ops_entries] == 0
        } else {
            fail "the logs stay: A=[status $A mm_ops_entries] B=[status $B mm_ops_entries] R=[status $R mm_ops_entries]"
        }
        assert_morethan [status $A mm_ops_gc_removed] 0
        assert_equal 0 [status $R mm_ops_keys]
        assert_morethan [status $A mm_ops_gc_floor] 0
        assert_morethan [status $R mm_ops_gc_floor] 0
    }

    test {MM ops: after an expire, a partial write older than the TTL is lost and a newer one writes a new key} {
        $A debug mm-gc-pause 1
        set t [clock microseconds]
        $A set m:ttl v PX 200
        $A set m:ttl2 v PX 200
        wait_for_condition 50 100 {[$A exists m:ttl m:ttl2] == 0 && [$B exists m:ttl m:ttl2] == 0 && [$R exists m:ttl m:ttl2] == 0} else {fail "the keys did not expire"}
        while {[clock microseconds] < $t + 450000} { after 10 }
        set lost [status $A mm_ops_lost]
        set p [mmo_peer -1]
        mmo_apply $p m:ttl [list "[expr {$t + 1000}] @$::mmo_origin2 OP APPEND late"]
        mmo_apply $p m:ttl2 [list "[expr {$t + 400000}] @$::mmo_origin2 OP APPEND late"]
        $p close
        assert_equal [expr {$lost + 1}] [status $A mm_ops_lost]
        wait_for_condition 50 100 {[$B get m:ttl2] eq {late} && [$R get m:ttl2] eq {late}} else {fail "the new key did not replicate"}
        foreach n [list $A $B $R] {
            assert_equal 0 [$n exists m:ttl]
            assert_equal late [$n get m:ttl2]
            assert_equal -1 [$n pttl m:ttl2]
        }
        $A debug mm-gc-pause 0
    }

    test {MM ops: a partial write of a peer that comes after a newer local partial write is not lost} {
        $A set m:c 10
        $A set m:s base
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:c] && [mmo_same [list $A $B $R] m:s]} else {fail "the setup did not replicate"}
        mmo_concurrent $A $B m:c {{OP INCRBY 100}} { $A incrby m:c 5 }
        mmo_concurrent $A $B m:s {{OP APPEND X}} { $A append m:s Y }
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:c] && [mmo_same [list $A $B $R] m:s]} else {
            fail "the nodes differ: A=[$A get m:c] [$A get m:s] B=[$B get m:c] [$B get m:s] R=[$R get m:c] [$R get m:s]"
        }
        assert_equal 115 [$A get m:c]
        assert_equal baseXY [$A get m:s]
        assert_morethan [status $A mm_ops_commuted] 0
    }

    test {MM ops: late APPEND writes of a peer go in on the node and its replica without a rewind, which keep the same string and log} {
        $A set m:ap base
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:ap]} else {fail "the setup did not replicate"}
        set rw [list [status $A mm_ops_rewinds] [status $R mm_ops_rewinds]]
        set cr [status $R mm_ops_commuted]
        set want base
        foreach {part frame} {0 {OP APPEND X1,} 1 {OP APPEND X2,}} {
            set ca {}
            append want [lindex $frame 2]
            for {set i [expr {$part * 100}]} {$i < ($part + 1) * 100} {incr i} {
                lappend ca [list append m:ap "a$i,"]
                append want "a$i,"
            }
            mmo_concurrent $A $B m:ap [list $frame] [list mmo_parallel [list [list -1 $ca]]]
        }
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:ap]} else {fail "the nodes differ"}
        assert_equal $want [$A get m:ap]
        assert_equal $rw [list [status $A mm_ops_rewinds] [status $R mm_ops_rewinds]]
        assert_morethan [status $R mm_ops_commuted] $cr
        wait_for_condition 50 100 {[status $A mm_ops_entries] == [status $R mm_ops_entries]} else {
            fail "the logs differ: A=[status $A mm_ops_entries] R=[status $R mm_ops_entries]"
        }
    }

    test {MM ops: late range writes of a peer run on the node and its replica without a rewind, which keep the same string and log} {
        $A set m:rb [string repeat a 600]
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:rb]} else {fail "the setup did not replicate"}
        set rw [list [status $A mm_ops_rewinds] [status $R mm_ops_rewinds]]
        set cr [status $R mm_ops_commuted]
        foreach {part frame} {0 {OP SETBIT 3201 0} 1 {OP BITFIELD INCRBY u8 80 1} 2 {OP SETRANGE 650 zz}} {
            set ca {}
            for {set i [expr {$part * 100}]} {$i < ($part + 1) * 100} {incr i} { lappend ca [list setbit m:rb [expr {$i * 8}] 1] }
            mmo_concurrent $A $B m:rb [list $frame] [list mmo_parallel [list [list -1 $ca]]]
        }
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:rb]} else {fail "the nodes differ"}
        set want "[string repeat \xe1 10]\xe2[string repeat \xe1 289][string repeat a 100]![string repeat a 199][string repeat \x00 50]zz"
        assert_equal [encoding convertto iso8859-1 $want] [$A get m:rb]
        assert_equal $rw [list [status $A mm_ops_rewinds] [status $R mm_ops_rewinds]]
        assert_morethan [status $R mm_ops_commuted] $cr
        wait_for_condition 50 100 {[status $A mm_ops_entries] == [status $R mm_ops_entries]} else {
            fail "the logs differ: A=[status $A mm_ops_entries] R=[status $R mm_ops_entries]"
        }
    }

    test {MM ops: late counter writes of a peer are added on the node and its replica, which keep the same log} {
        $A set m:cc 0
        $A hset m:hc f 0
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:cc] && [mmo_same [list $A $B $R] m:hc]} else {fail "the setup did not replicate"}
        set t0 [clock microseconds]
        after 2
        set ca {}
        for {set i 0} {$i < 300} {incr i} { lappend ca [list incr m:cc] [list hincrby m:hc f 2] }
        set rcommuted [status $R mm_ops_commuted]
        mmo_concurrent $A $B m:cc {{OP INCRBY 3000}} [list mmo_parallel [list [list -1 $ca]]]
        mmo_concurrent $A $B m:hc {{OP HINCRBY f 1000}} [list mmo_parallel [list [list -1 $ca]]]
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:cc] && [mmo_same [list $A $B $R] m:hc]} else {
            fail "the nodes differ: A=[$A get m:cc] B=[$B get m:cc] R=[$R get m:cc]"
        }
        assert_equal 3600 [$A get m:cc]
        assert_equal 2200 [$A hget m:hc f]
        assert_morethan [status $R mm_ops_commuted] $rcommuted
        wait_for_condition 50 100 {[status $A mm_ops_entries] == [status $R mm_ops_entries]} else {
            fail "the logs differ: A=[status $A mm_ops_entries] R=[status $R mm_ops_entries]"
        }
        set origin [format "7%039d" [incr ::mmo_ocount]]
        set rid [incr ::mmo_rid]
        foreach {node level} [list $B 0 $A -1] {
            if {$node eq $B} {$node config set multi-master-no-forward yes}
            set p [mmo_peer $level]
            $p rreplay $origin 9 $rid $t0 MMOP m:cc $t0 $origin APPEND 9
            $p close
            $node config set multi-master-no-forward no
        }
        assert_equal 9 [string index [$A get m:cc] 1]
        wait_for_condition 50 100 {[mmo_same [list $A $R] m:cc]} else {fail "the replica differs after a rewind: A=[$A get m:cc] R=[$R get m:cc]"}
    }

    test {MM ops: concurrent PFADD on one key on two nodes takes no rewind and gives the same bytes on the nodes and the replica} {
        $A pfadd m:hsrc init
        $A set m:hp [$A get m:hsrc]
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:hp]} else {fail "the setup did not replicate"}
        foreach n [list $A $B $R] { $n debug mm-gc-pause 1 }
        set ra [status $A mm_ops_rewinds]
        set rb [status $B mm_ops_rewinds]
        set commuted [status $A mm_ops_commuted]
        set ts [clock microseconds]
        set origin [format "7%039d" [incr ::mmo_ocount]]
        set rid $::mmo_rid
        incr ::mmo_rid 2000
        after 5
        $B config set multi-master-no-forward yes
        set p [mmo_peer 0]
        for {set i 0} {$i < 2000} {incr i} { $p rreplay $origin 9 [expr {$rid + $i + 1}] [expr {$ts + $i}] MMOP m:hp [expr {$ts + $i}] $origin PFADD f$i }
        $p close
        $B config set multi-master-no-forward no
        set ca {}
        set cb {}
        for {set i 0} {$i < 3000} {incr i} {
            lappend ca [list pfadd m:hp a$i]
            lappend cb [list pfadd m:hp b$i]
        }
        mmo_parallel [list [list -1 $ca] [list 0 $cb]]
        set p [mmo_peer -1]
        for {set i 0} {$i < 2000} {incr i} { $p rreplay $origin 9 [expr {$rid + $i + 1}] [expr {$ts + $i}] MMOP m:hp [expr {$ts + $i}] $origin PFADD f$i }
        $p close
        wait_for_condition 100 100 {[mmo_same [list $A $B $R] m:hp]} else {fail "m:hp differs"}
        assert_equal $ra [status $A mm_ops_rewinds]
        assert_equal $rb [status $B mm_ops_rewinds]
        assert_morethan_equal [status $A mm_ops_commuted] [expr {$commuted + 2000}]
        foreach n [list $A $B $R] { $n debug mm-gc-pause 0 }
    }

    test {MM ops: a rewind of a run of HyperLogLog writes gives the same value and log on the nodes and the replica} {
        foreach n [list $A $B $R] { $n debug mm-gc-pause 1 }
        set elems {}
        for {set i 0} {$i < 6000} {incr i} { lappend elems e$i }
        $A pfadd m:hrsrc {*}$elems
        $A set m:hr [$A get m:hrsrc]
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:hr]} else {fail "the setup did not replicate"}
        set t0 [clock microseconds]
        after 5
        set ca {}
        set relems {}
        for {set i 0} {$i < 1500} {incr i} {
            lappend ca [list pfadd m:hr r$i]
            lappend relems r$i
        }
        mmo_parallel [list [list -1 $ca]]
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:hr] && [status $A mm_ops_entries] == [status $R mm_ops_entries]} else {fail "the run did not replicate"}
        set rewinds [status $A mm_ops_rewinds]
        set p [mmo_peer -1]
        mmo_apply $p m:hr [list "$t0 OP SETRANGE 0 HYLL"]
        $p close
        wait_for_condition 50 100 {[mmo_same [list $A $B $R] m:hr] && [status $A mm_ops_entries] == [status $R mm_ops_entries]} else {fail "the rewind did not replicate"}
        assert_morethan [status $A mm_ops_rewinds] $rewinds
        $A set m:hrref [$A get m:hrsrc]
        $A pfadd m:hrref {*}$relems
        assert_equal [$A get m:hrref] [$A get m:hr]
        foreach n [list $A $B $R] { $n debug mm-gc-pause 0 }
    }

    test {MM ops: a rewind that applies INCREX again gives the same TTL on the nodes and the replica} {
        set t [clock microseconds]
        set f1 [expr {[clock milliseconds] + 100000000}]
        set f2 [expr {$f1 + 1000}]
        set origin [format "7%039d" [incr ::mmo_ocount]]
        set frames {}
        lappend frames [list m:xr [list $t @$origin SET KEY 1]] [list m:xr [list [expr {$t + 30}] @$origin OP INCREX PXAT $f2 ENX]]
        lappend frames [list m:xr [list [expr {$t + 10}] @$origin OP INCREX PXAT $f1]]
        lappend frames [list m:xr2 [list $t @$origin SET KEY 1 PXAT $f1]] [list m:xr2 [list [expr {$t + 30}] @$origin OP INCREX XX]]
        lappend frames [list m:xr2 [list [expr {$t + 10}] @$origin OP INCREX PERSIST]]
        set rid [incr ::mmo_rid]
        incr ::mmo_rid [llength $frames]
        foreach {node level} [list $B 0 $A -1] {
            if {$node eq $B} {$node config set multi-master-no-forward yes}
            set p [mmo_peer $level]
            set r $rid
            foreach kf $frames {
                set fr [mmo_frame [lindex $kf 0] [lindex $kf 1]]
                mm_peer_rreplay $p [lindex $fr 0] 9 [incr r] [lindex $fr 1] {*}[lrange $fr 2 end]
            }
            $p close
            $node config set multi-master-no-forward no
        }
        assert_equal 3 [$A get m:xr]
        assert_equal $f1 [$A pexpiretime m:xr]
        assert_equal 3 [$A get m:xr2]
        assert_equal -1 [$A pttl m:xr2]
        foreach k {m:xr m:xr2} {
            wait_for_condition 50 100 {[mmo_same [list $A $B $R] $k]} else {
                fail "the TTL of $k differs: A=[$A pexpiretime $k] B=[$B pexpiretime $k] R=[$R pexpiretime $k]"
            }
        }
    }

    test {MM ops: writes before and after a TTL write with a TTL before its clock give the same keys on the nodes and the replica} {
        set t [expr {[clock microseconds] + 670000000}]
        set at [expr {[clock milliseconds] + 600000}]
        set m [expr {$t + 1000000}]
        set cases [list \
            m:te:h [list "$t HSET KEY f 1" "$m PEXPIREAT KEY $at" "[expr {$t + 150}] HSET KEY g 5"] {hash {f 1 g 5}} $at \
            m:te:k [list "$t SET KEY 1" "$m PEXPIREAT KEY $at" "[expr {$t + 150}] SET KEY 2"] {string 2} $at \
            m:tn:h [list "$t HSET KEY f 1" "[expr {$m + 150}] HSET KEY g 5" "$m PEXPIREAT KEY $at" "[expr {$t + 150}] HSET KEY e 1"] {hash {g 5}} -1 \
            m:tn:z [list "$t ZADD KEY 1 a" "$m PEXPIREAT KEY $at" "[expr {$m + 150}] ZADD KEY 2 b"] {zset {b 2}} -1 \
        ]
        set p [mmo_peer -1]
        foreach {k frames want ttl} $cases {
            foreach f $frames {
                set fr [mmo_frame $k $f]
                $p rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
            }
            assert_equal [list {*}$want $ttl] [mmo_value $A $k]
        }
        $p close
        foreach {k frames want ttl} $cases {
            wait_for_condition 50 100 {[mmo_same [list $A $B $R] $k]} else {
                fail "$k differs: A=[mmo_value $A $k] B=[mmo_value $B $k] R=[mmo_value $R $k]"
            }
        }
    }

    test {MM ops: a local write after a local TTL write with a TTL before the clock of the node expires the key at the clock of the TTL write on the nodes and the replica} {
        set t [expr {[clock microseconds] + 670000000}]
        set at [expr {[clock milliseconds] + 600000}]
        set cases {
            m:lt:h {HSET KEY f 1} {hset KEY g 5} {hash {g 5}}
            m:lt:k {SET KEY 1} {set KEY 2 keepttl} {string 2}
            m:lt:v {SET KEY 1} {set KEY 2} {string 2}
            m:lt:i {SET KEY 1} {incrby KEY 5} {string 5}
            m:lt:z {ZADD KEY 1 a} {zadd KEY 2 b} {zset {b 2}}
        }
        set p [mmo_peer -1]
        foreach {k base write want} $cases {
            set fr [mmo_frame $k [list $t {*}$base]]
            $p rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
        }
        $p close
        $A rpush m:lt:l a
        lappend cases m:lt:l {} {rpush KEY b} {list b}
        foreach {k base write want} $cases {
            $A pexpireat $k $at
            $A {*}[string map [list KEY $k] $write]
            assert_equal [list {*}$want -1] [mmo_value $A $k]
        }
        foreach {k base write want} $cases {
            wait_for_condition 50 100 {[mmo_same [list $A $B $R] $k]} else {
                fail "$k differs: A=[mmo_value $A $k] B=[mmo_value $B $k] R=[mmo_value $R $k]"
            }
        }
    }

    test {MM ops: a late partial write after a local field TTL write keeps the value and the field TTL on the nodes and the replica} {
        set t [expr {[clock microseconds] - 5000000}]
        set far [expr {[clock milliseconds] + 1000000}]
        set far2 [expr {$far + 5000}]
        set p [mmo_peer -1]
        foreach {k cmd want} [list m:ft:x [list hpexpireat KEY $far2 FIELDS 1 f] $far2 m:ft:p {hpersist KEY FIELDS 1 f} -1 m:ft:g {hgetex KEY PERSIST FIELDS 1 f} -1 m:ft:e {hexpire KEY 1000 FIELDS 1 f} {}] {
            foreach f [list "$t HSETEX KEY PXAT $far FIELDS 2 f 1 g 1" "[expr {$t + 100}] OP HINCRBY f 2"] {
                set fr [mmo_frame $k $f]
                $p rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
            }
            $A {*}[string map [list KEY $k] $cmd]
            set fr [mmo_frame $k [list [expr {$t + 50}] OP HINCRBY f 5]]
            $p rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
            set got [mmo_fields $A $k]
            if {$want eq {}} {set want [lindex $got 0 2]}
            assert_equal [list [list f 8 $want g 1 $far] -1] $got
        }
        $p close
        foreach k {m:ft:x m:ft:p m:ft:g m:ft:e} {
            wait_for_condition 50 100 {[mmo_fields $A $k] eq [mmo_fields $B $k] && [mmo_fields $A $k] eq [mmo_fields $R $k]} else {
                fail "$k differs: A=[mmo_fields $A $k] B=[mmo_fields $B $k] R=[mmo_fields $R $k]"
            }
        }
    }

    test {MM ops: a late partial write after a local TTL write that is newer than the log keeps the value and the TTL on the nodes and the replica} {
        set t [expr {[clock microseconds] + 670000000}]
        set at [expr {[clock milliseconds] + 600000}]
        set cases {
            m:tl:c {{SET KEY 10} {OP INCRBY 2} {OP INCRBY 3}} {OP INCRBY 1} {get 16}
            m:tl:f {{SET KEY 1.5} {OP INCRBYFLOAT 1}} {OP INCRBYFLOAT 2} {get 4.5}
            m:tl:h {{HSET KEY f 1} {OP HINCRBY f 2} {OP HINCRBYFLOAT g 1}} {OP HINCRBY f 5} {hgetall {f 8 g 1}}
            m:tl:s {{SET KEY abcdefgh} {OP APPEND QQ} {OP SETBIT 3 1}} {OP SETRANGE 8 Z} {get qbcdefghZQQ}
            m:tl:k {{SET KEY abc} {OP INCR}} {OP APPEND 1} {get abc1}
            m:tl:n {{SET KEY 10}} {OP INCRBY 1} {get 11}
        }
        set p [mmo_peer -1]
        foreach {k base late want} $cases {
            set i 0
            foreach f $base {
                set fr [mmo_frame $k [list [expr {$t + ($i ? 100 + $i * 100 : 0)}] {*}$f]]
                $p rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
                incr i
            }
            $A pexpireat $k $at
            set fr [mmo_frame $k [list [expr {$t + 100}] {*}$late]]
            $p rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
            assert_equal [list [lindex $want 1] $at] [list [$A {*}[lindex $want 0] $k] [$A pexpiretime $k]]
        }
        $p close
        foreach {k base late want} $cases {
            wait_for_condition 50 100 {[mmo_same [list $A $B $R] $k]} else {
                fail "$k differs: A=[mmo_state $A $k] B=[mmo_state $B $k] R=[mmo_state $R $k]"
            }
        }
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync with merge applies the partial writes of both sides in clock order} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        $A set g:s base
        $B set g:s base
        $A set g:n 10
        $B set g:n 10
        $A hset g:h f 1
        $B hset g:h f 1
        $A set g:x 1
        $B set g:x 1
        $A pfadd g:psrc x
        set hb [$A get g:psrc]
        $A set g:p $hb
        $B set g:p $hb
        after 2
        $A append g:s A1
        $A incrby g:n 5
        $A hincrby g:h f 10
        $A increx g:x BYINT 2 PX 100000000 ENX
        set ta [$A pexpiretime g:x]
        $A pfadd g:p a1
        $A pfadd g:p a2
        after 2
        $B append g:s B1
        $B incrby g:n 100
        $B hincrby g:h f 100
        after 2
        $B increx g:x BYINT 5 PX 200000000 ENX
        $B pfadd g:p b1
        $B pfadd g:p b2
        after 2
        $A append g:s A2
        $A pfadd g:p a3
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} && [$A get g:s] eq [$B get g:s] && [$A get g:n] eq [$B get g:n]
        } else {
            fail "the nodes did not converge: A=[$A get g:s] [$A get g:n] B=[$B get g:s] [$B get g:n]"
        }
        assert_equal baseA1B1A2 [$A get g:s]
        assert_equal 115 [$A get g:n]
        assert_equal 111 [$A hget g:h f]
        assert_equal [$A hget g:h f] [$B hget g:h f]
        assert_equal {8 8} [list [$A get g:x] [$B get g:x]]
        assert_equal [list $ta $ta] [list [$A pexpiretime g:x] [$B pexpiretime g:x]]
        wait_for_condition 50 100 {[$A get g:p] eq [$B get g:p]} else {fail "g:p differs"}
        $A set g:pref $hb
        $A pfadd g:pref a1 a2 a3 b1 b2
        assert_equal [$A get g:pref] [$A get g:p]
    }

    test {MM ops: a full sync with merge counts the partial writes of the peer as changes} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        $A set g2:s base
        wait_for_condition 50 100 {[$B get g2:s] eq {base}} else {fail "the key did not replicate"}
        $A replicaof no one
        $B replicaof no one
        $A append g2:s A1
        after 2
        $B append g2:s B1
        after 2
        $A append g2:s A2
        set changes [status $A mm_merge_replid_changes]
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} && [$A get g2:s] eq [$B get g2:s]
        } else {
            fail "the nodes did not converge: A=[$A get g2:s] B=[$B get g2:s]"
        }
        assert_equal baseA1B1A2 [$A get g2:s]
        assert_morethan [status $A mm_merge_replid_changes] $changes
    }

    test {MM ops: a full sync with merge keeps the peer log of a partial write past the end of the string} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        $A set g3:s ab
        wait_for_condition 50 100 {[$B get g3:s] eq {ab}} else {fail "the key did not replicate"}
        $A replicaof no one
        $B replicaof no one
        $A append g3:s A1
        after 2
        $B setrange g3:s 5 X
        $B setbit g3:s 100 1
        $B append g3:s B1
        after 2
        $A append g3:s A2
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} && [$A get g3:s] eq [$B get g3:s]
        } else {
            fail "the nodes did not converge: A=[$A get g3:s] B=[$B get g3:s]"
        }
        $A set g3:ref ab
        $A append g3:ref A1
        $A setrange g3:ref 5 X
        $A setbit g3:ref 100 1
        $A append g3:ref B1
        $A append g3:ref A2
        assert_equal [$A get g3:ref] [$A get g3:s]
        assert_equal 0 [count_log_message -1 "peer log of partial writes of a key is not valid"]
        assert_equal 0 [count_log_message 0 "peer log of partial writes of a key is not valid"]
    }

    test {MM ops: a full sync with merge keeps the increments and the new slots of BITFIELD writes on both sides} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        $A bitfield g4:b SET u16 #0 1000 SET u16 #1 2000
        wait_for_condition 50 100 {[$B bitfield_ro g4:b GET u16 #1] eq {2000}} else {fail "the key did not replicate"}
        $A replicaof no one
        $B replicaof no one
        $A bitfield g4:b INCRBY u16 #0 5
        after 2
        $B bitfield g4:b INCRBY u16 #0 7 SET u16 #6 66
        $B bitfield g4:b INCRBY u16 #1 3
        after 2
        $A bitfield g4:b SET u16 #8 88
        $A bitfield g4:b INCRBY u16 #0 11
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        set want {1023 2003 66 88}
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} &&
            [$A bitfield_ro g4:b GET u16 #0 GET u16 #1 GET u16 #6 GET u16 #8] eq $want &&
            [$B bitfield_ro g4:b GET u16 #0 GET u16 #1 GET u16 #6 GET u16 #8] eq $want
        } else {
            fail "the nodes did not converge: A=[$A bitfield_ro g4:b GET u16 #0 GET u16 #1 GET u16 #6 GET u16 #8] B=[$B bitfield_ro g4:b GET u16 #0 GET u16 #1 GET u16 #6 GET u16 #8]"
        }
        assert_equal [$A get g4:b] [$B get g4:b]
        assert_equal 18 [$A strlen g4:b]
        assert_equal 0 [count_log_message -1 "peer log of partial writes of a key is not valid"]
        assert_equal 0 [count_log_message 0 "peer log of partial writes of a key is not valid"]
    }

    test {MM ops: a full sync with merge keeps the field TTL writes of both sides and the partial writes of the fields in clock order} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        set far [expr {[clock milliseconds] + 1000000}]
        set far2 [expr {$far + 1000}]
        if {[status $A master_link_status] ne {up}} {
            $A replicaof add [srv 0 host] [srv 0 port]
            $B replicaof add [srv -1 host] [srv -1 port]
            wait_for_condition 100 100 {[status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}} else {fail "no link"}
        }
        $A hset g5:h f 1 g 1 k 1
        wait_for_condition 50 100 {[$B hget g5:h k] eq {1}} else {fail "the key did not replicate"}
        $A replicaof no one
        $B replicaof no one
        $A hincrby g5:h f 5
        after 2
        $B hpexpireat g5:h $far FIELDS 1 f
        $B hincrby g5:h g 2
        after 2
        $A hpexpireat g5:h $far2 FIELDS 1 g
        $A hincrby g5:h f 1
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        set want [list [list f 7 $far g 3 $far2 k 1 -1] -1]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} &&
            [mmo_fields $A g5:h] eq $want && [mmo_fields $B g5:h] eq $want
        } else {
            fail "the nodes did not converge: A=[mmo_fields $A g5:h] B=[mmo_fields $B g5:h]"
        }
    }

    test {MM ops: a full sync with merge gives no TTL to a field that a newer partial write made after a field TTL write that found no field} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        set far [expr {[clock milliseconds] + 1000000}]
        if {[status $A master_link_status] ne {up}} {
            $A replicaof add [srv 0 host] [srv 0 port]
            $B replicaof add [srv -1 host] [srv -1 port]
            wait_for_condition 100 100 {[status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}} else {fail "no link"}
        }
        $A hset g6:h g 1
        wait_for_condition 50 100 {[$B hget g6:h g] eq {1}} else {fail "the key did not replicate"}
        $A replicaof no one
        $B replicaof no one
        set t [expr {[clock microseconds] - 1000000}]
        set p [mmo_peer -1]
        set fr [mmo_frame g6:h [list $t HPEXPIREAT KEY $far FIELDS 1 f]]
        $p rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
        $p close
        $B hincrby g6:h f 5
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        set want [list [list f 5 -1 g 1 -1] -1]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} &&
            [mmo_fields $A g6:h] eq $want && [mmo_fields $B g6:h] eq $want
        } else {
            fail "the nodes did not converge: A=[mmo_fields $A g6:h] B=[mmo_fields $B g6:h]"
        }
    }

    test {MM ops: a full sync with merge gives the TTL of a field TTL write that found no field to the field of the peer with an older value} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        set far [expr {[clock milliseconds] + 1000000}]
        if {[status $A master_link_status] ne {up}} {
            $A replicaof add [srv 0 host] [srv 0 port]
            $B replicaof add [srv -1 host] [srv -1 port]
            wait_for_condition 100 100 {[status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}} else {fail "no link"}
        }
        $A hset g7:h g 1
        wait_for_condition 50 100 {[$B hget g7:h g] eq {1}} else {fail "the key did not replicate"}
        $A replicaof no one
        $B replicaof no one
        $B hset g7:h f 1
        set t [expr {[clock microseconds] + 1000000}]
        set p [mmo_peer -1]
        set fr [mmo_frame g7:h [list $t HPEXPIREAT KEY $far FIELDS 1 f]]
        $p rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
        $p close
        assert_equal [list [list g 1 -1] -1] [mmo_fields $A g7:h]
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        set want [list [list f 1 $far g 1 -1] -1]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} &&
            [mmo_fields $A g7:h] eq $want && [mmo_fields $B g7:h] eq $want
        } else {
            fail "the nodes did not converge: A=[mmo_fields $A g7:h] B=[mmo_fields $B g7:h]"
        }
    }

    test {MM ops: a full sync with merge keeps the field TTL registers of a key that only the peer has} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        set t [expr {[clock microseconds] - 5000000}]
        set m [expr {$t + 1000}]
        set far [expr {[clock milliseconds] + 1000000}]
        set far2 [expr {$far + 1000}]
        if {[status $A master_link_status] ne {up}} {
            $A replicaof add [srv 0 host] [srv 0 port]
            $B replicaof add [srv -1 host] [srv -1 port]
            wait_for_condition 100 100 {[status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}} else {fail "no link"}
        }
        $A replicaof no one
        $B replicaof no one
        set peer [mmo_peer 0]
        mmo_apply $peer g8:h [list "$t HSETEX KEY PXAT $far FIELDS 2 f 1 g 1" "$m HPERSIST KEY FIELDS 1 f"]
        mmo_apply $peer g8:d [list "$t HSET KEY f 1" "[expr {$t + 100}] DEL KEY" "$m HPEXPIREAT KEY $far FIELDS 1 f"]
        $A set g8:a 1
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} && [$B get g8:a] eq {1}
        } else {
            fail "the nodes did not sync"
        }
        mmo_apply $peer g8:h [list "[expr {$t + 100}] HSETEX KEY PXAT $far2 FIELDS 1 f 9"]
        mmo_apply $peer g8:d [list "[expr {$t + 200}] OP HINCRBY f 5"]
        $peer close
        foreach {k want} [list g8:h [list [list f 9 -1 g 1 $far] -1] g8:d [list [list f 5 $far] -1]] {
            wait_for_condition 50 100 {[mmo_fields $A $k] eq $want && [mmo_fields $B $k] eq $want} else {
                fail "$k: A=[mmo_fields $A $k] B=[mmo_fields $B $k], want $want"
            }
        }
    }
}
}

# The TTL of keys whose values have only partial writes at the merge: the undo of the log leaves no value, and the runs of
# the log make the key again. P merges from S first, then S merges from P, so each side is one time the side without the
# writes.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    proc mmo_merge_from {r host port peer id} {
        $peer set g:nk:end $id
        $r replicaof add $host $port
        wait_for_condition 100 100 {[$r get g:nk:end] eq $id && [status $r mm_merge_in_progress] == 0} else {fail "no merge"}
        $r replicaof remove $host $port
    }

    test {MM ops: a merge keeps the TTL of a key that became empty or that an eviction removed, and that a partial write made again} {
        set S [srv -1 client]
        set P [srv 0 client]
        set at [expr {[clock milliseconds] + 600000}]
        $S zadd g:nk:z 1 b
        $S hset g:nk:h b 1
        $S zadd g:nk:del 1 b
        $S zadd g:nk:persist 1 b
        $S incr g:nk:s
        $S hincrby g:nk:e a 1
        foreach k {z h del persist s e} {$S pexpireat g:nk:$k $at}
        $S persist g:nk:persist
        $S zrem g:nk:z b
        $S hdel g:nk:h b
        $S zrem g:nk:persist b
        $S del g:nk:del
        foreach k {s e} {$S eval {server.set_repl(server.REPL_NONE); return server.call('del', KEYS[1])} 1 g:nk:$k}
        $S zincrby g:nk:z 2 a
        $S hincrby g:nk:h a 2
        $S zincrby g:nk:del 2 a
        $S zincrby g:nk:persist 2 a
        $S incrby g:nk:s 2
        $S hincrby g:nk:e a 2
        set want [list z $at h $at del -1 persist -1 s $at e $at]
        set ttls {{r} {set o {}; foreach k {z h del persist s e} {lappend o $k [$r pexpiretime g:nk:$k]}; set o}}
        assert_equal $want [apply $ttls $S]
        mmo_merge_from $P [srv -1 host] [srv -1 port] $S empty-p
        assert_equal $want [apply $ttls $P]
        mmo_merge_from $S [srv 0 host] [srv 0 port] $P empty-s
        assert_equal $want [apply $ttls $S]
        assert_equal {{a 2} {a 2} 2 {a 2}} [list [$S zrange g:nk:z 0 -1 withscores] [$S hgetall g:nk:h] [$S get g:nk:s] [$S hgetall g:nk:e]]
    }

    test {MM ops: a merge takes the TTL of a peer key that has only partial writes when this node has a newer element} {
        set S [srv -1 client]
        set P [srv 0 client]
        set at [expr {[clock milliseconds] + 600000}]
        $S zincrby g:nk:pz 2 a
        $S hincrby g:nk:ph a 2
        $S hincrby g:nk:pe a 1
        foreach k {pz ph pe} {$S pexpireat g:nk:$k $at}
        $S eval {server.set_repl(server.REPL_NONE); return server.call('del', KEYS[1])} 1 g:nk:pe
        $S hincrby g:nk:pe a 2
        $P zadd g:nk:pz 3 c
        $P hset g:nk:ph c 3
        $P hset g:nk:pe c 3
        mmo_merge_from $P [srv -1 host] [srv -1 port] $S only-p
        foreach k {pz ph pe} {assert_equal [list $k $at] [list $k [$P pexpiretime g:nk:$k]]}
        mmo_merge_from $S [srv 0 host] [srv 0 port] $P only-s
        foreach k {pz ph pe} {
            assert_equal [list $k $at] [list $k [$S pexpiretime g:nk:$k]]
            assert_equal [mmo_state $S g:nk:$k] [mmo_state $P g:nk:$k]
        }
        assert_equal {a 2 c 3} [$P zrange g:nk:pz 0 -1 withscores]
        assert_equal {a 2 c 3} [lsort -stride 2 [$P hgetall g:nk:ph]]
    }
}
}

# A gets frames with C as its primary (a node with a primary sets a TTL that is before the clock of the write, and does
# not delete the key; the link to C does not come up, C needs a password), B gets other frames, then a full sync with
# merge between A and B.
start_server {tags {"repl external:skip"} overrides {save {} requirepass c-only}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync with merge runs the partial writes of both sides that are older than a TTL write with the TTL of the clock order} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        $A replicaof add [srv -2 host] [srv -2 port]
        $A debug mm-gc-pause 1
        $B debug mm-gc-pause 1
        set pa [mmo_peer -1]
        set pb [mmo_peer 0]
        set t [expr {[clock microseconds] + 670000000}]
        set at [expr {[clock milliseconds] + 600000}]
        set far [expr {$t / 1000 + 1000000}]
        set old [expr {$t / 1000 + 50}]
        set m [expr {$t + 1000000}]
        set o [format "7%039d" [incr ::mmo_ocount]]
        set sides [list \
            g:tw:c [list "$t @$o SET KEY 10"] [list "[expr {$t + 100}] OP INCRBY 1" "$m PEXPIREAT KEY $at"] [list "[expr {$t + 200}] OP INCRBY 2"] \
            g:tw:h [list "$t @$o HSET KEY f 1"] [list "[expr {$t + 100}] OP HINCRBY f 1" "$m PEXPIREAT KEY $at"] [list "[expr {$t + 200}] OP HINCRBY f 2"] \
            g:tw:e [list "$t @$o SET KEY 10 PXAT $old"] [list "[expr {$t + 100}] OP INCRBY 1" "[expr {$t + 100000}] OP INCRBY 5" "$m PEXPIREAT KEY $far"] [list "[expr {$t + 200}] OP INCRBY 2"] \
            g:tw:x [list "$t @$o SET KEY 10"] [list "[expr {$t + 100}] OP INCRBY 1" "$m PEXPIREAT KEY $at"] [list "[expr {$m + 100}] OP INCRBY 2" "[expr {$m + 200}] OP INCRBY 3"] \
        ]
        foreach {k base fa fb} $sides {
            mmo_apply $pa $k $base
            mmo_apply $pb $k $base
            mmo_apply $pa $k $fa
            mmo_apply $pb $k $fb
        }
        $pa close
        $pb close
        foreach {k base fa fb} $sides {
            assert_equal [list 1 1] [list [$A exists $k] [$B exists $k]]
        }
        $A replicaof remove [srv -2 host] [srv -2 port]
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $A connected_masters] == 1 && [status $B connected_masters] == 1} else {fail "no links"}
        foreach k {g:tw:c g:tw:h g:tw:e g:tw:x} {
            wait_for_condition 50 100 {[mmo_state $A $k] eq [mmo_state $B $k]} else {
                fail "$k differs: A=[mmo_state $A $k] B=[mmo_state $B $k]"
            }
        }
        assert_equal [list 13 $at] [list [$A get g:tw:c] [$A pexpiretime g:tw:c]]
        assert_equal [list 4 $at] [list [$A hget g:tw:h f] [$A pexpiretime g:tw:h]]
        assert_equal [list 5 $far] [list [$A get g:tw:e] [$A pexpiretime g:tw:e]]
        assert_equal [list 5 -1] [list [$A get g:tw:x] [$A pexpiretime g:tw:x]]
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync with merge undoes a peer range write that ran before an older write that made the string longer} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        $A debug mm-gc-pause 1
        $B debug mm-gc-pause 1
        set t [expr {[clock microseconds] + 1000000}]
        set pa [mmo_peer -1]
        set pb [mmo_peer 0]
        set rid $::mmo_rid
        mmo_apply $pa g5:s [list "$t SET KEY abcdefgh"]
        set ::mmo_rid $rid
        mmo_apply $pb g5:s [list "$t SET KEY abcdefgh"]
        mmo_apply $pa g5:s [list "[expr {$t + 200}] OP SETBIT 79 1" "[expr {$t + 250}] OP BITFIELD OVERFLOW FAIL INCRBY u16 64 65000"]
        set cm [status $B mm_ops_commuted]
        mmo_apply $pb g5:s [list "[expr {$t + 300}] OP SETRANGE 6 xyz" "[expr {$t + 200}] OP SETBIT 79 1"]
        assert_equal [expr {$cm + 1}] [status $B mm_ops_commuted]
        $pa close
        $pb close
        $B debug mm-ops-gc [expr {$t + 220}]
        assert_equal 1 [status $B mm_ops_entries]
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "no link"}
        wait_for_condition 50 100 {[status $A mm_merge_in_progress] == 0} else {fail "the merge does not end"}
        assert_equal abcdefxyz [$A getrange g5:s 0 8]
        assert_equal {233} [$A bitfield_ro g5:s GET u8 72]
        assert_equal 10 [$A strlen g5:s]
        assert_equal 0 [count_log_message -1 "peer log of partial writes of a key is not valid"]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync with merge undoes a peer APPEND that went in after an older APPEND} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        $A debug mm-gc-pause 1
        $B debug mm-gc-pause 1
        set t [expr {[clock microseconds] + 1000000}]
        set pa [mmo_peer -1]
        set pb [mmo_peer 0]
        set rid $::mmo_rid
        mmo_apply $pa g6:s [list "$t SET KEY base"]
        set ::mmo_rid $rid
        mmo_apply $pb g6:s [list "$t SET KEY base"]
        mmo_apply $pa g6:s [list "[expr {$t + 200}] OP APPEND q" "[expr {$t + 250}] OP APPEND M"]
        set cm [status $B mm_ops_commuted]
        mmo_apply $pb g6:s [list "[expr {$t + 300}] OP APPEND yz" "[expr {$t + 200}] OP APPEND q"]
        assert_equal [expr {$cm + 1}] [status $B mm_ops_commuted]
        assert_equal baseqyz [$B get g6:s]
        $pa close
        $pb close
        $B debug mm-ops-gc [expr {$t + 220}]
        assert_equal 1 [status $B mm_ops_entries]
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "no link"}
        wait_for_condition 50 100 {[status $A mm_merge_in_progress] == 0} else {fail "the merge does not end"}
        assert_equal baseqMyz [$A get g6:s]
        assert_equal 0 [count_log_message -1 "peer log of partial writes of a key is not valid"]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync with merge undoes a peer entry that expired the key and keeps the newer element writes of the peer} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        $A debug mm-gc-pause 1
        $B debug mm-gc-pause 1
        set t [expr {[clock microseconds] + 70000000}]
        set o [format "7%039d" [incr ::mmo_ocount]]
        set w "[expr {$t + 10}] @$o PEXPIREAT KEY [expr {$t / 1000 + 50}]"
        set cases [list \
            g7:h [list "$t @$o HSET KEY f 1" $w] [list "[expr {$t + 200000}] OP HINCRBYFLOAT f 0.5" "[expr {$t + 300000}] HSET KEY h 1"] \
                [list "[expr {$t + 100000}] OP HINCRBY g 2"] {hash {f 0.5 g 2 h 1}} \
            g7:hd [list "$t @$o HSET KEY f 1 h 9" $w] [list "[expr {$t + 200000}] OP HINCRBYFLOAT f 0.5" "[expr {$t + 300000}] HDEL KEY h"] \
                [list "[expr {$t + 100000}] OP HINCRBY g 2"] {hash {f 0.5 g 2}} \
            g7:z [list "$t @$o ZADD KEY 1 a" $w] [list "[expr {$t + 200000}] OP ZINCRBY 2 b" "[expr {$t + 300000}] ZADD KEY 1 c"] \
                [list "[expr {$t + 100000}] OP ZINCRBY 5 a"] {zset {c 1 b 2 a 5}} \
        ]
        set pa [mmo_peer -1]
        set pb [mmo_peer 0]
        foreach {k base fb fa want} $cases {
            set rid $::mmo_rid
            mmo_apply $pa $k $base
            set ::mmo_rid $rid
            mmo_apply $pb $k $base
            mmo_apply $pb $k $fb
            mmo_apply $pa $k $fa
        }
        $pa close
        $pb close
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "no link"}
        wait_for_condition 50 100 {[status $A mm_merge_in_progress] == 0} else {fail "the merge does not end"}
        foreach {k base fb fa want} $cases {
            assert_equal [list {*}$want -1] [mmo_value $A $k]
        }
        assert_equal OK [$A debug mm-ops-check]
        assert_equal 0 [count_log_message -1 "peer log of partial writes of a key is not valid"]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync with merge undoes a peer hash field entry whose field TTL was over at its clock and keeps the old value and TTL} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A select 9
        $B select 9
        $A debug mm-gc-pause 1
        $B debug mm-gc-pause 1
        set t [expr {[clock microseconds] + 80000000}]
        set x [expr {($t + 3000000) / 1000}]
        set cases [list \
            g8:fe [list "$t HSET KEY f 1 g 1" "[expr {$t + 100}] HSETEX KEY PXAT $x FIELDS 1 f 1"] \
                [list "[expr {$t + 5000000}] OP HINCRBY f 5"] [list "[expr {$t + 2000000}] OP HINCRBY f 2"] [list {f 5 -1 g 1 -1} -1] \
            g8:ff [list "$t HSET KEY g 1" "[expr {$t + 100}] HSETEX KEY PXAT $x FIELDS 1 f 1.5"] \
                [list "[expr {$t + 5000000}] OP HINCRBYFLOAT f 0.5"] [list "[expr {$t + 2000000}] OP HINCRBYFLOAT f 2"] [list {f 0.5 -1 g 1 -1} -1] \
            g8:fm [list "$t HSET KEY g 1" "[expr {$t + 100}] HSETEX KEY PXAT $x FIELDS 1 f 1"] \
                [list "[expr {$t + 5000000}] OP HINCRBY f 5" "[expr {$t + 6000000}] OP HINCRBY f 7"] \
                [list "[expr {$t + 1000000}] OP HINCRBY f 2" "[expr {$t + 2000000}] OP HINCRBY f 3"] [list {f 12 -1 g 1 -1} -1] \
        ]
        set pa [mmo_peer -1]
        set pb [mmo_peer 0]
        foreach {k base fb fa want} $cases {
            set rid $::mmo_rid
            mmo_apply $pa $k $base
            set ::mmo_rid $rid
            mmo_apply $pb $k $base
            mmo_apply $pb $k $fb
            mmo_apply $pa $k $fa
            mmo_apply $pb $k:r $base
            mmo_apply $pb $k:r $fb
            mmo_apply $pb $k:r $fa
            assert_equal $want [mmo_fields $B $k:r]
        }
        $pa close
        $pb close
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "no link"}
        wait_for_condition 50 100 {[status $A mm_merge_in_progress] == 0} else {fail "the merge does not end"}
        foreach {k base fb fa want} $cases {
            assert_equal $want [mmo_fields $A $k]
            assert_equal $want [mmo_fields $A $k:r]
        }
        assert_equal OK [$A debug mm-ops-check]
        assert_equal 0 [count_log_message -1 "peer log of partial writes of a key is not valid"]
    }
}
}

source tests/support/aofmanifest.tcl

proc mmo_bstr {s} {
    return "[binary format I [string length $s]]$s"
}

# An encoded log of one APPEND entry of a string key: version, clock, flags (CHANGED 1, EXISTED 4, DELTA 64), undo bytes.
proc mmo_enc_append {version ts key flags} {
    set e [binary format W $ts][mmo_bstr "$::mmo_origin:0"][binary format c 0][binary format I -1]
    append e [binary format I 3][mmo_bstr APPEND][mmo_bstr $key][mmo_bstr a]
    append e [binary format c $flags][binary format W 4][binary format W 4][binary format W 1][mmo_bstr ""][binary format I -1][binary format W -1]
    return "[binary format c $version][binary format I 1]$e"
}

set server_path [tmpdir server.mmops.aof]
set aof_dirpath "$server_path/appendonlydir"
set aof_file "$aof_dirpath/appendonly.aof.1$::incr_aof_suffix$::aof_format_suffix"
set aof_manifest_file "$aof_dirpath/appendonly.aof$::manifest_suffix"
set ::mmo_v1_ts [expr {[clock microseconds] + 1000000000}]
create_aof $aof_dirpath $aof_file {
    fconfigure $fp -translation binary
    append_to_aof [formatCommand select 9]
    append_to_aof [formatCommand set o:v1 basea]
    append_to_aof [formatCommand mvccstate OPS "[binary format W 9]o:v1" [mmo_enc_append 1 $::mmo_v1_ts o:v1 5]]
    append_to_aof [formatCommand set o:bad basea]
    append_to_aof [formatCommand mvccstate OPS "[binary format W 9]o:bad" [mmo_enc_append 2 $::mmo_v1_ts o:bad 69]]
}
create_aof_manifest $aof_dirpath $aof_manifest_file {
    append_to_manifest "file appendonly.aof.1.incr.aof seq 1 type i\n"
}

start_server [list tags {"repl external:skip"} overrides [list propagation-error-behavior ignore appendonly yes appenddirname appendonlydir appendfilename appendonly.aof auto-aof-rewrite-percentage 0 active-replica yes multi-master yes replica-read-only no dir $server_path] keep_persistence true] {
    test {MM ops: a log of the first encoding version loads, and a counter undo record on another command does not} {
        r select 9
        r debug mm-gc-pause 1
        assert_equal 1 [status r mm_ops_entries]
        set peer [mmo_peer 0]
        mmo_apply $peer o:v1 [list "[expr {$::mmo_v1_ts - 1}] OP APPEND _"]
        assert_equal base_a [r get o:v1]
        $peer close
    }
}

# An encoded PFADD entry: flags CHANGED 1, EXISTED 4, FULL 8, HLLRUN 128 (an entry of a run of HyperLogLog writes
# without a value), the undo bytes ({} for none).
proc mmo_enc_pf {ts key elem flags bytes} {
    set e [binary format W $ts][mmo_bstr "$::mmo_origin:0"][binary format c 0][binary format I -1]
    append e [binary format I 3][mmo_bstr PFADD][mmo_bstr $key][mmo_bstr $elem]
    append e [binary format c $flags][binary format W 0][binary format W 0][binary format W 0]
    if {$bytes eq {}} {
        append e [binary format I -1]
    } else {
        append e [mmo_bstr $bytes]
    }
    append e [binary format I -1][binary format W -1]
    return $e
}

proc mmo_enc_list {version entries} {
    return "[binary format c $version][binary format I [llength $entries]][join $entries {}]"
}

set server_path [tmpdir server.mmops.hll.aof]
set aof_dirpath "$server_path/appendonlydir"
set aof_file "$aof_dirpath/appendonly.aof.1$::incr_aof_suffix$::aof_format_suffix"
set aof_manifest_file "$aof_dirpath/appendonly.aof$::manifest_suffix"
set ::mmo_h_ts [expr {[clock microseconds] + 1000000000}]
create_aof $aof_dirpath $aof_file {
    fconfigure $fp -translation binary
    set t $::mmo_h_ts
    append_to_aof [formatCommand select 9]
    foreach key {o:h3 o:h2 o:h3first o:hput} { append_to_aof [formatCommand set $key v] }
    append_to_aof [formatCommand mvccstate OPS "[binary format W 9]o:h3" [mmo_enc_list 3 [list [mmo_enc_pf $t o:h3 a 13 x] [mmo_enc_pf [expr {$t + 1}] o:h3 b 133 {}]]]]
    append_to_aof [formatCommand mvccstate OPSPUT "[binary format W 9]o:h3" [mmo_enc_list 3 [list [mmo_enc_pf [expr {$t + 2}] o:h3 c 133 {}]]]]
    append_to_aof [formatCommand mvccstate OPS "[binary format W 9]o:h2" [mmo_enc_list 2 [list [mmo_enc_pf $t o:h2 a 13 x] [mmo_enc_pf [expr {$t + 1}] o:h2 b 133 {}]]]]
    append_to_aof [formatCommand mvccstate OPS "[binary format W 9]o:h3first" [mmo_enc_list 3 [list [mmo_enc_pf $t o:h3first a 133 {}]]]]
    append_to_aof [formatCommand mvccstate OPS "[binary format W 9]o:hput" [mmo_enc_list 3 [list [mmo_enc_pf $t o:hput a 13 x] [mmo_enc_pf [expr {$t + 1}] o:hput b 133 {}]]]]
    append_to_aof [formatCommand mvccstate OPSPUT "[binary format W 9]o:hput" [mmo_enc_list 3 [list [mmo_enc_pf [expr {$t - 1}] o:hput c 133 {}]]]]
}
create_aof_manifest $aof_dirpath $aof_manifest_file {
    append_to_manifest "file appendonly.aof.1.incr.aof seq 1 type i\n"
}

start_server [list tags {"repl external:skip"} overrides [list propagation-error-behavior ignore appendonly yes appenddirname appendonlydir appendfilename appendonly.aof auto-aof-rewrite-percentage 0 active-replica yes multi-master yes replica-read-only no dir $server_path] keep_persistence true] {
    test {MM ops: an entry of a run of HyperLogLog writes without a value loads only in the third encoding version and after another entry of a run} {
        r select 9
        r debug mm-gc-pause 1
        assert_equal 3 [status r mm_ops_entries]
        assert_equal 1 [status r mm_ops_keys]
    }
}

# An encoded SETRANGE entry (flags CHANGED 1, EXISTED 4) with its undo range: the old length, the offset of the range,
# the undo bytes.
proc mmo_enc_range {ts key old_len off bytes} {
    set e [binary format W $ts][mmo_bstr "$::mmo_origin:0"][binary format c 0][binary format I -1]
    append e [binary format I 4][mmo_bstr SETRANGE][mmo_bstr $key][mmo_bstr 9][mmo_bstr x]
    append e [binary format c 5][binary format W $old_len][binary format W $off][binary format W 1][mmo_bstr $bytes]
    append e [binary format I -1][binary format W -1]
    return $e
}

set server_path [tmpdir server.mmops.range.aof]
set aof_dirpath "$server_path/appendonlydir"
set aof_file "$aof_dirpath/appendonly.aof.1$::incr_aof_suffix$::aof_format_suffix"
set aof_manifest_file "$aof_dirpath/appendonly.aof$::manifest_suffix"
set ::mmo_r_ts [expr {[clock microseconds] + 1000000000}]
create_aof $aof_dirpath $aof_file {
    fconfigure $fp -translation binary
    set t $::mmo_r_ts
    append_to_aof [formatCommand select 9]
    append_to_aof [formatCommand set o:rpast "abcd\x00\x00\x00\x00\x00x"]
    append_to_aof [formatCommand mvccstate OPS "[binary format W 9]o:rpast" [mmo_enc_list 2 [list [mmo_enc_range $t o:rpast 4 9 {}]]]]
    append_to_aof [formatCommand set o:rwrap abcd]
    append_to_aof [formatCommand mvccstate OPS "[binary format W 9]o:rwrap" [mmo_enc_list 2 [list [mmo_enc_range $t o:rwrap 4 -1 z]]]]
    append_to_aof [formatCommand set o:rlong abcd]
    append_to_aof [formatCommand mvccstate OPS "[binary format W 9]o:rlong" [mmo_enc_list 2 [list [mmo_enc_range $t o:rlong 4 3 zz]]]]
}
create_aof_manifest $aof_dirpath $aof_manifest_file {
    append_to_manifest "file appendonly.aof.1.incr.aof seq 1 type i\n"
}

start_server [list tags {"repl external:skip"} overrides [list propagation-error-behavior ignore appendonly yes appenddirname appendonlydir appendfilename appendonly.aof auto-aof-rewrite-percentage 0 active-replica yes multi-master yes replica-read-only no dir $server_path] keep_persistence true] {
    test {MM ops: an entry past the end of the old value loads without undo bytes, and undo bytes out of the old value do not load} {
        r select 9
        r debug mm-gc-pause 1
        assert_equal 1 [status r mm_ops_entries]
        assert_equal 1 [status r mm_ops_keys]
        set peer [mmo_peer 0]
        mmo_apply $peer o:rpast [list "[expr {$::mmo_r_ts - 1}] OP APPEND _"]
        assert_equal "abcd_\x00\x00\x00\x00x" [r get o:rpast]
        $peer close
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9
    r debug mm-gc-pause 1

    test {MM ops: an entry of the log is small: the key and the tie-break are not in each entry, a counter write has no arguments} {
        set n 20000
        set long [string repeat k 200]
        set rd [valkey_deferring_client]
        $rd select 9
        $rd read
        set jemalloc [string match jemalloc* [s mem_allocator]]
        foreach {cmd key args max} [list INCR o:mc$long {} 73 HINCRBY o:mh$long {f 3} 100 INCRBYFLOAT o:mf$long {1.5} 94 APPEND o:ma$long {x} 133] {
            for {set i 0} {$i < 1000} {incr i} { $rd $cmd $key {*}$args }
            for {set i 0} {$i < 1000} {incr i} { $rd read }
            set m0 [r debug mm-ops-bytes $key]
            set e0 [status r mm_ops_entries]
            for {set b 0} {$b < $n} {incr b 1000} {
                for {set i 0} {$i < 1000} {incr i} { $rd $cmd $key {*}$args }
                for {set i 0} {$i < 1000} {incr i} { $rd read }
            }
            assert_equal $n [expr {[status r mm_ops_entries] - $e0}]
            set per [expr {double([r debug mm-ops-bytes $key] - $m0) / $n}]
            if {$jemalloc && $per > $max} {
                fail "$cmd: $per bytes for each entry, more than $max"
            }
        }
        $rd close
        set n [expr {$n + 1000}]
        assert_equal $n [r get o:mc$long]
        assert_equal [expr {$n * 3}] [r hget o:mh$long f]
        assert_equal [expr {$n * 3 / 2}] [r get o:mf$long]
        set entries [status r mm_ops_entries]
        r debug reload
        assert_equal $entries [status r mm_ops_entries]
        set peer [mmo_peer 0]
        set t [expr {[clock microseconds] - 1000000}]
        mmo_apply $peer o:mc$long [list "$t OP INCRBY 5" "[expr {$t + 1}] OP DECR"]
        mmo_apply $peer o:mf$long [list "$t OP INCRBYFLOAT 2"]
        assert_equal [expr {$n + 4}] [r get o:mc$long]
        assert_equal [expr {$n * 3 / 2 + 2}] [r get o:mf$long]
        assert_equal OK [r debug mm-digest-check]
        $peer close
    }
}

proc mmo_fold {peer key ts tb value {ttl 0}} {
    set args {}
    if {$value ne {}} {
        r set o:fold:tmp $value
        set args [list $ttl [r dump o:fold:tmp]]
        r del o:fold:tmp
    }
    mm_peer_rreplay $peer $::mmo_origin 9 [incr ::mmo_rid] [expr {[clock microseconds] + 60000000}] MMFOLD $key $ts $tb {*}$args
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no appendonly yes appendfsync always}} {
    r select 9
    r debug mm-gc-pause 1
    set peer [mmo_peer 0]

    test {MM ops: above multi-master-ops-max-entries the log of the largest key folds into a write of the full key at the clock of its newest entry} {
        assert_error {*only a payload of an RREPLAY frame*} {r mmfold o:x 1 ~a}
        set t [expr {[clock microseconds] - 5000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 30} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP APPEND [expr {$i % 10}]"
        }
        mmo_apply $peer o:f $frames
        mmo_apply $peer o:g [list "$t SET KEY g" "[expr {$t + 10}] OP APPEND 1" "[expr {$t + 20}] OP APPEND 2"]
        set want [r get o:f]
        set folds [status r mm_ops_folds]
        set repl [attach_to_replication_stream]
        r config set multi-master-ops-max-entries 20
        wait_for_condition 50 100 {
            [status r mm_ops_folds] == $folds + 1
        } else {
            fail "no fold"
        }
        r config set multi-master-ops-max-entries 10000000
        r set o:fold:end 1
        set fold {}
        while 1 {
            set cmd [read_from_replication_stream $repl]
            if {$cmd eq {}} {fail "no end frame in the replication stream"}
            if {[string tolower [lindex $cmd 0]] ne {rreplay}} continue
            if {[lindex $cmd 5] eq {MMFOLD}} {set fold $cmd}
            if {[lrange $cmd 5 end] eq {set o:fold:end 1}} break
        }
        close_replication_stream $repl
        assert_equal [list MMFOLD o:f [expr {$t + 300}] "~[status r mm_origin_id]" 0] [lrange $fold 5 9]
        assert_equal 2 [status r mm_ops_entries]
        assert_equal 30 [status r mm_ops_folded]
        assert_equal $want [r get o:f]
        set lost [status r mm_ops_lost]
        mmo_apply $peer o:f [list "[expr {$t + 55}] OP APPEND _" "[expr {$t + 300}] @$::mmo_origin2 OP APPEND _"]
        assert_equal [expr {$lost + 2}] [status r mm_ops_lost]
        assert_equal $want [r get o:f]
        mmo_apply $peer o:f [list "[expr {$t + 301}] OP APPEND +"]
        assert_equal $want+ [r get o:f]
        r debug loadaof
        r select 9
        assert_equal $want+ [r get o:f]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: MMFOLD of a peer replaces the older entries with its value and applies the newer entries again} {
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:fp [list "$t SET KEY b" "[expr {$t + 10}] OP APPEND 1" "[expr {$t + 20}] OP APPEND 2" "[expr {$t + 30}] OP APPEND 3" "[expr {$t + 40}] OP APPEND 4"]
        assert_equal b1234 [r get o:fp]
        set ttl [expr {[clock milliseconds] + 1000000}]
        mmo_fold $peer o:fp [expr {$t + 25}] ~$::mmo_origin b2 $ttl
        assert_equal b234 [r get o:fp]
        assert_equal $ttl [r pexpiretime o:fp]
        set lost [status r mm_ops_lost]
        mmo_apply $peer o:fp [list "[expr {$t + 15}] OP APPEND _" "[expr {$t + 35}] OP APPEND 5"]
        assert_equal [expr {$lost + 1}] [status r mm_ops_lost]
        assert_equal b2354 [r get o:fp]
        mmo_fold $peer o:fp [expr {$t + 5}] ~$::mmo_origin old
        assert_equal b2354 [r get o:fp]
        mmo_fold $peer o:fpd [expr {$t + 5}] ~$::mmo_origin {}
        assert_equal 0 [r exists o:fpd]
        r debug loadaof
        r select 9
        assert_equal b2354 [r get o:fp]
        assert_equal $ttl [r pexpiretime o:fp]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: two folds with the same clock of two nodes converge in both orders} {
        set t [expr {[clock microseconds] + 5000000}]
        foreach {key first second} {o:f2a a b o:f2b b a} {
            mmo_apply $peer $key [list "$t SET KEY base" "[expr {$t + 10}] OP APPEND x" "[expr {$t + 30}] OP APPEND y"]
            mmo_fold $peer $key [expr {$t + 10}] ~$first $first
            mmo_fold $peer $key [expr {$t + 10}] ~$second $second
        }
        assert_equal by [r get o:f2a]
        assert_equal by [r get o:f2b]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: above multi-master-ops-key-max-entries the log of a key folds its older entries and keeps the newest half} {
        set t [expr {[clock microseconds] - 5000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 30} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP APPEND [expr {$i % 10}]"
        }
        set extra "[expr {$t + 210}] @$::mmo_origin2 OP APPEND Q"
        mmo_apply $peer o:kf-seq [concat $frames [list $extra]]
        mmo_apply $peer o:kf $frames
        set base [status r mm_ops_entries]
        set folds [status r mm_ops_key_folds]
        set gfolds [status r mm_ops_folds]
        set repl [attach_to_replication_stream]
        r config set multi-master-ops-key-max-entries 20
        mmo_apply $peer o:kf [list $extra]
        wait_for_condition 50 100 {
            [status r mm_ops_key_folds] == $folds + 1
        } else {
            fail "no fold"
        }
        r config set multi-master-ops-key-max-entries 100000
        r set o:fold:end 1
        set fold {}
        while 1 {
            set cmd [read_from_replication_stream $repl]
            if {$cmd eq {}} {fail "no end frame in the replication stream"}
            if {[string tolower [lindex $cmd 0]] ne {rreplay}} continue
            if {[lindex $cmd 5] eq {MMFOLD}} {set fold $cmd}
            if {[lrange $cmd 5 end] eq {set o:fold:end 1}} break
        }
        close_replication_stream $repl
        assert_equal [list MMFOLD o:kf [expr {$t + 210}] "~[status r mm_origin_id]"] [lrange $fold 5 8]
        assert_equal [expr {$base + 1 - 22}] [status r mm_ops_entries]
        assert_equal $gfolds [status r mm_ops_folds]
        assert_equal [r get o:kf-seq] [r get o:kf]
        set lost [status r mm_ops_lost]
        mmo_apply $peer o:kf [list "[expr {$t + 205}] OP APPEND _" "[expr {$t + 215}] OP APPEND +"]
        mmo_apply $peer o:kf-seq [list "[expr {$t + 215}] OP APPEND +"]
        assert_equal [expr {$lost + 1}] [status r mm_ops_lost]
        assert_equal [r get o:kf-seq] [r get o:kf]
        r debug loadaof
        r select 9
        assert_equal [r get o:kf-seq] [r get o:kf]
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
        r del o:kf o:kf-seq
    }

    test {MM ops: the fold of a long log in the cron runs each newer INCREX at its clock, so a TTL before now does not delete the key} {
        set t [expr {[clock microseconds] - 5000000}]
        set at [expr {$t / 1000 + 1000}]
        set kfs [list [list o:kx "$t SET KEY 0"]]
        for {set i 1} {$i <= 30} {incr i} {
            if {$i <= 22} {
                lappend kfs [list o:kx "[expr {$t + 10 * $i}] OP INCRBY 1"]
            } else {
                lappend kfs [list o:kx "[expr {$t + 10 * $i}] OP INCREX BYINT 1 PXAT $at"]
            }
        }
        lappend kfs [list o:kx "[expr {$t + 400}] OP INCREX BYINT 1 PERSIST"]
        mmo_apply_one_batch $kfs
        assert_equal {string 31 -1} [mmo_value r o:kx]
        set folds [status r mm_ops_key_folds]
        set direct [status r mm_ops_key_folds_direct]
        r config set multi-master-ops-key-max-entries 20
        mmo_apply $peer o:kx [list "[expr {$t + 500}] OP INCRBY 1"]
        wait_for_condition 50 100 {
            [status r mm_ops_key_folds] == $folds + 1
        } else {
            fail "no fold"
        }
        r config set multi-master-ops-key-max-entries 100000
        assert_equal $direct [status r mm_ops_key_folds_direct]
        assert_equal {string 32 -1} [mmo_value r o:kx]
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
        r del o:kx
    }

    test {MM ops: the fold of a long log in the cron keeps the key when the value at the clock of the fold has a TTL that ended and a newer entry removed} {
        set t [expr {[clock microseconds] - 5000000}]
        set at [expr {$t / 1000 + 1000}]
        set kfs [list [list o:kt "$t SET KEY 0"]]
        for {set i 1} {$i <= 30} {incr i} {
            lappend kfs [list o:kt "[expr {$t + 10 * $i}] OP INCREX BYINT 1 PXAT $at"]
        }
        lappend kfs [list o:kt "[expr {$t + 400}] OP INCREX BYINT 1 PERSIST"]
        mmo_apply_one_batch $kfs
        assert_equal {string 31 -1} [mmo_value r o:kt]
        set folds [status r mm_ops_key_folds]
        set repl [attach_to_replication_stream]
        r config set multi-master-ops-key-max-entries 20
        mmo_apply $peer o:kt [list "[expr {$t + 500}] OP INCRBY 1"]
        wait_for_condition 50 100 {
            [status r mm_ops_key_folds] == $folds + 1
        } else {
            fail "no fold"
        }
        r config set multi-master-ops-key-max-entries 100000
        r set o:fold:end 1
        set fold {}
        while 1 {
            set cmd [read_from_replication_stream $repl]
            if {$cmd eq {}} {fail "no end frame in the replication stream"}
            if {[string tolower [lindex $cmd 0]] ne {rreplay}} continue
            if {[lindex $cmd 5] eq {MMFOLD}} {set fold $cmd}
            if {[lrange $cmd 5 end] eq {set o:fold:end 1}} break
        }
        close_replication_stream $repl
        assert_equal [list MMFOLD o:kt [expr {$t + 220}] "~[status r mm_origin_id]" $at] [lrange $fold 5 9]
        assert_equal {string 32 -1} [mmo_value r o:kt]
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
        r del o:kt
    }

    # An MMFOLD at the clock of entry 21 and a late SET ... KEEPTTL between entries 21 and 22 see the value with the TTL of
    # the INCREX entries, which ended before now. An MMEXPIRED whose delete clock is before the SET that made the key (an
    # old delete of a string with a newer value) sees the value of that SET with the same TTL.
    foreach {name key want} {{an MMFOLD of a peer} o:kp 31 {a late full write} o:kw 110 {an MMEXPIRED of a peer} o:ke 31} {
        test "MM ops: $name keeps the key when the value at its clock has a TTL that ended and a newer entry removed" {
            set t [expr {([clock microseconds] - 5000000) / 1000 * 1000}]
            set at [expr {$t / 1000 + 1000}]
            set kfs [list [list $key [expr {$key eq {o:ke} ? "$t SET KEY 0 PXAT $at" : "$t SET KEY 0"}]]]
            for {set i 1} {$i <= 30} {incr i} {
                lappend kfs [list $key "[expr {$t + 100 * $i}] OP INCREX BYINT 1 PXAT $at"]
            }
            lappend kfs [list $key "[expr {$t + 4000}] OP INCREX BYINT 1 PERSIST"]
            mmo_apply_one_batch $kfs
            assert_equal {string 31 -1} [mmo_value r $key]
            switch $key {
                o:kp {mmo_fold $peer $key [expr {$t + 2100}] ~$::mmo_origin 21 $at}
                o:kw {mmo_apply $peer $key [list "[expr {$t + 2150}] SET KEY 100 KEEPTTL"]}
                o:ke {mm_peer_rreplay $peer $::mmo_origin 9 [incr ::mmo_rid] [clock microseconds] MMEXPIRED $key [expr {$t / 1000 - 1}]}
            }
            assert_equal [list string $want -1] [mmo_value r $key]
            assert_equal OK [r debug mm-digest-check]
            assert_equal OK [r debug mm-ops-check]
            r del $key
        }
    }

    test {MM ops: the fold of a string log without a TTL keeps the newer entries without a rewind} {
        set t [expr {[clock microseconds] - 5000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 30} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP APPEND [expr {$i % 10}]"
        }
        lappend frames "[expr {$t + 305}] OP SETRANGE 2 zz"
        mmo_apply $peer o:kd-seq $frames
        mmo_apply $peer o:kd [lrange $frames 0 end-1]
        set direct [status r mm_ops_key_folds_direct]
        set folds [status r mm_ops_key_folds]
        set base [status r mm_ops_entries]
        set rw [status r mm_ops_rewinds]
        set undone [status r mm_ops_undone]
        r config set multi-master-ops-key-max-entries 20
        mmo_apply $peer o:kd [list [lindex $frames end]]
        wait_for_condition 50 100 {
            [status r mm_ops_key_folds] == $folds + 1
        } else {
            fail "no fold"
        }
        r config set multi-master-ops-key-max-entries 100000
        assert_equal [expr {$direct + 1}] [status r mm_ops_key_folds_direct]
        assert_equal $rw [status r mm_ops_rewinds]
        assert_equal $undone [status r mm_ops_undone]
        assert_equal [expr {$base + 1 - 21}] [status r mm_ops_entries]
        assert_equal [r get o:kd-seq] [r get o:kd]
        mmo_apply $peer o:kd [list "[expr {$t + 295}] OP APPEND _"]
        mmo_apply $peer o:kd-seq [list "[expr {$t + 295}] OP APPEND _"]
        assert_equal [r get o:kd-seq] [r get o:kd]
        r debug loadaof
        r select 9
        assert_equal [r get o:kd-seq] [r get o:kd]
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
        r del o:kd o:kd-seq
    }

    test {MM ops: the fold of a peer with the value of its clock keeps the newer entries of the log without a rewind} {
        set t [expr {[clock microseconds] - 5000000}]
        set frames [list "$t SET KEY base"]
        set at base
        for {set i 1} {$i <= 30} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP APPEND [expr {$i % 10}]"
            if {$i <= 20} {append at [expr {$i % 10}]}
        }
        foreach k {o:pd o:pd-seq o:pe} {mmo_apply $peer $k $frames}
        set direct [status r mm_ops_peer_folds_direct]
        set base [status r mm_ops_entries]
        set undone [status r mm_ops_undone]
        mmo_fold $peer o:pd [expr {$t + 200}] "~$::mmo_origin2" $at
        assert_equal [expr {$direct + 1}] [status r mm_ops_peer_folds_direct]
        assert_equal $undone [status r mm_ops_undone]
        assert_equal [expr {$base - 20}] [status r mm_ops_entries]
        assert_equal [r get o:pd-seq] [r get o:pd]
        mmo_fold $peer o:pe [expr {$t + 200}] "~$::mmo_origin2" other
        assert_equal [expr {$direct + 1}] [status r mm_ops_peer_folds_direct]
        assert_equal other1234567890 [r get o:pe]
        mmo_apply $peer o:pd [list "[expr {$t + 255}] OP APPEND _"]
        mmo_apply $peer o:pd-seq [list "[expr {$t + 255}] OP APPEND _"]
        assert_equal [r get o:pd-seq] [r get o:pd]
        r debug loadaof
        r select 9
        assert_equal [r get o:pd-seq] [r get o:pd]
        assert_equal other1234567890 [r get o:pe]
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
        r del o:pd o:pd-seq o:pe
    }

    test {MM ops: the fold of a peer on a counter with newer INCRBY entries compares the integer value without a crash} {
        set t [expr {[clock microseconds] - 5000000}]
        set frames [list "$t SET KEY 100"]
        set at 100
        for {set i 1} {$i <= 30} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP INCRBY $i"
            if {$i <= 20} {incr at $i}
        }
        foreach k {o:pi o:pi-seq o:pj} {mmo_apply $peer $k $frames}
        set direct [status r mm_ops_peer_folds_direct]
        set base [status r mm_ops_entries]
        set undone [status r mm_ops_undone]
        mmo_fold $peer o:pi [expr {$t + 200}] "~$::mmo_origin2" $at
        assert_equal [expr {$direct + 1}] [status r mm_ops_peer_folds_direct]
        assert_equal $undone [status r mm_ops_undone]
        assert_equal [expr {$base - 20}] [status r mm_ops_entries]
        assert_equal [r get o:pi-seq] [r get o:pi]
        mmo_fold $peer o:pj [expr {$t + 200}] "~$::mmo_origin2" 7
        assert_equal [expr {$direct + 1}] [status r mm_ops_peer_folds_direct]
        assert_equal [expr {7 + 21 + 22 + 23 + 24 + 25 + 26 + 27 + 28 + 29 + 30}] [r get o:pj]
        mmo_apply $peer o:pi [list "[expr {$t + 255}] OP INCRBY 1000"]
        mmo_apply $peer o:pi-seq [list "[expr {$t + 255}] OP INCRBY 1000"]
        assert_equal [r get o:pi-seq] [r get o:pi]
        r debug loadaof
        r select 9
        assert_equal [r get o:pi-seq] [r get o:pi]
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
        r del o:pi o:pi-seq o:pj
    }

    test {MM ops: the entries that a fold removes are freed in later event loop iterations} {
        set t [expr {[clock microseconds] - 5000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 60000} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP APPEND x"
        }
        mmo_apply_fast o:lf $frames
        set folds [status r mm_ops_key_folds]
        r config set multi-master-ops-key-max-entries 1000
        mmo_apply $peer o:lf [list "[expr {$t + 10 * 60001}] OP APPEND y"]
        set seen 0
        set done 0
        for {set i 0} {$i < 5000 && !$done} {incr i} {
            set info [r info multimaster]
            if {[getInfoProperty $info mm_ops_lazy_free_entries] > 0} {set seen 1}
            set done [expr {[getInfoProperty $info mm_ops_key_folds] > $folds && [getInfoProperty $info mm_ops_lazy_free_entries] == 0}]
        }
        r config set multi-master-ops-key-max-entries 100000
        assert_equal 1 $done
        assert_equal 1 $seen
        assert_equal "base[string repeat x 60000]y" [r get o:lf]
        assert_equal OK [r debug mm-ops-check]
        r del o:lf
    }

    test {MM ops: a rewind sends the log state of its key only when the AOF or another receiver wants it} {
        set t [expr {[clock microseconds] - 5000000}]
        mmo_apply $peer o:em [list "$t SET KEY base" "[expr {$t + 10}] OP APPEND a" "[expr {$t + 20}] OP APPEND b"]
        set skipped [status r mm_ops_emits_skipped]
        mmo_apply $peer o:em [list "[expr {$t + 15}] OP APPEND x"]
        assert_equal $skipped [status r mm_ops_emits_skipped]
        r config set appendonly no
        mmo_apply $peer o:em [list "[expr {$t + 5}] OP APPEND y"]
        assert_morethan [status r mm_ops_emits_skipped] $skipped
        assert_equal baseyaxb [r get o:em]
        r config set appendonly yes
        waitForBgrewriteaof r
        r debug loadaof
        r select 9
        assert_equal baseyaxb [r get o:em]
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
        r del o:em
    }

    test {MM ops: a multi-master node records the event loop iterations above latency-monitor-threshold as mm-eventloop} {
        r config set latency-monitor-threshold 5
        r latency reset
        r debug sleep 0.02
        assert_match {*mm-eventloop*} [r latency latest]
        r config set latency-monitor-threshold 0
        r latency reset
    }

    test {MM ops: the fold stops at 90% of multi-master-ops-max-entries, not during a pause, and an owned key is not a conflict} {
        set t [expr {[clock microseconds] - 5000000}]
        set base [status r mm_ops_entries]
        for {set k 0} {$k < 11} {incr k} {
            set frames [list "$t SET KEY base"]
            for {set i 1} {$i <= 10} {incr i} {
                lappend frames "[expr {$t + 10 * $i}] OP APPEND $i"
            }
            mmo_apply $peer o:fl$k $frames
        }
        assert_equal [expr {$base + 110}] [status r mm_ops_entries]
        set folds [status r mm_ops_folds]
        r client pause 3000 write
        r config set multi-master-ops-max-entries [expr {$base + 100}]
        after 500
        assert_equal $folds [status r mm_ops_folds]
        r client unpause
        wait_for_condition 50 100 {
            [status r mm_ops_folds] == $folds + 2
        } else {
            fail "no fold after the pause"
        }
        after 300
        assert_equal [expr {$folds + 2}] [status r mm_ops_folds]
        assert_equal [expr {$base + 90}] [status r mm_ops_entries]
        r config set multi-master-ops-max-entries 10000000
        r config set multi-master-owned-keys o:own*
        r config set multi-master-key-owner self
        for {set i 0} {$i < 30} {incr i} {
            r incrbyfloat o:own 1
        }
        set folds [status r mm_ops_folds]
        r config set multi-master-ops-max-entries [expr {[status r mm_ops_entries] - 5}]
        wait_for_condition 50 100 {
            [status r mm_ops_folds] > $folds
        } else {
            fail "no fold of the owned key"
        }
        r config set multi-master-ops-max-entries 10000000
        r config set multi-master-key-owner ""
        r config set multi-master-owned-keys ""
        assert_equal 30 [r get o:own]
        assert_equal 0 [status r mm_owner_conflicts]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: an MMFOLD frame that is not valid closes the link} {
        catch {$peer rreplay $::mmo_origin 9 [incr ::mmo_rid] [clock microseconds] MMFOLD o:fbad 5 notilde}
        wait_for_log_messages 0 {"*MMFOLD is not valid*"} 0 50 100
        $peer close
        set peer [mmo_peer 0]
    }

    test {MM ops: the fold of a hash keeps a newer field write and applies the newer partial writes again} {
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:fh [list "$t HSET KEY f 1 g 1" "[expr {$t + 10}] OP HINCRBY f 10" "[expr {$t + 30}] OP HINCRBYFLOAT f 0.5" "[expr {$t + 40}] HSET KEY g new"]
        assert_equal {f 11.5 g new} [lsort -stride 2 [r hgetall o:fh]]
        r hset o:fold:tmph f 100 g old
        set dump [r dump o:fold:tmph]
        r del o:fold:tmph
        $peer rreplay $::mmo_origin 9 [incr ::mmo_rid] [expr {[clock microseconds] + 60000000}] MMFOLD o:fh [expr {$t + 20}] ~$::mmo_origin 0 $dump
        assert_equal {f 100.5 g new} [lsort -stride 2 [r hgetall o:fh]]
        assert_equal OK [r debug mm-digest-check]
    }
    $peer close
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {}}} {
    test {MM ops: the fold of a key above multi-master-ops-key-max-entries does not apply on a peer with a higher GC floor, and the nodes keep the same value} {
        set A [srv -2 client]
        set B [srv -1 client]
        set R [srv 0 client]
        $A select 9
        $B select 9
        $R select 9
        $A debug mm-gc-pause 1
        $B debug mm-gc-pause 1
        $R replicaof [srv -2 host] [srv -2 port]
        $B replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {[status $B master_link_status] eq {up} && [status $R master_link_status] eq {up}} else {fail "no link"}
        wait_for_condition 50 100 {[status $B mm_merge_in_progress] == 0} else {fail "the merge does not end"}
        set t [expr {[clock microseconds] - 5000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 40} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP APPEND [expr {$i % 10}]"
        }
        set pa [mmo_peer -2]
        mmo_apply $pa kf2:s $frames
        wait_for_condition 50 100 {[$B get kf2:s] eq [$A get kf2:s]} else {fail "B did not get the frames"}
        $B debug mm-ops-gc [expr {$t + 350}]
        assert_equal [expr {$t + 350}] [status $B mm_ops_gc_floor]
        set below [status $B mm_ops_folds_below_floor]
        set folds [status $A mm_ops_key_folds]
        $A config set multi-master-ops-key-max-entries 20
        mmo_apply $pa kf2:s [list "[expr {$t + 420}] OP APPEND Q"]
        wait_for_condition 50 100 {[status $A mm_ops_key_folds] == $folds + 1} else {fail "no fold"}
        $A config set multi-master-ops-key-max-entries 100000
        $A set kf2:end 1
        wait_for_condition 50 100 {[$B get kf2:end] eq {1}} else {fail "B did not get the fold"}
        assert_equal base1234567890123456789012345678901234567890Q [$A get kf2:s]
        assert_equal [$A get kf2:s] [$B get kf2:s]
        assert_equal [expr {$below + 1}] [status $B mm_ops_folds_below_floor]
        mmo_apply $pa kf2:s [list "[expr {$t + 430}] OP APPEND +"]
        wait_for_condition 50 100 {[$B get kf2:s] eq [$A get kf2:s]} else {fail "the nodes differ: [$A get kf2:s] [$B get kf2:s]"}
        assert_equal base1234567890123456789012345678901234567890Q+ [$A get kf2:s]
        assert_equal [$A debug digest-value kf2:s] [$B debug digest-value kf2:s]
        wait_for_ofs_sync $A $R
        assert_equal [$A get kf2:s] [$R get kf2:s]
        assert_equal [$A debug digest-value kf2:s] [$R debug digest-value kf2:s]
        $pa close
    }

    test {MM ops: the fold of a key goes to a peer with a lower GC floor and to a plain replica, and a late write older than the fold is lost on all nodes} {
        set t [expr {[clock microseconds] - 2000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 40} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP APPEND [expr {$i % 10}]"
        }
        set pa [mmo_peer -2]
        mmo_apply $pa kf3:s $frames
        wait_for_condition 50 100 {[$B get kf3:s] eq [$A get kf3:s]} else {fail "B did not get the frames"}
        assert_morethan $t [status $B mm_ops_gc_floor]
        set below [status $B mm_ops_folds_below_floor]
        set folds [status $A mm_ops_key_folds]
        set lost [status $B mm_ops_lost]
        $A config set multi-master-ops-key-max-entries 20
        mmo_apply $pa kf3:s [list "[expr {$t + 420}] OP APPEND Q"]
        wait_for_condition 50 100 {[status $A mm_ops_key_folds] == $folds + 1} else {fail "no fold"}
        $A config set multi-master-ops-key-max-entries 100000
        mmo_apply $pa kf3:s [list "[expr {$t + 305}] OP APPEND _" "[expr {$t + 430}] OP APPEND +"]
        $A set kf3:end 1
        wait_for_condition 50 100 {[$B get kf3:end] eq {1}} else {fail "B did not get the fold"}
        assert_equal $below [status $B mm_ops_folds_below_floor]
        assert_equal [expr {$lost + 1}] [status $B mm_ops_lost]
        assert_equal base1234567890123456789012345678901234567890Q+ [$A get kf3:s]
        assert_equal [$A debug digest-value kf3:s] [$B debug digest-value kf3:s]
        wait_for_ofs_sync $A $R
        assert_equal [$A debug digest-value kf3:s] [$R debug digest-value kf3:s]
        $pa close
    }

    test {MM ops: a node that restarts after the fold of a key and before its peer got the fold keeps the same value as the peer} {
        set t [expr {[clock microseconds] - 2000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 40} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP APPEND [expr {$i % 10}]"
        }
        set pa [mmo_peer -2]
        mmo_apply $pa kf4:s $frames
        wait_for_condition 50 100 {[$B get kf4:s] eq [$A get kf4:s]} else {fail "B did not get the frames"}
        $pa close
        $B replicaof remove [srv -2 host] [srv -2 port]
        wait_for_condition 50 100 {[status $B master_link_status] ne {up}} else {fail "the link is still up"}
        set folds [status $A mm_ops_key_folds]
        $A config set multi-master-ops-key-max-entries 20
        set pa [mmo_peer -2]
        mmo_apply $pa kf4:s [list "[expr {$t + 420}] OP APPEND Q"]
        $pa close
        wait_for_condition 50 100 {[status $A mm_ops_key_folds] == $folds + 1} else {fail "no fold"}
        $A config set multi-master-ops-key-max-entries 100000
        $A save
        catch {exec kill -9 [srv -2 pid]}
        restart_server -2 true false
        set A [srv -2 client]
        $A select 9
        $A debug mm-gc-pause 1
        assert_equal base1234567890123456789012345678901234567890Q [$A get kf4:s]
        $B replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {[status $B master_link_status] eq {up}} else {fail "no link"}
        wait_for_condition 100 100 {[status $B mm_merge_in_progress] == 0} else {fail "the merge does not end"}
        wait_for_condition 50 100 {[$B get kf4:s] eq [$A get kf4:s]} else {fail "the nodes differ: [$A get kf4:s] [$B get kf4:s]"}
        set pa [mmo_peer -2]
        mmo_apply $pa kf4:s [list "[expr {$t + 305}] OP APPEND _" "[expr {$t + 430}] OP APPEND +"]
        $A set kf4:end 1
        wait_for_condition 50 100 {[$B get kf4:end] eq {1}} else {fail "B did not get the frames"}
        assert_equal base1234567890123456789012345678901234567890Q+ [$A get kf4:s]
        assert_equal [$A debug digest-value kf4:s] [$B debug digest-value kf4:s]
        $pa close
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no appendonly yes appendfsync always}} {
    set peer [mmo_peer 0]
    r select 9
    r debug mm-gc-pause 1
    test {MM ops: a fold of a peer applies above the GC floor and does not apply below it, in both orders with the GC, and the values are the values of the clock order} {
        set t [expr {[clock microseconds] - 5000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 10} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP APPEND [expr {$i % 10}]"
        }
        foreach key {g:seq g:before g:below g:above} { mmo_apply $peer $key $frames }
        mmo_fold $peer g:before [expr {$t + 40}] ~$::mmo_origin base1234
        set below [status r mm_ops_folds_below_floor]
        assert_equal OK [r debug mm-ops-gc [expr {$t + 60}]]
        mmo_fold $peer g:below [expr {$t + 40}] ~$::mmo_origin base1234
        mmo_fold $peer g:above [expr {$t + 70}] ~$::mmo_origin base1234567
        assert_equal [expr {$below + 1}] [status r mm_ops_folds_below_floor]
        foreach key {g:seq g:before g:below g:above} {
            mmo_apply $peer $key [list "[expr {$t + 105}] OP APPEND Z"]
            assert_equal base1234567890Z [r get $key]
        }
        set lost [status r mm_ops_lost]
        mmo_apply $peer g:above [list "[expr {$t + 65}] OP APPEND _"]
        assert_equal [expr {$lost + 1}] [status r mm_ops_lost]
        assert_equal base1234567890Z [r get g:above]
        r debug loadaof
        r select 9
        foreach key {g:before g:below g:above} {
            assert_equal [r get g:seq] [r get $key]
        }
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
    }

    test {MM ops: a late write that crosses the fold of a peer is lost on each side} {
        set t [expr {[clock microseconds] + 5000000}]
        foreach key {g:lb g:la g:lc} {
            mmo_apply $peer $key [list "$t SET KEY base" "[expr {$t + 10}] OP APPEND 1" "[expr {$t + 30}] OP APPEND 3"]
        }
        set late "[expr {$t + 20}] OP APPEND 2"
        mmo_apply $peer g:lb [list $late]
        mmo_fold $peer g:lb [expr {$t + 25}] ~$::mmo_origin base1
        set lost [status r mm_ops_lost]
        mmo_fold $peer g:la [expr {$t + 25}] ~$::mmo_origin base1
        mmo_apply $peer g:la [list $late]
        mmo_fold $peer g:lc [expr {$t + 25}] ~$::mmo_origin base12
        mmo_apply $peer g:lc [list $late]
        assert_equal [expr {$lost + 2}] [status r mm_ops_lost]
        assert_equal base13 [r get g:lb]
        assert_equal base13 [r get g:la]
        assert_equal base123 [r get g:lc]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: two folds of one key from two nodes at other clocks, with the GC floor between them, give the same value in both orders} {
        set t [expr {[clock microseconds] - 4000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 10} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP APPEND [expr {$i % 10}]"
        }
        foreach key {g:ta g:tb g:tc g:td} { mmo_apply $peer $key $frames }
        assert_equal OK [r debug mm-ops-gc [expr {$t + 50}]]
        foreach {key first second} {g:ta 1 2 g:tb 2 1} {
            foreach f [list $first $second] {
                if {$f == 1} {
                    mmo_fold $peer $key [expr {$t + 40}] ~$::mmo_origin base1234
                } else {
                    mmo_fold $peer $key [expr {$t + 70}] ~$::mmo_origin2 base1234567
                }
            }
        }
        foreach {key first second} {g:tc 1 2 g:td 2 1} {
            foreach f [list $first $second] {
                if {$f == 1} {
                    mmo_fold $peer $key [expr {$t + 60}] ~$::mmo_origin base123456
                } else {
                    mmo_fold $peer $key [expr {$t + 70}] ~$::mmo_origin2 base1234567
                }
            }
        }
        foreach key {g:ta g:tb g:tc g:td} {
            mmo_apply $peer $key [list "[expr {$t + 105}] OP APPEND Z" "[expr {$t + 65}] OP APPEND _"]
            assert_equal base1234567890Z [r get $key]
        }
        assert_equal OK [r debug mm-digest-check]
        assert_equal OK [r debug mm-ops-check]
    }
    $peer close
}

# Send many frames to the server of level 0 with one deferring client, then read the replies.
proc mmo_apply_bulk {key frames} {
    set c [valkey_deferring_client 0]
    $c select 9
    $c read
    $c replconf capa rreplay-peer
    $c read
    set rids {}
    foreach f $frames {
        set fr [mmo_frame $key $f]
        lappend rids [incr ::mmo_rid]
        $c rreplay [lindex $fr 0] 9 $::mmo_rid [lindex $fr 1] {*}[lrange $fr 2 end]
    }
    mm_peer_acks $c $rids
    $c close
}

proc mmo_counter_frames {t n} {
    set frames [list "$t SET KEY 0"]
    for {set i 1} {$i <= $n} {incr i} {lappend frames "[expr {$t + $i}] OP INCRBY 1"}
    return $frames
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9
    r debug mm-gc-pause 1

    test {MM ops: the GC removes a long log one chunk at a time and goes on with the same key} {
        r flushall
        assert_equal 0 [status r mm_ops_keys]
        set t [expr {[clock microseconds] + 1000000}]
        mmo_apply_bulk o:gc [mmo_counter_frames $t 3000]
        set n [status r mm_ops_entries]
        set keep 401
        set removed [status r mm_ops_gc_removed]
        set cutoff [expr {$t + 2600}]
        assert_equal 0 [r debug mm-ops-gc $cutoff step]
        assert_equal [expr {$removed + 1024}] [status r mm_ops_gc_removed]
        assert_equal 0 [r debug mm-ops-gc $cutoff step]
        assert_equal [expr {$removed + 2048}] [status r mm_ops_gc_removed]
        set done 0
        for {set i 0} {$i < 20 && !$done} {incr i} {
            set done [r debug mm-ops-gc $cutoff step]
        }
        assert_equal 1 $done
        assert_equal $keep [status r mm_ops_entries]
        assert_equal [expr {$removed + $n - $keep}] [status r mm_ops_gc_removed]
        assert_equal 0 [r debug mm-ops-gc $cutoff step]
        assert_equal 3000 [r get o:gc]
        assert_error {*syntax*} {r debug mm-ops-gc $cutoff now}
    }

    test {MM ops: the GC removes the key of a log that one full chunk empties} {
        r flushall
        set t [expr {[clock microseconds] + 10000000}]
        mmo_apply_bulk o:gc2 [mmo_counter_frames $t 1023]
        if {[status r mm_ops_entries] == 1023} {mmo_apply_bulk o:gc2 [list "[expr {$t + 1024}] OP INCRBY 1"]}
        assert_equal 1024 [status r mm_ops_entries]
        set done 0
        for {set i 0} {$i < 20 && !$done} {incr i} {
            set done [r debug mm-ops-gc [expr {$t + 5000}] step]
        }
        assert_equal 1 $done
        assert_equal 0 [status r mm_ops_entries]
        assert_equal 0 [status r mm_ops_keys]
        assert_equal OK [r debug mm-digest-check]
    }

    test {MM ops: the fold of a long counter log takes linear time} {
        set t [expr {[clock microseconds] + 20000000}]
        mmo_apply_bulk o:big [mmo_counter_frames $t 150000]
        assert_equal 150000 [r get o:big]
        set folds [status r mm_ops_folds]
        set start [clock milliseconds]
        r config set multi-master-ops-max-entries 1000
        wait_for_condition 500 10 {[status r mm_ops_folds] > $folds} else {fail "no fold"}
        set elapsed [expr {[clock milliseconds] - $start}]
        r config set multi-master-ops-max-entries 10000000
        if {!$::valgrind} {assert_lessthan $elapsed 2000}
        assert_equal 150000 [r get o:big]
        assert_equal 0 [status r mm_ops_entries]
        assert_equal OK [r debug mm-digest-check]
    }
}

# The same partial writes of one origin to A (level -1) and B (level 0), one GC step of A at ts+gca and of B at ts+gcb
# (the other keys keep their entries that are older than the floor), then a full sync merge of B from A.
# f:lag has all 100 writes only on the side with the higher GC cutoff.
proc mmo_floor_case {gca gcb} {
    set A [srv -1 client]
    set B [srv 0 client]
    $A select 9
    $B select 9
    $A debug mm-gc-pause 1
    $B debug mm-gc-pause 1
    set t [expr {[clock microseconds] + 1000000}]
    set frames {}
    lappend frames [list f:c {}] [list f:s [list "$t SET KEY 0"]] [list f:h [list "$t HSET KEY f 0"]] [list f:z [list "$t ZADD KEY 0 m"]] [list f:a [list "$t SET KEY x"]] [list f:lag {}]
    set rid $::mmo_rid
    foreach {node level} [list $A -1 $B 0] {
        set p [mmo_peer $level]
        set ::mmo_rid $rid
        foreach kf $frames {
            set key [lindex $kf 0]
            mmo_apply $p $key [lindex $kf 1]
            set n [expr {$key eq {f:lag} && (($level == -1) != ($gca > $gcb)) ? 50 : 100}]
            for {set i 1} {$i <= 100} {incr i} {
                set op [dict get {f:c {INCRBY 1} f:s {INCRBY 1} f:h {HINCRBY f 1} f:z {ZINCRBY 1 m} f:a {APPEND y} f:lag {INCRBY 1}} $key]
                if {$i <= $n} {
                    mmo_apply $p $key [list "[expr {$t + $i}] OP $op"]
                } else {
                    incr ::mmo_rid
                }
            }
        }
        $p close
    }
    assert_equal 0 [$A debug mm-ops-gc [expr {$t + $gca}] step]
    assert_equal 0 [$B debug mm-ops-gc [expr {$t + $gcb}] step]
    assert_equal [expr {$t + $gca}] [status $A mm_ops_gc_floor]
    $B replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {[status $B master_link_status] eq {up}} else {fail "no link"}
    wait_for_condition 50 100 {[status $B mm_merge_in_progress] == 0} else {fail "the merge does not end"}
    assert_equal 100 [$B get f:c]
    assert_equal 100 [$B get f:s]
    assert_equal 100 [$B hget f:h f]
    assert_equal 100 [$B zscore f:z m]
    assert_equal "x[string repeat y 100]" [$B get f:a]
    assert_equal 100 [$B get f:lag]
    assert_equal [expr {$t + ($gca > $gcb ? $gca : $gcb)}] [status $B mm_ops_gc_floor]
    assert_equal OK [$B debug mm-digest-check]
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync merge does not apply again the partial writes that the GC of the peer put in its values} {
        mmo_floor_case 1000 40
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync merge does not apply again the partial writes of the peer that the local GC put in the local values} {
        mmo_floor_case 40 1000
    }
}
}

# H (level -1) gets the partial writes of one origin, L (level 0) gets only the full writes (the frames of the partial
# writes are lost). The GC of H removes all entries, so no side has a log of the keys, and the value clocks are equal.
# H keeps the GC marks in its RDB (dir 0) or in its AOF without an RDB preamble (dir 1). Then a full sync merge: L merges
# the RDB of H (dir 0), or H merges the RDB of L (dir 1 and 2). The writes of H must stay, and the mark of a deleted key
# goes. dir 2: H also keeps a log of one more key (gm:log, a write after the GC cutoff that L does not have), so the merge
# of H undoes a log at its start, and its marks must stay for the keys without a log.
proc mmo_gcmark_case {dir} {
    set H [srv -1 client]
    set L [srv 0 client]
    $H select 9
    $L select 9
    $H debug mm-gc-pause 1
    $L debug mm-gc-pause 1
    set t [expr {[clock microseconds] + 1000000}]
    set keys {}
    set want {}
    for {set j 1} {$j <= 4} {incr j} {
        set n [expr {$j * 7}]
        lappend keys gm:c$j "$t SET KEY 0" {INCRBY 1} $n [list string $n -1]
        lappend keys gm:a$j "$t SET KEY x" {APPEND y} $n [list string "x[string repeat y $n]" -1]
        lappend keys gm:r$j "$t SET KEY abcdefghij" "SETRANGE $j Z" $n [list string [string replace abcdefghij $j $j Z] -1]
        lappend keys gm:h$j "$t HSET KEY f 0 g 0" {HINCRBY f 1} $n [list hash [list f $n g 0] -1]
    }
    if {$dir == 2} {lappend keys gm:log "$t SET KEY x" {APPEND y} 1 [list string xy -1]}
    set rid $::mmo_rid
    foreach {node level} [list $H -1 $L 0] {
        set p [mmo_peer $level]
        set ::mmo_rid $rid
        foreach {key base op n v} $keys {
            mmo_apply $p $key [list $base]
            for {set i 1} {$i <= $n} {incr i} {
                if {$level == -1} {
                    mmo_apply $p $key [list "[expr {$t + ($key eq {gm:log} ? 2000 : $i)}] OP $op"]
                } else {
                    incr ::mmo_rid
                }
            }
        }
        $p close
    }
    assert_equal OK [$H debug mm-ops-gc [expr {$t + 1000}]]
    assert_equal OK [$L debug mm-ops-gc [expr {$t - 1000}]]
    assert_equal [expr {$dir == 2}] [status $H mm_ops_keys]
    assert_equal 0 [status $L mm_ops_keys]
    assert_equal 16 [status $H mm_ops_gc_marks]
    assert_equal 0 [status $L mm_ops_gc_marks]
    if {$dir == 0} {
        $H debug reload
    } elseif {$dir == 1} {
        $H config set aof-use-rdb-preamble no
        $H config set appendonly yes
        waitForBgrewriteaof $H
        $H debug loadaof
    }
    $H select 9
    assert_equal 16 [status $H mm_ops_gc_marks]
    if {$dir == 0} {
        set M $L
        $L replicaof add [srv -1 host] [srv -1 port]
    } else {
        set M $H
        $H replicaof add [srv 0 host] [srv 0 port]
    }
    wait_for_condition 100 100 {[status $M master_link_status] eq {up}} else {fail "no link"}
    wait_for_condition 50 100 {[status $M mm_merge_in_progress] == 0} else {fail "the merge does not end"}
    foreach {key base op n v} $keys {
        assert_equal $v [mmo_value $M $key]
    }
    assert_equal OK [$M debug mm-digest-check]
    assert_equal 16 [status $M mm_ops_gc_marks]
    $M del gm:c1
    assert_equal OK [$M debug mm-ops-gc [expr {$t + 1000}]]
    assert_equal 15 [status $M mm_ops_gc_marks]
}

# P has the GC marks of partial writes. S has the same values from full writes with the same clocks, and no marks. R is a plain
# replica of S. T does not have the partial writes. S merges the data of P: no value changes, and S takes the marks. R must get
# them too: R then becomes a node and merges with T, and its values must stay. how stream: R gets the marks in the stream. how
# aof: S has an AOF and does this merge after a restart from it.
proc mmo_marks_no_change_case {how} {
    set P [srv -3 client]
    set S [srv -2 client]
    set R [srv -1 client]
    set T [srv 0 client]
    foreach n [list $P $S $R $T] {
        $n select 9
        $n debug mm-gc-pause 1
    }
    if {$how eq {aof}} {
        $S config set aof-use-rdb-preamble no
        $S config set appendonly yes
        waitForBgrewriteaof $S
    } else {
        $R config set multi-master no
        $R config set active-replica no
        $R replicaof [srv -2 host] [srv -2 port]
        wait_for_sync $R
    }
    set t [expr {[clock microseconds] + 1000000}]
    set keys {}
    for {set j 1} {$j <= 4} {incr j} {
        set n [expr {$j * 7}]
        lappend keys gm:c$j "$t SET KEY 0" {INCRBY 1} $n "$t SET KEY $n"
        lappend keys gm:a$j "$t SET KEY x" {APPEND y} $n "$t SET KEY x[string repeat y $n]"
        lappend keys gm:r$j "$t SET KEY abcdefghij" "SETRANGE $j Z" $n "$t SET KEY [string replace abcdefghij $j $j Z]"
        lappend keys gm:h$j "$t HSET KEY f 0 g 0" {HINCRBY f 1} $n "$t HSET KEY f $n g 0"
    }
    set rid $::mmo_rid
    foreach {node level} [list $P -3 $S -2 $T 0] {
        set peer [mmo_peer $level]
        set ::mmo_rid $rid
        foreach {key base op n full} $keys {
            mmo_apply $peer $key [list [expr {$level == -2 ? $full : $base}]]
            for {set i 1} {$i <= $n} {incr i} {
                if {$level == -3} {
                    mmo_apply $peer $key [list "[expr {$t + $i}] OP $op"]
                } else {
                    incr ::mmo_rid
                }
            }
        }
        $peer close
    }
    assert_equal OK [$P debug mm-ops-gc [expr {$t + 1000}]]
    assert_equal {16 0 0} [list [status $P mm_ops_gc_marks] [status $S mm_ops_gc_marks] [status $T mm_ops_gc_marks]]
    foreach {key base op n full} $keys {lappend want [mmo_value $P $key]}
    foreach {key base op n full} $keys {lappend have [mmo_value $S $key]}
    assert_equal $want $have

    set loglines [count_log_lines -2]
    $S replicaof add [srv -3 host] [srv -3 port]
    wait_for_log_messages -2 {"*MM merge: no change to the local data*"} $loglines 100 100
    assert_equal 16 [status $S mm_ops_gc_marks]
    if {$how eq {aof}} {
        set N $S
        $S replicaof no one
        wait_for_condition 50 100 {[string match "*OPSMARK*" [exec cat [lindex [lsort [glob [file join [lindex [$S config get dir] 1] appendonlydir *.incr.aof]]] end]]]} else {fail "no mark in the AOF"}
        $S debug loadaof
        $S select 9
    } else {
        set N $R
        wait_for_condition 50 100 {[status $R mm_ops_gc_marks] == 16} else {fail "the plain replica has [status $R mm_ops_gc_marks] marks"}
        assert_equal 1 [status $S sync_full]
        $R config set active-replica yes
        $R config set multi-master yes
        $R replicaof no one
    }
    assert_equal 16 [status $N mm_ops_gc_marks]
    $N replicaof add [srv 0 host] [srv 0 port]
    wait_for_condition 100 100 {[status $N master_link_status] eq {up} && [status $N mm_merge_in_progress] == 0} else {fail "no merge"}
    set have {}
    foreach {key base op n full} $keys {lappend have [mmo_value $N $key]}
    assert_equal $want $have
    assert_equal OK [$N debug mm-digest-check]
}

foreach {how name} {
    stream {a plain replica gets the GC marks of a merge that changes no data, and keeps the values when it is a node}
    aof {the AOF gets the GC marks of a merge that changes no data, and the values stay after a restart}
} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test "MM ops: $name" {
        mmo_marks_no_change_case $how
    }
}
}
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync merge keeps the partial writes that the GC of the peer put in its values when no side has a log of the key} {
        mmo_gcmark_case 0
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync merge keeps the partial writes that the local GC put in the local values when no side has a log of the key} {
        mmo_gcmark_case 1
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync merge keeps the local GC marks when this node has a log of another key, so the partial writes that the local GC put in the local values stay} {
        mmo_gcmark_case 2
    }
}
}

# H (level -2) gets the partial writes of one origin, L (level -1) and L2 (level 0) get only the full writes (the frames
# of the partial writes are lost). One GC step of H raises its GC floor above all entries but removes the entries of
# one key only: the other logs keep entries older than the floor, as during a GC cycle that runs in steps. path 0: H
# merges L2, and the start of the merge drops these local entries; then L merges H. path 1: L merges H, and the merge
# drops these peer entries; then L2 merges L. The node of the first merge must keep a GC mark of each key: else the
# second merge has no log and no mark of the keys on both sides, uses the rules without clocks, and loses writes of H.
# In path 1, L also gets a later write of the origin, so it does not know if it had the partial writes: the merge drops
# them. The keys mk:* are of a second origin without such a write: L knows that it never had its partial writes, so they
# stay in the log of L until the next GC, which makes the GC marks.
proc mmo_mergedrop_case {path} {
    set H [srv -2 client]
    set L [srv -1 client]
    set L2 [srv 0 client]
    foreach node [list $H $L $L2] {
        $node select 9
        $node debug mm-gc-pause 1
    }
    set t [expr {[clock microseconds] + 1000000}]
    set keys {}
    set origins [expr {$path ? [list md {} mk "@$::mmo_origin2 "] : {md {}}}]
    set count [expr {8 * [llength $origins]}]
    foreach {pre o} $origins {
        for {set j 1} {$j <= 4} {incr j} {
            set n [expr {$j * 7}]
            lappend keys $pre:c$j $o "$t ${o}SET KEY 0" {INCRBY 1} $n [list string $n -1]
            lappend keys $pre:a$j $o "$t ${o}SET KEY x" {APPEND y} $n [list string "x[string repeat y $n]" -1]
            lappend keys $pre:r$j $o "$t ${o}SET KEY abcdefghij" "SETRANGE $j Z" $n [list string [string replace abcdefghij $j $j Z] -1]
            lappend keys $pre:h$j $o "$t ${o}HSET KEY f 0 g 0" {HINCRBY f 1} $n [list hash [list f $n g 0] -1]
        }
    }
    set rid $::mmo_rid
    foreach {node level} [list $H -2 $L -1 $L2 0] {
        set p [mmo_peer $level]
        set ::mmo_rid $rid
        foreach {key o base op n v} $keys {
            mmo_apply $p $key [list $base]
            for {set i 1} {$i <= $n} {incr i} {
                if {$level == -2} {
                    mmo_apply $p $key [list "[expr {$t + $i}] ${o}OP $op"]
                } else {
                    incr ::mmo_rid
                }
            }
        }
        if {$path && $level == -1} {mmo_apply $p md:later [list "[expr {$t + 2000}] SET KEY v"]}
        $p close
    }
    assert_equal 0 [$H debug mm-ops-gc [expr {$t + 1000}] step]
    assert_equal [expr {$t + 1000}] [status $H mm_ops_gc_floor]
    assert_equal [expr {$count - 1}] [status $H mm_ops_keys]
    assert_equal 1 [status $H mm_ops_gc_marks]
    foreach node [list $L $L2] {
        assert_equal OK [$node debug mm-ops-gc [expr {$t - 1000}]]
        assert_equal 0 [status $node mm_ops_keys]
    }
    if {$path == 0} {
        set merges [list $H 0 $L -2]
    } else {
        set merges [list $L -2 $L2 -1]
    }
    foreach {M up} $merges {
        $M replicaof add [srv $up host] [srv $up port]
        wait_for_condition 100 100 {[status $M master_link_status] eq {up}} else {fail "no link"}
        wait_for_condition 50 100 {[status $M mm_merge_in_progress] == 0} else {fail "the merge does not end"}
        foreach {key o base op n v} $keys {
            assert_equal $v [mmo_value $M $key]
        }
        assert_equal OK [$M debug mm-digest-check]
        if {$path == 0} {
            assert_equal 0 [status $M mm_ops_keys]
        } else {
            assert_range [status $M mm_ops_keys] 15 16
            assert_equal 32 [expr {[status $M mm_ops_keys] + [status $M mm_ops_gc_marks]}]
        }
    }
    foreach {M up} $merges {
        if {$path} {assert_equal OK [$M debug mm-ops-gc [expr {$t + 1000}]]}
        assert_equal [list 0 $count] [list [status $M mm_ops_keys] [status $M mm_ops_gc_marks]]
        foreach {key o base op n v} $keys {
            assert_equal $v [mmo_value $M $key]
        }
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync merge that drops local log entries older than the GC floor keeps a GC mark, so a later merge with a node that missed the writes keeps them} {
        mmo_mergedrop_case 0
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync merge that drops peer log entries older than the GC floor keeps a GC mark, so a later merge with a node that missed the writes keeps them} {
        mmo_mergedrop_case 1
    }
}
}
}

# B has old partial writes of an origin, below its GC floor and with GC marks. A can have such writes (its data is from a time
# without multi-master), but it does not have them, so the merge has no proof and the value digest gives each value. A
# counts each value that loses the partial writes, and no other one.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a merge counts the values that lose old partial writes when it is not known if the other value has them} {
        set A [srv -1 client]
        set B [srv 0 client]
        set t [expr {[clock microseconds] - 5000000}]
        set rid $::mmo_rid
        foreach node [list $A $B] level {-1 0} {
            $node select 9
            $node debug mm-gc-pause 1
            set ::mmo_rid $rid
            set p [mmo_peer $level]
            for {set i 0} {$i < 20} {incr i} {
                mmo_apply $p dt:c$i [list "$t SET KEY $i"]
                mmo_apply $p dt:h$i [list "$t HSET KEY f $i g 1"]
                mmo_apply $p dt:e$i [list "$t SET KEY $i"]
                if {$level == 0} {
                    mmo_apply $p dt:c$i [list "[expr {$t + 1}] @$::mmo_origin2 OP INCRBY 500"]
                    mmo_apply $p dt:h$i [list "[expr {$t + 1}] @$::mmo_origin2 OP HINCRBY f 500"]
                } else {
                    incr ::mmo_rid 2
                }
            }
            $p close
        }
        foreach node [list $A $B] {assert_equal OK [$node debug mm-ops-gc [expr {$t + 1000}]]}
        assert_equal 40 [status $B mm_ops_gc_marks]
        $A config set multi-master no
        $A config set multi-master yes
        assert_equal 0 [status $A mm_ops_late_unknown]
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up} && [status $A mm_merge_in_progress] == 0} else {fail "no merge"}
        set gone 0
        for {set i 0} {$i < 20} {incr i} {
            foreach v [list [$A get dt:c$i] [$A hget dt:h$i f]] {
                assert {$v == $i || $v == $i + 500}
                incr gone [expr {$v == $i}]
            }
            assert_equal $i [$A get dt:e$i]
        }
        assert_morethan $gone 0
        assert_equal $gone [status $A mm_ops_late_unknown]
        assert_equal 0 [status $A mm_ops_late_lost]
    }
}
}

# A fold (MMFOLD) of a peer origin at ts+200 goes to A (GC floor 0: it applies) and to B (GC floor ts+350: it gives only
# its clocks). A second fold is not on B yet. A then merges B: its fold clock is newer, but its floor is lower.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {}}} {
    test {MM ops: a full sync merge keeps the partial writes between the two GC floors when the side with the lower floor has a fold that the other side did not apply} {
        set A [srv -2 client]
        set B [srv -1 client]
        set P [srv 0 client]
        $A select 9
        $B select 9
        $P select 9
        $A debug mm-gc-pause 1
        $B debug mm-gc-pause 1
        set t [expr {[clock microseconds] - 5000000}]
        set frames [list "$t SET KEY base"]
        for {set i 1} {$i <= 40} {incr i} {
            lappend frames "[expr {$t + 10 * $i}] OP APPEND [expr {$i % 10}]"
        }
        set full base1234567890123456789012345678901234567890
        $P set tmp [string range $full 0 23]
        set dump [$P dump tmp]
        set rid $::mmo_rid
        foreach node [list $A $B] level {-2 -1} {
            set ::mmo_rid $rid
            set p [mmo_peer $level]
            foreach key {kf3:got kf3:late} {
                mmo_apply $p $key $frames
            }
            $p close
        }
        assert_equal 0 [$B debug mm-ops-gc [expr {$t + 350}] step]
        assert_equal [expr {$t + 350}] [status $B mm_ops_gc_floor]
        set pa [mmo_peer -2]
        set pb [mmo_peer -1]
        foreach key {kf3:got kf3:late} {
            $pa rreplay $::mmo_origin 9 [incr ::mmo_rid] [clock microseconds] MMFOLD $key [expr {$t + 200}] ~$::mmo_origin 0 $dump
        }
        $pb rreplay $::mmo_origin 9 [expr {$::mmo_rid - 1}] [clock microseconds] MMFOLD kf3:got [expr {$t + 200}] ~$::mmo_origin 0 $dump
        assert_equal 1 [status $B mm_ops_folds_below_floor]
        assert_equal $full [$A get kf3:got]
        assert_equal $full [$B get kf3:got]
        $A replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "no link"}
        wait_for_condition 50 100 {[status $A mm_merge_in_progress] == 0} else {fail "the merge does not end"}
        assert_equal $full [$A get kf3:got]
        assert_equal $full [$A get kf3:late]
        $pb rreplay $::mmo_origin 9 [incr ::mmo_rid] [clock microseconds] MMFOLD kf3:late [expr {$t + 200}] ~$::mmo_origin 0 $dump
        assert_equal 2 [status $B mm_ops_folds_below_floor]
        assert_equal $full [$B get kf3:late]
        wait_for_condition 50 100 {[status $A mm_digest] eq [status $B mm_digest]} else {fail "other MM digests: [status $A mm_digest] [status $B mm_digest]"}
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
        $pa close
        $pb close
    }
}
}
}

# mvcc-tombstone-max-age 0: a node without peers then has no GC cutoff, and the GC does not move the floor after the
# restart. The floor after the load is then the saved floor and nothing else.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no appendonly yes aof-use-rdb-preamble no appendfsync always mvcc-tombstone-max-age 0}} {
    test {MM ops: the RDB and the AOF keep the GC floor} {
        assert_equal 0 [status r mm_ops_gc_floor]
        assert_equal OK [r debug mm-ops-gc 123456]
        assert_equal 123456 [status r mm_ops_gc_floor]
        r debug reload
        assert_equal 123456 [status r mm_ops_gc_floor]
        r bgrewriteaof
        waitForBgrewriteaof r
        restart_server 0 true false
        assert_equal 123456 [status r mm_ops_gc_floor]
    }
}

start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    test {MM ops: with a higher GC floor on the peer, an element without a clock that only the local key has stays} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A hset f:u p 1
        $B hset f:u u 1
        foreach n [list $A $B] {
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
        }
        assert_equal OK [$A debug mm-ops-gc 5000]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $B master_link_status] eq {up}} else {fail "no link"}
        wait_for_condition 50 100 {[status $B mm_merge_in_progress] == 0} else {fail "the merge does not end"}
        assert_equal {p 1 u 1} [lsort -stride 2 [$B hgetall f:u]]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    test {MM ops: with a higher GC floor on the peer, keys without clocks and without logs keep the merge rules without clocks} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A set f:v1 y
        $B set f:v1 x
        $A hset f:v2 e x
        $B hset f:v2 e y
        foreach n [list $A $B] {
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
        }
        $A incrby f:cnt 1
        $B incrby f:cnt 2
        assert_morethan [status $A mm_ops_entries] 0
        assert_equal OK [$A debug mm-ops-gc 5000]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $B master_link_status] eq {up}} else {fail "no link"}
        wait_for_condition 50 100 {[status $B mm_merge_in_progress] == 0} else {fail "the merge does not end"}
        assert_equal y [$B hget f:v2 e]
        assert_equal x [$B get f:v1]
        assert_equal 3 [$B get f:cnt]
    }
}
}

# mvcc-tombstone-max-age 0: as above, the GC does not move the floor after the restart.
start_server {tags {"repl external:skip"} overrides {active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0}} {
    test {MM ops: a restart from the RDB keeps the GC floor} {
        assert_equal OK [r debug mm-ops-gc 777]
        r save
        restart_server 0 true false
        assert_equal 777 [status r mm_ops_gc_floor]
    }
}

# Logs of partial writes on both sides of a full sync with merge: counter writes of a string and of a hash field, and
# APPEND of one key, in rounds on A and B, so the clocks of the two logs interleave. multi-master-merge-step-delay
# makes each step of the merge slow (a sleep for each 1024 steps), so a step that does not process events stops the
# event loop of B for more than 500 ms: each step has at least 40000 entries.
proc mm_merge_probe {B done_script} {
    set seen 0
    set max_ms 0
    set done 0
    set deadline [expr {[clock milliseconds] + 120000}]
    while {[clock milliseconds] < $deadline} {
        set t [clock milliseconds]
        set info [$B info replication multimaster]
        set d [expr {[clock milliseconds] - $t}]
        if {$d > $max_ms} { set max_ms $d }
        if {[string match {*mm_merge_in_progress:1*} $info]} { set seen 1 }
        if {[string match {*master_link_status:up*} $info] && [string match {*mm_merge_in_progress:0*} $info] &&
            [uplevel 1 $done_script]} {
            set done 1
            break
        }
    }
    list $done $seen $max_ms
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: each step of a full sync merge of long logs processes events, and the merge sums the counter writes of a run} {
        set A [srv -1 client]
        set B [srv 0 client]
        set nc 5000
        set na 10000
        foreach node [list $A $B] {
            $node select 9
            $node debug mm-gc-pause 1
            $node set big:c 0
            $node hset big:h f 0
            $node set big:s x
        }
        for {set r 0} {$r < 4} {incr r} {
            foreach node [list $A $B] {
                $node eval {for i = 1, tonumber(ARGV[1]) do
                    redis.call('INCRBY', KEYS[1], 1)
                    redis.call('HINCRBY', KEYS[2], 'f', 2)
                end
                for i = 1, tonumber(ARGV[2]) do redis.call('APPEND', KEYS[3], 'y') end} 3 big:c big:h big:s $nc $na
            }
        }
        assert_equal [expr {8 * $nc + 4 * $na}] [status $B mm_ops_entries]
        set summed [status $B mm_ops_summed]
        $B config set multi-master-merge-step-delay 16000
        $B replicaof add [srv -1 host] [srv -1 port]
        lassign [mm_merge_probe $B {expr {![catch {$B get big:c} c] && $c == 8 * $nc}}] done seen max_ms
        $B config set multi-master-merge-step-delay 0
        assert_equal 1 $done
        assert_equal 1 $seen
        if {!$::valgrind} { assert_lessthan $max_ms 400 }
        assert_equal [expr {16 * $nc}] [$B hget big:h f]
        assert_equal [expr {1 + 8 * $na}] [$B strlen big:s]
        assert_equal [expr {32 * $nc}] [expr {[status $B mm_ops_summed] - $summed}]
        assert_equal OK [$B debug mm-digest-check]
    }
}
}

# Slow steps: multi-master-merge-step-delay 600000 is about 0.6 ms for each step of the merge (an entry of a log that
# runs a command on a long string). A merge that checks the time only each 1024 steps stops the events of B for about
# 600 ms each time.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync merge of log entries that are slow to apply processes events often} {
        set A [srv -1 client]
        set B [srv 0 client]
        foreach node [list $A $B] {
            $node select 9
            $node debug mm-gc-pause 1
            $node set slow:s x
        }
        for {set r 0} {$r < 4} {incr r} {
            foreach node [list $A $B] {
                $node eval {for i = 1, tonumber(ARGV[1]) do redis.call('APPEND', KEYS[1], 'y') end} 1 slow:s 400
            }
        }
        $B config set multi-master-merge-step-delay 600000
        $B replicaof add [srv -1 host] [srv -1 port]
        lassign [mm_merge_probe $B {expr {![catch {$B strlen slow:s} n] && $n == 1 + 3200}}] done seen max_ms
        $B config set multi-master-merge-step-delay 0
        assert_equal 1 $done
        assert_equal 1 $seen
        if {!$::valgrind} { assert_lessthan $max_ms 300 }
        assert_equal OK [$B debug mm-digest-check]
    }
}
}

# The entries that are older than the GC floor go at the start of a merge, with the events of the merge between them.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync merge frees the log entries that are older than the GC floor and processes events} {
        set A [srv -1 client]
        set B [srv 0 client]
        foreach node [list $A $B] {
            $node select 9
            $node debug mm-gc-pause 1
        }
        $A set old:s x
        $B set old:s x
        $B eval {for i = 1, tonumber(ARGV[1]) do redis.call('APPEND', KEYS[1], 'y') end} 1 old:s 3000
        $B debug mm-ops-gc [expr {[clock microseconds] + 1000000}] step
        set n [status $B mm_ops_entries]
        assert_morethan $n 1500
        $B config set multi-master-merge-step-delay 600000
        $B replicaof add [srv -1 host] [srv -1 port]
        lassign [mm_merge_probe $B {expr {[status $B mm_ops_entries] < $n}}] done seen max_ms
        $B config set multi-master-merge-step-delay 0
        assert_equal 1 $done
        assert_equal 1 $seen
        if {!$::valgrind} { assert_lessthan $max_ms 300 }
        assert_equal OK [$B debug mm-digest-check]
    }
}
}

# The undo of a write of a long string on the loaded value of the peer changes the value in place: a full sync merge of
# 20000 APPEND to a string of 8 MB does not copy the string for each entry (20000 copies take more than 10 seconds).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync merge undoes the APPEND writes of a long string in place} {
        set A [srv -1 client]
        set B [srv 0 client]
        set n 20000
        foreach node [list $A $B] {
            $node select 9
            $node debug mm-gc-pause 1
        }
        $A setrange long:s [expr {8 * 1024 * 1024 - 1}] x
        $A eval {for i = 1, tonumber(ARGV[1]) do redis.call('APPEND', KEYS[1], 'y') end} 1 long:s $n
        $B append long:s z
        set t0 [clock milliseconds]
        $B replicaof add [srv -1 host] [srv -1 port]
        lassign [mm_merge_probe $B {expr {[$B strlen long:s] == 8 * 1024 * 1024 + $n + 1}}] done seen max_ms
        assert_equal 1 $done
        if {!$::valgrind} { assert_lessthan [expr {[clock milliseconds] - $t0}] 5000 }
        assert_equal OK [$B debug mm-digest-check]
    }
}
}

# The merge of the logs of one key is linear in their length: the peer entries go into the kept local entries in one
# pass. Two pairs of nodes with 3000000 counter writes on each node: in the first pair the entries of the peer are all
# older than the local entries, in the second pair all newer. An insert of each entry at its place takes seconds more
# for older entries (each insert moves the start of each later block of the log). A run of counter writes that the
# merge sums has at most 1024 entries, so the merge processes events between runs also for one key.
start_server {tags {"repl external:skip large-memory"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM ops: a full sync merge of the logs of one key is linear when the peer entries are older, and processes events} {
        set n 3000000
        set ms {}
        foreach {pa pb first} {-3 -2 a -1 0 b} {
            set A [srv $pa client]
            set B [srv $pb client]
            foreach node [list $A $B] {
                $node select 9
                $node debug mm-gc-pause 1
            }
            set order [expr {$first eq {a} ? [list $A $B] : [list $B $A]}]
            foreach node $order {
                $node eval {for i = 1, tonumber(ARGV[1]) do redis.call('INCRBY', KEYS[1], 1) end} 1 one:c $n
            }
            set t0 [clock milliseconds]
            $B replicaof add [srv $pa host] [srv $pa port]
            lassign [mm_merge_probe $B {expr {![catch {$B get one:c} c] && $c == 2 * $n}}] done seen max_ms
            assert_equal 1 $done
            lappend ms [expr {[clock milliseconds] - $t0}]
            if {!$::valgrind} { assert_lessthan $max_ms 400 }
            $B replicaof no one
            foreach node [list $A $B] { $node flushall }
        }
        lassign $ms older newer
        if {!$::valgrind} { assert_lessthan $older [expr {$newer * 3 / 2 + 1000}] }
    }
}
}
}
}

# The frames of these tests have a clock 5 s after the wall time, so they have their own server.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9
    r debug mm-gc-pause 1
    set peer [mmo_peer 0]

    test {MM ops: a late range write or APPEND before entries that ran before a newer TTL write keeps the value and the TTL of the clock order} {
        foreach {name late tail} {
            r {OP SETRANGE 0 X} {{200 OP SETRANGE 0 YZ} {250 OP SETRANGE 4 Q} {300 OP SETBIT 63 1}}
            a {OP APPEND X} {{200 OP APPEND Y} {300 OP APPEND Z}}
        } {
            set t [expr {[clock microseconds] + 5000000}]
            set at [expr {[clock milliseconds] + 2000}]
            set tl {}
            foreach f $tail { lappend tl "[expr {$t + [lindex $f 0]}] [lrange $f 1 end]" }
            set lf "[expr {$t + 150}] $late"
            mmo_apply $peer o:ttc$name:ref [concat [list "$t SET KEY abcdefgh" $lf] $tl]
            r pexpireat o:ttc$name:ref $at
            mmo_apply $peer o:ttc$name [concat [list "$t SET KEY abcdefgh"] $tl]
            r pexpireat o:ttc$name $at
            set cm [status r mm_ops_commuted]
            mmo_apply $peer o:ttc$name [list $lf]
            assert_equal [expr {$cm + 1}] [status r mm_ops_commuted]
            assert_equal [mmo_state r o:ttc$name:ref] [mmo_state r o:ttc$name]
            assert_equal $at [r pexpiretime o:ttc$name]
        }
        assert_equal YZcdQfgi [r get o:ttcr]
        assert_equal abcdefghXYZ [r get o:ttca]
    }

    test {MM ops: a late range write past the string size limit does not change the old length of the newer entries} {
        r config set proto-max-bulk-len 1048576
        set big [string repeat a 1048571]
        set t [expr {[clock microseconds] + 5000000}]
        mmo_apply $peer o:limg [list "$t SET KEY $big" "[expr {$t + 300}] OP SETBIT 0 1" "[expr {$t + 200}] OP SETRANGE 1048575 xy"]
        r debug mm-ops-gc [expr {$t + 250}]
        mmo_apply $peer o:limg [list "[expr {$t + 260}] OP APPEND q"]
        r config set proto-max-bulk-len 536870912
        assert_equal 1048572 [r strlen o:limg]
        assert_equal aq [r getrange o:limg 1048570 -1]
        assert_equal 225 [r bitfield_ro o:limg GET u8 0]
    }
}

# The table of the logs grows with each new key. A save right after a new log iterates the table while it rehashes, and
# the encode of each log looks it up.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]

    test {MM ops: SAVE and DEBUG RELOAD right after a new log of partial writes, while the table of the logs rehashes} {
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        set rd [valkey_deferring_client -1]
        $rd select 9
        $rd read
        for {set i 0} {$i < 300} {incr i} {
            $rd incr o:save:$i
            $rd save
            assert_equal 1 [$rd read]
            assert_equal OK [$rd read]
        }
        for {set i 300} {$i < 340} {incr i} {
            $rd incr o:save:$i
            $rd debug reload
            assert_equal 1 [$rd read]
            assert_equal OK [$rd read]
        }
        $rd close
        wait_for_digest_match [list $A $B]
        assert_equal 1 [$B get o:save:339]
    }
}
}

# Frames as one pipeline that the server reads in a few input batches (mmo_apply_bulk), with a plain replica.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no appendonly yes aof-use-rdb-preamble no}} {
    set R [srv -1 client]
    set M [srv 0 client]
    $R select 9
    $M select 9
    $M debug mm-gc-pause 1
    $R debug mm-gc-pause 1
    $R replicaof [srv 0 host] [srv 0 port]
    wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the replica did not connect"}

    test {MM ops: the late frames of one input batch apply with one rewind of their key} {
        set t [expr {[clock microseconds] + 5000000}]
        set frames [list "$t SET KEY 0"]
        for {set i 1} {$i <= 3000} {incr i} {lappend frames "[expr {$t + 2 * $i}] OP INCRBYFLOAT 1.5"}
        mmo_apply_bulk o:batch $frames
        set rw [s mm_ops_rewinds]
        set undone [s mm_ops_undone]
        set batched [s mm_ops_batched]
        set late {}
        for {set i 1} {$i <= 600} {incr i} {lappend late "[expr {$t + 8 * $i + 1}] OP INCRBYFLOAT 0.25"}
        mmo_apply_bulk o:batch $late
        assert_equal 4650 [$M get o:batch]
        assert_lessthan [expr {[s mm_ops_rewinds] - $rw}] 60
        assert_lessthan [expr {[s mm_ops_undone] - $undone}] [expr {3000 * 60}]
        assert_morethan [expr {[s mm_ops_batched] - $batched}] 540
        assert_equal OK [$M debug mm-ops-check]
        wait_for_condition 100 100 {[$R get o:batch] eq {4650}} else {fail "the replica did not apply the frames"}
    }

    test {MM ops: the frames of other keys, PING and REPLCONF in an input batch do not apply the late frames of a key one at a time} {
        set t [expr {[clock microseconds] + 5000000}]
        set frames [list "$t SET KEY 0"]
        for {set i 1} {$i <= 3000} {incr i} {lappend frames "[expr {$t + 2 * $i}] OP INCRBYFLOAT 1.5"}
        mmo_apply_bulk o:mixed $frames
        set rw [s mm_ops_rewinds]
        set batched [s mm_ops_batched]
        set c [valkey_deferring_client]
        $c select 9
        $c read
        $c replconf capa rreplay-peer
        $c read
        for {set i 1} {$i <= 300} {incr i} {
            set fr [mmo_frame o:mixed "[expr {$t + 8 * $i + 1}] OP INCRBYFLOAT 0.25"]
            $c rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
            set fr [mmo_frame o:other "[expr {$t + 100000 + $i}] SET KEY $i"]
            $c rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
            $c ping
            $c replconf listening-port 0
        }
        $c get o:mixed
        set replies {}
        for {set i 0} {$i <= 1200} {incr i} {lappend replies [$c read]}
        assert_morethan [lsearch -exact $replies 4575] -1
        $c close
        assert_equal 4575 [$M get o:mixed]
        assert_equal 300 [$M get o:other]
        assert_lessthan [expr {[s mm_ops_rewinds] - $rw}] 30
        assert_morethan [expr {[s mm_ops_batched] - $batched}] 270
        assert_equal OK [$M debug mm-ops-check]
        wait_for_condition 100 100 {[$R get o:mixed] eq {4575}} else {fail "the replica did not apply the frames"}
    }

    test {MM ops: late range writes of one input batch that commute with a long overlap take one rewind} {
        set t [expr {[clock microseconds] + 5000000}]
        set frames [list "$t SET KEY [string repeat a 32]"]
        for {set i 1} {$i <= 3000} {incr i} {lappend frames "[expr {$t + 10 * $i}] OP SETRANGE 0 [format %08d $i]"}
        set late {}
        for {set i 1} {$i <= 200} {incr i} {lappend late "[expr {$t + 10 * $i + 5}] OP SETRANGE 2 [format z%03d $i]"}
        mmo_apply_bulk o:ov-seq [lsort -integer -index 0 [concat $frames $late]]
        mmo_apply_bulk o:ov $frames
        set undone [s mm_ops_undone]
        mmo_apply_bulk o:ov $late
        assert_equal [$M get o:ov-seq] [$M get o:ov]
        assert_lessthan [expr {[s mm_ops_undone] - $undone}] 40000
        assert_equal OK [$M debug mm-ops-check]
        wait_for_condition 100 100 {[$R get o:ov] eq [$M get o:ov-seq]} else {fail "the replica differs"}
    }

    test {MM ops: the late APPEND writes of one input batch that commute with a long log stop at the work of one rewind} {
        set t [expr {[clock microseconds] + 5000000}]
        set n 20000
        set frames [list "$t SET KEY [string repeat a 32]"]
        for {set i 1} {$i <= $n} {incr i} {lappend frames "[expr {$t + 10 * $i}] OP APPEND x"}
        lappend frames "[expr {$t + 10 * $n + 10}] OP SETRANGE 0 b"
        set late {}
        for {set i 1} {$i <= 300} {incr i} {lappend late "[expr {$t + 10 * $i + 5}] OP APPEND y"}
        mmo_apply_bulk o:sc-seq [lsort -integer -index 0 [concat $frames $late]]
        mmo_apply_bulk o:sc $frames
        set scanned [s mm_ops_scanned]
        set batched [s mm_ops_batched]
        mmo_apply_bulk o:sc $late
        assert_equal [$M get o:sc-seq] [$M get o:sc]
        assert_morethan [expr {[s mm_ops_batched] - $batched}] 0
        assert_lessthan [expr {[s mm_ops_scanned] - $scanned}] [expr {400 * $n}]
        assert_equal OK [$M debug mm-ops-check]
        wait_for_condition 100 100 {[$R get o:sc] eq [$M get o:sc-seq]} else {fail "the replica differs"}
    }

    test {MM ops: an input batch of a peer link ends when the rewinds of its late frames reach the hard cost} {
        set t [expr {[clock microseconds] + 5000000}]
        set n 70000
        set late {}
        for {set k 0} {$k < 4} {incr k} {
            set frames [list "$t SET KEY [string repeat a 32]"]
            for {set i 1} {$i <= $n} {incr i} {lappend frames "[expr {$t + 10 * $i}] OP APPEND x"}
            mmo_apply_bulk o:bc$k $frames
            foreach f [list "[expr {$t + 15}] OP SETRANGE 1 z$k" "[expr {$t + 25}] OP APPEND y$k"] {lappend late [mmo_frame o:bc$k $f]}
        }
        set slices [s mm_link_slices]
        set c [valkey_deferring_client 0]
        $c select 9
        $c read
        $c replconf capa rreplay-peer
        $c read
        foreach fr $late {$c rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]}
        $c flush
        foreach fr $late {$c read}
        $c close
        assert_morethan_equal [expr {[s mm_link_slices] - $slices}] 1
        for {set k 0} {$k < 4} {incr k} {
            set want [string replace [string repeat a 32] 1 [string length z$k] z$k]
            append want xxy$k [string repeat x [expr {$n - 2}]]
            assert_equal $want [$M get o:bc$k]
        }
        assert_equal OK [$M debug mm-ops-check]
    }

    test {MM ops: the late frames of keys with logs longer than the batch cost share one rewind of each key} {
        set t [expr {[clock microseconds] + 5000000}]
        set n 34000
        set late {}
        for {set k 0} {$k < 2} {incr k} {
            set frames [list "$t SET KEY [string repeat a 32]"]
            for {set i 1} {$i <= $n} {incr i} {lappend frames "[expr {$t + 10 * $i}] OP APPEND x"}
            set mine {}
            for {set i 30} {$i >= 1} {incr i -1} {lappend mine "[expr {$t + 10 * $i + 5}] OP SETRANGE 100 z$i"}
            mmo_apply_bulk o:lt-seq$k [lsort -integer -index 0 [concat $frames $mine]]
            mmo_apply_bulk o:lt$k $frames
            lappend late $mine
        }
        set rw [s mm_ops_rewinds]
        set c [valkey_deferring_client 0]
        $c select 9
        $c read
        $c replconf capa rreplay-peer
        $c read
        for {set i 0} {$i < 30} {incr i} {
            for {set k 0} {$k < 2} {incr k} {
                set fr [mmo_frame o:lt$k [lindex $late $k $i]]
                $c rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
            }
        }
        $c flush
        for {set i 0} {$i < 60} {incr i} {$c read}
        $c close
        assert_lessthan [expr {[s mm_ops_rewinds] - $rw}] 10
        for {set k 0} {$k < 2} {incr k} {assert_equal [$M get o:lt-seq$k] [$M get o:lt$k]}
        assert_equal OK [$M debug mm-ops-check]
        wait_for_condition 100 100 {[$R get o:lt1] eq [$M get o:lt-seq1]} else {fail "the replica differs"}
    }

    test {MM ops: a full write in an input batch after late frames of its key gives the value of the clock order} {
        set t [expr {[clock microseconds] + 5000000}]
        set frames [list "$t SET KEY [string repeat a 32]"]
        for {set i 1} {$i <= 100} {incr i} {lappend frames "[expr {$t + 10 * $i}] OP APPEND [format %03d $i]"}
        set late {}
        for {set i 1} {$i <= 50} {incr i} {lappend late "[expr {$t + 10 * $i + 5}] OP SETRANGE [expr {$i % 30}] z"}
        lappend late "[expr {$t + 503}] SET KEY full" "[expr {$t + 1003}] OP APPEND +"
        set all [lsort -integer -index 0 [concat $frames $late]]
        mmo_apply_bulk o:fw-seq $all
        mmo_apply_bulk o:fw $frames
        mmo_apply_bulk o:fw $late
        assert_equal [$M get o:fw-seq] [$M get o:fw]
        assert_equal OK [$M debug mm-ops-check]
        wait_for_condition 100 100 {[$R get o:fw] eq [$M get o:fw-seq]} else {fail "the replica differs"}
    }

    test {MM ops: the late full writes and late partial writes of a key in one input batch apply with one rewind of the key} {
        set t [expr {[clock microseconds] + 5000000}]
        set far [expr {$t / 1000 + 3600000}]
        set frames [list "$t SET KEY [string repeat a 16]"]
        for {set i 1} {$i <= 200} {incr i} {lappend frames "[expr {$t + 10 * $i}] OP APPEND x"}
        set late {}
        for {set i 20} {$i >= 1} {incr i -1} {
            lappend late "[expr {$t + 10 * $i + 3}] SET KEY v$i[expr {$i == 20 ? " PXAT $far" : ""}]"
            lappend late "[expr {$t + 10 * $i + 5}] OP SETRANGE 0 z$i"
        }
        mmo_apply_bulk o:fb-seq [lsort -integer -index 0 [concat $frames $late]]
        mmo_apply_bulk o:fb $frames
        set rw [s mm_ops_rewinds]
        mmo_apply_one_batch [lmap f $late {list o:fb $f}]
        wait_for_condition 100 50 {[s mm_ops_pending_keys] == 0} else {fail "pending keys remain"}
        assert_equal 1 [expr {[s mm_ops_rewinds] - $rw}]
        assert_equal [list string z20[string repeat x 180] $far] [mmo_value $M o:fb-seq]
        assert_equal [mmo_value $M o:fb-seq] [mmo_value $M o:fb]
        assert_equal OK [$M debug mm-ops-check]
        wait_for_condition 100 100 {[mmo_value $R o:fb] eq [mmo_value $M o:fb-seq]} else {fail "the replica differs"}
        $M debug loadaof
        $M select 9
        assert_equal [mmo_value $M o:fb-seq] [mmo_value $M o:fb]
    }

    test {MM ops: the late full writes, TTL writes, deletes and partial writes of two keys in one input batch apply with one rewind of each key} {
        set t [expr {[clock microseconds] + 5000000}]
        set far [expr {$t / 1000 + 3600000}]
        set kfs {}
        foreach k {0 1} {
            set frames [list "$t SET KEY [string repeat a 16]"]
            for {set i 1} {$i <= 200} {incr i} {lappend frames "[expr {$t + 10 * $i}] OP APPEND x"}
            set late {}
            for {set i 10} {$i >= 1} {incr i -1} {
                lappend late [expr {$k == 1 && $i == 5 ? "[expr {$t + 10 * $i + 3}] DEL KEY" : "[expr {$t + 10 * $i + 3}] SET KEY v$i"}]
                lappend late "[expr {$t + 10 * $i + 5}] OP SETRANGE 0 z$i"
            }
            if {$k == 0} {lappend late "[expr {$t + 107}] PEXPIREAT KEY $far"}
            mmo_apply_bulk o:fc$k-seq [lsort -integer -index 0 [concat $frames $late]]
            mmo_apply_bulk o:fc$k $frames
            set late$k $late
        }
        foreach a $late0 b $late1 {
            if {$a ne {}} {lappend kfs [list o:fc0 $a]}
            if {$b ne {}} {lappend kfs [list o:fc1 $b]}
        }
        set rw [s mm_ops_rewinds]
        mmo_apply_one_batch $kfs
        wait_for_condition 100 50 {[s mm_ops_pending_keys] == 0} else {fail "pending keys remain"}
        assert_equal 2 [expr {[s mm_ops_rewinds] - $rw}]
        assert_equal [list string z10[string repeat x 190] $far] [mmo_value $M o:fc0-seq]
        assert_equal [list string z10[string repeat x 190] -1] [mmo_value $M o:fc1-seq]
        foreach k {0 1} {assert_equal [mmo_value $M o:fc$k-seq] [mmo_value $M o:fc$k]}
        assert_equal OK [$M debug mm-ops-check]
        foreach k {0 1} {
            wait_for_condition 100 100 {[mmo_value $R o:fc$k] eq [mmo_value $M o:fc$k-seq]} else {fail "the replica differs for o:fc$k"}
        }
    }

    test {MM ops: string frames in a pipeline out of clock order give the value and the log of the clock order, also on a replica and after an AOF load} {
        set t [expr {[clock microseconds] + 5000000}]
        set frames [list "$t SET KEY [string repeat a 64]"]
        for {set i 1} {$i <= 400} {incr i} {
            set ts [expr {$t + $i * 10}]
            switch [expr {$i % 4}] {
                0 {lappend frames "$ts OP APPEND [format %03d $i]"}
                1 {lappend frames "$ts OP SETRANGE [expr {($i * 7) % 80}] z$i"}
                2 {lappend frames "$ts OP SETBIT [expr {($i * 13) % 700}] [expr {$i % 2}]"}
                3 {lappend frames "$ts OP BITFIELD INCRBY u8 [expr {($i * 11) % 600}] $i"}
            }
        }
        mmo_apply_bulk o:seq $frames
        set want [$M get o:seq]
        set base [lindex $frames 0]
        set rest [lrange $frames 1 end]
        set shuffled {}
        for {set c 0} {$c < 10} {incr c} {
            for {set i [expr {40 * (9 - $c)}]} {$i < 40 * (10 - $c)} {incr i} {lappend shuffled [lindex $rest $i]}
        }
        set batched [s mm_ops_batched]
        mmo_apply_bulk o:mix [concat [list $base] $shuffled]
        assert_morethan [s mm_ops_batched] $batched
        assert_equal $want [$M get o:mix]
        assert_equal [$M debug mm-ops-check] OK
        assert_equal OK [$M debug mm-digest-check]
        wait_for_condition 100 100 {[$R get o:mix] eq $want} else {fail "the replica differs"}
        set entries [s mm_ops_entries]
        $M debug loadaof
        $M select 9
        assert_equal $want [$M get o:mix]
        assert_equal $entries [s mm_ops_entries]
        set late {}
        for {set i 0} {$i < 50} {incr i} {lappend late "[expr {$t + 5 + $i * 20}] OP APPEND -"}
        mmo_apply_bulk o:seq $late
        mmo_apply_bulk o:mix $late
        assert_equal [$M get o:seq] [$M get o:mix]
        assert_equal OK [$M debug mm-ops-check]
    }
}
}

# The links of one event loop iteration (mm_link_iteration_max_rewinds): the pending frames of the links apply one key at
# a time in the rest of the slice of an iteration, so the second rewind waits for a later iteration. The test turns the
# direct rewind off, so the rewind of each key takes longer than one slice (mm_link_iteration_max_us of the first
# rewind). Each key has more than 32768 newer entries, so its late frame goes on hold (mm_ops_holds) and both links run
# their command in the same iteration; the rewinds then apply in the pending slices (the share rule of the slice is
# checked in the next test). The check counts the rewinds of an iteration, not its time: a stop of the host in an
# iteration makes its time longer, but not its rewinds.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9
    r debug mm-gc-pause 1

    test {MM ops: the rewinds of two peer links with input in one event loop iteration run in two iterations} {
        assert_equal OK [r debug mm-ops-rewind-direct 0]
        set t [expr {[clock microseconds] + 5000000}]
        set n 60000
        for {set k 0} {$k < 3} {incr k} {
            set frames [list "$t SET KEY [string repeat a 32]"]
            for {set i 1} {$i <= $n} {incr i} {lappend frames "[expr {$t + 10 * $i}] OP APPEND x"}
            mmo_apply_bulk o:st$k $frames
        }
        set rw [s mm_ops_rewinds]
        mmo_apply_bulk o:st2 [list "[expr {$t + 15}] OP SETRANGE 100 z"]
        assert_equal 1 [expr {[s mm_ops_rewinds] - $rw}]
        assert_equal 1 [s mm_link_iteration_max_rewinds]
        assert_morethan [s mm_link_iteration_max_us] 20000
        set links {}
        for {set k 0} {$k < 2} {incr k} {
            set c [valkey_deferring_client]
            $c select 9
            $c read
            $c replconf capa rreplay-peer
            $c read
            lappend links $c
        }
        set sleeper [valkey_deferring_client]
        $sleeper debug sleep 0.5
        $sleeper flush
        after 100
        for {set k 0} {$k < 2} {incr k} {
            set c [lindex $links $k]
            set fr [mmo_frame o:st$k "[expr {$t + 15}] OP SETRANGE 100 z"]
            $c rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
            $c flush
        }
        assert_equal OK [$sleeper read]
        foreach c $links {$c read; $c close}
        $sleeper close
        assert_equal 3 [expr {[s mm_ops_rewinds] - $rw}]
        assert_equal 1 [s mm_link_iteration_max_rewinds]
        for {set k 0} {$k < 3} {incr k} {assert_equal [string range [r get o:st2] 0 120] [string range [r get o:st$k] 0 120]}
        assert_equal OK [r debug mm-ops-check]
        assert_equal OK [r debug mm-ops-rewind-direct 1]
    }
}

# A link has no share of the slice of an event loop iteration that the links before it used
# (replicationMMLinkSliceEnds()): it stops before its first command and goes first in the next iteration. A late HSET of
# a hash field before newer HINCRBY entries of the field does not wait in the pending frames of its key (only string
# writes do, mmOpsFlushPendingUntil()), so its rewind runs in the command, and a key without pending frames never goes
# on hold. The test turns the direct rewind off, so the rewind of each key takes longer than one slice. Without the
# rule the second link had its share (the slice divided by the links), ran its command and its rewind in the same
# iteration, and the links of one iteration so had two slices and more. The check counts the rewinds of an iteration
# (mm_link_iteration_max_rewinds), not its time.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9
    r debug mm-gc-pause 1

    test {MM ops: a peer link has no share of the slice of an event loop iteration that the links before it used} {
        assert_equal OK [r debug mm-ops-rewind-direct 0]
        set t [expr {[clock microseconds] + 5000000}]
        set n 30000
        for {set k 0} {$k < 3} {incr k} {
            set frames [list "$t HSET KEY f 0"]
            for {set i 1} {$i <= $n} {incr i} {lappend frames "[expr {$t + 10 * $i}] OP HINCRBY f 1"}
            mmo_apply_bulk o:sh$k $frames
        }
        set rw [s mm_ops_rewinds]
        mmo_apply_bulk o:sh2 [list "[expr {$t + 15}] HSET KEY f 7"]
        assert_equal 1 [expr {[s mm_ops_rewinds] - $rw}]
        assert_equal 1 [s mm_link_iteration_max_rewinds]
        assert_morethan [s mm_link_iteration_max_us] 20000
        assert_equal 0 [s mm_ops_holds]
        set links {}
        for {set k 0} {$k < 2} {incr k} {
            set c [valkey_deferring_client]
            $c select 9
            $c read
            $c replconf capa rreplay-peer
            $c read
            lappend links $c
        }
        set slices [s mm_link_slices]
        set sleeper [valkey_deferring_client]
        $sleeper debug sleep 0.5
        $sleeper flush
        after 100
        for {set k 0} {$k < 2} {incr k} {
            set c [lindex $links $k]
            set fr [mmo_frame o:sh$k "[expr {$t + 15}] HSET KEY f 7"]
            $c rreplay [lindex $fr 0] 9 [incr ::mmo_rid] [lindex $fr 1] {*}[lrange $fr 2 end]
            $c flush
        }
        assert_equal OK [$sleeper read]
        foreach c $links {$c read; $c close}
        $sleeper close
        assert_equal 3 [expr {[s mm_ops_rewinds] - $rw}]
        assert_equal 1 [s mm_link_iteration_max_rewinds]
        assert_morethan [s mm_link_slices] $slices
        assert_equal 0 [s mm_ops_holds]
        for {set k 0} {$k < 3} {incr k} {assert_equal [expr {$n + 6}] [r hget o:sh$k f]}
        assert_equal OK [r debug mm-ops-check]
        assert_equal OK [r debug mm-ops-rewind-direct 1]
    }
}

# The links of one event loop turn (mm_link_turn_max_cmds): the links that go on with their input before the sleep of a
# turn have only the rest of the slice that the file events of the turn used. Before, they had a new slice, so the links
# had two slices in one turn (8 frames, 40 ms). Each frame sleeps 5 ms (multi-master-apply-delay), so a turn of one
# slice of 20 ms, the share of a link and its last frame (35 ms) runs at most 7 frames. The check counts frames, not
# time: a stop of the host in a turn makes the time of the turn longer (mm_link_turn_max_us), but the frames fewer.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9

    test {MM ops: the peer links of one event loop turn share one time slice, also the links that go on before the sleep} {
        set links {}
        for {set k 0} {$k < 2} {incr k} {
            set c [valkey_deferring_client]
            $c select 9
            $c read
            $c replconf capa rreplay-peer
            $c read
            lappend links $c
        }
        assert_lessthan_equal [s mm_link_turn_max_cmds] 7
        set slices [s mm_link_slices]
        r config set multi-master-apply-delay 5000
        set sleeper [valkey_deferring_client]
        $sleeper debug sleep 0.5
        $sleeper flush
        after 100
        set t [expr {[clock microseconds] + 5000000}]
        set rids {}
        for {set k 0} {$k < 2} {incr k} {
            set c [lindex $links $k]
            set ids {}
            for {set i 0} {$i < 20} {incr i} {
                set fr [mmo_frame o:turn:$k:$i "[expr {$t + 100 * $i + $k}] SET KEY v$i"]
                lappend ids [incr ::mmo_rid]
                $c rreplay [lindex $fr 0] 9 $::mmo_rid [lindex $fr 1] {*}[lrange $fr 2 end]
            }
            $c flush
            lappend rids $ids
        }
        assert_equal OK [$sleeper read]
        $sleeper close
        for {set k 0} {$k < 2} {incr k} {
            mm_peer_acks [lindex $links $k] [lindex $rids $k]
            [lindex $links $k] close
        }
        r config set multi-master-apply-delay 0
        assert_equal 40 [llength [r keys o:turn:*]]
        assert_range [s mm_link_turn_max_cmds] 2 7
        assert_morethan [s mm_link_slices] [expr {$slices + 2}]
    }
}

# The value of a key o:sl* (SET of 32 bytes "a" at t, APPEND "x" at t + 10 * i for i in 1..n) with the late SETRANGE
# writes in late ({offset-from-t off value}, in clock order).
proc mmo_sl_want {n late} {
    set s [string repeat a 32]
    set done 0
    foreach l $late {
        lassign $l c off v
        set before [expr {$c / 10}]
        append s [string repeat x [expr {$before - $done}]]
        set done $before
        if {[string length $s] < $off} {append s [string repeat \x00 [expr {$off - [string length $s]}]]}
        set s "[string range $s 0 [expr {$off - 1}]]$v[string range $s [expr {$off + [string length $v]}] end]"
    }
    append s [string repeat x [expr {$n - $done}]]
    return $s
}

# Send the late frames of the keys in one write, so the server reads them in one input batch. Return their replay ids.
proc mmo_sl_send {c keys late} {
    set buf {}
    set rids {}
    foreach k $keys {
        lassign $late c0 off v
        set fr [mmo_frame o:sl$k "[expr {$::mmo_sl_t + $c0}] OP SETRANGE $off $v$k"]
        lappend rids [incr ::mmo_rid]
        append buf [formatCommand rreplay [lindex $fr 0] 9 $::mmo_rid [lindex $fr 1] {*}[lrange $fr 2 end]]
    }
    $c write $buf
    $c flush
    return $rids
}

# The pending frames of one input batch apply one key at a time in the slices of more than one event loop iteration
# (mm_ops_pending_keys), and client commands, a link drop and a plain replica see the result of the clock order. The
# first test turns the direct rewind off, so the rewind of each key takes longer than one slice (one key in each
# iteration). It counts the rewinds of an iteration (mm_link_iteration_max_rewinds), not its time: a stop of the host in
# an iteration makes its time longer, but not its rewinds. The link can stop its input at the end of a slice before it
# read all frames of the batch, so the other tests keep the frames pending (DEBUG MM-OPS-HOLD) until the
# node has all of them.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no appendonly yes aof-use-rdb-preamble no}} {
    set R [srv -1 client]
    set M [srv 0 client]
    $R select 9
    $M select 9
    $M debug mm-gc-pause 1
    $R debug mm-gc-pause 1
    $R replicaof [srv 0 host] [srv 0 port]
    wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the replica did not connect"}
    set ::mmo_sl_t [expr {[clock microseconds] + 5000000}]
    set n 40000
    set late {}
    for {set k 0} {$k < 6} {incr k} {
        set frames [list "$::mmo_sl_t SET KEY [string repeat a 32]"]
        for {set i 1} {$i <= $n} {incr i} {lappend frames "[expr {$::mmo_sl_t + 10 * $i}] OP APPEND x"}
        mmo_apply_bulk o:sl$k $frames
        lappend late {}
    }

    test {MM ops: the late frames of one input batch on many keys with long logs apply over more than one event loop iteration} {
        assert_equal OK [$M debug mm-ops-rewind-direct 0]
        set rw [s mm_ops_rewinds]
        set c [mmo_peer 0]
        mmo_apply $c o:sl5 [list "[expr {$::mmo_sl_t + 15}] OP SETRANGE 100 z5"]
        $c close
        assert_equal 1 [expr {[s mm_ops_rewinds] - $rw}]
        assert_equal 1 [s mm_link_iteration_max_rewinds]
        assert_morethan [s mm_link_iteration_max_us] 20000
        set c [valkey_deferring_client 0]
        $c select 9
        $c read
        $c replconf capa rreplay-peer
        $c read
        mm_peer_acks $c [mmo_sl_send $c {0 1 2 3 4} {15 100 z}]
        $c close
        wait_for_condition 100 50 {[s mm_ops_rewinds] - $rw == 6} else {fail "the late frames did not apply"}
        assert_equal 1 [s mm_link_iteration_max_rewinds]
        for {set k 0} {$k < 6} {incr k} {
            lset late $k [list [list 15 100 z$k]]
            assert_equal [mmo_sl_want $n [lindex $late $k]] [$M get o:sl$k]
        }
        assert_equal OK [$M debug mm-ops-check]
        assert_equal OK [$M debug mm-ops-rewind-direct 1]
    }

    test {MM ops: a client read, a client write and MULTI/EXEC on keys with pending late frames see the frames} {
        set c [valkey_deferring_client 0]
        $c select 9
        $c read
        $c replconf capa rreplay-peer
        $c read
        set cl [valkey_deferring_client 0]
        $cl select 9
        $cl read
        assert_equal OK [$M debug mm-ops-hold 1]
        set rids [mmo_sl_send $c {0 1 2 3 4 5} {25 110 y}]
        wait_for_condition 1000 10 {[s mm_ops_pending_keys] == 6} else {fail "the late frames did not wait"}
        $cl get o:sl5
        $cl info
        $cl append o:sl5 !
        $cl get o:sl5
        $cl multi
        $cl get o:sl4
        $cl exec
        $cl flush
        for {set k 0} {$k < 6} {incr k} {
            lset late $k [concat [lindex $late $k] [list [list 25 110 y$k]]]
        }
        set want5 [mmo_sl_want $n [lindex $late 5]]
        assert_equal $want5 [$cl read]
        set info [$cl read]
        assert_morethan [getInfoProperty $info mm_ops_pending_keys] 0
        assert_equal [expr {[string length $want5] + 1}] [$cl read]
        assert_equal $want5! [$cl read]
        assert_equal OK [$cl read]
        assert_equal QUEUED [$cl read]
        assert_equal [list [mmo_sl_want $n [lindex $late 4]]] [$cl read]
        assert_equal OK [$M debug mm-ops-hold 0]
        mm_peer_acks $c $rids
        $c close
        $cl close
        wait_for_condition 100 50 {[s mm_ops_pending_keys] == 0} else {fail "pending keys remain"}
        for {set k 0} {$k < 5} {incr k} {assert_equal [mmo_sl_want $n [lindex $late $k]] [$M get o:sl$k]}
        assert_equal $want5! [$M get o:sl5]
        assert_equal OK [$M debug mm-ops-check]
    }

    test {MM ops: the pending late frames of a link that closes apply, also on a plain replica} {
        set c [valkey_deferring_client 0]
        $c select 9
        $c read
        $c replconf capa rreplay-peer
        $c read
        assert_equal OK [$M debug mm-ops-hold 1]
        mmo_sl_send $c {0 1 2 3 4} {35 120 w}
        wait_for_condition 1000 10 {[s mm_ops_pending_keys] == 5} else {fail "the late frames did not wait"}
        $c close
        assert_equal OK [$M debug mm-ops-hold 0]
        for {set k 0} {$k < 5} {incr k} {
            lset late $k [concat [lindex $late $k] [list [list 35 120 w$k]]]
        }
        wait_for_condition 100 50 {[s mm_ops_pending_keys] == 0} else {fail "pending keys remain after the link closed"}
        for {set k 0} {$k < 5} {incr k} {assert_equal [mmo_sl_want $n [lindex $late $k]] [$M get o:sl$k]}
        assert_equal OK [$M debug mm-ops-check]
        for {set k 0} {$k < 6} {incr k} {
            wait_for_condition 100 100 {[$R get o:sl$k] eq [$M get o:sl$k]} else {fail "the replica differs for o:sl$k"}
        }
    }

    # Each script ran one time before with no pending frame and called no command that can use any key, so it does not
    # wait for the pending frames of other keys.
    test {MM ops: a script applies the pending late frames of its declared keys and of the keys it reads, not of other keys} {
        set c [valkey_deferring_client 0]
        $c select 9
        $c read
        $c replconf capa rreplay-peer
        $c read
        set cl [valkey_deferring_client 0]
        $cl select 9
        $cl read
        $M eval {return redis.call('get', KEYS[1])} 1 o:sl4
        $M eval {return redis.call('get', 'o:sl3')} 0
        assert_equal OK [$M debug mm-ops-hold 1]
        set rids [mmo_sl_send $c {0 1 2 3 4} {45 130 v}]
        wait_for_condition 1000 10 {[s mm_ops_pending_keys] == 5} else {fail "the late frames did not wait"}
        $cl eval {return redis.call('get', KEYS[1])} 1 o:sl4
        $cl info multimaster
        $cl eval {return redis.call('get', 'o:sl3')} 0
        $cl flush
        for {set k 0} {$k < 5} {incr k} {
            lset late $k [concat [lindex $late $k] [list [list 45 130 v$k]]]
        }
        assert_equal [mmo_sl_want $n [lindex $late 4]] [$cl read]
        assert_morethan [getInfoProperty [$cl read] mm_ops_pending_keys] 0
        assert_equal [mmo_sl_want $n [lindex $late 3]] [$cl read]
        assert_equal OK [$M debug mm-ops-hold 0]
        mm_peer_acks $c $rids
        $c close
        $cl close
        wait_for_condition 100 50 {[s mm_ops_pending_keys] == 0} else {fail "pending keys remain"}
        for {set k 0} {$k < 5} {incr k} {assert_equal [mmo_sl_want $n [lindex $late $k]] [$M get o:sl$k]}
        assert_equal OK [$M debug mm-ops-check]
    }

    # A monitor polls LATENCY LATEST, SLOWLOG, CONFIG GET and CLIENT LIST, and a client sends WAIT, SCRIPT EXISTS and
    # FUNCTION LIST. These commands use only the state of the server: they apply no pending late frames, so the event
    # loop does not stop for the rewinds of all pending keys (no mm-pending-client latency event). DBSIZE reads the
    # keyspace: it applies all pending frames first.
    test {MM ops: a command that uses only the state of the server does not apply the pending late frames} {
        assert_equal OK [$M debug mm-ops-rewind-direct 0]
        $M config set latency-monitor-threshold 1
        $M latency reset
        set c [valkey_deferring_client 0]
        $c select 9
        $c read
        $c replconf capa rreplay-peer
        $c read
        set cl [valkey_deferring_client 0]
        $cl select 9
        $cl read
        assert_equal OK [$M debug mm-ops-hold 1]
        set rids [mmo_sl_send $c {0 1 2 3 4} {55 140 u}]
        wait_for_condition 1000 10 {[s mm_ops_pending_keys] == 5} else {fail "the late frames did not wait"}
        $cl info multimaster
        $cl latency latest
        $cl slowlog len
        $cl config get maxmemory
        $cl client list
        $cl acl users
        $cl wait 0 0
        $cl script exists 0
        $cl function list
        $cl info multimaster
        $cl latency history mm-pending-client
        $cl dbsize
        $cl info multimaster
        $cl flush
        set before [$cl read]
        for {set i 0} {$i < 8} {incr i} {$cl read}
        set after [$cl read]
        set events [$cl read]
        assert_equal 6 [$cl read]
        set flushed [$cl read]
        for {set k 0} {$k < 5} {incr k} {
            lset late $k [concat [lindex $late $k] [list [list 55 140 u$k]]]
        }
        assert_morethan [getInfoProperty $before mm_ops_pending_keys] 0
        assert_equal [getInfoProperty $before mm_ops_pending_keys] [getInfoProperty $after mm_ops_pending_keys]
        assert_equal [getInfoProperty $before mm_ops_rewinds] [getInfoProperty $after mm_ops_rewinds]
        assert_equal {} $events
        assert_equal 0 [getInfoProperty $flushed mm_ops_pending_keys]
        assert_equal OK [$M debug mm-ops-hold 0]
        mm_peer_acks $c $rids
        $c close
        $cl close
        wait_for_condition 100 50 {[s mm_ops_pending_keys] == 0} else {fail "pending keys remain"}
        for {set k 0} {$k < 5} {incr k} {assert_equal [mmo_sl_want $n [lindex $late $k]] [$M get o:sl$k]}
        assert_equal OK [$M debug mm-ops-check]
        assert_equal OK [$M debug mm-ops-rewind-direct 1]
        $M config set latency-monitor-threshold 0
    }
}
}

# Late frames of a key with a long log on a peer link: the base (SET of 32 bytes "a" at t, APPEND "x" at t + 10 * i
# for i in 1..n) and late SETRANGE writes past the end of the value at their clock (they do not commute).
proc mmo_hd_base {t n} {
    set frames [list "$t SET KEY [string repeat a 32]"]
    for {set i 1} {$i <= $n} {incr i} {lappend frames "[expr {$t + 10 * $i}] OP APPEND x"}
    return $frames
}

proc mmo_hd_late {t from to} {
    set late {}
    for {set j $from} {$j <= $to} {incr j} {lappend late "[expr {$t + 10 * $j + 5}] OP SETRANGE [expr {32 + $j + 2}] q"}
    return $late
}

proc mmo_hd_link {} {
    set c [valkey_deferring_client 0]
    $c select 9
    $c read
    $c replconf capa rreplay-peer
    $c read
    fconfigure [$c channel] -buffering full -buffersize 65536
    return $c
}

# Send the frames of the key on the link c in one write. Return their replay ids.
proc mmo_hd_send {c key frames} {
    set buf {}
    set rids {}
    foreach f $frames {
        set fr [mmo_frame $key $f]
        lappend rids [incr ::mmo_rid]
        append buf [formatCommand rreplay [lindex $fr 0] 9 $::mmo_rid [lindex $fr 1] {*}[lrange $fr 2 end]]
    }
    $c write $buf
    $c flush
    return $rids
}

# A catch-up brings the late frames of a key with a long log in many input batches: the key holds them until they pay
# for one rewind, so the undone entries are linear in the late frames, and a client read sees them.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no appendonly yes aof-use-rdb-preamble no multi-master-ops-key-max-entries 0}} {
    set R [srv -1 client]
    set M [srv 0 client]
    $R select 9
    $M select 9
    $M debug mm-gc-pause 1
    $R debug mm-gc-pause 1
    $R replicaof [srv 0 host] [srv 0 port]
    wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the replica did not connect"}
    set t [expr {[clock microseconds] + 5000000}]
    set n 40000
    mmo_apply_bulk o:hd0 [mmo_hd_base $t $n]
    mmo_apply_bulk o:hd1 [mmo_hd_base $t $n]

    test {MM ops: a client read of a key that holds late frames of a catch-up sees the frames} {
        set c [mmo_hd_link]
        set rids {}
        set sent {}
        set seen 0
        for {set try 0} {$try < 5 && !$seen} {incr try} {
            set late [mmo_hd_late $t [expr {$try * 20 + 1}] [expr {$try * 20 + 20}]]
            lappend sent {*}$late
            lappend rids {*}[mmo_hd_send $c o:hd0 $late]
            wait_for_condition 200 1 {[s mm_ops_held_keys] >= 1 || [s mm_ops_pending_keys] == 0} else {fail "the late frames did not arrive"}
            set cl [valkey_deferring_client 0]
            $cl select 9
            $cl read
            $cl write [join [list [formatCommand info multimaster] [formatCommand get o:hd0] [formatCommand info multimaster]] {}]
            $cl flush
            set before [getInfoProperty [$cl read] mm_ops_held_keys]
            set got [$cl read]
            set after [getInfoProperty [$cl read] mm_ops_held_keys]
            $cl close
            if {$before >= 1} {
                set seen 1
                assert_equal 0 $after
            }
        }
        assert_equal 1 $seen
        mm_peer_acks $c $rids
        $c close
        mmo_apply_bulk o:hd0-seq [lsort -integer -index 0 [concat [mmo_hd_base $t $n] $sent]]
        assert_equal [$M get o:hd0-seq] $got
        assert_equal [$M get o:hd0-seq] [$M get o:hd0]
        assert_equal OK [$M debug mm-ops-check]
        wait_for_condition 100 100 {[$R get o:hd0] eq [$M get o:hd0-seq]} else {fail "the replica differs"}
    }

    test {MM ops: the late frames of a key with a long log in many input batches undo entries linear in the frames} {
        set rw [s mm_ops_rewinds]
        set undone [s mm_ops_undone]
        set holds [s mm_ops_holds]
        set c [mmo_hd_link]
        set late [mmo_hd_late $t 1 3000]
        set rids {}
        for {set i 0} {$i < 3000} {incr i 50} {
            lappend rids {*}[mmo_hd_send $c o:hd1 [lrange $late $i [expr {$i + 49}]]]
            after 2
        }
        mm_peer_acks $c $rids
        $c close
        wait_for_condition 100 50 {[s mm_ops_pending_keys] == 0} else {fail "pending keys remain"}
        set rewinds [expr {[s mm_ops_rewinds] - $rw}]
        set undone [expr {[s mm_ops_undone] - $undone}]
        assert_lessthan_equal $undone [expr {32 * 3000 + 2 * $n}]
        assert_lessthan_equal $rewinds 4
        assert_morethan [expr {[s mm_ops_holds] - $holds}] 0
        mmo_apply_bulk o:hd1-seq [lsort -integer -index 0 [concat [mmo_hd_base $t $n] $late]]
        assert_equal [$M get o:hd1-seq] [$M get o:hd1]
        assert_equal OK [$M debug mm-ops-check]
        wait_for_condition 100 100 {[$R get o:hd1] eq [$M get o:hd1-seq]} else {fail "the replica differs"}
        $M debug loadaof
        $M select 9
        assert_equal [$M get o:hd1-seq] [$M get o:hd1]
        assert_equal [$M get o:hd0-seq] [$M get o:hd0]
    }
}
}

# Send a late frame {offset-from-t off value} for each of the nk keys <prefix><k> in one write on a new peer link, so
# the server reads them in one input batch, and wait until they are pending (if wait is 1). extra is a list of a key
# and a frame (mmo_frame) for each frame to send after them in the same write. Return the link and the replay ids.
proc mmo_dr_send {nk late {prefix o:dr} {extra {}} {wait 1}} {
    set c [valkey_deferring_client 0]
    $c select 9
    $c read
    $c replconf capa rreplay-peer
    $c read
    set buf {}
    set rids {}
    lassign $late c0 off v
    for {set k 0} {$k < $nk} {incr k} {
        set fr [mmo_frame $prefix$k "[expr {$::mmo_sl_t + $c0}] OP SETRANGE $off $v$k"]
        lappend rids [incr ::mmo_rid]
        append buf [formatCommand rreplay [lindex $fr 0] 9 $::mmo_rid [lindex $fr 1] {*}[lrange $fr 2 end]]
    }
    foreach {key f} $extra {
        set fr [mmo_frame $key $f]
        lappend rids [incr ::mmo_rid]
        append buf [formatCommand rreplay [lindex $fr 0] 9 $::mmo_rid [lindex $fr 1] {*}[lrange $fr 2 end]]
    }
    $c write $buf
    $c flush
    if {$wait} {
        wait_for_condition 1000 1 {[s mm_ops_pending_keys] > 0} else {fail "the late frames did not wait"}
    }
    return [list $c $rids]
}

# The INFO counter field of the server, 0 if INFO does not have it.
proc mmo_counter {field} {
    set v [s $field]
    if {$v eq {}} {return 0}
    return $v
}

# The time in ms that the main thread of r was ready to run but had no CPU (Linux; else 0).
proc mmo_dr_cpu_wait {r} {
    set pid [getInfoProperty [$r info server] process_id]
    if {[catch {set f [open /proc/$pid/task/$pid/schedstat]}]} {return 0}
    set wait [lindex [read $f] 1]
    close $f
    expr {$wait / 1000000}
}

proc mmo_dr_turn_start {r} {
    set ::mmo_dr_wait [mmo_dr_cpu_wait $r]
    $r latency reset
}

# The part of the longest turn of the event loop in the time of all its turns since mmo_dr_turn_start (mm-eventloop), in percent,
# less the time without a CPU. A slow host makes all turns longer, so a limit in ms tells the load too. With slices it
# is about 8. If one turn applies all keys that are pending when a client waits for them, it is about 37.
proc mmo_dr_turn_share {r} {
    set max 0
    set sum 0
    foreach e [$r latency latest] {
        if {[lindex $e 0] eq {mm-eventloop}} {lassign [lrange $e 3 4] max sum}
    }
    set wait [expr {[mmo_dr_cpu_wait $r] - $::mmo_dr_wait}]
    if {$max <= $wait} {return 0}
    expr {100 * ($max - $wait) / ($sum - $wait)}
}

# Late frames on many keys with logs wait to apply (mm_ops_pending_keys). A client polls DBSIZE, SCAN, KEYS and
# RANDOMKEY, then sends them in MULTI/EXEC: the first command waits until all pending frames applied in the slices of
# the event loop turns (mm_ops_drain_waits), and then runs, so it sees all frames that the node got before it (INFO in
# the EXEC: no pending key). No turn of the event loop applies all pending keys in one step (mm-eventloop, no
# mm-pending-client event).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    set M [srv 0 client]
    $M select 9
    $M debug mm-gc-pause 1
    set ::mmo_sl_t [expr {[clock microseconds] + 5000000}]
    set nk 30
    set n 8000
    set all {}
    for {set k 0} {$k < $nk} {incr k} {
        set frames [list "$::mmo_sl_t SET KEY [string repeat a 32]"]
        for {set i 1} {$i <= $n} {incr i} {lappend frames "[expr {$::mmo_sl_t + 10 * $i}] OP APPEND x"}
        mmo_apply_bulk o:dr$k $frames
        lappend all o:dr$k
    }
    set all [lsort $all]

    test {MM ops: DBSIZE, SCAN and KEYS wait for the pending late frames to apply in slices and see all of them} {
        assert_equal OK [$M debug mm-ops-rewind-direct 0]
        set waits [s mm_ops_drain_waits]
        $M config set latency-monitor-threshold 1
        set cl [valkey_deferring_client 0]
        $cl select 9
        $cl read

        mmo_dr_turn_start $M
        lassign [mmo_dr_send $nk {15 100 z}] c rids
        $cl dbsize
        $cl scan 0 count 1000
        $cl keys *
        $cl randomkey
        $cl info multimaster
        $cl flush
        set size [$cl read]
        set scan [$cl read]
        set keys [$cl read]
        set rk [$cl read]
        set info [$cl read]
        mm_peer_acks $c $rids
        $c close
        set share1 [mmo_dr_turn_share $M]
        set pc1 [$M latency history mm-pending-client]
        set waits1 [s mm_ops_drain_waits]
        assert_equal $nk $size
        assert_equal 0 [lindex $scan 0]
        assert_equal $all [lsort [lindex $scan 1]]
        assert_equal $all [lsort $keys]
        assert_morethan_equal [lsearch -exact $all $rk] 0
        assert_equal 0 [getInfoProperty $info mm_ops_pending_keys]

        mmo_dr_turn_start $M
        lassign [mmo_dr_send $nk {25 110 y}] c rids
        $cl multi
        $cl dbsize
        $cl scan 0 count 1000
        $cl info multimaster
        $cl exec
        $cl flush
        for {set i 0} {$i < 4} {incr i} {$cl read}
        lassign [$cl read] size scan info
        mm_peer_acks $c $rids
        $c close
        $cl close
        set share2 [mmo_dr_turn_share $M]
        set pc2 [$M latency history mm-pending-client]
        set waits2 [s mm_ops_drain_waits]
        assert_equal $nk $size
        assert_equal $all [lsort [lindex $scan 1]]
        assert_equal 0 [getInfoProperty $info mm_ops_pending_keys]

        assert_equal {} $pc1
        assert_equal {} $pc2
        if {!$::valgrind} {
            assert_lessthan $share1 25
            assert_lessthan $share2 25
        }
        assert_equal 1 [expr {$waits1 - $waits}]
        assert_equal 1 [expr {$waits2 - $waits1}]
        for {set k 0} {$k < $nk} {incr k} {
            assert_equal [mmo_sl_want $n [list [list 15 100 z$k] [list 25 110 y$k]]] [$M get o:dr$k]
        }
        assert_equal OK [$M debug mm-ops-check]
        assert_equal OK [$M debug mm-ops-rewind-direct 1]
        $M config set latency-monitor-threshold 0
    }
    # The static check of a Lua script body or function library code: 1 if it can call a command that can use any key
    # (a module command, DBSIZE, SCAN, KEYS, movable keys, MOVE, FLUSHALL), so the script waits for the pending late
    # frames. It reads the tokens as the Lua lexer does (comments and strings hide no call), and each form that it cannot
    # check is 1: a command name that is not a string literal without escapes, an alias of server.call, a field
    # server[...], a denied global (_G, loadstring, getfenv, debug), a container command without a literal subcommand
    # that has such a subcommand, a name that is not a command now, and code that Lua does not compile.
    test {MM ops: the static check of a script body finds each way to call a command that can use any key} {
        set cases {
            0 {return redis.call('GET', KEYS[1])}
            0 {return redis.call('get', KEYS[1])}
            0 {return server.pcall('SET', KEYS[1], ARGV[1])}
            0 {redis.log(redis.LOG_WARNING, 'x') return redis.sha1hex('a')}
            0 {return redis.call('CLIENT', 'LIST')}
            0 {return redis.call('OBJECT', 'ENCODING', KEYS[1])}
            0 {return redis.call('INFO')}
            0 {return redis.call('GET', KEYS[1]) -- redis.call(ARGV[1])}
            0 {--[==[ redis.call(ARGV[1]) ]] ]=] ]==] return redis.call('GET', KEYS[1])}
            0 {local s = 'redis.call(ARGV[1])' local l = [=[ redis.call(ARGV[1]) ]] ]=] return redis.call('GET', s)}
            0 {return x.redis.call(ARGV[1])}
            0 {return 1}
            1 {return redis.call('DBSIZE')}
            1 {return redis.call('SCAN', '0')}
            1 {return redis.call('KEYS', '*')}
            1 {return redis.call('FLUSHALL')}
            1 {return redis.call('MOVE', KEYS[1], '1')}
            1 {return redis.call('SORT', KEYS[1])}
            1 {return redis.call(ARGV[1], KEYS[1])}
            1 {return redis.call('DB'..'SIZE')}
            1 {return redis.call('\100bsize')}
            1 {return redis.call 'DBSIZE'}
            1 {local c = redis.call return c('GET', 'x')}
            1 {return pcall(redis.call, 'GET', 'x')}
            1 {return redis['call']('GET', 'x')}
            1 {return _G.redis.call('GET', 'x')}
            1 {return loadstring('return 1')()}
            1 {return getfenv(1).redis.call('GET', 'x')}
            1 {return redis.call('GET', redis.call(ARGV[1]))}
            1 {return redis.call('CLIENT', ARGV[1])}
            1 {return redis.call('NOSUCHCMD')}
            1 {return 'unterminated}
            1 {local s = [[ [[x]] ]] return 1}
        }
        foreach {want body} $cases {
            assert_equal $want [$M debug mm-script-anykey $body] $body
        }
        assert_equal 0 [$M debug mm-script-anykey "#!lua flags=no-writes\nreturn redis.call('GET', KEYS\[1\])"]
        assert_equal 1 [$M debug mm-script-anykey "#!lua name=lib\nredis.register_function('f', function(k, a) return redis.call(a\[1\]) end)"]
        assert_equal 0 [$M debug mm-script-anykey "return redis.call('GET', KEYS\[1\]) -- redis.call(ARGV\[1\])\nreturn 1"]
        assert_equal 1 [$M debug mm-script-anykey "-- x\nreturn redis.call(ARGV\[1\])"]
    }

    # A script cannot wait in the middle. The static check of its body (DEBUG MM-SCRIPT-ANYKEY, the test before) shows
    # if it can call a command that can use any key (DBSIZE, SCAN, KEYS). Such a script waits for the pending late frames before it runs
    # when a key that it did not declare has pending frames, on each run (a script without keys, a function with a
    # declared key, a script with a declared key and no shebang, also in a MULTI): also a script whose earlier runs
    # took a branch without DBSIZE, on its first run with the DBSIZE branch, and a script with the command name in an
    # argument. A script that cannot call such a command runs at once, also on its first run, and applies only the
    # frames of its keys. No turn of the event loop applies all pending keys in one step, and each script sees all
    # frames.
    test {MM ops: a script that can call a command that can use any key waits for the pending late frames on each run, also on a new branch} {
        assert_equal OK [$M debug mm-ops-rewind-direct 0]
        $M config set latency-monitor-threshold 1
        set cl [valkey_deferring_client 0]
        $cl select 9
        $cl read
        set nokeys {return {redis.call('DBSIZE'), redis.call('SCAN', '0', 'COUNT', '1000'), redis.call('KEYS', '*')}}
        set keyed {return {redis.call('GET', KEYS[1]), redis.call('DBSIZE')}}
        set getonly {return redis.call('GET', KEYS[1])}
        set branch {if ARGV[1] == '1' then return redis.call('DBSIZE') end return redis.call('GET', KEYS[1])}
        set dyn {return redis.call(ARGV[1], KEYS[1])}
        $M function load replace {#!lua name=mmdr
            redis.register_function{function_name='mmdr', flags={'no-writes'}, callback=function(keys, args)
                return {redis.call('GET', keys[1]), redis.call('DBSIZE'), redis.call('SCAN', '0', 'COUNT', '1000')}
            end}
        }
        set late {{15 100 z} {25 110 y}}
        set shares {}
        set pcs {}
        set wds {}

        set waits [s mm_ops_drain_waits]
        mmo_dr_turn_start $M
        lassign [mmo_dr_send $nk {35 120 x}] c rids
        lappend late {35 120 x}
        $cl eval $nokeys 0
        $cl info multimaster
        $cl flush
        lassign [$cl read] size scan keys
        set info [$cl read]
        mm_peer_acks $c $rids
        $c close
        lappend shares [mmo_dr_turn_share $M]
        lappend pcs [$M latency history mm-pending-client]
        lappend wds [expr {[s mm_ops_drain_waits] - $waits}]
        assert_equal $nk $size
        assert_equal 0 [lindex $scan 0]
        assert_equal $all [lsort [lindex $scan 1]]
        assert_equal $all [lsort $keys]
        set pending1 [getInfoProperty $info mm_ops_pending_keys]

        set waits [s mm_ops_drain_waits]
        mmo_dr_turn_start $M
        lassign [mmo_dr_send $nk {45 130 w}] c rids
        lappend late {45 130 w}
        $cl fcall mmdr 1 o:dr0
        $cl flush
        lassign [$cl read] v0 size scan
        mm_peer_acks $c $rids
        $c close
        lappend shares [mmo_dr_turn_share $M]
        lappend pcs [$M latency history mm-pending-client]
        lappend wds [expr {[s mm_ops_drain_waits] - $waits}]
        assert_equal [mmo_sl_want $n [lmap l $late {list {*}[lrange $l 0 1] "[lindex $l 2]0"}]] $v0
        assert_equal $nk $size
        assert_equal $all [lsort [lindex $scan 1]]

        set waits [s mm_ops_drain_waits]
        mmo_dr_turn_start $M
        lassign [mmo_dr_send $nk {55 140 v}] c rids
        lappend late {55 140 v}
        $cl multi
        $cl eval $nokeys 0
        $cl exec
        $cl flush
        for {set i 0} {$i < 2} {incr i} {$cl read}
        lassign [lindex [$cl read] 0] size scan keys
        mm_peer_acks $c $rids
        $c close
        lappend shares [mmo_dr_turn_share $M]
        lappend pcs [$M latency history mm-pending-client]
        lappend wds [expr {[s mm_ops_drain_waits] - $waits}]
        assert_equal $nk $size
        assert_equal $all [lsort [lindex $scan 1]]
        assert_equal $all [lsort $keys]

        set waits [s mm_ops_drain_waits]
        mmo_dr_turn_start $M
        lassign [mmo_dr_send $nk {65 150 u}] c rids
        lappend late {65 150 u}
        $cl eval $keyed 1 o:dr0
        $cl flush
        lassign [$cl read] v0 size
        mm_peer_acks $c $rids
        $c close
        lappend shares [mmo_dr_turn_share $M]
        lappend pcs [$M latency history mm-pending-client]
        lappend wds [expr {[s mm_ops_drain_waits] - $waits}]
        assert_equal [mmo_sl_want $n [lmap l $late {list {*}[lrange $l 0 1] "[lindex $l 2]0"}]] $v0
        assert_equal $nk $size

        $M eval $branch 1 o:dr0 0
        $M eval $dyn 1 o:dr0 GET
        set waits [s mm_ops_drain_waits]
        mmo_dr_turn_start $M
        lassign [mmo_dr_send $nk {85 170 s}] c rids
        lappend late {85 170 s}
        $cl eval $branch 1 o:dr0 1
        $cl flush
        set size [$cl read]
        mm_peer_acks $c $rids
        $c close
        lappend shares [mmo_dr_turn_share $M]
        lappend pcs [$M latency history mm-pending-client]
        lappend wds [expr {[s mm_ops_drain_waits] - $waits}]
        assert_equal $nk $size
        assert_equal 0 [s mm_ops_pending_keys]

        mmo_dr_turn_start $M
        lassign [mmo_dr_send $nk {95 180 r}] c rids
        lappend late {95 180 r}
        $cl eval $branch 1 o:dr0 0
        $cl flush
        set v0 [$cl read]
        mm_peer_acks $c $rids
        $c close
        lappend shares [mmo_dr_turn_share $M]
        lappend pcs [$M latency history mm-pending-client]
        lappend wds [expr {[s mm_ops_drain_waits] - $waits}]
        assert_equal [mmo_sl_want $n [lmap l $late {list {*}[lrange $l 0 1] "[lindex $l 2]0"}]] $v0
        assert_equal 0 [s mm_ops_pending_keys]

        mmo_dr_turn_start $M
        lassign [mmo_dr_send $nk {105 190 q}] c rids
        lappend late {105 190 q}
        $cl eval $dyn 1 o:dr0 GET
        $cl flush
        set v0 [$cl read]
        mm_peer_acks $c $rids
        $c close
        lappend shares [mmo_dr_turn_share $M]
        lappend pcs [$M latency history mm-pending-client]
        lappend wds [expr {[s mm_ops_drain_waits] - $waits}]
        assert_equal [mmo_sl_want $n [lmap l $late {list {*}[lrange $l 0 1] "[lindex $l 2]0"}]] $v0
        assert_equal 0 [s mm_ops_pending_keys]

        lassign [mmo_dr_send $nk {75 160 t}] c rids
        set late [lsort -integer -index 0 [lappend late {75 160 t}]]
        $cl eval $getonly 1 o:dr0
        $cl info multimaster
        $cl flush
        set v0 [$cl read]
        set info [$cl read]
        mm_peer_acks $c $rids
        $c close
        $cl close
        lappend wds [expr {[s mm_ops_drain_waits] - $waits}]
        assert_equal [mmo_sl_want $n [lmap l $late {list {*}[lrange $l 0 1] "[lindex $l 2]0"}]] $v0
        set getonly_pending [getInfoProperty $info mm_ops_pending_keys]
        wait_for_condition 100 50 {[s mm_ops_pending_keys] == 0} else {fail "pending keys remain"}

        assert_equal {{} {} {} {} {} {} {}} $pcs
        assert_equal {1 1 1 1 1 2 3 3} $wds
        assert_morethan $getonly_pending 0
        assert_equal 0 $pending1
        if {!$::valgrind} {
            foreach share $shares {assert_lessthan $share 25}
        }
        for {set k 0} {$k < $nk} {incr k} {
            assert_equal [mmo_sl_want $n [lmap l $late {list {*}[lrange $l 0 1] "[lindex $l 2]$k"}]] [$M get o:dr$k]
        }
        assert_equal OK [$M debug mm-ops-check]
        assert_equal OK [$M debug mm-ops-rewind-direct 1]
        $M config set latency-monitor-threshold 0
        $M function delete mmdr
    }

    # A module timer, a thread with a thread-safe context lock and a keyspace notification callback cannot wait in a
    # command, and the server cannot know before a call if a module calls a command that can use any key there. So each
    # loaded module that is not static counts (mm_ops_keyspace_modules): its timers and its locks wait until the pending
    # late frames applied in slices (mm_ops_module_waits), and each client command that uses the data waits
    # (mm_ops_drain_waits). The first DBSIZE of a module that was just loaded (tests/modules/mm_module.c) in a timer or
    # a thread that a keyspace notification of a replicated write starts in the input batch of the late frames, and in
    # a keyspace notification of a client SET, does not apply all pending keys in one step, and it sees all keys. In
    # the thread round the late frame is on a key with a long log: before, a loaded module did not stop the hold of
    # that key, and the thread got the lock while the event loop slept. Now the key applies in a slice at once, and the
    # thread waits for it or takes the lock after it.
    test {MM ops: the first DBSIZE of a module in a timer, a thread and a keyspace notification waits for the pending late frames} {
        assert_equal OK [$M debug mm-ops-rewind-direct 0]
        $M config set latency-monitor-threshold 1
        set frames [list "$::mmo_sl_t SET KEY [string repeat a 32]"]
        for {set i 1} {$i <= 40000} {incr i} {lappend frames "[expr {$::mmo_sl_t + 10 * $i}] OP APPEND x"}
        mmo_apply_bulk o:drh0 $frames
        set go [expr {$::mmo_sl_t + 1000000}]
        set shares {}
        set pcs {}
        set results {}
        set mwaits {}
        set dwaits {}
        $M module load [file normalize tests/modules/mm_module.so]
        set ksmods [s mm_ops_keyspace_modules]
        foreach {where round} {timer {115 200 p} thread {125 210 o} notify {135 220 n}} {
            set calls [lindex [$M mmmod.dbsizeresult] 0]
            set mw [mmo_counter mm_ops_module_waits]
            set dw [s mm_ops_drain_waits]
            assert_equal OK [$M mmmod.dbsizein $where]
            mmo_dr_turn_start $M
            switch $where {
                timer {
                    lassign [mmo_dr_send $nk $round o:dr [list mmgo:$where "[incr go] SET KEY 1"]] c rids
                }
                thread {
                    lassign [mmo_dr_send 1 $round o:drh [list mmgo:$where "[incr go] SET KEY 1"] 0] c rids
                }
                notify {
                    lassign [mmo_dr_send $nk $round] c rids
                    $M set mmks:a 1
                }
            }
            wait_for_condition 300 10 {[s mm_ops_pending_keys] == 0} else {fail "pending keys remain"}
            wait_for_condition 100 10 {[lindex [$M mmmod.dbsizeresult] 0] == $calls + 1} else {fail "the $where did not run"}
            mm_peer_acks $c $rids
            $c close
            lappend shares [mmo_dr_turn_share $M]
            lappend pcs [$M latency history mm-pending-client]
            lappend results [list [lindex [$M mmmod.dbsizeresult] 1] [$M dbsize]]
            lappend mwaits [expr {[mmo_counter mm_ops_module_waits] - $mw}]
            lappend dwaits [expr {[s mm_ops_drain_waits] - $dw}]
            assert_equal OK [$M mmmod.dbsizein off]
            $M del mmgo:$where mmks:a
        }
        assert_equal OK [$M module unload mmmod]
        lappend ksmods [s mm_ops_keyspace_modules]
        assert_equal [mmo_sl_want 40000 {{125 210 o0}}] [$M get o:drh0]
        $M del o:drh0

        assert_equal {{} {} {}} $pcs
        foreach r $results {assert_equal [lindex $r 1] [lindex $r 0]}
        assert_equal {1 0} $ksmods
        assert_equal 1 [lindex $mwaits 0]
        assert_morethan_equal [lindex $dwaits 2] 1
        if {!$::valgrind} {
            assert_lessthan [lindex $shares 0] 25
            assert_lessthan [lindex $shares 2] 25
        }
        wait_for_condition 100 50 {[catch {$M debug mm-ops-check} err] == 0 || ![string match "*lazy free thread*" $err]} else {fail $err}
        assert_equal OK $err
        assert_equal OK [$M debug mm-ops-rewind-direct 1]
        $M config set latency-monitor-threshold 0
    }

    # A module reads keys with the module API in a keyspace notification of a replicated write that comes in the input
    # batch of late frames (tests/modules/mm_module.c, mmmod.readin): ValkeyModule_OpenKey, KeyExists, DbSize, Scan,
    # RandomKey, and Call of GET (call() applies no pending frame inside a write of a peer). Before, each read saw the
    # keys without the late frames that the node got before the write. Now a read of one key applies the pending frames
    # of the key, and a read of all keys applies all pending frames, so each read sees the final data: o:dr0 with its
    # late SETRANGE, and no o:dx (a late SETRANGE and a newer DEL of o:dx wait in its pending entries, and the DEL
    # applies in the notification inside the write).
    test {MM ops: a module that reads keys in a keyspace notification of a replicated write sees the pending late frames} {
        assert_equal OK [$M debug mm-ops-rewind-direct 0]
        $M module load [file normalize tests/modules/mm_module.so]
        set go [expr {$::mmo_sl_t + 2000000}]
        set reads [mmo_counter mm_ops_module_reads]
        set got {}
        set want {}
        set i 0
        foreach {api key} {openkey o:dr0 exists o:dx dbsize o:dx scan o:dx randomkey o:dx call o:dr0} {
            set t [expr {$::mmo_sl_t + 3000000 + 1000000 * $i}]
            set frames [list "$t SET KEY [string repeat a 32]"]
            for {set j 1} {$j <= 200} {incr j} {lappend frames "[expr {$t + 10 * $j}] OP APPEND x"}
            mmo_apply_bulk o:dx $frames
            assert_equal OK [$M mmmod.readin $api $key]
            set extra [list o:dx "[expr {$t + 5}] OP SETRANGE 0 q" o:dx "[expr {$t + 100000}] DEL KEY" mmrd:$api "[incr go] SET KEY 1"]
            lassign [mmo_dr_send 2 [list [expr {1005 + 10 * $i}] [expr {300 + $i}] r$i] o:dr $extra 0] c rids
            wait_for_condition 300 10 {[llength [$M mmmod.readresult]] > 0 && [s mm_ops_pending_keys] == 0} else {
                fail "the $api read did not run"
            }
            mm_peer_acks $c $rids
            $c close
            set res [$M mmmod.readresult]
            switch $api {
                openkey - call {set seen [expr {[$M get o:dr0] eq [lindex $res 0]}]}
                exists - randomkey {set seen [expr {[lindex $res 0] == 0}]}
                dbsize {set seen [expr {[$M dbsize] == [lindex $res 0]}]}
                scan {
                    set seen [expr {[lindex $res 0] eq "(nil)" && [lsort [$M keys *]] eq [lsort -unique [lrange $res 1 end]]}]
                }
            }
            lappend got "$api:$seen"
            lappend want "$api:1"
            assert_equal 0 [$M exists o:dx]
            $M del mmrd:$api
            incr i
        }
        assert_equal $want $got
        assert_morethan_equal [expr {[mmo_counter mm_ops_module_reads] - $reads}] 5
        assert_equal OK [$M module unload mmmod]
        assert_equal OK [$M debug mm-ops-check]
        assert_equal OK [$M debug mm-ops-rewind-direct 1]
    }

    # A module that declares VALKEYMODULE_OPTIONS_MM_NO_ANYKEY (ValkeyModule_SetModuleOptions, here after its load) does
    # not count in mm_ops_keyspace_modules, so it does not put the node in the drain mode of the pending late frames: a
    # client command that uses the data does not wait (mm_ops_drain_waits) and its timer does not wait
    # (mm_ops_module_waits). Its read of one key in a keyspace notification still sees the pending frames of the key.
    # Its DBSIZE in the timer while frames are pending breaks the option: it still sees all frames, INFO
    # mm_ops_noanykey_breaks counts it and the log has a warning. Without the option the module counts again.
    test {MM ops: a module with VALKEYMODULE_OPTIONS_MM_NO_ANYKEY does not put the node in the drain mode} {
        assert_equal OK [$M debug mm-ops-rewind-direct 0]
        $M module load [file normalize tests/modules/mm_module.so]
        set ks [list [s mm_ops_keyspace_modules]]
        assert_equal OK [$M mmmod.noanykey 1]
        lappend ks [s mm_ops_keyspace_modules]
        set go [expr {$::mmo_sl_t + 9000000}]
        set dw [s mm_ops_drain_waits]
        set mw [mmo_counter mm_ops_module_waits]
        set breaks [mmo_counter mm_ops_noanykey_breaks]
        set calls [lindex [$M mmmod.dbsizeresult] 0]
        set cl [valkey_deferring_client 0]
        $cl select 9
        $cl read
        set pending {}
        foreach {trigger late} {mmrd:opt {1205 400 t} mmgo:opt {1215 410 s}} {
            if {$trigger eq "mmrd:opt"} {
                assert_equal OK [$M mmmod.readin openkey o:dr0]
            } else {
                assert_equal OK [$M mmmod.dbsizein timer]
            }
            lassign $late c0 off v
            set extra [list $trigger "[incr go] SET KEY 1"]
            for {set k 1} {$k < 20} {incr k} {lappend extra o:dr$k "[expr {$::mmo_sl_t + $c0}] OP SETRANGE $off $v$k"}
            lassign [mmo_dr_send 1 $late o:dr $extra [expr {$trigger eq "mmrd:opt"}]] c rids
            if {$trigger eq "mmrd:opt"} {
                $cl get mmrd:opt
                $cl info multimaster
                $cl flush
                assert_equal 1 [$cl read]
                lappend pending [getInfoProperty [$cl read] mm_ops_pending_keys]
            }
            wait_for_condition 300 10 {[s mm_ops_pending_keys] == 0} else {fail "pending keys remain"}
            mm_peer_acks $c $rids
            $c close
            if {$trigger eq "mmrd:opt"} {set read [expr {[$M get o:dr0] eq [lindex [$M mmmod.readresult] 0]}]}
        }
        wait_for_condition 100 10 {[lindex [$M mmmod.dbsizeresult] 0] == $calls + 1} else {fail "the timer did not run"}
        $cl close
        assert_morethan [lindex $pending 0] 0
        assert_equal 1 $read
        assert_equal [$M dbsize] [lindex [$M mmmod.dbsizeresult] 1]
        assert_equal 0 [expr {[s mm_ops_drain_waits] - $dw}]
        assert_equal 0 [expr {[mmo_counter mm_ops_module_waits] - $mw}]
        assert_equal 1 [expr {[mmo_counter mm_ops_noanykey_breaks] - $breaks}]
        verify_log_message 0 "*module mmmod declared VALKEYMODULE_OPTIONS_MM_NO_ANYKEY but reads all keys*" 0
        assert_equal OK [$M mmmod.noanykey 0]
        lappend ks [s mm_ops_keyspace_modules]
        assert_equal OK [$M mmmod.dbsizein off]
        $M del mmrd:opt mmgo:opt
        assert_equal OK [$M module unload mmmod]
        lappend ks [s mm_ops_keyspace_modules]
        assert_equal {1 0 1 0} $ks
        assert_equal OK [$M debug mm-ops-check]
        assert_equal OK [$M debug mm-ops-rewind-direct 1]
    }

    # A module command with complete key specs (mmmod.keyget, ValkeyModule_SetCommandInfo) is a command with keys, as a
    # native command. Called by a client, by a script and with ValkeyModule_Call in a keyspace notification of a
    # replicated write, it applies the pending late frames of its key and sees the final value of the key, and the other
    # keys keep their pending frames (INFO mm_ops_pending_keys in the same pipeline). The module declares
    # VALKEYMODULE_OPTIONS_MM_NO_ANYKEY, so the node is not in the drain mode: the commands do not wait
    # (mm_ops_drain_waits), and the call in the notification does not break the option (mm_ops_noanykey_breaks). A
    # module command with the getkeys-api flag (mmmod.getkeysget) uses the keys that its getkeys callback gives, and
    # waits for all pending frames when the callback gives no key. After the module unloads, the cached script checks
    # its body again and waits, as the command is not known. Before, each module command waited for all pending frames,
    # and its call in a notification applied all of them in one step.
    test {MM ops: a module command with complete key specs applies only the pending late frames of its keys} {
        assert_equal OK [$M debug mm-ops-rewind-direct 0]
        $M module load [file normalize tests/modules/mm_module.so]
        assert_equal OK [$M mmmod.noanykey 1]
        set script {return server.call('mmmod.keyget', KEYS[1])}
        set anykey [$M debug mm-script-anykey $script]
        set go [expr {$::mmo_sl_t + 12000000}]
        set breaks [mmo_counter mm_ops_noanykey_breaks]
        set cl [valkey_deferring_client 0]
        $cl select 9
        $cl read
        set pending {}
        set seen {}
        set waits {}
        foreach {how late} {
            keyget {1225 420 u} getkeys {1235 430 w} nokey {1245 440 v} script {1255 450 q} notify {1265 460 r}
            unloaded {1275 470 m}
        } {
            set w [s mm_ops_drain_waits]
            if {$how eq "notify"} {
                assert_equal OK [$M mmmod.readin callkeyget o:dr0]
                lassign $late c0 off val
                set extra [list mmrd:keyget "[incr go] SET KEY 1"]
                for {set k 1} {$k < 20} {incr k} {lappend extra o:dr$k "[expr {$::mmo_sl_t + $c0}] OP SETRANGE $off $val$k"}
                lassign [mmo_dr_send 1 $late o:dr $extra 0] c rids
                wait_for_condition 300 10 {[$M exists mmrd:keyget] && [s mm_ops_pending_keys] == 0} else {
                    fail "the late frames did not apply"
                }
                assert_equal 1 [llength [$M mmmod.readresult]]
                mm_peer_acks $c $rids
                $c close
                lappend seen [expr {[$M get o:dr0] eq [lindex [$M mmmod.readresult] 0]}]
                lappend waits [expr {[s mm_ops_drain_waits] - $w}]
                continue
            }
            if {$how eq "unloaded"} {assert_equal OK [$M module unload mmmod]}
            lassign [mmo_dr_send $nk $late] c rids
            switch $how {
                keyget {$cl mmmod.keyget o:dr0}
                getkeys {$cl mmmod.getkeysget o:dr0}
                nokey {$cl mmmod.getkeysget}
                script - unloaded {$cl eval $script 1 o:dr0}
            }
            $cl info multimaster
            $cl flush
            catch {$cl read} v
            set info [$cl read]
            lappend pending [expr {[getInfoProperty $info mm_ops_pending_keys] > 0}]
            wait_for_condition 300 10 {[s mm_ops_pending_keys] == 0} else {fail "pending keys remain"}
            mm_peer_acks $c $rids
            $c close
            if {$how ni {nokey unloaded}} {lappend seen [expr {[$M get o:dr0] eq $v}]}
            lappend waits [expr {[s mm_ops_drain_waits] - $w}]
        }
        $cl close
        assert_equal 0 $anykey
        assert_equal {1 1 0 1 0} $pending
        assert_equal {1 1 1 1} $seen
        assert_equal {0 0 1 0 0 1} $waits
        assert_equal 0 [expr {[mmo_counter mm_ops_noanykey_breaks] - $breaks}]
        $M del mmrd:keyget
        assert_equal OK [$M debug mm-ops-check]
        assert_equal OK [$M debug mm-ops-rewind-direct 1]
    }
}

# A flush frees the logs of partial writes of the keys that it removes with the lazyfree rule of the flush (ASYNC, SYNC,
# lazyfree-lazy-user-flush), as the keys: the logs go to the lazy free thread when large, and after a flush of all keys
# also the GC marks. A delete of a key with a large log (UNLINK, DEL) follows the rule of the delete.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {}}} {
    set P [srv -1 client]
    set R [srv 0 client]
    $P select 9
    $R select 9
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $R master_link_status] eq {up}
    } else {
        fail "the replica did not connect"
    }
    $P debug mm-gc-pause 1

    proc mmo_lazy_settled {r} {
        return [expr {[status $r mm_ops_tie_breaks] == 0 && [$r debug mm-ops-check] eq {OK}}]
    }

    test {MM ops: a flush frees the logs of partial writes and the GC marks with the lazyfree rule of the flush} {
        set user_flush [lindex [$P config get lazyfree-lazy-user-flush] 1]
        foreach {cmd flag lazy marks_lazy} {{flushall async} no 1 1 {flushall sync} yes 0 0 {flushall} yes 1 1 {flushall} no 0 0 {flushdb async} no 1 0} {
            for {set i 0} {$i < 1000} {incr i} {
                $P incr mmf:m$i
            }
            assert_equal OK [$P debug mm-ops-gc [expr {[clock microseconds] + 1000000}]]
            for {set i 0} {$i < 2000} {incr i} {
                $P incr mmf:c$i
                $P append mmf:a$i x
                if {$i < 500} {$P hincrby mmf:h$i f 1}
            }
            wait_for_ofs_sync $P $R
            assert_morethan_equal [status $P mm_ops_keys] 4500
            assert_morethan_equal [status $P mm_ops_gc_marks] 1000
            assert_equal OK [$P debug mm-ops-check]
            assert_equal OK [$P debug mm-digest-check]
            $P config set lazyfree-lazy-user-flush $flag
            set of [status $P mm_ops_lazy_frees]
            set lf [status $P lazyfreed_objects]
            $P {*}$cmd
            assert_equal [expr {$of + $lazy + $marks_lazy}] [status $P mm_ops_lazy_frees] "lazy frees of $cmd with $flag"
            assert_equal 0 [status $P mm_ops_keys]
            assert_equal 0 [status $P mm_ops_entries]
            assert_equal 0 [status $P mm_ops_gc_marks]
            if {$lazy} {
                wait_for_condition 100 50 {
                    [status $P lazyfreed_objects] >= $lf + 4500
                } else {
                    fail "the lazy free thread did not free the logs: [status $P lazyfreed_objects] $lf"
                }
            }
            wait_for_condition 100 50 {
                [mmo_lazy_settled $P]
            } else {
                fail "the tie-breaks of the logs are not released: [status $P mm_ops_tie_breaks] [$P debug mm-ops-check]"
            }
            assert_equal OK [$P debug mm-digest-check]
            $P incr mmf:c1
            $P append mmf:a1 y
            $P hincrby mmf:h1 f 2
            assert_equal 3 [status $P mm_ops_keys]
            assert_equal 1 [status $P mm_ops_tie_breaks]
            assert_equal OK [$P debug mm-ops-check]
            assert_equal OK [$P debug mm-digest-check]
            wait_for_ofs_sync $P $R
            assert_equal [$P debug digest] [$R debug digest]
            assert_equal {1 y 2} [list [$R get mmf:c1] [$R get mmf:a1] [$R hget mmf:h1 f]]
            $P flushall sync
            wait_for_condition 100 50 {
                [mmo_lazy_settled $P]
            } else {
                fail "the logs of the last step stay: [status $P mm_ops_tie_breaks] [$P debug mm-ops-check]"
            }
        }
        $P config set lazyfree-lazy-user-flush $user_flush
    }

    test {MM ops: a delete of a key with a large log frees the log with the lazyfree rule of the delete} {
        set user_del [lindex [$P config get lazyfree-lazy-user-del] 1]
        foreach {how flag lazy} {unlink no 1 del no 0 del yes 1} {
            for {set i 0} {$i < 200} {incr i} {
                $P incr mmf:big
                $P hincrby mmf:bigh f$i 1
            }
            $P incr mmf:small
            assert_equal 401 [status $P mm_ops_entries]
            assert_equal OK [$P debug mm-ops-check]
            $P config set lazyfree-lazy-user-del $flag
            set of [status $P mm_ops_lazy_frees]
            $P $how mmf:big mmf:bigh mmf:small
            assert_equal 0 [$P exists mmf:big mmf:bigh mmf:small]
            assert_equal [expr {$of + 2 * $lazy}] [status $P mm_ops_lazy_frees] "lazy frees of $how with $flag"
            assert_equal 0 [status $P mm_ops_keys]
            assert_equal 0 [status $P mm_ops_entries]
            wait_for_condition 100 50 {
                [mmo_lazy_settled $P]
            } else {
                fail "the tie-breaks of the logs are not released: [status $P mm_ops_tie_breaks] [$P debug mm-ops-check]"
            }
            assert_equal OK [$P debug mm-digest-check]
            wait_for_ofs_sync $P $R
            assert_equal [$P debug digest] [$R debug digest]
        }
        $P config set lazyfree-lazy-user-del $user_del
    }
}
}

# A replayed flush of a peer makes all entries of the logs of the flushed keys old. The removal of the old entries
# finds them with one binary search on the clocks of each log, not with a freshness check of each hash field or sorted
# set member, and a log that is all old goes in one step with the lazyfree rule of the flush (lazyfree-lazy-server-del).
# A key with newer entries keeps them and gets them again after the flush.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {}}} {
    set P [srv -1 client]
    set R [srv 0 client]
    $P select 9
    $R select 9
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $R master_link_status] eq {up}
    } else {
        fail "the replica did not connect"
    }
    $P debug mm-gc-pause 1
    set peer [mmo_peer -1]

    proc mmo_flush_settled {r tbs} {
        return [expr {[status $r mm_ops_tie_breaks] == $tbs && [$r debug mm-ops-check] eq {OK}}]
    }

    proc mmo_node_us {r} {
        lassign [$r time] s us
        return [expr {$s * 1000000 + $us}]
    }

    test {MM ops: a replayed flush removes the old entries of hash and sorted set logs without a check of each entry} {
        set server_del [lindex [$P config get lazyfree-lazy-server-del] 1]
        set rd [valkey_deferring_client -1]
        $rd select 9
        $rd read
        foreach lazy {yes no} {
            for {set k 0} {$k < 20} {incr k} {
                for {set f 0} {$f < 500} {incr f} {
                    $rd hincrby mmrf:h$k f$f 1
                    $rd zincrby mmrf:z$k 1 m$f
                }
            }
            for {set i 0} {$i < 100} {incr i} {
                $rd incr mmrf:c$i
            }
            for {set f 0} {$f < 200} {incr f} {
                $rd hincrby mmrf:s f$f 5
            }
            for {set i 0} {$i < 20000 + 100 + 200} {incr i} {
                $rd read
            }
            after 5
            set t [mmo_node_us $P]
            after 5
            for {set f 0} {$f < 200} {incr f} {
                $P hincrby mmrf:s f$f 1
            }
            assert_equal 141 [status $P mm_ops_keys]
            assert_equal 20500 [status $P mm_ops_entries]
            assert_equal OK [$P debug mm-ops-check]
            $P config set lazyfree-lazy-server-del $lazy
            set checks [status $P mm_ops_old_checks]
            set of [status $P mm_ops_lazy_frees]
            set lf [status $P lazyfreed_objects]
            mm_peer_rreplay $peer $::mmo_origin 9 [incr ::mmo_rid] $t FLUSHALL
            assert_range [expr {[status $P mm_ops_old_checks] - $checks}] 1 [expr {2 * 141}]
            assert_equal 1 [status $P mm_ops_keys]
            assert_equal 200 [status $P mm_ops_entries]
            assert_equal 1 [$P dbsize]
            set want {}
            for {set f 0} {$f < 200} {incr f} {lappend want f$f 1}
            assert_equal $want [$P hgetall mmrf:s]
            if {$lazy} {
                assert_equal [expr {$of + 1}] [status $P mm_ops_lazy_frees]
                wait_for_condition 100 50 {
                    [status $P lazyfreed_objects] >= $lf + 1
                } else {
                    fail "the lazy free thread did not free the old entries"
                }
            } else {
                assert_equal $of [status $P mm_ops_lazy_frees]
            }
            wait_for_condition 100 50 {
                [status $P mm_ops_lazy_free_entries] == 0 && [mmo_flush_settled $P 1]
            } else {
                fail "the old entries are not freed: [status $P mm_ops_lazy_free_entries] [status $P mm_ops_tie_breaks] [$P debug mm-ops-check]"
            }
            assert_equal OK [$P debug mm-digest-check]
            $P hincrby mmrf:s f0 1
            assert_equal 201 [status $P mm_ops_entries]
            assert_equal OK [$P debug mm-ops-check]
            assert_equal OK [$P debug mm-digest-check]
            wait_for_ofs_sync $P $R
            assert_equal [$P debug digest] [$R debug digest]
            assert_equal 2 [$R hget mmrf:s f0]
            $P flushall sync
            wait_for_condition 100 50 {
                [mmo_flush_settled $P 0]
            } else {
                fail "the logs of the step stay: [status $P mm_ops_tie_breaks] [$P debug mm-ops-check]"
            }
        }
        $rd close
        $P config set lazyfree-lazy-server-del $server_del
    }
    $peer close
}
}

# The values of the keys of the next test on a node.
proc mmo_lacks_state {n} {
    list [$n get lk:s] [$n hget lk:h f] [$n zscore lk:z m]
}

# Each node has partial writes that the other one never had. B gets the writes of A, but A merges an RDB of B from before that,
# when the logs of both nodes do not have these writes any more: A keeps its values and loses the writes of B. After that
# merge the data cover of A has all writes of B. The repair must give A the values of B, which have all writes.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no mm-divergence-confirm-time 2}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no mm-divergence-confirm-time 2}} {
    test "MM partial writes: a node that lost writes in a merge does not give its value to a node that has them" {
        set A [srv -1 client]
        set B [srv 0 client]
        foreach n [list $A $B] {$n debug mm-gc-pause 1}
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        $A set lk:s x
        $A hset lk:h f 1
        $A zadd lk:z 1 m
        for {set i 0} {$i < 10} {incr i} {$A set lk:fill:$i v}
        wait_for_condition 100 50 {[$B dbsize] == 13} else {fail "B has [$B dbsize] keys"}
        $A replicaof remove [srv 0 host] [srv 0 port]
        $B replicaof remove [srv -1 host] [srv -1 port]
        foreach n [list $A $B] {
            wait_for_condition 100 50 {[status $n active_upstream_runtime_links] == 0 && [status $n connected_slaves] == 0} else {
                fail "the links stay: [$n info replication]"
            }
        }
        $B append lk:s b
        $B hincrby lk:h f 10
        $B zincrby lk:z 10 m
        assert_equal OK [$B debug mm-ops-gc [clock microseconds]]
        after 10
        $A append lk:s a
        $A hincrby lk:h f 5
        $A zincrby lk:z 5 m
        $B config set rdb-key-save-delay 200000
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 50 {[status $B rdb_bgsave_in_progress] == 1} else {fail "B does not save"}
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 20 {[mmo_lacks_state $B] eq {xba 16 16}} else {fail "B: [mmo_lacks_state $B]"}
        assert_equal {xa 6 6} [mmo_lacks_state $A]
        assert_equal OK [$A debug mm-ops-gc [clock microseconds]]
        $B config set rdb-key-save-delay 0
        wait_for_condition 200 50 {[status $A mm_ops_late_lost] == 3} else {fail "A lost [status $A mm_ops_late_lost] writes"}
        assert_equal {xa 6 6} [mmo_lacks_state $A]
        foreach n [list $A $B] {$n config set mm-divergence-repair yes}
        wait_for_condition 400 100 {[mmo_lacks_state $A] eq [mmo_lacks_state $B] && [status $A mm_digest] eq [status $B mm_digest]} else {
            fail "the nodes are different: A [mmo_lacks_state $A] B [mmo_lacks_state $B]"
        }
        assert_equal {xba 16 16} [mmo_lacks_state $A]
        foreach n [list $A $B] {assert_equal OK [$n debug mm-digest-check]}
    }
}
}
