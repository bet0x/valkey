# The multi-master state of the keys in a forkless save (src/mm_snapshot.c).
# Each test takes a save with fork, then a forkless save from the same data, changes the data while the forkless save
# is open, and compares the state of the keys in the two files.

set ::mmf_tables {ops clocks lists marks partial elems}

proc mmf_rdb_len {buf posvar} {
    upvar $posvar pos
    binary scan $buf @${pos}cu b
    incr pos
    switch [expr {$b >> 6}] {
        0 {return $b}
        1 {
            binary scan $buf @${pos}cu c
            incr pos
            return [expr {(($b & 63) << 8) | $c}]
        }
        2 {
            binary scan $buf @${pos}[expr {$b == 128 ? "Iu" : "Wu"}] n
            incr pos [expr {$b == 128 ? 4 : 8}]
            return $n
        }
    }
    return [expr {-1 - ($b & 63)}]
}

proc mmf_rdb_str {buf posvar} {
    upvar $posvar pos
    set len [mmf_rdb_len $buf pos]
    if {$len < 0} {
        set size [lindex {1 2 4} [expr {-1 - $len}]]
        binary scan $buf @${pos}[lindex {c s i} [expr {-1 - $len}]] n
        incr pos $size
        return $n
    }
    set s [string range $buf $pos [expr {$pos + $len - 1}]]
    incr pos $len
    return $s
}

proc mmf_split {data lens} {
    set out {}
    for {set pos 0} {$pos < [string length $data]} {incr pos $size} {
        binary scan $data @[expr {$pos + [lindex $lens 0]}]Iu klen
        set size [expr {[lindex $lens 0] + 4 + $klen + [lindex $lens 1]}]
        if {[llength $lens] == 3} {
            binary scan $data @[expr {$pos + 12}]Iu tlen
            incr size [expr {4 + ($tlen ? $tlen - 1 : 0)}]
        }
        lappend out [string range $data $pos [expr {$pos + $size - 1}]]
    }
    return $out
}

# The entries of each table in the AUX fields of an RDB without compression, as a dict table -> sorted list. The order of
# the elements of a state is the order of a hash table, so a state is its key and its sorted bytes.
proc mmf_rdb_state {file} {
    set fd [open $file rb]
    set buf [read $fd]
    close $fd
    foreach t $::mmf_tables {set st($t) {}}
    set pos 9
    while {1} {
        binary scan $buf @${pos}cu op
        if {$op != 250} break
        incr pos
        set name [mmf_rdb_str $buf pos]
        set val [mmf_rdb_str $buf pos]
        if {![regexp {^(mm-ops|mvcc-kc|mm-list|mm-gcmarks|mm-partial|mvcc-elems)-[0-9]+$} $name -> kind]} continue
        switch $kind {
            mvcc-kc {lappend st(clocks) {*}[mmf_split $val {8 0 1}]}
            mm-gcmarks {lappend st(marks) {*}[mmf_split $val {0 8}]}
            mm-partial {lappend st(partial) {*}[mmf_split $val {0 8}]}
            default {
                binary scan $val Iu klen
                set t [dict get {mm-ops ops mm-list lists mvcc-elems elems} $kind]
                lappend st($t) [list [string range $val 12 [expr {$klen + 3}]] [string length $val] [join [lsort [split $val {}]] {}]]
            }
        }
    }
    set out {}
    foreach t $::mmf_tables {dict set out $t [lsort $st($t)]}
    return $out
}

proc mmf_path {} {
    return [file join [lindex [r config get dir] 1] [lindex [r config get dbfilename] 1]]
}

proc mmf_fork_save {to} {
    r config set forkless-policy require-fork
    r bgsave
    waitForBgsave r
    assert_equal ok [s rdb_last_bgsave_status]
    file copy -force [mmf_path] $to
    r config set forkless-policy prefer-forkless
}

# Start a forkless save that stops its scan in the table t after count entries.
proc mmf_start {t count} {
    r debug mm-snapshot pause $t $count
    r bgsave
    assert_equal forkless [s rdb_current_bgsave_type]
    wait_for_condition 100 20 {[string match "table=$t saved=*" [r debug mm-snapshot status]] &&
        [regexp {saved=(\d+)} [r debug mm-snapshot status] -> n] && $n >= $count} else {fail "no pause in $t: [r debug mm-snapshot status]"}
}

proc mmf_end {} {
    r debug mm-snapshot resume
    waitForBgsave r
    assert_equal {} [r debug mm-snapshot status]
}

# Compare the two files: the state of the keys, and the data after a load on the node of level.
proc mmf_compare {fork forkless {level -1}} {
    set a [mmf_rdb_state $fork]
    set b [mmf_rdb_state $forkless]
    foreach t $::mmf_tables {
        assert_equal [llength [dict get $a $t]] [llength [dict get $b $t]] "number of entries of $t"
        assert {[dict get $a $t] eq [dict get $b $t]}
    }
    set l [srv $level client]
    set path [file join [lindex [$l config get dir] 1] [lindex [$l config get dbfilename] 1]]
    set seen {}
    foreach f [list $fork $forkless] {
        file copy -force $f $path
        $l debug reload nosave
        $l debug mm-digest-check
        lappend seen [list [$l dbsize] [$l debug digest] [status $l mm_digest] [status $l mm_list_keys] [status $l mm_ops_entries] \
            [status $l mm_ops_gc_marks] [status $l mvcc_element_clocks] [status $l mvcc_key_clock_entries]]
    }
    assert_equal [lindex $seen 0] [lindex $seen 1]
}

# Two keys of the pattern: one that the scan of the table t passed, and one that it did not pass.
proc mmf_two {t pattern} {
    foreach k [r keys $pattern] {set found([r debug mm-snapshot passed $t $k]) $k}
    assert {[info exists found(0)] && [info exists found(1)]}
    return [list $found(1) $found(0)]
}

proc mmf_remove_here {key} {
    r eval {server.set_repl(server.REPL_NONE); return server.call('del', KEYS[1])} 1 $key
}

# Keys of each type with a state in each table. The GC marks come from logs that the GC empties.
proc mmf_populate {n} {
    for {set i 0} {$i < $n} {incr i} {
        r set mark:$i 1
        r incrby mark:$i 2
    }
    r debug mm-ops-gc [expr {[clock microseconds] + 1000}]
    assert {[s mm_ops_gc_marks] >= $n}
    for {set i 0} {$i < $n} {incr i} {
        r set str:$i v$i
        r set num:$i 1
        r incrby num:$i 5
        r append num:$i 7
        r set gone:$i x
        r del gone:$i
        r hset hash:$i f1 1 f2 2 f3 3
        r hdel hash:$i f1
        r sadd set:$i a b c
        r srem set:$i a
        r zadd zset:$i 1 a 2 b
        r zincrby zset:$i 3 a
        r rpush list:$i a b c d
        r lpop list:$i
        r linsert list:$i before c x
        r set part:$i v
        mmf_remove_here part:$i
    }
    r hset ttl:h f1 1 f2 2
    r hexpire ttl:h 5000 FIELDS 1 f1
    r set ttl:s v ex 5000
    r expire ttl:s 6000
    r xadd stream 1-1 a 1
    r xgroup create stream g1 0
    r select 10
    for {set i 0} {$i < 20} {incr i} {r set other:$i $i; r incrby other:$i 1; r hset otherh:$i a 1 b 2; r hdel otherh:$i a}
    r select 9
}

# Fail if a save that stopped left something: hooks, blocked clients or files. The server can start the next save by itself
# at any time, and that save has a file until its end, so wait for a time with nothing left.
proc mmf_clean {} {
    set dir [lindex [r config get dir] 1]
    wait_for_condition 100 50 {
        [s rdb_bgsave_in_progress] == 0 && [r debug mm-snapshot status] eq {} && [s blocked_clients] == 0 && [glob -nocomplain [file join $dir temp-*]] eq {}
    } else {
        fail "the save left something: in progress [s rdb_bgsave_in_progress], status '[r debug mm-snapshot status]', [s blocked_clients] blocked clients, files [glob -nocomplain [file join $dir temp-*]]"
    }
}

# Wait for the save that starts by itself after a save that stopped. saves: rdb_saves before it (INFO counts the starts).
proc mmf_again {saves} {
    wait_for_condition 200 100 {[s rdb_saves] >= $saves + 2 && [s rdb_bgsave_in_progress] == 0} else {fail "the save does not start again"}
}

# Keys with more elements than the limit of one step (MM_SNAP_BIG_STATE).
proc mmf_populate_big {names} {
    foreach n $names {
        r set big:num:$n 0
        r del big:list:$n big:hash:$n
        r rpush big:list:$n first
        set rd [valkey_deferring_client]
        for {set i 0} {$i < 3000} {incr i} {
            $rd incrby big:num:$n 1
            $rd rpush big:list:$n v$i
            $rd hset big:hash:$n f$i $i
        }
        for {set i 0} {$i < 9000} {incr i} {$rd read}
        $rd close
        r hdel big:hash:$n f1 f2
    }
}

set mmf_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0
    rdbcompression no forkless-infrastructure-enabled yes forkless-policy prefer-forkless mvcc-tombstone-max-age 0}

start_server [list tags {"repl external:skip"} overrides $mmf_overrides] {
start_server [list overrides $mmf_overrides] {
    set mmf_fork [file join [lindex [r config get dir] 1] fork.rdb]
    foreach level {0 -1} {[srv $level client] debug mm-gc-pause 1}
    r debug mm-snapshot verify 1
    mmf_populate 300

    test {MM snapshot: the save has the state of a save with fork} {
        mmf_fork_save $mmf_fork
        r bgsave
        assert_equal forkless [s rdb_current_bgsave_type]
        waitForBgsave r
        foreach t $::mmf_tables {assert_morethan [llength [dict get [mmf_rdb_state $mmf_fork] $t]] 100}
        mmf_compare $mmf_fork [mmf_path]
    }

    foreach {t pattern change insert} {
        ops num:* {r incrby $k 3} {r incrby new:$i 1}
        clocks str:* {r set $k new} {r set new:$i v}
        lists list:* {r rpush $k y; r lpop $k} {r rpush new:$i a}
        marks mark:* {r debug mm-ops-gc [expr {[clock microseconds] + 1000}]; r incrby $k 1; r debug mm-ops-gc [expr {[clock microseconds] + 1000}]} {r set new:$i 1; r incrby new:$i 1}
        partial part:* {r set $k v} {r set new:$i v; mmf_remove_here new:$i}
        elems hash:* {r hset $k f2 9 f4 1; r hdel $k f3} {r hset new:$i f 1; r hdel new:$i f}
    } {
        test "MM snapshot: change, insert and delete before and after the cursor of the table $t" {
            mmf_fork_save $mmf_fork
            mmf_start $t 100
            if {$t eq {partial}} {
                set keys {}
                for {set i 0} {$i < 300} {incr i} {lappend found([r debug mm-snapshot passed $t part:$i]) part:$i}
                set changed [list [lindex $found(1) 0] [lindex $found(0) 0]]
                set deleted [list [lindex $found(1) 1] [lindex $found(0) 1]]
                unset found
            } else {
                set changed [mmf_two $t $pattern]
                foreach k $changed {eval $change}
                r select 10
                r incrby other:1 5
                r del other:2 otherh:3
                r select 9
                r rename [lindex $changed 0] moved:0
                r rename [lindex $changed 1] moved:1
                set deleted [mmf_two $t $pattern]
                set changed {}
            }
            foreach k $changed {eval $change}
            foreach k $deleted {r del $k}
            for {set i 0} {$i < 50} {incr i} {eval $insert}
            mmf_end
            assert_equal 0 [s mm_snapshot_check_failures]
            assert_equal forkless [s rdb_last_bgsave_type]
            mmf_compare $mmf_fork [mmf_path]
            foreach k [r keys new:*] {r del $k}
        }
    }

    test {MM snapshot: GC, expire and eviction during a save} {
        for {set i 0} {$i < 50} {incr i} {r set ttl:$i v px 1}
        r set ttl:last v
        after 5
        for {set i 0} {$i < 50} {incr i} {r get ttl:$i}
        for {set i 0} {$i < 50} {incr i} {r set exp:$i v px 1500; r hset hexp:$i f 1 g 2; r hdel hexp:$i g; r pexpire hexp:$i 1500}
        for {set i 0} {$i < 200} {incr i} {r set gc:$i 1; r incrby gc:$i 1}
        mmf_fork_save $mmf_fork
        mmf_start ops 50
        r debug mm-gc-pause 0
        r config set mvcc-tombstone-max-age 1
        set ops [s mm_ops_entries]
        set tombs [s mvcc_tombstones]
        r config set maxmemory-policy allkeys-random
        r config set maxmemory 1
        catch {r set evict:now v}
        r config set maxmemory 0
        wait_for_condition 100 100 {[s mvcc_tombstones] < $tombs && [s expired_keys] > 60} else {fail "no GC during the save"}
        assert_morethan [s evicted_keys] 0
        r debug mm-gc-pause 1
        r config set mvcc-tombstone-max-age 0
        mmf_end
        assert_equal 0 [s mm_snapshot_check_failures]
        assert_equal forkless [s rdb_last_bgsave_type]
        set a [mmf_rdb_state $mmf_fork]
        set b [mmf_rdb_state [mmf_path]]
        foreach t $::mmf_tables {assert {[dict get $a $t] eq [dict get $b $t]}}
    }

    test {MM snapshot: a client that writes to a key with a large state waits, a transaction does not} {
        mmf_populate_big {a b c}
        mmf_fork_save $mmf_fork
        mmf_start ops 0
        set clients {}
        foreach cmd {{incrby big:num:a 1} {rpush big:list:a x} {hset big:hash:a f3 new}} {
            set rd [valkey_deferring_client]
            $rd {*}$cmd
            lappend clients $rd
        }
        wait_for_condition 50 20 {[s blocked_clients] == 3} else {fail "the clients do not wait"}
        assert_match {*jobs=3*} [r debug mm-snapshot status]
        r multi
        r incrby big:num:b 1
        r lpop big:list:b
        r hdel big:hash:b f4
        assert_equal {3001 first 1} [r exec]
        r set str:1 during
        mmf_end
        assert_equal {3001 3002 0} [lmap rd $clients {$rd read}]
        foreach rd $clients {$rd close}
        assert_equal 0 [s mm_snapshot_check_failures]
        assert_equal forkless [s rdb_last_bgsave_type]
        mmf_compare $mmf_fork [mmf_path]
    }

    test {MM snapshot: the GC and a delete during a save with large states} {
        mmf_fork_save $mmf_fork
        mmf_start clocks 10
        r debug mm-ops-gc [expr {[clock microseconds] + 1000}]
        set clients [list [valkey_deferring_client] [valkey_deferring_client]]
        [lindex $clients 0] del big:hash:c
        [lindex $clients 1] unlink big:list:c
        wait_for_condition 50 20 {[s blocked_clients] == 2} else {fail "the clients do not wait"}
        mmf_end
        foreach rd $clients {
            assert_equal 1 [$rd read]
            $rd close
        }
        assert_equal 0 [s mm_snapshot_check_failures]
        mmf_compare $mmf_fork [mmf_path]
    }

    test {MM snapshot: the frames of a peer for keys that are not in the save} {
        mmf_fork_save $mmf_fork
        mmf_start clocks 100
        set peer [valkey_client]
        $peer select 9
        $peer replconf capa rreplay-peer
        set origin [string repeat 7 40]
        for {set i 1} {$i <= 20} {incr i} {
            set ts [expr {[clock microseconds] + $i}]
            mm_peer_rreplay $peer $origin 9 $i $ts set peer:$i v
        }
        $peer close
        mmf_end
        assert_equal v [r get peer:20]
        assert_equal 0 [s mm_snapshot_check_failures]
        mmf_compare $mmf_fork [mmf_path]
    }

    # Partial writes, writes of an element, late writes and deletes of a peer, to keys that the scan of each table passed
    # and to keys that it did not pass. A key with a value of more than 512 bytes, and a key with a large state, waits.
    foreach t $::mmf_tables {
        test "MM snapshot: the frames of a peer for keys of the save during the scan of the table $t" {
            set rid [expr {1000 * ([lsearch $::mmf_tables $t] + 1)}]
            set origin [string repeat 6 40]
            r del stream
            mmf_populate 80
            for {set i 0} {$i < 40} {incr i} {
                r set fn:$i 1
                r incrby fn:$i 5
                r hset fh:$i a 1 b [string repeat x 1000]
                r hdel fh:$i a
                r rpush fl:$i a b c
                r lpop fl:$i
                r set fd:$i v
            }
            mmf_populate_big {p}
            set late [expr {[clock microseconds] - 60000000}]
            mmf_fork_save $mmf_fork
            set waits [s mm_forkless_frame_waits]
            mmf_start $t 60
            set peer [valkey_deferring_client]
            $peer select 9
            $peer read
            $peer replconf capa rreplay-peer
            $peer read
            set rids {}
            for {set i 0} {$i < 40} {incr i} {
                set ts [clock microseconds]
                foreach {clock payload} [list \
                    $ts [list MMOP fn:$i $ts $origin INCRBY 5] \
                    $ts [list hset fh:$i c new] \
                    $late [list hset fh:$i b late z late] \
                    $late [list set fn:$i late] \
                    $ts [list del fd:$i]] {
                    $peer rreplay $origin 9 [incr rid] $clock {*}$payload
                    lappend rids $rid
                }
            }
            set ts [clock microseconds]
            $peer rreplay $origin 9 [incr rid] $ts MMOP big:num:p $ts $origin INCRBY 7
            lappend rids $rid
            wait_for_condition 100 20 {[s mm_forkless_frame_waits] > $waits} else {fail "no frame waits for the save"}
            assert_equal PONG [r ping]
            mmf_end
            mm_peer_acks $peer $rids
            $peer close
            assert_equal 0 [s blocked_clients]
            for {set i 0} {$i < 40} {incr i} {
                assert_equal 11 [r get fn:$i]
                assert_equal new [r hget fh:$i c]
                assert_equal 1000 [string length [r hget fh:$i b]]
                assert_equal 0 [r exists fd:$i]
            }
            assert_equal 3007 [r get big:num:p]
            assert_equal 0 [s mm_snapshot_check_failures]
            assert_equal forkless [s rdb_last_bgsave_type]
            mmf_compare $mmf_fork [mmf_path]
        }
    }

    test {MM snapshot: hash fields that expire during the scan} {
        for {set i 0} {$i < 100} {incr i} {
            r hset hx:$i f 1 g 2
            r hpexpire hx:$i 1500 FIELDS 1 f
            r hset hxall:$i f 1
            r hpexpire hxall:$i 1500 FIELDS 1 f
        }
        mmf_fork_save $mmf_fork
        set before [s expired_fields]
        mmf_start elems 50
        r debug mm-gc-pause 0
        r config set mvcc-tombstone-max-age 1
        wait_for_condition 100 100 {[s expired_fields] >= $before + 200} else {fail "the fields do not expire during the scan"}
        r debug mm-gc-pause 1
        r config set mvcc-tombstone-max-age 0
        mmf_end
        assert_equal 0 [s mm_snapshot_check_failures]
        assert_equal forkless [s rdb_last_bgsave_type]
        set a [mmf_rdb_state $mmf_fork]
        set b [mmf_rdb_state [mmf_path]]
        foreach t $::mmf_tables {assert {[dict get $a $t] eq [dict get $b $t]}}
        r del stream
        mmf_populate 300
    }

    foreach t $::mmf_tables {
        test "MM snapshot: the commands of each type during the scan of the table $t" {
            for {set i 0} {$i < 24} {incr i} {
                r del c:s:$i c:n:$i c:h:$i c:t:$i c:z:$i c:l:$i c:x:$i c:p:$i c:d:$i
                r set c:s:$i abcdef
                r append c:s:$i g
                r set c:n:$i 1
                r incrbyfloat c:n:$i 1.5
                r hset c:h:$i a 1 b 2 c 3 d 4
                r hexpire c:h:$i 5000 FIELDS 1 a
                r hdel c:h:$i d
                r sadd c:t:$i a b c
                r srem c:t:$i c
                r zadd c:z:$i 1 a 2 b
                r zrem c:z:$i b
                r rpush c:l:$i a b c d e
                r lset c:l:$i 2 x
                r lrem c:l:$i 1 b
                r xadd c:x:$i 1-1 a 1
                r xgroup create c:x:$i g 0
                r pfadd c:p:$i a
                r pfadd c:p:$i b
                r set c:d:$i v ex 5000
                r expire c:d:$i 6000
            }
            mmf_fork_save $mmf_fork
            set size [llength [dict get [mmf_rdb_state $mmf_fork] $t]]
            mmf_start $t [expr {$size / 2}]
            for {set i 0} {$i < 24} {incr i} {
                r setrange c:s:$i 2 XX
                r setbit c:s:$i 3 1
                r bitfield c:n:$i set u8 0 65
                r getset c:n:$i 5
                r decr c:n:$i
                r hincrby c:h:$i b 2
                r hpexpire c:h:$i 600000 FIELDS 1 b
                r hpersist c:h:$i FIELDS 1 a
                r hset c:h:$i e 5
                r spop c:t:$i
                r smove c:t:$i c:t2:$i a
                r sunionstore c:t3:$i c:t:$i c:t2:$i
                r zincrby c:z:$i 2 a
                r zpopmin c:z:$i
                r zadd c:z:$i 5 n
                r lmove c:l:$i c:l2:$i left right
                r linsert c:l:$i before x y
                r ltrim c:l:$i 0 1
                r xadd c:x:$i 2-1 b 2
                r xdel c:x:$i 1-1
                r xsetid c:x:$i 9-9
                r xgroup destroy c:x:$i g
                r pfadd c:p:$i c
                r persist c:d:$i
                r pexpire c:d:$i 900000
                r getex c:d:$i ex 700
                r copy c:h:$i c:h2:$i
                r rename c:s:$i c:s2:$i
                r eval {server.call('incr', KEYS[1]); server.call('hdel', KEYS[2], 'e')} 2 c:n:$i c:h:$i
                r multi
                r move c:p:$i 10
                r del c:z:$i
                r exec
                r restore c:d:$i 0 [r dump c:d:$i] replace
            }
            mmf_end
            assert_equal 0 [s mm_snapshot_check_failures]
            assert_equal forkless [s rdb_last_bgsave_type]
            mmf_compare $mmf_fork [mmf_path]
            r select 10
            for {set i 0} {$i < 24} {incr i} {r del c:p:$i}
            r select 9
        }
    }

    foreach t $::mmf_tables {
        test "MM snapshot: the check finds a change of the table $t that has no hook" {
            set failures [s mm_snapshot_check_failures]
            for {set i 0} {$i < 300} {incr i} {r incrby hook:$i 1; r hset hookh:$i a 1 b 2; r hdel hookh:$i a; r rpush hookl:$i a; r set hookp:$i v; mmf_remove_here hookp:$i}
            for {set i 0} {$i < 300} {incr i} {r set hookm:$i 1; r incrby hookm:$i 1}
            r debug mm-snapshot verify 0
            mmf_start $t 1
            r debug mm-snapshot drop-hook all
            for {set i 0} {$i < 300} {incr i} {r del hook:$i hookh:$i hookl:$i; r set hookp:$i v; r set hookm:$i 2}
            r debug mm-snapshot resume
            wait_for_condition 100 50 {[s mm_snapshot_check_failures] == $failures + 1 && [s rdb_last_bgsave_type] eq {fork} &&
                [s rdb_bgsave_in_progress] == 0} else {fail "no check failure or no save with fork"}
            r debug mm-snapshot drop-hook none
            r debug mm-snapshot verify 1
            verify_log_message 0 "*the check of the multi-master state failed*" 0
            mmf_clean
            assert_equal ok [s rdb_last_bgsave_status]
            r bgsave
            assert_equal forkless [s rdb_current_bgsave_type]
            waitForBgsave r
            assert_equal [expr {$failures + 1}] [s mm_snapshot_check_failures]
        }
    }

    test {MM snapshot: a save that stops in each table leaves nothing} {
        mmf_populate_big a
        foreach t $::mmf_tables {
            mmf_start $t 0
            set rd [valkey_deferring_client]
            if {$t eq {ops}} {
                $rd incrby big:num:a 1
                wait_for_condition 50 20 {[s blocked_clients] == 1} else {fail "the client does not wait"}
            }
            r bgsave cancel
            mmf_clean
            if {$t eq {ops}} {assert_equal 3001 [$rd read]}
            $rd close
            r debug mm-snapshot resume
        }
        mmf_fork_save $mmf_fork
        r bgsave
        assert_equal forkless [s rdb_current_bgsave_type]
        waitForBgsave r
        mmf_compare $mmf_fork [mmf_path]
    }

    test {MM snapshot: a save that stops while it writes the keys leaves nothing} {
        r config set rdb-key-save-delay 1000
        r bgsave
        wait_for_condition 100 20 {[r debug mm-snapshot status] eq {}} else {fail "the scan did not end"}
        assert_equal 1 [s rdb_bgsave_in_progress]
        r bgsave cancel
        mmf_clean
        r config set rdb-key-save-delay 0
    }

    test {MM snapshot: a FLUSHALL of a peer stops the save in the tables} {
        r del stream
        mmf_populate 80
        set failures [s mm_snapshot_check_failures]
        set saves [s rdb_saves]
        mmf_start elems 50
        set peer [valkey_client]
        $peer select 9
        $peer replconf capa rreplay-peer
        mm_peer_rreplay $peer [string repeat 5 40] 9 1 [expr {[clock microseconds] - 3600000000}] flushall
        $peer close
        r debug mm-snapshot resume
        mmf_clean
        assert_equal $failures [s mm_snapshot_check_failures]
        mmf_again $saves
        assert_equal forkless [s rdb_last_bgsave_type]
        assert_equal ok [s rdb_last_bgsave_status]
    }

    test {MM snapshot: a flush and multi-master off stop the save in the tables} {
        mmf_start lists 1
        r flushall
        r debug mm-snapshot resume
        mmf_clean
        mmf_populate 20
        set saves [s rdb_saves]
        mmf_start clocks 1
        r config set multi-master no
        r debug mm-snapshot resume
        mmf_clean
        r config set multi-master yes
        r set k v
        mmf_again $saves
        assert_equal ok [s rdb_last_bgsave_status]
        assert_equal v [r get k]
    }

    test {MM snapshot: a save that started with multi-master off has the state and the data of its start after multi-master goes on} {
        r flushall
        for {set i 0} {$i < 100} {incr i} {
            r incrby on:cnt:$i 10
            r append on:app:$i a
            r rpush on:list:$i a b
            r set on:str:$i old
        }
        set late [clock microseconds]
        after 2
        for {set i 0} {$i < 100} {incr i} {
            r incrby on:cnt:$i 10
            r append on:app:$i c
        }
        r config set multi-master no
        set fork [file join [lindex [r config get dir] 1] fork-on.rdb]
        mmf_fork_save $fork
        r config set rdb-key-save-delay 5000
        r bgsave
        assert_equal forkless [s rdb_current_bgsave_type]
        r config set multi-master yes
        set peer [valkey_client]
        $peer select 9
        $peer replconf capa rreplay-peer
        set origin [string repeat 6 40]
        set rid 0
        for {set i 99} {$i >= 0} {incr i -7} {
            mm_peer_rreplay $peer $origin 9 [incr rid] $late MMOP on:cnt:$i $late $origin INCRBY 5
            mm_peer_rreplay $peer $origin 9 [incr rid] $late MMOP on:app:$i $late $origin APPEND b
            mm_peer_rreplay $peer $origin 9 [incr rid] [clock microseconds] set on:str:$i new
            r rpush on:list:$i c
        }
        $peer close
        assert_equal {25 abc new {a b c}} [list [r get on:cnt:99] [r get on:app:99] [r get on:str:99] [r lrange on:list:99 0 -1]]
        assert_equal 1 [s rdb_bgsave_in_progress]
        r config set rdb-key-save-delay 0
        waitForBgsave r
        assert_equal {ok forkless} [list [s rdb_last_bgsave_status] [s rdb_last_bgsave_type]]
        mmf_compare $fork [mmf_path]
    }
}
}

# A node with a peer that is away, so a forced GC leaves a record of the elements of each key, in its packed form.
start_server [list tags {"repl external:skip"} overrides $mmf_overrides] {
start_server [list overrides $mmf_overrides] {
    test {MM snapshot: the packed records of a forced GC that open and pack again during a save} {
        set fork [file join [lindex [r config get dir] 1] fork.rdb]
        r debug mm-snapshot verify 1
        r replicaof add 127.0.0.1 [find_available_port $::baseport $::portcount]
        for {set i 0} {$i < 300} {incr i} {r hset pk:$i f1 v f2 v}
        r config set mvcc-tombstone-max-age 1
        wait_for_condition 100 100 {[s mvcc_element_records_packed] == 300} else {fail "[s mvcc_element_records_packed] packed records"}
        mmf_fork_save $fork
        assert_equal 300 [llength [dict get [mmf_rdb_state $fork] elems]]
        mmf_start elems 100
        set changed [mmf_two elems pk:*]
        foreach k $changed {r hset $k f3 v}
        assert_equal 298 [s mvcc_element_records_packed]
        wait_for_condition 100 100 {[s mvcc_element_records_packed] == 300} else {fail "the GC packed [s mvcc_element_records_packed] records during the save"}
        foreach k $changed {r del $k}
        foreach k [mmf_two elems pk:*] {r hset $k f4 v}
        r debug mm-tombstone-check
        mmf_end
        assert_equal 0 [s mm_snapshot_check_failures]
        assert_equal forkless [s rdb_last_bgsave_type]
        mmf_compare $fork [mmf_path]
        wait_for_condition 100 100 {[s mvcc_element_records_packed] == 298} else {fail "[s mvcc_element_records_packed] packed records after the save"}
        r debug mm-tombstone-check
    }
}
}
