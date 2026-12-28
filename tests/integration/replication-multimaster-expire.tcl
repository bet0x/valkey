# Expires in multi-master: each node expires keys itself, at the absolute TTL of the key. An expire is a delete of the
# key at the clock of the expire time: writes that are older go, newer writes stay. A node that expires a key sends the
# expire to its peers (MMEXPIRED), so a peer that has a later TTL (from a TTL write that the node did not have yet)
# deletes the same writes. The frames of the nodes are applied on fake peer links in a set order. Active expire is off:
# a node expires a key when a command reads it, so each expire is in the frames of that command.

# Run script on node r (server level) and return the RREPLAY frames that r sends for it.
proc mme_frames {r level script} {
    set repl [attach_to_replication_stream_on_connection $level]
    uplevel 1 $script
    $r set mme:sentinel [incr ::mme_sentinel]
    set frames {}
    while 1 {
        set cmd [read_from_replication_stream $repl]
        if {$cmd eq {}} {fail "no sentinel in the replication stream"}
        if {[string tolower [lindex $cmd 0]] ne {rreplay}} continue
        if {[string tolower [lindex $cmd 5]] eq {set} && [lindex $cmd 6] eq {mme:sentinel}} break
        lappend frames $cmd
    }
    close_replication_stream $repl
    return $frames
}

# Apply RREPLAY frames on a fake peer link of node r (address {host port}).
proc mme_feed {r frames} {
    set peer [valkey_client_by_addr [lindex $r 0] [lindex $r 1]]
    $peer select 9
    assert_equal OK [$peer replconf capa rreplay-peer]
    foreach f $frames {
        incr ::mme_rid
        lassign $f - origin db - ts
        mm_peer_rreplay $peer $origin $db $::mme_rid $ts {*}[lrange $f 5 end]
    }
    $peer close
}

# Note the end of a TTL of ms milliseconds that a command set just now (the TTL is long, so that the writes of the test
# before the expire are older than the expire also on a slow host).
proc mme_ttl_mark {ms} {
    set ::mme_ttl_end [expr {[clock milliseconds] + $ms + 50}]
}

# Wait until the TTL of mme_ttl_mark is over.
proc mme_after_ttl {} {
    set d [expr {$::mme_ttl_end - [clock milliseconds]}]
    if {$d > 0} {after $d}
}

# Return 1 if one of the frames has the payload command cmd.
proc mme_has {frames cmd} {
    foreach f $frames {
        if {[string tolower [lindex $f 5]] eq [string tolower $cmd]} {return 1}
    }
    return 0
}

# Type, value and TTL state (-1 no TTL, ttl a TTL, -2 no key) of a key.
proc mme_state {r k} {
    set t [$r type $k]
    switch $t {
        list {set v [$r lrange $k 0 -1]}
        hash {set v [lsort [$r hgetall $k]]}
        set {set v [lsort [$r smembers $k]]}
        zset {set v [$r zrange $k 0 -1 withscores]}
        string {set v [$r get $k]}
        stream {set v [llength [$r xrange $k - +]]}
        default {set v {}}
    }
    set p [$r pttl $k]
    if {$p > 0} {set p ttl}
    list $t $v $p
}

# Write of the first value and of a second value of a key of each type, and the state of the key with only the second value.
set ::mme_types {
    list {rpush %K% a} {rpush %K% b} {list b -1}
    hash {hset %K% f1 a} {hset %K% f2 b} {hash {b f2} -1}
    set {sadd %K% a} {sadd %K% b} {set b -1}
    zset {zadd %K% 1 a} {zadd %K% 2 b} {zset {b 2} -1}
    stream {xadd %K% * f a} {xadd %K% * f b} {stream 1 -1}
    string {set %K% 10} {incr %K%} {string 1 -1}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set addrA [list [srv -2 host] [srv -2 port]]
    set addrB [list [srv -1 host] [srv -1 port]]
    set addrC [list [srv 0 host] [srv 0 port]]
    set ::mme_rid 0
    set ::mme_sentinel 0
    foreach n [list $A $B $C] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set mvcc-tombstone-max-age 0
        $n debug set-active-expire 0
        $n select 9
    }

    foreach {name first second expected} $::mme_types {
        foreach order {0 1} {
            test "MM expire: a node with a later TTL deletes what the expire of a peer deleted ($name, order $order)" {
                set k "mme:peer:$name:$order"
                set w1 [string map [list %K% $k] $first]
                set w2 [string map [list %K% $k] $second]
                set f0 [mme_frames $A -2 "\$A $w1; \$A pexpire $k 1000; mme_ttl_mark 1000"]
                mme_feed $addrB $f0
                mme_feed $addrC $f0
                set fb1 [mme_frames $B -1 "\$B pexpire $k 100000"]
                set sent [status $C mm_expire_sent]
                set fc [mme_frames $C 0 {mme_after_ttl; $C exists $k}]
                assert_equal 1 [mme_has $fc MMEXPIRED]
                assert_equal [expr {$sent + 1}] [status $C mm_expire_sent]
                set fa [mme_frames $A -2 "\$A exists $k"]
                set fb2 [mme_frames $B -1 "\$B $w2"]
                set fbs [expr {$order ? [concat $fb2 $fb1] : [concat $fb1 $fb2]}]
                mme_feed $addrA $fbs
                mme_feed $addrC $fbs
                set received [status $B mm_expire_received]
                mme_feed $addrB [concat $fc $fa]
                assert_morethan [status $B mm_expire_received] $received
                assert_equal $expected [mme_state $A $k]
                assert_equal $expected [mme_state $B $k]
                assert_equal $expected [mme_state $C $k]
            }
        }
    }

    foreach {name first second expected} [concat $::mme_types {string-full {set %K% 10} {set %K% 20 keepttl} {string 20 -1}}] {
        test "MM expire: a TTL write that comes after newer writes expires the key before them ($name)" {
            set k "mme:late:$name"
            set w1 [string map [list %K% $k] $first]
            set w2 [string map [list %K% $k] $second]
            set f0 [mme_frames $A -2 "\$A $w1"]
            mme_feed $addrB $f0
            mme_feed $addrC $f0
            set fa [mme_frames $A -2 "\$A pexpire $k 1000; mme_ttl_mark 1000"]
            set fa2 [mme_frames $A -2 "mme_after_ttl; \$A exists $k"]
            set fb [mme_frames $B -1 "\$B $w2"]
            mme_feed $addrA $fb
            mme_feed $addrC $fb
            set split [status $C mm_expire_split]
            set expired [status $C expired_keys]
            mme_feed $addrC $fa
            mme_feed $addrB $fa
            if {![string match string* $name]} {
                assert_morethan [status $C mm_expire_split] $split
                assert_morethan [status $C expired_keys] $expired
            }
            assert_equal $expected [mme_state $B $k]
            assert_equal $expected [mme_state $C $k]
            mme_feed $addrB $fa2
            mme_feed $addrC $fa2
            assert_equal $expected [mme_state $A $k]
            assert_equal $expected [mme_state $B $k]
            assert_equal $expected [mme_state $C $k]
        }
    }

    foreach {name first second expected} $::mme_types {
        test "MM expire: a write older than the expire that comes after the expire does not make the key again ($name)" {
            set k "mme:old:$name"
            set w1 [string map [list %K% $k] $first]
            set w2 [string map [list %K% $k] $second]
            set f0 [mme_frames $A -2 "\$A $w1; \$A pexpire $k 1000; mme_ttl_mark 1000"]
            mme_feed $addrB $f0
            mme_feed $addrC $f0
            set fb [mme_frames $B -1 "\$B $w2"]
            set fc [mme_frames $C 0 "mme_after_ttl; \$C exists $k"]
            mme_feed $addrC $fb
            assert_equal {none {} -2} [mme_state $C $k]
            mme_feed $addrA $fb
            assert_equal {none {} -2} [mme_state $A $k]
            assert_equal {none {} -2} [mme_state $B $k]
        }
    }

    test {MM expire: a write in the millisecond of the TTL goes with the key} {
        set k mme:samems
        set when [expr {[clock milliseconds] + 1000}]
        set ::mme_ttl_end [expr {$when + 50}]
        set f0 [mme_frames $A -2 "\$A hset $k f1 a; \$A pexpireat $k $when"]
        mme_feed $addrC $f0
        set fc [mme_frames $C 0 "mme_after_ttl; \$C exists $k"]
        assert_equal {none {} -2} [mme_state $C $k]
        set peer [valkey_client_by_addr [lindex $addrC 0] [lindex $addrC 1]]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        $peer rreplay [status $B mm_origin_id] 9 [incr ::mme_rid] [expr {$when * 1000 + 500}] HSET $k f2 b
        $peer close
        assert_equal {none {} -2} [mme_state $C $k]
    }

    test {MM expire: an old DEL of a list removes its TTL, also for later writes (the TTL register)} {
        set k mme:olddel
        set f0 [mme_frames $A -2 "\$A rpush $k a; \$A pexpire $k 100000"]
        mme_feed $addrB $f0
        set fd [mme_frames $A -2 "\$A del $k"]
        set fb [mme_frames $B -1 "\$B rpush $k b"]
        mme_feed $addrB $fd
        assert_equal {list b -1} [mme_state $B $k]
        mme_feed $addrA $fb
        assert_equal {list b -1} [mme_state $A $k]
        set fa [mme_frames $A -2 "\$A rpush $k c"]
        mme_feed $addrB $fa
        assert_equal {list {b c} -1} [mme_state $B $k]
        assert_equal {list {b c} -1} [mme_state $A $k]
    }

    test {MM expire: a TTL write after the expire that a peer sent gives its TTL to a key that a newer write makes, on each node} {
        set k mme:register
        set f0 [mme_frames $A -2 "\$A rpush $k a"]
        mme_feed $addrB $f0
        mme_feed $addrC $f0
        set fa [mme_frames $A -2 "\$A pexpire $k 1000; mme_ttl_mark 1000"]
        mme_feed $addrB $fa
        set fc1 [mme_frames $C 0 "\$C pexpire $k 100000"]
        set fb [mme_frames $B -1 "mme_after_ttl; \$B exists $k"]
        assert_equal 1 [mme_has $fb MMEXPIRED]
        set fc2 [mme_frames $C 0 "\$C pexpire $k 200000"]
        mme_feed $addrC [concat $fa $fb]
        assert_equal {none {} -2} [mme_state $C $k]
        mme_feed $addrB [concat $fc1 $fc2]
        set fb2 [mme_frames $B -1 "\$B rpush $k b"]
        mme_feed $addrC $fb2
        assert_equal {list b ttl} [mme_state $B $k]
        assert_equal {list b ttl} [mme_state $C $k]
        mme_feed $addrA [concat $fc1 $fb $fc2 $fb2]
        assert_equal {list b ttl} [mme_state $A $k]
        assert_equal [$B pexpiretime $k] [$C pexpiretime $k]
        assert_equal [$B pexpiretime $k] [$A pexpiretime $k]
    }

    test {MM expire: a TTL write older than the expire does not come back with an older write that comes later} {
        set k mme:stale
        set f0 [mme_frames $A -2 "\$A rpush $k a"]
        mme_feed $addrB $f0
        mme_feed $addrC $f0
        set fb [mme_frames $B -1 "\$B rpush $k x"]
        set fa [mme_frames $A -2 "\$A pexpire $k 1000; mme_ttl_mark 1000"]
        mme_feed $addrC $fa
        set fc [mme_frames $C 0 "mme_after_ttl; \$C exists $k"]
        set fa2 [mme_frames $A -2 "\$A rpush $k b"]
        mme_feed $addrC $fa2
        mme_feed $addrC $fb
        assert_equal {list b -1} [mme_state $C $k]
        mme_feed $addrA [concat $fb $fc]
        mme_feed $addrB [concat $fa $fc $fa2]
        assert_equal {list b -1} [mme_state $A $k]
        assert_equal {list b -1} [mme_state $B $k]
    }

    test {MM expire: a TTL in the past removes a list with a later TTL at the clock of the write, not of the old TTL} {
        set k mme:pastttl
        set f0 [mme_frames $A -2 "\$A rpush $k a; \$A pexpire $k 100000"]
        mme_feed $addrB $f0
        mme_feed $addrC $f0
        set fb [mme_frames $B -1 "\$B expireat $k 1"]
        assert_equal {none {} -2} [mme_state $B $k]
        mme_feed $addrC $fb
        set fc [mme_frames $C 0 "\$C rpush $k b"]
        mme_feed $addrB $fc
        assert_equal {list b -1} [mme_state $B $k]
        assert_equal {list b -1} [mme_state $C $k]
    }

    test {MM expire: a peer with the same TTL applies an MMEXPIRED as its own expire, without a frame of its own} {
        set k mme:same
        set f0 [mme_frames $A -2 "\$A hset $k f v; \$A pexpire $k 1000; mme_ttl_mark 1000"]
        mme_feed $addrB $f0
        set fa [mme_frames $A -2 "mme_after_ttl; \$A exists $k"]
        assert_equal 1 [mme_has $fa MMEXPIRED]
        set rd [valkey_deferring_client -1]
        $rd select 9
        $rd read
        $rd subscribe __keyevent@9__:expired
        $rd read
        $B config set notify-keyspace-events Ex
        set sent [status $B mm_expire_sent]
        set skipped [status $B mm_expire_skipped]
        set received [status $B mm_expire_received]
        mme_feed $addrB $fa
        assert_equal $sent [status $B mm_expire_sent]
        assert_equal $skipped [status $B mm_expire_skipped]
        assert_equal [expr {$received + 1}] [status $B mm_expire_received]
        assert_equal {message __keyevent@9__:expired mme:same} [lrange [$rd read] 0 2]
        assert_equal 0 [$B exists $k]
        $rd close
        $B config set notify-keyspace-events ""
    }

    test {MM expire: MMEXPIRED is only a payload of an RREPLAY frame} {
        assert_error {*only a payload of an RREPLAY frame*} {$A mmexpired mme:x 1}
    }

    test {MM expire: a local write with a clock after the TTL expires the key before the write} {
        set f0 [mme_frames $B -1 "\$B rpush mme:lc:list a; \$B pexpire mme:lc:list 2000; \$B set mme:lc:str 10; \$B pexpire mme:lc:str 2000"]
        mme_feed $addrC $f0
        set ahead [expr {[clock microseconds] + 5000000}]
        set peer [valkey_client_by_addr [lindex $addrB 0] [lindex $addrB 1]]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        $peer rreplay [status $A mm_origin_id] 9 [incr ::mme_rid] $ahead SET mme:ahead 1
        $peer close
        set split [status $B mm_expire_split]
        set fb [mme_frames $B -1 "\$B rpush mme:lc:list b; \$B set mme:lc:str 20 keepttl"]
        assert_equal [expr {$split + 2}] [status $B mm_expire_split]
        assert_equal {list b -1} [mme_state $B mme:lc:list]
        assert_equal {string 20 -1} [mme_state $B mme:lc:str]
        mme_feed $addrC $fb
        assert_equal {list b -1} [mme_state $C mme:lc:list]
        assert_equal {string 20 -1} [mme_state $C mme:lc:str]
    }

    foreach {name first second expected} $::mme_types {
        test "MM expire: a local write that the clock puts at the last microsecond of the TTL has the same order on all nodes ($name)" {
            set k "mme:lastus:$name"
            set w1 [string map [list %K% $k] $first]
            set w2 [string map [list %K% $k] $second]
            set when [expr {[clock milliseconds] + 1500}]
            set ::mme_ttl_end [expr {$when + 50}]
            set f0 [mme_frames $A -2 "\$A $w1; \$A pexpireat $k $when"]
            mme_feed $addrB $f0
            mme_feed $addrC $f0
            set raise [expr {$when * 1000 + 998}]
            set fb [mme_frames $B -1 "\$B multi; \$B debug mm-clock-raise $raise; \$B $w2; \$B exec"]
            set fc [mme_frames $C 0 "mme_after_ttl; \$C exists $k"]
            mme_feed $addrC $fb
            set fb2 [mme_frames $B -1 "\$B exists $k"]
            mme_feed $addrB $fc
            mme_feed $addrC $fb2
            assert_equal [mme_state $B $k] [mme_state $C $k]
            if {![string match string* $name]} {
                assert_equal $expected [mme_state $B $k]
            }
        }
    }

    # TTLs far in the future: the expire clock (ms * 1000 + 999) of each is above the clock ceiling (MVCC_CLOCK_MAX).
    # 2^62 ms and 2^64 / 1000 ms wrapped to a clock of a few microseconds, EXPIREAT 4611686018427388 (s) to 96999 us.
    foreach {name first ttl second expected} {
        hash-2^62 {hset %K% f a} {pexpireat %K% 4611686018427387904} {hset %K% g b} {hash {a b f g} ttl}
        hash-2^64/1000 {hset %K% f a} {pexpireat %K% 18446744073709552} {hset %K% g b} {hash {a b f g} ttl}
        list-9e18 {rpush %K% a} {pexpireat %K% 9000000000000000000} {rpush %K% b} {list {a b} ttl}
        set-llong-max {sadd %K% a} {pexpireat %K% 9223372036854775807} {sadd %K% b} {set {a b} ttl}
        zset-expireat {zadd %K% 1 a} {expireat %K% 4611686018427388} {zadd %K% 2 b} {zset {a 1 b 2} ttl}
        stream-2^62 {xadd %K% * f a} {pexpireat %K% 4611686018427387904} {xadd %K% * f b} {stream 2 ttl}
        string-pxat {set %K% 10 pxat 4611686018427387904} {} {set %K% 20 keepttl} {string 20 ttl}
        string-exat {set %K% 10 exat 4611686018427388} {} {incr %K%} {string 11 ttl}
    } {
        test "MM expire: a TTL far in the future stays after a later write, on each node in each order ($name)" {
            set k "mme:far:$name"
            set fw1 [mme_frames $A -2 "\$A [string map [list %K% $k] $first]"]
            set fttl {}
            if {$ttl ne {}} {set fttl [mme_frames $A -2 "\$A [string map [list %K% $k] $ttl]"]}
            set splits [list [status $A mm_expire_split] [status $B mm_expire_split] [status $C mm_expire_split]]
            set fw2 [mme_frames $A -2 "\$A [string map [list %K% $k] $second]"]
            mme_feed $addrB [concat $fw1 $fttl $fw2]
            mme_feed $addrC [concat $fw1 $fw2 $fttl]
            foreach n [list $A $B $C] {
                assert_equal $expected [mme_state $n $k]
                assert_morethan [$n pttl $k] 1000000000000000
                assert {[status $n mvcc_clock] <= 4611686018427387903}
            }
            assert_equal $splits [list [status $A mm_expire_split] [status $B mm_expire_split] [status $C mm_expire_split]]
        }
    }

    test {MM expire: a field TTL far in the future stays after a later write of the hash, on each node} {
        set k mme:far:field
        set f [mme_frames $A -2 "\$A hset $k f a; \$A hpexpireat $k 4611686018427387904 fields 1 f; \$A hset $k g b"]
        mme_feed $addrB $f
        mme_feed $addrC $f
        foreach n [list $A $B $C] {
            assert_equal {hash {a b f g} -1} [mme_state $n $k]
            assert_morethan [lindex [$n hpttl $k fields 1 f] 0] 1000000000000000
        }
    }
}}}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM expire: a node that applied all frames older than the expire sends no MMEXPIRED} {
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the 2-node mesh did not connect"
        }
        $A debug set-active-expire 0
        $B debug set-active-expire 0
        $A rpush mme:skip a
        $A pexpire mme:skip 300
        wait_for_condition 100 50 {
            [$B pttl mme:skip] > 0
        } else {
            fail "the key did not reach B"
        }
        set sent [status $A mm_expire_sent]
        set skipped [status $A mm_expire_skipped]
        after 1500
        $A set mme:tick 1
        $B set mme:tick 2
        after 1500
        assert_equal 0 [$A exists mme:skip]
        assert_equal $sent [status $A mm_expire_sent]
        assert_equal [expr {$skipped + 1}] [status $A mm_expire_skipped]
        assert_equal 0 [$B exists mme:skip]
        $A debug set-active-expire 1
        $B debug set-active-expire 1
    }
}}

# Two nodes with fake peer links. The nodes keep the multi-master config in their config file, so that a restart (from
# the RDB or from the AOF) has multi-master on at the load.
set mme_mm_overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0}
start_server [list tags {"repl external:skip"} overrides $mme_mm_overrides] {
start_server [list overrides $mme_mm_overrides] {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] {
        $n debug set-active-expire 0
        $n select 9
    }
    set ::mme_origin1 5555555555555555555555555555555555555555
    set ::mme_origin2 6666666666666666666666666666666666666666

    # Apply one RREPLAY frame of a fake origin (with the frame id rid) on the node at level.
    proc mme_frame_to {level origin rid ts args} {
        set peer [valkey_client $level]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        mm_peer_rreplay $peer $origin 9 $rid $ts {*}$args
        $peer close
    }

    # Apply one RREPLAY frame of a fake origin on both nodes.
    proc mme_frame_both {origin ts args} {
        set rid [incr ::mme_rid]
        foreach level {-1 0} {mme_frame_to $level $origin $rid $ts {*}$args}
    }

    # Restart node B (level 0) and return its new client. With aof, B loads an AOF without an RDB preamble, else the RDB.
    proc mme_restart_b {aof} {
        set b [srv 0 client]
        if {$aof} {
            $b config set aof-use-rdb-preamble no
            $b config set appendonly yes
            waitForBgrewriteaof $b
        } else {
            $b save
        }
        $b config rewrite
        restart_server 0 true false
        set b [srv 0 client]
        $b debug set-active-expire 0
        $b select 9
        if {$aof} {
            $b config set appendonly no
            $b config rewrite
        }
        return $b
    }

    test {MM expire: a local expire and the MMEXPIRED of a peer for a key that is not there any more give the same key clock} {
        set when [expr {[clock milliseconds] + 300}]
        mme_frame_both $::mme_origin1 [clock microseconds] SET mme:tomb v PXAT $when
        assert_equal [status $A mm_digest] [status $B mm_digest]
        after [expr {$when - [clock milliseconds] + 50}]
        assert_equal 0 [$A exists mme:tomb]
        assert_equal 0 [$B exists mme:tomb]
        mme_frame_to 0 $::mme_origin2 [incr ::mme_rid] [clock microseconds] MMEXPIRED mme:tomb $when
        assert_equal [status $A mm_digest] [status $B mm_digest]
        assert_equal 0 [$A dbsize]
    }

    test {MM expire: the clock of an expire stays the same after a restart from the RDB} {
        set B [mme_restart_b 0]
        assert_equal [status $A mm_digest] [status $B mm_digest]
        assert_equal OK [$B debug mm-digest-check]
    }

    test {MM expire: the clock of an expire stays the same after a restart from the AOF} {
        set B [mme_restart_b 1]
        assert_equal [status $A mm_digest] [status $B mm_digest]
        assert_equal OK [$B debug mm-digest-check]
    }

    test {MM expire: a field that is newer than the expire of its hash keeps its clock after a restart} {
        set when [expr {[clock milliseconds] + 300}]
        set ts [clock microseconds]
        mme_frame_both $::mme_origin1 $ts HSET mme:h f0 a
        mme_frame_both $::mme_origin1 [expr {$ts + 1}] PEXPIREAT mme:h $when
        after [expr {$when - [clock milliseconds] + 50}]
        assert_equal 0 [$A exists mme:h]
        assert_equal 0 [$B exists mme:h]
        set f1 [expr {$when * 1000 + 999 + 100}]
        mme_frame_both $::mme_origin1 $f1 HSET mme:h f1 b
        assert_equal [status $A mm_digest] [status $B mm_digest]
        foreach aof {0 1} {
            set B [mme_restart_b $aof]
            mme_frame_both $::mme_origin2 [expr {$f1 - 50}] HDEL mme:h f1
            assert_equal b [$A hget mme:h f1]
            assert_equal b [$B hget mme:h f1]
            assert_equal [status $A mm_digest] [status $B mm_digest]
        }
    }

    test {MM expire: a late MMEXPIRED of a peer does not delete a newer field after a restart} {
        foreach aof {0 1} {
            set k mme:late$aof
            set when [expr {[clock milliseconds] + 300}]
            set ts [clock microseconds]
            mme_frame_both $::mme_origin1 $ts HSET $k f0 a
            mme_frame_both $::mme_origin1 [expr {$ts + 1}] PEXPIREAT $k $when
            after [expr {$when - [clock milliseconds] + 50}]
            assert_equal 0 [$A exists $k]
            assert_equal 0 [$B exists $k]
            mme_frame_both $::mme_origin1 [expr {$when * 1000 + 999 + 100}] HSET $k f1 b
            set B [mme_restart_b $aof]
            mme_frame_both $::mme_origin2 [clock microseconds] MMEXPIRED $k $when
            assert_equal b [$A hget $k f1]
            assert_equal b [$B hget $k f1]
            assert_equal [status $A mm_digest] [status $B mm_digest]
            assert_equal OK [$B debug mm-digest-check]
        }
    }

    # Return the element entry of the MVCCSTATE KEY item of the mvcc key mk in the base of the AOF of node r.
    proc mme_aof_key_entry {r mk} {
        set fp [open [get_base_aof_path $r] r]
        fconfigure $fp -translation binary -blocking 1
        set entry {}
        while {[set argv [read_from_aof $fp]] ne {}} {
            if {[lindex $argv 0] ne "mvccstate"} continue
            for {set j 1} {$j + 4 < [llength $argv]} {incr j} {
                if {[lindex $argv $j] eq "KEY" && [lindex $argv [expr {$j + 1}]] eq $mk} {
                    set entry [lindex $argv [expr {$j + 4}]]
                }
            }
        }
        close $fp
        return $entry
    }

    # Return {ts tie-break-length tie-break} of the reset clock of an element entry (mvccEncodeKeyElems()).
    proc mme_entry_reset_clock {entry} {
        binary scan $entry Iu keylen
        set off [expr {4 + $keylen}]
        binary scan $entry "@${off}WuSu" ts tblen
        incr off [expr {10 + $tblen}]
        binary scan $entry "@${off}WuSu" ts tblen
        return [list $ts $tblen [string range $entry [expr {$off + 10}] [expr {$off + 9 + $tblen}]]]
    }

    test {MM expire: an element entry keeps the empty tie-break of an expire clock after a restart} {
        set k mme:etb
        set when [expr {[clock milliseconds] + 300}]
        set ts [clock microseconds]
        mme_frame_both $::mme_origin1 $ts HSET $k f0 a
        mme_frame_both $::mme_origin1 [expr {$ts + 1}] PEXPIREAT $k $when
        after [expr {$when - [clock milliseconds] + 50}]
        assert_equal 0 [$A exists $k]
        assert_equal 0 [$B exists $k]
        mme_frame_both $::mme_origin1 [expr {$when * 1000 + 999 + 100}] HSET $k f1 b
        foreach aof {0 1} {
            set B [mme_restart_b $aof]
            $B config set aof-use-rdb-preamble no
            $B config set appendonly yes
            waitForBgrewriteaof $B
            set entry [mme_aof_key_entry $B "[binary format W 9]$k"]
            $B config set appendonly no
            assert_equal [list [expr {$when * 1000 + 999}] 1 "\x00"] [mme_entry_reset_clock $entry]
            assert_equal [status $A mm_digest] [status $B mm_digest]
        }
    }

    test {MM expire: a TTL write that is newer than the expire of a key that is not there stays after a restart} {
        foreach aof {0 1} {
            set k mme:reg$aof
            set when [expr {[clock milliseconds] + 300}]
            set ts [clock microseconds]
            mme_frame_both $::mme_origin1 $ts HSET $k f0 a
            mme_frame_both $::mme_origin1 [expr {$ts + 1}] PEXPIREAT $k $when
            after [expr {$when - [clock milliseconds] + 50}]
            assert_equal 0 [$A exists $k]
            assert_equal 0 [$B exists $k]
            set reg [expr {$when * 1000 + 999 + 100}]
            mme_frame_both $::mme_origin1 $reg PEXPIREAT $k [expr {[clock milliseconds] + 1000000}]
            set B [mme_restart_b $aof]
            mme_frame_both $::mme_origin2 [expr {$reg + 100}] HSET $k f1 b
            assert_equal b [$A hget $k f1]
            assert_equal b [$B hget $k f1]
            assert_morethan [$A pttl $k] 0
            assert_morethan [$B pttl $k] 0
            assert_equal [status $A mm_digest] [status $B mm_digest]
        }
    }

    test {MM expire: a key that expired while the node was down is expired with the clock of the expire after the restart} {
        set when [expr {[clock milliseconds] + 1000}]
        mme_frame_both $::mme_origin1 [clock microseconds] SET mme:down v PXAT $when
        set b [srv 0 client]
        $b save
        $b config rewrite
        restart_server 0 true false false
        after [expr {$when - [clock milliseconds] + 50}]
        assert_equal 0 [$A exists mme:down]
        restart_server 0 true false
        set B [srv 0 client]
        $B debug set-active-expire 0
        $B select 9
        assert_equal 0 [$B exists mme:down]
        assert_equal [status $A mm_digest] [status $B mm_digest]
        assert_equal OK [$B debug mm-digest-check]
    }
}}

# A key with a key clock that is newer than the clock of its expire (MVCCSTATE in the AOF). The expire does not make the
# key clock older: a write of a peer between the two clocks stays a stale write.
set server_path [tmpdir server.mme.fresh.aof]
set aof_dirpath "$server_path/appendonlydir"
set aof_file "$aof_dirpath/appendonly.aof.1$::incr_aof_suffix$::aof_format_suffix"
set aof_manifest_file "$aof_dirpath/appendonly.aof$::manifest_suffix"
set ::mme_fresh_when [expr {[clock milliseconds] + 3000}]
set ::mme_fresh_ts [expr {[clock microseconds] + 1000000000}]
create_aof $aof_dirpath $aof_file {
    fconfigure $fp -translation binary
    append_to_aof [formatCommand select 9]
    append_to_aof [formatCommand set mme:fresh v pxat $::mme_fresh_when]
    append_to_aof [formatCommand mvccstate KEY "[binary format W 9]mme:fresh" $::mme_fresh_ts 7777777777777777777777777777777777777777:1 {}]
}
create_aof_manifest $aof_dirpath $aof_manifest_file {
    append_to_manifest "file appendonly.aof.1.incr.aof seq 1 type i\n"
}

start_server [list tags {"repl external:skip"} overrides [list appendonly yes appenddirname appendonlydir appendfilename appendonly.aof auto-aof-rewrite-percentage 0 active-replica yes multi-master yes replica-read-only no dir $server_path] keep_persistence true] {
    test {MM expire: the expire of a key does not make a newer key clock older} {
        r debug set-active-expire 0
        r select 9
        assert_equal v [r get mme:fresh]
        set d [expr {$::mme_fresh_when - [clock milliseconds] + 50}]
        if {$d > 0} {after $d}
        assert_equal 0 [r exists mme:fresh]
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        mm_peer_rreplay $peer 5555555555555555555555555555555555555555 9 1 [expr {$::mme_fresh_when * 1000 + 999 + 1000}] SET mme:fresh w
        $peer close
        assert_equal 0 [r exists mme:fresh]
        assert_equal OK [r debug mm-digest-check]
    }
}

# A plain replica applies the MMEXPIRED of its primary with the rules of its primary: its expire gives the key the clock
# of the expire, as on the primary. A later frame of a write that is older than the expire is then stale on the primary,
# on its replica and on the replica of the replica.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0}} {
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
    foreach n [list $N $R $R2] {$n select 9}
    set ::mmer_rid 0

    proc mmer_frame {ts args} {
        set p [valkey_client -2]
        $p select 9
        assert_equal OK [$p replconf capa rreplay-peer]
        mm_peer_rreplay $p 4444444444444444444444444444444444444444 9 [incr ::mmer_rid] $ts {*}$args
        $p close
    }

    proc mmer_sync {N R R2} {
        $N incr mmer:sentinel
        wait_for_condition 100 50 {
            [$R2 get mmer:sentinel] eq [$N get mmer:sentinel]
        } else {
            fail "the frames did not reach the replicas"
        }
    }

    test {MM expire: a plain replica applies the expire of its primary with the clock of the expire} {
        foreach {k write late newer} {
            mmer:s {SET mmer:s v PXAT WHEN} {SET mmer:s late} {SET mmer:s new}
            mmer:h {HSET mmer:h f v} {HSET mmer:h g late} {HSET mmer:h n new}
        } {
            set when [expr {[clock milliseconds] + 300}]
            set ts [clock microseconds]
            mmer_frame $ts {*}[string map [list WHEN $when] $write]
            if {$k eq {mmer:h}} {mmer_frame [expr {$ts + 1}] PEXPIREAT $k $when}
            mmer_sync $N $R $R2
            wait_for_condition 100 20 {
                [$N exists $k] == 0 && [$R exists $k] == 0 && [$R2 exists $k] == 0
            } else {
                fail "the key $k did not expire"
            }
            assert_morethan [status $N mm_expire_sent] 0
            mmer_frame [expr {$ts + 10}] {*}$late
            mmer_sync $N $R $R2
            assert_equal {0 0 0} [list [$N exists $k] [$R exists $k] [$R2 exists $k]]
            mmer_frame [expr {$when * 1000 + 5000}] {*}$newer
            mmer_sync $N $R $R2
            set want [list [$N type $k] [$N debug digest-value $k] [$N pexpiretime $k]]
            assert_equal 1 [$N exists $k]
            assert_equal $want [list [$R type $k] [$R debug digest-value $k] [$R pexpiretime $k]]
            assert_equal $want [list [$R2 type $k] [$R2 debug digest-value $k] [$R2 pexpiretime $k]]
        }
    }

    proc mmer_state {n k} {
        list [$n type $k] [$n debug digest-value $k] [$n pexpiretime $k]
    }

    # A frame that finds a key expired at the time of its write: the primary expires the key before the write, and its
    # replicas get the delete (and the MMEXPIRED) before the frame. Before, the delete came after the frame and removed
    # the new key on the replicas. The same for a key that expires between two commands of a batch frame. A later frame
    # of a write that is older than the expire is stale on all nodes.
    test {MM expire: the replicas get the delete of a key that a frame finds expired before the frame} {
        set when [expr {[clock milliseconds] + 500}]
        set ts [clock microseconds]
        mmer_frame $ts HSET mmer:e f a
        mmer_frame [expr {$ts + 1}] PEXPIREAT mmer:e $when
        mmer_frame [expr {$ts + 2}] SET mmer:es v PXAT $when
        mmer_frame [expr {$ts + 1000000}] HSET mmer:e g b
        mmer_frame [expr {$ts + 1000000}] SET mmer:es new
        mmer_frame [expr {$ts + 3}] MULTI 3 9 [expr {$ts + 3}] 4 HSET mmer:b f a 9 [expr {$ts + 4}] 3 PEXPIREAT mmer:b $when 9 [expr {$ts + 1000000}] 4 HSET mmer:b g b
        mmer_sync $N $R $R2
        assert_equal {{g b} -1 new -1 {g b} -1} [list [$N hgetall mmer:e] [$N pexpiretime mmer:e] [$N get mmer:es] [$N pexpiretime mmer:es] [$N hgetall mmer:b] [$N pexpiretime mmer:b]]
        foreach k {mmer:e mmer:es mmer:b} {
            assert_equal [mmer_state $N $k] [mmer_state $R $k]
            assert_equal [mmer_state $N $k] [mmer_state $R2 $k]
        }
        mmer_frame [expr {$ts + 10}] HSET mmer:b late x
        mmer_sync $N $R $R2
        assert_equal {g g g} [list [$N hkeys mmer:b] [$R hkeys mmer:b] [$R2 hkeys mmer:b]]
    }

    test {MM expire: an active replica without multi-master applies the expire of a multi-master primary as before} {
        $R2 config set active-replica yes
        assert_equal {1 0} [list [status $R mm_rules] [status $R2 mm_rules]]
        set when [expr {[clock milliseconds] + 300}]
        set ts [clock microseconds]
        mmer_frame $ts SET mmer:a v PXAT $when
        mmer_sync $N $R $R2
        wait_for_condition 100 20 {
            [$N exists mmer:a] == 0 && [$R exists mmer:a] == 0 && [$R2 exists mmer:a] == 0
        } else {
            fail "the key mmer:a did not expire"
        }
        mmer_frame [expr {$ts + 10}] SET mmer:a late
        mmer_sync $N $R $R2
        assert_equal {0 0 late} [list [$N exists mmer:a] [$R exists mmer:a] [$R2 get mmer:a]]
        $R2 config set active-replica no
    }
}
}
}

# A closed mesh of two nodes: the GC removes tombstones by the progress of the origins.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
    $A replicaof add [srv 0 host] [srv 0 port]
    $B replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $A mm_mesh_closed] == 1 && [status $B mm_mesh_closed] == 1 && [status $A mm_synced] == 1 && [status $B mm_synced] == 1
    } else {
        fail "the 2-node mesh did not close"
    }

    # Wait until the GC of node r passed the clock ts (us) and did two full scans of the key clocks after that.
    proc mme_gc_passed {r ts} {
        wait_for_condition 100 100 {
            [status $r mvcc_gc_progress_clock] > $ts
        } else {
            fail "the GC cutoff did not pass $ts"
        }
        set scans [status $r mvcc_gc_key_clock_scans]
        wait_for_condition 100 50 {
            [status $r mvcc_gc_key_clock_scans] >= $scans + 2
        } else {
            fail "no full scan of the key clocks"
        }
    }

    foreach {type push pop} {list {rpush %K% %V%} {lpop %K%} set {sadd %K% %V%} {srem %K% %V%} hash {hset %K% %V% 1} {hdel %K% %V%}} {
        test "MM expire: a key that a write makes again after an element delete emptied it gets the same TTL on each node, also after the GC ($type)" {
            set k "mme:gcttl:$type"
            $A {*}[string map [list %K% $k %V% a] $push]
            $A {*}[string map [list %K% $k %V% b] $push]
            $A pexpire $k 100000
            wait_for_condition 100 20 {
                [$B pexpiretime $k] == [$A pexpiretime $k]
            } else {
                fail "the TTL did not reach B"
            }
            $A debug mm-gc-pause 1
            $B {*}[string map [list %K% $k %V% a] $pop]
            wait_for_condition 100 20 {
                [$A exists $k] == 1 && [$A [expr {$type eq {list} ? {llen} : $type eq {set} ? {scard} : {hlen}}] $k] == 1
            } else {
                fail "the delete did not reach A"
            }
            set ts [clock microseconds]
            $A {*}[string map [list %K% $k %V% b] $pop]
            wait_for_condition 100 20 {
                [$B exists $k] == 0
            } else {
                fail "the delete did not reach B"
            }
            mme_gc_passed $B $ts
            $A {*}[string map [list %K% $k %V% c] $push]
            wait_for_condition 100 20 {
                [$B exists $k] == 1
            } else {
                fail "the write did not reach B"
            }
            $A debug mm-gc-pause 0
            assert_morethan [$A pexpiretime $k] 0
            assert_equal [$A pexpiretime $k] [$B pexpiretime $k]
        }
    }

    foreach {type push pop} {list {rpush %K% %V%} {lpop %K%} set {sadd %K% %V%} {srem %K% %V%} zset {zadd %K% 1 %V%} {zrem %K% %V%}} {
        test "MM expire: a key that the GC passed while it existed keeps its TTL register when an element delete empties it ($type)" {
            set k "mme:gcttl2:$type"
            $A {*}[string map [list %K% $k %V% a] $push]
            $A pexpire $k 100000
            wait_for_condition 100 20 {
                [$B pexpiretime $k] == [$A pexpiretime $k]
            } else {
                fail "the TTL did not reach B"
            }
            $A debug mm-gc-pause 1
            mme_gc_passed $B [clock microseconds]
            $A {*}[string map [list %K% $k %V% a] $pop]
            wait_for_condition 100 20 {
                [$B exists $k] == 0
            } else {
                fail "the delete did not reach B"
            }
            $A {*}[string map [list %K% $k %V% c] $push]
            wait_for_condition 100 20 {
                [$B exists $k] == 1
            } else {
                fail "the write did not reach B"
            }
            $A debug mm-gc-pause 0
            assert_morethan [$A pexpiretime $k] 0
            assert_equal [$A pexpiretime $k] [$B pexpiretime $k]
        }
    }

    foreach {cmd mk rm again} {
        ZINCRBY {zadd %K% 1 a} {zrem %K% a} {zincrby %K% 8 b}
        HINCRBY {hset %K% a 1} {hdel %K% a} {hincrby %K% b 8}
        HINCRBYFLOAT {hset %K% a 1} {hdel %K% a} {hincrbyfloat %K% b 1.5}
    } {
        test "MM expire: a replayed $cmd that makes a key again after an element delete emptied it gets the TTL register" {
            set k "mme:opttl:$cmd"
            $A {*}[string map [list %K% $k] $mk]
            $A pexpire $k 100000
            wait_for_condition 100 20 {
                [$B pexpiretime $k] == [$A pexpiretime $k]
            } else {
                fail "the TTL did not reach B"
            }
            $A {*}[string map [list %K% $k] $rm]
            wait_for_condition 100 20 {
                [$B exists $k] == 0
            } else {
                fail "the delete did not reach B"
            }
            $B {*}[string map [list %K% $k] $again]
            wait_for_condition 100 20 {
                [$A exists $k] == 1
            } else {
                fail "the write did not reach A"
            }
            assert_morethan [$B pexpiretime $k] 0
            assert_equal [$B pexpiretime $k] [$A pexpiretime $k]
        }
    }

    test {MM expire: the GC removes the tombstone of an emptied key when its cutoff passed the TTL} {
        $A flushall
        wait_for_condition 100 20 {
            [$B dbsize] == 0
        } else {
            fail "the flush did not reach B"
        }
        $A rpush mme:gcttl:short a
        $A pexpire mme:gcttl:short 1500
        set end [expr {[$A pexpiretime mme:gcttl:short] * 1000 + 999}]
        wait_for_condition 100 20 {
            [$B pexpiretime mme:gcttl:short] > 0
        } else {
            fail "the TTL did not reach B"
        }
        $B lpop mme:gcttl:short
        mme_gc_passed $B [clock microseconds]
        assert_morethan [status $B mvcc_key_clock_entries] 0
        mme_gc_passed $B $end
        wait_for_condition 100 50 {
            [status $A mvcc_key_clock_entries] == 0 && [status $B mvcc_key_clock_entries] == 0
        } else {
            fail "the tombstone of the emptied key stays: [status $A mvcc_key_clock_entries] [status $B mvcc_key_clock_entries]"
        }
    }
}
}
