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
        $peer rreplay $origin $db $::mme_rid $ts {*}[lrange $f 5 end]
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
