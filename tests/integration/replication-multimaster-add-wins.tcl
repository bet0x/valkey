# Multi-master sets with mm-set-conflict add-wins: an add of a set member that is newer than the newest add that a
# remove saw wins against the remove, also if the clock of the remove is higher. The default (lww): the newer clock wins.

set ::mm_aw_base 100000

proc mm_aw_perms {l} {
    if {[llength $l] <= 1} {return [list $l]}
    set out {}
    for {set i 0} {$i < [llength $l]} {incr i} {
        foreach p [mm_aw_perms [lreplace $l $i $i]] { lappend out [linsert $p 0 [lindex $l $i]] }
    }
    return $out
}

# A test peer link to the node of this level, in database 9.
proc mm_aw_peer {level} {
    set p [valkey [srv $level host] [srv $level port] 0 $::tls]
    $p select 9
    assert_equal OK [$p replconf capa rreplay-peer]
    return $p
}

# Send frames to a key. A frame is {origin n clock command arg ...}: origin is one character, KEY is the key, and n is the
# number of the frame of the origin in this call. A node drops a replay ID that it had before, so each call has its own
# range of replay IDs. In a MVCCSREM, <clock>:@<origin><n> is the observed clock of a frame of the same call, and
# <clock>:z is newer than each add with that clock.
proc mm_aw_apply {p key frames} {
    incr ::mm_aw_base 100
    foreach f $frames {
        set cmd [string map [list KEY $key] [lrange $f 3 end]]
        while {[regexp {@(.)(\d+)} $cmd ref o n]} {
            set cmd [string map [list $ref "[string repeat $o 40]:[expr {$::mm_aw_base + $n}]"] $cmd]
        }
        mm_peer_rreplay $p [string repeat [lindex $f 0] 40] 9 [expr {$::mm_aw_base + [lindex $f 1]}] [lindex $f 2] {*}$cmd
    }
}

# Apply the frames in each order that keeps the order of the frames of one origin, each order to its own key. All keys
# must have the same members and the same key clock. Return the members.
proc mm_aw_all_orders {p name frames} {
    set n 0
    foreach order [mm_aw_perms $frames] {
        array unset last
        set ok 1
        foreach f $order {
            set o [lindex $f 0]
            if {[info exists last($o)] && $last($o) > [lindex $f 1]} { set ok 0 }
            set last($o) [lindex $f 1]
        }
        if {!$ok} continue
        set key "$name:$n"
        mm_aw_apply $p $key $order
        set got [list [lsort [r smembers $key]] [dict get [r multimaster keyinfo $key] clock]]
        if {$n == 0} {
            set want $got
        } elseif {$got ne $want} {
            fail "$name: the order {$order} gives {$got}, the first order gives {$want}"
        }
        incr n
    }
    assert_morethan $n 1
    return [lindex $want 0]
}

proc mm_aw_wait_equal {a b} {
    wait_for_condition 200 50 {
        [status $a mm_digest] eq [status $b mm_digest] && [$a debug digest] eq [$b debug digest]
    } else {
        fail "the nodes are different"
    }
}

proc mm_aw_wait_link {n} {
    wait_for_condition 200 50 {
        [status $n master_link_status] eq {up}
    } else {
        fail "the link did not connect"
    }
}

proc mm_aw_options {args} {
    return [list tags {"repl external:skip"} overrides \
        [concat {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0} $args]]
}

start_server [mm_aw_options mm-set-conflict add-wins] {
    r select 9
    set p [mm_aw_peer 0]

    test {MM add-wins: an add that the remove did not see wins in all orders of the frames of 3 origins} {
        assert_equal {x} [mm_aw_all_orders $p o1 [list {a 1 100 SADD KEY x} {b 1 200 SADD KEY x} [list c 1 300 MVCCSREM KEY x 100:@a1]]]
        assert_equal {} [mm_aw_all_orders $p o2 [list {a 1 100 SADD KEY x} {b 1 200 SADD KEY x} [list c 1 300 MVCCSREM KEY x 200:@b1]]]
        assert_equal {x y} [mm_aw_all_orders $p o3 [list {a 1 100 SADD KEY x y} {b 1 200 SADD KEY x} \
            [list c 1 300 MVCCSREM KEY x 100:@a1] [list b 2 400 MVCCSREM KEY x 200:@b1] {a 2 350 SADD KEY x}]]
        assert_equal {y} [mm_aw_all_orders $p o4 [list {a 1 100 SADD KEY x} {b 1 200 SADD KEY y} \
            [list b 2 250 MVCCSREM KEY x 100:@a1] [list c 1 300 MVCCSREM KEY x 100:@a1] [list c 2 310 MVCCSREM KEY y 100:@a1]]]
    }

    test {MM add-wins: with equal clocks the tie-break gives the winner, and a remove wins only against the add that it saw} {
        assert_equal {x} [mm_aw_all_orders $p t1 [list {a 1 100 SADD KEY x} {b 1 100 SADD KEY x} [list c 1 300 MVCCSREM KEY x 100:@a1]]]
        assert_equal {} [mm_aw_all_orders $p t2 [list {a 1 100 SADD KEY x} {b 1 100 SADD KEY x} [list c 1 300 MVCCSREM KEY x 100:@b1]]]
    }

    test {MM add-wins: a replay ID that starts with the replay ID of the add that the remove saw is another add} {
        set frames {{100 5 SADD KEY x} {100 51 SADD KEY x} {300 900 MVCCSREM KEY x 100:ID:5}}
        foreach order {{0 1 2} {0 2 1} {2 0 1}} o {4 5 6} {
            set o [string repeat $o 40]
            foreach i $order {
                lassign [lindex $frames $i] ts id
                set from $o
                if {$i == 2} { set from "[string range $o 1 end]e" }
                mm_peer_rreplay $p $from 9 $id $ts {*}[string map [list KEY t3:$o ID $o] [lrange [lindex $frames $i] 2 end]]
            }
            assert_equal {x} [r smembers t3:$o]
        }
    }

    test {MM add-wins: DEL stays LWW for the full set, in all orders} {
        assert_equal {} [mm_aw_all_orders $p d1 [list {a 1 100 SADD KEY x} {b 1 200 SADD KEY x} {c 1 300 DEL KEY}]]
        assert_equal {z} [mm_aw_all_orders $p d2 [list {a 1 100 SADD KEY x} {b 1 200 DEL KEY} {b 2 400 SADD KEY z} [list c 1 300 MVCCSREM KEY x 100:@a1]]]
    }

    test {MM add-wins: a member without a known clock and a frame of a SREM are LWW} {
        assert_equal {} [mm_aw_all_orders $p w1 [list {a 1 100 SADD KEY x} {b 1 200 SADD KEY x} {c 1 300 MVCCSREM KEY x *}]]
        assert_equal {} [mm_aw_all_orders $p w2 [list {a 1 100 SADD KEY x} {b 1 200 SADD KEY x} {c 1 300 SREM KEY x}]]
        assert_equal {x} [mm_aw_all_orders $p w3 [list {a 1 100 SADD KEY x} {b 1 400 SADD KEY x} {c 1 300 MVCCSREM KEY x *}]]
    }

    # The clock of the concurrent add is between the add and the remove of this node: a remove with LWW wins.
    foreach {name remove left} {
        srem {r srem @K x} {x y}
        srem-more {r srem @K x none y} {x}
        spop-count {r spop @K 2} {x}
        spop-all {r spop @K 10} {x}
        smove {r smove @K {aw{k}:dst} x} {x y}
        script {r eval {redis.call('sadd', KEYS[1], 'n') return redis.call('srem', KEYS[1], 'x', 'n')} 1 @K} {x y}
        multi {r multi; r srem @K x; r exec} {x y}
    } {
        test "MM add-wins: a concurrent add wins against a local remove ($name)" {
            set key "aw{k}:$name"
            r sadd $key x y
            set added [dict get [r multimaster keyinfo $key x] element_clock]
            after 5
            eval [string map [list @K $key] $remove]
            assert_equal 0 [r sismember $key x]
            mm_aw_apply $p $key [list [list b 1 [expr {$added + 1}] SADD KEY x]]
            assert_equal $left [lsort [r smembers $key]]
            r del $key
            mm_aw_apply $p $key [list [list b 1 [expr {$added + 2}] SADD KEY x]]
            assert_equal 0 [r exists $key]
        }
    }

    test {MM add-wins: a node rejects a frame with a bad MVCCSREM and keeps the set, and clients cannot use the command} {
        r sadd bad x
        set lines [count_log_lines 0]
        foreach payload {{MVCCSREM bad x 5} {MVCCSREM bad x 5:a!b} {MVCCSREM bad x 99999999999999999:a} {MVCCSREM bad x -1:a}} {
            set q [mm_aw_peer 0]
            assert_equal 1 [catch {mm_peer_rreplay $q [string repeat d 40] 9 [incr ::mm_aw_base] 1000 {*}$payload}]
            verify_log_message 0 "*MVCCSREM is not valid*" $lines
            set lines [count_log_lines 0]
            catch {$q close}
        }
        assert_equal {x} [r smembers bad]
        assert_error {*} {r mvccsrem bad x *}
        assert_equal {x} [r smembers bad]
        r del bad
    }

    test {MM add-wins: mm-set-conflict cannot change on a running node} {
        assert_equal {mm-set-conflict add-wins} [r config get mm-set-conflict]
        assert_error {*immutable*} {r config set mm-set-conflict lww}
    }
    $p close
}

start_server [mm_aw_options] {
    r select 9
    set p [mm_aw_peer 0]
    test {MM add-wins: without the option the newer clock wins} {
        assert_equal {mm-set-conflict lww} [r config get mm-set-conflict]
        r sadd k x
        set added [dict get [r multimaster keyinfo k x] element_clock]
        after 5
        r srem k x
        mm_aw_apply $p k [list [list b 1 [expr {$added + 1}] SADD KEY x]]
        assert_equal 0 [r exists k]
        assert_equal 1 [r sadd k y]
        set clock [dict get [r multimaster keyinfo k] clock]
        assert_equal 0 [r sadd k y]
        assert_equal $clock [dict get [r multimaster keyinfo k] clock]
    }
    $p close
}

foreach persist {rdb aof aof-rewrite} {
    set opts {mm-set-conflict add-wins}
    if {$persist ne "rdb"} { lappend opts appendonly yes appendfsync always }
    if {$persist eq "aof"} { lappend opts aof-use-rdb-preamble no }
    start_server [mm_aw_options {*}$opts] {
        test "MM add-wins: the removed members stay after a restart ($persist)" {
            r select 9
            set p [mm_aw_peer 0]
            mm_aw_apply $p f [list {a 1 100 SADD KEY x y} [list c 1 300 MVCCSREM KEY x 100:z]]
            mm_aw_apply $p e [list {a 2 100 SADD KEY x} [list c 2 300 MVCCSREM KEY x 100:z]]
            r sadd l x y
            set added [dict get [r multimaster keyinfo l x] element_clock]
            after 5
            r srem l x
            $p close
            if {$persist eq "rdb"} {
                r save
            } elseif {$persist eq "aof-rewrite"} {
                r bgrewriteaof
                waitForBgrewriteaof r
            }
            set digest [status r mm_digest]
            restart_server 0 true false
            r select 9
            assert_equal $digest [status r mm_digest]
            set p [mm_aw_peer 0]
            mm_aw_apply $p f {{a 1 99 SADD KEY x}}
            mm_aw_apply $p e {{a 2 99 SADD KEY x}}
            assert_equal {y 0 y} [list [r smembers f] [r exists e] [r smembers l]]
            mm_aw_apply $p f {{b 1 200 SADD KEY x}}
            mm_aw_apply $p e {{b 2 200 SADD KEY x}}
            mm_aw_apply $p l [list [list b 3 [expr {$added + 1}] SADD KEY x]]
            assert_equal {{x y} x {x y}} [list [lsort [r smembers f]] [r smembers e] [lsort [r smembers l]]]
            assert_equal OK [r debug mm-digest-check]
            $p close
        }
    }
}

# The GC cutoff of the test is between the observed clocks and the clocks of the removes.
start_server [mm_aw_options mm-set-conflict add-wins hz 100] {
    test {MM add-wins: the GC keeps a removed member until its remove is old, and then a remove still finds the older members} {
        r select 9
        set p [mm_aw_peer 0]
        set now [clock microseconds]
        set old [expr {$now - 60000000}]
        mm_aw_apply $p g [list [list a 1 $old SADD KEY x y z] [list a 2 [expr {$now + 1000000}] SADD KEY w] \
            [list c 1 $now MVCCSREM KEY x $old:z]]
        r config set mvcc-tombstone-max-age 20
        wait_for_condition 100 50 {[s mvcc_gc_elems_removed] >= 2} else {fail "the GC did not remove the clocks of y and z"}
        after 300
        mm_aw_apply $p g [list [list b 1 [expr {$old - 1}] SADD KEY x] [list a 1 [expr {$old - 2}] SADD KEY x]]
        assert_equal {w y z} [lsort [r smembers g]]

        # The GC removed the clock of y. The origin of this remove saw only an older clock: the GC of this node raised the limit.
        mm_aw_apply $p g [list [list c 2 [expr {$now + 10}] MVCCSREM KEY y [expr {$old - 5}]:z]]
        assert_equal {w z} [lsort [r smembers g]]
        r srem g z
        assert_equal {w} [r smembers g]
        mm_aw_apply $p g [list [list b 2 [expr {$now + 20}] SADD KEY z]]
        assert_equal {w z} [lsort [r smembers g]]

        r config set mvcc-tombstone-max-age 1
        wait_for_condition 100 50 {[s mvcc_key_elems_entries] == 0} else {fail "the GC did not remove the element entry"}
        r config set mvcc-tombstone-max-age 0
        assert_equal {w z} [lsort [r smembers g]]
        $p close
    }
}

start_server [mm_aw_options mm-set-conflict add-wins] {
start_server [mm_aw_options mm-set-conflict add-wins] {
start_server [mm_aw_options] {
    set A [srv -2 client]
    set B [srv -1 client]
    set R [srv 0 client]
    foreach n [list $A $B $R] { $n select 9 }

    test {MM add-wins: a merge keeps an add that the remove of the other node did not see, and removes the members that it saw} {
        set pa [mm_aw_peer -2]
        set pb [mm_aw_peer -1]
        set base {{a 1 100 SADD KEY seen unseen keep}}
        foreach p [list $pa $pb] {
            foreach key {m1 m2 m3} { mm_aw_apply $p $key $base }
            mm_aw_apply $p gone {{a 1 100 SADD KEY g1 g2}}
        }
        set s 100:z
        mm_aw_apply $pa m1 [list [list c 1 300 MVCCSREM KEY seen $s unseen $s]]
        mm_aw_apply $pb m1 {{b 1 200 SADD KEY unseen}}
        mm_aw_apply $pb m2 [list [list c 2 300 MVCCSREM KEY seen $s unseen $s]]
        mm_aw_apply $pa m2 {{b 2 200 SADD KEY unseen}}
        mm_aw_apply $pa m3 [list [list c 3 300 MVCCSREM KEY seen $s unseen $s keep $s]]
        mm_aw_apply $pb m3 {{b 3 200 SADD KEY unseen}}
        mm_aw_apply $pa gone [list [list c 4 300 MVCCSREM KEY g1 $s] [list c 5 301 MVCCSREM KEY g2 $s]]
        mm_aw_apply $pb gone [list [list b 4 310 MVCCSREM KEY g1 $s g2 $s]]
        mm_aw_apply $pa both [list [list c 6 300 MVCCSREM KEY h1 $s]]
        mm_aw_apply $pb both [list [list b 5 310 MVCCSREM KEY h2 $s]]
        $A replicaof [srv -1 host] [srv -1 port]
        $B replicaof [srv -2 host] [srv -2 port]
        mm_aw_wait_link $A
        mm_aw_wait_link $B
        mm_aw_wait_equal $A $B
        foreach n [list $A $B] {
            assert_equal {keep unseen} [lsort [$n smembers m1]]
            assert_equal {keep unseen} [lsort [$n smembers m2]]
            assert_equal {unseen} [$n smembers m3]
            assert_equal 0 [$n exists gone both]
            assert_equal 100 [dict get [$n multimaster keyinfo both h1] element_clock]
            assert_equal 100 [dict get [$n multimaster keyinfo both h2] element_clock]
            assert_equal OK [$n debug mm-digest-check]
        }
        $pa close
        $pb close
    }

    test {MM add-wins: a plain replica gets the same members, and the adds and removes of two connected nodes converge} {
        $R config set multi-master no
        $R config set active-replica no
        $R replicaof [srv -2 host] [srv -2 port]
        mm_aw_wait_link $R
        for {set i 0} {$i < 200} {incr i} {
            foreach n [list $A $B] {
                set k "z[expr {int(rand() * 3)}]"
                set m "m[expr {int(rand() * 4)}]"
                switch [expr {int(rand() * 5)}] {
                    0 - 1 {$n sadd $k $m common}
                    2 {$n srem $k $m none}
                    3 {$n spop $k}
                    4 {$n spop $k 5}
                }
            }
        }
        $A sadd z0 last
        mm_aw_wait_equal $A $B
        wait_for_ofs_sync $A $R
        assert_equal [$A debug digest] [$R debug digest]
        assert_equal [dict get [$A multimaster keyinfo z0 common] element_clock] [dict get [$R multimaster keyinfo z0 common] element_clock]
    }
}
}
}

start_server [mm_aw_options mm-set-conflict add-wins] {
start_server [mm_aw_options] {
    set W [srv -1 client]
    set L [srv 0 client]
    test {MM add-wins: nodes with different values refuse the link in each direction, and no data goes} {
        $W set w 1
        $L set l 1
        $W replicaof [srv 0 host] [srv 0 port]
        $L replicaof [srv -1 host] [srv -1 port]
        wait_for_log_messages -1 {"*mm-set-conflict*"} 0 100 100
        wait_for_log_messages 0 {"*mm-set-conflict*"} 0 100 100
        $W set w 2
        $L set l 2
        after 3000
        assert_equal {down down} [list [status $W master_link_status] [status $L master_link_status]]
        assert_equal {{} {}} [list [$W get l] [$L get w]]
        assert_equal PONG [$W ping]
        assert_equal PONG [$L ping]
    }

    test {MM add-wins: the refused nodes connect and merge after a restart with the same value} {
        $W config rewrite
        $L config rewrite
        set f [open [srv 0 config_file] a]
        puts $f "mm-set-conflict add-wins"
        close $f
        restart_server 0 true false
        set L [srv 0 client]
        $L set l 3
        mm_aw_wait_link $L
        mm_aw_wait_link $W
        wait_for_condition 200 50 {[$W get l] eq {3} && [$L get w] eq {2}} else {fail "the nodes did not merge"}
    }

    test {MM add-wins: a peer that does not announce add-wins is refused before its origin ID and its merge session} {
        foreach cmd [list [list replconf uuid [string repeat e 40]] [list replconf mm-merge "[string repeat e 40]:tok"] {replconf mm-set-conflict lww}] {
            set q [valkey [srv 0 host] [srv 0 port] 0 $::tls]
            assert_error {*mm-set-conflict is add-wins on this node and lww on the peer*} {$q {*}$cmd}
            wait_for_condition 50 20 {[catch {$q ping}]} else {fail "the connection is open after: $cmd"}
            catch {$q close}
        }
        set q [valkey [srv 0 host] [srv 0 port] 0 $::tls]
        assert_equal OK [$q replconf mm-set-conflict add-wins uuid [string repeat e 40]]
        $q close
    }
}
}

set old_singledb $::singledb
set ::singledb 1
start_multiple_servers 2 {tags {"repl external:skip cluster"} overrides {cluster-enabled yes cluster-ping-interval 100
    cluster-node-timeout 3000 active-replica yes multi-master yes repl-diskless-sync-delay 0 mvcc-tombstone-max-age 0
    save {} mm-set-conflict add-wins}} {
    mm_cluster_setup_one 0 2 0
    set key "{[mm_key_in_slot aw: 100]}:s"

    test {MM add-wins: a slot migration moves the removed members} {
        R 0 sadd $key x y
        set added [dict get [R 0 multimaster keyinfo $key x] element_clock]
        after 5
        R 0 srem $key x
        R 0 cluster migrateslots slotsrange 100 100 node [R 1 cluster myid]
        wait_for_condition 200 50 {
            [R 1 cluster countkeysinslot 100] == 1 && [R 0 cluster countkeysinslot 100] == 0
        } else {
            fail "the slot did not move: [R 0 cluster getslotmigrations]"
        }
        wait_for_condition 100 50 {![catch {R 1 smembers $key}]} else {fail "no owner"}
        set p [valkey [srv -1 host] [srv -1 port] 0 $::tls]
        assert_equal OK [$p replconf capa rreplay-peer]
        mm_peer_rreplay $p [string repeat b 40] 0 1 [expr {$added - 1}] sadd $key x
        assert_equal {y} [R 1 smembers $key]
        mm_peer_rreplay $p [string repeat b 40] 0 2 [expr {$added + 1}] sadd $key x
        assert_equal {x y} [lsort [R 1 smembers $key]]
        $p close
    }

    test {MM add-wins: a slot migration to a node with another value fails, and the source keeps the slot} {
        R 0 config rewrite
        set f [open [srv 0 config_file] a]
        puts $f "mm-set-conflict lww"
        close $f
        restart_server 0 true false
        wait_for_condition 200 50 {[mm_cluster_consistent 0 2]} else {fail "the cluster is not ready"}
        R 1 cluster migrateslots slotsrange 100 100 node [R 0 cluster myid]
        wait_for_condition 200 50 {
            [string match "*state failed*mm-set-conflict*" [R 1 cluster getslotmigrations]]
        } else {
            fail "the migration did not fail: [R 1 cluster getslotmigrations]"
        }
        assert_equal {x y} [lsort [R 1 smembers $key]]
    }
}
set ::singledb $old_singledb

# Two nodes get a write for a key that they do not have, each a different one: {name write of c, write of b, later write}.
set ::mm_aw_missing {
    hash   {HDEL KEY f}   {HDEL KEY g}   {HSET KEY z 1}
    hexp   {HPEXPIREAT KEY 9999999999999 FIELDS 1 f} {HPEXPIREAT KEY 9999999999999 FIELDS 1 g} {HSET KEY z 1}
    set    {SREM KEY f}   {SREM KEY g}   {SADD KEY z}
    seen   {MVCCSREM KEY f 100:z} {MVCCSREM KEY g 100:z} {SADD KEY z}
    zset   {ZREM KEY f}   {ZREM KEY g}   {ZADD KEY 1 z}
    stream {XDEL KEY 1-1} {XDEL KEY 2-1} {XADD KEY 5-1 z 1}
    list   {LPOP KEY}     {RPOP KEY}     {RPUSH KEY z}
    ttl    {PEXPIREAT KEY 9999999999999} {PERSIST KEY} {SET KEY z}
    mixed  {HDEL KEY f}   {PEXPIREAT KEY 9999999999999} {HSET KEY z 1}
}

# After the merge both nodes have the same clocks and digests, there is no divergence, and a later write that is newer than
# both writes, or between them, gives the same data. evict 1: the nodes lost a key without a delete before. A missing key
# can then be a lost one, so its clock is no delete (tombstone 0) on both nodes.
foreach mode {lww add-wins} {
foreach evict {0 1} {
start_multiple_servers 2 [mm_aw_options mm-set-conflict $mode mm-divergence-repair no mm-divergence-confirm-time 2 repl-ping-replica-period 1] {
    test "MM $mode: a merge gives the same clocks to a key that is missing on both nodes and got different writes, earlier eviction $evict" {
        set A [srv -1 client]
        set B [srv 0 client]
        set pa [mm_aw_peer -1]
        set pb [mm_aw_peer 0]
        foreach n [list $A $B] {
            $n select 9
            $n debug mm-gc-pause 1
            if {$evict} {
                $n set lost 1
                $n eval {server.set_repl(server.REPL_NONE); server.call('del', 'lost')} 0
            }
        }
        foreach {name wc wb later} $::mm_aw_missing {
            foreach at {newer between} {
                mm_aw_apply $pa $name:$at [list [list c 1 300 {*}$wc]]
                mm_aw_apply $pb $name:$at [list [list b 1 310 {*}$wb]]
            }
        }
        $A replicaof [srv 0 host] [srv 0 port]
        $B replicaof [srv -1 host] [srv -1 port]
        mm_aw_wait_link $A
        mm_aw_wait_link $B
        mm_aw_wait_equal $A $B
        after 4000
        foreach n [list $A $B] {
            assert_equal 0 [status $n mm_divergence_detected]
            assert_equal OK [$n debug mm-digest-check]
        }
        foreach {name wc wb later} $::mm_aw_missing {
            set ia [$A multimaster keyinfo $name:newer]
            set ib [$B multimaster keyinfo $name:newer]
            foreach f {exists clock ttl_clock reset_clock partial_clock tombstone} {
                assert_equal "$name $f [dict get $ia $f]" "$name $f [dict get $ib $f]"
            }
            assert_equal "$name 310 [expr {!$evict}]" "$name [dict get $ia clock] [dict get $ia tombstone]"
        }
        foreach {name wc wb later} $::mm_aw_missing {
            foreach {at clock} {newer 400 between 305} {
                foreach p [list $pa $pb] {
                    incr ::mm_aw_base -100
                    mm_aw_apply $p $name:$at [list [list d 50 $clock {*}$later]]
                }
                incr ::mm_aw_base 100
                assert_equal "$name:$at [$A debug digest-value $name:$at] [$A pexpiretime $name:$at]" "$name:$at [$B debug digest-value $name:$at] [$B pexpiretime $name:$at]"
            }
        }
        $pa close
        $pb close
    }
}
}
}
