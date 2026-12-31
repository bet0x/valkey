# Streams in multi-master (T-118 phase 2): each entry is an element with a clock, an entry of another node goes into
# its place by ID, trims go out as XDEL, and consumer groups stay on each node.
# Frames of two nodes that did not see each other are applied in all orders on a third node. All orders must give the
# same stream, and the two nodes must have this stream after they get the frames of the other node.

proc mms_perms {l} {
    if {[llength $l] <= 1} {return [list $l]}
    set out {}
    for {set i 0} {$i < [llength $l]} {incr i} {
        foreach p [mms_perms [lreplace $l $i $i]] {
            lappend out [linsert $p 0 [lindex $l $i]]
        }
    }
    return $out
}

# Run script on node r (server level) and return the RREPLAY frames that r sends for it.
proc mms_frames {r level script} {
    set repl [attach_to_replication_stream_on_connection $level]
    uplevel 1 $script
    $r set mms:sentinel [incr ::mms_sentinel]
    set frames {}
    while 1 {
        set cmd [read_from_replication_stream $repl]
        if {$cmd eq {}} {fail "no sentinel in the replication stream"}
        if {[string tolower [lindex $cmd 0]] ne {rreplay}} continue
        if {[string tolower [lindex $cmd 5]] eq {set} && [lindex $cmd 6] eq {mms:sentinel}} break
        lappend frames $cmd
    }
    close_replication_stream $repl
    return $frames
}

# Apply RREPLAY frames on a fake peer link of node r, with the key names changed by keymap.
proc mms_feed {r frames keymap} {
    set peer [valkey_client_by_addr [lindex $r 0] [lindex $r 1]]
    $peer select 9
    assert_equal OK [$peer replconf capa rreplay-peer]
    foreach f $frames {
        incr ::mms_rid
        lassign $f - origin db - ts
        mm_peer_rreplay $peer $origin $db $::mms_rid $ts {*}[string map $keymap [lrange $f 5 end]]
    }
    $peer close
}

# The type, the entries and the last ID of a stream key.
proc mms_state {r key} {
    set last [expr {[$r type $key] eq {stream} ? [dict get [$r xinfo stream $key] last-generated-id] : {}}]
    return [list [$r type $key] [$r xrange $key - +] $last]
}

proc mms_ids {entries} {
    set ids {}
    foreach e $entries {lappend ids [lindex $e 0]}
    return $ids
}

proc mms_values {entries} {
    set vals {}
    foreach e $entries {lappend vals [lindex $e 1 1]}
    return $vals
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
    set ::mms_rid 0
    set ::mms_sentinel 0
    foreach n [list $A $B $C] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set mvcc-tombstone-max-age 0
        $n select 9
    }

    # Base on A (frames also to B), then scriptA on A and scriptB on B. Return the final entries after all orders.
    proc mms_converge {name base scriptA scriptB} {
        upvar 1 A A B B C C addrA addrA addrB addrB addrC addrC
        set key "mms:$name"
        set repairs [list [status $A mvcc_sequence_repairs] [status $B mvcc_sequence_repairs] [status $C mvcc_sequence_repairs]]
        set frames0 [uplevel 1 [list mms_frames $A -2 [string map [list %K% $key] $base]]]
        mms_feed $addrB $frames0 {}
        set fa [uplevel 1 [list mms_frames $A -2 [string map [list %K% $key] $scriptA]]]
        set fb [uplevel 1 [list mms_frames $B -1 [string map [list %K% $key] $scriptB]]]
        set i 0
        set want {}
        foreach order [mms_perms [concat $fa $fb]] {
            set k "$key:o$i"
            mms_feed $addrC $frames0 [list $key $k]
            mms_feed $addrC $order [list $key $k]
            set got [mms_state $C $k]
            if {$i == 0} {
                set want $got
            } elseif {$got ne $want} {
                fail "$name: order $i gives $got, order 0 gives $want"
            }
            incr i
        }
        mms_feed $addrB $fa {}
        mms_feed $addrA $fb {}
        assert_equal $want [mms_state $A $key]
        assert_equal $want [mms_state $B $key]
        assert_equal $repairs [list [status $A mvcc_sequence_repairs] [status $B mvcc_sequence_repairs] [status $C mvcc_sequence_repairs]]
        return [lindex $want 1]
    }

    test {MM streams: an automatic ID has the stream tag of the node, IDs as upstream with multi-master no} {
        set tag [status $A mm_stream_tag]
        assert_morethan $tag 0
        assert_not_equal $tag [status $B mm_stream_tag]
        set id [$A xadd mms:tag * f v]
        assert_equal $tag [expr {[lindex [split $id -] 1] & 0xffffffff}]
        set id2 [$A xadd mms:tag [lindex [split $id -] 0]-* f v]
        assert_equal [lindex [split $id -] 0] [lindex [split $id2 -] 0]
        assert_equal [expr {(1 << 32) | $tag}] [lindex [split $id2 -] 1]
        $A config set multi-master no
        assert_equal 9999999999999-0 [$A xadd mms:tag2 9999999999999-* f v]
        assert_equal 9999999999999-1 [$A xadd mms:tag2 9999999999999-* f v]
        $A config set multi-master yes
        $A del mms:tag mms:tag2
    }

    test {MM streams: concurrent automatic IDs keep all entries in all orders} {
        set e [mms_converge auto {$A xadd %K% 1-1 f base} {$A xadd %K% * f a1; $A xadd %K% * f a2} {$B xadd %K% * f b1; $B xadd %K% * f b2}]
        assert_equal {a1 a2 b1 b2 base} [lsort [mms_values $e]]
        assert_equal [lsort -unique [mms_ids $e]] [lsort [mms_ids $e]]
    }

    test {MM streams: an entry of another node with a lower ID goes into its place} {
        set e [mms_converge below {$A xadd %K% 5-1 f a; $A xadd %K% 8-1 f b} {$A xadd %K% 9-1 f c} {$B xadd %K% 10-1 f d; $B xdel %K% 8-1}]
        assert_equal {5-1 9-1 10-1} [mms_ids $e]
        set e [mms_converge below2 {$A xadd %K% 5-1 f a} {$A xadd %K% 7-1 f c} {$B xadd %K% 6-1 f d}]
        assert_equal {5-1 6-1 7-1} [mms_ids $e]
    }

    test {MM streams: XDEL and a concurrent XADD converge} {
        set e [mms_converge xdel {$A xadd %K% 1-1 f a; $A xadd %K% 2-1 f b} {$A xdel %K% 1-1} {$B xadd %K% 3-1 f c; $B xdel %K% 2-1}]
        assert_equal {3-1} [mms_ids $e]
    }

    test {MM streams: XDEL removes only the entries that it removed on its node} {
        set e [mms_converge observed {$A xadd %K% 1-1 f a} {$A xadd %K% 5-1 f m} {$B xdel %K% 1-1 5-1}]
        assert_equal {5-1} [mms_ids $e]
    }

    test {MM streams: a trim removes only the entries that it saw} {
        set e [mms_converge trim {$A xadd %K% 1-1 f a; $A xadd %K% 2-1 f b; $A xadd %K% 3-1 f c} {$A xtrim %K% maxlen 1} {$B xadd %K% 4-1 f d; $B xadd %K% 5-1 f e}]
        assert_equal {3-1 4-1 5-1} [mms_ids $e]
        set e [mms_converge trimadd {$A xadd %K% 1-1 f a; $A xadd %K% 2-1 f b} {$A xadd %K% maxlen 1 3-1 f c} {$B xadd %K% 4-1 f d}]
        assert_equal {3-1 4-1} [mms_ids $e]
        set e [mms_converge trimid {$A xadd %K% 1-1 f a; $A xadd %K% 2-1 f b} {$A xtrim %K% minid 2-0} {$B xadd %K% 3-1 f d}]
        assert_equal {2-1 3-1} [mms_ids $e]
    }

    test {MM streams: XADD and XTRIM go out as XADD without options and XDEL of the removed IDs, an XDEL that removes nothing does not go out} {
        $A del mms:out
        $A xadd mms:out 1-1 f a
        $A xadd mms:out 2-1 f b
        set frames [mms_frames $A -2 {
            $A xadd mms:out maxlen 1 3-1 f c
            $A xtrim mms:out maxlen 0
            $A xdel mms:out 9-9
        }]
        assert_equal 2 [llength $frames]
        assert_match {multi 2 9 * 5 xadd mms:out 3-1 f c 9 * 4 xdel mms:out 1-1 2-1} [string tolower [lrange [lindex $frames 0] 5 end]]
        assert_equal {xdel mms:out 3-1} [string tolower [lrange [lindex $frames 1] 5 end]]
    }

    test {MM streams: an old DEL removes only the older entries} {
        set e [mms_converge olddel {$A xadd %K% 1-1 f a; $A xadd %K% 2-1 f b} {$A del %K%; $A xadd %K% 1-5 f n} {$B xadd %K% 3-1 f m}]
        assert_equal {1-5 3-1} [mms_ids $e]
    }

    test {MM streams: the stream key of XGROUP CREATE MKSTREAM goes to the peers without the group, an older DEL keeps it} {
        set e [mms_converge mkstream {} {$A xadd %K% 1-1 f a; $A del %K%} {$B xgroup create %K% g $ MKSTREAM}]
        assert_equal {} $e
        foreach n [list $A $B] {assert_equal stream [$n type mms:mkstream]}
        assert_equal {} [$A xinfo groups mms:mkstream]
        set e [mms_converge mkstream2 {} {$A xgroup create %K% g $ MKSTREAM} {$B xadd %K% 5-1 f b; $B del %K%}]
        foreach n [list $A $B] {assert_equal 0 [$n exists mms:mkstream2]}
    }

    proc mms_groups {r key} {
        set names {}
        foreach g [$r xinfo groups $key] {lappend names [dict get $g name]}
        return [lsort $names]
    }

    test {MM streams: an old DEL keeps the consumer groups of the node that are newer than the DEL, also after a reload} {
        foreach reload {none rdb aof} {
            set k mms:grp:$reload
            mms_feed $addrB [mms_frames $A -2 [list $A xadd $k 1-1 f a]] {}
            $B xgroup create $k gold 0
            after 2
            set fa [mms_frames $A -2 [list $A del $k]]
            after 2
            $B xadd $k 2-1 f b
            $B xgroup create $k gnew 0
            $B xreadgroup group gnew c1 streams $k >
            if {$reload eq {rdb}} {
                $B debug reload
            } elseif {$reload eq {aof}} {
                $B config set appendonly yes
                waitForBgrewriteaof $B
                $B xgroup create $k gnew2 0
                $B debug loadaof
            }
            mms_feed $addrB $fa {}
            assert_equal {2-1} [mms_ids [$B xrange $k - +]]
            if {$reload eq {aof}} {
                assert_equal {gnew gnew2} [mms_groups $B $k]
                $B config set appendonly no
            } else {
                assert_equal {gnew} [mms_groups $B $k]
            }
            assert_equal 2 [lindex [$B xpending $k gnew] 0]
        }
    }

    test {MM streams: an old DEL keeps the empty stream of a newer XGROUP CREATE on all nodes, with the group only on its node} {
        set k mms:grp:empty
        set f0 [mms_frames $A -2 [list $A xadd $k 1-1 f a]]
        mms_feed $addrB $f0 {}
        after 2
        set fa [mms_frames $A -2 [list $A del $k]]
        after 2
        set fb [mms_frames $B -1 [list $B xgroup create $k g 0]]
        assert_match {mvccxadd * 0-0 0} [string tolower [lrange [lindex $fb 0] 5 end]]
        mms_feed $addrB $fa {}
        mms_feed $addrA $fb {}
        foreach n [list $A $B] {
            assert_equal stream [$n type $k]
            assert_equal 0 [$n xlen $k]
        }
        assert_equal {g} [mms_groups $B $k]
        assert_equal {} [mms_groups $A $k]
        assert_equal [$A debug digest-value $k] [$B debug digest-value $k]
    }

    # A RENAME or COPY of a stream on A goes out as RESTORE of the key. On B it is older than a newer XADD: B keeps the
    # entry, and the consumer groups that B made after it. The groups of the RESTORE stay, the older groups of B go.
    test {MM streams: an old RENAME or COPY of a stream keeps the newer entries and the newer consumer groups} {
        foreach {name script} {rename {$A rename %K%:src %K%} copy {$A copy %K%:src %K% replace}} {
            set e [mms_converge old$name {$A xadd %K% 1-1 f a; $A xadd %K%:src 7-1 f r} $script {$B xadd %K% 9-1 f b}]
            assert_equal {7-1 9-1} [mms_ids $e]
        }
        foreach reload {none aof} {
            set k mms:grp:restore:$reload
            mms_feed $addrB [mms_frames $A -2 [list $A xadd $k 1-1 f a]] {}
            $B xgroup create $k gold 0
            $A xadd $k:src 7-1 f r
            $A xgroup create $k:src gsrc 0
            $A xgroup create $k:src gnew 0
            after 2
            set fa [mms_frames $A -2 [list $A rename $k:src $k]]
            after 2
            $B xgroup create $k gnew $
            $B xadd $k 9-1 f b
            $B xreadgroup group gnew c1 streams $k >
            if {$reload eq {aof}} {
                $B config set appendonly yes
                waitForBgrewriteaof $B
            }
            mms_feed $addrB $fa {}
            if {$reload eq {aof}} {
                $B debug loadaof
                $B config set appendonly no
            }
            assert_equal {7-1 9-1} [mms_ids [$B xrange $k - +]]
            assert_equal 9-1 [dict get [$B xinfo stream $k] last-generated-id]
            assert_equal {gnew gsrc} [mms_groups $B $k]
            assert_equal 1 [lindex [$B xpending $k gnew] 0]
            assert_equal {gnew gsrc} [mms_groups $A $k]
            assert_equal 0 [lindex [$A xpending $k gnew] 0]
        }
    }

    test {MM streams: the node keeps the clock of each consumer group only while the group exists} {
        set before [status $B mm_stream_group_clocks]
        $B xadd mms:grp:count 1-1 f a
        $B xgroup create mms:grp:count g1 0
        $B xgroup create mms:grp:count g2 0
        assert_equal [expr {$before + 2}] [status $B mm_stream_group_clocks]
        assert_equal 1 [$B xgroup destroy mms:grp:count g1]
        assert_equal [expr {$before + 1}] [status $B mm_stream_group_clocks]
        $B del mms:grp:count
        assert_equal $before [status $B mm_stream_group_clocks]
    }

    test {MM streams: an old DEL removes the older TTL of a stream that stays, a newer TTL stays} {
        set at [expr {[clock milliseconds] + 1000000}]
        foreach {k newer} {mms:grp:ttl1 0 mms:grp:ttl2 1} {
            mms_feed $addrB [mms_frames $A -2 [list $A xadd $k 1-1 f a]] {}
            if {!$newer} {mms_feed $addrB [mms_frames $A -2 [list $A pexpireat $k $at]] {}}
            after 2
            set fa [mms_frames $A -2 [list $A del $k]]
            after 2
            $B xadd $k 2-1 f b
            if {$newer} {$B pexpireat $k $at}
            mms_feed $addrB $fa {}
            assert_equal {2-1} [mms_ids [$B xrange $k - +]]
            if {$newer} {
                assert_equal $at [$B pexpiretime $k]
            } else {
                assert_equal -1 [$B pttl $k]
            }
        }
    }

    test {MM streams: a newer DEL removes the stream with its consumer groups} {
        set k mms:grp:newer
        mms_feed $addrB [mms_frames $A -2 [list $A xadd $k 1-1 f a]] {}
        $B xgroup create $k g 0
        after 2
        mms_feed $addrB [mms_frames $A -2 [list $A del $k]] {}
        assert_equal 0 [$B exists $k]
        $B xadd $k 1-1 f a
        assert_equal {} [mms_groups $B $k]
    }

    test {MM streams: an old write of another type loses to newer stream writes} {
        set e [mms_converge type {$A xadd %K% 1-1 f a} {$A set %K% str} {$B xadd %K% 2-1 f m}]
        assert_equal {2-1} [mms_ids $e]
    }

    test {MM streams: the same explicit ID on two nodes: the newer entry wins} {
        set e [mms_converge same {$A xadd %K% 1-1 f a} {$A xadd %K% 5-1 f fromA} {$B xadd %K% 5-1 f fromB}]
        assert_equal {{1-1 {f a}} {5-1 {f fromB}}} $e
    }

    test {MM streams: XSETID gives the highest last ID on all nodes} {
        mms_converge setid {$A xadd %K% 1-1 f a} {$A xsetid %K% 50-0} {$B xsetid %K% 40-0}
        foreach n [list $A $B] {
            assert_equal 50-0 [dict get [$n xinfo stream mms:setid] last-generated-id]
        }
        assert_match {*-*} [$B xadd mms:setid * f v]
    }

    # The last ID after an old DEL is the last ID of the clock order on all nodes and in all orders (mms_state has it).
    test {MM streams: an old DEL gives the last ID of the clock order on all nodes} {
        set e [mms_converge lastdel {$A xadd %K% 10-1 f a} {$A del %K%; $A xadd %K% 5-1 f b} {$B xsetid %K% 20-0}]
        assert_equal {5-1} [mms_ids $e]
        foreach n [list $A $B] {assert_equal 20-0 [dict get [$n xinfo stream mms:lastdel] last-generated-id]}
        set e [mms_converge lastdel2 {$A xadd %K% 10-1 f a} {$A del %K%} {$B xadd %K% 30-1 f x; $B xdel %K% 30-1}]
        assert_equal {} $e
        foreach n [list $A $B] {assert_equal [list 0 30-1] [list [$n xlen mms:lastdel2] [dict get [$n xinfo stream mms:lastdel2] last-generated-id]]}
        set e [mms_converge lastdel3 {$A xadd %K% 10-1 f a} {$A del %K%} {set ::mms_auto [$B xadd %K% * f b]; $B xdel %K% $::mms_auto}]
        assert_equal {} $e
        foreach n [list $A $B] {assert_equal [list 0 $::mms_auto] [list [$n xlen mms:lastdel3] [dict get [$n xinfo stream mms:lastdel3] last-generated-id]]}
    }

    test {MM streams: XSETID goes out with the element 0-0 of the key, and a client cannot make the last ID lower} {
        $A del mms:sid
        $A xadd mms:sid 5-1 f a
        set frames [mms_frames $A -2 {$A xsetid mms:sid 9-0}]
        assert_equal 1 [llength $frames]
        assert_match {rreplay * 9 * * MULTI 2 9 * 4 MVCCXADD mms:sid 0-0 0 9 * 3 xsetid mms:sid 9-0} [lindex $frames 0]
        assert_error {*smaller than the last ID of the stream*} {$A xsetid mms:sid 7-0}
        assert_equal 9-0 [dict get [$A xinfo stream mms:sid] last-generated-id]
        assert_equal OK [$A xsetid mms:sid 9-0]
        $A config set multi-master no
        assert_equal OK [$A xsetid mms:sid 7-0]
        $A config set multi-master yes
        assert_equal 7-0 [dict get [$A xinfo stream mms:sid] last-generated-id]
    }

    test {MM streams: consumer group commands do not go to the peers, XGROUP CREATE sends only the element 0-0 of the key} {
        $A del mms:grp
        $A xadd mms:grp 1-1 f a
        set frames [mms_frames $A -2 {
            $A xgroup create mms:grp g 0
            $A xgroup createconsumer mms:grp g c2
            $A xreadgroup group g c1 count 1 streams mms:grp >
            $A xack mms:grp g 1-1
            $A xclaim mms:grp g c2 0 1-1
            $A xautoclaim mms:grp g c2 0 0
            $A xgroup setid mms:grp g 0
            $A xgroup destroy mms:grp g
        }]
        assert_equal 1 [llength $frames]
        assert_equal {mvccxadd mms:grp 0-0 0} [string tolower [lrange [lindex $frames 0] 5 end]]
    }

    test {MM streams: a consumer group frame of an older node is not applied} {
        $C del mms:oldgrp
        $C xadd mms:oldgrp 1-1 f a
        set ts [clock microseconds]
        set peer [valkey_client_by_addr {*}$addrC]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        $peer rreplay 1234567890123456789012345678901234567890 9 [incr ::mms_rid] $ts xgroup create mms:oldgrp g 0
        $peer close
        assert_equal {} [$C xinfo groups mms:oldgrp]
    }

    test {MM streams: a consumer group gets an entry of another node below its last-delivered ID} {
        $C del mms:redeliver
        $C xadd mms:redeliver 1-1 f a
        $C xadd mms:redeliver 3-1 f c
        $C xgroup create mms:redeliver g 0
        assert_equal {1-1 3-1} [mms_ids [lindex [lindex [$C xreadgroup group g c1 streams mms:redeliver >] 0] 1]]
        set frames [mms_frames $B -1 {$B xadd mms:redeliver 2-1 f b}]
        mms_feed $addrC $frames {}
        assert_equal {1-1 2-1 3-1} [mms_ids [$C xrange mms:redeliver - +]]
        set grp [lindex [$C xinfo groups mms:redeliver] 0]
        assert_equal {2-0} [dict get $grp last-delivered-id]
        assert_equal {} [dict get $grp lag]
        set got [mms_ids [lindex [lindex [$C xreadgroup group g c1 streams mms:redeliver >] 0] 1]]
        assert_equal {2-1 3-1} $got
        assert_equal 0 [dict get [lindex [$C xinfo groups mms:redeliver] 0] lag]
        assert_morethan [status $C mm_stream_inserts] 0
    }

    test {MM streams: a trim of a node without stream elements is applied, then the node sends the full value} {
        $C del mms:old mms:old2
        foreach k {mms:old mms:old2} {
            $C xadd $k 1-1 f a
            $C xadd $k 2-1 f b
            $C xadd $k 3-1 f c
        }
        set repairs [status $C mvcc_sequence_repairs]
        set ts [clock microseconds]
        set frames [mms_frames $C 0 {
            mms_feed $addrC [list [list rreplay 5555555555555555555555555555555555555555 9 0 [expr {$ts + 1}] xtrim mms:old maxlen 2]] {}
            mms_feed $addrC [list [list rreplay 5555555555555555555555555555555555555555 9 0 [expr {$ts + 2}] xadd mms:old2 maxlen 1 4-1 f d]] {}
        }]
        assert_equal {2-1 3-1} [mms_ids [$C xrange mms:old - +]]
        assert_equal {1-1 2-1 3-1 4-1} [mms_ids [$C xrange mms:old2 - +]]
        assert_equal [expr {$repairs + 2}] [status $C mvcc_sequence_repairs]
        set restores {}
        foreach f $frames {
            if {[string tolower [lindex $f 5]] eq {restore}} {lappend restores [lindex $f 6]}
        }
        assert_equal {mms:old mms:old2} $restores
    }

    test {MM streams: an origin with the stream tag of this node is reported} {
        set own [status $C mm_origin_id]
        set other "[string range $own 0 7][string repeat [expr {[string index $own 8] eq {0} ? 1 : 0}] 32]"
        set conflicts [status $C mm_stream_tag_conflicts]
        mms_feed $addrC [list [list rreplay $other 9 0 [clock microseconds] set mms:tagkey v]] {}
        assert_equal [expr {$conflicts + 1}] [status $C mm_stream_tag_conflicts]
        verify_log_message 0 "*same stream tag*" 0
    }

    test {MM streams: MVCCXADD is refused from a normal client} {
        assert_error {*only for*} {$A mvccxadd mms:x 1-1 1 f v}
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set R [srv 0 client]
    set A_host [srv -2 host]
    set A_port [srv -2 port]
    set B_host [srv -1 host]
    set B_port [srv -1 port]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
    $R replicaof $A_host $A_port
    $A replicaof add $B_host $B_port
    $B replicaof add $A_host $A_port
    wait_for_condition 200 50 {
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} && [status $R master_link_status] eq {up}
    } else {
        fail "the mesh and the replica did not start"
    }

    proc mms_parallel {clients n script} {
        for {set i 0} {$i < $n} {incr i} {
            foreach c $clients { uplevel 1 [list set c $c]; uplevel 1 [list set i $i]; uplevel 1 $script }
        }
        foreach c $clients { for {set i 0} {$i < $n} {incr i} { $c read } }
    }

    test {MM streams: concurrent XADD on two linked nodes keeps all entries, also on a replica} {
        set ca [valkey_deferring_client -2]
        set cb [valkey_deferring_client -1]
        mms_parallel [list $ca $cb] 2000 {$c xadd mms:bench * f $i}
        $ca close
        $cb close
        wait_for_condition 100 100 {
            [$A xlen mms:bench] == 4000 && [$B xlen mms:bench] == 4000 && [$R xlen mms:bench] == 4000
        } else {
            fail "entries lost: A [$A xlen mms:bench] B [$B xlen mms:bench] R [$R xlen mms:bench]"
        }
        wait_for_digest_match [list $A $B $R]
        assert_equal 0 [status $A mvcc_sequence_repairs]
        assert_equal 0 [status $B mvcc_sequence_repairs]
    }

    test {MM streams: concurrent XADD with MAXLEN, XTRIM and XDEL on two linked nodes converge} {
        for {set round 0} {$round < 3} {incr round} {
            set ca [valkey_deferring_client -2]
            set cb [valkey_deferring_client -1]
            mms_parallel [list $ca $cb] 1500 {
                set r [expr {$i % 10}]
                if {$r < 6} {
                    $c xadd mms:w[expr {$i % 3}] maxlen ~ 200 * f $i
                } elseif {$r < 8} {
                    $c xadd mms:w[expr {$i % 3}] * f $i
                } elseif {$r == 8} {
                    $c xtrim mms:w[expr {$i % 3}] maxlen 150
                } else {
                    $c xdel mms:w[expr {$i % 3}] 0-1
                }
            }
            $ca close
            $cb close
            wait_for_digest_match [list $A $B $R]
        }
        assert_equal 0 [status $A mvcc_sequence_repairs]
    }

    test {MM streams: consumer groups go to the replica of the node, not to the peer} {
        $A xadd mms:g 1-1 f a
        $A xgroup create mms:g g1 0
        $A xreadgroup group g1 c1 streams mms:g >
        wait_for_condition 50 50 {
            [llength [$R xinfo groups mms:g]] == 1 && [$B xlen mms:g] == 1
        } else {
            fail "the group did not get to the replica"
        }
        assert_equal 1 [dict get [lindex [$R xinfo groups mms:g] 0] pending]
        assert_equal {} [$B xinfo groups mms:g]
        $B xgroup create mms:g g2 0
        $B xadd mms:g 2-1 f b
        wait_for_condition 50 50 {
            [$A xlen mms:g] == 2 && [$R xlen mms:g] == 2
        } else {
            fail "the entry of B did not get to A and R"
        }
        assert_equal {g1} [dict get [lindex [$A xinfo groups mms:g] 0] name]
        assert_equal 1 [llength [$A xinfo groups mms:g]]
    }

    test {MM streams: the replica of a node keeps the consumer groups of the node that are newer than an old DEL} {
        $A xadd mms:grpr 1-1 f a
        after 2
        set mid [clock microseconds]
        after 2
        $A xgroup create mms:grpr g 0
        wait_for_condition 50 50 {
            [llength [$R xinfo groups mms:grpr]] == 1 && [$B xlen mms:grpr] == 1
        } else {
            fail "the group did not get to the replica"
        }
        set peer [valkey_deferring_client -2]
        $peer select 9
        $peer read
        $peer replconf capa rreplay-peer
        $peer read
        $peer rreplay 9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a 9 1 $mid del mms:grpr
        $peer read
        $peer close
        wait_for_condition 50 50 {
            [$A xlen mms:grpr] == 0 && [$R xlen mms:grpr] == 0 && [$B xlen mms:grpr] == 0
        } else {
            fail "the old DEL did not get to all nodes"
        }
        foreach n [list $A $B $R] {assert_equal stream [$n type mms:grpr]}
        assert_equal {g} [dict get [lindex [$A xinfo groups mms:grpr] 0] name]
        assert_equal {g} [dict get [lindex [$R xinfo groups mms:grpr] 0] name]
        assert_equal {} [$B xinfo groups mms:grpr]
    }

    test {MM streams: XGROUP CREATE MKSTREAM makes the empty stream on the peer and the replica, the group only on the replica} {
        set full [status $B mm_content_full_writes]
        $A xgroup create mms:mk g $ MKSTREAM
        wait_for_condition 50 50 {
            [$B type mms:mk] eq {stream} && [llength [$R xinfo groups mms:mk]] == 1
        } else {
            fail "the stream of MKSTREAM did not get to the peer and the replica"
        }
        assert_equal $full [status $B mm_content_full_writes]
        assert_equal 0 [$B xlen mms:mk]
        assert_equal {} [$B xinfo groups mms:mk]
        wait_for_digest_match [list $A $B $R]
        wait_for_condition 50 50 {
            [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "mm_digest differs: A [status $A mm_digest] B [status $B mm_digest]"
        }
    }

    test {MM streams: entries below the last ID stay after an AOF load} {
        $A config set appendonly yes
        wait_for_condition 100 100 {
            [status $A aof_rewrite_in_progress] == 0 && [status $A aof_rewrite_scheduled] == 0
        } else {
            fail "the AOF rewrite did not end"
        }
        set ca [valkey_deferring_client -2]
        set cb [valkey_deferring_client -1]
        mms_parallel [list $ca $cb] 500 {$c xadd mms:aof * f $i}
        $ca close
        $cb close
        wait_for_digest_match [list $A $B]
        assert_morethan [status $A mm_stream_inserts] 0
        $A xadd mms:sidaof 5-1 f a
        $A xsetid mms:sidaof 9-0
        $A config set multi-master no
        assert_equal OK [$A xsetid mms:sidaof 6-0]
        $A config set multi-master yes
        set digest [dataset_digest $A]
        $A debug loadaof
        assert_equal $digest [dataset_digest $A]
        assert_equal 1000 [$A xlen mms:aof]
        assert_equal 6-0 [dict get [$A xinfo stream mms:sidaof] last-generated-id]
        $A config set appendonly no
    }

    test {MM streams: full sync with merge keeps the entries of both nodes} {
        $A replicaof remove $B_host $B_port
        $B replicaof remove $A_host $A_port
        $A xadd mms:merge 1-1 f a
        $B xadd mms:merge 2-1 f b
        $A xadd mms:merge 3-1 f c
        $B xdel mms:merge 9-9
        $A replicaof add $B_host $B_port
        $B replicaof add $A_host $A_port
        wait_for_condition 200 50 {
            [$A xlen mms:merge] == 3 && [$B xlen mms:merge] == 3
        } else {
            fail "merge lost entries: A [$A xrange mms:merge - +] B [$B xrange mms:merge - +]"
        }
        wait_for_digest_match [list $A $B $R]
        assert_equal {1-1 2-1 3-1} [mms_ids [$B xrange mms:merge - +]]
    }

    # A full sync with merge gives the last ID of the clock order of the writes of both nodes: the last-ID registers of
    # the sides and the last ID of the side with the newest write of the full key (mms:ml3: a RESTORE on A of an empty
    # stream with last ID 30-0 is newer than the stream of B, and no write is in a register; mms:ml4: the same on B).
    # Each node merges the RDB of the other node, in any order: each merge has one key where the local side gives the
    # last ID and one key where the peer side gives it.
    test {MM streams: a full sync with merge gives the last ID of the clock order} {
        $A xadd mms:mlsrc 10-1 f a
        $A xdel mms:mlsrc 10-1
        $A xsetid mms:mlsrc 30-0
        set dump [$A dump mms:mlsrc]
        $A xadd mms:ml 10-1 f a
        $A xadd mms:ml2 10-1 f a
        wait_for_condition 100 50 {
            [$B exists mms:ml] && [$B exists mms:ml2] && [$R exists mms:ml2]
        } else {
            fail "the streams did not reach B"
        }
        $A replicaof remove $B_host $B_port
        $B replicaof remove $A_host $A_port
        $B del mms:ml
        $B xadd mms:ml 5-1 f b
        $B del mms:ml2
        after 2
        $A xsetid mms:ml2 20-0
        after 2
        $B xadd mms:ml2 5-1 f b
        $B xadd mms:ml3 5-1 f b
        $A xadd mms:ml4 5-1 f b
        after 2
        $A restore mms:ml3 0 $dump
        $B restore mms:ml4 0 $dump
        $A replicaof add $B_host $B_port
        $B replicaof add $A_host $A_port
        wait_for_condition 200 50 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} &&
            [dict get [$A xinfo stream mms:ml] last-generated-id] eq {5-1} && [$A xlen mms:ml2] == 1
        } else {
            fail "merge: A [$A xrange mms:ml - +] B [$B xrange mms:ml - +]"
        }
        wait_for_digest_match [list $A $B $R]
        foreach n [list $A $B $R] {
            assert_equal [list {5-1} 5-1] [list [mms_ids [$n xrange mms:ml - +]] [dict get [$n xinfo stream mms:ml] last-generated-id]]
            assert_equal [list {5-1} 20-0] [list [mms_ids [$n xrange mms:ml2 - +]] [dict get [$n xinfo stream mms:ml2] last-generated-id]]
            assert_equal [list 0 30-0] [list [$n xlen mms:ml3] [dict get [$n xinfo stream mms:ml3] last-generated-id]]
            assert_equal [list 0 30-0] [list [$n xlen mms:ml4] [dict get [$n xinfo stream mms:ml4] last-generated-id]]
        }
    }

    # XDEL does not remove an empty stream, so the merge must remove a stream that a DEL of the peer left without entries.
    # An XDEL of a newer entry, or a newer XGROUP CREATE, leaves an empty stream that all nodes have.
    test {MM streams: a full sync with merge removes a stream that a newer DEL left empty, an empty stream with a newer write stays} {
        foreach k {a b keepa keepb groupa groupb} {$A xadd mms:gone:$k 1-1 f a}
        wait_for_digest_match [list $A $B $R]
        $A replicaof remove $B_host $B_port
        $B replicaof remove $A_host $A_port
        foreach k {a keepa groupa} {$A xadd mms:gone:$k 2-1 f a}
        foreach k {b keepb groupb} {$B xadd mms:gone:$k 2-1 f a}
        after 2
        foreach k {a keepa groupa} {$B del mms:gone:$k}
        foreach k {b keepb groupb} {$A del mms:gone:$k}
        after 2
        $A xadd mms:gone:keepa 3-1 f a
        $B xadd mms:gone:keepb 3-1 f a
        $A xgroup create mms:gone:groupa g 0
        $B xgroup create mms:gone:groupb g 0
        after 2
        $A xdel mms:gone:keepa 3-1
        $B xdel mms:gone:keepb 3-1
        $A replicaof add $B_host $B_port
        $B replicaof add $A_host $A_port
        wait_for_condition 200 50 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} && [$A xlen mms:gone:keepa] == 0 && [$B exists mms:gone:keepa]
        } else {
            fail "the merge did not end"
        }
        wait_for_digest_match [list $A $B $R]
        foreach n [list $A $B $R] {
            assert_equal {mms:gone:groupa mms:gone:groupb mms:gone:keepa mms:gone:keepb} [lsort [$n keys mms:gone:*]]
            foreach k {keepa keepb} {assert_equal {0 3-1} [list [$n xlen mms:gone:$k] [dict get [$n xinfo stream mms:gone:$k] last-generated-id]]}
            foreach k {groupa groupb} {assert_equal {0 0-0} [list [$n xlen mms:gone:$k] [dict get [$n xinfo stream mms:gone:$k] last-generated-id]]}
        }
    }

    # A node without the stream takes the stream of the peer in a full sync with merge, with its last-ID register: an
    # old DEL then gives the same last ID on all nodes.
    test {MM streams: a full sync with merge that takes the stream of the peer takes its last-ID register} {
        $A replicaof remove $B_host $B_port
        $B replicaof remove $A_host $A_port
        $B xadd mms:mt 10-1 f a
        after 2
        set mid [clock microseconds]
        after 2
        set peer [valkey_client -1]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        $peer rreplay 9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c 9 1 [clock microseconds] xadd mms:mt 5-1 f b
        assert_equal {5-1 10-1} [mms_ids [$B xrange mms:mt - +]]
        $A replicaof add $B_host $B_port
        $B replicaof add $A_host $A_port
        wait_for_condition 200 50 {
            [$A xlen mms:mt] == 2 && [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the merge did not end"
        }
        wait_for_digest_match [list $A $B $R]
        $peer rreplay 9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c 9 2 $mid del mms:mt
        $peer close
        wait_for_condition 50 50 {
            [$A xlen mms:mt] == 1 && [$B xlen mms:mt] == 1 && [$R xlen mms:mt] == 1
        } else {
            fail "the old DEL did not get to the nodes"
        }
        wait_for_digest_match [list $A $B $R]
        foreach n [list $A $B $R] {
            assert_equal [list {5-1} 5-1] [list [mms_ids [$n xrange mms:mt - +]] [dict get [$n xinfo stream mms:mt] last-generated-id]]
        }
    }

    test {MM streams: a full sync with merge does not take the consumer group clocks of the peer} {
        $A replicaof remove $B_host $B_port
        $B replicaof remove $A_host $A_port
        $A xadd mms:mg 1-1 f a
        after 2
        set mid [clock microseconds]
        after 2
        $A xgroup create mms:mg g 0
        $A replicaof add $B_host $B_port
        $B replicaof add $A_host $A_port
        wait_for_condition 200 50 {
            [$B xlen mms:mg] == 1 && [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the merge did not end"
        }
        assert_equal {g} [dict get [lindex [$B xinfo groups mms:mg] 0] name]
        set peer [valkey_deferring_client -1]
        $peer select 9
        $peer read
        $peer replconf capa rreplay-peer
        $peer read
        $peer rreplay 9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b 9 1 $mid del mms:mg
        $peer read
        $peer close
        wait_for_condition 50 50 {
            [$A xlen mms:mg] == 0 && [$B xlen mms:mg] == 0
        } else {
            fail "the old DEL did not get to the nodes"
        }
        assert_equal {} [$B xinfo groups mms:mg]
        assert_equal {g} [dict get [lindex [$A xinfo groups mms:mg] 0] name]
    }
}
}
}

# The last-ID register of a stream stays after a restart from the RDB and after an AOF load, and the GC removes its
# writes that are older than the cutoff (mm_stream_last_ids).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0}} {
    set r [srv 0 client]
    $r select 9
    set ::mms_rid 0

    proc mms_peer_frames {r frames} {
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        foreach f $frames {
            mm_peer_rreplay $peer [format %040d [incr ::mms_rid]] 9 1 {*}$f
        }
        $peer close
    }

    test {MM streams: the last-ID register stays after a restart from the RDB and after an AOF load} {
        set t [expr {[clock microseconds] - 60000000}]
        set before [status $r mm_stream_last_ids]
        mms_peer_frames $r [list [list $t XADD mms:rg 10-1 f a] [list [expr {$t + 300}] XADD mms:rg 5-1 f b] \
                                 [list $t XADD mms:rg2 10-1 f a] [list [expr {$t + 300}] XADD mms:rg2 5-1 f b]]
        assert_equal [expr {$before + 4}] [status $r mm_stream_last_ids]
        $r debug reload
        assert_equal [expr {$before + 4}] [status $r mm_stream_last_ids]
        mms_peer_frames $r [list [list [expr {$t + 200}] DEL mms:rg]]
        assert_equal [list {5-1} 5-1] [list [mms_ids [$r xrange mms:rg - +]] [dict get [$r xinfo stream mms:rg] last-generated-id]]
        $r config set appendonly yes
        waitForBgrewriteaof $r
        mms_peer_frames $r [list [list [expr {$t + 400}] XADD mms:rg3 10-1 f a] [list [expr {$t + 500}] XADD mms:rg3 5-1 f b]]
        $r debug loadaof
        mms_peer_frames $r [list [list [expr {$t + 200}] DEL mms:rg2] [list [expr {$t + 450}] DEL mms:rg3]]
        foreach k {mms:rg2 mms:rg3} {
            assert_equal [list {5-1} 5-1] [list [mms_ids [$r xrange $k - +]] [dict get [$r xinfo stream $k] last-generated-id]]
        }
        assert_equal OK [$r debug mm-digest-check]
        $r config set appendonly no
    }

    test {MM streams: the GC removes the writes of the last-ID register that are older than the cutoff} {
        assert_morethan [status $r mm_stream_last_ids] 0
        set now [clock microseconds]
        mms_peer_frames $r [list [list $now XDEL mms:rg 9-9] [list $now XDEL mms:rg2 9-9] [list $now XDEL mms:rg3 9-9]]
        set entries [status $r mvcc_key_elems_entries]
        $r config set mvcc-tombstone-max-age 30
        wait_for_condition 100 100 {
            [status $r mm_stream_last_ids] == 0
        } else {
            fail "the GC did not remove the last-ID register: [status $r mm_stream_last_ids]"
        }
        assert_equal $entries [status $r mvcc_key_elems_entries]
        $r config set mvcc-tombstone-max-age 0
        assert_equal 5-1 [dict get [$r xinfo stream mms:rg] last-generated-id]
    }

    # MVCCXADD <key> 0-0 0 LASTID <last-id> <max-deleted-id> (the internal write of the last ID of an old DEL, a stale
    # XADD and a merge) sets the last ID, also lower, but not below the top entry, and not below the max deleted ID.
    test {MM streams: MVCCXADD LASTID sets the last ID and makes the stream, but not below the top entry} {
        set t [clock microseconds]
        mms_peer_frames $r [list [list $t XADD mms:li 5-1 f a] [list [expr {$t + 1}] MVCCXADD mms:li 0-0 0 LASTID 9-0 3-0]]
        set info [$r xinfo stream mms:li]
        assert_equal {9-0 3-0} [list [dict get $info last-generated-id] [dict get $info max-deleted-entry-id]]
        mms_peer_frames $r [list [list [expr {$t + 2}] MVCCXADD mms:li 0-0 0 LASTID 4-0 0-0] [list [expr {$t + 3}] MVCCXADD mms:li 0-0 0 LASTID 6-0 7-0]]
        assert_equal 9-0 [dict get [$r xinfo stream mms:li] last-generated-id]
        mms_peer_frames $r [list [list [expr {$t + 4}] MVCCXADD mms:li 0-0 0 LASTID 5-1 0-0]]
        assert_equal 5-1 [dict get [$r xinfo stream mms:li] last-generated-id]
        mms_peer_frames $r [list [list $t MVCCXADD mms:lin 0-0 0 LASTID 2-0 0-0]]
        assert_equal [list 0 2-0] [list [$r xlen mms:lin] [dict get [$r xinfo stream mms:lin] last-generated-id]]
        assert_equal OK [$r debug mm-digest-check]
    }
}
