# Full sync with merge under load: a copy of a frame that the merged data already has is not applied again, and the
# GC floor of a node that starts alone does not hide the data of its peers.

proc mmrs_incr {level key n} {
    set c [valkey_deferring_client $level]
    $c select 9
    $c read
    for {set i 0} {$i < $n} {incr i} {$c incr $key}
    for {set i 0} {$i < $n} {incr i} {$c read}
    $c close
}

# Send n frames of origin with replay ids rid, rid + step, ... (MMOP INCRBY 1 of key, the clock of a frame is ts + its
# index) to the server of level, on a peer link. With link, the peer link is the forward link of the origin (REPLCONF
# uuid, mm-boot).
proc mmrs_frames {level origin key rid ts n {link 0} {step 1}} {
    set c [valkey_deferring_client $level]
    $c select 9
    $c read
    $c replconf capa rreplay-peer
    $c read
    if {$link} {
        $c replconf uuid $origin
        $c read
        $c replconf mm-boot $rid
        $c read
    }
    set rids {}
    for {set i 0} {$i < $n} {incr i} {
        set t [expr {$ts + $i}]
        lappend rids [expr {$rid + $i * $step}]
        $c rreplay $origin 9 [lindex $rids end] $t MMOP $key $t $origin INCRBY 1
    }
    mm_peer_acks $c $rids
    $c close
}

proc mmrs_wait_merged {r} {
    wait_for_condition 100 100 {[status $r master_link_status] eq {up}} else {fail "no link"}
    wait_for_condition 100 100 {[status $r mm_merge_in_progress] == 0} else {fail "the merge does not end"}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    $A select 9
    $B select 9

    test {MM resync: after REPLICAOF REMOVE and ADD of the upstream of an origin, the copies of its frames in its stream are not applied again} {
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "no links"
        }
        $A replicaof remove [srv 0 host] [srv 0 port]
        mmrs_incr 0 f:k 12000
        wait_for_condition 100 100 {[$A get f:k] == 12000} else {fail "A did not get the frames of B: [$A get f:k]"}
        $B debug populate 300 f:pop 10
        $B config set rdb-key-save-delay 10000
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 50 {
            [status $A master_sync_in_progress] == 1 || [status $A master_link_status] eq {up}
        } else {
            fail "no sync"
        }
        if {[status $A master_sync_in_progress] == 1} {mmrs_incr 0 f:k 12000}
        $B config set rdb-key-save-delay 0
        mmrs_wait_merged $A
        set want [$B get f:k]
        wait_for_condition 100 100 {[$A get f:k] == $want} else {fail "A=[$A get f:k] B=$want"}
        after 1000
        assert_equal $want [$A get f:k]
        assert_morethan [status $A rreplay_progress_dropped] 0
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    $A select 9
    $B select 9

    test {MM resync: a full sync with merge takes the processed replay ids of the peer, so later copies of those frames are not applied again} {
        foreach n [list $A $B] {$n debug mm-gc-pause 1}
        set X 1111111111111111111111111111111111111111
        set Y 2222222222222222222222222222222222222222
        set ts [clock microseconds]
        mmrs_frames -1 $X f:x 1 $ts 12000 1
        mmrs_frames -1 $Y f:y 1 $ts 12000
        assert_equal 12000 [$A get f:x]
        assert_equal 12000 [$A get f:y]
        $B replicaof add [srv -1 host] [srv -1 port]
        mmrs_wait_merged $B
        assert_equal 12000 [$B get f:x]
        assert_equal 12000 [$B get f:y]
        assert_equal OK [$B debug mm-ops-gc [expr {$ts + 12000}]]
        assert_equal 0 [status $B mm_ops_entries]
        set dropped [status $B rreplay_range_dropped]
        mmrs_frames 0 $X f:x 1 $ts 12000
        mmrs_frames 0 $Y f:y 1 $ts 12000
        assert_equal 12000 [$B get f:x]
        assert_equal 12000 [$B get f:y]
        assert_equal [expr {$dropped + 24000}] [status $B rreplay_range_dropped]
    }

    test {MM resync: a later copy of a frame of the peer itself from before the full sync is not applied again} {
        $B replicaof remove [srv -1 host] [srv -1 port]
        $A set f:own 10
        set repl [attach_to_replication_stream_on_connection -1]
        $A incrby f:own 5
        $A set f:end 1
        set frame {}
        while 1 {
            set cmd [read_from_replication_stream $repl]
            if {$cmd eq {}} {fail "no frame in the replication stream"}
            if {[string tolower [lindex $cmd 0]] ne {rreplay}} continue
            if {[string toupper [lindex $cmd 5]] eq {MMOP} && [lindex $cmd 6] eq {f:own}} {set frame $cmd}
            if {[lrange $cmd 5 end] eq {set f:end 1}} break
        }
        close_replication_stream $repl
        assert_equal [status $A mm_origin_id] [lindex $frame 1]
        $A debug change-repl-id
        $B replicaof add [srv -1 host] [srv -1 port]
        mmrs_wait_merged $B
        wait_for_condition 100 100 {[$B get f:own] == 15} else {fail "B did not merge f:own: [$B get f:own]"}
        assert_equal OK [$B debug mm-ops-gc [expr {[lindex $frame 4] + 1}]]
        assert_equal 0 [status $B mm_ops_entries]
        set dropped [status $B rreplay_range_dropped]
        set p [valkey_client]
        $p select 9
        assert_equal OK [$p replconf capa rreplay-peer]
        $p rreplay {*}[lrange $frame 1 end]
        $p close
        assert_equal 15 [$B get f:own]
        assert_equal [expr {$dropped + 1}] [status $B rreplay_range_dropped]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    $A select 9
    $B select 9

    test {MM resync: a full sync with merge joins the processed ranges of the two nodes, and keeps the newest above the limit} {
        foreach n [list $A $B] {$n debug mm-gc-pause 1}
        set Z 3333333333333333333333333333333333333333
        set W 4444444444444444444444444444444444444444
        set ts [clock microseconds]
        mmrs_frames -1 $Z f:z 1 $ts 3000 0 2
        mmrs_frames 0 $Z f:z 2 [expr {$ts + 100000}] 3000 0 2
        mmrs_frames -1 $W f:w 1 $ts 40000 0 4
        mmrs_frames 0 $W f:w 3 [expr {$ts + 100000}] 40000 0 4
        assert_equal 43000 [status $B rreplay_ranges]
        assert_equal 0 [status $B rreplay_ranges_overflow]
        $B replicaof add [srv -1 host] [srv -1 port]
        mmrs_wait_merged $B
        assert_equal 6000 [$B get f:z]
        assert_equal 80000 [$B get f:w]
        assert_equal 65537 [status $B rreplay_ranges]
        assert_equal 14464 [status $B rreplay_ranges_overflow]
        assert_equal 1 [count_log_message 0 "Origin $W has more than 65536 ranges"]
        set dropped [status $B rreplay_range_dropped]
        mmrs_frames 0 $Z f:z 1 $ts 6000
        mmrs_frames 0 $W f:w 28929 $ts 1000 0 2
        mmrs_frames 0 $W f:w 157001 $ts 1500 0 2
        assert_equal 6000 [$B get f:z]
        assert_equal 80000 [$B get f:w]
        assert_equal [expr {$dropped + 8500}] [status $B rreplay_range_dropped]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    test {MM resync: a node without peers does not move its GC floor to its own clock and keeps its tombstones} {
        r select 9
        set t [clock microseconds]
        r incrby f:k 1
        set clocks [status r mvcc_key_clock_entries]
        r set f:d x
        r del f:d
        after 2500
        assert_equal 0 [status r mm_cover_safe_clock]
        assert_lessthan [status r mm_ops_gc_floor] $t
        assert_equal 1 [status r mm_ops_entries]
        assert_equal [expr {$clocks + 1}] [status r mvcc_key_clock_entries]
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set C [srv 0 client]
    $A select 9
    $C select 9

    # C has two writes of f:k: a GC by cover would put the first one in a base value that stays in the merge.
    test {MM resync: a node that starts alone and then joins keeps the partial writes of the peer in the merge} {
        for {set i 0} {$i < 100} {incr i} {$A incrby f:k 1}
        $C incrby f:k 1
        after 10
        $C incrby f:k 1
        after 2500
        $C replicaof add [srv -1 host] [srv -1 port]
        mmrs_wait_merged $C
        assert_equal 102 [$C get f:k]
        assert_equal OK [$C debug mm-digest-check]
    }
}
}

start_server {tags {"repl external:skip"} overrides {active-replica yes multi-master yes replica-read-only no}} {
    test {MM resync: a restart from the RDB keeps the processed replay ids, so later frames with those replay ids are not applied} {
        r select 9
        r debug mm-gc-pause 1
        set X 3333333333333333333333333333333333333333
        set ts [clock microseconds]
        mmrs_frames 0 $X f:x 1 $ts 12000 1
        assert_equal 12000 [r get f:x]
        r save
        restart_server 0 true false
        r select 9
        assert_equal 12000 [r get f:x]
        mmrs_frames 0 $X f:x 1 [expr {$ts + 100000000}] 12000
        assert_equal 12000 [r get f:x]
        assert_equal 12000 [status r rreplay_range_dropped]
    }
}

# The progress table has an entry for each origin. A save right after a new origin iterates the table while it rehashes,
# and the mm-seen AUX value looks up each origin in it.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]

    test {MM resync: SAVE right after a new origin, while the progress table rehashes} {
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        for {set i 0} {$i < 120} {incr i} {
            set rd [valkey_deferring_client -1]
            $rd replconf capa rreplay-peer
            $rd replconf uuid [format %040x [expr {$i + 4096}]]
            $rd replconf mm-boot 1
            $rd save
            for {set j 0} {$j < 4} {incr j} { assert_equal OK [$rd read] }
            $rd close
        }
        $A set rs:after v
        wait_for_digest_match [list $A $B]
    }
}
}
