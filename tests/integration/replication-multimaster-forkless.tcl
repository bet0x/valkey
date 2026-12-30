# A forkless save writes the keys with a background thread while the node applies the frames of its peers. A frame that
# changes a key that the save did not write yet waits for the key, runs one time, and the RDB has the data of the start
# of the save. DEBUG MM-FORKLESS turns on the forkless BGSAVE of a multi-master node for these tests.
# The values are larger than 512 bytes: the save copies a smaller string, and its writer does not wait.

set ::mmfl_origin [string repeat f 40]
set ::mmfl_rid 0

# The hashes fl:0 to fl:<n - 1> of node r, with a large field and a counter field c of 0.
proc mmfl_fill {r n} {
    for {set i 0} {$i < $n} {incr i} {$r hset fl:$i big [string repeat x 2000] c 0}
}

# Start a forkless save of node r that needs 150 ms for each key. Return the data digest of its start.
proc mmfl_save_start {r} {
    set digest [$r debug digest]
    $r config set rdb-key-save-delay 150000
    $r bgsave
    assert_equal 1 [status $r rdb_bgsave_in_progress]
    return $digest
}

# Wait for the end of the save and check that it is a good forkless save.
proc mmfl_save_end {r} {
    waitForBgsave $r
    $r config set rdb-key-save-delay 0
    assert_equal forkless [status $r rdb_last_bgsave_type]
    assert_equal ok [status $r rdb_last_bgsave_status]
}

# Load the RDB of the last save and check that it has the data of the digest.
proc mmfl_assert_rdb {r digest} {
    $r debug reload nosave
    assert_equal $digest [$r debug digest]
    assert_equal OK [$r debug mm-digest-check]
}

# A test peer link of the server at level that does not wait for its replies.
proc mmfl_peer {level} {
    set peer [valkey_deferring_client $level]
    $peer select 9
    $peer read
    $peer replconf capa rreplay-peer
    $peer read
    return $peer
}

# Send the frame with the replay id rid on the link peer. args: the payload.
proc mmfl_send {peer rid ts args} {
    $peer rreplay $::mmfl_origin 9 $rid $ts {*}$args
}

# The payload of a partial write of key with the clock ts.
proc mmfl_op {key ts args} {
    return [list MMOP $key $ts $::mmfl_origin {*}$args]
}

proc mmfl_now {} {
    return [expr {[clock microseconds]}]
}

proc mmfl_wait_blocked {r} {
    wait_for_condition 100 10 {[status $r blocked_clients] >= 1} else {fail "no frame waits for the save"}
}

set mmfl_options {save {} active-replica yes multi-master yes replica-read-only no forkless-infrastructure-enabled yes forkless-policy prefer-forkless repl-diskless-sync-delay 0}

start_server [list tags {"repl external:skip"} overrides $mmfl_options] {
    r debug mm-forkless 1
    r debug mm-gc-pause 1

    test {MM forkless: frames to large keys during a save wait, apply one time in order, and the RDB has the data of its start} {
        r flushall
        mmfl_fill r 8
        set waits [status r mm_forkless_frame_waits]
        set digest [mmfl_save_start r]
        set peer [mmfl_peer 0]
        set rids {}
        for {set i 0} {$i < 16} {incr i} {
            set ts [mmfl_now]
            lappend rids [incr ::mmfl_rid]
            mmfl_send $peer $::mmfl_rid $ts {*}[mmfl_op fl:[expr {$i % 8}] $ts HINCRBY c 5]
        }
        mmfl_wait_blocked r
        assert_equal 1 [status r rdb_bgsave_in_progress]
        assert_equal PONG [r ping]
        mm_peer_acks $peer $rids
        mmfl_save_end r
        assert_morethan [status r mm_forkless_frame_waits] $waits
        for {set i 0} {$i < 8} {incr i} {assert_equal 10 [r hget fl:$i c]}
        assert_equal 0 [status r blocked_clients]
        $peer close
        mmfl_assert_rdb r $digest
    }

    test {MM forkless: a batch waits for all its keys and applies as a whole, one time} {
        r flushall
        mmfl_fill r 6
        set digest [mmfl_save_start r]
        set peer [mmfl_peer 0]
        set ts [mmfl_now]
        set batch [list MULTI 6]
        for {set i 0} {$i < 6} {incr i} {
            set op [mmfl_op fl:$i $ts HINCRBY c 7]
            lappend batch 9 $ts [llength $op] {*}$op
        }
        mmfl_send $peer [incr ::mmfl_rid] $ts {*}$batch
        mmfl_wait_blocked r
        set values {}
        while {[status r blocked_clients]} {
            set row [r eval {local t = {} for i, k in ipairs(KEYS) do t[i] = redis.call('hget', k, 'c') end return t} 6 fl:0 fl:1 fl:2 fl:3 fl:4 fl:5]
            if {$row ni $values} {lappend values $row}
        }
        mm_peer_acks $peer $::mmfl_rid
        foreach row $values {assert {$row eq {0 0 0 0 0 0} || $row eq {7 7 7 7 7 7}}}
        for {set i 0} {$i < 6} {incr i} {assert_equal 7 [r hget fl:$i c]}
        $peer close
        mmfl_save_end r
        mmfl_assert_rdb r $digest
    }

    test {MM forkless: a frame that waits when its link closes does not run, and the frame that comes again applies one time} {
        r flushall
        mmfl_fill r 6
        set digest [mmfl_save_start r]
        set peer [mmfl_peer 0]
        set frames {}
        for {set i 0} {$i < 6} {incr i} {
            set ts [mmfl_now]
            lappend frames [list [incr ::mmfl_rid] $ts [mmfl_op fl:$i $ts HINCRBY c 3]]
        }
        foreach f $frames {mmfl_send $peer [lindex $f 0] [lindex $f 1] {*}[lindex $f 2]}
        mmfl_wait_blocked r
        $peer close
        wait_for_condition 50 100 {[status r blocked_clients] == 0} else {fail "the closed link stays blocked"}
        assert_equal 1 [status r rdb_bgsave_in_progress]
        set peer [mmfl_peer 0]
        foreach f $frames {mmfl_send $peer [lindex $f 0] [lindex $f 1] {*}[lindex $f 2]}
        mm_peer_acks $peer [lmap f $frames {lindex $f 0}]
        for {set i 0} {$i < 6} {incr i} {assert_equal 3 [r hget fl:$i c]}
        $peer close
        mmfl_save_end r
        mmfl_assert_rdb r $digest
    }

    test {MM forkless: a frame that waits when the save is cancelled applies one time} {
        r flushall
        mmfl_fill r 8
        mmfl_save_start r
        set peer [mmfl_peer 0]
        set rids {}
        for {set i 0} {$i < 8} {incr i} {
            set ts [mmfl_now]
            lappend rids [incr ::mmfl_rid]
            mmfl_send $peer $::mmfl_rid $ts {*}[mmfl_op fl:$i $ts HINCRBY c 4]
        }
        mmfl_wait_blocked r
        assert_equal {Background saving cancelled} [r bgsave cancel]
        mm_peer_acks $peer $rids
        waitForBgsave r
        for {set i 0} {$i < 8} {incr i} {assert_equal 4 [r hget fl:$i c]}
        assert_equal 0 [status r blocked_clients]
        r config set rdb-key-save-delay 0
        $peer close
    }

    test {MM forkless: a frame on a replica link waits too} {
        r flushall
        mmfl_fill r 6
        set repl [attach_to_replication_stream]
        waitForBgsave r
        set waits [status r mm_forkless_frame_waits]
        set digest [mmfl_save_start r]
        fconfigure $repl -translation binary
        for {set i 0} {$i < 6} {incr i} {
            set ts [mmfl_now]
            puts -nonewline $repl [formatCommand rreplay $::mmfl_origin 9 [incr ::mmfl_rid] $ts {*}[mmfl_op fl:$i $ts HINCRBY c 6]]
        }
        flush $repl
        wait_for_condition 100 50 {
            [r hget fl:0 c] == 6 && [r hget fl:1 c] == 6 && [r hget fl:2 c] == 6 && [r hget fl:3 c] == 6 && [r hget fl:4 c] == 6 && [r hget fl:5 c] == 6
        } else {
            fail "the frames of the replica link did not apply"
        }
        assert_morethan [status r mm_forkless_frame_waits] $waits
        mmfl_save_end r
        close_replication_stream $repl
        mmfl_assert_rdb r $digest
    }

    test {MM forkless: a fold of the log of partial writes during a save waits for the key, and the RDB has the key} {
        r flushall
        for {set i 0} {$i < 4} {incr i} {
            r set st:$i [string repeat y 2000]
            for {set j 0} {$j < 40} {incr j} {r append st:$i z}
        }
        set waits [status r mm_forkless_claim_waits]
        set folds [status r mm_ops_folds]
        r debug mm-gc-pause 0
        set digest [mmfl_save_start r]
        r config set multi-master-ops-max-entries 10
        wait_for_condition 100 50 {[status r mm_ops_folds] >= $folds + 3} else {fail "no fold"}
        r config set multi-master-ops-max-entries 10000000
        r debug mm-gc-pause 1
        mmfl_save_end r
        assert_morethan [status r mm_forkless_claim_waits] $waits
        for {set i 0} {$i < 4} {incr i} {assert_equal 2040 [r strlen st:$i]}
        mmfl_assert_rdb r $digest
    }

    test {MM forkless: hash fields that expire during a save do not remove the key from the RDB} {
        r flushall
        r eval {for i = 1, 6000 do redis.call('hset', 'h:' .. i, 'c', 0, 't', 1) redis.call('hpexpire', 'h:' .. i, 1, 'fields', 1, 't') end} 0
        r config set mvcc-tombstone-max-age 1
        r config set rdb-key-save-delay 1000
        r bgsave
        assert_equal 1 [status r rdb_bgsave_in_progress]
        r debug mm-gc-pause 0
        set expired [status r expired_fields]
        wait_for_condition 100 50 {[status r expired_fields] > $expired + 100} else {fail "no field expired"}
        assert_equal 1 [status r rdb_bgsave_in_progress]
        mmfl_save_end r
        r debug mm-gc-pause 1
        r config set mvcc-tombstone-max-age 86400
        r debug reload nosave
        assert_equal 6000 [r dbsize]
    }

    test {MM forkless: a FLUSHALL of a peer stops the save} {
        r flushall
        populate 30000 small: 16
        r config set rdb-key-save-delay 1000
        r bgsave
        assert_equal 1 [status r rdb_bgsave_in_progress]
        set peer [mmfl_peer 0]
        mmfl_send $peer [incr ::mmfl_rid] [mmfl_now] FLUSHALL
        mm_peer_acks $peer $::mmfl_rid
        assert_equal 0 [r dbsize]
        wait_for_condition 20 50 {[status r rdb_bgsave_in_progress] == 0} else {fail "the save goes on"}
        r config set rdb-key-save-delay 0
        $peer close
        r set after 1
        r bgsave
        mmfl_save_end r
    }

    test {MM forkless: a late write during a save makes no record for a receiver that does not exist} {
        r flushall
        r set st [string repeat y 2000]
        mmfl_fill r 4
        set ts [mmfl_now]
        r append st new
        mmfl_save_start r
        set skipped [status r mm_ops_emits_skipped]
        set peer [mmfl_peer 0]
        mmfl_send $peer [incr ::mmfl_rid] $ts {*}[mmfl_op st $ts APPEND old]
        mm_peer_acks $peer $::mmfl_rid
        assert_equal oldnew [r getrange st -6 -1]
        assert_equal 1 [status r rdb_bgsave_in_progress]
        assert_morethan [status r mm_ops_emits_skipped] $skipped
        $peer close
        mmfl_save_end r
    }

    test {MM forkless: without DEBUG MM-FORKLESS the save of a multi-master node uses fork} {
        r debug mm-forkless 0
        r bgsave
        waitForBgsave r
        assert_equal fork [status r rdb_last_bgsave_type]
    }
}

start_server [list tags {"repl external:skip"} overrides $mmfl_options] {
start_server [list overrides $mmfl_options] {
    set A [srv -1 client]
    set B [srv 0 client]

    test {MM forkless: the primary link and the peer links that close while a frame waits lose no write and apply none two times} {
        $B debug mm-forkless 1
        mmfl_fill $A 8
        $B replicaof [srv -1 host] [srv -1 port]
        $A replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} &&
            [status $A rdb_bgsave_in_progress] == 0 && [status $B rdb_bgsave_in_progress] == 0 && [$B hget fl:7 c] eq {0}
        } else {
            fail "the nodes did not connect"
        }
        set digest [mmfl_save_start $B]
        set waits [status $B mm_forkless_frame_waits]
        for {set i 0} {$i < 16} {incr i} {$A hincrby fl:[expr {$i % 8}] c 1}
        mmfl_wait_blocked $B
        set full [status $A sync_full]
        $B client kill type primary
        foreach line [split [string trim [$B client list]] "\n"] {
            if {[regexp {^id=(\d+) .*cmd=rreplay} $line -> id]} {catch {$B client kill id $id}}
        }
        for {set i 0} {$i < 8} {incr i} {$A hincrby fl:$i c 1}
        wait_for_condition 200 100 {
            [status $B master_link_status] eq {up} && [$B hget fl:0 c] == 3 && [$B hget fl:7 c] == 3 && [$A debug digest] eq [$B debug digest]
        } else {
            fail "the nodes differ: [$A debug digest] [$B debug digest]"
        }
        for {set i 0} {$i < 8} {incr i} {assert_equal 3 [$B hget fl:$i c]}
        assert_morethan [status $B mm_forkless_frame_waits] $waits
        assert_equal $full [status $A sync_full]
        assert_equal PONG [$B ping]
        waitForBgsave $B
        $B config set rdb-key-save-delay 0
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} forkless-infrastructure-enabled yes forkless-policy prefer-forkless}} {
    set A [srv -1 client]
    set R [srv 0 client]

    test {MM forkless: a plain replica of a multi-master node applies frames during its forkless save} {
        mmfl_fill $A 8
        $R replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "no sync"}
        wait_for_ofs_sync $A $R
        set digest [mmfl_save_start $R]
        for {set i 0} {$i < 16} {incr i} {$A hincrby fl:[expr {$i % 8}] c 2}
        mmfl_wait_blocked $R
        mmfl_save_end $R
        wait_for_ofs_sync $A $R
        for {set i 0} {$i < 8} {incr i} {assert_equal 4 [$R hget fl:$i c]}
        assert_equal [$A debug digest] [$R debug digest]
        $R replicaof no one
        $R debug reload nosave
        assert_equal $digest [$R debug digest]
    }
}
}
