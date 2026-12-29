# Modules on multi-master nodes (tests/modules/mm_module.c, tests/modules/block_keyspace_notification.c):
# - a write command of a module without keys (module state, for example FT.CREATE of valkey-search) goes to the peers
# - a write of a peer is a replicated write for a module (VALKEYMODULE_CTX_FLAGS_REPLICATED), and a module cannot block
#   the client that applies it
# - the load of a full sync with merge has VALKEYMODULE_CTX_FLAGS_MERGE_LOADING, a load of the own RDB does not
# - a flush of a peer fires a "del" for each key that it removes, and the FLUSHDB events only for a database that it
#   makes empty
# - a flush with a clock (of a peer or of this node) fires the MULTIMASTER_FLUSH events with its database and clock, so
#   that a module can apply the flush to state that is not in keys (for example the index definitions of valkey-search)
# - ValkeyModule_MultiMasterWriteClock() gives a module the write clock and the origin ID of the node, for the state of
#   the module that it orders with last-write-wins (for example the index definitions of valkey-search)
# - each key that a full sync with merge changes fires one keyspace notification with VALKEYMODULE_CTX_FLAGS_MERGING,
#   and a key that it does not change fires none

set mm_mod_module [file normalize tests/modules/mm_module.so]
set mm_mod_block_module [file normalize tests/modules/block_keyspace_notification.so]
set mm_mod_overrides [list save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 \
                          loadmodule $mm_mod_module]

start_server [list tags {"repl modules external:skip"} overrides $mm_mod_overrides] {
start_server [list overrides $mm_mod_overrides] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set nodeA_port [srv -1 port]
    set host [srv 0 host]

    test {MM modules: the full sync with merge of a new upstream has the MERGE_LOADING flag, a load of the own RDB not} {
        $nodeA set mm:mod:a 1
        $nodeB mmmod.reset
        $nodeB replicaof add $host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [$nodeB get mm:mod:a] eq {1}
        } else {
            fail "nodeB did not sync from nodeA"
        }
        assert_equal {repl_start:1 ended:1} [$nodeB mmmod.loads]
        $nodeB mmmod.reset
        $nodeB debug reload
        assert_equal {rdb_start:0 ended:0} [$nodeB mmmod.loads]
    }

    test {MM modules: a write command of a module without keys goes to the peers} {
        $nodeB replicaof add $host $nodeA_port
        $nodeA replicaof add $host [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        assert_equal OK [$nodeA mmmod.set fromA]
        wait_for_condition 100 50 {
            [$nodeB mmmod.get] eq {fromA}
        } else {
            fail "the keyless module write of nodeA did not reach nodeB: [$nodeB mmmod.get]"
        }
        assert_equal OK [$nodeB mmmod.set fromB]
        wait_for_condition 100 50 {
            [$nodeA mmmod.get] eq {fromB}
        } else {
            fail "the keyless module write of nodeB did not reach nodeA: [$nodeA mmmod.get]"
        }
    }

    test {MM modules: a write of a peer is a replicated write in a keyspace notification of a module} {
        $nodeB mmmod.reset
        $nodeA set mm:mod:peer v
        wait_for_condition 100 50 {
            [$nodeB get mm:mod:peer] eq {v}
        } else {
            fail "the write of nodeA did not reach nodeB"
        }
        lassign [$nodeB mmmod.notified] notified replicated
        assert_morethan $notified 0
        assert_equal $notified $replicated
        $nodeB set mm:mod:local v
        lassign [$nodeB mmmod.notified] notified2 replicated2
        assert_equal [expr {$notified + 1}] $notified2
        assert_equal $replicated $replicated2
    }
}
}

start_server [list tags {"repl modules external:skip"} overrides $mm_mod_overrides] {
start_server [list overrides [concat $mm_mod_overrides [list loadmodule $mm_mod_block_module]]] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set host [srv 0 host]

    test {MM modules: a module that blocks the client in a keyspace notification does not block a write of a peer} {
        $nodeA replicaof add $host [srv 0 port]
        $nodeB replicaof add $host [srv -1 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        $nodeB b_keyspace.clear
        $nodeA hset mm:mod:h f v
        wait_for_condition 100 50 {
            [$nodeB hget mm:mod:h f] eq {v}
        } else {
            fail "the write of nodeA did not reach nodeB"
        }
        wait_for_condition 50 100 {
            [$nodeB b_keyspace.events] eq {{event hset key mm:mod:h}}
        } else {
            fail "nodeB did not log the event: [$nodeB b_keyspace.events]"
        }
        assert_equal 0 [s blocked_clients]
        verify_log_message 0 "*Failed to block for event hset on mm:mod:h*" 0
        $nodeA set mm:mod:after v
        wait_for_condition 100 50 {
            [$nodeB get mm:mod:after] eq {v}
        } else {
            fail "nodeB does not apply the frames of nodeA after the event"
        }
    }
}
}

# A flush of a peer removes only the keys that are not newer than its clock. Each removed key fires a "del" (modules and
# keyspace subscribers); the FLUSHDB start and end events fire only for a database that the flush makes empty.
start_server [list tags {"repl modules external:skip"} overrides $mm_mod_overrides] {
    test {MM modules: a FLUSHALL of a peer fires a del for each key it removes and the FLUSHDB events for a database it makes empty} {
        set peer [valkey_client]
        assert_equal OK [$peer replconf capa rreplay-peer]
        set origin 3333333333333333333333333333333333333333
        set now [clock microseconds]
        set old [expr {$now - 2000000}]
        mm_peer_rreplay $peer $origin 9 1 $old SET mm:fl:old1 v
        mm_peer_rreplay $peer $origin 9 2 $old SET mm:fl:old2 v
        mm_peer_rreplay $peer $origin 10 3 $old SET mm:fl:old3 v
        r select 9
        r set mm:fl:new v
        r config set notify-keyspace-events Eg
        set sub [valkey_deferring_client]
        $sub psubscribe __keyevent@*__:del
        $sub read
        r mmmod.reset

        mm_peer_rreplay $peer $origin 9 4 [expr {$now - 1000000}] FLUSHALL
        assert_equal v [r get mm:fl:new]
        assert_equal 1 [r dbsize]
        r select 10
        assert_equal 0 [r dbsize]
        r select 9
        set events [lsearch -all -inline -not -glob [r mmmod.events] mmflush*]
        assert_equal {del:9:mm:fl:old1 del:9:mm:fl:old2} [lsort [lrange $events 0 1]]
        assert_equal {flushdb_start:10 del:10:mm:fl:old3 flushdb_end:10} [lrange $events 2 end]

        r set mm:fl:marker v
        r del mm:fl:marker
        set got {}
        for {set i 0} {$i < 4} {incr i} {
            lassign [$sub read] kind pattern channel key
            lappend got "$channel $key"
        }
        assert_equal [list {__keyevent@10__:del mm:fl:old3} {__keyevent@9__:del mm:fl:marker} \
                          {__keyevent@9__:del mm:fl:old1} {__keyevent@9__:del mm:fl:old2}] [lsort $got]
        assert_equal {__keyevent@9__:del mm:fl:marker} [lindex $got end]
        $sub close
        $peer close
    }
}

# Each flush with a clock fires the MULTIMASTER_FLUSH start and end events with its database and clock: a flush of a
# peer (start before its deletes and FLUSHDB events), and a flush of this node (after its FLUSHDB events, with a new
# clock of the node). Not on a node without multi-master.
start_server [list tags {"repl modules external:skip"} overrides $mm_mod_overrides] {
    test {MM modules: a flush with a clock fires the MULTIMASTER_FLUSH events with its database and clock} {
        set peer [valkey_client]
        assert_equal OK [$peer replconf capa rreplay-peer]
        set origin 5555555555555555555555555555555555555555
        set now [clock microseconds]
        set t1 [expr {$now - 3000000}]
        set t2 [expr {$now - 2000000}]
        mm_peer_rreplay $peer $origin 9 1 [expr {$now - 4000000}] SET mm:mf:a v
        r select 9
        r mmmod.reset
        mm_peer_rreplay $peer $origin 9 2 $t1 FLUSHDB
        assert_equal [list mmflush_start:9:0:$t1 flushdb_start:9 del:9:mm:mf:a flushdb_end:9 mmflush_end:9:0:$t1] [r mmmod.events]
        r mmmod.reset
        mm_peer_rreplay $peer $origin 9 3 $t2 FLUSHALL
        assert_equal [list mmflush_start:-1:0:$t2 mmflush_end:-1:0:$t2] [r mmmod.events]
        r set mm:mf:b v
        r mmmod.reset
        r flushall
        set events [r mmmod.events]
        assert_equal {flushdb_start:-1 flushdb_end:-1} [lrange $events 0 1]
        assert_equal 4 [llength $events]
        lassign [split [lindex $events 2] :] name db local c
        assert_equal {mmflush_start -1 1} [list $name $db $local]
        assert_morethan $c $t2
        assert_equal mmflush_end:-1:1:$c [lindex $events 3]
        $peer close
    }
}

# The write clock of a module write: a new clock of the HLC of the node (higher than each clock that the node made or got
# from a peer) and the origin ID of the node. Not on a node without multi-master.
start_server [list tags {"repl modules external:skip"} overrides $mm_mod_overrides] {
    test {MM modules: the multi-master write clock of a module is a new HLC clock of the node with its origin ID} {
        lassign [r mmmod.clock] c1 o1
        lassign [r mmmod.clock] c2 o2
        assert_morethan $c2 $c1
        assert_equal [getInfoProperty [r info multimaster] mm_origin_id] $o1
        assert_equal $o1 $o2
        set peer [valkey_client]
        assert_equal OK [$peer replconf capa rreplay-peer]
        set ahead [expr {[clock microseconds] + 30000000}]
        mm_peer_rreplay $peer 4444444444444444444444444444444444444444 9 1 $ahead SET mm:clock:k v
        assert_equal v [r get mm:clock:k]
        lassign [r mmmod.clock] c3 o3
        assert_morethan $c3 $ahead
        $peer close
    }
}

start_server [list tags {"repl modules external:skip"} overrides [list loadmodule $mm_mod_module]] {
    test {MM modules: a node without multi-master has no multi-master write clock} {
        assert_error {*no multi-master write clock*} {r mmmod.clock}
    }

    test {MM modules: a FLUSHALL on a node without multi-master fires no MULTIMASTER_FLUSH event} {
        r set mm:mf:c v
        r mmmod.reset
        r flushall
        assert_equal {flushdb_start:-1 flushdb_end:-1} [r mmmod.events]
    }
}

# Each key that a full sync with merge changes fires one keyspace notification with the MERGING context flag, after the
# end event of the load: "restore" for a key that the peer added or replaced or whose elements changed, "del" for a key
# that a tombstone of the peer removed, "expire" for a key of which only the TTL changed. An element merge also fires the
# events of its commands. A key that the merge does not change fires none. So a module can keep its state
# for the keys over a merge (valkey-search keeps its indexes and updates only these keys).
start_server [list tags {"repl modules external:skip"} overrides $mm_mod_overrides] {
start_server [list overrides $mm_mod_overrides] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]

    test {MM modules: a full sync with merge fires one keyspace notification with the MERGING flag for each key it changes} {
        assert_equal 1 [$nodeB mmmod.flagsall]
        $nodeB replicaof $nodeA_host $nodeA_port
        $nodeA set mm:mrg:same s
        $nodeA hset mm:mrg:hsame f v
        $nodeA set mm:mrg:repl old
        $nodeA set mm:mrg:del d
        $nodeA set mm:mrg:ttl t
        $nodeA hset mm:mrg:h f1 v1
        $nodeA sadd mm:mrg:s m0 m1
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [$nodeB sismember mm:mrg:s m1] == 1
        } else {
            fail "nodeB did not sync from nodeA"
        }
        $nodeB replicaof no one
        $nodeA set mm:mrg:repl new
        $nodeA del mm:mrg:del
        $nodeA set mm:mrg:new n
        $nodeA expire mm:mrg:ttl 1000
        $nodeA hset mm:mrg:h f2 v2
        $nodeA srem mm:mrg:s m1
        $nodeA sadd mm:mrg:s m2
        $nodeB set mm:mrg:bonly b
        $nodeB mmmod.reset

        $nodeA debug change-repl-id
        $nodeB replicaof $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [$nodeB get mm:mrg:new] eq {n}
        } else {
            fail "nodeB did not merge from nodeA"
        }
        assert_equal new [$nodeB get mm:mrg:repl]
        assert_equal 0 [$nodeB exists mm:mrg:del]
        assert_equal {f1 v1 f2 v2} [lsort -stride 2 [$nodeB hgetall mm:mrg:h]]
        assert_equal {m0 m2} [lsort [$nodeB smembers mm:mrg:s]]
        assert_equal b [$nodeB get mm:mrg:bonly]
        assert_range [$nodeB ttl mm:mrg:ttl] 900 1000
        assert_equal {repl_start:1 ended:1} [$nodeB mmmod.loads]

        set events [lsearch -all -inline -glob [$nodeB mmmod.keyevents] *:mm:mrg:*]
        assert_equal [list del:9:mm:mrg:del:1 expire:9:mm:mrg:ttl:1 hset:9:mm:mrg:h:1 restore:9:mm:mrg:h:1 \
                          restore:9:mm:mrg:new:1 restore:9:mm:mrg:repl:1 restore:9:mm:mrg:s:1 sadd:9:mm:mrg:s:1 \
                          srem:9:mm:mrg:s:1] [lsort $events]
        $nodeB replicaof no one
    }
}
}

# A full sync with merge serves a module command with complete key specs (or a getkeys callback that finds keys) by its
# keys, with the rule of a native command; a module command without key specs waits for the end of the merge. A key
# that such a command uses out of its key specs and that the merge holds counts in mm_merge_module_held_keys.
start_server [list tags {"repl modules external:skip"} overrides $mm_mod_overrides] {
start_server [list overrides $mm_mod_overrides] {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]
    set B_host [srv 0 host]
    set B_port [srv 0 port]

    test {MM modules: a full sync with merge serves a module command with complete key specs by its keys, as a native command} {
        set n 4000
        set c [valkey_deferring_client]
        for {set i 0} {$i < $n} {incr i} { $c set mmk:s:$i b }
        $c hset mmk:h f b
        for {set i 0} {$i <= $n} {incr i} { $c read }
        $c close
        after 5
        set c [valkey_deferring_client -1]
        for {set i 0} {$i < $n} {incr i} {
            $c set mmk:s:$i a
            $c set mmk:x:$i a
        }
        $c hset mmk:h f a
        for {set i 0} {$i <= 2 * $n} {incr i} { $c read }
        $c close

        $A replicaof add $B_host $B_port
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [getInfoProperty [$A info multimaster] mm_merge_in_progress] == 0
        } else {
            fail "A did not connect to B"
        }
        set held [status $B mm_merge_held_commands]
        set used [status $B mm_merge_module_held_keys]
        $B config set key-load-delay 300
        $B config set loading-process-events-interval-bytes 1024
        $B debug mm-merge-load-delay 1500
        $B replicaof add $A_host $A_port
        wait_for_condition 500 10 {
            [status $B loading] == 1
        } else {
            fail "B did not start the load of the merge"
        }

        # The AUX fields load: a read with complete key specs runs at once and sees the old value. The local hash that
        # it opens out of its key specs with the write mode is on hold for writes, so it counts.
        assert_equal b [$B mmmod.keyopenw mmk:s:0 mmk:h]
        assert_equal 1 [getInfoProperty [$B info multimaster] mm_merge_in_progress]
        assert_equal [expr {$used + 1}] [status $B mm_merge_module_held_keys]

        # A module command without key specs, and a command of a getkeys callback that finds no key, wait.
        set g1 [valkey_deferring_client]
        set g2 [valkey_deferring_client]
        $g1 mmmod.get
        $g2 mmmod.getkeysget
        wait_for_condition 100 10 {
            [status $B mm_merge_held_commands] >= $held + 2
        } else {
            fail "the module commands without keys did not wait for the merge"
        }

        # The writes wait for the AUX fields, then run between the steps of the merge of the keys. The reads of a key
        # that the client does not write see the same value as GET: the old or the merged value.
        set keys {}
        for {set i 0} {$i < $n} {incr i 100} { lappend keys $i }
        set w [valkey_deferring_client]
        foreach k $keys { $w mmmod.keyset mmk:s:$k c$k }
        set errors {}
        foreach k $keys {
            if {[catch {$w read} e]} { lappend errors $e } elseif {$e ne {OK}} { lappend errors $e }
        }
        set r [valkey_deferring_client]
        foreach k $keys {
            set k1 mmk:s:[expr {$k + 1}]
            $r mmmod.keyget $k1
            $r get $k1
            $r mmmod.getkeysget $k1
        }
        set reads {}
        foreach k $keys {
            set v [list [$r read] [$r read] [$r read]]
            if {[lsort -unique $v] ni {a b}} { lappend errors "mmk:s:[expr {$k + 1}] $v" }
        }
        set in_merge [getInfoProperty [$B info multimaster] mm_merge_in_progress]
        $w close
        $r close
        assert_equal {} $errors
        assert_equal 1 $in_merge

        wait_for_condition 600 100 {
            [status $B master_link_status] eq {up} && [getInfoProperty [$B info multimaster] mm_merge_in_progress] == 0
        } else {
            fail "the merge did not end"
        }
        assert_equal {} [$g1 read]
        assert_equal {(nil)} [$g2 read]
        $g1 close
        $g2 close
        $B config set key-load-delay 0
        $B config set loading-process-events-interval-bytes 2097152
        $B debug mm-merge-load-delay 0
        wait_for_condition 100 100 {
            [$A debug digest] eq [$B debug digest] && [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "the nodes differ after the merge"
        }
        foreach node [list $A $B] {
            foreach k $keys {
                assert_equal c$k [$node get mmk:s:$k]
                assert_equal a [$node get mmk:s:[expr {$k + 1}]]
                assert_equal a [$node get mmk:x:$k]
            }
            assert_equal a [$node hget mmk:h f]
        }
        assert_equal [expr {$used + 1}] [status $B mm_merge_module_held_keys]
    }
}
}

# A module command with the allow-loading flag runs while a full sync with merge loads the RDB of the primary from disk.
# If it moves the node to another primary or makes it a primary (here REPLICAOF NO ONE), the sync is cancelled: at the end
# of the load the merged data stays as after a failed merge, and the node does not finish the cancelled sync.
start_server [list tags {"repl modules external:skip"} overrides $mm_mod_overrides] {
start_server [list overrides [concat $mm_mod_overrides [list repl-diskless-load disabled]]] {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM modules: a sync that a module command cancels during the merge of its RDB from disk is not finished} {
        set n 4000
        set c [valkey_deferring_client -1]
        for {set i 0} {$i < $n} {incr i} { $c set mmc:s:$i a }
        for {set i 0} {$i < $n} {incr i} { $c read }
        $c close
        $B set mmc:local b
        $B config set key-load-delay 300
        $B config set loading-process-events-interval-bytes 1024
        $B replicaof $A_host $A_port
        wait_for_condition 500 10 {
            [status $B loading] == 1
        } else {
            fail "B did not start the load of the merge"
        }
        assert_equal OK [$B mmmod.callloading replicaof no one]
        wait_for_condition 500 20 {
            [status $B loading] == 0
        } else {
            fail "the load did not end"
        }
        $B config set key-load-delay 0
        assert_equal PONG [$B ping]
        verify_log_message 0 "*Sync was cancelled while merging the DB*" 0
        assert_equal master [status $B role]
        assert_equal {} [$B client list type master]
        assert_equal [expr {$n + 1}] [$B dbsize]
        assert_equal b [$B get mmc:local]
        $B set mmc:after c
        assert_equal c [$B get mmc:after]
    }
}
}

# The same cancel in the other parts of a sync with merge: the load from the socket when all bytes of the RDB are in the
# read buffer (the load then succeeds), the merge steps after the load and the steps before it. The node keeps its data,
# also the partial writes (APPEND) that the merge takes out of the keys at its start, and does not finish the sync. With
# another upstream left (switch) it does a new sync from that one.
foreach {load when switch} {
    flush-before-load load 0
    flush-before-load load 1
    flush-before-load after 0
    disabled after 0
    disabled after 1
    flush-before-load before 0
    disabled before 0
} {
start_server [list tags {"repl modules external:skip"} overrides $mm_mod_overrides] {
start_server [list overrides $mm_mod_overrides] {
start_server [list overrides [concat $mm_mod_overrides [list repl-diskless-load $load]]] {
    set C [srv -2 client]
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test "MM modules: a sync that a module command cancels is not finished and the node keeps its data (repl-diskless-load $load, $when the load, switch $switch)" {
        set n 60
        set local 200
        for {set i 0} {$i < $n} {incr i} {
            $A set mmc:s:$i a
            $A append mmc:a:$i a
        }
        for {set i 0} {$i < $local} {incr i} { $B append mmc:l:$i b }
        $C set mmc:c c
        if {$when eq "load"} {
            $B config set key-load-delay 5000
            $B config set loading-process-events-interval-bytes 1024
        } else {
            $B config set multi-master-merge-step-delay 2000000
        }
        $B replicaof $A_host $A_port
        if {$switch} { $B replicaof add [srv -2 host] [srv -2 port] }
        set loads [dict get {load repl_start:1 after {repl_start:1 ended:1} before {}} $when]
        wait_for_condition 2000 5 {
            [status $B loading] == 1 && [$B mmmod.callloading mmmod.loads] eq $loads
        } else {
            fail "B is not in the step of the sync: [$B mmmod.callloading mmmod.loads]"
        }
        if {$when eq "load"} { after 100 }
        if {$switch} {
            assert_equal OK [$B mmmod.callloading replicaof remove $A_host $A_port]
        } else {
            assert_equal OK [$B mmmod.callloading replicaof no one]
        }
        $B config set key-load-delay 0
        $B config set multi-master-merge-step-delay 0
        wait_for_condition 500 20 {
            [status $B loading] == 0
        } else {
            fail "the load did not end"
        }
        assert_equal PONG [$B ping]
        if {$switch} {
            wait_for_condition 100 100 {
                [status $B master_link_status] eq {up} && [status $B master_port] == [srv -2 port] && [$B get mmc:c] eq {c}
            } else {
                fail "B did not sync from C"
            }
        } else {
            assert_equal master [status $B role]
            assert_equal {} [$B client list type master]
        }
        for {set i 0} {$i < $local} {incr i} { assert_equal b [$B get mmc:l:$i] }
        assert_equal [expr {$when eq "before" ? 0 : $n}] [llength [$B keys mmc:s:*]]
        assert_equal [expr {$when eq "before" ? 0 : $n}] [llength [$B keys mmc:a:*]]
        $B set mmc:after c
        assert_equal c [$B get mmc:after]
    }
}
}
}
}
