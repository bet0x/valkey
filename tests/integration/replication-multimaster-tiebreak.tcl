# Multi-master tie-break (005 Q-02): the higher clock wins. With equal clocks, the higher tie-break (<origin>:<replay-id>)
# wins, in each order of the frames. Without clocks (clock 0 against clock 0) the incoming write wins. The tie-break
# stays after a restart from the RDB and from the AOF, so a node does not change its value after a restart.

set ::mm_tb_a [string repeat 1 40]
set ::mm_tb_b [string repeat 2 40]

proc mm_tb_peer {} {
    set p [valkey [srv 0 host] [srv 0 port] 0 $::tls]
    $p select 9
    assert_equal OK [$p replconf capa rreplay-peer]
    assert_equal OK [$p replconf uuid [string repeat 9 40]]
    return $p
}

proc mm_tb_frame {p origin id ts key value} {
    if {$ts eq {}} {
        mm_peer_rreplay $p $origin 9 $id set $key $value
    } else {
        mm_peer_rreplay $p $origin 9 $id $ts set $key $value
    }
}

foreach persist {rdb aof} {
    set overrides [list active-replica yes multi-master yes replica-read-only no]
    if {$persist eq "aof"} {
        lappend overrides appendonly yes appendfsync always save {}
    } else {
        lappend overrides appendonly no save {}
    }
    start_server [list tags {"repl external:skip"} overrides $overrides] {
        set p [mm_tb_peer]
        set id 100

        test "MM tie-break ($persist): with equal clocks the higher tie-break wins, in each order" {
            mm_tb_frame $p $::mm_tb_a [incr id] 5000 "tb:$persist:ab" fromA
            mm_tb_frame $p $::mm_tb_b [incr id] 5000 "tb:$persist:ab" fromB
            mm_tb_frame $p $::mm_tb_b [incr id] 5000 "tb:$persist:ba" fromB
            mm_tb_frame $p $::mm_tb_a [incr id] 5000 "tb:$persist:ba" fromA
            assert_equal fromB [r get "tb:$persist:ab"]
            assert_equal fromB [r get "tb:$persist:ba"]
        }

        test "MM tie-break ($persist): a higher clock wins against a higher tie-break" {
            mm_tb_frame $p $::mm_tb_a [incr id] 6001 "tb:$persist:clock1" fromA
            mm_tb_frame $p $::mm_tb_b [incr id] 6000 "tb:$persist:clock1" fromB
            mm_tb_frame $p $::mm_tb_b [incr id] 6000 "tb:$persist:clock2" fromB
            mm_tb_frame $p $::mm_tb_a [incr id] 6001 "tb:$persist:clock2" fromA
            assert_equal fromA [r get "tb:$persist:clock1"]
            assert_equal fromA [r get "tb:$persist:clock2"]
        }

        test "MM tie-break ($persist): without clocks the incoming write wins" {
            mm_tb_frame $p $::mm_tb_b [incr id] {} "tb:$persist:noclock" fromB
            mm_tb_frame $p $::mm_tb_a [incr id] {} "tb:$persist:noclock" fromA
            assert_equal fromA [r get "tb:$persist:noclock"]
            mm_tb_frame $p $::mm_tb_b [incr id] {} "tb:$persist:noclock" fromB
            assert_equal fromB [r get "tb:$persist:noclock"]
        }

        # The key clock table keeps "<origin>:<replay-id>" as an origin index and a number, and a replay id that is too
        # large for it as a string (4503599627370496 is 2^52). The order is the order of the strings, also between both.
        test "MM tie-break ($persist): the replay IDs of one origin have the order of strings, also after a restart" {
            set o [string repeat 4 40]
            set cases {10 9 9  3 20 3  4503599627370495 4503599627370496 4503599627370496
                       4503599627370497 45035996273704971 45035996273704971  5503599627370497 6 6  7 6503599627370497 7}
            set n 0
            foreach {first second wins} $cases {
                mm_tb_frame $p $o $first 8000 "tb:$persist:id[incr n]" $first
                mm_tb_frame $p $o $second 8000 "tb:$persist:id$n" $second
                assert_equal $wins [r get "tb:$persist:id$n"]
            }
            assert_equal OK [r debug mm-digest-check]
            set digest [status r mm_digest]
            $p close
            if {$persist eq "rdb"} {
                r save
            }
            restart_server 0 true false
            assert_equal $digest [status r mm_digest]
            assert_equal OK [r debug mm-digest-check]
            set p [mm_tb_peer]
            set n 0
            foreach {first second wins} $cases {
                incr n
                foreach old [list $first $second] {
                    mm_peer_rreplay $p $o 9 $old 8000 set "tb:$persist:id$n" again
                }
                assert_equal $wins [r get "tb:$persist:id$n"]
            }
        }

        test "MM tie-break ($persist): the tie-break stays after a restart" {
            mm_tb_frame $p $::mm_tb_b [incr id] 7000 "tb:$persist:restart" fromB
            assert_equal fromB [r get "tb:$persist:restart"]
            $p close
            if {$persist eq "rdb"} {
                r save
            }
            restart_server 0 true false
            set p [mm_tb_peer]
            assert_equal fromB [r get "tb:$persist:restart"]
            mm_tb_frame $p $::mm_tb_a [incr id] 7000 "tb:$persist:restart" fromA
            assert_equal fromB [r get "tb:$persist:restart"]
            mm_tb_frame $p $::mm_tb_a [incr id] 5000 "tb:$persist:ab" fromA2
            assert_equal fromB [r get "tb:$persist:ab"]
            $p close
        }
    }
}

# Send RREPLAY frames on a new peer link to the node {host port}, with the origin origin and the replay IDs from rid.
# A frame is {ts CMD args}. Return the last replay ID.
proc mm_tb_send {node origin rid frames} {
    set peer [valkey {*}$node]
    $peer select 9
    assert_equal OK [$peer replconf capa rreplay-peer]
    foreach f $frames {
        mm_peer_rreplay $peer $origin 9 [incr rid] {*}$f
    }
    $peer close
    return $rid
}

# A full sync with merge uses the tie-break as the frames do: a write on A and a write on B with the same clock give,
# after a merge in each direction, the value of the higher tie-break on both nodes, as replication without the link
# down does. The cases: SET against DEL of a string (the peer tombstone with the same clock as the local key, in each
# order of the tie-breaks), HSET against HDEL of a field and of the last field, and a list that A restored at the clock
# of the DEL of B and then pushed to (the base clock of the list against the peer tombstone: the restored element goes).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set an [list [srv -1 host] [srv -1 port]]
    set B [srv 0 client]
    set bn [list [srv 0 host] [srv 0 port]]

    test {MM tie-break: a merge in each direction gives the higher tie-break of equal clocks on both nodes} {
        foreach n [list $A $B] { $n debug mm-gc-pause 1 }
        set lo $::mm_tb_a
        set hi $::mm_tb_b
        set base 3333333333333333333333333333333333333333
        set t [expr {[clock microseconds] + 70000000}]
        set t0 [expr {$t - 1000}]
        $A rpush tb:tmp a
        set payload [$A dump tb:tmp]
        $A del tb:tmp
        set init [list "$t0 SET s:lo old" "$t0 SET s:hi old" "$t0 HSET h:lo f old g keep" "$t0 HSET h:hi f old g keep" \
                       "$t0 HSET h:last f old" "$t0 SET l:lo old"]
        foreach n [list $an $bn] { mm_tb_send $n $base 100 $init }
        mm_tb_send $an $lo 200 [list "$t SET s:lo new" "$t HSET h:lo f new" "$t HSET h:last f new" \
                                     [list $t MVCCRESTORE l:lo 0 $payload $t REPLACE]]
        mm_tb_send $an $hi 200 [list "$t SET s:hi new" "$t HSET h:hi f new"]
        assert_equal 2 [$A rpush l:lo y]
        mm_tb_send $bn $hi 300 [list "$t DEL s:lo" "$t HDEL h:lo f" "$t HDEL h:last f" "$t DEL l:lo"]
        mm_tb_send $bn $lo 300 [list "$t DEL s:hi" "$t HDEL h:hi f"]

        $A replicaof add {*}$bn
        wait_for_condition 500 20 {
            [status $A master_link_status] eq {up} && [status $A mm_merge_in_progress] == 0 && [status $A mm_merge_last_ms] ne {}
        } else {
            fail "A did not merge the RDB of B"
        }
        $B replicaof add {*}$an
        wait_for_condition 500 20 {
            [status $B master_link_status] eq {up} && [status $B mm_merge_in_progress] == 0 && [status $B mm_merge_last_ms] ne {}
        } else {
            fail "B did not merge the RDB of A"
        }
        foreach n [list $A $B] {
            assert_equal {0 new} [list [$n exists s:lo] [$n get s:hi]]
            assert_equal {{} keep new keep} [concat [$n hmget h:lo f g] [$n hmget h:hi f g]]
            assert_equal 0 [$n exists h:last]
            assert_equal {y} [$n lrange l:lo 0 -1]
        }
        wait_for_digest_match [list $A $B]
        wait_for_condition 100 100 {[status $A mm_digest] eq [status $B mm_digest]} else {
            fail "A and B have different digests"
        }
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
    }
}
}
