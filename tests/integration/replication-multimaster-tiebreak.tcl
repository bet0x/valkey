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
