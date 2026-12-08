set mm_fn_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}

proc mm_fn_lib {name body} {
    return "#!lua name=$name\nserver.register_function{function_name='${name}_f', callback=function(keys, args) return '$body' end, flags={'no-writes'}}"
}

foreach load {disabled swapdb} {
    start_server [list tags {"repl external:skip"} overrides $mm_fn_overrides] {
    start_server [list overrides $mm_fn_overrides] {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set nodeB_host [srv 0 host]
        set nodeB_port [srv 0 port]

        test "MM functions: a full sync with merge keeps the local library of the same name and adds the new libraries of the peer (repl-diskless-load $load)" {
            $nodeA config set repl-diskless-load $load
            $nodeA function load [mm_fn_lib shared fromA]
            $nodeA function load [mm_fn_lib onlya a]
            $nodeB function load [mm_fn_lib shared fromB]
            $nodeB function load [mm_fn_lib onlyb b]
            $nodeA set mm:fn:a a
            $nodeB set mm:fn:b b

            set full_before [status $nodeB sync_full]
            $nodeA replicaof $nodeB_host $nodeB_port
            wait_for_condition 100 100 {
                [status $nodeA master_link_status] eq {up}
            } else {
                fail "nodeA did not finish the full sync with merge"
            }
            assert_equal [expr {$full_before + 1}] [status $nodeB sync_full]
            assert_equal fromA [$nodeA fcall shared_f 0]
            assert_equal a [$nodeA fcall onlya_f 0]
            assert_equal b [$nodeA fcall onlyb_f 0]
            assert_equal a [$nodeA get mm:fn:a]
            assert_equal b [$nodeA get mm:fn:b]
            assert_equal fromB [$nodeB fcall shared_f 0]
            verify_log_message -1 "*PRIMARY <-> REPLICA sync: Finished with success*" 0
            assert_equal 0 [count_log_message -1 "Failed trying to"]
        }
    }
    }
}

start_server [list tags {"repl external:skip"} overrides $mm_fn_overrides] {
start_server [list overrides $mm_fn_overrides] {
start_server {overrides {save {}}} {
    set nodeA [srv -2 client]
    set nodeA_host [srv -2 host]
    set nodeA_port [srv -2 port]
    set nodeB [srv -1 client]
    set nodeB_host [srv -1 host]
    set nodeB_port [srv -1 port]
    set plain [srv 0 client]

    test {MM functions: setup of two nodes, each the primary of the other, and a plain read replica of A} {
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeB replicaof add $nodeA_host $nodeA_port
        $plain replicaof $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [status $plain master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
    }

    test {MM functions: FUNCTION LOAD, DELETE, FLUSH and RESTORE stay on the node, without a warning, and go to its plain replicas} {
        $nodeA function load [mm_fn_lib liba a]
        $nodeA function load [mm_fn_lib libdel d]
        $nodeA function delete libdel
        set dump [$nodeA function dump]
        $nodeA function restore $dump replace
        $nodeA set mm:fn:sync 1
        wait_for_condition 100 50 {
            [$nodeB get mm:fn:sync] eq {1} && [$plain get mm:fn:sync] eq {1}
        } else {
            fail "the write after the function commands did not replicate"
        }
        assert_equal {} [$nodeB function list]
        assert_equal a [$plain fcall_ro liba_f 0]
        assert_equal 1 [llength [$plain function list]]
        assert_equal 0 [count_log_message -2 "Skipping upstream RREPLAY forwarding"]

        $nodeB function load [mm_fn_lib libb b]
        $nodeB set mm:fn:sync 2
        wait_for_condition 100 50 {
            [$nodeA get mm:fn:sync] eq {2} && [$plain get mm:fn:sync] eq {2}
        } else {
            fail "the write of B did not replicate"
        }
        assert_equal 1 [llength [$nodeA function list]]
        assert_equal 1 [llength [$plain function list]]

        $nodeA function flush
        $nodeA set mm:fn:sync 3
        wait_for_condition 100 50 {
            [$plain get mm:fn:sync] eq {3}
        } else {
            fail "the write after FUNCTION FLUSH did not replicate"
        }
        assert_equal {} [$plain function list]
        assert_equal 1 [llength [$nodeB function list]]
        assert_equal 0 [count_log_message -1 "Skipping upstream RREPLAY forwarding"]
    }

    test {MM functions: FCALL on a node replicates its effects to the peer, which does not have the library} {
        $nodeA function load [mm_fn_lib liba2 x]
        $nodeA function load replace "#!lua name=liba2\nserver.register_function('liba2_set', function(keys, args) return server.call('set', keys\[1\], args\[1\]) end)"
        $nodeA fcall liba2_set 1 mm:fn:fcall v1
        wait_for_condition 100 50 {
            [$nodeB get mm:fn:fcall] eq {v1}
        } else {
            fail "the effect of FCALL did not replicate"
        }
        assert_error {*Function not found*} {$nodeB fcall liba2_set 1 mm:fn:fcall v2}
    }

    test {MM functions: a transaction, a script and FUNCTION LOAD in MULTI log no skipped command} {
        $nodeA multi
        $nodeA set mm:fn:tx1 1
        $nodeA function load replace [mm_fn_lib libtx t]
        $nodeA set mm:fn:tx2 2
        $nodeA exec
        $nodeA eval {server.call('set', KEYS[1], 'e1'); server.call('set', KEYS[2], 'e2')} 2 mm:fn:ev1 mm:fn:ev2
        wait_for_condition 100 50 {
            [$nodeB get mm:fn:tx2] eq {2} && [$nodeB get mm:fn:ev2] eq {e2} && [$plain get mm:fn:ev2] eq {e2}
        } else {
            fail "the transaction or the script did not replicate"
        }
        assert_equal t [$plain fcall_ro libtx_f 0]
        assert_error {*Function not found*} {$nodeB fcall libtx_f 0}
        assert_equal 0 [count_log_message -2 "Skipping upstream RREPLAY forwarding"]
        assert_equal 0 [count_log_message -1 "Skipping upstream RREPLAY forwarding"]
    }
}
}
}
