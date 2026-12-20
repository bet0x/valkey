set mm_fn_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}

proc mm_fn_lib {name body} {
    return "#!lua name=$name\nserver.register_function{function_name='${name}_f', callback=function(keys, args) return '$body' end, flags={'no-writes'}}"
}

# A library that registers each function of the list; each function returns the name of the library.
proc mm_fn_multi {name funcs} {
    set code "#!lua name=$name\n"
    foreach f $funcs {
        append code "server.register_function{function_name='$f', callback=function(keys, args) return '$name' end, flags={'no-writes'}}\n"
    }
    return $code
}

# Return the sorted names of the active libraries of a node.
proc mm_fn_names {r} {
    set names {}
    foreach lib [$r function list] { lappend names [dict get $lib library_name] }
    return [lsort $names]
}

proc mm_fn_info {r field} {
    return [getInfoProperty [$r info multimaster] $field]
}

# Send frames as a fake peer, without the forward of the nodes: each frame is {node-index origin ts command...}.
# A frame of the same origin and clock has the same replay ID on each node, as a real frame.
proc mm_fn_frames {nodes frames} {
    foreach n $nodes { $n config set multi-master-no-forward yes }
    set peers {}
    foreach idx $::mm_fn_node_idx {
        set p [valkey_client $idx]
        assert_equal OK [$p replconf capa rreplay-peer]
        lappend peers $p
    }
    foreach f $frames {
        lassign $f node origin ts
        if {![dict exists $::mm_fn_rids $origin:$ts]} { dict set ::mm_fn_rids $origin:$ts [incr ::mm_fn_rid] }
        mm_peer_rreplay [lindex $peers $node] $origin 0 [dict get $::mm_fn_rids $origin:$ts] $ts {*}[lrange $f 3 end]
    }
    foreach p $peers { $p close }
    foreach n $nodes { $n config set multi-master-no-forward no }
}

foreach load {disabled swapdb} {
    start_server [list tags {"repl external:skip"} overrides $mm_fn_overrides] {
    start_server [list overrides $mm_fn_overrides] {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set nodeB_host [srv 0 host]
        set nodeB_port [srv 0 port]

        test "MM functions: a full sync with merge keeps the newer library of each name, adds the new libraries, and a function conflict makes the older library inactive (repl-diskless-load $load)" {
            $nodeA config set repl-diskless-load $load
            $nodeA function load [mm_fn_lib shared zold]
            $nodeA function load [mm_fn_lib onlya a]
            $nodeA function load [mm_fn_multi conflictz {cf}]
            after 2
            $nodeB function load [mm_fn_lib shared anew]
            $nodeB function load [mm_fn_lib onlyb b]
            $nodeB function load [mm_fn_multi conflictb {cf}]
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
            assert_equal anew [$nodeA fcall shared_f 0]
            assert_equal a [$nodeA fcall onlya_f 0]
            assert_equal b [$nodeA fcall onlyb_f 0]
            assert_equal conflictb [$nodeA fcall cf 0]
            assert_equal {conflictb onlya onlyb shared} [mm_fn_names $nodeA]
            assert_equal 1 [mm_fn_info $nodeA mm_functions_inactive]
            assert_equal a [$nodeA get mm:fn:a]
            assert_equal b [$nodeA get mm:fn:b]
            assert_equal anew [$nodeB fcall shared_f 0]
            verify_log_message -1 "*library 'conflictz' is not active: its function 'cf' is also in a library with a newer clock*" 0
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
    set ::mm_fn_node_idx {-2 -1}
    set ::mm_fn_rid 0
    set ::mm_fn_rids {}
    set o1 5555555555555555555555555555555555555555
    set o2 6666666666666666666666666666666666666666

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

    test {MM functions: FUNCTION LOAD, LOAD REPLACE and DELETE replicate to the peer and to the plain replica} {
        $nodeA function load [mm_fn_lib liba a1]
        wait_for_condition 100 50 {
            [catch {$nodeB fcall_ro liba_f 0} r] == 0 && $r eq {a1} && [catch {$plain fcall_ro liba_f 0} p] == 0 && $p eq {a1}
        } else {
            fail "the library of A did not replicate"
        }
        $nodeB function load replace [mm_fn_lib liba a2]
        wait_for_condition 100 50 {
            [$nodeA fcall_ro liba_f 0] eq {a2} && [$plain fcall_ro liba_f 0] eq {a2}
        } else {
            fail "the new code of the library did not replicate"
        }
        $nodeA function delete liba
        wait_for_condition 100 50 {
            [mm_fn_names $nodeB] eq {} && [mm_fn_names $plain] eq {}
        } else {
            fail "the delete did not replicate"
        }
        assert_equal 0 [count_log_message -2 "Skipping upstream RREPLAY forwarding"]
        assert_equal 0 [count_log_message -1 "Skipping upstream RREPLAY forwarding"]
    }

    test {MM functions: FUNCTION RESTORE with APPEND, REPLACE and FLUSH replicates as its effect, and FUNCTION FLUSH replicates} {
        $nodeA function load [mm_fn_lib r1 one]
        $nodeA function load [mm_fn_lib r2 two]
        set dump [$nodeA function dump]
        $nodeA function flush
        wait_for_condition 100 50 {
            [mm_fn_names $nodeB] eq {} && [mm_fn_names $plain] eq {}
        } else {
            fail "FUNCTION FLUSH did not replicate"
        }
        $nodeA function restore $dump
        wait_for_condition 100 50 {
            [mm_fn_names $nodeB] eq {r1 r2} && [mm_fn_names $plain] eq {r1 r2}
        } else {
            fail "FUNCTION RESTORE APPEND did not replicate: [mm_fn_names $nodeB]"
        }
        $nodeB function load [mm_fn_lib onb b]
        $nodeB function load replace [mm_fn_lib r1 changed]
        wait_for_condition 100 50 {
            [mm_fn_names $nodeA] eq {onb r1 r2} && [$nodeA fcall_ro r1_f 0] eq {changed}
        } else {
            fail "the libraries of B did not replicate"
        }
        $nodeA function restore $dump replace
        wait_for_condition 100 50 {
            [$nodeB fcall_ro r1_f 0] eq {one} && [$plain fcall_ro r1_f 0] eq {one}
        } else {
            fail "FUNCTION RESTORE REPLACE did not replicate"
        }
        assert_equal {onb r1 r2} [mm_fn_names $nodeB]
        $nodeA function restore $dump flush
        wait_for_condition 100 50 {
            [mm_fn_names $nodeB] eq {r1 r2} && [mm_fn_names $plain] eq {r1 r2}
        } else {
            fail "FUNCTION RESTORE FLUSH did not replicate: [mm_fn_names $nodeB]"
        }
        wait_for_condition 100 50 {
            [mm_fn_info $nodeA mm_functions_digest] eq [mm_fn_info $nodeB mm_functions_digest] &&
            [mm_fn_info $nodeA mm_functions_digest] eq [mm_fn_info $plain mm_functions_digest]
        } else {
            fail "the function digests are different"
        }
    }

    test {MM functions: FCALL replicates its effects as commands} {
        $nodeA function load replace "#!lua name=liba2\nserver.register_function('liba2_set', function(keys, args) return server.call('set', keys\[1\], args\[1\]) end)"
        wait_for_condition 100 50 {
            [lsearch [mm_fn_names $nodeB] liba2] >= 0
        } else {
            fail "the library did not replicate"
        }
        $nodeA fcall liba2_set 1 mm:fn:fcall v1
        $nodeB fcall liba2_set 1 mm:fn:fcall2 v2
        wait_for_condition 100 50 {
            [$nodeB get mm:fn:fcall] eq {v1} && [$nodeA get mm:fn:fcall2] eq {v2} && [$plain get mm:fn:fcall2] eq {v2}
        } else {
            fail "the effect of FCALL did not replicate"
        }
    }

    test {MM functions: FUNCTION LOAD in MULTI replicates with the other commands of the transaction} {
        $nodeA multi
        $nodeA set mm:fn:tx1 1
        $nodeA function load replace [mm_fn_lib libtx t]
        $nodeA set mm:fn:tx2 2
        $nodeA exec
        wait_for_condition 100 50 {
            [$nodeB get mm:fn:tx2] eq {2} && [$plain get mm:fn:tx2] eq {2}
        } else {
            fail "the transaction did not replicate"
        }
        assert_equal t [$nodeB fcall_ro libtx_f 0]
        assert_equal t [$plain fcall_ro libtx_f 0]
        assert_equal 0 [count_log_message -2 "Skipping upstream RREPLAY forwarding"]
    }

    test {MM functions: the newer LOAD of a library wins in each order of the frames, and a FLUSH does not remove a newer library} {
        set t [expr {[clock microseconds] + 1000000}]
        set v1 [mm_fn_lib lww old]
        set v2 [mm_fn_lib lww new]
        mm_fn_frames [list $nodeA $nodeB] [list \
            [list 0 $o1 [expr {$t + 100}] function load replace $v1] [list 0 $o2 [expr {$t + 200}] function load replace $v2] \
            [list 1 $o2 [expr {$t + 200}] function load replace $v2] [list 1 $o1 [expr {$t + 100}] function load replace $v1] \
            [list 0 $o1 [expr {$t + 150}] function flush] [list 1 $o1 [expr {$t + 150}] function flush]]
        foreach n [list $nodeA $nodeB] {
            assert_equal new [$n fcall_ro lww_f 0]
            assert_equal lww [mm_fn_names $n]
        }
        mm_fn_frames [list $nodeA $nodeB] [list \
            [list 0 $o1 [expr {$t + 120}] function load replace [mm_fn_lib lww stale]] \
            [list 1 $o1 [expr {$t + 130}] function delete lww] \
            [list 0 $o2 [expr {$t + 140}] function load replace [mm_fn_lib preflush p]] \
            [list 1 $o2 [expr {$t + 140}] function load replace [mm_fn_lib preflush p]]]
        foreach n [list $nodeA $nodeB] {
            assert_equal new [$n fcall_ro lww_f 0]
            assert_equal lww [mm_fn_names $n]
        }
        assert_equal [mm_fn_info $nodeA mm_functions_digest] [mm_fn_info $nodeB mm_functions_digest]
    }

    test {MM functions: libraries with a function of the same name give the same active libraries in each order of the frames} {
        set t [expr {[clock microseconds] + 2000000}]
        set l1 [mm_fn_multi l1 {f1 f12}]
        set l2 [mm_fn_multi l2 {f12 f23}]
        set l3 [mm_fn_multi l3 {f23 f3}]
        mm_fn_frames [list $nodeA $nodeB] [list \
            [list 0 $o1 [expr {$t + 100}] function load replace $l1] [list 0 $o1 [expr {$t + 200}] function load replace $l2] \
            [list 0 $o2 [expr {$t + 300}] function load replace $l3] \
            [list 1 $o1 [expr {$t + 100}] function load replace $l1] [list 1 $o2 [expr {$t + 300}] function load replace $l3] \
            [list 1 $o1 [expr {$t + 200}] function load replace $l2]]
        foreach n [list $nodeA $nodeB] {
            assert_equal {l1 l3 lww} [mm_fn_names $n]
            assert_equal l1 [$n fcall_ro f12 0]
            assert_equal l3 [$n fcall_ro f23 0]
            assert_equal 1 [mm_fn_info $n mm_functions_inactive]
        }
        assert_equal [mm_fn_info $nodeA mm_functions_digest] [mm_fn_info $nodeB mm_functions_digest]

        mm_fn_frames [list $nodeA $nodeB] [list \
            [list 0 $o2 [expr {$t + 400}] function delete l3] [list 1 $o2 [expr {$t + 400}] function delete l3]]
        foreach n [list $nodeA $nodeB] {
            assert_equal {l2 lww} [mm_fn_names $n]
            assert_equal l2 [$n fcall_ro f12 0]
            assert_equal 1 [mm_fn_info $n mm_functions_inactive]
        }
        assert_equal [mm_fn_info $nodeA mm_functions_digest] [mm_fn_info $nodeB mm_functions_digest]
    }

    test {MM functions: a full sync gives the plain replica the clocks and the inactive libraries} {
        $plain replicaof no one
        $plain function flush
        $plain replicaof $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $plain master_link_status] eq {up}
        } else {
            fail "the plain replica did not sync"
        }
        assert_equal {l2 lww} [mm_fn_names $plain]
        assert_equal 1 [mm_fn_info $plain mm_functions_inactive]
        assert_equal [mm_fn_info $nodeA mm_functions_digest] [mm_fn_info $plain mm_functions_digest]
    }

    test {MM functions: FUNCTION DELETE of an inactive library removes it on all nodes} {
        $nodeA function delete l1
        wait_for_condition 100 50 {
            [mm_fn_info $nodeB mm_functions_inactive] == 0 && [mm_fn_info $plain mm_functions_inactive] == 0
        } else {
            fail "the delete of the inactive library did not replicate"
        }
        assert_equal 0 [mm_fn_info $nodeA mm_functions_inactive]
        assert_error {*Library not found*} {$nodeA function delete l1}
        wait_for_condition 100 50 {
            [mm_fn_info $nodeA mm_functions_digest] eq [mm_fn_info $nodeB mm_functions_digest] &&
            [mm_fn_info $nodeA mm_functions_digest] eq [mm_fn_info $plain mm_functions_digest]
        } else {
            fail "the function digests are different"
        }
    }

    test {MM functions: the tombstone GC removes the deletes of libraries} {
        assert_morethan [mm_fn_info $nodeA mm_functions_deletes] 0
        set max_age [lindex [$nodeA config get mvcc-tombstone-max-age] 1]
        foreach n [list $nodeA $nodeB] { $n config set mvcc-tombstone-max-age 1 }
        wait_for_condition 100 100 {
            [mm_fn_info $nodeA mm_functions_deletes] == 0 && [mm_fn_info $nodeB mm_functions_deletes] == 0
        } else {
            fail "the deletes of libraries stay: [mm_fn_info $nodeA mm_functions_deletes] [mm_fn_info $nodeB mm_functions_deletes]"
        }
        assert_equal [mm_fn_info $nodeA mm_functions_digest] [mm_fn_info $nodeB mm_functions_digest]
        foreach n [list $nodeA $nodeB] { $n config set mvcc-tombstone-max-age $max_age }
    }
}
}
}

foreach preamble {yes no} {
    start_server [list tags {"repl external:skip"} overrides [concat $mm_fn_overrides appendonly yes aof-use-rdb-preamble $preamble]] {
    start_server [list overrides [concat $mm_fn_overrides appendonly yes aof-use-rdb-preamble $preamble]] {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set ::mm_fn_node_idx {-1 0}
        set ::mm_fn_rid 0
    set ::mm_fn_rids {}
        set o1 5555555555555555555555555555555555555555

        test "MM functions: the AOF keeps the libraries of the peers, their clocks and the inactive libraries (aof-use-rdb-preamble $preamble)" {
            $nodeB function load [mm_fn_lib local l]
            set t [expr {[clock microseconds] + 1000000}]
            mm_fn_frames [list $nodeA $nodeB] [list \
                [list 1 $o1 [expr {$t + 100}] function load replace [mm_fn_multi p1 {pf}]] \
                [list 1 $o1 [expr {$t + 200}] function load replace [mm_fn_multi p2 {pf}]] \
                [list 1 $o1 [expr {$t + 300}] function load replace [mm_fn_lib p3 v3]] \
                [list 1 $o1 [expr {$t + 400}] function delete gone]]
            set digest [mm_fn_info $nodeB mm_functions_digest]
            assert_equal {local p2 p3} [mm_fn_names $nodeB]
            assert_equal 1 [mm_fn_info $nodeB mm_functions_inactive]
            foreach rewrite {0 1} {
                if {$rewrite} {
                    $nodeB bgrewriteaof
                    waitForBgrewriteaof $nodeB
                }
                $nodeB debug loadaof
                assert_equal {local p2 p3} [mm_fn_names $nodeB]
                assert_equal 1 [mm_fn_info $nodeB mm_functions_inactive]
                assert_equal 1 [mm_fn_info $nodeB mm_functions_deletes]
                assert_equal $digest [mm_fn_info $nodeB mm_functions_digest]
            }
            mm_fn_frames [list $nodeA $nodeB] [list \
                [list 1 $o1 [expr {$t + 250}] function load replace [mm_fn_lib p3 stale]] \
                [list 1 $o1 [expr {$t + 350}] function load replace [mm_fn_lib gone stale]]]
            assert_equal v3 [$nodeB fcall_ro p3_f 0]
            assert_equal {local p2 p3} [mm_fn_names $nodeB]
        }
    }
    }
}

# The function state table and the table of the active libraries grow with each library. A save right after a new
# library iterates each table while it rehashes, and the encode looks up both tables.
start_server [list tags {"repl external:skip"} overrides $mm_fn_overrides] {
start_server [list overrides $mm_fn_overrides] {
    set A [srv -1 client]
    set B [srv 0 client]

    test {MM functions: SAVE right after FUNCTION LOAD, while the function tables rehash} {
        $A replicaof add [srv 0 host] [srv 0 port]
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        set rd [valkey_deferring_client -1]
        for {set i 0} {$i < 120} {incr i} {
            $rd function load "#!lua name=sv$i\nserver.register_function('sv$i', function() return $i end)"
            $rd save
            assert_equal sv$i [$rd read]
            assert_equal OK [$rd read]
        }
        $rd close
        wait_for_condition 100 100 {
            [llength [$B function list]] == 120
        } else {
            fail "the libraries did not replicate"
        }
        assert_equal 119 [$B fcall sv119 0]
    }
}
}

# Libraries loaded before multi-master is on have no state entry: the second pass of the encode looks up each of them
# in the table of the active libraries while it iterates that table.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master no replica-read-only no}} {
    test {MM functions: SAVE right after FUNCTION LOAD, with libraries from before multi-master was on} {
        for {set i 0} {$i < 200} {incr i} {
            r function load "#!lua name=old$i\nserver.register_function('old$i', function() return $i end)"
        }
        r config set multi-master yes
        set rd [valkey_deferring_client]
        for {set i 0} {$i < 120} {incr i} {
            $rd function load "#!lua name=new$i\nserver.register_function('new$i', function() return $i end)"
            $rd save
            assert_equal new$i [$rd read]
            assert_equal OK [$rd read]
        }
        $rd close
        r debug reload
        assert_equal 320 [llength [r function list]]
        assert_equal 199 [r fcall old199 0]
    }
}
