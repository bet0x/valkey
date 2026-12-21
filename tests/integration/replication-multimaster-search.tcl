# valkey-search on a 3-node multi-master mesh. Runs only if VALKEY_SEARCH_MODULE is the path of libsearch.so (the
# valkey-search build with the multi-master merge support), else it is skipped.
# The index of each node must be equal to a scan of the keys of the node after: FT.CREATE on one node, writes on each
# node, partial writes, HDEL, DEL, an expire, a type change, a full sync with merge (a node is cut, both sides write)
# and a restart from RDB. A FLUSHALL of a peer removes the keys from the index of the node.

proc mm_search_truth {r} {
    set tags {}
    set nums {}
    foreach k [$r keys doc:*] {
        if {[$r type $k] ne {hash}} continue
        set t [$r hget $k t]
        set n [$r hget $k n]
        if {$t ne {}} { dict lappend tags $t $k }
        if {$n ne {}} { dict lappend nums $n $k }
    }
    return [list [mm_search_sorted $tags] [mm_search_sorted $nums]]
}

proc mm_search_sorted {d} {
    set out {}
    foreach v [lsort [dict keys $d]] { lappend out $v [lsort [dict get $d $v]] }
    return $out
}

proc mm_search_view {r idx} {
    set tags {}
    set nums {}
    foreach t {t0 t1 t2 t3 t4 t5 t6 t7 t8 t9} {
        set keys [lrange [$r ft.search $idx "@t:{$t}" NOCONTENT LIMIT 0 100000] 1 end]
        if {[llength $keys]} { dict set tags $t $keys }
    }
    for {set n 0} {$n < 30} {incr n} {
        set keys [lrange [$r ft.search $idx "@n:\[$n $n\]" NOCONTENT LIMIT 0 100000] 1 end]
        if {[llength $keys]} { dict set nums $n $keys }
    }
    return [list [mm_search_sorted $tags] [mm_search_sorted $nums]]
}

proc mm_search_info {r idx field} {
    set info [$r ft.info $idx]
    set i [lsearch -exact $info $field]
    return [lindex $info [expr {$i + 1}]]
}

proc mm_search_assert_index {nodes idx} {
    wait_for_digest_match $nodes 300 100
    foreach r $nodes {
        wait_for_condition 100 100 {
            [mm_search_info $r $idx backfill_in_progress] == 0 && [mm_search_info $r $idx mutation_queue_size] == 0
        } else {
            fail "the index $idx is not ready"
        }
    }
    set truth [mm_search_truth [lindex $nodes 0]]
    set i 0
    foreach r $nodes {
        assert_equal $truth [mm_search_truth $r]
        set view [mm_search_view $r $idx]
        if {$view ne $truth} {
            fail "node $i: the index $idx is not equal to the keys: index $view keys $truth"
        }
        incr i
    }
}

if {![info exists ::env(VALKEY_SEARCH_MODULE)] || ![file exists $::env(VALKEY_SEARCH_MODULE)]} {
    puts "Skipping replication-multimaster-search: set VALKEY_SEARCH_MODULE to the path of libsearch.so"
} else {
set mm_search_overrides [list save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 \
                             repl-backlog-size 16384 loadmodule [file normalize $::env(VALKEY_SEARCH_MODULE)]]

start_server [list tags {"repl modules external:skip"} overrides $mm_search_overrides] {
start_server [list overrides $mm_search_overrides] {
start_server [list overrides $mm_search_overrides] {
    set nodes [list [srv -2 client] [srv -1 client] [srv 0 client]]
    lassign $nodes nodeA nodeB nodeC
    set net [mm_net_setup {-2 -1 0}]
    for {set i 0} {$i < 3} {incr i} {
        for {set j 0} {$j < 3} {incr j} {
            if {$i != $j} { [lindex $nodes $i] replicaof add {*}[mm_net_addr $net $j] }
        }
    }
    wait_for_condition 100 100 {
        [status $nodeA mm_mesh_closed] == 1 && [status $nodeB mm_mesh_closed] == 1 && [status $nodeC mm_mesh_closed] == 1
    } else {
        fail "the mesh did not close"
    }

    test {MM search: FT.CREATE reaches all nodes, the writes of each node are in each index} {
        $nodeA ft.create idx ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC
        wait_for_condition 100 50 {
            [$nodeB ft._list] eq {idx} && [$nodeC ft._list] eq {idx}
        } else {
            fail "FT.CREATE did not reach all nodes"
        }
        set i 0
        foreach r $nodes {
            for {set k 0} {$k < 30} {incr k} { $r hset doc:$i:$k t t[expr {$k % 10}] n $k body x }
            incr i
        }
        mm_search_assert_index $nodes idx
    }

    test {MM search: partial writes, HDEL, DEL, an expire and a type change are in each index} {
        for {set k 0} {$k < 10} {incr k} { [lindex $nodes [expr {($k + 1) % 3}]] hset doc:0:$k t t[expr {($k + 3) % 10}] }
        for {set k 10} {$k < 15} {incr k} { $nodeC hdel doc:1:$k n }
        for {set k 15} {$k < 20} {incr k} { $nodeB del doc:2:$k }
        for {set k 20} {$k < 25} {incr k} { $nodeA pexpire doc:1:$k 200 }
        wait_for_condition 100 50 {
            [$nodeA exists doc:1:20 doc:1:21 doc:1:22 doc:1:23 doc:1:24] == 0 &&
            [$nodeB exists doc:1:20 doc:1:21 doc:1:22 doc:1:23 doc:1:24] == 0 &&
            [$nodeC exists doc:1:20 doc:1:21 doc:1:22 doc:1:23 doc:1:24] == 0
        } else {
            fail "the expired docs are still there"
        }
        $nodeA hset doc:tc:1 t t1 n 1
        wait_for_digest_match $nodes
        $nodeB del doc:tc:1
        $nodeB set doc:tc:1 str
        $nodeC set doc:tc:2 str
        wait_for_digest_match $nodes
        $nodeA del doc:tc:2
        $nodeA hset doc:tc:2 t t2 n 2
        mm_search_assert_index $nodes idx
    }

    test {MM search: after a full sync with merge each index has the keys of both sides and all definitions} {
        # A and B keep at most 10 frames for C and the backlog is 16 KB: C must merge their data with its own keys.
        $nodeA config set rreplay-pending-max-entries 10
        $nodeB config set rreplay-pending-max-entries 10
        mm_net_cut $net {2} {0 1} reject
        wait_for_condition 100 100 {
            [mm_net_links $net 0 2] == 0 && [mm_net_links $net 1 2] == 0 &&
            [mm_net_links $net 2 0] == 0 && [mm_net_links $net 2 1] == 0
        } else {
            fail "the links of C are still open"
        }
        $nodeA ft.create idxa ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC
        $nodeC ft.create idxc ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC
        for {set k 0} {$k < 40} {incr k} {
            $nodeA hset doc:pa:$k t t[expr {$k % 10}] n [expr {$k % 30}]
            $nodeC hset doc:pc:$k t t[expr {($k + 5) % 10}] n [expr {($k + 7) % 30}]
        }
        for {set k 0} {$k < 5} {incr k} {
            $nodeA hset doc:0:$k t t9
            $nodeC hset doc:2:$k n 29
            $nodeB del doc:1:$k
        }
        $nodeA hset doc:cf:1 t t1 n 3
        $nodeC hset doc:cf:2 t t2 n 4
        after 2
        $nodeC set doc:cf:1 str
        $nodeA set doc:cf:2 str
        for {set k 0} {$k < 300} {incr k} { $nodeA set fill:a:$k [string repeat x 200] }
        set full_before [expr {[status $nodeA sync_full] + [status $nodeB sync_full]}]
        mm_net_heal $net
        wait_for_digest_match $nodes 300 100
        assert_morethan [expr {[status $nodeA sync_full] + [status $nodeB sync_full]}] $full_before
        $nodeA config set rreplay-pending-max-entries 50000
        $nodeB config set rreplay-pending-max-entries 50000
        foreach r $nodes {
            assert_equal 40 [llength [$r keys doc:pc:*]]
            assert_equal {idx idxa idxc} [lsort [$r ft._list]]
        }
        mm_search_assert_index $nodes idx
        mm_search_assert_index $nodes idxa
        mm_search_assert_index $nodes idxc
    }

    test {MM search: after a restart from RDB each index has the keys that the other nodes wrote meanwhile} {
        $nodeC config rewrite
        $nodeC save
        catch {$nodeC shutdown nosave}
        $nodeA hset doc:rs:1 t t6 n 6
        $nodeB hset doc:rs:2 t t7 n 7
        restart_server 0 true false
        set nodeC [srv 0 client]
        set nodes [list $nodeA $nodeB $nodeC]
        wait_for_condition 200 100 {
            [status $nodeC mm_mesh_closed] == 1 && [$nodeC exists doc:rs:1 doc:rs:2] == 2
        } else {
            fail "C did not join the mesh again"
        }
        mm_search_assert_index $nodes idx
        mm_search_assert_index $nodes idxc
    }

    mm_net_stop $net
}
}
}

start_server [list tags {"repl modules external:skip"} overrides $mm_search_overrides] {
start_server [list overrides $mm_search_overrides] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set host [srv 0 host]

    test {MM search: a first contact merge keeps the local index and indexes the local keys and the merged keys} {
        $nodeA ft.create idx ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC
        $nodeB ft.create idxb ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC
        for {set k 0} {$k < 10} {incr k} {
            $nodeA hset doc:a:$k t t[expr {$k % 10}] n $k
            $nodeB hset doc:b:$k t t[expr {($k + 1) % 10}] n [expr {$k + 10}]
        }
        $nodeB replicaof add $host [srv -1 port]
        $nodeA replicaof add $host [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        wait_for_digest_match [list $nodeA $nodeB]
        assert_equal {idx idxb} [lsort [$nodeA ft._list]]
        assert_equal {idx idxb} [lsort [$nodeB ft._list]]
        mm_search_assert_index [list $nodeA $nodeB] idx
        mm_search_assert_index [list $nodeA $nodeB] idxb
    }

    test {MM search: after a FLUSHALL of a peer the index of the node has no key} {
        assert_equal 20 [lindex [$nodeB ft.search idx "@n:\[0 100\]" NOCONTENT LIMIT 0 100] 0]
        $nodeA flushall
        wait_for_condition 100 50 {
            [$nodeB dbsize] == 0
        } else {
            fail "the FLUSHALL of nodeA did not reach nodeB"
        }
        assert_equal [lsort [$nodeA ft._list]] [lsort [$nodeB ft._list]]
        foreach r [list $nodeA $nodeB] {
            foreach idx [$r ft._list] {
                assert_equal {0} [$r ft.search $idx "@n:\[0 100\]" NOCONTENT]
            }
        }
    }
}
}
}
