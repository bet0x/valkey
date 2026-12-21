# valkey-search on a 3-node multi-master mesh. Runs only if VALKEY_SEARCH_MODULE is the path of libsearch.so (the
# valkey-search build with the multi-master merge support), else it is skipped.
# The index of each node must be equal to a scan of the keys of the node after: FT.CREATE on one node, writes on each
# node, partial writes, HDEL, DEL, an expire, a type change, a full sync with merge (a node is cut, both sides write)
# and a restart from RDB. A FLUSHALL of a peer removes the keys from the index of the node.
# Two FT.CREATE of one name on the two sides of a partition: the newer one wins on all nodes. An FT.DROPINDEX newer than
# an FT.CREATE on the other side drops the index on all nodes; an older one is ignored. Both after a full sync with
# merge and after a heal with the frames of the partition.
# A FLUSHALL drops each index definition older than its clock on all nodes (also on a node that keeps a newer key), a
# merge does not bring it back, and an FT.CREATE newer than the FLUSHALL stays on all nodes.
# A merge with few changed keys keeps the local index whose definition wins (no backfill): the server notifies each key
# that the merge changes. A changed definition is built again.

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

# The schema of an index: <identifier> <type> of each attribute.
proc mm_search_schema {r idx} {
    set out {}
    foreach attr [mm_search_info $r $idx attributes] {
        lappend out [dict get $attr identifier] [dict get $attr type]
    }
    return $out
}

# Wait until the links of the nodes are up and their full sync count stays the same for one second (a merge with changes
# gives the node a new replication ID, and its peers then sync again). Return the full sync count.
proc mm_search_settle {nodes} {
    set last -1
    set same 0
    for {set i 0} {$i < 100} {incr i} {
        set up 1
        set cur 0
        foreach r $nodes {
            if {[status $r master_link_status] ne {up}} { set up 0 }
            incr cur [status $r sync_full]
        }
        if {$up && $cur == $last} {
            if {[incr same] == 5} { return $cur }
        } else {
            set same 0
        }
        set last $cur
        after 200
    }
    fail "the links of the nodes do not settle"
}

# On the two sides of a partition: idx gets schema A on nodeA and later schema B on nodeB; idxd and idxe (on both nodes
# before) get an FT.DROPINDEX and a new FT.CREATE on nodeA, and an FT.DROPINDEX on nodeB, newer (idxd) or older (idxe).
proc mm_search_partition_writes {nodeA nodeB suffix} {
    $nodeA ft.create idx$suffix ON HASH PREFIX 1 doc: SCHEMA t TAG
    after 2
    $nodeB ft.create idx$suffix ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC
    $nodeB ft.dropindex idxe$suffix
    after 2
    $nodeA ft.dropindex idxd$suffix
    $nodeA ft.create idxd$suffix ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC
    $nodeA ft.dropindex idxe$suffix
    $nodeA ft.create idxe$suffix ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC
    after 2
    $nodeB ft.dropindex idxd$suffix
    for {set k 0} {$k < 20} {incr k} {
        $nodeA hset doc:$suffix:a:$k t t[expr {$k % 10}] n $k
        $nodeB hset doc:$suffix:b:$k t t[expr {($k + 3) % 10}] n [expr {$k + 5}]
    }
}

# After the heal: idx has schema B and idxe the schema of the last FT.CREATE on all nodes, idxd is dropped, and each index
# is equal to a scan of the keys.
proc mm_search_assert_partition {nodes suffix} {
    foreach r $nodes {
        wait_for_condition 100 100 {
            [lsearch -exact [$r ft._list] idxd$suffix] < 0
        } else {
            fail "idxd$suffix is still there: [$r ft._list]"
        }
        assert_equal [list idx$suffix idxe$suffix] [lsort [$r ft._list]]
        assert_equal {n NUMERIC t TAG} [mm_search_schema $r idx$suffix]
        assert_equal {n NUMERIC t TAG} [mm_search_schema $r idxe$suffix]
    }
    mm_search_assert_index $nodes idx$suffix
    mm_search_assert_index $nodes idxe$suffix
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
    set nodes [list [srv -1 client] [srv 0 client]]
    lassign $nodes nodeA nodeB
    set net [mm_net_setup {-1 0}]
    $nodeA replicaof add {*}[mm_net_addr $net 1]
    $nodeB replicaof add {*}[mm_net_addr $net 0]
    wait_for_condition 100 100 {
        [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
    } else {
        fail "the nodes did not connect"
    }

    test {MM search: after a heal with the frames of the partition the newer FT.CREATE and FT.DROPINDEX of a name win on all nodes} {
        foreach name {idxd2 idxe2} { $nodeA ft.create $name ON HASH PREFIX 1 doc: SCHEMA t TAG }
        wait_for_condition 100 50 {
            [lsort [$nodeB ft._list]] eq {idxd2 idxe2}
        } else {
            fail "FT.CREATE did not reach nodeB"
        }
        set full_before [mm_search_settle $nodes]
        mm_net_cut $net {0} {1} reject
        wait_for_condition 100 100 {
            [mm_net_links $net 0 1] == 0 && [mm_net_links $net 1 0] == 0
        } else {
            fail "the links are still open"
        }
        mm_search_partition_writes $nodeA $nodeB 2
        mm_net_heal $net
        wait_for_digest_match $nodes 300 100
        assert_equal $full_before [mm_search_settle $nodes]
        mm_search_assert_partition $nodes 2
        foreach name [$nodeA ft._list] { $nodeA ft.dropindex $name }
        wait_for_condition 100 50 {
            [$nodeB ft._list] eq {}
        } else {
            fail "FT.DROPINDEX did not reach nodeB"
        }
    }

    test {MM search: after a full sync with merge the newer FT.CREATE and FT.DROPINDEX of a name win on all nodes} {
        foreach name {idxd1 idxe1} { $nodeA ft.create $name ON HASH PREFIX 1 doc: SCHEMA t TAG }
        wait_for_condition 100 50 {
            [lsort [$nodeB ft._list]] eq {idxd1 idxe1}
        } else {
            fail "FT.CREATE did not reach nodeB"
        }
        $nodeA config set rreplay-pending-max-entries 10
        $nodeB config set rreplay-pending-max-entries 10
        mm_net_cut $net {0} {1} reject
        wait_for_condition 100 100 {
            [mm_net_links $net 0 1] == 0 && [mm_net_links $net 1 0] == 0
        } else {
            fail "the links are still open"
        }
        mm_search_partition_writes $nodeA $nodeB 1
        for {set k 0} {$k < 300} {incr k} { $nodeA set fill:a:$k [string repeat x 200] }
        for {set k 0} {$k < 300} {incr k} { $nodeB set fill:b:$k [string repeat x 200] }
        set full_before [expr {[status $nodeA sync_full] + [status $nodeB sync_full]}]
        mm_net_heal $net
        wait_for_digest_match $nodes 300 100
        assert_morethan [expr {[status $nodeA sync_full] + [status $nodeB sync_full]}] $full_before
        $nodeA config set rreplay-pending-max-entries 50000
        $nodeB config set rreplay-pending-max-entries 50000
        mm_search_assert_partition $nodes 1
    }

    mm_net_stop $net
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

start_server [list tags {"repl modules external:skip"} overrides $mm_search_overrides] {
start_server [list overrides $mm_search_overrides] {
    set nodes [list [srv -1 client] [srv 0 client]]
    lassign $nodes nodeA nodeB
    set net [mm_net_setup {-1 0}]
    $nodeA replicaof add {*}[mm_net_addr $net 1]
    $nodeB replicaof add {*}[mm_net_addr $net 0]
    wait_for_condition 100 100 {
        [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
    } else {
        fail "the nodes did not connect"
    }

    test {MM search: a FLUSHALL drops the older index definitions on all nodes, also on a node with a newer key, and a merge does not bring them back} {
        $nodeA ft.create idxf ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC
        for {set k 0} {$k < 10} {incr k} {
            $nodeA hset doc:fa:$k t t[expr {$k % 10}] n $k
            $nodeB hset doc:fb:$k t t[expr {$k % 10}] n $k
        }
        wait_for_condition 100 50 {
            [$nodeB ft._list] eq {idxf}
        } else {
            fail "FT.CREATE did not reach nodeB"
        }
        wait_for_digest_match $nodes
        mm_search_settle $nodes
        mm_net_cut $net {0} {1} reject
        wait_for_condition 100 100 {
            [mm_net_links $net 0 1] == 0 && [mm_net_links $net 1 0] == 0
        } else {
            fail "the links are still open"
        }
        $nodeA flushall
        after 2
        $nodeB hset doc:new:1 t t1 n 1
        mm_net_heal $net
        wait_for_digest_match $nodes 300 100
        foreach r $nodes {
            assert_equal {doc:new:1} [$r keys doc:*]
            wait_for_condition 50 100 {
                [$r ft._list] eq {}
            } else {
                fail "after the heal: nodeA has {[$nodeA ft._list]}, nodeB has {[$nodeB ft._list]}"
            }
        }
        $nodeA config set rreplay-pending-max-entries 10
        $nodeB config set rreplay-pending-max-entries 10
        mm_search_settle $nodes
        mm_net_cut $net {0} {1} reject
        wait_for_condition 100 100 {
            [mm_net_links $net 0 1] == 0 && [mm_net_links $net 1 0] == 0
        } else {
            fail "the links are still open"
        }
        for {set k 0} {$k < 300} {incr k} { $nodeA set fill:a:$k [string repeat x 200] }
        for {set k 0} {$k < 300} {incr k} { $nodeB set fill:b:$k [string repeat x 200] }
        set full_before [expr {[status $nodeA sync_full] + [status $nodeB sync_full]}]
        mm_net_heal $net
        wait_for_digest_match $nodes 300 100
        assert_morethan [expr {[status $nodeA sync_full] + [status $nodeB sync_full]}] $full_before
        $nodeA config set rreplay-pending-max-entries 50000
        $nodeB config set rreplay-pending-max-entries 50000
        mm_search_settle $nodes
        foreach r $nodes {
            if {[$r ft._list] ne {}} {
                fail "after the merge: nodeA has {[$nodeA ft._list]}, nodeB has {[$nodeB ft._list]}"
            }
        }
    }

    test {MM search: an FT.CREATE newer than a FLUSHALL of a peer stays on all nodes after the heal} {
        mm_search_settle $nodes
        mm_net_cut $net {0} {1} reject
        wait_for_condition 100 100 {
            [mm_net_links $net 0 1] == 0 && [mm_net_links $net 1 0] == 0
        } else {
            fail "the links are still open"
        }
        $nodeA flushall
        after 2
        $nodeB ft.create idxn ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC
        mm_net_heal $net
        wait_for_digest_match $nodes 300 100
        assert_equal 0 [$nodeB dbsize]
        foreach r $nodes {
            wait_for_condition 50 100 {
                [$r ft._list] eq {idxn}
            } else {
                fail "after the heal: nodeA has {[$nodeA ft._list]}, nodeB has {[$nodeB ft._list]}"
            }
        }
        for {set k 0} {$k < 10} {incr k} {
            $nodeA hset doc:na:$k t t[expr {$k % 10}] n $k
            $nodeB hset doc:nb:$k t t[expr {($k + 1) % 10}] n [expr {$k + 10}]
        }
        mm_search_assert_index $nodes idxn
    }

    mm_net_stop $net
}
}

# The counters of valkey-search for the indexes of a merge load: kept (stay with their content) and rebuilt (built
# again from the keys).
proc mm_search_stat {r field} {
    return [getInfoProperty [$r info search] search_$field]
}

# With a server that notifies each key that a merge changes, a full sync with merge keeps a local index whose definition
# wins and updates only the changed keys; a changed definition is built again.
start_server [list tags {"repl modules external:skip"} overrides $mm_search_overrides] {
start_server [list overrides $mm_search_overrides] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]

    test {MM search: after a merge with few changed keys the index stays (no rebuild) and is equal to the keys} {
        $nodeB replicaof $nodeA_host $nodeA_port
        $nodeA ft.create idx ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC
        for {set k 0} {$k < 200} {incr k} { $nodeA hset doc:$k t t[expr {$k % 10}] n [expr {$k % 30}] }
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [$nodeB dbsize] == 200 && [$nodeB ft._list] eq {idx}
        } else {
            fail "nodeB did not sync from nodeA"
        }
        mm_search_assert_index [list $nodeB] idx
        $nodeB replicaof no one
        $nodeA hset doc:1 t t9
        $nodeA hset doc:2 n 29
        $nodeA del doc:3
        $nodeA hdel doc:4 t
        $nodeA hset doc:new:1 t t5 n 5
        $nodeB hset doc:bonly t t4 n 4
        $nodeB hset doc:5 t t8
        set kept [mm_search_stat $nodeB mm_merge_indexes_kept]
        set rebuilt [mm_search_stat $nodeB mm_merge_indexes_rebuilt]
        $nodeA debug change-repl-id
        $nodeB replicaof $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [$nodeB exists doc:new:1] == 1
        } else {
            fail "nodeB did not merge from nodeA"
        }
        assert_equal [expr {$kept + 1}] [mm_search_stat $nodeB mm_merge_indexes_kept]
        assert_equal $rebuilt [mm_search_stat $nodeB mm_merge_indexes_rebuilt]
        assert_equal 0 [mm_search_info $nodeB idx backfill_in_progress]
        assert_equal 0 [$nodeB exists doc:3]
        assert_equal t8 [$nodeB hget doc:5 t]
        mm_search_assert_index [list $nodeB] idx
    }

    test {MM search: after a merge with a changed definition the index is built again and is equal to the keys} {
        $nodeB replicaof no one
        $nodeA ft.dropindex idx
        $nodeA ft.create idx ON HASH PREFIX 1 doc: SCHEMA t TAG n NUMERIC x NUMERIC
        $nodeA hset doc:6 t t0
        set kept [mm_search_stat $nodeB mm_merge_indexes_kept]
        set rebuilt [mm_search_stat $nodeB mm_merge_indexes_rebuilt]
        $nodeA debug change-repl-id
        $nodeB replicaof $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [$nodeB hget doc:6 t] eq {t0}
        } else {
            fail "nodeB did not merge from nodeA"
        }
        assert_equal {n NUMERIC t TAG x NUMERIC} [lsort -stride 2 [mm_search_schema $nodeB idx]]
        assert_equal $kept [mm_search_stat $nodeB mm_merge_indexes_kept]
        assert_equal [expr {$rebuilt + 1}] [mm_search_stat $nodeB mm_merge_indexes_rebuilt]
        mm_search_assert_index [list $nodeB] idx
        $nodeB replicaof no one
    }
}
}
}
