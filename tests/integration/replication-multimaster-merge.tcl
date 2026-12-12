start_server {tags {"repl external:skip"}} {
start_server {overrides {save {}}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set nodeB_host [srv 0 host]
    set nodeB_port [srv 0 port]

    proc mm_payload {r value} {
        $r set mm:merge:tmp $value
        set payload [$r dump mm:merge:tmp]
        $r del mm:merge:tmp
        return $payload
    }

    foreach load {disabled swapdb} {
        test "MM full sync merges the local data with LWW (repl-diskless-load $load)" {
            foreach n [list $nodeA $nodeB] {
                $n replicaof no one
                $n flushall
                $n config set active-replica yes
                $n config set multi-master yes
                $n config set mvcc-tombstone-max-age 0
                $n config set replica-read-only no
                $n config set repl-diskless-sync-delay 0
            }
            $nodeA config set repl-diskless-load $load

            for {set i 1} {$i <= 50} {incr i} {
                $nodeA set "mm:merge:a:$i" "a$i"
                $nodeB set "mm:merge:b:$i" "b$i"
            }

            set base [expr {[clock microseconds] + 1000000}]
            set va [mm_payload $nodeA va]
            set vb [mm_payload $nodeB vb]
            $nodeA mvccrestore mm:merge:k1 0 $va [expr {$base + 100}] replace
            $nodeB mvccrestore mm:merge:k1 0 $vb [expr {$base + 200}] replace
            $nodeA mvccrestore mm:merge:k2 0 $va [expr {$base + 300}] replace
            $nodeB mvccrestore mm:merge:k2 0 $vb [expr {$base + 200}] replace
            $nodeA mvccrestore mm:merge:tomb_local 0 $va [expr {$base + 500}] replace
            $nodeA del mm:merge:tomb_local
            $nodeB mvccrestore mm:merge:tomb_local 0 $vb [expr {$base + 200}] replace
            $nodeA mvccrestore mm:merge:tomb_remote 0 $va [expr {$base + 100}] replace
            $nodeB mvccrestore mm:merge:tomb_remote 0 $vb [expr {$base + 600}] replace
            $nodeB del mm:merge:tomb_remote
            $nodeB mvccrestore mm:merge:only_b 0 $vb [expr {$base + 50}] replace

            set clock_before [status $nodeA mvcc_clock]
            set full_before [status $nodeB sync_full]
            $nodeB debug change-repl-id
            $nodeA replicaof $nodeB_host $nodeB_port
            wait_for_condition 100 100 {
                [status $nodeA master_link_status] eq {up}
            } else {
                fail "nodeA did not sync from nodeB"
            }
            assert_morethan [status $nodeB sync_full] $full_before

            for {set i 1} {$i <= 50} {incr i} {
                assert_equal "a$i" [$nodeA get "mm:merge:a:$i"]
                assert_equal "b$i" [$nodeA get "mm:merge:b:$i"]
            }
            assert_equal {vb} [$nodeA get mm:merge:k1]
            assert_equal {va} [$nodeA get mm:merge:k2]
            assert_equal 0 [$nodeA exists mm:merge:tomb_local]
            assert_equal 0 [$nodeA exists mm:merge:tomb_remote]
            assert_equal {vb} [$nodeA get mm:merge:only_b]
            assert_equal 103 [$nodeA dbsize]
            assert_morethan_equal [status $nodeA mvcc_clock] $clock_before
            assert_morethan_equal [status $nodeA mvcc_clock] [expr {$base + 600}]
            assert_equal 54 [$nodeB dbsize]
        }
    }

    test {MM full sync merge: a second full sync does not change the merged data} {
        set digest [$nodeA debug digest]
        $nodeA replicaof no one
        $nodeB debug change-repl-id
        $nodeA replicaof $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not sync from nodeB again"
        }
        assert_equal $digest [$nodeA debug digest]
        $nodeA replicaof no one
    }

    test {MM full sync merge: the peer clock table can still rehash when the merge reads it} {
        foreach count {1850 3700 7400} {
            foreach n [list $nodeA $nodeB] {
                $n replicaof no one
                $n flushall
            }
            $nodeA eval {for i=0,tonumber(ARGV[1])-1 do server.call('set','mm:tomb:'..i,'a') end} 0 $count
            after 2
            $nodeB eval {for i=0,tonumber(ARGV[1])-1 do server.call('set','mm:tomb:'..i,'b') server.call('del','mm:tomb:'..i) end} 0 $count
            $nodeB debug change-repl-id
            $nodeA replicaof $nodeB_host $nodeB_port
            wait_for_condition 100 100 {
                [status $nodeA master_link_status] eq {up}
            } else {
                fail "nodeA did not sync from nodeB ($count tombstones)"
            }
            assert_equal 0 [$nodeA dbsize]
            assert_equal [$nodeB debug digest] [$nodeA debug digest]
        }
        $nodeA replicaof no one
    }
}
}

proc mm_merge_setup {nodes} {
    foreach n $nodes {
        $n replicaof no one
        $n flushall
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set nodeA [srv -2 client]
    set nodeA_host [srv -2 host]
    set nodeA_port [srv -2 port]
    set nodeB [srv -1 client]
    set nodeB_host [srv -1 host]
    set nodeB_port [srv -1 port]
    set plain [srv 0 client]

    test {MM merge sync: a node keeps its own replication ID, and a merge with no change keeps the replicas} {
        mm_merge_setup [list $nodeA $nodeB]
        assert_equal 1 [status $nodeA mm_own_replid]
        $plain replicaof $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $plain master_link_status] eq {up}
        } else {
            fail "the plain replica did not connect"
        }
        set replid_a [status $nodeA master_replid]
        set full_a [status $nodeA sync_full]
        $nodeA replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "A did not sync from B"
        }
        assert_equal 0 [status $nodeA mm_merge_changes_last]
        assert_equal $replid_a [status $nodeA master_replid]
        assert {[status $nodeA master_replid] ne [status $nodeB master_replid]}
        after 1000
        assert_equal $full_a [status $nodeA sync_full]
        assert_equal {up} [status $plain master_link_status]
    }

    test {MM merge sync: a merge with changes gives a new replication ID, and a plain replica gets the merged data} {
        $nodeA replicaof remove $nodeB_host $nodeB_port
        $nodeA replicaof no one
        $nodeA set mm:merge:own:a va
        wait_for_condition 100 50 {
            [$plain get mm:merge:own:a] eq {va}
        } else {
            fail "the plain replica did not get the write of A"
        }
        for {set i 1} {$i <= 20} {incr i} {
            $nodeB set "mm:merge:own:b:$i" "b$i"
        }
        set replid_a [status $nodeA master_replid]
        set changes_before [status $nodeA mm_merge_replid_changes]
        $nodeA replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [$nodeA get mm:merge:own:b:20] eq {b20}
        } else {
            fail "A did not merge the data of B"
        }
        assert_morethan [status $nodeA mm_merge_changes_last] 0
        assert_equal [expr {$changes_before + 1}] [status $nodeA mm_merge_replid_changes]
        assert {[status $nodeA master_replid] ne $replid_a}
        assert {[status $nodeA master_replid] ne [status $nodeB master_replid]}
        wait_for_condition 100 100 {
            [status $plain master_link_status] eq {up} && [$plain get mm:merge:own:b:20] eq {b20}
        } else {
            fail "the plain replica did not get the merged data"
        }
        assert_equal {va} [$plain get mm:merge:own:a]
        assert_equal [$nodeA debug digest] [$plain debug digest]
        verify_log_message -2 "*MM merge: * changes. New replication ID*" 0
    }

    test {MM merge sync: two nodes that add each other at the same time do not sync without end} {
        $plain replicaof no one
        mm_merge_setup [list $nodeA $nodeB]
        for {set i 1} {$i <= 20} {incr i} {
            $nodeA set "mm:merge:both:a:$i" "a$i"
            $nodeB set "mm:merge:both:b:$i" "b$i"
        }
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [$nodeA dbsize] == 40 && [$nodeB dbsize] == 40
        } else {
            fail "the nodes did not converge"
        }
        wait_for_condition 50 100 {
            [status $nodeA connected_slaves] == 1 && [status $nodeB connected_slaves] == 1
        } else {
            fail "the replica links did not come back"
        }
        after 1000
        set full_a [status $nodeA sync_full]
        set full_b [status $nodeB sync_full]
        after 3000
        assert_equal $full_a [status $nodeA sync_full]
        assert_equal $full_b [status $nodeB sync_full]
        assert_equal {up} [status $nodeA master_link_status]
        assert_equal {up} [status $nodeB master_link_status]
        wait_for_digest_match [list $nodeA $nodeB]
        assert {[status $nodeA master_replid] ne [status $nodeB master_replid]}
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set primary [srv -1 client]
    set primary_host [srv -1 host]
    set primary_port [srv -1 port]
    set replica [srv 0 client]

    test {MM merge sync: a replica that turns on multi-master stops using the replication ID of its primary} {
        $replica replicaof $primary_host $primary_port
        wait_for_condition 100 100 {
            [status $replica master_link_status] eq {up}
        } else {
            fail "the replica did not connect"
        }
        assert_equal [status $primary master_replid] [status $replica master_replid]
        assert_equal 0 [status $replica mm_own_replid]
        $replica config set active-replica yes
        $replica config set multi-master yes
        assert_equal 1 [status $replica mm_own_replid]
        assert {[status $replica master_replid] ne [status $primary master_replid]}
        $replica config set multi-master no
        assert_equal 0 [status $replica mm_own_replid]
    }

    test {MM merge sync: the own replication ID is kept after a restart} {
        $replica replicaof no one
        $replica config set multi-master yes
        $replica set mm:own:restart v
        $replica config rewrite
        $replica save
        set replid [status $replica master_replid]
        restart_server 0 true false
        set replica [srv 0 client]
        assert_equal 1 [status $replica mm_own_replid]
        assert_equal $replid [status $replica master_replid2]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} forkless-infrastructure-enabled yes forkless-policy prefer-forkless}} {
    test {MM merge: with multi-master a save is fork-based, also with forkless-policy prefer-forkless} {
        r set mm:forkless:a 1
        r bgsave
        waitForBgsave r
        assert_equal forkless [s rdb_last_bgsave_type]

        r config set active-replica yes
        r config set multi-master yes
        r set mm:forkless:b 1
        r bgsave
        waitForBgsave r
        assert_equal fork [s rdb_last_bgsave_type]
        verify_log_message 0 "*multi-master needs a fork-based save*" 0
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no appendonly yes aof-use-rdb-preamble yes repl-diskless-load disabled}} {
    set primary [srv -1 client]
    set primary_host [srv -1 host]
    set primary_port [srv -1 port]
    set replica [srv 0 client]

    test {MM merge: after a disk-based sync with merge, the AOF has the merged data, not an old local RDB file} {
        $primary set mm:aof:primary p
        $replica set mm:aof:local l
        $replica save
        wait_for_condition 100 100 {
            [s 0 aof_rewrite_in_progress] == 0 && [s 0 aof_rewrite_scheduled] == 0
        } else {
            fail "the first AOF rewrite of the replica did not finish"
        }

        $replica replicaof $primary_host $primary_port
        wait_for_condition 100 100 {
            [s 0 master_link_status] eq {up} && [$replica get mm:aof:primary] eq {p}
        } else {
            fail "the replica did not sync from the primary"
        }
        assert_equal l [$replica get mm:aof:local]
        wait_for_condition 100 100 {
            [s 0 aof_rewrite_in_progress] == 0 && [s 0 aof_rewrite_scheduled] == 0
        } else {
            fail "the AOF rewrite after the sync did not finish"
        }

        $replica debug loadaof
        assert_equal p [$replica get mm:aof:primary]
        assert_equal l [$replica get mm:aof:local]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes}} {
    test {MM: the clock digest is the same after a restart (clock tables of different sizes)} {
        foreach count {1850 3700} {
            r flushall
            r eval {for i=0,tonumber(ARGV[1])-1 do server.call('set','mm:rehash:'..i,'v') end} 0 $count
            set digest [status r mm_digest]
            r save
            restart_server 0 true false
            assert_equal $count [r dbsize]
            assert_equal $digest [status r mm_digest]
        }
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B_host [srv 0 host]
    set B_port [srv 0 port]

    test {MM restart: the frames of a peer that arrive while the node loads its RDB wait for the end of the load} {
        $A replicaof add $B_host $B_port
        $B replicaof add $A_host $A_port
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        set n 3000
        for {set i 0} {$i < $n} {incr i} { $A set k:$i v0 }
        wait_for_condition 100 100 {
            [$B dbsize] == $n
        } else {
            fail "the keys did not replicate"
        }
        $B config set key-load-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        $B config rewrite
        $B save
        restart_server 0 false false 1 now
        set B [srv 0 client]
        set loading_seen 0
        set i 0
        set deadline [expr {[clock milliseconds] + 60000}]
        while {1} {
            $A set k:[expr {$i % $n}] v1
            incr i
            if {[catch {[srv 0 client] ping} e]} {
                if {[string match {*LOADING*} $e]} {set loading_seen 1}
                if {[clock milliseconds] > $deadline} {fail "the node did not start after the load: $e"}
                after 5
                continue
            }
            break
        }
        set B [srv 0 client]
        assert_equal 1 $loading_seen
        $B config set key-load-delay 0
        $B config set loading-process-events-interval-bytes 2097152
        $B config rewrite
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up} && [$A debug digest] eq [$B debug digest]
        } else {
            fail "the nodes differ after the restart"
        }
        assert_equal $n [$B dbsize]
        assert_equal 0 [count_log_message 0 "Duplicated key"]
    }
}
}
