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

            set base [expr {[clock microseconds] + 100000}]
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
        set digest [dataset_digest $nodeA]
        $nodeA replicaof no one
        $nodeB debug change-repl-id
        $nodeA replicaof $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not sync from nodeB again"
        }
        assert_equal $digest [dataset_digest $nodeA]
        $nodeA replicaof no one
    }

    # The time in ms of the day of the first line of the log of the server at srv_idx after from_line with the pattern.
    proc mm_merge_log_ms {srv_idx from_line pattern} {
        set fp [open [srv $srv_idx stdout] r]
        set n 0
        set ms {}
        while {[gets $fp line] >= 0} {
            incr n
            if {$n <= $from_line || ![string match $pattern $line]} continue
            if {[regexp { (\d+):(\d+):(\d+)\.(\d+) } $line -> h m sec milli]} {
                set ms [expr {(([scan $h %d] * 60 + [scan $m %d]) * 60 + [scan $sec %d]) * 1000 + [scan $milli %d]}]
                break
            }
        }
        close $fp
        return $ms
    }

    # A multi-master node loads the RDB that the bio thread downloaded in the next serverCron(), not in the next
    # replicationCron() (up to 1 s later).
    test {MM full sync merge: the RDB that the bio thread downloads loads at once} {
        $nodeA config set repl-diskless-load disabled
        $nodeA config set hz 100
        for {set round 0} {$round < 3} {incr round} {
            $nodeA replicaof no one
            set from [count_log_lines -1]
            $nodeB debug change-repl-id
            $nodeA replicaof $nodeB_host $nodeB_port
            wait_for_condition 100 100 {
                [status $nodeA master_link_status] eq {up}
            } else {
                fail "nodeA did not sync from nodeB"
            }
            wait_for_log_messages -1 {"*detected RDB download completion in Bio thread*"} $from 100 50
            set done [mm_merge_log_ms -1 $from "*Done downloading RDB*"]
            set load [mm_merge_log_ms -1 $from "*detected RDB download completion in Bio thread*"]
            assert_lessthan [expr {($load - $done + 86400000) % 86400000}] 200
        }
        $nodeA replicaof no one
        $nodeA config set hz 10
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
            assert_equal [dataset_digest $nodeB] [dataset_digest $nodeA]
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
        assert_equal [dataset_digest $nodeA] [dataset_digest $plain]
        verify_log_message -2 "*MM merge: * changes. New replication ID*" 0
    }

    test {MM merge: the table of the keys on hold of a large merge is freed in the lazy free thread} {
        catch {$nodeA replicaof remove $nodeB_host $nodeB_port}
        mm_merge_setup [list $nodeA $nodeB]
        for {set i 1} {$i <= 300} {incr i} {
            $nodeA hset "mm:merge:hold:$i" a 1
            $nodeB hset "mm:merge:hold:$i" b 2
        }
        set lazy [s -2 lazyfreed_objects]
        set frees [status $nodeA mm_merge_hold_lazy_frees]
        $nodeA replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [$nodeA hget mm:merge:hold:300 b] eq {2}
        } else {
            fail "A did not merge the data of B"
        }
        wait_for_condition 100 50 {
            [status $nodeA mm_merge_hold_lazy_frees] == $frees + 1 && [s -2 lazyfreed_objects] >= $lazy + 300
        } else {
            fail "the table of the keys on hold was not freed in the lazy free thread"
        }
        assert_equal {a b} [lsort [$nodeA hkeys mm:merge:hold:1]]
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
        assert_equal {} [$replica info multimaster]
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

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} appendonly yes appendfsync always aof-replication-offset yes}} {
    set primary [srv -1 client]
    set primary_host [srv -1 host]
    set primary_port [srv -1 port]
    set node [srv 0 client]

    test {MM merge sync: after a restart from the AOF, the replication ID of the primary is not used with multi-master} {
        $node replicaof $primary_host $primary_port
        wait_for_condition 100 100 {
            [status $node master_link_status] eq {up} && [status $node aof_rewrite_in_progress] == 0
        } else {
            fail "the node did not connect"
        }
        $primary set mm:aof:id v
        wait_for_condition 100 100 {
            [$node get mm:aof:id] eq {v} && [status $primary master_repl_offset] == [status $node master_repl_offset]
        } else {
            fail "the node did not get the write"
        }
        set primary_replid [status $primary master_replid]
        exec kill -9 [srv 0 pid]
        set fd [open [srv 0 config_file] a]
        puts $fd "active-replica yes"
        puts $fd "multi-master yes"
        close $fd
        restart_server 0 true false
        set node [srv 0 client]
        verify_log_message 0 "*Restored replication ID $primary_replid*" 0
        verify_log_message 0 "*Multi-master: the replication ID in the RDB can be shared with other nodes*" 0
        assert_equal 1 [status $node mm_own_replid]
        assert {[status $node master_replid] ne $primary_replid}
        assert {[status $node master_replid2] ne $primary_replid}
        assert_equal v [$node get mm:aof:id]
    }

    test {MM merge sync: the own replication ID is kept after a restart from the AOF} {
        $node bgrewriteaof
        waitForBgrewriteaof $node
        $node set mm:aof:own v
        set replid [status $node master_replid]
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set node [srv 0 client]
        verify_log_message 0 "*Restored replication ID $replid*" 0
        assert_equal 1 [status $node mm_own_replid]
        assert_equal $replid [status $node master_replid2]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} forkless-infrastructure-enabled yes forkless-policy prefer-forkless}} {
    test {MM merge: with multi-master a save uses forkless-policy, as without it} {
        r set mm:forkless:a 1
        r bgsave
        waitForBgsave r
        assert_equal forkless [s rdb_last_bgsave_type]

        r config set active-replica yes
        r config set multi-master yes
        r set mm:forkless:b 1
        r bgsave
        waitForBgsave r
        assert_equal forkless [s rdb_last_bgsave_type]
        assert_equal 0 [s total_forks]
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
            [status $B master_link_status] eq {up} && [dataset_digest $A] eq [dataset_digest $B]
        } else {
            fail "the nodes differ after the restart"
        }
        assert_equal $n [$B dbsize]
        assert_equal 0 [count_log_message 0 "Duplicated key"]
    }
}
}

# A command as RESP, for a raw connection.
proc mm_resp {args} {
    set out "*[llength $args]\r\n"
    foreach a $args { append out "\$[string length $a]\r\n$a\r\n" }
    return $out
}

# DEBUG RELOAD while the links are up, on a node of a mesh and on a plain replica of a multi-master node. The frames of
# the primary link, of the peer links and of a replica link (RREPLAY and MVCCSTATE run during a load) wait for the end
# of the load: a frame could make a key that the load adds later ("Duplicated key found in RDB file").
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set R [srv 0 client]
    set A_host [srv -2 host]
    set A_port [srv -2 port]
    set B_host [srv -1 host]
    set B_port [srv -1 port]
    $A select 9
    $B select 9
    $R select 9
    set n 2000

    test {MM DEBUG RELOAD: the frames of the primary link and of the peer link wait for the end of the load} {
        $A replicaof add $B_host $B_port
        $B replicaof add $A_host $A_port
        $R replicaof $A_host $A_port
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} &&
            [status $R master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        $A eval {for i=0,tonumber(ARGV[1])-1 do server.call('set','rl:'..i,'v0') end} 0 $n
        wait_for_condition 100 100 {
            [$B dbsize] == $n && [$R dbsize] == $n
        } else {
            fail "the keys did not replicate"
        }
        set sleeper [valkey_deferring_client -2]
        $B config set key-load-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        set rd [valkey_deferring_client -1]
        $rd debug reload
        set j 0
        lassign [mm_load_commands_probe $B {
            for {set w 0} {$w < 20 && $j < 400} {incr w} { $A set rl:$j v1; incr j }
            if {$j == 400} { $sleeper debug sleep 4; incr j }
        }] first last
        assert_equal OK [$rd read]
        $rd close
        assert {$first >= 0}
        assert_equal $first $last
        assert_equal 401 $j
        assert_equal v1 [$B get rl:399]
        assert_equal OK [$sleeper read]
        $sleeper close
        $B config set key-load-delay 0
        $B config set loading-process-events-interval-bytes 2097152
        wait_for_digest_match [list $A $B $R]
        assert_equal 0 [count_log_message -1 "Duplicated key"]
    }

    test {MM DEBUG RELOAD: on a plain replica of a multi-master node the frames of the primary link wait for the end of the load} {
        set sleeper [valkey_deferring_client -2]
        $R config set key-load-delay 1000
        $R config set loading-process-events-interval-bytes 1024
        set rd [valkey_deferring_client 0]
        $rd debug reload
        set j 0
        lassign [mm_load_commands_probe $R {
            for {set w 0} {$w < 20 && $j < 400} {incr w} { $A set rl:$j v2; incr j }
            if {$j == 400} { $sleeper debug sleep 4; incr j }
        }] first last
        assert_equal OK [$rd read]
        $rd close
        assert {$first >= 0}
        assert_equal $first $last
        assert_equal 401 $j
        assert_equal v2 [$R get rl:399]
        assert_equal OK [$sleeper read]
        $sleeper close
        $R config set key-load-delay 0
        $R config set loading-process-events-interval-bytes 2097152
        wait_for_digest_match [list $A $B $R]
        assert_equal 0 [count_log_message 0 "Duplicated key"]
    }

}
}
}

# A replica link of a node without peers: only the replica link has frames that wait.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set B [srv 0 client]
    $B select 9
    set n 2000

    test {MM DEBUG RELOAD: the frames of a replica link wait for the end of the load} {
        $B eval {for i=0,tonumber(ARGV[1])-1 do server.call('set','rl:'..i,'v0') end} 0 $n
        set s [attach_to_replication_stream]
        set o 7777777777777777777777777777777777777777
        set ts [expr {[clock microseconds] * 1000}]
        $B config set key-load-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        set rd [valkey_deferring_client]
        $rd debug reload
        set j 0
        lassign [mm_load_commands_probe $B {
            for {set w 0} {$w < 20} {incr w} {
                incr j
                puts -nonewline $s [mm_resp RREPLAY $o 9 $j [expr {$ts + $j}] SET rl:[expr {$j % $n}] v3]
            }
            flush $s
        }] first last
        assert_equal OK [$rd read]
        $rd close
        $B config set key-load-delay 0
        $B config set loading-process-events-interval-bytes 2097152
        assert {$first >= 0}
        assert_equal $first $last
        assert_morethan $j 100
        wait_for_condition 100 100 {
            [$B get rl:[expr {$j % $n}]] eq {v3}
        } else {
            fail "the frames of the replica link were not applied after the load"
        }
        close $s
        assert_equal 0 [count_log_message 0 "Duplicated key"]
    }
}

# The merge load of a full sync: the frames of a replica link wait for the end of the load, as the frames of the peer
# links do. A has the data of B, so the merge changes nothing and B keeps its replicas. B sends no data covers: with
# them A leaves out all keys of B, and the merge load is too short for the probe.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    $A select 9
    $B select 9

    test {MM merge: the frames of a replica link wait for the end of the merge load} {
        set n 2000
        $B eval {for i=0,tonumber(ARGV[1])-1 do server.call('set','ml:b:'..i,'v') end} 0 $n
        $A replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [$A dbsize] == $n
        } else {
            fail "A did not sync from B"
        }
        set s [attach_to_replication_stream_on_connection 0]
        set o 7777777777777777777777777777777777777777
        set ts [expr {[clock microseconds] * 1000}]
        $B config set key-load-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        $B debug mm-merge-cover-off 1
        $B replicaof add [srv -1 host] [srv -1 port]
        set j 0
        lassign [mm_load_commands_probe $B {
            for {set w 0} {$w < 20} {incr w} {
                incr j
                puts -nonewline $s [mm_resp RREPLAY $o 9 $j [expr {$ts + $j}] SET ml:r:$j v]
            }
            flush $s
            after 1
        }] first last
        $B debug mm-merge-cover-off 0
        $B config set key-load-delay 0
        $B config set loading-process-events-interval-bytes 2097152
        assert {$first >= 0}
        assert_equal $first $last
        assert_morethan $j 100
        wait_for_condition 100 100 {
            [status $B mm_merge_in_progress] == 0 && [$B dbsize] == $n + $j
        } else {
            fail "the merge or the frames of the replica link did not end"
        }
        assert_equal 0 [status $B mm_merge_changes_last]
        close $s
        wait_for_digest_match [list $A $B]
        assert_equal 0 [count_log_message 0 "Duplicated key"]
    }
}
}

# Probe a node during a full sync with merge until done_script is true: INFO, and (if check is 1) DEBUG MM-DIGEST-CHECK
# while INFO shows the merge. Return {done seen max_ms refused}: seen is 1 if an INFO showed the merge, max_ms the
# longest wait of an INFO or a DEBUG MM-DIGEST-CHECK (a step that blocks the event loop can occur during each of the
# two), refused 1 if DEBUG MM-DIGEST-CHECK was refused because of the merge. A DEBUG MM-DIGEST-CHECK just after the
# end of the merge checks all keys: with millions of keys it takes seconds, so such a test uses check 0.
# A line of the server log can wait for seconds on a busy disk. That is not a step of the merge, so max_ms is without the
# longest time of a turn in log writes (latency event mm-log-write). A stop of 400 ms or more prints the latency events.
proc mm_merge_probe_loop {B done_script {check 1}} {
    set seen 0
    set max_ms 0
    set refused 0
    set done 0
    $B config set latency-monitor-threshold 20
    $B latency reset
    set deadline [expr {[clock milliseconds] + 120000}]
    while {[clock milliseconds] < $deadline} {
        set t [clock milliseconds]
        set info [$B info replication multimaster]
        set d [expr {[clock milliseconds] - $t}]
        if {$d > $max_ms} { set max_ms $d }
        if {[string match {*mm_merge_in_progress:1*} $info]} {
            set seen 1
            if {$check} {
                set t [clock milliseconds]
                set rc [catch {$B debug mm-digest-check} e]
                set d [expr {[clock milliseconds] - $t}]
                if {$d > $max_ms} { set max_ms $d }
                if {$rc && [string match {*merge is in progress*} $e]} { set refused 1 }
            }
        }
        if {[string match {*master_link_status:up*} $info] && [string match {*mm_merge_in_progress:0*} $info] &&
            [uplevel 1 $done_script]} {
            set done 1
            break
        }
    }
    set events [$B latency latest]
    $B config set latency-monitor-threshold 0
    if {$max_ms >= 400} { puts "A stop of $max_ms ms, latency events (name, time, last, max): $events" }
    foreach e $events {
        if {[lindex $e 0] eq {mm-log-write}} { set max_ms [expr {max(0, $max_ms - [lindex $e 3])}] }
    }
    list $done $seen $max_ms $refused
}

# A full sync merge of small keys: key-load-delay makes each key of the load take 1 ms, and the RDB is smaller than
# loading-process-events-interval-bytes, so only the merge load processes events between the keys, and it checks the
# time after each key, not after 1024 keys. The watchdog does
# not fire in the merge (each event step of a merge starts its timer again), DEBUG MM-DIGEST-CHECK is refused during
# the merge, and the lazy free thread frees the key clocks of the peer RDB (the merge of each key: a bulk load takes
# them as a whole, DEBUG MM-MERGE-PER-KEY).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: each key of a merge load processes events, and the watchdog does not fire in the merge} {
        set n 4000
        $A eval {for i=1,tonumber(ARGV[1]) do server.call('set','mmy:'..i,'v') end} 0 $n
        $B config set key-load-delay 1000
        $B config set watchdog-period 1000
        $B debug mm-merge-per-key 1
        set watchdogs [count_log_message 0 "WATCHDOG TIMER EXPIRED"]
        set freed [s 0 lazyfreed_objects]
        $B replicaof add $A_host $A_port
        lassign [mm_merge_probe_loop $B {expr {[$B dbsize] == $n}}] done seen max_ms refused
        $B config set watchdog-period 0
        $B config set key-load-delay 0
        $B debug mm-merge-per-key 0
        assert_equal 1 $done
        assert_equal 1 $seen
        assert_equal 1 $refused
        if {!$::valgrind} { assert_lessthan $max_ms 400 }
        assert_equal $watchdogs [count_log_message 0 "WATCHDOG TIMER EXPIRED"]
        wait_for_condition 50 100 {
            [s 0 lazyfreed_objects] - $freed >= $n
        } else {
            fail "the lazy free thread did not free the key clocks of the peer RDB"
        }
        assert_equal OK [$B debug mm-digest-check]
    }
}
}

# A random string of 96 MB: LZF does not compress it.
proc mm_merge_big_value {} {
    set words {}
    for {set i 0} {$i < 262144} {incr i} { lappend words [expr {int(rand() * 4294967296) - 2147483648}] }
    string repeat [binary format i* $words] 96
}

# Both nodes have one large string with the same clock. The merge compares the two values in place: the digests and
# DUMP payloads (LZF and CRC) of both values stop the event loop for more than a second. In the second test the peer
# has the higher GC floor of the logs of partial writes and no log, so the peer value wins and the merge checks if it
# changes the local value: the merge undoes the APPEND of the local log first, so the local value is shorter, and the
# merge counts one change.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: a large value that both nodes have with the same clock is compared without LZF} {
        $B replicaof add $A_host $A_port
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up}
        } else {
            fail "B did not connect"
        }
        $A set mmbig [mm_merge_big_value]
        wait_for_condition 300 100 {
            [$B strlen mmbig] == 96 * 1048576
        } else {
            fail "the value did not replicate"
        }
        assert_equal [$A debug digest-value mmbig] [$B debug digest-value mmbig]
        $B replicaof no one
        $B debug mm-merge-cover-off 1
        $A debug change-repl-id
        $B replicaof add $A_host $A_port
        lassign [mm_merge_probe_loop $B {expr {[$B strlen mmbig] == 96 * 1048576}}] done seen max_ms refused
        assert_equal 1 $done
        assert_equal 1 $seen
        if {!$::valgrind} { assert_lessthan $max_ms 400 }
        assert_equal 0 [status $B mm_merge_changes_last]
        assert_equal [$A debug digest-value mmbig] [$B debug digest-value mmbig]
        assert_equal OK [$B debug mm-digest-check]
    }

    test {MM merge: a large value that the side with the higher GC floor gives is compared without LZF} {
        foreach n [list $A $B] { $n debug mm-gc-pause 1 }
        $A del mmbig
        $A set mmbig2 [mm_merge_big_value]
        $A append mmbig2 x
        wait_for_condition 300 100 {
            [$B strlen mmbig2] == 96 * 1048576 + 1
        } else {
            fail "the value did not replicate"
        }
        assert_morethan [status $B mm_ops_entries] 0
        assert_equal [$A debug digest-value mmbig2] [$B debug digest-value mmbig2]
        assert_equal OK [$A debug mm-ops-gc [clock microseconds]]
        assert_equal 0 [status $A mm_ops_entries]
        $B replicaof no one
        $B debug mm-merge-cover-off 1
        $A debug change-repl-id
        $B replicaof add $A_host $A_port
        lassign [mm_merge_probe_loop $B {expr {[$B strlen mmbig2] == 96 * 1048576 + 1}}] done seen max_ms refused
        foreach n [list $A $B] { $n debug mm-gc-pause 0 }
        assert_equal 1 $done
        assert_equal 1 $seen
        if {!$::valgrind} { assert_lessthan $max_ms 400 }
        assert_equal 1 [status $B mm_merge_changes_last]
        assert_equal [$A debug digest-value mmbig2] [$B debug digest-value mmbig2]
        assert_equal OK [$B debug mm-digest-check]
    }
}
}

# Both nodes have one large string and one large list that they wrote before multi-master was on: neither side has a
# clock. The merge compares the two values in place: the digests (SHA1 of each list element) and the DUMP payloads of
# both values stop the event loop for more than a second.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: a large value that both nodes have without a clock is compared without digest and LZF} {
        set v [mm_merge_big_value]
        $A set mmbig $v
        $B set mmbig $v
        unset v
        foreach n [list $A $B] {
            $n eval {for i=1,2000000 do server.call('rpush','mmlist',i..'xxxxxxxxxx') end} 0
        }
        foreach n [list $A $B] {
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
            $n config set repl-diskless-sync-delay 0
        }
        $B replicaof add $A_host $A_port
        lassign [mm_merge_probe_loop $B {expr {[$B strlen mmbig] == 96 * 1048576}}] done seen max_ms refused
        assert_equal 1 $done
        assert_equal 1 $seen
        if {!$::valgrind} { assert_lessthan $max_ms 400 }
        assert_equal [$A debug digest-value mmbig mmlist] [$B debug digest-value mmbig mmlist]
        assert_equal 2000000 [$B llen mmlist]
        assert_equal OK [$B debug mm-digest-check]
    }
}
}

# The merge of a full sync is a part of the load: a key whose TTL ended, and that no command read (active expire is
# off), does not expire in the merge. It expires after the merge, with the merged elements and the merged TTL.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]

    test {MM merge: a key whose TTL ended does not expire in the merge, and expires after it on each node} {
        foreach n [list $A $B] { $n debug set-active-expire 0 }
        $A hset mm:mtl f a h c
        $B hset mm:mtl g b
        $B pexpire mm:mtl 200
        after 300
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up} && [status $B master_sync_in_progress] == 0
        } else {
            fail "B did not merge the data of A"
        }
        assert_equal 1 [$B dbsize]
        assert_equal OK [$B debug mm-digest-check]
        assert_equal 0 [$B exists mm:mtl]
        wait_for_condition 100 100 {
            [$A dbsize] == 0 && [$B dbsize] == 0
        } else {
            fail "a node keeps the expired key: A=[$A dbsize] B=[$B dbsize]"
        }
        wait_for_digest_match [list $A $B]
    }
}
}

# A disk-based full sync with merge does not flush the received RDB file to the disk: the file is merged and removed.
# The fsync shim makes each fsync take 3 seconds.
set mm_fsync_file [tmpfile fsync_delay]
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server_with_fsync_delay $mm_fsync_file {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: a disk-based merge does not flush the received RDB file in the event loop} {
        $A eval {for i=1,1000 do server.call('set','mmf:'..i,'v') end} 0
        mm_fsync_delay_set $mm_fsync_file 3000000
        $B replicaof add $A_host $A_port
        lassign [mm_merge_probe_loop $B {expr {[$B dbsize] == 1000}}] done seen max_ms refused
        mm_fsync_delay_set $mm_fsync_file 0
        assert_equal 1 $done
        if {!$::valgrind} { assert_lessthan $max_ms 1500 }
        verify_log_message 0 "*Merging DB in memory (multi-master)*" 0
    }
}
}

# A full sync merge of 2 million strings and 1 million hashes that both nodes have: the steps after the load (the
# digest of the key clocks of all keys, the free of the key clocks and of the element clocks of the peer RDB) take
# more than 500 ms each without events.
start_server {tags {"repl external:skip large-memory"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: each step of a full sync merge of 3 million keys processes events} {
        for {set i 0} {$i < 2000000} {incr i 500000} {
            $A eval {for i=tonumber(ARGV[1]),tonumber(ARGV[1])+499999 do server.call('set','mml:'..i,'v') end} 0 $i
        }
        for {set i 0} {$i < 1000000} {incr i 500000} {
            $A eval {for i=tonumber(ARGV[1]),tonumber(ARGV[1])+499999 do server.call('hset','mmh:'..i,'f1','v','f2','w') end} 0 $i
        }
        set n [$A dbsize]
        $B replicaof add $A_host $A_port
        wait_for_condition 600 100 {
            [status $B mm_merge_in_progress] == 0 && [status $B master_link_status] eq {up} && [$B dbsize] == $n
        } else {
            fail "the first sync did not end"
        }
        $B replicaof no one
        $B debug mm-merge-cover-off 1
        $A debug change-repl-id
        $B config set watchdog-period 1000
        set watchdogs [count_log_message 0 "WATCHDOG TIMER EXPIRED"]
        $B replicaof add $A_host $A_port
        lassign [mm_merge_probe_loop $B {expr {[$B dbsize] == $n}} 0] done seen max_ms refused
        $B config set watchdog-period 0
        assert_equal 1 $done
        assert_equal 1 $seen
        if {!$::valgrind} { assert_lessthan $max_ms 400 }
        assert_equal $watchdogs [count_log_message 0 "WATCHDOG TIMER EXPIRED"]
        assert_equal 0 [status $B mm_merge_changes_last]
        assert_equal [status $A mm_digest] [status $B mm_digest]
        assert_equal OK [$B debug mm-digest-check]
    }
}
}

# A merge with changes is not in the AOF until the AOF rewrite after it. Cluster A: R0 (AOF with replication offsets)
# and its replica R1. Cluster B: R2 and its replica R3.
mm_start_two_clusters 1 1 1 1 {tags {"repl external:skip cluster"}} {
    test "MM cluster: a restart from the AOF before the rewrite of a merge does not let the replica continue" {
        R 1 CONFIG SET cluster-replica-no-failover yes
        R 1 READONLY
        R 0 CONFIG SET appendonly yes
        wait_for_condition 100 100 {
            [s 0 aof_rewrite_in_progress] == 0 && [s 0 aof_rewrite_scheduled] == 0 && [s 0 aof_enabled] == 1
        } else {
            fail "the AOF of R0 is not on"
        }
        R 0 CONFIG SET aof-replication-offset yes
        R 0 CONFIG SET appendfsync always
        R 0 SET a:0 va0
        R 0 CONFIG SET rdb-key-save-delay 1000000
        for {set i 1} {$i <= 3} {incr i} {
            R 0 BGREWRITEAOF
            wait_for_condition 100 50 {
                [s 0 aof_rewrite_in_progress] == 1
            } else {
                fail "no AOF rewrite"
            }
            exec kill -9 [get_child_pid 0]
            wait_for_condition 100 50 {
                [s 0 aof_rewrite_in_progress] == 0
            } else {
                fail "the AOF rewrite did not stop"
            }
        }
        R 0 CONFIG SET rdb-key-save-delay 0
        for {set i 0} {$i < 50} {incr i} {
            R 2 SET "b:$i" "vb$i"
        }
        set merges [s 0 mm_cluster_merges]
        mm_two_clusters_connect 1 1 1 1
        wait_for_condition 200 50 {
            [s 0 mm_cluster_merges] > $merges && [R 0 GET b:49] eq "vb49"
        } else {
            fail "no merge on R0"
        }
        wait_for_condition 200 50 {
            [s -1 master_link_status] eq {up} && [R 1 GET b:49] eq "vb49"
        } else {
            fail "R1 does not have the merged keys"
        }
        assert_equal 0 [s 0 aof_rewrite_in_progress]
        R 0 SET a:1 va1
        wait_for_condition 100 50 {
            [R 1 GET a:1] eq "va1" && [s 0 master_repl_offset] == [s -1 master_repl_offset]
        } else {
            fail "R1 did not get the write after the merge"
        }
        R 0 CONFIG REWRITE
        exec kill -9 [srv -3 pid]
        exec kill -9 [srv -2 pid]
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        wait_for_condition 200 100 {
            [s -1 master_link_status] eq {up}
        } else {
            fail "R1 did not sync with R0 after the restart"
        }
        assert_equal 0 [s 0 sync_partial_ok]
        assert_equal [R 0 DBSIZE] [R 1 DBSIZE]
        assert_equal {} [R 1 GET b:49]
        restart_server -2 true false
        restart_server -3 true false
    }
} 0

proc mm_first_contact_state {nodes} {
    lmap n $nodes {list [$n dbsize] [status $n mm_digest] [status $n mm_status] [status $n mm_repair_queue]}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 2}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 2}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 2}} {
    set nodeA [srv -2 client]
    set nodeB [srv -1 client]
    set nodeC [srv 0 client]
    set nodes [list $nodeA $nodeB $nodeC]
    set addrs [list [srv -2 host] [srv -2 port] [srv -1 host] [srv -1 port] [srv 0 host] [srv 0 port]]
    foreach {i j} {0 1 0 2 1 0 1 2 2 0 2 1} {
        [lindex $nodes $i] replicaof add [lindex $addrs [expr {2 * $j}]] [lindex $addrs [expr {2 * $j + 1}]]
    }

    test {MM merge: a new upstream of a node that has a primary gets the writes of that node from before the link} {
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {status $n master_link_status}]] eq {up}
        } else {
            fail "the mesh did not come up"
        }
        foreach k {1 2 3} {$nodeA set fc:base:$k v$k}
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {3}
        } else {
            fail "the base keys did not get to all nodes"
        }
        $nodeC replicaof remove [lindex $addrs 0] [lindex $addrs 1]
        $nodeC replicaof remove [lindex $addrs 2] [lindex $addrs 3]
        $nodeA replicaof remove [lindex $addrs 4] [lindex $addrs 5]
        $nodeB replicaof remove [lindex $addrs 4] [lindex $addrs 5]
        for {set k 0} {$k < 40} {incr k} {
            $nodeA set fc:a:$k a$k
            $nodeC set fc:c:$k c$k
        }
        $nodeA del fc:base:1
        $nodeC set fc:base:2 c
        wait_for_condition 100 100 {
            [$nodeB dbsize] == 42 && [$nodeB get fc:a:39] eq {a39}
        } else {
            fail "B did not get the writes of A"
        }
        assert_equal 43 [$nodeC dbsize]
        assert_equal {} [$nodeA get fc:c:0]
        $nodeA replicaof add [lindex $addrs 4] [lindex $addrs 5]
        $nodeB replicaof add [lindex $addrs 4] [lindex $addrs 5]
        $nodeC replicaof add [lindex $addrs 0] [lindex $addrs 1]
        $nodeC replicaof add [lindex $addrs 2] [lindex $addrs 3]
        wait_for_condition 300 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {82} &&
            [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
            [lsort -unique [lmap n $nodes {status $n mm_status}]] eq {ok} &&
            [lsort -unique [lmap n $nodes {status $n mm_repair_queue}]] eq {0}
        } else {
            fail "the nodes did not converge after the new upstreams: [mm_first_contact_state $nodes]"
        }
        foreach n $nodes {
            for {set k 0} {$k < 40} {incr k} {
                assert_equal a$k [$n get fc:a:$k]
                assert_equal c$k [$n get fc:c:$k]
            }
            assert_equal 0 [$n exists fc:base:1]
            assert_equal c [$n get fc:base:2]
            assert_equal v3 [$n get fc:base:3]
        }
        assert_morethan [status $nodeC mm_first_contact_requests] 0
        after 3000
        foreach n $nodes {assert_equal ok [status $n mm_status]}
    }
}
}
}

proc mm_fc_setup_state {nodes} {
    lmap n $nodes {list [$n dbsize] [status $n mm_digest] [status $n mm_repair_queue] [status $n mm_merge_in_progress] [status $n sync_full] [status $n mm_merge_replid_changes]}
}

# 1 when the nodes have the same data, no queued sync and no merge, and their state did not change for 20 calls.
proc mm_fc_setup_done {nodes} {
    global mm_fc_last mm_fc_stable
    set now [mm_fc_setup_state $nodes]
    set ok [expr {[lsort -unique [lmap n $nodes {$n dbsize}]] eq {61} && [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
                  [lsort -unique [lmap n $nodes {status $n mm_repair_queue}]] eq {0} && [lsort -unique [lmap n $nodes {status $n mm_merge_in_progress}]] eq {0}}]
    if {$ok && [info exists mm_fc_last] && $now eq $mm_fc_last} {incr mm_fc_stable} else {set mm_fc_stable 0}
    set mm_fc_last $now
    expr {$mm_fc_stable >= 20}
}

# A new mesh of 3 nodes that each have keys before the links (each node adds the two others). Each node asks each new
# upstream to merge from it (first contact). The ask tells its reason (REPLCONF mm-ask-reason): the receiver logs and
# counts a first contact, not lost frames. The setup is a bounded chain of merges and full syncs.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodes [list [srv -2 client] [srv -1 client] [srv 0 client]]
    set addrs [list [srv -2 host] [srv -2 port] [srv -1 host] [srv -1 port] [srv 0 host] [srv 0 port]]

    test {MM merge: the setup of a mesh with keys before the links asks for first contact merges and ends after a bounded number of syncs} {
        foreach n $nodes i {0 1 2} {
            for {set k 1} {$k <= 20} {incr k} {$n set "fcs:$i:$k" v$k}
            $n set fcs:common $i
        }
        foreach {i j} {0 1 0 2 1 0 1 2 2 0 2 1} {
            [lindex $nodes $i] replicaof add [lindex $addrs [expr {2 * $j}]] [lindex $addrs [expr {2 * $j + 1}]]
        }
        wait_for_condition 300 100 {
            [mm_fc_setup_done $nodes]
        } else {
            fail "the setup did not end: [mm_fc_setup_state $nodes]"
        }
        set asks 0
        foreach n $nodes lvl {-2 -1 0} {
            assert_equal 0 [count_log_message $lvl "lost frames for this node"]
            assert_equal 0 [status $n mm_merge_asks_lost_frames]
            assert_equal 0 [status $n mm_merge_asks_unknown]
            incr asks [status $n mm_merge_asks_first_contact]
        }
        assert_morethan_equal $asks 3
        assert_morethan [expr {[count_log_message -2 "(first contact)"] + [count_log_message -1 "(first contact)"] + [count_log_message 0 "(first contact)"]}] 0
        set full 0
        set replids 0
        foreach n $nodes {
            incr full [status $n sync_full]
            incr replids [status $n mm_merge_replid_changes]
        }
        assert_range $full 3 12
        assert_range $replids 3 6
        assert_equal 1 [llength [lsort -unique [lmap n $nodes {$n get fcs:common}]]]
    }
}
}
}

proc mm_one_way_state {nodes} {
    lmap n $nodes {list [$n dbsize] [status $n mm_digest] [status $n mm_status] [status $n mm_first_contact_merges] [status $n mm_first_contact_requests]}
}

# A new mesh of 3 nodes that each have keys before the links, and a plain replica of the first node. A first contact on
# a two-way link is a merge session: the receiver keeps its primary (no primary switch), and the plain replica gets the
# merged data with at most one full sync for each merge with changes of its primary.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    set replica [srv 0 client]
    set nodes [list [srv -3 client] [srv -2 client] [srv -1 client]]
    set addrs [list [srv -3 host] [srv -3 port] [srv -2 host] [srv -2 port] [srv -1 host] [srv -1 port]]

    test {MM merge: the first contacts of a new mesh with keys before the links are merge sessions without a primary switch} {
        $replica replicaof [srv -3 host] [srv -3 port]
        wait_for_condition 100 100 {
            [status $replica master_link_status] eq {up}
        } else {
            fail "the plain replica did not link"
        }
        foreach n $nodes i {0 1 2} {
            for {set k 1} {$k <= 20} {incr k} {$n set "fcm:$i:$k" v$k}
            $n set fcm:common $i
        }
        foreach {i j} {0 1 0 2 1 0 1 2 2 0 2 1} {
            [lindex $nodes $i] replicaof add [lindex $addrs [expr {2 * $j}]] [lindex $addrs [expr {2 * $j + 1}]]
        }
        wait_for_condition 300 100 {
            [mm_fc_setup_done $nodes] && [$replica dbsize] == 61 && [status $replica master_link_status] eq {up}
        } else {
            fail "the setup did not end: [mm_fc_setup_state $nodes] replica [$replica dbsize]"
        }
        set sessions 0
        foreach n $nodes lvl {-3 -2 -1} {
            assert_equal 0 [count_log_message $lvl "Changing the primary to peer"]
            assert_equal 0 [status $n mm_session_fallbacks]
            incr sessions [count_log_message $lvl "A merge session from it is queued"]
        }
        assert_morethan_equal $sessions 3
        set digest [$replica debug digest]
        foreach n $nodes {assert_equal $digest [$n debug digest]}
        set replids 0
        foreach n $nodes {incr replids [status $n mm_merge_replid_changes]}
        assert_range $replids 3 6
        assert_range [count_log_message 0 "PRIMARY <-> REPLICA sync: Finished with success"] 1 [expr {1 + [status [lindex $nodes 0] mm_merge_replid_changes]}]
    }
}
}
}
}

# B and A link both ways, C (keys) and B link both ways later. The first contact of C on the two-way link to B is a
# merge session on B, and it fails during the transfer three times in a row (DEBUG MM-SESSION-FAIL): B then does the
# path before merge sessions, a full sync with merge from C (a primary switch). All three nodes get the same data.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -2 client]
    set nodeB [srv -1 client]
    set nodeC [srv 0 client]
    set nodes [list $nodeA $nodeB $nodeC]

    test {MM merge: three first contact merge sessions that fail on the way give a full sync with merge from the upstream} {
        $nodeA replicaof add [srv -1 host] [srv -1 port]
        $nodeB replicaof add [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "A and B did not link"
        }
        for {set k 0} {$k < 20} {incr k} {
            $nodeA set fsf:a:$k a$k
            $nodeB set fsf:b:$k b$k
            $nodeC set fsf:c:$k c$k
        }
        wait_for_condition 100 100 {
            [$nodeA dbsize] == 40 && [$nodeB dbsize] == 40
        } else {
            fail "A and B did not get the writes of each other"
        }
        assert_equal OK [$nodeB debug mm-session-fail 3]
        $nodeB replicaof add [srv 0 host] [srv 0 port]
        $nodeC replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 300 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {60} &&
            [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
            [lsort -unique [lmap n $nodes {status $n mm_repair_queue}]] eq {0}
        } else {
            fail "the nodes did not converge: [mm_one_way_state $nodes]"
        }
        assert_equal 3 [count_log_message -1 "failed (transfer): DEBUG MM-SESSION-FAIL"]
        assert_equal 2 [count_log_message -1 "the session starts again"]
        assert_equal 1 [count_log_message -1 "the peer is an upstream of this node, so a full sync with merge from it follows"]
        assert_equal 1 [status $nodeB mm_session_fallbacks]
        assert_equal [srv 0 port] [status $nodeB master_port]
        foreach n $nodes {
            for {set k 0} {$k < 20} {incr k} {
                assert_equal a$k [$n get fsf:a:$k]
                assert_equal b$k [$n get fsf:b:$k]
                assert_equal c$k [$n get fsf:c:$k]
            }
        }
        wait_for_condition 100 100 {
            [string first "repair_pending=0" [status $nodeC master_0]] >= 0
        } else {
            fail "the first contact request of C did not end: [status $nodeC master_0]"
        }
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 2}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 2}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 2}} {
    set nodeA [srv -2 client]
    set nodeC [srv -1 client]
    set nodeB [srv 0 client]
    set nodes [list $nodeA $nodeB $nodeC]
    set a_host [srv -2 host]
    set a_port [srv -2 port]
    set c_host [srv -1 host]
    set c_port [srv -1 port]

    test {MM merge: a one-way upstream gets the writes of the sender from before the link and keeps its primary and upstreams} {
        $nodeA replicaof add $c_host $c_port
        $nodeC replicaof add $a_host $a_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeC master_link_status] eq {up}
        } else {
            fail "A and C did not link"
        }
        for {set k 0} {$k < 20} {incr k} {
            $nodeA set ow:a:$k a$k
            $nodeC set ow:c:$k c$k
        }
        $nodeA set ow:shared a
        wait_for_condition 100 100 {
            [$nodeA dbsize] == 41 && [$nodeC dbsize] == 41
        } else {
            fail "A and C did not get the writes of each other"
        }
        for {set k 0} {$k < 30} {incr k} {$nodeB set ow:b:$k b$k}
        $nodeB set ow:shared b
        assert_equal 0 [status $nodeB configured_upstreams]
        $nodeB replicaof add $a_host $a_port
        wait_for_condition 300 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {71} &&
            [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
            [lsort -unique [lmap n $nodes {status $n mm_status}]] eq {ok}
        } else {
            fail "the one-way upstream did not get the older writes: [mm_one_way_state $nodes]"
        }
        foreach n $nodes {
            for {set k 0} {$k < 30} {incr k} {assert_equal b$k [$n get ow:b:$k]}
            for {set k 0} {$k < 20} {incr k} {
                assert_equal a$k [$n get ow:a:$k]
                assert_equal c$k [$n get ow:c:$k]
            }
            assert_equal b [$n get ow:shared]
        }
        assert_equal $c_host [status $nodeA master_host]
        assert_equal $c_port [status $nodeA master_port]
        assert_equal 1 [status $nodeA configured_upstreams]
        assert_equal 1 [status $nodeC configured_upstreams]
        assert_equal 1 [status $nodeB configured_upstreams]
        assert_equal 1 [status $nodeA mm_first_contact_merges]
        assert_equal 0 [status $nodeA mm_first_contact_requests]
        assert_equal 1 [status $nodeB mm_first_contact_requests]
        wait_for_condition 100 100 {
            [string first "repair_pending=0" [status $nodeB master_0]] >= 0
        } else {
            fail "B did not get the confirmation of the merge: [status $nodeB master_0]"
        }
        $nodeB set ow:new n
        wait_for_condition 100 100 {
            [$nodeA get ow:new] eq {n} && [$nodeC get ow:new] eq {n}
        } else {
            fail "a new write of B did not get to A and C"
        }
    }

    test {MM merge: a one-way upstream does not merge again when the forward link of the sender connects again} {
        $nodeA client kill type normal skipme yes
        wait_for_condition 100 100 {
            [status $nodeA mm_first_contact_merges] == 1 && [$nodeB set ow:again x] eq {OK} && [$nodeA get ow:again] eq {x}
        } else {
            fail "the forward link of B did not connect again"
        }
        after 7000
        assert_equal 1 [status $nodeA mm_first_contact_merges]
        assert_equal 1 [status $nodeB mm_first_contact_requests]
        assert_equal 0 [status $nodeA mm_repair_queue]
        assert_equal $c_host [status $nodeA master_host]
        assert_equal 1 [status $nodeA configured_upstreams]
    }
}
}
}

# After a cut of the network, the upstream A can keep the old forward link of B: B closed it, but A did not see the
# close. The confirmation of the merge (+MMMERGED) must go on the new forward link of B, else B waits for it forever
# (repair_pending=1, mm_status syncing). Here a client that registers as a forward link of the origin of B, before the
# real link of B connects, takes the place of the old link.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]

    test {MM merge: a one-way upstream confirms the merge on the newest forward link of the sender} {
        for {set k 0} {$k < 10} {incr k} {$nodeA set st:a:$k a$k}
        for {set k 0} {$k < 20} {incr k} {$nodeB set st:b:$k b$k}
        set stale [valkey [srv -1 host] [srv -1 port]]
        assert_equal OK [$stale replconf capa rreplay-peer]
        assert_equal OK [$stale replconf uuid [status $nodeB mm_origin_id]]
        $nodeB replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 300 100 {
            [$nodeA dbsize] == 30 && [$nodeB dbsize] == 30 && [status $nodeA mm_first_contact_merges] == 1
        } else {
            fail "A did not merge the writes of B: [$nodeA dbsize] [$nodeB dbsize] [status $nodeA mm_first_contact_merges]"
        }
        wait_for_condition 100 100 {
            [string first "repair_pending=0" [status $nodeB master_0]] >= 0 && [status $nodeB mm_status] eq {ok}
        } else {
            fail "B did not get the confirmation of the merge: [status $nodeB mm_status] [status $nodeB master_0]"
        }
        assert_equal 1 [status $nodeB mm_first_contact_requests]
        $stale close
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]

    test {MM merge: an empty node that adds a one-way upstream asks for no merge} {
        for {set k 0} {$k < 10} {incr k} {$nodeA set ow:e:$k v$k}
        $nodeB replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [$nodeB dbsize] == 10
        } else {
            fail "B did not get the data of A"
        }
        after 7000
        assert_equal 0 [status $nodeB mm_first_contact_requests]
        assert_equal 0 [status $nodeA mm_first_contact_merges]
        assert_equal 0 [status $nodeA configured_upstreams]
        $nodeB set ow:e:new n
        wait_for_condition 100 100 {
            [$nodeA get ow:e:new] eq {n}
        } else {
            fail "a new write of B did not get to A"
        }
    }
}
}

# The primary P of A refuses PSYNC and SYNC to the user of A (an ACL user without them): each try of the primary link of
# A goes "Retrying with SYNC", the bio thread ends the transfer at the error reply, and the next try starts at once. B has
# A as upstream on a one-way link, so A merges the writes of B from before the link with a merge session.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeP [srv -2 client]
    set p_host [srv -2 host]
    set p_port [srv -2 port]
    set nodeA [srv -1 client]
    set a_host [srv -1 host]
    set a_port [srv -1 port]
    set nodeB [srv 0 client]

    test {MM merge: a merge session loads its RDB while the primary link fails again and again} {
        $nodeA replicaof add $p_host $p_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "A did not connect to P"
        }
        $nodeP acl setuser mmrepl on >mmpw +@all -psync -sync
        $nodeB acl setuser mmrepl on >mmpw +@all
        $nodeA config set primaryuser mmrepl
        $nodeA config set primaryauth mmpw
        $nodeP client kill type normal skipme yes
        $nodeP client kill type replica
        set fails [count_log_message -1 "detected RDB download failure"]
        wait_for_condition 100 100 {
            [count_log_message -1 "detected RDB download failure"] >= $fails + 2
        } else {
            fail "the primary link of A does not fail with a transfer"
        }
        for {set k 0} {$k < 30} {incr k} {$nodeB set ow:auth:$k b$k}
        $nodeB replicaof add $a_host $a_port
        wait_for_condition 300 100 {
            [status $nodeA mm_first_contact_merges] == 1 && [$nodeA get ow:auth:29] eq {b29}
        } else {
            fail "A did not load the merge session of B: [status $nodeA mm_first_contact_merges] [status $nodeA mm_repair_queue] [status $nodeA master_link_status]"
        }
        for {set k 0} {$k < 30} {incr k} {assert_equal b$k [$nodeA get ow:auth:$k]}
        assert_equal $p_port [status $nodeA master_port]
        set fails [count_log_message -1 "detected RDB download failure"]
        wait_for_condition 100 100 {
            [count_log_message -1 "detected RDB download failure"] >= $fails + 2
        } else {
            fail "the primary link of A stopped its tries after the merge"
        }
        assert_equal down [status $nodeA master_link_status]
        $nodeP acl setuser mmrepl +psync +sync
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "A did not connect to P after the ACL change"
        }
    }
}
}
}

proc mm_ow_repair_state {nodes} {
    lmap n $nodes {list [$n dbsize] [status $n mm_digest] [status $n mm_status] [status $n master_port] [status $n configured_upstreams] [status $n mm_first_contact_merges] [status $n mm_restart_repair]}
}

# A and C link both ways, B and C link both ways, B has A as upstream and A does not have B (a one-way link). No node
# relays frames, so the writes of B get to A only on the forward link of B to A.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -2 client]
    set nodeC [srv -1 client]
    set nodeB [srv 0 client]
    set nodes [list $nodeA $nodeB $nodeC]
    set a_host [srv -2 host]
    set a_port [srv -2 port]
    set c_host [srv -1 host]
    set c_port [srv -1 port]
    set b_host [srv 0 host]
    set b_port [srv 0 port]

    test {MM merge: setup of a one-way link B -> A next to the two-way links A - C and B - C} {
        $nodeA replicaof add $c_host $c_port
        $nodeC replicaof add $a_host $a_port
        $nodeB replicaof add $c_host $c_port
        $nodeC replicaof add $b_host $b_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [status $nodeC master_link_status] eq {up} && [status $nodeA master_port] == $c_port &&
            [status $nodeB master_port] == $c_port
        } else {
            fail "the two-way links did not connect: [mm_ow_repair_state $nodes]"
        }
        $nodeB replicaof add $a_host $a_port
        wait_for_condition 100 100 {
            [mm_upstream_line_field $nodeB $a_host $a_port state] eq {up}
        } else {
            fail "the forward link of B to A did not connect"
        }
        $nodeB set ow:lost:before v
        wait_for_condition 100 100 {
            [$nodeA get ow:lost:before] eq {v} && [$nodeC get ow:lost:before] eq {v}
        } else {
            fail "the write of B did not get to A and C"
        }
        assert_equal 1 [status $nodeA configured_upstreams]
        assert_equal 0 [status $nodeA mm_first_contact_merges]
    }

    test {MM merge: lost frames of a one-way link get to the upstream with a merge session, and the upstream keeps its primary and upstreams} {
        $nodeB config set rreplay-pending-max-entries 5
        $nodeA config set requirepass owpass
        $nodeA client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $a_host $a_port state] ne {up}
        } else {
            fail "the forward link of B to A did not stop"
        }
        set dropped [mm_upstream_line_field $nodeB $a_host $a_port replay_pending_dropped]
        for {set k 0} {$k < 20} {incr k} {$nodeB set ow:lost:$k v$k}
        mm_wait_lost_frames $nodeB $a_host $a_port $dropped
        assert_equal {} [$nodeA get ow:lost:19]
        $nodeA config set requirepass ""
        wait_for_condition 300 100 {
            [$nodeA get ow:lost:0] eq {v0} && [$nodeA get ow:lost:19] eq {v19} &&
            [mm_upstream_line_field $nodeB $a_host $a_port repair_pending] == 0 &&
            [mm_upstream_line_field $nodeB $a_host $a_port replay_fullsync_required] == 0
        } else {
            fail "A did not get the lost frames of B: [mm_upstream_line_field $nodeB $a_host $a_port repair_pending] [mm_ow_repair_state $nodes]"
        }
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {21} &&
            [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
            [lsort -unique [lmap n $nodes {status $n mm_status}]] eq {ok}
        } else {
            fail "the nodes did not converge: [mm_ow_repair_state $nodes]"
        }
        assert_equal $c_host [status $nodeA master_host]
        assert_equal $c_port [status $nodeA master_port]
        assert_equal 1 [status $nodeA configured_upstreams]
        assert_equal 1 [status $nodeA mm_first_contact_merges]
        assert_equal 0 [status $nodeA mm_repair_queue]
        assert_equal 0 [status $nodeB mm_first_contact_requests]
        verify_log_message 0 "*Asked upstream*REPLCONF mm-first-contact*it can miss frames of this node (a one-way link*" 0
        $nodeB config set rreplay-pending-max-entries 50000
    }

    test {MM merge: after a restart of the sender with AOF the one-way upstream gets the lost frames with a merge session} {
        $nodeB config rewrite
        $nodeA config set requirepass owpass
        $nodeA client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $a_host $a_port state] ne {up}
        } else {
            fail "the forward link of B to A did not stop"
        }
        for {set k 0} {$k < 5} {incr k} {$nodeB set ow:crash:$k v$k}
        wait_for_condition 100 100 {
            [$nodeC get ow:crash:4] eq {v4}
        } else {
            fail "C did not get the writes of B"
        }
        assert_morethan [mm_upstream_line_field $nodeB $a_host $a_port replay_pending_frames] 0
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set nodeB [srv 0 client]
        set nodes [list $nodeA $nodeB $nodeC]
        assert_equal v4 [$nodeB get ow:crash:4]
        assert {[status $nodeB mm_restart_repair] > 0}
        $nodeA config set requirepass ""
        wait_for_condition 400 100 {
            [$nodeA get ow:crash:4] eq {v4} && [status $nodeB mm_restart_repair] == 0
        } else {
            fail "the restart repair did not complete: [mm_ow_repair_state $nodes]"
        }
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {26} &&
            [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
            [lsort -unique [lmap n $nodes {status $n mm_status}]] eq {ok}
        } else {
            fail "the nodes did not converge: [mm_ow_repair_state $nodes]"
        }
        assert_equal $c_host [status $nodeA master_host]
        assert_equal $c_port [status $nodeA master_port]
        assert_equal 1 [status $nodeA configured_upstreams]
        assert_equal 2 [status $nodeA mm_first_contact_merges]
        assert_equal 2 [status $nodeB configured_upstreams]
        verify_log_message 0 "*restart repair completed: all upstreams merged from this node*" 0
    }
}
}
}

# A and C link both ways, B and C link both ways, then A and B link both ways: the primary of A and B is C. No node
# relays frames, so the writes of B get to A only on the forward link of B to A. A repair of lost frames and step 2 of a
# restart repair of B on the two-way link B - A are merge sessions: A keeps its primary C (no primary switch). A merge
# session of lost frames that is cut in its transfer starts again and keeps the primary of the node; only three sessions
# that fail in a row give a full sync with merge from B (a primary switch). Both on the node of A and C that is not the
# primary of B after its restart repair.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -2 client]
    set nodeC [srv -1 client]
    set nodeB [srv 0 client]
    set nodes [list $nodeA $nodeB $nodeC]
    set a_host [srv -2 host]
    set a_port [srv -2 port]
    set c_host [srv -1 host]
    set c_port [srv -1 port]
    set b_host [srv 0 host]
    set b_port [srv 0 port]

    test {MM merge: setup of the two-way links A - C, B - C and A - B, with C the primary of A and B} {
        $nodeA replicaof add $c_host $c_port
        $nodeC replicaof add $a_host $a_port
        $nodeB replicaof add $c_host $c_port
        $nodeC replicaof add $b_host $b_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [status $nodeC master_link_status] eq {up} && [status $nodeA master_port] == $c_port &&
            [status $nodeB master_port] == $c_port
        } else {
            fail "the links to C did not connect: [mm_ow_repair_state $nodes]"
        }
        $nodeA replicaof add $b_host $b_port
        $nodeB replicaof add $a_host $a_port
        wait_for_condition 100 100 {
            [mm_upstream_line_field $nodeB $a_host $a_port state] eq {up} &&
            [mm_upstream_line_field $nodeA $b_host $b_port state] eq {up} &&
            [mm_upstream_line_field $nodeB $a_host $a_port links_to_us] == 1
        } else {
            fail "the two-way link A - B did not connect: [$nodeB info multimaster]"
        }
        $nodeB set tw:before v
        wait_for_condition 100 100 {
            [$nodeA get tw:before] eq {v} && [$nodeC get tw:before] eq {v}
        } else {
            fail "the write of B did not get to A and C"
        }
        assert_equal $c_port [status $nodeA master_port]
    }

    test {MM merge: lost frames of a two-way link get to the upstream with a merge session, and the upstream keeps its primary} {
        set switches [count_log_message -2 "Changing the primary to peer"]
        set merges [status $nodeA mm_first_contact_merges]
        $nodeB config set rreplay-pending-max-entries 5
        $nodeA config set requirepass twpass
        $nodeA client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $a_host $a_port state] ne {up}
        } else {
            fail "the forward link of B to A did not stop"
        }
        set dropped [mm_upstream_line_field $nodeB $a_host $a_port replay_pending_dropped]
        for {set k 0} {$k < 20} {incr k} {$nodeB set tw:lost:$k v$k}
        mm_wait_lost_frames $nodeB $a_host $a_port $dropped
        assert_equal {} [$nodeA get tw:lost:19]
        $nodeA config set requirepass ""
        wait_for_condition 300 100 {
            [$nodeA get tw:lost:0] eq {v0} && [$nodeA get tw:lost:19] eq {v19} &&
            [mm_upstream_line_field $nodeB $a_host $a_port repair_pending] == 0 &&
            [mm_upstream_line_field $nodeB $a_host $a_port replay_fullsync_required] == 0
        } else {
            fail "A did not get the lost frames of B: [mm_upstream_line_field $nodeB $a_host $a_port repair_pending] [mm_ow_repair_state $nodes]"
        }
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {21} &&
            [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
            [lsort -unique [lmap n $nodes {status $n mm_status}]] eq {ok}
        } else {
            fail "the nodes did not converge: [mm_ow_repair_state $nodes]"
        }
        assert_equal $c_port [status $nodeA master_port]
        assert_equal $switches [count_log_message -2 "Changing the primary to peer"]
        assert_equal [expr {$merges + 1}] [status $nodeA mm_first_contact_merges]
        assert_equal 0 [status $nodeA mm_session_fallbacks]
        assert_equal 0 [status $nodeA mm_repair_queue]
        verify_log_message 0 "*Asked upstream*REPLCONF mm-first-contact*it can miss frames of this node (a merge session*" 0
        $nodeB config set rreplay-pending-max-entries 50000
    }

    test {MM merge: after a restart of the sender with AOF the two-way upstreams get the lost frames with a merge session} {
        set switches_a [count_log_message -2 "Changing the primary to peer"]
        set switches_c [count_log_message -1 "Changing the primary to peer"]
        set merges [status $nodeA mm_first_contact_merges]
        $nodeB config rewrite
        $nodeA config set requirepass twpass
        $nodeA client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $a_host $a_port state] ne {up}
        } else {
            fail "the forward link of B to A did not stop"
        }
        for {set k 0} {$k < 5} {incr k} {$nodeB set tw:crash:$k v$k}
        wait_for_condition 100 100 {
            [$nodeC get tw:crash:4] eq {v4}
        } else {
            fail "C did not get the writes of B"
        }
        assert_morethan [mm_upstream_line_field $nodeB $a_host $a_port replay_pending_frames] 0
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set nodeB [srv 0 client]
        set nodes [list $nodeA $nodeB $nodeC]
        assert_equal v4 [$nodeB get tw:crash:4]
        assert {[status $nodeB mm_restart_repair] > 0}
        $nodeA config set requirepass ""
        wait_for_condition 400 100 {
            [$nodeA get tw:crash:4] eq {v4} && [status $nodeB mm_restart_repair] == 0
        } else {
            fail "the restart repair did not complete: [mm_ow_repair_state $nodes]"
        }
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {26} &&
            [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
            [lsort -unique [lmap n $nodes {status $n mm_status}]] eq {ok}
        } else {
            fail "the nodes did not converge: [mm_ow_repair_state $nodes]"
        }
        assert_equal $c_port [status $nodeA master_port]
        assert_equal $switches_a [count_log_message -2 "Changing the primary to peer"]
        assert_equal $switches_c [count_log_message -1 "Changing the primary to peer"]
        assert_morethan [status $nodeA mm_first_contact_merges] $merges
        assert_equal 0 [status $nodeA mm_session_fallbacks]
        verify_log_message -2 "*has this node as upstream and asks for a merge after a restart*A merge session from it is queued*" 0
        verify_log_message 0 "*restart repair completed: all upstreams merged from this node*" 0
    }

    test {MM merge: a merge session for lost frames of a two-way link that is cut in its transfer starts again, and the upstream keeps its primary} {
        if {[status $nodeB master_port] == $a_port} {
            set r -1
        } else {
            set r -2
        }
        set R [srv $r client]
        set r_host [srv $r host]
        set r_port [srv $r port]
        set r_primary [status $R master_port]
        assert {$r_primary != $b_port}
        set fallbacks [status $R mm_session_fallbacks]
        set loglines [count_log_lines $r]
        assert_equal OK [$R debug mm-session-fail 1]
        $nodeB config set rreplay-pending-max-entries 5
        $R config set requirepass twpass
        $R client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $r_host $r_port state] ne {up}
        } else {
            fail "the forward link of B to $r_port did not stop"
        }
        set dropped [mm_upstream_line_field $nodeB $r_host $r_port replay_pending_dropped]
        for {set k 0} {$k < 20} {incr k} {$nodeB set tw:cut:$k v$k}
        mm_wait_lost_frames $nodeB $r_host $r_port $dropped
        $R config set requirepass ""
        wait_for_condition 300 100 {
            [$R get tw:cut:0] eq {v0} && [$R get tw:cut:19] eq {v19} &&
            [mm_upstream_line_field $nodeB $r_host $r_port repair_pending] == 0 && [status $R mm_repair_queue] == 0
        } else {
            fail "$r_port did not get the lost frames of B: [mm_upstream_line_field $nodeB $r_host $r_port repair_pending] [mm_ow_repair_state $nodes]"
        }
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {46} &&
            [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
            [lsort -unique [lmap n $nodes {status $n mm_status}]] eq {ok}
        } else {
            fail "the nodes did not converge: [mm_ow_repair_state $nodes]"
        }
        assert_equal OK [$R debug mm-session-fail 0]
        assert_equal $fallbacks [status $R mm_session_fallbacks]
        assert_equal $r_primary [status $R master_port]
        assert_equal up [status $R master_link_status]
        verify_log_message $r "*failed (transfer): DEBUG MM-SESSION-FAIL*" $loglines
        verify_log_message $r "*the session starts again (failure 1 of 3 in a row). The primary of this node stays.*" $loglines
        set log [exec tail -n +[expr {$loglines + 1}] < [srv $r stdout]]
        foreach bad {{Changing the primary to peer} {so a full sync with merge from it follows} {Partial resynchronization not possible} {Full resync from primary}} {
            if {[string first $bad $log] >= 0} {fail "$r_port log has '$bad' after the cut session"}
        }
        $nodeB config set rreplay-pending-max-entries 50000
    }

    test {MM merge: three merge sessions for lost frames of a two-way link that fail in a row give a full sync with merge from the sender} {
        if {[status $nodeB master_port] == $a_port} {
            set r -1
        } else {
            set r -2
        }
        set R [srv $r client]
        set r_host [srv $r host]
        set r_port [srv $r port]
        assert {[status $R master_port] != $b_port}
        set fallbacks [status $R mm_session_fallbacks]
        set loglines [count_log_lines $r]
        assert_equal OK [$R debug mm-session-fail 3]
        $nodeB config set rreplay-pending-max-entries 5
        $R config set requirepass twpass
        $R client kill type normal skipme yes
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $r_host $r_port state] ne {up}
        } else {
            fail "the forward link of B to $r_port did not stop"
        }
        set dropped [mm_upstream_line_field $nodeB $r_host $r_port replay_pending_dropped]
        for {set k 0} {$k < 20} {incr k} {$nodeB set tw:fail:$k v$k}
        mm_wait_lost_frames $nodeB $r_host $r_port $dropped
        $R config set requirepass ""
        wait_for_condition 300 100 {
            [$R get tw:fail:0] eq {v0} && [$R get tw:fail:19] eq {v19} &&
            [mm_upstream_line_field $nodeB $r_host $r_port repair_pending] == 0
        } else {
            fail "$r_port did not get the lost frames of B: [mm_upstream_line_field $nodeB $r_host $r_port repair_pending] [mm_ow_repair_state $nodes]"
        }
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {66} &&
            [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
            [lsort -unique [lmap n $nodes {status $n mm_status}]] eq {ok}
        } else {
            fail "the nodes did not converge: [mm_ow_repair_state $nodes]"
        }
        assert_equal [expr {$fallbacks + 1}] [status $R mm_session_fallbacks]
        assert_equal $b_port [status $R master_port]
        verify_log_message $r "*the session starts again (failure 2 of 3 in a row)*" $loglines
        verify_log_message $r "*(3 sessions failed in a row): the peer is an upstream of this node, so a full sync with merge from it follows*" $loglines
        $R debug mm-session-fail 0
        $nodeB config set rreplay-pending-max-entries 50000
    }
}
}
}

# The same links as above (A - C, B - C, A - B two-way, C the primary of A and B, no relay). A sync that a node queues
# itself is a merge session, and the node keeps its primary: in step 1 of a restart repair (the node merges from each
# upstream; the stream of its primary has the writes of the primary), and for a hole of the link of an upstream that
# does not ask (REPLICAOF REMOVE and ADD of the same process: the link continues without a merge).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes multi-master-no-forward yes replica-read-only no repl-diskless-sync-delay 0}} {
    set nodeA [srv -2 client]
    set nodeC [srv -1 client]
    set nodeB [srv 0 client]
    set nodes [list $nodeA $nodeB $nodeC]
    set a_host [srv -2 host]
    set a_port [srv -2 port]
    set c_host [srv -1 host]
    set c_port [srv -1 port]
    set b_host [srv 0 host]
    set b_port [srv 0 port]

    test {MM merge: setup of the two-way links A - C, B - C and A - B for own merge sessions} {
        $nodeA replicaof add $c_host $c_port
        $nodeC replicaof add $a_host $a_port
        $nodeB replicaof add $c_host $c_port
        $nodeC replicaof add $b_host $b_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up} &&
            [status $nodeC master_link_status] eq {up} && [status $nodeA master_port] == $c_port &&
            [status $nodeB master_port] == $c_port
        } else {
            fail "the links to C did not connect: [mm_ow_repair_state $nodes]"
        }
        $nodeA replicaof add $b_host $b_port
        $nodeB replicaof add $a_host $a_port
        wait_for_condition 100 100 {
            [mm_upstream_line_field $nodeB $a_host $a_port state] eq {up} &&
            [mm_upstream_line_field $nodeA $b_host $b_port state] eq {up} &&
            [mm_upstream_line_field $nodeB $a_host $a_port links_to_us] == 1 &&
            [mm_upstream_line_field $nodeA $b_host $b_port links_to_us] == 1
        } else {
            fail "the two-way link A - B did not connect: [$nodeB info multimaster]"
        }
        $nodeB set own:before v
        wait_for_condition 100 100 {
            [$nodeA get own:before] eq {v} && [$nodeC get own:before] eq {v} &&
            [mm_upstream_line_field $nodeB $a_host $a_port repair_pending] == 0 &&
            [lsort -unique [lmap n $nodes {status $n mm_repair_queue}]] eq {0}
        } else {
            fail "the write of B did not get to A and C: [mm_ow_repair_state $nodes]"
        }
    }

    test {MM merge: step 1 of a restart repair merges from each upstream with a merge session, and the node keeps its primary} {
        set switches [count_log_message 0 "Changing the primary to peer"]
        $nodeB config rewrite
        $nodeB save
        for {set k 0} {$k < 20} {incr k} {$nodeA set own:restart:$k v$k}
        wait_for_condition 100 100 {
            [$nodeB get own:restart:19] eq {v19} && [$nodeC get own:restart:19] eq {v19} &&
            [mm_upstream_line_field $nodeA $b_host $b_port replay_pending_frames] == 0
        } else {
            fail "B and C did not get the writes of A"
        }
        exec kill -9 [srv 0 pid]
        restart_server 0 true false
        set nodeB [srv 0 client]
        set nodes [list $nodeA $nodeB $nodeC]
        assert {[status $nodeB mm_restart_repair] > 0}
        wait_for_condition 400 100 {
            [$nodeB get own:restart:0] eq {v0} && [$nodeB get own:restart:19] eq {v19} && [status $nodeB mm_restart_repair] == 0
        } else {
            fail "the restart repair did not complete: [mm_ow_repair_state $nodes]"
        }
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {21} &&
            [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
            [lsort -unique [lmap n $nodes {status $n mm_status}]] eq {ok}
        } else {
            fail "the nodes did not converge: [mm_ow_repair_state $nodes]"
        }
        assert_equal $c_port [status $nodeB master_port]
        assert_equal $switches [count_log_message 0 "Changing the primary to peer"]
        assert_equal 0 [status $nodeB mm_session_fallbacks]
        verify_log_message 0 "*MM merge from peer $a_host:$a_port*completed: its lost frames are repaired*" 0
        verify_log_message 0 "*restart repair completed: all upstreams merged from this node*" 0
    }

    test {MM merge: a sync for a hole of the link of an upstream that does not ask is a merge session, and the node keeps its primary} {
        set switches [count_log_message -2 "Changing the primary to peer"]
        set holes [status $nodeA mm_link_holes]
        set continued [status $nodeB mm_readd_continued]
        $nodeB replicaof remove $a_host $a_port
        wait_for_condition 50 100 {
            [mm_upstream_line_field $nodeB $a_host $a_port state] eq {}
        } else {
            fail "B did not remove A"
        }
        for {set k 0} {$k < 20} {incr k} {$nodeB set own:hole:$k v$k}
        wait_for_condition 100 100 {
            [$nodeC get own:hole:19] eq {v19}
        } else {
            fail "C did not get the writes of B"
        }
        assert_equal {} [$nodeA get own:hole:19]
        $nodeB replicaof add $a_host $a_port
        wait_for_condition 100 100 {
            [status $nodeB mm_readd_continued] > $continued && [status $nodeA mm_link_holes] > $holes
        } else {
            fail "the new link of B to A did not continue with a hole: [$nodeA info multimaster]"
        }
        wait_for_condition 300 100 {
            [$nodeA get own:hole:0] eq {v0} && [$nodeA get own:hole:19] eq {v19} && [status $nodeA mm_repair_queue] == 0
        } else {
            fail "A did not get the writes of the hole: [mm_ow_repair_state $nodes]"
        }
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {$n dbsize}]] eq {41} &&
            [llength [lsort -unique [lmap n $nodes {status $n mm_digest}]]] == 1 &&
            [lsort -unique [lmap n $nodes {status $n mm_status}]] eq {ok}
        } else {
            fail "the nodes did not converge: [mm_ow_repair_state $nodes]"
        }
        assert_equal $c_port [status $nodeA master_port]
        assert_equal $switches [count_log_message -2 "Changing the primary to peer"]
        assert_equal 0 [status $nodeA mm_session_fallbacks]
        verify_log_message -2 "*(a hole of the link). A merge session from it is queued*" 0
        verify_log_message -2 "*MM merge from peer $b_host:$b_port*completed: its lost frames are repaired*" 0
    }
}
}
}

# B removed by its GC the tombstone of a deleted key and the element state of an old set; A still has them (its GC
# waits). A full sync with merge of B from A takes that state again, but the GC of B removes it again: the merge has no
# change, so the replicas of B continue. Else, in a cycle of primaries, each such merge gives the next node a full
# sync that takes the same state again, without end.
start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: state that the GC of the node removed is not a change of the merge} {
        mm_merge_setup [list $A $B]
        $A config set mvcc-tombstone-max-age 0
        $B config set mvcc-tombstone-max-age 0
        $B replicaof add $A_host $A_port
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up}
        } else {
            fail "B did not sync from A"
        }
        $A debug mm-gc-pause 1
        $A set gc:tomb v
        $A del gc:tomb
        $A sadd gc:set m1 m2 m3
        wait_for_condition 100 50 {
            [$B scard gc:set] == 3 && [status $B mvcc_key_clock_entries] == 2 && [status $B mvcc_key_elems_entries] == 1
        } else {
            fail "B did not get the writes of A"
        }
        assert_equal OK [$A debug mm-ops-gc [clock microseconds]]
        after 1100
        $B config set mvcc-tombstone-max-age 1
        wait_for_condition 100 50 {
            [status $B mvcc_key_clock_entries] == 1 && [status $B mvcc_key_elems_entries] == 0
        } else {
            fail "the GC of B did not remove the tombstone and the element state"
        }
        assert_equal 2 [status $A mvcc_key_clock_entries]
        assert_equal 1 [status $A mvcc_key_elems_entries]
        set changes [status $B mm_merge_replid_changes]
        $B replicaof no one
        $B debug mm-merge-cover-off 1
        $A debug change-repl-id
        $B replicaof add $A_host $A_port
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up} && [status $B mm_merge_in_progress] == 0
        } else {
            fail "B did not sync from A again"
        }
        $A debug mm-gc-pause 0
        assert_equal 0 [status $B mm_merge_changes_last]
        assert_equal $changes [status $B mm_merge_replid_changes]
        assert_equal {m1 m2 m3} [lsort [$B smembers gc:set]]
        assert_equal 0 [$B exists gc:tomb]
        verify_log_message 0 "*MM merge: no change to the local data*" 0
        wait_for_condition 100 50 {
            [status $B mvcc_key_clock_entries] == 1 && [status $B mvcc_key_elems_entries] == 0
        } else {
            fail "the GC of B did not remove the state of A again"
        }
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]
    set B_host [srv 0 host]
    set B_port [srv 0 port]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    proc mm_serve_fill {level tag n} {
        set c [valkey_deferring_client $level]
        for {set i 0} {$i < $n} {incr i} {
            $c set mms:s:$i $tag
            $c hset mms:h:$i f $tag $tag $tag
            $c zadd mms:z:$i 1 $tag
            $c rpush mms:l:$i $tag
            $c incr mms:c:$i
        }
        for {set i 0} {$i < $n * 5} {incr i} { $c read }
        $c close
    }

    test {MM merge: a node serves its clients during a full sync with merge (no LOADING), and LWW keeps each client write} {
        set n 3000
        mm_serve_fill 0 b $n
        after 5
        mm_serve_fill -1 a $n
        assert_equal [expr {5 * $n}] [$B dbsize]

        $A replicaof add $B_host $B_port
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up}
        } else {
            fail "A did not connect to B"
        }
        $B config set key-load-delay 300
        $B config set loading-process-events-interval-bytes 1024
        set served [status $B mm_merge_served_commands]
        $B replicaof add $A_host $A_port
        wait_for_condition 500 10 {
            [getInfoProperty [$B info multimaster] mm_merge_in_progress] == 1
        } else {
            fail "B did not start the merge"
        }
        set info [$B info multimaster]
        assert_equal merging [getInfoProperty $info mm_status]
        assert_equal 1 [getInfoProperty $info mm_ready]
        set keys {}
        for {set i 0} {$i < $n} {incr i 50} { lappend keys $i }
        set clients {}
        foreach type {s h z l c r} { dict set clients $type [valkey_deferring_client] }
        foreach k $keys {
            [dict get $clients s] set mms:s:$k c$k
            [dict get $clients h] hset mms:h:$k cf c$k
            [dict get $clients z] zadd mms:z:$k 3 c$k
            [dict get $clients l] rpush mms:l:$k c$k
            [dict get $clients c] incrby mms:c:$k 10
            [dict get $clients r] get mms:s:$k
            [dict get $clients r] hget mms:h:$k f
        }
        set errors {}
        set in_merge 0
        foreach type {r s h z l c} {
            set c [dict get $clients $type]
            set replies [expr {$type eq {r} ? 2 * [llength $keys] : [llength $keys]}]
            for {set j 0} {$j < $replies} {incr j} {
                if {[catch {$c read} e]} { lappend errors $e }
            }
            if {$type eq {r}} { set in_merge [getInfoProperty [$B info multimaster] mm_merge_in_progress] }
            $c close
        }
        assert_equal {} $errors
        assert_equal 1 $in_merge
        assert_morethan [status $B mm_merge_served_commands] [expr {$served + [llength $keys]}]
        wait_for_condition 600 100 {
            [status $B master_link_status] eq {up} && [getInfoProperty [$B info multimaster] mm_merge_in_progress] == 0
        } else {
            fail "the merge did not end"
        }
        $B config set key-load-delay 0
        $B config set loading-process-events-interval-bytes 2097152
        wait_for_condition 100 100 {
            [$A debug digest] eq [$B debug digest] && [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "the nodes differ after the merge"
        }
        foreach r [list $A $B] {
            foreach k $keys {
                assert_equal c$k [$r get mms:s:$k]
                assert_equal c$k [$r hget mms:h:$k cf]
                assert_equal a [$r hget mms:h:$k f]
                assert_equal 3 [$r zscore mms:z:$k c$k]
                assert_equal c$k [$r lindex mms:l:$k -1]
                assert_equal 12 [$r get mms:c:$k]
            }
            assert_equal a [$r get mms:s:1]
        }
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]
    set B_host [srv 0 host]
    set B_port [srv 0 port]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM merge: a partial write of a client during a full sync with merge stays on a key that the peer RDB replaces or deletes} {
        set n 400
        # Old values of B. The peer A then replaces (p), deletes (t) or keeps older values (l) of these keys.
        set c [valkey_deferring_client]
        for {set i 0} {$i < $n} {incr i} {
            $c set mmj:p:$i b
            $c set mmj:t:$i b
            $c set mmj:r:$i bbbbbb
            $c set mmj:n:$i 5
            $c hset mmj:h:$i f 1 g b
            $c zadd mmj:z:$i 1 m
            $c rpush mmj:q:$i b
            $c set mmj:f:$i fill
        }
        for {set i 0} {$i < $n * 8} {incr i} { $c read }
        $c close
        after 5
        set c [valkey_deferring_client -1]
        for {set i 0} {$i < $n} {incr i} {
            $c set mmj:p:$i A
            $c set mmj:t:$i A
            $c del mmj:t:$i
            $c set mmj:r:$i AAAAAA
            $c set mmj:n:$i 100
            $c hset mmj:h:$i g A
            $c del mmj:h:$i
            $c hset mmj:h:$i f 10
            $c zadd mmj:z:$i 5 x
            $c del mmj:z:$i
            $c zadd mmj:z:$i 10 m
            $c rpush mmj:q:$i A
            $c del mmj:q:$i
            $c set mmj:l:$i a
            $c set mmj:f:$i fill2
        }
        for {set i 0} {$i < $n * 15} {incr i} { $c read }
        $c close
        after 5
        for {set i 0} {$i < $n} {incr i} { $B set mmj:l:$i B }

        $A replicaof add $B_host $B_port
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [getInfoProperty [$A info multimaster] mm_merge_in_progress] == 0
        } else {
            fail "A did not connect to B"
        }
        wait_for_condition 100 100 {
            [$A get mmj:l:0] eq {B}
        } else {
            fail "A did not get the data of B"
        }
        $B config set key-load-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        $B replicaof add $A_host $A_port
        wait_for_condition 500 10 {
            [getInfoProperty [$B info multimaster] mm_merge_in_progress] == 1
        } else {
            fail "B did not start the merge"
        }
        set clients {}
        foreach type {s c} { dict set clients $type [valkey_deferring_client] }
        set s [dict get $clients s]
        set cc [dict get $clients c]
        for {set i 0} {$i < $n} {incr i} {
            $s append mmj:p:$i +c
            $s append mmj:t:$i +c
            $s setrange mmj:r:$i 2 cc
            $s incrby mmj:n:$i 1
            $s append mmj:l:$i +c
            $cc hincrby mmj:h:$i f 1
            $cc zincrby mmj:z:$i 1 m
            $cc rpush mmj:q:$i c
        }
        set errors {}
        foreach type {s c} {
            set c [dict get $clients $type]
            for {set j 0} {$j < $n * ($type eq {s} ? 5 : 3)} {incr j} {
                if {[catch {$c read} e]} { lappend errors $e }
            }
            $c close
        }
        assert_equal {} $errors
        wait_for_condition 600 100 {
            [status $B master_link_status] eq {up} && [getInfoProperty [$B info multimaster] mm_merge_in_progress] == 0
        } else {
            fail "the merge did not end"
        }
        $B config set key-load-delay 0
        $B config set loading-process-events-interval-bytes 2097152
        assert_morethan [status $B mm_merge_served_commands] 0
        wait_for_condition 100 100 {
            [$A debug digest] eq [$B debug digest] && [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "the nodes differ after the merge"
        }
        foreach r [list $A $B] {
            for {set i 0} {$i < $n} {incr i} {
                assert_equal A+c [$r get mmj:p:$i]
                assert_equal +c [$r get mmj:t:$i]
                assert_equal AAccAA [$r get mmj:r:$i]
                assert_equal 101 [$r get mmj:n:$i]
                assert_equal B+c [$r get mmj:l:$i]
                assert_equal {f 11} [$r hgetall mmj:h:$i]
                assert_equal 11 [$r zscore mmj:z:$i m]
                assert_equal {c} [$r lrange mmj:q:$i 0 -1]
            }
        }
    }
}
}

# A full sync with merge that fails after it changed the data keeps the partly merged keys. These keys are not in the
# replication stream, so the node takes a new replication ID and its plain replica does a full sync that has them, as
# after a merge with changes. A retry of the sync that finds no more change must not be the only cause of the full sync.
# A failed merge that did not change the data keeps the replica: it continues the stream with no full sync.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load swapdb}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set A_host [srv -2 host]
    set A_port [srv -2 port]
    set B [srv -1 client]
    set B_host [srv -1 host]
    set B_port [srv -1 port]
    set R [srv 0 client]

    proc mm_failed_merge_cut {A B from} {
        $A config set requirepass mmtestpass
        $A client kill type replica
        $A config set rdb-key-save-delay 0
        wait_for_log_messages -1 {"*keeping the partly merged data (multi-master)*"} $from 500 10
        $B config set loading-process-events-interval-bytes 2097152
    }

    test {MM merge: a failed full sync with merge that changed the data gives the plain replica of the node a full sync with the merged keys} {
        set n 3000
        $A eval {for i=0,tonumber(ARGV[1])-1 do server.call('set','mfr:a:'..i,'v') end} 0 $n
        for {set i 0} {$i < 50} {incr i} { $B set mfr:b:$i v }
        $R replicaof $B_host $B_port
        wait_for_condition 100 100 {
            [status $R master_link_status] eq {up} && [$R dbsize] == 50
        } else {
            fail "R did not sync from B"
        }
        set full [status $B sync_full]
        set replid [status $B master_replid]
        $A config set rdb-key-save-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        set from [count_log_lines -1]
        $B replicaof add $A_host $A_port
        wait_for_condition 500 10 {
            [status $B loading] == 1 && [$B dbsize] > 300
        } else {
            fail "B did not merge keys of A"
        }
        mm_failed_merge_cut $A $B $from
        set size [$B dbsize]
        assert_morethan $size 300
        assert_lessthan $size [expr {$n + 50}]
        wait_for_condition 100 100 {
            [status $B sync_full] > $full && [status $R master_link_status] eq {up} && [$R dbsize] == $size
        } else {
            fail "R did not get the partly merged keys of B with a full sync"
        }
        assert_equal [expr {$size - 50}] [status $B mm_merge_changes_last]
        assert {[status $B master_replid] ne $replid}
        assert_equal [$B debug digest] [$R debug digest]
        assert_equal [status $B master_replid] [status $R master_replid]
    }

    test {MM merge: a failed full sync with merge that did not change the data keeps the plain replica of the node} {
        $A config set requirepass ""
        wait_for_condition 200 100 {
            [status $B master_link_status] eq {up} && [$B dbsize] == [expr {$n + 50}] && [$R dbsize] == [expr {$n + 50}]
        } else {
            fail "B did not merge all keys of A"
        }
        assert_equal [$B debug digest] [$R debug digest]
        $B replicaof remove $A_host $A_port
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {} && [status $R master_link_status] eq {up} &&
            [status $B master_repl_offset] == [status $R master_repl_offset]
        } else {
            fail "R did not follow B after the remove of A"
        }
        set full [status $B sync_full]
        set partial [status $B sync_partial_ok]
        set replid [status $B master_replid]
        set R_sync_full [status $R sync_full]
        $A config set rdb-key-save-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        $B debug mm-merge-cover-off 1
        set from [count_log_lines -1]
        $B replicaof add $A_host $A_port
        wait_for_condition 500 10 {
            [status $B loading] == 1
        } else {
            fail "B did not start the merge"
        }
        after 500
        assert_equal 1 [status $B loading]
        mm_failed_merge_cut $A $B $from
        assert_equal $replid [status $B master_replid]
        $B set mfr:after v
        wait_for_condition 100 100 {
            [$R get mfr:after] eq {v}
        } else {
            fail "R did not continue the stream of B"
        }
        assert_equal $full [status $B sync_full]
        assert_equal $partial [status $B sync_partial_ok]
        assert_equal $R_sync_full [status $R sync_full]
        assert_equal [$B debug digest] [$R debug digest]
        assert_equal 0 [status $B mm_merge_changes_last]
        $A config set requirepass ""
        $B debug mm-merge-cover-off 0
    }
}
}
}

# A and B are a mesh, and A has C as upstream. C does a full sync with merge from A (C sends no cover, so the RDB has
# all keys) and the RDB child of A is slow (rdb-key-save-delay). C is a new upstream of A, so C asks A to merge from C
# (a merge session); three sessions of A fail (DEBUG MM-SESSION-FAIL), so A does a full sync with merge from C (a primary
# switch to C) while its RDB child sends the full sync of C. The RDB
# of C for A is filtered by the cover of A and is small, so the merge keeps the RDB child of A: the full sync of C
# continues and is not done again.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set h [srv 0 host]
    set ap [srv -2 port]
    set bp [srv -1 port]
    set cp [srv 0 port]

    test {MM merge: a full sync with merge of a small RDB keeps the RDB child of a full sync to the same peer} {
        $A replicaof add $h $bp
        $B replicaof add $h $ap
        foreach n [list $A $B] {
            wait_for_condition 100 100 {[status $n master_link_status] eq {up}} else {fail "the mesh did not connect"}
        }
        $A eval {for i=0,999 do server.call('set','kc:'..i,'v'..i) end} 0
        wait_for_condition 100 50 {[$B get kc:999] eq {v999} && [status $B mm_pending_frames] == 0} else {
            fail "B did not get the keys of A"
        }
        $A replicaof add $h $cp
        wait_for_condition 100 100 {[status $A active_upstream_runtime_links] == 2 && [$C get kc:999] eq {v999}} else {
            fail "C did not merge the keys of A"
        }
        wait_for_condition 100 100 {[status $A rdb_bgsave_in_progress] == 0 && [status $C rdb_bgsave_in_progress] == 0} else {
            fail "an RDB child did not end"
        }
        $C debug mm-merge-cover-off 1
        $A config set rdb-key-save-delay 30000
        set full [status $A sync_full]
        set kept [status $A mm_merge_kept_rdb_children]
        assert_equal OK [$A debug mm-session-fail 3]
        $C replicaof add $h $ap
        wait_for_condition 600 50 {[status $A master_port] == $cp && [status $A master_link_status] eq {up} && [status $A mm_merge_in_progress] == 0} else {
            fail "A did not merge from C"
        }
        assert_equal 1 [status $A mm_session_fallbacks]
        assert_equal OK [$A debug mm-session-fail 0]
        assert_equal [expr {$kept + 1}] [status $A mm_merge_kept_rdb_children]
        assert_equal 1 [status $A rdb_bgsave_in_progress]
        $A config set rdb-key-save-delay 0
        wait_for_condition 600 100 {[status $A rdb_bgsave_in_progress] == 0 && [status $C master_link_status] eq {up} && [status $C mm_merge_in_progress] == 0} else {
            fail "C did not complete its full sync"
        }
        assert_equal [expr {$full + 1}] [status $A sync_full]
        $C debug mm-merge-cover-off 0
        foreach n [list $A $B $C] { assert_equal v999 [$n get kc:999] }
        wait_for_digest_match [list $A $B $C]
    }
}
}
}

# S merges changes while it gives a slow full sync to R. The sync continues with the data before the merge, and then R gets
# the merged data: a new key is there, and a key that the merge deleted does not come back. S gets a large RDB from its new
# primary P, so the merge keeps the RDB child only because R uses it.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
    set S [srv -2 client]
    set P [srv -1 client]
    set R [srv 0 client]
    set h [srv 0 host]

    test {MM merge: the full sync of a peer continues through a merge of the sender, then the peer gets the merged data} {
        $S set gone s
        $S eval {for i=0,499 do server.call('set','old:'..i,'v'..i) end} 0
        after 10
        $P set gone p
        $P del gone
        $P config set rdbcompression no
        $P eval {for i=0,1999 do server.call('set','new:'..i,string.rep('n',1000)) end} 0
        $S config set rdb-key-save-delay 20000
        $R replicaof add $h [srv -2 port]
        wait_for_condition 100 50 {[status $S rdb_bgsave_in_progress] == 1} else {fail "S did not start the full sync"}
        $S replicaof add $h [srv -1 port]
        wait_for_condition 100 80 {[$S dbsize] == 2500 && [status $S mm_merge_in_progress] == 0} else {fail "S did not merge from P"}
        assert_equal 0 [$S exists gone]
        assert_equal 0 [status $S mm_merge_dropped_syncs]
        assert_equal 1 [status $S mm_merge_kept_syncs]
        assert_equal 1 [status $S mm_merge_kept_rdb_children]
        assert_equal 1 [status $S rdb_bgsave_in_progress]
        $S config set rdb-key-save-delay 0
        wait_for_log_messages -2 {"*loaded the data before the last merge*"} 0 300 100
        wait_for_condition 300 100 {[$R dbsize] == 2500 && [status $R master_link_status] eq {up}} else {fail "R did not get the merged data"}
        assert_equal 0 [$R exists gone]
        assert_equal v499 [$R get old:499]
        wait_for_digest_match [list $S $P $R]
    }
}
}
}

# The same for a plain replica R of S, which replaces its data at each full sync. With a dual channel sync the main link of R
# already gets the stream of S. A client that takes only the RDB (a backup) ends too.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {}}} {
    set S [srv -2 client]
    set P [srv -1 client]
    set R [srv 0 client]
    set h [srv 0 host]
    set sp [srv -2 port]
    set pp [srv -1 port]

    proc mm_merge_in_sync {S P h pp i} {
        $P acl setuser default -psync -sync
        $P client kill type replica
        $P set gone:$i p
        $P del gone:$i
        $P set new:$i n
        $P set fill [string repeat $i 100000]
        $P debug change-repl-id
        set before [status $S mm_merge_replid_changes]
        $P acl setuser default +psync +sync
        if {[status $S master_port] ne $pp} {$S replicaof $h $pp}
        wait_for_condition 100 80 {[$S get new:$i] eq {n} && [status $S mm_merge_in_progress] == 0 && [status $S mm_merge_replid_changes] > $before} else {
            fail "S did not merge from P"
        }
        assert_equal 0 [$S exists gone:$i]
        assert_equal 0 [status $S mm_merge_dropped_syncs]
        assert_equal 1 [status $S rdb_bgsave_in_progress]
    }

    test {MM merge: the full sync of a plain replica continues through two merges of the sender, then the replica gets the merged data} {
        $S eval {for i=0,499 do server.call('set','old:'..i,'v'..i) end for i=0,3 do server.call('set','gone:'..i,'s') end} 0
        $S config set rdb-key-save-delay 20000
        $R replicaof $h $sp
        wait_for_condition 100 50 {[status $S rdb_bgsave_in_progress] == 1} else {fail "S did not start the full sync"}
        $P config set repl-backlog-size 16384
        foreach i {0 1} {mm_merge_in_sync $S $P $h $pp $i}
        assert_equal 1 [status $S mm_merge_kept_syncs]
        $S config set rdb-key-save-delay 0
        wait_for_log_messages -2 {"*loaded the data before the last merge*"} 0 300 100
        wait_for_condition 300 100 {[$R dbsize] == 505 && [status $R master_link_status] eq {up}} else {fail "R did not get the merged data"}
        wait_for_digest_match [list $S $P $R]
    }

    test {MM merge: the dual channel full sync of a plain replica continues through a merge of the sender} {
        $R replicaof no one
        foreach n [list $S $R] {$n config set dual-channel-replication-enabled yes}
        $S config set rdb-key-save-delay 20000
        $R replicaof $h $sp
        wait_for_condition 100 50 {[string match "*state=bg_transfer*" [$S info replication]] && [status $S rdb_bgsave_in_progress] == 1} else {
            fail "S did not start a dual channel sync"
        }
        set loaded [count_log_message -2 "loaded the data before the last merge"]
        mm_merge_in_sync $S $P $h $pp 2
        $S set during s
        $S config set rdb-key-save-delay 0
        wait_for_condition 300 100 {[count_log_message -2 "loaded the data before the last merge"] == $loaded + 1} else {fail "the first sync did not end"}
        wait_for_condition 300 100 {[$R get new:2] eq {n} && [$R get during] eq {s} && [status $R master_link_status] eq {up}} else {
            fail "R did not get the merged data"
        }
        wait_for_digest_match [list $S $P $R]
    }

    test {MM merge: a backup of the RDB by a client continues through a merge of the sender} {
        set file [tmpfile backup.rdb]
        $S config set rdb-key-save-delay 10000
        set pid [exec src/valkey-cli {*}[valkeycli_tls_config "./tests"] -h $h -p $sp --rdb $file > /dev/null 2> /dev/null &]
        wait_for_condition 100 50 {[status $S rdb_bgsave_in_progress] == 1} else {fail "the backup did not start"}
        mm_merge_in_sync $S $P $h $pp 3
        $S config set rdb-key-save-delay 0
        wait_for_condition 100 100 {![process_is_alive $pid]} else {fail "the backup did not end"}
        assert_match "*RDB looks OK*" [exec src/valkey-check-rdb $file]
    }
}
}
}

# The RDB of the full sync to R goes to the disk of S, and S merges from P while the child writes it. C asks S for a full
# sync then. It must not use that RDB: it would get the replication ID after the merge with the data before it. R and C
# send no data covers, because the RDB for a node with covers never goes to the disk.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync no repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync no repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync no repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync no repl-diskless-load disabled}} {
    set S [srv -3 client]
    set P [srv -2 client]
    set R [srv -1 client]
    set C [srv 0 client]
    set h [srv 0 host]

    test {MM merge: a new node does not get the RDB from before a merge that the sender keeps for another node} {
        $S set gone s
        $S eval {for i=0,499 do server.call('set','old:'..i,'v'..i) end} 0
        after 10
        $P set gone p
        $P del gone
        $P set new:0 n
        foreach n [list $R $C] {$n debug mm-merge-cover-off 1}
        $S config set rdb-key-save-delay 20000
        $R replicaof add $h [srv -3 port]
        wait_for_condition 100 50 {[status $S rdb_bgsave_in_progress] == 1} else {fail "S did not start the full sync"}
        $S replicaof add $h [srv -2 port]
        wait_for_condition 100 80 {[$S exists new:0] == 1 && [status $S mm_merge_in_progress] == 0} else {fail "S did not merge from P"}
        assert_equal 1 [status $S mm_merge_kept_syncs]
        assert_equal 1 [status $S rdb_bgsave_in_progress]
        $C replicaof add $h [srv -3 port]
        wait_for_log_messages -3 {"*Can't attach the replica to the current BGSAVE*"} 0 100 50
        $S config set rdb-key-save-delay 0
        foreach n [list $C $R] {
            wait_for_condition 300 100 {[status $n master_link_status] eq {up} && [$n dbsize] == 501 && [$n exists new:0] == 1} else {
                fail "a node did not get the merged data: [$n dbsize]"
            }
            assert_equal 0 [$n exists gone]
        }
        wait_for_digest_match [list $S $P $R $C]
    }
}
}
}
}

# The same for a merge session: R has the primary X and merges from S. P has the primary Y and loses frames to S, so S
# merges from P.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    set S [srv -4 client]
    set P [srv -3 client]
    set Y [srv -2 client]
    set X [srv -1 client]
    set R [srv 0 client]
    set h [srv 0 host]
    set sp [srv -4 port]

    test {MM merge: a merge session of a peer continues through a merge of the sender, then the peer gets the merged data} {
        $S set gone s
        $S eval {for i=0,499 do server.call('set','old:'..i,'v'..i) end} 0
        $P replicaof add $h [srv -2 port]
        wait_for_condition 100 100 {[status $P master_link_status] eq {up}} else {fail "P did not connect to Y"}
        $P replicaof add $h $sp
        $R replicaof add $h [srv -1 port]
        wait_for_condition 100 100 {[status $P active_upstream_runtime_links] == 2 && [status $R master_link_status] eq {up}} else {
            fail "P and R did not connect"
        }
        $P set known p
        wait_for_condition 100 50 {[$S get known] eq {p} && [status $S rdb_bgsave_in_progress] == 0} else {fail "S did not get the write of P"}
        $S config set rdb-key-save-delay 40000
        $R replicaof add $h $sp
        $S replicaof add $h [srv 0 port]
        wait_for_condition 100 50 {[status $S rdb_bgsave_in_progress] == 1 && [status $S master_link_status] eq {up} && [status $S active_upstream_runtime_links] == 1} else {
            fail "S did not start the merge session of R"
        }
        $P config set rreplay-pending-max-entries 5
        $S config set requirepass keptpass
        $S client kill type normal skipme yes
        set dropped [mm_upstream_line_field $P $h $sp replay_pending_dropped]
        $P set gone p
        $P del gone
        for {set k 0} {$k < 50} {incr k} {$P set new:$k n$k}
        mm_wait_lost_frames $P $h $sp $dropped
        $S config set requirepass ""
        wait_for_condition 100 80 {[$S get new:0] eq {n0} && [status $S mm_merge_in_progress] == 0} else {fail "S did not merge from P"}
        assert_equal 0 [$S exists gone]
        assert_equal 0 [status $S mm_merge_dropped_syncs]
        assert_equal 1 [status $S mm_merge_kept_syncs]
        assert_equal 1 [status $S rdb_bgsave_in_progress]
        $S config set rdb-key-save-delay 0
        wait_for_condition 300 100 {[$R dbsize] == 551 && [$R get new:49] eq {n49} && [$R exists gone] == 0} else {fail "R did not get the merged data"}
        assert_equal v499 [$R get old:499]
        assert_equal [srv -1 port] [status $R master_port]
        assert_morethan [status $R mm_merge_filtered_skipped] 400
        wait_for_digest_match [list $S $R]
    }
}
}
}
}
}

# S and its replica R lack a key that P has, but both have all frames of it. S gets it with a merge, and then does 16 more
# merges while R cannot connect. R then asks with the replication ID from before all of them: it must get all keys, because
# its data covers do not show that it lacks the key. The next sync of R is filtered again.
proc mm_stale_merge {S P host pport key} {
    $S replicaof no one
    $P set $key v
    $S replicaof $host $pport
    wait_for_condition 200 50 {[$S get $key] eq {v} && [status $S master_link_status] eq {up} && [status $S mm_merge_in_progress] == 0} else {
        fail "S did not merge $key from P"
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled mm-divergence-repair no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled mm-divergence-repair no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load disabled mm-divergence-repair no}} {
    set P [srv -2 client]
    set S [srv -1 client]
    set R [srv 0 client]
    set h [srv 0 host]
    set pp [srv -2 port]

    test {MM merge: a replica that missed 17 merges of its primary gets the data that no frame shows} {
        $S replicaof $h $pp
        $R replicaof $h [srv -1 port]
        foreach n [list $S $R] {
            wait_for_condition 100 100 {[status $n master_link_status] eq {up}} else {fail "a node did not connect"}
        }
        $P set hidden v
        $P set seen v
        wait_for_condition 100 50 {[$R get seen] eq {v}} else {fail "R did not get the frames of P"}
        set written [clock microseconds]
        set id [status $P mm_origin_id]
        wait_for_condition 200 100 {[regexp "id=$id,\[^\r\n\]*data_cover=(\[0-9\]+)" [$R info multimaster] -> cover] && $cover > $written} else {
            fail "R has no data cover for the writes of P"
        }
        foreach n [list $S $R] {$n eval {server.set_repl(server.REPL_NONE); return server.call('del', 'hidden')} 0}
        $S acl setuser default -psync -sync
        $S client kill type replica
        $S debug mm-merge-cover-off 1
        mm_stale_merge $S $P $h $pp m:0
        assert_equal v [$S get hidden]
        assert_equal 0 [$R exists hidden]
        for {set i 1} {$i < 17} {incr i} {mm_stale_merge $S $P $h $pp m:$i}
        assert_morethan_equal [status $S mm_merge_replid_changes] 17
        $S acl setuser default +psync +sync
        wait_for_condition 100 100 {[status $R master_link_status] eq {up} && [$R get m:16] eq {v}} else {fail "R did not sync"}
        assert_equal v [$R get hidden]
        wait_for_digest_match [list $P $S $R]

        set filtered [status $S mm_merge_filter_rdbs]
        mm_stale_merge $S $P $h $pp m:17
        wait_for_condition 100 100 {[status $R master_link_status] eq {up} && [$R get m:17] eq {v}} else {fail "R did not sync again"}
        assert_equal [expr {$filtered + 1}] [status $S mm_merge_filter_rdbs]
    }

    test {MM merge: a replica that missed a merge of its primary before a restart gets the data that no frame shows} {
        $P set hidden2 v
        $P set seen2 v
        wait_for_condition 100 50 {[$R get seen2] eq {v}} else {fail "R did not get the frames of P"}
        set written [clock microseconds]
        wait_for_condition 200 100 {[regexp "id=$id,\[^\r\n\]*data_cover=(\[0-9\]+)" [$R info multimaster] -> cover] && $cover > $written} else {
            fail "R has no data cover for the writes of P"
        }
        foreach n [list $S $R] {$n eval {server.set_repl(server.REPL_NONE); return server.call('del', 'hidden2')} 0}
        $S acl setuser default -psync -sync
        $S client kill type replica
        mm_stale_merge $S $P $h $pp m:18
        assert_equal v [$S get hidden2]
        assert_equal 0 [$R exists hidden2]
        set dir [lindex [$S config get dir] 1]
        assert_match "*replid *" [exec cat $dir/mm-node.local]
        wait_for_condition 100 50 {[exec cat $dir/mm-node.local] eq [exec cat $dir/mm-node.local.copy]} else {fail "the copy of mm-node.local is old"}
        $S save
        restart_server -1 true false
        set S [srv -1 client]
        wait_for_condition 200 100 {[status $R master_link_status] eq {up} && [$R get m:18] eq {v}} else {fail "R did not sync"}
        assert_equal v [$R get hidden2]
    }
}
}
}

# A full sync with merge of many keys into a node without data, with slow merge steps (multi-master-merge-step-delay):
# the load of the key clocks (AUX) and the steps after the load take seconds. A client writes new keys and keys of the
# peer RDB during the whole merge: no write waits for a phase of the merge, and LWW keeps each client write. The keys
# without local state take the fast path or the bulk load, and the digests stay equal without a computation after the
# merge.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: client writes do not wait for the key clocks or the steps after the load of a merge} {
        set n 100000
        $A eval {for i=1,tonumber(ARGV[1]) do server.call('set','mmw:'..i,i) end} 0 $n
        $A eval {for i=1,1000 do server.call('del','mmw:'..i) end} 0
        set fast [expr {[status $B mm_merge_fast_keys] + [status $B mm_merge_bulk_keys]}]
        $B config set multi-master-merge-step-delay 20000
        $B replicaof add $A_host $A_port
        wait_for_condition 500 10 {
            [getInfoProperty [$B info multimaster] mm_merge_in_progress] == 1
        } else {
            fail "B did not start the merge"
        }
        set max_ms 0
        set w 0
        set in_merge 1
        while {$in_merge} {
            set t [clock milliseconds]
            $B set mmw:c:$w c$w
            $B set mmw:[expr {2000 + $w}] c$w
            set d [expr {[clock milliseconds] - $t}]
            if {$d > $max_ms} { set max_ms $d }
            incr w
            set in_merge [expr {[getInfoProperty [$B info multimaster] mm_merge_in_progress] == 1 || [status $B master_link_status] ne {up}}]
            after 20
        }
        $B config set multi-master-merge-step-delay 0
        assert_morethan $w 50
        if {!$::valgrind} {
            assert_lessthan $max_ms 500
            assert_lessthan [status $B mm_merge_held_max_ms] 500
        }
        assert_morethan_equal [expr {[status $B mm_merge_fast_keys] + [status $B mm_merge_bulk_keys] - $fast}] [expr {$n - 1000 - $w}]
        wait_for_condition 100 100 {
            [$A debug digest] eq [$B debug digest] && [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "A and B differ after the merge"
        }
        assert_equal OK [$B debug mm-digest-check]
        assert_equal OK [$A debug mm-digest-check]
        for {set i 0} {$i < $w} {incr i} {
            assert_equal c$i [$B get mmw:c:$i]
            assert_equal c$i [$A get mmw:[expr {2000 + $i}]]
        }
        assert_equal 0 [$B exists mmw:1 mmw:500 mmw:1000]
        assert_equal [$A dbsize] [$B dbsize]
    }
}
}

# Wait until r has no AOF rewrite that runs and no AOF rewrite that is scheduled. A merge with changes schedules a
# rewrite (aof_rewrite_scheduled) that serverCron() starts later, so a wait for aof_rewrite_in_progress only can end
# before that rewrite starts. Both fields are from one INFO: serverCron() can start the rewrite between two of them.
proc mm_aof_rewrite_idle {r} {
    wait_for_condition 600 50 {
        [set info [$r info persistence]] ne {} && [getInfoProperty $info aof_rewrite_in_progress] == 0 &&
        [getInfoProperty $info aof_rewrite_scheduled] == 0
    } else {
        fail "an AOF rewrite of [$r config get port] runs or is scheduled: [$r info persistence]"
    }
}

# BGREWRITEAOF on r after the end of the rewrites that run or are scheduled (else BGREWRITEAOF can get "Background append
# only file rewriting already in progress"), then wait for the end of the new rewrite.
proc mm_aof_rewrite {r} {
    mm_aof_rewrite_idle $r
    $r bgrewriteaof
    mm_aof_rewrite_idle $r
}

# The MVCC state items of the base of the last AOF rewrite of r (aof-use-rdb-preamble no), as a sorted list: the key
# clocks with their element state (KEY), the list states (LIST) and the logs of partial writes (OPS, OPSPUT, OPSMARK).
# The GC floors (LISTGC, OPSGC) follow the time of the rewrite and are not in the list. The element state of a key is
# in the order of a hash table, so it is compared as a sorted list of its bytes.
proc mm_bulk_aof_state {r} {
    set dir [file join [lindex [$r config get dir] 1] [lindex [$r config get appenddirname] 1]]
    set base [lindex [lsort -dictionary [glob -nocomplain [file join $dir *.base.aof]]] end]
    set fh [open $base rb]
    set data [read $fh]
    close $fh
    set arity {CLOCK 1 FRAME 1 KEY 4 FLUSH 4 SHUTDOWN 1 DCOVER 1 FUNCS 1 LIST 2 LISTBASE 3 LISTCLEAR 1 RULES 1 LISTGC 1
               OPS 2 OPSPUT 2 OPSREWIND 4 OPSVAL 2 OPSTTL 2 RESET 2 GROUP 4 OPSMARK 2 OPSGONE 1 LISTGONE 1 OPSGC 1 DROP 1 UNSHOWN 1}
    set items {}
    set i 0
    set n [string length $data]
    while {$i < $n} {
        set e [string first "\r\n" $data $i]
        set argc [string range $data [expr {$i + 1}] [expr {$e - 1}]]
        set i [expr {$e + 2}]
        set cmd {}
        for {set a 0} {$a < $argc} {incr a} {
            set e [string first "\r\n" $data $i]
            set len [string range $data [expr {$i + 1}] [expr {$e - 1}]]
            set i [expr {$e + 2}]
            lappend cmd [string range $data $i [expr {$i + $len - 1}]]
            set i [expr {$i + $len + 2}]
        }
        if {![string equal -nocase [lindex $cmd 0] mvccstate]} continue
        set j 1
        while {$j < [llength $cmd]} {
            set item [string toupper [lindex $cmd $j]]
            if {![dict exists $arity $item]} { fail "unknown MVCCSTATE item $item" }
            set args [lrange $cmd [expr {$j + 1}] [expr {$j + [dict get $arity $item]}]]
            if {$item eq {KEY}} {
                lset args 3 [join [lsort [split [lindex $args 3] {}]] {}]
            }
            if {$item in {KEY LIST OPS OPSPUT OPSMARK}} { lappend items [list $item {*}$args] }
            incr j [expr {1 + [dict get $arity $item]}]
        }
    }
    return [lsort $items]
}

proc mm_bulk_wait_merged {A B} {
    wait_for_condition 500 20 {
        [status $B master_link_status] eq {up} && [status $B mm_merge_in_progress] == 0 &&
        [status $B mm_merge_last_ms] ne {} && [$B dbsize] == [$A dbsize]
    } else {
        fail "the node did not merge the RDB of its peer"
    }
}

# A full sync with merge into a node without data takes the key clocks and tie-breaks of the peer RDB as a whole
# (mm_merge_bulk_loads) and merges one by one only the keys with more work: element entries, lists, logs of partial
# writes. The data, the key clocks, the element, list and log states and the digests are the same as with the merge of
# each key (DEBUG MM-MERGE-PER-KEY 1). The HLC (mvcc_clock) is not compared between the two nodes: A raises it about
# once a second also without writes, and B and C take it from the stream of A, so two reads can see two values. The
# test checks that both merges took the HLC of A.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 appendonly yes aof-use-rdb-preamble no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 appendonly yes aof-use-rdb-preamble no}} {
    set A [srv -2 client]
    set A_host [srv -2 host]
    set A_port [srv -2 port]
    set B [srv -1 client]
    set C [srv 0 client]

    test {MM merge: a merge into a node without data takes the key clocks of the peer as a whole, with the state of the merge of each key} {
        $A eval {
            for i=1,3000 do server.call('set','bk:s:'..i,'v'..i) end
            for i=1,300 do
                server.call('set','bk:t:'..i,'t'..i)
                server.call('pexpire','bk:t:'..i,100000000)
                server.call('hset','bk:h:'..i,'f1','a','f2','b')
                server.call('hset','bk:h:'..i,'f3','c')
                server.call('hdel','bk:h:'..i,'f2')
                server.call('set','bk:d:'..i,'x')
                server.call('del','bk:d:'..i)
            end
            for i=1,100 do
                server.call('sadd','bk:set:'..i,'a','b','c')
                server.call('srem','bk:set:'..i,'b')
                server.call('zadd','bk:z:'..i,1,'a',2,'b')
                server.call('rpush','bk:l:'..i,'a','b','c')
                server.call('lpop','bk:l:'..i)
                server.call('xadd','bk:x:'..i,'*','f','v')
                server.call('set','bk:n:'..i,'5')
                server.call('incr','bk:n:'..i)
                server.call('append','bk:s:'..i,'+')
            end
        } 0
        $A select 1
        $A eval {for i=1,200 do server.call('set','bk:db1:'..i,i) end server.call('del','bk:db1:1')} 0
        $A select 9
        set a_clock [status $A mvcc_clock]
        $C debug mm-merge-per-key 1
        foreach n [list $B $C] {
            $n replicaof add $A_host $A_port
            mm_bulk_wait_merged $A $n
        }
        assert_equal 1 [status $B mm_merge_bulk_loads]
        assert_morethan [status $B mm_merge_bulk_keys] 3000
        assert_equal 0 [status $C mm_merge_bulk_loads]
        assert_equal 0 [status $C mm_merge_bulk_keys]
        assert_morethan [status $C mm_merge_fast_keys] 3000
        wait_for_digest_match [list $A $B $C]
        assert_equal [status $A mm_digest] [status $B mm_digest]
        assert_equal [status $A mm_digest] [status $C mm_digest]
        foreach f {mvcc_key_clock_entries mvcc_key_tie_break_entries mvcc_key_elems_entries mm_merge_changes_last} {
            assert_equal [list $f [status $C $f]] [list $f [status $B $f]]
        }
        foreach n [list $B $C] {assert {[status $n mvcc_clock] >= $a_clock}}
        assert_equal OK [$B debug mm-digest-check]
        assert_equal OK [$C debug mm-digest-check]
        foreach n [list $B $C] { mm_aof_rewrite $n }
        set bs [mm_bulk_aof_state $B]
        set cs [mm_bulk_aof_state $C]
        assert_morethan [llength $bs] 4000
        if {$bs ne $cs} {
            set onlyb {}
            set onlyc {}
            foreach i $bs { if {[lsearch -exact -sorted $cs $i] < 0} { lappend onlyb $i } }
            foreach i $cs { if {[lsearch -exact -sorted $bs $i] < 0} { lappend onlyc $i } }
            fail "MVCC state differs: [llength $onlyb] items only with the bulk load, e.g. [lrange $onlyb 0 2]; [llength $onlyc] items only with the merge of each key, e.g. [lrange $onlyc 0 2]"
        }
        $C debug mm-merge-per-key 0
    }
}
}
}

# The KEY items of the MVCC state of the base of the last AOF rewrite of r (mm_bulk_aof_state()) for the keys that
# start with prefix.
proc mm_bulk_aof_keys {r prefix} {
    set keys {}
    foreach i [mm_bulk_aof_state $r] {
        if {[lindex $i 0] eq {KEY} && [string first $prefix [string range [lindex $i 1] 8 end]] == 0} { lappend keys $i }
    }
    return $keys
}

# A merge into a node without data moves the element clocks and the field TTL registers of the peer element entries of
# collections to the keys, without a copy (mm_merge_elems_moved), if the key clock after the take is the peer key clock
# (em:h, em:t, em:s; a field TTL write also stamps the value clock). A sorted set with a log of partial writes (em:z,
# ZINCRBY) takes the full path and gets a copy. The keys then have the same key clocks, element clocks and field TTL
# registers as on the peer, and an element write after the load uses the element clocks.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 appendonly yes aof-use-rdb-preamble no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 appendonly yes aof-use-rdb-preamble no}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: a merge into a node without data moves the element clocks of the peer to the keys, as on the peer} {
        $A eval {
            for i=1,200 do
                server.call('hset','em:h:'..i,'f1','a','f2','b','f3','c','f4','d')
                server.call('hpexpire','em:h:'..i,100000000,'FIELDS',1,'f4')
                server.call('hset','em:h:'..i,'f2','B')
                server.call('hdel','em:h:'..i,'f3')
                server.call('hset','em:t:'..i,'f1','a','f2','b')
                server.call('hpexpire','em:t:'..i,100000000,'FIELDS',1,'f2')
                server.call('sadd','em:s:'..i,'a','b','c')
                server.call('srem','em:s:'..i,'b')
                server.call('zadd','em:z:'..i,1,'a',2,'b')
                server.call('zincrby','em:z:'..i,5,'a')
            end
            for i=1,2000 do server.call('set','em:str:'..i,i) end
        } 0
        $B replicaof add $A_host $A_port
        mm_bulk_wait_merged $A $B
        assert_equal 1 [status $B mm_merge_bulk_loads]
        assert_equal 600 [status $B mm_merge_elems_moved]
        wait_for_digest_match [list $A $B]
        assert_equal OK [$B debug mm-digest-check]
        foreach n [list $A $B] { mm_aof_rewrite $n }
        set as [mm_bulk_aof_keys $A em:]
        set bs [mm_bulk_aof_keys $B em:]
        assert_equal 2800 [llength $as]
        assert_equal $as $bs
        assert_equal {f1 f2 f4} [lsort [$B hkeys em:h:7]]
        assert_equal {B} [$B hmget em:h:7 f2]
        $B hset em:h:7 f2 x
        $B srem em:s:7 a
        $B zadd em:z:7 9 b
        assert_equal OK [$B debug mm-digest-check]
        assert_equal {x} [$B hmget em:h:7 f2]
        assert_equal {c} [$B smembers em:s:7]
    }
}
}

# A merge into a node without data moves the peer element entry of a hash whose last write is a field TTL write
# (HPEXPIRE, HPEXPIREAT of two fields, HPERSIST) to the key without a copy (mm_merge_elems_moved): a field TTL write
# stamps the value clock of the entry and the key clock, so the key clock after the take is the peer key clock. The
# key clocks, element clocks and field TTL registers are the same as on the peer, the fields keep their TTLs, and a
# later field TTL write and an element write use the moved clocks.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 appendonly yes aof-use-rdb-preamble no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 appendonly yes aof-use-rdb-preamble no}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: a merge into a node without data moves the element clocks of a hash whose last write is a field TTL write} {
        set rd [valkey_deferring_client -1]
        for {set i 1} {$i <= 200} {incr i} {
            $rd hset ft:e:$i f1 a f2 b f3 c
            $rd hpexpire ft:e:$i 100000000 FIELDS 1 f2
            $rd hset ft:a:$i f1 a f2 b f3 c
            $rd hset ft:a:$i f3 C
            $rd hpexpireat ft:a:$i 4102444800000 FIELDS 2 f1 f3
            $rd hset ft:p:$i f1 a f2 b
            $rd hpexpire ft:p:$i 100000000 FIELDS 2 f1 f2
            $rd hpersist ft:p:$i FIELDS 1 f1
        }
        for {set i 0} {$i < 1600} {incr i} { $rd read }
        $rd close
        $A eval {for i=1,2000 do server.call('set','ft:str:'..i,i) end} 0
        $B replicaof add $A_host $A_port
        mm_bulk_wait_merged $A $B
        assert_equal 1 [status $B mm_merge_bulk_loads]
        assert_equal 600 [status $B mm_merge_elems_moved]
        wait_for_digest_match [list $A $B]
        assert_equal OK [$B debug mm-digest-check]
        foreach k {ft:e:7 ft:a:7 ft:p:7} {
            assert_equal [$A hpexpiretime $k FIELDS 3 f1 f2 f3] [$B hpexpiretime $k FIELDS 3 f1 f2 f3]
        }
        assert_equal {-1 4102444800000 4102444800000} [$B hpexpiretime ft:a:7 FIELDS 3 f2 f1 f3]
        assert_equal -1 [$B hpexpiretime ft:p:7 FIELDS 1 f1]
        foreach n [list $A $B] { mm_aof_rewrite $n }
        set as [mm_bulk_aof_keys $A ft:]
        set bs [mm_bulk_aof_keys $B ft:]
        assert_equal 2600 [llength $as]
        assert_equal $as $bs
        $B hpexpire ft:e:7 200000000 FIELDS 1 f1
        $B hset ft:a:7 f3 x
        assert_equal OK [$B debug mm-digest-check]
        assert_equal {x} [$B hmget ft:a:7 f3]
        assert_morethan [lindex [$B hpexpiretime ft:e:7 FIELDS 1 f1] 0] 0
    }
}
}

# A merge into a node without data decodes each element entry of the peer RDB one time (mm_merge_elems_decoded): the
# step after the load takes the peer entries that the load did not move from the entries that the merge decoded, not
# from a second decode. The keys have element entries of hashes, sets and sorted sets, of hashes with a field TTL
# write as their last write, of deleted hashes and of strings with a TTL write. The node then has the same number of
# element entries and the same digest as the peer, and the same key clocks and element entries for all keys, also the
# TTL history of the strings (the TTL write of SET before PEXPIRE, and the key TTL before PEXPIRE).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 appendonly yes aof-use-rdb-preamble no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 appendonly yes aof-use-rdb-preamble no}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: a merge into a node without data decodes each element entry of the peer one time} {
        $A eval {
            for i=1,200 do
                server.call('hset','ed:h:'..i,'f1','a','f2','b','f3','c')
                server.call('hdel','ed:h:'..i,'f3')
                server.call('hset','ed:t:'..i,'f1','a','f2','b')
                server.call('hpexpire','ed:t:'..i,100000000,'FIELDS',1,'f2')
                server.call('sadd','ed:s:'..i,'a','b','c')
                server.call('srem','ed:s:'..i,'b')
                server.call('zadd','ed:z:'..i,1,'a',2,'b')
                server.call('zincrby','ed:z:'..i,5,'a')
                server.call('hset','ed:d:'..i,'f1','a')
                server.call('hdel','ed:d:'..i,'f1')
                server.call('set','ed:x:'..i,i)
                server.call('pexpire','ed:x:'..i,100000000)
            end
            for i=1,2000 do server.call('set','ed:str:'..i,i) end
        } 0
        set entries [status $A mvcc_key_elems_entries]
        assert_morethan $entries 800
        $B replicaof add $A_host $A_port
        mm_bulk_wait_merged $A $B
        assert_equal 1 [status $B mm_merge_bulk_loads]
        assert_equal $entries [status $B mm_merge_elems_decoded]
        wait_for_digest_match [list $A $B]
        assert_equal OK [$B debug mm-digest-check]
        assert_equal $entries [status $B mvcc_key_elems_entries]
        foreach n [list $A $B] { mm_aof_rewrite $n }
        set as [mm_bulk_aof_keys $A ed:]
        set bs [mm_bulk_aof_keys $B ed:]
        assert_equal 3200 [llength $as]
        assert_equal $as $bs
    }
}
}

# Send RREPLAY frames of the origin 3333... to each node {host port} of nodes on a new peer link (db 9). A frame is {ts
# CMD args} (a full write of KEY) or {ts OP CMD args} (a partial write of KEY, as MMOP). The replay ID is part of the
# tie-break of the clock, so each node gets a frame with the same replay ID.
proc mm_ttl_frames {nodes key frames} {
    set origin 3333333333333333333333333333333333333333
    set rid0 $::mm_ttl_rid
    foreach node $nodes {
        set peer [valkey {*}$node]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        set rid $rid0
        foreach f $frames {
            set ts [lindex $f 0]
            set f [string map [list KEY $key] [lrange $f 1 end]]
            if {[lindex $f 0] eq {OP}} { set f [list MMOP $key $ts $origin {*}[lrange $f 1 end]] }
            mm_peer_rreplay $peer $origin 9 [incr rid] $ts {*}$f
        }
        $peer close
    }
    set ::mm_ttl_rid $rid
}
set ::mm_ttl_rid 0

# A merge keeps the TTL history of the keys (spec 017: the TTL writes before the last TTL write, and the key TTL just
# before each TTL write), as the peer has it, in the fast path (a key without local state, a hash whose element clocks
# move) and in the full path (a string and a hash with an older local state that the peer has too). A late TTL write
# and late partial writes after the merge then give the same value and TTL on both nodes, the clock order: the string
# 5 with the TTL of the last TTL write (an INCREX whose TTL ends before the INCRBY, or the TTL of SET that ends before
# the INCRBY), the hash with its fields (the TTL of the late TTL write does not end before the next TTL write). B gets
# the late frames first, so it decides with its own state, not with the frames that A sends on. The KEY items of an
# AOF rewrite are then the same.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 appendonly yes appendfsync always aof-use-rdb-preamble no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 appendonly yes appendfsync always aof-use-rdb-preamble no}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]
    set an [list $A_host $A_port]
    set bn [list [srv 0 host] [srv 0 port]]

    test {MM merge: a merge keeps the TTL history of a key, so a late TTL write or partial write gives the same value on both nodes} {
        foreach n [list $A $B] { $n debug mm-gc-pause 1 }
        set t [expr {[clock microseconds] + 70000000}]
        set m [expr {$t + 1000000}]
        set at [expr {$m / 1000 + 60000}]
        set far [expr {$m / 1000 + 120000}]
        set str [list "$t SET KEY 1" "$m PEXPIREAT KEY $at"]
        set hash [list "$t HSET KEY f 1" "[expr {$t + 20}] PEXPIREAT KEY $far" "$m PEXPIREAT KEY $at"]
        mm_ttl_frames [list $an $bn] th:s:l [list "[expr {$t - 1000}] SET KEY 0"]
        mm_ttl_frames [list $an $bn] th:h:l [list "[expr {$t - 1000}] HSET KEY g 1"]
        foreach k {th:s:f th:s:l} { mm_ttl_frames [list $an] $k $str }
        mm_ttl_frames [list $an] th:s:x [list "$t SET KEY 1 PXAT [expr {$t / 1000 + 50}]" "$m PEXPIREAT KEY $at"]
        foreach k {th:h:f th:h:l} { mm_ttl_frames [list $an] $k $hash }
        $B replicaof add $A_host $A_port
        mm_bulk_wait_merged $A $B
        wait_for_digest_match [list $A $B]
        set late [list "[expr {$t + 100}] OP INCREX BYINT 1 PXAT [expr {$t / 1000 + 50}]" "[expr {$t + 100000}] OP INCRBY 5"]
        set ttl [list "[expr {$t + 10}] PEXPIREAT KEY [expr {$t / 1000 + 50}]"]
        foreach k {th:s:f th:s:l} { mm_ttl_frames [list $bn $an] $k $late }
        mm_ttl_frames [list $bn $an] th:s:x [list "[expr {$t + 100000}] OP INCRBY 5"]
        foreach k {th:h:f th:h:l} { mm_ttl_frames [list $bn $an] $k $ttl }
        set want [list th:s:f 5 $at th:s:l 5 $at th:s:x 5 $at th:h:f {f 1} $at th:h:l {f 1 g 1} $at]
        foreach n [list $B $A] {
            set got {}
            foreach k {th:s:f th:s:l th:s:x th:h:f th:h:l} {
                lappend got $k [expr {[$n type $k] eq {hash} ? [lsort -stride 2 [$n hgetall $k]] : [$n get $k]}] [$n pexpiretime $k]
            }
            assert_equal $want $got
        }
        wait_for_digest_match [list $A $B]
        foreach n [list $A $B] { mm_aof_rewrite $n }
        set as [mm_bulk_aof_keys $A th:]
        assert_equal 5 [llength $as]
        assert_equal $as [mm_bulk_aof_keys $B th:]
    }
}
}

# Local keys and client writes during a bulk load (a merge into a node with few local keys that takes the key clocks
# of the peer as a whole): local keys from before the merge (also keys that the peer has, with older clocks), a write
# before the first key (the key clocks of the AUX fields load), a write of a key that the load did not add yet, of a
# tombstone of the peer, of a key that the load added (also a delete and a new write of it), and an element write of a
# hash of the peer. Each such key gets its peer key clock back and merges as one key, so LWW keeps each local and
# client write, and the two nodes have the same data and digests after a merge in the other way.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]
    set B_host [srv 0 host]
    set B_port [srv 0 port]

    test {MM merge: local keys and client writes during a bulk load of a merge into a node with few keys keep LWW} {
        set n 20000
        $A eval {
            for i=1,tonumber(ARGV[1]) do server.call('set','bw:s:'..i,'v'..i) end
            for i=1,200 do
                server.call('hset','bw:h:'..i,'f1','a','f2','b')
                server.call('set','bw:d:'..i,'x')
                server.call('del','bw:d:'..i)
            end
        } 0 $n
        for {set i 1} {$i <= 50} {incr i} { $B set bw:loc:$i l$i }
        $B set bw:s:2 local
        $B hset bw:h:2 lf lv
        $B set bw:d:22 local
        $B config set multi-master-merge-step-delay 100000
        $B config set key-load-delay 100
        $B replicaof add $A_host $A_port
        wait_for_condition 500 10 {[status $B mm_merge_in_progress] == 1} else {
            fail "B did not start the merge"
        }
        $B set bw:aux:new x
        $B set bw:s:1 aux
        assert_equal 0 [status $B mm_merge_bulk_loads]
        wait_for_condition 500 10 {[status $B mm_merge_bulk_loads] == 1 && [$B dbsize] > 2000} else {
            fail "B did not take the key clocks of A as a whole"
        }
        set keys {}
        for {set i 101} {$i <= 300} {incr i} { lappend keys bw:s:$i }
        set loaded {}
        foreach k $keys v [$B mget {*}$keys] { if {$v ne {}} { lappend loaded $k } }
        set args {}
        foreach k $keys { lappend args $k c:$k }
        $B mset {*}$args
        foreach k [lrange $loaded 0 4] {
            $B del $k
            $B set $k c2:$k
        }
        set args {}
        for {set i 1} {$i <= 20} {incr i} { lappend args bw:d:$i c:bw:d:$i }
        $B mset {*}$args
        $B hset bw:h:1 cf cv
        $B hset bw:h:200 cf cv
        assert_equal 1 [status $B mm_merge_in_progress]
        assert_lessthan [$B dbsize] $n
        wait_for_condition 1000 20 {[status $B mm_merge_in_progress] == 0 && [status $B master_link_status] eq {up}} else {
            fail "B did not end the merge"
        }
        $B config set key-load-delay 0
        $B config set multi-master-merge-step-delay 0
        assert_morethan [llength $loaded] 0
        assert_lessthan [llength $loaded] 200
        assert_equal 1 [status $B mm_merge_bulk_loads]
        assert_equal x [$B get bw:aux:new]
        assert_equal aux [$B get bw:s:1]
        assert_equal local [$B get bw:s:2]
        assert_equal local [$B get bw:d:22]
        assert_equal {a b lv} [lsort [$B hmget bw:h:2 f1 f2 lf]]
        for {set i 1} {$i <= 50} {incr i} { assert_equal l$i [$B get bw:loc:$i] }
        foreach k $keys {
            if {[lsearch [lrange $loaded 0 4] $k] >= 0} {
                assert_equal c2:$k [$B get $k]
            } else {
                assert_equal c:$k [$B get $k]
            }
        }
        for {set i 1} {$i <= 20} {incr i} { assert_equal c:bw:d:$i [$B get bw:d:$i] }
        assert_equal 0 [$B exists bw:d:21]
        foreach i {1 200} { assert_equal {a b cv} [lsort [$B hmget bw:h:$i f1 f2 cf]] }
        assert_equal OK [$B debug mm-digest-check]
        $A replicaof add $B_host $B_port
        mm_bulk_wait_merged $B $A
        wait_for_digest_match [list $A $B]
        wait_for_condition 100 100 {[status $A mm_digest] eq [status $B mm_digest]} else {
            fail "A and B have different digests"
        }
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
    }
}
}

# A bulk load that fails (the link of the primary drops during the load) keeps only the key clocks of the keys that it
# added, as a failed merge of each key: the peer key clocks of the other keys and the tombstones of the peer go. The
# next full sync then merges all keys.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load swapdb}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: a failed bulk load keeps only the key clocks of the keys that it added} {
        set n 3000
        $A eval {
            for i=1,tonumber(ARGV[1]) do server.call('set','bf:s:'..i,'v') end
            for i=1,500 do server.call('set','bf:d:'..i,'x') server.call('del','bf:d:'..i) end
        } 0 $n
        $A config set rdb-key-save-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        set from [count_log_lines 0]
        $B replicaof add $A_host $A_port
        wait_for_condition 500 10 {[status $B mm_merge_bulk_loads] == 1 && [$B dbsize] > 300} else {
            fail "B did not start a bulk load"
        }
        $A config set requirepass mmtestpass
        $A client kill type replica
        $A config set rdb-key-save-delay 0
        wait_for_log_messages 0 {"*keeping the partly merged data (multi-master)*"} $from 500 10
        wait_for_log_messages 0 {"*the load failed, removed * peer key clocks*"} $from 500 10
        set size [$B dbsize]
        assert_lessthan $size $n
        assert_equal $size [status $B mvcc_key_clock_entries]
        assert_equal $size [status $B mvcc_key_tie_break_entries]
        assert_equal 0 [$B exists bf:d:1]
        assert_equal OK [$B debug mm-digest-check]
        $A config set requirepass {}
        mm_bulk_wait_merged $A $B
        wait_for_digest_match [list $A $B]
        assert_equal [status $A mm_digest] [status $B mm_digest]
        assert_equal [status $A mvcc_key_clock_entries] [status $B mvcc_key_clock_entries]
        assert_equal OK [$B debug mm-digest-check]
    }
}
}

# Clients make partial writes in the steps after the load of a merge: while the walk takes the logs of the writes of the
# load (join), and before the steps of a DEL (del) and of a FLUSHDB (flush) of the peer. Each write must stay, one time.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM merge: a partial write of a client in the steps after the load is not lost and does not count two times} {
        set A [srv -1 client]
        set B [srv 0 client]
        for {set i 0} {$i < 100} {incr i} {$B set mpw:flush:$i 10}
        after 10
        $A flushdb
        after 10
        for {set i 0} {$i < 100} {incr i} {$B mset mpw:join:$i 10 mpw:del:$i 10}
        after 10
        for {set i 0} {$i < 100} {incr i} {$A set mpw:del:$i 1; $A del mpw:del:$i}
        for {set i 0} {$i < 3000} {incr i} {$A set mpw:a:$i 1}
        $B debug mm-merge-per-key 1
        $B config set key-load-delay 1000
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 500 10 {[status $B loading] == 1 && [status $B rdb_last_load_keys_loaded] > 5} else {fail "no load"}
        set rd [valkey_deferring_client]
        for {set i 0} {$i < 6000} {incr i} {$rd incr mpw:load:[expr {$i % 300}]}
        for {set i 0} {$i < 6000} {incr i} {$rd read}
        $B config set multi-master-merge-step-delay 400000
        $B config set key-load-delay 0
        wait_for_condition 5000 1 {[status $B rdb_last_load_keys_loaded] >= 3000} else {fail "the load did not end"}
        for {set i 0} {$i < 100} {incr i} {$B incr mpw:join:$i}
        for {set i 0} {$i < 100} {incr i} {$rd incr mpw:del:$i; $rd incr mpw:flush:$i}
        for {set i 0} {$i < 200} {incr i} {$rd read}
        assert_equal 1 [status $B loading]
        $B config set multi-master-merge-step-delay 0
        wait_for_condition 300 100 {[status $B master_link_status] eq {up}} else {fail "no merge"}
        $B replicaof remove [srv -1 host] [srv -1 port]
        for {set i 0} {$i < 100} {incr i} {$A incrby mpw:join:$i 5}
        $B replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 300 100 {[status $B master_link_status] eq {up}} else {fail "no second merge"}
        foreach {k want} {join 16 del 1 flush 1} {
            set bad {}
            for {set i 0} {$i < 100} {incr i} {
                set v [$B get mpw:$k:$i]
                if {$v ne $want} {lappend bad $k:$i=$v}
            }
            assert_equal {} $bad
        }
        $rd close
    }
}
}

# A full sync with merge that takes 1.5 s (DEBUG MM-MERGE-LOAD-DELAY) processes events in its event loop turn. The
# latency event mm-eventloop gets the longest time without a poll of events in that turn, not the whole turn, so a real
# stop in the same second shows; the whole turn goes to mm-eventloop-blocked.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: mm-eventloop has the stops of the event loop in a full sync with merge, not the whole merge} {
        for {set i 0} {$i < 100} {incr i} {$A set mel:a$i $i}
        for {set i 0} {$i < 100} {incr i} {$B set mel:b$i $i}
        $B debug mm-merge-load-delay 1500
        $B config set latency-monitor-threshold 1
        $B latency reset
        $B replicaof add $A_host $A_port
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up} && [getInfoProperty [$B info multimaster] mm_merge_in_progress] == 0
        } else {
            fail "B did not end the merge"
        }
        $B debug mm-merge-load-delay 0
        set stop 0
        foreach e [$B latency history mm-eventloop] {if {[lindex $e 1] > $stop} {set stop [lindex $e 1]}}
        set turn 0
        foreach e [$B latency history mm-eventloop-blocked] {if {[lindex $e 1] > $turn} {set turn [lindex $e 1]}}
        $B config set latency-monitor-threshold 0
        if {!$::valgrind} {assert_lessthan $stop 500}
        assert_morethan_equal $turn 1500
        wait_for_condition 100 100 {[$B get mel:a99] eq {99} && [$B get mel:b99] eq {99}} else {fail "B lost keys in the merge"}
    }
}
}

# A full sync with merge in which the peer RDB has the logs of partial writes of many keys that it has no value of
# (INCREX XX on keys that do not exist): the merge applies these logs after the load and processes events between their
# entries. A client reads other keys during the whole merge, and each read looks up the table of these logs
# (mmMergeKeyHold()). With 3600 logs the table expands at 3585 entries, so it is in the middle of its rehash when the
# walk starts: a read must not do a rehash step under the walk.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM merge: client reads during the merge of peer logs of keys without a value keep the walk of the logs valid} {
        set n 3600
        set origin 5555555555555555555555555555555555555555
        foreach r [list $A $B] { assert_equal OK [$r debug mm-gc-pause 1] }
        set ts [expr {[clock microseconds] + 60000000}]
        set rd [valkey_deferring_client -1]
        $rd replconf capa rreplay-peer
        $rd read
        set rids {}
        for {set i 1} {$i <= $n} {incr i} {
            incr ts
            lappend rids $i
            $rd rreplay $origin 9 $i $ts MMOP mmn:$i $ts $origin INCREX XX
            if {[llength $rids] == 1000} {
                mm_peer_acks $rd $rids
                set rids {}
            }
        }
        mm_peer_acks $rd $rids
        $rd close
        assert_equal $n [status $A mm_ops_keys]
        assert_equal 0 [$A exists mmn:1 mmn:$n]
        for {set i 0} {$i < 10} {incr i} {
            $A set mmn:a$i $i
            $B set mmn:b$i $i
        }
        $B config set multi-master-merge-step-delay 400000
        $B replicaof add $A_host $A_port
        wait_for_condition 500 10 {
            [getInfoProperty [$B info multimaster] mm_merge_in_progress] == 1
        } else {
            fail "B did not start the merge"
        }
        set reads 0
        set in_merge 1
        while {$in_merge} {
            assert_equal {} [$B get mmn:r$reads]
            incr reads
            set in_merge [expr {[getInfoProperty [$B info multimaster] mm_merge_in_progress] == 1 || [status $B master_link_status] ne {up}}]
            after 10
        }
        $B config set multi-master-merge-step-delay 0
        assert_morethan $reads 20
        assert_equal $n [status $B mm_ops_keys]
        wait_for_condition 100 100 {
            [$A debug digest] eq [$B debug digest] && [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "A and B differ after the merge"
        }
        assert_equal 9 [$B get mmn:a9]
        assert_equal OK [$B debug mm-digest-check]
        foreach r [list $A $B] { assert_equal OK [$r debug mm-gc-pause 0] }
    }
}
}

# The steps of a full sync after its load depend on active-replica and multi-master: CONFIG SET cannot change them (or
# multi-master-peers) while the node loads or merges an RDB, so a merge ends as a merge and a full sync that replaces the
# data ends as such. Before, multi-master no in a merge gave the node the replication ID of the primary with other data
# (and a crash with the AOF on), and multi-master yes in a full sync without merge removed keys of the primary. The values
# are long and not compressed, so the load serves events many times.
foreach load {disabled flush-before-load} {
foreach mm {yes no} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 rdbcompression no}} {
start_server [list overrides [list save {} active-replica yes multi-master yes replica-read-only no appendonly yes repl-diskless-load $load]] {
    set A [srv -1 client]
    set B [srv 0 client]

    test "MM merge: CONFIG SET does not change the type of a full sync that loads its RDB (repl-diskless-load $load, multi-master $mm)" {
        for {set i 0} {$i < 60} {incr i} {
            $A set mmt:s:$i [string repeat a 1000]
            $A append mmt:a:$i a
        }
        if {$mm eq "no"} { $B config set multi-master no active-replica no }
        $B set mmt:local b
        $B append mmt:local2 b
        $B config set key-load-delay 5000
        $B config set loading-process-events-interval-bytes 1024
        $B replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 1000 5 {
            [status $B loading] == 1
        } else {
            fail "B did not start the load"
        }
        if {$mm eq "yes"} {
            assert_error "*multi-master*cannot change while the node loads*" {$B config set multi-master no}
            assert_error "*cannot change while the node loads*" {$B config set multi-master no active-replica no}
        } else {
            assert_error "*cannot change while the node loads*" {$B config set active-replica yes multi-master yes}
        }
        assert_equal 1 [status $B loading]
        assert_equal OK [$B config set multi-master $mm active-replica $mm]
        assert_equal [list multi-master $mm] [$B config get multi-master]
        assert_equal [list active-replica $mm] [$B config get active-replica]
        $B config set key-load-delay 0
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up}
        } else {
            fail "B did not sync"
        }
        assert_equal [expr {$mm eq "yes" ? 122 : 120}] [$B dbsize]
        assert_equal [expr {$mm eq "yes" ? "b" : ""}] [$B get mmt:local]
        assert_equal [expr {$mm eq "yes" ? "b" : ""}] [$B get mmt:local2]
        assert_equal [expr {$mm eq "no"}] [expr {[status $A master_replid] eq [status $B master_replid]}]
        if {$mm eq "yes"} { assert_equal OK [$B config set multi-master no] }
    }
}
}
}
}

# The merge takes the partial writes of the node (APPEND, INCR) out of the data at its start and applies them again at its
# end. If the primary dies during the load, they go back on the keys at once.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 rdbcompression no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-load flush-before-load}} {
    test {MM merge: a merge that fails in its load keeps the partial writes of the node} {
        set A [srv -1 client]
        set B [srv 0 client]
        $A debug populate 400 mmf:a 100000
        for {set i 0} {$i < 50} {incr i} {
            $B append mmf:ap:$i y
            $B incr mmf:in:$i
            $B set mmf:sa:$i q
            $B append mmf:sa:$i y
        }
        $B config set key-load-delay 10000
        $B config set loading-process-events-interval-bytes 1024
        $B replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 1000 5 {
            [status $B loading] == 1
        } else {
            fail "B did not start the load"
        }
        exec kill -9 [srv -1 pid]
        wait_for_log_messages 0 {"*keeping the partly merged data*"} 0 500 20
        wait_for_condition 100 20 {
            [status $B loading] == 0
        } else {
            fail "the load did not end"
        }
        $B config set key-load-delay 0
        assert_morethan 400 [llength [$B keys mmf:a:*]]
        for {set i 0} {$i < 50} {incr i} {
            assert_equal y [$B get mmf:ap:$i]
            assert_equal 1 [$B get mmf:in:$i]
            assert_equal qy [$B get mmf:sa:$i]
        }
        assert_equal 2 [$B incr mmf:in:0]
        $B save
        restart_server 0 true false
        set B [srv 0 client]
        assert_equal y [$B get mmf:ap:0]
        assert_equal 2 [$B get mmf:in:0]
        assert_equal qy [$B get mmf:sa:0]
    }
}
}

# Kill the node at level and start it again with an empty disk.
proc mm_new_disk {level} {
    exec kill -9 [srv $level pid]
    set dir [lindex [dict get [srv $level config] dir] 0]
    foreach f [glob -nocomplain [file join $dir *.local] [file join $dir *.rdb]] { file delete $f }
    restart_server $level true false
}

proc mm_syncs {nodes} {
    set n 0
    foreach r $nodes { incr n [status $r sync_full] }
    return $n
}

proc mm_disk_wait {r pattern n} {
    wait_for_condition 200 100 {
        [llength [$r keys $pattern]] == $n
    } else {
        fail "a node has [llength [$r keys $pattern]] of $n keys $pattern: [$r info multimaster]"
    }
}

# N gets a new disk and its two upstreams at runtime, in each order, with and without a configured origin ID. The old
# process of N acknowledged the writes of both, so they are not in the queues of the links. With
# multi-master-no-forward the upstreams do not have the writes of each other, so N needs one merge from each. Without it
# the sync from the first upstream has all, and the second one must not do a sync.
foreach forward {no yes} {
foreach id {5900000000000000000000000000000000000001 {}} {
foreach order {{-2 -1} {-1 -2}} {
set mm_disk [list save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no multi-master-no-forward [expr {$forward eq {no} ? {yes} : {no}}]]
start_server [list tags {"repl external:skip"} overrides $mm_disk] {
start_server [list overrides $mm_disk] {
start_server [list overrides [concat $mm_disk [expr {$id eq {} ? {} : [list multi-master-origin-id $id]}]]] {
    test "MM new disk: a node gets the old writes of each upstream that it gets at runtime (forward $forward, origin ID '$id', order $order)" {
        set A [srv -2 client]
        set X [srv -1 client]
        foreach level {-2 -1} {
            [srv $level client] replicaof add [srv 0 host] [srv 0 port]
            wait_for_condition 100 100 {[status [srv $level client] master_link_status] eq {up}} else { fail "no link to N" }
            [srv 0 client] replicaof add [srv $level host] [srv $level port]
            after 300
        }
        for {set i 0} {$i < 10} {incr i} {
            $A set mmd:a:$i a
            $X set mmd:x:$i x
        }
        mm_disk_wait [srv 0 client] mmd:* 20
        if {$forward eq {yes}} { foreach r [list $A $X] { mm_disk_wait $r mmd:* 20 } }
        after 2500
        set syncs [mm_syncs [list $A $X]]
        mm_new_disk 0
        set N [srv 0 client]
        assert_equal {} [$N keys mmd:*]
        foreach level $order { $N replicaof add [srv $level host] [srv $level port] }
        mm_disk_wait $N mmd:* 20
        after 4000
        assert_equal [expr {$forward eq {no} ? 2 : 1}] [expr {[mm_syncs [list $A $X]] - $syncs}]
    }
}
}
}
}
}
}

# N gets a new disk and no upstream, and has no configured origin ID, so it is another origin at the same address. Its
# origin X sees that and asks it for a merge: the old N acknowledged the writes of X.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no}} {
    test {MM new disk: a node with a new origin ID and no upstream gets the old writes of an origin that links to it} {
        set X [srv -1 client]
        $X replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $X master_link_status] eq {up}} else { fail "X did not sync from N" }
        for {set i 0} {$i < 10} {incr i} { $X set mmd:x:$i x }
        mm_disk_wait [srv 0 client] mmd:x:* 10
        after 1500
        mm_new_disk 0
        mm_disk_wait [srv 0 client] mmd:x:* 10
    }
}
}

# Only X has the writes of the last process of N, which gets a new disk, keeps its origin ID, and has a new node A as its
# primary. N must get its own writes back from X, and A must get them from N: the data cover that N told A before its
# merge from X must not leave them out.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no multi-master-origin-id 5900000000000000000000000000000000000001}} {
    test {MM new disk: a node gets its own old writes from the only upstream that has them, and gives them to its primary} {
        set A [srv -2 client]
        set X [srv -1 client]
        $X replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[status $X master_link_status] eq {up}} else { fail "X did not sync from N" }
        [srv 0 client] replicaof add [srv -1 host] [srv -1 port]
        after 1000
        for {set i 0} {$i < 10} {incr i} { [srv 0 client] set mmd:n:$i n }
        mm_disk_wait $X mmd:n:* 10
        after 2500
        mm_new_disk 0
        set N [srv 0 client]
        $N replicaof add [srv -2 host] [srv -2 port]
        $N replicaof add [srv -1 host] [srv -1 port]
        after 300
        $A replicaof add [srv 0 host] [srv 0 port]
        foreach r [list $N $A $X] { mm_disk_wait $r mmd:n:* 10 }
    }
}
}
}

# The first start of a mesh of three empty nodes, or with keys on one of them, with configured origin IDs: no node can
# lack writes of an earlier process, so there is no restart merge and the count of full syncs does not grow (3 and 5).
foreach {keys syncs} {0 3 20 5} {
set mm_mesh3 {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-repair no}
start_server [list tags {"repl external:skip"} overrides [concat $mm_mesh3 {multi-master-origin-id 5800000000000000000000000000000000000001}]] {
start_server [list overrides [concat $mm_mesh3 {multi-master-origin-id 5800000000000000000000000000000000000002}]] {
start_server [list overrides [concat $mm_mesh3 {multi-master-origin-id 5800000000000000000000000000000000000003}]] {
    test "MM new disk: the first start of a mesh of three nodes does no more full syncs ($keys keys on one node)" {
        set nodes [list [srv -2 client] [srv -1 client] [srv 0 client]]
        for {set i 0} {$i < $keys} {incr i} { [srv -2 client] set mmd:k:$i k }
        foreach a {-2 -1 0} {
            foreach b {-2 -1 0} {
                if {$a != $b} { [srv $a client] replicaof add [srv $b host] [srv $b port] }
            }
        }
        after 1000
        foreach r $nodes level {0 1 2} { $r set mmd:w:$level w }
        foreach r $nodes { mm_disk_wait $r mmd:* [expr {$keys + 3}] }
        after 12000
        foreach r $nodes { assert_equal 0 [status $r mm_restart_merge_requests] }
        assert_equal $syncs [mm_syncs $nodes]
    }
}
}
}
}

# The log file of the node becomes a FIFO without a reader, so the next line of the log waits until the reader opens it, as
# on a busy disk. The latency event mm-log-write shows this wait.
start_server {tags {"repl external:skip"} overrides {save {}}} {
    test {MM merge: a write to the server log that waits is in the latency event mm-log-write} {
        set dir [file normalize [tmpdir mm-log-write]]
        set log [file join $dir node.log]
        set port [find_available_port $::baseport $::portcount]
        set pid [exec $::VALKEY_SERVER_BIN --port $port --dir $dir --save {} --active-replica yes --multi-master yes \
                     --enable-debug-command yes --latency-monitor-threshold 100 --logfile $log &]
        wait_for_condition 100 100 {
            [file exists $log] && [string match {*Ready to accept connections*} [read_file $log]]
        } else {
            fail "the node did not start"
        }
        set node [valkey 127.0.0.1 $port 0 $::tls]
        $node debug log before
        assert_equal {} [$node latency history mm-log-write]
        exec mkfifo $log.fifo
        file rename -force $log.fifo $log
        set rd [valkey 127.0.0.1 $port 1 $::tls]
        $rd debug log waits
        after 500
        set reader [open $log {RDONLY NONBLOCK}]
        $rd read
        set waited 0
        foreach e [$node latency history mm-log-write] {if {[lindex $e 1] > $waited} {set waited [lindex $e 1]}}
        assert_morethan $waited 300
        $rd close
        $node close
        exec kill -9 $pid
        close $reader
    }
}

# C has the primary A, and gets the data of B with a merge session. A background thread of C receives the RDB of the
# session to a temporary file. In each case the session ends while the thread runs: the file goes away, the event loop
# of C does not wait for the thread, and a later session merges the data. Cases:
# - full: the disk is full (DEBUG MM-SESSION-DISK)
# - off: multi-master goes off. REPLICAOF REMOVE before it does not stop the session: B still has a link to C
# - stuck: multi-master goes off while a write to the disk does not end
# - timeout: B sends no more data for repl-timeout
foreach {case error} {
    full "cannot write the RDB: No space left on device"
    off "multi-master is not active on this node now"
    stuck "multi-master is not active on this node now"
    timeout "timeout"
} {
set overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 rdbcompression no repl-ping-replica-period 1}
start_server [list tags {"repl external:skip"} overrides $overrides] {
start_server [list overrides $overrides] {
start_server [list overrides $overrides] {
    set B [srv -1 client]
    set C [srv 0 client]
    set pattern [file join [lindex [$C config get dir] 1] temp-mm-merge-*.rdb]

    test "MM merge: a merge session that ends while a background thread writes its RDB leaves no file and does not stop the node ($case)" {
        $C replicaof [srv -2 host] [srv -2 port]
        wait_for_condition 100 100 {[status $C master_link_status] eq {up}} else {fail "C did not sync with A"}
        $B debug populate 3000 peer 1000
        if {$case in {off timeout}} {$B config set rdb-key-save-delay 5000}
        if {$case eq {full}} {assert_equal OK [$C debug mm-session-disk 1000000 0]}
        if {$case eq {stuck}} {assert_equal OK [$C debug mm-session-disk 1000000 8000]}
        if {$case eq {timeout}} {$C config set repl-timeout 3}
        $C replicaof add [srv -1 host] [srv -1 port]
        $B replicaof add [srv 0 host] [srv 0 port]
        if {$case ne {full}} {
            wait_for_condition 400 25 {
                [llength [set files [glob -nocomplain $pattern]]] == 1 && ![catch {file size [lindex $files 0]} size] && $size > 0
            } else {
                fail "C does not write the RDB of a session: [$C info multimaster]"
            }
        }
        if {$case eq {off}} {
            $C replicaof remove [srv -1 host] [srv -1 port]
            after 1500
            assert_equal {1 0 0} [lmap text {"receiving the RDB" "failed (transfer)" "MM merge from peer .*: received"} {count_log_message 0 $text}]
            assert_equal $files [glob -nocomplain $pattern]
        }
        if {$case eq {timeout}} {pause_process [srv -1 pid]}
        set start [clock milliseconds]
        if {$case in {off stuck}} {$C config set multi-master no}
        wait_for_log_messages 0 [list "*MM merge from peer*failed (transfer): $error*"] 0 200 50
        assert_equal {} [glob -nocomplain $pattern]
        assert_equal PONG [$C ping]
        if {$case eq {stuck}} {assert_lessthan [expr {[clock milliseconds] - $start}] 5000}

        if {$case eq {timeout}} {
            $C config set repl-timeout 60
            resume_process [srv -1 pid]
        }
        $B config set rdb-key-save-delay 0
        if {$case in {off stuck}} {$C config set multi-master yes}
        wait_for_condition 400 100 {
            [$C dbsize] == 3000 && [glob -nocomplain $pattern] eq {} && [status $C mm_repair_queue] == 0
        } else {
            fail "a later session did not merge the data of B: [$C dbsize] [glob -nocomplain $pattern] [$C info multimaster]"
        }
        assert_equal [srv -2 port] [status $C master_port]
        assert_equal 1 [count_log_message 0 "failed (transfer)"]
    }
}
}
}
}

# B and C add A as their upstream, and A has no link to them, so each of them asks A for a merge session. C asks first and refuses
# the sessions (a password that A does not have). A must merge from B in the turn of C, and from C when C accepts.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM merge session: a peer that refuses the sessions does not delay the merge from another peer} {
        set A [srv -2 client]
        set B [srv -1 client]
        set C [srv 0 client]
        $B set refuse:b 1
        $C set refuse:c 1
        $A debug mm-repair-pause 1
        $C config set requirepass refusepass
        $C replicaof add [srv -2 host] [srv -2 port]
        wait_for_log_messages -2 [list "*Peer *:[srv 0 port] *A merge session from it is queued*"] 0 200 100
        $B replicaof add [srv -2 host] [srv -2 port]
        wait_for_log_messages -2 [list "*Peer *:[srv -1 port] *A merge session from it is queued*"] 0 200 100
        assert_equal {0 2} [list [$A exists refuse:b refuse:c] [status $A mm_repair_queue]]
        $A debug mm-repair-pause 0
        wait_for_condition 200 100 {[$A get refuse:b] == 1} else {fail "the merge from B waits for C"}
        assert_morethan [count_log_message -2 "MM merge from peer .*:[srv 0 port] failed (handshake)"] 0
        assert_equal {0 1} [list [$A exists refuse:c] [status $A mm_repair_queue]]
        $C config set requirepass {}
        wait_for_condition 200 100 {[$A get refuse:c] == 1 && [status $A mm_repair_queue] == 0} else {fail "no merge from C"}
    }
}
}
}
