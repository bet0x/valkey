# Writer replicas in a cluster (multi-master-cluster-replica-writes). See val-specs/specs/008-cluster-mode.md C15.

# Return 1 if node idx (R index) is a ready writer replica.
proc mm_wr_ready {idx} {
    return [expr {[getInfoProperty [R $idx INFO replication multimaster] mm_cluster_writer_ready] eq 1}]
}

# Return 1 if the nodes of idxs (R index) have the same DEBUG DIGEST.
proc mm_wr_same_digest {idxs} {
    set d [R [lindex $idxs 0] DEBUG DIGEST]
    foreach i $idxs {
        if {[R $i DEBUG DIGEST] ne $d} { return 0 }
    }
    return 1
}

# Wait until the nodes of idxs have the same data.
proc mm_wr_wait_digest {idxs what} {
    wait_for_condition 200 50 {
        [mm_wr_same_digest $idxs]
    } else {
        set ds {}
        foreach i $idxs { lappend ds "R$i=[R $i DEBUG DIGEST]/[R $i DBSIZE]" }
        fail "$what: the nodes do not converge ($ds)"
    }
}

# Turn the writer replica mode on for the nodes of idxs and wait until they are ready.
proc mm_wr_on {idxs} {
    foreach i $idxs { R $i CONFIG SET multi-master-cluster-replica-writes yes }
    foreach i $idxs {
        wait_for_condition 200 50 {
            [mm_wr_ready $i]
        } else {
            fail "R $i is not a ready writer replica: [R $i INFO replication multimaster]"
        }
    }
}

# The origin IDs in the progress table of node idx (INFO multimaster mm_origin_N).
proc mm_wr_origin_ids {idx} {
    set ids {}
    foreach {- id} [regexp -all -inline {mm_origin_[0-9]+:id=([0-9a-f]+)} [R $idx INFO replication multimaster]] { lappend ids $id }
    return $ids
}

# The port of the owner of slot in the CLUSTER SLOTS reply of node idx (R index), or {} if no node owns it.
proc mm_wr_slot_owner {idx slot} {
    foreach r [R $idx CLUSTER SLOTS] {
        if {$slot >= [lindex $r 0] && $slot <= [lindex $r 1]} { return [lindex $r 2 1] }
    }
    return ""
}

# A client of node idx (R index) in the writer mode (READWRITE).
proc mm_wr_client {idx} {
    set c [valkey_client -$idx]
    assert_equal OK [$c READWRITE]
    return $c
}

tags {"multimaster external:skip cluster"} {
    # Cluster A: R0 primary, R1 and R2 replicas. Cluster B: R3 primary, R4 replica.
    mm_start_two_clusters 1 2 1 1 {} {
        test "MM cluster replica: the health follows the link to its primary and the writer links, not the peer clusters" {
            foreach i {1 2 4} {
                wait_for_condition 200 50 {
                    [s -$i mm_status] eq "ok" && [s -$i mm_synced] eq 1
                } else {
                    fail "R $i is not healthy: [R $i INFO replication multimaster]"
                }
                assert_equal 1 [s -$i mm_peers_configured]
                assert_equal 1 [s -$i mm_peers_connected]
            }
            mm_wr_on {1}
            wait_for_condition 200 50 {
                [s -1 mm_status] eq "ok" && [s -1 mm_synced] eq 1
            } else {
                fail "the writer replica is not healthy: [R 1 INFO replication multimaster]"
            }
            assert_equal 2 [s -1 mm_peers_configured]
            assert_equal 2 [s -1 mm_peers_connected]
            R 2 CONFIG SET primaryuser mm-no-such-user
            R 2 CONFIG SET primaryauth mm-no-such-pass
            R 0 CLIENT KILL TYPE replica
            wait_for_condition 200 50 {
                [s -2 master_link_status] eq "down" && [s -2 mm_status] eq "degraded" && [s -2 mm_synced] eq 0
            } else {
                fail "R 2 with its primary link down is not degraded: [R 2 INFO replication multimaster]"
            }
            assert_equal 0 [s -2 mm_peers_connected]
            R 2 CONFIG SET primaryuser ""
            R 2 CONFIG SET primaryauth ""
            wait_for_condition 200 50 {
                [s -2 mm_status] eq "ok" && [s -2 mm_synced] eq 1 && [mm_wr_ready 1]
            } else {
                fail "R 2 is not healthy after its primary link is back: [R 2 INFO replication multimaster]"
            }
        }

        test "MM writer replica: writes on a replica converge on its primary, the shard and the peer cluster" {
            foreach i {1 2 4} { R $i READONLY }
            mm_wr_on {1}
            set w [mm_wr_client 1]
            for {set i 0} {$i < 100} {incr i} {
                assert_equal OK [$w SET "wr:$i" "v$i"]
            }
            assert_equal 3 [$w HSET wrh a 1 b 2 c 3]
            assert_equal 5 [$w INCRBY wrc 5]
            assert_equal 3 [$w RPUSH wrl x y z]
            assert_equal v7 [$w GET wr:7]
            mm_wr_wait_digest {0 1 2 3 4} "writes on the writer replica"
            assert_equal v99 [R 3 GET wr:99]
            assert_equal 5 [R 4 GET wrc]
            assert_equal {x y z} [R 0 LRANGE wrl 0 -1]
            assert_equal 1 [s -0 mm_cluster_writer_links]
            $w close
        }

        test "MM writer replica: LWW between the writes of the primary and of the replica" {
            set w [mm_wr_client 1]
            R 0 SET lww p1
            wait_for_condition 100 50 { [R 3 GET lww] eq "p1" && [R 1 GET lww] eq "p1" } else { fail "p1 did not arrive" }
            assert_equal OK [$w SET lww r1]
            wait_for_condition 100 50 { [R 0 GET lww] eq "r1" && [R 3 GET lww] eq "r1" && [R 2 GET lww] eq "r1" } else { fail "r1 did not win" }
            R 0 SET lww p2
            wait_for_condition 100 50 { [R 1 GET lww] eq "p2" && [R 4 GET lww] eq "p2" } else { fail "p2 did not win" }
            set dp [valkey_deferring_client 0]
            set dr [valkey_deferring_client -1]
            $dr READWRITE
            $dr read
            for {set round 0} {$round < 5} {incr round} {
                for {set i 0} {$i < 300} {incr i} {
                    $dp SET "c:$i" "p$round"
                    $dr SET "c:$i" "r$round"
                    $dp INCR "n:$i"
                    $dr INCR "n:$i"
                }
                for {set i 0} {$i < 300} {incr i} {
                    assert_equal OK [$dp read]
                    assert_equal OK [$dr read]
                    $dp read
                    $dr read
                }
            }
            mm_wr_wait_digest {0 1 2 3 4} "concurrent writes of the primary and of the replica"
            for {set i 0} {$i < 300} {incr i} {
                assert_equal 10 [R 3 GET "n:$i"]
                assert_match {[pr]4} [R 0 GET "c:$i"]
            }
            $dp close
            $dr close
            $w close
        }

        test "MM writer replica: a full sync of the replica keeps its writes" {
            set w [mm_wr_client 1]
            set fulls [s -0 sync_full]
            for {set i 0} {$i < 200} {incr i} { $w SET "fs:$i" "v$i" }
            R 0 DEBUG CHANGE-REPL-ID
            R 0 CLIENT KILL TYPE replica
            for {set i 200} {$i < 400} {incr i} {
                catch {$w SET "fs:$i" "v$i"}
            }
            wait_for_condition 200 50 { [mm_wr_ready 1] && [s -2 master_link_status] eq "up" } else { fail "the replicas did not sync again" }
            assert_morethan [s -0 sync_full] $fulls
            mm_wr_wait_digest {0 1 2 3 4} "a full sync with writes of the writer replica"
            assert_equal v199 [R 3 GET fs:199]
            $w close
        }

        test "MM writer replica: config off gives the behavior of a plain replica" {
            R 1 CONFIG SET multi-master-cluster-replica-writes no
            set w [valkey_client -1]
            assert_equal OK [$w READWRITE]
            assert_error {*MOVED*} {$w SET off:1 v}
            assert_error {*READONLY*} {$w FLUSHALL}
            assert_equal OK [$w READONLY]
            assert_equal v0 [$w GET wr:0]
            assert_error {*MOVED*} {$w SET off:1 v}
            assert_equal 0 [getInfoProperty [R 1 INFO replication multimaster] mm_cluster_writer]
            assert_equal 0 [s -1 multi_master]
            wait_for_condition 100 100 {
                [s -0 mm_cluster_writer_links] == 0 && [s -1 upstream_runtime_entries] == 0
            } else {
                fail "the writer link did not go: [s -0 mm_cluster_writer_links] links on the primary"
            }
            assert_equal {} [lsearch -inline [mm_wr_origin_ids 0] [getInfoProperty [R 1 INFO multimaster] mm_origin_id]]
            $w close
        }
    }

    # Cluster A: R0 and R1 primaries, R2 replica of R0, R3 replica of R1. Cluster B: R4 primary.
    mm_start_two_clusters 2 2 1 0 {} {
        test "MM writer replica: the replica serves only the slots of its primary" {
            mm_wr_on {2}
            set w [mm_wr_client 2]
            set own [mm_key_in_slot "own" 100]
            set other [mm_key_in_slot "other" 16000]
            assert_equal OK [$w SET $own v]
            assert_error {*MOVED 16000*} {$w SET $other v}
            assert_error {*MOVED 16000*} {$w GET $other}
            assert_error {*READONLY*} {$w FLUSHALL}
            assert_error {*READONLY*} {$w FUNCTION FLUSH}
            $w MULTI
            $w SET $own v2
            assert_error {*READONLY*} {$w FLUSHDB}
            assert_error {*EXECABORT*} {$w EXEC}
            assert_equal v [$w GET $own]
            assert_equal 1 [$w EVAL {return redis.call('INCR', KEYS[1])} 1 "{$own}c"]
            set plain [valkey_client -2]
            assert_error {*MOVED*} {$plain SET $own v}
            assert_error {*MOVED*} {$plain GET $own}
            assert_equal OK [$plain READONLY]
            assert_equal v [$plain GET $own]
            wait_for_condition 100 50 { [R 4 GET $own] eq "v" && [R 4 GET "{$own}c"] eq "1" } else { fail "the writes did not reach the peer cluster" }
            assert_equal {} [R 1 GET $other]
            $plain close
            $w close
        }

        test "MM writer replica: a write that reaches the old owner of a migrated slot goes to the new owner" {
            R 3 READONLY
            set w [mm_wr_client 2]
            set slot 200
            set k [mm_key_in_slot "mig" $slot]
            set moved [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_moved]
            R 0 CLIENT PAUSE 60000 WRITE
            assert_equal OK [$w SET $k late]
            assert_equal 3 [$w INCRBY "{$k}n" 3]
            assert_equal 1 [$w HSET "{$k}h" f v]
            assert_morethan [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_queued] 0
            R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
            wait_for_condition 200 50 {
                [mm_wr_slot_owner 2 $slot] eq [srv -1 port] && [mm_wr_slot_owner 0 $slot] eq [srv -1 port]
            } else {
                fail "the slot did not move: [R 0 CLUSTER GETSLOTMIGRATIONS]"
            }
            R 0 CLIENT UNPAUSE
            wait_for_condition 200 50 {
                [R 1 GET $k] eq "late" && [R 3 GET $k] eq "late" && [R 4 GET $k] eq "late"
            } else {
                fail "the write did not reach the new owner of its slot: [R 2 INFO multimaster]"
            }
            assert_morethan [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_moved] $moved
            assert_error {*MOVED*} {$w SET $k again}
            wait_for_condition 100 50 { [mm_wr_same_digest {1 3}] } else { fail "the shard of the new owner does not converge" }
            assert_equal 3 [R 3 GET "{$k}n"]
            wait_for_condition 100 50 {
                [mm_wr_same_digest {0 2}] && [R 2 DBSIZE] == [R 0 DBSIZE]
            } else {
                fail "the writer replica keeps the keys of the moved frames: [R 2 DBSIZE] keys, [R 0 DBSIZE] on its primary"
            }
            $w close
        }
    }

    # Cluster A: R0 and R1 primaries, R2 and R4 replicas of R0, R3 replica of R1. Cluster B: R5 primary.
    mm_start_two_clusters 2 3 1 0 {} {
        test "MM writer replica: a frame of a migrated slot goes through the new primary after a failover" {
            foreach i {2 3 4} { R $i READONLY }
            mm_wr_on {2}
            set w [mm_wr_client 2]
            set slot 300
            set k [mm_key_in_slot "fom" $slot]
            R 0 CLIENT PAUSE 60000 WRITE
            assert_equal OK [$w SET $k late]
            assert_equal 2 [$w INCRBY "{$k}n" 2]
            assert_morethan [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_queued] 0
            R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
            wait_for_condition 200 50 {
                [mm_wr_slot_owner 2 $slot] eq [srv -1 port] && [mm_wr_slot_owner 4 $slot] eq [srv -1 port]
            } else {
                fail "the slot did not move: [R 0 CLUSTER GETSLOTMIGRATIONS]"
            }
            R 4 CLUSTER FAILOVER TAKEOVER
            wait_for_condition 200 50 {
                [lindex [R 4 ROLE] 0] eq "master" && [lindex [R 2 ROLE] 2] == [srv -4 port] && [s -2 master_link_status] eq "up"
            } else {
                fail "R4 did not become the primary of R2: [R 2 ROLE]"
            }
            R 0 CLIENT UNPAUSE
            wait_for_condition 200 50 {
                [R 1 GET $k] eq "late" && [R 3 GET $k] eq "late" && [R 5 GET $k] eq "late" && [R 5 GET "{$k}n"] eq "2"
            } else {
                fail "the frames did not reach the owner of their slot: [R 2 INFO multimaster]"
            }
            wait_for_condition 100 50 { [mm_wr_same_digest {1 3}] } else { fail "the shard of the new owner does not converge" }
            wait_for_condition 200 50 {
                [mm_wr_same_digest {4 2 0}] && [R 2 DBSIZE] == [R 4 DBSIZE]
            } else {
                fail "the writer replica keeps the keys of the moved frames: [R 2 DBSIZE] keys, [R 4 DBSIZE] on its primary"
            }
            $w close
        }
    }

    # Cluster A: R0 and R1 primaries, R2 and R4 replicas of R0, R3 replica of R1. Cluster B: R5 primary.
    mm_start_two_clusters 2 3 1 0 {} {
        test "MM writer replica: a promoted writer replica sends a frame of a migrated slot to the owner of the slot" {
            foreach i {2 3 4} { R $i READONLY }
            mm_wr_on {2}
            set w [mm_wr_client 2]
            set slot 400
            set k [mm_key_in_slot "prm" $slot]
            R 0 CLIENT PAUSE 60000 WRITE
            assert_equal OK [$w SET $k late]
            assert_equal 2 [$w INCRBY "{$k}n" 2]
            assert_morethan [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_queued] 0
            R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
            wait_for_condition 200 50 {
                [mm_wr_slot_owner 2 $slot] eq [srv -1 port] && [mm_wr_slot_owner 4 $slot] eq [srv -1 port]
            } else {
                fail "the slot did not move: [R 0 CLUSTER GETSLOTMIGRATIONS]"
            }
            $w close
            R 2 CLUSTER FAILOVER TAKEOVER
            wait_for_condition 200 50 {
                [lindex [R 2 ROLE] 0] eq "master" && [lindex [R 4 ROLE] 2] == [srv -2 port] && [s -4 master_link_status] eq "up"
            } else {
                fail "R2 did not become the primary of R4: [R 4 ROLE]"
            }
            R 0 CLIENT UNPAUSE
            wait_for_condition 200 50 {
                [R 1 GET $k] eq "late" && [R 3 GET $k] eq "late" && [R 1 GET "{$k}n"] eq "2" &&
                [R 5 GET $k] eq "late" && [R 5 GET "{$k}n"] eq "2"
            } else {
                fail "the frames of the promoted writer replica did not reach the owner of their slot: R1 [R 1 GET $k], R5 [R 5 GET $k]"
            }
            wait_for_condition 200 50 {
                [lindex [R 0 ROLE] 0] eq "slave" && [s 0 master_link_status] eq "up"
            } else {
                fail "R0 did not become a replica of R2: [R 0 ROLE]"
            }
            mm_wr_wait_digest {1 3} "the shard of the owner"
            mm_wr_wait_digest {2 4 0} "the shard of the promoted writer replica"
            foreach i {2 4 0} { assert_equal 0 [R $i CLUSTER COUNTKEYSINSLOT $slot] }
            assert_equal 2 [R 3 GET "{$k}n"]
            assert_equal 2 [R 5 GET "{$k}n"]
        }
    }

    # Cluster A: R0 and R1 primaries, R2 writer replica of R0, R3 replica of R1. Cluster B: R4 primary.
    # R0 gets the claims of R2 and sends them to R4 (relay claims). After a slot migration, R1 carries a frame of R2 to
    # R4 while the link of R1 to R4 is down: R4 must keep the tombstone that the frame needs.
    mm_start_two_clusters 2 2 1 0 {} {
        test "MM writer replica: a peer node keeps a tombstone until a frame of a writer replica that another node carries arrives" {
            R 4 CONFIG SET multi-master-peers-map-interval 1
            mm_wr_on {2}
            set w [mm_wr_client 2]
            set slot 600
            set k [mm_key_in_slot "carry" $slot]
            R 0 SET $k v0
            wait_for_condition 200 50 { [R 4 GET $k] eq "v0" } else { fail "the first write did not reach the peer cluster" }
            R 0 CLIENT PAUSE 60000 WRITE
            assert_equal OK [$w SET $k late]
            assert_morethan [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_queued] 0
            R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
            wait_for_condition 200 50 {
                [mm_wr_slot_owner 2 $slot] eq [srv -1 port] && [mm_wr_slot_owner 0 $slot] eq [srv -1 port]
            } else {
                fail "the slot did not move: [R 0 CLUSTER GETSLOTMIGRATIONS]"
            }
            after 2500
            R 4 DEL $k
            wait_for_condition 200 50 { [R 1 EXISTS $k] == 0 } else { fail "the delete of R4 did not reach R1" }
            after 3000
            R 0 CONFIG SET masterauth mmcarry
            R 4 CONFIG SET requirepass mmcarry
            R 4 CLIENT KILL TYPE normal SKIPME yes
            R 0 CLIENT UNPAUSE
            wait_for_condition 200 50 {
                [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_queued] == 0 &&
                [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_parked] == 0
            } else {
                fail "R1 did not take the frame of R2: [R 2 INFO multimaster]"
            }
            after 6000
            set kept [expr {[s -4 mvcc_key_clock_entries] > [R 4 DBSIZE]}]
            set carried [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_carried]
            R 4 CONFIG SET requirepass ""
            R 0 CONFIG SET masterauth ""
            wait_for_condition 600 100 {
                [R 4 EXISTS $k] == 1 ||
                ([s -4 mvcc_key_clock_entries] == [R 4 DBSIZE] && [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_carried] eq 0)
            } else {
                fail "the frame did not reach R4, or R4 keeps the tombstone: [R 2 INFO multimaster]"
            }
            assert_equal 0 [R 4 EXISTS $k]
            assert_equal 0 [R 1 EXISTS $k]
            assert_equal 1 $kept
            assert_equal 1 $carried
            $w close
        }
    }

    # Cluster A: R0 and R1 primaries, R2 writer replica of R0. Cluster B: R3 and R4 primaries with the slots of R0 and
    # R1: the links are R0-R3 and R1-R4 only. A frame of R2 waits on R0. R1 can carry it to R4 later (a slot migration
    # in both clusters), so R1 and R4 must hold their GC by progress below its clock, also without a link to R0
    # (008 C15 point 11).
    mm_start_two_clusters 2 1 2 0 {} {
        test "MM writer replica: a peer node without a link to the primary of a writer replica holds its GC below a waiting frame of the replica" {
            mm_wr_on {2}
            set w [mm_wr_client 2]
            set k [mm_key_in_slot "hold" 600]
            assert_equal OK [$w SET $k v0]
            wait_for_condition 200 50 { [R 3 GET $k] eq "v0" } else { fail "the first write did not reach the peer cluster" }
            wait_for_condition 200 100 {
                [s -4 mvcc_gc_progress_clock] > 0 && [s -1 mvcc_gc_progress_clock] > 0
            } else {
                fail "no GC by progress on R1 and R4"
            }
            R 0 CLIENT PAUSE 60000 WRITE
            assert_equal OK [$w SET $k late]
            set clock [s -2 mvcc_clock]
            assert_morethan [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_queued] 0
            after 5000
            set gc4 [s -4 mvcc_gc_progress_clock]
            set gc1 [s -1 mvcc_gc_progress_clock]
            R 0 CLIENT UNPAUSE
            assert_morethan $clock $gc4
            assert_morethan $clock $gc1
            wait_for_condition 200 100 {
                [s -4 mvcc_gc_progress_clock] > $clock && [s -1 mvcc_gc_progress_clock] > $clock
            } else {
                fail "the GC by progress of R1 and R4 does not pass the frame after its delivery"
            }
            $w close
        }
    }

    # Cluster A: R0 and R1 primaries, R2 writer replica of R0. Cluster B: R3 primary. R0 sends relay claims for the
    # origin of R2 to R3. R1 has no writer replica and relays nothing, so R3 removes the tombstones of the slots of R1
    # by progress (008 C14 rule 9).
    mm_start_two_clusters 2 1 1 0 {} {
        test "MM writer replica: a peer node removes the tombstones of the slots of a primary without writer replicas by progress" {
            mm_wr_on {2}
            set w [mm_wr_client 2]
            assert_equal OK [$w SET [mm_key_in_slot "wr" 600] v]
            wait_for_condition 200 50 {
                [getInfoProperty [R 3 INFO multimaster] mm_cluster_relayed_origins] >= 1
            } else {
                fail "R3 does not get the relay claims of R0: [R 3 INFO multimaster]"
            }
            set k [mm_key_in_slot "gc" 10000]
            R 1 SET $k v
            wait_for_condition 200 50 { [R 3 GET $k] eq "v" } else { fail "the write of R1 did not reach R3" }
            R 1 DEL $k
            wait_for_condition 200 50 { [R 3 EXISTS $k] == 0 } else { fail "the delete of R1 did not reach R3" }
            wait_for_condition 300 100 {
                [s -3 mvcc_key_clock_entries] == [R 3 DBSIZE]
            } else {
                fail "R3 keeps the tombstone of a slot of R1: [R 3 INFO multimaster]"
            }
            $w close
        }
    }

    # Cluster A: R0 primary, R1 replica. Cluster B: R2 primary.
    mm_start_two_clusters 1 1 1 0 {} {
        test "MM writer replica: a restart of a writer replica with AOF keeps its confirmed writes and applies each one time" {
            R 1 READONLY
            R 1 CONFIG SET appendonly yes
            wait_for_condition 100 50 { [s -1 aof_rewrite_in_progress] == 0 && [s -1 aof_enabled] == 1 } else { fail "the AOF of the replica is not on" }
            R 1 CONFIG SET multi-master-cluster-replica-writes yes
            R 1 CONFIG REWRITE
            wait_for_condition 200 50 { [mm_wr_ready 1] } else { fail "R1 is not a ready writer replica" }
            set w [mm_wr_client 1]
            for {set i 0} {$i < 100} {incr i} {
                assert_equal OK [$w SET "ao:$i" "v$i"]
                assert_equal [expr {$i + 1}] [$w INCR aon]
                assert_equal [expr {$i + 1}] [$w HINCRBY aoh f 1]
            }
            mm_wr_wait_digest {0 1 2} "writes of the writer replica with AOF"
            R 0 CLIENT PAUSE 2000 WRITE
            for {set i 100} {$i < 150} {incr i} {
                assert_equal OK [$w SET "ao:$i" "v$i"]
                assert_equal [expr {$i + 1}] [$w INCR aon]
                assert_equal [expr {$i + 1}] [$w HINCRBY aoh f 1]
            }
            assert_morethan [getInfoProperty [R 1 INFO multimaster] mm_cluster_writer_queued] 0
            $w close
            restart_server -1 true false
            R 1 READONLY
            wait_for_condition 200 50 { [mm_wr_ready 1] } else { fail "R1 is not a ready writer replica after the restart" }
            mm_wr_wait_digest {0 1 2} "writes of the writer replica after a restart"
            foreach i {0 1 2} {
                assert_equal 150 [R $i GET aon]
                assert_equal 150 [R $i HGET aoh f]
                assert_equal v149 [R $i GET ao:149]
            }
            restart_server -1 true false
            R 1 READONLY
            wait_for_condition 200 50 { [mm_wr_ready 1] } else { fail "R1 is not a ready writer replica after the second restart" }
            set w [mm_wr_client 1]
            assert_equal 151 [$w INCR aon]
            mm_wr_wait_digest {0 1 2} "writes of the writer replica after a second restart"
            foreach i {0 1 2} { assert_equal 151 [R $i GET aon] }
            $w close
        }
    }

    # Cluster A: R0 primary, R1 replica. Cluster B: R2 primary. R1 restarts without the writer mode, so its writer link
    # does not come back: R0 removes the writer origin of R1, and the GC by progress of R0 and R2 goes on (008 C15).
    mm_start_two_clusters 1 1 1 0 {} {
        test "MM writer replica: a primary removes the writer origin of its replica that restarts without the writer mode" {
            R 1 READONLY
            foreach i {0 2} { R $i CONFIG SET repl-timeout 5 }
            mm_wr_on {1}
            set w [mm_wr_client 1]
            assert_equal OK [$w SET own:1 v]
            mm_wr_wait_digest {0 1 2} "a write of the writer replica"
            $w close
            set origin [getInfoProperty [R 1 INFO multimaster] mm_origin_id]
            wait_for_condition 200 50 {
                [lsearch [mm_wr_origin_ids 0] $origin] >= 0 && [s 0 mvcc_gc_progress_clock] > 0 && [s -2 mvcc_gc_progress_clock] > 0
            } else {
                fail "R0 has no progress of the writer origin, or no GC by progress: [R 0 INFO multimaster]"
            }
            restart_server -1 true false
            wait_for_condition 200 50 { [s -1 master_link_status] eq "up" } else { fail "R1 did not sync after the restart" }
            assert_equal 0 [mm_wr_ready 1]
            set clock [s 0 mvcc_clock]
            wait_for_condition 300 100 {
                [lsearch [mm_wr_origin_ids 0] $origin] < 0 && [s 0 mvcc_gc_progress_clock] > $clock && [s -2 mvcc_gc_progress_clock] > $clock
            } else {
                fail "R0 keeps the writer origin of R1, or the GC by progress of R0 and R2 stops: [R 0 INFO multimaster]"
            }
            assert_equal 1 [getInfoProperty [R 0 INFO multimaster] mm_cluster_writer_own_retired]
        }
    }

    # Cluster A: R0 primary, R1 replica. Cluster B: R2 primary. R0 gets a password that R1 does not have while a frame of
    # R1 waits for its ACK: the replica link of R1 stays up, R0 refuses the new writer link of R1, and R1 turns its writer
    # mode off. R0 keeps the writer origin of R1 while R1 reports the frame, and the frame comes when R1 has the password
    # (008 C15).
    mm_start_two_clusters 1 1 1 0 {} {
        test "MM writer replica: a primary keeps the writer origin of its replica while it refuses the writer link of the replica with frames" {
            R 1 READONLY
            foreach i {0 2} { R $i CONFIG SET repl-timeout 5 }
            mm_wr_on {1}
            set w [mm_wr_client 1]
            assert_equal OK [$w SET refused:0 a]
            mm_wr_wait_digest {0 1 2} "a write of the writer replica"
            set origin [getInfoProperty [R 1 INFO multimaster] mm_origin_id]
            wait_for_condition 200 50 { [lsearch [mm_wr_origin_ids 0] $origin] >= 0 } else {
                fail "R0 has no progress of the writer origin: [R 0 INFO multimaster]"
            }
            R 0 CLIENT PAUSE 60000 WRITE
            assert_equal OK [$w SET refused:1 late]
            assert_morethan [getInfoProperty [R 1 INFO multimaster] mm_cluster_writer_queued] 0
            R 2 CONFIG SET masterauth mmrefused
            R 0 CONFIG SET requirepass mmrefused
            R 0 CLIENT KILL TYPE normal SKIPME yes
            R 0 CLIENT UNPAUSE
            wait_for_condition 100 100 { [mm_wr_ready 1] == 0 } else { fail "R1 accepts writes without its writer link" }
            assert_error {*MOVED*} {$w SET refused:2 b}
            R 1 CONFIG SET multi-master-cluster-replica-writes no
            after 9000
            assert_equal up [s -1 master_link_status]
            assert_morethan [getInfoProperty [R 1 INFO multimaster] mm_cluster_writer_queued] 0
            assert_equal {} [R 0 GET refused:1]
            assert_morethan_equal [lsearch [mm_wr_origin_ids 0] $origin] 0
            assert_equal 0 [getInfoProperty [R 0 INFO multimaster] mm_cluster_writer_own_retired]
            assert_equal 1 [getInfoProperty [R 1 INFO multimaster] mm_cluster_writer_refused]
            verify_log_message -1 "*refused the writer link of this node*" 0
            R 1 CONFIG SET masterauth mmrefused
            wait_for_condition 200 50 {
                [getInfoProperty [R 1 INFO multimaster] mm_cluster_writer_queued] == 0 &&
                [getInfoProperty [R 1 INFO multimaster] mm_cluster_writer_refused] == 0
            } else {
                fail "the frame of R1 did not come to R0 after the password: [R 1 INFO multimaster]"
            }
            mm_wr_wait_digest {0 1 2} "the frame of the writer replica after the password"
            assert_equal late [R 2 GET refused:1]
            assert_equal 0 [getInfoProperty [R 0 INFO multimaster] mm_cluster_writer_own_retired]
            $w close
            R 0 CONFIG SET requirepass ""
        }
    }

    # Cluster A: R0 primary, R1 and R2 replicas. Cluster B: R3 primary.
    mm_start_two_clusters 1 2 1 0 {} {
        test "MM writer replica: the link to the primary is down" {
            foreach i {1 2} { R $i READONLY }
            mm_wr_on {1}
            set w [mm_wr_client 1]
            assert_equal OK [$w SET ld:0 a]
            R 1 CONFIG SET cluster-replica-no-failover yes
            R 2 CONFIG SET cluster-replica-no-failover yes
            R 1 CONFIG SET repl-timeout 2
            set pid [srv 0 pid]
            pause_process $pid
            wait_for_condition 100 100 { [s -1 master_link_status] eq "down" } else { fail "the link to the primary did not go down" }
            assert_equal 0 [getInfoProperty [R 1 INFO replication multimaster] mm_cluster_writer_ready]
            assert_error {*MOVED*} {$w SET ld:1 b}
            assert_error {*READONLY*} {$w FLUSHALL}
            resume_process $pid
            wait_for_condition 200 50 { [mm_wr_ready 1] } else { fail "the writer replica is not ready after the link came back" }
            assert_equal OK [$w SET ld:2 c]
            mm_wr_wait_digest {0 1 2 3} "writes after the link came back"
            assert_equal {} [R 3 GET ld:1]
            assert_equal c [R 3 GET ld:2]
            $w close
        }

        test "MM writer replica: the primary does not hold its client writes for a writer replica that lags" {
            wait_for_condition 100 50 { [mm_wr_ready 1] } else { fail "the writer replica is not ready" }
            set holds [s 0 mm_flow_holds]
            set pid [srv -1 pid]
            pause_process $pid
            set value [string repeat x 20000]
            set start [clock milliseconds]
            set n 0
            while {[clock milliseconds] - $start < 2500} {
                R 0 SET "fl:[expr {$n % 300}]" "$n$value"
                incr n
            }
            set flow [s 0 mm_flow_holds]
            set link [s 0 mm_flow_lag_link]
            resume_process $pid
            assert_equal $holds $flow
            assert_no_match "*:[srv -1 port]*" $link
            mm_wr_wait_digest {0 1 2 3} "writes while the writer replica was stopped"
        }

        test "MM writer replica: failover with writer replicas" {
            mm_wr_on {1 2}
            set w1 [mm_wr_client 1]
            set w2 [mm_wr_client 2]
            for {set i 0} {$i < 50} {incr i} {
                $w1 SET "fo1:$i" "a$i"
                $w2 SET "fo2:$i" "b$i"
            }
            set id1 [getInfoProperty [R 1 INFO multimaster] mm_origin_id]
            R 1 CLUSTER FAILOVER
            set n 0
            set acked {}
            while {[lindex [R 1 ROLE] 0] ne "master" || $n < 200} {
                if {![catch {$w2 SET "fo3:$n" "c$n"} r] && $r eq "OK"} { lappend acked $n }
                incr n
                if {$n > 100000} { fail "the failover did not complete" }
            }
            wait_for_condition 100 100 {
                [lindex [R 0 ROLE] 0] eq "slave" && [s -1 multi_master] == 1 && [s -0 multi_master] == 0
            } else {
                fail "the failover did not change the roles"
            }
            assert_equal $id1 [getInfoProperty [R 1 INFO multimaster] mm_origin_id]
            R 0 CONFIG SET multi-master-cluster-replica-writes yes
            wait_for_condition 200 50 { [mm_wr_ready 0] && [mm_wr_ready 2] && [mm_cluster_peers_ready 1 1] } else { fail "the writer replicas are not ready after the failover" }
            set w0 [mm_wr_client 0]
            for {set i 0} {$i < 50} {incr i} {
                $w0 SET "fo4:$i" "d$i"
                $w2 SET "fo5:$i" "e$i"
                R 1 SET "fo6:$i" "f$i"
            }
            mm_wr_wait_digest {0 1 2 3} "writes after the failover"
            assert_equal b49 [R 3 GET fo2:49]
            assert_equal d49 [R 3 GET fo4:49]
            assert_equal e49 [R 3 GET fo5:49]
            foreach i $acked {
                assert_equal "c$i" [R 3 GET "fo3:$i"]
            }
            $w0 close
            $w1 close
            $w2 close
        }
    }

    # A chain of clusters 0 - 1 - 2: cluster 0 is R0 (primary) and R1 (replica), cluster 1 is R2, cluster 2 is R3.
    mm_start_cluster_chain {{1 1} {1 0} {1 0}} {{0 1} {1 2}} {} {
        test "MM writer replica: the writes of a writer replica reach the far end of a chain" {
            R 1 READONLY
            mm_wr_on {1}
            set w [mm_wr_client 1]
            for {set i 0} {$i < 100} {incr i} { $w SET "ch:$i" "v$i" }
            for {set i 0} {$i < 100} {incr i} { R 3 SET "ce:$i" "w$i" }
            mm_wr_wait_digest {0 1 2 3} "the writes of the writer replica in a chain"
            assert_equal v99 [R 3 GET ch:99]
            assert_equal w99 [R 1 GET ce:99]
            set origin [getInfoProperty [R 1 INFO multimaster] mm_origin_id]
            wait_for_condition 100 100 {
                [lsearch [mm_wr_origin_ids 3] $origin] >= 0
            } else {
                fail "the far end has no progress of the writer origin"
            }
            $w close
        }
    }

    # Cluster A: R0 primary, R1 replica. Cluster B: R2 primary. The queue of the forward link of the writer replica R1
    # to its primary R0 has rreplay-pending-max-entries 20. Before, the writes of writer clients got -MMQUEUEFULL at 20
    # frames without ACK, also when the primary applied them, and a writer replica had no flow control.
    mm_start_two_clusters 1 1 1 0 {} {
        test "MM writer replica: the full queue counts only the frames that the primary did not apply" {
            R 1 READONLY
            mm_wr_on {1}
            R 0 CONFIG SET appendonly yes
            R 0 CONFIG SET appendfsync everysec
            wait_for_condition 100 50 { [s 0 aof_rewrite_in_progress] == 0 && [s 0 aof_enabled] == 1 } else { fail "the AOF of the primary is not on" }
            R 1 CONFIG SET rreplay-pending-max-entries 20
            # The primary applies the frames of R1 but does not fsync them while a BGSAVE child runs, so their ACKs wait
            # (+MMAPPLIED only).
            R 0 CONFIG SET no-appendfsync-on-rewrite yes
            R 0 CONFIG SET rdb-key-save-delay 1000000
            R 0 BGSAVE
            wait_for_condition 100 10 { [s 0 rdb_bgsave_in_progress] == 1 } else { fail "the BGSAVE of the primary did not start" }
            set w [mm_wr_client 1]
            for {set i 0} {$i < 30} {incr i} {
                assert_equal OK [$w SET "qa:$i" "v$i"]
                wait_for_condition 100 10 { [R 0 GET "qa:$i"] eq "v$i" } else { fail "the primary did not apply qa:$i" }
            }
            assert_morethan_equal [getInfoProperty [R 1 INFO multimaster] upstream_runtime_replay_pending_frames] 20
            catch {exec kill -9 [get_child_pid 0]}
            R 0 CONFIG SET rdb-key-save-delay 0
            wait_for_condition 100 50 { [s 0 rdb_bgsave_in_progress] == 0 } else { fail "the BGSAVE of the primary did not stop" }
            wait_for_condition 100 50 {
                [getInfoProperty [R 1 INFO multimaster] upstream_runtime_replay_pending_frames] == 0
            } else {
                fail "the primary did not ACK the frames of the writer replica"
            }
            mm_wr_wait_digest {0 1 2} "writes of the writer replica"
            R 0 CONFIG SET appendonly no
            $w close
        }

        test "MM writer replica: the writes of writer clients wait while the frames to the primary lag" {
            R 1 READONLY
            mm_wr_on {1}
            R 1 CONFIG SET rreplay-pending-max-entries 20
            set holds [s -1 mm_flow_holds]
            set w [valkey_deferring_client -1]
            $w READWRITE
            assert_equal OK [$w read]
            R 0 CLIENT PAUSE 1500 WRITE
            for {set i 0} {$i < 40} {incr i} { $w SET "qb:$i" "v$i" }
            for {set i 0} {$i < 40} {incr i} { assert_equal OK [$w read] }
            $w close
            assert_morethan [s -1 mm_flow_holds] $holds
            mm_wr_wait_digest {0 1 2} "writes of the writer replica after the hold"
            assert_equal v39 [R 2 GET qb:39]
            R 1 CONFIG SET rreplay-pending-max-entries 50000
        }
    }

    if {[mm_skew_shim] ne ""} {
        set ::mm_wr_skew [tmpfile wr_skew]
        # Cluster 0: R0 primary, R1 replica. Cluster 1: R2.
        mm_start_cluster_chain_with_clock_skew $::mm_wr_skew {{1 1} {1 0}} {{0 1}} {} {
            test "MM writer replica: a replica with a clock skew refuses the writes of its writer clients" {
                R 1 READONLY
                mm_wr_on {1}
                set w [mm_wr_client 1]
                assert_equal OK [$w SET sk:0 a]
                R 1 CONFIG SET mm-max-clock-skew 1000
                mm_skew_set "$::mm_wr_skew.[srv -1 pid]" 5000000
                wait_for_condition 100 100 {
                    [s -1 mm_clock_skew_refusing] == 1
                } else {
                    fail "the writer replica did not see its clock skew: [s -1 mm_clock_skew_us] us, [s -1 mm_clock_skew_peers] peers"
                }
                assert_error {*MMCLOCKSKEW*} {$w SET sk:1 b}
                assert_error {*MMCLOCKSKEW*} {$w EVAL {return redis.call('SET', KEYS[1], 'c')} 1 sk:2}
                assert_equal a [$w GET sk:0]
                mm_skew_set "$::mm_wr_skew.[srv -1 pid]" 0
                wait_for_condition 100 100 {
                    [s -1 mm_clock_skew_refusing] == 0
                } else {
                    fail "the writer replica still refuses writes"
                }
                assert_equal OK [$w SET sk:3 d]
                mm_wr_wait_digest {0 1 2} "writes after the clock skew"
                assert_equal {} [R 2 GET sk:1]
                assert_equal d [R 2 GET sk:3]
                $w close
            }
        }
    }
}

# A frame of a writer client that the primary rejects (here DEBUG MM-FRAME-REJECT) is skipped by the
# primary after a re-send, with its ACK. No node of the shard can apply the write, so the writer replica drops the
# frame (no wait for its echo) and does a full sync from its primary: the shard and the peer cluster converge without
# the key. Cluster A: R0 (rejects SETNX) and the writer replica R1. Cluster B: R2.
tags {"multimaster external:skip cluster"} {
    mm_start_two_clusters_nodes 1 1 1 0 {} {} {
        test "MM writer replica: a frame that the primary rejects again after a re-send is dropped, and the replica does a full sync from its primary" {
            R 0 DEBUG MM-FRAME-REJECT setnx
            R 1 READONLY
            mm_wr_on {1}
            set w [mm_wr_client 1]
            assert_equal OK [$w SET wrrej:before v]
            wait_for_condition 100 100 {[R 0 GET wrrej:before] eq {v} && [R 2 GET wrrej:before] eq {v}} else {
                fail "the write of the writer replica does not converge"
            }
            set full [s 0 sync_full]
            set loglines1 [count_log_lines -1]
            assert_equal 1 [$w SETNX wrrej:k v]
            wait_for_condition 200 100 {[s 0 mm_link_rejects] == 1 && [mm_wr_ready 1]} else {
                fail "the primary does not skip the frame: [R 0 INFO multimaster]"
            }
            assert_equal OK [$w SET wrrej:after v]
            wait_for_condition 100 100 {[R 0 GET wrrej:after] eq {v}} else {
                fail "the primary does not get the write after the frame that it rejects: [R 0 INFO multimaster]"
            }
            wait_for_condition 200 100 {
                [s -1 mm_cluster_writer_rejected] eq 1 && [s -1 master_link_status] eq {up} && [mm_wr_ready 1] &&
                ![catch {$w EXISTS wrrej:k} n] && $n == 0
            } else {
                fail "the writer replica keeps the write that its primary rejects: [R 1 INFO replication]"
            }
            verify_log_message -1 "*rejects the frame * of a writer client of this node also after a re-send*" $loglines1
            assert_morethan [s 0 sync_full] $full
            assert_equal 1 [s 0 mm_link_rejects]
            assert_equal 0 [R 0 EXISTS wrrej:k]
            assert_equal v [$w GET wrrej:after]
            mm_wr_wait_digest {0 1 2} "a frame that the primary rejects"
            assert_equal OK [$w SET wrrej:later v]
            mm_wr_wait_digest {0 1 2} "a write after the reject"
            after 2000
            assert_equal 1 [s -1 mm_cluster_writer_rejected]
            assert_equal 1 [s 0 mm_link_rejects]
            $w close
        }
    }
}

# A script with allow-cross-slot-keys of a writer client makes one frame with commands for two slots of the primary.
# One of the slots moves to another primary while the frame waits: the primary answers -MMMOVED for the whole frame,
# and the writer replica sends one part of the frame to the owner of each slot (as between peer clusters, 008 C4).
# Cluster A: R0 and R1 primaries, R2 writer replica of R0, R3 replica of R1. Cluster B: R4 primary.
tags {"multimaster external:skip cluster"} {
    mm_start_two_clusters 2 2 1 0 {} {
        test "MM writer replica: a frame with keys of two slots goes in parts to the owner of each slot after a slot migration" {
            foreach i {2 3} { R $i READONLY }
            mm_wr_on {2}
            set w [mm_wr_client 2]
            set k1 [mm_key_in_slot "xsa" 500]
            set k2 [mm_key_in_slot "xsb" 501]
            R 0 CLIENT PAUSE 60000 WRITE
            set script "#!lua flags=allow-cross-slot-keys\nserver.call('set', KEYS\[1\], 'a')\nserver.call('set', ARGV\[1\], 'b')\nreturn 1"
            assert_equal 1 [$w EVAL $script 1 $k1 $k2]
            assert_morethan [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_queued] 0
            R 0 CLUSTER MIGRATESLOTS SLOTSRANGE 501 501 NODE [R 1 CLUSTER MYID]
            wait_for_condition 200 50 {
                [mm_wr_slot_owner 2 501] eq [srv -1 port] && [mm_wr_slot_owner 0 501] eq [srv -1 port]
            } else {
                fail "the slot did not move: [R 0 CLUSTER GETSLOTMIGRATIONS]"
            }
            R 0 CLIENT UNPAUSE
            wait_for_condition 200 50 {
                [R 0 GET $k1] eq "a" && [R 1 GET $k2] eq "b" && [R 4 GET $k1] eq "a" && [R 4 GET $k2] eq "b"
            } else {
                fail "the parts of the frame did not reach the owners of their slots: R0 [R 0 GET $k1], R1 [R 1 GET $k2], R4 [R 4 GET $k1]/[R 4 GET $k2], [R 2 INFO multimaster]"
            }
            wait_for_condition 200 50 {
                [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_queued] == 0 &&
                [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_parked] == 0
            } else {
                fail "the writer replica still has frames: [R 2 INFO multimaster]"
            }
            assert_morethan [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_split] 0
            mm_wr_wait_digest {1 3} "the shard of the new owner"
            mm_wr_wait_digest {0 2} "the shard of the writer replica"
            assert_equal 0 [R 2 CLUSTER COUNTKEYSINSLOT 501]
            assert_equal a [$w GET $k1]
            $w close
        }
    }

    # Cluster A: R0 and R1 primaries, R2 and R4 replicas of R0, R3 replica of R1. Cluster B: R5 primary.
    mm_start_two_clusters 2 3 1 0 {} {
        test "MM writer replica: a promoted writer replica keeps the part of a frame of its shard and sends the part of a migrated slot to its owner" {
            foreach i {2 3 4} { R $i READONLY }
            mm_wr_on {2}
            set w [mm_wr_client 2]
            set k1 [mm_key_in_slot "xpa" 600]
            set k2 [mm_key_in_slot "xpb" 601]
            R 0 CLIENT PAUSE 60000 WRITE
            set script "#!lua flags=allow-cross-slot-keys\nserver.call('set', KEYS\[1\], 'a')\nserver.call('set', ARGV\[1\], 'b')\nreturn 1"
            assert_equal 1 [$w EVAL $script 1 $k1 $k2]
            assert_morethan [getInfoProperty [R 2 INFO multimaster] mm_cluster_writer_queued] 0
            R 0 CLUSTER MIGRATESLOTS SLOTSRANGE 601 601 NODE [R 1 CLUSTER MYID]
            wait_for_condition 200 50 {
                [mm_wr_slot_owner 2 601] eq [srv -1 port] && [mm_wr_slot_owner 4 601] eq [srv -1 port]
            } else {
                fail "the slot did not move: [R 0 CLUSTER GETSLOTMIGRATIONS]"
            }
            $w close
            R 2 CLUSTER FAILOVER TAKEOVER
            wait_for_condition 200 50 {
                [lindex [R 2 ROLE] 0] eq "master" && [lindex [R 4 ROLE] 2] == [srv -2 port] && [s -4 master_link_status] eq "up"
            } else {
                fail "R2 did not become the primary of R4: [R 4 ROLE]"
            }
            R 0 CLIENT UNPAUSE
            wait_for_condition 200 50 {
                [R 1 GET $k2] eq "b" && [R 3 GET $k2] eq "b" && [R 5 GET $k1] eq "a" && [R 5 GET $k2] eq "b" &&
                [R 4 GET $k1] eq "a"
            } else {
                fail "the parts of the frame did not reach the owners of their slots: R1 [R 1 GET $k2], R4 [R 4 GET $k1], R5 [R 5 GET $k1]/[R 5 GET $k2]"
            }
            wait_for_condition 200 50 {
                [lindex [R 0 ROLE] 0] eq "slave" && [s 0 master_link_status] eq "up"
            } else {
                fail "R0 did not become a replica of R2: [R 0 ROLE]"
            }
            mm_wr_wait_digest {1 3} "the shard of the owner"
            mm_wr_wait_digest {2 4 0} "the shard of the promoted writer replica"
            foreach i {2 4 0} { assert_equal 0 [R $i CLUSTER COUNTKEYSINSLOT 601] }
            R 0 READONLY
            assert_equal a [R 0 GET $k1]
            assert_equal b [R 3 GET $k2]
        }
    }
}

# The lists of the frames of a writer replica on a single node (DEBUG MM-WRITER-ECHO-CHECK): their work must grow
# linearly (n log n for the sort) with the number of frames. Each check takes some ms; the old code took many seconds.
tags {"multimaster external:skip"} {
    start_server {} {
        set n [expr {$::valgrind ? 2000 : 200000}]
        r config set rreplay-pending-max-entries $n

        test "MM writer replica: the echo of each of $n frames that wait for their echo takes constant time" {
            set us [r debug mm-writer-echo-check $n]
            if {!$::valgrind} { assert_lessthan $us 1000000 }
        }

        test "MM writer replica: the sort of the frames at a change of the primary takes n log n time" {
            set us [r debug mm-writer-sort-check [expr {$n * 3 / 2}]]
            if {!$::valgrind} { assert_lessthan $us 1000000 }
        }
    }
}
