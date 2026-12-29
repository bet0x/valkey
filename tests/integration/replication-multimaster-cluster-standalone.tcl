# Multi-master between a standalone node and a cluster (multi-master-peers on both sides). See
# val-specs/specs/008-cluster-mode.md C13.

# The XOR of hex strings of the same length.
proc mm_sc_hex_xor {values} {
    set out [lindex $values 0]
    foreach v [lrange $values 1 end] {
        set r ""
        for {set i 0} {$i < [string length $out]} {incr i 8} {
            set a [scan [string range $out $i [expr {$i + 7}]] %x]
            set b [scan [string range $v $i [expr {$i + 7}]] %x]
            append r [format %08x [expr {$a ^ $b}]]
        }
        set out $r
    }
    return $out
}

# The R indexes of the primaries of the cluster R 0 .. count-1.
proc mm_sc_primaries {count} {
    set p {}
    for {set i 0} {$i < $count} {incr i} {
        if {[lindex [R $i ROLE] 0] eq "master"} { lappend p $i }
    }
    return $p
}

# Return {} if the standalone node R sa has the data and the key clocks of the primaries of the cluster R 0 .. count-1,
# else the first difference. Each key and each key clock is on one primary: the XOR of the clock digests of the
# primaries is the clock digest of the standalone node, and each key has the same value and expire time on both sides.
proc mm_sc_difference {count sa} {
    set primaries [mm_sc_primaries $count]
    set clocks {}
    set keys 0
    foreach i $primaries {
        lappend clocks [s -$i mm_digest]
        incr keys [R $i DBSIZE]
    }
    if {$keys != [R $sa DBSIZE]} { return "$keys keys on the primaries, [R $sa DBSIZE] keys on the standalone node" }
    if {[mm_sc_hex_xor $clocks] ne [s -$sa mm_digest]} { return "clock digest [mm_sc_hex_xor $clocks], standalone [s -$sa mm_digest]" }
    foreach k [R $sa KEYS *] {
        set o [mm_sc_owner $count [::valkey_cluster::hash $k]]
        if {[R $sa DEBUG DIGEST-VALUE $k] ne [R $o DEBUG DIGEST-VALUE $k]} { return "the value of $k" }
        if {[R $sa PEXPIRETIME $k] ne [R $o PEXPIRETIME $k]} { return "the expire time of $k" }
    }
    return {}
}

proc mm_sc_wait_converged {count sa} {
    wait_for_condition 200 100 {
        [mm_sc_difference $count $sa] eq {}
    } else {
        fail "the standalone node and the cluster do not have the same data: [mm_sc_difference $count $sa]"
    }
}

# The R index of the primary of the cluster R 0 .. count-1 that owns slot.
proc mm_sc_owner {count slot} {
    foreach i [mm_sc_primaries $count] {
        foreach r [R $i CLUSTER SLOTS] {
            if {$slot >= [lindex $r 0] && $slot <= [lindex $r 1] && [lindex $r 2 1] == [srv -$i port]} { return $i }
        }
    }
    return -1
}

# Run a command on the primary of the cluster R 0 .. count-1 that owns the slot of key.
proc mm_sc_on {count key args} {
    R [mm_sc_owner $count [::valkey_cluster::hash $key]] {*}$args
}

start_server {tags {"repl external:skip"} overrides {active-replica yes multi-master yes}} {
    test "MM standalone-cluster: multi-master-peers is refused on a multi-master node with upstreams" {
        r REPLICAOF ADD 127.0.0.1 1
        catch {r CONFIG SET multi-master-peers 127.0.0.1:7000} err
        assert_match "*not allowed on a node with upstreams*" $err
        r REPLICAOF NO ONE
        r CONFIG SET multi-master-peers 127.0.0.1:1
        catch {r REPLICAOF ADD 127.0.0.1 1} err
        assert_match "*not allowed with multi-master-peers*" $err
        catch {r MULTIMASTER ADD 127.0.0.1 1} err
        assert_match "*not allowed with multi-master-peers*" $err
        r CONFIG SET multi-master-peers ""
    }
}

start_server {tags {"repl external:skip"} overrides {active-replica yes}} {
    test "MM standalone-cluster: multi-master yes and multi-master-peers in one call on a node with a primary fail in both orders" {
        r REPLICAOF 127.0.0.1 1
        assert_error "*not allowed on a node with upstreams*" {r CONFIG SET multi-master yes multi-master-peers 127.0.0.1:1}
        assert_error "*not allowed on a node with upstreams*" {r CONFIG SET multi-master-peers 127.0.0.1:1 multi-master yes}
        assert_equal {} [lindex [r CONFIG GET multi-master-peers] 1]
        assert_equal no [lindex [r CONFIG GET multi-master] 1]
        r REPLICAOF NO ONE
        assert_equal OK [r CONFIG SET multi-master-peers 127.0.0.1:1 multi-master yes]
        assert_equal OK [r CONFIG SET multi-master no multi-master-peers ""]
    }
}

# R 0, R 1 and R 2: the primaries of the cluster, R 3 replicates R 0. R 4: the standalone node.
mm_start_cluster_standalone 3 1 {tags {"repl external:skip cluster"}} {
    set cc [valkey_cluster 127.0.0.1:[srv 0 port]]
    set sa 4
    set saport [srv -$sa port]

    test "MM standalone-cluster: the standalone node is a peer cluster of one node that owns all slots" {
        assert_equal [R $sa MULTIMASTER MYID] [s -$sa mm_origin_id]
        catch {R 0 MULTIMASTER MYID} err
        assert_match "*valid only on a standalone multi-master primary*" $err
        foreach i {0 1 2} {
            assert_match "*mm_cluster_peer0:seed=127.0.0.1:$saport,state=ok,primaries=1,slots=16384,links=1,*" [R $i INFO multimaster]
            assert_equal 1 [s -$i active_upstream_runtime_links]
        }
        assert_match "*mm_cluster_peer0:*state=ok,primaries=3,slots=16384,links=3,*" [R $sa INFO multimaster]
        assert_equal 0 [s -3 multi_master]
        assert_equal 1 [s -$sa multi_master]
    }

    test "MM standalone-cluster: writes on both sides converge (strings, hashes, lists, expire, DEL)" {
        for {set i 0} {$i < 50} {incr i} {
            R $sa SET "s:$i" "v$i"
            $cc set "c:$i" "w$i"
        }
        R $sa HSET h:sa f1 a f2 b
        $cc hset h:cl g1 x g2 y
        R $sa RPUSH l:sa a b c
        $cc rpush l:cl 1 2 3
        R $sa SET e:sa v PX 100000
        $cc set e:cl v
        $cc expire e:cl 100000
        R $sa SET gone:sa v
        $cc set gone:cl v
        wait_for_condition 100 50 {
            [$cc get gone:sa] eq "v" && [R $sa GET gone:cl] eq "v"
        } else {
            fail "the writes did not reach the other side"
        }
        R $sa DEL gone:sa
        mm_sc_on 4 gone:cl DEL gone:cl
        R $sa HSET h:cl g3 z
        $cc rpush l:sa d
        wait_for_condition 100 50 {
            [$cc exists gone:sa] == 0 && [R $sa EXISTS gone:cl] == 0 && [$cc hget h:cl g3] eq "z" && [R $sa LLEN l:sa] == 4
        } else {
            fail "the second writes did not reach the other side"
        }
        for {set i 0} {$i < 50} {incr i} {
            assert_equal "v$i" [$cc get "s:$i"]
            assert_equal "w$i" [R $sa GET "c:$i"]
        }
        assert_equal {a b c d} [R $sa LRANGE l:sa 0 -1]
        assert_equal {a b c d} [$cc lrange l:sa 0 -1]
        assert_range [$cc ttl e:sa] 95 100
        assert_range [R $sa TTL e:cl] 99900 100000
        R $sa SET ex:sa v PX 200
        wait_for_condition 100 50 {
            [$cc exists ex:sa] == 0 && [R $sa EXISTS ex:sa] == 0
        } else {
            fail "the key did not expire on both sides"
        }
        mm_sc_wait_converged 4 $sa
    }

    test "MM standalone-cluster: an owned write of the standalone node goes to the primary of its slot in the owner cluster" {
        foreach i {0 1 2} { R $i CONFIG SET multi-master-owned-keys own:* multi-master-key-owner self }
        R $sa CONFIG SET multi-master-owned-keys own:* multi-master-key-owner 127.0.0.1:[srv 0 port]
        foreach slot {100 6000 12000} {
            set k [mm_key_in_slot own: $slot]
            assert_equal {1 2} [list [R $sa INCR $k] [$cc incr $k]]
            assert_equal 2 [mm_sc_on 4 $k GET $k]
        }
        R $sa CONFIG SET multi-master-key-owner 127.0.0.1:[srv -1 port]
        assert_error {MMOWNERDOWN*did not run the command: MOVED*} {R $sa INCR [mm_key_in_slot own: 100]}
        foreach i [list 0 1 2 $sa] { R $i CONFIG SET multi-master-owned-keys "" multi-master-key-owner "" }
        mm_sc_wait_converged 4 $sa
    }

    test "MM standalone-cluster: multi-key writes, MULTI and scripts of the standalone node with keys of different owners" {
        set k0 [mm_key_in_slot mk0: 100]
        set k1 [mm_key_in_slot mk1: 6000]
        set k2 [mm_key_in_slot mk2: 12000]
        assert_equal {0 1 2} [list [mm_sc_owner 4 100] [mm_sc_owner 4 6000] [mm_sc_owner 4 12000]]
        R $sa MSET $k0 a $k1 b $k2 c
        R $sa MSETNX "$k0:nx" a "$k1:nx" b
        R $sa MSETEX 2 "$k1:ex" e1 "$k2:ex" e2 EX 1000
        R $sa SET "$k2:d" x
        R $sa SET "$k0:d" x
        R $sa SADD "$k0:s" m1 m2
        R $sa SADD "$k1:s" m3
        R $sa RPUSH "$k2:l" x y
        wait_for_condition 100 50 {
            [$cc get "$k2:d"] eq "x" && [$cc llen "$k2:l"] == 2
        } else {
            fail "the writes did not reach the cluster"
        }
        R $sa DEL "$k0:d" "$k2:d"
        R $sa RENAME $k0 "$k2:renamed"
        R $sa SUNIONSTORE "$k2:union" "$k0:s" "$k1:s"
        R $sa SMOVE "$k0:s" "$k1:s" m1
        R $sa LMOVE "$k2:l" "$k1:l" LEFT RIGHT
        R $sa MULTI
        R $sa SET "$k0:m" m0
        R $sa HSET "$k1:mh" f v
        R $sa INCR "$k2:mc"
        R $sa DEL $k1
        R $sa EXEC
        R $sa EVAL {
            redis.call('SET', KEYS[1], 'e0')
            redis.call('SET', KEYS[2], 'e1')
            redis.call('MSET', KEYS[3], 'e2', KEYS[1] .. ':b', 'e3')
            return 1
        } 3 "$k0:ev" "$k1:ev" "$k2:ev"
        wait_for_condition 100 50 {
            [$cc get "$k2:ev"] eq "e2" && [$cc get "$k0:ev:b"] eq "e3"
        } else {
            fail "the script did not reach the cluster"
        }
        foreach k [list $k0 $k1 "$k0:d" "$k2:d"] { assert_equal 0 [$cc exists $k] }
        assert_equal c [$cc get $k2]
        assert_equal {a b} [list [$cc get "$k0:nx"] [$cc get "$k1:nx"]]
        assert_equal {e1 e2} [list [$cc get "$k1:ex"] [$cc get "$k2:ex"]]
        assert_range [$cc ttl "$k2:ex"] 900 1000
        assert_equal a [$cc get "$k2:renamed"]
        assert_equal {m1 m2 m3} [lsort [$cc smembers "$k2:union"]]
        assert_equal {m2} [$cc smembers "$k0:s"]
        assert_equal {m1 m3} [lsort [$cc smembers "$k1:s"]]
        assert_equal {y} [$cc lrange "$k2:l" 0 -1]
        assert_equal {x} [$cc lrange "$k1:l" 0 -1]
        assert_equal {m0 v 1} [list [$cc get "$k0:m"] [$cc hget "$k1:mh" f] [$cc get "$k2:mc"]]
        assert_equal {e0 e1} [list [$cc get "$k0:ev"] [$cc get "$k1:ev"]]
        mm_sc_wait_converged 4 $sa
        foreach i {0 1 2} {
            assert_equal 0 [s -$i mm_cluster_moved_rejected]
        }
    }

    test "MM standalone-cluster: Pub/Sub messages go from each side to the subscribers of the other side once" {
        set rd_sa [valkey_deferring_client -$sa]
        set rd_cl [valkey_deferring_client -2]
        $rd_sa subscribe from-cluster
        $rd_cl subscribe from-standalone
        $rd_sa read
        $rd_cl read
        R $sa PUBLISH from-standalone m1
        R 1 PUBLISH from-cluster m2
        assert_equal {message from-standalone m1} [$rd_cl read]
        assert_equal {message from-cluster m2} [$rd_sa read]
        R $sa PUBLISH from-standalone m3
        assert_equal {message from-standalone m3} [$rd_cl read]
        $rd_sa close
        $rd_cl close
    }

    test "MM standalone-cluster: a write in a database that the cluster does not have is refused on the standalone node" {
        R $sa SELECT 3
        catch {R $sa SET db3 v} err
        assert_match "*MMNOREPL database 3 is not shared*" $err
        R $sa SELECT 0
        R $sa EVAL {server.call('select', 3); server.call('set', 'db3', 'v'); server.call('select', 0); return server.call('set', 'db0', 'v')} 0
        assert_morethan [s -$sa mm_cluster_unshared_db_frames] 0
        wait_for_condition 100 50 {
            [$cc get db0] eq "v"
        } else {
            fail "the write in database 0 did not reach the cluster"
        }
        assert_equal v [R $sa EVAL {server.call('select', 3); return server.call('get', 'db3')} 0]
        R $sa EVAL {server.call('select', 3); return server.call('flushdb')} 0
        mm_sc_wait_converged 4 $sa
    }

    test "MM standalone-cluster: FLUSHALL of a primary flushes its slots on the standalone node, FLUSHALL of the standalone node flushes all primaries" {
        set k0 [mm_key_in_slot fl0: 200]
        set k1 [mm_key_in_slot fl1: 6200]
        R $sa SET $k0 a
        R $sa SET $k1 b
        wait_for_condition 100 50 {
            [$cc get $k0] eq "a" && [$cc get $k1] eq "b"
        } else {
            fail "the keys did not reach the cluster"
        }
        R 0 FLUSHALL
        wait_for_condition 100 50 {
            [R $sa EXISTS $k0] == 0
        } else {
            fail "the flush of R 0 did not reach the standalone node"
        }
        assert_equal b [R $sa GET $k1]
        assert_equal b [$cc get $k1]
        R $sa SET $k0 again
        wait_for_condition 100 50 {
            [$cc get $k0] eq "again"
        } else {
            fail "a write after the flush did not reach the cluster"
        }
        mm_sc_wait_converged 4 $sa
        R $sa FLUSHALL
        wait_for_condition 100 50 {
            [R 0 DBSIZE] == 0 && [R 1 DBSIZE] == 0 && [R 2 DBSIZE] == 0
        } else {
            fail "the flush of the standalone node did not reach all primaries"
        }
        wait_for_condition 100 50 {
            [R 3 DBSIZE] == 0
        } else {
            fail "the replica did not get the flush"
        }
    }

    test "MM standalone-cluster: atomic slot migration in the cluster while the standalone node writes into the slot" {
        set slot 300
        set tag [mm_key_in_slot mig: $slot]
        assert_equal 0 [mm_sc_owner 4 $slot]
        for {set i 0} {$i < 20} {incr i} { R $sa SET "{$tag}:a$i" "a$i" }
        R $sa HSET "{$tag}:h" f1 v1 f2 v2
        wait_for_condition 100 50 {
            [R 0 GET "{$tag}:a19"] eq "a19" && [R 0 HGET "{$tag}:h" f2] eq "v2"
        } else {
            fail "the keys did not reach the owner of the slot"
        }
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 1
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE [R 1 CLUSTER MYID]
        wait_for_condition 200 50 {
            [string match "*waiting-to-pause*" [R 0 CLUSTER GETSLOTMIGRATIONS]]
        } else {
            fail "the migration did not start: [R 0 CLUSTER GETSLOTMIGRATIONS]"
        }
        for {set i 0} {$i < 20} {incr i} { R $sa SET "{$tag}:b$i" "b$i" }
        R $sa DEL "{$tag}:a0"
        R $sa HSET "{$tag}:h" f3 v3
        wait_for_condition 100 50 {
            [R 0 GET "{$tag}:b19"] eq "b19" && [R 0 EXISTS "{$tag}:a0"] == 0
        } else {
            fail "the source did not get the writes of the standalone node"
        }
        R 0 DEBUG SLOTMIGRATION PREVENT-PAUSE 0
        wait_for_condition 200 50 {
            [R 0 CLUSTER COUNTKEYSINSLOT $slot] == 0 && [R 1 CLUSTER COUNTKEYSINSLOT $slot] == 40
        } else {
            fail "the slot did not move: [R 1 CLUSTER COUNTKEYSINSLOT $slot] keys on the target"
        }
        for {set i 0} {$i < 20} {incr i} { R $sa SET "{$tag}:c$i" "c$i" }
        R $sa DEL "{$tag}:a1"
        R 1 SET "{$tag}:fromcluster" x
        wait_for_condition 200 50 {
            [R 1 GET "{$tag}:c19"] eq "c19" && [R 1 EXISTS "{$tag}:a1"] == 0 && [R $sa GET "{$tag}:fromcluster"] eq "x"
        } else {
            fail "the writes after the migration did not reach the new owner"
        }
        assert_equal v3 [R 1 HGET "{$tag}:h" f3]
        assert_equal 0 [R 0 CLUSTER COUNTKEYSINSLOT $slot]
        mm_sc_wait_converged 4 $sa
    }

    test "MM standalone-cluster: frames of the standalone node that a primary lost (queue overflow) come with a merge of only the slots of the primary" {
        R $sa CONFIG SET rreplay-pending-max-entries 10
        set tag1 [mm_key_in_slot ov1: 7000]
        set tag0 [mm_key_in_slot ov0: 400]
        assert_equal 1 [mm_sc_owner 4 7000]
        R $sa SET "{$tag1}:del" gone
        wait_for_condition 100 50 {
            [R 1 GET "{$tag1}:del"] eq "gone"
        } else {
            fail "the key did not reach R 1"
        }
        wait_for_condition 200 100 {
            [s -1 mm_restart_repair] == 0 && [s -$sa mm_restart_repair] == 0 && [s -1 mm_repair_queue] == 0
        } else {
            fail "a repair does not complete"
        }
        foreach i {0 1 2 3 4} { R $i CONFIG REWRITE }
        catch {R 1 SHUTDOWN SAVE}
        wait_for_condition 100 100 {
            [s -$sa active_upstream_runtime_links] == 2
        } else {
            fail "the link to the stopped node is still up"
        }
        R $sa DEL "{$tag1}:del"
        for {set i 0} {$i < 30} {incr i} {
            R $sa SET "{$tag1}:$i" "ov$i"
        }
        R $sa SET "{$tag0}:other" x
        R $sa EVAL {server.call('select', 3); return server.call('set', KEYS[1], 'local')} 1 "{$tag1}:db3"
        assert_match "*replay_fullsync_required=1*" [R $sa INFO replication multimaster]
        restart_server -1 true false
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 0 4]
        } else {
            fail "the cluster is not ok after the restart"
        }
        wait_for_condition 200 100 {
            [R 1 GET "{$tag1}:29"] eq "ov29" && [R 1 GET "{$tag1}:0"] eq "ov0" && [R 1 EXISTS "{$tag1}:del"] == 0
        } else {
            fail "R 1 did not merge the lost frames: [R 1 INFO replication multimaster]"
        }
        for {set i 0} {$i < 30} {incr i} {
            assert_equal "ov$i" [R 1 GET "{$tag1}:$i"]
        }
        assert {[s -1 mm_cluster_merges] >= 1}
        assert {[s -$sa mm_cluster_merges_served] >= 1}
        assert_equal 1 [s -1 mm_cluster_merge_skipped_db_keys]
        R $sa EVAL {server.call('select', 3); return server.call('flushdb')} 0
        assert_equal 0 [R 1 CLUSTER COUNTKEYSINSLOT [R 1 CLUSTER KEYSLOT "{$tag0}:other"]]
        assert_equal x [R 0 GET "{$tag0}:other"]
        wait_for_condition 100 100 {
            ![string match "*repair_pending=1*" [R $sa INFO replication multimaster]] && [s -1 mm_cluster_merge] eq "none"
        } else {
            fail "the repair did not complete"
        }
        R $sa CONFIG SET rreplay-pending-max-entries 0
        mm_sc_wait_converged 4 $sa
    }

    test "MM standalone-cluster: frames of a primary that the standalone node lost (queue overflow) come with a merge of the RDB of the primary" {
        R 2 CONFIG SET rreplay-pending-max-entries 10
        set tag [mm_key_in_slot ovs: 13000]
        assert_equal 2 [mm_sc_owner 4 13000]
        R 2 SET "{$tag}:del" gone
        wait_for_condition 100 50 {
            [R $sa GET "{$tag}:del"] eq "gone"
        } else {
            fail "the key did not reach the standalone node"
        }
        catch {R $sa SHUTDOWN SAVE}
        wait_for_condition 100 100 {
            [s -2 active_upstream_runtime_links] == 0
        } else {
            fail "the link to the stopped node is still up"
        }
        R 2 DEL "{$tag}:del"
        for {set i 0} {$i < 30} {incr i} {
            R 2 SET "{$tag}:$i" "ovs$i"
        }
        assert_match "*replay_fullsync_required=1*" [R 2 INFO replication multimaster]
        restart_server -$sa true false
        assert_equal 0 [s -$sa mm_restart_repair]
        wait_for_condition 200 100 {
            [R $sa GET "{$tag}:29"] eq "ovs29" && [R $sa GET "{$tag}:0"] eq "ovs0" && [R $sa EXISTS "{$tag}:del"] == 0
        } else {
            fail "the standalone node did not merge the lost frames: [R $sa INFO replication multimaster]"
        }
        assert {[s -$sa mm_cluster_merges] >= 1}
        wait_for_condition 100 100 {
            ![string match "*repair_pending=1*" [R 2 INFO replication multimaster]] && [s -$sa mm_cluster_merge] eq "none"
        } else {
            fail "the repair did not complete"
        }
        R 2 CONFIG SET rreplay-pending-max-entries 0
        mm_sc_wait_converged 4 $sa
    }

    test "MM standalone-cluster: after a restart of the standalone node without a shutdown save, each primary merges from it" {
        R $sa CONFIG SET appendonly yes
        R $sa CONFIG SET appendfsync always
        waitForBgrewriteaof [srv -$sa client]
        R $sa CONFIG REWRITE
        R 3 CONFIG SET cluster-replica-no-failover yes
        catch {R 0 SHUTDOWN SAVE}
        wait_for_condition 100 100 {
            [s -$sa active_upstream_runtime_links] == 2
        } else {
            fail "the link to the stopped node is still up"
        }
        set tag [mm_key_in_slot rs: 500]
        for {set i 0} {$i < 20} {incr i} {
            R $sa SET "{$tag}:$i" "rs$i"
        }
        exec kill -9 [srv -$sa pid]
        restart_server -$sa true false
        verify_log_message -$sa "*not loaded from the last save before a shutdown*" 0
        restart_server 0 true false
        wait_for_condition 1000 50 {
            [mm_cluster_consistent 0 4]
        } else {
            fail "the cluster is not ok after the restart"
        }
        wait_for_condition 200 100 {
            [R 0 GET "{$tag}:0"] eq "rs0" && [R 0 GET "{$tag}:19"] eq "rs19"
        } else {
            fail "R 0 did not merge from the restarted node: [R 0 INFO replication multimaster]"
        }
        wait_for_condition 200 100 {
            [s -$sa mm_restart_repair] == 0
        } else {
            fail "the restart repair did not complete: [R $sa INFO replication multimaster]"
        }
        R $sa CONFIG SET appendonly no
        wait_for_condition 200 100 {
            [s -3 master_link_status] eq "up"
        } else {
            fail "the replica did not sync with its restarted primary"
        }
        R 3 CONFIG SET cluster-replica-no-failover no
        mm_sc_wait_converged 4 $sa
    }

    test "MM standalone-cluster: a failover in the cluster, then writes on both sides converge" {
        R 3 CLUSTER FAILOVER
        wait_for_condition 100 100 {
            [lindex [R 3 ROLE] 0] eq "master" && [s -3 multi_master] == 1 && [lindex [R 0 ROLE] 0] eq "slave" &&
            [s 0 multi_master] == 0
        } else {
            fail "the failover did not change the multi-master state"
        }
        set port3 [srv -3 port]
        wait_for_condition 200 100 {
            [mm_cluster_peers_ready 3 1] && [string match "*master_*:host=127.0.0.1,port=$port3,state=up*" [R $sa INFO multimaster]] &&
            [s -$sa active_upstream_runtime_links] == 3
        } else {
            fail "the standalone node has no link to the new primary: [R $sa INFO multimaster]"
        }
        for {set i 0} {$i < 100} {incr i} {
            R $sa SET "fo:$i" "s$i"
            $cc set "fc:$i" "c$i"
        }
        wait_for_condition 200 100 {
            [mm_cluster_has_keys $cc fo: s 100] && [R $sa GET fc:99] eq "c99" && [R $sa GET fc:0] eq "c0"
        } else {
            fail "the writes after the failover did not converge"
        }
        wait_for_condition 200 100 {
            [s -3 mm_restart_repair] == 0 && [s -$sa mm_restart_repair] == 0
        } else {
            fail "the repair of the new primary did not complete: [R 3 INFO replication multimaster]"
        }
        assert_match "*[s -3 mm_origin_id]*" [R $sa INFO multimaster]
        mm_sc_wait_converged 4 $sa
        wait_for_condition 200 100 {
            [s -$sa mm_peers_connected] == 3 && [s -$sa mm_status] eq "ok"
        } else {
            fail "the standalone node is not ok: [R $sa INFO multimaster]"
        }
    }

    $cc close
}

# Return 1 if the node R i has the progress of origin.
proc mm_sc_has_progress {i origin} {
    string match "*mm_origin_*:id=$origin,*" [R $i INFO multimaster]
}

# SET and DEL of a key on the node R i, and wait until the GC by progress removed its tombstone on the nodes R nodes
# (mvcc-tombstone-max-age 0: no GC by age).
proc mm_sc_wait_tombstone_gc {i key nodes} {
    foreach n $nodes { set before($n) [s -$n mvcc_key_clock_entries] }
    R $i SET $key v
    R $i DEL $key
    wait_for_condition 100 100 {
        [s -[lindex $nodes end] mvcc_key_clock_entries] > $before([lindex $nodes end])
    } else {
        fail "the DEL did not reach R [lindex $nodes end]"
    }
    foreach n $nodes {
        wait_for_condition 200 100 {
            [s -$n mvcc_key_clock_entries] <= $before($n)
        } else {
            fail "R $n did not remove the tombstone by progress: [R $n INFO multimaster]"
        }
    }
}

# R 0 and R 1: the primaries of the cluster. R 2: the standalone node. R 3: a plain replica of the standalone node with
# the same multi-master-peers (a Sentinel setup). Sentinel does a failover with REPLICAOF NO ONE on the replica and
# REPLICAOF <new primary> on the old primary; the tests do the same commands.
set mm_sc_old_singledb $::singledb
set ::singledb 1
start_server {tags {"repl external:skip cluster"} overrides {active-replica yes multi-master yes repl-diskless-sync-delay 0 multi-master-peers 127.0.0.1:1}} {
    mm_start_cluster_standalone 2 0 {tags {"repl external:skip cluster"}} {
        set cc [valkey_cluster 127.0.0.1:[srv 0 port]]
        set sa 2
        set rp 3
        set saport [srv -$sa port]
        set rpport [srv -$rp port]
        foreach i {0 1 2} {
            R $i CONFIG SET multi-master-peers-map-interval 1
            R $i CONFIG SET mvcc-tombstone-max-age 0
        }
        R $rp CONFIG SET multi-master-peers-map-interval 1
        R $rp CONFIG SET mvcc-tombstone-max-age 0
        R $rp REPLICAOF 127.0.0.1 $saport
        R $rp CONFIG SET multi-master-peers "127.0.0.1:[srv 0 port]"
        wait_for_condition 100 100 {
            [s -$rp master_link_status] eq "up" && [s -$rp multi_master] == 0
        } else {
            fail "the replica of the standalone node did not sync"
        }

        test "MM standalone-cluster: the cluster follows a failover of the standalone node without a config change" {
            for {set i 0} {$i < 30} {incr i} {
                R $sa SET "pre:$i" "s$i"
                $cc set "prc:$i" "c$i"
            }
            mm_sc_wait_converged 2 $sa
            set old_origin [s -$sa mm_origin_id]
            set new_origin [s -$rp mm_origin_id]
            R $rp REPLICAOF NO ONE
            R $sa REPLICAOF 127.0.0.1 $rpport
            wait_for_condition 100 100 {
                [s -$rp multi_master] == 1 && [s -$sa multi_master] == 0 && [s -$sa master_link_status] eq "up"
            } else {
                fail "the failover of the standalone node did not complete"
            }
            foreach i {0 1} {
                wait_for_condition 200 100 {
                    [string match "*mm_cluster_peer0:seed=127.0.0.1:$saport,state=ok,*" [R $i INFO multimaster]] &&
                    [string match "*master_*:host=127.0.0.1,port=$rpport,state=up*" [R $i INFO multimaster]]
                } else {
                    fail "R $i did not follow the failover: [R $i INFO multimaster]"
                }
                assert_equal "127.0.0.1:$saport" [lindex [R $i CONFIG GET multi-master-peers] 1]
            }
            for {set i 0} {$i < 30} {incr i} {
                R $rp SET "post:$i" "r$i"
                $cc set "poc:$i" "c$i"
            }
            wait_for_condition 200 100 {
                [mm_cluster_has_keys $cc post: r 30] && [R $rp GET poc:29] eq "c29" && [R $rp GET poc:0] eq "c0"
            } else {
                fail "the writes after the failover did not converge"
            }
            wait_for_condition 200 100 {
                [s -$rp mm_restart_repair] == 0 && [s -$rp mm_cluster_merge] eq "none" && [s -$rp mm_repair_queue] == 0 &&
                [s 0 mm_cluster_merge] eq "none" && [s -1 mm_cluster_merge] eq "none"
            } else {
                fail "the repair of the new primary did not complete: [R $rp INFO multimaster]"
            }
            mm_sc_wait_converged 2 $rp
            assert_equal [R $rp DBSIZE] [R $sa DBSIZE]
            assert_equal [R $sa GET poc:29] "c29"
            foreach i {0 1} {
                wait_for_condition 200 100 {
                    ![mm_sc_has_progress $i $old_origin]
                } else {
                    fail "R $i keeps the progress of the old primary: [R $i INFO multimaster]"
                }
            }
            mm_sc_wait_tombstone_gc 0 [mm_key_in_slot gc1: 100] {0 3}
            assert_equal $new_origin [R $rp MULTIMASTER MYID]
            catch {R $sa MULTIMASTER MYID} err
            assert_match "MMREPLICA $old_origin *" $err
            assert_match "*mm_cluster_peer0:*node=127.0.0.1:$rpport,replicas=1*" [R 0 INFO multimaster]
        }

        test "MM standalone-cluster: writes of the crashed standalone node that its replica did not get come back from the cluster" {
            foreach i {0 1} {
                for {set j 0} {$j < 100} {incr j} {
                    if {[string match "*mm_cluster_peer0:*node=127.0.0.1:$rpport,replicas=1*" [R $i INFO multimaster]]} break
                    after 100
                }
            }
            set crashed_origin [s -$rp mm_origin_id]
            R $rp SAVE
            pause_process [srv -$sa pid]
            R $rp CLIENT KILL TYPE replica
            for {set i 0} {$i < 20} {incr i} {
                R $rp SET "lost:$i" "l$i"
            }
            wait_for_condition 100 100 {
                [mm_cluster_has_keys $cc lost: l 20]
            } else {
                fail "the writes did not reach the cluster"
            }
            exec kill -9 [srv -$rp pid]
            resume_process [srv -$sa pid]
            assert_equal {} [R $sa GET lost:0]
            R $sa REPLICAOF NO ONE
            foreach i {0 1} {
                wait_for_condition 200 100 {
                    [string match "*mm_cluster_peer0:*state=ok,*node=127.0.0.1:$saport,*" [R $i INFO multimaster]]
                } else {
                    fail "R $i did not follow the failover: [R $i INFO multimaster]"
                }
            }
            wait_for_condition 200 100 {
                [R $sa GET lost:0] eq "l0" && [R $sa GET lost:19] eq "l19"
            } else {
                fail "the writes that the replica did not get are lost: [R $sa INFO multimaster]"
            }
            for {set i 0} {$i < 20} {incr i} {
                R $sa SET "after:$i" "a$i"
                $cc set "afc:$i" "c$i"
            }
            wait_for_condition 200 100 {
                [mm_cluster_has_keys $cc after: a 20] && [R $sa GET afc:19] eq "c19"
            } else {
                fail "the writes after the second failover did not converge"
            }
            wait_for_condition 200 100 {
                [s -$sa mm_restart_repair] == 0 && [s -$sa mm_cluster_merge] eq "none" && [s -$sa mm_repair_queue] == 0
            } else {
                fail "the repair of the new primary did not complete: [R $sa INFO multimaster]"
            }
            mm_sc_wait_converged 2 $sa

            set fd [open [srv -$rp config_file] a]
            puts $fd "replicaof 127.0.0.1 $saport"
            close $fd
            restart_server -$rp true false
            wait_for_condition 100 100 {
                [s -$rp master_link_status] eq "up" && [s -$rp multi_master] == 0
            } else {
                fail "the old primary is not a replica of the new primary"
            }
            assert_equal $crashed_origin [s -$rp mm_origin_id]
            foreach i {0 1} {
                wait_for_condition 200 100 {
                    ![mm_sc_has_progress $i $crashed_origin]
                } else {
                    fail "R $i keeps the progress of the crashed primary: [R $i INFO multimaster]"
                }
            }
            assert_equal 0 [s -$rp multi_master]
            mm_sc_wait_tombstone_gc 1 [mm_key_in_slot gc2: 16000] {1 2}
            mm_sc_wait_tombstone_gc 2 gc3 {0 1 2}
        }

        $cc close
    }
}
set ::singledb $mm_sc_old_singledb

# A mesh of three standalone nodes (REPLICAOF ADD) that changes to multi-master-peers: A and B are peers, C leaves.
start_server {tags {"repl external:skip"} overrides {active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv 0 client]
    set B [srv -1 client]
    set C [srv -2 client]
    set pa [srv 0 port]
    set pb [srv -1 port]
    set pc [srv -2 port]

    test "MM standalone-cluster: after a mesh changes to multi-master-peers, the GC by progress does not wait for a node that left" {
        foreach n [list $A $B $C] { $n SELECT 0 }
        $A REPLICAOF ADD 127.0.0.1 $pb
        $A REPLICAOF ADD 127.0.0.1 $pc
        $B REPLICAOF ADD 127.0.0.1 $pa
        $B REPLICAOF ADD 127.0.0.1 $pc
        $C REPLICAOF ADD 127.0.0.1 $pa
        $C REPLICAOF ADD 127.0.0.1 $pb
        for {set i 0} {$i < 10} {incr i} {
            $A SET a:$i v
            $B SET b:$i v
            $C SET c:$i v
        }
        wait_for_condition 100 100 {
            [$A GET c:9] eq "v" && [$B GET a:9] eq "v" && [$C GET b:9] eq "v" && [status $A mvcc_gc_progress_clock] > 0
        } else {
            fail "the mesh did not converge"
        }
        set idc [status $C mm_origin_id]
        foreach n [list $A $B] {
            $n REPLICAOF NO ONE
            $n CONFIG SET repl-timeout 3
            $n CONFIG SET mvcc-tombstone-max-age 0
        }
        $A CONFIG SET multi-master-peers 127.0.0.1:$pb
        $B CONFIG SET multi-master-peers 127.0.0.1:$pa
        assert_match "*id=$idc,*" [$A INFO multimaster]
        $C REPLICAOF NO ONE
        wait_for_condition 200 100 {
            [status $A mm_cluster_synced_origins] == 1 && [status $B mm_cluster_synced_origins] == 1 &&
            [status $A mm_cluster_merge] eq "none" && [status $B mm_cluster_merge] eq "none"
        } else {
            fail "A and B did not link with multi-master-peers"
        }
        set beforeA [status $A mvcc_key_clock_entries]
        set before [status $B mvcc_key_clock_entries]
        $A SET gone v
        $A DEL gone
        wait_for_condition 100 100 {
            [status $B mvcc_key_clock_entries] > $before
        } else {
            fail "the DEL did not reach B"
        }
        wait_for_condition 200 100 {
            [status $A mvcc_key_clock_entries] <= $beforeA && [status $B mvcc_key_clock_entries] <= $before &&
            ![string match "*id=$idc,*" [$A INFO multimaster]] && ![string match "*id=$idc,*" [$B INFO multimaster]]
        } else {
            fail "the GC by progress waits for the node that left: [$A INFO multimaster]"
        }
        assert_equal 1 [status $A mm_mesh_left_dropped]
        assert_equal 0 [status $A mm_mesh_left_origins]
        assert_equal 1 [status $A mm_origin_closed]
        verify_log_message 0 "*Origin $idc: it left the peers of this node*" 0

        $C REPLICAOF ADD 127.0.0.1 $pa
        $C SET late v
        wait_for_condition 100 100 {
            [status $A mm_mesh_left_refused] > 0
        } else {
            fail "A did not refuse the frames of the node that left"
        }
        $C REPLICAOF NO ONE
    }
}}}
