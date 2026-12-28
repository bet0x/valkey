start_server {tags {"repl external:skip"}} {
    start_server {overrides {save {}}} {
        set node0 [srv -1 client]
        set node0_host [srv -1 host]
        set node0_port [srv -1 port]
        set node1 [srv 0 client]
        set node1_host [srv 0 host]
        set node1_port [srv 0 port]

        test {Replica link with active-replica enabled} {
            $node0 config set active-replica yes
            $node0 config set multi-master yes
            $node0 config set mvcc-tombstone-max-age 0
            $node0 config set replica-read-only no
            $node1 config set active-replica yes
            $node1 config set multi-master yes
            $node1 config set mvcc-tombstone-max-age 0
            $node1 config set replica-read-only no

            $node1 replicaof $node0_host $node0_port
            wait_for_condition 100 100 {
                [s 0 master_link_status] eq {up}
            } else {
                fail "Initial replica link not established"
            }
        }

        test {RREPLAY LWW converges to latest write} {
            $node0 set mm:lww first
            after 25
            $node1 set mm:lww second

            wait_for_condition 100 100 {
                [$node0 get mm:lww] eq {second} &&
                [$node1 get mm:lww] eq {second}
            } else {
                fail "LWW convergence failed node0=[$node0 get mm:lww] node1=[$node1 get mm:lww]"
            }
        }

        test {RREPLAY replicates XADD with a generated ID as the same entry ID} {
            $node1 del mm:stream
            $node0 del mm:stream

            set id [$node1 xadd mm:stream * f v1]
            wait_for_condition 50 20 {
                [$node0 xlen mm:stream] == 1
            } else {
                fail "stream write did not replicate to node0"
            }
            assert_equal $id [lindex [lindex [$node0 xrange mm:stream - +] 0] 0]
        }

        test {RREPLAY replicates a relative TTL as an absolute TTL} {
            $node0 set mm:ttl anchor
            wait_for_condition 100 50 {
                [$node1 get mm:ttl] eq {anchor}
            } else {
                fail "initial key did not replicate to node1"
            }

            assert_equal 1 [$node1 expire mm:ttl 120]
            wait_for_condition 50 20 {
                [$node0 ttl mm:ttl] > 0
            } else {
                fail "EXPIRE did not replicate to node0"
            }
            assert {abs([$node0 pexpiretime mm:ttl] - [$node1 pexpiretime mm:ttl]) == 0}
        }

        test {RREPLAY SET with EX, PX, GET and KEEPTTL from a node with a primary link} {
            $node1 set mm:set:ex v1 EX 100
            $node1 set mm:set:px v2 PX 100000
            $node1 set mm:set:get v3
            assert_equal v3 [$node1 set mm:set:get v4 GET]
            $node1 set mm:set:keepttl v5 EX 100
            $node1 set mm:set:keepttl v6 KEEPTTL
            assert_equal PONG [$node1 ping]

            wait_for_condition 100 50 {
                [$node0 get mm:set:ex] eq {v1} &&
                [$node0 get mm:set:px] eq {v2} &&
                [$node0 get mm:set:get] eq {v4} &&
                [$node0 get mm:set:keepttl] eq {v6}
            } else {
                fail "SET did not replicate to node0"
            }
            assert_range [$node0 ttl mm:set:ex] 90 100
            assert_range [$node0 ttl mm:set:px] 90 100
            assert_range [$node0 ttl mm:set:keepttl] 90 100
            assert_equal {{k {RW access update}}} [$node1 command getkeysandflags set k v get]
            assert_equal {{k {OW update}}} [$node1 command getkeysandflags set k v EX 100]
        }

        test {RREPLAY canonicalizes risky RMW commands and converges} {
            $node0 del mm:rmw:append mm:rmw:incr mm:rmw:h
            $node1 del mm:rmw:append mm:rmw:incr mm:rmw:h
            $node0 zrem mm:rmw:z m1
            $node1 zrem mm:rmw:z m1

            assert_equal 5 [$node1 append mm:rmw:append local]
            assert_equal 1 [$node1 incr mm:rmw:incr]
            assert_equal 2 [$node1 hincrby mm:rmw:h f 2]
            assert_equal 2 [$node1 zincrby mm:rmw:z 2 m1]

            wait_for_condition 100 100 {
                [$node0 get mm:rmw:append] eq {local} &&
                [$node0 get mm:rmw:incr] eq {1} &&
                [$node0 hget mm:rmw:h f] eq {2} &&
                [expr {abs([$node0 zscore mm:rmw:z m1] - 2.0)}] < 0.0001
            } else {
                fail "RMW canonical replay did not converge"
            }

            assert_equal "local" [$node1 get mm:rmw:append]
            assert_equal "1" [$node1 get mm:rmw:incr]
            assert_equal "2" [$node1 hget mm:rmw:h f]
            assert {[expr {abs([$node1 zscore mm:rmw:z m1] - 2.0)}] < 0.0001}
        }

        test {RREPLAY still rejects risky raw replay frames} {
            assert_equal OK [$node0 replconf capa rreplay-peer]
            assert_equal OK [$node0 replconf uuid 1111111111111111111111111111111111111111]
            set rc [catch {$node0 rreplay 2222222222222222222222222222222222222222 0 9010 100 append mm:rmw:raw x}]
            assert {$rc != 0}
            assert_equal {} [$node0 get mm:rmw:raw]
        }

        test {MVCCRESTORE enforces stale protection} {
            $node1 set mm:mvcc base
            set payload [$node1 dump mm:mvcc]
            $node1 mvccrestore mm:mvcc 0 $payload 100 replace
            assert_equal "base" [$node1 get mm:mvcc]

            $node1 set mm:mvcc newer
            set payload_old [$node1 dump mm:mvcc]
            $node1 set mm:mvcc latest
            $node1 mvccrestore mm:mvcc 0 $payload_old 50 replace
            assert_equal "latest" [$node1 get mm:mvcc]
        }

        test {RREPLAY MSET applies fresh keys without dropping the full command} {
            $node0 set mm:mset:tmp1 old1
            $node0 set mm:mset:tmp2 keep
            set k1_payload [$node0 dump mm:mset:tmp1]
            set k2_payload [$node0 dump mm:mset:tmp2]
            $node0 del mm:mset:tmp1 mm:mset:tmp2 mm:mset:k1 mm:mset:k2
            set base_clock [s -1 mvcc_clock]
            set k1_ts [expr {$base_clock + 10}]
            set k2_ts [expr {$base_clock + 1000}]
            set replay_ts [expr {$base_clock + 500}]
            set client_info [$node0 client info]
            set dbid 0
            regexp {db=([0-9]+)} $client_info _ dbid
            $node0 mvccrestore mm:mset:k1 0 $k1_payload $k1_ts replace
            $node0 mvccrestore mm:mset:k2 0 $k2_payload $k2_ts replace

            assert_equal OK [$node0 replconf capa rreplay-peer]
            assert_equal OK [$node0 replconf uuid 1111111111111111111111111111111111111111]
            assert_equal 9001 [$node0 rreplay 2222222222222222222222222222222222222222 $dbid 9001 $replay_ts mset mm:mset:k1 new1 mm:mset:k2 new2]

            assert_equal "new1" [$node0 get mm:mset:k1]
            assert_equal "keep" [$node0 get mm:mset:k2]
        }

        test {MVCCRESTORE keeps the clock of its mvcc-ts, so a write that is newer than it and older than the frame still wins} {
            set c0 [valkey_client -1]
            $c0 set mm:rc:tmp restored
            set payload [$c0 dump mm:rc:tmp]
            $c0 del mm:rc:tmp
            set restore_ts [expr {[clock microseconds] - 2000000}]
            set dbid 0
            regexp {db=([0-9]+)} [$c0 client info] _ dbid
            $c0 mvccrestore mm:rc:k 0 $payload $restore_ts replace
            assert_equal restored [$c0 get mm:rc:k]
            set peer [valkey_client -1]
            assert_equal OK [$peer replconf capa rreplay-peer]
            assert_equal OK [$peer replconf uuid 1111111111111111111111111111111111111111]
            assert_equal 9101 [$peer rreplay 2222222222222222222222222222222222222222 $dbid 9101 [expr {$restore_ts + 1000}] set mm:rc:k newer]
            $peer close
            assert_equal newer [$c0 get mm:rc:k]
            $c0 close
            wait_for_condition 100 100 {
                [$node1 get mm:rc:k] eq {newer}
            } else {
                fail "node1 did not converge: [$node1 get mm:rc:k]"
            }
        }

        # A clock of LLONG_MAX made the next local clock 2^63: the frames of the node then had a negative clock, and
        # the peer read the clock as the command name ("unknown command") and refused each later frame.
        test {MVCCRESTORE from a client refuses a clock near LLONG_MAX, and the later frames of the node still apply} {
            $node1 set mm:r71:tmp v
            set payload [$node1 dump mm:r71:tmp]
            $node1 del mm:r71:tmp
            set unknown_before [count_log_message -1 "unknown command"]
            set rc [catch {$node1 mvccrestore mm:r71:k 0 $payload 9223372036854775807 replace} err]
            $node1 set mm:r71:after v
            set r0 [valkey_client -1]
            wait_for_condition 50 100 {
                [$r0 get mm:r71:after] eq {v}
            } else {
                fail "node0 did not get the next write of node1: rc=$rc err=$err mvcc_clock=[s 0 mvcc_clock]"
            }
            $r0 close
            assert_equal $unknown_before [count_log_message -1 "unknown command"]
            assert_equal 1 $rc
            assert_match {*ahead of the clock of this node*} $err
            assert_equal 0 [$node1 exists mm:r71:k]
            assert {[s 0 mvcc_clock] < [clock microseconds] + 60000000}
        }

        test {MVCCRESTORE from a client refuses a clock far ahead of the local time, and applies a clock in the bound} {
            $node1 set mm:r72:tmp v
            set payload [$node1 dump mm:r72:tmp]
            $node1 del mm:r72:tmp
            set far [expr {[clock microseconds] + 10 * 365 * 86400 * 1000000}]
            assert_error {*ahead of the clock of this node*} {$node1 mvccrestore mm:r72:k 0 $payload $far replace}
            assert_equal 0 [$node1 exists mm:r72:k]
            assert {[s 0 mvcc_clock] < [clock microseconds] + 60000000}
            assert {[s -1 mvcc_clock] < [clock microseconds] + 60000000}
            set near [expr {[clock microseconds] + 100000}]
            assert_equal OK [$node1 mvccrestore mm:r72:k 0 $payload $near replace]
            set r0 [valkey_client -1]
            wait_for_condition 50 100 {
                [$r0 get mm:r72:k] eq {v}
            } else {
                fail "node0 did not get the MVCCRESTORE of node1"
            }
            $r0 close
        }

        test {MVCCRESTORE is in the admin ACL category and a script cannot call it} {
            assert {[lsearch -exact [$node1 acl cat admin] mvccrestore] >= 0}
            set payload [$node1 dump mm:r72:k]
            assert_error {*not allowed from script*} {$node1 eval {return server.call('mvccrestore', KEYS[1], '0', ARGV[1], '1', 'replace')} 1 mm:r72:s $payload}
            assert_equal 0 [$node1 exists mm:r72:s]
        }

        test {INFO multimaster exposes multi-master scaffold state} {
            wait_for_condition 100 50 {
                [s 0 configured_upstreams] == 1 &&
                [s 0 upstream_runtime_entries] == 1 &&
                [s 0 active_upstream_runtime_links] == 1
            } else {
                fail "replication runtime scaffolding did not become active on node1"
            }

            assert_equal 1 [s -1 active_replica]
            assert_equal 1 [s -1 multi_master]
            assert_equal 0 [s -1 configured_upstreams]
            assert_equal 1 [s 0 configured_upstreams]
            assert_equal 0 [s -1 upstream_runtime_entries]
            assert_equal 1 [s 0 upstream_runtime_entries]
            assert_equal 1 [s 0 active_upstream_runtime_links]
            assert {[s 0 upstream_runtime_replay_tx_frames] >= 1}
            assert {[s 0 upstream_runtime_replay_backlog] >= 0}
            assert {[s -1 mvcc_clock] >= 1}
            assert {[s -1 mvcc_key_clock_entries] >= 1}
            assert {[s -1 rreplay_dedupe_entries] >= 1}
            assert {[s -1 mvcc_rdb_clock_max_entries] >= 0}
            assert {[s -1 mvcc_rdb_clock_entries_dropped_last_save] >= 0}
        }

        test {RREPLAY: the two nodes have the same data} {
            wait_for_digest_match [list $node0 $node1]
        }

        test {RDB persists RREPLAY dedupe metadata} {
            set dedupe_before [s -1 rreplay_dedupe_entries]
            assert {$dedupe_before >= 1}

            $node0 config rewrite
            $node0 save
            restart_server -1 true false

            set node0 [srv -1 client]
            set node0_host [srv -1 host]
            set node0_port [srv -1 port]
            set node1 [srv 0 client]
            wait_for_condition 100 100 {
                [s -1 loading] eq {0}
            } else {
                fail "Primary restart after RDB save did not finish loading"
            }
            assert_equal {multi-master yes} [$node0 config get multi-master]

            assert {[s -1 rreplay_dedupe_entries] >= 1}
            $node1 replicaof $node0_host $node0_port
            wait_for_condition 100 100 {
                [s 0 master_link_status] eq {up}
            } else {
                fail "Replica link was not re-established after primary restart"
            }
        }

        test {RDB persists configured upstream metadata} {
            set replay_tx_before [s 0 upstream_runtime_replay_tx_frames]
            set replay_ack_before [s 0 upstream_runtime_replay_ack_frames]
            $node1 set mm:mvcc-persist seed
            set mvcc_payload [$node1 dump mm:mvcc-persist]
            $node1 mvccrestore mm:mvcc-persist 0 $mvcc_payload 200 replace
            $node1 save
            set fd [open [srv 0 config_file] a]
            puts $fd "active-replica yes\nmulti-master yes\nmvcc-tombstone-max-age 0\nreplica-read-only no"
            close $fd
            file delete [file join [lindex [$node1 config get dir] 1] repl-masters.local]
            restart_server 0 true false

            set node1 [srv 0 client]
            wait_for_condition 100 100 {
                [s 0 loading] eq {0}
            } else {
                fail "Node restart after RDB save did not finish loading"
            }

            assert_equal 1 [s 0 configured_upstreams]
            wait_for_condition 400 100 {
                [s 0 master_host] eq $node0_host &&
                [s 0 master_port] == $node0_port &&
                [s 0 master_link_status] eq {up}
            } else {}
            set restored_master_host [s 0 master_host]
            set restored_master_port [s 0 master_port]
            set restored_master_state [s 0 master_link_status]
            if {$restored_master_host ne $node0_host ||
                $restored_master_port != $node0_port ||
                $restored_master_state ne "up"} {
                $node1 replicaof $node0_host $node0_port
            }
            wait_for_condition 200 100 {
                [s 0 master_host] eq $node0_host &&
                [s 0 master_port] == $node0_port &&
                [s 0 master_link_status] eq {up}
            } else {
                fail "Configured upstream was restored but active primary link was not re-established after restart"
            }

            $node0 set mm:rdb-reconnect from-node0
            wait_for_condition 100 100 {
                [$node1 get mm:rdb-reconnect] eq {from-node0}
            } else {
                fail "Replica did not receive upstream write after restart"
            }

            $node1 set mm:rdb-reconnect from-node1
            wait_for_condition 100 100 {
                [$node0 get mm:rdb-reconnect] eq {from-node1}
            } else {
                fail "Replica write was not forwarded upstream after restart"
            }

            assert {[s 0 upstream_runtime_replay_tx_frames] >= $replay_tx_before}
            assert {[s 0 upstream_runtime_replay_ack_frames] >= $replay_ack_before}
            $node1 mvccrestore mm:mvcc-persist 0 $mvcc_payload 150 replace
            assert_equal "seed" [$node1 get mm:mvcc-persist]
        }

        test {RDB MVCC: a save keeps all key clocks, also with mvcc-rdb-clock-max-entries set (no effect)} {
            $node0 config set active-replica yes
            $node0 config set multi-master yes
            $node1 replicaof $node0_host $node0_port
            wait_for_condition 100 100 {
                [s 0 master_link_status] eq {up}
            } else {
                fail "Replica link was not established before MVCC cap test"
            }

            $node0 config set mvcc-rdb-clock-max-entries 5
            for {set i 1} {$i <= 8} {incr i} {
                set key "mm:mvcc-cap:$i"
                $node1 set $key "seed-$i"
                wait_for_condition 100 50 {
                    [$node0 get $key] eq "seed-$i"
                } else {
                    fail "seed write for $key did not reach node0"
                }
                set old_payload($i) [$node0 dump $key]
                after 1
                $node1 set $key "final-$i"
                wait_for_condition 100 50 {
                    [$node0 get $key] eq "final-$i"
                } else {
                    fail "final write for $key did not reach node0"
                }
                after 1
            }

            $node0 save
            assert_equal 5 [s -1 mvcc_rdb_clock_max_entries]
            assert_equal 0 [s -1 mvcc_rdb_clock_entries_dropped_last_save]

            $node0 config rewrite
            restart_server -1 true false
            set node0 [srv -1 client]
            set node0_host [srv -1 host]
            set node0_port [srv -1 port]
            set node1 [srv 0 client]
            wait_for_condition 100 100 {
                [s -1 loading] eq {0}
            } else {
                fail "Primary restart after MVCC cap save did not finish loading"
            }

            $node1 replicaof $node0_host $node0_port
            wait_for_condition 100 100 {
                [s 0 master_link_status] eq {up}
            } else {
                fail "Replica link was not re-established after MVCC cap restart"
            }

            for {set i 1} {$i <= 8} {incr i} {
                set key "mm:mvcc-cap:$i"
                $node0 mvccrestore $key 0 $old_payload($i) 1 replace
            }

            for {set i 1} {$i <= 8} {incr i} {
                assert_equal "final-$i" [$node0 get "mm:mvcc-cap:$i"]
            }
        }

        test {RDB MVCC cap 0 persists all key clocks} {
            $node0 config set active-replica yes
            $node0 config set multi-master yes
            $node0 config set mvcc-rdb-clock-max-entries 0
            $node0 debug mm-gc-pause 1
            for {set i 1} {$i <= 50} {incr i} {
                $node0 set "mm:mvcc-cap0:$i" "v-$i"
            }
            set clocks [s -1 mvcc_key_clock_entries]
            assert {$clocks >= 50}

            $node0 debug reload
            assert_equal 0 [s -1 mvcc_rdb_clock_max_entries]
            assert_equal 0 [s -1 mvcc_rdb_clock_entries_dropped_last_save]
            assert_equal $clocks [s -1 mvcc_key_clock_entries]
            $node0 debug mm-gc-pause 0
        }
    }
}

# The key clocks of an RDB: AUX fields with a batch of key clocks each, compressed as one value. The older format had
# two AUX fields for each key clock (mvcc-key-<n>, mvcc-tb-<n>), with an LZF try of each short string, and made the
# RDB child of a full sync with all data about two times slower.
proc mm_rdb_count {data pattern} {
    return [regexp -all -- $pattern $data]
}

# The RDB of a disk-based SYNC of a fake replica, with REPLCONF capa <capa> first if capa is not empty.
proc mm_rdb_sync_payload {host port capa} {
    set s [socket $host $port]
    fconfigure $s -translation binary -blocking 1
    if {$capa ne {}} {
        puts -nonewline $s "REPLCONF capa $capa\r\n"
        flush $s
        assert_match {+OK*} [gets $s]
    }
    puts -nonewline $s "SYNC\r\n"
    flush $s
    while {[set line [string trim [gets $s]]] eq {}} {}
    assert_match {$*} $line
    set data [read $s [string range $line 1 end]]
    close $s
    return $data
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    test {MM RDB: the key clocks go in batches, not in one AUX field each} {
        r select 0
        r debug mm-gc-pause 1
        set rd [valkey_deferring_client]
        $rd select 0
        $rd read
        for {set i 0} {$i < 3000} {incr i} {
            $rd set "kc:$i" "v$i"
        }
        for {set i 0} {$i < 3000} {incr i} {
            $rd read
        }
        $rd close
        r select 3
        r set kc:db3 x
        r select 0
        r expire kc:5 100000
        set clocks [s mvcc_key_clock_entries]
        assert {$clocks >= 3001}
        set digest [s mm_digest]
        r save
        set fd [open [file join [lindex [r config get dir] 1] [lindex [r config get dbfilename] 1]] rb]
        set data [read $fd]
        close $fd
        assert_equal 0 [mm_rdb_count $data {mvcc-key-[0-9]}]
        assert_equal 0 [mm_rdb_count $data {mvcc-tb-[0-9]}]
        set batches [mm_rdb_count $data {mvcc-kc-[0-9]}]
        assert {$batches >= 1 && $batches <= 10}
        assert {[string length $data] < 3000 * 60}
        r debug reload
        assert_equal $clocks [s mvcc_key_clock_entries]
        assert_equal $digest [s mm_digest]
        assert_equal OK [r debug mm-digest-check]
        r debug mm-gc-pause 0
    }

    test {MM RDB: a full sync to a replica without REPLCONF capa mm-kc has the older key clock fields} {
        r config set repl-diskless-sync no
        foreach capa {{} mm-kc} {
            set data [mm_rdb_sync_payload [srv 0 host] [srv 0 port] $capa]
            set old [mm_rdb_count $data {mvcc-key-[0-9]}]
            set batches [mm_rdb_count $data {mvcc-kc-[0-9]}]
            if {$capa eq {}} {
                assert {$old >= 3001}
                assert_equal 0 $batches
            } else {
                assert_equal 0 $old
                assert {$batches >= 1}
            }
        }
    }
}

set server_path [tmpdir "server.mm-keyclocks-v1"]
exec cp tests/assets/mm-keyclocks-v1.rdb $server_path
start_server [list tags {"repl external:skip"} overrides [list dir $server_path dbfilename mm-keyclocks-v1.rdb save {} active-replica yes multi-master yes replica-read-only no]] {
    test {MM RDB: an RDB with the older key clock fields (one AUX field each) loads all key clocks and tie-breaks} {
        assert_equal 202 [s mvcc_key_clock_entries]
        assert_equal 79ed85c4e94f0db2 [s mm_digest]
        assert_equal OK [r debug mm-digest-check]
        r select 0
        assert_equal 201 [r dbsize]
    }
}

# Saved by 81549494d (before the AUX field mm-frame-clock): 20 own writes, the last at the clock of the save.
set server_path [tmpdir "server.mm-no-frame-clock"]
exec cp tests/assets/mm-no-frame-clock.rdb $server_path
start_server [list tags {"repl external:skip"} overrides [list dir $server_path dbfilename mm-no-frame-clock.rdb save {} active-replica yes multi-master yes replica-read-only no]] {
    test {MM RDB: an RDB without the frame clock (an older version) gives a frame clock at the clock of its data} {
        assert_equal 1b258139c36ff9a7f371e2a645e60f7b6156b922 [s mm_origin_id]
        r select 0
        assert_equal 20 [r dbsize]
        assert_morethan_equal [s mm_frame_clock] 1797903936731112
        r debug reload
        assert_morethan_equal [s mm_frame_clock] 1797903936731112
    }
}

# With multi-master no, MVCCRESTORE is an unknown command for a client, and the AOF load applies it as a plain RESTORE:
# the node gets no key clock and no MVCC clock (no INFO multimaster section), as an upstream node.
start_server {tags {"repl external:skip"} overrides {save {}}} {
    r set mm:off:tmp v
    set ::mm_off_payload [r dump mm:off:tmp]
    r del mm:off:tmp
    test {MVCCRESTORE with multi-master no: a client gets an error, no key and no clock} {
        assert_error {*unknown command 'mvccrestore'*} {r mvccrestore mm:off:k 0 $::mm_off_payload 100 replace}
        assert_equal 0 [r exists mm:off:k]
        assert_no_match {*mvcc_clock:*} [r info multimaster]
    }
}

set server_path [tmpdir server.mm-off-mvccrestore.aof]
set aof_dirpath "$server_path/appendonlydir"
set aof_file "$aof_dirpath/appendonly.aof.1$::incr_aof_suffix$::aof_format_suffix"
set aof_manifest_file "$aof_dirpath/appendonly.aof$::manifest_suffix"
create_aof $aof_dirpath $aof_file {
    fconfigure $fp -translation binary
    append_to_aof [formatCommand select 9]
    append_to_aof [formatCommand mvccrestore mm:off:aof 0 $::mm_off_payload 1797903936731112 replace]
}
create_aof_manifest $aof_dirpath $aof_manifest_file {
    append_to_manifest "file appendonly.aof.1.incr.aof seq 1 type i\n"
}

start_server [list tags {"repl external:skip"} overrides [list appendonly yes appenddirname appendonlydir appendfilename appendonly.aof auto-aof-rewrite-percentage 0 dir $server_path] keep_persistence true] {
    test {MVCCRESTORE with multi-master no: the AOF load restores the key without a key clock} {
        assert_equal v [r get mm:off:aof]
        assert_no_match {*mvcc_clock:*} [r info multimaster]
    }
}
