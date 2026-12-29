# Bad content in the RDB of a peer: the merge fails, and the node and its data stay, with a load from a file and from the
# socket. One bad peer must not stop its peers.

# A fake primary (tests/helpers/fake_mm_primary.tcl) that sends payload as the RDB of a full sync. Returns {pid port}.
proc mm_bad_rdb_primary {payload} {
    set file [tmpfile mm-bad-rdb]
    set fp [open $file wb]
    puts -nonewline $fp $payload
    close $fp
    set port [find_available_port $::baseport $::portcount]
    set pid [exec [info nameofexecutable] tests/helpers/fake_mm_primary.tcl $port $file &]
    wait_for_condition 50 50 {
        [ping_server 127.0.0.1 $port]
    } else {
        fail "the fake primary did not start"
    }
    return [list $pid $port]
}

proc mm_bad_rdb_str {s} { return [binary format ca* [string length $s] $s] }

# The RDBs that a node cannot load: a list of name and content. Each one starts with the good key peer:k.
proc mm_bad_rdbs {} {
    set key "\x00[mm_bad_rdb_str peer:k][mm_bad_rdb_str v]"
    set head "REDIS0011\xFE\x00$key"
    set end "\xFF[string repeat \x00 8]"
    return [list \
        {a truncated file} "$head\x00[mm_bad_rdb_str peer:k2]" \
        {a bad checksum} "$head\xFF[string repeat \x01 8]" \
        {an unknown type} "$head\x64[mm_bad_rdb_str peer:k2][mm_bad_rdb_str v]$end" \
        {a bad string encoding} "$head\x00[mm_bad_rdb_str peer:k2]\xC7$end" \
        {a bad multi-master AUX field} "$head\xFA[mm_bad_rdb_str mvcc-clock][mm_bad_rdb_str 4611686018427387904]$end" \
        {the AUX data of an unknown module} "$head\xF7\x81[binary format W 0x0102030405060400]\x02\x02\x00$end" \
        {a function of a pre-release version} "$head\xF6$end" \
        {a size of a database that no node has memory for} "REDIS0011\xFE\x00\xFB\x81[binary format W [expr {1 << 55}]]\x00$key\x64$end"]
}

proc mm_bad_rdb_read {file} {
    set fp [open $file rb]
    set data [read $fp]
    close $fp
    return $data
}

# The ID of the module type name with the encoding version ver, as an RDB length.
proc mm_bad_rdb_type_id {name ver} {
    set chars "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    set id 0
    foreach c [split $name ""] { set id [expr {($id << 6) | [string first $c $chars]}] }
    return "\x81[binary format W [expr {($id << 10) | $ver}]]"
}

# RDBs with bad data of modules that do not handle IO errors: a list of name, content and log message. A
# value of fsltype_t is its count and its numbers.
proc mm_bad_module_rdbs {} {
    set head "REDIS0011\xFE\x00\x00[mm_bad_rdb_str peer:k][mm_bad_rdb_str v]"
    set value "$head\x07[mm_bad_rdb_str peer:m][mm_bad_rdb_type_id fsltype_t 0]"
    set aux "$head\xF7[mm_bad_rdb_type_id test__rdb 1]\x02\x01"
    set end "\xFF[string repeat \x00 8]"
    set file "The received RDB is truncated or its checksum is wrong"
    return [list \
        {a file that ends in a module value} "$value\x02\x02\x02" $file \
        {a damaged module value and a bad checksum} "$value\x02\x03\x02\x0A\x02\x14\x00\xFF[string repeat \x01 8]" $file \
        {a truncated module value and no checksum} "$value\x02\x02\x02\x0A$end" "A value of the module 'blockonkeys' is truncated or not valid" \
        {truncated module AUX data and no checksum} "$aux\x02\x01$end" "A value of the module 'testrdb' is truncated or not valid"]
}

set mm_bad_rdb_modules [list loadmodule [file normalize tests/modules/blockonkeys.so] \
    loadmodule "[file normalize tests/modules/testrdb.so] 2 no-io-errors"]

# Start a node with multi-master mm and one local key, and give it the RDB payload of a fake primary. script runs with
# the client of the node in r.
proc mm_bad_rdb_sync {mm load payload script {config_lines {}}} {
    start_server [list config_lines $config_lines overrides [list save {} active-replica $mm multi-master $mm replica-read-only no repl-diskless-load $load]] {
        r set local:k v
        lassign [mm_bad_rdb_primary $payload] pid port
        r replicaof 127.0.0.1 $port
        set code [catch {uplevel 1 $script} err]
        catch {exec kill $pid}
        if {$code} { error $err }
    }
}

tags {"repl external:skip tls:skip"} {
    foreach load {disabled swapdb} {
        foreach {name payload} [mm_bad_rdbs] {
            test "MM merge: $name in the RDB of a peer does not stop the node (repl-diskless-load $load)" {
                mm_bad_rdb_sync yes $load $payload {
                    wait_for_log_messages 0 {"*Failed trying to * the PRIMARY synchronization DB *"} 0 100 50
                    wait_for_log_messages 0 {"*Failed to load RDB*"} 0 100 50
                    assert_equal PONG [r ping]
                    assert_equal v [r get local:k]
                    assert_equal OK [r set local:k2 v]
                    assert_equal 0 [s loading]
                }
            }
        }
    }

    test {MM merge: with multi-master no a truncated RDB file of the primary stops the replica, as upstream} {
        mm_bad_rdb_sync no disabled [lindex [mm_bad_rdbs] 1] {
            wait_for_log_messages 0 {"*Internal error in RDB reading*Unexpected EOF reading RDB file*"} 0 100 50
            wait_for_condition 50 100 {
                ![process_is_alive [srv 0 pid]]
            } else {
                fail "the replica did not stop"
            }
        }
    }

    foreach {name payload message} [mm_bad_module_rdbs] {
        test "MM merge: $name in the RDB of a peer does not stop a node with modules that do not handle IO errors" {
            mm_bad_rdb_sync yes swapdb $payload {
                wait_for_log_messages 0 [list "*$message*The RDB of the peer is refused*"] 0 100 50
                wait_for_log_messages 0 {"*Failed to load RDB*"} 0 100 50
                assert_equal PONG [r ping]
                assert_equal v [r get local:k]
                assert_equal 0 [r exists peer:m]
                assert_equal 0 [s loading]
                set tries [count_log_message 0 "PRIMARY <-> REPLICA sync started"]
                after 2000
                assert_equal $tries [count_log_message 0 "PRIMARY <-> REPLICA sync started"]
            } $mm_bad_rdb_modules
        }
    }

    test {MM merge: a bad checksum of a plain RDB is found also when the node keeps the received file compressed} {
        mm_bad_rdb_sync yes disabled [lindex [mm_bad_module_rdbs] 4] {
            wait_for_log_messages 0 {"*The RDB of the peer is refused*"} 0 100 50
            assert_equal PONG [r ping]
            assert_equal 0 [r exists peer:k]
        } [concat $mm_bad_rdb_modules {rdbcompression lz4}]
    }

    start_server [list config_lines $mm_bad_rdb_modules overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}] {
        start_server [list config_lines $mm_bad_rdb_modules overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}] {
            test {MM merge: a good RDB with values and AUX data of modules that do not handle IO errors merges} {
                set A [srv -1 client]
                set B [srv 0 client]
                set big [string repeat 0123456789 300000]
                $A fsl.push peer:m 10
                $A fsl.push peer:m 20
                $A testrdb.set.key peer:big $big
                $A testrdb.set.before aux
                $B fsl.push local:m 1
                $B replicaof [srv -1 host] [srv -1 port]
                wait_for_condition 100 100 {
                    [status $B master_link_status] eq {up}
                } else {
                    fail "the sync did not complete"
                }
                assert_equal {10 20} [$B fsl.getall peer:m]
                assert_equal {1} [$B fsl.getall local:m]
                assert_equal $big [$B testrdb.get.key peer:big]
                assert_equal aux [$B testrdb.get.before]
                verify_log_message 0 "*length and checksum of the received RDB are good*" 0
            }
        }
    }

    # C merges the data of B with a merge session, and keeps its primary A. The RDB file of the first session is damaged on
    # the disk of C: the count of a value of fsltype_t.
    set overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}
    start_server [list config_lines $mm_bad_rdb_modules overrides $overrides] {
        start_server [list config_lines $mm_bad_rdb_modules overrides $overrides] {
            start_server [list config_lines $mm_bad_rdb_modules overrides $overrides] {
                test {MM merge: a damaged module value in the RDB of a merge session fails the session and does not stop the node} {
                    set B [srv -1 client]
                    set C [srv 0 client]
                    $C set local:k v
                    $C replicaof [srv -2 host] [srv -2 port]
                    wait_for_condition 100 100 {
                        [status $C master_link_status] eq {up}
                    } else {
                        fail "C did not sync with A"
                    }
                    $B fsl.push peer:m 10
                    $B fsl.push peer:m 20
                    for {set i 0} {$i < 20} {incr i} { $B set peer:$i v }
                    $B config set rdb-key-save-delay 100000
                    $C replicaof add [srv -1 host] [srv -1 port]
                    $B replicaof add [srv 0 host] [srv 0 port]
                    wait_for_log_messages 0 {"*MM merge from peer*receiving the RDB*"} 0 100 100
                    set value "peer:m[mm_bad_rdb_type_id fsltype_t 0]\x02"
                    set at -1
                    wait_for_condition 1000 5 {
                        [set file [glob -nocomplain -directory [lindex [$C config get dir] 1] temp-mm-merge-*.rdb]] ne {} &&
                        [set at [string first $value [set data [mm_bad_rdb_read $file]]]] >= 0
                    } else {
                        fail "the value is not in the file of the session"
                    }
                    set fp [open $file r+b]
                    seek $fp [expr {$at + [string length $value]}]
                    puts -nonewline $fp "\x03"
                    close $fp
                    $B config set rdb-key-save-delay 0
                    wait_for_log_messages 0 {"*MM merge from peer*failed (loading): the RDB is truncated or its checksum is wrong*"} 0 100 100
                    assert_equal v [$C get local:k]
                    wait_for_condition 200 100 {
                        [$C fsl.getall peer:m] eq {10 20} && [$C get peer:19] eq {v}
                    } else {
                        fail "the next session did not merge the data of B"
                    }
                    verify_log_message 0 "*MM merge from peer*the length and checksum of the received RDB are good*" 0
                }
            }
        }
    }
}
