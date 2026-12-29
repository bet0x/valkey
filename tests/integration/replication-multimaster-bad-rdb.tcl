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

# Start a node with multi-master mm and one local key, and give it the RDB payload of a fake primary. script runs with
# the client of the node in r.
proc mm_bad_rdb_sync {mm load payload script} {
    start_server [list overrides [list save {} active-replica $mm multi-master $mm replica-read-only no repl-diskless-load $load]] {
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
}
