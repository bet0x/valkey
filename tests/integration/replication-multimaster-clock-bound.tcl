# The hard ceiling of the MVCC clocks (MVCC_CLOCK_MAX, LLONG_MAX / 2): no frame, REPLCONF record, AOF command or RDB
# may move the MVCC clock, a key clock or an element clock above it. A clock near LLONG_MAX made the next local clock
# of the node 2^63: each later frame of the node then had a clock that its peers could not read.

set mm_cb_max 4611686018427387903
set mm_cb_above 4611686018427387904

# The INFO counter field of the server, 0 if INFO does not have it.
proc mm_cb_count {field} {
    set v [s $field]
    if {$v eq ""} { return 0 }
    return $v
}

# A forward link of origin to the node at level: the RREPLAY frames on it are frames of a peer.
proc mm_cb_link {level origin} {
    set c [valkey_deferring_client $level]
    foreach cmd [list {select 9} {replconf capa rreplay-peer} [list replconf uuid $origin] [list replconf mm-boot 1000]] {
        $c {*}$cmd
        assert_equal OK [$c read]
    }
    return $c
}

# Send one RREPLAY frame on a new forward link of origin and return the reply or the error of the closed link.
proc mm_cb_frame {level origin args} {
    set c [mm_cb_link $level $origin]
    $c rreplay {*}$args
    catch {$c read} reply
    catch {$c close}
    return $reply
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    r select 9
    set now [clock microseconds]

    foreach {name clock letter} [list {above the ceiling} $mm_cb_above a {out of the 64-bit range} 9223372036854775808 b zero 0 c negative -5 d] {
        test "MM clock bound: a frame with a clock $name is refused as a bad clock, not as an unknown command" {
            set origin [string repeat $letter 40]
            set bad_before [mm_cb_count mvcc_bad_clock_frames]
            set unknown_before [count_log_message 0 "unknown command"]
            mm_cb_frame 0 $origin $origin 9 1 $clock SET mm:cb:frame v
            assert_equal [expr {$bad_before + 1}] [mm_cb_count mvcc_bad_clock_frames]
            assert_equal $unknown_before [count_log_message 0 "unknown command"]
            assert_equal 0 [r exists mm:cb:frame]
            assert {[s mvcc_clock] <= $mm_cb_max}
            assert_equal 1 [count_log_message 0 "Invalid RREPLAY: the clock '$clock' of frame $origin:1 is not a valid MVCC clock"]
        }
    }

    test {MM clock bound: the frame with a bad clock takes the repair path of a rejected frame} {
        set origin [string repeat e 40]
        set resends [mm_cb_count mm_link_reject_resends]
        set rejects [mm_cb_count mm_link_rejects]
        mm_cb_frame 0 $origin $origin 9 1 $mm_cb_above SET mm:cb:repair v
        assert_equal [expr {$resends + 1}] [mm_cb_count mm_link_reject_resends]
        set reply [mm_cb_frame 0 $origin $origin 9 1 $mm_cb_above SET mm:cb:repair v]
        assert_match "MMREJECTED $origin 1" $reply
        assert_equal [expr {$rejects + 1}] [mm_cb_count mm_link_rejects]
        assert_equal 0 [r exists mm:cb:repair]
        assert {[s mvcc_clock] <= $mm_cb_max}
    }

    test {MM clock bound: a batch frame with a command clock above the ceiling is refused} {
        set origin [string repeat f 40]
        set bad_before [mm_cb_count mvcc_bad_clock_frames]
        mm_cb_frame 0 $origin $origin 9 1 $now MULTI 1 9 $mm_cb_above 3 SET mm:cb:batch v
        assert_equal [expr {$bad_before + 1}] [mm_cb_count mvcc_bad_clock_frames]
        assert_equal 0 [r exists mm:cb:batch]
        assert {[s mvcc_clock] <= $mm_cb_max}
    }

    test {MM clock bound: MVCCRESTORE in a frame with a clock above the ceiling does not apply} {
        r set mm:cb:tmp v
        set payload [r dump mm:cb:tmp]
        r del mm:cb:tmp
        set origin [string repeat 1 40]
        mm_cb_frame 0 $origin $origin 9 1 $now MVCCRESTORE mm:cb:restore 0 $payload $mm_cb_above REPLACE
        assert_equal 0 [r exists mm:cb:restore]
        assert {[s mvcc_clock] <= $mm_cb_max}
    }

    test {MM clock bound: REPLCONF mm-data-clock and mm-clock with a clock above the ceiling are refused} {
        set origin [string repeat 2 40]
        set c [mm_cb_link 0 $origin]
        $c replconf mm-data-clock $mm_cb_above
        catch {$c read} reply
        assert_match {*Invalid REPLCONF mm-data-clock value*} $reply
        $c replconf mm-clock $mm_cb_above:1:1:0
        catch {$c read} reply
        assert_match {*Invalid REPLCONF mm-clock value*} $reply
        $c replconf mm-data-clock $now
        assert_equal OK [$c read]
        $c close
    }
}

# An AOF with clocks above the ceiling: each command or item with such a clock is refused. The load goes on as
# propagation-error-behavior tells (ignore, the default, logs each refused command).
set server_path [tmpdir server.mm-clock-bound.aof]
set aof_dirpath "$server_path/appendonlydir"
set aof_file "$aof_dirpath/appendonly.aof.1$::incr_aof_suffix$::aof_format_suffix"
set aof_manifest_file "$aof_dirpath/appendonly.aof$::manifest_suffix"
start_server {overrides {save {}}} {
    r set mm:cb:tmp v
    set ::mm_cb_payload [r dump mm:cb:tmp]
}
set mm_cb_mk "[binary format W 9]mm:cb:key"
set mm_cb_origin [string repeat 3 40]
create_aof $aof_dirpath $aof_file {
    fconfigure $fp -translation binary
    append_to_aof [formatCommand select 9]
    append_to_aof [formatCommand mvccstate CLOCK $mm_cb_above]
    append_to_aof [formatCommand mvccstate KEY $mm_cb_mk $mm_cb_above "" ""]
    append_to_aof [formatCommand mvccrestore mm:cb:aofrestore 0 $::mm_cb_payload $mm_cb_above replace]
    append_to_aof [formatCommand mmop mm:cb:op $mm_cb_above $mm_cb_origin APPEND x]
    append_to_aof [formatCommand listop mm:cb:list $mm_cb_above $mm_cb_origin 0 "" INS 1 v]
    append_to_aof [formatCommand set mm:cb:after v]
}
create_aof_manifest $aof_dirpath $aof_manifest_file {
    append_to_manifest "file appendonly.aof.1.incr.aof seq 1 type i\n"
}

start_server [list tags {"repl external:skip"} overrides [list active-replica yes multi-master yes replica-read-only no propagation-error-behavior ignore appendonly yes appenddirname appendonlydir appendfilename appendonly.aof auto-aof-rewrite-percentage 0 dir $server_path] keep_persistence true] {
    r select 9
    test {MM clock bound: the AOF load refuses MVCCSTATE CLOCK above the ceiling} {
        assert_equal v [r get mm:cb:after]
        assert {[s mvcc_clock] <= $mm_cb_max}
    }

    test {MM clock bound: the AOF load refuses MVCCSTATE KEY above the ceiling} {
        assert_equal 0 [s mvcc_key_clock_entries]
    }

    test {MM clock bound: the AOF load refuses MVCCRESTORE above the ceiling} {
        assert_equal 0 [r exists mm:cb:aofrestore]
    }

    test {MM clock bound: the AOF load refuses MMOP above the ceiling} {
        assert_equal 0 [s mm_ops_entries]
    }

    test {MM clock bound: the AOF load refuses LISTOP above the ceiling} {
        assert_equal 0 [r llen mm:cb:list]
    }

    test {MM clock bound: the refused clocks of the AOF are counted} {
        assert_morethan_equal [mm_cb_count mvcc_bad_clocks] 3
    }
}

# An RDB with a clock above the ceiling is not valid: the load stops. DEBUG MM-CLOCK-RAISE has no ceiling, so it makes
# such an RDB, as a node with an older version could.
proc mm_cb_start_fails {dir dbfilename pattern} {
    set srv [start_server [list overrides [list dir $dir dbfilename $dbfilename active-replica yes multi-master yes save {}] keep_persistence true]]
    wait_for_condition 50 100 {
        [string match $pattern [exec cat [dict get $srv stdout]]]
    } else {
        fail "the server loaded an RDB with an MVCC clock above the ceiling"
    }
    catch {wait_for_process_exit [dict get $srv pid]}
    kill_server $srv
}

set server_path [tmpdir server.mm-clock-bound.rdb]
start_server [list tags {"repl external:skip"} overrides [list dir $server_path active-replica yes multi-master yes save {} rdbchecksum no]] {
    test {MM clock bound: an RDB with an MVCC clock above the ceiling does not load} {
        r select 9
        r debug mm-clock-raise $mm_cb_above
        r set mm:cb:rdb v
        r save
        file copy -force $server_path/dump.rdb $server_path/clock.rdb
        set fp [open $server_path/dump.rdb rb]
        set data [read $fp]
        close $fp
        set high [expr {$mm_cb_above + 1}]
        assert {[string first $high $data] >= 0}
        set fp [open $server_path/keyclock.rdb wb]
        puts -nonewline $fp [string map [list $high 1000000000000000000] $data]
        close $fp
    }
}

tags {"repl external:skip"} {
    test {MM clock bound: the load of an RDB with an MVCC clock above the ceiling stops} {
        mm_cb_start_fails $server_path clock.rdb {*The RDB is not valid: the clock '4611686018427387905' of the AUX field * is not a valid MVCC clock*}
    }

    test {MM clock bound: the load of an RDB with a key clock above the ceiling stops} {
        mm_cb_start_fails $server_path keyclock.rdb {*The RDB is not valid: the clock '4611686018427387905' of the AUX field mvcc-kc is not a valid MVCC clock*}
    }
}

foreach load {disabled swapdb} {
    start_server [list tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}] {
    start_server [list overrides [list save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-diskless-load $load]] {
        test "MM clock bound: the RDB of a peer with a clock above the ceiling does not stop the node (repl-diskless-load $load)" {
            set A [srv -1 client]
            set B [srv 0 client]
            $A debug mm-clock-raise $mm_cb_above
            $A set mm:cb:peer v
            $B set mm:cb:local v
            $B replicaof [srv -1 host] [srv -1 port]
            wait_for_log_messages 0 {"*The RDB is not valid: the clock '*' of the AUX field * is not a valid MVCC clock*"} 0 100 100
            wait_for_log_messages 0 {"*Failed to load RDB*"} 0 100 100
            set full [status $A sync_full]
            after 2000
            assert_equal $full [status $A sync_full]
            assert_equal v [$B get mm:cb:local]
            assert_equal 0 [$B exists mm:cb:peer]
            assert_equal OK [$B set mm:cb:local2 v]
            assert {[status $B mvcc_clock] <= $mm_cb_max}
        }
    }
    }
}
