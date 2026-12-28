# Multi-master off (the default): the wire and the replies are the wire and the replies of upstream Valkey. Each test
# also passes on an upstream build: the RDB AUX fields, the REPLICAOF arity errors, MMNEXTID, MULTIMASTER and the
# commands of the multi-master streams as unknown commands, the multi-master REPLCONF options as unknown options, the
# targets of MULTI/EXEC, the replication handshake (no REPLCONF uuid), PSYNC at an offset that is not at a command
# boundary, and REPLICAOF does not touch the file repl-masters.local.

# The names of the AUX fields of an RDB file, in file order.
proc mmup_rdb_aux {path} {
    set fields {}
    foreach line [split [exec $::VALKEY_CHECK_RDB_BIN $path] "\n"] {
        if {[regexp {AUX FIELD ([^ ]+) = } $line -> k]} {lappend fields $k}
    }
    return $fields
}

# The reply of upstream to a command that it does not know.
proc mmup_unknown {args} {
    set name [lindex $args 0]
    set rest ""
    foreach a [lrange $args 1 end] {append rest "'$a' "}
    return [string trimright "ERR unknown command '$name', with args beginning with: $rest"]
}

proc mmup_file {path} {
    set fd [open $path r]
    fconfigure $fd -translation binary
    set data [read $fd]
    close $fd
    return $data
}

proc mmup_error {r args} {
    catch {$r {*}$args} e
    return $e
}

# A fake primary for the handshake of a replica: +PONG to PING, +OK to each REPLCONF, and it closes the connection at
# PSYNC or SYNC. It keeps each command as a list in ::mmup_hs(cmds).
proc mmup_hs_accept {sock host port} {
    fconfigure $sock -translation binary -blocking 0 -buffering none
    fileevent $sock readable [list mmup_hs_read $sock]
}

proc mmup_hs_read {sock} {
    while {[gets $sock line] >= 0} {
        set line [string trimright $line "\r"]
        switch -- [string index $line 0] {
            * {lappend ::mmup_hs(cmds) {}; continue}
            $ {continue}
        }
        set last [expr {[llength $::mmup_hs(cmds)] - 1}]
        set cmd [lindex $::mmup_hs(cmds) $last]
        lappend cmd $line
        lset ::mmup_hs(cmds) $last $cmd
        if {[llength $cmd] > 1} continue
        switch -- [string toupper $line] {
            PING {puts -nonewline $sock "+PONG\r\n"}
            REPLCONF {puts -nonewline $sock "+OK\r\n"}
            PSYNC - SYNC {set ::mmup_hs(done) 1}
        }
    }
    if {[eof $sock] || [info exists ::mmup_hs(done)]} {close $sock}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set primary [srv -1 client]
    set primary_host [srv -1 host]
    set primary_port [srv -1 port]
    set replica [srv 0 client]
    $replica replicaof $primary_host $primary_port
    wait_for_condition 100 100 {[status $replica master_link_status] eq {up}} else {
        fail "the replica did not connect"
    }

    test {MM off upstream: the AUX fields of an RDB, of a full sync and of an AOF base are the fields of upstream} {
        $primary set s 1
        $primary hset h f v
        $primary rpush l a b
        $primary set e v px 100000
        wait_for_ofs_sync $primary $replica
        set want {valkey-ver redis-bits ctime used-mem repl-stream-db repl-id repl-offset aof-base}
        $primary save
        assert_equal $want [mmup_rdb_aux [file join [lindex [$primary config get dir] 1] dump.rdb]]
        assert_equal $want [mmup_rdb_aux [file join [lindex [$replica config get dir] 1] dump.rdb]]
        $replica save
        assert_equal $want [mmup_rdb_aux [file join [lindex [$replica config get dir] 1] dump.rdb]]
        $primary config set appendonly yes
        waitForBgrewriteaof $primary
        assert_equal $want [mmup_rdb_aux [get_base_aof_path $primary]]
        $primary config set appendonly no
    }

    test {MM off upstream: PSYNC at an offset inside a command continues, as upstream} {
        set off [status $primary master_repl_offset]
        $primary set k v
        wait_for_ofs_sync $primary $replica
        set replid [status $primary master_replid]
        set s [socket $primary_host $primary_port]
        fconfigure $s -translation binary
        puts -nonewline $s "PSYNC $replid [expr {$off + 3}]\r\n"
        flush $s
        set line [string trimright [gets $s] "\r"]
        close $s
        assert_match {+CONTINUE*} $line
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
    test {MM off upstream: REPLICAOF with a wrong number of arguments gives the arity error of upstream} {
        set want "ERR wrong number of arguments for 'replicaof' command"
        assert_equal $want [mmup_error r replicaof 127.0.0.1]
        assert_equal $want [mmup_error r replicaof add 127.0.0.1 1]
        assert_equal $want [mmup_error r replicaof remove 127.0.0.1 1]
        assert_equal $want [mmup_error r replicaof a b c d]
        r multi
        assert_equal $want [mmup_error r replicaof add 127.0.0.1 1]
        assert_match {EXECABORT*} [mmup_error r exec]
        assert_equal master [s role]
    }

    test {MM off upstream: MMNEXTID and MULTIMASTER are unknown commands and change no data} {
        r flushall
        assert_equal [mmup_unknown mmnextid ids] [mmup_error r mmnextid ids]
        assert_equal [mmup_unknown mmnextid] [mmup_error r mmnextid]
        assert_equal [mmup_unknown mmnextid a b] [mmup_error r mmnextid a b]
        foreach args {{help} {peers} {myid} {add 127.0.0.1 1} {remove 127.0.0.1 1} {forget 0123456789012345678901234567890123456789} {} {nosuch}} {
            assert_equal [mmup_unknown multimaster {*}$args] [mmup_error r multimaster {*}$args]
        }
        r multi
        assert_equal [mmup_unknown mmnextid ids] [mmup_error r mmnextid ids]
        assert_match {EXECABORT*} [mmup_error r exec]
        set script_err [mmup_error r eval {return server.call('mmnextid', 'ids')} 0]
        set other_err [mmup_error r eval {return server.call('mmnextidx', 'ids')} 0]
        assert_equal [string map {mmnextidx mmnextid} $other_err] $script_err
        assert_equal 0 [r dbsize]
    }

    test {MM off upstream: the primary refuses REPLCONF uuid as an unknown option} {
        assert_equal {ERR Unrecognized REPLCONF option: uuid} [mmup_error r replconf uuid [string repeat ab 20]]
    }

    test {MM off upstream: each multi-master REPLCONF option is an unknown option, also after a multi-master capa} {
        set opts {mm-ask-reason mm-boot mm-clock mm-cover mm-data-clock mm-data-from mm-data-tag mm-data-tags mm-digest
                  mm-echo-skip mm-epoch mm-first-contact mm-from mm-gc mm-hold mm-links mm-merge mm-merge-cover mm-merged
                  mm-mesh mm-moved mm-origin mm-owner-proxy mm-relay-clock mm-relay-data mm-relay-gc mm-relay-records
                  mm-repair mm-repair-request mm-restart mm-restart-token mm-skip mm-unlink mm-unlink-peer mm-waiting
                  mm-wallclock mm-writer}
        set peer [valkey_client]
        foreach capa {rreplay-peer mm-ack mm-hold-id mm-hold-stall mm-ref mm-ref-via mm-getack mm-restart mm-kc} {
            assert_equal OK [$peer replconf capa $capa]
        }
        foreach opt $opts {
            foreach c [list r $peer] {
                assert_equal "ERR Unrecognized REPLCONF option: $opt" [mmup_error $c replconf $opt 1]
                assert_equal "ERR Unrecognized REPLCONF option: $opt" [mmup_error $c replconf $opt 1 2 3]
            }
        }
        $peer close
    }

    test {MM off upstream: the commands of the multi-master streams are unknown commands and change no data} {
        r flushall
        set cmds {
            {rreplay} {rreplay a b c d} {mvccstate} {mvccstate rules 1} {mvccrestore} {mvccrestore k 0 x 100}
            {mvccxadd} {mvccxadd k 1-1 f v} {mmop} {mmop k 1 o set v} {mmfold} {mmfold k 1 ~a} {listop} {listop k x}
            {mmexpired} {mmexpired k 1} {mmpublish} {mmpublish ch msg}
        }
        foreach cmd $cmds {
            assert_equal [mmup_unknown {*}$cmd] [mmup_error r {*}$cmd]
        }
        r multi
        assert_equal [mmup_unknown mvccstate rules 1] [mmup_error r mvccstate rules 1]
        assert_match {EXECABORT*} [mmup_error r exec]
        set script_err [mmup_error r eval {return server.call('rreplay', 'a', 'b', 'c', 'd')} 0]
        set other_err [mmup_error r eval {return server.call('rreplayx', 'a', 'b', 'c', 'd')} 0]
        assert_equal [string map {rreplayx rreplay} $other_err] $script_err
        assert_equal 0 [r dbsize]
    }

    test {MM off upstream: the replica sends no REPLCONF uuid in its handshake} {
        set port [find_available_port $::baseport $::portcount]
        array unset ::mmup_hs
        set ::mmup_hs(cmds) {}
        set srv [socket -server mmup_hs_accept $port]
        r replicaof 127.0.0.1 $port
        wait_for_condition 100 100 {[update; info exists ::mmup_hs(done)]} else {
            fail "the replica did not send PSYNC: $::mmup_hs(cmds)"
        }
        r replicaof no one
        close $srv
        set names {}
        foreach cmd $::mmup_hs(cmds) {
            set name [string toupper [lindex $cmd 0]]
            if {$name eq {REPLCONF}} {append name " " [string tolower [lindex $cmd 1]]}
            lappend names $name
        }
        assert_equal {PING {REPLCONF listening-port} {REPLCONF capa} {REPLCONF version} PSYNC} $names
    }

    test {MM off upstream: REPLICAOF does not remove the file repl-masters.local} {
        set path [file join [lindex [r config get dir] 1] repl-masters.local]
        set fd [open $path w]
        puts $fd "127.0.0.1|1"
        close $fd
        r replicaof 127.0.0.1 1
        r replicaof no one
        assert_equal 1 [file exists $path]
        assert_equal "127.0.0.1|1\n" [mmup_file $path]
        file delete $path
    }
}

start_server {tags {"repl external:skip"} overrides {save {} appendonly yes}} {
    test {MM off upstream: the replication stream of a primary has only the writes, no REPLCONF mm-cover} {
        set repl [attach_to_replication_stream]
        r set k1 v
        after 1200
        r set k2 v
        after 1200
        r set k3 v
        assert_replication_stream $repl {
            {select *}
            {set k1 v}
            {set k2 v}
            {set k3 v}
        }
        close_replication_stream $repl
    }

    test {MM off upstream: a transaction of AOF-only writes sends MULTI and EXEC to the replicas} {
        set repl [attach_to_replication_stream]
        r eval {server.set_repl(server.REPL_AOF); server.call('set', 'a', '1'); server.call('set', 'b', '2')} 0
        r set marker 1
        assert_replication_stream $repl {
            {multi}
            {exec}
            {select *}
            {set marker 1}
        }
        close_replication_stream $repl
    }

    test {MM off upstream: a transaction of replica-only writes writes MULTI and EXEC to the AOF} {
        r eval {server.set_repl(server.REPL_REPLICA); server.call('set', 'c', '1'); server.call('set', 'd', '2')} 0
        r set marker2 1
        wait_for_condition 50 100 {[string match "*marker2*" [mmup_file [get_last_incr_aof_path r]]]} else {
            fail "the AOF has no marker2"
        }
        set aof [mmup_file [get_last_incr_aof_path r]]
        set tail [string range $aof [string first "marker\r\n" $aof] end]
        assert_equal "marker\r\n\$1\r\n1\r\n*1\r\n\$5\r\nMULTI\r\n*1\r\n\$4\r\nEXEC\r\n*3\r\n\$3\r\nset\r\n\$7\r\nmarker2\r\n\$1\r\n1\r\n" $tail
    }
}
