# Multi-master off at the load of the data of a multi-master node: the node is a plain node. It keeps the data of the
# RDB or AOF (keys, values, TTLs, libraries) and drops all multi-master state of the file (key and element clocks,
# tombstones, list states, logs of partial writes, library clocks and deletes, upstreams and queued frames, processed
# frames, frame clock). Its INFO multimaster and its next RDB are then the same as those of a node that never ran
# multi-master.

set mmoff_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}

# INFO multimaster fields that change for each process (IDs and tokens) or that count lookups and claims to replicas:
# not state of the load.
set ::mmoff_volatile {mm_origin_id mm_stream_tag mm_origin_members mm_cover_token mm_cover_stream_claims mm_key_state_lookups mm_functions_digest}

proc mmoff_info {r} {
    set d [dict create]
    foreach line [split [$r info multimaster] "\r\n"] {
        if {$line eq {} || [string index $line 0] eq {#}} continue
        set i [string first : $line]
        set k [string range $line 0 [expr {$i - 1}]]
        if {[lsearch -exact $::mmoff_volatile $k] >= 0} continue
        dict set d $k [string range $line [expr {$i + 1}] end]
    }
    return $d
}

# The fields of info whose value is not the value of the node that never ran multi-master: {field value expected}.
proc mmoff_info_diff {info} {
    set diff {}
    dict for {k v} $info {
        if {![dict exists $::mmoff_fresh_info $k]} {
            lappend diff [list $k $v missing]
        } elseif {[dict get $::mmoff_fresh_info $k] ne $v} {
            lappend diff [list $k $v [dict get $::mmoff_fresh_info $k]]
        }
    }
    return $diff
}

# The AUX fields of an RDB file as a sorted list of "name = value", without the fields that change with each save.
proc mmoff_rdb_aux {file} {
    set aux {}
    foreach line [split [exec $::VALKEY_CHECK_RDB_BIN $file] "\n"] {
        if {![regexp {AUX FIELD (\S+) = '(.*)'$} $line _ k v]} continue
        if {$k in {ctime used-mem repl-id repl-offset}} continue
        lappend aux "$k = $v"
    }
    return [lsort $aux]
}

proc mmoff_rdb_file {r} {
    return [file join [lindex [$r config get dir] 1] [lindex [$r config get dbfilename] 1]]
}

proc mmoff_lib {name func} {
    return "#!lua name=$name\nserver.register_function{function_name='$func', callback=function(keys, args) return '$name' end, flags={'no-writes'}}"
}

# Writes that make each kind of multi-master state: key clocks with tie-breaks, a key tombstone, element clocks and
# element tombstones, TTLs, a list state, logs of partial writes (INCR, APPEND, SETRANGE, INCRBYFLOAT), a stream and
# a library delete.
proc mmoff_writes {r tag} {
    $r set $tag:s v
    $r set $tag:ttl v EX 100000
    $r set $tag:del v
    $r del $tag:del
    $r hset $tag:h f1 a f2 b f3 c
    $r hdel $tag:h f2
    $r expire $tag:h 100000
    $r sadd $tag:set a b c
    $r srem $tag:set a
    $r zadd $tag:z 1 a 2 b
    $r rpush $tag:l a b c d
    $r lpop $tag:l
    $r lpush $tag:l x
    $r lrem $tag:l 1 c
    $r incr $tag:c
    $r incrby $tag:c 5
    $r append $tag:str x
    $r append $tag:str y
    $r setrange $tag:str 0 zz
    $r incrbyfloat $tag:f 1.5
    $r xadd $tag:st * f v
    $r function load [mmoff_lib ${tag}lib ${tag}_f]
    $r function load [mmoff_lib ${tag}gone ${tag}_g]
    $r function delete ${tag}gone
}

proc mmoff_libs {r} {
    set names {}
    foreach lib [$r function list] { lappend names [dict get $lib library_name] }
    return [lsort $names]
}

# Restart node r (level 0) with the extra config lines: kill -9, so the files of the multi-master process are loaded.
proc mmoff_restart {lines} {
    set fd [open [srv 0 config_file] a]
    foreach l $lines { puts $fd $l }
    close $fd
    exec kill -9 [srv 0 pid]
    restart_server 0 true false
}

# A plain node with a replica: its INFO multimaster and the AUX fields of its RDB are the reference.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes}} {
start_server {overrides {save {}}} {
    set fresh [srv -1 client]
    r replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status r master_link_status] eq {up}
    } else {
        fail "the replica of the plain node did not sync"
    }
    $fresh set fresh v
    wait_for_ofs_sync $fresh r
    set ::mmoff_fresh_info [mmoff_info $fresh]
    assert_equal 0 [dict get $::mmoff_fresh_info mvcc_clock]
    $fresh save
    set ::mmoff_fresh_aux [mmoff_rdb_aux [mmoff_rdb_file $fresh]]
    assert_match {*repl-stream-db*} $::mmoff_fresh_aux
}
}

start_server [list tags {"repl external:skip"} overrides $mmoff_overrides] {
start_server [list overrides $mmoff_overrides] {
    set peer [srv -1 client]
    set peer_pid [srv -1 pid]

    test {MM off load: an RDB with key, element, list, log, library, upstream and queued frame state gives only the data} {
        # Two libraries with one function name on two nodes: after the first contact the older one is inactive.
        $peer function load [mmoff_lib peerlib dup_f]
        after 2
        r function load [mmoff_lib ownlib dup_f]
        r replicaof [srv -1 host] [srv -1 port]
        $peer replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status r mm_peers_connected] == 1 && [status $peer mm_peers_connected] == 1 &&
            [status r mm_functions_inactive] == 1
        } else {
            fail "the nodes did not link: [status r mm_peers_connected] [status $peer mm_peers_connected] [status r mm_functions_inactive]"
        }
        mmoff_writes r a
        # The peer goes down: the next writes wait for it in the queue of its link.
        exec kill -9 $peer_pid
        wait_for_condition 100 100 {
            [status r mm_peers_connected] == 0
        } else {
            fail "the link to the stopped peer is still up"
        }
        mmoff_writes r b
        wait_for_condition 100 100 {
            [status r upstream_runtime_replay_pending_frames] > 0
        } else {
            fail "no queued frames for the stopped peer"
        }
        assert_equal 1 [status r configured_upstreams]
        assert_morethan [status r mvcc_key_clock_entries] 0
        assert_morethan [status r mm_list_keys] 0
        assert_morethan [status r mm_ops_entries] 0
        assert_morethan [status r mm_functions_deletes] 0
        r save
        set digest [debug_digest]
        set libs [mmoff_libs r]

        mmoff_restart {{multi-master no}}
        assert_equal master [s role]
        assert_equal $digest [debug_digest]
        assert_equal $libs [mmoff_libs r]
        assert_equal {} [mmoff_info_diff [mmoff_info r]]
        # The inactive library of the file is not known: FUNCTION DELETE gives the error of a plain node.
        assert_error {*Library not found*} {r function delete peerlib}
        assert_equal 0 [r debug mm-ops-digest a:c]

        # Writes of a plain node make no state, and the next RDB is the RDB of a plain node.
        for {set i 0} {$i < 100} {incr i} {
            r lpush q:$i a
            r incr n:$i
        }
        r del q:0
        assert_equal {} [mmoff_info_diff [mmoff_info r]]
        r flushall
        r function flush
        r set fresh v
        r save
        assert_equal $::mmoff_fresh_aux [mmoff_rdb_aux [mmoff_rdb_file r]]
    } {} {needs:debug}
}
}

start_server [list tags {"repl external:skip"} overrides [concat $mmoff_overrides {appendonly yes appendfsync always aof-use-rdb-preamble yes}]] {
    test {MM off load: an AOF with a base of MM state and MMOP, LISTOP and MVCCSTATE records gives only the data} {
        mmoff_writes r a
        r bgrewriteaof
        waitForBgrewriteaof r
        # The records after the base: logs of partial writes (MMOP), list operations (LISTOP) and key state (MVCCSTATE).
        mmoff_writes r b
        r rpush a:l y z
        r lrem a:l 1 y
        r incr a:c
        r append a:str w
        set digest [debug_digest]
        set libs [mmoff_libs r]
        set incr [exec cat {*}[glob [file join [lindex [r config get dir] 1] appendonlydir *.incr.aof]]]
        foreach rec {MMOP LISTOP MVCCSTATE} { assert_match "*$rec*" $incr }

        mmoff_restart {{multi-master no}}
        assert_equal $digest [debug_digest]
        assert_equal $libs [mmoff_libs r]
        assert_equal {} [mmoff_info_diff [mmoff_info r]]
        assert_equal 0 [r debug mm-ops-digest a:c]

        # The AOF rewrite after the load removes the state from the AOF files.
        wait_for_condition 100 100 {
            [status r aof_rewrite_in_progress] == 0 && [status r aof_rewrite_scheduled] == 0 &&
            [status r aof_last_bgrewrite_status] eq {ok} && [status r aof_rewrites] >= 1
        } else {
            fail "no AOF rewrite after the load"
        }
        set dir [file join [lindex [r config get dir] 1] appendonlydir]
        foreach f [glob [file join $dir *.incr.aof]] {
            set c [exec cat $f]
            foreach rec {MMOP LISTOP MVCCSTATE} { assert_no_match "*$rec*" $c }
        }
        foreach a [mmoff_rdb_aux [glob [file join $dir *.base.rdb]]] {
            if {[regexp {^(mm-|mvcc-|repl-master|repl-runtime|rreplay-)} $a]} { assert_match {* = 0} $a }
        }

        # A restart from the new AOF files with multi-master gives no state of the old process.
        mmoff_restart {{multi-master yes}}
        assert_equal $digest [debug_digest]
        assert_equal 0 [status r mvcc_key_clock_entries]
        assert_equal 0 [status r mm_list_keys]
        assert_equal 0 [status r mm_ops_entries]
        assert_equal 0 [status r mm_functions_deletes]
    } {} {needs:debug}
}

start_server [list tags {"repl external:skip"} overrides $mmoff_overrides] {
    test {MM off load: a node without active-replica has no multimaster section after the load of an MM RDB} {
        mmoff_writes r a
        r save
        set digest [debug_digest]
        mmoff_restart {{multi-master no} {active-replica no}}
        assert_equal $digest [debug_digest]
        assert_equal {} [r info multimaster]
        r rpush newl a b
        r incr newc
        assert_equal {} [r info multimaster]
    } {} {needs:debug}
}
