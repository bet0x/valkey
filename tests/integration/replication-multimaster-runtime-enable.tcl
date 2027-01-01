# Multi-master on at runtime (CONFIG SET active-replica yes and multi-master yes) after a start with multi-master off.
# The node gets the origin ID and the gen of a start with multi-master on in the same dir: it reads mm-node.local, keeps
# the origin ID of the file (also when the loaded RDB is a copy of the RDB of another node), takes the next gen with a
# floor at the clock now, and mm-node.local keeps its gen line.

set rte_overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}

# The lines of mm-node.local, without valid lines of the process chain and of the key of the replication IDs, and without the
# sum of the file.
proc rte_node_file {dir} {
    set fd [open [file join $dir mm-node.local] r]
    set lines [split [string trim [read $fd]] "\n"]
    close $fd
    return [lsearch -all -inline -not -regexp $lines {^(chain [0-9]+(;[0-9]+(\.[0-9a-f]+)+)+|replid [0-9a-f]{40} [0-9]+|sum [0-9a-f]{16})$}]
}

proc rte_dir {r} {
    return [lindex [$r config get dir] 1]
}

# The count of the log lines of the server of level 0 that retire the old origin ID of mm-node.local
# (mmOriginRetireOld()): the node took a new origin ID.
proc rte_own_id_retired {} {
    return [count_log_message 0 {origin ID [0-9a-f]\{40\} (mm-node.local): the peers retire it}]
}

# Add the config lines to the config file of the server of level 0.
proc rte_config_add {lines} {
    set fd [open [srv 0 config_file] a]
    foreach l $lines { puts $fd $l }
    close $fd
}

# Restart the server of level 0 with the extra config lines: kill -9, so the files of the process are loaded.
proc rte_restart {lines} {
    rte_config_add $lines
    exec kill -9 [srv 0 pid]
    restart_server 0 true false
}

start_server [list tags {"repl external:skip"} overrides $rte_overrides] {
    test {MM runtime enable: the RDB of the node keeps its origin ID, the next gen and the gen line of mm-node.local} {
        set id [status r mm_origin_id]
        set gen [status r mm_data_gen]
        assert_morethan $gen 0
        assert_equal [list $id "gen $gen"] [rte_node_file [rte_dir r]]
        r set rte:k v
        r save
        rte_restart {{multi-master no} {active-replica no}}
        assert_equal v [r get rte:k]
        assert_equal [list $id "gen $gen"] [rte_node_file [rte_dir r]]
        r config set active-replica yes
        r config set multi-master yes
        assert_equal [expr {$gen + 1}] [status r mm_data_gen]
        assert_morethan [status r mm_data_floor] 0
        assert_equal "gen [expr {$gen + 1}]" [lindex [rte_node_file [rte_dir r]] 1]
        assert_equal $id [status r mm_origin_id]
        assert_equal [list $id "gen [expr {$gen + 1}]"] [rte_node_file [rte_dir r]]
        assert_equal 0 [status r mm_lsdb_retired]
        assert_equal 0 [rte_own_id_retired]

        # The next start with multi-master on takes the gen after the one of the runtime enable.
        rte_restart {{active-replica yes} {multi-master yes}}
        assert_equal $id [status r mm_origin_id]
        assert_equal [expr {$gen + 2}] [status r mm_data_gen]
    }

    test {MM runtime enable after CONFIG SET dir: the node keeps the origin ID of its start and retires the ID of the new dir} {
        set id [status r mm_origin_id]
        set gen [status r mm_data_gen]
        r save
        rte_restart {{multi-master no} {active-replica no}}
        set other [string repeat c 40]
        set dir2 [file join [rte_dir r] rte-dir2]
        file mkdir $dir2
        set fd [open [file join $dir2 mm-node.local] w]
        puts $fd $other
        puts $fd "gen 7"
        close $fd
        r config set dir $dir2
        r config set active-replica yes multi-master yes
        assert_equal $id [status r mm_origin_id]
        assert_equal [expr {$gen + 1}] [status r mm_data_gen]
        assert_equal [list $id "gen [expr {$gen + 1}]"] [rte_node_file $dir2]
        assert_equal 1 [count_log_message 0 "The new dir has the origin ID $other of another node"]
        assert_equal 0 [rte_own_id_retired]
    }
}

start_server [list tags {"repl external:skip"} overrides [concat $rte_overrides {appendonly yes appendfsync always}]] {
    test {MM runtime enable with AOF: the node keeps its origin ID and takes the next gen} {
        set id [status r mm_origin_id]
        set gen [status r mm_data_gen]
        r set rte:a v
        rte_restart {{multi-master no} {active-replica no}}
        assert_equal v [r get rte:a]
        r config set active-replica yes multi-master yes
        assert_equal $id [status r mm_origin_id]
        assert_equal [expr {$gen + 1}] [status r mm_data_gen]
        assert_equal [list $id "gen [expr {$gen + 1}]"] [rte_node_file [rte_dir r]]
        assert_equal 0 [rte_own_id_retired]
    }
}

# An AOF without an RDB base has the origin ID only in the mark of a clean shutdown (SIGTERM) at its end. The node starts
# with active-replica on, so only multi-master goes on at runtime.
start_server [list tags {"repl external:skip"} overrides [concat $rte_overrides {appendonly yes appendfsync always aof-use-rdb-preamble no}]] {
    test {MM runtime enable with an AOF without an RDB base: the mark of a clean shutdown keeps the origin ID} {
        set id [status r mm_origin_id]
        set gen [status r mm_data_gen]
        r set rte:m v
        rte_config_add {{multi-master no}}
        restart_server 0 true false
        assert_equal v [r get rte:m]
        assert_equal yes [lindex [r config get active-replica] 1]
        r config set multi-master yes
        assert_equal $id [status r mm_origin_id]
        assert_equal [expr {$gen + 1}] [status r mm_data_gen]
        assert_equal [list $id "gen [expr {$gen + 1}]"] [rte_node_file [rte_dir r]]
        assert_equal 0 [rte_own_id_retired]
    }
}

# Node A is rebuilt from a copy of the RDB of the live node B (dump.rdb copied into the dir of A, which keeps its
# mm-node.local). Before, A took the origin ID of B from the copied RDB (the replica start) or a new ID (the primary
# start), and retired its own ID: with the ID of B two live processes had one origin ID.
start_server [list tags {"repl external:skip"} overrides $rte_overrides] {
start_server [list overrides $rte_overrides] {
    set B [srv -1 client]
    set B_host [srv -1 host]
    set B_port [srv -1 port]

    proc rte_copy_rdb_of_b {B lines} {
        $B save
        set rdbB [file join [rte_dir $B] [lindex [$B config get dbfilename] 1]]
        set rdbA [file join [rte_dir r] [lindex [r config get dbfilename] 1]]
        rte_config_add $lines
        exec kill -9 [srv 0 pid]
        file copy -force $rdbB $rdbA
        restart_server 0 true false
    }

    test {MM runtime enable: a copied RDB of another node on a replica start does not give its origin ID} {
        set idB [status $B mm_origin_id]
        set idA [status r mm_origin_id]
        assert_not_equal $idA $idB
        $B set rte:b v
        rte_copy_rdb_of_b $B [list {multi-master no} {active-replica no} "replicaof $B_host $B_port"]
        wait_for_condition 100 100 {
            [status r master_link_status] eq {up}
        } else {
            fail "A did not sync from B"
        }
        r replicaof no one
        r config set active-replica yes
        r config set multi-master yes
        assert_not_equal $idB [status r mm_origin_id]
        assert_equal $idA [status r mm_origin_id]
        assert_equal $idA [lindex [rte_node_file [rte_dir r]] 0]
        assert_equal $idB [status $B mm_origin_id]
        assert_equal 0 [status r configured_upstreams]
        assert_equal 0 [rte_own_id_retired]
    }

    test {MM runtime enable: a copied RDB of another node on a primary start does not change the origin ID} {
        set idB [status $B mm_origin_id]
        set idA [status r mm_origin_id]
        set gen [status r mm_data_gen]
        $B set rte:c v
        rte_copy_rdb_of_b $B {{replicaof no one} {multi-master no} {active-replica no}}
        assert_equal v [r get rte:c]
        r config set active-replica yes multi-master yes
        assert_equal $idA [status r mm_origin_id]
        assert_equal [list $idA "gen [expr {$gen + 1}]"] [rte_node_file [rte_dir r]]
        assert_equal $idB [status $B mm_origin_id]
        assert_equal 0 [status r configured_upstreams]
        assert_equal 0 [rte_own_id_retired]
    }
}
}

# The one-call form with multi-master before active-replica gives the origin ID and the gen of the two-call form.
start_server [list tags {"repl external:skip"} overrides $rte_overrides] {
    test {MM runtime enable with CONFIG SET multi-master yes active-replica yes in one call: same origin ID and gen} {
        set id [status r mm_origin_id]
        set gen [status r mm_data_gen]
        r set rte:o v
        r save
        rte_restart {{multi-master no} {active-replica no}}
        assert_equal v [r get rte:o]
        assert_equal OK [r config set multi-master yes active-replica yes]
        assert_equal 1 [status r multi_master]
        assert_equal $id [status r mm_origin_id]
        assert_equal [expr {$gen + 1}] [status r mm_data_gen]
        assert_morethan [status r mm_data_floor] 0
        assert_equal [list $id "gen [expr {$gen + 1}]"] [rte_node_file [rte_dir r]]
        assert_equal 0 [status r mm_lsdb_retired]
        assert_equal 0 [rte_own_id_retired]
    }
}
