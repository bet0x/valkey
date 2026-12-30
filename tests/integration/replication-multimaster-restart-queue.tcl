# A node restarts while its primary, a peer of the mesh that also has this node as upstream, is down. The node knows this
# from repl-masters.local, so a full replay queue does not reject the client writes: it drops frames, and the peer gets
# all data with a merge when it is back. A primary that does not have this node as upstream still rejects.

proc mmrq_restart {level how} {
    if {$how eq {kill}} {
        set pid [srv $level pid]
        exec kill -9 $pid
        wait_for_condition 100 100 {![process_is_alive $pid]} else {fail "the node does not stop"}
    }
    restart_server $level true false
}

proc mmrq_stop {level how} {
    set pid [srv $level pid]
    if {$how eq {kill}} {exec kill -9 $pid} else {exec kill $pid}
    wait_for_condition 100 100 {![process_is_alive $pid]} else {fail "the node does not stop"}
}

# Client writes: 30 new keys, and partial writes to a string, a hash and a sorted set. Return the first error.
proc mmrq_write {node round} {
    for {set i 0} {$i < 30} {incr i} {
        foreach cmd [list [list set $round:$i v] {incr count} {hincrby hash f 1} {zincrby zset 1 m}] {
            if {[catch {$node {*}$cmd} err]} { return $err }
        }
    }
    return {}
}

proc mmrq_values {node} {
    return [list [$node get count] [$node hget hash f] [$node zscore zset m]]
}

proc mmrq_wait_equal {nodes values keys} {
    foreach n $nodes {
        wait_for_condition 300 100 {[mmrq_values $n] eq $values && [$n dbsize] == $keys} else {
            fail "values [mmrq_values $n], not $values; [$n dbsize] keys, not $keys"
        }
    }
    wait_for_condition 100 100 {[status [lindex $nodes 0] mm_digest] eq [status [lindex $nodes 1] mm_digest]} else {
        fail "the digests are different"
    }
}

# data: the peer comes back with its data, or without its dir.
foreach {aof how data} {
    no  stop with
    no  kill with
    yes stop without
    yes kill with
    no  stop without
} {
    set overrides [list save {3600 1000000} appendonly $aof appendfsync always active-replica yes multi-master yes replica-read-only no \
                       repl-diskless-sync-delay 0 rreplay-pending-max-entries 10 mm-divergence-repair no]
    start_server [list tags {"repl external:skip"} overrides $overrides] {
    start_server [list tags {"repl external:skip"} overrides $overrides] {
        test "MM restart queue: a node that restarts ($how, appendonly $aof) while its primary is down takes writes, and the peer gets them ($data its data)" {
            set A [srv 0 client]
            set B [srv -1 client]
            set dirB [lindex [$B config get dir] 1]
            $A replicaof [srv -1 host] [srv -1 port]
            wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "no link"}
            $B replicaof [srv 0 host] [srv 0 port]
            wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $B mm_mesh_closed] == 1} else {fail "the mesh did not close"}
            assert_equal {} [mmrq_write $A r0]
            mmrq_wait_equal [list $A $B] {30 30 30} 33
            after 1100
            if {$aof eq {no}} {$A save}
            $B save

            mmrq_stop -1 stop
            mmrq_restart 0 $how
            set A [srv 0 client]
            assert_equal {} [mmrq_write $A r1]
            assert_morethan [mm_upstream_line_field $A [srv -1 host] [srv -1 port] replay_pending_dropped] 0
            mmrq_restart 0 stop
            set A [srv 0 client]
            assert_equal {} [mmrq_write $A r2]

            if {$data eq {without}} {
                foreach f [glob -nocomplain [file join $dirB *.rdb] [file join $dirB appendonlydir] [file join $dirB mm-node.local]] {
                    file delete -force $f
                }
            }
            restart_server -1 true false
            set B [srv -1 client]
            assert_equal {} [mmrq_write $B r3]
            mmrq_wait_equal [list $A $B] {120 120 120} 123
        }
    }
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {tags {"repl external:skip"} overrides {save {3600 1000000} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 rreplay-pending-max-entries 10}} {
    test "MM restart queue: a node whose primary does not have it as upstream still rejects writes after a restart" {
        set A [srv 0 client]
        $A replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else {fail "no link"}
        assert_equal {} [mmrq_write $A r0]
        after 1100
        mmrq_stop -1 stop
        mmrq_restart 0 stop
        set A [srv 0 client]
        assert_match "MMQUEUEFULL*" [mmrq_write $A r1]
    }
}
}
