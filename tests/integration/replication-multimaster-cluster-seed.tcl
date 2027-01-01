# Multi-master in cluster mode: a node that starts, or becomes a primary, while the seed of a peer cluster is down
# (multi-master-peers, mm-peers.local).
source tests/support/multimaster.tcl

proc mmcs_file {i} { return [file join [lindex [R $i CONFIG GET dir] 1] mm-peers.local] }

# The nodes of a mm-peers.local file: a list of ports, sorted.
proc mmcs_ports {path} {
    if {![file exists $path]} { return {} }
    set fp [open $path]
    set ports {}
    foreach line [split [string trim [read $fp]] "\n"] { if {[llength $line] == 6} { lappend ports [lindex $line 5] } }
    close $fp
    return [lsort -integer $ports]
}

proc mmcs_port_list {args} {
    set ports {}
    foreach i $args { lappend ports [srv -$i port] }
    return [lsort -integer $ports]
}

proc mmcs_map_ok {i} { string match "*state=ok*" [s -$i mm_cluster_peer0] }

proc mmcs_cluster_ok {args} {
    foreach i $args { if {![string match {*cluster_state:ok*} [R $i CLUSTER INFO]]} { return 0 } }
    return 1
}

# Cluster A: nodes 0 and 1, and 2 (replica of 0). Cluster B: nodes 3, 4 and 5, and 6 (replica of 3, the seed of A).
# Cluster C: node 7, not a peer of A and B.
mm_start_clusters {{2 1} {3 1} {1 0}} {tags {external:skip cluster needs:debug}} {
    test "MM cluster seed: each primary and each replica keeps the nodes of the last map" {
        foreach i {0 1 2} {R $i CONFIG SET multi-master-peers "127.0.0.1:[srv -3 port]"}
        foreach i {3 4 5 6} {R $i CONFIG SET multi-master-peers "127.0.0.1:[srv 0 port]"}
        R 7 CONFIG SET multi-master-peers ""
        for {set i 0} {$i < 8} {incr i} {
            R $i CONFIG SET multi-master-peers-map-interval 1
            R $i CONFIG REWRITE
        }
        set b [mmcs_port_list 3 4 5 6]
        foreach i {0 1 2} {
            wait_for_condition 200 100 {[mmcs_ports [mmcs_file $i]] eq $b} else {
                fail "node $i has [mmcs_ports [mmcs_file $i]], not $b"
            }
        }
        wait_for_condition 100 100 {[mmcs_ports [mmcs_file 7]] eq {}} else {fail "node 7 has nodes of a cluster that is not its peer"}
        assert_equal 0 [s -2 multi_master]
    }

    test "MM cluster seed: a node that crashed gets the map while the seed is down" {
        exec kill -9 [srv -3 pid]
        wait_for_condition 300 100 {[s -6 role] eq {master} && [mmcs_cluster_ok 4 5 6]} else {fail "no failover in cluster B"}
        exec kill -9 [srv -1 pid]
        restart_server -1 true false
        wait_for_condition 300 100 {[mmcs_cluster_ok 0 1] && [mmcs_map_ok 1]} else {fail "no map: [s -1 mm_cluster_peer0]"}
        for {set j 0} {[R 1 CLUSTER KEYSLOT k$j] < 8192} {incr j} {}
        R 1 SET k$j v
        set owner [expr {[R 1 CLUSTER KEYSLOT k$j] <= 10922 ? 4 : 5}]
        wait_for_condition 200 100 {[R $owner GET k$j] eq {v}} else {fail "the write did not go to the peer cluster"}
    }

    test "MM cluster seed: a replica without the file gets the nodes from its primary, and gets the map after a failover" {
        set path [mmcs_file 2]
        exec kill -9 [srv -2 pid]
        file delete $path [file join [file dirname $path] dump.rdb]
        restart_server -2 true false
        wait_for_condition 300 100 {[s -2 master_link_status] eq {up} && [llength [mmcs_ports $path]] >= 3} else {
            fail "the replica has no nodes: [mmcs_ports $path]"
        }
        exec kill -9 [srv 0 pid]
        wait_for_condition 100 100 {[s -2 master_link_status] eq {down}} else {fail "the primary does not stop"}
        R 2 CLUSTER FAILOVER TAKEOVER
        wait_for_condition 300 100 {[s -2 role] eq {master} && [mmcs_cluster_ok 1 2] && [mmcs_map_ok 2]} else {
            fail "the new primary has no map: [s -2 mm_cluster_peer0]"
        }
        for {set j 0} {[R 2 CLUSTER KEYSLOT n$j] > 5460} {incr j} {}
        R 2 SET n$j v
        wait_for_condition 200 100 {[R 6 GET n$j] eq {v}} else {fail "the write did not go to the peer cluster"}
    }

    test "MM cluster seed: an old address that is now a node of another cluster is refused" {
        set path [mmcs_file 1]
        set moved [R 7 CLUSTER MYID]
        exec kill -9 [srv -1 pid]
        set fp [open $path w]
        puts $fp "\"127.0.0.1\" [srv -3 port] p $moved \"127.0.0.1\" [srv -7 port]"
        puts $fp "\"127.0.0.1\" [srv -3 port] p [string repeat a 40] \"127.0.0.1\" [srv -3 port]"
        puts $fp "\"127.0.0.1\" [srv -3 port] p [string repeat b 40] \"127.0.0.1\" [srv -3 port]"
        puts $fp "not a valid line"
        close $fp
        restart_server -1 true false
        wait_for_log_messages -1 {"*the node is not in the peer cluster of the last slot map*"} 0 300 100
        after 3000
        assert_match "*state=unknown*links=0*" [s -1 mm_cluster_peer0]
        restart_server -3 true false
        wait_for_condition 300 100 {[mmcs_map_ok 1] && [mmcs_ports $path] eq $b} else {
            fail "no map from the seed: [s -1 mm_cluster_peer0], [mmcs_ports $path]"
        }
        R 1 CONFIG SET multi-master-peers ""
        wait_for_condition 100 100 {![file exists $path]} else {fail "the file stays without peer clusters"}
    }
}

# Three clusters of one node: R0, R1 and R2. R0 cannot be reached. The merges between R1 and R2 must go on, and R0 gets its
# merge when it is back.
mm_start_clusters {{1 0} {1 0} {1 0}} {tags {"repl external:skip cluster"}} {
    test "MM cluster seed: after a crash, the reachable peer cluster merges from the node while another peer cluster is down" {
        wait_for_condition 200 100 {
            [s -1 mm_repair_queue] == 0 && [s -1 mm_cluster_synced_origins] == 2 && [s -2 mm_cluster_synced_origins] == 2
        } else {
            fail "the merges of the first contact do not end"
        }
        R 1 CONFIG SET appendonly yes
        R 1 CONFIG SET appendfsync always
        waitForBgrewriteaof [srv -1 client]
        foreach i {0 1} {R $i CONFIG REWRITE}
        catch {R 0 SHUTDOWN SAVE NOW FORCE}
        R 2 CONFIG SET requirepass x
        R 2 CLIENT KILL TYPE normal SKIPME yes
        wait_for_condition 100 100 {[s -1 active_upstream_runtime_links] == 0} else {fail "a link of R1 is up"}
        R 1 SET only:r1 v
        exec kill -9 [srv -1 pid]
        R 2 CONFIG SET requirepass ""
        restart_server -1 true false
        wait_for_condition 200 100 {[R 2 GET only:r1] eq {v}} else {
            fail "R2 did not merge from R1: [R 1 INFO multimaster]"
        }
        wait_for_log_messages -1 [list "*the peer cluster 127.0.0.1:[srv 0 port] cannot be reached. It merges from this node when it is back*"] 0 200 100
        verify_no_log_message -1 "*the peer cluster 127.0.0.1:[srv -2 port] cannot be reached*" 0
        set line [lsearch -inline [split [R 1 INFO multimaster] "\r\n"] "mm_cluster_peer*:seed=127.0.0.1:[srv 0 port],*"]
        assert_match "*state=unknown*merge_waits=1*" $line
        assert_equal {2 1} [list [s -1 mm_restart_repair] [s -1 mm_cluster_claim_frozen]]
        restart_server 0 true false
        wait_for_condition 100 100 {[string match "*cluster_state:ok*" [R 0 CLUSTER INFO]]} else {fail "the cluster of R0 is down"}
        wait_for_condition 300 100 {[R 0 GET only:r1] eq {v} && [s -1 mm_restart_repair] == 0 && [s -1 mm_cluster_claim_frozen] == 0} else {
            fail "R0 did not merge from R1 when it was back: [R 1 INFO multimaster]"
        }
        assert_equal 2 [regexp -all {merge_waits=0} [R 1 INFO multimaster]]
    }

    test "MM cluster seed: a merge from a peer cluster that goes down does not stop the merge from another peer cluster" {
        R 0 DEBUG POPULATE 1000 p 100
        foreach i {0 2} {
            R $i CONFIG SET rreplay-pending-max-entries 5
            R $i CONFIG SET primaryauth wrong
            R $i CONFIG SET rdb-key-save-delay 100000
        }
        R 1 CONFIG SET requirepass x
        R 1 CLIENT KILL TYPE normal SKIPME yes
        wait_for_condition 100 100 {[s 0 active_upstream_runtime_links] == 1 && [s -2 active_upstream_runtime_links] == 1} else {
            fail "the links to R1 are up"
        }
        after 1500
        for {set i 0} {$i < 20} {incr i} {
            R 0 SET lost:r0:$i v
            R 2 SET lost:r2:$i v
        }
        foreach i {0 2} count {1 2} {
            R $i CONFIG SET primaryauth x
            wait_for_condition 200 100 {[s -1 mm_repair_queue] == $count} else {fail "R$i does not ask R1 to merge"}
        }
        R 2 CONFIG SET rdb-key-save-delay 0
        exec kill -9 [srv 0 pid]
        wait_for_condition 300 100 {[R 1 GET lost:r2:0] eq {v} && [s -1 mm_repair_queue] == 1} else {
            fail "R1 did not merge from R2: [R 1 INFO multimaster]"
        }
    }
}

# The peer cluster of the node is down since its start, so the node never read its map. A node that asks for a merge can be
# of that peer cluster: its request stays while its link is up, and goes when the link is down.
start_server {overrides {active-replica yes multi-master yes} tags {"repl external:skip"}} {
    test "MM cluster seed: a merge asked by a node in no known map goes with the link of that node" {
        set dead [find_available_port $::baseport $::portcount]
        r config set multi-master-peers 127.0.0.1:$dead
        set peer [valkey_client]
        $peer replconf capa active-replica capa rreplay-peer uuid 8888888888888888888888888888888888888888
        assert_equal OK [$peer replconf mm-repair 127.0.0.1:$dead]
        set reads [s mm_cluster_map_reads]
        wait_for_condition 100 100 {[s mm_cluster_map_reads] >= $reads + 3} else {fail "the node does not read the map"}
        assert_equal 1 [s mm_repair_queue]
        $peer close
        wait_for_condition 50 100 {[s mm_repair_queue] == 0} else {fail "the request stays without a link"}
        assert_match {*,gap=0,*} [s mm_origin_0]
    }
}
