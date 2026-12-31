# Multi-master between a cluster and a standalone node with replicas: a cluster node that starts, or becomes a primary, while
# the standalone node of its multi-master-peers is down. It uses only a node that took over from the last known standalone
# node (lineage), not each node that answers at an old address.
source tests/support/multimaster.tcl

proc mmss_file {i} { return [file join [lindex [R $i CONFIG GET dir] 1] mm-peers.local] }

# Return 1 if mm-peers.local of the node i has the address of each node of args.
proc mmss_has_ports {i args} {
    if {![file exists [mmss_file $i]]} { return 0 }
    set data [read_file [mmss_file $i]]
    foreach n $args { if {![string match "* [srv -$n port]\n*" $data]} { return 0 } }
    return 1
}

# Return 1 if the node i of the cluster has the standalone node sa as its peer, with a link that is up.
proc mmss_uses {i sa} {
    set info [R $i INFO multimaster]
    return [expr {[string match "*mm_cluster_peer0:*state=ok,*node=127.0.0.1:[srv -$sa port],*" $info] &&
                  [string match "*host=127.0.0.1,port=[srv -$sa port],state=up*" $info]}]
}

proc mmss_wait_uses {i sa} {
    wait_for_condition 300 100 {[mmss_uses $i $sa]} else {
        fail "node $i does not use the standalone node $sa: [s -$i mm_cluster_peer0]"
    }
}

# A write on each side goes to the other side.
proc mmss_check_writes {i sa name} {
    for {set j 0} {![mmss_owns $i $name$j]} {incr j} {}
    R $i SET $name$j c
    wait_for_condition 200 100 {[R $sa GET $name$j] eq {c}} else {fail "the write of node $i did not reach node $sa"}
    R $sa SET $name$j s
    wait_for_condition 200 100 {[R $i GET $name$j] eq {s}} else {fail "the write of node $sa did not reach node $i"}
}

# Start the node i again at its address, without the files of its dir (a container without a volume).
proc mmss_replace {i} {
    set dir [lindex [R $i CONFIG GET dir] 1]
    set id [R $i MULTIMASTER MYID]
    mmss_kill $i
    foreach f {dump.rdb mm-node.local mm-peers.local} {file delete [file join $dir $f]}
    restart_server -$i true false
    assert {[R $i MULTIMASTER MYID] ne $id}
    assert_equal {} [R $i KEYS *]
}

proc mmss_owns {i key} {
    set slot [R $i CLUSTER KEYSLOT $key]
    foreach r [R $i CLUSTER SLOTS] {
        if {$slot >= [lindex $r 0] && $slot <= [lindex $r 1]} { return [expr {[lindex $r 2 1] == [srv -$i port]}] }
    }
    return 0
}

proc mmss_start {i} {
    restart_server -$i true false
    wait_for_condition 300 100 {[string match {*cluster_state:ok*} [R $i CLUSTER INFO]]} else {fail "the cluster is down"}
}

proc mmss_kill {i} {
    exec kill -9 [srv -$i pid]
    wait_for_condition 100 100 {![process_is_alive [srv -$i pid]]} else {fail "node $i does not stop"}
}

proc mmss_follow {i primary} {
    R $i REPLICAOF 127.0.0.1 [srv -$primary port]
    wait_for_condition 100 100 {[s -$i master_link_status] eq {up}} else {fail "node $i did not sync with node $primary"}
    R $i CONFIG REWRITE
}

# The commands of a failover by Sentinel on the replica.
proc mmss_promote {i} {
    R $i REPLICAOF NO ONE
    R $i CONFIG REWRITE
}

# The lineage without the count of failovers.
proc mmss_lineage {i} {
    catch {R $i MULTIMASTER MYID LINEAGE} list
    regsub {,#\d+} $list {} list
    return $list
}

# Cluster: nodes 0 and 1, and 2 (replica of 0). Node 3: the standalone node (the seed of the cluster). Nodes 4 and 5: its
# replicas. Node 6: a standalone node that is not related to them.
set mmss_old_singledb $::singledb
set ::singledb 1
set mmss_options {tags {"repl external:skip cluster"} overrides {active-replica yes multi-master yes repl-diskless-sync-delay 0 multi-master-peers 127.0.0.1:1}}
start_server $mmss_options {
start_server $mmss_options {
start_server $mmss_options {
    mm_start_cluster_standalone 2 1 {tags {"repl external:skip cluster"}} {
        test "MM standalone seed: each node of the cluster keeps the addresses of the standalone node and its replicas" {
            foreach i {4 5} {mmss_follow $i 3}
            foreach i {4 5 6} {R $i CONFIG SET multi-master-peers "127.0.0.1:[srv 0 port]"}
            for {set i 0} {$i < 7} {incr i} {
                R $i CONFIG SET multi-master-peers-map-interval 1
                R $i CONFIG REWRITE
            }
            foreach i {0 1 2} {
                wait_for_condition 200 100 {
                    [mmss_has_ports $i 3 4 5]
                } else {
                    fail "node $i does not have the addresses"
                }
            }
            assert_equal [R 3 MULTIMASTER MYID] [mmss_lineage 3]
            assert_equal [R 3 MULTIMASTER MYID] [s -4 mm_lineage]
        }

        test "MM standalone seed: a node that starts uses the promoted replica, not the old primary that came back" {
            set id3 [R 3 MULTIMASTER MYID]
            mmss_kill 1
            mmss_promote 4
            assert_equal 1 [s -3 multi_master]
            mmss_start 1
            mmss_wait_uses 1 4
            mmss_follow 5 4
            mmss_check_writes 1 4 a
            assert_equal "[R 4 MULTIMASTER MYID],$id3" [mmss_lineage 4]
        }

        test "MM standalone seed: a cluster replica that becomes a primary while the old primary is down uses the promoted replica" {
            R 3 SAVE
            mmss_kill 3
            mmss_kill 0
            R 2 CLUSTER FAILOVER TAKEOVER
            mmss_wait_uses 2 4
            mmss_check_writes 2 4 b
        }

        test "MM standalone seed: a second failover while a cluster node is down" {
            set id4 [R 4 MULTIMASTER MYID]
            mmss_kill 1
            mmss_kill 4
            mmss_promote 5
            mmss_start 1
            mmss_wait_uses 1 5
            mmss_check_writes 1 5 c
            assert_equal "[R 5 MULTIMASTER MYID],$id4,$id3" [mmss_lineage 5]
        }

        test "MM standalone seed: the proof stays after a restart of the promoted replica" {
            mmss_kill 5
            restart_server -5 true false
            mmss_wait_uses 1 5
            assert_match "*,$id4,$id3*" [mmss_lineage 5]
        }

        test "MM standalone seed: a stale old primary at the seed address is refused, until it is a replica that takes over" {
            mmss_kill 1
            mmss_kill 5
            restart_server -3 true false
            assert_equal 1 [s -3 multi_master]
            assert_equal $id3 [R 3 MULTIMASTER MYID]
            mmss_start 1
            wait_for_log_messages -1 {"*the last known standalone node took over from it*"} 0 300 100
            after 3000
            assert_match "*state=unknown*links=0*" [s -1 mm_cluster_peer0]
            set dir [lindex [R 3 CONFIG GET dir] 1]
            mmss_kill 3
            file delete [file join $dir dump.rdb]
            foreach n {1 2} {
                if {$n == 2} {mmss_kill 3}
                restart_server -3 true false
                assert_match "[R 3 MULTIMASTER MYID]-*$id3" [mmss_lineage 3]
                after 3000
                assert_match "*state=unknown*links=0*" [s -1 mm_cluster_peer0]
            }
            restart_server -5 true false
            mmss_wait_uses 1 5
            mmss_follow 3 5
            mmss_kill 5
            mmss_promote 3
            mmss_wait_uses 1 3
            mmss_check_writes 1 3 d
        }

        test "MM standalone seed: a node that is not related, at an old address, is refused" {
            assert_equal 1 [s -6 multi_master]
            set path [mmss_file 1]
            mmss_kill 1
            mmss_kill 3
            set data [read_file $path]
            set fp [open $path w]
            puts -nonewline $fp [string map [list "\"127.0.0.1\" [srv -4 port]\n" "\"127.0.0.1\" [srv -6 port]\n"] $data]
            close $fp
            assert_match "*[srv -6 port]*" [read_file $path]
            mmss_start 1
            wait_for_log_messages -1 {"*the node did not take over from the last known standalone node*"} 0 300 100
            after 3000
            assert_match "*state=unknown*links=0*" [s -1 mm_cluster_peer0]
            restart_server -3 true false
            mmss_wait_uses 1 3
        }

        test "MM standalone seed: a node that is not related, at the seed address, is refused until the peer is added again" {
            set dir [lindex [R 3 CONFIG GET dir] 1]
            set id [R 3 MULTIMASTER MYID]
            mmss_kill 1
            mmss_kill 3
            file delete [file join $dir dump.rdb] [file join $dir mm-node.local]
            restart_server -3 true false
            assert {[R 3 MULTIMASTER MYID] ne $id}
            assert_equal [R 3 MULTIMASTER MYID] [mmss_lineage 3]
            mmss_start 1
            wait_for_log_messages -1 {"*from 127.0.0.1:*the node did not take over from the last known standalone node*"} 0 300 100
            after 3000
            assert_match "*state=unknown*links=0*" [s -1 mm_cluster_peer0]
            R 1 CONFIG SET multi-master-peers ""
            R 1 CONFIG SET multi-master-peers "127.0.0.1:[srv -3 port]"
            mmss_wait_uses 1 3
            mmss_check_writes 1 3 e
        }
    }
}
}
}

# Cluster: nodes 0 and 1. Node 2: the standalone node, first without a replica. Node 3: its replica later.
start_server $mmss_options {
    mm_start_cluster_standalone 2 0 {tags {"repl external:skip cluster"}} {
        test "MM standalone seed: a node without replicas that starts without its dir is used again" {
            R 3 CONFIG SET multi-master-peers "127.0.0.1:[srv 0 port]"
            foreach i {0 1 2 3} {
                R $i CONFIG SET multi-master-peers-map-interval 1
                R $i CONFIG REWRITE
            }
            foreach i {0 1} {
                wait_for_condition 200 100 {[mmss_has_ports $i 2]} else {fail "node $i does not have the address"}
                assert_match "* o *" [read_file [mmss_file $i]]
                for {set j 0} {![mmss_owns $i old$i$j]} {incr j} {}
                R $i SET old$i$j c
                set old($i) old$i$j
            }
            R 1 SAVE
            mmss_kill 1
            mmss_replace 2
            mmss_wait_uses 0 2
            mmss_start 1
            mmss_wait_uses 1 2
            foreach i {0 1} {
                wait_for_condition 200 100 {[R 2 GET $old($i)] eq {c}} else {fail "the data of node $i did not reach the standalone node"}
                mmss_check_writes $i 2 f$i
            }
        }

        test "MM standalone seed: a node that had a replica and starts without its dir is refused" {
            mmss_follow 3 2
            foreach i {0 1} {
                wait_for_condition 200 100 {[mmss_has_ports $i 2 3]} else {fail "node $i does not have the addresses"}
            }
            mmss_kill 3
            foreach i {0 1} {
                wait_for_condition 200 100 {[string match "*replicas=0*" [s -$i mm_cluster_peer0]]} else {fail "node $i has a replica"}
            }
            after 2000
            mmss_kill 1
            mmss_replace 2
            mmss_start 1
            foreach i {0 1} {
                wait_for_log_messages -$i {"*from 127.0.0.1:*the node did not take over from the last known standalone node*"} 0 300 100
            }
            for {set k 0} {$k < 40} {incr k} {
                foreach i {0 1} {assert_no_match "*host=127.0.0.1,port=[srv -2 port],state=up*" [R $i INFO multimaster]}
                after 100
            }
            foreach i {0 1} {
                R $i CONFIG SET multi-master-peers ""
                R $i CONFIG SET multi-master-peers "127.0.0.1:[srv -2 port]"
                mmss_wait_uses $i 2
                mmss_check_writes $i 2 g$i
            }
        }
    }
}

# Cluster: nodes 0 and 1. Nodes 2 and 3: the standalone node and its replica, which change roles more than once. Node 3 keeps
# its origin ID when it starts without its data.
set options {tags {"repl external:skip cluster"} overrides {active-replica yes multi-master yes repl-diskless-sync-delay 0 multi-master-peers 127.0.0.1:1 multi-master-origin-id abababababababababababababababababababab}}
start_server $options {
    mm_start_cluster_standalone 2 0 {tags {"repl external:skip cluster"}} {
        test "MM standalone seed: after a failover and the way back, a node that starts does not use the stale node" {
            R 3 CONFIG SET multi-master-peers "127.0.0.1:[srv 0 port]"
            foreach i {0 1 2 3} {
                R $i CONFIG SET multi-master-peers-map-interval 1
                R $i CONFIG REWRITE
            }
            mmss_follow 3 2
            foreach i {0 1} {wait_for_condition 200 100 {[mmss_has_ports $i 2 3]} else {fail "node $i does not have the addresses"}}
            R 2 SAVE
            mmss_kill 2
            mmss_promote 3
            mmss_wait_uses 0 3
            restart_server -2 true false
            mmss_follow 2 3
            R 3 SAVE
            mmss_kill 3
            mmss_promote 2
            foreach i {0 1} {mmss_wait_uses $i 2}
            mmss_kill 1
            restart_server -3 true false
            mmss_start 1
            mmss_wait_uses 1 2
            after 5000
            assert_equal {1 1} [list [mmss_uses 0 2] [mmss_uses 1 2]]
            mmss_check_writes 1 2 h
            assert_equal {2 1} [list [s -2 mm_lineage_failovers] [s -3 mm_lineage_failovers]]
        }

        test "MM standalone seed: a node that starts while the promoted replica is down uses it when it is back" {
            mmss_follow 3 2
            wait_for_condition 200 100 {[mmss_has_ports 1 2 3]} else {fail "node 1 does not have the addresses"}
            R 2 SAVE
            mmss_kill 1
            mmss_kill 2
            mmss_promote 3
            mmss_wait_uses 0 3
            R 3 SAVE
            mmss_kill 3
            restart_server -2 true false
            mmss_start 1
            mmss_wait_uses 1 2
            after 5000
            restart_server -3 true false
            mmss_wait_uses 1 3
            mmss_check_writes 1 3 i
        }

        test "MM standalone seed: a replica that keeps its origin ID and starts without its data is no successor" {
            mmss_follow 2 3
            R 3 SAVE
            mmss_kill 3
            mmss_promote 2
            foreach i {0 1} {mmss_wait_uses $i 2}
            restart_server -3 true false
            mmss_follow 3 2
            foreach i {0 1} {wait_for_condition 200 100 {[mmss_has_ports $i 2 3]} else {fail "node $i does not have the addresses"}}
            R 2 SAVE
            set dir [lindex [R 3 CONFIG GET dir] 1]
            mmss_kill 2
            mmss_kill 3
            file delete [file join $dir dump.rdb]
            restart_server -3 true false
            mmss_promote 3
            assert_equal [string repeat ab 20] [mmss_lineage 3]
            for {set k 0} {$k < 80} {incr k} {
                assert_equal {0 0} [list [mmss_uses 0 3] [mmss_uses 1 3]]
                after 100
            }
            restart_server -2 true false
            foreach i {0 1} {mmss_wait_uses $i 2}
        }
    }
}
set ::singledb $mmss_old_singledb

# Two standalone nodes without a cluster: each failover replaces the old primary by a node without a dir.
start_server $mmss_options {
start_server $mmss_options {
    test "MM standalone seed: a replica syncs with a primary that has a long lineage" {
        foreach level {0 -1} {
            set dirs($level) [lindex [[srv $level client] CONFIG GET dir] 1]
            [srv $level client] CONFIG REWRITE
        }
        set old 0
        set new -1
        for {set k 1} {$k <= 18} {incr k} {
            [srv $new client] REPLICAOF [srv $old host] [srv $old port]
            wait_for_condition 100 100 {[s $new master_link_status] eq {up}} else {fail "no sync at failover $k: [s $old mm_lineage]"}
            exec kill -9 [srv $old pid]
            wait_for_condition 100 100 {![process_is_alive [srv $old pid]]} else {fail "the node does not stop"}
            [srv $new client] REPLICAOF NO ONE
            foreach f {dump.rdb mm-node.local} {file delete [file join $dirs($old) $f]}
            restart_server $old true false
            lassign [list $old $new] new old
        }
        assert_equal 18 [s $old mm_lineage_failovers]
        assert_equal 16 [llength [split [s $old mm_lineage] ,]]
        # A replica of an older version reads at most 255 bytes.
        set all [[srv $old client] REPLCONF mm-lineage all]
        set short [[srv $old client] REPLCONF mm-lineage ?]
        assert_equal {6 1} [list [llength [split $short ,]] [expr {[string length "+$short"] < 255}]]
        assert_match "MMLINEAGE [s $old mm_lineage],#18" $all
    }
}
}
