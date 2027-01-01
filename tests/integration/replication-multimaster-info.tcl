# INFO multimaster of the peer links: the master_<n> lines and the pending frames; MULTIMASTER PEERS.

proc mmi_link {n port field} {
    foreach line [split [$n info multimaster] "\r\n"] {
        if {![regexp {^master_[0-9]+:(.*)$} $line -> body]} continue
        set fields [dict create]
        foreach kv [split $body ,] {
            set eq [string first = $kv]
            dict set fields [string range $kv 0 [expr {$eq - 1}]] [string range $kv [expr {$eq + 1}] end]
        }
        if {[dict get $fields port] != $port} continue
        if {[dict exists $fields $field]} {return [dict get $fields $field]}
        return {}
    }
    return {}
}

# 1 if each master_<n> line of the pairs {node port ...} shows the origin ID of its peer.
proc mmi_origins_known {pairs} {
    foreach {n port} $pairs {
        if {[mmi_link $n $port origin] in {- {}}} {return 0}
    }
    return 1
}

proc mmi_wait_keys {nodes count} {
    wait_for_condition 100 100 {
        [lsort -unique [lmap n $nodes {$n dbsize}]] eq $count
    } else {
        fail "not all nodes have $count keys: [lmap n $nodes {$n dbsize}]"
    }
}

proc mmi_peer_link {n port} {
    foreach link [dict get [$n multimaster peers] links] {
        if {[dict get $link port] == $port} {return $link}
    }
    return {}
}

proc mmi_origin_ids {n} {
    set ids {}
    foreach line [split [$n info multimaster] "\r\n"] {
        if {[regexp {^mm_origin_[0-9]+:id=([0-9a-f]+),} $line -> id]} {lappend ids $id}
    }
    return [lsort $ids]
}

proc mmi_peers_raw {host port proto} {
    set rd [valkey_deferring_client_by_addr $host $port]
    $rd hello $proto
    $rd read
    $rd readraw 1
    $rd multimaster peers
    set head [$rd read]
    set found 0
    for {set i 0} {$i < 500 && !$found} {incr i} {
        if {[$rd read] eq {port}} {set found 1}
    }
    set value [$rd read]
    $rd close
    return [list $head $found [regexp {^:[0-9]+$} $value]]
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set nodeA [srv -2 client]
    set nodeA_host [srv -2 host]
    set nodeA_port [srv -2 port]
    set nodeB [srv -1 client]
    set nodeB_host [srv -1 host]
    set nodeB_port [srv -1 port]
    set nodeC [srv 0 client]
    set nodeC_host [srv 0 host]
    set nodeC_port [srv 0 port]
    set nodes [list $nodeA $nodeB $nodeC]

    foreach n $nodes {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        # No heartbeat until the first test ends: each link knows the origin ID of its peer only from the handshake.
        $n debug mm-heartbeat-off 1
    }
    $nodeA replicaof add $nodeB_host $nodeB_port
    $nodeA replicaof add $nodeC_host $nodeC_port
    $nodeB replicaof add $nodeA_host $nodeA_port
    $nodeB replicaof add $nodeC_host $nodeC_port
    $nodeC replicaof add $nodeA_host $nodeA_port
    $nodeC replicaof add $nodeB_host $nodeB_port
    wait_for_condition 100 100 {
        [lsort -unique [lmap n $nodes {status $n master_link_status}]] eq {up} &&
        [lsort -unique [lmap n $nodes {status $n mm_peers_connected}]] eq {2} &&
        [mmi_origins_known [list $nodeA $nodeB_port $nodeA $nodeC_port $nodeB $nodeA_port $nodeB $nodeC_port $nodeC $nodeA_port $nodeC $nodeB_port]]
    } else {
        fail "the mesh did not connect"
    }

    test {MM INFO: replay_rx_frames of each link grows with the writes of its peer, on the stream link and on the peer links} {
        test_defer {foreach n $nodes {$n debug mm-heartbeat-off 0}}
        set ports [dict create $nodeA $nodeA_port $nodeB $nodeB_port $nodeC $nodeC_port]
        set before [dict create]
        foreach n $nodes {
            foreach m $nodes {
                if {$n ne $m} {dict set before $n $m [mmi_link $n [dict get $ports $m] replay_rx_frames]}
            }
        }
        foreach n $nodes {
            for {set i 0} {$i < 100} {incr i} {$n set "rx:[dict get $ports $n]:$i" v}
        }
        mmi_wait_keys $nodes 300
        foreach n $nodes {
            foreach m $nodes {
                if {$n eq $m} continue
                set rx [mmi_link $n [dict get $ports $m] replay_rx_frames]
                set grown [expr {$rx - [dict get $before $n $m]}]
                assert_morethan_equal $grown 100
            }
        }
    }

    test {MM INFO: active=1 marks only the link of the primary of the replication stream} {
        assert_equal $nodeB_port [status $nodeA master_port]
        assert_equal up [mmi_link $nodeA $nodeB_port state]
        assert_equal up [mmi_link $nodeA $nodeC_port state]
        assert_equal 1 [mmi_link $nodeA $nodeB_port active]
        assert_equal 0 [mmi_link $nodeA $nodeC_port active]
    }

    test {MM INFO: offset_unit gives the unit of the offset of each link (bytes on the stream link, clock on the peer links)} {
        for {set i 0} {$i < 50} {incr i} {$nodeA set "off:$i" v}
        set role [$nodeA role]
        assert_equal bytes [mmi_link $nodeA $nodeB_port offset_unit]
        assert_equal clock [mmi_link $nodeA $nodeC_port offset_unit]
        # The offset of the stream link is the byte offset of the stream, also just after own frames went to the peer.
        foreach entry $role {
            if {[lindex $entry 2] == $nodeB_port} {assert_lessthan [lindex $entry 4] 1000000000000}
        }
        wait_for_condition 50 100 {
            [mmi_link $nodeA $nodeB_port offset] == [status $nodeA slave_repl_offset]
        } else {
            fail "the offset of the stream link is not the byte offset: [mmi_link $nodeA $nodeB_port offset] [status $nodeA slave_repl_offset]"
        }
        assert_morethan [mmi_link $nodeA $nodeC_port offset] 1000000000000
    }

    test {MM INFO: a plain replica of a multi-master node keeps no frames for an ACK} {
        start_server {overrides {save {}}} {
            set replica [srv 0 client]
            $replica replicaof $nodeA_host $nodeA_port
            wait_for_condition 100 100 {
                [status $replica master_link_status] eq {up}
            } else {
                fail "the plain replica did not connect"
            }
            assert_equal 1 [status $replica configured_upstreams]
            for {set i 0} {$i < 100} {incr i} {$nodeA set "plain:$i" v}
            for {set i 0} {$i < 100} {incr i} {$nodeB set "plainb:$i" v}
            mmi_wait_keys [list $nodeA $nodeB $nodeC $replica] [$nodeA dbsize]
            wait_for_ofs_sync $nodeA $replica
            assert_equal disabled [status $replica mm_status]
            assert_equal 0 [status $replica mm_pending_frames]
            assert_equal 0 [mmi_link $replica $nodeA_port replay_pending_frames]
            assert_equal 0 [status $replica upstream_runtime_replay_pending_frames]
        }
    }


    test {MM PEERS: one map for each peer link with the values of INFO, in RESP2 and RESP3} {
        set ports [dict create $nodeA $nodeA_port $nodeB $nodeB_port $nodeC $nodeC_port]
        foreach proto {2 3} {
            foreach n $nodes {
                $n hello $proto
                set reply [$n multimaster peers]
                assert_equal {links origins} [dict keys $reply]
                assert_equal 2 [llength [dict get $reply links]]
                foreach m $nodes {
                    if {$n eq $m} continue
                    set port [dict get $ports $m]
                    set link [mmi_peer_link $n $port]
                    foreach field {host state active offset_unit origin replay_fullsync_required down_seconds} {
                        assert_equal [mmi_link $n $port $field] [dict get $link $field]
                    }
                    assert_equal up [dict get $link state]
                    assert_equal 0 [dict get $link sync_in_progress]
                    assert_equal 0 [dict get $link down_seconds]
                }
                set ids [lsort [lmap o [dict get $reply origins] {dict get $o id}]]
                assert_equal [mmi_origin_ids $n] $ids
                foreach o [dict get $reply origins] {
                    assert_equal 0 [dict get $o retiring]
                }
                $n hello 2
            }
        }
        foreach proto {2 3} {
            set raw [mmi_peers_raw $nodeA_host $nodeA_port $proto]
            assert_equal [expr {$proto == 2 ? {*4} : {%2}}] [lindex $raw 0]
            assert_equal {1 1} [lrange $raw 1 2]
        }
    }

    test {MM PEERS: an unknown command on a node with multi-master no, as MULTIMASTER FORGET} {
        start_server {overrides {save {}}} {
            set plain [srv 0 client]
            assert_error {ERR unknown command 'multimaster', with args beginning with: 'peers'} {$plain multimaster peers}
            assert_error {ERR unknown command 'multimaster', with args beginning with: 'forget'*} {$plain multimaster forget 0123456789012345678901234567890123456789}
        }
    }

    test {MM INFO: a down link counts last_io_seconds_ago from its last I/O and gives down_seconds} {
        assert_equal 0 [mmi_link $nodeA $nodeC_port down_seconds]
        assert_lessthan_equal [mmi_link $nodeA $nodeC_port last_io_seconds_ago] 2
        exec kill -9 [srv 0 pid]
        wait_for_condition 100 100 {
            [mmi_link $nodeA $nodeC_port state] ne {up}
        } else {
            fail "the link to the stopped node is still up"
        }
        after 3500
        assert_morethan_equal [mmi_link $nodeA $nodeC_port last_io_seconds_ago] 3
        assert_morethan_equal [mmi_link $nodeA $nodeC_port down_seconds] 3
        assert_equal 0 [mmi_link $nodeA $nodeB_port down_seconds]
    }

    test {MM PEERS: a down link shows a state other than up and down_seconds above 0, in RESP2 and RESP3} {
        foreach proto {2 3} {
            $nodeA hello $proto
            set link [mmi_peer_link $nodeA $nodeC_port]
            assert_not_equal up [dict get $link state]
            assert_equal [mmi_link $nodeA $nodeC_port state] [dict get $link state]
            assert_morethan [dict get $link down_seconds] 0
            assert_morethan_equal [dict get $link last_io_seconds_ago] 3
            assert_equal 0 [dict get [mmi_peer_link $nodeA $nodeB_port] down_seconds]
            assert_equal up [dict get [mmi_peer_link $nodeA $nodeB_port] state]
        }
        $nodeA hello 2
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set nodeA [srv -2 client]
    set nodeA_host [srv -2 host]
    set nodeA_port [srv -2 port]
    set nodeB [srv -1 client]
    set nodeB_host [srv -1 host]
    set nodeB_port [srv -1 port]
    set nodeC [srv 0 client]
    set nodeC_host [srv 0 host]
    set nodeC_port [srv 0 port]
    set nodes [list $nodeA $nodeB $nodeC]

    test {MM INFO: replay_rx_frames counts the frames of a peer link that come before this node knows the origin ID of the peer} {
        foreach n $nodes {
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
            $n config set repl-diskless-sync-delay 0
            $n debug mm-heartbeat-off 1
        }
        test_defer {foreach n $nodes {$n debug mm-heartbeat-off 0}}
        # The forward link of A to C does not get the origin ID of C (+MMORIGIN) until the writes of C are on A.
        $nodeA debug mm-origin-reply-drop $nodeC_port
        test_defer {$nodeA debug mm-origin-reply-drop 0}
        $nodeA replicaof add $nodeB_host $nodeB_port
        $nodeA replicaof add $nodeC_host $nodeC_port
        $nodeB replicaof add $nodeA_host $nodeA_port
        $nodeB replicaof add $nodeC_host $nodeC_port
        $nodeC replicaof add $nodeA_host $nodeA_port
        $nodeC replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [lsort -unique [lmap n $nodes {status $n master_link_status}]] eq {up} &&
            [lsort -unique [lmap n $nodes {status $n mm_peers_connected}]] eq {2} &&
            [mmi_origins_known [list $nodeA $nodeB_port $nodeB $nodeA_port $nodeB $nodeC_port $nodeC $nodeA_port $nodeC $nodeB_port]]
        } else {
            fail "the mesh did not connect"
        }
        assert_equal - [mmi_link $nodeA $nodeC_port origin]
        assert_equal $nodeB_port [status $nodeA master_port]
        for {set i 0} {$i < 100} {incr i} {$nodeC set "early:$i" v}
        mmi_wait_keys $nodes 100
        wait_for_condition 50 100 {
            [set rx_b [mmi_link $nodeA $nodeB_port replay_rx_frames]] == [after 300; mmi_link $nodeA $nodeB_port replay_rx_frames]
        } else {
            fail "the frames on the stream link of A do not stop"
        }
        assert_equal 0 [mmi_link $nodeA $nodeC_port replay_rx_frames]
        $nodeA debug mm-origin-reply-drop 0
        $nodeA debug mm-heartbeat-off 0
        wait_for_condition 50 100 {
            [mmi_link $nodeA $nodeC_port origin] ni {- {}}
        } else {
            fail "A did not get the origin ID of C"
        }
        # Each write of C counts one time, on the line of C only.
        set rx_c [mmi_link $nodeA $nodeC_port replay_rx_frames]
        assert_morethan_equal $rx_c 100
        assert_lessthan $rx_c 200
        assert_equal $rx_b [mmi_link $nodeA $nodeB_port replay_rx_frames]
    }
}
}
}

# The port search of the test suite: a listener on 127.0.0.1 only (a server, a proxy or the runner of another test run) has the
# port. A proxy has no second try, so it did not start with such a port.
start_server {tags {"repl external:skip"}} {
    test {MM test proxy: it does not get the ports of another proxy} {
        set first [mm_net_proxy 0]
        set ::last_port_attempted [expr {[dict get $first proxy_port] - 1}]
        set second [mm_net_proxy 0]
        foreach proxy [list $first $second] {catch {exec kill [dict get $proxy pid]}}
        set ports [concat [dict values [dict filter $first key *_port]] [dict values [dict filter $second key *_port]]]
        assert_equal 4 [llength [lsort -unique $ports]]
    }
}
