# INFO multimaster of the peer links: the master_<n> lines and the pending frames.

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

proc mmi_wait_keys {nodes count} {
    wait_for_condition 100 100 {
        [lsort -unique [lmap n $nodes {$n dbsize}]] eq $count
    } else {
        fail "not all nodes have $count keys: [lmap n $nodes {$n dbsize}]"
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

    foreach n $nodes {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
    $nodeA replicaof add $nodeB_host $nodeB_port
    $nodeA replicaof add $nodeC_host $nodeC_port
    $nodeB replicaof add $nodeA_host $nodeA_port
    $nodeB replicaof add $nodeC_host $nodeC_port
    $nodeC replicaof add $nodeA_host $nodeA_port
    $nodeC replicaof add $nodeB_host $nodeB_port
    wait_for_condition 100 100 {
        [lsort -unique [lmap n $nodes {status $n master_link_status}]] eq {up} &&
        [lsort -unique [lmap n $nodes {status $n mm_peers_connected}]] eq {2}
    } else {
        fail "the mesh did not connect"
    }

    test {MM INFO: replay_rx_frames of each link grows with the writes of its peer, on the stream link and on the peer links} {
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
}
}
}
