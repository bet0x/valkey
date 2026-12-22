start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-compression lz4}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-compression lz4}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-compression lz4}} {
    set nodeA [srv -2 client]
    set nodeA_host [srv -2 host]
    set nodeA_port [srv -2 port]
    set nodeB [srv -1 client]
    set nodeC [srv 0 client]
    set nodeC_host [srv 0 host]
    set nodeC_port [srv 0 port]

    test {MM compression: a full sync and the stream of the primary are compressed, and B relays the frames of A to C} {
        for {set i 0} {$i < 50} {incr i} {$nodeA set mm:lz4:before:$i [string repeat a 200]}

        $nodeB replicaof add $nodeA_host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up}
        } else {
            fail "B did not connect to A"
        }
        $nodeB replicaof add $nodeC_host $nodeC_port
        wait_for_condition 100 100 {
            [status $nodeB active_upstream_runtime_links] == 2
        } else {
            fail "B did not connect to C"
        }
        wait_for_condition 100 100 {
            [regexp {state=online.*repl_compression=lz4} [$nodeA info replication]]
        } else {
            fail "the stream of A to B is not compressed: [$nodeA info replication]"
        }

        for {set i 0} {$i < 200} {incr i} {
            $nodeA set mm:lz4:a:$i [string repeat x 200]
            $nodeB set mm:lz4:b:$i [string repeat y 200]
        }
        $nodeA hset mm:lz4:h f1 v1 f2 v2
        $nodeB hset mm:lz4:h f3 v3
        $nodeA del mm:lz4:before:0

        wait_for_condition 100 100 {
            [$nodeA dbsize] == 450 && [$nodeB dbsize] == 450 && [$nodeC dbsize] == 401
        } else {
            fail "the nodes did not converge: A=[$nodeA dbsize] B=[$nodeB dbsize] C=[$nodeC dbsize]"
        }
        wait_for_digest_match [list $nodeA $nodeB]
        assert_equal 0 [$nodeB exists mm:lz4:before:0]
        assert_equal [string repeat a 200] [$nodeB get mm:lz4:before:1]
        foreach n [list $nodeA $nodeB $nodeC] {
            assert_equal {f1 v1 f2 v2 f3 v3} [lsort -stride 2 [$n hgetall mm:lz4:h]]
            assert_equal [string repeat x 200] [$n get mm:lz4:a:199]
            assert_equal [string repeat y 200] [$n get mm:lz4:b:199]
        }
        lassign [regexp -inline {repl_compressed_bytes=([0-9]+),repl_uncompressed_bytes=([0-9]+)} [$nodeA info replication]] _ compressed uncompressed
        assert_lessthan $compressed $uncompressed
    }
}
}
}

# The raw bytes (repl_uncompressed_bytes) of the compressed stream of primary to its replica on port.
proc mm_lz4_raw_bytes {primary port} {
    if {![regexp "(?n)^slave\[0-9\]+:ip=\[^,\]*,port=$port,.*repl_compression=lz4,.*repl_uncompressed_bytes=(\[0-9\]+)" [$primary info replication] _ raw]} {
        fail "no compressed stream to the replica on port $port: [$primary info replication]"
    }
    return $raw
}

start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0 repl-compression lz4}} {
start_server {overrides {save {} repl-diskless-sync-delay 0 repl-compression lz4}} {
start_server {overrides {save {} repl-diskless-sync-delay 0 repl-compression lz4}} {
start_server {overrides {save {} repl-diskless-sync-delay 0 repl-compression lz4}} {
    set n1 [srv -3 client]
    set n1_host [srv -3 host]
    set n1_port [srv -3 port]
    set n2 [srv -2 client]
    set n2_port [srv -2 port]
    set n3 [srv -1 client]
    set n3_port [srv -1 port]
    set r1 [srv 0 client]
    set r1_port [srv 0 port]

    test {MM compression: the compressed stream of a no-forward node has mm-skip markers in place of the frames of other origins} {
        foreach n [list $n1 $n2 $n3] {
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
        }
        $n1 config set multi-master-no-forward yes
        $n1 replicaof add $n1_host $n2_port
        $n1 replicaof add $n1_host $n3_port
        $n2 replicaof add $n1_host $n1_port
        $n2 replicaof add $n1_host $n3_port
        $n3 replicaof add $n1_host $n1_port
        $n3 replicaof add $n1_host $n2_port
        $r1 replicaof $n1_host $n1_port
        wait_for_condition 200 100 {
            [s -3 active_upstream_runtime_links] == 2 &&
            [s -2 active_upstream_runtime_links] == 2 &&
            [s -1 active_upstream_runtime_links] == 2 &&
            [s -2 master_port] == $n1_port && [s -1 master_port] == $n1_port &&
            [s 0 master_link_status] eq {up} &&
            [regexp -all {state=online[^\r\n]*repl_compression=lz4} [$n1 info replication]] == 3
        } else {
            fail "the mesh and the plain replica did not connect with compressed streams of n1: [$n1 info replication]"
        }
        foreach n [list $n1 $n2 $n3] {$n set mm:nfz:probe:[$n config get port] 1}
        wait_for_condition 200 100 {
            [$n1 dbsize] == 3 && [$n2 dbsize] == 3 && [$n3 dbsize] == 3 && [$r1 dbsize] == 3
        } else {
            fail "the probe writes did not get to all nodes"
        }
        set mm_raw [mm_lz4_raw_bytes $n1 $n2_port]
        set plain_raw [mm_lz4_raw_bytes $n1 $r1_port]

        set nodes [list $n1 $n2 $n3]
        for {set i 0} {$i < 300} {incr i} {
            set n [lindex $nodes [expr {$i % 3}]]
            $n set mm:nfz:key:$i [string repeat v 100]$i
            $n hset mm:nfz:hash:[expr {$i % 7}] f$i v$i
        }

        wait_for_digest_match [list $n1 $n2 $n3] 300 100
        wait_for_condition 300 100 {
            [$r1 debug digest] eq [$n1 debug digest] &&
            [s -2 slave_repl_offset] == [s -3 master_repl_offset] &&
            [s -1 slave_repl_offset] == [s -3 master_repl_offset] &&
            [s 0 slave_repl_offset] == [s -3 master_repl_offset]
        } else {
            fail "the replicas of n1 are not at its offset with its data: n1 [s -3 master_repl_offset], n2 [s -2 slave_repl_offset], n3 [s -1 slave_repl_offset], r1 [s 0 slave_repl_offset]"
        }
        assert_morethan [status $n1 mm_nofwd_skip_frames] 0
        assert_morethan [status $n1 mm_nofwd_skip_bytes] 0
        assert_morethan [status $n1 mm_echo_skip_frames] 0
        assert_morethan [status $n2 mm_rx_skip_markers] 0
        assert_morethan [status $n3 mm_rx_skip_markers] 0
        set mm_sent [expr {[mm_lz4_raw_bytes $n1 $n2_port] - $mm_raw}]
        set plain_sent [expr {[mm_lz4_raw_bytes $n1 $r1_port] - $plain_raw}]
        assert_lessthan $mm_sent $plain_sent
    }
}
}
}
}
