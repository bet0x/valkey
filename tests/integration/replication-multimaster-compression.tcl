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
