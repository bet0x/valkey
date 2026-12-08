start_server {tags {"repl external:skip"}} {
start_server {overrides {save {}}} {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set nodeB_host [srv 0 host]
    set nodeB_port [srv 0 port]

    proc mm_payload {r value} {
        $r set mm:merge:tmp $value
        set payload [$r dump mm:merge:tmp]
        $r del mm:merge:tmp
        return $payload
    }

    foreach load {disabled swapdb} {
        test "MM full sync merges the local data with LWW (repl-diskless-load $load)" {
            foreach n [list $nodeA $nodeB] {
                $n replicaof no one
                $n flushall
                $n config set active-replica yes
                $n config set multi-master yes
                $n config set mvcc-tombstone-max-age 0
                $n config set replica-read-only no
                $n config set repl-diskless-sync-delay 0
            }
            $nodeA config set repl-diskless-load $load

            for {set i 1} {$i <= 50} {incr i} {
                $nodeA set "mm:merge:a:$i" "a$i"
                $nodeB set "mm:merge:b:$i" "b$i"
            }

            set base [expr {[clock microseconds] + 1000000}]
            set va [mm_payload $nodeA va]
            set vb [mm_payload $nodeB vb]
            $nodeA mvccrestore mm:merge:k1 0 $va [expr {$base + 100}] replace
            $nodeB mvccrestore mm:merge:k1 0 $vb [expr {$base + 200}] replace
            $nodeA mvccrestore mm:merge:k2 0 $va [expr {$base + 300}] replace
            $nodeB mvccrestore mm:merge:k2 0 $vb [expr {$base + 200}] replace
            $nodeA mvccrestore mm:merge:tomb_local 0 $va [expr {$base + 500}] replace
            $nodeA del mm:merge:tomb_local
            $nodeB mvccrestore mm:merge:tomb_local 0 $vb [expr {$base + 200}] replace
            $nodeA mvccrestore mm:merge:tomb_remote 0 $va [expr {$base + 100}] replace
            $nodeB mvccrestore mm:merge:tomb_remote 0 $vb [expr {$base + 600}] replace
            $nodeB del mm:merge:tomb_remote
            $nodeB mvccrestore mm:merge:only_b 0 $vb [expr {$base + 50}] replace

            set clock_before [status $nodeA mvcc_clock]
            set full_before [status $nodeB sync_full]
            $nodeB debug change-repl-id
            $nodeA replicaof $nodeB_host $nodeB_port
            wait_for_condition 100 100 {
                [status $nodeA master_link_status] eq {up}
            } else {
                fail "nodeA did not sync from nodeB"
            }
            assert_morethan [status $nodeB sync_full] $full_before

            for {set i 1} {$i <= 50} {incr i} {
                assert_equal "a$i" [$nodeA get "mm:merge:a:$i"]
                assert_equal "b$i" [$nodeA get "mm:merge:b:$i"]
            }
            assert_equal {vb} [$nodeA get mm:merge:k1]
            assert_equal {va} [$nodeA get mm:merge:k2]
            assert_equal 0 [$nodeA exists mm:merge:tomb_local]
            assert_equal 0 [$nodeA exists mm:merge:tomb_remote]
            assert_equal {vb} [$nodeA get mm:merge:only_b]
            assert_equal 103 [$nodeA dbsize]
            assert_morethan_equal [status $nodeA mvcc_clock] $clock_before
            assert_morethan_equal [status $nodeA mvcc_clock] [expr {$base + 600}]
            assert_equal 54 [$nodeB dbsize]
        }
    }

    test {MM full sync merge: a second full sync does not change the merged data} {
        set digest [$nodeA debug digest]
        $nodeA replicaof no one
        $nodeB debug change-repl-id
        $nodeA replicaof $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not sync from nodeB again"
        }
        assert_equal $digest [$nodeA debug digest]
        $nodeA replicaof no one
    }
}
}
