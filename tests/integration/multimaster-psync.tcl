start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
        set a [srv -1 client]
        set ah [srv -1 host]
        set ap [srv -1 port]
        set b [srv 0 client]
        set bh [srv 0 host]
        set bp [srv 0 port]

        test {2-node active-active heals after restart and psync} {
            $b replicaof add $ah $ap
            wait_for_condition 100 100 {
                [s 0 master_link_status] eq {up}
            } else {
                fail "replica link was not established"
            }

            $a select 7
            $b select 7
            $a set x 1
            wait_for_condition 100 100 {
                [$b get x] eq {1}
            } else {
                fail "x did not replicate before restart"
            }

            restart_server 0 true false
            set b [srv 0 client]
            $b config set active-replica yes
            $b config set multi-master yes
            $b config set replica-read-only no
            $b select 7

            $a set y 2
            $b replicaof add $ah $ap
            wait_for_condition 100 100 {
                [s 0 master_link_status] eq {up} &&
                [$b get x] eq {1} &&
                [$b get y] eq {2}
            } else {
                fail "replica did not recover expected dataset after restart"
            }
            wait_for_digest_match [list $a $b]
        }
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
        set a [srv -1 client]
        set ah [srv -1 host]
        set ap [srv -1 port]
        set b [srv 0 client]
        set bh [srv 0 host]
        set bp [srv 0 port]

        test {MM restart: a peer that has all of the stream of a restarted node continues it with a PSYNC} {
            $b replicaof add $ah $ap
            $a replicaof add $bh $bp
            wait_for_condition 100 100 {
                [s -1 master_link_status] eq {up} && [s 0 master_link_status] eq {up}
            } else {
                fail "the links did not come up"
            }
            for {set i 0} {$i < 100} {incr i} {
                $a set a:$i v
                $b set b:$i v
            }
            wait_for_condition 100 100 {
                [status $a slave_repl_offset] == [status $b master_repl_offset]
            } else {
                fail "A did not get all of the stream of B"
            }
            set b_offset [status $b master_repl_offset]
            set b_replid [status $b master_replid]

            restart_server 0 true false 1 save
            set b [srv 0 client]
            assert_equal $b_replid [status $b master_replid2]
            assert_equal [expr {$b_offset + 1}] [status $b second_repl_offset]
            wait_for_condition 100 100 {
                [s -1 master_link_status] eq {up} && [s 0 master_link_status] eq {up}
            } else {
                fail "the links did not come up after the restart"
            }
            assert_equal 1 [status $b sync_partial_ok]
            assert_equal 0 [status $b sync_full]
            $a set after a
            $b set after2 b
            wait_for_digest_match [list $a $b]
            assert_equal 1 [status $b sync_partial_ok]
            assert_equal 0 [status $b sync_full]
        }
    }
}
