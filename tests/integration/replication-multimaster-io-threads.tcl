# Multi-master peer links on a node with I/O threads. A peer link stops at the end of its time slice with parsed commands
# in its queue, and the main thread goes on with it later. An I/O thread must not read such a link.

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no io-threads 4 io-threads-always-active yes}} {
    test {MM I/O threads: the frames of sliced peer links apply while more input comes} {
        r select 9
        r config set multi-master-apply-delay 100
        set links {}
        for {set l 0} {$l < 4} {incr l} {
            set p [valkey_deferring_client]
            $p select 9
            $p read
            $p replconf capa rreplay-peer
            $p read
            lappend links $p
        }
        set slices [s mm_link_slices]
        set t [expr {[clock microseconds] + 5000000}]
        for {set i 1} {$i <= 5000} {incr i} {
            set l 0
            foreach p $links {
                $p rreplay [string repeat [format %x [expr {$l + 1}]] 40] 9 $i [expr {$t + $i}] SET iot:k$l $i
                if {$i % 50 == 0} {$p flush}
                incr l
            }
            if {$i % 50 == 0} {after 1}
        }
        foreach p $links {$p flush}
        wait_for_condition 600 100 {
            [r get iot:k0] eq {5000} && [r get iot:k1] eq {5000} && [r get iot:k2] eq {5000} && [r get iot:k3] eq {5000}
        } else {
            fail "the frames of the peer links did not apply"
        }
        foreach p $links {
            for {set i 0} {$i < 5000} {incr i} {$p read}
            $p close
        }
        assert_morethan [s mm_link_slices] $slices
        r config set multi-master-apply-delay 0
    }
}
