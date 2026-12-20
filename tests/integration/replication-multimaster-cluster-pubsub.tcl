# Pub/Sub between multi-master clusters (multi-master-peers): a message that a client publishes on a node of one
# cluster reaches each subscriber of each node of each cluster once. See val-specs/specs/015-pubsub.md.

# Return 1 if the subscriber rd has data to read (also data in the buffer of its channel) within ms milliseconds.
proc cps_readable {rd ms} {
    regexp {valkeyHandle(\d+)} $rd -> id
    set fd $::valkey::fd($id)
    set ::cps_ready 0
    fileevent $fd readable {set ::cps_ready 1}
    set timer [after $ms {set ::cps_ready -1}]
    vwait ::cps_ready
    after cancel $timer
    fileevent $fd readable {}
    expr {$::cps_ready == 1}
}

# Read the next message of each subscriber (subs: R index and subscriber pairs) and check that it is msg.
proc cps_expect {subs msg} {
    foreach {i rd} $subs {
        if {![cps_readable $rd 5000]} { fail "the subscriber on R $i did not get $msg" }
        assert_equal $msg [lindex [$rd read] end]
    }
}

# Wait for late copies, publish a marker on node p, and check that the marker is the next message of each subscriber.
proc cps_no_copy {subs p channel marker {sharded 0}} {
    after 500
    if {$sharded} {
        R $p SPUBLISH $channel $marker
    } else {
        R $p PUBLISH $channel $marker
    }
    cps_expect $subs $marker
}

# Subscribe a new deferring client on each node of nodes to channel. Return the R index and subscriber pairs.
proc cps_subscribe {nodes channel {sharded 0}} {
    set subs {}
    foreach i $nodes {
        set rd [valkey_deferring_client -$i]
        if {$sharded} {
            $rd SSUBSCRIBE $channel
        } else {
            $rd SUBSCRIBE $channel
        }
        $rd read
        lappend subs $i $rd
    }
    return $subs
}

proc cps_close {subs} {
    foreach {i rd} $subs { $rd close }
}

# Return a channel name whose slot is in first .. last.
proc cps_channel_in {first last} {
    for {set t 0} {$t < 5000} {incr t} {
        set slot [R 0 CLUSTER KEYSLOT "{c$t}"]
        if {$slot >= $first && $slot <= $last} { return "{c$t}ch" }
    }
    fail "no channel in the slots $first .. $last"
}

proc cps_copies {nodes} {
    set sum 0
    foreach i $nodes { incr sum [s -$i mm_publish_copies] }
    return $sum
}

# Same layout: A0 (R 0) and B0 (R 3) own the slots 0 .. 8191. R 2 replicates R 0, R 5 replicates R 3.
mm_start_two_clusters 2 1 2 1 {tags {"repl external:skip cluster"}} {
    test "MM cluster Pub/Sub: a PUBLISH on any node reaches each subscriber of both clusters once" {
        set subs [cps_subscribe {0 1 2 3 4 5} news]
        foreach p {0 1 2 3 4 5} {
            R $p PUBLISH news "m$p"
            cps_expect $subs "m$p"
        }
        cps_no_copy $subs 4 news marker
        cps_close $subs
        assert_equal 0 [cps_copies {0 1 3 4}]
        assert_equal 0 [s -2 mm_publish_received]
        assert_equal 0 [s -5 mm_publish_received]
    }

    test "MM cluster Pub/Sub: an SPUBLISH reaches each subscriber of the shard in both clusters once" {
        set ch [cps_channel_in 0 8191]
        set subs [cps_subscribe {0 2 3 5} $ch 1]
        foreach p {0 2 3 5} {
            R $p SPUBLISH $ch "s$p"
            cps_expect $subs "s$p"
        }
        cps_no_copy $subs 3 $ch marker 1
        cps_close $subs
        assert_equal 0 [cps_copies {0 1 3 4}]
    }

    test "MM cluster Pub/Sub: after the peer links go down and up, no message is a copy and none loops" {
        set subs [cps_subscribe {0 1 2 3 4 5} news]
        set received_a [s 0 mm_publish_received]
        foreach i {0 1 3 4} { R $i CLIENT KILL TYPE normal SKIPME yes }
        R 0 PUBLISH news lost
        wait_for_condition 200 50 {
            [mm_cluster_peers_ready 0 2] && [mm_cluster_peers_ready 3 2]
        } else {
            fail "the peer links did not come up"
        }
        R 0 PUBLISH news after
        foreach {i rd} $subs {
            if {![cps_readable $rd 5000]} { fail "the subscriber on R $i got no message" }
            set msg [lindex [$rd read] end]
            if {$i in {0 1 2}} { assert_equal lost $msg }
            if {$msg eq "lost"} { cps_expect [list $i $rd] after } else { assert_equal after $msg }
        }
        R 3 PUBLISH news back
        cps_expect $subs back
        cps_no_copy $subs 1 news marker
        cps_close $subs
        assert_equal 0 [cps_copies {0 1 3 4}]
        assert_equal [expr {$received_a + 1}] [s 0 mm_publish_received]
    }
}

# Different layouts: A0 (R 0) has links to B0 (R 2) and B1 (R 3), A1 (R 1) to B1 and B2 (R 4), and B1 to A0 and A1.
mm_start_two_clusters 2 0 3 0 {tags {"repl external:skip cluster"}} {
    test "MM cluster Pub/Sub: a PUBLISH goes to one node of the peer cluster when the sender has links to two nodes" {
        assert_match "*links=2*" [R 0 INFO multimaster]
        set subs [cps_subscribe {0 1 2 3 4} news]
        foreach p {0 1 2 3 4} {
            R $p PUBLISH news "m$p"
            cps_expect $subs "m$p"
        }
        cps_no_copy $subs 3 news marker
        cps_close $subs
        assert_equal 0 [cps_copies {0 1 2 3 4}]
    }

    test "MM cluster Pub/Sub: an SPUBLISH goes to the owner of the slot of the channel in the peer cluster" {
        set ch [cps_channel_in 5461 8191]
        set subs [cps_subscribe {0 3} $ch 1]
        foreach p {0 3} {
            R $p SPUBLISH $ch "s$p"
            cps_expect $subs "s$p"
        }
        cps_no_copy $subs 0 $ch marker 1
        cps_close $subs
        assert_equal 0 [cps_copies {0 1 2 3 4}]
    }
}
