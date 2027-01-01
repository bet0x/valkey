# Multi-master flow control: a node holds the writes of its clients while a link to a peer lags, and asks the other
# nodes to hold theirs. DEBUG SLEEP on a peer makes its links lag.

proc mmf_info {n field} {
    getInfoProperty [$n info multimaster] $field
}

proc mmf_mesh {nodes} {
    foreach n $nodes {
        foreach m $nodes {
            if {$n ne $m} { [lindex $n 0] replicaof add [lindex $m 1] [lindex $m 2] }
        }
    }
}

# A deferring client that sends DEBUG SLEEP to node idx (the node then does not read its links).
proc mmf_sleep {idx secs} {
    set c [valkey_deferring_client $idx]
    $c debug sleep $secs
    return $c
}

# A deferring client of node idx that sends n writes in one pipeline.
proc mmf_writes {idx n cmd} {
    set c [valkey_deferring_client $idx]
    $c select 9
    $c read
    for {set i 0} {$i < $n} {incr i} { $c {*}[string map [list @ $i] $cmd] }
    return $c
}

# A field of the master_<n> line of the upstream at port of node n.
proc mmf_upstream_field {n port field} {
    foreach line [split [$n info] "\r\n"] {
        if {[regexp {^master_[0-9]+:} $line] && [string match "*,port=$port,*" $line] && [regexp "$field=(\[^,\]+)" $line -> v]} {
            return $v
        }
    }
    return {}
}

# The acknowledged offset of the replica at port of node n (INFO replication), or {} if not found.
proc mmf_replica_ack {n port} {
    foreach line [split [$n info replication] "\r\n"] {
        if {[regexp {^slave[0-9]+:} $line] && [string match "*,port=$port,*" $line] && [regexp {offset=([0-9]+)} $line -> v]} {
            return $v
        }
    }
    return {}
}

# A deferring client of node idx that acts as the forward link of a peer with origin ID id.
proc mmf_peer_link {idx id {capa {}}} {
    set link [valkey_deferring_client $idx]
    foreach cmd [list {select 9} [list replconf capa rreplay-peer {*}$capa] [list replconf uuid $id]] {
        $link {*}$cmd
        assert_equal OK [$link read]
    }
    return $link
}

# Wait until no node of the list holds writes or has a link with a lag (the peers applied the writes of a test before).
proc mmf_calm {nodes} {
    wait_for_condition 200 50 {
        [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[mmf_info $n mm_flow_holding] + [mmf_info $n mm_flow_lag] + ([mmf_info $n mm_flow_link_lag_ms] > 50)}}] 0]] == 0
    } else {
        fail "the nodes do not become calm"
    }
}

# Wait until the node processed the commands sent before on the link (it can also get +MMHOLD relays).
proc mmf_sync {link} {
    $link ping
    while {[$link read] ne {PONG}} {}
}

# A replica of node idx that announces the origin ID id but not capa mm-ack (a multi-master node of an older version).
# It reads the RDB, sends one ACK (not with ack 0) and then does not read the stream. With capa, it also sends these
# capabilities.
proc mmf_old_replica {idx id {capa {}} {ack 1}} {
    set s [socket [srv $idx host] [srv $idx port]]
    fconfigure $s -translation binary
    puts -nonewline $s "REPLCONF uuid $id\r\n"
    flush $s
    assert_equal {+OK} [string trim [gets $s]]
    foreach c $capa {
        puts -nonewline $s "REPLCONF capa $c\r\n"
        flush $s
        assert_equal {+OK} [string trim [gets $s]]
    }
    puts -nonewline $s "SYNC\r\n"
    flush $s
    while 1 {
        set count [gets $s]
        if {[string range $count 0 0] ne {}} break
    }
    assert_equal {$} [string range $count 0 0]
    set count [string range $count 1 end]
    while {$count} {
        set buf [read $s $count]
        set count [expr {$count - [string length $buf]}]
    }
    if {$ack} { mmf_old_replica_ack $idx $s }
    return $s
}

# The replica socket s of node idx (mmf_old_replica) sends REPLCONF ACK with the current offset of the node.
proc mmf_old_replica_ack {idx s} {
    set off [getInfoProperty [[srv $idx client] info replication] master_repl_offset]
    puts -nonewline $s "*3\r\n\$8\r\nREPLCONF\r\n\$3\r\nACK\r\n\$[string length $off]\r\n$off\r\n"
    flush $s
}

proc mmf_read_all {c n} {
    set last {}
    for {set i 0} {$i < $n} {incr i} { set last [$c read] }
    $c close
    return $last
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set nodes [list [list $A [srv -2 host] [srv -2 port]] [list $B [srv -1 host] [srv -1 port]] [list $C [srv 0 host] [srv 0 port]]]
    foreach n [list $A $B $C] { $n select 9 }
    mmf_mesh $nodes
    wait_for_condition 300 100 {
        [mmf_info $A active_upstream_runtime_links] == 2 && [mmf_info $B active_upstream_runtime_links] == 2 &&
        [mmf_info $C active_upstream_runtime_links] == 2
    } else {
        fail "the mesh did not connect"
    }
    $A set f:ready 1
    wait_for_condition 100 100 {[$B get f:ready] eq {1} && [$C get f:ready] eq {1}} else {fail "no replication"}

    test {MM flow: a node holds client writes while the frames to a peer wait for ACK, the mesh holds too, and the writes run when the peer catches up} {
        $A config set rreplay-pending-max-entries 40
        set holds_a [mmf_info $A mm_flow_holds]
        set requests_c [mmf_info $C mm_flow_requests]
        set postponed_c [mmf_info $C mm_flow_postponed]
        set releases_c [mmf_info $C mm_flow_releases]
        set sleeper [mmf_sleep -1 1.5]
        after 100
        set wa [mmf_writes -2 200 {incr f:c}]
        wait_for_condition 50 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold"}
        assert_match "upstream *:[srv -1 port]" [mmf_info $A mm_flow_lag_link]
        assert_morethan [mmf_info $A mm_flow_postponed] 0
        wait_for_condition 50 20 {[mmf_info $C mm_flow_holding] == 1} else {fail "C does not hold"}
        assert_morethan [mmf_info $C mm_flow_requests] $requests_c
        set wc [mmf_writes 0 1 {incr f:d}]
        wait_for_condition 50 20 {[mmf_info $C mm_flow_postponed] > $postponed_c} else {fail "the write on C does not wait"}
        assert_equal 200 [mmf_read_all $wa 200]
        assert_equal 1 [mmf_read_all $wc 1]
        $sleeper read
        $sleeper close
        wait_for_condition 100 50 {
            [mmf_info $A mm_flow_holding] == 0 && [mmf_info $C mm_flow_holding] == 0 &&
            [$B get f:c] == 200 && [$C get f:c] == 200 && [$A get f:d] == 1 && [$B get f:d] == 1
        } else {
            fail "the writes did not reach all nodes"
        }
        assert_morethan [mmf_info $A mm_flow_holds] $holds_a
        assert_morethan [mmf_info $C mm_flow_releases] $releases_c
        assert_equal 0 [count_log_message -2 "Dropped"]
        assert_equal 0 [count_log_message -2 "dropped frames without ACK"]
        $A config set rreplay-pending-max-entries 50000
    }

    test {MM flow: the frames of a peer link run during a hold} {
        $A config set rreplay-pending-max-entries 40
        set sleeper [mmf_sleep -1 1.5]
        after 100
        set wa [mmf_writes -2 200 {incr f:e}]
        wait_for_condition 50 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold"}
        set link [valkey_deferring_client -2]
        foreach cmd [list {select 9} {replconf capa rreplay-peer}] {
            $link {*}$cmd
            assert_equal OK [$link read]
        }
        $link rreplay 7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a 9 1 [clock microseconds] SET f:peer v
        assert_equal 1 [$link read]
        assert_equal v [$A get f:peer]
        assert_equal 1 [mmf_info $A mm_flow_holding]
        $link close
        assert_equal 200 [mmf_read_all $wa 200]
        $sleeper read
        $sleeper close
        wait_for_condition 100 50 {[mmf_info $A mm_flow_holding] == 0 && [$B get f:e] == 200} else {fail "no catch up"}
        $A config set rreplay-pending-max-entries 50000
    }

    test {MM flow: the replication stream to a peer replica holds the writes} {
        $A config set rreplay-pending-max-entries 0
        $A config set client-output-buffer-limit "replica 8mb 2mb 60"
        set sleeper [mmf_sleep -1 2]
        after 100
        set val [string repeat x 100000]
        set wa [mmf_writes -2 200 [list set f:big:@ $val]]
        wait_for_condition 100 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold"}
        assert_match "replica *:[srv -1 port]" [mmf_info $A mm_flow_lag_link]
        assert_equal OK [mmf_read_all $wa 200]
        $sleeper read
        $sleeper close
        wait_for_condition 200 50 {[mmf_info $A mm_flow_holding] == 0 && [$B exists f:big:199] == 1} else {fail "no catch up"}
        assert_equal 0 [count_log_message -2 "output buffer limits"]
        $A config set client-output-buffer-limit "replica 256mb 64mb 60"
        $A config set rreplay-pending-max-entries 50000
    }

    # B stops for 6 s. The links of A to B stop to hold 2 s after their last ACK; then the writes of A go on, C relays
    # them to B, and its link to B holds the mesh for 2 s more. The writes end before B comes back.
    test {MM flow: a link that does not catch up stops to hold the writes} {
        mmf_calm [list $A $B $C]
        $A config set rreplay-pending-max-entries 40
        set stalls [mmf_info $A mm_flow_stalls]
        set sleeper [mmf_sleep -1 6]
        set t0 [clock milliseconds]
        after 100
        set wa [mmf_writes -2 200 {incr f:s}]
        wait_for_condition 50 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold"}
        wait_for_condition 100 50 {[mmf_info $A mm_flow_stalls] > $stalls && [mmf_info $A mm_flow_holding] == 0} else {
            fail "the link does not stop to hold the writes"
        }
        assert_equal 200 [mmf_read_all $wa 200]
        assert_lessthan [expr {[clock milliseconds] - $t0}] 5200
        $sleeper read
        $sleeper close
        $A config set rreplay-pending-max-entries 50000
        wait_for_condition 300 100 {[$B get f:s] == 200 && [$C get f:s] == 200} else {fail "the nodes did not converge"}
    }

    # B stops for 5 s. A sends a few frames (below the marks), and after 1.5 s many frames: the links to B lag only
    # then, but they got no ACK since the first frames, so they stop to hold about 0.5 s later, not 2 s later.
    test {MM flow: a link stops to hold 2 s after its last ACK, also if it lags only since a short time} {
        mmf_calm [list $A $B $C]
        foreach n [list $A $B $C] {
            $n config set multi-master-flow-max-lag 0
            $n config set rreplay-pending-max-entries 40
        }
        set stalls [mmf_info $A mm_flow_stalls]
        set sleeper [mmf_sleep -1 5]
        after 100
        set t0 [clock milliseconds]
        assert_equal 10 [mmf_read_all [mmf_writes -2 10 {incr f:l}] 10]
        after 1500
        assert_equal 0 [mmf_info $A mm_flow_holding]
        set wa [mmf_writes -2 200 {incr f:l}]
        assert_equal 210 [mmf_read_all $wa 200]
        assert_lessthan [expr {[clock milliseconds] - $t0}] 3000
        assert_morethan [mmf_info $A mm_flow_stalls] $stalls
        $sleeper read
        $sleeper close
        foreach n [list $A $B $C] {
            $n config set multi-master-flow-max-lag 500
            $n config set rreplay-pending-max-entries 50000
        }
        wait_for_condition 300 100 {[$B get f:l] == 210 && [$C get f:l] == 210} else {fail "the nodes did not converge"}
    }

    # B stops (SIGSTOP) while the mesh has no writes. After 2 s B gave no sign on any link: A finds it stalled (B is a
    # peer replica of A that sends ACKs each few ms), and C gets the hint from A (C has only its forward link to B). Then
    # A and C write: their links to B get units only now, and without the stall by peer each link holds the mesh for 2 s
    # more. With it, no link holds. After SIGCONT B catches up, is not stalled, and its links hold the writes again.
    test {MM flow: a stopped peer holds the client writes of the mesh only once} {
        mmf_calm [list $A $B $C]
        set pid [srv -1 pid]
        set id_b [getInfoProperty [$B info multimaster] mm_origin_id]
        set ps_a [mmf_info $A mm_flow_peer_stalls]
        set ps_c [mmf_info $C mm_flow_peer_stalls]
        pause_process $pid
        after 2500
        set t0 [clock milliseconds]
        set waited 0
        set n 0
        while {[clock milliseconds] - $t0 < 3000} {
            foreach node [list $A $C] {
                set t [clock milliseconds]
                $node incr f:p
                set d [expr {[clock milliseconds] - $t}]
                if {$d > 20} { incr waited $d }
                incr n
            }
            after 2
        }
        assert_lessthan $waited 300
        assert_equal 1 [mmf_info $A mm_flow_stalled_peers]
        assert_equal 1 [mmf_info $C mm_flow_stalled_peers]
        assert_equal $id_b [mmf_info $A mm_flow_stalled_ids]
        assert_equal $id_b [mmf_info $C mm_flow_stalled_ids]
        assert_equal [expr {$ps_a + 1}] [mmf_info $A mm_flow_peer_stalls]
        assert_equal [expr {$ps_c + 1}] [mmf_info $C mm_flow_peer_stalls]
        resume_process $pid
        wait_for_condition 300 100 {[$B get f:p] == $n && [$C get f:p] == $n && [$A get f:p] == $n} else {
            fail "the nodes did not converge"
        }
        wait_for_condition 100 50 {[mmf_info $A mm_flow_stalled_peers] == 0 && [mmf_info $C mm_flow_stalled_peers] == 0} else {
            fail "B is still stalled"
        }
        assert_equal {} [mmf_info $A mm_flow_stalled_ids]
        mmf_calm [list $A $B $C]
        $A config set rreplay-pending-max-entries 40
        set sleeper [mmf_sleep -1 1.5]
        after 100
        set wa [mmf_writes -2 200 {incr f:q}]
        wait_for_condition 50 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold after B came back"}
        wait_for_condition 50 20 {[mmf_info $C mm_flow_holding] == 1} else {fail "C does not hold after B came back"}
        assert_equal 200 [mmf_read_all $wa 200]
        $sleeper read
        $sleeper close
        $A config set rreplay-pending-max-entries 50000
        wait_for_condition 100 50 {[$B get f:q] == 200 && [$C get f:q] == 200} else {fail "no catch up"}
        assert_equal 0 [mmf_info $A mm_flow_stalled_peers]
    }

    # A has rreplay-pending-max-entries 40. B writes at the start of a second (A gets the frame in the same second), then
    # B stops (SIGSTOP), and A gets 200 writes: its links to B hold them at 20 frames. 2 s after the last sign of B the
    # links stop to hold, the writes go on, and the forward link of A to B grows above 30 frames. The guard of that link
    # holds the writes only while B is alive: B gives no sign after the stop, so the guard does not start and the writes
    # end before 2 s plus a margin of 300 ms. With the signs in seconds (server.unixtime) the guard found B alive up to
    # 3 s after the stop and held the writes for about 1 s more.
    test {MM flow: the guard of a forward link near rreplay-pending-max-entries holds nothing 2 s after its peer stopped} {
        mmf_calm [list $A $B $C]
        $A config set rreplay-pending-max-entries 40
        set guards [mmf_info $A mm_flow_guards]
        set pid [srv -1 pid]
        set n 0
        while 1 {
            while {[clock milliseconds] % 1000 > 5} { after 1 }
            incr n
            $B incr f:gb
            while {[$A get f:gb] ne $n} { after 1 }
            if {[clock milliseconds] % 1000 < 200} break
        }
        pause_process $pid
        set t0 [clock milliseconds]
        after 100
        set wa [mmf_writes -2 200 {incr f:g}]
        wait_for_condition 50 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold"}
        assert_equal 200 [mmf_read_all $wa 200]
        set took [expr {[clock milliseconds] - $t0}]
        assert_lessthan $took 2300
        assert_equal $guards [mmf_info $A mm_flow_guards]
        resume_process $pid
        $A config set rreplay-pending-max-entries 50000
        wait_for_condition 300 100 {[$B get f:g] == 200 && [$C get f:g] == 200} else {fail "the nodes did not converge"}
        mmf_calm [list $A $B $C]
    }

    test {MM flow: an upstream that rejects mm-hold does not stop the link, and a new link sends it again} {
        set bport [srv -1 port]
        set connects [count_log_message -2 "Connected multi-master peer forwarding link"]
        set inactive [count_log_message -2 "is not multi-master active now"]
        assert_equal 0 [mmf_upstream_field $A $bport mm_hold_unsupported]
        $B config set multi-master no
        $A config set rreplay-pending-max-entries 40
        set sleeper [mmf_sleep 0 1.5]
        after 100
        set wa [mmf_writes -2 200 {incr f:u}]
        wait_for_condition 50 20 {[mmf_upstream_field $A $bport mm_hold_unsupported] == 1} else {
            fail "A did not see the error reply to mm-hold"
        }
        assert_equal 200 [mmf_read_all $wa 200]
        $sleeper read
        $sleeper close
        $A config set rreplay-pending-max-entries 50000
        assert_equal $connects [count_log_message -2 "Connected multi-master peer forwarding link"]
        assert_equal 0 [count_log_message -2 "Error reply on multi-master peer link"]
        assert_equal [expr {$inactive + 1}] [count_log_message -2 "is not multi-master active now"]
        assert_equal 0 [count_log_message -2 "does not support REPLCONF mm-hold"]
        $B config set multi-master yes
        $B client kill type normal skipme yes
        wait_for_condition 100 100 {
            [mmf_upstream_field $A $bport mm_hold_unsupported] == 0 && [mmf_info $A active_upstream_runtime_links] == 2
        } else {
            fail "the new link did not reset mm_hold_unsupported"
        }
        wait_for_condition 300 100 {[$B get f:u] == 200 && [$C get f:u] == 200} else {fail "the nodes did not converge"}
    }

    test {MM flow: with multi-master-flow-control no the writes do not wait} {
        foreach n [list $A $B $C] { $n config set multi-master-flow-control no }
        $A config set rreplay-pending-max-entries 40
        set holds [mmf_info $A mm_flow_holds]
        set postponed [mmf_info $A mm_flow_postponed]
        set sleeper [mmf_sleep -1 1.5]
        after 100
        set t0 [clock milliseconds]
        set wa [mmf_writes -2 100 {incr f:n}]
        assert_equal 100 [mmf_read_all $wa 100]
        assert_lessthan [expr {[clock milliseconds] - $t0}] 1000
        assert_equal 0 [mmf_info $A mm_flow_holding]
        assert_equal $holds [mmf_info $A mm_flow_holds]
        assert_equal $postponed [mmf_info $A mm_flow_postponed]
        assert_equal 0 [mmf_info $A mm_flow_control]
        $sleeper read
        $sleeper close
        foreach n [list $A $B $C] { $n config set multi-master-flow-control yes }
        $A config set rreplay-pending-max-entries 50000
        wait_for_condition 300 100 {[$B get f:n] == 100 && [$C get f:n] == 100} else {fail "the nodes did not converge"}
    }

    test {MM flow: multi-master-flow-control no drops the hold requests once, ends the hold at once and ignores new requests} {
        set o [string repeat 6e 20]
        set link [mmf_peer_link 0 [string repeat 6f 20]]
        set clears [mmf_info $C mm_flow_hold_clears]
        set postponed [mmf_info $C mm_flow_postponed]
        set t0 [clock milliseconds]
        $link replconf mm-hold 200:1 mm-hold-id $o:1
        wait_for_condition 50 5 {[mmf_info $C mm_flow_holding] == 1} else {fail "C does not hold"}
        set wc [mmf_writes 0 1 {incr f:holdoff}]
        wait_for_condition 50 2 {[mmf_info $C mm_flow_postponed] > $postponed} else {fail "the write of C does not wait"}
        $C config set multi-master-flow-control no
        assert_equal 1 [mmf_read_all $wc 1]
        assert_lessthan [expr {[clock milliseconds] - $t0}] 200
        assert_equal 0 [mmf_info $C mm_flow_holding]
        assert_equal 0 [mmf_info $C mm_flow_hold_origins]
        assert_equal [expr {$clears + 1}] [mmf_info $C mm_flow_hold_clears]
        $link replconf mm-hold 200:1 mm-hold-id $o:2
        mmf_sync $link
        assert_equal 0 [mmf_info $C mm_flow_holding]
        for {set i 0} {$i < 50} {incr i} { $C ping }
        after 100
        assert_equal [expr {$clears + 1}] [mmf_info $C mm_flow_hold_clears]
        $link close
        $C config set multi-master-flow-control yes
    }

    test {MM flow: a hold that a peer asked for ends on time on a node without events} {
        $C config set hz 1
        set link [valkey_deferring_client 0]
        foreach cmd [list {select 9} {replconf capa rreplay-peer}] {
            $link {*}$cmd
            assert_equal OK [$link read]
        }
        for {set i 1} {$i <= 8} {incr i} {
            $link replconf mm-hold 200:1
            wait_for_condition 50 5 {[mmf_info $C mm_flow_holding] == 1} else {fail "C does not hold"}
            set t0 [clock milliseconds]
            set wc [mmf_writes 0 1 {incr f:t}]
            assert_equal $i [mmf_read_all $wc 1]
            assert_lessthan [expr {[clock milliseconds] - $t0}] 300
            assert_equal 0 [mmf_info $C mm_flow_hold_origins]
            after [expr {50 + int(rand() * 200)}]
        }
        $link close
        $C config set hz 10
    }

    test {MM flow: a release of the origin ends its hold at once, and copies, older requests and own requests do not change the hold} {
        set o [string repeat 7a 20]
        set l1 [mmf_peer_link 0 [string repeat 7c 20]]
        set l2 [mmf_peer_link 0 [string repeat 7d 20]]
        set releases [mmf_info $C mm_flow_releases]
        $l1 replconf mm-hold 200:1 mm-hold-id $o:10
        wait_for_condition 50 5 {[mmf_info $C mm_flow_holding] == 1} else {fail "C does not hold"}
        assert_equal 1 [mmf_info $C mm_flow_hold_origins]
        foreach id [list $o:9 $o:10] {
            $l2 replconf mm-hold 0:1 mm-hold-id $id
            mmf_sync $l2
            assert_equal 1 [mmf_info $C mm_flow_holding]
        }
        $l2 replconf mm-hold 0:1
        mmf_sync $l2
        assert_equal 1 [mmf_info $C mm_flow_holding]
        set t0 [clock milliseconds]
        $l1 replconf mm-hold 200:1 mm-hold-id $o:11
        mmf_sync $l1
        $l2 replconf mm-hold 0:1 mm-hold-id $o:12
        mmf_sync $l2
        assert_equal 0 [mmf_info $C mm_flow_holding]
        assert_lessthan [expr {[clock milliseconds] - $t0}] 150
        assert_equal [expr {$releases + 1}] [mmf_info $C mm_flow_releases]
        assert_equal 0 [mmf_info $C mm_flow_hold_origins]
        foreach id [list $o:10 [mmf_info $C mm_origin_id]:99] {
            $l1 replconf mm-hold 200:1 mm-hold-id $id
            mmf_sync $l1
            assert_equal 0 [mmf_info $C mm_flow_holding]
        }
        $l1 replconf mm-hold 200:1
        wait_for_condition 50 5 {[mmf_info $C mm_flow_holding] == 1} else {fail "C does not hold for a request without origin"}
        $l2 replconf mm-hold 0:1
        mmf_sync $l2
        assert_equal 1 [mmf_info $C mm_flow_holding]
        $l1 replconf mm-hold 0:1
        wait_for_condition 100 2 {[mmf_info $C mm_flow_holding] == 0} else {fail "the release without origin does not end the hold"}
        $l1 replconf mm-hold 200:1 mm-hold-id bad:1
        assert_error {*mm-hold-id*} {$l1 read}
        $l1 close
        $l2 close
    }

    test {MM flow: a node relays a request of an origin once, and the relay holds its peers} {
        set o [string repeat 7b 20]
        set l1 [mmf_peer_link 0 [string repeat 7c 20]]
        set l2 [mmf_peer_link 0 [string repeat 7d 20]]
        set l3 [mmf_peer_link 0 [string repeat 7f 20] {capa mm-hold-id}]
        set received [mmf_info $A mm_flow_requests]
        $l1 replconf mm-hold 200:2 mm-hold-id $o:20
        assert_equal "MMHOLD 200:1 $o:20" [$l3 read]
        assert_equal "MMHOLD 200:1" [$l2 read]
        wait_for_condition 50 5 {[mmf_info $A mm_flow_holding] == 1 && [mmf_info $B mm_flow_holding] == 1} else {
            fail "the relay does not hold A and B"
        }
        wait_for_condition 50 5 {[mmf_info $A mm_flow_requests] > $received} else {fail "A gets no relay"}
        after 50
        set received [mmf_info $A mm_flow_requests]
        $l2 replconf mm-hold 200:2 mm-hold-id $o:20
        mmf_sync $l2
        after 50
        assert_equal $received [mmf_info $A mm_flow_requests]
        $l1 replconf mm-hold 0:2 mm-hold-id $o:21
        assert_equal "MMHOLD 0:1 $o:21" [$l3 read]
        wait_for_condition 40 2 {[mmf_info $A mm_flow_holding] == 0 && [mmf_info $B mm_flow_holding] == 0} else {
            fail "the relayed release does not end the hold of A and B"
        }
        $l2 ping
        assert_equal PONG [$l2 read]
        $l1 close
        $l2 close
        $l3 close
    }

    test {MM flow: the apply lag of a peer replica without capa mm-ack (an older node) does not hold the writes} {
        set id [string repeat 7e 20]
        set link [mmf_peer_link -2 $id]
        $link rreplay $id 9 1 [clock microseconds] SET f:old v
        assert_equal 1 [$link read]
        set s [mmf_old_replica -2 $id]
        wait_for_condition 100 50 {[regexp "state=online\[^\r\n\]*uuid=$id|uuid=$id\[^\r\n\]*state=online" [$A info replication]]} else {
            fail "the replica is not online"
        }
        mmf_old_replica_ack -2 $s
        set tl [mmf_info $A mm_flow_time_lags]
        for {set i 0} {$i < 20} {incr i} {
            $A incr f:old:c
            after 50
        }
        assert_equal $tl [mmf_info $A mm_flow_time_lags]
        assert_equal 0 [mmf_info $A mm_flow_holding]
        close $s
        $link close
    }

    # A replica with capa mm-ack that does not send an ACK after the RDB (as while it loads the RDB) has no apply lag.
    # After its first ACK while online it has one: it does not read the stream, so A holds its writes.
    test {MM flow: a peer replica has an apply lag only after its first ACK while online} {
        set id [string repeat 6e 20]
        set link [mmf_peer_link -2 $id]
        $link rreplay $id 9 1 [clock microseconds] SET f:new v
        assert_equal 1 [$link read]
        set s [mmf_old_replica -2 $id {mm-ack} 0]
        wait_for_condition 100 50 {[regexp "state=online\[^\r\n\]*uuid=$id|uuid=$id\[^\r\n\]*state=online" [$A info replication]]} else {
            fail "the replica is not online"
        }
        set tl [mmf_info $A mm_flow_time_lags]
        for {set i 0} {$i < 20} {incr i} {
            $A incr f:new:c
            after 50
        }
        assert_equal $tl [mmf_info $A mm_flow_time_lags]
        mmf_old_replica_ack -2 $s
        wait_for_condition 100 50 {[$A incr f:new:c] > 0 && [mmf_info $A mm_flow_time_lags] > $tl} else {
            fail "the replica has no apply lag after its first ACK"
        }
        close $s
        $link close
        wait_for_condition 100 50 {[mmf_info $A mm_flow_holding] == 0} else {fail "A still holds"}
    }

    # The forward link of the peer sends no frame and no heartbeat (as in the first second of a link, or on a peer that
    # is busy before its first replicationCron()): A has no direct progress of its origin. The replica is a peer because
    # its forward link is connected: it does not read the stream, so A holds its writes by the apply lag of the stream.
    test {MM flow: a peer replica holds the writes before the first heartbeat of its forward link} {
        set id [string repeat 5e 20]
        set link [mmf_peer_link -2 $id]
        set s [mmf_old_replica -2 $id {mm-ack}]
        wait_for_condition 100 50 {[regexp "state=online\[^\r\n\]*uuid=$id|uuid=$id\[^\r\n\]*state=online" [$A info replication]]} else {
            fail "the replica is not online"
        }
        mmf_old_replica_ack -2 $s
        assert_no_match "*id=$id,direct=1*" [$A info multimaster]
        set tl [mmf_info $A mm_flow_time_lags]
        set w [mmf_writes -2 20 {incr f:hb:c}]
        wait_for_condition 100 20 {[mmf_info $A mm_flow_holding] == 1} else {
            fail "the stream to the replica does not hold the writes"
        }
        assert_match "replica *" [mmf_info $A mm_flow_lag_link]
        assert_morethan [mmf_info $A mm_flow_time_lags] $tl
        assert_no_match "*id=$id,direct=1*" [$A info multimaster]
        assert_equal 20 [mmf_read_all $w 20]
        close $s
        $link close
        wait_for_condition 100 50 {[mmf_info $A mm_flow_holding] == 0} else {fail "A still holds"}
    }
}
}
}

# X replicates from Y and W (forward links of X to them), Z replicates from X (forward link of Z to X), V replicates
# from Z. Y sleeps: the frames of X to Y wait for ACK.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set X [srv -4 client]
    set Y [srv -3 client]
    set W [srv -2 client]
    set Z [srv -1 client]
    set V [srv 0 client]
    foreach n [list $X $Y $W $Z $V] { $n select 9 }
    $X replicaof add [srv -3 host] [srv -3 port]
    $X replicaof add [srv -2 host] [srv -2 port]
    $Z replicaof add [srv -4 host] [srv -4 port]
    $V replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 300 100 {
        [mmf_info $X active_upstream_runtime_links] == 2 && [mmf_info $Z active_upstream_runtime_links] == 1 &&
        [mmf_info $V active_upstream_runtime_links] == 1
    } else {
        fail "the links did not connect"
    }
    $X set g:ready 1
    wait_for_condition 100 100 {[$Y get g:ready] eq {1} && [$W get g:ready] eq {1} && [$V get g:ready] eq {1}} else {fail "no replication"}

    test {MM flow: a node asks its upstreams and the peers that link to it to hold, they relay the request, and the writes wait instead of MMQUEUEFULL} {
        $X config set rreplay-pending-max-entries 40
        set req [lmap n [list $W $Z $V] {mmf_info $n mm_flow_requests}]
        set sleeper [mmf_sleep -3 1.5]
        after 100
        set wx [mmf_writes -4 200 {incr g:c}]
        wait_for_condition 50 20 {[mmf_info $X mm_flow_holding] == 1} else {fail "X does not hold"}
        wait_for_condition 50 20 {
            [mmf_info $W mm_flow_holding] == 1 && [mmf_info $Z mm_flow_holding] == 1 && [mmf_info $V mm_flow_holding] == 1
        } else {
            fail "the peers do not hold: W [mmf_info $W mm_flow_holding] Z [mmf_info $Z mm_flow_holding] V [mmf_info $V mm_flow_holding]"
        }
        foreach n [list $W $Z $V] r $req { assert_morethan [mmf_info $n mm_flow_requests] $r }
        assert_equal 200 [mmf_read_all $wx 200]
        $sleeper read
        $sleeper close
        wait_for_condition 100 50 {[$Y get g:c] == 200 && [$V get g:c] == 200 && [mmf_info $X mm_flow_holding] == 0} else {
            fail "the writes did not reach all nodes"
        }
        $X config set rreplay-pending-max-entries 50000
    }
}
}
}
}
}

# Without multi-master, the flow control does nothing: a replica that does not read does not hold the writes of the
# primary (the output buffer limit of the replica applies, as before).
start_server {tags {"repl external:skip"} overrides {save {} repl-diskless-sync-delay 0}} {
start_server {overrides {save {}}} {
    test {MM flow: a primary without multi-master does not hold writes} {
        set P [srv -1 client]
        set R [srv 0 client]
        $R replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[s 0 master_link_status] eq {up}} else {fail "the replica did not connect"}
        $P config set client-output-buffer-limit "replica 8mb 2mb 60"
        set sleeper [mmf_sleep 0 1.5]
        after 100
        set val [string repeat x 100000]
        set t0 [clock milliseconds]
        set wp [mmf_writes -1 100 [list set f:big:@ $val]]
        assert_equal OK [mmf_read_all $wp 100]
        assert_lessthan [expr {[clock milliseconds] - $t0}] 1000
        assert_equal 0 [s -1 blocked_clients]
        assert_no_match {*mm_flow*} [$P info multimaster]
        $sleeper read
        $sleeper close
        wait_for_condition 200 50 {[$R exists f:big:99] == 1} else {fail "the replica did not catch up"}
    }
}
}

# A leaf node (X replicates from Y, Y does not replicate from X): the replay queue of its primary Y can be full while X
# holds its client writes. A client write then waits for the end of the hold. It does not get MMQUEUEFULL (the error is
# only for a link that does not catch up). Frames of other origins that X relays wait near the limit of the queue (they
# cannot fill it while Y makes progress), so here a lower rreplay-pending-max-entries makes the queue full.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set X [srv -1 client]
    set Y [srv 0 client]
    foreach n [list $X $Y] { $n select 9 }
    $X replicaof add [srv 0 host] [srv 0 port]
    wait_for_condition 300 100 {[mmf_info $X active_upstream_runtime_links] == 1} else {fail "the link did not connect"}
    $X set q:ready 1
    wait_for_condition 100 100 {[$Y get q:ready] eq {1}} else {fail "no replication"}
    wait_for_condition 100 100 {[string match "*state=online*" [$Y info replication]] && [mmf_replica_ack $Y [srv -1 port]] > 0} else {
        fail "X is not an online replica of Y"
    }

    test {MM flow: a client write on a leaf node waits while the replay queue of its primary is full, without MMQUEUEFULL} {
        $X config set rreplay-pending-max-entries 40
        set sleeper [mmf_sleep 0 1.2]
        after 100
        set link [valkey_deferring_client -1]
        foreach cmd [list {select 9} {replconf capa rreplay-peer}] {
            $link {*}$cmd
            assert_equal OK [$link read]
        }
        set ts [clock microseconds]
        for {set i 1} {$i <= 25} {incr i} { $link rreplay 7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b 9 $i [expr {$ts + $i}] SET q:r:$i v }
        for {set i 1} {$i <= 25} {incr i} { assert_equal $i [$link read] }
        $link close
        $X config set rreplay-pending-max-entries 20
        wait_for_condition 50 20 {[mmf_info $X mm_flow_holding] == 1 && [mmf_info $X mm_status] eq {queue_full}} else {
            fail "X does not hold with a full queue: [mmf_info $X mm_flow_holding] [mmf_info $X mm_status]"
        }
        set postponed [mmf_info $X mm_flow_postponed]
        set wx [mmf_writes -1 1 {incr q:c}]
        assert_equal 1 [mmf_read_all $wx 1]
        assert_morethan [mmf_info $X mm_flow_postponed] $postponed
        $sleeper read
        $sleeper close
        $X config set rreplay-pending-max-entries 50000
        wait_for_condition 100 50 {[$Y get q:c] == 1 && [$Y get q:r:25] eq {v}} else {fail "the writes did not reach Y"}
    }

    test {MM flow: a peer replica that applies the stream slowly holds the writes of its primary by its apply lag} {
        set xport [srv -1 port]
        $Y config set multi-master-flow-max-lag 200
        $X config set multi-master-apply-delay 50000
        set tl [mmf_info $Y mm_flow_time_lags]
        assert_equal 20 [mmf_read_all [mmf_writes 0 20 {incr q:s}] 20]
        wait_for_condition 50 20 {[mmf_info $Y mm_flow_holding] == 1} else {
            fail "Y does not hold: stalls [mmf_info $Y mm_flow_stalls] lags [mmf_info $Y mm_flow_time_lags] link lag [mmf_info $Y mm_flow_link_lag_ms] [$Y info replication]"
        }
        assert_match "replica *:$xport" [mmf_info $Y mm_flow_lag_link]
        assert_equal time [mmf_info $Y mm_flow_lag_reason]
        assert_morethan [mmf_info $Y mm_flow_time_lags] $tl
        wait_for_condition 100 20 {[$X get q:s] == 20} else {
            $X config set multi-master-apply-delay 0
            fail "X did not apply the frames"
        }
        $X config set multi-master-apply-delay 0
        wait_for_condition 100 5 {[mmf_info $Y mm_flow_holding] == 0} else {fail "Y holds after X applied the frames"}
    }

    test {MM flow: an upstream that applies the frames of a forward link slowly holds the writes by the apply lag} {
        set yport [srv 0 port]
        $X config set multi-master-flow-max-lag 200
        $Y config set multi-master-apply-delay 50000
        set tl [mmf_info $X mm_flow_time_lags]
        assert_equal 20 [mmf_read_all [mmf_writes -1 20 {incr q:u}] 20]
        wait_for_condition 50 20 {[mmf_info $X mm_flow_holding] == 1} else {
            fail "X does not hold: stalls [mmf_info $X mm_flow_stalls] lags [mmf_info $X mm_flow_time_lags] link lag [mmf_info $X mm_flow_link_lag_ms]"
        }
        assert_match "upstream *:$yport" [mmf_info $X mm_flow_lag_link]
        assert_equal time [mmf_info $X mm_flow_lag_reason]
        assert_morethan [mmf_info $X mm_flow_time_lags] $tl
        assert_morethan_equal [mmf_upstream_field $X $yport replay_lag_ms] 200
        wait_for_condition 100 20 {[$Y get q:u] == 20} else {
            $Y config set multi-master-apply-delay 0
            fail "Y did not apply the frames"
        }
        $Y config set multi-master-apply-delay 0
        wait_for_condition 100 5 {[mmf_info $X mm_flow_holding] == 0} else {fail "X holds after Y applied the frames"}
        $X config set multi-master-flow-max-lag 500
    }

    # Y first applies slowly (20 ms for each frame, a frame each 10 ms), then fast. With a short mark (100 ms) the projection starts at an
    # age of 12 ms, before the current rate window has 20 ms of busy time: only the rate that X forgot after the idle
    # time keeps the short bursts from a hold. The forward link is the only link of X to Y.
    test {MM flow: an upstream that applies fast again after an idle time is not judged by its old rate, also with a short mark} {
        $X config set multi-master-flow-max-lag 100
        $Y config set multi-master-apply-delay 20000
        for {set i 0} {$i < 30} {incr i} {
            $X incr q:h
            after 10
        }
        wait_for_condition 100 20 {[$Y get q:h] == 30} else {fail "no catch up"}
        $Y config set multi-master-apply-delay 100
        set tl [mmf_info $X mm_flow_time_lags]
        for {set i 0} {$i < 3} {incr i} {
            after 1100
            assert_equal [expr {($i + 1) * 300}] [mmf_read_all [mmf_writes -1 300 {incr q:i}] 300]
        }
        assert_equal $tl [mmf_info $X mm_flow_time_lags]
        $Y config set multi-master-apply-delay 0
        $X config set multi-master-flow-max-lag 500
        wait_for_condition 100 50 {[$Y get q:i] == 900} else {fail "no catch up"}
    }

    # Y stops for 600 ms when a burst of X starts, then applies the burst fast. The forward link is the only link of X
    # to Y. The time to the first ACK is not apply time of the burst: the burst does not hold the writes. If the stop
    # counted, the first ACK (one frame after about 600 ms) would give a projection of minutes for the rest of the
    # burst. The mark (3000 ms) is above the age of the burst (about 800 ms on Y) and its 1/8 is below the stop, so the
    # projection applies at the first ACK. The margin is for the host: a stop of Y between two ACKs of the first window
    # counts as apply time (the link cannot tell it from a slow apply), and with 1000 frames only a stop of about 300 ms
    # gives a projection above the mark.
    test {MM flow: an upstream that stops for a short time and then applies fast is not judged by the stop} {
        $X config set multi-master-flow-max-lag 3000
        $Y config set multi-master-apply-delay 100
        set tl [mmf_info $X mm_flow_time_lags]
        for {set i 0} {$i < 3} {incr i} {
            after 1100
            set sleeper [mmf_sleep 0 0.6]
            after 5
            assert_equal [expr {($i + 1) * 1000}] [mmf_read_all [mmf_writes -1 1000 {incr q:j}] 1000]
            $sleeper read
            $sleeper close
            wait_for_condition 100 20 {[$Y get q:j] == ($i + 1) * 1000} else {fail "no catch up"}
        }
        assert_equal $tl [mmf_info $X mm_flow_time_lags]
        $Y config set multi-master-apply-delay 0
        $X config set multi-master-flow-max-lag 500
    }

    # X forgets the rate of the forward link to Y when the rate got no new sample for more than 1 s before a burst. A
    # single write 0.8 s before the burst is no sample (its ACK is the first ACK of a busy period): it does not keep the
    # old rate. Y first applies slowly (20 ms for each frame, a frame each 10 ms), then sleeps 0.2 s when the burst
    # comes, so X gets no ACK of the burst: at the old rate the 100 frames need about 2 s, but their age is only about
    # 0.2 s (mark 0.5 s). The forward link is the only link of X to Y. The test reads the lag and the count of time lags
    # of X while Y sleeps, when the age of the burst is above 1/8 of the mark: an old rate gives a lag of about 2 s and
    # a time lag then. After the sleep the count depends on the host: if Y starts the sleep after it applied the first
    # frames of the burst, the stop comes between two ACKs of one busy period, and the rate counts it as apply time.
    test {MM flow: a single write after an idle time does not keep the old rate of an upstream} {
        set yport [srv 0 port]
        $X config set multi-master-flow-max-lag 500
        $Y config set multi-master-apply-delay 20000
        for {set i 0} {$i < 30} {incr i} {
            $X incr q:k
            after 10
        }
        wait_for_condition 100 20 {[$Y get q:k] == 30 && [mmf_upstream_field $X $yport replay_pending_frames] == 0} else {
            fail "no catch up"
        }
        $Y config set multi-master-apply-delay 0
        set tl [mmf_info $X mm_flow_time_lags]
        after 800
        $X incr q:l
        wait_for_condition 100 10 {[$Y get q:l] == 1 && [mmf_upstream_field $X $yport replay_pending_frames] == 0} else {
            fail "no single write"
        }
        after 800
        set sleeper [mmf_sleep 0 0.2]
        after 20
        assert_equal 100 [mmf_read_all [mmf_writes -1 100 {incr q:m}] 100]
        wait_for_condition 50 10 {[mmf_info $X mm_flow_link_lag_ms] >= 100} else {fail "the burst does not wait for Y"}
        set info [$X info multimaster]
        $sleeper read
        $sleeper close
        assert_lessthan [getInfoProperty $info mm_flow_link_lag_ms] 500
        assert_equal $tl [getInfoProperty $info mm_flow_time_lags]
        wait_for_condition 100 20 {[$Y get q:m] == 100 && [mmf_info $X mm_flow_holding] == 0} else {fail "no catch up"}
    }

    test {MM flow: a multi-master replica acknowledges the stream each few ms while it applies it} {
        set xport [srv -1 port]
        $Y config set multi-master-flow-max-lag 0
        $X config set multi-master-apply-delay 20000
        set acks {}
        for {set i 0} {$i < 10} {incr i} {
            $Y incr q:k
            after 50
            lappend acks [mmf_replica_ack $Y $xport]
        }
        $X config set multi-master-apply-delay 0
        $Y config set multi-master-flow-max-lag 500
        assert_morethan [llength [lsort -unique $acks]] 6
    }

    test {MM flow: a peer replica that comes online again is not held for the stream that it missed} {
        set xport [srv -1 port]
        $Y config set multi-master-flow-max-lag 200
        set tl [mmf_info $Y mm_flow_time_lags]
        $X client kill type master
        for {set i 0} {$i < 20} {incr i} {
            $Y incr q:o
            after 25
        }
        wait_for_condition 100 50 {[mmf_replica_ack $Y $xport] ne {} && [$X get q:o] == 20} else {fail "X did not come back"}
        after 100
        assert_equal $tl [mmf_info $Y mm_flow_time_lags]
        $Y config set multi-master-flow-max-lag 500
    }
}
}

# A leaf node X whose queue to its primary Y dropped frames that it did not send (rreplay-pending-max-entries, here
# frames of another origin that X relays while its links to Y are down) needs a full sync of Y from X: X sends no more
# frames on that queue and empties it when it asks Y to merge. Its client writes do not get MMQUEUEFULL: no ACK can
# empty the queue, and the merge of Y brings the writes. The link of X to Y does not connect again (Y refuses AUTH), so
# the relay hold of X stops the link of the frames only MM_FLOW_RECONNECT_MS, and the link gets the MMHOLD requests of
# the guard of X in that time.
# The link can be up for a moment before Y refuses the password: the drops of sent frames count when it stops.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set X [srv -1 client]
    set Y [srv 0 client]
    foreach n [list $X $Y] { $n select 9 }
    $X replicaof add [srv 0 host] [srv 0 port]
    wait_for_condition 300 100 {[mmf_info $X active_upstream_runtime_links] == 1} else {fail "the link did not connect"}
    $X set d:ready 1
    wait_for_condition 100 100 {[$Y get d:ready] eq {1}} else {fail "no replication"}

    test {MM flow: a client write on a leaf node does not get MMQUEUEFULL when the queue of its primary dropped frames and waits for a full sync} {
        $X config set rreplay-pending-max-entries 10
        $Y config set requirepass mmflowpass
        $X client kill type master
        $Y client kill type normal skipme yes
        wait_for_condition 100 50 {[mmf_info $X active_upstream_runtime_links] == 0} else {fail "the links of X to Y did not stop"}
        set link [valkey_deferring_client -1]
        foreach cmd [list {select 9} {replconf capa rreplay-peer}] {
            $link {*}$cmd
            assert_equal OK [$link read]
        }
        set ts [clock microseconds]
        for {set i 1} {$i <= 20} {incr i} { $link rreplay 7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c 9 $i [expr {$ts + $i}] SET d:r:$i v }
        for {set i 1} {$i <= 20} {incr i} {
            set r [$link read]
            while {[string match "MMHOLD *" $r]} { set r [$link read] }
            assert_equal $i $r
        }
        $link close
        wait_for_condition 100 50 {[mmf_info $X upstream_runtime_replay_pending_dropped] > 0} else {fail "X dropped no frame"}
        assert_equal OK [$X set d:after ok]
        assert_equal 1 [$X incr d:c]
        $Y config set requirepass ""
        wait_for_condition 300 100 {[$Y get d:after] eq {ok} && [$Y get d:c] == 1 && [$Y get d:r:20] eq {v}} else {
            fail "Y did not get the writes of X: [$X info replication] [mmf_upstream_field $X [srv 0 port] replay_fullsync_required]"
        }
        $X config set rreplay-pending-max-entries 50000
    }
}
}

# The flow control holds the client writes, not the frames of other origins that a node relays. Here S sends 60 writes
# in one pipeline to X, and X relays them to Y while its forward link to Y is down (it connects again): the queue of X
# to Y passed rreplay-pending-max-entries (40), dropped frames that it did not send, and Y needed a full sync from X.
# Now X stops the input of the link of S at 3/4 of the limit while the queue can drain (the link connects again in
# MM_FLOW_RECONNECT_MS), and goes on when the ACKs of Y bring the queue below half of the limit.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set S [srv -2 client]
    set X [srv -1 client]
    set Y [srv 0 client]
    set yport [srv 0 port]
    foreach n [list $S $X $Y] { $n select 9 }
    $X replicaof add [srv 0 host] $yport
    wait_for_condition 300 100 {[mmf_info $X active_upstream_runtime_links] == 1} else {fail "the link of X did not connect"}
    $S replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 300 100 {[mmf_info $S active_upstream_runtime_links] == 1} else {fail "the link of S did not connect"}
    $S set e:ready 1
    wait_for_condition 100 100 {[$Y get e:ready] eq {1}} else {fail "X does not relay the writes of S to Y"}

    test {MM flow: relayed frames wait near rreplay-pending-max-entries of a forward link that connects again, without a drop or a full sync} {
        $X config set rreplay-pending-max-entries 40
        set full [s -1 sync_full]
        $Y config set requirepass mmflowpass
        $X client kill type master
        $Y client kill type normal skipme yes
        wait_for_condition 100 50 {[mmf_info $X active_upstream_runtime_links] == 0} else {fail "the links of X to Y did not stop"}
        set ws [mmf_writes -2 60 {set e:r:@ v}]
        wait_for_condition 100 20 {[mmf_upstream_field $X $yport replay_pending_frames] >= 30} else {
            fail "X did not queue the frames of S: [mmf_upstream_field $X $yport replay_pending_frames]"
        }
        after 200
        assert_equal 0 [mmf_upstream_field $X $yport replay_pending_dropped]
        assert_equal 1 [mmf_info $X mm_flow_relay_holding]
        $Y config set requirepass ""
        assert_equal OK [mmf_read_all $ws 60]
        wait_for_condition 200 50 {[$Y get e:r:59] eq {v} && [mmf_info $X mm_flow_relay_holding] == 0} else {
            fail "Y did not get the writes of S: [$X info multimaster]"
        }
        for {set i 0} {$i < 60} {incr i} { assert_equal v [$Y get e:r:$i] }
        assert_equal 0 [mmf_upstream_field $X $yport replay_pending_dropped]
        assert_equal 0 [mmf_upstream_field $X $yport replay_fullsync_requests]
        assert_equal 0 [mmf_info $X upstream_runtime_replay_pending_dropped]
        assert_equal $full [s -1 sync_full]
        assert_morethan [mmf_info $X mm_flow_relay_holds] 0
        $X config set rreplay-pending-max-entries 50000
    }
}
}
}

# REPLICAOF REMOVE of an upstream sends the frames of other origins in its queue to the other upstreams at one time:
# the flow control cannot hold them. Here the queues of X to Y and to Z have 25 frames of another origin each (the links
# are down), and X removes Z: its 25 frames went into the queue to Y (limit 40), which dropped frames that it did not
# send and needed a full sync of Y. Now they wait for room in that queue and go in while the queue is below 3/4 of its
# limit, as the ACKs of Y empty it.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set X [srv -2 client]
    set Y [srv -1 client]
    set Z [srv 0 client]
    set yport [srv -1 port]
    foreach n [list $X $Y $Z] { $n select 9 }
    $X replicaof add [srv -1 host] $yport
    $X replicaof add [srv 0 host] [srv 0 port]
    wait_for_condition 300 100 {[mmf_info $X active_upstream_runtime_links] == 2} else {fail "the links of X did not connect"}
    $X set h:ready 1
    wait_for_condition 100 100 {[$Y get h:ready] eq {1} && [$Z get h:ready] eq {1}} else {fail "no replication"}

    test {MM flow: the queue of a removed upstream waits for room in the queues of the other upstreams, without a drop or a full sync} {
        $X config set rreplay-pending-max-entries 40
        set full [s -2 sync_full]
        foreach n [list $Y $Z] { $n config set requirepass mmflowpass }
        $X client kill type master
        foreach n [list $Y $Z] { $n client kill type normal skipme yes }
        wait_for_condition 100 50 {[mmf_info $X active_upstream_runtime_links] == 0} else {fail "the links of X did not stop"}
        set link [valkey_deferring_client -2]
        foreach cmd [list {select 9} {replconf capa rreplay-peer}] {
            $link {*}$cmd
            assert_equal OK [$link read]
        }
        set ts [clock microseconds]
        for {set i 1} {$i <= 25} {incr i} { $link RREPLAY 7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d 9 $i [expr {$ts + $i}] SET h:r:$i v }
        for {set i 1} {$i <= 25} {incr i} { assert_equal $i [$link read] }
        $link close
        assert_equal 25 [mmf_upstream_field $X $yport replay_pending_frames]
        assert_equal 25 [mmf_upstream_field $X [srv 0 port] replay_pending_frames]
        $X replicaof remove [srv 0 host] [srv 0 port]
        assert_equal 0 [mmf_upstream_field $X $yport replay_pending_dropped]
        assert_equal 30 [mmf_upstream_field $X $yport replay_pending_frames]
        assert_equal 20 [mmf_info $X mm_relay_waiting]
        $Y config set requirepass ""
        wait_for_condition 200 50 {[mmf_info $X mm_relay_waiting] == 0 && [mmf_upstream_field $X $yport replay_pending_frames] == 0} else {
            fail "the frames of Z did not reach Y: [$X info multimaster]"
        }
        assert_equal v [$Y get h:r:25]
        assert_equal 0 [mmf_upstream_field $X $yport replay_pending_dropped]
        assert_equal 0 [mmf_upstream_field $X $yport replay_fullsync_requests]
        assert_equal $full [s -2 sync_full]
        $Z config set requirepass ""
        $X config set rreplay-pending-max-entries 50000
    }
}
}
}

# A forward link that stays down longer than the relay hold (MM_FLOW_RECONNECT_MS, here Y is stopped): the hold ends,
# and the queue drops frames that it did not send. Its peer then needs a merge from this node, which brings each frame
# of the queue. Before, the queue kept rreplay-pending-max-entries frames that it never sent until the link came back.
# Now it stops at once: its frames go, its hold ends, it takes no new frames, and the peer gets all writes by the merge
# when its link is up.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set S [srv -2 client]
    set X [srv -1 client]
    set Y [srv 0 client]
    set yport [srv 0 port]
    foreach n [list $S $X $Y] { $n select 9 }
    $X replicaof add [srv 0 host] $yport
    wait_for_condition 300 100 {[mmf_info $X active_upstream_runtime_links] == 1} else {fail "the link of X did not connect"}
    $S replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 300 100 {[mmf_info $S active_upstream_runtime_links] == 1} else {fail "the link of S did not connect"}
    $S set l:ready 1
    wait_for_condition 100 100 {[$Y get l:ready] eq {1}} else {fail "X does not relay the writes of S to Y"}

    test {MM flow: the queue of a forward link that is down longer than the relay hold stops at its first drop, and the peer gets all writes by a merge} {
        $X config set rreplay-pending-max-entries 40
        catch {$Y shutdown nosave}
        wait_for_condition 100 50 {[mmf_info $X active_upstream_runtime_links] == 0} else {fail "the links of X to Y did not stop"}
        set ws [mmf_writes -2 60 {set l:r:@ v}]
        wait_for_condition 100 20 {[mmf_info $X mm_flow_relay_holding] == 1} else {fail "the queue of X to Y does not hold"}
        wait_for_condition 100 100 {[mmf_upstream_field $X $yport replay_pending_dropped] > 0} else {
            fail "the queue of X to Y did not drop frames after the hold: [mmf_upstream_field $X $yport replay_pending_frames]"
        }
        assert_equal 1 [mmf_upstream_field $X $yport replay_fullsync_required]
        assert_equal 0 [mmf_upstream_field $X $yport replay_pending_frames]
        assert_equal 0 [mmf_info $X mm_flow_relay_holding]
        assert_equal OK [mmf_read_all $ws 60]
        assert_equal 0 [mmf_upstream_field $X $yport replay_pending_frames]
        restart_server 0 true false
        set Y [srv 0 client]
        $Y select 9
        wait_for_condition 200 100 {[$Y get l:r:59] eq {v} && [$Y get l:r:0] eq {v}} else {
            fail "Y did not get the writes of S by a merge: [$X info multimaster]"
        }
        for {set i 0} {$i < 60} {incr i} { assert_equal v [$Y get l:r:$i] }
        assert_equal 0 [mmf_upstream_field $X $yport replay_fullsync_required]
        assert_morethan [mmf_upstream_field $X $yport replay_fullsync_requests] 0
        $X config set rreplay-pending-max-entries 50000
    }
}
}
}

# An upstream whose queue lost frames of other origins goes (REPLICAOF REMOVE) before its repair: this node was maybe
# the only path of these frames to its other upstreams. Here the frames of an origin come to X on a link with the
# origin ID of Z (the frames do not go back to Z), so only the queue of X to Y (Y is stopped) gets them. It drops them
# after the relay hold, and X removes Y. Before, Z got only the frames that the queue still had; now Z merges from X.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set X [srv -2 client]
    set Y [srv -1 client]
    set Z [srv 0 client]
    set yport [srv -1 port]
    set zport [srv 0 port]
    foreach n [list $X $Y $Z] { $n select 9 }
    $X replicaof add [srv -1 host] $yport
    $X replicaof add [srv 0 host] $zport
    wait_for_condition 300 100 {[mmf_info $X active_upstream_runtime_links] == 2} else {fail "the links of X did not connect"}
    $X set m:ready 1
    wait_for_condition 100 100 {[$Y get m:ready] eq {1} && [$Z get m:ready] eq {1}} else {fail "no replication"}

    test {MM flow: an upstream that goes before its repair with lost frames of other origins makes the other upstreams merge from this node} {
        $X config set rreplay-pending-max-entries 40
        catch {$Y shutdown nosave}
        wait_for_condition 100 50 {[mmf_info $X active_upstream_runtime_links] == 1} else {fail "the links of X to Y did not stop"}
        set link [mmf_peer_link -2 [mmf_info $Z mm_origin_id]]
        set ts [clock microseconds]
        for {set i 1} {$i <= 60} {incr i} { $link RREPLAY 7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e 9 $i [expr {$ts + $i}] SET m:r:$i v }
        for {set i 1} {$i <= 60} {incr i} {
            set r [$link read]
            while {[string match "MMHOLD *" $r]} { set r [$link read] }
            assert_equal $i $r
        }
        $link close
        assert_morethan [mmf_upstream_field $X $yport replay_pending_dropped] 0
        assert_equal {} [$Z get m:r:1]
        $X replicaof remove [srv -1 host] $yport
        wait_for_condition 200 100 {[$Z get m:r:1] eq {v} && [$Z get m:r:60] eq {v}} else {
            fail "Z did not get the frames that the queue of Y lost: [$X info multimaster]"
        }
        for {set i 1} {$i <= 60} {incr i} { assert_equal v [$Z get m:r:$i] }
        restart_server -1 true false
        $X config set rreplay-pending-max-entries 50000
    }
}
}
}

# The apply lag of a link (multi-master-flow-max-lag): a few frames that a peer applies slowly hold the writes, long
# before their count is near the size mark. multi-master-apply-delay makes each frame slow to apply on B.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    set bport [srv 0 port]
    foreach n [list $A $B] { $n select 9 }
    mmf_mesh [list [list $A [srv -1 host] [srv -1 port]] [list $B [srv 0 host] [srv 0 port]]]
    wait_for_condition 300 100 {
        [mmf_info $A active_upstream_runtime_links] == 1 && [mmf_info $B active_upstream_runtime_links] == 1
    } else {
        fail "the mesh did not connect"
    }
    $A set l:ready 1
    wait_for_condition 100 100 {[$B get l:ready] eq {1}} else {fail "no replication"}
    $A config set multi-master-flow-max-lag 200

    test {MM flow: a node holds client writes when a few frames wait longer than multi-master-flow-max-lag for a peer} {
        set tl [mmf_info $A mm_flow_time_lags]
        set sl [mmf_info $A mm_flow_size_lags]
        set sleeper [mmf_sleep 0 1.5]
        after 100
        assert_equal 5 [mmf_read_all [mmf_writes -1 5 {incr l:a}] 5]
        wait_for_condition 50 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold"}
        assert_equal time [mmf_info $A mm_flow_lag_reason]
        assert_match "* *:$bport" [mmf_info $A mm_flow_lag_link]
        assert_morethan [mmf_info $A mm_flow_time_lags] $tl
        assert_equal $sl [mmf_info $A mm_flow_size_lags]
        assert_morethan_equal [mmf_info $A mm_flow_link_lag_ms] 200
        assert_morethan_equal [mmf_upstream_field $A $bport replay_lag_ms] 200
        assert_lessthan [mmf_upstream_field $A $bport replay_pending_frames] 10
        set postponed [mmf_info $A mm_flow_postponed]
        set t0 [clock milliseconds]
        set wa [mmf_writes -1 1 {incr l:a}]
        wait_for_condition 50 20 {[mmf_info $A mm_flow_postponed] > $postponed} else {fail "the write does not wait"}
        assert_equal 6 [mmf_read_all $wa 1]
        assert_morethan [expr {[clock milliseconds] - $t0}] 500
        $sleeper read
        $sleeper close
        wait_for_condition 100 50 {[mmf_info $A mm_flow_holding] == 0 && [$B get l:a] == 6} else {fail "no catch up"}
        assert_equal 0 [mmf_info $A mm_flow_stalls]
    }

    test {MM flow: the time that a peer needs for the frames without ACK holds the writes before the oldest frame is old} {
        $B config set multi-master-apply-delay 10000
        for {set i 1} {$i <= 3} {incr i} {
            assert_equal [expr {$i * 10}] [mmf_read_all [mmf_writes -1 10 {incr l:w}] 10]
            wait_for_condition 200 20 {
                [mmf_upstream_field $A $bport replay_pending_frames] == 0 && [mmf_info $A mm_flow_holding] == 0
            } else {
                fail "no warm up"
            }
        }
        set wa [valkey_deferring_client -1]
        $wa select 9
        $wa read
        set maxp 0
        set trace {}
        for {set i 1} {$i <= 15} {incr i} {
            for {set j 0} {$j < 10} {incr j} { $wa incr l:p }
            $wa flush
            after 10
            set p [mmf_upstream_field $A $bport replay_pending_frames]
            if {$p > $maxp} { set maxp $p }
            lappend trace "$p/[mmf_upstream_field $A $bport replay_lag_ms]/[mmf_info $A mm_flow_holding]"
            for {set j 0} {$j < 10} {incr j} { set v [$wa read] }
            assert_equal [expr {$i * 10}] $v
        }
        $B config set multi-master-apply-delay 0
        $wa close
        assert_lessthan $maxp 60 "pending/lag/holding: $trace"
        wait_for_condition 100 50 {[$B get l:p] == 150 && [mmf_info $A mm_flow_holding] == 0} else {fail "no catch up"}
    }

    # B first applies a burst slowly (1 ms for each frame), then fast. A has two links to B (the stream and the forward
    # link), and the lower apply lag counts; each link can have an old rate, also from earlier tests. An old rate has no
    # new sample for more than 1 s when the next burst comes, so A forgets it, also if a single write (its ACK is not a
    # sample: the first ACK of a busy period) came 0.8 s before the burst. B sleeps 0.2 s when the burst
    # comes, so A gets no ACK of the burst and no current rate while the oldest frame is older than 1/8 of the mark (the
    # time that B needs at its old rate counts from there): only the age (about 0.2 s) counts, below the mark of 0.5 s.
    # At the old rate the 1000 frames need about 2 s. Fixed times and no apply time near the mark: the result does not
    # depend on the speed of the host or on the earlier tests.
    test {MM flow: a peer that applies fast again after an idle time is not judged by its old rate} {
        $A config set multi-master-flow-max-lag 500
        $B config set multi-master-apply-delay 1000
        assert_equal 300 [mmf_read_all [mmf_writes -1 300 {incr l:g}] 300]
        wait_for_condition 200 20 {
            [$B get l:g] == 300 && [mmf_upstream_field $A $bport replay_pending_frames] == 0
        } else {
            fail "no catch up"
        }
        $B config set multi-master-apply-delay 0
        set tl [mmf_info $A mm_flow_time_lags]
        after 800
        $A incr l:s
        wait_for_condition 100 10 {
            [$B get l:s] == 1 && [mmf_upstream_field $A $bport replay_pending_frames] == 0
        } else {
            fail "no single write"
        }
        after 800
        set sleeper [mmf_sleep 0 0.2]
        after 20
        assert_equal 1000 [mmf_read_all [mmf_writes -1 1000 {incr l:f}] 1000]
        wait_for_condition 50 10 {[mmf_info $A mm_flow_link_lag_ms] >= 100} else {fail "the burst does not wait for B"}
        $sleeper read
        $sleeper close
        wait_for_condition 100 20 {[$B get l:f] == 1000 && [mmf_info $A mm_flow_holding] == 0} else {fail "no catch up"}
        assert_equal $tl [mmf_info $A mm_flow_time_lags]
    }

    test {MM flow: with multi-master-flow-max-lag 0 the apply lag does not hold the writes} {
        $A config set multi-master-flow-max-lag 0
        set tl [mmf_info $A mm_flow_time_lags]
        set sleeper [mmf_sleep 0 1]
        after 100
        assert_equal 5 [mmf_read_all [mmf_writes -1 5 {incr l:z}] 5]
        after 400
        assert_equal 0 [mmf_info $A mm_flow_holding]
        assert_equal $tl [mmf_info $A mm_flow_time_lags]
        assert_equal 10 [mmf_read_all [mmf_writes -1 5 {incr l:z}] 5]
        $sleeper read
        $sleeper close
        $A config set multi-master-flow-max-lag 500
        wait_for_condition 100 50 {[$B get l:z] == 10} else {fail "no catch up"}
    }
}
}

# A small repl-backlog-size (16 KB) gives a small size mark for the stream to a peer replica (8 KB). The size counts
# only the bytes that the replica did not get: the memory of a block of the replication buffer (16 KB) is more than
# the mark also when the replica got all the stream, and its ACKs keep the link from a stall, so both nodes held the
# writes for ever. The 10 writes of 1 KB go in one buffer, so they come in one read: the bytes that A did not try to
# send yet (more than the mark before the writes of the event loop turn) are no size lag.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-backlog-size 16384}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-backlog-size 16384}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] { $n select 9 }
    mmf_mesh [list [list $A [srv -1 host] [srv -1 port]] [list $B [srv 0 host] [srv 0 port]]]
    wait_for_condition 300 100 {
        [mmf_info $A active_upstream_runtime_links] == 1 && [mmf_info $B active_upstream_runtime_links] == 1 &&
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
    } else {
        fail "the mesh did not connect"
    }

    test {MM flow: the size of the stream to a peer replica is the bytes that it did not get} {
        set sl [expr {[mmf_info $A mm_flow_size_lags] + [mmf_info $B mm_flow_size_lags]}]
        set pad [string repeat x 1000]
        set w [valkey_deferring_client -1]
        $w select 9
        $w read
        set buf {}
        for {set i 0} {$i < 10} {incr i} { append buf "*3\r\n\$3\r\nset\r\n\$[string length s:$i]\r\ns:$i\r\n\$1000\r\n$pad\r\n" }
        fconfigure [$w channel] -buffersize 65536
        $w write $buf
        $w flush
        wait_for_condition 100 50 {[$B get s:9] eq $pad} else {
            $w close
            fail "the writes wait: [mmf_info $A mm_flow_lag_link] [mmf_info $B mm_flow_lag_link]"
        }
        assert_equal OK [mmf_read_all $w 10]
        after 300
        assert_equal 0 [mmf_info $A mm_flow_holding]
        assert_equal 0 [mmf_info $B mm_flow_holding]
        assert_equal $sl [expr {[mmf_info $A mm_flow_size_lags] + [mmf_info $B mm_flow_size_lags]}]
        set w [mmf_writes -1 5 {set s:w @}]
        wait_for_condition 50 10 {[$B get s:w] eq {4}} else {
            $w close
            fail "the writes wait: [mmf_info $A mm_flow_lag_link] [mmf_info $B mm_flow_lag_link]"
        }
        assert_equal OK [mmf_read_all $w 5]
    }
}
}

# B loads its data (DEBUG RELOAD, 3000 keys with key-load-delay 1000 us: about 3 s) while A writes. A node that loads
# does not read the frames of its links: it tells its direct peers each 500 ms, and at the end of the load. A does not
# hold its client writes for its links to B. With blink "forward" only A replicates from B (the forward link of A, the
# notice comes as +MMHOLD), with "stream" only B replicates from A (the replication stream of A to B, the notice comes
# as REPLCONF mm-hold on the forward link of B). DEBUG RELOAD saves the RDB first. B applies nothing during the save and
# sends no notice, so A can hold if the save takes longer than multi-master-flow-max-lag (a busy disk): the test counts
# from the time when A has the notice of the load and does not hold.
proc mmf_load_writes {A B bidx} {
    $B config set key-load-delay 1000
    $B config set loading-process-events-interval-bytes 1024
    set rd [valkey_deferring_client $bidx]
    $rd debug reload
    wait_for_condition 100 100 {[s $bidx loading] == 1} else {fail "B does not load"}
    wait_for_condition 100 5 {[mmf_info $A mm_flow_loading_peers] == 1 && [mmf_info $A mm_flow_holding] == 0} else {
        fail "A holds during the load of B: loading peers [mmf_info $A mm_flow_loading_peers], lag of [mmf_info $A mm_flow_lag_link]"
    }
    set postponed [mmf_info $A mm_flow_postponed]
    set stalls [mmf_info $A mm_flow_stalls]
    set t0 [clock milliseconds]
    set n 0
    set maxw 0
    while {[clock milliseconds] - $t0 < 2600} {
        set t [clock milliseconds]
        $A incr ld:w
        incr n
        set w [expr {[clock milliseconds] - $t}]
        if {$w > $maxw} { set maxw $w }
        after 2
    }
    assert_equal 1 [s $bidx loading]
    assert_equal 1 [mmf_info $A mm_flow_loading_peers]
    assert_equal OK [$rd read]
    $rd close
    set t1 [clock milliseconds]
    wait_for_condition 100 10 {[mmf_info $A mm_flow_loading_peers] == 0} else {fail "A did not get the end of the load"}
    assert_lessthan [expr {[clock milliseconds] - $t1}] 500
    $B config set key-load-delay 0
    $B config set loading-process-events-interval-bytes 2097152
    wait_for_condition 200 50 {[$B get ld:w] eq [$A get ld:w]} else {fail "B did not apply the writes of A"}
    assert_lessthan $maxw 300
    assert_equal $postponed [mmf_info $A mm_flow_postponed]
    assert_equal $stalls [mmf_info $A mm_flow_stalls]
    return $n
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B_host [srv 0 host]
    set B_port [srv 0 port]
    foreach n [list $A $B] { $n select 9 }
    $B debug populate 3000 ld:pre 10
    $A config set multi-master-flow-max-lag 200

    test {MM flow: a node does not hold client writes for a forward link to a peer that loads its data} {
        $A replicaof add $B_host $B_port
        wait_for_condition 300 100 {[mmf_info $A active_upstream_runtime_links] == 1 && [status $A master_link_status] eq {up}} else {
            fail "the link did not connect"
        }
        $A set ld:ready 1
        wait_for_condition 100 100 {[$B get ld:ready] eq {1}} else {fail "no replication"}
        assert_morethan [mmf_load_writes $A $B 0] 100
        $A replicaof remove $B_host $B_port
    }

    test {MM flow: a node does not hold client writes for the stream to a peer replica that loads its data} {
        $B replicaof add $A_host $A_port
        wait_for_condition 300 100 {[mmf_info $B active_upstream_runtime_links] == 1 && [status $B master_link_status] eq {up}} else {
            fail "the link did not connect"
        }
        $A incr ld:w
        wait_for_condition 100 100 {[$B get ld:w] eq [$A get ld:w] && [mmf_replica_ack $A $B_port] ne {}} else {fail "no replication"}
        assert_morethan [mmf_load_writes $A $B 0] 100
    }

    # A holds for B, which applies slowly. A load notice of B (here from a test client on a peer link) ends the hold at
    # once, not after the stall time. A notice for a longer time than 2 s ends after 2 s.
    test {MM flow: a load notice of a peer ends a hold for its links at once, and ends after 2 s without a new notice} {
        set origin [status $B mm_origin_id]
        set stalls [mmf_info $A mm_flow_stalls]
        $B config set multi-master-apply-delay 20000
        assert_equal 30 [mmf_read_all [mmf_writes -1 30 {incr ld:h}] 30]
        wait_for_condition 50 10 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold"}
        set link [mmf_peer_link -1 [string repeat 9 40]]
        $link replconf mm-hold 0:1 mm-hold-id $origin:[clock microseconds] mm-hold-load 60000
        wait_for_condition 20 10 {[mmf_info $A mm_flow_holding] == 0} else {fail "A holds after the load notice"}
        assert_equal 1 [mmf_info $A mm_flow_loading_peers]
        assert_equal $stalls [mmf_info $A mm_flow_stalls]
        after 1500
        assert_equal 1 [mmf_info $A mm_flow_loading_peers]
        wait_for_condition 100 10 {[mmf_info $A mm_flow_loading_peers] == 0} else {fail "the notice does not end"}
        $link close
        $B config set multi-master-apply-delay 0
        wait_for_condition 100 50 {[$B get ld:h] == 30} else {fail "no catch up"}
    }
}
}

# The round trip of a link is not apply time of the peer. A proxy in front of B adds 75 ms in each direction, and B
# does not replicate from A, so the forward link is the only link of A to B. The delay is set before the link connects:
# the round trip of the link is the lowest time from a send to its ACK. A steady flow of single frames (one each 60 ms,
# about 3 frames on the way) comes before a burst of 150 frames: B applies each frame fast, so the burst does not hold
# the writes. A rate that counted the time from the previous ACK would be one frame each 60 ms (the send interval) and
# would project the burst to about 9 s.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] { $n select 9 }
    set proxy [mm_net_proxy 0]
    mm_net_control $proxy "delay 75"
    $A replicaof add 127.0.0.1 [dict get $proxy proxy_port]
    wait_for_condition 300 100 {[mmf_info $A active_upstream_runtime_links] == 1} else {
        fail "the link did not connect"
    }
    $A set d:ready 1
    wait_for_condition 100 100 {[$B get d:ready] eq {1}} else {fail "no replication"}
    $A config set multi-master-flow-max-lag 1000

    test {MM flow: the round trip of a link does not count as apply time of the peer} {
        set p [valkey 127.0.0.1 [dict get $proxy proxy_port]]
        set t0 [clock milliseconds]
        assert_equal PONG [$p ping]
        assert_morethan_equal [expr {[clock milliseconds] - $t0}] 150
        $p close
        set tl [mmf_info $A mm_flow_time_lags]
        set postponed [mmf_info $A mm_flow_postponed]
        for {set i 0} {$i < 40} {incr i} {
            $A incr d:t
            after 60
        }
        assert_equal 150 [mmf_read_all [mmf_writes -1 150 {incr d:b}] 150]
        wait_for_condition 100 50 {[$B get d:b] == 150 && [$B get d:t] == 40} else {fail "no catch up"}
        assert_equal $tl [mmf_info $A mm_flow_time_lags]
        assert_equal $postponed [mmf_info $A mm_flow_postponed]
    }

    mm_net_stop [list $proxy]
}
}

# A link that did not catch up holds again when its peer applies again, and a link near the limit that closes it holds
# the writes while its peer is alive: in a stall, in a load, and in a full sync with merge.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B_host [srv 0 host]
    set B_port [srv 0 port]
    foreach n [list $A $B] { $n select 9 }
    $A replicaof add $B_host $B_port
    wait_for_condition 300 100 {[mmf_info $A active_upstream_runtime_links] == 1 && [status $A master_link_status] eq {up}} else {
        fail "the link did not connect"
    }
    $A set g:ready 1
    wait_for_condition 100 100 {[$B get g:ready] eq {1}} else {fail "no replication"}

    # B stops for 2.5 s: the forward link of A stops to hold after 2 s. Then B applies the 70 frames (1 KB each, so B
    # reads them in several input batches) slowly: its ACKs come again, so the link holds the writes again, as a link in
    # catch-up: 40 more writes of A wait while their frames pass half of the frames that B acknowledged after it came
    # back, so the queue of the link does not grow above the 70 frames of the start.
    test {MM flow: a link that did not catch up holds the writes again when its peer applies again} {
        $A config set multi-master-flow-max-lag 0
        $A config set rreplay-pending-max-entries 100
        $B config set multi-master-apply-delay 30000
        set resumes [mmf_info $A mm_flow_resumes]
        set catchups [mmf_info $A mm_flow_catchups]
        set stalls [mmf_info $A mm_flow_stalls]
        set sleeper [mmf_sleep 0 2.5]
        after 100
        assert_equal OK [mmf_read_all [mmf_writes -1 70 [list set g:r:@ [string repeat r 1000]]] 70]
        assert_morethan [mmf_info $A mm_flow_stalls] $stalls
        wait_for_condition 100 20 {[mmf_info $A mm_flow_resumes] > $resumes && [mmf_info $A mm_flow_catchup_links] == 1} else {
            fail "the link does not catch up: [mmf_info $A mm_flow_resumes] [mmf_info $A mm_flow_catchup_links]"
        }
        assert_morethan [mmf_info $A mm_flow_catchups] $catchups
        set wa [mmf_writes -1 40 {incr g:c}]
        set maxq 0
        set held 0
        set t0 [clock milliseconds]
        while {[$B get g:c] ne {40} && [clock milliseconds] - $t0 < 20000} {
            set q [mmf_upstream_field $A $B_port replay_pending_frames]
            if {$q > $maxq} { set maxq $q }
            if {[mmf_info $A mm_flow_lag_reason] eq {catchup}} { set held 1 }
            after 5
        }
        assert_equal 40 [mmf_read_all $wa 40]
        assert_equal 1 $held
        assert_lessthan_equal $maxq 71
        $sleeper read
        $sleeper close
        $B config set multi-master-apply-delay 0
        wait_for_condition 200 50 {[mmf_info $A mm_flow_holding] == 0 && [$B exists g:r:69] == 1 && [$B get g:c] == 40} else {fail "no catch up"}
        assert_equal 0 [s 0 upstream_runtime_replay_pending_dropped]
        assert_equal 0 [mmf_info $A upstream_runtime_replay_pending_dropped]
        $A config set multi-master-flow-max-lag 500
        $A config set rreplay-pending-max-entries 50000
    }

    # B loads its data for about 3 s. Without the guard the forward link of A does not hold for a peer that loads, the
    # frames pass rreplay-pending-max-entries and A drops them (B then needs a full sync).
    test {MM flow: a forward link near rreplay-pending-max-entries holds the writes while its peer loads its data} {
        $B debug populate 3000 g:pre 10
        $A config set rreplay-pending-max-entries 40
        set guards [mmf_info $A mm_flow_guards]
        $B config set key-load-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        set rd [valkey_deferring_client 0]
        $rd debug reload
        wait_for_condition 100 10 {[s 0 loading] == 1} else {fail "B does not load"}
        set wa [mmf_writes -1 100 {incr g:l}]
        wait_for_condition 100 20 {[mmf_info $A mm_flow_guards] > $guards} else {fail "the link does not hold near its limit"}
        assert_equal 1 [s 0 loading]
        assert_equal OK [$rd read]
        $rd close
        assert_equal 100 [mmf_read_all $wa 100]
        $B config set key-load-delay 0
        $B config set loading-process-events-interval-bytes 2097152
        wait_for_condition 200 50 {[$B get g:l] == 100} else {fail "B did not apply the writes"}
        assert_equal 0 [mmf_info $A upstream_runtime_replay_pending_dropped]
        assert_equal 0 [mmf_info $A upstream_runtime_replay_fullsync_requests]
        $A config set rreplay-pending-max-entries 50000
        verify_log_message -1 "*near the limit that closes it*" 0
    }

    # B does a full sync with merge from A that loads for about 3 s, while A writes 10 MB. The limit of the replica
    # link on A is 4 MB: without the guard A closes the link of B, and B needs a new full sync.
    test {MM flow: the stream to a peer replica in a full sync with merge holds the writes near the output buffer limit} {
        $A replicaof remove $B_host $B_port
        $B replicaof add $A_host $A_port
        wait_for_condition 300 100 {[mmf_info $B active_upstream_runtime_links] == 1 && [status $B master_link_status] eq {up}} else {
            fail "the link did not connect"
        }
        $A debug populate 3000 g:apre 10
        $B incr g:f
        wait_for_condition 100 100 {[$A get g:f] eq {1}} else {fail "no replication"}
        $A config set repl-backlog-size 1mb
        $A config set client-output-buffer-limit "replica 4mb 0 0"
        $A config set multi-master-flow-max-lag 0
        set guards [mmf_info $A mm_flow_guards]
        set full [s -1 sync_full]
        $B replicaof remove $A_host $A_port
        $B config set key-load-delay 1000
        $B config set loading-process-events-interval-bytes 1024
        $B replicaof add $A_host $A_port
        wait_for_condition 200 10 {[s 0 loading] == 1} else {fail "B does not load"}
        set val [string repeat v 100000]
        set wa [mmf_writes -1 100 [list set g:big:@ $val]]
        wait_for_condition 100 50 {[mmf_info $A mm_flow_guards] > $guards} else {fail "the stream does not hold near the limit"}
        assert_equal OK [mmf_read_all $wa 100]
        $B config set key-load-delay 0
        $B config set loading-process-events-interval-bytes 2097152
        wait_for_condition 300 100 {[status $B master_link_status] eq {up} && [$B exists g:big:99] == 1} else {fail "B did not catch up"}
        assert_equal 0 [count_log_message -1 "output buffer limits"]
        assert_equal [expr {$full + 1}] [s -1 sync_full]
    }

    # Now the RDB of the full sync takes about 3 s to make on A (rdb-key-save-delay): B is not online yet, and its
    # heartbeats show that it is alive.
    test {MM flow: the stream to a peer replica that waits for the RDB of a full sync holds the writes near the output buffer limit} {
        set guards [mmf_info $A mm_flow_guards]
        set full [s -1 sync_full]
        set closed [count_log_message -1 "output buffer limits"]
        $B replicaof remove $A_host $A_port
        $A config set rdb-key-save-delay 1000
        $B replicaof add $A_host $A_port
        wait_for_condition 200 10 {[s -1 rdb_bgsave_in_progress] == 1} else {fail "A does not make the RDB"}
        set val [string repeat w 100000]
        set wa [mmf_writes -1 100 [list set g:rdb:@ $val]]
        wait_for_condition 100 50 {[mmf_info $A mm_flow_guards] > $guards} else {fail "the stream does not hold near the limit"}
        assert_equal 1 [s -1 rdb_bgsave_in_progress]
        assert_equal OK [mmf_read_all $wa 100]
        $A config set rdb-key-save-delay 0
        wait_for_condition 300 100 {[status $B master_link_status] eq {up} && [$B exists g:rdb:99] == 1} else {fail "B did not catch up"}
        assert_equal $closed [count_log_message -1 "output buffer limits"]
        assert_equal [expr {$full + 1}] [s -1 sync_full]
        $A config set client-output-buffer-limit "replica 256mb 64mb 60"
        $A config set multi-master-flow-max-lag 500
    }
}
}

# The primary B of A does a full sync with merge from C. The load of the RDB is short, then the merge of the logs of
# partial writes of both sides takes about 5 s (multi-master-merge-step-delay). B does not apply the frames of A during
# the full sync. The forward link of A to B holds the client writes of A near rreplay-pending-max-entries for all of the
# full sync, not only for the load of the RDB: the writes wait, without MMQUEUEFULL, and run when B applies again.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    foreach n [list $A $B $C] { $n select 9 }

    test {MM flow: a forward link near rreplay-pending-max-entries holds the writes while its peer merges a full sync} {
        foreach n [list $B $C] {
            $n debug mm-gc-pause 1
            $n set fm:s x
            $n eval {for i = 1, tonumber(ARGV[1]) do redis.call('APPEND', KEYS[1], 'y') end} 1 fm:s 25000
        }
        $A replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 300 100 {[mmf_info $A active_upstream_runtime_links] == 1 && [status $A master_link_status] eq {up}} else {
            fail "the link did not connect"
        }
        $A set fm:ready 1
        wait_for_condition 100 100 {[$B get fm:ready] eq {1}} else {fail "no replication"}
        $A config set multi-master-flow-max-lag 0
        $A config set rreplay-pending-max-entries 40
        set guards [mmf_info $A mm_flow_guards]
        $B config set multi-master-merge-step-delay 100000
        $B replicaof add [srv 0 host] [srv 0 port]
        wait_for_condition 500 10 {[mmf_info $B mm_merge_in_progress] == 1} else {fail "B does not merge"}
        set wa [mmf_writes -2 200 {incr fm:w}]
        set errors 0
        for {set i 0} {$i < 200} {incr i} {
            if {[catch {$wa read} e]} { incr errors }
        }
        $wa close
        assert_equal 0 $errors
        assert_morethan [mmf_info $A mm_flow_guards] $guards
        $B config set multi-master-merge-step-delay 0
        wait_for_condition 300 100 {[$B get fm:w] == 200} else {fail "B did not apply the writes"}
        assert_equal 0 [mmf_info $A upstream_runtime_replay_pending_dropped]
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    test {MM link slices: the frames that peer links kept during a load apply in slices of the event loop, and the node answers while they apply} {
        r select 9
        r debug populate 2000 pop 10
        r config set key-load-delay 1000
        r config set loading-process-events-interval-bytes 1024
        r config set multi-master-apply-delay 100
        set links {}
        for {set l 0} {$l < 16} {incr l} {
            set p [valkey_deferring_client]
            $p select 9
            $p read
            $p replconf capa rreplay-peer
            $p read
            lappend links $p
        }
        set slices [s mm_link_slices]
        set rd [valkey_deferring_client]
        $rd debug reload
        wait_for_condition 100 10 {[s loading] == 1} else {fail "the node does not load"}
        set t [expr {[clock microseconds] + 5000000}]
        set l 0
        foreach p $links {
            set origin [string repeat [format %x [expr {$l % 16}]] 40]
            for {set i 1} {$i <= 1250} {incr i} {$p rreplay $origin 9 $i [expr {$t + $i}] SET slice:k$l $i}
            $p flush
            incr l
        }
        set max 0
        set done 0
        set deadline [expr {[clock milliseconds] + 60000}]
        while {!$done} {
            if {[clock milliseconds] > $deadline} {fail "the frames of the peer links did not apply"}
            set t0 [clock milliseconds]
            catch {r ping}
            set dt [expr {[clock milliseconds] - $t0}]
            if {$dt > $max} {set max $dt}
            set done 1
            for {set l 0} {$l < 16} {incr l} {
                if {[catch {r get slice:k$l} v] || $v ne {1250}} {set done 0; break}
            }
        }
        assert_equal OK [$rd read]
        $rd close
        foreach p $links {
            for {set i 0} {$i < 1250} {incr i} {$p read}
            $p close
        }
        assert_morethan [s mm_link_slices] $slices
        if {!$::valgrind} { assert_lessthan $max 200 }
        r config set multi-master-apply-delay 0
        r config set key-load-delay 0
        r config set loading-process-events-interval-bytes 2097152
    }

    test {MM link slices: the rest of a sliced link applies without a wait for other events} {
        r select 9
        r debug populate 2000 rest 10
        r config set key-load-delay 1000
        r config set loading-process-events-interval-bytes 1024
        r config set multi-master-apply-delay 100
        set p [valkey_deferring_client]
        $p select 9
        $p read
        $p replconf capa rreplay-peer
        $p read
        set slices [s mm_link_slices]
        set rd [valkey_deferring_client]
        $rd debug reload
        wait_for_condition 100 10 {[s loading] == 1} else {fail "the node does not load"}
        set origin [string repeat e 40]
        set t [expr {[clock microseconds] + 5000000}]
        for {set i 1} {$i <= 20000} {incr i} {$p rreplay $origin 9 $i [expr {$t + $i}] SET rest:k $i}
        $p flush
        assert_equal OK [$rd read]
        set t0 [clock milliseconds]
        set deadline [expr {$t0 + 60000}]
        while {[r get rest:k] ne {20000}} {
            if {[clock milliseconds] > $deadline} {fail "the frames of the link did not apply"}
            after 500
        }
        set ms [expr {[clock milliseconds] - $t0}]
        $rd close
        for {set i 0} {$i < 20000} {incr i} {$p read}
        $p close
        assert_morethan [s mm_link_slices] [expr {$slices + 50}]
        if {$::verbose} {puts "rest of the link: $ms ms"}
        if {!$::valgrind} { assert_lessthan $ms 6000 }
        r config set multi-master-apply-delay 0
        r config set key-load-delay 0
        r config set loading-process-events-interval-bytes 2097152
    }
}

# A field of INFO multimaster of node n as a number (0 if it is not there).
proc mmf_count {n field} {
    set v [mmf_info $n $field]
    expr {$v eq {} ? 0 : $v}
}

# Wait until each node of the list is an online replica of its primary, has its forward links up and sees a closed mesh
# (no relays), and the frames of a write on each node applied on all nodes without a frame in a replay queue.
proc mmf_ref_ready {nodes key} {
    wait_for_condition 300 100 {
        [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[status $n master_link_status] eq {up} && [mmf_info $n active_upstream_runtime_links] == [llength $nodes] - 1 && [mmf_info $n mm_mesh_closed] == 1}}] 1]] == 0
    } else {
        fail "the mesh did not connect"
    }
    foreach n $nodes { $n incr $key }
    wait_for_condition 200 50 {
        [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[$n get $key] == [llength $nodes] && [status $n mm_pending_frames] == 0}}] 1]] == 0
    } else {
        fail "the writes of the nodes did not apply on all nodes"
    }
}

# A node that is the primary of a peer sends each own write once to it: the payload on the replication stream and a
# reference frame (MMREF) on the forward link, which keeps the replay queue, the ACK and the order of the link.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] { $n select 9 }
    mmf_mesh [list [list $A [srv -1 host] [srv -1 port]] [list $B [srv 0 host] [srv 0 port]]]
    mmf_ref_ready [list $A $B] r:ready

    test {MM ref: a closed mesh of 2 nodes sends each write once to the peer, the payload only on the stream} {
        foreach {W R widx} [list $A $B -1 $B $A 0] {
            set peer [mmf_count $R mm_rx_peer_frames]
            set refs [mmf_count $R mm_rx_ref_frames]
            set stream [mmf_count $R mm_rx_stream_frames]
            set sent [mmf_count $W mm_ref_sent]
            assert_equal 200 [mmf_read_all [mmf_writes $widx 200 [list incr r:once:$widx]] 200]
            wait_for_condition 100 50 {[$R get r:once:$widx] == 200 && [status $W mm_pending_frames] == 0} else {
                fail "the peer did not get and ACK the writes"
            }
            assert_equal 0 [expr {[mmf_count $R mm_rx_peer_frames] - $peer}]
            assert_equal 200 [expr {[mmf_count $R mm_rx_ref_frames] - $refs}]
            assert_equal 200 [expr {[mmf_count $W mm_ref_sent] - $sent}]
            assert_morethan_equal [expr {[mmf_count $R mm_rx_stream_frames] - $stream}] 200
        }
        assert_equal 0 [mmf_count $A mm_ref_fallbacks]
        assert_equal 0 [mmf_count $B mm_ref_fallbacks]
    }

    test {MM ref: an own frame is encoded one time for the stream, the forward link and its replay queue} {
        set enc [mmf_count $A mm_own_frame_encodes]
        set sent [mmf_count $A mm_ref_sent]
        assert_equal OK [mmf_read_all [mmf_writes -1 200 {mset r:enc:a:@ @ r:enc:b:@ x@}] 200]
        wait_for_condition 100 50 {[$B get r:enc:b:199] eq {x199} && [status $A mm_pending_frames] == 0} else {
            fail "the peer did not get and ACK the writes"
        }
        assert_equal 200 [expr {[mmf_count $A mm_own_frame_encodes] - $enc}]
        assert_equal 200 [expr {[mmf_count $A mm_ref_sent] - $sent}]
        assert_equal [$A dbsize] [$B dbsize]
        assert_equal OK [$A debug mm-digest-check]
        assert_equal [mmf_info $A mm_digest] [mmf_info $B mm_digest]
    }

    test {MM write path: a local write looks up the key state of each new key at most 10 times} {
        set cmd {mset}
        for {set k 0} {$k < 10} {incr k} { lappend cmd r:look:@:$k v@ }
        set before [mmf_count $A mm_key_state_lookups]
        assert_equal OK [mmf_read_all [mmf_writes -1 100 $cmd] 100]
        set per_key [expr {double([mmf_count $A mm_key_state_lookups] - $before) / 1000}]
        assert {$per_key > 0 && $per_key <= 10}
        wait_for_condition 100 50 {[$B get r:look:99:9] eq {v99} && [status $A mm_pending_frames] == 0} else {
            fail "the peer did not get and ACK the writes"
        }
        assert_equal [$A dbsize] [$B dbsize]
        assert_equal OK [$A debug mm-digest-check]
        assert_equal [mmf_info $A mm_digest] [mmf_info $B mm_digest]
        assert_equal [mmf_info $A mvcc_key_clock_entries] [mmf_info $B mvcc_key_clock_entries]
        assert_equal [mmf_info $A mvcc_key_tie_break_entries] [mmf_info $B mvcc_key_tie_break_entries]
    }

    test {MM write path: the epoch changes of a new key take one probe per tracked epoch and about one more} {
        wait_for_condition 100 50 {[mmf_count $A mm_epoch_tracked] > 0} else {
            fail "A has no tracked epoch"
        }
        set tracked [mmf_count $A mm_epoch_tracked]
        set probes [mmf_count $A mm_epoch_probes]
        set lookups [mmf_count $A mm_key_state_lookups]
        set cmd {mset}
        for {set k 0} {$k < 10} {incr k} { lappend cmd r:probe:@:$k v@ }
        assert_equal OK [mmf_read_all [mmf_writes -1 100 $cmd] 100]
        set probes [expr {double([mmf_count $A mm_epoch_probes] - $probes) / 1000}]
        set lookups [expr {double([mmf_count $A mm_key_state_lookups] - $lookups) / 1000}]
        assert_equal $tracked [mmf_count $A mm_epoch_tracked]
        assert {$probes >= $tracked && $probes <= $tracked + 2}
        assert {$lookups > 0 && $lookups <= 5}
        wait_for_condition 100 50 {[$B get r:probe:99:9] eq {v99} && [status $A mm_pending_frames] == 0} else {
            fail "the peer did not get and ACK the writes"
        }
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
        assert_equal [mmf_info $A mm_digest] [mmf_info $B mm_digest]
    }

    test {MM ref: no write is lost when the stream or the forward link of a peer drops under writes} {
        set w [mmf_writes -1 4000 {incr r:drop}]
        after 20
        $B client kill type master
        after 20
        $B client kill type normal skipme yes
        assert_equal 4000 [mmf_read_all $w 4000]
        set w [mmf_writes -1 1000 {incr r:drop}]
        after 5
        $A client kill type replica
        assert_equal 5000 [mmf_read_all $w 1000]
        wait_for_condition 200 50 {[$B get r:drop] == 5000 && [status $A mm_pending_frames] == 0} else {
            fail "B lost writes of A after the links dropped"
        }
        mmf_ref_ready [list $A $B] r:ready2
        set peer [mmf_count $B mm_rx_peer_frames]
        set refs [mmf_count $B mm_rx_ref_frames]
        assert_equal 100 [mmf_read_all [mmf_writes -1 100 {incr r:after}] 100]
        wait_for_condition 100 50 {[$B get r:after] == 100 && [status $A mm_pending_frames] == 0} else {
            fail "B did not get the writes after the switch"
        }
        assert_equal 0 [expr {[mmf_count $B mm_rx_peer_frames] - $peer}]
        assert_equal 100 [expr {[mmf_count $B mm_rx_ref_frames] - $refs}]
        wait_for_digest_match [list $A $B]
    }
}
}

# In a mesh of 3 nodes, a node that is the primary of the two others sends its writes once to each of them.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set aport [srv -2 port]
    foreach n [list $A $B $C] { $n select 9 }
    mmf_mesh [list [list $A [srv -2 host] $aport] [list $B [srv -1 host] [srv -1 port]] [list $C [srv 0 host] [srv 0 port]]]
    mmf_ref_ready [list $A $B $C] r:ready

    test {MM ref: a mesh of 3 nodes sends each write of the primary of the two others once to each} {
        assert_equal $aport [status $B master_port]
        assert_equal $aport [status $C master_port]
        set peer [lmap n [list $B $C] {mmf_count $n mm_rx_peer_frames}]
        set refs [lmap n [list $B $C] {mmf_count $n mm_rx_ref_frames}]
        assert_equal 300 [mmf_read_all [mmf_writes -2 300 {incr r:three}] 300]
        wait_for_condition 100 50 {[$B get r:three] == 300 && [$C get r:three] == 300 && [status $A mm_pending_frames] == 0} else {
            fail "B and C did not get and ACK the writes of A"
        }
        foreach n [list $B $C] p $peer r $refs {
            assert_equal 0 [expr {[mmf_count $n mm_rx_peer_frames] - $p}]
            assert_equal 300 [expr {[mmf_count $n mm_rx_ref_frames] - $r}]
        }
        wait_for_digest_match [list $A $B $C]
    }
}
}
}

# Write once on each node in rounds until a round sends want reference frames through via nodes (each node got
# +MMREFVIA from each peer that can take them), then wait until no frame is in a replay queue.
proc mmf_via_ready {nodes want key} {
    set got -1
    for {set round 1} {$round <= 50 && $got != $want} {incr round} {
        set before 0
        foreach n $nodes { incr before [mmf_count $n mm_ref_via_sent] }
        foreach n $nodes { $n incr $key }
        wait_for_condition 200 50 {
            [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[$n get $key] == $round * [llength $nodes] && [status $n mm_pending_frames] == 0 && [mmf_count $n mm_ref_waiting] == 0}}] 1]] == 0
        } else {
            fail "the writes of the warm up did not apply and get their ACK"
        }
        set got [expr {-$before}]
        foreach n $nodes { incr got [mmf_count $n mm_ref_via_sent] }
    }
    assert_equal $want $got
}

# Write n times on node idx (writer W) and return the growth of the payload frames on the forward links of the other
# nodes (a list in the order of others), after all nodes got the writes and W has no frame without ACK.
proc mmf_via_burst {nodes others W idx n key} {
    set peer [lmap o $others {mmf_count $o mm_rx_peer_frames}]
    assert_equal $n [mmf_read_all [mmf_writes $idx $n [list incr $key]] $n]
    wait_for_condition 200 50 {
        [llength [lsearch -all -inline -not -exact [lmap o $nodes {expr {[$o get $key] == $n}}] 1]] == 0 && [status $W mm_pending_frames] == 0
    } else {
        fail "the nodes did not get and ACK the writes on $key"
    }
    lmap o $others p $peer {expr {[mmf_count $o mm_rx_peer_frames] - $p}}
}

# In a full mesh of 3 nodes (primaries A->B, B->A, C->A), the stream of the primary of a node brings the writes of a
# third origin to it, so the origin sends a reference frame through that primary on its forward link. In the cycle of
# primaries A-B one node must get the payload from the origin (else none of them processes the frame).
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set nodes [list $A $B $C]
    foreach n $nodes { $n select 9 }
    mmf_mesh [list [list $A [srv -2 host] [srv -2 port]] [list $B [srv -1 host] [srv -1 port]] [list $C [srv 0 host] [srv 0 port]]]
    mmf_ref_ready $nodes r:ready

    test {MM ref via: a mesh of 3 nodes sends each write of a third origin with its payload once to a node outside the cycle of primaries} {
        assert_equal [srv -2 port] [status $C master_port]
        mmf_via_ready $nodes 2 r:warm
        set via [lmap n $nodes {mmf_count $n mm_ref_via_sent}]
        lassign [mmf_via_burst $nodes [list $A $C] $B -1 300 r:fromb] pa pc
        assert_equal 0 $pa
        assert_equal 0 $pc
        lassign [mmf_via_burst $nodes [list $A $B] $C 0 300 r:fromc] pa pb
        assert_equal 300 [expr {$pa + $pb}]
        assert_equal 300 [expr {[mmf_count $B mm_ref_via_sent] - [lindex $via 1]}]
        assert_equal 300 [expr {[mmf_count $C mm_ref_via_sent] - [lindex $via 2]}]
        foreach n $nodes {
            assert_equal 0 [mmf_count $n mm_ref_fallbacks]
            assert_equal 0 [mmf_count $n mm_ref_via_drops]
        }
        wait_for_digest_match $nodes
    }

    test {MM ref via: no write is lost when the stream of the via node or the forward links drop under writes} {
        lassign [mmf_via_burst $nodes [list $A $B] $C 0 50 r:probe] pa pb
        if {$pa > 0} { lassign [list $A $B] E T } else { lassign [list $B $A] E T }
        $E config set multi-master-apply-delay 1000
        set w [mmf_writes 0 2000 {incr r:viadrop}]
        wait_for_condition 100 20 {[mmf_count $T mm_ref_waiting] > 0} else {
            fail "no reference frame waited for the stream of the via node"
        }
        $E client kill type normal skipme yes
        after 50
        $T client kill type master
        $E config set multi-master-apply-delay 0
        assert_equal 2000 [mmf_read_all $w 2000]
        set w [mmf_writes 0 2000 {incr r:viadrop}]
        after 20
        $A client kill type replica
        after 20
        $B client kill type normal skipme yes
        assert_equal 4000 [mmf_read_all $w 2000]
        wait_for_condition 300 50 {[$B get r:viadrop] == 4000} else {
            fail "B lost writes of C after the links dropped"
        }
        set w [mmf_writes -1 2000 {incr r:viadrop}]
        after 10
        $A client kill type normal skipme yes
        after 10
        $C client kill type normal skipme yes
        assert_equal 6000 [mmf_read_all $w 2000]
        wait_for_condition 300 50 {
            [$A get r:viadrop] == 6000 && [$B get r:viadrop] == 6000 && [$C get r:viadrop] == 6000 &&
            [status $B mm_pending_frames] == 0 && [status $C mm_pending_frames] == 0
        } else {
            fail "a node lost writes after the links dropped"
        }
        assert_morethan [mmf_count $C mm_ref_via_drops] 0
        mmf_ref_ready $nodes r:ready2
        mmf_via_ready $nodes 2 r:warm2
        lassign [mmf_via_burst $nodes [list $A $C] $B -1 100 r:fromb2] pa pc
        assert_equal 0 $pc
        wait_for_digest_match $nodes
    }

    test {MM: a primary link that closes while its frame is postponed does a partial resync} {
        mmf_ref_ready $nodes r:ready3
        set full 0
        set partial 0
        foreach n $nodes {
            incr full [status $n sync_full]
            incr partial [status $n sync_partial_ok]
        }
        $C client pause 10000 write
        $A incr r:pausekill
        wait_for_condition 100 20 {[regexp {flags=[A-Za-z]*b} [$C client list type master]]} else {
            fail "the frame on the primary link of C did not wait for the pause"
        }
        $C client kill type master
        $C client unpause
        wait_for_condition 300 50 {
            [$C get r:pausekill] == 1 && [status $C master_link_status] eq {up} && [status $C mm_pending_frames] == 0
        } else {
            fail "C did not get the write after the primary link closed"
        }
        set full2 0
        set partial2 0
        foreach n $nodes {
            incr full2 [status $n sync_full]
            incr partial2 [status $n sync_partial_ok]
        }
        assert_equal $full $full2
        assert_morethan $partial2 $partial
        wait_for_digest_match $nodes
    }

    test {MM ref via: with multi-master-no-forward yes on the via node the writes go to the other nodes in full and do not wait} {
        set w [mmf_writes -1 2000 {incr r:nofwd}]
        after 10
        $A config set multi-master-no-forward yes
        assert_equal 2000 [mmf_read_all $w 2000]
        assert_equal 2001 [$B incr r:nofwd]
        wait_for_condition 100 50 {[$C get r:nofwd] == 2001 && [status $B mm_pending_frames] == 0} else {
            fail "the node behind the via node did not get the writes: [$C get r:nofwd] of 2001, [status $B mm_pending_frames] frames of B without ACK"
        }
        assert_equal {0 20} [mmf_via_burst $nodes [list $A $C] $B -1 20 r:nofwd1]
        $A client kill type normal skipme yes
        $C client kill type normal skipme yes
        mmf_ref_ready $nodes r:nofwdready
        assert_equal {0 20} [mmf_via_burst $nodes [list $A $C] $B -1 20 r:nofwd2]
        assert_equal 0 [mmf_count $C mm_ref_waiting]
        assert_equal 0 [mmf_count $C mm_ref_fallbacks]
        $A config set multi-master-no-forward no
        mmf_via_ready $nodes 2 r:nofwdwarm
        assert_equal {0 0} [mmf_via_burst $nodes [list $A $C] $B -1 20 r:nofwd3]
        wait_for_digest_match $nodes
    }

    # The last test of this block: the node behind the via node keeps its new primary.
    test {MM ref via: with multi-master no on the via node the node behind it gets the writes from the writer and they do not wait} {
        lassign [mmf_via_burst $nodes [list $A $B] $C 0 50 r:offprobe] pa pb
        if {$pa > 0} { lassign [list $A $B] V T } else { lassign [list $B $A] V T }
        $V config set multi-master no
        set max 0
        for {set i 1} {$i <= 30} {incr i} {
            set t0 [clock milliseconds]
            $C incr r:viaoff
            set ms [expr {[clock milliseconds] - $t0}]
            if {$ms > $max} { set max $ms }
            after 100
        }
        assert_lessthan $max 1000
        wait_for_condition 100 50 {[$T get r:viaoff] == 30 && [status $C mm_pending_frames] == 0} else {
            fail "the node behind the via node did not get the writes: [$T get r:viaoff] of 30, [status $C mm_pending_frames] frames of C without ACK"
        }
        assert_equal [srv 0 port] [status $T master_port]
        set full [status $T sync_full]
        for {set i 0} {$i < 20} {incr i} { $C incr r:viaoff }
        wait_for_condition 100 50 {[$T get r:viaoff] == 50 && [$V get r:viaoff] == 50} else {
            fail "a node did not get the writes"
        }
        assert_equal [list [srv 0 port] up $full] [list [status $T master_port] [status $T master_link_status] [status $T sync_full]]
        $V config set multi-master yes
        mmf_ref_ready $nodes r:offready
        mmf_via_ready $nodes 2 r:offwarm
        wait_for_digest_match $nodes
    }
}
}
}

# A frame that a node sends with its payload while its via node is stalled is not a reference frame through the via
# node. JE_MALLOC_CONF makes jemalloc fill each new allocation of the servers with junk bytes, so a field of a queued
# frame that the queue does not set is not 0. When the link of the via node then stops, the forward links that have
# only frames with their payload without ACK stay up.
set ::env(JE_MALLOC_CONF) junk:alloc
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    unset ::env(JE_MALLOC_CONF)
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set nodes [list $A $B $C]
    foreach n $nodes { $n select 9 }
    mmf_mesh [list [list $A [srv -2 host] [srv -2 port]] [list $B [srv -1 host] [srv -1 port]] [list $C [srv 0 host] [srv 0 port]]]
    mmf_ref_ready $nodes j:ready
    mmf_via_ready $nodes 2 j:warm

    test {MM ref via: a stop of the link of the via node does not close a forward link that sent the frames with their payload} {
        assert_equal [srv -2 port] [status $B master_port]
        $C config set multi-master-flow-max-lag 60000
        set drops [mmf_count $C mm_ref_via_drops]
        set peer [mmf_count $B mm_rx_peer_frames]
        set stalls [mmf_info $C mm_flow_peer_stalls]
        set pid [srv -2 pid]
        pause_process $pid
        wait_for_condition 100 50 {[mmf_info $C mm_flow_peer_stalls] > $stalls} else {
            fail "C did not find A stalled"
        }
        $B config set multi-master-apply-delay 10000
        assert_equal 100 [mmf_read_all [mmf_writes 0 100 {incr j:full}] 100]
        resume_process $pid
        $A client kill type normal skipme yes
        $B config set multi-master-apply-delay 0
        wait_for_condition 300 50 {
            [$A get j:full] == 100 && [$B get j:full] == 100 && [status $C mm_pending_frames] == 0
        } else {
            fail "the writes of C did not apply on A and B"
        }
        assert_equal $drops [mmf_count $C mm_ref_via_drops]
        assert_equal 100 [expr {[mmf_count $B mm_rx_peer_frames] - $peer}]
        wait_for_digest_match $nodes
    }
}
}
}

# A full mesh of 4 nodes (primaries A->B, B->A, C->A, D->C): the writes of each origin reach C and D with the payload
# once, on the stream of their primary; a chain of via nodes (D through C through A) also works.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -3 client]
    set B [srv -2 client]
    set C [srv -1 client]
    set D [srv 0 client]
    set nodes [list $A $B $C $D]
    foreach n $nodes { $n select 9 }
    set ep [list [list [srv -3 host] [srv -3 port]] [list [srv -2 host] [srv -2 port]] [list [srv -1 host] [srv -1 port]] [list [srv 0 host] [srv 0 port]]]
    foreach n $nodes order {{1 2 3} {0 2 3} {0 1 3} {2 0 1}} {
        foreach i $order { $n replicaof add {*}[lindex $ep $i] }
    }
    mmf_ref_ready $nodes r:ready

    test {MM ref via: a mesh of 4 nodes sends each write with its payload once to each node outside the cycle of primaries} {
        assert_equal [srv -1 port] [status $D master_port]
        assert_equal [srv -3 port] [status $C master_port]
        mmf_via_ready $nodes 6 r:warm
        foreach W [list $A $B $C $D] idx {-3 -2 -1 0} {
            set others [lsearch -all -inline -not -exact $nodes $W]
            set grow [mmf_via_burst $nodes $others $W $idx 200 r:from$idx]
            set sum 0
            foreach o $others g $grow {
                if {$o eq $C || $o eq $D} { assert_equal 0 $g }
                incr sum $g
            }
            assert_equal [expr {$W eq $C || $W eq $D ? 200 : 0}] $sum
        }
        foreach n $nodes {
            assert_equal 0 [mmf_count $n mm_ref_fallbacks]
        }
        wait_for_digest_match $nodes
    }
}
}
}
}

# WAIT and WAITAOF on a multi-master node with a primary: A and B replicate from each other, R is a plain replica of A.
# A does not feed REPLCONF GETACK in its stream (in the cycle of primaries it goes round without end). A asks the peer
# links for an ACK (+MMGETACK), and B sends its ACK (and its FACK after the fsync) at once, not at the ACK of each
# second. R has no forward link and sends its ACK each second.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-ping-replica-period 60 appendonly yes appendfsync always}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 repl-ping-replica-period 60 appendonly yes appendfsync always}} {
start_server {overrides {save {} repl-ping-replica-period 60}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set R [srv 0 client]
    foreach n [list $A $B $R] { $n select 9 }
    $A replicaof add [srv -1 host] [srv -1 port]
    $B replicaof add [srv -2 host] [srv -2 port]
    wait_for_condition 300 100 {
        [mmf_info $A active_upstream_runtime_links] == 1 && [mmf_info $B active_upstream_runtime_links] == 1
    } else {
        fail "the links did not connect"
    }
    $R replicaof [srv -2 host] [srv -2 port]
    wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "R did not connect"}
    $A set w:ready 1
    wait_for_condition 100 100 {[$B get w:ready] eq {1} && [$R get w:ready] eq {1}} else {fail "no replication"}
    wait_for_condition 100 100 {[mmf_replica_ack $A [srv -1 port]] > 0 && [mmf_replica_ack $A [srv 0 port]] > 0} else {
        fail "no ACK from the replicas of A"
    }

    test {MM WAIT: WAIT on a node with a primary gets the ACK of its multi-master replica at once} {
        assert_equal [srv -1 port] [status $A master_port]
        for {set i 0} {$i < 5} {incr i} {
            $A set w:wait:$i v
            set t0 [clock milliseconds]
            set n [$A wait 1 5000]
            set ms [expr {[clock milliseconds] - $t0}]
            assert_morethan_equal $n 1
            assert_lessthan $ms 200
        }
    }

    test {MM WAIT: WAITAOF on a node with a primary gets the FACK of its multi-master replica at once} {
        for {set i 0} {$i < 5} {incr i} {
            $A set w:waitaof:$i v
            set t0 [clock milliseconds]
            set r [$A waitaof 1 1 5000]
            set ms [expr {[clock milliseconds] - $t0}]
            assert_equal 1 [lindex $r 0]
            assert_morethan_equal [lindex $r 1] 1
            assert_lessthan $ms 200
        }
    }

    test {MM WAIT: the ACK requests of WAIT do not go in the replication stream} {
        # While no client writes, only the cover claim of each second (about 220 bytes) goes in the streams. Compare the
        # growth of the streams during 40 WAIT with the growth in the same time without WAIT: a GETACK in the stream for
        # each WAIT adds 40 x 37 bytes (and goes round without end between A and B).
        set offA [status $A master_repl_offset]
        set offB [status $B master_repl_offset]
        set t0 [clock milliseconds]
        for {set i 0} {$i < 40} {incr i} {
            assert_lessthan_equal [$A wait 3 10] 2
        }
        set ms [expr {[clock milliseconds] - $t0}]
        set waitA [expr {[status $A master_repl_offset] - $offA}]
        set waitB [expr {[status $B master_repl_offset] - $offB}]
        set offA [status $A master_repl_offset]
        set offB [status $B master_repl_offset]
        after $ms
        set idleA [expr {[status $A master_repl_offset] - $offA}]
        set idleB [expr {[status $B master_repl_offset] - $offB}]
        assert_lessthan [expr {$waitA - $idleA}] 740
        assert_lessthan [expr {$waitB - $idleB}] 740
    }

    test {MM WAIT: WAIT on a plain replica is still an error} {
        assert_error {*WAIT cannot be used with replica instances*} {$R wait 1 100}
    }
}
}
}

# Read n bytes from the replica socket s (not blocking), or fail after 5 seconds.
proc mmf_read_exact {s n} {
    set buf {}
    set end [expr {[clock milliseconds] + 5000}]
    while {[string length $buf] < $n} {
        append buf [read $s [expr {$n - [string length $buf]}]]
        if {[string length $buf] < $n} {
            if {[clock milliseconds] > $end} { fail "the stream did not bring $n bytes" }
            after 5
        }
    }
    return $buf
}

proc mmf_read_line {s} {
    set line {}
    while {[string range $line end-1 end] ne "\r\n"} { append line [mmf_read_exact $s 1] }
    return $line
}

# Read the stream of the replica socket s until it covers units bytes of the stream offset of the primary. A marker
# REPLCONF mm-skip <n> covers n bytes. Return the commands, each as {bytes argv}.
proc mmf_read_stream {s units} {
    set cmds {}
    while {$units > 0} {
        set line [mmf_read_line $s]
        set bytes [string length $line]
        set argv {}
        for {set i 0} {$i < [string range $line 1 end-2]} {incr i} {
            set l [mmf_read_line $s]
            set len [string range $l 1 end-2]
            set d [mmf_read_exact $s [expr {$len + 2}]]
            incr bytes [expr {[string length $l] + $len + 2}]
            lappend argv [string range $d 0 end-2]
        }
        lappend cmds [list $bytes $argv]
        if {[string equal -nocase [lindex $argv 0] REPLCONF] && [lindex $argv 1] eq {mm-skip}} {
            incr units -[lindex $argv 2]
        } else {
            incr units -$bytes
        }
    }
    assert_equal 0 $units
    return $cmds
}

# A replica socket of node idx with origin ID id that takes the stream without its own frames from boot on
# (REPLCONF mm-echo-skip; without boot, a replica of an older version). It reads the RDB of a full sync and sends one
# ACK. Return the socket and the offset of the stream after the RDB.
proc mmf_skip_replica {idx id boot} {
    set s [socket [srv $idx host] [srv $idx port]]
    fconfigure $s -translation binary
    if {$boot eq {}} {
        puts -nonewline $s "REPLCONF uuid $id\r\n"
    } else {
        puts -nonewline $s "REPLCONF uuid $id mm-echo-skip $boot\r\n"
    }
    flush $s
    if {$boot eq {}} {
        assert_equal {+OK} [string trim [gets $s]]
    } else {
        assert_match "+MMBOOT [status [srv $idx client] mm_origin_id] *" [string trim [gets $s]]
    }
    puts -nonewline $s "PSYNC ? -1\r\n"
    flush $s
    while 1 {
        set line [string trim [gets $s]]
        if {[string range $line 0 0] eq {+}} break
    }
    assert_match {+FULLRESYNC *} $line
    set start [lindex $line 2]
    while 1 {
        set count [gets $s]
        if {[string range $count 0 0] ne {}} break
    }
    assert_equal {$} [string range $count 0 0]
    set count [string range $count 1 end]
    while {$count} {
        set buf [read $s $count]
        set count [expr {$count - [string length $buf]}]
    }
    mmf_old_replica_ack $idx $s
    fconfigure $s -blocking 0
    wait_for_condition 100 50 {[regexp "uuid=$id\[^\r\n\]*state=online|state=online\[^\r\n\]*uuid=$id" [[srv $idx client] info replication]]} else {
        fail "the replica is not online"
    }
    list $s $start
}

# The RREPLAY frames of the stream commands cmds, each as {origin replay-id}, and the sum of the marker lengths.
proc mmf_stream_frames {cmds} {
    set frames {}
    set skipped 0
    foreach c $cmds {
        set argv [lindex $c 1]
        if {[string equal -nocase [lindex $argv 0] RREPLAY]} { lappend frames [list [lindex $argv 1] [lindex $argv 3]] }
        if {[string equal -nocase [lindex $argv 0] REPLCONF] && [lindex $argv 1] eq {mm-skip}} { incr skipped [lindex $argv 2] }
    }
    list $frames $skipped
}

# The stream of a node leaves out the own frames of a replica (REPLCONF mm-echo-skip) from its boot on, and puts a
# marker REPLCONF mm-skip <n> in their place, so the replica counts the offset of the stream as before.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set S [srv 0 client]
    $S select 9

    test {MM echo skip: the stream leaves out the own frames of a replica from its boot on, with a marker of their length} {
        set id [string repeat 5d 20]
        set old [string repeat 4d 20]
        set link [mmf_peer_link 0 $id]
        set oldlink [mmf_peer_link 0 $old]
        lassign [mmf_skip_replica 0 $id 1000] s off0
        lassign [mmf_skip_replica 0 $old {}] s2 off2
        set t [clock microseconds]
        foreach {rid key} {999 e:before 1000 e:a 1001 e:b} {
            $link rreplay $id 9 $rid [incr t] SET $key v
            assert_equal $rid [$link read]
        }
        $S set e:own v
        $oldlink rreplay $old 9 5 [incr t] SET e:old v
        assert_equal 5 [$oldlink read]
        $link rreplay $id 9 1002 [incr t] SET e:c v
        assert_equal 1002 [$link read]
        assert_equal v [$S get e:c]
        set end [status $S master_repl_offset]
        lassign [mmf_stream_frames [mmf_read_stream $s [expr {$end - $off0}]]] frames skipped
        set own [status $S mm_origin_id]
        assert_equal [list [list $id 999] [list $own] [list $old 5]] [lmap f $frames {expr {[lindex $f 0] eq $own ? [list $own] : $f}}]
        set cmds2 [mmf_read_stream $s2 [expr {$end - $off2}]]
        lassign [mmf_stream_frames $cmds2] frames2 skipped2
        assert_equal 0 $skipped2
        assert_equal 6 [llength $frames2]
        set bytes 0
        foreach c $cmds2 {
            set argv [lindex $c 1]
            if {[string equal -nocase [lindex $argv 0] RREPLAY] && [lindex $argv 1] eq $id && [lindex $argv 3] >= 1000} { incr bytes [lindex $c 0] }
        }
        assert_equal $bytes $skipped
        assert_equal $skipped [status $S mm_echo_skip_bytes]
        assert_equal 3 [status $S mm_echo_skip_frames]
        close $s
        close $s2
        $link close
        $oldlink close
    }
}

# In a full mesh of 3 nodes the stream of the primary of a node does not bring back the own writes of the node. The
# offsets of the streams stay the offsets of the primaries, also after a PSYNC, and the cover claims and the checks of
# the convergence stay true.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 2}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 2}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 2}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set nodes [list $A $B $C]
    set ports [list [srv -2 port] [srv -1 port] [srv 0 port]]
    foreach n $nodes { $n select 9 }
    mmf_mesh [list [list $A [srv -2 host] [srv -2 port]] [list $B [srv -1 host] [srv -1 port]] [list $C [srv 0 host] [srv 0 port]]]
    mmf_ref_ready $nodes e:ready

    # Wait until each node applied the stream of its primary to its end, and return 1 if the offset of each node for
    # the stream of its primary is the offset of the primary.
    proc mmf_skip_offsets {nodes ports} {
        wait_for_condition 100 50 {
            [llength [lsearch -all -inline -not -exact [lmap n $nodes {
                set p [lindex $nodes [lsearch $ports [status $n master_port]]]
                expr {[status $n slave_repl_offset] == [status $p master_repl_offset]}
            }] 1]] == 0
        } else {
            fail "a node does not have the offset of the stream of its primary: [lmap n $nodes {list [status $n slave_repl_offset] [status $n master_repl_offset]}]"
        }
    }

    test {MM echo skip: in a mesh of 3 nodes no node gets its own writes back on the stream of its primary} {
        set echo [lmap n $nodes {mmf_count $n mm_rx_echo_frames}]
        set rx [lmap n $nodes {mmf_count $n mm_rx_skip_bytes}]
        set ws [lmap idx {-2 -1 0} {mmf_writes $idx 500 [list incr e:mesh]}]
        foreach w $ws { mmf_read_all $w 500 }
        wait_for_condition 200 50 {
            [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[$n get e:mesh] == 1500 && [status $n mm_pending_frames] == 0}}] 1]] == 0
        } else {
            fail "the writes did not apply on all nodes"
        }
        foreach n $nodes e $echo r $rx {
            assert_equal 0 [expr {[mmf_count $n mm_rx_echo_frames] - $e}]
            assert_morethan [expr {[mmf_count $n mm_rx_skip_bytes] - $r}] 0
        }
        mmf_skip_offsets $nodes $ports
        wait_for_digest_match $nodes
    }

    test {MM echo skip: the cover claims and the checks of the convergence give a match under writes} {
        set ignored [lmap n $nodes {mmf_count $n mm_cover_claims_ignored}]
        set accepted [lmap n $nodes {mmf_count $n mm_cover_claims_accepted}]
        set compared [lmap n $nodes {mmf_count $n mm_epoch_compared}]
        set safe [lmap n $nodes {mmf_count $n mm_cover_safe_clock}]
        set rx [lmap n $nodes {mmf_count $n mm_rx_skip_bytes}]
        set end [expr {[clock milliseconds] + 4000}]
        set i 0
        while {[clock milliseconds] < $end} {
            foreach n $nodes {
                $n incr e:c:[expr {$i % 7}]
                $n hset e:h:[expr {$i % 5}] f[expr {$i % 11}] $i
                $n rpush e:l:[expr {$i % 3}] $i
            }
            incr i
            if {$i % 20 == 0} { after 5 }
        }
        wait_for_condition 100 100 {
            [llength [lsearch -all -inline -not -exact [lmap n $nodes c $compared {expr {[mmf_count $n mm_epoch_compared] > $c + 2}}] 1]] == 0
        } else {
            fail "the nodes did not compare epochs"
        }
        foreach n $nodes ig $ignored ac $accepted s $safe r $rx {
            assert_morethan [mmf_count $n mm_rx_skip_bytes] $r
            assert_equal $ig [mmf_count $n mm_cover_claims_ignored]
            assert_morethan [mmf_count $n mm_cover_claims_accepted] $ac
            assert_morethan [mmf_count $n mm_cover_safe_clock] $s
            assert_equal 0 [mmf_count $n mm_epoch_mismatches]
            assert_equal ok [status $n mm_status]
        }
        mmf_skip_offsets $nodes $ports
        wait_for_digest_match $nodes
    }
}
}
}

# Kill the primary link of node n k times while the nodes of ws write: each drop continues with a PSYNC.
proc mmf_kill_primary_link {n k} {
    for {set i 0} {$i < $k} {incr i} {
        after 30
        $n client kill type master
        wait_for_condition 100 20 {[status $n master_link_status] eq {up}} else { fail "the node did not reconnect" }
    }
}

# The sum of a field of INFO stats over the nodes.
proc mmf_stat_sum {nodes field} {
    set sum 0
    foreach n $nodes { incr sum [status $n $field] }
    return $sum
}

# A and B replicate from each other (a cycle of primaries), and the stream of each node brings the writes of the other
# node back to it. Both nodes have keys before the links, so the merge of B gives B a new replication ID while A, the
# primary of B, is a replica of B: A stays connected and follows the old ID of B. A drop of the primary link of A
# continues with a PSYNC at the offset of B with that ID, and each later drop with the new ID.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] { $n select 9 }
    $A set e:pre:a 1
    $B set e:pre:b 1
    $A replicaof add [srv 0 host] [srv 0 port]
    wait_for_condition 100 100 {[status $A master_link_status] eq {up}} else { fail "A did not connect" }
    set changes [mmf_count $B mm_merge_replid_changes]
    $B replicaof add [srv -1 host] [srv -1 port]
    mmf_ref_ready [list $A $B] e:ready

    test {MM echo skip: a PSYNC after a drop of the primary link in a cycle of 2 primaries continues at the offset of the primary, without a lost or a doubled frame} {
        assert_equal [srv 0 port] [status $A master_port]
        assert_equal [srv -1 port] [status $B master_port]
        assert_morethan [mmf_count $B mm_merge_replid_changes] $changes
        set full [mmf_stat_sum [list $A $B] sync_full]
        set partial [status $B sync_partial_ok]
        set kept [mmf_count $B mm_kept_replica_psyncs]
        set echo [mmf_count $A mm_rx_echo_frames]
        set rx [mmf_count $A mm_rx_skip_bytes]
        set ws [lmap idx {-1 0} {mmf_writes $idx 3000 [list incr e:drop]}]
        mmf_kill_primary_link $A 3
        set sleeper [mmf_sleep -1 1]
        set big [string repeat x 2000]
        set wbig [mmf_writes 0 3000 [list set e:big:@ $big]]
        foreach w $ws { mmf_read_all $w 3000 }
        mmf_read_all $wbig 3000
        $sleeper read
        $sleeper close
        assert_equal 12000 [mmf_read_all [mmf_writes -1 6000 {incr e:drop}] 6000]
        wait_for_condition 200 50 {
            [$A get e:drop] == 12000 && [$B get e:drop] == 12000 && [$A dbsize] == [$B dbsize] &&
            [status $A mm_pending_frames] == 0 && [status $B mm_pending_frames] == 0 &&
            [status $A slave_repl_offset] == [status $B master_repl_offset] &&
            [status $B slave_repl_offset] == [status $A master_repl_offset]
        } else {
            fail "A lost writes or has another offset: [$A get e:drop] [$B get e:drop] offsets [status $A slave_repl_offset] [status $B master_repl_offset]"
        }
        assert_equal $full [mmf_stat_sum [list $A $B] sync_full]
        assert_equal [expr {$partial + 3}] [status $B sync_partial_ok]
        assert_equal [expr {$kept + 1}] [mmf_count $B mm_kept_replica_psyncs]
        assert_equal [srv 0 port] [status $A master_port]
        assert_equal $echo [mmf_count $A mm_rx_echo_frames]
        assert_morethan [mmf_count $A mm_rx_skip_bytes] $rx
        wait_for_digest_match [list $A $B]
    }
}
}

# A full mesh of 3 nodes (each node replicates from both others): a drop of the primary link of a node under writes on
# all nodes continues with a PSYNC to the same primary, without a lost or a doubled write.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set nodes [list $A $B $C]
    foreach n $nodes { $n select 9 }
    mmf_mesh [list [list $A [srv -2 host] [srv -2 port]] [list $B [srv -1 host] [srv -1 port]] [list $C [srv 0 host] [srv 0 port]]]
    mmf_ref_ready $nodes e:ready

    test {MM mesh: a drop of the primary link in a mesh of 3 nodes continues with a PSYNC to the same primary, without a lost or a doubled write} {
        set full [mmf_stat_sum $nodes sync_full]
        set partial [mmf_stat_sum $nodes sync_partial_ok]
        set primary [status $B master_port]
        set ws [lmap idx {-2 -1 0} {mmf_writes $idx 3000 [list incr e:drop]}]
        mmf_kill_primary_link $B 3
        foreach w $ws { mmf_read_all $w 3000 }
        wait_for_condition 200 50 {
            [$A get e:drop] == 9000 && [$B get e:drop] == 9000 && [$C get e:drop] == 9000 &&
            [$A dbsize] == [$B dbsize] && [$B dbsize] == [$C dbsize] &&
            [status $A mm_pending_frames] == 0 && [status $B mm_pending_frames] == 0 && [status $C mm_pending_frames] == 0
        } else {
            fail "a node lost writes: [$A get e:drop] [$B get e:drop] [$C get e:drop]"
        }
        assert_equal $full [mmf_stat_sum $nodes sync_full]
        assert_equal [expr {$partial + 3}] [mmf_stat_sum $nodes sync_partial_ok]
        assert_equal $primary [status $B master_port]
        wait_for_digest_match $nodes
    }
}
}
}

# The node of A and B that gets the payload of the writes of C (the loop entry of C in the cycle of primaries A-B), its
# primary, and their server indexes. After a drop of a link C can send the payload to both until it knows the via nodes
# again, so wait for that first: else the result can be the wrong node.
proc mmf_loop_entry {nodes A B C key} {
    mmf_via_ready $nodes 2 $key:via
    lassign [mmf_via_burst $nodes [list $A $B] $C 0 50 $key] pa pb
    assert_equal 0 [expr {min($pa, $pb)}]
    if {$pa > 0} { list $A $B -2 -1 } else { list $B $A -1 -2 }
}

# In a full mesh of 3 nodes (primaries A->B, B->A, C->A) the loop entry E of C gets the writes of C as payload, and
# puts them into its stream. Its primary S feeds them into the stream of S, which E reads. S leaves them out of its
# stream to E with a marker, because the same process of E processed them. A new process of E gets them again.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set nodes [list $A $B $C]
    set ports [list [srv -2 port] [srv -1 port] [srv 0 port]]
    foreach n $nodes { $n select 9 }
    mmf_mesh [list [list $A [srv -2 host] [srv -2 port]] [list $B [srv -1 host] [srv -1 port]] [list $C [srv 0 host] [srv 0 port]]]
    mmf_ref_ready $nodes l:ready
    mmf_via_ready $nodes 2 l:warm

    test {MM loop skip: in a mesh of 3 nodes the loop entry does not get the writes of the third origin again on the stream of its primary} {
        lassign [mmf_loop_entry $nodes $A $B $C l:probe1] E S eidx sidx
        assert_equal [srv $sidx port] [status $E master_port]
        assert_equal [srv $eidx port] [status $S master_port]
        set copies [lmap n $nodes {mmf_count $n rreplay_progress_dropped}]
        set loop [mmf_count $S mm_loop_skip_frames]
        set rx [mmf_count $E mm_rx_stream_frames]
        set ws [lmap idx {-2 -1 0} {mmf_writes $idx 500 [list incr l:mesh]}]
        foreach w $ws { mmf_read_all $w 500 }
        wait_for_condition 200 50 {
            [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[$n get l:mesh] == 1500 && [status $n mm_pending_frames] == 0 && [mmf_count $n mm_ref_waiting] == 0}}] 1]] == 0
        } else {
            fail "the writes did not apply on all nodes"
        }
        foreach n $nodes c $copies {
            assert_equal $c [mmf_count $n rreplay_progress_dropped]
            assert_equal 0 [mmf_count $n mm_ref_fallbacks]
            assert_equal 0 [mmf_count $n mm_ref_via_drops]
        }
        assert_equal 500 [expr {[mmf_count $S mm_loop_skip_frames] - $loop}]
        assert_equal 500 [expr {[mmf_count $E mm_rx_stream_frames] - $rx}]
        mmf_skip_offsets $nodes $ports
        wait_for_digest_match $nodes
    }

    test {MM loop skip: drops of the primary links of the loop entry and its primary continue with a PSYNC, without a lost or a doubled write} {
        lassign [mmf_loop_entry $nodes $A $B $C l:probe2] E S eidx sidx
        set full [mmf_stat_sum $nodes sync_full]
        set partial [mmf_stat_sum $nodes sync_partial_ok]
        set loop [mmf_count $S mm_loop_skip_frames]
        set fallbacks [lmap n $nodes {mmf_count $n mm_ref_fallbacks}]
        set ws [lmap idx {-2 -1 0} {mmf_writes $idx 3000 [list incr l:drop]}]
        mmf_kill_primary_link $E 2
        mmf_kill_primary_link $S 2
        foreach w $ws { mmf_read_all $w 3000 }
        wait_for_condition 200 50 {
            [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[$n get l:drop] == 9000 && [status $n mm_pending_frames] == 0 && [mmf_count $n mm_ref_waiting] == 0}}] 1]] == 0 &&
            [$A dbsize] == [$B dbsize] && [$B dbsize] == [$C dbsize]
        } else {
            fail "a node lost writes: [$A get l:drop] [$B get l:drop] [$C get l:drop]"
        }
        assert_equal $full [mmf_stat_sum $nodes sync_full]
        assert_equal [expr {$partial + 4}] [mmf_stat_sum $nodes sync_partial_ok]
        assert_equal [srv $sidx port] [status $E master_port]
        assert_morethan [mmf_count $S mm_loop_skip_frames] $loop
        foreach n $nodes f $fallbacks { assert_equal $f [mmf_count $n mm_ref_fallbacks] }
        mmf_skip_offsets $nodes $ports
        wait_for_digest_match $nodes
    }

    test {MM loop skip: a restart of the loop entry from an older RDB gets the writes of the third origin again} {
        lassign [mmf_loop_entry $nodes $A $B $C l:probe3] E S eidx sidx
        $E save
        set loop [mmf_count $S mm_loop_skip_frames]
        set w [mmf_writes 0 1000 {set l:rdb:@ v}]
        assert_equal OK [mmf_read_all $w 1000]
        assert_equal 1000 [mmf_read_all [mmf_writes 0 1000 {incr l:rdb}] 1000]
        wait_for_condition 200 50 {
            [llength [lsearch -all -inline -not -exact [lmap n $nodes {expr {[$n get l:rdb] == 1000 && [status $n mm_pending_frames] == 0}}] 1]] == 0
        } else {
            fail "the writes of C did not apply on all nodes"
        }
        assert_equal 2000 [expr {[mmf_count $S mm_loop_skip_frames] - $loop}]
        $E config rewrite
        catch {exec kill -9 [srv $eidx pid]}
        restart_server $eidx true false
        set E [srv $eidx client]
        $E select 9
        set nodes [lmap n $nodes {expr {$n eq [lindex $nodes [expr {$eidx + 2}]] ? $E : $n}}]
        set A [lindex $nodes 0]
        set B [lindex $nodes 1]
        wait_for_condition 300 100 {
            [status $E master_link_status] eq {up} && [mmf_info $E active_upstream_runtime_links] == 2
        } else {
            fail "the loop entry did not connect after the restart"
        }
        wait_for_condition 300 100 {
            [$E get l:rdb] == 1000 && [$E dbsize] == [$C dbsize] && [$E dbsize] == [$S dbsize]
        } else {
            fail "the loop entry did not get the writes of C again: [$E get l:rdb] [$E dbsize] [$C dbsize]"
        }
        wait_for_digest_match $nodes
        assert_equal 0 [mmf_count $S mm_ref_waiting]
    }
}
}
}

# B waits in SHUTDOWN for its replica C, which sleeps: B pauses the writes and does not apply the frames of its links.
# B tells its direct peers that it does not read its links (load notices) and asks for no hold, so the links of A to B
# do not hold the writes of A, as for a peer that loads its data.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    foreach n [list $A $B $C] { $n select 9 }
    $A replicaof add [srv -1 host] [srv -1 port]
    $B replicaof add [srv -2 host] [srv -2 port]
    $C replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 300 100 {
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} && [status $C master_link_status] eq {up} &&
        [mmf_info $A active_upstream_runtime_links] == 1 && [mmf_info $B active_upstream_runtime_links] == 1 && [mmf_info $C active_upstream_runtime_links] == 1
    } else {
        fail "the links did not connect"
    }
    $A incr s:ready
    $C incr s:ready
    wait_for_condition 200 50 {[$B get s:ready] == 2 && [$C get s:ready] == 2 && [$A get s:ready] == 2} else { fail "the writes did not apply" }

    test {MM flow: a peer that waits in SHUTDOWN for a replica does not hold the writes of its peers} {
        set holds [mmf_count $A mm_flow_holds]
        set pid [srv -1 pid]
        set sleeper [mmf_sleep 0 3]
        $B set s:last 1
        set sd [valkey_deferring_client -1]
        $sd shutdown
        wait_for_log_messages -1 {"*Waiting for replicas before shutting down*"} 0 100 20
        set max 0
        set t0 [clock milliseconds]
        while {[clock milliseconds] - $t0 < 2500} {
            set t [clock milliseconds]
            $A incr s:w
            set d [expr {[clock milliseconds] - $t}]
            if {$d > $max} { set max $d }
            after 5
        }
        assert_equal 1 [is_alive $pid]
        assert_lessthan $max 300
        assert_equal $holds [mmf_count $A mm_flow_holds]
        $sleeper read
        $sleeper close
        wait_for_condition 100 100 {![is_alive $pid]} else { fail "B did not stop" }
        catch {$sd close}
        restart_server -1 true false
    }
}
}
}

# A and B replicate from each other. B stops (SIGSTOP) for 3.5 s: A finds B stalled after 2 s, and 1500 writes of A go
# without a hold. Then B applies each frame in 2 ms (multi-master-apply-delay), so the backlog of the links of A to B
# takes B some seconds, as the backlog of a long cut on a slow WAN link. Before, the links of A held all writes of A (and of the
# mesh) until B applied the whole backlog. Now the links are in catch-up: a write of A waits only while the new units
# of a link pass half of the units that B acknowledged since the start, so no write waits for the catch-up, and the
# frames and stream bytes of A without ACK do not grow.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    set B_port [srv 0 port]
    foreach n [list $A $B] { $n select 9 }
    mmf_mesh [list [list $A [srv -1 host] [srv -1 port]] [list $B [srv 0 host] [srv 0 port]]]
    wait_for_condition 300 100 {
        [mmf_info $A active_upstream_runtime_links] == 1 && [mmf_info $B active_upstream_runtime_links] == 1 &&
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
    } else {
        fail "the mesh did not connect"
    }
    $A set cu:ready 1
    wait_for_condition 100 100 {
        [$B get cu:ready] eq {1} && [mmf_replica_ack $A $B_port] ne {} && [mmf_upstream_field $A $B_port origin] ne {-}
    } else {
        fail "no replication"
    }

    test {MM flow: a link that catches up a backlog slows the client writes and does not stop them} {
        mmf_calm [list $A $B]
        set catchups [mmf_info $A mm_flow_catchups]
        $B config set multi-master-apply-delay 2000
        set pid [srv 0 pid]
        pause_process $pid
        after 2500
        assert_equal OK [mmf_read_all [mmf_writes -1 1500 {set cu:@ x}] 1500]
        after 1000
        resume_process $pid
        wait_for_condition 100 10 {[mmf_info $A mm_flow_stalled_peers] == 0} else {fail "B is still stalled"}
        set q0 [mmf_info $A mm_pending_frames]
        set s0 [expr {[status $A master_repl_offset] - [mmf_replica_ack $A $B_port]}]
        set p0 [mmf_info $A mm_flow_postponed]
        set t0 [clock milliseconds]
        set n 0
        set maxw 0
        set maxq 0
        set maxs 0
        while {[clock milliseconds] - $t0 < 2000} {
            set t [clock milliseconds]
            $A incr cu:w
            incr n
            set w [expr {[clock milliseconds] - $t}]
            if {$w > $maxw} { set maxw $w }
            set q [mmf_info $A mm_pending_frames]
            if {$q > $maxq} { set maxq $q }
            set s [expr {[status $A master_repl_offset] - [mmf_replica_ack $A $B_port]}]
            if {$s > $maxs} { set maxs $s }
        }
        assert_lessthan $maxw 1000
        assert_morethan $n 50
        assert_morethan [mmf_info $A mm_flow_catchups] $catchups
        assert_morethan [mmf_info $A mm_flow_postponed] $p0
        assert_lessthan_equal $maxq [expr {$q0 + 30}]
        assert_lessthan_equal $maxs [expr {$s0 + 3000}]
        $B config set multi-master-apply-delay 0
        wait_for_condition 200 50 {
            [$B get cu:w] == $n && [$B exists cu:1499] == 1 && [mmf_info $A mm_flow_catchup_links] == 0 && [mmf_info $A mm_flow_holding] == 0
        } else {
            fail "B did not catch up"
        }
        assert_equal 0 [count_log_message -1 "Dropped"]
        assert_equal 0 [count_log_message -1 "output buffer limits"]
    }
}
}

# A and B replicate from each other. B stops (SIGSTOP) and A finds B stalled. Then the forward link of A to B connects
# again: the kernel of B accepts it, but B cannot tell its origin ID on it. Flow control matches the new link to B with
# the origin ID of the last link until B tells it, so the link of a stalled peer does not hold the writes. Before, the
# link had no peer until the reply to its first heartbeat: its apply lag held all writes of A until the link itself
# had no ACK for 2 s.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    set B_host [srv 0 host]
    set B_port [srv 0 port]
    foreach n [list $A $B] { $n select 9 }
    mmf_mesh [list [list $A [srv -1 host] [srv -1 port]] [list $B $B_host $B_port]]
    wait_for_condition 300 100 {
        [mmf_info $A active_upstream_runtime_links] == 1 && [mmf_info $B active_upstream_runtime_links] == 1 &&
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
    } else {
        fail "the mesh did not connect"
    }
    $A set np:ready 1
    wait_for_condition 100 100 {
        [$B get np:ready] eq {1} && [mmf_replica_ack $A $B_port] ne {} && [mmf_upstream_field $A $B_port origin] ne {-}
    } else {
        fail "no replication"
    }

    test {MM flow: a new forward link to a stalled peer does not hold the writes before the peer tells its origin} {
        mmf_calm [list $A $B]
        set pid [srv 0 pid]
        pause_process $pid
        wait_for_condition 100 50 {[mmf_info $A mm_flow_stalled_peers] == 1} else {fail "A did not find B stalled"}
        set loglines [count_log_lines -1]
        $A client kill addr "$B_host:$B_port"
        wait_for_log_messages -1 [list "*Connected multi-master peer forwarding link to $B_host:$B_port*"] $loglines 100 20
        assert_equal {-} [mmf_upstream_field $A $B_port origin]
        set t0 [clock milliseconds]
        set n 0
        set maxw 0
        while {[clock milliseconds] - $t0 < 3000} {
            set t [clock milliseconds]
            $A incr np:w
            incr n
            set w [expr {[clock milliseconds] - $t}]
            if {$w > $maxw} { set maxw $w }
            after 2
        }
        assert_equal {-} [mmf_upstream_field $A $B_port origin]
        assert_equal 1 [mmf_info $A mm_flow_stalled_peers]
        resume_process $pid
        assert_lessthan $maxw 500
        wait_for_condition 200 50 {
            [$B get np:w] == $n && [mmf_upstream_field $A $B_port origin] ne {-} && [mmf_info $A mm_flow_holding] == 0
        } else {
            fail "B did not catch up"
        }
    }
}
}

# A has only a forward link to B: B is not a replica of A, as a node that lost its network to a peer whose stream it does
# not feed. B stops (SIGSTOP) while A writes, so the last sign of B is the ACK of a write. A holds its writes one time,
# up to 2 s after that sign. Before, the stall took the link out of the state that showed the stall: the next check found
# B not stalled without a sign, a catch-up started, and A held its writes again each 2 s until B came back. Also a new
# link that the kernel of B accepts, without a sign of B, does not start a new hold. After SIGCONT B is not stalled,
# catches up, and a slow B holds the writes again.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    set A [srv -1 client]
    set B [srv 0 client]
    set B_host [srv 0 host]
    set B_port [srv 0 port]
    foreach n [list $A $B] { $n select 9 }
    $A replicaof add $B_host $B_port
    wait_for_condition 300 100 {
        [mmf_info $A active_upstream_runtime_links] == 1 && [status $A master_link_status] eq {up} &&
        [mmf_upstream_field $A $B_port origin] ne {-}
    } else {
        fail "A did not connect to B"
    }
    $A set os:ready 1
    wait_for_condition 100 100 {[$B get os:ready] eq {1}} else {fail "no replication"}

    test {MM flow: a peer without a sign holds the client writes only once, also when only a forward link shows the stall} {
        mmf_calm [list $A $B]
        set pid [srv 0 pid]
        set stalls [mmf_info $A mm_flow_peer_stalls]
        set loglines [count_log_lines -1]
        set n 0
        set slow 0
        set killed 0
        set t0 [clock milliseconds]
        while {[clock milliseconds] - $t0 < 500} { $A incr os:w; incr n }
        pause_process $pid
        set t0 [clock milliseconds]
        while {[clock milliseconds] - $t0 < 10000} {
            if {!$killed && [clock milliseconds] - $t0 > 6000} {
                set killed [$A client kill addr "$B_host:$B_port" skipme yes]
            }
            set t [clock milliseconds]
            $A incr os:w
            incr n
            if {[clock milliseconds] - $t > 300} { incr slow }
            after 2
        }
        set stalled [mmf_info $A mm_flow_stalled_peers]
        set stalls_end [mmf_info $A mm_flow_peer_stalls]
        set log [exec tail -n +[expr {$loglines + 1}] < [srv -1 stdout]]
        resume_process $pid
        assert_equal 1 $slow
        assert_morethan $killed 0
        assert_match "*Connected multi-master peer forwarding link to $B_host:$B_port*" $log
        assert_equal 0 [string match "*gives signs again*" $log]
        assert_equal 1 $stalled
        assert_equal [expr {$stalls + 1}] $stalls_end
        wait_for_condition 200 50 {
            [$B get os:w] == $n && [mmf_info $A mm_flow_stalled_peers] == 0 && [mmf_info $A mm_flow_holding] == 0 &&
            [mmf_info $A mm_flow_catchup_links] == 0
        } else {
            fail "B did not catch up"
        }
        verify_log_message -1 "*gives signs again*" $loglines
        $A config set rreplay-pending-max-entries 40
        set sleeper [mmf_sleep 0 1.5]
        after 100
        set wa [mmf_writes -1 200 {incr os:q}]
        wait_for_condition 50 20 {[mmf_info $A mm_flow_holding] == 1} else {fail "A does not hold after B came back"}
        assert_equal 200 [mmf_read_all $wa 200]
        $sleeper read
        $sleeper close
        $A config set rreplay-pending-max-entries 50000
        wait_for_condition 100 50 {[$B get os:q] == 200} else {fail "no catch up"}
        assert_equal 0 [mmf_info $A mm_flow_stalled_peers]
    }
}
}

# A and B replicate from each other through proxies. The links between them are cut for more than 2 s while A writes
# 2100 frames (above half of rreplay-pending-max-entries and below the guard at 3/4 of it), and the proxy of B delays
# all data by 300 ms. After the heal
# the forward link of A to B comes back with the backlog and A writes on, so the first ACK of the new link comes about
# 600 ms after the start of its catch-up. Before, the last ACK of the link was from before the cut: the first own unit
# above the budget ended the catch-up at once as a stall ("does not catch up"), and the first ACK started it again.
if {[mm_net_supported]} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    foreach n [list $A $B] { $n select 9 }
    set net [mm_net_setup {-1 0}]
    $A replicaof add {*}[mm_net_addr $net 1]
    $B replicaof add {*}[mm_net_addr $net 0]
    wait_for_condition 300 100 {
        [mmf_info $A active_upstream_runtime_links] == 1 && [mmf_info $B active_upstream_runtime_links] == 1 &&
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
    } else {
        fail "the mesh did not connect"
    }
    $A set cut:ready 1
    wait_for_condition 100 100 {[$B get cut:ready] eq {1}} else {fail "no replication"}

    test {MM flow: a catch-up after a cut longer than 2 s is not a stall before the first ACK of the new link} {
        mmf_calm [list $A $B]
        $A config set rreplay-pending-max-entries 4000
        mm_net_cut $net {0} {1} reject
        wait_for_condition 100 50 {[mmf_info $A active_upstream_runtime_links] == 0} else {fail "the forward link of A to B did not stop"}
        assert_equal OK [mmf_read_all [mmf_writes -1 2100 {set cut:@ x}] 2100]
        after 2500
        mm_net_control [lindex $net 1] "delay 300"
        set stalls [mmf_info $A mm_flow_stalls]
        set peer_stalls [mmf_info $A mm_flow_peer_stalls]
        set catchups [mmf_info $A mm_flow_catchups]
        set loglines [count_log_lines -1]
        mm_net_heal $net
        set t0 [clock milliseconds]
        set n 0
        while {[clock milliseconds] - $t0 < 3000} {
            $A incr cut:w
            incr n
            after 2
        }
        wait_for_condition 200 50 {
            [$B get cut:w] == $n && [$B exists cut:2099] == 1 && [mmf_info $A mm_flow_catchup_links] == 0
        } else {
            fail "B did not catch up"
        }
        assert_morethan [mmf_info $A mm_flow_catchups] $catchups
        verify_log_message -1 "*came back with a backlog*" $loglines
        set log [exec tail -n +[expr {$loglines + 1}] < [srv -1 stdout]]
        assert_equal 0 [string match "*does not catch up*" $log]
        assert_equal $stalls [mmf_info $A mm_flow_stalls]
        assert_equal $peer_stalls [mmf_info $A mm_flow_peer_stalls]
        mm_net_control [lindex $net 1] "delay 0"
        $A config set rreplay-pending-max-entries 50000
    }

    mm_net_stop $net
}
}
}

# A, B and C replicate from each other. B stops for 1 s (DEBUG SLEEP) while A, B and C get writes (a pipeline of 3000
# writes on A, a loop on A and C, B queues its writes), and keys expire in that time on each node: a node deletes an
# expired key itself and sends UNLINK as is in its replication stream (each node is a primary of another). The links
# of A and C to B lag after 0.5 s, so the mesh holds the client writes. The hold must not hold the commands of the
# primary link: else the UNLINK waits in the stream of a node that holds, the frames of the stream after it and their
# ACKs wait too, the links to that node lag, and the mesh holds the writes until each link stops to hold 2 s after its
# last ACK (the longest write was 2.8 s). The longest write of A and C must end about 0.5 s after the stall, no link
# stops to hold, the queue of A stays near the pipeline, and the nodes converge.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set nodes [list [list $A [srv -2 host] [srv -2 port]] [list $B [srv -1 host] [srv -1 port]] [list $C [srv 0 host] [srv 0 port]]]
    foreach n [list $A $B $C] { $n select 9 }
    mmf_mesh $nodes
    wait_for_condition 300 100 {
        [mmf_info $A active_upstream_runtime_links] == 2 && [mmf_info $B active_upstream_runtime_links] == 2 &&
        [mmf_info $C active_upstream_runtime_links] == 2
    } else {
        fail "the mesh did not connect"
    }
    $A set ex:ready 1
    wait_for_condition 100 100 {[$B get ex:ready] eq {1} && [$C get ex:ready] eq {1}} else {fail "no replication"}

    test {MM flow: a stall of one node holds the writes of the mesh only for the stall, also when keys expire in it} {
        mmf_calm [list $A $B $C]
        set t0 [expr {[clock milliseconds] + 300}]
        foreach node [list $A $B $C] k {0 1 2} {
            for {set i 0} {$i < 100} {incr i} { $node set ex:$k:$i x pxat [expr {$t0 + 50 + ($i * 3 + $k) * 5}] }
        }
        set stalls [lmap x [list $A $C] {mmf_info $x mm_flow_stalls}]
        set q0 [mmf_info $A mm_pending_frames]
        set loglines [lmap i {-2 0} {count_log_lines $i}]
        set bw [valkey_deferring_client -1]
        $bw select 9
        $bw read
        while {[clock milliseconds] < $t0} { after 1 }
        set sleeper [mmf_sleep -1 1]
        set pa [mmf_writes -2 3000 "set ex:big:@ [string repeat x 200]"]
        set maxw 0
        set maxq 0
        set n 0
        set nb 0
        while {[clock milliseconds] - $t0 < 4000} {
            foreach node [list $A $C] {
                set t [clock milliseconds]
                $node incr ex:w
                set w [expr {[clock milliseconds] - $t}]
                if {$w > $maxw} { set maxw $w }
                incr n
            }
            $bw incr ex:w
            incr nb
            set q [mmf_info $A mm_pending_frames]
            if {$q > $maxq} { set maxq $q }
            after 2
        }
        $sleeper read
        $sleeper close
        assert_equal OK [mmf_read_all $pa 3000]
        for {set i 0} {$i < $nb} {incr i} { $bw read }
        $bw close
        incr n $nb
        assert_lessthan $maxw 1500
        assert_lessthan $maxq [expr {$q0 + 5000}]
        assert_equal $stalls [lmap x [list $A $C] {mmf_info $x mm_flow_stalls}]
        foreach i {-2 0} l $loglines {
            assert_equal 0 [string match "*does not catch up*" [exec tail -n +[expr {$l + 1}] < [srv $i stdout]]]
        }
        wait_for_condition 200 50 {
            [$A get ex:w] == $n && [$B get ex:w] == $n && [$C get ex:w] == $n && [mmf_info $A mm_pending_frames] == 0 &&
            [$A dbsize] == [$B dbsize] && [$A dbsize] == [$C dbsize] &&
            [status $A mm_digest] eq [status $B mm_digest] && [status $A mm_digest] eq [status $C mm_digest] &&
            [$A debug digest] eq [$B debug digest] && [$A debug digest] eq [$C debug digest]
        } else {
            fail "the nodes did not converge"
        }
    }
}
}
}
