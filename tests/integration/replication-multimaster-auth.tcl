# Multi-master links between nodes that need a password (requirepass, primaryuser, primaryauth).

proc mmauth_stat {n field} {
    getInfoProperty [$n info stats] $field
}

proc mmauth_mesh {nodes host ports} {
    foreach n $nodes p $ports {
        foreach q $ports {
            if {$q != $p} { $n replicaof add $host $q }
        }
    }
}

proc mmauth_wait_key {nodes key value} {
    wait_for_condition 200 100 {
        [lsort -unique [lmap n $nodes {$n get $key}]] eq [list $value]
    } else {
        fail "$key did not reach all nodes: [lmap n $nodes {$n get $key}]"
    }
}

proc mmauth_wait_equal {nodes} {
    wait_for_condition 300 100 {
        [llength [lsort -unique [lmap n $nodes {$n debug digest}]]] == 1
    } else {
        fail "data of the nodes is not equal: [lmap n $nodes {$n dbsize}]"
    }
}

# A deferring client of the server at level that authenticates as the default user.
proc mmauth_client {level} {
    set rd [valkey [srv $level host] [srv $level port] 1 $::tls]
    $rd auth mmauthpass
    $rd read
    if {!$::singledb} {
        $rd select 9
        $rd read
    }
    return $rd
}

# Writes of more than 1 KB in one event loop on each node: a pipeline of 2 KB values and some values of 64 KB.
proc mmauth_burst {levels prefix} {
    set small [string repeat a 2048]
    set big [string repeat b 65536]
    set i 0
    foreach l $levels {
        set rd [mmauth_client $l]
        for {set j 0} {$j < 200} {incr j} { $rd set $prefix:$i:s:$j $small }
        for {set j 0} {$j < 5} {incr j} { $rd set $prefix:$i:b:$j $big }
        for {set j 0} {$j < 205} {incr j} { $rd read }
        $rd close
        incr i
    }
}

proc mmauth_links_up {level} {
    count_log_message $level "Connected multi-master peer forwarding link"
}

# The number of calls of cmd on node n (0 if it did not run).
proc mmauth_calls {n cmd} {
    if {[regexp "cmdstat_$cmd:calls=(\\d+)" [$n info commandstats] -> calls]} { return $calls }
    return 0
}

# The sum of count_log_message of pattern on the levels.
proc mmauth_log_count {levels pattern} {
    set sum 0
    foreach l $levels { incr sum [count_log_message $l $pattern] }
    return $sum
}

# The minimal ACL user of the links of a standalone mesh (guide, section 9, note 34).
proc mmauth_setuser {n} {
    $n acl setuser mmrepl on >mmreplpass -@all +psync +sync +replconf +ping +rreplay +mmpublish
}

# Return 1 if node n has the upstream at port, and that upstream has n as upstream (links_to_us).
proc mmauth_links_to_us {n port} {
    regexp "master_\\d+:host=\[^,\]*,port=$port,\[^\r\n\]*links_to_us=1," [$n info multimaster]
}

# 1 if the node n has no merge request open to its upstream at port (repair_pending=0).
proc mmauth_no_request {n port} {
    regexp "master_\\d+:host=\[^,\]*,port=$port,\[^\r\n\]*repair_pending=0" [$n info multimaster]
}

# The node C (level c) loses frames for its upstream A (level a, a full mesh with the link user mmrepl): the forward
# link of C to A closes, A refuses the user of the links while C writes more frames than rreplay-pending-max-entries,
# then A accepts it again just after it refused a new link of C (the links connect again each second, so the next link
# of C gets in). C has A as upstream and A has C as upstream, so C asks A on that link for a merge: a merge session
# (REPLCONF mm-first-contact), or the repair request to and from an older version (REPLCONF mm-repair-request or
# REPLICAOF), after its first contact merge session ended (an open session request also takes the lost frames). C must
# not be the primary of A: an online replica needs no repair. Wait until A has the writes of C. The ACL LOG of A is reset when A accepts the user again
# (the refused AUTH of the links).
proc mmauth_lost_frames_repair {a c prefix} {
    set A [srv $a client]
    set C [srv $c client]
    assert {[status $A master_port] != [srv $c port]}
    wait_for_condition 300 100 {[mmauth_links_to_us $C [srv $a port]]} else {
        fail "the upstream A of C does not have C as upstream"
    }
    wait_for_condition 300 100 {[mmauth_no_request $C [srv $a port]]} else {
        fail "the first contact merge of A from C did not end"
    }
    set requests [status $C upstream_runtime_replay_fullsync_requests]
    set refused [count_log_message $c "Error reply on multi-master peer link [srv $a host]:[srv $a port]: -WRONGPASS"]
    $C config set rreplay-pending-max-entries 10
    $A acl setuser mmrepl off
    $A client kill type normal skipme yes
    for {set i 1} {$i <= 40} {incr i} { $C set $prefix:$i v$i }
    assert_morethan [status $C upstream_runtime_replay_pending_dropped] 0
    wait_for_condition 100 50 {
        [count_log_message $c "Error reply on multi-master peer link [srv $a host]:[srv $a port]: -WRONGPASS"] > $refused
    } else {
        fail "A did not refuse a new link of C"
    }
    $A acl setuser mmrepl on
    $A acl log reset
    wait_for_condition 300 100 {
        [status $C upstream_runtime_replay_fullsync_requests] > $requests && [$A get $prefix:40] eq {v40}
    } else {
        fail "A did not get the writes of C after the lost frames"
    }
    for {set i 1} {$i <= 40} {incr i} { assert_equal v$i [$A get $prefix:$i] }
    $C config set rreplay-pending-max-entries 50000
}

# The level of the first server at the levels that is not the primary of the server at level a.
proc mmauth_not_primary_of {a levels} {
    set port [status [srv $a client] master_port]
    foreach l $levels { if {[srv $l port] != $port} { return $l } }
    fail "all servers are the primary of the server at level $a"
}

# The error replies on the forward links of the server at level, other than the refused AUTH while the user of the links
# is off (mmauth_lost_frames_repair).
proc mmauth_link_errors {level} {
    expr {[count_log_message $level "Error reply on multi-master peer link"] - [count_log_message $level "Error reply on multi-master peer link.*-WRONGPASS"]}
}

start_server {tags {"multi-master external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set host [srv 0 host]
    set ports [list [srv -2 port] [srv -1 port] [srv 0 port]]
    set all [list $A $B $C]

    test {MM auth: with requirepass and primaryauth on each node a write burst does not close the forward links} {
        foreach n $all {
            $n config set repl-diskless-sync-delay 0
            $n config set primaryauth mmauthpass
            $n config set requirepass mmauthpass
        }
        mmauth_mesh $all $host $ports
        $A set mmauth:start a
        mmauth_wait_key $all mmauth:start a
        set links_before [lmap l {-2 -1 0} {mmauth_links_up $l}]
        assert_equal {2 2 2} $links_before
        mmauth_burst {-2 -1 0} mmauth:t1
        $C set mmauth:end c
        mmauth_wait_key $all mmauth:end c
        mmauth_wait_equal $all
        assert_equal 617 [$A dbsize]
        foreach l {-2 -1 0} n $all {
            assert_equal 0 [mmauth_stat $n client_output_buffer_limit_disconnections]
            assert_equal 0 [count_log_message $l "overcoming of output buffer limits"]
            assert_equal 0 [count_log_message $l "Error reply on multi-master peer link"]
        }
        assert_equal $links_before [lmap l {-2 -1 0} {mmauth_links_up $l}]
        foreach n $all {
            wait_for_condition 50 100 {
                [llength [lsearch -all [split [$n client list] "\n"] {*cmd=NULL*}]] == 2
            } else {
                fail "not 2 clients without a command: [$n client list]"
            }
            set outgoing [lsearch -inline -all [split [$n client list] "\n"] {*cmd=NULL*}]
            foreach line $outgoing { assert_match {*user=(superuser)*} $line }
        }
    }
}}}

start_server {tags {"multi-master external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set host [srv 0 host]
    set ports [list [srv -2 port] [srv -1 port] [srv 0 port]]
    set all [list $A $B $C]

    test {MM auth: a primaryuser with only the commands of the guide replicates a mesh with requirepass} {
        set i 0
        foreach n $all {
            $n config set repl-diskless-sync-delay 0
            mmauth_setuser $n
            $n config set primaryuser mmrepl
            $n config set primaryauth mmreplpass
            $n config set requirepass mmauthpass
            $n set mmauth:own:$i $i
            incr i
        }
        mmauth_mesh $all $host $ports
        mmauth_wait_key $all mmauth:own:0 0
        mmauth_wait_key $all mmauth:own:1 1
        mmauth_wait_key $all mmauth:own:2 2
        set rd [mmauth_client -1]
        $rd subscribe mmauth:ch
        $rd read
        $A publish mmauth:ch hello
        assert_equal {message mmauth:ch hello} [$rd read]
        $rd close
        mmauth_burst {-2 -1 0} mmauth:t2
        $B set mmauth:end b
        mmauth_wait_key $all mmauth:end b
        mmauth_wait_equal $all
        assert_equal 619 [$A dbsize]
        foreach l {-2 -1 0} n $all {
            assert_equal {} [$n acl log]
            assert_equal 0 [mmauth_stat $n client_output_buffer_limit_disconnections]
            assert_equal 0 [count_log_message $l "Error reply on multi-master peer link"]
            assert_equal 2 [mmauth_links_up $l]
        }
        set r [mmauth_not_primary_of -2 {0 -1}]
        mmauth_lost_frames_repair -2 $r mmauth:lost
        mmauth_wait_equal $all
        assert_equal 659 [$A dbsize]
        assert_morethan [count_log_message $r "to merge from this node (REPLCONF mm-first-contact"] 0
        assert_equal 0 [mmauth_log_count {-2 -1 0} "to merge from this node (REPLCONF mm-repair-request"]
        assert_equal 0 [mmauth_log_count {-2 -1 0} "to merge from this node (REPLICAOF"]
        foreach l {-2 -1 0} n $all {
            assert_equal {} [$n acl log]
            assert_equal 0 [mmauth_link_errors $l]
            assert_equal 2 [mmauth_calls $n replicaof]
        }
    }
}}}

# A node of an older version sends REPLICAOF as its repair request on a two-way link, and replies to REPLCONF
# mm-repair-request with an unknown option error (DEBUG MM-REPAIR-REQUEST-OFF). The ACL user of the links needs
# +replicaof in such a mesh. First a peer of A that is not its primary is the older version (A takes its REPLICAOF), then
# A is a version without merge sessions (DEBUG MM-REPAIR-REQUEST-OFF 2: the peer that is not its primary gets an error to
# REPLCONF mm-first-contact, then to REPLCONF mm-repair-request, and sends REPLICAOF).
# A can get the writes of the peer in the stream of its primary before it takes the request, so each part waits until A
# took the REPLICAOF and its repair queue is empty: the next part then sees the primary of A that the repair gave.
start_server {tags {"multi-master external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set host [srv 0 host]
    set ports [list [srv -2 port] [srv -1 port] [srv 0 port]]
    set all [list $A $B $C]

    test {MM auth: a node of an older version and a new node repair each other (REPLICAOF and REPLCONF mm-repair-request)} {
        foreach n $all {
            $n config set repl-diskless-sync-delay 0
            mmauth_setuser $n
            $n acl setuser mmrepl +replicaof
            $n config set primaryuser mmrepl
            $n config set primaryauth mmreplpass
            $n config set requirepass mmauthpass
        }
        mmauth_mesh $all $host $ports
        $A set mmauth:start a
        mmauth_wait_key $all mmauth:start a

        set r [mmauth_not_primary_of -2 {0 -1}]
        set R [srv $r client]
        $R debug mm-repair-request-off 1
        set calls [mmauth_calls $A replicaof]
        set old [count_log_message $r "to merge from this node (REPLICAOF"]
        mmauth_lost_frames_repair -2 $r mmauth:old
        wait_for_condition 100 100 {
            [mmauth_calls $A replicaof] > $calls && [status $A mm_repair_queue] == 0 && [mmauth_no_request $R [srv -2 port]]
        } else {
            fail "A did not end the repair that the REPLICAOF of the older version asks for"
        }
        $R debug mm-repair-request-off 0
        assert_morethan [count_log_message $r "to merge from this node (REPLICAOF"] $old

        set r [mmauth_not_primary_of -2 {0 -1}]
        $A debug mm-repair-request-off 2
        set calls [mmauth_calls $A replicaof]
        set new [count_log_message $r "to merge from this node (REPLCONF mm-repair-request"]
        set unsupported [count_log_message $r "does not support REPLCONF mm-repair-request"]
        mmauth_lost_frames_repair -2 $r mmauth:new
        wait_for_condition 100 100 {
            [mmauth_calls $A replicaof] > $calls && [status $A mm_repair_queue] == 0 && [mmauth_no_request [srv $r client] [srv -2 port]]
        } else {
            fail "A as a version without merge sessions did not end the repair with REPLICAOF"
        }
        $A debug mm-repair-request-off 0
        assert_morethan [count_log_message $r "to merge from this node (REPLCONF mm-repair-request"] $new
        assert_morethan [count_log_message $r "does not support REPLCONF mm-repair-request"] $unsupported
        assert_morethan [count_log_message $r "does not support REPLCONF mm-first-contact: it gets the lost frames of this node with a repair request (a primary switch to this node)"] 0

        mmauth_wait_equal $all
        assert_equal 81 [$A dbsize]
        foreach l {-2 -1 0} n $all {
            assert_equal {} [$n acl log]
            assert_equal 0 [mmauth_link_errors $l]
            assert_equal 0 [count_log_message $l "refused the repair request"]
        }
    }
}}}

# Cluster mode: two clusters of one primary and one replica each, with requirepass and the minimal ACL user of the
# links on each node. Each primary has keys before the link (a first contact merge in a session).
mm_start_two_clusters 1 1 1 1 {tags {"multi-master external:skip cluster"}} {
    test {MM auth: a primaryuser with only the commands of the guide replicates two clusters with requirepass} {
        for {set i 0} {$i < 4} {incr i} {
            R $i acl setuser mmrepl on >mmreplpass -@all +psync +sync +replconf +ping +rreplay +mmpublish \
                +cluster|myid +cluster|nodes +cluster|slots +multimaster|myid
            R $i config set primaryuser mmrepl
            R $i config set primaryauth mmreplpass
            R $i config set requirepass mmauthpass
        }
        foreach i {0 2} { R $i client kill type replica }
        foreach i {1 3} {
            wait_for_condition 100 100 {[s -$i master_link_status] eq "up"} else { fail "replica $i did not sync again" }
        }
        R 0 set mmauth:a a
        R 2 set mmauth:b b
        mm_two_clusters_connect 1 1 1 1
        foreach k {mmauth:a mmauth:b} v {a b} {
            wait_for_condition 200 100 {[R 0 get $k] eq $v && [R 2 get $k] eq $v} else {
                fail "$k is not on the primaries of both clusters"
            }
        }
        for {set j 0} {$j < 100} {incr j} {
            R 0 set mmauth:a:$j a$j
            R 2 set mmauth:b:$j b$j
        }
        wait_for_condition 200 100 {
            [R 0 dbsize] == 202 && [llength [lsort -unique [lmap i {0 1 2 3} {R $i debug digest}]]] == 1
        } else {
            fail "the nodes of the two clusters do not have the same data: [lmap i {0 1 2 3} {R $i dbsize}]"
        }
        for {set i 0} {$i < 4} {incr i} {
            assert_equal {} [R $i acl log]
            assert_equal 0 [count_log_message -$i "Error reply on multi-master peer link"]
            assert_equal 0 [count_log_message -$i "AUTH: "]
        }
    }
} 0
