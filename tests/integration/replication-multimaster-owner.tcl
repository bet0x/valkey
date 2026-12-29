# Owned keys (multi-master-owned-keys, multi-master-key-owner): the writes of owned keys go to one owner node, so INCR
# gives unique replies. MMNEXTID: node-unique IDs that are always available. See val-specs spec 018.

# Make a full mesh of the servers at the levels, and wait until a write of each node reaches all nodes.
proc mmow_mesh {levels} {
    foreach i $levels {
        set r [srv $i client]
        $r config set active-replica yes
        $r config set multi-master yes
        $r config set replica-read-only no
        $r config set repl-diskless-sync-delay 0
    }
    foreach i $levels {
        foreach j $levels {
            if {$i != $j} {[srv $i client] replicaof add [srv $j host] [srv $j port]}
        }
    }
    foreach i $levels {
        wait_for_condition 100 100 {
            [status [srv $i client] master_link_status] eq {up}
        } else {
            fail "the links of server $i did not come up"
        }
    }
    foreach i $levels {[srv $i client] set mmow:ready:$i 1}
    foreach i $levels {
        foreach j $levels {
            wait_for_condition 100 100 {
                [[srv $i client] exists mmow:ready:$j] == 1
            } else {
                fail "the mesh did not connect: server $i has no write of server $j"
            }
        }
    }
}

# Send the command n times on a deferring client of each level at the same time, and return all replies.
proc mmow_parallel {levels n cmd} {
    set clients {}
    foreach i $levels {
        set c [valkey_deferring_client $i]
        for {set k 0} {$k < $n} {incr k} {$c {*}$cmd}
        $c flush
        lappend clients $c
    }
    set replies {}
    foreach c $clients {
        for {set k 0} {$k < $n} {incr k} {lappend replies [$c read]}
        $c close
    }
    return $replies
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set O [srv -2 client]
    set A [srv -1 client]
    set B [srv 0 client]
    set owner "[srv -2 host]:[srv -2 port]"
    mmow_mesh {-2 -1 0}
    foreach r [list $O $A $B] {$r config set multi-master-owned-keys {id:* seq:*}}
    $O config set multi-master-key-owner self
    foreach r [list $A $B] {$r config set multi-master-key-owner $owner}

    test {MM owner: INCR on all nodes at the same time gives unique replies and the full total} {
        set replies [mmow_parallel {-2 -1 0} 300 {incr id:c}]
        assert_equal 900 [llength $replies]
        assert_equal 900 [llength [lsort -unique $replies]]
        assert_equal 900 [lindex [lsort -integer $replies] end]
        foreach r [list $O $A $B] {
            wait_for_condition 50 100 {[$r get id:c] == 900} else {fail "the total is [$r get id:c], not 900"}
        }
        assert_morethan [status $A mm_owner_forwarded] 0
        assert_equal forward [status $A mm_owner_role]
        assert_equal owner [status $O mm_owner_role]
        assert_equal 0 [status $O mm_owner_forwarded]
    }

    test {MM owner: a write of a key that is not owned runs on the node} {
        set before [status $A mm_owner_forwarded]
        assert_equal 1 [$A incr other:x]
        assert_equal 2 [$A incr other:x]
        assert_equal $before [status $A mm_owner_forwarded]
        assert_equal 2 [$A get other:x]
    }

    test {MM owner: a RESP3 client and another database get the reply of the owner} {
        set ro [valkey_client -2]
        $ro hello 3
        $ro select 5
        $ro zadd seq:z0 1.5 a
        set want [$ro zpopmin seq:z0]
        $ro close
        set r3 [valkey_client -1]
        $r3 hello 3
        $r3 select 5
        assert_equal 1 [$r3 zadd seq:z 1.5 a]
        assert_equal $want [$r3 zpopmin seq:z]
        assert_equal OK [$r3 set id:db v]
        $r3 xgroup create seq:x g $ mkstream
        set xid [$r3 xadd seq:x * f v]
        set reply [$r3 xreadgroup group g c count 1 streams seq:x >]
        assert_equal [list seq:x [list [list $xid {f v}]]] $reply
        $r3 close
        set r2 [valkey_client -1]
        $r2 select 5
        set xid [$r2 xadd seq:x * f w]
        assert_equal [list [list seq:x [list [list $xid {f w}]]]] [$r2 xreadgroup group g c count 1 streams seq:x >]
        $r2 close
        $O select 5
        assert_equal v [$O get id:db]
        $O select 9
        assert_equal {} [$O get id:db]
    }

    test {MM owner: the commands of a client keep their order} {
        set c [valkey_deferring_client -1]
        $c append id:s a
        $c set other:p x
        $c append id:s b
        $c incr other:q
        $c append id:s c
        $c flush
        set replies {}
        for {set k 0} {$k < 5} {incr k} {lappend replies [$c read]}
        $c close
        assert_equal {1 OK 2 1 3} $replies
        assert_equal abc [$O get id:s]
    }

    test {MM owner: MULTI, a script, a function and mixed keys give an error on a node that is not the owner} {
        $A multi
        catch {$A incr id:m} e
        assert_match {MMOWNER*not the owner*} $e
        catch {$A exec} e
        assert_match {EXECABORT*} $e
        catch {$A eval {return server.call('incr', KEYS[1])} 1 id:e} e
        assert_match {MMOWNER*not the owner*} $e
        $A function load replace {#!lua name=mmow
            server.register_function('mmow_incr', function(keys, args) return server.call('incr', keys[1]) end)
        }
        catch {$A fcall mmow_incr 1 id:f} e
        assert_match {MMOWNER*not the owner*} $e
        catch {$A mset id:x 1 other:y 2} e
        assert_match {MMOWNER*more than one owner*} $e
        $O multi
        $O incr id:m
        assert_equal {1} [$O exec]
        assert_equal 2 [$O eval {return server.call('incr', KEYS[1])} 1 id:m]
        assert_equal OK [$O mset id:x 1 other:y 2]
    }

    test {MM owner: a queued write of an owned key fails at EXEC after a change of the owner} {
        set admin [valkey_client -1]
        $admin config set multi-master-key-owner self
        $A multi
        $A incr id:q
        $admin config set multi-master-key-owner $owner
        $admin close
        catch {$A exec} e
        assert_match {MMOWNER*not the owner*} $e
        assert_equal {} [$A get id:q]
    }

    test {MM owner: a forwarded write on a node that is not the owner gives an error} {
        $B config set multi-master-key-owner "[srv -1 host]:[srv -1 port]"
        catch {$B incr id:loop} e
        assert_match {MMOWNER*not the same on all nodes*} $e
        $B config set multi-master-key-owner $owner
        assert_equal 1 [$B incr id:loop]
    }

    test {MM owner: an owner that is not reachable gives an error, and a later write works} {
        set errors [status $A mm_owner_errors]
        $A config set multi-master-key-owner 127.0.0.1:1
        catch {$A incr id:down} e
        assert_match {MMOWNERDOWN*closed*} $e
        catch {$A incr id:down} e
        assert_match {MMOWNERDOWN*is not reachable*} $e
        assert_morethan [status $A mm_owner_errors] $errors
        $A config set multi-master-key-owner $owner
        assert_equal 1 [$A incr id:down]
    }

    # The owner is stopped (SIGSTOP) until both writes got their error, so no fixed wait decides the order. The owner
    # has no flow control in this test: after the stop it would hold the writes (the peers did not ACK for the time of
    # the stop), and a held write of a link that closed does not run (the error says that the write can have run).
    test {MM owner: no reply in multi-master-owner-timeout gives an error, and a later write works} {
        $A config set multi-master-owner-timeout 2000
        $O config set multi-master-flow-control no
        set pid [srv -2 pid]
        pause_process $pid
        set w [valkey_deferring_client -1]
        $w incr id:t2
        $w flush
        wait_for_condition 100 10 {[status $A mm_owner_pending] == 1} else {fail "the first write does not wait for the owner"}
        after 10
        set q [valkey_deferring_client -1]
        $q incr id:t
        $q flush
        wait_for_condition 100 10 {[status $A mm_owner_pending] == 2} else {fail "the second write does not wait for the owner"}
        catch {$w read} e2
        catch {$q read} e
        $w close
        $q close
        assert_match {MMOWNERTIMEOUT*} $e2
        assert_match {MMOWNERDOWN*closed*} $e
        assert_equal 0 [status $A mm_owner_pending]
        resume_process $pid
        wait_for_condition 50 100 {[$O get id:t2] == 1 && [$O get id:t] == 1} else {
            fail "the writes that went to the owner before the timeout did not run on the owner"
        }
        $O config set multi-master-flow-control yes
        $A config set multi-master-owner-timeout 5000
        assert_equal 2 [$A incr id:t]
        assert_equal 0 [status $A mm_owner_pending]
    }

    test {MM owner: a client that disconnects while it waits does not get the reply of another client} {
        set s [valkey_deferring_client -2]
        $s debug sleep 0.5
        $s flush
        after 50
        set c [valkey_deferring_client -1]
        $c incr id:d
        $c flush
        $c close
        assert_equal 2 [$A incr id:d]
        $s read
        $s close
        assert_equal 0 [status $A mm_owner_pending]
    }

    test {MM owner: CLIENT UNBLOCK of a waiting client} {
        set s [valkey_deferring_client -2]
        $s debug sleep 0.5
        $s flush
        after 50
        set c [valkey_deferring_client -1]
        $c client id
        set id [$c read]
        $c incr id:u
        $c flush
        wait_for_blocked_clients_count 1 100 10 -1
        assert_equal 1 [$A client unblock $id error]
        catch {$c read} e
        assert_match {UNBLOCKED*} $e
        $c incr id:u
        assert_equal 2 [$c read]
        $c close
        $s read
        $s close
    }

    test {MM owner: CLIENT UNBLOCK of a waiting write does not close the link of the other clients} {
        set links [status $A mm_owner_links]
        set s [valkey_deferring_client -2]
        $s debug sleep 1
        $s flush
        after 50
        set clients {}
        set ids {}
        foreach k {1 2 3} {
            set c [valkey_deferring_client -1]
            $c client id
            lappend ids [$c read]
            $c incr id:w$k
            $c flush
            wait_for_blocked_clients_count $k 100 10 -1
            lappend clients $c
        }
        lassign $clients c1 c2 c3
        assert_equal 0 [$A client unblock [lindex $ids 0]]
        assert_equal 0 [$A client unblock [lindex $ids 0] timeout]
        assert_equal 1 [$A client unblock [lindex $ids 1] error]
        assert_error {UNBLOCKED*} {$c2 read}
        $c2 incr id:w2
        $c2 flush
        assert_equal {1 2 1} [list [$c1 read] [$c2 read] [$c3 read]]
        assert_equal OK [$s read]
        foreach c [list $s $c1 $c2 $c3] {$c close}
        assert_equal 0 [status $A mm_owner_pending]
        assert_equal $links [status $A mm_owner_links]
    }

    # Start a blocking command on a new client of A, and wait until it blocks on the owner.
    proc mmow_block {args} {
        set n [s -2 blocked_clients]
        set c [valkey_deferring_client -1]
        $c {*}$args
        $c flush
        wait_for_blocked_clients_count [expr {$n + 1}] 100 10 -2
        return $c
    }

    test {MM owner: a blocking command does not hold the owned writes of the other clients} {
        $O del id:n
        $A xgroup create seq:bs g $ mkstream
        set cmds {{blpop id:l1 0} {brpop id:l2 0} {blmove id:l3 id:l3d left right 0} {brpoplpush id:l4 id:l4d 0}
            {blmpop 0 1 id:l5 left} {bzpopmin id:z1 0} {bzpopmax id:z2 0} {bzmpop 0 1 id:z3 min}
            {xreadgroup group g c count 1 block 0 streams seq:bs >}}
        set clients {}
        foreach cmd $cmds {lappend clients [mmow_block {*}$cmd]}
        assert_equal 9 [status $A mm_owner_blocked]
        assert_equal 9 [status $A mm_owner_blocking_links]
        set start [clock milliseconds]
        for {set k 1} {$k <= 20} {incr k} {assert_equal $k [$A incr id:n]}
        assert_lessthan [expr {[clock milliseconds] - $start}] 1000
        foreach k {1 2 3 4 5} {$A rpush id:l$k v$k}
        foreach k {1 2 3} {$A zadd id:z$k $k m$k}
        set xid [$A xadd seq:bs * f v]
        set replies {}
        foreach c $clients {
            lappend replies [$c read]
            $c close
        }
        assert_equal [list {id:l1 v1} {id:l2 v2} v3 v4 {id:l5 v5} {id:z1 m1 1} {id:z2 m2 2} {id:z3 {{m3 3}}} \
            [list [list seq:bs [list [list $xid {f v}]]]]] $replies
        assert_equal 0 [status $A mm_owner_blocked]
        assert_equal 0 [status $A mm_owner_pending]
    }

    test {MM owner: a block time above multi-master-owner-timeout works, and the links are used again} {
        $A config set multi-master-owner-timeout 300
        set links [status $A mm_owner_blocking_links]
        set c [mmow_block blpop id:long 1]
        set start [clock milliseconds]
        while {[status $A mm_owner_pending]} {
            $A incr id:n
            after 20
        }
        assert_equal {} [$c read]
        assert_morethan [expr {[clock milliseconds] - $start}] 600
        $c blpop id:long 0
        $c flush
        wait_for_blocked_clients_count 1 100 10 -2
        after 700
        $A rpush id:long v
        assert_equal {id:long v} [$c read]
        $c close
        assert_equal $links [status $A mm_owner_blocking_links]
        $A config set multi-master-owner-timeout 5000
    }

    test {MM owner: a client that disconnects in the block takes no element} {
        set c [mmow_block blpop id:gone 0]
        $c close
        wait_for_blocked_clients_count 0 100 10 -2
        assert_equal 0 [status $A mm_owner_blocked]
        assert_equal 1 [$A rpush id:gone v]
        assert_equal v [$O lpop id:gone]
    }

    test {MM owner: CLIENT UNBLOCK in the block gives the reply of the owner and takes no element} {
        foreach acl {+client|id -client|id +client|id} {
            $O acl setuser default $acl
            $A config set multi-master-key-owner self
            $A config set multi-master-key-owner $owner
            foreach {reason want} {timeout {} error {UNBLOCKED*}} {
                set c [valkey_deferring_client -1]
                $c client id
                set id [$c read]
                $c blpop id:ub 0
                $c incr id:ubn
                $c flush
                wait_for_blocked_clients_count 1 100 10 -2
                assert_equal 1 [$A client unblock $id $reason]
                catch {$c read} e
                assert_match $want $e
                assert_match {[0-9]*} [$c read]
                $c close
                wait_for_blocked_clients_count 0 100 10 -2
                assert_equal 1 [$A rpush id:ub v]
                assert_equal v [$O lpop id:ub]
            }
        }
    }

    test {MM owner: the commands of a client keep their order around a blocking command} {
        $O del id:s id:o
        set c [valkey_deferring_client -1]
        $c append id:s a
        $c rpush id:o x
        $c blpop id:o 0
        $c append id:s b
        $c blpop id:o 0
        $c append id:s c
        $c set other:o x
        $c flush
        wait_for_blocked_clients_count 1 100 10 -2
        assert_equal ab [$O get id:s]
        assert_equal 0 [$A exists other:o]
        $A rpush id:o y
        set replies {}
        for {set k 0} {$k < 7} {incr k} {lappend replies [$c read]}
        $c close
        assert_equal {1 1 {id:o x} 2 {id:o y} 3 OK} $replies
    }

    test {MM owner: the owner closes the link in the block} {
        set c [mmow_block blpop id:kill 0]
        regexp {id=(\d+)[^\n]*cmd=blpop} [$O client list] - id
        $O client kill id $id
        assert_error {MMOWNERDOWN*closed*} {$c read}
        $c blpop id:kill 0
        $c flush
        wait_for_blocked_clients_count 1 100 10 -2
        $A rpush id:kill v
        assert_equal {id:kill v} [$c read]
        $c close
    }

    test {MM owner: a blocking command without limit gets an error when the owner does not answer at its start} {
        $A config set multi-master-owner-timeout 500
        $O config set multi-master-flow-control no
        pause_process [srv -2 pid]
        set c [valkey_deferring_client -1]
        $c blpop id:stop 0
        catch {$c read} e
        resume_process [srv -2 pid]
        assert_match {MMOWNERTIMEOUT*} $e
        $c close
        $O config set multi-master-flow-control yes
        $A config set multi-master-owner-timeout 5000
        wait_for_blocked_clients_count 0 100 10 -2
    }

    test {MM owner: multi-master-owner-max-blocked limits the blocking commands, not the other writes} {
        $A config set multi-master-owner-max-blocked 1
        set c [mmow_block blpop id:max 0]
        assert_error {MMOWNER too many*} {$A blpop id:max 1}
        assert_error {*timeout is negative*} {$A blpop id:max -1}
        assert_equal 1 [$A rpush id:max v]
        assert_equal {id:max v} [$c read]
        $c close
        $A rpush id:max w
        assert_equal {id:max w} [$A blpop id:max 1]
        assert_equal 1 [status $A mm_owner_blocking_links]
        $A config set multi-master-owner-max-blocked 1000
    }

    test {MM owner: idle blocking links close} {
        wait_for_condition 150 100 {[status $A mm_owner_blocking_links] == 0} else {fail "the idle links stay open"}
    }

    test {MM owner: the link to the owner uses primaryauth} {
        $O config set requirepass mmowpw
        $A config set primaryauth mmowpw
        $A config set multi-master-key-owner self
        $A config set multi-master-key-owner $owner
        assert_equal 1 [$A incr id:auth]
        $A rpush id:authl v
        assert_equal {id:authl v} [$A blpop id:authl 1]
        $A config set primaryauth wrong
        $A config set multi-master-key-owner self
        $A config set multi-master-key-owner $owner
        catch {$A incr id:auth} e
        assert_match {MMOWNERDOWN*} $e
        assert_error {MMOWNERDOWN*} {$A blpop id:authl 1}
        $A config set primaryauth {}
        $O config set requirepass {}
        $A config set multi-master-key-owner self
        $A config set multi-master-key-owner $owner
        assert_equal 2 [$A incr id:auth]
    }

    test {MM owner: an owner that gets a write of an owned key from a peer counts a conflict} {
        set conflicts [status $O mm_owner_conflicts]
        $B config set multi-master-key-owner self
        $B incr id:conflict
        $B config set multi-master-key-owner $owner
        wait_for_condition 50 100 {[status $O mm_owner_conflicts] > $conflicts} else {fail "the owner did not count the conflict"}
        $B del id:conflict
        after 300
        set conflicts [status $O mm_owner_conflicts]
        $B config set multi-master-key-owner self
        $B del id:c
        $B config set multi-master-key-owner $owner
        after 300
        assert_equal $conflicts [status $O mm_owner_conflicts]
    }

    test {MM owner: a node without multi-master-key-owner refuses writes of owned keys} {
        $A config set multi-master-key-owner {}
        catch {$A incr id:none} e
        assert_match {MMOWNER*not set*} $e
        assert_equal {} [$A get id:none]
        $A config set multi-master-key-owner $owner
    }

    test {MM owner: without owned keys nothing is forwarded} {
        $A config set multi-master-owned-keys {}
        assert_equal none [status $A mm_owner_role]
        set before [status $A mm_owner_forwarded]
        assert_equal 1 [$A incr id:local]
        assert_equal $before [status $A mm_owner_forwarded]
        $A config set multi-master-owned-keys {id:* seq:*}
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes multi-master-owned-keys id:* multi-master-key-owner self}} {
    test {MM owner: the configs from the config file are used at startup} {
        assert_equal owner [status r mm_owner_role]
        assert_equal 1 [r incr id:x]
    }
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
    test {MM owner: without multi-master the configs do nothing} {
        r config set multi-master-owned-keys {id:*}
        r config set multi-master-key-owner 127.0.0.1:1
        assert_equal 1 [r incr id:a]
        assert_equal 2 [r incr id:a]
        r config set multi-master-owned-keys {}
        r config set multi-master-key-owner {}
    }

    test {MMNEXTID without multi-master: an unknown command, as upstream} {
        assert_error {ERR unknown command 'mmnextid', with args beginning with: 'ids'} {r mmnextid ids}
        assert_equal 0 [r exists ids]
    }

    test {MMNEXTID: the tag of the node in the low 32 bits} {
        r config set active-replica yes
        r config set multi-master yes
        set id [r mmnextid ids]
        set field [r hkeys ids]
        assert_equal [expr 0x$field] [expr {$id & 0xffffffff}]
        assert_equal 1 [expr {$id >> 32}]
        set id2 [r mmnextid ids]
        assert_equal 2 [expr {$id2 >> 32}]
        assert_equal [expr {$id & 0xffffffff}] [expr {$id2 & 0xffffffff}]
        assert_equal 2 [r hget ids $field]
    }

    test {MMNEXTID errors} {
        set field [r hkeys ids]
        r set str x
        assert_error {WRONGTYPE*} {r mmnextid str}
        r hset ovf $field 2147483647
        assert_error {*overflow*} {r mmnextid ovf}
        assert_equal 2147483647 [r hget ovf $field]
        r hset nan $field abc
        assert_error {*not an integer*} {r mmnextid nan}
    }
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} appendfsync always}} {
start_server {overrides {save {}}} {
    set R [srv -2 client]
    set A [srv -1 client]
    set B [srv 0 client]
    $A config set appendonly yes
    waitForBgrewriteaof $A
    mmow_mesh {-1 0}
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "the replica did not connect"}

    test {MMNEXTID: IDs of two nodes at the same time are unique, and all nodes and a replica have the same counters} {
        set replies [mmow_parallel {-1 0} 500 {mmnextid ids}]
        assert_equal 1000 [llength [lsort -unique $replies]]
        foreach t [list [status $A mm_stream_tag] [status $B mm_stream_tag]] {
            set seqs {}
            foreach id $replies {if {($id & 0xffffffff) == $t} {lappend seqs [expr {$id >> 32}]}}
            assert_equal 500 [llength $seqs]
            assert_equal 500 [lindex [lsort -integer $seqs] end]
        }
        foreach r [list $A $B $R] {
            wait_for_condition 50 100 {[$r hlen ids] == 2 && [lsort [$r hvals ids]] eq {500 500}} else {fail "the counters are [$r hgetall ids]"}
        }
    }

    test {MMNEXTID: the counters stay after an AOF restart} {
        set want [lsort [$A hgetall ids]]
        $A debug loadaof
        assert_equal $want [lsort [$A hgetall ids]]
        assert_equal 501 [expr {[$A mmnextid ids] >> 32}]
    }

    test {MMNEXTID: an old DEL of the key from another node does not move the counter back} {
        $A mmnextid idsd
        $A mmnextid idsd
        set t [clock microseconds]
        after 2
        for {set k 0} {$k < 3} {incr k} {$A mmnextid idsd}
        set field [format %08x [status $A mm_stream_tag]]
        assert_equal 5 [$A hget idsd $field]
        set p [valkey_client -1]
        assert_equal OK [$p replconf capa rreplay-peer]
        $p rreplay 5555555555555555555555555555555555555555 9 1 $t DEL idsd
        $p close
        assert_equal 5 [$A hget idsd $field]
        assert_equal 6 [expr {[$A mmnextid idsd] >> 32}]
        wait_for_condition 50 100 {[$B hget idsd $field] == 6 && [$R hget idsd $field] == 6} else {fail "B=[$B hget idsd $field] R=[$R hget idsd $field]"}
    }

    test {MMNEXTID: an origin with the same tag stops MMNEXTID} {
        set tag [format %08x [status $B mm_stream_tag]]
        set origin "${tag}[string repeat 0 31]1"
        set p [valkey_client 0]
        assert_equal OK [$p replconf capa rreplay-peer]
        $p rreplay $origin 0 1 [clock microseconds] SET mmow:tag x
        $p close
        wait_for_condition 50 100 {[status $B mm_stream_tag_conflicts] > 0} else {fail "no tag conflict"}
        assert_error {*same tag*} {$B mmnextid ids}
    }
}
}
}
