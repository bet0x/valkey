# Element clocks for path hashes (spec 016): each (path, field) pair is an element with its own clock, as a hash field.
# The convergence cases apply the same RREPLAY frames in all orders, each order to a different key. All keys must have the same final state.

proc mmph_perms {l} {
    if {[llength $l] <= 1} {return [list $l]}
    set out {}
    for {set i 0} {$i < [llength $l]} {incr i} {
        foreach p [mmph_perms [lreplace $l $i $i]] {
            lappend out [linsert $p 0 [lindex $l $i]]
        }
    }
    return $out
}

proc mmph_state {r key} {
    list [$r type $key] [$r debug digest-value $key] [$r pexpiretime $key]
}

proc mmph_peer {level} {
    set peer [valkey_client $level]
    $peer select 9
    assert_equal OK [$peer replconf capa rreplay-peer]
    return $peer
}

proc mmph_apply {peer key frames} {
    foreach f $frames {
        incr ::mmph_rid
        set cmd [string map [list KEY $key] [lrange $f 1 end]]
        mm_peer_rreplay $peer $::mmph_origin 9 $::mmph_rid [lindex $f 0] {*}$cmd
    }
}

# Apply base, then each order of frames, then the frames of after to the key name:N. Return the state of name:0. Fail if a key differs.
proc mmph_converge {peer name base frames {after {}}} {
    set i 0
    set want {}
    foreach order [mmph_perms $frames] {
        set key "$name:$i"
        mmph_apply $peer $key $base
        mmph_apply $peer $key $order
        mmph_apply $peer $key $after
        set got [mmph_state r $key]
        if {$i == 0} {
            set want $got
        } elseif {$got ne $want} {
            fail "$name: order $order gives $got, order 0 gives $want"
        }
        incr i
    }
    assert_equal OK [r debug mm-digest-check]
    return $want
}

proc mmph_all {r key path} {
    lsort -stride 2 [$r phgetall $key $path]
}

set ::mmph_origin 3333333333333333333333333333333333333333
set ::mmph_rid 0

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0}} {
    r select 9
    r debug mm-gc-pause 1
    set peer [mmph_peer 0]

    test {MM path hash: concurrent PHSET of other paths and fields converge} {
        mmph_converge $peer p:diff {{100 PHSET KEY /a FIELDS 1 f0 v0}} {{200 PHSET KEY /b FIELDS 1 f1 a} {201 PHSET KEY /a FIELDS 1 f2 b} {202 PHDEL KEY /a f0}}
        assert_equal {f2 b} [mmph_all r p:diff:0 /a]
        assert_equal {f1 a} [mmph_all r p:diff:0 /b]
    }

    test {MM path hash: same path and field, newest write wins} {
        mmph_converge $peer p:same {{100 PHSET KEY /p FIELDS 1 f v0}} {{200 PHSET KEY /p FIELDS 1 f x} {300 PHMSET KEY /p FIELDS 1 f y} {250 PHDEL KEY /p f}}
        assert_equal {f y} [mmph_all r p:same:0 /p]
    }

    test {MM path hash: newer PHDEL wins over older PHSET} {
        mmph_converge $peer p:del {{100 PHSET KEY /p FIELDS 1 f0 v0}} {{300 PHDEL KEY /p f0} {200 PHSET KEY /p FIELDS 1 f0 x}}
        assert_equal 0 [r exists p:del:0]
    }

    test {MM path hash: PHSET FNX and FXX are applied as PHMSET of the origin} {
        mmph_converge $peer p:fnx {{100 PHSET KEY /p FIELDS 1 f0 v0}} {{200 PHSET KEY /p FNX FIELDS 1 f1 a} {150 PHSET KEY /p FIELDS 1 f1 b}}
        assert_equal {f0 v0 f1 a} [mmph_all r p:fnx:0 /p]
        mmph_converge $peer p:fxx {{100 PHSET KEY /p FIELDS 2 f0 v0 f1 v1}} {{200 PHSET KEY /p FXX FIELDS 2 f0 a f1 b} {250 PHDEL KEY /p f1}}
        assert_equal {f0 a} [mmph_all r p:fxx:0 /p]
    }

    test {MM path hash: PHMSET of several paths keeps each element clock} {
        mmph_converge $peer p:mset {} {{200 PHMSET KEY /a FIELDS 2 x 1 y 2 /b FIELDS 1 z 3} {250 PHMSET KEY /a FIELDS 1 x 9} {150 PHSET KEY /b FIELDS 1 z 0} {300 PHSET KEY /c FIELDS 1 w 4}}
        assert_equal {x 9 y 2} [mmph_all r p:mset:0 /a]
        assert_equal {z 3} [mmph_all r p:mset:0 /b]
        assert_equal {w 4} [mmph_all r p:mset:0 /c]
    }

    test {MM path hash: old DEL removes only older elements} {
        mmph_converge $peer p:odel {{100 PHSET KEY /a FIELDS 1 f0 v0}} {{200 DEL KEY} {300 PHSET KEY /a FIELDS 1 f1 a} {150 PHSET KEY /b FIELDS 1 f2 b}}
        assert_equal {f1 a} [mmph_all r p:odel:0 /a]
        assert_equal 0 [r phpathexists p:odel:0 /b]
    }

    test {MM path hash: old FLUSHDB removes only older elements} {
        mmph_converge $peer p:flush {{100 PHSET KEY /a FIELDS 1 f0 v0} {101 SET p:flush:str x}} {{200 FLUSHDB} {300 PHSET KEY /a FIELDS 1 f1 a}}
        assert_equal {f1 a} [mmph_all r p:flush:0 /a]
    }

    test {MM path hash: an old RESTORE keeps the newer element writes} {
        r phmset p:src /a FIELDS 2 g x f0 old /h FIELDS 1 h y
        set payload [r dump p:src]
        r del p:src
        mmph_converge $peer p:rst {{100 PHMSET KEY /a FIELDS 2 f0 v0 f9 v9}} [list [list 200 RESTORE KEY 0 $payload REPLACE] {300 PHSET KEY /a FIELDS 1 f1 a} {310 PHDEL KEY /a g} {150 PHSET KEY /a FIELDS 1 f0 z}] {{260 PHSET KEY /a FIELDS 1 f0 p} {250 PHSET KEY /a FIELDS 1 f9 q}}
        assert_equal {f0 p f1 a f9 q} [mmph_all r p:rst:0 /a]
        assert_equal {h y} [mmph_all r p:rst:0 /h]
    }

    test {MM path hash: an element write older than the key expire time is for the expired key} {
        set now [clock microseconds]
        set exp_ms [expr {($now - 2500000) / 1000}]
        set base [list [list [expr {$now - 10000000}] PHSET KEY /a FIELDS 1 f0 v0] [list [expr {$now - 9000000}] PEXPIREAT KEY $exp_ms]]
        mmph_converge $peer p:exp $base [list [list [expr {$now - 3000000}] PHSET KEY /a FIELDS 1 f1 a] [list [expr {$now - 2000000}] PHSET KEY /a FIELDS 1 f2 b] [list [expr {$now - 2800000}] PHSET KEY /a FIELDS 1 f0 late]]
        assert_equal {f2 b} [mmph_all r p:exp:0 /a]
    }

    test {MM path hash: the newest write gives the type of the key} {
        set ptype [lindex [mmph_converge $peer t:sp {} {{100 SET KEY x} {200 PHSET KEY /a FIELDS 1 f v}}] 0]
        assert_not_equal {string} $ptype
        assert_equal {string} [lindex [mmph_converge $peer t:ps {} {{100 PHSET KEY /a FIELDS 1 f v} {200 SET KEY x}}] 0]
        assert_equal $ptype [lindex [mmph_converge $peer t:hp {} {{100 HSET KEY f v} {200 PHSET KEY /a FIELDS 1 f v}}] 0]
        assert_equal {hash} [lindex [mmph_converge $peer t:ph {} {{100 PHSET KEY /a FIELDS 1 f v} {200 HSET KEY f v}}] 0]
    }

    test {MM path hash: a client delete of a full path goes out as PHDEL of its fields} {
        r phmset p:out /a FIELDS 2 f1 1 f2 2 /x/1 FIELDS 1 g 1 /x/2 FIELDS 1 h 2 /y FIELDS 1 k 1
        set repl [attach_to_replication_stream]
        r phdel p:out /a
        r phpathdel p:out /x WITHSUBPATHS
        r phpathdel p:out /y
        r phset p:all /a FIELDS 1 f 1
        r phpathdel p:all {} WITHSUBPATHS
        r phdel p:out nosuch
        r set p:end 1
        set frames {}
        while 1 {
            set cmd [read_from_replication_stream $repl]
            if {$cmd eq {}} {fail "no end frame in the replication stream"}
            if {[string tolower [lindex $cmd 0]] ne {rreplay}} continue
            lappend frames [lrange $cmd 5 end]
            if {[lrange $cmd 5 end] eq {set p:end 1}} break
        }
        close_replication_stream $repl
        assert_equal 6 [llength $frames]
        assert_match {PHDEL p:out /a f*} [lindex $frames 0]
        assert_equal {f1 f2} [lsort [lrange [lindex $frames 0] 3 end]]
        assert_match {MULTI * PHDEL p:out /x/1 g * PHDEL p:out /x/2 h} [lindex $frames 1]
        assert_equal {PHDEL p:out /y k} [lindex $frames 2]
        assert_equal {DEL p:all} [lindex $frames 4]
    }

    test {MM path hash: element clocks survive a restart} {
        mmph_apply $peer p:rdb {{1000 PHSET KEY /a FIELDS 1 f0 v0} {1300 PHSET KEY /a FIELDS 1 f1 a}}
        r save
        $peer close
        restart_server 0 true false
        r select 9
        set peer [mmph_peer 0]
        mmph_apply $peer p:rdb {{1250 PHSET KEY /a FIELDS 1 f2 b} {900 PHSET KEY /a FIELDS 1 f0 old} {1200 PHSET KEY /a FIELDS 1 f1 old}}
        assert_equal {f0 v0 f1 a f2 b} [mmph_all r p:rdb /a]
        assert_equal OK [r debug mm-digest-check]
        $peer close
    }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    set A [srv -1 client]
    set B [srv 0 client]
    $A select 9
    $B select 9
    $A replicaof add [srv 0 host] [srv 0 port]
    $B replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
    } else {
        fail "the mesh did not come up"
    }

    proc mmph_same {A B key} {
        expr {[mmph_state $A $key] eq [mmph_state $B $key]}
    }

    # Give frames of another origin to node B, then run script on node A, then give the frames to node A: the frames are concurrent with the script.
    proc mmph_concurrent {A B key frames script} {
        set ts [clock microseconds]
        set rid [incr ::mmph_rid]
        incr ::mmph_rid [llength $frames]
        after 2
        foreach {node level} [list $B 0 SCRIPT {} $A -1] {
            if {$node eq {SCRIPT}} {
                uplevel 1 $script
                continue
            }
            $node config set multi-master-no-forward yes
            set p [mmph_peer $level]
            set r $rid
            foreach f $frames { mm_peer_rreplay $p $::mmph_origin 9 [incr r] $ts {*}$f }
            $p close
            $node config set multi-master-no-forward no
        }
        wait_for_condition 50 100 {
            [mmph_same $A $B $key]
        } else {
            fail "$key did not converge: A=[mmph_state $A $key] B=[mmph_state $B $key]"
        }
    }

    test {MM path hash: a delete of a full path keeps a concurrent new field of the path} {
        $A phmset p:c /a FIELDS 1 f1 1 /x/1 FIELDS 1 g 1
        wait_for_condition 50 100 {[mmph_same $A $B p:c]} else {fail "the setup did not replicate"}
        mmph_concurrent $A $B p:c {{PHSET p:c /a FIELDS 1 f2 x} {PHSET p:c /x/2 FIELDS 1 h y}} {
            $A phdel p:c /a
            $A phpathdel p:c /x WITHSUBPATHS
        }
        assert_equal {f2 x} [mmph_all $A p:c /a]
        assert_equal {h y} [mmph_all $A p:c /x/2]
        assert_equal 0 [$A phpathexists p:c /x/1]
    }

    test {MM path hash: concurrent PHSET of other paths on two nodes keep all paths} {
        set da [valkey_deferring_client -1]
        set db [valkey_deferring_client 0]
        foreach d [list $da $db] { $d select 9; $d read }
        set n 1000
        for {set i 0} {$i < $n} {incr i} {
            $da phset p:mesh /a/$i FIELDS 1 f $i
            $db phset p:mesh /b/$i FIELDS 1 f $i
            $da phset p:mesh /same FIELDS 1 f$i a$i
            $db phset p:mesh /same FIELDS 1 f$i b$i
        }
        for {set i 0} {$i < 2 * $n} {incr i} { $da read; $db read }
        $da close
        $db close
        wait_for_condition 100 100 {
            [$A phpathcount p:mesh] == 2 * $n + 1 && [$B phpathcount p:mesh] == 2 * $n + 1 && [mmph_same $A $B p:mesh]
        } else {
            fail "the nodes differ: A=[$A phpathcount p:mesh] B=[$B phpathcount p:mesh]"
        }
        assert_equal [expr {2 * $n}] [llength [$A phgetall p:mesh /same]]
        wait_for_condition 100 100 {
            [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "the digests differ"
        }
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
    test {MM path hash: a full sync merge merges path hashes element by element} {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set peerA [mmph_peer -1]
        set peerB [mmph_peer 0]
        foreach p [list $peerA $peerB] {
            mmph_apply $p m:p {{100 PHMSET KEY /a FIELDS 2 f0 v0 f1 v1 /b FIELDS 1 g v}}
        }
        mmph_apply $peerA m:p {{300 PHSET KEY /a FIELDS 1 fa A} {320 PHDEL KEY /a f0} {330 PHSET KEY /c FIELDS 1 c A}}
        mmph_apply $peerB m:p {{310 PHSET KEY /a FIELDS 1 fb B} {340 PHSET KEY /a FIELDS 1 f1 newB} {350 PHDEL KEY /b g}}
        $nodeA select 9
        $nodeA replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not sync from nodeB"
        }
        assert_equal {f1 newB fa A fb B} [mmph_all $nodeA m:p /a]
        assert_equal 0 [$nodeA phpathexists m:p /b]
        assert_equal {c A} [mmph_all $nodeA m:p /c]
        assert_equal OK [$nodeA debug mm-digest-check]
        $peerA close
        $peerB close
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no mvcc-tombstone-max-age 0 repl-diskless-sync-delay 0}} {
    proc mmph_calls {r cmd} {
        set line [$r info commandstats]
        if {![regexp "cmdstat_$cmd:calls=(\\d+)" $line -> n]} {return 0}
        return $n
    }

    test {MM path hash: a full sync merge of a large path hash runs PHMSET and PHDEL in batches, one PHDEL for each path} {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        set peerA [mmph_peer -1]
        set peerB [mmph_peer 0]
        set d {}
        set e {}
        set n {}
        for {set i 0} {$i < 1500} {incr i} {
            lappend d f$i
            lappend n /n FIELDS 1 f$i v$i
        }
        for {set i 0} {$i < 20} {incr i} { lappend e f$i }
        set setd [list /d FIELDS 1500]
        foreach f $d { lappend setd $f v }
        set sete [list /e FIELDS 20]
        foreach f $e { lappend sete $f v }
        foreach p [list $peerA $peerB] {
            mmph_apply $p m:big [list [list 100 PHMSET KEY {*}$setd {*}$sete]]
        }
        mmph_apply $peerB m:big [list [list 300 PHDEL KEY /d {*}$d] [list 301 PHDEL KEY /e {*}$e] [list 310 PHMSET KEY {*}$n]]
        $nodeA select 9
        set phdel [mmph_calls $nodeA phdel]
        set phmset [mmph_calls $nodeA phmset]
        $nodeA replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not sync from nodeB"
        }
        assert_equal 1 [$nodeA phpathcount m:big]
        assert_equal 3000 [llength [$nodeA phgetall m:big /n]]
        assert_equal 3 [expr {[mmph_calls $nodeA phdel] - $phdel}]
        assert_equal 2 [expr {[mmph_calls $nodeA phmset] - $phmset}]
        assert_equal OK [$nodeA debug mm-digest-check]
        $nodeA replicaof no one
        $peerA close
        $peerB close
    }

    test {MM path hash: a full sync merge keeps the elements without a clock of both sides} {
        set nodeA [srv -1 client]
        set nodeB [srv 0 client]
        foreach n [list $nodeA $nodeB] {
            $n config set multi-master no
            $n select 9
        }
        $nodeA phmset m:u /a FIELDS 1 x 1 /b FIELDS 1 y 2
        $nodeB phmset m:u /a FIELDS 1 z 3 /c FIELDS 1 w 4
        foreach n [list $nodeA $nodeB] { $n config set multi-master yes }
        $nodeA replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up}
        } else {
            fail "nodeA did not sync from nodeB"
        }
        assert_equal {x 1 z 3} [mmph_all $nodeA m:u /a]
        assert_equal {y 2} [mmph_all $nodeA m:u /b]
        assert_equal {w 4} [mmph_all $nodeA m:u /c]
        $nodeA replicaof no one
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no}} {
    test {MM path hash: a client delete of a path with many fields goes out as PHDEL commands of at most 1024 fields} {
        r select 9
        set cmd [list phset p:many /a FIELDS 1500]
        for {set i 0} {$i < 1500} {incr i} { lappend cmd f$i v }
        r {*}$cmd
        set repl [attach_to_replication_stream]
        r phdel p:many /a
        while 1 {
            set frame [read_from_replication_stream $repl]
            if {$frame eq {}} {fail "no RREPLAY frame in the replication stream"}
            if {[string tolower [lindex $frame 0]] eq {rreplay}} break
        }
        close_replication_stream $repl
        set payload [lrange $frame 5 end]
        assert_equal MULTI [lindex $payload 0]
        set first [lsearch -exact $payload PHDEL]
        set second [lsearch -exact -start [expr {$first + 1}] $payload PHDEL]
        assert_morethan $second $first
        assert_equal 1024 [expr {$second - $first - 6}]
        assert_equal 0 [r exists p:many]
    }
}
