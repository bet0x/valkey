# A node that removes a list on its own (an eviction, a script or a module that does not send its delete) deletes
# nothing: a merge with a peer brings the elements back in their order, with the list writes that came later on each
# side. A DEL that comes later is a delete. A dead upstream holds the GC by progress, so the list states of the removed
# lists stay until the merge.

# Remove all keys of node r only. replica-ignore-maxmemory no: a multi-master node is a replica of its peers.
proc mme_remove {r how} {
    switch $how {
        eviction {
            $r config set maxmemory-policy allkeys-random
            $r config set maxmemory 1
            wait_for_condition 100 50 {[$r dbsize] == 0} else {fail "[$r dbsize] keys"}
            $r config set maxmemory 0
        }
        script {
            $r eval {server.set_repl(server.REPL_NONE); for _, k in ipairs(server.call('keys', '*')) do server.call('del', k) end} 0
        }
        script-aof {
            $r eval {server.set_repl(server.REPL_AOF); for _, k in ipairs(server.call('keys', '*')) do server.call('unlink', k) end} 0
        }
        flushdb - flushall {
            $r eval {server.set_repl(server.REPL_NONE); return server.call(ARGV[1])} 0 $how
        }
        flushdb-aof {
            $r eval {server.set_repl(server.REPL_AOF); return server.call('flushdb')} 0
        }
        module {
            foreach k [$r keys *] {$r mmmod.keydel $k}
        }
    }
    assert_equal 0 [$r dbsize]
}

# The writes before the split: e:<name>:ids has IDs of the pushes, e:<name>:base has base IDs.
proc mme_fill {r} {
    foreach name {still pushed trimmed deleted peer popped set again} {
        $r rpush e:$name:ids a b c
        $r copy e:$name:ids e:$name:base
    }
}

proc mme_lists {r} {
    set out {}
    foreach name {still pushed trimmed deleted peer popped set again} {
        foreach kind {ids base} {lappend out $name:$kind [$r lrange e:$name:$kind 0 -1]}
    }
    return $out
}

proc mme_same {A P} {
    expr {[status $A mm_digest] eq [status $P mm_digest] && [$A dbsize] == [$P dbsize]}
}

set mme_module [file normalize tests/modules/mm_module.so]
set mme_overrides [list save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 \
    replica-ignore-maxmemory no mm-divergence-confirm-time 1 mm-divergence-repair no enable-debug-command yes]

# A restart of A: P does not run from the time when A has no password until the lists of A are compared. Else P connects and its
# later pushes come to A.
foreach {how restart} {eviction none eviction aof eviction rdb script none script-aof aof module aof} {
    if {$how eq {module} && ![file exists $mme_module]} continue
    set overrides $mme_overrides
    if {$how eq {module}} {lappend overrides loadmodule $mme_module}
    if {$restart eq {aof}} {lappend overrides appendonly yes aof-use-rdb-preamble no}
    start_server [list tags {"repl external:skip"} overrides $overrides] {
    start_server [list overrides $mme_overrides] {
        test "MM evict: a list that a node removed on its own comes back with the writes of both nodes ($how, restart $restart)" {
            set A [srv -1 client]
            set P [srv 0 client]
            $A replicaof add [srv 0 host] [srv 0 port]
            $P replicaof add [srv -1 host] [srv -1 port]
            wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $P mm_mesh_closed] == 1} else {fail "the mesh did not close"}
            foreach n [list $A $P] {$n replicaof add 127.0.0.1 1}
            mme_fill $P
            wait_for_condition 100 100 {[mme_same $A $P]} else {fail "no convergence before the split"}

            foreach n [list $A $P] {
                $n config set requirepass [expr {$n eq $A ? "a" : "p"}]
                $n client kill type normal skipme yes
                $n client kill type replica
                $n client kill type primary
            }
            wait_for_condition 100 100 {
                [status $A active_upstream_runtime_links] == 0 && [status $P active_upstream_runtime_links] == 0
            } else {
                fail "a link is up"
            }
            mme_remove $A $how
            foreach kind {ids base} {
                $A rpush e:pushed:$kind d e
                $A lpush e:pushed:$kind z
                $A rpush e:trimmed:$kind d x
                $A rpop e:trimmed:$kind
                $A rpush e:deleted:$kind x
                assert_equal 1 [$A del e:deleted:$kind]
                $A rpush e:again:$kind x
                $P rpush e:peer:$kind p
                $P lpop e:popped:$kind
                $P lset e:set:$kind 1 B
            }
            assert_equal {z d e} [$A lrange e:pushed:base 0 -1]
            if {$how eq {eviction} && $restart eq {none}} {
                mme_remove $A $how
                foreach kind {ids base} {$A rpush e:again:$kind y}
            }
            if {$restart ne {none}} {
                set before [mme_lists $A]
                pause_process [srv 0 pid]
                $A config set requirepass ""
                if {$restart eq {rdb}} {$A config set save "3600 1"} else {assert_equal OK [$A debug mm-digest-check]}
                $A config rewrite
                restart_server -1 true false
                set A [srv -1 client]
                if {$how ne {module}} {assert_equal $before [mme_lists $A]}
                resume_process [srv 0 pid]
            }

            foreach n [list $A $P] {
                $n config set requirepass ""
                $n config set mm-divergence-repair yes
            }
            wait_for_condition 300 100 {[mme_same $A $P] && [$A dbsize] == 14 && [status $A active_upstream_runtime_links] == 1} else {
                fail "no convergence: A [mme_lists $A] P [mme_lists $P]"
            }
            foreach n [list $A $P] {
                set l [mme_lists $n]
                foreach kind {ids base} {
                    assert_equal {a b c} [dict get $l still:$kind]
                    assert_equal {} [dict get $l deleted:$kind]
                    assert_equal {a b c p} [dict get $l peer:$kind]
                    assert_equal {b c} [dict get $l popped:$kind]
                    assert_equal {a B c} [dict get $l set:$kind]
                    assert_equal {z a b c d e} [dict get $l pushed:$kind]
                    assert_equal {a b c d} [dict get $l trimmed:$kind]
                    assert_equal [expr {$how eq {eviction} && $restart eq {none} ? {a b c x y} : {a b c x}}] [dict get $l again:$kind]
                }
                assert_equal 0 [status $n mm_list_resyncs]
                assert_equal OK [$n debug mm-digest-check]
            }
            assert_equal [mme_lists $A] [mme_lists $P]
        }
    }
    }
}

proc mme_link {A P} {
    foreach {n other} [list $A $P $P $A] {
        $n replicaof add [lindex [$other config get bind] 1 0] [lindex [$other config get port] 1]
    }
    wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $P mm_mesh_closed] == 1} else {fail "the mesh did not close"}
}

start_server [list tags {"repl external:skip"} overrides {save {}}] {
start_server {overrides {save {}}} {
    test {MM evict: the GC removes the state of an evicted list, and a push after it deletes nothing on the peer} {
        set A [srv -1 client]
        set P [srv 0 client]
        # old is from before multi-master: it has no clock.
        foreach n [list $A $P] {$n rpush e:old a b c}
        foreach n [list $A $P] {
            foreach {opt val} $mme_overrides {
                if {$opt ni {save enable-debug-command}} {$n config set $opt $val}
            }
            $n config set mvcc-tombstone-max-age 2
        }
        $P rpush e:new a b c
        mme_link $A $P
        wait_for_condition 100 100 {[$A dbsize] == 2} else {fail "no convergence"}
        $P replicaof remove [srv -1 host] [srv -1 port]
        $A replicaof remove [srv 0 host] [srv 0 port]
        mme_remove $A eviction
        wait_for_condition 100 100 {[status $A mvcc_tombstones] == 0 && [status $A mm_list_keys] == 0} else {
            fail "[status $A mvcc_tombstones] tombstones, [status $A mm_list_keys] list states"
        }
        foreach k {e:old e:new} {$A rpush $k d}
        mme_link $A $P
        foreach n [list $A $P] {$n config set mm-divergence-repair yes}
        wait_for_condition 300 100 {[mme_same $A $P] && [$A llen e:new] == 4} else {fail "no convergence: [$A lrange e:new 0 -1] [$P lrange e:new 0 -1]"}
        foreach k {e:old e:new} {
            assert_equal {a b c d} [lsort [$A lrange $k 0 -1]]
            assert_equal [$A lrange $k 0 -1] [$P lrange $k 0 -1]
        }
    }
}
}

# The keys of each type: the writes that make the key, the partial write on the node without the key, the read, and the
# value with all writes. The first word after the command is the key.
set ::mme_types {
    append {{append abc}} {append d} {get} abcd
    setrange {{set abcdef}} {setrange 2 ZZ} {get} abZZef
    setbit {{set aaaa}} {setbit 6 1} {get} caaa
    incr {{set 100}} {incr} {get} 101
    incrnew {{incrby 100}} {incr} {get} 101
    incrf {{incrbyfloat 1.5}} {incrbyfloat 2} {get} 3.5
    hll {{pfadd a b c}} {pfadd d e} {pfcount} 5
    hash {{hset f1 v f2 v}} {hset f3 v} {hgetall} {f1 v f2 v f3 v}
    hincr {{hset f1 10 f2 1}} {hincrby f1 5} {hgetall} {f1 15 f2 1}
    hincrnew {{hincrby f1 10}} {hincrby f1 5} {hgetall} {f1 15}
    set {{sadd a b}} {sadd c} {smembers} {a b c}
    setnew {{restore}} {sadd c} {smembers} {a b c}
    zset {{zadd 1 a 2 b}} {zadd 3 c} {zrange 0 -1 withscores} {1 2 3 a b c}
    zincr {{zadd 1 a 2 b}} {zincrby 5 a} {zrange 0 -1 withscores} {2 6 a b}
    stream {{xadd 1-1 f v} {xadd 2-1 f v}} {xadd 3-1 f v} {xrange - +} {{1-1 {f v}} {2-1 {f v}} {3-1 {f v}}}
}

proc mme_type_write {r key write} {
    if {$write eq {restore}} {
        $r sadd $key:tmp a b
        $r restore $key 0 [$r dump $key:tmp]
        $r del $key:tmp
        return
    }
    $r [lindex $write 0] $key {*}[lrange $write 1 end]
}

proc mme_type_values {r prefix} {
    set out {}
    foreach {type fill write read expected} $::mme_types {
        set v [$r [lindex $read 0] $prefix:$type {*}[lrange $read 1 end]]
        if {$type ni {append setrange setbit incr incrnew incrf hll stream}} {set v [lsort $v]}
        lappend out $type $v
    }
    return $out
}

proc mme_type_expected {} {
    set out {}
    foreach {type fill write read expected} $::mme_types {
        if {$type ni {append setrange setbit incr incrnew incrf hll stream}} {set expected [lsort $expected]}
        lappend out $type $expected
    }
    return $out
}

proc mme_unlink {A P} {
    foreach {n other} [list $A $P $P $A] {
        $n replicaof remove [lindex [$other config get bind] 1 0] [lindex [$other config get port] 1]
    }
    wait_for_condition 100 100 {
        [status $A active_upstream_runtime_links] == 0 && [status $P active_upstream_runtime_links] == 0
    } else {
        fail "a link is up"
    }
}

# Node n merges the data of node from, which has no upstream. The merge can end after the return.
proc mme_merge_one_way {n from} {
    set full [status $from sync_full]
    $from debug change-repl-id
    $n replicaof add [lindex [$from config get bind] 1 0] [lindex [$from config get port] 1]
    wait_for_condition 100 100 {
        [status $from sync_full] > $full && [status $n active_upstream_runtime_links] == 1 && [status $n mm_merge_in_progress] == 0
    } else {
        fail "no merge"
    }
}

proc mme_type_fill {A P prefix} {
    foreach {type fill write read expected} $::mme_types {
        foreach w $fill {mme_type_write $P $prefix:$type $w}
    }
    wait_for_condition 100 100 {[mme_type_values $A $prefix] eq [mme_type_values $P $prefix]} else {fail "no convergence of $prefix"}
}

set mme_rounds {all-gc none P node-gc P P peer-gc A P no-gc both P own none A}
foreach {how conflict restart} {eviction lww none eviction add-wins none eviction lww aof eviction lww rdb script lww none module lww none flushdb lww none flushdb-aof lww aof flushall add-wins none} {
    if {$how eq {module} && ![file exists $mme_module]} continue
    set rounds [expr {$how eq {eviction} && $restart eq {none} ? $mme_rounds : [lrange $mme_rounds 3 5]}]
    set overrides [concat $mme_overrides [list mm-set-conflict $conflict]]
    if {$how eq {module}} {lappend overrides loadmodule $mme_module}
    if {$restart eq {aof}} {lappend overrides appendonly yes aof-use-rdb-preamble no}
    start_server [list tags {"repl external:skip"} overrides $overrides] {
    start_server [list overrides $overrides] {
        test "MM evict: a partial write on a node that removed the key on its own is not the base of the key ($how, $conflict, restart $restart)" {
            set A [srv -1 client]
            set P [srv 0 client]
            mme_link $A $P
            $P flushall
            foreach {round paused writer} $rounds {
                mme_type_fill $A $P $round
                foreach {name n} [list A $A P $P] {$n debug mm-gc-pause [expr {$paused in [list $name both]}]}
                mme_remove $A $how
                if {$writer eq {A}} {mme_unlink $A $P}
                foreach {type fill write read expected} $::mme_types {
                    mme_type_write [set $writer] $round:$type $write
                }
                if {$writer eq {P}} {
                    wait_for_condition 100 100 {[$A dbsize] == [llength $::mme_types] / 5} else {fail "[$A dbsize] keys"}
                    set last [dict get [$A multimaster keyinfo $round:stream] value_clock]
                    foreach {name n} [list A $A P $P] {
                        if {$paused in [list $name both]} continue
                        wait_for_condition 100 100 {[status $n mm_ops_gc_floor] > $last && [status $n mm_ops_entries] == 0} else {
                            fail "no GC on $name"
                        }
                    }
                    mme_unlink $A $P
                }
                if {$restart ne {none} && $round eq {node-gc}} {
                    set before [mme_type_values $A $round]
                    set since [dict get [$A multimaster keyinfo $round:set] partial_clock]
                    assert {$since > 0}
                    if {$restart eq {rdb}} {$A config set save "3600 1"}
                    $A config rewrite
                    restart_server -1 true false
                    set A [srv -1 client]
                    $A debug mm-gc-pause 1
                    assert_equal $before [mme_type_values $A $round]
                    assert_equal $since [dict get [$A multimaster keyinfo $round:set] partial_clock]
                }

                mme_merge_one_way $P $A
                set expected [mme_type_expected]
                wait_for_condition 100 100 {[mme_type_values $P $round] eq $expected} else {
                    fail "$round: P [mme_type_values $P $round] after its merge"
                }
                foreach n [list $A $P] {
                    $n debug mm-gc-pause 0
                    $n config set mm-divergence-repair yes
                }
                $A replicaof add [srv 0 host] [srv 0 port]
                wait_for_condition 300 100 {[mme_same $A $P] && [mme_type_values $A $round] eq $expected} else {
                    fail "$round: A [mme_type_values $A $round] P [mme_type_values $P $round]"
                }
                assert_equal $expected [mme_type_values $P $round]
                foreach n [list $A $P] {
                    assert_equal 0 [dict get [$n multimaster keyinfo $round:set] partial_clock]
                    assert_equal OK [$n debug mm-digest-check]
                    $n config set mm-divergence-repair no
                }
                wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $P mm_mesh_closed] == 1} else {fail "the mesh did not close"}
                $P flushall
                wait_for_condition 100 100 {[$A dbsize] == 0} else {fail "the flush did not come"}
            }
        }
    }
    }
}

# Keys with the elements f1, f2 and f3 in three writes: the write of one element (%e: its name, %i: its number), the
# command that removes elements in a script without replication, the write of f4 after it, and the read.
set ::mme_elem_keys {
    hash:hdel {hset %e v} {hdel f1} {hkeys}
    hash:hdelall {hset %e v} {hdel f1 f2 f3} {hkeys}
    set:srem {sadd %e} {srem f1 f3} {smembers}
    set:spop {sadd %e} {spop 2} {smembers}
    zset:zrem {zadd 1 %e} {zrem f1} {zrange 0 -1}
    zset:range {zadd 1 %e} {zremrangebyrank 0 1} {zrange 0 -1}
    stream:xdel {xadd %i-1 f %e} {xdel 1-1} {xrange - +}
    stream:xtrim {xadd %i-1 f %e} {xtrim maxlen 1} {xrange - +}
    list:lrem {rpush %e} {lrem 0 f1} {lrange 0 -1}
    list:lpop {rpush %e} {lpop 3} {lrange 0 -1}
    list:ltrim {rpush %e} {ltrim 1 1} {lrange 0 -1}
    pathhash:phdel {phmset /p FIELDS 1 %e v} {phdel /p f1} {phgetall /p}
}

proc mme_elem_do {r key cmd} {$r [lindex $cmd 0] $key {*}[lrange $cmd 1 end]}

proc mme_elem_add {r round i} {
    foreach {name add remove read} $::mme_elem_keys {mme_elem_do $r $round:$name [string map [list %e f$i %i $i] $add]}
}

# The keys that have other elements than f1 to f<n>, with their elements.
proc mme_elem_bad {r round n} {
    set want {}
    for {set i 1} {$i <= $n} {incr i} {lappend want f$i}
    set bad {}
    foreach {name add remove read} $::mme_elem_keys {
        set got [mme_elem_do $r $round:$name $read]
        switch -glob $name {
            stream:* {set got [lmap e $got {lindex $e 1 1}]}
            pathhash:* {set got [dict keys $got]}
        }
        if {![string match list:* $name]} {set got [lsort $got]}
        if {$got ne $want} {lappend bad $name $got}
    }
    return $bad
}

foreach {conflict restart} {lww none add-wins none lww aof} {
    set overrides [concat $mme_overrides [list mm-set-conflict $conflict]]
    if {$restart eq {aof}} {lappend overrides appendonly yes aof-use-rdb-preamble no}
    start_server [list tags {"repl external:skip"} overrides $overrides] {
    start_server [list overrides $overrides] {
        test "MM evict: elements that a script removed without replication are no deletes ($conflict, restart $restart)" {
            set A [srv -1 client]
            set P [srv 0 client]
            mme_link $A $P
            set repl [expr {$restart eq {aof} ? {REPL_AOF} : {REPL_NONE}}]
            foreach {round paused} {all-gc none node-gc P peer-gc A no-gc both} {
                foreach i {1 2 3} {mme_elem_add $P $round $i}
                wait_for_condition 100 100 {[mme_same $A $P]} else {fail "no convergence of $round"}
                foreach {name n} [list A $A P $P] {$n debug mm-gc-pause [expr {$paused in [list $name both]}]}
                foreach {name add remove read} $::mme_elem_keys {
                    $A eval {server.set_repl(server[ARGV[1]]); return server.call(ARGV[2], KEYS[1], unpack(ARGV, 3))} 1 $round:$name $repl {*}$remove
                }
                assert_equal [llength $::mme_elem_keys] [expr {2 * [llength [mme_elem_bad $A $round 3]]}]
                mme_elem_add $P $round 4
                wait_for_condition 100 100 {[lindex [$A xrange $round:stream:xdel - +] end 0] eq {4-1}} else {fail "the writes did not come"}
                assert_equal {} [mme_elem_bad $P $round 4]
                assert {[dict get [$A multimaster keyinfo $round:hash:hdel] partial_clock] > 0}
                foreach {name n} [list A $A P $P] {
                    if {$paused in [list $name both]} continue
                    wait_for_condition 150 100 {[status $n mvcc_element_clocks] == 0} else {fail "no GC on $name"}
                }
                mme_unlink $A $P
                if {$restart ne {none} && $round in {node-gc no-gc}} {
                    set before [mme_elem_bad $A $round 4]
                    $A config rewrite
                    restart_server -1 true false
                    set A [srv -1 client]
                    assert_equal $before [mme_elem_bad $A $round 4]
                    assert {[dict get [$A multimaster keyinfo $round:hash:hdel] partial_clock] > 0}
                }
                mme_merge_one_way $P $A
                wait_for_condition 100 100 {[status $P mm_merge_in_progress] == 0} else {fail "the merge did not end"}
                after 500
                assert_equal {} [mme_elem_bad $P $round 4]
                foreach n [list $A $P] {
                    $n debug mm-gc-pause 0
                    $n config set mm-divergence-repair yes
                }
                $A replicaof add [srv 0 host] [srv 0 port]
                wait_for_condition 300 100 {[mme_same $A $P] && [mme_elem_bad $A $round 4] eq {}} else {
                    fail "$round: A [mme_elem_bad $A $round 4] P [mme_elem_bad $P $round 4]"
                }
                assert_equal {} [mme_elem_bad $P $round 4]
                foreach n [list $A $P] {
                    assert_equal OK [$n debug mm-digest-check]
                    $n config set mm-divergence-repair no
                }
                wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $P mm_mesh_closed] == 1} else {fail "the mesh did not close"}
                $P flushall
                wait_for_condition 100 100 {[$A dbsize] == 0} else {fail "the flush did not come"}
            }
        }
    }
    }
}

start_server [list tags {"repl external:skip"} overrides $mme_overrides] {
start_server [list overrides $mme_overrides] {
start_server {overrides {save {}}} {
    test {MM evict: a full write, a delete, an expire and a flush after the remove win, and a replica has the state} {
        set A [srv -2 client]
        set P [srv -1 client]
        set R [srv 0 client]
        $R replicaof [srv -2 host] [srv -2 port]
        wait_for_sync $R
        mme_link $A $P
        foreach k {set del expire part} {
            $P set s:$k 100
            $P hset h:$k f 1 g 1
            $P sadd m:$k a b
        }
        $P select 5
        $P sadd flushed a b
        $P select 9
        wait_for_condition 100 100 {[mme_same $A $P]} else {fail "no convergence"}
        $A select 5
        $P select 5
        wait_for_condition 100 100 {[$A scard flushed] == 2} else {fail "db 5 did not come"}
        $A select 9
        $P select 9
        mme_unlink $A $P
        mme_remove $A eviction
        foreach k {set del expire part} {
            $A incr s:$k
            $A hset h:$k n 1
            $A sadd m:$k n
        }
        foreach {k v} {s:set 7 h:set 7 m:set 7} {$A set $k $v}
        foreach k {s:del h:del m:del} {assert_equal 1 [$A del $k]}
        foreach k {s:expire h:expire m:expire} {$A pexpire $k 1}
        wait_for_condition 100 100 {[$A dbsize] == 6} else {fail "[$A keys *]"}
        $A select 5
        $A sadd flushed x
        $A flushdb
        $A sadd flushed y
        $A select 9
        wait_for_ofs_sync $A $R
        $R select 9
        foreach k {s:part h:part m:part} {
            set since [dict get [$A multimaster keyinfo $k] partial_clock]
            assert {$since > 0}
            assert_equal $since [dict get [$R multimaster keyinfo $k] partial_clock]
        }
        foreach k {s:set h:set m:set s:del h:del m:del s:expire h:expire m:expire} {
            assert_equal 0 [dict get [$A multimaster keyinfo $k] partial_clock]
        }

        mme_merge_one_way $P $A
        foreach n [list $A $P] {$n config set mm-divergence-repair yes}
        $A replicaof add [srv -1 host] [srv -1 port]
        wait_for_condition 300 100 {[mme_same $A $P] && [$A get s:part] == 101} else {fail "A [$A keys *] P [$P keys *]"}
        foreach n [list $A $P] {
            assert_equal {h:part h:set m:part m:set s:part s:set} [lsort [$n keys *]]
            foreach k {s:set h:set m:set} {assert_equal 7 [$n get $k]}
            assert_equal 101 [$n get s:part]
            assert_equal {1 1 1 f g n} [lsort [$n hgetall h:part]]
            assert_equal {a b n} [lsort [$n smembers m:part]]
            $n select 5
            assert_equal y [$n smembers flushed]
            $n select 9
        }
    }
}
}
}

if {[file exists $mme_module]} {
set overrides [concat $mme_overrides [list loadmodule $mme_module]]
start_server [list tags {"repl external:skip"} overrides $overrides] {
start_server [list overrides $overrides] {
    test {MM evict: a module delete is a delete only if the module replicates it} {
        set A [srv -1 client]
        set P [srv 0 client]
        mme_link $A $P
        foreach k {sent own} {
            $P set s:$k 1
            $P hset h:$k f 1
        }
        wait_for_condition 100 100 {[mme_same $A $P]} else {fail "no convergence"}
        foreach t {s h} {
            $A mmmod.keydel $t:sent replicate
            $A mmmod.keydel $t:own
        }
        wait_for_condition 100 100 {[lsort [$P keys *]] eq {h:own s:own}} else {fail "[$P keys *]"}
        assert_equal 0 [$A dbsize]
        foreach t {s h} {
            foreach n [list $A $P] {assert_equal 0 [dict get [$n multimaster keyinfo $t:sent] partial_clock]}
            assert_equal 1 [dict get [$A multimaster keyinfo $t:sent] tombstone]
            assert {[dict get [$A multimaster keyinfo $t:own] partial_clock] > 0}
            assert_equal 0 [dict get [$A multimaster keyinfo $t:own] tombstone]
        }
        foreach n [list $A $P] {$n config set mm-divergence-repair yes}
        wait_for_condition 300 100 {[mme_same $A $P] && [$A dbsize] == 2} else {fail "A [$A keys *] P [$P keys *]"}
        assert_equal {h:own s:own} [lsort [$P keys *]]
    }
}
}
}

start_server [list tags {"repl external:skip"} overrides $mme_overrides] {
start_server [list overrides $mme_overrides] {
    test {MM evict: a DEL of a key that this node evicted deletes it on the peer, a DEL of another missing key sends nothing} {
        set A [srv -1 client]
        set P [srv 0 client]
        mme_link $A $P
        foreach cmd {del unlink multi} {
            $P set s:$cmd 1
            $P incr n:$cmd
            $P hset h:$cmd f 1
            $P sadd m:$cmd a b
            $P zadd z:$cmd 1 a
            $P xadd x:$cmd * f v
            $P rpush l:$cmd a b
        }
        $P set stay 1
        wait_for_condition 100 100 {[mme_same $A $P]} else {fail "no convergence"}
        mme_remove $A eviction
        foreach t {s n h m z x l} {
            assert_equal 0 [$A del $t:del]
            assert_equal 0 [$A unlink $t:unlink]
        }
        assert_equal 0 [$A del {*}[lmap t {s n h m z x l} {set _ $t:multi}]]
        wait_for_condition 100 100 {[$P keys *] eq {stay}} else {fail "[$P keys *]"}
        foreach t {s n h m z x l} {
            foreach n [list $A $P] {assert_equal 1 [dict get [$n multimaster keyinfo $t:del] tombstone]}
            assert_equal 0 [dict get [$A multimaster keyinfo $t:del] partial_clock]
        }

        # A tombstone, and a key that the node never had: no frame.
        set dirty [status $A rdb_changes_since_last_save]
        assert_equal 0 [$A del s:del l:unlink never]
        assert_equal $dirty [status $A rdb_changes_since_last_save]
        assert_equal "" [dict get [$A multimaster keyinfo never] origin]

        $P rpush l:del new
        foreach n [list $A $P] {$n config set mm-divergence-repair yes}
        wait_for_condition 300 100 {[mme_same $A $P] && [$A dbsize] == 2} else {fail "A [$A keys *] P [$P keys *]"}
        assert_equal new [$A lrange l:del 0 -1]
        assert_equal {l:del stay} [lsort [$P keys *]]
    }
}
}

# The TTL of a key that an eviction or its last element write removed, and that a write makes again. The GC removes the
# element entry of an existing key, so the TTL must not depend on the time of the GC.
proc mme_ttls {r keys} {
    lmap k $keys {list $k [$r pexpiretime $k]}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0
    replica-ignore-maxmemory no mvcc-tombstone-max-age 1}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    test {MM evict: a plain replica gives a key that comes back the TTL that its primary gives it, also when the GC ran before} {
        set S [srv -1 client]
        set R [srv 0 client]
        $R replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "no link"}
        set at [expr {[clock milliseconds] + 600000}]
        set keys {t:h t:s t:z t:l}
        foreach how {evict empty} {
            $S hset t:h b 1
            $S sadd t:s b
            $S zadd t:z 1 b
            $S rpush t:l b
            foreach k $keys {$S pexpireat $k $at}
            wait_for_condition 100 100 {[status $S mvcc_key_elems_entries] == 0} else {fail "the GC did not remove the entries"}
            wait_for_ofs_sync $S $R
            if {$how eq {evict}} {
                mme_remove $S eviction
            } else {
                $S hdel t:h b
                $S srem t:s b
                $S zrem t:z b
                $S lpop t:l
            }
            wait_for_condition 100 50 {[$R dbsize] == 0} else {fail "R has keys: [$R keys *]"}
            $S hincrby t:h a 2
            $S sadd t:s a
            $S zincrby t:z 2 a
            $S rpush t:l a
            wait_for_ofs_sync $S $R
            set want [lmap k $keys {list $k $at}]
            assert_equal [list $how $want] [list $how [mme_ttls $S $keys]]
            assert_equal [list $how $want] [list $how [mme_ttls $R $keys]]
            $S del {*}$keys
        }
    }
}
}

# The DEL of an eviction and the DEL of an expire are the same command for a plain replica. R does not use its clock to tell
# them apart: here its clock is after the TTL when S evicts the keys, and right again at the end.
if {[mm_skew_shim] ne ""} {
set mme_skew_file [file normalize [tmpfile mme_skew]]
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0
    replica-ignore-maxmemory no mvcc-tombstone-max-age 1}} {
start_server_with_clock_skew $mme_skew_file {overrides {save {} repl-diskless-sync-delay 0}} {
    test {MM evict: a plain replica with a clock after the TTL of an evicted key gives the key that comes back its TTL} {
        set S [srv -1 client]
        set R [srv 0 client]
        mm_skew_set $mme_skew_file 700000000
        $R replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "no link"}
        set at [expr {[clock milliseconds] + 600000}]
        set keys {t:h t:s t:z t:l}
        $S hset t:h b 1
        $S sadd t:s b
        $S zadd t:z 1 b
        $S rpush t:l b
        foreach k $keys {$S pexpireat $k $at}
        wait_for_condition 100 100 {[status $S mvcc_key_elems_entries] == 0} else {fail "the GC did not remove the entries"}
        wait_for_ofs_sync $S $R
        mme_remove $S eviction
        $S hset t:h a 2
        $S sadd t:s a
        $S zadd t:z 2 a
        $S rpush t:l a
        wait_for_ofs_sync $S $R
        mm_skew_set $mme_skew_file 0
        set want [lmap k $keys {list $k $at}]
        assert_equal $want [mme_ttls $S $keys]
        assert_equal $want [mme_ttls $R $keys]
    }
}
}
}

# The GC of S removes the state of an evicted list, and S pushes to the list before R can do anything: R gets all in one batch. R must
# not keep the old state: its base clock is newer than the pushes of P, so as a multi-master node R would refuse them, and S takes them.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0
    replica-ignore-maxmemory no mvcc-tombstone-max-age 1}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    test {MM evict: a plain replica removes the state of an evicted list in the place of the stream where its primary removed it} {
        set P [srv -2 client]
        set S [srv -1 client]
        set R [srv 0 client]
        $R replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "no link"}
        $P rpush l p1 p2
        after 10
        $S rpush src a
        $S copy src l
        wait_for_ofs_sync $S $R
        pause_process [srv 0 pid]
        mme_remove $S eviction
        wait_for_condition 100 100 {[status $S mm_list_keys] == 0} else {fail "the GC did not remove the list states"}
        $S rpush l n
        resume_process [srv 0 pid]
        wait_for_ofs_sync $S $R
        after 1500
        $R config set active-replica yes
        $R config set multi-master yes
        $R config set replica-read-only no
        $R replicaof no one
        foreach n [list $S $R] {
            $n replicaof [srv -2 host] [srv -2 port]
            wait_for_condition 100 100 {[status $n master_link_status] eq {up}} else {fail "no merge"}
        }
        assert_equal {{p1 n p2} {p1 n p2}} [list [$S lrange l 0 -1] [$R lrange l 0 -1]]
    }
}
}
}

# The list states of node r, from the first field mm-list of its RDB.
proc mme_list_states {r} {
    $r config set rdbcompression no
    wait_for_condition 100 100 {![catch {$r save} err]} else {fail $err}
    set f [open [file join [lindex [$r config get dir] 1] [lindex [$r config get dbfilename] 1]] rb]
    set data [read $f]
    close $f
    set at [string first "mm-list-0" $data]
    if {$at < 0} {return {}}
    binary scan [string range $data $at+9 $at+10] cucu b1 b2
    set n [expr {$b1 < 64 ? $b1 : ($b1 & 63) * 256 + $b2}]
    return [string range $data $at+11 [expr {$at + 9 + $n}]]
}

# P takes the new element of an evicted list from S, and S merges from P after the GC passed that write: the merge changes only the
# state of the list on S (the list is complete now). R must get that state, and not keep the state of an evicted list.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0
    replica-ignore-maxmemory no mvcc-tombstone-max-age 1}} {
start_server {overrides {save {} repl-diskless-sync-delay 0}} {
    test {MM evict: a plain replica gets the list state that a merge without a change of the data changed} {
        set P [srv -2 client]
        set S [srv -1 client]
        set R [srv 0 client]
        $R replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[status $R master_link_status] eq {up}} else {fail "no link"}
        $S rpush l a
        mme_remove $S eviction
        $S rpush l b
        $P replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[$P lrange l 0 -1] eq {b}} else {fail "P has no list"}
        $P replicaof no one
        after 3000
        wait_for_ofs_sync $S $R
        set before [mme_list_states $S]
        assert_equal $before [mme_list_states $R]
        $S replicaof [srv -2 host] [srv -2 port]
        wait_for_log_messages -1 {"*MM merge: no change to the local data*"} 0 100 100
        wait_for_ofs_sync $S $R
        assert {$before ne {} && [mme_list_states $S] ne $before}
        assert_equal [mme_list_states $S] [mme_list_states $R]
        assert_equal {b b} [list [$S lrange l 0 -1] [$R lrange l 0 -1]]
    }
}
}
}

# P never had the keys: it takes them from S. Then S merges from P. The last TTL write is older than the GC cutoff of S,
# the new partial write is not: S has the log of the key, and only the value has the TTL.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0
    replica-ignore-maxmemory no mvcc-tombstone-max-age 3}} {
start_server {overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0}} {
    test {MM evict: a merge keeps the TTL of an evicted key that a partial write made again and whose element entry the GC removed} {
        set S [srv -1 client]
        set P [srv 0 client]
        set at [expr {[clock milliseconds] + 600000}]
        set keys {m:cnt m:str m:h m:z}
        $S incr m:cnt
        $S set m:str 1
        $S hset m:h b 1
        $S zadd m:z 1 b
        foreach k $keys {$S pexpireat $k $at}
        mme_remove $S eviction
        after 4000
        $S incr m:cnt
        $S append m:str x
        $S hincrby m:h a 2
        $S zincrby m:z 2 a
        wait_for_condition 100 20 {[status $S mvcc_key_elems_entries] == 0} else {fail "the GC did not remove the entries"}
        $S debug mm-gc-pause 1
        assert_equal 4 [status $S mm_ops_entries]
        set want [lmap k $keys {list $k $at}]
        assert_equal $want [mme_ttls $S $keys]
        $P replicaof [srv -1 host] [srv -1 port]
        wait_for_condition 100 100 {[$P dbsize] == 4 && [status $P mm_merge_in_progress] == 0} else {fail "P has [$P keys *]"}
        assert_equal $want [mme_ttls $P $keys]
        $P replicaof no one
        $P set m:end 1
        $S replicaof [srv 0 host] [srv 0 port]
        wait_for_condition 100 100 {[$S exists m:end] && [status $S mm_merge_in_progress] == 0} else {fail "no merge"}
        assert_equal $want [mme_ttls $S $keys]
    }
}
}

# The clocks of evicted keys use at most 5% of maxmemory. An older write of such a key that comes later does not make the
# key again, neither with the old value nor with a part of it. P has a cut link during the writes, so A gets its older frames
# after the clocks went. The state is the same after a restart of A and on a plain replica.
foreach aof {no yes} {
    set overrides [list save {} appendonly $aof active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 \
        replica-ignore-maxmemory no mm-divergence-confirm-time 1 mm-divergence-repair no enable-debug-command yes]
    start_server [list tags {"repl external:skip"} overrides $overrides] {
    start_server [list overrides $overrides] {
    start_server {overrides {save {} repl-diskless-sync-delay 0}} {
        test "MM evict: a late older write of an evicted key whose clock went for the memory limit is refused, appendonly $aof" {
            set A [srv -2 client]
            set P [srv -1 client]
            set R [srv 0 client]
            mme_link $A $P
            $R replicaof [srv -2 host] [srv -2 port]
            $A mset invalid 1 stay 1
            wait_for_condition 100 100 {[mme_same $A $P] && [status $R master_link_status] eq {up} && [$P exists stay]} else {fail "no convergence"}
            foreach {n pass} [list $A a $P p] {
                $n config set requirepass $pass
                $n auth $pass
                $n client kill type normal skipme yes
                $n client kill type primary
            }
            $P client kill type replica
            foreach id [regexp -all -inline {id=\d+ addr=\S+ [^\n]*flags=[^\n]*} [$A client list type replica]] {
                if {![string match "*:[srv 0 port] *" $id]} {catch {$A client kill id [string range [lindex $id 0] 3 end]}}
            }
            wait_for_condition 100 100 {[status $A mm_peers_connected] == 0 && [status $P mm_peers_connected] == 0} else {fail "a link is up"}

            # The older writes of P, then the newer writes of A.
            $P set str old
            $P incrby num 5
            $P hset hash f old g old
            $P mset pair old other old
            $P set ttl old ex 1000
            after 5
            $A set str new
            $A incrby num 7
            $A hset hash f new
            $A set pair new
            $A set ttl new ex 1000
            $A set deleted 1
            $A del deleted

            $A config set maxmemory-policy allkeys-random
            $A config set maxmemory 1
            wait_for_condition 100 100 {[$A dbsize] == 0 && [status $A mm_evicted_clocks_memory] == 0 && [status $A mm_evicted_clocks_removed] == 7} else {
                fail "[$A dbsize] keys, [status $A mm_evicted_clocks_memory] bytes, [status $A mm_evicted_clocks_removed] clocks removed"
            }
            foreach k {str num hash pair ttl} {assert_equal 0 [dict get [$A multimaster keyinfo $k] partial_clock]}
            assert_equal 1 [dict get [$A multimaster keyinfo deleted] tombstone]
            assert_equal 1 [status $A mvcc_tombstones]
            $A config set maxmemory 1gb
            if {$aof} {
                $A config set aof-use-rdb-preamble no
                $A bgrewriteaof
                waitForBgrewriteaof $A
                $A debug loadaof
            } else {
                $A debug reload
            }
            assert_equal 0 [$A del invalid]
            foreach n [list $A $P] {$n config set requirepass ""}
            wait_for_condition 200 100 {[$P get str] eq {new} && [$P get num] == 12 && [$P get pair] eq {new} && ![$P exists invalid]} else {
                fail "P has [$P mget str num pair invalid], A has [$A mget str num pair invalid] [$A hgetall hash]"
            }
            wait_for_condition 100 100 {[$A get other] eq {old} && [status $A mm_evicted_late_refused] == 5} else {
                fail "[status $A mm_evicted_late_refused] refused, A has [$A keys *], num [$A get num] [$A multimaster keyinfo num]"
            }
            assert_equal other [$A keys *]
            wait_for_ofs_sync $A $R
            assert_equal other [$R keys *]

            # A newer write makes the key.
            $P set str newer
            $P hset hash f newer
            wait_for_condition 100 100 {[$A get str] eq {newer} && [$A hgetall hash] eq {f newer}} else {fail "A has [$A get str] [$A hgetall hash]"}
        }
    }
    }
    }
}

# With a volatile policy a key without a TTL never goes. The late write of such a key in the slot of an evicted key is refused
# too, because the node cannot know if it had a newer value. When the peer has all writes that the node had, one merge brings the
# key. A third node that is down and new writes on both nodes do not delay it.
start_server [list tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 1 mm-divergence-repair no enable-debug-command yes}] {
start_server [list overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 1 mm-divergence-repair no enable-debug-command yes}] {
start_server [list overrides {save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 mm-divergence-confirm-time 1 mm-divergence-repair no enable-debug-command yes}] {
    test {MM evict: late writes of keys without a TTL arrive on a node with a volatile policy, in the slots of evicted keys} {
        set A [srv -2 client]
        set P [srv -1 client]
        set C [srv 0 client]
        mme_link $A $P
        foreach {n other} [list $A $C $C $A $P $C $C $P] {
            $n replicaof add [lindex [$other config get bind] 1 0] [lindex [$other config get port] 1]
        }
        wait_for_condition 200 100 {[status $A mm_mesh_closed] == 1 && [status $P mm_mesh_closed] == 1 && [status $C mm_mesh_closed] == 1} else {
            fail "the mesh of three nodes did not close"
        }
        $A set stay 1
        $C set third 1
        wait_for_condition 100 100 {[mme_same $A $P] && [mme_same $A $C] && [$P mget stay third] eq {1 1} && [$A exists third]} else {fail "no convergence"}
        catch {$C shutdown nosave}
        wait_for_condition 100 100 {[status $A mm_peers_connected] == 1 && [status $P mm_peers_connected] == 1} else {fail "C is up"}
        foreach {n pass} [list $A a $P p] {
            $n config set requirepass $pass
            $n auth $pass
            $n client kill type normal skipme yes
            $n client kill type primary
            $n client kill type replica
        }
        wait_for_condition 100 100 {[status $A mm_peers_connected] == 0 && [status $P mm_peers_connected] == 0} else {fail "a link is up"}
        $P set {{a}both} old
        $P set {{a}plain} v
        $P incrby {{b}num} 5
        $P rpush {{b}list} x y
        after 5
        $A set {{a}both} new ex 1000
        $A set {{b}cache} 1 ex 1000
        $A config set maxmemory-policy volatile-lru
        $A config set maxmemory 1
        wait_for_condition 100 100 {[lsort [$A keys *]] eq {stay third} && [status $A mm_evicted_clocks_removed] == 2} else {
            fail "A has [$A keys *], [status $A mm_evicted_clocks_removed] clocks removed"
        }
        # The script writes on the full node too.
        set writers [list [exec {*}[valkeycli [srv -2 host] [srv -2 port] [list -a a -n [expr {$::singledb ? 0 : 9}] -r 100000000]] eval "#!lua flags=allow-oom\nreturn redis.call('incr', KEYS\[1\])" 1 wa > /dev/null 2> /dev/null &]]
        lappend writers [exec {*}[valkeycli [srv -1 host] [srv -1 port] [list -a p -n [expr {$::singledb ? 0 : 9}] -r 100000000]] incr wp > /dev/null 2> /dev/null &]
        wait_for_condition 50 100 {[$A get wa] > 100 && [$P get wp] > 100} else {fail "the writers do not run: [$A get wa] [$P get wp]"}

        # The node stays full: the convergence check sees a node that evicts, and starts no repair.
        foreach n [list $A $P] {$n config set requirepass ""}
        wait_for_condition 300 100 {[$P get {{a}both}] eq {new} && [status $A mm_evicted_late_refused] >= 4} else {
            fail "P has [$P get {{a}both}], A refused [status $A mm_evicted_late_refused]"
        }
        wait_for_condition 400 100 {[$A get {{a}plain}] eq {v} && [$A get {{b}num}] == 5 && [$A lrange {{b}list} 0 -1] eq {x y} && [$A get {{a}both}] ne {old}} else {
            fail "A has [$A keys *], both [$A get {{a}both}], status [status $A mm_status], evicting [status $A mm_evicting_origins]"
        }
        assert_equal 1 [status $A mm_evicted_late_merges]
        assert_equal 1 [status $A mm_peers_connected]
        after 3000
        assert_equal {v 5 1} [$A mget {{a}plain} {{b}num} stay]
        assert_not_equal old [$A get {{a}both}]
        assert_equal 1 [status $A mm_evicted_late_merges]
        set w [list [$A get wa] [$P get wp]]
        after 200
        assert {[$A get wa] > [lindex $w 0] && [$P get wp] > [lindex $w 1]}
        foreach pid $writers {exec kill $pid}

        # After a restart the node does not know if it waits for such a merge. It has the floors, and does one merge from each peer.
        $A save
        restart_server -2 true false
        set A [srv -2 client]
        wait_for_condition 300 100 {[status $A mm_evicted_late_merges] == 1} else {
            fail "[status $A mm_evicted_late_merges] merges, [status $A mm_repair_queue] in the queue, mesh closed [status $A mm_mesh_closed], [status $A mm_origin_0]"
        }
        after 2000
        assert_equal 1 [status $A mm_evicted_late_merges]
        assert_equal {v 5 1} [$A mget {{a}plain} {{b}num} stay]
    }
}
}
}

# The memory of the tombstone counters is part of the memory of an eviction. It must be small: performEvictions() goes on
# until the evictions free more memory than they use. The keys of the open epochs are in used_memory, but they do not count for
# maxmemory: the limit of the test is below the memory that counts.
start_server [list tags {"repl external:skip"} overrides $mme_overrides] {
    test {MM eviction: the first evictions of a database remove only the keys that the memory limit needs} {
        wait_for_condition 300 100 {[r set e:first:0 v] eq {OK} && [status r mm_epoch_keys] > 0} else {fail "no epoch has the key"}
        for {set i 0} {$i < 1000} {incr i} {r set e:first:$i [string repeat x 1000]}
        r config set maxmemory-policy allkeys-random
        set info [r info memory]
        set other [getInfoProperty $info mem_not_counted_for_evict]
        assert_morethan $other 50000
        r config set maxmemory [expr {[getInfoProperty $info used_memory] - $other - 100000}]
        assert_equal OK [r set e:first:new v]
        r config set maxmemory 0
        assert_morethan [status r mvcc_tombstones] 0
        assert_morethan [s evicted_keys] 80
        assert_lessthan [s evicted_keys] 250
        assert_equal [expr {1001 - [s evicted_keys]}] [r dbsize]
    }
}

# While a peer is down, the GC keeps the clock of each evicted key. Without a limit, the clocks of small keys take the memory of
# all keys: the node evicts each key and then gives OOM.
start_server [list tags {"repl external:skip"} overrides $mme_overrides] {
start_server [list overrides $mme_overrides] {
    test {MM eviction: the clocks of evicted keys do not take the memory of the keys while a peer is down} {
        set A [srv -1 client]
        set P [srv 0 client]
        mme_link $A $P
        $A config set rreplay-pending-max-memory 1mb repl-backlog-size 1mb
        catch {$P shutdown nosave}
        wait_for_condition 100 100 {[status $A mm_peers_connected] == 0} else {fail "the peer is still connected"}
        $A config set maxmemory-policy allkeys-lru
        $A config set maxmemory [expr {[s -1 used_memory] + 60000000}]
        set rd [valkey_deferring_client -1]
        set value [string repeat x 100]
        set errors 0
        for {set i 0} {$i < 1000} {incr i} {
            for {set b 0} {$b < 5} {incr b} {
                set args {}
                for {set j 0} {$j < 200} {incr j} {lappend args e:$i:$b:$j $value}
                $rd mset {*}$args
            }
            for {set b 0} {$b < 5} {incr b} {if {[catch {$rd read}]} {incr errors}}
        }
        $rd close
        assert_equal 0 $errors
        assert_morethan [s -1 evicted_keys] 600000
        assert_morethan [$A dbsize] 60000
        set last {}
        for {set j 0} {$j < 200} {incr j} {lappend last e:999:4:$j}
        assert_equal 200 [llength [lsearch -all -not -exact [$A mget {*}$last] {}]]
        wait_for_condition 300 100 {[status $A mm_evicted_clocks_memory] <= [lindex [$A config get maxmemory] 1] / 20} else {
            fail "[status $A mm_evicted_clocks_memory] bytes of [lindex [$A config get maxmemory] 1]"
        }
    }
}
}

# Write n values of 1000 bytes to the keys <prefix>:0 to <prefix>:<keys - 1>, and return the number of errors.
proc mme_load {c prefix n keys size} {
    set errors 0
    set value [string repeat x $size]
    for {set i 0} {$i < $n} {incr i} {if {[catch {$c set $prefix:[expr {$i % $keys}] $value}]} {incr errors}}
    return $errors
}

# The frames that wait for a peer that is down, and the keys of the open epochs (no epoch closes while a member is down),
# have their own limits. They do not count for maxmemory: else the node evicts its keys for them, and then gives OOM.
start_server [list tags {"repl external:skip"} overrides $mme_overrides] {
start_server [list overrides $mme_overrides] {
    set A [srv -1 client]
    set P [srv 0 client]
    $A replicaof add [srv 0 host] [srv 0 port]
    $P replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $P mm_mesh_closed] == 1} else {fail "the mesh did not close"}
    $A config set repl-backlog-size 100kb
    mme_load $A q 1000 1000 1000
    mme_load $A e 5000 5000 1
    wait_for_condition 100 100 {[mme_same $A $P]} else {fail "no convergence before the split"}
    foreach n [list $A $P] {
        $n config set requirepass [expr {$n eq $A ? "a" : "p"}]
        $n client kill type normal skipme yes
        $n client kill type replica
        $n client kill type primary
    }
    wait_for_condition 100 100 {[status $A mm_peers_connected] == 0} else {fail "the peer is still connected"}

    test {MM maxmemory: a frame in the queue of a peer that is down uses about the size of its data} {
        set before [s -1 used_memory]
        assert_equal 0 [mme_load $A q 3000 1000 1000]
        assert_equal 3000 [status $A mm_pending_frames]
        assert_equal 0 [status $A mm_queue_memory_max]
        assert_lessthan [expr {([s -1 used_memory] - $before) / 3000}] 1900
    }

    test {MM maxmemory: the frames that wait for a peer that is down do not cause OOM or evictions} {
        $A config set maxmemory [expr {[s -1 used_memory] - [status $A mm_queue_memory] + 1500000}]
        assert_equal 0 [mme_load $A q 3000 1000 1000]
        assert_morethan [status $A mm_queue_memory] 6000000
        assert_equal 268435456 [status $A mm_queue_memory_max]
        assert_morethan [s -1 mem_not_counted_for_evict] [status $A mm_queue_memory]
        $A config set maxmemory-policy allkeys-random
        assert_equal 0 [mme_load $A q 1000 1000 1000]
        assert_equal 0 [s -1 evicted_keys]
        assert_equal 6000 [$A dbsize]
        $A config set maxmemory 0 maxmemory-policy noeviction
    }

    test {MM maxmemory: the frames in the output buffer of a link to a peer that comes back do not cause OOM or evictions} {
        set evicted [s -1 evicted_keys]
        set keys [$A dbsize]
        $A config set maxmemory-policy allkeys-random
        $A config set maxmemory [expr {[s -1 used_memory] - [s -1 mem_not_counted_for_evict] + 1500000}]
        pause_process [srv 0 pid]
        wait_for_condition 100 50 {[s -1 active_upstream_runtime_links] == 1} else {fail "no link to the peer"}
        set queue [status $A mm_queue_memory]
        set not_counted [s -1 mem_not_counted_for_evict]
        for {set i 0} {$i < 20} {incr i} {$A ping}
        resume_process [srv 0 pid]
        assert_equal $evicted [s -1 evicted_keys]
        assert_equal $keys [$A dbsize]
        assert_morethan $not_counted [expr {$queue + 3000000}]
        $A config set maxmemory 0 maxmemory-policy noeviction
        wait_for_condition 100 50 {[s -1 active_upstream_runtime_links] == 0} else {fail "the peer accepted the link"}
    }

    test {MM maxmemory: the keys of the open epochs do not cause OOM while a peer is down} {
        for {set i 0} {$i < 100 && [status $A mm_epoch_memory] < 800000} {incr i} {mme_load $A e 5000 5000 2}
        assert_morethan [status $A mm_epoch_memory] 800000
        $A config set maxmemory [expr {[s -1 used_memory] - [status $A mm_epoch_memory] - [status $A mm_queue_memory] + 400000}]
        assert_equal 0 [mme_load $A e 100 100 2]
        assert_morethan [status $A mm_epoch_memory] 800000
        $A config set maxmemory 0
    }

    test {MM maxmemory: rreplay-pending-max-memory limits the queue of a peer that is down, and the peer gets the data with a merge} {
        $A config set maxmemory 0 rreplay-pending-max-memory 100kb
        assert_equal 0 [mme_load $A q 300 300 1100]
        assert_lessthan_equal [status $A mm_queue_memory] 102400
        assert_match {*replay_fullsync_required=1*} [$A info everything]
        assert_equal 102400 [status $A mm_queue_memory_max]
        foreach n [list $A $P] {$n config set requirepass ""}
        wait_for_condition 600 100 {[mme_same $A $P]} else {fail "no convergence after the link is back"}
        assert_equal 1100 [$P strlen q:299]
        wait_for_condition 50 100 {[status $A mm_queue_memory] == 0} else {fail "[status $A mm_queue_memory] bytes in empty queues"}
    }
}
}

# The convergence check with evictions. Two nodes that evict have different keys, so the check confirms no divergence for
# them, and no repair brings the evicted keys back again and again.
start_server [list tags {"repl external:skip"} overrides $mme_overrides] {
start_server [list overrides $mme_overrides] {
    set A [srv -1 client]
    set P [srv 0 client]
    $A replicaof add [srv 0 host] [srv 0 port]
    $P replicaof add [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $P mm_mesh_closed] == 1} else {fail "the mesh did not close"}
    mme_load $A c 3000 3000 1000
    wait_for_condition 100 100 {[mme_same $A $P]} else {fail "no convergence"}
    foreach n [list $A $P] {$n config set mm-divergence-repair yes}

    test {MM evict check: evictions of one node start no divergence and no repair, without writes and with writes} {
        $A config set maxmemory-policy allkeys-random
        $A config set maxmemory [expr {[s -1 used_memory] - 500000}]
        mme_load $A c 10 10 1000
        assert_morethan [s -1 evicted_keys] 100
        after 5000
        foreach n [list $A $P] want {local peer} {
            assert_match "*digest=evicting,*evicting=$want*" [$n info everything]
            assert_equal 1 [status $n mm_evicting_origins]
            assert_equal ok [status $n mm_status]
        }
        for {set i 0} {$i < 60} {incr i} {
            mme_load $A c$i 50 50 1000
            after 100
        }
        wait_for_condition 100 100 {[string match "*epoch=evicting*" [$P info everything]]} else {fail "the epoch check did not compare"}
        foreach n [list $A $P] {
            assert_equal 0 [status $n mm_divergence_detected]
            assert_equal 0 [status $n mm_divergence_repairs]
            assert_equal ok [status $n mm_status]
        }
        assert_lessthan [$A dbsize] [$P dbsize]
    }

    test {MM evict check: a node that does not evict any more gets its keys back, and the check works again} {
        $A config set maxmemory 0
        wait_for_condition 300 100 {[mme_same $A $P]} else {fail "A has [$A dbsize] keys, P [$P dbsize]"}
        wait_for_condition 100 100 {[string match "*digest=match*" [$A info everything]] && [string match "*digest=match*" [$P info everything]]} else {
            fail "the digests are not equal"
        }
        foreach n [list $A $P] {
            assert_equal 0 [status $n mm_evicting_origins]
            assert_match "*evicting=no*" [$n info everything]
        }
        assert_equal 1 [expr {[status $A mm_divergence_repairs] + [status $P mm_divergence_repairs] > 0}]
    }

    test {MM evict check: a divergence that was confirmed before the first eviction stays until its repair} {
        foreach n [list $A $P] {$n config set mm-divergence-repair no}
        $A eval {server.set_repl(server.REPL_NONE); return server.call('del', 'c:1')} 0
        wait_for_condition 100 100 {[status $A mm_status] eq {diverged} && [status $P mm_status] eq {diverged}} else {fail "no divergence"}
        $A config set maxmemory [expr {[s -1 used_memory] - 500000}]
        mme_load $A c 10 10 1000
        after 3000
        foreach n [list $A $P] {assert_equal diverged [status $n mm_status]}
        foreach n [list $A $P] {$n config set mm-divergence-repair yes}
        wait_for_condition 300 100 {[status $A mm_status] eq {ok} && [status $P mm_status] eq {ok}} else {
            fail "A [status $A mm_status], P [status $P mm_status]"
        }
    }
}
}

# An epoch leaves out each key with a write in the last second before its boundary. Equal epoch digests so do not show that the
# node has its evicted keys, if these keys got a write in that second.
start_server [list tags {"repl external:skip"} overrides $mme_overrides] {
start_server [list overrides $mme_overrides] {
    set A [srv -1 client]
    set P [srv 0 client]
    mme_link $A $P
    wait_for_condition 200 100 {[status $A mm_epoch_compared] > 1 && [status $P mm_epoch_compared] > 1} else {fail "no epochs"}

    test {MM evict check: the epoch of the second of the load and of the evictions does not show that the keys are back} {
        $A config set maxmemory-policy allkeys-random
        while {[clock microseconds] % 1000000 > 50000} {after 5}
        set second [clock seconds]
        for {set i 0} {$i < 1000} {incr i} {$A set f:$i [string repeat x 1000]}
        set info [$A info memory]
        $A config set maxmemory [expr {[getInfoProperty $info used_memory] - [getInfoProperty $info mem_not_counted_for_evict] - 200000}]
        assert_equal OK [$A set f:0 y]
        assert_equal $second [clock seconds]
        assert_morethan [s -1 evicted_keys] 100
        set compared [status $A mm_epoch_compared]
        wait_for_condition 100 100 {[status $A mm_epoch_compared] > $compared + 4} else {fail "no epochs after the evictions"}
        foreach n [list $A $P] want {local peer} {
            assert_match "*evicting=$want*" [$n info everything]
            assert_equal {ok 0} [list [status $n mm_status] [status $n mm_divergence_detected]]
        }
    }

    test {MM evict check: writes to an evicted counter do not hide it from the check} {
        $A config set maxmemory 0
        $A flushall
        wait_for_condition 200 100 {[mme_same $A $P] && [string match "*digest=match*evicting=no*" [$A info everything]]} else {fail "no convergence"}
        $A set n 100
        wait_for_condition 100 100 {[$P get n] == 100} else {fail "P does not have the counter"}
        $A config set maxmemory 1
        wait_for_condition 100 100 {[$A exists n] == 0} else {fail "no eviction"}
        $A config set maxmemory [expr {[s -1 used_memory] + 500000}]
        set compared [status $A mm_epoch_compared]
        wait_for_condition 400 25 {[$P incr n] > 0 && [status $A mm_epoch_compared] > $compared + 4} else {fail "no epochs with the writes"}
        assert_not_equal [$A get n] [$P get n]
        assert_match "*evicting=local*" [$A info everything]
        set compared [status $A mm_epoch_compared]
        wait_for_condition 100 100 {[status $A mm_epoch_compared] > $compared + 4} else {fail "no epochs after the writes"}
        foreach n [list $A $P] {assert_equal {ok 0} [list [status $n mm_status] [status $n mm_divergence_detected]]}
    }
}
}

# A merge of more data than maxmemory. The node evicts between the steps of the merge: it stays near maxmemory, and its
# clients get no OOM. The first merge goes to a node with few keys (the peer key clocks go to the node as a whole), the
# second one to a node with local keys, also hashes that merge element by element.
proc mme_merge_writes {r level what} {
    set value [string repeat w 1000]
    set errors 0
    set writes 0
    set over 0
    set limit [lindex [$r config get maxmemory] 1]
    for {set i 0} {$i < 2000} {incr i} {
        set merging [expr {[status $r mm_status] eq {merging}}]
        if {!$merging && $writes} break
        if {!$merging} {after 5; continue}
        for {set j 0} {$j < 20} {incr j} {
            if {[catch {$r set w:$what:$writes $value} e]} {
                incr errors
                assert_match {*OOM*} $e
            }
            incr writes
        }
        set over [expr {max($over, [s $level used_memory] - $limit)}]
    }
    assert_morethan $writes 100
    return [list $errors $over]
}

start_server [list tags {"repl external:skip"} overrides $mme_overrides] {
start_server [list overrides $mme_overrides] {
    set A [srv -1 client]
    set P [srv 0 client]
    set fill {
        for i = 1, 20000 do server.call('set', 's:' .. i, string.rep(ARGV[1], 1500)) end
        for i = 1, 500 do for f = 1, 20 do server.call('hset', 'h:' .. i, ARGV[1] .. f, string.rep('v', 100)) end end
    }

    test {MM evict merge: a merge above maxmemory evicts keys, and the clients get no OOM} {
        $P eval $fill 0 a
        $A config set maxmemory-policy allkeys-random
        $A config set maxmemory [expr {[s -1 used_memory] + 12000000}]
        $A config set multi-master-merge-step-delay 50000
        $P config set mm-divergence-repair no
        $A replicaof add [srv 0 host] [srv 0 port]
        lassign [mme_merge_writes $A -1 first] errors over
        assert_equal 0 $errors
        assert_lessthan $over 6000000
        assert_morethan [s -1 evicted_keys] 10000
        assert_morethan [status $A mm_merge_bulk_keys] 0

        $A replicaof remove [srv 0 host] [srv 0 port]
        $P eval $fill 0 b
        $A eval {for i = 1, 500 do server.call('hset', 'h:' .. i, 'own', i) end} 0
        set evicted [s -1 evicted_keys]
        $A replicaof add [srv 0 host] [srv 0 port]
        lassign [mme_merge_writes $A -1 second] errors over
        assert_equal 0 $errors
        assert_lessthan $over 6000000
        assert_morethan [expr {[s -1 evicted_keys] - $evicted}] 10000
    }

    test {MM evict merge: the evicted keys come back complete when the node has memory again} {
        $A config set maxmemory 0
        $A config set multi-master-merge-step-delay 0
        $P replicaof add [srv -1 host] [srv -1 port]
        foreach n [list $A $P] {$n config set mm-divergence-repair yes}
        wait_for_condition 600 100 {[mme_same $A $P] && [$A dbsize] >= 20500} else {
            fail "A has [$A dbsize] keys, P [$P dbsize]"
        }
        foreach n [list $A $P] {
            assert_equal [string repeat b 1500] [$n get s:20000]
            foreach h {h:1 h:250 h:500} {
                foreach f {a1 a20 b1 b20} {assert_equal [string repeat v 100] [$n hget $h $f]}
            }
        }
        assert_equal [$A debug digest-value h:250] [$P debug digest-value h:250]
    }
}
}

# The nodes of a mesh have a primary, and replica-ignore-maxmemory has its default yes. R is a plain replica of A.
start_server [list tags {"repl external:skip"} overrides [concat $mme_overrides {replica-ignore-maxmemory yes}]] {
start_server [list overrides [concat $mme_overrides {replica-ignore-maxmemory yes}]] {
start_server [list overrides {save {} replica-ignore-maxmemory yes}] {
    set A [srv -2 client]
    set P [srv -1 client]
    set R [srv 0 client]
    $A replicaof add [srv -1 host] [srv -1 port]
    $P replicaof add [srv -2 host] [srv -2 port]
    $R replicaof [srv -2 host] [srv -2 port]
    wait_for_condition 100 100 {[status $A mm_mesh_closed] == 1 && [status $P mm_mesh_closed] == 1 && [status $R master_link_status] eq {up}} else {fail "the links are not up"}
    set modules [file exists $mme_module]
    if {$modules} {foreach n [list $A $R] {$n module load $mme_module}}
    mme_load $A c 3000 3000 1000
    wait_for_condition 100 100 {[mme_same $A $P] && [$R dbsize] == 3000} else {fail "no convergence"}

    test {MM maxmemory: a node of a mesh obeys maxmemory with the default replica-ignore-maxmemory yes, a plain replica does not} {
        assert_equal slave [status $A role]
        foreach {n level} [list $A -2 $R 0] {
            $n config set maxmemory-policy allkeys-random
            $n config set maxmemory [expr {[s $level used_memory] - [s $level mem_not_counted_for_evict] - 500000}]
        }
        assert_equal 0 [mme_load $A c 100 100 1000]
        assert_morethan [s -2 evicted_keys] 100
        after 500
        assert_equal 0 [s 0 evicted_keys]
        assert_equal 0 [s -1 evicted_keys]
        if {$modules} {
            assert_equal {1 1} [$A mmmod.memflags]
            assert_equal {0 0} [$R mmmod.memflags]
        }
    }

    test {MM maxmemory: with noeviction a client of a node of a mesh gets OOM, and the writes of the peer come in} {
        $A config set maxmemory-policy noeviction maxmemory [expr {[s -2 used_memory] - [s -2 mem_not_counted_for_evict] - 500000}]
        assert_error {*OOM*} {$A set o:client 1}
        $P set o:peer 1
        wait_for_condition 50 100 {[$A get o:peer] eq {1}} else {fail "the write of the peer did not come"}
        assert_equal {} [$P get o:client]
    }
}
}
}
