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
                $A config set requirepass ""
                if {$restart eq {rdb}} {$A config set save "3600 1"} else {assert_equal OK [$A debug mm-digest-check]}
                $A config rewrite
                $P config set requirepass p
                restart_server -1 true false
                set A [srv -1 client]
                if {$how ne {module}} {assert_equal $before [mme_lists $A]}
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
