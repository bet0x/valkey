# MULTIMASTER KEYINFO: the clock, the origin and the tombstone state of a key. See val-specs/specs/025-key-metadata-command.md.

proc mmk_field {n key field args} {
    return [dict get [$n multimaster keyinfo $key {*}$args] $field]
}

# Wait until all nodes give the same reply for the key in the fields that do not depend on the node.
proc mmk_wait_same {nodes key args} {
    wait_for_condition 100 50 {
        [llength [lsort -unique [lmap n $nodes {mmk_shared $n $key {*}$args}]]] == 1
    } else {
        fail "KEYINFO $key is not the same: [lmap n $nodes {$n multimaster keyinfo $key {*}$args}]"
    }
}

proc mmk_shared {n key args} {
    set info [$n multimaster keyinfo $key {*}$args]
    foreach field {local element_local} {
        if {[dict exists $info $field]} {dict unset info $field}
    }
    return $info
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set R [srv 0 client]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }

    test {MM KEYINFO: an unknown command on a node with multi-master no} {
        assert_error {ERR unknown command 'multimaster', with args beginning with: 'keyinfo' 'k'*} {$R multimaster keyinfo k}
    }

    $R replicaof [srv -2 host] [srv -2 port]
    $A replicaof add [srv -1 host] [srv -1 port]
    $B replicaof add [srv -2 host] [srv -2 port]
    wait_for_condition 100 100 {
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} &&
        [status $R master_link_status] eq {up}
    } else {
        fail "the nodes did not connect"
    }
    set idA [status $A mm_origin_id]
    set idB [status $B mm_origin_id]
    set nodes [list $A $B $R]

    test {MM KEYINFO: all nodes and a plain replica show the same clock and origin of the last write} {
        $A set k:s one
        mmk_wait_same $nodes k:s
        assert_equal $idA [mmk_field $B k:s origin]
        set first [mmk_field $B k:s clock]
        $B set k:s two
        wait_for_condition 100 50 {[$A get k:s] eq {two} && [$R get k:s] eq {two}} else {fail "no write of B"}
        mmk_wait_same $nodes k:s
        set info [$A multimaster keyinfo k:s]
        assert_equal {exists expired type clock time origin local tombstone value_clock value_origin ttl_clock reset_clock flush_clock elements partial_clock} [dict keys $info]
        assert_morethan [dict get $info clock] $first
        assert_equal [expr {[dict get $info clock] / 1000}] [dict get $info time]
        assert_lessthan [expr {abs([dict get $info time] - [clock milliseconds])}] 60000
        foreach {field value} [list exists 1 expired 0 type string origin $idB local 0 tombstone 0 value_origin $idB flush_clock 0 elements 0] {
            assert_equal $value [dict get $info $field]
        }
        assert_equal 1 [mmk_field $B k:s local]
        assert_equal 0 [mmk_field $R k:s local]
    }

    test {MM KEYINFO: a TTL write moves the clock and the TTL clock, not the value clock} {
        $A set k:ttl v
        set clock [mmk_field $A k:ttl clock]
        wait_for_condition 100 50 {[$B exists k:ttl]} else {fail "no write of A"}
        $B pexpire k:ttl 1000000
        wait_for_condition 100 50 {[$A pttl k:ttl] > 0 && [$R pttl k:ttl] > 0} else {fail "no TTL"}
        mmk_wait_same $nodes k:ttl
        set info [$A multimaster keyinfo k:ttl]
        assert_equal [list $clock $idA $idB] [list [dict get $info value_clock] [dict get $info value_origin] [dict get $info origin]]
        assert_morethan [dict get $info ttl_clock] $clock
        assert_equal [dict get $info ttl_clock] [dict get $info clock]
    }

    test {MM KEYINFO: partial writes and list writes show their clock and origin} {
        foreach {key write} {k:cnt {incr k:cnt} k:list {rpush k:list a b} k:pop {lpop k:list}} {
            set key [lindex $write 1]
            $A {*}$write
            mmk_wait_same $nodes $key
            set clock [mmk_field $A $key clock]
            assert_morethan $clock 0
            wait_for_condition 100 50 {[$B exists $key]} else {fail "no write of A"}
            $B {*}$write
            wait_for_condition 100 50 {[mmk_field $A $key origin] eq $idB} else {fail "no write of B: [$A multimaster keyinfo $key]"}
            mmk_wait_same $nodes $key
            set info [$A multimaster keyinfo $key]
            assert_morethan [dict get $info clock] $clock
            assert_equal [dict get $info clock] [dict get $info value_clock]
            assert_equal 0 [dict get $info tombstone]
        }
        $A lset k:list 0 x
        wait_for_condition 100 50 {[mmk_field $B k:list origin] eq $idA} else {fail "no LSET"}
        mmk_wait_same $nodes k:list
        assert_error {WRONGTYPE*} {$A multimaster keyinfo k:list x}
        assert_error {WRONGTYPE*} {$A multimaster keyinfo k:s x}
    }

    test {MM KEYINFO: the clock and the origin of a hash field, a set member, a sorted set member and a stream entry} {
        foreach {key add addb del} {
            k:h {hset k:h e1 v e2 v} {hset k:h e2 w} {hdel k:h e1}
            k:set {sadd k:set e1 e2} {sadd k:set e2} {srem k:set e1}
            k:z {zadd k:z 1 e1 1 e2} {zadd k:z 2 e2} {zrem k:z e1}
        } {
            $A {*}$add
            wait_for_condition 100 50 {[$B exists $key] && [$R exists $key]} else {fail "no write of A"}
            set old [mmk_field $B $key element_clock e1]
            assert_morethan $old 0
            $B {*}$addb
            $B {*}$del
            wait_for_condition 100 50 {
                [mmk_field $A $key element_exists e1] == 0 && [mmk_field $R $key element_exists e1] == 0
            } else {
                fail "no delete of the element"
            }
            foreach e {e1 e2 none} {mmk_wait_same $nodes $key $e}
            set info [$A multimaster keyinfo $key e1]
            assert_equal [list $idB 0] [list [dict get $info element_origin] [dict get $info element_local]]
            assert_morethan [dict get $info element_clock] $old
            assert_equal 2 [dict get $info elements]
            assert_equal 1 [mmk_field $B $key element_local e1]
            assert_equal 1 [mmk_field $A $key element_exists e2]
            assert_equal {0 0 {}} [lmap f {element_exists element_clock element_origin} {mmk_field $A $key $f none}]
        }
        $A hincrby k:h n 1
        mmk_wait_same $nodes k:h n
        assert_equal $idA [mmk_field $B k:h element_origin n]
        $B hpexpire k:h 1000000 fields 1 e2
        wait_for_condition 100 50 {[mmk_field $A k:h element_ttl_clock e2] > [mmk_field $A k:h element_clock e2]} else {fail "no field TTL"}
        mmk_wait_same $nodes k:h e2
        $A xadd k:x 5-0 f v
        mmk_wait_same $nodes k:x 5
        assert_equal [list 1 $idA] [list [mmk_field $B k:x element_exists 5-0] [mmk_field $B k:x element_origin 5]]
        assert_error {*Invalid stream ID*} {$A multimaster keyinfo k:x nope}
    }

    test {MM KEYINFO: the clock and the origin of a field of a path hash} {
        $A phset k:ph /a fields 2 f1 v f2 v
        $A phset k:ph /b fields 1 f1 v
        mmk_wait_same $nodes k:ph /b f1
        set old [mmk_field $B k:ph element_clock /a f1]
        assert_equal [list 1 $idA] [list [mmk_field $B k:ph element_exists /a f1] [mmk_field $B k:ph element_origin /a f1]]
        $B phset k:ph /a fields 1 f2 w
        $B phdel k:ph /a f1
        wait_for_condition 100 50 {
            [mmk_field $A k:ph element_exists /a f1] == 0 && [mmk_field $R k:ph element_exists /a f1] == 0
        } else {
            fail "no PHDEL"
        }
        foreach e {{/a f1} {/a f2} {/b f1} {/a none}} {mmk_wait_same $nodes k:ph {*}$e}
        set info [$A multimaster keyinfo k:ph /a f1]
        assert_equal [dict keys [$A multimaster keyinfo k:h e1]] [dict keys $info]
        assert_equal [list $idB 0 3] [lmap f {element_origin element_local elements} {dict get $info $f}]
        assert_morethan [dict get $info element_clock] $old
        assert_equal [list 1 $idB] [list [mmk_field $A k:ph element_exists /a f2] [mmk_field $A k:ph element_origin /a f2]]
        assert_equal [list 1 $idA] [list [mmk_field $A k:ph element_exists /b f1] [mmk_field $A k:ph element_origin /b f1]]
        foreach e {{/a none} {/none f1}} {
            assert_equal {0 0 {}} [lmap f {element_exists element_clock element_origin} {mmk_field $A k:ph $f {*}$e}]
        }
        assert_error {*a path and a field*} {$A multimaster keyinfo k:ph /a}
        assert_error {WRONGTYPE*} {$A multimaster keyinfo k:h /a f1}
        $B phpathdel k:ph /b
        wait_for_condition 100 50 {[mmk_field $A k:ph element_exists /b f1] == 0} else {fail "no PHPATHDEL"}
        mmk_wait_same $nodes k:ph /b f1
        assert_equal $idB [mmk_field $A k:ph element_origin /b f1]
        $A copy k:ph k:phcopy
        set info [$A multimaster keyinfo k:phcopy /a f2]
        assert_equal [list 1 [dict get $info clock] $idA] [lmap f {element_exists element_clock element_origin} {dict get $info $f}]
    }

    test {MM KEYINFO: an element without its own clock has the clock of the write of the full key} {
        $A del k:copy
        $A copy k:set k:copy
        mmk_wait_same $nodes k:copy e2
        set info [$B multimaster keyinfo k:copy e2]
        assert_equal 1 [dict get $info element_exists]
        assert_equal [dict get $info clock] [dict get $info element_clock]
        assert_equal $idA [dict get $info element_origin]
    }

    test {MM KEYINFO: a deleted key is a tombstone on all nodes, and a key that is not known is not} {
        set clock [mmk_field $A k:s clock]
        $B del k:s
        wait_for_condition 100 50 {[$A exists k:s] == 0 && [$R exists k:s] == 0} else {fail "no DEL"}
        mmk_wait_same $nodes k:s
        set info [$A multimaster keyinfo k:s]
        assert_equal [list 0 0 none 1 $idB] [lmap f {exists expired type tombstone origin} {dict get $info $f}]
        assert_morethan [dict get $info clock] $clock
        foreach n $nodes {
            set info [$n multimaster keyinfo k:never]
            foreach field {exists expired clock time local tombstone value_clock ttl_clock reset_clock flush_clock elements partial_clock} {
                assert_equal 0 [dict get $info $field]
            }
            assert_equal {{} {} none} [lmap f {origin value_origin type} {dict get $info $f}]
        }
    }

    test {MM KEYINFO: a key does not show the state of another database} {
        $A set k:db0 v
        $A select 1
        assert_equal {0 0 0} [lmap f {exists clock tombstone} {mmk_field $A k:db0 $f}]
        $A set k:db0 v1
        $A del k:db0
        assert_equal 1 [mmk_field $A k:db0 tombstone]
        $A set k:flushed v
        $A flushdb
        assert_equal {0 0 0} [lmap f {exists clock tombstone} {mmk_field $A k:flushed $f}]
        assert_morethan [mmk_field $A k:flushed flush_clock] 0
        $A select 9
        assert_equal {1 0 0} [lmap f {exists tombstone flush_clock} {mmk_field $A k:db0 $f}]
    }

    test {MM KEYINFO: a key whose TTL ended and that is not deleted yet does not exist, and the read does not delete it} {
        foreach n $nodes {$n debug set-active-expire 0}
        $A set k:exp v px 100
        $A hset k:hexp f v
        $A pexpire k:hexp 100
        after 200
        foreach key {k:exp k:hexp} {
            set size [$A dbsize]
            set offset [status $A master_repl_offset]
            set expired [status $A expired_keys]
            set info [$A multimaster keyinfo $key]
            assert_equal [list 0 1 none 0 $idA] [lmap f {exists expired type tombstone origin} {dict get $info $f}]
            assert_morethan [dict get $info clock] 0
            assert_equal [list $size $expired] [list [$A dbsize] [status $A expired_keys]]
            assert_equal $info [$A multimaster keyinfo $key]
        }
        assert_equal {0 1} [lmap f {element_exists expired} {mmk_field $A k:hexp $f f}]
        assert_equal 0 [$A exists k:exp k:hexp]
        foreach key {k:exp k:hexp} {
            assert_equal {0 0 1} [lmap f {exists expired tombstone} {mmk_field $A $key $f}]
        }
        foreach n $nodes {$n debug set-active-expire 1}
    }

    test {MM KEYINFO: the read does not change the idle time, the access frequency or the state of the node} {
        $A set k:idle v
        $A sadd k:idles e
        after 2100
        set before [list [$A dbsize] [status $A mvcc_key_clock_entries] [status $A mm_digest] [status $A keyspace_hits] [status $A keyspace_misses]]
        foreach key {k:idle k:idles k:none} {$A multimaster keyinfo $key}
        $A multimaster keyinfo k:idles e
        $A multimaster keyinfo k:none e
        assert_equal $before [list [$A dbsize] [status $A mvcc_key_clock_entries] [status $A mm_digest] [status $A keyspace_hits] [status $A keyspace_misses]]
        assert_morethan_equal [$A object idletime k:idle] 2
        assert_morethan_equal [$A object idletime k:idles] 2
        assert_equal OK [$A debug mm-digest-check]
    }

    test {MM KEYINFO: needs read access to the key and the subcommand} {
        $A acl setuser mmk on nopass +multimaster|keyinfo %R~r:* %W~w:*
        assert_equal OK [$A acl dryrun mmk multimaster keyinfo r:1]
        assert_match {*no permissions to access the 'w:1' key*} [$A acl dryrun mmk multimaster keyinfo w:1]
        assert_match {*no permissions to access the 'x' key*} [$A acl dryrun mmk multimaster keyinfo x e]
        assert_match {*no permissions to run*} [$A acl dryrun mmk multimaster peers]
        $A acl setuser mmk2 on nopass allkeys +@all -@read
        assert_match {*no permissions to run*} [$A acl dryrun mmk2 multimaster keyinfo r:1]
        set c [valkey_client -2]
        $c auth mmk any
        assert_error {NOPERM*} {$c multimaster keyinfo w:1}
        assert_equal 0 [mmk_field $c r:1 exists]
        $c close
        $A acl deluser mmk mmk2
        assert_equal {k} [$A command getkeys multimaster keyinfo k e]
    }

    test {MM KEYINFO: arity, HELP, and a map in RESP3} {
        assert_error {*wrong number of arguments*} {$A multimaster keyinfo}
        assert_error {*wrong number of arguments*} {$A multimaster keyinfo k p f x}
        assert_match {*KEYINFO <key>*} [$A multimaster help]
        set rd [valkey_deferring_client -2]
        $rd hello 3
        $rd read
        $rd readraw 1
        $rd multimaster keyinfo k:none
        assert_equal {%15} [$rd read]
        $rd close
    }

    test {MM KEYINFO: a fold of the partial writes keeps the clock and the origin} {
        for {set i 0} {$i < 100} {incr i} {$B incr k:fold}
        mmk_wait_same $nodes k:fold
        set clock [mmk_field $A k:fold clock]
        $B config set multi-master-ops-max-entries 20
        wait_for_condition 100 50 {[status $B mm_ops_entries] <= 20 && [status $A mm_ops_entries] <= 20} else {fail "no fold"}
        $B config set multi-master-ops-max-entries 10000000
        mmk_wait_same $nodes k:fold
        assert_equal [list $clock $idB $idB] [lmap f {clock origin value_origin} {mmk_field $A k:fold $f}]
        assert_equal 1 [mmk_field $B k:fold local]
    }

    test {MM KEYINFO: the tombstone is gone after the GC} {
        $A del k:cnt
        mmk_wait_same $nodes k:cnt
        assert_equal 1 [mmk_field $A k:cnt tombstone]
        foreach n [list $A $B] {$n config set mvcc-tombstone-max-age 1}
        foreach n $nodes {
            wait_for_condition 100 100 {
                [mmk_field $n k:cnt tombstone] == 0 && [mmk_field $n k:cnt clock] == 0
            } else {
                fail "the tombstone stays after the GC: [$n multimaster keyinfo k:cnt]"
            }
        }
    }
}
}
}

# Cluster A: primaries R0 and R1, replica R2 of R0. Cluster B: primary R3.
mm_start_two_clusters 2 1 1 0 {tags {"repl external:skip cluster"}} {
    test {MM KEYINFO: cluster mode, with a MOVED redirect, a peer cluster and a cluster replica} {
        set key {}
        for {set i 0} {$i < 1000 && $key eq {}} {incr i} {
            if {![catch {R 0 set ki:$i v}]} {set key ki:$i}
        }
        assert_not_equal {} $key
        assert_error {MOVED*} {R 1 multimaster keyinfo $key}
        assert_error {MOVED*} {R 2 multimaster keyinfo $key}
        R 2 readonly
        set nodes [list [srv 0 client] [srv -2 client] [srv -3 client]]
        mmk_wait_same $nodes $key
        set id [status [srv 0 client] mm_origin_id]
        foreach n $nodes {assert_equal [list 1 $id] [list [mmk_field $n $key exists] [mmk_field $n $key origin]]}
        R 3 del $key
        wait_for_condition 100 50 {[R 0 exists $key] == 0 && [R 2 exists $key] == 0} else {fail "no DEL"}
        mmk_wait_same $nodes $key
        foreach n $nodes {assert_equal 1 [mmk_field $n $key tombstone]}
        assert_equal [status [srv -3 client] mm_origin_id] [mmk_field [srv 0 client] $key origin]
    }

    test {MM KEYINFO: cluster mode, FLUSHALL of a primary gives a flush clock only to its slots, also in the peer cluster} {
        set r0 [srv 0 client]
        set r1 [srv -1 client]
        set r2 [srv -2 client]
        set r3 [srv -3 client]
        set k0 [mm_key_in_slot kf: 100]
        set k1 [mm_key_in_slot kf: 16000]
        assert_error {MOVED 16000 *} {$r0 multimaster keyinfo $k1}
        assert_error {MOVED 100 *} {$r1 multimaster keyinfo $k0}
        assert_error {MOVED 100 *} {$r1 multimaster keyinfo $k0 e}
        $r0 set $k0 v
        $r1 set $k1 v
        wait_for_condition 100 50 {[$r3 exists $k0] && [$r3 exists $k1] && [$r2 exists $k0]} else {fail "no writes"}
        set clock [mmk_field $r0 $k0 clock]
        foreach {n key} [list $r0 $k0 $r1 $k1 $r2 $k0 $r3 $k0 $r3 $k1] {assert_equal 0 [mmk_field $n $key flush_clock]}
        $r0 flushall
        wait_for_condition 100 50 {[$r3 exists $k0] == 0 && [$r2 exists $k0] == 0} else {fail "no FLUSHALL"}
        mmk_wait_same [list $r0 $r2 $r3] $k0
        foreach n [list $r0 $r2 $r3] {
            assert_equal {0 0 0} [lmap f {exists clock tombstone} {mmk_field $n $k0 $f}]
            assert_morethan [mmk_field $n $k0 flush_clock] $clock
        }
        foreach n [list $r1 $r3] {assert_equal {1 0} [lmap f {exists flush_clock} {mmk_field $n $k1 $f}]}
        $r3 set $k0 new
        wait_for_condition 100 50 {[$r0 exists $k0]} else {fail "no write after the flush"}
        assert_morethan [mmk_field $r0 $k0 clock] [mmk_field $r0 $k0 flush_clock]
    }
}
