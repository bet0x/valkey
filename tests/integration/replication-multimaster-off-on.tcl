# Multi-master goes off on a node and comes on again, or a plain replica becomes a primary before it becomes a
# multi-master node. The node keeps its list states and logs of partial writes: a key that does not change keeps its exact
# state, so the next merge loses no list element, makes no second copy and counts no write two times. Each write of the node
# while multi-master is off has its true clock in the states, as with multi-master on. Its plain replica gets the plain
# commands then, and the states of the changed keys when multi-master is on again.

# One partial write of n (a letter for a string) on each type of the keys mmk:w*.
proc mmk_ops {r n letter} {
    $r incrby mmk:wcnt $n
    $r incrbyfloat mmk:wflt $n.5
    $r append mmk:wstr $letter
    $r hincrby mmk:wh f $n
    $r hincrbyfloat mmk:wh d $n.5
    $r zincrby mmk:wz $n m
    $r setbit mmk:wbit $n 1
}

proc mmk_ops_value {r} {
    list [$r get mmk:wcnt] [$r get mmk:wflt] [$r get mmk:wstr] [$r hget mmk:wh f] [$r hget mmk:wh d] [$r zscore mmk:wz m] [$r bitcount mmk:wbit]
}

# The time of node r in the unit of a clock.
proc mmk_now {r} {
    lassign [$r time] s us
    expr {$s * 1000000 + $us}
}

proc mmk_wait_link {r} {
    wait_for_condition 200 50 {
        [status $r master_link_status] eq {up}
    } else {
        fail "the node did not connect"
    }
}

# Node a merges from node b.
proc mmk_merge {a b host port} {
    set m [incr ::mmk_marks]
    $b set mmk:mark$m 1
    $a replicaof $host $port
    wait_for_condition 200 50 {
        [$a get mmk:mark$m] eq {1} && [status $a master_link_status] eq {up}
    } else {
        fail "the merge did not end"
    }
}

proc mmk_same {key want args} {
    foreach {name r} $args {
        wait_for_condition 200 50 {
            [$r lrange $key 0 -1] eq $want
        } else {
            fail "$key on $name is [$r lrange $key 0 -1], not $want"
        }
    }
}

set ::mmk_marks 0

foreach order {replica node} {
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes repl-diskless-sync-delay 0 replica-read-only no}} {
start_server {overrides {save {} active-replica yes multi-master yes repl-diskless-sync-delay 0 replica-read-only no}} {
start_server {overrides {save {} repl-diskless-sync-delay 0 replica-read-only no}} {
    set P [srv -2 client]
    set S [srv -1 client]
    set R [srv 0 client]
    set Paddr [list [srv -2 host] [srv -2 port]]
    set Saddr [list [srv -1 host] [srv -1 port]]
    $S replicaof {*}$Paddr
    mmk_wait_link $S
    $P replicaof {*}$Saddr
    mmk_wait_link $P
    $R replicaof {*}$Saddr
    mmk_wait_link $R
    foreach k {mmk:l mmk:lw} { $P rpush $k a b c }
    $P incrby mmk:cnt 1
    $P append mmk:str A
    $P hincrby mmk:h f 1
    $P zincrby mmk:z 1 m
    mmk_ops $P 1 [string repeat A 100]
    $P incr mmk:wttl
    $P set mmk:ready 1
    wait_for_condition 100 50 {[$R get mmk:ready] eq {1}} else {fail "no data on the replica"}
    $S replicaof no one
    $P replicaof no one
    foreach k {mmk:l mmk:lw} { $P rpush $k p0 }
    $P incrby mmk:cnt 10
    $P append mmk:str P
    $P hincrby mmk:h f 10
    $P zincrby mmk:z 10 m
    mmk_ops $P 10 P
    after 20
    foreach k {mmk:l mmk:lw} { $S rpush $k s0 }
    $S incrby mmk:cnt 100
    $S append mmk:str S
    $S hincrby mmk:h f 100
    $S zincrby mmk:z 100 m
    mmk_ops $S 100 S
    wait_for_ofs_sync $S $R

    if {$order eq {replica}} {
        set N $R
        set Naddr [list [srv 0 host] [srv 0 port]]
        $R replicaof no one
        $R rpush mmk:lw w
        mmk_ops $R 1000 W
        mmk_ops $R 10000 X
        $R expire mmk:wttl 1000
        $R config set active-replica yes
        $R config set multi-master yes
    } else {
        set N $S
        set Naddr $Saddr
        $S config set multi-master no
        $S rpush mmk:lw w
        mmk_ops $S 1000 W
        mmk_ops $S 10000 X
        $S expire mmk:wttl 1000
        wait_for_ofs_sync $S $R
        assert_equal {9 4} [list [status $S mm_list_ids] [status $R mm_list_ids]]
        $S config set multi-master yes
    }
    assert_equal OK [$N debug mm-digest-check]
    mmk_merge $N $P {*}$Paddr
    mmk_merge $P $N {*}$Naddr

    test "MM off and on ($order): no element of a peer is lost and no write counts two times" {
        mmk_same mmk:l {a b c p0 s0} N $N P $P
        foreach r [list $N $P] {
            assert_equal 111 [$r get mmk:cnt]
            assert_equal APS [$r get mmk:str]
            assert_equal 111 [$r hget mmk:h f]
            assert_equal 111 [$r zscore mmk:z m]
            assert_equal OK [$r debug mm-digest-check]
        }
    }

    test "MM off and on ($order): a change of a counter, a string, a field or a score while multi-master was off counts one time" {
        assert_equal 0 [status $N mm_ops_off_keys]
        foreach r [list $N $P] {
            assert_equal [list 11111 11113.5 [string repeat A 100]PSWX 11111 11113.5 11111 5] [mmk_ops_value $r]
            assert_range [$r ttl mmk:wttl] 900 1000
        }
    }

    test "MM off and on ($order): a list that changed while multi-master was off keeps its write and the elements of the peer" {
        foreach r [list $N $P] {
            set l [$r lrange mmk:lw 0 -1]
            assert_equal {a b c p0 s0 w} [lsort $l]
            assert_equal [$N lrange mmk:lw 0 -1] $l
        }
    }

    if {$order eq {replica}} {
        test {MM off and on: a third node that wrote the elements gets no second copy of them} {
            mmk_merge $S $P {*}$Paddr
            mmk_merge $P $S {*}$Saddr
            mmk_same mmk:l {a b c p0 s0} S $S P $P
            $P replicaof {*}$Naddr
            mmk_wait_link $P
            mmk_same mmk:l {a b c p0 s0} P $P N $N
        }
    } else {
        test {MM off and on: a plain replica has the states of its primary after it} {
            mmk_wait_link $R
            wait_for_ofs_sync $S $R
            assert_equal [$S debug digest] [$R debug digest]
            assert_equal [status $S mm_digest] [status $R mm_digest]
            assert_equal [status $S mm_list_ids] [status $R mm_list_ids]
            assert_equal [status $S mm_ops_keys] [status $R mm_ops_keys]
            assert_equal OK [$R debug mm-digest-check]
            assert_equal 0 [status $R mm_list_resyncs]
            assert_equal [mmk_ops_value $S] [mmk_ops_value $R]
        }
    }
}}}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes appendonly yes aof-use-rdb-preamble yes auto-aof-rewrite-percentage 0}} {
start_server {overrides {save {}}} {
    set N [srv -1 client]
    set R [srv 0 client]
    $R replicaof [srv -1 host] [srv -1 port]
    mmk_wait_link $R

    # A write that makes the state of a key, and the writes of it while multi-master is off
    set cases {
        {{incrby K 1} {{incr K} {incrbyfloat K 1.5} {append K 1} {setrange K 0 9} {setbit K 1 1} {set K 5} {getset K 5} {del K} {unlink K} {pexpire K 1}}}
        {{hincrby K f 1} {{hincrby K f 2} {hincrbyfloat K f 1.5} {hset K g 1} {hdel K f}}}
        {{zincrby K 1 m} {{zincrby K 2 m} {zadd K 3 n} {zrem K m}}}
    }
    test {MM off: each write of a key has its true clock on the node, and removes the log of partial writes on its plain replica} {
        set n 0
        set run {}
        foreach case $cases {
            lassign $case make writes
            foreach w $writes {
                foreach how {client script} {
                    set key mmk:t[incr n]
                    $N {*}[string map [list K $key] $make]
                    lappend run $how [string map [list K $key] $w]
                }
            }
        }
        $N incrby mmk:stays 1
        $N incrby mmk:from 1
        $N incrby mmk:to 1
        $N incrby mmk:copyto 1
        wait_for_ofs_sync $N $R
        set keys [status $N mm_ops_keys]
        assert_equal [expr {$n + 4}] $keys
        $N config set multi-master no
        assert_equal $keys [status $N mm_ops_keys]
        set from [mmk_now $N]
        foreach {how w} $run {
            if {$how eq {script}} {
                $N eval {return redis.call(unpack(ARGV))} 1 [lindex $w 1] {*}$w
            } else {
                $N {*}$w
            }
            if {[lindex $w 0] eq {pexpire}} {after 5; $N exists [lindex $w 1]}
        }
        $N rename mmk:from mmk:to
        $N copy mmk:stays mmk:copyto replace
        set to [mmk_now $N]
        wait_for_ofs_sync $N $R
        assert_equal 1 [status $R mm_ops_keys]
        after 20
        $N config set multi-master yes
        foreach {how w} $run {
            assert_range [dict get [$N multimaster keyinfo [lindex $w 1]] clock] $from $to
        }
        foreach k {mmk:from mmk:to mmk:copyto} {assert_range [dict get [$N multimaster keyinfo $k] clock] $from $to}
        assert_morethan $from [dict get [$N multimaster keyinfo mmk:stays] clock]
        wait_for_condition 100 50 {[status $N mm_ops_off_keys] == 0} else {fail "[status $N mm_ops_off_keys] keys wait"}
        wait_for_ofs_sync $N $R
        foreach f {mm_digest mm_ops_keys mm_ops_entries} {assert_equal [status $N $f] [status $R $f] $f}
        foreach r [list $N $R] {assert_equal OK [$r debug mm-ops-check]; assert_equal OK [$r debug mm-digest-check]}
    }

    test {MM off: the plain replica and the AOF get the changes of counters, strings, fields and scores when multi-master is on again} {
        $N config set multi-master yes
        mmk_ops $N 1 A
        $N incr mmk:wttl
        $N incr mmk:wset
        $N incr mmk:wgone
        $N hincrby mmk:wh g 1
        $N config set multi-master no
        mmk_ops $N 1000 W
        $N expire mmk:wttl 1000
        $N set mmk:wset text
        $N del mmk:wgone
        $N hdel mmk:wh g
        wait_for_ofs_sync $N $R
        assert_equal 9 [status $N mm_ops_off_keys]
        set want [mmk_ops_value $N]
        $N config set multi-master yes
        wait_for_condition 100 50 {[status $N mm_ops_off_keys] == 0} else {fail "[status $N mm_ops_off_keys] keys wait"}
        set digest [$N debug digest]
        wait_for_ofs_sync $N $R
        assert_equal [list 1001 1002 AW 1001 1002 1001 2] $want
        foreach r [list $N $R] {
            assert_equal $want [mmk_ops_value $r]
            assert_equal text [$r get mmk:wset]
            assert_equal {d f} [lsort [$r hkeys mmk:wh]]
            assert_range [$r ttl mmk:wttl] 900 1000
        }
        assert_equal $digest [$R debug digest]
        assert_equal [status $N mm_ops_keys] [status $R mm_ops_keys]
        assert_equal [status $N mm_digest] [status $R mm_digest]
        $N debug loadaof
        assert_equal $digest [$N debug digest]
        foreach r [list $N $R] {assert_equal OK [$r debug mm-ops-check]; assert_equal OK [$r debug mm-digest-check]}
    }

    test {MM off: a list write keeps the list IDs of the node, and the plain replica gets them when multi-master is on again} {
        $N config set multi-master yes
        set writes {{rpush K x} {lpush K x} {lset K 0 x} {linsert K before a x} {lpop K} {lrem K 0 a} {ltrim K 1 -1} {lmove K K left right} {del K} {set K x} {sort K alpha store K}}
        set n 0
        foreach w $writes { foreach how {client script} { $N rpush mmk:u[incr n] a b c } }
        $N rpush mmk:ustays a b c
        wait_for_ofs_sync $N $R
        set ids [status $N mm_list_ids]
        $N config set multi-master no
        set n 0
        foreach w $writes {
            foreach how {client script} {
                set c [string map [list K mmk:u[incr n]] $w]
                if {$how eq {script}} {
                    $N eval {return redis.call(unpack(ARGV))} 1 mmk:u$n {*}$c
                } else {
                    $N {*}$c
                }
            }
        }
        wait_for_ofs_sync $N $R
        assert_equal 3 [status $R mm_list_ids]
        assert_morethan [status $N mm_list_ids] 3
        $N config set multi-master yes
        wait_for_condition 100 50 {[status $N mm_ops_off_keys] == 0} else {fail "[status $N mm_ops_off_keys] keys wait"}
        wait_for_ofs_sync $N $R
        foreach f {mm_digest mm_list_ids mm_list_keys} {assert_equal [status $N $f] [status $R $f] $f}
        assert_equal [$N debug digest] [$R debug digest]
        foreach r [list $N $R] {assert_equal OK [$r debug mm-digest-check]}
    }

    test {MM off: an AOF load and multi-master on again give the states of the node} {
        $N config set multi-master yes
        $N rpush mmk:u1 y
        $N incr mmk:stays
        assert_equal OK [$N debug mm-digest-check]
        set before [list [$N debug digest] [status $N mm_digest] [status $N mm_list_ids] [status $N mm_ops_keys]]
        $N debug loadaof
        assert_equal OK [$N debug mm-digest-check]
        assert_equal $before [list [$N debug digest] [status $N mm_digest] [status $N mm_list_ids] [status $N mm_ops_keys]]
    }

    test {MM off: FLUSHDB, SWAPDB and FLUSHALL remove the kept states} {
        $N select 1
        $N rpush mmk:db1 a b
        $N incr mmk:db1c
        $N select 9
        $N config set multi-master no
        set all [status $N mm_ops_keys]
        $N select 1
        $N flushdb
        $N select 9
        assert_equal [expr {$all - 1}] [status $N mm_ops_keys]
        $N swapdb 9 1
        assert_equal 0 [status $N mm_ops_keys]
        $N config set multi-master yes
        assert_equal OK [$N debug mm-digest-check]
        assert_equal 0 [status $N mm_states_kept]
        $N incr mmk:again
        $N config set multi-master no
        assert_equal 1 [status $N mm_states_kept]
        $N flushall
        assert_equal {0 0} [list [status $N mm_ops_keys] [status $N mm_list_keys]]
        $N config set multi-master yes
        assert_equal OK [$N debug mm-digest-check]
    }
}}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes appendonly yes aof-use-rdb-preamble yes auto-aof-rewrite-percentage 0}} {
start_server {overrides {save {}}} {
    set N [srv -1 client]
    set R [srv 0 client]
    test {MM off: MULTIMASTER CLEARSTATE frees the kept states of the node, its plain replica and its AOF, and only while multi-master is off} {
        assert_error {ERR unknown command 'multimaster'*} {$R multimaster clearstate}
        $R replicaof [srv -1 host] [srv -1 port]
        mmk_wait_link $R
        for {set i 0} {$i < 100} {incr i} {
            $N rpush mmk:l$i a b c
            $N incrby mmk:c$i 5
        }
        assert_error {*only while multi-master is off*} {$N multimaster clearstate}
        $N config set multi-master no
        wait_for_ofs_sync $N $R
        foreach r [list $N $R] {
            assert_equal {1 100 100} [list [status $r mm_states_kept] [status $r mm_list_keys] [status $r mm_ops_keys]]
        }
        assert_error {*not valid on a replica*} {$R multimaster clearstate}
        assert_equal OK [$N multimaster clearstate]
        $N rpush mmk:l0 d
        $N incr mmk:c0
        wait_for_ofs_sync $N $R
        foreach r [list $N $R] {
            foreach f {mm_states_kept mm_list_keys mm_list_ids mm_ops_keys mm_ops_gc_marks} {assert_equal 0 [status $r $f] $f}
        }
        $N config set multi-master yes
        $N rpush mmk:new a
        set digest [$N debug digest]
        set states [status $N mm_list_keys]
        $N debug loadaof
        assert_equal $digest [$N debug digest]
        assert_equal $states [status $N mm_list_keys]
        assert_equal 0 [status $N mm_ops_keys]
        assert_equal OK [$N debug mm-digest-check]
        wait_for_condition 100 50 {[$R debug digest] eq $digest} else {fail "the replica has other data"}
    }
}
}
