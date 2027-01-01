# The writes of a node while multi-master is off keep their clocks, so the peer gets each of them when multi-master is on again:
# with all links removed, with the link of only one node removed, with all links kept, and after a restart while it is off.
# Meanwhile the node refuses the link of a multi-master peer, because its stream has no clocks. A node without states from before, and
# a node after MULTIMASTER CLEARSTATE, accepts the link, and a plain replica always gets the stream of upstream.

# Key: the write before, the write while multi-master is off, the read, the value after it.
set ::ofw_cases {
    str {set str old} {set str new} {get str} new
    del {set del old} {del del} {exists del} 0
    exp {set exp old} {expire exp 1000} {get exp} old
    hset {hset hset f old g old} {hset hset f new} {hget hset f} new
    hdel {hset hdel f old g old} {hdel hdel f} {hkeys hdel} g
    srem {sadd srem a b} {srem srem a} {smembers srem} b
    push {rpush push a} {rpush push b} {lrange push 0 -1} {a b}
    incr {set incr 10} {incrby incr 5} {get incr} 15
    inclog {incrby inclog 10} {incrby inclog 5} {get inclog} 15
}

# The same for the writes that the peer does in that time.
set ::ofw_peer_cases {
    pstr {set pstr old} {set pstr new} {get pstr} new
    pdel {set pdel old} {del pdel} {exists pdel} 0
    ppush {rpush ppush a} {rpush ppush b} {lrange ppush 0 -1} {a b}
    pinc {incrby pinc 10} {incrby pinc 5} {get pinc} 15
}

proc ofw_link {r} {
    wait_for_condition 200 50 {[status $r master_link_status] eq {up}} else {fail "the node did not connect"}
}

proc ofw_right {name r cases} {
    foreach {key before write read want} $cases {
        wait_for_condition 300 50 {[$r {*}$read] eq $want} else {fail "$key on $name is {[$r {*}$read]}, not {$want}"}
    }
}

# The gen and the chain of the processes in mm-node.local of the node.
proc ofw_node_file {r} {
    set fd [open [file join [lindex [$r config get dir] 1] mm-node.local]]
    set text [read $fd]
    close $fd
    list [lindex [regexp -inline -line {^gen (\d+)$} $text] 1] [lindex [regexp -inline -line {^chain (.*)$} $text] 1]
}

# S has multi-master off, P is the peer. how: both, own or peer (the links that are removed first), keep, or aof and rdb (S restarts).
proc ofw_row {how aof} {
    start_server [list tags {"repl external:skip"} overrides [list save {} active-replica yes multi-master yes repl-diskless-sync-delay 0 replica-read-only no]] {
        start_server [list overrides [list save {} active-replica yes multi-master yes repl-diskless-sync-delay 0 replica-read-only no appendonly $aof appendfsync always]] {
            set P [srv -1 client]
            set S [srv 0 client]
            set Paddr [list [srv -1 host] [srv -1 port]]
            set Saddr [list [srv 0 host] [srv 0 port]]
            $S replicaof {*}$Paddr
            ofw_link $S
            $P replicaof {*}$Saddr
            ofw_link $P
            foreach {key before write read want} [concat $::ofw_cases $::ofw_peer_cases] {$S {*}$before}
            $S set ready 1
            wait_for_condition 100 50 {[$P get ready] eq {1}} else {fail "the peer has no data"}
            if {$how ni {peer keep}} {$S replicaof no one}
            if {$how ni {own keep}} {$P replicaof no one}
            $S config set multi-master no
            foreach {key before write read want} $::ofw_cases {$S {*}$write}
            foreach {key before write read want} $::ofw_peer_cases {$P {*}$write}
            after 300
            assert_equal old [$P get str]
            if {$how in {aof rdb}} {
                set id [status $S mm_origin_id]
                set old [ofw_node_file $S]
                if {$how eq {rdb}} {$S save}
                set config [srv 0 config_file]
                set fd [open $config a]
                puts $fd "multi-master no"
                close $fd
                restart_server 0 true false
                set S [srv 0 client]
                assert_equal no [lindex [$S config get multi-master] 1]
                ofw_right S $S $::ofw_cases
                $S set after-start 1
            }
            $S config set multi-master yes
            if {$how in {aof rdb}} {
                assert_equal $id [status $S mm_origin_id]
                lassign $old gen chain
                lassign [ofw_node_file $S] gen2 chain2
                assert_equal [list [expr {$gen + 1}] $gen2] [list $gen2 [status $S mm_data_gen]]
                assert_match "$gen2;[lindex [split $chain {;}] 1];*" $chain2
            }
            if {$how ni {peer keep}} {$S replicaof {*}$Paddr}
            if {$how ni {own keep}} {$P replicaof {*}$Saddr}
            foreach {name r} [list S $S P $P] {
                ofw_right $name $r $::ofw_cases
                ofw_right $name $r $::ofw_peer_cases
            }
            if {$how in {aof rdb}} {wait_for_condition 100 50 {[$P get after-start] eq {1}} else {fail "a write after the start is lost"}}
            foreach r [list $S $P] {
                assert_range [$r ttl exp] 900 1000
                assert_equal OK [$r debug mm-digest-check]
                assert_equal OK [$r debug mm-ops-check]
            }
            wait_for_condition 200 50 {[$S debug digest] eq [$P debug digest]} else {fail "the nodes have other data"}
        }
    }
}

foreach {how aof text} {
    both no {both links removed}
    own no {only the link of the node removed}
    peer no {only the link of the peer removed}
    keep no {all links kept}
    aof yes {a restart from the AOF}
    rdb no {a restart from an RDB}
} {
    test "MM off writes: the peer gets each write, $text" {ofw_row $how $aof}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes repl-diskless-sync-delay 0 replica-read-only no loglevel notice}} {
start_server {overrides {save {} active-replica yes multi-master yes repl-diskless-sync-delay 0 replica-read-only no loglevel notice}} {
start_server {overrides {save {}}} {
    set S [srv -2 client]
    set P [srv -1 client]
    set R [srv 0 client]
    set Saddr [list [srv -2 host] [srv -2 port]]
    set Slog [srv -2 stdout]
    set Plog [srv -1 stdout]
    $P replicaof {*}$Saddr
    $R replicaof {*}$Saddr
    ofw_link $P
    ofw_link $R

    test {MM off writes: a node with states closes and refuses the link of a peer, with one log line, and keeps its plain replica} {
        $S set k 1
        $S rpush l a
        wait_for_condition 100 50 {[$P lrange l 0 -1] eq {a}} else {fail "the peer has no data"}
        set full [status $S sync_full]
        $S config set multi-master no
        $S rpush l b
        $S set k 2
        wait_for_condition 100 50 {[status $P master_link_status] eq {down}} else {fail "the link of the peer stays"}
        wait_for_ofs_sync $S $R
        assert_equal {2 {a b} up} [list [$R get k] [$R lrange l 0 -1] [status $R master_link_status]]
        after 3500
        assert_equal {1 a down} [list [$P get k] [$P lrange l 0 -1] [status $P master_link_status]]
        assert_equal 1 [count_message_lines $Slog "of the multi-master peer"]
        assert_equal 1 [count_message_lines $Slog "Ways out: CONFIG SET multi-master yes, or MULTIMASTER CLEARSTATE"]
        assert_equal 1 [count_message_lines $Plog "The primary refuses this node, its multi-master is off"]
        assert_equal 0 [count_message_lines $Plog "Retrying with SYNC"]
        assert_equal $full [status $S sync_full]
        assert_equal 1 [status $S connected_slaves]
    }

    test {MM off writes: the peer connects again after multi-master yes} {
        $S config set multi-master yes
        ofw_link $P
        wait_for_condition 100 50 {[$P get k] eq {2} && [$P lrange l 0 -1] eq {a b}} else {fail "the peer lacks the writes"}
        assert_equal 1 [count_message_lines $Plog "accepts this node again"]
    }

    test {MM off writes: a write before CONFIG SET multi-master no in one transaction has its clock} {
        $S multi
        $S set tx 1
        $S rpush l c
        $S config set multi-master no
        $S set tx2 1
        $S exec
        assert_equal {} [$P get tx]
        $S config set multi-master yes
        ofw_link $P
        wait_for_condition 100 50 {[$P get tx] eq {1} && [$P get tx2] eq {1} && [$P lrange l 0 -1] eq {a b c}} else {fail "the peer lacks the writes"}
        foreach r [list $S $P] {assert_equal OK [$r debug mm-digest-check]}
    }

    test {MM off writes: the newer write wins, an expired key goes, and a flush or an eviction is no delete for the peer} {
        foreach n [list $S $P] {$n config set mm-divergence-confirm-time 1 mm-divergence-repair yes}
        $S config set multi-master yes
        $S replicaof [srv -1 host] [srv -1 port]
        $P replicaof {*}$Saddr
        ofw_link $S
        ofw_link $P
        foreach k {early late flushed evicted} {$S set $k old}
        $S set ttl old px 1500
        foreach k {early late flushed evicted ttl} {wait_for_condition 100 50 {[$P get $k] eq {old}} else {fail "no $k on the peer"}}
        $S replicaof no one
        $S config set multi-master no
        $S set early s
        after 5
        $P set early p
        $P set late p
        after 5
        $S config set maxmemory-policy allkeys-random maxmemory 1
        wait_for_condition 100 50 {[$S dbsize] == 0} else {fail "no eviction"}
        $S config set maxmemory 0
        $S set flushed2 x
        $S flushall
        $S set late s
        wait_for_condition 100 50 {[$P exists ttl] == 0} else {fail "the key did not expire"}
        assert_equal {old old} [list [$P get flushed] [$P get evicted]]
        $S config set multi-master yes
        $S replicaof [srv -1 host] [srv -1 port]
        foreach {k want} {early p late s flushed old evicted old ttl {} flushed2 {}} {
            foreach {name n} [list S $S P $P] {
                wait_for_condition 300 100 {[$n get $k] eq $want} else {fail "$k on $name is {[$n get $k]}, not {$want}"}
            }
        }
        foreach n [list $S $P] {assert_equal OK [$n debug mm-digest-check]}
        wait_for_condition 200 50 {[status $S mm_digest] eq [status $P mm_digest]} else {fail "the nodes are not equal"}
    }

    test {MM off writes: an older RDB that the node loads while multi-master is off deletes no newer key of the peer} {
        $S save
        $S set newer 1
        wait_for_condition 100 50 {[$P get newer] eq {1}} else {fail "the peer has no newer key"}
        $S config set multi-master no
        $S debug reload nosave
        assert_equal 0 [$S exists newer]
        $S config set multi-master yes
        foreach r [list $S $P] {wait_for_condition 300 50 {[$r get newer] eq {1}} else {fail "the newer key is lost"}}
        wait_for_condition 200 50 {[$S debug digest] eq [$P debug digest]} else {fail "the nodes have other data"}
    }

    test {MM off writes: a peer that told its origin ID while multi-master was off does not get the stream without an ID} {
        $S config set multi-master no
        set c [valkey {*}$Saddr 0 $::tls]
        catch {$c replconf uuid [string repeat a 40] mm-echo-skip 1} e
        assert_match {*Unrecognized REPLCONF option*} $e
        $S config set multi-master yes
        assert_error {*NOMASTERLINK*Connect again*} {$c psync ? -1}
        $c close
        ofw_link $P
    }

    test {MM off writes: after MULTIMASTER CLEARSTATE the node accepts the peer, also if the node has an upstream} {
        $S replicaof [srv -1 host] [srv -1 port]
        ofw_link $S
        $S config set multi-master no
        wait_for_condition 100 50 {[status $P master_link_status] eq {down}} else {fail "the link of the peer stays"}
        assert_equal OK [$S multimaster clearstate]
        $S replicaof no one
        ofw_link $P
        $S set plain 1
        wait_for_condition 100 50 {[$P get plain] eq {1}} else {fail "the peer does not get the plain stream"}
    }
}}}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {} active-replica yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {} active-replica yes multi-master yes repl-diskless-sync-delay 0}} {
    test {MM off writes: a multi-master node copies from a node that never had multi-master, as from upstream} {
        set P [srv 0 client]
        foreach level {-2 -1} {
            set U [srv $level client]
            $U set u$level 1
            $P replicaof [srv $level host] [srv $level port]
            ofw_link $P
            $U set v$level 1
            $U rpush w$level a b
            wait_for_condition 100 50 {[$P get v$level] eq {1} && [$P lrange w$level 0 -1] eq {a b}} else {fail "the node does not get the plain stream"}
            assert_equal 1 [$P get u$level]
            assert_equal 0 [count_message_lines [srv $level stdout] "multi-master peer"]
            $P replicaof no one
        }
    }
}}}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes appendonly yes aof-use-rdb-preamble yes auto-aof-rewrite-percentage 0}} {
    test {MM off writes: the plain replica gets the stream of upstream} {
        r select 0
        r incr c
        r rpush l a b c
        r hincrby h f 1
        r sadd s a b
        r set x 1
        r config set multi-master no
        set repl [attach_to_replication_stream]
        r incr c
        r incrbyfloat c 1.5
        r rpush l d
        r lmove l l2 left right
        r hincrby h f 2
        r srem s a
        r multi
        r incr c2
        r rpush l e
        r exec
        r eval {redis.call('incr', 'c2'); redis.call('del', 'x')} 2 c2 x
        r set t 1 px 1
        after 20
        r exists t
        assert_replication_stream $repl {
            {select *}
            {incr c}
            {set c 3.5 KEEPTTL}
            {rpush l d}
            {lmove l l2 left right}
            {hincrby h f 2}
            {srem s a}
            {multi}
            {incr c2}
            {rpush l e}
            {exec}
            {multi}
            {incr c2}
            {del x}
            {exec}
            {set t 1 PXAT *}
            {unlink t}
        }
        close_replication_stream $repl
    } {} {needs:repl}
}

start_server {tags {"external:skip"} overrides {save {} active-replica yes multi-master yes appendonly yes appendfsync always auto-aof-rewrite-percentage 0}} {
    test {MM off writes: the clocks stay after an AOF load, an AOF rewrite and an RDB reload while multi-master is off} {
        r set a 1
        r config set multi-master no
        assert_equal 1 [status r mm_states_kept]
        r set a 2
        set t1 [clock microseconds]
        r debug loadaof
        r set b 1
        set t2 [clock microseconds]
        waitForBgrewriteaof r
        r bgrewriteaof
        waitForBgrewriteaof r
        r debug loadaof
        r debug reload
        r rpush c 1
        set t3 [clock microseconds]
        r config set multi-master yes
        assert_range [dict get [r multimaster keyinfo a] clock] 1 $t1
        assert_range [dict get [r multimaster keyinfo b] clock] $t1 $t2
        assert_range [dict get [r multimaster keyinfo c] clock] $t2 $t3
        assert_equal OK [r debug mm-digest-check]
        assert_equal {2 1 1} [list [r get a] [r get b] [r lrange c 0 -1]]
    }
}

start_server {tags {"external:skip"} overrides {save {} appendonly yes appendfsync always auto-aof-rewrite-percentage 0}} {
    test {MM off writes: a node that never had multi-master writes the AOF of upstream} {
        r set a 1
        r incr a
        r rpush l a
        r del a
        set aof [get_last_incr_aof_path r]
        set fd [open $aof r]
        set data [read $fd]
        close $fd
        assert_no_match {*MVCCSTATE*} $data
        assert_equal {} [status r mm_states_kept]
    }
}

start_server {tags {"external:skip"} overrides {save {} active-replica yes multi-master yes appendonly yes appendfsync always mvcc-tombstone-max-age 1}} {
    test {MM off writes: the age limit of the delete clocks stays while multi-master is off, and a start after CLEARSTATE keeps no clock} {
        r set a 1
        r config set multi-master no
        r set b 1
        r incr b
        r del b
        assert_morethan [status r mvcc_tombstones] 0
        wait_for_condition 100 100 {[status r mvcc_tombstones] == 0 && [status r mm_ops_entries] == 0} else {fail "the clock of the delete stays"}
        r multimaster clearstate
        set fd [open [srv 0 config_file] a]
        puts $fd "multi-master no"
        close $fd
        restart_server 0 true false
        r set c 1
        assert_equal {0 0 1 1} [list [status r mvcc_key_clock_entries] [status r mm_states_kept] [r get a] [r get c]]
    }
}

set ofw_singledb $::singledb
set ::singledb 1
start_server {tags {"external:skip cluster"} overrides {save {} cluster-enabled yes active-replica yes multi-master yes appendonly yes appendfsync always auto-aof-rewrite-percentage 0}} {
    test {MM off writes: CLUSTER FLUSHSLOT while multi-master is off is no delete for the peers, also after an AOF load} {
        r cluster addslotsrange 0 16383
        wait_for_condition 100 50 {[CI 0 cluster_state] eq {ok}} else {fail "the cluster is not ready"}
        foreach load {0 1} {
            r set "{a}:str" 1
            r incrby "{a}:cnt" 5
            r rpush "{a}:list" x
            r set "{b}:stays" 1
            r config set multi-master no
            r cluster flushslot [r cluster keyslot a]
            assert_equal 1 [r dbsize]
            if {$load} {r debug loadaof}
            r config set multi-master yes
            assert_equal {0 0 0} [lmap k {str cnt list} {dict get [r multimaster keyinfo "{a}:$k"] clock}]
            assert_morethan [dict get [r multimaster keyinfo "{b}:stays"] clock] 0
            assert_equal {1 OK} [list [r dbsize] [r debug mm-digest-check]]
        }
    }
}
set ::singledb $ofw_singledb
