# rename-command is a local choice of a node. A multi-master node with renamed or removed commands applies the peer
# frames, the merges and its AOF with the original command names, and its own frames carry the original names, so a
# peer without the same renames applies them.

set mmr_renames [list \
    rename-command {DEL ""} rename-command {RESTORE ""} rename-command {SREM ""} rename-command {HDEL ""} \
    rename-command {ZREM ""} rename-command {XDEL ""} rename-command {EXPIRE ""} rename-command {PEXPIREAT ""} \
    rename-command {PERSIST ""} rename-command {LPOP ""} rename-command {RPOP ""} rename-command {INCRBY ""} \
    rename-command {APPEND ""} rename-command {MSET ""} rename-command {HPEXPIREAT ""} rename-command {MVCCXADD ""} \
    rename-command {MMOP ""} rename-command {SET mmset} rename-command {SADD mmsadd} rename-command {HSET mmhset} \
    rename-command {ZADD mmzadd} rename-command {XADD mmxadd} rename-command {LPUSH mmlpush}]

proc mmr_state {r key} {
    set ttl [$r pttl $key]
    if {$ttl > 0} {set ttl has-ttl}
    list [$r debug digest-value $key] [$r type $key] $ttl
}

proc mmr_same {a b keys} {
    foreach k $keys {
        if {[mmr_state $a $k] ne [mmr_state $b $k]} {return 0}
    }
    return 1
}

proc mmr_wait_same {a b keys what} {
    wait_for_condition 100 50 {
        [mmr_same $a $b $keys]
    } else {
        set detail {}
        foreach k $keys {
            if {[mmr_state $a $k] ne [mmr_state $b $k]} {lappend detail "$k A=[mmr_state $a $k] B=[mmr_state $b $k]"}
        }
        fail "$what: the nodes differ: $detail"
    }
}

proc mmr_rejects {r} {
    expr {[status $r mm_stream_rejects] + [status $r mm_stream_reject_resends] + [status $r mm_link_rejects] + [status $r mm_link_reject_resends]}
}

# DEBUG LOADAOF on r gives the same keys and values.
proc mmr_aof_check {r} {
    set keys [lsort [$r keys *]]
    set before {}
    foreach k $keys {lappend before [mmr_state $r $k]}
    $r debug loadaof
    assert_equal PONG [$r ping]
    assert_equal $keys [lsort [$r keys *]]
    set after {}
    foreach k $keys {lappend after [mmr_state $r $k]}
    assert_equal $before $after
}

proc mmr_peer {level} {
    set peer [valkey_client $level]
    $peer select 9
    assert_equal OK [$peer replconf capa rreplay-peer]
    return $peer
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server [list overrides {save {} appendonly yes auto-aof-rewrite-percentage 0} config_lines $mmr_renames] {
    set nodeA [srv -1 client]
    set nodeA_host [srv -1 host]
    set nodeA_port [srv -1 port]
    set nodeB [srv 0 client]
    set nodeB_host [srv 0 host]
    set nodeB_port [srv 0 port]
    set origin [string repeat 7 40]

    foreach n [list $nodeA $nodeB] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
    $nodeA replicaof add $nodeB_host $nodeB_port
    $nodeB replicaof add $nodeA_host $nodeA_port
    wait_for_condition 100 100 {
        [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
    } else {
        fail "the mesh did not connect"
    }

    test {MM rename-command: the writes of a peer apply on a node that renamed or removed their commands} {
        $nodeA set r:del v
        $nodeA set r:str v
        $nodeA set r:ttl v
        $nodeA set r:at v
        $nodeA set r:persist v EX 100
        $nodeA sadd r:set a b c
        $nodeA sadd r:src m
        $nodeA hset r:hash f1 1 f2 2
        $nodeA zadd r:zset 1 a 2 b
        $nodeA xadd r:stream 1-1 f v
        $nodeA xadd r:stream 2-1 f w
        $nodeA rpush r:list a b c
        $nodeA set r:num 1
        $nodeA set r:app x
        $nodeA hset r:httl f v
        mmr_wait_same $nodeA $nodeB {r:del r:str r:persist r:set r:hash r:zset r:stream r:list r:num r:app r:httl} {first writes}

        $nodeA del r:del
        $nodeA set r:str w
        $nodeA expire r:ttl 1000
        $nodeA pexpireat r:at [expr {[clock milliseconds] + 1000000}]
        $nodeA persist r:persist
        $nodeA srem r:set a
        $nodeA sadd r:set d
        $nodeA smove r:src r:dst m
        $nodeA hdel r:hash f1
        $nodeA hset r:hash f3 3
        $nodeA hsetnx r:hash f4 4
        $nodeA zrem r:zset a
        $nodeA zadd r:zset 3 c
        $nodeA xdel r:stream 1-1
        $nodeA xadd r:stream 3-1 f x
        $nodeA lpush r:list z
        $nodeA lpop r:list
        $nodeA rpop r:list
        $nodeA incrby r:num 5
        $nodeA append r:app y
        $nodeA mset r:m1 1 r:m2 2
        $nodeA setnx r:nx v
        $nodeA hpexpireat r:httl [expr {[clock milliseconds] + 1000000}] FIELDS 1 f
        set payload [$nodeA dump r:str]
        $nodeA restore r:restored 0 $payload
        set keys {r:del r:str r:ttl r:at r:persist r:set r:src r:dst r:hash r:zset r:stream r:list r:num r:app r:m1 r:m2 r:nx r:httl r:restored}
        mmr_wait_same $nodeA $nodeB $keys {writes of the peer}
        assert_equal 0 [$nodeB exists r:del]
        assert_equal w [$nodeB get r:str]
        assert_equal {b c d} [lsort [$nodeB smembers r:set]]
        assert_equal m [$nodeB smembers r:dst]
        assert_equal 6 [$nodeB get r:num]
        assert_equal xy [$nodeB get r:app]
        assert_equal -1 [$nodeB ttl r:persist]
        assert_equal w [$nodeB get r:restored]
        assert_equal 0 [mmr_rejects $nodeB]
    }

    test {MM rename-command: the writes of a node with renamed commands reach the peer with the original names} {
        $nodeB mmset r:b:str v
        $nodeB mmsadd r:b:set a b
        $nodeB mmhset r:b:hash f v
        $nodeB mmzadd r:b:zset 1 a
        $nodeB mmxadd r:b:stream 1-1 f v
        $nodeB mmlpush r:b:list a b
        $nodeB mmset r:b:px v PX 200
        set keys {r:b:str r:b:set r:b:hash r:b:zset r:b:stream r:b:list}
        mmr_wait_same $nodeA $nodeB $keys {writes of the renamed node}
        assert_equal v [$nodeA get r:b:str]
        assert_equal {a b} [lsort [$nodeA smembers r:b:set]]
        wait_for_condition 100 50 {
            [$nodeA exists r:b:px] == 0 && [$nodeB exists r:b:px] == 0
        } else {
            fail "the expire of r:b:px did not reach both nodes"
        }
        assert_equal 0 [mmr_rejects $nodeA]
    }

    test {MM rename-command: peer frames that name renamed or removed commands apply} {
        set p [mmr_peer 0]
        set ts [expr {[clock microseconds] - 10000000}]
        set rid 1000
        set payload [$nodeA dump r:str]
        $p rreplay $origin 9 [incr rid] [incr ts] SET f:str v
        $p rreplay $origin 9 [incr rid] [incr ts] SET f:del v
        $p rreplay $origin 9 [incr rid] [incr ts] DEL f:del
        $p rreplay $origin 9 [incr rid] [incr ts] RESTORE f:restore 0 $payload
        $p rreplay $origin 9 [incr rid] [incr ts] SADD f:set a b
        $p rreplay $origin 9 [incr rid] [incr ts] SREM f:set a
        $p rreplay $origin 9 [incr rid] [incr ts] SMOVE f:set f:dst b
        $p rreplay $origin 9 [incr rid] [incr ts] HSET f:hash f 1
        $p rreplay $origin 9 [incr rid] [incr ts] HSETNX f:hash g 2
        $p rreplay $origin 9 [incr rid] [incr ts] ZADD f:zset 1 a
        $p rreplay $origin 9 [incr rid] [incr ts] XADD f:stream 1-1 f v
        $p rreplay $origin 9 [incr rid] [incr ts] LPUSH f:list a
        $p rreplay $origin 9 [incr rid] [incr ts] SET f:at v
        $p rreplay $origin 9 [incr rid] [incr ts] PEXPIREAT f:at [expr {[clock milliseconds] + 1000000}]
        $p rreplay $origin 9 [incr rid] [incr ts] SETNX f:nx v
        $p rreplay $origin 9 [incr rid] [incr ts] MMOP f:num $ts $origin INCRBY 5
        $p rreplay $origin 9 [incr rid] [incr ts] MMFOLD f:fold $ts ~$origin 0 $payload
        $p rreplay $origin 9 [incr rid] [incr ts] SET f:folddel v
        $p rreplay $origin 9 [incr rid] [incr ts] MMFOLD f:folddel $ts ~$origin
        $p rreplay $origin 9 [incr rid] [incr ts] SET f:exp v
        $p rreplay $origin 9 [incr rid] [incr ts] MMEXPIRED f:exp [expr {[clock milliseconds] - 5000}]
        set t1 [incr ts]
        set t2 [incr ts]
        $p rreplay $origin 9 [incr rid] $t1 MULTI 2 9 $t1 3 SET f:b1 v 9 $t2 2 DEL f:str
        $p close
        assert_equal PONG [$nodeB ping]
        assert_equal 0 [$nodeB exists f:str]
        assert_equal 0 [$nodeB exists f:del]
        assert_equal w [$nodeB get f:restore]
        assert_equal {} [$nodeB smembers f:set]
        assert_equal b [$nodeB smembers f:dst]
        assert_equal {f 1 g 2} [$nodeB hgetall f:hash]
        assert_equal {a 1} [$nodeB zrange f:zset 0 -1 withscores]
        assert_equal 1 [$nodeB xlen f:stream]
        assert_equal a [$nodeB lrange f:list 0 -1]
        assert_range [$nodeB ttl f:at] 900 1000
        assert_equal v [$nodeB get f:nx]
        assert_equal 5 [$nodeB get f:num]
        assert_equal w [$nodeB get f:fold]
        assert_equal 0 [$nodeB exists f:folddel]
        assert_equal 0 [$nodeB exists f:exp]
        assert_equal v [$nodeB get f:b1]
        assert_equal 0 [mmr_rejects $nodeB]
    }

    test {MM rename-command: the AOF of a node with renamed commands loads} {
        mmr_aof_check $nodeB
    }

    test {MM rename-command: a full sync with merge on a node with renamed commands} {
        $nodeA replicaof remove $nodeB_host $nodeB_port
        $nodeB replicaof remove $nodeA_host $nodeA_port
        $nodeA set m:gone v
        $nodeA sadd m:set a
        $nodeA hset m:hash f1 1
        $nodeA zadd m:zset 1 a
        $nodeA set m:str a
        $nodeA rpush m:list a
        $nodeB mmset m:gone v
        $nodeA del m:gone
        $nodeA sadd m:set c
        $nodeA srem m:set a
        $nodeB mmsadd m:set b
        $nodeB mmhset m:hash f2 2
        $nodeA hset m:hash f3 3
        $nodeB mmzadd m:zset 2 b
        $nodeA zadd m:zset 3 c
        $nodeB mmset m:str b
        $nodeB mmset m:bonly v
        $nodeA set m:aonly v
        $nodeA pexpire m:aonly 1000000
        $nodeA debug change-repl-id
        $nodeB replicaof add $nodeA_host $nodeA_port
        $nodeA replicaof add $nodeB_host $nodeB_port
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "the mesh did not connect again"
        }
        set keys {m:gone m:set m:hash m:zset m:str m:bonly m:aonly m:list}
        mmr_wait_same $nodeA $nodeB $keys {merge}
        assert_equal 0 [$nodeB exists m:gone]
        assert_equal {b c} [lsort [$nodeB smembers m:set]]
        assert_equal {f1 f2 f3} [lsort [$nodeB hkeys m:hash]]
        assert_equal {a b c} [$nodeB zrange m:zset 0 -1]
        assert_equal b [$nodeB get m:str]
        assert_equal v [$nodeB get m:aonly]
        assert_equal v [$nodeA get m:bonly]
    }

    test {MM rename-command: the AOF of a node with renamed commands loads after a rewrite and new writes} {
        wait_for_condition 100 50 {
            [status $nodeB aof_rewrite_in_progress] == 0 && [status $nodeB aof_rewrite_scheduled] == 0
        } else {
            fail "the AOF rewrite after the full sync does not end"
        }
        $nodeB bgrewriteaof
        waitForBgrewriteaof $nodeB
        $nodeA del m:str
        $nodeA sadd m:set d
        $nodeA srem m:set b
        $nodeA hset m:hash f4 4
        $nodeA zadd m:zset 4 d
        $nodeA incrby r:num 2
        $nodeA restore m:restored 0 [$nodeA dump r:str]
        $nodeB mmset m:after v
        mmr_wait_same $nodeA $nodeB {m:str m:set m:hash m:zset r:num m:restored m:after} {writes after the rewrite}
        mmr_aof_check $nodeB
    }
}
}
