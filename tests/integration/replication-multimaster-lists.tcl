# Lists as a CRDT in multi-master (T-118): each element has an ID, and LISTOP frames change elements by ID.
# Frames of two nodes that did not see each other are applied in all orders on a third node. All orders must give the
# same list, and the two nodes must have this list after they get the frames of the other node.

proc mml_perms {l} {
    if {[llength $l] <= 1} {return [list $l]}
    set out {}
    for {set i 0} {$i < [llength $l]} {incr i} {
        foreach p [mml_perms [lreplace $l $i $i]] {
            lappend out [linsert $p 0 [lindex $l $i]]
        }
    }
    return $out
}

# Run script on node r (server level) and return the RREPLAY frames that r sends for it.
proc mml_frames {r level script} {
    set repl [attach_to_replication_stream_on_connection $level]
    uplevel 1 $script
    $r set mml:sentinel [incr ::mml_sentinel]
    set frames {}
    while 1 {
        set cmd [read_from_replication_stream $repl]
        if {$cmd eq {}} {fail "no sentinel in the replication stream"}
        if {[string tolower [lindex $cmd 0]] ne {rreplay}} continue
        if {[string tolower [lindex $cmd 5]] eq {set} && [lindex $cmd 6] eq {mml:sentinel}} break
        lappend frames $cmd
    }
    close_replication_stream $repl
    return $frames
}

# Apply RREPLAY frames on a fake peer link of node r, with the key names changed by keymap.
proc mml_feed {r frames keymap} {
    set peer [valkey_client_by_addr [lindex $r 0] [lindex $r 1]]
    $peer select 9
    assert_equal OK [$peer replconf capa rreplay-peer]
    foreach f $frames {
        incr ::mml_rid
        lassign $f - origin db - ts
        mm_peer_rreplay $peer $origin $db $::mml_rid $ts {*}[string map $keymap [lrange $f 5 end]]
    }
    $peer close
}

proc mml_state {r key} {
    return [list [$r type $key] [$r lrange $key 0 -1]]
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -2 client]
    set B [srv -1 client]
    set C [srv 0 client]
    set addrA [list [srv -2 host] [srv -2 port]]
    set addrB [list [srv -1 host] [srv -1 port]]
    set addrC [list [srv 0 host] [srv 0 port]]
    set ::mml_rid 0
    set ::mml_sentinel 0
    foreach n [list $A $B $C] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set mvcc-tombstone-max-age 0
        $n select 9
    }

    # Base on A (frames also to B), then scriptA on A and scriptB on B. Return the final list after all orders.
    proc mml_converge {name base scriptA scriptB} {
        upvar 1 A A B B C C addrA addrA addrB addrB addrC addrC
        set key "mml:$name"
        set resyncs [list [status $A mm_list_resyncs] [status $B mm_list_resyncs] [status $C mm_list_resyncs]]
        set frames0 [uplevel 1 [list mml_frames $A -2 [string map [list %K% $key] $base]]]
        mml_feed $addrB $frames0 {}
        set fa [uplevel 1 [list mml_frames $A -2 [string map [list %K% $key] $scriptA]]]
        set fb [uplevel 1 [list mml_frames $B -1 [string map [list %K% $key] $scriptB]]]
        set i 0
        set want {}
        foreach order [mml_perms [concat $fa $fb]] {
            set k "$key:o$i"
            mml_feed $addrC $frames0 [list $key $k]
            mml_feed $addrC $order [list $key $k]
            set got [mml_state $C $k]
            if {$i == 0} {
                set want $got
            } elseif {$got ne $want} {
                fail "$name: order $i gives $got, order 0 gives $want"
            }
            incr i
        }
        mml_feed $addrB $fa {}
        mml_feed $addrA $fb {}
        assert_equal $want [mml_state $A $key]
        assert_equal $want [mml_state $B $key]
        assert_equal $resyncs [list [status $A mm_list_resyncs] [status $B mm_list_resyncs] [status $C mm_list_resyncs]]
        return [lindex $want 1]
    }

    test {MM lists: concurrent pushes keep all elements in all orders} {
        set l [mml_converge push {$A rpush %K% a b} {$A lpush %K% x; $A rpush %K% y} {$B rpush %K% z; $B lpush %K% w}]
        assert_equal {a b w x y z} [lsort $l]
        assert_equal {a b} [lrange [lsearch -all -inline -not -regexp $l {^[wxyz]$}] 0 end]
    }

    test {MM lists: concurrent pops of the same element remove it once} {
        set l [mml_converge pop {$A rpush %K% a b c d} {$A lpop %K%; $A rpop %K%} {$B lpop %K%; $B rpush %K% e}]
        assert_equal {b c e} $l
    }

    test {MM lists: LINSERT, LSET, LREM and LTRIM converge} {
        set l [mml_converge edit {$A rpush %K% a b c b d} {$A linsert %K% before c X; $A lset %K% 0 A1} {$B lrem %K% 0 b; $B lset %K% 0 B1; $B ltrim %K% 0 2}]
        assert_equal 1 [llength [lsearch -all $l B1]]
        assert_equal 0 [llength [lsearch -all $l b]]
        assert_equal 0 [llength [lsearch -all $l A1]]
        assert_equal 1 [llength [lsearch -all $l X]]
    }

    test {MM lists: LMOVE in one list and between lists converge} {
        set l [mml_converge move {$A rpush %K% a b c} {$A lmove %K% %K% right left; $A rpoplpush %K% %K%} {$B lmove %K% %K% left right; $B rpush %K% d}]
        assert_equal {a b c d} [lsort $l]
    }

    test {MM lists: an old DEL removes only the older elements} {
        set l [mml_converge olddel {$A rpush %K% a b} {$A del %K%; $A rpush %K% n} {$B rpush %K% m}]
        assert_equal {m n} [lsort $l]
    }

    test {MM lists: an old RESTORE keeps the newer elements} {
        $A rpush mml:tmp r1 r2
        set payload [$A dump mml:tmp]
        $A del mml:tmp
        set l [mml_converge oldrestore {$A rpush %K% a b} "\$A restore %K% 0 [list $payload] replace" {$B rpush %K% m; $B lpop %K%}]
        assert_equal {r1 r2 m} $l
    }

    test {MM lists: an old write of another type loses to newer list writes} {
        set l [mml_converge type {$A rpush %K% a b} {$A set %K% str} {$B rpush %K% m}]
        assert_equal {m} $l
    }

    test {MM lists: a transaction with DEL and RPUSH of one key} {
        set l [mml_converge multi {$A rpush %K% a b} {$A multi; $A del %K%; $A rpush %K% n1 n2; $A lpop %K%; $A exec} {$B rpush %K% m}]
        assert_equal {m n2} [lsort $l]
    }

    test {MM lists: a script with RESTORE and LPOP of one key} {
        $A rpush mml:tmp s1 s2 s3
        set payload [$A dump mml:tmp]
        $A del mml:tmp
        set script "\$A eval {server.call('restore', KEYS\[1\], '0', ARGV\[1\], 'replace'); server.call('lpop', KEYS\[1\])} 1 %K% [list $payload]"
        set l [mml_converge script {$A rpush %K% a b} $script {$B rpush %K% m}]
        assert_equal {s2 s3 m} $l
    }

    test {MM lists: a LISTOP frame goes out for a list write, and other commands stay as they are} {
        set frames [mml_frames $A -2 {$A rpush mml:frame a; $A lpop mml:frame; $A set mml:frame:s v}]
        assert_equal 3 [llength $frames]
        assert_equal listop [string tolower [lindex $frames 0 5]]
        assert_equal listop [string tolower [lindex $frames 1 5]]
        assert_equal set [string tolower [lindex $frames 2 5]]
    }

    test {MM lists: LISTOP is refused from a normal client} {
        catch {$A listop mml:x 1 o 0 {} INS 1 v} err
        assert_match {*only for*} $err
        assert_equal 0 [$A exists mml:x]
    }

    test {MM lists: RENAME and SORT ... STORE of lists with pushes of another node converge in each order} {
        assert_equal {s1 s2 m} [mml_converge rn1 {$A rpush %K% a b; $A rpush %K%:s s1 s2} {$A rename %K%:s %K%} {$B rpush %K% m}]
        assert_equal {s1 s2} [mml_converge rn2 {$A rpush %K% a b; $A rpush %K%:s s1 s2} {$A rpush %K% m} {$B rename %K%:s %K%}]
        assert_equal {m} [mml_converge rn3 {$A rpush %K% a b; $A rpush %K%:s s1 s2} {$A rename %K% %K%:s} {$B rpush %K% m}]
        assert_equal {s1 s2 n m} [mml_converge rn5 {$A rpush %K% a b c; $A rpush %K%:s s1 s2} {$A rename %K%:s %K%; $A rpush %K% n} {$B lpop %K%; $B rpush %K% m}]
        assert_equal {y z m} [mml_converge so1 {$A rpush %K% a b; $A rpush %K%:s z y} {$A sort %K%:s alpha store %K%} {$B rpush %K% m}]
        assert_equal {y z} [mml_converge so2 {$A rpush %K% a b; $A rpush %K%:s z y} {$A rpush %K% m} {$B sort %K%:s alpha store %K%}]
    }

    # Return the elements of l in a random order.
    proc mml_shuffle {l} {
        set n [llength $l]
        for {set i [expr {$n - 1}]} {$i > 0} {incr i -1} {
            set j [expr {int(rand() * ($i + 1))}]
            set t [lindex $l $i]
            lset l $i [lindex $l $j]
            lset l $j $t
        }
        return $l
    }
    # Return a script of n random writes of node r on the keys %K%:0, %K%:1 and %K%:2: list writes, RENAME, COPY,
    # SORT ... STORE and DEL, with values that repeat. tag makes the new values of each node different.
    # MML_FUZZ_ROUNDS and MML_FUZZ_FIRST set the rounds of the random tests that use it.
    proc mml_random_ops {r tag n} {
        set out {}
        for {set i 0} {$i < $n} {incr i} {
            set a "%K%:[expr {int(rand()*3)}]"
            set b "%K%:[expr {int(rand()*3)}]"
            set c "%K%:[expr {int(rand()*3)}]"
            set v "v[expr {int(rand()*6)}]"
            set w "v[expr {int(rand()*6)}]"
            set side [lindex {left right} [expr {int(rand()*2)}]]
            set side2 [lindex {left right} [expr {int(rand()*2)}]]
            set x [expr {rand()}]
            if {$x < 0.14} {
                append out "catch {\$$r rpush $a $v $w}; "
            } elseif {$x < 0.24} {
                append out "catch {\$$r lpush $a $v}; "
            } elseif {$x < 0.34} {
                append out "catch {\$$r rename $a $b}; "
            } elseif {$x < 0.40} {
                append out "catch {\$$r lpop $a [expr {1 + int(rand()*2)}]}; "
            } elseif {$x < 0.44} {
                append out "catch {\$$r rpop $a}; "
            } elseif {$x < 0.50} {
                append out "catch {\$$r sort $a alpha limit 0 10 store $b}; "
            } elseif {$x < 0.53} {
                append out "catch {\$$r sort %K%:none alpha store $b}; "
            } elseif {$x < 0.58} {
                append out "catch {\$$r lset $a [expr {int(rand()*5) - 2}] $tag$i}; "
            } elseif {$x < 0.62} {
                append out "catch {\$$r ltrim $a [expr {int(rand()*2)}] [expr {1 + int(rand()*4)}]}; "
            } elseif {$x < 0.67} {
                append out "catch {\$$r lrem $a [expr {int(rand()*5) - 2}] $v}; "
            } elseif {$x < 0.72} {
                append out "catch {\$$r linsert $a [lindex {before after} [expr {int(rand()*2)}]] $v $tag$i}; "
            } elseif {$x < 0.78} {
                append out "catch {\$$r lmove $a $b $side $side2}; "
            } elseif {$x < 0.84} {
                append out "catch {\$$r copy $a $b [lindex {{} replace} [expr {int(rand()*2)}]]}; "
            } elseif {$x < 0.90} {
                append out "catch {\$$r del $a $c}; "
            } elseif {$x < 0.94} {
                append out "catch {\$$r rpoplpush $a $b}; "
            } elseif {$x < 0.97} {
                append out "catch {\$$r renamenx $a $b}; "
            } else {
                append out "catch {\$$r unlink $a}; "
            }
        }
        return $out
    }

    test {MM lists: a RENAME and the pops of its elements on the same node converge (one clock for the effects of a derived write)} {
        set l [mml_converge rnpop {$A rpush %K% a b; $A rpush %K%:s s1 s2 s3} {$A rename %K%:s %K%; $A lpop %K%; $A rpop %K%} {$B rpush %K% m}]
        assert_equal {s2 m} $l
    }

    test {MM lists: a MOVE of a list to another database and the pops of its elements on the same node converge} {
        set f0 [mml_frames $A -2 {$A rpush mml:mv a b c}]
        mml_feed $addrB $f0 {}
        set fa [mml_frames $A -2 {$A move mml:mv 10; $A select 10; $A lpop mml:mv; $A select 9}]
        mml_feed $addrB $fa {}
        foreach n [list $A $B] {
            $n select 10
            assert_equal {b c} [$n lrange mml:mv 0 -1]
            $n del mml:mv
            $n select 9
            assert_equal 0 [$n exists mml:mv]
        }
    }

    test {MM lists: SORT ... STORE of a list into itself goes out as its value} {
        set l [mml_converge sortself {$A rpush %K% c a b} {$A sort %K% alpha limit 0 3 store %K%} {$B lpush %K% a0}]
        assert_equal {a0 a b c} $l
    }

    test {MM lists: a write that replaces a key that it reads (ZRANGESTORE k k) goes out as its value} {
        set f0 [mml_frames $A -2 {$A zadd mml:zr 1 a 2 b 3 c}]
        mml_feed $addrB $f0 {}
        set fa [mml_frames $A -2 {$A zrangestore mml:zr mml:zr 0 1}]
        set fb [mml_frames $B -1 {$B zadd mml:zr 0 z}]
        assert_equal restore [string tolower [lindex $fa 0 5]]
        mml_feed $addrB $fa {}
        mml_feed $addrA $fb {}
        assert_equal {z 0 a 1 b 2} [$A zrange mml:zr 0 -1 withscores]
        assert_equal {z 0 a 1 b 2} [$B zrange mml:zr 0 -1 withscores]
        $A del mml:zr
        $B del mml:zr
    }

    test {MM lists: frames of one origin out of order: a pop and an LSET of elements that come before the write that made them} {
        set l [mml_converge carry {$A rpush %K%:s s1 s2 s3} {$A rpush %K%:o o1} {$B rename %K%:s %K%; $B lpop %K%; $B lset %K% 0 X}]
        assert_equal {X s3} $l
        set l [mml_converge carry2 {$A rpush %K%:s s1 s2 s3} {$A rpush %K%:o o1} {$B rename %K%:s %K%; $B lset %K% 1 Y}]
        assert_equal {s1 Y s3} $l
    }

    test {MM lists: frames out of order: an old write of the full key does not make the key clock older, so an old DEL that comes later stays old} {
        set l [mml_converge oldclock {$A rpush %K%:0 z y; $A rpush %K% a2 a3} {$A sort %K%:0 alpha store %K%} {$B rename %K% %K%:1; $B sort %K%:0 alpha store %K%; $B rpush %K% b5}]
        assert_equal {y z b5} $l
    }

    test {MM lists: a delete of a list that this node removed before resets the list: an older push that comes later does not make the key again} {
        set l [mml_converge delmissing {$A rpush %K% a b} {$A rename %K% %K%:2; $A rpush %K% a4} {$B rename %K% %K%:2}]
        assert_equal {} $l
    }

    test {MM lists: a local DEL of a list that does not exist here, with another key, resets the list for older pushes} {
        set f0 [mml_frames $A -2 {$A rpush mml:dm a; $A rpush mml:dm:x x}]
        mml_feed $addrB $f0 {}
        set fb1 [mml_frames $B -1 {$B del mml:dm}]
        set fa [mml_frames $A -2 {$A rpush mml:dm m}]
        set fb2 [mml_frames $B -1 {$B del mml:dm mml:dm:x}]
        mml_feed $addrB $fa {}
        mml_feed $addrA [concat $fb1 $fb2] {}
        assert_equal 0 [$A exists mml:dm]
        assert_equal 0 [$B exists mml:dm]
        assert_equal 0 [$B exists mml:dm:x]
    }

    # Return one random write of node r on the keys of key.
    proc mml_random_op {r tag i key} {
        set out [mml_random_ops $r $tag$i 1]
        return [string map [list %K% $key] $out]
    }
    test {MM lists: random list writes, RENAME, COPY, SORT ... STORE and DEL on three nodes with frames delivered late and out of order converge} {
        set rounds [expr {[info exists ::env(MML_FUZZ_ROUNDS)] ? $::env(MML_FUZZ_ROUNDS) : 12}]
        set r0 [expr {[info exists ::env(MML_FUZZ_FIRST)] ? $::env(MML_FUZZ_FIRST) : 0}]
        set nodes [list A $A -2 $addrA B $B -1 $addrB C $C 0 $addrC]
        for {set round $r0} {$round < $rounds} {incr round} {
            expr {srand(5000 + $round)}
            set key "mml:iz$round"
            set base {}
            foreach i {0 1 2} { append base "\$A rpush $key:$i b${i}x b${i}y; " }
            set f0 [mml_frames $A -2 $base]
            mml_feed $addrB $f0 {}
            mml_feed $addrC $f0 {}
            array unset pend
            foreach n {A B C} { set pend($n) {} }
            set log {}
            for {set step 0} {$step < 18} {incr step} {
                set w [lindex {A B C} [expr {int(rand() * 3)}]]
                foreach {n cl lvl ad} $nodes {
                    if {$n ne $w} continue
                    set op [mml_random_op $n [string tolower $n] $step $key]
                    set f [mml_frames $cl $lvl $op]
                    lappend log "$n: $op"
                    foreach {m - - -} $nodes { if {$m ne $n} { foreach x $f { lappend pend($m) $x } } }
                }
                foreach {n cl lvl ad} $nodes {
                    if {rand() < 0.35 && [llength $pend($n)]} {
                        set k [expr {1 + int(rand() * [llength $pend($n)])}]
                        set sh [mml_shuffle $pend($n)]
                        mml_feed $ad [lrange $sh 0 [expr {$k - 1}]] {}
                        lappend log "deliver $k to $n"
                        set pend($n) [lrange $sh $k end]
                    }
                }
            }
            foreach {n cl lvl ad} $nodes { mml_feed $ad [mml_shuffle $pend($n)] {} }
            foreach i {0 1 2} {
                set gA [mml_state $A $key:$i]; set gB [mml_state $B $key:$i]; set gC [mml_state $C $key:$i]
                if {$gA ne $gB || $gA ne $gC} {
                    puts "round $round key $i: A $gA B $gB C $gC"
                    foreach l $log { puts "LOG $l" }
                    fail "the nodes diverged"
                }
            }
        }
        foreach n [list $A $B $C] { foreach k [$n keys mml:iz*] { $n del $k } }
    }

    test {MM lists: random list writes, RENAME, COPY, SORT ... STORE and DEL of two nodes converge in each order on a third node} {
        for {set round [expr {[info exists ::env(MML_FUZZ_FIRST)] ? $::env(MML_FUZZ_FIRST) : 0}]} {$round < ([info exists ::env(MML_FUZZ_ROUNDS)] ? $::env(MML_FUZZ_ROUNDS) : 25)} {incr round} {
            expr {srand(1000 + $round)}
            set key "mml:fz$round"
            set base {}
            foreach i {0 1 2} { append base "\$A rpush %K%:$i b${i}x b${i}y; " }
            set sa [mml_random_ops A a 6]
            set sb [mml_random_ops B b 6]
            set frames0 [mml_frames $A -2 [string map [list %K% $key] $base]]
            mml_feed $addrB $frames0 {}
            set fa [mml_frames $A -2 [string map [list %K% $key] $sa]]
            set fb [mml_frames $B -1 [string map [list %K% $key] $sb]]
            set want {}
            for {set o 0} {$o < 12} {incr o} {
                set k "$key:o$o"
                mml_feed $addrC $frames0 [list $key $k]
                if {$o == 0} {set order [concat $fa $fb]} elseif {$o == 1} {set order [concat $fb $fa]} else {set order [mml_shuffle [concat $fa $fb]]}
                mml_feed $addrC $order [list $key $k]
                set got {}
                foreach i {0 1 2} { lappend got [mml_state $C $k:$i] }
                if {$o == 0} {set want $got} elseif {$got ne $want} {
                    puts "round $round order $o: got $got want $want"
                    puts "A: $sa"
                    puts "B: $sb"
                    fail "two orders gave other lists"
                }
            }
            mml_feed $addrB $fa {}
            mml_feed $addrA $fb {}
            foreach i {0 1 2} {
                set gA [mml_state $A $key:$i]; set gB [mml_state $B $key:$i]
                if {$gA ne [lindex $want $i] || $gB ne [lindex $want $i]} {
                    puts "round $round key $i: A $gA B $gB C [lindex $want $i]"
                    puts "A: $sa"
                    puts "B: $sb"
                    fail "the nodes A and B diverged"
                }
            }
        }
        foreach n [list $A $B $C] { foreach k [$n keys mml:fz*] { $n del $k } }
    }

    test {MM lists: an old FLUSHALL removes only the older elements} {
        set l [mml_converge flush {$A rpush %K% a b} {$A flushall} {$B rpush %K% m; $B lpush %K% n}]
        assert_equal {n m} $l
    }

    test {MM lists: writes after a lazy expire on each node keep the elements of both nodes} {
        foreach n [list $A $B $C] { $n debug set-active-expire 0 }
        set l [mml_converge lazyexp {$A rpush %K% a b; $A pexpire %K% 100; after 200} {$A rpush %K% x} {$B rpush %K% y}]
        foreach n [list $A $B $C] { $n debug set-active-expire 1 }
        assert_equal {x y} [lsort $l]
    }

    test {MM lists: the base clock of an expired list stays after an AOF load: an older push does not come back} {
        $A config set aof-use-rdb-preamble no
        $A config set appendonly yes
        waitForBgrewriteaof $A
        foreach n [list $A $B] { $n debug set-active-expire 0 }
        set frames0 [mml_frames $A -2 {$A rpush mml:aofbase a b; $A pexpire mml:aofbase 1000}]
        mml_feed $addrB $frames0 {}
        set fb [mml_frames $B -1 {$B rpush mml:aofbase y}]
        assert_equal {a b y} [$B lrange mml:aofbase 0 -1]
        after 1100
        assert_equal 0 [$A exists mml:aofbase]
        assert_equal 0 [$B exists mml:aofbase]
        $A debug loadaof
        mml_feed $addrA $fb {}
        foreach n [list $A $B] { $n debug set-active-expire 1 }
        $A config set appendonly no
        assert_equal 0 [$A exists mml:aofbase]
    }

    test {MM lists: INFO has the list fields} {
        assert_morethan [status $A mm_list_keys] 0
        assert_equal 0 [status $A mm_list_fallbacks]
        assert_equal 0 [status $A mm_list_resyncs]
        assert_equal 0 [status $C mm_list_resyncs]
    }

    test {MM lists: an eviction of a list is no delete, also after an AOF load: an older push of another node comes in} {
        $A config set aof-use-rdb-preamble no
        $A config set appendonly yes
        waitForBgrewriteaof $A
        set frames0 [mml_frames $A -2 {$A rpush mml:evict a b}]
        mml_feed $addrB $frames0 {}
        set fb [mml_frames $B -1 {$B rpush mml:evict x}]
        $A config set maxmemory-policy allkeys-random
        $A config set maxmemory 1
        $A ping
        $A config set maxmemory 0
        $A config set maxmemory-policy noeviction
        assert_equal 0 [$A exists mml:evict]
        $A debug loadaof
        mml_feed $addrA $fb {}
        $A config set appendonly no
        assert_equal {x} [$A lrange mml:evict 0 -1]
    }

    test {MM lists: the list IDs and the state of a list changed by a node without list IDs stay after a restart from RDB} {
        set frames0 [mml_frames $A -2 {$A rpush mml:rdb a b c; $A lpop mml:rdb; $A rpush mml:rdb d; $A lpush mml:rdb e}]
        mml_feed $addrB $frames0 {}
        set fa [mml_frames $A -2 {$A lset mml:rdb 1 S; $A rpush mml:rdb w}]
        set fb [mml_frames $B -1 {$B rpop mml:rdb; $B lpush mml:rdb y; $B linsert mml:rdb after c z}]
        set t [expr {[clock microseconds] + 5000000}]
        set o0 5555555555555555555555555555555555555555
        set o1 6666666666666666666666666666666666666666
        mml_feed $addrA [list [list rreplay $o0 9 0 [expr {$t + 100}] rpush mml:native base] [list rreplay $o0 9 0 [expr {$t + 300}] lpush mml:native x]] {}
        set states [status $A mm_list_keys]
        $A config rewrite
        $A save
        restart_server -2 true false
        set A [srv -2 client]
        $A select 9
        assert_equal $states [status $A mm_list_keys]
        mml_feed $addrA $fb {}
        mml_feed $addrB $fa {}
        assert_equal [$B lrange mml:rdb 0 -1] [$A lrange mml:rdb 0 -1]
        assert_equal {y e S c z w} [$A lrange mml:rdb 0 -1]
        set repairs [status $A mvcc_sequence_repairs]
        mml_feed $addrA [list [list rreplay $o1 9 0 [expr {$t + 200}] del mml:native]] {}
        assert_equal [expr {$repairs + 1}] [status $A mvcc_sequence_repairs]
        assert_equal {x base} [$A lrange mml:native 0 -1]
        assert_equal 0 [status $A mm_list_resyncs]
    }
}
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
start_server {overrides {save {}}} {
    set R [srv -2 client]
    set A [srv -1 client]
    set B [srv 0 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B_host [srv 0 host]
    set B_port [srv 0 port]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
    }
    $A replicaof add $B_host $B_port
    $B replicaof add $A_host $A_port
    $R replicaof $A_host $A_port
    wait_for_condition 100 100 {
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up} && [status $R master_link_status] eq {up}
    } else {
        fail "the nodes did not connect"
    }

    proc mml_same {nodes keys} {
        foreach k $keys {
            set want [[lindex $nodes 0] lrange $k 0 -1]
            foreach n [lrange $nodes 1 end] {
                if {[$n lrange $k 0 -1] ne $want} {return 0}
            }
        }
        return 1
    }

    # Send cmds on node addresses at the same time (pipelines on deferring clients), then read all replies.
    proc mml_parallel {specs} {
        set clients {}
        foreach spec $specs {
            lassign $spec level cmds
            set c [valkey_deferring_client $level]
            foreach cmd $cmds { $c {*}$cmd }
            lappend clients [list $c [llength $cmds]]
        }
        foreach entry $clients {
            lassign $entry c n
            for {set i 0} {$i < $n} {incr i} { catch {$c read} }
            $c close
        }
    }

    proc mml_workload {tag n keys seed} {
        expr {srand($seed)}
        set cmds {}
        for {set i 0} {$i < $n} {incr i} {
            set k [lindex $keys [expr {int(rand() * [llength $keys])}]]
            set k2 [lindex $keys [expr {int(rand() * [llength $keys])}]]
            set r [expr {rand()}]
            if {$r < 0.3} {
                lappend cmds [list rpush $k "$tag$i" "$tag${i}b"]
            } elseif {$r < 0.45} {
                lappend cmds [list lpush $k "$tag$i"]
            } elseif {$r < 0.55} {
                lappend cmds [list lpop $k]
            } elseif {$r < 0.62} {
                lappend cmds [list rpop $k 2]
            } elseif {$r < 0.7} {
                lappend cmds [list lmove $k $k2 left right]
            } elseif {$r < 0.77} {
                lappend cmds [list lset $k 0 "$tag${i}s"]
            } elseif {$r < 0.83} {
                lappend cmds [list linsert $k after "$tag[expr {$i - 1}]" "$tag${i}i"]
            } elseif {$r < 0.88} {
                lappend cmds [list lrem $k 1 "$tag[expr {$i - 2}]"]
            } elseif {$r < 0.92} {
                lappend cmds [list ltrim $k 0 30]
            } elseif {$r < 0.94} {
                lappend cmds [list del $k]
            } else {
                lappend cmds [list lmpop 2 $k $k2 right count 2]
            }
        }
        return $cmds
    }

    set keys {mml:w:1 mml:w:2 mml:w:3}

    test {MM lists: a push at one end of a list with base IDs and IDs at the other end keeps the order on all nodes} {
        foreach {pusher end other} {B lpush rpush A rpush lpush} {
            $A del mml:bnd mml:bsrc
            $A rpush mml:bsrc {*}[lrepeat 10 s]
            $A copy mml:bsrc mml:bnd
            $A $other mml:bnd {*}[lrepeat 20 o]
            wait_for_condition 100 50 {
                [mml_same [list $A $B $R] {mml:bnd}] && [$B llen mml:bnd] == 30
            } else {
                fail "the list did not replicate"
            }
            [set $pusher] $end mml:bnd p1 p2 p3
            set want [$A lrange mml:bnd 0 -1]
            if {$end eq {lpush}} {
                assert_equal [concat {p3 p2 p1} [lrepeat 10 s] [lrepeat 20 o]] [[set $pusher] lrange mml:bnd 0 -1]
            } else {
                assert_equal [concat [lrepeat 20 o] [lrepeat 10 s] {p1 p2 p3}] [[set $pusher] lrange mml:bnd 0 -1]
            }
            wait_for_condition 100 50 {
                [mml_same [list $A $B $R] {mml:bnd}] && [$A llen mml:bnd] == 33
            } else {
                fail "the lists differ after $end on $pusher: A=[$A lrange mml:bnd 0 -1] B=[$B lrange mml:bnd 0 -1]"
            }
            [set $pusher] $end mml:bnd q
            wait_for_condition 100 50 {
                [mml_same [list $A $B $R] {mml:bnd}] && [$A llen mml:bnd] == 34
            } else {
                fail "the lists differ after a second $end on $pusher: A=[$A lrange mml:bnd 0 -1] B=[$B lrange mml:bnd 0 -1]"
            }
        }
        foreach n [list $A $B] { assert_equal 0 [status $n mm_list_resyncs] }
        $A del mml:bnd mml:bsrc
    }

    test {MM lists: concurrent pushes on two nodes keep all elements} {
        set ca {}
        set cb {}
        for {set i 0} {$i < 2000} {incr i} {
            lappend ca [list rpush mml:push "a$i"]
            lappend cb [list lpush mml:push "b$i"]
        }
        mml_parallel [list [list -1 $ca] [list 0 $cb]]
        wait_for_condition 100 100 {
            [$A llen mml:push] == 4000 && [mml_same [list $A $B $R] mml:push]
        } else {
            fail "pushes were lost: A=[$A llen mml:push] B=[$B llen mml:push]"
        }
    }

    test {MM lists: a concurrent random workload converges on both nodes and the replica} {
        for {set round 0} {$round < 3} {incr round} {
            mml_parallel [list [list -1 [mml_workload a 1500 $keys [expr {$round * 2 + 1}]]] [list 0 [mml_workload b 1500 $keys [expr {$round * 2 + 2}]]]]
            wait_for_condition 100 100 {
                [mml_same [list $A $B $R] $keys]
            } else {
                fail "round $round: the lists differ"
            }
        }
        assert_equal 0 [status $A mm_list_fallbacks]
        assert_equal 0 [status $B mm_list_fallbacks]
        foreach n [list $A $B $R] { assert_equal 0 [status $n mm_list_resyncs] }
    }

    test {MM lists: an expired list gets the same base clock on all nodes and the replica} {
        $A rpush mml:exp a b c
        $A pexpire mml:exp 200
        wait_for_condition 100 50 {
            [$A exists mml:exp] == 0 && [$B exists mml:exp] == 0 && [$R exists mml:exp] == 0
        } else {
            fail "the list did not expire"
        }
        mml_parallel [list [list -1 {{rpush mml:exp x} {lpop mml:exp}}] [list 0 {{rpush mml:exp y} {rpush mml:exp z}}]]
        $B rpush mml:exp w
        $A lpop mml:exp
        wait_for_condition 100 50 {
            [mml_same [list $A $B $R] mml:exp]
        } else {
            fail "the lists differ after the expire: A=[$A lrange mml:exp 0 -1] B=[$B lrange mml:exp 0 -1] R=[$R lrange mml:exp 0 -1]"
        }
        foreach n [list $A $B $R] { assert_equal 0 [status $n mm_list_resyncs] }
    }

    test {MM lists: the list IDs are the same after a restart from RDB, with links to a peer and a replica} {
        $A config rewrite
        $A save
        restart_server -1 true false
        set A [srv -1 client]
        catch {$A replicaof add $B_host $B_port}
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
        } else {
            fail "the links did not come back"
        }
        mml_parallel [list [list -1 [mml_workload c 800 $keys 21]] [list 0 [mml_workload d 800 $keys 22]]]
        wait_for_condition 100 100 {
            [mml_same [list $A $B $R] $keys]
        } else {
            fail "the lists differ after the reload"
        }
        assert_equal 0 [status $A mm_list_resyncs]
        assert_equal 0 [status $B mm_list_resyncs]
        assert_equal 0 [status $A mm_list_fallbacks]
    }

    foreach preamble {no yes} {
        test "MM lists: the list IDs are the same after an AOF load (aof-use-rdb-preamble $preamble)" {
            $A config set aof-use-rdb-preamble $preamble
            $A config set appendonly yes
            waitForBgrewriteaof $A
            mml_parallel [list [list -1 [mml_workload e 500 $keys 31]] [list 0 [mml_workload f 500 $keys 32]]]
            wait_for_condition 100 100 {
                [mml_same [list $A $B] $keys]
            } else {
                fail "the lists differ before the AOF load"
            }
            $A rpush mml:aofexp a b
            $A pexpire mml:aofexp 100
            wait_for_condition 100 50 {
                [$A exists mml:aofexp] == 0 && [$B exists mml:aofexp] == 0
            } else {
                fail "the list did not expire"
            }
            mml_parallel [list [list -1 {{rpush mml:aofexp x} {rpush mml:aofexp y}}] [list 0 {{lpush mml:aofexp z}}]]
            wait_for_condition 100 50 {
                [mml_same [list $A $B] mml:aofexp]
            } else {
                fail "the expired list differs before the AOF load"
            }
            $A debug loadaof
            wait_for_condition 100 100 {
                [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
            } else {
                fail "the links did not come back"
            }
            mml_parallel [list [list -1 [concat [mml_workload g 500 $keys 33] {{lpop mml:aofexp} {rpush mml:aofexp v}}]] [list 0 [concat [mml_workload h 500 $keys 34] {{rpop mml:aofexp} {lpush mml:aofexp w}}]]]
            wait_for_condition 100 100 {
                [mml_same [list $A $B $R] [concat $keys mml:aofexp]]
            } else {
                fail "the lists differ after the AOF load: A=[$A lrange mml:aofexp 0 -1] B=[$B lrange mml:aofexp 0 -1]"
            }
            $A del mml:aofexp
            assert_equal 0 [status $A mm_list_resyncs]
            assert_equal 0 [status $B mm_list_resyncs]
            $A config set appendonly no
        }
    }

    test {MM lists: a full sync with merge keeps the list writes of both sides} {
        $A del mml:m
        $A rpush mml:m a b c
        wait_for_condition 50 50 {
            [mml_same [list $A $B] mml:m]
        } else {
            fail "the base list did not replicate"
        }
        $A replicaof no one
        $B replicaof no one
        $A rpush mml:m a1
        $A lpop mml:m
        $B rpush mml:m b1
        $B rpop mml:m
        $B rpush mml:m b2
        $B debug change-repl-id
        $A replicaof add $B_host $B_port
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up}
        } else {
            fail "A did not sync from B"
        }
        $A debug change-repl-id
        $B replicaof add $A_host $A_port
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up} && [mml_same [list $A $B] mml:m]
        } else {
            fail "the merge differs: A=[$A lrange mml:m 0 -1] B=[$B lrange mml:m 0 -1]"
        }
        assert_equal {a1 b b2 c} [lsort [$A lrange mml:m 0 -1]]
        assert_equal {b c} [$A lrange mml:m 0 1]
        mml_parallel [list [list -1 [mml_workload i 500 $keys 41]] [list 0 [mml_workload j 500 $keys 42]]]
        wait_for_condition 100 100 {
            [mml_same [list $A $B] $keys]
        } else {
            fail "the lists differ after the merge"
        }
        assert_equal 0 [status $A mm_list_resyncs]
        assert_equal 0 [status $B mm_list_resyncs]
    }

    # mml:od: B deletes the list, then A (without the delete) pushes to its old list, so the key clock of A is newer than
    # the tombstone of B. mml:ld: A deletes the list, then B pushes to its old list. The clock order gives {c} for both.
    test {MM lists: a full sync with merge applies a delete of one side that is older than the newer list writes of the other side} {
        $A del mml:od mml:ld
        $A rpush mml:od a b
        $A rpush mml:ld a b
        wait_for_condition 50 50 {
            [mml_same [list $A $B] {mml:od mml:ld}] && [$B llen mml:od] == 2 && [$B llen mml:ld] == 2
        } else {
            fail "the base lists did not replicate"
        }
        $A replicaof no one
        $B replicaof no one
        $B del mml:od
        $A del mml:ld
        after 2
        $A rpush mml:od c
        $B rpush mml:ld c
        $B debug change-repl-id
        $A replicaof add $B_host $B_port
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [status $A mm_merge_in_progress] == 0
        } else {
            fail "A did not sync from B"
        }
        assert_equal {c} [$A lrange mml:od 0 -1]
        assert_equal {c} [$A lrange mml:ld 0 -1]
        $A debug change-repl-id
        $B replicaof add $A_host $A_port
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up} && [mml_same [list $A $B] {mml:od mml:ld}]
        } else {
            fail "the merge differs: A=[$A lrange mml:od 0 -1] [$A lrange mml:ld 0 -1] B=[$B lrange mml:od 0 -1] [$B lrange mml:ld 0 -1]"
        }
        assert_equal {c} [$B lrange mml:od 0 -1]
        assert_equal 0 [status $A mm_list_resyncs]
        assert_equal 0 [status $B mm_list_resyncs]
        $A del mml:od mml:ld
    }

    # mml:tv: B writes a string, then A (without the string) pushes a list. In the merge of B the newer list of A wins
    # the type conflict as a full key, and B takes the list state of A before the load adds the list value.
    test {MM lists: a list of the peer that wins a full sync with merge over a key of another type keeps the value hashes of its elements} {
        $A del mml:tv
        wait_for_condition 50 50 {
            [$B exists mml:tv] == 0
        } else {
            fail "the delete did not replicate"
        }
        $A replicaof no one
        $B replicaof no one
        $B set mml:tv s
        after 2
        $A rpush mml:tv x y z
        $A debug change-repl-id
        $B replicaof add $A_host $A_port
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up} && [status $B mm_merge_in_progress] == 0
        } else {
            fail "B did not sync from A"
        }
        assert_equal {x y z} [$B lrange mml:tv 0 -1]
        assert_equal OK [$B debug mm-digest-check]
        $B debug change-repl-id
        $A replicaof add $B_host $B_port
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up} && [mml_same [list $A $B] mml:tv]
        } else {
            fail "the merge differs: A=[$A lrange mml:tv 0 -1] B=[$B lrange mml:tv 0 -1]"
        }
        assert_equal OK [$A debug mm-digest-check]
        assert_equal OK [$B debug mm-digest-check]
        wait_for_condition 100 100 {
            [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "the digests differ: A=[status $A mm_digest] B=[status $B mm_digest]"
        }
        $A del mml:tv
    }

    test {MM lists: a merge of lists from before multi-master (no list IDs) converges, and list writes after it converge} {
        $A replicaof no one
        $B replicaof no one
        foreach n [list $A $B] { $n config set multi-master no }
        $A rpush mml:pre a1 a2
        $B rpush mml:pre b1 b2 b3
        $A rpush mml:pre2 x
        $B rpush mml:pre2 y
        foreach n [list $A $B] { $n config set multi-master yes }
        $B debug change-repl-id
        $A replicaof add $B_host $B_port
        wait_for_condition 100 100 {
            [status $A master_link_status] eq {up}
        } else {
            fail "A did not sync from B"
        }
        $A debug change-repl-id
        $B replicaof add $A_host $A_port
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up} && [mml_same [list $A $B $R] {mml:pre mml:pre2}]
        } else {
            fail "the lists differ after the merge: A=[$A lrange mml:pre 0 -1] B=[$B lrange mml:pre 0 -1]"
        }
        mml_parallel [list [list -1 {{rpush mml:pre na} {lpop mml:pre} {lpush mml:pre2 nx}}] [list 0 {{rpush mml:pre nb} {rpop mml:pre} {rpush mml:pre2 ny}}]]
        wait_for_condition 100 50 {
            [mml_same [list $A $B $R] {mml:pre mml:pre2}]
        } else {
            fail "the lists differ after writes: A=[$A lrange mml:pre 0 -1] B=[$B lrange mml:pre 0 -1]"
        }
        foreach n [list $A $B $R] { assert_equal 0 [status $n mm_list_resyncs] }
    }

    test {MM lists: the tombstone GC removes the list tombstones} {
        wait_for_condition 100 100 {
            [status $A mm_list_tombstones] == 0 && [status $B mm_list_tombstones] == 0
        } else {
            fail "list tombstones stay: A=[status $A mm_list_tombstones] B=[status $B mm_list_tombstones]"
        }
        assert_morethan [status $A mm_list_gc_removed] 0
    }

    proc mml_listop_usec {r} {
        if {[regexp {cmdstat_listop:calls=\d+,usec=(\d+)} [$r info commandstats] -> usec]} {return $usec}
        return 0
    }

    test {MM lists: a restart and a full sync with merge of a large list take linear time} {
        set n 2000000
        set batch [lrepeat 10000 v]
        $A del mml:big
        set c [valkey_deferring_client -1]
        for {set i 0} {$i < $n / 10000} {incr i} { $c rpush mml:big {*}$batch }
        for {set i 0} {$i < $n / 10000} {incr i} { $c read }
        $c close
        wait_for_condition 600 100 {
            [$B llen mml:big] == $n && [$R llen mml:big] == $n
        } else {
            fail "the large list did not replicate: B=[$B llen mml:big] R=[$R llen mml:big]"
        }
        $B config rewrite
        $B save
        set start [clock milliseconds]
        restart_server 0 true false 1 now
        set reload_ms [expr {[clock milliseconds] - $start}]
        set B [srv 0 client]
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up} && [status $A master_link_status] eq {up}
        } else {
            fail "the links did not come back after the restart"
        }
        assert_equal $n [$B llen mml:big]
        assert_equal 0 [status $B mm_list_resyncs]

        $A replicaof no one
        $B replicaof no one
        $A rpush mml:big a1
        $B rpush mml:big b1
        $A debug change-repl-id
        set usec [mml_listop_usec $B]
        set start [clock milliseconds]
        $B replicaof add $A_host $A_port
        wait_for_condition 600 50 {
            [status $B master_link_status] eq {up} && [$B llen mml:big] == $n + 2
        } else {
            fail "B did not merge the large list: [$B llen mml:big]"
        }
        set merge_ms [expr {[clock milliseconds] - $start}]
        set listop_ms [expr {([mml_listop_usec $B] - $usec) / 1000}]
        $A replicaof add $B_host $B_port
        wait_for_condition 600 50 {
            [status $A master_link_status] eq {up} && [$A llen mml:big] == $n + 2 && [$A debug digest-value mml:big] eq [$B debug digest-value mml:big]
        } else {
            fail "the large list differs after the merge"
        }
        assert_equal {a1 b1} [lsort [$A lrange mml:big -2 -1]]
        assert_equal 0 [status $B mm_list_resyncs]
        if {!$::valgrind} {
            assert_lessthan $reload_ms 4000
            assert_lessthan $merge_ms 6000
            assert_lessthan $listop_ms 200
        }
        $A del mml:big
    }

    test {MM lists: a node answers clients while it merges a large list} {
        set n 2000000
        set extra 600000
        set batch [lrepeat 10000 v]
        $A del mml:bigm
        set c [valkey_deferring_client -1]
        for {set i 0} {$i < $n / 10000} {incr i} { $c rpush mml:bigm {*}$batch }
        for {set i 0} {$i < $n / 10000} {incr i} { $c read }
        $c close
        wait_for_condition 600 100 {
            [$B llen mml:bigm] == $n && [$R llen mml:bigm] == $n
        } else {
            fail "the large list did not replicate: B=[$B llen mml:bigm] R=[$R llen mml:bigm]"
        }
        $A replicaof no one
        $B replicaof no one
        set c [valkey_deferring_client -1]
        for {set i 0} {$i < $extra / 10000} {incr i} { $c rpush mml:bigm {*}$batch }
        for {set i 0} {$i < $extra / 10000} {incr i} { $c read }
        $c close
        $B rpush mml:bigm b1
        $A debug change-repl-id
        $B replicaof add $A_host $A_port
        set seen 0
        set max_ms 0
        set done 0
        set deadline [expr {[clock milliseconds] + 120000}]
        while {[clock milliseconds] < $deadline} {
            set t [clock milliseconds]
            set info [$B info replication multimaster]
            set d [expr {[clock milliseconds] - $t}]
            if {$d > $max_ms} { set max_ms $d }
            if {[string match {*mm_merge_in_progress:1*} $info] && [string match {*mm_status:merging*} $info] && [string match {*mm_ready:1*} $info]} { set seen 1 }
            if {[string match {*master_link_status:up*} $info] && ![catch {$B llen mml:bigm} len] && $len == $n + $extra + 1} {
                set done 1
                break
            }
        }
        assert_equal 1 $done
        assert_equal 1 $seen
        if {!$::valgrind} { assert_lessthan $max_ms 500 }
        $A replicaof add $B_host $B_port
        wait_for_condition 600 50 {
            [status $A master_link_status] eq {up} && [$A llen mml:bigm] == $n + $extra + 1 && [$A debug digest-value mml:bigm] eq [$B debug digest-value mml:bigm]
        } else {
            fail "the large list differs after the merge"
        }
        assert_equal 0 [status $B mm_list_resyncs]
        $A del mml:bigm
    }

    proc mml_listop_calls {r} {
        if {[regexp {cmdstat_listop:calls=(\d+),} [$r info commandstats] -> calls]} {return $calls}
        return 0
    }

    test {MM lists: the delete of many elements with base IDs takes linear time, local and at a merge} {
        set n 400000
        set batch {}
        for {set i 0} {$i < 5000} {incr i} { lappend batch x y }
        $A del mml:del
        set c [valkey_deferring_client -1]
        for {set i 0} {$i < $n / 10000} {incr i} { $c rpush mml:del {*}$batch }
        for {set i 0} {$i < $n / 10000} {incr i} { $c read }
        $c close
        set payload [$A dump mml:del]
        $A del mml:del
        set ids [status $A mm_list_ids]
        $A restore mml:del 0 $payload
        assert_lessthan [expr {[status $A mm_list_ids] - $ids}] 1000
        wait_for_condition 600 100 {
            [$B llen mml:del] == $n && [$R llen mml:del] == $n
        } else {
            fail "the list did not replicate: B=[$B llen mml:del] R=[$R llen mml:del]"
        }
        $A replicaof no one
        $B replicaof no one
        set start [clock milliseconds]
        assert_equal [expr {$n / 2}] [$A lrem mml:del 0 x]
        set lrem_ms [expr {[clock milliseconds] - $start}]
        $B rpush mml:del b1
        $A debug change-repl-id
        set calls [mml_listop_calls $B]
        set start [clock milliseconds]
        $B replicaof add $A_host $A_port
        wait_for_condition 600 50 {
            [status $B master_link_status] eq {up} && ![catch {$B llen mml:del} len] && $len == $n / 2 + 1
        } else {
            fail "B did not merge the deletes: [$B llen mml:del]"
        }
        set merge_ms [expr {[clock milliseconds] - $start}]
        set calls [expr {[mml_listop_calls $B] - $calls}]
        $A replicaof add $B_host $B_port
        wait_for_condition 600 50 {
            [status $A master_link_status] eq {up} && [$A llen mml:del] == $n / 2 + 1 && [$A debug digest-value mml:del] eq [$B debug digest-value mml:del]
        } else {
            fail "the list differs after the merge"
        }
        assert_equal 0 [$B lrem mml:del 0 x]
        assert_equal 0 [status $B mm_list_resyncs]
        assert_lessthan $calls 150
        if {!$::valgrind} {
            assert_lessthan $lrem_ms 2000
            assert_lessthan $merge_ms 5000
        }
        $A del mml:del
    }

    test {MM lists: a merge of many inserts between elements with base IDs takes linear time} {
        set n 100000
        $A del mml:ins
        wait_for_condition 100 50 {
            [$B exists mml:ins] == 0
        } else {
            fail "the delete did not replicate"
        }
        $A replicaof no one
        $B replicaof no one
        # A merge that the test before left in the queue of B would answer the next commands with LOADING.
        wait_for_condition 200 50 {[status $B mm_repair_queue] == 0 && [status $B mm_merge_in_progress] == 0} else {fail "a merge of B waits"}
        set c [valkey_deferring_client 0]
        for {set i 0} {$i < $n / 10000} {incr i} { $c rpush mml:tmp {*}[lrepeat 10000 b] }
        for {set i 0} {$i < $n / 10000} {incr i} { $c read }
        $c close
        set payload [$B dump mml:tmp]
        $B del mml:tmp
        set ids [status $B mm_list_ids]
        $B restore mml:ins 0 $payload
        assert_lessthan [expr {[status $B mm_list_ids] - $ids}] 1000
        set c [valkey_deferring_client -1]
        for {set i 0} {$i < $n / 10000} {incr i} { $c rpush mml:ins {*}[lrepeat 10000 a] }
        for {set i 0} {$i < $n / 10000} {incr i} { $c read }
        $c close
        $A debug change-repl-id
        $B replicaof add $A_host $A_port
        wait_for_condition 600 50 {
            [status $B master_link_status] eq {up} && ![catch {$B llen mml:ins} len] && $len == 2 * $n
        } else {
            fail "B did not merge the inserts of A: [$B llen mml:ins]"
        }
        assert_equal {b a b a} [$B lrange mml:ins 0 3]
        assert_equal {b a} [$B lrange mml:ins -2 -1]
        assert_equal OK [$B debug mm-digest-check]
        $A replicaof add $B_host $B_port
        wait_for_condition 600 50 {
            [status $A master_link_status] eq {up} && [$A llen mml:ins] == 2 * $n && [$A debug digest-value mml:ins] eq [$B debug digest-value mml:ins]
        } else {
            fail "the list differs after the merge"
        }
        assert_equal 0 [status $B mm_list_resyncs]
        if {!$::valgrind} {
            assert_lessthan [status $B mm_merge_last_ms] 3000
        }
        $A del mml:ins
    }

    test {MM lists: a merge of sparse deletes takes linear time with small list nodes} {
        set n 600000
        set batch {}
        for {set i 0} {$i < 10000} {incr i} { lappend batch [expr {$i % 50 == 0 ? "x" : "y"}] }
        foreach r [list $A $B] { $r config set list-max-listpack-size 1 }
        $A del mml:del
        set c [valkey_deferring_client -1]
        for {set i 0} {$i < $n / 10000} {incr i} { $c rpush mml:del {*}$batch }
        for {set i 0} {$i < $n / 10000} {incr i} { $c read }
        $c close
        wait_for_condition 600 100 {
            [$B llen mml:del] == $n
        } else {
            fail "the list did not replicate: [$B llen mml:del]"
        }
        $A replicaof no one
        $B replicaof no one
        assert_equal [expr {$n / 50}] [$A lrem mml:del 0 x]
        $B rpush mml:del b1
        $A debug change-repl-id
        $B replicaof add $A_host $A_port
        wait_for_condition 600 50 {
            [status $B master_link_status] eq {up} && ![catch {$B llen mml:del} len] && $len == $n - $n / 50 + 1
        } else {
            fail "B did not merge the deletes: [$B llen mml:del]"
        }
        set merge_ms [status $B mm_merge_last_ms]
        $A replicaof add $B_host $B_port
        wait_for_condition 600 50 {
            [status $A master_link_status] eq {up} && [$A llen mml:del] == $n - $n / 50 + 1 && [$A debug digest-value mml:del] eq [$B debug digest-value mml:del]
        } else {
            fail "the list differs after the merge"
        }
        assert_equal 0 [$B lrem mml:del 0 x]
        assert_equal 0 [status $B mm_list_resyncs]
        foreach r [list $A $B] { $r config set list-max-listpack-size -2 }
        if {!$::valgrind} {
            assert_lessthan $merge_ms 350
        }
        $A del mml:del
    }

    test {MM lists: a trim at both ends of a long list takes the time of the removed elements on a peer} {
        set n 1000000
        $A del mml:trim
        set c [valkey_deferring_client -1]
        for {set i 0} {$i < $n / 10000} {incr i} { $c rpush mml:trim {*}[lrepeat 10000 v] }
        for {set i 0} {$i < $n / 10000} {incr i} { $c read }
        $c close
        wait_for_condition 600 100 {
            [$B llen mml:trim] == $n
        } else {
            fail "the list did not replicate: [$B llen mml:trim]"
        }
        set usec [mml_listop_usec $B]
        for {set i 0} {$i < 50} {incr i} { $A ltrim mml:trim 20 -21 }
        wait_for_condition 600 50 {
            [$B llen mml:trim] == $n - 2000
        } else {
            fail "the trims did not replicate: [$B llen mml:trim]"
        }
        set usec [expr {[mml_listop_usec $B] - $usec}]
        assert_equal [$A debug digest-value mml:trim] [$B debug digest-value mml:trim]
        if {!$::valgrind} {
            assert_lessthan $usec 50000
        }
        $A del mml:trim
    }

    test {MM lists: chunks made by a delete or an insert of many elements in one pass, then more chunks, keep the list on all nodes} {
        $A del mml:cs mml:ci mml:src
        set vals {}
        for {set i 0} {$i < 300} {incr i} { lappend vals [expr {$i % 10 == 5 ? "x" : "e$i"}] }
        $A rpush mml:src {*}$vals
        $A copy mml:src mml:cs
        $A copy mml:src mml:ci
        assert_equal 30 [$A lrem mml:cs 0 x]
        for {set i 0} {$i < 30} {incr i} { $A linsert mml:cs BEFORE e[expr {$i * 10 + 2}] d$i }
        $A lpush mml:ci {*}[lrepeat 20 p]
        for {set i 0} {$i < 30} {incr i} { $A linsert mml:ci BEFORE e[expr {$i * 10 + 2}] i$i }
        $A rpush mml:cs end
        $A rpush mml:ci end
        wait_for_condition 100 100 {
            [mml_same [list $A $B $R] {mml:cs mml:ci}]
        } else {
            fail "the lists differ: A=[$A llen mml:ci] B=[$B llen mml:ci] R=[$R llen mml:ci]"
        }
        assert_equal 301 [$A llen mml:cs]
        assert_equal 351 [$A llen mml:ci]
        foreach n [list $A $B] { assert_equal OK [$n debug mm-digest-check] }
        $A del mml:cs mml:ci mml:src
    }
}
}
}

# The digest state of origin id on node r (INFO multimaster mm_origin_N digest=).
proc mml_digest_state {r id} {
    foreach line [split [$r info multimaster] "\r\n"] {
        if {[regexp "^mm_origin_\[0-9\]+:id=$id,.*,digest=(\[a-z\]+)" $line -> state]} {return $state}
    }
    return {}
}

# The text of base ID i in a LISTOP (the base clock of the header).
proc mml_base_id {i} {
    return "[expr {(1 << 62) + $i * (1 << 20)}]:b"
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]
    set B_host [srv 0 host]
    set B_port [srv 0 port]
    foreach n [list $A $B] {
        $n config set active-replica yes
        $n config set multi-master yes
        $n config set replica-read-only no
        $n config set repl-diskless-sync-delay 0
        $n config set mm-divergence-confirm-time 2
        $n select 9
    }
    $A replicaof add $B_host $B_port
    $B replicaof add $A_host $A_port
    wait_for_condition 100 100 {
        [status $A master_link_status] eq {up} && [status $B master_link_status] eq {up}
    } else {
        fail "the mesh did not come up"
    }
    set idA [status $A mm_origin_id]
    set idB [status $B mm_origin_id]

    test {MM lists: the content digest of the lists is the same on two nodes after list writes of each kind} {
        set steps [list [list A rpush mml:src {*}[lrepeat 40 s]] {A copy mml:src mml:dg} {A lpop mml:dg 20} \
                       [list A rpush mml:dg {*}[lrepeat 30 r]] {A rpop mml:dg 20} [list B lpush mml:dg {*}[lrepeat 25 l]] \
                       {B linsert mml:dg before s i} {B lset mml:dg 3 v} {A ltrim mml:dg 2 -3} {B lrem mml:dg 5 l} \
                       {A lmove mml:dg mml:dg2 left right} [list B rpush mml:dg3 {*}[lrepeat 20 t]] {A del mml:src}]
        foreach step $steps {
            set r [set [lindex $step 0]]
            $r {*}[lrange $step 1 end]
            wait_for_condition 100 50 {
                [status $A mm_applied_digest] eq [status $B mm_applied_digest]
            } else {
                fail "the step did not replicate: $step"
            }
        }
        wait_for_condition 100 50 {
            [$A lrange mml:dg 0 -1] eq [$B lrange mml:dg 0 -1] && [$A lrange mml:dg3 0 -1] eq [$B lrange mml:dg3 0 -1] &&
            [$A lrange mml:dg2 0 -1] eq [$B lrange mml:dg2 0 -1] && [$B exists mml:src] == 0 &&
            [status $A mm_applied_digest] eq [status $B mm_applied_digest]
        } else {
            fail "the lists did not converge: A=[$A lrange mml:dg 0 -1] B=[$B lrange mml:dg 0 -1]"
        }
        assert_equal [status $A mm_digest] [status $B mm_digest]
        wait_for_condition 100 100 {
            [mml_digest_state $A $idB] eq {match} && [mml_digest_state $B $idA] eq {match}
        } else {
            fail "the digests do not match: A=[mml_digest_state $A $idB] B=[mml_digest_state $B $idA]"
        }
        foreach n [list $A $B] { assert_equal 0 [status $n mm_list_resyncs] }
        $A del mml:dg mml:dg2 mml:dg3
    }

    test {MM lists: the content digest of the lists is the same after RENAME, MOVE and SORT ... STORE and pops of their elements} {
        set steps [list [list A rpush mml:rs {*}[lrepeat 20 s]] {A rename mml:rs mml:rd} {A lpop mml:rd 3} \
                       [list B rpush mml:so c a b] {B sort mml:so alpha store mml:so} {B rpop mml:so} \
                       [list A rpush mml:mv2 m1 m2 m3] {A move mml:mv2 10}]
        foreach step $steps {
            set r [set [lindex $step 0]]
            $r {*}[lrange $step 1 end]
            wait_for_condition 100 50 {
                [status $A mm_applied_digest] eq [status $B mm_applied_digest]
            } else {
                fail "the step did not replicate: $step"
            }
        }
        $A select 10
        $A lpop mml:mv2
        $A select 9
        wait_for_condition 100 50 {
            [status $A mm_applied_digest] eq [status $B mm_applied_digest] &&
            [$A lrange mml:rd 0 -1] eq [$B lrange mml:rd 0 -1] && [$A lrange mml:so 0 -1] eq [$B lrange mml:so 0 -1]
        } else {
            fail "the lists did not converge"
        }
        assert_equal {a b} [$B lrange mml:so 0 -1]
        assert_equal 17 [$B llen mml:rd]
        $B select 10
        wait_for_condition 100 50 {[$B lrange mml:mv2 0 -1] eq {m2 m3}} else {fail "the MOVE target did not converge"}
        $B select 9
        assert_equal [status $A mm_digest] [status $B mm_digest]
        wait_for_condition 100 100 {
            [mml_digest_state $A $idB] eq {match} && [mml_digest_state $B $idA] eq {match}
        } else {
            fail "the digests do not match: A=[mml_digest_state $A $idB] B=[mml_digest_state $B $idA]"
        }
        $A del mml:rd mml:so
        $A select 10
        $A del mml:mv2
        $A select 9
    }

    test {MM lists: a LISTOP with a run of inserts between elements with base IDs keeps the chunk array of the list} {
        $A rpush mml:src {*}[lrepeat 30 b]
        set payload [$A dump mml:src]
        $A del mml:src
        wait_for_condition 100 50 {
            [$B exists mml:src] == 0 && [status $A mm_applied_digest] eq [status $B mm_applied_digest]
        } else {
            fail "the source list did not replicate"
        }
        set origin 3333333333333333333333333333333333333333
        set ts0 [clock microseconds]
        set ts1 [expr {$ts0 + 1000}]
        set ins {}
        for {set i 0} {$i < 20} {incr i} { lappend ins INS [expr {(1 << 62) + $i * (1 << 20) + 1}] n$i }
        foreach n [list $A $B] {$n config set multi-master-no-forward yes}
        foreach level {-1 0} {
            set peer [valkey_client $level]
            $peer select 9
            assert_equal OK [$peer replconf capa rreplay-peer]
            $peer rreplay $origin 9 1 $ts0 RESTORE mml:run 0 $payload
            $peer rreplay $origin 9 2 $ts1 LISTOP mml:run $ts1 $origin $ts0 $origin {*}$ins
            $peer close
        }
        foreach n [list $A $B] {$n config set multi-master-no-forward no}
        assert_equal 50 [$B llen mml:run]
        assert_equal {b n0 b n1} [$B lrange mml:run 0 3]
        foreach n [list $A $B] { assert_equal OK [$n debug mm-digest-check] }
        $A del mml:run
    }

    # 500 LSETs of a peer whose elements did not come yet are pending sets of the list on both nodes. The delete of the
    # list frees their table in the lazy free thread (UNLINK on A, the replicated UNLINK on B).
    test {MM lists: a delete of a list frees its large pending set table in the lazy free thread} {
        $A rpush mml:pset a
        wait_for_condition 100 50 {
            [$B llen mml:pset] == 1
        } else {
            fail "the list did not reach B"
        }
        set origin 6666666666666666666666666666666666666666
        set ts1 [clock microseconds]
        set ops {}
        for {set i 1} {$i <= 500} {incr i} { lappend ops SET $i [string repeat v 20]$i }
        foreach n [list $A $B] {$n config set multi-master-no-forward yes}
        foreach level {-1 0} {
            set peer [valkey_client $level]
            $peer select 9
            assert_equal OK [$peer replconf capa rreplay-peer]
            $peer rreplay $origin 9 1 $ts1 LISTOP mml:pset $ts1 $origin $ts1 $origin {*}$ops
            $peer close
        }
        foreach n [list $A $B] {$n config set multi-master-no-forward no}
        assert_equal {a} [$B lrange mml:pset 0 -1]
        foreach n [list $A $B] { assert_equal OK [$n debug mm-digest-check] }
        set fa [status $A mm_list_gc_lazy_frees]
        set fb [status $B mm_list_gc_lazy_frees]
        set la [status $A lazyfreed_objects]
        set lb [status $B lazyfreed_objects]
        $A unlink mml:pset
        wait_for_condition 100 50 {
            [$B exists mml:pset] == 0
        } else {
            fail "the delete did not reach B"
        }
        assert_equal [expr {$fa + 1}] [status $A mm_list_gc_lazy_frees]
        assert_equal [expr {$fb + 1}] [status $B mm_list_gc_lazy_frees]
        wait_for_condition 100 50 {
            [status $A lazyfreed_objects] >= $la + 500 && [status $B lazyfreed_objects] >= $lb + 500
        } else {
            fail "the lazy free thread did not free the pending sets"
        }
        foreach n [list $A $B] { assert_equal OK [$n debug mm-digest-check] }
    }

    # A frame that changes nothing in the data or the clocks is a stale frame (rreplay_stale_relayed) and still goes on:
    # a LISTOP whose operations are already known or older than the reset of the list, an MMEXPIRED whose delete is
    # older than the key or than its delete, and a write that loses a type conflict with an old DEL that is not newer
    # than the reset of the key. The frames go only to A; B gets them from A and counts the same stale frames.
    test {MM stale frames: a LISTOP, an MMEXPIRED and a lost type conflict that change nothing are stale frames and go on} {
        set o1 [string repeat 9 40]
        set o2 [string repeat 1 40]
        set ts0 [clock microseconds]
        set when [expr {$ts0 / 1000}]
        set t1 [expr {$ts0 + 1000}]
        set t2 [expr {$ts0 + 2000}]
        set t5 [expr {$ts0 + 500}]
        set frames [list \
            $o1 $t2 [list LISTOP mml:sx $t2 $o1 $ts0 $o1 INS 1 a] 0 \
            $o2 $t2 [list LISTOP mml:sx $t2 $o1 $ts0 $o1 INS 1 a] 1 \
            $o1 $t1 {DEL mml:sx} 0 \
            $o1 $t5 [list LISTOP mml:sx $t5 $o1 $ts0 $o1 INS 1 b] 1 \
            $o1 [expr {$ts0 + 3000}] {SET mml:se v} 0 \
            $o1 $ts0 [list MMEXPIRED mml:se $when] 1 \
            $o1 [expr {$ts0 + 4000}] {DEL mml:se} 0 \
            $o2 $ts0 [list MMEXPIRED mml:se $when] 1 \
            $o1 [expr {$ts0 + 3000}] {HSET mml:sh f v} 0 \
            $o1 $t1 {SADD mml:sh m} 0 \
            $o1 $t5 {SADD mml:sh m} 1 \
            $o1 [expr {$ts0 + 3000}] {SET mml:ss v} 0 \
            $o1 $t1 {HSET mml:ss f v} 1]
        set peer [valkey_client -1]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        set a0 [status $A rreplay_stale_relayed]
        set b0 [status $B rreplay_stale_relayed]
        set total 0
        set rid 100
        foreach {origin ts frame stale} $frames {
            set before [status $A rreplay_stale_relayed]
            $peer rreplay $origin 9 [incr rid] $ts {*}$frame
            if {[status $A rreplay_stale_relayed] != $before + $stale} {fail "frame $frame: stale count [status $A rreplay_stale_relayed], before $before"}
            incr total $stale
            wait_for_condition 100 50 {
                [status $B rreplay_stale_relayed] == $b0 + $total
            } else {
                fail "B did not get the frame $frame as A: stale [status $B rreplay_stale_relayed], expected [expr {$b0 + $total}]"
            }
        }
        $peer close
        assert_equal 6 [expr {[status $A rreplay_stale_relayed] - $a0}]
        foreach n [list $A $B] {
            assert_equal {a} [$n lrange mml:sx 0 -1]
            assert_equal 0 [$n exists mml:se]
            assert_equal {hash {f v}} [list [$n type mml:sh] [$n hgetall mml:sh]]
            assert_equal {v} [$n get mml:ss]
        }
        wait_for_condition 100 50 {
            [status $A mm_digest] eq [status $B mm_digest]
        } else {
            fail "the clocks differ after the stale frames"
        }
        $A del mml:sx mml:sh mml:ss
    }

    test {MM lists: a list with other elements on two nodes at the same progress is a divergence} {
        $A rpush mml:src a b c d e f
        set payload [$A dump mml:src]
        $A del mml:src
        wait_for_condition 100 50 {
            [$B exists mml:src] == 0 && [status $A mm_applied_digest] eq [status $B mm_applied_digest]
        } else {
            fail "the source list did not replicate"
        }
        set origin 4444444444444444444444444444444444444444
        set ts0 [clock microseconds]
        set ts1 [expr {$ts0 + 1000}]
        foreach n [list $A $B] {$n config set multi-master-no-forward yes}
        foreach {level gone} {-1 2 0 999} {
            set peer [valkey_client $level]
            $peer select 9
            assert_equal OK [$peer replconf capa rreplay-peer]
            $peer rreplay $origin 9 1 $ts0 RESTORE mml:div 0 $payload
            $peer rreplay $origin 9 2 $ts1 LISTOP mml:div $ts1 $origin $ts0 $origin DEL [mml_base_id 0] DEL [mml_base_id $gone]
            $peer close
        }
        foreach n [list $A $B] {$n config set multi-master-no-forward no}
        assert_equal {b d e f} [$A lrange mml:div 0 -1]
        assert_equal {b c d e f} [$B lrange mml:div 0 -1]
        wait_for_condition 100 100 {
            [mml_digest_state $A $idB] eq {diverged} && [mml_digest_state $B $idA] eq {diverged}
        } else {
            fail "no divergence: A=[mml_digest_state $A $idB] B=[mml_digest_state $B $idA]"
        }
        assert_equal [status $A mm_applied_digest] [status $B mm_applied_digest]
        assert_equal 1 [status $A mm_divergence_detected]
        assert_equal {b c d e f} [$B lrange mml:div 0 -1]
    }

    test {MM lists: the repair removes the elements with base IDs that the other node removed after its tombstones are gone} {
        foreach n [list $A $B] {$n config set mvcc-tombstone-max-age 1}
        wait_for_condition 100 100 {
            [status $A mm_list_tombstones] == 0 && [status $B mm_list_tombstones] == 0
        } else {
            fail "list tombstones stay: A=[status $A mm_list_tombstones] B=[status $B mm_list_tombstones]"
        }
        foreach n [list $A $B] {$n config set mm-divergence-repair yes}
        wait_for_condition 200 100 {
            [$A lrange mml:div 0 -1] eq {b d e f} && [$B lrange mml:div 0 -1] eq {b d e f} &&
            [status $A mm_digest] eq [status $B mm_digest] &&
            [mml_digest_state $A $idB] eq {match} && [mml_digest_state $B $idA] eq {match}
        } else {
            fail "the repair did not make the lists converge: A=[$A lrange mml:div 0 -1] B=[$B lrange mml:div 0 -1] digests [status $A mm_digest] [status $B mm_digest] applied [status $A mm_applied_digest] [status $B mm_applied_digest] states [mml_digest_state $A $idB] [mml_digest_state $B $idA] removed [status $A mm_list_merge_removed] [status $B mm_list_merge_removed] repairs [status $A mm_divergence_repairs] [status $B mm_divergence_repairs]"
        }
        assert_equal 1 [status $B mm_list_merge_removed]
        assert_equal 0 [status $A mm_list_merge_removed]
        verify_log_message 0 "*removed 1 list elements with base IDs that the peer does not have*" 0
        foreach n [list $A $B] {
            $n config set mm-divergence-repair no
            $n config set mvcc-tombstone-max-age 0
        }
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set A [srv -1 client]
    set A_host [srv -1 host]
    set A_port [srv -1 port]
    set B [srv 0 client]

    test {MM lists: a list from before multi-master with a state on one node only (a write that changed nothing) has the same digest} {
        foreach n [list $A $B] {
            $n rpush mml:old x y z
            $n config set active-replica yes
            $n config set multi-master yes
            $n config set replica-read-only no
            $n config set repl-diskless-sync-delay 0
        }
        assert_equal 0 [status $A mm_list_keys]
        $B replicaof add $A_host $A_port
        wait_for_condition 100 100 {
            [status $B master_link_status] eq {up} && [status $B mm_merge_in_progress] == 0
        } else {
            fail "B did not sync from A"
        }
        assert_equal 0 [$B lrem mml:old 0 missing]
        assert_equal 1 [status $B mm_list_keys]
        assert_equal 0 [status $A mm_list_keys]
        assert_equal {x y z} [$B lrange mml:old 0 -1]
        assert_equal [status $A mm_digest] [status $B mm_digest]
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes}} {
    test {MM lists: the content digest of the lists is the same after a restart from RDB, also after an old delete} {
        set r [srv 0 client]
        $r rpush mml:rs a b c
        $r copy mml:rs mml:rs2
        $r lpop mml:rs2
        set origin 5555555555555555555555555555555555555555
        set ts0 [clock microseconds]
        set peer [valkey_client]
        $peer select 9
        assert_equal OK [$peer replconf capa rreplay-peer]
        $peer rreplay $origin 9 1 $ts0 RESTORE mml:rst 0 [$r dump mml:rs]
        $peer rreplay $origin 9 2 [expr {$ts0 + 2000}] LISTOP mml:rst [expr {$ts0 + 2000}] $origin $ts0 $origin INS [expr {(1 << 62) + 100 * (1 << 20)}] n
        $peer rreplay $origin 9 3 [expr {$ts0 + 1000}] DEL mml:rst
        $peer close
        $r select 9
        assert_equal {n} [$r lrange mml:rst 0 -1]
        $r select 0
        set before [status $r mm_digest]
        $r config rewrite
        $r save
        restart_server 0 true false
        set r [srv 0 client]
        assert_equal {a b c} [$r lrange mml:rs 0 -1]
        assert_equal {b c} [$r lrange mml:rs2 0 -1]
        $r select 9
        assert_equal {n} [$r lrange mml:rst 0 -1]
        $r select 0
        assert_equal 3 [status $r mm_list_keys]
        assert_equal $before [status $r mm_digest]
    }
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
start_server {overrides {save {}}} {
    set P [srv -1 client]
    set Q [srv 0 client]
    $P config set active-replica yes
    $P config set multi-master yes
    $Q replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $Q master_link_status] eq {up}
    } else {
        fail "the replica did not connect"
    }

    test {MM lists: a plain replica keeps the list IDs of its primary when the primary has multi-master off and on again} {
        $P rpush mml:off:0 a
        $P rpush mml:off:2 p q r
        wait_for_condition 100 50 {
            [$Q lrange mml:off:0 0 -1] eq {a} && [$Q lrange mml:off:2 0 -1] eq {p q r}
        } else {
            fail "the list did not replicate"
        }
        set resyncs [status $Q mm_list_resyncs]
        $P config set multi-master no
        $P rpush mml:off:0 b
        $P rpush mml:off:1 x y
        $P config set multi-master yes
        $P rpush mml:off:0 c
        $P lpop mml:off:0
        $P lpop mml:off:1
        $P lrem mml:off:2 1 q
        wait_for_condition 100 50 {
            [$Q lrange mml:off:0 0 -1] eq {b c} && [$Q lrange mml:off:1 0 -1] eq {y} && [$Q lrange mml:off:2 0 -1] eq {p r}
        } else {
            fail "the lists differ: [$Q lrange mml:off:0 0 -1] [$Q lrange mml:off:1 0 -1] [$Q lrange mml:off:2 0 -1]"
        }
        assert_equal $resyncs [status $Q mm_list_resyncs]
        assert_equal 0 [status $P mm_list_resyncs]
    }
}}

proc mml_fill {r key n} {
    set batch [lrepeat 10000 v]
    $r del $key
    for {set i 0} {$i < $n / 10000} {incr i} { $r rpush $key {*}$batch }
}

start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes hz 100}} {
start_server {overrides {save {} hz 100}} {
    set P [srv -1 client]
    set Q [srv 0 client]
    $Q replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $Q master_link_status] eq {up}
    } else {
        fail "the replica did not connect"
    }

    test {MM lists: the GC removes 200000 tombstones of one list in steps on the node and on its plain replica} {
        $P debug mm-gc-pause 1
        mml_fill $P mml:gcbig 200000
        $P ltrim mml:gcbig 0 0
        wait_for_ofs_sync $P $Q
        assert_morethan_equal [status $P mm_list_tombstones] 199999
        assert_morethan_equal [status $Q mm_list_tombstones] 199999
        $P config set mvcc-tombstone-max-age 1
        after 1500
        $P debug mm-gc-pause 0
        wait_for_condition 200 50 {
            [status $P mm_list_tombstones] == 0 && [status $Q mm_list_tombstones] == 0
        } else {
            fail "list tombstones stay: P=[status $P mm_list_tombstones] Q=[status $Q mm_list_tombstones]"
        }
        assert_lessthan [status $P mm_list_gc_step_max] 100000
        assert_lessthan [status $Q mm_list_gc_step_max] 100000
        assert_morethan [status $P mm_list_gc_state_resumes] 0
        assert_morethan [status $Q mm_list_gc_state_resumes] 0
        assert_equal {v} [$Q lrange mml:gcbig 0 -1]
        wait_for_ofs_sync $P $Q
        assert_equal [$P debug digest] [$Q debug digest]
        assert_equal [status $P mm_digest] [status $Q mm_digest]
        $P config set mvcc-tombstone-max-age 86400
    }

    test {MM lists: the GC does not visit again the tombstones of a list state that are not older than the cutoff} {
        mml_fill $P mml:gcnew 50000
        $P ltrim mml:gcnew 0 0
        assert_morethan_equal [status $P mm_list_tombstones] 49999
        after 300
        set visited [status $P mm_list_gc_visited]
        after 500
        assert_equal $visited [status $P mm_list_gc_visited]
        assert_morethan_equal [status $P mm_list_tombstones] 49999
        $P del mml:gcnew mml:gcbig
    }
}
}

start_server {tags {"repl external:skip"} overrides {save {} appendonly yes appendfsync always active-replica yes multi-master yes replica-read-only no}} {
    set A [srv 0 client]
    set addrA [list [srv 0 host] [srv 0 port]]
    set ::mml_rid 0
    $A select 9

    proc mml_aof_same {r digest} {
        assert_equal OK [$r debug mm-digest-check]
        assert_equal $digest [status $r mm_digest]
        assert_equal 0 [status $r mm_list_resyncs]
    }

    test {MM lists: a list changed by a node without list IDs has the same list IDs and state after an AOF load, a restart and an AOF rewrite} {
        set t [expr {[clock microseconds] + 5000000}]
        set o0 5555555555555555555555555555555555555555
        set o1 6666666666666666666666666666666666666666
        $A rpush mml:aofnat2 a b
        $A rpush mml:aofnat3 a
        mml_feed $addrA [list [list rreplay $o0 9 0 [expr {$t + 100}] rpush mml:aofnat base] [list rreplay $o0 9 0 [expr {$t + 300}] lpush mml:aofnat x] \
            [list rreplay $o0 9 0 [expr {$t + 310}] rpush mml:aofnat2 c] [list rreplay $o0 9 0 [expr {$t + 320}] lpop mml:aofnat3]] {}
        assert_equal {x base} [$A lrange mml:aofnat 0 -1]
        assert_equal {a b c} [$A lrange mml:aofnat2 0 -1]
        assert_equal 0 [$A exists mml:aofnat3]
        set digest [status $A mm_digest]
        mml_aof_same $A $digest

        $A debug loadaof
        mml_aof_same $A $digest

        $A config rewrite
        restart_server 0 true false
        set A [srv 0 client]
        $A select 9
        mml_aof_same $A $digest

        $A bgrewriteaof
        waitForBgrewriteaof $A
        mml_feed $addrA [list [list rreplay $o0 9 0 [expr {$t + 400}] lpush mml:aofnat y] [list rreplay $o0 9 0 [expr {$t + 410}] rpush mml:aofnat2 d]] {}
        set digest [status $A mm_digest]
        mml_aof_same $A $digest
        $A debug loadaof
        mml_aof_same $A $digest
        restart_server 0 true false
        set A [srv 0 client]
        $A select 9
        mml_aof_same $A $digest

        set repairs [status $A mvcc_sequence_repairs]
        mml_feed $addrA [list [list rreplay $o1 9 0 [expr {$t + 200}] del mml:aofnat]] {}
        assert_equal [expr {$repairs + 1}] [status $A mvcc_sequence_repairs]
        assert_equal {y x base} [$A lrange mml:aofnat 0 -1]
        assert_equal {a b c d} [$A lrange mml:aofnat2 0 -1]
        assert_equal OK [$A debug mm-digest-check]
        assert_equal 0 [status $A mm_list_resyncs]
    }
}

# A plain replica of a multi-master node has the list states and the logs of partial writes of its primary. A full sync
# replaces them: with replica-lazy-flush the old tables go to the lazy free thread, without it they are freed at once.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {}}} {
    set P [srv -1 client]
    set R [srv 0 client]
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $R master_link_status] eq {up}
    } else {
        fail "the replica did not connect"
    }

    proc mml_replica_full_sync {P R} {
        set full [status $P sync_full]
        $P debug change-repl-id
        $P client kill type replica
        wait_for_condition 100 100 {
            [status $P sync_full] > $full && [status $R master_link_status] eq {up}
        } else {
            fail "no full sync of the replica"
        }
        wait_for_ofs_sync $P $R
    }

    proc mml_replica_same {P R} {
        assert_equal [$P debug digest] [$R debug digest]
        assert_equal [status $P mm_digest] [status $R mm_digest]
        assert_equal OK [$R debug mm-digest-check]
        foreach f {mm_list_keys mm_list_ids mm_list_tombstones mm_ops_keys mm_ops_entries mm_ops_gc_marks} {
            assert_equal [status $P $f] [status $R $f] $f
        }
    }

    test {MM lists: a full sync of a plain replica frees its old list states and logs of partial writes in the lazy free thread} {
        for {set i 0} {$i < 2000} {incr i} {
            $P rpush mml:rs$i a b c d
            $P lpop mml:rs$i
            $P incr mml:rc$i
            $P append mml:ra$i x
        }
        wait_for_ofs_sync $P $R
        assert_morethan_equal [status $R mm_list_keys] 2000
        assert_morethan_equal [status $R mm_list_tombstones] 2000
        assert_morethan_equal [status $R mm_ops_keys] 4000
        mml_replica_same $P $R
        foreach {flush lazy} {yes 1 no 0} {
            $R config set replica-lazy-flush $flush
            set lf [status $R mm_list_gc_lazy_frees]
            set of [status $R mm_ops_lazy_frees]
            set l [status $R lazyfreed_objects]
            mml_replica_full_sync $P $R
            assert_equal [expr {$lf + $lazy}] [status $R mm_list_gc_lazy_frees] "list lazy frees with replica-lazy-flush $flush"
            assert_equal [expr {$of + $lazy}] [status $R mm_ops_lazy_frees] "ops lazy frees with replica-lazy-flush $flush"
            if {$lazy} {
                wait_for_condition 100 50 {
                    [status $R lazyfreed_objects] >= $l + 10000
                } else {
                    fail "the lazy free thread did not free the old tables: [status $R lazyfreed_objects] $l"
                }
            }
            mml_replica_same $P $R
            $P lpush mml:rs1 e
            $P rpop mml:rs2
            $P incr mml:rc1
            $P append mml:ra1 y
            wait_for_ofs_sync $P $R
            mml_replica_same $P $R
        }
        $R config set replica-lazy-flush yes
    }
}
}

# A primary that turns multi-master off keeps its list states and logs of partial writes, and so do its plain replicas.
# FLUSHALL frees them: with ASYNC the old tables go to the lazy free thread, and the list terms leave the digest in one
# step; with SYNC they are freed at once.
start_server {tags {"repl external:skip"} overrides {save {} active-replica yes multi-master yes repl-diskless-sync-delay 0}} {
start_server {overrides {save {}}} {
    set P [srv -1 client]
    set R [srv 0 client]
    $R replicaof [srv -1 host] [srv -1 port]
    wait_for_condition 100 100 {
        [status $R master_link_status] eq {up}
    } else {
        fail "the replica did not connect"
    }

    test {MM lists: multi-master off keeps the list states and logs of partial writes, and FLUSHALL frees them in the lazy free thread} {
        foreach {flag lazy} {async 1 sync 0} {
            for {set i 0} {$i < 2000} {incr i} {
                $P rpush mml:off$i a b c d
                $P lpop mml:off$i
                $P incr mml:offc$i
                $P append mml:offa$i x
            }
            wait_for_ofs_sync $P $R
            assert_morethan_equal [status $P mm_list_keys] 2000
            assert_morethan_equal [status $P mm_list_tombstones] 2000
            assert_morethan_equal [status $P mm_ops_keys] 4000
            assert_morethan_equal [status $R mm_list_keys] 2000
            assert_equal OK [$P debug mm-digest-check]
            assert_equal OK [$R debug mm-digest-check]
            set fields {mm_list_keys mm_list_ids mm_list_tombstones mm_ops_keys mm_ops_entries}
            set states [lmap f $fields {status $P $f}]
            assert_equal $states [lmap f $fields {status $R $f}]
            $P config set multi-master no
            wait_for_ofs_sync $P $R
            foreach r [list $P $R] {
                assert_equal $states [lmap f $fields {status $r $f}]
                # Without multi-master the content check stops the check, after the key clock and list digest and the
                # list check passed.
                assert_error {*content tracking is off*} {$r debug mm-digest-check}
            }
            set plf [status $P mm_list_gc_lazy_frees]
            set pof [status $P mm_ops_lazy_frees]
            set rlf [status $R mm_list_gc_lazy_frees]
            set pl [status $P lazyfreed_objects]
            set rl [status $R lazyfreed_objects]
            $P flushall $flag
            wait_for_ofs_sync $P $R
            assert_equal [expr {$plf + $lazy}] [status $P mm_list_gc_lazy_frees] "primary list lazy frees with $flag"
            assert_equal [expr {$pof + $lazy}] [status $P mm_ops_lazy_frees] "primary ops lazy frees with $flag"
            assert_equal [expr {$rlf + $lazy}] [status $R mm_list_gc_lazy_frees] "replica list lazy frees with $flag"
            if {$lazy} {
                wait_for_condition 100 50 {
                    [status $P lazyfreed_objects] >= $pl + 6000 && [status $R lazyfreed_objects] >= $rl + 2000
                } else {
                    fail "the lazy free thread did not free the old tables: [status $P lazyfreed_objects] $pl [status $R lazyfreed_objects] $rl"
                }
            }
            foreach f $fields {
                assert_equal 0 [status $P $f] "primary $f"
                assert_equal 0 [status $R $f] "replica $f"
            }
            assert_error {*content tracking is off*} {$P debug mm-digest-check}
            assert_error {*content tracking is off*} {$R debug mm-digest-check}
            assert_equal [$P debug digest] [$R debug digest]
            $P lpush mml:off1 e
            $P incr mml:offc1
            wait_for_ofs_sync $P $R
            assert_error {*content tracking is off*} {$P debug mm-digest-check}
            assert_error {*content tracking is off*} {$R debug mm-digest-check}
            $P config set multi-master yes
            assert_equal OK [$P debug mm-digest-check]
            wait_for_condition 100 100 {
                [status $R master_link_status] eq {up}
            } else {
                fail "the replica did not connect again"
            }
            wait_for_ofs_sync $P $R
            assert_equal OK [$R debug mm-digest-check]
            assert_equal [status $P mm_digest] [status $R mm_digest]
        }
    }
}
}
