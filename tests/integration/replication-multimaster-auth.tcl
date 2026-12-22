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
            set outgoing [lsearch -inline -all [split [$n client list] "\n"] {*cmd=NULL*}]
            assert_equal 2 [llength $outgoing]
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
            $n acl setuser mmrepl on >mmreplpass -@all +psync +sync +replconf +ping +rreplay +mmpublish +replicaof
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
    }
}}}
