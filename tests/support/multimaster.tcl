# Multi-master test helpers:
# - a network of TCP proxies for partition tests (all links between the nodes go through the proxies)
# - a clock skew shim (LD_PRELOAD) for servers with a wall clock that is ahead or behind

# A server socket callback that only closes the link.
proc mm_net_close_link {chan addr port} {
    close $chan
}

# Return 1 if a link can start from the loopback addresses 127.0.0.2 and higher (Linux has all of 127.0.0.0/8).
proc mm_net_supported {} {
    if {[info exists ::mm_net_is_supported]} { return $::mm_net_is_supported }
    set ::mm_net_is_supported [expr {![catch {
        set listener [socket -server mm_net_close_link -myaddr 127.0.0.1 0]
        set port [lindex [fconfigure $listener -sockname] 2]
        set c [socket -myaddr 127.0.0.2 127.0.0.1 $port]
        close $c
        close $listener
    }]}]
    return $::mm_net_is_supported
}

# Send one command to the control port of a proxy and return the reply line.
proc mm_net_control_port {port line} {
    set c [socket 127.0.0.1 $port]
    fconfigure $c -translation lf -buffering line
    puts $c $line
    set reply [gets $c]
    close $c
    return $reply
}

# Send one command to the proxy of a node of the network.
proc mm_net_control {node line} {
    set reply [mm_net_control_port [dict get $node control_port] $line]
    if {[string match ERR* $reply]} { error "proxy command '$line': $reply" }
    return $reply
}

# Put a proxy in front of each server at the levels (for example {-2 -1 0}) and send all links between them through the proxies:
# - node i connects from the source address 127.0.0.<i+2> (bind-source-addr), so that a proxy can cut the links of some nodes only
# - node i announces 127.0.0.1 and the port of its proxy (replica-announce-ip, replica-announce-port), so that a sync that a node asks for also goes through the proxy
# Return a list with one dict for each node: level, client, host, port, src, proxy_port, control_port, pid.
# Connect the nodes with the addresses of mm_net_addr. The test client connects to the servers directly.
proc mm_net_setup {levels} {
    set net {}
    set i 0
    foreach level $levels {
        set host [srv $level host]
        set port [srv $level port]
        set proxy_port [find_available_port $::baseport $::portcount]
        set control_port [find_available_port $::baseport $::portcount]
        set pid [exec [info nameofexecutable] tests/helpers/mm_proxy.tcl $proxy_port $host $port $control_port [pid] &]
        wait_for_condition 50 100 {
            ![catch {mm_net_control_port $control_port ping} reply] && $reply eq {PONG}
        } else {
            fail "the proxy of node $i did not start"
        }
        set src 127.0.0.[expr {$i + 2}]
        set r [srv $level client]
        $r config set bind-source-addr $src
        $r config set replica-announce-ip 127.0.0.1
        $r config set replica-announce-port $proxy_port
        lappend net [dict create level $level client $r host $host port $port src $src \
                         proxy_port $proxy_port control_port $control_port pid $pid]
        incr i
    }
    return $net
}

# Return the address (host and port) of the proxy of node i, for REPLICAOF and REPLICAOF ADD.
proc mm_net_addr {net i} {
    return [list 127.0.0.1 [dict get [lindex $net $i] proxy_port]]
}

# Cut all links between the nodes of group_a and the nodes of group_b (lists of node indexes), in both directions.
# mode reject: the links close and a new link is refused at once. mode drop: the data stops, and the links stay open (a silent partition).
proc mm_net_cut {net group_a group_b {mode reject}} {
    foreach a $group_a {
        foreach b $group_b {
            set node_a [lindex $net $a]
            set node_b [lindex $net $b]
            mm_net_control $node_b "cut [dict get $node_a src] $mode"
            mm_net_control $node_a "cut [dict get $node_b src] $mode"
        }
    }
}

# Remove all cuts. The stopped links of a drop cut continue with the data in the buffers.
proc mm_net_heal {net} {
    foreach node $net {
        mm_net_control $node "heal *"
    }
}

# Return the number of open links through the proxy of node i that come from node j.
proc mm_net_links {net i j} {
    set src [dict get [lindex $net $j] src]
    foreach entry [mm_net_control [lindex $net $i] conns] {
        lassign [split $entry =] ip n
        if {$ip eq $src} { return $n }
    }
    return 0
}

# Fail if a node has a replication link (its primary, a configured upstream or a replica) that does not go through a proxy of the network.
proc mm_net_assert_via_proxy {net} {
    set proxy_ports {}
    foreach node $net { lappend proxy_ports [dict get $node proxy_port] }
    foreach node $net {
        set info [[dict get $node client] info replication]
        set ports {}
        if {[regexp {\r\nmaster_port:([0-9]+)} $info -> p]} { lappend ports $p }
        foreach {-> p} [regexp -all -inline {\r\nmaster_[0-9]+:host=[^,]*,port=([0-9]+)} $info] { lappend ports $p }
        foreach {-> p} [regexp -all -inline {\r\nslave[0-9]+:ip=[^,]*,port=([0-9]+)} $info] { lappend ports $p }
        foreach p $ports {
            if {$p ni $proxy_ports} {
                fail "a link of node [dict get $node level] does not go through a proxy (port $p): $info"
            }
        }
    }
}

# Stop the proxies and remove the network configs of the servers.
proc mm_net_stop {net} {
    foreach node $net {
        catch {exec kill [dict get $node pid]}
        set r [dict get $node client]
        catch {$r config set bind-source-addr ""}
        catch {$r config set replica-announce-ip ""}
        catch {$r config set replica-announce-port 0}
    }
}

# Return the path of the clock skew shim (tests/helpers/clock_skew.c), built one time for each test run.
# Return an empty string if the shim cannot operate: no C compiler, or a server with a sanitizer or under valgrind
# (they must be the first in LD_PRELOAD).
proc mm_skew_shim {} {
    if {[info exists ::mm_skew_shim_path]} { return $::mm_skew_shim_path }
    set ::mm_skew_shim_path ""
    if {$::valgrind} { return "" }
    if {![catch {exec grep -a -c -E {__(asan|msan|tsan)_init} $::VALKEY_SERVER_BIN}]} { return "" }
    set out [file normalize [tmpfile clock_skew].so]
    if {[catch {exec cc -O2 -shared -fPIC -o $out tests/helpers/clock_skew.c -ldl} err]} {
        puts "The clock skew shim was not built: $err"
        return ""
    }
    set ::mm_skew_shim_path $out
    return $out
}

# Write the skew (microseconds, + is ahead) of the servers that use skew_file. The shim reads the file again
# at most every 50 ms, so the call waits until all servers use the new value.
proc mm_skew_set {skew_file usec} {
    set fd [open $skew_file w]
    puts $fd $usec
    close $fd
    after 120
}

# Like start_server, but the server reads the skew of its wall clock from skew_file (mm_skew_set). Only this
# server has the shim: the environment of the test is restored after the server started.
# A restart of the server with restart_server does not keep the shim.
proc start_server_with_clock_skew {skew_file options code} {
    set shim [mm_skew_shim]
    if {$shim eq ""} { error "the clock skew shim is not available" }
    if {![file exists $skew_file]} { mm_skew_set $skew_file 0 }
    set saved [array get ::env]
    set ::env(LD_PRELOAD) $shim
    set ::env(SKEW_FILE) [file normalize $skew_file]
    set rc [catch {uplevel 1 [list start_server $options "mm_skew_restore_env [list $saved]\n$code"]} result opts]
    mm_skew_restore_env $saved
    return -options $opts $result
}

# Restore the environment of the test after a server with the clock skew shim started.
proc mm_skew_restore_env {saved} {
    foreach name {LD_PRELOAD SKEW_FILE} {
        if {[dict exists $saved $name]} {
            set ::env($name) [dict get $saved $name]
        } else {
            unset -nocomplain ::env($name)
        }
    }
}
