# A TCP proxy in front of one server, for multi-master partition tests and tests with a long round trip.
# Each node connects to the other nodes with its own source address (bind-source-addr), so the proxy knows the node
# of each connection and can cut the links of some nodes only.
#
# Usage: tclsh mm_proxy.tcl LISTEN_PORT TARGET_HOST TARGET_PORT CONTROL_PORT PARENT_PID
#
# Commands on the control port (one line each, the reply is one line):
#   cut <source-ip|*> reject   close the links of the source and close each new link at once (a refused connection)
#   cut <source-ip|*> drop     stop the data of the links of the source, also of new links (a silent partition)
#   heal <source-ip|*>         remove the cut of the source (* removes all cuts): the stopped links continue with the data that waits in the buffers
#   delay <ms>                 send the data of all links, in both directions, ms after it came (0: at once); the order of the data stays
#   conns                      the number of open links for each source: "<ip>=<n> ..."
#   ping                       PONG
# The proxy stops when the parent process stops.

set listen_port [lindex $argv 0]
set target_host [lindex $argv 1]
set target_port [lindex $argv 2]
set control_port [lindex $argv 3]
set parent_pid [lindex $argv 4]

set cuts [dict create]
set links [dict create]
set next_link 0
set delay_ms 0
set due [dict create]

# Return the cut mode for a source address: reject, drop or an empty string.
proc cut_mode {ip} {
    global cuts
    if {[dict exists $cuts $ip]} { return [dict get $cuts $ip] }
    if {[dict exists $cuts *]} { return [dict get $cuts *] }
    return ""
}

# Start or stop the data in both directions of a link.
proc link_flow {id on} {
    global links
    lassign [dict get $links $id] client server ip
    if {$on} {
        fileevent $client readable [list pump $id $client $server]
        fileevent $server readable [list pump $id $server $client]
    } else {
        fileevent $client readable {}
        fileevent $server readable {}
    }
}

# Close both sides of a link.
proc link_close {id} {
    global links due
    if {![dict exists $links $id]} return
    lassign [dict get $links $id] client server ip
    catch {close $client}
    catch {close $server}
    dict unset links $id
    foreach to [list $client $server] { dict unset due $to }
}

# Run script on the link to the channel to after the delay, and not before the scripts that came before for that channel.
proc link_later {to script} {
    global delay_ms due
    set now [clock milliseconds]
    set at [expr {$now + $delay_ms}]
    if {[dict exists $due $to] && [dict get $due $to] > $at} { set at [dict get $due $to] }
    dict set due $to $at
    if {$at <= $now} {
        uplevel #0 $script
    } else {
        after [expr {$at - $now}] $script
    }
}

# Send data to one side of a link, if the link is open.
proc link_send {id to data} {
    global links
    if {![dict exists $links $id]} return
    if {[catch {puts -nonewline $to $data; flush $to}]} { link_close $id }
}

# Copy the data that is ready on one side to the other side.
proc pump {id from to} {
    if {[catch {set data [read $from]}] || [eof $from]} {
        fileevent $from readable {}
        if {[info exists data] && $data ne ""} { link_later $to [list link_send $id $to $data] }
        link_later $to [list link_close $id]
        return
    }
    if {$data eq ""} return
    link_later $to [list link_send $id $to $data]
}

# Accept a link from a node: connect to the target, unless the source is cut with reject.
proc accept {client ip port} {
    global target_host target_port links next_link
    set mode [cut_mode $ip]
    if {$mode eq "reject"} {
        close $client
        return
    }
    if {[catch {socket $target_host $target_port} server]} {
        close $client
        return
    }
    foreach c [list $client $server] {
        fconfigure $c -translation binary -blocking 0 -buffering none
    }
    set id [incr next_link]
    dict set links $id [list $client $server $ip]
    if {$mode ne "drop"} { link_flow $id 1 }
}

# Apply a cut or a heal to the open links of a source.
proc apply_cut {ip mode} {
    global links cuts
    if {$mode eq "" && $ip eq "*"} {
        set cuts [dict create]
    } elseif {$mode eq ""} {
        dict unset cuts $ip
    } else {
        dict set cuts $ip $mode
    }
    dict for {id link} $links {
        set src [lindex $link 2]
        if {$ip ne "*" && $src ne $ip} continue
        set now [cut_mode $src]
        if {$now eq "reject"} {
            link_close $id
        } else {
            link_flow $id [expr {$now eq ""}]
        }
    }
}

# Run one command of the control port.
proc control_command {line} {
    global links
    set argv [split [string trim $line]]
    switch -- [lindex $argv 0] {
        ping { return PONG }
        cut {
            lassign $argv _ ip mode
            if {$mode ni {reject drop}} { return "ERR mode" }
            apply_cut $ip $mode
            return OK
        }
        heal {
            apply_cut [lindex $argv 1] ""
            return OK
        }
        delay {
            set ms [lindex $argv 1]
            if {![string is integer -strict $ms] || $ms < 0} { return "ERR delay" }
            set ::delay_ms $ms
            return OK
        }
        conns {
            set counts [dict create]
            dict for {id link} $links { dict incr counts [lindex $link 2] }
            set out {}
            dict for {ip n} $counts { lappend out "$ip=$n" }
            return [join $out " "]
        }
        default { return "ERR command" }
    }
}

# Read the commands of a control client.
proc control_read {chan} {
    if {[gets $chan line] < 0} {
        if {[eof $chan]} { close $chan }
        return
    }
    puts $chan [control_command $line]
    flush $chan
}

# Accept a control client.
proc control_accept {chan ip port} {
    fconfigure $chan -translation lf -blocking 0 -buffering line
    fileevent $chan readable [list control_read $chan]
}

# Stop the proxy when the test process stops.
proc watch_parent {} {
    global parent_pid
    if {[catch {exec kill -0 $parent_pid}]} { exit 0 }
    after 1000 watch_parent
}

socket -server accept -myaddr 127.0.0.1 $listen_port
socket -server control_accept -myaddr 127.0.0.1 $control_port
watch_parent
vwait forever
