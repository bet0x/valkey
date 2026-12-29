# A fake primary for a multi-master node: it serves the primary link and the peer forward link of the node at the same
# time. PING gets +PONG, PSYNC gets a full sync with the contents of PAYLOAD_FILE as the RDB, and each other command +OK.
#
# Usage: tclsh fake_mm_primary.tcl PORT PAYLOAD_FILE

lassign $argv port payload_file
set fd [open $payload_file rb]
set payload [read $fd]
close $fd

proc accept {sock host port} {
    fconfigure $sock -translation binary -blocking 1 -buffering full
    fileevent $sock readable [list serve $sock]
}

proc serve {sock} {
    if {[catch {serve_command $sock}] || [eof $sock]} { catch {close $sock} }
}

proc serve_command {sock} {
    while {[gets $sock line] >= 0} {
        set args [split [string trim $line]]
        if {[string index $line 0] eq "*"} {
            set args {}
            for {set i [string range [string trim $line] 1 end]} {$i > 0} {incr i -1} {
                gets $sock len
                lappend args [read $sock [string range [string trim $len] 1 end]]
                read $sock 2
            }
        }
        switch [string toupper [lindex $args 0]] {
            PING { puts -nonewline $sock "+PONG\r\n" }
            PSYNC {
                puts -nonewline $sock "+FULLRESYNC [string repeat 0 40] 0\r\n"
                puts -nonewline $sock "\$[string length $::payload]\r\n$::payload"
            }
            default { puts -nonewline $sock "+OK\r\n" }
        }
        flush $sock
        if {[chan pending input $sock] == 0} return
    }
}

socket -server accept $port
after 60000 set done timeout
vwait done
