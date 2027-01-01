# Multi-master test helpers:
# - a network of TCP proxies for partition tests (all links between the nodes go through the proxies)
# - a clock skew shim (LD_PRELOAD) for servers with a wall clock that is ahead or behind
# - two clusters with multi-master between them (multi-master-peers)
# - a test peer link (REPLCONF capa rreplay-peer) that sends RREPLAY frames and reads their ACKs
# - a check that only the PING of the replication cron moved the replication offset of a paused node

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

# Start a proxy in front of the server at level (tests/helpers/mm_proxy.tcl).
# Return a dict: level, client, host, port, proxy_port, control_port, pid. Stop it with mm_net_stop.
proc mm_net_proxy {level} {
    set host [srv $level host]
    set port [srv $level port]
    set proxy_port [find_available_port $::baseport $::portcount]
    set control_port [find_available_port $::baseport $::portcount]
    set pid [exec [info nameofexecutable] tests/helpers/mm_proxy.tcl $proxy_port $host $port $control_port [pid] &]
    wait_for_condition 50 100 {
        ![catch {mm_net_control_port $control_port ping} reply] && $reply eq {PONG}
    } else {
        fail "the proxy of the server at level $level did not start"
    }
    return [dict create level $level client [srv $level client] host $host port $port \
                proxy_port $proxy_port control_port $control_port pid $pid]
}

# Put the network configs (a list of names and values) in the config file of a server, in place of the old ones. A CONFIG
# SET alone is lost at a restart: the node then connects from another address before a test can set it again, and no cut
# stops it. Without configs, only remove the old ones.
proc mm_net_config_file {file configs} {
    set fd [open $file r]
    set lines [split [string trimright [read $fd] "\n"] "\n"]
    close $fd
    set lines [lsearch -all -inline -not -regexp $lines {^(bind-source-addr|replica-announce-ip|replica-announce-port) }]
    foreach {name value} $configs {lappend lines "$name $value"}
    set fd [open $file w]
    puts $fd [join $lines "\n"]
    close $fd
}

# Put a proxy in front of each server at the levels (for example {-2 -1 0}) and send all links between them through the proxies:
# - node i connects from the source address 127.0.0.<i+2> (bind-source-addr), so that a proxy can cut the links of some nodes only
# - node i announces 127.0.0.1 and the port of its proxy (replica-announce-ip, replica-announce-port), so that a sync that a node asks for also goes through the proxy
# The configs are also in the config file, so a node that restarts stays behind the proxies and in its cuts.
# Return a list with one dict for each node: level, client, host, port, src, config_file, proxy_port, control_port, pid.
# Connect the nodes with the addresses of mm_net_addr. The test client connects to the servers directly.
proc mm_net_setup {levels} {
    set net {}
    set i 0
    foreach level $levels {
        set node [mm_net_proxy $level]
        set src 127.0.0.[expr {$i + 2}]
        set r [dict get $node client]
        set configs [list bind-source-addr $src replica-announce-ip 127.0.0.1 replica-announce-port [dict get $node proxy_port]]
        foreach {name value} $configs {$r config set $name $value}
        set file [srv $level config_file]
        mm_net_config_file $file $configs
        lappend net [dict replace $node src $src config_file $file]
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

# Fail if a link between node i and node j opens in the next ms milliseconds, or a link from an address that no node of the
# network has (a node that lost its source address, so that no cut stops it).
proc mm_net_assert_cut {net i j ms} {
    set known [lmap node $net {dict get $node src}]
    set end [expr {[clock milliseconds] + $ms}]
    while {[clock milliseconds] < $end} {
        foreach {to from} [list $i $j $j $i] {
            foreach entry [mm_net_control [lindex $net $to] conns] {
                lassign [split $entry =] ip n
                if {$ip eq [lindex $known $from] || $ip ni $known} {fail "a link from $ip to node $to is open during the cut"}
            }
        }
        after 20
    }
}

# Fail if a node has a replication link (its primary, a configured upstream or a replica) that does not go through a proxy of the network.
# A one-time sync of a merge has no port in INFO: wait for its end first.
proc mm_net_assert_via_proxy {net} {
    set proxy_ports {}
    foreach node $net { lappend proxy_ports [dict get $node proxy_port] }
    foreach node $net {
        wait_for_condition 100 100 {
            ![string match "*,port=0,state=*" [[dict get $node client] info replication]]
        } else {
            fail "a one-time sync from node [dict get $node level] does not end"
        }
        set info [[dict get $node client] info replication multimaster]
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
        catch {mm_net_config_file [dict get $node config_file] {}}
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

# Like mm_start_cluster_chain, but each node has the clock skew shim (start_server_with_clock_skew). A node reads the
# skew of its wall clock from "<skew_file>.<pid>" if that file exists (mm_skew_set "$skew_file.[srv -i pid]" ...),
# else from skew_file.
proc mm_start_cluster_chain_with_clock_skew {skew_file layouts links options code} {
    set shim [mm_skew_shim]
    if {$shim eq ""} { error "the clock skew shim is not available" }
    if {![file exists $skew_file]} { mm_skew_set $skew_file 0 }
    set saved [array get ::env]
    set ::env(LD_PRELOAD) $shim
    set ::env(SKEW_FILE) [file normalize $skew_file]
    set rc [catch {uplevel 1 [list mm_start_cluster_chain $layouts $links $options "mm_skew_restore_env [list $saved]\n$code"]} result opts]
    mm_skew_restore_env $saved
    return -options $opts $result
}

# Restore the environment of the test after a server with the clock skew shim started.
proc mm_skew_restore_env {saved} {
    foreach name {LD_PRELOAD SKEW_FILE FSYNC_DELAY_FILE} {
        if {[dict exists $saved $name]} {
            set ::env($name) [dict get $saved $name]
        } else {
            unset -nocomplain ::env($name)
        }
    }
}

# Return the path of the fsync delay shim (tests/helpers/fsync_delay.c), built one time for each test run, or an
# empty string if the shim cannot operate (as mm_skew_shim).
proc mm_fsync_shim {} {
    if {[info exists ::mm_fsync_shim_path]} { return $::mm_fsync_shim_path }
    set ::mm_fsync_shim_path ""
    if {$::valgrind} { return "" }
    if {![catch {exec grep -a -c -E {__(asan|msan|tsan)_init} $::VALKEY_SERVER_BIN}]} { return "" }
    set out [file normalize [tmpfile fsync_delay].so]
    if {[catch {exec cc -O2 -shared -fPIC -o $out tests/helpers/fsync_delay.c -ldl} err]} {
        puts "The fsync delay shim was not built: $err"
        return ""
    }
    set ::mm_fsync_shim_path $out
    return $out
}

# Write the delay (microseconds) of each fsync() and fdatasync() of the servers that use delay_file.
proc mm_fsync_delay_set {delay_file usec} {
    set fd [open $delay_file w]
    puts $fd $usec
    close $fd
}

# Like start_server, but each fsync() and fdatasync() of the server waits for the delay in delay_file
# (mm_fsync_delay_set). Only this server has the shim, as for start_server_with_clock_skew.
proc start_server_with_fsync_delay {delay_file options code} {
    set shim [mm_fsync_shim]
    if {$shim eq ""} { error "the fsync delay shim is not available" }
    if {![file exists $delay_file]} { mm_fsync_delay_set $delay_file 0 }
    set saved [array get ::env]
    set ::env(LD_PRELOAD) $shim
    set ::env(FSYNC_DELAY_FILE) [file normalize $delay_file]
    set rc [catch {uplevel 1 [list start_server $options "mm_skew_restore_env [list $saved]\n$code"]} result opts]
    mm_skew_restore_env $saved
    return -options $opts $result
}

# Return 1 if the n nodes of one cluster from server index first (R index) know each other, have the same slot map
# and the state ok.
proc mm_cluster_consistent {first n} {
    set base [R $first CLUSTER SLOTS]
    for {set i $first} {$i < $first + $n} {incr i} {
        if {[CI $i cluster_known_nodes] != $n} { return 0 }
        if {[CI $i cluster_state] ne "ok"} { return 0 }
        if {[R $i CLUSTER SLOTS] ne $base} { return 0 }
    }
    return 1
}

# Make one cluster of the servers first .. first+primaries+replicas-1 (R index): the primaries get the slots in equal
# ranges, and replica k replicates primary k mod primaries.
proc mm_cluster_setup_one {first primaries replicas} {
    set n [expr {$primaries + $replicas}]
    for {set i 0} {$i < $n} {incr i} {
        R [expr {$first + $i}] CLUSTER SET-CONFIG-EPOCH [expr {$i + 1}]
        R [expr {$first + $i}] CONFIG SET cluster-announce-human-nodename "R[expr {$first + $i}]"
    }
    for {set i 1} {$i < $n} {incr i} {
        R $first CLUSTER MEET 127.0.0.1 [srv -[expr {$first + $i}] port]
    }
    set avg [expr {double(16384) / $primaries}]
    set start 0
    for {set j 0} {$j < $primaries} {incr j} {
        set end [expr {int(ceil(($j + 1) * $avg) - 1)}]
        R [expr {$first + $j}] CLUSTER ADDSLOTSRANGE $start $end
        set start [expr {$end + 1}]
    }
    wait_for_condition 1000 50 {
        [mm_cluster_consistent $first $n]
    } else {
        fail "the cluster of server $first is not consistent"
    }
    for {set k 0} {$k < $replicas} {incr k} {
        set primary [expr {$first + $k % $primaries}]
        R [expr {$first + $primaries + $k}] CLUSTER REPLICATE [R $primary CLUSTER MYID]
    }
    for {set k 0} {$k < $replicas} {incr k} {
        set idx [expr {$first + $primaries + $k}]
        wait_for_condition 1000 50 {
            [s -$idx master_link_status] eq "up"
        } else {
            fail "replica $idx did not sync"
        }
    }
    wait_for_condition 1000 50 {
        [mm_cluster_consistent $first $n]
    } else {
        fail "the cluster of server $first is not consistent"
    }
}

# Remove the owner of slot in a cluster: the node owner gives the slot up, then each node of others (R indexes) removes it. A cluster
# message that the owner sent before would give the slot back to it in the view of a node that removed it already, and CLUSTER
# ADDSLOTS then fails. So each node first answers a PING: the owner wrote its older messages before that answer, and the other
# nodes read them before theirs (without IO threads).
proc mm_slot_remove_owner {owner others slot} {
    R $owner CLUSTER DELSLOTS $slot
    R $owner PING
    foreach i $others {
        R $i PING
        R $i CLUSTER DELSLOTS $slot
    }
}

# Return 1 if each primary of one cluster has a slot map of each peer cluster, and links to the owners of its slots.
proc mm_cluster_peers_ready {first primaries} {
    for {set i $first} {$i < $first + $primaries} {incr i} {
        set info [R $i INFO replication multimaster]
        set peers [regexp -all -line {^mm_cluster_peer\d+:} $info]
        if {$peers == 0 || [regexp -all -line {^mm_cluster_peer\d+:[^\r\n]*state=ok} $info] != $peers} { return 0 }
        if {[getInfoProperty $info active_upstream_runtime_links] < 1} { return 0 }
    }
    return 1
}

# Start two clusters with multi-master between them: cluster A on the servers 0 .. pa+ra-1 and cluster B on the servers
# pa+ra .. pa+ra+pb+rb-1 (R index). Each cluster has its primaries first, then its replicas. Each node has
# multi-master-peers with the first node of the other cluster. The code runs when all primaries have links to the
# other cluster. options must not have overrides. With connect 0 the clusters are not connected: use
# mm_two_clusters_connect.
proc mm_start_two_clusters {pa ra pb rb options code {connect 1}} {
    set na [expr {$pa + $ra}]
    set nb [expr {$pb + $rb}]
    set overrides [list cluster-enabled yes cluster-ping-interval 100 cluster-node-timeout 3000 \
                       active-replica yes multi-master yes repl-diskless-sync-delay 0]
    set options [concat [list overrides $overrides] $options]
    set setup [list mm_two_clusters_setup $pa $ra $pb $rb $connect]
    set old_singledb $::singledb
    set ::singledb 1
    start_multiple_servers [expr {$na + $nb}] $options [list test_fixture "two multi-master clusters" $setup {} $code]
    set ::singledb $old_singledb
}

# As mm_start_two_clusters, with more overrides for some nodes: node_overrides is a dict of R index to a list of
# overrides (for example a loadmodule on one node). options must not have overrides.
proc mm_start_two_clusters_nodes {pa ra pb rb node_overrides options code {connect 1}} {
    set n [expr {$pa + $ra + $pb + $rb}]
    set overrides [list cluster-enabled yes cluster-ping-interval 100 cluster-node-timeout 3000 \
                       active-replica yes multi-master yes repl-diskless-sync-delay 0]
    set code [list test_fixture "two multi-master clusters" [list mm_two_clusters_setup $pa $ra $pb $rb $connect] {} $code]
    for {set i 0} {$i < $n} {incr i} {
        set ov $overrides
        if {[dict exists $node_overrides $i]} { set ov [concat $ov [dict get $node_overrides $i]] }
        set code [list start_server [concat [list overrides $ov] $options] $code]
    }
    set old_singledb $::singledb
    set ::singledb 1
    uplevel 1 $code
    set ::singledb $old_singledb
}

proc mm_two_clusters_setup {pa ra pb rb connect} {
    mm_cluster_setup_one 0 $pa $ra
    mm_cluster_setup_one [expr {$pa + $ra}] $pb $rb
    if {$connect} { mm_two_clusters_connect $pa $ra $pb $rb }
}

# Set multi-master-peers on each node of the two clusters of mm_start_two_clusters, and wait for the links.
proc mm_two_clusters_connect {pa ra pb rb} {
    set na [expr {$pa + $ra}]
    set nb [expr {$pb + $rb}]
    for {set i 0} {$i < $na} {incr i} {
        R $i CONFIG SET multi-master-peers "127.0.0.1:[srv -$na port]"
    }
    for {set i $na} {$i < $na + $nb} {incr i} {
        R $i CONFIG SET multi-master-peers "127.0.0.1:[srv 0 port]"
    }
    wait_for_condition 200 50 {
        [mm_cluster_peers_ready 0 $pa] && [mm_cluster_peers_ready $na $pb]
    } else {
        fail "the primaries do not have links to the other cluster"
    }
}

# Start clusters with multi-master between each pair of them. layouts has a {primaries replicas} pair for each cluster.
# The servers of each cluster follow the servers of the cluster before it (R index), primaries first, then replicas.
# Each node has multi-master-peers with the first node of each other cluster. The code runs when all primaries have
# links to the other clusters. options must not have overrides.
proc mm_start_clusters {layouts options code} {
    set n 0
    foreach layout $layouts { incr n [expr {[lindex $layout 0] + [lindex $layout 1]}] }
    set overrides [list cluster-enabled yes cluster-ping-interval 100 cluster-node-timeout 3000 \
                       active-replica yes multi-master yes repl-diskless-sync-delay 0]
    set options [concat [list overrides $overrides] $options]
    set old_singledb $::singledb
    set ::singledb 1
    start_multiple_servers $n $options [list test_fixture "multi-master clusters" [list mm_clusters_setup $layouts] {} $code]
    set ::singledb $old_singledb
}

proc mm_clusters_setup {layouts} {
    set firsts {}
    set first 0
    foreach layout $layouts {
        lassign $layout p r
        mm_cluster_setup_one $first $p $r
        lappend firsts $first
        incr first [expr {$p + $r}]
    }
    set c 0
    foreach layout $layouts {
        set f [lindex $firsts $c]
        set seeds {}
        foreach o $firsts { if {$o != $f} { lappend seeds "127.0.0.1:[srv -$o port]" } }
        for {set i $f} {$i < $f + [lindex $layout 0] + [lindex $layout 1]} {incr i} {
            R $i CONFIG SET multi-master-peers [join $seeds " "]
        }
        incr c
    }
    wait_for_condition 200 50 {
        [mm_clusters_ready $layouts $firsts]
    } else {
        fail "the primaries do not have links to the other clusters"
    }
}

# Start clusters with multi-master only between the pairs of clusters in links (008 C14), for example a chain
# {{0 1} {1 2}}: cluster 1 relays between cluster 0 and cluster 2. layouts is as in mm_start_clusters. The code runs
# when the primaries of each linked cluster have links to the other clusters. options must not have overrides.
# The last layout can be {1 0 standalone}: a standalone node (no cluster mode) that is a peer cluster of one node
# (008 C13), on the last R index.
proc mm_start_cluster_chain {layouts links options code} {
    set n 0
    foreach layout $layouts { incr n [expr {[lindex $layout 0] + [lindex $layout 1]}] }
    set overrides [list cluster-enabled yes cluster-ping-interval 100 cluster-node-timeout 3000 \
                       active-replica yes multi-master yes repl-diskless-sync-delay 0]
    set standalone [concat [list overrides [list active-replica yes multi-master yes repl-diskless-sync-delay 0]] $options]
    set options [concat [list overrides $overrides] $options]
    set old_singledb $::singledb
    set ::singledb 1
    set fixture [list test_fixture "multi-master clusters in a chain" [list mm_cluster_chain_setup $layouts $links] {} $code]
    if {[mm_layout_standalone [lindex $layouts end]]} {
        start_server $standalone [list start_multiple_servers [expr {$n - 1}] $options $fixture]
    } else {
        start_multiple_servers $n $options $fixture
    }
    set ::singledb $old_singledb
}

proc mm_layout_standalone {layout} {
    return [expr {[lindex $layout 2] eq "standalone"}]
}

# The R index of the first node of each cluster of layouts.
proc mm_cluster_firsts {layouts} {
    set firsts {}
    set first 0
    foreach layout $layouts {
        lappend firsts $first
        incr first [expr {[lindex $layout 0] + [lindex $layout 1]}]
    }
    return $firsts
}

proc mm_cluster_chain_setup {layouts links} {
    foreach layout $layouts first [mm_cluster_firsts $layouts] {
        if {![mm_layout_standalone $layout]} { mm_cluster_setup_one $first [lindex $layout 0] [lindex $layout 1] }
    }
    mm_cluster_chain_connect $layouts $links
}

# Set multi-master-peers of each node of each cluster to the first nodes of the clusters that links connects to it,
# and wait for the links of the primaries.
proc mm_cluster_chain_connect {layouts links} {
    set firsts [mm_cluster_firsts $layouts]
    set c 0
    foreach layout $layouts {
        set seeds {}
        foreach pair $links {
            lassign $pair a b
            if {$a == $c} { lappend seeds "127.0.0.1:[srv -[lindex $firsts $b] port]" }
            if {$b == $c} { lappend seeds "127.0.0.1:[srv -[lindex $firsts $a] port]" }
        }
        set f [lindex $firsts $c]
        for {set i $f} {$i < $f + [lindex $layout 0] + [lindex $layout 1]} {incr i} {
            R $i CONFIG SET multi-master-peers [join $seeds " "]
        }
        incr c
    }
    wait_for_condition 200 50 {
        [mm_cluster_chain_ready $layouts $links]
    } else {
        fail "the primaries do not have links to the linked clusters"
    }
}

proc mm_cluster_chain_ready {layouts links} {
    set firsts [mm_cluster_firsts $layouts]
    set c 0
    foreach layout $layouts {
        set linked 0
        foreach pair $links { if {$c in $pair} { set linked 1 } }
        if {$linked && ![mm_cluster_peers_ready [lindex $firsts $c] [lindex $layout 0]]} { return 0 }
        incr c
    }
    return 1
}

proc mm_clusters_ready {layouts firsts} {
    set c 0
    foreach layout $layouts {
        if {![mm_cluster_peers_ready [lindex $firsts $c] [lindex $layout 0]]} { return 0 }
        incr c
    }
    return 1
}

# Start a standalone multi-master node and a cluster with multi-master between them (008 C13): the cluster on the
# servers 0 .. primaries+replicas-1 (R index, primaries first, replica k replicates primary k mod primaries), the
# standalone node on the server primaries+replicas. Each cluster node has multi-master-peers with the standalone node,
# the standalone node with R 0. The code runs when each primary has a link to the standalone node, and the standalone
# node has a link to each primary. options must not have overrides.
proc mm_start_cluster_standalone {primaries replicas options code} {
    set n [expr {$primaries + $replicas}]
    set overrides [list cluster-enabled yes cluster-ping-interval 100 cluster-node-timeout 3000 \
                       active-replica yes multi-master yes repl-diskless-sync-delay 0]
    set standalone [concat [list overrides [list active-replica yes multi-master yes repl-diskless-sync-delay 0]] $options]
    set options [concat [list overrides $overrides] $options]
    set setup [list mm_cluster_standalone_setup $primaries $replicas]
    set old_singledb $::singledb
    set ::singledb 1
    start_server $standalone [list start_multiple_servers $n $options [list test_fixture "a multi-master cluster and a standalone node" $setup {} $code]]
    set ::singledb $old_singledb
}

proc mm_cluster_standalone_setup {primaries replicas} {
    set n [expr {$primaries + $replicas}]
    mm_cluster_setup_one 0 $primaries $replicas
    for {set i 0} {$i < $n} {incr i} {
        R $i CONFIG SET multi-master-peers "127.0.0.1:[srv -$n port]"
    }
    R $n CONFIG SET multi-master-peers "127.0.0.1:[srv 0 port]"
    wait_for_condition 200 50 {
        [mm_cluster_peers_ready 0 $primaries] && [mm_cluster_peers_ready $n 1] && [s -$n active_upstream_runtime_links] == $primaries
    } else {
        fail "the primaries and the standalone node do not have links to each other"
    }
    wait_for_condition 200 50 {
        [mm_cluster_standalone_merged $primaries $n]
    } else {
        fail "the first contact merges between the cluster and the standalone node did not complete"
    }
}

# Return 1 if the first contact merges between the primaries R 0 .. primaries-1 and the node R sa completed. R sa is a
# standalone node, or the only primary of the other cluster.
proc mm_cluster_standalone_merged {primaries sa} {
    if {[s -$sa mm_cluster_synced_origins] < $primaries} { return 0 }
    for {set i 0} {$i <= $sa} {incr i} {
        if {$i >= $primaries && $i != $sa} continue
        if {$i != $sa && [s -$i mm_cluster_synced_origins] < 1} { return 0 }
        if {[s -$i mm_cluster_merge] ne "none" || [s -$i mm_repair_queue] != 0 || [s -$i mm_restart_repair] != 0} { return 0 }
    }
    return 1
}

# Return 1 if the cluster client gets value<i> for each key <prefix><i>, i < count.
proc mm_cluster_has_keys {cluster prefix value count} {
    for {set i 0} {$i < $count} {incr i} {
        if {[$cluster get "$prefix$i"] ne "$value$i"} { return 0 }
    }
    return 1
}

# Return a key name that starts with prefix and is in the slot.
proc mm_key_in_slot {prefix slot} {
    for {set i 0} {$i < 1000000} {incr i} {
        if {[::valkey_cluster::hash "$prefix$i"] == $slot} { return "$prefix$i" }
    }
    error "no key for slot $slot"
}

# Read the ACK of one RREPLAY frame on a test peer link (REPLCONF capa rreplay-peer) and fail if it is not rid, the
# replay id of the frame. reply is the first reply that the client read after the frame. With AOF and appendfsync
# everysec or no, the ACK of a frame waits until the frame is durable, and the node sends "+MMAPPLIED <count>" before
# the ACK. Flow control sends "+MMHOLD <ttl>:<hops> ..." on the peer links when a node of the mesh asks to hold the
# writes (a slow apply or fsync on a loaded host). A real peer reads these lines, so this proc reads them too and
# waits for the ACK. If a test peer reads such a line as the ACK, the replies of the link come one or more behind, and
# the test can continue before the node applied its frame. Return rid.
proc mm_peer_ack {peer rid reply} {
    while {[string match {MMAPPLIED *} $reply] || [string match {MMHOLD *} $reply]} {
        set reply [$peer read]
    }
    assert_equal $rid $reply
    return $reply
}

# Read the ACKs of the frames with the replay ids rids, in this order, on a deferring test peer link (mm_peer_ack).
proc mm_peer_acks {peer rids} {
    foreach rid $rids {
        mm_peer_ack $peer $rid [$peer read]
    }
}

# Send one RREPLAY frame (replay id rid, args: the clock and the payload) on a test peer link that is not deferring,
# and wait for its ACK (mm_peer_ack). Return rid.
proc mm_peer_rreplay {peer origin db rid args} {
    mm_peer_ack $peer $rid [$peer rreplay $origin $db $rid {*}$args]
}

# Return the master_N line of INFO multimaster of node r for the upstream host:port, or an empty string.
proc mm_upstream_line {r host port} {
    foreach line [split [$r info multimaster] "\r\n"] {
        if {[string match "master_*:host=$host,port=$port,*" $line]} {return $line}
    }
    return {}
}

# Return the value of field in the master_N line of node r for the upstream host:port, or an empty string.
proc mm_upstream_line_field {r host port field} {
    if {![regexp "$field=(\[^,\r\n\]+)" [mm_upstream_line $r $host $port] -> value]} {return {}}
    return $value
}

# Wait until the queue of the forward link of r to host:port dropped frames (the counter replay_pending_dropped goes
# above dropped, the value before the writes), then check that the link waits for a repair. The flag
# replay_fullsync_required is not a sure sign: while the upstream is up but refuses the link (requirepass, a killed
# client), the link connects again about each second, and the handshake sends the repair request and clears the flag
# (repair_pending takes its place). So the flag can be 1 only between two polls. The flag or repair_pending stays until
# the repair, so one INFO snapshot must show one of them.
proc mm_wait_lost_frames {r host port dropped} {
    wait_for_condition 50 100 {
        [mm_upstream_line_field $r $host $port replay_pending_dropped] > $dropped
    } else {
        fail "the queue to $host:$port did not drop frames: [mm_upstream_line $r $host $port]"
    }
    set line [mm_upstream_line $r $host $port]
    if {$line eq {}} {fail "no upstream line for $host:$port: [$r info multimaster]"}
    if {![string match "*,replay_fullsync_required=1,*" $line] && ![string match "*,repair_pending=1,*" $line]} {
        fail "the link to $host:$port does not wait for a repair: $line"
    }
}

# Assert that the replication offset of the node of client r grew from offset only by the PING of the replication cron
# (*1 $4 PING, 14 bytes). As in upstream, this PING also goes out during CLIENT PAUSE WRITE (it waits only in a manual
# failover): at most one PING for each repl-ping-replica-period in the time since start_ms (clock milliseconds, read
# before offset), plus one.
proc mm_assert_offset_only_pings {r offset start_ms} {
    set grown [expr {[status $r master_repl_offset] - $offset}]
    set period [lindex [$r config get repl-ping-replica-period] 1]
    set pings [expr {([clock milliseconds] - $start_ms) / ($period * 1000) + 1}]
    assert_equal 0 [expr {$grown % 14}] "the offset grew by $grown bytes, not a number of PINGs"
    assert_range $grown 0 [expr {14 * $pings}] "the offset grew by more than $pings PINGs"
}
