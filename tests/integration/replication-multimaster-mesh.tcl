proc mesh_info {n field} {
    getInfoProperty [$n info multimaster] $field
}

proc mesh_origin {n} {
    getInfoProperty [$n info multimaster] mm_origin_id
}

proc mesh_upstreams {nodes} {
    set counts {}
    foreach n $nodes {
        lappend counts [mesh_info $n configured_upstreams]
    }
    return $counts
}

proc mesh_ports {n} {
    set r [$n role]
    if {[llength [lindex $r 0]] > 1} {
        return [lsort -integer [lmap e $r {lindex $e 2}]]
    }
    if {[lindex $r 0] eq "master"} {
        return {}
    }
    return [list [lindex $r 2]]
}

proc mesh_wait {nodes upstreams {members ""}} {
    wait_for_condition 300 100 {
        [mesh_upstreams $nodes] eq $upstreams &&
        ($members eq "" || [lsort -unique [lmap n $nodes {mesh_info $n mm_auto_mesh_members}]] eq $members)
    } else {
        fail "mesh did not reach upstreams $upstreams members $members: [mesh_upstreams $nodes] [lmap n $nodes {mesh_info $n mm_auto_mesh_members}]"
    }
}

proc mesh_converged {writer readers key value} {
    $writer set $key $value
    wait_for_condition 100 100 {
        [lsort -unique [lmap n $readers {$n get $key}]] eq [list $value]
    } else {
        fail "write of $key did not reach all nodes: [lmap n $readers {$n get $key}]"
    }
}

start_server {tags {"repl external:skip"}} {
start_server {} {
start_server {} {
start_server {} {
    set A [srv -3 client]
    set A_port [srv -3 port]
    set B [srv -2 client]
    set B_port [srv -2 port]
    set C [srv -1 client]
    set C_port [srv -1 port]
    set D [srv 0 client]
    set D_port [srv 0 port]
    set host [srv 0 host]
    set all [list $A $B $C $D]

    foreach n $all {
        $n config set repl-diskless-sync-delay 0
        $n config set replica-read-only no
    }

    test {MULTIMASTER ADD and REMOVE need multi-master yes} {
        assert_error {ERR unknown command 'multimaster'*} {$A multimaster add $host $B_port}
        assert_error {ERR unknown command 'multimaster'*} {$A multimaster remove $host $B_port}
        assert_error {*wrong number of arguments for 'replicaof' command*} {$A replicaof add $host $B_port}
    }

    foreach n $all {
        $n config set active-replica yes
        $n config set multi-master yes
    }

    test {MULTIMASTER: arity, subcommands and help with multi-master yes} {
        assert_error {*wrong number of arguments*} {$A multimaster add $host}
        assert_error {*unknown subcommand*} {$A multimaster join $host $B_port}
        assert_match {*ADD <host> <port>*} [$A multimaster help]
    }

    test {MULTIMASTER ADD and REMOVE are the same as REPLICAOF ADD and REMOVE} {
        assert_equal OK [$A multimaster add $host $B_port]
        assert_equal OK [$A replicaof add $host $C_port]
        assert_equal 2 [mesh_info $A configured_upstreams]
        assert_error {*No such configured upstream*} {$A multimaster remove $host $D_port}
        assert_error {*Invalid master port*} {$A multimaster add $host 70000}
        assert_equal OK [$A multimaster remove $host $B_port]
        assert_equal OK [$A replicaof remove $host $C_port]
        assert_equal 0 [mesh_info $A configured_upstreams]
        assert_equal {0 0 0 0} [mesh_upstreams $all]
        assert_equal 0 [mesh_info $A mm_auto_mesh]
    }

    test {Without multi-master-auto-mesh, one ADD adds one upstream, also when the peer has it} {
        $A config set multi-master-auto-mesh yes
        $A multimaster add $host $B_port
        $C multimaster add $host $A_port
        wait_for_condition 100 100 {
            [mesh_info $A mm_auto_mesh_members] == 2
        } else {
            fail "A did not see B: [$A info multimaster]"
        }
        after 3000
        assert_equal {1 0 1 0} [mesh_upstreams $all]
        assert_equal 0 [mesh_info $B mm_auto_mesh_members]
        assert_equal 0 [mesh_info $C mm_auto_mesh_members]
        assert_equal 0 [count_log_message -3 "Error reply on multi-master peer link"]
        assert_equal 0 [count_log_message -3 "does not support REPLCONF mm-mesh"]
        assert_equal 0 [count_log_message -3 "Invalid +MMMESH reply"]
        $A multimaster remove $host $B_port
        $C multimaster remove $host $A_port
        assert_equal {0 0 0 0} [mesh_upstreams $all]
    }

    test {With multi-master-auto-mesh, 4 nodes make a full mesh with 3 ADD commands} {
        foreach n $all {
            $n config set multi-master-auto-mesh yes
        }
        $B multimaster add $host $A_port
        $C multimaster add $host $A_port
        $D multimaster add $host $B_port
        mesh_wait $all {3 3 3 3} 4
        foreach n $all {
            assert_equal 0 [mesh_info $n mm_auto_mesh_removed]
            assert_equal 1 [mesh_info $n mm_auto_mesh]
        }
        foreach n $all {
            mesh_converged $n $all mesh:k:[lsearch $all $n] v1
        }
    }

    test {MULTIMASTER REMOVE of a node on one node removes it on all nodes, and the node leaves} {
        $A multimaster remove $host $D_port
        mesh_wait $all {2 2 2 0} 3
        foreach n $all {
            assert_equal 1 [mesh_info $n mm_auto_mesh_removed]
        }
        wait_for_log_messages 0 {"*This node is removed from the multi-master mesh*"} 0 100 100
        $D set mesh:fromD 1
        $A set mesh:fromA 1
        mesh_converged $B [list $A $B $C] mesh:sync 1
        after 1000
        assert_equal {} [$A get mesh:fromD]
        assert_equal {} [$D get mesh:fromA]
    }

    test {A removed node joins again with MULTIMASTER ADD of the node on another node} {
        $A multimaster add $host $D_port
        mesh_wait $all {3 3 3 3} 4
        foreach n $all {
            assert_equal 0 [mesh_info $n mm_auto_mesh_removed]
        }
        mesh_converged $D $all mesh:back 1
    }

    test {A second address of a node is removed, the address of the node stays} {
        $A multimaster add localhost $B_port
        wait_for_log_messages -3 {"*remove upstream localhost:*second address of the node*"} 0 100 100
        mesh_wait $all {3 3 3 3} 4
        assert_equal [lsort -integer [list $B_port $C_port $D_port]] [mesh_ports $A]
    }

    test {A node that gets a new address keeps its place in the mesh} {
        set new_port [find_available_port [expr {$C_port + 100}] 1000]
        $C config set port $new_port
        set C [valkey_client_by_addr $host $new_port]
        $C select 9
        catch {$C client kill skipme yes}
        set others [list $A $B $D]
        wait_for_condition 300 100 {
            [lsearch [mesh_ports $A] $new_port] >= 0 && [lsearch [mesh_ports $A] $C_port] < 0 &&
            [lsearch [mesh_ports $B] $new_port] >= 0 && [lsearch [mesh_ports $B] $C_port] < 0 &&
            [lsearch [mesh_ports $D] $new_port] >= 0 && [lsearch [mesh_ports $D] $C_port] < 0
        } else {
            fail "the peers did not move to the new address of C: [mesh_ports $A] [mesh_ports $B] [mesh_ports $D]"
        }
        set C_port $new_port
        set all [list $A $B $C $D]
        mesh_wait $all {3 3 3 3} 4
        mesh_converged $C $all mesh:newc 1
    }

    test {A node removed while it is down, also on a node that never connected to it, stays out after its restart with a new origin ID} {
        set old_d [mesh_origin $D]
        $D config rewrite
        catch {exec kill -9 [srv 0 pid]}
        wait_for_condition 100 100 {
            [mesh_info $A active_upstream_runtime_links] == 2
        } else {
            fail "A did not see the link to D down"
        }
        $B config rewrite
        catch {exec kill -9 [srv -2 pid]}
        restart_server -2 true false
        set B [srv -2 client]
        wait_for_condition 100 100 {
            [mesh_info $B configured_upstreams] == 3 && [mesh_info $B active_upstream_runtime_links] == 2
        } else {
            fail "B did not load its upstreams: [$B info multimaster]"
        }
        $A multimaster remove $host $D_port
        mesh_wait [list $A $B $C] {2 2 2} 3
        set lines [count_log_lines 0]
        restart_server 0 true false
        set D [srv 0 client]
        assert_not_equal $old_d [mesh_origin $D]
        wait_for_log_messages 0 {"*This node is removed from the multi-master mesh*"} $lines 100 100
        after 3000
        assert_equal {2 2 2 0} [mesh_upstreams [list $A $B $C $D]]
        assert_equal 3 [mesh_info $A mm_auto_mesh_members]
    }

    test {A member that restarts with a new origin ID keeps its place, and the old ID is removed} {
        set old_b [mesh_origin $B]
        set removed [mesh_info $A mm_auto_mesh_removed]
        $B config rewrite
        catch {exec kill -9 [srv -2 pid]}
        restart_server -2 true false
        set B [srv -2 client]
        assert_not_equal $old_b [mesh_origin $B]
        mesh_wait [list $A $B $C] {2 2 2} 3
        wait_for_condition 100 100 {
            [mesh_info $A mm_auto_mesh_removed] == $removed + 1 &&
            [mesh_info $C mm_auto_mesh_removed] == $removed + 1
        } else {
            fail "the old origin ID of B is not removed: [$A info multimaster]"
        }
        assert_match "*origin=$old_b,*state=removed*" [$A info multimaster]
        assert_equal 0 [mesh_info $D configured_upstreams]
        mesh_converged $B [list $A $B $C] mesh:newb 1
    }

    test {REPLICAOF NO ONE with multi-master-auto-mesh: the other nodes remove the node} {
        $C replicaof no one
        mesh_wait [list $A $B $C] {1 1 0} 2
        after 2000
        assert_equal {1 1 0} [mesh_upstreams [list $A $B $C]]
    }

    test {A node at the address of a removed node joins with REPLICAOF <host> <port>} {
        $D replicaof $host $A_port
        mesh_wait [list $A $B $D] {2 2 2} 3
        assert_equal 0 [mesh_info $C configured_upstreams]
        mesh_converged $D [list $A $B $D] mesh:final 1
    }
}
}
}
}
