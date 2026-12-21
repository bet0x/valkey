# Modules on multi-master nodes (tests/modules/mm_module.c):
# - a write command of a module without keys (module state, for example FT.CREATE of valkey-search) goes to the peers
# - the load of a full sync with merge has VALKEYMODULE_CTX_FLAGS_MERGE_LOADING, a load of the own RDB does not

set mm_mod_module [file normalize tests/modules/mm_module.so]
set mm_mod_overrides [list save {} active-replica yes multi-master yes replica-read-only no repl-diskless-sync-delay 0 \
                          loadmodule $mm_mod_module]

start_server [list tags {"repl modules external:skip"} overrides $mm_mod_overrides] {
start_server [list overrides $mm_mod_overrides] {
    set nodeA [srv -1 client]
    set nodeB [srv 0 client]
    set nodeA_port [srv -1 port]
    set host [srv 0 host]

    test {MM modules: the full sync with merge of a new upstream has the MERGE_LOADING flag, a load of the own RDB not} {
        $nodeA set mm:mod:a 1
        $nodeB mmmod.reset
        $nodeB replicaof add $host $nodeA_port
        wait_for_condition 100 100 {
            [status $nodeB master_link_status] eq {up} && [$nodeB get mm:mod:a] eq {1}
        } else {
            fail "nodeB did not sync from nodeA"
        }
        assert_equal {repl_start:1 ended:1} [$nodeB mmmod.loads]
        $nodeB mmmod.reset
        $nodeB debug reload
        assert_equal {rdb_start:0 ended:0} [$nodeB mmmod.loads]
    }

    test {MM modules: a write command of a module without keys goes to the peers} {
        $nodeB replicaof add $host $nodeA_port
        $nodeA replicaof add $host [srv 0 port]
        wait_for_condition 100 100 {
            [status $nodeA master_link_status] eq {up} && [status $nodeB master_link_status] eq {up}
        } else {
            fail "the nodes did not connect"
        }
        assert_equal OK [$nodeA mmmod.set fromA]
        wait_for_condition 100 50 {
            [$nodeB mmmod.get] eq {fromA}
        } else {
            fail "the keyless module write of nodeA did not reach nodeB: [$nodeB mmmod.get]"
        }
        assert_equal OK [$nodeB mmmod.set fromB]
        wait_for_condition 100 50 {
            [$nodeA mmmod.get] eq {fromB}
        } else {
            fail "the keyless module write of nodeB did not reach nodeA: [$nodeA mmmod.get]"
        }
    }
}
}
