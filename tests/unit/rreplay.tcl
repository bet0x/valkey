start_server {tags {"rreplay"}} {
    test {RREPLAY command is registered} {
        set cmdinfo [r command info rreplay]
        assert {[llength $cmdinfo] == 1}
        set info [lindex $cmdinfo 0]
        assert_equal rreplay [lindex $info 0]
        assert_equal -5 [lindex $info 1]
    }

    test {RREPLAY is an unknown command for a client of a node without multi-master} {
        assert_error {ERR unknown command 'rreplay', with args beginning with: *} {
            r rreplay 0123456789abcdef0123456789abcdef01234567 0 1 set k v
        }
        assert_equal 0 [r exists k]
    }
}

start_server {tags {"rreplay"} overrides {active-replica yes multi-master yes}} {
    test {RREPLAY is rejected for normal clients of a multi-master node} {
        assert_error "*replication*peer-forward*" {
            r rreplay 0123456789abcdef0123456789abcdef01234567 0 1 set k v
        }
        assert_equal 0 [r exists k]
    }
}
