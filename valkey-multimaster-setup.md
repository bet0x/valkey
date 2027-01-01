# Valkey Multi-Master Setup

This document explains how to configure, run and operate Multi-Master replication with Valkey.

## Contents

- [1) Scope](#1-scope)
- [2) Build is required](#2-build-is-required)
- [3) Local topology (3 masters + optional read replicas)](#3-local-topology-3-masters--optional-read-replicas)
- [4) Minimal configs](#4-minimal-configs)
   - [Master A (`/tmp/valkey-mm/a/valkey.conf`)](#master-a-tmpvalkey-mmavalkeyconf)
   - [Master B (`/tmp/valkey-mm/b/valkey.conf`)](#master-b-tmpvalkey-mmbvalkeyconf)
   - [Master C (`/tmp/valkey-mm/c/valkey.conf`)](#master-c-tmpvalkey-mmcvalkeyconf)
   - [Replica A1 (`/tmp/valkey-mm/r1/valkey.conf`)](#replica-a1-tmpvalkey-mmr1valkeyconf)
   - [Replica B1 (`/tmp/valkey-mm/r2/valkey.conf`)](#replica-b1-tmpvalkey-mmr2valkeyconf)
   - [Replica C1 (`/tmp/valkey-mm/r3/valkey.conf`)](#replica-c1-tmpvalkey-mmr3valkeyconf)
- [5) Start nodes](#5-start-nodes)
- [6) Wire replication](#6-wire-replication)
- [7) Quick checks](#7-quick-checks)
- [8) Useful ops](#8-useful-ops)
   - [Load an RDB of a node in isolation](#load-an-rdb-of-a-node-in-isolation)
   - [Memory of a node with maxmemory](#memory-of-a-node-with-maxmemory)
   - [The convergence check with evictions](#the-convergence-check-with-evictions)
   - [Old origin IDs](#old-origin-ids)
   - [Multi-master off and on again](#multi-master-off-and-on-again)
- [9) Notes](#9-notes)
- [10) Multi-master between clusters (cluster mode)](#10-multi-master-between-clusters-cluster-mode)
   - [10.1) A standalone node and a cluster](#101-a-standalone-node-and-a-cluster)
   - [10.2) A chain of clusters (relay)](#102-a-chain-of-clusters-relay)
   - [10.3) Replicas that accept writes (writer replicas)](#103-replicas-that-accept-writes-writer-replicas)
- [11) Topologies and combinations](#11-topologies-and-combinations)
- [12) Which workloads fit](#12-which-workloads-fit)
   - [Options for a workload that does not fit](#options-for-a-workload-that-does-not-fit)

## 1) Scope

Section 9 gives the rules of operation and the limits. Read it before you use multi-master in production.
[Section 12](#12-which-workloads-fit) tells which workloads fit and which do not. Read it before you select multi-master.

The behavior that this branch implements includes:
1. Multi-master replication with RW peers (`active-replica yes` + `multi-master yes`).
2. `RREPLAY` frames with a hybrid logical clock. Each frame has the origin node and a sequence number. Each node keeps
   the progress of each origin. Thus a node applies a frame one time only, also after a relay through other nodes.
3. Last-writer-wins (LWW) conflict handling for each key. LWW also applies to each element of a hash, set, sorted set or
   path hash (a path and field pair). A client delete of full paths (`PHDEL key path`, `PHPATHDEL`) deletes only the
   fields that the node has. A concurrent new field of the path on another node stays. FLUSHDB and FLUSHALL also use
   LWW.
   For sets, `mm-set-conflict add-wins` keeps a member that one node adds while another node removes it (note 35 of
   section 9).
4. A queue of frames without ACK for each upstream. The node sends the queued frames again after a link outage.
5. A full sync between two nodes merges the data with LWW. It does not remove the local data. The merge processes the
   events of the clients each 10 ms, between keys and between its steps. The merge also serves the client commands (no
   LOADING). LWW makes this safe.

   The node takes the clock of the peer RDB before the key clocks of the peer RDB. Thus a client write during the merge
   is newer than each value of the peer, and the write wins. A read gets the old or the merged value of each key.

   A command waits (no error) until the end of the merge in one case. In that case, the merge has work for its key that
   a write can undo or that a read can see half done. These keys are:
   - The key that the merge changes now.
   - A key with a log of partial writes.
   - For a write only: a local hash, set, sorted set, list or stream that the merge did not decide yet. During the load
     of the key clocks of the peer, this is each local one. After the load, this is each key with a peer clock that
     waits for the steps after the load. These steps are element merges, type conflicts and the tombstones of the peer.

   The load decides each key of the peer RDB at once. Thus the steps after the load only have the peer clocks of keys
   without a value in the peer RDB.

   These commands also wait:
   - Commands that can use keys that are not in their arguments (scripts, functions, module commands without key specs,
     `SORT`, `MOVE`, `COPY`).
   - Writes without keys (`FLUSHALL`).
   - Writes before the node knows the clock of the peer RDB. This also applies with a peer that does not send
     `mvcc-ops-sent`. With that peer, the writes wait until the first key.

   A damaged RDB of a peer (truncated, a wrong checksum, a value that is not valid) fails the merge. The node does not
   stop and keeps its data. The next full sync from that peer waits 5 seconds. A module that does not declare
   `VALKEYMODULE_OPTIONS_HANDLE_IO_ERRORS` stops the server when it reads a damaged value. A node with a data type of such
   a module does more checks:
   - It receives each RDB to disk, also with `repl-diskless-load`. The log has "Skipping diskless-load".
   - It reads the file one more time in a background thread and checks its length and its checksum before the merge. The
     node serves its clients during this time (0.4 s for 1 GB in one test).
   - It checks the format of each value of the module before the module reads it. This also finds a truncated value in
     an RDB with a correct checksum or without a checksum.

   Set `rdbchecksum yes` (the default) on all nodes. With `no` on this node or on the peer, only the format check
   remains. Limit: a value can have a correct format and a correct (or no) checksum, but fewer or other items than the
   module reads. Only the module knows this, so the node still stops. Use the same module version on all nodes, and
   modules that declare the option.

   The node serves a module command with complete key specs by its keys, as a native command. Complete key specs have no
   `incomplete` or `variable_flags` key spec. First, last and step keys are complete. The node serves a module command
   with the `getkeys-api` flag by the keys of its getkeys callback. That command waits if the callback gives no key.

   Such a command can let a module open a key that is not in the key specs, or call a command. A keyspace notification
   of a served command can do the same. If the merge holds that key or command, the module cannot wait in the middle of
   the command. `mm_merge_module_held_keys` counts it, and the log has a warning one time for each merge. The key specs
   of a module command must name each key that it uses (as for ACL and cluster mode).

   Admin commands, and the commands that upstream Valkey refuses during a load in the background, still get LOADING. A
   served write goes to the AOF, the replicas and the peers at once. Above `maxmemory`, the merge evicts keys
   between its steps, and a write gets OOM only if no key can go (for example with `noeviction`). Clients blocked on a key (`BLPOP`) continue after the merge.

   `INFO multimaster` shows:
   - `mm_status:merging` and `mm_ready:1`.
   - `mm_merge_served_commands`: client commands that ran during merges.
   - `mm_merge_held_commands`: commands that waited for the end of a merge.
   - `mm_merge_held_max_ms`: the longest wait of held commands. The latency event is `mm-merge-hold`, with
     `latency-monitor-threshold`.
   - `mm_merge_fast_keys`: keys of the peer RDB without local state that the merge took without the compare of the two
     sides. With few local keys at the start of the merge, the merge does not search the local tables for these keys.

   With few local keys (outside cluster mode), the node takes the key clocks of the peer RDB as a whole at the first
   key. A load without merge does the same. The node merges one by one only these keys:
   - The local keys.
   - The keys that clients write during the merge.
   - The keys with element clocks, a list state or a log of partial writes.

   `mm_merge_bulk_loads` counts such merges. `mm_merge_bulk_keys` counts the keys that the node added without a merge of
   their own. `DEBUG MM-MERGE-PER-KEY 1` disables this (a test switch).

   A hash, set or sorted set without local state takes the element clocks of the peer without a copy
   (`mm_merge_elems_moved`). This occurs when the key clock after the merge is the peer key clock. A merge decodes each
   element entry of the peer RDB one time (`mm_merge_elems_decoded`). At the end of a merge, the lazy free thread frees
   a table of more than 64 keys on hold (`mm_merge_hold_lazy_frees`). A disk-based merge does not flush the received RDB
   file to the disk. The node removes the file after the merge.
6. A convergence check. The nodes compare digests of their LWW clocks and of the content of lists, hashes, sets, sorted
   sets, streams and path hashes. The configs are `mm-divergence-confirm-time` and `mm-divergence-repair`. A key or a
   hash field with a TTL is not in the content digest, because each node expires it at its own time. The digest does not
   have the values of strings or of list elements. `DEBUG MM-DIGEST-CHECK` (with `enable-debug-command`) computes the
   digest again from the data. It compares the result with the kept digest. During a full sync merge, it replies with
   the error "a merge is in progress".

   With `mm-divergence-repair yes` (the default), a divergence starts a merge of the full data of the other node in the
   two directions. This merge has all keys, with no filter by covers. The newer clock of each key wins. Thus a node that
   lacks the key clocks of some keys gets them. With `no`, the node only reports the divergence. A later
   `CONFIG SET mm-divergence-repair yes` starts the repair at the next check.
   With `no`, a value that was on hold (`mm_partial_held`) can also stay different after its hold ends: INFO multimaster
   shows `mm_status:diverged` and `mm_diverged_origins`, and `CONFIG SET mm-divergence-repair yes` on all nodes corrects it.

   Each direction is a merge session (also without cluster mode). The node keeps its primary, its primary link and its
   position in the stream of its primary. The log shows "A merge session from peer ... for the repair of a divergence
   starts. The primary of this node stays." For the direction from the primary, the repair uses one of these syncs:
   - A session from the primary.
   - The full sync from the primary that runs at that time, if the node sent its `PSYNC` after the ask. That sync has no
     data covers, so its RDB has all keys.

   A full sync from the primary that started before the ask can omit the keys of the divergence. In that case, the
   repair waits for the end of that sync and then runs its session. The log shows "The repair of a divergence with ...
   waits for the end of the full sync from it that runs now: that sync started before the ask ...".

   If a transfer fails, the session starts again. The node does not change its primary and does no full sync from it.
   Only two cases give a full sync with merge with a primary switch (`mm_session_fallbacks`):
   - A peer that refuses merge sessions (an older version).
   - Three failed sessions in a row.

   The two directions run one after the other, also between two peer clusters. The node that asks waits until the other
   node did its sync from it. The wait uses the busy flag of the other node, for at most 120 s. If that flag does not
   come, the wait is 5 s. Thus the merge of one node does not stop the transfer of the other direction. A merge with
   changes closes the replica connections of its node, and with them the session that it serves.

   Before a queued repair sync starts (or starts again after a failed transfer), the node checks the digests again. If
   the digests are equal again, the sync does not run (log "Repair sync from ... removed", `mm_repair_dropped_equal`).
   This occurs when the first direction made the nodes equal.

   If the digests are still different when that repair ends (a lost ask or a stopped sync), the node asks again after
   `mm-divergence-confirm-time` seconds. The wait is two times longer after each new round (at most 64 times).
   `mm_divergence_repairs` counts each ask.

   Each node removes old tombstones in its own order. Thus a difference is a divergence only when both conditions are
   true:
   - The GC of both nodes has no work (`mvcc_gc_busy:0`).
   - Both GCs removed the same tombstones.

   Each node removes a tombstone at its own GC cutoff. Thus the nodes send their cutoff and the clock of the newest
   removed tombstone (`REPLCONF mm-gc`, `gc_settled=` on `mm_origin_N`). The GC scans the clock tables on each `hz`
   tick, in a time limit (5% of the tick). Thus a full scan of a large table takes seconds.

   The nodes compare two digests on each peer link (once a second):
   - The full digest (`mm_digest`) at the same progress: both nodes processed the same frames. While the nodes write,
     their progress is almost never the same. Thus this check works only when the mesh has no writes.
   - The epoch digest (`REPLCONF mm-epoch`), also while all nodes write. Each second of the MVCC clock is the boundary
     of an epoch. A node closes an epoch when it has all frames of the mesh with an older clock. This is its cover of
     each member of a stable mesh. Then the node computes the digest of its data at that cut. The epoch digest has no
     tombstone. It also has no key with a write in the last second before the boundary (a frame of that second can come
     late).

     A key with a TTL is in the epoch digest with its value and its absolute TTL, up to its expire clock. An expire is a
     delete with that clock on all nodes. Thus the time of the expire on each node does not change the digest. A hash
     field with a TTL is not in the epoch digest.

     Two nodes compare the digests of the same epoch and the same mesh (LSDB digest). Equal data gives equal digests at
     once. A node confirms a divergence when the compared epochs stay different for `mm-divergence-confirm-time`
     seconds. This is about `mm-divergence-confirm-time` + 3 seconds after the divergence starts (13 seconds with the
     default). The verdict ends 1 to 3 seconds after the data of the two nodes is equal again.
   - A node is busy (`mm_convergence_busy:1`) in two cases:
     - While it merges (a full sync with merge).
     - While a repair sync waits in its queue (the merges of a restart repair and of a divergence repair, a sync for
       lost frames).

     A busy node sends a busy flag in `REPLCONF mm-epoch` (bit 0 of `<flags>`). No check confirms a divergence with a
     busy node. The confirm time starts again after the busy time. Thus the merges of a restart of all nodes do not give
     a false divergence.
   - A merge also removes the results of the epochs that the node closed before it. A peer can send its result of such
     an epoch after the merge. That result then gives no mismatch and no second repair. The node sends no result until
     it closes an epoch with the merged data (`mm_epoch_last:0` in this time).
   - A load and a merge make the open epochs not valid. Then the node computes the terms of the epoch digest again with
     a walk over the keys. The walk uses slices of at most 1 ms, one slice in each turn of the event loop. For 1M keys,
     this is about 170 slices, with no stop of the event loop. The node compares again after the walk. Writes during the
     walk are correct. A flush, a load or a merge starts the walk again. A `FLUSHDB` or `FLUSHALL` is a write of the cut
     with its clock. Thus the open epochs stay valid, and the epoch check also works with frequent flushes
     (`mm_epoch_flushes`).
   - Cluster mode: each primary keeps the epoch digest for each slot. A primary closes an epoch when both conditions are
     true:
     - It has merged from each peer origin.
     - The clock of each origin is past the boundary.

     On each link to a peer node, the primary sends the digest of the common slots of the link and a hash of these
     slots. The common slots are the slots of this node that the peer node owns in its cluster. The peer node compares
     the same epoch with the same slots. `epoch=` on the `mm_origin_<n>` line is the result of that link.

     A slot is not in an epoch in these cases:
     - While its owner in a peer cluster has no link, no merge or a gap.
     - For 1 to 2 seconds after a change of this node or of the owner of the slot in a peer cluster. A slot migration or
       a failover is such a change.

     Thus a slot migration gives no false divergence. An upstream of an older version replies with an error to
     `REPLCONF mm-epoch` (`mm_epoch_unsupported=1` on its `master_<n>` line). With that upstream, the check is the check
     at the same progress only.
7. A clock skew check: each node measures the clocks of its peers (`mm_clock_skew_us`). With `mm-max-clock-skew`, a node
   whose clock is far from the median clock refuses its own writes (`-MMCLOCKSKEW`). LWW needs NTP on all nodes.
   With `mm-max-clock-ahead` (default 60000 ms), a node also does not take a clock of a peer that is far in the future
   (note 4 of section 9).
8. An optional write pause of an isolated node. With `multi-master-min-peers`, a node that reaches fewer peers refuses
   its own writes (`-MMISOLATED`, note 32 of section 9). The pause is off by default (availability first).
9. Runtime observability and replay counters in `INFO multimaster`.

The scope is standalone mode, and multi-master between two or more clusters (section 10).
Section 10 gives its limits. Section 11 compares the topologies and gives their status.

## 2) Build is required

You must compile first.

```bash
cd valkey
make -j"$(nproc)"
```

Before you continue, check that these binaries are available:
- `valkey-server`
- `valkey-cli`

## 3) Local topology (3 masters + optional read replicas)

- `Master A` RW: `127.0.0.1:6379`
- `Master B` RW: `127.0.0.1:6380`
- `Master C` RW: `127.0.0.1:6383`
- `Replica A1` read-only: `127.0.0.1:6381` (follows A, optional)
- `Replica B1` read-only: `127.0.0.1:6382` (follows B, optional)
- `Replica C1` read-only: `127.0.0.1:6384` (follows C, optional)

Create the lab directories:

```bash
mkdir -p /tmp/valkey-mm/{a,b,c,r1,r2,r3}
```

## 4) Minimal configs

### Master A (`/tmp/valkey-mm/a/valkey.conf`)

```conf
port 6379
bind 127.0.0.1
protected-mode no
dir /tmp/valkey-mm/a
dbfilename dump.rdb
appendonly no
replica-read-only no
active-replica yes
multi-master yes
multi-master-no-forward no
```

Optional settings. The values are the defaults (see `valkey.conf` "Multi-master"):

```conf
# Frames without ACK that a node keeps for each upstream. When the queue of the primary is full, writes get MMQUEUEFULL.
rreplay-pending-max-entries 50000
# The same limit in bytes for each queue. 0: 256mb if maxmemory is set, else no limit in bytes (see "Memory of a node with maxmemory").
rreplay-pending-max-memory 0
# Hold the client writes (they wait, no error) while a link to a peer lags, also on the other nodes (see note 21).
multi-master-flow-control yes
# Hold the client writes also while a peer did not apply a write for this time in ms (0: no time limit, see note 21).
multi-master-flow-max-lag 500
# Time in ms that a node keeps its primary after the restart notice of a clean SHUTDOWN of it (0: no wait, see note 30).
multi-master-primary-restart-wait 5000
# Refuse the client writes (-MMISOLATED) while fewer peers than this sent input on a link in the last
# multi-master-min-peers-max-lag seconds (0: off, see note 32).
multi-master-min-peers 0
multi-master-min-peers-max-lag 10
# Age in seconds after which the clock of a deleted key is removed. Set it higher than the longest link outage.
# A node that never had a peer removes old clocks only by this age. After REPLICAOF NO ONE or REPLICAOF REMOVE, also after a
# restart, a node keeps the deletes that its old peers can lack, because they can come back (at most
# mvcc-tombstone-max-memory, or 64 MB if it is 0). MULTIMASTER FORGET <origin-id> of each old peer ends this.
mvcc-tombstone-max-age 86400
# Memory in bytes of these clocks (for example 1gb). Above it, the oldest clocks go first, with the same risk as the age
# (0: no limit, see "INFO multimaster" mvcc_tombstones).
mvcc-tombstone-max-memory 0
# A merge removes the keys that a peer deleted while this node was away (see "A node that comes back after a long outage").
mm-remove-deleted-keys yes
# Seconds without a sign of a node before a strict majority of the nodes removes it from the mesh (0: off, see "A node
# that is gone").
mm-dead-node-timeout 86400
# Entries of the partial write logs. Above it, the largest logs fold into a write of the full key (see note on partial writes).
multi-master-ops-max-entries 10000000
# Entries of the partial write log of one key. Above it, the older half folds into a write of the full key (see note on partial writes).
multi-master-ops-key-max-entries 100000
# Memory in bytes of the partial writes that stay in the logs for a peer that is away, after the age or the memory limit
# above passed them (0: none, see "A node that comes back after a long outage"). About 600 bytes for each key: above the
# limit an overwrite of the peer and a lost INCR do not both stay.
multi-master-ops-keep-memory 64mb
# Convergence check.
mm-divergence-confirm-time 10
mm-divergence-repair yes
# Set a different ID on each node if the node starts from a copy of the RDB or AOF files of another node.
# multi-master-origin-id ""
```

### Master B (`/tmp/valkey-mm/b/valkey.conf`)

```conf
port 6380
bind 127.0.0.1
protected-mode no
dir /tmp/valkey-mm/b
dbfilename dump.rdb
appendonly no
replica-read-only no
active-replica yes
multi-master yes
multi-master-no-forward no
```

### Master C (`/tmp/valkey-mm/c/valkey.conf`)

```conf
port 6383
bind 127.0.0.1
protected-mode no
dir /tmp/valkey-mm/c
dbfilename dump.rdb
appendonly no
replica-read-only no
active-replica yes
multi-master yes
multi-master-no-forward no
```

### Replica A1 (`/tmp/valkey-mm/r1/valkey.conf`)

```conf
port 6381
bind 127.0.0.1
protected-mode no
dir /tmp/valkey-mm/r1
dbfilename dump.rdb
appendonly no
replica-read-only yes
```

### Replica B1 (`/tmp/valkey-mm/r2/valkey.conf`)

```conf
port 6382
bind 127.0.0.1
protected-mode no
dir /tmp/valkey-mm/r2
dbfilename dump.rdb
appendonly no
replica-read-only yes
```

### Replica C1 (`/tmp/valkey-mm/r3/valkey.conf`)

```conf
port 6384
bind 127.0.0.1
protected-mode no
dir /tmp/valkey-mm/r3
dbfilename dump.rdb
appendonly no
replica-read-only yes
```

## 5) Start nodes

Run one process in each terminal:

```bash
valkey-server /tmp/valkey-mm/a/valkey.conf
valkey-server /tmp/valkey-mm/b/valkey.conf
valkey-server /tmp/valkey-mm/c/valkey.conf
valkey-server /tmp/valkey-mm/r1/valkey.conf
valkey-server /tmp/valkey-mm/r2/valkey.conf
valkey-server /tmp/valkey-mm/r3/valkey.conf
```

The start log of a node with `active-replica yes` and `multi-master yes` in its config:

- The banner shows `Running in standalone mode, multi-master` (in cluster mode:
  `Running in cluster mode, multi-master`). Without the logo (`always-show-logo no` and a log file), the line is
  `Running mode=standalone, multi-master, port=<port>.`. The mode word is the server mode. The text shows the config at
  start. `CONFIG SET multi-master yes` after the start does not change the text. With `multi-master no`, the text is the
  same as in upstream Valkey.
- After the node loads the data, it logs `Multi-master origin ID: <id>`. Then it logs one summary line:
  `Multi-master summary: origin ID <id>, standalone mode, configured upstreams <n>, peer clusters <n>, mm-divergence-repair yes|no.`
  The upstreams are the upstreams that the node has at that time. The peer clusters are the clusters in
  `multi-master-peers`. A cluster replica does not log these two lines, because multi-master is active only on a
  primary.

## 6) Wire replication

Connect the masters as full mesh peers. In a closed mesh, each node adds each other node. In a closed mesh, the nodes do
not relay frames. The nodes remove the clocks of deleted keys when all nodes applied the delete (`mm_mesh_closed:1`):

```bash
valkey-cli -p 6379 REPLICAOF ADD 127.0.0.1 6380
valkey-cli -p 6379 REPLICAOF ADD 127.0.0.1 6383
valkey-cli -p 6380 REPLICAOF ADD 127.0.0.1 6379
valkey-cli -p 6380 REPLICAOF ADD 127.0.0.1 6383
valkey-cli -p 6383 REPLICAOF ADD 127.0.0.1 6379
valkey-cli -p 6383 REPLICAOF ADD 127.0.0.1 6380
```

`MULTIMASTER ADD <host> <port>` and `MULTIMASTER REMOVE <host> <port>` are the same as `REPLICAOF ADD` and
`REPLICAOF REMOVE`. With `multi-master no` (the default), `REPLICAOF` takes only `<host> <port>` (or `NO ONE`), as in
upstream Valkey. Each other number of arguments gives `ERR wrong number of arguments for 'replicaof' command`. This
includes `REPLICAOF ADD` and `REPLICAOF REMOVE`. It also applies in a transaction, so `EXEC` gives `EXECABORT`.
`COMMAND INFO` still gives the arity -3 of the command.

A new upstream gets the data that this node has from before the link. The forward link carries only the writes from now
on. Thus, when the node has data (keys, key clocks or functions), the ADD asks the new upstream to merge an RDB of this
node. This also applies to an upstream that the automatic mesh or the repair request of a peer adds. The node sends the
ask as soon as the upstream also has this node as upstream (its forward link to this node is connected). The ask uses a
merge session (`REPLCONF mm-first-contact`, see the one-way link below). The upstream keeps its primary and its
upstreams. Thus the first contact does not change the primary of the upstream. A merge that changes nothing has no
effect on the replicas of the upstream.

The log shows "it is a new upstream and does not have the writes of this node from before the link (a merge session: the
upstream keeps its primary)". INFO multimaster counts it in `mm_first_contact_requests`. `repair_pending=1` stays on the
`master_<n>` line until the upstream confirms the merge (`+MMMERGED`) or is an online replica of this node. If this node
is the primary of the upstream (its link is up), the upstream merges nothing. Its stream has the writes.

If the session fails after its connection (a cut during the transfer, a load error), the upstream starts it again. The
new start is 5 seconds after the start of the failed session. The log shows "the session starts again (failure 1 of 3 in
a row). The primary of this node stays." The upstream keeps its primary, its primary link and its position in the stream
of its primary.

The upstream does a full sync with merge from this node only in two cases:

- After three such failures in a row.
- When this node refuses the session (an error reply before the RDB: an older version).

This full sync is a primary switch, the path of older versions. The log shows "(3 sessions failed in a row): the peer is
an upstream of this node, so a full sync with merge from it follows" or "(it refused the session): ...". INFO
multimaster counts it in `mm_session_fallbacks`.

An upstream of an older version without merge sessions gets the old request (a full sync with merge from this node, a
primary switch). A node without a primary also does a full sync with merge from its first upstream. Thus, after a
REPLICAOF REMOVE and ADD again on both sides (a split and a join), each side gets the writes of the other side. Empty
nodes (a new mesh) send no request.

A node sends `REPLCONF mm-ask-reason <reason>` before each merge request to an upstream. The reason is `first-contact`,
`lost-frames`, `restart` or `push`. The merge requests are:

- `REPLCONF mm-repair-request` or `REPLCONF mm-first-contact` on the forward link.
- `REPLICAOF` to an older version.
- `REPLCONF mm-repair` in cluster mode.

The upstream logs the reason:

- "added this node as a new upstream: ... (first contact)".
- "lost frames for this node".
- The same reason in "Changing the primary to peer ... for a full sync with merge (first contact)".

The upstream counts the requests in INFO multimaster `mm_merge_asks_first_contact`, `mm_merge_asks_lost_frames`,
`mm_merge_asks_restart` and `mm_merge_asks_push`. `mm_merge_asks_unknown` counts the requests of a peer of an older
version, which gives no reason.

For a hole of the link (frames that the forward link does not carry), the upstream queues a sync itself. That sync logs
"a hole of the link. A merge session from it is queued". It is a merge session, and the upstream keeps its primary. The
upstream removes the sync from the queue if the frames come on other links, or with a merge, before its session starts.
Its session waits 7 seconds from the start of the link for an ask of the peer. The session of that ask also confirms the
ask. If the session fails after its connection, a full sync with merge from the peer follows. Its primary switch logs
"repair of lost frames: a hole of the link". A hole of the link of the primary waits for the stream of the primary. Then
it gets a merge session from the primary (the primary link stays).

Example: a new mesh of 3 nodes, each with keys, where each node adds the two others. The setup does about 8 full syncs
(3 of them merge sessions) and 5 merges with changes, with no primary switch. The setup takes about 5 seconds.

A one-way link (B has A as upstream, A does not have B) gets a merge session in place of the request. B sends
`REPLCONF mm-first-contact <host>:<port>` when both conditions are true:

- The forward link of B to A is up for 5 seconds.
- A still has no forward link to B.

The log of B shows "a one-way link". A connects to B on a separate connection. A gets an RDB of B (as
`valkey-cli --rdb`). A merges it with the merge rules (LWW, the log of partial writes, tombstones). A keeps its primary,
its upstream list and its GC floor. Only the keys of the RDB of B get the floor of B (a GC mark).

If the merge changes the data of A, the replicas of A do a full sync with merge. Thus they also get the writes of B.
This includes the primary of A, when that primary is also a replica of A. A confirms the merge with `+MMMERGED <token>`
on the newest forward link of B. If the link was down, A sends it as the reply to the next request. Then
`repair_pending` of B for A returns to 0. An older link of B can be half-open after a crash of B or a partition, so A
does not use it. A new link of B to A after that does not merge again. INFO multimaster of A counts the merges in
`mm_first_contact_merges`. B counts its requests in `mm_first_contact_requests`.

End state of a one-way link B -> A: A has the union of both data sets. B has A as upstream. When A is its primary, B
gets the data of A with its full sync with merge. B gets the writes of A from the stream. If the merge changes the data
of A, A also asks some peers to merge from A (merge push, below). These are the peers that get writes only through A.

Merge push: the writes that a merge brings into a node (a full sync with merge, a merge session) are not frames. Thus
they do not go on its forward links. After a merge with changes, the node asks each upstream to which it relays frames
of other origins to merge from it. The ask uses the same merge session. The node relays frames of other origins in these
cases:

- In a chain.
- While the link state is not stable.
- While the link-state records do not show the path of an origin to the node. An example is the record that the sender
  sent while its links to the node were down. A stable link state can keep that record until the next record of the
  sender.

The ask uses `REPLCONF mm-first-contact`, also on a two-way link. Thus the upstream keeps its primary. The node does not
ask the node that sent the merged data. It does not ask a replica of the node (the replica does a full sync). It does
not ask in step 1 of a restart repair (step 2 asks each upstream), in cluster mode or with `multi-master-no-forward`.

The session sends the data covers of the upstream, so the RDB has only the keys that it can lack. The log shows "it can
lack the writes that a merge brought to this node (merge push)". INFO multimaster counts the requests in
`mm_merge_push_requests`. `repair_pending=1` stays on the `master_<n>` line until the upstream confirms a session that
started after the last merge with changes. The upstream does the same after its merge. A merge without a change asks
nobody. Thus the pushes stop when the data is the same.

The repair of lost frames uses the same merge session, on a one-way and on a two-way link. B asks A with
`REPLCONF mm-first-contact` in place of a repair request in two cases:

- The queue of the forward link of B to A drops frames (`rreplay-pending-max-entries`, `replay_fullsync_required=1` on
  the `master_<n>` line).
- Step 2 of a restart repair of B (`mm_restart_repair`).

Thus A does not make B its primary. On a one-way link, A also does not add B as upstream. The log of B shows:

- "it can miss frames of this node (a merge session: the upstream keeps its primary)" on a two-way link.
- "(a one-way link: the upstream does not have this node as upstream)" on a one-way link.

The log of A shows "has this node as upstream and lost frames for this node. A merge session from it is queued". This
text has " on a one-way link" when A does not have B as upstream. It has "asks for a merge after a restart" in step 2.
The log of A also shows "MM merge from peer ... completed: its lost frames are repaired".

A background thread writes the RDB of a merge session to the file `temp-mm-merge-<pid>.<ms>.rdb` in `dir`. So a slow disk
does not stop the clients of the node in the transfer. The node removes the file after the merge, and at once when the
session fails. With a full disk, the log shows "failed (transfer): cannot write the RDB: No space left on device". The
node keeps its data and starts a new session. `CONFIG SET multi-master no` stops a running session. `REPLICAOF REMOVE`
does not stop it: the merge completes.

The data covers of A filter the session RDB, as they filtered the full sync with merge of the repair request. The
session RDB also carries the replay ids that B processed (`mm-seen`). Thus A does not apply a frame of B two times if
that frame comes on the forward link after the merge. The frames of B after the snapshot come on the forward link. If A
is an online replica of B, the stream of B has the frames, and no session runs.

On a one-way link, B waits until its forward link to A is up for 5 seconds. Thus a forward link of A to B can still
come. A link that waits for this repair asks the origin ID of A with `REPLCONF mm-origin` in its handshake. Only a merge
session that started after the request confirms it (`+MMMERGED`). Then `repair_pending` of B for A returns to 0. B
counts these requests in `replay_fullsync_requests` (not in `mm_first_contact_requests`). A counts the merges in
`mm_first_contact_merges`.

If the session fails after a reply of B and B is an upstream of A (a two-way link), A starts it again. A keeps its
primary. After three failures in a row, or when B refuses the session, A does a full sync with merge from B (a primary
switch, `mm_session_fallbacks`).

An upstream of an older version that replies an error to `REPLCONF mm-first-contact` gets the repair request as before.
This request is `REPLCONF mm-repair-request`, or `REPLICAOF <B>`: a primary switch to B.

The syncs that follow are merge sessions too, so A keeps its primary:

- Step 1 of a restart repair (the restarted node merges from each of its upstreams).
- A sync that A queues itself for a hole of the link.

In step 1, the sync from the primary of the restarted node needs no merge (its stream has the writes of the primary). A
peer of an older version that asks with `REPLCONF mm-repair-request` or `REPLICAOF` still gets a full sync with merge. A
divergence repair is a merge session too (section 1, note 6).

An upstream that is down does not stop the restart repair of the others:

- The merges from the upstreams that the node can reach go first.
- Then the node asks these upstreams to merge from it, although step 1 is not complete (`mm_restart_repair:1`). Thus
  they get a write that only the AOF of the node has, within seconds. The log shows "another upstream cannot be
  reached. This upstream merges from this node now".
- When the upstream is back, the node merges from it. Then step 2 asks each upstream one more time.

A peer can accept the connection of a merge session and send nothing. Examples are a process that is stopped and a proxy
in front of a node that is down. If the first reply does not come in `repl-timeout` / 20 (at least 1 s, 3 s with the
default), the session ends ("no reply") and the next request of the queue continues. The session starts again later. This
failure does not count for the change of the primary.

A crash restart of A (a start that is not from the save of a clean shutdown) uses the same merge session for B. The old
process of A can have applied and acknowledged frames of B after its last save. B does not keep acknowledged frames. The
restart repair of A merges only from the upstreams of A. The first `REPLCONF mm-data-from` of B to the new process of A
gets the reply `+MMDATAFRESH <boot>` (see the data cover). Then B asks A for a merge session with
`REPLCONF mm-first-contact` (after the same 5 seconds). Thus A gets these writes at once. A filters the RDB of B with
its data covers, so the RDB has only the keys with writes after the save of A. The log of B shows "runs a new process
that can lack writes of this node that it acknowledged before". B counts these requests in `mm_restart_merge_requests`.
If A links to B (a two-way link), another merge can bring these writes: the restart repair of A, or its first sync. Then
B first sends `REPLCONF mm-restart-cover` with the clocks of its data. A replies `+MMRESTARTCOVER 1` (A has the data),
`2` (a merge runs or comes) or `0` (A lacks data). B asks for the merge session only after two replies `0`, one second
apart.

This also applies to a node that starts with an empty disk, with or without `multi-master-origin-id`. You can add its
upstreams at runtime, in any order. The node gets the old writes of each upstream, also with `mm-divergence-repair no`.
The upstream must run a version with `mm-restart-cover`.

A new forward link does not always carry all own frames of its origin:

- After REPLICAOF REMOVE and ADD of an upstream, the new link carries the writes of the node only from the ADD on.
- A queue overflow drops frames.

The node tells the upstream the first own replay id that the link carries (`REPLCONF mm-from`). The node does this on
each new link, and before the next frame after a drop. If the upstream did not process the frames of the node between
its progress and that replay id, the upstream has a hole. Its log shows "its forward link carries its frames from replay
id ..., and this node did not process its frames ... to ...". Then the progress of the node on the upstream does not
move until one of these events:

- The frames of the hole come on other links (the stream of the primary, a relay). The log shows "this node processed
  its frames ... which its forward link did not carry".
- A merge from the node completes.

Thus the upstream does not drop a frame of the hole that comes later as a copy. A merge closes only the frames that the
hole had when its sync started. The snapshot of the node is newer than these frames. If a REPLICAOF REMOVE and ADD opens
or grows the hole while the sync runs, the newer frames stay a hole. The log shows "... are a hole that opened after the
start of the merge: they stay a hole until they come or the next merge from it completes". The upstream queues a new
sync for these frames.

The upstream does a merge session from the node when both conditions are true:

- The node is the primary of the upstream.
- The stream of the node did not bring the frames 1 second after the stream is up.

The log shows "The stream of the primary ... did not bring the frames ... A merge session from it follows; the primary
link stays". The primary link, the position of the upstream in the stream of the primary and the clients of the upstream
stay. A session that fails after its connection starts again. A full sync with merge from the primary follows after
three failures in a row (`mm_session_fallbacks`). It also follows if the primary is a version without merge sessions.
The log shows "... A full sync with merge from it follows."

INFO multimaster has these counters:

- `mm_link_holes`: the holes.
- `mm_link_holes_filled`: the holes that other links or a merge filled.
- `mm_link_hole_merges`: the merges from the primary for a hole.

A REPLICAOF REMOVE keeps the progress of the origin of the removed upstream while that origin still has a forward link
to this node. An upstream of an older version replies an error to `REPLCONF mm-from`. Then the node does not send it
again on that link.

Automatic mesh: with `multi-master-auto-mesh yes` on all masters, each new node needs only one ADD to one node of the
mesh. The nodes exchange a table of the members. Each node connects to each other node:

```bash
valkey-cli -p 6380 MULTIMASTER ADD 127.0.0.1 6379
valkey-cli -p 6383 MULTIMASTER ADD 127.0.0.1 6379
```

Connect the read replicas:

```bash
valkey-cli -p 6381 REPLICAOF 127.0.0.1 6379
valkey-cli -p 6382 REPLICAOF 127.0.0.1 6380
valkey-cli -p 6384 REPLICAOF 127.0.0.1 6383
```

## 7) Quick checks

Multi-master state. The section exists on a node with `active-replica yes`. It also exists on a plain replica of a
multi-master node, with `mm_status:disabled`. `INFO replication` has only the standard fields.

```bash
valkey-cli -p 6379 INFO multimaster
valkey-cli -p 6380 INFO multimaster
valkey-cli -p 6383 INFO multimaster
```

The section starts with a summary for a quick check (for example a health check of a load balancer):
- `mm_status`: the first state that applies:
  - `disabled`: `active-replica` is off (a plain replica of a multi-master node).
  - `loading`: the node loads its data.
  - `merging`: a full sync with merge runs (clients get LOADING).
  - `clock_skew`: the node refuses local writes (`mm-max-clock-skew`).
  - `queue_full`: the node refuses local writes (`MMQUEUEFULL`).
  - `isolated`: the node refuses local writes (`MMISOLATED`). Fewer peers than `multi-master-min-peers` are reachable
    (note 32).
  - `diverged`: the digest of an origin differs. A node can fail to get the digest of its upstream. An example is a
    leaf of a tree: the upstream sends its frames only in its stream. Such a node learns the divergence from the
    upstream. While the upstream sees the divergence, it replies `+MMDIVERGED` to `REPLCONF mm-digest`
    (`mm_diverged_origins`, `mm_divergence_detected`). Evictions do not give this status: `mm_evicting_origins` counts
    the origins with `digest=evicting`.
  - `no_peers`: the config has no peer.
  - `degraded`: a peer link is not up. This applies also to a replica in cluster mode and to a replica of a standalone
    node with `multi-master-peers`. On such a replica, the peer links are the link to its primary. A writer replica
    also has its forward links to the primaries of its cluster as peer links. A replica has no links to the peer
    clusters (section 10).
  - `syncing`: one of these conditions is true:
    - A peer link needs a full sync or a repair of lost frames.
    - A restart repair runs (`mm_restart_repair`).
    - A repair sync waits in the repair queue (`mm_repair_queue`). The node shows `mm_stream_reject_repair:1` if the
      sync is for a frame of the stream of the primary that the node rejects (see "rejected frame" below).
    - A merge must bring a frame that the node rejects. The frame is of a forward link or of the stream of the
      primary (`mm_link_reject_repair`, the count of origins with such a lost clock).
    - The clock guard holds a link or refuses a merge, on this node or on a peer (`mm-max-clock-ahead`, note 4 of
      section 9).
  - `ok`

  A hold of flow control (note 21) is not a state of `mm_status`. During a hold, the status stays the same (for
  example `ok`), and the client writes wait without an error. A hold slows the writes while a link catches up. A link
  that does not catch up stops the hold after 2 seconds (`mm_flow_stalls`). The states above give the faults. Use
  `mm_flow_holding:1` as the signal of a hold now. Use `mm_flow_holds` and `mm_flow_hold_ms` for the trend. A tool that
  shows a warning for a hold reads `mm_flow_holding`.
- `mm_ready`: 1 if the node answers reads and writes now (the status is not `loading`, `clock_skew`, `queue_full` or
  `isolated`). A node with a peer link down is ready: it keeps the writes for the peer. A node in a full sync with
  merge (`merging`) is ready: it serves its clients during the merge (point 5).
- `mm_synced`: 1 if all of these conditions are true:
  - The node is ready.
  - All peer links are up.
  - The node has no divergence.
  - No sync or repair waits.

  On a cluster replica, the value is 1 when the link to its primary is up and in sync. On a writer replica, each
  forward link must also be up and in sync.
- `mm_queue_memory`: bytes that the frames for all peers use now. `mm_queue_memory_max`: the sum of the limits
  (`rreplay-pending-max-memory`) of these queues, 0 if there is no limit in bytes. `mm_epoch_memory`: bytes of the keys
  of `mm_epoch_keys`. See "Memory of a node with maxmemory".
- `mm_peers_configured`, `mm_peers_connected`, `mm_pending_frames` (frames without ACK in the queues of all
  upstreams), `mm_origin_id`. Only a multi-master node keeps frames until an ACK. On these nodes,
  `mm_pending_frames` and the `replay_pending_frames` of each `master_<n>` line are always 0:
  - a plain replica of a multi-master node (`mm_status:disabled`)
  - an active replica without multi-master.

  The fields stay, with the value 0. In cluster mode, the peers of a primary are the nodes that own its slots in the
  map of each peer cluster. These are the links of `mm_cluster_peerN`. A peer cluster without a map counts as one peer
  that is not connected. The peers of a replica are its primary and, on a writer replica, the primaries of its
  cluster (section 10).

```bash
valkey-cli -p 6379 INFO multimaster | head -8
```

Other fields (not a complete list):
- `active_replica:1`
- `multi_master:1`
- `mm_rules`: 1 if the node applies the frames with the multi-master rules. This is so on a multi-master node, and on
  a plain replica (or a cluster replica) of a primary that applies them (note 23). The value is 0 on an active replica
  without multi-master.
- `configured_upstreams`
- `connected_masters`
- `upstream_runtime_entries`
- `active_upstream_runtime_links`
- `upstream_runtime_replay_tx_frames`
- `upstream_runtime_replay_rx_frames`
- `upstream_runtime_replay_ack_frames`
- `upstream_runtime_replay_backlog`
- `master_<n>:host=...,port=...,state=...`: one line for each upstream. The link of an upstream is the replication
  stream when the upstream is the primary of the stream (`master_host`/`master_port` of `INFO replication`). Else it
  is the peer link: the frames that the upstream sends on its forward link to this node. Fields:
  - `active`: 1 on the line of the primary of the replication stream, also while that link is down (see `state`). 0
    on the other lines. Before this version, it was 1 on each connected link. `state=up` gives that.
  - `offset` and `offset_unit`: `offset_unit=bytes` on the line of the primary of the stream. There, `offset` is the
    byte offset of the replication stream (as `slave_repl_offset`). `offset_unit=clock` on the other lines. There,
    `offset` is a replay ID of this node: a clock in microseconds. It is the last frame that the upstream sent an ACK
    for, or the last frame sent. `-1`: not known. Compare or graph only offsets with the same unit.
  - `state`: `up`, `down` (the link connects or syncs) or `disconnected`.
  - `origin`: the origin ID of the upstream, as the upstream told it on the forward link of this node. The line gets
    it one round trip after the link is up (the reply to `REPLCONF mm-origin` in the handshake). If the upstream is an
    older version, the line gets it at the reply to the first heartbeat. `-` until then.
  - `last_io_seconds_ago`: seconds since the last input of the link. The count also runs while the link is not up.
    Then it counts from the last input before the stop. `-1` if the link had no input.
  - `down_seconds`: `0` while the link is up. Else, the seconds since the link stopped. `-1` if the link was never
    up. For the stream line, this counts since this node got its primary, as `master_link_down_since_seconds`.
  - `replay_tx_frames`: frames that this node sent on its forward link to the upstream.
  - `replay_pending_frames`: frames in the queue of the upstream that wait for its ACK (0 on a node without
    multi-master).
  - `replay_rx_frames`: frames that this node received from the upstream and processed. On the stream link and on the
    peer link, it counts each `RREPLAY` frame, with a payload or a reference frame `MMREF`. It also counts each
    `MMOP`, `LISTOP` and `MVCCSTATE` frame. A command in the payload of an `RREPLAY` frame is not a frame of its own.
    Some peer link frames come before the line knows the origin ID of its peer (one round trip after its forward link
    is up). The line adds these frames when it gets the origin ID, so the value can grow in one step. The totals of
    all links by kind are `mm_rx_stream_frames`, `mm_rx_peer_frames` and `mm_rx_ref_frames` (note 26).
- `mvcc_clock`, `mvcc_clock_ahead_frames`, `mvcc_bad_clock_frames`, `mvcc_bad_clocks` (note 4)
- `mm_clock_ahead_refused`, `mm_clock_ahead_held_links` (note 4)
- `mm_mesh_closed`, `mm_digest`, `mm_divergence_detected`
- `mm_digest` on a replica: a plain replica with `mm_rules:1` (and a replica of such a replica) keeps the content
  terms of its primary. Its `mm_digest` is then the `mm_digest` of its primary and of the peers of its primary. This
  is true when it has the same data: the same frames and the same GC. Use it to compare a plain replica with its
  primary. These replicas show no `mm_digest` line, because you cannot compare their value:
  - a replica with `mm_rules:0` (a replica of a primary without multi-master)
  - a replica while it computes its terms after a load.

  A replica that becomes a primary (`REPLICAOF NO ONE`) sends `MVCCSTATE RULES` with its new rules to its own
  replicas.
- `mm_origin_<n>:id=...`: one line for each origin. Fields:
  - `digest=`: the verdict of the convergence check with the origin (`unknown`, `match`, `differ`, `diverged`,
    `evicting`)
  - `evicting=`: `local` if this node evicts keys that the origin has, `peer` if the origin does it, `both`, or `no`.
    See "The convergence check with evictions"
  - `epoch=`: the result of the epoch check
  - `epoch_last=`: the last compared epoch
  - `busy=`: the busy flag of the origin
  - `age=`: the seconds since the last frame or heartbeat of the origin
  - `retiring=1`: a retired origin ID whose progress waits until this node has all its frames (see "Old origin IDs"
    in section 8)
- Epoch check:
  - `mm_epoch_last` and `mm_epoch_digest`: the newest closed epoch of this node and its digest
  - `mm_epoch_closed`
  - `mm_epoch_invalid`: epochs that a load, a merge or a late frame made not valid
  - `mm_epoch_flushes`: flushes that the open epochs included without a new computation of the terms
  - `mm_epoch_skipped`, `mm_epoch_tracked`
  - `mm_epoch_keys`: keys that the open epochs keep from before a write after their boundary
  - `mm_epoch_windows`, `mm_epoch_walks`, `mm_epoch_rebuilds`
  - `mm_epoch_rebuilding`: 1 while the walk that computes the terms again runs
  - `mm_epoch_rebuild_slices` and `mm_epoch_rebuild_restarts`: slices of that walk, and walks that a flush, a load or
    a merge started again. The latency event is `mm-epoch-rebuild`, with `latency-monitor-threshold`.
  - `mm_convergence_busy`
  - `mm_epoch_close_keys`: keys of the open epochs with an old key clock that the close of an epoch looked up. A new
    key or a key with a newer key clock has no part in the cut, and the close does not visit it.
  - `mm_epoch_cron_settled_keys`: keys whose epoch changes waited for `serverCron` and settled there. The end of each
    command settles its own keys, also for a peer frame. So the value stays near 0. Before, one step of
    `mm-epoch-cron` settled the keys of all peer frames of a link input. That was about 20000 keys and 40-150 ms
    under a heavy write load.
  - `mm_epoch_probes`: lookups in the table of the pending epoch changes and in the key tables of the open epochs.
    The changes of a key in one command take one entry. A new key written in the last second before the boundary of
    an open epoch takes one probe of the table of that epoch. So a local write of a new key does about 1 probe, plus
    1 for each open epoch.
  - `mm_epoch_compared` and `mm_epoch_mismatches`: epoch digests of peers compared with the digest of this node, and
    the compared digests that were different
- `rreplay_progress_dropped`, `rreplay_range_dropped`: copies of frames that this node dropped. The node drops a copy
  by the progress of the direct link of the origin. It also drops a copy by the replay ids of the origin that it
  processed. A relayed
  copy can come long before or after the frame on the direct link. The RDB has the processed replay ids of each origin
  (AUX `mm-seen`). A full sync with merge and a restart from the RDB add them. So the node drops a copy of a frame
  that the merged data already has, when the copy comes later on another link.
- `rreplay_ranges`, `rreplay_ranges_overflow`: the ranges of processed replay ids that this node keeps. Also, the oldest
  ranges that the node removed because an origin had more than 65536 ranges. A range goes when the direct link of the
  origin passes it.
- `rreplay_stale_relayed`: frames that changed nothing on this node and that it still relayed, so that all nodes
  process the same frames. A frame is stale when no part of it is newer than the data of the node. Stale frames are:
  - a write of the full key that is older than the value (and, for a string, older than the last TTL write)
  - an element write (`HSET`, `SADD`, `ZADD`, `XADD`, `XDEL`, `PEXPIREAT`, `PERSIST` and so on) without a newer
    element
  - a `DEL` that removes nothing and records nothing (each key is newer). The node applies a `DEL` that removes older
    elements of a key, or records its clock for the key.
  - a `LISTOP` whose operations are all known or older than the reset of the list, and whose clock is not newer than
    the key
  - an `MMEXPIRED` whose delete changes nothing: the key is newer, or it is already gone with a delete that is not
    older
  - a write that loses a type conflict, when its old `DEL` and its TTL part change nothing.

  The rule: a frame that changes nothing in the data or the clocks of the node is stale. Without multi-master
  (`active-replica yes` only), the counter does not change. A stale write of the full key stops at the node. The
  other frames without a newer part continue as applied frames.
- `mvcc_gc_progress_clock`: the GC cutoff by progress.
- Memory of the state that the GC removes. The node keeps these counters with each change, without a scan:
  - `mvcc_tombstones`, `mvcc_tombstone_bytes`: the clocks of deleted keys, and an estimate of their memory
  - `mvcc_element_clocks`, `mvcc_element_clock_bytes`: the clocks of the elements of hashes, sets, sorted sets and
    streams, and the tombstones and set clocks of lists. The clocks of elements that exist count too: the GC removes
    them at the same cutoff. The bytes include the element entry of each key. During a full sync with merge, they
    include the element clocks of the peer.
  - `mvcc_element_records`, `mvcc_element_record_bytes`: the keys with a record of the elements whose clocks the GC
    removed while a peer was away, and their memory: about 130 bytes for each key with a short name, and 11 to 21 bytes
    for each element. They go when all nodes have the writes
  - `mvcc_element_records_packed`: how many of these records are in the packed form. A write opens the record of its
    key, and the record uses about 900 bytes until the GC packs it again
  - `mvcc_element_records_refused`: how many times a key got no record, or lost it, because of the memory limit. The
    old elements of such a key can come back when the peer deleted them
  - `mvcc_tombstone_limit_cuts`: how many times `mvcc-tombstone-max-memory` moved the GC cutoff
  - `mvcc_tombstone_limit_cutoff`: the last cutoff of this limit (a clock in microseconds, 0: none)

  While a peer is down, these numbers grow. With `mvcc-tombstone-max-memory`, the oldest clocks go when the sum of the
  bytes is above the limit. A peer that did not get these deletes can then bring the deleted data back when it returns.
  This risk is the same as after `mvcc-tombstone-max-age`: see "A node that comes back after a long outage" in
  section 8. The logs of partial writes have their own limits
  (`multi-master-ops-max-entries`) and do not count here.
- `mvcc_gc_busy`: 1 while the GC has tombstones to remove.
- `mvcc_gc_key_clock_scans`: the number of full scans of the key clock table.
- GC of element clocks: the GC scans a key with more than 1024 element clocks and field TTL registers in steps. It
  keeps a cursor in the tables of the key and uses the time limit of the GC in each step. Fields:
  - `mvcc_gc_elems_key_resumes`: the steps that continued the scan of such a key
  - `mvcc_gc_elems_removed`: the element clocks and field TTL registers that the GC removed
  - `mvcc_gc_elems_big_keys`: the keys that wait for such a scan now
  - `mvcc_key_elems_lazy_frees`: the element entries whose tables (more than 64 entries) went to the lazy free
    thread. The GC sends them there. A delete or a write of the full key also sends them there. Such writes are
    `DEL`, `UNLINK`, `SET` over a hash, a flush, and a merge that takes the peer value. They follow the rule of the
    free of the value:
    - `UNLINK`: always
    - `DEL`: with `lazyfree-lazy-user-del`
    - a flush: with its `ASYNC`/`SYNC` option or `lazyfree-lazy-user-flush`
    - other writes and peer flushes: with `lazyfree-lazy-server-del`

    A full sync of a plain replica frees its old key clock and element tables as a whole. It uses the rule of its old
    data (`replica-lazy-flush`, always with `repl-diskless-load swapdb`). This counts one.
- GC of list state: the list state is the tombstones, set clocks and pending sets of the list IDs. The GC scans a list
  with more than 1024 such entries in steps. It keeps a cursor in the tables of the list and uses the time limit of the GC in each step.
  It does not walk again a list whose entries are all newer than the cutoff. Fields:
  - `mm_list_gc_visited`: the entries that the list GC visited
  - `mm_list_gc_step_max`: the most entries that one step visited
  - `mm_list_gc_state_resumes`: the steps that continued the scan of such a list
  - `mm_list_gc_big_states`: the lists that wait for such a scan now
  - `mm_list_gc_lazy_frees`: the ID chunks and tables (more than 64 entries) of a removed or reset list state that
    went to the lazy free thread. A delete or a write of the full list follows the `lazyfree-lazy-*` rule of the free
    of its value.

  A plain replica removes the list state of a `MVCCSTATE LISTGC` of its primary in the same steps. A full sync of a
  plain replica frees its old table of list states as a whole. It uses the rule of its old data (`replica-lazy-flush`,
  always with `repl-diskless-load swapdb`). This counts one. In the same way, a primary that disables multi-master
  frees its table of list states with `lazyfree-lazy-server-del`. Its plain replicas free their tables for
  `MVCCSTATE LISTCLEAR ALL` with `lazyfree-lazy-user-flush`. The list terms then leave the digest in one step.
- `mvcc_gc_fed_elems`: how many of the items of `mvcc_gc_fed_keys` have only the changed elements of a large key. A
  key with more than 64 element clocks gets one full item and then only its changes. If a plain replica of an older
  version is attached (also behind another replica), all items are full: update all plain replicas to get the smaller
  stream.
- `mvcc_gc_fed_keys`: the `MVCCSTATE` items of keys that the GC sent to the replication stream for plain replicas. The GC
  items go to the stream only in two cases:
  - The node has an attached plain replica.
  - A plain replica can still continue with a partial sync from the backlog.

  The peers of a mesh ignore them.
- `mvcc_gc_psync_refused`: the partial syncs of plain replicas that the node refused, because the stream does not
  have a GC change. A full sync follows.
- Pub/Sub (note 16):
  - `mm_publish_sent`: the Pub/Sub messages of the clients of this node that it sent to the mesh or the peer
    clusters. In cluster mode, this includes the messages of its replicas.
  - `mm_publish_received`: the messages of other nodes that this node published
  - `mm_publish_copies`: the copies that this node dropped
- Flow control (note 21):
  - `mm_flow_control`: the config
  - `mm_flow_holding`: 1 while the client writes wait
  - `mm_flow_lag`: 1 while a link of this node lags
  - `mm_flow_lag_link`: the last link that lagged (`upstream host:port` or `replica ip:port`)
  - `mm_flow_holds`: number of holds
  - `mm_flow_hold_ms`: total time of the holds
  - `mm_flow_postponed`: client commands that waited
  - `mm_flow_requests`: hold requests that this node received from peers
  - `mm_flow_stalls`: links that got no ACK in 2 seconds
  - `mm_flow_max_lag`: the config `multi-master-flow-max-lag`
  - `mm_flow_link_lag_ms`: the largest apply lag of the links of this node now
  - `mm_flow_lag_reason`: empty while no link lags. Else:
    - `time` or `size`: the mark that the lagging link went above
    - `catchup`: a link in catch-up whose new units pass half of the units with ACK since its start
  - `mm_flow_time_lags` and `mm_flow_size_lags`: links that went above the apply lag mark or the size mark
  - `mm_flow_releases`: holds that a peer ended with a release before their 200 ms
  - `mm_flow_hold_clears`: times the node dropped the hold requests of its peers because flow control or
    multi-master went off. This occurs at most once for each switch.
  - `mm_flow_hold_origins`: nodes that ask this node to hold now
  - `mm_flow_loading_peers`: peers that load their data now. Their links get no hold.
  - `mm_flow_resumes`: links that hold the writes again after they did not catch up, because their peer applies
    again
  - `mm_flow_catchups` and `mm_flow_catchup_links`: links that came back with a backlog and started a catch-up, and
    links in catch-up now (note 21)
  - `mm_flow_guards`: links that held the writes near the limit that closes them. The limit is
    `client-output-buffer-limit replica` or `rreplay-pending-max-entries`. In cluster mode, this also applies to the
    frames that wait for a map of a peer cluster (`waiting_frames`).
  - `mm_flow_relay_holds` and `mm_flow_relay_holding`: forward queues that held, and hold now, the input of the links
    that bring frames to relay. A hold starts at 3/4 of `rreplay-pending-max-entries` and lasts while the queue
    drains to half of it. The frames wait in the query buffer instead of a drop and a full sync of the peer. In
    cluster mode, this also applies to the frames that wait for a map of a peer cluster. That case lasts at most 3
    seconds without a map that moves them.
  - `mm_relay_waiting` and `mm_relay_waited`: frames of other origins of a removed upstream. They wait now, and
    waited, for room in the queues of the other upstreams.
  - `mm_relay_source_skipped`: relayed frames that the node did not send back to the upstream that sent them
  - `mm_flow_stalled_peers`: peers in a stall now: no sign on any link of this node for 2 seconds. Their links get
    no hold.
  - `mm_flow_stalled_ids`: their origin IDs, at most 8, with commas between them
  - `mm_flow_peer_stalls`: peers that became stalled

  The `master_<n>` line of an upstream has `replay_lag_ms` (the apply lag of its forward link).
- `mm_forkless_frame_waits`: frames that waited for a key that a forkless save did not write yet. The link waits with
  its frame. Only with `forkless-policy prefer-forkless`.
- `mm_aof_forkless_rewrites`: AOF rewrites that started without a fork. Only with `forkless-policy prefer-forkless`.
- `mm_forkless_claim_waits`: internal writes (a late write, a fold, a field expire) that waited in the main thread for
  such a key. The latency event is `mm-forkless-claim`.
- `mm_sync_files`, `mm_sync_files_open`, `mm_sync_files_bytes`, `mm_sync_file_no_space`, `mm_sync_file_failed`,
  `mm_sync_file_disk_full`: the full syncs of this node without a fork, by a temporary file (see "A node can save without
  a fork")
- `mm_merge_dropped_syncs`: replicas whose full sync stopped because a merge changed the data of this node. They sync again.
  See the notes about full syncs for the cases.
- `mm_merge_kept_syncs`: full syncs that continued through such a merge. The replica gets the data from before the merge,
  and then the merged data: a plain replica from the stream (`mm_merged_feeds`), each other replica with a second sync.
- `mm_merged_feeds`: merges whose changed keys this node sent to its plain replicas in the replication stream.
  `mm_merged_fallbacks`: merges with changes that could not go into the stream, so the plain replicas did a full sync. The log line
  "the changes do not go to the plain replicas in the stream" has the reason. `mm_merged_applied` (on a plain replica): keys that
  it took from the stream.
- `mm_merge_not_in_aof_sec`: seconds since the first merge with changes that the AOF does not have yet, or -1. A merge
  puts its changes in the AOF with an AOF rewrite, so a value of 0 or more is normal until that rewrite ends. If the
  value grows and `aof_last_bgrewrite_status` is `err`, the rewrite fails: see the AOF notes below.
- `mm_aof_rewrite_retry_sec`: seconds until the next try of an AOF rewrite that failed three times or more, or 0.
- `mm_link_slices`: times that a peer link or a primary link stopped its input. The stop occurs at the end of its time
  slice or of its batch budget. The time slice is 20 ms for each turn of the event loop, for all links. The rest applies in the next
  turn. A link has no share of the slice when the links before it in the same turn used it. One command, such as the
  rewind of a late write of a hash field, can take longer than the slice. A link that got no time goes first in the
  next turn.
- `mm_link_iteration_max_us`: the longest time of the links in one turn of the event loop. It includes the pending
  keys that apply at the start of a turn. It is wall time, so a stop of the host adds to it.
- `mm_link_iteration_max_rewinds`: the most key rewinds of the links in one such turn. This is work, not time. When
  one rewind takes longer than the slice, the next pending key waits for the next turn.
- `mm_link_turn_max_us`: the longest time of the links in one event loop turn, from the wake-up to the sleep. The
  file events and the links that continue before the sleep share one slice. So a turn has about 20 ms of link input,
  not 40. This is wall time, so a stop of the host in a turn adds to it.
- `mm_link_turn_max_cmds`: the most commands of the links in one event loop turn. This is work, not time: a stop of
  the host makes the commands of a slice fewer, not more.
- `mm_ops_pending_keys`: keys with late string frames of an input batch that wait for the next turns of the event
  loop. The keys of a batch apply one at a time in the 20 ms slices. One key always applies whole. So a turn can take
  the time of one rewind of a key at `multi-master-ops-key-max-entries` (100 to 250 ms at 100000 entries). No newer
  input of a link applies before them. The GC and the epoch digest wait.

  A client command applies the pending frames of its keys first:
  - EXEC: the keys of its queued commands and its watched keys.
  - A script: its declared keys, and for each command of the script, the keys of that command.
  - A command that uses only the state of the server applies none. Examples are LATENCY, SLOWLOG, CONFIG GET,
    CLIENT LIST, WAIT, SCRIPT EXISTS and FUNCTION LIST. So a monitor that polls them does not stop the event loop.

  Some client commands can use any key:
  - DBSIZE, SCAN, KEYS, RANDOMKEY, FLUSHALL, FLUSHDB, SWAPDB, SAVE, DEBUG
  - a module command without complete key specs
  - a command with movable keys.

  Such a command, or an EXEC with such a
  command, waits until all pending frames applied, also the frames of the keys on hold. These frames apply in the
  slices of the next turns, one key at a time. The links start no new input until the command ran. So the command
  sees each frame that the node got before it. Also, no turn of the event loop applies all pending keys in one step.
  A monitor that polls DBSIZE or a client that iterates with SCAN does not stop the event loop. The command waits for
  about the time of the rewinds. `mm_ops_drain_waits` counts these waits.

  A script or a function call waits in the same way when both of these conditions are true:
  - A key that it did not declare has pending frames.
  - Its body can call such a command (`redis.call('DBSIZE')`, SCAN, KEYS, a module command without complete key
    specs).

  A script cannot wait in the middle. So the node checks the Lua body (or the library code of a function) one time,
  before its first run with pending frames. It keeps the result for each cached script and function. The body cannot
  call such a command only if all of these conditions are true:
  - The body calls each `server.call()` or `redis.call()` (and `pcall`) directly, with a string literal as the
    command name.
  - That command cannot use any key. For a container command such as CLIENT or OBJECT, the subcommand must also be a
    string literal.
  - The body does not use `server` or `redis` other than as `server.<name>`.
  - The body does not use `_G`, `getfenv`, `setfenv`, `loadstring`, `load` or `debug`.

  Comments and strings do not count. Each other script waits. Examples: a command name in an argument such as
  `redis.call(ARGV[1], ...)`, a concatenation, an alias `local call = redis.call`, a script of another scripting
  engine. `DEBUG MM-SCRIPT-ANYKEY <code>` shows the result (1: the script waits). A script that cannot call such a
  command runs at once, also on its first run. It applies only the pending frames of its keys. So no branch of a
  script applies all pending frames in one step.

  A module can call such a command with `RM_Call()` in any callback, and the node cannot know it before the call. So
  these rules apply while the node has a loaded module (not the static Lua engine):
  - `mm_ops_keyspace_modules` counts such modules. The log has a NOTICE at the load.
  - The timers of the module and its threads with the thread-safe context lock wait before the callback or the lock.
    They wait until no pending frame remains (`mm_ops_module_waits`). `RM_ThreadSafeContextTryLock()` then fails with
    EBUSY, and a later try gets the lock.
  - The node applies all pending frames before other work. No key stays on hold. Each client command that uses the
    data waits for the pending frames.

  So a module callback in such a command sees no pending frame. Another callback can be cron, expire, eviction, or a
  command without keys such as INFO. Such a callback applies in one step at most the late frames that the links read
  in one event loop turn.
  The cost while frames are pending on a node with modules:
  - A key with a long log gets one rewind for each input batch with late frames of it.
  - The clients wait about the time of the rewinds.

  A module that reads keys with the module API sees the pending frames as a client command does:
  - `RM_OpenKey()` and `RM_KeyExists()` apply the pending frames of the key first (the rewind of one key).
  - `RM_DbSize()`, `RM_Scan()` and `RM_RandomKey()` apply all pending frames first. This is also true in a keyspace
    notification of a write of a peer. There, `RM_Call()` applies them too, and a pending write of another key then
    applies inside that write.

  `mm_ops_module_reads` counts these reads that applied frames. A module command with complete key specs is a command
  with keys, as a native command. Complete key specs means both of these conditions:
  - Its key specs (or its first, last and step keys) have no INCOMPLETE or VARIABLE_FLAGS key spec.
  - It has no `getkeys-api` flag.

  Such a command can run from a client, from a script or with `RM_Call()`, also in a keyspace notification. In each
  case, it applies only the pending frames of its keys and does not wait for the other keys. A key that it reads
  outside its key specs applies its own frames first, as above. So the command sees the final data of each key that
  it reads. A module command with the `getkeys-api` flag uses the keys that its getkeys callback gives. When the
  callback gives none, the command waits as a command that can use any key. A module command without key specs can
  use any key.

  A module can declare with `VALKEYMODULE_OPTIONS_MM_NO_ANYKEY` in `RM_SetModuleOptions()` that it never reads all
  keys outside its own commands without complete key specs. It can set the option at the load or later. Such a
  module makes none of these calls:
  - `RM_DbSize()`, `RM_Scan()` or `RM_RandomKey()`
  - `RM_Call()` of DBSIZE, SCAN, KEYS, RANDOMKEY, FLUSHALL, a module command without complete key specs, or a
    command with movable keys

  This applies in its keyspace notifications, server events, timers, threads, other callbacks and its commands with
  complete key specs. Such a module does not count in `mm_ops_keyspace_modules` (the log has a NOTICE). So it does
  not put the node in this drain mode, and its timers and thread-safe context locks do not wait. Its reads of one key
  still apply the pending frames of the key. If such a module still reads all keys while frames are pending:
  - The read sees all pending frames. They apply in one step, also the keys on hold, and this can stop the event
    loop for a long time.
  - The node logs a warning one time for the module.
  - `mm_ops_noanykey_breaks` counts it.

  Without the option, a module counts as before. INFO does not wait: its `keyspace` section shows the data without
  the pending frames. The `mm_ops_pending_keys` keys still have frames to apply.
- `mm_ops_held_keys`, `mm_ops_holds`: pending keys on hold now, and holds since the start. In a catch-up, the late
  frames of a key with a long log come in many input batches. A long log means a rewind of more than 32768 newer
  entries. The key keeps the frames pending until they pay for one rewind (64 newer entries for each frame). So the
  catch-up cost is linear in the lag, also with a high or no `multi-master-ops-key-max-entries`. A hold ends at the
  first of these events:
  - No frame of the key came for 20 ms.
  - 500 ms passed.
  - The links brought half of `rreplay-pending-max-entries` frames (at most 65536) during the holds. The ACKs of a
    link wait for the key.

  Newer input of the links applies before a key on hold. A client command on the key applies it first, as for other
  pending keys.
- `mm_lsdb_retired`: records of old origin IDs that the nodes retired. Causes: a start without data, a new
  `multi-master-origin-id`, `MULTIMASTER FORGET`, or `mm-dead-node-timeout`.
- `mm_cover_unsynced`: 1 after a start without data, until the first full sync ends. The node claims no cover in this
  time.
- `mm_frame_clock`: the highest clock of a write of this node in the data (AUX `mm-frame-clock`, the
  `MVCCSTATE FRAME` records of the AOF). A load of a save of an older version without it takes the clock of the data.
- `mm_ops_batches`, `mm_ops_batched`: input batches with late string frames. Also, the late frames that waited for
  the end of their batch (one rewind for each key).
- `mm_ops_scanned`: newer entries that late range writes and APPEND writes passed when they applied without a rewind.
  In a batch, these commutes stop at the cost of one rewind.
- `mm_ops_key_folds`: folds of a string key above `multi-master-ops-key-max-entries`.
- `mm_ops_kept_keys`, `mm_ops_kept_bytes`: the logs with partial writes that stay after `mvcc-tombstone-max-age` or
  `mvcc-tombstone-max-memory` passed them, because a peer can lack them. The bytes are an estimate, with the element clocks
  that stay for them. Both go to 0 when all nodes have the writes.
- `mm_ops_kept_dropped`: partial writes that left the logs above `multi-master-ops-keep-memory` while a peer could lack them.
- `mm_ops_late_applied`, `mm_ops_late_lost`, `mm_ops_late_unknown`: partial writes in merges that are older than the GC floor.
  The first are writes that the other node never had, and they applied. The second are such writes that are lost, or keys of
  which each node had such writes without a log. For the third it is not known if the other node had them, so they did not
  apply (see "A removed node that comes back"). The third also counts each key whose value lost a comparison with a different
  value, if it had old partial writes and it is not known if the other value has them.
- `mm_partial_held`: values that the last merge kept different on the two nodes, because it is not known which node has all
  writes (see "A node that comes back after a long outage").
- `mm_partial_newest_wins`: values where no node had all writes, so the newest write won and another write was lost.
- `mm_ops_folds_below_floor`: folds of a peer that did not apply because they are older than the GC floor of this
  node.
- `mm_stream_last_ids`: the writes that this node keeps to give each stream the last ID of the clock order after an
  old `DEL` (note 24). The GC removes them.
- `mm_ops_summed`: entries of the logs of partial writes that a full sync with merge applied or removed as one counter
  write. This applies to a run of counter writes of the same target.
- `mm_ops_key_folds_direct`, `mm_ops_peer_folds_direct`: folds of this node and folds of a peer that kept the newer
  entries of a string log without a rewind. This applies to a string without a TTL whose newer entries are plain
  partial writes. The value at the clock of the fold comes from their undo records on a copy. Other folds undo the
  newer half of the log and apply it again (100 ms and more at 100000 entries).
- `mm_ops_rewinds_direct`: rewinds of a string without a TTL whose newer entries are plain `APPEND`, `SETRANGE` and
  `SETBIT` writes. The node undoes them and runs them again on the value, without a command call for each entry.
  This takes about 0.04 us for each newer entry (before, about 1.6 us). The value, the log, and the AOF and replica
  records are the same as with the command calls. `DEBUG MM-OPS-REWIND-DIRECT 0` disables the direct path, for
  tests.
- `mm_ops_batch_rewinds_direct`: rewinds of the late writes of one key that came in one input batch (a catch-up
  brings them so). All these writes are plain `APPEND`, `SETRANGE` and `SETBIT` writes, as are the newer entries of
  the log. The node does one undo of the newer entries on the value, then runs all writes in clock order. The rewind
  makes one `MVCCSTATE OPSREWIND` record of the late writes. These rewinds also count in `mm_ops_rewinds_direct`.
  Before, such a batch ran each entry again with a command call. It also wrote the new undo record of each newer
  entry to the AOF.
- `mm_ops_rewind_records`, `mm_ops_rewind_replays`, `mm_ops_rewind_replay_errors`: with the AOF on, a direct rewind
  writes one record to the AOF (`MVCCSTATE OPSREWIND`). The size of this record does not depend on the length of the
  log. The record holds these items:
  - the late write, or the late writes of a batch of the key
  - the number of newer entries
  - a check of the result.

  Before, the rewind wrote the new undo record of each newer entry: about 140 bytes for each
  entry, 14 MB at 100000 entries. The AOF load has the same log and value, so it does the same rewind (a replay). It
  gets the same value and log. A replay error is a log in the AOF that is not the log of the node. The load then
  drops the log of that key and logs a warning. The record goes only to the AOF. The replicas and the peers get the
  frame and do the rewind.

  A node writes the records of each entry as before in these cases:
  - A slot export of the key runs.
  - A background iteration runs.
  - The AOF does not have all of the data (after a merge with changes, until the next AOF rewrite).

  A version before this record stops the AOF load at it. A version that reads only records of one late write stops
  at a record of a batch. Before a downgrade, run `BGREWRITEAOF` and wait for its end. The new base has the full
  logs. `DEBUG MM-OPS-DIGEST <key>` gives a hash of the log of a key, and
  `DEBUG MM-OPS-BYTES <key>` its allocated bytes, for tests.
- `mm_ops_emits_skipped`: rewinds that did not build the record of their key and its log, because nothing receives
  it. This is so when the AOF is off and no slot export or background iteration runs. The replicas and the peers get
  the frames, not this record.
- `mm_ops_lazy_free_entries`: entries that the GC or a fold removed from the logs and that wait to be freed. The node
  frees them before each sleep of the event loop, at most 1 ms in each turn.
- `mm_ops_lazy_frees`: tables of logs of partial writes and of GC marks (more than 64 entries) that went to the lazy
  free thread. Cases:
  - A full sync of a plain replica frees its old logs and GC marks as a whole. It uses the rule of its old data
    (`replica-lazy-flush`, always with `repl-diskless-load swapdb`).
  - A primary that disables multi-master frees them with `lazyfree-lazy-server-del`.
  - The logs of the keys that a flush removes follow the rule of the flush: `ASYNC`, `SYNC`, else
    `lazyfree-lazy-user-flush`. An `MVCCSTATE FLUSH` and a slot drop use `lazyfree-lazy-server-del`. A flush of all
    databases also frees the GC marks as a whole.
  - A large log (more than 64 entries) of a deleted or overwritten key follows the rule of the delete. The value
    follows the same rule (`UNLINK`, `lazyfree-lazy-user-del`, `lazyfree-lazy-server-del`).
  - The flush of a peer makes the entries of its logs old. A log that is all old goes in one step with
    `lazyfree-lazy-server-del` and counts here. Else the entries go to `mm_ops_lazy_free_entries`.
- `mm_ops_old_checks`: the freshness checks of the removal of the old entries of a log. The node does these checks
  after a replayed write of the full key or a replayed flush. The node does one binary search on the clocks of each log. Then it checks an element
  entry only where the clocks of its element decide.
- `mm_ops_tie_breaks`: the shared tie-breaks of the entries of the logs: one for each origin, and one for each pending
  full write. The logs that the lazy free thread frees keep their tie-breaks until the thread finishes.
  `DEBUG MM-OPS-CHECK` checks the count of each against the entries.
- `mm_ops_slot_dropped_frames`: pending late frames that the node removed without an apply after it lost the slot (a
  slot config update, an atomic slot migration). The node accepted these frames while it owned their slot. It deleted
  the keys of the slot. An apply of these frames would make the key again in a slot of another node. These frames go with
  `lazyfree-lazy-server-del`, at the next apply of the pending frames or with the slot drop of the MVCC state.

With `latency-monitor-threshold` above 0, a multi-master node also records the time of its own steps in
`LATENCY LATEST` and `LATENCY HISTORY`. So a slow client reply shows the step that stopped the event loop. Events:
- `mm-eventloop`: the longest stop of one turn of the event loop. This is the whole turn. Some turns have a step that
  polls the events itself, such as a load, a full sync with merge or a busy script. For such a turn, it is the
  longest time between two polls.
- `mm-eventloop-blocked`: the whole time of such a turn
- `mm-log-write`: the time of one turn in writes to the server log. The node writes the log in the event loop, also
  without multi-master. On a busy disk one line can stop the node for a second or more. Put `logfile` on another disk
  than the disk with the heavy writes. A link that fails tries again each second. With multi-master, the attempts that
  fail for the same reason write one line, then one line each minute with the number of the other attempts ("... more
  attempts failed after the last line"). The first line after the peer accepts the links again is "Connected
  multi-master peer forwarding link to ..." for a forward link and "PRIMARY ... accepts this node again" for the link to
  the primary. `loglevel verbose` shows each attempt.
- `mm-link-input`: the input of the peer and primary links in one turn
- `mm-pending-slice`: the pending keys at the start of a turn
- `mm-pending-client`: the pending frames that a client command applies first
- `mm-pending-module`: the pending frames that a read of the module API applies first
- `mm-gc-cron`: the GC step, with its parts `mm-gc-replica-ops`, `mm-gc-replica-lists`, `mm-gc-feed`, `mm-gc-fold`,
  `mm-gc-key-clocks`, `mm-gc-elems`, `mm-gc-lists`, `mm-gc-ops`
- `mm-switch-cron`, `mm-epoch-cron`, `mm-replication-cron`, `mm-content-cron`, `mm-flow-cron`: the other periodic
  steps
- `mm-sync-file-read`: a read of the temporary file of a full sync without a fork
- `mm-forkless-claim`: the wait of an internal write for a key that a forkless save writes
- `mm-merge-gap`: the time between two turns of the event loop in a full sync with merge
- `mm-merged-keys`: the step at the end of a merge that sends the changed keys to the plain replicas, or finds that they are too
  large for it
- `mm-aof-manifest`: the write and the fsync of the AOF manifest at the start of an AOF rewrite, with and without a
  fork. On a busy disk it can stop the node for a second. The same fsync occurs without multi-master, but there it has
  no event. If this event or `aof-write` is high, give the AOF a disk that no other program uses. At the end of an AOF
  rewrite, a multi-master node writes the manifest in a background thread. Until it is on disk,
  `aof_rewrite_in_progress` is 1 and the old AOF files stay. `appendonly no`, a full sync and a shutdown wait for it.

Without multi-master, these events do not occur.

Role output:

```bash
valkey-cli -p 6379 ROLE
valkey-cli -p 6380 ROLE
valkey-cli -p 6383 ROLE
```

`ROLE` of an active replica with more than one upstream is an array with one entry for each upstream:
`active-replica <host> <port> <state> <offset>`. With one upstream, it is one flat entry. `ROLE` shows the state and
the offset only for a connected link. Else it shows `none` and `-1`. The offset has the units of `offset=` of the
`master_<n>` lines:
- bytes for the primary of the stream (`master_host`/`master_port` of `INFO replication`)
- a replay ID (clock in microseconds) for the other upstreams.

The shape of the reply does not change, because clients parse it. Use `offset_unit=` of `INFO multimaster` to get
the unit.

Peers and origins as a typed reply, for tools, with no parse of the INFO text:

```bash
valkey-cli -3 -p 6379 MULTIMASTER PEERS
```

`MULTIMASTER PEERS` is a read command. It has the flags `loading` and `stale`, as `INFO` has. Its ACL categories are
`@slow @dangerous`, not `@admin`. The reply is a map with two fields. Integers are integers. RESP2 gives each map as a
flat array of field/value pairs.
- `links`: one map for each `master_<n>` line, in the same order, with the same values. INFO and the command use one
  function. Fields:
  - `host`, `port`, `state`, `active`, `origin`
  - `offset`, `offset_unit`, `last_io_seconds_ago`, `down_seconds`
  - `sync_in_progress`: 1 while the stream link loads a full sync, 0 on a peer link
  - `replay_fullsync_required`, `replay_fullsync_requests`, `repair_pending`
  - `replay_last_sent`, `replay_last_acked`, `replay_backlog`
  - `replay_tx_frames`, `replay_rx_frames`, `replay_ack_frames`
  - `replay_pending_frames`, `replay_pending_dropped`, `replay_lag_ms`
  - `replicates_from_us`, `links_to_us`
  - `clock_offset_us`, `clock_rtt_us`, `mm_clock_sent`
  - `clock_ahead_held_ms`, `clock_ahead_refused_ms` (note 4 of section 9)
  - the `mm_*_unsupported` flags

  The fields have the meaning of the `master_<n>` fields above.
- `origins`: one map for each `mm_origin_<n>` line: `id`, `direct`, `clock`, `cover`, `age`, `digest`, `retiring`.

With `multi-master no` (no `active-replica yes` and `multi-master yes` in the config), `MULTIMASTER` and each of its
subcommands do not exist. (Exceptions: `MULTIMASTER KEYINFO` exists on a plain replica of a multi-master node, see below, and `MULTIMASTER CLEARSTATE`
exists on a node that keeps states from before, see "Multi-master off and on again".) The reply is the reply of upstream Valkey to a command that it does not know:
`ERR unknown command 'multimaster', with args beginning with: ...`. This is also true in a transaction (`EXECABORT`),
from a script and from a module. A cluster node that has the config but is not active (a replica) gives
`MULTIMASTER PEERS requires multi-master yes`, as `MULTIMASTER FORGET` does. Example (node A of a mesh of 3, RESP3,
shortened):

```
1# "links" =>
   1)  1# "host" => "127.0.0.1"
       2# "port" => (integer) 7832
       3# "state" => "up"
       4# "active" => (integer) 1
       5# "origin" => "01186cffa8fbbe42fcdf685af99c33cb4cd405cb"
       6# "offset" => (integer) 2310
       7# "offset_unit" => "bytes"
       8# "last_io_seconds_ago" => (integer) 1
       9# "down_seconds" => (integer) 0
      10# "sync_in_progress" => (integer) 0
      ...
   2)  1# "host" => "127.0.0.1"
       2# "port" => (integer) 7833
       3# "state" => "up"
       4# "active" => (integer) 0
       5# "origin" => "8f3ab610c4a1d2bb3021301ac333fe5864d131d2"
       6# "offset" => (integer) 1797795697518182
       7# "offset_unit" => "clock"
      ...
2# "origins" =>
   1) 1# "id" => "01186cffa8fbbe42fcdf685af99c33cb4cd405cb"
      2# "direct" => (integer) 1
      3# "clock" => (integer) 1797795705545966
      4# "cover" => (integer) 1797795705545966
      5# "age" => (integer) 1
      6# "digest" => "match"
      7# "retiring" => (integer) 0
   2) ...
```

Cross-write validation:

```bash
valkey-cli -p 6379 SET mm:key from-A
valkey-cli -p 6380 GET mm:key

valkey-cli -p 6380 SET mm:key from-B
valkey-cli -p 6379 GET mm:key

valkey-cli -p 6383 SET mm:key from-C
valkey-cli -p 6379 GET mm:key
```

Replica validation:

```bash
valkey-cli -p 6381 GET mm:key
valkey-cli -p 6382 GET mm:key
valkey-cli -p 6384 GET mm:key
```

### Why a value won

`MULTIMASTER KEYINFO <key> [<element> | <path> <field>]` shows the clock and the origin of the last write of one key in the selected
database. Of two writes of a value, the write with the higher clock wins. Example: node A (origin `1a3af067...`) sets
`user:1`, then node B (origin `b1094ac6...`) sets it, then A gives it a TTL. The reply of A:

```
$ valkey-cli -3 -p 6379 MULTIMASTER KEYINFO user:1
 1# "exists" => (integer) 1
 2# "expired" => (integer) 0
 3# "type" => "string"
 4# "clock" => (integer) 1798502989331276
 5# "time" => (integer) 1798502989331
 6# "origin" => "1a3af0673a245aca1679bd3d93a08a73897f7aee"
 7# "local" => (integer) 1
 8# "tombstone" => (integer) 0
 9# "value_clock" => (integer) 1798502989126777
10# "value_origin" => "b1094ac6c4bec05c61d5d8f5a8c27c57cf31b0e5"
11# "ttl_clock" => (integer) 1798502989331276
12# "reset_clock" => (integer) 1798502989126777
13# "flush_clock" => (integer) 0
14# "elements" => (integer) 0
15# "partial_clock" => (integer) 0
```

The last write is the TTL write of A (`clock` = `ttl_clock`), and the value is from B (`value_origin`). Get the origin ID
of each node from `mm_origin_id` of `INFO multimaster`.

- `exists`, `type`: as `EXISTS` and `TYPE`. `expired`: 1 if the TTL of the key ended and this node did not delete it yet.
  Then `exists` is 0, `tombstone` is 0, and the clocks are the clocks of its last writes.
- `clock` (microseconds), `time` (the same time in milliseconds), `origin`: the last write of the key, also a partial write
  (`INCR`, `APPEND`), a list write or a TTL write. `local`: 1 if the origin is this node. `origin` is empty if it is not
  known, for example after the expire of a key.
- `tombstone`: 1 if the key does not exist and has a clock: a write that is older than the clock does not bring it back. The
  tombstone GC removes the clock, then `clock` is 0. A flush does not leave a tombstone for each key: see `flush_clock`.
- `value_clock`, `value_origin`: the last write of the value. `ttl_clock`: the last write of the TTL (a write of the full key
  such as `SET` also writes it). `reset_clock`: the last write or expire that replaced the full key. `flush_clock`: the
  last flush of the database, or of the slot in cluster mode. Each clock is 0 if it is not known.
- `elements`: the number of elements (hash fields, set and sorted set members, stream entries, fields of a path hash) with
  their own clock, also the deleted ones.
- `partial_clock`: not 0 if this node removed the key without a delete (an eviction, a script or a module that did not
  replicate its delete). The key can lack the writes that are older than this clock, also if a later partial write
  (`INCR`, `HSET`) made it again. Such a missing key is no tombstone. The next merge with a peer that has the key brings
  the older data back, and the clock is 0 then. A write of the full key, a delete, an expire and a flush also set it to 0.
  It is also not 0 for a key that waits for a repair because an old delete or overwrite did not apply (`mm_ops_in_doubt`).
- With `<element>` (a hash field, a set or sorted set member, a stream ID), or `<path> <field>` for a path hash (`PHSET`):
  `element_exists`, `element_clock`, `element_time`, `element_origin`, `element_local`, and
  `element_ttl_clock` (the last field TTL write, 0 if the last write of the field is newer). A deleted element has
  `element_exists` 0 and its clock. An element without its own clock has the reset clock of the key.

All nodes give the same clocks for a key after they have the same writes, except `local` and `partial_clock`. A difference that stays shows
which node did not get a write. The command only reads: it does not delete an expired key and does not change its idle
time. It needs read access to the key (`+multimaster|keyinfo %R~<pattern>`). In cluster mode it gives `MOVED` as other
commands with a key. It also runs on a replica of a multi-master node. For a list it reads all elements with their own
clock, so it is slow on a list with millions of elements.

## 8) Useful ops

```bash
valkey-cli -p 6379 REPLICAOF ADD 127.0.0.1 6380
valkey-cli -p 6379 REPLICAOF REMOVE 127.0.0.1 6380
valkey-cli -p 6379 REPLICAOF NO ONE
valkey-cli -p 6379 MULTIMASTER ADD 127.0.0.1 6380
valkey-cli -p 6379 MULTIMASTER REMOVE 127.0.0.1 6383
valkey-cli -p 6379 MULTIMASTER FORGET <old-origin-id>
valkey-cli -p 6379 INFO multimaster | grep mm_auto_mesh
valkey-cli -p 6379 CONFIG SET multi-master-no-forward yes
valkey-cli -p 6379 CONFIG SET multi-master-no-forward no
```

### A restart while the primary is down

In a mesh, the primary of a node also has that node as upstream. If the primary is down and the replay queue is full, the
node takes client writes: the queue drops the oldest frames, and the primary gets all data with a merge when it is back.
If the primary does not have the node as upstream, the writes get `MMQUEUEFULL`.

- The node keeps this fact in `repl-masters.local` in its dir, with a line `links <port> <0|1> <0|1> <host>` for each such
  upstream. The two values are `links_to_us` and `replicates_from_us` of the `master_N` line in `INFO multimaster`. So a
  restart does not change the behaviour, with an RDB or an AOF, and also after a crash.
- After an upgrade from an older version, the file has no such line until the node sees the link of the upstream, about
  one second. If the upstream is down at the upgrade, the node rejects writes when the queue is full, as before. The
  same is true if the file is lost.
- If the upstream comes back without this node in its upstreams, the flags go to 0 after 60 seconds.

### Load an RDB of a node in isolation

The RDB of a multi-master node has its upstreams and the state of its links (`repl-master-N`, `repl-runtime-N`).
The file `repl-masters.local` in its dir also has the upstreams. A server that loads a copy of the RDB connects to
the peers of that node.

To load the RDB without links, start the server with an explicit `replicaof no one`. Put it in the config, or use
`--replicaof no one` on the command line. The node then starts without upstreams, as after `REPLICAOF NO ONE`, and
removes `repl-masters.local` from its dir. The log shows
"\"replicaof no one\" in the config: the node starts without the upstreams of ...". The data, the key clocks and the
other multi-master state of the RDB load as usual.

- Use a copy of the files and a free port.
- If the copy can join a mesh later, give the copy another `multi-master-origin-id`.
- Before a further step, check `INFO replication` (`role:master`, no primary host) and `MULTIMASTER PEERS`.

The rule applies at each start while the line is in the config. At run time, `REPLICAOF ADD` adds upstreams as usual.

```bash
cp /data/a/dump.rdb /tmp/evidence/dump.rdb
valkey-server --port 7851 --dir /tmp/evidence --active-replica yes --multi-master yes --replicaof no one
```

### A node that comes back after a long outage

While a node is down, its peers keep a tombstone for each deleted key. They keep it also after `mvcc-tombstone-max-age`,
as long as a node can lack the delete and the memory has room: `mvcc-tombstone-max-memory`, or 64 MB of tombstones if it
is 0 (a tombstone uses about 40 bytes and the name of the key). With the tombstones the result is exact: a write that is
older than the delete does not bring the key back, also a write that only the node that was away has.

While a node keeps such tombstones, the check of the full digest at the same progress can wait until the node that is
away comes back: if a peer already removed the clock of a newer deleted or evicted key, the two nodes can have different
tombstones, and that is not a divergence.

Above the memory limit the tombstones go. When the node comes back then, it still has the deleted keys. The merge
finds these keys: each node knows up to which clock it has all writes of each origin (`data_cover=` on `mm_origin_N`; in
cluster mode, clock ranges for each origin). If a peer had each write of a key, does not have the key, and its GC removed
the tombstones of that time, then the peer deleted the key.

The same test applies to each element of a hash, set, sorted set, stream, path hash or list, if the key has a write that
the peer never had. The elements that the peer deleted go, and the new elements stay. This is so after a delete of the
full key, and after `HDEL`, `SREM`, `ZREM`, `XDEL`, `LREM` and the like. All nodes need this version: with an older node,
such a key comes back with its old elements. A plain replica of an older version answers an error to
the removes of elements (`MVCCSTATE ELEMREM`) and keeps the old elements: upgrade the replicas before their primary.

A key that only partial writes made (`INCR`, `INCRBYFLOAT`, `APPEND`, `SETRANGE`, `SETBIT`, `PFADD`, `HINCRBY`,
`HINCRBYFLOAT`, `ZINCRBY`) has no clock of its own. The nodes compare their data all the time (`mm_digest`). Such a key is a
delete if the nodes had equal data before the outage, and the peer has all writes that no clock shows. If one of the
two nodes has no such proof, all these keys stay.

**What a silent node holds.** A node that is silent for longer than `mvcc-tombstone-max-age` can come back, and it lacks the
writes after its last frame. So the other nodes keep these for it, also before `mm-dead-node-timeout` removes it, and in a
mesh of 2 nodes:

- The logs of partial writes that the age passed, up to `multi-master-ops-keep-memory` (default 64 MB).
  Above it, each key whose partial writes left the log keeps a mark of about 130 bytes (`mm_ops_gc_marks`), also above
  `mvcc-tombstone-max-memory`, until no peer can lack them. Without it, a merge can count an `INCR` two times.
- The records of the elements of hashes, sets, sorted sets and streams, up to half of `mvcc-tombstone-max-memory`, or 64 MB
  if it is 0.

With the default values this is at most about 128 MB on each node. Above a limit, the oldest state goes, and the cases "In
doubt" below apply. The tombstones of deleted keys do not wait for this node. The log has `MM GC: origin ... can come
back`. The hold ends when the node is back and its writes are here. If the node is gone for good, run
`MULTIMASTER FORGET <origin-id>` on one node. In cluster mode the hold ends when no link goes to the node.

- The peer does not add such a key (`mm_away_keys_refused`) or element (`mm_away_elements_refused`).
- The node that came back removes it. First it saves an RDB with all its data in its directory:
  `mm-removed-<start of the origin ID>-<time in ms>.rdb`. This is also so if the GC of the peer ran again just before the
  merge. The log has the name and the number of keys. If the save fails,
  the keys stay and the node tries again after one minute. The node does not delete these files: delete them when you do
  not need them.
  Until the removal, the node keeps the clocks and the partial writes of these keys longer than `mvcc-tombstone-max-age`,
  also above `mvcc-tombstone-max-memory`. A flush of these keys or `mm-remove-deleted-keys no` ends this at once.
- INFO multimaster: `mm_away_keys_removed`, `mm_away_elements_removed`, `mm_away_keys_pending` (keys that wait for the
  save, also those that lose only elements), `mm_away_saves`,
  `mm_away_save_errors`, and `mm_data_cover_gaps` (clock ranges for which a missing key of this node proves nothing).
  `mm_data_cover_compared`: 1 if this node had equal data with all members after its last such range (a few seconds after
  the links are up). It is for keys that only partial writes made.
  `mm_away_missed`: 1 if this node merged from a node that still had such keys to remove (three or more nodes or
  clusters). This node can then have the same keys. Its next merges are full, and the first one that shows the deletes ends this:
  a merge from the node that deleted the keys, or from a node that removed them. A restart does not end it. The node that
  deleted the keys does not get this state, except after a crash in which it lost its own deletes. In cluster mode the node
  does not know which node made the deletes, so only a merge from a node without this state ends it.
  With `mm-divergence-repair no`, that merge comes only when a link to one of the nodes comes back.
- In cluster mode, each primary does this for its slots, and the files are on the primaries of the cluster that came back.
  In place of `mm_data_cover_gaps`, INFO has `mm_cluster_known_origins` and `mm_cluster_known_ranges` (the origins and the
  clock ranges that this node had completely), `mm_cluster_known_floor` (missing keys with a clock up to it prove nothing),
  `mm_cluster_known_base` (the data up to it can have writes of an unknown origin) and `mm_cluster_known_slots_gained`
  (slots that this node got after its start).
  `mm_cluster_known_moves`: the number of slot migrations to this node for which the last owner also sent which writes it
  had. With it, the deleted keys of a moved slot stay deleted too (see the list below for the limits). A node keeps the last
  16. One goes earlier when the node itself has the same proof. The node gets a proof with the full merges that come more than
  60 seconds after the move, one with each peer node. This is also so for a slot that moved without that information: its
  deleted keys can come back in the first outage after the move, but not in the later ones.

In doubt, the key stays on all nodes:

- **A write that only the node that came back has stays.** The nodes cannot know if the key is new, or if another node
  deleted it later. So a key that was written on the node during the outage and deleted on another node after that can
  come back on all nodes, if the other node has no tombstone of it. With `mm-divergence-repair yes`, the nodes end with the same data in each case.
- A node that evicted keys, that ran a script with `server.set_repl(server.REPL_NONE)` that wrote, that lost data in a crash, that started from an AOF without a clean shutdown, or that had
  multi-master off: its missing keys up to that time are not deletes.
  If a peer later writes such a missing key with a command that does not make a key (`EXPIRE`, `PERSIST`, `HDEL`, `SREM`,
  `LPOP`, `LTRIM` and the like), the time of that write counts in place of it. The key stays on the peer, and a repair
  brings it back with its TTL. But a key that the node really deleted before that write can then also come back after a
  long outage. With `mm-divergence-repair yes` this time is short: the repair brings the lost keys back.
  A merge brings the evicted keys back, also lists, with the writes that the node got after the eviction. A key that a
  partial write (`INCR`, `APPEND`, `HSET`, `SADD`, `XADD`) made again on such a node has only the newer part of the data:
  in a merge the other node gives the older part. The same is true for elements that such a script removed (`HDEL`, `SREM`,
  `ZREM`, `XDEL`, `LREM`, `SPOP` and the like) and for its `FLUSHDB` and `FLUSHALL`. A `DEL` or
  `UNLINK` on a node that evicted the key replies 0 (the node does not have the key), but it deletes the key on the other
  nodes. After the tombstone GC removed the state of the key, or for a key that the node never had, it deletes nothing.
- The old elements of a key that got a new element during the outage, if the GC of the returning node also removed the
  clocks of its elements before the link came back (`mvcc-tombstone-max-age` or `mvcc-tombstone-max-memory` on that
  node), and the node has no record for them. When this GC removes the clocks of a hash, set, sorted set or stream, it
  keeps a small record for the key, until all nodes have the writes. With the record, the deleted elements stay deleted.
  The record also decides for a write that comes after the GC: it applies if it is newer than the last write or remove of
  its own element. Without the record it must be newer than the newest element clock that the GC removed from the key.
  A late `DEL` of the key removes the elements that are older than it and keeps the newer ones. A late `HSET` that is
  older than an `HEXPIRE` of the field gives the field its value, and the field keeps the TTL. With `mm-set-conflict
  add-wins`, a late `SREM` removes a member only if it saw the last add of it. The record has times in milliseconds: for
  two writes in the same millisecond, the nodes can end with different data until the repair.
  A late write of the full key (`RESTORE ... REPLACE`, `COPY`, `RENAME`, `SUNIONSTORE`, `ZUNIONSTORE` and the others)
  applies in the same way: the elements that are older than it go, and the newer ones stay with their newer field TTLs.
  A key that a node deleted has no record, but its tombstone. Only if the tombstone went above the memory limit, a late
  write that is older than the delete makes the key again on that node.
  The records use at most half of `mvcc-tombstone-max-memory`, or 64 MB if it is 0. Above that, keys get no record, and their old elements stay
  (`mvcc_element_records_refused`). The same is true while the node is above `mvcc-tombstone-max-memory` and the writes
  are faster than the GC for more than 3 seconds. Both nodes need a version with these records.
  For a list, only elements that an `LSET` can have changed stay. On a node that started from an AOF of an older version,
  all old elements of such a list stay. Consumer groups of a deleted stream that got a new entry stay too.
- A partial write (`INCR`, `APPEND`, `HINCRBY`, `ZINCRBY`) that only the returning node has: the key or the element stays,
  with its full value. The other elements of the key can go. If the peer deleted all of the key, the value has also the part
  from before the delete.
- A key with a partial write of the returning node that its GC removed from the log before the link came back, if the
  delete or the overwrite of the peer (`DEL`, `UNLINK`, an expire, `FLUSHDB`, `FLUSHALL`, `HDEL`, `ZREM`, `SET`, `HSET`,
  `ZADD`, `RENAME` and the like) comes from the queue of the peer. The node cannot put the partial write on top of the
  older delete, so it does not apply the delete. It keeps the key, counts it in `mm_ops_in_doubt` and logs a warning.
  The nodes are then different until the repair of the divergence gives the key the value of the peer, with the delete
  and the partial write. Keep `mm-divergence-repair yes`: with `no` the difference stays, and only `mm_status` shows it.
  This occurs only for partial writes above `multi-master-ops-keep-memory` (`mm_ops_kept_dropped`): the others stay in the
  log. If the queue of the returning node lost such a partial write too, the newest write wins and the other one is lost.
  Example: `k` is 1, one node does `SET k 100`, and the other node then does `INCRBY k 5`. Up to the limit both nodes
  get 105. Above it they get 6: the partial write is newer, so the `SET` is lost. A log warning names the limit.
  To choose the size, use about 600 bytes for each key that gets partial writes while a peer is away. For example,
  1 million such keys need about 600 MB. One key uses at most 1/8 of the limit.
- Above the limit, with 3 or more nodes, the merge of two nodes can not always tell if a third node has all writes. Then each
  node keeps its value, and `mm_partial_held` counts it. The values stay different until a node with all writes merges, or
  until no third node can have them, but at most 1 hour. Then the newest write wins (`mm_partial_newest_wins`).
  A third node with all these partial writes in its log keeps them in that time, in the limit of
  `multi-master-ops-keep-memory` of that node, and gives the exact value when it merges.
- A partial write in the limit of `multi-master-ops-keep-memory` applies after the overwrite of the peer, also if its frame
  was lost: `SET k 100` on one node and a later `INCRBY k 5` on the other node give 105. All nodes need a version with this
  limit. If the tombstone GC of the peer removed the clock of a deleted key or element, or of an expired hash field, the
  value has also the part from before the delete.
- A key with an expire, or with a log of partial writes, whose last clock does not name a write of an origin.
- A key that only partial writes made, if it has a TTL, if a node was not equal with all members before the outage
  (`mm_data_cover_compared:0`, for example when a third node was down too), if one of the two nodes got or lost data without
  a frame after that (an eviction, a write of a script with `REPL_NONE`), or if one of the two started from an AOF without
  a clean shutdown. A clean restart keeps the proof.
- A key that was written less than about one second before the links went down.
- In cluster mode with three or more clusters, also if a cluster was removed from `multi-master-peers` and comes back: a node
  that got data of unknown origin (a start from an AOF without a clean shutdown, a new primary, a merge from an older version)
  must first merge with each of the two nodes. The same if a slot of a node has no owner in one node of the other cluster (the
  clusters divide the slots in different ways), or if one of the two nodes has a version without this check.
- A peer with an older version: no key is a delete without its tombstone. There a deleted key can come back on all nodes
  after the tombstones are gone.
- Cluster mode: the keys of a node that became a primary (a failover), and the keys of a slot that moved, in one of the
  clusters during the outage. A slot that moved with `CLUSTER MIGRATESLOTS` in one of the clusters has no such
  limit. But its keys stay if the slot moved a second time during the outage, if the last owner had lost
  frames that were not repaired yet, if one of the nodes has an older version, or if a key has only partial writes
  (`INCR`, `HINCRBY`). The same for writes that came through a writer replica or through another cluster.
  After the merges that follow, later deletes are found again. After a failover with three or more clusters, this needs a
  merge between each pair of clusters.

**One case looks like a delete but is not:** a module that removes a key on one node only, without replication
(`ValkeyModule_DeleteKey`, or `ValkeyModule_Call` without `!`). The key can then go on a node that comes back after a long
outage. A call with `!` and `R` (not to the replicas) is safe, as the script.

`mm-remove-deleted-keys no` (default `yes`, `CONFIG SET` works) turns this off. A merge needs `yes` on both nodes: with
`no` on one of them, the deleted keys come back on both. Set the same value on all nodes, else the result depends on the
pair of nodes that merges first. With `no`, the deleted elements
of a key also come back. When you set `no`, the keys that wait for the save or the removal stay. The peers take
them back in the repair of the divergence, so keep `mm-divergence-repair yes`. When you set `yes` again, the keys that
are missing at that time are not deletes.

### A removed node that comes back

After `REPLICAOF REMOVE`, `MULTIMASTER FORGET`, or the remove of its cluster from
`multi-master-peers`, the other nodes keep nothing for the node. The rule is the same for each of these commands: **a removed
node comes back with an empty data directory.** Stop it, move its RDB, AOF and `*.local` files away, start it, and add it.
Do not use `FLUSHALL` for this: a flush is a write, and the other nodes can get it.

If the node took writes that you need, you can add it with its data. The nodes then do this:

- Full writes (`SET`, `HSET`, `SADD`, `RPUSH`, `XADD` and the like) merge as after an outage.
- `INCR`, `INCRBYFLOAT`, `PFADD`, `HINCRBY`, `HINCRBYFLOAT` and `ZINCRBY` of the time apart apply one time, if the nodes can
  prove that the others never had them (`mm_ops_late_applied`).
- `APPEND`, `SETRANGE`, `SETBIT`, `BITFIELD` and `INCREX` apply if no other node has a newer partial write of the same key.
  Else they are lost (`mm_ops_late_lost`, and a warning in the log).
- Older partial writes of the node are also lost if the others folded the log of the key after them
  (`multi-master-ops-key-max-entries`). If the logs of both sides are gone, only the writes of one side stay in the key. Both
  cases count in `mm_ops_late_lost`.
- Without a proof, partial writes that are older than the GC floor do not apply (`mm_ops_late_unknown`, and a warning in the
  log). Examples: a node of an older version, a node that starts from a truncated AOF, or a write that is older than a write
  of a full value in the time between a merge and the end of its AOF rewrite, on a node that crashed in or after that time.
- A node that never had writes of an origin is a proof too. So the writes of a new node from before its join apply one time,
  also if the other nodes got newer writes of it before the merge, and after a `MULTIMASTER FORGET` of their node.
- Two nodes that use `APPEND` (or another command of the third point) on the same key at the same time apart can still lose
  the older writes: they apply only in the order of their clocks. The data is equal on all nodes, and `mm_ops_late_lost`
  counts them on the node that merged. Use a counter, a set, a list or a stream for data that each node adds to.
- Update all nodes before you add a removed node. With a node of an older version in the mesh, the partial writes of the time
  apart can be lost, and that node does not count or log it. The nodes still end with the same data, and the repair stops.
- A key that the others deleted can come back, if the node also wrote it (see "In doubt" in "A node that comes back after a long outage"). In cluster mode with three or
  more clusters, a deleted key can also come back if the node did not write it.

### A node that is gone

A node that stops for ever stays a member of the mesh, and the GC by progress waits for it. After
`mm-dead-node-timeout` seconds (default 86400, 0: off, minimum 10, `CONFIG SET` works) without a sign of the node, the
other nodes remove it. No command is necessary. This does what `MULTIMASTER FORGET` does, on all nodes.

A sign of a node is one of these:

- A frame or a heartbeat of the node, also by relay.
- A new link-state record of the node. Each node sends its record to the mesh each second, and each node relays it.
- A link of a live node to the node that is up. This includes a node that is stopped (`SIGSTOP`) while its connections
  stay open.

A node removes another node only if all these conditions are true:

- This process got no sign of the node for the full time.
- For the full time, this process also had a live link state with a strict majority of the members. The silent node
  counts as a member. The two sides of a network cut cannot both have it. The time starts again when the majority comes
  back.
- Each connected member sends a link state of this version. While a node of an older version is connected, no node is
  removed.
- This process has a link-state record of the node. If all nodes restarted after the node stopped, no node has it: use
  `MULTIMASTER FORGET`.

| Nodes | Silent nodes that can be removed at the same time |
| --- | --- |
| 2 | 0: there is no majority without the other node |
| 3 or 4 | 1 |
| 5 or 6 | 2 |

A restart of a node starts its time again, but not the time of the other nodes. A stop of the process, a sleep of the
host or a step of the clock does the same (from 4 to 60 seconds, a quarter of the timeout).

- Set the timeout longer than the longest restart, load of the data and maintenance of a node. A node that loads its data
  gives no sign.
- Set the same value on all nodes. The node with the shortest time removes the node for the whole mesh, also for nodes
  with 0.

The configured address of the removed node stays. The other nodes try to connect to it, and their replay queues for it
stay in their limits. If the node comes back, it is a member again, as after a long outage: it keeps its data, its own
writes go to the other nodes, and keys that were deleted stay deleted (see "A node that comes back after a long outage").
Two differences after the removal:

- The tombstones of deleted keys go by progress, so also the newest ones. A key that only the returning node wrote after
  the cut, and that another node deleted later, can come back.
- The element clocks (hashes, sets, sorted sets, streams), the list state and the logs of partial writes (`INCR`,
  `APPEND`) go only by `mvcc-tombstone-max-age`. Without them the writes of the returning node to such keys are lost.
  This ends when the node is back. If the node is gone for good, run `MULTIMASTER FORGET <origin-id>` on one node
  (`mm_dead_node_last_removed`) and `REPLICAOF REMOVE` of its address on each node.

`INFO multimaster`:

- `mm_dead_node_members`, `mm_dead_node_live_members`: the members that this node knows, and those with a live link
  state (this node included).
- `mm_dead_node_silent`: nodes that are silent for the timeout and that this node did not remove.
- `mm_dead_node_removed`, `mm_dead_node_last_removed`: the removals that this node made. On the other nodes, the
  log line is `origin ... is retired`.
- `mm_dead_node_refused`: silent nodes that this node did not remove because it had no majority or no record. The log
  tells the reason.
- `mm_dead_node_can_return`: removed nodes that did not come back.

#### In cluster mode

If a replica takes over, or if `CLUSTER FORGET` removes a node that has no slots, the peer clusters stop to wait for the
old node some time after `repl-timeout` (10.1). `mm-dead-node-timeout` is for the other case: a primary fails, no replica takes
over, and its slots stay with it. Until its removal it costs this:

- The tombstones of its slots stay, in all clusters.
- The nodes with a link to it keep a queue for it. The clock that these nodes send to all other nodes stops, so
  the tombstones of other slots also stay.
- A new primary that must also reach the dead node does not complete its repair (`mm_restart_repair:2`).

Cluster mode has no link state. The proof comes from the cluster of the silent node. A node removes a primary of a peer
cluster only if both conditions are true for the full time:

- This node got no sign of it: no link in the two directions, no frame, no heartbeat, no relay claim.
- Each read of `CLUSTER NODES` from the peer cluster shows the primary with the flag `fail`, and shows more than half of
  the primaries with slots connected and not failed. An isolated primary refuses writes, because it does not see that
  majority. This node reads it at least each 15 seconds while a link is down. If it gets no answer for longer than a
  quarter of the timeout (4 to 60 seconds), the time starts again.

Each node with a link to the dead node decides alone. The tombstones of a slot go when all other owners of the slot
agree. The removed node keeps its slots and its address. When it comes back, it is a member again: it merges from the
owners of its slots, they merge from it, and its writes stay. The two differences after the removal (above) are also
true here.

Not removed (`mm_dead_node_refused`, the log tells the reason):

| Case | What to do |
| --- | --- |
| A complete peer cluster is silent. It can be alive behind a network cut | If it is gone, remove it from `multi-master-peers` on all nodes |
| A primary of a cluster with 1 or 2 primaries, or a standalone peer node | As above, or start the node again |
| More than half of the primaries of a cluster failed | Repair that cluster |
| Clusters in a chain (a cluster relays): the node is removed and its queue goes, but the tombstones of its slots go only by `mvcc-tombstone-max-age` | Give its slots to another node |
| After a restart or a failover of this node while the other node was already down: as in a chain, because this process does not know if the node relays | Give its slots to another node |

In cluster mode `mm_dead_node_members` and `mm_dead_node_live_members` are the primaries with slots, and the live ones,
in the last read of `CLUSTER NODES` for a link that is down (0: no such link). `mm_status` stays `degraded` while the node
is away. `MULTIMASTER FORGET` does not operate in cluster mode. If the node is gone for good, give its slots to another node
of its cluster. That also ends `mm_dead_node_can_return`.

If this node restarts while a peer node is down, it does not know which writes of that node it lacks. Until the link to the
node is up, or the node is removed, the element clocks, the list state and the logs of partial writes go only by
`mvcc-tombstone-max-age`. A cluster of `multi-master-peers` whose slot map was not read since the start of the process does
the same, so remove a cluster that is gone from `multi-master-peers`.

### Memory of a node with maxmemory

A multi-master node obeys its `maxmemory`, also when it has a primary (each node of a mesh has one). It evicts keys with
its `maxmemory-policy`, or its clients get OOM with `noeviction`. `replica-ignore-maxmemory` has no effect on it. That
setting operates as in upstream Valkey on a replica in cluster mode and on a plain replica of a multi-master node: with the
default `yes`, the replica does not evict.

**Before an upgrade:** in an older version, a node with a primary ignored `maxmemory` with the default
`replica-ignore-maxmemory yes`. If `maxmemory` is set on such a node, compare it with `used_memory` first. After the
upgrade, a node above its `maxmemory` starts to evict keys at once, or gives OOM to client writes with `noeviction` (the
default policy). The writes of the peers still come in. Set a sufficient `maxmemory`, or `maxmemory 0`, before the
upgrade.

Three parts of the multi-master memory do not count for `maxmemory`, as the output buffers of the replicas. An eviction
cannot free them, so a node must not remove keys for them:

- The frames that wait for the peers (`mm_queue_memory`). Each upstream has one queue. A queue is full at
  `rreplay-pending-max-entries` frames or at `rreplay-pending-max-memory` bytes, the lower of the two.
- The output buffers of the links to the peers. When a link connects again, it gets a copy of each frame of the queue at
  once, and the queue keeps the frames until the peer confirms them. So for that time the frames use the memory two
  times, also when the peer is slow or refuses the link. `mem_not_counted_for_evict` includes these buffers.
  The limits for clients (`maxmemory-clients`, `client-output-buffer-limit normal`) are not for the links between the
  nodes, and their memory evicts no other client. `mem_clients_normal` includes it. Before, a link with a queue above
  one of these limits closed at each connect, and the peer did not get the writes.
- The keys of the open epochs of the convergence check (`mm_epoch_memory`). While a peer is down, no epoch closes for up
  to 30 seconds, and each epoch keeps the keys that were written. There are at most 4 epochs with 1000000 keys each. An
  entry uses about 80 bytes with a short key name.

Plan the memory of the host with this sum:

`maxmemory` + 2 x number of upstreams x `rreplay-pending-max-memory` + `mm_epoch_memory` + output buffers of the replicas

`mm_queue_memory_max` shows the number of upstreams x `rreplay-pending-max-memory` for the current upstreams. An upstream that gets the frames of a removed
upstream can use the limit two times, and in cluster mode each peer cluster has one more queue. `mm_queue_memory_max`
includes these. Each queue always keeps its last frame, also if this frame alone is larger than the limit.

A frame uses the size of the command plus about 100 to 400 bytes. For a value of 1000 bytes, this is about 1400 bytes.
So 50000 frames of 1000 bytes use about 70 MB, and the limit of 256 MB applies first only for values of more than about
5 KB. Without `maxmemory`, the automatic limit in bytes is off.

At each of the two limits the same occurs: the node drops the queue of a peer that is down, `replay_fullsync_required` is
1, and the peer gets the data with a merge when it is back. If the peer is the primary of this node and does not have
this node as upstream, the node keeps the queue and rejects client writes with `MMQUEUEFULL`.

The clocks of deleted and evicted keys (tombstones) count for `maxmemory`. They stay until all peers are in sync or until
`mvcc-tombstone-max-age`. So in a long outage of a peer they take the place of keys: about 110 bytes for each evicted key
with a short name. `mvcc-tombstone-max-memory` limits them.

The clocks of evicted keys also have a limit of their own, with no config: 5 percent of `maxmemory`, not with
`noeviction`. Above it, the oldest ones go first. The clocks of deleted keys never go for this limit. What to know:

- The clocks of the last 2 seconds stay. A node that evicts very many keys in 2 seconds can be above the limit in that time.
- For each hash slot (`CLUSTER KEYSLOT`, also without cluster mode), the node keeps the newest time of a clock that went.
  It refuses a late write that is not newer than this time, for a key that it does not have and that has no clock: the
  key stays a cache miss, and never gets an old value or a part of a value. The write goes to the other nodes as before.
- The node cannot know if it ever had such a key. Example with an `allkeys-*` policy: node P is cut off for 1 hour and gets
  `SET new:1 x`, and node A evicts keys in that hour. When P is back, `new:1` can stay missing on A, if A removed a newer
  clock in the slot of the key. For a cache this is a miss, as after an eviction. A new write of the key on a node brings
  it back, or a merge of all keys. The repair of a divergence is such a merge, but it does not start while the pair has
  `digest=evicting`.
- With a `volatile-*` policy a key without a TTL never goes, so it must not stay missing. The same is true for each key with
  `noeviction` or `maxmemory 0`. When such a late write was refused, the node gets all keys of the peer with one merge, also
  with `mm-divergence-repair no`. The merge starts when the peer has all older writes that this node had, so it brings no
  old value. A third node that is down and new writes do not delay it. In cluster mode, or with a peer of an older version,
  it waits while a third node is down until the two nodes have the same frames at one moment. The time to the next merge
  of this kind is at least 60 seconds, and longer each time (at most 64 minutes). After a restart, a node that removed such
  clocks before does one merge from each peer.
- Another merge (lost frames, a first contact) can bring such a key back with the value of the other node, which can be
  older than the evicted value.
- INFO multimaster: `mm_evicted_clocks_memory` (an estimate of the bytes in use), `mm_evicted_clocks_removed`,
  `mm_evicted_late_refused`, and `mm_evicted_late_merges` (the merges for keys that this node does not evict).
- In a slot migration, only a target with this feature gets the times. An older target can take such a late write.

The clocks of deleted keys can stay longer than `mvcc-tombstone-max-age`: until each peer that can lack the delete is back
(see "A node that comes back after a long outage"). They use about 50 bytes for each key with a short name, and at most
`mvcc-tombstone-max-memory`, or 64 MB if it is 0. A node with `maxmemory` evicts keys to keep them. For a small
`maxmemory`, set `mvcc-tombstone-max-memory` to a value that is a small part of it, for example 5 percent. A peer that does
not come back also keeps this memory in use: remove it from the mesh. The clocks of evicted keys always go at
`mvcc-tombstone-max-age`.

### The convergence check with evictions

Each node evicts keys for its own `maxmemory`, and an eviction does not go to the peers. So two nodes that evict have
different keys, and their digests are different. A repair cannot correct this: a merge brings the evicted keys back, and
the next evictions remove other keys. So the check does not confirm a divergence, and starts no repair, while one node
of the pair evicts. `mm_status` stays `ok`, the pair has `digest=evicting`, and `mm_evicting_origins` is not 0.

**Limit:** while a pair has `digest=evicting`, the check does not find a real difference of values between the two nodes.
The merges for lost frames, for a restart and for a new peer work as before.

The state of a pair starts with an eviction. It ends in one of these cases:

- The digests are equal again.
- The node cannot evict any more: `maxmemory 0` or `maxmemory-policy noeviction`.
- The evicted keys fit in the free memory of the node (estimated with the mean size of a key), or a quarter of
  `maxmemory` is free.

After the second and the third case, the check works again. It finds the difference, and the repair brings the evicted
keys back (with `mm-divergence-repair yes`). A divergence that was confirmed before the first eviction stays until its
repair merged the data.

A node of an older version does not know this state. It does not send it, so the other nodes use only their own
evictions. It also confirms a divergence with a node that evicts, and asks for repairs again and again (the wait between
two repairs gets longer, up to 64 times `mm-divergence-confirm-time`). Update all nodes, or set `mm-divergence-repair no`
on the older nodes while they are in the mesh.

### Old origin IDs

A node that starts with a new origin ID leaves its old ID on its peers until the old ID is retired. While the old ID
stays, `INFO multimaster` on the peers shows:

- An `mm_origin_<n>` line with the old ID, `direct=1` or `0`, and an `age=` that grows (no frame and no heartbeat).
- `mm_mesh_closed:0` and `mm_cover_safe_clock:0`. The GC by progress stops, and tombstones go only by
  `mvcc-tombstone-max-age`. This is also the age after which the old ID goes by itself.
- `mm_lsdb_stable:0`, if the old record of the ID still names its links.

The node retires its old ID by itself when it knows the old ID. The file `mm-node.local` in its dir keeps the ID.
The node knows the old ID in these cases:

- A restart with its RDB and a new `multi-master-origin-id`. The retired record carries the highest clock of the
  frames of the old ID (AUX `mm-frame-clock` of the RDB). Each peer removes the old ID when its cover of it reaches
  that clock. Thus the frames of the old ID that a relay (a line or a ring) still holds arrive first. Until then, the
  line of the old ID shows `retiring=1`. The clock is exact after a shutdown that saves. After a crash, the clock does
  not include the frames of the old ID from after the last save.
- A start without its data (no RDB) and with `mm-node.local`. The peers remove the old ID at once.
- A start without `multi-master yes` in the config, and then `CONFIG SET multi-master yes`. The node takes the origin
  ID and the gen of a start with multi-master in the same dir. The start can load data of a multi-master node (an
  RDB, an AOF, also a copy of the RDB of another node). In that case, the node keeps the ID of `mm-node.local` with the
  next gen, and it retires nothing. The node never takes the ID of a copied RDB. If the start loaded no such data,
  the node reads the old ID from `mm-node.local` and retires it as at a start. Before T-447, the file got the new ID.
  The old ID then stayed a member of the link state of the mesh (`mm_lsdb_stable:0`) for ever. A `CONFIG SET dir` can
  occur between the start and the enable. Then the node keeps the ID of the dir of its start and retires the ID of
  the new dir, as `CONFIG SET dir` does. The first `CONFIG SET multi-master yes` of the process writes
  `mm-node.local` and waits for the disk, as a start does. One call can set both, in any order:
  `CONFIG SET multi-master yes active-replica yes`. The rules between `active-replica`, `multi-master`,
  `multi-master-no-forward` and `multi-master-peers` use the values at the end of the call. The order of the names
  does not change the result. A call that fails keeps all values.
  While the node loads or merges an RDB, a call cannot change `active-replica`, `multi-master` or
  `multi-master-peers`: it gets an error. Send it again after the load.
- `CONFIG SET dir` to the dir of a node that is gone. The `mm-node.local` of that dir has the origin ID of the other
  node. The file then gets the origin ID of this node. The node retires the ID of the file, with the log "The new dir
  has the origin ID ... of another node". The node retires it with the clock of the frames of that ID that it has
  (its cover). Each peer removes the ID when its cover of it reaches that clock. The data and the cover of this node
  do not change. Before T-450, the node did not retire the ID, and the ID stayed a member of the link state for ever.
  A process can retire more than one old ID: at a start, at `CONFIG SET multi-master yes` and at each
  `CONFIG SET dir`.

A node that starts without its dir (no `mm-node.local`) cannot know its old ID. In that case, remove the old ID with
`MULTIMASTER FORGET <old-origin-id>` on one node. The retired record goes to all nodes with the link state, and each
node removes the old ID at once. The command also ends the wait of `retiring=1`, for example if a crash lost frames of
the old ID. The node refuses the command:

- For the origin ID of this node.
- For a live origin. An origin is live if one of these conditions is true:
  - The link-state record of a node names it (a link to it is up).
  - An upstream link of this node to it is up.
  - It sent a frame or a heartbeat in the last 10 seconds.
- For an origin that this node does not know (`Unknown origin`).

With `mm-dead-node-timeout`, a strict majority of the nodes also removes such an old ID without a command, because it is
silent (see "A node that is gone"). `MULTIMASTER FORGET` is still necessary in these cases: a mesh of 2 nodes, an old ID of
a node with an older version, all nodes restarted, and a removed node that never comes back. The command does not wait and
does not need a majority.

If the old ID runs again (a copy of the dir), its next link-state record replaces the retired record. Cluster mode
does not allow `MULTIMASTER`. In cluster mode, each node removes the old ID at once (no relay).

### Multi-master off and on again

- To make a multi-master node from a read replica, set `active-replica yes` and `multi-master yes` first, then `REPLICAOF NO ONE`. The other order works too, but a key that gets a write between the two commands loses its exact state.
- With `multi-master no` a node keeps its multi-master states, and each write still gets its clock (`mm_states_kept:1`). Clients, plain replicas and the keyspace see no difference to a server without multi-master. After `multi-master yes` the peers get each write of that time by the same rules as always: the newer write wins, INCR, APPEND, HINCRBY and ZINCRBY count one time, and a list loses no element. A DEL of that time deletes the key on the peers if it is newer than their last write. The clocks are in the AOF and in the RDB, so this is also true after a restart with `multi-master no`.
- FLUSHALL, FLUSHDB, CLUSTER FLUSHSLOT and evictions of that time do not delete keys on the peers. After `multi-master yes` the node gets the keys back from them: a part in the first merge, the other part when the convergence check repairs the difference (`mm-divergence-repair yes`, about 20 seconds with the default `mm-divergence-confirm-time`). With `mm-divergence-repair no` these keys stay missing on the node.
- **While multi-master is off, the node gives no data to its multi-master peers.** It closes their links and refuses them with `-NOMASTERLINK`, because its stream then has no clocks. The peers log this one time, try again as with a link that is down, and get no new data from this node until multi-master is on again. So keep that time short: it must be shorter than `mvcc-tombstone-max-age`. The limits for age and memory of the delete clocks and the logs also work in that time. Plain replicas are not refused. There are two ways out: `CONFIG SET multi-master yes`, or `MULTIMASTER CLEARSTATE` if multi-master stays off. A node that never had multi-master on accepts each link, as upstream Valkey.
- `mm_ops_off_keys` in INFO is the number of keys whose state the plain replicas do not have yet. They get it in steps after `multi-master yes`, and it goes to 0.
- Each write costs more while the states are kept. Measured with pipelined writes on one host: SET about 0.5 microseconds more (1.08 to 0.68 million each second), INCR about 1.4 microseconds more (1.29 to 0.46 million each second). That is still faster than with multi-master on. A node that never had multi-master on has no measurable cost.
- The kept states use as much memory as with multi-master on (`mm_list_keys`, `mm_list_ids`, `mm_ops_entries`, `mvcc_key_clock_entries` in INFO). To free them, run `MULTIMASTER CLEARSTATE` on the primary after `multi-master no`; its replicas and its AOF do the same. It frees the states of the lists, the logs of partial writes, their GC marks and all clocks of the keys, and the writes get no more clocks until multi-master is on again. `mm_states_kept` is then 0, and the node accepts multi-master peers. Use it when multi-master stays off. If multi-master comes on again after it, the data of this node has no clock: a value of a peer wins against it, also if the change on this node is newer. A merge can then also bring back list elements and count partial writes (INCR, APPEND, HINCRBY) two times. With multi-master on, the command gives an error.

## 9) Notes

1. There is no single global leader in MM mode. All masters are RW.
2. Replication is asynchronous. A client write does not wait for the other nodes.
3. After a partition, the nodes converge with LWW. A node that missed more than its backlog does a full sync with merge.
4. LWW uses the wall clock. Keep the clocks of the nodes in sync (NTP). A node can have a clock that is behind. A write on
   that node can lose against an older write of a node with a clock that is ahead. `mvcc_clock_ahead_frames` counts frames with
   a clock more than 1 second ahead of the local clock.
   A clock has a hard ceiling of 4611686018427387903 (LLONG_MAX / 2, far after any real time). A node refuses each
   clock above it. It also refuses 0, a negative clock and a clock that is not a 64-bit number:
   - An `RREPLAY` frame with such a clock (also a command of a batch frame). The node refuses it as a frame with a
     clock that is not valid. The log line is `Invalid RREPLAY: the clock ... is not a valid MVCC clock`. The frame
     takes the path of each refused frame. The link closes before it. A second refusal skips the frame and asks the
     sender for a merge. `mvcc_bad_clock_frames` counts these frames.
   - An RDB with such a clock does not load. This applies to the AUX fields `mvcc-clock`, `mm-frame-clock`,
     `mm-gc-high`, `mm-ops-floor` and to the key clocks. The log line `The RDB is not valid: the clock ...` names the
     field. The same is true for the RDB of a full sync or of a merge.
   - An AOF command (`MVCCSTATE` item, `MVCCRESTORE`, `MMOP`, `LISTOP`) with such a clock gets an error. The load
     then continues as `propagation-error-behavior` specifies.
   - `REPLCONF mm-data-clock`, `mm-clock` and the other cover and progress records of a peer with such a clock get an
     error or are not valid. The node drops an element entry with such a clock.
   `mvcc_bad_clocks` counts all refused clocks. `DEBUG MM-CLOCK-RAISE` has no ceiling (tests only).

   Guard against a clock far in the future (`mm-max-clock-ahead`, milliseconds, default 60000, 0: off, can change at
   run time). Without the guard, one node with a bad clock moves the clocks of all nodes, and its writes win until that
   time comes. The limit of a node is its local time plus `mm-max-clock-ahead`, or its MVCC clock if that is higher.
   - A frame or a clock heartbeat of a peer above the limit does not apply and gets no ACK. The link stays connected
     and waits. The later frames of the link wait behind it, also the frames of other origins that the peer relays.
     When the clock is in the limit, the frames apply in order. The peer keeps the frames in its queue until the ACK.
   - The guard also applies to the stream of the primary of a multi-master node, because that primary is a peer. It does
     not apply to a plain replica, to the AOF or to the RDB that a node loads at its start.
   - A node refuses the RDB of a full sync or of a merge above the limit before the first key. It tries again when the
     link of the peer is not on hold, or after 5 to 60 seconds if the peer has no link to this node. A node with more
     upstreams takes the next upstream as its primary.
   - The other nodes continue to replicate between them. The node with the bad clock continues to get their writes, and
     its own clients can write. Its queue can pass `rreplay-pending-max-entries`. Then the peers get its writes with a
     merge when they accept its clock.
   - On the node that holds: `mm_clock_ahead_held_links` (links on hold now) and `mm_clock_ahead_refused` (frames and
     heartbeats that waited, and refused merges). `clock_ahead_held_ms` on the `master_<n>` line of the peer is the
     time above the limit.
   - On the node with the bad clock: `clock_ahead_refused_ms` on the `master_<n>` line of each peer that holds its link.
     Its log tells it to correct its clock. Each node logs one line for each link each minute.

   To recover:
   1. Correct the clock of the bad node (NTP). A small excess then corrects itself.
   2. Look at `mvcc_clock_ahead_us` on the bad node. The MVCC clock does not go back, so it can stay far ahead after the
      correction. The links then stay on hold until that time comes.
   3. If it is far ahead, stop the bad node with `SHUTDOWN NOSAVE`. Remove its RDB and its AOF from its `dir`. Keep
      `mm-node.local`, so that the peers remove the old origin ID ("Old origin IDs" in section 8). Start it empty, and
      add its upstreams again if they are not in its config. It gets the data with a full sync from a good node. **The writes of the bad node that the other
      nodes did not get are lost.**
   4. To keep these writes, do `CONFIG SET mm-max-clock-ahead 0` on the good nodes in place of step 3. All nodes then
      take the bad clock. Their later writes still get higher clocks than it, but the clocks of the mesh stay ahead.
5. Commands that do not replicate between the nodes:
   - The node rejects SWAPDB with `MMNOREPL`, also in a transaction, a script, a function or a module call.
     LWW orders writes per key, and a swap of two databases needs one order of all swaps on all nodes.
     Instead of SWAPDB, load the new data into new keys (or a new key prefix). Then switch a pointer key that the clients read.
6. Function libraries replicate between the nodes. FUNCTION LOAD, DELETE and FLUSH go to the peers in RREPLAY frames. FUNCTION RESTORE goes as its effect: FLUSH, then a LOAD of each library of the payload, in one frame.
   - The last LOAD or DELETE of a library name wins (LWW by clock). A FUNCTION FLUSH removes each library that is not newer than the flush.
   - Two libraries with different names can register a function of the same name (concurrent loads on two nodes). Then the library with the newer clock is active, and the other library is inactive. The inactive library is not in FUNCTION LIST, and its code stays. It becomes active again when the conflict ends. All nodes get the same active libraries. A log line names each inactive library.
   - FUNCTION DELETE of an inactive library removes it on all nodes.
   - INFO multimaster: `mm_functions_inactive`, `mm_functions_deletes`, and `mm_functions_digest` (the same on nodes with the same libraries).
   - In cluster mode, the libraries of a primary go to the owners of its slots in the peer clusters, as FLUSHALL. Load the libraries on each primary of a cluster, as without multi-master.
   - FCALL and EVAL replicate their effects as commands.
7. Plain read replicas of an MM node get its data, its expire deletes and its function libraries.
8. AOF (`appendonly yes`) keeps the MVCC state. The rewrite base has it, and the AOF gets `MVCCSTATE` records with the
   clocks of the keys that changed. For a hash, set, sorted set or stream with more than 64 element clocks, a record has
   only the elements that changed (`MVCCSTATE ELEMS`). A version before this record loads the data, but it ignores the
   record and logs a warning, so its element clocks can be too old. Before a downgrade, stop the writes, run
   `BGREWRITEAOF` and wait for its end. After a restart from the AOF, the node keeps its clocks, its origin ID and its
   upstreams. Each `SHUTDOWN` ends the AOF with the mark of a clean shutdown (`MVCCSTATE SHUTDOWN`). This includes
   `SHUTDOWN NOSAVE` and SIGTERM, because the node writes the AOF in each shutdown. The mark holds the frame queues of
   the links and the progress state. It also holds the own replication ID with its offset. It also holds the position
   of the node in the stream of its primary. The RDB of a `SHUTDOWN` has the same items.
   A restart from an AOF that ends with this mark does no restart repair. A peer that kept running continues with a
   `PSYNC`. The node continues the stream of its primary with a `PSYNC`. This is also true with the default
   `aof-replication-offset no`, because the mark has the offsets. The RDB base of an AOF rewrite has all key clocks for
   this. Before the node serves, it writes and fsyncs a record after the mark. Thus a later crash does not use the mark
   again.
   The node does a restart repair (`mm_restart_repair`) with its upstreams after a crash (`kill -9`, power loss). It
   also does a restart repair after a load that truncated the AOF (`aof-load-truncated`). It does a restart repair with
   the AOF of another node, where the origin ID of the mark is not the ID of `mm-node.local`. It also does a restart
   repair after a `SHUTDOWN` while the AOF does not have the data of a merge with changes yet. That is the time before
   the AOF rewrite of that merge ends. An AOF rewrite makes a new base without the mark. An older Valkey version
   cannot load such an AOF.
   A `SHUTDOWN` or SIGTERM in that time starts the rewrite and waits for its end, at most `shutdown-timeout` seconds
   (default 10). Writes wait during this time, and the log tells it. The node stops without the merged data if the time
   ends, if the rewrite fails one time, with `SHUTDOWN NOW`, or with `shutdown-timeout 0`. It then gets the data from its
   peers after the next start. With a large data set, set `shutdown-timeout` to more than the time of an AOF rewrite
   (`aof_last_rewrite_time_sec`), and the stop limit of the service manager (`TimeoutStopSec` of systemd) to more than that.
   AOF write latency with `appendfsync everysec`: it is the same on a plain Valkey node, and multi-master adds no cost
   here. After each background fsync, Valkey drops the page cache of the AOF file (`posix_fadvise(DONTNEED)`). If no
   write came during the fsync, the last block of the file is then not in the cache. The next AOF write then reads this
   block from the disk before it appends. The event loop stops for one disk read. See
   `LATENCY HISTORY aof-write-alone` (and `aof-write`, `mm-eventloop`). The test system was an ext4 file system on LVM
   on a consumer NVMe disk. There, a write of 300 bytes took 5-6 ms after an idle second. With a steady write load,
   this stop is seldom, because the last block is dirty again before the fsync ends. When other processes load the
   same disk, one AOF write can stop the event loop for 50 ms to 1 s, also without this read. Put the `dir` of the node
   on a disk with a low read latency that other processes do not load. Monitor `aof-write-alone`.
   After each write to the AOF, a multi-master node adds a short annotation line (`#MMSEEN:`) with the newest
   clocks of the writes of other nodes that the AOF has. So after a crash the node can prove which writes it does not have,
   and gets them from a peer. This needs an AOF that ends with such a line and an RDB base (`aof-use-rdb-preamble yes`,
   the default). Else these writes can be lost (`mm_ops_late_unknown`). An older version ignores the line.
   The lines make the AOF at most about 6 % larger (one small `SET` for each AOF write), and not larger with many writes at the same time.
   The AOF gets the changes of a merge only with the AOF rewrite after the merge. A crash before the end of that rewrite
   loses them from this node, until it merges from a peer again. If the rewrite fails or cannot start (disk full, no
   memory for a fork, no permission), the log says it and the node starts it again. After three failures the next try
   comes after 1 minute, then 2, 4 and so on, up to 60 minutes. `INFO` shows `mm_merge_not_in_aof_sec` 0 or more,
   `aof_last_bgrewrite_status:err` and `aof_rewrites_consecutive_failures`. Correct the cause, then run `BGREWRITEAOF`:
   it does not wait for the delay. `mm_aof_rewrite_retry_sec` shows the seconds until the next try. With reply blocking,
   the replies wait until the rewrite succeeds, so in that time the delay between two tries is at most 1 minute.
9. During a pause of the client writes, a node does not change its data. Such a pause is `CLIENT PAUSE WRITE`, a
   manual failover, or a shutdown that waits for the replicas. The frames of its peers wait on their links and apply
   after the pause. A merge in cluster mode also waits. No write is lost, and the replication offset of the paused
   node does not change. Thus a failover can complete while the peers write.
10. Data that a node has before multi-master is on (or that it loads from an RDB without MVCC state) has no clock.
   The first link between two nodes does a full sync with merge (or a merge session, with the same keys). If both nodes
   have a key without a clock, all nodes keep the same value: the content gives the order. A hash, set, sorted set or
   path hash keeps the union of its elements. For an element on both nodes, the higher value (or score) wins. A key
   with a clock always wins against a key without one.
   A write that does not replicate makes a key without a clock on one node only. Examples are `DEBUG POPULATE`, or a
   module write without replication. The convergence check (`mm_digest`) sees such a key without a TTL. It uses a
   content digest for a list, hash, set, sorted set, stream, path hash or string. Use `DEBUG DIGEST` on idle nodes to
   compare the data.
11. Lists and streams converge by element, also for concurrent writes on different nodes:
   - Each list element has an ID. A list write goes to the peers as `LISTOP` (insert, delete or set by ID). Thus concurrent pushes, pops and edits on two nodes keep all elements and give the same order on all nodes.
   - The convergence check (`mm_digest`) also compares the element IDs of each list. Thus two nodes with other elements in a list (a lost delete) get a divergence. The repair (`mm-divergence-repair yes`) then removes an element of the full-key write (RESTORE, COPY, a merge) that the other node removed (`mm_list_merge_removed`). The check does not compare the values of the elements.
   - Each stream entry is an element with a clock. Each node has a stream tag (`mm_stream_tag` in INFO multimaster). An automatic ID of a node (`XADD key *` or `ms-*`) has this tag in the low 32 bits of the sequence number. Thus two nodes never make the same ID. An entry of another node with a lower ID goes into its place by ID (`mm_stream_inserts`).
   - A trim (`XADD` with `MAXLEN` or `MINID`, and `XTRIM`) and `XDEL` go to the peers as `XDEL` of the IDs that they removed. A trim on one node does not remove entries that it did not see.
   - The consumer groups (`XGROUP`, `XREADGROUP`, `XACK`, `XCLAIM`, `XAUTOCLAIM`) stay on the node and its plain replicas. Each node has its own groups. A group can have a last delivered ID above an entry that comes later from another node. That group gets the entry again (at-least-once delivery): its last delivered ID moves back to before the entry.
   - A node applies `XSETID` from a peer only if it moves the last ID up. A client `XSETID` cannot make the last ID lower (see note 24). A `DEL` of a stream that is older than an entry of another node keeps that entry. It also keeps the consumer groups that the node made after the `DEL`, and removes the older groups. Each `XGROUP CREATE` keeps a clock (`mm_stream_group_clocks` in INFO multimaster). A `RESTORE` of a stream can be older than writes of the stream on this node. This includes the `RESTORE` that a `RENAME`, `COPY` or `MOVE` of a stream on another node sends. Such a `RESTORE` keeps the newer entries, the newer `XDEL`, and the last ID of the newer writes if it is higher. It also keeps the groups that the node made after the `RESTORE`. The groups of the `RESTORE` with other names stay. `XGROUP CREATE` also sends the stream key to the peers (an empty stream if the key does not exist). Thus the key of a newer group stays on all nodes.
   - A log line reports two nodes with the same stream tag (the first 8 hex characters of their origin IDs). `mm_stream_tag_conflicts` counts them. Set another `multi-master-origin-id` on one of them.
   - A node of an older version sends trims as `XTRIM` or as `XADD` with `MAXLEN`. The node that gets such a frame applies it and sends the full value of the stream (`mvcc_sequence_repairs`). Upgrade all nodes.
12. Partial writes: INCR, INCRBY, DECR, DECRBY, INCRBYFLOAT, INCREX, APPEND, SETRANGE, SETBIT, BITFIELD, PFADD, PFMERGE, HINCRBY, HINCRBYFLOAT, ZINCRBY and ZADD with INCR, GT or LT. These writes go to the peers as the operation (`MMOP <key> <ts> <origin> <command> <args>`), not as their result. Each node applies all operations of a key (or of a hash field, a sorted set member) in the order of their clocks. Thus no update is lost, and all nodes get the same value. Concurrent INCR on two nodes give the full total. Concurrent APPEND keep all parts. A full write (SET, DEL, HSET of the field, an expire) replaces the operations that are older than it. The node applies the operations that are newer than it on its value.
   - INCREX without options other than BYINT or BYFLOAT goes to the peers as INCRBY or INCRBYFLOAT. The node applies INCREX with NX, XX, LBOUND, UBOUND, SATURATE or a TTL option in clock order with the other operations of the key. Its TTL goes to the peers as an absolute time (PXAT). Thus all nodes set the same TTL. INCREX with a TTL that is already in the past deletes the key. This delete goes to the peers as a full write.
   - ZADD with GT or LT goes to the peers as one operation for each member that it changed. Thus the highest score (GT) or the lowest score (LT) of all nodes stays. A ZADD without GT or LT, and a ZREM, still replace the older scores. A ZADD with GT or LT that changes nothing on its node sends nothing. It thus does not count against a lower score of another node that arrives later.
   - The reply of a command is the value on the node at that time. Two nodes can give the same reply to INCR at the same time, because each node did not see the increment of the other yet. Do not use INCR on more than one node to make unique IDs. Use owned keys or `MMNEXTID` (note 17).
   - Each node keeps the operations of a key until the tombstone GC passes them (`mm_ops_keys`, `mm_ops_entries` in INFO multimaster). An operation can come after newer operations. Then the node undoes the newer operations and applies them again (`mm_ops_rewinds`). For a hash field or a sorted-set member, the node undoes only the operations of that element. A rewind of the full key occurs if the operation made or expired the key, or if a newer operation failed. This rewind sends the full key and its log to the AOF and the replicas (`mm_ops_key_rewinds`). The cost of a write of a field or a member does not depend on the operations of the other elements of the key.
   - Counter writes (INCR, DECR, INCRBY, DECRBY, HINCRBY) commute. The node adds a late counter write to the value without undo when the newer operations are also counter writes (`mm_ops_commuted`). Thus a hot counter on all nodes costs no more than on one node.
   - HyperLogLog writes (PFADD, PFMERGE) commute with each other in the same way (`mm_ops_commuted`). A late PFADD on a hot HyperLogLog does not undo the newer PFADD writes. In a run of HyperLogLog writes, only the first entry keeps the old value (12 KiB for a dense HyperLogLog). The other entries keep only their elements. After each HyperLogLog write, the value gets a canonical form that depends only on its registers. The form is sparse with the fewest opcodes if it fits in `hll-sparse-max-bytes`, else dense. Thus all nodes have the same bytes. Set the same `hll-sparse-max-bytes` on all nodes.
   - An operation that is older than the last full write is lost (`mm_ops_lost`). While a peer is down, the GC does not remove operations. Thus the logs of keys with many partial writes use memory until the peer is back. The memory is about 72 bytes for an INCR and 97 bytes for an HINCRBY. It is about 120 bytes for a ZINCRBY and 130 bytes for an APPEND.
   - Above `multi-master-ops-max-entries` (default 10000000), a node folds the logs of the keys with the most entries. It continues until the logs hold 90% of the limit. A fold is a write of the full key at the clock of the newest entry of its log. All nodes apply the fold (`mm_ops_folds`, `mm_ops_folded`). A partial write can be older than the fold and come later. That write is then lost on all nodes, as after a SET (`mm_ops_lost`). Set the limit higher than the partial writes of the longest expected outage.
   - A late operation undoes the newer operations of its key and applies them again (about 1 to 2 microseconds for each operation). For this reason, `multi-master-ops-key-max-entries` (default 100000) bounds the log of one string key. The node does not fold the log of a hash or a sorted set. There, a late write of an element undoes only the entries of that element. Above the limit, the node folds the older operations of the key into a write of the full key. This write has the clock of the newest folded operation. The node keeps the newest half of the limit (`mm_ops_key_folds`). A late operation of the key that is older than the fold is then lost on all nodes.
   - A fold of a peer that is older than the GC floor of a node does not apply on that node (`mm_ops_folds_below_floor`). The node already has all operations up to its floor.
   - A link applies its frames in time slices of 20 ms for each turn of the event loop. The late frames of one input batch apply with one rewind of each key (`mm_ops_batches`, `mm_ops_batched`). A batch ends when its rewinds cost about 65536 operations (`mm_link_slices` counts the slices). The keys of a batch apply one at a time in the slices of the next turns (`mm_ops_pending_keys`). Thus a node that catches up after a full sync or a stall still answers its clients. The late frames of a key with a long log can come in many batches. These frames wait on hold until they pay for one rewind (`mm_ops_held_keys`). Thus the catch-up cost is linear in the lag, also without a key bound. One rewind of one key runs without a break. A lower `multi-master-ops-key-max-entries` gives shorter stops.
   - The highest GC cutoff of a node is its GC floor (`mm_ops_gc_floor`, kept in the RDB and the AOF). The GC put the older operations in the values. Thus a full sync with merge applies again only the operations that are not older than the higher floor of the two nodes. A node can know no other member of the mesh (it starts alone and joins later). Such a node does not move its floor by the cover of its own clock (`mm_cover_safe_clock:0`). Thus its floor does not hide the older operations of the peer in the merge. For the same reason, a node that never had a peer removes tombstones and operations only by age (`mvcc-tombstone-max-age`).
   - All nodes of a mesh must run a version that knows MMOP. A node of an older version sends these writes as their result, and the last write wins. A node of an older version closes the link on an MMOP that it does not know (INCREX, and ZADD with GT or LT). It also closes the link on a log of a newer encoding version. Upgrade all nodes before the clients use INCREX, or ZADD with GT or LT. A node of an older version also closes the link on a field TTL write. Such a write goes to the peers as `HPEXPIREAT` or `HPERSIST` without the values (note 24).
13. Some writes compute a key from other keys: RENAME, COPY, MOVE, SUNIONSTORE and the other STORE commands, SORT STORE,
   BITOP. Such a write goes to the peers as its result: a RESTORE of each written key (or a DEL). Thus all nodes get the
   same value, also if a source key has a concurrent write on another node. SMOVE goes as SREM and SADD of the member. A
   RENAME or a STORE of a large key sends the full value of the key.
14. The clock skew check (`mm_clock_skew_us`, `mm-max-clock-skew`) uses only the part of the skew that the samples prove.
   The check moves each sample to 0 by half of its round trip time. A link with a queue or a busy node does not give a
   false skew.
15. Reply blocking (`bio-aof-offload-enabled yes` with `appendonly yes` and `appendfsync always`) holds the replies of
   a node until their AOF records are on disk. A BIO thread writes and fsyncs the AOF. INFO multimaster
   `mm_aof_reply_blocking` shows the mode of a node. `mm_aof_offloaded_flushes` counts the AOF writes of the BIO
   thread. The modes are:
   - `on`: each multi-master node. This includes a standalone node with an upstream (each node of a mesh) and a
     primary in a cluster. A read of a key with a write that is not on disk waits too. The ACK of a frame of a peer
     waits for the fsync. Thus the peer keeps the frame in its queue until then. The frames of the node on its forward
     links and its replication stream wait until its writes are on disk. The node continues to track the held replies
     and the writes that are not on disk when it adds an upstream. The same is true at a PSYNC and at a full sync with
     merge (the node keeps its data). After a merge, the node holds all replies until the AOF rewrite of the merge
     ends. Only then are the merged keys on disk.
   - `sync`: a replica of a cluster, a plain replica, and a node with an upstream and `multi-master no`. It writes and
     fsyncs the AOF before its replies, without the BIO offload. Durability is the same.
   - `off`: reply blocking is not configured.
   The offload gives more throughput when the fsync of each node does not wait for other fsyncs on the same disk. On
   one disk, a pair of nodes with `appendfsync always` can be slower with the offload than without it.
16. Pub/Sub: a client publishes a message on a node (PUBLISH, SPUBLISH, also in a transaction or a script). The message
   goes to the subscribers of each node of the mesh and of their plain replicas, once on each node. It goes as
   `MMPUBLISH` on the links, with the origin ID, the process of the origin and a sequence number. A node drops a copy
   that came on another link. The message does not wait in a queue. A node that has no link at that time does not get
   it. This is at most once delivery, as for a Pub/Sub message of a cluster node that is down. Each node publishes the
   messages of one node in the order of that node. A message can come after a newer message of the same node (on a
   slower link, while the link state changes). The node drops such a message. A message is not ordered with the writes
   of the transaction or script that published it.
   In cluster mode, the cluster bus sends a message to the nodes of its own cluster. The primary of the node that
   published the message sends it as `MMPUBLISH` on one link to each peer cluster. This primary is the node itself,
   or the primary of a replica. PUBLISH goes to one node of the peer cluster. SPUBLISH goes to the owner of the slot of the channel. That
   node publishes it on its own cluster bus and does not relay it. Thus each node of each cluster gets the message
   once. This is also at most once delivery, with no queue and no ACK. A message that a node sends while the link to a
   peer cluster is down is lost. The same is true while the map of the peer cluster is old. A node of an older version
   does not get the messages. A log line reports this once for each link. A command without the WRITE flag can change
   a value (PFCOUNT updates the cached cardinality of a HyperLogLog). Such a command goes only to the plain replicas of
   the node, as upstream, not to the peers.
17. Unique values from more than one node (see note 12): two opt-in ways.
   - Owned keys: set `multi-master-owned-keys` (glob patterns, for example `id:* seq:*`) on all nodes. Set `multi-master-key-owner self` on one node (the owner). On the other nodes, set `multi-master-key-owner <host>:<port>` of the owner. In cluster mode, the value on the other clusters is the entry of `multi-master-peers` of the owner cluster. The owner of a key is then the primary of its slot in that cluster. A standalone node with `multi-master-peers` uses the same value for an owner cluster. A node that is not the owner sends each write of an owned key to the owner. It uses a connection with `primaryuser`/`primaryauth`. It replies with the reply of the owner. Thus INCR gives unique and consecutive values. If the owner is not reachable or gives no reply in `multi-master-owner-timeout` milliseconds (default 5000), the client gets an error. The error is `-MMOWNERDOWN` or `-MMOWNERTIMEOUT`. The command can have run on the owner. If a slot moves in the owner cluster, the node reads the slot map again and sends the command again to the new owner (`mm_owner_retries` in `INFO multimaster`). It does this at most 5 times in `multi-master-owner-timeout`. Then the client gets `-MMOWNERDOWN the owner <host>:<port> did not run the command: <reply of the owner>`. The client never gets `-MOVED` or `-CLUSTERDOWN` of the owner cluster. `CLIENT UNBLOCK <id>` (TIMEOUT) of a client that waits for a write that does not block returns 0 and does nothing. With `ERROR` the client gets `-UNBLOCKED`, and the command can have run. On a node that is not the owner, a write of owned keys in MULTI, a script, a function or a module call gets `-MMOWNER`. A command with owned and other keys also gets `-MMOWNER`. Reads use the local value. A command that can block (`BLPOP`, `XREADGROUP BLOCK`) gets its own connection to the owner, so it does not hold the writes of other clients. `multi-master-owner-max-blocked` (default 1000) is the limit of these commands on one node ([section 12](#options-for-a-workload-that-does-not-fit)). `mm_owner_blocked` and `mm_owner_blocking_links` in `INFO multimaster` show the commands that wait and the open connections. To move the owner, first stop the writes on the old owner. Then wait until the new owner has its writes. Then change `multi-master-key-owner` on all nodes. `mm_owner_conflicts` on the owner counts writes of owned keys from other nodes (a configuration that is not the same on all nodes).
   - `MMNEXTID <key>`: gives an ID from the counter of this node in the hash `<key>`. The field is the stream tag of the node (8 hex digits). The ID is `counter * 2^32 + tag`. The command is always available on a multi-master node, also without a link. The IDs are unique, but not consecutive. It goes to the peers as `HINCRBY` of the field of the node. It gives an error when another origin has the same stream tag (`mm_stream_tag_conflicts`). With `multi-master no` in the config, the command does not exist, as on upstream Valkey (`ERR unknown command 'mmnextid', ...`). It then changes no data.
18. Automatic mesh (`multi-master-auto-mesh yes`, standalone mode only). Each node keeps a table of the members in `mm-mesh.local` in its `dir`. The table has one entry for each origin ID, with the state member or removed and a last-writer-wins clock. The node sends the table on its forward links one time each second. `INFO multimaster` shows `mm_auto_mesh_members`, `mm_auto_mesh_removed` and `mm_auto_mesh_<n>`.
   - Join: `MULTIMASTER ADD` of one node of the mesh on the new node, or of the new node on one node of the mesh.
   - Leave: `MULTIMASTER REMOVE <host> <port>` of a node on one node removes it on all nodes. This includes the nodes that are down at that time, when they connect again. The removed node removes its upstreams. It does not return by itself, also after a restart with a new origin ID (no RDB). The reason is that a member at the address of a removed node with an older clock is removed too. `REPLICAOF NO ONE` on a node removes the node from the mesh.
   - Join again: `MULTIMASTER ADD` on the removed node, or of the removed node on a node of the mesh. A new node at the address of a removed node joins in the same way.
   - A node can get a new address (a new IP after a restart, `replica-announce-ip`, a new port). The node sends the new address on its links, and the other nodes move their upstream to it.
   - All nodes must reach the address of each node. This address is the `replica-announce-ip` of the node, else the local address of its links. Set the same value of `multi-master-auto-mesh` on all masters. A node with `no` ignores the table.
19. Each node must have its own `dir`. A multi-master node keeps its origin ID in the first line of `mm-node.local` in its `dir`. The second line, `gen <n>`, counts its processes. The line `replid` lets the node know its earlier replication IDs again after a restart: a replica that missed the repair of a divergence then gets a full sync with all keys. At the first start after an upgrade from a version without this line, the node does not know its earlier IDs, so such a replica can keep the old data until the next repair. The same occurs if you remove `mm-node.local`, so do not remove the file. The line `peers <origin-id>,...` has the nodes that were in a closed mesh with this node (at most 64). They can come back, so the node keeps the deletes that they can lack, also when it restarts without peers. If such a node is gone for good, run `MULTIMASTER FORGET <origin-id>` on this node: the ID leaves the line, also if the node is not known from the link state after a restart. `REPLICAOF REMOVE` does not remove the ID. In cluster mode `MULTIMASTER FORGET` does not operate, so a cluster that stays alone keeps these deletes in the limit of `mvcc-tombstone-max-memory` (64 MB if it is 0), also after a restart. The node locks this file. The node writes its state files (`mm-node.local`, `repl-masters.local`, `mm-mesh.local`, `mm-peers.local`) with an fsync in a background thread. Thus a slow disk does not stop the event loop. Only the write of `mm-node.local` at the start waits for the disk, before the node takes connections. Thus the gen of the process is on the disk before a link. The writes occur in order, each one in the `dir` of the time of the change. A shutdown waits for them. A second multi-master node with the same `dir` does not start ("The dir of this node is used by another multi-master node"). `CONFIG SET dir` or `CONFIG SET multi-master yes` with such a `dir` gives an error. A `dump.rdb` can have another origin ID than `mm-node.local` (a copy of the RDB of another node). The node then gets the data of that RDB, but keeps its own origin ID. It does not take the upstreams, the replay queues and the replication ID of the RDB. It repairs from its own upstreams as after a crash (merges). It logs "The RDB has the multi-master state of another node". With `multi-master-origin-id` set, the node takes the RDB as its own.
20. Before production use, test the deployment (passwords, TLS, ACL, network and persistence) in a test environment.
21. Flow control (`multi-master-flow-control yes`, the default). A node holds the writes of its clients while one of its
    links to a peer lags. A link lags if one of these conditions is true:
    - The frames without ACK of an upstream are half of `rreplay-pending-max-entries` or more.
    - The bytes of the stream that a peer replica did not get yet are half or more of a limit. This limit is the
      smaller of the `client-output-buffer-limit replica` soft limit (else the hard limit) and `repl-backlog-size`.
    - The apply lag of the link is `multi-master-flow-max-lag` ms or more (default 500).

    The apply lag is the larger of two values:
    - For an upstream, the age of the oldest frame without ACK. For a peer replica, the age of the oldest bytes of the
      stream that the replica did not acknowledge. A multi-master replica sends `REPLCONF ACK` each 10 ms while it applies the stream
      (capability `mm-ack`).
    - The time that the peer needs for all of them, at the rate at which it applied the units of that link.

    A node can have two links to a peer: the peer is its replica and its upstream. Then the lower apply lag of the two
    counts, because the two links carry the same writes. Some writes are slow to apply, as `ZUNIONSTORE` or
    `SUNIONSTORE` of large keys. They go to the peers as `RESTORE` of the full value. A few such writes make a large
    apply lag with few frames. Also, many writes that a peer applies slower than they come make a large lag before the
    oldest one is old. Without the time mark, the writes of the other nodes became visible on the peers 8 to 20 seconds
    late. A lower value gives a lower lag and less write throughput under such a load. On links with a long round trip,
    keep the value well above the round trip.
    The commands that can write wait (`blockPostponeClient`), and the clients get no error. These commands run when the
    link is below half of each mark. A slot import waits in the same way.
    The node asks its peers to hold for 200 ms at a time, each 50 ms. It sends `REPLCONF mm-hold` on its forward links.
    It sends `+MMHOLD` on the forward links of its peers to it. A request has the origin ID of the node that lags and a
    sequence number. The peers relay each new request once (at most 8 hops) and ignore copies and older requests. Thus
    all writers of the mesh slow to the speed of the slowest link. When the link catches up, the node sends a release (a
    request with ttl 0). The peers then end the hold for that node at once.
    These do not wait: reads, the frames of the peer links, and all commands of the primary link. The deletes that a
    node sends as is in its stream also do not wait. These are `UNLINK`, `DEL` or `HDEL` of an expired or evicted key or
    field.
    Before, such a delete waited in the stream of a node that held. The frames and ACKs of the stream after it waited
    too, and the links to that node lagged. The hold then kept itself until each link stopped to hold after 2 seconds.
    With expiring keys, a stall of 1 second of one node held the writes of the whole mesh for 2.5 to 5 seconds. Now a
    short stall of one node holds the mesh writes only for the stall (from the time mark on) and about one round trip.
    A link can get no ACK for 2 seconds while it has frames for the peer (a stopped peer). Such a link stops to hold the
    writes until it is below half of each mark (`mm_flow_stalls`, log "does not catch up"). Then the old limits apply
    (`MMQUEUEFULL`, output buffer limits). A node that relays writes to the stopped peer can hold for 2 seconds more.
    Thus a client write gets `MMQUEUEFULL` only for a primary link that does not catch up. Without flow control, a write
    load higher than a link can send fills the output buffer of the replica link or the replay queue. Then the link
    closes, the backlog is not sufficient, and a full sync with merge follows.
    A node with an older version answers `REPLCONF mm-hold` with an error. The node logs the error once and does not
    send the request on that link again. It shows `mm_hold_unsupported=1` in the `master_<n>` line of that upstream. An
    older node ignores the origin of a request and a release. It holds for the 200 ms of the request. The node checks a
    peer replica of an older version (no capability `mm-ack`) only by its size.
    A node can load its data while its links are up (`DEBUG RELOAD`, `DEBUG LOADAOF`, the load or the merge of a full
    sync). Such a node does not read the frames of its links until the end of the load. It tells its direct peers each
    500 ms, with a release with the pair `mm-hold-load <ms>`, or with a third field on `+MMHOLD`. It does this for all of
    a full sync (the load of the RDB and the merge after it), and again at the end. A peer does not hold the writes for
    its links to a node that loads (`mm_flow_loading_peers`). Such a link stops to hold at once, as a link that does not
    catch up. The node catches up after the load without a hold. While the notices come, only a link near the limit
    that closes it holds the writes. A link is near that limit at 3/4 of `rreplay-pending-max-entries` or of the
    replica output buffer limit. Thus the clients wait and get no `MMQUEUEFULL`. Without a notice for 2 seconds, the
    load of that peer ends for its peers. A peer that sends nothing (stopped) does not hold the writes.
    A peer can give no sign on any link of a node for 2 seconds. That is no ACK, no `+MMAPPLIED`, no reply, no request
    and no load notice. That peer is then stalled for that node (`mm_flow_stalled_peers`). All links to it stop to hold at once,
    also a link that gets writes only later. The node tells its peers each 500 ms in its requests. It uses the pair
    `mm-hold-stalled <IDs>`, or the field `stalled=<IDs>` on `+MMHOLD` for a peer with the capability `mm-hold-stall`.
    Thus their links to that peer do not hold for 2 more seconds. A stalled peer that gives a sign again is not
    stalled. Without a sign, the peer stays stalled, also if a link to it connects again.
    Thus a stopped peer holds the client writes of the mesh once, for at most about 2 seconds. This is also true for a
    peer that a node cannot reach, for example after the node lost its network interface.
    A link that returns with a backlog is in catch-up. This is one of these links:
    - A link that connects again (a forward link, a partial sync of a peer replica).
    - A link to a peer that was stalled.
    - A link that did not catch up and whose peer sends ACKs again (`mm_flow_resumes`).

    The backlog of a cut or a stall can take the link many seconds. An example is 10-30 s on a lossy WAN link after a
    cut of 25 s.
    In catch-up, a link above a mark holds the writes only in one case. The condition: own units since the start of
    the catch-up are more than half of the units that the peer acknowledged since the start. Own units are own frames,
    or bytes of own writes in the stream. Own units while the link is below its marks do not count. Frames of other
    origins that come after the start are backlog of their origins. Examples are a relay, or the frames that the node
    applies and forwards in its stream. Their origins hold their own writes. Thus the writes get about half of the rate
    of the link in short holds. A write waits for some ACKs, not for the catch-up. The backlog decreases by at least the
    other half. The catch-up ends at the latest when the peer acknowledged twice the units of the start. The catch-up
    ends when the units of the start have their ACK and the link is below half of each mark. The marks then apply again.
    A forward link in a closed mesh carries only the frames of this node. It holds only the writes of this node and
    sends no hold request. The stream to a peer replica carries the writes of all origins. This stream and the forward
    link of a node that relays hold the mesh. A catch-up that holds stops to hold as above if it gets no ACK for
    2 seconds after its start or after its last ACK. It also stops to hold if its peer is stalled or loads. A link that
    returns after a cut of more than 2 seconds waits for the first ACK of the new link. This is not a stall. Before
    T-448, each heal logged "does not catch up" and counted a stall. The guard near the limit that closes a link, the
    queue limits and the relay hold do not change. INFO: `mm_flow_catchups`, `mm_flow_catchup_links`,
    `mm_flow_lag_reason:catchup`. Log: "came back with a backlog" and "catches up again".
22. Expires. Each node expires keys itself at the absolute TTL of the key. An expire is a delete of the key at the time
    of the TTL. The writes from before the TTL go, and the writes after it stay (all types). A node that expires a key
    sends the expire to its peers (`MMEXPIRED <key> <ms>` in an RREPLAY frame). A peer can have a later TTL from a TTL
    write that was still on its way. That peer then deletes the same writes. Thus the earliest expire of all nodes wins.
    A TTL write can make the TTL later and arrive at a node after its expire time. If that write is from before the
    TTL, it is lost on all nodes. A TTL write from after the TTL stays. The next write that makes the key gets that TTL
    on each node. This is also true on the node where a client wrote the key. The TTL of a key is the TTL of its last
    TTL write. A TTL write that arrives after newer writes of other nodes expires the key at once, before these writes.
    A node can have applied all frames from before the TTL from each peer (a full mesh with heartbeats). Such a node
    sends no frame, because all nodes then expire the key in the same way. INFO multimaster: `mm_expire_sent`,
    `mm_expire_skipped` (no frame), `mm_expire_received`, `mm_expire_split` (an expire that kept newer writes). A node
    of an older version closes the link on `MMEXPIRED`. Upgrade all nodes of a mesh together.
23. A plain replica of a multi-master node keeps the list IDs of its primary. If multi-master changes to off on the
    primary, the primary removes its list IDs (with `lazyfree-lazy-server-del` in the lazy free thread). It sends
    `MVCCSTATE LISTCLEAR ALL` to its replicas. The replicas then remove their list IDs too (with
    `lazyfree-lazy-user-flush`). If multi-master is on again, the replicas take the new list IDs from the writes of the
    primary. A replica of an older version answers an error to this item. It logs the error and continues with
    `propagation-error-behavior ignore`, the default. Upgrade the replicas with their primary.
    A replica applies the frames of its primary itself, with the rules of its primary (`mm_rules`). The RDB of a full
    sync has the AUX field `mm-rules`. The RDB of a replica, for its own replicas, has it too. The primary sends
    `MVCCSTATE RULES 0` or `1` to its replicas when multi-master changes to off or on. Thus a plain replica of a
    multi-master node applies the multi-master rules (for example the TTL part of an old `RESTORE`, note 24). A replica
    of an active replica without multi-master applies the frames as before. An active replica without multi-master
    applies the frames as before also when it is a replica of a multi-master node. A replica of an older version
    answers an error to `MVCCSTATE RULES` and applies the frames as before. Upgrade the replicas with their primary.
    Each RDB and each AOF base has all key clocks. This includes the RDB of a replica, of a `SHUTDOWN`, of an AOF
    rewrite and of a full sync. It also includes an RDB snapshot (BGSAVE, SAVE, save points) of a multi-master node.
    `mvcc-rdb-clock-max-entries` is deprecated and has no effect. The server accepts the config, so an old config file
    starts. INFO `mvcc_rdb_clock_entries_dropped_last_save` stays 0. An older version kept only the newest key clocks in
    a snapshot of a multi-master node. After a restart from such a snapshot (a crash, `kill -9`, `SHUTDOWN NOSAVE`),
    the restart repair merged only the keys with writes after the save. The older keys stayed without a clock. The
    digest of the node then stayed different from its peers with the same frames and the same data
    (`mm_status:diverged`). This lasted until a repair of the divergence (`mm-divergence-repair`, on by default). After
    a clean restart, a node continues with a partial sync to its primary (note 29). A replica has no restart repair. It
    can continue with a partial sync after a restart from its RDB or AOF. Thus each key needs its clock there. Else a
    stale frame that the primary relays applies on the replica. Cost: the key clocks go in AUX fields `mvcc-kc-<n>` of
    about 64 KB. The save compresses each field as one value (with `rdbcompression yes`). This gives about 15 bytes for
    each key clock with its tie-break. The older format, with two AUX fields for each key clock, uses about 130 bytes.
    The save uses 16 bytes of memory for each key clock (as a full sync). The replica keeps these clocks in memory also
    without this rule. A load reads both formats. A multi-master replica sends `REPLCONF capa mm-kc`. The RDB of a full
    sync to a replica without it (an older node or a plain replica) has the older format. Thus a rolling upgrade keeps
    the key clocks. An RDB file of this version on disk needs this version or newer to load its key clocks.

24. Conditional writes. A write with a condition goes to the peers only if it changed the data on its node. Each peer
    applies it as the plain write, because the origin applied it. Each peer applies `SETNX` as `SET`, `MSETNX` as
    `MSET`, and `SET` and `MSETEX` without `NX`, `XX`, `IFEQ` or `IFNE`. Another node can have another value, so the
    condition can give another result there. `MSET`, `MSETNX` and `MSETEX` are a write of each key, and each key wins
    or loses by its own clock.
    - The TTL of a string key is the TTL of its newest TTL write. This rule applies to a `SET` or `MSETEX` with a TTL,
      or without `KEEPTTL` (no TTL). Such a write can be older than the value of the key but newer than its last TTL
      write. It then still sets the TTL of the key. Thus a newer `SET ... KEEPTTL` keeps the same TTL in each order of the
      frames. A `SET` or `MSETEX` of this kind that is also older than the last TTL write changes nothing. It counts as
      a stale frame (`rreplay_stale_relayed`).
    - `RESTORE` of a string has the same TTL rule, with `ABSTTL` or with a TTL from the time of the write. `0` is no
      TTL. `IDLETIME` and `FREQ` stay local. This includes the writes that go to the peers as
      `RESTORE ... REPLACE ABSTTL`: `RENAME`, `COPY`, `MOVE` and the other derived writes. A peer applies `RESTORE`
      without `REPLACE` as `RESTORE ... REPLACE`, because the origin applied it. An older `RESTORE` still loses to a
      newer value.
    - A `DEL`, `UNLINK` or flush can be older than the value of a string key, but newer than its last TTL write. This
      occurs when a newer `SET ... KEEPTTL` came first. Such a command removes the TTL of the key, because in clock
      order the key had no TTL to keep. A write of another type that loses to the string key does not change its TTL.
    - `HSETEX` with `KEEPTTL` goes to the peers as `HSETEX` of each field, with the TTL that the field has after the
      command (`PXAT`, or no TTL). The reason is that another node can have another TTL for the field, and a write of
      the value sets the TTL of the field.
    - Field TTL writes are `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HPERSIST`, and `HGETEX` with a TTL
      option. Such a write goes to the peers as `HPEXPIREAT` or `HPERSIST` of the fields that have the resulting TTL,
      without the values. Its clock is the TTL clock of the field, apart from the clock of the value. A partial write
      of the field (`HINCRBY`, `HINCRBYFLOAT`) can be older than the field TTL write and come later. That partial
      write is not lost, and the field keeps the TTL of the newer TTL write. A field TTL that ends before the clock of
      an older partial write does not expire the field for that write. The field gets the TTL of the TTL write in
      clock order. A write of the value that is newer than the field TTL write replaces it. A node of an older version
      closes the link on such a frame. Upgrade all nodes of a mesh and their replicas together (note 12).
    - `XSETID` cannot make the last ID of a stream lower on a multi-master node. The error is "The ID specified in
      XSETID is smaller than the last ID of the stream (multi-master)". Thus `XSETID` only moves the last ID up on all
      nodes. The AOF and a primary link apply `XSETID` as upstream. `XSETID` also sends the stream key
      (`MVCCXADD <key> 0-0 0`, as `XGROUP CREATE`). Thus a `DEL` that is older than the `XSETID` keeps the stream with
      its last ID on all nodes. The stream is empty if it has no newer entry. A peer gives the clock of an `XSETID` to
      the key, also when the `XSETID` does not move the last ID up. Thus the nodes have the same `mm_digest`.
    - The last ID of a stream is the last ID of the clock order of the writes, in each order of the frames. A `DEL`
      can be older than newer entries (applied in place). After such a `DEL`, the last ID is the highest ID of the
      `XADD` and `XSETID` writes that are newer than the `DEL`. An `XADD` that is older than a newer `XDEL` of its
      entry still makes the stream and moves its last ID up. Each node keeps these writes for each stream until the GC
      removes them (`mm_stream_last_ids`). The last ID is in `mm_digest`. The entries-added counter and the max deleted
      entry ID are local to each node, as the consumer groups. A plain replica gets the same last ID as its primary
      (note 23).
    - A node of an older version applies the conditions again and can keep another value. Upgrade all nodes of a mesh
      together.
25. ACK of a frame and WAITAOF. A node sends the ACK of a frame of a peer only when the frame is durable by its own
    AOF policy. Until the ACK, the peer keeps the frame in its replay queue. The peer sends the frame again after a
    lost link or a restart of the node. The node sends the ACK at these times:
    - `appendonly yes`, `appendfsync always`: after the AOF write and fsync of the frame.
    - `appendonly yes`, `appendfsync everysec`: after the background fsync of the frame (about 1 s, up to 2 s on a busy
      disk). A crash of the host does not lose an ACKed frame.
    - `appendonly yes`, `appendfsync no`: after the AOF write of the frame. The node does no fsync, so the frame is in
      the page cache of the kernel. A `kill -9` of the node does not lose the frame, but a crash of the host can lose
      it. This is the same as for the client writes of the node with `no`.
    - `appendonly no` (also while the first AOF rewrite of `CONFIG SET appendonly yes` runs): after the frame applied.
      The node has no durability to wait for. A restart gets the data again with a full sync.
    The node tells the peer as `+MMAPPLIED <count>` that frames applied while their ACKs wait for the AOF. The flow
    control of the peer (note 21) counts only the frames that did not apply. This applies to the apply lag, the size of
    the link and `MMQUEUEFULL`. Thus the wait for the fsync does not hold client writes. The replay queue keeps the frames until
    the ACK. With `everysec`, `rreplay-pending-max-entries` must hold about 2 s of the writes of the peer on the link.
    When the queue cap drops sent frames before their ACK, a lost link then needs a full sync with merge. A node of an
    older version ignores `+MMAPPLIED` and counts the frames until the ACK.
    `WAITAOF <numlocal> <numreplicas>` on a primary counts a multi-master replica when the replica applied the writes
    of the primary up to the offset of the call. The replica must also fsync these writes in its AOF
    (`appendfsync always` or `everysec`). With `no`, the replica never counts, as upstream. A frame that waits on the
    replica for older writes of its key does not count yet.
26. One copy of each write to a peer that replicates from the node. A peer can be an online replica of the node and
    also an upstream of the node (a closed mesh). An online replica of the node has the node as its primary, and it
    sent an ACK after the load of its sync. In that case the replication stream already brings each own write of the
    node to the peer. The forward link to that peer then carries only a reference frame for each own write
    (`RREPLAY <origin> <dbid> <replay-id> <clock> MMREF`, no payload). The queue, the order, the ACKs, the heartbeats
    and the flow control of the link stay as before. The peer sends the ACK of a reference frame when the frame from
    the stream applied and is durable by its AOF policy (note 25). If the stream did not bring the frame yet, the peer
    waits for the stream on that link (at most `repl-timeout`). If the stream can not bring the frame (the peer has no
    primary, or another primary), the peer closes the link. The node then sends all frames without ACK again in full
    on the next link. While the peer is not an online replica of the node, the node sends its writes in full. Only
    nodes of this version use reference frames (`REPLCONF capa mm-ref`). `INFO multimaster` has these fields:
    - `mm_rx_stream_frames` (frames received on the primary link)
    - `mm_rx_peer_frames` (frames with a payload received on forward links of peers)
    - `mm_rx_ref_frames` (reference frames received)
    - `mm_ref_sent` (own writes sent as a reference frame)
    - `mm_ref_waits` and `mm_ref_waiting` (reference frames that waited for the stream, and that wait now)
    - `mm_ref_fallbacks` (links closed because the stream did not bring a frame).

    A mesh of 3 or more nodes: the stream of the primary P of a peer carries each frame that P processes. These
    frames include the writes of a third node X. After the stream of P brought a frame of X, the peer tells X on the
    forward link of X (`+MMREFVIA <origin of P>`). X then sends its writes to the peer as reference frames that name P
    (`RREPLAY <origin> <dbid> <replay-id> <clock> MMREF <origin of P>`). X sends them in this form while its own link
    to P is up and P is not stalled (note 21). The peer waits for the stream of P as above. Such frames can have no
    ACK yet when the link of X to P stops, or when P is stalled. Then X closes the link to the peer and sends these
    frames again in full. P can also have a stream without the writes of X: after `CONFIG SET multi-master-no-forward yes`
    or `CONFIG SET multi-master no` on P. P tells this at once on the forward link of X (`+MMREFSTREAM 0`), and on each
    new link while `multi-master-no-forward` is on. X then closes the links with such frames and sends full writes to the
    peer. After `CONFIG SET multi-master-no-forward no` (`+MMREFSTREAM 1`) X uses P again. Before this version, the
    writes of X waited on the peer for up to `repl-timeout`, without data loss. P and X need this version for this.
    The primaries of the peers can make a loop that does not hold X (for example A and B
    replicate from each other). In that case one node of the loop (the lowest origin ID) gets the payload from X.
    Else no node of the loop would process the write. That node also gets the write back in the stream of its
    primary, and drops it as a copy (this copy stays). Only nodes of this version use it (`REPLCONF capa mm-ref-via`
    on the forward link). `INFO multimaster` has these fields:
    - `mm_ref_via_sent` (own writes sent as a reference frame through a via node)
    - `mm_ref_via_drops` (links closed because their via node stopped, is stalled, or has a stream without
      these writes)
    - `mm_rx_echo_frames` (own frames that came back on the stream of the primary).

    No own writes back on the stream. The stream of the primary of a node does not send the own writes of the node
    back to it. Before, the node got them and dropped them. In a mesh of 3 nodes with writes on all nodes, they were
    one third of the bytes of each stream. The node tells its primary its origin and the first replay id of its
    process (`REPLCONF uuid <origin> mm-echo-skip <id>`). The backlog stays one buffer for all replicas, with each
    frame. The cover claims, a PSYNC and a plain replica need these frames. Only the write to that replica leaves out
    each run of own frames of the replica from that id on. In place of each run, it sends `REPLCONF mm-skip <n>`
    (n: the bytes that it left out). The replica moves its offset of the stream by n, so its offset stays the offset
    of the primary. PSYNC, `REPLCONF ACK`, WAIT and the flow control do not change. The marker does not go into the
    stream of the replica. Own frames from before a restart of the replica go in full: the replica applies them, as
    before. A run not longer than its marker goes in full. A primary of an older version keeps the full stream: it
    does not know `mm-echo-skip`, and the node logs a note at the sync. With stream compression (`repl-compression`)
    the markers go in the compressed stream. The primary compresses the stream bytes and the markers of each batch.
    So the compression and the filter both save bytes. `INFO multimaster` has these fields:
    - on the primary: `mm_echo_skip_frames`, `mm_echo_skip_bytes`, `mm_echo_skip_markers` (frames, bytes and markers
      left out for replicas), `mm_echo_skip_index` (frames of the backlog in the index of the filter)
    - on the replica: `mm_rx_skip_markers`, `mm_rx_skip_bytes`.

    No frames of the replica back on the stream. In a cycle of primaries, two nodes replicate from each other. There
    the stream of each node also leaves out, for the other node, the frames that came from the stream of that node.
    The other node processed them first. In a mesh of 3 nodes, one node of the cycle gets the writes of the third
    node. That node got each of them again: half of its stream frames. The primary answers `mm-echo-skip` with
    `+MMBOOT <origin> <first replay id of its process>`. So the replica knows which process of its primary sent each
    frame. The primary leaves out only frames of the same process as the replica connection. So a restarted node
    (also from an older RDB) gets them in full. `INFO multimaster`: `mm_loop_skip_frames`, `mm_loop_skip_bytes`.
    (`mm_echo_skip_*` counts only the own frames of the replica.)

    With `multi-master-no-forward yes` the stream of the node has all frames and Pub/Sub messages that it processes,
    for its plain replicas. Each multi-master replica gets a marker in their place, so the node does not relay them.
    `INFO multimaster`: `mm_nofwd_skip_frames`, `mm_nofwd_skip_bytes`. With stream compression the markers are in the
    compressed stream too.

    The cost of a write. The node encodes each own frame one time. The replication stream, the forward link (also its
    reference frame) and the replay queue use the same bytes. Each key has one entry for its key clock and its
    tie-break. The entry has the clock, a number of 64 bits for the tie-break and a copy of the key name. For a string
    key with a name of 12 bytes this is about 62 bytes of memory (measured with 100,000 keys). `INFO multimaster` has
    these fields:
    - `mm_own_frame_encodes` (own frames encoded)
    - `mm_key_state_lookups` (lookups of the key clock table and of the pending epoch changes). A local write of a
      new key does about 3.

    With `multi-master no` nothing of this runs.
27. `WAIT` and `WAITAOF` on a node with a primary. A multi-master node accepts `WAIT` and `WAITAOF` also when it has a
    primary. A plain replica still gives the error of upstream. The node does not put `REPLCONF GETACK` in its
    replication stream. In a cycle of primaries (A and B replicate from each other), that line loops without end.
    When a client blocks, the node sends `+MMGETACK <offset>` on the forward links of its peers. This line is not in
    the stream, and no node relays it. A multi-master replica of the node sends `REPLCONF ACK` when it applied the
    stream up to that offset. With the AOF on, it sends one more ACK when its FACK offset (note 25) gets to that
    offset. So `WAIT` returns when the write applied on the replicas. `WAITAOF` returns when the write is fsynced
    there: some ms with `appendfsync always`, at the next fsync with `everysec`. A plain replica of the node and a
    node of an older version have no forward link that reads the line (`REPLCONF capa mm-getack`). They count at
    their ACK of each second. A node without a primary puts `REPLCONF GETACK` in its stream as upstream.
28. valkey-search (`libsearch.so`) with multi-master. Use the valkey-search build with merge support (branch `mm` of
    the valkey-search copy of this fork). The upstream module loses index entries after a merge (below). Load it on
    each node (`loadmodule /usr/lib/valkey/libsearch.so`).
    - `FT.CREATE` and `FT.DROPINDEX` go to the peers as frames. A write command of a module without keys applies on
      each node in the order of its origin. The module puts the multi-master write clock and the origin ID of the
      node (`ValkeyModule_MultiMasterWriteClock()`) in the definition. It sends
      `FT._MMINDEX CREATE|DROP <clock> <origin> <arguments>` to the peers, the replicas and the AOF. Of the
      definitions and drops of one index name, the higher clock wins. The higher origin ID wins a tie. The result is
      the same on each node, also after a partition. A newer `FT.CREATE` on another node replaces the definition, and
      the module builds the index again. The module ignores an older `FT.CREATE`. An `FT.DROPINDEX` newer than the
      definition drops it. The module keeps the drop (also in the RDB), so an older `FT.CREATE` does not come back. A
      normal client can not run `FT._MMINDEX`.
    - Each node indexes the writes of its peers from the keyspace notifications of the replayed writes. Modules see a
      write of a peer as a replicated write (`VALKEYMODULE_CTX_FLAGS_REPLICATED`), as a write of a primary. They
      cannot block the client that applies it.
    - A full sync with merge sets `VALKEYMODULE_CTX_FLAGS_MERGE_LOADING`. Examples are a node that missed more than its
      backlog or its frame queue, a restart repair, and a first contact. The module then picks for each index name
      the newer of its own definition or drop and those of the peer. The load reads only the definitions of the peer
      (not the index content). Each key that the merge changes fires one keyspace notification at the end of the
      merge (`VALKEYMODULE_CTX_FLAGS_MERGING`):
      - `restore` for a key that the merge added or replaced, or whose elements it changed
      - `del` for a key that it removed
      - `expire` or `persist` for a TTL change.

      The notifications go to modules, and to clients if `notify-keyspace-events` has `g`. A key that did not change
      gets no notification. So a local index whose own definition wins keeps its content and gets only the changed
      keys. There is no backfill, and a search finds all keys during and after the merge. The module builds an index
      again from the merged keys only in these cases:
      - a new or changed definition (the definition of the peer wins)
      - a local index that was still in backfill
      - a database with a newer flush from the peer
      - a failed merge load
      - a server without the notifications.

      This is a backfill, as after `FT.CREATE`. A search on that node can miss keys until the backfill ends (`FT.INFO`:
      `backfill_in_progress 0`). `INFO search`: `search_mm_merge_indexes_kept` and `search_mm_merge_indexes_rebuilt`
      (counts of index schemas of merge loads). Cost: if a module listens, the notifications make a merge of 200000
      changed keys about 10% slower. That is 1.66 s in place of 1.51 s, without the work of the module. Without a
      listener there is no change.
    - A `FLUSHALL` or `FLUSHDB` of a peer removes only the keys that are not newer than the flush. A newer key of
      another node stays. Each key that the flush removes fires a `del` keyspace notification, as a `DEL` does. The
      notification goes to modules, and to clients if `notify-keyspace-events` has `g`. So the module removes the key
      from the index. If the flush removes all keys of a database, the node also fires the FLUSHDB start and end events
      of modules for that database. The local command does the same. The flush in a full sync with merge fires no
      FLUSHDB events. Each key that it removes gets its `del` at the end of the merge (above).
    - A `FLUSHALL` or `FLUSHDB` drops each index definition of its database that is older than the flush. This occurs
      on each node, also on a node that keeps a newer key. Each node keeps the flush with its clock (in the RDB). So a
      merge, the AOF or an older `FT.CREATE` of a peer does not restore the definition. An `FT.CREATE` newer than the
      flush (on another node during a partition) stays on all nodes. The module gets the flush and its clock from the
      server event `ValkeyModuleEvent_MultiMasterFlush` (not in cluster mode, not with the coordinator).
    - Limits: a `SET` over an indexed hash (also without multi-master) leaves the old entry in the index (T-312).
29. A drop of the primary link continues with a partial sync. This is also true in a cycle of primaries (A and B
    replicate from each other, a mesh). After a drop of a link that was up, a node with more than one upstream connects to the same
    primary again. That primary has the replication ID and the backlog of the stream, so a `PSYNC` continues it. Only
    these events make the next upstream the primary:
    - an error of that connection (the primary is down, a handshake error or timeout)
    - a timeout of the link (a stalled primary, `repl-timeout`).

    This is a primary switch (see below). Each node has its own replication ID.

    Primary switch: the node sends its progress with the `PSYNC` (`PSYNC <ID> <offset> MM-SWITCH <origin>:<cover>,...`).
    The progress gives, for each origin, the clock up to which the node has all frames of the origin. Each 100 ms the new
    primary notes positions of its stream. Its backlog can have a position before which the node has each frame of
    the data of the new primary. Then the new primary continues its stream for the node from there (`+MMSWITCH`, log
    line "partial resynchronization of replica ... after its primary switch"). This needs no RDB and no merge. The
    node drops the frames that it has already (`mm_switch_dropped`, and the progress and range counters). In these
    cases the new primary does a full sync with merge, as before:
    - the backlog does not go back far enough
    - the new primary merges or runs its restart repair
    - `multi-master-no-forward yes`
    - a repair sync
    - a merge changed the data of the new primary after the node followed it, and that primary had a divergence or a write in
      doubt: the frames do not show these changes, so this sync has all keys (no filter by the data cover)
    - a restart repair of the node
    - a node that had no primary (`REPLICAOF NO ONE`, then `REPLICAOF`)
    - cluster mode
    - an older version on one side.

    The log line is "PSYNC of replica ... with its progress (MM-SWITCH): no partial resynchronization", with the
    reason. Set `repl-backlog-size` for the writes of the longest expected outage. `INFO multimaster` has these fields:
    - `mm_switch_psyncs` (such `PSYNC`s that the node accepted as primary)
    - `mm_switch_refused` (such `PSYNC`s that needed a full sync with merge). The first sync of a node counts too.
    - `mm_switch_continues` (switches of this node without a full sync)
    - `mm_switch_points` (positions now)
    - `mm_forgotten_origins` (origins without progress whose frames are in the data). The RDB keeps them (AUX
      `mm-forgotten`).

    Data cover: for each origin, the highest clock up to which this node has all writes of that origin. It is a lower
    bound of the data. The cover above is not one. Frames do not raise it, because frames can come out of the order of
    their clocks. The origin tells each forward link the first clock that the link can lack
    (`REPLCONF mm-data-from <clock>`). This is its clock at the start of the link, or the highest clock of an own frame
    that the link lost. A link can lose a frame by the queue cap, a repair request or a reload. After that, a clock
    heartbeat and `REPLCONF mm-data-clock <clock>` raise the data cover. The origin sends them at most every 10 ms,
    when it sent the frames before that clock. A full sync from a primary and a full sync with merge take the data
    covers of the RDB (AUX `mm-data-cover`). The stream of the primary sends them too (an entry `+D=<data epoch>` in
    the cover claims). The replica takes them only while it has the data epoch of that primary (from its RDB or from
    `+MMSWITCH`). A new process of an origin (boot went back) sets its data cover to 0.

    A start can have lost own frames. This is the case with no clean shutdown save, or with no data and no
    `mm-node.local` with the origin ID of `multi-master-origin-id`. Such a start keeps the data covers of the loaded
    save until the restart repair merged from the upstreams. This includes the own origin. Without data there are no
    data covers. In that time, links, stream claims and relay claims do not raise them. The reason: the old process
    can have acknowledged frames that the save does not have. With the AOF on, the node writes its data covers to the
    AOF each second when they change (`MVCCSTATE DCOVER`). It also writes them after each start of an AOF rewrite. So
    the AOF load takes the last record. Each write that the record counts is in the AOF before the record. The node
    writes a change that only raises clocks only after other writes went into the AOF. So an idle node does not grow
    its AOF. In the same way, an idle node in a full mesh sends the stream claim (`REPLCONF mm-cover`) at most each 10
    seconds. It also sends it after each new sync of a replica. The node sends it each second with writes, or when a
    replica has no direct link from an origin (a line A-B-C). A new run, origin or tag goes at once.

    After a clean shutdown each link keeps its `mm-data-from` clock (AUX `mm-link-data`). So the frames of the saved
    queue raise the data cover of the upstream again. With `multi-master-no-forward` the stream of the primary sends
    only the data cover of the primary itself. `MM-SWITCH` sends the data covers (progress starts with `+D,`). Older
    peers do not send `mm-data-from`, so their data cover stays at what merges give.

    After a start that is not from the save of a clean shutdown, a node takes `mm-data-from` only with
    `mm-data-fresh <boot>` (its first replay id). This is because the old process can have acknowledged frames that
    the data does not have. Also, the restart repair does not merge from an origin that is not an upstream. The node
    replies `+MMDATAFRESH <boot>`, and the origin sends `mm-data-from` again for that process, at least at its frame
    clock. The same applies to a node with a new origin ID: another process can have run at its address. An origin
    whose data the node lacks also asks the node for a merge session
    (`REPLCONF mm-first-contact`). So the node gets at once the frames that its old process acknowledged
    (`mm_restart_merge_requests` on the origin).

    Process tags: each process of an origin has a tag (gen, boot, floor).
    - The gen counts the processes of the origin ID (second line `gen <n>` of `mm-node.local`, also in the RDB).
    - The boot is its first replay id.
    - The floor is its clock at the start. Each write of the process has a higher clock.

    At the start the node writes the gen to the disk before it opens a link or takes a write. It writes a new
    `mm-node.local` from a temporary file, then does fsync, rename, and fsync of the dir. So a crash of the system can
    not make the next process take the same gen. While it runs, the node writes the file in place. A power loss can damage
    it, so the file has a checksum in its last line (`sum`), and `mm-node.local.copy` has the last content that is
    safe on the disk. The start uses the copy if `mm-node.local` is damaged, and the log shows it. If you remove
    `mm-node.local`, the node removes the copy too. The origin sends its tag on its forward links
    (`REPLCONF mm-data-tag`). Each node sends the tags that it knows on its forward links (`REPLCONF mm-data-tags`) and
    in the stream claims. It also sends them in the RDB (AUX `mm-data-cover`) and with `PSYNC` (`MM-DATA-TAGS`). A
    node that learns of a new process of an origin lowers its data cover of that origin. It lowers it to the floor of
    the process (the next gen), to the lowest floor since the process that it knew (the chain, see below), or to 0.
    Relays and replicas do this too. So an origin whose clock went back after a
    restart can not make a filtered merge leave out its new writes. A data cover from a peer counts only with the
    same tag. An origin of an older version gets the tag (0, boot, 0): each new process of it sets its data cover to 0.

    Process chain: a node keeps the floors of its last processes (at most 64) in the line `chain` of `mm-node.local`. It
    sends this chain before its tag (`REPLCONF mm-data-chain`), and in the RDB and the stream claims. So a node can start
    again more than one time while it is away, and the keys that a peer deleted in that time stay deleted. The chain
    starts again in the cases below. A peer that knows only a process from before that can set its data cover to 0, and
    then old keys can come back:
    - The node cannot write `mm-node.local` at the start (for example, the disk is full), or the file is damaged.
    - An old copy of `mm-node.local` comes back from a backup.
    - A start of an older version is between: it does not write the chain.

    An older version replies with an error to `REPLCONF mm-data-chain` and uses only the tags.

    Relays (chains): a relay sends on each forward link `REPLCONF mm-relay-data` with, for each relayed origin, a base
    and its own data cover of that origin. The base is the highest clock of a write of that origin that came in one
    of these ways:
    - into the data of the relay before the frames of the origin went on the link without a gap
    - with a merge (AUX `mm-data-merged`).

    The upstream moves its data cover to the data cover of the relay if its own data cover is at the base. The claim
    holds for one process of the upstream (reply `+MMRELAYDATA <boot>`). The relay asks for this reply on each new
    link before its first frame. A new link before that reply keeps the runs while each of their frames is still in
    the queue of the link. The queue sends these frames again to the process that answers. A full sync of the upstream
    from the relay, or a merge session of the upstream from the relay (a repair), starts the runs again. An older
    upstream replies with an error and gets no claims. `INFO multimaster` has these fields:
    - `data_cover` in each `mm_origin_<n>` line
    - `mm_data_cover_own`
    - `mm_data_cover_stream` (1: the stream of the primary raises it)
    - `mm_data_cover_unanchored` (direct links without `mm-data-from`)
    - `mm_data_cover_floor_unknown`, `mm_data_epoch`, `mm_data_epoch_primary`
    - `mm_data_cover_link_raises`, `mm_data_cover_merge_raises`, `mm_data_cover_stream_raises`
    - `mm_data_cover_stream_losses` (frames of the stream of the primary that this node did not apply: see below)
    - `mm_data_cover_relay_raises` (relay claims that raised a data cover)
    - `mm_data_cover_relay_claims` (claims sent)
    - `mm_data_cover_relay_ignored` (entries not taken: another process, no sync, a data cover below the base, or a
      start that can have lost own frames)
    - `mm_data_cover_relay_runs_kept` (new links that kept the runs before the reply)
    - `mm_data_cover_aof_records` (`MVCCSTATE DCOVER` records written)
    - `mm_data_cover_aof_loaded` (records loaded)
    - `mm_data_cover_fresh_asks` (`+MMDATAFRESH` replies)
    - `mm_data_gen` and `mm_data_floor` (the tag of this process)
    - `mm_data_gen_synced` (the last gen that is on the disk)
    - `mm_data_tag_clamps` (data covers lowered by a new process of an origin)
    - `mm_data_tag_caps` (covers of a replica lowered by its tags for a filtered RDB or `MM-SWITCH`)
    - `data_gen` and `data_boot` (the tag of the origin) in each `mm_origin_<n>` line.

    Rejected frame: this is a frame of the stream of the primary that is not valid on the node. For example, the node
    does not know the command, or does not have the module or the database. Or the payload does not apply. The node
    does not apply such a frame and does not count it as processed. The frame does not go into the stream of the
    node, so its replicas never get it. The first reject closes the primary link before the frame, and the partial
    sync sends the frame again. A frame that failed for a short time applies then (log "... is not valid on this
    node ... the primary sends it again", `mm_stream_reject_resends`). If the node rejects the same frame again, it
    skips the frame. The link stays (log "... is not valid on this node also after a re-send ...",
    `mm_stream_rejects`). The frame is lost for the node. A merge session from the primary brings its keys (log "A
    merge session from the primary ... is queued: it brings the keys of the frame ..."). `mm_stream_reject_repair:1`
    and `mm_status:syncing` stay until the session completes. After a failed session, the node does a full sync with
    merge from the primary. The merge changes data, so the replicas of the node do a full sync and get the keys. The
    frame does not come again, so a frame that is always rejected does not loop. Some nodes do a full sync from the
    primary in place of the session. These are a node in cluster mode, a plain replica, and a node whose primary is
    not a configured upstream. Remove the cause, for example with the same modules on all nodes. Each new write of
    such a command costs a re-send and a merge session.

    `rename-command` is a local choice of a node. It changes the names that the clients of the node use. It does not
    change the names in the frames, merges and AOF of multi-master. A frame names each command by its original name.
    A write of a renamed command on this node goes to the peers with the original name. A node applies the frames,
    the merge steps and its AOF records by the original names. This is also true when it renamed or removed the
    command. A peer link is a replication link. A renamed or removed command does not stop the writes of the peers.
    So use ACL to limit the replication commands (`REPLCONF`, `RREPLAY`). The top-level commands of the links
    (`RREPLAY`, `MMPUBLISH`, `REPLCONF`) keep the upstream rule. If you rename them, the node does not have them, as an
    older version.

    The same rule applies to a frame on the forward link of a peer. The peer keeps the frame in its replay queue until
    the ACK, and sends it again on each new link. So before the rule, such a frame closed the link at each reconnect,
    and the frames after it never came. The first reject closes the link before the frame. The peer then sends the
    frame again (log "The frame ... on the forward link of peer ... is not valid on this node ... the peer sends it
    again", `mm_link_reject_resends`). The node can reject the same frame again, also on the link of another peer.
    Then it skips the frame, and the link stays (log "... is not valid on this node also after a re-send ...",
    `mm_link_rejects`). After the skip:
    - The frame gets its ACK, so the queue of the peer continues.
    - The node does not relay the frame.
    - The reply `+MMREJECTED <origin> <replay-id>` asks the peer to merge into the node. This is a merge push: a merge
      session, and the node keeps its primary. The log on the peer is "Upstream ... rejects the frame ... It merges
      from this node" (`mm_merge_push_requests`).

    The data cover of the origin of the frame stays below the clock of the frame until a merge brings the write. This
    merge must start after the skip. It is a merge from that peer, or an RDB whose data cover of the origin reaches
    the clock of the frame. So no claim of the peer or of the origin counts the write that the ACK told. The log is
    "MM data cover: a frame of origin ... is lost on this node", then "... a merge brought the lost frame ...".
    `mm_link_reject_repair` and `mm_status:syncing` stay until then. On the link of the origin itself the frame is a
    hole. The progress of the origin stays below it until the merge from the origin. In cluster mode the peer asks
    for a merge of the peer node (`REPLCONF mm-repair`), also between peer clusters. A merge in cluster mode is not
    filtered, so it needs no lost clock. A writer link of a writer replica drops the write in place of a merge
    (section 10).

    A frame of the stream of the primary that the node skips keeps such a lost clock too (the sender is the primary).
    The lost clocks are on the disk. They are at the end of the AUX field `mm-data-cover` of the RDB and of the AOF,
    as `+L,<origin>:<clock>:<replay-id>:<sender or ->,...`. In the AOF, this field is in its base, the
    `MVCCSTATE DCOVER` records and the mark of a clean shutdown. A node that starts from that save (also after a
    clean shutdown) keeps the data cover of the origin below the frame. So the heartbeats (`REPLCONF mm-data-clock`)
    of the origin do not raise it past the write that the node lacks. The node also asks the sender again for the
    merge. The log is "MM data cover: the loaded save of this node has a frame of origin ...", then "... get the ask
    for a merge into this node". The ask is a `+MMREJECTED` on each forward link of the sender. For a sender that is
    the primary, the node queues the merge session from the primary again (`mm_stream_reject_repair:1`). A merge from
    the sender that started before the last skip asks again in the same way. A replica can take a full sync from such
    a node. It keeps each lost clock of the RDB whose write it also lacks. So it still waits, and asks the sender
    after it becomes a primary. `DEBUG RELOAD` keeps the lost clocks in memory.

    From a lost frame on, the stream claims raise no data cover (`mm_data_cover_stream` 0). This lasts until the next
    full sync from the primary or primary switch. So the next filtered merge or full sync keeps the key of the lost
    write. The log is "a frame of the stream of the primary is lost on this node". `DEBUG MM-STREAM-DROP <count>` drops the
    next frames of the stream of the primary as such lost frames. `DEBUG MM-MERGE-COVER-OFF 1` sends no data covers
    with `PSYNC`. Both are for tests only.

    Filtered merge RDB: a node that can claim its cover also sends its data covers with each `PSYNC`
    (`... MM-COVER <origin>:<data cover>,...`). It also does this in a restart repair, with the data covers of the
    loaded save. It does not do this in these cases:
    - after a start without data, before its first full sync
    - in cluster mode
    - during a failover
    - with a diverged origin
    - with a divergence repair in its queue.

    The peer filters the RDB if all of these are true:
    - The RDB goes on a socket.
    - Each replica of the RDB sent its data covers.
    - Take the lowest data cover of these replicas for each origin. It is at or above the GC clock of the peer (or
      the last clock of that origin).

    Then the peer leaves out each key whose clocks (key, elements, op log) are all at or below that data cover. The
    log line is "leaves out the keys whose writes the replica has". For one RDB to more than one replica, it is "...
    of N replicas". An example is the two upstreams of a node in step 2 of its restart repair. Keys without a clock,
    list keys and all MVCC AUX state of the kept keys stay in the RDB. Else the RDB has all keys (log line "has all
    keys" with the reason). A divergence repair sends no cover, so the RDB has all keys. A merge session sends
    the data covers of the node before its `SYNC`. The merge sessions are: first contact, repair of lost frames or
    step 2 of a restart repair, merge push. It sends them with `REPLCONF mm-merge-cover <origin>:<data cover>,... mm-data-tags <tags>`. So the
    peer filters its RDB the same way. An older peer replies an error and sends all keys. An older peer ignores
    `MM-COVER` and sends all keys. An older replica sends no `MM-COVER` and gets all keys. `INFO multimaster` has these
    fields:
    - `mm_merge_filter_rdbs` / `mm_merge_filter_refused` (filtered and refused RDBs of this node as peer)
    - `mm_merge_filter_shared` (of the filtered RDBs, those for more than one replica)
    - `mm_merge_filtered` (filtered RDBs that this node loaded)
    - `mm_merge_filtered_keys` / `mm_merge_filtered_skipped` (keys in them and keys left out).

    A replica can wait for the fork of its filtered RDB (`repl-diskless-sync-delay`, or a child for other replicas
    that runs). While it waits, the GC of the node keeps the MVCC state above the covers of the replica. So the RDB
    stays filtered (`mm_merge_filter_gc_holds`: GC cycles that this hold lowered). A node that started without the
    save of a shutdown (also an empty node with a configured origin ID) tells its upstreams a data-from clock. It
    takes this clock from its frame clock, after its first sync or repair. So their data cover of it moves with the
    links from the start, also if it is the primary of no node.

    The received RDB of a full sync with merge can be at most 1/16 of the used memory (a disk load). Then the full
    sync with merge does not stop an RDB child of the node. The merge does not replace the data, so only the
    copy-on-write stays. Often that child sends a full sync to the same peer. For example, a new node asks its upstream
    to merge from it while it gets its first full sync from that upstream. A stop of the child made the peer start
    that sync again. `INFO multimaster`: `mm_merge_kept_rdb_children`.

    A node can save without a fork: start it with `forkless-infrastructure-enabled yes` (4 bytes more for each key) and set
    `forkless-policy prefer-forkless`. The default is `require-fork`. Then `BGSAVE`, the `save` points and the save before
    `mm-remove-deleted-keys` removes keys use a thread. So the node does not stop for the `fork()` and needs no
    copy-on-write memory for these saves. The RDB has the data and the multi-master state of the start of the save, as with
    a fork.
    - The AOF rewrite (`BGREWRITEAOF`, the automatic one and the one after a merge) uses a thread too. It forks with
      `aof-use-rdb-preamble no`. A `FLUSHALL` or `FLUSHDB`, also of a client, stops it, and it starts again. After two such stops,
      or after a failed check, the next rewrite forks. A save and a rewrite do not run at the same time, as with a fork.
      `INFO multimaster`: `mm_aof_forkless_rewrites`. `rdb_bgsave_in_progress` stays 0, `aof_rewrite_in_progress` is 1.
    - `MODULE LOAD` fails while such a save or rewrite runs.
    - The full syncs do not fork: to a plain replica, to a node of a cluster, and with merge, also when the RDB leaves out the
      keys whose writes the peer has (most full syncs between two nodes with data, `mm_merge_filter_rdbs`), and with
      `repl-compression`. The node writes the RDB to a temporary file in its `dir` and sends the file while
      it grows, also with `repl-diskless-sync yes`. More than one replica can use one file. A slow replica does not stop the
      save, and a new save can start when the file is complete.
    - The file needs the disk space of one RDB until the last replica has it. The node checks the free space first. If the free space
      is less than the size of the last RDB (or the memory of the data, if there is no RDB) plus 64 MB, the full sync forks.
      If less than 64 MB are free while the node writes the file, the full sync stops, the disk gets the space back at once,
      and the next full sync forks. The peer keeps the keys that it merged, as when a fork child stops, and syncs again. The file has no name in the
      directory, so `ls` does not show it.
    - These full syncs still fork: with too little free disk space (see above), one time after a full sync without a fork that
      failed, while the node imports slots, with a module that does not support saves without a fork, and to a replica without
      the EOF capability. So plan the memory for a fork if one of them can occur. `INFO multimaster`: `mm_sync_files` (full syncs without a fork),
      `mm_sync_files_open` and `mm_sync_files_bytes` (now), `mm_sync_file_no_space`, `mm_sync_file_failed` and, of these,
      `mm_sync_file_disk_full`. A file size limit of the process (`ulimit -f`) is a write error of the save, and the node goes on.
    - A merge that changes the data of the node does not stop a full sync that the node gives (`mm_merge_kept_syncs`). The
      replica gets the data from before the merge, and then the merged data with a second sync. The merge does not wait for the
      full sync. For another multi-master node the second sync has in most cases only the keys that the node does not have. It
      has all keys if the node does not know one of the origins yet (`mm_merge_filter_refused`). A plain replica gets the merged
      keys from the stream, or a second sync with all keys (next item). A backup with `valkey-cli --rdb` ends with the data from before the merge. While a fork child sends to a slow
      replica, an AOF rewrite and the next full sync wait for the child, as in Valkey without multi-master. These full syncs
      still stop (`mm_merge_dropped_syncs`) and start again: to a node that merges from this node but is not an upstream of
      it, with `multi-master-no-forward yes` for a node that merges and keeps its primary, with replies that wait for the AOF
      while the save runs, and from a fork child if the node loads a large RDB and the host does not have the memory for both.
    - A merge that changes the data of a node sends the changed keys to its plain replicas in the replication stream. An online
      plain replica does no full sync then (`mm_merged_feeds`). It applies all keys of the merge as one step, so a client sees all
      of them or none, and it serves no other command in that time. The keys of one merge can have at most half of
      `repl-backlog-size` (5 MB with the default of 10mb), and at most 10 MB. A larger backlog does not change the 10 MB, which also
      apply to the memory of the values. In a test, 21000 keys of 100 bytes (10 MB in the stream) stopped the primary for 83 ms and
      the plain replica for 33 ms, and 10000 keys (5 MB) for 37 ms and 17 ms. The latency event on the primary is `mm-merged-keys`. A
      small key takes about 400 bytes more than its value.
    - The plain replicas still do a full sync after a merge (`mm_merged_fallbacks`) when the changed keys are above half of
      `repl-backlog-size` or above 10 MB, when the node had a small data set (at most 10000 keys, clocks and tombstones in total), while the
      replication is paused (a failover), after a merge during the first full sync of the replica, and a replica whose output buffer has no space for the keys (3/4 of
      `client-output-buffer-limit replica`). A plain replica of an older version always does it, and so does each replica behind
      it: update the plain replicas too.
    - A plain replica does a full sync again and again. What you see: on its primary `mm_merge_replid_changes` and `sync_full` grow
      together, and `mm_merged_fallbacks` too (or the replica has an older version). The cause: a merge that cannot go into the
      stream gives an online plain replica a full sync of all keys. Each of these syncs ends, but the data of the replica can be up to two full syncs old, and the replica does not
      serve its data while it loads. What to do: read the reason in the log of the primary, set a `repl-backlog-size` of 20mb if it is smaller and
      the keys are too large, and make merges rare. A merge repairs a link that lost frames, so give the queues and the
      backlog the space for the longest outage of a link: a larger `rreplay-pending-max-memory` and `rreplay-pending-max-entries` (the lower
      limit counts) and a larger `repl-backlog-size`, on each multi-master node. Look for a link that goes up
      and down (`replay_pending_dropped` of the upstream lines in `INFO multimaster`).
    - A full sync without a fork takes longer: in a test with 1.6 GB of data, 6.5 to 10 s, and with a fork 4 s. The longest PING of
      the node was 13 to 32 ms, and with a fork 55 to 80 ms.
    - The writes of the clients during a full sync go to the output buffer of the peer. At 3/4 of the limit the node holds
      the writes of the clients until the buffer is at half of it (item 21, `mm_flow_guards`, `mm_flow_hold_ms`). So a longer full sync needs a larger limit. In a
      test with 1.6 GB of data, 30000 writes each second and the default of 64 MB, the node held the writes for 6 s of a sync of 10 s with a fork,
      and for 10 s of a sync of 14 s without a fork. Set the soft limit of `client-output-buffer-limit replica` to more than
      4/3 of (bytes of the replication stream each second) x (seconds of the save, the transfer and the load of the peer).
      `INFO replication`: the growth of `master_repl_offset` in one second is the first value. Set `repl-backlog-size` not above the soft limit.
    - A client that writes to a large value or to a key with a large multi-master state waits until the save has it.
      Frames of peers wait the same way (`mm_forkless_frame_waits`).
    - A merge does not stop the save. The save goes on during the merge, and its RDB has the data of the start of the save,
      without the keys of the merge. The merge takes longer while the save runs. `rdb_bgsave_in_progress` stays 1 to the
      end of the merge.
    - A `FLUSHALL` or `FLUSHDB` of a peer, also one that a merge brings, stops the save. It starts again later, after the
      merges of a restart repair. `INFO multimaster`: `mm_snapshot_restarts`.
    - At its end the save checks the multi-master state of the keys. If the check fails, the node deletes the file, writes
      a warning in the log and saves with a fork. `INFO multimaster`: `mm_snapshot_check_failures`. It must be 0: report it
      if it is not.
    - A module that does not declare `VALKEYMODULE_OPTIONS_HANDLE_FORKLESS`, or a slot import, makes the save use a fork
      (`forkless_fallbacks_module`, `forkless_fallbacks_slot_import` in `INFO`).
    - `INFO persistence`: `rdb_last_bgsave_type` has the method of the last save.

    While a restart repair runs (at most 120 s from its start), the node starts no `save` point BGSAVE. It also starts
    no scheduled BGSAVE and no automatic or scheduled AOF rewrite. The reason: each merge of the repair stops such a child, and the syncs that
    the upstreams ask for in step 2 waited for it. These BGSAVEs and AOF rewrites start when the repair ends.

    A full sync with merge that changes the data gives the node a new replication ID and closes its replicas. It does
    not close its own primary when that primary is also its replica. That replica follows the old ID. After a drop of
    its link, it continues with a `PSYNC` with the old ID. This is only for the same origin and the same process of
    it, or its next process after a clean restart (see below). Else a restarted node does a full sync with merge.
    `INFO multimaster` has these fields:
    - `mm_kept_replica_psyncs` (such `PSYNC`s that the node accepted)
    - `mm_kept_replica_restart_psyncs` (of them, the `PSYNC`s of a new process after a clean restart)
    - `mm_kept_replicas` (kept replicas now).

    A node can restart from the RDB of its `SHUTDOWN` (with `save` points, or `SHUTDOWN SAVE`). A peer that kept
    running continues with a `PSYNC` to that node. The condition: the peer has the stream of that node up to the
    offset of the RDB. The restored replication ID becomes the second ID of the node (`master_replid2`, up to
    `second_repl_offset`). The restarted node itself continues the stream of its own primary with a `PSYNC` too. The
    RDB of the shutdown has the position of the node in that stream (AUX field `mm-primary-stream`). This position is
    the replication ID of the primary, the offset and the DB. The node makes its cached primary from it (log line
    "continues the replication stream of its primary"). The primary of the shutdown becomes the primary again if it
    is still an upstream. So a clean restart gives no full sync on any node. The same is true after a restart from an
    AOF that ends with the mark of a clean shutdown (note 8).

    The node uses the RDB of a shutdown once. Before it serves, the node records the token of the RDB
    (`mm-shutdown-token`) in `mm-shutdown.local`. So after a crash after that start, the node loads the RDB again and
    does the restart repair. A full sync with merge stays in the cases below. Each case needs it, because the merge
    restores what the node can miss:
    - One of these events:
      - a crash or `kill -9`
      - `SHUTDOWN NOSAVE`, with an RDB only
      - a truncated AOF or an AOF without the mark
      - the second start from the same RDB of a shutdown.

      Frames that the old process applied (also ACKed frames of its peers) can be lost. So the restart repair runs
      (`mm_restart_repair`). It does a merge session from each upstream that is not the primary. Then each upstream
      merges from the node.
    - An RDB or AOF of an older version (no `mm-primary-stream`), or a primary of the shutdown that is not an upstream
      now. The node has no position in the stream of its primary.
    - The primary changed its replication ID while the node was down (a merge with changes, a crash of the primary).
      Or the backlog of the primary (`repl-backlog-size`) no longer has the offset of the node. In both cases the
      primary refuses the `PSYNC`.
    - A peer that has more of the old stream of the node than the loaded data (an older RDB). Also the replicas of
      the node after a merge with changes (a new replication ID).
    - The node was a kept replica of its primary: the merge of the primary changed its ID while the node was linked.
      And the primary did not get its restart notice. The primary link was down at the shutdown, or the primary is
      older. At a clean `SHUTDOWN` the node sends to its primary the token of its restart save and its offset in the
      stream. The log line is "sent the restart notice to the primary". The primary notes them with the kept entry.
      It accepts the `PSYNC` of the next process one time, only with the same token and at exactly that offset. A
      crash or a second start from the same save sends no token.
30. A clean restart of a primary keeps its replicas on it. A node sends `+MMRESTART` immediately before it exits if both of
    these are true:
    - It stops with a clean `SHUTDOWN` (also SIGTERM, `docker stop`).
    - It saved the state for a restart. This is the RDB of the shutdown, or with `appendonly yes` the mark of a clean
      shutdown in the AOF (note 8).

    It sends the notice on each forward link of a peer to it (capa `mm-restart`). An older node does not ask for it
    and ignores it. A node whose primary sent the notice keeps that primary for `multi-master-primary-restart-wait` ms
    (default 5000). In that time, a refused connection or a handshake error does not make the next upstream the
    primary. The node tries the primary again each second. A `-LOADING` reply (the primary loads its data) starts the
    time again. When the primary is back, its replicas continue with a `PSYNC` (no full sync, no merge). When the time
    ends without the primary, the next upstream becomes the primary, as before (a primary switch, note 29). Its
    replicas replace at once a primary that stops without a notice (crash, `kill -9`, network error). After such a
    restart the node repairs from its peers with a new replication ID. So a `PSYNC` to it is not possible, and a wait
    only delays the switch. The restarted node itself continues the stream of its own primary with a `PSYNC` (note
    29). While the replica waits, its client writes and the writes of the other nodes continue. The links to the
    stopped node are down and hold nothing. While a `SHUTDOWN` waits for the replicas (`shutdown-timeout`), the node
    pauses the writes and the frames of its links. It sends load notices to its direct peers (as during a load). So
    their links to it do not hold the writes of the mesh. `INFO multimaster` has these fields:
    - `mm_primary_restart_notices` (notices received)
    - `mm_primary_restart_waits` (restarts of the primary for which the node waited)
    - `mm_primary_restart_timeouts` (waits that ended without the primary).

    Not in cluster mode.
31. Blocked clients at a change of the primary. A multi-master node with `replica-read-only no` stays writable when it
    gets a primary or changes its primary peer. This applies to `REPLICAOF`, `MULTIMASTER ADD` or `REMOVE`, repair of
    lost frames, divergence repair, rotation of the upstreams and `FAILOVER`. Its clients blocked on keys (`BLPOP`,
    `BLMOVE`, `BZPOPMIN`, `XREAD BLOCK`, module blocks) and in `WAIT` or `WAITAOF` stay blocked. They get their reply
    as on a primary: no `-UNBLOCKED` error and no disconnect. A node with `replica-read-only yes` unblocks them
    as upstream. A plain replica does the same. So does a cluster node that becomes a replica, because multi-master
    is not active on it.
32. Write pause of an isolated node (`multi-master-min-peers`, `multi-master-min-peers-max-lag`). By default a node
    accepts the writes of its clients also while all its peer links are down. The frame queues and the full sync with
    merge give the writes to the peers later. LWW resolves the conflicts (availability first). With
    `multi-master-min-peers <n>` (n > 0) a node refuses the writes of its clients while fewer than n peers are
    reachable. The error is `-MMISOLATED This node reaches <r> peers, less than multi-master-min-peers <n>. ...`. This
    is as `min-replicas-to-write` refuses with `-NOREPLICAS`. Use it to limit how far the data of a node in a
    partition moves from the data of the other nodes. The cost is that the writes on that node stop.
    - A peer is a node, identified by its origin ID. The links to and from the same node count one time. A peer is
      reachable while it sent input on a link with this node in the last `multi-master-min-peers-max-lag` seconds
      (default 10). The input can be one of these:
      - a reply on the forward link of this node to it
      - the replication stream of the primary
      - its forward link to this node (also a one-way link: a node that has this node as upstream counts)
      - an ACK of it as a multi-master replica of this node (a replica in a sync counts while it syncs).

      Plain replicas are not peers. A link can be connected but send nothing (a stopped process, a network that drops
      the packets). Such a link stops to count after the max lag, without the wait for `repl-timeout`.
    - The max lag is also the grace time. A link drop and a reconnect, or a stop of a peer, shorter than the max lag
      refuse no write. The primary in its restart wait (note 30) counts as reachable during the wait. A node that
      starts refuses the writes until its links are up (as `min-replicas-to-write` after a restart). The check runs one
      time each second and at each `CONFIG SET` of the two configs. So a refusal starts at most 1 second after the max
      lag. The node accepts the writes again at most 1 second after a link is back. Keep the max lag above 2 seconds.
      The peers send input on each link one time each second. If `multi-master-min-peers` is higher than the number
      of peers, the node never accepts writes.
    - Refused:
      - client writes (`is_write_command`)
      - `EXEC` with writes (`EXECABORT`). A write queued in `MULTI` gets the error at once.
      - scripts and functions with writes. A script with the `no-writes` flag runs. A script without flags gets the
        error at its first write.
      - module calls in script mode.

      The node checks a command that a merge holds (point 5) when the command runs. The refusal does not change a
      write that ran before it. The node sends the reply of that write as before, also a reply that waits for disk
      (note 15).
    - Never refused:
      - reads
      - admin commands (`CONFIG`, `INFO`, `REPLICAOF`, `MULTIMASTER`)
      - the frames of the peers (`RREPLAY`). A node that reaches one peer of two with `multi-master-min-peers 2`
        applies the writes of that peer.
      - the replication stream, the AOF load, expires and evictions.
    - Cluster mode: each primary checks its own links. Its peers are the owners of its slots in the peer clusters (as
      `mm_peers_configured`). The replicas of its cluster are not peers, and a replica is never isolated. With two
      clusters of the same layout each primary has one peer. Then `multi-master-min-peers 1` refuses the writes of a
      shard that does not reach the owner of its slots in the other cluster.
    - `INFO multimaster` has these fields:
      - `mm_status:isolated`, `mm_ready:0`, `mm_min_peers`
      - `mm_reachable_peers` (peers with input in the last max lag seconds, counted also with
        `multi-master-min-peers 0`)
      - `mm_isolated` (1 while the node refuses)
      - `mm_isolated_rejected` (refused writes).

      The log has a warning when the refusal starts and when it ends. The behavior with `multi-master no`, or with
      `multi-master-min-peers 0` (the default), does not change.

33. Links over a WAN (long round trip, loss, low bandwidth). The measurements come from a docker lab with `tc netem`
    (T-339, `val-scripts/t339/REPORT.md`). The lab had a one-way delay of 50-100 ms, jitter, 0.5% loss and 20 mbit.
    It had 3 nodes and a plain replica, with 1500 mixed writes/s. Recommended settings:
    - Loss limits the throughput more than delay or bandwidth. One TCP link with 0.5% loss and a round trip of
      125-175 ms carried about 200-600 kB/s. In a 3-node mesh, a node needs about 1.5 kB of WAN bytes for each client
      write. This counts all links and the stream to a plain replica. When the links carry less, flow control (note 21) holds the
      writers. With the default settings the result was 664 of 1500 writes/s. The p99 latency stayed at 2 ms, and few
      writes waited up to 2 s.
    - Keep `multi-master-flow-control yes`. Without it, a load above the link rate closes the links at the output
      buffer limit. Full syncs with merge follow, also after the load stops.
    - Set `multi-master-flow-max-lag` to about 10 times the round trip, for example 2000 on a lossy link. A value of
      500 is below the TCP retransmission time and holds the writers often. With 2000 the lab got +40% writes. The
      convergence after the load took 4.5 s instead of 0.3 s.
    - Set `repl-backlog-size` for the longest outage: writes/s x about 1.5 kB x seconds. A backlog of 10mb held a cut
      of 25 s at 1500 writes/s with a partial sync. A backlog of 1mb did not hold 40 s. The full sync with merge then
      took 60 s on the WAN, 30 s without netem.
    - Keep `repl-timeout` at least 3 times `repl-ping-replica-period` (for example 5 and 30, or the defaults 10 and
      60). An idle primary link gets one PING each `repl-ping-replica-period`. With 10 and 10, the primary links on
      the WAN closed each 12-40 s after the load stopped.
    - The outgoing multi-master links have a connect timeout of `repl-timeout` / 20, at least 1 s (3 s with the
      default 60). These are the forward links, writer links, links to the nodes of a peer cluster and merge sessions.
      A connect that starts during a cut waits in the SYN retries of the kernel. The retries come after 1, 3, 7, 15 s,
      or with `net.ipv4.tcp_syn_linear_timeouts` after 1, 2, 3, 4, 6, 10, 18 s. After the timeout the connect closes,
      and a new connect starts at once (log "Timeout connecting multi-master peer link"). A merge session fails with
      "connect timeout" and starts again at the next cron. Before T-446 a forward link reconnected 16.5 s after the
      heal of a cut in the WAN lab. The backlog of the cut went to its peer only then. The connect of the primary link
      has the same timeout (log "Timeout connecting to the PRIMARY <host>:<port> after"). The same primary stays. Only
      after `repl-timeout` can another upstream become the primary. Without multi-master the upstream rule stays.
    - Use client timeouts above the longest hold. Before the catch-up budget (note 21, T-412), the links did a
      catch-up after the heal of a cut of 25 s. This catch-up held the writes of all nodes. One write waited 13.5 s. With a budget that
      also counted the frames of other origins, one write waited 4.9 s. Also, 8 writes passed a client timeout of 15
      s. The budget now counts only own units (not measured on the WAN yet).
    - `multi-master-no-forward yes` saves WAN bytes in a full mesh (about 20%, measured before T-409). The peers now
      get a marker of about 40 bytes in place of each run of frames of other origins. A plain replica of such a node
      gets all frames and stays a copy of the node.
    - Delay with jitter alone did not slow the mesh. A restart with a save (SIGTERM) continued with a partial sync 2 s
      after the start, as without netem.
34. Security: passwords and ACL users on the links between nodes. If you use `requirepass` (or a default user with a
    password, or ACL users), set `primaryauth` on each node. For an ACL user, also set `primaryuser`. Use a user that
    each peer accepts. Each link that a node opens to a peer sends `AUTH [primaryuser] primaryauth` first. These are
    the primary link, the forward link, the writer link and the link to a node of a peer cluster. They are also the
    merge session, the map read of a peer cluster and the owner link.
    - The local client of the outgoing forward link is an internal client, as the primary link of a replica. The same
      is true for the writer link and the link to a node of a peer cluster. This client has no user
      (`user=(superuser)` in `CLIENT LIST`, `cmd=NULL`). It is authenticated, and the limits for clients
      (`client-output-buffer-limit normal`, `maxmemory-clients`) are not for it. So `requirepass` on a node does not limit
      its own outgoing links. The limit of 1 KB of output
      for a client that never authenticated does not apply to such a client. `CLIENT KILL USER` does not match it.
      Before the change of T-429, a burst of frames of more than 1 KB closed the forward links of a node with
      `requirepass` again and again.
    - The peer runs the commands of a link as `primaryuser` (or the default user), with its ACL rules. This is the
      minimal ACL user for the links of a standalone mesh. The test was a 3-node mesh with `requirepass`. It did a
      full sync with merge, the repair request of a peer, writes and Pub/Sub. The `ACL LOG` was empty on each node:
      ```
      ACL SETUSER mmrepl on >secret -@all +psync +sync +replconf +ping +rreplay +mmpublish
      CONFIG SET primaryuser mmrepl
      CONFIG SET primaryauth secret
      ```
      Give `REPLCONF`, `PSYNC`, `SYNC` and `RREPLAY` only to the user of the links, not to applications. With `REPLCONF`
      a client can say that it is the link of a peer, and the limits for clients are then not for it.

      `+sync` is for the merge session:
      - the first contact of a new upstream with older writes, lost frames, step 2 of a restart repair, a merge push.
        For these, the request is `REPLCONF mm-first-contact <host>:<port>` on the forward link.
      - step 1 of a restart repair and a sync for a hole of the link. The node starts these itself.

      A peer that lost frames for this node on a two-way link sends a repair request. To a node without merge
      sessions, this request is `REPLCONF mm-repair-request <host>:<port>` on its forward link. So the user needs no
      admin command that changes the node. Before T-433 the request was `REPLICAOF <host> <port>`, and the user
      needed `+replicaof`. That permission also lets the user make the node a replica of any host. A node of an older
      version still sends REPLICAOF. It replies to `REPLCONF mm-repair-request` with an unknown option error. The new
      node then sends REPLICAOF ("does not support REPLCONF mm-repair-request" in its log). During a rolling upgrade
      from an older version, keep `+replicaof` until all nodes run the new version. Then remove it
      (`ACL SETUSER mmrepl -replicaof`).
    - Cluster mode: add `+cluster|myid +cluster|nodes +cluster|slots +multimaster|myid` (map read of a peer cluster).
      The test used two clusters of one primary and one replica each, with `requirepass`. It did a first contact
      merge and writes, and the `ACL LOG` was empty on each node. The repair request in cluster mode is
      `REPLCONF mm-repair`. A standalone node that is a peer cluster of a cluster (008 C13) also needs `+role` on the
      standalone node. The map read sends `MULTIMASTER MYID` and `ROLE` to it. `ROLE` only reads the role. With owned
      keys, add `+hello +select +client|id +client|unblock` and the commands that the clients run on the owned keys. Also add the key patterns of
      the owned keys (`~id:*`). The owner runs these commands as this user. A command that the user cannot run gets
      `-NOPERM`. The link logs "Error reply on multi-master peer link" (one time each minute for the same error) and
      connects again. `ACL LOG` of the peer shows the command.
    - The `val-lab` configurations have no `requirepass`. Test a setup with passwords before production.
    - TLS with a post-quantum key exchange. With `tls-replication yes` (and `tls-cluster yes` in cluster mode) all links
      between nodes use the TLS settings of the node. These settings permit only TLS 1.3 with the group X25519MLKEM768:
      ```
      tls-protocols TLSv1.3
      tls-groups X25519MLKEM768
      ```
      The group needs OpenSSL 3.5 or later on each node and each client. The test used these settings on all nodes with
      `port 0`. The primary link, the forward link, the merge session, the writer link, the link to a node of a peer
      cluster, the owner link and the link of a plain replica work.
      - `CONFIG SET tls-groups` operates at run time. The open links stay, and new links use the new groups. A group that
        OpenSSL does not know gives an error, and the old value stays.
      - To change the group without a stop of the links, first set the old and the new group on each node (for example
        `tls-groups X25519MLKEM768:X25519`). When all nodes have both, set only the new group on each node.
      - Two nodes without a common group do not connect. Each link tries again one time each second. The node that opens
        the link logs "ssl/tls alert handshake failure". The other node logs "no suitable key share": this is the line that
        shows the cause. After a common group is set, the links connect in about 1 second and the writes arrive.
      - The crypto policy of some Linux distributions does not permit the group for clients. The node refuses such a
        client until the policy permits it (for example the policy `DEFAULT:PQ`).
35. Add-wins for sets (`mm-set-conflict lww|add-wins`, default `lww`). With `lww`, the newer clock wins: a SREM on one
    node removes a member that another node added at almost the same time, although the SREM did not see that SADD. With
    `add-wins`, a remove deletes only what it saw. **An add wins if it is newer than the newest add of the member that the
    remove saw.**
    - It applies to SADD, SREM, SPOP (also with a count) and SMOVE, in clients, transactions, scripts and modules, and in
      merges, restarts and slot migrations.
    - A write of the full key stays LWW: DEL, UNLINK, FLUSHALL, an expire, RENAME, COPY, RESTORE, SUNIONSTORE, SINTERSTORE
      and SDIFFSTORE. Use SREM or SPOP, not DEL, to empty a set that other nodes add to. Sorted sets, hashes and the
      other types stay LWW.
    - Limit: a remove has one clock for each member. If three nodes write one member at the same time, an older add of
      the third node that arrives after the remove can lose. All nodes still have the same members.
    - Costs: a removed member uses about 16 bytes more until the GC removes it (`mvcc-tombstone-max-age`). A SREM frame
      has about 80 bytes more for each member. A SADD of members that the set already has also goes to the peers and to
      the AOF (with `lww` it does not). A SPOP of all members sends the members, not a DEL.
    - All nodes must have the same value. A node refuses a link, a merge or a slot migration with a node that has another
      value, or that has a version without this config. The log of both nodes shows it (`mm-set-conflict`), and the link
      stays down. Thus an `add-wins` node also cannot replicate from a primary that is not a multi-master node: do such a
      migration with `lww` first. A slot migration from a node of an older version is not refused: update all nodes of
      a cluster first.
    - Plain replicas can keep the default, but they need a version with this config.
    - To change the value: stop the client writes, wait until `mm_digest` is the same on all nodes, change the config files
      and restart all nodes. CONFIG SET refuses it.
    - `MULTIMASTER KEYINFO <set> <member>` of a removed member shows as `element_clock` and `element_origin` the newest add
      that the remove saw, not the remove.

## 10) Multi-master between clusters (cluster mode)

Each cluster accepts writes for all its slots. Each primary sends its writes to each other cluster, to the primary that
owns the slot of the key. Design: `val-specs/specs/008-cluster-mode.md`.

Config of each node of each cluster (primaries and replicas):

```
cluster-enabled yes
active-replica yes
multi-master yes
# One node of each other cluster. The node reads the slot map of that cluster with CLUSTER SLOTS.
multi-master-peers "10.0.1.10:7000"
# Seconds between two reads of the slot map of a peer cluster. A -MMMOVED reply also starts a read, and a link to a
# node of the map that is down starts a read at once (then one each second while it is down).
multi-master-peers-map-interval 10
```

Set it on a running cluster:

```bash
valkey-cli --cluster call 10.0.0.10:7000 CONFIG SET multi-master-peers "10.0.1.10:7000"
valkey-cli --cluster call 10.0.1.10:7000 CONFIG SET multi-master-peers "10.0.0.10:7000"
```

Checks (`INFO multimaster` on a primary):

- `multi_master:1` on each primary, `multi_master:0` on each replica. A replica is a plain replica of its primary.
  After a failover, the new primary starts its links to the other cluster.
- A replica has no links to the other cluster. Its `mm_cluster_peer0` line shows `state=unknown,links=0`. The health
  summary of a replica follows the link to its primary:
  - While that link is up and in sync: `mm_status:ok`, `mm_synced:1`, `mm_peers_configured:1` and
    `mm_peers_connected:1`.
  - While that link is down: `degraded`.
  - `loading`, `syncing` (a full sync from the primary) and `diverged` apply as on a primary.

  A writer replica (section 10.3) also counts its forward links to the primaries of its cluster. Such a link is
  connected when it is up and accepted (`+MMWRITER`). A missing link counts as one link that is not connected. So a
  health check of a load balancer can use `mm_status` on each node of the cluster. With `active-replica no`, a replica
  shows `mm_status:disabled`.
- `mm_cluster_peer0:seed=...,state=ok,primaries=3,slots=16384,links=1,waiting_frames=0,waiting_min=0,map_age=...,merge_waits=0,replicas=...`:
  - `links` is the number of primaries of the peer cluster that own a slot of this node.
  - `waiting_frames` is the number of frames of this node that wait for a map of the peer cluster.
  - `waiting_min` is the lowest replay id of these frames.
  - `merge_waits` is 1 while a primary of this peer cluster still must merge from this node. This is the case after a crash
    of this node or after lost frames. If the peer cluster is down, it stays 1 until the peer cluster is back.
  - `replicas` is the number of replicas with a known address in the last `CLUSTER SLOTS` (at most 16).

  A map read uses these sources in this order: the seed, the primaries of the last map, then these replicas. When a
  source fails, the next read (one each second at most) uses the next source. A source that answers stays the source
  of the next read. So a peer cluster stays readable after a failover of a primary that is also the seed. This is also
  true for a peer cluster with one primary.

  Each node, also a replica, keeps the addresses and the node IDs of the last map of each seed in `mm-peers.local` in its
  `dir`, and in the RDB. So a node that starts, or becomes the primary, while the seed is down uses these addresses after
  the seed. For this, a replica also reads the maps (each `multi-master-peers-map-interval` seconds). An answer that does
  not come from the seed is used only if that node knows at least one other node of the last map, and with itself more
  than half of the primaries or of all nodes. So an old address that is now a node of another cluster is refused. The log
  then shows "the node is not in the peer cluster of the last slot map", and the node waits for the seed.

  These cases still need a seed that answers: a node that never read a map and has no RDB of a primary that did, a new
  value of `multi-master-peers`, and a cluster that changed most of its nodes while this node was down. In these cases,
  set `multi-master-peers` to a node that is up. For a standalone peer node, see section 10.1, item 6.
- A primary of a peer cluster can have no known address in `CLUSTER SLOTS`. For example, a cluster of one node that
  never got a `CLUSTER MEET` does not know its own address. For such a primary, the map uses its `ip` or `hostname`
  field (`cluster-announce-ip`, `cluster-announce-hostname`). Else, for the node that sent the map, the map uses the
  address that this node read the map from. For another primary without an address, the log shows "slot ranges have a
  primary without a known address", and its slots have no owner. For this case, give each node an address
  (`CLUSTER MEET` or `cluster-announce-ip`).
- `mm_cluster_moved_rejected`, `mm_cluster_moved_frames`: frames for a slot that moved in the peer cluster. This node
  sends these frames again to the new owner.
- `mm_cluster_map_reads`: the reads of a slot map that started. `mm_cluster_map_refreshes`: the maps that this node read
  with success. When a link to a node of a map is down, this node starts a read at once. Then it starts one read each
  second while the link is down. So a failover in a peer cluster does not wait for `multi-master-peers-map-interval`.
- `mm_cluster_merge`, `mm_cluster_merges`, `mm_cluster_merge_failures`, `mm_cluster_merges_served`: full syncs with merge
  between clusters. A node merges an RDB of a peer node when the peer lost frames for it (queue overflow, frames without
  a known owner). It also merges at the first contact with a peer origin. The merge takes only the keys of the slots of
  the node. The session is an rdb-only replica on the peer (as for `valkey-cli --rdb`).
- `mm_cluster_synced_origins`: the peer origins that this primary merged from. A link to another origin (two clusters
  with data, a new primary in the peer cluster) gets a merge at once.
  An origin leaves this count when its peer cluster is removed from `multi-master-peers` (item 8 below).
- `mm_cluster_slot_applied_origins`: the origins with progress values of the convergence check of the links (this node,
  the peer origins, the relayed origins). The values of an origin go when its progress goes. An origin can come only
  with a merged or loaded RDB and have no progress on this node. The values of such an origin go after `repl-timeout`
  seconds (`mm_cluster_slot_applied_dropped`, a log line "no progress on this node"). A node that starts with a new
  `multi-master-origin-id` does not load its old origin ID.
- `mm_restart_repair`: not 0 after a restart without the last save before a shutdown. Examples: a crash, an AOF
  without the mark of a clean shutdown. It is also not 0 after a promotion of this node. The peer nodes then merge from
  this node.
  So they get the frames that the old process or the old primary did not send.
  A peer cluster that is down does not stop the merges of the others. The log shows "the peer cluster ... cannot be
  reached. It merges from this node when it is back". Until then the field stays `2`, and this node keeps its tombstones
  (`mm_cluster_claim_frozen:1`). The merges into this node also go on: a peer node whose link is down goes after the peer
  nodes whose link is up.

Rules and limits:

1. A FLUSHDB or FLUSHALL removes only the keys of the slots of the node, also in the peer clusters. `CLUSTER FLUSHSLOT`
   removes the keys of its slot also in the peer clusters. An older write that arrives later does not bring a key back.
   As FLUSHALL, it stops a slot migration in progress.
2. The clusters can have different slot layouts. The next map read finds a slot that moves (`CLUSTER SETSLOT`,
   resharding).
3. Move slots inside a cluster only with atomic slot migration: `CLUSTER MIGRATESLOTS`, or
   `valkey-cli --cluster reshard|rebalance --cluster-use-atomic-slot-migration`.
   - The MVCC state of the slot (clocks, tombstones, element clocks, flush clocks) moves with the keys.
   - During the migration, the writes that the peer clusters send to the source go to the target.
   - A write of a hash, set, sorted set or stream with many elements sends only the clocks of the changed elements to
     the target. A target of an older version gets the clocks of all elements for each write, so a write of a key with
     100000 elements is very slow during the migration. During an upgrade, move slots only after all nodes have the new
     version: a replica of an older version whose primary gets the slot ignores these clocks.
   - The node refuses legacy migration (`CLUSTER SETSLOT <slot> MIGRATING|IMPORTING`, the default of
     `valkey-cli --cluster reshard` and `--cluster fix`).
   - A flush during a migration fails the migration. Start the migration again.
   - While the source exports slots, a full sync with merge from a peer node waits on the source
     (`mm_cluster_merge:...,state=wait-export`). It waits at most `repl-timeout` seconds. Then the exports fail (start
     them again) and the merge runs.
   - On the target, a merge keeps the import.
   - A node that imports slots serves a merge to a peer node at once. The RDB of the session has no import and no data
     of the importing slots (`mm_merge_session_import_rdbs`).
   - The user of the migration on the target (`AUTH` of `CLUSTER MIGRATESLOTS`, or the default user) needs the
     `MVCCSTATE` command (category `@dangerous`).
   - The progress values of the convergence check of the moved slots also move (item 6). They move when the target
     announces them (`CLUSTER SYNCSLOTS CAPA mm-applied`). A target of an older version does not announce them and gets
     no values. So the upgrade order of the nodes does not matter.
   - The source also sends which writes it had in the moved slots (`CAPA mm-proof`), for the deleted keys of a cluster that
     was away. A target of an older version does not get this.
   - The source also tells which frames between it and the peer clusters were lost and not repaired yet (`CAPA mm-lost`).
     The target then merges with the owner of the slot in the peer cluster, in the directions that lost frames. With a source or
     a target of an older version, only the repair after a divergence (`mm-divergence-repair yes`) finds such a loss if the
     slot moves in both clusters at the same time.
4. The clusters can be a full mesh or a chain. In a full mesh, each cluster lists all other clusters. In a chain
   (A - B - C), A and C do not list each other. In a chain, the middle cluster relays the writes of each end to the other end. This needs no config.
   See section 10.2. In a full mesh, no node relays a write.
5. Tombstones go by origin progress, as without cluster mode, or after `mvcc-tombstone-max-age`. A node keeps a
   tombstone while a frame of an origin can still arrive:
   - The heartbeat clock of an origin stays below each of its frames that waits on any link or for a map
     (`mm_cluster_claim_clock`).
   - Before the first contact merge in both directions, a tombstone stays.

   When a link goes (the nodes have no common slot after a slot migration), the origin sends `REPLCONF mm-unlink`.
   Then the other node stops waiting for its progress (`mm_cluster_unlinks_sent`, `mm_cluster_unlinks_received`). The
   reply also tells if the other node has a link to this node. When the maps of the two clusters changed at different
   times, a node can link to a node that never links back. Such a node sends no heartbeat. So, when the other node has
   no frame in flight, this node removes its progress with its own link (`mm_cluster_unlink_peer_drops`).
6. A failover in a peer cluster where the old primary does not come back:
   - The map can show that the slots of the old primary moved: it owns no slot of this node, and its link is down.
     Then the frames that wait on the link to it go to the new owner of their slots. The log shows "queued frames go
     to the new owners". The link goes.
   - The next map read also reads `CLUSTER NODES`. If the old primary failed (flag `fail`), is a replica, or is not in
     the cluster, this node marks its origin (`mm_mesh_left_origins`). The origin loses its progress when no frame of
     it can arrive, with the rules of item 8 of section 10.1 (`mm_mesh_left_dropped`). The GC by progress then
     continues without waiting for `mvcc-tombstone-max-age`.
   - This node refuses the later frames of the origin (`-MMLEFT`, `mm_mesh_left_refused`). An old primary can come
     back as a primary for a short time, before the cluster makes it a replica. It never brings back a removed key. As
     a replica, it gets its data from the new primary.
   - An old primary without slots that is still an active primary keeps its progress. This is the case when all its
     slots moved with a migration. It sends its frames and then `REPLCONF mm-unlink`.
   - The replicas of the last map are also sources of a map read (`replicas=` on `mm_cluster_peerN`). So, for a peer
     cluster with one primary that is also the seed, the next read uses the promoted replica.
7. The convergence check works on each peer link, also with different layouts. The two nodes compare the clock digest
   of their common slots (`digest=` on the `mm_origin_N` line of the peer node). They compare it when they processed
   the same frames with writes into these slots. A tombstone in a common slot stays until each owner of the slot in all
   clusters can remove it. `gc_cutoff=` is the GC progress clock that the peer node sends. One owner can remove its
   tombstones before the other owner, for example when the GC of the other owner stops during the merge of a third node.
   The state is then `differ` with `gc_settled=0`, not `diverged`, until both owners removed the same tombstones.
   A peer node of an older version does not send this state on a cluster link. The check of its link then does not wait.
   A node that gets a slot from another node (a slot migration or a failover) does not know the state of the slot. If the
   digests of that link are different, the state stays `differ` with `gc_settled=0` until the GC of the two nodes passes
   that time. After a failover this takes up to `repl-timeout` longer, while the origin of the old primary holds the GC.
   While another node is away it can take until `mvcc-tombstone-max-age` (with 0 there is no such limit). In that time
   this check reports no divergence of the link, also not a real one. The epoch check does not use this state.

   The RDB keeps the progress values of the check (AUX `mm-slot-applied`). The merges after a restart or a failover
   bring these values. So the state is `match` again without new writes. An atomic slot migration moves the values of
   the moved slots to the target. So the check of the new common slots of the target is `match` without new writes. A
   target of an older version gets no values. There the check stays `unknown` until the owners write into these slots.

   A frame of an origin can wait for a map of a peer cluster (`waiting=` on the `mm_origin_N` line of the origin, sent
   with `REPLCONF mm-waiting`). While it waits, the links that have a newer frame of that origin stay `unknown`, not
   `diverged`. Under writes, each link has an epoch check (`epoch=` on the same line, `REPLCONF mm-epoch`, item 6 of
   section 1). It compares the epoch digest of the common slots. So the check confirms a divergence, and the end of a
   divergence, also while all clusters write.
8. You can remove a peer cluster from `multi-master-peers` and add it again. The writes between the remove and the add go
   to no queue. So, at the add, each cluster merges from the other one, also after a clean restart in between, and when
   only one side had the remove. The log shows "is a new peer of this primary: a merge from it is queued" and "Asked
   upstream ... to merge from this node". The writes of both sides stay, also counters. This needs the log entries of the
   partial writes on both sides (`multi-master-ops-keep-memory`, `mvcc-tombstone-max-age`).

   A change of the seed address in `multi-master-peers` is also a remove and an add: the clusters merge.

### 10.1) A standalone node and a cluster

A standalone node can be a peer of one or more clusters. For example, use it to move from a standalone node to a
cluster with no downtime. Or use it for a standalone region in a mesh with a clustered region. The standalone node is a
peer cluster of one node that owns all 16384 slots. Design: `val-specs/specs/008-cluster-mode.md` C13.

```bash
# The standalone node (active-replica yes, multi-master yes): one node of each cluster.
valkey-cli -h 10.0.2.10 -p 6379 CONFIG SET multi-master-peers "10.0.0.10:7000"
# All nodes of the cluster: the standalone node.
valkey-cli --cluster call 10.0.0.10:7000 CONFIG SET multi-master-peers "10.0.2.10:6379"
```

`cluster-databases` cannot change at run time. Put it in the config file of the standalone node, with the value of the
cluster (default 1).

Checks:

- On each cluster primary: `mm_cluster_peer0:seed=10.0.2.10:6379,state=ok,primaries=1,slots=16384,links=1,...`.
- On the standalone node: `mm_cluster_peer0:...,primaries=3,slots=16384,links=3,...` (one link to each primary).
  `MULTIMASTER MYID` gives its origin ID (the node ID in the map of the cluster).
- `mm_cluster_unshared_db_frames` on the standalone node: frames with writes in a database that the cluster does not
  have. The node does not send these frames. `mm_cluster_merge_skipped_db_keys`: keys of a merge RDB in a database that
  this node does not have.

Rules and limits:

1. A multi-key write of the standalone node can have keys in slots of two or more cluster primaries. Such a write goes
   to each owner:
   - DEL, UNLINK, MSET and MSETNX go as one command for each slot.
   - Other commands (MSETEX, RENAME, SUNIONSTORE, ...) go as the full value of each written key.
   - MULTI and scripts go as one batch. Each owner gets the commands of its slots.

   Each owner applies its part atomically. There is no atomicity across owners: a client of the cluster can see one
   part before the other.
2. A FLUSHALL of the standalone node empties all primaries. A FLUSHALL of a primary removes only the keys of its slots
   on the standalone node.
3. The nodes share only the databases `0 .. cluster-databases - 1`. A client write in a higher database on the
   standalone node gets `-MMNOREPL`.
4. Functions: a library loaded on the standalone node goes to all primaries. A library loaded on one primary goes to
   the standalone node, but not to the other primaries (as in a plain cluster). Load a library on each primary.
5. The standalone node cannot have upstreams. It refuses `REPLICAOF ADD|REMOVE` and `MULTIMASTER ADD|REMOVE|FORGET`.
   A node with upstreams refuses `multi-master-peers`. Remove the upstreams first with `REPLICAOF NO ONE`. For a mesh
   of standalone nodes with a cluster:
   - Each standalone node lists the other standalone nodes and one node of each cluster in `multi-master-peers`.
   - Each cluster lists each standalone node.
6. A replica of the standalone node (`REPLICAOF <host> <port>`) is a plain replica, so Sentinel can manage the
   failover. Give the replica the same `multi-master-peers` as its primary. The cluster nodes follow a failover with no
   config change:
   - Each map read of the standalone node also reads `ROLE`. So a cluster node knows the replicas
     (`mm_cluster_peer0:...,node=<host>:<port>,replicas=<n>`).
   - When the node does not answer, the next read goes to a replica. A replica answers `MULTIMASTER MYID` with
     `-MMREPLICA <origin-id>` and names its primary. The read then goes to that primary.
   - A replica refuses the frames of the cluster with `-MMMOVED`. So a cluster node never uses an old primary that is
     now a replica as a peer.
   - At the switch, the frames that wait for the old node go to the new primary. The new primary merges from each
     cluster primary. This also covers the promotion repair: a merge from each primary, and each primary merges from
     it.
   - The progress of the old origin goes when the old node answers as a replica. For this, a cluster node probes the
     replicas of the new primary. Else the progress goes after `mvcc-tombstone-max-age`.

   Limits:
   - A write of the old primary that reached neither its replica nor the cluster before a crash is lost. This is the
     same as in a plain Valkey failover. A write that reached the cluster comes back with the merges.
   - If the old primary comes back as a primary (before Sentinel makes it a replica), the cluster stays with the new
     primary. But the old primary can send its writes of that time to the cluster. The new primary does not get them
     until a merge (the convergence check shows `diverged`).
   - A failover list has at most 16 old primaries. A cluster node that was down for more failovers than this refuses
     the new primary.

   A cluster node that starts, or becomes a primary, while the standalone node is down also finds the new primary:
   - Each cluster node, also a replica, keeps the addresses of the standalone node and its replicas in
     `mm-peers.local` and in the RDB. After a start, it reads the last known node first, then these addresses, then the
     configured address.
   - An address proves nothing. The new primary must have the last known node in its lineage. The lineage is the list
     of the primaries that a node took over from. A replica gets it from its primary at each sync, and keeps it in
     `mm-node.local`. To see it, use `MULTIMASTER MYID LINEAGE` or `mm_lineage` in `INFO multimaster`. In the reply of
     the command, the IDs after `-` are the old IDs of a node that started without its data. A list has at most 16
     primaries.
   - The lineage also has the number of failovers (`,#<n>` in the reply, `mm_lineage_failovers` in INFO). After a
     failover and the way back, each of the two nodes has the other in its lineage. The node with the higher number is
     the newer primary. The number is known only after a failover between nodes of this version.
   - After a start, the cluster node searches one time for a newer primary at the other addresses. It reads an address
     that does not answer again, one each 15 seconds, until it answers. Thus it also finds a new primary that was down.
   - A replica that you detach with `REPLICAOF NO ONE` while its primary continues (a copy for a test) has the lineage
     of a new primary. A cluster node that starts then uses the copy and not the primary. Run
     `CONFIG SET multi-master-peers ""` on the replica before you detach it: a cluster node never uses a node without
     `multi-master-peers`.
   - The cluster does not know the address of a replica of a replica. If the primary and its direct replica are down and
     the replica of the replica takes over, the cluster finds it only when one of the known nodes is its replica.
   - An old primary that comes back as a primary is refused after a failover that the cluster node knows. The log shows
     "the node is an old primary, and the last known standalone node took over from it".
   - Another node at an old address, or at the configured address, is also refused. The log shows "the node did not take
     over from the last known standalone node".
   - A standalone node that never had a replica has no possible successor. So each node at the configured address is
     used, for example the same node after a start without its `dir` (a container without a volume). As soon as a
     cluster node sees one replica, this rule ends for that peer, also if the replica is removed later.
   - A link to the standalone node connects only after a map read that accepts the node. While the node is refused, the
     link stays down and keeps its frames, and there is no merge from the node. This is also true for a cluster node
     that did not restart.
   - The check is for the links and merges of the cluster node. A refused node that has the cluster in its own
     `multi-master-peers` can still send its writes to the cluster. Stop such a node, or remove its
     `multi-master-peers`.
   - To use a refused node (for example, a new server without the old `dir`, if the old one had a replica), remove the
     peer from `multi-master-peers`, then add it again. This removes the last known node:

     ```
     CONFIG SET multi-master-peers ""
     CONFIG SET multi-master-peers "<host>:<port>"
     ```

     Do this on each node of the cluster, also on the replicas. If there are other peers, keep them in both commands.
   - The replica must have `active-replica yes`, `multi-master yes` and `multi-master-peers` before its last sync with
     the primary. Else it has no lineage. A replica that starts without its data has no lineage until its next sync,
     also with `multi-master-origin-id`.
   - A standalone node with an older version has no lineage. A cluster node uses it as before if it used the peer since
     its start, or at the configured address. At another address, it is refused after a restart of the cluster node.
7. Migration to the cluster:
   1. Link the standalone node and the cluster.
   2. Wait for `mm_status:ok` and `digest=match` on the links.
   3. Move the clients to the cluster.
   4. Set `multi-master-peers ""` on the cluster nodes and on the standalone node.
8. A mesh of standalone nodes (`REPLICAOF ADD`) that changes to `multi-master-peers`: on each node, run
   `REPLICAOF NO ONE` and set `multi-master-peers`. A node that leaves the mesh needs only `REPLICAOF NO ONE`.

   At the switch, each node marks the origins of the old mesh (`mm_mesh_left_origins`, also over a restart: AUX
   `mm-mesh-left`). An origin that is not a peer of the new topology loses its progress when no frame of it can
   arrive. This shows in `mm_mesh_left_dropped` and in a log line. No frame can arrive when all these conditions are true:
   - No forward link of the origin is connected.
   - No forward link of a node that is not a peer was connected for `repl-timeout` seconds.
   - No frame or heartbeat of the origin came for `repl-timeout` seconds.

   Then the GC by progress continues without waiting for `mvcc-tombstone-max-age`. The node refuses the later frames
   of the origin until it is a peer of this node (`-MMLEFT`, `mm_mesh_left_refused`, a warning in the log). So an old
   frame never brings back a removed key. Finish the switch on all nodes. A node that keeps a node of the new topology
   as an upstream gets its frames refused.

### 10.2) A chain of clusters (relay)

A cluster does not need a link to each other cluster. In a chain, each cluster lists only its neighbors, and the middle
cluster relays. Example: three regions where only the neighbors have a network path.

```bash
# Cluster A lists B, cluster B lists A and C, cluster C lists B.
valkey-cli --cluster call 10.0.0.10:7000 CONFIG SET multi-master-peers "10.0.1.10:7000"
valkey-cli --cluster call 10.0.1.10:7000 CONFIG SET multi-master-peers "10.0.0.10:7000 10.0.2.10:7000"
valkey-cli --cluster call 10.0.2.10:7000 CONFIG SET multi-master-peers "10.0.1.10:7000"
```

How it works:

- Each primary floods a relay record on its links. The record holds its cluster node ID and the node IDs of the slot
  maps of its peer clusters. A primary of B can get a write of A. It relays that write to the owner of its slot in C
  only if the cluster of A does not send to C itself. So a full mesh relays nothing. A chain or a longer line relays at
  each middle cluster. A record goes when it does not come again for 120 seconds.
- A relayed write keeps its origin, replay id and clock. So LWW and the copy checks are the same as for a direct write.
  A node never relays a write back to the cluster of its origin or of its sender.
- The middle primary sends relay claims (`REPLCONF mm-relay-clock`) with its heartbeat. So the GC by progress of C
  waits for the writes of A that wait in the queues of B. The `mm_origin_N` line of a relayed origin has `direct=0`,
  `relays=` (the senders that list it) and `relay_synced=`.
- The middle primary also sends relay GC values (`REPLCONF mm-relay-gc`). For its common slots with the receiver, it
  sends the GC clock of each owner of the slot in the clusters behind it. So the owners of a slot in all clusters
  remove the same tombstones. No node removes a tombstone that a far cluster can still need.

  Each value has an age: the sum of the times it waited on each node. Each node measures its time with its own
  monotonic clock. So no node uses the wall clock of another host, and clock skew between the hosts has no effect. A
  middle node can send nothing (a pause, a slow link). Then the receiver holds the values of that node, and the GC of
  these slots waits. A value of a node that left goes after 30 seconds without a newer value
  from that node. The same applies to a copy that went round a ring of relays.
- Data that a merge brings to B (the first contact with A, a repair) is not in frames. So B asks the nodes of C to
  merge from it (merge push, `mm_cluster_relay_pushes`).
- A failover, a restart or a crash of a middle primary uses the repairs of section 10. The new primary or the
  restarted node merges with its peer nodes. The merge push then forwards the data.
- A full mesh can become a chain at run time. Remove the direct peer from `multi-master-peers` on both clusters. The
  writes that waited for the removed cluster go with the links. The relay record of an origin can show that its
  cluster stopped sending to a cluster. So, in that case, each middle node asks the nodes of that cluster to merge from
  it (merge push). The convergence check of these links stays `unknown` until the merge completes. It does not show
  `diverged`. An origin of the removed cluster becomes a relayed origin (`direct=0`). With no relay, its progress goes
  after `repl-timeout` seconds.
- `multi-master-no-forward yes` on a node stops its relay.

INFO fields (section `multimaster`): `mm_cluster_relay_records`, `mm_cluster_relayed_frames`,
`mm_cluster_relayed_messages` (Pub/Sub), `mm_cluster_relay_claims_sent`, `mm_cluster_relay_claims_received`,
`mm_cluster_relay_pushes`, `mm_cluster_relayed_origins`, `mm_cluster_relayed_origins_synced`.

Limits:

- A write goes through each middle cluster. So the delay from A to C is the sum of the delays of the links.
- A ring of clusters that is not a full mesh sends some writes two times. The receiver drops the copy.
- All nodes must run a version with the relay. An older node does not relay.

### 10.3) Replicas that accept writes (writer replicas)

By default, only the primary of a shard accepts writes. With `multi-master-cluster-replica-writes yes` on a replica,
the replica also accepts writes for the slots of its primary. It accepts them from clients that send `READWRITE`:

```bash
valkey-cli -h 10.0.0.11 -p 7000 CONFIG SET multi-master-cluster-replica-writes yes
valkey-cli -h 10.0.0.11 -p 7000 INFO multimaster | grep mm_cluster_writer_ready   # 1: the replica accepts writes
valkey-cli -c -h 10.0.0.11 -p 7000
10.0.0.11:7000> READWRITE
10.0.0.11:7000> SET user:1 v
```

How it works:

- The replica stays a plain replica of its primary. It applies the full stream of the primary, and a full sync
  replaces its data. Its own writes get its own origin ID and an HLC clock. They go to its primary with `RREPLAY` on a
  forward link (`REPLCONF mm-writer`, the reply is `+MMWRITER`). The primary applies them by LWW. It sends them to its
  replicas in its stream, and to the owners of their slots in each peer cluster. So LWW solves a conflict between the
  primary and the replica, or between the replica and a peer cluster, as between primaries.
- The replica sends the reply to the client when the write ran on the replica, before the primary got it. A primary
  does the same with its peers.
- A key of a slot that the primary of the replica does not own gets `MOVED`. A write without keys (`FLUSHALL`,
  `FUNCTION LOAD`, a script or a `MULTI` with such a command) gets `-READONLY`. The replica serves reads.
- Some clients get the replies of a plain replica (`MOVED` for writes, reads only after `READONLY`). These are the
  clients that do not send `READWRITE`, or that send `READONLY` or `RESET`.
- The replica accepts writes only while all these conditions are true (`mm_cluster_writer_ready:1`):
  - Its link to the primary is up.
  - Its forward links to each primary of its cluster (not only its own primary, see below) are up, and the primaries
    accepted them.
  - It did not lose frames.

  Else it answers as a plain replica (`MOVED`, `-READONLY`), and a client then writes on the primary. A primary can be
  down and not yet marked failed, or the replica cannot reach it. Such a primary stops the writes on the replica until
  it is back or failed.
- Flow control (`multi-master-flow-control`): the writes of the writer clients wait (`mm_flow_holding`,
  `mm_flow_postponed` on the replica) while one of these conditions is true:
  - The primary did not apply half of `rreplay-pending-max-entries` writes of the replica.
  - The primary applies these writes later than `multi-master-flow-max-lag` ms.

  A write gets `MMQUEUEFULL` only in this case: the primary did not apply `rreplay-pending-max-entries` writes, and it
  sends no acknowledgement for 2 seconds. A write does not count when the primary applied it and its acknowledgement
  waits only for its AOF fsync.
- A slot migration: a write of a frame whose slot moved gets `-MMMOVED` from the old owner. The replica then sends it
  to the new owner (`mm_cluster_writer_moved`). The primary then puts its own copy of the keys of the frame (or a
  delete) into its replication stream. So the replica does not keep keys of a slot that its shard does not own. A
  replica sends each write to its current primary first, also after a failover.

  A script with `allow-cross-slot-keys` (or without flags) that writes keys of two slots of the primary is one write.
  When the slots then have different owners, the replica sends one part of the write to the owner of each slot
  (`mm_cluster_writer_split`). This is the same as between peer clusters. Each owner applies its part, and there is no
  atomicity across the owners.
- A failover: the promoted replica keeps its origin ID. Its writes that wait for an acknowledgement go into its own
  stream and to the peer clusters. A waiting write of a slot that moved to another shard goes to the owner of that
  slot. That owner applies the write and sends it to the peer clusters. The promoted replica deletes its own copy of
  the keys.

  `mm_cluster_writer_queued` on the new primary shows such writes until the owner acknowledges them. The other writer
  replicas send their waiting writes to the new primary. If the old primary (now a replica) must accept writes, set the
  config on it.
- The primary relays the writes of its writer replicas to the peer clusters, and floods relay records for their
  origins. So the GC by progress of the peer clusters waits for them (section 10.2). These nodes send a write of a
  writer replica to the peer clusters:
  - the primary
  - the owner of a slot that moved
  - the owner that gets a write of a promoted replica.

  Such a node tells the replica which of its writes are not yet at each peer cluster. The replica keeps its progress
  claims below these writes. `mm_cluster_writer_carried` is 1 while such a write is on its way. So a peer cluster does
  not remove a tombstone that a late write needs.
- Each primary of the cluster can carry a write of a writer replica later (it can get the slot of the write). A peer
  node can have links only to primaries that never saw the replica. So the replica has a forward link to each primary
  of its cluster. Such a link carries only heartbeats while no write of the replica moved there.

  Each primary sends the progress of the replica to its peer nodes in its relay claims. It keeps this progress for
  `repl-timeout` seconds after the link goes. The GC by progress of each peer node then waits for each writer replica
  of the peer cluster.
- The writer mode of a replica can go off while its writer link is down, or the replica can restart without it. In
  both cases the writer link does not come back. Each cluster replica with multi-master reports its writer state to its
  primary in each `REPLCONF ACK` (`MM-WRITER <mode>:<frames>`). The report gives the writer mode, and the writes of
  writer clients that did not get an ACK.

  The primary removes the writer origin of its replica when all these conditions are true
  (`mm_cluster_writer_own_retired`):
  - The replica is connected without a writer link.
  - One of these is true:
    - The last report (after the writer link went) shows the writer mode off and no such writes.
    - The replica runs with another origin ID.
  - No write of the replica waits on the primary for a peer cluster.

  A replica that sends no report (an older version) loses its writer origin after `repl-timeout` seconds without a
  writer link. A replica with writes that wait connects its writer link again each second, also with the writer mode
  off.
- A primary can refuse the writer link while the replica link stays up. Examples: a new `requirepass` on the primary
  only (the replica link authenticated before), or an ACL rule. The replica then does these steps:
  - It logs the refusal the first time and each 60 seconds.
  - It shows the refusal in INFO. `mm_cluster_writer_refused`: the writer links that the node refused at the last try.
    `mm_cluster_writer_refusals`: all refusals.
  - It does not accept writes of writer clients (`MOVED` to the primary).
  - It keeps its waiting writes and tries again each second.

  The primary keeps the writer origin of the replica while the replica reports the writer mode or waiting writes. So
  the GC by progress of the primary and of the peer nodes waits for these writes. To end this state, give the replica the
  same password (`masterauth`).
- A restart of a writer replica does a full sync. A shutdown (`SHUTDOWN`, SIGTERM) waits up to `shutdown-timeout`
  seconds until the primary acknowledged each write of the replica. Some writes are lost: the writes that the primary
  did not acknowledge before a crash of the replica, after that timeout, or with `SHUTDOWN NOW`. The log shows their
  count.
- With `mm-max-clock-skew`, a writer replica compares its wall clock with the clock of its primary. It refuses the
  writes of its writer clients (`-MMCLOCKSKEW`) while the skew is larger.
- The primary can reject a write of a writer client. Examples: a command that the primary does not know, a module that
  it does not have, a payload that does not apply. Such a write follows the rule of a rejected frame (section 7):
  - The first reject closes the writer link, and the replica sends the frame again.
  - If the primary rejects the same frame again, it skips the frame with its ACK (`mm_link_rejects` on the primary).

  No node of the shard can apply the write, and the replica cannot serve a merge. So the replica drops the write, like
  a write that the primary refuses:
  - It logs "Writer replica: node ... rejects the frame ... of a writer client of this node also after a re-send ...
    it is dropped" (`mm_cluster_writer_rejected`).
  - It does not keep the frame for its echo or for a failover.
  - It does a full sync from its primary, so it does not keep the key of the write.

  Use the same modules on all nodes of a cluster. The client got its reply before the primary saw the write.

INFO fields (section `multimaster`): `mm_cluster_writer`, `mm_cluster_writer_ready`, `mm_cluster_writer_frames`,
`mm_cluster_writer_queued`, `mm_cluster_writer_parked`, `mm_cluster_writer_moved`, `mm_cluster_writer_split` (writes
split into one part for each owner of their slots), `mm_cluster_writer_echo_wait`,
`mm_cluster_writer_echo_dropped`, `mm_cluster_writer_carried`, `mm_cluster_writer_links` (on a primary: the accepted
links of writer replicas),
`mm_cluster_writer_links_accepted`, `mm_cluster_writer_own_retired`, `mm_cluster_writer_refused`,
`mm_cluster_writer_refusals`, `mm_cluster_writer_rejected` (writes of writer clients that a node rejected and skipped).

## 11) Topologies and combinations

Three terms:
- Cluster (Valkey cluster mode, without multi-master): the data is in 16384 slots. Each slot has one primary. A key has
  one writable node, and the replicas of that primary are read-only. A cluster adds capacity, not write sites.
- Multi-master (`active-replica yes` and `multi-master yes`): two or more nodes accept writes for the same keys. Each
  write goes to the other nodes in `RREPLAY` frames. LWW resolves the conflicts for each key and each element.
  Replication is asynchronous, and the nodes converge. Each node has all the data (outside cluster mode).
- Active-active: the name of the pattern where two or more sites accept writes at the same time. Multi-master gives
  this pattern. `active-replica yes` with `multi-master no` is the older mode. In this mode a node accepts writes and
  replicates from its upstreams. It does not use the multi-master rules of this guide (element clocks, tombstones,
  merge of a full sync with LWW, convergence check). Do not use it for new setups.

Examples:

```
Cluster without multi-master: one writable owner for each slot
  [P1: slots 0-5460]   [P2: slots 5461-10922]   [P3: slots 10923-16383]
        |                     |                       |
     replica               replica                 replica      (read-only)

Multi-master, standalone: a full mesh, all nodes accept writes
        A <---> B
         ^     ^
          \   /
           v v
            C
  On each node: REPLICAOF ADD to each other node (sections 5 and 6).

Multi-master with plain read replicas
        A <---> B <---> C <---> A
        |
     replica of A  (read-only, gets the data, the expire deletes and the function libraries of A)

Multi-master between clusters (section 10), one cluster in each region
  Region 1: cluster [P1 P2 P3]  <--->  Region 2: cluster [Q1 Q2]
  P1 sends a write of key k to the primary Q that owns the slot of k.
  The replicas in each cluster are plain replicas of their primary.

A chain of clusters (section 10.2): cluster B relays between A and C
  cluster A  <--->  cluster B  <--->  cluster C
  A write of A goes to the owner of its slot in B, which sends it on to the owner of the slot in C.
```

| Combination | Config | Status | Use |
|---|---|---|---|
| Plain Valkey | `active-replica no`, `multi-master no` | Same as upstream Valkey | One primary and its replicas |
| Multi-master, standalone | `active-replica yes`, `multi-master yes`, `REPLICAOF ADD` to each peer | Most tested | Two or more sites or zones that write the same data |
| Multi-master with plain read replicas | The row above, plus read-only replicas of a multi-master node | Supported (note 7 of section 9) | More reads on a multi-master node |
| Multi-master between clusters | `cluster-enabled yes`, `active-replica yes`, `multi-master yes`, `multi-master-peers` | Supported (section 10) | Two or more clusters with the same data, for example one for each region |
| A standalone node and a cluster | The cluster as above. On the standalone node: `active-replica yes`, `multi-master yes`, `multi-master-peers`, `cluster-databases` | Section 10.1 | Migration from a standalone node to a cluster, or a standalone region in a mesh with clusters |
| Clusters with different layouts | The row above | Supported (rule 2 of section 10) | Clusters with a different number of primaries or slot layout |
| A chain of clusters (A with B, B with C, no A with C) | Each cluster lists only its neighbors in `multi-master-peers` | Section 10.2 (the middle cluster relays) | Regions where only neighbors have a network path |
| Cluster replicas that accept writes | The cluster as above, plus `multi-master-cluster-replica-writes yes` on the replica. Clients send `READWRITE`. | Supported (section 10.3) | Local writes on a replica of a shard |
| `active-replica yes`, `multi-master no` | Older active replica mode | Kept for compatibility, without the multi-master rules | Not for new setups |

Plain Valkey (`multi-master no`, the default) is the same as upstream Valkey on the wire and in the files:
- The RDB has only the AUX fields of upstream. This is also true for the RDB of a full sync and the base of an AOF
  rewrite. A plain replica of a multi-master node keeps the multi-master fields.
- A replica sends the handshake of upstream (no `REPLCONF uuid`). A primary answers
  `Unrecognized REPLCONF option: uuid`.
- The replication stream has only the writes. A transaction goes with `MULTI` and `EXEC` to the AOF and the replicas,
  with no `REPLCONF mm-cover`.
- PSYNC continues from each offset of the backlog.
- `MMNEXTID` and `MULTIMASTER` are unknown commands.
- `REPLICAOF` takes only `<host> <port>` or `NO ONE`. It does not write or remove `repl-masters.local`.

Without `active-replica yes`:
- Each `REPLCONF mm-*` option is an unknown option (`Unrecognized REPLCONF option: <option>`).
- The node ignores the multi-master `REPLCONF capa` values.
- The commands of the multi-master streams (`RREPLAY`, `MVCCSTATE`, `MVCCRESTORE`, `MVCCXADD`, `MMOP`, `MMFOLD`,
  `LISTOP`, `MMEXPIRED`, `MMPUBLISH`) are unknown commands for a client. Only the AOF load, the primary link (a plain
  replica of a multi-master node) and the import of an atomic slot migration use them.

A node that turns `multi-master` off at runtime keeps `active-replica yes` and its peer links. The RDB or AOF of a
multi-master node loads on a primary as data only. The primary drops the multi-master state. The other commands that
multi-master adds stay in `COMMAND` (`COMMAND COUNT` is higher than on upstream). With `enable-debug-command`, the
`DEBUG MM-*` subcommands exist.

Rules for each multi-master topology:
1. Each node has a different `multi-master-origin-id`. The ID of a node does not change for the life of the node.
   Set it in the config of each node (`openssl rand -hex 20` makes one). Without it, a node uses the ID of its RDB
   file or of its AOF base. If it has neither, it uses a new random ID, and then a restart gives a new ID.
2. Keep the clocks of all nodes in sync (NTP). LWW uses the wall clock (`mm-max-clock-skew`, note 4 of section 9).
3. Each node refuses `SWAPDB` (note 5 of section 9).
4. The consumer groups of a stream stay on the node and its plain replicas (note 11 of section 9).
5. In cluster mode, move slots only with atomic slot migration (rule 3 of section 10). The clusters can be a full mesh
   or a chain (rule 4 of section 10, section 10.2).

## 12) Which workloads fit

Read this section before you select multi-master. It says what occurs when two nodes write the same data at the same
time.

"At the same time" has a special meaning here: a node writes, and it did not get the write of the other node yet. In
normal operation, this time is the delay of the link. During an outage of the link, it is the full outage.

Three rules give most of the answers:
- A node decides with its local data and replies at once. A check (`NX`, `WATCH`, a script that reads) sees only the
  writes that arrived.
- The nodes become equal later. "Newer" is by the clock of the write (note 4 of [section 9](#9-notes)), not by the
  time of arrival.
- An `OK` reply is not final. A newer write of another node can replace the write.

The recommendations:
- Fits: use it on all nodes.
- With care: it operates on all nodes, but obey the condition in the row.
- Does not fit: do not write it on more than one node. Use one of the options below the table.

| Workload | Commands or type | Two nodes write at the same time | Recommendation |
|---|---|---|---|
| Cache | `SET`, `GET`, `DEL`, with a TTL | The newer write wins, value and TTL. A `SET` that is newer than a `DEL` stays. Each node evicts keys for its own `maxmemory`. An eviction does not go to the other multi-master nodes, so the nodes hold different keys and the convergence check does not work between them (see "The convergence check with evictions"). The replay queues do not count in `maxmemory`, the clocks of deleted and evicted keys do (see "Memory of a node with maxmemory"). | Fits. Keep free memory for a full queue of each upstream (`rreplay-pending-max-memory`) |
| Sessions | One string, or a hash | String: the newer `SET` replaces the full session. Hash: writes of different fields stay. If a `DEL` (logout) is older than an `HSET` on another node, the hash comes back with only the fields of that `HSET`, and without its TTL. | With care: send a user to one node. Treat a session without its user field as deleted. Set the TTL again after each write |
| User profile | Hash fields (`HSET`, `HDEL`) | Different fields: both stay. The same field: the newer write wins. | Fits. Do not keep the profile in one string: then one of the two changes is lost |
| Counters | `INCR`, `INCRBY`, `HINCRBY`, `ZINCRBY` | All increments count (note 12). Two nodes can give the same reply. An `INCR` that is older than a `SET`, `DEL` or `GETDEL` of the counter is lost, also if `GETDEL` did not return it. | Fits for totals. Does not fit for unique numbers (note 17). Do not reset a counter: use a new key for each period |
| Unique visitors, flags | `PFADD`, `SETBIT` | All writes stay (note 12). The same bit: the newer write wins. | Fits |
| Rate limits | `INCR` with `EXPIRE`, `INCREX` with `UBOUND` | Each node permits requests until it sees the increments of the other nodes. With `INCREX`, the last permitted request can be granted on each node, and the value still stops at the bound. | With care: the limit is approximate. For a hard limit, give each node a part of the limit, or use owned keys |
| Sets: tags, followers | `SADD`, `SREM`, with `mm-set-conflict lww` | Different members: all stay. The same member: the newer write wins. But a `SADD` of a member that the node already has sends nothing. Thus an older `SREM` of another node still removes that member. | Fits if one member has one writer, for example the user that follows |
| Sets: tags, followers | The same, with `mm-set-conflict add-wins` | A `SREM` removes only the adds that it saw. A `SADD` at the same time stays. `DEL` of the set is still LWW (note 35). | Fits |
| Leaderboards: points | `ZINCRBY` | All increments count. | Fits |
| Leaderboards: best score | `ZADD GT` (`ZADD LT` for the lowest score) | The highest score of all nodes stays (note 12). The reply shows only the scores that the node knows. A `ZADD` without `GT`: the newer write wins, not the higher score. | Fits with `GT` or `LT` on all the writes. Do not mix them with a `ZADD` without them |
| Feeds, lists of the last N | `LPUSH`, `LTRIM` | All pushes stay, in the same order on all nodes. The pushes of two nodes can mix. The list can have more than N elements until the next `LTRIM`. | Fits |
| Queues of jobs | `LPOP`, `BLPOP`, `LMOVE`, `ZPOPMIN` | Two nodes can give the same job to two workers. Workers that wait in `BLPOP` on two nodes both get the same job, also with no outage. After an `LMOVE` on two nodes, the job is in the destination list two times. | Pushes fit on all nodes. Pops do not fit on more than one node: keep all the workers on one node |
| Streams: append | `XADD` with an automatic ID | All entries stay, with different IDs (note 11). | Fits |
| Streams: read without a group | `XREAD` after the last ID | An entry of another node can arrive later with a lower ID. An `XREAD` after the last ID does not return that entry. | With care: use a consumer group, or read a range again with `XRANGE` |
| Streams: consumer groups | `XREADGROUP`, `XACK` | Each node has its own groups. Groups on two nodes both get each entry. A group can get an entry again (note 11). | With care: keep all consumers of a group on one node. The work must accept a repeated entry |
| Pub/Sub | `PUBLISH`, `SPUBLISH` | There is no conflict. A subscriber on any node gets a message at most one time. A message is lost for a node without a link (note 16). | Fits if a lost message is acceptable. If not, use a stream |
| Locks | `SET NX PX` | Both nodes reply `OK`. Later one value stays, and the other client still thinks that it has the lock. | Does not fit |
| Unique stock, seats | `DECR`, `INCREX` with `LBOUND`, `HSETNX` | Both nodes sell the last unit. With `DECR`, the stock becomes -1. With `LBOUND 0` it stays at 0, and this hides the second sale. With `HSETNX`, both nodes reply 1, and the newer name stays. | Does not fit |
| Balance with a limit | `GET` and `DECRBY` in a script | Both nodes accept the payment. A balance of 100 with two payments of 80 becomes -60. If the script uses `SET`, it becomes 20 and one payment is lost. | Does not fit |
| Unique usernames | `SETNX`, `HSETNX`, `SADD` | Both nodes reply that the name was free. The newer value stays. | Does not fit |
| Read and then write | Scripts, functions, `MULTI` with `WATCH` | Each node applies its own result. `WATCH` sees a write of another node only after it arrives. The effects go to the other nodes together, but each key keeps its own newer write. Thus the nodes can keep one key of one transaction and one key of the other. | With care: only if each key has one writer, or if the script uses only commands of the rows that fit. Does not fit for a check of a limit |
| Keys with a TTL | `EXPIRE`, `SET EX` | The newer TTL command wins, also if its TTL is shorter. An `EXPIRE` that arrives at a node after the end of the old TTL is lost, and the key goes on all nodes (note 22). | Fits if the TTL is much longer than the delay. For a TTL that must survive an outage, use a TTL longer than the outage |

`WAIT` does not change a row of this table. It tells the client that the other nodes have the write. It does not stop a
write that another node accepted before.

### Options for a workload that does not fit

1. One writer node. Send all the writes of these keys to one node. The other nodes give reads, and they can be some
   writes behind. Before you move the writes to another node, stop them on the old node and wait until the new node has
   them. If you do not wait, the two nodes are writers at the same time for that period.
2. Owned keys (note 17 of [section 9](#9-notes)). The clients use any node, and the node sends the write to the owner.
   The reply is the reply of the owner. This applies to `SET NX`, `HSETNX`, `INCREX`, `LPOP`, `ZADD GT`, `XADD` and
   `XREADGROUP`. Obey these limits:
   - If the owner is not reachable, the write gets an error. If the reply does not come, the command can have run.
   - Scripts, functions and `MULTI` with owned keys run only on the owner. For a lock, use `DELIFEQ` to release it, not
     a script. For a balance or stock, use `INCREX` with `LBOUND 0` and examine the second value of the reply: 0 is a
     refusal.
   - Reads are local. They can be older than the data of the owner. This includes `XPENDING`: the group of an owned
     stream is only on the owner.
   - A command that blocks (`BLPOP`, `XREADGROUP BLOCK`) works on each node. It uses its own connection to the owner,
     and the other clients do not wait for it. `multi-master-owner-timeout` does not include the block time.
     - Each blocked worker uses one client connection of the owner. Set `maxclients` of the owner for the workers of all
       nodes. More than `multi-master-owner-max-blocked` (default 1000) blocked commands on one node get
       `-MMOWNER too many blocking commands`. The other owned writes continue.
     - If a worker disconnects while it waits, the node closes the connection to the owner, and the owner gives the job
       to another worker. If the owner sent the job just before that, the job is lost, as with one Valkey server. For
       jobs that must not be lost, use `XREADGROUP` with `XACK`, or `BLMOVE`.
     - With a block time of 0, a worker also waits while the owner does not answer. It gets an error when the
       connection closes. TCP keepalive (`tcp-keepalive`) finds an owner host that is gone.
     - If the slot moves in the owner cluster while a worker waits, the node sends the command to the new owner with the
       rest of the block time.
   - The other owned writes of a node use one connection. A very large reply (for example `LPOP` with a large count)
     delays the replies after it.
   - A lock with a TTL is not a full guarantee, also on one node: the TTL can end while the client works. Two owners at
     the same time (an incorrect change of the owner) also give two locks.
3. A part for each node. Divide the stock or the limit, and give each node its own key (for example `stock:7:a` and
   `stock:7:b`). Each key has one writer. A node that has no more units stops, also if another node has some.
4. Unique IDs: use `MMNEXTID` (note 17). It operates on each node, also without a link.
5. Money, or a rule that must never be broken: keep the decision in a database with transactions. Use Valkey for the
   copy that the clients read.

For conditional writes, note 24 tells which value stays on all nodes. It does not make a condition true on all nodes.
For links with a long delay or with loss, see note 33.
