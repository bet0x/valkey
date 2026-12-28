# Valkey Multi-Master Setup

This document explains how to set up, run and operate Multi-Master replication with Valkey.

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
   - [Old origin IDs](#old-origin-ids)
- [9) Notes](#9-notes)
- [10) Multi-master between clusters (cluster mode)](#10-multi-master-between-clusters-cluster-mode)
   - [10.1) A standalone node and a cluster](#101-a-standalone-node-and-a-cluster)
   - [10.2) A chain of clusters (relay)](#102-a-chain-of-clusters-relay)
   - [10.3) Replicas that accept writes (writer replicas)](#103-replicas-that-accept-writes-writer-replicas)
- [11) Topologies and combinations](#11-topologies-and-combinations)

## 1) Scope

Section 9 gives the rules of operation and the limits. Read it before you use multi-master in production.

Implemented behavior in this branch includes:
1. Multi-master replication with RW peers (`active-replica yes` + `multi-master yes`).
2. `RREPLAY` frames with a hybrid logical clock. Each frame has the origin node and a sequence number. Each node keeps
   the progress of each origin, so a frame is applied one time only, also after a relay through other nodes.
3. Last-writer-wins (LWW) conflict handling for each key, and for each element of a hash, set, sorted set or path hash
   (a path and field pair). A client delete of full paths (`PHDEL key path`, `PHPATHDEL`) removes only the fields that
   the node has: a concurrent new field of the path on another node stays.
   FLUSHDB and FLUSHALL also use LWW.
4. A queue of frames without ACK for each upstream. The node sends the queued frames again after a link outage.
5. A full sync between two nodes merges the data with LWW. It does not remove the local data. The merge processes the
   events of the clients each 10 ms, between keys and between its steps, and serves the client commands (no
   LOADING): LWW makes this safe. Before the key clocks of the peer RDB the node takes the clock of the peer RDB, so a
   client write during the merge is newer than each value of the peer and wins; a read gets the old or the merged
   value of each key. A command waits (no error) to the end of the merge if the merge has work for its key that a
   write can undo or that a read can see half done: the key that the merge changes now, a key with a log of partial
   writes, and for a write a local hash, set, sorted set, list or stream that the merge did not decide yet (each local
   one during the load of the key clocks of the peer, then the keys with a peer clock that waits for the steps after
   the load: element merges, type conflicts and the tombstones of the peer). The load decides each key of the peer
   RDB at once, so the steps after the load only have the peer clocks of keys that the peer RDB has no value of.
   Commands that can use keys that are not in their arguments (scripts, functions, module commands without key specs,
   `SORT`, `MOVE`, `COPY`) and writes without keys (`FLUSHALL`) also wait, and so do writes before the clock of the
   peer RDB is known (also with a peer that does not send `mvcc-ops-sent`: then to the first key). A module command
   with complete key specs (no `incomplete` or `variable_flags` key spec; first, last and step keys are complete) is
   served by its keys as a native command; a module command with the `getkeys-api` flag by the keys of its getkeys
   callback, and it waits if the callback gives no key. A module that such a command (or a keyspace notification of a
   served command) lets open a key that is not in the key specs, or call a command, that the merge holds cannot wait in
   the middle of the command: `mm_merge_module_held_keys` counts it and the log has a warning one time for each merge.
   The key specs of a module command must name each key that it uses (as for ACL and cluster mode).
   Admin commands and the commands that upstream refuses during a load in the background still get LOADING. A
   write that is served goes to the AOF, the replicas and the peers at once; above `maxmemory` it gets OOM (a merge
   does not evict keys). Clients blocked on a key (`BLPOP`) continue after the merge. `INFO multimaster`:
   `mm_status:merging`, `mm_ready:1`, `mm_merge_served_commands` (client commands that ran during merges) and
   `mm_merge_held_commands` (commands that waited for the end of a merge), `mm_merge_held_max_ms` (the longest wait
   of held commands; latency event `mm-merge-hold` with `latency-monitor-threshold`) and `mm_merge_fast_keys` (keys
   of the peer RDB without local state that the merge took without the compare of the two sides; with few local
   keys at the start of the merge it does not look up the local tables for them). With few local keys (outside
   cluster mode) the node takes the key clocks of the peer RDB as a whole at the first key, as a load without merge
   does, and merges one by one only the local keys, the keys that clients write during the merge and the keys with
   element clocks, a list state or a log of partial writes: `mm_merge_bulk_loads` (such merges) and
   `mm_merge_bulk_keys` (keys added without a merge of their own). `DEBUG MM-MERGE-PER-KEY 1` turns this off (a test
   switch). A hash, set or sorted set without local state takes the element clocks of the peer without a copy when
   the key clock after the merge is the peer key clock (`mm_merge_elems_moved`). A merge decodes each element entry of
   the peer RDB one time (`mm_merge_elems_decoded`). At the end of a merge, a table of more than
   64 keys on hold is freed in the lazy free thread (`mm_merge_hold_lazy_frees`). A disk-based merge does not flush the
   received RDB file to the disk: the node removes the file after the merge.
6. A convergence check: the nodes compare digests of their LWW clocks and of the content of lists, hashes, sets,
   sorted sets, streams and path hashes (`mm-divergence-confirm-time`, `mm-divergence-repair`). A key or a hash field with a TTL is
   not in the content digest: each node expires it at its own time. The digest does not have the values of strings or
   of list elements. `DEBUG MM-DIGEST-CHECK` (with `enable-debug-command`) computes the digest again from the data and
   compares it with the kept digest (during a full sync merge it replies with the error "a merge is in progress"). With
   `mm-divergence-repair yes` (the default) a divergence starts a merge of the full data of the other node in the two
   directions (all keys, no filter by covers; the newer clock of each key wins, so a node that lacks the key clocks of
   some keys gets them); with `no` the node only reports it, and `CONFIG SET mm-divergence-repair yes` later starts the
   repair at the next check. Each direction is a merge session (also without cluster mode): the node keeps its primary,
   its primary link and its position in the stream of its primary (log "A merge session from peer ... for the repair of
   a divergence starts. The primary of this node stays."). From the primary it is a session from the primary, or the
   full sync from the primary that runs at that time if the node sent its `PSYNC` after the ask (without data covers,
   so its RDB has all keys). A full sync from the primary that started before the ask can leave out the keys of the
   divergence: the repair waits for its end and then runs its session (log "The repair of a divergence with ... waits
   for the end of the full sync from it that runs now: that sync started before the ask ..."). A transfer that fails
   starts the session again: the node does not change its primary and does no full sync from it. Only a peer that
   refuses merge sessions (an older version), or three failed sessions in a row, give a full sync with merge with a
   primary switch (`mm_session_fallbacks`). The two directions run one after the other,
   also between two peer clusters: the node that asks waits until the other node did its sync from it (the busy flag
   of the other node, at most 120 s; 5 s if that flag does not come), so the merge of one node does not stop the
   transfer of the other direction (a merge with changes closes the replica connections of its node, and with them the
   session that it serves). Before a queued repair sync starts (or starts again after a failed
   transfer), the node checks the digests again: if they are equal again (the first direction made the nodes equal), the
   sync does not run (log "Repair sync from ... removed", `mm_repair_dropped_equal`). If the digests are still
   different when that repair ends (a lost ask or a stopped sync), the node asks again after `mm-divergence-confirm-time`
   seconds, two times longer after each new round (at most 64 times), and `mm_divergence_repairs` counts each ask. Each node removes old tombstones in its own order, so a difference is a divergence
   only when the GC of both nodes has no work (`mvcc_gc_busy:0`) and both GCs removed the same tombstones: each node removes a tombstone at its own GC cutoff, so the nodes send their cutoff and the clock of the newest removed tombstone (`REPLCONF mm-gc`, `gc_settled=` on `mm_origin_N`). The GC scans the clock tables on each `hz` tick in a
   time limit (5% of the tick), so a full scan of a large table takes seconds.
   The nodes compare two digests on each peer link (once a second):
   - The full digest (`mm_digest`) at the same progress: both nodes processed the same frames. While the nodes write,
     their progress is almost never the same, so this check works only when the mesh has no writes.
   - The epoch digest (`REPLCONF mm-epoch`), also while all nodes write. Each second of the MVCC clock is the boundary of
     an epoch. A node closes an epoch when it has all frames of the mesh with an older clock (its cover of each member of
     a stable mesh), and computes the digest of its data at that cut. The epoch digest has no key with a write in the
     last second before the boundary (a frame of that second can come late) and no tombstone. A key with a TTL is in it
     with its value and its absolute TTL up to its expire clock (an expire is a delete with that clock on all nodes), so
     the time of the expire on each node does not change the digest; a hash field with a TTL is not in it. Two
     nodes compare the digests of the same epoch and the same mesh (LSDB digest): equal data gives equal digests at
     once. A divergence is confirmed when the compared epochs stay different for `mm-divergence-confirm-time` seconds:
     about `mm-divergence-confirm-time` + 3 seconds after it starts (13 seconds with the default). The verdict ends 1 to
     3 seconds after the data of the two nodes is equal again.
   - A node is busy while it merges (a full sync with merge) and while a repair sync waits in its queue (the merges of
     a restart repair and of a divergence repair, a sync for lost frames): `mm_convergence_busy:1`. It sends a busy
     flag in `REPLCONF mm-epoch` (bit 0 of `<flags>`). No check confirms a divergence with a busy node, and the confirm time starts again after the busy time:
     the merges of a restart of all nodes do not give a false divergence.
   - A load and a merge make the open epochs not valid: the node computes the terms of the epoch digest again with a
     walk over the keys in slices of at most 1 ms, one slice in each turn of the event loop (1M keys: about 170 slices,
     no stop of the event loop), and compares again after the walk. Writes during the walk are correct; a
     flush, a load or a merge starts the walk again. A `FLUSHDB` or `FLUSHALL`
     is a write of the cut with its clock: the open epochs stay valid, so the epoch check also works with frequent
     flushes (`mm_epoch_flushes`).
   - Cluster mode: each primary keeps the epoch digest for each slot. It closes an epoch when it has merged from each
     peer origin and the clock of each origin is past the boundary. On each link to a peer node it sends the digest of
     the common slots of the link (the slots of this node that the peer node owns in its cluster) and a hash of these
     slots; the peer node compares the same epoch with the same slots, and `epoch=` on the `mm_origin_<n>` line is the
     result of that link. A slot is not in an epoch while its owner in a peer cluster has no link, no merge or a gap,
     and for 1 to 2 seconds after this node, or the owner of the slot in a peer cluster, changes (a slot migration or
     a failover): a slot migration gives no false divergence. An upstream of an older version replies
     with an error to `REPLCONF mm-epoch` (`mm_epoch_unsupported=1` on its `master_<n>` line): the check with it is the
     check at the same progress only.
7. A clock skew check: each node measures the clocks of its peers (`mm_clock_skew_us`).
   With `mm-max-clock-skew`, a node whose clock is far from the median clock refuses its own writes (`-MMCLOCKSKEW`).
   LWW needs NTP on all nodes.
8. An optional write pause of an isolated node: with `multi-master-min-peers`, a node that reaches fewer peers refuses
   its own writes (`-MMISOLATED`, note 32 of section 9). Off by default (availability first).
9. Runtime observability and replay counters in `INFO multimaster`.

Standalone mode, and multi-master between two or more clusters (section 10). Phase 1 of cluster mode only: see the
limits in section 10. Section 11 compares the topologies and gives their status.

## 2) Build is required

You must compile first.

```bash
cd valkey
make -j"$(nproc)"
```

Before continuing, confirm these binaries are available:
- `valkey-server`
- `valkey-cli`

## 3) Local topology (3 masters + optional read replicas)

- `Master A` RW: `127.0.0.1:6379`
- `Master B` RW: `127.0.0.1:6380`
- `Master C` RW: `127.0.0.1:6383`
- `Replica A1` read-only: `127.0.0.1:6381` (follows A, optional)
- `Replica B1` read-only: `127.0.0.1:6382` (follows B, optional)
- `Replica C1` read-only: `127.0.0.1:6384` (follows C, optional)

Create lab dirs:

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

Optional settings (the values are the defaults, see `valkey.conf` "Multi-master"):

```conf
# Frames without ACK that a node keeps for each upstream. When the queue of the primary is full, writes get MMQUEUEFULL.
rreplay-pending-max-entries 50000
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
# A node without peers removes old clocks only by this age.
mvcc-tombstone-max-age 86400
# Entries of the partial write logs. Above it, the largest logs fold into a write of the full key (see note on partial writes).
multi-master-ops-max-entries 10000000
# Entries of the partial write log of one key. Above it, the older half folds into a write of the full key (see note on partial writes).
multi-master-ops-key-max-entries 100000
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

Run one process per terminal:

```bash
valkey-server /tmp/valkey-mm/a/valkey.conf
valkey-server /tmp/valkey-mm/b/valkey.conf
valkey-server /tmp/valkey-mm/c/valkey.conf
valkey-server /tmp/valkey-mm/r1/valkey.conf
valkey-server /tmp/valkey-mm/r2/valkey.conf
valkey-server /tmp/valkey-mm/r3/valkey.conf
```

Start log of a node with `active-replica yes` and `multi-master yes` in its config:

- The banner says `Running in standalone mode, multi-master` (in cluster mode: `Running in cluster mode, multi-master`).
  Without the logo (`always-show-logo no` and a log file), the line is
  `Running mode=standalone, multi-master, port=<port>.`. The mode word is the server mode. The text shows the config at
  start: `CONFIG SET multi-master yes` after the start does not change it. With `multi-master no` the text is the same
  as in upstream Valkey.
- After the data is loaded, the node logs `Multi-master origin ID: <id>` and then one summary line:
  `Multi-master summary: origin ID <id>, standalone mode, configured upstreams <n>, peer clusters <n>,
  mm-divergence-repair yes|no.` (the upstreams that the node has at that time; the peer clusters
  in `multi-master-peers`). A cluster replica does not log these two lines: multi-master is active only on a primary.

## 6) Wire replication

Connect masters as full mesh peers. In a closed mesh (each node adds each other node), the nodes do not relay frames,
and they remove the clocks of deleted keys when all nodes applied the delete (`mm_mesh_closed:1`):

```bash
valkey-cli -p 6379 REPLICAOF ADD 127.0.0.1 6380
valkey-cli -p 6379 REPLICAOF ADD 127.0.0.1 6383
valkey-cli -p 6380 REPLICAOF ADD 127.0.0.1 6379
valkey-cli -p 6380 REPLICAOF ADD 127.0.0.1 6383
valkey-cli -p 6383 REPLICAOF ADD 127.0.0.1 6379
valkey-cli -p 6383 REPLICAOF ADD 127.0.0.1 6380
```

`MULTIMASTER ADD <host> <port>` and `MULTIMASTER REMOVE <host> <port>` are the same as `REPLICAOF ADD` and `REPLICAOF REMOVE`.
With `multi-master no` (the default), `REPLICAOF` takes only `<host> <port>` (or `NO ONE`), as upstream Valkey: each other
number of arguments, also `REPLICAOF ADD` and `REPLICAOF REMOVE`, gives `ERR wrong number of arguments for 'replicaof'
command` (in a transaction too, so `EXEC` gives `EXECABORT`). `COMMAND INFO` still gives the arity -3 of the command.

A new upstream gets the data that this node has from before the link. The forward link carries only the writes from
now on, so when the node has data (keys, key clocks or functions), the ADD (also an upstream that the automatic mesh
or the repair request of a peer adds) asks the new upstream to merge an RDB of this node, as soon as the upstream also
has this node as upstream (its forward link to this node is connected), with a merge session (`REPLCONF mm-first-contact`,
see the one-way link below): the upstream keeps its primary and its upstreams, so the first contact does not change
the primary of the upstream, and a merge that changes nothing has no effect on the replicas of the upstream. The log
shows "it is a new upstream and does not have the writes of this node from before the link (a merge session: the
upstream keeps its primary)", INFO multimaster counts it in `mm_first_contact_requests`, and `repair_pending=1` stays
on the `master_<n>` line until the upstream confirms the merge (`+MMMERGED`) or is an online replica of this node. If
this node is the primary of the upstream (its link is up), the upstream merges nothing: its stream has the writes. If the session fails after its connection (a cut during the
transfer, a load error), the upstream starts it again 5 seconds after its start (log "the session starts again (failure
1 of 3 in a row). The primary of this node stays."): it keeps its primary, its primary link and its position in the
stream of its primary. Only after three such failures in a row, or when this node refuses the session (an error reply
before the RDB: an older version), does the upstream do a full sync with merge from this node (a primary switch, the
path of older versions; the log shows "(3 sessions failed in a row): the peer is an upstream of this node, so a full
sync with merge from it follows" or "(it refused the session): ...", INFO multimaster `mm_session_fallbacks`). An
upstream of an older version without merge sessions gets the old request (a full sync with merge from this node, a
primary switch). A node without a primary also does a full sync with merge from
its first upstream, so after a REPLICAOF REMOVE and ADD again on both sides (a split and a join) each side gets the
writes of the other side. Empty nodes (a new mesh) send no request.

Each merge request of a node to an upstream (`REPLCONF mm-repair-request` or `REPLCONF mm-first-contact` on the
forward link, `REPLICAOF` to an older version, `REPLCONF mm-repair` in cluster mode) comes after `REPLCONF mm-ask-reason <reason>`: `first-contact`, `lost-frames`,
`restart` or `push`. The upstream logs the reason ("added this node as a new upstream: ... (first contact)", "lost
frames for this node", and the same reason in "Changing the primary to peer ... for a full sync with merge (first
contact)"), and counts the requests in INFO multimaster `mm_merge_asks_first_contact`, `mm_merge_asks_lost_frames`,
`mm_merge_asks_restart` and `mm_merge_asks_push` (`mm_merge_asks_unknown`: a peer of an older version, which gives no
reason). A sync that the upstream queues itself for a hole of the link (frames that the forward link does not carry)
logs "a hole of the link. A merge session from it is queued": it is a merge session, and the upstream keeps its
primary. It goes from the queue if the frames come on other links or with a merge before its session starts. Its
session waits 7 seconds from the start of the link for an ask of the peer: the session of that ask also confirms the
ask. If the session fails after its connection, a full sync with merge from the peer follows (its primary switch logs
"repair of lost frames: a hole of the link"). A hole of the link of the primary waits for the stream of the primary,
then gets a merge session from the primary (the primary link stays). In a new mesh of nodes with keys (3 nodes, each with keys, each adds
the two others) the setup does about 8 full syncs (3 of them merge sessions), 5 merges with changes and no primary
switch, in about 5 seconds.

A one-way link (B has A as upstream, A does not have B) gets a merge session in place of the request: when the forward
link of B to A is up for 5 seconds and A still has no forward link to B, B sends `REPLCONF mm-first-contact <host>:<port>`
(the log of B shows "a one-way link"). A connects to B on a separate connection, gets an RDB of B (as `valkey-cli --rdb`)
and merges it with the merge rules (LWW, the log of partial writes, tombstones). A keeps its primary and its upstream
list, and its GC floor: only the keys of the RDB of B get the floor of B (a GC mark). If the merge changes the data of
A, the replicas of A (its primary too, when the primary is also a replica of A) do a full sync with merge, so they get
the writes of B as well. A confirms the merge with `+MMMERGED <token>` on the newest forward link of B (or as the
reply to the next request, if the link was down), and `repair_pending` of B for A goes back to 0. An older link of B
can be half-open after a crash of B or a partition, so A does not use it. A new link of B to A after that
does not merge again. INFO multimaster of A counts the merges in `mm_first_contact_merges`; B counts its requests in
`mm_first_contact_requests`. End state of a one-way link B -> A: A has the union of both data sets. B has A as
upstream, so it gets the data of A with its full sync with merge (when A is its primary) and the writes of A from the
stream. If the merge changes the data of A, A also asks the peers that get writes only through A to merge from A
(merge push, below).

Merge push: the writes that a merge brings into a node (a full sync with merge, a merge session) are not frames, so they
do not go on its forward links. After a merge with changes the node asks each upstream to which it relays frames of
other origins (in a chain, while the link state is not stable, or while the link-state records do not show the path of
an origin to the node: for example the record that the sender sent while its links to the node were down, which a
stable link state can keep until the next record of the sender) to merge from it with the same merge session
(`REPLCONF mm-first-contact`, also on a two-way link, so the upstream keeps its primary). Not the node that sent the
merged data, not a replica of the node (it does a full sync), not during a restart repair (step 2 asks each upstream),
not in cluster mode or with `multi-master-no-forward`. The session sends the data covers of the upstream, so the RDB has
only the keys that it can lack. The log shows "it can lack the writes that a merge brought to this node (merge push)",
INFO multimaster counts the requests in `mm_merge_push_requests`, and `repair_pending=1` stays on the `master_<n>` line
until the upstream confirms a session that started after the last merge with changes. The upstream does the same after
its merge, and a merge without a change asks nobody, so the pushes stop when the data is the same.

The repair of lost frames uses the same merge session, on a one-way and on a two-way link. When the queue of the
forward link of B to A drops frames (`rreplay-pending-max-entries`, `replay_fullsync_required=1` on the `master_<n>`
line), and in step 2 of a restart repair of B (`mm_restart_repair`), B asks A with `REPLCONF mm-first-contact` in place
of a repair request, so A does not make B its primary (and on a one-way link does not add B as upstream). The log of B
shows "it can miss frames of this node (a merge session: the upstream keeps its primary)" on a two-way link and "(a
one-way link: the upstream does not have this node as upstream)" on a one-way link; the log of A shows "has this node
as upstream and lost frames for this node. A merge session from it is queued" (" on a one-way link" when A does not
have B as upstream, "asks for a merge after a restart" in step 2) and "MM merge from peer ... completed: its lost
frames are repaired". The session RDB is filtered with the data covers of A, as the full sync with merge of the
repair request was, and carries the replay ids that B processed (`mm-seen`), so a frame of B that comes on the forward
link after the merge is not applied two times; the frames of B after the snapshot come on the forward link. If A is
an online replica of B, the stream of B has the frames, and no session runs.
On a one-way link B waits until its forward link to A is up for 5 seconds (a link that waits for this repair asks the
origin ID of A with `REPLCONF mm-origin` in its handshake), so a forward link of A to B can still come. Only a merge
session that started after the request confirms it (`+MMMERGED`); `repair_pending` of B for A then goes back to 0. B
counts these requests in `replay_fullsync_requests` (not in `mm_first_contact_requests`); A counts the merges in
`mm_first_contact_merges`. If the session fails after its connection and B is an upstream of A (a two-way link), A
starts it again and keeps its primary; after three failures in a row, or when B refuses the session, A does a full sync
with merge from B (a primary switch, `mm_session_fallbacks`). An upstream of an older version that
replies an error to `REPLCONF mm-first-contact` gets the repair request as before (`REPLCONF mm-repair-request`, or
`REPLICAOF <B>`): a primary switch to B. Step 1 of a restart repair (the restarted node merges from each of its
upstreams) and a sync that A queues itself for a hole of the link are merge sessions too: A keeps its primary. In step 1
the sync from the primary of the restarted node needs no merge (its stream has the writes of the primary). A peer of an
older version that asks with `REPLCONF mm-repair-request` or `REPLICAOF` still gets a full sync with merge. A divergence
repair is a merge session too (section 1, note 6).

A crash restart of A (a start that is not from the save of a clean shutdown) uses the same merge session for B. The
old process of A can have applied and acknowledged frames of B after its last save; B does not keep acknowledged
frames, and the restart repair of A merges only from the upstreams of A. The first `REPLCONF mm-data-from` of B to the
new process of A gets the reply `+MMDATAFRESH <boot>` (see the data cover); B then asks A for a merge session with
`REPLCONF mm-first-contact` (after the same 5 seconds), so A gets these writes at once. A filters the RDB of B with
its data covers, so the RDB has only the keys with writes after the save of A. The log of B shows "runs a new process
that can lack writes of this node that it acknowledged before"; B counts these requests in
`mm_restart_merge_requests`. If A links to B (a two-way link), the restart repair of A merges from B, and B does not
ask.

A new forward link does not always carry all own frames of its origin: after REPLICAOF REMOVE and ADD of an upstream
the new link carries the writes of the node only from the ADD on, and a queue overflow drops frames. The node tells the
upstream on each new link, and before the next frame after a drop, the first own replay id that the link carries
(`REPLCONF mm-from`). If the upstream did not process the frames of the node between its progress and that replay id,
it has a hole: its log shows "its forward link carries its frames from replay id ..., and this node did not process its
frames ... to ...". The progress of the node on the upstream then does not move until the frames of the hole come on
other links (the stream of the primary, a relay; log "this node processed its frames ... which its forward link did not
carry") or a merge from the node completes, so a frame of the hole that comes later is not dropped as a copy. A merge
closes only the frames of the hole that the hole had when its sync started: the snapshot of the node is newer than these
frames. If a REPLICAOF REMOVE and ADD opens or grows the hole while the sync runs, the newer frames stay a hole (log "...
are a hole that opened after the start of the merge: they stay a hole until they come or the next merge from it
completes"), and the upstream queues a new sync for them. If the
node is the primary of the upstream and its stream did not bring the frames 1 second after the stream is up, the
upstream does a merge session from it (log "The stream of the primary ... did not bring the frames ... A merge session
from it follows; the primary link stays"): the primary link, its position in the stream of the primary and the clients
of the upstream stay. A session that fails after its connection starts again; after three failures in a row
(`mm_session_fallbacks`), or if the primary is a version without merge sessions, a full sync with merge from the primary
follows (log "... A full sync with merge from it
follows."). INFO multimaster counts the holes in `mm_link_holes`, the holes that other links or a merge filled in
`mm_link_holes_filled`, and the merges from the primary for a hole in `mm_link_hole_merges`. A REPLICAOF REMOVE keeps the progress of the origin of the removed
upstream while that origin still has a forward link to this node. An upstream of an older version replies an error to
`REPLCONF mm-from`, and the node does not send it again on that link.

Automatic mesh: with `multi-master-auto-mesh yes` on all masters, one ADD of each new node to one node of the mesh is sufficient. The nodes exchange a table of the members and each node connects to each other node:

```bash
valkey-cli -p 6380 MULTIMASTER ADD 127.0.0.1 6379
valkey-cli -p 6383 MULTIMASTER ADD 127.0.0.1 6379
```

Connect read replicas:

```bash
valkey-cli -p 6381 REPLICAOF 127.0.0.1 6379
valkey-cli -p 6382 REPLICAOF 127.0.0.1 6380
valkey-cli -p 6384 REPLICAOF 127.0.0.1 6383
```

## 7) Quick checks

Multi-master state (the section exists with `active-replica yes`, and on a plain replica of a multi-master node with `mm_status:disabled`; `INFO replication` has only the standard fields):

```bash
valkey-cli -p 6379 INFO multimaster
valkey-cli -p 6380 INFO multimaster
valkey-cli -p 6383 INFO multimaster
```

The section starts with a summary for a quick check (for example a health check of a load balancer):
- `mm_status`: the first that applies:
  - `disabled`: `active-replica` is off (a plain replica of a multi-master node)
  - `loading`: the node loads its data
  - `merging`: a full sync with merge runs (clients get LOADING)
  - `clock_skew`: local writes are refused (`mm-max-clock-skew`)
  - `queue_full`: local writes are refused (`MMQUEUEFULL`)
  - `isolated`: local writes are refused (`MMISOLATED`): fewer peers than `multi-master-min-peers` are reachable (note 32)
  - `diverged`: the digest of an origin differs. A node that does not get the digest of its upstream (a leaf of a tree: the
    upstream sends its frames only in its stream) learns the divergence from the upstream: the upstream replies
    `+MMDIVERGED` to `REPLCONF mm-digest` while it sees the divergence (`mm_diverged_origins`, `mm_divergence_detected`)
  - `no_peers`: no peer is configured
  - `degraded`: a peer link is not up. On a replica in cluster mode (or of a standalone node with `multi-master-peers`)
    the peer links are the link to its primary and, on a writer replica, its forward links to the primaries of its
    cluster: a replica has no links to the peer clusters (section 10)
  - `syncing`: a peer link needs a full sync or a repair of lost frames, a restart repair runs (`mm_restart_repair`),
    or a repair sync waits in the repair queue (`mm_repair_queue`; `mm_stream_reject_repair:1` if the sync is for a
    frame of the stream of the primary that the node rejects, see "rejected frame" below), or a merge must bring a
    frame of a forward link or of the stream of the primary that the node rejects (`mm_link_reject_repair`, the count
    of origins with such a lost clock)
  - `ok`

  A hold of flow control (note 21) is not a state of `mm_status`: the status stays (for example `ok`) while the
  client writes wait (no error). A hold slows the writes while a link catches up, and a link that does not catch up
  stops to hold after 2 seconds (`mm_flow_stalls`); the states above give the faults. Use `mm_flow_holding:1` as the
  signal of a hold now, and `mm_flow_holds` and `mm_flow_hold_ms` for the trend. A tool that shows a warning for a
  hold reads `mm_flow_holding`.
- `mm_ready`: 1 if the node answers reads and writes now (not `loading`, `clock_skew`, `queue_full` or `isolated`). A node with a peer link down is ready: it keeps the writes for the peer. A node in a full sync with merge (`merging`) is ready: it serves its clients during the merge (point 5).
- `mm_synced`: 1 if the node is ready, all peer links are up, no divergence, and no sync or repair waits. On a cluster
  replica: 1 when the link to its primary (and each forward link of a writer replica) is up and in sync.
- `mm_peers_configured`, `mm_peers_connected`, `mm_pending_frames` (frames without ACK in the queues of all
  upstreams), `mm_origin_id`. Only a multi-master node keeps frames until an ACK: on a plain replica of a multi-master
  node (`mm_status:disabled`) and on an active replica without multi-master, `mm_pending_frames` and the
  `replay_pending_frames` of each `master_<n>` line are always 0 (the fields stay, with the value 0). In cluster mode
  the peers of a primary are the nodes that own its slots in the map of each peer cluster (the links of
  `mm_cluster_peerN`); a peer cluster without a map counts as one peer that is not connected. The peers of a replica
  are its primary and, on a writer replica, the primaries of its cluster (section 10).

```bash
valkey-cli -p 6379 INFO multimaster | head -8
```

Other fields (among others):
- `active_replica:1`
- `multi_master:1`
- `mm_rules`: 1 if the node applies the frames with the multi-master rules: a multi-master node, and a plain replica (or
  a cluster replica) of a primary that applies them (note 23). 0 on an active replica without multi-master
- `configured_upstreams`
- `connected_masters`
- `upstream_runtime_entries`
- `active_upstream_runtime_links`
- `upstream_runtime_replay_tx_frames`
- `upstream_runtime_replay_rx_frames`
- `upstream_runtime_replay_ack_frames`
- `upstream_runtime_replay_backlog`
- `master_<n>:host=...,port=...,state=...`: one line for each upstream. The link of an upstream is the replication
  stream when the upstream is the primary of the stream (`master_host`/`master_port` of `INFO replication`), and else
  the peer link: the frames that the upstream sends on its forward link to this node. Fields:
  - `active`: 1 on the line of the primary of the replication stream (also while that link is down: see `state`), 0
    on the other lines. Before this version it was 1 on each connected link; `state=up` gives that.
  - `offset` and `offset_unit`: `offset_unit=bytes` on the line of the primary of the stream, where `offset` is the
    byte offset of the replication stream (as `slave_repl_offset`); `offset_unit=clock` on the other lines, where
    `offset` is a replay ID of this node (a clock in microseconds: the last frame that the upstream sent an ACK for, or
    the last frame sent). `-1`: not known. Compare or graph only offsets with the same unit.
  - `state`: `up`, `down` (the link connects or syncs) or `disconnected`.
  - `origin`: the origin ID of the upstream, as it told it on the forward link of this node: one round trip after the
    link is up (the reply to `REPLCONF mm-origin` in the handshake), or at the reply to the first heartbeat when the
    upstream is an older version. `-` until then.
  - `last_io_seconds_ago`: seconds since the last input of the link, also while the link is not up (then it counts
    from the last input before the stop); `-1` if the link had no input.
  - `down_seconds`: `0` while the link is up, else the seconds since the link stopped; `-1` if the link was never up
    (for the stream line: since this node got its primary, as `master_link_down_since_seconds`).
  - `replay_tx_frames`: frames that this node sent on its forward link to the upstream.
  - `replay_pending_frames`: frames in the queue of the upstream that wait for its ACK (0 on a node without
    multi-master).
  - `replay_rx_frames`: frames that this node received from the upstream and processed: on the stream link and on the
    peer link, each `RREPLAY` frame (with a payload or a reference frame `MMREF`) and each `MMOP`, `LISTOP` and
    `MVCCSTATE` frame. A command in the payload of an `RREPLAY` frame is not a frame of its own. The peer link frames
    that come before the line knows the origin ID of its peer (one round trip after its forward link is up) are
    added to the line when it gets the origin ID, so the value can grow in one step. The totals of all links by kind
    are `mm_rx_stream_frames`, `mm_rx_peer_frames` and `mm_rx_ref_frames` (note 26).
- `mvcc_clock`, `mvcc_clock_ahead_frames`, `mvcc_bad_clock_frames`, `mvcc_bad_clocks` (note 4)
- `mm_mesh_closed`, `mm_digest`, `mm_divergence_detected`
- `mm_digest` on a replica: a plain replica with `mm_rules:1` (and a replica of such a replica) keeps the content
  terms of its primary, so its `mm_digest` is the `mm_digest` of its primary and of the peers of its primary when it
  has the same data (the same frames and the same GC). Use it to compare a plain replica with its primary. A replica
  with `mm_rules:0` (a replica of a primary without multi-master), and a replica while it computes its terms after a
  load, shows no `mm_digest` line: its value cannot be compared. A replica that becomes a primary (`REPLICAOF NO ONE`)
  sends `MVCCSTATE RULES` with its new rules to its own replicas
- `mm_origin_<n>:id=...`: one line for each origin. `digest=` is the verdict of the convergence check with the origin
  (`unknown`, `match`, `differ`, `diverged`), `epoch=` the result of the epoch check, `epoch_last=` the last compared
  epoch, `busy=` the busy flag of the origin, `age=` the seconds since the last frame or heartbeat of the origin,
  `retiring=1` a retired origin ID whose progress waits until this node has all its frames (see "Old origin IDs" in
  section 8)
- Epoch check: `mm_epoch_last` and `mm_epoch_digest` (the newest closed epoch of this node and its digest),
  `mm_epoch_closed`, `mm_epoch_invalid` (epochs that a load, a merge or a late frame made not valid),
  `mm_epoch_flushes` (flushes that the open epochs took in without a new computation of the terms),
  `mm_epoch_skipped`, `mm_epoch_tracked`, `mm_epoch_keys` (keys that the open epochs keep from before a write after
  their boundary), `mm_epoch_windows`, `mm_epoch_walks`, `mm_epoch_rebuilds`, `mm_epoch_rebuilding` (1 while the
  walk that computes the terms again runs), `mm_epoch_rebuild_slices` and `mm_epoch_rebuild_restarts` (slices of
  that walk, and walks that a flush, a load or a merge started again; latency event `mm-epoch-rebuild` with
  `latency-monitor-threshold`), `mm_convergence_busy`,
  `mm_epoch_close_keys` (keys of the open epochs with an old key clock that the close of an epoch looked up: a new
  key or a key with a newer key clock has no part in the cut, and the close does not visit it),
  `mm_epoch_cron_settled_keys` (keys whose epoch changes waited for `serverCron` and settled there: the end of each
  command, also of a peer frame, settles its own keys, so it stays near 0; before, the keys of all peer frames of a
  link input settled in one step of `mm-epoch-cron`, about 20000 keys and 40-150 ms under a heavy write load),
  `mm_epoch_probes` (lookups in the table of the pending epoch changes and in the key tables of the open epochs: the
  changes of a key in one command take one entry, and a new key written in the last second before the boundary of an
  open epoch takes one probe of the table of that epoch, so a local write of a new key does about 1 plus 1 for each
  open epoch),
  `mm_epoch_compared` and `mm_epoch_mismatches` (epoch digests of peers compared with the digest of this node, and
  the compared digests that were different)
- `rreplay_progress_dropped`, `rreplay_range_dropped`: copies of frames that this node dropped, by the progress of the
  direct link of the origin and by the replay ids of the origin that it processed (a relayed copy can come long before
  or after the frame on the direct link). The RDB has the processed replay ids of each origin (AUX `mm-seen`): a full
  sync with merge and a restart from the RDB add them, so a copy of a frame that the merged data already has is dropped
  when it comes later on another link
- `rreplay_ranges`, `rreplay_ranges_overflow`: the ranges of processed replay ids that this node keeps (they go when the
  direct link of the origin passes them), and the oldest ranges removed because an origin had more than 65536 ranges
- `rreplay_stale_relayed`: frames that changed nothing on this node and that it still relayed, so that all nodes
  process the same frames. A frame is stale when no part of it is newer than the data of the node: a write of the full
  key that is older than the value (and, for a string, than the last TTL write), an element write (`HSET`, `SADD`,
  `ZADD`, `XADD`, `XDEL`, `PEXPIREAT`, `PERSIST` and so on) without a newer element, or a `DEL` that removes nothing
  and records nothing (each key is newer). A `DEL` that removes older elements of a key, or records its clock for the
  key, is applied. Also stale: a `LISTOP` whose operations are all known or older than the reset of the list (and
  whose clock is not newer than the key), an `MMEXPIRED` whose delete changes nothing (the key is newer, or it is
  already gone with a delete that is not older), and a write that loses a type conflict when its old `DEL` and its TTL
  part change nothing. The rule: a frame that changes nothing in the data or the clocks of the node is stale. Without
  multi-master (`active-replica yes` only) the counter does not change: a stale write of the full key stops at the
  node, and the other frames without a newer part go on as applied frames
- `mvcc_gc_progress_clock`, `mvcc_gc_busy`, `mvcc_gc_key_clock_scans`: the GC cutoff by progress, 1 while the GC has
  tombstones to remove, and the number of full scans of the key clock table
- `mvcc_gc_elems_key_resumes`, `mvcc_gc_elems_removed`, `mvcc_gc_elems_big_keys`, `mvcc_key_elems_lazy_frees`: the GC
  of element clocks scans a key with more than 1024 element clocks and field TTL registers in steps (a cursor in its
  tables, the time limit of the GC in each step): the steps that continued the scan of such a key, the element clocks
  and field TTL registers that the GC removed, the keys that wait for such a scan now, and the element entries whose
  tables (more than 64 entries) went to the lazy free thread: the GC, and a delete or a write of the full key (`DEL`,
  `UNLINK`, `SET` over a hash, a flush, a merge that takes the peer value) with the rule of the free of the value
  (`UNLINK` always, `DEL` with `lazyfree-lazy-user-del`, a flush with its `ASYNC`/`SYNC` option or
  `lazyfree-lazy-user-flush`, other writes and peer flushes with `lazyfree-lazy-server-del`). A full sync of a plain
  replica frees its old key clock and element tables as a whole with the rule of its old data (`replica-lazy-flush`,
  always with `repl-diskless-load swapdb`); this counts one
- `mm_list_gc_visited`, `mm_list_gc_step_max`, `mm_list_gc_state_resumes`, `mm_list_gc_big_states`,
  `mm_list_gc_lazy_frees`: the GC of list state (tombstones, set clocks and pending sets of the list IDs) scans a list
  with more than 1024 such entries in steps (a cursor in its tables, the time limit of the GC in each step), and does
  not walk again a list whose entries are all newer than the cutoff: the entries that the list GC visited, the most
  entries that one step visited, the steps that continued the scan of such a list, the lists that wait for such a scan
  now, and the ID chunks and tables (more than 64 entries) of a removed or reset list state that went to the lazy free
  thread (a delete or a write of the full list follows the `lazyfree-lazy-*` rule of the free of its value). A plain replica
  removes the list state of a `MVCCSTATE LISTGC` of its primary in the same steps. A full sync of a plain replica frees
  its old table of list states as a whole with the rule of its old data (`replica-lazy-flush`, always with
  `repl-diskless-load swapdb`); this counts one. In the same way a primary that turns multi-master off frees its table
  of list states with `lazyfree-lazy-server-del`, and its plain replicas free theirs for `MVCCSTATE LISTCLEAR ALL` with
  `lazyfree-lazy-user-flush`; the list terms then leave the digest in one step
- `mvcc_gc_fed_keys`, `mvcc_gc_psync_refused`: the `MVCCSTATE KEY` items that the GC sent to the replication stream
  for plain replicas, and the partial syncs of plain replicas that the node refused because the stream does not have
  a GC change (a full sync then). The GC items go to the stream only when a plain replica is attached or can still
  continue with a partial sync from the backlog: the peers of a mesh ignore them
- `mm_publish_sent`, `mm_publish_received`, `mm_publish_copies`: the Pub/Sub messages of the clients of this node (in
  cluster mode also of its replicas) sent to the mesh or the peer clusters, the messages of other nodes published here, and the copies that this node dropped (note 16)
- Flow control (note 21): `mm_flow_control` (the config), `mm_flow_holding` (1 while the client writes wait),
  `mm_flow_lag` (1 while a link of this node lags), `mm_flow_lag_link` (the last link that lagged: `upstream host:port`
  or `replica ip:port`), `mm_flow_holds` (number of holds), `mm_flow_hold_ms` (total time of the holds),
  `mm_flow_postponed` (client commands that waited), `mm_flow_requests` (hold requests received from peers),
  `mm_flow_stalls` (links that got no ACK in 2 seconds), `mm_flow_max_lag` (the config `multi-master-flow-max-lag`),
  `mm_flow_link_lag_ms` (the largest apply lag of the links of this node now), `mm_flow_lag_reason` (`time` or `size`:
  the mark that the lagging link went above, `catchup`: a link in catch-up whose new units pass half of the units with
  ACK since its start; empty while no link lags), `mm_flow_time_lags` and `mm_flow_size_lags`
  (links that went above the apply lag mark or the size mark), `mm_flow_releases` (holds that a peer ended with a
  release before their 200 ms), `mm_flow_hold_clears` (times the node dropped the hold requests of its peers because
  flow control or multi-master went off; at most once for each switch), `mm_flow_hold_origins` (nodes that ask this
  node to hold now),
  `mm_flow_loading_peers` (peers that load their data now: no hold for their links), `mm_flow_resumes` (links that
  hold the writes again after they did not catch up, because their peer applies again), `mm_flow_catchups` and
  `mm_flow_catchup_links` (links that came back with a backlog and started a catch-up, and links in catch-up now; note
  21), `mm_flow_guards` (links that
  held the writes near the limit that closes them: `client-output-buffer-limit replica` or
  `rreplay-pending-max-entries`; in cluster mode also the frames that wait for a map of a peer cluster,
  `waiting_frames`), `mm_flow_relay_holds` and `mm_flow_relay_holding` (forward queues that held, and
  hold now, the input of the links that bring frames to relay, from 3/4 of `rreplay-pending-max-entries` to half of it
  while the queue drains: the frames wait in the query buffer instead of a drop and a full sync of the peer; in cluster
  mode also the frames that wait for a map of a peer cluster, for at most 3 seconds without a map that moves them),
  `mm_relay_waiting` and `mm_relay_waited` (frames of other origins of a removed upstream that wait now, and that
  waited, for room in the queues of the other upstreams), `mm_relay_source_skipped` (relayed frames not sent back to
  the upstream that sent them), `mm_flow_stalled_peers` (peers that are stalled now: no sign on any link of this
  node for 2 seconds; no hold for their links), `mm_flow_stalled_ids` (their origin IDs, at most 8, separated by
  commas), `mm_flow_peer_stalls` (peers that became stalled). The `master_<n>` line of an upstream has
  `replay_lag_ms` (the apply lag of its forward link)
- `mm_link_slices`: times that a peer link or a primary link stopped its input at the end of its time slice (20 ms for
  each turn of the event loop for all links) or of its batch budget; the rest applies in the next turn; a link has
  no share of the slice when the links before it in the same turn used it (one command, as the rewind of a late
  write of a hash field, can take longer than the slice), and a link that got no time goes first in the next turn. `mm_link_iteration_max_us`: the longest time of the
  links in one turn of the event loop (with the pending keys that apply at the start of a turn; wall time, so a stop
  of the host adds to it). `mm_link_iteration_max_rewinds`: the most key rewinds of the links in one such turn (work,
  not time; when one rewind takes longer than the slice, the next pending key waits for the next turn).
  `mm_link_turn_max_us`: the longest time of the links in one event loop turn, from the wake-up to the sleep (the
  file events and the links that go on before the sleep share one slice: a turn has about 20 ms of link input, not 40;
  this is wall time, so a stop of the host in a turn adds to it). `mm_link_turn_max_cmds`: the most commands of the
  links in one event loop turn (work, not time: a stop of the host makes the commands of a slice fewer, not more)
- `mm_ops_pending_keys`: keys with late string frames of an input batch that wait for the next turns of the event loop.
  The keys of a batch apply one at a time in the 20 ms slices; one key always applies whole, so a turn can take the
  time of one rewind of a key at `multi-master-ops-key-max-entries` (100 to 250 ms at 100000 entries). No newer input
  of a link applies before them; a client command applies the pending frames of its keys first (EXEC: the keys of its
  queued commands and its watched keys; a script: its declared keys, and each command of the script the keys of that
  command; a command that uses only the state of the server, such as LATENCY, SLOWLOG, CONFIG GET, CLIENT LIST, WAIT,
  SCRIPT EXISTS or FUNCTION LIST, applies none, so a monitor that polls them does not stop the event loop), and the GC
  and the epoch digest wait. A client command that can use any key (DBSIZE, SCAN, KEYS, RANDOMKEY, FLUSHALL, FLUSHDB,
  SWAPDB, SAVE, DEBUG, a module command without complete key specs, a command with movable keys), or an EXEC with
  such a command, waits until all
  pending frames applied, also of the keys on hold: they apply in the slices of the next turns, one key at a time, and
  the links start no new input until the command ran. So the command sees each frame that the node got before it, and
  no turn of the event loop applies all pending keys in one step (a monitor that polls DBSIZE or a client that
  iterates with SCAN does not stop the event loop; the command waits for about the time of the rewinds).
  `mm_ops_drain_waits` counts these waits. A script or a function call waits in the same way when a key that it did
  not declare has pending frames and its body can call such a command (`redis.call('DBSIZE')`, SCAN, KEYS, a module
  command without complete key specs). A script cannot wait in the middle, so the node checks the Lua body (or the library code of a function)
  one time before its first run with pending frames, and keeps the result for each cached script and function: the
  body cannot call such a command only if each `server.call()` or `redis.call()` (and `pcall`) is called at once with
  a string literal as the command name, of a command that cannot use any key (for a container command such as CLIENT
  or OBJECT, also with a string literal subcommand), and the body does not use `server` or `redis` other than as
  `server.<name>`, nor `_G`, `getfenv`, `setfenv`, `loadstring`, `load` or `debug`. Comments and strings do not count.
  Each other script waits (a command name in an argument such as `redis.call(ARGV[1], ...)`, a concatenation, an
  alias `local call = redis.call`, a script of another scripting engine). `DEBUG MM-SCRIPT-ANYKEY <code>` shows the
  result (1: the script waits). A script that cannot call such a command runs at once, also on its first run, and
  applies only the pending frames of its keys. So no branch of a script applies all pending frames in one step. A
  module can call such a command with `RM_Call()` in any callback, and the node cannot know it before the call: so
  while a module is loaded (not the static Lua engine; `mm_ops_keyspace_modules` counts them, a NOTICE in the log at
  the load), its timers and its threads with the thread-safe context lock wait before the callback or the lock until
  no pending frame remains (`mm_ops_module_waits`; `RM_ThreadSafeContextTryLock()` then fails with EBUSY and a later
  try gets the lock), and the node applies all pending frames before other work: no key stays on hold, and each
  client command that uses the data waits for the pending frames. So a module callback in such a command sees no
  pending frame, and another callback (cron, expire, eviction, a command without keys such as INFO) applies in one
  step at most the late frames that the links read in one event loop turn. The cost while frames are pending on a node
  with modules: a key with a long log gets one rewind for each input batch with late frames of it, and the clients
  wait about the time of the rewinds. A module that reads keys with the module API sees the pending frames as a
  client command does: `RM_OpenKey()` and `RM_KeyExists()` apply the pending frames of the key first (the rewind of
  one key), and `RM_DbSize()`, `RM_Scan()` and `RM_RandomKey()` apply all pending frames first, also in a keyspace
  notification of a write of a peer, where `RM_Call()` applies them too (a pending write of another key then applies
  inside that write). `mm_ops_module_reads` counts these reads that applied frames. A module command with complete
  key specs is a command with keys, as a native command: its key specs (or its first, last and step keys) have no
  INCOMPLETE or VARIABLE_FLAGS key spec and it has no `getkeys-api` flag. Called by a client, by a script or with
  `RM_Call()` (also in a keyspace notification), it applies only the pending frames of its keys and does not wait for
  the other keys; a key that it reads out of its key specs applies its own frames first, as above, so the command
  sees the final data of each key that it reads. A module command with the `getkeys-api` flag uses the keys that its
  getkeys callback gives, and waits as a command that can use any key when the callback gives none. A module command
  without key specs can use any key. A module that never reads all keys out of its own commands without complete key
  specs (no `RM_DbSize()`, `RM_Scan()`, `RM_RandomKey()`, and no `RM_Call()` of DBSIZE, SCAN, KEYS, RANDOMKEY,
  FLUSHALL, a module command without complete key specs or a command with movable keys in its keyspace
  notifications, server events, timers, threads, other callbacks and its commands with complete key specs) can
  declare it with `VALKEYMODULE_OPTIONS_MM_NO_ANYKEY` in
  `RM_SetModuleOptions()`, at the load or later: it does not count in `mm_ops_keyspace_modules` (a NOTICE in the log),
  so it does not put the node in this drain mode, and its timers and thread-safe context locks do not wait. Its reads
  of one key still apply the pending frames of the key. If such a module still reads all keys while frames are
  pending, the read sees all of them (they apply in one step, also the keys on hold, which can stop the event loop
  for a long time), the node logs a warning one time for the module, and `mm_ops_noanykey_breaks` counts it. Without
  the option a module counts as before. INFO does not wait: its `keyspace` section shows the data without the pending
  frames (`mm_ops_pending_keys` keys still have frames to apply)
- `mm_ops_held_keys`, `mm_ops_holds`: pending keys on hold now, and holds since the start. In a catch-up the late
  frames of a key with a long log (a rewind of more than 32768 newer entries) come in many input batches; the key
  keeps them pending until they pay for one rewind (64 newer entries for each frame), so the catch-up cost is linear
  in the lag also with a high or no `multi-master-ops-key-max-entries`. A hold ends when no frame of the key came for
  20 ms, after 500 ms, or when the links brought half of `rreplay-pending-max-entries` frames (at most 65536) during
  the holds (the ACKs of a link wait for the key). Newer input of the links applies before a key on hold; a client
  command on the key applies it first, as other pending keys
- `mm_lsdb_retired`: records of old origin IDs that the nodes retired (a start without data, a new
  `multi-master-origin-id`, or `MULTIMASTER FORGET`); `mm_cover_unsynced`: 1 after a start without data until the first full sync is done (the node
  claims no cover in this time); `mm_frame_clock`: the highest clock of an own write in the data (AUX `mm-frame-clock`, the
  `MVCCSTATE FRAME` records of the AOF). A load of a save of an older version without it takes the clock of the data
- `mm_ops_batches`, `mm_ops_batched`: input batches with late string frames, and the late frames that waited for the
  end of their batch (one rewind for each key); `mm_ops_scanned`: newer entries that late range writes and APPEND
  writes passed when they went in without a rewind (in a batch, these commutes stop at the cost of one rewind); `mm_ops_key_folds`: folds of a string key above
  `multi-master-ops-key-max-entries`; `mm_ops_folds_below_floor`: folds of a peer that did not apply because they are
  older than the GC floor of this node
- `mm_stream_last_ids`: the writes that this node keeps to give each stream the last ID of the clock order after an
  old `DEL` (note 24); the GC removes them
- `mm_ops_summed`: entries of the logs of partial writes that a full sync with merge applied or removed as one counter
  write for a run of counter writes of the same target
- `mm_ops_key_folds_direct`, `mm_ops_peer_folds_direct`: folds of this node and folds of a peer that kept the newer
  entries of a string log without a rewind (a string without a TTL whose newer entries are plain partial writes: the
  value at the clock of the fold comes from their undo records on a copy). Other folds undo the newer half of the log
  and apply it again (100 ms and more at 100000 entries)
- `mm_ops_rewinds_direct`: rewinds of a string without a TTL whose newer entries are plain `APPEND`, `SETRANGE` and
  `SETBIT` writes: the node undoes and runs them again on the value, without a command call for each entry (about
  0.04 us for each newer entry, before about 1.6 us). The value, the log and the AOF and replica records are the same
  as with the command calls (`DEBUG MM-OPS-REWIND-DIRECT 0` turns the direct path off, for tests)
- `mm_ops_batch_rewinds_direct`: rewinds of the late writes of one key that came in one input batch (a catch-up
  brings them so) and that are all plain `APPEND`, `SETRANGE` and `SETBIT` writes, as the newer entries of the log: one
  undo of the newer entries on the value, then all writes in clock order, with one `MVCCSTATE OPSREWIND` record of the
  late writes. They also count in `mm_ops_rewinds_direct`. Before, such a batch ran each entry again with a command
  call and wrote the new undo record of each newer entry to the AOF
- `mm_ops_rewind_records`, `mm_ops_rewind_replays`, `mm_ops_rewind_replay_errors`: with the AOF on, a direct rewind
  writes one record to the AOF whose size does not depend on the length of the log (`MVCCSTATE OPSREWIND`: the late
  write, or the late writes of a batch of the key, the number of newer entries and a check of the result), not the new
  undo record of each newer entry (about 140 bytes for each entry before, 14 MB at
  100000 entries). The AOF load has the same log and value, so it does the same rewind (a replay) and gets the same
  value and log. A replay error is a log in the AOF that is not the log of the node: the load drops the log of that key
  and logs a warning. The record goes only to the AOF: the replicas and the peers get the frame and do the rewind. A
  node writes the records of each entry as before while a slot export of the key or a background iteration runs, and
  while the AOF does not have all of the data (after a merge with changes, until the next AOF rewrite). A version
  before this record stops the AOF load at it, and a version that reads only records of one late write stops at a
  record of a batch: before a downgrade, run `BGREWRITEAOF` and wait for its end (the new
  base has the full logs). `DEBUG MM-OPS-DIGEST <key>` gives a hash of the log of a key, for tests
- `mm_ops_emits_skipped`: rewinds that did not build the record of their key and its log, because nothing receives it
  (the AOF is off, and no slot export or background iteration runs). The replicas and the peers get the frames, not
  this record
- `mm_ops_lazy_free_entries`: entries that the GC or a fold removed from the logs and that wait to be freed; the node
  frees them before each sleep of the event loop, at most 1 ms in each turn
- `mm_ops_lazy_frees`: tables of logs of partial writes and of GC marks (more than 64 entries) that went to the lazy
  free thread: a full sync of a plain replica frees its old logs and GC marks as a whole with the rule of its old data
  (`replica-lazy-flush`, always with `repl-diskless-load swapdb`), and a primary that turns multi-master off frees them
  with `lazyfree-lazy-server-del`. The logs of the keys that a flush removes follow the rule of the flush (`ASYNC`,
  `SYNC`, else `lazyfree-lazy-user-flush`; `lazyfree-lazy-server-del` for an `MVCCSTATE FLUSH` and a slot drop), and
  a flush of all databases also frees the GC marks as a whole. A large log (more than 64 entries) of a deleted or
  overwritten key follows the rule of the delete, as the value (`UNLINK`, `lazyfree-lazy-user-del`,
  `lazyfree-lazy-server-del`). The flush of a peer makes the entries of its logs old: a log that is all old goes in
  one step with `lazyfree-lazy-server-del` (here, else to `mm_ops_lazy_free_entries`)
- `mm_ops_old_checks`: the freshness checks of the removal of the old entries of a log after a replayed write of the
  full key or a replayed flush: one binary search on the clocks of each log, then a check of each element entry only
  where the clocks of its element decide
- `mm_ops_tie_breaks`: the shared tie-breaks of the entries of the logs (one for each origin, and one for each
  pending full write). The logs that the lazy free thread frees keep their tie-breaks until the thread is done.
  `DEBUG MM-OPS-CHECK` checks the count of each against the entries
- `mm_ops_slot_dropped_frames`: pending late frames (accepted while the node owned their slot) that the node removed
  without an apply after it lost the slot (a slot config update, an atomic slot migration): it deleted the keys of the
  slot, and an apply made the key again in a slot of another node. They go with `lazyfree-lazy-server-del`, at the
  next apply of the pending frames or with the slot drop of the MVCC state

With `latency-monitor-threshold` above 0, a multi-master node also records the time of its own steps in
`LATENCY LATEST` and `LATENCY HISTORY`, so a slow client reply shows the step that stopped the event loop:
`mm-eventloop` (the longest stop of one turn of the event loop: the whole turn, or for a turn with a step that polls the events itself, such as a load, a full sync with merge or a busy script, the longest time between two polls), `mm-eventloop-blocked` (the whole time of such a turn), `mm-link-input` (the input of the peer and primary links in one turn),
`mm-pending-slice` (the pending keys at the start of a turn), `mm-pending-client` (the pending frames that a client
command applies first), `mm-pending-module` (the pending frames that a read of the module API applies first), `mm-gc-cron` (the GC step, with its parts `mm-gc-replica-ops`, `mm-gc-replica-lists`, `mm-gc-feed`, `mm-gc-fold`,
`mm-gc-key-clocks`, `mm-gc-elems`, `mm-gc-lists`, `mm-gc-ops`), `mm-switch-cron`, `mm-epoch-cron`,
`mm-replication-cron`, `mm-content-cron`, `mm-flow-cron` (the other periodic steps), and `mm-merge-gap` (the time between two turns of the event loop in a full sync with
merge). Without multi-master these events do not occur.

Role output:

```bash
valkey-cli -p 6379 ROLE
valkey-cli -p 6380 ROLE
valkey-cli -p 6383 ROLE
```

`ROLE` of an active replica with more than one upstream is an array with one entry for each upstream:
`active-replica <host> <port> <state> <offset>` (one upstream: one flat entry). The state and the offset are known only
for a connected link (else `none` and `-1`). The offset has the units of `offset=` of the `master_<n>` lines: bytes
for the primary of the stream (`master_host`/`master_port` of `INFO replication`), a replay ID (clock in microseconds)
for the other upstreams. The shape of the reply does not change, because clients parse it; use `offset_unit=` of
`INFO multimaster` to know the unit.

Peers and origins as a typed reply (for tools; no parse of the INFO text):

```bash
valkey-cli -3 -p 6379 MULTIMASTER PEERS
```

`MULTIMASTER PEERS` is a read command (flags `loading` and `stale` as `INFO`; ACL `@slow @dangerous`, not `@admin`).
The reply is a map with two fields; integers are integers. RESP2 gives each map as a flat array of field/value pairs.
- `links`: one map for each `master_<n>` line, in the same order, with the same values (INFO and the command use one
  function): `host`, `port`, `state`, `active`, `origin`, `offset`, `offset_unit`, `last_io_seconds_ago`,
  `down_seconds`, `sync_in_progress` (1 while the stream link loads a full sync; 0 on a peer link),
  `replay_fullsync_required`, `replay_fullsync_requests`, `repair_pending`, `replay_last_sent`, `replay_last_acked`,
  `replay_backlog`, `replay_tx_frames`, `replay_rx_frames`, `replay_ack_frames`, `replay_pending_frames`,
  `replay_pending_dropped`, `replay_lag_ms`, `replicates_from_us`, `links_to_us`, `clock_offset_us`, `clock_rtt_us`,
  `mm_clock_sent` and the `mm_*_unsupported` flags. The fields have the meaning of the `master_<n>` fields above.
- `origins`: one map for each `mm_origin_<n>` line: `id`, `direct`, `clock`, `cover`, `age`, `digest`, `retiring`.

With `multi-master no` (no `active-replica yes` and `multi-master yes` in the config) `MULTIMASTER` and each of its
subcommands do not exist: the reply is the reply of upstream Valkey to a command that it does not know
(`ERR unknown command 'multimaster', with args beginning with: ...`), also in a transaction (`EXECABORT`) and from a
script or a module. A node of a cluster with the config that is not active (a replica) gives
`MULTIMASTER PEERS requires multi-master yes`, as `MULTIMASTER FORGET`. Example (node A of a mesh of 3, RESP3, shortened):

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

### Load an RDB of a node in isolation

The RDB of a multi-master node has its upstreams and the state of its links (`repl-master-N`, `repl-runtime-N`), and
`repl-masters.local` in its dir has the upstreams too. A server that loads a copy of the RDB connects to the peers of
that node. To load it without links, start the server with an explicit `replicaof no one` (in the config, or
`--replicaof no one` on the command line): the node then starts without upstreams, as after `REPLICAOF NO ONE` (log
"\"replicaof no one\" in the config: the node starts without the upstreams of ..."), and removes `repl-masters.local`
from its dir. The data, the key clocks and the other multi-master state of the RDB load as usual. Use a copy of the
files and a free port, and give the copy another `multi-master-origin-id` if it can join a mesh later. Check
`INFO replication` (`role:master`, no primary host) and `MULTIMASTER PEERS` before a further step. The rule applies at
each start while the line is in the config; `REPLICAOF ADD` at run time adds upstreams as usual.

```bash
cp /data/a/dump.rdb /tmp/evidence/dump.rdb
valkey-server --port 7851 --dir /tmp/evidence --active-replica yes --multi-master yes --replicaof no one
```

### Old origin IDs

A node that starts with a new origin ID leaves its old ID on its peers until the old ID is retired. While the old ID
stays, `INFO multimaster` on the peers shows:

- an `mm_origin_<n>` line with the old ID, `direct=1` or `0`, and an `age=` that grows (no frame and no heartbeat);
- `mm_mesh_closed:0` and `mm_cover_safe_clock:0`: the GC by progress stops, and tombstones go only by
  `mvcc-tombstone-max-age` (also the age after which the old ID goes by itself);
- `mm_lsdb_stable:0` if the old record of the ID still names its links.

The node retires its old ID by itself when it knows it (the file `mm-node.local` in its dir keeps the ID):

- A restart with its RDB and a new `multi-master-origin-id`: the retired record carries the highest clock of the frames
  of the old ID (AUX `mm-frame-clock` of the RDB). Each peer removes the old ID when its cover of it reaches that clock,
  so the frames of the old ID that a relay (a line or a ring) still holds arrive first. Until then the line of the
  old ID shows `retiring=1`. The clock is exact after a shutdown that saves; after a crash, frames of the old ID from
  after the last save are not in it.
- A start without its data (no RDB) and with `mm-node.local`: the peers remove the old ID at once.
- A start without `multi-master yes` in the config, and then `CONFIG SET multi-master yes`: the node takes the origin ID
  and the gen of a start with multi-master in the same dir. If the start loaded data of a multi-master node (an RDB,
  an AOF, also a copy of the RDB of another node), the node keeps the ID of `mm-node.local` (never the ID of a copied
  RDB) with the next gen, and nothing is retired. If the start loaded no such data, the node reads the old ID from
  `mm-node.local` and retires it as at a start (before T-447 the file got the new ID and the old ID stayed a member of
  the link state of the mesh, `mm_lsdb_stable:0`, for ever). After a `CONFIG SET dir` between the start and the
  enable, the node keeps the ID of the dir of its start and retires the ID of the new dir, as `CONFIG SET dir` does.
  The first `CONFIG SET multi-master yes` of the process writes `mm-node.local` and waits for the disk, as a start
  does. One call can set both, in any order: `CONFIG SET multi-master yes active-replica yes`. The rules between
  `active-replica`, `multi-master`, `multi-master-no-forward` and `multi-master-peers` use the values at the end of
  the call: the order of the names does not change the result, and a call that fails keeps all values.
- `CONFIG SET dir` to the dir of a node that is gone: the `mm-node.local` of that dir has the origin ID of the other
  node, and the file gets the origin ID of this node. The node retires the ID of the file (log "The new dir has the
  origin ID ... of another node"), with the clock of the frames of that ID that it has (its cover): each peer removes
  the ID when its cover of it reaches that clock. The data and the cover of this node do not change. Before T-450 the
  ID was not retired and stayed a member of the link state for ever. A process can retire more than one old ID (a
  start, `CONFIG SET multi-master yes` and each `CONFIG SET dir`).

A node that starts without its dir (no `mm-node.local`) can not know its old ID. Then remove it with
`MULTIMASTER FORGET <old-origin-id>` on one node: the retired record goes to all nodes with the link state, and each
node removes the old ID at once. The command also ends the wait of `retiring=1` (for example if frames of the old ID
were lost in a crash). It is refused:

- for the origin ID of this node;
- for a live origin: the link-state record of a node names it (a link to it is up), an upstream link of this node to it
  is up, or it sent a frame or a heartbeat in the last 10 seconds;
- for an origin that this node does not know (`Unknown origin`).

If the old ID runs again (a copy of the dir), its next link-state record replaces the retired one. `MULTIMASTER` is not
allowed in cluster mode: there each node removes the old ID at once (no relay).

## 9) Notes

1. There is no single global leader in MM mode; all masters are RW.
2. Replication is asynchronous. A client write does not wait for the other nodes.
3. After a partition, the nodes converge with LWW. A node that missed more than its backlog does a full sync with merge.
4. LWW uses the wall clock. Keep the clocks of the nodes in sync (NTP). A write on a node with a clock that is behind
   can lose against an older write of a node with a clock that is ahead. `mvcc_clock_ahead_frames` counts frames with
   a clock more than 1 second ahead of the local clock.
   A clock has a hard ceiling of 4611686018427387903 (LLONG_MAX / 2, far after any real time). A node refuses each
   clock above it, and also 0, a negative clock and a clock that is not a 64-bit number:
   - an `RREPLAY` frame (also a command of a batch frame) is refused as a frame with a clock that is not valid, with a
     log line `Invalid RREPLAY: the clock ... is not a valid MVCC clock`. It takes the path of each refused frame: the
     link closes before it, and a second refusal skips it and asks the sender for a merge. `mvcc_bad_clock_frames`
     counts these frames.
   - an RDB with such a clock (the AUX fields `mvcc-clock`, `mm-frame-clock`, `mm-gc-high`, `mm-ops-floor` and the
     key clocks) does not load: the log line `The RDB is not valid: the clock ...` names the field. The same is true
     for the RDB of a full sync or of a merge.
   - an AOF command (`MVCCSTATE` item, `MVCCRESTORE`, `MMOP`, `LISTOP`) with such a clock gets an error, and the load
     goes on as `propagation-error-behavior` tells.
   - `REPLCONF mm-data-clock`, `mm-clock` and the other cover and progress records of a peer with such a clock get an
     error or are not valid, and an element entry with such a clock is dropped.
   `mvcc_bad_clocks` counts all refused clocks. `DEBUG MM-CLOCK-RAISE` has no ceiling (tests only).
5. Commands that do not replicate between the nodes:
   - SWAPDB is rejected with `MMNOREPL`, also in a transaction, a script, a function or a module call.
     LWW orders writes per key, and a swap of two databases needs one order of all swaps on all nodes.
     Instead of SWAPDB, load the new data into new keys (or a new key prefix) and switch a pointer key that the clients read.
6. Function libraries replicate between the nodes. FUNCTION LOAD, DELETE and FLUSH go to the peers in RREPLAY frames, and FUNCTION RESTORE goes as its effect (FLUSH, then a LOAD of each library of the payload, in one frame).
   - The last LOAD or DELETE of a library name wins (LWW by clock). A FUNCTION FLUSH removes each library that is not newer than the flush.
   - Two libraries with different names can register a function of the same name (concurrent loads on two nodes). Then the library with the newer clock is active, and the other library is inactive: it is not in FUNCTION LIST, its code stays, and it becomes active again when the conflict goes away. All nodes get the same active libraries. A log line names each inactive library.
   - FUNCTION DELETE of an inactive library removes it on all nodes.
   - INFO multimaster: `mm_functions_inactive`, `mm_functions_deletes`, and `mm_functions_digest` (the same on nodes with the same libraries).
   - In cluster mode the libraries of a primary go to the owners of its slots in the peer clusters, as FLUSHALL. Load the libraries on each primary of a cluster, as without multi-master.
   - FCALL and EVAL replicate their effects as commands.
7. Plain read replicas of an MM node get its data, its expire deletes and its function libraries.
8. AOF (`appendonly yes`) keeps the MVCC state: the rewrite base has it, and the AOF gets `MVCCSTATE` records with the
   clocks of the keys that changed. After a restart from the AOF the node keeps its clocks, its origin ID and its
   upstreams. Each `SHUTDOWN` (also `SHUTDOWN NOSAVE` and SIGTERM: the AOF is written in each shutdown) ends the AOF
   with the mark of a clean shutdown (`MVCCSTATE SHUTDOWN`): the frame queues of the links, the progress state and the
   own replication ID with its offset and the position of the node in the stream of its primary, as in the RDB of a
   `SHUTDOWN`. A restart from an AOF that ends with this mark does no restart repair, a peer that kept running continues
   with a `PSYNC`, and the node continues the stream of its primary with a `PSYNC` (also with the default
   `aof-replication-offset no`: the mark has the offsets). The RDB base of an AOF rewrite has all key clocks for this. Before the node serves, it writes and fsyncs a record after
   the mark, so a crash later does not use the mark again. The node does a restart repair (`mm_restart_repair`) with its
   upstreams after a crash (`kill -9`, power loss), after a load that truncated the AOF (`aof-load-truncated`), with
   the AOF of another node (the origin ID of the mark is not the ID of `mm-node.local`), and after a `SHUTDOWN` while the
   AOF does not have the data of a merge with changes yet (before the AOF rewrite of that merge ends). An AOF rewrite
   makes a new base without the mark. An older Valkey version cannot load such an AOF.
   AOF write latency with `appendfsync everysec` (the same on a plain Valkey node; multi-master adds no cost here):
   after each background fsync, Valkey drops the page cache of the AOF file (`posix_fadvise(DONTNEED)`). When no write
   came during the fsync, the last block of the file is then not in the cache, and the next AOF write reads this block
   from the disk before it appends. The event loop stops for one disk read: `LATENCY HISTORY aof-write-alone` (and
   `aof-write`, `mm-eventloop`). Measured on an ext4 file system on LVM on a consumer NVMe disk: 5-6 ms for a write of
   300 bytes after an idle second; with a steady write load seldom (the last block is dirty again before the fsync
   ends). When other processes load the same disk, one AOF write can stop the event loop for 50 ms to 1 s, also
   without this read. Put the `dir` of the node on a disk with a low read latency that other processes do not load,
   and monitor `aof-write-alone`.
9. During a pause of the client writes (`CLIENT PAUSE WRITE`, a manual failover, a shutdown that waits for the
   replicas), a node does not change its data: the frames of its peers wait on their links and apply after the pause.
   A merge in cluster mode also waits. No write is lost, and the replication offset of the paused node does not change,
   so a failover can complete while the peers write.
10. Data that a node has before multi-master is on (or that it loads from an RDB without MVCC state) has no clock.
   The first link between two nodes does a full sync with merge (or a merge session, with the same keys). If both nodes have a key without a clock, all nodes
   keep the same value: the content gives the order. A hash, set, sorted set or path hash keeps the union of its elements; for an
   element on both nodes, the higher value (or score) wins. A key with a clock always wins against a key without one.
   A write that does not replicate (for example `DEBUG POPULATE`, or a module write without replication) makes a key
   without a clock on one node only. The convergence check (`mm_digest`) sees such a key without a TTL (content digest: a list, hash, set, sorted set,
   stream, path hash or string). Use `DEBUG DIGEST` on idle nodes to compare the data.
11. Lists and streams converge by element, also for concurrent writes on different nodes:
   - Each list element has an ID. A list write goes to the peers as `LISTOP` (insert, delete or set by ID), so concurrent pushes, pops and edits on two nodes keep all elements and give the same order on all nodes.
   - The convergence check (`mm_digest`) also compares the element IDs of each list, so two nodes with other elements in a list (a lost delete) get a divergence. The repair (`mm-divergence-repair yes`) then removes an element of the full-key write (RESTORE, COPY, a merge) that the other node removed (`mm_list_merge_removed`). The check does not compare the values of the elements.
   - Each stream entry is an element with a clock. An automatic ID (`XADD key *` or `ms-*`) of a node has the stream tag of the node in the low 32 bits of the sequence number (`mm_stream_tag` in INFO multimaster), so two nodes never make the same ID. An entry of another node with a lower ID goes into its place by ID (`mm_stream_inserts`).
   - A trim (`XADD` with `MAXLEN` or `MINID`, and `XTRIM`) and `XDEL` go to the peers as `XDEL` of the IDs that they removed. A trim on one node does not remove entries that it did not see.
   - The consumer groups (`XGROUP`, `XREADGROUP`, `XACK`, `XCLAIM`, `XAUTOCLAIM`) stay on the node and its plain replicas. Each node has its own groups. A group whose last delivered ID is above an entry that comes later from another node gets that entry again (at-least-once delivery): its last delivered ID moves back to before the entry.
   - `XSETID` from a peer is applied only if it moves the last ID up, and a client `XSETID` cannot make the last ID lower (see note 24). A `DEL` of a stream that is older than an entry of another node keeps that entry. It also keeps the consumer groups that the node made after the `DEL` (each `XGROUP CREATE` keeps a clock, `mm_stream_group_clocks` in INFO multimaster), and removes the older groups. A `RESTORE` of a stream (also the `RESTORE` that a `RENAME`, `COPY` or `MOVE` of a stream on another node sends) that is older than writes of the stream on this node keeps the newer entries, the newer `XDEL`, the last ID of the newer writes if it is higher, and the groups that the node made after the `RESTORE` (the groups of the `RESTORE` with other names stay). `XGROUP CREATE` also sends the stream key to the peers (an empty stream if the key does not exist), so the key of a newer group stays on all nodes.
   - Two nodes with the same stream tag (the first 8 hex characters of their origin IDs) are logged, and `mm_stream_tag_conflicts` counts them. Set another `multi-master-origin-id` on one of them.
   - A node of an older version sends trims as `XTRIM` or as `XADD` with `MAXLEN`. The node that gets such a frame applies it and sends the full value of the stream (`mvcc_sequence_repairs`). Upgrade all nodes.
12. Partial writes: INCR, INCRBY, DECR, DECRBY, INCRBYFLOAT, INCREX, APPEND, SETRANGE, SETBIT, BITFIELD, PFADD, PFMERGE, HINCRBY, HINCRBYFLOAT, ZINCRBY and ZADD INCR go to the peers as the operation (`MMOP <key> <ts> <origin> <command> <args>`), not as their result. Each node applies all operations of a key (or of a hash field, a sorted set member) in the order of their clocks, so no update is lost and all nodes get the same value: concurrent INCR on two nodes give the full total, concurrent APPEND keep all parts. A full write (SET, DEL, HSET of the field, an expire) replaces the operations that are older than it; the operations that are newer than it are applied on its value.
   - INCREX without options other than BYINT or BYFLOAT goes out as INCRBY or INCRBYFLOAT. INCREX with NX, XX, LBOUND, UBOUND, SATURATE or a TTL option is applied in clock order with the other operations of the key; its TTL goes out as an absolute time (PXAT), so all nodes set the same TTL. INCREX with a TTL that is already in the past deletes the key, and this delete goes to the peers as a full write.
   - The reply of a command is the value on the node at that time. Two nodes can give the same reply to INCR at the same time (each node did not see the increment of the other yet). Do not use INCR on more than one node to make unique IDs: use owned keys or `MMNEXTID` (note 17).
   - Each node keeps the operations of a key until the tombstone GC passes them (`mm_ops_keys`, `mm_ops_entries` in INFO multimaster). An operation that comes after newer operations makes the node undo the newer operations and apply them again (`mm_ops_rewinds`). For a hash field or a sorted-set member only the operations of that element are undone; a rewind of the full key (the operation made or expired the key, or a newer operation failed) sends the full key and its log to the AOF and the replicas (`mm_ops_key_rewinds`). The cost of a write of a field or a member does not depend on the operations of the other elements of the key. Counter writes (INCR, DECR, INCRBY, DECRBY, HINCRBY) commute: a late counter write is added to the value without undo when the newer operations are also counter writes (`mm_ops_commuted`), so a hot counter on all nodes costs no more than on one node. HyperLogLog writes (PFADD, PFMERGE) commute in the same way with each other (`mm_ops_commuted`): a late PFADD on a hot HyperLogLog does not undo the newer PFADD writes, and only the first entry of a run of HyperLogLog writes keeps the old value (12 KiB for a dense HyperLogLog), the other entries keep only their elements. After each HyperLogLog write the value gets a canonical form that depends only on its registers (sparse with the fewest opcodes if it fits in `hll-sparse-max-bytes`, else dense), so all nodes have the same bytes: set the same `hll-sparse-max-bytes` on all nodes. An operation that is older than the last full write is lost (`mm_ops_lost`). While a peer is down the GC does not remove operations, so the logs of keys with many partial writes use memory (about 72 bytes for an INCR, 97 bytes for an HINCRBY, 120 bytes for a ZINCRBY, 130 bytes for an APPEND) until the peer is back. Above `multi-master-ops-max-entries` (default 10000000) a node folds the logs of the keys with the most entries until the logs hold 90% of the limit: a fold is a write of the full key at the clock of the newest entry of its log, and all nodes apply it (`mm_ops_folds`, `mm_ops_folded`). A partial write that is older than the fold and comes later is then lost on all nodes, as after a SET (`mm_ops_lost`): set the limit higher than the partial writes of the longest expected outage. A late operation undoes the newer operations of its key and applies them again (about 1 to 2 microseconds for each operation), so `multi-master-ops-key-max-entries` (default 100000) bounds the log of one string key (the log of a hash or a sorted set is not folded: a late write of an element undoes only the entries of that element): above it the node folds the older operations of the key into a write of the full key at the clock of the newest folded operation and keeps the newest half of the limit (`mm_ops_key_folds`). A late operation of the key that is older than the fold is then lost on all nodes. A fold of a peer that is older than the GC floor of a node does not apply on that node (`mm_ops_folds_below_floor`): the node already has all operations up to its floor. A link applies its frames in time slices of 20 ms for each turn of the event loop, and the late frames of one input batch apply with one rewind of each key (`mm_ops_batches`, `mm_ops_batched`); a batch ends when its rewinds cost about 65536 operations (`mm_link_slices` counts the slices), and the keys of a batch apply one at a time in the slices of the next turns (`mm_ops_pending_keys`), so a node that catches up after a full sync or a stall still answers its clients. The late frames of a key with a long log that come in many batches wait on hold until they pay for one rewind (`mm_ops_held_keys`), so the catch-up cost is linear in the lag also without a key bound. One rewind of one key does not stop: a lower `multi-master-ops-key-max-entries` gives shorter stops. The highest GC cutoff of a node is its GC floor (`mm_ops_gc_floor`, kept in the RDB and the AOF): the GC put the older operations in the values, so a full sync with merge applies again only the operations that are not older than the higher floor of the two nodes. A node that knows no other member of the mesh (it starts alone and joins later) does not move its floor by the cover of its own clock (`mm_cover_safe_clock:0`), so its floor does not hide the older operations of the peer in the merge. For the same reason a node without peers removes tombstones and operations only by age (`mvcc-tombstone-max-age`).
   - All nodes of a mesh must run a version that knows MMOP. A node of an older version sends these writes as their result, and the last write wins. A node of an older version closes the link on an MMOP that it does not know (INCREX) or on a log of a newer encoding version: upgrade all nodes before the clients use INCREX. A node of an older version also closes the link on a field TTL write that goes out as `HPEXPIREAT` or `HPERSIST` without the values (note 24).
13. A write that computes a key from other keys (RENAME, COPY, MOVE, SUNIONSTORE and the other STORE commands, SORT STORE, BITOP) goes to the peers as its result: a RESTORE of each written key (or a DEL), so all nodes get the same value, also if a source key has a concurrent write on another node. SMOVE goes as SREM and SADD of the member. A RENAME or a STORE of a large key sends the full value of the key.
14. The clock skew check (`mm_clock_skew_us`, `mm-max-clock-skew`) uses only the part of the skew that the samples prove: each sample is moved to 0 by half of its round trip time. A link with a queue or a busy node does not give a false skew.
15. Reply blocking (`bio-aof-offload-enabled yes` with `appendonly yes` and `appendfsync always`) holds the replies of
   a node until their AOF records are on disk, and a BIO thread writes and fsyncs the AOF. INFO multimaster
   `mm_aof_reply_blocking` shows the mode of a node, and `mm_aof_offloaded_flushes` counts the AOF writes of the BIO
   thread:
   - `on`: each multi-master node, also a standalone node with an upstream (each node of a mesh), and a primary in a
     cluster. A read of a key with a write that is not on disk waits too. The ACK of a frame of a peer waits for the
     fsync, so the peer keeps the frame in its queue until then. The frames of the node on its forward links and its
     replication stream wait until its writes are on disk. The held replies and the writes that are not on disk stay
     tracked when the node adds an upstream, at a PSYNC and at a full sync with merge (the node keeps its data). After a
     merge the node holds all replies until the AOF rewrite of the merge ends: the merged keys are on disk only then.
   - `sync`: a replica of a cluster, a plain replica, and a node with an upstream and `multi-master no`. It writes and
     fsyncs the AOF before its replies, without the BIO offload. Durability is the same.
   - `off`: reply blocking is not configured.
   The offload gives more throughput when the fsync of each node does not wait for other fsyncs on the same disk: on one
   disk a pair of nodes with `appendfsync always` can be slower with it than without it.
16. Pub/Sub: a message that a client publishes on a node (PUBLISH, SPUBLISH, also in a transaction or a script) goes
   to the subscribers of each node of the mesh and of their plain replicas, once on each node. It goes as `MMPUBLISH`
   on the links, with the origin ID, the process of the origin and a sequence number; a node drops a copy that came on
   another link. The message is not queued: a node that has no link at that time does not get it (at most once, as a
   Pub/Sub message of a cluster node that is down). Each node publishes the messages of one node in the order of that
   node: a message that comes after a newer message of the same node (on a slower link, while the link state changes)
   is dropped. A message is not ordered with the writes of the transaction or script that published it. In cluster mode the
   cluster bus sends a message to the nodes of its own cluster, and the primary of the node that published it (the node
   itself, or the primary of a replica) sends it as `MMPUBLISH` on one link to each peer cluster: PUBLISH to one node of
   the peer cluster, SPUBLISH to the owner of the slot of the channel. That node publishes it on its own cluster bus and
   does not send it on. Thus each node of each cluster gets the message once, also at most once (no queue, no ACK: a
   message sent while the link to a peer cluster is down, or while the map of the peer cluster is old, is lost). A node
   of an older version does not get the
   messages (logged once for each link). A command without the WRITE flag that changes a value (PFCOUNT updates the
   cached cardinality of a HyperLogLog) goes only to the plain replicas of the node, as upstream, not to the peers.
17. Unique values from more than one node (see note 12): two opt-in ways.
   - Owned keys: set `multi-master-owned-keys` (glob patterns, for example `id:* seq:*`) on all nodes, `multi-master-key-owner self` on one node (the owner) and `multi-master-key-owner <host>:<port>` of the owner on the other nodes. In cluster mode the value on the other clusters is the entry of `multi-master-peers` of the owner cluster, and the owner of a key is the primary of its slot in that cluster. A node that is not the owner sends each write of an owned key to the owner (a connection with `primaryuser`/`primaryauth`) and replies with the reply of the owner: INCR gives unique and consecutive values. If the owner is not reachable, or gives no reply in `multi-master-owner-timeout` milliseconds (default 5000), the client gets `-MMOWNERDOWN` or `-MMOWNERTIMEOUT` (the command can have run on the owner). A write of owned keys in MULTI, a script, a function or a module call on a node that is not the owner, and a command with owned and other keys, get `-MMOWNER`. Reads use the local value. To move the owner, stop the writes on the old owner, wait until the new owner has its writes, then change `multi-master-key-owner` on all nodes. `mm_owner_conflicts` on the owner counts writes of owned keys from other nodes (a configuration that is not the same on all nodes).
   - `MMNEXTID <key>`: an ID from the counter of this node in the hash `<key>` (field: the stream tag of the node, 8 hex digits): `counter * 2^32 + tag`. Always available on a multi-master node, also without a link; unique, but not consecutive. It goes to the peers as `HINCRBY` of the field of the node. It gives an error when another origin has the same stream tag (`mm_stream_tag_conflicts`). With `multi-master no` in the config it does not exist, as on upstream Valkey (`ERR unknown command 'mmnextid', ...`), and it changes no data.
18. Automatic mesh (`multi-master-auto-mesh yes`, standalone mode only). Each node keeps a table of the members (one entry for each origin ID, state member or removed, with a last-writer-wins clock) in `mm-mesh.local` in its `dir`, and sends it on its forward links one time each second (`INFO multimaster`: `mm_auto_mesh_members`, `mm_auto_mesh_removed`, `mm_auto_mesh_<n>`).
   - Join: `MULTIMASTER ADD` of one node of the mesh on the new node, or of the new node on one node of the mesh.
   - Leave: `MULTIMASTER REMOVE <host> <port>` of a node on one node removes it on all nodes, also on nodes that are down at that time (when they connect again). The removed node removes its upstreams and does not come back by itself, also after a restart with a new origin ID (no RDB): a member at the address of a removed node with an older clock is removed too. `REPLICAOF NO ONE` on a node removes the node from the mesh.
   - Join again: `MULTIMASTER ADD` on the removed node, or of the removed node on a node of the mesh. A new node at the address of a removed node joins in the same way.
   - A node that gets a new address (a new IP after a restart, `replica-announce-ip`, a new port) sends it on its links, and the other nodes move their upstream to the new address.
   - All nodes must reach the address of each node: the `replica-announce-ip` of the node, else the local address of its links. Set the same value of `multi-master-auto-mesh` on all masters. A node with `no` ignores the table.
19. Each node must have its own `dir`. A multi-master node keeps its origin ID in `mm-node.local` in its `dir` (first line; the second line `gen <n>` counts its processes) and locks this file. The node writes its state files (`mm-node.local`, `repl-masters.local`, `mm-mesh.local`) with an fsync in a background thread, so a slow disk does not stop the event loop; only the write of `mm-node.local` at the start waits for the disk (before the node takes connections), so the gen of the process is on the disk before a link; the writes occur in order, each one in the `dir` of the time of the change, and a shutdown waits for them. A second multi-master node with the same `dir` does not start ("The dir of this node is used by another multi-master node"), and `CONFIG SET dir` or `CONFIG SET multi-master yes` with such a `dir` gives an error. A `dump.rdb` with another origin ID than `mm-node.local` (a copy of the RDB of another node) gives its data, but the node keeps its origin ID, does not take the upstreams, the replay queues and the replication ID of the RDB, repairs from its own upstreams as after a crash (merges), and logs "The RDB has the multi-master state of another node". With `multi-master-origin-id` set, the node takes the RDB as its own.
20. Before production use, test the deployment (passwords, TLS, ACL, network and persistence) in a test environment.
21. Flow control (`multi-master-flow-control yes`, the default). A node holds the writes of its clients while one of its
    links to a peer lags: the frames without ACK of an upstream are half of `rreplay-pending-max-entries` or more, or
    the bytes of the stream that a peer replica did not get yet are half or more of the smaller of the
    `client-output-buffer-limit replica` soft limit (else the hard limit) and `repl-backlog-size`, or the apply lag of the link is `multi-master-flow-max-lag` ms
    or more (default 500). The apply lag is the age of the oldest frame without ACK of an upstream, or of the oldest
    bytes of the stream that a peer replica did not acknowledge (a multi-master replica sends `REPLCONF ACK` each 10 ms
    while it applies the stream, capability `mm-ack`), or, if that is more, the time that the peer needs for all of
    them at the rate at which it applied the units of that link. When this node has two links to a peer (the peer is
    its replica and its upstream), the lower apply lag of the two counts: they carry the same writes. A few writes that are slow to apply, as `ZUNIONSTORE` or
    `SUNIONSTORE` of large keys (they go to the peers as `RESTORE` of the full value), make a large apply lag with few
    frames, and many writes that a peer applies slower than they come make a large lag before the oldest one is old:
    without the time mark, the writes of the other nodes became visible on the peers 8 to 20 seconds late. A lower
    value gives a lower lag and less write throughput under such a load; on links with a long round trip, keep it well
    above the round trip.
    The commands that can write wait (`blockPostponeClient`, the clients get no error) and run when the link is below
    half of each mark; a slot import waits in the same way.
    The node asks its peers to hold for 200 ms at a time, each 50 ms (`REPLCONF mm-hold` on its forward links, `+MMHOLD`
    on the forward links of its peers to it). A request has the origin ID of the node that lags and a sequence number:
    the peers relay each new request once (at most 8 hops) and ignore copies and older requests, so all writers of the
    mesh slow down to the speed of the slowest link. When the link catches up, the node sends a release (a request with
    ttl 0): the peers end the hold for that node at once. Reads, the frames of the peer links and all commands of the
    primary link do not wait, also the deletes that a node sends as is in its stream (`UNLINK`, `DEL` or `HDEL` of an
    expired or evicted key or field): before, such a delete waited in the stream of a node that held, the frames and
    ACKs of the stream after it waited too, the links to that node lagged, and the hold kept itself until each link
    stopped to hold after 2 seconds (a stall of 1 second of one node held the writes of the whole mesh for 2.5 to 5
    seconds, with expiring keys). Now a short stall of one node holds the writes of the mesh only for the stall (from
    the time mark on) and about one round trip. A link
    that gets no ACK for 2 seconds while it has frames for the peer (a stopped peer) stops to hold the writes
    (`mm_flow_stalls`, log "does not catch up") until it is below half of each mark; then the old limits apply
    (`MMQUEUEFULL`, output buffer limits). A node that relays writes to the stopped peer can hold for 2 seconds more. So a client write
    gets `MMQUEUEFULL` only for a primary link that does not catch up. Without flow control, a write load higher than a
    link can send fills the output buffer of the replica link or the replay queue: the link closes, the backlog is not
    sufficient, and a full sync with merge follows. A node with an older version answers `REPLCONF mm-hold` with an
    error: the node logs it once, does not send it on that link again, and shows `mm_hold_unsupported=1` in the
    `master_<n>` line of that upstream. An older node ignores the origin of a request and a release: it holds for the
    200 ms of the request. A peer replica of an older version (no capability `mm-ack`) is checked only by its size.
    A node that loads its data while its links are up (`DEBUG RELOAD`, `DEBUG LOADAOF`, the load or the merge of a
    full sync) does not read the frames of its links until the end of the load. It tells its direct peers each 500 ms
    (a release with the pair `mm-hold-load <ms>`, or a third field on `+MMHOLD`), for all of a full sync (the load of
    the RDB and the merge after it), and again at the end. A peer does not hold the writes for its links to a node that
    loads (`mm_flow_loading_peers`): such a link stops to hold at once, as a link that does not catch up, and the node
    catches up after the load without a hold. Only a link near the limit that closes it (3/4 of
    `rreplay-pending-max-entries` or of the replica output buffer limit) holds the writes while the notices come, so the
    clients wait and get no `MMQUEUEFULL`. Without a notice for 2 seconds the load of that peer ends for its peers, and a
    peer that sends nothing (stopped) does not hold the writes. A peer that gives no sign on any link of a node for
    2 seconds (no ACK, no `+MMAPPLIED`, no reply, no request, no load notice) is stalled for that node
    (`mm_flow_stalled_peers`): all links to it stop to hold at once, also a link that gets writes only later. The node
    tells its peers each 500 ms in its requests (the pair `mm-hold-stalled <IDs>`, or the field `stalled=<IDs>` on
    `+MMHOLD` for a peer with the capability `mm-hold-stall`), so their links to that peer do not hold for 2 more
    seconds. A stalled peer that gives a sign again is not stalled. So a stopped peer holds the client writes of the
    mesh once, for at most about 2 seconds.
    A link that comes back with a backlog is in catch-up: a link that connects again (a forward link, a partial sync of
    a peer replica), a link to a peer that was stalled, or a link that did not catch up and whose peer sends ACKs again
    (`mm_flow_resumes`). The backlog of a cut or a stall can take the link many seconds (10-30 s on a lossy WAN link
    after a cut of 25 s). In catch-up a link above a mark holds the writes only while the own units that came after the
    start of the catch-up (own frames, or bytes of own writes in the stream) are more than half of the units that the
    peer acknowledged since the start; own units while the link is below its marks do not count. Frames of other
    origins that come after the start (a relay, or the frames that the node applies and sends on in its stream) are
    backlog of their origins, and their origins hold their own writes. So the writes get about half of the
    rate of the link in short holds (a write waits for some ACKs, not for the catch-up), the backlog goes down by at
    least the other half, and the catch-up ends at the latest when the peer acknowledged twice the units of the start. When the units of the start have their ACK
    and the link is below half of each mark, the catch-up ends and the marks apply again. A forward link in a closed
    mesh (it carries only the frames of this node) holds only the writes of this node and sends no hold request; the
    stream to a peer replica (it carries the writes of all origins) and the forward link of a node that relays hold
    the mesh. A catch-up that holds and gets no ACK for 2 seconds after its start or after its last ACK, or whose peer
    is stalled or loads, stops to hold as above (a link that comes back after a cut of more than 2 seconds waits for the
    first ACK of the new link and is not a stall; before T-448 each heal logged "does not catch up" and counted a
    stall). The guard near the limit that closes a link, the queue limits and the relay hold do not change. INFO:
    `mm_flow_catchups`, `mm_flow_catchup_links`, `mm_flow_lag_reason:catchup`; log "came back with a backlog" and
    "catches up again".
22. Expires. Each node expires keys itself at the absolute TTL of the key. An expire is a delete of the key at the time
    of the TTL: the writes from before the TTL go, the writes after it stay (all types). A node that expires a key
    sends the expire to its peers (`MMEXPIRED <key> <ms>` in an RREPLAY frame), so a peer that has a later TTL (from a
    TTL write that was still on its way) deletes the same writes: the earliest expire of all nodes wins. A TTL write that
    makes the TTL later and arrives at a node after its expire time is lost on all nodes, if it is from before the TTL.
    A TTL write from after the TTL stays: the next write that makes the key gets that TTL on each node, also on the
    node where a client wrote the key (the TTL of a key is the TTL of its last TTL write). A TTL write that arrives
    after newer writes of other nodes expires the key at once, before these writes. A node that applied all frames from
    before the TTL from each peer (a full mesh with heartbeats) sends no frame, because all nodes then expire the key
    in the same way. INFO multimaster: `mm_expire_sent`, `mm_expire_skipped` (no frame), `mm_expire_received`,
    `mm_expire_split` (an expire that kept newer writes). A node of an older version closes the link on `MMEXPIRED`:
    upgrade all nodes of a mesh together.
23. A plain replica of a multi-master node keeps the list IDs of its primary. If multi-master goes off on the primary,
    the primary removes its list IDs (with `lazyfree-lazy-server-del` in the lazy free thread) and sends
    `MVCCSTATE LISTCLEAR ALL` to its replicas, which remove theirs too (with `lazyfree-lazy-user-flush`). If
    multi-master is on again, the replicas take the new list IDs from the writes of the primary. A replica of an older
    version answers an error to this item (it logs the error and goes on with `propagation-error-behavior ignore`, the
    default): upgrade the replicas with their primary.
    A replica applies the frames of its primary itself, with the rules of its primary (`mm_rules`): the RDB of a full
    sync has the AUX field `mm-rules` (also the RDB of a replica, for its own replicas), and the primary sends
    `MVCCSTATE RULES 0` or `1` to its replicas when multi-master goes off or on. Thus a plain replica of a multi-master
    node applies the multi-master rules (for example the TTL part of an old `RESTORE`, note 24), and a replica of an
    active replica without multi-master applies the frames as before. An active replica without multi-master applies the
    frames as before also when it is a replica of a multi-master node. A replica of an older version answers an error
    to `MVCCSTATE RULES` and applies the frames as before: upgrade the replicas with their primary.
    Each RDB and each AOF base has all key clocks: the RDB of a replica, of a `SHUTDOWN`, of an AOF rewrite and of a
    full sync, and also an RDB snapshot (BGSAVE, SAVE, save points) of a multi-master node. `mvcc-rdb-clock-max-entries`
    is deprecated and has no effect (the config is accepted, so an old config file starts; INFO
    `mvcc_rdb_clock_entries_dropped_last_save` stays 0). An older version kept only the newest key clocks in a snapshot
    of a multi-master node: after a restart from it (a crash, `kill -9`, `SHUTDOWN NOSAVE`) the restart repair merged
    only the keys with writes after the save, so the older keys stayed without a clock, and the digest of the node
    stayed different from its peers with the same frames and the same data (`mm_status:diverged`) until a repair of the
    divergence (`mm-divergence-repair`, on by default). After a clean restart a node continues with a partial sync to
    its primary (note 29). A replica has no restart repair and
    can continue with a partial sync after a restart from its RDB or AOF, so each key needs its clock there: else a
    stale frame that the primary relays applies on the replica. Cost: the key clocks go in AUX fields `mvcc-kc-<n>` of
    about 64 KB, each compressed as one value (with `rdbcompression yes`): about 15 bytes for each key clock with its
    tie-break (the older format with two AUX fields for each key clock: about 130 bytes), and the save
    uses 16 bytes of memory for each key clock (as a full sync). The replica keeps these clocks in memory also without
    this rule. A load reads both formats. A multi-master replica sends `REPLCONF capa mm-kc`; the RDB of a full sync to
    a replica without it (an older node or a plain replica) has the older format, so a rolling upgrade keeps the key
    clocks. An RDB file of this version on disk needs this version or newer to load its key clocks.

24. Conditional writes. A write with a condition goes to the peers only if it changed the data on its node, and each
    peer applies it as the plain write, because the origin applied it: `SETNX` as `SET`, `MSETNX` as `MSET`, `SET` and
    `MSETEX` without `NX`, `XX`, `IFEQ` or `IFNE`. Another node can have another value, so the condition can give
    another result there. `MSET`, `MSETNX` and `MSETEX` are a write of each key, and each key wins or loses by its own
    clock.
    - The TTL of a string key is the TTL of its newest TTL write. A `SET` or `MSETEX` with a TTL, or without `KEEPTTL`
      (no TTL), that is older than the value of the key but newer than its last TTL write, still sets the TTL of the
      key. Thus a newer `SET ... KEEPTTL` keeps the same TTL in each order of the frames. Such a write that is also
      older than the last TTL write changes nothing, and counts as a stale frame (`rreplay_stale_relayed`).
    - `RESTORE` of a string has the same TTL rule, with `ABSTTL` or with a TTL from the time of the write (`0` is no
      TTL; `IDLETIME` and `FREQ` stay local). This includes the writes that go to the peers as `RESTORE ... REPLACE
      ABSTTL`: `RENAME`, `COPY`, `MOVE` and the other derived writes. A peer applies `RESTORE` without `REPLACE` as
      `RESTORE ... REPLACE`, because the origin applied it; an older `RESTORE` still loses to a newer value.
    - A `DEL`, `UNLINK` or flush that is older than the value of a string key, but newer than its last TTL write (a
      newer `SET ... KEEPTTL` came first), removes the TTL of the key: in clock order the key had no TTL to keep. A
      write of another type that loses to the string key does not change its TTL.
    - `HSETEX` with `KEEPTTL` goes to the peers as `HSETEX` of each field with the TTL that the field has after the
      command (`PXAT`, or no TTL): another node can have another TTL for the field, and a write of the value sets
      the TTL of the field.
    - A field TTL write (`HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HPERSIST`, `HGETEX` with a TTL option)
      goes to the peers as `HPEXPIREAT` or `HPERSIST` of the fields that have the resulting TTL, without the values.
      Its clock is the TTL clock of the field, apart from the clock of the value: a partial write of the field
      (`HINCRBY`, `HINCRBYFLOAT`) that is older than the field TTL write and comes later is not lost, and the field
      keeps the TTL of the newer TTL write. A field TTL that ends before the clock of an older partial write does not
      expire the field for that write; the field gets the TTL of the TTL write in clock order. A write of the value
      that is newer than the field TTL write replaces it. A node of an older version closes the link on such a
      frame: upgrade all nodes of a mesh and their replicas together (note 12).
    - `XSETID` cannot make the last ID of a stream lower on a multi-master node: the error is "The ID specified in
      XSETID is smaller than the last ID of the stream (multi-master)", so `XSETID` only moves the last ID up on all
      nodes. The AOF and a primary link apply `XSETID` as upstream. `XSETID` also sends the stream key
      (`MVCCXADD <key> 0-0 0`, as `XGROUP CREATE`), so a `DEL` that is older than the `XSETID` keeps the stream (empty
      if it has no newer entry) with its last ID on all nodes. A peer gives the clock of an `XSETID` to the key also
      when the `XSETID` does not move the last ID up, so the nodes have the same `mm_digest`.
    - The last ID of a stream is the last ID of the clock order of the writes, in each order of the frames: after a
      `DEL` that is older than newer entries (applied in place) it is the highest ID of the `XADD` and `XSETID` writes
      that are newer than the `DEL`, and an `XADD` that is older than a newer `XDEL` of its entry still makes the
      stream and moves its last ID up. Each node keeps these writes for each stream until the GC removes them
      (`mm_stream_last_ids`). The last ID is in `mm_digest`; the entries-added counter and the max deleted entry ID
      are local to each node, as the consumer groups. A plain replica gets the same last ID as its primary (note 23).
    - A node of an older version applies the conditions again and can keep another value: upgrade all nodes of a mesh
      together.
25. ACK of a frame and WAITAOF. A node sends the ACK of a frame of a peer only when the frame is durable by its own
    AOF policy; until the ACK, the peer keeps the frame in its replay queue and sends it again after a lost link or a
    restart of the node:
    - `appendonly yes`, `appendfsync always`: after the AOF write and fsync of the frame.
    - `appendonly yes`, `appendfsync everysec`: after the background fsync of the frame (about 1 s, up to 2 s on a busy
      disk). A crash of the host does not lose an ACKed frame.
    - `appendonly yes`, `appendfsync no`: after the AOF write of the frame. The node does no fsync, so the frame is in
      the page cache of the kernel: a `kill -9` of the node does not lose it, a crash of the host can (the same as the
      client writes of the node with `no`).
    - `appendonly no` (also while the first AOF rewrite of `CONFIG SET appendonly yes` runs): after the frame applied.
      The node has no durability to wait for; a restart gets the data again with a full sync.
    The node tells the peer as `+MMAPPLIED <count>` that frames applied while their ACKs wait for the AOF. The flow
    control of the peer (note 21) counts the apply lag and the size of the link, and `MMQUEUEFULL`, only with the frames
    that did not apply, so the wait for the fsync does not hold client writes. The replay queue keeps the frames until
    the ACK: with `everysec`, `rreplay-pending-max-entries` must hold about 2 s of the writes of the peer on the link;
    when the queue cap drops sent frames before their ACK, a lost link then needs a full sync with merge. A node of an
    older version ignores `+MMAPPLIED` and counts the frames until the ACK.
    `WAITAOF <numlocal> <numreplicas>` on a primary counts a multi-master replica when the writes of the primary up to
    the offset of the call applied on the replica and are fsynced in its AOF (`appendfsync always` or `everysec`; with
    `no` the replica never counts, as upstream). A frame that waits on the replica for older writes of its key does not
    count yet.
26. One copy of each write to a peer that replicates from the node. When a peer is an online replica of the node
    (its primary is the node, and it sent an ACK after the load of its sync) and also an upstream of the node (a closed
    mesh), the replication stream already brings
    each own write of the node to it. The forward link to that peer then carries only a reference frame for each own
    write (`RREPLAY <origin> <dbid> <replay-id> <clock> MMREF`, no payload); the queue, the order, the ACKs, the
    heartbeats and the flow control of the link stay as before. The peer sends the ACK of a reference frame when the
    frame from the stream applied and is durable by its AOF policy (note 25). If the stream did not bring it yet, the
    peer waits for the stream on that link (at most `repl-timeout`); if the stream can not bring it (the peer has no
    primary, or another primary), the peer closes the link, and the node sends all frames without ACK again in full
    on the next link. While the peer is not an online replica of the node, the node sends its writes in full. Only
    nodes of this version use it (`REPLCONF capa mm-ref`). `INFO multimaster`: `mm_rx_stream_frames` (frames received
    on the primary link), `mm_rx_peer_frames` (frames with a payload received on forward links of peers),
    `mm_rx_ref_frames` (reference frames received), `mm_ref_sent` (own writes sent as a reference frame),
    `mm_ref_waits` and `mm_ref_waiting` (reference frames that waited for the stream, and that wait now),
    `mm_ref_fallbacks` (links closed because the stream did not bring a frame).
    A mesh of 3 or more nodes: the stream of the primary P of a peer carries each frame that P processes, also the writes
    of a third node X. The peer tells X on the forward link of X (`+MMREFVIA <origin of P>`, after the stream of P
    brought a frame of X), and X then sends its writes to the peer as reference frames that name P
    (`RREPLAY <origin> <dbid> <replay-id> <clock> MMREF <origin of P>`) while its own link to P is up and P is not
    stalled (note 21). The peer waits for the stream of P as above. If the link of X to P stops, or P is stalled, while
    such frames have no ACK, X closes the link to the peer and sends them again in full. When the primaries of the
    peers make a loop that does not hold X (for example A and B replicate from each other), one node of the loop (the
    lowest origin ID) gets the payload from X, else no node of the loop would process the write; that node also gets the write back in the stream of its primary and drops it as a
    copy (this copy stays). Only nodes of this version use it
    (`REPLCONF capa mm-ref-via` on the forward link). `INFO multimaster`: `mm_ref_via_sent` (own writes sent as a
    reference frame through a via node), `mm_ref_via_drops` (links closed because their via node stopped or is stalled),
    `mm_rx_echo_frames` (own frames that came back on the stream of the primary).
    No own writes back on the stream. The stream of the primary of a node does not send the own writes of the node back
    to it (before, the node got them and dropped them: in a mesh of 3 nodes with writes on all nodes, one third of the
    bytes of each stream). The node tells its primary its origin and the first replay id of its process
    (`REPLCONF uuid <origin> mm-echo-skip <id>`). The backlog stays one buffer for all replicas, with each frame (the
    cover claims, a PSYNC and a plain replica need them): only the write to that replica leaves out each run of own
    frames of the replica from that id on, and sends `REPLCONF mm-skip <n>` in its place (n: the bytes that it left out).
    The replica moves its offset of the stream by n, so its offset stays the offset of the primary (PSYNC, `REPLCONF ACK`,
    WAIT and the flow control do not change), and the marker does not go into its own stream. Own frames from before a
    restart of the replica go in full: the replica applies them, as before. A run not longer than its marker and a
    primary of an older version (it does not know `mm-echo-skip`: the node logs a note at the sync) keep the full stream.
    With stream compression (`repl-compression`) the markers go in the compressed stream: the primary compresses the
    stream bytes and the markers of each batch, so the compression and the filter both save bytes. `INFO multimaster` on the primary: `mm_echo_skip_frames`, `mm_echo_skip_bytes`,
    `mm_echo_skip_markers` (frames, bytes and markers left out for replicas), `mm_echo_skip_index` (frames of the
    backlog in the index of the filter); on the replica: `mm_rx_skip_markers`, `mm_rx_skip_bytes`.
    No frames of the replica back on the stream. When two nodes replicate from each other (a cycle of primaries), the
    stream of each node also leaves out, for the other node, the frames that came from the stream of that node: the
    other node processed them first (in a mesh of 3 nodes the node of the cycle that gets the writes of the third node
    got each of them again, half of its stream frames). The primary answers `mm-echo-skip` with
    `+MMBOOT <origin> <first replay id of its process>`, so the replica knows which process of its primary sent each
    frame; only frames of the same process as the replica connection are left out, so a restarted node (also from an
    older RDB) gets them in full. `INFO multimaster`: `mm_loop_skip_frames`, `mm_loop_skip_bytes` (`mm_echo_skip_*`
    counts only the own frames of the replica).
    With `multi-master-no-forward yes` the stream of the node has all frames and Pub/Sub messages that it processes,
    for its plain replicas; each multi-master replica gets a marker in their place, so the node does not relay them.
    `INFO multimaster`: `mm_nofwd_skip_frames`, `mm_nofwd_skip_bytes`. With stream compression the markers are in the
    compressed stream too.
    The cost of a write. The node encodes each own frame one time: the replication stream, the forward link (also its
    reference frame) and its replay queue use the same bytes. Each key has one entry for its key clock and its
    tie-break (the keys of one frame share one copy of the tie-break). `INFO multimaster`: `mm_own_frame_encodes` (own
    frames encoded), `mm_key_state_lookups` (lookups of the key clock table and of the pending epoch changes; a local
    write of a new key does about 3). With `multi-master no` nothing of this runs.
27. `WAIT` and `WAITAOF` on a node with a primary. A multi-master node accepts `WAIT` and `WAITAOF` also when it has a
    primary (a plain replica still gives the error of upstream). The node does not put `REPLCONF GETACK` in its
    replication stream: in a cycle of primaries (A and B replicate from each other) it goes round without end. When a
    client blocks, the node sends `+MMGETACK <offset>` on the forward links of its peers (the line is not in the
    stream, no node relays it). A multi-master replica of the node sends `REPLCONF ACK` when it applied the stream up to
    that offset, and with the AOF on one more ACK when its FACK offset (note 25) gets there. So `WAIT` returns when the
    write applied on the replicas, `WAITAOF` when it is fsynced there (with `appendfsync always` some ms; with
    `everysec` at the next fsync). A plain replica of the node and a node of an older version have no forward link that
    reads the line (`REPLCONF capa mm-getack`); they count at their ACK of each second. A node without a primary puts
    `REPLCONF GETACK` in its stream as upstream.
28. valkey-search (`libsearch.so`) with multi-master. Use the valkey-search build with merge support (branch `mm` of
    the valkey-search copy of this fork); the upstream module loses index entries after a merge (below). Load it on
    each node (`loadmodule /usr/lib/valkey/libsearch.so`).
    - `FT.CREATE` and `FT.DROPINDEX` go to the peers as frames: a write command of a module without keys applies on
      each node in the order of its origin. The module puts the multi-master write clock and the origin ID of the node
      (`ValkeyModule_MultiMasterWriteClock()`) in the definition, and sends `FT._MMINDEX CREATE|DROP <clock> <origin>
      <arguments>` to the peers, the replicas and the AOF. Of the definitions and drops of one index name, the higher
      clock wins (the higher origin ID wins a tie), on each node the same, also after a partition: a newer `FT.CREATE`
      on another node replaces the definition (the index is built again), an older one is ignored; an `FT.DROPINDEX`
      newer than the definition drops it and is kept (also in the RDB) so that an older `FT.CREATE` does not come back.
      `FT._MMINDEX` is refused from a normal client.
    - Each node indexes the writes of its peers from the keyspace notifications of the replayed writes. Modules see a
      write of a peer as a replicated write (`VALKEYMODULE_CTX_FLAGS_REPLICATED`), as a write of a primary, and cannot
      block the client that applies it.
    - A full sync with merge (a node that missed more than its backlog or its frame queue, a restart repair, a first
      contact) sets `VALKEYMODULE_CTX_FLAGS_MERGE_LOADING`. The module then picks for each index name the newer of its
      own definition or drop and those of the peer. The load reads only the definitions of the peer (not the index
      content). Each key that the merge changes fires one keyspace notification at the end of the merge
      (`VALKEYMODULE_CTX_FLAGS_MERGING`; `restore` for a key that the merge added or replaced or whose elements it
      changed, `del` for a key that it removed, `expire` or `persist` for a TTL change; to modules, and to clients if
      `notify-keyspace-events` has `g`; no notification for a key that did not change). So a local index whose own
      definition wins stays with its content and gets only the changed keys: no backfill, a search finds all keys
      during and after the merge. The module builds an index again from the merged keys (a backfill, as after
      `FT.CREATE`; a search on that node can miss keys until it ends, `FT.INFO`: `backfill_in_progress 0`) only for a
      new or changed definition (the definition of the peer wins), a local index that was still in backfill, a database
      with a newer flush from the peer, a failed merge load, and a server without the notifications. `INFO search`:
      `search_mm_merge_indexes_kept` and `search_mm_merge_indexes_rebuilt` (counts of index schemas of merge loads).
      Cost: the notifications make a merge of 200000 changed keys about 10% slower if a module listens (1.66 s in
      place of 1.51 s, without the work of the module), no change without a listener.
    - A `FLUSHALL` or `FLUSHDB` of a peer removes only the keys that are not newer than the flush (a newer key of
      another node stays). Each key that it removes fires a `del` keyspace notification, as a `DEL` (to modules, and
      to clients if `notify-keyspace-events` has `g`), so the module removes it from the index. If the flush removes
      all keys of a database, the node also fires the FLUSHDB start and end events of modules for that database, as
      the local command does. The flush in a full sync with merge fires no FLUSHDB events; each key that it removes
      gets its `del` at the end of the merge (above).
    - A `FLUSHALL` or `FLUSHDB` drops each index definition of its database that is older than the flush, on each
      node (also on a node that keeps a newer key), and each node keeps the flush with its clock (in the RDB), so a
      merge, the AOF or an older `FT.CREATE` of a peer does not bring the definition back. An `FT.CREATE` newer than
      the flush (on another node during a partition) stays on all nodes. The module gets the flush and its clock from
      the server event `ValkeyModuleEvent_MultiMasterFlush` (not in cluster mode, not with the coordinator).
    - Limits: a `SET` over an indexed hash (also without multi-master) leaves the old entry in the index (T-312).
29. A drop of the primary link continues with a partial sync, also in a cycle of primaries (A and B replicate from each
    other, a mesh). After a drop of a link that was up, a node with more than one upstream connects to the same primary
    again: that primary has the replication ID and the backlog of the stream, so a `PSYNC` continues it. Only an error
    of that connection (the primary is down, a handshake error or timeout) or a timeout of the link (a stalled primary,
    `repl-timeout`) makes the next upstream the primary (a primary switch, see below; each node has its own
    replication ID).
    Primary switch: the node sends its progress with the `PSYNC` (`PSYNC <ID> <offset> MM-SWITCH <origin>:<cover>,...`:
    for each origin, the clock up to which it has all frames of the origin). The new primary notes positions of its
    stream each 100 ms; if its backlog has a position before which the node has each frame of the data of the new
    primary, it continues its stream for the node from there (`+MMSWITCH`, log line "partial resynchronization of
    replica ... after its primary switch"): no RDB and no merge. The node drops the frames that it has already
    (`mm_switch_dropped`, and the progress and range counters). Else (the backlog does not go back far enough, the new
    primary merges or runs its restart repair, `multi-master-no-forward yes`, a repair sync, a restart repair of the
    node, a node that had no primary (`REPLICAOF NO ONE`, then `REPLICAOF`), cluster mode, an older version on one side) the new primary does a full sync with merge, as before (log line
    "PSYNC of replica ... with its progress (MM-SWITCH): no partial resynchronization" with the reason). Set
    `repl-backlog-size` for the writes of the longest expected outage. `INFO multimaster`: `mm_switch_psyncs` (such
    `PSYNC`s that the node accepted as primary), `mm_switch_refused` (such `PSYNC`s that needed a full sync with merge;
    the first sync of a node counts too), `mm_switch_continues` (switches of this node without a full sync),
    `mm_switch_points` (positions now), `mm_forgotten_origins` (origins without progress whose frames are in the data;
    kept in the RDB, AUX `mm-forgotten`).
    Data cover: for each origin, the highest clock up to which this node has all writes of that origin (a lower bound
    of the data; the cover above is not one). Frames do not raise it, because frames can come out of the order of
    their clocks. The origin tells each forward link the first clock that the link can lack (`REPLCONF mm-data-from
    <clock>`: its clock at the start of the link, or the highest clock of an own frame that the link lost, by the queue
    cap, a repair request or a reload). After that, a clock heartbeat and `REPLCONF mm-data-clock <clock>` (at most
    every 10 ms, when the frames before that clock are sent) raise the data cover. A full sync from a primary and a
    full sync with merge take the data covers of the RDB (AUX `mm-data-cover`); the stream of the primary sends them
    too (an entry `+D=<data epoch>` in the cover claims), and the replica takes them only while it has the data epoch
    of that primary (from its RDB or from `+MMSWITCH`). A new process of an origin (boot went back) sets its data cover
    to 0. A start that can have lost own frames (no clean shutdown save, or no data and no `mm-node.local` with the
    origin ID of `multi-master-origin-id`) keeps the data covers of the loaded save (own origin included; none without
    data) until the restart repair merged from the upstreams: links, stream claims and relay claims do not raise them
    in that time, because the old process can have acknowledged frames that the save does not have. With the AOF on,
    the node writes its data covers to the AOF each second when they change (`MVCCSTATE DCOVER`, and after each start
    of an AOF rewrite), so the AOF load takes the last record (each write that it counts is in the AOF before it).
    A change that only raises clocks is written only after other writes went into the AOF, so an idle node does not
    grow its AOF. In the same way the stream claim (`REPLCONF mm-cover`) of an idle node in a full mesh goes at most
    each 10 seconds (and after each new sync of a replica); with writes, or when a replica has no direct link from an
    origin (a line A-B-C), it goes each second, and a new run, origin or tag at once.
    After a clean shutdown each link keeps its `mm-data-from` clock (AUX `mm-link-data`), so the frames of the saved
    queue raise the data cover of the upstream again. With `multi-master-no-forward` the stream of the primary sends
    only the data cover of the primary itself. `MM-SWITCH` sends the data covers (progress starts with `+D,`). Older
    peers do not send `mm-data-from`, so their data cover stays at what merges give.
    After a start that is not from the save of a clean shutdown, a node takes `mm-data-from` only with `mm-data-fresh
    <boot>` (its first replay id): the old process can have acknowledged frames that the data does not have, and the
    restart repair does not merge from an origin that is not an upstream. It replies `+MMDATAFRESH <boot>`, and the
    origin sends `mm-data-from` again for that process, at least at its frame clock. An origin that the node does not
    link to also asks the node for a merge session (`REPLCONF mm-first-contact`), so the node gets the frames that its
    old process acknowledged at once (`mm_restart_merge_requests` on the origin).
    Process tags: each process of an origin has a tag (gen, boot, floor). The gen counts the processes of the origin
    ID (second line `gen <n>` of `mm-node.local`, also in the RDB); the boot is its first replay id; the floor is its
    clock at the start (each write of the process has a higher clock). At the start the node writes the gen to the
    disk before it opens a link or takes a write (a new `mm-node.local` from a temporary file, fsync, rename, fsync of
    the dir): a crash of the system can not make the next process take the same gen. The origin sends its tag on its forward links
    (`REPLCONF mm-data-tag`), and each node sends the tags that it knows on its forward links (`REPLCONF
    mm-data-tags`), in the stream claims, in the RDB (AUX `mm-data-cover`) and with `PSYNC` (`MM-DATA-TAGS`). A node
    that learns of a new process of an origin lowers its data cover of that origin to the floor of the process (the
    next gen) or to 0, also on relays and replicas, so an origin whose clock went back after a restart can not make a
    filtered merge leave out its new writes. A data cover from a peer counts only with the same tag. An origin of an
    older version gets the tag (0, boot, 0): each new process of it sets its data cover to 0.
    Relays (chains): a relay sends on each forward link `REPLCONF mm-relay-data` with, for each relayed origin, a base
    and its own data cover of that origin. The base is the highest clock of a write of that origin that came into the
    data of the relay before the frames of the origin went on the link without a gap, or that came with a merge (AUX
    `mm-data-merged`). The upstream moves its data cover to the data cover of the relay if its own data cover is at the
    base. The claim holds for one process of the upstream (reply `+MMRELAYDATA <boot>`, asked on each new link before its
    first frame). A new link before that reply keeps the runs while each of their frames is still in the queue of the
    link (the queue sends them again to the process that answers). A full sync of the upstream from the relay, or a merge session of the upstream from the relay (a repair), starts the runs again. An older upstream replies with an error and gets no claims.
    `INFO multimaster`: `data_cover` in each `mm_origin_<n>` line, `mm_data_cover_own`, `mm_data_cover_stream` (1: the stream of the primary raises it),
    `mm_data_cover_unanchored` (direct links without `mm-data-from`), `mm_data_cover_floor_unknown`, `mm_data_epoch`,
    `mm_data_epoch_primary`, `mm_data_cover_link_raises`, `mm_data_cover_merge_raises`, `mm_data_cover_stream_raises`,
    `mm_data_cover_stream_losses` (frames of the stream of the primary that this node did not apply: see below),
    `mm_data_cover_relay_raises` (relay claims that raised a data cover), `mm_data_cover_relay_claims` (claims sent),
    `mm_data_cover_relay_ignored` (entries not taken: another process, no sync, a data cover below the base, or a start
    that can have lost own frames), `mm_data_cover_relay_runs_kept` (new links that kept the runs before the reply), `mm_data_cover_aof_records` (`MVCCSTATE DCOVER` records written),
    `mm_data_cover_aof_loaded` (records loaded), `mm_data_cover_fresh_asks` (`+MMDATAFRESH` replies), `mm_data_gen` and
    `mm_data_floor` (the tag of this process), `mm_data_gen_synced` (the last gen that is on the disk), `mm_data_tag_clamps` (data covers lowered by a new process of an
    origin), `mm_data_tag_caps` (covers of a replica lowered by its tags for a filtered RDB or `MM-SWITCH`), and
    `data_gen` and `data_boot` (the tag of the origin) in each `mm_origin_<n>` line.
    Rejected frame: a frame of the stream of the primary that is not valid on the node (for example a command that
    the node does not know, a module or a database that it does not have, a payload that does not apply)
    is not applied, does not count as processed, and does not go into the stream of the node, so its replicas never
    get it. The first reject closes the primary link before the frame, and the partial sync sends it again (a frame
    that failed for a short time applies then; log "... is not valid on this node ... the primary sends it again",
    `mm_stream_reject_resends`). If the node rejects the same frame again, it skips it and the link stays (log "... is
    not valid on this node also after a re-send ...", `mm_stream_rejects`): the frame is lost for the node, and a
    merge session from the primary brings its keys (log "A merge session from the primary ... is queued: it brings the
    keys of the frame ...", `mm_stream_reject_repair:1` and `mm_status:syncing` until it completes; after a failed
    session a full sync with merge from the primary). The merge changes data, so the replicas of the node do a full
    sync and get the keys. The frame does not come again, so a frame that is always rejected does not loop. A node in
    cluster mode, a plain replica, or a node whose primary is not a configured upstream does a full sync from the
    primary in place of the session. Fix the cause (for example the same modules on all nodes):
    each new write of such a command costs a re-send and a merge session.
    `rename-command` is a local choice of a node: it changes the names that the clients of the node use, not the
    names in the frames, merges and AOF of multi-master. A frame names each command by its original name (a write
    of a renamed command on this node goes to the peers with the original name), and a node applies the frames, the
    merge steps and its AOF records by the original names also when it renamed or removed the command. A peer link
    is a replication link: a renamed or removed command does not stop the writes of the peers, so limit the
    replication commands (`REPLCONF`, `RREPLAY`) with ACL. The top-level commands of the links (`RREPLAY`,
    `MMPUBLISH`, `REPLCONF`) keep the upstream rule: rename them and the node does not have them, as an older
    version.
    The same rule applies to a frame on the forward link of a peer (the peer keeps the frame in its replay queue until
    the ACK and sends it again on each new link, so before the rule such a frame closed the link at each reconnect and
    the frames after it never came). The first reject closes the link before the frame, and the peer sends it again
    (log "The frame ... on the forward link of peer ... is not valid on this node ... the peer sends it again",
    `mm_link_reject_resends`). The same frame rejected again (also on the link of another peer) is skipped and the
    link stays (log "... is not valid on this node also after a re-send ...", `mm_link_rejects`): the frame gets its
    ACK, so the queue of the peer goes on; the node does not relay it; and the reply `+MMREJECTED <origin>
    <replay-id>` asks the peer to merge into the node (a merge push: a merge session, the node keeps its primary; log
    on the peer "Upstream ... rejects the frame ... It merges from this node", `mm_merge_push_requests`). Until a
    merge that started after the skip brings the write (a merge from that peer, or an RDB whose data cover of the
    origin reaches the clock of the frame), the data cover of the origin of the frame stays below its clock, so no
    claim of the peer or of the origin counts the write that the ACK told (log "MM data cover: a frame of origin ...
    is lost on this node", then "... a merge brought the lost frame ..."; `mm_link_reject_repair` and
    `mm_status:syncing` until then). On the link of the origin itself the frame is a hole: the progress of the origin
    stays below it until the merge from the origin. In cluster mode the peer asks for a merge of the peer node
    (`REPLCONF mm-repair`), also between peer clusters; a merge in cluster mode is not filtered, so it needs no lost
    clock. A writer link of a writer replica drops the write in place of a merge (section 10).
    A frame of the stream of the primary that the node skips keeps such a lost clock too (the sender is the primary).
    The lost clocks are on the disk: the AUX field `mm-data-cover` of the RDB and of the AOF (its base, the `MVCCSTATE
    DCOVER` records and the mark of a clean shutdown) ends with `+L,<origin>:<clock>:<replay-id>:<sender or ->,...`. A
    node that starts from that save (also after a clean shutdown) keeps the data cover of the origin below the frame,
    so the heartbeats (`REPLCONF mm-data-clock`) of the origin do not raise it past the write that the node lacks, and
    it asks the sender again for the merge (log "MM data cover: the loaded save of this node has a frame of origin
    ...", then "... get the ask for a merge into this node", a `+MMREJECTED` on each forward link of the sender; for a
    sender that is the primary, the merge session from the primary is queued again, `mm_stream_reject_repair:1`). A
    merge from the sender that started before the last skip asks again in the same way. A replica that takes a full
    sync from such a node keeps each lost clock of the RDB whose write it also lacks, so it still waits and asks the
    sender after it becomes a primary. `DEBUG RELOAD` keeps the lost clocks in memory.
    From a lost frame on, the stream claims raise no data cover (`mm_data_cover_stream` 0) until the next full sync
    from the primary or primary switch, so the next filtered merge or full sync keeps the key of the lost write (log
    "a frame of the stream of the primary is lost on this node").
    `DEBUG MM-STREAM-DROP <count>` drops the next frames of the stream of the primary as such lost frames, and `DEBUG
    MM-MERGE-COVER-OFF 1` sends no data covers with `PSYNC` (tests only).
    Filtered merge RDB: a node that can claim its cover also sends its data covers with each `PSYNC` (`... MM-COVER
    <origin>:<data cover>,...`; also in a restart repair, with the data covers of the loaded save; not after a start
    without data before its first full sync, in cluster mode, during a failover, with a diverged origin or with a
    divergence repair in its queue). If the RDB goes on a socket, each replica of the RDB sent its data covers, and the
    lowest data cover of these replicas for each origin is at or above the GC clock of the peer (or the last clock of
    that origin), the peer leaves out each key whose clocks (key, elements, op log) are all at or below that data cover
    (log line "leaves out the keys whose writes the replica has", or "... of N replicas" for one RDB to more than one
    replica, for example the two upstreams of a node in step 2 of its restart repair). Keys without a clock, list keys and all MVCC
    AUX state of the kept keys stay in the RDB. Else the RDB has all keys (log line "has all keys" with the reason). A
    divergence repair sends no cover, so all keys. A merge session (first contact, repair of lost frames or step 2 of a
    restart repair, merge push) sends the data covers of the node with `REPLCONF mm-merge-cover <origin>:<data cover>,... mm-data-tags <tags>`
    before its `SYNC`, so its RDB is filtered the same way; an older peer replies an error and sends all keys. An older peer ignores `MM-COVER` and sends all
    keys; an older replica sends no `MM-COVER` and gets all keys. `INFO multimaster`: `mm_merge_filter_rdbs` /
    `mm_merge_filter_refused` (filtered and refused RDBs of this node as peer), `mm_merge_filter_shared` (of the filtered
    RDBs, those for more than one replica), `mm_merge_filtered` (filtered RDBs that this node loaded),
    `mm_merge_filtered_keys` / `mm_merge_filtered_skipped` (keys in them and keys left out).
    While a replica waits for the fork of its filtered RDB (`repl-diskless-sync-delay`, or a child for other replicas
    that runs), the GC of the node keeps the MVCC state above the covers of the replica, so the RDB stays filtered
    (`mm_merge_filter_gc_holds`: GC cycles that this hold lowered). A node that started without the save of a shutdown
    (also an empty node with a configured origin ID) tells its upstreams a data-from clock from its frame clock after
    its first sync or repair, so their data cover of it moves with the links from the start, also if it is the primary
    of no node.
    A full sync with merge does not stop an RDB child of the node if the received RDB is at most 1/16 of the used
    memory (a disk load): the merge does not replace the data, so only the copy-on-write stays. Often that child sends
    a full sync to the same peer (a new node asks its upstream to merge from it while it gets its first full sync from
    that upstream), and a stop made the peer start that sync again. `INFO multimaster`: `mm_merge_kept_rdb_children`.
    While a restart repair runs (at most 120 s from its start), the node starts no `save` point BGSAVE and no automatic
    or scheduled AOF rewrite: each merge of the repair stops such a child and the syncs that the upstreams ask for in
    step 2 waited for it. They start when the repair ends.
    A full sync with merge that changes the data gives the node a new replication ID and closes its replicas, but not
    its own primary when that primary is also its replica: that replica follows the old ID. After a drop of its link it
    continues with a `PSYNC` with the old ID (only the same origin and the same process of it, or its next process
    after a clean restart, see below; else a restarted node does a full sync with merge). `INFO multimaster`:
    `mm_kept_replica_psyncs` (such `PSYNC`s that the node accepted), `mm_kept_replica_restart_psyncs` (of them, the
    `PSYNC`s of a new process after a clean restart), `mm_kept_replicas` (kept replicas now).
    A peer that kept running continues with a `PSYNC` to a node that restarted from the RDB of its `SHUTDOWN` (with
    `save` points, or `SHUTDOWN SAVE`) if it has the stream of that node up to the offset of the RDB: the restored
    replication ID becomes the second ID of the node (`master_replid2`, up to `second_repl_offset`). The restarted
    node itself continues the stream of its own primary with a `PSYNC` too: the RDB of the shutdown has the position of
    the node in that stream (the replication ID of the primary, the offset and the DB, AUX field `mm-primary-stream`),
    and the node makes its cached primary from it (log line "continues the replication stream of its primary"). The
    primary of the shutdown becomes the primary again if it is still an upstream. So a clean restart gives no full sync
    on any node. The same is true after a restart from an AOF that ends with the mark of a clean shutdown (note 8).
    The RDB of a shutdown is used once: the node records its token (`mm-shutdown-token`) in `mm-shutdown.local` before
    it serves, so a crash after that start (the RDB is loaded again) does the restart repair. A full sync with merge
    stays (each case is needed, the merge brings back what the node can miss):
    - a crash, `kill -9` or, with an RDB only, `SHUTDOWN NOSAVE`, a truncated AOF or an AOF without the mark, or the
      second start from the same RDB of a shutdown: frames that the old process applied (also ACKed frames of its peers)
      can be lost, so the restart repair runs (`mm_restart_repair`: a merge session from each upstream that is not the
      primary, then each upstream merges from the node);
    - an RDB or AOF of an older version (no `mm-primary-stream`), or a primary of the shutdown that is not an upstream
      now: the node has no position in the stream of its primary;
    - the primary changed its replication ID while the node was down (a merge with changes, a crash of the primary), or
      its backlog (`repl-backlog-size`) no longer has the offset of the node: the primary refuses the `PSYNC`;
    - a peer that has more of the old stream of the node than the loaded data (an older RDB), and the replicas of the
      node after a merge with changes (a new replication ID);
    - the node was a kept replica of its primary (the merge of the primary changed its ID while the node was linked),
      and the primary did not get its restart notice (the primary link was down at the shutdown, or an older primary).
      At a clean `SHUTDOWN` the node sends to its primary the token of its restart save and its offset in the stream
      (log line "sent the restart notice to the primary"); the primary notes them with the kept entry, and accepts the
      `PSYNC` of the next process only with the same token and at exactly that offset, one time. A crash or a second
      start from the same save sends no token.
30. A clean restart of a primary keeps its replicas on it. A node that stops with a clean `SHUTDOWN` (also SIGTERM,
    `docker stop`) and saved the state for a restart (the RDB of the shutdown, or with `appendonly yes` the mark of a
    clean shutdown in the AOF, note 8) sends `+MMRESTART` on each forward link of a peer to it (capa `mm-restart`; an
    older node does not ask for it and ignores it), just before it exits. A node whose primary sent the notice keeps that
    primary for `multi-master-primary-restart-wait` ms (default 5000): a refused connection or a handshake error does
    not make the next upstream the primary, and the node tries the primary again each second. A `-LOADING` reply (the
    primary loads its data) starts the time again. When the primary is back, its replicas continue with a `PSYNC`
    (no full sync, no merge). When the time ends without the primary, the next upstream becomes the primary, as before
    (a primary switch, note 29). A primary that stops without a notice (crash, `kill -9`, network error) is replaced at
    once: after such a restart the node repairs from its peers with a new replication ID, so a `PSYNC` to it is not
    possible and a wait only delays the switch. The restarted node itself continues the stream of its own primary
    with a `PSYNC` (note 29). While the replica waits, its client writes and the writes of the other nodes go on (the
    links to the stopped node are down and hold nothing). While a `SHUTDOWN` waits for the replicas
    (`shutdown-timeout`), the node pauses the writes and the frames of its links; it sends load notices to its direct
    peers (as during a load), so their links to it do not hold the writes of the mesh. `INFO multimaster`:
    `mm_primary_restart_notices` (notices received), `mm_primary_restart_waits` (restarts of the primary for which the
    node waited), `mm_primary_restart_timeouts` (waits that ended without the primary). Not in cluster mode.
31. Blocked clients at a change of the primary. A multi-master node with `replica-read-only no` stays writable when it
    gets a primary or changes its primary peer (`REPLICAOF`, `MULTIMASTER ADD` or `REMOVE`, repair of lost frames,
    divergence repair, rotation of the upstreams, `FAILOVER`). Its clients blocked on keys (`BLPOP`, `BLMOVE`,
    `BZPOPMIN`, `XREAD BLOCK`, module blocks) and in `WAIT` or `WAITAOF` stay blocked and get their reply as on a
    primary: no `-UNBLOCKED` error and no disconnect. A node with `replica-read-only yes`, a plain replica and a
    cluster node that becomes a replica (multi-master is not active on it) unblock them as upstream.
32. Write pause of an isolated node (`multi-master-min-peers`, `multi-master-min-peers-max-lag`). By default a node
    accepts the writes of its clients also while all its peer links are down: the frame queues and the full sync with
    merge give the writes to the peers later, and LWW resolves the conflicts (availability first). With
    `multi-master-min-peers <n>` (n > 0) a node refuses the writes of its clients with
    `-MMISOLATED This node reaches <r> peers, less than multi-master-min-peers <n>. ...` while fewer than n peers are
    reachable, as `min-replicas-to-write` refuses with `-NOREPLICAS`. Use it to limit how far the data of a node in a
    partition moves from the data of the other nodes; the cost is that the writes on that node stop.
    - A peer is a node, identified by its origin ID: the links to and from the same node count one time. A peer is
      reachable while it sent input on a link with this node in the last `multi-master-min-peers-max-lag` seconds
      (default 10): a reply on the forward link of this node to it, the replication stream of the primary, its forward
      link to this node (also a one-way link: a node that has this node as upstream counts), or an ACK of it as a
      multi-master replica of this node (a replica in a sync counts while it syncs). Plain replicas are not peers. A
      link that is connected but sends nothing (a stopped process, a network that drops the packets) stops to count
      after the max lag, without the wait for `repl-timeout`.
    - The max lag is also the grace time: a link drop and a reconnect, or a stop of a peer, shorter than it refuse no
      write. The primary in its restart wait (note 30) counts as reachable during the wait. A node that starts refuses
      the writes until its links are up (as `min-replicas-to-write` after a restart). The check runs one time each
      second and at each `CONFIG SET` of the two configs, so a refusal starts 1 second after the max lag at most, and
      the writes are accepted again at most 1 second after a link is back. Keep the max lag above 2 seconds: the peers
      send input on each link one time each second. With `multi-master-min-peers` higher than the number of peers the
      node never accepts writes.
    - Refused: client writes (`is_write_command`), `EXEC` with writes (`EXECABORT`; a write queued in `MULTI` gets the
      error at once), scripts and functions with writes (a script with the `no-writes` flag runs; a script without
      flags gets the error at its first write), module calls in script mode. A command that a merge holds (point 5)
      is checked when it runs. A write that ran before the refusal is not changed, and its reply (also a reply that
      waits for disk, note 15) is sent as before.
    - Never refused: reads, admin commands (`CONFIG`, `INFO`, `REPLICAOF`, `MULTIMASTER`), the frames of the peers
      (`RREPLAY`: a node that reaches one peer of two with `multi-master-min-peers 2` applies the writes of that peer),
      the replication stream, the AOF load, expires and evictions.
    - Cluster mode: each primary checks its own links. Its peers are the owners of its slots in the peer clusters
      (as `mm_peers_configured`); the replicas of its cluster are not peers, and a replica is never isolated. With two
      clusters of the same layout each primary has one peer: `multi-master-min-peers 1` refuses the writes of a shard
      that does not reach the owner of its slots in the other cluster.
    - `INFO multimaster`: `mm_status:isolated`, `mm_ready:0`, `mm_min_peers`, `mm_reachable_peers` (peers with input
      in the last max lag seconds, counted also with `multi-master-min-peers 0`), `mm_isolated` (1 while the node refuses), `mm_isolated_rejected` (refused writes). The log has a warning
      when the refusal starts and when it ends. `multi-master no`, and `multi-master-min-peers 0` (the default), are
      not changed.

33. Links over a WAN (long round trip, loss, low bandwidth). Measured in a docker lab with `tc netem` (one-way delay
    50-100 ms, jitter, 0.5% loss, 20 mbit; 3 nodes and a plain replica; 1500 mixed writes/s; T-339,
    `val-scripts/t339/REPORT.md`). Recommended settings:
    - Loss limits the throughput more than delay or bandwidth: one TCP link with 0.5% loss and a round trip of
      125-175 ms carried about 200-600 kB/s. A node needs about 1.5 kB of WAN bytes for each client write in a 3-node
      mesh (all links and the stream to a plain replica). When the links carry less, flow control (note 21) holds the
      writers: 664 of 1500 writes/s with the default settings, the p99 latency stayed at 2 ms, few writes waited up
      to 2 s.
    - Keep `multi-master-flow-control yes`. Without it, a load above the link rate closes the links at the output
      buffer limit and full syncs with merge follow, also after the load stops.
    - Set `multi-master-flow-max-lag` to about 10 times the round trip, for example 2000 on a lossy link: 500 is
      below the TCP retransmission time and holds the writers often. With 2000: +40% writes in the lab, the
      convergence after the load took 4.5 s instead of 0.3 s.
    - Set `repl-backlog-size` for the longest outage: writes/s x about 1.5 kB x seconds (10mb held a cut of 25 s at
      1500 writes/s with a partial sync; 1mb did not hold 40 s, and the full sync with merge then took 60 s on the
      WAN, 30 s without netem).
    - Keep `repl-timeout` at least 3 times `repl-ping-replica-period` (for example 5 and 30, or the defaults 10 and
      60). An idle primary link gets one PING each `repl-ping-replica-period`: with 10 and 10 the primary links on the
      WAN closed each 12-40 s after the load stopped.
    - The outgoing multi-master links (forward links, writer links, links to the nodes of a peer cluster, merge
      sessions) have a connect timeout of `repl-timeout` / 20, at least 1 s (3 s with the default 60). A connect that
      starts during a cut waits in the SYN retries of the kernel (after 1, 3, 7, 15 s; with
      `net.ipv4.tcp_syn_linear_timeouts` after 1, 2, 3, 4, 6, 10, 18 s): after the timeout it closes, and a new connect
      starts at once (log "Timeout connecting multi-master peer link"; a merge session fails with "connect timeout" and
      starts again at the next cron). Before T-446 a forward link came back 16.5 s after the heal of a cut in the WAN
      lab, and the backlog of the cut went to its peer only then. The connect of the primary link keeps the upstream
      timeout (`repl-timeout`).
    - Use client timeouts above the longest hold. Before the catch-up budget (note 21, T-412), the catch-up of the
      links after the heal of a cut of 25 s held the writes of all nodes and one write waited 13.5 s. With a budget
      that also counted the frames of other origins, one write waited 4.9 s and 8 writes passed a client timeout of
      15 s; the budget now counts only own units (not measured on the WAN yet).
    - `multi-master-no-forward yes` saves WAN bytes in a full mesh (about 20% measured before T-409; the peers now
      get a marker of about 40 bytes in place of each run of frames of other origins). A plain replica of such a node
      gets all frames and stays a copy of the node.
    - Delay with jitter alone did not slow the mesh, and a restart with a save (SIGTERM) continued with a partial sync
      2 s after the start, as without netem.
34. Security: passwords and ACL users on the links between nodes. With `requirepass` (or a default user with a
    password, or ACL users), set `primaryauth` (and `primaryuser` for an ACL user) on each node to a user that each
    peer accepts. Each link that a node opens to a peer (primary link, forward link, writer link, link to a node of a
    peer cluster, merge session, map read of a peer cluster, owner link) sends `AUTH [primaryuser] primaryauth` first.
    - The local client of the outgoing forward link (and of the writer link and of the link to a node of a peer
      cluster) is an internal client, as the primary link of a replica: no user (`user=(superuser)` in `CLIENT LIST`,
      `cmd=NULL`), authenticated, and the output buffer limits of the `normal` class. So `requirepass` on a node does
      not limit its own outgoing links: the limit of 1 KB of output for a client that never authenticated does not
      apply to it, and `CLIENT KILL USER` does not match it. Before this fix (T-429), a burst of frames of more than
      1 KB closed the forward links of a node with `requirepass` again and again.
    - The peer runs the commands of a link as `primaryuser` (or the default user), with its ACL rules. The minimal
      ACL user for the links of a standalone mesh (tested: a 3-node mesh with `requirepass`, a full sync with merge,
      the repair request of a peer, writes, Pub/Sub, an empty `ACL LOG` on each node):
      ```
      ACL SETUSER mmrepl on >secret -@all +psync +sync +replconf +ping +rreplay +mmpublish
      CONFIG SET primaryuser mmrepl
      CONFIG SET primaryauth secret
      ```
      `+sync` is for the merge session (the first contact of a new upstream with older writes, lost frames, step 2 of
      a restart repair, a merge push: `REPLCONF mm-first-contact <host>:<port>` on the forward link; step 1 of a restart
      repair and a sync for a hole of the link, which the node starts itself). To a node without
      merge sessions the repair request of a peer that lost frames for this node on a two-way link is `REPLCONF
      mm-repair-request <host>:<port>` on its forward link, so the user needs no admin command that changes the node:
      before T-433 the request was `REPLICAOF <host> <port>`, and the user needed `+replicaof`, which also lets it make
      the node a replica of any host. A node of an older version still sends REPLICAOF, and replies to `REPLCONF
      mm-repair-request` with an unknown option error: the new node then sends REPLICAOF ("does not support REPLCONF
      mm-repair-request" in its log). During a rolling upgrade from an
      older version, keep `+replicaof` until all nodes run the new version, then remove it
      (`ACL SETUSER mmrepl -replicaof`).
    - Cluster mode (tested: two clusters of one primary and one replica each, with `requirepass`, a first contact
      merge, writes, an empty `ACL LOG` on each node): add `+cluster|myid +cluster|nodes +cluster|slots
      +multimaster|myid` (map read of a peer cluster). The repair request in cluster mode is `REPLCONF mm-repair`.
      A standalone node that is a peer cluster of a cluster (008 C13) also needs `+role` on the standalone node (the
      map read sends `MULTIMASTER MYID` and `ROLE` to it; `ROLE` only reads the role). With owned keys add `+hello
      +select`, the commands that the clients run on the owned keys and the key patterns of the owned keys (`~id:*`),
      because the owner runs them as this user. A command that the user cannot run gets `-NOPERM`: the link logs
      "Error reply on multi-master peer link" and connects again, and `ACL LOG` of the peer shows the command.
    - The `val-lab` configurations have no `requirepass`. Test a setup with passwords before production.

## 10) Multi-master between clusters (cluster mode)

Each cluster accepts writes for all its slots. Each primary sends its writes, in each other cluster, to the primary
that owns the slot of the key. Design: `val-specs/specs/008-cluster-mode.md`.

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
- A replica has no links to the other cluster (its `mm_cluster_peer0` line shows `state=unknown,links=0`). Its health
  summary follows the link to its primary: `mm_status:ok`, `mm_synced:1`, `mm_peers_configured:1` and
  `mm_peers_connected:1` while that link is up and in sync, `degraded` while it is down; `loading`, `syncing` (a full
  sync from the primary) and `diverged` apply as on a primary. A writer replica (section 10.3) also counts its forward
  links to the primaries of its cluster: such a link is connected when it is up and accepted (`+MMWRITER`), and a
  missing link counts as one link that is not connected. So a health check of a load balancer can use `mm_status` on
  each node of the cluster. With `active-replica no` a replica shows `mm_status:disabled`.
- `mm_cluster_peer0:seed=...,state=ok,primaries=3,slots=16384,links=1,waiting_frames=0,waiting_min=0,map_age=...,replicas=...`:
  `links` is the number of primaries of the peer cluster that own a slot of this node. `waiting_frames` is the number of
  frames of this node that wait for a map of the peer cluster, and `waiting_min` the lowest replay id of them.
  `replicas` is the number of replicas with a known address in the last `CLUSTER SLOTS` (at most 16). The sources of a
  map read are the seed, then the primaries of the last map, then these replicas: when a source fails, the next read
  (one each second at most) uses the next source, and a source that answers stays the source of the next read. So a
  peer cluster stays readable after a failover of a primary that is also the seed, also with one primary.
- A primary of a peer cluster without a known address in `CLUSTER SLOTS` (a cluster of one node that never got a
  `CLUSTER MEET` does not know its own address): the map uses its `ip` or `hostname` field (`cluster-announce-ip`,
  `cluster-announce-hostname`), else, for the node that sent the map, the address that the map was read from. For
  another primary without an address the log shows "slot ranges have a primary without a known address" and its slots
  have no owner. Give each node an address (`CLUSTER MEET` or `cluster-announce-ip`) for this case.
- `mm_cluster_moved_rejected`, `mm_cluster_moved_frames`: frames for a slot that moved in the peer cluster, sent again
  to the new owner.
- `mm_cluster_map_reads`: reads of a slot map that started (`mm_cluster_map_refreshes`: maps read with success). A link
  to a node of a map that is down starts a read at once, and one each second while it is down, so a failover in a peer
  cluster does not wait for `multi-master-peers-map-interval`.
- `mm_cluster_merge`, `mm_cluster_merges`, `mm_cluster_merge_failures`, `mm_cluster_merges_served`: full syncs with merge
  between clusters. A node merges an RDB of a peer node when the peer lost frames for it (queue overflow, frames without
  a known owner), and at the first contact with a peer origin. The merge takes only the keys of the slots of the node.
  The session is an rdb-only replica on the peer (as for `valkey-cli --rdb`).
- `mm_cluster_synced_origins`: the peer origins that this primary merged from. A link to another origin (two clusters
  with data, a new primary in the peer cluster) gets a merge at once.
- `mm_cluster_slot_applied_origins`: the origins with progress values of the convergence check of the links (this node,
  the peer origins, the relayed origins). The values of an origin go with its progress; the values of an origin that
  came only with a merged or loaded RDB and has no progress here go after `repl-timeout` seconds
  (`mm_cluster_slot_applied_dropped`, a log line "no progress on this node"). The old origin ID of a node that starts
  with a new `multi-master-origin-id` is not loaded.
- `mm_restart_repair`: not 0 after a restart without the last save before a shutdown (a crash, an AOF without the mark
  of a clean shutdown), or after a
  promotion of this node. The peer nodes then merge from this node, so they get the frames that the old process or the
  old primary did not send.

Rules and limits:

1. A FLUSHDB or FLUSHALL removes only the keys of the slots of the node, also in the peer clusters.
2. The clusters can have different slot layouts. A slot that moves (`CLUSTER SETSLOT`, resharding) is found with the
   next map.
3. Move slots inside a cluster only with atomic slot migration: `CLUSTER MIGRATESLOTS`, or
   `valkey-cli --cluster reshard|rebalance --cluster-use-atomic-slot-migration`. The MVCC state of the slot (clocks,
   tombstones, element clocks, flush clocks) moves with the keys, and the writes that the peer clusters send to the
   source during the migration go to the target. Legacy migration (`CLUSTER SETSLOT <slot> MIGRATING|IMPORTING`, the
   default of `valkey-cli --cluster reshard` and `--cluster fix`) is refused. A flush during a migration fails the
   migration: start it again. A full sync with merge from a peer node waits on the source while the node exports slots
   (`mm_cluster_merge:...,state=wait-export`), at most `repl-timeout` seconds; then the exports fail (start them again)
   and the merge runs. On the target a merge keeps the import. A node that imports slots serves a merge to a peer
   node at once: the RDB of the session has no import and no data of the importing slots
   (`mm_merge_session_import_rdbs`). The user of the migration on the target (`AUTH` of
   `CLUSTER MIGRATESLOTS`, or the default user) needs the `MVCCSTATE` command (category `@dangerous`). The
   progress values of the convergence check of the moved slots also move (item 6), when the target announces
   them (`CLUSTER SYNCSLOTS CAPA mm-applied`). A target of an older version does not announce them and gets no
   values, so the upgrade order of the nodes does not matter.
4. The clusters can be a full mesh (each cluster lists all other clusters) or a chain (A - B - C: A and C do not list
   each other). In a chain the middle cluster relays the writes of each end to the other end, with no config. See
   section 10.2. In a full mesh no write is relayed.
5. Tombstones go by origin progress, as without cluster mode, or after `mvcc-tombstone-max-age`. A node keeps a
   tombstone while a frame of an origin can still arrive: the heartbeat clock of an origin stays below each of its
   frames that waits on any link or for a map (`mm_cluster_claim_clock`), and before the first contact merge in both
   directions a tombstone stays. When a link goes (the nodes have no common slot after a slot migration), the origin
   sends `REPLCONF mm-unlink`, so the other node no longer waits for its progress (`mm_cluster_unlinks_sent`,
   `mm_cluster_unlinks_received`). The reply also tells if the other node has a link to this node: when the maps of
   the two clusters changed at different times, a node can link to a node that never links back. Such a node sends no
   heartbeat, so this node removes its progress with its own link when the other node has no frame in flight
   (`mm_cluster_unlink_peer_drops`).
7. A failover in a peer cluster where the old primary does not come back: when the map shows that the slots of the old
   primary moved (it owns no slot of this node and its link is down), the frames that wait on the link to it go to the
   new owner of their slots ("queued frames go to the new owners" in the log), and the link goes. The next map read also
   reads `CLUSTER NODES`: if the old primary failed (flag `fail`), is a replica, or is not in the cluster, its origin is
   marked (`mm_mesh_left_origins`), and it loses its progress when no frame of it can arrive, with the rules of item 8
   of section 10.1 (`mm_mesh_left_dropped`). The GC by progress then continues without waiting for
   `mvcc-tombstone-max-age`. Its later frames are refused (`-MMLEFT`, `mm_mesh_left_refused`), so an old primary that
   comes back as a primary for a short time (before the cluster makes it a replica) never brings back a removed key;
   as a replica it gets its data from the new primary. An old primary without slots that is still an active primary
   (all its slots moved with a migration) keeps its progress: it sends its frames and then `REPLCONF mm-unlink`.
   The replicas of the last map are also sources of a map read (`replicas=` on `mm_cluster_peerN`), so a peer cluster
   with one primary that is also the seed is read again from the promoted replica.
6. The convergence check works on each peer link, also with different layouts: the two nodes compare the clock digest
   of their common slots when they processed the same frames with writes into these slots (`digest=` on the
   `mm_origin_N` line of the peer node). A tombstone in a common slot stays until each owner of the slot in all clusters
   can remove it (`gc_cutoff=` is the GC progress clock that the peer node sends), so the digests stay equal. The RDB
   keeps the progress values of the check (AUX `mm-slot-applied`), and the merges after a restart or a failover bring
   them, so the state is `match` again without new writes. An atomic slot migration moves the values of the moved
   slots to the target, so the check of the new common slots of the target is `match` without new writes (a target
   of an older version gets no values: there the check stays `unknown` until the owners write into these slots). While a frame of an origin waits for a map of a peer cluster
   (`waiting=` on the `mm_origin_N` line of the origin, sent with `REPLCONF mm-waiting`), the links that have a newer
   frame of that origin stay `unknown`, not `diverged`. Under writes the epoch check of each link (`epoch=` on the same
   line, `REPLCONF mm-epoch`, item 6 of section 1) compares the epoch digest of the common slots, so a divergence is
   confirmed and ends also while all clusters write.

### 10.1) A standalone node and a cluster

A standalone node can be a peer of one or more clusters, for example to move from a standalone node to a cluster with
no downtime, or for a standalone region in a mesh with a clustered region. The standalone node is a peer cluster of
one node that owns all 16384 slots. Design: `val-specs/specs/008-cluster-mode.md` C13.

```bash
# The standalone node (active-replica yes, multi-master yes): one node of each cluster.
valkey-cli -h 10.0.2.10 -p 6379 CONFIG SET multi-master-peers "10.0.0.10:7000"
# All nodes of the cluster: the standalone node.
valkey-cli --cluster call 10.0.0.10:7000 CONFIG SET multi-master-peers "10.0.2.10:6379"
```

`cluster-databases` cannot change at run time: put it in the config file of the standalone node, with the value of
the cluster (default 1).

Checks:

- On each cluster primary: `mm_cluster_peer0:seed=10.0.2.10:6379,state=ok,primaries=1,slots=16384,links=1,...`.
- On the standalone node: `mm_cluster_peer0:...,primaries=3,slots=16384,links=3,...` (one link to each primary),
  `MULTIMASTER MYID` gives its origin ID (the node ID in the map of the cluster).
- `mm_cluster_unshared_db_frames` on the standalone node: frames with writes in a database that the cluster does not
  have (not sent). `mm_cluster_merge_skipped_db_keys`: keys of a merge RDB in a database that this node does not have.

Rules and limits:

1. A multi-key write of the standalone node with keys in slots of two or more cluster primaries goes to each owner:
   DEL, UNLINK, MSET and MSETNX as one command for each slot; other commands (MSETEX, RENAME, SUNIONSTORE, ...) as the
   full value of each written key. MULTI and scripts go as one batch, and each owner gets the commands of its slots.
   Each owner applies its part atomically; there is no atomicity across owners (a client of the cluster can see one
   part before the other).
2. A FLUSHALL of the standalone node empties all primaries. A FLUSHALL of a primary removes only the keys of its slots
   on the standalone node.
3. Only the databases `0 .. cluster-databases - 1` are shared. A client write in a higher database on the standalone
   node gets `-MMNOREPL`.
4. Functions: a library loaded on the standalone node goes to all primaries; a library loaded on one primary goes to
   the standalone node but not to the other primaries (as in a plain cluster). Load a library on each primary.
5. The standalone node cannot have upstreams: `REPLICAOF ADD|REMOVE` and `MULTIMASTER ADD|REMOVE|FORGET` are refused,
   and `multi-master-peers` is refused on a node with upstreams (remove them first with `REPLICAOF NO ONE`). For a
   mesh of standalone nodes with a cluster, each standalone node lists the other standalone nodes and one node of each
   cluster in `multi-master-peers`, and each cluster lists each standalone node.
6. A replica of the standalone node (`REPLICAOF <host> <port>`) is a plain replica, so Sentinel can manage the
   failover. Give the replica the same `multi-master-peers` as its primary. The cluster nodes follow a failover with no
   config change: each map read of the standalone node also reads `ROLE`, so a cluster node knows the replicas
   (`mm_cluster_peer0:...,node=<host>:<port>,replicas=<n>`). When the node does not answer, the next read goes to a
   replica; a replica answers `MULTIMASTER MYID` with `-MMREPLICA <origin-id>` and names its primary, and the read goes
   there. A replica refuses the frames of the cluster with `-MMMOVED`, so an old primary that is now a replica is never
   used as a peer. At the switch the frames that wait for the old node go to the new primary, and the new primary
   merges from each cluster primary (also the promotion repair: a merge from each primary, and each primary merges from
   it). The progress of the old origin goes when the old node answers as a replica (a cluster node probes the
   replicas of the new primary), else after `mvcc-tombstone-max-age`.
   Limits: a write of the old primary that reached neither its replica nor the cluster before a crash is lost, as in a
   plain Valkey failover (a write that reached the cluster comes back with the merges). If the old primary comes back
   as a primary (before Sentinel makes it a replica), the cluster stays with the new primary, but the old primary can
   send its writes of that time to the cluster; the new primary does not get them until a merge (the convergence check
   shows `diverged`). A cluster node that restarts reads the configured address first, and follows from there; if that
   node is down and not a replica, set `multi-master-peers` to an address of the new primary, or use a stable address
   (a virtual IP or a DNS name).
7. Migration to the cluster: link the standalone node and the cluster, wait for `mm_status:ok` and `digest=match` on
   the links, move the clients to the cluster, then set `multi-master-peers ""` on the cluster nodes and on the
   standalone node.
8. A mesh of standalone nodes (`REPLICAOF ADD`) that changes to `multi-master-peers`: run `REPLICAOF NO ONE` and set
   `multi-master-peers` on each node. A node that leaves the mesh needs only `REPLICAOF NO ONE`. The origins of the
   old mesh are marked at the switch (`mm_mesh_left_origins`, also over a restart: AUX `mm-mesh-left`). An origin that
   is not a peer of the new topology loses its progress when no frame of it can arrive: no forward link of it is
   connected, no forward link of a node that is not a peer was connected for `repl-timeout` seconds, and no frame or
   heartbeat of it came for `repl-timeout` seconds (`mm_mesh_left_dropped`, a log line). Then the GC by progress
   continues without waiting for `mvcc-tombstone-max-age`. Its later frames are refused (`-MMLEFT`,
   `mm_mesh_left_refused`, a warning in the log) until it is a peer of this node, so an old frame never brings back a
   removed key. Finish the switch on all nodes: a node that keeps a node of the new topology as an upstream gets its
   frames refused.

### 10.2) A chain of clusters (relay)

Clusters do not need a link to each other cluster. In a chain (for example three regions where only the neighbors have
a network path) each cluster lists only its neighbors, and the middle cluster relays:

```bash
# Cluster A lists B, cluster B lists A and C, cluster C lists B.
valkey-cli --cluster call 10.0.0.10:7000 CONFIG SET multi-master-peers "10.0.1.10:7000"
valkey-cli --cluster call 10.0.1.10:7000 CONFIG SET multi-master-peers "10.0.0.10:7000 10.0.2.10:7000"
valkey-cli --cluster call 10.0.2.10:7000 CONFIG SET multi-master-peers "10.0.1.10:7000"
```

How it works:

- Each primary floods a relay record on its links: its cluster node ID and the node IDs of the slot maps of its peer
  clusters. A primary of B that gets a write of A relays it to the owner of its slot in C only if the cluster of A does
  not send to C itself. So a full mesh relays nothing, and a chain or a longer line relays at each middle cluster. A
  record that does not come again for 120 seconds goes.
- A relayed write keeps its origin, replay id and clock, so LWW and the copy checks are the same as for a direct write.
  A write is never relayed back to the cluster of its origin or of its sender.
- The middle primary sends relay claims (`REPLCONF mm-relay-clock`) with its heartbeat: the GC by progress of C waits
  for the writes of A that wait in the queues of B. The `mm_origin_N` line of a relayed origin has `direct=0`,
  `relays=` (the senders that list it) and `relay_synced=`.
- The middle primary also sends relay GC values (`REPLCONF mm-relay-gc`): for its common slots with the receiver, the
  GC clock of each owner of the slot in the clusters behind it, so the owners of a slot in all clusters remove the same
  tombstones, and no node removes a tombstone that a far cluster can still need. Each value has an age (the sum of the
  times it waited on each node, each measured with the monotonic clock of that node), so no wall clock of another
  host is used: clock skew between the hosts has no effect. The values of a middle node that sends nothing (a pause, a
  slow link) are held: the GC of these slots waits. A value of a node that left (or a copy that went round a ring of
  relays) goes after 30 seconds without a newer value from that node.
- Data that a merge brings to B (the first contact with A, a repair) is not in frames: B then asks the nodes of C to
  merge from it (merge push, `mm_cluster_relay_pushes`).
- A failover, a restart or a crash of a middle primary uses the repairs of section 10 (the new primary or the restarted
  node merges with its peer nodes, and the merge push sends the data on).
- A full mesh can become a chain at run time: remove the direct peer from `multi-master-peers` on both clusters. The
  writes that waited for the removed cluster go with the links, so when the relay record of an origin shows that its
  cluster stopped sending to a cluster, each middle node asks the nodes of that cluster to merge from it (merge push).
  The convergence check of these links stays `unknown` until the merge completes (no `diverged`). An origin of the
  removed cluster becomes a relayed origin (`direct=0`); with no relay its progress goes after `repl-timeout` seconds.
- `multi-master-no-forward yes` on a node stops its relay.

INFO fields (section `multimaster`): `mm_cluster_relay_records`, `mm_cluster_relayed_frames`,
`mm_cluster_relayed_messages` (Pub/Sub), `mm_cluster_relay_claims_sent`, `mm_cluster_relay_claims_received`,
`mm_cluster_relay_pushes`, `mm_cluster_relayed_origins`, `mm_cluster_relayed_origins_synced`.

Limits:

- A write goes through each middle cluster, so the delay from A to C is the sum of the delays of the links.
- A ring of clusters that is not a full mesh sends some writes two times; the receiver drops the copy.
- All nodes must run a version with the relay. An older node does not relay.

### 10.3) Replicas that accept writes (writer replicas)

By default only the primary of a shard accepts writes. With `multi-master-cluster-replica-writes yes` on a replica,
the replica also accepts writes for the slots of its primary, from clients that send `READWRITE`:

```bash
valkey-cli -h 10.0.0.11 -p 7000 CONFIG SET multi-master-cluster-replica-writes yes
valkey-cli -h 10.0.0.11 -p 7000 INFO multimaster | grep mm_cluster_writer_ready   # 1: the replica accepts writes
valkey-cli -c -h 10.0.0.11 -p 7000
10.0.0.11:7000> READWRITE
10.0.0.11:7000> SET user:1 v
```

How it works:

- The replica stays a plain replica of its primary: it applies the full stream of the primary, and a full sync
  replaces its data. Its own writes get its own origin ID and an HLC clock, and go to its primary with `RREPLAY` on a
  forward link (`REPLCONF mm-writer`, the reply is `+MMWRITER`). The primary applies them by LWW, sends them to its
  replicas in its stream, and to the owners of their slots in each peer cluster. So a conflict between the primary and
  the replica, or between the replica and a peer cluster, is solved by LWW, as between primaries.
- The replica sends the reply to the client when the write ran on the replica, before the primary got it (as a
  primary does with its peers).
- A key of a slot that the primary of the replica does not own gets `MOVED`. A write without keys (`FLUSHALL`,
  `FUNCTION LOAD`, a script or a `MULTI` with such a command) gets `-READONLY`. Reads are served on the replica.
- A client that does not send `READWRITE`, or that sends `READONLY` or `RESET`, gets the replies of a plain replica
  (`MOVED` for writes, reads only after `READONLY`).
- The replica accepts writes only while its link to the primary is up, its forward links to each primary of its
  cluster (not only its own primary, see below) are up and were accepted, and it did not lose frames
  (`mm_cluster_writer_ready:1`). Else it answers as a plain replica (`MOVED`, `-READONLY`): a client then writes on
  the primary. A primary that is down and not yet marked failed, or that the replica cannot reach, stops the writes on
  the replica until it is back or failed.
- Flow control (`multi-master-flow-control`): while the primary did not apply half of `rreplay-pending-max-entries`
  writes of the replica, or applies them later than `multi-master-flow-max-lag` ms, the writes of the writer clients
  wait (`mm_flow_holding`, `mm_flow_postponed` on the replica). A write gets `MMQUEUEFULL` only when
  `rreplay-pending-max-entries` writes are not applied and the primary sends no acknowledgement for 2 seconds. A write
  that the primary applied and whose acknowledgement waits only for its AOF fsync does not count.
- A slot migration: a write of a frame whose slot moved gets `-MMMOVED` from the old owner, and the replica sends it
  to the new owner (`mm_cluster_writer_moved`). The primary then puts its own copy of the keys of the frame (or a
  delete) into its replication stream, so the replica does not keep keys of a slot that its shard does not own. A
  replica sends each write to its current primary first, also after a failover. A script with `allow-cross-slot-keys`
  (or without flags) that writes keys of two slots of the primary is one write; when the slots then have different
  owners, the replica sends one part of the write to the owner of each slot (`mm_cluster_writer_split`), as between
  peer clusters: each owner applies its part, and there is no atomicity across the owners.
- A failover: the promoted replica keeps its origin ID; its writes that wait for an acknowledgement go into its own
  stream and to the peer clusters. A waiting write of a slot that moved to another shard goes to the owner of that
  slot (it applies the write and sends it to the peer clusters), and the promoted replica deletes its own copy of the
  keys (`mm_cluster_writer_queued` on the new primary shows such writes until the owner acknowledges them). The other
  writer replicas send their waiting writes to the new primary. Set the config on the old primary (now a replica) if
  it must accept writes.
- The primary relays the writes of its writer replicas to the peer clusters, and floods relay records for their
  origins, so the GC by progress of the peer clusters waits for them (section 10.2). A node that sends a write of a
  writer replica to the peer clusters (the primary, the owner of a slot that moved, or the owner that gets a write of a
  promoted replica) tells the replica which of its writes are not yet at each peer cluster, and the replica keeps its
  progress claims below them (`mm_cluster_writer_carried` is 1 while such a write is on its way). So a peer cluster
  does not remove a tombstone that a late write needs.
- Each primary of the cluster can carry a write of a writer replica later (it can get the slot of the write), and a
  peer node can have links only to primaries that never saw the replica. So the replica has a forward link to each
  primary of its cluster (heartbeats only, while no write of it moved there). Each primary sends the progress of the
  replica to its peer nodes in its relay claims, and keeps it for `repl-timeout` seconds after the link goes. The GC by
  progress of each peer node then waits for each writer replica of the peer cluster.
- When the writer mode of a replica goes off while its writer link is down, or the replica restarts without it, the
  writer link does not come back. Each cluster replica with multi-master reports its writer state to its primary in
  each `REPLCONF ACK` (`MM-WRITER <mode>:<frames>`: the writer mode, and the writes of writer clients that did not get
  an ACK). The primary removes the writer origin of its replica when the replica is connected without a writer link
  and its last report (after the writer link went) shows the writer mode off and no such writes, or the replica runs
  with another origin ID, and no write of the replica waits on the primary for a peer cluster
  (`mm_cluster_writer_own_retired`). A replica that sends no report (an older version) loses its writer origin after
  `repl-timeout` seconds without a writer link. A replica with writes that wait connects its writer link again each
  second, also with the writer mode off.
- A primary can refuse the writer link while the replica link stays up: for example a new `requirepass` on the primary
  only (the replica link has authenticated before), or an ACL rule. The replica then logs the refusal (the first time
  and each 60 seconds), shows it in INFO (`mm_cluster_writer_refused`: the writer links that the node refused at the
  last try; `mm_cluster_writer_refusals`: all refusals), does not accept writes of writer clients (`MOVED` to the
  primary), keeps its waiting writes and tries again each second. The primary keeps the writer origin of the replica
  while the replica reports the writer mode or waiting writes, so the GC by progress of the primary and of the peer
  nodes waits for these writes. Give the replica the same password (`masterauth`) to fix it.
- A restart of a writer replica does a full sync. A shutdown (`SHUTDOWN`, SIGTERM) waits up to `shutdown-timeout`
  seconds until the primary acknowledged each write of the replica. Writes that the primary did not acknowledge before a
  crash of the replica, after that timeout or with `SHUTDOWN NOW` are lost (the log shows their count).
- With `mm-max-clock-skew`, a writer replica compares its wall clock with the clock of its primary, and refuses the
  writes of its writer clients (`-MMCLOCKSKEW`) while the skew is larger.
- A write of a writer client that the primary rejects (a command that the primary does not know, a module
  that it does not have, a payload that does not apply) follows the rule of a rejected frame (section 7): the first
  reject closes the writer link and the replica sends the frame again; the same frame rejected again is skipped by
  the primary with its ACK (`mm_link_rejects` on the primary). No node of the shard can apply the write, and the
  replica cannot serve a merge, so the write is dropped like a write that the primary refuses: the replica logs
  "Writer replica: node ... rejects the frame ... of a writer client of this node also after a re-send ... it is
  dropped" (`mm_cluster_writer_rejected`), does not keep the frame for its echo or for a failover, and does a full
  sync from its primary, so it does not keep the key of the write. Use the same modules on all nodes of a cluster:
  the client got its reply before the primary saw the write.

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
  write goes to the other nodes in `RREPLAY` frames, and LWW resolves the conflicts for each key and each element.
  Replication is asynchronous, and the nodes converge. Each node has all the data (outside cluster mode).
- Active-active: the name of the pattern where two or more sites accept writes at the same time. Multi-master gives
  this pattern. `active-replica yes` with `multi-master no` is the older mode: a node that accepts writes and
  replicates from its upstreams, without the multi-master rules of this guide (element clocks, tombstones, merge of a
  full sync with LWW, convergence check). Do not use it for new setups.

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
| Multi-master between clusters | `cluster-enabled yes`, `active-replica yes`, `multi-master yes`, `multi-master-peers` | Phase 1 (section 10) | Two or more clusters with the same data, for example one for each region |
| A standalone node and a cluster | the cluster as above; on the standalone node `active-replica yes`, `multi-master yes`, `multi-master-peers`, `cluster-databases` | Section 10.1 | Migration from a standalone node to a cluster, or a standalone region in a mesh with clusters |
| Clusters with different layouts | The row above | Supported (rule 2 of section 10) | Clusters with a different number of primaries or slot layout |
| A standalone multi-master node with a cluster | Not available | Not implemented (T-119) | |
| A chain of clusters (A with B, B with C, no A with C) | Each cluster lists only its neighbors in `multi-master-peers` | Section 10.2 (the middle cluster relays) | Regions where only neighbors have a network path |
| Cluster replicas that accept writes | Not available | Not implemented (T-121) | |
| `active-replica yes`, `multi-master no` | Older active replica mode | Kept for compatibility, without the multi-master rules | Not for new setups |

Plain Valkey (`multi-master no`, the default) is the same as upstream Valkey on the wire and in the files: the RDB has
only the AUX fields of upstream (also the RDB of a full sync and the base of an AOF rewrite; a plain replica of a
multi-master node keeps the multi-master fields); a replica sends the handshake of upstream (no `REPLCONF uuid`) and a
primary answers `Unrecognized REPLCONF option: uuid`; the replication stream has only the writes (a transaction goes
with `MULTI` and `EXEC` to the AOF and the replicas, no `REPLCONF mm-cover`); PSYNC continues from each offset of the
backlog; `MMNEXTID` and `MULTIMASTER` are unknown commands; `REPLICAOF` takes only `<host> <port>` or `NO ONE`, and does
not write or remove `repl-masters.local`. Without `active-replica yes`, each `REPLCONF mm-*` option is an unknown option
(`Unrecognized REPLCONF option: <option>`), the multi-master `REPLCONF capa` values are ignored, and the commands of the
multi-master streams (`RREPLAY`, `MVCCSTATE`, `MVCCRESTORE`, `MVCCXADD`, `MMOP`, `MMFOLD`, `LISTOP`, `MMEXPIRED`,
`MMPUBLISH`) are unknown commands for a client: only the AOF load, the primary link (a plain replica of a multi-master
node) and the import of an atomic slot migration use them. A node that turns `multi-master` off at runtime keeps
`active-replica yes` and its peer links. The RDB or AOF of a multi-master node loads on a primary as data only (the
multi-master state is dropped). The other commands that multi-master adds stay in `COMMAND` (`COMMAND COUNT` is higher
than on upstream), and with `enable-debug-command` the `DEBUG MM-*` subcommands exist.

Rules for each multi-master topology:
1. Each node has a different `multi-master-origin-id`, and the ID of a node does not change for the life of the node.
   Set it in the config of each node (`openssl rand -hex 20` makes one). Without it a node uses the ID of its RDB file
   or of its AOF base, or a new random ID if it has neither: then a restart gives a new ID.
2. Keep the clocks of all nodes in sync (NTP). LWW uses the wall clock (`mm-max-clock-skew`, note 4 of section 9).
3. `SWAPDB` is refused (note 5 of section 9).
4. The consumer groups of a stream stay on the node and its plain replicas (note 11 of section 9).
5. In cluster mode, move slots only with atomic slot migration (rule 3 of section 10). The clusters can be a full mesh
   or a chain (rule 4 of section 10, section 10.2).

