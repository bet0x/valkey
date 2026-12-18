/* Asynchronous replication implementation.
 *
 * Copyright (c) 2009-2012, Redis Ltd.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 *   * Redistributions of source code must retain the above copyright notice,
 *     this list of conditions and the following disclaimer.
 *   * Redistributions in binary form must reproduce the above copyright
 *     notice, this list of conditions and the following disclaimer in the
 *     documentation and/or other materials provided with the distribution.
 *   * Neither the name of Redis nor the names of its contributors may be used
 *     to endorse or promote products derived from this software without
 *     specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */
/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "server.h"
#include "sds.h"
#include "cluster.h"
#include "cluster_slot_stats.h"
#include "bio.h"
#include "functions.h"
#include "connection.h"
#include "module.h"
#include "cluster_migrateslots.h"
#include "io_threads.h"
#include "rdb_transcoder.h"
#include "bgiteration.h"
#include "forkless.h"
#include "ordered_index.h"

#include <memory.h>
#include <stddef.h>
#include <sys/time.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/file.h>
#include <stdatomic.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <ctype.h>
#include <errno.h>

void cleanupTransferResources(void);
void replicationAbortSyncTransfer(void);
void replicationDiscardCachedPrimary(void);
void replicationResurrectCachedPrimary(connection *conn);
static int replicaIsNode(client *replica, const char *host, int port);
void replicationResurrectProvisionalPrimary(void);
void replicationSendAck(void);
static int replicaPutOnline(client *replica);
static void replicaStartCommandStream(client *replica);
int cancelReplicationHandshake(int reconnect);
void replicationSteadyStateInit(void);
void dualChannelSetupMainConnForPsync(connection *conn);
int dualChannelSyncHandleRdbLoadCompletion(int disk_based_sync);
static void dualChannelFullSyncWithPrimary(connection *conn);
void syncWithPrimary(connection *conn);
static int mmClusterFrameMoved(valkeyUpstreamRuntime *runtime, const char *line, size_t len);
static void mmClusterForgetRuntime(valkeyUpstreamRuntime *runtime);
static int mmKeySlot(robj *key);
static int mmClusterOwnSlots(unsigned char *bits);
static int mmClusterOwnsSlot(int slot);
static int mvccReplayCallFlags(client *c);
static int mmClusterActive(void);
static void mmClusterMergeSessionStarted(sds origin, const char *token);
static void mmClusterMergeConfirmed(sds origin, const char *token);
static void mmClusterSendMerged(valkeyUpstreamRuntime *runtime);
static void mmClusterStartupRepair(void);
static uint64_t mmClusterHeartbeatClock(void);
static int mmClusterSyncedHas(const char *origin);
static void mmClusterPeerOrigin(valkeyUpstreamRuntime *runtime, sds origin);
static void mmSlotAppliedNote(const char *origin, int slot, unsigned long long replay_id);
static void mmSlotAppliedNoteFrame(const char *origin, unsigned long long replay_id, robj **argv, int argc);
static void mmSlotAppliedForget(const char *origin);
static void mmSlotAppliedMerge(const rdbSaveInfo *rsi);
static void mmClusterSendWaiting(int force);
static int mmClusterLinkCheck(valkeyUpstreamRuntime *runtime, const unsigned char *own, uint64_t *progressp, uint64_t *digestp);
static uint64_t *mmClusterSlotGcCutoffs(void);
static void mmClusterUnlinkReceive(sds origin, unsigned long long claim);
static int mmMergeSessionRunsFor(const char *host, int port);
static sds mmSlotRangesEncode(const unsigned char *bits);
static int mmSlotRangesDecode(const char *s, size_t len, unsigned char *bits);

/* We take a global flag to remember if this instance generated an RDB
 * because of replication, so that we can remove the RDB file in case
 * the instance is configured to have no persistence. */
int RDBGeneratedByReplication = 0;

#define MM_UPSTREAMS_STATE_FILENAME "repl-masters.local"
#define MM_MESH_STATE_FILENAME "mm-mesh.local"
#define MM_NODE_FILENAME "mm-node.local"

static int mm_node_fd = -1;
static char mm_node_origin[CONFIG_RUN_ID_SIZE + 1];

/* Return 1 if the RDB has the multi-master state of another node: its origin ID is not the one of mm-node.local (a copy
 * of the RDB of another node). Not with multi-master-origin-id, the documented way to start from such a copy. */
static int mmRdbIsForeign(const rdbSaveInfo *rsi) {
    if (rsi == NULL || server.mm_origin_id_config != NULL || mm_node_origin[0] == '\0' || rsi->mm_origin_id[0] == '\0') return 0;
    if (strlen(rsi->mm_origin_id) != CONFIG_RUN_ID_SIZE) return 0;
    for (int i = 0; i < CONFIG_RUN_ID_SIZE; i++)
        if (!isxdigit((unsigned char)rsi->mm_origin_id[i])) return 0;
    return strcasecmp(mm_node_origin, rsi->mm_origin_id) != 0;
}

/* Bumped by every cancelReplicationHandshake() that cancels a sync. Loading
 * a primary RDB from disk processes events, and one of them (e.g. a cluster
 * bus message that moves us to a new primary) can cancel the sync being
 * loaded. */
static unsigned long long repl_handshake_cancellations = 0;

/* --------------------------- Utility functions ---------------------------- */
ConnectionType *connTypeOfReplication(void) {
    if (server.tls_replication) {
        return connectionTypeTls();
    }

    return connectionTypeTcp();
}

static void freeUpstreamEndpoint(valkeyUpstream *upstream) {
    if (upstream == NULL) return;
    sdsfree(upstream->host);
    zfree(upstream);
}

static int upstreamRuntimeIsCurrentPrimary(const valkeyUpstreamRuntime *runtime) {
    if (runtime == NULL || runtime->host == NULL || server.primary_host == NULL) return 0;
    return !strcasecmp(runtime->host, server.primary_host) && runtime->port == server.primary_port;
}

static int addConfiguredUpstreamEndpoint(const char *host, int port);
static int isValidReplicationUUID(sds uuid);
static void clearConfiguredUpstreams(void);
static void upstreamRuntimeTrackReplaySent(valkeyUpstreamRuntime *runtime, unsigned long long replay_id);

static int upstreamEndpointIsSelf(const char *host, int port) {
    if (host == NULL) return 0;
    if (port != server.port && (server.tls_port == 0 || port != server.tls_port)) return 0;
    if (!strcasecmp(host, "127.0.0.1") || !strcasecmp(host, "::1") || !strcasecmp(host, "localhost")) return 1;
    for (int i = 0; i < server.bindaddr_count; i++) {
        if (server.bindaddr[i] && !strcasecmp(host, server.bindaddr[i])) return 1;
    }
    return 0;
}

static int mm_upstreams_state_io_in_progress = 0;

static void freeRReplayPendingFrame(void *ptr) {
    rreplayPendingFrame *entry = ptr;
    if (entry == NULL) return;
    if (entry->frame) sdsfree(entry->frame);
    zfree(entry);
}

static _Atomic long mm_state_jobs = 0;

/* Write content to the state file name in the dir dirfd: a temporary file, fsync, rename, then fsync of the dir.
 * A NULL content removes the file. */
static void mmStateFileWrite(int dirfd, const char *name, sds content) {
    if (content == NULL) {
        if (unlinkat(dirfd, name, 0) == -1 && errno != ENOENT) serverLog(LL_WARNING, "Unable to remove '%s': %s", name, strerror(errno));
        return;
    }
    char tmp[128];
    snprintf(tmp, sizeof(tmp), "%s.tmp", name);
    int fd = openat(dirfd, tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd == -1) {
        serverLog(LL_WARNING, "Unable to open '%s' for writing: %s", tmp, strerror(errno));
        return;
    }
    size_t off = 0, len = sdslen(content);
    int err = 0;
    while (off < len) {
        ssize_t n = write(fd, content + off, len - off);
        if (n > 0) {
            off += (size_t)n;
        } else if (n == -1 && errno == EINTR) {
            continue;
        } else {
            err = n == -1 ? errno : EIO;
            break;
        }
    }
    if (err == 0 && fsync(fd) == -1) err = errno;
    if (close(fd) == -1 && err == 0) err = errno;
    if (err) {
        serverLog(LL_WARNING, "Unable to write '%s': %s", tmp, strerror(err));
        unlinkat(dirfd, tmp, 0);
        return;
    }
    if (renameat(dirfd, tmp, dirfd, name) == -1) {
        serverLog(LL_WARNING, "Unable to rename '%s' to '%s': %s", tmp, name, strerror(errno));
        unlinkat(dirfd, tmp, 0);
        return;
    }
    if (fsync(dirfd) == -1) serverLog(LL_WARNING, "Unable to flush the dir of '%s': %s", name, strerror(errno));
}

/* Background part of mmWriteStateFile(): args are the dir descriptor, the file name and the content (or NULL). */
static void mmStateFileJob(void *args[]) {
    int dirfd = (int)(intptr_t)args[0];
    mmStateFileWrite(dirfd, args[1], args[2]);
    close(dirfd);
    zfree(args[1]);
    sdsfree(args[2]);
    atomic_fetch_sub_explicit(&mm_state_jobs, 1, memory_order_release);
}

/* Write a state file in the lazy free thread (mmStateFileJob()), or remove it if content is NULL. An fsync can take
 * seconds on a busy disk. The jobs run in order in one thread, so the last write wins. The file goes to the dir of
 * the time of the call, also after a CONFIG SET dir. */
static void mmWriteStateFile(const char *state_file, sds content) {
    int dirfd = open(".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dirfd == -1) {
        serverLog(LL_WARNING, "Unable to open the dir of '%s': %s", state_file, strerror(errno));
        return;
    }
    atomic_fetch_add_explicit(&mm_state_jobs, 1, memory_order_relaxed);
    bioCreateLazyFreeJob(mmStateFileJob, 3, (void *)(intptr_t)dirfd, zstrdup(state_file), content ? sdsdup(content) : NULL);
}

/* Remove a state file. If writes of state files wait in the background thread, the remove waits after them. */
static void mmRemoveStateFile(const char *state_file) {
    if (atomic_load_explicit(&mm_state_jobs, memory_order_acquire) > 0) {
        mmWriteStateFile(state_file, NULL);
        return;
    }
    if (unlink(state_file) == -1 && errno != ENOENT) serverLog(LL_WARNING, "Unable to remove '%s': %s", state_file, strerror(errno));
}

/* Wait until the background writes of the state files are done, so a restart reads the last state (finishShutdown()).
 * Do not rely on other waits for the lazy free thread in the shutdown: a build without Lua has none. */
void replicationMMStateFilesFlush(void) {
    if (atomic_load_explicit(&mm_state_jobs, memory_order_acquire) == 0) return;
    serverLog(LL_NOTICE, "Waiting for the background writes of the multi-master state files.");
    while (atomic_load_explicit(&mm_state_jobs, memory_order_acquire) > 0) usleep(100);
}

static void persistConfiguredUpstreamsState(void) {
    if (mm_upstreams_state_io_in_progress) return;

    const char *state_file = MM_UPSTREAMS_STATE_FILENAME;
    if (!server.multi_master || server.upstreams == NULL || listLength(server.upstreams) == 0) {
        mmRemoveStateFile(state_file);
        return;
    }

    sds content = sdsempty();
    listIter li;
    listNode *ln;
    listRewind(server.upstreams, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstream *upstream = listNodeValue(ln);
        if (upstream == NULL || upstream->host == NULL) continue;
        if (upstreamEndpointIsSelf(upstream->host, upstream->port)) continue;
        content = sdscatfmt(content, "%s|%i\n", upstream->host, upstream->port);
    }
    mmWriteStateFile(state_file, content);
    sdsfree(content);
}

static int loadConfiguredUpstreamsState(void) {
    if (!server.multi_master) return 0;

    const char *state_file = MM_UPSTREAMS_STATE_FILENAME;
    FILE *fp = fopen(state_file, "r");
    if (fp == NULL) {
        if (errno != ENOENT) {
            serverLog(LL_WARNING, "Unable to open '%s' for reading: %s", state_file, strerror(errno));
        }
        return 0;
    }

    mm_upstreams_state_io_in_progress = 1;
    clearConfiguredUpstreams();

    int loaded = 0;
    char line[512];
    while (fgets(line, sizeof(line), fp) != NULL) {
        size_t linelen = strlen(line);
        while (linelen > 0 && (line[linelen - 1] == '\n' || line[linelen - 1] == '\r')) {
            line[--linelen] = '\0';
        }
        if (linelen == 0) continue;

        char *sep = strrchr(line, '|');
        if (sep == NULL || sep == line || *(sep + 1) == '\0') continue;
        *sep = '\0';

        long long port_ll = 0;
        if (!string2ll(sep + 1, strlen(sep + 1), &port_ll) || port_ll <= 0 || port_ll > 65535) continue;
        if (addConfiguredUpstreamEndpoint(line, (int)port_ll) == C_OK) {
            loaded++;
        }
    }

    if (fclose(fp) == EOF) {
        serverLog(LL_WARNING, "Unable to close '%s': %s", state_file, strerror(errno));
    }
    mm_upstreams_state_io_in_progress = 0;

    if (loaded == 0) {
        clearConfiguredUpstreams();
    }
    return loaded;
}

static valkeyUpstreamRuntime *findUpstreamRuntimeByLinkClient(const client *link_client) {
    if (server.upstream_runtime == NULL || link_client == NULL) return NULL;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime && runtime->link_client == link_client) return runtime;
    }
    return NULL;
}

static int upstreamRuntimeSupportsReplayQueue(const valkeyUpstreamRuntime *runtime) {
    return runtime != NULL;
}

static void upstreamRuntimeMarkPendingReplayFramesForResend(valkeyUpstreamRuntime *runtime) {
    if (runtime == NULL || runtime->replay_pending_frames == NULL) return;

    listIter li;
    listNode *ln;
    listRewind(runtime->replay_pending_frames, &li);
    while ((ln = listNext(&li)) != NULL) {
        rreplayPendingFrame *entry = listNodeValue(ln);
        if (entry) entry->sent_once = 0;
    }
}

/* A peer sends one ACK for each frame, in the order of the frames on the link.
 * The ACKs of sent frames that the queue cap dropped arrive first, so they do not remove a queue entry. */
static void upstreamRuntimeConsumeAckedPendingReplay(valkeyUpstreamRuntime *runtime) {
    if (runtime == NULL || runtime->replay_pending_frames == NULL) return;
    if (runtime->replay_dropped_inflight > 0) {
        runtime->replay_dropped_inflight--;
        return;
    }
    listNode *ln = listFirst(runtime->replay_pending_frames);
    if (ln == NULL) return;
    rreplayPendingFrame *entry = listNodeValue(ln);
    if (entry == NULL || !entry->sent_once) return;
    listDelNode(runtime->replay_pending_frames, ln);
}

static void mmCoverForgetOrigin(sds origin);
static void mmCoverEnsureToken(void);

static dictType mmCoverRunDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsCaseHash,
    .keyCompare = dictSdsKeyCaseCompare,
    .entryDestructor = dictEntryDestructorSdsKey,
};

/* Frames for this upstream were lost: no relay run on its link stays valid (007 D8). */
static void upstreamRuntimeEndCoverRuns(valkeyUpstreamRuntime *runtime) {
    if (runtime->mm_cover_runs) dictEmpty(runtime->mm_cover_runs, NULL);
}

/* Call when the forward link of a peer stops. All queued frames are sent again on the next link.
 * Sent frames that the queue cap dropped before their ACK can be lost, so the peer then needs a full sync. */
static void upstreamRuntimeHandleLinkLost(valkeyUpstreamRuntime *runtime) {
    if (runtime == NULL) return;
    upstreamRuntimeMarkPendingReplayFramesForResend(runtime);
    if (runtime->replay_dropped_inflight > 0) {
        serverLog(LL_WARNING,
                  "Forward link to upstream %s:%d stopped with %llu dropped frames without ACK. "
                  "Peer full sync request is now required.",
                  runtime->host ? runtime->host : "?", runtime->port, runtime->replay_dropped_inflight);
        runtime->replay_pending_dropped += runtime->replay_dropped_inflight;
        runtime->replay_dropped_inflight = 0;
        runtime->replay_fullsync_required = 1;
        upstreamRuntimeEndCoverRuns(runtime);
    }
}

/* The cap drops the oldest entries. A dropped entry that was sent on the current link only waits for its ACK,
 * so delivery continues. A dropped entry that was not sent is lost, and the peer then needs a full sync. */
/* Return the clock in the header of an encoded RREPLAY frame (RREPLAY <origin> <dbid> <replay-id> <mvcc-ts> ...), the
 * lowest clock of the frame, or 0 if the frame has no valid clock. */
static uint64_t mmFrameClock(const sds frame) {
    const char *p = frame, *end = frame + sdslen(frame);
    if (p >= end || *p != '*') return 0;
    const char *eol = memchr(p, '\r', end - p);
    long long n = 0;
    if (eol == NULL || !string2ll(p + 1, eol - p - 1, &n) || n < 5) return 0;
    p = eol + 2;
    for (int i = 0; i < 5; i++) {
        if (p >= end || *p != '$') return 0;
        eol = memchr(p, '\r', end - p);
        long long len = 0;
        if (eol == NULL || !string2ll(p + 1, eol - p - 1, &len) || len < 0 || eol + 2 + len + 2 > end) return 0;
        const char *data = eol + 2;
        if (i == 4) {
            unsigned long long ts = 0;
            return string2ull(data, (size_t)len, &ts) ? ts : 0;
        }
        p = data + len + 2;
    }
    return 0;
}

static rreplayPendingFrame *upstreamRuntimeQueueReplayFrame(valkeyUpstreamRuntime *runtime, unsigned long long replay_id, const sds frame) {
    if (!upstreamRuntimeSupportsReplayQueue(runtime) || replay_id == 0 || frame == NULL) return NULL;
    if (runtime->replay_fullsync_required) {
        runtime->replay_pending_dropped++;
        upstreamRuntimeEndCoverRuns(runtime);
        return NULL;
    }

    if (runtime->replay_pending_frames == NULL) {
        runtime->replay_pending_frames = listCreate();
        runtime->replay_pending_frames->free = freeRReplayPendingFrame;
    }
    if (runtime->replay_pending_frames == NULL) return NULL;

    rreplayPendingFrame *entry = zmalloc(sizeof(*entry));
    entry->replay_id = replay_id;
    entry->frame = sdsdup(frame);
    entry->sent_once = 0;
    entry->moved = 0;
    entry->clock = server.cluster_enabled ? mmFrameClock(frame) : 0;
    listAddNodeTail(runtime->replay_pending_frames, entry);

    if (server.rreplay_pending_max_entries > 0) {
        unsigned long long max_entries = (unsigned long long)server.rreplay_pending_max_entries;
        unsigned long dropped = 0;
        while ((unsigned long long)listLength(runtime->replay_pending_frames) > max_entries) {
            listNode *first = listFirst(runtime->replay_pending_frames);
            if (first == NULL) break;
            rreplayPendingFrame *head = listNodeValue(first);
            if (head != NULL && head->sent_once) {
                runtime->replay_dropped_inflight++;
                listDelNode(runtime->replay_pending_frames, first);
                continue;
            }
            listDelNode(runtime->replay_pending_frames, first);
            runtime->replay_pending_dropped++;
            runtime->replay_fullsync_required = 1;
            upstreamRuntimeEndCoverRuns(runtime);
            dropped++;
        }
        if (dropped > 0) {
            serverLog(LL_WARNING,
                      "Dropped %lu pending replay frames for upstream %s:%d due to rreplay-pending-max-entries=%lld. "
                      "Peer full sync request is now required.",
                      dropped, runtime->host ? runtime->host : "?", runtime->port, server.rreplay_pending_max_entries);
            return NULL;
        }
    }
    return entry;
}

static valkeyUpstreamRuntime *findCurrentPrimaryUpstreamRuntime(void) {
    if (server.upstream_runtime == NULL) return NULL;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (upstreamRuntimeIsCurrentPrimary(runtime)) return runtime;
    }
    return NULL;
}

/* The argv of a write of the full key: RESTORE ... REPLACE [ABSTTL], or DEL if the key does not exist. */
robj **replicationMMFullKeyArgv(int dbid, robj *key, int *argcp) {
    serverDb *db = createDatabaseIfNeeded(dbid);
    robj *o = dbFind(db, objectGetVal(key));
    robj **argv;
    if (o == NULL) {
        argv = zmalloc(sizeof(robj *) * 2);
        argv[0] = createStringObject("DEL", 3);
        argv[1] = key;
        incrRefCount(key);
        *argcp = 2;
        return argv;
    }
    rio payload;
    createDumpPayload(&payload, o, key, dbid);
    long long expire = getExpire(db, key);
    int argc = expire == -1 ? 5 : 6;
    argv = zmalloc(sizeof(robj *) * argc);
    argv[0] = createStringObject("RESTORE", 7);
    argv[1] = key;
    incrRefCount(key);
    argv[2] = createStringObjectFromLongLong(expire == -1 ? 0 : expire);
    argv[3] = createObject(OBJ_STRING, payload.io.buffer.ptr);
    argv[4] = createStringObject("REPLACE", 7);
    if (expire != -1) argv[5] = createStringObject("ABSTTL", 6);
    *argcp = argc;
    return argv;
}

/* The target database of COPY with the DB option, or -1. */
static int mmCopyTargetDb(robj **argv, int argc) {
    for (int i = 3; i + 1 < argc; i++) {
        long long db;
        if (sdsEncodedObject(argv[i]) && !strcasecmp(objectGetVal(argv[i]), "db") && getLongLongFromObject(argv[i + 1], &db) == C_OK)
            return (int)db;
    }
    return -1;
}

/* Return 1 if a local write computes a written key from another key: a written key and a key that the write reads
 * (CMD_KEY_ACCESS) have different names, or a written key that the write replaces (CMD_KEY_OW, for example SORT k STORE k
 * or SUNIONSTORE k k) is also a key that it reads, or MOVE, or COPY with DB. A peer that applies such a write computes
 * the value from its own keys, so the effect must go out. A list write (mm_list.c) and a consumer group command are not
 * such writes. */
static int mmDerivedWrite(struct serverCommand *cmd, robj **argv, int argc) {
    if (cmd == NULL || !(cmd->flags & CMD_WRITE) || streamIsGroupCommand(argv, argc)) return 0;
    if (cmd->proc == moveCommand) return argc == 3;
    if (cmd->proc == copyCommand && mmCopyTargetDb(argv, argc) >= 0) return 1;
    if ((cmd->acl_categories & ACL_CATEGORY_LIST) &&
        !(cmd->acl_categories & (ACL_CATEGORY_SET | ACL_CATEGORY_SORTEDSET | ACL_CATEGORY_HASH | ACL_CATEGORY_STRING | ACL_CATEGORY_STREAM)))
        return 0;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    int derived = 0;
    for (int i = 0; i < numkeys && !derived; i++) {
        if (result.keys[i].flags & CMD_KEY_RO) continue;
        for (int j = 0; j < numkeys && !derived; j++) {
            if (i == j || !(result.keys[j].flags & CMD_KEY_ACCESS)) continue;
            derived = (result.keys[i].flags & CMD_KEY_OW) || !equalStringObjects(argv[result.keys[i].pos], argv[result.keys[j].pos]);
        }
    }
    getKeysFreeResult(&result);
    return derived;
}

static void freeOwnedArgvVector(robj **argv, int argc);

static void mmDerivedPropagateFullKey(int dbid, robj *key, uint64_t ts, int target, int slot) {
    int argc;
    robj **argv = replicationMMFullKeyArgv(dbid, key, &argc);
    server.mm_op_ts = ts;
    alsoPropagate(dbid, argv, argc, target, slot);
    freeOwnedArgvVector(argv, argc);
}

static void mmDerivedPropagateOp(int dbid, const char *name, robj *key, robj *arg, uint64_t ts, int target, int slot) {
    robj *argv[3] = {createStringObject(name, strlen(name)), key, arg};
    server.mm_op_ts = ts;
    alsoPropagate(dbid, argv, arg ? 3 : 2, target, slot);
    decrRefCount(argv[0]);
}

/* A local write that computes a written key from other keys (mmDerivedWrite()) goes out as its effect after the write, so
 * all nodes get the same value, also if a source key has a concurrent write on another node:
 * - SMOVE: SREM of the member from the source and SADD to the destination
 * - MOVE: DEL of the key, and a write of the full key in the target database
 * - other writes: a write of the full key (RESTORE, or DEL if the key does not exist) for each written key, in the target database for COPY with DB
 * All these effects have the clock of the write. A list key that the write changed gets this clock as base clock on
 * this node (mmListAlsoPropagated() at the first effect) and on the peers (the clock of its own effect), so the list
 * writes of this node that follow find the same base IDs on all nodes.
 * Return 1 if the write was propagated here. */
int replicationMMDerivedPropagate(int dbid, robj **argv, int argc, int target, int slot) {
    static int propagating = 0;
    if (propagating || server.loading || server.rreplay_exec_depth > 0 || argc < 2) return 0;
    client *cc = server.current_client;
    if (cc && (cc->flag.primary || cc->flag.replica || cc->slot_migration_job || cc->id == CLIENT_ID_AOF)) return 0;
    struct serverCommand *cmd = lookupCommand(argv, argc);
    if (!mmDerivedWrite(cmd, argv, argc)) return 0;
    propagating++;
    uint64_t ts = server.mm_op_ts ? server.mm_op_ts : replicationMMNextLocalClock();
    if (cmd->proc == smoveCommand) {
        mmDerivedPropagateOp(dbid, "SREM", argv[1], argv[3], ts, target, slot);
        mmDerivedPropagateOp(dbid, "SADD", argv[2], argv[3], ts, target, slot);
    } else if (cmd->proc == moveCommand) {
        long long db;
        if (getLongLongFromObject(argv[2], &db) == C_OK) {
            mmDerivedPropagateOp(dbid, "DEL", argv[1], NULL, ts, target, slot);
            mmDerivedPropagateFullKey((int)db, argv[1], ts, target, slot);
        }
    } else {
        int copy_db = cmd->proc == copyCommand ? mmCopyTargetDb(argv, argc) : -1;
        getKeysResult result;
        initGetKeysResult(&result);
        int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
        for (int i = 0; i < numkeys; i++) {
            int pos = result.keys[i].pos;
            if (pos <= 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
            int seen = 0;
            for (int j = 0; j < i && !seen; j++)
                seen = !(result.keys[j].flags & CMD_KEY_RO) && equalStringObjects(argv[result.keys[j].pos], argv[pos]);
            if (seen) continue;
            mmDerivedPropagateFullKey(copy_db >= 0 && pos == 2 ? copy_db : dbid, argv[pos], ts, target, slot);
        }
        getKeysFreeResult(&result);
    }
    server.mm_op_ts = 0;
    propagating--;
    return 1;
}

/* Return 1 if a client write must be rejected, because it cannot replicate to the peers (MM only).
 * SWAPDB: the MVCC state and the order of frames are per key, and a swap of databases needs a global order of swaps (Q-20).
 * processCommand() rejects it before a transaction runs, and swapdbCommand() also from a script, a function or a module. */
int replicationMMCommandCannotReplicate(struct serverCommand *cmd) {
    if (!server.active_replica || !server.multi_master || cmd == NULL) return 0;
    return cmd->proc == swapdbCommand;
}

/* Return 1 if the command is a FUNCTION LOAD, DELETE, FLUSH or RESTORE (MM only). The libraries go to the peers in RREPLAY
 * frames (mmFuncStampLocal()), so such a command that is not in a frame on the primary link is from a node of an older
 * version, which keeps its libraries local. */
static int mmFuncIsWriteCommand(robj **argv, int argc) {
    if (!server.active_replica || !server.multi_master || argc < 2) return 0;
    if (strcasecmp(objectGetVal(argv[0]), "function") != 0) return 0;
    struct serverCommand *cmd = lookupCommand(argv, argc);
    if (cmd == NULL) return 0;
    return cmd->proc == functionLoadCommand || cmd->proc == functionDeleteCommand ||
           cmd->proc == functionFlushCommand || cmd->proc == functionRestoreCommand;
}

static int upstreamRuntimeLinkIsUp(valkeyUpstreamRuntime *runtime) {
    return runtime->link_client && runtime->link_client->conn && connGetState(runtime->link_client->conn) == CONN_STATE_CONNECTED;
}

static int clientIsRReplayPeerLink(const client *c);

/* Set replicates_from_us of each upstream: the upstream is an online replica of this node (same address and port).
 * Set links_to_us of each upstream: a forward link of the upstream (same origin ID) is connected to this node, so the
 * upstream has this node as upstream and can merge from this node.
 * A flag stays while the links are down. It goes to 0 only if the link to the upstream is up and the upstream was
 * not seen in that role for 60 seconds. */
static void upstreamRuntimeUpdateReplicatesFromUs(void) {
    if (!server.active_replica || !server.multi_master || server.upstream_runtime == NULL) return;
    listIter li, ri;
    listNode *ln, *rn;
    dict *linked = NULL;
    listRewind(server.clients, &ri);
    while ((rn = listNext(&ri)) != NULL) {
        client *c = listNodeValue(rn);
        if (!clientIsRReplayPeerLink(c) || c->repl_data->replica_uuid == NULL) continue;
        if (linked == NULL) linked = dictCreate(&stringSetDictType);
        if (dictFind(linked, c->repl_data->replica_uuid) == NULL) dictAdd(linked, sdsdup(c->repl_data->replica_uuid), NULL);
    }
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime->host == NULL) continue;
        int seen = 0;
        listRewind(server.replicas, &ri);
        while (!seen && (rn = listNext(&ri)) != NULL) {
            client *replica = listNodeValue(rn);
            if (replica->repl_data == NULL || replica->repl_data->repl_state != REPLICA_STATE_ONLINE) continue;
            seen = replicaIsNode(replica, runtime->host, runtime->port);
        }
        if (linked && runtime->peer_origin_id && dictFind(linked, runtime->peer_origin_id)) {
            runtime->links_to_us = 1;
            runtime->links_to_us_seen = server.unixtime;
        } else if (runtime->links_to_us && upstreamRuntimeLinkIsUp(runtime) && server.unixtime - runtime->links_to_us_seen > 60) {
            runtime->links_to_us = 0;
        }
        if (seen && runtime->repair_pending && server.unixtime > runtime->repair_requested_at) {
            runtime->repair_pending = 0;
            serverLog(LL_NOTICE, "Upstream %s:%d is an online replica of this node: the lost frames are repaired.",
                      runtime->host, runtime->port);
        }
        if (seen) {
            runtime->replicates_from_us = 1;
            runtime->replicates_from_us_seen = server.unixtime;
        } else if (runtime->replicates_from_us && upstreamRuntimeLinkIsUp(runtime) &&
                   server.unixtime - runtime->replicates_from_us_seen > 60) {
            runtime->replicates_from_us = 0;
        }
    }
    if (linked) dictRelease(linked);
}

/* Multi-master: handle a command on the primary link that is not in an RREPLAY frame and that is local to the primary
 * (PROPAGATE_MM_LOCAL):
 * - A DEL, UNLINK or HDEL is an expire or eviction delete of the primary. This node expires keys and fields itself
 *   and evicts for its own memory: delete only the keys and fields that are expired here (as a local expire, with its
 *   own propagation).
 * - A FUNCTION LOAD, DELETE, FLUSH or RESTORE that is not in a frame is from a node of an older version, which keeps
 *   its libraries local (mmFuncIsWriteCommand()): ignore it.
 * - A consumer group command is local to the primary (streamIsGroupCommand()): ignore it.
 * - A command without the WRITE flag that the primary sent to its plain replicas (for example PFCOUNT, which updates the
 *   cached cardinality of a HyperLogLog): ignore it.
 * In these cases, do not apply the command and do not proxy it to the replicas of this node.
 * - A SELECT is for the local commands after it: apply it, but do not proxy it. The replicas of this node get only
 *   frames with their own database from the stream, and this node selects their database for its own commands
 *   (replicas_eldb). A proxied SELECT changes it without this node knowing, and in a mesh it goes back and forth.
 * Return 1 if the command was handled here. */
int replicationMMHandlePrimaryLocalCommand(client *c) {
    if (!server.active_replica || !server.multi_master || !c->flag.primary || server.rreplay_exec_depth != 0) return 0;
    if (c->cmd == NULL) return 0;
    if (c->cmd->proc == selectCommand) {
        c->flag.skip_stream_proxy = 1;
        return 0;
    }
    if (mmFuncIsWriteCommand(c->argv, c->argc) || c->cmd->proc == mvccstateCommand || streamIsGroupCommand(c->argv, c->argc) ||
        (!(c->cmd->flags & CMD_WRITE) && (c->cmd->flags & CMD_MAY_REPLICATE))) {
        c->flag.skip_stream_proxy = 1;
        return 1;
    }
    if (c->cmd->proc != delCommand && c->cmd->proc != unlinkCommand && c->cmd->proc != hdelCommand) return 0;
    mstime_t now = commandTimeSnapshot();
    if (c->cmd->proc == hdelCommand) {
        robj *o = dbFind(c->db, objectGetVal(c->argv[1]));
        if (o && o->type == OBJ_HASH)
            dbReclaimExpiredFields(o, c->db, now, ULONG_MAX, getKVStoreIndexForKey(objectGetVal(c->argv[1])));
    } else {
        for (int j = 1; j < c->argc; j++) {
            long long when = getExpire(c->db, c->argv[j]);
            if (when != -1 && when <= now) deleteExpiredKeyAndPropagateWithDictIndex(c->db, c->argv[j], getKVStoreIndexForKey(objectGetVal(c->argv[j])));
        }
    }
    postExecutionUnitOperations();
    c->flag.skip_stream_proxy = 1;
    return 1;
}

/* Return 1 when client writes must be rejected: the replay queue of the current primary is full (MM only).
 * A primary that also replicates from this node gets the writes with PSYNC or with a full sync with merge, and a primary
 * that has this node as upstream (a mesh) merges from this node after an overflow, so the node does not reject. */
int replicationPrimaryReplayQueueIsFull(void) {
    if (!server.active_replica || !server.multi_master || server.primary_host == NULL) return 0;
    if (server.rreplay_pending_max_entries <= 0) return 0;
    valkeyUpstreamRuntime *runtime = findCurrentPrimaryUpstreamRuntime();
    if (runtime == NULL || runtime->replay_pending_frames == NULL || runtime->replicates_from_us || runtime->links_to_us) return 0;
    return (unsigned long long)listLength(runtime->replay_pending_frames) >=
           (unsigned long long)server.rreplay_pending_max_entries;
}

static void queueUpstreamForwardCommand(client *c, int argc, const char **argv, const size_t *argv_lens);

/* Send a queued frame. A frame that was moved from another node (-MMMOVED) goes after REPLCONF mm-moved <replay-id>:
 * the node then does not drop it as a copy because of its replay id. */
static void upstreamRuntimeSendReplayFrameNow(valkeyUpstreamRuntime *runtime, rreplayPendingFrame *entry) {
    if (entry == NULL) return;
    const sds frame = entry->frame;
    const unsigned long long replay_id = entry->replay_id;
    if (runtime == NULL || frame == NULL) return;
    if (runtime->link_client == NULL || runtime->link_client->conn == NULL ||
        connGetState(runtime->link_client->conn) != CONN_STATE_CONNECTED) {
        return;
    }
    if (entry->moved) {
        char id[32];
        int id_len = ll2string(id, sizeof(id), (long long)replay_id);
        const char *argv[] = {"REPLCONF", "mm-moved", id};
        size_t lens[] = {8, 8, (size_t)id_len};
        queueUpstreamForwardCommand(runtime->link_client, 3, argv, lens);
    }
    runtime->link_client->flag.primary_force_reply = 1;
    addReplyProto(runtime->link_client, frame, sdslen(frame));
    runtime->link_client->flag.primary_force_reply = 0;
    entry->sent_once = 1;
    if (replay_id > 0) upstreamRuntimeTrackReplaySent(runtime, replay_id);
}

static void upstreamRuntimeSendReplayFrameRawNow(valkeyUpstreamRuntime *runtime, const sds frame, unsigned long long replay_id) {
    if (runtime == NULL || frame == NULL) return;
    if (runtime->link_client == NULL || runtime->link_client->conn == NULL ||
        connGetState(runtime->link_client->conn) != CONN_STATE_CONNECTED) {
        return;
    }

    runtime->link_client->flag.primary_force_reply = 1;
    addReplyProto(runtime->link_client, frame, sdslen(frame));
    runtime->link_client->flag.primary_force_reply = 0;
    if (replay_id > 0) upstreamRuntimeTrackReplaySent(runtime, replay_id);
}

static void upstreamRuntimeFlushPendingReplayQueue(valkeyUpstreamRuntime *runtime) {
    if (!upstreamRuntimeSupportsReplayQueue(runtime) || runtime->replay_pending_frames == NULL) return;
    if (runtime->link_client == NULL || runtime->link_client->conn == NULL ||
        connGetState(runtime->link_client->conn) != CONN_STATE_CONNECTED) {
        return;
    }

    listIter li;
    listNode *ln;
    listRewind(runtime->replay_pending_frames, &li);
    while ((ln = listNext(&li)) != NULL) {
        rreplayPendingFrame *entry = listNodeValue(ln);
        if (entry == NULL || entry->frame == NULL || entry->replay_id == 0) continue;
        if (entry->sent_once) continue;
        upstreamRuntimeSendReplayFrameNow(runtime, entry);
    }
}

static void upstreamRuntimeTrackReplaySent(valkeyUpstreamRuntime *runtime, unsigned long long replay_id) {
    if (runtime == NULL || replay_id == 0) return;
    runtime->replay_tx_frames++;
    if (replay_id > runtime->replay_last_sent_id) runtime->replay_last_sent_id = replay_id;
    runtime->reploff = (long long)runtime->replay_last_sent_id;
}

static void upstreamRuntimeTrackReplayReceived(valkeyUpstreamRuntime *runtime, unsigned long long replay_id) {
    if (runtime == NULL) return;
    runtime->replay_rx_frames++;
    if (replay_id > runtime->replay_last_received_id) runtime->replay_last_received_id = replay_id;
    runtime->reploff = (long long)runtime->replay_last_acked_id;
}

static void upstreamRuntimeTrackReplayAck(valkeyUpstreamRuntime *runtime, unsigned long long replay_id) {
    if (runtime == NULL || replay_id == 0) return;
    runtime->replay_ack_frames++;
    if (replay_id > runtime->replay_last_acked_id) runtime->replay_last_acked_id = replay_id;
    runtime->reploff = (long long)runtime->replay_last_acked_id;
    upstreamRuntimeConsumeAckedPendingReplay(runtime);
}

static void disconnectUpstreamForwardingLink(valkeyUpstreamRuntime *runtime, int async_free) {
    if (runtime == NULL) return;

    if (runtime->forward_conn) {
        connClose(runtime->forward_conn);
        runtime->forward_conn = NULL;
    }

    if (runtime->replybuf) {
        sdsfree(runtime->replybuf);
        runtime->replybuf = NULL;
    }

    upstreamRuntimeHandleLinkLost(runtime);

    if (runtime->link_client) {
        client *link_client = runtime->link_client;
        runtime->link_client = NULL;
        if (async_free)
            freeClientAsync(link_client);
        else
            freeClient(link_client);
    }

    runtime->active_link = 0;
    runtime->repl_state = REPL_STATE_NONE;
    runtime->reploff = (long long)runtime->replay_last_acked_id;
    runtime->last_io_sec = -1;
}

/* Free a link. Outside cluster mode the progress of the origin of the upstream goes too. In cluster mode it stays: the
 * link of the other direction (the frames of the origin to this node) is not this link, and the origin can still have
 * frames in flight to this node. It goes with REPLCONF mm-unlink or after mvcc-tombstone-max-age (mmOriginProgressCron()). */
static void freeUpstreamRuntimeEntry(valkeyUpstreamRuntime *runtime) {
    if (runtime == NULL) return;
    mmClusterForgetRuntime(runtime);
    disconnectUpstreamForwardingLink(runtime, 1);
    if (runtime->peer_origin_id) {
        mmCoverForgetOrigin(runtime->peer_origin_id);
        if (!server.cluster_enabled) dictDelete(server.mm_origin_progress, runtime->peer_origin_id);
    }
    sdsfree(runtime->peer_origin_id);
    sdsfree(runtime->mm_prev_origin_id);
    if (runtime->replay_pending_frames) {
        listRelease(runtime->replay_pending_frames);
        runtime->replay_pending_frames = NULL;
    }
    if (runtime->mm_cover_runs) dictRelease(runtime->mm_cover_runs);
    sdsfree(runtime->merged_token);
    sdsfree(runtime->host);
    zfree(runtime);
}

static int upstreamEndpointMatches(const valkeyUpstream *upstream, const char *host, int port) {
    if (upstream == NULL || upstream->host == NULL || host == NULL) return 0;
    return port == upstream->port && !strcasecmp(upstream->host, host);
}

static int upstreamRuntimeMatches(const valkeyUpstreamRuntime *runtime, const char *host, int port) {
    if (runtime == NULL || runtime->host == NULL || host == NULL) return 0;
    return port == runtime->port && !strcasecmp(runtime->host, host);
}

static listNode *findConfiguredUpstreamNode(const char *host, int port) {
    if (server.upstreams == NULL || host == NULL) return NULL;

    listIter li;
    listNode *ln;
    listRewind(server.upstreams, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstream *upstream = listNodeValue(ln);
        if (upstreamEndpointMatches(upstream, host, port)) return ln;
    }
    return NULL;
}

static listNode *findUpstreamRuntimeNode(const char *host, int port) {
    if (server.upstream_runtime == NULL || host == NULL) return NULL;

    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (upstreamRuntimeMatches(runtime, host, port)) return ln;
    }
    return NULL;
}

static valkeyUpstreamRuntime *ensureUpstreamRuntimeEntry(const char *host, int port) {
    if (server.upstream_runtime == NULL || host == NULL) return NULL;
    if (port <= 0 || port > 65535) return NULL;

    listNode *ln = findUpstreamRuntimeNode(host, port);
    if (ln) return listNodeValue(ln);

    valkeyUpstreamRuntime *runtime = zcalloc(sizeof(*runtime));
    runtime->host = sdsnew(host);
    runtime->port = port;
    runtime->link_client = NULL;
    runtime->forward_conn = NULL;
    runtime->replybuf = NULL;
    runtime->active_link = 0;
    runtime->repl_state = REPL_STATE_NONE;
    runtime->reploff = -1;
    runtime->last_io_sec = -1;
    runtime->last_connect_attempt_sec = -1;
    runtime->replay_last_sent_id = 0;
    runtime->replay_last_acked_id = 0;
    runtime->replay_last_received_id = 0;
    runtime->replay_tx_frames = 0;
    runtime->replay_rx_frames = 0;
    runtime->replay_ack_frames = 0;
    runtime->replay_pending_dropped = 0;
    runtime->replay_fullsync_requests = 0;
    runtime->replay_fullsync_required = 0;
    runtime->replay_dropped_inflight = 0;
    runtime->peer_origin_id = NULL;
    runtime->mm_prev_origin_id = NULL;
    runtime->mm_cover_runs = NULL;
    runtime->mm_clock_unsupported = 0;
    runtime->mm_digest_unsupported = 0;
    runtime->mm_links_unsupported = 0;
    runtime->mm_boot_unsupported = 0;
    runtime->mm_waiting_unsupported = 0;
    runtime->mm_waiting_sent = ULLONG_MAX;
    runtime->mm_cover_unsupported = 0;
    runtime->mm_wallclock_unsupported = 0;
    runtime->mm_hold_unsupported = 0;
    runtime->mm_publish_unsupported = 0;
    runtime->mm_wall_next = 0;
    memset(runtime->mm_wall_time, 0, sizeof(runtime->mm_wall_time));
    runtime->mm_links_peer_known = 0;
    runtime->mm_mesh_unsupported = 0;
    runtime->mm_mesh_peer_known = 0;
    runtime->mm_mesh_peer_digest = 0;
    runtime->mm_mesh_sent_changes = 0;
    runtime->mm_clock_sent = 0;
    runtime->repair_pending = 0;
    runtime->repair_requested_at = 0;
    runtime->replay_pending_frames = listCreate();
    if (runtime->replay_pending_frames) {
        runtime->replay_pending_frames->free = freeRReplayPendingFrame;
    }
    listAddNodeTail(server.upstream_runtime, runtime);
    return runtime;
}

static void mmRelayPendingOfRemovedUpstream(valkeyUpstreamRuntime *runtime);

static void removeUpstreamRuntimeEntry(const char *host, int port) {
    listNode *ln = findUpstreamRuntimeNode(host, port);
    if (ln == NULL) return;
    valkeyUpstreamRuntime *runtime = listNodeValue(ln);
    listDelNode(server.upstream_runtime, ln);
    mmRelayPendingOfRemovedUpstream(runtime);
    freeUpstreamRuntimeEntry(runtime);
}

static void clearUpstreamRuntimeEntries(void) {
    if (server.upstream_runtime == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        freeUpstreamRuntimeEntry(listNodeValue(ln));
    }
    listEmpty(server.upstream_runtime);
}

static void recomputeUpstreamRuntimeActiveState(void) {
    if (server.upstream_runtime == NULL) return;

    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime == NULL) continue;
        runtime->active_link = 0;
        runtime->repl_state = REPL_STATE_NONE;
        runtime->reploff = (long long)runtime->replay_last_acked_id;
        runtime->last_io_sec = -1;

        if (upstreamRuntimeIsCurrentPrimary(runtime)) {
            runtime->active_link = (server.primary != NULL);
            runtime->repl_state = server.repl_state;
            if (server.primary) {
                runtime->reploff = server.primary->repl_data->reploff;
                runtime->last_io_sec = server.unixtime - server.primary->last_interaction;
            } else if (server.cached_primary) {
                runtime->reploff = server.cached_primary->repl_data->reploff;
                runtime->last_io_sec = server.repl_transfer_lastio > 0 ? server.unixtime - server.repl_transfer_lastio : -1;
            } else if (server.repl_transfer_lastio > 0) {
                runtime->last_io_sec = server.unixtime - server.repl_transfer_lastio;
            }
            continue;
        }

        if (runtime->link_client) {
            if (runtime->link_client->conn && connGetState(runtime->link_client->conn) == CONN_STATE_CONNECTED) {
                runtime->active_link = 1;
                runtime->repl_state = REPL_STATE_CONNECTED;
                runtime->reploff = (long long)runtime->replay_last_acked_id;
                runtime->last_io_sec = server.unixtime - runtime->link_client->last_interaction;
            } else {
                disconnectUpstreamForwardingLink(runtime, 1);
            }
            continue;
        }

        if (runtime->forward_conn) {
            runtime->repl_state = REPL_STATE_CONNECTING;
            runtime->reploff = (long long)runtime->replay_last_acked_id;
            runtime->last_io_sec =
                runtime->last_connect_attempt_sec >= 0 ? server.unixtime - runtime->last_connect_attempt_sec : -1;
        }
    }
}

static void queueUpstreamForwardCommand(client *c, int argc, const char **argv, const size_t *argv_lens) {
    if (c == NULL || argc <= 0 || argv == NULL) return;
    addReplyArrayLen(c, argc);
    for (int i = 0; i < argc; i++) {
        size_t arglen = argv_lens ? argv_lens[i] : strlen(argv[i]);
        addReplyBulkCBuffer(c, argv[i], arglen);
    }
}

static void queueUpstreamForwardHandshake(client *c) {
    if (c == NULL) return;

    if (server.primary_auth) {
        const char *auth_argv[3];
        size_t auth_lens[3];
        int auth_argc = 0;
        auth_argv[auth_argc] = "AUTH";
        auth_lens[auth_argc++] = 4;
        if (server.primary_user) {
            auth_argv[auth_argc] = server.primary_user;
            auth_lens[auth_argc++] = strlen(server.primary_user);
        }
        auth_argv[auth_argc] = server.primary_auth;
        auth_lens[auth_argc++] = sdslen(server.primary_auth);
        queueUpstreamForwardCommand(c, auth_argc, auth_argv, auth_lens);
    }

    {
        const char *capa_argv[] = {"REPLCONF", "capa", REPLICA_CAPA_RREPLAY_PEER_STR};
        size_t capa_lens[] = {8, 4, strlen(REPLICA_CAPA_RREPLAY_PEER_STR)};
        queueUpstreamForwardCommand(c, 3, capa_argv, capa_lens);
    }
    {
        const char *uuid_argv[] = {"REPLCONF", "uuid", server.mm_origin_id};
        size_t uuid_lens[] = {8, 4, CONFIG_RUN_ID_SIZE};
        queueUpstreamForwardCommand(c, 3, uuid_argv, uuid_lens);
    }
    {
        char boot[32];
        snprintf(boot, sizeof(boot), "%llu", server.rreplay_boot_seq);
        const char *boot_argv[] = {"REPLCONF", "mm-boot", boot};
        size_t boot_lens[] = {8, 7, strlen(boot)};
        queueUpstreamForwardCommand(c, 3, boot_argv, boot_lens);
    }
    if (server.cluster_enabled) {
        const char *origin_argv[] = {"REPLCONF", "mm-origin", "?"};
        size_t origin_lens[] = {8, 9, 1};
        queueUpstreamForwardCommand(c, 3, origin_argv, origin_lens);
    }
}

/* Return 1 for a bind address that is not the address of one interface (0.0.0.0, ::, *). */
static int addressIsWildcard(const char *host) {
    if (host == NULL || host[0] == '\0') return 1;
    if (host[0] == '-') host++;
    return !strcmp(host, "0.0.0.0") || !strcmp(host, "::") || !strcmp(host, "*") || !strcmp(host, "::*");
}

/* The address of this node as the upstream sees it: replica-announce-ip, else the local address of the forward link,
 * else the first bind address that is not a wildcard. */
static void upstreamForwardAdvertisedHost(valkeyUpstreamRuntime *runtime, char *buf, size_t buflen) {
    if (server.replica_announce_ip && server.replica_announce_ip[0] != '\0') {
        valkey_strlcpy(buf, server.replica_announce_ip, buflen);
        return;
    }
    if (runtime->link_client && runtime->link_client->conn && connAddrSockName(runtime->link_client->conn, buf, buflen, NULL) != -1 &&
        !addressIsWildcard(buf))
        return;
    for (int i = 0; i < server.bindaddr_count; i++) {
        if (!addressIsWildcard(server.bindaddr[i])) {
            valkey_strlcpy(buf, server.bindaddr[i][0] == '-' ? server.bindaddr[i] + 1 : server.bindaddr[i], buflen);
            return;
        }
    }
    valkey_strlcpy(buf, "127.0.0.1", buflen);
}

static int upstreamForwardAdvertisedPort(void) {
    if (server.replica_announce_port > 0) return server.replica_announce_port;
    if (server.tls_replication && server.tls_port > 0) return server.tls_port;
    return server.port;
}

/* Ask the upstream to sync from this node, because frames for it were lost (queue overflow, restart, or in cluster mode
 * frames without a known owner):
 * - standalone: REPLICAOF <this node>. The request is sent again on each new link until the upstream is an online
 *   replica of this node (repair_pending).
 * - cluster mode: REPLCONF mm-repair <this node>. The peer merges an RDB of this node in a separate session (008 C6).
 *   The request is sent again on each new link until the peer confirms a merge from a session that started after the
 *   request (REPLCONF mm-merged). */
static void upstreamRuntimeRequestPeerFullResync(valkeyUpstreamRuntime *runtime) {
    if (runtime == NULL || runtime->link_client == NULL) return;
    if (!runtime->replay_fullsync_required && !runtime->repair_pending) return;

    char host[NET_IP_STR_LEN];
    upstreamForwardAdvertisedHost(runtime, host, sizeof(host));
    int port = upstreamForwardAdvertisedPort();
    char portbuf[32];
    ll2string(portbuf, sizeof(portbuf), port);

    if (server.cluster_enabled) {
        sds addr = sdscatfmt(sdsempty(), "%s:%i", host, port);
        const char *argv[] = {"REPLCONF", "mm-repair", addr};
        size_t argv_lens[] = {8, 9, sdslen(addr)};
        queueUpstreamForwardCommand(runtime->link_client, 3, argv, argv_lens);
        sdsfree(addr);
        runtime->repair_sent_ms = mstime();
    } else {
        const char *argv[] = {"REPLICAOF", host, portbuf};
        size_t argv_lens[] = {9, strlen(host), strlen(portbuf)};
        queueUpstreamForwardCommand(runtime->link_client, 3, argv, argv_lens);
    }

    runtime->replay_fullsync_requests++;
    if (!runtime->repair_pending) runtime->repair_requested_at = server.unixtime;
    runtime->repair_pending = 1;
    if (runtime->replay_fullsync_required) {
        runtime->replay_fullsync_required = 0;
        runtime->replay_dropped_inflight = 0;
        if (runtime->replay_pending_frames) listEmpty(runtime->replay_pending_frames);
    }
    serverLog(LL_WARNING, "Asked upstream %s:%d to merge from this node (%s %s %d): it can miss frames of this node.",
              runtime->host ? runtime->host : "?", runtime->port, server.cluster_enabled ? "REPLCONF mm-repair" : "REPLICAOF",
              host, port);
}

static void mmDivergenceRepairRequest(valkeyUpstreamRuntime *runtime);
static void mmLinkStateReply(valkeyUpstreamRuntime *runtime, sds value);
static void mmMeshReply(valkeyUpstreamRuntime *runtime, const char *p, size_t len);
static void mmMeshLoad(void);
static void mmMeshUpstreamOrigin(valkeyUpstreamRuntime *runtime);
static void mmFlowReceive(long long ttl, long long hops, const char *from);
static int mmFlowParse(const char *p, size_t len, long long *ttl, long long *hops);

/* +MMWALLCLOCK <t0> <t1>: the reply to REPLCONF mm-wallclock <t0>, sent at t0, with the wall clock t1 of the upstream.
 * As NTP: the offset is t1 minus the middle of the round trip, with an error of at most half the round trip time.
 * An older sample whose error range does not overlap the range of the new sample is from before a clock step: it is removed. */
static void mmWallclockReply(valkeyUpstreamRuntime *runtime, const char *p, size_t len) {
    long long t0, t1;
    const char *sp = memchr(p, ' ', len);
    if (sp == NULL || !string2ll(p, sp - p, &t0) || !string2ll(sp + 1, len - (sp + 1 - p), &t1)) return;
    long long t2 = ustime() + server.debug_mm_wallclock_reply_delay;
    if (t0 <= 0 || t2 < t0) return;
    int i = runtime->mm_wall_next;
    long long rtt = t2 - t0, offset = t1 - (t0 + (t2 - t0) / 2);
    for (int j = 0; j < MM_WALL_SAMPLES; j++) {
        if (j == i || runtime->mm_wall_time[j] == 0) continue;
        long long diff = runtime->mm_wall_offset[j] - offset;
        if ((diff < 0 ? -diff : diff) > (runtime->mm_wall_rtt[j] + rtt) / 2 + 1) runtime->mm_wall_time[j] = 0;
    }
    runtime->mm_wall_rtt[i] = rtt;
    runtime->mm_wall_offset[i] = offset;
    runtime->mm_wall_time[i] = server.unixtime;
    runtime->mm_wall_next = (i + 1) % MM_WALL_SAMPLES;
}

#define MM_WALL_MAX_AGE 10

/* The wall clock offset of an upstream: the sample with the lowest round trip time of the last MM_WALL_MAX_AGE seconds.
 * A frame queue on the link makes a long round trip, so such a sample is not used. Return 0 if there is no sample. */
int replicationMMWallclockOf(valkeyUpstreamRuntime *runtime, long long *offset, long long *rtt) {
    int best = -1;
    for (int i = 0; i < MM_WALL_SAMPLES; i++) {
        if (runtime->mm_wall_time[i] == 0 || server.unixtime - runtime->mm_wall_time[i] > MM_WALL_MAX_AGE) continue;
        if (best < 0 || runtime->mm_wall_rtt[i] < runtime->mm_wall_rtt[best]) best = i;
    }
    if (best < 0) return 0;
    *offset = runtime->mm_wall_offset[best];
    *rtt = runtime->mm_wall_rtt[best];
    return 1;
}

static void mmDigestUpstreamDiverged(valkeyUpstreamRuntime *runtime);

static int processUpstreamForwardReplyBuffer(valkeyUpstreamRuntime *runtime) {
    if (runtime == NULL || runtime->replybuf == NULL) return C_OK;

    while (1) {
        char *eol = strstr(runtime->replybuf, "\r\n");
        if (eol == NULL) break;

        size_t line_len = (size_t)(eol - runtime->replybuf);
        int should_disconnect = 0;
        if (line_len > 0) {
            char prefix = runtime->replybuf[0];
            if (prefix == ':') {
                long long replay_id = 0;
                if (line_len > 1 && string2ll(runtime->replybuf + 1, line_len - 1, &replay_id) &&
                    replay_id > 0) {
                    upstreamRuntimeTrackReplayAck(runtime, (unsigned long long)replay_id);
                }
            } else if (prefix == '+') {
                if (line_len == 10 + CONFIG_RUN_ID_SIZE && !strncmp(runtime->replybuf, "+MMORIGIN ", 10)) {
                    sds id = sdsnewlen(runtime->replybuf + 10, CONFIG_RUN_ID_SIZE);
                    if (isValidReplicationUUID(id)) {
                        if (runtime->mm_cluster) mmClusterPeerOrigin(runtime, id);
                        sdsfree(runtime->peer_origin_id);
                        runtime->peer_origin_id = id;
                        mmMeshUpstreamOrigin(runtime);
                    } else {
                        sdsfree(id);
                    }
                } else if (line_len == 11 && !strncmp(runtime->replybuf, "+MMUNLINKED", 11)) {
                    runtime->mm_unlinked = 1;
                } else if (line_len == 9 && !strncmp(runtime->replybuf, "+MMREPAIR", 9)) {
                    mmDivergenceRepairRequest(runtime);
                } else if (line_len == 11 && !strncmp(runtime->replybuf, "+MMDIVERGED", 11)) {
                    mmDigestUpstreamDiverged(runtime);
                } else if (line_len > 13 && !strncmp(runtime->replybuf, "+MMWALLCLOCK ", 13)) {
                    mmWallclockReply(runtime, runtime->replybuf + 13, line_len - 13);
                } else if (line_len > 8 && !strncmp(runtime->replybuf, "+MMMESH ", 8)) {
                    mmMeshReply(runtime, runtime->replybuf + 8, line_len - 8);
                } else if (line_len > 8 && !strncmp(runtime->replybuf, "+MMHOLD ", 8)) {
                    long long ttl, hops;
                    if (mmFlowParse(runtime->replybuf + 8, line_len - 8, &ttl, &hops) == C_OK) mmFlowReceive(ttl, hops, runtime->peer_origin_id);
                } else if (line_len > 9 && !strncmp(runtime->replybuf, "+MMLINKS ", 9)) {
                    sds value = sdsnewlen(runtime->replybuf + 9, line_len - 9);
                    mmLinkStateReply(runtime, value);
                    sdsfree(value);
                }
            } else if (prefix == '-') {
                sds line = sdsnewlen(runtime->replybuf, line_len);
                if (line_len >= 32 && !strncmp(line, "-ERR unknown command 'MMPUBLISH'", 32)) {
                    if (!runtime->mm_publish_unsupported)
                        serverLog(LL_NOTICE, "Upstream %s:%d does not support MMPUBLISH. It does not get the Pub/Sub messages of the mesh.",
                                  runtime->host ? runtime->host : "?", runtime->port);
                    runtime->mm_publish_unsupported = 1;
                } else if (line_len > 9 && !strncmp(line, "-MMMOVED ", 9)) {
                    if (mmClusterFrameMoved(runtime, line, line_len) != C_OK) {
                        serverLog(LL_WARNING, "Reply on multi-master peer link %s:%d does not match the queue: %s",
                                  runtime->host ? runtime->host : "?", runtime->port, line);
                        should_disconnect = 1;
                    }
                } else if (strstr(line, "mm-origin")) {
                    serverLog(LL_NOTICE, "Upstream %s:%d did not give its origin ID (REPLCONF mm-origin): %s",
                              runtime->host ? runtime->host : "?", runtime->port, line);
                } else if (strstr(line, "mm-merged")) {
                    serverLog(LL_WARNING, "Upstream %s:%d does not support REPLCONF mm-merged.", runtime->host ? runtime->host : "?", runtime->port);
                } else if (strstr(line, "mm-repair")) {
                    serverLog(LL_WARNING, "Upstream %s:%d does not support REPLCONF mm-repair: it cannot merge the frames of this node that it lost.",
                              runtime->host ? runtime->host : "?", runtime->port);
                } else if (strstr(line, "mm-unlink")) {
                    serverLog(LL_NOTICE, "Upstream %s:%d does not support REPLCONF mm-unlink. It keeps the progress of this node until mvcc-tombstone-max-age.",
                              runtime->host ? runtime->host : "?", runtime->port);
                    runtime->mm_unlinked = 1;
                } else if (strstr(line, "mm-cover")) {
                    if (!runtime->mm_cover_unsupported)
                        serverLog(LL_NOTICE, "Upstream %s:%d does not support REPLCONF mm-cover. GC by progress outside a closed mesh stops.",
                                  runtime->host ? runtime->host : "?", runtime->port);
                    runtime->mm_cover_unsupported = 1;
                    upstreamRuntimeEndCoverRuns(runtime);
                } else if (strstr(line, "mm-boot")) {
                    if (!runtime->mm_boot_unsupported)
                        serverLog(LL_NOTICE, "Upstream %s:%d does not support REPLCONF mm-boot. It uses only the dedupe window to find copies of frames of this node.",
                                  runtime->host ? runtime->host : "?", runtime->port);
                    runtime->mm_boot_unsupported = 1;
                } else if (strstr(line, "mm-waiting")) {
                    if (!runtime->mm_waiting_unsupported)
                        serverLog(LL_NOTICE, "Upstream %s:%d does not support REPLCONF mm-waiting. Its convergence check does not know the frames of this node that wait for a map.",
                                  runtime->host ? runtime->host : "?", runtime->port);
                    runtime->mm_waiting_unsupported = 1;
                } else if (strstr(line, "mm-mesh")) {
                    if (!runtime->mm_mesh_unsupported)
                        serverLog(LL_NOTICE, "Upstream %s:%d does not support REPLCONF mm-mesh. It is not in the automatic mesh.",
                                  runtime->host ? runtime->host : "?", runtime->port);
                    runtime->mm_mesh_unsupported = 1;
                } else if (strstr(line, "mm-links")) {
                    if (!runtime->mm_links_unsupported)
                        serverLog(LL_NOTICE, "Upstream %s:%d does not support REPLCONF mm-links. Relays use flooding while it is a member.",
                                  runtime->host ? runtime->host : "?", runtime->port);
                    runtime->mm_links_unsupported = 1;
                } else if (strstr(line, "mm-digest")) {
                    if (!runtime->mm_digest_unsupported)
                        serverLog(LL_NOTICE, "Upstream %s:%d does not support REPLCONF mm-digest. The convergence check stops for this upstream.",
                                  runtime->host ? runtime->host : "?", runtime->port);
                    runtime->mm_digest_unsupported = 1;
                } else if (strstr(line, "mm-hold")) {
                    if (!runtime->mm_hold_unsupported)
                        serverLog(LL_NOTICE, "Upstream %s:%d does not support REPLCONF mm-hold. It does not hold its client writes while a link of this node lags.",
                                  runtime->host ? runtime->host : "?", runtime->port);
                    runtime->mm_hold_unsupported = 1;
                } else if (strstr(line, "mm-wallclock")) {
                    if (!runtime->mm_wallclock_unsupported)
                        serverLog(LL_NOTICE, "Upstream %s:%d does not support REPLCONF mm-wallclock. Its clock is not in the clock skew check.",
                                  runtime->host ? runtime->host : "?", runtime->port);
                    runtime->mm_wallclock_unsupported = 1;
                } else if (strstr(line, "mm-clock")) {
                    if (!runtime->mm_clock_unsupported)
                        serverLog(LL_NOTICE, "Upstream %s:%d does not support REPLCONF mm-clock. GC by progress stops for this upstream.",
                                  runtime->host ? runtime->host : "?", runtime->port);
                    runtime->mm_clock_unsupported = 1;
                } else {
                    serverLog(LL_WARNING, "Error reply on multi-master peer link %s:%d: %s",
                              runtime->host ? runtime->host : "?", runtime->port, line);
                    should_disconnect = 1;
                }
                sdsfree(line);
            }
        }

        if (line_len + 2 >= sdslen(runtime->replybuf)) {
            sdsclear(runtime->replybuf);
        } else {
            sdsrange(runtime->replybuf, line_len + 2, -1);
        }

        if (should_disconnect) return C_ERR;
    }
    mmClusterSendWaiting(0);
    return C_OK;
}

static void discardUpstreamForwardReplies(connection *conn) {
    client *c = connGetPrivateData(conn);
    if (c == NULL) {
        connClose(conn);
        return;
    }

    valkeyUpstreamRuntime *runtime = findUpstreamRuntimeByLinkClient(c);

    char buf[PROTO_IOBUF_LEN];
    while (1) {
        int nread = connRead(conn, buf, sizeof(buf));
        if (nread > 0) {
            c->last_interaction = server.unixtime;
            if (runtime) {
                if (runtime->replybuf == NULL) runtime->replybuf = sdsempty();
                runtime->replybuf = sdscatlen(runtime->replybuf, buf, nread);
                if (sdslen(runtime->replybuf) > (1024 * 1024)) {
                    serverLog(LL_WARNING,
                              "Disconnecting multi-master peer link %s:%d due to oversized reply buffer",
                              runtime->host ? runtime->host : "?", runtime->port);
                    freeClientAsync(c);
                    return;
                }
                if (processUpstreamForwardReplyBuffer(runtime) == C_ERR) {
                    freeClientAsync(c);
                    return;
                }
            }
            continue;
        }
        if (nread == 0 || connGetState(conn) != CONN_STATE_CONNECTED) {
            freeClientAsync(c);
        }
        return;
    }
}

static void connectConfiguredUpstreamForwardLink(connection *conn) {
    valkeyUpstreamRuntime *runtime = connGetPrivateData(conn);
    if (runtime == NULL || runtime->forward_conn != conn) {
        connClose(conn);
        return;
    }

    runtime->forward_conn = NULL;
    if (connGetState(conn) != CONN_STATE_CONNECTED) {
        runtime->repl_state = REPL_STATE_NONE;
        runtime->active_link = 0;
        serverLog(LL_WARNING, "Error condition on multi-master peer link %s:%d: %s",
                  runtime->host ? runtime->host : "?", runtime->port, connGetLastError(conn));
        connClose(conn);
        return;
    }

    if (runtime->link_client) disconnectUpstreamForwardingLink(runtime, 1);

    client *link_client = createClient(conn);
    if (link_client == NULL) {
        connClose(conn);
        runtime->repl_state = REPL_STATE_NONE;
        return;
    }

    runtime->link_client = link_client;
    runtime->active_link = 1;
    runtime->repl_state = REPL_STATE_CONNECTED;
    runtime->reploff = -1;
    runtime->last_io_sec = 0;
    runtime->mm_clock_unsupported = 0;
    runtime->mm_digest_unsupported = 0;
    runtime->mm_links_unsupported = 0;
    runtime->mm_boot_unsupported = 0;
    runtime->mm_waiting_unsupported = 0;
    runtime->mm_waiting_sent = ULLONG_MAX;
    runtime->mm_cover_unsupported = 0;
    runtime->mm_wallclock_unsupported = 0;
    runtime->mm_hold_unsupported = 0;
    runtime->mm_publish_unsupported = 0;
    runtime->mm_wall_next = 0;
    memset(runtime->mm_wall_time, 0, sizeof(runtime->mm_wall_time));
    runtime->mm_links_peer_known = 0;
    runtime->mm_mesh_unsupported = 0;
    runtime->mm_mesh_peer_known = 0;
    runtime->mm_mesh_peer_digest = 0;
    runtime->mm_mesh_sent_changes = 0;
    if (runtime->mm_cluster && runtime->peer_origin_id) {
        sdsfree(runtime->mm_prev_origin_id);
        runtime->mm_prev_origin_id = runtime->peer_origin_id;
    } else {
        sdsfree(runtime->peer_origin_id);
    }
    runtime->peer_origin_id = NULL;

    connSetReadHandler(conn, discardUpstreamForwardReplies);
    queueUpstreamForwardHandshake(link_client);
    upstreamRuntimeRequestPeerFullResync(runtime);
    mmClusterSendMerged(runtime);
    upstreamRuntimeFlushPendingReplayQueue(runtime);
    serverLog(LL_NOTICE, "Connected multi-master peer forwarding link to %s:%d", runtime->host, runtime->port);
}

static void ensureUpstreamForwardLink(valkeyUpstreamRuntime *runtime) {
    if (runtime == NULL || runtime->host == NULL) return;
    if (runtime->link_client != NULL || runtime->forward_conn != NULL) return;
    if (runtime->last_connect_attempt_sec >= 0 &&
        (server.unixtime - runtime->last_connect_attempt_sec) < 1) {
        return;
    }

    runtime->last_connect_attempt_sec = server.unixtime;
    runtime->repl_state = REPL_STATE_CONNECTING;

    connection *conn = connCreate(connTypeOfReplication());
    if (conn == NULL) {
        runtime->repl_state = REPL_STATE_NONE;
        return;
    }

    runtime->forward_conn = conn;
    connSetPrivateData(conn, runtime);
    if (connConnect(conn, runtime->host, runtime->port, server.bind_source_addr, server.repl_mptcp,
                    connectConfiguredUpstreamForwardLink) == C_ERR) {
        runtime->forward_conn = NULL;
        runtime->repl_state = REPL_STATE_NONE;
        serverLog(LL_WARNING, "Unable to connect multi-master peer forwarding link to %s:%d: %s",
                  runtime->host, runtime->port, connGetLastError(conn));
        connClose(conn);
    }
}

static void maintainUpstreamRuntimeLinks(void) {
    if (server.upstream_runtime == NULL) return;

    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime == NULL || runtime->host == NULL) continue;

        if (!server.multi_master) {
            disconnectUpstreamForwardingLink(runtime, 1);
            continue;
        }

        if (runtime->link_client && runtime->link_client->conn &&
            connGetState(runtime->link_client->conn) != CONN_STATE_CONNECTED) {
            disconnectUpstreamForwardingLink(runtime, 1);
        }

        if (runtime->link_client == NULL && runtime->forward_conn == NULL) {
            ensureUpstreamForwardLink(runtime);
        }
    }
}

/* Make the upstream links the same as the configured upstreams. In cluster mode the links are the owners of the slots
 * of this node in the peer clusters (mmClusterSyncTargets()), so only keep them connected. */
static void syncUpstreamRuntimeWithConfigured(void) {
    if (server.upstream_runtime == NULL) return;
    if (server.cluster_enabled) {
        maintainUpstreamRuntimeLinks();
        recomputeUpstreamRuntimeActiveState();
        return;
    }

    if (server.upstreams == NULL || listLength(server.upstreams) == 0) {
        clearUpstreamRuntimeEntries();
        return;
    }

    listIter li;
    listNode *ln;
    listRewind(server.upstreams, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstream *upstream = listNodeValue(ln);
        if (upstream == NULL || upstream->host == NULL) continue;
        ensureUpstreamRuntimeEntry(upstream->host, upstream->port);
    }

    ln = listFirst(server.upstream_runtime);
    while (ln != NULL) {
        listNode *next = listNextNode(ln);
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime && runtime->host && findConfiguredUpstreamNode(runtime->host, runtime->port) == NULL) {
            freeUpstreamRuntimeEntry(runtime);
            listDelNode(server.upstream_runtime, ln);
        }
        ln = next;
    }

    maintainUpstreamRuntimeLinks();
    recomputeUpstreamRuntimeActiveState();
}

void replicationDetachUpstreamRuntimeClient(client *c) {
    valkeyUpstreamRuntime *runtime = findUpstreamRuntimeByLinkClient(c);
    if (runtime == NULL) return;
    if (runtime->replybuf) {
        sdsfree(runtime->replybuf);
        runtime->replybuf = NULL;
    }
    upstreamRuntimeHandleLinkLost(runtime);
    runtime->link_client = NULL;
    runtime->active_link = 0;
    runtime->repl_state = REPL_STATE_NONE;
    runtime->reploff = (long long)runtime->replay_last_acked_id;
    runtime->last_io_sec = -1;
}

static int addConfiguredUpstreamEndpoint(const char *host, int port) {
    if (server.upstreams == NULL || host == NULL) return C_ERR;
    if (port <= 0 || port > 65535) return C_ERR;
    if (upstreamEndpointIsSelf(host, port)) return C_ERR;
    if (findConfiguredUpstreamNode(host, port) != NULL) {
        syncUpstreamRuntimeWithConfigured();
        return C_OK;
    }

    valkeyUpstream *upstream = zmalloc(sizeof(*upstream));
    upstream->host = sdsnew(host);
    upstream->port = port;
    upstream->mesh_explicit = 0;
    listAddNodeTail(server.upstreams, upstream);
    syncUpstreamRuntimeWithConfigured();
    persistConfiguredUpstreamsState();
    return C_OK;
}

static int removeConfiguredUpstreamEndpoint(const char *host, int port) {
    listNode *ln = findConfiguredUpstreamNode(host, port);
    if (ln == NULL) return C_ERR;
    freeUpstreamEndpoint(listNodeValue(ln));
    listDelNode(server.upstreams, ln);
    removeUpstreamRuntimeEntry(host, port);
    syncUpstreamRuntimeWithConfigured();
    persistConfiguredUpstreamsState();
    return C_OK;
}

static int selectConfiguredUpstreamAsPrimary(int rotate) {
    if (server.upstreams == NULL || listLength(server.upstreams) == 0) return C_ERR;

    listNode *current = NULL;
    listNode *target = NULL;
    if (server.primary_host != NULL) {
        current = findConfiguredUpstreamNode(server.primary_host, server.primary_port);
    }

    if (rotate) {
        if (current != NULL) {
            target = listNextNode(current);
            if (target == NULL) target = listFirst(server.upstreams);
        } else {
            target = listFirst(server.upstreams);
        }
    } else {
        target = current ? current : listFirst(server.upstreams);
    }

    if (target == NULL) return C_ERR;
    int scan = listLength(server.upstreams);
    while (scan-- > 0) {
        valkeyUpstream *candidate = listNodeValue(target);
        if (candidate && candidate->host && !upstreamEndpointIsSelf(candidate->host, candidate->port)) break;
        target = listNextNode(target);
        if (target == NULL) target = listFirst(server.upstreams);
    }
    valkeyUpstream *upstream = listNodeValue(target);
    if (upstream == NULL || upstream->host == NULL || upstreamEndpointIsSelf(upstream->host, upstream->port)) return C_ERR;

    if (server.primary_host != NULL && !strcasecmp(server.primary_host, upstream->host) &&
        server.primary_port == upstream->port) {
        recomputeUpstreamRuntimeActiveState();
        return C_OK;
    }

    sdsfree(server.primary_host);
    server.primary_host = sdsnew(upstream->host);
    server.primary_port = upstream->port;
    syncUpstreamRuntimeWithConfigured();
    return C_OK;
}

static void clearConfiguredUpstreams(void) {
    if (server.upstreams == NULL) return;

    listIter li;
    listNode *ln;
    listRewind(server.upstreams, &li);
    while ((ln = listNext(&li)) != NULL) {
        freeUpstreamEndpoint(listNodeValue(ln));
    }
    listEmpty(server.upstreams);
    clearUpstreamRuntimeEntries();
    persistConfiguredUpstreamsState();
}

/* Keep the new upstream list aligned with the legacy single-primary state.
 * This preserves current behavior while we incrementally introduce
 * multi-upstream replication support. */
static void refreshConfiguredUpstreamsFromPrimary(void) {
    if (server.upstreams == NULL || server.primary_host == NULL) return;

    if (server.multi_master) {
        addConfiguredUpstreamEndpoint(server.primary_host, server.primary_port);
        syncUpstreamRuntimeWithConfigured();
        return;
    }

    clearConfiguredUpstreams();
    addConfiguredUpstreamEndpoint(server.primary_host, server.primary_port);
    syncUpstreamRuntimeWithConfigured();
}

static int decodeRdbUpstream(sds encoded, sds *host, int *port) {
    if (encoded == NULL || host == NULL || port == NULL) return C_ERR;

    char *sep = strrchr((char *)encoded, '|');
    if (sep == NULL || sep == (char *)encoded || *(sep + 1) == '\0') return C_ERR;

    long long parsed_port = 0;
    if (string2ll(sep + 1, strlen(sep + 1), &parsed_port) == 0) return C_ERR;
    if (parsed_port <= 0 || parsed_port > 65535) return C_ERR;

    size_t hostlen = sep - (char *)encoded;
    if (hostlen == 0) return C_ERR;

    *host = sdsnewlen(encoded, hostlen);
    *port = parsed_port;
    return C_OK;
}

static int parseUnsignedLongLongField(const char *field, unsigned long long *out) {
    if (field == NULL || out == NULL || field[0] == '\0') return C_ERR;
    char *endptr = NULL;
    errno = 0;
    unsigned long long val = strtoull(field, &endptr, 10);
    if (errno != 0 || endptr == field || *endptr != '\0') return C_ERR;
    *out = val;
    return C_OK;
}

static int decodeRdbRuntimePendingEntry(sds encoded, unsigned long long *runtime_index, unsigned long long *replay_id, const unsigned char **frame_ptr, size_t *frame_len) {
    if (encoded == NULL || runtime_index == NULL || replay_id == NULL || frame_ptr == NULL || frame_len == NULL) {
        return C_ERR;
    }
    if (sdslen(encoded) < (sizeof(uint64_t) * 2)) return C_ERR;

    uint64_t runtime_idx_be = 0;
    uint64_t replay_id_be = 0;
    memcpy(&runtime_idx_be, encoded, sizeof(runtime_idx_be));
    memcpy(&replay_id_be, encoded + sizeof(runtime_idx_be), sizeof(replay_id_be));
    *runtime_index = ntohu64(runtime_idx_be);
    *replay_id = ntohu64(replay_id_be);
    *frame_ptr = (const unsigned char *)encoded + (sizeof(uint64_t) * 2);
    *frame_len = sdslen(encoded) - (sizeof(uint64_t) * 2);
    return C_OK;
}

/* Decode "host|port|last_sent|last_acked|tx|rx|ack[|repair_flags]". An RDB of an older version has no repair_flags (0). */
static int decodeRdbUpstreamRuntime(sds encoded, sds *host, int *port, unsigned long long *last_sent, unsigned long long *last_acked, unsigned long long *tx_frames, unsigned long long *rx_frames, unsigned long long *ack_frames, int *repair_flags) {
    if (encoded == NULL || host == NULL || port == NULL || last_sent == NULL ||
        last_acked == NULL || tx_frames == NULL || rx_frames == NULL || ack_frames == NULL) {
        return C_ERR;
    }

    sds tmp = sdsdup(encoded);
    char *fields[8] = {0};
    char *p = tmp;
    for (int i = 0; i < 8; i++) {
        fields[i] = p;
        char *sep = strchr(p, '|');
        if (sep == NULL) {
            if (i < 6) {
                sdsfree(tmp);
                return C_ERR;
            }
            break;
        }
        if (i == 7) {
            sdsfree(tmp);
            return C_ERR;
        }
        *sep = '\0';
        p = sep + 1;
    }
    unsigned long long flags = 0;
    if (fields[7] && parseUnsignedLongLongField(fields[7], &flags) != C_OK) {
        sdsfree(tmp);
        return C_ERR;
    }
    if (repair_flags) *repair_flags = (int)(flags & 3);

    long long parsed_port = 0;
    if (fields[0][0] == '\0' || string2ll(fields[1], strlen(fields[1]), &parsed_port) == 0 ||
        parsed_port <= 0 || parsed_port > 65535 ||
        parseUnsignedLongLongField(fields[2], last_sent) != C_OK ||
        parseUnsignedLongLongField(fields[3], last_acked) != C_OK ||
        parseUnsignedLongLongField(fields[4], tx_frames) != C_OK ||
        parseUnsignedLongLongField(fields[5], rx_frames) != C_OK ||
        parseUnsignedLongLongField(fields[6], ack_frames) != C_OK) {
        sdsfree(tmp);
        return C_ERR;
    }

    *host = sdsnew(fields[0]);
    *port = (int)parsed_port;
    sdsfree(tmp);
    return C_OK;
}

/* Restore the upstream list at startup:
 * - repl-masters.local has priority: after a full sync the RDB file can be the snapshot of a peer, with its upstreams
 * - the upstreams of the RDB of another node are not used (mmRdbIsForeign())
 * - an RDB loaded by a full sync does not change the local upstreams (they are relative to the peer)
 * - if the primary is not valid (none, this node, or not in the list), select one of the upstreams */
void replicationApplyRdbConfiguredUpstreams(const rdbSaveInfo *rsi) {
    if (server.upstreams == NULL || server.cluster_enabled) return;

    if (loadConfiguredUpstreamsState() > 0) {
        int primary_invalid = server.primary_host == NULL ||
                              upstreamEndpointIsSelf(server.primary_host, server.primary_port) ||
                              findConfiguredUpstreamNode(server.primary_host, server.primary_port) == NULL;
        if (server.multi_master && primary_invalid) {
            if (server.primary_host && upstreamEndpointIsSelf(server.primary_host, server.primary_port)) {
                sdsfree(server.primary_host);
                server.primary_host = NULL;
            }
            if (selectConfiguredUpstreamAsPrimary(0) == C_OK && server.repl_state == REPL_STATE_NONE) {
                server.repl_state = REPL_STATE_CONNECT;
            }
        }
        syncUpstreamRuntimeWithConfigured();
        return;
    }

    if (rsi == NULL || rsi->repl_masters_count <= 0 || rsi->repl_masters == NULL || mmRdbIsForeign(rsi)) return;

    if (server.multi_master && server.primary != NULL) {
        syncUpstreamRuntimeWithConfigured();
        return;
    }

    int applied = 0;
    for (int i = 0; i < rsi->repl_masters_count; i++) {
        sds host = NULL;
        int port = 0;

        if (decodeRdbUpstream(rsi->repl_masters[i], &host, &port) != C_OK) continue;

        if (addConfiguredUpstreamEndpoint(host, port) == C_OK) {
            applied++;
        }
        sdsfree(host);
    }

    if (applied == 0 && listLength(server.upstreams) == 0 && server.primary_host != NULL) {
        refreshConfiguredUpstreamsFromPrimary();
    }

    int primary_invalid = server.primary_host == NULL ||
                          upstreamEndpointIsSelf(server.primary_host, server.primary_port) ||
                          findConfiguredUpstreamNode(server.primary_host, server.primary_port) == NULL;
    if (applied > 0 && server.multi_master && primary_invalid) {
        if (server.primary_host && upstreamEndpointIsSelf(server.primary_host, server.primary_port)) {
            sdsfree(server.primary_host);
            server.primary_host = NULL;
        }
        if (selectConfiguredUpstreamAsPrimary(0) == C_OK && server.repl_state == REPL_STATE_NONE) {
            server.repl_state = REPL_STATE_CONNECT;
        }
    }

    syncUpstreamRuntimeWithConfigured();
    persistConfiguredUpstreamsState();
}

/* Load the upstream links and their queued frames of the RDB. In cluster mode the links to the nodes of the peer clusters
 * are made again here: the maps of the peer clusters are read later. A queued frame is then sent as a moved frame,
 * because the order of the frames on its next link is not known. Not from the RDB of another node (mmRdbIsForeign()). */
void replicationApplyRdbUpstreamRuntimeState(const rdbSaveInfo *rsi) {
    if (rsi == NULL || rsi->repl_runtime_count <= 0 || rsi->repl_runtime_entries == NULL || mmRdbIsForeign(rsi)) return;
    if (server.upstream_runtime == NULL) return;
    int cluster_links = server.cluster_enabled && server.active_replica && server.multi_master;

    listIter qli;
    listNode *qln;
    listRewind(server.upstream_runtime, &qli);
    while ((qln = listNext(&qli)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(qln);
        if (runtime == NULL || runtime->replay_pending_frames == NULL) continue;
        listEmpty(runtime->replay_pending_frames);
        runtime->replay_fullsync_required = 0;
        runtime->replay_dropped_inflight = 0;
    }

    for (int i = 0; i < rsi->repl_runtime_count; i++) {
        sds host = NULL;
        int port = 0;
        unsigned long long last_sent = 0, last_acked = 0, tx_frames = 0, rx_frames = 0, ack_frames = 0;
        int repair_flags = 0;
        if (decodeRdbUpstreamRuntime(rsi->repl_runtime_entries[i], &host, &port, &last_sent, &last_acked,
                                     &tx_frames, &rx_frames, &ack_frames, &repair_flags) != C_OK) {
            continue;
        }

        listNode *ln = findUpstreamRuntimeNode(host, port);
        valkeyUpstreamRuntime *runtime = ln ? listNodeValue(ln) : NULL;
        if (runtime == NULL && cluster_links) runtime = ensureUpstreamRuntimeEntry(host, port);
        if (runtime) {
            runtime->replay_last_sent_id = last_sent;
            runtime->replay_last_acked_id = last_acked > last_sent ? last_sent : last_acked;
            runtime->replay_last_received_id = 0;
            runtime->replay_tx_frames = tx_frames;
            runtime->replay_rx_frames = rx_frames;
            runtime->replay_ack_frames = ack_frames;
            runtime->reploff = (long long)runtime->replay_last_acked_id;
            runtime->replay_pending_dropped = 0;
            runtime->replay_fullsync_requests = 0;
            runtime->replay_fullsync_required = (repair_flags & 1) ? 1 : 0;
            runtime->repair_pending = (repair_flags & 2) ? 1 : 0;
            runtime->repair_requested_at = server.unixtime;
        }
        sdsfree(host);
    }

    if (rsi->repl_runtime_pending_count > 0 && rsi->repl_runtime_pending_entries) {
        for (int i = 0; i < rsi->repl_runtime_pending_count; i++) {
            sds encoded_pending = rsi->repl_runtime_pending_entries[i];
            if (encoded_pending == NULL) continue;

            unsigned long long runtime_index = 0;
            unsigned long long replay_id = 0;
            const unsigned char *frame_ptr = NULL;
            size_t frame_len = 0;
            if (decodeRdbRuntimePendingEntry(encoded_pending, &runtime_index, &replay_id, &frame_ptr, &frame_len) != C_OK ||
                replay_id == 0 || frame_len == 0 || frame_ptr == NULL ||
                runtime_index >= (unsigned long long)rsi->repl_runtime_count ||
                rsi->repl_runtime_entries[runtime_index] == NULL) {
                continue;
            }

            sds host = NULL;
            int port = 0;
            unsigned long long last_sent = 0, last_acked = 0, tx_frames = 0, rx_frames = 0, ack_frames = 0;
            if (decodeRdbUpstreamRuntime(rsi->repl_runtime_entries[runtime_index], &host, &port, &last_sent, &last_acked,
                                         &tx_frames, &rx_frames, &ack_frames, NULL) != C_OK) {
                continue;
            }

            listNode *runtime_ln = findUpstreamRuntimeNode(host, port);
            valkeyUpstreamRuntime *runtime = runtime_ln ? listNodeValue(runtime_ln) : NULL;
            if (runtime != NULL) {
                sds frame = sdsnewlen(frame_ptr, frame_len);
                rreplayPendingFrame *entry = upstreamRuntimeQueueReplayFrame(runtime, replay_id, frame);
                if (entry) entry->sent_once = 0;
                if (entry && cluster_links) entry->moved = 1;
                sdsfree(frame);
            }
            sdsfree(host);
        }
    }

    listRewind(server.upstream_runtime, &qli);
    while ((qln = listNext(&qli)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(qln);
        if (runtime == NULL) continue;
        upstreamRuntimeMarkPendingReplayFramesForResend(runtime);
    }
    syncUpstreamRuntimeWithConfigured();
}

static void mvccLoadRdbElemsAndFlush(const rdbSaveInfo *rsi, int merge);
static void mvccMergeNoteChange(void);
static void mvccMergeNoteChanges(unsigned long n);
static int mvccGcPassed(uint64_t ts);
static int mvccRaiseReset(int dbid, robj *keyobj, uint64_t ts);
static void mvccExpireNoteLocalWrite(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts);
#define RREPLAY_APPLY_ERR -1
#define RREPLAY_APPLY_STALE 0
#define RREPLAY_APPLY_RELAY 1
static int mmFuncApplySnapshot(sds blob);
static void mmFuncAofWrite(int queued);
static void mmFuncLoadRdb(const rdbSaveInfo *rsi);
static void mmFuncMergeRdb(const rdbSaveInfo *rsi);
static void mmFuncMergeDiscard(void);
static void mmFuncGc(uint64_t cutoff);
static void mvccResetSlotFlushClocks(void);
static int mvccTieBreakEqual(const char *a, const char *b);
static void replicationMMBeforeMerge(void);
static void replicationMMAfterMerge(void);
static int mvccIsSequenceObject(robj *o);
static void mvccRepairSequenceKey(int dbid, robj *keyobj);
static void mvccMergePendingCollections(const rdbSaveInfo *rsi);
static int mvccMergeCollectionAtTombstone(int dbid, robj *keyobj, const rdbSaveInfo *rsi, sds mvcc_key, uint64_t ts);
static void mvccFreePeerKeyElems(void);
static int mvccMergePeerOps(int dbid, sds key, robj **valp, long long *expire, const rdbSaveInfo *rsi);
static void mvccMergeOpsEnd(const rdbSaveInfo *rsi);
static int mvccMergeLoadedCollection(serverDb *db, sds key, robj *val, long long expire, const rdbSaveInfo *rsi);
static void mvccListGcFeedReplicas(uint64_t cutoff, const char *item);
static void mvccMergeTakePeerList(int dbid, robj *keyobj, const rdbSaveInfo *rsi);
static void mvccLoadRdbListStates(const rdbSaveInfo *rsi);
static void mvccLoadRdbOpsStates(const rdbSaveInfo *rsi);
static int mvccListAuxDecode(sds aux, const char **mk, size_t *mklen, const char **enc, size_t *enclen);
static sds mvccFindPeerList(const rdbSaveInfo *rsi, sds mvcc_key);
static int mvccApplyOldKeyDelete(int dbid, robj *keyobj, uint64_t ts, const char *tie_break);
static void mvccGetValueClock(int dbid, robj *keyobj, uint64_t *ts, char **tie_break);
static int mvccKeyIsFresh(int dbid, robj *keyobj, uint64_t ts, const char *tie_break);
static void mvccMergeTypeConflictsAfterLoad(void);
static void mvccMergeDiscardPending(void);
static int mvccMergeLoadedKey(serverDb *db, sds key, robj *val, long long *expire, const rdbSaveInfo *rsi);
static int mvccMergeTombstone(int dbid, robj *keyobj, const rdbSaveInfo *rsi, sds mvcc_key, uint64_t ts);
static int mvccUnclockedElementPeerWins(robj *peer, robj *local, sds name);
static int mvccMergeFloorCmp(int dbid, robj *keyobj);
static uint64_t mvccMergeOpsFloor(void);
static uint64_t mvcc_merge_peer_floor = 0;
static void mvccStreamIdsAdd(streamID **ids, size_t *count, size_t *cap, sds name);
static robj **mvccStreamAddArgv(robj *keyobj, robj *src, streamID *ids, size_t count, int *out_argc);
static long long mvccUnclockedTtlRank(long long expire);

static void mmAppliedLoad(const rdbSaveInfo *rsi, int replace);
static void mmSeenLoad(const rdbSaveInfo *rsi);
static void mvccDigestRecompute(void);
static void mvccMarkKey(int dbid, robj *keyobj);
static void mvccMarkComposed(sds mvcc_key);
static int mvccComposedKeySlot(sds mvcc_key);
static void mvccDigestToggle(sds mvcc_key, uint64_t h);
static void mvccGcMarkForReplicas(sds mvcc_key);
static void mvccGcFeedReplicas(void);
static void mvccSlotStateCron(void);
static int mvccKeyClockAdd(sds mvcc_key, uint64_t *clockp);
static void mvccStampCommandKeys(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break);
static int mvcc_aof_paused;

/* Replace the MVCC state with the state of the RDB: key clocks, tie-breaks, flush clocks and element clocks. */
static void mvccApplyRdbState(const rdbSaveInfo *rsi) {
    if (server.mvcc_key_clock == NULL) return;

    dictEmpty(server.mvcc_key_clock, NULL);
    if (server.mvcc_key_tie_break) dictEmpty(server.mvcc_key_tie_break, NULL);
    if (server.mvcc_key_elems) dictEmpty(server.mvcc_key_elems, NULL);
    if (server.mvcc_db_flush_clock) memset(server.mvcc_db_flush_clock, 0, sizeof(uint64_t) * server.dbnum);
    mvccResetSlotFlushClocks();
    server.mvcc_clock = 0;

    if (rsi == NULL) return;
    if (rsi->mvcc_clock > server.mvcc_clock) {
        server.mvcc_clock = rsi->mvcc_clock;
    }
    if (rsi->mvcc_key_clock == NULL) {
        mvccLoadRdbElemsAndFlush(rsi, 0);
        return;
    }

    dictIterator di;
    dictInitIterator(&di, rsi->mvcc_key_clock);
    dictEntry *de = NULL;
    while ((de = dictNext(&di)) != NULL) {
        sds key = sdsdup(dictGetKey(de));
        uint64_t *src_clock = dictGetVal(de);
        if (src_clock == NULL || *src_clock == 0) {
            sdsfree(key);
            continue;
        }
        uint64_t *dst_clock = zmalloc(sizeof(*dst_clock));
        *dst_clock = *src_clock;

        if (mvccKeyClockAdd(key, dst_clock) != C_OK) {
            dictEntry *existing = dictFind(server.mvcc_key_clock, key);
            if (existing) {
                uint64_t *existing_clock = dictGetVal(existing);
                if (existing_clock && *dst_clock > *existing_clock) {
                    *existing_clock = *dst_clock;
                }
            }
            sdsfree(key);
            zfree(dst_clock);
            continue;
        }
        if (*dst_clock > server.mvcc_clock) server.mvcc_clock = *dst_clock;
    }

    if (rsi->mvcc_key_tie_break && server.mvcc_key_tie_break) {
        dictInitIterator(&di, rsi->mvcc_key_tie_break);
        while ((de = dictNext(&di)) != NULL) {
            sds key = dictGetKey(de);
            if (dictFind(server.mvcc_key_clock, key) == NULL || dictGetVal(de) == NULL) continue;
            sds dup = sdsdup(key);
            char *tie_break = zstrdup(dictGetVal(de));
            if (dictReplace(server.mvcc_key_tie_break, dup, tie_break) == 0) sdsfree(dup);
        }
    }
    mvccLoadRdbElemsAndFlush(rsi, 0);
}

/* Replace the MVCC state and the processed replay ids with the state of the RDB. */
void replicationApplyRdbMVCCState(const rdbSaveInfo *rsi) {
    mmListClear();
    mmOpsClear();
    mvccApplyRdbState(rsi);
    mvccLoadRdbListStates(rsi);
    mvccLoadRdbOpsStates(rsi);
    mmOpsSetGcFloor(rsi ? rsi->mm_ops_floor : 0);
    mmFuncLoadRdb(rsi);
    mmAppliedLoad(rsi, 1);
    mmSeenLoad(rsi);
    mvccDigestRecompute();
}

/* Load the list states of an RDB (mm-list-N AUX fields). */
static void mvccLoadRdbListStates(const rdbSaveInfo *rsi) {
    if (rsi == NULL || rsi->mm_list_aux == NULL) return;
    unsigned long bad = 0;
    listIter li;
    listNode *ln;
    listRewind(rsi->mm_list_aux, &li);
    while ((ln = listNext(&li)) != NULL) {
        const char *mk, *enc;
        size_t mklen, enclen;
        if (listNodeValue(ln) == NULL) continue;
        if (mvccListAuxDecode(listNodeValue(ln), &mk, &mklen, &enc, &enclen) != C_OK || mmListLoadState(mk, mklen, enc, enclen) != C_OK) bad++;
    }
    if (bad) serverLog(LL_WARNING, "MM list: %lu list states of the RDB are not valid. These lists get base IDs at their next write.", bad);
}

/* Load the logs of partial writes of an RDB (mm-ops-N AUX fields). */
static void mvccLoadRdbOpsStates(const rdbSaveInfo *rsi) {
    if (rsi == NULL || rsi->mm_ops_aux == NULL) return;
    unsigned long bad = 0;
    listIter li;
    listNode *ln;
    listRewind(rsi->mm_ops_aux, &li);
    while ((ln = listNext(&li)) != NULL) {
        const char *mk, *enc;
        size_t mklen, enclen;
        if (listNodeValue(ln) == NULL) continue;
        if (mvccListAuxDecode(listNodeValue(ln), &mk, &mklen, &enc, &enclen) != C_OK || mmOpsLoadState(mk, mklen, enc, enclen) != C_OK) bad++;
    }
    if (bad) serverLog(LL_WARNING, "MM ops: %lu logs of partial writes of the RDB are not valid. Writes that come out of order on these keys are applied at the end.", bad);
}

static int isValidReplicationUUID(sds uuid) {
    if (sdslen(uuid) != CONFIG_RUN_ID_SIZE) return 0;
    for (size_t i = 0; i < sdslen(uuid); i++) {
        if (!isxdigit((unsigned char)uuid[i])) return 0;
    }
    return 1;
}

#define MVCC_MERGE_BATCH 1024
#define RREPLAY_DEDUP_MAX_ENTRIES 10000

/* Lock mm-node.local in the dir while the node runs with multi-master, and read the origin ID that it holds.
 * Two nodes must not use one dir: they write the RDB, the AOF and the multi-master files of each other.
 * Return C_ERR if another process has the lock. */
int replicationMMNodeLock(void) {
    if (mm_node_fd != -1) return C_OK;
#if !defined(__sun)
    int fd = open(MM_NODE_FILENAME, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd == -1) {
        serverLog(LL_WARNING, "Can't open %s in order to acquire a lock: %s", MM_NODE_FILENAME, strerror(errno));
        return C_ERR;
    }
    if (flock(fd, LOCK_EX | LOCK_NB) == -1) {
        if (errno == EWOULDBLOCK)
            serverLog(LL_WARNING, "The dir of this node is used by another multi-master node (%s is locked). Each node must have its own dir.", MM_NODE_FILENAME);
        else
            serverLog(LL_WARNING, "Impossible to lock %s: %s", MM_NODE_FILENAME, strerror(errno));
        close(fd);
        return C_ERR;
    }
    char buf[CONFIG_RUN_ID_SIZE + 1];
    ssize_t n = pread(fd, buf, CONFIG_RUN_ID_SIZE, 0);
    mm_node_origin[0] = '\0';
    if (n == CONFIG_RUN_ID_SIZE) {
        buf[CONFIG_RUN_ID_SIZE] = '\0';
        sds id = sdsnew(buf);
        if (isValidReplicationUUID(id)) memcpy(mm_node_origin, buf, sizeof(mm_node_origin));
        sdsfree(id);
    }
    mm_node_fd = fd;
#endif
    return C_OK;
}

void replicationMMNodeUnlock(void) {
    if (mm_node_fd == -1) return;
    close(mm_node_fd);
    mm_node_fd = -1;
    mm_node_origin[0] = '\0';
}

/* The dir changed (CONFIG SET dir): lock mm-node.local of the new dir, and keep its origin ID up to date. The same
 * file (the same dir, also by another path) keeps its lock: a second lock of it would fail. Return C_ERR, with the lock
 * of the old dir kept, if another node uses the new dir: CONFIG SET then sets the old dir again. */
int replicationMMNodeMove(void) {
    if (mm_node_fd == -1) return C_OK;
    struct stat cur, next;
    if (fstat(mm_node_fd, &cur) == 0 && stat(MM_NODE_FILENAME, &next) == 0 && cur.st_dev == next.st_dev && cur.st_ino == next.st_ino)
        return C_OK;
    int old_fd = mm_node_fd;
    char old_origin[sizeof(mm_node_origin)];
    memcpy(old_origin, mm_node_origin, sizeof(old_origin));
    mm_node_fd = -1;
    if (replicationMMNodeLock() == C_ERR) {
        mm_node_fd = old_fd;
        memcpy(mm_node_origin, old_origin, sizeof(mm_node_origin));
        return C_ERR;
    }
    close(old_fd);
    replicationMMNodeSave();
    return C_OK;
}

/* A forked child must not keep the lock: else the node can not start again while the child runs. */
void replicationMMNodeCloseInChild(void) {
    if (mm_node_fd != -1) close(mm_node_fd);
}

/* fsync() of mm-node.local, after the delay of mm-node-fsync-delay (tests). */
static int replicationMMNodeFsync(int fd) {
    if (server.mm_node_fsync_delay > 0) debugDelay(server.mm_node_fsync_delay);
    return fsync(fd);
}

/* Flush mm-node.local to the disk in a background thread, then close args[0], a second descriptor of the file. It is
 * not a copy of the locked descriptor: a copy keeps the lock until it is closed, so the node could not use the dir
 * again at once. An fsync can take seconds on a busy disk, and the node writes the file at start-up and in commands
 * (CONFIG SET dir, a new origin ID). */
static void replicationMMNodeSyncJob(void *args[]) {
    int fd = (int)(intptr_t)args[0];
    if (replicationMMNodeFsync(fd) == -1) serverLog(LL_WARNING, "Unable to flush %s to the disk: %s", MM_NODE_FILENAME, strerror(errno));
    close(fd);
}

/* Write the origin ID of this node to mm-node.local when it changed. The flush to the disk occurs in a background
 * thread (replicationMMNodeSyncJob()); if the file can not be opened again, it occurs here. */
void replicationMMNodeSave(void) {
    if (mm_node_fd == -1 || server.mm_origin_id[0] == '\0' || !strcmp(mm_node_origin, server.mm_origin_id)) return;
    char buf[CONFIG_RUN_ID_SIZE + 1];
    memcpy(buf, server.mm_origin_id, CONFIG_RUN_ID_SIZE);
    buf[CONFIG_RUN_ID_SIZE] = '\n';
    if (ftruncate(mm_node_fd, 0) == -1 || pwrite(mm_node_fd, buf, sizeof(buf), 0) != (ssize_t)sizeof(buf)) {
        serverLog(LL_WARNING, "Unable to write the origin ID to %s: %s", MM_NODE_FILENAME, strerror(errno));
        return;
    }
    int fd = open(MM_NODE_FILENAME, O_RDONLY | O_CLOEXEC);
    if (fd != -1) {
        bioCreateLazyFreeJob(replicationMMNodeSyncJob, 1, (void *)(intptr_t)fd);
    } else if (replicationMMNodeFsync(mm_node_fd) == -1) {
        serverLog(LL_WARNING, "Unable to write the origin ID to %s: %s", MM_NODE_FILENAME, strerror(errno));
        return;
    }
    memcpy(mm_node_origin, server.mm_origin_id, sizeof(mm_node_origin));
}

/* Use the origin ID of the multi-master-origin-id config, else the origin ID of the RDB loaded at startup. Call it before
 * the other multi-master state of the RDB is applied: replicationMMCoverLoad() must know the own origin ID, else it
 * adds the own origin as a peer origin, and this node is never closed (mmOriginProgressLocalClosed()).
 * An RDB with another origin ID than mm-node.local is a copy of the RDB of another node: this node keeps its origin ID,
 * else both nodes have one origin ID and each drops the frames of the other. */
void replicationApplyRdbOrigin(const rdbSaveInfo *rsi) {
    if (rsi == NULL) return;
    if (server.mm_origin_id_config != NULL) {
        memcpy(server.mm_origin_id, server.mm_origin_id_config, sizeof(server.mm_origin_id));
    } else if (rsi->mm_origin_id[0] != '\0') {
        sds id = sdsnew(rsi->mm_origin_id);
        if (isValidReplicationUUID(id)) {
            if (mmRdbIsForeign(rsi)) {
                serverLog(LL_WARNING,
                          "The RDB has the multi-master state of another node (origin ID %s): a copy of the RDB of another node, or of a node that used this dir before. This node keeps its origin ID %s (%s).",
                          rsi->mm_origin_id, mm_node_origin, MM_NODE_FILENAME);
                memcpy(server.mm_origin_id, mm_node_origin, sizeof(server.mm_origin_id));
            } else {
                memcpy(server.mm_origin_id, rsi->mm_origin_id, sizeof(server.mm_origin_id));
            }
        }
        sdsfree(id);
    }
    if (rsi->rreplay_seq > server.rreplay_seq) server.rreplay_seq = rsi->rreplay_seq;
}

/* Set the origin ID and the first replay id of this process, after the data is loaded.
 * The config has priority over the RDB. The replay ids start at the current time in microseconds (or after the
 * last replay id of the RDB), so a new frame never has the replay id of a frame from before the restart. */
void replicationInitOrigin(void) {
    if (server.mm_origin_id_config != NULL) memcpy(server.mm_origin_id, server.mm_origin_id_config, sizeof(server.mm_origin_id));
    unsigned long long now = (unsigned long long)ustime();
    if (now > server.rreplay_seq) server.rreplay_seq = now;
    server.rreplay_boot_seq = server.rreplay_seq + 1;
    mmCoverEnsureToken();
    replicationMMNodeSave();
    if (server.active_replica && server.multi_master) serverLog(LL_NOTICE, "Multi-master origin ID: %s", server.mm_origin_id);
    if (server.multi_master && !server.cluster_enabled) mmMeshLoad();
}

/* A replica announced the origin ID of this node: two nodes have one ID (for example, a copy of an RDB file).
 * Each node would drop the frames of the other. Use a new random ID for this node. */
static void replicationOriginIdConflict(client *c) {
    char old[CONFIG_RUN_ID_SIZE + 1];
    memcpy(old, server.mm_origin_id, sizeof(old));
    getRandomHexChars(server.mm_origin_id, CONFIG_RUN_ID_SIZE);
    server.mm_origin_id[CONFIG_RUN_ID_SIZE] = '\0';
    server.mm_applied_own = 0;
    serverLog(LL_WARNING, "Replica %s has the multi-master origin ID of this node (%s). New origin ID: %s",
              replicationGetReplicaName(c), old, server.mm_origin_id);
    replicationMMNodeSave();
}

static int rreplayFrameAlreadySeen(sds origin_uuid, unsigned long long replay_id) {
    if (server.rreplay_seen == NULL || server.rreplay_seen_order == NULL) return 0;

    sds key = sdscatprintf(sdsempty(), "%s:%llu", (char *)origin_uuid, replay_id);
    if (dictFind(server.rreplay_seen, key) != NULL) {
        sdsfree(key);
        return 1;
    }

    if (dictAdd(server.rreplay_seen, key, NULL) != DICT_OK) {
        sdsfree(key);
        return 1;
    }
    listAddNodeTail(server.rreplay_seen_order, key);

    while (listLength(server.rreplay_seen_order) > RREPLAY_DEDUP_MAX_ENTRIES) {
        listNode *ln = listFirst(server.rreplay_seen_order);
        sds oldkey = listNodeValue(ln);
        dictDelete(server.rreplay_seen, oldkey);
        listDelNode(server.rreplay_seen_order, ln);
    }
    return 0;
}

static int rreplayDedupKeyIsValid(sds dedup_key) {
    if (dedup_key == NULL) return 0;

    char *sep = strrchr((char *)dedup_key, ':');
    if (sep == NULL || sep == (char *)dedup_key || *(sep + 1) == '\0') return 0;

    size_t uuid_len = sep - (char *)dedup_key;
    if (uuid_len != CONFIG_RUN_ID_SIZE) return 0;
    for (size_t i = 0; i < uuid_len; i++) {
        if (!isxdigit((unsigned char)dedup_key[i])) return 0;
    }

    long long replay_id = 0;
    if (string2ll(sep + 1, strlen(sep + 1), &replay_id) == 0 || replay_id <= 0) return 0;
    return 1;
}

typedef struct rreplayIdRange {
    unsigned long long lo, hi;
} rreplayIdRange;

typedef struct rreplaySeenRanges {
    rreplayIdRange *r;
    size_t n, cap;
} rreplaySeenRanges;

#define RREPLAY_SEEN_MAX_RANGES 65536

static void rreplaySeenRangesEntryFree(void *entry) {
    dictEntry *de = entry;
    rreplaySeenRanges *s = dictGetVal(de);
    dictSdsDestructor(dictGetKey(de));
    zfree(s->r);
    zfree(s);
    zfree(de);
}

static dictType rreplaySeenRangesDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsCaseHash,
    .keyCompare = dictSdsKeyCaseCompare,
    .entryDestructor = rreplaySeenRangesEntryFree,
};

/* The replay ids of each origin that this node processed (applied or stale) from any link, as sorted ranges that do
 * not touch. A copy of a frame can come on another link after the frames that the dedupe window keeps, for example
 * from a relay while the direct link of the origin is behind: the ranges find each such copy. Each id is above the
 * progress of the direct link of the origin when it is added (mmOriginProgressIsCopy() finds the others), and a range
 * goes when the progress covers it. Contiguous ids are one range. */
static dict *rreplay_seen_ranges = NULL;

static rreplaySeenRanges *rreplaySeenRangesOf(sds origin, int create) {
    if (rreplay_seen_ranges == NULL) {
        if (!create) return NULL;
        rreplay_seen_ranges = dictCreate(&rreplaySeenRangesDictType);
    }
    dictEntry *de = dictFind(rreplay_seen_ranges, origin);
    if (de) return dictGetVal(de);
    if (!create) return NULL;
    rreplaySeenRanges *s = zcalloc(sizeof(*s));
    dictAdd(rreplay_seen_ranges, sdsdup(origin), s);
    return s;
}

/* The index of the first range with lo > id. */
static size_t rreplaySeenUpper(rreplaySeenRanges *s, unsigned long long id) {
    size_t lo = 0, hi = s->n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (s->r[mid].lo <= id)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

/* Return 1 if this node processed the frame of the origin with this replay id, else add the id and return 0.
 * Above RREPLAY_SEEN_MAX_RANGES ranges for an origin, the oldest range goes. */
static int rreplaySeenCheckAdd(sds origin, unsigned long long id) {
    rreplaySeenRanges *s = rreplaySeenRangesOf(origin, 1);
    size_t i = rreplaySeenUpper(s, id);
    if (i > 0 && id <= s->r[i - 1].hi) return 1;
    int join_prev = i > 0 && s->r[i - 1].hi + 1 == id;
    int join_next = i < s->n && s->r[i].lo == id + 1;
    if (join_prev && join_next) {
        s->r[i - 1].hi = s->r[i].hi;
        memmove(s->r + i, s->r + i + 1, sizeof(*s->r) * (s->n - i - 1));
        s->n--;
    } else if (join_prev) {
        s->r[i - 1].hi = id;
    } else if (join_next) {
        s->r[i].lo = id;
    } else {
        if (s->n == s->cap) {
            s->cap = s->cap ? s->cap * 2 : 4;
            s->r = zrealloc(s->r, sizeof(*s->r) * s->cap);
        }
        memmove(s->r + i + 1, s->r + i, sizeof(*s->r) * (s->n - i));
        s->r[i] = (rreplayIdRange){id, id};
        s->n++;
        if (s->n > RREPLAY_SEEN_MAX_RANGES) {
            memmove(s->r, s->r + 1, sizeof(*s->r) * (s->n - 1));
            s->n--;
            if (server.rreplay_ranges_overflow++ == 0)
                serverLog(LL_WARNING, "Origin %s has more than %d ranges of processed replay ids. The oldest ranges go (rreplay_ranges_overflow).",
                          origin, RREPLAY_SEEN_MAX_RANGES);
        }
    }
    return 0;
}

static int rreplayIdRangeCmp(const void *a, const void *b) {
    const rreplayIdRange *x = a, *y = b;
    return x->lo < y->lo ? -1 : (x->lo > y->lo);
}

/* Add the ranges add[0..n) of an origin to its processed ranges in one pass (add is sorted here). Above
 * RREPLAY_SEEN_MAX_RANGES ranges for the origin, the oldest ranges go. */
static void rreplaySeenMerge(sds origin, rreplayIdRange *add, size_t n) {
    if (n == 0) return;
    qsort(add, n, sizeof(*add), rreplayIdRangeCmp);
    rreplaySeenRanges *s = rreplaySeenRangesOf(origin, 1);
    size_t cap = s->n + n, i = 0, j = 0, k = 0;
    rreplayIdRange *out = zmalloc(sizeof(*out) * cap);
    while (i < s->n || j < n) {
        rreplayIdRange next = (j == n || (i < s->n && s->r[i].lo <= add[j].lo)) ? s->r[i++] : add[j++];
        if (k > 0 && next.lo <= out[k - 1].hi + 1) {
            if (next.hi > out[k - 1].hi) out[k - 1].hi = next.hi;
        } else {
            out[k++] = next;
        }
    }
    if (k > RREPLAY_SEEN_MAX_RANGES) {
        size_t drop = k - RREPLAY_SEEN_MAX_RANGES;
        memmove(out, out + drop, sizeof(*out) * RREPLAY_SEEN_MAX_RANGES);
        k = RREPLAY_SEEN_MAX_RANGES;
        if (server.rreplay_ranges_overflow == 0)
            serverLog(LL_WARNING, "Origin %s has more than %d ranges of processed replay ids. The oldest ranges go (rreplay_ranges_overflow).",
                      origin, RREPLAY_SEEN_MAX_RANGES);
        server.rreplay_ranges_overflow += drop;
    }
    zfree(s->r);
    s->r = out;
    s->n = k;
    s->cap = cap;
}

/* Remove the ranges of an origin that end at or before upto: the progress of the direct link of the origin covers them. */
static void rreplaySeenPrune(sds origin, unsigned long long upto) {
    rreplaySeenRanges *s = rreplaySeenRangesOf(origin, 0);
    if (s == NULL) return;
    size_t first = 0;
    while (first < s->n && s->r[first].hi <= upto) first++;
    memmove(s->r, s->r + first, sizeof(*s->r) * (s->n - first));
    s->n -= first;
}

size_t rreplaySeenRangeCount(void) {
    size_t n = 0;
    if (rreplay_seen_ranges == NULL) return 0;
    dictIterator *di = dictGetIterator(rreplay_seen_ranges);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) n += ((rreplaySeenRanges *)dictGetVal(de))->n;
    dictReleaseIterator(di);
    return n;
}

/* Remove the dedupe keys of an origin with a replay id from first_id, and all its ranges of processed replay ids (they
 * are above its progress, so above first_id). The replay ids of the origin went back, so a new frame can have the
 * replay id of a frame from before. */
static void rreplayDedupForgetOrigin(sds origin, unsigned long long first_id) {
    if (rreplay_seen_ranges) dictDelete(rreplay_seen_ranges, origin);
    if (server.rreplay_seen == NULL || server.rreplay_seen_order == NULL) return;
    size_t removed = 0;
    listIter li;
    listNode *ln;
    listRewind(server.rreplay_seen_order, &li);
    while ((ln = listNext(&li)) != NULL) {
        sds key = listNodeValue(ln);
        if (sdslen(key) <= CONFIG_RUN_ID_SIZE + 1 || key[CONFIG_RUN_ID_SIZE] != ':' ||
            strncasecmp(key, origin, CONFIG_RUN_ID_SIZE))
            continue;
        if (strtoull(key + CONFIG_RUN_ID_SIZE + 1, NULL, 10) < first_id) continue;
        dictDelete(server.rreplay_seen, key);
        listDelNode(server.rreplay_seen_order, ln);
        removed++;
    }
    if (removed) serverLog(LL_NOTICE, "Removed %zu dedupe keys of origin %s from replay id %llu.", removed, origin, first_id);
}

/* Add the dedupe keys of the RDB to the keys in memory (do not replace them), so frames seen after the save are not applied again. */
void replicationApplyRdbRReplaySeen(const rdbSaveInfo *rsi) {
    if (server.rreplay_seen == NULL || server.rreplay_seen_order == NULL) return;

    if (rsi == NULL || rsi->rreplay_seen_count <= 0 || rsi->rreplay_seen_entries == NULL) return;

    for (int i = 0; i < rsi->rreplay_seen_count; i++) {
        sds persisted_key = rsi->rreplay_seen_entries[i];
        if (!rreplayDedupKeyIsValid(persisted_key)) continue;

        sds key = sdsdup(persisted_key);
        if (dictAdd(server.rreplay_seen, key, NULL) != DICT_OK) {
            sdsfree(key);
            continue;
        }
        listAddNodeTail(server.rreplay_seen_order, key);
    }

    while (listLength(server.rreplay_seen_order) > RREPLAY_DEDUP_MAX_ENTRIES) {
        listNode *ln = listFirst(server.rreplay_seen_order);
        if (ln == NULL) break;
        sds key = listNodeValue(ln);
        dictDelete(server.rreplay_seen, key);
        listDelNode(server.rreplay_seen_order, ln);
    }
}

/* Receive rule of the clock: the local clock becomes the maximum of the local and the remote clock, so a later local
 * write always has a newer clock. With mvccNextLocalClock() this is a hybrid logical clock (HLC): the logical counter
 * is in the low digits of the microseconds. A remote clock that is more than 1 second ahead of the local time is not
 * rejected (that would make the nodes diverge), but it is counted and logged, because the local writes then also get
 * clocks in the future. */
static void mvccObserveRemoteClock(uint64_t ts, const char *origin) {
    if (ts > server.mvcc_clock) server.mvcc_clock = ts;
    long long now = ustime();
    if ((long long)ts - now <= MVCC_CLOCK_AHEAD_WARN_US) return;
    server.mvcc_clock_ahead_frames++;
    static time_t last_log = 0;
    if (server.unixtime - last_log < 60) return;
    last_log = server.unixtime;
    serverLog(LL_WARNING, "MVCC clock of origin %s is %lld ms ahead of the local time. Check the clocks (NTP) of the nodes.",
              origin, ((long long)ts - now) / 1000);
}

static uint64_t mvccNextLocalClock(void) {
    uint64_t now = ustime();
    if (now <= server.mvcc_clock) {
        now = server.mvcc_clock + 1;
    }
    server.mvcc_clock = now;
    return now;
}

/* Progress of one origin on this node.
 * direct: the origin sent frames or clock heartbeats on its own forward link. Only these move replay_id and clock.
 * A frame of the origin on another path (a relay, or the stream of the primary) makes an entry with direct=0. */
typedef struct mmOriginProgress {
    unsigned long long replay_id;
    uint64_t clock;
    uint64_t peer_min;
    uint64_t peer_members;
    int peer_closed;
    int gap;
    int direct;
    int heartbeat;
    time_t updated;
    int digest_state;
    uint64_t peer_applied;
    uint64_t peer_digest;
    int peer_repair;
    uint64_t peer_gc_clock;
    int peer_gc_known;
    int peer_gc_busy;
    unsigned long long peer_waiting;
    time_t differ_since;
    uint64_t differ_applied;
    int repair_asked;
    unsigned long long links_reply_changes;
    unsigned long long mesh_reply_changes;
    unsigned long long boot;
    uint64_t cover;
    uint64_t max_clock;
    uint64_t max_clock_prev;
    uint64_t stream_run_from;
    uint64_t primary_run_from;
} mmOriginProgress;

#define MM_DIGEST_UNKNOWN 0
#define MM_DIGEST_MATCH 1
#define MM_DIGEST_DIFFER 2
#define MM_DIGEST_DIVERGED 3

static const char *mmDigestStateName(int state) {
    switch (state) {
    case MM_DIGEST_MATCH: return "match";
    case MM_DIGEST_DIFFER: return "differ";
    case MM_DIGEST_DIVERGED: return "diverged";
    default: return "unknown";
    }
}

static uint64_t mmCoverFloor(void);
static void mmCoverForget(mmOriginProgress *p);

static mmOriginProgress *mmOriginProgressLookup(sds origin, int create) {
    dictEntry *de = dictFind(server.mm_origin_progress, origin);
    if (de) return dictGetVal(de);
    if (!create) return NULL;
    mmOriginProgress *p = zcalloc(sizeof(*p));
    p->updated = server.unixtime;
    p->max_clock = mmCoverFloor();
    p->max_clock_prev = p->max_clock;
    p->stream_run_from = p->max_clock;
    dictAdd(server.mm_origin_progress, sdsdup(origin), p);
    if (strcasecmp(origin, server.mm_origin_id) && streamMMTagOf(origin) == streamMMTag()) {
        server.stat_mm_stream_tag_conflicts++;
        serverLog(LL_WARNING, "Origin %s has the same stream tag (%u) as this node: automatic stream IDs of the two nodes can be the same. Set another multi-master-origin-id on one of the nodes.", origin, streamMMTag());
    }
    return p;
}

/* The progress of the origin of the forward link c. A progress that was removed while the link stayed up (REPLICAOF
 * REMOVE of the upstream of the origin) gets the boot of the link again (REPLCONF mm-boot is sent only once on each
 * link): without it, mmOriginProgressIsCopy() does not find the copies of the frames of the origin. */
static mmOriginProgress *mmOriginProgressOfLink(client *c) {
    mmOriginProgress *p = mmOriginProgressLookup(c->repl_data->replica_uuid, 1);
    if (p->boot == 0) p->boot = c->repl_data->mm_boot;
    return p;
}

/* All frames of the origin up to this replay id and clock were applied: they arrived in order on its forward link c.
 * After a gap (frames of the origin were lost) the progress stays until the sync from the origin completes.
 * In cluster mode a frame does not move the clock: an older frame of the origin can come later from another link
 * (-MMMOVED). Only the heartbeat moves it (mmClusterHeartbeatClock() at the origin). */
static void mmOriginProgressDirect(client *c, unsigned long long replay_id, uint64_t clock) {
    sds origin = c->repl_data->replica_uuid;
    mmOriginProgress *p = mmOriginProgressOfLink(c);
    p->direct = 1;
    p->updated = server.unixtime;
    if (p->gap) return;
    if (replay_id > p->replay_id) {
        p->replay_id = replay_id;
        rreplaySeenPrune(origin, p->replay_id);
    }
    if (server.cluster_enabled) return;
    if (clock > p->clock) p->clock = clock;
    if (p->clock > p->cover) p->cover = p->clock;
}

/* Return 1 if a frame of an origin is a copy that this node processed already, on any link. The origin sends all its
 * frames on its forward link to this node in replay id order (also again after a reconnect), so each frame with a replay
 * id that is not higher than the progress of that link was processed. The rule applies only after the origin sent its
 * first replay id of the process (REPLCONF mm-boot). This does not depend on the dedupe window, which stays only for
 * origins without a direct link (a chain or a ring) and for a copy that arrives before the direct one. */
static int mmOriginProgressIsCopy(sds origin, unsigned long long replay_id) {
    mmOriginProgress *p = mmOriginProgressLookup(origin, 0);
    return p != NULL && p->direct && p->boot != 0 && replay_id <= p->replay_id;
}

/* The origin of a forward link sent the first replay id of its process. If it is not higher than the progress, the
 * replay ids of the origin went back (a restart without the RDB, with a clock that went back): set the progress to the
 * replay id before it and remove the dedupe keys of the origin from it, so that the new frames are not copies. */
static int mmOriginProgressBoot(client *c, const char *value) {
    char *end;
    errno = 0;
    unsigned long long boot = strtoull(value, &end, 10);
    if (value[0] == '\0' || value[0] == '-' || *end != '\0' || errno != 0 || boot == 0) return C_ERR;
    sds origin = c->repl_data->replica_uuid;
    mmOriginProgress *p = mmOriginProgressLookup(origin, 1);
    if (boot <= p->replay_id) {
        serverLog(LL_WARNING, "Origin %s started with replay id %llu, not higher than its progress %llu on this node. The progress goes back to it.",
                  origin, boot, p->replay_id);
        p->replay_id = boot - 1;
        rreplayDedupForgetOrigin(origin, boot);
    }
    p->boot = boot;
    c->repl_data->mm_boot = boot;
    return C_OK;
}

static void mmOriginProgressRelayed(sds origin) {
    mmOriginProgress *p = mmOriginProgressLookup(origin, 1);
    if (!p->direct) p->updated = server.unixtime;
}

static uint64_t mmOriginMemberHash(const char *id) {
    char buf[CONFIG_RUN_ID_SIZE];
    for (int i = 0; i < CONFIG_RUN_ID_SIZE; i++) buf[i] = tolower((unsigned char)id[i]);
    uint64_t h = crc64(0, (unsigned char *)buf, CONFIG_RUN_ID_SIZE);
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    h *= 0xc4ceb9fe1a85ec53ULL;
    h ^= h >> 33;
    return h;
}

/* Digest of this node and the origins that it gets on direct links. Nodes with the same digest see the same members. */
static uint64_t mmOriginProgressMembers(void) {
    uint64_t digest = mmOriginMemberHash(server.mm_origin_id);
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        if (p->direct) digest += mmOriginMemberHash(dictGetKey(de));
    }
    dictReleaseIterator(di);
    return digest;
}

/* Lowest clock up to which this node applied all frames of each direct origin. 0 if there is no direct origin. */
static uint64_t mmOriginProgressLocalMin(void) {
    uint64_t min = 0;
    int found = 0;
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        if (!p->direct) continue;
        if (!found || p->clock < min) min = p->clock;
        found = 1;
    }
    dictReleaseIterator(di);
    return min;
}

/* Return 1 if this node gets the frames of each origin that it knows on a direct link:
 * - no origin arrives only by relay or in the stream of the primary
 * - the current primary is a direct origin, and the primary link is up (a full sync can bring older data)
 * - in cluster mode, this node merged from each origin (first contact): the data of an origin from before its link
 *   comes with a merge, not with frames, so a tombstone must stay until that merge */
static int mmOriginProgressLocalClosed(void) {
    if (server.mm_restart_repair) return 0;
    if (server.primary_host) {
        if (server.repl_state != REPL_STATE_CONNECTED) return 0;
        valkeyUpstreamRuntime *primary = findCurrentPrimaryUpstreamRuntime();
        if (primary == NULL || primary->peer_origin_id == NULL) return 0;
        mmOriginProgress *pp = mmOriginProgressLookup(primary->peer_origin_id, 0);
        if (pp == NULL || !pp->direct) return 0;
    }
    int closed = 1;
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        if (!p->direct || p->gap) closed = 0;
        if (server.cluster_enabled && !mmClusterSyncedHas(dictGetKey(de))) closed = 0;
    }
    dictReleaseIterator(di);
    return closed;
}

/* Return 1 if each node of the mesh gets the frames of each origin on a direct link (a closed mesh). 0 if:
 * - this node is not closed (mmOriginProgressLocalClosed()), or has no direct origin
 * - a direct origin sends no heartbeat (an old version), is not closed, or sees other members than this node
 * In cluster mode the members are not compared: each node has links only to the owners of its slots, and each frame of
 * an origin for a slot of this node comes on the link of the origin to this node. */
static int mmOriginProgressMeshIsClosed(void) {
    if (!server.active_replica || !server.multi_master || dictSize(server.mm_origin_progress) == 0) return 0;
    if (!mmOriginProgressLocalClosed()) return 0;
    uint64_t members = mmOriginProgressMembers();
    int closed = 1;
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        if (!p->heartbeat || !p->peer_closed || (!server.cluster_enabled && p->peer_members != members)) {
            closed = 0;
            break;
        }
    }
    dictReleaseIterator(di);
    return closed;
}

/* Clock up to which each node of a closed mesh applied all frames of each origin (GC by progress). 0 if it is not known.
 * Each direct origin also reports its own minimum, so no node can bring an older value back in a full sync. */
static uint64_t mmOriginProgressSafeClock(void) {
    if (!mmOriginProgressMeshIsClosed()) return 0;
    uint64_t safe = UINT64_MAX;
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        if (p->clock < safe) safe = p->clock;
        if (p->peer_min < safe) safe = p->peer_min;
    }
    dictReleaseIterator(di);
    return safe == UINT64_MAX ? 0 : safe;
}

/* REPLCONF mm-clock <clock>:<min>:<members>:<closed> on the forward link of an origin:
 * - clock: the origin sent all its frames up to this clock before the heartbeat, and its next frames have a higher clock
 * - min: mmOriginProgressLocalMin() of the origin
 * - members: mmOriginProgressMembers() of the origin, in hexadecimal
 * - closed: mmOriginProgressLocalClosed() of the origin */
static int mmOriginProgressHeartbeat(client *c, sds value) {
    if (!isdigit((unsigned char)value[0])) return C_ERR;
    char *end;
    errno = 0;
    unsigned long long clock = strtoull(value, &end, 10);
    if (*end != ':' || !isdigit((unsigned char)end[1])) return C_ERR;
    unsigned long long min = strtoull(end + 1, &end, 10);
    if (*end != ':' || !isxdigit((unsigned char)end[1])) return C_ERR;
    unsigned long long members = strtoull(end + 1, &end, 16);
    if (*end != ':' || (end[1] != '0' && end[1] != '1') || end[2] != '\0' || errno != 0) return C_ERR;
    int closed = end[1] == '1';

    sds origin = c->repl_data->replica_uuid;
    mmOriginProgress *p = mmOriginProgressOfLink(c);
    p->direct = 1;
    p->heartbeat = 1;
    if (clock > p->clock && !p->gap) p->clock = clock;
    if (!p->gap && p->clock > p->cover) p->cover = p->clock;
    p->peer_min = min;
    p->peer_members = members;
    p->peer_closed = closed;
    p->updated = server.unixtime;
    mvccObserveRemoteClock(clock, origin);
    return C_OK;
}

uint64_t siphash(const uint8_t *in, const size_t inlen, const uint8_t *k);
static const uint8_t mm_digest_seed[16] = {'v', 'a', 'l', 'k', 'e', 'y', '-', 'm', 'm', '-', 'd', 'i', 'g', 'e', 's', 't'};

/* Note that this node processed a frame of an origin. The replay ids of an origin only increase, so equal values on two
 * nodes show that both processed the same frames of the origin (a lost frame makes the digests different). */
static void mmAppliedNote(sds origin, unsigned long long replay_id) {
    if (server.mm_applied == NULL) return;
    dictEntry *de = dictFind(server.mm_applied, origin);
    if (de) {
        uint64_t *idp = dictGetVal(de);
        if (replay_id > *idp) *idp = replay_id;
        return;
    }
    uint64_t *idp = zmalloc(sizeof(*idp));
    *idp = replay_id;
    dictAdd(server.mm_applied, sdsdup(origin), idp);
}

static uint64_t mmAppliedEntryHash(const char *origin, unsigned long long replay_id) {
    uint8_t buf[CONFIG_RUN_ID_SIZE + sizeof(uint64_t)];
    for (int i = 0; i < CONFIG_RUN_ID_SIZE; i++) buf[i] = tolower((unsigned char)origin[i]);
    uint64_t id_be = htonu64((uint64_t)replay_id);
    memcpy(buf + CONFIG_RUN_ID_SIZE, &id_be, sizeof(id_be));
    return siphash(buf, sizeof(buf), mm_digest_seed);
}

/* Call fn for each origin and the highest replay id that this node processed for it, this node included. */
static void mmAppliedForEach(void (*fn)(const char *origin, unsigned long long replay_id, void *privdata), void *privdata) {
    int own_seen = 0;
    dictIterator *di = dictGetIterator(server.mm_applied);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds origin = dictGetKey(de);
        if (sdslen(origin) != CONFIG_RUN_ID_SIZE) continue;
        unsigned long long id = *(uint64_t *)dictGetVal(de);
        if (!strcasecmp(origin, server.mm_origin_id)) {
            own_seen = 1;
            if (server.mm_applied_own > id) id = server.mm_applied_own;
        }
        fn(origin, id, privdata);
    }
    dictReleaseIterator(di);
    if (!own_seen && server.mm_applied_own) fn(server.mm_origin_id, server.mm_applied_own, privdata);
}

static void mmAppliedDigestAdd(const char *origin, unsigned long long replay_id, void *privdata) {
    *(uint64_t *)privdata ^= mmAppliedEntryHash(origin, replay_id);
}

/* Digest of the progress vector: each origin with the highest replay id that this node processed for it. */
static uint64_t mmAppliedDigest(void) {
    uint64_t digest = 0;
    if (server.mm_applied) mmAppliedForEach(mmAppliedDigestAdd, &digest);
    return digest;
}

static void mmAppliedAuxAdd(const char *origin, unsigned long long replay_id, void *privdata) {
    sds *aux = privdata;
    *aux = sdscatprintf(*aux, "%s%.*s:%llu", sdslen(*aux) ? "," : "", CONFIG_RUN_ID_SIZE, origin, replay_id);
}

/* The mm-applied AUX value: "<origin>:<replay-id>,...". NULL if there is no entry. */
sds replicationMMAppliedAux(void) {
    if (server.mm_applied == NULL) return NULL;
    sds aux = sdsempty();
    mmAppliedForEach(mmAppliedAuxAdd, &aux);
    if (sdslen(aux) == 0) {
        sdsfree(aux);
        return NULL;
    }
    return aux;
}

static void mmSeenAuxAdd(sds *aux, const char *origin, unsigned long long first, unsigned long long last) {
    *aux = sdscatprintf(*aux, "%s%.*s:%llu-%llu", sdslen(*aux) ? "," : "", CONFIG_RUN_ID_SIZE, origin, first, last);
}

/* The mm-seen AUX value: the replay ids of each origin that this node processed, so the data holds their writes. A full
 * sync with merge adds them to the processed ranges of the receiver (mmSeenLoad()): a copy of such a frame that comes
 * later on another link is not applied again. The ids:
 * - of this node: its frames from the boot of the process to the last replay id
 * - of an origin with a forward link to this node: up to its progress (mmOriginProgressIsCopy())
 * - of each origin: its processed ranges
 * NULL if there is no id. */
sds replicationMMSeenAux(void) {
    if (!server.active_replica || !server.multi_master || server.mm_origin_progress == NULL) return NULL;
    sds aux = sdsempty();
    if (server.rreplay_boot_seq && server.rreplay_seq >= server.rreplay_boot_seq)
        mmSeenAuxAdd(&aux, server.mm_origin_id, server.rreplay_boot_seq, server.rreplay_seq);
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds origin = dictGetKey(de);
        if (sdslen(origin) == CONFIG_RUN_ID_SIZE && mmOriginProgressIsCopy(origin, 1))
            mmSeenAuxAdd(&aux, origin, 1, ((mmOriginProgress *)dictGetVal(de))->replay_id);
    }
    dictReleaseIterator(di);
    if (rreplay_seen_ranges) {
        di = dictGetIterator(rreplay_seen_ranges);
        while ((de = dictNext(di)) != NULL) {
            sds origin = dictGetKey(de);
            rreplaySeenRanges *rs = dictGetVal(de);
            if (sdslen(origin) != CONFIG_RUN_ID_SIZE) continue;
            for (size_t i = 0; i < rs->n; i++) mmSeenAuxAdd(&aux, origin, rs->r[i].lo, rs->r[i].hi);
        }
        dictReleaseIterator(di);
    }
    if (sdslen(aux) == 0) {
        sdsfree(aux);
        return NULL;
    }
    return aux;
}

/* Add the mm-seen AUX value of an RDB to the processed ranges (replicationMMSeenAux()). Not in cluster mode: there an
 * RDB has only some slots, and a moved frame is not a copy. */
static void mmSeenLoad(const rdbSaveInfo *rsi) {
    if (!server.active_replica || !server.multi_master || server.cluster_enabled) return;
    if (rsi == NULL || rsi->mm_seen_aux == NULL) return;
    dict *loaded = dictCreate(&rreplaySeenRangesDictType);
    int count = 0;
    sds *parts = sdssplitlen(rsi->mm_seen_aux, sdslen(rsi->mm_seen_aux), ",", 1, &count);
    for (int i = 0; parts && i < count; i++) {
        sds p = parts[i];
        if (sdslen(p) < CONFIG_RUN_ID_SIZE + 4 || p[CONFIG_RUN_ID_SIZE] != ':') continue;
        char *end;
        errno = 0;
        unsigned long long first = strtoull(p + CONFIG_RUN_ID_SIZE + 1, &end, 10);
        if (*end != '-' || errno != 0) continue;
        unsigned long long last = strtoull(end + 1, &end, 10);
        if (*end != '\0' || errno != 0 || first == 0 || first > last || last == ULLONG_MAX) continue;
        sds origin = sdsnewlen(p, CONFIG_RUN_ID_SIZE);
        if (!isValidReplicationUUID(origin)) {
            sdsfree(origin);
            continue;
        }
        dictEntry *de = dictFind(loaded, origin);
        rreplaySeenRanges *rs;
        if (de) {
            rs = dictGetVal(de);
            sdsfree(origin);
        } else {
            rs = zcalloc(sizeof(*rs));
            dictAdd(loaded, origin, rs);
        }
        if (rs->n == rs->cap) {
            rs->cap = rs->cap ? rs->cap * 2 : 4;
            rs->r = zrealloc(rs->r, sizeof(*rs->r) * rs->cap);
        }
        rs->r[rs->n++] = (rreplayIdRange){first, last};
    }
    sdsfreesplitres(parts, count);
    dictIterator *di = dictGetIterator(loaded);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        rreplaySeenRanges *rs = dictGetVal(de);
        rreplaySeenMerge(dictGetKey(de), rs->r, rs->n);
    }
    dictReleaseIterator(di);
    dictRelease(loaded);
}

/* Load the mm-applied AUX value of an RDB. With replace (a full dataset), the loaded values replace the values of the
 * other origins. Without replace (a merge), each origin keeps the higher value. The own frames of this node stay. */
static void mmAppliedLoad(const rdbSaveInfo *rsi, int replace) {
    if (server.mm_applied == NULL) return;
    if (replace) dictEmpty(server.mm_applied, NULL);
    if (rsi == NULL || rsi->mm_applied_aux == NULL) return;
    int count = 0;
    sds *parts = sdssplitlen(rsi->mm_applied_aux, sdslen(rsi->mm_applied_aux), ",", 1, &count);
    for (int i = 0; parts && i < count; i++) {
        sds p = parts[i];
        if (sdslen(p) < CONFIG_RUN_ID_SIZE + 2 || p[CONFIG_RUN_ID_SIZE] != ':') continue;
        char *end;
        errno = 0;
        unsigned long long id = strtoull(p + CONFIG_RUN_ID_SIZE + 1, &end, 10);
        if (*end != '\0' || errno != 0 || id == 0) continue;
        sds origin = sdsnewlen(p, CONFIG_RUN_ID_SIZE);
        if (isValidReplicationUUID(origin)) mmAppliedNote(origin, id);
        sdsfree(origin);
    }
    sdsfreesplitres(parts, count);
}

static void mmRepairRequestAdd(const char *host, int port, sds origin, int full);

static valkeyUpstreamRuntime *mmUpstreamRuntimeOfOrigin(sds origin) {
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime && runtime->host && runtime->peer_origin_id && !strcasecmp(runtime->peer_origin_id, origin)) return runtime;
    }
    return NULL;
}

/* Return 1 if this node asks an origin for a repair sync after a divergence: mm-divergence-repair must be on.
 * If the origin also gets the digest of this node and also repairs, only the node with the lower origin ID asks. */
static int mmDigestAsksRepair(sds origin, const mmOriginProgress *p) {
    if (!server.mm_divergence_repair) return 0;
    if (!p->peer_repair) return 1;
    valkeyUpstreamRuntime *runtime = mmUpstreamRuntimeOfOrigin(origin);
    if (runtime == NULL || !upstreamRuntimeLinkIsUp(runtime) || runtime->mm_clock_unsupported || runtime->mm_digest_unsupported) return 1;
    return strcasecmp(server.mm_origin_id, origin) < 0;
}

/* Compare the digest of an origin with the digest of this node, only at the same progress: both nodes processed the
 * same frames, so the digests must be equal. A difference is a divergence only if it stays mm-divergence-confirm-time
 * seconds at the same progress while the GC of this node and of the origin has no work (mvccGcBusy()): frames that
 * arrive out of order and expires make short differences, and each node removes tombstones in its own order and at
 * its own speed, so the digests are different until both GCs end.
 * The repair is a full sync with merge in the two directions: this node queues a sync from the origin (if the origin is
 * an upstream of this node), and the origin queues a sync from this node. Each side can have the newer value of a key.
 * Return 1 if this node asks the origin for a repair sync (one time for each divergence). */
static int mmDigestCompare(sds origin, mmOriginProgress *p, uint64_t applied, uint64_t digest) {
    if (p->peer_applied != applied) {
        p->differ_since = 0;
        if (p->digest_state != MM_DIGEST_DIVERGED) p->digest_state = MM_DIGEST_UNKNOWN;
        return 0;
    }
    if (p->peer_digest == digest) {
        if (p->digest_state == MM_DIGEST_DIVERGED)
            serverLog(LL_NOTICE, "MM convergence check: origin %s has the same digest as this node again.", origin);
        p->digest_state = MM_DIGEST_MATCH;
        p->differ_since = 0;
        p->repair_asked = 0;
        return 0;
    }
    if (p->differ_since == 0 || p->differ_applied != applied || p->peer_gc_busy || mvccGcBusy()) {
        p->differ_since = server.unixtime;
        p->differ_applied = applied;
        if (p->digest_state != MM_DIGEST_DIVERGED) p->digest_state = MM_DIGEST_DIFFER;
        return 0;
    }
    if (server.unixtime - p->differ_since < server.mm_divergence_confirm_time) return 0;
    if (p->digest_state != MM_DIGEST_DIVERGED) {
        p->digest_state = MM_DIGEST_DIVERGED;
        server.mm_divergence_detected++;
        serverLog(LL_WARNING,
                  "MM convergence check: origin %s and this node processed the same frames, but their digests are different "
                  "for %lld seconds (origin %016llx, this node %016llx).",
                  origin, (long long)(server.unixtime - p->differ_since), (unsigned long long)p->peer_digest,
                  (unsigned long long)digest);
    }
    if (p->repair_asked || !mmDigestAsksRepair(origin, p)) return 0;
    p->repair_asked = 1;
    server.mm_divergence_repairs++;
    serverLog(LL_WARNING, "MM convergence check: origin %s and this node must do a full sync with merge from each other (repair of a divergence).", origin);
    valkeyUpstreamRuntime *runtime = mmUpstreamRuntimeOfOrigin(origin);
    if (runtime) mmRepairRequestAdd(runtime->host, runtime->port, origin, 1);
    return 1;
}

#define MM_DIGEST_FLAG_REPAIR 1
#define MM_DIGEST_FLAG_GC_BUSY 2
#define MM_DIGEST_VERDICT_TTL 3

/* Return 1 if this node compares its digest with the digest of the origin itself: the origin sends heartbeats on its
 * forward link to this node (mmDigestCompare()). */
static int mmDigestComparedHere(sds origin) {
    mmOriginProgress *p = mmOriginProgressLookup(origin, 0);
    return p != NULL && p->heartbeat;
}

/* Return 1 if the upstream of runtime replied in the last MM_DIGEST_VERDICT_TTL seconds that the digest of this node
 * differs from its own digest at the same progress (+MMDIVERGED). The upstream sends this reply to each REPLCONF
 * mm-digest while the divergence stays. */
static int mmDigestUpstreamReportsDivergence(const valkeyUpstreamRuntime *runtime) {
    return runtime && runtime->peer_origin_id && runtime->mm_peer_diverged &&
           server.unixtime - runtime->mm_peer_diverged <= MM_DIGEST_VERDICT_TTL;
}

/* The upstream of runtime compares the digest of this node with its own digest, and found a divergence. A node that gets
 * no frames on a direct link (a leaf of a tree) cannot compare digests itself, so without this it shows mm_status:ok.
 * A node that compares its digest with the upstream itself keeps its own result (its own confirm time). */
static void mmDigestUpstreamDiverged(valkeyUpstreamRuntime *runtime) {
    if (runtime->peer_origin_id == NULL || mmDigestComparedHere(runtime->peer_origin_id)) return;
    if (!mmDigestUpstreamReportsDivergence(runtime)) {
        server.mm_divergence_detected++;
        serverLog(LL_WARNING, "MM convergence check: upstream %s:%d (origin %s) processed the same frames as this node, but their digests are different.",
                  runtime->host ? runtime->host : "?", runtime->port, runtime->peer_origin_id);
    }
    runtime->mm_peer_diverged = server.unixtime;
}

/* Return 1 if this node found a divergence with the origin of the forward link c: the reply to its REPLCONF mm-digest
 * is then +MMDIVERGED (mmDigestUpstreamDiverged() at the origin). */
static int mmDigestLinkDiverged(client *c) {
    mmOriginProgress *p = mmOriginProgressLookup(c->repl_data->replica_uuid, 0);
    return p != NULL && p->digest_state == MM_DIGEST_DIVERGED;
}

/* The flags digit of REPLCONF mm-digest: MM_DIGEST_FLAG_REPAIR if mm-divergence-repair is on at the origin,
 * MM_DIGEST_FLAG_GC_BUSY if the key clock GC of the origin has work (mvccGcBusy()). */
static int mmDigestFlags(void) {
    return (server.mm_divergence_repair ? MM_DIGEST_FLAG_REPAIR : 0) | (mvccGcBusy() ? MM_DIGEST_FLAG_GC_BUSY : 0);
}

/* Parse the flags digit at the end of a REPLCONF mm-digest value. Return the flags, or -1 if the value is not valid. */
static int mmDigestFlagsParse(const char *s) {
    if (s[0] < '0' || s[0] > '3' || s[1] != '\0') return -1;
    return s[0] - '0';
}

/* Cluster mode: REPLCONF mm-digest c:<progress>:<digest>:<gc-clock>:<flags> (008 C12). progress and digest are the
 * values of mmClusterLinkCheck() for the link, in hexadecimal, or "-" if the origin cannot compute them. gc-clock is the
 * GC progress clock of the origin: the owners of a slot remove a key clock only below the lowest clock of all owners.
 * flags is the flags digit of mmDigestFlags().
 * This node compares the digests only when it computes the same progress value for the link (same common slots, same
 * frames processed). A value in the format outside cluster mode is ignored. */
static int mmDigestHeartbeatCluster(client *c, sds value) {
    if (value[0] != 'c') return 0;
    if (value[1] != ':') return -1;
    const char *f = value + 2;
    int known = f[0] != '-';
    uint64_t peer_progress = 0, peer_digest = 0;
    char *end;
    errno = 0;
    if (known) {
        if (!isxdigit((unsigned char)f[0])) return -1;
        peer_progress = strtoull(f, &end, 16);
        if (*end != ':' || !isxdigit((unsigned char)end[1])) return -1;
        peer_digest = strtoull(end + 1, &end, 16);
    } else {
        if (f[1] != ':' || f[2] != '-') return -1;
        end = (char *)f + 3;
    }
    if (*end != ':' || !isdigit((unsigned char)end[1])) return -1;
    unsigned long long gc_clock = strtoull(end + 1, &end, 10);
    if (*end != ':' || errno != 0) return -1;
    int flags = mmDigestFlagsParse(end + 1);
    if (flags < 0) return -1;

    sds origin = c->repl_data->replica_uuid;
    mmOriginProgress *p = mmOriginProgressLookup(origin, 1);
    p->peer_gc_clock = gc_clock;
    p->peer_gc_known = 1;
    p->peer_repair = (flags & MM_DIGEST_FLAG_REPAIR) != 0;
    p->peer_gc_busy = (flags & MM_DIGEST_FLAG_GC_BUSY) != 0;
    uint64_t progress = 0, digest = 0;
    valkeyUpstreamRuntime *runtime = mmUpstreamRuntimeOfOrigin(origin);
    unsigned char own[CLUSTER_SLOTS / 8];
    mmClusterOwnSlots(own);
    if (!known || runtime == NULL || !mmClusterLinkCheck(runtime, own, &progress, &digest)) {
        p->differ_since = 0;
        if (p->digest_state != MM_DIGEST_DIVERGED) p->digest_state = MM_DIGEST_UNKNOWN;
        return 0;
    }
    p->peer_applied = peer_progress;
    p->peer_digest = peer_digest;
    return mmDigestCompare(origin, p, progress, digest);
}

/* The MM digest of the node: the key clocks and the list terms, and the content terms (mm_content.c). */
static uint64_t mmNodeDigest(void) {
    return server.mvcc_digest ^ mmContentDigest();
}

/* REPLCONF mm-digest <applied>:<digest>:<flags> on the forward link of an origin, after mm-clock:
 * - applied: mmAppliedDigest() of the origin, in hexadecimal
 * - digest: the MM digest of the origin (mmNodeDigest()), in hexadecimal
 * - flags: the flags digit of mmDigestFlags()
 * In cluster mode the format is the format of mmDigestHeartbeatCluster().
 * Return 1 if the origin must do a repair sync from this node, 0 if not, -1 if the value is not valid. */
static int mmDigestHeartbeat(client *c, sds value) {
    if (server.cluster_enabled) return mmDigestHeartbeatCluster(c, value);
    if (!isxdigit((unsigned char)value[0])) return -1;
    char *end;
    errno = 0;
    unsigned long long applied = strtoull(value, &end, 16);
    if (*end != ':' || !isxdigit((unsigned char)end[1])) return -1;
    unsigned long long digest = strtoull(end + 1, &end, 16);
    if (*end != ':' || errno != 0) return -1;
    int flags = mmDigestFlagsParse(end + 1);
    if (flags < 0) return -1;

    sds origin = c->repl_data->replica_uuid;
    mmOriginProgress *p = mmOriginProgressLookup(origin, 1);
    p->peer_applied = applied;
    p->peer_digest = digest;
    p->peer_repair = (flags & MM_DIGEST_FLAG_REPAIR) != 0;
    p->peer_gc_busy = (flags & MM_DIGEST_FLAG_GC_BUSY) != 0;
    return mmDigestCompare(origin, p, mmAppliedDigest(), mmNodeDigest());
}


/* Link state (T-43): each node knows the forward edges of all nodes, and relays a frame of an origin only on the
 * shortest-path tree of the origin. A record has the forward edges of one node: the origin IDs of its upstreams with a
 * link that is up, and for each a flag that the upstream is also its connected primary (a stream edge to the node). */
typedef struct mmLinkEdge {
    char id[CONFIG_RUN_ID_SIZE + 1];
    int primary;
} mmLinkEdge;

typedef struct mmLinkRecord {
    uint64_t version;
    uint64_t seen;
    uint64_t cover;
    time_t updated;
    int nedges;
    mmLinkEdge *edges;
} mmLinkRecord;

static dict *mm_lsdb = NULL;
static dict *mm_lsdb_targets = NULL;
static uint64_t mm_lsdb_digest = 0;
static unsigned long long mm_lsdb_changes = 0;
static int mm_lsdb_stable = 0;
static int mm_lsdb_members = 0;
static sds mm_lsdb_member_ids = NULL;

static void mmLinkRecordFree(void *val) {
    mmLinkRecord *r = val;
    zfree(r->edges);
    zfree(r);
}

static uint64_t mmCoverOwnMin(void);

static void mmLinkRecordEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    mmLinkRecordFree(dictGetVal(de));
    zfree(de);
}

static dictType mmLinkRecordDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmLinkRecordEntryFree,
};
static dictType mmLinkTargetsDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = dictEntryDestructorSdsKeyValue,
};

static int mmLinkEdgeCompare(const void *a, const void *b) {
    return strcasecmp(((const mmLinkEdge *)a)->id, ((const mmLinkEdge *)b)->id);
}

static int mmLinkRecordEdgesEqual(const mmLinkRecord *a, const mmLinkRecord *b) {
    if (a->nedges != b->nedges) return 0;
    for (int i = 0; i < a->nedges; i++) {
        if (strcasecmp(a->edges[i].id, b->edges[i].id) || a->edges[i].primary != b->edges[i].primary) return 0;
    }
    return 1;
}

static mmLinkRecord *mmLinkRecordGet(const char *origin) {
    if (mm_lsdb == NULL) return NULL;
    sds key = sdsnew(origin);
    dictEntry *de = dictFind(mm_lsdb, key);
    sdsfree(key);
    return de ? dictGetVal(de) : NULL;
}

/* Index of each member in members, or -1. */
static int mmLinkMemberIndex(sds *members, int count, const char *id) {
    for (int i = 0; i < count; i++) {
        if (!strcasecmp(members[i], id)) return i;
    }
    return -1;
}

/* The members: the nodes that this node can reach over the edges of all records, without direction. */
static sds *mmLinkStateMembers(int *count) {
    int cap = 8, n = 1;
    sds *members = zmalloc(sizeof(sds) * cap);
    members[0] = sdsnew(server.mm_origin_id);
    for (int i = 0; i < n; i++) {
        dictIterator *di = dictGetIterator(mm_lsdb);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            sds origin = dictGetKey(de);
            mmLinkRecord *r = dictGetVal(de);
            int origin_is_i = !strcasecmp(origin, members[i]);
            for (int e = 0; e < r->nedges; e++) {
                const char *other = NULL;
                if (origin_is_i)
                    other = r->edges[e].id;
                else if (!strcasecmp(r->edges[e].id, members[i]))
                    other = origin;
                if (other == NULL || mmLinkMemberIndex(members, n, other) >= 0) continue;
                if (n == cap) {
                    cap *= 2;
                    members = zrealloc(members, sizeof(sds) * cap);
                }
                members[n++] = sdsnew(other);
            }
        }
        dictReleaseIterator(di);
    }
    *count = n;
    return members;
}

static void mmLinkMembersFree(sds *members, int count) {
    for (int i = 0; i < count; i++) sdsfree(members[i]);
    zfree(members);
}

static uint64_t mmLinkRecordHash(const char *origin, const mmLinkRecord *r) {
    sds buf = sdsnewlen(origin, CONFIG_RUN_ID_SIZE);
    for (int e = 0; e < r->nedges; e++) {
        buf = sdscatlen(buf, r->edges[e].id, CONFIG_RUN_ID_SIZE);
        buf = sdscatlen(buf, r->edges[e].primary ? "p" : "f", 1);
    }
    sdstolower(buf);
    uint64_t h = siphash((const uint8_t *)buf, sdslen(buf), mm_digest_seed);
    sdsfree(buf);
    return h;
}

/* Compute the digest (edges of the member records, not the version and not seen), the members and the stable flag.
 * The LSDB is stable if each member has a record that saw the same digest. Clear the cached relay targets. */
static void mmLinkStateEvaluate(void) {
    int count;
    sds *members = mmLinkStateMembers(&count);
    uint64_t digest = 0;
    for (int i = 0; i < count; i++) {
        mmLinkRecord *r = mmLinkRecordGet(members[i]);
        if (r) digest ^= mmLinkRecordHash(members[i], r);
    }
    mm_lsdb_digest = digest;
    mmLinkRecord *own = mmLinkRecordGet(server.mm_origin_id);
    int stable = own != NULL;
    for (int i = 0; i < count && stable; i++) {
        mmLinkRecord *r = mmLinkRecordGet(members[i]);
        if (r == NULL || (i > 0 && r->seen != digest)) stable = 0;
    }
    if (stable != mm_lsdb_stable)
        serverLog(LL_NOTICE, "MM link state: %s (%d members, digest %016llx).",
                  stable ? "stable, relays follow the tree of each origin" : "changing, relays use flooding", count,
                  (unsigned long long)digest);
    mm_lsdb_stable = stable;
    mm_lsdb_members = count;
    if (mm_lsdb_member_ids == NULL) mm_lsdb_member_ids = sdsempty();
    sdsclear(mm_lsdb_member_ids);
    for (int i = 0; i < count; i++) mm_lsdb_member_ids = sdscatprintf(mm_lsdb_member_ids, "%s,", members[i]);
    mmLinkMembersFree(members, count);
    if (mm_lsdb_targets) dictEmpty(mm_lsdb_targets, NULL);
}

/* Put a record into the LSDB if it is newer. Return 1 if the LSDB changed. */
static int mmLinkRecordStore(sds origin, mmLinkRecord *r) {
    dictEntry *de = dictFind(mm_lsdb, origin);
    if (de) {
        mmLinkRecord *cur = dictGetVal(de);
        if (r->version <= cur->version) {
            mmLinkRecordFree(r);
            return 0;
        }
        dictSetVal(mm_lsdb, de, r);
        mmLinkRecordFree(cur);
    } else {
        dictAdd(mm_lsdb, sdsdup(origin), r);
    }
    mm_lsdb_changes++;
    return 1;
}

/* Build the own record from the upstream links, and set seen to the current digest and cover to the own cover minimum
 * (007 D8). A change gets a new version. */
static void mmLinkStateRefreshOwn(void) {
    if (mm_lsdb == NULL) {
        mm_lsdb = dictCreate(&mmLinkRecordDictType);
        mm_lsdb_targets = dictCreate(&mmLinkTargetsDictType);
    }
    mmLinkRecord *r = zcalloc(sizeof(*r));
    int cap = server.upstream_runtime ? (int)listLength(server.upstream_runtime) : 0;
    r->edges = zcalloc(sizeof(mmLinkEdge) * (cap ? cap : 1));
    listIter li;
    listNode *ln;
    if (server.upstream_runtime) {
        listRewind(server.upstream_runtime, &li);
        while ((ln = listNext(&li)) != NULL) {
            valkeyUpstreamRuntime *runtime = listNodeValue(ln);
            if (runtime == NULL || runtime->peer_origin_id == NULL || !upstreamRuntimeLinkIsUp(runtime)) continue;
            if (sdslen(runtime->peer_origin_id) != CONFIG_RUN_ID_SIZE) continue;
            int dup = 0;
            for (int e = 0; e < r->nedges; e++) {
                if (!strcasecmp(r->edges[e].id, runtime->peer_origin_id)) dup = 1;
            }
            if (dup) continue;
            memcpy(r->edges[r->nedges].id, runtime->peer_origin_id, CONFIG_RUN_ID_SIZE + 1);
            r->edges[r->nedges].primary = server.primary_host && server.repl_state == REPL_STATE_CONNECTED &&
                                          server.primary_port == runtime->port && !strcasecmp(server.primary_host, runtime->host);
            r->nedges++;
        }
    }
    qsort(r->edges, r->nedges, sizeof(mmLinkEdge), mmLinkEdgeCompare);
    sds self = sdsnew(server.mm_origin_id);
    mmLinkRecord *cur = mmLinkRecordGet(self);
    int edges_changed = cur == NULL || !mmLinkRecordEdgesEqual(cur, r);
    if (edges_changed) {
        r->cover = cur ? cur->cover : 0;
        r->version = cur ? cur->version + 1 : 0;
        if ((uint64_t)ustime() > r->version) r->version = (uint64_t)ustime();
        r->updated = server.unixtime;
        r->seen = cur ? cur->seen : 0;
        mmLinkRecordStore(self, r);
        mmLinkStateEvaluate();
        cur = mmLinkRecordGet(self);
    } else {
        mmLinkRecordFree(r);
    }
    if (cur->seen != mm_lsdb_digest) {
        cur->seen = mm_lsdb_digest;
        cur->version = cur->version + 1 > (uint64_t)ustime() ? cur->version + 1 : (uint64_t)ustime();
        cur->updated = server.unixtime;
        mm_lsdb_changes++;
        mmLinkStateEvaluate();
    }
    uint64_t cover = mmCoverOwnMin();
    if (cur->cover != cover) {
        cur->cover = cover;
        cur->version = cur->version + 1 > (uint64_t)ustime() ? cur->version + 1 : (uint64_t)ustime();
        cur->updated = server.unixtime;
        mm_lsdb_changes++;
    }
    sdsfree(self);
}

/* Remove the records of nodes that are not members for one hour (removed nodes). */
static void mmLinkStatePrune(void) {
    if (mm_lsdb == NULL) return;
    int count, removed = 0;
    sds *members = mmLinkStateMembers(&count);
    dictIterator *di = dictGetSafeIterator(mm_lsdb);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmLinkRecord *r = dictGetVal(de);
        if (mmLinkMemberIndex(members, count, dictGetKey(de)) >= 0) {
            r->updated = server.unixtime;
            continue;
        }
        if (server.unixtime - r->updated > 3600) {
            dictDelete(mm_lsdb, dictGetKey(de));
            removed = 1;
        }
    }
    dictReleaseIterator(di);
    mmLinkMembersFree(members, count);
    if (removed) {
        mm_lsdb_changes++;
        mmLinkStateEvaluate();
    }
}

/* Records: "<origin>.<version>.<seen>.<edges>.<cover>" joined with "|". Edges: "<id>p" or "<id>f" joined with ",", or "-".
 * The cover (hexadecimal) is the cover minimum of the node (007 D8). A record without it has cover 0. */
static sds mmLinkStateEncode(void) {
    sds out = sdsempty();
    dictIterator *di = dictGetIterator(mm_lsdb);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmLinkRecord *r = dictGetVal(de);
        out = sdscatprintf(out, "%s%s.%llu.%llx.", sdslen(out) ? "|" : "", (char *)dictGetKey(de), (unsigned long long)r->version,
                           (unsigned long long)r->seen);
        if (r->nedges == 0) out = sdscatlen(out, "-", 1);
        for (int e = 0; e < r->nedges; e++) out = sdscatprintf(out, "%s%s%c", e ? "," : "", r->edges[e].id, r->edges[e].primary ? 'p' : 'f');
        out = sdscatprintf(out, ".%llx", (unsigned long long)r->cover);
    }
    dictReleaseIterator(di);
    return out;
}

static int mmLinkIdIsValid(const char *p, size_t len) {
    if (len != CONFIG_RUN_ID_SIZE) return 0;
    for (size_t i = 0; i < len; i++) {
        if (!isxdigit((unsigned char)p[i])) return 0;
    }
    return 1;
}

/* Merge the records of a peer. The own record is never taken from a peer. Return -1 if the value is not valid. */
static int mmLinkStateMerge(const char *records) {
    if (!strcmp(records, "-")) return 0;
    int count = 0, changed = 0, err = 0;
    sds *parts = sdssplitlen(records, strlen(records), "|", 1, &count);
    for (int i = 0; parts && i < count && !err; i++) {
        int nf = 0;
        sds *f = sdssplitlen(parts[i], sdslen(parts[i]), ".", 1, &nf);
        if (f == NULL || (nf != 4 && nf != 5) || !mmLinkIdIsValid(f[0], sdslen(f[0]))) {
            err = 1;
        } else {
            char *end;
            errno = 0;
            mmLinkRecord *r = zcalloc(sizeof(*r));
            r->version = strtoull(f[1], &end, 10);
            if (*end != '\0' || errno) err = 1;
            r->seen = strtoull(f[2], &end, 16);
            if (*end != '\0' || errno) err = 1;
            if (nf == 5) {
                r->cover = strtoull(f[4], &end, 16);
                if (*end != '\0' || errno || !isxdigit((unsigned char)f[4][0])) err = 1;
            }
            r->updated = server.unixtime;
            int ne = 0;
            sds *edges = strcmp(f[3], "-") ? sdssplitlen(f[3], sdslen(f[3]), ",", 1, &ne) : NULL;
            r->edges = zcalloc(sizeof(mmLinkEdge) * (ne ? ne : 1));
            for (int e = 0; e < ne && !err; e++) {
                size_t len = sdslen(edges[e]);
                char kind = len ? edges[e][len - 1] : 0;
                if (len != CONFIG_RUN_ID_SIZE + 1 || (kind != 'p' && kind != 'f') || !mmLinkIdIsValid(edges[e], CONFIG_RUN_ID_SIZE)) {
                    err = 1;
                    break;
                }
                memcpy(r->edges[e].id, edges[e], CONFIG_RUN_ID_SIZE);
                r->edges[e].primary = kind == 'p';
                r->nedges++;
            }
            if (edges) sdsfreesplitres(edges, ne);
            qsort(r->edges, r->nedges, sizeof(mmLinkEdge), mmLinkEdgeCompare);
            if (err || !strcasecmp(f[0], server.mm_origin_id))
                mmLinkRecordFree(r);
            else
                changed |= mmLinkRecordStore(f[0], r);
        }
        if (f) sdsfreesplitres(f, nf);
    }
    if (parts) sdsfreesplitres(parts, count);
    if (changed) mmLinkStateEvaluate();
    return err ? -1 : 0;
}

/* Parse "<digest>:<records|->". Return -1 if the value is not valid. */
static int mmLinkStateParse(sds value, uint64_t *digest) {
    if (!isxdigit((unsigned char)value[0])) return -1;
    char *end;
    errno = 0;
    *digest = strtoull(value, &end, 16);
    if (*end != ':' || errno) return -1;
    return mmLinkStateMerge(end + 1);
}

/* REPLCONF mm-links <digest>:<records|-> on the forward link of an origin. Reply +MMLINKS <digest>:<records|->, with
 * the records of this node if the LSDB changed after the last reply to this origin or if the digests are different. */
static sds mmLinkStateHeartbeat(client *c, sds value) {
    if (mm_lsdb == NULL) mmLinkStateRefreshOwn();
    uint64_t peer_digest;
    if (mmLinkStateParse(value, &peer_digest) != 0) return NULL;
    mmOriginProgress *p = mmOriginProgressLookup(c->repl_data->replica_uuid, 1);
    sds reply = sdscatprintf(sdsempty(), "MMLINKS %016llx:", (unsigned long long)mm_lsdb_digest);
    if (p->links_reply_changes != mm_lsdb_changes || peer_digest != mm_lsdb_digest) {
        sds records = mmLinkStateEncode();
        reply = sdscatsds(reply, records);
        sdsfree(records);
        p->links_reply_changes = mm_lsdb_changes;
    } else {
        reply = sdscatlen(reply, "-", 1);
    }
    return reply;
}

static void mmLinkStateReply(valkeyUpstreamRuntime *runtime, sds value) {
    if (!server.active_replica || !server.multi_master || mm_lsdb == NULL) return;
    uint64_t digest;
    if (mmLinkStateParse(value, &digest) != 0) {
        serverLog(LL_WARNING, "Invalid +MMLINKS reply from upstream %s:%d", runtime->host ? runtime->host : "?", runtime->port);
        return;
    }
    runtime->mm_links_peer_digest = digest;
    runtime->mm_links_peer_known = 1;
}

/* Automatic mesh (spec 019). With multi-master-auto-mesh yes, each node keeps a table of the members of the mesh, one
 * entry for each origin ID, and exchanges it on the forward links (REPLCONF mm-mesh, reply +MMMESH).
 * Merge (last writer wins): the higher clock wins, with the same clock "removed" wins.
 * An entry that a node only sees has clock 1. An explicit action (ADD, REMOVE, REPLICAOF NO ONE) has a clock in ms. */
typedef struct mmMeshEntry {
    sds host;
    int port;
    uint64_t clock;
    int removed;
} mmMeshEntry;

#define MM_MESH_MAX_ENTRIES 4096

static dict *mm_mesh = NULL;
static uint64_t mm_mesh_digest = 0;
static unsigned long long mm_mesh_changes = 0;

static valkeyUpstreamRuntime *mmMeshRuntimeByEndpoint(const char *host, int port) {
    listNode *ln = findUpstreamRuntimeNode(host, port);
    return ln ? listNodeValue(ln) : NULL;
}

static void mmMeshEntryFree(void *entry) {
    dictEntry *de = entry;
    mmMeshEntry *e = dictGetVal(de);
    sdsfree(dictGetKey(de));
    sdsfree(e->host);
    zfree(e);
    zfree(de);
}

static dictType mmMeshDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsCaseHash,
    .keyCompare = dictSdsKeyCaseCompare,
    .entryDestructor = mmMeshEntryFree,
};

static int mmMeshEnabled(void) {
    return server.active_replica && server.multi_master && server.mm_auto_mesh && !server.cluster_enabled;
}

static mmMeshEntry *mmMeshGet(const char *origin) {
    if (mm_mesh == NULL || origin == NULL) return NULL;
    sds key = sdsnew(origin);
    dictEntry *de = dictFind(mm_mesh, key);
    sdsfree(key);
    return de ? dictGetVal(de) : NULL;
}

static uint64_t mmMeshHash(const char *origin, const mmMeshEntry *e) {
    sds buf = sdscatfmt(sdsnew(origin), ":%U:%s", (unsigned long long)e->clock, e->removed ? "r" : "m");
    sdstolower(buf);
    uint64_t h = siphash((const uint8_t *)buf, sdslen(buf), mm_digest_seed);
    sdsfree(buf);
    return h;
}

/* File mm-mesh.local: one line for each entry, "<origin> <clock> <m|r> <port> <host|-> [self]". */
static void mmMeshSave(void) {
    sds content = sdsempty();
    dictIterator *di = dictGetIterator(mm_mesh);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmMeshEntry *e = dictGetVal(de);
        content = sdscatfmt(content, "%s %U %s %i %s%s\n", (char *)dictGetKey(de), (unsigned long long)e->clock,
                            e->removed ? "r" : "m", e->port, e->host ? e->host : "-",
                            strcasecmp(dictGetKey(de), server.mm_origin_id) ? "" : " self");
    }
    dictReleaseIterator(di);
    mmWriteStateFile(MM_MESH_STATE_FILENAME, content);
    sdsfree(content);
}

/* A member at the address of a removed entry of another origin, with an older clock, is removed too: a node that lost
 * its origin ID (no RDB) does not come back by itself. A new node at that address joins with an explicit clock. */
static void mmMeshAddressTombstones(void) {
    dictIterator *di = dictGetIterator(mm_mesh);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmMeshEntry *e = dictGetVal(de);
        if (e->removed || e->host == NULL) continue;
        dictIterator *dj = dictGetIterator(mm_mesh);
        dictEntry *dr;
        while ((dr = dictNext(dj)) != NULL) {
            mmMeshEntry *r = dictGetVal(dr);
            if (r->removed && r->host && r->clock > e->clock && r->port == e->port && !strcasecmp(r->host, e->host)) {
                e->clock = r->clock;
                e->removed = 1;
                break;
            }
        }
        dictReleaseIterator(dj);
    }
    dictReleaseIterator(di);
}

static void mmMeshChanged(void) {
    mmMeshAddressTombstones();
    uint64_t digest = 0;
    dictIterator *di = dictGetIterator(mm_mesh);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) digest ^= mmMeshHash(dictGetKey(de), dictGetVal(de));
    dictReleaseIterator(di);
    mm_mesh_digest = digest;
    mm_mesh_changes++;
    mmMeshSave();
}

/* With direct (the entry of the node that sent the table), the address changes also if the entry does not win.
 * The own entry has no address. Return 1 on a change. */
static int mmMeshMerge(const char *origin, const char *host, int port, uint64_t clock, int removed, int direct) {
    if (mm_mesh == NULL) mm_mesh = dictCreate(&mmMeshDictType);
    if (!strcasecmp(origin, server.mm_origin_id)) host = NULL;
    mmMeshEntry *e = mmMeshGet(origin);
    if (e == NULL) {
        e = zcalloc(sizeof(*e));
        e->clock = clock;
        e->removed = removed;
        if (host) {
            e->host = sdsnew(host);
            e->port = port;
        }
        dictAdd(mm_mesh, sdsnew(origin), e);
        return 1;
    }
    int wins = clock > e->clock || (clock == e->clock && removed && !e->removed);
    int changed = 0;
    if (wins) {
        e->clock = clock;
        e->removed = removed;
        changed = 1;
    }
    if (host && (wins || direct) && (e->host == NULL || strcasecmp(e->host, host) || e->port != port)) {
        sdsfree(e->host);
        e->host = sdsnew(host);
        e->port = port;
        changed = 1;
    }
    return changed;
}

static void mmMeshExplicit(const char *origin, const char *host, int port, int removed) {
    mmMeshEntry *e = mmMeshGet(origin);
    uint64_t clock = (uint64_t)mstime();
    if (e && e->clock >= clock) clock = e->clock + 1;
    mmMeshMerge(origin, host, port, clock, removed, 0);
    mmMeshChanged();
}

static void mmMeshSee(const char *origin, const char *host, int port) {
    if (mmMeshMerge(origin, host, port, 1, 0, 0)) mmMeshChanged();
}

static void mmMeshOwnHost(connection *conn, char *buf, size_t buflen) {
    if (server.replica_announce_ip && server.replica_announce_ip[0] != '\0') {
        valkey_strlcpy(buf, server.replica_announce_ip, buflen);
        return;
    }
    if (conn && connAddrSockName(conn, buf, buflen, NULL) != -1 && !addressIsWildcard(buf)) return;
    valkey_strlcpy(buf, "-", buflen);
}

/* Entries "<origin>,<clock>,<m|r>,<port>,<host|->" joined with ";". The own entry has the address of this node on conn. */
static sds mmMeshEncode(sds s, connection *conn) {
    char own[NET_HOST_STR_LEN];
    mmMeshOwnHost(conn, own, sizeof(own));
    int first = 1;
    dictIterator *di = dictGetIterator(mm_mesh);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmMeshEntry *e = dictGetVal(de);
        const char *origin = dictGetKey(de);
        int self = !strcasecmp(origin, server.mm_origin_id);
        s = sdscatfmt(s, "%s%s,%U,%s,%i,%s", first ? "" : ";", origin, (unsigned long long)e->clock, e->removed ? "r" : "m",
                      self ? upstreamForwardAdvertisedPort() : e->port, self ? own : (e->host ? e->host : "-"));
        first = 0;
    }
    dictReleaseIterator(di);
    return s;
}

static int mmMeshHostIsValid(sds host) {
    if (sdslen(host) == 0 || sdslen(host) >= NET_HOST_STR_LEN) return 0;
    for (size_t i = 0; i < sdslen(host); i++) {
        if (isspace((unsigned char)host[i]) || host[i] == ',' || host[i] == ';') return 0;
    }
    return 1;
}

/* Parse "<digest>:<entries|->" and merge the entries. The entry of the sender gives its address (the peer address of
 * conn if it has no address). Return -1 if the value is not valid: then no entry is merged. */
static int mmMeshReceive(sds value, const char *sender, connection *conn, uint64_t *digest) {
    char *colon = strchr(value, ':');
    if (colon == NULL || colon - value != 16) return -1;
    char *end;
    errno = 0;
    *digest = strtoull(value, &end, 16);
    if (end != colon || errno) return -1;
    if (!strcmp(colon + 1, "-")) return 0;
    int count = 0;
    sds *items = sdssplitlen(colon + 1, strlen(colon + 1), ";", 1, &count);
    int ok = items != NULL && count > 0 && count <= MM_MESH_MAX_ENTRIES;
    sds **fields = zcalloc(sizeof(sds *) * (count > 0 ? count : 1));
    unsigned long long *clocks = zcalloc(sizeof(*clocks) * (count > 0 ? count : 1));
    long *ports = zcalloc(sizeof(*ports) * (count > 0 ? count : 1));
    for (int i = 0; ok && i < count; i++) {
        int nf = 0;
        fields[i] = sdssplitlen(items[i], sdslen(items[i]), ",", 1, &nf);
        ok = fields[i] != NULL && nf == 5 && isValidReplicationUUID(fields[i][0]) &&
             string2ull(fields[i][1], sdslen(fields[i][1]), &clocks[i]) && clocks[i] > 0 &&
             (!strcmp(fields[i][2], "m") || !strcmp(fields[i][2], "r")) &&
             string2l(fields[i][3], sdslen(fields[i][3]), &ports[i]) && ports[i] >= 0 && ports[i] <= 65535 &&
             mmMeshHostIsValid(fields[i][4]);
        if (fields[i] && nf != 5) {
            sdsfreesplitres(fields[i], nf);
            fields[i] = NULL;
            ok = 0;
        }
    }
    int changed = 0;
    for (int i = 0; ok && i < count; i++) {
        const char *origin = fields[i][0];
        const char *host = strcmp(fields[i][4], "-") ? fields[i][4] : NULL;
        int direct = sender && !strcasecmp(origin, sender);
        char ip[NET_IP_STR_LEN];
        if (direct && (host == NULL || addressIsWildcard(host)) && conn && connAddrPeerName(conn, ip, sizeof(ip), NULL) != -1)
            host = ip;
        if (host && addressIsWildcard(host)) host = NULL;
        changed |= mmMeshMerge(origin, host, (int)ports[i], clocks[i], fields[i][2][0] == 'r', direct);
    }
    for (int i = 0; i < count; i++) {
        if (fields[i]) sdsfreesplitres(fields[i], 5);
    }
    zfree(fields);
    zfree(clocks);
    zfree(ports);
    if (items) sdsfreesplitres(items, count);
    if (changed) mmMeshChanged();
    return ok ? 0 : -1;
}

static void mmMeshOwn(void) {
    if (mmMeshGet(server.mm_origin_id) == NULL) mmMeshSee(server.mm_origin_id, NULL, 0);
}

/* REPLCONF mm-mesh <digest>:<entries|-> on the forward link of a peer. Reply +MMMESH <digest>:<entries|->, with the
 * entries if the table changed after the last reply to this peer or if the digests are different. */
static sds mmMeshHeartbeat(client *c, sds value) {
    if (!mmMeshEnabled()) return sdsnew("MMMESH -");
    mmMeshOwn();
    uint64_t peer_digest;
    if (mmMeshReceive(value, c->repl_data->replica_uuid, c->conn, &peer_digest) != 0) return NULL;
    mmOriginProgress *p = mmOriginProgressLookup(c->repl_data->replica_uuid, 1);
    sds reply = sdscatprintf(sdsempty(), "MMMESH %016llx:", (unsigned long long)mm_mesh_digest);
    if (p->mesh_reply_changes != mm_mesh_changes || peer_digest != mm_mesh_digest) {
        reply = mmMeshEncode(reply, c->conn);
        p->mesh_reply_changes = mm_mesh_changes;
    } else {
        reply = sdscatlen(reply, "-", 1);
    }
    return reply;
}

/* +MMMESH: "-" if the upstream has multi-master-auto-mesh no (then send the table only after a change). */
static void mmMeshReply(valkeyUpstreamRuntime *runtime, const char *p, size_t len) {
    if (!mmMeshEnabled()) return;
    runtime->mm_mesh_peer_known = 1;
    if (len == 1 && p[0] == '-') {
        runtime->mm_mesh_peer_digest = mm_mesh_digest;
        return;
    }
    sds value = sdsnewlen(p, len);
    uint64_t digest;
    if (mmMeshReceive(value, runtime->peer_origin_id, runtime->link_client ? runtime->link_client->conn : NULL, &digest) != 0) {
        serverLog(LL_WARNING, "Invalid +MMMESH reply from upstream %s:%d", runtime->host ? runtime->host : "?", runtime->port);
        runtime->mm_mesh_peer_known = 0;
    } else {
        runtime->mm_mesh_peer_digest = digest;
    }
    sdsfree(value);
}

static int mmAddUpstream(char *host, int port) {
    if (addConfiguredUpstreamEndpoint(host, port) != C_OK) return C_ERR;
    if (server.primary_host == NULL) replicationSetPrimary(host, port, 0, true);
    return C_OK;
}

/* Remove a configured upstream. If it is the primary, the next upstream becomes the primary. */
static int mmRemoveUpstream(const char *host, int port) {
    int removing_current = server.primary_host && !strcasecmp(server.primary_host, host) && server.primary_port == port;
    if (removeConfiguredUpstreamEndpoint(host, port) != C_OK) return C_ERR;
    if (removing_current) {
        if (listLength(server.upstreams) == 0) {
            replicationUnsetPrimary();
        } else {
            valkeyUpstream *next = listNodeValue(listFirst(server.upstreams));
            if (next && next->host) replicationSetPrimary(next->host, next->port, 0, true);
        }
    }
    return C_OK;
}

static int mmMeshRuntimeHasAddress(valkeyUpstreamRuntime *r, mmMeshEntry *e) {
    return e->host && r->host && !strcasecmp(r->host, e->host) && r->port == e->port;
}

/* An upstream without a known origin ID (its link never came up) at the address of a removed entry, with no member at
 * that address. An upstream from MULTIMASTER ADD stays until it sends its origin ID. */
static int mmMeshRemovedAddress(valkeyUpstreamRuntime *r) {
    listNode *ln = findConfiguredUpstreamNode(r->host, r->port);
    if (ln && ((valkeyUpstream *)listNodeValue(ln))->mesh_explicit) return 0;
    int removed = 0;
    dictIterator *di = dictGetIterator(mm_mesh);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmMeshEntry *e = dictGetVal(de);
        if (!mmMeshRuntimeHasAddress(r, e)) continue;
        if (!e->removed) {
            removed = 0;
            break;
        }
        removed = 1;
    }
    dictReleaseIterator(di);
    return removed;
}

/* Remove an upstream of a removed entry, or a second upstream of one origin: keep the upstream with the address of the
 * entry, else the first upstream. */
static int mmMeshDropRuntime(valkeyUpstreamRuntime *r, mmMeshEntry *e) {
    if (e->removed) return 1;
    if (mmMeshRuntimeHasAddress(r, e)) return 0;
    int before = 1, has_address = 0, earlier = 0;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *o = listNodeValue(ln);
        if (o == r) {
            before = 0;
            continue;
        }
        if (o->host == NULL || o->peer_origin_id == NULL || strcasecmp(o->peer_origin_id, r->peer_origin_id)) continue;
        if (mmMeshRuntimeHasAddress(o, e))
            has_address = 1;
        else if (before)
            earlier = 1;
    }
    return has_address || earlier;
}

/* Make the upstreams match the table:
 * - own entry removed: remove all upstreams (the node left the mesh)
 * - remove the upstreams of removed entries (by origin ID, or by address before the origin ID is known), and the second
 *   upstream of one origin (the one without the address of the entry)
 * - add each member that has no upstream (same address, or same origin with a link that is up) */
static void mmMeshApply(void) {
    if (!mmMeshEnabled() || mm_mesh == NULL) return;
    mmMeshEntry *own = mmMeshGet(server.mm_origin_id);
    if (own && own->removed) {
        if (listLength(server.upstreams) == 0 && server.primary_host == NULL) return;
        serverLog(LL_WARNING, "This node is removed from the multi-master mesh: it removes its upstreams.");
        if (server.primary_host) replicationUnsetPrimary();
        clearConfiguredUpstreams();
        return;
    }
    list *drop = listCreate();
    listSetFreeMethod(drop, sdsfreeVoid);
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *r = listNodeValue(ln);
        if (r->host == NULL) continue;
        if (r->peer_origin_id == NULL) {
            if (mmMeshRemovedAddress(r)) {
                serverLog(LL_NOTICE, "Multi-master mesh: remove upstream %s:%d (address of a node removed from the mesh).", r->host, r->port);
                listAddNodeTail(drop, sdscatfmt(sdsempty(), "%i %s", r->port, r->host));
            }
            continue;
        }
        mmMeshEntry *e = mmMeshGet(r->peer_origin_id);
        if (e == NULL) continue;
        int remove = mmMeshDropRuntime(r, e);
        if (remove) {
            serverLog(LL_NOTICE, "Multi-master mesh: remove upstream %s:%d (origin %s, %s).", r->host, r->port, r->peer_origin_id,
                      e->removed ? "removed from the mesh" : "second address of the node");
            listAddNodeTail(drop, sdscatfmt(sdsempty(), "%i %s", r->port, r->host));
        }
    }
    listRewind(drop, &li);
    while ((ln = listNext(&li)) != NULL) {
        sds item = listNodeValue(ln);
        char *sp = strchr(item, ' ');
        mmRemoveUpstream(sp + 1, atoi(item));
    }
    listRelease(drop);
    dictIterator *di = dictGetIterator(mm_mesh);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmMeshEntry *e = dictGetVal(de);
        const char *origin = dictGetKey(de);
        if (e->removed || e->host == NULL || !strcasecmp(origin, server.mm_origin_id)) continue;
        int covered = findConfiguredUpstreamNode(e->host, e->port) != NULL;
        listRewind(server.upstream_runtime, &li);
        while (!covered && (ln = listNext(&li)) != NULL) {
            valkeyUpstreamRuntime *r = listNodeValue(ln);
            covered = r->peer_origin_id && !strcasecmp(r->peer_origin_id, origin) && upstreamRuntimeLinkIsUp(r);
        }
        if (covered || upstreamEndpointIsSelf(e->host, e->port)) continue;
        serverLog(LL_NOTICE, "Multi-master mesh: add upstream %s:%d (origin %s).", e->host, e->port, origin);
        mmAddUpstream(e->host, e->port);
    }
    dictReleaseIterator(di);
}

/* The upstream sent its origin ID. An upstream from MULTIMASTER ADD makes its entry a member with an explicit clock
 * (the node joins again). */
static void mmMeshUpstreamOrigin(valkeyUpstreamRuntime *runtime) {
    if (!mmMeshEnabled() || runtime->host == NULL || runtime->peer_origin_id == NULL) return;
    mmMeshOwn();
    listNode *ln = findConfiguredUpstreamNode(runtime->host, runtime->port);
    valkeyUpstream *u = ln ? listNodeValue(ln) : NULL;
    mmMeshEntry *e = mmMeshGet(runtime->peer_origin_id);
    if (u && u->mesh_explicit) {
        u->mesh_explicit = 0;
        if (e == NULL || e->removed) {
            serverLog(LL_NOTICE, "Multi-master mesh: upstream %s:%d (origin %s) joins the mesh.", runtime->host, runtime->port,
                      runtime->peer_origin_id);
            mmMeshExplicit(runtime->peer_origin_id, runtime->host, runtime->port, 0);
            return;
        }
    }
    if (e == NULL) mmMeshSee(runtime->peer_origin_id, runtime->host, runtime->port);
}

/* MULTIMASTER ADD (or REPLICAOF ADD, REPLICAOF <host> <port>) of a client. The own entry gets an explicit clock: if this
 * node left the mesh, it joins again. */
static void mmMeshCommandAdd(const char *host, int port) {
    if (!mmMeshEnabled()) return;
    mmMeshExplicit(server.mm_origin_id, NULL, 0, 0);
    listNode *ln = findConfiguredUpstreamNode(host, port);
    if (ln == NULL) return;
    ((valkeyUpstream *)listNodeValue(ln))->mesh_explicit = 1;
    valkeyUpstreamRuntime *r = mmMeshRuntimeByEndpoint(host, port);
    if (r && r->peer_origin_id) mmMeshUpstreamOrigin(r);
}

/* MULTIMASTER REMOVE of a client, before the upstream goes: the node leaves the mesh on all nodes. */
static void mmMeshCommandRemove(const char *host, int port) {
    if (!mmMeshEnabled() || mm_mesh == NULL) return;
    valkeyUpstreamRuntime *r = mmMeshRuntimeByEndpoint(host, port);
    sds origin = r && r->peer_origin_id ? sdsdup(r->peer_origin_id) : NULL;
    if (origin == NULL) {
        dictIterator *di = dictGetIterator(mm_mesh);
        dictEntry *de;
        while (origin == NULL && (de = dictNext(di)) != NULL) {
            mmMeshEntry *e = dictGetVal(de);
            if (e->host && !strcasecmp(e->host, host) && e->port == port) origin = sdsdup(dictGetKey(de));
        }
        dictReleaseIterator(di);
    }
    if (origin == NULL) {
        serverLog(LL_NOTICE, "Multi-master mesh: the origin ID of %s:%d is not known. Only this node removes it.", host, port);
        return;
    }
    serverLog(LL_NOTICE, "Multi-master mesh: %s:%d (origin %s) is removed from the mesh.", host, port, origin);
    mmMeshExplicit(origin, host, port, 1);
    sdsfree(origin);
}

/* REPLICAOF NO ONE of a client: this node leaves the mesh. The peers get the table on their forward links. */
static void mmMeshCommandLeave(void) {
    if (!mmMeshEnabled()) return;
    mmMeshExplicit(server.mm_origin_id, NULL, 0, 1);
}

/* Load mm-mesh.local after the origin ID is known. If the own entry of the file is a member with another origin ID (no
 * RDB and no multi-master-origin-id), the old origin ID is removed, and the new one gets the next clock (so the address
 * rule does not remove it). */
static void mmMeshLoad(void) {
    FILE *fp = fopen(MM_MESH_STATE_FILENAME, "r");
    if (fp == NULL) {
        if (errno != ENOENT) serverLog(LL_WARNING, "Unable to open '%s' for reading: %s", MM_MESH_STATE_FILENAME, strerror(errno));
        return;
    }
    if (mm_mesh) dictEmpty(mm_mesh, NULL);
    char line[NET_HOST_STR_LEN + 128];
    int loaded = 0;
    while (fgets(line, sizeof(line), fp) != NULL) {
        int argc = 0;
        sds *argv = sdssplitargs(line, &argc);
        unsigned long long clock;
        long port;
        if (argv && (argc == 5 || (argc == 6 && !strcmp(argv[5], "self"))) && isValidReplicationUUID(argv[0]) &&
            string2ull(argv[1], sdslen(argv[1]), &clock) && clock > 0 && (!strcmp(argv[2], "m") || !strcmp(argv[2], "r")) &&
            string2l(argv[3], sdslen(argv[3]), &port) && port >= 0 && port <= 65535 && mmMeshHostIsValid(argv[4])) {
            int removed = argv[2][0] == 'r';
            mmMeshMerge(argv[0], strcmp(argv[4], "-") ? argv[4] : NULL, (int)port, clock, removed, 0);
            if (argc == 6 && !removed && strcasecmp(argv[0], server.mm_origin_id)) {
                serverLog(LL_NOTICE, "Multi-master mesh: origin ID %s of this node is replaced by %s.", argv[0], server.mm_origin_id);
                mmMeshMerge(argv[0], NULL, 0, clock, 1, 0);
                mmMeshMerge(server.mm_origin_id, NULL, 0, clock + 1, 0, 0);
            }
            loaded++;
        }
        if (argv) sdsfreesplitres(argv, argc);
    }
    fclose(fp);
    if (loaded) {
        mmMeshChanged();
        serverLog(LL_NOTICE, "Loaded %d entries of the multi-master mesh from '%s'.", loaded, MM_MESH_STATE_FILENAME);
    }
}

/* One time each second: see each upstream with a known origin, make the upstreams match the table (also after a link
 * goes down), and send the table on each forward link. */
static void mmMeshCron(void) {
    if (!mmMeshEnabled()) return;
    mmMeshOwn();
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *r = listNodeValue(ln);
        if (r->host && r->peer_origin_id && mmMeshGet(r->peer_origin_id) == NULL) mmMeshSee(r->peer_origin_id, r->host, r->port);
    }
    mmMeshApply();
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *r = listNodeValue(ln);
        if (r->mm_mesh_unsupported || r->link_client == NULL || !upstreamRuntimeLinkIsUp(r)) continue;
        int full = r->mm_mesh_sent_changes != mm_mesh_changes || !r->mm_mesh_peer_known || r->mm_mesh_peer_digest != mm_mesh_digest;
        sds v = sdscatprintf(sdsempty(), "%016llx:", (unsigned long long)mm_mesh_digest);
        v = full ? mmMeshEncode(v, r->link_client->conn) : sdscatlen(v, "-", 1);
        const char *argv[] = {"REPLCONF", "mm-mesh", v};
        size_t lens[] = {8, 7, sdslen(v)};
        queueUpstreamForwardCommand(r->link_client, 3, argv, lens);
        if (full) r->mm_mesh_sent_changes = mm_mesh_changes;
        sdsfree(v);
    }
}

sds replicationMMMeshInfo(sds info) {
    int members = 0, removed = 0, i = 0;
    sds lines = sdsempty();
    if (mm_mesh) {
        dictIterator *di = dictGetIterator(mm_mesh);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            mmMeshEntry *e = dictGetVal(de);
            const char *origin = dictGetKey(de);
            if (e->removed)
                removed++;
            else
                members++;
            lines = sdscatfmt(lines, "mm_auto_mesh_%i:origin=%s,addr=%s:%i,state=%s,clock=%U,self=%i\r\n", i++, origin,
                              e->host ? e->host : "-", e->port, e->removed ? "removed" : "member", (unsigned long long)e->clock,
                              !strcasecmp(origin, server.mm_origin_id));
        }
        dictReleaseIterator(di);
    }
    info = sdscatfmt(info, "mm_auto_mesh:%i\r\nmm_auto_mesh_members:%i\r\nmm_auto_mesh_removed:%i\r\n", mmMeshEnabled(), members,
                     removed);
    info = sdscatsds(info, lines);
    sdsfree(lines);
    return info;
}

/* The upstreams (origin IDs, joined with ",") to which this node relays a frame of origin X on the tree of X.
 * Distances from X over forward edges (M -> U) and stream edges (P => M, P the primary of M). An upstream U needs no
 * relay if X has a forward edge to U, or if the primary of U is nearer to X than U. Otherwise its parent is the node
 * with the lowest origin ID one step nearer to X with a forward edge to U. */
static sds mmLinkStateComputeTargets(const char *origin) {
    int count;
    sds *members = mmLinkStateMembers(&count);
    sds targets = sdsempty();
    int x = mmLinkMemberIndex(members, count, origin);
    if (x < 0) {
        mmLinkMembersFree(members, count);
        return targets;
    }
    mmLinkRecord **rec = zcalloc(sizeof(*rec) * count);
    int *dist = zmalloc(sizeof(int) * count);
    int *queue = zmalloc(sizeof(int) * count);
    int *primary = zmalloc(sizeof(int) * count);
    for (int i = 0; i < count; i++) {
        rec[i] = mmLinkRecordGet(members[i]);
        dist[i] = -1;
        primary[i] = -1;
        for (int e = 0; rec[i] && e < rec[i]->nedges; e++) {
            if (rec[i]->edges[e].primary) primary[i] = mmLinkMemberIndex(members, count, rec[i]->edges[e].id);
        }
    }
    int head = 0, tail = 0;
    dist[x] = 0;
    queue[tail++] = x;
    while (head < tail) {
        int m = queue[head++];
        for (int e = 0; rec[m] && e < rec[m]->nedges; e++) {
            int u = mmLinkMemberIndex(members, count, rec[m]->edges[e].id);
            if (u >= 0 && dist[u] < 0) {
                dist[u] = dist[m] + 1;
                queue[tail++] = u;
            }
        }
        for (int v = 0; v < count; v++) {
            if (primary[v] == m && dist[v] < 0) {
                dist[v] = dist[m] + 1;
                queue[tail++] = v;
            }
        }
    }
    for (int e = 0; rec[0] && e < rec[0]->nedges; e++) {
        int u = mmLinkMemberIndex(members, count, rec[0]->edges[e].id);
        if (u < 0 || u == x || dist[u] <= 0 || dist[0] != dist[u] - 1) continue;
        int direct = 0;
        for (int k = 0; rec[x] && k < rec[x]->nedges; k++) {
            if (!strcasecmp(rec[x]->edges[k].id, members[u])) direct = 1;
        }
        if (direct) continue;
        if (primary[u] >= 0 && dist[primary[u]] >= 0 && dist[primary[u]] < dist[u]) continue;
        int parent = -1;
        for (int m = 0; m < count; m++) {
            if (dist[m] != dist[u] - 1 || rec[m] == NULL) continue;
            int has = 0;
            for (int k = 0; k < rec[m]->nedges; k++) {
                if (!strcasecmp(rec[m]->edges[k].id, members[u])) has = 1;
            }
            if (has && (parent < 0 || strcasecmp(members[m], members[parent]) < 0)) parent = m;
        }
        if (parent == 0) targets = sdscatprintf(targets, "%s,", members[u]);
    }
    zfree(rec);
    zfree(dist);
    zfree(queue);
    zfree(primary);
    mmLinkMembersFree(members, count);
    return targets;
}

/* Return 1 if this node relays a frame of origin to the upstream with the origin ID peer. With an LSDB that is not
 * stable, an upstream with an unknown origin ID, or an upstream that is not a member (its link is down and no other
 * node reaches it), the node floods: it relays (or queues) the frame for the upstream, so it gets it after a reconnect. */
static int mmLinkStateRelays(sds origin, const char *peer) {
    if (!server.active_replica || !server.multi_master || !mm_lsdb_stable || peer == NULL || origin == NULL) return 1;
    char needle[CONFIG_RUN_ID_SIZE + 2];
    snprintf(needle, sizeof(needle), "%.*s,", CONFIG_RUN_ID_SIZE, peer);
    if (mm_lsdb_member_ids == NULL || strstr(mm_lsdb_member_ids, needle) == NULL) return 1;
    dictEntry *de = dictFind(mm_lsdb_targets, origin);
    if (de == NULL) {
        de = dictAddRaw(mm_lsdb_targets, sdsdup(origin), NULL);
        dictSetVal(mm_lsdb_targets, de, mmLinkStateComputeTargets(origin));
    }
    sds targets = dictGetVal(de);
    return strstr(targets, needle) != NULL;
}

sds replicationMMLinkStateInfo(sds info) {
    return sdscatprintf(info, "mm_lsdb_digest:%016llx\r\nmm_lsdb_members:%d\r\nmm_lsdb_stable:%d\r\nmm_lsdb_records:%lu\r\n",
                        (unsigned long long)mm_lsdb_digest, mm_lsdb_members, mm_lsdb_stable,
                        mm_lsdb ? dictSize(mm_lsdb) : 0UL);
}

static void mmLinkStateReset(void) {
    if (mm_lsdb == NULL) return;
    dictEmpty(mm_lsdb, NULL);
    dictEmpty(mm_lsdb_targets, NULL);
    mm_lsdb_stable = 0;
    mm_lsdb_members = 0;
    mm_lsdb_digest = 0;
    mm_lsdb_changes++;
    if (mm_lsdb_member_ids) sdsclear(mm_lsdb_member_ids);
}

/* Cover clocks (007 D8). The cover of an origin is the clock up to which the data of this node has all frames of the
 * origin. A link carries cover claims of its sender: "each frame of X with a clock in (run_from, cover] that is in my data
 * went on this link before this claim". The receiver takes a claim if its own cover of X is at least run_from. In the
 * stream of its primary it also takes it if it synced from the same stream run (token) and run_from did not change after
 * the sync: then its data has all frames of X of the primary.
 * The run_from of an origin is at least the highest clock of its frames that went into the data of the sender another
 * way: before the run (a forward link), with a loaded RDB, or while no-forward was on. The max_clock of an origin is
 * the highest clock of its frames in the data (processed or loaded), so it is the start of a new run. */
static struct {
    char token[CONFIG_RUN_ID_SIZE + 24];
    char primary_token[CONFIG_RUN_ID_SIZE + 24];
    uint64_t own_run_from;
    uint64_t floor;
    int stream_broken;
    unsigned long long accepted;
    unsigned long long ignored;
    unsigned long long stream_claims;
    unsigned long long forward_claims;
    uint64_t safe;
    sds last_stream_claim;
} mm_cover;

static int mmCoverCanClaim(void) {
    return server.active_replica && server.multi_master && !server.mm_restart_repair && !server.cluster_enabled;
}

static uint64_t mmCoverOwn(void) {
    return server.mm_restart_repair ? 0 : server.mvcc_clock;
}

static uint64_t mmCoverFloor(void) {
    return mm_cover.floor;
}

static void mmCoverEnsureToken(void) {
    if (mm_cover.token[0] == '\0')
        snprintf(mm_cover.token, sizeof(mm_cover.token), "%.*s-%lld", CONFIG_RUN_ID_SIZE, server.mm_origin_id, ustime());
}

/* Frames of origin with a clock up to clock went into the data of this node without the stream or the forward links. */
static void mmCoverRaise(sds origin, mmOriginProgress *p, uint64_t clock) {
    if (clock > p->stream_run_from) p->stream_run_from = clock;
    if (server.upstream_runtime == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        dictEntry *de = runtime && runtime->mm_cover_runs ? dictFind(runtime->mm_cover_runs, origin) : NULL;
        if (de && dictGetUnsignedIntegerVal(de) < clock) dictSetUnsignedIntegerVal(de, clock);
    }
}

/* Frames of each origin up to its highest clock (or floor) went into the data of this node another way. */
static void mmCoverRaiseAll(uint64_t floor) {
    if (floor > mm_cover.own_run_from) mm_cover.own_run_from = floor;
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        mmCoverRaise(dictGetKey(de), p, p->max_clock > floor ? p->max_clock : floor);
    }
    dictReleaseIterator(di);
}

/* An entry of the progress goes away (a removed node, or no frame for the max age). A new entry of the origin starts
 * at its clocks, because its frames are maybe in the data. */
static void mmCoverForget(mmOriginProgress *p) {
    uint64_t clock = p->max_clock > p->stream_run_from ? p->max_clock : p->stream_run_from;
    if (clock > mm_cover.floor) mm_cover.floor = clock;
}

static void mmCoverForgetOrigin(sds origin) {
    mmOriginProgress *p = mmOriginProgressLookup(origin, 0);
    if (p) mmCoverForget(p);
}

/* This node processed a frame of origin with clock ts (applied or stale, not a copy). */
static void mmCoverNoteFrame(sds origin, uint64_t ts) {
    if (!strcasecmp(origin, server.mm_origin_id)) return;
    mmOriginProgress *p = mmOriginProgressLookup(origin, 1);
    p->max_clock_prev = p->max_clock;
    if (ts > p->max_clock) p->max_clock = ts;
}

/* The frame of origin that this node processed last went on the link of runtime (sent), or not. A frame that does not go
 * on the link ends the run of the origin on it. */
static void mmCoverForwardNote(valkeyUpstreamRuntime *runtime, sds origin, int sent) {
    if (!server.active_replica || !server.multi_master || !strcasecmp(origin, server.mm_origin_id)) return;
    if (!sent) {
        if (runtime->mm_cover_runs) dictDelete(runtime->mm_cover_runs, origin);
        return;
    }
    if (runtime->mm_cover_runs == NULL) runtime->mm_cover_runs = dictCreate(&mmCoverRunDictType);
    if (dictFind(runtime->mm_cover_runs, origin) != NULL) return;
    mmOriginProgress *p = mmOriginProgressLookup(origin, 1);
    dictEntry *de = dictAddRaw(runtime->mm_cover_runs, sdsdup(origin), NULL);
    if (de) dictSetUnsignedIntegerVal(de, p->max_clock_prev > mm_cover.floor ? p->max_clock_prev : mm_cover.floor);
}

/* The frame of origin that this node processed last is relayed now (forwarded: it went to the upstreams by
 * fanoutRReplayFrameToUpstreams()). A frame that no upstream got ends all runs of the origin. With no-forward the frame
 * is not in the stream. */
static void mmCoverRelayDone(sds origin, int forwarded) {
    if (!server.active_replica || !server.multi_master) return;
    if (server.multi_master_no_forward) mm_cover.stream_broken = 1;
    if (forwarded || server.upstream_runtime == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime && runtime->mm_cover_runs) dictDelete(runtime->mm_cover_runs, origin);
    }
}

static sds mmCoverClaimAdd(sds entries, const char *origin, uint64_t from, uint64_t cover) {
    if (cover <= from) return entries;
    return sdscatprintf(entries, "%s%.*s:%llu:%llu", sdslen(entries) ? "," : "", CONFIG_RUN_ID_SIZE, origin,
                        (unsigned long long)from, (unsigned long long)cover);
}

/* The claim for the forward link of runtime: "-|<origin>:<run-from>:<cover>,...". NULL if there is nothing to claim. */
static sds mmCoverForwardClaim(valkeyUpstreamRuntime *runtime) {
    if (runtime->mm_cover_runs == NULL || dictSize(runtime->mm_cover_runs) == 0) return NULL;
    sds entries = sdsempty();
    dictIterator *di = dictGetIterator(runtime->mm_cover_runs);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = mmOriginProgressLookup(dictGetKey(de), 0);
        if (p) entries = mmCoverClaimAdd(entries, dictGetKey(de), dictGetUnsignedIntegerVal(de), p->cover);
    }
    dictReleaseIterator(di);
    if (sdslen(entries) == 0) {
        sdsfree(entries);
        return NULL;
    }
    sds claim = sdscatsds(sdsnew("-|"), entries);
    sdsfree(entries);
    return claim;
}

/* The claim for the replication stream of this node: "<token>|<origin>:<run-from>:<cover>,...", this node included.
 * NULL if there is nothing to claim. */
static sds mmCoverStreamClaim(void) {
    sds entries = mmCoverClaimAdd(sdsempty(), server.mm_origin_id, mm_cover.own_run_from, mmCoverOwn());
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        if (strcasecmp(dictGetKey(de), server.mm_origin_id)) entries = mmCoverClaimAdd(entries, dictGetKey(de), p->stream_run_from, p->cover);
    }
    dictReleaseIterator(di);
    if (sdslen(entries) == 0) {
        sdsfree(entries);
        return NULL;
    }
    sds claim = sdscatprintf(sdsempty(), "%s|", mm_cover.token);
    claim = sdscatsds(claim, entries);
    sdsfree(entries);
    return claim;
}

/* Put the stream claim into the replication stream (REPLCONF mm-cover), if it changed. The replicas process it after
 * all frames that this node put into the stream before it. Not during a pause of the replication (a failover, a
 * shutdown that waits for the replicas): the replication offset must not change. */
static void mmCoverSendStreamClaim(void) {
    if (!mmCoverCanClaim() || server.multi_master_no_forward || listLength(server.replicas) == 0) return;
    if (isPausedActions(PAUSE_ACTION_REPLICA)) return;
    mmCoverEnsureToken();
    if (mm_cover.stream_broken) {
        mmCoverRaiseAll(0);
        mm_cover.stream_broken = 0;
    }
    sds claim = mmCoverStreamClaim();
    if (claim == NULL) return;
    if (mm_cover.last_stream_claim && !strcmp(claim, mm_cover.last_stream_claim)) {
        sdsfree(claim);
        return;
    }
    robj *argv[3];
    argv[0] = createStringObject("REPLCONF", 8);
    argv[1] = createStringObject("mm-cover", 8);
    argv[2] = createStringObject(claim, sdslen(claim));
    replicationFeedReplicasMMLocal(-1, argv, 3);
    for (int i = 0; i < 3; i++) decrRefCount(argv[i]);
    sdsfree(mm_cover.last_stream_claim);
    mm_cover.last_stream_claim = claim;
    mm_cover.stream_claims++;
}

/* REPLCONF mm-cover "<token>|<origin>:<run-from>:<cover>,...", a claim of the sender of the link (from_stream: the
 * primary, in its replication stream). Return C_ERR if the value is not valid. */
static int mmCoverClaimReceive(sds value, int from_stream) {
    char *bar = strchr(value, '|');
    if (bar == NULL || bar == value || (size_t)(bar - value) >= sizeof(mm_cover.token)) return C_ERR;
    size_t token_len = bar - value;
    int token_ok = from_stream && mm_cover.primary_token[0] != '\0' && strlen(mm_cover.primary_token) == token_len &&
                   !strncmp(value, mm_cover.primary_token, token_len);
    const char *entries = bar + 1;
    if (!strcmp(entries, "-")) return C_OK;
    int count = 0, ret = C_OK;
    sds *parts = sdssplitlen(entries, strlen(entries), ",", 1, &count);
    for (int i = 0; parts && i < count; i++) {
        sds e = parts[i];
        if (sdslen(e) < CONFIG_RUN_ID_SIZE + 4 || e[CONFIG_RUN_ID_SIZE] != ':' || !mmLinkIdIsValid(e, CONFIG_RUN_ID_SIZE) ||
            !isdigit((unsigned char)e[CONFIG_RUN_ID_SIZE + 1])) {
            ret = C_ERR;
            break;
        }
        char *end;
        errno = 0;
        unsigned long long from = strtoull(e + CONFIG_RUN_ID_SIZE + 1, &end, 10);
        if (*end != ':' || !isdigit((unsigned char)end[1])) {
            ret = C_ERR;
            break;
        }
        unsigned long long cover = strtoull(end + 1, &end, 10);
        if (*end != '\0' || errno != 0) {
            ret = C_ERR;
            break;
        }
        sds origin = sdsnewlen(e, CONFIG_RUN_ID_SIZE);
        if (strcasecmp(origin, server.mm_origin_id)) {
            mmOriginProgress *p = mmOriginProgressLookup(origin, 1);
            if ((token_ok && from <= p->primary_run_from) || p->cover >= from) {
                if (cover > p->cover) {
                    p->cover = cover;
                    p->updated = server.unixtime;
                }
                mm_cover.accepted++;
            } else {
                mm_cover.ignored++;
            }
        }
        sdsfree(origin);
    }
    if (parts) sdsfreesplitres(parts, count);
    return ret;
}

/* Lowest cover of this node over the members of the LSDB, this node included. 0 if it is not known. */
static uint64_t mmCoverOwnMin(void) {
    if (!mmCoverCanClaim() || mm_lsdb_member_ids == NULL || mm_lsdb_members == 0) return 0;
    uint64_t min = mmCoverOwn();
    const char *id = mm_lsdb_member_ids;
    while (strlen(id) >= CONFIG_RUN_ID_SIZE + 1) {
        if (strncasecmp(id, server.mm_origin_id, CONFIG_RUN_ID_SIZE)) {
            sds origin = sdsnewlen(id, CONFIG_RUN_ID_SIZE);
            mmOriginProgress *p = mmOriginProgressLookup(origin, 0);
            sdsfree(origin);
            if (p == NULL) return 0;
            if (p->cover < min) min = p->cover;
        }
        id += CONFIG_RUN_ID_SIZE + 1;
    }
    return min;
}

/* Clock up to which each node has all frames of each origin, also outside a closed mesh (GC by progress, 007 D8):
 * the lowest cover minimum of the members. 0 if:
 * - the LSDB is not stable, or a known node is not a member (it is down: it can bring old data back)
 * - an upstream does not send link state or cover claims (an older version)
 * - an origin with progress is not a member, or has a gap
 * - the LSDB has no other member: a node that starts alone does not know the mesh that it joins later, and a GC floor
 *   above the data of the peers keeps the local value in a merge (mvccMergeFloorCmp()) */
static uint64_t mmCoverSafeClock(void) {
    if (!mmCoverCanClaim() || mm_lsdb == NULL || !mm_lsdb_stable || mm_lsdb_member_ids == NULL) return 0;
    if (mm_lsdb_members < 2) return 0;
    if (dictSize(mm_lsdb) != (unsigned long)mm_lsdb_members) return 0;
    if (server.upstream_runtime) {
        listIter li;
        listNode *ln;
        listRewind(server.upstream_runtime, &li);
        while ((ln = listNext(&li)) != NULL) {
            valkeyUpstreamRuntime *runtime = listNodeValue(ln);
            if (runtime && (runtime->mm_links_unsupported || runtime->mm_cover_unsupported)) return 0;
        }
    }
    int ok = 1;
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while (ok && (de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        char needle[CONFIG_RUN_ID_SIZE + 2];
        snprintf(needle, sizeof(needle), "%.*s,", CONFIG_RUN_ID_SIZE, (char *)dictGetKey(de));
        if (p->gap || strstr(mm_lsdb_member_ids, needle) == NULL) ok = 0;
    }
    dictReleaseIterator(di);
    if (!ok) return 0;
    uint64_t safe = mmCoverOwnMin();
    di = dictGetIterator(mm_lsdb);
    while (safe && (de = dictNext(di)) != NULL) {
        mmLinkRecord *r = dictGetVal(de);
        if (!strcasecmp(dictGetKey(de), server.mm_origin_id)) continue;
        if (r->cover < safe) safe = r->cover;
    }
    dictReleaseIterator(di);
    return safe;
}

/* The mm-cover AUX value: "<token>|<primary-token>|<entries>" ("-" for an empty part). Entries, this node included:
 * "<origin>:<cover>:<max-clock>:<stream-run-from>:<primary-run-from>" joined with ",". */
sds replicationMMCoverAux(void) {
    mmCoverEnsureToken();
    sds out = sdscatprintf(sdsempty(), "%s|%s|%.*s:%llu:%llu:%llu:0", mm_cover.token,
                           mm_cover.primary_token[0] ? mm_cover.primary_token : "-", CONFIG_RUN_ID_SIZE, server.mm_origin_id,
                           (unsigned long long)mmCoverOwn(), (unsigned long long)server.mvcc_clock,
                           (unsigned long long)mm_cover.own_run_from);
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        if (!strcasecmp(dictGetKey(de), server.mm_origin_id)) continue;
        out = sdscatprintf(out, ",%.*s:%llu:%llu:%llu:%llu", CONFIG_RUN_ID_SIZE, (char *)dictGetKey(de), (unsigned long long)p->cover,
                           (unsigned long long)p->max_clock, (unsigned long long)p->stream_run_from,
                           (unsigned long long)p->primary_run_from);
    }
    dictReleaseIterator(di);
    return out;
}

/* Parse one AUX entry into its 4 values. Return 0 if it is not valid. */
static int mmCoverAuxEntry(sds e, unsigned long long v[4]) {
    if (sdslen(e) < CONFIG_RUN_ID_SIZE + 2 || e[CONFIG_RUN_ID_SIZE] != ':' || !mmLinkIdIsValid(e, CONFIG_RUN_ID_SIZE)) return 0;
    const char *ptr = e + CONFIG_RUN_ID_SIZE + 1;
    for (int k = 0; k < 4; k++) {
        if (!isdigit((unsigned char)*ptr)) return 0;
        char *end;
        errno = 0;
        v[k] = strtoull(ptr, &end, 10);
        if (errno != 0 || *end != (k == 3 ? '\0' : ':')) return 0;
        ptr = end + 1;
    }
    return 1;
}

/* Take the covers of a loaded RDB (only with multi-master):
 * - from_primary: a full sync from the primary (a merge, so each origin keeps the higher cover). The frames of the RDB
 *   did not go into the stream and on the forward links of this node: their clocks raise the runs. The run of the
 *   primary at the sync (token and run_from of each origin) is kept for the stream claims of the primary.
 * - else: the RDB of this node at startup (replace). The values of the RDB come back, and the stream run continues.
 * An RDB of a multi-master node without mm-cover (an older version) raises all runs to its clock. */
void replicationMMCoverLoad(const rdbSaveInfo *rsi, int from_primary, int replace) {
    if (rsi == NULL || server.mm_origin_progress == NULL || !server.active_replica || !server.multi_master) return;
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        if (replace) p->cover = 0;
        if (from_primary) p->primary_run_from = 0;
    }
    dictReleaseIterator(di);
    if (from_primary) mm_cover.primary_token[0] = '\0';
    int nparts = 0;
    sds *parts = rsi->mm_cover_aux ? sdssplitlen(rsi->mm_cover_aux, sdslen(rsi->mm_cover_aux), "|", 1, &nparts) : NULL;
    if (parts == NULL || nparts != 3) {
        if (rsi->mm_origin_id[0] != '\0') {
            uint64_t floor = rsi->mvcc_clock > server.mvcc_clock ? rsi->mvcc_clock : server.mvcc_clock;
            if (floor > mm_cover.floor) mm_cover.floor = floor;
            mmCoverRaiseAll(floor);
        }
        if (parts) sdsfreesplitres(parts, nparts);
        return;
    }
    sds token = from_primary ? parts[0] : parts[1];
    if (strcmp(token, "-") && sdslen(token) < sizeof(mm_cover.primary_token)) memcpy(mm_cover.primary_token, token, sdslen(token) + 1);
    if (!from_primary && strcmp(parts[0], "-") && sdslen(parts[0]) < sizeof(mm_cover.token))
        memcpy(mm_cover.token, parts[0], sdslen(parts[0]) + 1);
    int count = 0;
    sds *entries = sdssplitlen(parts[2], sdslen(parts[2]), ",", 1, &count);
    for (int i = 0; entries && i < count; i++) {
        unsigned long long v[4];
        if (!mmCoverAuxEntry(entries[i], v)) continue;
        sds origin = sdsnewlen(entries[i], CONFIG_RUN_ID_SIZE);
        if (!strcasecmp(origin, server.mm_origin_id)) {
            if (!from_primary) mm_cover.own_run_from = v[2];
        } else {
            mmOriginProgress *p = mmOriginProgressLookup(origin, 1);
            if (replace || v[0] > p->cover) p->cover = v[0];
            if (v[1] > p->max_clock) p->max_clock = v[1];
            if (from_primary) {
                p->primary_run_from = v[2];
                mmCoverRaise(origin, p, v[1]);
            } else {
                p->stream_run_from = v[2];
                p->primary_run_from = v[3];
            }
        }
        sdsfree(origin);
    }
    if (entries) sdsfreesplitres(entries, count);
    sdsfreesplitres(parts, nparts);
}

sds replicationMMCoverInfo(sds info) {
    return sdscatprintf(info,
                        "mm_cover_safe_clock:%llu\r\nmm_cover_min:%llu\r\nmm_cover_claims_accepted:%llu\r\nmm_cover_claims_ignored:%llu\r\n"
                        "mm_cover_stream_claims:%llu\r\nmm_cover_forward_claims:%llu\r\nmm_cover_token:%s\r\nmm_cover_primary_token:%s\r\n",
                        (unsigned long long)mm_cover.safe, (unsigned long long)mmCoverOwnMin(), mm_cover.accepted, mm_cover.ignored,
                        mm_cover.stream_claims, mm_cover.forward_claims, mm_cover.token[0] ? mm_cover.token : "-",
                        mm_cover.primary_token[0] ? mm_cover.primary_token : "-");
}

static int upstreamRuntimeHasUnsentFrames(valkeyUpstreamRuntime *runtime) {
    if (runtime->replay_pending_frames == NULL || listLength(runtime->replay_pending_frames) == 0) return 0;
    rreplayPendingFrame *last = listNodeValue(listLast(runtime->replay_pending_frames));
    return last && !last->sent_once;
}

static time_t mm_clock_skew_warned = 0;

static int mmCompareLongLong(const void *a, const void *b) {
    long long x = *(const long long *)a, y = *(const long long *)b;
    return x < y ? -1 : x > y;
}

/* The clock skew check (Q-19), one time each second. The skew of this node is its wall clock minus the median of the
 * wall clocks of this node and of its peers with a sample (replicationMMWallclockOf()). A sample can be wrong by up to
 * half of its round trip time: a request or a reply that waits (a frame queue, a node that is busy or loads its data)
 * moves it. Thus each offset is moved to 0 by half of its round trip time, and the skew is only the part that the
 * samples prove. The median makes one bad clock visible on the node that has it. With one peer, the median is the middle of the two clocks, so both nodes have half
 * the difference. A skew of more than 1 second is logged when it starts, then each minute. With mm-max-clock-skew set, a node with a larger skew refuses
 * its local writes (replicationMMClockSkewRefusal()). It always accepts the frames of its peers: a refusal of a frame
 * makes the nodes diverge. */
static void mmClockSkewCron(void) {
    int count = 1;
    long long *offsets = zmalloc(sizeof(long long) * (listLength(server.upstream_runtime) + 1));
    offsets[0] = 0;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        long long offset, rtt;
        if (runtime && upstreamRuntimeLinkIsUp(runtime) && replicationMMWallclockOf(runtime, &offset, &rtt)) {
            long long bound = rtt / 2;
            offsets[count++] = offset > bound ? offset - bound : (offset < -bound ? offset + bound : 0);
        }
    }
    qsort(offsets, count, sizeof(long long), mmCompareLongLong);
    long long median = count % 2 ? offsets[count / 2] : (offsets[count / 2 - 1] + offsets[count / 2]) / 2;
    zfree(offsets);
    long long skew = -median;
    server.mm_clock_skew_us = skew;
    server.mm_clock_skew_peers = count - 1;
    long long abs_skew = skew < 0 ? -skew : skew;
    int refuse = server.mm_max_clock_skew > 0 && count > 1 && abs_skew > (long long)server.mm_max_clock_skew * 1000;
    if (refuse && !server.mm_clock_skew_refusing) {
        serverLog(LL_WARNING, "The clock of this node is %lld ms %s the median clock of this node and its %d peers (mm-max-clock-skew %d ms). Local writes are refused until the clock is correct (NTP).",
                  abs_skew / 1000, skew > 0 ? "ahead of" : "behind", count - 1, server.mm_max_clock_skew);
    } else if (!refuse && server.mm_clock_skew_refusing) {
        serverLog(LL_WARNING, "The clock of this node is %lld ms %s the median clock of this node and its %d peers. Local writes are accepted again.",
                  abs_skew / 1000, skew > 0 ? "ahead of" : "behind", count - 1);
    } else if (!refuse && abs_skew > MVCC_CLOCK_AHEAD_WARN_US) {
        if (!mm_clock_skew_warned || server.unixtime - mm_clock_skew_warned >= 60) {
            mm_clock_skew_warned = server.unixtime;
            serverLog(LL_WARNING, "The clock of this node is %lld ms %s the median clock of this node and its %d peers. LWW gives wrong results for concurrent writes: check the clocks (NTP).",
                      abs_skew / 1000, skew > 0 ? "ahead of" : "behind", count - 1);
        }
    }
    if (abs_skew <= MVCC_CLOCK_AHEAD_WARN_US) mm_clock_skew_warned = 0;
    server.mm_clock_skew_refusing = refuse;
}

/* The error of a local write that the clock skew check refuses, or NULL if the node accepts local writes. */
sds replicationMMClockSkewRefusal(void) {
    if (!server.active_replica || !server.multi_master || server.mm_max_clock_skew == 0 || !server.mm_clock_skew_refusing) return NULL;
    server.mm_clock_skew_refused_writes++;
    long long skew = server.mm_clock_skew_us;
    return sdscatprintf(sdsempty(),
                        "-MMCLOCKSKEW The clock of this node is %lld ms %s the median clock of its peers (mm-max-clock-skew %d ms). Writes are refused until the clock is correct.",
                        (skew < 0 ? -skew : skew) / 1000, skew > 0 ? "ahead of" : "behind", server.mm_max_clock_skew);
}

/* Send the clock of this node on each forward link (REPLCONF mm-clock), one time each second. In cluster mode there is
 * no relay, so no link state (mm-links) and no relay cover (mm-cover), and the clock is mmClusterHeartbeatClock(): a frame
 * that waits on another link can move to any peer node. A link that waits for its removal (mm-unlink) gets nothing.
 * Only when all frames for the upstream were sent: the upstream processes them before the heartbeat on the same link.
 * Not after a gap (frames dropped by the queue cap), because then the upstream did not get all frames up to the clock. */
static void upstreamRuntimeSendClockHeartbeats(void) {
    if (!server.active_replica || !server.multi_master || server.upstream_runtime == NULL) {
        server.mm_clock_skew_refusing = 0;
        return;
    }
    mmClockSkewCron();
    if (server.cluster_enabled) mmClusterSendWaiting(1);
    char value[96];
    int value_len = -1;
    char digest[64];
    int digest_len = -1;
    unsigned char own[CLUSTER_SLOTS / 8];
    int own_known = 0;
    sds links_full = NULL;
    sds links_short = NULL;
    mmLinkStateRefreshOwn();

    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime == NULL || runtime->mm_clock_unsupported || !upstreamRuntimeLinkIsUp(runtime)) continue;
        if (runtime->replay_fullsync_required || runtime->replay_dropped_inflight > 0 || runtime->mm_unlink_sent) continue;
        if (upstreamRuntimeHasUnsentFrames(runtime)) continue;
        if (value_len < 0) {
            uint64_t hb_clock = server.cluster_enabled ? mmClusterHeartbeatClock() : mvccNextLocalClock();
            value_len = snprintf(value, sizeof(value), "%llu:%llu:%llx:%d", (unsigned long long)hb_clock,
                                 (unsigned long long)mmOriginProgressLocalMin(), (unsigned long long)mmOriginProgressMembers(),
                                 mmOriginProgressLocalClosed());
        }
        const char *argv[] = {"REPLCONF", "mm-clock", value};
        size_t lens[] = {8, 8, (size_t)value_len};
        queueUpstreamForwardCommand(runtime->link_client, 3, argv, lens);
        runtime->mm_clock_sent++;
        if (!runtime->mm_wallclock_unsupported) {
            char wall[32];
            int wall_len = snprintf(wall, sizeof(wall), "%lld", ustime());
            const char *wargv[] = {"REPLCONF", "mm-wallclock", wall};
            size_t wlens[] = {8, 12, (size_t)wall_len};
            queueUpstreamForwardCommand(runtime->link_client, 3, wargv, wlens);
        }
        sds claim = !runtime->mm_cover_unsupported && mmCoverCanClaim() ? mmCoverForwardClaim(runtime) : NULL;
        if (claim) {
            const char *cargv[] = {"REPLCONF", "mm-cover", claim};
            size_t clens[] = {8, 8, sdslen(claim)};
            queueUpstreamForwardCommand(runtime->link_client, 3, cargv, clens);
            mm_cover.forward_claims++;
            sdsfree(claim);
        }
        if (runtime->mm_digest_unsupported) continue;
        if (server.cluster_enabled) {
            if (!own_known) {
                mmClusterOwnSlots(own);
                own_known = 1;
            }
            uint64_t progress, sdigest;
            char cvalue[96];
            int cvalue_len;
            if (mmClusterLinkCheck(runtime, own, &progress, &sdigest))
                cvalue_len = snprintf(cvalue, sizeof(cvalue), "c:%016llx:%016llx:%llu:%d", (unsigned long long)progress,
                                      (unsigned long long)sdigest, (unsigned long long)server.mvcc_gc_progress_clock,
                                      mmDigestFlags());
            else
                cvalue_len = snprintf(cvalue, sizeof(cvalue), "c:-:-:%llu:%d", (unsigned long long)server.mvcc_gc_progress_clock,
                                      mmDigestFlags());
            const char *cargv[] = {"REPLCONF", "mm-digest", cvalue};
            size_t clens[] = {8, 9, (size_t)cvalue_len};
            queueUpstreamForwardCommand(runtime->link_client, 3, cargv, clens);
            continue;
        }
        if (digest_len < 0) {
            digest_len = snprintf(digest, sizeof(digest), "%016llx:%016llx:%d", (unsigned long long)mmAppliedDigest(),
                                  (unsigned long long)mmNodeDigest(), mmDigestFlags());
        }
        const char *dargv[] = {"REPLCONF", "mm-digest", digest};
        size_t dlens[] = {8, 9, (size_t)digest_len};
        queueUpstreamForwardCommand(runtime->link_client, 3, dargv, dlens);
        if (runtime->mm_links_unsupported || server.cluster_enabled) continue;
        int full = runtime->mm_links_sent_changes != mm_lsdb_changes || !runtime->mm_links_peer_known ||
                   runtime->mm_links_peer_digest != mm_lsdb_digest;
        if (full && links_full == NULL) {
            sds records = mmLinkStateEncode();
            links_full = sdscatprintf(sdsempty(), "%016llx:%s", (unsigned long long)mm_lsdb_digest, records);
            sdsfree(records);
        }
        if (!full && links_short == NULL) links_short = sdscatprintf(sdsempty(), "%016llx:-", (unsigned long long)mm_lsdb_digest);
        sds lvalue = full ? links_full : links_short;
        const char *largv[] = {"REPLCONF", "mm-links", lvalue};
        size_t llens[] = {8, 8, sdslen(lvalue)};
        queueUpstreamForwardCommand(runtime->link_client, 3, largv, llens);
        if (full) runtime->mm_links_sent_changes = mm_lsdb_changes;
    }
    sdsfree(links_full);
    sdsfree(links_short);
}

/* Remove the progress of an origin that sent nothing for mvcc-tombstone-max-age seconds (a removed node). */
static void mmOriginProgressCron(void) {
    mmLinkStatePrune();
    if (server.mvcc_tombstone_max_age <= 0) return;
    dictIterator *di = dictGetSafeIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        if (server.unixtime - p->updated > server.mvcc_tombstone_max_age) {
            mmCoverForget(p);
            dictDelete(server.mm_origin_progress, dictGetKey(de));
        }
    }
    dictReleaseIterator(di);
}

typedef struct mmRepairRequest {
    sds host;
    int port;
    sds origin; /* NULL for a merge that this node needs after a restart (mm_restart_repair). */
    time_t since;
    time_t last_switch;
    int full;  /* 1 if a full sync is necessary also when the peer is already the primary (repair of a divergence). */
    int again; /* Cluster mode: a new request came while a merge session from the peer ran, so one more merge is necessary. */
} mmRepairRequest;

static list *mm_repair_queue = NULL;

static void mmRepairRequestFree(void *ptr) {
    mmRepairRequest *r = ptr;
    sdsfree(r->host);
    sdsfree(r->origin);
    zfree(r);
}

static void mmRepairQueueAdd(const char *host, int port, sds origin, int full) {
    if (mm_repair_queue == NULL) {
        mm_repair_queue = listCreate();
        listSetFreeMethod(mm_repair_queue, mmRepairRequestFree);
    }
    listIter li;
    listNode *ln;
    listRewind(mm_repair_queue, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmRepairRequest *r = listNodeValue(ln);
        if (r->port == port && !strcasecmp(r->host, host)) {
            if (r->origin == NULL && origin != NULL) r->origin = sdsdup(origin);
            if (mmMergeSessionRunsFor(host, port)) r->again = 1;
            if (full && !r->full) {
                r->full = 1;
                r->last_switch = 0;
            }
            return;
        }
    }
    mmRepairRequest *r = zcalloc(sizeof(*r));
    r->host = sdsnew(host);
    r->port = port;
    r->origin = origin ? sdsdup(origin) : NULL;
    r->since = server.unixtime;
    r->full = full;
    listAddNodeTail(mm_repair_queue, r);
}

static int mmRepairQueueHasLocal(void) {
    if (mm_repair_queue == NULL) return 0;
    listIter li;
    listNode *ln;
    listRewind(mm_repair_queue, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmRepairRequest *r = listNodeValue(ln);
        if (r->origin == NULL) return 1;
    }
    return 0;
}

/* Multi-master: at startup, the replay queues of the last process are complete only if the RDB is its last save before
 * a shutdown. After a crash, SHUTDOWN NOSAVE, an AOF load or a lost RDB, frames that waited for an ACK are lost:
 * a peer can have a write that another peer and this node do not have. Repair it with merges, one at a time:
 * - step 1: this node merges from each upstream
 * - step 2: each upstream merges from this node (repair request of T-23), so all nodes get the union
 * Until the end, this node reports that it is not closed: no GC by progress and no relay skip in the mesh. */
void replicationMMStartupRepair(void) {
    if (server.cluster_enabled) {
        mmClusterStartupRepair();
        return;
    }
    if (!server.active_replica || !server.multi_master || server.upstreams == NULL || listLength(server.upstreams) == 0) return;
    if (server.mm_loaded_shutdown_save) return;
    listIter li;
    listNode *ln;
    listRewind(server.upstreams, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstream *u = listNodeValue(ln);
        if (u == NULL || u->host == NULL || upstreamEndpointIsSelf(u->host, u->port)) continue;
        mmRepairQueueAdd(u->host, u->port, NULL, 0);
    }
    if (!mmRepairQueueHasLocal()) return;
    server.mm_restart_repair = 1;
    serverLog(LL_WARNING, "Multi-master: the data was not loaded from the last save before a shutdown, so queued frames can be lost. "
                          "Repair: a merge from each upstream, then each upstream merges from this node.");
}

/* Step 2 of the restart repair: ask each upstream to merge from this node. Each request stays until the upstream is an online replica of this node. */
static void mmRestartRepairRequestPeers(void) {
    server.mm_restart_repair = 2;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime->host == NULL) continue;
        runtime->repair_pending = 1;
        runtime->repair_requested_at = server.unixtime;
        upstreamRuntimeRequestPeerFullResync(runtime);
    }
    serverLog(LL_NOTICE, "Multi-master restart repair: the merges from all upstreams completed. The upstreams now merge from this node.");
}

static void mmRestartRepairCron(void) {
    if (server.mm_restart_repair == 1 && !mmRepairQueueHasLocal()) mmRestartRepairRequestPeers();
    if (server.mm_restart_repair != 2) return;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime->repair_pending) return;
    }
    server.mm_restart_repair = 0;
    serverLog(LL_NOTICE, "Multi-master restart repair completed: all upstreams merged from this node.");
}

/* Queue a sync from a peer that asks for it:
 * - it lost frames for this node (its queue overflowed): REPLICAOF on its forward link
 * - it has a divergence with this node (full): a +MMREPAIR reply to REPLCONF mm-digest, or this node found it
 * Mark a gap in the progress of its origin: it stops GC by progress in the mesh until the sync completes. */
static void mmRepairRequestAdd(const char *host, int port, sds origin, int full) {
    mmOriginProgress *p = mmOriginProgressLookup(origin, 1);
    p->direct = 1;
    p->gap = 1;
    p->updated = server.unixtime;
    mmRepairQueueAdd(host, port, origin, full);
    serverLog(LL_WARNING, "Peer %s:%d (origin %s) %s. A sync from it is queued.", host, port, origin,
              full ? "has a divergence with this node" : "lost frames for this node");
}

static void mmClusterRepairCron(void);

static void mmDivergenceRepairRequest(valkeyUpstreamRuntime *runtime) {
    if (!server.active_replica || !server.multi_master || runtime->host == NULL || runtime->peer_origin_id == NULL) return;
    mmRepairRequestAdd(runtime->host, runtime->port, runtime->peer_origin_id, 1);
}

/* Do the queued repair syncs one at a time:
 * - make the peer the primary with a full sync (a merge), or wait while the sync runs
 * - when the link to it is up, the lost frames are in the local data: remove the gap.
 *   If the peer is already the primary, its stream (PSYNC or full sync) has all its frames, so no new sync is necessary.
 *   A divergence repair (full) always does a new full sync.
 * - a request that cannot complete in 60 seconds goes to the end of the queue, so other requests continue */
static void mmRepairCron(void) {
    if (!server.active_replica || !server.multi_master) {
        mmLinkStateReset();
        if (mm_repair_queue) listEmpty(mm_repair_queue);
        server.mm_restart_repair = 0;
        return;
    }
    if (server.cluster_enabled) {
        mmClusterRepairCron();
        return;
    }
    mmRestartRepairCron();
    if (mm_repair_queue == NULL || listLength(mm_repair_queue) == 0) return;
    listNode *ln = listFirst(mm_repair_queue);
    mmRepairRequest *r = listNodeValue(ln);
    if (findConfiguredUpstreamNode(r->host, r->port) == NULL) {
        mmOriginProgress *p = r->origin ? mmOriginProgressLookup(r->origin, 0) : NULL;
        if (p) p->gap = 0;
        serverLog(LL_NOTICE, "Repair sync from %s:%d removed: it is not an upstream now.", r->host, r->port);
        listDelNode(mm_repair_queue, ln);
        return;
    }
    int is_primary = server.primary_host && server.primary_port == r->port && !strcasecmp(server.primary_host, r->host);
    if (is_primary && server.repl_state == REPL_STATE_CONNECTED && (!r->full || r->last_switch != 0)) {
        mmOriginProgress *p = r->origin ? mmOriginProgressLookup(r->origin, 0) : NULL;
        if (p) p->gap = 0;
        serverLog(LL_NOTICE, "Sync from peer %s:%d (origin %s) completed: its lost frames are repaired.", r->host, r->port,
                  r->origin ? r->origin : "-");
        listDelNode(mm_repair_queue, ln);
        return;
    }
    if (server.unixtime - r->since > 60 && listLength(mm_repair_queue) > 1) {
        r->since = server.unixtime;
        listRotateHeadToTail(mm_repair_queue);
        return;
    }
    if (is_primary && (!r->full || r->last_switch != 0)) return;
    if (r->last_switch != 0 && server.unixtime - r->last_switch < 5) return;
    r->last_switch = server.unixtime;
    serverLog(LL_WARNING, "Changing the primary to peer %s:%d for a full sync with merge (repair of lost frames).", r->host, r->port);
    replicationSetPrimary(r->host, r->port, 1, true);
}

/* The origins with a confirmed divergence of the digest: this node found it (mmDigestCompare()), or an upstream that
 * compares the digest of this node found it (mmDigestUpstreamDiverged()). */
int replicationMMDivergedOrigins(void) {
    int diverged = 0;
    dictIterator *dit = dictGetIterator(server.mm_origin_progress);
    dictEntry *dde;
    while ((dde = dictNext(dit)) != NULL) {
        mmOriginProgress *p = dictGetVal(dde);
        if (p->digest_state == MM_DIGEST_DIVERGED) diverged++;
    }
    dictReleaseIterator(dit);
    if (server.upstream_runtime == NULL) return diverged;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (mmDigestUpstreamReportsDivergence(runtime)) diverged++;
    }
    return diverged;
}

/* The health of the multi-master mode for the top of INFO multimaster. status is the first that applies:
 * - disabled: active-replica is off (a plain replica of a multi-master node)
 * - loading: the node loads its data
 * - merging: a full sync with merge runs
 * - clock_skew: local writes are refused (mm-max-clock-skew)
 * - queue_full: local writes are refused (MMQUEUEFULL)
 * - diverged: the digest of an origin differs (mm_diverged_origins)
 * - no_peers: no peer is configured
 * - degraded: a peer link is not up
 * - syncing: a peer link needs a full sync or a repair of lost frames
 * - ok
 * ready: the node answers reads and writes now (not loading, merging, clock_skew or queue_full).
 * synced: ready, all peer links are up, no divergence and no sync or repair waits. */
void replicationMMHealth(mmHealth *h) {
    memset(h, 0, sizeof(*h));
    int repair = 0;
    if (server.upstream_runtime) {
        listIter li;
        listNode *ln;
        listRewind(server.upstream_runtime, &li);
        while ((ln = listNext(&li)) != NULL) {
            valkeyUpstreamRuntime *rt = listNodeValue(ln);
            if (rt == NULL) continue;
            if (rt->active_link && rt->repl_state == REPL_STATE_CONNECTED) h->peers_connected++;
            if (rt->replay_pending_frames) h->pending_frames += listLength(rt->replay_pending_frames);
            if (rt->replay_fullsync_required || rt->repair_pending) repair = 1;
        }
    }
    h->peers_configured = server.upstreams ? (int)listLength(server.upstreams) : 0;
    if (h->peers_configured == 0 && server.primary_host) {
        h->peers_configured = 1;
        h->peers_connected = server.repl_state == REPL_STATE_CONNECTED;
    }
    if (server.repl_state == REPL_STATE_TRANSFER) repair = 1;
    int diverged = replicationMMDivergedOrigins() > 0;
    int queue_full = replicationPrimaryReplayQueueIsFull();
    if (!server.active_replica)
        h->status = "disabled";
    else if (server.loading && server.mm_merging == 0)
        h->status = "loading";
    else if (server.mm_merging > 0)
        h->status = "merging";
    else if (server.mm_clock_skew_refusing)
        h->status = "clock_skew";
    else if (queue_full)
        h->status = "queue_full";
    else if (diverged)
        h->status = "diverged";
    else if (h->peers_configured == 0)
        h->status = "no_peers";
    else if (h->peers_connected < h->peers_configured)
        h->status = "degraded";
    else if (repair)
        h->status = "syncing";
    else
        h->status = "ok";
    h->ready = !server.loading && server.mm_merging == 0 && !server.mm_clock_skew_refusing && !queue_full;
    h->synced = h->ready && h->peers_configured > 0 && h->peers_connected >= h->peers_configured && !diverged && !repair;
}

sds replicationMMOriginProgressInfo(sds info) {
    info = sdscatprintf(info, "mm_origin_members:%llx\r\nmm_origin_closed:%d\r\nmm_mesh_closed:%d\r\nmm_repair_queue:%lu\r\nmm_restart_repair:%d\r\n",
                        (unsigned long long)mmOriginProgressMembers(), mmOriginProgressLocalClosed(), mmOriginProgressMeshIsClosed(),
                        mm_repair_queue ? listLength(mm_repair_queue) : 0, server.mm_restart_repair);
    int diverged = replicationMMDivergedOrigins();
    info = sdscatprintf(info,
                        "mm_digest:%016llx\r\nmm_applied_digest:%016llx\r\nmm_divergence_detected:%llu\r\nmm_divergence_repairs:%llu\r\nmm_diverged_origins:%d\r\nmm_merge_in_progress:%d\r\nmm_content_digest:%016llx\r\nmm_content_large_keys:%lu\r\nmm_content_full_writes:%llu\r\nmm_content_recomputes:%llu\r\n",
                        (unsigned long long)mmNodeDigest(), (unsigned long long)mmAppliedDigest(), server.mm_divergence_detected,
                        server.mm_divergence_repairs, diverged, server.mm_merging > 0, (unsigned long long)mmContentDigest(), mmContentLargeKeys(), mmContentFullWrites(), mmContentRecomputes());
    int n = 0;
    dictIterator *di = dictGetIterator(server.mm_origin_progress);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmOriginProgress *p = dictGetVal(de);
        info = sdscatprintf(info,
                            "mm_origin_%d:id=%s,direct=%d,heartbeat=%d,gap=%d,boot=%llu,replay_id=%llu,clock=%llu,cover=%llu,max_clock=%llu,peer_min=%llu,peer_members=%llx,peer_closed=%d,age=%lld,digest=%s,gc_cutoff=%llu,gc_busy=%d,waiting=%llu\r\n",
                            n++, (char *)dictGetKey(de), p->direct, p->heartbeat, p->gap, p->boot, p->replay_id, (unsigned long long)p->clock,
                            (unsigned long long)p->cover, (unsigned long long)p->max_clock,
                            (unsigned long long)p->peer_min, (unsigned long long)p->peer_members, p->peer_closed,
                            (long long)(server.unixtime - p->updated), mmDigestStateName(p->digest_state),
                            (unsigned long long)(p->peer_gc_known ? p->peer_gc_clock : 0), p->peer_gc_busy, p->peer_waiting);
    }
    dictReleaseIterator(di);
    return info;
}

/* The key of the clock tables: the database ID (8 bytes, big endian), then the key name. One allocation. */
static sds mvccComposeKey(int dbid, robj *keyobj) {
    uint64_t dbid_be = htonu64((uint64_t)(uint32_t)dbid);
    char llbuf[LONG_STR_SIZE];
    const char *name;
    size_t name_len;
    if (keyobj->encoding == OBJ_ENCODING_INT) {
        name_len = ll2string(llbuf, sizeof(llbuf), (long long)objectGetVal(keyobj));
        name = llbuf;
    } else {
        name = objectGetVal(keyobj);
        name_len = sdslen((sds)name);
    }
    sds key = sdsnewlen(NULL, sizeof(dbid_be) + name_len);
    memcpy(key, &dbid_be, sizeof(dbid_be));
    memcpy(key + sizeof(dbid_be), name, name_len);
    return key;
}

#define MVCC_LOOKUP_KEY_KEEP 4096

/* The key of the clock tables for one lookup, in a buffer that the next call uses again, so a lookup does not
 * allocate. The caller must not keep the result past its next call, and must store sdsdup() of it in a table, not
 * the result. A buffer that a long key made larger than MVCC_LOOKUP_KEY_KEEP bytes is released at the next call. */
static sds mvccLookupKey(int dbid, robj *keyobj) {
    static sds buf = NULL;
    uint64_t dbid_be = htonu64((uint64_t)(uint32_t)dbid);
    char llbuf[LONG_STR_SIZE];
    const char *name;
    size_t name_len;
    if (keyobj->encoding == OBJ_ENCODING_INT) {
        name_len = ll2string(llbuf, sizeof(llbuf), (long long)objectGetVal(keyobj));
        name = llbuf;
    } else {
        name = objectGetVal(keyobj);
        name_len = sdslen((sds)name);
    }
    size_t len = sizeof(dbid_be) + name_len;
    if (buf != NULL && sdsalloc(buf) > MVCC_LOOKUP_KEY_KEEP && len <= MVCC_LOOKUP_KEY_KEEP) {
        sdsfree(buf);
        buf = NULL;
    }
    if (buf == NULL) buf = sdsempty();
    sdsclear(buf);
    buf = sdsMakeRoomFor(buf, len);
    memcpy(buf, &dbid_be, sizeof(dbid_be));
    memcpy(buf + sizeof(dbid_be), name, name_len);
    sdssetlen(buf, len);
    buf[len] = '\0';
    return buf;
}

static uint64_t mvccDigestKeyHash(sds mvcc_key) {
    return siphash((const uint8_t *)mvcc_key, sdslen(mvcc_key), mm_digest_seed);
}

/* Hash of one key clock from its parts: (hash of the database and key, clock, tie-break). 0 if the clock is 0. */
static uint64_t mvccDigestOf(uint64_t key_hash, uint64_t clock, const char *tie_break) {
    if (clock == 0) return 0;
    uint64_t parts[3];
    parts[0] = htonu64(key_hash);
    parts[1] = htonu64(clock);
    parts[2] = htonu64(tie_break ? siphash((const uint8_t *)tie_break, strlen(tie_break), mm_digest_seed) : 0);
    return siphash((const uint8_t *)parts, sizeof(parts), mm_digest_seed);
}

/* Hash of one key clock: (database and key, clock, tie-break). 0 if the key has no clock. */
static uint64_t mvccDigestEntry(sds mvcc_key) {
    if (server.mvcc_key_clock == NULL) return 0;
    dictEntry *de = dictFind(server.mvcc_key_clock, mvcc_key);
    uint64_t *clockp = de ? dictGetVal(de) : NULL;
    if (clockp == NULL || *clockp == 0) return 0;
    de = server.mvcc_key_tie_break ? dictFind(server.mvcc_key_tie_break, mvcc_key) : NULL;
    const char *tie_break = de ? dictGetVal(de) : NULL;
    return mvccDigestOf(mvccDigestKeyHash(mvcc_key), *clockp, tie_break);
}

/* Cluster mode: the clock digest of each slot (008 C12), allocated at the first change. */
static uint64_t *mm_slot_digest = NULL;

/* Add or remove (XOR) the hash h of one key clock entry: in the digest of the node, and in cluster mode in the digest
 * of the slot of the key. */
static void mvccDigestToggle(sds mvcc_key, uint64_t h) {
    if (h == 0) return;
    server.mvcc_digest ^= h;
    if (!server.cluster_enabled) return;
    if (mm_slot_digest == NULL) mm_slot_digest = zcalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
    mm_slot_digest[mvccComposedKeySlot(mvcc_key)] ^= h;
}

/* Add or remove (XOR) the hash h of a list content term (mm_list.c) in the digest, as for a key clock entry. */
void replicationMMDigestToggle(sds mvcc_key, uint64_t h) {
    mvccDigestToggle(mvcc_key, h);
}

/* Compute the digest of all key clocks and list content terms again, after the load of an RDB. Each change of a key clock or tie-break
 * changes the digest in O(1) (mvccSetKeyClockAndTieBreak(), flush and GC). The loop reads the clock from the entry:
 * a lookup in the table that the loop iterates can do a rehash step, which an unsafe iterator does not allow.
 * In a merge the loop processes events (replicationMMMergeYield()): during them no client or peer frame changes the
 * clock table (LOADING, held peer links, no DEBUG MM-DIGEST-CHECK), and the safe iterator stops the rehash steps of
 * the table, as a lookup during the events can do a rehash step. */
static void mvccDigestRecompute(void) {
    server.mvcc_digest = 0;
    if (mm_slot_digest) memset(mm_slot_digest, 0, sizeof(uint64_t) * CLUSTER_SLOTS);
    mmListDigestRecompute();
    if (server.mvcc_key_clock == NULL) return;
    dictIterator *di = dictGetSafeIterator(server.mvcc_key_clock);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        replicationMMMergeYield(1);
        sds mvcc_key = dictGetKey(de);
        uint64_t *clockp = dictGetVal(de);
        if (clockp == NULL || *clockp == 0) continue;
        dictEntry *tb = server.mvcc_key_tie_break ? dictFind(server.mvcc_key_tie_break, mvcc_key) : NULL;
        mvccDigestToggle(mvcc_key, mvccDigestOf(mvccDigestKeyHash(mvcc_key), *clockp, tb ? dictGetVal(tb) : NULL));
    }
    dictReleaseIterator(di);
}

/* DEBUG MM-DIGEST-CHECK: compute the digest of the key clocks and the list terms again and compare it with the kept
 * digest (each slot in cluster mode), then the content terms (mmContentCheck()). Return 1 if all are equal, else 0
 * and a description in err. Not during a merge: the digests change during the merge, and the merge computes them again. */
int replicationMMDigestCheck(char **err) {
    *err = NULL;
    if (server.mm_merging > 0) {
        *err = zstrdup("a merge is in progress");
        return 0;
    }
    uint64_t kept = server.mvcc_digest;
    uint64_t *slots = NULL;
    if (mm_slot_digest) {
        slots = zmalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
        memcpy(slots, mm_slot_digest, sizeof(uint64_t) * CLUSTER_SLOTS);
    }
    mvccDigestRecompute();
    sds e = NULL;
    if (kept != server.mvcc_digest)
        e = sdscatprintf(sdsempty(), "key clock and list digest %016llx, computed %016llx", (unsigned long long)kept, (unsigned long long)server.mvcc_digest);
    for (int s = 0; e == NULL && slots && s < CLUSTER_SLOTS; s++)
        if (slots[s] != (mm_slot_digest ? mm_slot_digest[s] : 0)) e = sdscatprintf(sdsempty(), "key clock and list digest of slot %d", s);
    zfree(slots);
    if (e) {
        *err = zstrdup(e);
        sdsfree(e);
        return 0;
    }
    if (!mmListCheck(err)) return 0;
    return mmContentCheck(err);
}

static uint64_t mvccGetOwnKeyClock(int dbid, robj *keyobj) {
    if (server.mvcc_key_clock == NULL || keyobj == NULL || dbid < 0) return 0;
    dictEntry *de = dictFind(server.mvcc_key_clock, mvccLookupKey(dbid, keyobj));
    if (de == NULL) return 0;
    uint64_t *clockp = dictGetVal(de);
    return clockp ? *clockp : 0;
}

static uint64_t mvccSlotFlushClock(int dbid, int slot) {
    if (server.mvcc_slot_flush_clock == NULL || dbid < 0 || dbid >= server.dbnum || server.mvcc_slot_flush_clock[dbid] == NULL)
        return 0;
    return server.mvcc_slot_flush_clock[dbid][slot];
}

static void mvccSetSlotFlushClock(int dbid, int slot, uint64_t ts) {
    if (server.mvcc_slot_flush_clock == NULL) server.mvcc_slot_flush_clock = zcalloc(sizeof(uint64_t *) * server.dbnum);
    if (server.mvcc_slot_flush_clock[dbid] == NULL) server.mvcc_slot_flush_clock[dbid] = zcalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
    if (ts > server.mvcc_slot_flush_clock[dbid][slot]) server.mvcc_slot_flush_clock[dbid][slot] = ts;
}

/* The number of slot flush clocks (for each database and slot) that are not 0. */
unsigned long replicationMVCCSlotFlushClockCount(void) {
    unsigned long count = 0;
    for (int d = 0; server.mvcc_slot_flush_clock && d < server.dbnum; d++)
        for (int slot = 0; server.mvcc_slot_flush_clock[d] && slot < CLUSTER_SLOTS; slot++) count += server.mvcc_slot_flush_clock[d][slot] != 0;
    return count;
}

static void mvccResetSlotFlushClocks(void) {
    if (server.mvcc_slot_flush_clock == NULL) return;
    for (int d = 0; d < server.dbnum; d++) zfree(server.mvcc_slot_flush_clock[d]);
    zfree(server.mvcc_slot_flush_clock);
    server.mvcc_slot_flush_clock = NULL;
}

/* The clock of a key is never older than the last flush of its DB (in cluster mode: of its slot in its DB). */
static uint64_t mvccGetKeyClock(int dbid, robj *keyobj) {
    uint64_t ts = mvccGetOwnKeyClock(dbid, keyobj);
    if (server.cluster_enabled) {
        if (server.mvcc_slot_flush_clock && dbid >= 0 && dbid < server.dbnum && server.mvcc_slot_flush_clock[dbid]) {
            uint64_t flush = server.mvcc_slot_flush_clock[dbid][mmKeySlot(keyobj)];
            if (flush > ts) ts = flush;
        }
        return ts;
    }
    if (server.mvcc_db_flush_clock && dbid >= 0 && dbid < server.dbnum && server.mvcc_db_flush_clock[dbid] > ts)
        ts = server.mvcc_db_flush_clock[dbid];
    return ts;
}

static int mvccComposedKeySlot(sds mvcc_key) {
    if (sdslen(mvcc_key) < sizeof(uint64_t)) return 0;
    return (int)keyHashSlot(mvcc_key + sizeof(uint64_t), (int)(sdslen(mvcc_key) - sizeof(uint64_t)));
}

/* ---- MVCC state by slot (cluster mode, 008 C9) ----
 * In cluster mode each slot has a set of the keys of server.mvcc_key_clock, and a set of the keys of
 * server.mvcc_key_elems: the sds of the table entry, as a pointer. An operation on the MVCC state of one slot (a slot
 * migration, a drop) thus does not scan all clocks. The entry destructor of each table removes the key from its set. */
static hashtableType mvccSlotSetType = {0};
static hashtable **mvcc_slot_clocks;
static hashtable **mvcc_slot_elems;

static void mvccSlotSetAdd(hashtable ***sets, sds mvcc_key) {
    if (!server.cluster_enabled) return;
    if (*sets == NULL) *sets = zcalloc(sizeof(hashtable *) * CLUSTER_SLOTS);
    int slot = mvccComposedKeySlot(mvcc_key);
    if ((*sets)[slot] == NULL) (*sets)[slot] = hashtableCreate(&mvccSlotSetType);
    hashtableAdd((*sets)[slot], mvcc_key);
}

static void mvccSlotSetDelete(hashtable **sets, sds mvcc_key) {
    if (sets == NULL) return;
    int slot = mvccComposedKeySlot(mvcc_key);
    if (sets[slot] == NULL || !hashtableDelete(sets[slot], mvcc_key)) return;
    if (hashtableSize(sets[slot]) == 0) {
        hashtableRelease(sets[slot]);
        sets[slot] = NULL;
    }
}

static void mvccKeyClockEntryFree(void *entry) {
    dictEntry *de = entry;
    mvccSlotSetDelete(mvcc_slot_clocks, dictGetKey(de));
    sdsfree(dictGetKey(de));
    zfree(dictGetVal(de));
    zfree(de);
}

dictType mvccKeyClockDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mvccKeyClockEntryFree,
};

static int mvccKeyClockAdd(sds mvcc_key, uint64_t *clockp) {
    if (dictAdd(server.mvcc_key_clock, mvcc_key, clockp) != DICT_OK) return C_ERR;
    mvccSlotSetAdd(&mvcc_slot_clocks, mvcc_key);
    return C_OK;
}

static int mvccIsFlushCommand(struct serverCommand *cmd) {
    return cmd != NULL && (cmd->proc == flushdbCommand || cmd->proc == flushallCommand);
}

static void mvccFlushKeyElems(int dbid, uint64_t ts, list *survivors, const unsigned char *slots);

static void mvccFlushSortKey(int dbid, sds key, uint64_t ts, list *victims, list *survivors) {
    robj *keyobj = createStringObject(key, sdslen(key));
    listAddNodeTail(mvccGetOwnKeyClock(dbid, keyobj) <= ts ? victims : survivors, keyobj);
}

/* Apply a FLUSHDB (one dbid) or FLUSHALL (dbid -1) with clock ts, with LWW.
 * With delete_keys, remove only the keys that are not newer than ts. A key that the local node wrote later stays.
 * Key clocks that are not newer than ts are not necessary after the flush, so remove them.
 * A newer hash, set or sorted set loses its element writes that are older than ts.
 * In cluster mode the flush is only for the slots of the bitmap slots (NULL: all slots), and each slot keeps its own
 * flush clock: a flush of one node does not change the keys of the slots of other nodes (C8 of 008). */
static void mvccApplyFlush(int dbid, uint64_t ts, int delete_keys, const unsigned char *slots) {
    if (ts == 0 || server.mvcc_db_flush_clock == NULL) return;
    unsigned char all[CLUSTER_SLOTS / 8];
    if (!server.cluster_enabled) {
        slots = NULL;
    } else if (slots == NULL) {
        memset(all, 0xff, sizeof(all));
        slots = all;
    }
    int first = dbid < 0 ? 0 : dbid;
    int last = dbid < 0 ? server.dbnum - 1 : dbid;
    unsigned long deleted = 0;

    for (int d = first; d <= last && d < server.dbnum; d++) {
        if (slots) {
            for (int slot = 0; slot < CLUSTER_SLOTS; slot++)
                if (slots[slot / 8] & (1 << (slot % 8))) mvccSetSlotFlushClock(d, slot, ts);
        } else if (ts > server.mvcc_db_flush_clock[d]) {
            server.mvcc_db_flush_clock[d] = ts;
        }
        serverDb *db = server.db[d];
        if (!delete_keys || db == NULL) continue;

        list *victims = listCreate();
        list *survivors = listCreate();
        void *next;
        if (slots) {
            for (int slot = 0; slot < CLUSTER_SLOTS; slot++) {
                if (!(slots[slot / 8] & (1 << (slot % 8))) || kvstoreHashtableSize(db->keys, slot) == 0) continue;
                kvstoreHashtableIterator *it = kvstoreGetHashtableIterator(db->keys, slot, HASHTABLE_ITER_SAFE);
                while (kvstoreHashtableIteratorNext(it, &next)) mvccFlushSortKey(d, objectGetKey((robj *)next), ts, victims, survivors);
                kvstoreReleaseHashtableIterator(it);
            }
        } else {
            kvstoreIterator *kvs_it = kvstoreIteratorInit(db->keys, HASHTABLE_ITER_SAFE);
            while (kvstoreIteratorNext(kvs_it, &next)) mvccFlushSortKey(d, objectGetKey((robj *)next), ts, victims, survivors);
            kvstoreIteratorRelease(kvs_it);
        }

        listIter li;
        listNode *ln;
        listRewind(victims, &li);
        while ((ln = listNext(&li)) != NULL) {
            robj *keyobj = listNodeValue(ln);
            if (dbDelete(db, keyobj)) {
                signalModifiedKey(NULL, db, keyobj);
                deleted++;
            }
            decrRefCount(keyobj);
        }
        listRelease(victims);
        mvccFlushKeyElems(d, ts, survivors, slots);
        listRewind(survivors, &li);
        while ((ln = listNext(&li)) != NULL) decrRefCount(listNodeValue(ln));
        listRelease(survivors);
    }
    if (!delete_keys) mvccFlushKeyElems(dbid, ts, NULL, slots);

    if (server.mvcc_key_clock) {
        dictIterator *di = dictGetSafeIterator(server.mvcc_key_clock);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            sds mvcc_key = dictGetKey(de);
            uint64_t *clockp = dictGetVal(de);
            if (sdslen(mvcc_key) < sizeof(uint64_t) || clockp == NULL || *clockp > ts) continue;
            uint64_t dbid_be;
            memcpy(&dbid_be, mvcc_key, sizeof(dbid_be));
            uint64_t key_db = ntohu64(dbid_be);
            if (dbid >= 0 && key_db != (uint64_t)dbid) continue;
            if (slots) {
                int slot = mvccComposedKeySlot(mvcc_key);
                if (!(slots[slot / 8] & (1 << (slot % 8)))) continue;
            }
            mvccDigestToggle(mvcc_key, mvccDigestEntry(mvcc_key));
            if (server.mvcc_key_tie_break) dictDelete(server.mvcc_key_tie_break, mvcc_key);
            dictDelete(server.mvcc_key_clock, mvcc_key);
        }
        dictReleaseIterator(di);
    }
    mmListFlushed(dbid, slots, ts);
    mmOpsFlushed(dbid, slots);
    if (ts > server.mvcc_clock) server.mvcc_clock = ts;
    if (deleted) serverLog(LL_NOTICE, "MM flush: removed %lu keys that are not newer than the flush", deleted);
}

static char *mvccGetKeyTieBreak(int dbid, robj *keyobj) {
    if (server.mvcc_key_tie_break == NULL || keyobj == NULL || dbid < 0) return NULL;
    dictEntry *de = dictFind(server.mvcc_key_tie_break, mvccLookupKey(dbid, keyobj));
    if (de == NULL) return NULL;
    return dictGetVal(de);
}

uint64_t replicationMVCCGetKeyClock(int dbid, robj *key) {
    return mvccGetKeyClock(dbid, key);
}

/* Set the clock of a key (not if ts is 0) and its tie-break (NULL removes it), and update the digest. The key string
 * is made one time (mvccLookupKey()), each table gets one lookup, and the digest changes by the hash of the old and of
 * the new entry. */
static void mvccSetKeyClockAndTieBreak(int dbid, robj *keyobj, uint64_t ts, const char *tie_break) {
    if (keyobj == NULL || dbid < 0) return;
    dict *clocks = server.mvcc_key_clock;
    dict *ties = server.mvcc_key_tie_break;
    if (clocks == NULL && ties == NULL) return;
    mvccMarkKey(dbid, keyobj);

    sds key = mvccLookupKey(dbid, keyobj);
    dictEntry *clock_de = clocks ? dictFind(clocks, key) : NULL;
    dictEntry *tie_de = ties ? dictFind(ties, key) : NULL;
    uint64_t *clockp = clock_de ? dictGetVal(clock_de) : NULL;
    uint64_t old_clock = clockp ? *clockp : 0;
    const char *old_tie = tie_de ? dictGetVal(tie_de) : NULL;
    uint64_t key_hash = (clocks && (old_clock || ts)) ? mvccDigestKeyHash(key) : 0;
    if (clocks) mvccDigestToggle(key, mvccDigestOf(key_hash, old_clock, old_tie));

    if (clocks && ts) {
        if (clockp) {
            *clockp = ts;
        } else if (clock_de == NULL) {
            clockp = zmalloc(sizeof(*clockp));
            *clockp = ts;
            mvccKeyClockAdd(sdsdup(key), clockp);
        }
    }
    if (ties) {
        if (tie_break == NULL) {
            if (tie_de) dictDelete(ties, key);
        } else if (tie_de) {
            char *existing = dictGetVal(tie_de);
            if (existing) zfree(existing);
            dictSetVal(ties, tie_de, zstrdup(tie_break));
        } else {
            dictAdd(ties, sdsdup(key), zstrdup(tie_break));
        }
    }

    if (clocks) mvccDigestToggle(key, mvccDigestOf(key_hash, clockp ? *clockp : 0, ties ? tie_break : NULL));
}

void replicationMVCCSetKeyClock(int dbid, robj *key, uint64_t ts) {
    if (ts == 0) return;
    uint64_t current = mvccGetKeyClock(dbid, key);
    if (ts < current) ts = current;
    if (ts > server.mvcc_clock) server.mvcc_clock = ts;
    mvccSetKeyClockAndTieBreak(dbid, key, ts, NULL);
}

static uint64_t rdbInfoMVCCKeyClock(const rdbSaveInfo *rsi, sds mvcc_key) {
    if (rsi == NULL || rsi->mvcc_key_clock == NULL) return 0;
    dictEntry *de = dictFind(rsi->mvcc_key_clock, mvcc_key);
    uint64_t *clockp = de ? dictGetVal(de) : NULL;
    return clockp ? *clockp : 0;
}

static char *rdbInfoMVCCKeyTieBreak(const rdbSaveInfo *rsi, sds mvcc_key) {
    if (rsi == NULL || rsi->mvcc_key_tie_break == NULL) return NULL;
    dictEntry *de = dictFind(rsi->mvcc_key_tie_break, mvcc_key);
    return de ? dictGetVal(de) : NULL;
}

static void mvccAcceptKeyClock(int dbid, robj *keyobj, uint64_t ts, const char *tie_break) {
    if (ts == 0) return;
    mvccSetKeyClockAndTieBreak(dbid, keyobj, ts, tie_break);
    if (ts > server.mvcc_clock) server.mvcc_clock = ts;
}

/* The RDB serialization of a value (type and object) without compression. */
static sds mvccValueSerialize(robj *o, robj *keyobj, int dbid) {
    rio r;
    rioInitWithBuffer(&r, sdsempty());
    int compression = server.rdb_compression;
    server.rdb_compression = RDB_COMPRESSION_NO;
    int type = rdbGetObjectType(o, RDB_VERSION);
    serverAssert(type >= 0);
    int ok = rdbSaveType(&r, type) != -1 && rdbSaveObject(&r, o, keyobj, dbid, type) != -1;
    server.rdb_compression = compression;
    serverAssert(ok);
    return r.io.buffer.ptr;
}

/* Return 1 if two values of a key in a merge are equal: two strings have the same bytes, other values have the same
 * RDB serialization without compression (mvccValueSerialize()). Equal DUMP payloads give equal serializations and
 * the reverse, but this check needs no LZF and no CRC. */
static int mvccValueEqual(robj *a, robj *b, robj *keyobj, int dbid) {
    if (a->type != b->type) return 0;
    if (a->type == OBJ_STRING) return compareStringObjects(a, b) == 0;
    sds sa = mvccValueSerialize(a, keyobj, dbid);
    sds sb = mvccValueSerialize(b, keyobj, dbid);
    int equal = sdslen(sa) == sdslen(sb) && memcmp(sa, sb, sdslen(sa)) == 0;
    sdsfree(sa);
    sdsfree(sb);
    return equal;
}

/* Return 1 if a loaded key that wins the LWW check changes the local data: it is a new key, it has a newer clock,
 * or (with the same clock) a different value or TTL. A key of the same write is not a change. */
static int mvccLoadedKeyChanges(serverDb *db, robj *keyobj, robj *local, uint64_t ts, const char *tie_break, robj *val, long long expire) {
    if (local == NULL) return 1;
    uint64_t local_ts = mvccGetKeyClock(db->id, keyobj);
    if (ts != local_ts) return 1;
    if (ts != 0 && !mvccTieBreakEqual(tie_break, mvccGetKeyTieBreak(db->id, keyobj))) return 1;
    if (getExpire(db, keyobj) != expire) return 1;
    return !mvccValueEqual(local, val, keyobj, db->id);
}

typedef struct mvccMergeTypeConflict {
    int dbid;
    robj *key;
    uint64_t ts;
    sds tie_break;
} mvccMergeTypeConflict;

static list *mvcc_merge_type_conflicts = NULL;

/* A loaded key and the local key have different types: the key with the newer clock stays.
 * Keep the clock of the other key, so that after the load it is an old DEL for the key that stays, as for a replayed write. */
static void mvccMergeNoteTypeConflict(int dbid, robj *keyobj, uint64_t ts, const char *tie_break) {
    if (ts == 0) return;
    if (mvcc_merge_type_conflicts == NULL) mvcc_merge_type_conflicts = listCreate();
    mvccMergeTypeConflict *t = zmalloc(sizeof(*t));
    t->dbid = dbid;
    t->key = createStringObject(objectGetVal(keyobj), sdslen(objectGetVal(keyobj)));
    t->ts = ts;
    t->tie_break = tie_break ? sdsnew(tie_break) : NULL;
    listAddNodeTail(mvcc_merge_type_conflicts, t);
    server.mvcc_type_conflicts++;
}

/* After the load and the element merge: apply the clock of each key that lost a type conflict as an old DEL. */
static void mvccMergeTypeConflictsAfterLoad(void) {
    if (mvcc_merge_type_conflicts == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(mvcc_merge_type_conflicts, &li);
    while ((ln = listNext(&li)) != NULL) {
        mvccMergeTypeConflict *t = listNodeValue(ln);
        mvccApplyOldKeyDelete(t->dbid, t->key, t->ts, t->tie_break);
        decrRefCount(t->key);
        sdsfree(t->tie_break);
        zfree(t);
    }
    listRelease(mvcc_merge_type_conflicts);
    mvcc_merge_type_conflicts = NULL;
}

/* Merge one key of a peer RDB into the local data with LWW.
 * Return 1 if the caller must add the loaded key (the local key is removed first) with the TTL in *expire, or 0 if it must discard it.
 * A hash, set or sorted set that the local node also has (or has element clocks for) is kept for an element merge after the load. */
int replicationMVCCMergeLoadedKey(serverDb *db, sds key, robj **valp, long long *expire, rdbSaveInfo *rsi) {
    mvcc_merge_peer_floor = rsi ? rsi->mm_ops_floor : 0;
    if (server.cluster_enabled && !mmClusterOwnsSlot(keyHashSlot(key, (int)sdslen(key)))) return 0;
    if (!mvccMergePeerOps(db->id, key, valp, expire, rsi)) return 0;
    if (mvccMergeLoadedCollection(db, key, *valp, *expire, rsi)) return 0;
    return mvccMergeLoadedKey(db, key, *valp, expire, rsi);
}

/* Apply the MVCC state of a peer RDB after a merge load. Never move a clock backward.
 * A peer key clock that is newer than the local clock, but has no loaded key, is a DEL or a TTL write on the peer
 * (mvccMergeTombstone()). The loop over the peer key clocks uses a safe iterator: the merge of a key looks up the
 * same table, and a lookup can do a rehash step. */
static void mvccMergeRdbState(const rdbSaveInfo *rsi) {
    if (rsi == NULL) return;
    mvcc_merge_peer_floor = rsi->mm_ops_floor;
    if (rsi->mvcc_clock > server.mvcc_clock) server.mvcc_clock = rsi->mvcc_clock;
    mvccMergePendingCollections(rsi);
    if (rsi->mvcc_key_clock == NULL || server.mvcc_key_clock == NULL) {
        mvccLoadRdbElemsAndFlush(rsi, 1);
        mvccFreePeerKeyElems();
        mvccMergeTypeConflictsAfterLoad();
        return;
    }

    unsigned long deleted = 0;
    dictIterator di;
    dictInitSafeIterator(&di, rsi->mvcc_key_clock);
    dictEntry *de;
    while ((de = dictNext(&di)) != NULL) {
        replicationMMMergeYield(1);
        sds mvcc_key = dictGetKey(de);
        uint64_t *clockp = dictGetVal(de);
        if (clockp == NULL || *clockp == 0 || sdslen(mvcc_key) <= sizeof(uint64_t)) continue;
        uint64_t dbid_be;
        memcpy(&dbid_be, mvcc_key, sizeof(dbid_be));
        uint64_t dbid = ntohu64(dbid_be);
        if (dbid >= (uint64_t)server.dbnum) continue;
        if (server.cluster_enabled && !mmClusterOwnsSlot(mvccComposedKeySlot(mvcc_key))) continue;

        robj *keyobj = createStringObject(mvcc_key + sizeof(uint64_t), sdslen(mvcc_key) - sizeof(uint64_t));
        if (*clockp > mvccGetKeyClock((int)dbid, keyobj)) {
            mvccMergeNoteChange();
            if (!mvccMergeCollectionAtTombstone((int)dbid, keyobj, rsi, mvcc_key, *clockp))
                deleted += mvccMergeTombstone((int)dbid, keyobj, rsi, mvcc_key, *clockp);
        }
        decrRefCount(keyobj);
    }
    if (deleted) serverLog(LL_NOTICE, "MM merge: removed %lu local keys that the peer deleted later", deleted);
    mvccLoadRdbElemsAndFlush(rsi, 1);
    mvccFreePeerKeyElems();
    mvccMergeTypeConflictsAfterLoad();
}

static int mm_yield_depth;
static unsigned long mm_merge_steps;
static monotime mm_merge_yield_last;
extern int ProcessingEventsWhileBlocked;

/* Start a merge, in which replicationMMMergeYield() processes events. */
static void mmYieldRegionStart(void) {
    if (mm_yield_depth++ == 0) {
        blockingOperationStarts();
        mm_merge_yield_last = getMonotonicUs();
    }
}

/* End a step that mmYieldRegionStart() started. The peer links that kept frames during the step continue. */
static void mmYieldRegionEnd(void) {
    if (--mm_yield_depth == 0) {
        blockingOperationEnds();
        replicationMMQueueHeldLinks();
    }
}

static int mm_merge_load;

/* The load of the RDB of a full sync with merge starts (startLoading() with RDBFLAGS_MM_MERGE): the decode of the
 * multi-master state of the RDB during the load processes events as the merge does. */
void replicationMMMergeLoadStarts(void) {
    if (mm_merge_load) return;
    mm_merge_load = 1;
    server.mm_merging++;
    mmYieldRegionStart();
}

/* The load that replicationMMMergeLoadStarts() marked ends (stopLoading()). */
void replicationMMMergeLoadEnds(void) {
    if (!mm_merge_load) return;
    mm_merge_load = 0;
    server.mm_merging--;
    mmYieldRegionEnd();
}

/* Test only (multi-master-merge-step-delay): sleep for each 1024 steps of a merge, so a test sees a step that does not
 * process events (replicationMMMergeYield()). */
static void mmMergeStepDelay(unsigned long steps) {
    static unsigned long acc = 0;
    acc += steps;
    if (acc < 1024) return;
    usleep((useconds_t)server.mm_merge_step_delay * (acc / 1024));
    acc %= 1024;
}

/* Return 1 if a merge step can process events: in a merge (mmYieldRegionStart()), not inside a command (the local
 * commands of the merge), and not in the events of a step. */
static int mmMergeCanYield(void) {
    return mm_yield_depth > 0 && !ProcessingEventsWhileBlocked && !server.in_fork_child && !server.execution_nesting;
}

/* Process the events of the clients as during a load, if loading-process-events-interval-ms passed since the last
 * time. Clients get LOADING, INFO answers, the frames of peer links wait (replicationMMHoldsInput()). server.loading
 * is set only for the events. */
static void mmMergeYieldIfDue(void) {
    monotime now = getMonotonicUs();
    if (now - mm_merge_yield_last < (monotime)server.loading_process_events_interval_ms * 1000) return;
    int loading = server.loading;
    server.loading = 1;
    processEventsWhileBlocked();
    server.loading = loading;
    mm_merge_yield_last = getMonotonicUs();
}

/* Steps of a merge, for example list elements: check the time each 1024 steps (mmMergeYieldIfDue()). */
void replicationMMMergeYield(unsigned long steps) {
    if (server.mm_merge_step_delay) mmMergeStepDelay(steps);
    if (!mmMergeCanYield()) return;
    mm_merge_steps += steps;
    if (mm_merge_steps < 1024) return;
    mm_merge_steps = 0;
    mmMergeYieldIfDue();
}

/* A unit of a merge that can have much work, for example a key of a merge load: check the time at once. */
void replicationMMMergeYieldUnit(void) {
    if (!mmMergeCanYield()) return;
    mmMergeYieldIfDue();
}

/* After a merge: the key clocks and tie-breaks of the peer RDB have an entry for each key of the peer, so the lazy free
 * thread frees them. */
static void mvccFreeRdbClocks(rdbSaveInfo *rsi) {
    freeDictAsync(rsi->mvcc_key_clock);
    freeDictAsync(rsi->mvcc_key_tie_break);
    rsi->mvcc_key_clock = NULL;
    rsi->mvcc_key_tie_break = NULL;
}

/* Merge the MVCC state and the processed replay ids of a peer RDB into the local state. The merge does not mark keys
 * for the AOF: a merge with changes rewrites the AOF. The time of the merge goes to mm_merge_last_ms. */
void replicationMergeRdbMVCCState(rdbSaveInfo *rsi) {
    monotime start = getMonotonicUs();
    server.mm_merging++;
    mmYieldRegionStart();
    mvcc_aof_paused++;
    mmFuncMergeRdb(rsi);
    mvccMergeRdbState(rsi);
    mvccMergeOpsEnd(rsi);
    mmAppliedLoad(rsi, 0);
    mmSeenLoad(rsi);
    mmSlotAppliedMerge(rsi);
    mvccDigestRecompute();
    mvcc_aof_paused--;
    server.mm_merging--;
    server.mm_merge_last_ms = (long long)((getMonotonicUs() - start) / 1000);
    mmYieldRegionEnd();
    if (rsi) mvccFreeRdbClocks(rsi);
}

static int mvccCommandIsFresh(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break) {
    if (ts == 0 || dbid < 0 || cmd == NULL) return 1;

    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    if (numkeys <= 0) {
        getKeysFreeResult(&result);
        return 1;
    }

    int fresh = 1;
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        if (!mvccKeyIsFresh(dbid, argv[pos], ts, tie_break)) {
            fresh = 0;
            break;
        }
    }

    getKeysFreeResult(&result);
    return fresh;
}

/* Return 1 if a write of the value of a key with clock (ts, tie_break) is newer than the last write of the value.
 * The value clock is in the element entry of the key, if it has one: a newer TTL write must not block an older value write.
 * Without an entry, the value clock is the key clock. */
static int mvccKeyIsFresh(int dbid, robj *keyobj, uint64_t ts, const char *tie_break) {
    if (ts == 0 || dbid < 0 || keyobj == NULL) return 1;

    uint64_t current;
    char *current_tie_break;
    mvccGetValueClock(dbid, keyobj, &current, &current_tie_break);
    if (ts < current) return 0;
    if (tie_break != NULL && ts == current) {
        if (current_tie_break != NULL && strcmp(tie_break, current_tie_break) <= 0) {
            return 0;
        }
    }
    return 1;
}

/* Build an argv vector with owned references.
 * Caller must release via freeOwnedArgvVector when not handed to client lifecycle. */
static robj **cloneArgvWithRef(robj **argv, int argc) {
    if (argv == NULL || argc <= 0) return NULL;

    robj **cloned = zmalloc(sizeof(robj *) * argc);
    for (int i = 0; i < argc; i++) {
        cloned[i] = argv[i];
        incrRefCount(cloned[i]);
    }
    return cloned;
}

static void freeOwnedArgvVector(robj **argv, int argc) {
    if (argv == NULL || argc <= 0) return;
    for (int i = 0; i < argc; i++) {
        decrRefCount(argv[i]);
    }
    zfree(argv);
}


typedef struct mvccClock {
    uint64_t ts;
    char *tie_break;
} mvccClock;

static int mvccClockEqual(const mvccClock *a, const mvccClock *b);

typedef struct mvccKeyElems {
    mvccClock key;
    mvccClock reset;
    mvccClock meta;
    dict *elems;
    int type;         /* Type of the last write that needs a type (OBJ_HASH and so on), also when the key is now empty. -1: not known. */
    mvccClock value;  /* Last write of the value: an element, list or stream write, a write of the full key, or a DEL. */
    long long expire; /* Key TTL (unix ms, -1: none) that the last TTL write (meta clock) gave, also when the key is now missing. */
    dict *groups;     /* Stream: the clock of XGROUP CREATE of each consumer group of this node (NULL: none). Not from peers. */
} mvccKeyElems;

#define MVCC_EXPIRE_UNKNOWN LLONG_MIN

static void mvccClockSet(mvccClock *c, uint64_t ts, const char *tie_break) {
    zfree(c->tie_break);
    c->ts = ts;
    c->tie_break = tie_break ? zstrdup(tie_break) : NULL;
}

/* Same order as mvccKeyIsFresh(): a missing tie-break does not lose a tie. */
static int mvccClockIsNewer(uint64_t ts, const char *tie_break, const mvccClock *c) {
    if (ts != c->ts) return ts > c->ts;
    if (tie_break == NULL || c->tie_break == NULL) return 1;
    return strcmp(tie_break, c->tie_break) > 0;
}

/* Return 1 if a clock that mvccClockIsNewer() accepts is a real change: a newer clock, or the same clock with a different tie-break. */
static int mvccClockChanges(uint64_t ts, const char *tie_break, const mvccClock *c) {
    if (ts != c->ts) return ts > c->ts;
    return !mvccTieBreakEqual(tie_break, c->tie_break);
}

static void mvccClockDictValDestructor(void *val) {
    mvccClock *c = val;
    zfree(c->tie_break);
    zfree(c);
}

static void mvccGroupClocksRelease(mvccKeyElems *e);

static void mvccKeyElemsDestructor(void *val) {
    mvccKeyElems *e = val;
    zfree(e->key.tie_break);
    zfree(e->reset.tie_break);
    zfree(e->meta.tie_break);
    zfree(e->value.tie_break);
    dictRelease(e->elems);
    mvccGroupClocksRelease(e);
    zfree(e);
}

static void mvccElemClockEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    mvccClockDictValDestructor(dictGetVal(de));
    zfree(de);
}

static void mvccKeyElemsEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    mvccKeyElemsDestructor(dictGetVal(de));
    zfree(de);
}

static dictType mvccElemClockDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mvccElemClockEntryFree,
};
static dictType mvccKeyElemsDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mvccKeyElemsEntryFree,
};

/* Set the clock of XGROUP CREATE of the consumer group name of a stream (ts 0: remove it). The caller keeps name.
 * server.mm_stream_group_clocks counts the clocks of all element entries. */
static void mvccGroupClockSet(mvccKeyElems *e, sds name, uint64_t ts, const char *tie_break) {
    if (ts == 0) {
        if (e->groups && dictDelete(e->groups, name) == DICT_OK) server.mm_stream_group_clocks--;
        return;
    }
    if (e->groups == NULL) e->groups = dictCreate(&mvccElemClockDictType);
    dictEntry *de = dictFind(e->groups, name);
    mvccClock *c = de ? dictGetVal(de) : zcalloc(sizeof(*c));
    mvccClockSet(c, ts, tie_break);
    if (de == NULL) {
        dictAdd(e->groups, sdsdup(name), c);
        server.mm_stream_group_clocks++;
    }
}

/* Remove all clocks of XGROUP CREATE of an element entry. */
static void mvccGroupClocksRelease(mvccKeyElems *e) {
    if (e->groups == NULL) return;
    server.mm_stream_group_clocks -= dictSize(e->groups);
    dictRelease(e->groups);
    e->groups = NULL;
}

static void mvccServerKeyElemsEntryFree(void *entry) {
    mvccSlotSetDelete(mvcc_slot_elems, dictGetKey((dictEntry *)entry));
    mvccKeyElemsEntryFree(entry);
}

static dictType mvccServerKeyElemsDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mvccServerKeyElemsEntryFree,
};

static dict *mvccKeyElemsTable(void) {
    if (server.mvcc_key_elems == NULL) server.mvcc_key_elems = dictCreate(&mvccServerKeyElemsDictType);
    return server.mvcc_key_elems;
}

/* Add the element entry of a key that has none. The table owns mvcc_key and e. */
static void mvccKeyElemsAdd(sds mvcc_key, mvccKeyElems *e) {
    serverAssert(dictAdd(mvccKeyElemsTable(), mvcc_key, e) == DICT_OK);
    mvccSlotSetAdd(&mvcc_slot_elems, mvcc_key);
}

static sds mvccObjectToSds(robj *o) {
    if (o->encoding == OBJ_ENCODING_INT) return sdsfromlonglong((long long)objectGetVal(o));
    return sdsdup(objectGetVal(o));
}

static int mvccTieBreakEqual(const char *a, const char *b) {
    if (a == NULL || b == NULL) return a == b;
    return strcmp(a, b) == 0;
}

/* Return the element clocks of a key. The entry is valid only while the key clock is the clock that the last element write left.
 * Any other change of the key clock (a write of the full key, a flush, a full sync merge) makes the entry stale, so remove it.
 * With create, make a new entry. Its reset and meta clocks are the current key clock. */
static mvccKeyElems *mvccGetKeyElems(int dbid, robj *keyobj, int create) {
    if (dbid < 0 || keyobj == NULL) return NULL;
    if (create) mvccMarkKey(dbid, keyobj);
    uint64_t key_ts = mvccGetKeyClock(dbid, keyobj);
    char *key_tb = mvccGetKeyTieBreak(dbid, keyobj);
    sds key = mvccComposeKey(dbid, keyobj);
    dictEntry *de = server.mvcc_key_elems ? dictFind(server.mvcc_key_elems, key) : NULL;
    if (de != NULL) {
        mvccKeyElems *e = dictGetVal(de);
        if (e->key.ts == key_ts && mvccTieBreakEqual(e->key.tie_break, key_tb)) {
            sdsfree(key);
            return e;
        }
        mvccMarkComposed(key);
        dictDelete(server.mvcc_key_elems, key);
    }
    if (!create) {
        sdsfree(key);
        return NULL;
    }
    mvccKeyElems *e = zcalloc(sizeof(*e));
    mvccClockSet(&e->key, key_ts, key_tb);
    mvccClockSet(&e->reset, key_ts, key_tb);
    mvccClockSet(&e->meta, key_ts, key_tb);
    e->elems = dictCreate(&mvccElemClockDictType);
    robj *o = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(keyobj));
    e->type = o ? o->type : -1;
    mvccClockSet(&e->value, key_ts, key_tb);
    e->expire = o ? getExpire(createDatabaseIfNeeded(dbid), keyobj) : -1;
    mvccKeyElemsAdd(key, e);
    return e;
}

/* Return the clock of the last write of the value of a key: the value clock of its element entry, or else the key clock. */
static void mvccGetValueClock(int dbid, robj *keyobj, uint64_t *ts, char **tie_break) {
    mvccKeyElems *e = mvccGetKeyElems(dbid, keyobj, 0);
    if (e != NULL) {
        *ts = e->value.ts;
        *tie_break = e->value.tie_break;
        return;
    }
    *ts = mvccGetKeyClock(dbid, keyobj);
    *tie_break = mvccGetKeyTieBreak(dbid, keyobj);
}

static void mvccDropKeyElems(int dbid, robj *keyobj) {
    if (server.mvcc_key_elems == NULL || dbid < 0 || keyobj == NULL) return;
    mvccMarkKey(dbid, keyobj);
    dictDelete(server.mvcc_key_elems, mvccLookupKey(dbid, keyobj));
}

static int mvccIsStreamElementCommand(struct serverCommand *cmd) {
    return cmd && (cmd->proc == xaddCommand || cmd->proc == xdelCommand || cmd->proc == mvccxaddCommand);
}

/* The element name of an argument: the canonical form <ms>-<seq> of a stream ID, else the argument. */
static sds mvccElemName(struct serverCommand *cmd, robj *arg) {
    if (!mvccIsStreamElementCommand(cmd)) return mvccObjectToSds(arg);
    robj *dec = getDecodedObject(arg);
    streamID id;
    sds name = streamGenericParseIDOrReply(NULL, dec, &id, 0, 1, NULL) == C_OK ? createStreamIDString(&id) : mvccObjectToSds(dec);
    decrRefCount(dec);
    return name;
}

static const mvccClock *mvccGetElemClock(mvccKeyElems *e, struct serverCommand *cmd, robj *elem) {
    sds name = mvccElemName(cmd, elem);
    dictEntry *de = dictFind(e->elems, name);
    sdsfree(name);
    return de ? dictGetVal(de) : &e->reset;
}

typedef struct mvccPhElem {
    int path;
    int field;
    int value;
} mvccPhElem;

/* The elements of a path hash write: PHSET and PHMSET (path, field and value), PHDEL with fields (path and field,
 * value -1). Return the number of elements (*out, free it with zfree()), or 0 if the command is not such a write. */
static int mvccPathHashElems(struct serverCommand *cmd, robj **argv, int argc, mvccPhElem **out) {
    *out = NULL;
    if (cmd == NULL || argc < 4) return 0;
    if (cmd->proc == phdelCommand) {
        mvccPhElem *el = zmalloc(sizeof(*el) * (argc - 3));
        for (int i = 3; i < argc; i++) el[i - 3] = (mvccPhElem){2, i, -1};
        *out = el;
        return argc - 3;
    }
    if (cmd->proc != phsetCommand && cmd->proc != phmsetCommand) return 0;
    int single = cmd->proc == phsetCommand;
    mvccPhElem *el = NULL;
    int n = 0, cap = 0, pos = 2;
    while (pos < argc) {
        int path = pos++;
        if (single && pos < argc && sdsEncodedObject(argv[pos]) &&
            (!strcasecmp(objectGetVal(argv[pos]), "FNX") || !strcasecmp(objectGetVal(argv[pos]), "FXX")))
            pos++;
        long long nf;
        if (pos + 1 >= argc || !sdsEncodedObject(argv[pos]) || strcasecmp(objectGetVal(argv[pos]), "FIELDS") ||
            getLongLongFromObject(argv[pos + 1], &nf) != C_OK || nf <= 0 || nf > (argc - pos - 2) / 2 || (single && pos + 2 + nf * 2 != argc)) {
            zfree(el);
            return 0;
        }
        pos += 2;
        for (long long i = 0; i < nf; i++, pos += 2) {
            if (n == cap) {
                cap = cap ? cap * 2 : 8;
                el = zrealloc(el, sizeof(*el) * cap);
            }
            el[n++] = (mvccPhElem){path, pos, pos + 1};
        }
    }
    *out = el;
    return n;
}

static sds mvccPathHashElemName(robj *path, robj *field) {
    sds p = mvccObjectToSds(path), f = mvccObjectToSds(field);
    sds name = pathHashElemName(p, sdslen(p), f, sdslen(f));
    sdsfree(p);
    sdsfree(f);
    return name;
}

/* Find the elements of a write to one element of a hash, set, sorted set or stream.
 * Elements are at first, first + stride, ...; the name is at offset elem_off. count_pos is the FIELDS count, or -1.
 * ZADD with INCR is not an element write: its result depends on the old score. HGETDEL is a delete of its fields.
 * XADD and MVCCXADD with one entry write one element, the entry ID (options of XADD from an older node are skipped).
 * MVCCXADD <key> 0-0 0 (the stream key of an MKSTREAM) writes the element 0-0. */
static int mvccElementWriteSpec(struct serverCommand *cmd, robj **argv, int argc, int *first, int *stride, int *elem_off, int *count_pos) {
    *elem_off = 0;
    *count_pos = -1;
    if (cmd == NULL || argc < 3) return 0;
    if (cmd->proc == xaddCommand) {
        int i = 2;
        while (i < argc && sdsEncodedObject(argv[i])) {
            sds opt = objectGetVal(argv[i]);
            if (!strcasecmp(opt, "NOMKSTREAM")) {
                i++;
            } else if (!strcasecmp(opt, "MAXLEN") || !strcasecmp(opt, "MINID")) {
                i++;
                if (i < argc && sdsEncodedObject(argv[i]) && (!strcmp(objectGetVal(argv[i]), "~") || !strcmp(objectGetVal(argv[i]), "="))) i++;
                i++;
            } else if (!strcasecmp(opt, "LIMIT")) {
                i += 2;
            } else {
                break;
            }
        }
        *first = i;
        *stride = argc - i;
        return i < argc && *stride >= 3 && (*stride - 1) % 2 == 0;
    }
    if (cmd->proc == mvccxaddCommand) {
        long long n = 0;
        *first = 2;
        *stride = argc - 2;
        return streamIsMvccCreate(argv, argc) || (argc >= 6 && getLongLongFromObject(argv[3], &n) == C_OK && n > 0 && argc == 4 + 2 * n);
    }
    if (cmd->proc == xdelCommand) {
        *first = 2;
        *stride = 1;
        return 1;
    }
    if (cmd->proc == hsetCommand || cmd->proc == hsetnxCommand) {
        *first = 2;
        *stride = 2;
        return (argc - 2) % 2 == 0;
    }
    if (cmd->proc == hdelCommand || cmd->proc == saddCommand || cmd->proc == sremCommand || cmd->proc == zremCommand) {
        *first = 2;
        *stride = 1;
        return 1;
    }
    if (cmd->proc == zaddCommand) {
        int i = 2;
        for (; i < argc && sdsEncodedObject(argv[i]); i++) {
            sds opt = objectGetVal(argv[i]);
            if (!strcasecmp(opt, "INCR")) return 0;
            if (strcasecmp(opt, "NX") && strcasecmp(opt, "XX") && strcasecmp(opt, "GT") && strcasecmp(opt, "LT") && strcasecmp(opt, "CH")) break;
        }
        *first = i;
        *stride = 2;
        *elem_off = 1;
        return i < argc && (argc - i) % 2 == 0;
    }
    if (cmd->proc == hsetexCommand || cmd->proc == hpexpireatCommand || cmd->proc == hexpireatCommand || cmd->proc == hpersistCommand ||
        cmd->proc == hgetdelCommand) {
        for (int i = 2; i + 1 < argc; i++) {
            if (!sdsEncodedObject(argv[i]) || strcasecmp(objectGetVal(argv[i]), "FIELDS")) continue;
            long long n = 0;
            if (getLongLongFromObject(argv[i + 1], &n) != C_OK || n <= 0) return 0;
            *count_pos = i + 1;
            *first = i + 2;
            *stride = cmd->proc == hsetexCommand ? 2 : 1;
            return n * *stride == argc - *first;
        }
    }
    return 0;
}

static int mvccIsKeyMetaCommand(struct serverCommand *cmd) {
    return cmd != NULL && (cmd->proc == pexpireatCommand || cmd->proc == expireatCommand || cmd->proc == persistCommand);
}

/* Return the key TTL (unix ms, -1: none) that a TTL write gives: the time of PEXPIREAT or EXPIREAT, or -1 for PERSIST. */
static long long mvccMetaCommandExpire(struct serverCommand *cmd, robj **argv, int argc) {
    long long when;
    if (cmd->proc == persistCommand || argc < 3 || getLongLongFromObject(argv[2], &when) != C_OK) return -1;
    return cmd->proc == expireatCommand ? when * 1000 : when;
}

/* Return the index of the first option of a SET or MSETEX (after the key and value pairs), or -1 for another command
 * or an MSETEX with a bad numkeys. */
static int mvccStringWriteOptionsStart(struct serverCommand *cmd, robj **argv, int argc) {
    if (cmd->proc == setCommand) return 3;
    if (cmd->proc != msetexCommand) return -1;
    long long numkeys;
    if (argc < 2 || getLongLongFromObject(argv[1], &numkeys) != C_OK || numkeys <= 0 || numkeys > (argc - 2) / 2) return -1;
    return 2 + (int)numkeys * 2;
}

/* Return 1 if a write of the full key also writes its TTL: DEL and UNLINK, and a key that the command removes or
 * overwrites (RM or OW key flag), except SET and MSETEX with KEEPTTL. Other writes (SET KEEPTTL, SETRANGE, list and
 * stream writes) keep the TTL. */
static int mvccWriteSetsKeyTTL(struct serverCommand *cmd, robj **argv, int argc, uint64_t key_flags) {
    if (cmd->proc == delCommand || cmd->proc == unlinkCommand) return 1;
    if (!(key_flags & (CMD_KEY_OW | CMD_KEY_RM))) return 0;
    int first = mvccStringWriteOptionsStart(cmd, argv, argc);
    if (first < 0) return 1;
    for (int i = first; i < argc; i++)
        if (sdsEncodedObject(argv[i]) && !strcasecmp(objectGetVal(argv[i]), "KEEPTTL")) return 0;
    return 1;
}

static int mvccIsKeyDeleteCommand(struct serverCommand *cmd) {
    return cmd != NULL && (cmd->proc == delCommand || cmd->proc == unlinkCommand);
}

/* Return the type of the keys that cmd writes, or -1 if cmd works on keys of each type (DEL, RENAME and so on). */
static int mvccCommandKeyType(struct serverCommand *cmd) {
    switch (cmd->group) {
    case COMMAND_GROUP_STRING:
    case COMMAND_GROUP_BITMAP:
    case COMMAND_GROUP_HYPERLOGLOG: return OBJ_STRING;
    case COMMAND_GROUP_LIST: return OBJ_LIST;
    case COMMAND_GROUP_SET: return OBJ_SET;
    case COMMAND_GROUP_SORTED_SET:
    case COMMAND_GROUP_GEO: return OBJ_ZSET;
    case COMMAND_GROUP_HASH: return OBJ_HASH;
    case COMMAND_GROUP_STREAM: return OBJ_STREAM;
    case COMMAND_GROUP_PATH_HASH: return OBJ_PATH_HASH;
    default: return -1;
    }
}

/* Record the clock of an element write, a key TTL write or a write of the full key.
 * An element write or a TTL write never moves the key clock back. */
static void mvccStampElemName(mvccKeyElems *e, sds name, uint64_t ts, const char *tie_break) {
    dictEntry *de = dictFind(e->elems, name);
    if (de == NULL) {
        mvccClock *c = zcalloc(sizeof(*c));
        mvccClockSet(c, ts, tie_break);
        dictAdd(e->elems, name, c);
    } else {
        mvccClockSet(dictGetVal(de), ts, tie_break);
        sdsfree(name);
    }
}

/* The names of the elements that an element write stamps with its clock (mvccStampElementWrite()), for the log of
 * partial writes. Return their number (*elems: free each name and the array), or 0 if the write is not an element write. */
int replicationMMWriteElems(struct serverCommand *cmd, robj **argv, int argc, sds **elems) {
    int first, stride, elem_off, count_pos, n = 0;
    *elems = NULL;
    if (!mvccElementWriteSpec(cmd, argv, argc, &first, &stride, &elem_off, &count_pos)) return 0;
    for (int i = first; i + elem_off < argc; i += stride) n++;
    if (n == 0) return 0;
    *elems = zmalloc(sizeof(sds) * n);
    n = 0;
    for (int i = first; i + elem_off < argc; i += stride) (*elems)[n++] = mvccElemName(cmd, argv[i + elem_off]);
    return n;
}

static void mvccStampElementWrite(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break) {
    int first, stride, elem_off, count_pos;
    int elem_write = mvccElementWriteSpec(cmd, argv, argc, &first, &stride, &elem_off, &count_pos);
    mvccPhElem *ph;
    int nph = elem_write ? 0 : mvccPathHashElems(cmd, argv, argc, &ph);
    mvccKeyElems *e = mvccGetKeyElems(dbid, argv[1], 1);
    if (elem_write || nph) {
        e->type = mvccCommandKeyType(cmd);
        if (mvccClockIsNewer(ts, tie_break, &e->value)) mvccClockSet(&e->value, ts, tie_break);
        if (elem_write)
            for (int i = first; i + elem_off < argc; i += stride) mvccStampElemName(e, mvccElemName(cmd, argv[i + elem_off]), ts, tie_break);
        for (int i = 0; i < nph; i++) mvccStampElemName(e, mvccPathHashElemName(argv[ph[i].path], argv[ph[i].field]), ts, tie_break);
        if (nph) zfree(ph);
    } else {
        mvccClockSet(&e->meta, ts, tie_break);
        e->expire = mvccMetaCommandExpire(cmd, argv, argc);
    }
    if (mvccClockIsNewer(ts, tie_break, &e->key)) {
        mvccSetKeyClockAndTieBreak(dbid, argv[1], ts, tie_break);
        mvccClockSet(&e->key, ts, tie_break);
    }
}

/* Return a payload with only the elements that are newer than their element clock and the reset clock of the key, or NULL if no element is newer.
 * A TTL write of the key is compared with the meta clock. HSETNX becomes HSET: the origin applied it, so it wins as a normal write. */
/* The path hash part of mvccBuildFreshElementPayload(): PHMSET key path FIELDS 1 field value ... of the newer sets,
 * or PHDEL key path field ... of the newer deletes. */
static robj **mvccBuildFreshPathHashPayload(struct serverCommand **cmdp, robj **argv, int argc, mvccKeyElems *e, int dbid, uint64_t ts, const char *tie_break, int *out_argc) {
    mvccPhElem *el;
    int n = mvccPathHashElems(*cmdp, argv, argc, &el);
    int del = (*cmdp)->proc == phdelCommand;
    robj **out = zmalloc(sizeof(robj *) * (del ? 3 + n : 2 + n * 5));
    int o = 0, kept = 0;
    out[o++] = del ? createStringObject("PHDEL", 5) : createStringObject("PHMSET", 6);
    out[o++] = argv[1];
    incrRefCount(argv[1]);
    if (del) {
        out[o++] = argv[2];
        incrRefCount(argv[2]);
    }
    for (int i = 0; i < n; i++) {
        if (e != NULL) {
            sds name = mvccPathHashElemName(argv[el[i].path], argv[el[i].field]);
            dictEntry *de = dictFind(e->elems, name);
            sdsfree(name);
            if (!mvccClockIsNewer(ts, tie_break, de ? dictGetVal(de) : &e->reset) || !mvccClockIsNewer(ts, tie_break, &e->reset)) continue;
        } else if (!mvccKeyIsFresh(dbid, argv[1], ts, tie_break)) {
            continue;
        }
        if (!del) {
            out[o++] = argv[el[i].path];
            out[o++] = createStringObject("FIELDS", 6);
            out[o++] = createStringObjectFromLongLong(1);
            incrRefCount(argv[el[i].path]);
        }
        out[o++] = argv[el[i].field];
        incrRefCount(argv[el[i].field]);
        if (!del) {
            out[o++] = argv[el[i].value];
            incrRefCount(argv[el[i].value]);
        }
        kept++;
    }
    zfree(el);
    if (kept == 0) {
        freeOwnedArgvVector(out, o);
        return NULL;
    }
    *cmdp = lookupCommandByCString(del ? "phdel" : "phmset");
    *out_argc = o;
    return out;
}

/* Return 1 if a TTL write of a key (PEXPIREAT, EXPIREAT, PERSIST) with clock (ts, tie_break) is newer than the last
 * TTL write. The TTL clock is in the element entry of the key, if it has one. Without an entry, it is the key clock. */
static int mvccKeyTTLIsFresh(int dbid, robj *keyobj, uint64_t ts, const char *tie_break) {
    mvccKeyElems *e = mvccGetKeyElems(dbid, keyobj, 0);
    if (e != NULL) return mvccClockIsNewer(ts, tie_break, &e->meta);
    return mvccKeyIsFresh(dbid, keyobj, ts, tie_break);
}

static robj **mvccBuildFreshElementPayload(struct serverCommand **cmdp, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break, int *out_argc) {
    struct serverCommand *cmd = *cmdp;
    *out_argc = 0;
    mvccKeyElems *e = mvccGetKeyElems(dbid, argv[1], 0);
    if (mvccIsKeyMetaCommand(cmd)) {
        if (!mvccKeyTTLIsFresh(dbid, argv[1], ts, tie_break)) return NULL;
        *out_argc = argc;
        return cloneArgvWithRef(argv, argc);
    }
    if (cmd->group == COMMAND_GROUP_PATH_HASH) return mvccBuildFreshPathHashPayload(cmdp, argv, argc, e, dbid, ts, tie_break, out_argc);

    int first, stride, elem_off, count_pos;
    mvccElementWriteSpec(cmd, argv, argc, &first, &stride, &elem_off, &count_pos);
    robj **out = zmalloc(sizeof(robj *) * argc);
    int n = 0;
    for (int i = 0; i < first; i++) {
        out[n] = argv[i];
        incrRefCount(out[n++]);
    }
    int kept = 0;
    for (int i = first; i + stride <= argc; i += stride) {
        if (e != NULL && !mvccClockIsNewer(ts, tie_break, mvccGetElemClock(e, cmd, argv[i + elem_off]))) continue;
        if (e != NULL && !mvccClockIsNewer(ts, tie_break, &e->reset)) continue;
        if (e == NULL && !mvccKeyIsFresh(dbid, argv[1], ts, tie_break)) continue;
        for (int j = 0; j < stride; j++) {
            out[n] = argv[i + j];
            incrRefCount(out[n++]);
        }
        kept++;
    }
    if (kept == 0) {
        freeOwnedArgvVector(out, n);
        return NULL;
    }
    if (count_pos >= 0) {
        decrRefCount(out[count_pos]);
        out[count_pos] = createStringObjectFromLongLong(kept);
    }
    if (cmd->proc == hsetnxCommand) {
        decrRefCount(out[0]);
        out[0] = createStringObject("HSET", 4);
        *cmdp = lookupCommandByCString("hset");
    }
    if (cmd->proc == xaddCommand) {
        int nf = (argc - first - 1) / 2;
        robj **x = zmalloc(sizeof(robj *) * (4 + nf * 2));
        x[0] = createStringObject("MVCCXADD", 8);
        x[1] = argv[1];
        incrRefCount(x[1]);
        sds idname = mvccElemName(cmd, argv[first]);
        x[2] = createObject(OBJ_STRING, idname);
        x[3] = createStringObjectFromLongLong(nf);
        for (int j = 0; j < nf * 2; j++) {
            x[4 + j] = argv[first + 1 + j];
            incrRefCount(x[4 + j]);
        }
        freeOwnedArgvVector(out, n);
        *cmdp = lookupCommandByCString("mvccxadd");
        *out_argc = 4 + nf * 2;
        return x;
    }
    *out_argc = n;
    return out;
}

/* Run a command on behalf of the replay path. argv is owned by the call. AOF gets the command, the replicas do not.
 * Commands expect string arguments, as from the network, so an integer-encoded argument is decoded first. */
static void mvccExecLocal(int dbid, robj **argv, int argc) {
    for (int i = 0; i < argc; i++) {
        if (sdsEncodedObject(argv[i])) continue;
        robj *decoded = getDecodedObject(argv[i]);
        decrRefCount(argv[i]);
        argv[i] = decoded;
    }
    struct serverCommand *cmd = lookupCommand(argv, argc);
    client *c = cmd ? createClient(NULL) : NULL;
    if (c == NULL) {
        freeOwnedArgvVector(argv, argc);
        return;
    }
    c->raw_flag1 = 0;
    c->raw_flag2 = 0;
    c->flag.fake = 1;
    c->flag.deny_blocking = 1;
    selectDb(c, dbid);
    c->argc = argc;
    c->argv = argv;
    c->argv_len = argc;
    c->cmd = c->lastcmd = c->realcmd = cmd;
    server.rreplay_exec_depth++;
    call(c, mvccReplayCallFlags(c));
    server.rreplay_exec_depth--;
    freeClient(c);
}

/* The number of arguments of the element at argv[j] of a command of a collection merge (mvccMergeCollection()): a field
 * and a value (HSET), a score and a member (ZADD), an ID, a count and the fields (MVCCXADD), else one. */
static int mvccMergeElemArgs(robj **argv, int argc, int j) {
    const char *name = objectGetVal(argv[0]);
    if (!strcasecmp(name, "HSET") || !strcasecmp(name, "ZADD")) return j + 1 < argc ? 2 : 0;
    if (!strcasecmp(name, "PHMSET")) {
        long long nf;
        if (j + 2 >= argc || getLongLongFromObject(argv[j + 2], &nf) != C_OK || nf <= 0 || nf > (argc - j - 3) / 2) return 0;
        return 3 + (int)nf * 2;
    }
    if (!strcasecmp(name, "MVCCXADD")) {
        long long nf;
        if (j + 1 >= argc || getLongLongFromObject(argv[j + 1], &nf) != C_OK || nf < 0 || nf > (argc - j - 2) / 2) return 0;
        return 2 + (int)nf * 2;
    }
    return 1;
}

/* Run a command of a collection merge as commands of at most MVCC_MERGE_BATCH elements each, with the same command
 * name and key: the elements are independent, so the result is the same. Between two commands a merge processes events
 * (replicationMMMergeYield()). argv is owned by the call. */
static void mvccExecLocalBatched(int dbid, robj **argv, int argc) {
    int j = 2;
    while (j < argc) {
        int start = j, n = 0;
        while (j < argc && n < MVCC_MERGE_BATCH) {
            int w = mvccMergeElemArgs(argv, argc, j);
            if (w == 0) {
                j = argc;
                break;
            }
            j += w;
            n++;
        }
        if (j > argc) j = argc;
        robj **part = zmalloc(sizeof(robj *) * (2 + j - start));
        part[0] = argv[0];
        part[1] = argv[1];
        incrRefCount(part[0]);
        incrRefCount(part[1]);
        memcpy(part + 2, argv + start, sizeof(robj *) * (j - start));
        mvccExecLocal(dbid, part, 2 + j - start);
        replicationMMMergeYield(n);
    }
    decrRefCount(argv[0]);
    decrRefCount(argv[1]);
    zfree(argv);
}

uint64_t replicationMMNextLocalClock(void) {
    return mvccNextLocalClock();
}

void replicationMMExecLocal(int dbid, robj **argv, int argc) {
    mvccExecLocal(dbid, argv, argc);
}

/* The clock of the last write of the full key: its key clock, or a newer flush clock (tie-break "~", see mmListFlushed()). */
uint64_t replicationMMKeyResetClock(int dbid, robj *keyobj, const char **tie_break) {
    uint64_t own = mvccGetOwnKeyClock(dbid, keyobj);
    uint64_t ts = mvccGetKeyClock(dbid, keyobj);
    *tie_break = ts > own ? "~" : mvccGetKeyTieBreak(dbid, keyobj);
    return ts;
}

/* Return 1 if a partial write of a target (spec 017) is newer than the last full write of the target: for a string key
 * (elem NULL) the value clock and the reset clock (an expire), for a hash field or a sorted set member its element clock
 * and the reset clock. */
int replicationMMOpIsFresh(int dbid, robj *keyobj, sds elem, uint64_t ts, const char *tie_break) {
    mvccKeyElems *e = mvccGetKeyElems(dbid, keyobj, 0);
    if (elem == NULL || e == NULL) return mvccKeyIsFresh(dbid, keyobj, ts, tie_break) && (e == NULL || mvccClockIsNewer(ts, tie_break, &e->reset));
    dictEntry *de = dictFind(e->elems, elem);
    if (de && !mvccClockIsNewer(ts, tie_break, dictGetVal(de))) return 0;
    return mvccClockIsNewer(ts, tie_break, &e->reset);
}

static robj **mvccArgv(int argc, const char *name, robj *key) {
    robj **argv = zmalloc(sizeof(robj *) * argc);
    argv[0] = createStringObject(name, strlen(name));
    argv[1] = key;
    incrRefCount(key);
    return argv;
}

/* The value of path hash element name (pathHashElemName()) in o, or NULL. */
static robj *mvccPathHashReadElem(robj *o, sds name) {
    const char *path, *field;
    size_t plen, flen;
    if (pathHashElemSplit(name, sdslen(name), &path, &plen, &field, &flen) != C_OK) return NULL;
    robj *payload = pathHashTypeGetPayload(o, path, plen);
    if (payload == NULL) return NULL;
    unsigned char *vstr = NULL;
    unsigned int vlen = 0;
    long long vll = 0, expiry = EXPIRY_NONE;
    sds f = sdsnewlen(field, flen);
    int found = hashTypeGetValue(payload, f, &vstr, &vlen, &vll, &expiry) == C_OK;
    sdsfree(f);
    if (!found) return NULL;
    return vstr ? createStringObject((char *)vstr, vlen) : createStringObjectFromLongLong(vll);
}

/* Add "path FIELDS 1 field value" of path hash element name to a PHMSET argv. value is owned by the call. */
static int mvccPathHashArgvAdd(robj **argv, int argc, sds name, robj *value) {
    const char *path, *field;
    size_t plen, flen;
    if (pathHashElemSplit(name, sdslen(name), &path, &plen, &field, &flen) != C_OK) {
        decrRefCount(value);
        return argc;
    }
    argv[argc++] = createStringObject(path, plen);
    argv[argc++] = createStringObject("FIELDS", 6);
    argv[argc++] = createStringObjectFromLongLong(1);
    argv[argc++] = createStringObject(field, flen);
    argv[argc++] = value;
    return argc;
}

static int mvccSdsCompare(const void *a, const void *b) {
    return sdscmp(*(const sds *)a, *(const sds *)b);
}

/* Remove the path hash elements names[0..n) of a key: PHDEL key path field ... for each path, at most MVCC_MERGE_BATCH
 * fields for each command. The names of one path are adjacent after the sort. The names are owned by the call. */
static void mvccPathHashExecDeletes(int dbid, robj *keyobj, sds *names, int n) {
    qsort(names, n, sizeof(sds), mvccSdsCompare);
    robj **argv = NULL;
    int argc = 0;
    const char *cur = NULL;
    size_t cur_len = 0;
    for (int i = 0; i <= n; i++) {
        const char *path = NULL, *field = NULL;
        size_t plen = 0, flen = 0;
        int ok = i < n && pathHashElemSplit(names[i], sdslen(names[i]), &path, &plen, &field, &flen) == C_OK;
        int same = ok && argv != NULL && plen == cur_len && !memcmp(path, cur, plen) && argc < 3 + MVCC_MERGE_BATCH;
        if (argv != NULL && (i == n || (ok && !same))) {
            mvccExecLocal(dbid, argv, argc);
            replicationMMMergeYield(argc - 3);
            argv = NULL;
        }
        if (!ok) continue;
        if (argv == NULL) {
            argv = mvccArgv(3 + MVCC_MERGE_BATCH, "PHDEL", keyobj);
            argv[2] = createStringObject(path, plen);
            argc = 3;
            cur = path;
            cur_len = plen;
        }
        argv[argc++] = createStringObject(field, flen);
    }
    for (int i = 0; i < n; i++) sdsfree(names[i]);
}

/* Add the element names of path hash o to names. */
static void mvccPathHashAddNames(dict *names, robj *o) {
    raxIterator ri;
    raxStart(&ri, ((pathHashObject *)objectGetVal(o))->index);
    raxSeek(&ri, "^", NULL, 0);
    while (raxNext(&ri)) {
        hashTypeIterator hi;
        hashTypeInitIterator(ri.data, &hi);
        while (hashTypeNext(&hi) != C_ERR) {
            replicationMMMergeYield(1);
            sds f = hashTypeCurrentObjectNewSds(&hi, OBJ_HASH_FIELD);
            sds name = pathHashElemName((char *)ri.key, ri.key_len, f, sdslen(f));
            if (dictFind(names, name) == NULL)
                dictAdd(names, name, NULL);
            else
                sdsfree(name);
            sdsfree(f);
        }
        hashTypeResetIterator(&hi);
    }
    raxStop(&ri);
}

/* Apply an old delete (clock ts) to stream o in place: XDEL of each entry that has no element clock newer than ts, XGROUP
 * DESTROY of each consumer group that this node did not make after ts (a group without a clock came with the value of the
 * key, so it is older), and PERSIST of a TTL that is not newer. A group that stays keeps its PEL, also for removed
 * entries (as after XDEL). If no entry and no element 0-0 (the key of an XGROUP CREATE) is newer than ts, the key goes:
 * a group can then not be newer, because its XGROUP CREATE also wrote the element 0-0 after its group clock. */
static void mvccStreamApplyOldDelete(int dbid, robj *keyobj, robj *o, mvccKeyElems *e, uint64_t ts, const char *tie_break, int keep_ttl) {
    stream *s = objectGetVal(o);
    sds zero = sdsnew("0-0");
    int kept = dictFind(e->elems, zero) != NULL;
    sdsfree(zero);
    robj **del = mvccArgv(2 + (int)s->length, "XDEL", keyobj);
    int del_argc = 2;
    streamIterator si;
    streamID id;
    int64_t numfields;
    streamIteratorStart(&si, s, NULL, NULL, 0);
    while (streamIteratorGetID(&si, &id, &numfields)) {
        sds name = createStreamIDString(&id);
        if (dictFind(e->elems, name) != NULL) {
            kept = 1;
            sdsfree(name);
        } else {
            del[del_argc++] = createObject(OBJ_STRING, name);
        }
        while (numfields--) {
            unsigned char *f, *v;
            int64_t flen, vlen;
            streamIteratorGetField(&si, &f, &v, &flen, &vlen);
        }
    }
    streamIteratorStop(&si);
    if (!kept) {
        freeOwnedArgvVector(del, del_argc);
        mvccGroupClocksRelease(e);
        mvccExecLocal(dbid, mvccArgv(2, "DEL", keyobj), 2);
        return;
    }
    list *gone = listCreate();
    if (s->cgroups) {
        raxIterator ri;
        raxStart(&ri, s->cgroups);
        raxSeek(&ri, "^", NULL, 0);
        while (raxNext(&ri)) {
            sds name = sdsnewlen(ri.key, ri.key_len);
            dictEntry *ge = e->groups ? dictFind(e->groups, name) : NULL;
            mvccClock *gc = ge ? dictGetVal(ge) : NULL;
            if (gc && mvccClockIsNewer(gc->ts, gc->tie_break, &(mvccClock){ts, (char *)tie_break}))
                sdsfree(name);
            else
                listAddNodeTail(gone, name);
        }
        raxStop(&ri);
    }
    if (del_argc > 2)
        mvccExecLocal(dbid, del, del_argc);
    else
        freeOwnedArgvVector(del, del_argc);
    listIter li;
    listNode *ln;
    listRewind(gone, &li);
    while ((ln = listNext(&li)) != NULL) {
        sds name = listNodeValue(ln);
        robj **x = mvccArgv(4, "XGROUP", keyobj);
        decrRefCount(x[1]);
        x[1] = createStringObject("DESTROY", 7);
        x[2] = keyobj;
        incrRefCount(keyobj);
        x[3] = createObject(OBJ_STRING, name);
        mvccGroupClockSet(e, name, 0, NULL);
        mvccExecLocal(dbid, x, 4);
    }
    listRelease(gone);
    if (!keep_ttl && getExpire(createDatabaseIfNeeded(dbid), keyobj) != -1) mvccExecLocal(dbid, mvccArgv(2, "PERSIST", keyobj), 2);
}

/* Apply an old delete of the full key (DEL or a flush, clock ts) to a hash, set, sorted set or stream that has newer element writes.
 * Elements that are not newer than ts go. Newer elements, with their values and field TTLs, stay. The key TTL stays only if it is newer than ts.
 * A stream gets it in place (mvccStreamApplyOldDelete()): its consumer groups that are newer than ts stay. A list key gets it as
 * LISTOP RESET (mmListApplyOldDelete()). A list that a frame of a node without list IDs changed gets the full-value repair.
 * Return 1 if the delete changed the key or its clocks (the reset clock is the clock of the delete), 0 if it changed nothing. */
static int mvccApplyOldKeyDelete(int dbid, robj *keyobj, uint64_t ts, const char *tie_break) {
    serverDb *db = createDatabaseIfNeeded(dbid);
    robj *o = lookupKeyReadWithFlags(db, keyobj, LOOKUP_NOEFFECTS);
    int native = o && o->type == OBJ_LIST && mmListIsNative(dbid, keyobj);
    if ((o == NULL || o->type == OBJ_LIST) && !native && mmListApplyOldDelete(dbid, keyobj, ts, tie_break)) mvccMarkKey(dbid, keyobj);
    o = lookupKeyReadWithFlags(db, keyobj, LOOKUP_NOEFFECTS);
    mvccKeyElems *e = mvccGetKeyElems(dbid, keyobj, 0);
    if (e == NULL || !mvccClockIsNewer(ts, tie_break, &e->reset)) return 0;
    mvccMarkKey(dbid, keyobj);
    if (native) {
        mvccRepairSequenceKey(dbid, keyobj);
        return 1;
    }
    if (o && o->type == OBJ_LIST) {
        mvccClockSet(&e->reset, ts, tie_break);
        if (mvccClockIsNewer(ts, tie_break, &e->value)) mvccClockSet(&e->value, ts, tie_break);
        if (mvccClockIsNewer(ts, tie_break, &e->meta)) {
            if (dbFind(db, objectGetVal(keyobj)) && getExpire(db, keyobj) != -1) mvccExecLocal(dbid, mvccArgv(2, "PERSIST", keyobj), 2);
            mvccClockSet(&e->meta, ts, tie_break);
            e->expire = -1;
        }
        return 1;
    }
    if (o != NULL && o->type != OBJ_HASH && o->type != OBJ_SET && o->type != OBJ_ZSET && o->type != OBJ_STREAM && o->type != OBJ_PATH_HASH) return 0;

    int type = o ? o->type : OBJ_HASH;
    long long key_expire = o ? getExpire(db, keyobj) : -1;
    int ttl_newer = mvccClockIsNewer(e->meta.ts, e->meta.tie_break, &(mvccClock){ts, (char *)tie_break});
    int keep_ttl = key_expire != -1 && ttl_newer;
    unsigned long max = dictSize(e->elems);
    robj **add = mvccArgv(2 + max * 5, type == OBJ_PATH_HASH ? "PHMSET" : (type == OBJ_HASH ? "HSET" : (type == OBJ_SET ? "SADD" : "ZADD")), keyobj);
    int add_argc = 2;
    list *field_ttls = listCreate();

    dictIterator *di = dictGetSafeIterator(e->elems);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds name = dictGetKey(de);
        mvccClock *c = dictGetVal(de);
        if (!mvccClockIsNewer(c->ts, c->tie_break, &(mvccClock){ts, (char *)tie_break})) {
            dictDelete(e->elems, name);
            continue;
        }
        if (o == NULL || type == OBJ_STREAM) continue;
        if (type == OBJ_PATH_HASH) {
            robj *v = mvccPathHashReadElem(o, name);
            if (v) add_argc = mvccPathHashArgvAdd(add, add_argc, name, v);
        } else if (type == OBJ_HASH) {
            unsigned char *vstr = NULL;
            unsigned int vlen = 0;
            long long vll = 0, expiry = EXPIRY_NONE;
            if (hashTypeGetValue(o, name, &vstr, &vlen, &vll, &expiry) == C_ERR) continue;
            add[add_argc++] = createStringObject(name, sdslen(name));
            add[add_argc++] = vstr ? createStringObject((char *)vstr, vlen) : createStringObjectFromLongLong(vll);
            if (expiry != EXPIRY_NONE) {
                robj **ttl = mvccArgv(6, "HPEXPIREAT", keyobj);
                ttl[2] = createStringObjectFromLongLong(expiry);
                ttl[3] = createStringObject("FIELDS", 6);
                ttl[4] = createStringObjectFromLongLong(1);
                ttl[5] = createStringObject(name, sdslen(name));
                listAddNodeTail(field_ttls, ttl);
            }
        } else if (type == OBJ_SET) {
            if (!setTypeIsMember(o, name)) continue;
            add[add_argc++] = createStringObject(name, sdslen(name));
        } else {
            double score;
            if (zsetScore(o, name, &score) == C_ERR) continue;
            add[add_argc++] = createStringObjectFromLongDouble(score, 0);
            add[add_argc++] = createStringObject(name, sdslen(name));
        }
    }
    dictReleaseIterator(di);

    if (o != NULL && type == OBJ_STREAM) {
        mvccStreamApplyOldDelete(dbid, keyobj, o, e, ts, tie_break, keep_ttl);
    } else if (o != NULL) {
        int kept = 0;
        mvccExecLocal(dbid, mvccArgv(2, "DEL", keyobj), 2);
        if (add_argc > 2) {
            mvccExecLocal(dbid, add, add_argc);
            add = NULL;
            kept = 1;
        }
        listIter li;
        listNode *ln;
        listRewind(field_ttls, &li);
        while ((ln = listNext(&li)) != NULL) mvccExecLocal(dbid, listNodeValue(ln), 6);
        if (keep_ttl && kept) {
            robj **ttl = mvccArgv(3, "PEXPIREAT", keyobj);
            ttl[2] = createStringObjectFromLongLong(key_expire);
            mvccExecLocal(dbid, ttl, 3);
        }
    } else {
        listIter li;
        listNode *ln;
        listRewind(field_ttls, &li);
        while ((ln = listNext(&li)) != NULL) freeOwnedArgvVector(listNodeValue(ln), 6);
    }
    if (add) freeOwnedArgvVector(add, add_argc);
    listRelease(field_ttls);

    mvccClockSet(&e->reset, ts, tie_break);
    if (mvccClockIsNewer(ts, tie_break, &e->value)) mvccClockSet(&e->value, ts, tie_break);
    if (!ttl_newer) {
        mvccClockSet(&e->meta, ts, tie_break);
        e->expire = -1;
    }
    return 1;
}

/* DEL and UNLINK with LWW for each key. A key that is newer than the delete stays, but its element writes that are older than the delete go.
 * A fresh delete of a list key that this node does not have (a delete of another node came first) is a reset of the
 * list state: a list insert that is older than the delete and comes later does not make the key again.
 * *changed is 1 if the old delete of a key that is not fresh changed it (mvccApplyOldKeyDelete()). */
static robj **mvccBuildFreshDeletePayload(robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break, int *out_argc, int *changed) {
    robj **out = zmalloc(sizeof(robj *) * argc);
    out[0] = argv[0];
    incrRefCount(out[0]);
    int n = 1;
    *changed = 0;
    serverDb *db = createDatabaseIfNeeded(dbid);
    for (int i = 1; i < argc; i++) {
        if (mvccKeyIsFresh(dbid, argv[i], ts, tie_break)) {
            if (dbFind(db, objectGetVal(argv[i])) == NULL) mmListApplyOldDelete(dbid, argv[i], ts, tie_break);
            out[n] = argv[i];
            incrRefCount(out[n++]);
        } else if (mvccApplyOldKeyDelete(dbid, argv[i], ts, tie_break)) {
            *changed = 1;
        }
    }
    *out_argc = n;
    if (n > 1) return out;
    freeOwnedArgvVector(out, n);
    *out_argc = 0;
    return NULL;
}

static int mvccIsElementWrite(struct serverCommand *cmd, robj **argv, int argc, int dbid) {
    int first, stride, elem_off, count_pos;
    if (argc < 2 || dbid < 0) return 0;
    if (mvccElementWriteSpec(cmd, argv, argc, &first, &stride, &elem_off, &count_pos)) return 1;
    mvccPhElem *ph;
    if (mvccPathHashElems(cmd, argv, argc, &ph)) {
        zfree(ph);
        return 1;
    }
    return mvccIsKeyMetaCommand(cmd);
}

/* After a flush with clock ts: remove element clocks of keys that the flush removed, and apply the flush to newer keys as an old DEL. */
static void mvccFlushKeyElems(int dbid, uint64_t ts, list *survivors, const unsigned char *slots) {
    if (server.mvcc_key_elems == NULL) return;
    dictIterator *di = dictGetSafeIterator(server.mvcc_key_elems);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds mvcc_key = dictGetKey(de);
        mvccKeyElems *e = dictGetVal(de);
        uint64_t dbid_be;
        memcpy(&dbid_be, mvcc_key, sizeof(dbid_be));
        if (dbid >= 0 && ntohu64(dbid_be) != (uint64_t)dbid) continue;
        if (slots) {
            int slot = mvccComposedKeySlot(mvcc_key);
            if (!(slots[slot / 8] & (1 << (slot % 8)))) continue;
        }
        if (e->key.ts <= ts) dictDelete(server.mvcc_key_elems, mvcc_key);
    }
    dictReleaseIterator(di);
    if (survivors == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(survivors, &li);
    while ((ln = listNext(&li)) != NULL) {
        robj *keyobj = listNodeValue(ln);
        mvccApplyOldKeyDelete(dbid, keyobj, ts, NULL);
    }
}

/* A key expired on this node at its absolute TTL (when, in ms).
 * Element writes, TTL writes and partial writes of a string (replicationMMOpIsFresh()) that are older than the expire were
 * for the expired key, so the reset clock becomes the clock of the expire (mmExpireClock()). For a key that is not a
 * string the TTL register also gets the clock of the expire with no TTL: a TTL write older than the expire is for the
 * expired key, and a key that a later write makes has no TTL from it. A write of another type that replaces a key also
 * sets the reset clock, but keeps the TTL (it is not a delete). */
void replicationMVCCKeyExpired(int dbid, robj *keyobj, long long when) {
    if (when < 0 || dbid < 0) return;
    robj *o = sdsEncodedObject(keyobj) ? dbFind(createDatabaseIfNeeded(dbid), objectGetVal(keyobj)) : NULL;
    if (o == NULL) return;
    uint64_t ts = mmExpireClock(when);
    if (o->type == OBJ_STRING) {
        if (mvccGcPassed(ts) || !mvccRaiseReset(dbid, keyobj, ts)) return;
        mvccMarkKey(dbid, keyobj);
        sds mk = mvccComposeKey(dbid, keyobj);
        robj *argv[4] = {createStringObject("MVCCSTATE", 9), createStringObject("RESET", 5), createObject(OBJ_STRING, mk), createStringObjectFromLongLong((long long)ts)};
        alsoPropagate(-1, argv, 4, PROPAGATE_MM_LOCAL, -1);
        for (int i = 0; i < 4; i++) decrRefCount(argv[i]);
        return;
    }
    mvccKeyElems *e = mvccGetKeyElems(dbid, keyobj, 1);
    if (ts > e->reset.ts) mvccClockSet(&e->reset, ts, NULL);
    if (mvccClockIsNewer(ts, NULL, &e->meta)) {
        mvccClockSet(&e->meta, ts, NULL);
        e->expire = -1;
    }
}

/* The expire of this node deleted the key (its absolute TTL was when, in ms). The expire is a delete at the clock of the
 * expire with the empty tie-break (mmExpireClock()): the key clock gets the clock of the delete that a peer applies for
 * the MMEXPIRED of another node. So all nodes keep the same key clock, also when only some of them get an MMEXPIRED. */
void replicationMVCCKeyExpireDeleted(int dbid, robj *keyobj, long long when) {
    if (when < 0 || dbid < 0) return;
    uint64_t ts = mmExpireClock(when);
    if (!mvccKeyIsFresh(dbid, keyobj, ts, "")) return;
    robj *argv[2] = {shared.del, keyobj};
    mvccStampCommandKeys(lookupCommand(argv, 2), argv, 2, dbid, ts, "");
}

/* Send an expire of this node (the key reached its absolute TTL when, in ms) to the peers as an MMEXPIRED frame, so that
 * each node deletes the key at the clock of the expire (mmExpireClock()). A node can expire a key before a TTL write of
 * a peer that is older than the expire arrives (a TTL write that makes the TTL later): without the frame the peers keep
 * the key, and the later writes of each node go to keys with other elements. No frame if this node applied all frames of
 * each origin up to the expire (a closed mesh): each node then has the same TTL and expires the key at the same time.
 * No frame for an MMEXPIRED of a peer that this node applies as its own expire at the same time. */
void replicationMMExpireSend(int dbid, robj *keyobj, long long when) {
    if (when < 0 || dbid < 0 || !server.active_replica || !server.multi_master || server.mm_expire_same_when == when) return;
    if (mmOriginProgressMeshIsClosed() && mmOriginProgressLocalMin() >= mmExpireClock(when)) {
        server.mm_expire_skipped++;
        return;
    }
    robj *argv[3] = {createStringObject("MMEXPIRED", 9), keyobj, createStringObjectFromLongLong(when)};
    incrRefCount(keyobj);
    replicationFeedPrimaryWithRReplay(dbid, argv, 3);
    for (int i = 0; i < 3; i++) decrRefCount(argv[i]);
    server.mm_expire_sent++;
}

/* Raise the reset clock of a key to ts. Return 1 if it changed. */
static int mvccRaiseReset(int dbid, robj *keyobj, uint64_t ts) {
    mvccKeyElems *e = mvccGetKeyElems(dbid, keyobj, 1);
    if (ts <= e->reset.ts) return 0;
    mvccClockSet(&e->reset, ts, NULL);
    return 1;
}

typedef struct mvccGcScan {
    uint64_t cutoff;
    list *victims;
    uint64_t age_cutoff;
    const uint64_t *slot_cutoffs;
    int count_only;
    unsigned long long found;
} mvccGcScan;

/* The time limit of the GC scans on each call of replicationMVCCGcCron(), in percent of the period of serverCron(). */
#define MVCC_GC_CYCLE_TIME_PERC 5

/* The state of the incremental GC. replicationMVCCTombstoneCron() sets the cutoffs each second.
 * replicationMVCCGcCron() scans the tables on each call of serverCron(), in the time limit.
 * clock_found: the tombstones that the current scan of the key clocks found (removed, or counted during a pause).
 * clock_last_found: the last full scan of the key clocks found tombstones. */
static struct {
    int active;
    uint64_t cutoff;
    uint64_t age_cutoff;
    const uint64_t *slot_cutoffs;
    unsigned long clock_cursor;
    unsigned long elems_cursor;
    unsigned long long clock_found;
    int clock_last_found;
    unsigned long long clock_scans;
} mvcc_gc;

/* Return 1 if the GC cutoff is at or after ts: no frame that is older than ts can arrive. */
static int mvccGcPassed(uint64_t ts) {
    return mvcc_gc.active && ts <= mvcc_gc.cutoff;
}

/* Return 1 if the key clock GC has work: the current or the last full scan found tombstones that it removes, or that
 * it cannot remove during a pause. The digest of the node then changes without new frames, and a peer that processed
 * the same frames can have a different digest for some time (mmDigestCompare()). */
int mvccGcBusy(void) {
    return mvcc_gc.clock_found > 0 || mvcc_gc.clock_last_found;
}

/* The number of full scans of the key clock table by the GC. */
unsigned long long mvccGcKeyClockScans(void) {
    return mvcc_gc.clock_scans;
}

static int mvccComposedKeyExists(sds mvcc_key) {
    if (sdslen(mvcc_key) < sizeof(uint64_t)) return 0;
    uint64_t dbid_be;
    memcpy(&dbid_be, mvcc_key, sizeof(dbid_be));
    uint64_t dbid = ntohu64(dbid_be);
    if (dbid >= (uint64_t)server.dbnum) return 0;
    sds name = sdsnewlen(mvcc_key + sizeof(uint64_t), sdslen(mvcc_key) - sizeof(uint64_t));
    int exists = server.db[dbid] != NULL && dbFind(server.db[dbid], name) != NULL;
    sdsfree(name);
    return exists;
}

static void mvccGcKeyClockScan(void *privdata, void *entry) {
    const dictEntry *de = entry;
    mvccGcScan *gc = privdata;
    uint64_t *clockp = dictGetVal(de);
    sds mvcc_key = dictGetKey(de);
    uint64_t cutoff = gc->cutoff;
    if (gc->slot_cutoffs) {
        cutoff = gc->slot_cutoffs[mvccComposedKeySlot(mvcc_key)];
        if (gc->age_cutoff > cutoff) cutoff = gc->age_cutoff;
    }
    if (clockp == NULL || *clockp >= cutoff || mvccComposedKeyExists(mvcc_key)) return;
    gc->found++;
    if (!gc->count_only) listAddNodeTail(gc->victims, sdsdup(mvcc_key));
}

static void mvccGcKeyElemsScan(void *privdata, void *entry) {
    const dictEntry *de = entry;
    mvccGcScan *gc = privdata;
    mvccKeyElems *e = dictGetVal(de);
    sds mvcc_key = dictGetKey(de);
    if (e->key.ts < gc->cutoff) {
        listAddNodeTail(gc->victims, sdsdup(mvcc_key));
        return;
    }
    dictIterator *di = dictGetSafeIterator(e->elems);
    dictEntry *ede;
    while ((ede = dictNext(di)) != NULL) {
        mvccClock *c = dictGetVal(ede);
        if (c->ts >= gc->cutoff) continue;
        mvccMarkComposed(mvcc_key);
        mvccGcMarkForReplicas(mvcc_key);
        if (c->ts > e->reset.ts) mvccClockSet(&e->reset, c->ts, c->tie_break);
        dictDelete(e->elems, dictGetKey(ede));
    }
    dictReleaseIterator(di);
}

/* Scan the table d from cursor until the end of the table or the deadline (ustime()), then remove the victims (not if
 * gc->count_only). Return the next cursor, 0 at the end of a full scan. */
static unsigned long mvccGcScanStep(dict *d, unsigned long cursor, hashtableScanFunction fn, mvccGcScan *scan, long long deadline, dict *also1, dict *also2) {
    mvccGcScan gc = *scan;
    gc.victims = listCreate();
    gc.found = 0;
    for (unsigned long i = 1;; i++) {
        cursor = hashtableScan(d, cursor, fn, &gc);
        if (cursor == 0 || ((i & 15) == 0 && ustime() >= deadline)) break;
    }
    scan->found = gc.found;
    listIter li;
    listNode *ln;
    listRewind(gc.victims, &li);
    while ((ln = listNext(&li)) != NULL) {
        sds mvcc_key = listNodeValue(ln);
        mvccMarkComposed(mvcc_key);
        mvccGcMarkForReplicas(mvcc_key);
        if (d == server.mvcc_key_clock) mvccDigestToggle(mvcc_key, mvccDigestEntry(mvcc_key));
        dictDelete(d, mvcc_key);
        if (also1) dictDelete(also1, mvcc_key);
        if (also2) dictDelete(also2, mvcc_key);
        sdsfree(mvcc_key);
    }
    listRelease(gc.victims);
    return cursor;
}

/* One step of the scan of the key clocks, and the busy state of mvccGcBusy(). */
static void mvccGcKeyClockStep(int count_only, long long deadline) {
    mvccGcScan scan = {mvcc_gc.cutoff, NULL, mvcc_gc.age_cutoff, mvcc_gc.slot_cutoffs, count_only, 0};
    mvcc_gc.clock_cursor = mvccGcScanStep(server.mvcc_key_clock, mvcc_gc.clock_cursor, mvccGcKeyClockScan, &scan, deadline,
                                          server.mvcc_key_tie_break, server.mvcc_key_elems);
    mvcc_gc.clock_found += scan.found;
    if (mvcc_gc.clock_cursor != 0) return;
    mvcc_gc.clock_last_found = mvcc_gc.clock_found > 0;
    mvcc_gc.clock_found = 0;
    mvcc_gc.clock_scans++;
}

/* Clear the GC state: multi-master is off, or no cutoff is known. */
static void mvccGcReset(void) {
    mvcc_gc.active = 0;
    mvcc_gc.clock_cursor = 0;
    mvcc_gc.elems_cursor = 0;
    mvcc_gc.clock_found = 0;
    mvcc_gc.clock_last_found = 0;
}

/* Fold the partial write logs above their limit (mmOpsFold()), not during a pause of the replication.
 * Scan the MVCC tables with the cutoffs of replicationMVCCTombstoneCron(), on each call of serverCron(), in a time limit
 * of MVCC_GC_CYCLE_TIME_PERC percent of its period, one third for each table (key clocks, element clocks, list state).
 * A full scan of a large table so takes some seconds, not hours. During a pause (DEBUG MM-GC-PAUSE, a pause of the
 * replication in cluster mode) only the key clocks are scanned, and their tombstones are only counted: mvccGcBusy()
 * stays 1 while the pause keeps tombstones that a peer can remove. A replica removes the log entries of an OPSGC of
 * its primary here too (mmOpsGcCron()). */
void replicationMVCCGcCron(void) {
    long long budget = (long long)MVCC_GC_CYCLE_TIME_PERC * 1000000 / server.hz / 100 / 3;
    if (budget < 1) budget = 1;
    mmOpsGcCron(ustime() + budget);
    if (!server.active_replica || !server.multi_master) return;
    if (!isPausedActions(PAUSE_ACTION_REPLICA)) mmOpsFold(ustime() + budget);
    if (!mvcc_gc.active) return;
    int count_only = server.debug_mm_gc_pause || (server.cluster_enabled && isPausedActions(PAUSE_ACTION_REPLICA));
    if (server.mvcc_key_clock) mvccGcKeyClockStep(count_only, ustime() + budget);
    if (count_only) return;
    if (server.mvcc_key_elems) {
        mvccGcScan scan = {mvcc_gc.cutoff, NULL, 0, NULL, 0, 0};
        mvcc_gc.elems_cursor = mvccGcScanStep(server.mvcc_key_elems, mvcc_gc.elems_cursor, mvccGcKeyElemsScan, &scan,
                                              ustime() + budget, NULL, NULL);
    }
    if (mmListGc(mvcc_gc.cutoff, ustime() + budget)) mvccListGcFeedReplicas(mvcc_gc.cutoff, "LISTGC");
    if (mmOpsGc(mvcc_gc.cutoff, ustime() + budget)) mvccListGcFeedReplicas(mvcc_gc.cutoff, "OPSGC");
    mvccGcFeedReplicas();
    replicationMMSlotExportFeed();
}

/* Set the cutoffs of the MVCC GC each second (replicationMVCCGcCron() removes the old state):
 * - the clock of a key that does not exist (the tombstone of a DEL or an expire)
 * - the element entry of a key with an older key clock: each frame that can arrive is newer than all its clocks
 * - the element clocks of a key: the reset clock gets the newest removed clock, so older element writes are still rejected
 * The cutoff is the higher of:
 * - the progress clock (mmOriginProgressSafeClock() in a closed mesh, mmCoverSafeClock() in each topology): no frame with an
 *   older clock can arrive, so this is always safe
 * - now - mvcc-tombstone-max-age: a frame that arrives later than this age after its write can change data that a newer write deleted
 * In cluster mode the progress clock comes only from heartbeats (mmClusterHeartbeatClock()), and there is no cover.
 * Multi-master is not active on a replica in cluster mode, so a replica does not remove state itself: the primary sends
 * the new state of each changed key to its replicas (mvccGcFeedReplicas()), and does not remove state during a pause of
 * the replication (a manual failover): the replica must have the same state when it becomes the primary.
 * DEBUG MM-GC-PAUSE 1 stops the removal (tests that count the MVCC state); the progress clock still moves. */
void replicationMVCCTombstoneCron(void) {
    if (!server.active_replica || !server.multi_master) {
        server.mvcc_gc_progress_clock = 0;
        mvccGcReset();
        return;
    }
    mvccSlotStateCron();
    long long now = ustime();
    uint64_t cutoff = 0;
    if (server.mvcc_tombstone_max_age > 0 && server.mvcc_tombstone_max_age < now / 1000000)
        cutoff = (uint64_t)(now - server.mvcc_tombstone_max_age * 1000000);
    uint64_t age_cutoff = cutoff;
    server.mvcc_gc_progress_clock = mmOriginProgressSafeClock();
    mm_cover.safe = server.cluster_enabled ? 0 : mmCoverSafeClock();
    if (mm_cover.safe > server.mvcc_gc_progress_clock) server.mvcc_gc_progress_clock = mm_cover.safe;
    if (server.mvcc_gc_progress_clock > cutoff) cutoff = server.mvcc_gc_progress_clock;
    if (cutoff == 0) {
        mvccGcReset();
        return;
    }
    mvcc_gc.active = 1;
    mvcc_gc.cutoff = cutoff;
    mvcc_gc.age_cutoff = age_cutoff;
    mvcc_gc.slot_cutoffs = mmClusterActive() ? mmClusterSlotGcCutoffs() : NULL;
    if (server.debug_mm_gc_pause || (server.cluster_enabled && isPausedActions(PAUSE_ACTION_REPLICA))) return;
    mmFuncGc(cutoff);
    replicationMMSlotExportFeed();
}

/* Encode a clock: ts, the length of the tie-break and its bytes. No tie-break (NULL) has the length 0. The empty tie-break
 * (the clock of an expire) is one NUL byte, so that it decodes as the empty tie-break and not as no tie-break. */
static void mvccEncodeClock(sds *s, const mvccClock *c) {
    uint64_t ts_be = htonu64(c->ts);
    uint16_t tblen = c->tie_break ? (uint16_t)strlen(c->tie_break) : 0;
    if (c->tie_break && tblen == 0) tblen = 1;
    uint16_t tblen_be = htons(tblen);
    *s = sdscatlen(*s, &ts_be, sizeof(ts_be));
    *s = sdscatlen(*s, &tblen_be, sizeof(tblen_be));
    if (tblen) *s = sdscatlen(*s, c->tie_break, tblen);
}

static int mvccDecodeBytes(const char **p, const char *end, void *dst, size_t len) {
    if ((size_t)(end - *p) < len) return 0;
    memcpy(dst, *p, len);
    *p += len;
    return 1;
}

static int mvccDecodeClock(const char **p, const char *end, mvccClock *c) {
    uint64_t ts_be;
    uint16_t tblen_be;
    if (!mvccDecodeBytes(p, end, &ts_be, sizeof(ts_be)) || !mvccDecodeBytes(p, end, &tblen_be, sizeof(tblen_be))) return 0;
    size_t tblen = ntohs(tblen_be);
    if ((size_t)(end - *p) < tblen) return 0;
    zfree(c->tie_break);
    c->ts = ntohu64(ts_be);
    c->tie_break = NULL;
    if (tblen) {
        c->tie_break = zmalloc(tblen + 1);
        memcpy(c->tie_break, *p, tblen);
        c->tie_break[tblen] = '\0';
        *p += tblen;
    }
    return 1;
}

/* Save the flush clocks ("mvcc-flush": "<db>:<ts>,..."; in cluster mode "mvcc-slot-flush": "<db>:<first-slot>-<last-slot>:<ts>,...")
 * and the element clocks of each key ("mvcc-elems-N") as RDB AUX fields.
 * mvcc-elems-N: [u32 keylen][mvcc key][key clock][reset clock][meta clock][u32 count] then count x ([u32 len][element][clock]),
 * then [u8 type + 1] (0: not known), [value clock], [i64 expire] (the TTL of the last TTL write, -1: none),
 * then [u32 count] count x ([u32 len][consumer group][clock]) (the clocks of XGROUP CREATE of a stream on this node).
 * An older version ignores these last fields. A value without them has no known type, the key clock as value clock,
 * the TTL of the key, and no group clocks.
 * A clock is [u64 ts][u16 tie-break length][tie-break]. All numbers are big endian. */
static sds mvccEncodeKeyElems(sds mvcc_key, mvccKeyElems *e) {
    uint32_t len_be = htonl((uint32_t)sdslen(mvcc_key));
    sds blob = sdsnewlen(&len_be, sizeof(len_be));
    blob = sdscatlen(blob, mvcc_key, sdslen(mvcc_key));
    mvccEncodeClock(&blob, &e->key);
    mvccEncodeClock(&blob, &e->reset);
    mvccEncodeClock(&blob, &e->meta);
    len_be = htonl((uint32_t)dictSize(e->elems));
    blob = sdscatlen(blob, &len_be, sizeof(len_be));
    dictIterator *ei = dictGetIterator(e->elems);
    dictEntry *ee;
    while ((ee = dictNext(ei)) != NULL) {
        sds name = dictGetKey(ee);
        len_be = htonl((uint32_t)sdslen(name));
        blob = sdscatlen(blob, &len_be, sizeof(len_be));
        blob = sdscatlen(blob, name, sdslen(name));
        mvccEncodeClock(&blob, dictGetVal(ee));
    }
    dictReleaseIterator(ei);
    uint8_t type = (uint8_t)(e->type + 1);
    blob = sdscatlen(blob, &type, 1);
    mvccEncodeClock(&blob, &e->value);
    uint64_t expire_be = htonu64((uint64_t)e->expire);
    blob = sdscatlen(blob, &expire_be, sizeof(expire_be));
    len_be = htonl(e->groups ? (uint32_t)dictSize(e->groups) : 0);
    blob = sdscatlen(blob, &len_be, sizeof(len_be));
    if (e->groups == NULL) return blob;
    ei = dictGetIterator(e->groups);
    while ((ee = dictNext(ei)) != NULL) {
        sds name = dictGetKey(ee);
        len_be = htonl((uint32_t)sdslen(name));
        blob = sdscatlen(blob, &len_be, sizeof(len_be));
        blob = sdscatlen(blob, name, sdslen(name));
        mvccEncodeClock(&blob, dictGetVal(ee));
    }
    dictReleaseIterator(ei);
    return blob;
}

typedef struct mvccListAux {
    rio *rdb;
    unsigned long id;
} mvccListAux;

/* Save the list state (mm-list-N) or the log of partial writes (mm-ops-N) of one key as an AUX field. */
static int mvccStateAuxWrite(const char *mvcc_key, size_t len, void *privdata, const char *prefix, char *enc) {
    mvccListAux *la = privdata;
    if (enc == NULL) return C_OK;
    uint32_t len_be = htonl((uint32_t)len);
    sds blob = sdsnewlen(&len_be, sizeof(len_be));
    blob = sdscatlen(blob, mvcc_key, len);
    blob = sdscatsds(blob, (sds)enc);
    sdsfree((sds)enc);
    sds auxkey = sdscatprintf(sdsempty(), "%s%lu", prefix, la->id++);
    int rc = (int)rdbSaveAuxFieldVerbatim(la->rdb, auxkey, sdslen(auxkey), blob, sdslen(blob));
    sdsfree(auxkey);
    sdsfree(blob);
    return rc == -1 ? C_ERR : C_OK;
}

static int mvccOpsAuxWrite(const char *mvcc_key, size_t len, void *privdata) {
    return mvccStateAuxWrite(mvcc_key, len, privdata, "mm-ops-", mmOpsEncodeState(mvcc_key, len));
}

/* Save the list state of one key as an mm-list-N AUX field (mmListForEach()). */
static int mvccListAuxWrite(const char *mvcc_key, size_t len, void *privdata) {
    mvccListAux *la = privdata;
    char *enc = mmListEncodeState(mvcc_key, len);
    if (enc == NULL) return C_OK;
    uint32_t len_be = htonl((uint32_t)len);
    sds blob = sdsnewlen(&len_be, sizeof(len_be));
    blob = sdscatlen(blob, mvcc_key, len);
    blob = sdscatsds(blob, (sds)enc);
    sdsfree((sds)enc);
    sds auxkey = sdscatprintf(sdsempty(), "mm-list-%lu", la->id++);
    int rc = (int)rdbSaveAuxFieldVerbatim(la->rdb, auxkey, sdslen(auxkey), blob, sdslen(blob));
    sdsfree(auxkey);
    sdsfree(blob);
    return rc == -1 ? C_ERR : C_OK;
}

int replicationMVCCSaveAuxFields(rio *rdb) {
    sds flush = sdsempty();
    for (int d = 0; server.mvcc_db_flush_clock && d < server.dbnum; d++) {
        if (server.mvcc_db_flush_clock[d]) flush = sdscatprintf(flush, "%d:%llu,", d, (unsigned long long)server.mvcc_db_flush_clock[d]);
    }
    int rc = sdslen(flush) ? (int)rdbSaveAuxField(rdb, "mvcc-flush", 10, flush, sdslen(flush)) : 0;
    sdsfree(flush);
    if (rc == -1) return -1;
    sds slot_flush = sdsempty();
    for (int d = 0; server.mvcc_slot_flush_clock && d < server.dbnum; d++) {
        uint64_t *clocks = server.mvcc_slot_flush_clock[d];
        for (int slot = 0; clocks && slot < CLUSTER_SLOTS; slot++) {
            if (clocks[slot] == 0) continue;
            int last = slot;
            while (last + 1 < CLUSTER_SLOTS && clocks[last + 1] == clocks[slot]) last++;
            slot_flush = sdscatprintf(slot_flush, "%d:%d-%d:%llu,", d, slot, last, (unsigned long long)clocks[slot]);
            slot = last;
        }
    }
    rc = sdslen(slot_flush) ? (int)rdbSaveAuxField(rdb, "mvcc-slot-flush", 15, slot_flush, sdslen(slot_flush)) : 0;
    sdsfree(slot_flush);
    if (rc == -1) return -1;
    mvccListAux la = {rdb, 0};
    if (mmListForEach(mvccListAuxWrite, &la) != C_OK) return -1;
    if (mmOpsGcFloor() && rdbSaveAuxFieldStrInt(rdb, "mm-ops-floor", (long long)mmOpsGcFloor()) == -1) return -1;
    mvccListAux oa = {rdb, 0};
    if (mmOpsForEach(mvccOpsAuxWrite, &oa) != C_OK) return -1;
    if (server.mvcc_key_elems == NULL) return 0;

    unsigned long id = 0;
    dictIterator *di = dictGetIterator(server.mvcc_key_elems);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds blob = mvccEncodeKeyElems(dictGetKey(de), dictGetVal(de));
        sds auxkey = sdscatprintf(sdsempty(), "mvcc-elems-%lu", id++);
        rc = (int)rdbSaveAuxFieldVerbatim(rdb, auxkey, sdslen(auxkey), blob, sdslen(blob));
        sdsfree(auxkey);
        sdsfree(blob);
        if (rc == -1) break;
    }
    dictReleaseIterator(di);
    return rc == -1 ? -1 : 0;
}

/* Decode one mm-list-N AUX value: u32 key length (big endian), the composed key, the list state. Return C_ERR if it is not valid. */
static int mvccListAuxDecode(sds aux, const char **mk, size_t *mklen, const char **enc, size_t *enclen) {
    uint32_t len_be;
    if (sdslen(aux) < sizeof(len_be)) return C_ERR;
    memcpy(&len_be, aux, sizeof(len_be));
    size_t len = ntohl(len_be);
    if (sdslen(aux) - sizeof(len_be) < len || len < sizeof(uint64_t)) return C_ERR;
    *mk = aux + sizeof(len_be);
    *mklen = len;
    *enc = *mk + len;
    *enclen = sdslen(aux) - sizeof(len_be) - len;
    return C_OK;
}

/* Decode one mvcc-elems-N AUX value. Return NULL if it is not valid. */
/* Decode the clocks of the consumer groups of an element entry (mvccEncodeKeyElems()). Return 0 if they are not valid. */
static int mvccDecodeGroupClocks(const char **p, const char *end, mvccKeyElems *e) {
    uint32_t len_be;
    if (!mvccDecodeBytes(p, end, &len_be, sizeof(len_be))) return 0;
    for (uint32_t i = 0, n = ntohl(len_be); i < n; i++) {
        uint32_t nlen_be;
        if (!mvccDecodeBytes(p, end, &nlen_be, sizeof(nlen_be)) || (size_t)(end - *p) < ntohl(nlen_be)) return 0;
        sds name = sdsnewlen(*p, ntohl(nlen_be));
        *p += ntohl(nlen_be);
        mvccClock c = {0};
        int ok = mvccDecodeClock(p, end, &c);
        if (ok) mvccGroupClockSet(e, name, c.ts, c.tie_break);
        zfree(c.tie_break);
        sdsfree(name);
        if (!ok) return 0;
    }
    return 1;
}

static mvccKeyElems *mvccDecodeKeyElems(sds blob, sds *mvcc_key) {
    const char *p = blob, *end = blob + sdslen(blob);
    uint32_t len_be;
    if (!mvccDecodeBytes(&p, end, &len_be, sizeof(len_be)) || (size_t)(end - p) < ntohl(len_be)) return NULL;
    *mvcc_key = sdsnewlen(p, ntohl(len_be));
    p += ntohl(len_be);
    mvccKeyElems *e = zcalloc(sizeof(*e));
    e->elems = dictCreate(&mvccElemClockDictType);
    e->type = -1;
    int ok = mvccDecodeClock(&p, end, &e->key) && mvccDecodeClock(&p, end, &e->reset) && mvccDecodeClock(&p, end, &e->meta) &&
             mvccDecodeBytes(&p, end, &len_be, sizeof(len_be));
    for (uint32_t i = 0, n = ok ? ntohl(len_be) : 0; ok && i < n; i++) {
        replicationMMMergeYield(1);
        uint32_t nlen_be;
        ok = mvccDecodeBytes(&p, end, &nlen_be, sizeof(nlen_be)) && (size_t)(end - p) >= ntohl(nlen_be);
        if (!ok) break;
        sds name = sdsnewlen(p, ntohl(nlen_be));
        p += ntohl(nlen_be);
        mvccClock *c = zcalloc(sizeof(*c));
        ok = mvccDecodeClock(&p, end, c);
        if (!ok || dictAdd(e->elems, name, c) != DICT_OK) {
            sdsfree(name);
            mvccClockDictValDestructor(c);
        }
    }
    uint8_t type;
    uint64_t expire_be;
    mvccClockSet(&e->value, e->key.ts, e->key.tie_break);
    e->expire = MVCC_EXPIRE_UNKNOWN;
    if (ok && mvccDecodeBytes(&p, end, &type, 1)) {
        if (type >= 1 && type <= OBJ_STREAM + 1) e->type = (int)type - 1;
        if (mvccDecodeClock(&p, end, &e->value) && mvccDecodeBytes(&p, end, &expire_be, sizeof(expire_be)))
            e->expire = (long long)ntohu64(expire_be);
        else
            mvccClockSet(&e->value, e->key.ts, e->key.tie_break);
        if (p < end) ok = mvccDecodeGroupClocks(&p, end, e);
    }
    if (!ok) {
        sdsfree(*mvcc_key);
        mvccKeyElemsDestructor(e);
        return NULL;
    }
    return e;
}

/* Load the flush clocks and the element clocks of an RDB. Call it after the key clocks are loaded or merged.
 * With merge, a newer flush clock of the peer also removes the local keys that are older than it.
 * An element entry is used only if it is valid for the current key clock, so the entry of the version of the key that won stays. */
static void mvccLoadRdbElemsAndFlush(const rdbSaveInfo *rsi, int merge) {
    if (rsi == NULL || server.mvcc_db_flush_clock == NULL) return;
    if (rsi->mvcc_slot_flush_aux) {
        const char *p = rsi->mvcc_slot_flush_aux;
        while (*p) {
            char *endp;
            long d = strtol(p, &endp, 10);
            if (*endp != ':') break;
            long first = strtol(endp + 1, &endp, 10);
            if (*endp != '-') break;
            long last = strtol(endp + 1, &endp, 10);
            if (*endp != ':') break;
            unsigned long long ts = strtoull(endp + 1, &endp, 10);
            if (d >= 0 && d < server.dbnum && first >= 0 && last >= first && last < CLUSTER_SLOTS && ts > 0) {
                unsigned char bits[CLUSTER_SLOTS / 8];
                memset(bits, 0, sizeof(bits));
                int newer = 0;
                for (long slot = first; slot <= last; slot++) {
                    if (ts <= mvccSlotFlushClock((int)d, (int)slot)) continue;
                    if (merge && server.cluster_enabled && !mmClusterOwnsSlot((int)slot)) continue;
                    bits[slot / 8] |= 1 << (slot % 8);
                    newer = 1;
                }
                if (newer && merge) {
                    mvccMergeNoteChange();
                    mvccApplyFlush((int)d, ts, 1, bits);
                } else if (newer) {
                    for (long slot = first; slot <= last; slot++) mvccSetSlotFlushClock((int)d, (int)slot, ts);
                }
            }
            if (*endp != ',') break;
            p = endp + 1;
        }
    }
    if (rsi->mvcc_flush_aux) {
        const char *p = rsi->mvcc_flush_aux;
        while (*p) {
            char *endp;
            long d = strtol(p, &endp, 10);
            if (*endp != ':') break;
            unsigned long long ts = strtoull(endp + 1, &endp, 10);
            if (d >= 0 && d < server.dbnum && ts > server.mvcc_db_flush_clock[d]) {
                if (merge) mvccMergeNoteChange();
                if (merge && server.cluster_enabled) {
                    unsigned char own[CLUSTER_SLOTS / 8];
                    mmClusterOwnSlots(own);
                    mvccApplyFlush((int)d, ts, 1, own);
                } else if (merge) {
                    mvccApplyFlush((int)d, ts, 1, NULL);
                } else {
                    server.mvcc_db_flush_clock[d] = ts;
                }
            }
            if (*endp != ',') break;
            p = endp + 1;
        }
    }
    if (rsi->mvcc_elems_aux == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(rsi->mvcc_elems_aux, &li);
    while ((ln = listNext(&li)) != NULL) {
        sds mvcc_key = NULL;
        mvccKeyElems *e = mvccDecodeKeyElems(listNodeValue(ln), &mvcc_key);
        if (e == NULL) continue;
        uint64_t dbid_be;
        int valid = sdslen(mvcc_key) >= sizeof(dbid_be);
        if (valid) {
            memcpy(&dbid_be, mvcc_key, sizeof(dbid_be));
            uint64_t dbid = ntohu64(dbid_be);
            robj *keyobj = createStringObject(mvcc_key + sizeof(dbid_be), sdslen(mvcc_key) - sizeof(dbid_be));
            valid = dbid < (uint64_t)server.dbnum && e->key.ts == mvccGetKeyClock((int)dbid, keyobj) &&
                    mvccTieBreakEqual(e->key.tie_break, mvccGetKeyTieBreak((int)dbid, keyobj));
            decrRefCount(keyobj);
        }
        if (valid && merge && server.cluster_enabled) valid = mmClusterOwnsSlot(mvccComposedKeySlot(mvcc_key));
        if (valid && merge) {
            robj *keyobj = createStringObject(mvcc_key + sizeof(dbid_be), sdslen(mvcc_key) - sizeof(dbid_be));
            valid = mvccGetKeyElems((int)ntohu64(dbid_be), keyobj, 0) == NULL;
            decrRefCount(keyobj);
        }
        if (!valid) {
            sdsfree(mvcc_key);
            mvccKeyElemsDestructor(e);
            continue;
        }
        if (merge) mvccMergeNoteChange();
        if (e->expire == MVCC_EXPIRE_UNKNOWN) {
            uint64_t dbid = ntohu64(dbid_be);
            robj *keyobj = createStringObject(mvcc_key + sizeof(dbid_be), sdslen(mvcc_key) - sizeof(dbid_be));
            e->expire = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(keyobj)) ? getExpire(createDatabaseIfNeeded(dbid), keyobj) : -1;
            decrRefCount(keyobj);
        }
        dictEntry *existing = dictFind(mvccKeyElemsTable(), mvcc_key);
        if (existing) {
            mvccKeyElemsDestructor(dictGetVal(existing));
            dictSetVal(server.mvcc_key_elems, existing, e);
            sdsfree(mvcc_key);
        } else {
            mvccKeyElemsAdd(mvcc_key, e);
        }
    }
}

typedef struct mvccMergePending {
    int dbid;
    robj *key;
    robj *val;
    long long expire;
} mvccMergePending;

static list *mvcc_merge_pending = NULL;

static dictType mvccNameSetDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = dictEntryDestructorSdsKey,
};

/* ---- MVCC state in the AOF (T-104) ----
 * The AOF keeps commands, not clocks. With multi-master, the AOF also gets MVCCSTATE records, so an AOF load gives the
 * same key clocks, tie-breaks, element clocks and flush clocks:
 * - the base of an AOF rewrite has the MVCC AUX fields (RDB preamble), or MVCCSTATE records of the full state (no preamble)
 * - each key whose MVCC state changes is marked. Before the AOF buffer is written, one record for each marked key holds
 *   its full state, so a later record replaces an earlier one
 * - a flush is a record at the point of the flush, after the records of the keys marked before it, because a flush
 *   compares the key clocks at that point
 * A merge does not mark keys: a merge with changes rewrites the AOF, and a restart after an AOF load repairs from the
 * peers.
 * Format: MVCCSTATE <item> [<item> ...], with the items
 *   KEY <mvcc-key> <ts> <tie-break> <element entry>: ts 0 is no key clock, an empty entry is no element entry
 *   FLUSH <dbid> <ts> <delete-keys> <slot ranges>: dbid -1 is all databases, empty slot ranges are all slots
 *   CLOCK <ts>: the HLC of the node
 *   DROP <slot ranges>: remove all MVCC state of the slots (cluster mode, 008 C9)
 *   OPS <mvcc-key> <log>: the log of partial writes of a key (mm_ops.c), an empty log is no log
 *   OPSPUT <mvcc-key> <entries>: entries that a rewind put in the log of a key
 *   OPSVAL <mvcc-key> <value>: the value of a string key after a rewind, the log and the TTL of the key stay
 *   OPSTTL <mvcc-key> <ms>: the TTL of a string key after a rewind that applied INCREX again, -1 is no TTL
 *   OPSGC <cutoff>: remove the entries of the logs that are older than the cutoff (to the replicas)
 *   RESET <mvcc-key> <ts>: the reset clock of an expired string key (to the replicas)
 *   GROUP <mvcc-key> <group> <ts> <tie-break>: the clock of XGROUP CREATE of a consumer group of a stream of the primary,
 *     ts 0 removes it (to the replicas: mvccStreamGroupChanged()) */

#define MVCC_STATE_KEYS_PER_RECORD 512

typedef struct mvccStateRecord {
    robj **argv;
    int argc;
    int cap;
    int keys;
} mvccStateRecord;

static dict *mvcc_aof_dirty = NULL;
static dict *mvcc_export_dirty = NULL;
static dict *mvcc_gc_dirty = NULL;
static int mvcc_aof_paused = 0;

static int mvccAofTracking(void) {
    return server.aof_state != AOF_OFF && !server.loading && mvcc_aof_paused == 0 && server.active_replica &&
           server.multi_master;
}

static void mvccMarkIn(dict **set, sds mvcc_key) {
    if (*set == NULL) *set = dictCreate(&mvccNameSetDictType);
    if (dictFind(*set, mvcc_key) == NULL) dictAdd(*set, sdsdup(mvcc_key), NULL);
}

/* Mark a key whose MVCC state changes (by its composed key):
 * - its state goes into the AOF before the AOF buffer is written
 * - if its slot is exporting (atomic slot migration), its state goes to the export jobs after the commands of the
 *   execution unit (replicationMMSlotExportFeed()) */
static void mvccMarkComposed(sds mvcc_key) {
    if (mvcc_key == NULL) return;
    if (mvccAofTracking()) mvccMarkIn(&mvcc_aof_dirty, mvcc_key);
    if (server.cluster_enabled && !server.loading && server.active_replica && server.multi_master &&
        clusterIsAnySlotExporting() && clusterIsSlotExporting(mvccComposedKeySlot(mvcc_key)))
        mvccMarkIn(&mvcc_export_dirty, mvcc_key);
}

static void mvccMarkKey(int dbid, robj *keyobj) {
    if (dbid < 0 || keyobj == NULL) return;
    if (!mvccAofTracking() && !(server.cluster_enabled && clusterIsAnySlotExporting())) return;
    mvccMarkComposed(mvccLookupKey(dbid, keyobj));
}

static void mvccStateRecordAdd(mvccStateRecord *r, robj *o) {
    if (r->argc == r->cap) {
        r->cap = r->cap ? r->cap * 2 : 16;
        r->argv = zrealloc(r->argv, sizeof(robj *) * r->cap);
    }
    if (r->argc == 0) r->argv[r->argc++] = createStringObject("MVCCSTATE", 9);
    r->argv[r->argc++] = o;
}

static void mvccStateRecordAddClock(mvccStateRecord *r) {
    mvccStateRecordAdd(r, createStringObject("CLOCK", 5));
    mvccStateRecordAdd(r, createStringObjectFromLongLong((long long)server.mvcc_clock));
}

/* Add the full MVCC state of one key: its key clock (ts, from the caller), its tie-break and its element entry. No
 * tie-break is an empty string. The empty tie-break (the clock of an expire) is one NUL byte: mvccStateApplyKey() then
 * sets the empty tie-break and not no tie-break. */
static void mvccStateRecordAddKey(mvccStateRecord *r, sds mvcc_key, uint64_t ts) {
    dictEntry *tb = ts && server.mvcc_key_tie_break ? dictFind(server.mvcc_key_tie_break, mvcc_key) : NULL;
    dictEntry *ee = server.mvcc_key_elems ? dictFind(server.mvcc_key_elems, mvcc_key) : NULL;
    const char *tie_break = tb ? dictGetVal(tb) : NULL;
    size_t tblen = tie_break ? strlen(tie_break) : 0;
    if (tie_break && tblen == 0) tblen = 1;
    mvccStateRecordAdd(r, createStringObject("KEY", 3));
    mvccStateRecordAdd(r, createStringObject(mvcc_key, sdslen(mvcc_key)));
    mvccStateRecordAdd(r, createStringObjectFromLongLong((long long)ts));
    mvccStateRecordAdd(r, createStringObject(tie_break ? tie_break : "", tblen));
    mvccStateRecordAdd(r, createObject(OBJ_STRING, ee ? mvccEncodeKeyElems(mvcc_key, dictGetVal(ee)) : sdsempty()));
    r->keys++;
}

static void mvccStateRecordAddDrop(mvccStateRecord *r, const unsigned char *slots) {
    mvccStateRecordAdd(r, createStringObject("DROP", 4));
    mvccStateRecordAdd(r, createObject(OBJ_STRING, mmSlotRangesEncode(slots)));
}

static void mvccStateRecordAddFlush(mvccStateRecord *r, int dbid, uint64_t ts, int delete_keys, const unsigned char *slots) {
    mvccStateRecordAdd(r, createStringObject("FLUSH", 5));
    mvccStateRecordAdd(r, createStringObjectFromLongLong(dbid));
    mvccStateRecordAdd(r, createStringObjectFromLongLong((long long)ts));
    mvccStateRecordAdd(r, createStringObjectFromLongLong(delete_keys ? 1 : 0));
    mvccStateRecordAdd(r, createObject(OBJ_STRING, slots ? mmSlotRangesEncode(slots) : sdsempty()));
}

/* LIST item: the list state of a key (mm_list.c), or an empty value if the key has none. */
static void mvccStateRecordAddList(mvccStateRecord *r, const char *mvcc_key, size_t len) {
    char *enc = mmListEncodeState(mvcc_key, len);
    mvccStateRecordAdd(r, createStringObject("LIST", 4));
    mvccStateRecordAdd(r, createStringObject(mvcc_key, len));
    mvccStateRecordAdd(r, createObject(OBJ_STRING, enc ? (sds)enc : sdsempty()));
    r->keys++;
}

/* OPS item: the log of partial writes of a key (mm_ops.c), or an empty value if the key has none. */
static void mvccStateRecordAddOps(mvccStateRecord *r, const char *mvcc_key, size_t len) {
    char *enc = mmOpsEncodeState(mvcc_key, len);
    mvccStateRecordAdd(r, createStringObject("OPS", 3));
    mvccStateRecordAdd(r, createStringObject(mvcc_key, len));
    mvccStateRecordAdd(r, createObject(OBJ_STRING, enc ? (sds)enc : sdsempty()));
    r->keys++;
}

static void mvccStateRecordAddListBase(mvccStateRecord *r, const char *mvcc_key, size_t len, uint64_t ts, const char *origin) {
    mvccStateRecordAdd(r, createStringObject("LISTBASE", 8));
    mvccStateRecordAdd(r, createStringObject(mvcc_key, len));
    mvccStateRecordAdd(r, createStringObjectFromLongLong((long long)ts));
    mvccStateRecordAdd(r, createStringObject(origin, strlen(origin)));
}

static void mvccStateRecordReset(mvccStateRecord *r) {
    for (int j = 0; j < r->argc; j++) decrRefCount(r->argv[j]);
    r->argc = 0;
    r->keys = 0;
}

/* Cluster mode: mark a key whose MVCC state the tombstone GC changed, for the replicas of this node
 * (mvccGcFeedReplicas()). */
static void mvccGcMarkForReplicas(sds mvcc_key) {
    if (!server.cluster_enabled || (server.repl_backlog == NULL && listLength(server.replicas) == 0)) return;
    mvccMarkIn(&mvcc_gc_dirty, mvcc_key);
}

/* Cluster mode: send the MVCC state of each key that the tombstone GC changed to the replication stream of this node
 * only (PROPAGATE_MM_LOCAL), as KEY items (MVCC_STATE_KEYS_PER_RECORD keys in each record). A key without a clock and
 * without an element entry is a KEY item with ts 0 and an empty entry: the replica removes its state. The peer nodes
 * do not get the items: each primary removes old state itself. */
static void mvccGcFeedReplicas(void) {
    if (mvcc_gc_dirty == NULL || dictSize(mvcc_gc_dirty) == 0) return;
    enterExecutionUnit(1, 0);
    mvccStateRecord r = {0};
    dictIterator *di = dictGetIterator(mvcc_gc_dirty);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds mvcc_key = dictGetKey(de);
        dictEntry *ce = server.mvcc_key_clock ? dictFind(server.mvcc_key_clock, mvcc_key) : NULL;
        uint64_t *clockp = ce ? dictGetVal(ce) : NULL;
        if (r.argc == 0) mvccStateRecordAddClock(&r);
        mvccStateRecordAddKey(&r, mvcc_key, clockp ? *clockp : 0);
        if (r.keys == MVCC_STATE_KEYS_PER_RECORD) {
            alsoPropagate(-1, r.argv, r.argc, PROPAGATE_MM_LOCAL, -1);
            mvccStateRecordReset(&r);
        }
    }
    dictReleaseIterator(di);
    if (r.argc > 1) alsoPropagate(-1, r.argv, r.argc, PROPAGATE_MM_LOCAL, -1);
    mvccStateRecordReset(&r);
    zfree(r.argv);
    dictEmpty(mvcc_gc_dirty, NULL);
    exitExecutionUnit();
    postExecutionUnitOperations();
}

/* The list GC (LISTGC) or the GC of the logs of partial writes (OPSGC) did a full scan with this cutoff: the replicas
 * of this node do the same. */
/* Remove the list states of this node (multi-master is off and the node is a primary). The replicas remove their list
 * states too (MVCCSTATE LISTCLEAR ALL): the list IDs of this node are gone, so if multi-master is on again, this node gives
 * its lists new base IDs, and the IDs of the replicas must not stay. */
static void mmListClearAndFeedReplicas(void) {
    mmListClear();
    if (server.repl_backlog == NULL && listLength(server.replicas) == 0) return;
    robj *argv[3] = {createStringObject("MVCCSTATE", 9), createStringObject("LISTCLEAR", 9), createStringObject("ALL", 3)};
    if (server.execution_nesting > 0) {
        alsoPropagate(-1, argv, 3, PROPAGATE_REPL, -1);
    } else {
        enterExecutionUnit(1, 0);
        alsoPropagate(-1, argv, 3, PROPAGATE_REPL, -1);
        exitExecutionUnit();
        postExecutionUnitOperations();
    }
    for (int i = 0; i < 3; i++) decrRefCount(argv[i]);
}

static void mvccListGcFeedReplicas(uint64_t cutoff, const char *item) {
    if (server.repl_backlog == NULL && listLength(server.replicas) == 0) return;
    enterExecutionUnit(1, 0);
    mvccStateRecord r = {0};
    mvccStateRecordAdd(&r, createStringObject(item, strlen(item)));
    mvccStateRecordAdd(&r, createStringObjectFromLongLong((long long)cutoff));
    alsoPropagate(-1, r.argv, r.argc, PROPAGATE_MM_LOCAL, -1);
    mvccStateRecordReset(&r);
    zfree(r.argv);
    exitExecutionUnit();
    postExecutionUnitOperations();
}

/* Write a record to the AOF. queued: the record goes after the commands that wait for the end of the current
 * execution unit (alsoPropagate()). Else it goes into the AOF buffer now. */
static void mvccStateRecordWrite(mvccStateRecord *r, int queued) {
    if (r->argc > 1) {
        if (queued && server.execution_nesting > 0)
            alsoPropagate(-1, r->argv, r->argc, PROPAGATE_AOF, -1);
        else
            feedAppendOnlyFile(-1, r->argv, r->argc);
    }
    mvccStateRecordReset(r);
}

/* Write the state of each marked key to the AOF, MVCC_STATE_KEYS_PER_RECORD keys in each record. A list key also gets
 * its base clock, before the KEY item: a write of the full key in the AOF waits for it at load time, and a KEY item
 * gives the key clock to a list key that still waits (mmListResolveKey()). */
static void mvccAofWriteMarked(mvccStateRecord *r, int queued) {
    if (mvcc_aof_dirty == NULL || dictSize(mvcc_aof_dirty) == 0) return;
    dictIterator *di = dictGetIterator(mvcc_aof_dirty);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds mvcc_key = dictGetKey(de);
        dictEntry *ce = server.mvcc_key_clock ? dictFind(server.mvcc_key_clock, mvcc_key) : NULL;
        uint64_t *clockp = ce ? dictGetVal(ce) : NULL;
        if (r->argc == 0) mvccStateRecordAddClock(r);
        uint64_t base_ts;
        const char *base_origin;
        if (mmListBase(mvcc_key, sdslen(mvcc_key), &base_ts, &base_origin))
            mvccStateRecordAddListBase(r, mvcc_key, sdslen(mvcc_key), base_ts, base_origin);
        mvccStateRecordAddKey(r, mvcc_key, clockp ? *clockp : 0);
        if (r->keys == MVCC_STATE_KEYS_PER_RECORD) mvccStateRecordWrite(r, queued);
    }
    dictReleaseIterator(di);
    dictEmpty(mvcc_aof_dirty, NULL);
}

/* Called before the AOF buffer is written: the state of each key marked since the last call goes into the AOF. */
void replicationMMAofFeed(void) {
    if (mvcc_aof_dirty == NULL || dictSize(mvcc_aof_dirty) == 0) return;
    if (server.aof_state == AOF_OFF) {
        dictEmpty(mvcc_aof_dirty, NULL);
        return;
    }
    mvccStateRecord r = {0};
    mvccAofWriteMarked(&r, 0);
    mvccStateRecordWrite(&r, 0);
    zfree(r.argv);
}

/* A flush changes the MVCC state of many keys: write the marked keys and then the flush, at the point of the flush.
 * queued: the flush is part of a replayed frame, whose commands wait for the end of the execution unit. */
static void mvccAofFlush(int dbid, uint64_t ts, int delete_keys, const unsigned char *slots, int queued) {
    if (!mvccAofTracking() || ts == 0) return;
    mvccStateRecord r = {0};
    mvccAofWriteMarked(&r, queued);
    if (r.argc == 0) mvccStateRecordAddClock(&r);
    mvccStateRecordAddFlush(&r, dbid, ts, delete_keys, slots);
    mvccStateRecordWrite(&r, queued);
    zfree(r.argv);
}

/* The log of partial writes of a key changed outside of the AOF (a slot import, the primary link): write the full log
 * to the AOF, or with put only the put entries (OPSPUT). */
static void mvccAofOpsState(const char *mvcc_key, size_t len, robj *put) {
    if (!mvccAofTracking()) return;
    mvccStateRecord r = {0};
    mvccStateRecordAddClock(&r);
    if (put) {
        mvccStateRecordAdd(&r, createStringObject("OPSPUT", 6));
        mvccStateRecordAdd(&r, createStringObject(mvcc_key, len));
        incrRefCount(put);
        mvccStateRecordAdd(&r, put);
        r.keys++;
    } else {
        mvccStateRecordAddOps(&r, mvcc_key, len);
    }
    mvccStateRecordWrite(&r, 1);
    zfree(r.argv);
}

/* The list state of a key changed outside of a LISTOP (full sync merge): write the full state to the AOF. */
void replicationMMAofListState(const char *mvcc_key, size_t len) {
    if (!mvccAofTracking()) return;
    mvccStateRecord r = {0};
    mvccStateRecordAddClock(&r);
    mvccStateRecordAddList(&r, mvcc_key, len);
    mvccStateRecordWrite(&r, 1);
    zfree(r.argv);
}

/* A list key got its base clock at the end of an execution unit (an expire, an eviction, a write that is not a frame).
 * The replicas of this node get it as MVCCSTATE LISTBASE. The AOF and an exporting slot get it with the state of the
 * marked key. */
void replicationMMListBaseResolved(const char *mvcc_key, size_t len, uint64_t ts, const char *origin) {
    sds mk = sdsnewlen(mvcc_key, len);
    mvccMarkComposed(mk);
    sdsfree(mk);
    mvccStateRecord r = {0};
    mvccStateRecordAddListBase(&r, mvcc_key, len, ts, origin);
    alsoPropagate(-1, r.argv, r.argc, PROPAGATE_MM_LOCAL, -1);
    mvccStateRecordReset(&r);
    zfree(r.argv);
}

/* Remove the key clock and the tie-break of a key, and update the digest. */
static void mvccRemoveKeyClock(sds mvcc_key) {
    if (server.mvcc_key_clock && dictFind(server.mvcc_key_clock, mvcc_key)) {
        mvccDigestToggle(mvcc_key, mvccDigestEntry(mvcc_key));
        dictDelete(server.mvcc_key_clock, mvcc_key);
    }
    if (server.mvcc_key_tie_break) dictDelete(server.mvcc_key_tie_break, mvcc_key);
}

/* The keys with MVCC state in a slot (a key clock, an element entry or both), as copies. Cluster mode only. */
static sds *mvccSlotStateKeys(int slot, size_t *count) {
    *count = 0;
    hashtable *clocks = mvcc_slot_clocks ? mvcc_slot_clocks[slot] : NULL;
    hashtable *elems = mvcc_slot_elems ? mvcc_slot_elems[slot] : NULL;
    size_t cap = (clocks ? hashtableSize(clocks) : 0) + (elems ? hashtableSize(elems) : 0);
    if (cap == 0) return NULL;
    sds *keys = zmalloc(sizeof(sds) * cap);
    hashtableIterator it;
    void *entry;
    if (clocks) {
        hashtableInitIterator(&it, clocks, 0);
        while (hashtableNext(&it, &entry)) keys[(*count)++] = sdsdup(entry);
        hashtableCleanupIterator(&it);
    }
    if (elems) {
        hashtableInitIterator(&it, elems, 0);
        while (hashtableNext(&it, &entry))
            if (server.mvcc_key_clock == NULL || dictFind(server.mvcc_key_clock, entry) == NULL) keys[(*count)++] = sdsdup(entry);
        hashtableCleanupIterator(&it);
    }
    return keys;
}

static void mvccFreeKeys(sds *keys, size_t count) {
    for (size_t j = 0; j < count; j++) sdsfree(keys[j]);
    zfree(keys);
}

static int mvccSlotHasState(int slot) {
    if ((mvcc_slot_clocks && mvcc_slot_clocks[slot]) || (mvcc_slot_elems && mvcc_slot_elems[slot])) return 1;
    for (int d = 0; server.mvcc_slot_flush_clock && d < server.dbnum; d++)
        if (server.mvcc_slot_flush_clock[d] && server.mvcc_slot_flush_clock[d][slot]) return 1;
    return 0;
}

/* Remove all MVCC state of the slots: the key clocks, tie-breaks and element entries of their keys, and their flush
 * clocks. */
static void mvccDropSlots(const unsigned char *slots) {
    for (int slot = 0; slot < CLUSTER_SLOTS; slot++) {
        if (!(slots[slot / 8] & (1 << (slot % 8)))) continue;
        size_t count;
        sds *keys = mvccSlotStateKeys(slot, &count);
        for (size_t j = 0; j < count; j++) {
            mvccRemoveKeyClock(keys[j]);
            if (server.mvcc_key_elems) dictDelete(server.mvcc_key_elems, keys[j]);
        }
        mvccFreeKeys(keys, count);
        for (int d = 0; server.mvcc_slot_flush_clock && d < server.dbnum; d++)
            if (server.mvcc_slot_flush_clock[d]) server.mvcc_slot_flush_clock[d][slot] = 0;
    }
    mmListDropSlots(slots);
    mmOpsDropSlots(slots);
}

/* A DROP changes the MVCC state of many keys: write the marked keys and then the DROP to the AOF. queued: as for
 * mvccAofFlush(). */
static void mvccAofDrop(const unsigned char *slots, int queued) {
    if (!mvccAofTracking()) return;
    mvccStateRecord r = {0};
    mvccAofWriteMarked(&r, queued);
    if (r.argc == 0) mvccStateRecordAddClock(&r);
    mvccStateRecordAddDrop(&r, slots);
    mvccStateRecordWrite(&r, queued);
    zfree(r.argv);
}

/* Called after the commands of an execution unit went to the slot export jobs: the state of each marked key of an
 * exporting slot follows its commands, as a KEY item. The clock of a local write is stamped after the export feed
 * (propagateNow()), so the item has the new clock.
 * The log of partial writes goes once with the snapshot, then each change goes with the commands (MMOP, MVCCSTATE OPS,
 * OPSPUT, OPSVAL). An entry that a newer full write made old can stay in the log of the target: no node applies it. */
void replicationMMSlotExportFeed(void) {
    if (mvcc_export_dirty == NULL || dictSize(mvcc_export_dirty) == 0) return;
    dictIterator *di = dictGetIterator(mvcc_export_dirty);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds mvcc_key = dictGetKey(de);
        int slot = mvccComposedKeySlot(mvcc_key);
        if (!clusterIsSlotExporting(slot)) continue;
        uint64_t dbid_be;
        memcpy(&dbid_be, mvcc_key, sizeof(dbid_be));
        dictEntry *ce = server.mvcc_key_clock ? dictFind(server.mvcc_key_clock, mvcc_key) : NULL;
        uint64_t *clockp = ce ? dictGetVal(ce) : NULL;
        mvccStateRecord r = {0};
        mvccStateRecordAddClock(&r);
        mvccStateRecordAddKey(&r, mvcc_key, clockp ? *clockp : 0);
        mvccStateRecordAddList(&r, mvcc_key, sdslen(mvcc_key));
        clusterFeedSlotExportJobs((int)ntohu64(dbid_be), r.argv, r.argc, slot);
        mvccStateRecordReset(&r);
        zfree(r.argv);
    }
    dictReleaseIterator(di);
    dictEmpty(mvcc_export_dirty, NULL);
}

/* A primary drops the MVCC state of each slot that another node owns and that it does not import: the source after an
 * atomic slot migration, the target after a failed import, a node whose slot was given to another node. The DROP goes
 * to the AOF and to the replicas. A slot without an owner keeps its state. Not during a pause of the replication
 * (a manual failover): the dataset of a paused primary must not change. */
static void mvccSlotStateCron(void) {
    if (!server.cluster_enabled || server.loading || isPausedActions(PAUSE_ACTION_REPLICA)) return;
    unsigned char drop[CLUSTER_SLOTS / 8];
    memset(drop, 0, sizeof(drop));
    int count = 0;
    clusterNode *me = getMyClusterNode();
    for (int slot = 0; me && slot < CLUSTER_SLOTS; slot++) {
        if (!mvccSlotHasState(slot)) continue;
        clusterNode *owner = getNodeBySlot(slot);
        if (owner == NULL || owner == me || clusterIsSlotImporting(slot) || getImportingSlotSource(slot)) continue;
        drop[slot / 8] |= 1 << (slot % 8);
        count++;
    }
    if (count == 0) return;
    sds ranges = mmSlotRangesEncode(drop);
    serverLog(LL_NOTICE, "Multi-master: dropping the MVCC state of %d slots that another node owns (%s).", count, ranges);
    sdsfree(ranges);
    enterExecutionUnit(1, 0);
    mvccAofDrop(drop, 0);
    mvccStateRecord r = {0};
    mvccStateRecordAddDrop(&r, drop);
    alsoPropagate(-1, r.argv, r.argc, PROPAGATE_MM_LOCAL, -1);
    mvccStateRecordReset(&r);
    zfree(r.argv);
    mvccDropSlots(drop);
    exitExecutionUnit();
    postExecutionUnitOperations();
}

/* Apply a KEY item: the key gets exactly this state. Return C_ERR if the item is not valid. */
static int mvccStateApplyKey(sds mvcc_key, long long ts, sds tie_break, sds entry) {
    uint64_t dbid_be;
    if (sdslen(mvcc_key) < sizeof(dbid_be) || ts < 0) return C_ERR;
    memcpy(&dbid_be, mvcc_key, sizeof(dbid_be));
    uint64_t dbid = ntohu64(dbid_be);
    if (dbid >= (uint64_t)server.dbnum) return C_ERR;
    mvccKeyElems *e = NULL;
    if (sdslen(entry)) {
        sds entry_key = NULL;
        e = mvccDecodeKeyElems(entry, &entry_key);
        if (e == NULL) return C_ERR;
        int same = sdslen(entry_key) == sdslen(mvcc_key) && !memcmp(entry_key, mvcc_key, sdslen(mvcc_key));
        sdsfree(entry_key);
        if (!same) {
            mvccKeyElemsDestructor(e);
            return C_ERR;
        }
    }
    robj *keyobj = createStringObject(mvcc_key + sizeof(dbid_be), sdslen(mvcc_key) - sizeof(dbid_be));
    if (ts == 0) {
        mvccRemoveKeyClock(mvcc_key);
    } else {
        mvccSetKeyClockAndTieBreak((int)dbid, keyobj, (uint64_t)ts, sdslen(tie_break) ? tie_break : NULL);
        if ((uint64_t)ts > server.mvcc_clock) server.mvcc_clock = (uint64_t)ts;
    }
    mvccDropKeyElems((int)dbid, keyobj);
    if (e) mvccKeyElemsAdd(sdsdup(mvcc_key), e);
    decrRefCount(keyobj);
    mmListResolveKey(mvcc_key, sdslen(mvcc_key));
    return C_OK;
}

/* GROUP item: set (ts > 0) or remove (ts 0) the clock of XGROUP CREATE of a consumer group of a stream. The key gets
 * its state in the AOF of this node (a KEY record). */
static int mvccStateApplyGroup(sds mvcc_key, sds group, uint64_t ts, sds tie_break) {
    uint64_t dbid_be;
    if (sdslen(mvcc_key) < sizeof(dbid_be)) return C_ERR;
    memcpy(&dbid_be, mvcc_key, sizeof(dbid_be));
    uint64_t dbid = ntohu64(dbid_be);
    if (dbid >= (uint64_t)server.dbnum) return C_ERR;
    robj *keyobj = createStringObject(mvcc_key + sizeof(dbid_be), sdslen(mvcc_key) - sizeof(dbid_be));
    mvccKeyElems *e = mvccGetKeyElems((int)dbid, keyobj, ts > 0);
    if (e) mvccGroupClockSet(e, group, ts, sdslen(tie_break) ? tie_break : NULL);
    if (ts > server.mvcc_clock) server.mvcc_clock = ts;
    mvccMarkKey((int)dbid, keyobj);
    decrRefCount(keyobj);
    return C_OK;
}

/* Multi-master: a client of this node made (created 1) or removed (created 0) the consumer group name of the stream
 * key. Keep the clock of XGROUP CREATE (a new local clock), so that a DEL of another node that is older than the
 * group does not remove the group (mvccApplyOldKeyDelete()). The AOF gets the state of the key (a KEY record), the
 * replicas of this node get the clock (MVCCSTATE GROUP). Not in a replayed frame, the AOF load or a command of the
 * primary or of a slot import: these get the state as MVCCSTATE items. */
void mvccStreamGroupChanged(client *c, robj *key, sds name, int created) {
    if (!server.active_replica || !server.multi_master || server.rreplay_exec_depth > 0 || server.loading || c == NULL ||
        c->id == CLIENT_ID_AOF || c->flag.primary || (c->slot_migration_job && isImportSlotMigrationJob(c->slot_migration_job)))
        return;
    uint64_t ts = created ? mvccNextLocalClock() : 0;
    mvccKeyElems *e = mvccGetKeyElems(c->db->id, key, created);
    if (e) mvccGroupClockSet(e, name, ts, server.mm_origin_id);
    mvccMarkKey(c->db->id, key);
    if (server.repl_backlog == NULL && listLength(server.replicas) == 0) return;
    sds mvcc_key = mvccComposeKey(c->db->id, key);
    mvccStateRecord r = {0};
    mvccStateRecordAdd(&r, createStringObject("GROUP", 5));
    mvccStateRecordAdd(&r, createObject(OBJ_STRING, mvcc_key));
    mvccStateRecordAdd(&r, createStringObject(name, sdslen(name)));
    mvccStateRecordAdd(&r, createStringObjectFromLongLong((long long)ts));
    mvccStateRecordAdd(&r, createStringObject(server.mm_origin_id, strlen(server.mm_origin_id)));
    alsoPropagate(-1, r.argv, r.argc, PROPAGATE_MM_LOCAL, -1);
    mvccStateRecordReset(&r);
    zfree(r.argv);
}

/* Return 1 if the client can run MVCCSTATE: the AOF load, the primary link (the items in the stream of a multi-master
 * primary, also on a plain replica) and on a multi-master node the slot import client of an atomic slot migration.
 * An active multi-master node ignores the items of its primary link (replicationMMHandlePrimaryLocalCommand()). */
static int mvccStateClientAllowed(client *c) {
    if (c->id == CLIENT_ID_AOF || c->flag.primary) return 1;
    if (!server.active_replica || !server.multi_master_config) return 0;
    return c->slot_migration_job && isImportSlotMigrationJob(c->slot_migration_job);
}

/* MVCCSTATE <item> [<item> ...]: set the MVCC state of keys and slots. From the AOF load, from the import stream of an
 * atomic slot migration, and from the primary link. The state that a slot import sets also goes into the AOF of this
 * node (marked keys, FLUSH and DROP records). */
void mvccstateCommand(client *c) {
    if (!mvccStateClientAllowed(c)) {
        addReplyError(c, "MVCCSTATE is only for the AOF load, an atomic slot migration and the primary link of a multi-master node");
        return;
    }
    int j = 1;
    while (j < c->argc) {
        const char *item = objectGetVal(c->argv[j]);
        long long ts, dbid, delete_keys;
        if (!strcasecmp(item, "CLOCK") && j + 1 < c->argc && getLongLongFromObject(c->argv[j + 1], &ts) == C_OK) {
            if (ts > 0 && (uint64_t)ts > server.mvcc_clock) server.mvcc_clock = (uint64_t)ts;
            j += 2;
        } else if (!strcasecmp(item, "KEY") && j + 4 < c->argc && getLongLongFromObject(c->argv[j + 2], &ts) == C_OK &&
                   mvccStateApplyKey(objectGetVal(c->argv[j + 1]), ts, objectGetVal(c->argv[j + 3]), objectGetVal(c->argv[j + 4])) == C_OK) {
            j += 5;
        } else if (!strcasecmp(item, "FLUSH") && j + 4 < c->argc && getLongLongFromObject(c->argv[j + 1], &dbid) == C_OK &&
                   getLongLongFromObject(c->argv[j + 2], &ts) == C_OK && getLongLongFromObject(c->argv[j + 3], &delete_keys) == C_OK &&
                   dbid >= -1 && dbid < server.dbnum && ts > 0) {
            sds ranges = objectGetVal(c->argv[j + 4]);
            unsigned char slots[CLUSTER_SLOTS / 8];
            if (sdslen(ranges) && mmSlotRangesDecode(ranges, sdslen(ranges), slots) != C_OK) break;
            if (c->id != CLIENT_ID_AOF) mvccAofFlush((int)dbid, (uint64_t)ts, delete_keys ? 1 : 0, sdslen(ranges) ? slots : NULL, 1);
            mvccApplyFlush((int)dbid, (uint64_t)ts, delete_keys ? 1 : 0, sdslen(ranges) ? slots : NULL);
            j += 5;
        } else if (!strcasecmp(item, "FUNCS") && j + 1 < c->argc && sdsEncodedObject(c->argv[j + 1])) {
            if (mmFuncApplySnapshot(objectGetVal(c->argv[j + 1])) != C_OK) break;
            if (c->id != CLIENT_ID_AOF) mmFuncAofWrite(1);
            j += 2;
        } else if (!strcasecmp(item, "LIST") && j + 2 < c->argc && sdsEncodedObject(c->argv[j + 1]) && sdsEncodedObject(c->argv[j + 2])) {
            sds mk = objectGetVal(c->argv[j + 1]), enc = objectGetVal(c->argv[j + 2]);
            if (sdslen(enc) == 0)
                mmListDropState(mk, sdslen(mk));
            else if (mmListLoadState(mk, sdslen(mk), enc, sdslen(enc)) != C_OK)
                break;
            if (c->id != CLIENT_ID_AOF) replicationMMAofListState(mk, sdslen(mk));
            j += 3;
        } else if (!strcasecmp(item, "LISTBASE") && j + 3 < c->argc && sdsEncodedObject(c->argv[j + 1]) &&
                   getLongLongFromObject(c->argv[j + 2], &ts) == C_OK && ts >= 0 && sdsEncodedObject(c->argv[j + 3])) {
            sds mk = objectGetVal(c->argv[j + 1]);
            mmListApplyBase(mk, sdslen(mk), (uint64_t)ts, objectGetVal(c->argv[j + 3]));
            if (c->id != CLIENT_ID_AOF) mvccMarkComposed(mk);
            j += 4;
        } else if (!strcasecmp(item, "LISTCLEAR") && j + 1 < c->argc && !strcasecmp(objectGetVal(c->argv[j + 1]), "ALL")) {
            if (!(server.active_replica && server.multi_master)) mmListClear();
            j += 2;
        } else if (!strcasecmp(item, "LISTGC") && j + 1 < c->argc && getLongLongFromObject(c->argv[j + 1], &ts) == C_OK && ts > 0) {
            mmListGcAll((uint64_t)ts);
            j += 2;
        } else if ((!strcasecmp(item, "OPS") || !strcasecmp(item, "OPSPUT")) && j + 2 < c->argc && sdsEncodedObject(c->argv[j + 1]) &&
                   sdsEncodedObject(c->argv[j + 2])) {
            sds mk = objectGetVal(c->argv[j + 1]), enc = objectGetVal(c->argv[j + 2]);
            int put = !strcasecmp(item, "OPSPUT");
            if (!put && sdslen(enc) == 0)
                mmOpsDropState(mk, sdslen(mk));
            else if ((put ? mmOpsPutEntries(mk, sdslen(mk), enc, sdslen(enc)) : mmOpsLoadState(mk, sdslen(mk), enc, sdslen(enc))) != C_OK)
                break;
            if (c->id != CLIENT_ID_AOF) mvccAofOpsState(mk, sdslen(mk), put ? c->argv[j + 2] : NULL);
            j += 3;
        } else if (!strcasecmp(item, "OPSVAL") && j + 2 < c->argc && sdsEncodedObject(c->argv[j + 1]) &&
                   sdsEncodedObject(c->argv[j + 2])) {
            sds mk = objectGetVal(c->argv[j + 1]), val = objectGetVal(c->argv[j + 2]);
            if (mmOpsSetValue(mk, sdslen(mk), val, sdslen(val)) != C_OK) break;
            j += 3;
        } else if (!strcasecmp(item, "OPSTTL") && j + 2 < c->argc && sdsEncodedObject(c->argv[j + 1]) &&
                   getLongLongFromObject(c->argv[j + 2], &ts) == C_OK) {
            sds mk = objectGetVal(c->argv[j + 1]);
            if (mmOpsSetTtl(mk, sdslen(mk), ts) != C_OK) break;
            j += 3;
        } else if (!strcasecmp(item, "RESET") && j + 2 < c->argc && sdsEncodedObject(c->argv[j + 1]) &&
                   getLongLongFromObject(c->argv[j + 2], &ts) == C_OK && ts > 0) {
            sds mk = objectGetVal(c->argv[j + 1]);
            uint64_t dbid_be;
            if (sdslen(mk) < sizeof(dbid_be)) break;
            memcpy(&dbid_be, mk, sizeof(dbid_be));
            uint64_t dbid = ntohu64(dbid_be);
            if (dbid >= (uint64_t)server.dbnum) break;
            robj *keyobj = createStringObject(mk + sizeof(dbid_be), sdslen(mk) - sizeof(dbid_be));
            if (mvccRaiseReset((int)dbid, keyobj, (uint64_t)ts) && c->id != CLIENT_ID_AOF) mvccMarkComposed(mk);
            decrRefCount(keyobj);
            j += 3;
        } else if (!strcasecmp(item, "GROUP") && j + 4 < c->argc && sdsEncodedObject(c->argv[j + 1]) && sdsEncodedObject(c->argv[j + 2]) &&
                   getLongLongFromObject(c->argv[j + 3], &ts) == C_OK && ts >= 0 && sdsEncodedObject(c->argv[j + 4])) {
            if (mvccStateApplyGroup(objectGetVal(c->argv[j + 1]), objectGetVal(c->argv[j + 2]), (uint64_t)ts, objectGetVal(c->argv[j + 4])) != C_OK) break;
            j += 5;
        } else if (!strcasecmp(item, "OPSGC") && j + 1 < c->argc && getLongLongFromObject(c->argv[j + 1], &ts) == C_OK && ts > 0) {
            if (c->id == CLIENT_ID_AOF)
                mmOpsGcAll((uint64_t)ts);
            else
                mmOpsGcRequest((uint64_t)ts);
            j += 2;
        } else if (!strcasecmp(item, "DROP") && j + 1 < c->argc && server.cluster_enabled) {
            sds ranges = objectGetVal(c->argv[j + 1]);
            unsigned char slots[CLUSTER_SLOTS / 8];
            if (!sdslen(ranges) || mmSlotRangesDecode(ranges, sdslen(ranges), slots) != C_OK) break;
            if (c->id != CLIENT_ID_AOF) mvccAofDrop(slots, 1);
            mvccDropSlots(slots);
            j += 2;
        } else {
            break;
        }
    }
    if (j < c->argc) {
        serverLog(LL_WARNING, "MVCCSTATE: item %d of the record is not valid. The MVCC state of the AOF can be incomplete.", j);
        addReplyError(c, "MVCCSTATE item is not valid");
        return;
    }
    addReply(c, shared.ok);
}

static int mvccStateRioWrite(rio *aof, mvccStateRecord *r) {
    int ok = 1;
    if (r->argc > 1) {
        ok = rioWriteBulkCount(aof, '*', r->argc) != 0;
        for (int j = 0; ok && j < r->argc; j++) {
            robj *o = getDecodedObject(r->argv[j]);
            ok = rioWriteBulkString(aof, objectGetVal(o), sdslen(objectGetVal(o))) != 0;
            decrRefCount(o);
        }
    }
    mvccStateRecordReset(r);
    return ok ? C_OK : C_ERR;
}

typedef struct mvccListRio {
    rio *aof;
    const unsigned char *slots;
    mvccStateRecord *r;
} mvccListRio;

/* Write the log of partial writes of a key as an OPS item (mmOpsForEach()). With slots: only the keys of these slots. */
static int mvccOpsRioWrite(const char *mvcc_key, size_t len, void *privdata) {
    mvccListRio *lr = privdata;
    if (lr->slots) {
        int slot = len >= sizeof(uint64_t) ? (int)keyHashSlot(mvcc_key + sizeof(uint64_t), (int)(len - sizeof(uint64_t))) : 0;
        if (!(lr->slots[slot / 8] & (1 << (slot % 8)))) return C_OK;
    }
    if (lr->r->argc == 0) mvccStateRecordAddClock(lr->r);
    mvccStateRecordAddOps(lr->r, mvcc_key, len);
    if (lr->r->keys == MVCC_STATE_KEYS_PER_RECORD && mvccStateRioWrite(lr->aof, lr->r) == C_ERR) return C_ERR;
    return C_OK;
}

/* Write the list state of a key as a LIST item (mmListForEach()). With slots: only the keys of these slots. */
static int mvccListRioWrite(const char *mvcc_key, size_t len, void *privdata) {
    mvccListRio *lr = privdata;
    if (lr->slots) {
        int slot = len >= sizeof(uint64_t) ? (int)keyHashSlot(mvcc_key + sizeof(uint64_t), (int)(len - sizeof(uint64_t))) : 0;
        if (!(lr->slots[slot / 8] & (1 << (slot % 8)))) return C_OK;
    }
    if (lr->r->argc == 0) mvccStateRecordAddClock(lr->r);
    mvccStateRecordAddList(lr->r, mvcc_key, len);
    if (lr->r->keys == MVCC_STATE_KEYS_PER_RECORD && mvccStateRioWrite(lr->aof, lr->r) == C_ERR) return C_ERR;
    return C_OK;
}

/* AOF rewrite without an RDB preamble: write the full MVCC state as MVCCSTATE records, after the keys. */
int replicationMMRewriteAof(rio *aof) {
    if (!server.active_replica || !server.multi_master || server.mvcc_db_flush_clock == NULL) return C_OK;
    mvccStateRecord r = {0};
    int ret = C_OK;
    mvccStateRecordAddClock(&r);
    for (int d = 0; d < server.dbnum; d++) {
        if (server.mvcc_db_flush_clock[d]) mvccStateRecordAddFlush(&r, d, server.mvcc_db_flush_clock[d], 0, NULL);
        uint64_t *clocks = server.mvcc_slot_flush_clock ? server.mvcc_slot_flush_clock[d] : NULL;
        for (int slot = 0; clocks && slot < CLUSTER_SLOTS; slot++) {
            if (clocks[slot] == 0) continue;
            unsigned char bits[CLUSTER_SLOTS / 8];
            memset(bits, 0, sizeof(bits));
            int last = slot;
            while (last + 1 < CLUSTER_SLOTS && clocks[last + 1] == clocks[slot]) last++;
            for (int k = slot; k <= last; k++) bits[k / 8] |= 1 << (k % 8);
            mvccStateRecordAddFlush(&r, d, clocks[slot], 0, bits);
            slot = last;
        }
    }
    if (mvccStateRioWrite(aof, &r) == C_ERR) ret = C_ERR;
    if (ret == C_OK && server.mvcc_key_clock) {
        dictIterator *di = dictGetSafeIterator(server.mvcc_key_clock);
        dictEntry *de;
        while (ret == C_OK && (de = dictNext(di)) != NULL) {
            uint64_t *clockp = dictGetVal(de);
            if (clockp == NULL || *clockp == 0) continue;
            mvccStateRecordAddKey(&r, dictGetKey(de), *clockp);
            if (r.keys == MVCC_STATE_KEYS_PER_RECORD && mvccStateRioWrite(aof, &r) == C_ERR) ret = C_ERR;
        }
        dictReleaseIterator(di);
    }
    if (ret == C_OK && server.mvcc_key_elems) {
        dictIterator *di = dictGetSafeIterator(server.mvcc_key_elems);
        dictEntry *de;
        while (ret == C_OK && (de = dictNext(di)) != NULL) {
            if (server.mvcc_key_clock && dictFind(server.mvcc_key_clock, dictGetKey(de))) continue;
            mvccStateRecordAddKey(&r, dictGetKey(de), 0);
            if (r.keys == MVCC_STATE_KEYS_PER_RECORD && mvccStateRioWrite(aof, &r) == C_ERR) ret = C_ERR;
        }
        dictReleaseIterator(di);
    }
    if (ret == C_OK && mvccStateRioWrite(aof, &r) == C_ERR) ret = C_ERR;
    mvccListRio lr = {aof, NULL, &r};
    if (ret == C_OK) ret = mmListForEach(mvccListRioWrite, &lr);
    if (ret == C_OK) ret = mmOpsForEach(mvccOpsRioWrite, &lr);
    if (ret == C_OK && mmOpsGcFloor()) {
        mvccStateRecordAdd(&r, createStringObject("OPSGC", 5));
        mvccStateRecordAdd(&r, createStringObjectFromLongLong((long long)mmOpsGcFloor()));
    }
    if (ret == C_OK && mvccStateRioWrite(aof, &r) == C_ERR) ret = C_ERR;
    mvccStateRecordReset(&r);
    zfree(r.argv);
    return ret;
}

/* The snapshot of an atomic slot migration (in the fork child), after the keys: the MVCC state of the slots of the
 * job. First a DROP, so the target replaces any old state of these slots, then the slot flush clocks, the KEY items
 * and the HLC. */
int replicationMMSlotSnapshot(rio *aof, list *slot_ranges) {
    if (!server.active_replica || !server.multi_master) return C_OK;
    unsigned char slots[CLUSTER_SLOTS / 8];
    memset(slots, 0, sizeof(slots));
    listIter li;
    listNode *ln;
    listRewind(slot_ranges, &li);
    while ((ln = listNext(&li)) != NULL) {
        slotRange *range = listNodeValue(ln);
        for (int slot = range->start_slot; slot <= range->end_slot; slot++) slots[slot / 8] |= 1 << (slot % 8);
    }
    mvccStateRecord r = {0};
    int ret = C_OK;
    mvccStateRecordAddClock(&r);
    mvccStateRecordAddDrop(&r, slots);
    for (int d = 0; server.mvcc_slot_flush_clock && d < server.dbnum; d++) {
        uint64_t *clocks = server.mvcc_slot_flush_clock[d];
        for (int slot = 0; clocks && slot < CLUSTER_SLOTS; slot++) {
            if (clocks[slot] == 0 || !(slots[slot / 8] & (1 << (slot % 8)))) continue;
            unsigned char bits[CLUSTER_SLOTS / 8];
            memset(bits, 0, sizeof(bits));
            bits[slot / 8] |= 1 << (slot % 8);
            mvccStateRecordAddFlush(&r, d, clocks[slot], 0, bits);
        }
    }
    if (mvccStateRioWrite(aof, &r) == C_ERR) ret = C_ERR;
    for (int slot = 0; ret == C_OK && slot < CLUSTER_SLOTS; slot++) {
        if (!(slots[slot / 8] & (1 << (slot % 8)))) continue;
        size_t count;
        sds *keys = mvccSlotStateKeys(slot, &count);
        for (size_t j = 0; ret == C_OK && j < count; j++) {
            dictEntry *ce = server.mvcc_key_clock ? dictFind(server.mvcc_key_clock, keys[j]) : NULL;
            uint64_t *clockp = ce ? dictGetVal(ce) : NULL;
            if (r.argc == 0) mvccStateRecordAddClock(&r);
            mvccStateRecordAddKey(&r, keys[j], clockp ? *clockp : 0);
            if (r.keys == MVCC_STATE_KEYS_PER_RECORD && mvccStateRioWrite(aof, &r) == C_ERR) ret = C_ERR;
        }
        mvccFreeKeys(keys, count);
    }
    if (ret == C_OK && mvccStateRioWrite(aof, &r) == C_ERR) ret = C_ERR;
    mvccListRio lr = {aof, slots, &r};
    if (ret == C_OK) ret = mmListForEach(mvccListRioWrite, &lr);
    if (ret == C_OK) ret = mmOpsForEach(mvccOpsRioWrite, &lr);
    if (ret == C_OK && mvccStateRioWrite(aof, &r) == C_ERR) ret = C_ERR;
    mvccStateRecordReset(&r);
    zfree(r.argv);
    return ret;
}

/* The base of an AOF (RDB preamble) is loaded: take its MVCC state, as from an RDB at startup. The origin ID of the
 * base is used only before this process sets its origin ID (startup). Without multi-master only the clocks of the
 * function libraries are used (a plain replica of a multi-master node). */
void replicationMMAofBaseLoaded(const rdbSaveInfo *rsi) {
    if (rsi && !(server.active_replica && server.multi_master)) mmFuncLoadRdb(rsi);
    if (rsi == NULL || !server.active_replica || !server.multi_master) return;
    if (server.rreplay_boot_seq == 0) replicationApplyRdbOrigin(rsi);
    replicationApplyRdbMVCCState(rsi);
    replicationMMCoverLoad(rsi, 0, 1);
    replicationApplyRdbRReplaySeen(rsi);
}

/* An AOF load starts: the MVCC state comes only from the AOF. */
void replicationMMAofLoadStart(void) {
    if (!server.active_replica || !server.multi_master) return;
    replicationApplyRdbMVCCState(NULL);
    if (mvcc_aof_dirty) dictEmpty(mvcc_aof_dirty, NULL);
}

/* ---- Function libraries in multi-master (T-117, val-specs 011) ----
 * Each library name has a clock (ts, tie-break) of its last LOAD or DELETE, and FUNCTION FLUSH has one flush clock.
 * The last write of a name wins (LWW), as for a key. Two libraries with different names can have a function of the same
 * name: then the library with the newer clock is active, and the other library is inactive (its code stays in the
 * state, and it becomes active again when the conflict goes away). The active set is the same on all nodes that know
 * the same libraries: mmFuncRebuild() adds the libraries in the order of their clocks, newest first. */

typedef struct mmFuncEntry {
    uint64_t ts;
    sds tie;
    sds code;
    int deleted;
} mmFuncEntry;

typedef struct mmFuncItem {
    sds name;
    uint64_t ts;
    sds tie;
    sds code;
    int deleted;
} mmFuncItem;

static dict *mm_func_state = NULL;
static uint64_t mm_func_flush_clock = 0;
static list *mm_func_merge_codes = NULL;

static void mmFuncEntryRelease(mmFuncEntry *e) {
    if (e == NULL) return;
    sdsfree(e->tie);
    sdsfree(e->code);
    zfree(e);
}

static void mmFuncStateEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    mmFuncEntryRelease(dictGetVal(de));
    zfree(de);
}

static dictType mmFuncStateDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmFuncStateEntryFree,
};

static mmFuncEntry *mmFuncGet(sds name) {
    return mm_func_state ? dictFetchValue(mm_func_state, name) : NULL;
}

/* Set the state of a library. code: the code of a library that is not active, else NULL. */
static void mmFuncSet(sds name, uint64_t ts, const char *tie, const char *code, int deleted) {
    if (mm_func_state == NULL) mm_func_state = dictCreate(&mmFuncStateDictType);
    mmFuncEntry *e = dictFetchValue(mm_func_state, name);
    if (e == NULL) {
        e = zcalloc(sizeof(*e));
        dictAdd(mm_func_state, sdsdup(name), e);
    }
    sds new_code = code ? sdsnew(code) : NULL;
    sdsfree(e->tie);
    sdsfree(e->code);
    e->ts = ts;
    e->tie = sdsnew(tie ? tie : "");
    e->code = new_code;
    e->deleted = deleted;
}

static void mmFuncStateClear(void) {
    if (mm_func_state) dictEmpty(mm_func_state, NULL);
    mm_func_flush_clock = 0;
}

/* Order of two versions of a library: the clock, then the tie-break, then the code (libraries from before multi-master
 * have clock 0). Return 1 if the first version is newer. */
static int mmFuncNewer(uint64_t ts, const char *tie, const char *code, uint64_t cts, const char *ctie, const char *ccode) {
    if (ts != cts) return ts > cts;
    int c = strcmp(tie ? tie : "", ctie ? ctie : "");
    if (c) return c > 0;
    return strcmp(code ? code : "", ccode ? ccode : "") > 0;
}

static unsigned long mmFuncInactiveCount(void) {
    unsigned long n = 0;
    if (mm_func_state == NULL) return 0;
    dictIterator *di = dictGetIterator(mm_func_state);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmFuncEntry *e = dictGetVal(de);
        n += !e->deleted && e->code != NULL;
    }
    dictReleaseIterator(di);
    return n;
}

static int mmFuncLiveCmp(const void *a, const void *b) {
    const functionsMMLib *x = a, *y = b;
    mmFuncEntry *ex = mmFuncGet(x->name), *ey = mmFuncGet(y->name);
    uint64_t tx = ex ? ex->ts : 0, ty = ey ? ey->ts : 0;
    if (tx != ty) return tx > ty ? -1 : 1;
    int c = strcmp(ex ? ex->tie : "", ey ? ey->tie : "");
    if (c) return -c;
    return -strcmp(x->name, y->name);
}

/* Make the active libraries the result of the rule: all known libraries (the active libraries and the inactive
 * libraries of the state), newest clock first, and a library is active if none of its functions is in a newer active
 * library. A library whose code does not compile on this node is also inactive. */
static void mmFuncRebuild(void) {
    dict *active = functionsLibGet();
    unsigned long cap = dictSize(active) + mmFuncInactiveCount();
    functionsMMLib *libs = zcalloc(sizeof(*libs) * (cap ? cap : 1));
    int n = 0;
    dictIterator *di = dictGetIterator(active);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        functionLibInfo *li = dictGetVal(de);
        mmFuncEntry *e = mmFuncGet(li->name);
        if (e && (e->deleted || e->code)) continue;
        libs[n].name = sdsdup(li->name);
        libs[n].code = sdsdup(li->code);
        n++;
    }
    dictReleaseIterator(di);
    if (mm_func_state) {
        di = dictGetIterator(mm_func_state);
        while ((de = dictNext(di)) != NULL) {
            mmFuncEntry *e = dictGetVal(de);
            if (e->deleted || e->code == NULL) continue;
            libs[n].name = sdsdup(dictGetKey(de));
            libs[n].code = sdsdup(e->code);
            n++;
        }
        dictReleaseIterator(di);
    }
    qsort(libs, n, sizeof(*libs), mmFuncLiveCmp);
    functionsMMRebuild(libs, n);
    for (int i = 0; i < n; i++) {
        mmFuncEntry *e = mmFuncGet(libs[i].name);
        if (libs[i].registered) {
            if (e && e->code) {
                sdsfree(e->code);
                e->code = NULL;
            }
        } else {
            if (e == NULL) {
                mmFuncSet(libs[i].name, 0, "", libs[i].code, 0);
            } else if (e->code == NULL) {
                e->code = sdsdup(libs[i].code);
            }
            if (libs[i].conflict)
                serverLog(LL_WARNING, "MM functions: library '%s' is not active: its function '%s' is also in a library with a newer clock.",
                          libs[i].name, libs[i].err ? libs[i].err : "?");
            else
                serverLog(LL_WARNING, "MM functions: library '%s' is not active: it does not load on this node: %s",
                          libs[i].name, libs[i].err ? libs[i].err : "unknown error");
        }
        sdsfree(libs[i].name);
        sdsfree(libs[i].code);
        sdsfree(libs[i].err);
    }
    zfree(libs);
}

static void mmFuncRebuildIfInactive(void) {
    if (mmFuncInactiveCount()) mmFuncRebuild();
}

/* Current version of a library name: its state, or an active library without state (clock 0). Return 0 if not known. */
static int mmFuncCurrent(sds name, uint64_t *ts, const char **tie, const char **code, int *deleted) {
    mmFuncEntry *e = mmFuncGet(name);
    sds active = functionsLibraryCodeOf(name);
    *ts = e ? e->ts : 0;
    *tie = e ? e->tie : "";
    *deleted = e ? e->deleted : 0;
    *code = e && e->code ? e->code : active;
    return e != NULL || active != NULL;
}

/* A LOAD of a library with clock (ts, tie). Return 1 if the state changed. *rebuild: the active libraries must be
 * computed again (mmFuncRebuild()). */
static int mmFuncApplyLoad(sds code, uint64_t ts, const char *tie, int *rebuild) {
    sds name = functionsLibraryNameOfCode(code);
    if (name == NULL) {
        serverLog(LL_WARNING, "MM functions: a library from a peer has no valid metadata line. It is ignored.");
        return 0;
    }
    uint64_t cts;
    const char *ctie, *ccode;
    int cdeleted;
    int known = mmFuncCurrent(name, &cts, &ctie, &ccode, &cdeleted);
    if ((mm_func_flush_clock && ts <= mm_func_flush_clock) ||
        (known && !mmFuncNewer(ts, tie, code, cts, ctie, cdeleted ? NULL : ccode))) {
        sdsfree(name);
        return 0;
    }
    mmFuncEntry *e = mmFuncGet(name);
    int active_same = !cdeleted && !(e && e->code) && ccode && !strcmp(ccode, code);
    mmFuncSet(name, ts, tie, active_same ? NULL : code, 0);
    if (!active_same) *rebuild = 1;
    sdsfree(name);
    return 1;
}

/* A DELETE of a library with clock (ts, tie). Return 1 if the state changed. */
static int mmFuncApplyDelete(sds name, uint64_t ts, const char *tie, int *rebuild) {
    uint64_t cts;
    const char *ctie, *ccode;
    int cdeleted;
    int known = mmFuncCurrent(name, &cts, &ctie, &ccode, &cdeleted);
    if ((mm_func_flush_clock && ts <= mm_func_flush_clock) ||
        (known && !mmFuncNewer(ts, tie, NULL, cts, ctie, cdeleted ? NULL : ccode)))
        return 0;
    int was_active = functionsLibraryDelete(name);
    mmFuncSet(name, ts, tie, NULL, 1);
    if (was_active && mmFuncInactiveCount()) *rebuild = 1;
    return 1;
}

/* A FUNCTION FLUSH with clock ts: remove each library and each state that is not newer. Return 1 if the state changed. */
static int mmFuncApplyFlush(uint64_t ts, int *rebuild) {
    if (ts <= mm_func_flush_clock) return 0;
    mm_func_flush_clock = ts;
    list *victims = listCreate();
    listSetFreeMethod(victims, sdsfreeVoid);
    dictIterator *di = dictGetIterator(functionsLibGet());
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        functionLibInfo *li = dictGetVal(de);
        mmFuncEntry *e = mmFuncGet(li->name);
        if ((e ? e->ts : 0) <= ts) listAddNodeTail(victims, sdsdup(li->name));
    }
    dictReleaseIterator(di);
    int removed = 0;
    listIter li;
    listNode *ln;
    listRewind(victims, &li);
    while ((ln = listNext(&li)) != NULL) removed += functionsLibraryDelete(listNodeValue(ln));
    listEmpty(victims);
    if (mm_func_state) {
        di = dictGetIterator(mm_func_state);
        while ((de = dictNext(di)) != NULL) {
            mmFuncEntry *e = dictGetVal(de);
            if (e->ts <= ts) listAddNodeTail(victims, sdsdup(dictGetKey(de)));
        }
        dictReleaseIterator(di);
        listRewind(victims, &li);
        while ((ln = listNext(&li)) != NULL) dictDelete(mm_func_state, listNodeValue(ln));
    }
    listRelease(victims);
    if (removed && mmFuncInactiveCount()) *rebuild = 1;
    return 1;
}

static int mmFuncIsPayload(struct serverCommand *cmd) {
    return cmd != NULL && (cmd->proc == functionLoadCommand || cmd->proc == functionDeleteCommand || cmd->proc == functionFlushCommand);
}

/* Encode the state: [u64 flush clock][u32 count] then count x ([u32 name length][name][u64 ts][u16 tie-break length]
 * [tie-break][u8 flags][u32 code length][code]). Flags: 1 deleted, 2 the code is in the item, 4 not active.
 * with_active_code: also the active libraries with their code (an AOF record, which must give all libraries). Else only
 * the code of the libraries that are not active (an RDB, whose function section has the active libraries). */
static sds mmFuncEncode(int with_active_code) {
    sds items = sdsempty();
    uint32_t count = 0;
    dictIterator *di;
    dictEntry *de;
    dict *active = functionsLibGet();
    for (int pass = 0; pass < 2; pass++) {
        if (pass == 0 && mm_func_state == NULL) continue;
        di = dictGetIterator(pass == 0 ? mm_func_state : active);
        while ((de = dictNext(di)) != NULL) {
            sds name = dictGetKey(de);
            mmFuncEntry *e = mmFuncGet(name);
            if (pass == 1 && e != NULL) continue;
            sds active_code = functionsLibraryCodeOf(name);
            const char *code = NULL;
            uint8_t flags = 0;
            if (e && e->deleted) {
                flags = 1;
            } else if (e && e->code) {
                flags = 2 | 4;
                code = e->code;
            } else if (with_active_code && active_code) {
                flags = 2;
                code = active_code;
            } else if (pass == 1 || active_code == NULL) {
                continue;
            }
            uint32_t len_be = htonl((uint32_t)sdslen(name));
            uint64_t ts_be = htonu64(e ? e->ts : 0);
            const char *tie = e ? e->tie : "";
            uint16_t tie_be = htons((uint16_t)strlen(tie));
            uint32_t code_be = htonl(code ? (uint32_t)strlen(code) : 0);
            items = sdscatlen(items, &len_be, sizeof(len_be));
            items = sdscatlen(items, name, sdslen(name));
            items = sdscatlen(items, &ts_be, sizeof(ts_be));
            items = sdscatlen(items, &tie_be, sizeof(tie_be));
            items = sdscatlen(items, tie, strlen(tie));
            items = sdscatlen(items, &flags, 1);
            items = sdscatlen(items, &code_be, sizeof(code_be));
            if (code) items = sdscatlen(items, code, strlen(code));
            count++;
        }
        dictReleaseIterator(di);
    }
    uint64_t flush_be = htonu64(mm_func_flush_clock);
    uint32_t count_be = htonl(count);
    sds s = sdsnewlen(&flush_be, sizeof(flush_be));
    s = sdscatlen(s, &count_be, sizeof(count_be));
    s = sdscatsds(s, items);
    sdsfree(items);
    return s;
}

static void mmFuncItemsFree(mmFuncItem *items, int n) {
    for (int i = 0; i < n; i++) {
        sdsfree(items[i].name);
        sdsfree(items[i].tie);
        sdsfree(items[i].code);
    }
    zfree(items);
}

/* Decode mmFuncEncode(). Return the items (the caller frees them with mmFuncItemsFree()), or NULL if the value is not valid. */
static mmFuncItem *mmFuncDecode(const char *p, size_t len, uint64_t *flush, int *count) {
    const char *end = p + len;
    uint64_t flush_be;
    uint32_t count_be;
    if (!mvccDecodeBytes(&p, end, &flush_be, sizeof(flush_be)) || !mvccDecodeBytes(&p, end, &count_be, sizeof(count_be))) return NULL;
    uint32_t n = ntohl(count_be);
    if (n > (uint32_t)(end - p)) return NULL;
    mmFuncItem *items = zcalloc(sizeof(*items) * (n ? n : 1));
    for (uint32_t i = 0; i < n; i++) {
        uint32_t name_be, code_be;
        uint64_t ts_be;
        uint16_t tie_be;
        uint8_t flags;
        if (!mvccDecodeBytes(&p, end, &name_be, sizeof(name_be)) || (size_t)(end - p) < ntohl(name_be)) goto bad;
        items[i].name = sdsnewlen(p, ntohl(name_be));
        p += ntohl(name_be);
        if (!mvccDecodeBytes(&p, end, &ts_be, sizeof(ts_be)) || !mvccDecodeBytes(&p, end, &tie_be, sizeof(tie_be)) ||
            (size_t)(end - p) < ntohs(tie_be))
            goto bad;
        items[i].ts = ntohu64(ts_be);
        items[i].tie = sdsnewlen(p, ntohs(tie_be));
        p += ntohs(tie_be);
        if (!mvccDecodeBytes(&p, end, &flags, 1) || !mvccDecodeBytes(&p, end, &code_be, sizeof(code_be)) ||
            (size_t)(end - p) < ntohl(code_be))
            goto bad;
        items[i].deleted = flags & 1;
        if (flags & 2) items[i].code = sdsnewlen(p, ntohl(code_be));
        p += ntohl(code_be);
    }
    if (p != end) goto bad;
    *flush = ntohu64(flush_be);
    *count = (int)n;
    return items;
bad:
    mmFuncItemsFree(items, (int)n);
    return NULL;
}

/* Write the full state of the libraries (also their code) to the AOF as an MVCCSTATE FUNCS record. queued: the record
 * goes after the commands of the current execution unit. */
static void mmFuncAofWrite(int queued) {
    if (server.aof_state == AOF_OFF || server.loading) return;
    mvccStateRecord r = {0};
    mvccStateRecordAdd(&r, createStringObject("FUNCS", 5));
    mvccStateRecordAdd(&r, createObject(OBJ_STRING, mmFuncEncode(1)));
    mvccStateRecordWrite(&r, queued);
    zfree(r.argv);
}

/* MVCCSTATE FUNCS <state>: make the state and the active libraries the state of the record (mmFuncEncode(1)). */
static int mmFuncApplySnapshot(sds blob) {
    uint64_t flush;
    int n;
    mmFuncItem *items = mmFuncDecode(blob, sdslen(blob), &flush, &n);
    if (items == NULL) return C_ERR;
    list *victims = listCreate();
    listSetFreeMethod(victims, sdsfreeVoid);
    dictIterator *di = dictGetIterator(functionsLibGet());
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        functionLibInfo *li = dictGetVal(de);
        int keep = 0;
        for (int i = 0; i < n && !keep; i++)
            keep = !strcmp(items[i].name, li->name) && !items[i].deleted && items[i].code && !strcmp(items[i].code, li->code);
        if (!keep) listAddNodeTail(victims, sdsdup(li->name));
    }
    dictReleaseIterator(di);
    listIter li;
    listNode *ln;
    listRewind(victims, &li);
    while ((ln = listNext(&li)) != NULL) functionsLibraryDelete(listNodeValue(ln));
    listRelease(victims);
    mmFuncStateClear();
    mm_func_flush_clock = flush;
    for (int i = 0; i < n; i++) {
        if (items[i].deleted)
            mmFuncSet(items[i].name, items[i].ts, items[i].tie, NULL, 1);
        else if (items[i].code)
            mmFuncSet(items[i].name, items[i].ts, items[i].tie, items[i].code, 0);
    }
    mmFuncItemsFree(items, n);
    mmFuncRebuild();
    return C_OK;
}

/* A FUNCTION LOAD, DELETE or FLUSH of a replayed frame (the payload of the origin is FUNCTION LOAD REPLACE <code>,
 * FUNCTION DELETE <name> or FUNCTION FLUSH). Apply it with LWW. */
static int mmFuncApplyFrame(struct serverCommand *cmd, robj **argv, int argc, uint64_t ts, const char *tie) {
    int changed = 0, rebuild = 0;
    robj *arg = argc > 2 ? getDecodedObject(argv[argc - 1]) : NULL;
    if (cmd->proc == functionLoadCommand && arg)
        changed = mmFuncApplyLoad(objectGetVal(arg), ts, tie, &rebuild);
    else if (cmd->proc == functionDeleteCommand && arg)
        changed = mmFuncApplyDelete(objectGetVal(arg), ts, tie, &rebuild);
    else if (cmd->proc == functionFlushCommand)
        changed = mmFuncApplyFlush(ts, &rebuild);
    if (arg) decrRefCount(arg);
    if (rebuild) mmFuncRebuild();
    if (!changed) return RREPLAY_APPLY_STALE;
    server.dirty++;
    mmFuncAofWrite(1);
    return RREPLAY_APPLY_RELAY;
}

/* The state of a local FUNCTION LOAD, DELETE or FLUSH that goes to the peers with clock (ts, tie). The command was
 * applied: a loaded library is active. */
static void mmFuncStampLocal(struct serverCommand *cmd, robj **argv, int argc, uint64_t ts, const char *tie) {
    robj *arg = argc > 2 ? getDecodedObject(argv[argc - 1]) : NULL;
    if (cmd->proc == functionLoadCommand && arg) {
        sds name = functionsLibraryNameOfCode(objectGetVal(arg));
        if (name) mmFuncSet(name, ts, tie, NULL, 0);
        sdsfree(name);
    } else if (cmd->proc == functionDeleteCommand && arg) {
        mmFuncSet(objectGetVal(arg), ts, tie, NULL, 1);
    } else if (cmd->proc == functionFlushCommand) {
        mmFuncStateClear();
        mm_func_flush_clock = ts;
    }
    if (arg) decrRefCount(arg);
    mmFuncRebuildIfInactive();
    mmFuncAofWrite(0);
}

/* FUNCTION DELETE of a library that is not active: remove its code. The clock of the delete comes when the command goes
 * to the peers. Return 1 if there was such a library. */
int replicationMMFuncDeleteInactive(sds name) {
    mmFuncEntry *e = mmFuncGet(name);
    if (e == NULL || e->deleted || e->code == NULL) return 0;
    sdsfree(e->code);
    e->code = NULL;
    e->deleted = 1;
    return 1;
}

/* Save the state of the libraries as the RDB AUX field "mm-funcs" (only if there is state). */
int replicationMMFuncSaveAux(rio *rdb) {
    if ((mm_func_state == NULL || dictSize(mm_func_state) == 0) && mm_func_flush_clock == 0) return 0;
    sds blob = mmFuncEncode(0);
    int ret = rdbSaveAuxField(rdb, "mm-funcs", 8, blob, sdslen(blob));
    sdsfree(blob);
    return ret == -1 ? -1 : 0;
}

/* AOF rewrite without an RDB preamble: write the state of the libraries after the libraries. */
int replicationMMFuncRewriteAof(rio *aof) {
    if ((mm_func_state == NULL || dictSize(mm_func_state) == 0) && mm_func_flush_clock == 0) return C_OK;
    mvccStateRecord r = {0};
    mvccStateRecordAdd(&r, createStringObject("FUNCS", 5));
    mvccStateRecordAdd(&r, createObject(OBJ_STRING, mmFuncEncode(1)));
    int ret = mvccStateRioWrite(aof, &r);
    zfree(r.argv);
    return ret;
}

/* Replace the state of the libraries with the state of an RDB (NULL: no state). The function section of the RDB gave
 * the active libraries. */
static void mmFuncLoadRdb(const rdbSaveInfo *rsi) {
    mmFuncStateClear();
    if (rsi == NULL || rsi->mm_funcs_aux == NULL) return;
    uint64_t flush;
    int n;
    mmFuncItem *items = mmFuncDecode(rsi->mm_funcs_aux, sdslen(rsi->mm_funcs_aux), &flush, &n);
    if (items == NULL) {
        serverLog(LL_WARNING, "MM functions: the mm-funcs AUX field of the RDB is not valid. The libraries have no clocks.");
        return;
    }
    mm_func_flush_clock = flush;
    for (int i = 0; i < n; i++) {
        if (items[i].deleted)
            mmFuncSet(items[i].name, items[i].ts, items[i].tie, NULL, 1);
        else if (items[i].code)
            mmFuncSet(items[i].name, items[i].ts, items[i].tie, items[i].code, 0);
        else if (functionsLibraryCodeOf(items[i].name))
            mmFuncSet(items[i].name, items[i].ts, items[i].tie, NULL, 0);
    }
    mmFuncItemsFree(items, n);
    mmFuncRebuildIfInactive();
}

/* A full sync with merge: keep each library of the function section of the RDB of the peer, for mmFuncMergeRdb(). */
void replicationMMFuncMergeCollect(sds code) {
    if (mm_func_merge_codes == NULL) {
        mm_func_merge_codes = listCreate();
        listSetFreeMethod(mm_func_merge_codes, sdsfreeVoid);
    }
    listAddNodeTail(mm_func_merge_codes, sdsdup(code));
}

static void mmFuncMergeDiscard(void) {
    if (mm_func_merge_codes) listEmpty(mm_func_merge_codes);
}

/* Merge the libraries of the RDB of a peer with LWW: its flush clock, its active libraries (function section, with the
 * clocks of its mm-funcs AUX field, else clock 0), its inactive libraries and its deletes. */
static void mmFuncMergeRdb(const rdbSaveInfo *rsi) {
    uint64_t flush = 0;
    int n = 0;
    mmFuncItem *items = NULL;
    if (rsi && rsi->mm_funcs_aux) {
        items = mmFuncDecode(rsi->mm_funcs_aux, sdslen(rsi->mm_funcs_aux), &flush, &n);
        if (items == NULL) serverLog(LL_WARNING, "MM functions: the mm-funcs AUX field of the peer is not valid. Its libraries have clock 0.");
    }
    int changed = 0, rebuild = 0;
    if (flush) changed |= mmFuncApplyFlush(flush, &rebuild);
    for (int i = 0; i < n; i++)
        if (items[i].deleted) changed |= mmFuncApplyDelete(items[i].name, items[i].ts, items[i].tie, &rebuild);
    for (int i = 0; i < n; i++)
        if (!items[i].deleted && items[i].code) changed |= mmFuncApplyLoad(items[i].code, items[i].ts, items[i].tie, &rebuild);
    listIter li;
    listNode *ln;
    if (mm_func_merge_codes) listRewind(mm_func_merge_codes, &li);
    while (mm_func_merge_codes && (ln = listNext(&li)) != NULL) {
        sds code = listNodeValue(ln);
        sds name = functionsLibraryNameOfCode(code);
        if (name == NULL) continue;
        uint64_t ts = 0;
        const char *tie = "";
        for (int i = 0; i < n; i++) {
            if (strcmp(items[i].name, name) || items[i].deleted || items[i].code) continue;
            ts = items[i].ts;
            tie = items[i].tie;
        }
        changed |= mmFuncApplyLoad(code, ts, tie, &rebuild);
        sdsfree(name);
    }
    if (items) mmFuncItemsFree(items, n);
    mmFuncMergeDiscard();
    if (rebuild) mmFuncRebuild();
    if (changed) {
        server.dirty++;
        mvccMergeNoteChange();
    }
}

/* Remove the deletes of libraries that are older than the cutoff of the tombstone GC. */
static void mmFuncGc(uint64_t cutoff) {
    if (mm_func_state == NULL || cutoff == 0) return;
    list *victims = listCreate();
    listSetFreeMethod(victims, sdsfreeVoid);
    dictIterator *di = dictGetIterator(mm_func_state);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmFuncEntry *e = dictGetVal(de);
        if (e->deleted && e->ts < cutoff) listAddNodeTail(victims, sdsdup(dictGetKey(de)));
    }
    dictReleaseIterator(di);
    listIter li;
    listNode *ln;
    listRewind(victims, &li);
    while ((ln = listNext(&li)) != NULL) dictDelete(mm_func_state, listNodeValue(ln));
    listRelease(victims);
}

static int mmFuncNameCmp(const void *a, const void *b) {
    return strcmp(*(const sds *)a, *(const sds *)b);
}

/* INFO: the number of libraries that are not active, the number of deletes in the state, and a digest of the libraries
 * (names, clocks, code, active or not) and of the flush clock. Two nodes with the same libraries have the same digest. */
void replicationMMFuncInfo(unsigned long *inactive, unsigned long *deletes, unsigned long long *digest) {
    dict *active = functionsLibGet();
    unsigned long cap = dictSize(active) + (mm_func_state ? dictSize(mm_func_state) : 0);
    sds *names = zmalloc(sizeof(sds) * (cap ? cap : 1));
    unsigned long n = 0;
    *inactive = 0;
    *deletes = 0;
    dictIterator *di = dictGetIterator(active);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) names[n++] = dictGetKey(de);
    dictReleaseIterator(di);
    if (mm_func_state) {
        di = dictGetIterator(mm_func_state);
        while ((de = dictNext(di)) != NULL) {
            mmFuncEntry *e = dictGetVal(de);
            *deletes += e->deleted;
            if (e->deleted || e->code == NULL) continue;
            (*inactive)++;
            names[n++] = dictGetKey(de);
        }
        dictReleaseIterator(di);
    }
    qsort(names, n, sizeof(sds), mmFuncNameCmp);
    uint64_t flush_be = htonu64(mm_func_flush_clock);
    uint64_t crc = crc64(0, (unsigned char *)&flush_be, sizeof(flush_be));
    for (unsigned long i = 0; i < n; i++) {
        mmFuncEntry *e = mmFuncGet(names[i]);
        const char *code = e && e->code ? e->code : functionsLibraryCodeOf(names[i]);
        uint64_t ts_be = htonu64(e ? e->ts : 0);
        unsigned char is_active = !(e && e->code);
        crc = crc64(crc, (unsigned char *)names[i], sdslen(names[i]) + 1);
        crc = crc64(crc, (unsigned char *)&ts_be, sizeof(ts_be));
        crc = crc64(crc, (unsigned char *)(e ? e->tie : ""), e ? sdslen(e->tie) + 1 : 1);
        crc = crc64(crc, &is_active, 1);
        if (code) crc = crc64(crc, (unsigned char *)code, strlen(code));
    }
    zfree(names);
    *digest = crc;
}

static int mvccIsCollection(robj *o) {
    return o != NULL && (o->type == OBJ_HASH || o->type == OBJ_SET || o->type == OBJ_ZSET || o->type == OBJ_STREAM || o->type == OBJ_PATH_HASH);
}

static int mvccStreamIdCompare(const void *a, const void *b) {
    return streamCompareID((streamID *)a, (streamID *)b);
}

/* The fields and values of stream entry name as one value, to compare two entries. NULL if there is no such entry. */
static robj *mvccStreamEntryValue(robj *o, sds name) {
    streamID id;
    robj nameobj;
    initStaticStringObject(nameobj, name);
    if (streamGenericParseIDOrReply(NULL, &nameobj, &id, 0, 1, NULL) != C_OK) return NULL;
    streamIterator si;
    streamIteratorStart(&si, objectGetVal(o), &id, &id, 0);
    streamID cur;
    int64_t nf;
    sds v = NULL;
    if (streamIteratorGetID(&si, &cur, &nf)) {
        v = sdsfromlonglong(nf);
        while (nf--) {
            unsigned char *f, *val;
            int64_t flen, vlen;
            streamIteratorGetField(&si, &f, &val, &flen, &vlen);
            v = sdscatfmt(v, ":%I:", flen);
            v = sdscatlen(v, f, flen);
            v = sdscatfmt(v, ":%I:", vlen);
            v = sdscatlen(v, val, vlen);
        }
    }
    streamIteratorStop(&si);
    return v ? createObject(OBJ_STRING, v) : NULL;
}

/* MVCCXADD <key> with the entries ids[0..count) of stream src, in ID order. Return NULL if src has none of them. If src
 * has none of them and ids has 0-0 (the element of an MKSTREAM), return MVCCXADD <key> 0-0 0: the key stays. */
static robj **mvccStreamAddArgv(robj *keyobj, robj *src, streamID *ids, size_t count, int *out_argc) {
    qsort(ids, count, sizeof(streamID), mvccStreamIdCompare);
    size_t cap = 16, argc = 2;
    int create = count > 0 && ids[0].ms == 0 && ids[0].seq == 0;
    robj **argv = zmalloc(sizeof(robj *) * cap);
    argv[0] = createStringObject("MVCCXADD", 8);
    argv[1] = keyobj;
    incrRefCount(keyobj);
    for (size_t i = 0; i < count; i++) {
        replicationMMMergeYield(1);
        streamIterator si;
        streamIteratorStart(&si, objectGetVal(src), &ids[i], &ids[i], 0);
        streamID cur;
        int64_t nf;
        if (streamIteratorGetID(&si, &cur, &nf)) {
            if (argc + 2 + nf * 2 > cap) {
                cap = (argc + 2 + nf * 2) * 2;
                argv = zrealloc(argv, sizeof(robj *) * cap);
            }
            argv[argc++] = createObject(OBJ_STRING, createStreamIDString(&cur));
            argv[argc++] = createStringObjectFromLongLong(nf);
            while (nf--) {
                unsigned char *f, *v;
                int64_t flen, vlen;
                streamIteratorGetField(&si, &f, &v, &flen, &vlen);
                argv[argc++] = createStringObject((char *)f, flen);
                argv[argc++] = createStringObject((char *)v, vlen);
            }
        }
        streamIteratorStop(&si);
    }
    if (argc == 2 && create) {
        argv[argc++] = createStringObject("0-0", 3);
        argv[argc++] = createStringObjectFromLongLong(0);
    }
    if (argc == 2) {
        freeOwnedArgvVector(argv, (int)argc);
        return NULL;
    }
    *out_argc = (int)argc;
    return argv;
}

/* Add the ID of stream element name to ids (grown as needed). */
static void mvccStreamIdsAdd(streamID **ids, size_t *count, size_t *cap, sds name) {
    streamID id;
    robj nameobj;
    initStaticStringObject(nameobj, name);
    if (streamGenericParseIDOrReply(NULL, &nameobj, &id, 0, 1, NULL) != C_OK) return;
    if (*count == *cap) {
        *cap = *cap ? *cap * 2 : 64;
        *ids = zrealloc(*ids, sizeof(streamID) * *cap);
    }
    (*ids)[(*count)++] = id;
}

static void mvccAddName(dict *names, sds name) {
    if (dictFind(names, name) == NULL) dictAdd(names, sdsdup(name), NULL);
}

static void mvccAddObjectNames(dict *names, robj *o) {
    if (o == NULL) return;
    if (o->type == OBJ_PATH_HASH) {
        mvccPathHashAddNames(names, o);
    } else if (o->type == OBJ_HASH) {
        hashTypeIterator hi;
        hashTypeInitIterator(o, &hi);
        while (hashTypeNext(&hi) != C_ERR) {
            replicationMMMergeYield(1);
            sds f = hashTypeCurrentObjectNewSds(&hi, OBJ_HASH_FIELD);
            mvccAddName(names, f);
            sdsfree(f);
        }
        hashTypeResetIterator(&hi);
    } else if (o->type == OBJ_SET) {
        setTypeIterator *si = setTypeInitIterator(o);
        sds m;
        while ((m = setTypeNextObject(si)) != NULL) {
            replicationMMMergeYield(1);
            mvccAddName(names, m);
            sdsfree(m);
        }
        setTypeReleaseIterator(si);
    } else if (o->type == OBJ_STREAM) {
        streamIterator si;
        streamIteratorStart(&si, objectGetVal(o), NULL, NULL, 0);
        streamID id;
        int64_t nf;
        while (streamIteratorGetID(&si, &id, &nf)) {
            replicationMMMergeYield(1);
            while (nf--) {
                unsigned char *f, *v;
                int64_t flen, vlen;
                streamIteratorGetField(&si, &f, &v, &flen, &vlen);
            }
            sds m = createStreamIDString(&id);
            mvccAddName(names, m);
            sdsfree(m);
        }
        streamIteratorStop(&si);
    } else if (o->encoding == OBJ_ENCODING_LISTPACK) {
        unsigned char *zl = objectGetVal(o);
        unsigned char *eptr = lpSeek(zl, 0), *sptr = eptr ? lpNext(zl, eptr) : NULL;
        while (eptr != NULL) {
            unsigned int vlen;
            long long vll;
            unsigned char *vstr = lpGetValue(eptr, &vlen, &vll);
            replicationMMMergeYield(1);
            sds m = vstr ? sdsnewlen(vstr, vlen) : sdsfromlonglong(vll);
            mvccAddName(names, m);
            sdsfree(m);
            zzlNext(zl, &eptr, &sptr);
        }
    } else {
        zset *zs = objectGetVal(o);
        hashtableIterator iter;
        hashtableInitIterator(&iter, zs->ht, 0);
        void *next;
        while (hashtableNext(&iter, &next)) {
            const char *ele;
            size_t ele_len;
            replicationMMMergeYield(1);
            orderedIndexItemGetElement(next, &ele, &ele_len);
            sds m = sdsnewlen(ele, ele_len);
            mvccAddName(names, m);
            sdsfree(m);
        }
        hashtableCleanupIterator(&iter);
    }
}

/* Read element name of collection o. Return 0 if it is not there. Fill out (value or score) and *expiry (hash field TTL). */
static int mvccReadElement(robj *o, sds name, robj **out, long long *expiry) {
    *out = NULL;
    *expiry = EXPIRY_NONE;
    if (o == NULL) return 0;
    if (o->type == OBJ_PATH_HASH) {
        *out = mvccPathHashReadElem(o, name);
        return *out != NULL;
    }
    if (o->type == OBJ_HASH) {
        unsigned char *vstr = NULL;
        unsigned int vlen = 0;
        long long vll = 0;
        if (hashTypeGetValue(o, name, &vstr, &vlen, &vll, expiry) == C_ERR) return 0;
        *out = vstr ? createStringObject((char *)vstr, vlen) : createStringObjectFromLongLong(vll);
        return 1;
    }
    if (o->type == OBJ_SET) return setTypeIsMember(o, name);
    if (o->type == OBJ_STREAM) {
        *out = mvccStreamEntryValue(o, name);
        return *out != NULL;
    }
    double score;
    if (zsetScore(o, name, &score) == C_ERR) return 0;
    *out = createStringObjectFromLongDouble(score, 0);
    return 1;
}

static int mvccHasElement(robj *o, sds name) {
    robj *v;
    long long expiry;
    if (o == NULL || !mvccReadElement(o, name, &v, &expiry)) return 0;
    if (v) decrRefCount(v);
    return 1;
}

/* Compare the GC floors of the logs of partial writes of the two sides of the current merge for a key: 1 if the peer
 * floor is higher, -1 if the local floor is higher, 0 if they are equal or neither side has a log of the key. The side
 * with the higher floor got all writes that are older than its floor, so its values hold the partial writes that the
 * other side can miss (mmOpsMergeEnd()). A key without a log on both sides (data from before multi-master was on)
 * keeps the rules of the merge without clocks. */
static int mvccMergeFloorCmp(int dbid, robj *keyobj) {
    sds name = objectGetVal(keyobj);
    if (!mmOpsMergeHasKey(dbid, name, sdslen(name))) return 0;
    uint64_t local = mmOpsMergeLocalFloor();
    return (mvcc_merge_peer_floor > local) - (mvcc_merge_peer_floor < local);
}

/* The floor of the current merge: the higher GC floor of the two sides. */
static uint64_t mvccMergeOpsFloor(void) {
    uint64_t local = mmOpsMergeLocalFloor();
    return mvcc_merge_peer_floor > local ? mvcc_merge_peer_floor : local;
}

static mvccKeyElems *mvccSyntheticKeyElems(uint64_t ts, const char *tie_break) {
    mvccKeyElems *e = zcalloc(sizeof(*e));
    mvccClockSet(&e->key, ts, tie_break);
    mvccClockSet(&e->reset, ts, tie_break);
    mvccClockSet(&e->meta, ts, tie_break);
    e->elems = dictCreate(&mvccElemClockDictType);
    e->type = -1;
    mvccClockSet(&e->value, ts, tie_break);
    e->expire = MVCC_EXPIRE_UNKNOWN;
    return e;
}

/* The end of the merge of a collection or list key: the reset, value, TTL and key clocks, and the TTL of the key.
 * local and local_expire are the local key before the merge. */
static void mvccMergeKeyMeta(serverDb *db, int dbid, robj *keyobj, robj *peer, long long peer_expire, robj *local, long long local_expire, mvccKeyElems *pe, mvccKeyElems *le, uint64_t peer_ts, const char *peer_tb) {
    if (mvccClockIsNewer(pe->reset.ts, pe->reset.tie_break, &le->reset)) {
        if (mvccClockChanges(pe->reset.ts, pe->reset.tie_break, &le->reset)) mvccMergeNoteChange();
        mvccClockSet(&le->reset, pe->reset.ts, pe->reset.tie_break);
    }
    if (mvccClockIsNewer(pe->value.ts, pe->value.tie_break, &le->value)) mvccClockSet(&le->value, pe->value.ts, pe->value.tie_break);
    if (peer != NULL && pe->meta.ts == 0 && le->meta.ts == 0) {
        int take = local == NULL || mvccUnclockedTtlRank(peer_expire) > mvccUnclockedTtlRank(local_expire);
        if (take && dbFind(db, objectGetVal(keyobj)) != NULL && getExpire(db, keyobj) != peer_expire) {
            if (local != NULL) mvccMergeNoteChange();
            robj **ttl = mvccArgv(peer_expire == -1 ? 2 : 3, peer_expire == -1 ? "PERSIST" : "PEXPIREAT", keyobj);
            if (peer_expire != -1) ttl[2] = createStringObjectFromLongLong(peer_expire);
            mvccExecLocal(dbid, ttl, peer_expire == -1 ? 2 : 3);
        }
    } else if (mvccClockIsNewer(pe->meta.ts, pe->meta.tie_break, &le->meta)) {
        if (mvccClockChanges(pe->meta.ts, pe->meta.tie_break, &le->meta)) mvccMergeNoteChange();
        mvccClockSet(&le->meta, pe->meta.ts, pe->meta.tie_break);
        if (peer == NULL) peer_expire = pe->expire != MVCC_EXPIRE_UNKNOWN ? pe->expire : -1;
        le->expire = peer_expire;
        if (dbFind(db, objectGetVal(keyobj)) != NULL) {
            robj **ttl = mvccArgv(peer_expire == -1 ? 2 : 3, peer_expire == -1 ? "PERSIST" : "PEXPIREAT", keyobj);
            if (peer_expire != -1) ttl[2] = createStringObjectFromLongLong(peer_expire);
            mvccExecLocal(dbid, ttl, peer_expire == -1 ? 2 : 3);
        }
    }
    if (mvccClockIsNewer(peer_ts, peer_tb, &le->key)) {
        if (mvccClockChanges(peer_ts, peer_tb, &le->key)) mvccMergeNoteChange();
        mvccAcceptKeyClock(dbid, keyobj, peer_ts, peer_tb);
        mvccClockSet(&le->key, peer_ts, peer_tb);
    }
}

/* Merge a hash, set or sorted set of a peer RDB into the local key, element by element.
 * peer is the loaded object (NULL if the peer has no such key), pe the element clocks of the peer (NULL if it has none).
 * For each element, the side with the newer element clock (or reset clock, if the element has no clock) wins.
 * If both sides have the element with an equal clock, the side with the higher GC floor wins if a side has a log of the key (mvccMergeFloorCmp()).
 * Else, if neither side has a clock for an element, mvccUnclockedElementPeerWins() gives the winner, and the element gets no clock.
 * The newer meta clock gives the key TTL; if neither side has a meta clock, the TTL with the higher rank wins.
 * The changes go through local commands, so the AOF gets them. */
static void mvccMergeCollection(int dbid, robj *keyobj, robj *peer, long long peer_expire, mvccKeyElems *pe, uint64_t peer_ts, const char *peer_tb) {
    mvccMarkKey(dbid, keyobj);
    int floor = mvccMergeFloorCmp(dbid, keyobj);
    serverDb *db = createDatabaseIfNeeded(dbid);
    robj *local = dbFind(db, objectGetVal(keyobj));
    long long local_expire = local ? getExpire(db, keyobj) : -1;
    int type = peer ? peer->type : (local ? local->type : OBJ_HASH);
    mvccKeyElems *synthetic = NULL;
    if (pe == NULL || pe->key.ts != peer_ts || !mvccTieBreakEqual(pe->key.tie_break, peer_tb)) pe = synthetic = mvccSyntheticKeyElems(peer_ts, peer_tb);
    mvccKeyElems *le = mvccGetKeyElems(dbid, keyobj, 1);

    dict *names = dictCreate(&mvccNameSetDictType);
    dictIterator *di = dictGetIterator(le->elems);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        replicationMMMergeYield(1);
        mvccAddName(names, dictGetKey(de));
    }
    dictReleaseIterator(di);
    di = dictGetIterator(pe->elems);
    while ((de = dictNext(di)) != NULL) {
        replicationMMMergeYield(1);
        mvccAddName(names, dictGetKey(de));
    }
    dictReleaseIterator(di);
    mvccAddObjectNames(names, local);
    mvccAddObjectNames(names, peer);

    unsigned long max = dictSize(names);
    robj **add = mvccArgv(2 + max * 5, type == OBJ_PATH_HASH ? "PHMSET" : (type == OBJ_HASH ? "HSET" : (type == OBJ_SET ? "SADD" : "ZADD")), keyobj);
    robj **del = mvccArgv(2 + max, type == OBJ_HASH ? "HDEL" : (type == OBJ_SET ? "SREM" : (type == OBJ_ZSET ? "ZREM" : "XDEL")), keyobj);
    sds *ph_del = type == OBJ_PATH_HASH ? zmalloc(sizeof(sds) * (max ? max : 1)) : NULL;
    int add_argc = 2, del_argc = 2, ph_del_n = 0;
    list *field_ttls = listCreate();
    streamID *stream_ids = NULL;
    size_t stream_count = 0, stream_cap = 0;

    di = dictGetIterator(names);
    while ((de = dictNext(di)) != NULL) {
        replicationMMMergeYield(1);
        sds name = dictGetKey(de);
        dictEntry *le_de = dictFind(le->elems, name);
        dictEntry *pe_de = dictFind(pe->elems, name);
        mvccClock *lc = le_de ? dictGetVal(le_de) : &le->reset;
        mvccClock *pc = pe_de ? dictGetVal(pe_de) : &pe->reset;
        int unclocked = pc->ts == 0 && lc->ts == 0;
        int peer_wins;
        if (floor && mvccClockEqual(pc, lc) && mvccHasElement(peer, name) && mvccHasElement(local, name))
            peer_wins = floor > 0;
        else
            peer_wins = unclocked ? mvccUnclockedElementPeerWins(peer, local, name) : mvccClockIsNewer(pc->ts, pc->tie_break, lc);
        if (!peer_wins) continue;
        if (unclocked || mvccClockChanges(pc->ts, pc->tie_break, lc)) mvccMergeNoteChange();

        robj *value;
        long long expiry;
        if (mvccReadElement(peer, name, &value, &expiry)) {
            if (type == OBJ_STREAM) {
                decrRefCount(value);
                mvccStreamIdsAdd(&stream_ids, &stream_count, &stream_cap, name);
            } else if (type == OBJ_PATH_HASH) {
                add_argc = mvccPathHashArgvAdd(add, add_argc, name, value);
            } else if (type == OBJ_ZSET) {
                add[add_argc++] = value;
                add[add_argc++] = createStringObject(name, sdslen(name));
            } else {
                add[add_argc++] = createStringObject(name, sdslen(name));
                if (value) add[add_argc++] = value;
            }
            if (expiry != EXPIRY_NONE) {
                robj **ttl = mvccArgv(6, "HPEXPIREAT", keyobj);
                ttl[2] = createStringObjectFromLongLong(expiry);
                ttl[3] = createStringObject("FIELDS", 6);
                ttl[4] = createStringObjectFromLongLong(1);
                ttl[5] = createStringObject(name, sdslen(name));
                listAddNodeTail(field_ttls, ttl);
            }
        } else if (mvccReadElement(local, name, &value, &expiry)) {
            if (value) decrRefCount(value);
            if (ph_del)
                ph_del[ph_del_n++] = sdsdup(name);
            else
                del[del_argc++] = createStringObject(name, sdslen(name));
        }
        if (unclocked) continue;
        mvccClock *copy = zcalloc(sizeof(*copy));
        mvccClockSet(copy, pc->ts, pc->tie_break);
        if (le_de) {
            mvccClockDictValDestructor(dictGetVal(le_de));
            dictSetVal(le->elems, le_de, copy);
        } else {
            dictAdd(le->elems, sdsdup(name), copy);
        }
    }
    dictReleaseIterator(di);
    dictRelease(names);

    if (del_argc > 2)
        mvccExecLocalBatched(dbid, del, del_argc);
    else
        freeOwnedArgvVector(del, del_argc);
    if (ph_del) {
        mvccPathHashExecDeletes(dbid, keyobj, ph_del, ph_del_n);
        zfree(ph_del);
    }
    if (add_argc > 2)
        mvccExecLocalBatched(dbid, add, add_argc);
    else
        freeOwnedArgvVector(add, add_argc);
    if (stream_count) {
        int xargc;
        robj **x = mvccStreamAddArgv(keyobj, peer, stream_ids, stream_count, &xargc);
        if (x) mvccExecLocalBatched(dbid, x, xargc);
    }
    zfree(stream_ids);
    listIter li;
    listNode *ln;
    listRewind(field_ttls, &li);
    while ((ln = listNext(&li)) != NULL) mvccExecLocal(dbid, listNodeValue(ln), 6);
    listRelease(field_ttls);

    mvccMergeKeyMeta(db, dbid, keyobj, peer, peer_expire, local, local_expire, pe, le, peer_ts, peer_tb);
    if (synthetic) mvccKeyElemsDestructor(synthetic);
}

/* At load time: keep a loaded hash, set or sorted set for an element merge, if the local node has the same type of key or element clocks for it.
 * Keep a loaded list for a list merge if the local key is a list or does not exist, and one side has a list state. */
static int mvccMergeLoadedCollection(serverDb *db, sds key, robj *val, long long expire, const rdbSaveInfo *rsi) {
    robj keyobj;
    initStaticStringObject(keyobj, key);
    robj *local = dbFind(db, key);
    if (val->type == OBJ_LIST) {
        if (local && local->type != OBJ_LIST) return 0;
        sds mk = mvccComposeKey(db->id, &keyobj);
        int merge = mmListHasState(mk, sdslen(mk)) || mvccFindPeerList(rsi, mk) != NULL;
        sdsfree(mk);
        if (!merge) return 0;
    } else if (!mvccIsCollection(val) || (local ? local->type != val->type : mvccGetKeyElems(db->id, &keyobj, 0) == NULL)) {
        return 0;
    }
    if (mvcc_merge_pending == NULL) mvcc_merge_pending = listCreate();
    mvccMergePending *p = zmalloc(sizeof(*p));
    p->dbid = db->id;
    p->key = createStringObject(key, sdslen(key));
    p->val = val;
    incrRefCount(val);
    p->expire = expire;
    listAddNodeTail(mvcc_merge_pending, p);
    return 1;
}

static dict *mvcc_peer_elems = NULL;
static dict *mvcc_peer_lists = NULL;

static void mvccPeerListEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    sdsfree(dictGetVal(de));
    zfree(de);
}

static dictType mvccPeerListDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mvccPeerListEntryFree,
};

/* The list state of a key in the peer RDB of a merge (mm-list-N AUX), or NULL. */
static sds mvccFindPeerList(const rdbSaveInfo *rsi, sds mvcc_key) {
    if (mvcc_peer_lists == NULL && rsi && rsi->mm_list_aux) {
        mvcc_peer_lists = dictCreate(&mvccPeerListDictType);
        listIter li;
        listNode *ln;
        listRewind(rsi->mm_list_aux, &li);
        while ((ln = listNext(&li)) != NULL) {
            const char *mk, *enc;
            size_t mklen, enclen;
            sds blob = listNodeValue(ln);
            if (blob == NULL || mvccListAuxDecode(blob, &mk, &mklen, &enc, &enclen) != C_OK) continue;
            sds k = sdsnewlen(mk, mklen);
            if (dictFind(mvcc_peer_lists, k)) {
                sdsfree(k);
                continue;
            }
            sdsrange(blob, enc - blob, (ssize_t)(enc - blob + enclen) - 1);
            listNodeValue(ln) = NULL;
            dictAdd(mvcc_peer_lists, k, blob);
        }
    }
    dictEntry *de = mvcc_peer_lists ? dictFind(mvcc_peer_lists, mvcc_key) : NULL;
    return de ? dictGetVal(de) : NULL;
}

/* The peer value of a key won the merge as a full key: the key gets the list state of the peer, or none (a later list
 * write makes it with the key clock as base clock). */
static void mvccMergeTakePeerList(int dbid, robj *keyobj, const rdbSaveInfo *rsi) {
    sds mvcc_key = mvccComposeKey(dbid, keyobj);
    sds peer_state = mvccFindPeerList(rsi, mvcc_key);
    if (peer_state == NULL || mmListLoadState(mvcc_key, sdslen(mvcc_key), peer_state, sdslen(peer_state)) != C_OK)
        mmListDropState(mvcc_key, sdslen(mvcc_key));
    replicationMMAofListState(mvcc_key, sdslen(mvcc_key));
    sdsfree(mvcc_key);
}

/* Decode the element clocks of the peer RDB once for each merge. */
static void mvccBuildPeerKeyElems(const rdbSaveInfo *rsi) {
    if (mvcc_peer_elems != NULL || rsi == NULL || rsi->mvcc_elems_aux == NULL) return;
    mvcc_peer_elems = dictCreate(&mvccKeyElemsDictType);
    listIter li;
    listNode *ln;
    listRewind(rsi->mvcc_elems_aux, &li);
    while ((ln = listNext(&li)) != NULL) {
        sds mvcc_key = NULL;
        mvccKeyElems *e = mvccDecodeKeyElems(listNodeValue(ln), &mvcc_key);
        if (e == NULL) continue;
        if (dictAdd(mvcc_peer_elems, mvcc_key, e) != DICT_OK) {
            sdsfree(mvcc_key);
            mvccKeyElemsDestructor(e);
        }
    }
}

/* Free a table of the peer RDB of a merge entry by entry. In a merge, events are processed between the entries
 * (replicationMMMergeYield()): a table has an entry for each key of the peer that has element clocks. The entry
 * destructors change counters of the server (mvccGroupClocksRelease()), thus the free occurs in the main thread. */
static void mvccFreePeerDict(dict *d) {
    if (d == NULL) return;
    dictIterator *di = dictGetSafeIterator(d);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        dictDelete(d, dictGetKey(de));
        replicationMMMergeYield(1);
    }
    dictReleaseIterator(di);
    dictRelease(d);
}

static void mvccFreePeerKeyElems(void) {
    dict *elems = mvcc_peer_elems, *lists = mvcc_peer_lists;
    mvcc_peer_elems = NULL;
    mvcc_peer_lists = NULL;
    mvccFreePeerDict(elems);
    mvccFreePeerDict(lists);
}

static dict *mvcc_peer_ops = NULL;

/* The logs of partial writes of the peer RDB of a merge (mm-ops-N AUX), by composed key, decoded once. */
static void mvccBuildPeerOps(const rdbSaveInfo *rsi) {
    if (mvcc_peer_ops != NULL || rsi == NULL || rsi->mm_ops_aux == NULL) return;
    mvcc_peer_ops = dictCreate(&mvccPeerListDictType);
    listIter li;
    listNode *ln;
    listRewind(rsi->mm_ops_aux, &li);
    while ((ln = listNext(&li)) != NULL) {
        const char *mk, *enc;
        size_t mklen, enclen;
        sds blob = listNodeValue(ln);
        if (blob == NULL || mvccListAuxDecode(blob, &mk, &mklen, &enc, &enclen) != C_OK) continue;
        sds k = sdsnewlen(mk, mklen);
        if (dictAdd(mvcc_peer_ops, k, sdsnewlen(enc, enclen)) != DICT_OK) sdsfree(k);
    }
}

/* A key of the peer RDB of a merge with a peer log of partial writes: the loaded value becomes the base value of the
 * peer (mmOpsMergePeerKey()). Return 0 if the key did not exist before the peer writes. */
static int mvccMergePeerOps(int dbid, sds key, robj **valp, long long *expire, const rdbSaveInfo *rsi) {
    mvccBuildPeerOps(rsi);
    if (mvcc_peer_ops == NULL) return 1;
    robj keyobj;
    initStaticStringObject(keyobj, key);
    sds mk = mvccComposeKey(dbid, &keyobj);
    dictEntry *de = dictFind(mvcc_peer_ops, mk);
    if (de) {
        sds enc = dictGetVal(de);
        if (mmOpsMergePeerKey(dbid, key, sdslen(key), valp, expire, enc, sdslen(enc), mvccMergeOpsFloor()) != C_OK)
            serverLog(LL_WARNING, "MM merge: the peer log of partial writes of a key is not valid. The key merges without it.");
        dictDelete(mvcc_peer_ops, mk);
    }
    sdsfree(mk);
    return *valp != NULL;
}

/* After the merge of the values: the peer logs of keys that the peer RDB does not have, then the union of the logs of
 * both sides in clock order (mmOpsMergeEnd()). */
static void mvccMergeOpsEnd(const rdbSaveInfo *rsi) {
    mvccBuildPeerOps(rsi);
    if (mvcc_peer_ops) {
        dictIterator *di = dictGetIterator(mvcc_peer_ops);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            sds mk = dictGetKey(de), enc = dictGetVal(de);
            uint64_t dbid_be = 0;
            if (sdslen(mk) < sizeof(uint64_t)) continue;
            memcpy(&dbid_be, mk, sizeof(dbid_be));
            uint64_t key_db = ntohu64(dbid_be);
            int dbid = key_db < (uint64_t)server.dbnum ? (int)key_db : -1;
            const char *name = mk + sizeof(uint64_t);
            size_t len = sdslen(mk) - sizeof(uint64_t);
            if (dbid < 0 || (server.cluster_enabled && !mmClusterOwnsSlot(keyHashSlot(name, (int)len)))) continue;
            robj *v = NULL;
            long long expire = -1;
            mmOpsMergePeerKey(dbid, name, len, &v, &expire, enc, sdslen(enc), mvccMergeOpsFloor());
            if (v) decrRefCount(v);
        }
        dictReleaseIterator(di);
        dict *ops = mvcc_peer_ops;
        mvcc_peer_ops = NULL;
        mvccFreePeerDict(ops);
    }
    mvccMergeNoteChanges(mmOpsMergeEnd(mvccMergeOpsFloor()));
}

static mvccKeyElems *mvccFindPeerKeyElems(const rdbSaveInfo *rsi, sds mvcc_key) {
    mvccBuildPeerKeyElems(rsi);
    dictEntry *de = mvcc_peer_elems ? dictFind(mvcc_peer_elems, mvcc_key) : NULL;
    return de ? dictGetVal(de) : NULL;
}

/* Merge a list key with the list of the peer (NULL if the peer has no key): mmListMerge(), then the clocks and the TTL. */
static void mvccMergeList(int dbid, robj *keyobj, robj *peer, long long peer_expire, const rdbSaveInfo *rsi) {
    mvccMarkKey(dbid, keyobj);
    serverDb *db = createDatabaseIfNeeded(dbid);
    sds mvcc_key = mvccComposeKey(dbid, keyobj);
    sds peer_state = mvccFindPeerList(rsi, mvcc_key);
    uint64_t peer_ts = rdbInfoMVCCKeyClock(rsi, mvcc_key);
    const char *peer_tb = rdbInfoMVCCKeyTieBreak(rsi, mvcc_key);
    mvccKeyElems *pe = mvccFindPeerKeyElems(rsi, mvcc_key);
    robj *local = dbFind(db, objectGetVal(keyobj));
    long long local_expire = local ? getExpire(db, keyobj) : -1;
    if (mmListMerge(dbid, keyobj, peer, peer_state, peer_state ? sdslen(peer_state) : 0, peer_ts, peer_tb)) mvccMergeNoteChange();
    mvccKeyElems *synthetic = NULL;
    if (pe == NULL || pe->key.ts != peer_ts || !mvccTieBreakEqual(pe->key.tie_break, peer_tb)) pe = synthetic = mvccSyntheticKeyElems(peer_ts, peer_tb);
    mvccKeyElems *le = mvccGetKeyElems(dbid, keyobj, 1);
    le->type = OBJ_LIST;
    mvccMergeKeyMeta(db, dbid, keyobj, peer, peer_expire, local, local_expire, pe, le, peer_ts, peer_tb);
    if (synthetic) mvccKeyElemsDestructor(synthetic);
    sdsfree(mvcc_key);
}

static void mvccMergeOne(int dbid, robj *keyobj, robj *peer, long long peer_expire, const rdbSaveInfo *rsi) {
    robj *local = peer ? NULL : dbFind(createDatabaseIfNeeded(dbid), objectGetVal(keyobj));
    if ((peer && peer->type == OBJ_LIST) || (local && local->type == OBJ_LIST)) {
        mvccMergeList(dbid, keyobj, peer, peer_expire, rsi);
        return;
    }
    sds mvcc_key = mvccComposeKey(dbid, keyobj);
    mvccKeyElems *pe = mvccFindPeerKeyElems(rsi, mvcc_key);
    mvccMergeCollection(dbid, keyobj, peer, peer_expire, pe, rdbInfoMVCCKeyClock(rsi, mvcc_key), rdbInfoMVCCKeyTieBreak(rsi, mvcc_key));
    sdsfree(mvcc_key);
}

/* Discard the work that a merge load keeps for after the load (collections and type conflicts), for example of a load that failed. */
static void mvccMergeDiscardPending(void) {
    listIter li;
    listNode *ln;
    if (mvcc_merge_pending) {
        listRewind(mvcc_merge_pending, &li);
        while ((ln = listNext(&li)) != NULL) {
            mvccMergePending *p = listNodeValue(ln);
            decrRefCount(p->key);
            decrRefCount(p->val);
            zfree(p);
        }
        listRelease(mvcc_merge_pending);
        mvcc_merge_pending = NULL;
    }
    if (mvcc_merge_type_conflicts) {
        listRewind(mvcc_merge_type_conflicts, &li);
        while ((ln = listNext(&li)) != NULL) {
            mvccMergeTypeConflict *t = listNodeValue(ln);
            decrRefCount(t->key);
            sdsfree(t->tie_break);
            zfree(t);
        }
        listRelease(mvcc_merge_type_conflicts);
        mvcc_merge_type_conflicts = NULL;
    }
    mvccFreePeerKeyElems();
    if (mvcc_peer_ops) dictRelease(mvcc_peer_ops);
    mvcc_peer_ops = NULL;
    mmOpsMergeEnd(0);
}

/* Return the rank of a TTL in a merge without clocks: no TTL (-1) has the highest rank, and a later TTL has a higher rank. */
static long long mvccUnclockedTtlRank(long long expire) {
    return expire == -1 ? LLONG_MAX : expire;
}

/* Compare the DUMP payloads of two values in byte order, then by length. Return -1, 0 or 1. */
static int mvccDumpCompare(robj *a, robj *b, robj *keyobj, int dbid) {
    rio ra, rb;
    createDumpPayload(&ra, a, keyobj, dbid);
    createDumpPayload(&rb, b, keyobj, dbid);
    size_t la = sdslen(ra.io.buffer.ptr), lb = sdslen(rb.io.buffer.ptr);
    int cmp = memcmp(ra.io.buffer.ptr, rb.io.buffer.ptr, la < lb ? la : lb);
    if (cmp == 0) cmp = (la > lb) - (la < lb);
    sdsfree(ra.io.buffer.ptr);
    sdsfree(rb.io.buffer.ptr);
    return (cmp > 0) - (cmp < 0);
}

/* Both sides of a merge have the key, and neither side has a clock for its value: the data was written before
 * multi-master was on, or loaded from an RDB without MVCC state. No clock gives the order, so the content gives it:
 * the value with the higher value digest wins; with the same value, the TTL with the higher rank wins; then the higher
 * DUMP payload wins (for a module type without a digest, or one value in two encodings). All nodes compare the same
 * two keys, so all nodes keep the same key, in each merge order. Equal values (mvccValueEqual()) need no digest and
 * no DUMP payload: a large value that both sides have does not stop the event loop for long.
 * Return 1 if the peer key wins. */
static int mvccUnclockedPeerWins(serverDb *db, robj *keyobj, robj *peer, long long peer_expire, robj *local, long long local_expire) {
    int equal = mvccValueEqual(peer, local, keyobj, db->id);
    if (!equal) {
        unsigned char pd[20] = {0}, ld[20] = {0};
        mixObjectValueDigest(db, keyobj, pd, peer);
        mixObjectValueDigest(db, keyobj, ld, local);
        int cmp = memcmp(pd, ld, sizeof(pd));
        if (cmp != 0) return cmp > 0;
    }
    if (peer_expire != local_expire) return mvccUnclockedTtlRank(peer_expire) > mvccUnclockedTtlRank(local_expire);
    return !equal && mvccDumpCompare(peer, local, keyobj, db->id) > 0;
}

/* Merge of one element of a hash, set or sorted set when neither side has a clock for the element. Return 1 if the
 * peer element wins: the local key does not have the element, or the peer value (the score for a sorted set) is
 * higher, or with the same value the peer field TTL has the higher rank. An element that only the local key has stays:
 * without clocks, a merge keeps the union of the elements. */
static int mvccUnclockedElementPeerWins(robj *peer, robj *local, sds name) {
    robj *pv, *lv;
    long long pexp, lexp;
    if (!mvccReadElement(peer, name, &pv, &pexp)) return 0;
    if (!mvccReadElement(local, name, &lv, &lexp)) {
        if (pv) decrRefCount(pv);
        return 1;
    }
    int cmp = 0;
    if (pv && lv && peer->type == OBJ_ZSET) {
        long double ps = 0, ls = 0;
        getLongDoubleFromObject(pv, &ps);
        getLongDoubleFromObject(lv, &ls);
        cmp = (ps > ls) - (ps < ls);
    } else if (pv && lv) {
        cmp = compareStringObjects(pv, lv);
    }
    if (cmp == 0 && pexp != lexp) cmp = mvccUnclockedTtlRank(pexp) > mvccUnclockedTtlRank(lexp) ? 1 : -1;
    if (pv) decrRefCount(pv);
    if (lv) decrRefCount(lv);
    return cmp > 0;
}

/* Return 1 if a peer clock wins against a local clock in a merge. A clock 0 (no clock) never wins against a clock.
 * With equal clocks, the higher tie-break wins. */
static int mvccLoadedClockWins(const mvccClock *peer, const mvccClock *local) {
    if (peer->ts != local->ts) return peer->ts > local->ts;
    if (peer->ts == 0) return 1;
    if (peer->tie_break == NULL || local->tie_break == NULL) return 1;
    return strcmp(peer->tie_break, local->tie_break) >= 0;
}

/* Get the value clock, the TTL clock and the TTL of a key in a merge.
 * The local side (rsi NULL) uses the local element entry and key; the peer side uses the entry of the peer RDB if it is
 * valid for the peer key clock. Without an entry both clocks are the key clock. The clocks point to entry or rsi memory.
 * Return the entry that was used, or NULL. */
static mvccKeyElems *mvccMergeKeySide(int dbid, robj *keyobj, const rdbSaveInfo *rsi, sds mvcc_key, long long loaded_expire, mvccClock *value, mvccClock *meta, long long *expire) {
    mvccKeyElems *e;
    if (rsi) {
        value->ts = rdbInfoMVCCKeyClock(rsi, mvcc_key);
        value->tie_break = rdbInfoMVCCKeyTieBreak(rsi, mvcc_key);
        e = mvccFindPeerKeyElems(rsi, mvcc_key);
        if (e && (e->key.ts != value->ts || !mvccTieBreakEqual(e->key.tie_break, value->tie_break))) e = NULL;
        *expire = loaded_expire;
    } else {
        value->ts = mvccGetKeyClock(dbid, keyobj);
        value->tie_break = mvccGetKeyTieBreak(dbid, keyobj);
        e = mvccGetKeyElems(dbid, keyobj, 0);
        serverDb *db = createDatabaseIfNeeded(dbid);
        *expire = dbFind(db, objectGetVal(keyobj)) ? getExpire(db, keyobj) : (e && e->expire != MVCC_EXPIRE_UNKNOWN ? e->expire : -1);
    }
    *meta = *value;
    if (e == NULL) return NULL;
    *value = e->value;
    *meta = e->meta;
    if (rsi && e->expire != MVCC_EXPIRE_UNKNOWN) *expire = e->expire;
    return e;
}

/* Set the key clock and the clock of the entry (if any) to ts, if ts is newer. */
static void mvccMergeRaiseKeyClock(int dbid, robj *keyobj, mvccKeyElems *e, const mvccClock *c) {
    if (c->ts == 0) return;
    mvccClock cur = {mvccGetKeyClock(dbid, keyobj), mvccGetKeyTieBreak(dbid, keyobj)};
    if (cur.ts != 0 && !(mvccClockIsNewer(c->ts, c->tie_break, &cur) && mvccClockChanges(c->ts, c->tie_break, &cur))) return;
    char *tb = c->tie_break ? zstrdup(c->tie_break) : NULL;
    mvccSetKeyClockAndTieBreak(dbid, keyobj, c->ts, tb);
    if (e) mvccClockSet(&e->key, c->ts, tb);
    if (c->ts > server.mvcc_clock) server.mvcc_clock = c->ts;
    zfree(tb);
}

/* The local value stays after a merge. If the peer TTL clock is newer, the key gets it and its TTL in its element entry. */
static void mvccMergeKeepLocalValue(int dbid, robj *keyobj, int ttl_peer, const mvccClock *meta, long long expire) {
    if (!ttl_peer || meta->ts == 0) return;
    mvccKeyElems *e = mvccGetKeyElems(dbid, keyobj, 1);
    mvccClockSet(&e->meta, meta->ts, meta->tie_break);
    e->expire = expire;
    mvccMergeRaiseKeyClock(dbid, keyobj, e, meta);
}

/* The peer value wins in a merge. The local element entry goes; a copy of the peer entry (pe, or NULL) takes its place.
 * The TTL clock and the TTL are the newer ones. Without a peer entry, the key gets an entry only if it needs one:
 * a TTL clock that is newer than the value clock, or a missing key with a known type (type, exists). */
static void mvccMergeTakePeerValue(int dbid, robj *keyobj, const mvccKeyElems *pe, const mvccClock *value, const mvccClock *meta, long long expire, int type, int exists) {
    mvccDropKeyElems(dbid, keyobj);
    mvccSetKeyClockAndTieBreak(dbid, keyobj, value->ts, value->tie_break);
    if (value->ts > server.mvcc_clock) server.mvcc_clock = value->ts;
    int meta_newer = mvccClockIsNewer(meta->ts, meta->tie_break, value) && mvccClockChanges(meta->ts, meta->tie_break, value);
    if (pe == NULL && !meta_newer && (type < 0 || exists)) return;
    mvccKeyElems *e = mvccGetKeyElems(dbid, keyobj, 1);
    if (pe) {
        mvccClockSet(&e->reset, pe->reset.ts, pe->reset.tie_break);
        dictIterator *di = dictGetIterator(pe->elems);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            mvccClock *src = dictGetVal(de);
            mvccClock *c = zcalloc(sizeof(*c));
            mvccClockSet(c, src->ts, src->tie_break);
            dictAdd(e->elems, sdsdup(dictGetKey(de)), c);
        }
        dictReleaseIterator(di);
        if (pe->type >= 0) type = pe->type;
    } else {
        mvccClockSet(&e->reset, value->ts, value->tie_break);
    }
    mvccClockSet(&e->value, value->ts, value->tie_break);
    mvccClockSet(&e->meta, meta->ts, meta->tie_break);
    e->expire = expire;
    e->type = type;
    if (meta_newer) mvccMergeRaiseKeyClock(dbid, keyobj, e, meta);
}

static int mvccClockEqual(const mvccClock *a, const mvccClock *b) {
    return a->ts == b->ts && mvccTieBreakEqual(a->tie_break, b->tie_break);
}

/* Merge a loaded key that is not merged element by element: the newer value clock gives the value, and the newer
 * TTL clock gives the TTL, so a TTL write of one side and an older value write of the other side both stay.
 * If both sides have the key and the value clocks are equal (no clock, or a divergence), the side with the higher GC
 * floor gives the value if a side has a log of partial writes of the key (mvccMergeFloorCmp()), else mvccUnclockedPeerWins(), so that all
 * nodes keep the same value, and the TTL goes with the value if the TTL clocks are equal too.
 * Return 1 if the caller adds the loaded key with the TTL in *expire, 0 if it discards it. */
static int mvccMergeLoadedKey(serverDb *db, sds key, robj *val, long long *expire, const rdbSaveInfo *rsi) {
    robj keyobj;
    initStaticStringObject(keyobj, key);
    sds mvcc_key = mvccComposeKey(db->id, &keyobj);
    mvccClock pv, pm, lv, lm;
    long long pexp, lexp;
    mvccKeyElems *pe = mvccMergeKeySide(db->id, &keyobj, rsi, mvcc_key, *expire, &pv, &pm, &pexp);
    mvccMergeKeySide(db->id, &keyobj, NULL, NULL, -1, &lv, &lm, &lexp);
    sdsfree(mvcc_key);
    int value_peer = mvccLoadedClockWins(&pv, &lv);
    int ttl_peer = mvccLoadedClockWins(&pm, &lm);
    robj *local = dbFind(db, key);
    if (local != NULL && ((pv.ts == 0 && lv.ts == 0) || mvccClockEqual(&pv, &lv))) {
        int floor = mvccMergeFloorCmp(db->id, &keyobj);
        value_peer = floor ? floor > 0 : mvccUnclockedPeerWins(db, &keyobj, val, pexp, local, lexp);
        if ((pm.ts == 0 && lm.ts == 0) || mvccClockEqual(&pm, &lm)) ttl_peer = value_peer;
    }
    long long final_expire = ttl_peer ? pexp : lexp;

    if (!value_peer) {
        if (local != NULL && local->type != val->type) mvccMergeNoteTypeConflict(db->id, &keyobj, pv.ts, pv.tie_break);
        if (local != NULL && getExpire(db, &keyobj) != final_expire) {
            if (final_expire == -1)
                removeExpire(db, &keyobj);
            else
                setExpire(NULL, db, &keyobj, final_expire);
            mvccMergeNoteChange();
        }
        mvccMergeKeepLocalValue(db->id, &keyobj, ttl_peer, &pm, final_expire);
        return 0;
    }
    if (local != NULL && local->type != val->type) mvccMergeNoteTypeConflict(db->id, &keyobj, lv.ts, lv.tie_break);
    if (mvccLoadedKeyChanges(db, &keyobj, local, pv.ts, pv.tie_break, val, final_expire)) mvccMergeNoteChange();
    if (local != NULL) dbSyncDelete(db, &keyobj);
    *expire = final_expire;
    mvccClock meta = ttl_peer ? pm : lm;
    char *mtb = meta.tie_break ? zstrdup(meta.tie_break) : NULL;
    meta.tie_break = mtb;
    mvccMergeTakePeerValue(db->id, &keyobj, pe, &pv, &meta, final_expire, val->type, 1);
    zfree(mtb);
    mvccMergeTakePeerList(db->id, &keyobj, rsi);
    robj *signal_key = createStringObject(key, sdslen(key));
    signalModifiedKey(NULL, db, signal_key);
    decrRefCount(signal_key);
    return 1;
}

/* A peer key clock is newer than the local key clock, and the peer has no such key (and it is not a collection merge).
 * The peer value clock (its DEL) removes the local key only if it is newer than the local value clock. With an equal
 * value clock (a divergence) the key stays, as on the peer, which takes the key with the same rule.
 * The newer TTL clock gives the TTL. Return 1 if the local key was removed. */
static int mvccMergeTombstone(int dbid, robj *keyobj, const rdbSaveInfo *rsi, sds mvcc_key, uint64_t ts) {
    UNUSED(ts);
    serverDb *db = createDatabaseIfNeeded(dbid);
    mvccClock pv, pm, lv, lm;
    long long pexp, lexp;
    mvccKeyElems *pe = mvccMergeKeySide(dbid, keyobj, rsi, mvcc_key, -1, &pv, &pm, &pexp);
    mvccMergeKeySide(dbid, keyobj, NULL, NULL, -1, &lv, &lm, &lexp);
    robj *local = dbFind(db, objectGetVal(keyobj));
    int value_peer = mvccLoadedClockWins(&pv, &lv) && !(local != NULL && pv.ts != 0 && mvccClockEqual(&pv, &lv));
    int ttl_peer = mvccLoadedClockWins(&pm, &lm);
    long long final_expire = ttl_peer ? pexp : lexp;
    if (!value_peer) {
        if (local != NULL && getExpire(db, keyobj) != final_expire) {
            if (final_expire == -1)
                removeExpire(db, keyobj);
            else
                setExpire(NULL, db, keyobj, final_expire);
        }
        mvccMergeKeepLocalValue(dbid, keyobj, ttl_peer, &pm, final_expire);
        return 0;
    }
    if (local != NULL) {
        dbDelete(db, keyobj);
        signalModifiedKey(NULL, db, keyobj);
    }
    mvccClock meta = ttl_peer ? pm : lm;
    char *mtb = meta.tie_break ? zstrdup(meta.tie_break) : NULL;
    meta.tie_break = mtb;
    mvccMergeTakePeerValue(dbid, keyobj, pe, &pv, &meta, final_expire, -1, 0);
    zfree(mtb);
    mvccMergeTakePeerList(dbid, keyobj, rsi);
    return local != NULL;
}

/* After the load: merge the kept collections element by element. */
static void mvccMergePendingCollections(const rdbSaveInfo *rsi) {
    if (mvcc_merge_pending == NULL) return;
    unsigned long merged = listLength(mvcc_merge_pending);
    listIter li;
    listNode *ln;
    listRewind(mvcc_merge_pending, &li);
    while ((ln = listNext(&li)) != NULL) {
        mvccMergePending *p = listNodeValue(ln);
        mvccMergeOne(p->dbid, p->key, p->val, p->expire, rsi);
        decrRefCount(p->key);
        decrRefCount(p->val);
        zfree(p);
    }
    listRelease(mvcc_merge_pending);
    mvcc_merge_pending = NULL;
    if (merged) serverLog(LL_NOTICE, "MM merge: merged %lu collections element by element", merged);
}

/* A peer key clock is newer than the local key clock, but the peer has no such key.
 * If the local key is a collection with element clocks on one side, merge with an empty peer collection in place of a delete. */
static int mvccMergeCollectionAtTombstone(int dbid, robj *keyobj, const rdbSaveInfo *rsi, sds mvcc_key, uint64_t ts) {
    UNUSED(ts);
    robj *local = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(keyobj));
    if (local && local->type == OBJ_LIST) {
        if (!mmListHasState(mvcc_key, sdslen(mvcc_key)) && mvccFindPeerList(rsi, mvcc_key) == NULL) return 0;
        mvccMergeList(dbid, keyobj, NULL, -1, rsi);
        return 1;
    }
    if (!mvccIsCollection(local)) return 0;
    if (mvccFindPeerKeyElems(rsi, mvcc_key) == NULL && mvccGetKeyElems(dbid, keyobj, 0) == NULL) return 0;
    mvccMergeOne(dbid, keyobj, NULL, -1, rsi);
    return 1;
}

/* Return 1 if cmd changes the elements of a list (LPUSH, LPOP, LMOVE and so on). Stream entries are elements with clocks. */
static int mvccIsSequenceWrite(struct serverCommand *cmd) {
    if (cmd == NULL || !(cmd->flags & CMD_WRITE)) return 0;
    if (!(cmd->acl_categories & ACL_CATEGORY_LIST)) return 0;
    return !(cmd->acl_categories & (ACL_CATEGORY_SET | ACL_CATEGORY_SORTEDSET | ACL_CATEGORY_HASH | ACL_CATEGORY_STRING));
}

static int mvccIsSequenceObject(robj *o) {
    return o != NULL && o->type == OBJ_LIST;
}

/* Stamp a list write, or a stream write that does not change entries (XSETID, consumer groups). The element entry of the key keeps, as reset clock, the clock of the last write of
 * the full key (DEL, SET, RESTORE and so on). The key clock never decreases, because a concurrent old write is also applied. */
static void mvccStampSequenceKey(int dbid, robj *keyobj, int type, uint64_t ts, const char *tie_break) {
    mvccKeyElems *e = mvccGetKeyElems(dbid, keyobj, 1);
    if (mvccClockIsNewer(ts, tie_break, &e->value)) mvccClockSet(&e->value, ts, tie_break);
    if (!mvccClockIsNewer(ts, tie_break, &e->key)) return;
    e->type = type;
    mvccSetKeyClockAndTieBreak(dbid, keyobj, ts, tie_break);
    mvccClockSet(&e->key, ts, tie_break);
}

/* Return 1 if an old write with clock (ts, tie_break) is concurrent with the list writes of a key:
 * it is newer than the last write of the full key, and the key is a list (or does not exist, if missing_ok). */
static int mvccSequenceKeyIsConcurrent(int dbid, robj *keyobj, uint64_t ts, const char *tie_break, int missing_ok) {
    mvccKeyElems *e = mvccGetKeyElems(dbid, keyobj, 0);
    if (e == NULL || !mvccClockIsNewer(ts, tie_break, &e->reset)) return 0;
    robj *o = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(keyobj));
    return o ? mvccIsSequenceObject(o) : missing_ok;
}

/* Send the full value of a list or stream key to all nodes as a new local write (RESTORE REPLACE, or DEL if the key does
 * not exist). A list that a frame of a node without list IDs changed has no element order, and a stream that a trim of a
 * node without stream elements changed can keep other entries on other nodes. The new write has the newest clock, thus all
 * nodes get the value of this node. */
static void mvccRepairSequenceKey(int dbid, robj *keyobj) {
    serverDb *db = createDatabaseIfNeeded(dbid);
    robj *o = dbFind(db, objectGetVal(keyobj));
    robj **argv;
    int argc;
    if (o == NULL) {
        argc = 2;
        argv = mvccArgv(argc, "DEL", keyobj);
    } else {
        rio payload;
        createDumpPayload(&payload, o, keyobj, dbid);
        long long expire = getExpire(db, keyobj);
        argc = expire == -1 ? 5 : 6;
        argv = mvccArgv(argc, "RESTORE", keyobj);
        argv[2] = createStringObjectFromLongLong(expire == -1 ? 0 : expire);
        argv[3] = createObject(OBJ_STRING, payload.io.buffer.ptr);
        argv[4] = createStringObject("REPLACE", 7);
        if (expire != -1) argv[5] = createStringObject("ABSTTL", 6);
    }
    server.mvcc_sequence_repairs++;
    uint64_t ts = mvccNextLocalClock();
    if (o == NULL || o->type == OBJ_LIST) {
        mmListNativeWrite(dbid, keyobj, 0);
        mmListAlsoPropagated(ts);
    }
    server.mm_feed_ts = ts;
    replicationFeedPrimaryWithRReplay(dbid, argv, argc);
    server.mm_feed_ts = 0;
    freeOwnedArgvVector(argv, argc);
}

/* For an old frame: return 1 if cmd is a list write and each old key of it is concurrent. Then the
 * caller applies the frame and sends the full values (mvccRepairSequenceKeys()). */
static int mvccSequenceWriteIsConcurrent(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break) {
    if (!mvccIsSequenceWrite(cmd) || ts == 0 || dbid < 0) return 0;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    int concurrent = numkeys > 0;
    for (int i = 0; i < numkeys && concurrent; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        if (!mvccKeyIsFresh(dbid, argv[pos], ts, tie_break) && !mvccSequenceKeyIsConcurrent(dbid, argv[pos], ts, tie_break, 1))
            concurrent = 0;
    }
    getKeysFreeResult(&result);
    return concurrent;
}

/* A list key whose IDs order the writes: not a list that a frame of a node without list IDs changed. */
static int mvccListHasIds(int dbid, robj *keyobj) {
    robj *o = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(keyobj));
    return o && o->type == OBJ_LIST && !mmListIsNative(dbid, keyobj);
}

/* Send the full values of the written keys of cmd. If applied is 0, only keys that are lists and for which
 * the old frame is concurrent are sent: the frame is not applied, but other nodes can have applied it before newer writes.
 * A list key with IDs is sent only for a list write that is not LISTOP (a node without list IDs): the list IDs order the
 * other writes of a list (mm_list.c). */
static void mvccRepairSequenceKeys(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break, int applied) {
    if (cmd == NULL || ts == 0 || dbid < 0) return;
    int list_writes = mvccIsSequenceWrite(cmd) && (cmd->acl_categories & ACL_CATEGORY_LIST);
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        if (applied || (!mvccKeyIsFresh(dbid, argv[pos], ts, tie_break) && mvccSequenceKeyIsConcurrent(dbid, argv[pos], ts, tie_break, 0) &&
                        (list_writes || !mvccListHasIds(dbid, argv[pos]))))
            mvccRepairSequenceKey(dbid, argv[pos]);
    }
    getKeysFreeResult(&result);
}

typedef struct mvccOldElem {
    sds name;
    mvccClock clock;
    robj *value;
    long long expiry;
    int present;
} mvccOldElem;

typedef struct mvccOldWriteKey {
    robj *key;
    void *saved;
    uint64_t value_ts;
    char *value_tie_break;
    int type;
    int ttl_write;
    mvccClock key_clock;
    mvccClock meta;
    mvccOldElem *elems;
    size_t nelems;
} mvccOldWriteKey;

static void mvccOldWriteKeyFree(mvccOldWriteKey *k) {
    if (k->saved) mmListRestoreNewer(k->saved);
    for (size_t i = 0; i < k->nelems; i++) {
        sdsfree(k->elems[i].name);
        zfree(k->elems[i].clock.tie_break);
        if (k->elems[i].value) decrRefCount(k->elems[i].value);
    }
    zfree(k->elems);
    zfree(k->key_clock.tie_break);
    zfree(k->meta.tie_break);
    decrRefCount(k->key);
    zfree(k->value_tie_break);
    zfree(k);
}

static void mvccOldWriteFree(list *saved) {
    if (saved == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(saved, &li);
    while ((ln = listNext(&li)) != NULL) mvccOldWriteKeyFree(listNodeValue(ln));
    listRelease(saved);
}

/* The object type of a DUMP payload (its first byte), or -1 if it is not a hash, a set, a sorted set or a path hash. */
static int mvccDumpPayloadType(robj *payload) {
    if (!sdsEncodedObject(payload) || sdslen(objectGetVal(payload)) < 1) return -1;
    switch ((unsigned char)((char *)objectGetVal(payload))[0]) {
    case RDB_TYPE_HASH:
    case RDB_TYPE_HASH_ZIPMAP:
    case RDB_TYPE_HASH_ZIPLIST:
    case RDB_TYPE_HASH_LISTPACK:
    case RDB_TYPE_HASH_2: return OBJ_HASH;
    case RDB_TYPE_SET:
    case RDB_TYPE_SET_INTSET:
    case RDB_TYPE_SET_LISTPACK: return OBJ_SET;
    case RDB_TYPE_ZSET:
    case RDB_TYPE_ZSET_2:
    case RDB_TYPE_ZSET_ZIPLIST:
    case RDB_TYPE_ZSET_LISTPACK: return OBJ_ZSET;
    case RDB_TYPE_PATH_HASH: return OBJ_PATH_HASH;
    default: return -1;
    }
}

/* The type that a write of the full key gives to the written key at argv[pos] (key flags key_flags): the type of the
 * key for a delete of it, the type of the command, the type of a RESTORE payload, the type of the source key of RENAME,
 * RENAMENX and COPY. Return -1 if the type is not known. */
static int mvccOldWriteType(struct serverCommand *cmd, robj **argv, int argc, int pos, uint64_t key_flags, int dbid, int key_type) {
    if (key_flags & CMD_KEY_DELETE) return key_type;
    int type = mvccCommandKeyType(cmd);
    if (type != -1) return type;
    if (cmd->proc == restoreCommand) return argc > 3 ? mvccDumpPayloadType(argv[3]) : -1;
    if ((cmd->proc == renameCommand || cmd->proc == renamenxCommand || cmd->proc == copyCommand) && pos != 1) {
        robj *src = lookupKeyReadWithFlags(createDatabaseIfNeeded(dbid), argv[1], LOOKUP_NOEFFECTS);
        return src ? src->type : -1;
    }
    return -1;
}

/* A hash, set or sorted set key with element writes that are concurrent with an old write of the full key (clock ts):
 * the write is newer than the reset clock of the key, and it gives the key the same type. Keep the element writes that
 * are newer than the write (value, field TTL, or a remove), the key clock and the TTL. Return 0 if the key is not such a key. */
static int mvccCollectionOldWriteSave(mvccOldWriteKey *k, int write_type, int dbid, uint64_t ts, const char *tie_break) {
    serverDb *db = createDatabaseIfNeeded(dbid);
    robj *o = lookupKeyReadWithFlags(db, k->key, LOOKUP_NOEFFECTS);
    mvccKeyElems *e = mvccGetKeyElems(dbid, k->key, 0);
    if (e == NULL) return 0;
    int type = o ? o->type : e->type;
    if ((type != OBJ_HASH && type != OBJ_SET && type != OBJ_ZSET && type != OBJ_PATH_HASH) || write_type != type) return 0;
    if (!mvccClockIsNewer(ts, tie_break, &e->reset)) return 0;
    k->type = type;
    k->value_ts = e->value.ts;
    k->value_tie_break = e->value.tie_break ? zstrdup(e->value.tie_break) : NULL;
    mvccClockSet(&k->key_clock, mvccGetKeyClock(dbid, k->key), mvccGetKeyTieBreak(dbid, k->key));
    mvccClockSet(&k->meta, e->meta.ts, e->meta.tie_break);
    k->elems = zcalloc(sizeof(mvccOldElem) * (dictSize(e->elems) ? dictSize(e->elems) : 1));
    mvccClock w = {ts, (char *)tie_break};
    dictIterator *di = dictGetIterator(e->elems);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds name = dictGetKey(de);
        mvccClock *c = dictGetVal(de);
        if (!mvccClockIsNewer(c->ts, c->tie_break, &w)) continue;
        mvccOldElem *el = &k->elems[k->nelems++];
        el->name = sdsdup(name);
        mvccClockSet(&el->clock, c->ts, c->tie_break);
        el->expiry = EXPIRY_NONE;
        if (o == NULL) continue;
        if (type == OBJ_PATH_HASH) {
            el->value = mvccPathHashReadElem(o, name);
            el->present = el->value != NULL;
        } else if (type == OBJ_HASH) {
            unsigned char *vstr = NULL;
            unsigned int vlen = 0;
            long long vll = 0, expiry = EXPIRY_NONE;
            if (hashTypeGetValue(o, name, &vstr, &vlen, &vll, &expiry) == C_ERR) continue;
            el->value = vstr ? createStringObject((char *)vstr, vlen) : createStringObjectFromLongLong(vll);
            el->expiry = expiry;
            el->present = 1;
        } else if (type == OBJ_SET) {
            el->present = setTypeIsMember(o, name);
        } else {
            double score;
            if (zsetScore(o, name, &score) == C_ERR) continue;
            el->value = createStringObjectFromLongDouble(score, 0);
            el->present = 1;
        }
    }
    dictReleaseIterator(di);
    return 1;
}

/* An old write of the full key that is not fresh: it is applied if each written key is fresh, or is a list key with list
 * writes that are concurrent with it (the write is newer than the base clock of the list), or is a hash, set or sorted
 * set key with element writes that are concurrent with it (mvccCollectionOldWriteSave()). Keep the newer writes of each
 * such key: mvccOldWriteRestore() applies them again after the write. Return NULL if the write is not applied for this reason. */
static list *mvccOldWriteSave(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break) {
    if (cmd == NULL || mvccIsSequenceWrite(cmd) || ts == 0 || dbid < 0 || cmd->proc == mvccrestoreCommand) return NULL;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    list *saved = NULL;
    int ok = numkeys > 0;
    for (int i = 0; i < numkeys && ok; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        if (mvccKeyIsFresh(dbid, argv[pos], ts, tie_break)) continue;
        mvccOldWriteKey *k = zcalloc(sizeof(*k));
        k->key = argv[pos];
        incrRefCount(k->key);
        k->type = -1;
        if (!mmListKeyIsConcurrent(dbid, argv[pos], ts, tie_break)) {
            robj *o = lookupKeyReadWithFlags(createDatabaseIfNeeded(dbid), argv[pos], LOOKUP_NOEFFECTS);
            mvccKeyElems *e = mvccGetKeyElems(dbid, argv[pos], 0);
            int key_type = o ? o->type : (e ? e->type : -1);
            int write_type = mvccOldWriteType(cmd, argv, argc, pos, result.keys[i].flags, dbid, key_type);
            k->ttl_write = mvccWriteSetsKeyTTL(cmd, argv, argc, result.keys[i].flags);
            if (!mvccCollectionOldWriteSave(k, write_type, dbid, ts, tie_break)) {
                mvccOldWriteKeyFree(k);
                ok = 0;
                break;
            }
        }
        if (saved == NULL) saved = listCreate();
        listAddNodeTail(saved, k);
    }
    getKeysFreeResult(&result);
    if (!ok || saved == NULL) {
        mvccOldWriteFree(saved);
        return NULL;
    }
    listIter li;
    listNode *ln;
    listRewind(saved, &li);
    while ((ln = listNext(&li)) != NULL) {
        mvccOldWriteKey *k = listNodeValue(ln);
        if (k->type != -1) continue;
        uint64_t value_ts;
        char *value_tie_break;
        mvccGetValueClock(dbid, k->key, &value_ts, &value_tie_break);
        k->value_ts = value_ts;
        k->value_tie_break = value_tie_break ? zstrdup(value_tie_break) : NULL;
        k->saved = mmListSaveNewer(dbid, k->key, ts, tie_break);
    }
    return saved;
}

/* After an old write (clock ts) of a hash, set or sorted set key and its stamp: the key clock, the newer element writes
 * with their clocks and the value clock come back. The reset clock is the clock of the write.
 * A newer TTL write keeps its TTL (mvccApplyKeyTTLRegister()). If the write sets the TTL and is newer than the last TTL write, the TTL clock is the clock of the write. */
static void mvccCollectionOldWriteRestore(mvccOldWriteKey *k, int dbid, uint64_t ts, const char *tie_break) {
    serverDb *db = createDatabaseIfNeeded(dbid);
    if (mvccClockIsNewer(k->key_clock.ts, k->key_clock.tie_break, &(mvccClock){mvccGetKeyClock(dbid, k->key), mvccGetKeyTieBreak(dbid, k->key)}))
        mvccSetKeyClockAndTieBreak(dbid, k->key, k->key_clock.ts, k->key_clock.tie_break);
    mvccKeyElems *e = mvccGetKeyElems(dbid, k->key, 1);
    robj *o = lookupKeyReadWithFlags(db, k->key, LOOKUP_NOEFFECTS);
    int type = o ? o->type : k->type;
    if (type != k->type) return;
    const char *add_name = type == OBJ_PATH_HASH ? "PHMSET" : (type == OBJ_HASH ? "HSET" : (type == OBJ_SET ? "SADD" : "ZADD"));
    const char *rem_name = type == OBJ_HASH ? "HDEL" : (type == OBJ_SET ? "SREM" : "ZREM");
    robj **add = mvccArgv(2 + k->nelems * 5, add_name, k->key);
    robj **rem = mvccArgv(2 + k->nelems, rem_name, k->key);
    sds *ph_rem = type == OBJ_PATH_HASH ? zmalloc(sizeof(sds) * (k->nelems ? k->nelems : 1)) : NULL;
    int add_argc = 2, rem_argc = 2, ph_rem_n = 0;
    list *field_ttls = listCreate();
    for (size_t i = 0; i < k->nelems; i++) {
        mvccOldElem *el = &k->elems[i];
        mvccClock *c = zcalloc(sizeof(*c));
        mvccClockSet(c, el->clock.ts, el->clock.tie_break);
        dictEntry *de = dictFind(e->elems, el->name);
        if (de) {
            mvccClockSet(dictGetVal(de), c->ts, c->tie_break);
            zfree(c->tie_break);
            zfree(c);
        } else {
            dictAdd(e->elems, sdsdup(el->name), c);
        }
        if (el->present && type == OBJ_PATH_HASH) {
            incrRefCount(el->value);
            add_argc = mvccPathHashArgvAdd(add, add_argc, el->name, el->value);
        } else if (el->present) {
            if (type == OBJ_ZSET) {
                add[add_argc++] = el->value;
                add[add_argc++] = createStringObject(el->name, sdslen(el->name));
            } else {
                add[add_argc++] = createStringObject(el->name, sdslen(el->name));
                if (type == OBJ_HASH) add[add_argc++] = el->value;
            }
            if (el->value) incrRefCount(el->value);
            if (type == OBJ_HASH && el->expiry != EXPIRY_NONE) {
                robj **ttl = mvccArgv(6, "HPEXPIREAT", k->key);
                ttl[2] = createStringObjectFromLongLong(el->expiry);
                ttl[3] = createStringObject("FIELDS", 6);
                ttl[4] = createStringObjectFromLongLong(1);
                ttl[5] = createStringObject(el->name, sdslen(el->name));
                listAddNodeTail(field_ttls, ttl);
            }
        } else if (o && ph_rem) {
            ph_rem[ph_rem_n++] = sdsdup(el->name);
        } else if (o) {
            rem[rem_argc++] = createStringObject(el->name, sdslen(el->name));
        }
    }
    if (ph_rem) {
        mvccPathHashExecDeletes(dbid, k->key, ph_rem, ph_rem_n);
        zfree(ph_rem);
    }
    if (rem_argc > 2) {
        mvccExecLocal(dbid, rem, rem_argc);
        rem = NULL;
    }
    if (add_argc > 2) {
        mvccExecLocal(dbid, add, add_argc);
        add = NULL;
    }
    listIter li;
    listNode *ln;
    listRewind(field_ttls, &li);
    while ((ln = listNext(&li)) != NULL) mvccExecLocal(dbid, listNodeValue(ln), 6);
    listRelease(field_ttls);
    if (add) freeOwnedArgvVector(add, add_argc);
    if (rem) freeOwnedArgvVector(rem, rem_argc);

    e = mvccGetKeyElems(dbid, k->key, 1);
    o = lookupKeyReadWithFlags(db, k->key, LOOKUP_NOEFFECTS);
    mvccClockSet(&e->reset, ts, tie_break);
    if (k->value_ts && mvccClockIsNewer(k->value_ts, k->value_tie_break, &e->value)) mvccClockSet(&e->value, k->value_ts, k->value_tie_break);
    if (k->ttl_write && !mvccClockIsNewer(k->meta.ts, k->meta.tie_break, &(mvccClock){ts, (char *)tie_break})) {
        mvccClockSet(&e->meta, ts, tie_break);
        e->expire = o ? getExpire(db, k->key) : -1;
    }
    e->type = type;
    mvccMarkKey(dbid, k->key);
}

/* After an old write of the full key and its stamp: apply the kept newer writes again. For a list key, set back the newer
 * value clock (the stamp of a write of the full key sets the value clock to the clock of the write). The kept value clock
 * of a key without an element entry is its key clock (mvccGetValueClock()), so the stamp does not make the value clock
 * of the key older, and an old delete that comes later stays old. */
static void mvccOldWriteRestore(list *saved, int dbid, uint64_t ts, const char *tie_break) {
    if (saved == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(saved, &li);
    while ((ln = listNext(&li)) != NULL) {
        mvccOldWriteKey *k = listNodeValue(ln);
        if (k->type != -1) {
            mvccCollectionOldWriteRestore(k, dbid, ts, tie_break);
            continue;
        }
        mmListRestoreNewer(k->saved);
        k->saved = NULL;
        mvccKeyElems *e = mvccGetKeyElems(dbid, k->key, 0);
        if (e == NULL) {
            if (k->value_ts && mvccClockIsNewer(k->value_ts, k->value_tie_break, &(mvccClock){mvccGetKeyClock(dbid, k->key), mvccGetKeyTieBreak(dbid, k->key)}))
                mvccSetKeyClockAndTieBreak(dbid, k->key, k->value_ts, k->value_tie_break);
            continue;
        }
        if (k->value_ts && mvccClockIsNewer(k->value_ts, k->value_tie_break, &e->value)) mvccClockSet(&e->value, k->value_ts, k->value_tie_break);
        robj *o = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(k->key));
        if (o) e->type = o->type;
    }
    mvccOldWriteFree(saved);
}

/* A list write that is not LISTOP in a frame (from a node without list IDs): the written list keys get base IDs, with the
 * clock of the frame as base clock (mmListResolvePending()). */
static void mvccListNativeWrites(struct serverCommand *cmd, robj **argv, int argc, int dbid) {
    if (cmd == NULL || !mvccIsSequenceWrite(cmd) || !(cmd->acl_categories & ACL_CATEGORY_LIST) || dbid < 0) return;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    serverDb *db = createDatabaseIfNeeded(dbid);
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        robj *o = dbFind(db, objectGetVal(argv[pos]));
        if (o == NULL || o->type == OBJ_LIST) mmListNativeWrite(dbid, argv[pos], 1);
    }
    getKeysFreeResult(&result);
}

/* Build an MSET or MSETEX payload with only the fresh key/value pairs: each key is a write of its own, with LWW.
 * MSETEX keeps its options and gets the new numkeys. Return NULL if no key is fresh or the payload is not valid.
 * Returns a newly allocated argv array with owned references. */
static robj **mvccBuildFreshMsetPayload(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break, int *out_argc) {
    if (out_argc) *out_argc = 0;
    int first = cmd->proc == msetexCommand ? 2 : 1;
    int end = cmd->proc == msetexCommand ? mvccStringWriteOptionsStart(cmd, argv, argc) : argc;
    if (argv == NULL || end < 0 || argc < first + 2 || (end - first) % 2) return NULL;

    robj **subset = zmalloc(sizeof(robj *) * argc);
    int next = 0;
    for (int i = 0; i < first; i++) {
        subset[next] = argv[i];
        incrRefCount(subset[next++]);
    }

    for (int i = first; i + 1 < end; i += 2) {
        if (!mvccKeyIsFresh(dbid, argv[i], ts, tie_break)) continue;
        subset[next++] = argv[i];
        incrRefCount(subset[next - 1]);
        subset[next++] = argv[i + 1];
        incrRefCount(subset[next - 1]);
    }

    if (next <= first) {
        freeOwnedArgvVector(subset, next);
        return NULL;
    }
    if (first == 2) {
        decrRefCount(subset[1]);
        subset[1] = createObject(OBJ_STRING, sdsfromlonglong((next - first) / 2));
    }
    for (int i = end; i < argc; i++) {
        subset[next] = argv[i];
        incrRefCount(subset[next++]);
    }

    if (out_argc) *out_argc = next;
    return subset;
}

/* A conditional string write of a peer is applied as the plain write: SETNX as SET, MSETNX as MSET, and SET or MSETEX
 * without NX, XX, IFEQ and IFNE. The origin applied the write, so it wins as a normal write. Another node can have
 * another value, so the condition can give another result there. Return the new payload, or NULL if the write has no
 * condition. */
static robj **mvccUnconditionalStringPayload(struct serverCommand **cmdp, robj **argv, int argc, int *out_argc) {
    struct serverCommand *cmd = *cmdp;
    if (cmd->proc == setnxCommand || cmd->proc == msetnxCommand) {
        int set = cmd->proc == setnxCommand;
        robj **out = cloneArgvWithRef(argv, argc);
        decrRefCount(out[0]);
        out[0] = set ? createStringObject("SET", 3) : createStringObject("MSET", 4);
        *cmdp = lookupCommandByCString(set ? "set" : "mset");
        *out_argc = argc;
        return out;
    }
    int first = mvccStringWriteOptionsStart(cmd, argv, argc);
    if (first < 0) return NULL;
    robj **out = zmalloc(sizeof(robj *) * argc);
    int n = 0, dropped = 0;
    for (int i = 0; i < argc; i++) {
        sds opt = i >= first && sdsEncodedObject(argv[i]) ? objectGetVal(argv[i]) : NULL;
        if (opt && (!strcasecmp(opt, "NX") || !strcasecmp(opt, "XX"))) {
            dropped++;
            continue;
        }
        if (opt && (!strcasecmp(opt, "IFEQ") || !strcasecmp(opt, "IFNE")) && i + 1 < argc) {
            dropped++;
            i++;
            continue;
        }
        out[n] = argv[i];
        incrRefCount(out[n++]);
    }
    if (!dropped) {
        freeOwnedArgvVector(out, n);
        return NULL;
    }
    *out_argc = n;
    return out;
}

/* Record the clocks of a write that was applied (or sent, for a local write). A write of the full key that also writes
 * the TTL, and is newer than the last TTL write, gives the key one clock and removes its element entry. Else the entry
 * keeps the TTL clock and the TTL of the last TTL write, and gets the new value clock.
 * A list write, and a stream write that is not an element write (XSETID), change only the key and value clocks.
 * MVCCRESTORE gives the key the clock of its mvcc-ts argument, not the clock of the frame: the restored value keeps its
 * own clock, so a write that is newer than it and older than the frame still wins. */
static void mvccStampCommandKeys(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break) {
    if (ts == 0 || dbid < 0 || cmd == NULL || mmOpsIsOp(cmd) || cmd->proc == mmfoldCommand || cmd->proc == mmexpiredCommand) return;
    long long restore_ts = 0;
    if (cmd->proc == mvccrestoreCommand && argc > 4 && getLongLongFromObject(argv[4], &restore_ts) == C_OK && restore_ts > 0)
        ts = (uint64_t)restore_ts;
    if (mvccIsElementWrite(cmd, argv, argc, dbid)) {
        mvccStampElementWrite(cmd, argv, argc, dbid, ts, tie_break);
        return;
    }

    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    if (numkeys <= 0) {
        getKeysFreeResult(&result);
        return;
    }

    int sequence = mvccIsSequenceWrite(cmd) || cmd->group == COMMAND_GROUP_STREAM;
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        if (sequence) {
            mvccStampSequenceKey(dbid, argv[pos], mvccCommandKeyType(cmd), ts, tie_break);
            continue;
        }
        mvccKeyElems *e = mvccGetKeyElems(dbid, argv[pos], 0);
        if (mvccWriteSetsKeyTTL(cmd, argv, argc, result.keys[i].flags) && (e == NULL || mvccClockIsNewer(ts, tie_break, &e->meta))) {
            mvccSetKeyClockAndTieBreak(dbid, argv[pos], ts, tie_break);
            mvccDropKeyElems(dbid, argv[pos]);
            continue;
        }
        if (e == NULL) e = mvccGetKeyElems(dbid, argv[pos], 1);
        robj *o = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(argv[pos]));
        mvccClockSet(&e->value, ts, tie_break);
        mvccClockSet(&e->reset, ts, tie_break);
        dictEmpty(e->elems, NULL);
        e->type = o ? o->type : -1;
        if (mvccClockIsNewer(ts, tie_break, &e->key)) {
            mvccSetKeyClockAndTieBreak(dbid, argv[pos], ts, tie_break);
            mvccClockSet(&e->key, ts, tie_break);
        }
    }

    getKeysFreeResult(&result);
}

/* Return 1 if a SET in a replay frame has a relative TTL (EX or PX). Only absolute TTLs are accepted in replay traffic. */
static int rreplaySetUsesUnsupportedTtlOptions(robj **argv, int argc) {
    if (argv == NULL || argc < 4) return 0;

    for (int i = 3; i < argc; i++) {
        if (!sdsEncodedObject(argv[i])) continue;
        sds opt = objectGetVal(argv[i]);
        if (!strcasecmp(opt, "EX") || !strcasecmp(opt, "PX")) {
            return 1;
        }
    }
    return 0;
}

/* HSETEX key [FNX|FXX] [EX|PX|EXAT|PXAT|KEEPTTL] FIELDS numfields field value ...
 * Scan only the options before FIELDS, because a field name can be "EX". */
static int rreplayHsetexUsesRelativeTtl(robj **argv, int argc) {
    for (int i = 2; i < argc; i++) {
        if (!sdsEncodedObject(argv[i])) continue;
        sds opt = objectGetVal(argv[i]);
        if (!strcasecmp(opt, "FIELDS")) return 0;
        if (!strcasecmp(opt, "EX") || !strcasecmp(opt, "PX")) return 1;
    }
    return 0;
}

/* Raw read-modify-write commands are not replay-safe with command-level MVCC.
 * Incoming replay frames with these commands are rejected. Local writes are
 * canonicalized to deterministic absolute writes before wrapping in RREPLAY. */
static int rreplayZaddHasIncr(robj **argv, int argc) {
    for (int i = 2; i < argc && sdsEncodedObject(argv[i]); i++) {
        sds opt = objectGetVal(argv[i]);
        if (!strcasecmp(opt, "INCR")) return 1;
        if (strcasecmp(opt, "NX") && strcasecmp(opt, "XX") && strcasecmp(opt, "GT") && strcasecmp(opt, "LT") && strcasecmp(opt, "CH")) return 0;
    }
    return 0;
}

/* A write that changes a part of a string (SETRANGE, SETBIT, BITFIELD, PFADD). It goes out as SET of the result, as
 * APPEND. Such a frame of a node of an older version is applied as it is. */
static int rreplayCommandIsPartialStringWrite(struct serverCommand *cmd) {
    return cmd && (cmd->proc == setrangeCommand || cmd->proc == setbitCommand || cmd->proc == bitfieldCommand ||
                   cmd->proc == pfaddCommand);
}

static int rreplayCommandIsRiskyRmw(struct serverCommand *cmd, robj **argv, int argc) {
    if (cmd == NULL) return 0;
    if (cmd->proc == zaddCommand) return rreplayZaddHasIncr(argv, argc);
    if (rreplayCommandIsPartialStringWrite(cmd)) return 1;
    return (cmd->proc == appendCommand || cmd->proc == getsetCommand ||
            cmd->proc == incrCommand || cmd->proc == decrCommand ||
            cmd->proc == incrbyCommand || cmd->proc == decrbyCommand ||
            cmd->proc == incrbyfloatCommand || cmd->proc == hincrbyCommand ||
            cmd->proc == hincrbyfloatCommand || cmd->proc == zincrbyCommand ||
            cmd->proc == hpexpireatCommand || cmd->proc == hpersistCommand);
}

static robj *rreplayDupCurrentStringValueFromDb(int dbid, robj *keyobj) {
    if (dbid < 0 || dbid >= server.dbnum || keyobj == NULL) return NULL;
    robj *value = lookupKeyReadWithFlags(createDatabaseIfNeeded(dbid), keyobj, LOOKUP_NOEFFECTS);
    if (value == NULL || value->type != OBJ_STRING) return NULL;
    return dupStringObject(value);
}

static robj **rreplayBuildSetCanonicalPayload(robj *keyobj, robj *valueobj, int keep_ttl, int *out_argc) {
    if (out_argc) *out_argc = 0;
    if (keyobj == NULL || valueobj == NULL) return NULL;

    int argc = keep_ttl ? 4 : 3;
    robj **argv = zmalloc(sizeof(robj *) * argc);
    argv[0] = createStringObject("SET", 3);
    argv[1] = dupStringObject(keyobj);
    argv[2] = dupStringObject(valueobj);
    if (keep_ttl) argv[3] = createStringObject("KEEPTTL", 7);
    if (out_argc) *out_argc = argc;
    return argv;
}

/* Convert risky local RMW writes into deterministic absolute writes before
 * wrapping them in RREPLAY, so replay stays convergent.
 * A field TTL write becomes HSETEX PXAT or HSET with the current values: the value and the TTL of a field then have one element clock. */
static robj **rreplayBuildCanonicalRmwPayload(int dbid, struct serverCommand *cmd, robj **argv, int argc, int *out_argc, const char **reason) {
    if (out_argc) *out_argc = 0;
    if (reason) *reason = "invalid";
    if (cmd == NULL || argv == NULL || argc <= 0) return NULL;
    if (dbid < 0 || dbid >= server.dbnum) {
        if (reason) *reason = "invalid dbid for canonical RMW replay";
        return NULL;
    }

    if (cmd->proc == getsetCommand) {
        if (argc != 3) {
            if (reason) *reason = "GETSET arity mismatch";
            return NULL;
        }
        return rreplayBuildSetCanonicalPayload(argv[1], argv[2], 0, out_argc);
    }

    if (cmd->proc == appendCommand || cmd->proc == incrCommand || cmd->proc == decrCommand ||
        cmd->proc == incrbyCommand || cmd->proc == decrbyCommand || cmd->proc == incrbyfloatCommand ||
        rreplayCommandIsPartialStringWrite(cmd)) {
        robj *current = rreplayDupCurrentStringValueFromDb(dbid, argv[1]);
        if (current == NULL) {
            if (reason) *reason = "unable to read resulting string value for canonical replay";
            return NULL;
        }
        robj **payload = rreplayBuildSetCanonicalPayload(argv[1], current, 1, out_argc);
        decrRefCount(current);
        return payload;
    }

    if (cmd->proc == hincrbyCommand || cmd->proc == hincrbyfloatCommand) {
        if (argc != 4) {
            if (reason) *reason = "HINCR* arity mismatch";
            return NULL;
        }
        robj *hash = lookupKeyReadWithFlags(createDatabaseIfNeeded(dbid), argv[1], LOOKUP_NOEFFECTS);
        if (hash == NULL || hash->type != OBJ_HASH) {
            if (reason) *reason = "unable to read resulting hash value for canonical replay";
            return NULL;
        }

        robj *field = getDecodedObject(argv[2]);
        robj *value = hashTypeGetValueObject(hash, objectGetVal(field));
        decrRefCount(field);
        if (value == NULL) {
            if (reason) *reason = "unable to read resulting hash field for canonical replay";
            return NULL;
        }

        robj **payload = zmalloc(sizeof(robj *) * 4);
        payload[0] = createStringObject("HSET", 4);
        payload[1] = dupStringObject(argv[1]);
        payload[2] = dupStringObject(argv[2]);
        payload[3] = value;
        if (out_argc) *out_argc = 4;
        return payload;
    }

    if (cmd->proc == zincrbyCommand || cmd->proc == zaddCommand) {
        if (cmd->proc == zincrbyCommand && argc != 4) {
            if (reason) *reason = "ZINCRBY arity mismatch";
            return NULL;
        }
        robj *zobj = lookupKeyReadWithFlags(createDatabaseIfNeeded(dbid), argv[1], LOOKUP_NOEFFECTS);
        if (zobj == NULL || zobj->type != OBJ_ZSET) {
            if (reason) *reason = "unable to read resulting zset value for canonical replay";
            return NULL;
        }

        robj *member = getDecodedObject(argv[argc - 1]);
        double score = 0;
        int score_ok = zsetScore(zobj, objectGetVal(member), &score);
        decrRefCount(member);
        if (score_ok == C_ERR) {
            if (reason) *reason = "unable to read resulting zset member for canonical replay";
            return NULL;
        }

        robj **payload = zmalloc(sizeof(robj *) * 4);
        payload[0] = createStringObject("ZADD", 4);
        payload[1] = dupStringObject(argv[1]);
        payload[2] = createStringObjectFromLongDouble(score, 0);
        payload[3] = dupStringObject(argv[argc - 1]);
        if (out_argc) *out_argc = 4;
        return payload;
    }

    if (cmd->proc == hpexpireatCommand || cmd->proc == hpersistCommand) {
        int first, stride, elem_off, count_pos;
        robj *o = lookupKeyReadWithFlags(createDatabaseIfNeeded(dbid), argv[1], LOOKUP_NOEFFECTS);
        long long when = 0;
        int persist = cmd->proc == hpersistCommand;
        if (!mvccElementWriteSpec(cmd, argv, argc, &first, &stride, &elem_off, &count_pos) || o == NULL || o->type != OBJ_HASH ||
            (!persist && getLongLongFromObject(argv[2], &when) != C_OK)) {
            if (reason) *reason = "unable to read resulting hash fields for canonical replay";
            return NULL;
        }

        int head = persist ? 2 : 6;
        robj **payload = zmalloc(sizeof(robj *) * (head + 2 * (argc - first)));
        int n = head;
        for (int i = first; i < argc; i++) {
            robj *field = getDecodedObject(argv[i]);
            unsigned char *vstr = NULL;
            unsigned int vlen = 0;
            long long vll = 0, expiry = EXPIRY_NONE;
            if (hashTypeGetValue(o, objectGetVal(field), &vstr, &vlen, &vll, &expiry) == C_OK && expiry == (persist ? EXPIRY_NONE : when)) {
                payload[n++] = field;
                payload[n++] = vstr ? createStringObject((char *)vstr, vlen) : createStringObjectFromLongLong(vll);
            } else {
                decrRefCount(field);
            }
        }
        if (n == head) {
            zfree(payload);
            if (reason) *reason = "no hash field has the resulting TTL";
            return NULL;
        }
        payload[0] = persist ? createStringObject("HSET", 4) : createStringObject("HSETEX", 6);
        payload[1] = dupStringObject(argv[1]);
        if (!persist) {
            payload[2] = createStringObject("PXAT", 4);
            payload[3] = createStringObjectFromLongLong(when);
            payload[4] = createStringObject("FIELDS", 6);
            payload[5] = createStringObjectFromLongLong((n - head) / 2);
        }
        if (out_argc) *out_argc = n;
        return payload;
    }

    if (reason) *reason = "unsupported risky RMW command for canonical replay";
    return NULL;
}

static int rreplayCommandIsSupported(struct serverCommand *cmd, robj **argv, int argc, const char **reason) {
    if (reason) *reason = "invalid";
    if (cmd == NULL || argv == NULL || argc <= 0) return 0;

    if (!(cmd->flags & CMD_WRITE)) {
        if (reason) *reason = "command is not a write command";
        return 0;
    }

    if (cmd->proc == flushdbCommand || cmd->proc == flushallCommand) return 1;
    if (mmFuncIsPayload(cmd)) return 1;

    if (cmd->flags & (CMD_BLOCKING | CMD_ADMIN | CMD_PUBSUB | CMD_ALL_DBS | CMD_TOUCHES_ARBITRARY_KEYS)) {
        if (reason) *reason = "command has unsupported flags";
        return 0;
    }

    if (cmd->proc == rreplayCommand || cmd->proc == multiCommand || cmd->proc == execCommand ||
        cmd->proc == discardCommand || cmd->proc == watchCommand || cmd->proc == unwatchCommand ||
        cmd->proc == evalCommand || cmd->proc == evalShaCommand || cmd->proc == fcallCommand ||
        cmd->proc == fcallroCommand || cmd->proc == swapdbCommand || cmd->proc == expireCommand ||
        cmd->proc == pexpireCommand || cmd->proc == setexCommand || cmd->proc == psetexCommand ||
        cmd->proc == getexCommand || cmd->proc == hexpireCommand || cmd->proc == hpexpireCommand ||
        cmd->proc == hgetexCommand) {
        if (reason) *reason = "command is explicitly unsupported in replay";
        return 0;
    }

    if (cmd->proc == setCommand && rreplaySetUsesUnsupportedTtlOptions(argv, argc)) {
        if (reason) *reason = "SET with relative TTL options is unsupported in replay";
        return 0;
    }

    if (cmd->proc == hsetexCommand && rreplayHsetexUsesRelativeTtl(argv, argc)) {
        if (reason) *reason = "HSETEX with relative TTL options is unsupported in replay";
        return 0;
    }

    if (rreplayCommandIsRiskyRmw(cmd, argv, argc) && !rreplayCommandIsPartialStringWrite(cmd)) {
        if (reason) *reason = "command is temporarily blocked in replay (risky read-modify-write semantics)";
        return 0;
    }

    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    if (numkeys <= 0) {
        getKeysFreeResult(&result);
        if (reason) *reason = "command has no key metadata";
        return 0;
    }
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos <= 0 || pos >= argc) {
            getKeysFreeResult(&result);
            if (reason) *reason = "command has invalid key position";
            return 0;
        }
    }
    getKeysFreeResult(&result);
    return 1;
}

static compressionAlgo replCompressionAlgorithm(void) {
    switch ((repl_compression_mode)server.repl_compression) {
    case REPL_COMPRESSION_NO: return ALGO_NONE;
    case REPL_COMPRESSION_YES:
    case REPL_COMPRESSION_LZ4: return ALGO_LZ4;
    case REPL_COMPRESSION_ZSTD: return ALGO_ZSTD;
    default: serverPanic("Unknown repl compression mode: %d", server.repl_compression);
    }
}

/* Append the capabilities advertised for a configured compression mode.
 * argv and lens must have room for four entries beyond argc. Zstd-capable
 * replicas also advertise LZ4 so an LZ4 primary can use the compatible codec
 * instead of dropping to plaintext. */
static int appendReplCompressionCapabilities(char **argv, size_t *lens, size_t argv_capacity, int argc, compressionAlgo algo) {
    serverAssert(argv_capacity >= (size_t)argc + 4);
    switch (algo) {
    case ALGO_NONE: return argc;
    case ALGO_ZSTD:
        argv[argc] = "capa";
        lens[argc++] = strlen("capa");
        argv[argc] = REPLICA_CAPA_ZSTD_STR;
        lens[argc++] = strlen(REPLICA_CAPA_ZSTD_STR);
        /* fall through */
    case ALGO_LZ4:
        argv[argc] = "capa";
        lens[argc++] = strlen("capa");
        argv[argc] = REPLICA_CAPA_LZ4_STR;
        lens[argc++] = strlen(REPLICA_CAPA_LZ4_STR);
        return argc;
    default: serverPanic("Unsupported replication compression algorithm: %d", algo);
    }
}

/* The whole-stream compression codec of the on-disk RDB (dump.rdb) format, i.e.
 * the codec that frames the entire RDB and is therefore what a disk-based full
 * sync sends verbatim. Derived from the configured rdbcompression codec, mapping
 * LZF to ALGO_NONE: LZF is a per-string codec inside a plain RDB envelope, not a
 * whole-stream frame. Any future whole-stream codec (e.g. zstd) flows through
 * unchanged. Ungated by replica capability, since it describes the file itself. */
static compressionAlgo rdbStreamCompressionAlgorithm(void) {
    compressionAlgo algo = rdbCompressionAlgorithm(server.rdb_compression);
    return algo == ALGO_LZF ? ALGO_NONE : algo;
}

/* Whether a replica accepts the codec used for a streaming-compressed payload. */
static bool replicaAcceptsCompressionAlgorithm(int replica_capa, compressionAlgo compression_algo) {
    switch (compression_algo) {
    case ALGO_NONE: return true;
    case ALGO_LZ4: return replica_capa & REPLICA_CAPA_LZ4;
    case ALGO_ZSTD: return replica_capa & REPLICA_CAPA_ZSTD;
    default: return false;
    }
}

/* Negotiate the wire compression codec for a replica: the strongest codec that
 * the configured repl-compression permits (as a ceiling) and that the replica
 * advertised it can decode. Codec strength follows the compressionAlgo enum
 * order (higher value = stronger), so this walks down from the configured codec
 * and returns the first the replica accepts; ALGO_NONE (plaintext) is always
 * accepted and forms the floor. A codec stronger than configured is never used,
 * and a replica that cannot decode the configured codec falls back to the
 * strongest weaker one it can (e.g. a zstd primary serves an lz4-only replica
 * with lz4 rather than dropping to plaintext). */
static compressionAlgo replicaNegotiatedCompressionAlgorithm(int replica_capa) {
    for (int algo = replCompressionAlgorithm(); algo > ALGO_NONE; algo--) {
        if (replicaAcceptsCompressionAlgorithm(replica_capa, algo)) return algo;
    }
    return ALGO_NONE;
}

/* True when the replica's live transport no longer matches what the current
 * config would negotiate for it. */
static bool replicaCompressionNeedsRenegotiation(client *replica) {
    compressionAlgo active = replica->repl_data->repl_compression ? replica->repl_data->repl_compression->compressor.algo : ALGO_NONE;
    return replicaNegotiatedCompressionAlgorithm(replica->repl_data->replica_capa) != active;
}

/* Runtime repl-compression changes converge by reconnect, since a live link
 * cannot switch between plaintext and compressed mid-stream; the reconnects
 * attempt partial resync before falling back to a full sync. Both reconcile
 * steps run from replicationCron: that is always after the CONFIG SET that
 * requested them has finished, and they pause during a failover so a transport
 * change never disconnects the failover target. */

/* Disconnect at most one online replica whose transport mismatches the
 * current setting. Stateless and idempotent, called every cron tick: at most
 * one link converges per tick, so a config change never disconnects the
 * whole fleet at once. Still-syncing replicas keep their frozen decision and
 * become eligible for reconciliation after they are online. */
static void reconcileReplicaCompression(void) {
    listIter li;
    listNode *ln;

    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;
        if (replica->repl_data->repl_state != REPLICA_STATE_ONLINE) continue;
        if (replica->repl_data->repl_start_cmd_stream_on_ack || replica->flag.close_asap) continue;
        if (!replicaCompressionNeedsRenegotiation(replica)) continue;

        serverLog(LL_NOTICE, "Disconnecting replica %s to renegotiate replication compression (now %s)",
                  replicationGetReplicaName(replica), compressionAlgoName(replCompressionAlgorithm()));
        freeClientAsync(replica);
        return;
    }
}

/* Drop an established upstream link when its advertised capability no longer
 * matches the current configuration. A change made during handshake or full
 * sync waits until the link is connected, preserving the in-progress sync. */
static void reconcileUpstreamCompression(void) {
    if (!server.primary_host || server.repl_state != REPL_STATE_CONNECTED) return;
    if (server.repl_compression_advertised == REPL_COMPRESSION_CAPA_UNKNOWN) return;
    serverAssert(server.primary != NULL);
    if (server.primary->flag.close_asap) return;

    compressionAlgo configured_algo = replCompressionAlgorithm();
    compressionAlgo advertised_algo = (compressionAlgo)server.repl_compression_advertised;
    if (configured_algo == advertised_algo) return;

    /* A retired reader means the live stream was classified as plaintext.
     * Disabling compression then needs no reconnect; a future handshake will
     * advertise the new setting. */
    if (configured_algo == ALGO_NONE && !server.repl_stream_reader) return;

    serverLog(LL_NOTICE, "Disconnecting from primary to renegotiate replication compression (now %s)",
              compressionAlgoName(configured_algo));
    server.repl_compression_advertised = REPL_COMPRESSION_CAPA_UNKNOWN;
    freeClientAsync(server.primary);
}

/* Enable framed transport compression for a replica at PSYNC completion when
 * it advertised support for the primary's selected codec. The write path emits
 * the VCS envelope with the first compressed batch. No-ops when the link stays
 * plaintext or is already compressed (dual-channel reaches both the +CONTINUE
 * and put-online paths). Returns C_ERR when initialization failed; the caller
 * drops the link. */
static int replicaEnableCompressionIfNegotiated(client *replica) {
    compressionAlgo algo = replicaNegotiatedCompressionAlgorithm(replica->repl_data->replica_capa);
    if (algo == ALGO_NONE) return C_OK;
    if (replica->repl_data->repl_compression) return C_OK;

    serverAssert(replica->io_write_state == CLIENT_IDLE);

    replicaCompressionState *compression = zcalloc(sizeof(*compression));
    bool want_integrity = !connIsIntegrityChecked(replica->conn);
    uint8_t checksum_flags = want_integrity ? streamCodecIntegrityChecksumFlags(algo) : 0;
    if (streamCompressorInit(&compression->compressor, algo, 0, checksum_flags) != C_OK) {
        zfree(compression);
        serverLog(LL_WARNING, "Failed to initialize compression for replica %s", replicationGetReplicaName(replica));
        return C_ERR;
    }
    compression->out_buf = sdsempty();
    if (want_integrity && streamCodecNeedsBoundedFramesForIntegrity(algo))
        compression->frame_max_bytes = REPL_COMPRESSION_BATCH_SIZE;

    replica->repl_data->repl_compression = compression;

    serverLog(LL_NOTICE, "Replication compression enabled for replica %s (algo=%s)", replicationGetReplicaName(replica),
              compressionAlgoName(algo));
    return C_OK;
}

static void replFreeStreamReader(void) {
    if (server.repl_stream_reader) {
        streamPushReaderFree(server.repl_stream_reader);
        zfree(server.repl_stream_reader);
        server.repl_stream_reader = NULL;
    }
}

/* (Re)create the replica-side push reader for a fresh primary stream. A primary
 * can compress only with the codec this replica advertised in the current
 * handshake, so keep the ordinary read path when it advertised none. The
 * primary may still choose plaintext; classify that from the leading bytes. */
static void replResetStreamReader(void) {
    replFreeStreamReader();
    serverAssert(server.repl_compression_advertised != REPL_COMPRESSION_CAPA_UNKNOWN);
    if (server.repl_compression_advertised == ALGO_NONE) return;
    server.repl_stream_reader = zmalloc(sizeof(*server.repl_stream_reader));
    streamPushReaderInit(server.repl_stream_reader, VCS_STREAM_REPL);
}

bool replStreamHasPendingDecode(void) {
    return server.repl_stream_reader && streamPushReaderHasPendingDecode(server.repl_stream_reader);
}

/* Decode wire bytes into primary->querybuf, advancing read_reploff by the
 * decoded byte count. handleReadResult accounts the encoded bytes in network
 * statistics but skips read_reploff while this reader is active. Returns the
 * decoded byte count (0 means a partial envelope or compressed block was
 * buffered), or -1 when the stream is corrupt and the caller should disconnect
 * the link. Once the probe classifies the stream as plaintext, the reader
 * retires itself: later reads take the regular read path on the main thread
 * (callers gate on server.repl_stream_reader). */
ssize_t replDecodeToQueryBuf(client *primary, const void *wire_buf, size_t wire_len, size_t output_budget) {
    streamPushReader *reader = server.repl_stream_reader;
    serverAssert(reader != NULL);
    if (wire_len == 0 && !streamPushReaderHasPendingDecode(reader)) return 0;
    serverAssert(output_budget > 0);

    /* Decoded output grows the query buffer, so it must be private. The
     * reader path never assigns the thread-shared query buffer, so the
     * buffer here is always private or NULL. */
    if (primary->querybuf == NULL) primary->querybuf = sdsempty();

    size_t before = sdslen(primary->querybuf);
    const void *input = wire_buf;
    size_t input_len = wire_len;
    streamPushReaderResult result;
    do {
        size_t produced = sdslen(primary->querybuf) - before;
        result = streamPushReaderFeed(reader, input, input_len, &primary->querybuf, output_budget - produced);
        if (result == STREAM_PUSH_READER_ERR) return -1;
        input = NULL;
        input_len = 0;
        if (result == STREAM_PUSH_READER_FRAME_DONE &&
            streamPushReaderStartNextFrame(reader) != C_OK) {
            return -1;
        }
    } while (result == STREAM_PUSH_READER_FRAME_DONE &&
             streamPushReaderHasPendingDecode(reader) &&
             sdslen(primary->querybuf) - before < output_budget);

    size_t produced = sdslen(primary->querybuf) - before;
    if (primary->querybuf_peak < sdslen(primary->querybuf)) primary->querybuf_peak = sdslen(primary->querybuf);

    primary->repl_data->read_reploff += (long long)produced;

    /* Plaintext stream confirmed: the reader is pure overhead from here on. */
    if (reader->state == STREAM_PUSH_READER_PASSTHROUGH) replFreeStreamReader();
    return (ssize_t)produced;
}

/* Return the pointer to a string representing the replica ip:listening_port
 * pair. Mostly useful for logging, since we want to log a replica using its
 * IP address and its listening port which is more clear for the user, for
 * example: "Closing connection with replica 10.1.2.3:6380". */
char *replicationGetReplicaName(client *c) {
    static char buf[NET_HOST_PORT_STR_LEN];
    char ip[NET_IP_STR_LEN];

    ip[0] = '\0';
    buf[0] = '\0';
    if (c->repl_data->replica_addr || connAddrPeerName(c->conn, ip, sizeof(ip), NULL) != -1) {
        char *addr = c->repl_data->replica_addr ? c->repl_data->replica_addr : ip;
        if (c->repl_data->replica_listening_port)
            formatAddr(buf, sizeof(buf), addr, c->repl_data->replica_listening_port);
        else
            snprintf(buf, sizeof(buf), "%s:<unknown-replica-port>", addr);
    } else {
        snprintf(buf, sizeof(buf), "client id #%llu", (unsigned long long)c->id);
    }
    return buf;
}

/* Plain unlink() can block for quite some time in order to actually apply
 * the file deletion to the filesystem. This call removes the file in a
 * background thread instead. We actually just do close() in the thread,
 * by using the fact that if there is another instance of the same file open,
 * the foreground unlink() will only remove the fs name, and deleting the
 * file's storage space will only happen once the last reference is lost. */
int bg_unlink(const char *filename) {
    int fd = open(filename, O_RDONLY | O_NONBLOCK);
    if (fd == -1) {
        /* Can't open the file? Fall back to unlinking in the main thread. */
        return unlink(filename);
    } else {
        /* The following unlink() removes the name but doesn't free the
         * file contents because a process still has it open. */
        int retval = unlink(filename);
        if (retval == -1) {
            /* If we got an unlink error, we just return it, closing the
             * new reference we have to the file. */
            int old_errno = errno;
            close(fd); /* This would overwrite our errno. So we saved it. */
            errno = old_errno;
            return -1;
        }
        bioCreateCloseJob(fd, 0, 0);
        return 0; /* Success. */
    }
}

/* ---------------------------------- PRIMARY -------------------------------- */

void createReplicationBacklog(void) {
    serverAssert(server.repl_backlog == NULL);
    server.repl_backlog = zmalloc(sizeof(replBacklog));
    server.repl_backlog->ref_repl_buf_node = NULL;
    server.repl_backlog->unindexed_count = 0;
    server.repl_backlog->blocks_index = raxNew();
    server.repl_backlog->histlen = 0;
    /* We don't have any data inside our buffer, but virtually the first
     * byte we have is the next byte that will be generated for the
     * replication stream. */
    server.repl_backlog->offset = server.primary_repl_offset + 1;
}

/* This function is called when the user modifies the replication backlog
 * size at runtime. It is up to the function to resize the buffer and setup it
 * so that it contains the same data as the previous one (possibly less data,
 * but the most recent bytes, or the same data and more free space in case the
 * buffer is enlarged). */
void resizeReplicationBacklog(void) {
    if (server.repl_backlog_size < CONFIG_REPL_BACKLOG_MIN_SIZE)
        server.repl_backlog_size = CONFIG_REPL_BACKLOG_MIN_SIZE;
    if (server.repl_backlog) incrementalTrimReplicationBacklog(REPL_BACKLOG_TRIM_BLOCKS_PER_CALL);
}

void freeReplicationBacklog(void) {
    serverAssert(listLength(server.replicas) == 0);
    if (server.repl_backlog == NULL) return;

    /* Decrease the start buffer node reference count. */
    if (server.repl_backlog->ref_repl_buf_node) {
        replBufBlock *o = listNodeValue(server.repl_backlog->ref_repl_buf_node);
        serverAssert(o->refcount == 1); /* Last reference. */
        o->refcount--;
    }

    /* Replication buffer blocks are completely released when we free the
     * backlog, since the backlog is released only when there are no replicas
     * and the backlog keeps the last reference of all blocks. */
    freeReplicationBacklogRefMemAsync(server.repl_buffer_blocks, server.repl_backlog->blocks_index);
    resetReplicationBuffer();
    zfree(server.repl_backlog);
    server.repl_backlog = NULL;
}

/* To make search offset from replication buffer blocks quickly
 * when replicas ask partial resynchronization, we create one index
 * block every REPL_BACKLOG_INDEX_PER_BLOCKS blocks. */
void createReplicationBacklogIndex(listNode *ln) {
    server.repl_backlog->unindexed_count++;
    if (server.repl_backlog->unindexed_count >= REPL_BACKLOG_INDEX_PER_BLOCKS) {
        replBufBlock *o = listNodeValue(ln);
        uint64_t encoded_offset = htonu64(o->repl_offset);
        raxInsert(server.repl_backlog->blocks_index, (unsigned char *)&encoded_offset, sizeof(uint64_t), ln, NULL);
        server.repl_backlog->unindexed_count = 0;
    }
}

/* Rebase replication buffer blocks' offset since the initial
 * setting offset starts from 0 when primary restart. */
void rebaseReplicationBuffer(long long base_repl_offset) {
    raxFree(server.repl_backlog->blocks_index);
    server.repl_backlog->blocks_index = raxNew();
    server.repl_backlog->unindexed_count = 0;

    listIter li;
    listNode *ln;
    listRewind(server.repl_buffer_blocks, &li);
    while ((ln = listNext(&li))) {
        replBufBlock *o = listNodeValue(ln);
        o->repl_offset += base_repl_offset;
        createReplicationBacklogIndex(ln);
    }
}

/* Return a client by ID, or NULL if the client ID is not in the set
 * of replicas waiting psync clients. */
static inline client *lookupRdbClientByID(uint64_t id) {
    id = htonu64(id);
    void *c = NULL;
    raxFind(server.replicas_waiting_psync, (unsigned char *)&id, sizeof(id), &c);
    return c;
}

/* Decide which RDB version to send to a replica. */
int replicaRdbVersion(client *replica) {
    if (!(replica->repl_data->replica_capa & REPLICA_CAPA_EOF)) {
        /* The replica doesn't have CAPA EOF, so we need to use disk-based
         * replication, but we don't want to write an old RDB version to disk,
         * because it can be reused for disk-based full sync to other replicas,
         * so we force the latest RDB version. */
        return RDB_VERSION;
    }
    /* Search the version map backwards to select the highest RDB version the
     * replica understands. */
    const int n = sizeof(RDB_VERSION_MAP) / sizeof(RDB_VERSION_MAP[0]);
    for (int i = n - 1; i >= 0; i--) {
        if (replica->repl_data->replica_version >= RDB_VERSION_MAP[i][1]) {
            return RDB_VERSION_MAP[i][0];
        }
    }
    /* Fallback to RDB 11, which was introduced in 7.2.
     *
     * 7.2 and older don't report their version. If no version was provided, we
     * assume it's 7.2. We don't currently produce RDB 10 (7.0) and RDB 9
     * (5.0--6.2). */
    return 11;
}

/* Replication: Primary side - connections association.
 * During dual channel sync, association is used to keep replication data
 * in the backlog until the replica requests PSYNC.
 * Association occurs in two forms:
 * 1. If there's an existing buffer block at fork time, the replica is attached to the tail.
 * 2. If there's no tail, the replica is attached when a new buffer block is created
 *    (see the Retrospect function below).
 * The replica RDB client ID is used as a unique key for this association.
 * If a COB overrun occurs, the association is deleted and the RDB connection is dropped. */
void addRdbReplicaToPsyncWait(client *replica_rdb_client) {
    listNode *ln = NULL;
    replBufBlock *tail = NULL;
    if (server.repl_backlog == NULL) {
        createReplicationBacklog();
    } else {
        ln = listLast(server.repl_buffer_blocks);
        tail = ln ? listNodeValue(ln) : NULL;
        if (tail) {
            tail->refcount++;
        }
    }
    dualChannelServerLog(LL_DEBUG, "Add rdb replica %s to waiting psync, with cid %llu, %s ",
                         replicationGetReplicaName(replica_rdb_client), (unsigned long long)replica_rdb_client->id,
                         tail ? "tracking repl-backlog tail" : "no repl-backlog to track");
    replica_rdb_client->repl_data->ref_repl_buf_node = tail ? ln : NULL;
    /* Prevent rdb client from being freed before psync is established. */
    replica_rdb_client->flag.protected_rdb_channel = 1;
    uint64_t id = htonu64(replica_rdb_client->id);
    raxInsert(server.replicas_waiting_psync, (unsigned char *)&id, sizeof(id), replica_rdb_client, NULL);
}

/* Attach waiting psync replicas with new replication backlog head. */
void backfillRdbReplicasToPsyncWait(void) {
    listNode *ln = listFirst(server.repl_buffer_blocks);
    replBufBlock *head = ln ? listNodeValue(ln) : NULL;
    raxIterator iter;

    if (head == NULL) return;
    /* Update waiting psync replicas to wait on new buffer block */
    raxStart(&iter, server.replicas_waiting_psync);
    raxSeek(&iter, "^", NULL, 0);
    while (raxNext(&iter)) {
        client *replica_rdb_client = iter.data;
        if (replica_rdb_client->repl_data->ref_repl_buf_node) continue;
        replica_rdb_client->repl_data->ref_repl_buf_node = ln;
        head->refcount++;
        dualChannelServerLog(LL_DEBUG, "Attach replica rdb client %llu to repl buf block",
                             (long long unsigned int)replica_rdb_client->id);
    }
    raxStop(&iter);
}

void removeReplicaFromPsyncWait(client *replica_main_client) {
    listNode *ln;
    replBufBlock *o;
    /* Get replBufBlock pointed by this replica */
    client *replica_rdb_client = lookupRdbClientByID(replica_main_client->repl_data->associated_rdb_client_id);
    /* Callers must confirm the rdb client exists via lookupRdbClientByID() first. */
    serverAssert(replica_rdb_client != NULL);
    ln = replica_rdb_client->repl_data->ref_repl_buf_node;
    o = ln ? listNodeValue(ln) : NULL;
    if (o != NULL) {
        serverAssert(o->refcount > 0);
        o->refcount--;
    }
    replica_rdb_client->repl_data->ref_repl_buf_node = NULL;
    replica_rdb_client->flag.protected_rdb_channel = 0;
    dualChannelServerLog(LL_DEBUG, "Remove psync waiting replica %s with cid %llu, repl buffer block %s",
                         replicationGetReplicaName(replica_main_client),
                         (long long unsigned int)replica_main_client->repl_data->associated_rdb_client_id,
                         o ? "ref count decreased" : "doesn't exist");
    uint64_t id = htonu64(replica_rdb_client->id);
    raxRemove(server.replicas_waiting_psync, (unsigned char *)&id, sizeof(id), NULL);
}

void resetReplicationBuffer(void) {
    server.repl_buffer_mem = 0;
    server.repl_buffer_blocks = listCreate();
    listSetFreeMethod(server.repl_buffer_blocks, zfree);
}

int canFeedReplicaReplBuffer(client *replica) {
    /* Don't feed replicas that only want the RDB. */
    if (replica->flag.repl_rdbonly) return 0;

    /* Don't feed replicas that are still waiting for BGSAVE to start. */
    if (replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_START) return 0;

    /* Don't feed replicas that are syncing via forkless-save-to-socket while the
     * iterator is still scanning the keyspace: replication is inlined into the
     * RDB stream by the iterator, so the shared backlog is not needed yet. */
    if (replica->flag.forkless_managed && isForklessSaveInProgress() &&
        forklessIteratorOwnsIncomingReplication())
        return 0;

    return 1;
}

/* Similar with 'prepareClientToWrite', note that we must call this function
 * before feeding replication stream into global replication buffer, since
 * clientHasPendingReplies in prepareClientToWrite will access the global
 * replication buffer to make judgements. */
int prepareReplicasToWrite(void) {
    listIter li;
    listNode *ln;
    int prepared = 0;

    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;
        if (!canFeedReplicaReplBuffer(replica)) continue;
        if (prepareClientToWrite(replica) == C_ERR) continue;
        prepared++;
    }

    return prepared;
}

/* Resolve the end of the replication-buffer range that may be sent to
 * replicas now, as a (node, pos) pair with pos in (0, used], so the last
 * block of a send range is never empty.
 *
 * Without reply blocking this is the buffer tail. With it, this is the last
 * byte whose AOF record is fsynced, so a replica never receives a write the
 * primary could still lose on a crash. Bytes past the limit stay in the
 * shared buffer until the fsync covering them completes.
 *
 * Returns 0 when nothing may be sent: the buffer is empty, or the durable
 * offset lies before the first retained block. */
int getReplicationSendLimit(listNode **last_node, size_t *last_pos) {
    listNode *ln = listLast(server.repl_buffer_blocks);
    if (ln == NULL) return 0;
    replBufBlock *block = listNodeValue(ln);

    if (!isPrimaryReplyBlockingEnabled()) {
        *last_node = ln;
        *last_pos = block->used;
        return 1;
    }

    long long durable = getAofDurableOffset();
    if (durable >= server.primary_repl_offset) {
        /* Everything fed so far is durable. */
        *last_node = ln;
        *last_pos = block->used;
        return 1;
    }

    /* Walk back to the block holding the last durable byte. Only bytes fed
     * since the in-flight fsync started can lie past it, so this is short. */
    while (block->repl_offset > durable) {
        ln = listPrevNode(ln);
        if (ln == NULL) return 0;
        block = listNodeValue(ln);
    }
    *last_node = ln;
    /* The loop leaves block->repl_offset <= durable, so pos is at least 1.
     * Blocks are offset-contiguous and durable < primary_repl_offset, so pos
     * is at most block->used. The assert checks that in debug builds; the
     * clamp keeps a release build from sending past the block if it fails. */
    size_t pos = (size_t)(durable - block->repl_offset + 1);
    debugServerAssert(pos > 0 && pos <= block->used);
    *last_pos = MIN(pos, block->used);
    return 1;
}

/* Return 1 if replica c's cursor is strictly before the send limit, i.e. it
 * has bytes that may be sent now. Compares absolute replication offsets, so a
 * cursor at the start of one block equals a limit at the end of the previous
 * block, and a limit that has fallen behind the cursor (the durable offset
 * restarts after CONFIG SET appendonly yes) reads as nothing to send. Relies
 * on blocks being offset-contiguous, as PSYNC lookup already does. */
int replicaCursorBeforeSendLimit(client *c, listNode *limit_node, size_t limit_pos) {
    replBufBlock *cur = listNodeValue(c->repl_data->ref_repl_buf_node);
    replBufBlock *lim = listNodeValue(limit_node);
    long long cursor_offset = cur->repl_offset + (long long)c->repl_data->ref_block_pos;
    long long limit_offset = lim->repl_offset + (long long)limit_pos;
    return cursor_offset < limit_offset;
}

/* Queue replicas parked at the durable send limit so the next
 * handleClientsWithPendingWrites() sends the bytes that became durable.
 *
 * A parked replica has no pending replies, so postWriteToClient() removed its
 * write handler, and once the limit moves prepareClientToWrite() skips it
 * because a client with pending replies is assumed to be armed already. */
void wakeReplicasForDurableProgress(void) {
    listIter li;
    listNode *ln;

    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;
        if (!canFeedReplicaReplBuffer(replica)) continue;
        if (replica->flag.close_asap) continue;
        /* Already armed: the write handler or IO job will pick up the new
         * limit. */
        if (replica->io_write_state != CLIENT_IDLE || connHasWriteHandler(replica->conn)) continue;
        if (clientHasPendingReplies(replica)) putClientInPendingWriteQueue(replica);
    }
}

/* Wrapper for feedReplicationBuffer() that takes string Objects
 * as input. */
void feedReplicationBufferWithObject(robj *o) {
    char llstr[LONG_STR_SIZE];
    void *p;
    size_t len;

    if (objectGetEncoding(o) == OBJ_ENCODING_INT) {
        len = ll2string(llstr, sizeof(llstr), (long)objectGetVal(o));
        p = llstr;
    } else {
        len = sdslen(objectGetVal(o));
        p = objectGetVal(o);
    }
    feedReplicationBuffer(p, len);
}

/* Generally, we only have one replication buffer block to trim when replication
 * backlog size exceeds our setting and no replica reference it. But if replica
 * clients disconnect, we need to free many replication buffer blocks that are
 * referenced. It would cost much time if there are a lots blocks to free, that
 * will freeze server, so we trim replication backlog incrementally. */
void incrementalTrimReplicationBacklog(size_t max_blocks) {
    serverAssert(server.repl_backlog != NULL);

    size_t trimmed_blocks = 0;
    while (server.repl_backlog->histlen > server.repl_backlog_size && trimmed_blocks < max_blocks) {
        /* We never trim backlog to less than one block. */
        if (listLength(server.repl_buffer_blocks) <= 1) break;

        /* Replicas increment the refcount of the first replication buffer block
         * they refer to, in that case, we don't trim the backlog even if
         * backlog_histlen exceeds backlog_size. This implicitly makes backlog
         * bigger than our setting, but makes the primary accept partial resync as
         * much as possible. So that backlog must be the last reference of
         * replication buffer blocks. */
        listNode *first = listFirst(server.repl_buffer_blocks);
        serverAssert(first == server.repl_backlog->ref_repl_buf_node);
        replBufBlock *fo = listNodeValue(first);
        if (fo->refcount != 1) break;

        /* We don't try trim backlog if backlog valid size will be lessen than
         * setting backlog size once we release the first repl buffer block. */
        if (server.repl_backlog->histlen - (long long)fo->size <= server.repl_backlog_size) break;

        /* Decr refcount and release the first block later. */
        fo->refcount--;
        trimmed_blocks++;
        server.repl_backlog->histlen -= fo->size;

        /* Go to use next replication buffer block node. */
        listNode *next = listNextNode(first);
        server.repl_backlog->ref_repl_buf_node = next;
        serverAssert(server.repl_backlog->ref_repl_buf_node != NULL);
        /* Incr reference count to keep the new head node. */
        ((replBufBlock *)listNodeValue(next))->refcount++;

        /* Remove the node in recorded blocks. */
        uint64_t encoded_offset = htonu64(fo->repl_offset);
        raxRemove(server.repl_backlog->blocks_index, (unsigned char *)&encoded_offset, sizeof(uint64_t), NULL);

        /* Delete the first node from global replication buffer. */
        serverAssert(fo->refcount == 0 && fo->used == fo->size);
        server.repl_buffer_mem -= (fo->size + sizeof(listNode) + sizeof(replBufBlock));
        listDelNode(server.repl_buffer_blocks, first);
    }

    /* Set the offset of the first byte we have in the backlog. */
    server.repl_backlog->offset = server.primary_repl_offset - server.repl_backlog->histlen + 1;
}

/* Free replication buffer blocks that are referenced by this client. */
void freeReplicaReferencedReplBuffer(client *replica) {
    /* Remove the client from the psync-wait set keyed on its own id. We do this
     * unconditionally rather than gating on replica->flag.repl_rdb_channel, as the
     * flag can be cleared while an entry is still tracked, and raxRemove() is a
     * no-op when the key is absent. Gating on the flag could leave a freed client
     * pointer in the rax that a later PSYNC would dereference. */
    uint64_t rdb_cid = htonu64(replica->id);
    if (raxRemove(server.replicas_waiting_psync, (unsigned char *)&rdb_cid, sizeof(rdb_cid), NULL)) {
        dualChannelServerLog(LL_DEBUG, "Remove psync waiting replica %s with cid %llu from replicas rax.",
                             replicationGetReplicaName(replica), (long long unsigned int)replica->id);
    }
    if (replica->repl_data->ref_repl_buf_node != NULL) {
        /* Decrease the start buffer node reference count. */
        replBufBlock *o = listNodeValue(replica->repl_data->ref_repl_buf_node);
        serverAssert(o->refcount > 0);
        o->refcount--;
        incrementalTrimReplicationBacklog(REPL_BACKLOG_TRIM_BLOCKS_PER_CALL);
    }
    replica->repl_data->ref_repl_buf_node = NULL;
    replica->repl_data->ref_block_pos = 0;
}

/* Replication: Primary side.
 * Append bytes into the global replication buffer list, replication backlog and
 * all replica clients use replication buffers collectively, this function replace
 * 'addReply*', 'feedReplicationBacklog' for replicas and replication backlog,
 * First we add buffer into global replication buffer block list, and then
 * update replica / replication-backlog referenced node and block position. */
void feedReplicationBuffer(char *s, size_t len) {
    static long long repl_block_id = 0;

    if (server.repl_backlog == NULL) return;

    clusterSlotStatsIncrNetworkBytesOutForReplication(len);

    while (len > 0) {
        size_t start_pos = 0;        /* The position of referenced block to start sending. */
        listNode *start_node = NULL; /* Replica/backlog starts referenced node. */
        int add_new_block = 0;       /* Create new block if current block is total used. */
        listNode *ln = listLast(server.repl_buffer_blocks);
        replBufBlock *tail = ln ? listNodeValue(ln) : NULL;
        int empty_backlog = (tail == NULL);

        /* Append to tail string when possible. */
        if (tail && tail->size > tail->used) {
            start_node = listLast(server.repl_buffer_blocks);
            start_pos = tail->used;
            /* Copy the part we can fit into the tail, and leave the rest for a
             * new node */
            size_t avail = tail->size - tail->used;
            size_t copy = (avail >= len) ? len : avail;
            memcpy(tail->buf + tail->used, s, copy);
            tail->used += copy;
            s += copy;
            len -= copy;
            server.primary_repl_offset += copy;
            server.repl_backlog->histlen += copy;
        }
        if (len) {
            /* Create a new node, make sure it is allocated to at
             * least PROTO_REPLY_CHUNK_BYTES */
            size_t usable_size;
            /* Avoid creating nodes smaller than PROTO_REPLY_CHUNK_BYTES, so that we can append more data into them,
             * and also avoid creating nodes bigger than repl_backlog_size / 16, so that we won't have huge nodes that
             * can't trim when we only still need to hold a small portion from them. */
            size_t limit = max((size_t)server.repl_backlog_size / 16, (size_t)PROTO_REPLY_CHUNK_BYTES);
            size_t size = min(max(len, (size_t)PROTO_REPLY_CHUNK_BYTES), limit);
            tail = zmalloc_usable(size + sizeof(replBufBlock), &usable_size);
            /* Take over the allocation's internal fragmentation */
            tail->size = usable_size - sizeof(replBufBlock);
            size_t copy = (tail->size >= len) ? len : tail->size;
            tail->used = copy;
            tail->refcount = 0;
            tail->repl_offset = server.primary_repl_offset + 1;
            tail->id = repl_block_id++;
            memcpy(tail->buf, s, copy);
            listAddNodeTail(server.repl_buffer_blocks, tail);
            /* We also count the list node memory into replication buffer memory. */
            server.repl_buffer_mem += (usable_size + sizeof(listNode));
            add_new_block = 1;
            if (start_node == NULL) {
                start_node = listLast(server.repl_buffer_blocks);
                start_pos = 0;
            }
            s += copy;
            len -= copy;
            server.primary_repl_offset += copy;
            server.repl_backlog->histlen += copy;
        }
        if (empty_backlog && raxSize(server.replicas_waiting_psync) > 0) {
            /* Increase refcount for pending replicas. */
            backfillRdbReplicasToPsyncWait();
        }

        /* For output buffer of replicas. */
        listIter li;
        listRewind(server.replicas, &li);
        while ((ln = listNext(&li))) {
            client *replica = ln->value;
            if (!canFeedReplicaReplBuffer(replica) && !(replica->flag.protected_rdb_channel)) continue;
            /* Update shared replication buffer start position. */
            if (replica->repl_data->ref_repl_buf_node == NULL) {
                replica->repl_data->ref_repl_buf_node = start_node;
                replica->repl_data->ref_block_pos = start_pos;
                /* Only increase the start block reference count. */
                ((replBufBlock *)listNodeValue(start_node))->refcount++;
            }

            /* Check output buffer limit only when add new block. */
            if (add_new_block) closeClientOnOutputBufferLimitReached(replica, 1);
        }

        /* For replication backlog */
        if (server.repl_backlog->ref_repl_buf_node == NULL) {
            server.repl_backlog->ref_repl_buf_node = start_node;
            /* Only increase the start block reference count. */
            ((replBufBlock *)listNodeValue(start_node))->refcount++;

            /* Replication buffer must be empty before adding replication stream
             * into replication backlog. */
            serverAssert(add_new_block == 1 && start_pos == 0);
        }
        if (add_new_block) {
            createReplicationBacklogIndex(listLast(server.repl_buffer_blocks));
            /* It is important to trim after adding replication data to keep the backlog size close to
             * repl_backlog_size in the common case. We wait until we add a new block to avoid repeated
             * unnecessary trimming attempts when small amounts of data are added. See comments in
             * freeMemoryGetNotCountedMemory() for details on replication backlog memory tracking. */
            incrementalTrimReplicationBacklog(REPL_BACKLOG_TRIM_BLOCKS_PER_CALL);
        }
    }
}

/* Bulk values larger than this threshold bypass the staging buffer in
 * replicationFeedReplicas() and are handed to feedReplicationBuffer() directly.
 * Below it, the extra memcpy through the staging buffer is cheaper than the
 * fixed per-call cost of feedReplicationBuffer (replica-list walk, slot stats
 * accounting, backlog tail lookup, output-buffer-limit checks). */
#define REPL_BULK_INLINE_THRESHOLD 256

/* Append the RESP bulk-length prefix `$<len>\r\n` for a payload of `len` bytes.
 * Uses ll2string explicitly so 64-bit lengths are encoded correctly regardless
 * of sdscatfmt's specifier choice. */
static sds catReplicationBulkLen(sds frame, size_t len) {
    char aux[LONG_STR_SIZE + 3];
    aux[0] = '$';
    int n = ll2string(aux + 1, sizeof(aux) - 1, (long long)len);
    aux[n + 1] = '\r';
    aux[n + 2] = '\n';
    return sdscatlen(frame, aux, n + 3);
}

/* Send a SELECT command to every replica, unless they already have this db
 * selected. */
static void replicationFeedSelectDb(int dictid) {
    if (server.replicas_eldb == dictid) return;

    robj *selectcmd = generateSelectCommand(dictid);
    feedReplicationBufferWithObject(selectcmd);

    /* Although the SELECT command is not associated with any slot,
     * its per-slot network-bytes-out accumulation is made by the above function call.
     * To cancel-out this accumulation, below adjustment is made. */
    clusterSlotStatsDecrNetworkBytesOutForReplication(sdslen(objectGetVal(selectcmd)));

    decrRefCount(selectcmd);

    server.replicas_eldb = dictid;
}

/* Propagate write commands to replication stream.
 *
 * This function is used if the instance is a primary: we use the commands
 * received by our clients in order to create the replication stream.
 * Instead if the instance is a replica and has sub-replicas attached, we use
 * replicationFeedStreamFromPrimaryStream() */
static int mm_feed_local = 0;

/* Multi-master: feed a command, as is, only to the replication stream of this node (PROPAGATE_MM_LOCAL). */
void replicationFeedReplicasMMLocal(int dictid, robj **argv, int argc) {
    mm_feed_local = 1;
    replicationFeedReplicas(dictid, argv, argc);
    mm_feed_local = 0;
}

void replicationFeedReplicas(int dictid, robj **argv, int argc) {
    /* In case we propagate a command that doesn't touch keys (PING, REPLCONF) we
     * pass dbid=-1 that indicate there is no need to replicate `select` command. */
    serverAssert(dictid == -1 || (dictid >= 0 && dictid < server.dbnum));

    /* If the instance is not a top level primary, return ASAP: we'll just proxy
     * the stream of data we receive from our primary instead, in order to
     * propagate *identical* replication stream. In this way this replica can
     * advertise the same replication ID as the primary (since it shares the
     * primary replication history and has the same backlog and offsets). */
    int is_rreplay = (argc > 0 && argv != NULL && argv[0] != NULL && !strcasecmp(objectGetVal(argv[0]), "RREPLAY"));
    int is_ping = (argc == 1 && argv != NULL && argv[0] != NULL && !strcasecmp(objectGetVal(argv[0]), "PING"));
    int mm_allowed = (server.active_replica && server.multi_master && (is_rreplay || is_ping || mm_feed_local));
    if (server.primary_host != NULL && !mm_allowed) {
        return;
    }

    /* If there aren't replicas, and there is no backlog buffer to populate,
     * we can return ASAP. */
    if (server.repl_backlog == NULL && listLength(server.replicas) == 0) {
        /* We increment the repl_offset anyway, since we use that for tracking AOF fsyncs
         * even when there's no replication active. This code will not be reached if AOF
         * is also disabled. */
        server.primary_repl_offset += 1;
        return;
    }

    /* We can't have replicas attached and no backlog. */
    serverAssert(!(listLength(server.replicas) != 0 && server.repl_backlog == NULL));

    /* Must install write handler for all replicas first before feeding
     * replication stream. */
    prepareReplicasToWrite();

    /* Send SELECT command to every replica if needed. */
    if (dictid != -1) replicationFeedSelectDb(dictid);

    /* Build the RESP frame for this command in a staging buffer, then push it
     * to feedReplicationBuffer in as few calls as possible. Collapses the
     * fragmented calls to feedReplicationBuffer into one call
     * for typical commands.
     *
     * For bulks larger than REPL_BULK_INLINE_THRESHOLD we flush the staging
     * buffer and feed the bulk bytes directly, avoiding an extra full-buffer
     * memcpy. */
    sds frame = sdsempty();
    /* Add the multi bulk reply length. */
    frame = sdscatfmt(frame, "*%i\r\n", argc);

    for (int j = 0; j < argc; j++) {
        robj *o = argv[j];
        if (o->encoding == OBJ_ENCODING_INT) {
            char aux[LONG_STR_SIZE];
            size_t dlen = ll2string(aux, sizeof(aux), (long)objectGetVal(o));
            frame = catReplicationBulkLen(frame, dlen);
            frame = sdscatlen(frame, aux, dlen);
            frame = sdscatlen(frame, "\r\n", 2);
        } else {
            size_t objlen = stringObjectLen(o);
            frame = catReplicationBulkLen(frame, objlen);
            if (objlen > REPL_BULK_INLINE_THRESHOLD) {
                /* Zero-copy path: flush header bytes accumulated so far,
                 * then feed the bulk payload straight from the object. */
                feedReplicationBuffer(frame, sdslen(frame));
                sdsclear(frame);
                feedReplicationBuffer(objectGetVal(o), objlen);
                frame = sdscatlen(frame, "\r\n", 2);
            } else {
                frame = sdscatlen(frame, objectGetVal(o), objlen);
                frame = sdscatlen(frame, "\r\n", 2);
            }
        }
    }
    feedReplicationBuffer(frame, sdslen(frame));
    sdsfree(frame);
}

static int clientIsRReplayPeerLink(const client *c) {
    return c && c->repl_data && (c->repl_data->replica_capa & REPLICA_CAPA_RREPLAY_PEER);
}

/* Return 1 if the reply of the command of c is the ACK of a frame on a peer link (RREPLAY). With reply blocking the ACK
 * waits until all writes of this node up to the end of the command are on disk (finalizeCommandReplyBlocking()), for an
 * applied frame and also for a stale frame, whose newer local value can still be lost. The sender removes a frame from
 * its queue at the ACK, and its progress claim moves past it. */
int replicationMMAckWaitsForDisk(const client *c) {
    return c->cmd && c->cmd->proc == rreplayCommand && clientIsRReplayPeerLink(c);
}

/* Return 1 if c is a multi-master peer link: its frames wait while this node loads its data (canParseCommand()). */
int replicationMMHoldsInput(client *c) {
    if (!server.active_replica || !server.multi_master || !clientIsRReplayPeerLink(c)) return 0;
    server.mm_held_links = 1;
    return 1;
}

/* At the end of a load: the peer links that kept frames in their query buffer during the load are processed again
 * (before the next sleep of the event loop, so after the steps that follow the load, such as the merge). */
void replicationMMQueueHeldLinks(void) {
    if (!server.mm_held_links) return;
    server.mm_held_links = 0;
    listIter li;
    listNode *ln;
    listRewind(server.clients, &li);
    while ((ln = listNext(&li)) != NULL) {
        client *c = listNodeValue(ln);
        if (clientIsRReplayPeerLink(c) && c->querybuf && sdslen(c->querybuf) > c->qb_pos && !c->flag.blocked) queueClientForReprocessing(c);
    }
}

/* Multi-master flow control (spec 007 D10). All nodes of a mesh apply all writes: a node that writes at full speed
 * makes more frames than a peer that also applies the frames of other nodes can apply. Without a limit the lag of the
 * peer grows until its link closes (client-output-buffer-limit, rreplay-pending-max-entries), and the full sync with
 * merge that follows makes more lag. A link to a peer lags when its lag is above the high mark: half of the smaller of
 * the replica output buffer limit (soft, else hard) and repl-backlog-size for the replication stream to a peer
 * replica, half of rreplay-pending-max-entries for the frames without ACK of a forward link. Then this node holds the
 * writes of its clients (they wait, as in a pause) and asks its peers to hold theirs (REPLCONF mm-hold on its forward
 * links, +MMHOLD on the forward links of its replicas). A node relays a request that extends its hold to its other
 * peers (at most MM_FLOW_HOPS links), so all writers of the mesh hold. Frames and the commands of peer links do not
 * wait. The hold ends when no link is above half of its high mark, and MM_FLOW_TTL_MS after the last request. A link
 * that does not get less lag in MM_FLOW_STALL_MS (a peer that stopped) does not hold the writes any more: its limits
 * apply as without flow control. */
#define MM_FLOW_CHECK_MS 10
#define MM_FLOW_TTL_MS 200
#define MM_FLOW_SEND_MS 50
#define MM_FLOW_HOPS 8
#define MM_FLOW_STALL_MS 2000

static long long mm_flow_timer_id = -1;

static long long mmFlowNow(void) {
    return (long long)(getMonotonicUs() / 1000);
}

/* Update the state of a link with its lag and its high mark (0: no limit). Return 1 if the link holds the writes, 2
 * if it stops to hold them now (no progress in MM_FLOW_STALL_MS), else 0. */
static int mmFlowSourceLags(mmFlowSource *f, size_t lag, size_t high, long long now) {
    if (high == 0 || lag <= high / 2) {
        f->state = 0;
        return 0;
    }
    if (f->state == 0) {
        if (lag < high) return 0;
        f->state = 1;
        f->min = lag;
        f->progress = now;
        return 1;
    }
    if (lag < f->min) {
        f->min = lag;
        f->progress = now;
    }
    if (f->state == 1 && now - f->progress > MM_FLOW_STALL_MS) {
        f->state = 2;
        server.mm_flow_stalls++;
        return 2;
    }
    return f->state == 1;
}

/* Note the result r of mmFlowSourceLags() for the link name. Return 1 if the link holds the writes. */
static int mmFlowNote(int r, int lag, const char *kind, const char *name, size_t value) {
    if (r == 2) serverLog(LL_WARNING, "MM flow control: the link to %s %s does not catch up (lag %zu). Client writes do not wait for it.", kind, name, value);
    if (r == 1 && !lag) snprintf(server.mm_flow_reason, sizeof(server.mm_flow_reason), "%s %s", kind, name);
    return r == 1;
}

/* Return 1 if the replica is a multi-master peer: its forward link to this node sent frames or a heartbeat. */
static int mmFlowReplicaIsPeer(client *r) {
    if (r->repl_data->replica_uuid == NULL) return 0;
    mmOriginProgress *p = mmOriginProgressLookup(r->repl_data->replica_uuid, 0);
    return p && p->direct;
}

/* The high mark of the replication stream to a peer replica, in bytes (0: no limit). */
static size_t mmFlowReplicaHigh(void) {
    clientBufferLimitsConfig *l = &server.client_obuf_limits[CLIENT_TYPE_REPLICA];
    unsigned long long limit = l->soft_limit_bytes ? l->soft_limit_bytes : l->hard_limit_bytes;
    if (server.repl_backlog_size > 0 && (limit == 0 || (unsigned long long)server.repl_backlog_size < limit))
        limit = (unsigned long long)server.repl_backlog_size;
    return (size_t)(limit / 2);
}

/* Return 1 if a link of this node to a peer lags (mmFlowSourceLags()). With refresh, also find again which replicas
 * are peers. */
static int mmFlowLocalLag(long long now, int refresh) {
    int lag = 0;
    char name[NET_HOST_PORT_STR_LEN];
    listIter li;
    listNode *ln;
    size_t rhigh = mmFlowReplicaHigh();
    listRewind(server.replicas, &li);
    while ((ln = listNext(&li)) != NULL) {
        client *r = listNodeValue(ln);
        if (r->repl_data == NULL) continue;
        if (refresh) r->repl_data->mm_flow.peer = mmFlowReplicaIsPeer(r);
        if (r->repl_data->repl_state != REPLICA_STATE_ONLINE || !r->repl_data->mm_flow.peer) {
            r->repl_data->mm_flow.state = 0;
            continue;
        }
        size_t value = getClientOutputBufferMemoryUsage(r);
        int res = mmFlowSourceLags(&r->repl_data->mm_flow, value, rhigh, now);
        if (res) lag |= mmFlowNote(res, lag, "replica", replicationGetReplicaName(r), value);
    }
    if (server.upstream_runtime == NULL) return lag;
    size_t fhigh = server.rreplay_pending_max_entries > 0 ? (size_t)(server.rreplay_pending_max_entries / 2) : 0;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *rt = listNodeValue(ln);
        if (!upstreamRuntimeLinkIsUp(rt) || rt->replay_pending_frames == NULL) {
            rt->mm_flow.state = 0;
            continue;
        }
        size_t value = listLength(rt->replay_pending_frames);
        int res = mmFlowSourceLags(&rt->mm_flow, value, fhigh, now);
        if (res) {
            snprintf(name, sizeof(name), "%s:%d", rt->host ? rt->host : "?", rt->port);
            lag |= mmFlowNote(res, lag, "upstream", name, value);
        }
    }
    return lag;
}

/* Ask the peers of this node to hold the writes of their clients for ttl ms: the forward links of this node
 * (REPLCONF mm-hold) and the forward links of the peers to this node (+MMHOLD). Not to the peer except (the origin ID
 * of the peer that sent the request, or NULL). */
static void mmFlowSend(long long ttl, int hops, const char *except) {
    char v[64];
    int vlen = snprintf(v, sizeof(v), "%lld:%d", ttl, hops);
    listIter li;
    listNode *ln;
    if (server.upstream_runtime) {
        listRewind(server.upstream_runtime, &li);
        while ((ln = listNext(&li)) != NULL) {
            valkeyUpstreamRuntime *rt = listNodeValue(ln);
            if (!upstreamRuntimeLinkIsUp(rt) || rt->mm_hold_unsupported) continue;
            if (except && rt->peer_origin_id && !strcasecmp(rt->peer_origin_id, except)) continue;
            const char *argv[] = {"REPLCONF", "mm-hold", v};
            size_t lens[] = {8, 7, (size_t)vlen};
            queueUpstreamForwardCommand(rt->link_client, 3, argv, lens);
        }
    }
    listRewind(server.clients, &li);
    while ((ln = listNext(&li)) != NULL) {
        client *c = listNodeValue(ln);
        if (!clientIsRReplayPeerLink(c) || c->flag.close_asap) continue;
        if (except && c->repl_data->replica_uuid && !strcasecmp(c->repl_data->replica_uuid, except)) continue;
        addReplyStatusFormat(c, "MMHOLD %s", v);
    }
}

static long long mmFlowTimer(struct aeEventLoop *el, long long id, void *data);

/* Start or end a hold of the client writes. At the end the waiting commands run. */
static void mmFlowUpdateHolding(long long now) {
    int holding = server.mm_flow_local || now < server.mm_flow_hold_until;
    if (holding == server.mm_flow_holding) return;
    server.mm_flow_holding = holding;
    if (holding) {
        server.mm_flow_holds++;
        server.mm_flow_hold_start = now;
        if (mm_flow_timer_id == -1) mm_flow_timer_id = aeCreateTimeEvent(server.el, MM_FLOW_CHECK_MS, mmFlowTimer, NULL, NULL);
    } else {
        server.mm_flow_hold_ms += (unsigned long long)(now - server.mm_flow_hold_start);
        unblockPostponedClients();
    }
}

/* A peer asks this node to hold the writes of its clients for ttl ms. A request that extends the hold by more than
 * half of the send interval goes on to the other peers, with one hop less. */
static void mmFlowReceive(long long ttl, long long hops, const char *from) {
    if (!server.active_replica || !server.multi_master || !server.mm_flow_control) return;
    server.mm_flow_received++;
    if (ttl <= 0) return;
    if (ttl > MM_FLOW_TTL_MS) ttl = MM_FLOW_TTL_MS;
    long long now = mmFlowNow();
    if (now + ttl <= server.mm_flow_hold_until + MM_FLOW_SEND_MS / 2) return;
    server.mm_flow_hold_until = now + ttl;
    mmFlowUpdateHolding(now);
    if (hops > 1) mmFlowSend(ttl, (int)(hops > MM_FLOW_HOPS ? MM_FLOW_HOPS - 1 : hops - 1), from);
}

/* The value of REPLCONF mm-hold or +MMHOLD: "<ttl ms>:<hops>". */
static int mmFlowParse(const char *p, size_t len, long long *ttl, long long *hops) {
    const char *colon = memchr(p, ':', len);
    if (colon == NULL || !string2ll(p, colon - p, ttl) || !string2ll(colon + 1, len - (colon + 1 - p), hops)) return C_ERR;
    return C_OK;
}

static long long mm_flow_last_send = 0;

/* Check the links of this node now, and ask the peers to hold while a link lags (at most every MM_FLOW_SEND_MS). */
static void mmFlowCheck(long long now, int refresh) {
    server.mm_flow_local = mmFlowLocalLag(now, refresh);
    if (server.mm_flow_local && now - mm_flow_last_send >= MM_FLOW_SEND_MS) {
        mmFlowSend(MM_FLOW_TTL_MS, MM_FLOW_HOPS, NULL);
        mm_flow_last_send = now;
    }
}

/* Check the links of this node (at most every MM_FLOW_CHECK_MS), and start or end the hold of the client writes. Called
 * before each sleep of the event loop and by a timer while a hold lasts. */
void replicationMMFlowCron(void) {
    static long long last_check = 0;
    long long now = mmFlowNow();
    if (!server.active_replica || !server.multi_master || !server.mm_flow_control) {
        server.mm_flow_local = 0;
        server.mm_flow_hold_until = 0;
        mmFlowUpdateHolding(now);
        return;
    }
    if (now - last_check >= MM_FLOW_CHECK_MS) {
        last_check = now;
        mmFlowCheck(now, 1);
    }
    mmFlowUpdateHolding(now);
}

static long long mmFlowTimer(struct aeEventLoop *el, long long id, void *data) {
    UNUSED(el);
    UNUSED(id);
    UNUSED(data);
    replicationMMFlowCron();
    if (server.mm_flow_holding) return MM_FLOW_CHECK_MS;
    mm_flow_timer_id = -1;
    return AE_NOMORE;
}

/* Return 1 if the command of a client waits for the end of a hold (blockPostponeClient()): a command that can write, of a
 * client of this node or of a slot import (they make frames for the peers). The links between multi-master nodes send
 * no such command (RREPLAY, REPLCONF, REPLICAOF and the stream of the primary are not writes), so the frames of the
 * peers never wait. Each write checks the links first, so a pipeline of writes cannot pass the high mark by much.
 * processCommand() checks it before the full replay queue of the primary (MMQUEUEFULL): a write waits while that link
 * catches up, and gets the error only when the link does not catch up (no progress in MM_FLOW_STALL_MS). */
int replicationMMFlowHolds(int is_may_replicate_command) {
    if (!is_may_replicate_command || !server.active_replica || !server.multi_master || !server.mm_flow_control) return 0;
    if (!server.mm_flow_holding) {
        long long now = mmFlowNow();
        mmFlowCheck(now, 0);
        mmFlowUpdateHolding(now);
        if (!server.mm_flow_holding) return 0;
    }
    server.mm_flow_postponed++;
    return 1;
}

/* Encode argv/argc as one RESP array frame for reuse across multiple targets. The buffer is allocated one time,
 * at the size of the full frame. */
static sds encodeRespCommandFromArgv(robj **argv, int argc) {
    if (argv == NULL || argc <= 0) return NULL;

    size_t total = 1 + sdigits10(argc) + 2;
    for (int j = 0; j < argc; j++) {
        size_t objlen = stringObjectLen(argv[j]);
        total += 1 + sdigits10((long long)objlen) + 2 + objlen + 2;
    }
    sds out = sdsMakeRoomFor(sdsempty(), total);
    char aux[LONG_STR_SIZE + 3];

    aux[0] = '*';
    int len = ll2string(aux + 1, sizeof(aux) - 1, argc);
    aux[len + 1] = '\r';
    aux[len + 2] = '\n';
    out = sdscatlen(out, aux, len + 3);

    for (int j = 0; j < argc; j++) {
        long objlen = stringObjectLen(argv[j]);

        aux[0] = '$';
        len = ll2string(aux + 1, sizeof(aux) - 1, objlen);
        aux[len + 1] = '\r';
        aux[len + 2] = '\n';
        out = sdscatlen(out, aux, len + 3);

        if (argv[j]->encoding == OBJ_ENCODING_INT) {
            char llstr[LONG_STR_SIZE];
            size_t llen = ll2string(llstr, sizeof(llstr), (long)objectGetVal(argv[j]));
            out = sdscatlen(out, llstr, llen);
        } else {
            out = sdscatlen(out, objectGetVal(argv[j]), sdslen(objectGetVal(argv[j])));
        }
        out = sdscatlen(out, "\r\n", 2);
    }

    return out;
}

static unsigned long long rreplayParseFrameReplayId(robj **argv, int argc) {
    if (argv == NULL || argc <= 3) return 0;
    long long replay_id_ll = 0;
    if (getLongLongFromObject(argv[3], &replay_id_ll) != C_OK || replay_id_ll <= 0) return 0;
    return (unsigned long long)replay_id_ll;
}

/* Send a frame to each upstream link except exclude, and queue it for ACK if queue_if_disconnected. Not in cluster
 * mode: there each node sends its own frames to each peer cluster, and does not relay (C4 of 008).
 * A relayed frame (relay_origin set) goes only to the upstreams on the link-state tree of its origin (mmLinkStateRelays()).
 * Without upstream runtimes (older state), send it only to the connected primary. Return the number of links that got it. */
static int fanoutRReplayFrameToUpstreams(const sds frame, unsigned long long replay_id, client *exclude, int queue_if_disconnected, sds relay_origin) {
    if (frame == NULL || server.cluster_enabled) return 0;

    int sent_count = 0;
    if (server.upstream_runtime && listLength(server.upstream_runtime) > 0) {
        listIter li;
        listNode *ln;
        listRewind(server.upstream_runtime, &li);
        while ((ln = listNext(&li)) != NULL) {
            valkeyUpstreamRuntime *runtime = listNodeValue(ln);
            if (runtime == NULL) continue;
            if ((exclude != NULL && runtime->link_client == exclude) || runtime->replay_fullsync_required) {
                if (relay_origin) mmCoverForwardNote(runtime, relay_origin, 0);
                continue;
            }
            if (relay_origin && !mmLinkStateRelays(relay_origin, runtime->peer_origin_id)) {
                server.rreplay_relay_tree_skipped++;
                mmCoverForwardNote(runtime, relay_origin, 0);
                continue;
            }

            rreplayPendingFrame *queued_entry = NULL;
            if (queue_if_disconnected && replay_id > 0) {
                queued_entry = upstreamRuntimeQueueReplayFrame(runtime, replay_id, frame);
            }
            int link_up = runtime->link_client && runtime->link_client->conn &&
                          connGetState(runtime->link_client->conn) == CONN_STATE_CONNECTED;
            if (relay_origin)
                mmCoverForwardNote(runtime, relay_origin,
                                   queued_entry != NULL || (link_up && (!queue_if_disconnected || !upstreamRuntimeSupportsReplayQueue(runtime))));

            if (runtime->link_client && runtime->link_client->conn &&
                connGetState(runtime->link_client->conn) == CONN_STATE_CONNECTED) {
                int sent = 0;
                if (queued_entry) {
                    upstreamRuntimeSendReplayFrameNow(runtime, queued_entry);
                    sent = 1;
                } else if (!queue_if_disconnected || !upstreamRuntimeSupportsReplayQueue(runtime)) {
                    upstreamRuntimeSendReplayFrameRawNow(runtime, frame, replay_id);
                    sent = 1;
                }
                if (sent) sent_count++;
            }
        }
        return sent_count;
    }

    if (server.primary && server.repl_state == REPL_STATE_CONNECTED && server.primary != exclude) {
        server.primary->flag.primary_force_reply = 1;
        addReplyProto(server.primary, frame, sdslen(frame));
        server.primary->flag.primary_force_reply = 0;
        sent_count++;
    }
    return sent_count;
}

static void forwardRawRReplayFrameToUpstreams(robj **argv, int argc, client *exclude) {
    sds frame = encodeRespCommandFromArgv(argv, argc);
    if (frame == NULL) return;

    unsigned long long replay_id = rreplayParseFrameReplayId(argv, argc);
    sds origin = argc > 1 && sdsEncodedObject(argv[1]) ? objectGetVal(argv[1]) : NULL;
    fanoutRReplayFrameToUpstreams(frame, replay_id, exclude, 1, origin);
    sdsfree(frame);
}

#define MM_PUBLISH_MAX_ORIGINS 1024

typedef struct mmPublishLast {
    unsigned long long boot;
    unsigned long long seq;
    time_t seen;
} mmPublishLast;

/* Remove the entry of the origin that sent no Pub/Sub message for the longest time. */
static void mmPublishEvictOldest(void) {
    dictIterator *di = dictGetIterator(server.mm_publish_seen);
    dictEntry *de, *oldest = NULL;
    while ((de = dictNext(di)) != NULL) {
        mmPublishLast *l = dictGetVal(de);
        if (oldest == NULL || l->seen < ((mmPublishLast *)dictGetVal(oldest))->seen) oldest = de;
    }
    sds key = oldest ? sdsdup(dictGetKey(oldest)) : NULL;
    dictReleaseIterator(di);
    if (key) dictDelete(server.mm_publish_seen, key);
    sdsfree(key);
}

/* Return 1 if the Pub/Sub message <seq> of the process <boot> of an origin is not newer than the last message of the
 * origin that this node published: a copy, or a message that came after a newer one (on a slower link). Else keep it
 * as the last message of the origin and return 0. Thus each node publishes the messages of an origin once and in the
 * order of the origin. A higher boot (a restart of the origin) starts again from its first message. */
static int mmPublishSeen(const char *origin, unsigned long long boot, unsigned long long seq) {
    sds key = sdsnew(origin);
    dictEntry *de = dictFind(server.mm_publish_seen, key);
    mmPublishLast *l;
    if (de == NULL) {
        if (dictSize(server.mm_publish_seen) >= MM_PUBLISH_MAX_ORIGINS) mmPublishEvictOldest();
        l = zcalloc(sizeof(*l));
        dictAdd(server.mm_publish_seen, key, l);
    } else {
        sdsfree(key);
        l = dictGetVal(de);
    }
    l->seen = server.unixtime;
    if (boot < l->boot || (boot == l->boot && seq <= l->seq)) return 1;
    l->boot = boot;
    l->seq = seq;
    return 0;
}

/* Send an MMPUBLISH message: to the replication stream of this node (to_stream), and to each upstream link except
 * exclude (to_upstreams). A relayed message goes only to the upstreams on the link-state tree of its origin, as a
 * relayed frame. The message is not queued and gets no ACK: a link that is down does not get it, as a Pub/Sub message
 * of a cluster node that is down. An upstream of an older version (mm_publish_unsupported) does not get it. */
static void mmPublishSend(robj **argv, int argc, client *exclude, int relay, int to_stream, int to_upstreams) {
    if (to_stream) replicationFeedReplicasMMLocal(-1, argv, argc);
    if (!to_upstreams || server.cluster_enabled || server.upstream_runtime == NULL) return;
    sds frame = NULL;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime == NULL || runtime->mm_publish_unsupported || !upstreamRuntimeLinkIsUp(runtime)) continue;
        if (exclude != NULL && runtime->link_client == exclude) continue;
        if (relay && !mmLinkStateRelays(objectGetVal(argv[1]), runtime->peer_origin_id)) continue;
        if (frame == NULL) frame = encodeRespCommandFromArgv(argv, argc);
        runtime->link_client->flag.primary_force_reply = 1;
        addReplyProto(runtime->link_client, frame, sdslen(frame));
        runtime->link_client->flag.primary_force_reply = 0;
    }
    sdsfree(frame);
}

/* A PUBLISH or SPUBLISH of a client of this node (argv: the command, the channel, the message). It goes to the mesh as
 * MMPUBLISH <origin> <boot> <seq> <channel> <message> [SHARDED]: each node of the mesh publishes it once to its
 * subscribers and its plain replicas. Not in cluster mode: there the cluster bus sends a message to all nodes. */
static void mmPublishOriginate(robj **argv, int argc, int sharded) {
    if (argc != 3 || server.cluster_enabled) return;
    robj *m[7];
    int n = 6;
    m[0] = createStringObject("MMPUBLISH", 9);
    m[1] = createStringObject(server.mm_origin_id, CONFIG_RUN_ID_SIZE);
    m[2] = createStringObjectFromLongLong((long long)server.rreplay_boot_seq);
    m[3] = createStringObjectFromLongLong((long long)++server.mm_publish_seq);
    m[4] = argv[1];
    m[5] = argv[2];
    incrRefCount(m[4]);
    incrRefCount(m[5]);
    if (sharded) m[n++] = createStringObject("SHARDED", 7);
    mmPublishSend(m, n, NULL, 0, 1, 1);
    server.mm_publish_sent++;
    for (int j = 0; j < n; j++) decrRefCount(m[j]);
}

/* MMPUBLISH <origin> <boot> <seq> <channel> <message> [SHARDED]: a Pub/Sub message of a client of a node of the mesh,
 * on the replication stream or on a peer link. A plain replica publishes it to its subscribers (its replicas get it
 * from the stream). A multi-master node publishes a message of another origin once (mmPublishSeen()), sends it to its
 * own replication stream (not as a proxy of the stream of its primary: a copy that came first on another link must
 * reach the plain replicas too), and to its upstreams if the mesh is not closed, as RREPLAY relays a frame.
 * There is no reply. */
void mmpublishCommand(client *c) {
    int from_primary = c->flag.primary;
    if (!from_primary && !c->flag.replica && !clientIsRReplayPeerLink(c)) {
        addReplyError(c, "MMPUBLISH is only accepted from replication or peer-forward links");
        return;
    }
    long long boot = 0, seq = 0;
    int sharded = c->argc == 7 && !strcasecmp(objectGetVal(c->argv[6]), "SHARDED");
    if ((c->argc != 6 && !sharded) || !isValidReplicationUUID(objectGetVal(c->argv[1])) ||
        getLongLongFromObject(c->argv[2], &boot) != C_OK || boot <= 0 || getLongLongFromObject(c->argv[3], &seq) != C_OK ||
        seq <= 0) {
        serverLog(LL_WARNING, "Invalid MMPUBLISH: bad arguments");
        if (from_primary) c->flag.skip_stream_proxy = 1;
        return;
    }
    if (!server.active_replica || !server.multi_master) {
        pubsubPublishMessageAndPropagateToCluster(c->argv[4], c->argv[5], sharded);
        server.mm_publish_received++;
        return;
    }
    const char *origin = objectGetVal(c->argv[1]);
    if (!strcasecmp(origin, server.mm_origin_id) || mmPublishSeen(origin, (unsigned long long)boot, (unsigned long long)seq)) {
        server.mm_publish_copies++;
        if (from_primary) c->flag.skip_stream_proxy = 1;
        return;
    }
    pubsubPublishMessageAndPropagateToCluster(c->argv[4], c->argv[5], sharded);
    server.mm_publish_received++;
    if (from_primary) c->flag.skip_stream_proxy = 1;
    if (server.multi_master_no_forward) return;
    mmPublishSend(c->argv, c->argc, c, 1, 1, !mmOriginProgressMeshIsClosed());
}

/* An upstream was removed: send the frames of other origins in its queue to all other upstreams. On the link-state tree
 * this node was maybe the only path of these frames to other nodes. A copy is dropped by the receiver. */
static void mmRelayPendingOfRemovedUpstream(valkeyUpstreamRuntime *runtime) {
    if (!server.active_replica || !server.multi_master || runtime->replay_pending_frames == NULL) return;
    unsigned long relayed = 0;
    listIter li;
    listNode *ln;
    listRewind(runtime->replay_pending_frames, &li);
    while ((ln = listNext(&li)) != NULL) {
        rreplayPendingFrame *f = listNodeValue(ln);
        const char *p = f->frame ? strstr(f->frame, "RREPLAY\r\n$40\r\n") : NULL;
        if (p == NULL) continue;
        p += 15;
        if ((size_t)(p - f->frame) + CONFIG_RUN_ID_SIZE > sdslen(f->frame) || !strncasecmp(p, server.mm_origin_id, CONFIG_RUN_ID_SIZE)) continue;
        relayed += fanoutRReplayFrameToUpstreams(f->frame, f->replay_id, NULL, 1, NULL) > 0;
    }
    if (relayed) serverLog(LL_NOTICE, "Upstream %s:%d removed: %lu queued frames of other origins sent to the other upstreams.",
                           runtime->host ? runtime->host : "?", runtime->port, relayed);
}

static struct {
    int active;
    int ops;
    unsigned long long replay_id;
    robj **argv;
    int argc;
    int cap;
} rreplay_batch;

static void rreplayBatchAppend(robj *o) {
    if (rreplay_batch.argc == rreplay_batch.cap) {
        rreplay_batch.cap = rreplay_batch.cap ? rreplay_batch.cap * 2 : 32;
        rreplay_batch.argv = zrealloc(rreplay_batch.argv, sizeof(robj *) * rreplay_batch.cap);
    }
    rreplay_batch.argv[rreplay_batch.argc++] = o;
}

/* The first two arguments of the frame of a local write, "RREPLAY" and the origin ID of this node, as objects that all
 * frames share (each frame takes a reference). The origin object is made again when the origin ID changes. */
static void rreplayFrameHead(robj **frame_argv) {
    static robj *name = NULL;
    static robj *origin = NULL;
    if (name == NULL) name = createStringObject("RREPLAY", 7);
    if (origin == NULL || strcmp(objectGetVal(origin), server.mm_origin_id) != 0) {
        if (origin) decrRefCount(origin);
        origin = createStringObject(server.mm_origin_id, strlen(server.mm_origin_id));
    }
    incrRefCount(name);
    incrRefCount(origin);
    frame_argv[0] = name;
    frame_argv[1] = origin;
}

/* ------------------------ Multi-master in cluster mode ----------------------- */

typedef struct mmPeerNode {
    sds host;
    int port;
    char id[CLUSTER_NAMELEN + 1];
    valkeyUpstreamRuntime *runtime;
} mmPeerNode;

/* A peer cluster (multi-master-peers, 008): its slot map from CLUSTER SLOTS, and the frames of this node that wait for
 * a new map (after -MMMOVED, or for a slot without a known owner). */
typedef struct mmPeerCluster {
    sds seed_host;
    int seed_port;
    int nodes_count;
    mmPeerNode *nodes;
    int16_t *owner;
    connection *conn;
    sds rbuf;
    int auth_sent;
    int source;
    time_t map_time;
    time_t conn_time;
    time_t last_attempt;
    int refresh;
    int repair;
    list *moved;
    sds error;
} mmPeerCluster;

#define MM_CLUSTER_MAP_TIMEOUT 5
#define MM_CLUSTER_MAP_MAX_REPLY (16 * 1024 * 1024)

#define MM_SLOT_NONE -1

static int mm_cluster_peers_dirty = 1;
static unsigned long long mm_cluster_moved_lost = 0;

static int mmClusterActive(void) {
    return server.cluster_enabled && server.active_replica && server.multi_master;
}

/* Frames of this node for a peer cluster were lost (pc NULL: for an unknown peer cluster). When the peer cluster has a
 * map and no waiting frames, each owner of a slot of this node merges from this node (mmClusterSyncTargets()). */
static void mmClusterNoteLost(mmPeerCluster *pc, unsigned long count) {
    mm_cluster_moved_lost += count;
    if (pc) {
        pc->repair = 1;
        return;
    }
    listIter li;
    listNode *ln;
    listRewind(server.mm_peer_clusters, &li);
    while ((ln = listNext(&li)) != NULL) ((mmPeerCluster *)listNodeValue(ln))->repair = 1;
}

static uint64_t mm_cluster_claim = 0;
static unsigned long long mm_cluster_unlinks_sent = 0;
static unsigned long long mm_cluster_unlinks_received = 0;

/* Lower the claim to the clock of a frame of this node that did not arrive yet. A clock of 0 (not known) holds the claim. */
static void mmClusterClaimFrames(list *frames, uint64_t *min, int *hold) {
    if (frames == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(frames, &li);
    while ((ln = listNext(&li)) != NULL) {
        rreplayPendingFrame *entry = listNodeValue(ln);
        if (entry->clock == 0)
            *hold = 1;
        else if (entry->clock < *min)
            *min = entry->clock;
    }
}

/* Cluster mode: the clock of REPLCONF mm-clock (mmClusterHeartbeatClock()). A frame of this node waits for its ACK on
 * a link, or for a map in pc->moved, and -MMMOVED can send it to any other peer node later. So the clock is lower than
 * the clock of each such frame on all links, and not the clock of the next write. The claim does not move (it stays at
 * the last value) while frames of this node are lost and the repair is not complete (queue cap, a lost queue after a
 * restart, a sync request for lost frames): the peer nodes did not get the writes of these frames yet. The claim never
 * goes back. mmClusterClaimHold() returns 1 if the claim must not move, and gives the lowest clock of a waiting frame
 * in *minp (UINT64_MAX if there is none). */
static int mmClusterClaimHold(uint64_t *minp) {
    uint64_t min = UINT64_MAX;
    int hold = server.mm_restart_repair != 0;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime->replay_fullsync_required || runtime->replay_dropped_inflight > 0 || runtime->repair_pending) hold = 1;
        mmClusterClaimFrames(runtime->replay_pending_frames, &min, &hold);
    }
    if (server.mm_peer_clusters) {
        listRewind(server.mm_peer_clusters, &li);
        while ((ln = listNext(&li)) != NULL) {
            mmPeerCluster *pc = listNodeValue(ln);
            if (pc->repair) hold = 1;
            mmClusterClaimFrames(pc->moved, &min, &hold);
        }
    }
    if (minp) *minp = min;
    return hold;
}

static uint64_t mmClusterHeartbeatClock(void) {
    uint64_t min;
    if (mmClusterClaimHold(&min)) return mm_cluster_claim;
    uint64_t claim = min == UINT64_MAX ? mvccNextLocalClock() : min - 1;
    if (claim > mm_cluster_claim) mm_cluster_claim = claim;
    return mm_cluster_claim;
}

/* Cluster mode: return 1 if no frame of this node waits on a link or for a map. Only such a frame can still go to a
 * peer node (-MMMOVED sends it to the new owner of its slot). A lost frame goes to no node: its writes go to the owners
 * of the slots of this node with a merge. Then a link to a node that owns no slot of this node can go with mm-unlink. */
static int mmClusterNoFramesInFlight(void) {
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime->replay_pending_frames && listLength(runtime->replay_pending_frames) > 0) return 0;
    }
    if (server.mm_peer_clusters) {
        listRewind(server.mm_peer_clusters, &li);
        while ((ln = listNext(&li)) != NULL)
            if (listLength(((mmPeerCluster *)listNodeValue(ln))->moved) > 0) return 0;
    }
    return 1;
}

/* REPLCONF mm-unlink <claim> from an origin that removes its link to this node: the origin owns no slot of this node,
 * and no frame of the origin is in flight. Each later frame of the origin has a newer clock, so the progress of the
 * origin no longer limits the GC by progress on this node. Remove it. */
static void mmClusterUnlinkReceive(sds origin, unsigned long long claim) {
    mm_cluster_unlinks_received++;
    mmOriginProgress *p = mmOriginProgressLookup(origin, 0);
    if (p == NULL) return;
    serverLog(LL_NOTICE, "Origin %s removed its link to this node (clock %llu): its progress is removed.", origin, claim);
    mmCoverForget(p);
    dictDelete(server.mm_origin_progress, origin);
}

/* ---- Synced origins and repair after a restart or a promotion (008 C7) ---- */

static dictType mmClusterSyncedDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsCaseHash,
    .keyCompare = dictSdsKeyCaseCompare,
    .entryDestructor = dictEntryDestructorSdsKey,
};

/* The origins of the peer nodes that this node merged a full RDB from, since this node is a primary. This node merges
 * from each link to a peer origin that is not in the set (first contact). */
static dict *mm_cluster_synced = NULL;
static sds mm_cluster_synced_loaded = NULL;
static int mm_cluster_started = 0;

static int mmClusterSyncedHas(const char *origin) {
    if (mm_cluster_synced == NULL) return 0;
    sds key = sdsnew(origin);
    int found = dictFind(mm_cluster_synced, key) != NULL;
    sdsfree(key);
    return found;
}

static void mmClusterSyncedAdd(const char *origin) {
    if (origin == NULL || mmClusterSyncedHas(origin)) return;
    if (mm_cluster_synced == NULL) mm_cluster_synced = dictCreate(&mmClusterSyncedDictType);
    dictAdd(mm_cluster_synced, sdsnew(origin), NULL);
}

static void mmClusterSyncedRemove(const char *origin) {
    if (mm_cluster_synced == NULL || origin == NULL) return;
    sds key = sdsnew(origin);
    dictDelete(mm_cluster_synced, key);
    sdsfree(key);
}

static void mmClusterSyncedClear(void) {
    if (mm_cluster_synced) dictEmpty(mm_cluster_synced, NULL);
}

/* Cluster mode: the peer node of a link sent its origin ID (+MMORIGIN). The frames of an origin come only on its own
 * links (no relay), so:
 * - If the link had another origin ID (the peer node restarted without its RDB, or took a new ID after a conflict), no
 *   frame of the old ID can arrive later than the frames that wait on the peer node, and the claim of the peer node
 *   (mmClusterHeartbeatClock()) is lower than the clock of each waiting frame. Remove the progress and the synced mark
 *   of the old ID, so that the GC by progress does not wait for it until mvcc-tombstone-max-age.
 * - The progress of the origin exists from now on (direct, clock 0): the GC by progress waits for its heartbeat and its
 *   first contact merge (mmOriginProgressLocalClosed()), also for a frame that comes before the first heartbeat. */
static void mmClusterPeerOrigin(valkeyUpstreamRuntime *runtime, sds origin) {
    sds prev = runtime->peer_origin_id ? runtime->peer_origin_id : runtime->mm_prev_origin_id;
    if (server.cluster_enabled && server.active_replica && server.multi_master && prev && strcasecmp(prev, origin)) {
        mmOriginProgress *old = mmOriginProgressLookup(prev, 0);
        if (old) {
            mmCoverForget(old);
            dictDelete(server.mm_origin_progress, prev);
        }
        mmClusterSyncedRemove(prev);
        mmSlotAppliedForget(prev);
        serverLog(LL_NOTICE, "Peer node %s:%d has a new origin ID %s (before: %s): the progress of the old origin is removed.",
                  runtime->host, runtime->port, origin, prev);
    }
    sdsfree(runtime->mm_prev_origin_id);
    runtime->mm_prev_origin_id = NULL;
    if (!server.cluster_enabled || !server.active_replica || !server.multi_master) return;
    if (!strcasecmp(origin, server.mm_origin_id)) return;
    mmOriginProgress *p = mmOriginProgressLookup(origin, 1);
    p->direct = 1;
    p->updated = server.unixtime;
}

/* The mm-cluster-synced AUX value, or NULL if the set is empty. */
sds replicationMMClusterSyncedAux(void) {
    if (!server.cluster_enabled || mm_cluster_synced == NULL || dictSize(mm_cluster_synced) == 0) return NULL;
    sds aux = sdsempty();
    dictIterator di;
    dictInitIterator(&di, mm_cluster_synced);
    dictEntry *de;
    while ((de = dictNext(&di)) != NULL) {
        if (sdslen(aux)) aux = sdscatlen(aux, ",", 1);
        aux = sdscatsds(aux, dictGetKey(de));
    }
    return aux;
}

/* Keep the synced origins of the RDB loaded at startup. mmClusterStartupRepair() uses them only if the RDB is the last
 * save before a shutdown. */
void replicationMMClusterApplyRdb(const rdbSaveInfo *rsi) {
    sdsfree(mm_cluster_synced_loaded);
    mm_cluster_synced_loaded = NULL;
    if (server.cluster_enabled && rsi && rsi->mm_cluster_synced_aux) mm_cluster_synced_loaded = sdsdup(rsi->mm_cluster_synced_aux);
}

/* At startup, after the data is loaded. If the data is the last save before a shutdown, the synced origins of the RDB
 * stay. If not (a crash, an AOF load, no RDB), frames in the queues of the last process can be lost:
 * - the set is empty, so this node merges from each peer node
 * - each peer node merges from this node (mm_restart_repair, mmClusterRepairStep()) */
static void mmClusterStartupRepair(void) {
    mm_cluster_started = 1;
    sds loaded = mm_cluster_synced_loaded;
    mm_cluster_synced_loaded = NULL;
    mmClusterSyncedClear();
    if (server.multi_master_config && server.active_replica && server.mm_loaded_shutdown_save) {
        int count = 0;
        sds *parts = loaded ? sdssplitlen(loaded, sdslen(loaded), ",", 1, &count) : NULL;
        for (int i = 0; i < count; i++)
            if (isValidReplicationUUID(parts[i])) mmClusterSyncedAdd(parts[i]);
        if (parts) sdsfreesplitres(parts, count);
    } else if (server.multi_master_config && server.active_replica) {
        server.mm_restart_repair = 1;
        serverLog(LL_WARNING, "Multi-master: the data was not loaded from the last save before a shutdown, so queued frames can be lost. "
                              "Repair: a merge from each peer node, and each peer node merges from this node.");
    }
    sdsfree(loaded);
}

/* The repair after a restart or a promotion:
 * - 1: when each peer cluster has a map, ask each link to merge from this node (repair_pending)
 * - 2: wait until each link confirmed a merge, and the repair queue of this node is empty */
static void mmClusterRepairStep(void) {
    if (server.mm_restart_repair == 1) {
        listIter li;
        listNode *ln;
        listRewind(server.mm_peer_clusters, &li);
        while ((ln = listNext(&li)) != NULL)
            if (((mmPeerCluster *)listNodeValue(ln))->owner == NULL) return;
        listRewind(server.upstream_runtime, &li);
        while ((ln = listNext(&li)) != NULL) {
            valkeyUpstreamRuntime *runtime = listNodeValue(ln);
            if (runtime->mm_cluster == NULL) continue;
            runtime->repair_requested_at = server.unixtime;
            runtime->repair_pending = 1;
            if (upstreamRuntimeLinkIsUp(runtime)) upstreamRuntimeRequestPeerFullResync(runtime);
        }
        server.mm_restart_repair = 2;
        serverLog(LL_NOTICE, "Multi-master repair: each peer node merges from this node.");
        return;
    }
    if (server.mm_restart_repair != 2) return;
    if (mm_repair_queue && listLength(mm_repair_queue) > 0) return;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL)
        if (((valkeyUpstreamRuntime *)listNodeValue(ln))->repair_pending) return;
    server.mm_restart_repair = 0;
    serverLog(LL_NOTICE, "Multi-master repair completed: this node merged from each peer node, and each peer node merged from this node.");
}

/* First contact: merge from each link to a peer origin that is not in the synced set. */
static void mmClusterFirstContact(void) {
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime->mm_cluster == NULL || runtime->peer_origin_id == NULL || !upstreamRuntimeLinkIsUp(runtime) ||
            mmClusterSyncedHas(runtime->peer_origin_id))
            continue;
        int queued = 0;
        listIter qi;
        listNode *qn;
        if (mm_repair_queue) {
            listRewind(mm_repair_queue, &qi);
            while (!queued && (qn = listNext(&qi)) != NULL) {
                mmRepairRequest *r = listNodeValue(qn);
                queued = r->port == runtime->port && !strcasecmp(r->host, runtime->host);
            }
        }
        if (queued) continue;
        mmRepairQueueAdd(runtime->host, runtime->port, runtime->peer_origin_id, 0);
        serverLog(LL_NOTICE, "Peer node %s:%d (origin %s) is a new peer of this primary: a merge from it is queued.", runtime->host,
                  runtime->port, runtime->peer_origin_id);
    }
}

/* Return 1 if the command of the client, or a command in its transaction for EXEC, applies multi-master changes that
 * go to the replicas of this node: RREPLAY and MVCCSTATE. These commands have no WRITE flag. processCommand() uses this
 * to postpone them during a pause of the client writes (a manual failover, a shutdown that waits for the replicas,
 * CLIENT PAUSE WRITE), the same as a write: the dataset of a paused node must not change.
 * It also postpones them while a script or a module command is busy and yields: a frame must not change the data in
 * the middle of a script. replicationMMBusyEnded() continues them. */
int replicationMMCommandPausesWithWrites(client *c) {
    if (!server.active_replica || c->cmd == NULL) return 0;
    if (c->cmd->proc == rreplayCommand || c->cmd->proc == mvccstateCommand) return 1;
    if (c->mstate == NULL || c->cmd->proc != execCommand) return 0;
    for (int j = 0; j < c->mstate->count; j++) {
        struct serverCommand *cmd = c->mstate->commands[j].cmd;
        if (cmd->proc == rreplayCommand || cmd->proc == mvccstateCommand) return 1;
    }
    return 0;
}

/* At the end of a busy script: continue the multi-master commands that waited (replicationMMCommandPausesWithWrites()).
 * The end of a busy module command does it in modulePostExecutionUnitOperations(). */
void replicationMMBusyEnded(void) {
    if (server.active_replica && server.multi_master) unblockPostponedClients();
}

/* Multi-master in cluster mode refuses the legacy slot migration (CLUSTER SETSLOT <slot> MIGRATING|IMPORTING). It is
 * not atomic: the peer clusters send the frames of a slot to the source while its keys are on the target, and the
 * tombstones of the slot have no point to move. The atomic slot migration (CLUSTER MIGRATESLOTS) moves the MVCC state
 * (008 C9). Return 1 if the command was refused. */
int replicationMMRefuseSetSlot(client *c) {
    if (!server.active_replica || !server.multi_master || c->flag.primary || c->argc < 5) return 0;
    const char *op = objectGetVal(c->argv[3]);
    if (strcasecmp(op, "migrating") && strcasecmp(op, "importing")) return 0;
    addReplyError(c, "Multi-master: legacy slot migration is not supported. Use CLUSTER MIGRATESLOTS (atomic slot "
                     "migration, valkey-cli --cluster-use-atomic-slot-migration).");
    return 1;
}

static int mmClusterOwnsSlot(int slot) {
    clusterNode *me = getMyClusterNode();
    return me != NULL && getNodeBySlot(slot) == me;
}

/* The slots of this node, as a bitmap of CLUSTER_SLOTS bits. Return the number of slots. */
static int mmClusterOwnSlots(unsigned char *bits) {
    memset(bits, 0, CLUSTER_SLOTS / 8);
    int count = 0;
    for (int slot = 0; slot < CLUSTER_SLOTS; slot++) {
        if (!mmClusterOwnsSlot(slot)) continue;
        bits[slot / 8] |= 1 << (slot % 8);
        count++;
    }
    return count;
}

/* Cluster mode: for each origin, the highest replay id of a frame with a write in each slot that this node processed
 * (applied or stale), also for the frames of this node (008 C12). Few origins: a small array with linear search. */
typedef struct mmSlotApplied {
    char origin[CONFIG_RUN_ID_SIZE + 1];
    uint64_t *ids;
} mmSlotApplied;

static mmSlotApplied *mm_slot_applied = NULL;
static int mm_slot_applied_count = 0;

static uint64_t *mmSlotAppliedIds(const char *origin, int create) {
    for (int i = 0; i < mm_slot_applied_count; i++)
        if (!strncasecmp(mm_slot_applied[i].origin, origin, CONFIG_RUN_ID_SIZE)) return mm_slot_applied[i].ids;
    if (!create) return NULL;
    mm_slot_applied = zrealloc(mm_slot_applied, sizeof(*mm_slot_applied) * (mm_slot_applied_count + 1));
    mmSlotApplied *e = &mm_slot_applied[mm_slot_applied_count++];
    memcpy(e->origin, origin, CONFIG_RUN_ID_SIZE);
    e->origin[CONFIG_RUN_ID_SIZE] = '\0';
    e->ids = zcalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
    return e->ids;
}

static void mmSlotAppliedNote(const char *origin, int slot, unsigned long long replay_id) {
    if (!mmClusterActive() || origin == NULL || slot < 0 || slot >= CLUSTER_SLOTS) return;
    uint64_t *ids = mmSlotAppliedIds(origin, 1);
    if (replay_id > ids[slot]) ids[slot] = replay_id;
}

/* Note one command of a frame: the slot of its keys, or each slot of a flush for the slots of its origin
 * (<FLUSHALL|FLUSHDB> MMSLOTS <ranges>). */
static void mmSlotAppliedNoteCommand(const char *origin, unsigned long long replay_id, robj **argv, int argc, int slot) {
    if (slot != MM_SLOT_NONE) {
        mmSlotAppliedNote(origin, slot, replay_id);
        return;
    }
    unsigned char bits[CLUSTER_SLOTS / 8];
    if (argc != 3 || !sdsEncodedObject(argv[1]) || strcasecmp(objectGetVal(argv[1]), "MMSLOTS") || !sdsEncodedObject(argv[2]) ||
        mmSlotRangesDecode(objectGetVal(argv[2]), sdslen(objectGetVal(argv[2])), bits) != C_OK)
        return;
    for (int i = 0; i < CLUSTER_SLOTS; i++)
        if (bits[i / 8] & (1 << (i % 8))) mmSlotAppliedNote(origin, i, replay_id);
}

static void mmSlotAppliedForget(const char *origin) {
    for (int i = 0; i < mm_slot_applied_count; i++) {
        if (strncasecmp(mm_slot_applied[i].origin, origin, CONFIG_RUN_ID_SIZE)) continue;
        zfree(mm_slot_applied[i].ids);
        mm_slot_applied[i] = mm_slot_applied[--mm_slot_applied_count];
        return;
    }
}

/* The mm-slot-applied AUX value: for each origin "<origin>:<first>[-<last>]=<id>;..." (slots with the same id in one
 * range, slots with id 0 left out), origins joined with ",". NULL if there is no value. */
sds replicationMMSlotAppliedAux(void) {
    if (!mmClusterActive() || mm_slot_applied_count == 0) return NULL;
    sds aux = sdsempty();
    for (int i = 0; i < mm_slot_applied_count; i++) {
        uint64_t *ids = mm_slot_applied[i].ids;
        int first = 1;
        for (int slot = 0; slot < CLUSTER_SLOTS;) {
            if (ids[slot] == 0) {
                slot++;
                continue;
            }
            int last = slot;
            while (last + 1 < CLUSTER_SLOTS && ids[last + 1] == ids[slot]) last++;
            if (first) aux = sdscatprintf(aux, "%s%s:", sdslen(aux) ? "," : "", mm_slot_applied[i].origin);
            aux = sdscatprintf(aux, "%s%d", first ? "" : ";", slot);
            if (last > slot) aux = sdscatprintf(aux, "-%d", last);
            aux = sdscatprintf(aux, "=%llu", (unsigned long long)ids[slot]);
            first = 0;
            slot = last + 1;
        }
    }
    if (sdslen(aux) == 0) {
        sdsfree(aux);
        return NULL;
    }
    return aux;
}

/* Merge the mm-slot-applied AUX value of a peer RDB: each slot of this node keeps the higher value, because the merged
 * data has the writes of the frames of the peer in these slots. Other slots stay. Each restart in cluster mode merges
 * from the peer nodes, so this also gives the values back after a restart. */
static void mmSlotAppliedMerge(const rdbSaveInfo *rsi) {
    if (!mmClusterActive() || rsi == NULL || rsi->mm_slot_applied_aux == NULL) return;
    unsigned char own[CLUSTER_SLOTS / 8];
    mmClusterOwnSlots(own);
    int norigins = 0;
    sds *origins = sdssplitlen(rsi->mm_slot_applied_aux, sdslen(rsi->mm_slot_applied_aux), ",", 1, &norigins);
    for (int i = 0; origins && i < norigins; i++) {
        sds o = origins[i];
        if (sdslen(o) < CONFIG_RUN_ID_SIZE + 2 || o[CONFIG_RUN_ID_SIZE] != ':') continue;
        sds origin = sdsnewlen(o, CONFIG_RUN_ID_SIZE);
        if (!isValidReplicationUUID(origin)) {
            sdsfree(origin);
            continue;
        }
        int nranges = 0;
        sds *ranges = sdssplitlen(o + CONFIG_RUN_ID_SIZE + 1, sdslen(o) - CONFIG_RUN_ID_SIZE - 1, ";", 1, &nranges);
        for (int j = 0; ranges && j < nranges; j++) {
            long first, last;
            unsigned long long id;
            char *end;
            errno = 0;
            first = strtol(ranges[j], &end, 10);
            last = first;
            if (*end == '-') last = strtol(end + 1, &end, 10);
            if (*end != '=' || errno != 0 || first < 0 || last < first || last >= CLUSTER_SLOTS) continue;
            id = strtoull(end + 1, &end, 10);
            if (*end != '\0' || errno != 0 || id == 0) continue;
            for (long slot = first; slot <= last; slot++)
                if (own[slot / 8] & (1 << (slot % 8))) mmSlotAppliedNote(origin, (int)slot, id);
        }
        sdsfreesplitres(ranges, nranges);
        sdsfree(origin);
    }
    sdsfreesplitres(origins, norigins);
}

/* Slot ranges of a bitmap: "<first>-<last>,...". */
static sds mmSlotRangesEncode(const unsigned char *bits) {
    sds s = sdsempty();
    for (int slot = 0; slot < CLUSTER_SLOTS; slot++) {
        if (!(bits[slot / 8] & (1 << (slot % 8)))) continue;
        int last = slot;
        while (last + 1 < CLUSTER_SLOTS && (bits[(last + 1) / 8] & (1 << ((last + 1) % 8)))) last++;
        s = sdscatfmt(s, "%s%i-%i", sdslen(s) ? "," : "", slot, last);
        slot = last;
    }
    return s;
}

static int mmSlotRangesDecode(const char *s, size_t len, unsigned char *bits) {
    memset(bits, 0, CLUSTER_SLOTS / 8);
    const char *p = s, *end = s + len;
    while (p < end) {
        const char *comma = memchr(p, ',', end - p);
        const char *stop = comma ? comma : end;
        const char *dash = memchr(p, '-', stop - p);
        long long first, last;
        if (dash == NULL || !string2ll(p, dash - p, &first) || !string2ll(dash + 1, stop - dash - 1, &last) || first < 0 ||
            last < first || last >= CLUSTER_SLOTS)
            return C_ERR;
        for (long long slot = first; slot <= last; slot++) bits[slot / 8] |= 1 << (slot % 8);
        p = comma ? comma + 1 : end;
    }
    return C_OK;
}

static int mmKeySlot(robj *key) {
    if (sdsEncodedObject(key)) return (int)keyHashSlot(objectGetVal(key), (int)sdslen(objectGetVal(key)));
    char buf[LONG_STR_SIZE];
    int len = ll2string(buf, sizeof(buf), (long)objectGetVal(key));
    return (int)keyHashSlot(buf, len);
}

/* Slot of the keys of one command, MM_SLOT_NONE if it has no keys (a flush). Cluster mode refuses a command with
 * keys in two slots, also in a script with allow-cross-slot-keys. If foreign is not NULL, it gets the first slot of a
 * key that this node does not own, or -1. */
static int mmCommandSlot(robj **argv, int argc, int *foreign) {
    if (foreign) *foreign = -1;
    struct serverCommand *cmd = lookupCommand(argv, argc);
    if (cmd == NULL || mvccIsFlushCommand(cmd)) return MM_SLOT_NONE;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    int slot = MM_SLOT_NONE;
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos <= 0 || pos >= argc) continue;
        int s = mmKeySlot(argv[pos]);
        if (foreign && *foreign < 0 && !mmClusterOwnsSlot(s)) *foreign = s;
        if (slot == MM_SLOT_NONE) slot = s;
    }
    getKeysFreeResult(&result);
    return slot;
}

/* The call() flags of a command that a replayed frame applies, and the slot of the client. Its writes go to the AOF,
 * not to the replicas (the frame goes there). While a slot is exporting (atomic slot migration) they also go to the
 * export jobs: alsoPropagate() makes PROPAGATE_REPL into PROPAGATE_SLOT_EXPORT, and the export needs the slot. */
static int mvccReplayCallFlags(client *c) {
    c->slot = -1;
    if (!server.cluster_enabled || !clusterIsAnySlotExporting()) return CMD_CALL_PROPAGATE_AOF;
    int slot = mmCommandSlot(c->argv, c->argc, NULL);
    c->slot = slot == MM_SLOT_NONE ? -1 : slot;
    return CMD_CALL_PROPAGATE_AOF | CMD_CALL_PROPAGATE_REPL;
}

typedef struct mmFrameOp {
    int head;
    int pos;
    int argc;
    int slot;
} mmFrameOp;

/* Split a frame into its commands: RREPLAY <origin> <dbid> <replay-id> <mvcc-ts> <command> [arg ...], or a batch
 * (replicationRReplayBatchEnd()). head is the index of the <dbid> <mvcc-ts> <argc> header of a batch command, else -1.
 * Return the number of commands (*opsp must be freed), or -1 for a frame that is not valid. */
static int mmFrameOps(robj **argv, int argc, mmFrameOp **opsp) {
    *opsp = NULL;
    if (argc < 5) return -1;
    long long ts = 0;
    int start = argc >= 6 && getLongLongFromObject(argv[4], &ts) == C_OK && ts > 0 ? 5 : 4;
    if (start == 5 && argc >= 7 && sdsEncodedObject(argv[5]) && !strcasecmp(objectGetVal(argv[5]), "MULTI")) {
        long long n = 0;
        if (getLongLongFromObject(argv[6], &n) != C_OK || n <= 0 || n > argc) return -1;
        mmFrameOp *ops = zmalloc(sizeof(*ops) * n);
        int pos = 7;
        for (long long i = 0; i < n; i++) {
            long long cargc = 0;
            if (pos + 3 > argc || getLongLongFromObject(argv[pos + 2], &cargc) != C_OK || cargc <= 0 || cargc > argc - pos - 3) {
                zfree(ops);
                return -1;
            }
            ops[i] = (mmFrameOp){pos, pos + 3, (int)cargc, mmCommandSlot(argv + pos + 3, (int)cargc, NULL)};
            pos += 3 + (int)cargc;
        }
        if (pos != argc) {
            zfree(ops);
            return -1;
        }
        *opsp = ops;
        return (int)n;
    }
    mmFrameOp *op = zmalloc(sizeof(*op));
    *op = (mmFrameOp){-1, start, argc - start, mmCommandSlot(argv + start, argc - start, NULL)};
    *opsp = op;
    return 1;
}

/* Note a frame of a peer origin that this node processed (the full RREPLAY argv). */
static void mmSlotAppliedNoteFrame(const char *origin, unsigned long long replay_id, robj **argv, int argc) {
    if (!mmClusterActive()) return;
    mmFrameOp *ops;
    int n = mmFrameOps(argv, argc, &ops);
    for (int i = 0; i < n; i++) mmSlotAppliedNoteCommand(origin, replay_id, argv + ops[i].pos, ops[i].argc, ops[i].slot);
    zfree(ops);
}

/* Decode a frame that this node encoded (an array of bulk strings). Return NULL if it is not valid. */
static robj **mmFrameDecode(sds frame, int *argcp) {
    const char *p = frame, *end = frame + sdslen(frame);
    long long n = 0;
    const char *eol = memchr(p, '\r', end - p);
    if (*p != '*' || eol == NULL || !string2ll(p + 1, eol - p - 1, &n) || n <= 0 || n > (long long)sdslen(frame)) return NULL;
    p = eol + 2;
    robj **argv = zmalloc(sizeof(robj *) * n);
    int argc = 0;
    while (argc < n) {
        long long len = 0;
        eol = p < end ? memchr(p, '\r', end - p) : NULL;
        if (eol == NULL || *p != '$' || !string2ll(p + 1, eol - p - 1, &len) || len < 0 || eol + 2 + len + 2 > end) break;
        argv[argc++] = createStringObject(eol + 2, len);
        p = eol + 2 + len + 2;
    }
    if (argc != n || p != end) {
        for (int i = 0; i < argc; i++) decrRefCount(argv[i]);
        zfree(argv);
        return NULL;
    }
    *argcp = argc;
    return argv;
}

static void mmFrameFreeArgv(robj **argv, int argc) {
    for (int i = 0; i < argc; i++) decrRefCount(argv[i]);
    zfree(argv);
}

/* Encode the selected commands of a frame as a frame with the same origin and replay id: one command as a normal frame
 * with its own dbid and clock, more than one as a batch. */
static sds mmFrameEncodeOps(robj **argv, mmFrameOp *ops, int n, const int *sel) {
    int count = 0, total = 5, first = -1;
    for (int i = 0; i < n; i++) {
        if (!sel[i]) continue;
        if (first < 0) first = i;
        count++;
        total += ops[i].argc + (ops[i].head >= 0 ? 3 : 0);
    }
    if (count == 0) return NULL;
    int multi = count > 1;
    robj **out = zmalloc(sizeof(robj *) * (total + 2));
    robj *multi_obj = NULL, *count_obj = NULL;
    int j = 0;
    out[j++] = argv[0];
    out[j++] = argv[1];
    out[j++] = ops[first].head >= 0 ? argv[ops[first].head] : argv[2];
    out[j++] = argv[3];
    out[j++] = ops[first].head >= 0 ? argv[ops[first].head + 1] : argv[4];
    if (multi) {
        multi_obj = createStringObject("MULTI", 5);
        count_obj = createStringObjectFromLongLong(count);
        out[j++] = multi_obj;
        out[j++] = count_obj;
    }
    for (int i = 0; i < n; i++) {
        if (!sel[i]) continue;
        if (multi) {
            out[j++] = argv[ops[i].head];
            out[j++] = argv[ops[i].head + 1];
            out[j++] = argv[ops[i].head + 2];
        }
        for (int k = 0; k < ops[i].argc; k++) out[j++] = argv[ops[i].pos + k];
    }
    sds frame = encodeRespCommandFromArgv(out, j);
    if (multi_obj) decrRefCount(multi_obj);
    if (count_obj) decrRefCount(count_obj);
    zfree(out);
    return frame;
}

static void mmClusterForgetRuntime(valkeyUpstreamRuntime *runtime) {
    if (server.mm_peer_clusters == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(server.mm_peer_clusters, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmPeerCluster *pc = listNodeValue(ln);
        for (int i = 0; i < pc->nodes_count; i++)
            if (pc->nodes[i].runtime == runtime) pc->nodes[i].runtime = NULL;
    }
}

/* The address of the primary of a slot in the peer cluster with this seed (an entry of multi-master-peers). */
int replicationMMPeerClusterSlotNode(const char *seed_host, int seed_port, int slot, const char **host, int *port) {
    if (server.mm_peer_clusters == NULL || slot < 0 || slot >= CLUSTER_SLOTS) return C_ERR;
    listIter li;
    listNode *ln;
    listRewind(server.mm_peer_clusters, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmPeerCluster *pc = listNodeValue(ln);
        if (pc->seed_port != seed_port || strcasecmp(pc->seed_host, seed_host)) continue;
        if (pc->owner == NULL || pc->owner[slot] < 0) return C_ERR;
        *host = pc->nodes[pc->owner[slot]].host;
        *port = pc->nodes[pc->owner[slot]].port;
        return C_OK;
    }
    return C_ERR;
}

/* The link to the node of a peer cluster that owns a slot. NULL if the owner is not known. */
static valkeyUpstreamRuntime *mmPeerClusterOwner(mmPeerCluster *pc, int slot) {
    if (pc->owner == NULL || slot < 0 || slot >= CLUSTER_SLOTS || pc->owner[slot] < 0) return NULL;
    mmPeerNode *node = &pc->nodes[pc->owner[slot]];
    if (node->runtime == NULL) {
        node->runtime = ensureUpstreamRuntimeEntry(node->host, node->port);
        if (node->runtime) node->runtime->mm_cluster = pc;
    }
    return node->runtime;
}

/* The values of the convergence check of a link to a peer node (008 C12), from the view of this node:
 * - S: the slots that this node owns and that the peer node owns in its cluster
 * - digest: the XOR of the clock digests of the slots of S
 * - progress: a hash of S and, for each origin that owns a slot of S in a cluster (this node, the peer node, the owners in
 *   the other peer clusters), the highest replay id of its frames with a write in S that this node processed
 * Return 0 if S is empty or not known: no map, or an owner without a known origin ID. Also 0 while an origin has a
 * frame for the cluster of this node that waits for a map (REPLCONF mm-waiting) and that is older than its highest
 * replay id in S: this node has a newer frame of the origin without that frame. */
static int mmClusterLinkCheck(valkeyUpstreamRuntime *runtime, const unsigned char *own, uint64_t *progressp, uint64_t *digestp) {
    mmPeerCluster *pc = runtime->mm_cluster;
    if (pc == NULL || pc->owner == NULL || runtime->peer_origin_id == NULL || !isValidReplicationUUID(runtime->peer_origin_id))
        return 0;
    int idx = -1;
    for (int i = 0; i < pc->nodes_count && idx < 0; i++)
        if (pc->nodes[i].runtime == runtime) idx = i;
    if (idx < 0) return 0;
    int nclusters = (int)listLength(server.mm_peer_clusters);
    mmPeerCluster **others = zmalloc(sizeof(*others) * (nclusters + 1));
    unsigned char **seen = zmalloc(sizeof(*seen) * (nclusters + 1));
    int nothers = 0, ok = 1;
    listIter li;
    listNode *ln;
    listRewind(server.mm_peer_clusters, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmPeerCluster *other = listNodeValue(ln);
        if (other == pc) continue;
        if (other->owner == NULL) ok = 0;
        others[nothers] = other;
        seen[nothers++] = zcalloc(other->nodes_count > 0 ? other->nodes_count : 1);
    }
    unsigned char sbits[CLUSTER_SLOTS / 8];
    memset(sbits, 0, sizeof(sbits));
    uint64_t digest = 0;
    int count = 0;
    for (int slot = 0; ok && slot < CLUSTER_SLOTS; slot++) {
        if (!(own[slot / 8] & (1 << (slot % 8))) || pc->owner[slot] != idx) continue;
        sbits[slot / 8] |= 1 << (slot % 8);
        count++;
        if (mm_slot_digest) digest ^= mm_slot_digest[slot];
        digest ^= mmContentSlotDigest(slot);
        for (int j = 0; j < nothers; j++) {
            int o = others[j]->owner[slot];
            if (o >= 0) seen[j][o] = 1;
        }
    }
    const char **origins = NULL;
    int norigins = 0;
    if (ok && count > 0) {
        int max_origins = 2;
        for (int j = 0; j < nothers; j++) max_origins += others[j]->nodes_count;
        origins = zmalloc(sizeof(*origins) * max_origins);
        origins[norigins++] = server.mm_origin_id;
        origins[norigins++] = runtime->peer_origin_id;
        for (int j = 0; ok && j < nothers; j++) {
            for (int i = 0; ok && i < others[j]->nodes_count; i++) {
                if (!seen[j][i]) continue;
                valkeyUpstreamRuntime *r = others[j]->nodes[i].runtime;
                if (r == NULL || r->peer_origin_id == NULL || !isValidReplicationUUID(r->peer_origin_id)) {
                    ok = 0;
                    break;
                }
                int dup = 0;
                for (int k = 0; k < norigins && !dup; k++) dup = !strcasecmp(origins[k], r->peer_origin_id);
                if (!dup) origins[norigins++] = r->peer_origin_id;
            }
        }
    }
    for (int j = 0; j < nothers; j++) zfree(seen[j]);
    zfree(seen);
    zfree(others);
    if (!ok || count == 0) {
        zfree(origins);
        return 0;
    }
    uint64_t progress = siphash(sbits, sizeof(sbits), mm_digest_seed);
    for (int k = 0; k < norigins; k++) {
        uint64_t *ids = mmSlotAppliedIds(origins[k], 0);
        uint64_t max = 0;
        for (int slot = 0; ids && slot < CLUSTER_SLOTS; slot++)
            if ((sbits[slot / 8] & (1 << (slot % 8))) && ids[slot] > max) max = ids[slot];
        mmOriginProgress *p = k > 0 ? mmOriginProgressLookup((sds)origins[k], 0) : NULL;
        if (p && p->peer_waiting != 0 && p->peer_waiting < max) {
            zfree(origins);
            return 0;
        }
        progress ^= mmAppliedEntryHash(origins[k], (unsigned long long)max);
    }
    zfree(origins);
    *progressp = progress;
    *digestp = digest;
    return 1;
}

/* Cluster mode: the GC progress cutoff of each slot (008 C12). For a slot of this node it is the lowest GC progress
 * clock of the owners of the slot in all clusters: this node, and the clocks that the owners in the peer clusters send
 * in mm-digest. 0 if an owner is not known or did not send its clock. For another slot it is the clock of this node.
 * The owners then remove the same key clocks, and their digests for the common slots stay equal. */
static uint64_t *mmClusterSlotGcCutoffs(void) {
    static uint64_t *cutoffs = NULL;
    if (cutoffs == NULL) cutoffs = zmalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
    unsigned char own[CLUSTER_SLOTS / 8];
    mmClusterOwnSlots(own);
    for (int slot = 0; slot < CLUSTER_SLOTS; slot++) cutoffs[slot] = server.mvcc_gc_progress_clock;
    listIter li;
    listNode *ln;
    listRewind(server.mm_peer_clusters, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmPeerCluster *pc = listNodeValue(ln);
        uint64_t *node_clock = zmalloc(sizeof(uint64_t) * (pc->nodes_count > 0 ? pc->nodes_count : 1));
        for (int i = 0; i < pc->nodes_count; i++) {
            valkeyUpstreamRuntime *r = pc->nodes[i].runtime;
            mmOriginProgress *p = r && r->peer_origin_id ? mmOriginProgressLookup(r->peer_origin_id, 0) : NULL;
            node_clock[i] = p && p->peer_gc_known ? p->peer_gc_clock : 0;
        }
        for (int slot = 0; slot < CLUSTER_SLOTS; slot++) {
            if (!(own[slot / 8] & (1 << (slot % 8)))) continue;
            uint64_t c = 0;
            if (pc->owner != NULL) c = pc->owner[slot] < 0 ? cutoffs[slot] : node_clock[pc->owner[slot]];
            if (c < cutoffs[slot]) cutoffs[slot] = c;
        }
        zfree(node_clock);
    }
    return cutoffs;
}

static void mmClusterQueueFrame(valkeyUpstreamRuntime *runtime, sds frame, unsigned long long replay_id, int moved) {
    rreplayPendingFrame *entry = upstreamRuntimeQueueReplayFrame(runtime, replay_id, frame);
    if (entry == NULL) return;
    entry->moved = moved;
    if (upstreamRuntimeLinkIsUp(runtime)) upstreamRuntimeSendReplayFrameNow(runtime, entry);
}

/* The lowest replay id of the frames of this node that wait for a map of a peer cluster (pc->moved), 0 if none. */
static unsigned long long mmClusterWaitingMin(mmPeerCluster *pc) {
    unsigned long long min = 0;
    listIter li;
    listNode *ln;
    listRewind(pc->moved, &li);
    while ((ln = listNext(&li)) != NULL) {
        rreplayPendingFrame *entry = listNodeValue(ln);
        if (min == 0 || entry->replay_id < min) min = entry->replay_id;
    }
    return min;
}

static int mm_cluster_waiting_dirty = 0;

/* Send REPLCONF mm-waiting <replay-id> (mmClusterWaitingMin() of its cluster) on each link to a peer node when the
 * value changes, and once on each new link. The peer node can have a newer frame of this node without these frames, so
 * its convergence check waits (mmClusterLinkCheck()). Without force only after a frame starts to wait, so the peer node
 * knows it before the next frames of this node. A routed frame goes on a link before the new value. */
static void mmClusterSendWaiting(int force) {
    if (!force && !mm_cluster_waiting_dirty) return;
    mm_cluster_waiting_dirty = 0;
    if (!mmClusterActive() || server.mm_peer_clusters == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(server.mm_peer_clusters, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmPeerCluster *pc = listNodeValue(ln);
        unsigned long long min = mmClusterWaitingMin(pc);
        listIter ri;
        listNode *rn;
        listRewind(server.upstream_runtime, &ri);
        while ((rn = listNext(&ri)) != NULL) {
            valkeyUpstreamRuntime *runtime = listNodeValue(rn);
            if (runtime->mm_cluster != pc || runtime->mm_waiting_unsupported || runtime->mm_unlink_sent || runtime->mm_waiting_sent == min ||
                !upstreamRuntimeLinkIsUp(runtime))
                continue;
            char value[32];
            int len = snprintf(value, sizeof(value), "%llu", min);
            const char *argv[] = {"REPLCONF", "mm-waiting", value};
            size_t lens[] = {8, 10, (size_t)len};
            queueUpstreamForwardCommand(runtime->link_client, 3, argv, lens);
            runtime->mm_waiting_sent = min;
        }
    }
}

static void mmPeerClusterParkFrame(mmPeerCluster *pc, sds frame, unsigned long long replay_id) {
    rreplayPendingFrame *entry = zmalloc(sizeof(*entry));
    entry->replay_id = replay_id;
    entry->frame = frame;
    entry->sent_once = 0;
    entry->moved = 1;
    entry->clock = mmFrameClock(frame);
    listAddNodeTail(pc->moved, entry);
    pc->refresh = 1;
    mm_cluster_waiting_dirty = 1;
    if (server.rreplay_pending_max_entries <= 0) return;
    unsigned long dropped = 0;
    while ((long long)listLength(pc->moved) > server.rreplay_pending_max_entries) {
        listDelNode(pc->moved, listFirst(pc->moved));
        dropped++;
    }
    if (dropped == 0) return;
    if (!pc->repair)
        serverLog(LL_WARNING, "Peer cluster %s:%d: frames without a known owner dropped by rreplay-pending-max-entries. "
                              "The owners of the slots of this node will merge from this node.",
                  pc->seed_host, pc->seed_port);
    mmClusterNoteLost(pc, dropped);
}

/* Send a frame of this node to the nodes of a peer cluster that own its slots (C4 of 008). A frame with commands for
 * more than one node (a transaction or a script with allow-cross-slot-keys) goes as one part to each node: the commands
 * for its slots and each flush, with the same replay id. A flush also goes to each owner of a slot of this node.
 * Commands for a slot without a known owner wait in pc->moved for the next map.
 * whole is the encoded frame, or NULL. moved marks a frame that was sent to another node before. */
static void mmClusterRouteFrame(mmPeerCluster *pc, robj **argv, int argc, sds whole, unsigned long long replay_id, int moved) {
    mmFrameOp *ops;
    int n = mmFrameOps(argv, argc, &ops);
    if (n <= 0) {
        serverLog(LL_WARNING, "Peer cluster %s:%d: a frame of this node is not valid. It is not sent.", pc->seed_host, pc->seed_port);
        return;
    }
    valkeyUpstreamRuntime **owner = zcalloc(sizeof(*owner) * n);
    valkeyUpstreamRuntime **targets = zmalloc(sizeof(*targets) * (n + 1));
    int *sel = zmalloc(sizeof(int) * n);
    int ntargets = 0, has_flush = 0, unknown = 0;
    for (int i = 0; i < n; i++) {
        if (ops[i].slot == MM_SLOT_NONE) {
            has_flush = 1;
            continue;
        }
        owner[i] = mmPeerClusterOwner(pc, ops[i].slot);
        if (owner[i] == NULL) {
            unknown = 1;
            continue;
        }
        int known = 0;
        for (int t = 0; t < ntargets; t++) known |= targets[t] == owner[i];
        if (!known) targets[ntargets++] = owner[i];
    }
    if (has_flush) {
        unsigned char own[CLUSTER_SLOTS / 8];
        mmClusterOwnSlots(own);
        for (int slot = 0; slot < CLUSTER_SLOTS; slot++) {
            if (!(own[slot / 8] & (1 << (slot % 8)))) continue;
            valkeyUpstreamRuntime *rt = mmPeerClusterOwner(pc, slot);
            if (rt == NULL) {
                unknown = 1;
                continue;
            }
            int known = 0;
            for (int t = 0; t < ntargets; t++) known |= targets[t] == rt;
            if (!known) {
                targets = zrealloc(targets, sizeof(*targets) * (ntargets + 1));
                targets[ntargets++] = rt;
            }
        }
    }
    for (int t = 0; t < ntargets; t++) {
        int all = 1;
        for (int i = 0; i < n; i++) {
            sel[i] = ops[i].slot == MM_SLOT_NONE || owner[i] == targets[t];
            all &= sel[i];
        }
        sds frame = all && whole ? whole : mmFrameEncodeOps(argv, ops, n, sel);
        if (frame) mmClusterQueueFrame(targets[t], frame, replay_id, moved);
        if (frame && frame != whole) sdsfree(frame);
    }
    if (unknown) {
        int any = 0;
        for (int i = 0; i < n; i++) {
            sel[i] = ops[i].slot == MM_SLOT_NONE || owner[i] == NULL;
            any |= sel[i];
        }
        sds frame = any ? mmFrameEncodeOps(argv, ops, n, sel) : NULL;
        if (frame) mmPeerClusterParkFrame(pc, frame, replay_id);
    }
    zfree(sel);
    zfree(targets);
    zfree(owner);
    zfree(ops);
}

/* Send a frame of this node to each peer cluster. */
static void mmClusterRouteLocalFrame(robj **argv, int argc, sds frame, unsigned long long replay_id) {
    listIter li;
    listNode *ln;
    listRewind(server.mm_peer_clusters, &li);
    while ((ln = listNext(&li)) != NULL) mmClusterRouteFrame(listNodeValue(ln), argv, argc, frame, replay_id, 0);
}

/* Route the waiting frames of a peer cluster again with its current map. */
static void mmPeerClusterRouteMoved(mmPeerCluster *pc) {
    if (pc->owner == NULL || listLength(pc->moved) == 0) return;
    list *waiting = pc->moved;
    pc->moved = listCreate();
    pc->moved->free = freeRReplayPendingFrame;
    listIter li;
    listNode *ln;
    listRewind(waiting, &li);
    while ((ln = listNext(&li)) != NULL) {
        rreplayPendingFrame *entry = listNodeValue(ln);
        int argc = 0;
        robj **argv = mmFrameDecode(entry->frame, &argc);
        if (argv == NULL) continue;
        mmClusterRouteFrame(pc, argv, argc, entry->frame, entry->replay_id, 1);
        mmFrameFreeArgv(argv, argc);
    }
    listRelease(waiting);
}

/* -MMMOVED <replay-id> <slot> in place of the ACK of a frame: the node does not own the slot (C5 of 008). The frame
 * waits for the next map of the peer cluster. Return C_ERR for a reply that does not match the queue. */
static int mmClusterFrameMoved(valkeyUpstreamRuntime *runtime, const char *line, size_t len) {
    const char *p = line + 9, *end = line + len;
    const char *space = memchr(p, ' ', end - p);
    long long replay_id = 0, slot = 0;
    if (space == NULL || !string2ll(p, space - p, &replay_id) || !string2ll(space + 1, end - space - 1, &slot) || replay_id <= 0)
        return C_ERR;
    mmPeerCluster *pc = runtime->mm_cluster;
    if (runtime->replay_dropped_inflight > 0) {
        runtime->replay_dropped_inflight--;
        mmClusterNoteLost(pc, 1);
        serverLog(LL_WARNING, "Node %s:%d does not own slot %lld of frame %lld, and the queue cap dropped the frame.",
                  runtime->host, runtime->port, slot, replay_id);
        return C_OK;
    }
    listNode *ln = runtime->replay_pending_frames ? listFirst(runtime->replay_pending_frames) : NULL;
    rreplayPendingFrame *entry = ln ? listNodeValue(ln) : NULL;
    if (entry == NULL || !entry->sent_once || entry->replay_id != (unsigned long long)replay_id) return C_ERR;
    listUnlinkNode(runtime->replay_pending_frames, ln);
    server.mm_cluster_moved_frames++;
    if (pc == NULL) {
        serverLog(LL_WARNING, "Node %s:%d does not own slot %lld of frame %lld, and it is not in a peer cluster now. The frame is dropped.",
                  runtime->host, runtime->port, slot, replay_id);
        mmClusterNoteLost(NULL, 1);
        freeRReplayPendingFrame(entry);
        zfree(ln);
        return C_OK;
    }
    entry->sent_once = 0;
    entry->moved = 1;
    listLinkNodeTail(pc->moved, ln);
    pc->refresh = 1;
    mm_cluster_waiting_dirty = 1;
    return C_OK;
}

/* Cluster mode: the first slot of a frame on a peer link that this node does not own, or -1 (C5 of 008). */
static int mmClusterForeignSlot(robj **argv, int argc) {
    mmFrameOp *ops;
    int n = mmFrameOps(argv, argc, &ops);
    int foreign = -1;
    for (int i = 0; i < n && foreign < 0; i++) {
        if (ops[i].slot == MM_SLOT_NONE) continue;
        mmCommandSlot(argv + ops[i].pos, ops[i].argc, &foreign);
    }
    zfree(ops);
    return foreign;
}

/* ---- Slot maps of the peer clusters ---- */

static void mmPeerClusterCloseConn(mmPeerCluster *pc) {
    if (pc->conn) {
        connClose(pc->conn);
        pc->conn = NULL;
    }
    sdsclear(pc->rbuf);
    pc->auth_sent = 0;
}

static void mmPeerClusterFreeNodes(mmPeerNode *nodes, int count) {
    for (int i = 0; i < count; i++) sdsfree(nodes[i].host);
    zfree(nodes);
}

static void mmPeerClusterFree(mmPeerCluster *pc) {
    mmPeerClusterCloseConn(pc);
    mmPeerClusterFreeNodes(pc->nodes, pc->nodes_count);
    zfree(pc->owner);
    listRelease(pc->moved);
    sdsfree(pc->rbuf);
    sdsfree(pc->seed_host);
    sdsfree(pc->error);
    zfree(pc);
}

static void mmPeerClusterFail(mmPeerCluster *pc, const char *err) {
    if (pc->error == NULL || strcmp(pc->error, err)) {
        const char *host = pc->source >= 0 && pc->source < pc->nodes_count ? pc->nodes[pc->source].host : pc->seed_host;
        int port = pc->source >= 0 && pc->source < pc->nodes_count ? pc->nodes[pc->source].port : pc->seed_port;
        serverLog(LL_WARNING, "Peer cluster %s:%d: cannot read the slot map from %s:%d: %s", pc->seed_host, pc->seed_port, host, port, err);
    }
    sdsfree(pc->error);
    pc->error = sdsnew(err);
    mmPeerClusterCloseConn(pc);
    pc->source = pc->source + 1 >= pc->nodes_count ? -1 : pc->source + 1;
}

/* Length of the first complete RESP2 value in buf. 0 if the value is not complete, -1 if it is not valid. */
static long long mmRespValueLen(const char *buf, size_t len, int depth) {
    if (depth > 8) return -1;
    if (len < 3) return 0;
    const char *eol = NULL;
    for (size_t i = 1; i + 1 < len; i++) {
        if (buf[i] == '\r' && buf[i + 1] == '\n') {
            eol = buf + i;
            break;
        }
    }
    if (eol == NULL) return 0;
    long long head = eol - buf + 2, n = 0;
    switch (buf[0]) {
    case '+':
    case '-':
    case ':': return head;
    case '$':
        if (!string2ll(buf + 1, eol - buf - 1, &n) || n < -1) return -1;
        if (n == -1) return head;
        return (unsigned long long)(head + n + 2) > len ? 0 : head + n + 2;
    case '*': {
        if (!string2ll(buf + 1, eol - buf - 1, &n) || n < -1) return -1;
        long long total = head;
        for (long long i = 0; i < n; i++) {
            long long l = mmRespValueLen(buf + total, len - total, depth + 1);
            if (l <= 0) return l;
            total += l;
        }
        return total;
    }
    default: return -1;
    }
}

typedef struct mmResp {
    const char *p;
    const char *end;
} mmResp;

/* Read the header of the next value of a complete reply. A bulk string also gives its data. The elements of an
 * array are the next values. */
static int mmRespRead(mmResp *r, char *type, long long *num, const char **str, size_t *len) {
    if (r->p >= r->end) return C_ERR;
    const char *eol = memchr(r->p, '\r', r->end - r->p);
    if (eol == NULL || eol + 1 >= r->end) return C_ERR;
    *type = r->p[0];
    *num = 0;
    *str = NULL;
    *len = 0;
    if (*type == '+' || *type == '-') {
        *str = r->p + 1;
        *len = eol - r->p - 1;
        r->p = eol + 2;
        return C_OK;
    }
    if (!string2ll(r->p + 1, eol - r->p - 1, num)) return C_ERR;
    r->p = eol + 2;
    if (*type == '$' && *num >= 0) {
        if (r->p + *num + 2 > r->end) return C_ERR;
        *str = r->p;
        *len = (size_t)*num;
        r->p += *num + 2;
    }
    return C_OK;
}

static int mmRespSkip(mmResp *r) {
    char type;
    long long num;
    const char *str;
    size_t len;
    if (mmRespRead(r, &type, &num, &str, &len) != C_OK) return C_ERR;
    if (type != '*') return C_OK;
    for (long long i = 0; i < num; i++)
        if (mmRespSkip(r) != C_OK) return C_ERR;
    return C_OK;
}

static int mmPeerClusterNodeOfId(mmPeerNode *nodes, int count, const char *id) {
    for (int i = 0; i < count; i++)
        if (!memcmp(nodes[i].id, id, CLUSTER_NAMELEN)) return i;
    return -1;
}

static void mmClusterSyncTargets(void);

/* Parse a CLUSTER SLOTS reply: [[<first> <last> [<endpoint> <port> <id> ...] <replica> ...] ...] and use it as the map
 * of the peer cluster. A map with a node of this cluster or of another peer cluster is refused. */
static void mmPeerClusterApplyMap(mmPeerCluster *pc, const char *buf, size_t buflen) {
    mmResp r = {buf, buf + buflen};
    char type;
    long long num, ranges;
    const char *str;
    size_t len;
    int16_t *owner = zmalloc(sizeof(int16_t) * CLUSTER_SLOTS);
    for (int i = 0; i < CLUSTER_SLOTS; i++) owner[i] = -1;
    mmPeerNode *nodes = NULL;
    int count = 0, slots = 0;
    const char *err = NULL;
    if (mmRespRead(&r, &type, &ranges, &str, &len) != C_OK || type != '*') err = "the reply is not a CLUSTER SLOTS reply";
    for (long long i = 0; err == NULL && i < ranges; i++) {
        long long items = 0, first = 0, last = 0, fields = 0, port = 0;
        const char *host = NULL, *id = NULL;
        size_t host_len = 0, id_len = 0;
        if (mmRespRead(&r, &type, &items, &str, &len) != C_OK || type != '*' || items < 3 ||
            mmRespRead(&r, &type, &first, &str, &len) != C_OK || type != ':' ||
            mmRespRead(&r, &type, &last, &str, &len) != C_OK || type != ':' ||
            mmRespRead(&r, &type, &fields, &str, &len) != C_OK || type != '*' || fields < 3 ||
            mmRespRead(&r, &type, &num, &host, &host_len) != C_OK || type != '$' ||
            mmRespRead(&r, &type, &port, &str, &len) != C_OK || type != ':' ||
            mmRespRead(&r, &type, &num, &id, &id_len) != C_OK || type != '$' || id_len != CLUSTER_NAMELEN || first < 0 ||
            last < first || last >= CLUSTER_SLOTS || port <= 0 || port > 65535) {
            err = "the reply is not a CLUSTER SLOTS reply";
            break;
        }
        for (long long k = 3; err == NULL && k < fields; k++)
            if (mmRespSkip(&r) != C_OK) err = "the reply is not a CLUSTER SLOTS reply";
        for (long long k = 3; err == NULL && k < items; k++)
            if (mmRespSkip(&r) != C_OK) err = "the reply is not a CLUSTER SLOTS reply";
        if (err) break;
        if (host_len == 0 || (host_len == 1 && host[0] == '?')) continue;
        if (clusterLookupNode(id, CLUSTER_NAMELEN) != NULL) {
            err = "the node is a node of this cluster";
            break;
        }
        int idx = mmPeerClusterNodeOfId(nodes, count, id);
        if (idx < 0) {
            if (count >= INT16_MAX) {
                err = "too many nodes";
                break;
            }
            nodes = zrealloc(nodes, sizeof(*nodes) * (count + 1));
            nodes[count].host = sdsnewlen(host, host_len);
            nodes[count].port = (int)port;
            memcpy(nodes[count].id, id, CLUSTER_NAMELEN);
            nodes[count].id[CLUSTER_NAMELEN] = '\0';
            nodes[count].runtime = NULL;
            idx = count++;
        }
        for (long long slot = first; slot <= last; slot++) {
            if (owner[slot] < 0) slots++;
            owner[slot] = (int16_t)idx;
        }
    }
    listIter li;
    listNode *ln;
    listRewind(server.mm_peer_clusters, &li);
    while (err == NULL && (ln = listNext(&li)) != NULL) {
        mmPeerCluster *other = listNodeValue(ln);
        for (int i = 0; other != pc && err == NULL && i < count; i++)
            if (mmPeerClusterNodeOfId(other->nodes, other->nodes_count, nodes[i].id) >= 0) err = "the node is in another peer cluster of multi-master-peers";
    }
    if (err) {
        zfree(owner);
        mmPeerClusterFreeNodes(nodes, count);
        mmPeerClusterFail(pc, err);
        return;
    }
    int changed = pc->owner == NULL || count != pc->nodes_count;
    for (int slot = 0; !changed && slot < CLUSTER_SLOTS; slot++) {
        int a = owner[slot], b = pc->owner[slot];
        changed = (a < 0) != (b < 0) || (a >= 0 && (strcmp(nodes[a].host, pc->nodes[b].host) || nodes[a].port != pc->nodes[b].port));
    }
    for (int i = 0; i < count; i++) {
        int old = mmPeerClusterNodeOfId(pc->nodes, pc->nodes_count, nodes[i].id);
        if (old >= 0 && !strcmp(pc->nodes[old].host, nodes[i].host) && pc->nodes[old].port == nodes[i].port)
            nodes[i].runtime = pc->nodes[old].runtime;
    }
    mmPeerClusterFreeNodes(pc->nodes, pc->nodes_count);
    zfree(pc->owner);
    pc->nodes = nodes;
    pc->nodes_count = count;
    pc->owner = owner;
    pc->map_time = server.unixtime;
    pc->refresh = 0;
    if (pc->source >= count) pc->source = -1;
    if (pc->error) serverLog(LL_NOTICE, "Peer cluster %s:%d: slot map read again.", pc->seed_host, pc->seed_port);
    sdsfree(pc->error);
    pc->error = NULL;
    server.mm_cluster_map_refreshes++;
    if (changed)
        serverLog(LL_NOTICE, "Peer cluster %s:%d: slot map with %d primaries and %d of %d slots.", pc->seed_host, pc->seed_port,
                  count, slots, CLUSTER_SLOTS);
    mmClusterSyncTargets();
}

static void mmPeerClusterReadHandler(connection *conn) {
    mmPeerCluster *pc = connGetPrivateData(conn);
    char buf[PROTO_IOBUF_LEN];
    int nread = connRead(conn, buf, sizeof(buf));
    if (nread <= 0) {
        if (nread == 0 || connGetState(conn) != CONN_STATE_CONNECTED)
            mmPeerClusterFail(pc, nread == 0 ? "connection closed" : connGetLastError(conn));
        return;
    }
    pc->rbuf = sdscatlen(pc->rbuf, buf, nread);
    if (sdslen(pc->rbuf) > MM_CLUSTER_MAP_MAX_REPLY) {
        mmPeerClusterFail(pc, "the reply is too large");
        return;
    }
    while (1) {
        long long len = mmRespValueLen(pc->rbuf, sdslen(pc->rbuf), 0);
        if (len == 0) return;
        if (len < 0) {
            mmPeerClusterFail(pc, "the reply is not valid");
            return;
        }
        if (pc->rbuf[0] == '-') {
            sds line = sdscatfmt(sdsempty(), "%s", pc->auth_sent ? "AUTH: " : "");
            line = sdscatlen(line, pc->rbuf + 1, len - 3);
            mmPeerClusterFail(pc, line);
            sdsfree(line);
            return;
        }
        if (pc->auth_sent) {
            pc->auth_sent = 0;
            sdsrange(pc->rbuf, len, -1);
            continue;
        }
        sds reply = sdsnewlen(pc->rbuf, len);
        mmPeerClusterCloseConn(pc);
        mmPeerClusterApplyMap(pc, reply, sdslen(reply));
        sdsfree(reply);
        return;
    }
}

static void mmPeerClusterConnected(connection *conn) {
    mmPeerCluster *pc = connGetPrivateData(conn);
    if (connGetState(conn) != CONN_STATE_CONNECTED) {
        mmPeerClusterFail(pc, connGetLastError(conn));
        return;
    }
    sds req = sdsempty();
    if (server.primary_auth) {
        if (server.primary_user)
            req = sdscatfmt(req, "*3\r\n$4\r\nAUTH\r\n$%u\r\n%s\r\n", (unsigned int)strlen(server.primary_user), server.primary_user);
        else
            req = sdscat(req, "*2\r\n$4\r\nAUTH\r\n");
        req = sdscatfmt(req, "$%u\r\n", (unsigned int)sdslen(server.primary_auth));
        req = sdscatsds(req, server.primary_auth);
        req = sdscat(req, "\r\n");
        pc->auth_sent = 1;
    }
    req = sdscat(req, "*2\r\n$7\r\nCLUSTER\r\n$5\r\nSLOTS\r\n");
    ssize_t written = connWrite(conn, req, sdslen(req));
    int ok = written == (ssize_t)sdslen(req);
    sdsfree(req);
    if (!ok) {
        mmPeerClusterFail(pc, "cannot send CLUSTER SLOTS");
        return;
    }
    connSetReadHandler(conn, mmPeerClusterReadHandler);
}

static void mmPeerClusterStartRefresh(mmPeerCluster *pc) {
    const char *host = pc->seed_host;
    int port = pc->seed_port;
    if (pc->source >= 0 && pc->source < pc->nodes_count) {
        host = pc->nodes[pc->source].host;
        port = pc->nodes[pc->source].port;
    }
    pc->last_attempt = server.unixtime;
    connection *conn = connCreate(connTypeOfReplication());
    if (conn == NULL) return;
    pc->conn = conn;
    pc->conn_time = server.unixtime;
    sdsclear(pc->rbuf);
    pc->auth_sent = 0;
    connSetPrivateData(conn, pc);
    if (connConnect(conn, host, port, server.bind_source_addr, server.repl_mptcp, mmPeerClusterConnected) == C_ERR)
        mmPeerClusterFail(pc, connGetLastError(conn));
}

/* Remove the links to the nodes of a peer cluster, and their queues. */
static void mmPeerClusterRemoveRuntimes(mmPeerCluster *pc) {
    listNode *ln = listFirst(server.upstream_runtime);
    while (ln != NULL) {
        listNode *next = listNextNode(ln);
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime->mm_cluster == pc) {
            listDelNode(server.upstream_runtime, ln);
            freeUpstreamRuntimeEntry(runtime);
        }
        ln = next;
    }
}

/* Make the peer clusters the same as multi-master-peers: keep a peer cluster with the same seed. */
static void mmClusterSyncPeerList(void) {
    mm_cluster_peers_dirty = 0;
    int count = 0;
    sds *parts = server.mm_cluster_peers ? sdssplitargs(server.mm_cluster_peers, &count) : NULL;
    list *old = server.mm_peer_clusters;
    server.mm_peer_clusters = listCreate();
    for (int i = 0; i < count; i++) {
        char *colon = strrchr(parts[i], ':');
        if (colon == NULL) continue;
        sds host = sdsnewlen(parts[i], colon - parts[i]);
        if (sdslen(host) > 2 && host[0] == '[' && host[sdslen(host) - 1] == ']') sdsrange(host, 1, -2);
        int port = atoi(colon + 1);
        mmPeerCluster *pc = NULL;
        listIter li;
        listNode *ln;
        listRewind(old, &li);
        while ((ln = listNext(&li)) != NULL) {
            mmPeerCluster *o = listNodeValue(ln);
            if (o->seed_port == port && !strcasecmp(o->seed_host, host)) {
                pc = o;
                listDelNode(old, ln);
                break;
            }
        }
        if (pc == NULL) {
            pc = zcalloc(sizeof(*pc));
            pc->seed_host = sdsdup(host);
            pc->seed_port = port;
            pc->rbuf = sdsempty();
            pc->source = -1;
            pc->refresh = 1;
            pc->moved = listCreate();
            pc->moved->free = freeRReplayPendingFrame;
            serverLog(LL_NOTICE, "Peer cluster %s:%d added.", pc->seed_host, pc->seed_port);
        }
        listAddNodeTail(server.mm_peer_clusters, pc);
        sdsfree(host);
    }
    if (parts) sdsfreesplitres(parts, count);
    listIter li;
    listNode *ln;
    listRewind(old, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmPeerCluster *pc = listNodeValue(ln);
        serverLog(LL_NOTICE, "Peer cluster %s:%d removed. Its links and queued frames are removed.", pc->seed_host, pc->seed_port);
        mmPeerClusterRemoveRuntimes(pc);
        mmPeerClusterFree(pc);
    }
    listRelease(old);
}

/* Keep a link to each node of each peer cluster that owns a slot of this node (C3 of 008):
 * - a link to a node of a peer cluster that is not such an owner stays until its queue is empty
 * - a link from the RDB that is in no map yet stays until each peer cluster has a map; then its frames go by slot
 * - the waiting frames of each peer cluster go by slot again */
/* Cluster mode: a link to a peer node that owns no slot of this node goes in two steps. When no frame of this node is in
 * flight, this node sends REPLCONF mm-unlink: the peer node then removes the progress of this node, so its GC by progress
 * does not wait for this node. The link goes when the peer node confirms (+MMUNLINKED), or repl-timeout seconds after
 * mm-unlink. While the link is down, it waits for the next connection if the node is still in the map of its peer
 * cluster (in_map), and mm-unlink goes again; a node that left the map has no progress to remove. Such a node needs no
 * repair merge from this node (it owns no slot of this node), so the link no longer waits for one (repair_pending).
 * Return 1 if the link can go now. */
static int mmClusterUnlinkReady(valkeyUpstreamRuntime *runtime, int in_map) {
    if (runtime->mm_unlinked) return 1;
    if (!upstreamRuntimeLinkIsUp(runtime)) {
        runtime->mm_unlink_sent = 0;
        return !in_map;
    }
    if (runtime->mm_unlink_sent) return server.unixtime - runtime->mm_unlink_sent > server.repl_timeout;
    if (!mmClusterNoFramesInFlight()) return 0;
    char clock[32];
    int clock_len = ll2string(clock, sizeof(clock), (long long)mmClusterHeartbeatClock());
    const char *argv[] = {"REPLCONF", "mm-unlink", clock};
    size_t lens[] = {8, 9, (size_t)clock_len};
    queueUpstreamForwardCommand(runtime->link_client, 3, argv, lens);
    runtime->mm_unlink_sent = server.unixtime;
    mm_cluster_unlinks_sent++;
    return 0;
}

static void mmClusterSyncTargets(void) {
    if (!mmClusterActive()) return;
    unsigned char own[CLUSTER_SLOTS / 8];
    mmClusterOwnSlots(own);
    int all_maps = 1;
    listIter li;
    listNode *ln;
    listRewind(server.mm_peer_clusters, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmPeerCluster *pc = listNodeValue(ln);
        if (pc->owner == NULL) {
            all_maps = 0;
            continue;
        }
        for (int i = 0; i < pc->nodes_count; i++) {
            mmPeerNode *node = &pc->nodes[i];
            if (node->runtime == NULL) {
                listNode *rln = findUpstreamRuntimeNode(node->host, node->port);
                if (rln) node->runtime = listNodeValue(rln);
            }
            if (node->runtime) node->runtime->mm_cluster = pc;
        }
        for (int slot = 0; slot < CLUSTER_SLOTS; slot++)
            if (own[slot / 8] & (1 << (slot % 8))) mmPeerClusterOwner(pc, slot);
    }

    ln = listFirst(server.upstream_runtime);
    while (ln != NULL) {
        listNode *next = listNextNode(ln);
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        mmPeerCluster *pc = runtime->mm_cluster;
        int owner = 0, idx = -1;
        if (pc && pc->owner) {
            for (int i = 0; i < pc->nodes_count && idx < 0; i++)
                if (pc->nodes[i].runtime == runtime) idx = i;
            for (int slot = 0; idx >= 0 && !owner && slot < CLUSTER_SLOTS; slot++)
                owner = pc->owner[slot] == idx && (own[slot / 8] & (1 << (slot % 8)));
        }
        int queued = runtime->replay_pending_frames && listLength(runtime->replay_pending_frames) > 0;
        if (pc && pc->owner == NULL) owner = 1;
        if (pc == NULL && !all_maps) owner = 1;
        if (!owner && pc == NULL && queued) {
            serverLog(LL_NOTICE, "Link %s:%d is in no peer cluster map: its %lu queued frames go to each peer cluster by slot.",
                      runtime->host, runtime->port, listLength(runtime->replay_pending_frames));
            listIter qi;
            listNode *qn;
            listRewind(runtime->replay_pending_frames, &qi);
            while ((qn = listNext(&qi)) != NULL) {
                rreplayPendingFrame *entry = listNodeValue(qn);
                listIter pi;
                listNode *pn;
                listRewind(server.mm_peer_clusters, &pi);
                while ((pn = listNext(&pi)) != NULL)
                    mmPeerClusterParkFrame(listNodeValue(pn), sdsdup(entry->frame), entry->replay_id);
            }
            queued = 0;
        }
        if (owner || queued) {
            runtime->mm_unlink_sent = 0;
            runtime->mm_unlinked = 0;
        } else {
            runtime->repair_pending = 0;
            if (mmClusterUnlinkReady(runtime, idx >= 0)) {
                serverLog(LL_NOTICE, "Link %s:%d removed: the node owns no slot of this node.", runtime->host, runtime->port);
                listDelNode(server.upstream_runtime, ln);
                freeUpstreamRuntimeEntry(runtime);
            }
        }
        ln = next;
    }

    listRewind(server.mm_peer_clusters, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmPeerCluster *pc = listNodeValue(ln);
        mmPeerClusterRouteMoved(pc);
        if (!pc->repair || pc->owner == NULL || listLength(pc->moved) > 0) continue;
        pc->repair = 0;
        listIter ri;
        listNode *rn;
        listRewind(server.upstream_runtime, &ri);
        while ((rn = listNext(&ri)) != NULL) {
            valkeyUpstreamRuntime *runtime = listNodeValue(rn);
            if (runtime->mm_cluster != pc) continue;
            runtime->repair_requested_at = server.unixtime;
            runtime->repair_pending = 1;
            if (upstreamRuntimeLinkIsUp(runtime)) upstreamRuntimeRequestPeerFullResync(runtime);
        }
    }
}

/* ---- Merge sessions (008 C6) ---- */

typedef enum {
    MM_MERGE_CONNECTING = 0,
    MM_MERGE_HANDSHAKE,
    MM_MERGE_WAIT_RDB,
    MM_MERGE_TRANSFER,
    MM_MERGE_LOADING
} mmMergeState;

/* A merge session from a peer node: an rdb-only replica connection (REPLCONF mm-merge, then SYNC) that writes the RDB of
 * the peer to a temporary file. The cron merges the file into the local data with LWW, with only the keys of the slots
 * of this node. One session at a time, for the first request of the repair queue. */
typedef struct mmMergeSession {
    sds host;
    int port;
    sds token;
    connection *conn;
    mmMergeState state;
    int replies;
    sds rbuf;
    char *tmpfile;
    int fd;
    long long size;
    long long done;
    int usemark;
    char eofmark[RDB_EOF_MARK_SIZE];
    char lastbytes[RDB_EOF_MARK_SIZE];
    time_t lastio;
} mmMergeSession;

static mmMergeSession *mm_merge = NULL;
static unsigned long long mm_merge_token_seq = 0;
static unsigned long long mm_cluster_merges = 0;
static unsigned long long mm_cluster_merge_failures = 0;
static unsigned long long mm_cluster_merges_served = 0;

static const char *mmMergeStateName(mmMergeState state) {
    switch (state) {
    case MM_MERGE_CONNECTING: return "connecting";
    case MM_MERGE_HANDSHAKE: return "handshake";
    case MM_MERGE_WAIT_RDB: return "wait_rdb";
    case MM_MERGE_TRANSFER: return "transfer";
    case MM_MERGE_LOADING: return "loading";
    }
    return "unknown";
}

static int mmMergeSessionRunsFor(const char *host, int port) {
    return mm_merge != NULL && mm_merge->port == port && !strcasecmp(mm_merge->host, host);
}

static void mmMergeSessionFree(void) {
    mmMergeSession *s = mm_merge;
    if (s == NULL) return;
    mm_merge = NULL;
    if (s->conn) connClose(s->conn);
    if (s->fd != -1) close(s->fd);
    if (s->tmpfile) {
        bg_unlink(s->tmpfile);
        zfree(s->tmpfile);
    }
    sdsfree(s->rbuf);
    sdsfree(s->token);
    sdsfree(s->host);
    zfree(s);
}

/* The session failed. The request stays in the repair queue: the cron starts a new session later. */
static void mmMergeSessionFail(const char *err) {
    if (mm_merge == NULL) return;
    serverLog(LL_WARNING, "MM merge from peer %s:%d failed (%s): %s", mm_merge->host, mm_merge->port,
              mmMergeStateName(mm_merge->state), err);
    mm_cluster_merge_failures++;
    mmMergeSessionFree();
}

/* The merge from host:port completed. Remove its request from the repair queue, unless a new request came while the
 * session ran (again): then the next session starts at once. */
static void mmMergeSessionDone(const char *host, int port) {
    if (mm_repair_queue == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(mm_repair_queue, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmRepairRequest *r = listNodeValue(ln);
        if (r->port != port || strcasecmp(r->host, host)) continue;
        if (r->again) {
            r->again = 0;
            r->last_switch = 0;
            serverLog(LL_NOTICE, "MM merge from peer %s:%d completed. The peer asked for a merge again during the session.", host, port);
            return;
        }
        mmOriginProgress *p = r->origin ? mmOriginProgressLookup(r->origin, 0) : NULL;
        if (p) p->gap = 0;
        serverLog(LL_NOTICE, "MM merge from peer %s:%d (origin %s) completed: its lost frames are repaired.", host, port,
                  r->origin ? r->origin : "-");
        listDelNode(mm_repair_queue, ln);
        return;
    }
}

/* Write payload bytes to the temporary file. Return 1 when the RDB is complete, 0 if more bytes are necessary, -1 on
 * error (the session is freed). */
static int mmMergeSessionPayload(const char *buf, size_t len) {
    mmMergeSession *s = mm_merge;
    if (!s->usemark && s->done + (long long)len > s->size) len = (size_t)(s->size - s->done);
    if (len > 0 && write(s->fd, buf, len) != (ssize_t)len) {
        mmMergeSessionFail(strerror(errno));
        return -1;
    }
    s->done += len;
    if (!s->usemark) return s->done == s->size;
    if (len >= RDB_EOF_MARK_SIZE) {
        memcpy(s->lastbytes, buf + len - RDB_EOF_MARK_SIZE, RDB_EOF_MARK_SIZE);
    } else {
        memmove(s->lastbytes, s->lastbytes + len, RDB_EOF_MARK_SIZE - len);
        memcpy(s->lastbytes + RDB_EOF_MARK_SIZE - len, buf, len);
    }
    if (s->done < RDB_EOF_MARK_SIZE || memcmp(s->lastbytes, s->eofmark, RDB_EOF_MARK_SIZE)) return 0;
    if (ftruncate(s->fd, s->done - RDB_EOF_MARK_SIZE) == -1) {
        mmMergeSessionFail(strerror(errno));
        return -1;
    }
    s->done -= RDB_EOF_MARK_SIZE;
    return 1;
}

/* One reply line before the RDB: a status reply for AUTH and REPLCONF (then send SYNC: the peer refuses SYNC while a reply
 * waits in its output buffer), then empty lines (keepalive) and the length of the RDB ("$<length>" or "$EOF:<mark>").
 * Return C_ERR if the session failed. */
static int mmMergeSessionLine(const char *line, size_t len) {
    mmMergeSession *s = mm_merge;
    if (len > 0 && line[0] == '-') {
        sds err = sdsnewlen(line + 1, len - 1);
        mmMergeSessionFail(err);
        sdsfree(err);
        return C_ERR;
    }
    if (s->replies > 0) {
        if (len == 0) return C_OK;
        if (--s->replies > 0) return C_OK;
        if (connWrite(s->conn, "SYNC\r\n", 6) != 6) {
            mmMergeSessionFail("cannot send SYNC");
            return C_ERR;
        }
        s->state = MM_MERGE_WAIT_RDB;
        return C_OK;
    }
    if (len == 0) return C_OK;
    if (line[0] != '$') {
        mmMergeSessionFail("the reply is not an RDB");
        return C_ERR;
    }
    if (len >= 5 + RDB_EOF_MARK_SIZE && !strncmp(line + 1, "EOF:", 4)) {
        s->usemark = 1;
        memcpy(s->eofmark, line + 5, RDB_EOF_MARK_SIZE);
        memset(s->lastbytes, 0, RDB_EOF_MARK_SIZE);
        s->size = 0;
    } else if (!string2ll(line + 1, len - 1, &s->size) || s->size <= 0) {
        mmMergeSessionFail("the length of the RDB is not valid");
        return C_ERR;
    }
    s->state = MM_MERGE_TRANSFER;
    serverLog(LL_NOTICE, "MM merge from peer %s:%d: receiving the RDB (%s).", s->host, s->port,
              s->usemark ? "diskless" : "from disk");
    return C_OK;
}

static void mmMergeSessionReadHandler(connection *conn) {
    UNUSED(conn);
    mmMergeSession *s = mm_merge;
    char buf[PROTO_IOBUF_LEN];
    int nread = connRead(s->conn, buf, sizeof(buf));
    if (nread <= 0) {
        if (nread == 0 || connGetState(s->conn) != CONN_STATE_CONNECTED)
            mmMergeSessionFail(nread == 0 ? "connection closed" : connGetLastError(s->conn));
        return;
    }
    s->lastio = server.unixtime;
    server.stat_net_repl_input_bytes += nread;
    int complete = 0;
    if (s->state == MM_MERGE_TRANSFER) {
        complete = mmMergeSessionPayload(buf, nread);
    } else {
        s->rbuf = sdscatlen(s->rbuf, buf, nread);
        char *nl;
        while (s->state != MM_MERGE_TRANSFER && (nl = memchr(s->rbuf, '\n', sdslen(s->rbuf))) != NULL) {
            size_t consumed = nl - s->rbuf + 1;
            size_t len = nl - s->rbuf;
            if (len > 0 && s->rbuf[len - 1] == '\r') len--;
            if (mmMergeSessionLine(s->rbuf, len) != C_OK) return;
            sdsrange(s->rbuf, consumed, -1);
        }
        if (s->state != MM_MERGE_TRANSFER && sdslen(s->rbuf) > PROTO_INLINE_MAX_SIZE) {
            mmMergeSessionFail("the reply is too long");
            return;
        }
        if (s->state == MM_MERGE_TRANSFER && sdslen(s->rbuf) > 0) complete = mmMergeSessionPayload(s->rbuf, sdslen(s->rbuf));
        if (mm_merge) sdsclear(s->rbuf);
    }
    if (complete <= 0) return;
    connClose(s->conn);
    s->conn = NULL;
    if (fsync(s->fd) == -1) {
        mmMergeSessionFail(strerror(errno));
        return;
    }
    close(s->fd);
    s->fd = -1;
    s->state = MM_MERGE_LOADING;
    serverLog(LL_NOTICE, "MM merge from peer %s:%d: received %lld bytes.", s->host, s->port, s->done);
}

static sds mmRespAppendCommand(sds req, int argc, const char **argv) {
    req = sdscatfmt(req, "*%i\r\n", argc);
    for (int i = 0; i < argc; i++) req = sdscatfmt(req, "$%u\r\n%s\r\n", (unsigned int)strlen(argv[i]), argv[i]);
    return req;
}

static void mmMergeSessionConnected(connection *conn) {
    UNUSED(conn);
    mmMergeSession *s = mm_merge;
    if (connGetState(s->conn) != CONN_STATE_CONNECTED) {
        mmMergeSessionFail(connGetLastError(s->conn));
        return;
    }
    sds req = sdsempty();
    s->replies = 1;
    if (server.primary_auth) {
        const char *argv[] = {"AUTH", server.primary_user ? server.primary_user : server.primary_auth, server.primary_auth};
        if (server.primary_user)
            req = mmRespAppendCommand(req, 3, argv);
        else
            req = mmRespAppendCommand(req, 2, argv);
        s->replies++;
    }
    sds value = sdscatfmt(sdsempty(), "%s:%S", server.mm_origin_id, s->token);
    const char *replconf[] = {"REPLCONF", "capa", "eof", "mm-merge", value};
    req = mmRespAppendCommand(req, 5, replconf);
    sdsfree(value);
    ssize_t written = connWrite(s->conn, req, sdslen(req));
    int ok = written == (ssize_t)sdslen(req);
    sdsfree(req);
    if (!ok) {
        mmMergeSessionFail("cannot send the request");
        return;
    }
    s->state = MM_MERGE_HANDSHAKE;
    s->lastio = server.unixtime;
    connSetReadHandler(s->conn, mmMergeSessionReadHandler);
}

static void mmMergeSessionStart(const char *host, int port) {
    mmMergeSession *s = zcalloc(sizeof(*s));
    s->host = sdsnew(host);
    s->port = port;
    s->fd = -1;
    s->rbuf = sdsempty();
    s->lastio = server.unixtime;
    s->token = sdscatfmt(sdsempty(), "%I-%U", mstime(), ++mm_merge_token_seq);
    mm_merge = s;
    char tmpfile[256];
    snprintf(tmpfile, sizeof(tmpfile), "temp-mm-merge-%d.%lld.rdb", (int)getpid(), mstime());
    s->fd = open(tmpfile, O_CREAT | O_WRONLY | O_EXCL | O_TRUNC, 0644);
    if (s->fd == -1) {
        mmMergeSessionFail(strerror(errno));
        return;
    }
    s->tmpfile = zstrdup(tmpfile);
    serverLog(LL_NOTICE, "MM merge from peer %s:%d: connecting.", host, port);
    s->conn = connCreate(connTypeOfReplication());
    if (s->conn == NULL) {
        mmMergeSessionFail("cannot create the connection");
        return;
    }
    if (connConnect(s->conn, host, port, server.bind_source_addr, server.repl_mptcp, mmMergeSessionConnected) == C_ERR)
        mmMergeSessionFail(connGetLastError(s->conn));
}

/* Return the link to a node of a peer cluster at host:port, or NULL. */
static valkeyUpstreamRuntime *mmClusterRuntimeAt(const char *host, int port) {
    listNode *ln = findUpstreamRuntimeNode(host, port);
    valkeyUpstreamRuntime *runtime = ln ? listNodeValue(ln) : NULL;
    return runtime && runtime->mm_cluster ? runtime : NULL;
}

static int mm_merge_aof_wait = 0;

/* With reply blocking, the keys that a merge changed are not on disk until the AOF rewrite that the merge schedules
 * ends (the merge does not write them to the AOF). A primary holds all replies from the merge until then, as for the
 * first rewrite of the AOF (replyBlockingHoldUntilRewrite()). mm_merge_aof_wait: 0 nothing waits, 1 a rewrite must
 * start, 2 the rewrite that has the merged keys runs. A rewrite that fails or stops goes back to 1, and a new one is
 * scheduled. */
static void replicationMMMergeAofHold(void) {
    if (!isPrimaryReplyBlockingEnabled() || server.aof_state != AOF_ON) return;
    mm_merge_aof_wait = 1;
    replyBlockingHoldUntilRewrite();
}

int replicationMMMergeNotOnDisk(void) {
    return mm_merge_aof_wait != 0 && server.aof_state == AOF_ON;
}

void replicationMMAofRewriteStarted(void) {
    if (mm_merge_aof_wait == 1) mm_merge_aof_wait = 2;
}

void replicationMMAofRewriteEnded(int ok) {
    if (mm_merge_aof_wait != 2) return;
    if (ok) {
        mm_merge_aof_wait = 0;
        notifyReplyBlockingProgress();
    } else {
        mm_merge_aof_wait = 1;
        server.aof_rewrite_scheduled = 1;
    }
}

/* Merge the received RDB into the local data (the code of the full sync with merge). If the merge changed the data,
 * the replicas of this node do a full sync, and the AOF is rewritten. The keys that the merge changed are stamped
 * as one execution unit (postExecutionUnitOperations()), as for the other writers of the cron. Not during a pause of the replication (a manual
 * failover): the merge waits, so the replicas stay connected and the failover can complete. */
static void mmMergeSessionLoad(void) {
    mmMergeSession *s = mm_merge;
    if (isInsideYieldingLongCommand() || isPausedActions(PAUSE_ACTION_REPLICA)) return;
    rdbSaveInfo rsi = RDB_SAVE_INFO_INIT;
    replicationMMBeforeMerge();
    serverLog(LL_NOTICE, "MM merge from peer %s:%d: merging the keys of the slots of this node into the local data.", s->host, s->port);
    int retval = rdbLoad(s->tmpfile, &rsi, RDBFLAGS_REPLICATION | RDBFLAGS_MM_MERGE);
    if (retval == RDB_OK) {
        replicationMergeRdbMVCCState(&rsi);
        if (rsi.mm_origin_id[0] != '\0') mmClusterSyncedAdd(rsi.mm_origin_id);
    } else {
        serverLog(LL_WARNING, "MM merge from peer %s:%d: the RDB cannot be loaded. The partly merged data stays.", s->host, s->port);
        mvccMergeDiscardPending();
    }
    replicationMMAfterMerge();
    if (server.execution_nesting == 0) postExecutionUnitOperations();
    if (server.mm_merge_changes_last > 0) {
        server.dirty += server.mm_merge_changes_last;
        if (server.aof_state == AOF_ON) server.aof_rewrite_scheduled = 1;
        replicationMMMergeAofHold();
    }
    rdbFreeSaveInfo(&rsi);
    if (retval != RDB_OK) {
        mmMergeSessionFail("the RDB cannot be loaded");
        return;
    }
    sds host = sdsdup(s->host);
    int port = s->port;
    valkeyUpstreamRuntime *runtime = mmClusterRuntimeAt(host, port);
    if (runtime) {
        sdsfree(runtime->merged_token);
        runtime->merged_token = sdsdup(s->token);
        if (upstreamRuntimeLinkIsUp(runtime)) mmClusterSendMerged(runtime);
    }
    mmMergeSessionFree();
    mm_cluster_merges++;
    mmMergeSessionDone(host, port);
    sdsfree(host);
}

/* Cluster mode: do the repair queue with merge sessions, one at a time. A request for a node that is not a link of
 * this node now is removed: the node does not own a slot of this node. */
static void mmClusterRepairCron(void) {
    if (mm_merge) {
        if (mm_merge->state == MM_MERGE_LOADING)
            mmMergeSessionLoad();
        else if (server.unixtime - mm_merge->lastio > server.repl_timeout)
            mmMergeSessionFail("timeout");
        return;
    }
    if (mm_repair_queue == NULL || listLength(mm_repair_queue) == 0) return;
    listNode *ln = listFirst(mm_repair_queue);
    mmRepairRequest *r = listNodeValue(ln);
    if (mmClusterRuntimeAt(r->host, r->port) == NULL) {
        mmOriginProgress *p = r->origin ? mmOriginProgressLookup(r->origin, 0) : NULL;
        if (p) p->gap = 0;
        serverLog(LL_NOTICE, "Merge from %s:%d removed: it is not a link of this node now.", r->host, r->port);
        listDelNode(mm_repair_queue, ln);
        return;
    }
    if (server.unixtime - r->since > 60 && listLength(mm_repair_queue) > 1) {
        r->since = server.unixtime;
        listRotateHeadToTail(mm_repair_queue);
        return;
    }
    if (r->last_switch != 0 && server.unixtime - r->last_switch < 5) return;
    r->last_switch = server.unixtime;
    r->again = 0;
    mmMergeSessionStart(r->host, r->port);
}

typedef struct mmMergeServed {
    sds token;
    long long ms;
} mmMergeServed;

static void mmMergeServedFree(mmMergeServed *m) {
    sdsfree(m->token);
    zfree(m);
}

static void mmMergeServedEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    mmMergeServedFree(dictGetVal(de));
    zfree(de);
}

static dictType mmMergeServedDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsCaseHash,
    .keyCompare = dictSdsKeyCaseCompare,
    .entryDestructor = mmMergeServedEntryFree,
};

/* The last merge session of each peer origin that this node served: its token and its start time. */
static dict *mm_merge_served = NULL;

/* REPLCONF mm-merge <origin>:<token> from a merge session of a peer: keep the token and the start time of the session. */
static void mmClusterMergeSessionStarted(sds origin, const char *token) {
    if (mm_merge_served == NULL) mm_merge_served = dictCreate(&mmMergeServedDictType);
    mmMergeServed *m = zmalloc(sizeof(*m));
    m->token = sdsnew(token);
    m->ms = mstime();
    dictEntry *de = dictFind(mm_merge_served, origin);
    if (de) {
        mmMergeServedFree(dictGetVal(de));
        dictSetVal(mm_merge_served, de, m);
    } else {
        dictAdd(mm_merge_served, sdsdup(origin), m);
    }
}

/* REPLCONF mm-merged <token> from a peer: it merged an RDB of this node from the session with the token. If that session
 * started after the last REPLCONF mm-repair to the peer, the repair of the lost frames is done. */
static void mmClusterMergeConfirmed(sds origin, const char *token) {
    mm_cluster_merges_served++;
    dictEntry *de = mm_merge_served ? dictFind(mm_merge_served, origin) : NULL;
    mmMergeServed *m = de ? dictGetVal(de) : NULL;
    if (m == NULL || strcmp(m->token, token)) return;
    listIter li;
    listNode *ln;
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (!runtime->repair_pending || runtime->peer_origin_id == NULL || strcasecmp(runtime->peer_origin_id, origin) ||
            m->ms < runtime->repair_sent_ms)
            continue;
        runtime->repair_pending = 0;
        serverLog(LL_NOTICE, "Peer %s:%d merged an RDB of this node: the lost frames are repaired.", runtime->host, runtime->port);
    }
    dictDelete(mm_merge_served, origin);
}

/* Confirm a completed merge to the peer that sent the RDB (REPLCONF mm-merged). The confirmation waits for the next link
 * if the link is down. */
static void mmClusterSendMerged(valkeyUpstreamRuntime *runtime) {
    if (runtime->merged_token == NULL || runtime->link_client == NULL) return;
    const char *argv[] = {"REPLCONF", "mm-merged", runtime->merged_token};
    size_t argv_lens[] = {8, 9, sdslen(runtime->merged_token)};
    queueUpstreamForwardCommand(runtime->link_client, 3, argv, argv_lens);
    sdsfree(runtime->merged_token);
    runtime->merged_token = NULL;
}

/* Each second: the peer clusters of multi-master-peers, their slot maps, and the links to the owners of the slots of
 * this node. If multi-master is not active (a replica), there are no links. */
static void mmClusterCron(void) {
    if (!server.cluster_enabled) return;
    replicationMMUpdateActive();
    if (mm_cluster_peers_dirty) mmClusterSyncPeerList();
    listIter li;
    listNode *ln;
    if (!mmClusterActive() && mm_merge) mmMergeSessionFail("multi-master is not active on this node now");
    listRewind(server.mm_peer_clusters, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmPeerCluster *pc = listNodeValue(ln);
        if (!mmClusterActive()) {
            mmPeerClusterCloseConn(pc);
            listEmpty(pc->moved);
            pc->repair = 0;
            continue;
        }
        if (pc->conn && server.unixtime - pc->conn_time > MM_CLUSTER_MAP_TIMEOUT) mmPeerClusterFail(pc, "timeout");
        if (pc->conn || server.unixtime - pc->last_attempt < 1 || server.debug_mm_map_pause) continue;
        if (pc->owner == NULL || pc->refresh || server.unixtime - pc->map_time >= server.mm_cluster_map_interval) mmPeerClusterStartRefresh(pc);
    }
    if (!mmClusterActive()) {
        if (listLength(server.upstream_runtime)) clearUpstreamRuntimeEntries();
        mmClusterSyncedClear();
        return;
    }
    mmClusterSyncTargets();
    mmClusterFirstContact();
    mmClusterRepairStep();
    listRewind(server.upstream_runtime, &li);
    while ((ln = listNext(&li)) != NULL) {
        valkeyUpstreamRuntime *runtime = listNodeValue(ln);
        if (runtime->replay_fullsync_required && upstreamRuntimeLinkIsUp(runtime)) upstreamRuntimeRequestPeerFullResync(runtime);
    }
}

void replicationMMClusterPeersChanged(void) {
    mm_cluster_peers_dirty = 1;
    if (server.cluster_enabled && server.mm_peer_clusters) mmClusterSyncPeerList();
}

sds replicationMMClusterInfo(sds info) {
    if (!server.cluster_enabled) return info;
    info = sdscatprintf(info,
                        "mm_cluster_peer_clusters:%lu\r\n"
                        "mm_cluster_map_refreshes:%llu\r\n"
                        "mm_cluster_moved_rejected:%llu\r\n"
                        "mm_cluster_moved_frames:%llu\r\n"
                        "mm_cluster_moved_lost:%llu\r\n"
                        "mm_cluster_merges:%llu\r\n"
                        "mm_cluster_merge_failures:%llu\r\n"
                        "mm_cluster_merges_served:%llu\r\n"
                        "mm_cluster_synced_origins:%lu\r\n"
                        "mm_cluster_claim_clock:%llu\r\n"
                        "mm_cluster_claim_frozen:%d\r\n"
                        "mm_cluster_unlinks_sent:%llu\r\n"
                        "mm_cluster_unlinks_received:%llu\r\n",
                        server.mm_peer_clusters ? listLength(server.mm_peer_clusters) : 0, server.mm_cluster_map_refreshes,
                        server.mm_cluster_moved_rejected, server.mm_cluster_moved_frames, mm_cluster_moved_lost, mm_cluster_merges,
                        mm_cluster_merge_failures, mm_cluster_merges_served, mm_cluster_synced ? dictSize(mm_cluster_synced) : 0,
                        (unsigned long long)mm_cluster_claim, mmClusterClaimHold(NULL), mm_cluster_unlinks_sent, mm_cluster_unlinks_received);
    if (mm_merge)
        info = sdscatprintf(info, "mm_cluster_merge:peer=%s:%d,state=%s,bytes=%lld\r\n", mm_merge->host, mm_merge->port,
                            mmMergeStateName(mm_merge->state), mm_merge->done);
    else
        info = sdscatprintf(info, "mm_cluster_merge:none\r\n");
    if (server.mm_peer_clusters == NULL) return info;
    unsigned long id = 0;
    listIter li;
    listNode *ln;
    listRewind(server.mm_peer_clusters, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmPeerCluster *pc = listNodeValue(ln);
        int slots = 0;
        for (int slot = 0; pc->owner && slot < CLUSTER_SLOTS; slot++) slots += pc->owner[slot] >= 0;
        unsigned long links = 0;
        listIter ri;
        listNode *rn;
        listRewind(server.upstream_runtime, &ri);
        while ((rn = listNext(&ri)) != NULL) links += ((valkeyUpstreamRuntime *)listNodeValue(rn))->mm_cluster == pc;
        info = sdscatprintf(info, "mm_cluster_peer%lu:seed=%s:%d,state=%s,primaries=%d,slots=%d,links=%lu,waiting_frames=%lu,waiting_min=%llu,map_age=%lld\r\n",
                            id++, pc->seed_host, pc->seed_port, pc->owner == NULL ? "unknown" : (pc->error ? "stale" : "ok"),
                            pc->nodes_count, slots, links, listLength(pc->moved), mmClusterWaitingMin(pc),
                            pc->owner ? (long long)(server.unixtime - pc->map_time) : -1LL);
    }
    return info;
}

/* Put a frame into the local replication stream and send it to the upstreams (in cluster mode: to the owners of its
 * slots in each peer cluster). The call owns frame_argv.
 * The frame enters the local replication stream, so reconnecting peers can PSYNC missed writes. */
static void rreplaySendLocalFrame(robj **frame_argv, int frame_argc, unsigned long long replay_id) {
    replicationFeedReplicas(-1, frame_argv, frame_argc);

    sds frame = encodeRespCommandFromArgv(frame_argv, frame_argc);
    if (frame && server.cluster_enabled) {
        mmClusterRouteLocalFrame(frame_argv, frame_argc, frame, replay_id);
        mmClusterSendWaiting(0);
    } else if (frame)
        fanoutRReplayFrameToUpstreams(frame, replay_id, NULL, 1, NULL);
    if (frame) sdsfree(frame);
    freeOwnedArgvVector(frame_argv, frame_argc);
}

/* Start a batch: the RREPLAY frames of the next commands are kept, and replicationRReplayBatchEnd() sends them
 * as one frame. propagatePendingCommands() uses this for a transaction or a script. */
void replicationRReplayBatchBegin(void) {
    serverAssert(!rreplay_batch.active);
    rreplay_batch.active = 1;
    rreplay_batch.ops = 0;
    rreplay_batch.argc = 0;
}

/* Send the kept commands of a batch. One command goes as a normal frame, more than one as
 * RREPLAY <origin> <dbid> <replay-id> <mvcc-ts> MULTI <n> [<dbid> <mvcc-ts> <argc> <command> [arg ...]] ...
 * The dbid and the clock of the first command are also in the frame header. */
void replicationRReplayBatchEnd(void) {
    serverAssert(rreplay_batch.active);
    rreplay_batch.active = 0;
    if (rreplay_batch.ops == 0) return;
    robj **ops = rreplay_batch.argv;
    int ops_argc = rreplay_batch.argc;
    int multi = rreplay_batch.ops > 1;
    int frame_argc = 5 + (multi ? 2 + ops_argc : ops_argc - 3);
    robj **frame_argv = zmalloc(sizeof(robj *) * frame_argc);
    rreplayFrameHead(frame_argv);
    frame_argv[2] = ops[0];
    incrRefCount(ops[0]);
    frame_argv[3] = createStringObjectFromLongLong((long long)rreplay_batch.replay_id);
    frame_argv[4] = ops[1];
    incrRefCount(ops[1]);
    int j = 5;
    if (multi) {
        frame_argv[j++] = createStringObject("MULTI", 5);
        frame_argv[j++] = createStringObjectFromLongLong(rreplay_batch.ops);
        for (int i = 0; i < ops_argc; i++) frame_argv[j++] = ops[i];
    } else {
        for (int i = 3; i < ops_argc; i++) frame_argv[j++] = ops[i];
        decrRefCount(ops[0]);
        decrRefCount(ops[1]);
        decrRefCount(ops[2]);
    }
    serverAssert(j == frame_argc);
    rreplay_batch.argc = 0;
    rreplay_batch.ops = 0;
    rreplaySendLocalFrame(frame_argv, frame_argc, rreplay_batch.replay_id);
}

/* Encapsulate a locally generated command and send it upstream to the
 * connected primary as an active-active replay frame.
 * In a batch (replicationRReplayBatchBegin()), the command is kept and all commands of the batch use one replay id.
 * In cluster mode a flush is only for the slots of this node: its frame is <FLUSHALL|FLUSHDB> MMSLOTS <ranges>.
 *
 * Format: RREPLAY <origin-uuid> <dbid> <replay-id> <mvcc-ts> <command> [arg ...] */
/* A local FUNCTION RESTORE goes to the peers as its effect, in one batch frame: FUNCTION FLUSH (policy FLUSH), then
 * FUNCTION LOAD REPLACE <code> for each library of the payload. */
static void mmFuncFeedRestore(int dictid, robj **argv, int argc) {
    robj *data = getDecodedObject(argv[2]);
    list *codes = functionsDumpPayloadCodes(objectGetVal(data));
    decrRefCount(data);
    if (codes == NULL) {
        serverLog(LL_WARNING, "MM functions: the payload of a FUNCTION RESTORE is not valid. It does not go to the peers.");
        return;
    }
    robj *policy = argc == 4 ? getDecodedObject(argv[3]) : NULL;
    int flush = policy && !strcasecmp(objectGetVal(policy), "flush");
    if (policy) decrRefCount(policy);
    int own_batch = !rreplay_batch.active;
    if (own_batch) replicationRReplayBatchBegin();
    robj *op[4];
    op[0] = argv[0];
    if (flush) {
        op[1] = createStringObject("FLUSH", 5);
        replicationFeedPrimaryWithRReplay(dictid, op, 2);
        decrRefCount(op[1]);
    }
    listIter li;
    listNode *ln;
    listRewind(codes, &li);
    while ((ln = listNext(&li)) != NULL) {
        op[1] = createStringObject("LOAD", 4);
        op[2] = createStringObject("REPLACE", 7);
        op[3] = createStringObject(listNodeValue(ln), sdslen(listNodeValue(ln)));
        replicationFeedPrimaryWithRReplay(dictid, op, 4);
        for (int j = 1; j < 4; j++) decrRefCount(op[j]);
    }
    if (own_batch) replicationRReplayBatchEnd();
    listRelease(codes);
}

void replicationFeedPrimaryWithRReplay(int dictid, robj **argv, int argc) {
    if (dictid < 0 || argv == NULL || argc <= 0) return;

    struct serverCommand *payload_cmd = lookupCommand(argv, argc);
    robj **payload_argv = argv;
    int payload_argc = argc;
    int payload_owned = 0;

    if (payload_cmd && (payload_cmd->proc == publishCommand || payload_cmd->proc == spublishCommand)) {
        mmPublishOriginate(argv, argc, payload_cmd->proc == spublishCommand);
        return;
    }
    if (payload_cmd && !(payload_cmd->flags & CMD_WRITE)) {
        replicationFeedReplicasMMLocal(dictid, argv, argc);
        return;
    }

    if (payload_cmd && payload_cmd->proc == functionRestoreCommand) {
        mmFuncFeedRestore(dictid, argv, argc);
        return;
    }
    if (payload_cmd && (payload_cmd->proc == functionLoadCommand || payload_cmd->proc == functionFlushCommand)) {
        int load = payload_cmd->proc == functionLoadCommand;
        payload_argc = load ? 4 : 2;
        payload_argv = zmalloc(sizeof(robj *) * payload_argc);
        payload_argv[0] = argv[0];
        payload_argv[1] = argv[1];
        incrRefCount(argv[0]);
        incrRefCount(argv[1]);
        if (load) {
            payload_argv[2] = createStringObject("REPLACE", 7);
            payload_argv[3] = argv[argc - 1];
            incrRefCount(argv[argc - 1]);
        }
        payload_owned = 1;
    }

    if (rreplayCommandIsRiskyRmw(payload_cmd, argv, argc)) {
        const char *canonical_reason = NULL;
        payload_argv = rreplayBuildCanonicalRmwPayload(dictid, payload_cmd, argv, argc, &payload_argc, &canonical_reason);
        if (payload_argv == NULL || payload_argc <= 0) {
            serverLog(LL_WARNING,
                      "Skipping upstream RREPLAY forwarding for risky command '%s': %s",
                      argv[0] ? (char *)objectGetVal(argv[0]) : "?", canonical_reason ? canonical_reason : "unsupported");
            return;
        }
        payload_owned = 1;
        payload_cmd = lookupCommand(payload_argv, payload_argc);
    }

    const char *reason = NULL;
    if (!rreplayCommandIsSupported(payload_cmd, payload_argv, payload_argc, &reason)) {
        serverLog(LL_WARNING,
                  "Skipping upstream RREPLAY forwarding for command '%s': %s",
                  payload_argv[0] ? (char *)objectGetVal(payload_argv[0]) : "?", reason ? reason : "unsupported");
        if (payload_owned) freeOwnedArgvVector(payload_argv, payload_argc);
        return;
    }

    unsigned char own_slots[CLUSTER_SLOTS / 8];
    if (server.cluster_enabled && mvccIsFlushCommand(payload_cmd)) {
        mmClusterOwnSlots(own_slots);
        robj **flush_argv = zmalloc(sizeof(robj *) * 3);
        flush_argv[0] = payload_argv[0];
        incrRefCount(flush_argv[0]);
        flush_argv[1] = createStringObject("MMSLOTS", 7);
        flush_argv[2] = createObject(OBJ_STRING, mmSlotRangesEncode(own_slots));
        if (payload_owned) freeOwnedArgvVector(payload_argv, payload_argc);
        payload_argv = flush_argv;
        payload_argc = 3;
        payload_owned = 1;
    }

    if (rreplay_batch.active && rreplay_batch.ops == 0) rreplay_batch.replay_id = ++server.rreplay_seq;
    unsigned long long replay_id = rreplay_batch.active ? rreplay_batch.replay_id : ++server.rreplay_seq;
    if (replay_id > server.mm_applied_own) server.mm_applied_own = replay_id;
    if (mmClusterActive())
        mmSlotAppliedNoteCommand(server.mm_origin_id, replay_id, payload_argv, payload_argc,
                                 mvccIsFlushCommand(payload_cmd) ? MM_SLOT_NONE : mmCommandSlot(payload_argv, payload_argc, NULL));
    uint64_t mvcc_ts = server.mm_feed_ts ? server.mm_feed_ts : mvccNextLocalClock();
    server.mm_feed_ts = 0;
    char replay_tie_break[CONFIG_RUN_ID_SIZE + 32];
    snprintf(replay_tie_break, sizeof(replay_tie_break), "%s:%llu", server.mm_origin_id, replay_id);
    mvccStampCommandKeys(payload_cmd, payload_argv, payload_argc, dictid, mvcc_ts, replay_tie_break);
    mvccExpireNoteLocalWrite(payload_cmd, payload_argv, payload_argc, dictid, mvcc_ts);
    if (mmFuncIsPayload(payload_cmd)) mmFuncStampLocal(payload_cmd, payload_argv, payload_argc, mvcc_ts, replay_tie_break);
    if (mvccIsFlushCommand(payload_cmd)) {
        int flush_db = payload_cmd->proc == flushallCommand ? -1 : dictid;
        mvccAofFlush(flush_db, mvcc_ts, 0, server.cluster_enabled ? own_slots : NULL, 0);
        mvccApplyFlush(flush_db, mvcc_ts, 0, server.cluster_enabled ? own_slots : NULL);
    }

    if (rreplay_batch.active) {
        rreplayBatchAppend(createStringObjectFromLongLong(dictid));
        rreplayBatchAppend(createStringObjectFromLongLong((long long)mvcc_ts));
        rreplayBatchAppend(createStringObjectFromLongLong(payload_argc));
        for (int j = 0; j < payload_argc; j++) {
            incrRefCount(payload_argv[j]);
            rreplayBatchAppend(payload_argv[j]);
        }
        rreplay_batch.ops++;
        if (payload_owned) freeOwnedArgvVector(payload_argv, payload_argc);
        return;
    }

    int frame_argc = payload_argc + 5;
    robj **frame_argv = zmalloc(sizeof(robj *) * frame_argc);
    rreplayFrameHead(frame_argv);
    frame_argv[2] = createStringObjectFromLongLong(dictid);
    frame_argv[3] = createStringObjectFromLongLong((long long)replay_id);
    frame_argv[4] = createStringObjectFromLongLong((long long)mvcc_ts);
    for (int j = 0; j < payload_argc; j++) {
        frame_argv[j + 5] = payload_argv[j];
        incrRefCount(frame_argv[j + 5]);
    }

    rreplaySendLocalFrame(frame_argv, frame_argc, replay_id);
    if (payload_owned) freeOwnedArgvVector(payload_argv, payload_argc);
}

/* This is a debugging function that gets called when we detect something
 * wrong with the replication protocol: the goal is to peek into the
 * replication backlog and show a few final bytes to make simpler to
 * guess what kind of bug it could be. */
void showLatestBacklog(void) {
    if (server.repl_backlog == NULL) return;
    if (listLength(server.repl_buffer_blocks) == 0) return;
    if (server.hide_user_data_from_log) {
        serverLog(LL_NOTICE,
                  "hide-user-data-from-log is on, skip logging backlog content to avoid spilling user data.");
        return;
    }

    size_t dumplen = 256;
    if (server.repl_backlog->histlen < (long long)dumplen) dumplen = server.repl_backlog->histlen;

    sds dump = sdsempty();
    listNode *node = listLast(server.repl_buffer_blocks);
    while (dumplen) {
        if (node == NULL) break;
        replBufBlock *o = listNodeValue(node);
        size_t thislen = o->used >= dumplen ? dumplen : o->used;
        sds head = sdscatrepr(sdsempty(), o->buf + o->used - thislen, thislen);
        sds tmp = sdscatsds(head, dump);
        sdsfree(dump);
        dump = tmp;
        dumplen -= thislen;
        node = listPrevNode(node);
    }

    /* Finally log such bytes: this is vital debugging info to
     * understand what happened. */
    serverLog(LL_NOTICE, "Latest backlog is: '%s'", dump);
    sdsfree(dump);
}

/* This function is used in order to proxy what we receive from our primary
 * to our sub-replicas. */
#include <ctype.h>
void replicationFeedStreamFromPrimaryStream(char *buf, size_t buflen) {
    /* Debugging: this is handy to see the stream sent from primary
     * to replicas. Disabled with if(0). */
    if (0) {
        if (!server.hide_user_data_from_log) {
            printf("%zu:", buflen);
            for (size_t j = 0; j < buflen; j++) {
                printf("%c", isprint(buf[j]) ? buf[j] : '.');
            }
            printf("\n");
        }
    }

    /* There must be replication backlog if having attached replicas. */
    if (listLength(server.replicas)) serverAssert(server.repl_backlog != NULL);
    if (server.repl_backlog) {
        /* Must install write handler for all replicas first before feeding
         * replication stream. */
        prepareReplicasToWrite();
        feedReplicationBuffer(buf, buflen);
    }
}

/* Proxy what a slot import client applied to our replicas. The proxied
 * stream assumes the replicas are in 'start_dbid' (the db the import client
 * was in before applying it), and leaves them in 'end_dbid'. As a primary we
 * also feed our replicas with our own commands (e.g. our clients' writes and
 * our evictions), so make sure the replicas are in the db the proxied stream
 * expects, and keep track of the db it leaves them in. */
void replicationFeedStreamFromSlotImport(int start_dbid, int end_dbid, char *buf, size_t buflen) {
    /* Only primaries import slots: when we are demoted, the import client is
     * unlinked from its job (see clusterUpdateSlotImportsOnOwnershipChange()). */
    serverAssert(server.primary_host == NULL);

    /* There must be replication backlog if having attached replicas. */
    if (listLength(server.replicas)) serverAssert(server.repl_backlog != NULL);
    if (server.repl_backlog) {
        /* Must install write handler for all replicas first before feeding
         * replication stream. */
        prepareReplicasToWrite();
        replicationFeedSelectDb(start_dbid);
        feedReplicationBuffer(buf, buflen);
        server.replicas_eldb = end_dbid;
    } else if (server.aof_state != AOF_OFF) {
        /* As in replicationFeedReplicas(): without a backlog the offset still
         * advances, since AOF fsyncs (and reply blocking) are tracked by it. */
        server.primary_repl_offset += 1;
    }
}

void replicationFeedMonitors(client *c, list *monitors, int dictid, robj **argv, int argc) {
    /* Fast path to return if the monitors list is empty or the server is in loading. */
    if (monitors == NULL || listLength(monitors) == 0 || server.loading) return;
    listNode *ln;
    listIter li;
    int j;
    sds cmdrepr = sdsnew("+");
    robj *cmdobj;
    struct timeval tv;

    gettimeofday(&tv, NULL);
    cmdrepr = sdscatprintf(cmdrepr, "%ld.%06ld ", (long)tv.tv_sec, (long)tv.tv_usec);
    if (c->flag.script) {
        cmdrepr = sdscatprintf(cmdrepr, "[%d lua] ", dictid);
    } else if (c->flag.unix_socket) {
        cmdrepr = sdscatprintf(cmdrepr, "[%d unix:%s] ", dictid, server.unixsocket);
    } else {
        cmdrepr = sdscatprintf(cmdrepr, "[%d %s] ", dictid, getClientPeerId(c));
    }

    for (j = 0; j < argc; j++) {
        if (clientCommandArgShouldBeRedacted(c, j)) {
            cmdrepr = sdscatrepr(cmdrepr, (char *)objectGetVal(shared.redacted), sdslen(objectGetVal(shared.redacted)));
        } else if (argv[j]->encoding == OBJ_ENCODING_INT) {
            cmdrepr = sdscatprintf(cmdrepr, "\"%ld\"", (long)objectGetVal(argv[j]));
        } else {
            cmdrepr = sdscatrepr(cmdrepr, (char *)objectGetVal(argv[j]), sdslen(objectGetVal(argv[j])));
        }
        if (j != argc - 1) cmdrepr = sdscatlen(cmdrepr, " ", 1);
    }
    cmdrepr = sdscatlen(cmdrepr, "\r\n", 2);
    cmdobj = createObject(OBJ_STRING, cmdrepr);

    listRewind(monitors, &li);
    while ((ln = listNext(&li))) {
        client *monitor = ln->value;
        addReply(monitor, cmdobj);
        updateClientMemUsageAndBucket(monitor);
    }
    decrRefCount(cmdobj);
}

/* Feed the replica 'c' with the replication backlog starting from the
 * specified 'offset' up to the end of the backlog. */
long long addReplyReplicationBacklog(client *c, long long offset) {
    long long skip;

    serverLog(LL_DEBUG, "[PSYNC] Replica request offset: %lld", offset);

    if (server.repl_backlog->histlen == 0) {
        serverLog(LL_DEBUG, "[PSYNC] Backlog history len is zero");
        return 0;
    }

    serverLog(LL_DEBUG, "[PSYNC] Backlog size: %lld", server.repl_backlog_size);
    serverLog(LL_DEBUG, "[PSYNC] First byte: %lld", server.repl_backlog->offset);
    serverLog(LL_DEBUG, "[PSYNC] History len: %lld", server.repl_backlog->histlen);

    /* Compute the amount of bytes we need to discard. */
    skip = offset - server.repl_backlog->offset;
    serverLog(LL_DEBUG, "[PSYNC] Skipping: %lld", skip);

    /* Iterate recorded blocks, quickly search the approximate node. */
    listNode *node = NULL;
    if (raxSize(server.repl_backlog->blocks_index) > 0) {
        uint64_t encoded_offset = htonu64(offset);
        raxIterator ri;
        raxStart(&ri, server.repl_backlog->blocks_index);
        raxSeek(&ri, ">", (unsigned char *)&encoded_offset, sizeof(uint64_t));
        if (raxEOF(&ri)) {
            /* No found, so search from the last recorded node. */
            raxSeek(&ri, "$", NULL, 0);
            raxPrev(&ri);
            node = (listNode *)ri.data;
        } else {
            raxPrev(&ri); /* Skip the sought node. */
            /* We should search from the prev node since the offset of current
             * sought node exceeds searching offset. */
            if (raxPrev(&ri))
                node = (listNode *)ri.data;
            else
                node = server.repl_backlog->ref_repl_buf_node;
        }
        raxStop(&ri);
    } else {
        /* No recorded blocks, just from the start node to search. */
        node = server.repl_backlog->ref_repl_buf_node;
    }

    /* Search the exact node. */
    while (node != NULL) {
        replBufBlock *o = listNodeValue(node);
        if (o->repl_offset + (long long)o->used >= offset) break;
        node = listNextNode(node);
    }
    serverAssert(node != NULL);

    /* Install a writer handler first.*/
    prepareClientToWrite(c);
    /* Setting output buffer of the replica. */
    replBufBlock *o = listNodeValue(node);
    o->refcount++;
    c->repl_data->ref_repl_buf_node = node;
    c->repl_data->ref_block_pos = offset - o->repl_offset;

    return server.repl_backlog->histlen - skip;
}

/* Read one byte from the replication backlog at absolute replication offset.
 * Returns C_OK if the byte exists in backlog history, else C_ERR. */
static int replicationBacklogByteAtOffset(long long offset, unsigned char *out) {
    if (out == NULL || server.repl_backlog == NULL) return C_ERR;
    if (offset < server.repl_backlog->offset) return C_ERR;
    if (offset >= server.repl_backlog->offset + server.repl_backlog->histlen) return C_ERR;

    listNode *node = server.repl_backlog->ref_repl_buf_node;
    while (node != NULL) {
        replBufBlock *o = listNodeValue(node);
        long long block_start = o->repl_offset;
        long long block_end = o->repl_offset + (long long)o->used;
        if (offset >= block_start && offset < block_end) {
            long long pos = offset - block_start;
            *out = (unsigned char)o->buf[pos];
            return C_OK;
        }
        node = listNextNode(node);
    }
    return C_ERR;
}

/* Return the offset to provide as reply to the PSYNC command received
 * from the replica. The returned value is only valid immediately after
 * the BGSAVE process started and before executing any other command
 * from clients. */
long long getPsyncInitialOffset(void) {
    return server.primary_repl_offset;
}

/* Send a FULLRESYNC reply in the specific case of a full resynchronization,
 * as a side effect set up the replica for a full sync in different ways:
 *
 * 1) Remember, into the replica client structure, the replication offset
 *    we sent here, so that if new replicas will later attach to the same
 *    background RDB saving process (by duplicating this client output
 *    buffer), we can get the right offset from this replica.
 * 2) Set the replication state of the replica to WAIT_BGSAVE_END so that
 *    we start accumulating differences from this point.
 * 3) Force the replication stream to re-emit a SELECT statement so
 *    the new replica incremental differences will start selecting the
 *    right database number.
 *
 * Normally this function should be called immediately after a successful
 * BGSAVE for replication was started, or when there is one already in
 * progress that we attached our replica to. */
int replicationSetupReplicaForFullResync(client *replica, long long offset) {
    char buf[128];
    int buflen;

    replica->repl_data->psync_initial_offset = offset;
    replica->repl_data->repl_state = REPLICA_STATE_WAIT_BGSAVE_END;
    /* We are going to accumulate the incremental changes for this
     * replica as well. Set replicas_eldb to -1 in order to force to re-emit
     * a SELECT statement in the replication stream. */
    server.replicas_eldb = -1;

    /* Don't send this reply to replicas that approached us with
     * the old SYNC command. */
    if (!(replica->flag.pre_psync)) {
        buflen = snprintf(buf, sizeof(buf), "+FULLRESYNC %s %lld\r\n", server.replid, offset);
        if (connWrite(replica->conn, buf, buflen) != buflen) {
            freeClientAsync(replica);
            return C_ERR;
        }
    }
    return C_OK;
}

/* This function handles the PSYNC command from the point of view of a
 * primary receiving a request for partial resynchronization.
 *
 * On success return C_OK; otherwise, C_ERR is returned and we proceed
 * with the usual full resync.
 * The requested offset must be at the start of a command in the backlog, else the replica cannot parse the stream. */
int primaryTryPartialResynchronization(client *c, long long psync_offset) {
    long long psync_len;
    char *primary_replid = objectGetVal(c->argv[1]);
    char buf[128];
    int buflen;

    /* Is the replication ID of this primary the same advertised by the wannabe
     * replica via PSYNC? If the replication ID changed this primary has a
     * different replication history, and there is no way to continue.
     *
     * Note that there are two potentially valid replication IDs: the ID1
     * and the ID2. The ID2 however is only valid up to a specific offset. */
    if (strcasecmp(primary_replid, server.replid) &&
        (strcasecmp(primary_replid, server.replid2) || psync_offset > server.second_replid_offset)) {
        /* Replid "?" is used by replicas that want to force a full resync. */
        if (primary_replid[0] != '?') {
            if (strcasecmp(primary_replid, server.replid) && strcasecmp(primary_replid, server.replid2)) {
                serverLog(LL_NOTICE,
                          "Partial resynchronization not accepted: "
                          "Replication ID mismatch (Replica asked for '%s', my "
                          "replication IDs are '%s' and '%s')",
                          primary_replid, server.replid, server.replid2);
            } else {
                serverLog(LL_NOTICE,
                          "Partial resynchronization not accepted: "
                          "Requested offset for second ID was %lld, but I can reply "
                          "up to %lld",
                          psync_offset, server.second_replid_offset);
            }
        } else {
            serverLog(LL_NOTICE, "Full resync requested by replica %s", replicationGetReplicaName(c));
        }
        goto need_full_resync;
    }

    /* We still have the data our replica is asking for? */
    if (!server.repl_backlog || psync_offset < server.repl_backlog->offset ||
        psync_offset > (server.repl_backlog->offset + server.repl_backlog->histlen)) {
        if (!server.repl_backlog) {
            serverLog(LL_NOTICE,
                      "Unable to partial resync with replica %s for lack of backlog (Replica request was: %s:%lld).",
                      replicationGetReplicaName(c), primary_replid, psync_offset);
        } else {
            serverLog(LL_NOTICE,
                      "Unable to partial resync with replica %s for lack of backlog (Replica request was %s:%lld, "
                      "and I can only reply with the range [%lld, %lld]).",
                      replicationGetReplicaName(c), primary_replid, psync_offset, server.repl_backlog->offset,
                      server.repl_backlog->offset + server.repl_backlog->histlen);
        }
        if (psync_offset > server.primary_repl_offset) {
            serverLog(LL_WARNING,
                      "Warning: replica %s tried to PSYNC with an offset (%lld) that is greater than "
                      "the primary replication offset (%lld)",
                      replicationGetReplicaName(c), psync_offset, server.primary_repl_offset);
        }
        goto need_full_resync;
    }

    long long backlog_end = server.repl_backlog->offset + server.repl_backlog->histlen;
    if (psync_offset < backlog_end) {
        unsigned char first_byte = 0;
        if (replicationBacklogByteAtOffset(psync_offset, &first_byte) != C_OK || first_byte != '*') {
            serverLog(LL_NOTICE,
                      "Partial resynchronization not accepted: requested offset %lld is not at a command boundary "
                      "(byte=0x%02x). Forcing full resync.",
                      psync_offset, (unsigned int)first_byte);
            goto need_full_resync;
        }
    }

    /* There are two scenarios that lead to this point. One is that we are able
     * to perform a partial resync with the replica. The second is that the replica
     * is using dual-channel-replication, while loading the snapshot in the background.
     * in both cases:
     * 1) Make sure no IO operations are being performed before changing the client state.
     * 2) Set client state to make it a replica.
     * 3) Inform the client we can continue with +CONTINUE
     * 4) Send the backlog data (from the offset to the end) to the replica. */
    waitForClientIO(c);
    c->flag.replica = 1;
    if (c->repl_data->associated_rdb_client_id && lookupRdbClientByID(c->repl_data->associated_rdb_client_id)) {
        c->repl_data->repl_state = REPLICA_STATE_BG_RDB_LOAD;
        removeReplicaFromPsyncWait(c);
    } else {
        c->repl_data->repl_state = REPLICA_STATE_ONLINE;
    }
    c->repl_data->repl_ack_time = server.unixtime;
    c->repl_data->repl_start_cmd_stream_on_ack = 0;
    listAddNodeTail(server.replicas, c);
    /* We can't use the connection buffers since they are used to accumulate
     * new commands at this stage. But we are sure the socket send buffer is
     * empty so this write will never fail actually. */
    if (c->repl_data->replica_capa & REPLICA_CAPA_PSYNC2) {
        buflen = snprintf(buf, sizeof(buf), "+CONTINUE %s\r\n", server.replid);
    } else {
        buflen = snprintf(buf, sizeof(buf), "+CONTINUE\r\n");
    }
    if (connWrite(c->conn, buf, buflen) != buflen) {
        freeClientAsync(c);
        return C_OK;
    }

    /* Initialize compression after +CONTINUE (plaintext) and before
     * addReplyReplicationBacklog so backlog data goes through the compressed
     * path. The command stream starts here; a dual-channel replica reaches
     * put-online later in REPLICA_STATE_BG_RDB_LOAD, which tells put-online
     * this decision is live and must not be re-made mid-stream. */
    if (replicaEnableCompressionIfNegotiated(c) != C_OK) {
        freeClientAsync(c);
        return C_OK;
    }

    psync_len = addReplyReplicationBacklog(c, psync_offset);
    serverLog(
        LL_NOTICE,
        "Partial resynchronization request from %s accepted. Sending %lld bytes of backlog starting from offset %lld.",
        replicationGetReplicaName(c), psync_len, psync_offset);
    /* Note that we don't need to set the selected DB at server.replicas_eldb
     * to -1 to force the primary to emit SELECT, since the replica already
     * has this state from the previous connection with the primary. */

    refreshGoodReplicasCount();

    /* Fire the replica change modules event. */
    moduleFireServerEvent(VALKEYMODULE_EVENT_REPLICA_CHANGE, VALKEYMODULE_SUBEVENT_REPLICA_CHANGE_ONLINE, NULL);

    return C_OK; /* The caller can return, no full resync needed. */

need_full_resync:
    /* We need a full resync for some reason... Note that we can't
     * reply to PSYNC right now if a full SYNC is needed. The reply
     * must include the primary offset at the time the RDB file we transfer
     * is generated, so we need to delay the reply to that moment. */
    return C_ERR;
}

/* The whole-stream codec a replica receives for a full sync. An EOF-capable
 * replica can be served diskless, so it gets its negotiated wire codec (the
 * strongest that repl-compression permits and it can decode); a replica without
 * EOF can only receive a disk-based sync, so it gets the on-disk rdbcompression
 * codec if it can decode it (a non-EOF replica that cannot is rejected earlier in
 * syncCommand). Cohort grouping, the disk-round attach filter, the in-flight join
 * gate, the diskless-round filter (rdb.c), and the disk-vs-diskless decision all
 * use this, so every path agrees on the codec a given replica actually gets. */
compressionAlgo replSelectFullSyncCompression(int replica_capa) {
    if (replica_capa & REPLICA_CAPA_EOF) return replicaNegotiatedCompressionAlgorithm(replica_capa);
    compressionAlgo disk_algo = rdbStreamCompressionAlgorithm();
    return replicaAcceptsCompressionAlgorithm(replica_capa, disk_algo) ? disk_algo : ALGO_NONE;
}

/* Whether a replica waiting for a full sync belongs to the cohort described by the
 * given requirements, RDB version and codec, i.e. whether it can share that sync.
 * Replicas that don't match are served by a separate one. */
bool isReplicaInCohort(client *replica, int req, int rdbver, compressionAlgo compr) {
    return replica->repl_data->replica_req == req &&
           replicaRdbVersion(replica) == rdbver &&
           replSelectFullSyncCompression(replica->repl_data->replica_capa) == compr;
}

/* Set up every WAIT_BGSAVE_START replica of this cohort for full resync at the
 * given initial offset */
static void setupCohortReplicasForFullResync(int req, int rdbver, compressionAlgo compr, long long offset) {
    listIter li;
    listNode *ln;
    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;
        if (replica->repl_data->repl_state != REPLICA_STATE_WAIT_BGSAVE_START) continue;
        if (!isReplicaInCohort(replica, req, rdbver, compr)) continue;
        replicationSetupReplicaForFullResync(replica, offset);
    }
}

/* Start a BGSAVE for replication goals, which is, selecting the disk or
 * socket target depending on the configuration.
 *
 * The mincapa argument is the bitwise AND among all the replicas capabilities
 * of the replicas waiting for this BGSAVE, so represents the replica capabilities
 * all the replicas support. Can be tested via REPLICA_CAPA_* macros.
 *
 * The rdbver argument is the RDB version to use. It should be calculated based
 * on what the replicas reported using REPLCONF VERSION.
 *
 * Side effect, other than starting a BGSAVE: the replicas in WAIT_START state
 * are handled, by preparing them for a full sync if the BGSAVE was successfully
 * started, or sending them an error and dropping them from the list of replicas.
 *
 * Returns C_OK on success or C_ERR otherwise. */
int startBgsaveForReplication(int mincapa, int req, int rdbver) {
    int socket_target = 0;
    const char *fail_msg = NULL;
    compressionAlgo sync_compression_algo = replSelectFullSyncCompression(mincapa);
    listIter li;
    listNode *ln;

    /* A disk-based sync sends dump.rdb verbatim, so a cohort that needs anything else
     * falls back to diskless, which keeps the file on disk reusable for the cohorts
     * that can be served from it. */
    if ((req & REPLICA_REQ_RDB_MASK) || rdbver != RDB_VERSION ||
        sync_compression_algo != rdbStreamCompressionAlgorithm()) {
        if (!(mincapa & REPLICA_CAPA_EOF)) {
            fail_msg = "Replica without EOF capability can't be served a diskless full sync";
            goto error;
        }
        socket_target = 1;
    } else {
        socket_target = (mincapa & REPLICA_CAPA_EOF) && server.repl_diskless_sync;
    }

    /* Only do rdbSave* when rsiptr is not NULL;
     * otherwise, replica will miss repl-stream-db. */
    rdbSaveInfo rsi, *rsiptr;
    rsiptr = rdbPopulateSaveInfo(&rsi);
    if (!rsiptr) {
        fail_msg = "Replication information not available, can't generate the RDB file right now. Try later.";
        goto error;
    }

    int chosen_save_type = resolveBgsaveType();

    /* Forkless output can only emit an uncompressed RDB, and on a socket also
     * requires the replica to support inline replication.
     * For any cohort it cannot serve, fall back to fork. */
    if (chosen_save_type == RDB_BGSAVE_TYPE_FORKLESS) {
        const char *reason = NULL;
        if (socket_target && (req & REPLICA_REQ_RDB_EXCLUDE_DATA)) {
            server.stat_forkless_fallbacks_exclude_data++;
            reason = "cohort requested an RDB without keyspace data";
        } else if (socket_target && !(mincapa & REPLICA_CAPA_INBAND_REPL)) {
            server.stat_forkless_fallbacks_missing_inband_repl++;
            reason = "replica does not support inline replication";
        } else if (sync_compression_algo != ALGO_NONE) {
            server.stat_forkless_fallbacks_compression++;
            reason = "cohort needs stream compression";
        }
        if (reason != NULL) {
            serverLog(LL_NOTICE, "Falling back to fork-based save for SYNC: %s", reason);
            chosen_save_type = RDB_BGSAVE_TYPE_FORK;
        }
    }

    serverLog(LL_NOTICE, "Starting BGSAVE for SYNC with target: %s using: %s, compression: %s, method: %s",
              (socket_target) ? "replicas sockets" : "disk",
              (req & REPLICA_REQ_RDB_CHANNEL) ? "dual-channel" : "normal sync",
              compressionAlgoName(sync_compression_algo),
              (chosen_save_type == RDB_BGSAVE_TYPE_FORKLESS) ? "forkless" : "fork");

    /* Set up this cohort's replicas for full resync before the save, in one place
     * for every path. A forkless socket save starts at offset -1: the real
     * starting offset is carried in the RDB repl-offset aux field and adopted by
     * the replica after it loads the RDB. On failure the error label unwinds the
     * setup. */
    long long offset =
        (chosen_save_type == RDB_BGSAVE_TYPE_FORKLESS && socket_target) ? -1 : getPsyncInitialOffset();
    setupCohortReplicasForFullResync(req, rdbver, sync_compression_algo, offset);

    /* The RDB snapshot bypasses the durable send limit that caps the
     * replication stream. Drain any offloaded AOF flush first so everything
     * in the snapshot is fsynced before it can reach a replica. A forkless
     * socket sync also carries writes made during the sync; it holds back
     * the RDB EOF marker until those are durable (see forkless.c). */
    if (isPrimaryReplyBlockingEnabled()) {
        flushAppendOnlyFile(1);
        debugServerAssert(atomic_load_explicit(&server.fsynced_reploff_pending, memory_order_relaxed) ==
                          server.primary_repl_offset);
    }

    if (chosen_save_type == RDB_BGSAVE_TYPE_FORKLESS) {
        if (socket_target) {
            if (forklessSaveToSockets(req, rdbver) == C_ERR) {
                fail_msg = "Can't start the forkless process for a diskless full sync";
                goto error;
            }
        } else {
            if (forklessSaveToDisk(server.rdb_filename) == C_ERR) {
                fail_msg = "Can't start the forkless process for a disk-based full sync";
                goto error;
            }
        }
    } else if (socket_target) {
        if (rdbSaveToReplicasSockets(req, rdbver, sync_compression_algo, rsiptr) == C_ERR) {
            fail_msg = "Can't start the child process for a diskless full sync";
            goto error;
        }
    } else {
        /* The forked child reads this global to pick the sync codec. A disk-based
         * sync is only chosen when the wire codec equals the on-disk one, so
         * dump.rdb is written in, and sent verbatim as, that format. */
        server.rdb_child_sync_algo = sync_compression_algo;
        /* Keep the page cache since it'll get used soon */
        if (rdbSaveBackground(req, server.rdb_filename, rsiptr, RDBFLAGS_REPLICATION | RDBFLAGS_KEEP_CACHE) == C_ERR) {
            fail_msg = "Can't start the child process for a disk-based full sync";
            goto error;
        }
    }
    if (server.debug_pause_after_fork) debugPauseProcess();

    /* The save started successfully; force the next replicated command to
     * re-emit a SELECT so the live stream that follows the RDB (whether mirrored
     * into the save COB or served from the shared backlog) is DB-framed and the
     * replica does not desync. */
    server.replicas_eldb = -1;

    /* Remember that dump.rdb was generated for replication so that we can later
     * delete the file if needed. Note that we don't set the flag if the feature is
     * disabled, otherwise it would never be cleared: the file is not deleted. This
     * way if the user enables it later with CONFIG SET, we are fine. */
    if (!socket_target && server.rdb_del_sync_files) RDBGeneratedByReplication = 1;

    return C_OK;

error:
    /* Remove the replicas of this cohort waiting for a full resynchronization from
     * the list of replicas, inform them with an error about what happened, close the
     * connection ASAP. The other cohorts are served by their own rounds. Setup may
     * have already advanced them to WAIT_BGSAVE_END, so clean up both states. */
    serverAssert(fail_msg != NULL);
    serverLog(LL_WARNING, "BGSAVE for replication failed: %s", fail_msg);
    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;

        if (replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_START ||
            replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_END) {
            if (!isReplicaInCohort(replica, req, rdbver, sync_compression_algo)) continue;
            replica->repl_data->repl_state = REPL_STATE_NONE;
            replica->flag.replica = 0;
            listDelNode(server.replicas, ln);
            addReplyError(replica, fail_msg);
            replica->flag.close_after_reply = 1;
        }
    }
    return C_ERR;
}

/* SYNC and PSYNC command implementation. */
void syncCommand(client *c) {
    /* ignore SYNC if already replica or in monitor mode */
    if (c->flag.replica) return;

    initClientReplicationData(c);

    /* Wait for any IO pending operation to finish before changing the client state to replica */
    waitForClientIO(c);

    /* Check if this is a failover request to a replica with the same replid and
     * become a primary if so. */
    if (c->argc > 3 && !strcasecmp(objectGetVal(c->argv[0]), "psync") && !strcasecmp(objectGetVal(c->argv[3]), "failover")) {
        serverLog(LL_NOTICE, "Failover request received for replid %s.", (unsigned char *)objectGetVal(c->argv[1]));
        if (!server.primary_host) {
            addReplyError(c, "PSYNC FAILOVER can't be sent to a master.");
            return;
        }

        if (!strcasecmp(objectGetVal(c->argv[1]), server.replid)) {
            if (server.cluster_enabled) {
                clusterPromoteSelfToPrimary();
            } else {
                replicationUnsetPrimary();
            }
            sds client = catClientInfoShortString(sdsempty(), c, server.hide_user_data_from_log);
            serverLog(LL_NOTICE, "PRIMARY MODE enabled (failover request from '%s')", client);
            sdsfree(client);
        } else {
            addReplyError(c, "PSYNC FAILOVER replid must match my replid.");
            return;
        }
    }

    /* Don't let replicas sync with us while we're failing over */
    if (server.failover_state != NO_FAILOVER) {
        addReplyError(c, "-NOMASTERLINK Can't SYNC while failing over");
        return;
    }

    /* Refuse SYNC requests if we are a replica but the link with our primary
     * is not ok, except in active-replica multi-master mode where peers may
     * need to synchronize while another upstream link is temporarily down. */
    if (!(server.active_replica && server.multi_master) && server.primary_host &&
        server.repl_state != REPL_STATE_CONNECTED) {
        addReplyError(c, "-NOMASTERLINK Can't SYNC while not connected with my master");
        return;
    }

    /* SYNC can't be issued when the server has pending data to send to
     * the client about already issued commands. We need a fresh reply
     * buffer registering the differences between the BGSAVE and the current
     * dataset, so that we can copy to other replicas if needed. A reply held
     * by reply blocking counts too: a replica must have empty buffers. */
    if (clientHasUnsentOutput(c)) {
        addReplyError(c, "SYNC and PSYNC are invalid with pending output");
        return;
    }

    /* Fail sync if replica doesn't support EOF capability but wants a filtered RDB. This is because we force filtered
     * RDB's to be generated over a socket and not through a file to avoid conflicts with the snapshot files. Forcing
     * use of a socket is handled, if needed, in `startBgsaveForReplication`. */
    if (c->repl_data->replica_req & REPLICA_REQ_RDB_MASK && !(c->repl_data->replica_capa & REPLICA_CAPA_EOF)) {
        addReplyError(c, "Filtered replica requires EOF capability");
        return;
    }

    serverLog(LL_NOTICE, "Replica %s asks for synchronization", replicationGetReplicaName(c));
    /* Upgrade incoming replica connection to high priority so that replication
     * command streaming and ACK heartbeats are not delayed by normal client commands. */
    if (connSetPriority(c->conn, true) == C_ERR) {
        serverLog(LL_WARNING, "Failed to upgrade priority for replica connection %d", c->conn->fd);
    }

    /* Try a partial resynchronization if this is a PSYNC command.
     * If it fails, we continue with usual full resynchronization, however
     * when this happens replicationSetupReplicaForFullResync will replied
     * with:
     *
     * +FULLRESYNC <replid> <offset>
     *
     * So the replica knows the new replid and offset to try a PSYNC later
     * if the connection with the primary is lost. */
    if (!strcasecmp(objectGetVal(c->argv[0]), "psync")) {
        long long psync_offset;
        if (getLongLongFromObjectOrReply(c, c->argv[2], &psync_offset, NULL) != C_OK) {
            serverLog(LL_WARNING, "Replica %s asks for synchronization but with a wrong offset",
                      replicationGetReplicaName(c));
            return;
        }

        if (primaryTryPartialResynchronization(c, psync_offset) == C_OK) {
            server.stat_sync_partial_ok++;
            return; /* No full resync needed, return. */
        } else {
            char *primary_replid = objectGetVal(c->argv[1]);

            /* Increment stats for failed PSYNCs, but only if the
             * replid is not "?", as this is used by replicas to force a full
             * resync on purpose when they are not able to partially
             * resync. */
            if (primary_replid[0] != '?') server.stat_sync_partial_err++;
            if (c->repl_data->replica_capa & REPLICA_CAPA_DUAL_CHANNEL) {
                dualChannelServerLog(LL_NOTICE,
                                     "Replica %s is capable of dual channel synchronization, and partial sync "
                                     "isn't possible. "
                                     "Full sync will continue with dedicated RDB channel.",
                                     replicationGetReplicaName(c));
                const char *buf = "+DUALCHANNELSYNC\r\n";
                if (connWrite(c->conn, buf, strlen(buf)) != (int)strlen(buf)) {
                    freeClientAsync(c);
                }
                return;
            }
        }
    } else {
        /* If a replica uses SYNC, we are dealing with an old implementation
         * of the replication protocol (like valkey-cli --replica). Flag the client
         * so that we don't expect to receive REPLCONF ACK feedbacks. */
        c->flag.pre_psync = 1;
    }

    /* Full resynchronization. */

    if (!(c->repl_data->replica_capa & REPLICA_CAPA_EOF) &&
        !replicaAcceptsCompressionAlgorithm(c->repl_data->replica_capa, rdbStreamCompressionAlgorithm())) {
        addReplyError(c, "Replica without EOF capability cannot full sync while rdbcompression uses a whole-stream codec");
        return;
    }

    server.stat_sync_full++;

    /* Set up the replica as one waiting for BGSAVE to start. The following code
     * paths will change the state if we handle the replica differently. */
    c->repl_data->repl_state = REPLICA_STATE_WAIT_BGSAVE_START;
    if (server.repl_disable_tcp_nodelay) anetDisableTcpNoDelay(NULL, c->conn->fd); /* Non critical if it fails. */
    c->repl_data->repldbfd = -1;
    c->flag.replica = 1;
    listAddNodeTail(server.replicas, c);

    /* Create the replication backlog if needed. */
    if (listLength(server.replicas) == 1 && server.repl_backlog == NULL) {
        /* When we create the backlog from scratch, we always use a new
         * replication ID and clear the ID2, since there is no valid
         * past history. */
        changeReplicationId();
        clearReplicationId2();
        createReplicationBacklog();
        serverLog(LL_NOTICE,
                  "Replication backlog created, my new "
                  "replication IDs are '%s' and '%s'",
                  server.replid, server.replid2);
    }

    /* CASE 1: BGSAVE is in progress, with disk target. */
    if (server.rdb_write_target == RDB_WRITE_TARGET_DISK) {
        /* Ok a background save is in progress. Let's check if it is a good
         * one for replication, i.e. if there is another replica that is
         * registering differences since the server forked to save. */
        client *replica;
        listNode *ln;
        listIter li;

        listRewind(server.replicas, &li);
        while ((ln = listNext(&li))) {
            replica = ln->value;
            /* If the client needs a buffer of commands, we can't use
             * a replica without replication buffer. */
            if (replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_END &&
                (!(replica->flag.repl_rdbonly) || (c->flag.repl_rdbonly)))
                break;
        }
        /* To attach this replica, we check that it has at least all the
         * capabilities of the replica that triggered the current BGSAVE and its
         * exact requirements. Compression capabilities are handled separately:
         * a replica may join the in-progress disk-based save only when its own
         * negotiated wire codec equals the codec the save is being written in
         * (server.rdb_child_sync_algo), since the file is sent verbatim. The
         * compression capability bits are masked out of the superset check so
         * that check concerns only the non-compression capabilities. */
        int trigger_capa = ln ? (replica->repl_data->replica_capa & ~REPLICA_CAPA_COMPRESSION_MASK) : 0;
        if (ln && ((c->repl_data->replica_capa & trigger_capa) == trigger_capa) &&
            c->repl_data->replica_req == replica->repl_data->replica_req &&
            replSelectFullSyncCompression(c->repl_data->replica_capa) == server.rdb_child_sync_algo) {
            /* Perfect, the server is already registering differences for
             * another replica. Set the right state, and copy the buffer.
             * We don't copy buffer if clients don't want. */
            if (!c->flag.repl_rdbonly) copyReplicaOutputBuffer(c, replica);
            replicationSetupReplicaForFullResync(c, replica->repl_data->psync_initial_offset);
            serverLog(LL_NOTICE, "Waiting for end of BGSAVE for SYNC");
        } else {
            /* No way, we need to wait for the next BGSAVE in order to
             * register differences. */
            serverLog(LL_NOTICE, "Can't attach the replica to the current BGSAVE. Waiting for next BGSAVE for SYNC");
        }

        /* CASE 2: BGSAVE is in progress, with socket target. */
    } else if (server.rdb_write_target == RDB_WRITE_TARGET_SOCKET) {
        /* There is an RDB child process but it is writing directly to
         * children sockets. We need to wait for the next BGSAVE
         * in order to synchronize. */
        serverLog(LL_NOTICE, "Current BGSAVE has socket target. Waiting for next BGSAVE for SYNC");

        /* CASE 3: There is no BGSAVE is in progress. */
    } else {
        if (server.repl_diskless_sync && (c->repl_data->replica_capa & REPLICA_CAPA_EOF) && server.repl_diskless_sync_delay) {
            /* Diskless replication RDB child is created inside
             * replicationCron() since we want to delay its start a
             * few seconds to wait for more replicas to arrive. */
            serverLog(LL_NOTICE, "Delay next BGSAVE for diskless SYNC");
        } else {
            /* We don't have a BGSAVE in progress, let's start one. Diskless
             * or disk-based mode is determined by replica's capacity. */
            if (!hasActiveChildProcess() && !replicationWaitsForAofRewrite()) {
                startBgsaveForReplication(c->repl_data->replica_capa,
                                          c->repl_data->replica_req,
                                          replicaRdbVersion(c));
            } else {
                serverLog(LL_NOTICE, "No BGSAVE in progress, but another BG operation is active. "
                                     "BGSAVE for replication delayed");
            }
        }
    }
    return;
}

/* Check if there is any other replica waiting dumping RDB finished expect me.
 * This function is useful to judge current dumping RDB can be used for full
 * synchronization or not. */
int anyOtherReplicaWaitRdb(client *except_me) {
    listIter li;
    listNode *ln;

    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;
        if (replica != except_me && replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_END) {
            return 1;
        }
    }
    return 0;
}

void initClientReplicationData(client *c) {
    if (c->repl_data) return;
    c->repl_data = (ClientReplicationData *)zcalloc(sizeof(ClientReplicationData));
}

void freeClientReplicationData(client *c) {
    if (!c->repl_data) return;
    serverAssert(!clientHasPendingIO(c));
    if (c->repl_data->repl_compression) {
        replicaCompressionState *compression = c->repl_data->repl_compression;
        streamCompressorFree(&compression->compressor);
        sdsfree(compression->out_buf);
        zfree(compression);
    }
    freeReplicaReferencedReplBuffer(c);
    /* Primary/replica cleanup Case 1:
     * we lost the connection with a replica. */
    if (c->flag.replica) {
        /* If there is no any other replica waiting dumping RDB finished, the
         * current child process need not continue to dump RDB, then we kill it.
         * So child process won't use more memory, and we also can fork a new
         * child process asap to dump rdb for next full synchronization or bgsave.
         * But we also need to check if users enable 'save' RDB, if enable, we
         * should not remove directly since that means RDB is important for users
         * to keep data safe and we may delay configured 'save' for full sync. */
        if (server.saveparamslen == 0 && c->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_END &&
            server.child_type == CHILD_TYPE_RDB && server.rdb_write_target == RDB_WRITE_TARGET_DISK &&
            anyOtherReplicaWaitRdb(c) == 0) {
            serverLog(LL_NOTICE, "Background saving, persistence disabled, last replica dropped, killing fork child.");
            killRDBChild();
        }
        if (c->repl_data->repl_state == REPLICA_STATE_SEND_BULK) {
            if (c->repl_data->repldbfd != -1) close(c->repl_data->repldbfd);
            if (c->repl_data->replpreamble) sdsfree(c->repl_data->replpreamble);
        }
        list *l = (c->flag.monitor) ? server.monitors : server.replicas;
        listNode *ln = listSearchKey(l, c);
        serverAssert(ln != NULL);
        listDelNode(l, ln);
        /* We need to remember the time when we started to have zero
         * attached replicas, as after some time we'll free the replication
         * backlog. */
        if (getClientType(c) == CLIENT_TYPE_REPLICA && listLength(server.replicas) == 0)
            server.repl_no_replicas_since = server.unixtime;
        refreshGoodReplicasCount();
        /* Fire the replica change modules event. */
        if (c->repl_data->repl_state == REPLICA_STATE_ONLINE)
            moduleFireServerEvent(VALKEYMODULE_EVENT_REPLICA_CHANGE, VALKEYMODULE_SUBEVENT_REPLICA_CHANGE_OFFLINE,
                                  NULL);
    }
    if (c->flag.primary) replicationHandlePrimaryDisconnection();
    sdsfree(c->repl_data->replica_addr);
    sdsfree(c->repl_data->replica_uuid);
    sdsfree(c->repl_data->replica_nodeid);
    zfree(c->repl_data);
    c->repl_data = NULL;
}

/* REPLCONF <option> <value> <option> <value> ...
 * This command is used by a replica in order to configure the replication
 * process before starting it with the SYNC command.
 * This command is also used by a primary in order to get the replication
 * offset from a replica.
 *
 * Currently we support these options:
 *
 * - listening-port <port>
 * - ip-address <ip>
 * What is the listening ip and port of the Replica instance, so that
 * the primary can accurately lists replicas and their listening ports in the
 * INFO output.
 *
 * - uuid <uuid>
 * Replica identity used by active-active replication extensions.
 *
 * - capa <eof|psync2|dual-channel|skip-rdb-checksum|lz4|zstd|inband-repl|rreplay-peer>
 * What is the capabilities of this instance.
 * eof: supports EOF-style RDB transfer for diskless replication.
 * psync2: supports PSYNC v2, so understands +CONTINUE <new repl ID>.
 * dual-channel: supports full sync using rdb channel.
 * skip-rdb-checksum: supports skipping RDB checksum calculations during diskless sync using
 *                    a connection that has integrity checks (such as TLS).
 * lz4: accepts LZ4 streaming-compressed replication payloads.
 * zstd: accepts Zstd streaming-compressed replication payloads.
 * inband-repl: supports RDB_OPCODE_UPDATE for inline replication during forkless sync;
 *              replicas configured for swapdb loading or with a module that does not
 *              handle forkless operations do not advertise it.
 *
 * - ack <offset> [fack <aofofs>]
 * Replica informs the primary the amount of replication stream that it
 * processed so far, and optionally the replication offset fsynced to the AOF file.
 * This special pattern doesn't reply to the caller.
 *
 * - getack <dummy>
 * Unlike other subcommands, this is used by primary to get the replication
 * offset from a replica.
 *
 * - rdb-only <0|1>
 * Only wants RDB snapshot without replication buffer.
 *
 * - rdb-filter-only <include-filters>
 * Define "include" filters for the RDB snapshot. Currently we only support
 * a single include filter: "functions". Passing an empty string "" will
 * result in an empty RDB.
 *
 * - version <major.minor.patch>
 * The replica reports its version.
 *
 * - rdb-channel <1|0>
 * Used to identify the client as a replica's rdb connection in a dual channel
 * sync session.
 *
 * - set-rdb-client-id <client-id>
 * Used to identify the current replica main channel with existing rdb-connection
 * with the given id.
 *
 * - set-cluster-node-id <node-id>
 * Used to inform the primary of the node-id of the replica in cluster mode.
 * */
void replconfCommand(client *c) {
    int j;

    if ((c->argc % 2) == 0) {
        /* Number of arguments must be odd to make sure that every
         * option has a corresponding value. */
        addReplyErrorObject(c, shared.syntaxerr);
        return;
    }

    initClientReplicationData(c);

    /* Process every option-value pair. */
    for (j = 1; j < c->argc; j += 2) {
        if (!strcasecmp(objectGetVal(c->argv[j]), "listening-port")) {
            long port;

            if ((getLongFromObjectOrReply(c, c->argv[j + 1], &port, NULL) != C_OK)) return;
            c->repl_data->replica_listening_port = port;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "ip-address")) {
            sds addr = objectGetVal(c->argv[j + 1]);
            if (sdslen(addr) < NET_HOST_STR_LEN) {
                if (c->repl_data->replica_addr) sdsfree(c->repl_data->replica_addr);
                c->repl_data->replica_addr = sdsdup(addr);
            } else {
                addReplyErrorFormat(c,
                                    "REPLCONF ip-address provided by "
                                    "replica instance is too long: %zd bytes",
                                    sdslen(addr));
                return;
            }
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-clock")) {
            if (!server.active_replica || !server.multi_master || !clientIsRReplayPeerLink(c) ||
                c->repl_data->replica_uuid == NULL) {
                addReplyError(c, "REPLCONF mm-clock is valid only on a multi-master peer link");
                return;
            }
            if (mmOriginProgressHeartbeat(c, objectGetVal(c->argv[j + 1])) != C_OK) {
                addReplyError(c, "Invalid REPLCONF mm-clock value");
                return;
            }
            addReplyStatusFormat(c, "MMORIGIN %s", server.mm_origin_id);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-waiting")) {
            long long waiting;
            if (!server.cluster_enabled || !server.active_replica || !server.multi_master || !clientIsRReplayPeerLink(c) ||
                c->repl_data->replica_uuid == NULL) {
                addReplyError(c, "REPLCONF mm-waiting is valid only on a multi-master peer link in cluster mode");
                return;
            }
            if (getLongLongFromObject(c->argv[j + 1], &waiting) != C_OK || waiting < 0) {
                addReplyError(c, "Invalid REPLCONF mm-waiting value");
                return;
            }
            mmOriginProgressLookup(c->repl_data->replica_uuid, 1)->peer_waiting = (unsigned long long)waiting;
            addReply(c, shared.ok);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-hold")) {
            long long ttl, hops;
            if (!server.active_replica || !server.multi_master || !clientIsRReplayPeerLink(c)) {
                addReplyError(c, "REPLCONF mm-hold is valid only on a multi-master peer link");
                return;
            }
            sds v = objectGetVal(c->argv[j + 1]);
            if (mmFlowParse(v, sdslen(v), &ttl, &hops) != C_OK) {
                addReplyError(c, "Invalid REPLCONF mm-hold value");
                return;
            }
            mmFlowReceive(ttl, hops, c->repl_data->replica_uuid);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-wallclock")) {
            long long t0;
            if (!server.active_replica || !server.multi_master || !clientIsRReplayPeerLink(c)) {
                addReplyError(c, "REPLCONF mm-wallclock is valid only on a multi-master peer link");
                return;
            }
            if (getLongLongFromObject(c->argv[j + 1], &t0) != C_OK || t0 <= 0) {
                addReplyError(c, "Invalid REPLCONF mm-wallclock value");
                return;
            }
            addReplyStatusFormat(c, "MMWALLCLOCK %lld %lld", t0, ustime());
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-cover")) {
            if (c->flag.primary) {
                c->flag.skip_stream_proxy = 1;
                if (server.active_replica && server.multi_master) mmCoverClaimReceive(objectGetVal(c->argv[j + 1]), 1);
                return;
            }
            if (!server.active_replica || !server.multi_master || !clientIsRReplayPeerLink(c) ||
                c->repl_data->replica_uuid == NULL) {
                addReplyError(c, "REPLCONF mm-cover is valid only on a multi-master peer link or in the replication stream");
                return;
            }
            if (mmCoverClaimReceive(objectGetVal(c->argv[j + 1]), 0) != C_OK) {
                addReplyError(c, "Invalid REPLCONF mm-cover value");
                return;
            }
            addReply(c, shared.ok);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-boot")) {
            if (!server.active_replica || !server.multi_master || !clientIsRReplayPeerLink(c) ||
                c->repl_data->replica_uuid == NULL) {
                addReplyError(c, "REPLCONF mm-boot is valid only on a multi-master peer link");
                return;
            }
            if (mmOriginProgressBoot(c, objectGetVal(c->argv[j + 1])) != C_OK) {
                addReplyError(c, "Invalid REPLCONF mm-boot value");
                return;
            }
            addReply(c, shared.ok);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-links")) {
            if (!server.active_replica || !server.multi_master || !clientIsRReplayPeerLink(c) ||
                c->repl_data->replica_uuid == NULL) {
                addReplyError(c, "REPLCONF mm-links is valid only on a multi-master peer link");
                return;
            }
            sds reply = mmLinkStateHeartbeat(c, objectGetVal(c->argv[j + 1]));
            if (reply == NULL) {
                addReplyError(c, "Invalid REPLCONF mm-links value");
                return;
            }
            addReplyStatusLength(c, reply, sdslen(reply));
            sdsfree(reply);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-mesh")) {
            if (!server.active_replica || !server.multi_master || !clientIsRReplayPeerLink(c) ||
                c->repl_data->replica_uuid == NULL) {
                addReplyError(c, "REPLCONF mm-mesh is valid only on a multi-master peer link");
                return;
            }
            sds reply = mmMeshHeartbeat(c, objectGetVal(c->argv[j + 1]));
            if (reply == NULL) {
                addReplyError(c, "Invalid REPLCONF mm-mesh value");
                return;
            }
            addReplyStatusLength(c, reply, sdslen(reply));
            sdsfree(reply);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-unlink")) {
            unsigned long long claim = 0;
            sds v = objectGetVal(c->argv[j + 1]);
            if (!mmClusterActive() || !clientIsRReplayPeerLink(c) || c->repl_data->replica_uuid == NULL ||
                !string2ull(v, sdslen(v), &claim)) {
                addReplyError(c, "REPLCONF mm-unlink is valid only on a multi-master peer link in cluster mode");
                return;
            }
            mmClusterUnlinkReceive(c->repl_data->replica_uuid, claim);
            addReplyStatus(c, "MMUNLINKED");
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-moved")) {
            long long moved_id = 0;
            if (!server.cluster_enabled || !clientIsRReplayPeerLink(c) || getLongLongFromObject(c->argv[j + 1], &moved_id) != C_OK ||
                moved_id <= 0) {
                addReplyError(c, "REPLCONF mm-moved is valid only on a multi-master peer link in cluster mode");
                return;
            }
            c->repl_data->mm_moved_id = (unsigned long long)moved_id;
            addReply(c, shared.ok);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-repair")) {
            sds addr = objectGetVal(c->argv[j + 1]);
            char *colon = strrchr(addr, ':');
            long long port = 0;
            if (!mmClusterActive() || !clientIsRReplayPeerLink(c) || c->repl_data->replica_uuid == NULL || colon == NULL ||
                colon == addr || !string2ll(colon + 1, strlen(colon + 1), &port) || port <= 0 || port > 65535) {
                addReplyError(c, "REPLCONF mm-repair <host>:<port> is valid only on a multi-master peer link in cluster mode");
                return;
            }
            sds host = sdsnewlen(addr, colon - addr);
            char peer_ip[NET_IP_STR_LEN];
            if (addressIsWildcard(host) && connAddrPeerName(c->conn, peer_ip, sizeof(peer_ip), NULL) != -1) {
                sdsfree(host);
                host = sdsnew(peer_ip);
            }
            mmRepairRequestAdd(host, (int)port, c->repl_data->replica_uuid, 0);
            sdsfree(host);
            addReply(c, shared.ok);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-owner-proxy")) {
            c->flag.mm_owner_proxy = 1;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-merge")) {
            sds value = objectGetVal(c->argv[j + 1]);
            sds origin = sdslen(value) > CONFIG_RUN_ID_SIZE + 1 && value[CONFIG_RUN_ID_SIZE] == ':' ? sdsnewlen(value, CONFIG_RUN_ID_SIZE) : NULL;
            if (!mmClusterActive() || origin == NULL || !isValidReplicationUUID(origin)) {
                sdsfree(origin);
                addReplyError(c, "REPLCONF mm-merge <origin-id>:<token> is valid only on a multi-master primary in cluster mode");
                return;
            }
            mmClusterMergeSessionStarted(origin, value + CONFIG_RUN_ID_SIZE + 1);
            sdsfree(origin);
            c->flag.repl_rdbonly = 1;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-origin")) {
            if (!mmClusterActive() || !clientIsRReplayPeerLink(c)) {
                addReplyError(c, "REPLCONF mm-origin is valid only on a multi-master peer link in cluster mode");
                return;
            }
            addReplyStatusFormat(c, "MMORIGIN %s", server.mm_origin_id);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-merged")) {
            if (!mmClusterActive() || !clientIsRReplayPeerLink(c) || c->repl_data->replica_uuid == NULL) {
                addReplyError(c, "REPLCONF mm-merged is valid only on a multi-master peer link in cluster mode");
                return;
            }
            mmClusterMergeConfirmed(c->repl_data->replica_uuid, objectGetVal(c->argv[j + 1]));
            addReply(c, shared.ok);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "mm-digest")) {
            if (!server.active_replica || !server.multi_master || !clientIsRReplayPeerLink(c) ||
                c->repl_data->replica_uuid == NULL) {
                addReplyError(c, "REPLCONF mm-digest is valid only on a multi-master peer link");
                return;
            }
            int repair = mmDigestHeartbeat(c, objectGetVal(c->argv[j + 1]));
            if (repair < 0) {
                addReplyError(c, "Invalid REPLCONF mm-digest value");
                return;
            }
            if (repair)
                addReplyStatus(c, "MMREPAIR");
            else if (mmDigestLinkDiverged(c))
                addReplyStatus(c, "MMDIVERGED");
            else
                addReply(c, shared.ok);
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "uuid")) {
            sds uuid = objectGetVal(c->argv[j + 1]);
            if (!isValidReplicationUUID(uuid)) {
                addReplyErrorFormat(c,
                                    "REPLCONF uuid must be %d hexadecimal bytes",
                                    CONFIG_RUN_ID_SIZE);
                return;
            }
            if (c->repl_data->replica_uuid) sdsfree(c->repl_data->replica_uuid);
            c->repl_data->replica_uuid = sdsdup(uuid);
            if (!strcasecmp(uuid, server.mm_origin_id)) replicationOriginIdConflict(c);
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "capa")) {
            /* Ignore capabilities not understood by this primary. */
            if (!strcasecmp(objectGetVal(c->argv[j + 1]), "eof"))
                c->repl_data->replica_capa |= REPLICA_CAPA_EOF;
            else if (!strcasecmp(objectGetVal(c->argv[j + 1]), "psync2"))
                c->repl_data->replica_capa |= REPLICA_CAPA_PSYNC2;
            else if (!strcasecmp(objectGetVal(c->argv[j + 1]), "dual-channel") && server.dual_channel_replication) {
                /* If dual-channel is disable on this primary, treat this command as unrecognized
                 * replconf option. */
                if (server.repl_diskless_sync) {
                    c->repl_data->replica_capa |= REPLICA_CAPA_DUAL_CHANNEL;
                } else {
                    /* repl-diskless-sync is disabled, unable to use the dual channel replication,
                     * print a log so that user will get to know that they are missing something. */
                    serverLog(LL_NOTICE, "Dual channel capability ignored: repl-diskless-sync disabled");
                }
            } else if (!strcasecmp(objectGetVal(c->argv[j + 1]), REPLICA_CAPA_SKIP_RDB_CHECKSUM_STR))
                c->repl_data->replica_capa |= REPLICA_CAPA_SKIP_RDB_CHECKSUM;
            /* "lz4": the replica accepts LZ4 streaming-compressed replication payloads. */
            else if (!strcasecmp(objectGetVal(c->argv[j + 1]), REPLICA_CAPA_LZ4_STR))
                c->repl_data->replica_capa |= REPLICA_CAPA_LZ4;
            /* "zstd": the replica accepts Zstd streaming-compressed replication payloads. */
            else if (!strcasecmp(objectGetVal(c->argv[j + 1]), REPLICA_CAPA_ZSTD_STR))
                c->repl_data->replica_capa |= REPLICA_CAPA_ZSTD;
            else if (!strcasecmp(objectGetVal(c->argv[j + 1]), REPLICA_CAPA_INBAND_REPL_STR))
                c->repl_data->replica_capa |= REPLICA_CAPA_INBAND_REPL;
            else if (!strcasecmp(objectGetVal(c->argv[j + 1]), REPLICA_CAPA_RREPLAY_PEER_STR))
                c->repl_data->replica_capa |= REPLICA_CAPA_RREPLAY_PEER;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "ack")) {
            /* REPLCONF ACK is used by replica to inform the primary the amount
             * of replication stream that it processed so far. It is an
             * internal only command that normal clients should never use. */
            long long offset;

            if (!c->flag.replica) return;
            if ((getLongLongFromObject(c->argv[j + 1], &offset) != C_OK)) return;
            if (offset > c->repl_data->repl_ack_off) c->repl_data->repl_ack_off = offset;
            if (c->argc > j + 3 && !strcasecmp(objectGetVal(c->argv[j + 2]), "fack")) {
                if ((getLongLongFromObject(c->argv[j + 3], &offset) != C_OK)) return;
                if (offset > c->repl_data->repl_aof_off) c->repl_data->repl_aof_off = offset;
            }
            c->repl_data->repl_ack_time = server.unixtime;
            /* If this was a diskless replication, we need to really put
             * the replica online when the first ACK is received (which
             * confirms replica is online and ready to get more data). This
             * allows for simpler and less CPU intensive EOF detection
             * when streaming RDB files.
             * There's a chance the ACK got to us before we detected that the
             * bgsave is done (since that depends on cron ticks), so run a
             * quick check first (instead of waiting for the next ACK. */
            if (server.child_type == CHILD_TYPE_RDB && c->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_END)
                checkChildrenDone();
            if (c->repl_data->repl_start_cmd_stream_on_ack && c->repl_data->repl_state == REPLICA_STATE_ONLINE) {
                replicaStartCommandStream(c);
            }
            if (c->repl_data->repl_state == REPLICA_STATE_BG_RDB_LOAD) {
                if (!replicaPutOnline(c)) freeClientAsync(c);
            }
            /* Note: this command does not reply anything! */
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "getack")) {
            /* REPLCONF GETACK is used in order to request an ACK ASAP
             * to the replica. */
            if (server.primary_host && server.primary) replicationSendAck();
            return;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "rdb-only")) {
            /* REPLCONF RDB-ONLY is used to identify the client only wants
             * RDB snapshot without replication buffer. */
            long rdb_only = 0;
            if (getRangeLongFromObjectOrReply(c, c->argv[j + 1], 0, 1, &rdb_only, NULL) != C_OK) return;
            if (rdb_only == 1)
                c->flag.repl_rdbonly = 1;
            else
                c->flag.repl_rdbonly = 0;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "rdb-filter-only")) {
            /* REPLCONFG RDB-FILTER-ONLY is used to define "include" filters
             * for the RDB snapshot. Currently we only support a single
             * include filter: "functions". In the future we may want to add
             * other filters like key patterns, key types, non-volatile, module
             * aux fields, ...
             * We might want to add the complementing "RDB-FILTER-EXCLUDE" to
             * filter out certain data. */
            int filter_count, i;
            sds *filters;
            if (!(filters = sdssplitargs(objectGetVal(c->argv[j + 1]), &filter_count))) {
                addReplyError(c, "Missing rdb-filter-only values");
                return;
            }
            /* By default filter out all parts of the rdb */
            c->repl_data->replica_req |= REPLICA_REQ_RDB_EXCLUDE_DATA;
            c->repl_data->replica_req |= REPLICA_REQ_RDB_EXCLUDE_FUNCTIONS;
            for (i = 0; i < filter_count; i++) {
                if (!strcasecmp(filters[i], "functions"))
                    c->repl_data->replica_req &= ~REPLICA_REQ_RDB_EXCLUDE_FUNCTIONS;
                else {
                    addReplyErrorFormat(c, "Unsupported rdb-filter-only option: %s", (char *)filters[i]);
                    sdsfreesplitres(filters, filter_count);
                    return;
                }
            }
            sdsfreesplitres(filters, filter_count);
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "version")) {
            /* REPLCONF VERSION x.y.z */
            int version = version2num(objectGetVal(c->argv[j + 1]));
            if (version >= 0) {
                c->repl_data->replica_version = version;
            } else {
                addReplyErrorFormat(c, "Unrecognized version format: %s", (char *)objectGetVal(c->argv[j + 1]));
                return;
            }
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "rdb-channel")) {
            long start_with_offset = 0;
            if (getRangeLongFromObjectOrReply(c, c->argv[j + 1], 0, 1, &start_with_offset, NULL) != C_OK) {
                return;
            }
            if (start_with_offset == 1) {
                c->flag.repl_rdb_channel = 1;
                c->repl_data->replica_req |= REPLICA_REQ_RDB_CHANNEL;
            } else {
                c->flag.repl_rdb_channel = 0;
                c->repl_data->replica_req &= ~REPLICA_REQ_RDB_CHANNEL;
            }
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "set-rdb-client-id")) {
            /* REPLCONF identify <client-id> is used to identify the current replica main channel with existing
             * rdb-connection with the given id. */
            long long client_id = 0;
            if (getLongLongFromObjectOrReply(c, c->argv[j + 1], &client_id, NULL) != C_OK) {
                return;
            }
            if (!lookupRdbClientByID(client_id)) {
                addReplyErrorFormat(c, "Unrecognized RDB client id %lld", client_id);
                return;
            }
            c->repl_data->associated_rdb_client_id = (uint64_t)client_id;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "set-cluster-node-id")) {
            /* REPLCONF SET-CLUSTER-NODE-ID <node-id> */
            if (!server.cluster_enabled) {
                addReplyError(c, "This instance has cluster support disabled");
                return;
            }

            clusterNode *n = clusterLookupNode(objectGetVal(c->argv[j + 1]), sdslen(objectGetVal(c->argv[j + 1])));
            if (!n) {
                addReplyErrorFormat(c, "Unknown node %s", (char *)objectGetVal(c->argv[j + 1]));
                return;
            }

            if (c->repl_data->replica_nodeid) sdsfree(c->repl_data->replica_nodeid);
            c->repl_data->replica_nodeid = sdsdup(objectGetVal(c->argv[j + 1]));
        } else {
            addReplyErrorFormat(c, "Unrecognized REPLCONF option: %s", (char *)objectGetVal(c->argv[j]));
            return;
        }
    }
    addReply(c, shared.ok);
}


/* Return 1 if the payload command of an RREPLAY frame can be replayed. Else log the reason and return 0. */
static int rreplayPayloadIsValid(struct serverCommand *payload_cmd, robj **payload_argv, int payload_argc) {
    const char *unsupported_reason = NULL;
    if (!rreplayCommandIsSupported(payload_cmd, payload_argv, payload_argc, &unsupported_reason)) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: command '%s' rejected: %s",
                  payload_cmd->fullname, unsupported_reason ? unsupported_reason : "unsupported");
        return 0;
    }

    if (payload_cmd->proc == multiCommand || payload_cmd->proc == execCommand || payload_cmd->proc == discardCommand ||
        payload_cmd->proc == watchCommand || payload_cmd->proc == unwatchCommand || payload_cmd->proc == evalCommand ||
        payload_cmd->proc == evalShaCommand || payload_cmd->proc == fcallCommand || payload_cmd->proc == fcallroCommand) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: command '%s' is not supported in replay", payload_cmd->fullname);
        return 0;
    }
    return 1;
}

/* XSETID of a peer: applied, as XSETID <key> <id>, only if it raises the last ID of the local stream. Thus the last ID
 * is the highest of the nodes. The other XSETID options are local stream metadata.
 * An XSETID that is older than the last write of the full key (the reset clock) is lost, as an older element write.
 * An XSETID that does not raise the last ID still gives its clock to the key (*stamp is 1), as on the origin. */
static robj **mvccBuildStreamSetIdPayload(robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break, int *stamp, int *out_argc) {
    *stamp = 0;
    if (argc < 3) return NULL;
    robj *o = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(argv[1]));
    if (o == NULL || o->type != OBJ_STREAM) return NULL;
    mvccKeyElems *e = mvccGetKeyElems(dbid, argv[1], 0);
    mvccClock reset = e ? e->reset : (mvccClock){mvccGetKeyClock(dbid, argv[1]), mvccGetKeyTieBreak(dbid, argv[1])};
    if (ts > 0 && !mvccClockIsNewer(ts, tie_break, &reset)) return NULL;
    robj *dec = getDecodedObject(argv[2]);
    streamID id;
    int ok = streamGenericParseIDOrReply(NULL, dec, &id, 0, 1, NULL) == C_OK;
    decrRefCount(dec);
    stream *st = objectGetVal(o);
    if (!ok) return NULL;
    if (streamCompareID(&id, &st->last_id) <= 0) {
        *stamp = 1;
        return NULL;
    }
    robj **out = mvccArgv(3, "XSETID", argv[1]);
    out[2] = createObject(OBJ_STRING, createStreamIDString(&id));
    *out_argc = 3;
    return out;
}

/* A key with a TTL and a write that is newer than the expire (mmExpireClock()): the key expired before that write. A node
 * that applies the write after the expire deletes the key first, so here the expire is a delete at the clock of the
 * expire: the elements and the value that are older than it go, the newer ones stay, and the TTL goes if the TTL write
 * is older (mvccApplyOldKeyDelete()). This occurs when a TTL write arrives after newer writes of other nodes, or when
 * the clock of a local write is after the TTL that the write did not see expired. The key is not expired by the time
 * of the command during this change. Return 1 if the key had such a write. */
static int mvccExpireBeforeNewerWrite(int dbid, robj *keyobj) {
    serverDb *db = createDatabaseIfNeeded(dbid);
    robj *o = dbFind(db, objectGetVal(keyobj));
    long long when = o ? getExpire(db, keyobj) : -1;
    if (when == -1) return 0;
    uint64_t ts = mmExpireClock(when);
    mvccKeyElems *e = mvccGetKeyElems(dbid, keyobj, 0);
    if (e == NULL || e->value.ts <= ts) return 0;
    mstime_t snapshot = server.cmd_time_snapshot;
    server.cmd_time_snapshot = when;
    if (o->type == OBJ_STRING) {
        replicationMVCCKeyExpired(dbid, keyobj, when);
        if (!mvccClockIsNewer(e->meta.ts, e->meta.tie_break, &(mvccClock){ts, ""})) {
            mvccExecLocal(dbid, mvccArgv(2, "PERSIST", keyobj), 2);
            mvccClockSet(&e->meta, ts, "");
            e->expire = -1;
        }
    } else {
        mvccApplyOldKeyDelete(dbid, keyobj, ts, "");
    }
    server.cmd_time_snapshot = snapshot;
    notifyKeyspaceEvent(NOTIFY_EXPIRED, "expired", keyobj, dbid);
    server.stat_expiredkeys++;
    server.mm_expire_split++;
    return 1;
}

/* After a write: apply mvccExpireBeforeNewerWrite() to each key of the write. */
static void mvccExpireBeforeNewerWrites(struct serverCommand *cmd, robj **argv, int argc, int dbid) {
    if (cmd == NULL || dbid < 0 || !server.multi_master) return;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        mvccExpireBeforeNewerWrite(dbid, argv[pos]);
    }
    getKeysFreeResult(&result);
}

typedef struct mmExpirePending {
    int dbid;
    robj *key;
    long long ttl; /* -1: expire the key before the write. Else the TTL of the TTL register to give to the key. */
} mmExpirePending;

/* Return the TTL of the TTL register of a key that has no TTL (mvccApplyKeyTTLRegister()), or -1: a TTL write of another
 * node that no delete or expire came after, and that is not expired now. */
static long long mvccKeyTTLRegisterMissing(int dbid, robj *key) {
    mvccKeyElems *e = mvccGetKeyElems(dbid, key, 0);
    if (e == NULL || e->expire == MVCC_EXPIRE_UNKNOWN || e->expire == -1 || timestampIsExpired(e->expire)) return -1;
    return e->expire;
}

/* A local write of a key with a TTL got a clock after the expire (the time of the command was not after the TTL, the
 * clock was). The key goes to server.mm_expire_pending: at the end of the execution unit, after the frame of the write
 * went out, replicationMMExpirePendingRun() applies the expire before the write, as each other node does. A local write
 * that leaves a key without a TTL while the TTL register of the key has one (a write that makes the key after a TTL write
 * of another node) gives the key that TTL at the end of the execution unit, as each other node does when it applies the
 * write (mvccApplyKeyTTLRegister()). */
static void mvccExpireNoteLocalWrite(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts) {
    if (cmd == NULL || dbid < 0 || server.rreplay_exec_depth > 0) return;
    serverDb *db = createDatabaseIfNeeded(dbid);
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        if (dbFind(db, objectGetVal(argv[pos])) == NULL) continue;
        long long when = getExpire(db, argv[pos]);
        long long ttl = when == -1 ? mvccKeyTTLRegisterMissing(dbid, argv[pos]) : -1;
        if (when == -1 ? ttl == -1 : ts <= mmExpireClock(when)) continue;
        if (server.mm_expire_pending == NULL) server.mm_expire_pending = listCreate();
        mmExpirePending *p = zmalloc(sizeof(*p));
        p->dbid = dbid;
        p->key = createStringObject(objectGetVal(argv[pos]), sdslen(objectGetVal(argv[pos])));
        p->ttl = ttl;
        listAddNodeTail(server.mm_expire_pending, p);
    }
    getKeysFreeResult(&result);
}

/* End of an execution unit: apply the expires and the TTLs of server.mm_expire_pending (mvccExpireNoteLocalWrite()). */
void replicationMMExpirePendingRun(void) {
    list *l = server.mm_expire_pending;
    server.mm_expire_pending = NULL;
    if (l == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(l, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmExpirePending *p = listNodeValue(ln);
        if (server.multi_master && server.active_replica) {
            if (p->ttl == -1) {
                mvccExpireBeforeNewerWrite(p->dbid, p->key);
            } else if (server.db[p->dbid] && dbFind(server.db[p->dbid], objectGetVal(p->key)) && getExpire(server.db[p->dbid], p->key) == -1 &&
                       mvccKeyTTLRegisterMissing(p->dbid, p->key) == p->ttl) {
                robj **ttl = mvccArgv(3, "PEXPIREAT", p->key);
                ttl[2] = createStringObjectFromLongLong(p->ttl);
                mvccExecLocal(p->dbid, ttl, 3);
            }
        }
        decrRefCount(p->key);
        zfree(p);
    }
    listRelease(l);
}

/* After a replayed write: give each written key that has an element entry the TTL of the last TTL write of the key (the
 * TTL register). The TTL part of the write can be older than that TTL write, the write can make a key that a DEL removed,
 * or the write replaces a key of another type (the TTL stays). A delete or an expire that is newer than the TTL write
 * sets the register to no TTL (mvccApplyOldKeyDelete(), replicationMVCCKeyExpired()). A local write applies the register
 * too (mvccExpireNoteLocalWrite()), so a key that a write makes after a TTL write of another node gets the same TTL on
 * each node. A TTL that is expired at the time of the write does not apply: the expire was a delete before the write. */
static void mvccApplyKeyTTLRegister(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts) {
    if (cmd == NULL || dbid < 0) return;
    serverDb *db = createDatabaseIfNeeded(dbid);
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        mvccKeyElems *e = mvccGetKeyElems(dbid, argv[pos], 0);
        if (e == NULL || e->expire == MVCC_EXPIRE_UNKNOWN || dbFind(db, objectGetVal(argv[pos])) == NULL) continue;
        long long expire = e->expire;
        if (expire != -1 && expire <= (long long)(ts / 1000)) continue;
        if (getExpire(db, argv[pos]) == expire) continue;
        if (expire == -1) {
            mvccExecLocal(dbid, mvccArgv(2, "PERSIST", argv[pos]), 2);
        } else {
            robj **ttl = mvccArgv(3, "PEXPIREAT", argv[pos]);
            ttl[2] = createStringObjectFromLongLong(expire);
            mvccExecLocal(dbid, ttl, 3);
        }
    }
    getKeysFreeResult(&result);
}

/* Resolve the type conflicts of a replayed write: a written key that has another type than the write. LWW gives the type:
 * - the write is newer than the value of the key: remove the key (a DEL to the AOF), and apply the write to a new key;
 *   the element entry keeps the TTL clock and the TTL (T-82), because a write that needs a type does not write the TTL
 * - the write is older: it is lost, but it is an old DEL with its clock for the key (mvccApplyOldKeyDelete()),
 *   so the order of the frames does not change the result
 * A key that a write made empty keeps the type of that write in its element entry, so an older write of another type is lost too.
 * A key that is expired at the time of the write is a missing key, as for the payload.
 * Return 1 if the write is lost because of a conflict, else 0. */
static int mvccResolveTypeConflicts(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break) {
    int type = mvccCommandKeyType(cmd);
    if (type < 0 || ts == 0 || dbid < 0) return 0;
    serverDb *db = createDatabaseIfNeeded(dbid);
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    int lost = 0;
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        robj *o = lookupKeyReadWithFlags(db, argv[pos], LOOKUP_NOEFFECTS);
        long long when = o ? getExpire(db, argv[pos]) : -1;
        if (when != -1 && when <= (long long)(ts / 1000)) o = NULL;
        mvccKeyElems *e = o ? NULL : mvccGetKeyElems(dbid, argv[pos], 0);
        int key_type = o ? o->type : (e ? e->type : -1);
        if (key_type < 0 || key_type == type) continue;
        server.mvcc_type_conflicts++;
        if (mvccKeyIsFresh(dbid, argv[pos], ts, tie_break)) {
            mvccKeyElems *te = mvccGetKeyElems(dbid, argv[pos], 1);
            if (o) mvccExecLocal(dbid, mvccArgv(2, "DEL", argv[pos]), 2);
            dictEmpty(te->elems, NULL);
            mvccClockSet(&te->reset, te->value.ts, te->value.tie_break);
            te->type = -1;
        } else {
            mvccApplyOldKeyDelete(dbid, argv[pos], ts, tie_break);
            lost = 1;
        }
    }
    getKeysFreeResult(&result);
    return lost;
}

/* Return 1 for a stream trim in a frame of a node without stream elements: XTRIM, or XADD with MAXLEN or MINID.
 * A node with stream elements sends its trims as XDEL of the removed IDs (t_stream.c). */
static int mvccIsOldStreamTrim(struct serverCommand *cmd, robj **argv, int argc) {
    if (cmd->proc == xtrimCommand) return 1;
    if (cmd->proc != xaddCommand) return 0;
    for (int i = 2; i < argc; i++) {
        if (!sdsEncodedObject(argv[i])) return 0;
        const char *opt = objectGetVal(argv[i]);
        if (!strcasecmp(opt, "MAXLEN") || !strcasecmp(opt, "MINID")) return 1;
        if (!strcasecmp(opt, "NOMKSTREAM") || !strcasecmp(opt, "=") || !strcasecmp(opt, "~")) continue;
        if (!strcasecmp(opt, "LIMIT")) {
            i++;
            continue;
        }
        return 0;
    }
    return 0;
}

static int rreplayApplyPayloadLWW(client *c, struct serverCommand *payload_cmd, robj **payload_argv, int payload_argc, long long dbid, uint64_t mvcc_ts, const char *replay_tie_break);
static int rreplayApplyPayload(client *c, struct serverCommand *payload_cmd, robj **payload_argv, int payload_argc, long long dbid, uint64_t mvcc_ts, const char *replay_tie_break);

/* A string write of the full key of a peer (SET, MSET, MSETEX, not with KEEPTTL) also writes the TTL of its keys. For a
 * key where the write is older than the value, its TTL part is a TTL write (PEXPIREAT of its TTL, or PERSIST) with the
 * clock of the write, applied if it is newer than the last TTL write. Thus the TTL of the key is the TTL of the newest
 * TTL write in each order, also when a newer SET with KEEPTTL came first. Return 1 if such a TTL part was applied: a
 * write that is older than the value and the TTL is a stale frame (rreplay_stale_relayed). */
static int mvccApplyStaleStringTTL(client *c, struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break) {
    if (ts == 0 || dbid < 0 || (cmd->proc != setCommand && cmd->proc != msetCommand && cmd->proc != msetexCommand)) return 0;
    if (!mvccWriteSetsKeyTTL(cmd, argv, argc, CMD_KEY_OW)) return 0;
    int first = cmd->proc == msetexCommand ? 2 : 1;
    int end = cmd->proc == msetCommand ? argc : mvccStringWriteOptionsStart(cmd, argv, argc);
    if (end < 0) return 0;
    long long when = -1;
    for (int i = end; i + 1 < argc; i++) {
        if (!sdsEncodedObject(argv[i])) continue;
        sds opt = objectGetVal(argv[i]);
        long long v;
        long long unit = !strcasecmp(opt, "EX") || !strcasecmp(opt, "EXAT") ? 1000 : (!strcasecmp(opt, "PX") || !strcasecmp(opt, "PXAT") ? 1 : 0);
        if (unit == 0 || getLongLongFromObject(argv[i + 1], &v) != C_OK) continue;
        when = v * unit + (sdslen(opt) == 2 ? (long long)(ts / 1000) : 0);
        i++;
    }
    serverDb *db = createDatabaseIfNeeded(dbid);
    int applied = 0;
    for (int i = first; i + 1 < end; i += 2) {
        if (mvccKeyIsFresh(dbid, argv[i], ts, tie_break) || !mvccKeyTTLIsFresh(dbid, argv[i], ts, tie_break)) continue;
        robj *o = dbFind(db, objectGetVal(argv[i]));
        if (o == NULL || o->type != OBJ_STRING) continue;
        int n = when == -1 ? 2 : 3;
        robj **ttl = mvccArgv(n, when == -1 ? "PERSIST" : "PEXPIREAT", argv[i]);
        if (when != -1) ttl[2] = createObject(OBJ_STRING, sdsfromlonglong(when));
        if (rreplayApplyPayloadLWW(c, lookupCommand(ttl, n), ttl, n, dbid, ts, tie_break) == RREPLAY_APPLY_RELAY) applied = 1;
        freeOwnedArgvVector(ttl, n);
    }
    return applied;
}

/* MMFOLD <key> <ts> <tie-break> [<ttl> <serialized-value>]: the fold of the log of partial writes of a key (spec 017).
 * It is a write of the full key (RESTORE REPLACE, ABSTTL if ttl is not 0, or DEL without a value) at the clock
 * (ts, tie-break) of the fold, not at the clock of the frame. The tie-break "~<origin>" sorts after each partial write
 * with the same ts. c is NULL for the fold of this node. */
static int mmFoldApply(client *c, robj **argv, int argc, long long dbid) {
    long long ts = 0, ttl = 0;
    if ((argc != 4 && argc != 6) || dbid < 0 || getLongLongFromObject(argv[2], &ts) != C_OK || ts <= 0 || !sdsEncodedObject(argv[3]) ||
        ((char *)objectGetVal(argv[3]))[0] != '~' ||
        (argc == 6 && (getLongLongFromObject(argv[4], &ttl) != C_OK || ttl < 0 || !sdsEncodedObject(argv[5])))) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: MMFOLD is not valid");
        return RREPLAY_APPLY_ERR;
    }
    int n = argc == 4 ? 2 : (ttl ? 6 : 5);
    robj **inner = mvccArgv(n, argc == 4 ? "DEL" : "RESTORE", argv[1]);
    if (argc == 6) {
        inner[2] = createObject(OBJ_STRING, sdsfromlonglong(ttl));
        inner[3] = argv[5];
        incrRefCount(argv[5]);
        inner[4] = createStringObject("REPLACE", 7);
        if (ttl) inner[5] = createStringObject("ABSTTL", 6);
    }
    int r = rreplayApplyPayload(c, lookupCommand(inner, n), inner, n, dbid, (uint64_t)ts, objectGetVal(argv[3]));
    freeOwnedArgvVector(inner, n);
    return r;
}

/* Fold the log of partial writes of a key (mm_ops.c, multi-master-ops-max-entries): a write of the full key at the clock
 * (ts, "~<origin>"), ts the clock of the newest entry of the log. It is applied here and goes to all nodes as MMFOLD. */
void replicationMMFold(int dbid, robj *key, uint64_t ts) {
    serverDb *db = createDatabaseIfNeeded(dbid);
    robj *o = dbFind(db, objectGetVal(key));
    int argc = o ? 6 : 4;
    robj **argv = mvccArgv(argc, "MMFOLD", key);
    argv[2] = createObject(OBJ_STRING, sdsfromlonglong((long long)ts));
    argv[3] = createObject(OBJ_STRING, sdscatfmt(sdsnew("~"), "%s", server.mm_origin_id));
    if (o) {
        rio payload;
        createDumpPayload(&payload, o, key, dbid);
        long long expire = getExpire(db, key);
        argv[4] = createObject(OBJ_STRING, sdsfromlonglong(expire == -1 ? 0 : expire));
        argv[5] = createObject(OBJ_STRING, payload.io.buffer.ptr);
    }
    mmFoldApply(NULL, argv, argc, dbid);
    replicationFeedPrimaryWithRReplay(dbid, argv, argc);
    freeOwnedArgvVector(argv, argc);
}

/* MMEXPIRED <key> <when>: a peer expired the key at its absolute TTL when (ms). If the key has a TTL here that is not later
 * than when, this node expires it now as its own expire (keyspace event "expired"; no frame of its own for the same time).
 * Else the expire is a delete of the key at the clock of the expire (mmExpireClock(), the empty tie-break): the value, the
 * elements and the TTL write that are older than the expire go, newer ones stay. A node with a later TTL (from a TTL write
 * that the origin did not have at the expire) thus keeps the same data as the origin. */
static int mmExpiredApply(client *c, robj **argv, int argc, long long dbid) {
    long long when;
    if (argc != 3 || dbid < 0 || dbid >= server.dbnum || !sdsEncodedObject(argv[1]) || getLongLongFromObject(argv[2], &when) != C_OK || when < 0) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: MMEXPIRED is not valid");
        return RREPLAY_APPLY_ERR;
    }
    server.mm_expire_received++;
    serverDb *db = createDatabaseIfNeeded((int)dbid);
    robj *o = dbFind(db, objectGetVal(argv[1]));
    long long expire = o ? getExpire(db, argv[1]) : -1;
    if (o && expire != -1 && expire <= when) {
        long long prev = server.mm_expire_same_when;
        server.mm_expire_same_when = expire == when ? when : -1;
        deleteExpiredKeyAndPropagateWithDictIndex(db, argv[1], getKVStoreIndexForKey(objectGetVal(argv[1])));
        server.mm_expire_same_when = prev;
        return RREPLAY_APPLY_RELAY;
    }
    robj **inner = mvccArgv(2, "DEL", argv[1]);
    int r = rreplayApplyPayload(c, lookupCommand(inner, 2), inner, 2, dbid, mmExpireClock(when), "");
    freeOwnedArgvVector(inner, 2);
    return r == RREPLAY_APPLY_ERR ? r : RREPLAY_APPLY_RELAY;
}

/* MMEXPIRED is only a payload of an RREPLAY frame (mmExpiredApply()). */
void mmexpiredCommand(client *c) {
    addReplyError(c, "MMEXPIRED is only a payload of an RREPLAY frame");
}

/* MMFOLD is only a payload of an RREPLAY frame (mmFoldApply()). */
void mmfoldCommand(client *c) {
    addReplyError(c, "MMFOLD is only a payload of an RREPLAY frame");
}

/* Apply one payload command of an RREPLAY frame with the LWW checks.
 * Return RREPLAY_APPLY_ERR for a bad frame (the caller disconnects the link), RREPLAY_APPLY_STALE if no part of
 * the command is fresh, or RREPLAY_APPLY_RELAY if the caller relays the frame.
 * The payload executes on a fake client (a reply on a replication link disconnects it), at the time of the frame
 * (mvcc-ts), and is propagated only to the AOF: the caller relays the RREPLAY frame itself.
 * A trim of a node without stream elements removes entries by count or ID on each node, so the nodes can keep
 * different entries: after it, this node sends the full value of the stream (mvccRepairSequenceKey()). */
static int rreplayApplyPayload(client *c, struct serverCommand *payload_cmd, robj **payload_argv, int payload_argc, long long dbid, uint64_t mvcc_ts, const char *replay_tie_break) {
    if (payload_cmd->proc == mmfoldCommand) return mmFoldApply(c, payload_argv, payload_argc, dbid);
    if (payload_cmd->proc == mmexpiredCommand) return mmExpiredApply(c, payload_argv, payload_argc, dbid);
    if (c && mmOwnerActive()) mmOwnerNotePeerWrite(payload_cmd, payload_argv, payload_argc);
    if (mmOpsIsOp(payload_cmd)) {
        if (dbid < 0) return RREPLAY_APPLY_ERR;
        int r = mmOpsApplyFrame((int)dbid, payload_argv, payload_argc);
        if (r < 0) serverLog(LL_WARNING, "Invalid RREPLAY from primary: MMOP is not valid");
        return r < 0 ? RREPLAY_APPLY_ERR : (r ? RREPLAY_APPLY_RELAY : RREPLAY_APPLY_STALE);
    }
    int plain_argc = 0;
    robj **plain = mvccUnconditionalStringPayload(&payload_cmd, payload_argv, payload_argc, &plain_argc);
    if (plain) {
        payload_argv = plain;
        payload_argc = plain_argc;
    }
    int old_trim = dbid >= 0 && payload_argc >= 2 && mvccIsOldStreamTrim(payload_cmd, payload_argv, payload_argc);
    void *ops_saved = NULL;
    if (mvcc_ts > 0 && mvccIsFlushCommand(payload_cmd))
        ops_saved = mmOpsSaveNewerDb(payload_cmd->proc == flushallCommand ? -1 : (int)dbid, mvcc_ts, replay_tie_break);
    else if (mvcc_ts > 0 && dbid >= 0)
        ops_saved = mmOpsSaveNewer(payload_cmd, payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break);
    int ret = rreplayApplyPayloadLWW(c, payload_cmd, payload_argv, payload_argc, dbid, mvcc_ts, replay_tie_break);
    mmOpsRestoreNewer(ops_saved);
    if (old_trim && ret != RREPLAY_APPLY_ERR) {
        robj *o = dbFind(createDatabaseIfNeeded((int)dbid), objectGetVal(payload_argv[1]));
        if (o && o->type == OBJ_STREAM) mvccRepairSequenceKey((int)dbid, payload_argv[1]);
    }
    if (plain) freeOwnedArgvVector(plain, plain_argc);
    return ret;
}

/* The result of an element write or a delete of a peer that changed nothing here (no part of it is newer). With
 * multi-master it is a stale frame: it still goes on, and counts in rreplay_stale_relayed. Without multi-master it is
 * relayed as an applied frame. */
static int rreplayUnchangedResult(void) {
    return server.active_replica && server.multi_master ? RREPLAY_APPLY_STALE : RREPLAY_APPLY_RELAY;
}

static int rreplayApplyPayloadLWW(client *c, struct serverCommand *payload_cmd, robj **payload_argv, int payload_argc, long long dbid, uint64_t mvcc_ts, const char *replay_tie_break) {
    int repair = 0;
    list *list_saved = NULL;
    server.mm_list_tracking = 1;
    if (mmFuncIsPayload(payload_cmd)) return mmFuncApplyFrame(payload_cmd, payload_argv, payload_argc, mvcc_ts, replay_tie_break);
    if (streamIsGroupCommand(payload_argv, payload_argc)) return RREPLAY_APPLY_STALE;
    robj **exec_payload_argv = NULL;
    int exec_payload_argc = 0;
    if (mvcc_ts > 0 && dbid >= 0 && mvccResolveTypeConflicts(payload_cmd, payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break))
        return RREPLAY_APPLY_RELAY;
    if (mvcc_ts > 0 && dbid >= 0 && mvccIsKeyDeleteCommand(payload_cmd)) {
        int changed;
        exec_payload_argv = mvccBuildFreshDeletePayload(payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break, &exec_payload_argc, &changed);
        if (exec_payload_argv == NULL) return changed ? RREPLAY_APPLY_RELAY : rreplayUnchangedResult();
    } else if (mvcc_ts > 0 && mvccIsElementWrite(payload_cmd, payload_argv, payload_argc, (int)dbid)) {
        exec_payload_argv = mvccBuildFreshElementPayload(&payload_cmd, payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break, &exec_payload_argc);
        if (exec_payload_argv == NULL) return rreplayUnchangedResult();
    } else if (payload_cmd->proc == xsetidCommand && dbid >= 0) {
        int stamp = 0;
        exec_payload_argv = mvccBuildStreamSetIdPayload(payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break, &stamp, &exec_payload_argc);
        if (exec_payload_argv == NULL && stamp) {
            mvccStampCommandKeys(payload_cmd, payload_argv, payload_argc, dbid, mvcc_ts, replay_tie_break);
            return RREPLAY_APPLY_RELAY;
        }
        if (exec_payload_argv == NULL) return RREPLAY_APPLY_STALE;
    } else if ((payload_cmd->proc == msetCommand || payload_cmd->proc == msetexCommand) && mvcc_ts > 0 && dbid >= 0) {
        int ttl_applied = mvccApplyStaleStringTTL(c, payload_cmd, payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break);
        exec_payload_argv = mvccBuildFreshMsetPayload(payload_cmd, payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break, &exec_payload_argc);
        if (exec_payload_argv == NULL) return ttl_applied ? RREPLAY_APPLY_RELAY : RREPLAY_APPLY_STALE;
    } else if (!mmListIsOp(payload_cmd) && !mvccCommandIsFresh(payload_cmd, payload_argv, payload_argc, dbid, mvcc_ts, replay_tie_break) &&
               !(list_saved = mvccOldWriteSave(payload_cmd, payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break)) &&
               !(repair = mvccSequenceWriteIsConcurrent(payload_cmd, payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break))) {
        mvccRepairSequenceKeys(payload_cmd, payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break, 0);
        return mvccApplyStaleStringTTL(c, payload_cmd, payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break) ? RREPLAY_APPLY_RELAY : RREPLAY_APPLY_STALE;
    } else {
        exec_payload_argv = cloneArgvWithRef(payload_argv, payload_argc);
        exec_payload_argc = payload_argc;
        if (exec_payload_argv == NULL) {
            serverLog(LL_WARNING, "Invalid RREPLAY from primary: could not allocate payload argv clone");
            return RREPLAY_APPLY_ERR;
        }
    }

    if (mvccIsFlushCommand(payload_cmd)) {
        unsigned char slots[CLUSTER_SLOTS / 8];
        int scoped = server.cluster_enabled && payload_argc == 3 && sdsEncodedObject(payload_argv[1]) &&
                     !strcasecmp(objectGetVal(payload_argv[1]), "MMSLOTS") && sdsEncodedObject(payload_argv[2]) &&
                     mmSlotRangesDecode(objectGetVal(payload_argv[2]), sdslen(objectGetVal(payload_argv[2])), slots) == C_OK;
        int flush_db = payload_cmd->proc == flushallCommand ? -1 : (int)dbid;
        if (clusterIsAnySlotImporting() || clusterIsAnySlotExporting()) clusterHandleFlushDuringSlotMigration();
        mvccAofFlush(flush_db, mvcc_ts, 1, scoped ? slots : NULL, 1);
        mvccApplyFlush(flush_db, mvcc_ts, 1, scoped ? slots : NULL);
        freeOwnedArgvVector(exec_payload_argv, exec_payload_argc);
        return RREPLAY_APPLY_RELAY;
    }

    client *exec_client = createClient(NULL);
    if (exec_client == NULL) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: could not allocate execution client");
        freeOwnedArgvVector(exec_payload_argv, exec_payload_argc);
        mvccOldWriteFree(list_saved);
        return RREPLAY_APPLY_ERR;
    }
    exec_client->raw_flag1 = 0;
    exec_client->raw_flag2 = 0;
    exec_client->flag.fake = 1;
    exec_client->flag.deny_blocking = 1;
    if (dbid >= 0) {
        if (selectDb(exec_client, (int)dbid) != C_OK) {
            serverLog(LL_WARNING, "Invalid RREPLAY from primary: could not switch to dbid %lld", dbid);
            freeClient(exec_client);
            freeOwnedArgvVector(exec_payload_argv, exec_payload_argc);
            mvccOldWriteFree(list_saved);
            return RREPLAY_APPLY_ERR;
        }
    } else {
        selectDb(exec_client, c->db->id);
    }
    ownEncodableStringArgs(exec_payload_argv, exec_payload_argc);
    exec_client->argc = exec_payload_argc;
    exec_client->argv = exec_payload_argv;
    exec_client->argv_len = exec_payload_argc;
    exec_client->cmd = payload_cmd;
    exec_client->lastcmd = payload_cmd;
    exec_client->realcmd = payload_cmd;

    mstime_t time_snapshot = server.cmd_time_snapshot;
    if (mvcc_ts > 0) server.cmd_time_snapshot = (mstime_t)(mvcc_ts / 1000);
    server.rreplay_exec_depth++;
    call(exec_client, mvccReplayCallFlags(exec_client));
    server.rreplay_exec_depth--;
    server.cmd_time_snapshot = time_snapshot;
    if (!mmListIsOp(payload_cmd)) mvccListNativeWrites(payload_cmd, exec_payload_argv, exec_payload_argc, (int)dbid);
    mvccStampCommandKeys(payload_cmd, exec_payload_argv, exec_payload_argc, dbid, mvcc_ts, replay_tie_break);
    mmListResolvePending(mvcc_ts, replay_tie_break);
    mvccApplyKeyTTLRegister(payload_cmd, exec_payload_argv, exec_payload_argc, (int)dbid, mvcc_ts);
    mvccOldWriteRestore(list_saved, (int)dbid, mvcc_ts, replay_tie_break);
    mvccExpireBeforeNewerWrites(payload_cmd, exec_payload_argv, exec_payload_argc, (int)dbid);
    if (exec_client->flag.blocked) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: payload command '%s' blocked", payload_cmd->fullname);
        freeClient(exec_client);
        return RREPLAY_APPLY_ERR;
    }
    freeClient(exec_client);
    if (repair) mvccRepairSequenceKeys(payload_cmd, payload_argv, payload_argc, (int)dbid, mvcc_ts, replay_tie_break, 1);
    return RREPLAY_APPLY_RELAY;
}

/* Apply a batch frame: RREPLAY <origin> <dbid> <replay-id> <mvcc-ts> MULTI <n> [<dbid> <mvcc-ts> <argc> <command> [arg ...]] ...
 * A batch is the write commands of one transaction or one script of the origin. All commands are checked first, then
 * applied in this call, so no other client sees a part of the batch. Each command has its own clock and the LWW checks
 * of a single frame. Return RREPLAY_APPLY_RELAY if a command was applied or relayed, else as rreplayApplyPayload(). */
static int rreplayApplyBatch(client *c, const char *origin_uuid, unsigned long long replay_id) {
    typedef struct {
        struct serverCommand *cmd;
        robj **argv;
        int argc;
        long long dbid;
        uint64_t ts;
    } batchOp;
    long long n = 0;
    int pos = 6;
    if (c->argc < 7 || getLongLongFromObject(c->argv[pos++], &n) != C_OK || n <= 0 || n > c->argc) {
        serverLog(LL_WARNING, "Invalid RREPLAY batch: bad command count");
        return RREPLAY_APPLY_ERR;
    }
    batchOp *ops = zmalloc(sizeof(*ops) * n);
    for (long long i = 0; i < n; i++) {
        long long dbid = -1, ts = 0, argc = 0;
        if (pos + 3 > c->argc || getLongLongFromObject(c->argv[pos], &dbid) != C_OK || dbid < 0 ||
            dbid >= server.dbnum || getLongLongFromObject(c->argv[pos + 1], &ts) != C_OK || ts <= 0 ||
            getLongLongFromObject(c->argv[pos + 2], &argc) != C_OK || argc <= 0 || argc > c->argc - pos - 3) {
            serverLog(LL_WARNING, "Invalid RREPLAY batch: bad header of command %lld", i);
            zfree(ops);
            return RREPLAY_APPLY_ERR;
        }
        pos += 3;
        struct serverCommand *cmd = lookupCommand(c->argv + pos, (int)argc);
        sds err = NULL;
        if (cmd == NULL || !commandCheckArity(cmd, (int)argc, &err) || !rreplayPayloadIsValid(cmd, c->argv + pos, (int)argc)) {
            serverLog(LL_WARNING, "Invalid RREPLAY batch: command %lld is not valid%s%s", i, err ? ": " : "", err ? err : "");
            sdsfree(err);
            zfree(ops);
            return RREPLAY_APPLY_ERR;
        }
        ops[i] = (batchOp){cmd, c->argv + pos, (int)argc, dbid, (uint64_t)ts};
        pos += (int)argc;
    }
    if (pos != c->argc) {
        serverLog(LL_WARNING, "Invalid RREPLAY batch: %d extra arguments", c->argc - pos);
        zfree(ops);
        return RREPLAY_APPLY_ERR;
    }

    char replay_tie_break[CONFIG_RUN_ID_SIZE + 32];
    snprintf(replay_tie_break, sizeof(replay_tie_break), "%s:%llu", origin_uuid, replay_id);
    int result = RREPLAY_APPLY_STALE;
    for (long long i = 0; i < n; i++) {
        mvccObserveRemoteClock(ops[i].ts, origin_uuid);
        int r = rreplayApplyPayload(c, ops[i].cmd, ops[i].argv, ops[i].argc, ops[i].dbid, ops[i].ts, replay_tie_break);
        if (r == RREPLAY_APPLY_ERR) {
            zfree(ops);
            return RREPLAY_APPLY_ERR;
        }
        if (r == RREPLAY_APPLY_RELAY) result = RREPLAY_APPLY_RELAY;
    }
    zfree(ops);
    return result;
}

static int rreplayClientIsOriginLink(client *c, sds origin) {
    return clientIsRReplayPeerLink(c) && c->repl_data->replica_uuid && !strcasecmp(c->repl_data->replica_uuid, origin);
}

/* Send the ACK of a frame on a peer link. A frame on the forward link of its origin also moves the progress of the origin. */
static void rreplayAckPeer(client *c, sds origin, long long replay_id) {
    addReplyLongLong(c, replay_id);
    if (!rreplayClientIsOriginLink(c, origin)) return;
    long long ts = 0;
    if (c->argc >= 6 && getLongLongFromObject(c->argv[4], &ts) != C_OK) ts = 0;
    mmOriginProgressDirect(c, (unsigned long long)replay_id, ts > 0 ? (uint64_t)ts : 0);
}

/* A frame that is stale here (no part of it applied). With multi-master it goes on like an applied frame, so that each
 * node processes all frames of each origin (the progress and the applied digest are the same on all nodes): return 0.
 * Without multi-master it stops here: return 1. */
static int rreplayStaleFrameStops(client *c, int from_primary_link, int should_ack_peer_sender, sds origin, long long replay_id) {
    if (server.active_replica && server.multi_master) {
        server.rreplay_stale_relayed++;
        return 0;
    }
    if (from_primary_link) c->flag.skip_stream_proxy = 1;
    if (should_ack_peer_sender) rreplayAckPeer(c, origin, replay_id);
    return 1;
}

/* RREPLAY <origin-uuid> <dbid> <replay-id> [<mvcc-ts>] <command> [arg ...]
 * Internal active-active replay wrapper.
 *
 * Accepted from replication links and from internal multi-master peer links.
 * The command executes the payload command locally and relays the original RREPLAY frame itself:
 * - the wrapper is never propagated by call()
 * - from the primary link, commandProcessed() proxies the applied stream bytes (not with no-forward)
 * - from a replica or peer link, the frame is fed to the replicas of this node (not with no-forward)
 * - from each link, the frame goes to the upstreams (not with no-forward and not in a closed mesh): with a stable link
 *   state only on the tree of the origin, else to all upstreams (flooding). A frame from the primary link also floods
 *   while the link state changes, because an upstream that only this node reaches can need it
 * - a frame that is stale here is relayed too with multi-master (rreplayStaleFrameStops())
 * - a frame of this origin from this boot is dropped (loop stop); one from before a restart is applied with LWW,
 *   because the RDB can be older than the frame
 * - a frame without mvcc-ts (older format) is accepted with clock 0
 * - cluster mode: a frame on a peer link with a key of a slot that this node does not own gets -MMMOVED <replay-id> <slot>
 *   in place of the ACK, and nothing of it applies. A frame after REPLCONF mm-moved (moved from another node) is not a copy
 *   because of its replay id or the dedupe window: it can be older than the frames on the link before it */
void rreplayCommand(client *c) {
    int from_primary_link = c->flag.primary;
    int from_replica_link = c->flag.replica;
    int from_peer_link = clientIsRReplayPeerLink(c);
    valkeyUpstreamRuntime *peer_runtime = from_peer_link ? findUpstreamRuntimeByLinkClient(c) : NULL;
    int should_ack_peer_sender = from_peer_link;
    int forwarded = 0;
    if (!from_primary_link && !from_replica_link && !from_peer_link) {
        addReplyError(c, "RREPLAY is only accepted from replication or peer-forward links");
        return;
    }

    preventCommandPropagation(c);

    if (c->argc < 5) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: missing payload command");
        freeClientAsync(c);
        return;
    }

    sds origin_uuid = objectGetVal(c->argv[1]);
    if (!isValidReplicationUUID(origin_uuid)) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: bad origin uuid");
        freeClientAsync(c);
        return;
    }

    if (server.multi_master_no_forward && from_primary_link) {
        c->flag.skip_stream_proxy = 1;
    }

    long long dbid = -1;
    if (getLongLongFromObject(c->argv[2], &dbid) != C_OK || dbid < -1 || dbid >= server.dbnum) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: bad dbid");
        freeClientAsync(c);
        return;
    }

    long long replay_id_ll = 0;
    if (getLongLongFromObject(c->argv[3], &replay_id_ll) != C_OK || replay_id_ll <= 0) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: bad replay id");
        freeClientAsync(c);
        return;
    }
    unsigned long long replay_id = replay_id_ll;
    int moved = from_peer_link && c->repl_data->mm_moved_id == replay_id;
    if (from_peer_link) c->repl_data->mm_moved_id = 0;
    if (server.cluster_enabled && from_peer_link) {
        int foreign = mmClusterForeignSlot(c->argv, c->argc);
        if (foreign >= 0) {
            server.mm_cluster_moved_rejected++;
            addReplyErrorFormat(c, "-MMMOVED %llu %d", replay_id, foreign);
            return;
        }
    }
    if (peer_runtime) upstreamRuntimeTrackReplayReceived(peer_runtime, replay_id);
    if (server.active_replica && server.multi_master && strcasecmp(origin_uuid, server.mm_origin_id) &&
        !rreplayClientIsOriginLink(c, origin_uuid)) {
        mmOriginProgressRelayed(origin_uuid);
    }

    if (!strcasecmp(origin_uuid, server.mm_origin_id) && replay_id >= server.rreplay_boot_seq) {
        if (from_primary_link) {
            c->flag.skip_stream_proxy = 1;
        }
        if (should_ack_peer_sender) rreplayAckPeer(c, origin_uuid, replay_id_ll);
        return;
    }

    if (!moved && server.active_replica && server.multi_master && mmOriginProgressIsCopy(origin_uuid, replay_id)) {
        server.rreplay_progress_dropped++;
        if (from_primary_link) c->flag.skip_stream_proxy = 1;
        if (should_ack_peer_sender) rreplayAckPeer(c, origin_uuid, replay_id_ll);
        return;
    }

    if (server.active_replica && server.multi_master && rreplaySeenCheckAdd(origin_uuid, replay_id) && !moved) {
        server.rreplay_range_dropped++;
        if (from_primary_link) c->flag.skip_stream_proxy = 1;
        if (should_ack_peer_sender) rreplayAckPeer(c, origin_uuid, replay_id_ll);
        return;
    }

    if (rreplayFrameAlreadySeen(origin_uuid, replay_id) && !moved) {
        if (from_primary_link) {
            c->flag.skip_stream_proxy = 1;
        }
        if (should_ack_peer_sender) rreplayAckPeer(c, origin_uuid, replay_id_ll);
        return;
    }

    int payload_start = 4;
    uint64_t mvcc_ts = 0;
    if (c->argc >= 6) {
        long long parsed_ts = 0;
        if (getLongLongFromObject(c->argv[4], &parsed_ts) == C_OK && parsed_ts > 0) {
            mvcc_ts = (uint64_t)parsed_ts;
            payload_start = 5;
            mvccObserveRemoteClock(mvcc_ts, origin_uuid);
        }
    }

    int payload_argc = c->argc - payload_start;
    robj **payload_argv = c->argv + payload_start;
    if (payload_start == 5 && sdsEncodedObject(payload_argv[0]) && !strcasecmp(objectGetVal(payload_argv[0]), "MULTI")) {
        int result = rreplayApplyBatch(c, origin_uuid, replay_id);
        if (result == RREPLAY_APPLY_ERR) {
            freeClientAsync(c);
            return;
        }
        if (server.active_replica && server.multi_master) {
            mmAppliedNote(origin_uuid, replay_id);
            mmSlotAppliedNoteFrame(origin_uuid, replay_id, c->argv, c->argc);
            mmCoverNoteFrame(origin_uuid, mvcc_ts);
        }
        if (result == RREPLAY_APPLY_STALE && rreplayStaleFrameStops(c, from_primary_link, should_ack_peer_sender, origin_uuid, replay_id_ll))
            return;
        goto relay;
    }
    struct serverCommand *payload_cmd = lookupCommand(payload_argv, payload_argc);
    if (!payload_cmd && payload_start == 5) {
        mvcc_ts = 0;
        payload_start = 4;
        payload_argc = c->argc - payload_start;
        payload_argv = c->argv + payload_start;
        payload_cmd = lookupCommand(payload_argv, payload_argc);
    }
    if (!payload_cmd) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: unknown command '%s'",
                  (char *)objectGetVal(payload_argv[0]));
        freeClientAsync(c);
        return;
    }

    sds err = NULL;
    if (!commandCheckArity(payload_cmd, payload_argc, &err)) {
        serverLog(LL_WARNING, "Invalid RREPLAY from primary: %s", err ? err : "bad arity");
        sdsfree(err);
        freeClientAsync(c);
        return;
    }
    sdsfree(err);

    if (!rreplayPayloadIsValid(payload_cmd, payload_argv, payload_argc)) {
        freeClientAsync(c);
        return;
    }

    char replay_tie_break[CONFIG_RUN_ID_SIZE + 32];
    snprintf(replay_tie_break, sizeof(replay_tie_break), "%s:%llu", (char *)origin_uuid, replay_id);
    int result = rreplayApplyPayload(c, payload_cmd, payload_argv, payload_argc, dbid, mvcc_ts, replay_tie_break);
    if (result == RREPLAY_APPLY_ERR) {
        freeClientAsync(c);
        return;
    }
    if (server.active_replica && server.multi_master) {
        mmAppliedNote(origin_uuid, replay_id);
        mmSlotAppliedNoteFrame(origin_uuid, replay_id, c->argv, c->argc);
        mmCoverNoteFrame(origin_uuid, mvcc_ts);
    }
    if (result == RREPLAY_APPLY_STALE && rreplayStaleFrameStops(c, from_primary_link, should_ack_peer_sender, origin_uuid, replay_id_ll))
        return;

relay:
    if (from_primary_link && !server.multi_master_no_forward) {
        if (mmOriginProgressMeshIsClosed()) {
            server.rreplay_relay_skipped++;
        } else {
            forwardRawRReplayFrameToUpstreams(c->argv, c->argc, c);
            forwarded = 1;
        }
    }
    if (!server.multi_master_no_forward && (from_replica_link || from_peer_link)) {
        replicationFeedReplicas(-1, c->argv, c->argc);
        if (mmOriginProgressMeshIsClosed()) {
            server.rreplay_relay_skipped++;
        } else {
            forwardRawRReplayFrameToUpstreams(c->argv, c->argc, c);
            forwarded = 1;
        }
    }
    mmCoverRelayDone(origin_uuid, forwarded);

    if (should_ack_peer_sender) rreplayAckPeer(c, origin_uuid, replay_id_ll);

    return;
}

/* This function puts a replica in the online state, and should be called just
 * after a replica received the RDB file for the initial synchronization.
 *
 * It does a few things:
 * 1) Put the replica in ONLINE state.
 * 2) Update the count of "good replicas".
 * 3) Trigger the module event.
 *
 * the return value indicates that the replica should be disconnected.
 * */
static int replicaPutOnline(client *replica) {
    if (replica->flag.repl_rdbonly) {
        replica->repl_data->repl_state = REPLICA_STATE_RDB_TRANSMITTED;
        /* The client asked for RDB only so we should close it ASAP */
        serverLog(LL_NOTICE, "RDB transfer completed, rdb only replica (%s) should be disconnected asap",
                  replicationGetReplicaName(replica));
        return 0;
    }
    /* A dual-channel command stream started at +CONTINUE while the RDB was
     * loading, so keep that transport until cron reconciles it after the
     * replica is online. */
    bool command_stream_already_started = replica->repl_data->repl_state == REPLICA_STATE_BG_RDB_LOAD;
    if (!command_stream_already_started && replicaEnableCompressionIfNegotiated(replica) != C_OK) return 0;

    replica->repl_data->repl_state = REPLICA_STATE_ONLINE;
    replica->repl_data->repl_ack_time = server.unixtime; /* Prevent false timeout. */

    refreshGoodReplicasCount();
    /* Fire the replica change modules event. */
    moduleFireServerEvent(VALKEYMODULE_EVENT_REPLICA_CHANGE, VALKEYMODULE_SUBEVENT_REPLICA_CHANGE_ONLINE, NULL);
    serverLog(LL_NOTICE, "Synchronization with replica %s succeeded", replicationGetReplicaName(replica));

    return 1;
}

/* This function should be called just after a replica received the RDB file
 * for the initial synchronization, and we are finally ready to send the
 * incremental stream of commands.
 *
 * It does a few things:
 * 1) Close the replica's connection async if it doesn't need replication
 *    commands buffer stream, since it actually isn't a valid replica.
 * 2) Make sure the writable event is re-installed, since when calling the SYNC
 *    command we had no replies and it was disabled, and then we could
 *    accumulate output buffer data without sending it to the replica so it
 *    won't get mixed with the RDB stream. */
static void replicaStartCommandStream(client *replica) {
    serverAssert(!(replica->flag.repl_rdbonly));
    replica->repl_data->repl_start_cmd_stream_on_ack = 0;

    /* If the replication stream is empty, send a PING so that replication
     * offset becomes non-zero. In cluster mode, this allows replicas to be
     * reported as available in CLUSTER SLOTS/SHARDS right away. */
    if (server.primary_repl_offset == 0) {
        robj *ping_argv[1] = {shared.ping};
        replicationFeedReplicas(-1, ping_argv, 1);
    }

    putClientInPendingWriteQueue(replica);
}

/* We call this function periodically to remove an RDB file that was
 * generated because of replication, in an instance that is otherwise
 * without any persistence. We don't want instances without persistence
 * to take RDB files around, this violates certain policies in certain
 * environments. */
void removeRDBUsedToSyncReplicas(void) {
    /* If the feature is disabled, return ASAP but also clear the
     * RDBGeneratedByReplication flag in case it was set. Otherwise, if the
     * feature was enabled, but gets disabled later with CONFIG SET, the
     * flag may remain set to one: then next time the feature is re-enabled
     * via CONFIG SET we have it set even if no RDB was generated
     * because of replication recently. */
    if (!server.rdb_del_sync_files) {
        RDBGeneratedByReplication = 0;
        return;
    }

    if (allPersistenceDisabled() && RDBGeneratedByReplication) {
        client *replica;
        listNode *ln;
        listIter li;

        int delrdb = 1;
        listRewind(server.replicas, &li);
        while ((ln = listNext(&li))) {
            replica = ln->value;
            if (replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_START ||
                replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_END ||
                replica->repl_data->repl_state == REPLICA_STATE_SEND_BULK) {
                delrdb = 0;
                break; /* No need to check the other replicas. */
            }
        }
        if (delrdb) {
            struct stat sb;
            if (lstat(server.rdb_filename, &sb) != -1) {
                RDBGeneratedByReplication = 0;
                serverLog(LL_NOTICE, "Removing the RDB file used to feed replicas "
                                     "in a persistence-less instance");
                bg_unlink(server.rdb_filename);
            }
        }
    }
}

/* Close the repldbfd and reclaim the page cache if the client hold
 * the last reference to replication DB */
void closeRepldbfd(client *myself) {
    listNode *ln;
    listIter li;
    int reclaim = 1;
    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;
        if (replica != myself && replica->repl_data->repl_state == REPLICA_STATE_SEND_BULK) {
            reclaim = 0;
            break;
        }
    }

    if (reclaim) {
        bioCreateCloseJob(myself->repl_data->repldbfd, 0, 1);
    } else {
        close(myself->repl_data->repldbfd);
    }
    myself->repl_data->repldbfd = -1;
}

void sendBulkToReplica(connection *conn) {
    client *replica = connGetPrivateData(conn);
    char buf[PROTO_IOBUF_LEN];
    ssize_t nwritten, buflen;

    /* Before sending the RDB file, we send the preamble as configured by the
     * replication process. Currently the preamble is just the bulk count of
     * the file in the form "$<length>\r\n". */
    if (replica->repl_data->replpreamble) {
        nwritten = connWrite(conn, replica->repl_data->replpreamble, sdslen(replica->repl_data->replpreamble));
        if (nwritten == -1) {
            serverLog(LL_WARNING, "Write error sending RDB preamble to replica: %s", connGetLastError(conn));
            freeClient(replica);
            return;
        }
        server.stat_net_repl_output_bytes += nwritten;
        sdsrange(replica->repl_data->replpreamble, nwritten, -1);
        if (sdslen(replica->repl_data->replpreamble) == 0) {
            sdsfree(replica->repl_data->replpreamble);
            replica->repl_data->replpreamble = NULL;
            /* fall through sending data. */
        } else {
            return;
        }
    }

    /* If the preamble was already transferred, send the RDB bulk data.
     *
     * Each replica holds its own private fd (opened independently via open()),
     * so in the normal case (full write succeeds) read() advances the file
     * offset by exactly buflen and repldboff is incremented by the same amount,
     * keeping them in sync without needing lseek().
     *
     * We only need to lseek() on the retry paths where the file offset has
     * drifted ahead of repldboff (EAGAIN or short write). Error paths that
     * call freeClient() don't need recovery since the fd will be closed. */
    buflen = read(replica->repl_data->repldbfd, buf, PROTO_IOBUF_LEN);
    if (buflen <= 0) {
        serverLog(LL_WARNING, "Read error sending DB to replica: %s",
                  (buflen == 0) ? "premature EOF" : strerror(errno));
        freeClient(replica);
        return;
    }
    if ((nwritten = connWrite(conn, buf, buflen)) == -1) {
        if (connGetState(conn) != CONN_STATE_CONNECTED) {
            serverLog(LL_WARNING, "Write error sending DB to replica: %s", connGetLastError(conn));
            freeClient(replica);
        } else {
            /* EAGAIN: write blocked, but read() already advanced the file
             * offset by buflen. Seek back to repldboff so the next invocation
             * re-reads the same chunk. */
            if (lseek(replica->repl_data->repldbfd, replica->repl_data->repldboff, SEEK_SET) == -1) {
                serverLog(LL_WARNING, "Seek error sending DB to replica: %s", strerror(errno));
                freeClient(replica);
                return;
            }
        }
        return;
    }
    replica->repl_data->repldboff += nwritten;
    server.stat_net_repl_output_bytes += nwritten;
    if (nwritten < buflen) {
        /* Short write: only part of the data was sent. The file offset is
         * now at repldboff_old + buflen, but we need it at the new repldboff
         * (repldboff_old + nwritten) for the next read. Seek back. */
        if (lseek(replica->repl_data->repldbfd, replica->repl_data->repldboff, SEEK_SET) == -1) {
            serverLog(LL_WARNING, "Seek error sending DB to replica: %s", strerror(errno));
            freeClient(replica);
            return;
        }
    }
    if (replica->repl_data->repldboff == replica->repl_data->repldbsize) {
        closeRepldbfd(replica);
        connSetWriteHandler(replica->conn, NULL);
        if (!replicaPutOnline(replica)) {
            freeClient(replica);
            return;
        }
        replicaStartCommandStream(replica);
    }
}

/* Remove one write handler from the list of connections waiting to be writable
 * during rdb pipe transfer. */
void rdbPipeWriteHandlerConnRemoved(struct connection *conn) {
    if (!connHasWriteHandler(conn)) return;
    connSetWriteHandler(conn, NULL);
    client *replica = connGetPrivateData(conn);
    replica->repl_data->repl_last_partial_write = 0;
    server.rdb_pipe_numconns_writing--;
    /* if there are no more writes for now for this conn, or write error: */
    if (server.rdb_pipe_numconns_writing == 0) {
        if (aeCreateFileEvent(server.el, server.rdb_pipe_read, AE_READABLE, rdbPipeReadHandler, NULL) == AE_ERR) {
            serverPanic("Unrecoverable error creating server.rdb_pipe_read file event.");
        }
    }
}

/* Called in diskless primary during transfer of data from the rdb pipe, when
 * the replica becomes writable again. */
void rdbPipeWriteHandler(struct connection *conn) {
    serverAssert(server.rdb_pipe_bufflen > 0);
    client *replica = connGetPrivateData(conn);
    ssize_t nwritten;
    if ((nwritten = connWrite(conn, server.rdb_pipe_buff + replica->repl_data->repldboff,
                              server.rdb_pipe_bufflen - replica->repl_data->repldboff)) == -1) {
        if (connGetState(conn) == CONN_STATE_CONNECTED) return; /* equivalent to EAGAIN */
        serverLog(LL_WARNING, "Write error sending DB to replica: %s", connGetLastError(conn));
        freeClient(replica);
        return;
    } else {
        replica->repl_data->repldboff += nwritten;
        server.stat_net_repl_output_bytes += nwritten;
        if (replica->repl_data->repldboff < server.rdb_pipe_bufflen) {
            replica->repl_data->repl_last_partial_write = server.unixtime;
            return; /* more data to write.. */
        }
    }
    rdbPipeWriteHandlerConnRemoved(conn);
}

/* Called in diskless primary, when there's data to read from the child's rdb pipe */
void rdbPipeReadHandler(struct aeEventLoop *eventLoop, int fd, void *clientData, int mask) {
    UNUSED(mask);
    UNUSED(clientData);
    UNUSED(eventLoop);
    int i;
    if (!server.rdb_pipe_buff) server.rdb_pipe_buff = zmalloc(PROTO_IOBUF_LEN);
    serverAssert(server.rdb_pipe_numconns_writing == 0);

    while (1) {
        server.rdb_pipe_bufflen = read(fd, server.rdb_pipe_buff, PROTO_IOBUF_LEN);
        if (server.rdb_pipe_bufflen < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) return;
            serverLog(LL_WARNING, "Diskless rdb transfer, read error sending DB to replicas: %s", strerror(errno));
            for (i = 0; i < server.rdb_pipe_numconns; i++) {
                connection *conn = server.rdb_pipe_conns[i];
                if (!conn) continue;
                client *replica = connGetPrivateData(conn);
                freeClient(replica);
                server.rdb_pipe_conns[i] = NULL;
            }
            killRDBChild();
            return;
        }

        if (server.rdb_pipe_bufflen == 0) {
            /* EOF - write end was closed. */
            int stillUp = 0;
            aeDeleteFileEvent(server.el, server.rdb_pipe_read, AE_READABLE);
            for (i = 0; i < server.rdb_pipe_numconns; i++) {
                connection *conn = server.rdb_pipe_conns[i];
                if (!conn) continue;
                stillUp++;
            }
            if (stillUp) {
                serverLog(LL_NOTICE, "Diskless rdb transfer, done reading from pipe, %d replicas still up.", stillUp);
            }
            /* Now that the replicas have finished reading, notify the child that it's safe to exit.
             * When the server detects the child has exited, it can mark the replica as online, and
             * start streaming the replication buffers. */
            close(server.rdb_child_exit_pipe);
            server.rdb_child_exit_pipe = -1;
            return;
        }

        for (i = 0; i < server.rdb_pipe_numconns; i++) {
            ssize_t nwritten;
            connection *conn = server.rdb_pipe_conns[i];
            if (!conn) continue;

            client *replica = connGetPrivateData(conn);
            if ((nwritten = connWrite(conn, server.rdb_pipe_buff, server.rdb_pipe_bufflen)) == -1) {
                if (connGetState(conn) != CONN_STATE_CONNECTED) {
                    serverLog(LL_WARNING, "Diskless rdb transfer, write error sending DB to replica: %s",
                              connGetLastError(conn));
                    freeClient(replica);
                    server.rdb_pipe_conns[i] = NULL;
                    continue;
                }
                /* An error and still in connected state, is equivalent to EAGAIN */
                replica->repl_data->repldboff = 0;
            } else {
                /* Note: when use diskless replication, 'repldboff' is the offset
                 * of 'rdb_pipe_buff' sent rather than the offset of entire RDB. */
                replica->repl_data->repldboff = nwritten;
                server.stat_net_repl_output_bytes += nwritten;
            }
            /* If we were unable to write all the data to one of the replicas,
             * setup write handler (and disable pipe read handler, below) */
            if (nwritten != server.rdb_pipe_bufflen) {
                replica->repl_data->repl_last_partial_write = server.unixtime;
                server.rdb_pipe_numconns_writing++;
                connSetWriteHandler(conn, rdbPipeWriteHandler);
            }
        }

        /*  Remove the pipe read handler if at least one write handler was set. */
        if (server.rdb_pipe_numconns_writing) {
            aeDeleteFileEvent(server.el, server.rdb_pipe_read, AE_READABLE);
            break;
        }
    }
}

/* Called in slot migration source during transfer of data from the slot migration pipe, when
 * the target becomes writable again. */
void slotMigrationPipeWriteHandler(struct connection *conn) {
    serverAssert(server.slot_migration_pipe_bufflen > 0);
    client *target = connGetPrivateData(conn);
    ssize_t nwritten;
    if ((nwritten = connWrite(conn, server.slot_migration_pipe_buff + target->repl_data->repldboff,
                              server.slot_migration_pipe_bufflen - target->repl_data->repldboff)) == -1) {
        if (connGetState(conn) == CONN_STATE_CONNECTED) return; /* equivalent to EAGAIN */
        serverLog(LL_WARNING, "Write error sending slot migration snapshot to target: %s", connGetLastError(conn));
        freeClient(target);
        return;
    } else {
        target->repl_data->repldboff += nwritten;
        server.stat_net_cluster_slot_export_bytes += nwritten;
        if (target->repl_data->repldboff < server.slot_migration_pipe_bufflen) {
            target->repl_data->repl_last_partial_write = server.unixtime;
            return; /* more data to write.. */
        }
    }

    /* Remove the write handler and set up the pipe read handler. */
    connSetWriteHandler(conn, NULL);
    target->repl_data->repl_last_partial_write = 0;
    if (aeCreateFileEvent(server.el, server.slot_migration_pipe_read, AE_READABLE, slotMigrationPipeReadHandler, NULL) == AE_ERR) {
        serverPanic("Unrecoverable error creating server.slot_migration_pipe_read file event.");
    }
}

/* Called in slot migration source, when there's data to read from the child's slot migration pipe. */
void slotMigrationPipeReadHandler(struct aeEventLoop *eventLoop, int fd, void *clientData, int mask) {
    UNUSED(mask);
    UNUSED(clientData);
    UNUSED(eventLoop);
    /* No work to do if our connection has been closed. Drop the read event
     * because the pipe is level-triggered, and ensure the child is killed in
     * case slot_migration_pipe_conn was cleared before unlinkClient() ran
     * (e.g. if freeClient() went async in the error paths below). */
    if (!server.slot_migration_pipe_conn) {
        aeDeleteFileEvent(server.el, server.slot_migration_pipe_read, AE_READABLE);
        killSlotMigrationChild();
        return;
    }

    if (!server.slot_migration_pipe_buff) server.slot_migration_pipe_buff = zmalloc(PROTO_IOBUF_LEN);

    while (1) {
        server.slot_migration_pipe_bufflen = read(fd, server.slot_migration_pipe_buff, PROTO_IOBUF_LEN);
        if (server.slot_migration_pipe_bufflen < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) return;
            serverLog(LL_WARNING, "Slot migration, read error sending snapshot to target: %s", strerror(errno));
            client *target = connGetPrivateData(server.slot_migration_pipe_conn);
            freeClient(target); /* Free client will kill the slot migration child */
            server.slot_migration_pipe_conn = NULL;
            return;
        }

        if (server.slot_migration_pipe_bufflen == 0) {
            /* EOF - write end was closed. */
            aeDeleteFileEvent(server.el, server.slot_migration_pipe_read, AE_READABLE);
            /* Now that the target have finished reading, notify the child that it's safe to exit.
             * When the server detects the child has exited, it can mark the target as online, and
             * start streaming the slot replication buffers. */
            close(server.slot_migration_child_exit_pipe);
            server.slot_migration_child_exit_pipe = -1;
            return;
        }

        ssize_t nwritten;
        connection *conn = server.slot_migration_pipe_conn;
        client *target = connGetPrivateData(conn);
        if ((nwritten = connWrite(conn, server.slot_migration_pipe_buff, server.slot_migration_pipe_bufflen)) == -1) {
            if (connGetState(conn) != CONN_STATE_CONNECTED) {
                serverLog(LL_WARNING, "Slot migration transfer, write error sending DB to target: %s",
                          connGetLastError(conn));
                freeClient(target); /* Free client will kill the slot migration child */
                server.slot_migration_pipe_conn = NULL;
                return;
            }
            /* An error and still in connected state, is equivalent to EAGAIN */
            target->repl_data->repldboff = 0;
        } else {
            /* Note: when use diskless replication, 'repldboff' is the offset
             * of 'slot_migration_pipe_buff' sent rather than the offset of entire snapshot. */
            target->repl_data->repldboff = nwritten;
            server.stat_net_cluster_slot_export_bytes += nwritten;
        }
        /* If we were unable to write all the data to the target,
         * setup write handler and disable pipe read handler. */
        if (nwritten != server.slot_migration_pipe_bufflen) {
            connSetWriteHandler(conn, slotMigrationPipeWriteHandler);
            aeDeleteFileEvent(server.el, server.slot_migration_pipe_read, AE_READABLE);
            return;
        }
    }
}

/* This function is called at the end of every background saving.
 *
 * The argument bgsaveerr is C_OK if the background saving succeeded;
 * otherwise, C_ERR is passed to the function.
 * The 'type' argument is the type of the child that terminated
 * (if it had a disk or socket target). */
void updateReplicasWaitingBgsave(int bgsaveerr, int type) {
    listNode *ln;
    listIter li;

    /* Note: there's a chance we got here from within the REPLCONF ACK command
     * so we must avoid using freeClient; otherwise, we'll crash on our way up. */

    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;

        if (replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_END) {
            int repldbfd;
            struct valkey_stat buf;

            if (bgsaveerr != C_OK) {
                /* If bgsaveerr is error, there is no need to protect the rdb channel. */
                replica->flag.protected_rdb_channel = 0;
                freeClientAsync(replica);
                serverLog(LL_WARNING, "SYNC failed. BGSAVE child returned an error");
                continue;
            }

            /* If this was an RDB on disk save, we have to prepare to send
             * the RDB from disk to the replica socket. Otherwise, if this was
             * already an RDB -> Replicas socket transfer, used in the case of
             * diskless replication, our work is trivial, we can just put
             * the replica online. */
            if (type == RDB_WRITE_TARGET_SOCKET) {
                serverLog(LL_NOTICE,
                          "Streamed RDB transfer with replica %s succeeded (socket). Waiting for REPLCONF ACK from "
                          "replica to enable streaming",
                          replicationGetReplicaName(replica));
                /* Note: we wait for a REPLCONF ACK message from the replica in
                 * order to really put it online (install the write handler
                 * so that the accumulated data can be transferred). However
                 * we change the replication state ASAP, since our replica
                 * is technically online now.
                 *
                 * So things work like that:
                 *
                 * 1. We end transferring the RDB file via socket.
                 * 2. The replica is put ONLINE but the write handler
                 *    is not installed.
                 * 3. The replica however goes really online, and pings us
                 *    back via REPLCONF ACK commands.
                 * 4. Now we finally install the write handler, and send
                 *    the buffers accumulated so far to the replica.
                 *
                 * But why we do that? Because the replica, when we stream
                 * the RDB directly via the socket, must detect the RDB
                 * EOF (end of file), that is a special random string at the
                 * end of the RDB (for streamed RDBs we don't know the length
                 * in advance). Detecting such final EOF string is much
                 * simpler and less CPU intensive if no more data is sent
                 * after such final EOF. So we don't want to glue the end of
                 * the RDB transfer with the start of the other replication
                 * data. */
                if (!replicaPutOnline(replica)) {
                    freeClientAsync(replica);
                    continue;
                }
                replica->repl_data->repl_start_cmd_stream_on_ack = 1;
            } else {
                repldbfd = open(server.rdb_filename, O_RDONLY);
                if (repldbfd == -1) {
                    freeClientAsync(replica);
                    serverLog(LL_WARNING, "SYNC failed. Can't open DB after BGSAVE: %s", strerror(errno));
                    continue;
                }
                if (valkey_fstat(repldbfd, &buf) == -1) {
                    freeClientAsync(replica);
                    serverLog(LL_WARNING, "SYNC failed. Can't stat DB after BGSAVE: %s", strerror(errno));
                    close(repldbfd);
                    continue;
                }
                replica->repl_data->repldbfd = repldbfd;
                replica->repl_data->repldboff = 0;
                replica->repl_data->repldbsize = buf.st_size;
                replica->repl_data->repl_state = REPLICA_STATE_SEND_BULK;
                replica->repl_data->replpreamble = sdscatprintf(sdsempty(), "$%lld\r\n", (unsigned long long)replica->repl_data->repldbsize);

                /* When repl_state changes to REPLICA_STATE_SEND_BULK, we will release
                 * the resources in freeClient. */
                connSetWriteHandler(replica->conn, NULL);
                if (connSetWriteHandler(replica->conn, sendBulkToReplica) == C_ERR) {
                    freeClientAsync(replica);
                    continue;
                }
            }
        }
    }
}

/* Change the current instance replication ID with a new, random one.
 * This will prevent successful PSYNCs between this primary and other
 * replicas, so the command should be called when something happens that
 * alters the current story of the dataset. */
void changeReplicationId(void) {
    getRandomHexChars(server.replid, CONFIG_RUN_ID_SIZE);
    server.replid[CONFIG_RUN_ID_SIZE] = '\0';
}

/* Clear (invalidate) the secondary replication ID. This happens, for
 * example, after a full resynchronization, when we start a new replication
 * history. */
void clearReplicationId2(void) {
    memset(server.replid2, '0', sizeof(server.replid));
    server.replid2[CONFIG_RUN_ID_SIZE] = '\0';
    server.second_replid_offset = -1;
}

/* Use the current replication ID / offset as secondary replication
 * ID, and change the current one in order to start a new history.
 * This should be used when an instance is switched from replica to primary
 * so that it can serve PSYNC requests performed using the primary
 * replication ID. */
void shiftReplicationId(void) {
    memcpy(server.replid2, server.replid, sizeof(server.replid));
    /* We set the second replid offset to the primary offset + 1, since
     * the replica will ask for the first byte it has not yet received, so
     * we need to add one to the offset: for example if, as a replica, we are
     * sure we have the same history as the primary for 50 bytes, after we
     * are turned into a primary, we can accept a PSYNC request with offset
     * 51, since the replica asking has the same history up to the 50th
     * byte, and is asking for the new bytes starting at offset 51. */
    server.second_replid_offset = server.primary_repl_offset + 1;
    changeReplicationId();
    serverLog(LL_NOTICE, "Setting secondary replication ID to %s, valid up to offset: %lld. New replication ID is %s",
              server.replid2, server.second_replid_offset, server.replid);
}

/* ----------------------------------- REPLICA -------------------------------- */

/* Returns 1 if the given replication state is a handshake state,
 * 0 otherwise. */
int replicaIsInHandshakeState(void) {
    return server.repl_state >= REPL_STATE_RECEIVE_PING_REPLY && server.repl_state <= REPL_STATE_RECEIVE_PSYNC_REPLY;
}

/* Avoid the primary to detect the replica is timing out while loading the
 * RDB file in initial synchronization. We send a single newline character
 * that is valid protocol but is guaranteed to either be sent entirely or
 * not, since the byte is indivisible.
 *
 * The function is called in two contexts: while we flush the current
 * data with emptyData(), and while we load the new data received as an
 * RDB file from the primary. */
void replicationSendNewlineToPrimary(void) {
    static time_t newline_sent;
    if (time(NULL) != newline_sent) {
        newline_sent = time(NULL);
        /* Pinging back in this stage is best-effort. */
        if (server.repl_transfer_s) connWrite(server.repl_transfer_s, "\n", 1);
    }
}

/* Callback used by emptyData() while flushing away old data to load
 * the new dataset received by the primary and by discardTempDb()
 * after loading succeeded or failed. */
void replicationEmptyDbCallback(hashtable *ht) {
    UNUSED(ht);
    if (server.repl_state == REPL_STATE_TRANSFER) replicationSendNewlineToPrimary();
}

/* Once we have a link with the primary and the synchronization was
 * performed, this function materializes the primary client we store
 * at server.primary, starting from the specified file descriptor. */
void replicationCreatePrimaryClientWithHandler(connection *conn, int dbid, ConnectionCallbackFunc handler) {
    server.primary = createClient(conn);
    if (conn) connSetReadHandler(server.primary->conn, handler);

    /**
     * Important note:
     * The CLIENT_DENY_BLOCKING flag is not, and should not, be set here.
     * For commands like BLPOP, it makes no sense to block the primary
     * connection, and such blocking attempt will probably cause deadlock and
     * break the replication. We consider such a thing as a bug because
     * commands as BLPOP should never be sent on the replication link.
     * A possible use-case for blocking the replication link is if a module wants
     * to pass the execution to a background thread and unblock after the
     * execution is done. This is the reason why we allow blocking the replication
     * connection. */
    server.primary->flag.primary = 1;
    clientSetUser(server.primary, NULL, 1);

    /* Allocate a private query buffer for the primary client instead of using the shared query buffer.
     * This is done because the primary's query buffer data needs to be preserved for my sub-replicas to use. */
    server.primary->querybuf = sdsempty();
    initClientReplicationData(server.primary);
    server.primary->repl_data->reploff = server.primary_initial_offset;
    server.primary->repl_data->read_reploff = server.primary->repl_data->reploff;
    server.primary->user = NULL; /* This client can do everything. */
    memcpy(server.primary->repl_data->replid, server.primary_replid, sizeof(server.primary_replid));
    /* If primary offset is set to -1, this primary is old and is not
     * PSYNC capable, so we flag it accordingly. */
    if (server.primary->repl_data->reploff == -1) server.primary->flag.pre_psync = 1;
    if (dbid != -1) selectDb(server.primary, dbid);
}

/* Wrapper for replicationCreatePrimaryClientWithHandler, init primary connection handler
 * with ordinary client connection handler */
void replicationCreatePrimaryClient(connection *conn, int dbid) {
    replicationCreatePrimaryClientWithHandler(conn, dbid, readQueryFromClient);
}

/* This function will try to re-enable the AOF file after the
 * primary-replica synchronization: if it fails after multiple attempts
 * the replica cannot be considered reliable and exists with an
 * error. */
void restartAOFAfterSYNC(void) {
    unsigned int tries, max_tries = 10;
    for (tries = 0; tries < max_tries; ++tries) {
        if (startAppendOnly() == C_OK) break;
        serverLog(LL_WARNING, "Failed enabling the AOF after successful primary synchronization! "
                              "Trying it again in one second.");
        sleep(1);
    }
    if (tries == max_tries) {
        serverLog(LL_WARNING, "FATAL: this replica instance finished the synchronization with "
                              "its primary, but the AOF can't be turned on. Exiting now.");
        exit(1);
    }
}

static int useDisklessLoad(void) {
    /* compute boolean decision to use diskless load */
    int enabled = server.repl_diskless_load == REPL_DISKLESS_LOAD_SWAPDB ||
                  server.repl_diskless_load == REPL_DISKLESS_LOAD_FLUSH_BEFORE_LOAD ||
                  (server.repl_diskless_load == REPL_DISKLESS_LOAD_WHEN_DB_EMPTY && dbTotalServerKeyCount() == 0);

    if (enabled) {
        /* Check all modules handle read errors; otherwise, it's not safe to use diskless load. */
        if (!moduleAllDatatypesHandleErrors()) {
            serverLog(LL_NOTICE, "Skipping diskless-load because there are modules that don't handle read errors.");
            enabled = 0;
        }
        /* Check all modules handle async replication; otherwise, it's not safe to use diskless load. */
        else if (server.repl_diskless_load == REPL_DISKLESS_LOAD_SWAPDB && !moduleAllModulesHandleReplAsyncLoad()) {
            serverLog(LL_NOTICE,
                      "Skipping diskless-load because there are modules that are not aware of async replication.");
            enabled = 0;
        }
    }
    return enabled;
}

/* Returns 1 if the node can skip RDB checksum during full sync.
 * We can RDB checksum when data is transmitted through a verified stream. */
int replicationSupportSkipRDBChecksum(connection *conn, int is_replica_stream_verified, int is_primary_stream_verified) {
    return is_replica_stream_verified && is_primary_stream_verified && connIsIntegrityChecked(conn);
}

/* Helper function for replicaLoadPrimaryRDBFromSocket() to initialize tempDb
 * before socket-loading the new db from primary. The tempDb may be populated
 * by swapMainDbWithTempDb or freed by disklessLoadDiscardTempDb later. */
serverDb **disklessLoadInitTempDb(void) {
    serverDb **tempDb = zcalloc(sizeof(serverDb *) * server.dbnum);
    if (server.mm_content_tracking) mmContentTempDbCreated(tempDb);
    return tempDb;
}

/* Helper function for replicaLoadPrimaryRDBFromSocket() to discard our tempDb
 * when the loading succeeded or failed. */
void disklessLoadDiscardTempDb(serverDb **tempDb) {
    mmContentTempDbDiscarded(tempDb);
    discardTempDb(tempDb);
}

/* Helper function to initialize temp function lib context.
 * The temp ctx may be populated by functionsLibCtxSwapWithCurrent or
 * freed by disklessLoadDiscardFunctionsLibCtx later. */
functionsLibCtx *disklessLoadFunctionsLibCtxCreate(void) {
    return functionsLibCtxCreate();
}

/* Helper function to discard our temp function lib context
 * when the loading succeeded or failed. */
void disklessLoadDiscardFunctionsLibCtx(functionsLibCtx *temp_functions_lib_ctx) {
    freeFunctionsAsync(temp_functions_lib_ctx, NULL);
}

/* If we know we got an entirely different data set from our primary
 * we have no way to incrementally feed our replicas after that.
 * We want our replicas to resync with us as well, if we have any sub-replicas.
 * This is useful on replicaLoadPrimaryRDBFromSocket/Disk in places where we just finished transferring db. */
void replicationAttachToNewPrimary(void) {
    /* Replica starts to apply data from new primary, we must discard the cached
     * primary structure. */
    serverAssert(server.primary == NULL);
    replicationDiscardCachedPrimary();

    disconnectReplicas();     /* Force our replicas to resync with us as well. */
    freeReplicationBacklog(); /* Don't allow our chained replicas to PSYNC. */

    /* The dataset is being replaced, so nothing tracked as not yet durable in
     * the old one can still hold reads after a later promotion. */
    replyBlockingClearDatasetState();
}

static unsigned long long mm_merge_changes = 0;

/* A full sync with merge changed the local data or its MVCC state (a key, an element, a clock or a flush). */
static void mvccMergeNoteChange(void) {
    mm_merge_changes++;
}

static void mvccMergeNoteChanges(unsigned long n) {
    mm_merge_changes += n;
}

/* Multi-master: a full sync merges the data of the primary into the local data, so the history of this node continues.
 * Keep the replication ID, the backlog and the replicas. Only discard the cached primary. */
static void replicationMMBeforeMerge(void) {
    serverAssert(server.primary == NULL);
    replicationDiscardCachedPrimary();
    mvccMergeDiscardPending();
    mmFuncMergeDiscard();
    mm_merge_changes = 0;
    mvcc_merge_peer_floor = 0;
    server.mm_merging++;
    mmYieldRegionStart();
    mmOpsMergeBegin();
    mmYieldRegionEnd();
    server.mm_merging--;
}

/* Return 1 if the replica is the node at host:port (its announced address, or the address of its connection). */
static int replicaIsNode(client *replica, const char *host, int port) {
    char ip[NET_IP_STR_LEN];
    if (host == NULL || replica->repl_data == NULL || replica->repl_data->replica_listening_port != port) return 0;
    char *addr = replica->repl_data->replica_addr;
    if (addr == NULL && connAddrPeerName(replica->conn, ip, sizeof(ip), NULL) != -1) addr = ip;
    return addr != NULL && !strcasecmp(addr, host);
}

/* Multi-master: after a full sync with merge. The replicas of this node do not have the changes of the merge,
 * because the merge does not go into the replication stream. If the merge changed something:
 * - give this node a new replication ID, so a replica cannot continue the old history with PSYNC
 * - disconnect the replicas, so they do a full sync and get the merged data. The primary that sent the data
 *   is not disconnected: it has all the values that the merge took from it.
 * A merge only takes newer values (LWW), so the syncs stop when all nodes have the same data. */
static void replicationMMAfterMerge(void) {
    server.mm_merge_changes_last = mm_merge_changes;
    if (mm_merge_changes == 0) {
        serverLog(LL_NOTICE, "MM merge: no change to the local data. The replicas of this node continue.");
        return;
    }
    changeReplicationId();
    clearReplicationId2();
    if (!server.cluster_enabled) server.mm_own_replid = 1;
    server.mm_merge_replid_changes++;
    unsigned long disconnected = 0;
    listIter li;
    listNode *ln;
    listRewind(server.replicas, &li);
    while ((ln = listNext(&li)) != NULL) {
        client *replica = listNodeValue(ln);
        if (replicaIsNode(replica, server.primary_host, server.primary_port)) continue;
        replica->flag.protected_rdb_channel = 0;
        freeClient(replica);
        disconnected++;
    }
    serverLog(LL_NOTICE, "MM merge: %llu changes. New replication ID %s; %lu replicas must do a full sync.",
              mm_merge_changes, server.replid, disconnected);
}

/* Multi-master: at startup, the replication ID from the RDB is the own ID of this node only if the RDB says so, and
 * the RDB is from this node (mmRdbIsForeign()).
 * Also note if the RDB is the last save before a shutdown (mm-shutdown-save): then its replay queues are complete.
 * An RDB from a node that took the ID of its primary (MM off, or an older version) can have the ID of another node,
 * with a different history: use a new ID, and do not PSYNC with it. */
void replicationMMOwnReplidAfterLoad(const rdbSaveInfo *rsi, int rsi_is_valid) {
    int foreign = mmRdbIsForeign(rsi);
    server.mm_loaded_shutdown_save = rsi != NULL && !foreign && rsi->mm_shutdown_save[0] != '\0' && !strcmp(rsi->mm_shutdown_save, rsi->mm_origin_id);
    if (!server.active_replica || !server.multi_master || server.cluster_enabled) {
        server.mm_own_replid = 0;
        return;
    }
    server.mm_own_replid = 1;
    if (!rsi_is_valid || rsi == NULL || (!foreign && !strcmp(rsi->mm_own_replid, rsi->repl_id))) return;
    if (iAmPrimary()) {
        clearReplicationId2();
    } else {
        changeReplicationId();
        clearReplicationId2();
        replicationDiscardCachedPrimary();
    }
    serverLog(LL_NOTICE, "Multi-master: the replication ID in the RDB can be shared with other nodes. New replication ID %s.",
              server.replid);
}

/* Set server.multi_master, multi-master is active: the multi-master config, and in cluster mode only on a primary.
 * A cluster replica is a plain replica of its primary (its full sync replaces the data). It becomes active when it
 * is a primary. Call it after a change of the config or of the role. */
void replicationMMUpdateActive(void) {
    mmContentSetTracking(server.active_replica && server.multi_master_config);
    if (server.active_replica && server.multi_master_config)
        server.mm_list_tracking = 1;
    else if (server.mm_list_tracking && server.primary_host == NULL)
        mmListClearAndFeedReplicas();
    if (!server.multi_master_config && server.primary_host == NULL) mmOpsClear();
    clusterNode *me = server.cluster_enabled && server.cluster ? getMyClusterNode() : NULL;
    int active = server.multi_master_config &&
                 (!server.cluster_enabled || (me != NULL && server.primary_host == NULL && clusterNodeIsPrimary(me)));
    if (active == server.multi_master) return;
    server.multi_master = active;
    if (server.cluster_enabled)
        serverLog(LL_NOTICE, "Multi-master is %s on this node: it is a cluster %s.", active ? "active" : "not active",
                  active ? "primary" : "replica");
    if (server.cluster_enabled && active && mm_cluster_started) {
        mmClusterSyncedClear();
        server.mm_restart_repair = 1;
        serverLog(LL_WARNING, "Multi-master: this node is a new primary. The old primary can have frames that the peer nodes did not get. "
                              "Repair: a merge from each peer node, and each peer node merges from this node.");
    }
    replicationMMOwnReplidConfigChanged();
}

/* Multi-master turned on at runtime: the replication ID can be the ID of the primary. Use a new own ID.
 * The replicas that follow the old ID do a full sync at the next connection.
 * Not in cluster mode: only the replicas of the shard use PSYNC with this node, and a failover keeps their history. */
void replicationMMOwnReplidConfigChanged(void) {
    if (!server.multi_master || !server.active_replica || server.cluster_enabled) {
        server.mm_own_replid = 0;
        return;
    }
    if (server.mm_own_replid) return;
    changeReplicationId();
    clearReplicationId2();
    server.mm_own_replid = 1;
    serverLog(LL_NOTICE, "Multi-master on: new own replication ID %s.", server.replid);
}


/* During replication, the primary sends sync metadata as the first line
 * which can be either a standard bulk format ($<count>) or an EOF-delimited
 * format ($EOF:<delimiter>) for diskless transfers. We need this data in order
 * to detect transfer completion. This function reads and parses that
 * metadata line.
 * The primary may also send an error message starting with '-' or a ping
 * (newline) to keep the connection alive, in which case this function
 * should be called again later.
 * Returns C_OK on success, C_ERR on error, or C_RETRY for primary ping. */
int tryReadBulkPayloadMetadata(connection *conn, char *buf, char *eofmark, char *lastbytes, int *usemark, off_t *repl_transfer_size) {
    ssize_t nread = connSyncReadLine(conn, buf, 1024, server.repl_syncio_timeout * 1000);
    if (nread == -1) {
        serverLog(LL_WARNING, "I/O error reading bulk count from PRIMARY: %s", connGetLastError(conn));
        return C_ERR;
    } else {
        /* nread here is returned by connSyncReadLine(), which calls syncReadLine() and
         * convert "\r\n" to '\0' so 1 byte is lost. */
        if (inBioThread())
            server.bio_stat_net_repl_input_bytes += nread + 1;
        else
            server.stat_net_repl_input_bytes += nread + 1;
    }

    /* Check the bulk payload header for errors */
    if (buf[0] == '-') {
        serverLog(LL_WARNING, "PRIMARY aborted replication with an error: %s", buf + 1);
        return C_ERR;
    } else if (buf[0] == '\0') {
        /* At this stage just a newline works as a PING in order to take
         * the connection live. So we refresh our last interaction
         * timestamp. */
        server.repl_transfer_lastio = server.unixtime;
        return C_RETRY;
    } else if (buf[0] != '$') {
        serverLog(LL_WARNING,
                  "Bad protocol from PRIMARY, the first byte is not '$' (we received '%s'), are you sure the host "
                  "and port are right?",
                  buf);
        return C_ERR;
    }

    /* Check if this is an EOF-based transfer ($EOF:<delimiter>) or size-based ($<size>) */
    if (strncmp(buf + 1, "EOF:", 4) == 0 && strlen(buf + 5) >= RDB_EOF_MARK_SIZE) {
        /* EOF-based transfer: extract the delimiter */
        memcpy(eofmark, buf + 5, RDB_EOF_MARK_SIZE);
        memset(lastbytes, 0, RDB_EOF_MARK_SIZE);
        *usemark = true;
        *repl_transfer_size = 0;
    } else {
        /* Size-based transfer: parse the size */
        *usemark = false;
        *repl_transfer_size = strtol(buf + 1, NULL, 10);
    }

    return C_OK;
}

/* Multi-master: a full sync is a merge that keeps the local data. With the AOF on, the AOF stays on, so the local
 * writes in it and the writes during the next rewrite stay durable (stopAppendOnly() would write them only to a
 * temporary file until the rewrite ends). Only an AOF rewrite child stops (copy-on-write), and its rewrite starts
 * again after the load. A merge with changes also rewrites the AOF, to put the merged keys in it. */
static int replicationMMAofKeptOnMerge(void) {
    return server.aof_state == AOF_ON && server.active_replica && server.multi_master;
}

static void replicationMMAofBeforeMerge(void) {
    if (server.child_type != CHILD_TYPE_AOF) return;
    killAppendOnlyChild();
    server.aof_rewrite_scheduled = 1;
}

static void replicationMMAofAfterMerge(void) {
    if (server.mm_merge_changes_last > 0) server.aof_rewrite_scheduled = 1;
}

void replicaBeforeLoadPrimaryRDB(connection *conn, int use_diskless_load) {
    /* We need to stop any AOF rewriting child before flushing and parsing
     * the RDB; otherwise, we'll create a copy-on-write disaster. */
    if (replicationMMAofKeptOnMerge())
        replicationMMAofBeforeMerge();
    else if (server.aof_state != AOF_OFF)
        stopAppendOnly();
    /* Also try to stop save RDB child before flushing and parsing the RDB:
     * 1. Ensure background save doesn't overwrite synced data after being loaded.
     * 2. Avoid copy-on-write disaster. */
    if (server.child_type == CHILD_TYPE_RDB) {
        if (!use_diskless_load) {
            serverLog(LL_NOTICE,
                      "Replica is about to load the RDB file received from the "
                      "primary, but there is a pending RDB child running. "
                      "Killing process %ld and removing its temp file to avoid "
                      "any race",
                      (long)server.child_pid);
        }
        killRDBChild();
    }

    /* Before loading the DB into memory we need to delete the readable
     * handler; otherwise, it will get called recursively since
     * rdbLoad() will call the event loop to process events from time to
     * time for non blocking loading. */
    connSetReadHandler(conn, NULL);
}

/* Helper function to update the full sync duration metric for both single/dual channel replication. */
static void captureReplFullSyncCompleteDuration(void) {
    if (server.repl_full_sync_start_time) {
        server.repl_full_sync_complete_duration_ms = elapsedMs(server.repl_full_sync_start_time);
        server.repl_full_sync_start_time = 0;
    }
}

static int replicaCheckFullSyncOffsetFromRdb(rdbSaveInfo *rsi) {
    /* Only a forkless sync sends -1 in +FULLRESYNC and its offset inside the RDB.
     * Dual channel sync also has -1 here, but gets its offset from the main channel,
     * not the RDB, so it is validated elsewhere. */
    if (!server.primary_initial_offset_in_rdb || server.repl_rdb_channel_state != REPL_DUAL_CHANNEL_STATE_NONE) return C_OK;
    if (!rsi->repl_id_is_set || rsi->repl_offset < 0 ||
        memcmp(rsi->repl_id, server.primary_replid, CONFIG_RUN_ID_SIZE) != 0) {
        serverLog(LL_WARNING, "PRIMARY <-> REPLICA sync: the RDB doesn't carry a valid offset for replication ID %s",
                  server.primary_replid);
        return C_ERR;
    }
    return C_OK;
}

/* Sets up the replication state and restarts the AOF after a full sync, while
 * the data matches the RDB received from the primary.
 * With multi-master the RDB was merged with the local data: replicationMMAfterMerge() sets the replication ID (the node
 * keeps its own history), and the received RDB file is not the AOF base (replicationMMAofAfterMerge() keeps the AOF if
 * it can). */
static void replicaSetupAfterRdbLoad(int disk_based_sync) {
    int mm = server.active_replica && server.multi_master;
    if (mm) {
        replicationMMAfterMerge();
    } else {
        if (server.repl_state == REPL_STATE_CONNECTED) {
            /* After a full resynchronization we use the replication ID and
             * offset of the primary. The secondary ID / offset are cleared since
             * we are starting a new history. */
            memcpy(server.replid, server.primary->repl_data->replid, sizeof(server.replid));
            server.primary_repl_offset = server.primary->repl_data->reploff;
        } else if (server.repl_rdb_channel_state == REPL_DUAL_CHANNEL_RDB_LOADED) {
            memcpy(server.replid, server.repl_provisional_primary.replid, sizeof(server.replid));
            server.primary_repl_offset = server.repl_provisional_primary.reploff;
        }
        clearReplicationId2();
    }

    /* Let's create the replication backlog if needed. Replicas need to
     * accumulate the backlog regardless of the fact they have sub-replicas
     * or not, in order to behave correctly if they are promoted to
     * primaries after a failover. */
    if (server.repl_backlog == NULL) createReplicationBacklog();

    /* Restart the AOF subsystem now that we finished the sync.
     *
     * When disk-based sync was used and aof-use-rdb-preamble is enabled,
     * reuse the RDB file received from the primary as the AOF base file
     * directly, avoiding a redundant bgrewriteaof. Otherwise (diskless
     * sync or rdb-preamble disabled), fall back to bgrewriteaof. */
    if (replicationMMAofKeptOnMerge()) {
        replicationMMAofAfterMerge();
    } else if (server.aof_enabled) {
        bool aof_rdb_base_candidate = disk_based_sync && server.aof_use_rdb_preamble && !mm;
        if (!aof_rdb_base_candidate || restartAOFWithSyncRdb() == C_ERR) {
            restartAOFAfterSYNC();
        }
    }
}

/* Finish a full sync after the RDB of the primary is loaded.
 * The upstreams of this node and their runtime state are local: they are never taken from the RDB of the primary.
 * With multi-master the RDB was merged with the local data (replicaSetupAfterRdbLoad()). */
void replicaAfterLoadPrimaryRDB(connection *conn, rdbSaveInfo *rsi, int disk_based_sync) {
    bool set_up = false;
    syncUpstreamRuntimeWithConfigured();
    if (server.active_replica && server.multi_master)
        replicationMergeRdbMVCCState(rsi);
    else
        replicationApplyRdbMVCCState(rsi);
    replicationMMCoverLoad(rsi, 1, 0);
    replicationApplyRdbRReplaySeen(rsi);

    /* Final setup of the connected replica <- primary link */
    if (conn == server.repl_rdb_transfer_s) {
        if (dualChannelSyncHandleRdbLoadCompletion(disk_based_sync) == C_ERR) {
            rdbFreeSaveInfo(rsi);
            return;
        }
        /* Unless it waits for PSYNC, dual channel sync did the setup before
         * applying the replication data it buffered. */
        set_up = server.repl_rdb_channel_state != REPL_DUAL_CHANNEL_RDB_LOADED;
    } else {
        /* A forkless (socket) full sync signalled its offset as -1 in
         * +FULLRESYNC; adopt the real offset from the RDB repl-offset aux field
         * now that the RDB is loaded. */
        if (server.primary_initial_offset_in_rdb) server.primary_initial_offset = rsi->repl_offset;
        replicationCreatePrimaryClient(server.repl_transfer_s, rsi->repl_stream_db);
        server.repl_state = REPL_STATE_CONNECTED;
        server.repl_down_since = 0;
        /* The ACK allows the primary to start the command stream, so install
         * the reader first even though this path does not currently yield. */
        replResetStreamReader();
        /* Send the initial ACK immediately to put this replica in online state. */
        replicationSendAck();
        /* Finalize full sync duration here for single channel replication.
         * Exclude backlog draining/streaming time for simplicity. */
        captureReplFullSyncCompleteDuration();
    }

    /* Fire the primary link modules event. */
    moduleFireServerEvent(VALKEYMODULE_EVENT_PRIMARY_LINK_CHANGE, VALKEYMODULE_SUBEVENT_PRIMARY_LINK_UP, NULL);
    if (!set_up) replicaSetupAfterRdbLoad(disk_based_sync);
    serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Finished with success");

    if (server.supervised_mode == SUPERVISED_SYSTEMD) {
        serverCommunicateSystemd("STATUS=PRIMARY <-> REPLICA sync: Finished with success. Ready to accept connections "
                                 "in read-write mode.\n");
    }

    /* In case of dual channel replication sync we want to close the RDB connection
     * once the connection is established */
    if (conn == server.repl_rdb_transfer_s) {
        connClose(conn);
        server.repl_rdb_transfer_s = NULL;
    }

    rdbFreeSaveInfo(rsi);
}

int replicaLoadPrimaryRDBFromSocket(connection *conn, char *buf, char *eofmark, int *usemark, rdbSaveInfo *rsi) {
    rio rdb;
    serverDb **dbarray;
    functionsLibCtx *functions_lib_ctx;
    serverDb **diskless_load_tempDb = NULL;
    functionsLibCtx *temp_functions_lib_ctx = NULL;
    int empty_db_flags = server.repl_replica_lazy_flush ? EMPTYDB_ASYNC : EMPTYDB_NO_FLAGS;
    int asyncLoading = 0;
    int mm_merge = server.active_replica && server.multi_master;
    int swapdb = server.repl_diskless_load == REPL_DISKLESS_LOAD_SWAPDB && !mm_merge;

    if (swapdb) {
        /* Initialize empty tempDb dictionaries. */
        diskless_load_tempDb = disklessLoadInitTempDb();
        temp_functions_lib_ctx = disklessLoadFunctionsLibCtxCreate();

        moduleFireServerEvent(VALKEYMODULE_EVENT_REPL_ASYNC_LOAD, VALKEYMODULE_SUBEVENT_REPL_ASYNC_LOAD_STARTED, NULL);
        /* Async loading means we continue serving read commands during full resync, and
         * "swap" the new db with the old db only when loading is done.
         * It is enabled only on SWAPDB diskless replication when primary replication ID hasn't changed,
         * because in that state the old content of the db represents a different point in time of the same
         * data set we're currently receiving from the primary. */
        if (memcmp(server.replid, server.primary_replid, CONFIG_RUN_ID_SIZE) == 0) {
            asyncLoading = 1;
        }
        dbarray = diskless_load_tempDb;
        functions_lib_ctx = temp_functions_lib_ctx;
    } else if (mm_merge) {
        replicationMMBeforeMerge();
        dbarray = server.db;
        functions_lib_ctx = functionsLibCtxGetCurrent();
    } else {
        /* We will soon start loading the RDB from socket, the replication history is changed,
         * we must discard the cached primary structure and force resync of sub-replicas. */
        replicationAttachToNewPrimary();
        dbarray = server.db;
        functions_lib_ctx = functionsLibCtxGetCurrent();
    }

    rioInitWithConn(&rdb, conn, server.repl_transfer_size);

    /* Put the socket in blocking mode to simplify RDB transfer.
     * We'll restore it when the RDB is received. */
    connBlock(conn);
    connRecvTimeout(conn, server.repl_timeout * 1000);

    serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Loading DB in memory");
    startLoading(server.repl_transfer_size, RDBFLAGS_REPLICATION, asyncLoading);
    if (replicationSupportSkipRDBChecksum(conn, 1, *usemark)) rdb.flags |= RIO_FLAG_SKIP_RDB_CHECKSUM;
    int loadingFailed = 0;
    rdbLoadingCtx loadingCtx = {.dbarray = dbarray, .functions_lib_ctx = functions_lib_ctx};
    int flags = RDBFLAGS_REPLICATION;
    if (mm_merge)
        flags |= RDBFLAGS_MM_MERGE;
    else if (!swapdb)
        flags |= RDBFLAGS_EMPTY_DATA;
    int retval = rdbLoadRioWithLoadingCtx(&rdb, flags, rsi, &loadingCtx, "primary replication stream");
    if (retval != RDB_OK) {
        /* RDB loading failed. */
        serverLog(LL_WARNING, "Failed trying to load the PRIMARY synchronization DB "
                              "from socket, check server logs.");
        loadingFailed = 1;
    } else if (*usemark) {
        /* Verify the end mark is correct (plaintext, follows any frame). */
        if (!rioRead(&rdb, buf, RDB_EOF_MARK_SIZE) || memcmp(buf, eofmark, RDB_EOF_MARK_SIZE) != 0) {
            serverLog(LL_WARNING, "Replication stream EOF marker is broken");
            loadingFailed = 1;
        }
    }

    if (loadingFailed) {
        stopLoading(0);
        rioFreeConn(&rdb, NULL);

        if (swapdb) {
            /* Discard potentially partially loaded tempDb. */
            moduleFireServerEvent(VALKEYMODULE_EVENT_REPL_ASYNC_LOAD, VALKEYMODULE_SUBEVENT_REPL_ASYNC_LOAD_ABORTED,
                                  NULL);

            disklessLoadDiscardTempDb(diskless_load_tempDb);
            disklessLoadDiscardFunctionsLibCtx(temp_functions_lib_ctx);
            serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Discarding temporary DB in background");
        } else {
            /* If we received RDB_INCOMPATIBLE, the old data was preserved */
            if (retval == RDB_INCOMPATIBLE) {
                serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: RDB version or signature incompatible, old data preserved");
            } else if (mm_merge) {
                serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: keeping the partly merged data (multi-master)");
            } else {
                /* Remove the half-loaded data in case the load failed for other reasons. */
                serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Discarding the half-loaded data");
                emptyData(-1, empty_db_flags, replicationEmptyDbCallback);
            }
        }

        /* Note that there's no point in restarting the AOF on SYNC
         * failure, it'll be restarted when sync succeeds or the replica
         * gets promoted. */
        rdbFreeSaveInfo(rsi);
        return C_ERR;
    }

    /* RDB loading succeeded if we reach this point. */
    if (swapdb) {
        /* We will soon swap main db with tempDb and replicas will start
         * to apply data from new primary, we must discard the cached
         * primary structure and force resync of sub-replicas. */
        replicationAttachToNewPrimary();

        serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Swapping active DB with loaded DB");
        swapMainDbWithTempDb(diskless_load_tempDb);

        /* swap existing functions ctx with the temporary one */
        functionsLibCtxSwapWithCurrent(temp_functions_lib_ctx, 1);

        moduleFireServerEvent(VALKEYMODULE_EVENT_REPL_ASYNC_LOAD, VALKEYMODULE_SUBEVENT_REPL_ASYNC_LOAD_COMPLETED,
                              NULL);

        /* Delete the old db as it's useless now. */
        disklessLoadDiscardTempDb(diskless_load_tempDb);
        serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Discarding old DB in background");
    }

    /* Inform about db change, as replication was diskless and didn't cause a save. */
    server.dirty++;

    stopLoading(1);

    /* Cleanup and restore the socket to the original state to continue
     * with the normal replication. */
    rioFreeConn(&rdb, NULL);
    connNonBlock(conn);
    connRecvTimeout(conn, 0);
    return C_OK;
}

/* Multi-master: merge the received RDB into the local data. Do not empty the local data, and do not put the
 * received file in place of dbfilename, because it does not hold the merged dataset. */
static int replicaMergePrimaryRDBFromDisk(rdbSaveInfo *rsi) {
    replicationMMBeforeMerge();
    serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Merging DB in memory (multi-master)");
    int retval = rdbLoad(server.repl_transfer_tmpfile, rsi, RDBFLAGS_REPLICATION | RDBFLAGS_MM_MERGE);
    if (retval != RDB_OK) {
        serverLog(LL_WARNING, "Failed trying to merge the PRIMARY synchronization DB from disk, check server logs. "
                              "Keeping the partly merged data.");
        rdbFreeSaveInfo(rsi);
        return C_ERR;
    }
    bg_unlink(server.repl_transfer_tmpfile);
    zfree(server.repl_transfer_tmpfile);
    close(server.repl_transfer_fd);
    server.repl_transfer_fd = -1;
    server.repl_transfer_tmpfile = NULL;
    server.dirty++;
    return C_OK;
}

/* Load the RDB file of a full sync. With multi-master the file is merged into the local data and then removed: it is
 * not used for persistence, so it gets no fsync (an fsync of a large file in the event loop can take seconds). */
int replicaLoadPrimaryRDBFromDisk(rdbSaveInfo *rsi) {
    int empty_db_flags = server.repl_replica_lazy_flush ? EMPTYDB_ASYNC : EMPTYDB_NO_FLAGS;
    int mm_merge = server.active_replica && server.multi_master;
    if (mm_merge) return replicaMergePrimaryRDBFromDisk(rsi);
    /* Make sure the new file (also used for persistence) is fully synced
     * (not covered by earlier calls to rdb_fsync_range). */
    if (fsync(server.repl_transfer_fd) == -1) {
        serverLog(LL_WARNING,
                  "Failed trying to sync the temp DB to disk in "
                  "PRIMARY <-> REPLICA synchronization: %s",
                  strerror(errno));
        return C_ERR;
    }

    /* Rename rdb like renaming rewrite aof asynchronously. */
    int old_rdb_fd = open(server.rdb_filename, O_RDONLY | O_NONBLOCK);
    if (rename(server.repl_transfer_tmpfile, server.rdb_filename) == -1) {
        serverLog(LL_WARNING,
                  "Failed trying to rename the temp DB into %s in "
                  "PRIMARY <-> REPLICA synchronization: %s",
                  server.rdb_filename, strerror(errno));
        if (old_rdb_fd != -1) close(old_rdb_fd);
        return C_ERR;
    }
    /* Close old rdb asynchronously. */
    if (old_rdb_fd != -1) bioCreateCloseJob(old_rdb_fd, 0, 0);

    /* Sync the directory to ensure rename is persisted */
    if (fsyncFileDir(server.rdb_filename) == -1) {
        serverLog(LL_WARNING,
                  "Failed trying to sync DB directory %s in "
                  "PRIMARY <-> REPLICA synchronization: %s",
                  server.rdb_filename, strerror(errno));
        return C_ERR;
    }

    /* We will soon start loading the RDB from disk, the replication history is changed,
     * we must discard the cached primary structure and force resync of sub-replicas. */
    replicationAttachToNewPrimary();

    /* We pass RDBFLAGS_EMPTY_DATA to call emptyData() after validating rdb compatibility
     * and before loading the data from the RDB */
    serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Loading DB in memory");
    unsigned long long cancellations = repl_handshake_cancellations;
    int retval = rdbLoad(server.rdb_filename, rsi, RDBFLAGS_REPLICATION | RDBFLAGS_EMPTY_DATA);
    if (retval == RDB_OK && cancellations != repl_handshake_cancellations) {
        /* The sync was cancelled during the load. Its transfer state is gone
         * or belongs to a newer sync, so don't finalize it. */
        serverLog(LL_WARNING, "PRIMARY <-> REPLICA sync: Sync was cancelled while loading the DB");
        retval = RDB_FAILED;
    }

    if (retval != RDB_OK) {
        serverLog(LL_WARNING, "Failed trying to load the PRIMARY synchronization "
                              "DB from disk, check server logs.");
        if (server.rdb_del_sync_files && allPersistenceDisabled()) {
            serverLog(LL_NOTICE, "Removing the RDB file obtained from "
                                 "the primary. This replica has persistence "
                                 "disabled");
            bg_unlink(server.rdb_filename);
        }

        /* If RDB failed compatibility check, we did not load the new data set or flush our old data. */
        if (retval == RDB_INCOMPATIBLE) {
            serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Skipping flush, no new data was loaded.");
        } else {
            /* If disk-based RDB loading fails, remove the half-loaded dataset. */
            serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Discarding the loaded data");
            emptyData(-1, empty_db_flags, replicationEmptyDbCallback);
        }


        /* Note that there's no point in restarting the AOF on sync failure,
         * it'll be restarted when sync succeeds or replica promoted. */
        rdbFreeSaveInfo(rsi);
        return C_ERR;
    }

    /* Cleanup. When aof-use-rdb-preamble is enabled and AOF is on, keep the
     * RDB file so it can be reused as the AOF base file, avoiding a redundant
     * bgrewriteaof that would produce an almost identical snapshot. */
    if (!(server.aof_enabled && server.aof_use_rdb_preamble) &&
        server.rdb_del_sync_files && allPersistenceDisabled()) {
        serverLog(LL_NOTICE, "Removing the RDB file obtained from "
                             "the primary. This replica has persistence "
                             "disabled");
        bg_unlink(server.rdb_filename);
    }

    zfree(server.repl_transfer_tmpfile);
    close(server.repl_transfer_fd);
    server.repl_transfer_fd = -1;
    server.repl_transfer_tmpfile = NULL;
    return C_OK;
}

/* Asynchronously read the SYNC payload we receive from a primary, parse it,
 * and load it directly to memory without going through the disk */
void replicaReceiveRDBFromPrimaryToMemory(connection *conn) {
    /* During full sync, the functions engine is freed right before loading
     * the RDB. To avoid this happening while a function is still running,
     * delay full sync processing until it finishes. */
    if (isInsideYieldingLongCommand()) return;

    char buf[PROTO_IOBUF_LEN];
    int ret;
    rdbSaveInfo rsi = RDB_SAVE_INFO_INIT;

    /* Static vars used to hold the EOF mark, and the last bytes received
     * from the server: when they match, we reached the end of the transfer. */
    static char eofmark[RDB_EOF_MARK_SIZE];
    static char lastbytes[RDB_EOF_MARK_SIZE];
    static int usemark = 0;

    /* If repl_transfer_size != -1 then we have already read the metadata
     * from the primary reply in a previous call to this handler. */
    if (server.repl_transfer_size != -1) goto read_from_socket;

    ret = tryReadBulkPayloadMetadata(conn, buf, eofmark, lastbytes, &usemark, &server.repl_transfer_size);
    /* If we got C_RETRY, then tryReadBulkPayloadMetadata will be re-attempted in the next call to this handler,
     * since server.repl_transfer_size is still -1. If we got C_OK, then server.repl_transfer_size is not -1, and we
     * will skip directly to the read-from-socket part. */
    if (ret == C_OK) {
        serverAssert(server.repl_transfer_size >= 0);
        return;
    } else if (ret == C_RETRY) {
        serverAssert(server.repl_transfer_size == -1);
        return;
    } else if (ret == C_ERR) {
        serverLog(LL_WARNING, "Failed to read sync metadata");
        cancelReplicationHandshake(1);
        return;
    }

read_from_socket:
    if (server.repl_transfer_size == 0) {
        serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: receiving streamed RDB from primary with EOF to parser");
    } else {
        serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: receiving %lld bytes from primary to parser", (long long)server.repl_transfer_size);
    }

    replicaBeforeLoadPrimaryRDB(conn, 1);
    if (replicaLoadPrimaryRDBFromSocket(conn, buf, eofmark, &usemark, &rsi) == C_ERR ||
        replicaCheckFullSyncOffsetFromRdb(&rsi) == C_ERR) {
        serverLog(LL_WARNING, "Failed to load RDB");
        cancelReplicationHandshake(1);
        return;
    }
    replicaAfterLoadPrimaryRDB(conn, &rsi, 0);
}

int tryReadBulkPayload(connection *conn, char *buf, int usemark, ssize_t *nread_out) {
    ssize_t readlen, nread;
    off_t left;

    if (usemark) {
        readlen = sizeof(buf[0]) * PROTO_IOBUF_LEN;
    } else {
        left = server.bio_repl_transfer_size - server.bio_repl_transfer_read;
        readlen = (left < (signed)(sizeof(buf[0]) * PROTO_IOBUF_LEN)) ? left : (signed)(sizeof(buf[0]) * PROTO_IOBUF_LEN);
    }

    nread = connRead(conn, buf, readlen);
    if (nread <= 0) {
        if (connGetState(conn) == CONN_STATE_CONNECTED) {
            /* equivalent to EAGAIN */
            memset(buf, 0, PROTO_IOBUF_LEN);
            return C_RETRY;
        }
        replicaBioSaveServerLog(LL_WARNING, "I/O error trying to sync with PRIMARY: %s",
                                (nread == -1) ? connGetLastError(conn) : "connection lost");
        return C_ERR;
    }

    server.bio_stat_net_repl_input_bytes += nread;
    *nread_out = nread;
    return C_OK;
}

/* Emit callback + context for the RDB transcoder: append transcoded bytes to the
 * temp file and track the file offset (which differs from the wire offset once
 * the codec changes). */
typedef struct {
    int fd;
    off_t written;
} replicaRDBDiskWriteCtx;

static int replicaRDBDiskWrite(void *ctx, const uint8_t *data, size_t len) {
    replicaRDBDiskWriteCtx *w = ctx;
    size_t off = 0;
    while (off < len) {
        ssize_t n = write(w->fd, data + off, len - off);
        if (n <= 0) {
            if (n == -1 && errno == EINTR) continue;
            return C_ERR;
        }
        off += (size_t)n;
    }
    w->written += (off_t)len;
    return C_OK;
}

/* Receive the full-sync RDB payload from the primary and write it to the
 * temporary RDB file, used when the replica loads via disk rather than diskless
 * load. This always runs in a BIO thread with the connection in blocking mode;
 * on completion the main thread (watching server.replica_bio_disk_save_state)
 * renames the temp file to the RDB file and loads it.
 *
 * The payload is either size-prefixed ($<len>) or EOF-marked ($EOF:<mark>). It is
 * persisted through a transcoder so the file lands in the replica's own
 * rdbcompression codec regardless of the wire codec. */
void replicaReceiveRDBFromPrimaryToDisk(connection *conn, int is_dual_channel, compressionAlgo target_algo) {
    int usemark;
    char lastbytes[RDB_EOF_MARK_SIZE];
    size_t lastbytes_len = 0;
    char buf[PROTO_IOBUF_LEN];
    char eofmark[RDB_EOF_MARK_SIZE];
    ssize_t nread;
    off_t repl_transfer_last_fsync_off = 0;
    bool error = 0, eof_reached = 0;
    int ret = 0;
    replicaRDBDiskWriteCtx disk_write = {.fd = server.repl_transfer_fd, .written = 0};
    rdbTranscoder transcoder;
    rdbTranscoderInit(&transcoder, target_algo, server.rdb_checksum, replicaRDBDiskWrite, &disk_write);

    /* There is currently only a background thread implementation for replica disk-based sync */
    debugServerAssert(inBioThread());

    /* Put the socket in blocking mode to simplify RDB transfer.
     * We'll restore it when the RDB is received. */
    connBlock(conn);
    /* Bound this read with the short repl_syncio_timeout (as the other sync
     * replication reads do), not the large repl-timeout: the abort flag is only
     * checked between reads, so on a silent primary this stalls the main thread
     * in cancelReplicationHandshake() for at most repl_syncio_timeout. */
    connRecvTimeout(conn, server.repl_syncio_timeout * 1000);

    atomic_store_explicit(&server.replica_bio_disk_save_state, REPL_BIO_DISK_SAVE_STATE_IN_PROGRESS, memory_order_release);
    /* Loop until we can read the sync metadata or fail */
    do {
        if (server.replica_bio_abort_save) {
            replicaBioSaveServerLog(LL_WARNING, "Main thread asked to abort the save while Bio thread is reading the sync metadata");
            error = 1;
            goto done;
        }
        ret = tryReadBulkPayloadMetadata(conn, buf, eofmark, lastbytes, &usemark, &server.bio_repl_transfer_size);
        if (ret == C_ERR) {
            replicaBioSaveServerLog(LL_WARNING, "Error reading sync metadata");
            error = 1;
            goto done;
        }
    } while (ret == C_RETRY);
    debugServerAssert(ret == C_OK);

    if (server.bio_repl_transfer_size == 0) {
        /* 0 bytes means we don't know the size of the payload beforehand, we will read until we see EOF */
        replicaBioSaveServerLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: receiving streamed RDB from primary with EOF to disk");
    } else {
        replicaBioSaveServerLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: receiving %lld bytes from primary to disk", (long long)server.bio_repl_transfer_size);
    }

    /* Now read the actual sync data and save it to disk */
    do {
        if (server.replica_bio_abort_save) {
            replicaBioSaveServerLog(LL_WARNING, "Main thread asked to abort the save while Bio thread is reading the sync payload");
            error = 1;
            goto done;
        }

        ret = tryReadBulkPayload(conn, buf, usemark, &nread);
        if (ret == C_RETRY) {
            continue;
        } else if (ret == C_ERR) {
            replicaBioSaveServerLog(LL_WARNING, "Error reading sync payload");
            error = 1;
            goto done;
        }

        /* Update the last I/O time for the replication transfer (used in
         * order to detect timeouts during replication). */
        server.repl_transfer_lastio = server.unixtime;
        server.bio_repl_transfer_read += nread;

        /* Persist the received body through the transcoder. When a mark is used,
         * hold back the trailing RDB_EOF_MARK_SIZE bytes so the $EOF mark is never
         * persisted: feed only the bytes that scroll out of the trailing window and
         * keep the newest RDB_EOF_MARK_SIZE in lastbytes, which doubles as the EOF
         * detection window. Size-framed transfers carry no mark, so everything is fed. */
        if (!usemark) {
            rdbTranscoderWrite(&transcoder, buf, nread);
        } else {
            size_t total = lastbytes_len + (size_t)nread;
            if (total <= RDB_EOF_MARK_SIZE) {
                memcpy(lastbytes + lastbytes_len, buf, nread);
                lastbytes_len = total;
            } else {
                size_t emit = total - RDB_EOF_MARK_SIZE;
                size_t from_win = emit < lastbytes_len ? emit : lastbytes_len;
                size_t from_buf = emit - from_win;
                if (from_win) rdbTranscoderWrite(&transcoder, lastbytes, from_win);
                if (from_buf) rdbTranscoderWrite(&transcoder, buf, from_buf);
                size_t rem = lastbytes_len - from_win;
                if (rem) memmove(lastbytes, lastbytes + from_win, rem);
                memcpy(lastbytes + rem, buf + from_buf, (size_t)nread - from_buf);
                lastbytes_len = RDB_EOF_MARK_SIZE;
            }
            /* A partial window can't be the mark, so gate on a full window. */
            eof_reached = lastbytes_len == RDB_EOF_MARK_SIZE && memcmp(lastbytes, eofmark, RDB_EOF_MARK_SIZE) == 0;
        }
        /* Transcoder errors are sticky, so one check after the feed suffices. */
        if (transcoder.failed) {
            replicaBioSaveServerLog(LL_WARNING,
                                    "Error writing the received RDB to the DB dump file "
                                    "needed for PRIMARY <-> REPLICA synchronization");
            error = 1;
            goto done;
        }

        /* Sync data on disk from time to time; otherwise, at the end of the
         * transfer we may suffer a big delay as the memory buffers are copied
         * into the actual disk. Keyed on the file offset, which the transcoder
         * advances (it differs from the wire offset once the codec changes). */
        if (disk_write.written >= repl_transfer_last_fsync_off + REPL_MAX_WRITTEN_BEFORE_FSYNC) {
            off_t sync_size = disk_write.written - repl_transfer_last_fsync_off;
            rdb_fsync_range(server.repl_transfer_fd, repl_transfer_last_fsync_off, sync_size);
            repl_transfer_last_fsync_off += sync_size;
        }

        /* Check if the transfer is now complete */
        if (!usemark) {
            if (server.bio_repl_transfer_read == server.bio_repl_transfer_size) eof_reached = 1;
        }
    } while (!eof_reached);

    /* Finalize the on-disk stream: close the codec frame or write the recomputed
     * plaintext CRC64 trailer. The held-back bytes (the $EOF mark) are dropped. */
    if (rdbTranscoderFinish(&transcoder) == C_ERR) {
        replicaBioSaveServerLog(LL_WARNING, "Error finalizing the received RDB on disk during PRIMARY <-> REPLICA sync");
        error = 1;
    } else if (disk_write.written > repl_transfer_last_fsync_off) {
        rdb_fsync_range(server.repl_transfer_fd, repl_transfer_last_fsync_off,
                        disk_write.written - repl_transfer_last_fsync_off);
    }

done:
    rdbTranscoderFree(&transcoder);
    /* Restore the socket to the original state to continue
     * with normal replication. */
    connNonBlock(conn);
    connRecvTimeout(conn, 0);

    /* We will not use the primary's connection any more, it is now safe to restore the main thread's access to it */
    if (is_dual_channel) {
        server.repl_rdb_transfer_s = conn;
    } else {
        server.repl_transfer_s = conn;
    }

    /* Handle completion */
    if (error) {
        replicaBioSaveServerLog(LL_WARNING, "Error downloading RDB");
        atomic_store_explicit(&server.replica_bio_disk_save_state, REPL_BIO_DISK_SAVE_STATE_FAIL, memory_order_release);
    } else {
        replicaBioSaveServerLog(LL_NOTICE, "Done downloading RDB");
        atomic_store_explicit(&server.replica_bio_disk_save_state, REPL_BIO_DISK_SAVE_STATE_FINISHED, memory_order_release);
    }
}

sds receiveSynchronousResponse(connection *conn) {
    char buf[256];
    /* Read the reply from the server. */
    if (connSyncReadLine(conn, buf, sizeof(buf), server.repl_syncio_timeout * 1000) == -1) {
        serverLog(LL_WARNING, "Failed to read response from the server: %s", connGetLastError(conn));
        return NULL;
    }
    server.repl_transfer_lastio = server.unixtime;
    return sdsnew(buf);
}

/* Send a pre-formatted multi-bulk command to the connection. */
sds sendCommandRaw(connection *conn, sds cmd) {
    if (connSyncWrite(conn, cmd, sdslen(cmd), server.repl_syncio_timeout * 1000) == -1) {
        return sdscatprintf(sdsempty(), "-Writing to master: %s", connGetLastError(conn));
    }
    return NULL;
}

/* Compose a multi-bulk command and send it to the connection.
 * Used to send AUTH and REPLCONF commands to the primary before starting the
 * replication.
 *
 * Takes a list of char* arguments, terminated by a NULL argument.
 *
 * The command returns an sds string representing the result of the
 * operation. On error the first byte is a "-".
 */
sds sendCommand(connection *conn, ...) {
    va_list ap;
    sds cmd = sdsempty();
    sds cmdargs = sdsempty();
    size_t argslen = 0;
    char *arg;

    /* Create the command to send to the primary, we use binary
     * protocol to make sure correct arguments are sent. This function
     * is not safe for all binary data. */
    va_start(ap, conn);
    while (1) {
        arg = va_arg(ap, char *);
        if (arg == NULL) break;
        cmdargs = sdscatprintf(cmdargs, "$%zu\r\n%s\r\n", strlen(arg), arg);
        argslen++;
    }

    cmd = sdscatprintf(cmd, "*%zu\r\n", argslen);
    cmd = sdscatsds(cmd, cmdargs);
    sdsfree(cmdargs);

    va_end(ap);
    sds err = sendCommandRaw(conn, cmd);
    sdsfree(cmd);
    if (err) return err;
    return NULL;
}

/* Compose a multi-bulk command and send it to the connection.
 * Used to send AUTH and REPLCONF commands to the primary before starting the
 * replication.
 *
 * argv_lens is optional, when NULL, strlen is used.
 *
 * The command returns an sds string representing the result of the
 * operation. On error the first byte is a "-".
 */
sds sendCommandArgv(connection *conn, int argc, char **argv, size_t *argv_lens) {
    sds cmd = sdsempty();
    char *arg;
    int i;

    /* Create the command to send to the primary. */
    cmd = sdscatfmt(cmd, "*%i\r\n", argc);
    for (i = 0; i < argc; i++) {
        int len;
        arg = argv[i];
        len = argv_lens ? argv_lens[i] : strlen(arg);
        cmd = sdscatfmt(cmd, "$%i\r\n", len);
        cmd = sdscatlen(cmd, arg, len);
        cmd = sdscatlen(cmd, "\r\n", 2);
    }
    sds err = sendCommandRaw(conn, cmd);
    sdsfree(cmd);
    if (err) return err;
    return NULL;
}

/* Replication: Replica side.
 * Returns an sds represent this replica port to be used by the primary (mostly
 * for logs) */
sds getReplicaPortString(void) {
    long long replica_port;
    if (server.replica_announce_port) {
        replica_port = server.replica_announce_port;
    } else if (server.tls_replication && server.tls_port) {
        replica_port = server.tls_port;
    } else {
        replica_port = server.port;
    }
    return sdsfromlonglong(replica_port);
}

/* Replication: Replica side.
 * Free replica's local replication buffer */
void freePendingReplDataBuf(void) {
    if (server.pending_repl_data.blocks) freePendingReplDataBufAsync(server.pending_repl_data.blocks);
    server.pending_repl_data.blocks = NULL;
    server.pending_repl_data.mem = 0;
    server.pending_repl_data.len = 0;
}

void receiveRDBinBioThread(bool is_dual_channel) {
    serverLog(LL_NOTICE, "Replica main thread creating Bio thread to save RDB to disk");
    connection *conn;
    /* Thread safety: revoke the main thread's access to the connection while the Bio thread uses it.
     * We'll restore it once the Bio thread terminates */
    if (is_dual_channel) {
        conn = server.repl_rdb_transfer_s;
        server.repl_rdb_transfer_s = NULL;
    } else {
        conn = server.repl_transfer_s;
        server.repl_transfer_s = NULL;
    }
    connSetReadHandler(conn, NULL);
    /* Resolve the on-disk target codec now, on the main thread, so a runtime
     * CONFIG SET rdbcompression cannot retarget an already-started transfer. */
    bioCreateSaveRDBToDiskJob(conn, is_dual_channel, rdbStreamCompressionAlgorithm());
}

void receiveRDBinBioThreadSingleChannel(connection *conn) {
    UNUSED(conn);
    receiveRDBinBioThread(0);
}

void receiveRDBinBioThreadDualChannel(connection *conn) {
    UNUSED(conn);
    receiveRDBinBioThread(1);
}

/* Replication: Replica side.
 * Upon dual-channel sync failure, close rdb-connection, reset repl-state, reset
 * provisional primary struct, and free local replication buffer. */
void replicationAbortDualChannelSyncTransfer(void) {
    serverAssert(server.repl_rdb_channel_state != REPL_DUAL_CHANNEL_STATE_NONE);
    dualChannelServerLog(LL_NOTICE, "Aborting dual channel sync");
    if (server.repl_rdb_transfer_s) {
        connClose(server.repl_rdb_transfer_s);
        server.repl_rdb_transfer_s = NULL;
    }
    cleanupTransferResources();
    server.repl_rdb_channel_state = REPL_DUAL_CHANNEL_STATE_NONE;
    server.repl_provisional_primary.read_reploff = 0;
    server.repl_provisional_primary.reploff = 0;
    server.repl_provisional_primary.conn = NULL;
    server.repl_provisional_primary.dbid = -1;
    server.rdb_client_id = -1;
    server.repl_full_sync_start_time = 0;
    freePendingReplDataBuf();
    return;
}

/* Replication: Primary side.
 * Send current replication offset to replica. Use the following structure:
 * $ENDOFF:<repl-offset> <primary-repl-id> <current-db-id> <client-id> */
int sendCurrentOffsetToReplica(client *replica) {
    char buf[128];
    int buflen;
    buflen = snprintf(buf, sizeof(buf), "$ENDOFF:%lld %s %d %llu\r\n", server.primary_repl_offset, server.replid,
                      server.replicas_eldb, (long long unsigned int)replica->id);
    dualChannelServerLog(LL_NOTICE, "Sending to replica %s RDB end offset %lld and client-id %llu",
                         replicationGetReplicaName(replica), server.primary_repl_offset,
                         (long long unsigned int)replica->id);
    if (connSyncWrite(replica->conn, buf, buflen, server.repl_syncio_timeout * 1000) != buflen) {
        freeClientAsync(replica);
        return C_ERR;
    }
    return C_OK;
}

sds replicationSendAuth(connection *conn, const char *user, size_t user_len, const char *pass, size_t pass_len) {
    char *args[] = {"AUTH", NULL, NULL};
    size_t lens[] = {4, 0, 0};
    int argc = 1;
    if (user) {
        args[argc] = (char *)user;
        lens[argc] = user_len;
        argc++;
    }
    args[argc] = (char *)pass;
    lens[argc] = pass_len;
    argc++;
    return sendCommandArgv(conn, argc, args, lens);
}

robj *generateSelectCommand(int dictid) {
    /* For a few DBs we have pre-computed SELECT command. */
    if (dictid >= 0 && dictid < PROTO_SHARED_SELECT_CMDS) {
        return shared.select[dictid];
    }
    char llstr[LONG_STR_SIZE];
    int dictid_len;
    dictid_len = ll2string(llstr, sizeof(llstr), dictid);
    return createObject(
        OBJ_STRING, sdscatfmt(sdsempty(), "*2\r\n$6\r\nSELECT\r\n$%i\r\n%s\r\n", dictid_len, llstr));
}

static int dualChannelReplHandleHandshake(connection *conn, sds *err) {
    dualChannelServerLog(LL_DEBUG, "Received first reply from primary using rdb connection.");
    /* AUTH with the primary if required. */
    if (server.primary_auth) {
        const char *user = server.primary_user;
        size_t user_len = user ? strlen(user) : 0;
        *err = replicationSendAuth(conn, user, user_len, server.primary_auth, sdslen(server.primary_auth));
        if (*err) {
            dualChannelServerLog(LL_WARNING, "Sending command to primary in dual channel replication handshake: %s", *err);
            return C_ERR;
        }
    }
    /* Send replica listening port to primary for clarification */
    sds portstr = getReplicaPortString();
    /* Also inform the primary of our version and advertise accepted codecs. */
    char *argv[15] = {"REPLCONF", "capa", "eof", "rdb-only", "1", "rdb-channel", "1", "listening-port", portstr,
                      "version", VALKEY_VERSION, NULL, NULL, NULL, NULL};
    size_t lens[15];
    int argc = 11;
    for (int i = 0; i < argc; i++) {
        lens[i] = strlen(argv[i]);
    }
    argc = appendReplCompressionCapabilities(argv, lens, sizeof(argv) / sizeof(*argv), argc,
                                             replCompressionAlgorithm());
    *err = sendCommandArgv(conn, argc, argv, lens);
    sdsfree(portstr);
    if (*err) {
        dualChannelServerLog(LL_WARNING, "Sending command to primary in dual channel replication handshake: %s", *err);
        return C_ERR;
    }

    if (server.replica_announce_ip) {
        *err = sendCommand(conn, "REPLCONF", "ip-address", server.replica_announce_ip, NULL);
        if (*err) {
            dualChannelServerLog(LL_WARNING, "Sending command to primary in dual channel replication handshake: %s", *err);
            return C_ERR;
        }
    }

    if (connSetReadHandler(conn, dualChannelFullSyncWithPrimary) == C_ERR) {
        char conninfo[CONN_INFO_LEN];
        dualChannelServerLog(LL_WARNING, "Can't create readable event for SYNC: %s (%s)", strerror(errno),
                             connGetInfo(conn, conninfo, sizeof(conninfo)));
        return C_ERR;
    }
    return C_OK;
}

static int dualChannelReplHandleAuthReply(connection *conn, sds *err) {
    *err = receiveSynchronousResponse(conn);
    if (*err == NULL) {
        dualChannelServerLog(LL_WARNING, "Primary did not respond to auth command during SYNC handshake");
        return C_ERR;
    }
    if ((*err)[0] == '-') {
        dualChannelServerLog(LL_WARNING, "Unable to AUTH to Primary: %s", *err);
        return C_ERR;
    }
    server.repl_rdb_channel_state = REPL_DUAL_CHANNEL_RECEIVE_REPLCONF_REPLY;
    return C_OK;
}

static int dualChannelReplHandleReplconfReply(connection *conn, sds *err) {
    *err = receiveSynchronousResponse(conn);
    if (*err == NULL) {
        dualChannelServerLog(LL_WARNING, "Primary did not respond to replconf command during SYNC handshake");
        return C_ERR;
    }

    if (*err[0] == '-') {
        dualChannelServerLog(LL_NOTICE, "Server does not support sync with offset, dual channel sync approach cannot be used: %s",
                             *err);
        return C_ERR;
    }

    /* If replica-announce-ip is configured, we sent an additional REPLCONF ip-address command
     * and need to read its response as well. */
    if (server.replica_announce_ip) {
        sdsfree(*err);
        *err = receiveSynchronousResponse(conn);
        if (*err == NULL) {
            dualChannelServerLog(LL_WARNING, "Primary did not respond to REPLCONF ip-address command during SYNC handshake");
            return C_ERR;
        }
        if ((*err)[0] == '-') {
            dualChannelServerLog(LL_WARNING, "Primary rejected REPLCONF ip-address: %s", *err);
            return C_ERR;
        }
    }

    if (connSyncWrite(conn, "SYNC\r\n", 6, server.repl_syncio_timeout * 1000) == -1) {
        dualChannelServerLog(LL_WARNING, "I/O error writing to Primary: %s", connGetLastError(conn));
        return C_ERR;
    }
    return C_OK;
}

static int dualChannelReplHandleEndOffsetResponse(connection *conn, sds *err) {
    uint64_t rdb_client_id;
    *err = receiveSynchronousResponse(conn);
    if (*err == NULL) {
        return C_ERR;
    }
    if (*err[0] == '\0') {
        /* Retry again later */
        dualChannelServerLog(LL_DEBUG, "Received empty $ENDOFF response");
        return C_RETRY;
    }
    long long reploffset;
    char primary_replid[CONFIG_RUN_ID_SIZE + 1];
    int dbid;
    /* Parse end offset response */
    char *endoff_format = "$ENDOFF:%lld %40s %d %llu";
    if (sscanf(*err, endoff_format, &reploffset, primary_replid, &dbid, &rdb_client_id) != 4) {
        dualChannelServerLog(LL_WARNING, "Received unexpected $ENDOFF response: %s", *err);
        return C_ERR;
    }
    server.rdb_client_id = rdb_client_id;
    server.primary_initial_offset = reploffset;

    /* Initiate repl_provisional_primary to act as this replica temp primary until RDB is loaded */
    server.repl_provisional_primary.conn = server.repl_transfer_s;
    memcpy(server.repl_provisional_primary.replid, primary_replid, sizeof(server.repl_provisional_primary.replid));
    server.repl_provisional_primary.reploff = reploffset;
    server.repl_provisional_primary.read_reploff = reploffset;
    server.repl_provisional_primary.dbid = dbid;

    /* Now that we have the snapshot end-offset, we can ask for psync from that offset. Prepare the
     * main connection accordingly.*/
    server.repl_transfer_s->state = CONN_STATE_CONNECTED;
    server.repl_state = REPL_STATE_SEND_HANDSHAKE;
    serverAssert(connSetReadHandler(server.repl_transfer_s, dualChannelSetupMainConnForPsync) != C_ERR);
    dualChannelSetupMainConnForPsync(server.repl_transfer_s);
    if (server.repl_rdb_channel_state == REPL_DUAL_CHANNEL_STATE_NONE) {
        /* The main channel setup already aborted the whole sync. C_ERR would abort it again and assert. */
        return C_RETRY;
    }

    /* As the next block we will receive using this connection is the rdb, we need to prepare
     * the connection accordingly */
    server.repl_transfer_size = -1;
    server.repl_transfer_read = 0;
    server.repl_transfer_last_fsync_off = 0;
    server.repl_transfer_lastio = server.unixtime;
    server.bio_repl_transfer_size = -1;
    server.bio_repl_transfer_read = 0;
    if (!useDisklessLoad()) {
        /* Only create the Bio thread once the first piece of data is sent by the primary */
        serverAssert(connSetReadHandler(server.repl_rdb_transfer_s, receiveRDBinBioThreadDualChannel) != C_ERR);
    } else {
        serverAssert(connSetReadHandler(server.repl_rdb_transfer_s, replicaReceiveRDBFromPrimaryToMemory) != C_ERR);
    }

    return C_OK;
}

/* Replication: Replica side.
 * This connection handler is used to initialize the RDB connection (dual-channel-replication).
 * Once a replica with dual-channel-replication enabled, denied from PSYNC with its primary,
 * dualChannelFullSyncWithPrimary begins its role. The connection handler prepares server.repl_rdb_transfer_s
 * for a rdb stream, and server.repl_transfer_s for incremental replication data stream. */
static void dualChannelFullSyncWithPrimary(connection *conn) {
    char *err = NULL;
    int ret = 0;
    serverAssert(conn == server.repl_rdb_transfer_s);
    /* If this event fired after the user turned the instance into a primary
     * with REPLICAOF NO ONE we must just return ASAP. */
    if (server.repl_state == REPL_STATE_NONE) {
        goto error;
    }
    /* Check for errors in the socket: after a non blocking connect() we
     * may find that the socket is in error state. */
    if (connGetState(conn) != CONN_STATE_CONNECTED) {
        dualChannelServerLog(LL_WARNING, "Error condition on socket for dual channel replication: %s",
                             connGetLastError(conn));
        goto error;
    }
    switch (server.repl_rdb_channel_state) {
    case REPL_DUAL_CHANNEL_SEND_HANDSHAKE:
        ret = dualChannelReplHandleHandshake(conn, &err);
        if (ret == C_OK) server.repl_rdb_channel_state = REPL_DUAL_CHANNEL_RECEIVE_AUTH_REPLY;
        break;
    case REPL_DUAL_CHANNEL_RECEIVE_AUTH_REPLY:
        if (server.primary_auth) {
            ret = dualChannelReplHandleAuthReply(conn, &err);
            if (ret == C_OK) server.repl_rdb_channel_state = REPL_DUAL_CHANNEL_RECEIVE_REPLCONF_REPLY;
            /* Wait for next bulk before trying to read replconf reply. */
            break;
        }
        server.repl_rdb_channel_state = REPL_DUAL_CHANNEL_RECEIVE_REPLCONF_REPLY;
        /* fall through */
    case REPL_DUAL_CHANNEL_RECEIVE_REPLCONF_REPLY:
        ret = dualChannelReplHandleReplconfReply(conn, &err);
        if (ret == C_OK) server.repl_rdb_channel_state = REPL_DUAL_CHANNEL_RECEIVE_ENDOFF;
        break;
    case REPL_DUAL_CHANNEL_RECEIVE_ENDOFF:
        ret = dualChannelReplHandleEndOffsetResponse(conn, &err);
        if (ret == C_OK) server.repl_rdb_channel_state = REPL_DUAL_CHANNEL_RDB_LOAD;
        break;
    default:
        serverPanic("Unexpected dual replication state: %d", server.repl_rdb_channel_state);
    }
    if (ret == C_ERR) goto error;
    sdsfree(err);
    return;

error:
    if (err) {
        serverLog(LL_WARNING, "Dual channel sync failed with error %s", err);
        sdsfree(err);
    }
    if (server.repl_transfer_s) {
        connClose(server.repl_transfer_s);
        server.repl_transfer_s = NULL;
    }
    replicationAbortDualChannelSyncTransfer();
    server.repl_state = REPL_STATE_CONNECT;
}

/* Replication: Replica side.
 * Initialize server.pending_repl_data infrastructure, we will allocate the buffer
 * itself once we need it */
void replDataBufInit(void) {
    serverAssert(server.pending_repl_data.blocks == NULL);
    server.pending_repl_data.mem = 0;
    server.pending_repl_data.len = 0;
    server.pending_repl_data.peak = 0;
    server.pending_repl_data.blocks = listCreate();
    server.pending_repl_data.blocks->free = zfree;
}

/* Replication: Replica side.
 * Track the local repl-data buffer streaming progress and serve clients from time to time */
void replStreamProgressCallback(size_t offset, size_t length, time_t *last_progress_callback) {
    time_t now = mstime();
    if (server.loading_process_events_interval_bytes &&
        ((offset + length) / server.loading_process_events_interval_bytes >
         offset / server.loading_process_events_interval_bytes) &&
        (now - *last_progress_callback > server.loading_process_events_interval_ms)) {
        replicationSendNewlineToPrimary();
        processEventsWhileBlocked();
        *last_progress_callback = now;
    }
}

/* Link list block, used by replDataBuf during dual-channel-replication to store
 * replication data */
typedef struct replDataBufBlock {
    size_t size, used;
    char buf[];
} replDataBufBlock;

/* Replication: Replica side.
 * Reads replication data from primary into specified repl buffer block */
int readIntoReplDataBlock(connection *conn, replDataBufBlock *data_block, size_t read) {
    int nread = connRead(conn, data_block->buf + data_block->used, read);
    if (nread <= 0) {
        if (nread == 0 || connGetState(conn) != CONN_STATE_CONNECTED) {
            dualChannelServerLog(LL_WARNING, "Provisional primary closed connection");
            /* Signal ongoing RDB load to terminate gracefully */
            if (server.loading_rio) rioCloseASAP(server.loading_rio);
            cancelReplicationHandshake(1);
        }
        return C_ERR;
    }
    data_block->used += nread;
    server.stat_total_reads_processed++;
    return read - nread;
}

/* Replication: Replica side.
 * Read handler for buffering incoming repl data during RDB download/loading. */
void bufferReplData(connection *conn) {
    size_t readlen = PROTO_IOBUF_LEN;
    int remaining_bytes = 0;

    while (readlen > 0) {
        listNode *ln = listLast(server.pending_repl_data.blocks);
        replDataBufBlock *tail = ln ? listNodeValue(ln) : NULL;

        /* Append to tail string when possible */
        if (tail && tail->used < tail->size) {
            size_t avail = tail->size - tail->used;
            remaining_bytes = min(readlen, avail);
            readlen -= remaining_bytes;
            remaining_bytes = readIntoReplDataBlock(conn, tail, remaining_bytes);
        }
        if (readlen && remaining_bytes == 0) {
            if (server.client_obuf_limits[CLIENT_TYPE_REPLICA].hard_limit_bytes &&
                server.pending_repl_data.len > server.client_obuf_limits[CLIENT_TYPE_REPLICA].hard_limit_bytes) {
                dualChannelServerLog(LL_NOTICE,
                                     "Replication buffer limit reached (%llu bytes), stopping buffering. "
                                     "Further accumulation will occur on primary side.",
                                     server.client_obuf_limits[CLIENT_TYPE_REPLICA].hard_limit_bytes);
                /* Stop accumulating primary commands. */
                connSetReadHandler(conn, NULL);
                break;
            }
            /* Create a new node, make sure it is allocated to at least PROTO_REPLY_CHUNK_BYTES.
             * Use the same upper boundary as the shared replication buffer (feedReplicationBuffer),
             * as they share the same purpose */
            size_t usable_size;
            size_t limit = max((size_t)server.repl_backlog_size / 16, (size_t)PROTO_REPLY_CHUNK_BYTES);
            size_t size = min(max(readlen, (size_t)PROTO_REPLY_CHUNK_BYTES), limit);
            tail = zmalloc_usable(size + sizeof(replDataBufBlock), &usable_size);
            tail->size = usable_size - sizeof(replDataBufBlock);
            tail->used = 0;
            listAddNodeTail(server.pending_repl_data.blocks, tail);
            server.pending_repl_data.mem += (usable_size + sizeof(listNode));
            server.pending_repl_data.len += tail->size;
            /* Update buffer's peak */
            if (server.pending_repl_data.peak < server.pending_repl_data.len)
                server.pending_repl_data.peak = server.pending_repl_data.len;

            remaining_bytes = min(readlen, tail->size);
            readlen -= remaining_bytes;
            remaining_bytes = readIntoReplDataBlock(conn, tail, remaining_bytes);
        }
        if (remaining_bytes > 0) {
            /* Stop reading in case we read less than we anticipated */
            break;
        }
        if (remaining_bytes == C_ERR) {
            return;
        }
    }
}

/* Replication: Replica side.
 * While the local buffer is streamed into the DB the primary client has no
 * read handler, so a dropped connection is only noticed when the progress
 * callback's write to it fails. When that happens the rest of the buffer is
 * discarded and the sync is aborted, the same way the transfer is aborted when
 * the main channel is lost while buffering (see readIntoReplDataBlock). The
 * replica can't complete or acknowledge the sync without the link, and it
 * resyncs once it reconnects. */
static int primaryConnBrokenWhileStreaming(client *c) {
    if (!c->conn || connGetState(c->conn) == CONN_STATE_CONNECTED) return 0;
    dualChannelServerLog(LL_WARNING, "Primary connection lost while streaming local replication buffer: %s",
                         connGetLastError(c->conn));
    return 1;
}

/* Replication: Replica side.
 * Streams accumulated replication data into the database while freeing read nodes */
int streamReplDataBufToDb(client *c) {
    serverAssert(c->flag.primary);
    blockingOperationStarts();
    size_t used, processed_bytes = 0;
    listNode *cur = NULL;
    time_t last_progress_callback = mstime();
    while (server.pending_repl_data.blocks && (cur = listFirst(server.pending_repl_data.blocks))) {
        /* Buffered blocks hold wire bytes: with the push reader active they
         * decode straight into the query buffer (which also advances
         * read_reploff by the decoded count); once the reader has retired to
         * passthrough, blocks append as-is. */
        replDataBufBlock *o = listNodeValue(cur);
        used = o->used;
        if (server.repl_stream_reader) {
            const void *input = o->buf;
            size_t input_len = used;
            do {
                ssize_t decoded = replDecodeToQueryBuf(c, input, input_len, REPL_DECODE_EVENT_BUDGET);
                if (decoded < 0) {
                    serverLog(LL_WARNING, "Dual-channel replication stream decompression failure");
                    blockingOperationEnds();
                    return C_ERR;
                }
                processInputBuffer(c);
                input = NULL;
                input_len = 0;

                /* Compressed wire bytes can expand far beyond their input
                 * size. Account progress in decoded bytes so highly
                 * compressible streams still yield at the configured rate. */
                replStreamProgressCallback(processed_bytes, (size_t)decoded, &last_progress_callback);
                processed_bytes += (size_t)decoded;
                if (!server.pending_repl_data.blocks || primaryConnBrokenWhileStreaming(c)) {
                    blockingOperationEnds();
                    return C_ERR;
                }
            } while (replStreamHasPendingDecode());
        } else {
            c->querybuf = sdscatlen(c->querybuf, o->buf, used);
            c->repl_data->read_reploff += used;
            processInputBuffer(c);
            replStreamProgressCallback(processed_bytes, used, &last_progress_callback);
            processed_bytes += used;
            if (!server.pending_repl_data.blocks || primaryConnBrokenWhileStreaming(c)) {
                blockingOperationEnds();
                return C_ERR;
            }
        }
        server.pending_repl_data.mem -= (used + sizeof(replDataBufBlock) + sizeof(listNode));
        server.pending_repl_data.len -= used;
        listDelNode(server.pending_repl_data.blocks, cur);
    }
    blockingOperationEnds();
    if (!server.pending_repl_data.blocks) {
        /* If we encounter a `replicaof` command during the replStreamProgressCallback,
         * pending_repl_data.blocks will be NULL, and we should return an error and
         * abort the current sync session. */
        return C_ERR;
    }
    return C_OK;
}

/* Replication: Replica side.
 * After done loading the snapshot using the rdb-channel prepare this replica for steady state by
 * initializing the primary client, and stream local incremental buffer into memory.
 *
 * If the RDB was just loaded, the replication state and the AOF are set up first,
 * as after any RDB load: the buffered data then goes to the backlog and the AOF
 * like the rest of the stream, and the RDB file can still be the AOF base. If PSYNC
 * was established after the load, that was already done. */
int dualChannelSyncSuccess(bool rdb_just_loaded, int disk_based_sync) {
    server.primary_initial_offset = server.repl_provisional_primary.reploff;
    replicationResurrectProvisionalPrimary();
    /* Finalize full sync duration here to exclude backlog draining/streaming time to be consistent with single channel. */
    captureReplFullSyncCompleteDuration();
    if (rdb_just_loaded) replicaSetupAfterRdbLoad(disk_based_sync);
    /* Wait for the accumulated buffer to be processed before reading any more replication updates */
    if (server.pending_repl_data.blocks && streamReplDataBufToDb(server.primary) == C_ERR) {
        /* Sync session aborted during repl data streaming. */
        dualChannelServerLog(LL_WARNING, "Failed to stream local replication buffer into memory");
        /* Verify sync is still in progress */
        if (server.repl_rdb_channel_state != REPL_DUAL_CHANNEL_STATE_NONE) {
            replicationAbortDualChannelSyncTransfer();
            freeClientAsync(server.primary);
        }
        return C_ERR;
    }
    freePendingReplDataBuf();
    dualChannelServerLog(LL_NOTICE, "Successfully streamed replication data into memory");
    /* We can resume reading from the primary connection once the local replication buffer has been loaded. */
    replicationSteadyStateInit();
    replicationSendAck(); /* Send ACK to notify primary that replica is synced */
    server.rdb_client_id = -1;
    server.repl_rdb_channel_state = REPL_DUAL_CHANNEL_STATE_NONE;
    return C_OK;
}

/* Replication: Replica side.
 * Main channel successfully established psync with primary. Check whether the rdb channel
 * has completed its part and act accordingly. */
int dualChannelSyncHandlePsync(void) {
    serverAssert(server.repl_state == REPL_STATE_RECEIVE_PSYNC_REPLY);
    if (server.repl_rdb_channel_state < REPL_DUAL_CHANNEL_RDB_LOADED) {
        /* RDB is still loading */
        if (connSetReadHandler(server.repl_provisional_primary.conn, bufferReplData) == C_ERR) {
            dualChannelServerLog(LL_WARNING, "Error while setting readable handler: %s", strerror(errno));
            cancelReplicationHandshake(1);
            return C_ERR;
        }
        replDataBufInit();
        return C_OK;
    }
    serverAssert(server.repl_rdb_channel_state == REPL_DUAL_CHANNEL_RDB_LOADED);
    /* RDB is loaded */
    dualChannelServerLog(LL_DEBUG, "Psync established after rdb load");
    return dualChannelSyncSuccess(false, 0);
}

/* Replication: Replica side.
 * RDB channel done loading the RDB. Check whether the main channel has completed its part
 * and act accordingly. */
int dualChannelSyncHandleRdbLoadCompletion(int disk_based_sync) {
    serverAssert(server.repl_rdb_channel_state == REPL_DUAL_CHANNEL_RDB_LOAD);
    if (server.repl_state < REPL_STATE_TRANSFER) {
        /* Main psync channel hasn't been established yet */
        server.repl_rdb_channel_state = REPL_DUAL_CHANNEL_RDB_LOADED;
        return C_OK;
    }
    serverAssert(server.repl_state == REPL_STATE_TRANSFER);
    connSetReadHandler(server.repl_transfer_s, NULL);
    return dualChannelSyncSuccess(true, disk_based_sync);
}

/* Handles the initial step of the partial resynchronization process by
 * preparing and sending a PSYNC command to the primary server.
 * This function determines the appropriate replication ID (replid)
 * and replication offset based on the server's state. If successful,
 * the function signals readiness for the reply processing phase, which is
 * processed in replicaProcessPsyncReply().
 *
 * Return Values:
 * - PSYNC_WRITE_ERROR: There was an error writing the command to the socket.
 * - PSYNC_WAIT_REPLY: PSYNC was successfully sent, awaiting a reply. The next
 *   step is to call replicaProcessPsyncReply(). */
#define PSYNC_WRITE_ERROR 0
#define PSYNC_WAIT_REPLY 1
#define PSYNC_CONTINUE 2
#define PSYNC_FULLRESYNC 3
#define PSYNC_NOT_SUPPORTED 4
#define PSYNC_TRY_LATER 5
#define PSYNC_FULLRESYNC_DUAL_CHANNEL 6
int replicaSendPsyncCommand(connection *conn) {
    char *psync_replid;
    char psync_offset[32];
    sds reply;

    /* Initially set primary_initial_offset to -1 to mark the current
     * primary replid and offset as not valid. Later if we'll be able to do
     * a FULL resync using the PSYNC command we'll set the offset at the
     * right value, so that this information will be propagated to the
     * client structure representing the primary into server.primary. */
    server.primary_initial_offset = -1;
    server.primary_initial_offset_in_rdb = false;

    if (server.repl_rdb_channel_state != REPL_DUAL_CHANNEL_STATE_NONE) {
        /* While in dual channel replication, we should use our prepared repl id and offset. */
        psync_replid = server.repl_provisional_primary.replid;
        snprintf(psync_offset, sizeof(psync_offset), "%lld", server.repl_provisional_primary.reploff + 1);
        dualChannelServerLog(LL_NOTICE,
                             "Trying a partial resynchronization using main channel (request %s:%s).",
                             psync_replid, psync_offset);
    } else if (server.cached_primary) {
        psync_replid = server.cached_primary->repl_data->replid;
        snprintf(psync_offset, sizeof(psync_offset), "%lld", server.cached_primary->repl_data->reploff + 1);
        serverLog(LL_NOTICE, "Trying a partial resynchronization (request %s:%s).", psync_replid, psync_offset);
    } else {
        serverLog(LL_NOTICE, "Partial resynchronization not possible (no cached primary)");
        psync_replid = "?";
        memcpy(psync_offset, "-1", 3);
    }

    /* Issue the PSYNC command, if this is a primary with a failover in
     * progress then send the failover argument to the replica to cause it
     * to become a primary */
    if (server.failover_state == FAILOVER_IN_PROGRESS) {
        reply = sendCommand(conn, "PSYNC", psync_replid, psync_offset, "FAILOVER", NULL);
    } else {
        reply = sendCommand(conn, "PSYNC", psync_replid, psync_offset, NULL);
    }

    if (reply != NULL) {
        serverLog(LL_WARNING, "Unable to send PSYNC to primary: %s", reply);
        sdsfree(reply);
        connSetReadHandler(conn, NULL);
        return PSYNC_WRITE_ERROR;
    }
    return PSYNC_WAIT_REPLY;
}

/* Processes the reply from the primary server following a PSYNC command that
 * was sent with replicaSendPsyncCommand().
 * This function interprets the reply to determine if partial resynchronization
 * can proceed or if a full synchronization is required.
 *
 * Return Values:
 * - PSYNC_TRY_LATER: Primary is currently in a transient error condition.
 * - PSYNC_FULLRESYNC: If PSYNC is supported but a full resync is needed.
 *                     In this case the primary replid and global replication
 *                     offset is saved.
 * - PSYNC_CONTINUE:  If the PSYNC command succeeded and we can continue
 * - PSYNC_WAIT_REPLY: Still awaiting a reply, call this function again.
 * - PSYNC_NOT_SUPPORTED: If the server does not understand PSYNC at all and
 *                        the caller should fall back to SYNC.
 * - PSYNC_FULLRESYNC_DUAL_CHANNEL: If partial synchronization is not possible
 *                      but the primary supports full synchronization using
 *                      a dedicated RDB channel. In this case, the RDB channel
 *                      is initialized, and full synchronization will continue
 *                      via the dual-channel approach. */
int replicaProcessPsyncReply(connection *conn) {
    sds reply;

    /* Reading half */
    reply = receiveSynchronousResponse(conn);
    /* Primary did not reply to PSYNC */
    if (reply == NULL) {
        connSetReadHandler(conn, NULL);
        serverLog(LL_WARNING, "Primary did not reply to PSYNC, will try later");
        return PSYNC_TRY_LATER;
    }

    if (sdslen(reply) == 0) {
        /* The primary may send empty newlines after it receives PSYNC
         * and before to reply, just to keep the connection alive. */
        sdsfree(reply);
        return PSYNC_WAIT_REPLY;
    }

    connSetReadHandler(conn, NULL);

    if (!strncmp(reply, "+FULLRESYNC", 11)) {
        char *replid = NULL, *offset = NULL;

        /* FULL RESYNC, parse the reply in order to extract the replid
         * and the replication offset. */
        replid = strchr(reply, ' ');
        if (replid) {
            replid++;
            offset = strchr(replid, ' ');
            if (offset) offset++;
        }
        if (!replid || !offset || (offset - replid - 1) != CONFIG_RUN_ID_SIZE) {
            serverLog(LL_WARNING, "Primary replied with wrong +FULLRESYNC syntax.");
            /* This is an unexpected condition, actually the +FULLRESYNC
             * reply means that the primary supports PSYNC, but the reply
             * format seems wrong. To stay safe we blank the primary
             * replid to make sure next PSYNCs will fail. */
            memset(server.primary_replid, 0, CONFIG_RUN_ID_SIZE + 1);
        } else {
            memcpy(server.primary_replid, replid, offset - replid - 1);
            server.primary_replid[CONFIG_RUN_ID_SIZE] = '\0';
            server.primary_initial_offset = strtoll(offset, NULL, 10);
            server.primary_initial_offset_in_rdb = (server.primary_initial_offset == -1);
            serverLog(LL_NOTICE, "Full resync from primary: %s:%lld", server.primary_replid,
                      server.primary_initial_offset);
        }
        sdsfree(reply);
        return PSYNC_FULLRESYNC;
    }

    if (!strncmp(reply, "+CONTINUE", 9)) {
        if (server.repl_rdb_channel_state != REPL_DUAL_CHANNEL_STATE_NONE) {
            /* During dual channel sync session, primary struct is already initialized. */
            sdsfree(reply);
            return PSYNC_CONTINUE;
        }
        /* We sent PSYNC ? -1, so there is no cached primary to continue from. */
        if (server.cached_primary == NULL) {
            serverLog(LL_WARNING, "Primary replied +CONTINUE to a full resynchronization request, will try later.");
            sdsfree(reply);
            return PSYNC_TRY_LATER;
        }
        /* Partial resync was accepted. */
        serverLog(LL_NOTICE, "Successful partial resynchronization with primary.");

        /* Check the new replication ID advertised by the primary. If it
         * changed, we need to set the new ID as primary ID, and set
         * secondary ID as the old primary ID up to the current offset, so
         * that our sub-replicas will be able to PSYNC with us after a
         * disconnection. */
        char *start = reply + 10;
        char *end = reply + 9;
        while (end[0] != '\r' && end[0] != '\n' && end[0] != '\0') end++;
        if (end - start == CONFIG_RUN_ID_SIZE) {
            char new[CONFIG_RUN_ID_SIZE + 1];
            memcpy(new, start, CONFIG_RUN_ID_SIZE);
            new[CONFIG_RUN_ID_SIZE] = '\0';

            if (strcmp(new, server.cached_primary->repl_data->replid) && server.active_replica && server.multi_master) {
                serverLog(LL_NOTICE, "Primary replication ID changed to %s (multi-master: this node keeps its own ID)", new);
                memcpy(server.cached_primary->repl_data->replid, new, sizeof(server.replid));
            } else if (strcmp(new, server.cached_primary->repl_data->replid)) {
                /* Primary ID changed. */
                serverLog(LL_NOTICE, "Primary replication ID changed to %s", new);

                /* Set the old ID as our ID2, up to the current offset+1. */
                memcpy(server.replid2, server.cached_primary->repl_data->replid, sizeof(server.replid2));
                server.second_replid_offset = server.primary_repl_offset + 1;

                /* Update the cached primary ID and our own primary ID to the
                 * new one. */
                memcpy(server.replid, new, sizeof(server.replid));
                memcpy(server.cached_primary->repl_data->replid, new, sizeof(server.replid));

                /* Disconnect all the sub-replicas: they need to be notified. */
                disconnectReplicas();
            }
        }

        /* Set up the replication to continue. */
        sdsfree(reply);
        replicationResurrectCachedPrimary(conn);

        /* If this instance was restarted and we read the metadata to
         * PSYNC from the persistence file, our replication backlog could
         * be still not initialized. Create it. */
        if (server.repl_backlog == NULL) createReplicationBacklog();
        return PSYNC_CONTINUE;
    }

    /* If we reach this point we received either an error (since the primary does
     * not understand PSYNC or because it is in a special state and cannot
     * serve our request), or an unexpected reply from the primary.
     *
     * Return PSYNC_NOT_SUPPORTED on errors we don't understand; otherwise,
     * return PSYNC_TRY_LATER if we believe this is a transient error. */

    /* The primary replied with a transient error: it cannot serve a PSYNC
     * right now, but will be able to in the future. Retry PSYNC later instead
     * of falling back to the legacy SYNC command, because a SYNC full resync
     * does not carry the +FULLRESYNC offset baseline, which would leave the
     * replica in pre_psync mode (no ACKs, breaking WAIT / psync / failover). */
    if (!strncmp(reply, "-NOMASTERLINK", 13) || !strncmp(reply, "-LOADING", 8) || !strncmp(reply, "-BUSY", 5)) {
        serverLog(LL_NOTICE,
                  "Primary is currently unable to PSYNC "
                  "but should be in the future: %s",
                  reply);
        sdsfree(reply);
        return PSYNC_TRY_LATER;
    }

    if (!strncmp(reply, "+DUALCHANNELSYNC", strlen("+DUALCHANNELSYNC"))) {
        /* A response of +DUALCHANNELSYNC from the primary implies that partial
         * synchronization is not possible and that the primary supports full
         * sync using dedicated RDB channel. Full sync will continue that way. */
        dualChannelServerLog(LL_NOTICE, "PSYNC is not possible, initialize RDB channel.");
        sdsfree(reply);
        return PSYNC_FULLRESYNC_DUAL_CHANNEL;
    }

    if (strncmp(reply, "-ERR", 4)) {
        /* If it's not an error, log the unexpected event. */
        serverLog(LL_WARNING, "Unexpected reply to PSYNC from primary: %s", reply);
    } else {
        serverLog(LL_NOTICE,
                  "Primary does not support PSYNC or is in "
                  "error state (reply: %s)",
                  reply);
    }
    sdsfree(reply);
    return PSYNC_NOT_SUPPORTED;
}


sds getTryPsyncString(int result) {
    switch (result) {
    case PSYNC_WRITE_ERROR: return sdsnew("PSYNC_WRITE_ERROR");
    case PSYNC_WAIT_REPLY: return sdsnew("PSYNC_WAIT_REPLY");
    case PSYNC_CONTINUE: return sdsnew("PSYNC_CONTINUE");
    case PSYNC_FULLRESYNC: return sdsnew("PSYNC_FULLRESYNC");
    case PSYNC_NOT_SUPPORTED: return sdsnew("PSYNC_NOT_SUPPORTED");
    case PSYNC_TRY_LATER: return sdsnew("PSYNC_TRY_LATER");
    case PSYNC_FULLRESYNC_DUAL_CHANNEL: return sdsnew("PSYNC_FULLRESYNC_DUAL_CHANNEL");
    default: return sdsnew("Unknown result");
    }
}

int dualChannelReplMainConnSendHandshake(connection *conn, sds *err) {
    char llstr[LONG_STR_SIZE];
    ull2string(llstr, sizeof(llstr), server.rdb_client_id);
    *err = sendCommand(conn, "REPLCONF", "set-rdb-client-id", llstr, NULL);
    if (*err) return C_ERR;
    return C_OK;
}

int dualChannelReplMainConnRecvCapaReply(connection *conn, sds *err) {
    *err = receiveSynchronousResponse(conn);
    if (*err == NULL) return C_ERR;
    if ((*err)[0] == '-') {
        dualChannelServerLog(LL_NOTICE, "Primary does not understand REPLCONF identify: %s", *err);
        return C_ERR;
    }
    return C_OK;
}

int dualChannelReplMainConnSendPsync(connection *conn, sds *err) {
    if (server.debug_pause_after_fork) debugPauseProcess();
    if (replicaSendPsyncCommand(conn) == PSYNC_WRITE_ERROR) {
        dualChannelServerLog(LL_WARNING, "Aborting dual channel sync. Write error.");
        *err = sdsnew(connGetLastError(conn));
        return C_ERR;
    }
    return C_OK;
}

int dualChannelReplMainConnRecvPsyncReply(connection *conn, sds *err) {
    int psync_result = replicaProcessPsyncReply(conn);
    if (psync_result == PSYNC_WAIT_REPLY) return C_OK; /* Try again later... */

    if (psync_result == PSYNC_CONTINUE) {
        dualChannelServerLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Primary accepted a Partial Resynchronization%s",
                             server.repl_rdb_transfer_s != NULL ? ", RDB load in background." : ".");
        if (server.supervised_mode == SUPERVISED_SYSTEMD) {
            serverCommunicateSystemd("STATUS=PRIMARY <-> REPLICA sync: Partial Resynchronization accepted. Ready to "
                                     "accept connections in read-write mode.\n");
        }
        replResetStreamReader();
        dualChannelSyncHandlePsync();
        return C_OK;
    }
    *err = getTryPsyncString(psync_result);
    return C_ERR;
}

/* Replication: Replica side.
 * This connection handler fires after rdb-connection was initialized. We use it
 * to adjust the replica main for loading incremental changes into the local buffer. */
void dualChannelSetupMainConnForPsync(connection *conn) {
    char *err = NULL;
    int ret;

    switch (server.repl_state) {
    case REPL_STATE_SEND_HANDSHAKE:
        ret = dualChannelReplMainConnSendHandshake(conn, &err);
        if (ret == C_OK) server.repl_state = REPL_STATE_RECEIVE_CAPA_REPLY;
        break;
    case REPL_STATE_RECEIVE_CAPA_REPLY:
        ret = dualChannelReplMainConnRecvCapaReply(conn, &err);
        if (ret == C_ERR) {
            break;
        }
        if (ret == C_OK) server.repl_state = REPL_STATE_SEND_PSYNC;
        sdsfree(err);
        err = NULL;
        /* fall through */
    case REPL_STATE_SEND_PSYNC:
        ret = dualChannelReplMainConnSendPsync(conn, &err);
        if (ret == C_OK) server.repl_state = REPL_STATE_RECEIVE_PSYNC_REPLY;
        break;
    case REPL_STATE_RECEIVE_PSYNC_REPLY:
        ret = dualChannelReplMainConnRecvPsyncReply(conn, &err);
        if (ret == C_OK && server.repl_rdb_channel_state != REPL_DUAL_CHANNEL_STATE_NONE)
            server.repl_state = REPL_STATE_TRANSFER;
        /*  In case the RDB is already loaded, the repl_state will be set during establishPrimaryConnection. */
        break;
    default:
        serverPanic("Unexpected replication state: %d", server.repl_state);
    }

    if (ret == C_ERR) {
        dualChannelServerLog(LL_WARNING, "Aborting dual channel sync. Main channel psync result %d %s", ret, err ? err : "");
        cancelReplicationHandshake(1);
    }
    sdsfree(err);
}


int syncWithPrimaryHandleConnectingState(connection *conn) {
    serverLog(LL_NOTICE, "Non blocking connect for SYNC fired the event.");
    /* Delete the writable event so that the readable event remains
     * registered and we can wait for the PONG reply. */
    connSetReadHandler(conn, syncWithPrimary);
    connSetWriteHandler(conn, NULL);
    /* Send the PING, don't check for errors at all, we have the timeout
     * that will take care about this. */
    sds err = sendCommand(conn, "PING", NULL);
    if (err) {
        serverLog(LL_WARNING, "Sending command to primary in replication handshake: %s", err);
        sdsfree(err);
        return C_ERR;
    }
    return C_OK;
}

int syncWithPrimaryHandleReceivePingReplyState(connection *conn) {
    sds err = receiveSynchronousResponse(conn);

    /* The primary did not reply */
    if (err == NULL) return C_ERR;

    /* We accept only two replies as valid, a positive +PONG reply
     * (we just check for "+") or an authentication error.
     * Note that older versions of Redis OSS replied with "operation not
     * permitted" instead of using a proper error code, so we test
     * both. */
    if (err[0] != '+' && strncmp(err, "-NOAUTH", 7) != 0 && strncmp(err, "-NOPERM", 7) != 0 &&
        strncmp(err, "-ERR operation not permitted", 28) != 0) {
        serverLog(LL_WARNING, "Error reply to PING from primary: '%s'", err);
        sdsfree(err);
        return C_ERR;
    } else {
        serverLog(LL_NOTICE, "Primary replied to PING, replication can continue...");
    }
    sdsfree(err);
    return C_OK;
}

/* Send the handshake commands to the primary. REPLCONF uuid tells the primary the origin id of this node (multi-master). */
int syncWithPrimaryHandleSendHandshakeState(connection *conn) {
    sds err;
    /* AUTH with the primary if required. */
    if (server.primary_auth) {
        const char *user = server.primary_user;
        size_t user_len = user ? strlen(user) : 0;
        err = replicationSendAuth(conn, user, user_len, server.primary_auth, sdslen(server.primary_auth));
        if (err) goto err;
    }

    /* Set the replica port, so that primary's INFO command can list the
     * replica listening port correctly. */
    {
        sds portstr = getReplicaPortString();
        err = sendCommand(conn, "REPLCONF", "listening-port", portstr, NULL);
        sdsfree(portstr);
        if (err) goto err;
    }

    /* Set the replica ip, so that primary's INFO command can list the
     * replica IP address port correctly in case of port forwarding or NAT.
     * Skip REPLCONF ip-address if there is no replica-announce-ip option set. */
    if (server.replica_announce_ip) {
        err = sendCommand(conn, "REPLCONF", "ip-address", server.replica_announce_ip, NULL);
        if (err) goto err;
    }

    /* Inform the primary of our (replica) capabilities.
     *
     * EOF: supports EOF-style RDB transfer for diskless replication.
     * PSYNC2: supports PSYNC v2, so understands +CONTINUE <new repl ID>.
     * skip-rdb-checksum: supports skipping RDB checksum during full sync.
     *                    Inform the primary of this capa only during diskless sync
     *                    using a connection that has integrity checks (such as TLS).
     *                    In non-diskless sync, or non-integrity-checked connection, there is more
     *                    concern for data corruption so we keep this extra layer of detection.
     *
     * The primary will ignore capabilities it does not understand. */

    // we can ignore primary's conditions when sending capa (is_primary_stream_verified=1)
    int send_skip_rdb_checksum_capa = replicationSupportSkipRDBChecksum(conn, useDisklessLoad(), 1);
    char *argv[15] = {"REPLCONF", "capa", "eof", "capa", "psync2", NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL};
    size_t lens[15] = {8, 4, 3, 4, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
    int argc = 5;
    if (send_skip_rdb_checksum_capa) {
        argv[argc] = "capa";
        lens[argc] = strlen("capa");
        argc++;
        argv[argc] = REPLICA_CAPA_SKIP_RDB_CHECKSUM_STR;
        lens[argc] = strlen(REPLICA_CAPA_SKIP_RDB_CHECKSUM_STR);
        argc++;
    }
    /* Inline commands require direct loading and modules that handle forkless operations. */
    if (server.repl_diskless_load != REPL_DISKLESS_LOAD_SWAPDB && moduleAllModulesHandleForkless() &&
        !(server.active_replica && server.multi_master)) {
        argv[argc] = "capa";
        lens[argc] = strlen("capa");
        argc++;
        argv[argc] = REPLICA_CAPA_INBAND_REPL_STR;
        lens[argc] = strlen(REPLICA_CAPA_INBAND_REPL_STR);
        argc++;
    }
    if (server.dual_channel_replication && !(server.active_replica && server.multi_master)) {
        argv[argc] = "capa";
        lens[argc] = strlen("capa");
        argc++;
        argv[argc] = "dual-channel";
        lens[argc] = strlen("dual-channel");
        argc++;
    }
    compressionAlgo advertised_algo = replCompressionAlgorithm();
    argc = appendReplCompressionCapabilities(argv, lens, sizeof(argv) / sizeof(*argv), argc,
                                             advertised_algo);
    err = sendCommandArgv(conn, argc, argv, lens);
    if (err) goto err;
    server.repl_compression_advertised = advertised_algo;

    /* Inform the primary of our (replica) version. */
    err = sendCommand(conn, "REPLCONF", "version", VALKEY_VERSION, NULL);
    if (err) goto err;

    err = sendCommand(conn, "REPLCONF", "uuid", server.mm_origin_id, NULL);
    if (err) goto err;

    /* Inform the primary of our (replica) node name. */
    if (server.cluster_enabled) {
        char *argv[] = {"REPLCONF", "SET-CLUSTER-NODE-ID", server.cluster->myself->name};
        size_t lens[] = {strlen(argv[0]), strlen(argv[1]), CLUSTER_NAMELEN};
        err = sendCommandArgv(conn, 3, argv, lens);
        if (err) goto err;
    }

    return C_OK;

err:
    serverLog(LL_WARNING, "Sending command to primary in replication handshake: %s", err);
    sdsfree(err);
    return C_ERR;
}

int syncWithPrimaryHandleReceiveAuthReplyState(connection *conn) {
    if (server.primary_auth) {
        sds err = receiveSynchronousResponse(conn);
        if (err == NULL) return C_ERR;
        if (err[0] == '-') {
            serverLog(LL_WARNING, "Unable to AUTH to PRIMARY: %s", err);
            sdsfree(err);
            return C_ERR;
        }
        sdsfree(err);
    }
    return C_OK;
}

int syncWithPrimaryHandleReceivePortReplyState(connection *conn) {
    sds err = receiveSynchronousResponse(conn);
    if (err == NULL) return C_ERR;
    /* Ignore the error if any, not all the Redis OSS versions support
     * REPLCONF listening-port. */
    if (err[0] == '-') {
        serverLog(LL_NOTICE,
                  "(Non critical) Primary does not understand "
                  "REPLCONF listening-port: %s",
                  err);
    }
    sdsfree(err);
    return C_OK;
}

int syncWithPrimaryHandleReceiveIPReplyState(connection *conn) {
    if (server.replica_announce_ip) {
        sds err = receiveSynchronousResponse(conn);
        if (err == NULL) return C_ERR;
        /* Ignore the error if any, not all the Redis OSS versions support
         * REPLCONF ip-address. */
        if (err[0] == '-') {
            serverLog(LL_NOTICE,
                      "(Non critical) Primary does not understand "
                      "REPLCONF ip-address: %s",
                      err);
        }
        sdsfree(err);
    }
    return C_OK;
}

int syncWithPrimaryHandleReceiveCapaReplyState(connection *conn) {
    sds err = receiveSynchronousResponse(conn);
    if (err == NULL) return C_ERR;
    /* Ignore the error if any, not all the Redis OSS versions support
     * REPLCONF capa. */
    if (err[0] == '-') {
        serverLog(LL_NOTICE,
                  "(Non critical) Primary does not understand "
                  "REPLCONF capa: %s",
                  err);
    }
    sdsfree(err);
    return C_OK;
}

int syncWithPrimaryHandleReceiveVersionReplyState(connection *conn) {
    sds err = receiveSynchronousResponse(conn);
    if (err == NULL) return C_ERR;
    /* Ignore the error if any. Valkey >= 8 supports REPLCONF VERSION. */
    if (err[0] == '-') {
        serverLog(LL_NOTICE,
                  "(Non critical) Primary does not understand "
                  "REPLCONF VERSION: %s",
                  err);
    }
    sdsfree(err);
    return C_OK;
}

/* Read the reply to REPLCONF uuid. An error is not critical: an older primary does not know this option. */
int syncWithPrimaryHandleReceiveUUIDReplyState(connection *conn) {
    sds err = receiveSynchronousResponse(conn);
    if (err == NULL) return C_ERR;
    if (err[0] == '-') {
        serverLog(LL_NOTICE,
                  "(Non critical) Primary does not understand "
                  "REPLCONF uuid: %s",
                  err);
    }
    sdsfree(err);
    return C_OK;
}

int syncWithPrimaryHandleReceiveNodeIDReplyState(connection *conn) {
    sds err = receiveSynchronousResponse(conn);
    if (err == NULL) return C_ERR;
    /* Ignore the error if any, we don't care if it failed, it is best effort. */
    if (err[0] == '-') {
        serverLog(LL_NOTICE,
                  "(Non critical) Primary does not understand "
                  "REPLCONF SET-CLUSTER-NODE-ID: %s",
                  err);
    }
    sdsfree(err);
    return C_OK;
}

int syncWithPrimaryHandleSendPsyncState(connection *conn) {
    /* Debug hook: pause the replica right before it sends PSYNC to its
     * primary, so a test can put the primary into a transient (e.g. BUSY)
     * state and deterministically reproduce the PSYNC -> SYNC downgrade race. */
    if (server.debug_pause_before_psync) {
        server.debug_pause_before_psync = 0;
        debugPauseProcess();
    }

    if (replicaSendPsyncCommand(conn) == PSYNC_WRITE_ERROR) {
        sds err = sdsnew("Write error sending the PSYNC command.");
        abortFailover(err);
        serverLog(LL_WARNING, "Sending command to primary in replication handshake: %s", err);
        sdsfree(err);
        return C_ERR;
    }
    return C_OK;
}

void syncWithPrimaryHandleError(connection **conn) {
    connClose(*conn);
    *conn = NULL;
    server.repl_transfer_s = NULL;
    if (server.repl_rdb_transfer_s) {
        connClose(server.repl_rdb_transfer_s);
        server.repl_rdb_transfer_s = NULL;
    }
    replicationAbortSyncTransfer();
    server.repl_state = REPL_STATE_CONNECT;
}

/*
 * Dual channel for full sync
 *
 * * Motivation *
 *  - Reduce primary memory load. We do that by moving the COB tracking to the replica side. This also decrease
 *    the chance for COB overruns. Note that primary's input buffer limits at the replica side are less restricted
 *    then primary's COB as the replica plays less critical part in the replication group. While increasing the
 *    primary's COB may end up with primary reaching swap and clients suffering, at replica side we're more at
 *    ease with it. Larger COB means better chance to sync successfully.
 *  - Reduce primary main process CPU load. By opening a new, dedicated channel for the RDB transfer, child
 *    processes can have direct access to the new channel. Due to TLS connection restrictions, this was not
 *    possible using one main channel. We eliminate the need for the child process to use the primary's
 *    child-proc -> main-proc pipeline, thus freeing up the main process to process clients queries.
 *
 * * High level interface design *
 *  - Dual channel sync begins when the replica sends a REPLCONF capa dual-channel to the primary during initial
 *    handshake. This allows the replica to verify whether the primary supports dual-channel-replication and, if
 *    so, state that this is the replica's main channel, which is not used for snapshot transfer.
 *  - When replica lacks sufficient data for PSYNC, the primary will send +DUALCHANNELSYNC response instead
 *    of RDB data. As a next step, the replica creates a new channel (rdb-channel) and configures it against
 *    the primary with the appropriate capabilities and requirements. The replica then requests a sync
 *    using the RDB channel.
 *  - Prior to forking, the primary sends the replica the snapshot's end repl-offset, and attaches the replica
 *    to the replication backlog to keep repl data until the replica requests psync. The replica uses the main
 *    channel to request a PSYNC starting at the snapshot end offset.
 *  - The primary main threads sends incremental changes via the main channel, while the bgsave process
 *    sends the RDB directly to the replica via the rdb-channel. As for the replica, the incremental
 *    changes are stored on a local buffer, while the RDB is loaded into memory.
 *  - Once the replica completes loading the rdb, it drops the rdb channel and streams the accumulated incremental
 *    changes into memory. Repl steady state continues normally.
 *
 * * Replica state machine *
 * ┌───────────────────┐             Dual channel sync
 * │RECEIVE_PING_REPLY │          ┌──────────────────────────────────────────────────────────────┐
 * └────────┬──────────┘          │     RDB channel states               Main channel state      │
 *          │+PONG                │     ┌────────────────────────────┐   ┌───────────────────┐   │
 * ┌────────▼──────────┐        ┌─┼─────►DUAL_CHANNEL_SEND_HANDSHAKE │ ┌─►SEND_HANDSHAKE     │   │
 * │SEND_HANDSHAKE     │        │ │     └────┬───────────────────────┘ │ └──┬────────────────┘   │
 * └────────┬──────────┘        │ │          │                         │    │REPLCONF set-rdb-client-id
 *          │                   │ │  ┌───────▼───────────────────────┐ │ ┌──▼────────────────┐   │
 * ┌────────▼──────────┐        │ │  │DUAL_CHANNEL_RECEIVE_AUTH_REPLY│ │ │RECEIVE_CAPA_REPLY │   │
 * │RECEIVE_AUTH_REPLY │        │ │  └───────┬───────────────────────┘ │ └──┬────────────────┘   │
 * └────────┬──────────┘        │ │          │+OK                      │    │+OK                 │
 *          │+OK                │ │  ┌───────▼───────────────────────┐ │ ┌──▼────────────────┐   │
 * ┌────────▼──────────┐        │ │  │DUAL_CHANNEL_RECEIVE_REPLCONF_REPLY│SEND_PSYNC         │   │
 * │RECEIVE_PORT_REPLY │        │ │  └───────┬───────────────────────┘ │ └──┬────────────────┘   │
 * └────────┬──────────┘        │ │          │+OK                      │    │PSYNC use snapshot  │
 *          │+OK                │ │  ┌───────▼───────────────────┐     │    │end-offset provided │
 * ┌────────▼──────────┐        │ │  │DUAL_CHANNEL_RECEIVE_ENDOFF│     │    │by the primary      │
 * │RECEIVE_IP_REPLY   │        │ │  └───────┬───────────────────┘     │ ┌──▼────────────────┐   │
 * └────────┬──────────┘        │ │          │$ENDOFF                  │ │RECEIVE_PSYNC_REPLY│   │
 *          │+OK                │ │          ├─────────────────────────┘ └──┬────────────────┘   │
 * ┌────────▼──────────┐        │ │          │                              │+CONTINUE           │
 * │RECEIVE_CAPA_REPLY │        │ │  ┌───────▼───────────────┐           ┌──▼────────────────┐   │
 * └────────┬──────────┘        │ │  │DUAL_CHANNEL_RDB_LOAD  │           │TRANSFER           │   │
 *          │+OK                │ │  └───────┬───────────────┘           └─────┬─────────────┘   │
 * ┌────────▼─────────────┐     │ │          │Done loading                     │                 │
 * │RECEIVE_VERSION_REPLY │     │ │  ┌───────▼───────────────┐                 │                 │
 * └────────┬─────────────┘     │ │  │DUAL_CHANNEL_RDB_LOADED│                 │                 │
 *          │+OK                │ │  └───────┬───────────────┘                 │                 │
 * ┌────────▼───┐               │ │          │                                 │                 │
 * │SEND_PSYNC  │               │ │          │Replica loads local replication  │                 │
 * └─┬──────────┘               │ │          │buffer into memory               │                 │
 *   │PSYNC (use cached-primary)│ │          └─────────┬───────────────────────┘                 │
 * ┌─▼─────────────────┐        │ │                    │                                         │
 * │RECEIVE_PSYNC_REPLY│        │ └────────────────────┼─────────────────────────────────────────┘
 * └────────┬─┬────────┘        │                      │
 * +CONTINUE│ │+DUALCHANNELSYNC │                      │
 *   │      │ └─────────────────┘                      │
 *   │      │+FULLRESYNC                               │
 *   │    ┌─▼─────────────────┐                   ┌────▼──────────────┐
 *   │    │TRANSFER           ├───────────────────►CONNECTED          │
 *   │    └───────────────────┘                   └────▲──────────────┘
 *   │                                                 │
 *   └─────────────────────────────────────────────────┘
 */
/* This handler fires when the non blocking connect was able to
 * establish a connection with the primary. */
void syncWithPrimary(connection *conn) {
    char tmpfile[256];
    int psync_result;

    /* If this event fired after the user turned the instance into a primary
     * with REPLICAOF NO ONE we must just return ASAP. */
    if (server.repl_state == REPL_STATE_NONE) {
        connClose(conn);
        return;
    }

    /* Check for errors in the socket: after a non blocking connect() we
     * may find that the socket is in error state. */
    if (connGetState(conn) != CONN_STATE_CONNECTED) {
        serverLog(LL_WARNING, "Error condition on socket for SYNC: %s", connGetLastError(conn));
        syncWithPrimaryHandleError(&conn);
        return;
    }
    switch (server.repl_state) {
    /* Send a PING to check the primary is able to reply without errors. */
    case REPL_STATE_CONNECTING:
        if (syncWithPrimaryHandleConnectingState(conn) == C_ERR) {
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_state = REPL_STATE_RECEIVE_PING_REPLY;
        return;
    /* Receive the PONG command. */
    case REPL_STATE_RECEIVE_PING_REPLY:
        if (syncWithPrimaryHandleReceivePingReplyState(conn) == C_ERR) {
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_state = REPL_STATE_SEND_HANDSHAKE;
        /* fall through */
    case REPL_STATE_SEND_HANDSHAKE:
        if (syncWithPrimaryHandleSendHandshakeState(conn) == C_ERR) {
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_state = REPL_STATE_RECEIVE_AUTH_REPLY;
        return;
    /* Receive AUTH reply. */
    case REPL_STATE_RECEIVE_AUTH_REPLY:
        if (syncWithPrimaryHandleReceiveAuthReplyState(conn) == C_ERR) {
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_state = REPL_STATE_RECEIVE_PORT_REPLY;
        if (server.primary_auth) return;
        /* fall through */
    /* Receive REPLCONF listening-port reply. */
    case REPL_STATE_RECEIVE_PORT_REPLY:
        if (syncWithPrimaryHandleReceivePortReplyState(conn) == C_ERR) {
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_state = REPL_STATE_RECEIVE_IP_REPLY;
        return;
    /* Receive REPLCONF ip-address reply. */
    case REPL_STATE_RECEIVE_IP_REPLY:
        if (syncWithPrimaryHandleReceiveIPReplyState(conn) == C_ERR) {
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_state = REPL_STATE_RECEIVE_CAPA_REPLY;
        if (server.replica_announce_ip) return;
        /* fall through */
    /* Receive CAPA reply. */
    case REPL_STATE_RECEIVE_CAPA_REPLY:
        if (syncWithPrimaryHandleReceiveCapaReplyState(conn) == C_ERR) {
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_state = REPL_STATE_RECEIVE_VERSION_REPLY;
        return;
    /* Receive VERSION reply. */
    case REPL_STATE_RECEIVE_VERSION_REPLY:
        if (syncWithPrimaryHandleReceiveVersionReplyState(conn) == C_ERR) {
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_state = REPL_STATE_RECEIVE_UUID_REPLY;
        return;
    case REPL_STATE_RECEIVE_UUID_REPLY:
        if (syncWithPrimaryHandleReceiveUUIDReplyState(conn) == C_ERR) {
            syncWithPrimaryHandleError(&conn);
            return;
        }
        if (server.cluster_enabled) {
            server.repl_state = REPL_STATE_RECEIVE_NODEID_REPLY;
            return;
        } else {
            server.repl_state = REPL_STATE_SEND_PSYNC;
            goto case_send_psync;
        }
    /* Receive REPLCONF SET-CLUSTER-NODE-ID reply. */
    case REPL_STATE_RECEIVE_NODEID_REPLY:
        if (syncWithPrimaryHandleReceiveNodeIDReplyState(conn) == C_ERR) {
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_state = REPL_STATE_SEND_PSYNC;
        /* fall through */
    /* Try a partial resynchronization. If we don't have a cached primary
     * replicaSendPsyncCommand() will at least try to use PSYNC
     * to start a full resynchronization so that we get the primary replid
     * and the global offset, to try a partial resync at the next
     * reconnection attempt. */
    case REPL_STATE_SEND_PSYNC:
    case_send_psync:
        if (syncWithPrimaryHandleSendPsyncState(conn) == C_ERR) {
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_state = REPL_STATE_RECEIVE_PSYNC_REPLY;
        return;
    /* If reached this point, we should be in REPL_STATE_RECEIVE_PSYNC_REPLY. */
    default:
        if (server.repl_state != REPL_STATE_RECEIVE_PSYNC_REPLY) {
            serverLog(LL_WARNING,
                      "syncWithPrimary(): state machine error, "
                      "state should be RECEIVE_PSYNC but is %d",
                      server.repl_state);
            syncWithPrimaryHandleError(&conn);
            return;
        }
    }

    psync_result = replicaProcessPsyncReply(conn);
    if (psync_result == PSYNC_WAIT_REPLY) return; /* Try again later... */

    /* Check the status of the planned failover. We expect PSYNC_CONTINUE,
     * but there is nothing technically wrong with a full resync which
     * could happen in edge cases. */
    if (server.failover_state == FAILOVER_IN_PROGRESS) {
        if (psync_result == PSYNC_CONTINUE || psync_result == PSYNC_FULLRESYNC ||
            psync_result == PSYNC_FULLRESYNC_DUAL_CHANNEL) {
            clearFailoverState(true);
        } else {
            abortFailover("Failover target rejected psync request");
            return;
        }
    }

    /* If the primary is in a transient error, we should try to PSYNC
     * from scratch later, so go to the error path. This happens when
     * the server is loading the dataset or is not connected with its
     * primary and so forth. */
    if (psync_result == PSYNC_TRY_LATER) {
        syncWithPrimaryHandleError(&conn);
        return;
    }

    /* Note: if PSYNC does not return WAIT_REPLY, it will take care of
     * uninstalling the read handler from the file descriptor. */

    if (psync_result == PSYNC_CONTINUE) {
        serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync: Primary accepted a Partial Resynchronization.");
        if (server.supervised_mode == SUPERVISED_SYSTEMD) {
            serverCommunicateSystemd("STATUS=PRIMARY <-> REPLICA sync: Partial Resynchronization accepted. Ready to "
                                     "accept connections in read-write mode.\n");
        }
        replResetStreamReader();
        return;
    }

    /* Mark the beginning of the full sync */
    elapsedStart(&server.repl_full_sync_start_time);

    /* Fall back to SYNC if needed. Otherwise, psync_result == PSYNC_FULLRESYNC
     * and the server.primary_replid and primary_initial_offset are
     * already populated. */
    if (psync_result == PSYNC_NOT_SUPPORTED) {
        serverLog(LL_NOTICE, "Retrying with SYNC...");
        if (connSyncWrite(conn, "SYNC\r\n", 6, server.repl_syncio_timeout * 1000) == -1) {
            serverLog(LL_WARNING, "I/O error writing to PRIMARY: %s", connGetLastError(conn));
            syncWithPrimaryHandleError(&conn);
            return;
        }
    }

    /* Prepare a suitable temp file for bulk transfer */
    if (!useDisklessLoad()) {
        int dfd = -1, maxtries = 5;
        while (maxtries--) {
            snprintf(tmpfile, 256, "temp-%d.%ld.rdb", (int)server.unixtime, (long int)getpid());
            dfd = open(tmpfile, O_CREAT | O_WRONLY | O_EXCL, 0666);
            if (dfd != -1) break;
            /* We save the errno of open to prevent some systems from modifying it after
             * the sleep call. For example, sleep in Mac will change errno to ETIMEDOUT. */
            int saved_errno = errno;
            sleep(1);
            errno = saved_errno;
        }
        if (dfd == -1) {
            serverLog(LL_WARNING, "Opening the temp file needed for PRIMARY <-> REPLICA synchronization: %s",
                      strerror(errno));
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_transfer_tmpfile = zstrdup(tmpfile);
        server.repl_transfer_fd = dfd;
    }

    /* Using dual-channel-replication, the primary responded +DUALCHANNELSYNC. We need to
     * initialize the RDB channel. */
    if (psync_result == PSYNC_FULLRESYNC_DUAL_CHANNEL) {
        /* Create RDB connection */
        server.repl_rdb_transfer_s = connCreate(connTypeOfReplication());
        /* Tag connection as high-priority before connecting so non-blocking connect and
         * subsequent RDB transfer events are registered with QoS priority. */
        connSetPriority(server.repl_rdb_transfer_s, true);
        if (connConnect(server.repl_rdb_transfer_s, server.primary_host, server.primary_port, server.bind_source_addr,
                        server.repl_mptcp, dualChannelFullSyncWithPrimary) == C_ERR) {
            dualChannelServerLog(LL_WARNING, "Unable to connect to Primary: %s",
                                 connGetLastError(server.repl_rdb_transfer_s));
            connClose(server.repl_rdb_transfer_s);
            server.repl_rdb_transfer_s = NULL;
            syncWithPrimaryHandleError(&conn);
            return;
        }
        if (connSetReadHandler(conn, NULL) == C_ERR) {
            char conninfo[CONN_INFO_LEN];
            dualChannelServerLog(LL_WARNING, "Can't clear main connection handler: %s (%s)", strerror(errno),
                                 connGetInfo(conn, conninfo, sizeof(conninfo)));
            syncWithPrimaryHandleError(&conn);
            return;
        }
        server.repl_rdb_channel_state = REPL_DUAL_CHANNEL_SEND_HANDSHAKE;
        return;
    }

    if (!useDisklessLoad()) {
        /* Only create the Bio thread once the first piece of data is sent by the primary */
        if (connSetReadHandler(conn, receiveRDBinBioThreadSingleChannel) == C_ERR) {
            char conninfo[CONN_INFO_LEN];
            serverLog(LL_WARNING, "Can't create readable event for Bio SYNC: %s (%s)", strerror(errno),
                      connGetInfo(conn, conninfo, sizeof(conninfo)));
            syncWithPrimaryHandleError(&conn);
            return;
        }
    } else {
        /* Set up the non blocking download of the bulk file. */
        if (connSetReadHandler(conn, replicaReceiveRDBFromPrimaryToMemory) == C_ERR) {
            char conninfo[CONN_INFO_LEN];
            serverLog(LL_WARNING, "Can't create readable event for SYNC: %s (%s)", strerror(errno),
                      connGetInfo(conn, conninfo, sizeof(conninfo)));
            syncWithPrimaryHandleError(&conn);
            return;
        }
    }
    server.repl_state = REPL_STATE_TRANSFER;
    server.repl_transfer_size = -1;
    server.repl_transfer_read = 0;
    server.repl_transfer_last_fsync_off = 0;
    server.repl_transfer_lastio = server.unixtime;
    server.bio_repl_transfer_size = -1;
    server.bio_repl_transfer_read = 0;
}

int connectWithPrimary(void) {
    server.repl_compression_advertised = REPL_COMPRESSION_CAPA_UNKNOWN;
    server.repl_transfer_s = connCreate(connTypeOfReplication());
    /* Tag main replication connection as high-priority before connecting so handshake,
     * heartbeat pings, and PSYNC streaming are processed with QoS priority. */
    connSetPriority(server.repl_transfer_s, true);
    if (connConnect(server.repl_transfer_s, server.primary_host, server.primary_port, server.bind_source_addr,
                    server.repl_mptcp, syncWithPrimary) == C_ERR) {
        serverLog(LL_WARNING, "Unable to connect to PRIMARY: %s", connGetLastError(server.repl_transfer_s));
        connClose(server.repl_transfer_s);
        server.repl_transfer_s = NULL;
        return C_ERR;
    }


    server.repl_transfer_lastio = server.unixtime;
    server.repl_state = REPL_STATE_CONNECTING;
    serverLog(LL_NOTICE, "PRIMARY <-> REPLICA sync started");
    return C_OK;
}

void resetBioRDBSaveState(void) {
    server.bio_repl_transfer_size = 0;
    server.bio_repl_transfer_read = 0;
    server.replica_bio_disk_save_state = REPL_BIO_DISK_SAVE_STATE_NONE;
}

/* In disk-based replication, replica will open a temp db file to store the RDB file.
 * Before entering the REPL_STATE_TRANSFER or after entering the REPL_STATE_TRANSFER,
 * if an error occurs, we need to clean up related resources, such as closing the tmp
 * file fd and deleting the temp file.
 *
 * Noted that repl_transfer_fd and repl_transfer_tmpfile should be set/unset together. */
void cleanupTransferResources(void) {
    if (server.repl_transfer_fd == -1) {
        serverAssert(server.repl_transfer_tmpfile == NULL);
        return;
    }

    serverAssert(server.repl_transfer_tmpfile != NULL);
    close(server.repl_transfer_fd);
    bg_unlink(server.repl_transfer_tmpfile);
    zfree(server.repl_transfer_tmpfile);
    server.repl_transfer_tmpfile = NULL;
    server.repl_transfer_fd = -1;
}

/* This function can be called when a non blocking connection is currently
 * in progress to undo it.
 * Never call this function directly, use cancelReplicationHandshake() instead.
 */
void undoConnectWithPrimary(void) {
    if (server.repl_transfer_s == NULL) return;

    connClose(server.repl_transfer_s);
    server.repl_transfer_s = NULL;
    server.repl_full_sync_start_time = 0;
}

/* Abort the async download of the bulk dataset while SYNC-ing with primary.
 * Never call this function directly, use cancelReplicationHandshake() instead.
 */
void replicationAbortSyncTransfer(void) {
    undoConnectWithPrimary();
    cleanupTransferResources();
    server.repl_full_sync_start_time = 0;
}

/* This function aborts a non blocking replication attempt if there is one
 * in progress, by canceling the non-blocking connect attempt or
 * the initial bulk transfer.
 *
 * If there was a replication handshake in progress 1 is returned and
 * the replication state (server.repl_state) set to REPL_STATE_CONNECT.
 *
 * Otherwise, zero is returned and no operation is performed at all. */
int cancelReplicationHandshake(int reconnect) {
    if (bioPendingJobsOfType(BIO_RDB_SAVE)) {
        /* Wait for the disk-saving bio thread to notice the abort flag
         * and exit. If it is blocked in a socket read this stalls the
         * main thread for up to repl_syncio_timeout. */
        server.replica_bio_abort_save = 1;
        bioDrainWorker(BIO_RDB_SAVE);
        server.replica_bio_abort_save = 0;
    }
    resetBioRDBSaveState();
    if (server.repl_rdb_channel_state != REPL_DUAL_CHANNEL_STATE_NONE) {
        replicationAbortDualChannelSyncTransfer();
    }
    if (server.repl_state == REPL_STATE_TRANSFER) {
        replicationAbortSyncTransfer();
        server.repl_state = REPL_STATE_CONNECT;
    } else if (server.repl_state == REPL_STATE_CONNECTING || replicaIsInHandshakeState()) {
        undoConnectWithPrimary();
        server.repl_state = REPL_STATE_CONNECT;
    } else {
        return 0;
    }
    repl_handshake_cancellations++;

    if (!reconnect) return 1;

    if (server.multi_master && listLength(server.upstreams) > 1) {
        selectConfiguredUpstreamAsPrimary(1);
    }

    /* try to re-connect without waiting for replicationCron, this is needed
     * for the "diskless loading short read" test. */
    if (server.primary_host) {
        serverLog(LL_NOTICE, "Reconnecting to PRIMARY %s:%d after failure", server.primary_host, server.primary_port);
        connectWithPrimary();
    }

    return 1;
}

/* Returns true if server.cached_primary already matches our current replication
 * ID and offset. */
static bool cachedPrimaryMatchesMyself(void) {
    return server.cached_primary != NULL && server.cached_primary->repl_data->reploff == server.primary_repl_offset &&
           memcmp(server.cached_primary->repl_data->replid, server.replid, CONFIG_RUN_ID_SIZE) == 0;
}

/* Set replication to the specified primary address and port. */
void replicationSetPrimary(char *ip, int port, int full_sync_required, bool disconnect_blocked) {
    int was_primary = server.primary_host == NULL;

    sdsfree(server.primary_host);
    server.primary_host = NULL;
    if (server.primary) {
        /* When joining 'myself' to a new primary, set the dont_cache_primary flag
         * if a full sync is required. This happens when 'myself' was previously
         * part of a different shard from the new primary. Since 'myself' does not
         * have the replication history of the shard it is joining, clearing the
         * cached primary is necessary to ensure proper replication behavior. */
        server.primary->flag.dont_cache_primary = full_sync_required;
        /* The primary may be the client running this command, which is still
         * in use until the command returns. */
        if (server.primary == server.current_client)
            freeClientAsync(server.primary);
        else
            freeClient(server.primary);
    }

    replyBlockingClearPrimaryState(was_primary);
    /* Setting primary_host only after the call to freeClient since it calls
     * replicationHandlePrimaryDisconnection which can trigger a re-connect
     * directly from within that call. */
    server.primary_host = sdsnew(ip);
    server.primary_port = port;
    replicationMMUpdateActive();
    refreshConfiguredUpstreamsFromPrimary();
    syncUpstreamRuntimeWithConfigured();

    /* Clients blocked in primary, now replica.
     * Note that we need to set the new primary first
     * since unblocking clients require redirecting to the new primary */
    if (disconnect_blocked)
        disconnectOrRedirectAllBlockedClients();

    /* Update oom_score_adj */
    setOOMScoreAdj(-1);

    /* Here we don't disconnect with replicas, since they may hopefully be able
     * to partially resync with us. We will disconnect with replicas and force
     * them to resync with us when changing replid on partially resync with new
     * primary, or finishing transferring RDB and preparing loading DB on full
     * sync with new primary. */

    cancelReplicationHandshake(0);

    /* Before destroying our primary state, create a cached primary using
     * our own parameters, to later PSYNC with the new primary. */
    if (full_sync_required) {
        replicationDiscardCachedPrimary();
    } else if (was_primary && !cachedPrimaryMatchesMyself()) {
        /* In cluster mode a restarted replica also gets here, since
         * primary_host isn't set at startup. loadDataFromDisk() may already
         * have restored a cached primary with our replid and offset, in the
         * DB of the replication stream. Keep it: a PSYNC continues the stream
         * without a SELECT, while a synthesized one would be in DB 0. A cached
         * primary with another replid or offset is from an earlier point of
         * our history, e.g. one cached late after REPLICAOF NO ONE, and must
         * not be used to PSYNC. */
        replicationDiscardCachedPrimary();
        replicationCachePrimaryUsingMyself();
    }

    /* Fire the role change modules event. */
    moduleFireServerEvent(VALKEYMODULE_EVENT_REPLICATION_ROLE_CHANGED, VALKEYMODULE_EVENT_REPLROLECHANGED_NOW_REPLICA,
                          NULL);

    /* Fire the primary link modules event. */
    if (server.repl_state == REPL_STATE_CONNECTED)
        moduleFireServerEvent(VALKEYMODULE_EVENT_PRIMARY_LINK_CHANGE, VALKEYMODULE_SUBEVENT_PRIMARY_LINK_DOWN, NULL);

    server.repl_state = REPL_STATE_CONNECT;
    /* Allow trying dual-channel-replication with the new primary. If new primary doesn't
     * support dual-channel-replication, we will set to 0 afterwards. */
    serverLog(LL_NOTICE, "Connecting to PRIMARY %s:%d", server.primary_host, server.primary_port);
    connectWithPrimary();
}

/* Cancel replication, setting the instance as a primary itself. */
void replicationUnsetPrimary(void) {
    if (server.primary_host == NULL) return; /* Nothing to do. */

    /* Fire the primary link modules event. */
    if (server.repl_state == REPL_STATE_CONNECTED)
        moduleFireServerEvent(VALKEYMODULE_EVENT_PRIMARY_LINK_CHANGE, VALKEYMODULE_SUBEVENT_PRIMARY_LINK_DOWN, NULL);

    /* Clear primary_host first, since the freeClient calls
     * replicationHandlePrimaryDisconnection which can attempt to re-connect. */
    sdsfree(server.primary_host);
    server.primary_host = NULL;
    replicationMMUpdateActive();
    refreshConfiguredUpstreamsFromPrimary();
    syncUpstreamRuntimeWithConfigured();
    if (server.primary && server.primary == server.current_client) {
        /* The primary is running this command, so it is still in use until the
         * command returns. Free it then instead of caching it. */
        server.primary->flag.dont_cache_primary = 1;
        freeClientAsync(server.primary);
    } else if (server.primary) {
        freeClient(server.primary);
    }
    replicationDiscardCachedPrimary();
    cancelReplicationHandshake(0);
    /* When a replica is turned into a primary, the current replication ID
     * (that was inherited from the primary at synchronization time) is
     * used as secondary ID up to the current offset, and a new replication
     * ID is created to continue with a new replication history. */
    shiftReplicationId();
    /* Disconnecting all the replicas is required: we need to inform replicas
     * of the replication ID change (see shiftReplicationId() call). However
     * the replicas will be able to partially resync with us, so it will be
     * a very fast reconnection. */
    disconnectReplicas();
    replFreeStreamReader();
    server.repl_state = REPL_STATE_NONE;
    syncUpstreamRuntimeWithConfigured();

    /* Serve nothing as a primary that is not on disk yet. */
    replyBlockingOnPromotion();

    /* We need to make sure the new primary will start the replication stream
     * with a SELECT statement. This is forced after a full resync, but
     * with PSYNC version 2, there is no need for full resync after a
     * primary switch. */
    server.replicas_eldb = -1;

    /* Update oom_score_adj */
    setOOMScoreAdj(-1);

    /* Once we turn from replica to primary, we consider the starting time without
     * replicas (that is used to count the replication backlog time to live) as
     * starting from now. Otherwise, the backlog will be freed after a
     * failover if replicas do not connect immediately. */
    server.repl_no_replicas_since = server.unixtime;

    /* Reset down time so it'll be ready for when we turn into replica again. */
    server.repl_down_since = 0;

    /* Reset full sync complete duration since we are no longer a replica */
    server.repl_full_sync_complete_duration_ms = -1;

    /* Fire the role change modules event. */
    moduleFireServerEvent(VALKEYMODULE_EVENT_REPLICATION_ROLE_CHANGED, VALKEYMODULE_EVENT_REPLROLECHANGED_NOW_PRIMARY,
                          NULL);

    /* Restart the AOF subsystem in case we shut it down during a sync when
     * we were still a replica. */
    if (server.aof_enabled && server.aof_state == AOF_OFF) restartAOFAfterSYNC();

    /* Cancel any ongoing atomic slot migrations */
    clusterCleanSlotImportsOnPromotion();
}

/* This function is called when the replica lose the connection with the
 * primary into an unexpected way. */
void replicationHandlePrimaryDisconnection(void) {
    /* Fire the primary link modules event. */
    if (server.repl_state == REPL_STATE_CONNECTED)
        moduleFireServerEvent(VALKEYMODULE_EVENT_PRIMARY_LINK_CHANGE, VALKEYMODULE_SUBEVENT_PRIMARY_LINK_DOWN, NULL);

    server.primary = NULL;

    /* If the primary link is lost while a dual-channel sync is streaming its
     * local buffer, abort the transfer so streaming stops cleanly. */
    if (server.repl_state == REPL_STATE_CONNECTED && server.repl_rdb_channel_state != REPL_DUAL_CHANNEL_STATE_NONE) {
        replicationAbortDualChannelSyncTransfer();
    }

    /* freeClient(primary) can be deferred via freeClientAsync when the client
     * has pending IO. By the time we run in that deferred context,
     * replicationUnsetPrimary()/replicationSetPrimary() may have already
     * finalized replication state. Only transition to REPL_STATE_CONNECT if
     * we were genuinely connected (REPL_STATE_CONNECTED) and primary_host is
     * still set. Otherwise, this is a stale deferred free and we must not
     * clobber the current state. */
    if (server.repl_state == REPL_STATE_CONNECTED && server.primary_host) {
        server.repl_state = REPL_STATE_CONNECT;
        server.repl_down_since = server.unixtime;
    } else if (server.repl_state == REPL_STATE_CONNECTED) {
        /* primary_host is NULL: deliberate unset in progress. */
        server.repl_state = REPL_STATE_NONE;
        server.repl_down_since = server.unixtime;
    }
    /* Any other repl_state means the state machine already moved on
     * (e.g. REPL_STATE_CONNECT, CONNECTING, NONE) — leave it untouched. */

    /* Tear down the replication stream reader so a later (possibly
     * uncompressed) primary stream isn't fed into stale frame state.
     * Idempotent when no reader exists. */
    replFreeStreamReader();
    syncUpstreamRuntimeWithConfigured();

    /* We lost connection with our primary, don't disconnect replicas yet,
     * maybe we'll be able to PSYNC with our primary later. We'll disconnect
     * the replicas only if we'll have to do a full resync with our primary. */

    /* Try to re-connect immediately rather than wait for replicationCron
     * waiting 1 second may risk backlog being recycled. */
    if (server.repl_state == REPL_STATE_CONNECT && server.primary_host) {
        if (server.multi_master && listLength(server.upstreams) > 1) {
            selectConfiguredUpstreamAsPrimary(1);
        }
        serverLog(LL_NOTICE, "Reconnecting to PRIMARY %s:%d", server.primary_host, server.primary_port);
        connectWithPrimary();
    }
}

/* REPLICAOF ADD|REMOVE <host> <port> and MULTIMASTER ADD|REMOVE <host> <port>. */
static void mmUpstreamCommand(client *c, const char *name) {
    int add = !strcasecmp(objectGetVal(c->argv[1]), "add");
    char *host = objectGetVal(c->argv[2]);
    long port;
    if (!server.multi_master) {
        addReplyErrorFormat(c, "%s %s requires multi-master yes", name, add ? "ADD" : "REMOVE");
        return;
    }
    if (add && c->flag.replica) {
        addReplyError(c, "Command is not valid when client is a replica.");
        return;
    }
    if (getRangeLongFromObjectOrReply(c, c->argv[3], 0, 65535, &port, "Invalid master port") != C_OK) return;
    if (add) {
        if (addConfiguredUpstreamEndpoint(host, port) != C_OK) {
            addReplyError(c, "Failed to add upstream endpoint");
            return;
        }
        if (server.primary_host == NULL) replicationSetPrimary(host, port, 0, true);
        mmMeshCommandAdd(host, port);
    } else {
        if (findConfiguredUpstreamNode(host, port) == NULL) {
            addReplyError(c, "No such configured upstream");
            return;
        }
        mmMeshCommandRemove(host, port);
        mmRemoveUpstream(host, port);
    }
    addReply(c, shared.ok);
}

void multimasterCommand(client *c) {
    if (c->argc == 2 && !strcasecmp(objectGetVal(c->argv[1]), "help")) {
        const char *help[] = {
            "ADD <host> <port>",
            "    Add an upstream (the same as REPLICAOF ADD). With multi-master-auto-mesh yes, the node joins the mesh of the upstream.",
            "REMOVE <host> <port>",
            "    Remove an upstream (the same as REPLICAOF REMOVE). With multi-master-auto-mesh yes, all nodes of the mesh remove it.",
            NULL};
        addReplyHelp(c, help);
        return;
    }
    if (server.cluster_enabled) {
        addReplyError(c, "MULTIMASTER not allowed in cluster mode.");
        return;
    }
    if (server.failover_state != NO_FAILOVER) {
        addReplyError(c, "MULTIMASTER not allowed while failing over.");
        return;
    }
    if (c->argc != 4) {
        addReplySubcommandSyntaxError(c);
        return;
    }
    mmUpstreamCommand(c, "MULTIMASTER");
}

void replicaofCommand(client *c) {
    /* REPLICAOF is not allowed in cluster mode as replication is automatically
     * configured using the current address of the primary node. */
    if (server.cluster_enabled) {
        addReplyError(c, "REPLICAOF not allowed in cluster mode.");
        return;
    }

    if (server.failover_state != NO_FAILOVER) {
        addReplyError(c, "REPLICAOF not allowed while failing over.");
        return;
    }

    if (c->argc == 4 && (!strcasecmp(objectGetVal(c->argv[1]), "add") || !strcasecmp(objectGetVal(c->argv[1]), "remove"))) {
        mmUpstreamCommand(c, "REPLICAOF");
        return;
    } else if (c->argc != 3) {
        addReplyErrorObject(c, shared.syntaxerr);
        return;
    }

    /* The special host/port combination "NO" "ONE" turns the instance
     * into a primary. Otherwise, the new primary address is set. */
    if (!strcasecmp(objectGetVal(c->argv[1]), "no") && !strcasecmp(objectGetVal(c->argv[2]), "one")) {
        if (server.primary_host) {
            replicationUnsetPrimary();
            sds client = catClientInfoShortString(sdsempty(), c, server.hide_user_data_from_log);
            serverLog(LL_NOTICE, "PRIMARY MODE enabled (user request from '%s')", client);
            sdsfree(client);
        }
        clearConfiguredUpstreams();
        mmMeshCommandLeave();
    } else {
        long port;

        if (c->flag.replica) {
            /* If a client is already a replica they cannot run this command,
             * because it involves flushing all replicas (including this
             * client) */
            addReplyError(c, "Command is not valid when client is a replica.");
            return;
        }

        if (getRangeLongFromObjectOrReply(c, c->argv[2], 0, 65535, &port, "Invalid master port") != C_OK) return;

        if (server.multi_master) {
            const char *repair_host = objectGetVal(c->argv[1]);
            char peer_ip[NET_IP_STR_LEN];
            int repair = server.active_replica && clientIsRReplayPeerLink(c) && c->repl_data->replica_uuid;
            if (repair && addressIsWildcard(repair_host) && connAddrPeerName(c->conn, peer_ip, sizeof(peer_ip), NULL) != -1)
                repair_host = peer_ip;
            if (addConfiguredUpstreamEndpoint(repair ? repair_host : objectGetVal(c->argv[1]), port) != C_OK) {
                addReplyError(c, "Failed to add upstream endpoint");
                return;
            }
            if (repair) {
                mmRepairRequestAdd(repair_host, port, c->repl_data->replica_uuid, 0);
                addReply(c, shared.ok);
                return;
            }

            mmMeshCommandAdd(objectGetVal(c->argv[1]), port);
            if (server.primary_host == NULL) {
                replicationSetPrimary(objectGetVal(c->argv[1]), port, 0, true);
            } else if (server.primary_host && !strcasecmp(server.primary_host, objectGetVal(c->argv[1])) &&
                       server.primary_port == port) {
                serverLog(LL_NOTICE, "REPLICAOF would result into synchronization "
                                     "with the primary we are already connected "
                                     "with. No operation performed.");
                addReplySds(c, sdsnew("+OK Already connected to specified "
                                      "master\r\n"));
                return;
            }
            addReply(c, shared.ok);
            return;
        }

        /* Check if we are already attached to the specified primary */
        if (server.primary_host && !strcasecmp(server.primary_host, objectGetVal(c->argv[1])) && server.primary_port == port) {
            serverLog(LL_NOTICE, "REPLICAOF would result into synchronization "
                                 "with the primary we are already connected "
                                 "with. No operation performed.");
            addReplySds(c, sdsnew("+OK Already connected to specified "
                                  "master\r\n"));
            return;
        }
        /* There was no previous primary or the user specified a different one,
         * we can continue. */
        replicationSetPrimary(objectGetVal(c->argv[1]), port, 0, true);
        sds client = catClientInfoShortString(sdsempty(), c, server.hide_user_data_from_log);
        serverLog(LL_NOTICE, "REPLICAOF %s:%d enabled (user request from '%s')", server.primary_host,
                  server.primary_port, client);
        sdsfree(client);
    }
    addReply(c, shared.ok);
}

/* ROLE command: provide information about the role of the instance
 * (primary or replica) and additional information related to replication
 * in an easy to process format.
 * In multi-master mode, as KeyDB: one upstream gives [active-replica|slave, host, port, state, offset],
 * more upstreams give an array of these entries. */
void roleCommand(client *c) {
    if (server.sentinel_mode) {
        sentinelRoleCommand(c);
        return;
    }

    if (server.primary_host == NULL) {
        listIter li;
        listNode *ln;
        void *mbcount;
        int replicas = 0;

        addReplyArrayLen(c, 3);
        addReplyBulkCBuffer(c, "master", 6);
        addReplyLongLong(c, server.primary_repl_offset);
        mbcount = addReplyDeferredLen(c);
        listRewind(server.replicas, &li);
        while ((ln = listNext(&li))) {
            client *replica = ln->value;
            char ip[NET_IP_STR_LEN], *replica_addr = replica->repl_data->replica_addr;

            if (!replica_addr) {
                if (connAddrPeerName(replica->conn, ip, sizeof(ip), NULL) == -1) continue;
                replica_addr = ip;
            }
            if (replica->repl_data->repl_state != REPLICA_STATE_ONLINE) continue;
            addReplyArrayLen(c, 3);
            addReplyBulkCString(c, replica_addr);
            addReplyBulkLongLong(c, replica->repl_data->replica_listening_port);
            addReplyBulkLongLong(c, replica->repl_data->repl_ack_off);
            replicas++;
        }
        setDeferredArrayLen(c, mbcount, replicas);
    } else {
        if (server.multi_master && server.upstreams && listLength(server.upstreams) > 0) {
            list *role_upstreams =
                (server.upstream_runtime && listLength(server.upstream_runtime) > 0) ? server.upstream_runtime : server.upstreams;
            unsigned long upstream_count = listLength(role_upstreams);
            if (upstream_count > 1) addReplyArrayLen(c, upstream_count);

            listIter li;
            listNode *ln;
            listRewind(role_upstreams, &li);
            while ((ln = listNext(&li)) != NULL) {
                const char *host = NULL;
                int port = 0;
                int is_current = 0;
                const char *state = "none";
                long long upstream_offset = -1;
                valkeyUpstreamRuntime *runtime = NULL;

                if (role_upstreams == server.upstream_runtime) {
                    runtime = listNodeValue(ln);
                    if (runtime == NULL || runtime->host == NULL) continue;
                    host = runtime->host;
                    port = runtime->port;
                    is_current = runtime->active_link;
                } else {
                    valkeyUpstream *upstream = listNodeValue(ln);
                    if (upstream == NULL || upstream->host == NULL) continue;
                    host = upstream->host;
                    port = upstream->port;
                    is_current = server.primary_host && !strcasecmp(server.primary_host, upstream->host) &&
                                 server.primary_port == upstream->port;
                }

                if (is_current) {
                    if (replicaIsInHandshakeState()) {
                        state = "handshake";
                    } else {
                        int repl_state = runtime ? runtime->repl_state : server.repl_state;
                        switch (repl_state) {
                        case REPL_STATE_NONE: state = "none"; break;
                        case REPL_STATE_CONNECT: state = "connect"; break;
                        case REPL_STATE_CONNECTING: state = "connecting"; break;
                        case REPL_STATE_TRANSFER: state = "sync"; break;
                        case REPL_STATE_CONNECTED: state = "connected"; break;
                        default: state = "unknown"; break;
                        }
                    }
                    if (runtime && runtime->reploff >= 0) {
                        upstream_offset = runtime->reploff;
                    } else if (server.primary) {
                        upstream_offset = server.primary->repl_data->reploff;
                    } else if (server.cached_primary) {
                        upstream_offset = server.cached_primary->repl_data->reploff;
                    }
                }

                addReplyArrayLen(c, 5);
                addReplyBulkCString(c, server.active_replica && !server.cluster_enabled ? "active-replica" : "slave");
                addReplyBulkCString(c, host);
                addReplyLongLong(c, port);
                addReplyBulkCString(c, state);
                addReplyLongLong(c, upstream_offset);
            }
            return;
        }

        char *replica_state = NULL;
        addReplyArrayLen(c, 5);
        addReplyBulkCBuffer(c, "slave", 5);
        addReplyBulkCString(c, server.primary_host);
        addReplyLongLong(c, server.primary_port);
        if (replicaIsInHandshakeState()) {
            replica_state = "handshake";
        } else {
            switch (server.repl_state) {
            case REPL_STATE_NONE: replica_state = "none"; break;
            case REPL_STATE_CONNECT: replica_state = "connect"; break;
            case REPL_STATE_CONNECTING: replica_state = "connecting"; break;
            case REPL_STATE_TRANSFER: replica_state = "sync"; break;
            case REPL_STATE_CONNECTED: replica_state = "connected"; break;
            default: replica_state = "unknown"; break;
            }
        }
        addReplyBulkCString(c, replica_state);
        addReplyLongLong(c, server.primary ? server.primary->repl_data->reploff : -1);
    }
}

/* Send a REPLCONF ACK command to the primary to inform it about the current
 * processed offset. If we are not connected with a primary, the command has
 * no effects. */
void replicationSendAck(void) {
    client *c = server.primary;

    if (c != NULL) {
        int send_fack = server.fsynced_reploff != -1;
        c->flag.primary_force_reply = 1;
        addReplyArrayLen(c, send_fack ? 5 : 3);
        addReplyBulkCString(c, "REPLCONF");
        addReplyBulkCString(c, "ACK");
        addReplyBulkLongLong(c, c->repl_data->reploff);
        if (send_fack) {
            addReplyBulkCString(c, "FACK");
            addReplyBulkLongLong(c, server.fsynced_reploff);
        }
        c->flag.primary_force_reply = 0;

        /* Accumulation from above replies must be reset back to 0 manually,
         * as this subroutine does not invoke resetClient(). */
        c->net_output_bytes_curr_cmd = 0;
    }
}

/* ---------------------- PRIMARY CACHING FOR PSYNC -------------------------- */

/* In order to implement partial synchronization we need to be able to cache
 * our primary's client structure after a transient disconnection.
 * It is cached into server.cached_primary and flushed away using the following
 * functions. */

/* This function is called by freeClient() in order to cache the primary
 * client structure instead of destroying it. freeClient() will return
 * ASAP after this function returns, so every action needed to avoid problems
 * with a client that is really "suspended" has to be done by this function.
 *
 * The other functions that will deal with the cached primary are:
 *
 * replicationDiscardCachedPrimary() that will make sure to kill the client
 * as for some reason we don't want to use it in the future.
 *
 * replicationResurrectCachedPrimary() that is used after a successful PSYNC
 * handshake in order to reactivate the cached primary.
 */
void replicationCachePrimary(client *c) {
    serverAssert(server.primary != NULL && server.cached_primary == NULL);
    serverLog(LL_NOTICE, "Caching the disconnected primary state.");

    /* Unlink the client from the server structures. */
    unlinkClient(c);

    /* Reset the primary client so that's ready to accept new commands:
     * we want to discard the non processed query buffers and non processed
     * offsets, including pending transactions, already populated arguments,
     * pending outputs to the primary. */
    sdsclear(server.primary->querybuf);
    server.primary->qb_pos = 0;
    server.primary->qb_applied = 0;
    server.primary->repl_data->repl_applied = 0;
    server.primary->repl_data->read_reploff = server.primary->repl_data->reploff;
    if (c->flag.multi) discardTransaction(c);
    releaseReplyReferences(c);
    resetLastWrittenBuf(c);
    listEmpty(c->reply);
    c->reply_bytes = 0;
    c->bufpos = 0;
    resetClient(c);
    resetClientIOState(c);
    c->reqtype = 0;
    c->multibulklen = 0;
    c->bulklen = -1;
    discardCommandQueue(c);

    /* Save the primary. Server.primary will be set to null later by
     * replicationHandlePrimaryDisconnection(). */
    server.cached_primary = server.primary;

    /* Invalidate the Peer ID cache. */
    if (c->peerid) {
        sdsfree(c->peerid);
        c->peerid = NULL;
    }
    /* Invalidate the Sock Name cache. */
    if (c->sockname) {
        sdsfree(c->sockname);
        c->sockname = NULL;
    }

    /* Caching the primary happens instead of the actual freeClient() call,
     * so make sure to adjust the replication state. This function will
     * also set server.primary to NULL. */
    replicationHandlePrimaryDisconnection();
}

/* This function is called when a primary is turned into a replica, in order to
 * create from scratch a cached primary for the new client, that will allow
 * to PSYNC with the replica that was promoted as the new primary after a
 * failover.
 *
 * Assuming this instance was previously the primary instance of the new primary,
 * the new primary will accept its replication ID, and potential also the
 * current offset if no data was lost during the failover. So we use our
 * current replication ID and offset in order to synthesize a cached primary. */
void replicationCachePrimaryUsingMyself(void) {
    serverLog(LL_NOTICE, "Before turning into a replica, using my own primary parameters "
                         "to synthesize a cached primary: I may be able to synchronize with "
                         "the new primary with just a partial transfer.");

    /* This will be used to populate the field server.primary->repl_data->reploff
     * by replicationCreatePrimaryClient(). We'll later set the created
     * primary as server.cached_primary, so the replica will use such
     * offset for PSYNC. */
    server.primary_initial_offset = server.primary_repl_offset;

    /* The primary client we create can be set to any DBID when we turn into
     * a replica, because the new primary will start its replication stream
     * with SELECT. A caller that continues a stream without a SELECT, like a
     * replica restored from an RDB file, selects the DB of the stream. */
    replicationCreatePrimaryClient(NULL, -1);

    /* Use our own ID / offset. */
    memcpy(server.primary->repl_data->replid, server.replid, sizeof(server.replid));

    /* Set as cached primary. */
    unlinkClient(server.primary);
    server.cached_primary = server.primary;
    server.primary = NULL;
}

/* Free a cached primary, called when there are no longer the conditions for
 * a partial resync on reconnection. */
void replicationDiscardCachedPrimary(void) {
    if (server.cached_primary == NULL) return;

    serverLog(LL_NOTICE, "Discarding previously cached primary state.");
    server.cached_primary->flag.primary = 0;
    freeClient(server.cached_primary);
    server.cached_primary = NULL;
}

/* Replication: Replica side.
 * This method performs the necessary steps to establish a connection with the primary server.
 * It sets private data, updates flags, and fires an event to notify modules about the primary link change. */
void establishPrimaryConnection(void) {
    connSetPrivateData(server.primary->conn, server.primary);
    server.primary->flag.close_after_reply = 0;
    server.primary->flag.close_asap = 0;
    clientSetUser(server.primary, NULL, 1);
    server.primary->last_interaction = server.unixtime;
    server.repl_state = REPL_STATE_CONNECTED;
    server.repl_down_since = 0;

    /* Fire the primary link modules event. */
    moduleFireServerEvent(VALKEYMODULE_EVENT_PRIMARY_LINK_CHANGE, VALKEYMODULE_SUBEVENT_PRIMARY_LINK_UP, NULL);
}

/* Replication: Replica side.
 * Turn the cached primary into the current primary, using the file descriptor
 * passed as argument as the socket for the new primary.
 *
 * This function is called when successfully setting up a partial resynchronization
 * so the stream of data that we'll receive will start from where this
 * primary left. */
void replicationResurrectCachedPrimary(connection *conn) {
    server.primary = server.cached_primary;
    server.cached_primary = NULL;
    server.primary->conn = conn;

    /* The PSYNC succeeded, so the writes this node tracked as not yet durable
     * are part of the new primary's history. */
    replyBlockingClearDatasetState();

    establishPrimaryConnection();
    /* Re-add to the list of clients. */
    linkClient(server.primary);
    replicationSteadyStateInit();
}

/* Replication: Replica side.
 * Prepare replica to steady state.
 * prerequisite: server.primary is already initialized and linked in client list. */
void replicationSteadyStateInit(void) {
    if (connSetReadHandler(server.primary->conn, readQueryFromClient)) {
        serverLog(LL_WARNING, "Error resurrecting the cached primary, impossible to add the readable handler: %s",
                  strerror(errno));
        freeClientAsync(server.primary); /* Close ASAP. */
    }

    /* We may also need to install the write handler as well if there is
     * pending data in the write buffers. */
    if (clientHasPendingReplies(server.primary)) {
        if (connSetWriteHandler(server.primary->conn, sendReplyToClient)) {
            serverLog(LL_WARNING, "Error resurrecting the cached primary, impossible to add the writable handler: %s",
                      strerror(errno));
            freeClientAsync(server.primary); /* Close ASAP. */
        }
    }
}

/* Replication: Replica side.
 * Turn the provisional primary into the current primary.
 * This function is called after dual channel sync is finished successfully. */
void replicationResurrectProvisionalPrimary(void) {
    /* Create a primary client, but do not initialize the read handler yet, as this replica still has a local buffer to
     * drain. */
    replicationCreatePrimaryClientWithHandler(server.repl_transfer_s, server.repl_provisional_primary.dbid, NULL);
    memcpy(server.primary->repl_data->replid, server.repl_provisional_primary.replid, sizeof(server.repl_provisional_primary.replid));
    server.primary->repl_data->reploff = server.repl_provisional_primary.reploff;
    server.primary->repl_data->read_reploff = server.repl_provisional_primary.read_reploff;
    server.primary_repl_offset = server.primary->repl_data->reploff;
    memcpy(server.replid, server.primary->repl_data->replid, sizeof(server.primary->repl_data->replid));
    establishPrimaryConnection();
}

/* ------------------------- MIN-REPLICAS-TO-WRITE  --------------------------- */

/* This function counts the number of replicas with lag <= min-replicas-max-lag.
 * If the option is active, the server will prevent writes if there are not
 * enough connected replicas with the specified lag (or less). */
void refreshGoodReplicasCount(void) {
    listIter li;
    listNode *ln;
    int good = 0;

    if (!server.repl_min_replicas_to_write || !server.repl_min_replicas_max_lag) return;

    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;
        time_t lag = server.unixtime - replica->repl_data->repl_ack_time;

        if (replica->repl_data->repl_state == REPLICA_STATE_ONLINE && lag <= server.repl_min_replicas_max_lag) good++;
    }
    server.repl_good_replicas_count = good;
}

/* return true if status of good replicas is OK. otherwise, false */
int checkGoodReplicasStatus(void) {
    return server.primary_host ||                                                /* not a primary status should be OK */
           !server.repl_min_replicas_max_lag ||                                  /* Min replica max lag not configured */
           !server.repl_min_replicas_to_write ||                                 /* Min replica to write not configured */
           server.repl_good_replicas_count >= server.repl_min_replicas_to_write; /* check if we have enough replicas */
}

/* ----------------------- SYNCHRONOUS REPLICATION --------------------------
 * Synchronous replication design can be summarized in points:
 *
 * - Primary have a global replication offset, used by PSYNC.
 * - Primary increment the offset every time new commands are sent to replicas.
 * - Replicas ping back primary with the offset processed so far.
 *
 * So synchronous replication adds a new WAIT command in the form:
 *
 *   WAIT <num_replicas> <milliseconds_timeout>
 *
 * That returns the number of replicas that processed the query when
 * we finally have at least num_replicas, or when the timeout was
 * reached.
 *
 * The command is implemented in this way:
 *
 * - Every time a client processes a command, we remember the replication
 *   offset after sending that command to the replicas.
 * - When WAIT is called, we ask replicas to send an acknowledgement ASAP.
 *   The client is blocked at the same time (see blocked.c).
 * - Once we receive enough ACKs for a given offset or when the timeout
 *   is reached, the WAIT command is unblocked and the reply sent to the
 *   client.
 */

/* This just set a flag so that we broadcast a REPLCONF GETACK command
 * to all the replicas in the beforeSleep() function. Note that this way
 * we "group" all the clients that want to wait for synchronous replication
 * in a given event loop iteration, and send a single GETACK for them all. */
void replicationRequestAckFromReplicas(void) {
    server.get_ack_from_replicas = 1;
}

/* This function return client woff. If the script is currently running,
 * returns the actual client woff */
long long getClientWriteOffset(client *c) {
    if (scriptIsRunning()) {
        c = scriptGetCaller();
    }
    return c->woff;
}

/* Return the number of replicas that already acknowledged the specified
 * replication offset. */
int replicationCountAcksByOffset(long long offset) {
    listIter li;
    listNode *ln;
    int count = 0;

    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;

        if (replica->repl_data->repl_state != REPLICA_STATE_ONLINE) continue;
        if (replica->repl_data->repl_ack_off >= offset) count++;
    }
    return count;
}

/* Return the number of replicas that already acknowledged the specified
 * replication offset being AOF fsynced. */
int replicationCountAOFAcksByOffset(long long offset) {
    listIter li;
    listNode *ln;
    int count = 0;

    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;

        if (replica->repl_data->repl_state != REPLICA_STATE_ONLINE) continue;
        if (replica->repl_data->repl_aof_off >= offset) count++;
    }
    return count;
}

/* WAIT for N replicas to acknowledge the processing of our latest
 * write command (and all the previous commands). */
void waitCommand(client *c) {
    mstime_t timeout;
    long numreplicas, ackreplicas;
    long long offset = getClientWriteOffset(c);

    if (server.primary_host) {
        addReplyError(
            c, "WAIT cannot be used with replica instances. Please also note that if a replica is configured to be "
               "writable (which is not the default) writes to replicas are just local and are not propagated.");
        return;
    }

    /* Argument parsing. */
    if (getRangeLongFromObjectOrReply(c, c->argv[1], 0, INT_MAX, &numreplicas, NULL) != C_OK) return;
    if (getTimeoutFromObjectOrReply(c, c->argv[2], &timeout, UNIT_MILLISECONDS) != C_OK) return;

    /* First try without blocking at all. */
    ackreplicas = replicationCountAcksByOffset(offset);
    if (ackreplicas >= numreplicas || c->flag.deny_blocking) {
        addReplyLongLong(c, ackreplicas);
        return;
    }

    /* Otherwise, block the client and put it into our list of clients
     * waiting for ack from replicas. WAIT handles its own reply in
     * processClientsWaitingReplicas, so clear pending_command to avoid
     * being mistaken for a command that needs re-execution. */
    c->flag.pending_command = 0;
    blockClientForReplicaAck(c, timeout, offset, numreplicas, 0);

    /* Make sure that the server will send an ACK request to all the replicas
     * before returning to the event loop. */
    replicationRequestAckFromReplicas();
}

/* WAIT for N replicas and / or local primary to acknowledge our latest
 * write command got synced to the disk. */
void waitaofCommand(client *c) {
    mstime_t timeout;
    long numreplicas, numlocal, ackreplicas, acklocal;

    /* Argument parsing. */
    if (getRangeLongFromObjectOrReply(c, c->argv[1], 0, 1, &numlocal, NULL) != C_OK) return;
    if (getRangeLongFromObjectOrReply(c, c->argv[2], 0, INT_MAX, &numreplicas, NULL) != C_OK) return;
    if (getTimeoutFromObjectOrReply(c, c->argv[3], &timeout, UNIT_MILLISECONDS) != C_OK) return;

    if (server.primary_host) {
        addReplyError(c, "WAITAOF cannot be used with replica instances. Please also note that writes to replicas are "
                         "just local and are not propagated.");
        return;
    }
    if (numlocal && !server.aof_enabled) {
        addReplyError(c, "WAITAOF cannot be used when numlocal is set but appendonly is disabled.");
        return;
    }

    long long offset = getClientWriteOffset(c);

    /* First try without blocking at all. */
    ackreplicas = replicationCountAOFAcksByOffset(offset);
    acklocal = server.fsynced_reploff >= offset;
    if ((ackreplicas >= numreplicas && acklocal >= numlocal) || c->flag.deny_blocking) {
        addReplyArrayLen(c, 2);
        addReplyLongLong(c, acklocal);
        addReplyLongLong(c, ackreplicas);
        return;
    }

    /* Otherwise, block the client and put it into our list of clients
     * waiting for ack from replicas. WAITAOF handles its own reply in
     * processClientsWaitingReplicas, so clear pending_command to avoid
     * being mistaken for a command that needs re-execution. */
    c->flag.pending_command = 0;
    blockClientForReplicaAck(c, timeout, offset, numreplicas, numlocal);

    /* Make sure that the server will send an ACK request to all the replicas
     * before returning to the event loop. */
    replicationRequestAckFromReplicas();
}

/* This is called by unblockClient() to perform the blocking op type
 * specific cleanup. We just remove the client from the list of clients
 * waiting for replica acks. Never call it directly, call unblockClient()
 * instead. */
void unblockClientWaitingReplicas(client *c) {
    serverAssert(c->bstate->client_waiting_acks_list_node);
    listDelNode(server.clients_waiting_acks, c->bstate->client_waiting_acks_list_node);
    c->bstate->client_waiting_acks_list_node = NULL;
    updateStatsOnUnblock(c, 0, 0, 0);
}

/* Check if there are clients blocked in WAIT, WAITAOF, or WAIT_PREREPL
 * that can be unblocked since we received enough ACKs from replicas. */
void processClientsWaitingReplicas(void) {
    long long last_offset = 0;
    long long last_aof_offset = 0;
    int last_numreplicas = 0;
    int last_aof_numreplicas = 0;

    listIter li;
    listNode *ln;

    listRewind(server.clients_waiting_acks, &li);
    while ((ln = listNext(&li))) {
        int numlocal = 0;
        int numreplicas = 0;

        client *c = ln->value;
        int is_wait_aof = c->cmd->proc == waitaofCommand;

        if (is_wait_aof && c->bstate->numlocal && !server.aof_enabled) {
            addReplyError(c, "WAITAOF cannot be used when numlocal is set but appendonly is disabled.");
            unblockClient(c, 1);
            continue;
        }

        /* Every time we find a client that is satisfied for a given
         * offset and number of replicas, we remember it so the next client
         * may be unblocked without calling replicationCountAcksByOffset()
         * or calling replicationCountAOFAcksByOffset()
         * if the requested offset / replicas were equal or less. */
        if (!is_wait_aof && last_offset && last_offset >= c->bstate->reploffset &&
            last_numreplicas >= c->bstate->numreplicas) {
            numreplicas = last_numreplicas;
        } else if (is_wait_aof && last_aof_offset && last_aof_offset >= c->bstate->reploffset &&
                   last_aof_numreplicas >= c->bstate->numreplicas) {
            numreplicas = last_aof_numreplicas;
        } else {
            numreplicas = is_wait_aof ? replicationCountAOFAcksByOffset(c->bstate->reploffset)
                                      : replicationCountAcksByOffset(c->bstate->reploffset);

            /* Check if the number of replicas is satisfied. */
            if (numreplicas < c->bstate->numreplicas) continue;

            if (is_wait_aof) {
                last_aof_offset = c->bstate->reploffset;
                last_aof_numreplicas = numreplicas;
            } else {
                last_offset = c->bstate->reploffset;
                last_numreplicas = numreplicas;
            }
        }

        /* Check if the local constraint of WAITAOF is served */
        if (is_wait_aof) {
            numlocal = server.fsynced_reploff >= c->bstate->reploffset;
            if (numlocal < c->bstate->numlocal) continue;
        }

        /* Reply before unblocking, because unblock client calls reqresAppendResponse */
        if (is_wait_aof) {
            /* WAITAOF has an array reply */
            addReplyArrayLen(c, 2);
            addReplyLongLong(c, numlocal);
            addReplyLongLong(c, numreplicas);
        } else if (c->flag.pending_command) {
            c->flag.replication_done = 1;
        } else {
            addReplyLongLong(c, numreplicas);
        }

        unblockClient(c, 1);
    }
}

/* Return the replica replication offset for this instance, that is
 * the offset for which we already processed the primary replication stream. */
long long replicationGetReplicaOffset(void) {
    long long offset = 0;

    if (server.primary_host != NULL) {
        if (server.primary) {
            offset = server.primary->repl_data->reploff;
        } else if (server.cached_primary) {
            offset = server.cached_primary->repl_data->reploff;
        }
    }
    /* offset may be -1 when the primary does not support it at all, however
     * this function is designed to return an offset that can express the
     * amount of data processed by the primary, so we return a positive
     * integer. */
    if (offset < 0) offset = 0;
    return offset;
}

void handleBioThreadFinishedRDBDownload(void) {
    int bio_save_state = atomic_load_explicit(&server.replica_bio_disk_save_state, memory_order_acquire);

    /* Either no Bio sync started, or it's still in progress */
    if (bio_save_state == REPL_BIO_DISK_SAVE_STATE_NONE || bio_save_state == REPL_BIO_DISK_SAVE_STATE_IN_PROGRESS) {
        return;
    }

    /* Error during transfer */
    if (bio_save_state == REPL_BIO_DISK_SAVE_STATE_FAIL) {
        serverLog(LL_WARNING, "Replica main thread detected RDB download failure in Bio thread");
        cancelReplicationHandshake(1);
        return;
    }

    debugServerAssert(bio_save_state == REPL_BIO_DISK_SAVE_STATE_FINISHED);

    /* Bio termination detected - we can get rid of the state vars */
    off_t bio_repl_transfer_size = server.bio_repl_transfer_size;
    off_t bio_repl_transfer_read = server.bio_repl_transfer_read;
    resetBioRDBSaveState();

    serverLog(LL_NOTICE, "Replica main thread detected RDB download completion in Bio thread");

    /* Handle Bio sync success */
    serverLog(LL_NOTICE, "Loading the RDB and finalizing primary-replica sync...");
    rdbSaveInfo rsi = RDB_SAVE_INFO_INIT;
    connection *conn;
    if (server.repl_rdb_channel_state != REPL_DUAL_CHANNEL_STATE_NONE) {
        conn = server.repl_rdb_transfer_s;
    } else {
        conn = server.repl_transfer_s;
    }

    /* If the connection was cleared then the bio_save_state should've also been cleared, so we shouldn't have
     * gotten here in the first place */
    debugServerAssert(conn);

    replicaBeforeLoadPrimaryRDB(conn, 0);
    if (replicaLoadPrimaryRDBFromDisk(&rsi) == C_ERR || replicaCheckFullSyncOffsetFromRdb(&rsi) == C_ERR) {
        serverLog(LL_WARNING, "Failed to load RDB");
        cancelReplicationHandshake(1);
        return;
    }
    replicaAfterLoadPrimaryRDB(conn, &rsi, 1);
    server.repl_transfer_size = bio_repl_transfer_size;
    server.repl_transfer_read = bio_repl_transfer_read;
}

/* --------------------------- REPLICATION CRON  ---------------------------- */

/* Replication cron function, called 1 time per second. */
void replicationCron(void) {
    static long long replication_cron_loops = 0;

    /* Converge replication transports to the current repl-compression
     * setting (see the reconcile functions for the model). Paused during
     * failover so a transport change never disconnects the failover target. */
    if (server.failover_state == NO_FAILOVER) {
        reconcileUpstreamCompression();
        reconcileReplicaCompression();
    }

    /* Check failover status to see if we need to start handling the
     * failover. */
    updateFailoverStatus();
    mmClusterCron();
    syncUpstreamRuntimeWithConfigured();
    replicationMVCCTombstoneCron();
    upstreamRuntimeUpdateReplicatesFromUs();
    mmOriginProgressCron();
    mmContentCron();
    mmRepairCron();
    upstreamRuntimeSendClockHeartbeats();
    mmMeshCron();
    mmCoverSendStreamClaim();

    /* Non blocking connection timeout? */
    if (server.primary_host && (server.repl_state == REPL_STATE_CONNECTING || replicaIsInHandshakeState()) &&
        (time(NULL) - server.repl_transfer_lastio) > server.repl_timeout) {
        serverLog(LL_WARNING, "Timeout connecting to the PRIMARY...");
        cancelReplicationHandshake(1);
    }

    /* Bulk transfer I/O timeout? */
    if (server.primary_host && server.repl_state == REPL_STATE_TRANSFER &&
        (time(NULL) - server.repl_transfer_lastio) > server.repl_timeout) {
        serverLog(LL_WARNING, "Timeout receiving bulk data from PRIMARY... If the problem persists try to set the "
                              "'repl-timeout' parameter in valkey.conf to a larger value.");
        cancelReplicationHandshake(1);
    }

    /* Timed out primary when we are an already connected replica? */
    if (server.primary_host && server.repl_state == REPL_STATE_CONNECTED &&
        (time(NULL) - server.primary->last_interaction) > server.repl_timeout) {
        serverLog(LL_WARNING, "PRIMARY timeout: no data nor PING received...");
        freeClient(server.primary);
    }

    /* Check if we should connect to a PRIMARY */
    if (server.repl_state == REPL_STATE_CONNECT && server.primary_host == NULL && server.multi_master &&
        listLength(server.upstreams) > 0) {
        selectConfiguredUpstreamAsPrimary(0);
    }
    if (server.repl_state == REPL_STATE_CONNECT && server.primary_host != NULL) {
        serverLog(LL_NOTICE, "Connecting to PRIMARY %s:%d", server.primary_host, server.primary_port);
        connectWithPrimary();
    }

    /* Send ACK to primary from time to time.
     * Note that we do not send periodic acks to primary that don't
     * support PSYNC and replication offsets. */
    if (server.primary_host && server.primary && !(server.primary->flag.pre_psync)) replicationSendAck();

    /* If we have attached replicas, PING them from time to time.
     * So replicas can implement an explicit timeout to primaries, and will
     * be able to detect a link disconnection even if the TCP connection
     * will not actually go down. */
    listIter li;
    listNode *ln;
    robj *ping_argv[1];

    /* First, send PING according to ping_replica_period. */
    if ((replication_cron_loops % server.repl_ping_replica_period) == 0 && listLength(server.replicas)) {
        /* Note that we don't send the PING if the clients are paused during
         * a Cluster manual failover: the PING we send will otherwise
         * alter the replication offsets of primary and replica, and will no longer
         * match the one stored into 'mf_primary_offset' state. */
        int manual_failover_in_progress =
            ((server.cluster_enabled && clusterManualFailoverTimeLimit()) || server.failover_end_time) &&
            isPausedActionsWithUpdate(PAUSE_ACTION_REPLICA);

        if (!manual_failover_in_progress) {
            ping_argv[0] = shared.ping;
            replicationFeedReplicas(-1, ping_argv, 1);
        }
    }

    /* Second, send a newline to all the replicas in pre-synchronization
     * stage, that is, replicas waiting for the primary to create the RDB file.
     *
     * Also send a newline to all the chained replicas we have, if we lost
     * connection from our primary, to keep the replicas aware that their
     * primary is online. This is needed since sub-replicas only receive proxied
     * data from top-level primaries, so there is no explicit pinging in order
     * to avoid altering the replication offsets. This special out of band
     * pings (newlines) can be sent, they will have no effect in the offset.
     *
     * The newline will be ignored by the replica but will refresh the
     * last interaction timer preventing a timeout. In this case we ignore the
     * ping period and refresh the connection once per second since certain
     * timeouts are set at a few seconds (example: PSYNC response). */
    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = ln->value;

        int is_presync =
            (replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_START ||
             (replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_END && server.rdb_write_target != RDB_WRITE_TARGET_SOCKET));

        if (is_presync) {
            connWrite(replica->conn, "\n", 1);
        }
    }

    /* Disconnect timed out replicas. */
    if (listLength(server.replicas)) {
        listIter li;
        listNode *ln;

        listRewind(server.replicas, &li);
        while ((ln = listNext(&li))) {
            client *replica = ln->value;

            if (replica->repl_data->repl_state == REPLICA_STATE_ONLINE) {
                if (replica->flag.pre_psync) continue;
                if ((server.unixtime - replica->repl_data->repl_ack_time) > server.repl_timeout) {
                    serverLog(LL_WARNING, "Disconnecting timedout replica (streaming sync): %s",
                              replicationGetReplicaName(replica));
                    freeClient(replica);
                    continue;
                }
            }
            /* We consider disconnecting only diskless replicas because disk-based replicas aren't fed
             * by the fork child so if a disk-based replica is stuck it doesn't prevent the fork child
             * from terminating. */
            if (replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_END &&
                server.rdb_write_target == RDB_WRITE_TARGET_SOCKET) {
                if (replica->repl_data->repl_last_partial_write != 0 &&
                    (server.unixtime - replica->repl_data->repl_last_partial_write) > server.repl_timeout) {
                    serverLog(LL_WARNING, "Disconnecting timedout replica (full sync): %s",
                              replicationGetReplicaName(replica));
                    freeClient(replica);
                    continue;
                }
            }
        }
    }

    /* If this is a primary without attached replicas and there is a replication
     * backlog active, in order to reclaim memory we can free it after some
     * (configured) time. Note that this cannot be done for replicas: replicas
     * without sub-replicas attached should still accumulate data into the
     * backlog, in order to reply to PSYNC queries if they are turned into
     * primaries after a failover. */
    if (listLength(server.replicas) == 0 && server.repl_backlog_time_limit && server.repl_backlog &&
        server.primary_host == NULL) {
        time_t idle = server.unixtime - server.repl_no_replicas_since;

        if (idle > server.repl_backlog_time_limit) {
            /* When we free the backlog, we always use a new
             * replication ID and clear the ID2. This is needed
             * because when there is no backlog, the primary_repl_offset
             * is not updated, but we would still retain our replication
             * ID, leading to the following problem:
             *
             * 1. We are a primary instance.
             * 2. Our replica is promoted to primary. It's repl-id-2 will
             *    be the same as our repl-id.
             * 3. We, yet as primary, receive some updates, that will not
             *    increment the primary_repl_offset.
             * 4. Later we are turned into a replica, connect to the new
             *    primary that will accept our PSYNC request by second
             *    replication ID, but there will be data inconsistency
             *    because we received writes. */
            changeReplicationId();
            clearReplicationId2();
            freeReplicationBacklog();
            serverLog(LL_NOTICE,
                      "Replication backlog freed after %d seconds "
                      "without connected replicas.",
                      (int)server.repl_backlog_time_limit);
        }
    }

    replicationStartPendingFork();

    /* Handle completion of RDB downloaded that was offloaded to a Bio thread */
    handleBioThreadFinishedRDBDownload();

    /* Remove the RDB file used for replication if the server is not running
     * with any persistence. */
    removeRDBUsedToSyncReplicas();

    /* Sanity check replication buffer, the first block of replication buffer blocks
     * must be referenced by someone, since it will be freed when not referenced,
     * otherwise, server will OOM. also, its refcount must not be more than
     * replicas number + 1(replication backlog). */
    if (listLength(server.repl_buffer_blocks) > 0) {
        replBufBlock *o = listNodeValue(listFirst(server.repl_buffer_blocks));
        serverAssert(o->refcount > 0 &&
                     o->refcount <= (int)listLength(server.replicas) + 1 + (int)raxSize(server.replicas_waiting_psync));
    }

    /* Refresh the number of replicas with lag <= min-replicas-max-lag. */
    refreshGoodReplicasCount();
    syncUpstreamRuntimeWithConfigured();
    replication_cron_loops++; /* Incremented with frequency 1 HZ. */
}

/* A replica sync must not start while reply blocking waits for the initial
 * AOF rewrite to be scheduled: the sync would wait for writes to become
 * durable, which they cannot until the rewrite runs, and the rewrite cannot
 * start while the sync runs. serverCron() starts the rewrite first. The same
 * for the rewrite after a multi-master merge (replicationMMMergeAofHold()): the
 * sync would send merged keys that are not on disk yet. */
int replicationWaitsForAofRewrite(void) {
    return isReplyBlockingEnabled() && (server.aof_state == AOF_WAIT_REWRITE || mm_merge_aof_wait == 1) &&
           server.aof_rewrite_scheduled;
}

int shouldStartChildReplication(int *mincapa_out, int *req_out, int *rdbver_out) {
    /* We should start a BGSAVE good for replication if we have replicas in
     * WAIT_BGSAVE_START state.
     *
     * In case of diskless replication, we make sure to wait the specified
     * number of seconds (according to configuration) so that other replicas
     * have the time to arrive before we start streaming. */
    if (!hasActiveSaveOrChild() && !replicationWaitsForAofRewrite()) {
        time_t idle, max_idle = 0;
        int replicas_waiting = 0;
        int mincapa = 0;
        int rdbver = 0;
        int req = 0;
        compressionAlgo compr = ALGO_NONE;
        int first = 1;
        listNode *ln;
        listIter li;

        listRewind(server.replicas, &li);
        while ((ln = listNext(&li))) {
            client *replica = ln->value;
            if (replica->repl_data->repl_state == REPLICA_STATE_WAIT_BGSAVE_START) {
                compressionAlgo replica_compr = replSelectFullSyncCompression(replica->repl_data->replica_capa);
                if (first) {
                    /* Get first replica's requirements */
                    req = replica->repl_data->replica_req;
                    rdbver = replicaRdbVersion(replica);
                    compr = replica_compr;
                } else if (!isReplicaInCohort(replica, req, rdbver, compr)) {
                    /* Skip replicas that don't match */
                    continue;
                }
                idle = server.unixtime - replica->last_interaction;
                if (idle > max_idle) max_idle = idle;
                replicas_waiting++;
                mincapa = first ? replica->repl_data->replica_capa : (mincapa & replica->repl_data->replica_capa);
                first = 0;
            }
        }

        if (replicas_waiting && (!server.repl_diskless_sync ||
                                 (server.repl_diskless_sync_max_replicas > 0 &&
                                  replicas_waiting >= server.repl_diskless_sync_max_replicas) ||
                                 max_idle >= server.repl_diskless_sync_delay)) {
            if (mincapa_out) *mincapa_out = mincapa;
            if (req_out) *req_out = req;
            if (rdbver_out) *rdbver_out = rdbver;
            return 1;
        }
    }

    return 0;
}

void replicationStartPendingFork(void) {
    int mincapa = -1;
    int req = -1;
    int rdbver = -1;

    if (shouldStartChildReplication(&mincapa, &req, &rdbver)) {
        /* Start the BGSAVE. The called function may start a
         * BGSAVE with socket target or disk target depending on the
         * configuration and replicas capabilities and requirements. */
        startBgsaveForReplication(mincapa, req, rdbver);
    }
}

/* Find replica at IP:PORT from replica list */
static client *findReplica(char *host, int port) {
    listIter li;
    listNode *ln;
    client *replica;

    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        replica = ln->value;
        char ip[NET_IP_STR_LEN], *replicaip = replica->repl_data->replica_addr;

        if (!replicaip) {
            if (connAddrPeerName(replica->conn, ip, sizeof(ip), NULL) == -1) continue;
            replicaip = ip;
        }

        if (!strcasecmp(host, replicaip) && (port == replica->repl_data->replica_listening_port)) return replica;
    }

    return NULL;
}

const char *getFailoverStateString(void) {
    switch (server.failover_state) {
    case NO_FAILOVER: return "no-failover";
    case FAILOVER_IN_PROGRESS: return "failover-in-progress";
    case FAILOVER_WAIT_FOR_SYNC: return "waiting-for-sync";
    default: return "unknown";
    }
}

/* Resets the internal failover configuration, this needs
 * to be called after a failover either succeeds or fails
 * as it includes the client unpause. */
void clearFailoverState(bool success) {
    server.failover_end_time = 0;
    server.force_failover = 0;
    zfree(server.target_replica_host);
    server.target_replica_host = NULL;
    server.target_replica_port = 0;
    server.failover_state = NO_FAILOVER;
    if (success) disconnectOrRedirectAllBlockedClients();
    unpauseActions(PAUSE_DURING_FAILOVER);
}

/* Abort an ongoing failover if one is going on. */
void abortFailover(const char *err) {
    if (server.failover_state == NO_FAILOVER) return;

    if (server.target_replica_host) {
        serverLog(LL_NOTICE, "FAILOVER to %s:%d aborted: %s", server.target_replica_host, server.target_replica_port,
                  err);
    } else {
        serverLog(LL_NOTICE, "FAILOVER to any replica aborted: %s", err);
    }
    if (server.failover_state == FAILOVER_IN_PROGRESS) {
        replicationUnsetPrimary();
    }
    clearFailoverState(false);
}

/*
 * FAILOVER [TO <HOST> <PORT> [FORCE]] [ABORT] [TIMEOUT <timeout>]
 *
 * This command will coordinate a failover between the primary and one
 * of its replicas. The happy path contains the following steps:
 * 1) The primary will initiate a client pause write, to stop replication
 * traffic.
 * 2) The primary will periodically check if any of its replicas has
 * consumed the entire replication stream through acks.
 * 3) Once any replica has caught up, the primary will itself become a replica.
 * 4) The primary will send a PSYNC FAILOVER request to the target replica, which
 * if accepted will cause the replica to become the new primary and start a sync.
 *
 * FAILOVER ABORT is the only way to abort a failover command, as replicaof
 * will be disabled. This may be needed if the failover is unable to progress.
 *
 * The optional arguments [TO <HOST> <IP>] allows designating a specific replica
 * to be failed over to.
 *
 * FORCE flag indicates that even if the target replica is not caught up,
 * failover to it anyway. This must be specified with a timeout and a target
 * HOST and IP.
 *
 * TIMEOUT <timeout> indicates how long should the primary wait for
 * a replica to sync up before aborting. If not specified, the failover
 * will attempt forever and must be manually aborted.
 */
void failoverCommand(client *c) {
    if (!clusterAllowFailoverCmd(c)) {
        return;
    }

    /* Handle special case for abort */
    if ((c->argc == 2) && !strcasecmp(objectGetVal(c->argv[1]), "abort")) {
        if (server.failover_state == NO_FAILOVER) {
            addReplyError(c, "No failover in progress.");
            return;
        }

        abortFailover("Failover manually aborted");
        addReply(c, shared.ok);
        return;
    }

    long timeout_in_ms = 0;
    int force_flag = 0;
    long port = 0;
    char *host = NULL;

    /* Parse the command for syntax and arguments. */
    for (int j = 1; j < c->argc; j++) {
        if (!strcasecmp(objectGetVal(c->argv[j]), "timeout") && (j + 1 < c->argc) && timeout_in_ms == 0) {
            if (getLongFromObjectOrReply(c, c->argv[j + 1], &timeout_in_ms, NULL) != C_OK) return;
            if (timeout_in_ms <= 0) {
                addReplyError(c, "FAILOVER timeout must be greater than 0");
                return;
            }
            j++;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "to") && (j + 2 < c->argc) && !host) {
            if (getLongFromObjectOrReply(c, c->argv[j + 2], &port, NULL) != C_OK) return;
            host = objectGetVal(c->argv[j + 1]);
            j += 2;
        } else if (!strcasecmp(objectGetVal(c->argv[j]), "force") && !force_flag) {
            force_flag = 1;
        } else {
            addReplyErrorObject(c, shared.syntaxerr);
            return;
        }
    }

    if (server.failover_state != NO_FAILOVER) {
        addReplyError(c, "FAILOVER already in progress.");
        return;
    }

    if (server.primary_host) {
        addReplyError(c, "FAILOVER is not valid when server is a replica.");
        return;
    }

    if (listLength(server.replicas) == 0) {
        addReplyError(c, "FAILOVER requires connected replicas.");
        return;
    }

    if (force_flag && (!timeout_in_ms || !host)) {
        addReplyError(c, "FAILOVER with force option requires both a timeout "
                         "and target HOST and IP.");
        return;
    }

    /* If a replica address was provided, validate that it is connected. */
    if (host) {
        client *replica = findReplica(host, port);

        if (replica == NULL) {
            addReplyError(c, "FAILOVER target HOST and PORT is not "
                             "a replica.");
            return;
        }

        /* Check if requested replica is online */
        if (replica->repl_data->repl_state != REPLICA_STATE_ONLINE) {
            addReplyError(c, "FAILOVER target replica is not online.");
            return;
        }

        server.target_replica_host = zstrdup(host);
        server.target_replica_port = port;
        serverLog(LL_NOTICE, "FAILOVER requested to %s:%ld.", host, port);
    } else {
        serverLog(LL_NOTICE, "FAILOVER requested to any replica.");
    }

    mstime_t now = commandTimeSnapshot();
    if (timeout_in_ms) {
        server.failover_end_time = now + timeout_in_ms;
    }

    server.force_failover = force_flag;
    server.failover_state = FAILOVER_WAIT_FOR_SYNC;
    /* Cluster failover will unpause eventually */
    pauseActions(PAUSE_DURING_FAILOVER, LLONG_MAX, PAUSE_ACTIONS_CLIENT_WRITE_SET);
    addReply(c, shared.ok);
}

/* Failover cron function, checks coordinated failover state.
 *
 * Implementation note: The current implementation calls replicationSetPrimary()
 * to start the failover request, but blocked clients are no longer processed during
 * failover. Instead, their handling is deferred and performed later in clearFailoverState().
 */
void updateFailoverStatus(void) {
    if (server.failover_state != FAILOVER_WAIT_FOR_SYNC) return;
    mstime_t now = server.mstime;

    /* Check if failover operation has timed out */
    if (server.failover_end_time && server.failover_end_time <= now) {
        if (server.force_failover) {
            serverLog(LL_NOTICE, "FAILOVER to %s:%d time out exceeded, failing over.", server.target_replica_host,
                      server.target_replica_port);
            server.failover_state = FAILOVER_IN_PROGRESS;
            /* If timeout has expired force a failover if requested. */
            replicationSetPrimary(server.target_replica_host, server.target_replica_port, 0, false);
            return;
        } else {
            /* Force was not requested, so timeout. */
            abortFailover("Replica never caught up before timeout");
            return;
        }
    }

    /* Check to see if the replica has caught up so failover can start */
    client *replica = NULL;
    if (server.target_replica_host) {
        replica = findReplica(server.target_replica_host, server.target_replica_port);
    } else {
        listIter li;
        listNode *ln;

        listRewind(server.replicas, &li);
        /* Find any replica that has matched our repl_offset */
        while ((ln = listNext(&li))) {
            replica = ln->value;
            if (replica->repl_data->repl_ack_off == server.primary_repl_offset) {
                char ip[NET_IP_STR_LEN], *replicaaddr = replica->repl_data->replica_addr;

                if (!replicaaddr) {
                    if (connAddrPeerName(replica->conn, ip, sizeof(ip), NULL) == -1) continue;
                    replicaaddr = ip;
                }

                /* We are now failing over to this specific node */
                server.target_replica_host = zstrdup(replicaaddr);
                server.target_replica_port = replica->repl_data->replica_listening_port;
                break;
            }
        }
    }

    /* We've found a replica that is caught up */
    if (replica && (replica->repl_data->repl_ack_off == server.primary_repl_offset)) {
        server.failover_state = FAILOVER_IN_PROGRESS;
        serverLog(LL_NOTICE, "Failover target %s:%d is synced, failing over.", server.target_replica_host,
                  server.target_replica_port);
        /* Designated replica is caught up, failover to it. */
        replicationSetPrimary(server.target_replica_host, server.target_replica_port, 0, false);
    }
}
