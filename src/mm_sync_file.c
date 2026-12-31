/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* The temporary file of a full sync without a fork, on a node that applies the multi-master rules.
 *
 * The thread of a forkless save writes the RDB of one point in time to the file, and the main thread sends the file to the
 * replicas of the round while it grows. So the thread never waits for the network, and a client that writes to a key which
 * the save did not write yet waits only for the disk. The file has no name after it is open: a crash leaves nothing.
 *
 * The size is not known at the start, so the format is $EOF:<mark>, the RDB, and the mark, as for a sync by socket. The
 * replicas get only the bytes that the thread completed (ready), and the mark only after the save ended with no error. If
 * the save fails, their links close without the mark: they see the same as when the child of a fork dies.
 *
 * A replica in REPLICA_STATE_SEND_BULK with repl_data->mm_sync_file reads from the file. The save slot of the node is free
 * when the file is complete; the file stays until its last replica has it. A slow replica does not stop the others. */

#include "server.h"
#include "mm_sync_file.h"
#include "forkless.h"
#include "bio.h"
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/uio.h>

#define MM_SYNC_FILE_CHUNK (64 * 1024)
#define MM_SYNC_FILE_AHEAD (4 * 1024 * 1024)
#define MM_SYNC_FILE_RETRY_MS 2
/* The disk space that a sync leaves for the AOF and the saves. */
#define MM_SYNC_FILE_MIN_FREE (64LL * 1024 * 1024)

#ifdef O_NOATIME
#define MM_SYNC_FILE_NOATIME O_NOATIME
#else
#define MM_SYNC_FILE_NOATIME 0
#endif

struct mmSyncFile {
    int fd;    /* To read. */
    FILE *out; /* To write, NULL after the end of the save. */
    sds path;  /* The name that the file had, for its side files. */
    char eofmark[RDB_EOF_MARK_SIZE];
    list *replicas;       /* The replicas that do not have the complete RDB yet. */
    int wake[2];          /* The thread of the save tells the main thread that the file has more bytes. */
    int complete;         /* The save ended with no error. */
    long long retry;      /* The timer of mmSyncFileRetry(), or AE_ERR. */
    _Atomic size_t ready; /* The bytes that the replicas can get. */
    _Atomic int waits;    /* A replica has all ready bytes. */
    _Atomic int full;     /* The disk has too little space. */
};

static list *files = NULL;
static _Atomic long long debug_free = -1;

/* The free bytes of the disk of the file, or -1. */
static long long mmSyncFileFree(int fd) {
    long long debug = atomic_load_explicit(&debug_free, memory_order_relaxed);
    struct statvfs st;
    if (debug >= 0) return debug;
    return fstatvfs(fd, &st) == 0 ? (long long)st.f_bavail * (long long)st.f_frsize : -1;
}

/* DEBUG MM-SNAPSHOT SYNC-FREE: the free bytes that the checks see (-1: those of the disk). */
void mmSyncFileDebugFree(long long bytes) {
    atomic_store_explicit(&debug_free, bytes, memory_order_relaxed);
}

/* The size that the RDB can have: the size of the last RDB, else the memory of the data. */
static long long mmSyncFileEstimate(void) {
    struct valkey_stat st;
    if (valkey_stat(server.rdb_filename, &st) == 0 && st.st_size > 0) return (long long)st.st_size;
    struct serverMemOverhead *mh = getMemoryOverheadData();
    long long size = (long long)mh->dataset;
    freeMemoryOverheadData(mh);
    return size;
}

static void mmSyncFileFreeAll(mmSyncFile *f) {
    if (f->out) fclose(f->out);
    if (f->retry != AE_ERR) aeDeleteTimeEvent(server.el, f->retry);
    if (f->fd != -1) bioCreateCloseJob(f->fd, 0, 1);
    for (int i = 0; i < 2; i++) {
        if (f->wake[i] == -1) continue;
        if (i == 0) aeDeleteFileEvent(server.el, f->wake[0], AE_READABLE);
        close(f->wake[i]);
    }
    listNode *ln = listSearchKey(files, f);
    if (ln) listDelNode(files, ln);
    listRelease(f->replicas);
    sdsfree(f->path);
    zfree(f);
}

/* Free the file if no save writes to it and no replica reads from it. */
static void mmSyncFileRelease(mmSyncFile *f) {
    if (f->out == NULL && listLength(f->replicas) == 0) mmSyncFileFreeAll(f);
}

/* The replica c gets no more bytes of its file. */
static void mmSyncFileDetach(client *c) {
    mmSyncFile *f = c->repl_data->mm_sync_file;
    listNode *ln = listSearchKey(f->replicas, c);
    serverAssert(ln != NULL);
    listDelNode(f->replicas, ln);
    c->repl_data->mm_sync_file = NULL;
    c->repl_data->repl_last_partial_write = 0;
}

static long long mmSyncFileRetry(aeEventLoop *el, long long id, void *privdata);

/* Read the next bytes of the file. A replica that is slower than the disk can need bytes that are not in the page cache any
 * more: then return -1 with EAGAIN after a request to the kernel to read them, so the main thread does not wait for the disk.
 * The same if there are less than min bytes: TLS needs a write that it refused again with at least the same bytes.
 * It waits only in a load or a merge, because they process no timers (mmSyncFileRetry()). Without O_NOATIME
 * (mmSyncFileOpen()) a read can wait for the journal of the file system. */
static ssize_t mmSyncFileRead(mmSyncFile *f, char *buf, size_t len, size_t min, size_t off) {
    mstime_t latency;
    latencyStartMonitor(latency);
    ssize_t n = -1;
#if defined(__linux__) && defined(RWF_NOWAIT)
    struct iovec iov = {buf, len};
    int wait = server.loading;
    if (!wait && (n = preadv2(f->fd, &iov, 1, (off_t)off, RWF_NOWAIT)) < (ssize_t)min) {
        if (n >= 0 || errno == EAGAIN) {
            n = -1;
            posix_fadvise(f->fd, (off_t)off, MM_SYNC_FILE_AHEAD, POSIX_FADV_WILLNEED);
            errno = EAGAIN;
        } else {
            wait = 1;
        }
    }
    if (wait)
#endif
        n = pread(f->fd, buf, len, (off_t)off);
    int err = errno;
    latencyEndMonitor(latency);
    latencyAddSampleIfNeeded("mm-sync-file-read", latency);
    errno = err;
    return n;
}

/* Write handler of a replica: send the next bytes of its file. The write of TLS reads errno, so an old value must not stay.
 * With no ready bytes the handler goes, until the thread of the save completes more (mmSyncFileWake()). */
static void mmSyncFileSend(connection *conn) {
    static char buf[MM_SYNC_FILE_CHUNK];
    client *c = connGetPrivateData(conn);
    ClientReplicationData *rd = c->repl_data;
    mmSyncFile *f = rd->mm_sync_file;
    size_t ready = atomic_load(&f->ready), off = (size_t)rd->repldboff;
    if (off == ready && !f->complete && rd->replpreamble == NULL) {
        atomic_store(&f->waits, 1);
        ready = atomic_load(&f->ready);
        if (off == ready) {
            rd->repl_last_partial_write = 0;
            connSetWriteHandler(conn, NULL);
            return;
        }
    }
    const char *from = buf;
    ssize_t len;
    if (rd->replpreamble) {
        from = rd->replpreamble;
        len = (ssize_t)sdslen(rd->replpreamble);
    } else if (off < ready) {
        size_t max = ready - off;
        len = mmSyncFileRead(f, buf, max < sizeof(buf) ? max : sizeof(buf), rd->mm_sync_file_refused ? rd->mm_sync_file_refused : 1, off);
        if (len == -1 && errno == EAGAIN) {
            rd->repl_last_partial_write = 0;
            connSetWriteHandler(conn, NULL);
            if (f->retry == AE_ERR) f->retry = aeCreateTimeEvent(server.el, MM_SYNC_FILE_RETRY_MS, mmSyncFileRetry, f, NULL);
            return;
        }
        if (len <= 0) {
            serverLog(LL_WARNING, "Multi-master: read error of the temporary file of the full sync with replica %s: %s",
                      replicationGetReplicaName(c), len ? strerror(errno) : "it is too short");
            freeClient(c);
            return;
        }
    } else {
        from = f->eofmark + (off - ready);
        len = (ssize_t)(RDB_EOF_MARK_SIZE - (off - ready));
    }
    errno = 0;
    ssize_t n = connWrite(conn, from, (size_t)len);
    if (n <= 0) {
        if (connGetState(conn) == CONN_STATE_CONNECTED) {
            if (rd->replpreamble == NULL && off < ready) rd->mm_sync_file_refused = (size_t)len;
            return;
        }
        serverLog(LL_WARNING, "Multi-master: write error in the full sync with replica %s: %s", replicationGetReplicaName(c),
                  connGetLastError(conn));
        freeClient(c);
        return;
    }
    rd->mm_sync_file_refused = 0;
    server.stat_net_repl_output_bytes += n;
    rd->repl_last_partial_write = server.unixtime;
    if (rd->replpreamble) {
        sdsrange(rd->replpreamble, n, -1);
        if (sdslen(rd->replpreamble) == 0) {
            sdsfree(rd->replpreamble);
            rd->replpreamble = NULL;
        }
        return;
    }
    rd->repldboff += n;
    if (!f->complete || (size_t)rd->repldboff != ready + RDB_EOF_MARK_SIZE) return;
    connSetWriteHandler(conn, NULL);
    mmSyncFileDetach(c);
    mmSyncFileRelease(f);
    replicationSyncFileSent(c);
}

/* Let the replicas that wait for bytes of the file go on. */
static void mmSyncFileArm(mmSyncFile *f) {
    listIter li;
    listNode *ln;
    listRewind(f->replicas, &li);
    while ((ln = listNext(&li)) != NULL) {
        client *c = listNodeValue(ln);
        if (connHasWriteHandler(c->conn)) continue;
        c->repl_data->repl_last_partial_write = server.unixtime;
        if (connSetWriteHandler(c->conn, mmSyncFileSend) == C_ERR) freeClientAsync(c);
    }
}

/* Timer: the kernel had time to read the bytes that were not in the page cache. */
static long long mmSyncFileRetry(aeEventLoop *el, long long id, void *privdata) {
    UNUSED(el);
    UNUSED(id);
    ((mmSyncFile *)privdata)->retry = AE_ERR;
    mmSyncFileArm(privdata);
    return AE_NOMORE;
}

static void mmSyncFileWake(aeEventLoop *el, int fd, void *privdata, int mask) {
    UNUSED(el);
    UNUSED(mask);
    char drain[64];
    while (read(fd, drain, sizeof(drain)) > 0);
    mmSyncFileArm(privdata);
}

/* Open the file of a full sync. NULL if this node must fork: why is the reason, else it is NULL. */
mmSyncFile *mmSyncFileOpen(const char **why) {
    if (server.mm_sync_use_fork) {
        *why = "the last full sync without a fork failed";
        return NULL;
    }
    char cwd[MAXPATHLEN];
    if (getcwd(cwd, sizeof(cwd)) == NULL) {
        *why = "the current directory is not known";
        return NULL;
    }
    if (files == NULL) files = listCreate();
    mmSyncFile *f = zcalloc(sizeof(*f));
    f->fd = f->wake[0] = f->wake[1] = -1;
    f->retry = AE_ERR;
    f->replicas = listCreate();
    f->path = sdscatprintf(sdsempty(), "%s/temp-sync-%d-%llu.rdb", cwd, (int)getpid(), server.mm_sync_files);
    getRandomHexChars(f->eofmark, RDB_EOF_MARK_SIZE);
    *why = "the temporary file cannot be opened";
    f->fd = open(f->path, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC | MM_SYNC_FILE_NOATIME, 0600);
    if (f->fd == -1) {
        serverLog(LL_WARNING, "Multi-master: cannot open the temporary file %s of a full sync: %s", f->path, strerror(errno));
        goto err;
    }
    unlink(f->path);
    long long space = mmSyncFileFree(f->fd), need = mmSyncFileEstimate() + MM_SYNC_FILE_MIN_FREE;
    if (space >= 0 && space < need) {
        server.mm_sync_file_no_space++;
        serverLog(LL_WARNING, "Multi-master: the disk has %lld bytes free, and a full sync without a fork can need %lld.", space, need);
        *why = "the disk has too little free space for the temporary file";
        goto err;
    }
    int out = dup(f->fd);
    if (out == -1 || (f->out = fdopen(out, "wb")) == NULL) {
        if (out != -1) close(out);
        goto err;
    }
    if (anetPipe(f->wake, O_CLOEXEC | O_NONBLOCK, O_CLOEXEC | O_NONBLOCK) == -1) {
        f->wake[0] = f->wake[1] = -1;
        goto err;
    }
    if (aeCreateFileEvent(server.el, f->wake[0], AE_READABLE, mmSyncFileWake, f) == AE_ERR) goto err;
    listAddNodeTail(files, f);
    server.mm_sync_files++;
    *why = NULL;
    return f;

err:
    mmSyncFileFreeAll(f);
    return NULL;
}

FILE *mmSyncFileStream(mmSyncFile *f) {
    return f->out;
}

const char *mmSyncFilePath(mmSyncFile *f) {
    return f->path;
}

/* The save started: its replicas read from the file. They are in REPLICA_STATE_WAIT_BGSAVE_END, with the offset of now. */
void mmSyncFileAttach(mmSyncFile *f, int req, int rdbver, compressionAlgo compr, int stream_db) {
    listIter li;
    listNode *ln;
    listRewind(server.replicas, &li);
    while ((ln = listNext(&li)) != NULL) {
        client *c = listNodeValue(ln);
        ClientReplicationData *rd = c->repl_data;
        if (rd->repl_state != REPLICA_STATE_WAIT_BGSAVE_END || !isReplicaInCohort(c, req, rdbver, compr)) continue;
        if (req & REPLICA_REQ_RDB_CHANNEL) {
            sendCurrentOffsetToReplica(c, stream_db);
            addRdbReplicaToPsyncWait(c);
        }
        rd->mm_sync_file = f;
        rd->repl_state = REPLICA_STATE_SEND_BULK;
        rd->mm_sync_file_refused = 0;
        rd->repldbfd = -1;
        rd->repldboff = 0;
        rd->replpreamble = sdscatlen(sdsnew("$EOF:"), f->eofmark, RDB_EOF_MARK_SIZE);
        rd->replpreamble = sdscatlen(rd->replpreamble, "\r\n", 2);
        listAddNodeTail(f->replicas, c);
        serverLog(LL_NOTICE, "Multi-master: replica %s gets the full sync from a temporary file, without a fork.", replicationGetReplicaName(c));
    }
    if (listLength(f->replicas) == 0) forklessSaveCancel();
    mmSyncFileArm(f);
}

/* The thread of the save (at its end the main thread) wrote bytes bytes in all to the stream: the replicas can get them.
 * Return C_ERR after a write error, or if the disk has too little space. */
int mmSyncFilePublish(mmSyncFile *f, size_t bytes) {
    if (fflush(f->out) != 0) return C_ERR;
    long long space = mmSyncFileFree(f->fd);
    if (space >= 0 && space < MM_SYNC_FILE_MIN_FREE) {
        atomic_store(&f->full, 1);
        return C_ERR;
    }
    atomic_store(&f->ready, bytes);
    if (atomic_exchange(&f->waits, 0) && write(f->wake[1], "x", 1) == -1 && errno != EAGAIN)
        serverLog(LL_WARNING, "Multi-master: cannot wake the full sync: %s", strerror(errno));
    return C_OK;
}

/* The thread of the save is about to write more after bytes bytes. Return 1 if it must stop. */
int mmSyncFileStopped(mmSyncFile *f, size_t bytes) {
    if (bytes - atomic_load_explicit(&f->ready, memory_order_relaxed) < MM_SYNC_FILE_CHUNK) return 0;
    return mmSyncFilePublish(f, bytes) != C_OK;
}

/* A write of the save failed, and the stream did not keep the cause: write again after the end of the file to get it. */
static void mmSyncFileWriteFailed(mmSyncFile *f) {
    static const char zeros[MM_SYNC_FILE_CHUNK];
    struct stat st;
    ssize_t n = 0;
    errno = 0;
    for (int i = 0; i < 2 && n != -1; i++)
        if (fstat(f->fd, &st) == 0) n = pwrite(f->fd, zeros, sizeof(zeros), st.st_size);
    if (errno == ENOSPC || errno == EDQUOT) atomic_store(&f->full, 1);
    serverLog(LL_WARNING, "Multi-master: write error of the temporary file of a full sync: %s", errno ? strerror(errno) : "the cause is not known");
}

/* The save ended, with bytes bytes. ok: the RDB is complete and its checks passed, so the replicas can get the rest and the
 * mark. Else their links close, the disk gets the space back, and the next full sync uses fork if the cause can occur
 * again (not for a save that was cancelled). Return ok, 0 also if the last bytes cannot be written. */
int mmSyncFileSaveEnd(mmSyncFile *f, size_t bytes, int ok, int cancelled) {
    if (ok && mmSyncFilePublish(f, bytes) != C_OK) ok = 0;
    if (!ok && ferror(f->out)) mmSyncFileWriteFailed(f);
    if (fclose(f->out) != 0) ok = 0;
    f->out = NULL;
    if (ok) {
        f->complete = 1;
        mmSyncFileArm(f);
    } else {
        long long space = mmSyncFileFree(f->fd);
        int full = atomic_load(&f->full) || (space >= 0 && space < MM_SYNC_FILE_MIN_FREE);
        if (!cancelled) {
            server.mm_sync_file_failed++;
            if (full) server.mm_sync_file_disk_full++;
            server.mm_sync_use_fork = 1;
        }
        serverLog(LL_WARNING, "Multi-master: the full sync without a fork stopped%s: %lu replicas must sync again.",
                  full ? ", the disk has too little free space" : "", listLength(f->replicas));
        while (listLength(f->replicas)) {
            client *c = listNodeValue(listFirst(f->replicas));
            connSetWriteHandler(c->conn, NULL);
            mmSyncFileDetach(c);
            c->flag.protected_rdb_channel = 0;
            freeClientAsync(c);
        }
    }
    mmSyncFileRelease(f);
    return ok;
}

/* The replica c is freed. Without replicas the save of the file is of no use. */
void mmSyncFileReplicaGone(client *c) {
    mmSyncFile *f = c->repl_data->mm_sync_file;
    mmSyncFileDetach(c);
    if (listLength(f->replicas)) return;
    if (f->out) {
        serverLog(LL_NOTICE, "Multi-master: the last replica of the full sync is gone. The save stops.");
        forklessSaveCancel();
    }
    mmSyncFileRelease(f);
}

/* Each second: close the links of the replicas that take no data for repl-timeout. They hold the space of the file. */
void mmSyncFileCron(void) {
    if (files == NULL || listLength(files) == 0) return;
    listIter li;
    listNode *ln;
    listRewind(server.replicas, &li);
    while ((ln = listNext(&li)) != NULL) {
        client *c = listNodeValue(ln);
        ClientReplicationData *rd = c->repl_data;
        if (rd->mm_sync_file == NULL || rd->repl_last_partial_write == 0 || server.unixtime - rd->repl_last_partial_write <= server.repl_timeout)
            continue;
        serverLog(LL_WARNING, "Disconnecting timedout replica (full sync): %s", replicationGetReplicaName(c));
        c->flag.protected_rdb_channel = 0;
        freeClient(c);
    }
}

sds mmSyncFileCatInfo(sds info) {
    size_t bytes = 0;
    listIter li;
    listNode *ln;
    if (files) {
        listRewind(files, &li);
        while ((ln = listNext(&li)) != NULL) bytes += atomic_load(&((mmSyncFile *)listNodeValue(ln))->ready);
    }
    return sdscatprintf(info,
                        "mm_sync_files:%llu\r\n"
                        "mm_sync_files_open:%lu\r\n"
                        "mm_sync_files_bytes:%zu\r\n"
                        "mm_sync_file_no_space:%llu\r\n"
                        "mm_sync_file_disk_full:%llu\r\n"
                        "mm_sync_file_failed:%llu\r\n"
                        "mm_merge_dropped_syncs:%llu\r\n"
                        "mm_merge_kept_syncs:%llu\r\n"
                        "mm_merged_feeds:%llu\r\n"
                        "mm_merged_fallbacks:%llu\r\n"
                        "mm_merged_applied:%llu\r\n"
                        "mm_merge_not_in_aof_sec:%lld\r\n"
                        "mm_aof_rewrite_retry_sec:%lld\r\n",
                        server.mm_sync_files, files ? listLength(files) : 0UL, bytes, server.mm_sync_file_no_space,
                        server.mm_sync_file_disk_full, server.mm_sync_file_failed, server.mm_merge_dropped_syncs,
                        server.mm_merge_kept_syncs,
                        server.mm_merged_feeds,
                        server.mm_merged_fallbacks,
                        server.mm_merged_applied,
                        replicationMMMergeNotInAofSec(), aofRewriteRetrySec());
}
