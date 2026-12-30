/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* The multi-master state of the keys in a forkless save.
 *
 * A save has all data from its start (T0). The main thread writes the header with the state of the node in memory, and
 * notes where the fields of each table go (mmSnapSplit()). Then it scans the six tables, one after the other, in the time
 * slices of the iterator, and gives the encoded entries to the thread of the save. The keys come after the last table.
 *
 * Before the first change of a key, in any table, mmSnapTake() encodes all states of the key that the scan did not pass,
 * and puts the key in the set "done": the scan skips it. All states of a key go together, because the encoder of the log
 * of partial writes also reads the clocks of the key. A key that is new after T0 is in the set too.
 *
 * Only the main thread reads the tables. A state with many elements is encoded in steps (mmSnapJob): a client that writes
 * to such a key waits, the GC and the folds leave it for later, and each other change encodes the rest at once.
 *
 * The thread of the save writes the fields of a later table to a side file until their place in the RDB comes. The values
 * of the keys that a client changes before the end of the tables go to a side file too: the loader needs the clocks first.
 *
 * The RDB of a full sync with merge can leave out the keys whose writes the replica has (replicationMMRdbFilterBegin()). The
 * save owns the filter. The states of a key that is not in "done" are those of T0, in all tables, so the main thread
 * decides for such a key when it needs to know (mmSnapDecide()). A key that goes into "done" gets its decision there,
 * before the change. The hooks stay on until the end of the keys then, because the decision for a value also comes from
 * them (mmSnapWants()): a value that is left out does not go to the thread. A key with a large state is always in "done",
 * and the check of its clocks is a job (MM_SNAP_DECIDE) that comes before the jobs that encode.
 *
 * At the end of the tables the save checks itself: the number of the saved entries of each table is the size of the table
 * at T0, and the XOR of the digest terms of the saved clocks and lists is the digest of the node at T0. */

#include "server.h"
#include "mm_snapshot.h"
#include "mm_sync_file.h"
#include "mm_list.h"
#include "mm_ops.h"
#include "forkless.h"
#include "dict.h"

#define MM_SNAP_BATCH_BYTES (64 * 1024)
#define MM_SNAP_QUEUE_BYTES (16 * 1024 * 1024)
#define MM_SNAP_SCAN_BUCKETS 8
#define MM_SNAP_SCAN_ENTRIES 128
#define MM_SNAP_FILTER_BITS 21 /* 256 KB */

int mm_snap_active = 0;
int mm_snap_encoding = 0;

static const char *mm_snap_names[MM_SNAP_TABLES] = {"ops", "clocks", "lists", "marks", "partial", "elems"};

/* A part of the fields of a table for the thread of the save. end: the table has no more fields. */
typedef struct mmSnapItem {
    int table;
    int end;
    sds data;
} mmSnapItem;

/* The table of a job that decides if a filtered RDB has the key. unsaved: the tables (bits) with a state of the key that the
 * scan did not pass when the job started. */
#define MM_SNAP_DECIDE -1

typedef struct mmSnapJob {
    int table;
    sds mk;
    mmSnapEncoder *enc;
    int running;
    int unsaved;
} mmSnapJob;

/* The decision for a key, as the value of the key in the set "done". */
enum {
    MM_SNAP_LEAVE_OUT,
    MM_SNAP_KEEP,
    MM_SNAP_NOT_DECIDED
};

static struct {
    bgIterator *it;
    dict *tables[MM_SNAP_TABLES];
    size_t size[MM_SNAP_TABLES];
    size_t saved[MM_SNAP_TABLES];
    int passed[MM_SNAP_TABLES];
    size_t cursor[MM_SNAP_TABLES];
    int paused[MM_SNAP_TABLES];
    sds buf[MM_SNAP_TABLES];
    sds origins; /* The mm-gcorigins field of the marks in buf. */
    int table;
    dict *done;
    uint64_t *filter; /* A bit for each key of done (mmSnapFilterBit()). */
    dictEntry *batch[MM_SNAP_SCAN_ENTRIES];
    int nbatch;
    const_sds scan_key;
    list *jobs;
    uint64_t digest;
    uint64_t saved_digest;
    int failed;
    mmSnapOwner owner;
    struct mmRdbFilter *rdb_filter; /* NULL: the RDB has all keys. It stays after mmSnapEnd(), for mmSnapFilterSaveAux(). */
    sds name;                       /* A buffer for the keys of mmSnapWants(). */
} snap;

/* DEBUG MM-SNAPSHOT. sums: the check of each state at T0 (verify), by table. */
static struct {
    int drop;
    int pause_table;
    size_t pause_count;
    int verify;
    dict *sums[MM_SNAP_TABLES];
} snap_debug = {.pause_table = -1};

static _Atomic size_t mm_snap_queued_bytes;

static int capturing = 0;
static long long splits[MM_SNAP_TABLES];

static dictType mmSnapKeySetType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = dictEntryDestructorSdsKey,
};

/* ---- The header ---- */

/* Return 1 if a forkless save to disk needs the state of the keys of this module: on a multi-master node, and on a replica
 * that applies the frames of its primary with the multi-master rules. */
int mmSnapNeeded(void) {
    return replicationMMRules();
}

void mmSnapHeaderBegin(void) {
    capturing = 1;
    for (int t = 0; t < MM_SNAP_TABLES; t++) splits[t] = -1;
}

/* Called where the RDB header has the fields of a table. Return 1 if a forkless save writes them later: the caller then
 * writes none. */
int mmSnapSplit(rio *rdb, int table) {
    if (!capturing) return 0;
    splits[table] = (long long)sdslen(rdb->io.buffer.ptr);
    return 1;
}

/* ---- The thread of the save ---- */

struct mmSnapWriter {
    sds header;
    long long splits[MM_SNAP_TABLES + 1];
    sds path;
    int table;
    unsigned long id[MM_SNAP_TABLES];
    rio side[MM_SNAP_TABLES + 1];
    FILE *file[MM_SNAP_TABLES + 1];
    int keys_db;
    int kc_compat;
};

/* The writer of a save with the header in memory (it takes header). path: the name of the temporary file of the save.
 * complete 0: the header has an error, and the caller only frees the writer. kc_compat: write the key clocks in the older
 * format (rdbSaveMVCCKeyClocksCompat()). */
mmSnapWriter *mmSnapHeaderEnd(sds header, const char *path, int complete, int kc_compat) {
    capturing = 0;
    mmSnapWriter *w = zcalloc(sizeof(*w));
    w->header = header;
    w->path = sdsnew(path);
    w->keys_db = -1;
    w->kc_compat = kc_compat;
    if (!complete) return w;
    long long last = 0;
    for (int t = 0; t < MM_SNAP_TABLES; t++) {
        serverAssert(splits[t] >= last);
        last = w->splits[t] = splits[t];
    }
    w->splits[MM_SNAP_TABLES] = (long long)sdslen(header);
    return w;
}

void mmSnapWriterFree(mmSnapWriter *w) {
    if (w == NULL) return;
    for (int t = 0; t <= MM_SNAP_TABLES; t++)
        if (w->file[t]) fclose(w->file[t]);
    sdsfree(w->header);
    sdsfree(w->path);
    zfree(w);
}

/* The side file t (MM_SNAP_TABLES: the keys). The file has no name after it is open, so a crash leaves nothing. */
static rio *mmSnapSideRio(mmSnapWriter *w, int t) {
    if (w->file[t]) return &w->side[t];
    sds path = sdscatprintf(sdsempty(), "%s.side%d", w->path, t);
    w->file[t] = fopen(path, "w+b");
    if (w->file[t] == NULL) {
        serverLog(LL_WARNING, "forkless-save: cannot open the side file %s: %s", path, strerror(errno));
    } else {
        unlink(path);
        rioInitWithFile(&w->side[t], w->file[t]);
    }
    sdsfree(path);
    return w->file[t] ? &w->side[t] : NULL;
}

/* Add the side file t to the RDB. */
static int mmSnapSideCopy(mmSnapWriter *w, rio *rdb, int t) {
    if (w->file[t] == NULL) return C_OK;
    if (fflush(w->file[t]) != 0 || fseeko(w->file[t], 0, SEEK_SET) != 0) return C_ERR;
    char *chunk = zmalloc(PROTO_IOBUF_LEN);
    size_t n;
    int ret = C_OK;
    while (ret == C_OK && (n = fread(chunk, 1, PROTO_IOBUF_LEN, w->file[t])) > 0)
        if (rioWrite(rdb, chunk, n) == 0) ret = C_ERR;
    if (ferror(w->file[t])) ret = C_ERR;
    zfree(chunk);
    fclose(w->file[t]);
    w->file[t] = NULL;
    return ret;
}

/* Write the part of the header before the fields of the table t (MM_SNAP_TABLES: the rest) and its side file. */
static int mmSnapWriterPart(mmSnapWriter *w, rio *rdb, int t) {
    long long from = t ? w->splits[t - 1] : 0, len = w->splits[t] - from;
    if (len && rioWrite(rdb, w->header + from, (size_t)len) == 0) return C_ERR;
    w->table = t;
    return mmSnapSideCopy(w, rdb, t);
}

int mmSnapWriterStart(mmSnapWriter *w, rio *rdb) {
    return mmSnapWriterPart(w, rdb, 0);
}

/* Where the thread of the save writes a key: the side file until the RDB has all tables. NULL after an error. */
rio *mmSnapWriterKeyRio(mmSnapWriter *w, rio *rdb, int **cur_db) {
    if (w->table == MM_SNAP_TABLES) return rdb;
    *cur_db = &w->keys_db;
    return mmSnapSideRio(w, MM_SNAP_TABLES);
}

/* The data of a table has the format of its AUX fields: one field for the clocks, marks and partial keys, else a sequence
 * of [u32 length][field]. The data of the marks is [u32 length][field of the marks][field of their origins]. */
static int mmSnapWriteFields(mmSnapWriter *w, rio *out, int t, sds data) {
    static const char *prefix[MM_SNAP_TABLES] = {"mm-ops-", "mvcc-kc-", "mm-list-", "mm-gcmarks-", "mm-partial-", "mvcc-elems-"};
    char name[64];
    if (t == MM_SNAP_CLOCKS && w->kc_compat) return rdbSaveMVCCKeyClocksCompat(out, data, &w->id[t]);
    if (t == MM_SNAP_MARKS) {
        uint32_t marks_be;
        memcpy(&marks_be, data, sizeof(marks_be));
        size_t marks = ntohl(marks_be), origins = sdslen(data) - sizeof(marks_be) - marks;
        char *p = data + sizeof(marks_be);
        int len = snprintf(name, sizeof(name), "%s%lu", prefix[t], w->id[t]);
        if (rdbSaveAuxFieldVerbatim(out, name, len, p, marks) == -1) return C_ERR;
        len = snprintf(name, sizeof(name), "mm-gcorigins-%lu", w->id[t]++);
        return origins && rdbSaveAuxFieldVerbatim(out, name, len, p + marks, origins) == -1 ? C_ERR : C_OK;
    }
    if (t == MM_SNAP_CLOCKS || t == MM_SNAP_MARKS || t == MM_SNAP_PARTIAL) {
        int len = snprintf(name, sizeof(name), "%s%lu", prefix[t], w->id[t]++);
        ssize_t rc = t == MM_SNAP_CLOCKS ? rdbSaveAuxField(out, name, len, data, sdslen(data))
                                         : rdbSaveAuxFieldVerbatim(out, name, len, data, sdslen(data));
        return rc == -1 ? C_ERR : C_OK;
    }
    for (size_t pos = 0; pos < sdslen(data);) {
        uint32_t len_be;
        memcpy(&len_be, data + pos, sizeof(len_be));
        size_t flen = ntohl(len_be);
        pos += sizeof(len_be);
        int len = snprintf(name, sizeof(name), "%s%lu", prefix[t], w->id[t]++);
        if (rdbSaveAuxFieldVerbatim(out, name, len, data + pos, flen) == -1) return C_ERR;
        pos += flen;
    }
    return C_OK;
}

static void mmSnapItemFree(void *ptr) {
    mmSnapItem *item = ptr;
    if (item->data) atomic_fetch_sub_explicit(&mm_snap_queued_bytes, sdslen(item->data), memory_order_relaxed);
    sdsfree(item->data);
    zfree(item);
}

/* Write an item of the main thread. The keys of the side file have their own SELECTDB, so *cur_db is not known after it. */
int mmSnapWriterItem(mmSnapWriter *w, rio *rdb, int *cur_db, void *ptr) {
    mmSnapItem *item = ptr;
    serverAssert(item->table >= w->table);
    if (!item->end) {
        rio *out = item->table == w->table ? rdb : mmSnapSideRio(w, item->table);
        return out ? mmSnapWriteFields(w, out, item->table, item->data) : C_ERR;
    }
    *cur_db = -1;
    return mmSnapWriterPart(w, rdb, item->table + 1);
}

/* ---- The main thread: encode ---- */

void replicationMMGcOriginsAppend(sds *buf, const char *mk, size_t len, const mmGcMarkOrigin *o, int n);

static void mmSnapSend(int t, sds data, int end) {
    mmSnapItem *item = zmalloc(sizeof(*item));
    *item = (mmSnapItem){t, end, data};
    if (data) atomic_fetch_add_explicit(&mm_snap_queued_bytes, sdslen(data), memory_order_relaxed);
    bgIteratorQueueData(snap.it, item, mmSnapItemFree);
}

static void mmSnapFlushBuf(int t) {
    if (snap.buf[t] == NULL || sdslen(snap.buf[t]) == 0) return;
    if (t == MM_SNAP_MARKS) {
        uint32_t len_be = htonl((uint32_t)sdslen(snap.buf[t]));
        sds data = sdscatsds(sdsnewlen(&len_be, sizeof(len_be)), snap.buf[t]);
        if (snap.origins) data = sdscatsds(data, snap.origins);
        sdsfree(snap.origins);
        sdsfree(snap.buf[t]);
        snap.origins = NULL;
        snap.buf[t] = data;
    }
    mmSnapSend(t, snap.buf[t], 0);
    snap.buf[t] = NULL;
}

/* A sum of the bytes of s that does not depend on their order: a rehash changes the order of the elements in the encoding. */
static uint64_t mmSnapSum(const char *s, size_t len) {
    uint64_t sum = len * 0x9E3779B97F4A7C15ULL;
    for (size_t i = 0; i < len; i++) {
        uint64_t x = ((uint64_t)(unsigned char)s[i] + 1) * 0xBF58476D1CE4E5B9ULL;
        sum += x ^ (x >> 29);
    }
    return sum;
}

/* Multi-master stops the forkless save. It starts again later: a save of the node as a scheduled BGSAVE, the save before
 * the removal of the keys that a peer deleted by its own cron (mmAwayCron()), an AOF rewrite as a scheduled rewrite
 * (aofForklessRewriteDone()). For a full sync the replicas ask again. */
void mmSnapSaveAgain(void) {
    server.mm_snapshot_restarts++;
    if (snap.owner != MM_SNAP_SAVE) return;
    if (!replicationMMAwaySaveAgain()) server.rdb_bgsave_scheduled = 1;
}

static void mmSnapFail(const char *what, int t, const_sds mk) {
    if (snap.failed) return;
    snap.failed = 1;
    server.mm_snapshot_check_failures++;
    if (snap.owner == MM_SNAP_SAVE) server.mm_snapshot_use_fork = 1;
    if (snap.owner == MM_SNAP_AOF) aofForklessUseFork();
    mmSnapSaveAgain();
    sds key = mk == NULL || server.hide_user_data_from_log ? sdsempty() : sdscatrepr(sdsnew(" key "), mk + sizeof(uint64_t), sdslen(mk) - sizeof(uint64_t));
    serverLog(LL_WARNING,
              "forkless-save: the check of the multi-master state failed: %s (table %s%.200s). The file is deleted, and %s.",
              what, t >= 0 ? mm_snap_names[t] : "none", key, snap.owner == MM_SNAP_SYNC ? "the next full sync uses fork" : snap.owner == MM_SNAP_AOF ? "an AOF rewrite with fork is scheduled"
                                                                                                                                                     : "a save with fork is scheduled");
    sdsfree(key);
}

int mmSnapFailed(void) {
    return snap.failed;
}

/* The state at T0 of the key mk in the table t is out (NULL: it has nothing to save). */
static void mmSnapVerify(int t, const_sds mk, const char *out, size_t len) {
    if (snap_debug.sums[t] == NULL) return;
    dictEntry *de = dictFind(snap_debug.sums[t], mk);
    if (de == NULL || dictGetUnsignedIntegerVal(de) != mmSnapSum(out, len))
        mmSnapFail("a state changed before it was saved", t, mk);
}

/* The state mk of a table with one field for each key is complete. */
static void mmSnapEmitField(int t, const_sds mk, sds out) {
    mmSnapVerify(t, mk, out, out ? sdslen(out) : 0);
    if (out == NULL) return;
    size_t head = t == MM_SNAP_ELEMS ? 0 : sizeof(uint32_t) + sdslen(mk);
    uint32_t len_be = htonl((uint32_t)(head + sdslen(out)));
    if (snap.buf[t] == NULL) snap.buf[t] = sdsempty();
    snap.buf[t] = sdscatlen(snap.buf[t], &len_be, sizeof(len_be));
    if (head) {
        len_be = htonl((uint32_t)sdslen(mk));
        snap.buf[t] = sdscatlen(snap.buf[t], &len_be, sizeof(len_be));
        snap.buf[t] = sdscatlen(snap.buf[t], mk, sdslen(mk));
    }
    snap.buf[t] = sdscatsds(snap.buf[t], out);
    sdsfree(out);
    if (sdslen(snap.buf[t]) >= MM_SNAP_BATCH_BYTES) mmSnapFlushBuf(t);
}

static mmSnapEncoder *mmSnapEncoderOf(int t, dictEntry *de) {
    if (t == MM_SNAP_OPS) return mmOpsSnapEncoder(dictGetVal(de));
    if (t == MM_SNAP_LISTS) return mmListSnapEncoder(dictGetVal(de));
    return replicationMMElemsSnapEncoder(dictGetKey(de), dictGetVal(de));
}

static size_t mmSnapWeight(int t, dictEntry *de) {
    if (t == MM_SNAP_OPS) return mmOpsSnapWeight(dictGetVal(de));
    if (t == MM_SNAP_LISTS) return mmListSnapWeight(dictGetVal(de));
    return t == MM_SNAP_ELEMS ? replicationMMElemsSnapWeight(dictGetVal(de)) : 0;
}

/* Add the entry de of a table with small entries to the batch *buf, and the origins of a mark to *origins. */
static void mmSnapAppendSmall(int t, dictEntry *de, sds *buf, sds *origins) {
    if (t == MM_SNAP_CLOCKS) {
        replicationMMKeyClockSnapAppend(buf, de);
        return;
    }
    sds mk = dictGetKey(de);
    uint32_t len_be = htonl((uint32_t)sdslen(mk));
    uint64_t ts_be;
    if (t == MM_SNAP_MARKS) {
        mmGcMarkOrigin o[MM_GC_MARK_ORIGINS_MAX];
        int n;
        ts_be = htonu64(mmOpsSnapMark(de, o, &n));
        replicationMMGcOriginsAppend(origins, mk, sdslen(mk), o, n);
    } else {
        ts_be = htonu64(dictGetUnsignedIntegerVal(de));
    }
    *buf = sdscatlen(*buf, &len_be, sizeof(len_be));
    *buf = sdscatlen(*buf, mk, sdslen(mk));
    *buf = sdscatlen(*buf, &ts_be, sizeof(ts_be));
}

static sds mmSnapEncodeAll(mmSnapEncoder *enc) {
    while (!enc->step(enc, 0));
    sds out = enc->out;
    enc->out = NULL;
    enc->release(enc);
    return out;
}

/* Save the entry de of the table t. With steps, a state with many elements becomes a job. keep 0: the filtered RDB does not
 * have the key, so the entry only counts for the checks at the end. */
static void mmSnapCapture(int t, dictEntry *de, int steps, int keep) {
    snap.saved[t]++;
    if (t == MM_SNAP_CLOCKS) snap.saved_digest ^= replicationMMKeyClockSnapTerm(de);
    if (t == MM_SNAP_LISTS) snap.saved_digest ^= mmListSnapTerm(dictGetVal(de));
    if (!keep) return;
    if (t == MM_SNAP_CLOCKS || t == MM_SNAP_MARKS || t == MM_SNAP_PARTIAL) {
        if (snap.buf[t] == NULL) snap.buf[t] = sdsempty();
        size_t before = sdslen(snap.buf[t]);
        sds origins = NULL;
        mmSnapAppendSmall(t, de, &snap.buf[t], &origins);
        if (snap_debug.sums[t]) {
            sds state = sdsnewlen(snap.buf[t] + before, sdslen(snap.buf[t]) - before);
            if (origins) state = sdscatsds(state, origins);
            mmSnapVerify(t, dictGetKey(de), state, sdslen(state));
            sdsfree(state);
        }
        if (origins) snap.origins = sdscatsds(snap.origins ? snap.origins : sdsempty(), origins);
        sdsfree(origins);
        if (sdslen(snap.buf[t]) >= MM_SNAP_BATCH_BYTES) mmSnapFlushBuf(t);
        return;
    }
    mmSnapEncoder *enc = mmSnapEncoderOf(t, de);
    if (steps && mmSnapWeight(t, de) > MM_SNAP_BIG_STATE) {
        mmSnapJob *job = zmalloc(sizeof(*job));
        *job = (mmSnapJob){t, sdsdup(dictGetKey(de)), enc, 0, 0};
        listAddNodeTail(snap.jobs, job);
        return;
    }
    sds mk = dictGetKey(de);
    mmSnapEmitField(t, mk, mmSnapEncodeAll(enc));
}

static robj *mmSnapNameOf(const_sds mk) {
    return createStringObject(mk + sizeof(uint64_t), sdslen(mk) - sizeof(uint64_t));
}

static listNode *mmSnapJobOf(const_sds mk) {
    listIter li;
    listNode *ln;
    listRewind(snap.jobs, &li);
    while ((ln = listNext(&li)) != NULL)
        if (!sdscmp(((mmSnapJob *)listNodeValue(ln))->mk, mk)) return ln;
    return NULL;
}

/* Remove a job from the list and let the clients that wait for its last job go on. */
static void mmSnapJobEnd(listNode *ln) {
    mmSnapJob *job = listNodeValue(ln);
    listDelNode(snap.jobs, ln);
    if (job->enc) job->enc->release(job->enc);
    if (mmSnapJobOf(job->mk) == NULL) {
        robj *name = mmSnapNameOf(job->mk);
        unblockClientsInUseOnKey(name);
        decrRefCount(name);
    }
    sdsfree(job->mk);
    zfree(job);
}

/* The entry of the key mk in the table t, or NULL. */
static void *mmSnapStateOf(int t, sds mk) {
    dictEntry *de = snap.tables[t] ? dictFind(snap.tables[t], mk) : NULL;
    return de ? dictGetVal(de) : NULL;
}

/* Decide if the RDB has the key mk. The key is not in the set "done", so its states are those of T0. With steps, return
 * MM_SNAP_NOT_DECIDED if the key has too many clocks for one step. */
static int mmSnapDecide(sds mk, int steps) {
    if (snap.rdb_filter == NULL) return MM_SNAP_KEEP;
    mm_snap_encoding++;
    int keep = replicationMMRdbFilterDecideKey(snap.rdb_filter, mk, steps);
    mm_snap_encoding--;
    if (keep == -1) return MM_SNAP_NOT_DECIDED;
    return keep ? MM_SNAP_KEEP : MM_SNAP_LEAVE_OUT;
}

/* Save the states of the key mk in the tables of the bits unsaved. The log goes last: its encoder can remove a stale element
 * entry of the key, which calls mmSnapTakeKey() again. */
static void mmSnapCaptureKey(sds mk, int unsaved, int steps, int keep) {
    static const int order[MM_SNAP_TABLES] = {MM_SNAP_CLOCKS, MM_SNAP_LISTS, MM_SNAP_MARKS, MM_SNAP_PARTIAL, MM_SNAP_ELEMS, MM_SNAP_OPS};
    mm_snap_encoding++;
    for (int i = 0; i < MM_SNAP_TABLES; i++) {
        dictEntry *de = unsaved & (1 << order[i]) ? dictFind(snap.tables[order[i]], mk) : NULL;
        if (de) mmSnapCapture(order[i], de, steps, keep);
    }
    mm_snap_encoding--;
}

/* Run a job until the deadline (0: to its end). Return 1 if it ended. */
static int mmSnapJobRun(listNode *ln, uint64_t deadline) {
    mmSnapJob *job = listNodeValue(ln);
    job->running = 1;
    mm_snap_encoding++;
    int end = job->enc->step(job->enc, deadline);
    mm_snap_encoding--;
    job->running = 0;
    if (!end) return 0;
    sds out = job->enc->out;
    job->enc->out = NULL;
    if (job->table == MM_SNAP_DECIDE) {
        int keep = out != NULL;
        sdsfree(out);
        dictSetUnsignedIntegerVal(dictFind(snap.done, job->mk), keep ? MM_SNAP_KEEP : MM_SNAP_LEAVE_OUT);
        mmSnapCaptureKey(job->mk, job->unsaved, 1, keep);
    } else {
        mmSnapEmitField(job->table, job->mk, out);
    }
    mmSnapJobEnd(ln);
    return 1;
}

/* End the jobs of the key mk, before a change. A job can call this function (mmSnapTakeKey()), so each step starts at the
 * head of the list. */
static void mmSnapFinishJobs(const_sds mk) {
    listNode *ln = listFirst(snap.jobs);
    while (ln) {
        mmSnapJob *job = listNodeValue(ln);
        if (job->running || sdscmp(job->mk, mk)) {
            ln = listNextNode(ln);
        } else {
            mmSnapJobRun(ln, 0);
            ln = listFirst(snap.jobs);
        }
    }
}

/* The entry of the key mk in the table t, if the save still needs it, or NULL. */
static dictEntry *mmSnapUnsaved(int t, sds mk) {
    if (snap.passed[t] || (t == snap.table && snap.scan_key && !sdscmp(snap.scan_key, mk))) return NULL;
    dictEntry *de = dictFind(snap.tables[t], mk);
    return de && !hashtableScanHasPassedKey(snap.tables[t], mk, snap.cursor[t]) ? de : NULL;
}

/* The bit of the key mk in snap.filter. The scan looks in the set "done" for each entry, and most keys are not in it: a
 * clear bit says so without the hash and the cache misses of a lookup. It uses only the last bytes of the key. */
static uint64_t mmSnapFilterBit(const_sds mk) {
    size_t len = sdslen(mk);
    uint64_t a, b;
    memcpy(&a, mk + len - sizeof(a), sizeof(a));
    memcpy(&b, mk + (len - sizeof(b)) / 2, sizeof(b));
    return ((a ^ (b << 29 | b >> 35) ^ len) * 0x9E3779B97F4A7C15ULL) >> (64 - MM_SNAP_FILTER_BITS);
}

static int mmSnapIsDone(const_sds mk) {
    uint64_t bit = mmSnapFilterBit(mk);
    return (snap.filter[bit / 64] >> (bit % 64) & 1) && dictFind(snap.done, mk) != NULL;
}

/* Save all states of the key mk that the scan did not pass, and take the key out of the scan. For a filtered RDB, first
 * decide if it has the key. */
static void mmSnapTakeKey(sds mk, int steps) {
    if (dictFind(snap.done, mk) == NULL) {
        int decision = mmSnapDecide(mk, steps), unsaved = 0;
        for (int t = 0; t < MM_SNAP_TABLES; t++)
            if (mmSnapUnsaved(t, mk)) unsaved |= 1 << t;
        uint64_t bit = mmSnapFilterBit(mk);
        snap.filter[bit / 64] |= 1ULL << (bit % 64);
        sds key = sdsdup(mk);
        dictAdd(snap.done, key, NULL);
        dictSetUnsignedIntegerVal(dictFind(snap.done, key), decision);
        if (decision == MM_SNAP_NOT_DECIDED) {
            mmSnapJob *job = zmalloc(sizeof(*job));
            mmSnapEncoder *enc = replicationMMRdbFilterDecider(snap.rdb_filter, mmSnapStateOf(MM_SNAP_ELEMS, mk), mmSnapStateOf(MM_SNAP_OPS, mk));
            *job = (mmSnapJob){MM_SNAP_DECIDE, sdsdup(mk), enc, 0, unsaved};
            listAddNodeTail(snap.jobs, job);
        } else {
            mmSnapCaptureKey(mk, unsaved, steps, decision);
        }
    }
    if (!steps && listLength(snap.jobs)) mmSnapFinishJobs(mk);
}

/* mmSnapBefore(): the state of a key is about to change. The callers can have the key in the buffer of the lookups, which
 * the encoders use too. table: the table of the change, only for DEBUG MM-SNAPSHOT DROP-HOOK. */
void mmSnapTake(int table, const char *mk, size_t len) {
    if (snap_debug.drop & (1 << table)) return;
    sds key = sdsnewlen(mk, len), lookup = replicationMMLookupKeySwap(NULL);
    mmSnapTakeKey(key, 0);
    sdsfree(replicationMMLookupKeySwap(lookup));
    sdsfree(key);
}

/* Return 1 if the save still decides which keys the RDB has. */
int mmSnapDecides(void) {
    return mm_snap_active && snap.rdb_filter != NULL;
}

/* bgIteratorPrescan.wants for a filtered RDB: the iterator has the value of a key of T0. Return false if the RDB does not
 * have the key. The iterator asks one time for each key, so this also counts them. */
static bool mmSnapWants(void *privdata, int dbid, const_sds key) {
    UNUSED(privdata);
    if (!mm_snap_active) return true;
    uint64_t dbid_be = htonu64((uint64_t)dbid);
    sdsclear(snap.name);
    snap.name = sdscatlen(snap.name, &dbid_be, sizeof(dbid_be));
    snap.name = sdscatlen(snap.name, key, sdslen(key));
    int decision;
    dictEntry *de = mmSnapIsDone(snap.name) ? dictFind(snap.done, snap.name) : NULL;
    if (de == NULL) {
        decision = mmSnapDecide(snap.name, 0);
    } else {
        if (dictGetUnsignedIntegerVal(de) == MM_SNAP_NOT_DECIDED) {
            sds lookup = replicationMMLookupKeySwap(NULL);
            mmSnapTakeKey(snap.name, 0);
            sdsfree(replicationMMLookupKeySwap(lookup));
        }
        decision = (int)dictGetUnsignedIntegerVal(dictFind(snap.done, snap.name));
    }
    replicationMMRdbFilterCount(snap.rdb_filter, decision == MM_SNAP_KEEP);
    return decision == MM_SNAP_KEEP;
}

/* The end of a filtered RDB, after mmSnapEnd(): the counts of its keys (replicationMMRdbFilterSaveAux()). */
int mmSnapFilterSaveAux(rio *rdb) {
    return snap.rdb_filter ? replicationMMRdbFilterSaveAuxOf(snap.rdb_filter, rdb) : 0;
}

/* A merge is about to work on the key mk: a large state is encoded in steps, and the merge processes events between two
 * steps. mmSnapBefore() then has nothing to encode for the key. */
void mmSnapTakeInMerge(const_sds mk) {
    if (!mmSnapHolds(mk)) return;
    sds key = sdsdup(mk);
    mmSnapTakeKey(key, 1);
    listNode *ln;
    while (mm_snap_active && (ln = mmSnapJobOf(key)) != NULL) {
        mmSnapJobRun(ln, getMonotonicUs() + 1000);
        replicationMMMergeYieldUnit();
    }
    sdsfree(key);
}

static int mmSnapHasBig(sds mk) {
    if (dictFind(snap.done, mk)) return mmSnapJobOf(mk) != NULL;
    for (int t = 0; t < MM_SNAP_TABLES; t++) {
        dictEntry *de = mmSnapUnsaved(t, mk);
        if (de && mmSnapWeight(t, de) > MM_SNAP_BIG_STATE) return 1;
    }
    return 0;
}

int mmSnapHoldsKey(const char *mk, size_t len) {
    sds key = sdsnewlen(mk, len);
    int holds = mmSnapHasBig(key);
    sdsfree(key);
    return holds;
}

/* A client is about to write to key. Return 1 if it must wait (blockClientInUseOnKeys()): the key has a large state that is
 * not saved. Its jobs go first. */
int mmSnapClientWaits(int dbid, robj *key) {
    if (!mm_snap_active) return 0;
    uint64_t dbid_be = htonu64((uint64_t)dbid);
    robj *name = getDecodedObject(key);
    sds mk = sdscatsds(sdsnewlen(&dbid_be, sizeof(dbid_be)), objectGetVal(name));
    decrRefCount(name);
    int waits = mmSnapHasBig(mk);
    if (waits) {
        mmSnapTakeKey(mk, 1);
        listNode *ln = mmSnapJobOf(mk);
        if (ln) {
            listUnlinkNode(snap.jobs, ln);
            listLinkNodeHead(snap.jobs, ln);
        }
    }
    sdsfree(mk);
    return waits;
}

/* ---- The main thread: scan ---- */

static void mmSnapScanEntry(dictEntry *de) {
    sds mk = dictGetKey(de);
    if (mmSnapIsDone(mk)) return;
    if (mmSnapWeight(snap.table, de) > MM_SNAP_BIG_STATE) {
        mmSnapTakeKey(mk, 1);
        return;
    }
    int decision = mmSnapDecide(mk, 1);
    if (decision == MM_SNAP_NOT_DECIDED) {
        mmSnapTakeKey(mk, 1);
        return;
    }
    snap.scan_key = mk;
    mm_snap_encoding++;
    mmSnapCapture(snap.table, de, 0, decision);
    mm_snap_encoding--;
    snap.scan_key = NULL;
}

static void mmSnapScanCollect(void *privdata, void *entry) {
    UNUSED(privdata);
    if (snap.nbatch == MM_SNAP_SCAN_ENTRIES) {
        mmSnapScanEntry(entry);
        return;
    }
    valkey_prefetch(entry);
    snap.batch[snap.nbatch++] = entry;
}

/* Save the entries of the next buckets of the table t. Each entry, its key and its state are in different places of the
 * memory, so the scan loads them for all entries of the batch together. No event runs in between: the cursor moves after
 * the last entry. */
static void mmSnapScan(int t) {
    int small = t == MM_SNAP_CLOCKS || t == MM_SNAP_MARKS || t == MM_SNAP_PARTIAL;
    size_t cursor = snap.cursor[t];
    snap.nbatch = 0;
    for (int i = 0; i < MM_SNAP_SCAN_BUCKETS; i++) {
        cursor = hashtableScan(snap.tables[t], cursor, mmSnapScanCollect, NULL);
        if (cursor == 0) break;
    }
    for (int i = 0; i < snap.nbatch; i++) {
        valkey_prefetch(dictGetKey(snap.batch[i]));
        if (!small) valkey_prefetch(dictGetVal(snap.batch[i]));
    }
    for (int i = 0; i < snap.nbatch; i++) mmSnapScanEntry(snap.batch[i]);
    snap.cursor[t] = cursor;
}

/* The checks at the end of the tables. */
static void mmSnapCheck(void) {
    for (int t = 0; t < MM_SNAP_TABLES; t++)
        if (snap.saved[t] != snap.size[t]) mmSnapFail("the number of saved entries is not the size of the table at the start", t, NULL);
    if (snap.saved_digest != snap.digest) mmSnapFail("the digest is not the digest of the start", -1, NULL);
}

/* Free the state of the scan. The hooks are off then. */
void mmSnapEnd(void) {
    if (!mm_snap_active) return;
    mm_snap_active = 0;
    while (listLength(snap.jobs)) mmSnapJobEnd(listFirst(snap.jobs));
    listRelease(snap.jobs);
    snap.jobs = NULL;
    for (int t = 0; t < MM_SNAP_TABLES; t++) {
        if (snap.paused[t]) hashtableResumeRehashing(snap.tables[t]);
        snap.paused[t] = 0;
        sdsfree(snap.buf[t]);
        snap.buf[t] = NULL;
        if (snap_debug.sums[t]) dictRelease(snap_debug.sums[t]);
        snap_debug.sums[t] = NULL;
    }
    sdsfree(snap.origins);
    snap.origins = NULL;
    freeDictAsync(snap.done);
    snap.done = NULL;
    zfree(snap.filter);
    snap.filter = NULL;
    sdsfree(snap.name);
    snap.name = NULL;
}

/* A time slice of the scan. Return true when all tables are saved: the iterator then goes on with the keys. For a filtered
 * RDB the hooks stay on until the end of the iterator. */
static bool mmSnapStep(void *privdata, uint64_t deadline) {
    UNUSED(privdata);
    while (snap.table < MM_SNAP_TABLES) {
        int t = snap.table;
        if (snap.failed) break;
        if (snap_debug.pause_table == t && snap.saved[t] >= snap_debug.pause_count) return false;
        if (listLength(snap.jobs)) {
            if (!mmSnapJobRun(listFirst(snap.jobs), deadline) || getMonotonicUs() >= deadline) return false;
            continue;
        }
        if (atomic_load_explicit(&mm_snap_queued_bytes, memory_order_relaxed) > MM_SNAP_QUEUE_BYTES) return false;
        if (snap.passed[t]) {
            mmSnapFlushBuf(t);
            mmSnapSend(t, NULL, 1);
            snap.table++;
            continue;
        }
        if (!snap.paused[t]) {
            hashtablePauseRehashing(snap.tables[t]);
            snap.paused[t] = 1;
        }
        mmSnapScan(t);
        if (snap.cursor[t] == 0) {
            snap.passed[t] = 1;
            hashtableResumeRehashing(snap.tables[t]);
            snap.paused[t] = 0;
        }
        if (getMonotonicUs() >= deadline) return false;
    }
    if (!snap.failed) mmSnapCheck();
    if (snap.failed) {
        forklessSaveCancel();
        return false;
    }
    if (snap.rdb_filter == NULL) mmSnapEnd();
    return true;
}

static void mmSnapStop(void *privdata) {
    UNUSED(privdata);
    mmSnapEnd();
}

/* A key of T0 changed, and the save did not have its value yet: the write did not go through a command that waits. */
static void mmSnapTorn(void *privdata, int dbid, const_sds key) {
    UNUSED(privdata);
    if (snap.failed) return;
    uint64_t dbid_be = htonu64((uint64_t)dbid);
    sds mk = sdscatlen(sdsnewlen(&dbid_be, sizeof(dbid_be)), key, sdslen(key));
    mmSnapFail("a value changed before it was saved", -1, mk);
    sdsfree(mk);
    forklessSaveCancel();
}

/* DEBUG MM-SNAPSHOT VERIFY: the sum of each state at T0. */
static void mmSnapVerifyStart(int t) {
    snap_debug.sums[t] = dictCreate(&mmSnapKeySetType);
    if (snap.tables[t] == NULL) return;
    mm_snap_encoding++;
    dictIterator *di = dictGetSafeIterator(snap.tables[t]);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        int small = t == MM_SNAP_CLOCKS || t == MM_SNAP_MARKS || t == MM_SNAP_PARTIAL;
        sds out = small ? sdsempty() : mmSnapEncodeAll(mmSnapEncoderOf(t, de));
        sds origins = NULL;
        if (small) mmSnapAppendSmall(t, de, &out, &origins);
        if (origins) out = sdscatsds(out, origins);
        sdsfree(origins);
        sds mk = sdsdup(dictGetKey(de));
        dictAdd(snap_debug.sums[t], mk, NULL);
        dictSetUnsignedIntegerVal(dictFind(snap_debug.sums[t], mk), mmSnapSum(out, out ? sdslen(out) : 0));
        sdsfree(out);
    }
    dictReleaseIterator(di);
    mm_snap_encoding--;
}

/* Start the save of the state of the keys, in the same step of the main thread as the header and the iterator. owner: the
 * user of the save. A write over the file size limit of the process sends SIGXFSZ, which stops the process. With a fork this
 * was only the child. Without the signal it is a write error of the save (EFBIG). */
void mmSnapStart(bgIterator *it, mmSnapOwner owner) {
    signal(SIGXFSZ, SIG_IGN);
    replicationMMRdbFilterFree(snap.rdb_filter);
    memset(&snap, 0, sizeof(snap));
    if (owner == MM_SNAP_SYNC) snap.rdb_filter = replicationMMRdbFilterTake();
    snap.name = sdsempty();
    snap.owner = owner;
    snap.it = it;
    snap.tables[MM_SNAP_OPS] = mmOpsSnapTable(MM_SNAP_OPS);
    snap.tables[MM_SNAP_MARKS] = mmOpsSnapTable(MM_SNAP_MARKS);
    snap.tables[MM_SNAP_LISTS] = mmListSnapTable();
    snap.tables[MM_SNAP_CLOCKS] = server.mvcc_key_clock;
    snap.tables[MM_SNAP_ELEMS] = server.mvcc_key_elems;
    snap.tables[MM_SNAP_PARTIAL] = replicationMMPartialTable();
    snap.jobs = listCreate();
    snap.done = dictCreate(&mmSnapKeySetType);
    snap.filter = zcalloc((1ULL << MM_SNAP_FILTER_BITS) / 8);
    snap.digest = server.mvcc_digest;
    if (snap_debug.verify)
        for (int t = 0; t < MM_SNAP_TABLES; t++) mmSnapVerifyStart(t);
    for (int t = 0; t < MM_SNAP_TABLES; t++) {
        snap.size[t] = snap.tables[t] ? dictSize(snap.tables[t]) : 0;
        snap.passed[t] = snap.size[t] == 0;
    }
    mm_snap_active = 1;
    bgIteratorSetPrescan(it, (bgIteratorPrescan){mmSnapStep, mmSnapStop, mmSnapTorn, snap.rdb_filter ? mmSnapWants : NULL});
}

/* A change of a table as a whole (a flush, a load that replaces the data, multi-master off): it stops the save. A merge
 * changes the tables key by key (mmSnapBefore()). */
void mmSnapCancel(const char *reason) {
    if (!mm_snap_active) return;
    serverLog(LL_NOTICE, "forkless-save: the save stops and starts again later: %s", reason);
    mmSnapSaveAgain();
    forklessSaveCancel();
}

/* ---- Tests ---- */

static int mmSnapTableOf(const char *name) {
    for (int t = 0; t < MM_SNAP_TABLES; t++)
        if (!strcasecmp(name, mm_snap_names[t])) return t;
    return -1;
}

/* DEBUG MM-SNAPSHOT: control the scan of the state of the keys in the tests. */
void mmSnapDebugCommand(client *c) {
    char *sub = objectGetVal(c->argv[2]);
    int t = c->argc > 3 ? mmSnapTableOf(objectGetVal(c->argv[3])) : -1;
    long long n;
    if (!strcasecmp(sub, "pause") && c->argc == 5 && t >= 0) {
        if (getLongLongFromObjectOrReply(c, c->argv[4], &n, NULL) != C_OK) return;
        snap_debug.pause_table = t;
        snap_debug.pause_count = n > 0 ? (size_t)n : 0;
        addReply(c, shared.ok);
    } else if (!strcasecmp(sub, "resume") && c->argc == 3) {
        snap_debug.pause_table = -1;
        addReply(c, shared.ok);
    } else if (!strcasecmp(sub, "verify") && c->argc == 4) {
        snap_debug.verify = atoi(objectGetVal(c->argv[3])) != 0;
        addReply(c, shared.ok);
    } else if (!strcasecmp(sub, "drop-hook") && c->argc == 4) {
        snap_debug.drop = t >= 0 ? 1 << t : (strcasecmp(objectGetVal(c->argv[3]), "all") ? 0 : -1);
        addReply(c, shared.ok);
    } else if (!strcasecmp(sub, "sync-free") && c->argc == 4) {
        if (getLongLongFromObjectOrReply(c, c->argv[3], &n, NULL) != C_OK) return;
        mmSyncFileDebugFree(n);
        addReply(c, shared.ok);
    } else if (!strcasecmp(sub, "passed") && c->argc == 5 && t >= 0) {
        uint64_t dbid_be = htonu64((uint64_t)c->db->id);
        sds mk = sdscatsds(sdsnewlen(&dbid_be, sizeof(dbid_be)), objectGetVal(c->argv[4]));
        int passed = !mm_snap_active || snap.passed[t] || (snap.tables[t] && snap.cursor[t] && hashtableScanHasPassedKey(snap.tables[t], mk, snap.cursor[t]));
        sdsfree(mk);
        addReplyLongLong(c, passed);
    } else if (!strcasecmp(sub, "status") && c->argc == 3) {
        sds s = sdsempty();
        if (mm_snap_active)
            s = sdscatprintf(s, "table=%s saved=%zu done=%zu jobs=%lu", snap.table < MM_SNAP_TABLES ? mm_snap_names[snap.table] : "end",
                             snap.table < MM_SNAP_TABLES ? snap.saved[snap.table] : 0, dictSize(snap.done), listLength(snap.jobs));
        addReplyBulkSds(c, s);
    } else {
        addReplySubcommandSyntaxError(c);
    }
}
