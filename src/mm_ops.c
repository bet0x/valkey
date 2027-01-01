/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Ordered operation log of the partial writes of a multi-master node (spec 017).
 *
 * A partial write changes a part of a string key, a hash field or a sorted set member, and its result depends on the
 * old value: APPEND, SETRANGE, SETBIT, BITFIELD, PFADD, PFMERGE, INCR and the other counters, INCREX, HINCRBY,
 * HINCRBYFLOAT, ZINCRBY, ZADD INCR|GT|LT. Such a write goes to the other nodes as MMOP <key> <ts> <origin> <command> <args>.
 *
 * Each node keeps, for each key, the partial writes that are newer than the last full write of their target, in clock
 * order, each with an undo record. A write that comes out of order undoes the newer writes, applies itself, and
 * applies them again. An old full write of the key does the same. All nodes so get the value of the sequential run of
 * all writes in clock order. The GC removes the writes that are older than the cutoff of the tombstone GC.
 * Integer additions commute: a counter write (INCR, INCRBY, DECR, DECRBY, HINCRBY) that comes out of order is added to
 * the current value without undo and redo when all newer entries of the key are counter writes (mmoCommutes()).
 * HyperLogLog writes (PFADD, HLLMERGE: the maximum of each register) commute in the same way with each other
 * (mmoHllCommutes()). In a run of HyperLogLog entries only the first entry keeps the full value as its undo record; the
 * value before another entry of the run is the value of the first entry with the writes of the run before it
 * (mmoHllBefore()). After each HyperLogLog write the value gets its canonical form (hllCanonical()), so that the nodes
 * have the same bytes in all orders. */

#include "server.h"
#include "mm_ops.h"
#include "mm_snapshot.h"
#include "module.h"
#include "scripting_engine.h"
#include "cluster.h"
#include "cluster_migrateslots.h"
#include "bgiteration.h"
#include "crc64.h"

#include <ctype.h>
#include <math.h>

#define MMO_STRING 0
#define MMO_HASH 1
#define MMO_ZSET 2

#define MMO_CHANGED (1 << 0)
#define MMO_CREATED (1 << 1)
#define MMO_EXISTED (1 << 2)
#define MMO_FULL (1 << 3)
#define MMO_EXPIRED (1 << 4)
#define MMO_LOCAL_KEPT (1 << 5)
#define MMO_DELTA (1 << 6)
#define MMO_HLLRUN (1 << 7)
#define MMO_PLAIN_MASK (MMO_CHANGED | MMO_EXISTED | MMO_DELTA | MMO_CREATED | MMO_EXPIRED)
#define MMO_PLAIN (MMO_CHANGED | MMO_EXISTED | MMO_DELTA)

#define MMO_ENC_VERSION 2
#define MMO_ENC_VERSION_HLLRUN 3
#define MMO_BLOCK 511
#define MMO_SMALL_STRING 4096
#define MMO_BATCH_COST_MAX 65536
#define MMO_BATCH_COST_HARD (8 * MMO_BATCH_COST_MAX)
#define MMO_BATCH_FRAME_COST 64
#define MMO_SCAN_COST 64
#define MMO_HOLD_IDLE_US 20000
#define MMO_HOLD_MAX_US 500000
#define MMO_HOLD_FRAMES_MAX 65536

uint64_t replicationMMNextLocalClock(void);
int replicationMMOpIsFresh(int dbid, robj *keyobj, sds elem, uint64_t ts, const char *tie_break);
int replicationMMOpFreshFloor(int dbid, robj *keyobj, uint64_t *ts, const char **tie_break, mvccTieBuf *buf);
int replicationMMTtlWriteAfter(int dbid, robj *keyobj, uint64_t ts, const char *tie_break, uint64_t *wts, sds *wtb, long long *expire);
int replicationMMTtlWritesAfter(int dbid, robj *keyobj, uint64_t ts, const char *tie_break, mmTtlWrite **out);
int replicationMMTtlWriteBefore(int dbid, robj *keyobj, uint64_t ts, const char *tie_break, uint64_t *wts, sds *wtb, long long *expire);
void replicationMMTtlWritesFree(mmTtlWrite *w, int n);
void replicationMMTtlWriteSetBefore(int dbid, robj *keyobj, uint64_t ts, const char *tie_break, long long before);
int replicationMMWriteElems(struct serverCommand *cmd, robj **argv, int argc, sds **elems);
int replicationMMElemsAfter(int dbid, robj *key, uint64_t ts, const char *tie_break, long long when, sds **names);
int replicationMMPeerElemsAfter(int dbid, robj *key, uint64_t ts, const char *tie_break, sds **names);
int replicationMMFieldTtlRegs(int dbid, robj *key, uint64_t ts, const char *tie_break, sds *elems, int nelems, mmFieldTtlReg **out);
void replicationMMFieldTtlCross(int dbid, robj *key, sds name);
robj **replicationMMFullKeyArgv(int dbid, robj *key, int *argcp);
void replicationMMFold(int dbid, robj *key, uint64_t ts);
int replicationMMKeyIsPartial(int dbid, robj *key);
int replicationMMOpGone(sds mk, sds name, uint64_t ts, const char *tie_break, int merged);
void replicationMMOpMark(sds mk, uint64_t ts);
int replicationMMOpMarkStays(uint64_t ts);
uint64_t replicationMMKeyPartial(const char *mk, size_t len);
void replicationMMOpMarkGone(uint64_t ts);
int replicationMMAwayWaits(void);
int mmAwayGcHolds(sds mk);
void replicationMMAwayWritten(sds mk);
void replicationMMOpsFeedMark(const char *mvcc_key, size_t len, uint64_t ts);
void replicationMMMarkMerged(sds mk);
void replicationMMAwayOpNote(sds mk, sds name, uint64_t ts, const char *tie_break);
int replicationMMAwayOpKept(sds mk, sds name);
int replicationMMOpNeverHad(sds mk, int in, uint64_t ts, const char *tie_break);
int replicationMMOpHad(sds mk, int in, uint64_t ts, const char *tie_break);
uint64_t replicationMMMergeOpsFloor(sds mk);
uint64_t replicationMMFoldClock(int dbid, robj *keyobj);
int replicationMMOpInOrder(int dbid, robj *keyobj, sds mk, int in, uint64_t ts);
robj *replicationMMLookupReplayKey(int dbid, robj *key);
void replicationMMFoldValue(int dbid, robj *key, uint64_t ts, robj *o, long long expire);
int replicationMMApplyPendingWrite(robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break);
void replicationMMOpsMakesKey(int dbid, robj *key, uint64_t ts, const char *tie_break);
int hllMergeObject(serverDb *db, robj *key, robj *hll);
int hllApplyObject(robj *o, robj **ele, int n, robj *hll);
sds hllCanonical(robj *o);

typedef struct mmoUndoExt {
    uint64_t old_len;
    uint64_t off;
    uint64_t span;
    sds dump;
    long long expire;
} mmoUndoExt;

/* An entry of the log of a key. The key is in the log (mmoKey), the tie-break is shared (mmoTbGet()), the command is
 * an index of mmo_cmd_names and the arguments after the key are packed (mmoPackArgs()). A counter write keeps only
 * its delta. The range of a partial write of a string and the dump of an expired key are in x, which is allocated only
 * when necessary. charge: an estimate of its bytes when it came into the log (mmoEntryBytes()). */
typedef struct mmoEntry {
    uint64_t ts;
    sds tb;
    sds elem;
    sds args;
    sds bytes;
    mmoUndoExt *x;
    long long delta;
    uint8_t kind;
    uint8_t flags;
    uint8_t additive : 1;
    uint8_t late : 2;   /* In a merge: MMO_LATE_* (mmOpsMergeLate()). */
    uint8_t shared : 1; /* In a merge: the logs of both nodes have the entry (mmOpsMergeElemWritesNew()). */
    uint8_t cmd;
    uint32_t charge : 31;
    uint32_t peer_had : 1; /* mmOpsMergePeerHad() */
} mmoEntry;

/* An entry of a hash field or a sorted set member: also in the circular list of the entries of its element, in the
 * order of the log (mmoElemLink()). The table of the key (mmoKey.elems) holds the newest entry of each element. */
typedef struct mmoElemEntry {
    mmoEntry en;
    mmoEntry *prev, *next;
} mmoElemEntry;

#define MMO_LINK(e) ((mmoElemEntry *)(e))

enum {
    MMO_CMD_APPEND,
    MMO_CMD_SETRANGE,
    MMO_CMD_SETBIT,
    MMO_CMD_BITFIELD,
    MMO_CMD_PFADD,
    MMO_CMD_INCR,
    MMO_CMD_DECR,
    MMO_CMD_INCRBY,
    MMO_CMD_DECRBY,
    MMO_CMD_INCRBYFLOAT,
    MMO_CMD_HINCRBY,
    MMO_CMD_HINCRBYFLOAT,
    MMO_CMD_ZINCRBY,
    MMO_CMD_ZADD,
    MMO_CMD_INCREX,
    MMO_CMD_HLLMERGE,
    MMO_CMD_COUNT
};

/* The command of a pending entry that is a replayed write of the full key (mmOpsQueueWrite()): args has the full
 * argv of the write. */
#define MMO_CMD_FULLWRITE 0xff

static const char *mmo_cmd_names[MMO_CMD_COUNT] = {"APPEND", "SETRANGE", "SETBIT", "BITFIELD", "PFADD", "INCR", "DECR", "INCRBY",
                                                   "DECRBY", "INCRBYFLOAT", "HINCRBY", "HINCRBYFLOAT", "ZINCRBY", "ZADD", "INCREX", "HLLMERGE"};
static robj *mmo_cmd_objs[MMO_CMD_COUNT];

/* cap: the entries that the allocation holds, at most MMO_BLOCK (mmoBlockNew()). */
typedef struct mmoBlock {
    uint32_t n;
    uint32_t cap;
    mmoEntry *e[];
} mmoBlock;

typedef struct mmoKey {
    int dbid;
    robj *key;
    mmoBlock **b;
    size_t *start;
    size_t nb, capb;
    size_t n;
    uint64_t bar_ts[6];
    sds bar_tb[6];
    uint64_t abs_sum;
    uint8_t bar_stale;
    uint8_t merge_peer;
    uint8_t peer_lacked; /* In a merge: this node never had an entry of the peer log below the merge floor. */
    uint8_t peer_unsure; /* In a merge: it is not proved that this node had each such entry. */
    uint64_t local_base;
    uint8_t base_from; /* In a merge: local_base comes from mmOpsMergeBaseFrom(). */
    uint8_t has_before; /* In a merge: before is mmoStateHash() before the merge. */
    uint64_t before;
    hashtable *elems;
    mmoEntry **pend;
    size_t npend, cappend;
    size_t pcost;
    size_t bytes;  /* The sum of the charge of the entries. */
    int keep_none; /* The next GC keeps no entry below its forced cutoff (mmOpsHoldsElems()). */
    size_t bcost, bframes;
    uint64_t hold_start, hold_last;
    unsigned long long pseq;
    unsigned long long seen;
    int long_log;
    long long log_hold;   /* The log stays until this time (seconds), see mmOpsHoldLog(). */
    int busy;             /* mmoKeyFlush() applies a write of the full key: the log stays in the dict also when it is empty. */
    uint64_t ttl_undo_ts; /* The oldest entry whose undo set the key TTL, in the last undo (mmoUndo(), mmoSeqBegin()). */
    sds ttl_undo_tb;
} mmoKey;

typedef struct mmoSavedKey {
    mmoKey *k;
    sds mk;
    int key_level;
    sds *elems;
    int nelems;
    int elem_kind;
    mmoEntry **e;
    size_t n;
    int retype;
    robj *now;
} mmoSavedKey;

typedef struct mmoSaved {
    uint64_t ts;
    sds tb;
    mmoSavedKey *keys;
    int nkeys;
    int all_db;
    int held;
    int lazy;
    struct mmoSaved *prev;
} mmoSaved;

typedef struct mmoUndone {
    sds mk;
    uint64_t ts;
    struct mmoUndone *prev;
} mmoUndone;

static void mmoUndoHoldBegin(mmoUndone *u, int dbid, robj *key, uint64_t ts);
static void mmoUndoHoldEnd(mmoUndone *u);

static struct {
    dict *keys;
    dict *merge;
    dict *merge_marks;
    char (*mark_origins)[CONFIG_RUN_ID_SIZE + 1]; /* The origins of the GC marks (MMO_MARK_PACKED): index 1 is the first. */
    int mark_norigins;
    uint64_t mark_used; /* The indexes of mark_origins that the current scan of the marks found, or that a mark got since. */
    dict *tbs;
    int applying;
    mmoSaved *wrap;
    mmoUndone *undo_held;
    unsigned long long entries;
    unsigned long long rewinds;
    unsigned long long key_rewinds;
    unsigned long long undone;
    unsigned long long lost;
    unsigned long long in_doubt;
    time_t in_doubt_log;
    unsigned long long gc_removed;
    unsigned long long commuted;
    unsigned long long scanned;
    unsigned long long folds;
    unsigned long long folded;
    unsigned long long summed;
    sds *fold_keys;
    size_t fold_n, fold_pos;
    list *long_logs;
    unsigned long long key_folds;
    unsigned long long key_folds_direct;
    unsigned long long peer_folds_direct;
    robj *fold_payload;
    unsigned long long folds_below_floor;
    unsigned long late_both;
    unsigned long unknown_keys;
    unsigned long long late_applied;
    unsigned long long late_lost;
    unsigned long long late_unknown;
    unsigned long long emits_skipped;
    unsigned long long rewinds_direct;
    unsigned long long batch_rewinds_direct;
    unsigned long long rewind_records;
    unsigned long long rewind_replays;
    unsigned long long rewind_replay_errors;
    int rewind_direct;
    int debug_hold;
    unsigned long long slot_dropped_frames;
    mmoEntry **free_q;
    size_t free_n, free_cap;
    unsigned long gc_cursor;
    int gc_cycle_removed;
    list *gc_resume;
    uint64_t gc_requested;
    uint64_t forced;
    size_t kept_bytes, kept_scan_bytes;
    unsigned long kept_keys, kept_scan_keys;
    size_t held_bytes, held_scan_bytes;
    unsigned long long kept_dropped;
    time_t kept_log;
    list *kept_drops;
    uint64_t gc_floor;
    uint64_t merge_floor;
    dict *marks;
    unsigned long marks_cursor;
    int batch;
    list *pending;
    dict *off; /* The logs of the keys that changed while multi-master was off (mmoOffKey). */
    int off_ready;
    int emit_local;
    unsigned long off_cursor;
    sds peek_mk;
    struct mmoBefore *peek;
    size_t batch_cost;
    size_t batch_frames;
    unsigned long long queued;
    unsigned long long batch_start_queued;
    unsigned long long batches;
    unsigned long long batched;
    unsigned long long pseq;
    unsigned long long ack_need;
    unsigned long held_keys;
    unsigned long long holds;
    unsigned long long hold_seen;
    int hold_release;
    long long hold_timer;
    list *drain_ids;
    unsigned long long drain_waits;
    unsigned long long seen_epoch;
    int wait_timers;
    int wait_ask;
    unsigned long wait_threads;
    unsigned long keyspace_modules;
    unsigned long long module_waits;
    unsigned long long module_reads;
    unsigned long long noanykey_breaks;
    unsigned long long cmd_gen;
    unsigned long long lazy_frees;
    unsigned long long old_checks;
    list *lazy_logs;
    unsigned long long tb_gen;
} mmo = {.hold_timer = -1, .rewind_direct = 1};

static void mmoMarkRaise(const char *mk, size_t len, const char *tie_break, uint64_t ts);
static void mmoMarkRaiseIn(dict **marks, const char *mk, size_t len, const char *tie_break, uint64_t ts);
static void mmoMarkRaiseGone(mmoKey *k, sds mk, size_t n);
static void mmoMarkRaiseEntries(mmoKey *k, sds mk, size_t n);
static uint64_t mmoMarkTs(dictEntry *de);
static void mmoMergeMarksEnd(uint64_t floor);
static int mmoMarkRead(uint64_t v, int *idx, uint64_t *ts);
static int mmoOffWaits(void);
static void mmoOffApplyKey(int dbid, robj *key);
static void mmoOffSlice(uint64_t deadline_us, int min_keys);
static void mmoOffClear(void);
static void mmoMarkGc(long long deadline, int dbid, const unsigned char *slots);
static void mmoMarkDropVictims(list *victims);
static void mmoLazyLogsCollect(void);

/* ---------------------------------------------------------------------------------------------------------------- */

static void mmoTbEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    zfree(de);
}

static dictType mmoTbDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmoTbEntryFree,
};

/* A GC mark (mmo.marks, mmo.merge_marks) tells for each origin the clock of the newest partial write that left the log of the
 * key. Its value in the table is:
 * - a clock without the two high bits: no origin is known (a floor, an RDB or AOF of an older version)
 * - MMO_MARK_PACKED: one origin, as its index in mmo.mark_origins (6 bits, not 0) and its clock (56 bits)
 * - MMO_MARK_PACKED and MMO_MARK_LIST: the address of an mmoMarkList. The index 0 is the writes without a known origin.
 * A clock that has no room gives a mark without an origin, and an origin that has no room the index 0. */
#define MMO_MARK_PACKED (1ULL << 63)
#define MMO_MARK_LIST (1ULL << 62)
#define MMO_MARK_TS_BITS 56
#define MMO_MARK_ORIGINS 63

typedef struct mmoMarkList {
    uint64_t n;
    uint64_t o[];
} mmoMarkList;

static _Atomic long long mmo_mark_bytes; /* The bytes of the lists of the marks: the lazy free thread can free a table. */

static mmoMarkList *mmoMarkListOf(uint64_t v) {
    return (v & MMO_MARK_PACKED) && (v & MMO_MARK_LIST) ? (mmoMarkList *)(uintptr_t)(v & ~(MMO_MARK_PACKED | MMO_MARK_LIST)) : NULL;
}

static void mmoMarkListFree(uint64_t v) {
    mmoMarkList *l = mmoMarkListOf(v);
    if (l == NULL) return;
    atomic_fetch_sub_explicit(&mmo_mark_bytes, (long long)zmalloc_size(l), memory_order_relaxed);
    zfree(l);
}

static void mmoMarkEntryFree(void *entry) {
    mmoMarkListFree(dictGetUnsignedIntegerVal((dictEntry *)entry));
    mmoTbEntryFree(entry);
}

static dictType mmoMarkDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmoMarkEntryFree,
};

/* The shared copy of a tie-break, with one more reference. All entries of an origin use one copy. */
static sds mmoTbGet(const char *tb, size_t len) {
    if (mmo.tbs == NULL) mmo.tbs = dictCreate(&mmoTbDictType);
    sds key = sdsnewlen(tb, len);
    dictEntry *de = dictFind(mmo.tbs, key);
    if (de) {
        sdsfree(key);
    } else {
        dictAdd(mmo.tbs, key, NULL);
        de = dictFind(mmo.tbs, key);
    }
    dictIncrUnsignedIntegerVal(de, 1);
    return dictGetKey(de);
}

/* Release n references to the shared tie-break tb. */
static void mmoTbReleaseN(sds tb, uint64_t n) {
    if (tb == NULL || mmo.tbs == NULL) return;
    dictEntry *de = dictFind(mmo.tbs, tb);
    if (de && dictIncrUnsignedIntegerVal(de, (uint64_t)0 - n) == 0) dictDelete(mmo.tbs, tb);
}

static void mmoTbRelease(sds tb) {
    mmoTbReleaseN(tb, 1);
}

static mmoUndoExt *mmoExt(mmoEntry *en) {
    if (en->x == NULL) {
        en->x = zcalloc(sizeof(mmoUndoExt));
        en->x->expire = -1;
    }
    return en->x;
}

static uint64_t mmoOldLen(const mmoEntry *en) {
    return en->x ? en->x->old_len : 0;
}

static uint64_t mmoOff(const mmoEntry *en) {
    return en->x ? en->x->off : 0;
}

static uint64_t mmoSpan(const mmoEntry *en) {
    return en->x ? en->x->span : 0;
}

static sds mmoDump(const mmoEntry *en) {
    return en->x ? en->x->dump : NULL;
}

static long long mmoExpire(const mmoEntry *en) {
    return en->x ? en->x->expire : -1;
}

/* Return 1 if the entry is a write of a hash field whose field TTL was over at the clock of the entry: the run removed
 * the field first (mmoFieldExpire()). The entry keeps the old value (bytes) and the field TTL (x->expire) as its undo
 * record. An entry that expired the key keeps the key TTL in x->expire, so it is not such an entry. */
static int mmoFieldExpired(const mmoEntry *en) {
    return en->kind == MMO_HASH && !(en->flags & MMO_EXPIRED) && mmoExpire(en) >= 0;
}

static void mmoEntryClearUndo(mmoEntry *en) {
    sdsfree(en->bytes);
    en->bytes = NULL;
    en->flags = 0;
    if (en->x) {
        sdsfree(en->x->dump);
        zfree(en->x);
        en->x = NULL;
    }
}

static void mmoEntryFree(mmoEntry *en) {
    if (en == NULL) return;
    mmoEntryClearUndo(en);
    mmoTbRelease(en->tb);
    sdsfree(en->elem);
    sdsfree(en->args);
    zfree(en);
}

/* Free an entry that is not in a log any more in a later event loop iteration (mmOpsLazyFreeStep()). The GC and a fold
 * remove the prefix of a log in one step, and the free of tens of thousands of entries with their undo records stopped
 * the event loop for tens of milliseconds. */
static void mmoEntryFreeLater(mmoEntry *en) {
    if (mmo.free_n == mmo.free_cap) {
        mmo.free_cap = mmo.free_cap ? mmo.free_cap * 2 : 1024;
        mmo.free_q = zrealloc(mmo.free_q, sizeof(mmoEntry *) * mmo.free_cap);
    }
    mmo.free_q[mmo.free_n++] = en;
}

/* Free the entries of mmoEntryFreeLater() for at most one millisecond, newest first. Called before each sleep of the
 * event loop: the free keeps up with the removals and each step is short. */
void mmOpsLazyFreeStep(void) {
    mmoLazyLogsCollect();
    if (mmo.free_n == 0) return;
    long long deadline = ustime() + 1000;
    for (size_t i = 1; mmo.free_n; i++) {
        mmoEntryFree(mmo.free_q[--mmo.free_n]);
        if ((i & 255) == 0 && ustime() >= deadline) break;
    }
    if (mmo.free_n == 0 && mmo.free_cap > 1024) {
        zfree(mmo.free_q);
        mmo.free_q = NULL;
        mmo.free_cap = 0;
    }
}

/* A new empty entry of the kind: an entry of an element has the links of its element list. */
static mmoEntry *mmoEntryAlloc(int kind) {
    mmoEntry *en = zcalloc(kind == MMO_STRING ? sizeof(mmoEntry) : sizeof(mmoElemEntry));
    en->kind = kind;
    return en;
}

static robj *mmoCmdObj(int cmd) {
    if (mmo_cmd_objs[cmd] == NULL) mmo_cmd_objs[cmd] = createStringObject(mmo_cmd_names[cmd], strlen(mmo_cmd_names[cmd]));
    incrRefCount(mmo_cmd_objs[cmd]);
    return mmo_cmd_objs[cmd];
}

/* The command of a partial write (the inner command: name, key, arguments), or -1. */
static int mmoCmdOf(robj **in, int inc) {
    if (!strcasecmp(objectGetVal(in[0]), "HLLMERGE")) return MMO_CMD_HLLMERGE;
    struct serverCommand *cmd = lookupCommandOriginalFirst(in, inc);
    if (cmd == NULL) return -1;
    void (*p)(client *) = cmd->proc;
    void (*procs[MMO_CMD_HLLMERGE])(client *) = {appendCommand, setrangeCommand, setbitCommand, bitfieldCommand,
                                                 pfaddCommand, incrCommand, decrCommand, incrbyCommand,
                                                 decrbyCommand, incrbyfloatCommand, hincrbyCommand, hincrbyfloatCommand,
                                                 zincrbyCommand, zaddCommand, increxCommand};
    for (int i = 0; i < MMO_CMD_HLLMERGE; i++)
        if (procs[i] == p) return i;
    return -1;
}

/* Pack arguments in one string: for each, its length (1 byte, or 255 and 8 bytes) and its bytes. */
static sds mmoPackArgs(robj **a, int n) {
    size_t total = 0;
    for (int i = 0; i < n; i++) {
        size_t len = sdslen(objectGetVal(a[i]));
        total += (len < 255 ? 1 : 9) + len;
    }
    sds s = sdsnewlen(SDS_NOINIT, total);
    char *p = s;
    for (int i = 0; i < n; i++) {
        sds v = objectGetVal(a[i]);
        size_t len = sdslen(v);
        if (len < 255) {
            *p++ = (char)len;
        } else {
            uint64_t l = len;
            *p++ = (char)255;
            memcpy(p, &l, sizeof(l));
            p += sizeof(l);
        }
        memcpy(p, v, len);
        p += len;
    }
    return s;
}

/* Unpack the packed arguments into out (NULL: only count them). Return the number of arguments. */
static int mmoUnpackArgs(sds args, robj **out) {
    const char *p = args, *end = args + sdslen(args);
    int n = 0;
    while (p < end) {
        uint64_t len = (unsigned char)*p++;
        if (len == 255) {
            memcpy(&len, p, sizeof(len));
            p += sizeof(len);
        }
        if (out) out[n] = createStringObject(p, len);
        n++;
        p += len;
    }
    return n;
}

/* The argv of the write of an entry on key: the command, the key and the arguments. Free it with mmoFreeArgv(). */
static robj **mmoEntryCmdArgv(robj *key, const mmoEntry *en, int *argcp) {
    int extra = en->args ? mmoUnpackArgs(en->args, NULL) : (en->kind == MMO_HASH ? 2 : 1);
    int argc = 2 + extra;
    robj **argv = zmalloc(sizeof(robj *) * argc);
    argv[0] = mmoCmdObj(en->cmd);
    argv[1] = key;
    incrRefCount(key);
    if (en->args) {
        mmoUnpackArgs(en->args, argv + 2);
    } else if (en->kind == MMO_HASH) {
        argv[2] = createStringObject(en->elem, sdslen(en->elem));
        argv[3] = createStringObjectFromLongLong(en->delta);
    } else {
        argv[2] = createStringObjectFromLongLong(en->delta);
    }
    *argcp = argc;
    return argv;
}

static void mmoFreeArgv(robj **argv, int argc) {
    for (int i = 0; i < argc; i++) decrRefCount(argv[i]);
    zfree(argv);
}

/* Remove all entries of a log; with free_entries the entries are freed too. */
static void mmoKeyEmpty(mmoKey *k, int free_entries) {
    for (size_t j = 0; j < k->nb; j++) {
        if (free_entries)
            for (size_t i = 0; i < k->b[j]->n; i++) mmoEntryFree(k->b[j]->e[i]);
        zfree(k->b[j]);
    }
    zfree(k->b);
    zfree(k->start);
    k->b = NULL;
    k->start = NULL;
    k->nb = k->capb = 0;
    mmo.entries -= k->n;
    k->n = 0;
    for (int i = 0; i < 6; i++) {
        sdsfree(k->bar_tb[i]);
        k->bar_tb[i] = NULL;
        k->bar_ts[i] = 0;
    }
    k->abs_sum = 0;
    k->bytes = 0;
    k->bar_stale = 0;
    sdsfree(k->ttl_undo_tb);
    k->ttl_undo_tb = NULL;
    if (k->elems) hashtableRelease(k->elems);
    k->elems = NULL;
}

/* Remove k from the keys with pending frames, before its pending entries go. The cost of the batch goes to zero when
 * only keys on hold remain (mmoHoldKeep()): their frames do not count in it. */
static void mmoPendUnlink(mmoKey *k) {
    listNode *ln = mmo.pending ? listSearchKey(mmo.pending, k) : NULL;
    if (ln) listDelNode(mmo.pending, ln);
    if (k->hold_start) {
        mmo.held_keys--;
        k->hold_start = k->hold_last = 0;
        if (mmo.held_keys == 0) {
            mmo.hold_seen = 0;
            mmo.hold_release = 0;
        }
    }
    k->bcost = k->bframes = 0;
    if ((mmo.pending == NULL || listLength(mmo.pending) == 0) && !mmoOffWaits()) server.mm_ops_pending = 0;
    if (mmo.pending == NULL || listLength(mmo.pending) <= mmo.held_keys) mmo.batch_cost = mmo.batch_frames = 0;
}

static void mmoKeyFree(mmoKey *k) {
    if (k->npend) {
        mmoPendUnlink(k);
        for (size_t i = 0; i < k->npend; i++) mmoEntryFree(k->pend[i]);
    }
    zfree(k->pend);
    mmoKeyEmpty(k, 1);
    decrRefCount(k->key);
    zfree(k);
}

static void mmoKeyEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    mmoKeyFree(dictGetVal(de));
    zfree(de);
}

static dictType mmoKeyDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmoKeyEntryFree,
};

/* Free an entry without a release of its shared tie-break (the table of the tie-breaks goes with it): only memory. */
static void mmoEntryMemFree(mmoEntry *en) {
    mmoEntryClearUndo(en);
    sdsfree(en->elem);
    sdsfree(en->args);
    zfree(en);
}

/* Free the log k and its entries without a change of the counters and the pending keys of the node: only memory, so
 * the lazy free thread can run it (mmOpsClear()). */
static void mmoKeyMemFree(mmoKey *k) {
    for (size_t i = 0; i < k->npend; i++) mmoEntryMemFree(k->pend[i]);
    zfree(k->pend);
    for (size_t j = 0; j < k->nb; j++) {
        for (size_t i = 0; i < k->b[j]->n; i++) mmoEntryMemFree(k->b[j]->e[i]);
        zfree(k->b[j]);
    }
    zfree(k->b);
    zfree(k->start);
    for (int i = 0; i < 6; i++) sdsfree(k->bar_tb[i]);
    sdsfree(k->ttl_undo_tb);
    if (k->elems) hashtableRelease(k->elems);
    if (k->key) decrRefCount(k->key);
    zfree(k);
}

static void mmoKeyMemEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    mmoKeyMemFree(dictGetVal(de));
    zfree(de);
}

static dictType mmoKeyMemDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmoKeyMemEntryFree,
};

/* References of entries to a shared tie-break. */
typedef struct mmoTbRef {
    sds tb;
    uint64_t cnt;
} mmoTbRef;

/* Logs of partial writes that left the node and that the lazy free thread frees (mmoLazyLogsSend()). The table of the
 * shared tie-breaks is not safe in that thread: the thread counts the references of the entries to each tie-break
 * (refs) and the main thread releases them when the job is done (mmoLazyLogsDone()). gen: the tie-break table of the
 * references (mmo.tb_gen); a new table makes the counts void. */
typedef struct mmoLazyLogs {
    mmoKey **k;
    size_t n, cap;
    mmoTbRef *refs;
    size_t nrefs, caprefs;
    unsigned long long gen;
    _Atomic int done;
} mmoLazyLogs;

static void mmoLazyLogsCount(mmoLazyLogs *job, sds tb) {
    if (tb == NULL) return;
    if (job->nrefs && job->refs[job->nrefs - 1].tb == tb) {
        job->refs[job->nrefs - 1].cnt++;
        return;
    }
    if (job->nrefs == job->caprefs) {
        job->caprefs = job->caprefs ? job->caprefs * 2 : 16;
        job->refs = zrealloc(job->refs, sizeof(mmoTbRef) * job->caprefs);
    }
    job->refs[job->nrefs].tb = tb;
    job->refs[job->nrefs++].cnt = 1;
}

static int mmoTbRefCmp(const void *a, const void *b) {
    uintptr_t x = (uintptr_t)((const mmoTbRef *)a)->tb, y = (uintptr_t)((const mmoTbRef *)b)->tb;
    return x < y ? -1 : x > y;
}

/* Free the logs of job and count the references of their entries to each tie-break (one count for each tie-break).
 * Only memory of the job: the lazy free thread can run it. */
static void mmoLazyLogsFree(void *ptr) {
    mmoLazyLogs *job = ptr;
    for (size_t j = 0; j < job->n; j++) {
        mmoKey *k = job->k[j];
        for (size_t i = 0; i < k->npend; i++) mmoLazyLogsCount(job, k->pend[i]->tb);
        for (size_t b = 0; b < k->nb; b++)
            for (size_t i = 0; i < k->b[b]->n; i++) mmoLazyLogsCount(job, k->b[b]->e[i]->tb);
        mmoKeyMemFree(k);
    }
    zfree(job->k);
    job->k = NULL;
    if (job->nrefs > 1) {
        qsort(job->refs, job->nrefs, sizeof(mmoTbRef), mmoTbRefCmp);
        size_t n = 1;
        for (size_t i = 1; i < job->nrefs; i++) {
            if (job->refs[i].tb == job->refs[n - 1].tb)
                job->refs[n - 1].cnt += job->refs[i].cnt;
            else
                job->refs[n++] = job->refs[i];
        }
        job->nrefs = n;
    }
    atomic_store_explicit(&job->done, 1, memory_order_release);
}

/* The effort to free the log k: its entries and pending frames. */
static size_t mmoKeyEffort(const mmoKey *k) {
    return 1 + k->n + k->npend;
}

/* A job of mmoLazyLogsFree() is done: release the tie-break references of its entries, then free the job. */
static void mmoLazyLogsDone(mmoLazyLogs *job) {
    if (job->gen == mmo.tb_gen)
        for (size_t i = 0; i < job->nrefs; i++) mmoTbReleaseN(job->refs[i].tb, job->refs[i].cnt);
    zfree(job->refs);
    zfree(job);
}

/* Take the log k out of the node for the lazy free of job: its pending frames, its entries in the count and its key
 * name, which other objects of the main thread can share. The caller removed k from mmo.keys. Return the effort of
 * the free (the count of entries). */
static size_t mmoLazyLogsAdd(mmoLazyLogs *job, mmoKey *k) {
    if (k->npend) mmoPendUnlink(k);
    mmo.entries -= k->n;
    if (k->key) decrRefCount(k->key);
    k->key = NULL;
    if (job->n == job->cap) {
        job->cap = job->cap ? job->cap * 2 : 16;
        job->k = zrealloc(job->k, sizeof(mmoKey *) * job->cap);
    }
    job->k[job->n++] = k;
    return mmoKeyEffort(k);
}

/* Free the logs of job (mmoLazyLogsAdd()) in the lazy free thread if the effort is large, else now. */
static void mmoLazyLogsSend(mmoLazyLogs *job, size_t effort) {
    if (job->n == 0) {
        zfree(job->k);
        zfree(job);
        return;
    }
    job->gen = mmo.tb_gen;
    if (freeMemAsync(mmoLazyLogsFree, job, effort)) {
        mmo.lazy_frees++;
        if (mmo.lazy_logs == NULL) mmo.lazy_logs = listCreate();
        listAddNodeTail(mmo.lazy_logs, job);
    } else {
        mmoLazyLogsDone(job);
    }
}

/* Release the tie-breaks of the jobs of mmoLazyLogsSend() that the lazy free thread finished. */
static void mmoLazyLogsCollect(void) {
    if (mmo.lazy_logs == NULL || listLength(mmo.lazy_logs) == 0) return;
    listIter li;
    listNode *ln;
    listRewind(mmo.lazy_logs, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmoLazyLogs *job = listNodeValue(ln);
        if (!atomic_load_explicit(&job->done, memory_order_acquire)) continue;
        mmoLazyLogsDone(job);
        listDelNode(mmo.lazy_logs, ln);
    }
}

static int mmoClockCmp(uint64_t ats, const char *atb, uint64_t bts, const char *btb) {
    if (ats != bts) return ats < bts ? -1 : 1;
    return strcmp(atb, btb);
}

static int mmoEntryCmp(const mmoEntry *a, const mmoEntry *b) {
    return mmoClockCmp(a->ts, a->tb, b->ts, b->tb);
}

static int mmoEntryPtrCmp(const void *a, const void *b) {
    return mmoEntryCmp(*(mmoEntry *const *)a, *(mmoEntry *const *)b);
}

static int mmoSdsCmp(const sds a, const sds b) {
    if (a == NULL || b == NULL) return (a != NULL) - (b != NULL);
    return sdscmp(a, b);
}

/* Order of two entries with the same clock by their write (not their undo record), so that all nodes keep the same one. */
static int mmoWriteCmp(const mmoEntry *a, const mmoEntry *b) {
    if (a->cmd != b->cmd) return a->cmd < b->cmd ? -1 : 1;
    if (a->kind != b->kind) return a->kind < b->kind ? -1 : 1;
    if (a->additive != b->additive) return a->additive < b->additive ? -1 : 1;
    if (a->delta != b->delta) return a->delta < b->delta ? -1 : 1;
    int c = mmoSdsCmp(a->elem, b->elem);
    return c ? c : mmoSdsCmp(a->args, b->args);
}

static int mmoSameTarget(const mmoEntry *a, int kind, const char *elem) {
    if (a->kind != kind) return 0;
    if (kind == MMO_STRING) return 1;
    return sdslen(a->elem) == sdslen((sds)elem) && memcmp(a->elem, elem, sdslen(a->elem)) == 0;
}

static sds mmoComposeKey(int dbid, const char *name, size_t len) {
    uint64_t dbid_be = htonu64((uint64_t)(uint32_t)dbid);
    sds mk = sdsnewlen(NULL, sizeof(dbid_be) + len);
    memcpy(mk, &dbid_be, sizeof(dbid_be));
    memcpy(mk + sizeof(dbid_be), name, len);
    return mk;
}

/* The composed key of a key object of any kind (a stack object, a shared object, an integer encoding). It does not take
 * a reference of key: the callers include merge steps with a key object on the stack. */
static sds mmoComposeKeyObj(int dbid, robj *key) {
    if (sdsEncodedObject(key)) return mmoComposeKey(dbid, objectGetVal(key), sdslen(objectGetVal(key)));
    char buf[LONG_STR_SIZE];
    int len = ll2string(buf, sizeof(buf), (long long)(long)objectGetVal(key));
    return mmoComposeKey(dbid, buf, (size_t)len);
}

static int mmoComposedDb(const char *mk, size_t len) {
    uint64_t dbid_be;
    if (len < sizeof(dbid_be)) return -1;
    memcpy(&dbid_be, mk, sizeof(dbid_be));
    uint64_t d = ntohu64(dbid_be);
    return d < (uint64_t)server.dbnum ? (int)d : -1;
}

static mmoKey *mmoKeyNew(int dbid, const char *name, size_t len) {
    mmoKey *k = zcalloc(sizeof(*k));
    k->dbid = dbid;
    k->key = createStringObject(name, len);
    return k;
}

static sds mmo_merge_key = NULL; /* The merge undoes or applies the log of this key: mmoMergeNoteLog() decides about it. */

/* Return 1 if the current change of the value of the key is the undo or the new run of its kept entries in a merge. */
int mmOpsMergeRuns(int dbid, const char *name, size_t len) {
    return mmo_merge_key && sdslen(mmo_merge_key) == len + sizeof(uint64_t) && mmoComposedDb(mmo_merge_key, sdslen(mmo_merge_key)) == dbid &&
           memcmp(mmo_merge_key + sizeof(uint64_t), name, len) == 0;
}

/* mmSnapBefore() for the log of the composed key mk. A merge notes the key too, for the plain replicas, but not for the
 * undo and the new run of the kept entries (mmo_merge_key): a log that is the same after them is no change. */
static void mmoSnapLogBefore(const_sds mk) {
    if (mm_merged_notes && !(mmo_merge_key && sdscmp(mmo_merge_key, mk) == 0)) replicationMMMergedNote(mk, sdslen(mk));
    mmSnapBefore(MM_SNAP_OPS, mk);
}

/* Call this before each change of the log k: a forkless save needs its state of the start (mmSnapBefore()). */
static void mmoSnapBefore(const mmoKey *k) {
    if (!mm_snap_active || k->key == NULL) return;
    sds mk = mmoComposeKeyObj(k->dbid, k->key);
    mmoSnapLogBefore(mk);
    sdsfree(mk);
}

/* The log of a key. With create, a missing log is made. */
static mmoKey *mmoKeyGet(int dbid, robj *key, int create) {
    sds mk = mmoComposeKeyObj(dbid, key);
    mmSnapBeforeAccess(MM_SNAP_OPS, mk);
    dictEntry *de = mmo.keys ? dictFind(mmo.keys, mk) : NULL;
    if (de || !create) {
        sdsfree(mk);
        return de ? dictGetVal(de) : NULL;
    }
    if (mmo.keys == NULL) mmo.keys = dictCreate(&mmoKeyDictType);
    server.mm_ops_tracking = 1;
    mmoKey *k = mmoKeyNew(dbid, mk + sizeof(uint64_t), sdslen(mk) - sizeof(uint64_t));
    dictAdd(mmo.keys, mk, k);
    return k;
}

/* Remove the log of a key. With lazy (the lazyfree rule of the removal of the key) a large log goes to the lazy free
 * thread, as a large value of a deleted key. */
static void mmoKeyDrop(int dbid, robj *key, int lazy) {
    if (mmo.keys == NULL) return;
    sds mk = mmoComposeKeyObj(dbid, key);
    mmoSnapLogBefore(mk);
    dictEntry *de = dictFind(mmo.keys, mk);
    mmoKey *k = de ? dictGetVal(de) : NULL;
    if (k && k->busy) {
        mmoKeyEmpty(k, 1);
    } else if (k && lazy && lazyfreeEffortIsLarge(mmoKeyEffort(k))) {
        de = dictUnlink(mmo.keys, mk);
        sdsfree(dictGetKey(de));
        zfree(de);
        mmoLazyLogs *job = zcalloc(sizeof(*job));
        size_t effort = mmoLazyLogsAdd(job, k);
        mmoLazyLogsSend(job, effort);
    } else if (k) {
        dictDelete(mmo.keys, mk);
    }
    sdsfree(mk);
}

/* Remove all entries of the log k and keep its pending frames. With lazy, as mmoKeyDrop(): the entries of a large log
 * go to the lazy free thread in a log without a key. */
static void mmoKeyEmptyLazy(mmoKey *k, int lazy) {
    mmoSnapBefore(k);
    if (!lazy || !lazyfreeEffortIsLarge(1 + k->n)) {
        mmoKeyEmpty(k, 1);
        return;
    }
    mmoKey *old = zcalloc(sizeof(*old));
    old->b = k->b;
    old->nb = k->nb;
    old->capb = k->capb;
    old->start = k->start;
    old->elems = k->elems;
    k->b = NULL;
    k->start = NULL;
    k->elems = NULL;
    k->nb = k->capb = 0;
    mmoKeyEmpty(k, 0);
    mmoLazyLogs *job = zcalloc(sizeof(*job));
    size_t effort = mmoLazyLogsAdd(job, old);
    for (size_t j = 0; j < old->nb; j++) effort += old->b[j]->n;
    mmoLazyLogsSend(job, effort);
}

static void mmoKeyDropIfEmpty(mmoKey *k) {
    if (k->n == 0 && k->npend == 0 && !k->busy) mmoKeyDrop(k->dbid, k->key, 0);
}

static int mmoIsFullWrite(const mmoEntry *en) {
    return en->cmd == MMO_CMD_FULLWRITE;
}

static int mmoPlain(const mmoEntry *en) {
    return en->additive && (en->flags & MMO_PLAIN_MASK) == MMO_PLAIN;
}

static int mmoIsHll(const mmoEntry *en) {
    return en->kind == MMO_STRING && (en->cmd == MMO_CMD_PFADD || en->cmd == MMO_CMD_HLLMERGE);
}

/* Return 1 if en is an entry of a run of HyperLogLog writes: a HyperLogLog write on a string that existed, which did
 * not expire the key, with the full value before it (the first entry of the run) or after another such entry. */
static int mmoPlainHll(const mmoEntry *en) {
    if (!mmoIsHll(en) || !(en->flags & MMO_EXISTED) || (en->flags & (MMO_CREATED | MMO_EXPIRED | MMO_DELTA))) return 0;
    return (en->flags & MMO_HLLRUN) ? en->bytes == NULL : ((en->flags & MMO_FULL) && en->bytes);
}

static uint64_t mmoAbs(long long v) {
    return v < 0 ? (uint64_t)0 - (uint64_t)v : (uint64_t)v;
}

static uint64_t mmoSatAdd(uint64_t a, uint64_t b) {
    return a > UINT64_MAX - b ? UINT64_MAX : a + b;
}

/* The log of a key is a sorted array in blocks of MMO_BLOCK entries (a full block is 4096 bytes): start[j] is the index of the first entry of
 * block j. An insert or a remove moves at most one block, also in a long log of a node that has a large lag.
 * An insert at the end of a full block starts a new block, so a log that only grows at its end has full blocks. */
static void mmoLocate(mmoKey *k, size_t i, size_t *j, size_t *off) {
    size_t lo = 0, hi = k->nb;
    while (hi - lo > 1) {
        size_t mid = lo + (hi - lo) / 2;
        if (k->start[mid] <= i)
            lo = mid;
        else
            hi = mid;
    }
    *j = lo;
    *off = i - k->start[lo];
}

static mmoEntry *mmoAt(mmoKey *k, size_t i) {
    size_t j, off;
    mmoLocate(k, i, &j, &off);
    return k->b[j]->e[off];
}

/* An array of all entries of the log, in clock order. Free it with zfree(). */
static mmoEntry **mmoKeyArray(mmoKey *k) {
    mmoEntry **e = zmalloc(sizeof(mmoEntry *) * (k->n ? k->n : 1));
    size_t n = 0;
    for (size_t j = 0; j < k->nb; j++)
        for (size_t i = 0; i < k->b[j]->n; i++) e[n++] = k->b[j]->e[i];
    return e;
}

static void mmoShiftStarts(mmoKey *k, size_t from, long d) {
    for (size_t t = from; t < k->nb; t++) k->start[t] += d;
}

static size_t mmoBlockSize(size_t cap) {
    return sizeof(mmoBlock) + sizeof(mmoEntry *) * cap;
}

static mmoBlock *mmoBlockNew(size_t cap) {
    mmoBlock *b = zmalloc(mmoBlockSize(cap));
    b->n = 0;
    b->cap = (uint32_t)cap;
    return b;
}

/* The first block of a log starts small and grows: most keys have a few partial writes. */
#define MMO_BLOCK_FIRST 3

static void mmoAddBlock(mmoKey *k, size_t at, mmoBlock *nbk, size_t start) {
    if (k->nb == k->capb) {
        k->capb = k->capb ? k->capb * 2 : 4;
        k->b = zrealloc(k->b, sizeof(mmoBlock *) * k->capb);
        k->start = zrealloc(k->start, sizeof(size_t) * k->capb);
    }
    memmove(k->b + at + 1, k->b + at, sizeof(mmoBlock *) * (k->nb - at));
    memmove(k->start + at + 1, k->start + at, sizeof(size_t) * (k->nb - at));
    k->b[at] = nbk;
    k->start[at] = start;
    k->nb++;
}

static void mmoDelBlock(mmoKey *k, size_t at) {
    zfree(k->b[at]);
    memmove(k->b + at, k->b + at + 1, sizeof(mmoBlock *) * (k->nb - at - 1));
    memmove(k->start + at, k->start + at + 1, sizeof(size_t) * (k->nb - at - 1));
    k->nb--;
}

#define MMO_BAR 1
#define MMO_HBAR 2
#define MMO_KBAR 4
#define MMO_RBAR 8
#define MMO_ABAR 16
#define MMO_SBAR 32

/* Return 1 if the entry changes more than its own target in a rewind: it failed (a run again can give another
 * result), made the key or expired it. Such an entry in the tail makes a rewind undo all targets (mmoTailIsLocal()). */
static int mmoKeyLevelEntry(const mmoEntry *en) {
    return !(en->flags & MMO_CHANGED) || (en->flags & (MMO_CREATED | MMO_EXPIRED));
}

/* Return 1 if the entry is a range write of a string: SETRANGE, SETBIT or BITFIELD with a valid range, on a string
 * that existed, which did not expire the key. Such a write reads and writes only the bytes of its range, and makes the
 * string at least as long as the end of its range (if the range is not empty). So two range writes on other bytes
 * commute, and the length after them is the maximum of the lengths (mmoRangeApply()). */
static int mmoRangeEntry(const mmoEntry *en) {
    if (en->kind != MMO_STRING || (en->cmd != MMO_CMD_SETRANGE && en->cmd != MMO_CMD_SETBIT && en->cmd != MMO_CMD_BITFIELD)) return 0;
    return en->x != NULL && (en->flags & MMO_EXISTED) && !(en->flags & (MMO_FULL | MMO_CREATED | MMO_EXPIRED));
}

/* Return 1 if the entry is an APPEND to a string that existed, which did not expire the key. Such a write writes its
 * bytes at the length before it, so a late APPEND before a tail of such entries goes in at the old length of the first
 * entry of the tail (mmoAppendApply()). */
static int mmoAppendEntry(const mmoEntry *en) {
    if (en->kind != MMO_STRING || en->cmd != MMO_CMD_APPEND) return 0;
    return en->x != NULL && (en->flags & MMO_EXISTED) && !(en->flags & (MMO_FULL | MMO_CREATED | MMO_EXPIRED));
}

static int mmoBarIdx(int which) {
    return which == MMO_BAR ? 0 : (which == MMO_HBAR ? 1 : (which == MMO_KBAR ? 2 : (which == MMO_RBAR ? 3 : (which == MMO_ABAR ? 4 : 5))));
}

/* The six barriers of a key: the newest entry that is not a plain counter write (MMO_BAR, the barrier of
 * mmoCommutes()), the newest entry that is not an entry of a run of HyperLogLog writes (MMO_HBAR, the barrier of
 * mmoHllCommutes()), the newest entry that mmoKeyLevelEntry() accepts (MMO_KBAR, the barrier of mmoTailIsLocal()),
 * the newest entry that is not a range write (MMO_RBAR), the newest entry that is not an APPEND to a string that
 * existed (MMO_ABAR) and the newest entry that is neither (MMO_SBAR): the barriers of mmoRangeCommutes() and
 * mmoAppendCommutes().
 * The removal of a barrier entry only marks the barrier as stale (k->bar_stale): a stale barrier is newer than the
 * real one, and mmoBarrier() finds it again when it is read. So a removal of many entries is O(1) for each entry. */
static void mmoBarrierSet(mmoKey *k, int which, const mmoEntry *en) {
    int i = mmoBarIdx(which);
    sdsfree(k->bar_tb[i]);
    k->bar_tb[i] = en ? sdsdup(en->tb) : NULL;
    k->bar_ts[i] = en ? en->ts : 0;
}

static int mmoIsBarrierEntry(int which, const mmoEntry *en) {
    if (which == MMO_BAR) return !mmoPlain(en);
    if (which == MMO_HBAR) return !mmoPlainHll(en);
    if (which == MMO_KBAR) return mmoKeyLevelEntry(en);
    if (which == MMO_RBAR) return !mmoRangeEntry(en);
    if (which == MMO_ABAR) return !mmoAppendEntry(en);
    return !mmoRangeEntry(en) && !mmoAppendEntry(en);
}

/* Find the barrier "which" again if it is stale: walk from the newest entry to the first barrier entry. */
static void mmoBarrier(mmoKey *k, int which) {
    if (!(k->bar_stale & which)) return;
    k->bar_stale &= ~which;
    const mmoEntry *found = NULL;
    for (size_t j = k->nb; j > 0 && found == NULL; j--) {
        mmoBlock *b = k->b[j - 1];
        for (size_t i = b->n; i > 0 && found == NULL; i--)
            if (mmoIsBarrierEntry(which, b->e[i - 1])) found = b->e[i - 1];
    }
    mmoBarrierSet(k, which, found);
}

/* Return 1 if no entry that is newer than x is a barrier "which". */
static int mmoAfterBarrier(mmoKey *k, int which, const mmoEntry *x) {
    mmoBarrier(k, which);
    int i = mmoBarIdx(which);
    return k->bar_tb[i] == NULL || mmoClockCmp(k->bar_ts[i], k->bar_tb[i], x->ts, x->tb) <= 0;
}

/* An estimate of the bytes of an entry in a log. */
static uint32_t mmoEntryBytes(const mmoEntry *en) {
    size_t bytes = (en->kind == MMO_STRING ? sizeof(mmoEntry) : sizeof(mmoElemEntry)) + 2 * sizeof(void *);
    if (en->elem) bytes += sdsAllocSize(en->elem);
    if (en->args) bytes += sdsAllocSize(en->args);
    if (en->bytes) bytes += sdsAllocSize(en->bytes);
    if (en->x) bytes += sizeof(*en->x) + (en->x->dump ? sdsAllocSize(en->x->dump) : 0);
    return bytes < INT32_MAX ? (uint32_t)bytes : INT32_MAX;
}

/* A new barrier entry that is newer than the barrier (stale or not) is the barrier: a stale barrier is not older than
 * the real one. */
static void mmoAccountAdd(mmoKey *k, mmoEntry *en) {
    en->charge = mmoEntryBytes(en);
    k->bytes += en->charge;
    if (mmoPlain(en)) k->abs_sum = mmoSatAdd(k->abs_sum, mmoAbs(en->delta));
    for (int which = MMO_BAR; which <= MMO_SBAR; which <<= 1) {
        if (!mmoIsBarrierEntry(which, en)) continue;
        int i = mmoBarIdx(which);
        if (k->bar_tb[i] == NULL || mmoClockCmp(en->ts, en->tb, k->bar_ts[i], k->bar_tb[i]) > 0) {
            mmoBarrierSet(k, which, en);
            k->bar_stale &= ~which;
        }
    }
}

static void mmoAccountRemove(mmoKey *k, mmoEntry *en) {
    k->bytes -= en->charge;
    if (mmoPlain(en) && k->abs_sum != UINT64_MAX) k->abs_sum -= mmoAbs(en->delta);
    for (int which = MMO_BAR; which <= MMO_SBAR; which <<= 1) {
        int i = mmoBarIdx(which);
        if (mmoIsBarrierEntry(which, en) && k->bar_tb[i] && mmoClockCmp(en->ts, en->tb, k->bar_ts[i], k->bar_tb[i]) == 0)
            k->bar_stale |= which;
    }
}

static const void *mmoElemTableKey(const void *entry) {
    return ((const mmoEntry *)entry)->elem;
}

static hashtableType mmoElemTableType = {
    .entryGetKey = mmoElemTableKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
};

/* The newest entry of an element of k, or NULL. Its next entry is the oldest one (the list is circular). */
static mmoEntry *mmoElemNewest(mmoKey *k, sds elem) {
    void *found;
    if (k->elems == NULL || elem == NULL || !hashtableFind(k->elems, elem, &found)) return NULL;
    return found;
}

/* Add an entry of an element to the list of its element, after the entries that are not newer. All inserts into the
 * log are at the end of the entries with the same clock (mmoUpper()), so the list has the order of the log. */
static void mmoElemLink(mmoKey *k, mmoEntry *en) {
    if (en->kind == MMO_STRING || en->elem == NULL) return;
    mmoEntry *t = mmoElemNewest(k, en->elem);
    if (t == NULL) {
        if (k->elems == NULL) k->elems = hashtableCreate(&mmoElemTableType);
        MMO_LINK(en)->prev = MMO_LINK(en)->next = en;
        hashtableAdd(k->elems, en);
        return;
    }
    mmoEntry *head = MMO_LINK(t)->next, *p = t;
    while (p && mmoEntryCmp(p, en) > 0) p = p == head ? NULL : MMO_LINK(p)->prev;
    mmoEntry *after = p ? p : t;
    mmoEntry *nx = MMO_LINK(after)->next;
    MMO_LINK(en)->prev = after;
    MMO_LINK(en)->next = nx;
    MMO_LINK(after)->next = en;
    MMO_LINK(nx)->prev = en;
    if (p == t) *hashtableFindRef(k->elems, en->elem) = en;
}

static void mmoElemUnlink(mmoKey *k, mmoEntry *en) {
    if (en->kind == MMO_STRING || en->elem == NULL || k->elems == NULL) return;
    mmoEntry *p = MMO_LINK(en)->prev, *nx = MMO_LINK(en)->next;
    if (p == en) {
        hashtableDelete(k->elems, en->elem);
    } else {
        void **ref = hashtableFindRef(k->elems, en->elem);
        if (*ref == en) *ref = p;
        MMO_LINK(p)->next = nx;
        MMO_LINK(nx)->prev = p;
    }
    MMO_LINK(en)->prev = MMO_LINK(en)->next = NULL;
}

static void mmoInsertAt(mmoKey *k, size_t pos, mmoEntry *en) {
    mmoSnapBefore(k);
    if (k->nb == 0) mmoAddBlock(k, 0, mmoBlockNew(MMO_BLOCK_FIRST), 0);
    size_t j, off;
    if (pos == k->n) {
        j = k->nb - 1;
        off = k->b[j]->n;
    } else {
        mmoLocate(k, pos, &j, &off);
    }
    mmoBlock *b = k->b[j];
    if (b->n == MMO_BLOCK && off == MMO_BLOCK) {
        mmoAddBlock(k, j + 1, mmoBlockNew(MMO_BLOCK), k->start[j] + MMO_BLOCK);
        j++;
        off = 0;
        b = k->b[j];
    } else if (b->n == MMO_BLOCK) {
        mmoBlock *nbk = mmoBlockNew(MMO_BLOCK);
        size_t half = MMO_BLOCK / 2;
        memcpy(nbk->e, b->e + half, sizeof(mmoEntry *) * (MMO_BLOCK - half));
        nbk->n = MMO_BLOCK - half;
        b->n = half;
        mmoAddBlock(k, j + 1, nbk, k->start[j] + half);
        if (off > half) {
            j++;
            off -= half;
            b = nbk;
        }
    }
    if (b->n == b->cap) {
        size_t cap = (size_t)b->cap * 2 + 1;
        b = k->b[j] = zrealloc(b, mmoBlockSize(cap < MMO_BLOCK ? cap : MMO_BLOCK));
        b->cap = (uint32_t)(cap < MMO_BLOCK ? cap : MMO_BLOCK);
    }
    memmove(b->e + off + 1, b->e + off, sizeof(mmoEntry *) * (b->n - off));
    b->e[off] = en;
    b->n++;
    mmoShiftStarts(k, j + 1, 1);
    k->n++;
    mmo.entries++;
    mmoAccountAdd(k, en);
    mmoElemLink(k, en);
    if (server.mm_ops_key_max_entries > 0 && k->n > (size_t)server.mm_ops_key_max_entries && !k->long_log && en->kind == MMO_STRING && k->elems == NULL) {
        if (mmo.long_logs == NULL) {
            mmo.long_logs = listCreate();
            listSetFreeMethod(mmo.long_logs, sdsfreeVoid);
        }
        listAddNodeTail(mmo.long_logs, mmoComposeKeyObj(k->dbid, k->key));
        k->long_log = 1;
    }
}

/* The index of the first entry that is newer than the clock. */
static size_t mmoUpper(mmoKey *k, uint64_t ts, const char *tb) {
    if (k->n == 0) return 0;
    size_t lo = 0, hi = k->nb;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        mmoBlock *b = k->b[mid];
        if (mmoClockCmp(b->e[b->n - 1]->ts, b->e[b->n - 1]->tb, ts, tb) <= 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo == k->nb) return k->n;
    mmoBlock *b = k->b[lo];
    size_t l = 0, h = b->n;
    while (l < h) {
        size_t mid = l + (h - l) / 2;
        if (mmoClockCmp(b->e[mid]->ts, b->e[mid]->tb, ts, tb) <= 0)
            l = mid + 1;
        else
            h = mid;
    }
    return k->start[lo] + l;
}

static void mmoInsertSorted(mmoKey *k, mmoEntry *en) {
    mmoInsertAt(k, mmoUpper(k, en->ts, en->tb), en);
}

/* The value before the entry at index end of the log of k, when the entry before it is an entry of a run of
 * HyperLogLog writes: the full value of the first entry of the run, with the writes of the run before end applied to
 * it, in its canonical form if a write changed it. The writes commute, so their order does not change the registers.
 * Return NULL if the run has no first entry. */
static sds mmoHllBefore(mmoKey *k, size_t end) {
    size_t r = end;
    while (r > 0 && (mmoAt(k, r - 1)->flags & MMO_HLLRUN)) r--;
    if (r == 0 || !mmoPlainHll(mmoAt(k, r - 1))) return NULL;
    robj *v = createObject(OBJ_STRING, sdsdup(mmoAt(k, r - 1)->bytes));
    int changed = 0;
    for (size_t i = r - 1; i < end; i++) {
        mmoEntry *en = mmoAt(k, i);
        int argc;
        robj **argv = mmoEntryCmdArgv(k->key, en, &argc);
        if (en->cmd == MMO_CMD_HLLMERGE)
            changed |= hllApplyObject(v, NULL, 0, argc == 3 ? argv[2] : NULL) == 1;
        else
            changed |= hllApplyObject(v, argv + 2, argc - 2, NULL) == 1;
        mmoFreeArgv(argv, argc);
    }
    sds out = changed ? hllCanonical(v) : NULL;
    if (out == NULL) out = sdsdup(objectGetVal(v));
    decrRefCount(v);
    return out;
}

/* Before the GC removes the entries before pos: if the entry at pos is an entry of a run of HyperLogLog writes without
 * its own undo record, it becomes the first entry of its run and gets the full value before it. */
static void mmoHllDetach(mmoKey *k, size_t pos) {
    if (pos == 0 || pos >= k->n) return;
    mmoEntry *en = mmoAt(k, pos);
    if (!(en->flags & MMO_HLLRUN)) return;
    sds v = mmoHllBefore(k, pos);
    if (v == NULL) return;
    en->flags = (en->flags & ~MMO_HLLRUN) | MMO_FULL;
    en->bytes = v;
}

static void mmoRemoveAt(mmoKey *k, size_t pos) {
    mmoSnapBefore(k);
    size_t j, off;
    mmoLocate(k, pos, &j, &off);
    mmoBlock *b = k->b[j];
    mmoAccountRemove(k, b->e[off]);
    mmoElemUnlink(k, b->e[off]);
    memmove(b->e + off, b->e + off + 1, sizeof(mmoEntry *) * (b->n - off - 1));
    b->n--;
    mmoShiftStarts(k, j + 1, -1);
    if (b->n == 0) mmoDelBlock(k, j);
    k->n--;
    mmo.entries--;
}

static void mmoFreeAt(mmoKey *k, size_t pos) {
    mmoEntry *en = mmoAt(k, pos);
    mmoRemoveAt(k, pos);
    mmoEntryFree(en);
}

/* Free and remove the first cnt entries (the GC). */
static void mmoDropPrefix(mmoKey *k, size_t cnt) {
    mmoSnapBefore(k);
    mmoHllDetach(k, cnt);
    while (cnt && k->nb) {
        mmoBlock *b = k->b[0];
        size_t take = cnt < b->n ? cnt : b->n;
        for (size_t i = 0; i < take; i++) {
            mmoAccountRemove(k, b->e[i]);
            mmoElemUnlink(k, b->e[i]);
            mmoEntryFreeLater(b->e[i]);
        }
        memmove(b->e, b->e + take, sizeof(mmoEntry *) * (b->n - take));
        b->n -= take;
        k->n -= take;
        mmo.entries -= take;
        cnt -= take;
        if (b->n == 0) mmoDelBlock(k, 0);
    }
    size_t st = 0;
    for (size_t j = 0; j < k->nb; j++) {
        k->start[j] = st;
        st += k->b[j]->n;
    }
}

static int mmoFresh(mmoKey *k, mmoEntry *en) {
    return replicationMMOpIsFresh(k->dbid, k->key, en->kind == MMO_STRING ? NULL : en->elem, en->ts, en->tb);
}

/* The count of entries at the start of the log of k that are not newer than the clock that a fresh partial write of
 * the key must be newer than (replicationMMOpFreshFloor()): all of them are old, of any kind. A binary search on the
 * clock order of the log. A first entry without a clock is always fresh: then 0. */
static size_t mmoOldByFloor(mmoKey *k) {
    if (k->n == 0 || mmoAt(k, 0)->ts == 0) return 0;
    uint64_t fts;
    const char *ftb;
    mvccTieBuf ftb_buf;
    replicationMMOpFreshFloor(k->dbid, k->key, &fts, &ftb, &ftb_buf);
    mmo.old_checks++;
    size_t lo = 0, hi = k->n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        mmoEntry *en = mmoAt(k, mid);
        int newer = en->ts != fts ? en->ts > fts : (ftb == NULL || strcmp(en->tb, ftb) > 0);
        if (newer)
            hi = mid;
        else
            lo = mid + 1;
    }
    return lo;
}

/* Remove all entries of the log k in one step, with the same result as mmoDropPrefix(k, k->n): a barrier whose entry
 * goes becomes stale, the sum of the deltas goes to zero (not if it is saturated) and the element table stays, empty.
 * With *job (a removal with the lazyfree rule on) the entries and the element table go to that lazy free job, else each
 * entry goes to mmoEntryFreeLater(). *effort: the effort of the job. */
static void mmoDropAllOld(mmoKey *k, mmoLazyLogs **job, size_t *effort) {
    mmoSnapBefore(k);
    for (int which = MMO_BAR; which <= MMO_SBAR; which <<= 1) {
        int i = mmoBarIdx(which);
        if (k->bar_tb[i] == NULL || (k->bar_stale & which)) continue;
        for (size_t p = mmoUpper(k, k->bar_ts[i], k->bar_tb[i]); p > 0; p--) {
            mmoEntry *en = mmoAt(k, p - 1);
            if (mmoClockCmp(en->ts, en->tb, k->bar_ts[i], k->bar_tb[i]) != 0) break;
            if (mmoIsBarrierEntry(which, en)) {
                k->bar_stale |= which;
                break;
            }
        }
    }
    if (k->abs_sum != UINT64_MAX) k->abs_sum = 0;
    hashtable *elems = k->elems;
    k->elems = elems ? hashtableCreate(&mmoElemTableType) : NULL;
    if (job) {
        mmoKey *old = zcalloc(sizeof(*old));
        old->b = k->b;
        old->nb = k->nb;
        old->capb = k->capb;
        old->start = k->start;
        old->elems = elems;
        if (*job == NULL) *job = zcalloc(sizeof(**job));
        *effort += mmoLazyLogsAdd(*job, old) + k->n;
    } else {
        if (elems) hashtableRelease(elems);
        if (mmo.free_cap - mmo.free_n < k->n) {
            while (mmo.free_cap - mmo.free_n < k->n) mmo.free_cap = mmo.free_cap ? mmo.free_cap * 2 : 1024;
            mmo.free_q = zrealloc(mmo.free_q, sizeof(mmoEntry *) * mmo.free_cap);
        }
        for (size_t j = 0; j < k->nb; j++) {
            memcpy(mmo.free_q + mmo.free_n, k->b[j]->e, sizeof(mmoEntry *) * k->b[j]->n);
            mmo.free_n += k->b[j]->n;
            zfree(k->b[j]);
        }
        zfree(k->b);
        zfree(k->start);
    }
    k->b = NULL;
    k->start = NULL;
    k->nb = k->capb = 0;
    mmo.entries -= k->n;
    k->n = 0;
    k->bytes = 0;
}

/* Find the index of an entry in the log of k (*pos). Return 0 if the log does not have it. */
static int mmoFindPos(mmoKey *k, const mmoEntry *en, size_t *pos) {
    for (size_t i = mmoUpper(k, en->ts, en->tb); i > 0; i--) {
        mmoEntry *at = mmoAt(k, i - 1);
        if (at == en) {
            *pos = i - 1;
            return 1;
        }
        if (mmoEntryCmp(at, en) != 0) break;
    }
    return 0;
}

static size_t mmoPosOf(mmoKey *k, const mmoEntry *en) {
    size_t pos = 0;
    serverAssert(mmoFindPos(k, en, &pos));
    return pos;
}

/* A full write of the key or of a target makes the entries of its target that are older than it old (mmoFresh()).
 * Such entries are at the start of the log (a write of the key) or at the start of the list of an element (a write of
 * the element), so these removals stop at the first entry that is not old: the cost is the number of removed entries.
 * The freshness of a string entry depends only on its clock (the clocks of the key), so in a run of string entries at
 * the start of the log a binary search finds the end of the old entries, and the entries go to mmoEntryFreeLater().
 * First a binary search on the clock that a fresh entry must be newer than (mmoOldByFloor()) skips the old entries of
 * any kind at the start without a check of each element: a replayed flush makes all entries of its logs old. A log
 * that is all old goes in one step (mmoDropAllOld(), with job: the lazyfree rule of the write).
 * An old entry that is not at such a start stays until a rewind, a full sync or the GC removes it: no undo and no
 * run again uses it (mmoUndoTail(), mmoRedo()), as the old entries of a local full write of an element. */
static void mmoDropOldPrefix(mmoKey *k, mmoLazyLogs **job, size_t *effort) {
    size_t cnt = mmoOldByFloor(k);
    while (cnt < k->n) {
        size_t end = cnt;
        while (end < k->n && mmoAt(k, end)->kind == MMO_STRING) end++;
        if (end == cnt) {
            mmo.old_checks++;
            if (mmoFresh(k, mmoAt(k, cnt))) break;
            cnt++;
            continue;
        }
        size_t lo = cnt, hi = end;
        while (lo < hi) {
            size_t mid = lo + (hi - lo) / 2;
            mmo.old_checks++;
            if (mmoFresh(k, mmoAt(k, mid)))
                hi = mid;
            else
                lo = mid + 1;
        }
        cnt = lo;
        if (cnt < end) break;
    }
    if (cnt && cnt == k->n)
        mmoDropAllOld(k, job, effort);
    else if (cnt)
        mmoDropPrefix(k, cnt);
}

static void mmoDropOldElem(mmoKey *k, sds elem) {
    mmoEntry *t;
    while ((t = mmoElemNewest(k, elem)) != NULL && !mmoFresh(k, MMO_LINK(t)->next)) mmoFreeAt(k, mmoPosOf(k, MMO_LINK(t)->next));
}

/* The entries of an element that are newer than lim (NULL: all), newest first, in *out. Return their number. */
static size_t mmoElemAfter(mmoKey *k, sds elem, const mmoEntry *lim, mmoEntry ***out) {
    size_t cnt = 0, cap = 0;
    *out = NULL;
    mmoEntry *t = mmoElemNewest(k, elem), *en = t;
    while (en && (lim == NULL || mmoEntryCmp(en, lim) > 0)) {
        if (cnt == cap) {
            cap = cap ? cap * 2 : 8;
            *out = zrealloc(*out, sizeof(mmoEntry *) * cap);
        }
        (*out)[cnt++] = en;
        en = MMO_LINK(en)->prev == t ? NULL : MMO_LINK(en)->prev;
    }
    return cnt;
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* The target of a partial write (the inner command: name, key, arguments). Return its kind, or -1 if the command is
 * not a partial write. *elem gets the field or member of an element write. */
static int mmoInnerKind(robj **in, int inc, sds *elem) {
    *elem = NULL;
    if (inc < 2) return -1;
    for (int i = 0; i < inc; i++)
        if (!sdsEncodedObject(in[i])) return -1;
    if (!strcasecmp(objectGetVal(in[0]), "HLLMERGE")) return inc == 3 ? MMO_STRING : -1;
    struct serverCommand *cmd = lookupCommandOriginalFirst(in, inc);
    if (cmd == NULL || !commandCheckArity(cmd, inc, NULL)) return -1;
    void (*p)(client *) = cmd->proc;
    if (p == appendCommand || p == setrangeCommand || p == setbitCommand || p == bitfieldCommand || p == pfaddCommand ||
        p == incrCommand || p == decrCommand || p == incrbyCommand || p == decrbyCommand || p == incrbyfloatCommand ||
        p == increxCommand)
        return MMO_STRING;
    if (p == hincrbyCommand || p == hincrbyfloatCommand) {
        *elem = sdsdup(objectGetVal(in[2]));
        return MMO_HASH;
    }
    if (p == zincrbyCommand) {
        *elem = sdsdup(objectGetVal(in[3]));
        return MMO_ZSET;
    }
    if (p == zaddCommand) {
        int i = 2, partial = 0;
        for (; i < inc; i++) {
            sds opt = objectGetVal(in[i]);
            if (!strcasecmp(opt, "INCR") || !strcasecmp(opt, "GT") || !strcasecmp(opt, "LT"))
                partial = 1;
            else if (strcasecmp(opt, "NX") && strcasecmp(opt, "XX") && strcasecmp(opt, "CH"))
                break;
        }
        if (!partial || inc - i != 2) return -1;
        *elem = sdsdup(objectGetVal(in[inc - 1]));
        return MMO_ZSET;
    }
    return -1;
}

/* Return 1 if the client command is a partial write that goes out as MMOP: the commands of mmoInnerKind(), PFMERGE,
 * and ZADD only with INCR, GT or LT. */
static int mmoCommandIsPartial(client *c) {
    void (*p)(client *) = c->cmd->proc;
    if (p == pfmergeCommand) return 1;
    if (p == zaddCommand) {
        for (int i = 2; i < c->argc && sdsEncodedObject(c->argv[i]); i++) {
            sds opt = objectGetVal(c->argv[i]);
            if (!strcasecmp(opt, "INCR") || !strcasecmp(opt, "GT") || !strcasecmp(opt, "LT")) return 1;
            if (strcasecmp(opt, "NX") && strcasecmp(opt, "XX") && strcasecmp(opt, "CH")) return 0;
        }
        return 0;
    }
    return p == appendCommand || p == setrangeCommand || p == setbitCommand || p == bitfieldCommand || p == pfaddCommand ||
           p == incrCommand || p == decrCommand || p == incrbyCommand || p == decrbyCommand || p == incrbyfloatCommand ||
           p == increxCommand || p == hincrbyCommand || p == hincrbyfloatCommand || p == zincrbyCommand;
}

static robj *mmoArgObj(robj *o) {
    robj *dec = getDecodedObject(o);
    robj *a = createStringObject(objectGetVal(dec), sdslen(objectGetVal(dec)));
    decrRefCount(dec);
    return a;
}

/* Set the command of an entry from its inner command. A counter write (INCR, DECR, INCRBY and DECRBY of a string,
 * HINCRBY of a hash field) adds an integer to its target: it keeps only its delta, and its command is INCRBY or HINCRBY.
 * Return C_ERR if the command is not a partial write. */
static int mmoEntrySetCommand(mmoEntry *en, robj **in, int inc) {
    int cmd = mmoCmdOf(in, inc);
    if (cmd < 0) return C_ERR;
    long long d = 0;
    int additive = 0;
    if (en->kind == MMO_STRING && inc == 2 && (cmd == MMO_CMD_INCR || cmd == MMO_CMD_DECR)) {
        d = cmd == MMO_CMD_INCR ? 1 : -1;
        additive = 1;
    } else if (en->kind == MMO_STRING && inc == 3 && (cmd == MMO_CMD_INCRBY || cmd == MMO_CMD_DECRBY)) {
        additive = getLongLongFromObject(in[2], &d) == C_OK && d != LLONG_MIN;
        if (cmd == MMO_CMD_DECRBY) d = -d;
    } else if (en->kind == MMO_HASH && inc == 4 && cmd == MMO_CMD_HINCRBY) {
        additive = getLongLongFromObject(in[3], &d) == C_OK && d != LLONG_MIN;
    }
    sdsfree(en->args);
    en->args = NULL;
    en->additive = additive;
    en->delta = additive ? d : 0;
    if (additive) {
        en->cmd = en->kind == MMO_HASH ? MMO_CMD_HINCRBY : MMO_CMD_INCRBY;
    } else {
        en->cmd = cmd;
        en->args = mmoPackArgs(in + 2, inc - 2);
    }
    return C_OK;
}

/* A new entry. elem is owned by the entry. Return NULL if the command is not a partial write. */
static mmoEntry *mmoEntryNew(uint64_t ts, sds tb, int kind, sds elem, robj **in, int inc) {
    mmoEntry *en = mmoEntryAlloc(kind);
    en->ts = ts;
    en->elem = elem;
    if (mmoEntrySetCommand(en, in, inc) != C_OK) {
        mmoEntryFree(en);
        return NULL;
    }
    en->tb = mmoTbGet(tb, sdslen(tb));
    return en;
}

static sds mmoOwnTieBreak(void) {
    return sdscatfmt(sdsempty(), "%s:0", server.mm_origin_id);
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* The bytes of a string key that a BITFIELD changes: [*lo, *hi). Return 1 with a range, 2 if it changes nothing, 0 if
 * the command is not valid (the undo record then keeps the full value). */
int mmOpsBitfieldSpan(robj **in, int inc, uint64_t *lo, uint64_t *hi) {
    uint64_t mn = UINT64_MAX, mx = 0;
    for (int j = 2; j < inc;) {
        const char *sub = objectGetVal(in[j]);
        if (!strcasecmp(sub, "GET") && j + 2 < inc) {
            j += 3;
        } else if (!strcasecmp(sub, "OVERFLOW") && j + 1 < inc) {
            j += 2;
        } else if ((!strcasecmp(sub, "SET") || !strcasecmp(sub, "INCRBY")) && j + 3 < inc) {
            const char *type = objectGetVal(in[j + 1]);
            const char *offs = objectGetVal(in[j + 2]);
            long long bits, off;
            if ((type[0] != 'i' && type[0] != 'u' && type[0] != 'I' && type[0] != 'U') || !string2ll(type + 1, strlen(type + 1), &bits) ||
                bits < 1 || bits > 64)
                return 0;
            int mul = offs[0] == '#';
            if (!string2ll(offs + mul, strlen(offs + mul), &off) || off < 0) return 0;
            if (mul) off *= bits;
            uint64_t l = (uint64_t)off >> 3, h = (((uint64_t)off + (uint64_t)bits - 1) >> 3) + 1;
            if (l < mn) mn = l;
            if (h > mx) mx = h;
            j += 4;
        } else {
            return 0;
        }
    }
    if (mn == UINT64_MAX) return 2;
    *lo = mn;
    *hi = mx;
    return 1;
}

/* The bytes that a string write changes: [*lo, *lo + *span), len is the length of the string. Return 0 if the undo
 * record must keep the full value: INCRBYFLOAT, HyperLogLog, a command that is not valid, or a range past the limit of
 * the string length (the write fails). */
static int mmoStringRange(const mmoEntry *en, robj **argv, int argc, uint64_t len, uint64_t *lo, uint64_t *span) {
    uint64_t l = 0, h = 0;
    long long v;
    if (en->cmd == MMO_CMD_APPEND) {
        *lo = len;
        *span = stringObjectLen(argv[2]);
        return 1;
    } else if (en->cmd == MMO_CMD_SETRANGE && getLongLongFromObject(argv[2], &v) == C_OK && v >= 0) {
        l = (uint64_t)v;
        h = l + stringObjectLen(argv[3]);
    } else if (en->cmd == MMO_CMD_SETBIT && getLongLongFromObject(argv[2], &v) == C_OK && v >= 0) {
        l = (uint64_t)v >> 3;
        h = l + 1;
    } else if (en->cmd != MMO_CMD_BITFIELD || mmOpsBitfieldSpan(argv, argc, &l, &h) == 0) {
        return 0;
    }
    if (h > (uint64_t)server.proto_max_bulk_len) return 0;
    *lo = l;
    *span = h - l;
    return 1;
}

/* Keep in en the undo record of a string write: the bytes of the range that the write changes and the old length,
 * or the full value (INCRBYFLOAT, HyperLogLog, a command that is not valid). The undo of a counter write subtracts
 * its delta (MMO_DELTA). A HyperLogLog write after an entry of a run of HyperLogLog writes (prev, the entry before en in
 * the log) keeps no value (MMO_HLLRUN, mmoHllBefore()). INCREX can change the TTL: it also keeps the old TTL. A write
 * that makes the key marks an older key clock as a tombstone that it passed (replicationMMOpsMakesKey()). */
static void mmoCaptureString(serverDb *db, robj *key, mmoEntry *en, robj **argv, int argc, mmoEntry *prev) {
    robj *o = dbFind(db, objectGetVal(key));
    if (o == NULL) {
        en->flags |= MMO_CREATED;
        replicationMMOpsMakesKey(db->id, key, en->ts, en->tb);
        return;
    }
    if (o->type != OBJ_STRING) return;
    en->flags |= MMO_EXISTED;
    if (en->additive) {
        en->flags |= MMO_DELTA;
        return;
    }
    if (mmoIsHll(en) && prev && mmoPlainHll(prev)) {
        en->flags |= MMO_HLLRUN;
        return;
    }
    long long when = en->cmd == MMO_CMD_INCREX ? getExpire(db, key) : -1;
    if (when != -1) mmoExt(en)->expire = when;
    robj *dec = getDecodedObject(o);
    sds s = objectGetVal(dec);
    uint64_t len = sdslen(s), lo = 0, span = 0;
    if (!mmoStringRange(en, argv, argc, len, &lo, &span)) {
        en->flags |= MMO_FULL;
        en->bytes = sdsdup(s);
    } else {
        mmoUndoExt *x = mmoExt(en);
        x->old_len = len;
        x->span = span;
        x->off = lo;
        uint64_t hi = en->cmd == MMO_CMD_APPEND ? lo : lo + span;
        uint64_t a = lo < len ? lo : len, b = hi < len ? hi : len;
        en->bytes = sdsnewlen(s + a, b > a ? b - a : 0);
    }
    decrRefCount(dec);
}

/* Keep in en the undo record of an element write. A write that makes the key marks an older key clock as a tombstone
 * that it passed (replicationMMOpsMakesKey()). */
static void mmoCaptureElement(serverDb *db, robj *key, mmoEntry *en) {
    robj *o = dbFind(db, objectGetVal(key));
    if (o == NULL) {
        en->flags |= MMO_CREATED;
        replicationMMOpsMakesKey(db->id, key, en->ts, en->tb);
        return;
    }
    if (en->kind == MMO_HASH && o->type == OBJ_HASH) {
        unsigned char *vstr = NULL;
        unsigned int vlen = 0;
        long long vll = 0, expiry = EXPIRY_NONE;
        if (hashTypeGetValue(o, en->elem, &vstr, &vlen, &vll, &expiry) == C_OK) {
            en->flags |= MMO_EXISTED;
            if (en->additive)
                en->flags |= MMO_DELTA;
            else
                en->bytes = vstr ? sdsnewlen(vstr, vlen) : sdsfromlonglong(vll);
        }
    } else if (en->kind == MMO_ZSET && o->type == OBJ_ZSET) {
        double score;
        if (zsetScore(o, en->elem, &score) == C_OK) {
            en->flags |= MMO_EXISTED;
            en->bytes = sdsnewlen(&score, sizeof(score));
        }
    }
}

/* ---------------------------------------------------------------------------------------------------------------- */

typedef struct mmoCtx {
    mstime_t snapshot;
    int unit;
} mmoCtx;

/* Internal writes of the log run at the time of their entry, without lazy expire (expired keys are handled by
 * mmoRun()), without propagation, and are not partial writes of a client. call() sets the command time to the time
 * now when no execution unit is open, so out of a unit (the cron, the steps of a merge) the write opens its own unit
 * first: the command time stays the clock of the entry, and a TTL before now but after the entry does not delete the
 * key on this node only. */
static void mmoBegin(mmoCtx *ctx, uint64_t ts) {
    ctx->snapshot = server.cmd_time_snapshot;
    ctx->unit = server.execution_nesting == 0;
    if (ctx->unit) enterExecutionUnit(1, 0);
    server.cmd_time_snapshot = (mstime_t)(ts / 1000);
    mmo.applying++;
    server.rreplay_exec_depth++;
    server.lazy_expire_disabled++;
}

static void mmoEnd(mmoCtx *ctx) {
    server.lazy_expire_disabled--;
    server.rreplay_exec_depth--;
    mmo.applying--;
    server.cmd_time_snapshot = ctx->snapshot;
    if (ctx->unit) {
        exitExecutionUnit();
        postExecutionUnitOperations();
    }
}

/* Run a command on a fake client with no propagation. Return 1 if it changed the data set. argv is not owned: an
 * argument that the command can encode is copied (ownEncodableStringArgs()). */
static int mmoCall(int dbid, robj **argv, int argc) {
    struct serverCommand *cmd = lookupCommandOriginalFirst(argv, argc);
    if (cmd == NULL) return 0;
    client *c = createClient(NULL);
    c->raw_flag1 = 0;
    c->raw_flag2 = 0;
    c->flag.fake = 1;
    c->flag.deny_blocking = 1;
    selectDb(c, dbid);
    c->argv = zmalloc(sizeof(robj *) * argc);
    for (int i = 0; i < argc; i++) {
        c->argv[i] = argv[i];
        incrRefCount(argv[i]);
    }
    ownEncodableStringArgs(c->argv, argc);
    c->argc = argc;
    c->argv_len = argc;
    c->cmd = c->lastcmd = c->realcmd = cmd;
    long long dirty = server.dirty;
    call(c, CMD_CALL_NONE);
    int changed = server.dirty != dirty;
    freeClient(c);
    return changed;
}

static int mmoCallArgs(int dbid, robj **argv, int argc) {
    int r = mmoCall(dbid, argv, argc);
    for (int i = 0; i < argc; i++) decrRefCount(argv[i]);
    return r;
}

/* Give the HyperLogLog value of key its canonical form (hllCanonical()). */
static void mmoHllCanon(serverDb *db, robj *key) {
    robj *o = dbFind(db, objectGetVal(key));
    if (o == NULL || o->type != OBJ_STRING) return;
    sds c = hllCanonical(o);
    if (c == NULL) return;
    robj *v = createObject(OBJ_STRING, c);
    mmo.applying++;
    setKey(NULL, db, key, &v, SETKEY_KEEPTTL | SETKEY_ALREADY_EXIST | SETKEY_NO_SIGNAL);
    mmo.applying--;
}

/* The options of INCREX: the position of the increment (by, 0 if none) and of the TTL option (ttl, 0 if none). */
typedef struct mmoIncrexOpts {
    int by, flt, ttl, persist, enx, cond, bounds;
} mmoIncrexOpts;

static int mmoIsToken(robj *a, const char *t) {
    return sdsEncodedObject(a) && !strcasecmp(objectGetVal(a), t);
}

/* Parse the options of INCREX (arguments 2 to inc). Return 0 if they are not valid: INCREX then fails. */
static int mmoIncrexParse(robj **in, int inc, mmoIncrexOpts *x) {
    memset(x, 0, sizeof(*x));
    for (int i = 2; i < inc; i++) {
        robj *a = in[i];
        int by = mmoIsToken(a, "BYINT") || mmoIsToken(a, "BYFLOAT");
        int bound = mmoIsToken(a, "LBOUND") || mmoIsToken(a, "UBOUND");
        int ttl = mmoIsToken(a, "EX") || mmoIsToken(a, "PX") || mmoIsToken(a, "EXAT") || mmoIsToken(a, "PXAT");
        if ((by || bound || ttl) && i + 1 >= inc) return 0;
        if (by) {
            x->by = i + 1;
            x->flt = mmoIsToken(a, "BYFLOAT");
        } else if (ttl) {
            x->ttl = i;
        } else if (bound || mmoIsToken(a, "SATURATE")) {
            x->bounds = 1;
        } else if (mmoIsToken(a, "NX") || mmoIsToken(a, "XX")) {
            x->cond = 1;
        } else if (mmoIsToken(a, "PERSIST")) {
            x->persist = 1;
        } else if (mmoIsToken(a, "ENX")) {
            x->enx = 1;
        } else {
            return 0;
        }
        if (by || bound || ttl) i++;
    }
    return 1;
}

/* The inner command of a local INCREX on key (*inp, *incp arguments):
 * - without NX, XX, a TTL option, PERSIST, ENX, LBOUND, UBOUND and SATURATE it is INCRBY (BYINT, or no option) or
 *   INCRBYFLOAT (BYFLOAT), with the TTL of the key: it goes out as such a counter write
 * - else its TTL option becomes PXAT with the time that INCREX computes, so that all nodes set the same TTL.
 * Return 0 if INCREX sets a TTL that is before the time of the command: it deletes the key, and goes out as a full
 * write (DEL). */
static int mmoIncrexForm(robj ***inp, int *incp, serverDb *db, robj *key) {
    robj **in = *inp;
    int inc = *incp;
    mmoIncrexOpts x;
    if (!mmoIncrexParse(in, inc, &x)) return 1;
    if (x.ttl) {
        long long v;
        int sec = mmoIsToken(in[x.ttl], "EX") || mmoIsToken(in[x.ttl], "EXAT");
        int rel = mmoIsToken(in[x.ttl], "EX") || mmoIsToken(in[x.ttl], "PX");
        if (getLongLongFromObject(in[x.ttl + 1], &v) != C_OK || v <= 0 || (sec && v > LLONG_MAX / 1000)) return 1;
        if (sec) v *= 1000;
        if (rel && v > LLONG_MAX - commandTimeSnapshot()) return 1;
        if (rel) v += commandTimeSnapshot();
        robj *o = dbFind(db, objectGetVal(key));
        if (!(x.enx && o && getExpire(db, key) != -1) && checkAlreadyExpired(v)) return 0;
        decrRefCount(in[x.ttl]);
        decrRefCount(in[x.ttl + 1]);
        in[x.ttl] = createStringObject("PXAT", 4);
        in[x.ttl + 1] = createObject(OBJ_STRING, sdsfromlonglong(v));
        return 1;
    }
    if (x.cond || x.persist || x.enx || x.bounds) return 1;
    robj **out = zmalloc(sizeof(robj *) * 3);
    out[0] = x.flt ? createStringObject("INCRBYFLOAT", 11) : createStringObject("INCRBY", 6);
    out[1] = in[1];
    incrRefCount(in[1]);
    if (x.by) {
        out[2] = in[x.by];
        incrRefCount(in[x.by]);
    } else {
        out[2] = createStringObject("1", 1);
    }
    for (int i = 0; i < inc; i++) decrRefCount(in[i]);
    zfree(in);
    *inp = out;
    *incp = 3;
    return 1;
}

/* Run the write of an entry (argv: the inner command). Return 1 if it changed the data set. */
static int mmoExec(mmoKey *k, mmoEntry *en, robj **argv, int argc) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    int changed;
    if (en->cmd != MMO_CMD_HLLMERGE) {
        changed = mmoCall(k->dbid, argv, argc);
    } else {
        int frame = mmContentRangeBegin(db, k->key, 0, SIZE_MAX);
        changed = argc == 3 && hllMergeObject(db, k->key, argv[2]) == 1;
        if (frame) mmContentRangeEnd(db);
        if (changed) {
            signalModifiedKey(NULL, db, k->key);
            notifyKeyspaceEvent(NOTIFY_STRING, "pfadd", k->key, k->dbid);
            server.dirty++;
        }
    }
    if (changed && mmoIsHll(en)) mmoHllCanon(db, k->key);
    return changed;
}

/* The TTL writes of a key while the log runs entries of the key in clock order (mmoSeqBegin() to mmoSeqEnd()).
 * w: the TTL writes that are not older than the first run, by clock up (replicationMMTtlWritesAfter()); iw: the next one
 * that the runs did not pass. pending: iw < nw, the runs so far are older than a TTL write. changed: the current TTL of
 * the key is the TTL of the clock order: a run changed it (an expire removes it), the runs passed a TTL write, or the
 * runs started with the key TTL just before the first TTL write (mmoSeqBegin()). Else a run keeps the expire decision of
 * its last run. held: a run did not take the expire decision of its last run or of the current TTL of the key, or the
 * clock of a TTL write gave the key its TTL again, so a node without the clocks of these TTL writes gets the result
 * (mmoSeqEnd()). ttl: the result also has the TTL (mmoSeqEnd()).
 * fr: the field TTL registers of hash fields that are newer than the runs so far (mmoSeqFields()). */
typedef struct mmoSeq {
    int pending;
    int changed;
    int held;
    int ttl;
    mmTtlWrite *w;
    int nw;
    int iw;
    mmFieldTtlReg *fr;
    int nfr;
} mmoSeq;

/* Return 1 if the clock (ats, atb) is after the clock (bts, btb) (btb NULL: before all clocks with the time bts). */
static int mmoClockAfter(uint64_t ats, const char *atb, uint64_t bts, const char *btb) {
    if (ats != bts) return ats > bts;
    return btb == NULL || (atb && strcmp(atb, btb) > 0);
}

/* Set the TTL of the key to when (-1: none), if the key exists. Return 1 if the TTL changed. */
static int mmoSetTtl(mmoKey *k, long long when) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    if (when == LLONG_MIN || dbFind(db, objectGetVal(k->key)) == NULL || getExpire(db, k->key) == when) return 0;
    mmo.applying++;
    if (when == -1)
        removeExpire(db, k->key);
    else
        setExpire(NULL, db, k->key, when);
    mmo.applying--;
    signalModifiedKey(NULL, db, k->key);
    return 1;
}

/* Return 1 if the TTL of the key at the clock of first in clock order is the TTL of the TTL write just before first
 * (replicationMMTtlWriteBefore()): no entry of the log is between them. *ttl: that TTL. */
static int mmoTtlAt(mmoKey *k, const mmoEntry *first, long long *ttl) {
    uint64_t wts;
    sds wtb = NULL;
    if (!replicationMMTtlWriteBefore(k->dbid, k->key, first->ts, first->tb, &wts, &wtb, ttl)) return 0;
    size_t pos = mmoUpper(k, first->ts, first->tb);
    const mmoEntry *prev = pos ? mmoAt(k, pos - 1) : NULL;
    if (prev && mmoEntryCmp(prev, first) == 0) prev = pos > 1 ? mmoAt(k, pos - 2) : NULL;
    int ok = prev == NULL || !mmoClockAfter(prev->ts, prev->tb, wts, wtb);
    sdsfree(wtb);
    return ok;
}

/* Start the runs of a key from the entry first. If a TTL write is newer than first, the TTL of the key now is not the TTL
 * at the clock of first in clock order. If an entry between first and w set the TTL in its undo (an entry that expired
 * the key, INCREX), the oldest such undo gave the key the TTL just before that entry, which is the TTL at first. Else the
 * TTL at first is the key TTL just before the first such TTL write w, if it is known, else the TTL of the TTL write just
 * before first (mmoTtlAt()): the key gets it. Then the runs decide with the current TTL. Else the runs keep the expire
 * decisions of their last run. */
static void mmoSeqBegin(mmoKey *k, mmoSeq *s, const mmoEntry *first) {
    memset(s, 0, sizeof(*s));
    s->nw = replicationMMTtlWritesAfter(k->dbid, k->key, first->ts, first->tb, &s->w);
    s->pending = s->nw > 0;
    int undo = k->ttl_undo_tb && !mmoClockAfter(first->ts, first->tb, k->ttl_undo_ts, k->ttl_undo_tb) &&
               !mmoClockAfter(k->ttl_undo_ts, k->ttl_undo_tb, s->w ? s->w[0].ts : 0, s->w ? s->w[0].tb : NULL);
    sdsfree(k->ttl_undo_tb);
    k->ttl_undo_tb = NULL;
    if (!s->pending) return;
    long long start = s->w[0].before;
    if (!undo && !s->w[0].has_before && !mmoTtlAt(k, first, &start)) return;
    s->changed = 1;
    if (!undo && mmoSetTtl(k, start)) s->held = s->ttl = 1;
}

/* Return 1 if en is after the clock (ts, tb): the same order as the TTL clock (mvccClockIsNewer() in replication.c). */
static int mmoAfterClock(const mmoEntry *en, uint64_t ts, const char *tb) {
    if (en->ts != ts) return en->ts > ts;
    return tb == NULL || strcmp(en->tb, tb) > 0;
}

static int mmoSeqAfter(const mmoSeq *s, const mmoEntry *en) {
    return s->pending && mmoAfterClock(en, s->w[s->iw].ts, s->w[s->iw].tb);
}

/* The runs of the sequence also change the hash fields elems (all if nelems is -1) of the field TTL registers that are
 * newer than the clock (ts, tb), the clock from which the fields changed (replicationMMFieldTtlRegs()). Such a field
 * gets the TTL of its register when the runs come to its clock (mmoSeqCrossFields()), and a run before it does not
 * expire the field: in clock order the field did not have this TTL then. */
static void mmoSeqFields(mmoKey *k, mmoSeq *s, uint64_t ts, const char *tb, sds *elems, int nelems) {
    s->nfr = replicationMMFieldTtlRegs(k->dbid, k->key, ts, tb, elems, nelems, &s->fr);
}

static void mmoSeqFieldsOf(mmoKey *k, mmoSeq *s, const mmoEntry *x, int key_level) {
    sds elems[1] = {x->elem};
    if (key_level || x->kind == MMO_HASH) mmoSeqFields(k, s, x->ts, x->tb, elems, key_level ? -1 : 1);
}

/* The runs come to en (NULL: the end of the runs): the fields of the field TTL registers that are older than en get the
 * TTL of their register (replicationMMFieldTtlCross()), and the registers leave the sequence. */
static void mmoSeqCrossFields(mmoKey *k, mmoSeq *s, const mmoEntry *en) {
    for (int i = 0; i < s->nfr;) {
        mmFieldTtlReg *r = &s->fr[i];
        if (en && !mmoAfterClock(en, r->ts, r->tb)) {
            i++;
            continue;
        }
        replicationMMFieldTtlCross(k->dbid, k->key, r->name);
        sdsfree(r->name);
        sdsfree(r->tb);
        s->fr[i] = s->fr[--s->nfr];
    }
    if (s->nfr == 0) {
        zfree(s->fr);
        s->fr = NULL;
    }
}

/* Return 1 if en is a run of a hash field with a field TTL register that is newer than it (mmoSeqFields()). */
static int mmoSeqFieldHeld(const mmoSeq *s, const mmoEntry *en) {
    if (s == NULL || en->kind != MMO_HASH) return 0;
    for (int i = 0; i < s->nfr; i++)
        if (sdslen(en->elem) == sdslen(s->fr[i].name) && memcmp(en->elem, s->fr[i].name, sdslen(en->elem)) == 0) return 1;
    return 0;
}

/* The runs come to the clock of the next TTL write: the key gets its TTL, as in clock order. A run before it can have
 * expired the key or set the TTL (INCREX), and an undo can have restored an older TTL. The key does not expire here. If
 * the current TTL is the TTL of the clock order, the TTL write keeps it as its key TTL just before it
 * (replicationMMTtlWriteSetBefore()), for a later run that starts before it (mmoSeqBegin()). */
static void mmoSeqCross(mmoKey *k, mmoSeq *s) {
    mmTtlWrite *w = &s->w[s->iw++];
    s->pending = s->iw < s->nw;
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    if (s->changed)
        replicationMMTtlWriteSetBefore(k->dbid, k->key, w->ts, w->tb, dbFind(db, objectGetVal(k->key)) ? getExpire(db, k->key) : -1);
    if (w->expire == LLONG_MIN) {
        s->changed = 0;
        return;
    }
    s->changed = 1;
    if (mmoSetTtl(k, w->expire)) s->held = s->ttl = 1;
}

/* The state of the elements of a key that full writes after a clock gave (mmoKeptSave()): an expire before them or the
 * undo of such an expire does not change them. val NULL: the element is missing. ttl: the field TTL of a hash field. */
typedef struct mmoKept {
    int type;
    int n;
    sds *names;
    robj **vals;
    long long *ttls;
} mmoKept;

/* Save the elements of k with an element clock after the clock (ts, tb), or after the expire at the TTL when if that is
 * before the clock (replicationMMElemsAfter()). */
static void mmoKeptSave(mmoKey *k, mmoKept *kp, uint64_t ts, const char *tb, long long when) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    memset(kp, 0, sizeof(*kp));
    kp->type = o ? o->type : -1;
    if (o && o->type != OBJ_HASH && o->type != OBJ_ZSET && o->type != OBJ_SET) return;
    kp->n = replicationMMElemsAfter(k->dbid, k->key, ts, tb, when, &kp->names);
    if (kp->n == 0) return;
    kp->vals = zcalloc(sizeof(robj *) * kp->n);
    kp->ttls = zmalloc(sizeof(long long) * kp->n);
    server.mm_field_expire_hold++;
    for (int i = 0; i < kp->n; i++) {
        sds name = kp->names[i];
        kp->ttls[i] = EXPIRY_NONE;
        if (o == NULL) continue;
        if (o->type == OBJ_HASH) {
            unsigned char *vstr = NULL;
            unsigned int vlen = 0;
            long long vll = 0;
            if (hashTypeGetValue(o, name, &vstr, &vlen, &vll, &kp->ttls[i]) == C_OK)
                kp->vals[i] = createObject(OBJ_STRING, vstr ? sdsnewlen(vstr, vlen) : sdsfromlonglong(vll));
        } else if (o->type == OBJ_ZSET) {
            double score;
            if (zsetScore(o, name, &score) == C_OK) kp->vals[i] = createStringObjectFromLongDouble(score, 0);
        } else if (setTypeIsMember(o, name)) {
            kp->vals[i] = createStringObject(name, sdslen(name));
        }
    }
    server.mm_field_expire_hold--;
}

/* Give the saved elements their saved state again (a missing element is removed), and free kp. An element of a key with
 * another type is not changed. */
static void mmoKeptPut(mmoKey *k, mmoKept *kp) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    server.mm_field_expire_hold++;
    for (int i = 0; i < kp->n; i++) {
        robj *o = dbFind(db, objectGetVal(k->key));
        robj *v = kp->vals[i];
        sds name = kp->names[i];
        int type = o ? o->type : kp->type;
        if ((o && v && o->type != kp->type) || (o == NULL && v == NULL) || (type != OBJ_HASH && type != OBJ_ZSET && type != OBJ_SET)) {
            if (v) decrRefCount(v);
            continue;
        }
        robj *elem = createStringObject(name, sdslen(name));
        incrRefCount(k->key);
        if (v == NULL) {
            robj *argv[3] = {createStringObject(type == OBJ_HASH ? "HDEL" : (type == OBJ_ZSET ? "ZREM" : "SREM"), 4), k->key, elem};
            mmoCallArgs(k->dbid, argv, 3);
        } else if (type == OBJ_HASH) {
            robj *argv[4] = {createStringObject("HSET", 4), k->key, elem, v};
            if (kp->ttls[i] != EXPIRY_NONE) incrRefCount(elem);
            mmoCallArgs(k->dbid, argv, 4);
            if (kp->ttls[i] != EXPIRY_NONE) {
                incrRefCount(k->key);
                robj *targv[6] = {createStringObject("HPEXPIREAT", 10), k->key, createStringObjectFromLongLong(kp->ttls[i]),
                                  createStringObject("FIELDS", 6), createStringObjectFromLongLong(1), elem};
                mmoCallArgs(k->dbid, targv, 6);
            }
        } else if (type == OBJ_ZSET) {
            robj *argv[4] = {createStringObject("ZADD", 4), k->key, v, elem};
            mmoCallArgs(k->dbid, argv, 4);
        } else {
            decrRefCount(v);
            robj *argv[3] = {createStringObject("SADD", 4), k->key, elem};
            mmoCallArgs(k->dbid, argv, 3);
        }
    }
    server.mm_field_expire_hold--;
    for (int i = 0; i < kp->n; i++) sdsfree(kp->names[i]);
    zfree(kp->names);
    zfree(kp->vals);
    zfree(kp->ttls);
}

/* Before the run of a hash field entry en: if the field has a TTL that is over at the clock of the entry, remove the
 * field, as in clock order the field expired before the entry. Return the old value (NULL: the field did not expire)
 * and its TTL in *expire. The run of an element that a newer field TTL register holds does not call this: in clock
 * order the field did not have this TTL then. */
static sds mmoFieldExpire(mmoKey *k, mmoEntry *en, long long *expire) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    if (o == NULL || o->type != OBJ_HASH) return NULL;
    unsigned char *vstr = NULL;
    unsigned int vlen = 0;
    long long vll = 0, expiry = EXPIRY_NONE;
    server.mm_field_expire_hold++;
    int found = hashTypeGetValue(o, en->elem, &vstr, &vlen, &vll, &expiry) == C_OK;
    server.mm_field_expire_hold--;
    if (!found || expiry == EXPIRY_NONE || expiry >= (long long)(en->ts / 1000)) return NULL;
    sds old = vstr ? sdsnewlen(vstr, vlen) : sdsfromlonglong(vll);
    *expire = expiry;
    incrRefCount(k->key);
    robj *argv[3] = {createStringObject("HDEL", 4), k->key, createStringObject(en->elem, sdslen(en->elem))};
    server.mm_field_expire_hold++;
    mmoCallArgs(k->dbid, argv, 3);
    server.mm_field_expire_hold--;
    return old;
}

/* Apply the write of an entry and keep its undo record. With s, a key with a TTL that is before the time of the entry is
 * expired first: the entry keeps the dump of the key, so that its undo can restore the key. A TTL that a write newer than
 * the entry set (s->pending) was not there in clock order: the entry then keeps the expire decision of its last run (a
 * new entry does not expire the key), until a run of the same sequence sets the TTL. */
static void mmoRun(mmoKey *k, mmoEntry *en, mmoSeq *s) {
    mmoCtx ctx;
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    int was_expired = (en->flags & MMO_EXPIRED) != 0;
    while (s && mmoSeqAfter(s, en)) mmoSeqCross(k, s);
    if (s && s->nfr) mmoSeqCrossFields(k, s, en);
    int field_held = mmoSeqFieldHeld(s, en);
    mmoEntryClearUndo(en);
    mmoBegin(&ctx, en->ts);
    server.mm_field_expire_hold += field_held;
    robj *o = dbFind(db, objectGetVal(k->key));
    long long when = o ? getExpire(db, k->key) : -2;
    int expire = s && when >= 0 && when < (long long)(en->ts / 1000);
    if (s && s->pending && !s->changed) {
        int keep = when >= 0 && was_expired;
        if (keep != expire) s->held = 1;
        expire = keep;
    } else if (s && s->pending && expire != was_expired) {
        s->held = 1;
    }
    if (expire) {
        rio payload;
        createDumpPayload(&payload, o, k->key, k->dbid);
        mmoUndoExt *x = mmoExt(en);
        x->dump = payload.io.buffer.ptr;
        x->expire = when;
        en->flags |= MMO_EXPIRED;
        mmoKept kept;
        mmoKeptSave(k, &kept, en->ts, en->tb, when);
        dbDelete(db, k->key);
        mmoKeptPut(k, &kept);
        signalModifiedKey(NULL, db, k->key);
    }
    long long fexpire = -1;
    sds fold = s && en->kind == MMO_HASH && !field_held && !expire ? mmoFieldExpire(k, en, &fexpire) : NULL;
    int argc;
    robj **argv = mmoEntryCmdArgv(k->key, en, &argc);
    if (en->kind == MMO_STRING)
        mmoCaptureString(db, k->key, en, argv, argc, k->n ? mmoAt(k, k->n - 1) : NULL);
    else
        mmoCaptureElement(db, k->key, en);
    int changed = mmoExec(k, en, argv, argc);
    mmoFreeArgv(argv, argc);
    if (changed) {
        en->flags |= MMO_CHANGED;
    } else if (!mmoPlainHll(en)) {
        sdsfree(en->bytes);
        en->bytes = NULL;
    }
    if (fold) {
        sdsfree(en->bytes);
        en->bytes = fold;
        en->flags = (en->flags & ~(MMO_EXISTED | MMO_DELTA)) | MMO_CHANGED;
        mmoExt(en)->expire = fexpire;
    }
    if (s && s->pending && (dbFind(db, objectGetVal(k->key)) ? getExpire(db, k->key) : -2) != when) s->changed = 1;
    server.mm_field_expire_hold -= field_held;
    mmoEnd(&ctx);
}

/* Return 1 if a HyperLogLog write that is older than the end of the log gives the result of the clock order when it is
 * applied to the current value: all newer entries of the key are entries of a run of HyperLogLog writes (they are newer
 * than the barrier k->hbar). These entries found the key as a string, and did not expire it. */
static int mmoHllCommutes(mmoKey *k, mmoEntry *x) {
    if (!mmoIsHll(x) || k->n == 0) return 0;
    mmoBarrier(k, MMO_HBAR);
    return k->bar_tb[1] == NULL || mmoClockCmp(x->ts, x->tb, k->bar_ts[1], k->bar_tb[1]) > 0;
}

/* Apply a HyperLogLog write that mmoHllCommutes() accepts, at index pos of the log (pos < k->n). After an entry of a
 * run it keeps no value. Else it is the new first entry of the run: it takes the full value of the old first entry,
 * which is also the value before it. */
static void mmoRunHllAt(mmoKey *k, mmoEntry *x, size_t pos) {
    mmoCtx ctx;
    mmoEntryClearUndo(x);
    mmoBegin(&ctx, x->ts);
    x->flags |= MMO_EXISTED;
    mmoEntry *prev = pos ? mmoAt(k, pos - 1) : NULL, *next = mmoAt(k, pos);
    if (prev && mmoPlainHll(prev)) {
        x->flags |= MMO_HLLRUN;
    } else {
        x->flags |= MMO_FULL;
        x->bytes = next->bytes;
        next->bytes = NULL;
        next->flags = (next->flags & ~MMO_FULL) | MMO_HLLRUN;
    }
    int argc;
    robj **argv = mmoEntryCmdArgv(k->key, x, &argc);
    if (mmoExec(k, x, argv, argc)) x->flags |= MMO_CHANGED;
    mmoFreeArgv(argv, argc);
    mmoEnd(&ctx);
}

static robj *mmoStringValue(sds bytes) {
    long long v;
    if (sdslen(bytes) <= 20 && string2ll(bytes, sdslen(bytes), &v)) return createStringObjectFromLongLongForValue(v);
    return createStringObject(bytes, sdslen(bytes));
}

/* Undo the range record of a string write on the bytes s: the old length, the old bytes of the start of the range,
 * and zeros for the rest of the range before the old length (mmoRangeApply() can make the old length longer). Return s
 * (it can move). */
static sds mmoUndoBytes(sds s, const mmoEntry *en) {
    uint64_t old_len = mmoOldLen(en);
    if (sdslen(s) > old_len) {
        sdssetlen(s, old_len);
        s[old_len] = '\0';
    } else if (sdslen(s) < old_len) {
        s = sdsgrowzero(s, old_len);
    }
    if (en->bytes && sdslen(en->bytes)) memcpy(s + mmoOff(en), en->bytes, sdslen(en->bytes));
    uint64_t done = mmoOff(en) + (en->bytes ? sdslen(en->bytes) : 0), end = mmoOff(en) + mmoSpan(en);
    if (end > old_len) end = old_len;
    if (end > done) memset(s + done, 0, end - done);
    return s;
}

/* Undo a string write. The record of a range keeps the old length and the old bytes of the start of the range: the
 * rest of the range before the old length was zeros (mmoRangeApply() can make the old length longer).
 * If the length does not change, the content digest reads only the range of the entry, else the bytes up to the end:
 * on a long string a full read for each undone entry made a rewind O(entries x length). */
static void mmoUndoString(serverDb *db, robj *key, mmoEntry *en) {
    robj *o = dbFind(db, objectGetVal(key));
    if (en->flags & MMO_CREATED) {
        if (o) dbDelete(db, key);
        return;
    }
    if (en->flags & MMO_DELTA) {
        incrRefCount(key);
        robj *argv[3] = {createStringObject("INCRBY", 6), key, createStringObjectFromLongLong(-en->delta)};
        mmoCallArgs(db->id, argv, 3);
        return;
    }
    if ((en->flags & MMO_FULL) || o == NULL || o->type != OBJ_STRING) {
        robj *v;
        if (en->flags & MMO_FULL) {
            v = mmoStringValue(en->bytes);
        } else {
            sds s = sdsgrowzero(sdsempty(), mmoOldLen(en));
            memcpy(s + mmoOff(en), en->bytes, sdslen(en->bytes));
            v = createObject(OBJ_STRING, s);
        }
        if (o)
            setKey(NULL, db, key, &v, SETKEY_KEEPTTL | SETKEY_ALREADY_EXIST | SETKEY_NO_SIGNAL);
        else
            dbAdd(db, key, &v);
        if (en->cmd == MMO_CMD_INCREX && mmoExpire(en) != -1)
            setExpire(NULL, db, key, mmoExpire(en));
        else if (en->cmd == MMO_CMD_INCREX)
            removeExpire(db, key);
        return;
    }
    uint64_t old_len = mmoOldLen(en), lo = mmoOff(en), cur = stringObjectLen(o), hi = UINT64_MAX;
    uint64_t bend = mmoOff(en) + sdslen(en->bytes), send = mmoOff(en) + mmoSpan(en);
    if (cur < lo) lo = cur;
    if (cur == old_len && bend <= old_len) hi = send < old_len ? (send > bend ? send : bend) : old_len;
    if (hi < lo) hi = lo;
    int frame = mmContentRangeBegin(db, key, (size_t)lo, hi == UINT64_MAX ? SIZE_MAX : (size_t)hi);
    o = dbUnshareStringValue(db, key, o);
    objectSetVal(o, mmoUndoBytes(objectGetVal(o), en));
    if (frame) mmContentRangeEnd(db);
}

/* Undo a range write (mmoRangeEntry()) in its range only: the old bytes, zeros for the rest of the range. The length
 * does not change: the range writes that mmoRangeApply() runs again make the string as long as before. */
static void mmoUndoRange(mmoKey *k, mmoEntry *en) {
    if (!(en->flags & MMO_CHANGED)) return;
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    uint64_t off = mmoOff(en), end = off + mmoSpan(en), len = stringObjectLen(o);
    if (end > len) end = len;
    if (off >= end) return;
    mmoCtx ctx;
    mmoBegin(&ctx, en->ts);
    int frame = mmContentRangeBegin(db, k->key, (size_t)off, (size_t)end);
    o = dbUnshareStringValue(db, k->key, o);
    sds s = objectGetVal(o);
    size_t n = en->bytes ? sdslen(en->bytes) : 0;
    if (n > end - off) n = end - off;
    if (n) memcpy(s + off, en->bytes, n);
    memset(s + off + n, 0, end - off - n);
    if (frame) mmContentRangeEnd(db);
    signalModifiedKey(NULL, db, k->key);
    mmoEnd(&ctx);
    mmo.undone++;
}

static void mmoUndoElement(int dbid, robj *key, mmoEntry *en) {
    robj *elem = createStringObject(en->elem, sdslen(en->elem));
    incrRefCount(key);
    if (mmoFieldExpired(en)) {
        robj *argv[4] = {createStringObject("HSET", 4), key, elem, createStringObject(en->bytes, sdslen(en->bytes))};
        incrRefCount(key);
        incrRefCount(elem);
        mmoCallArgs(dbid, argv, 4);
        robj *targv[6] = {createStringObject("HPEXPIREAT", 10), key, createStringObjectFromLongLong(mmoExpire(en)),
                          createStringObject("FIELDS", 6), createStringObjectFromLongLong(1), elem};
        mmoCallArgs(dbid, targv, 6);
    } else if (en->kind == MMO_HASH && (en->flags & MMO_DELTA)) {
        robj *argv[4] = {createStringObject("HINCRBY", 7), key, elem, createStringObjectFromLongLong(-en->delta)};
        mmoCallArgs(dbid, argv, 4);
    } else if (en->kind == MMO_HASH && (en->flags & MMO_EXISTED)) {
        robj *argv[7] = {createStringObject("HSETEX", 6), key, createStringObject("KEEPTTL", 7), createStringObject("FIELDS", 6),
                         createStringObjectFromLongLong(1), elem, createStringObject(en->bytes, sdslen(en->bytes))};
        mmoCallArgs(dbid, argv, 7);
    } else if (en->kind == MMO_HASH) {
        robj *argv[3] = {createStringObject("HDEL", 4), key, elem};
        mmoCallArgs(dbid, argv, 3);
    } else if (en->flags & MMO_EXISTED) {
        double score;
        memcpy(&score, en->bytes, sizeof(score));
        char buf[128];
        int len = snprintf(buf, sizeof(buf), "%.17g", score);
        robj *argv[4] = {createStringObject("ZADD", 4), key, createStringObject(buf, len), elem};
        mmoCallArgs(dbid, argv, 4);
    } else {
        robj *argv[3] = {createStringObject("ZREM", 4), key, elem};
        mmoCallArgs(dbid, argv, 3);
    }
}

/* Return 1 if the undo of en sets the value of its target: an entry that changed it, or the first entry of a run of
 * HyperLogLog writes (its full value is the value before the run). An entry of a run without a value does not undo:
 * mmoUndoTail() sets the value before the oldest undone entry (mmoHllBefore()). */
static int mmoUndoesValue(const mmoEntry *en) {
    if (en->flags & MMO_HLLRUN) return 0;
    return (en->flags & MMO_CHANGED) || mmoPlainHll(en) || mmoFieldExpired(en);
}

/* Undo the write of an entry: the target gets back the value that it had before the write. A hash field keeps its TTL
 * also when the TTL is over at the time of the entry: the undo sets the value back, not the expire of the field. */
static void mmoUndo(mmoKey *k, mmoEntry *en) {
    mmoCtx ctx;
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    mmoBegin(&ctx, en->ts);
    if (mmoUndoesValue(en)) {
        if (en->kind == MMO_STRING) {
            mmoUndoString(db, k->key, en);
            signalModifiedKey(NULL, db, k->key);
        } else {
            server.mm_field_expire_hold += en->kind == MMO_HASH;
            mmoUndoElement(k->dbid, k->key, en);
            server.mm_field_expire_hold -= en->kind == MMO_HASH;
        }
    }
    if ((en->flags & MMO_EXPIRED) || (en->cmd == MMO_CMD_INCREX && mmoUndoesValue(en))) {
        sdsfree(k->ttl_undo_tb);
        k->ttl_undo_ts = en->ts;
        k->ttl_undo_tb = sdsdup(en->tb);
    }
    if (en->flags & MMO_EXPIRED) {
        mmoKept kept;
        mmoKeptSave(k, &kept, en->ts, en->tb, -1);
        incrRefCount(k->key);
        robj *argv[5] = {createStringObject("RESTORE", 7), k->key, createStringObjectFromLongLong(0), createObject(OBJ_STRING, sdsdup(mmoDump(en))),
                         createStringObject("REPLACE", 7)};
        mmoCallArgs(k->dbid, argv, 5);
        if (dbFind(db, objectGetVal(k->key))) setExpire(NULL, db, k->key, mmoExpire(en));
        mmoKeptPut(k, &kept);
    }
    mmoEnd(&ctx);
    mmo.undone++;
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* The AOF and the import stream of a slot migration must get the result of a write that changed older entries of the
 * log: the new value of the targets and the new entries. */
typedef struct mmoEmit {
    int key_level;
    int any_full;
    int direct;
    size_t nlate;
    uint64_t check;
    int ttl;
    mmoEntry **puts;
    size_t nputs, capputs;
} mmoEmit;

static void mmoEmitPut(mmoEmit *em, mmoEntry *en) {
    if (em->nputs == em->capputs) {
        em->capputs = em->capputs ? em->capputs * 2 : 8;
        em->puts = zrealloc(em->puts, sizeof(mmoEntry *) * em->capputs);
    }
    em->puts[em->nputs++] = en;
    if (en->flags & (MMO_FULL | MMO_EXPIRED | MMO_CREATED)) em->any_full = 1;
    if (en->cmd == MMO_CMD_INCREX) em->ttl = 1;
}

/* End the runs. Return 1, or 2 if a run of x (the write of a frame that goes out as MMOP) did not take the expire
 * decision of the TTL of the key: then x goes out as a change (mmoEmitChange()), because a node that applies MMOP can
 * have the TTL without the clock of its write (an AOF load: the clocks of the keys follow the commands of one write to
 * the file). If the clock of the TTL write gave the key its TTL again, the change also has the TTL (MVCCSTATE OPSTTL):
 * the AOF can have the key without that TTL, for example after an older delete that came after the TTL write. */
static int mmoSeqEnd(mmoKey *k, mmoSeq *s, mmoEmit *em, mmoEntry *x) {
    while (s->pending) mmoSeqCross(k, s);
    if (s->nfr) mmoSeqCrossFields(k, s, NULL);
    replicationMMTtlWritesFree(s->w, s->nw);
    s->w = NULL;
    s->nw = s->iw = 0;
    if (em == NULL || !s->held) return 1;
    if (x) mmoEmitPut(em, x);
    if (s->ttl) em->ttl = 1;
    return 2;
}

static int mmoSlot(robj *key) {
    if (!server.cluster_enabled) return -1;
    robj *d = getDecodedObject(key);
    int slot = (int)keyHashSlot(objectGetVal(d), (int)sdslen(objectGetVal(d)));
    decrRefCount(d);
    return slot;
}

/* Who gets the state that this node sends after a change of the log of a key: the AOF and, in a slot migration, the target.
 * With mmo.emit_local also the plain replicas, and not the peers. */
static int mmoEmitTarget(void) {
    return PROPAGATE_AOF | (mmo.emit_local ? PROPAGATE_MM_LOCAL | PROPAGATE_SLOT_EXPORT : PROPAGATE_REPL);
}

/* Send a write of a key that a frame or a rewind made (mmoEmitTarget()). */
static void mmoPropagate(int dbid, robj **argv, int argc) {
    alsoPropagate(dbid, argv, argc, mmoEmitTarget(), mmoSlot(argv[1]));
    for (int i = 0; i < argc; i++) decrRefCount(argv[i]);
}

static void mmoPutU8(sds *s, uint8_t v) {
    *s = sdscatlen(*s, &v, 1);
}

static void mmoPutU32(sds *s, uint32_t v) {
    uint32_t be = htonl(v);
    *s = sdscatlen(*s, &be, sizeof(be));
}

static void mmoPutU64(sds *s, uint64_t v) {
    uint64_t be = htonu64(v);
    *s = sdscatlen(*s, &be, sizeof(be));
}

static void mmoPutStr(sds *s, const char *p, size_t len) {
    mmoPutU32(s, (uint32_t)len);
    *s = sdscatlen(*s, p, len);
}

static void mmoPutOptStr(sds *s, sds p) {
    if (p == NULL) {
        mmoPutU32(s, UINT32_MAX);
        return;
    }
    mmoPutStr(s, p, sdslen(p));
}

static char *mmoW32(char *p, uint32_t v) {
    uint32_t be = htonl(v);
    memcpy(p, &be, sizeof(be));
    return p + sizeof(be);
}

static char *mmoW64(char *p, uint64_t v) {
    uint64_t be = htonu64(v);
    memcpy(p, &be, sizeof(be));
    return p + sizeof(be);
}

static char *mmoWStr(char *p, const char *v, size_t len) {
    p = mmoW32(p, (uint32_t)len);
    memcpy(p, v, len);
    return p + len;
}

static char *mmoWOptStr(char *p, sds v) {
    return v ? mmoWStr(p, v, sdslen(v)) : mmoW32(p, UINT32_MAX);
}

/* mmoEncodeEntry() for an entry with packed arguments, with the same bytes: the size first, then one copy of each field
 * into the buffer, with no argv. The OPSPUT of a rewind of a long log encodes each entry of it, and the argv of each
 * entry with its allocations was most of the cost. kname: the name of the key. */
static void mmoEncodePacked(sds *s, sds kname, const mmoEntry *en) {
    const char *name = mmo_cmd_names[en->cmd];
    size_t nlen = strlen(name), klen = sdslen(kname), size = 0;
    uint32_t argc = 2;
    const char *a = en->args, *end = en->args + sdslen(en->args);
    while (a < end) {
        uint64_t l = (unsigned char)*a++;
        if (l == 255) {
            memcpy(&l, a, sizeof(l));
            a += sizeof(l);
        }
        size += 4 + l;
        a += l;
        argc++;
    }
    size += 8 + 4 + sdslen(en->tb) + 1 + 4 + (en->elem ? sdslen(en->elem) : 0) + 4 + 4 + nlen + 4 + klen + 1 + 24 + 4 +
            (en->bytes ? sdslen(en->bytes) : 0) + 4 + (mmoDump(en) ? sdslen(mmoDump(en)) : 0) + 8;
    *s = sdsMakeRoomFor(*s, size);
    char *p = *s + sdslen(*s), *start = p;
    p = mmoW64(p, en->ts);
    p = mmoWStr(p, en->tb, sdslen(en->tb));
    *p++ = (char)en->kind;
    p = mmoWOptStr(p, en->elem);
    p = mmoW32(p, argc);
    p = mmoWStr(p, name, nlen);
    p = mmoWStr(p, kname, klen);
    for (a = en->args; a < end;) {
        uint64_t l = (unsigned char)*a++;
        if (l == 255) {
            memcpy(&l, a, sizeof(l));
            a += sizeof(l);
        }
        p = mmoWStr(p, a, l);
        a += l;
    }
    *p++ = (char)en->flags;
    p = mmoW64(p, mmoOldLen(en));
    p = mmoW64(p, mmoOff(en));
    p = mmoW64(p, mmoSpan(en));
    p = mmoWOptStr(p, en->bytes);
    p = mmoWOptStr(p, mmoDump(en));
    p = mmoW64(p, (uint64_t)mmoExpire(en));
    serverAssert((size_t)(p - start) == size);
    sdsIncrLen(*s, (ssize_t)size);
}

static void mmoEncodeEntry(sds *s, robj *key, const mmoEntry *en) {
    if (en->args && en->cmd < MMO_CMD_COUNT) {
        robj *k = getDecodedObject(key);
        mmoEncodePacked(s, objectGetVal(k), en);
        decrRefCount(k);
        return;
    }
    mmoPutU64(s, en->ts);
    mmoPutStr(s, en->tb, sdslen(en->tb));
    mmoPutU8(s, en->kind);
    mmoPutOptStr(s, en->elem);
    int argc;
    robj **argv = mmoEntryCmdArgv(key, en, &argc);
    mmoPutU32(s, (uint32_t)argc);
    for (int i = 0; i < argc; i++) {
        robj *a = getDecodedObject(argv[i]);
        mmoPutStr(s, objectGetVal(a), sdslen(objectGetVal(a)));
        decrRefCount(a);
    }
    mmoFreeArgv(argv, argc);
    mmoPutU8(s, en->flags);
    mmoPutU64(s, mmoOldLen(en));
    mmoPutU64(s, mmoOff(en));
    mmoPutU64(s, mmoSpan(en));
    mmoPutOptStr(s, en->bytes);
    mmoPutOptStr(s, mmoDump(en));
    mmoPutU64(s, (uint64_t)mmoExpire(en));
}

/* The start of the encoding of n entries of key. The buffer gets its size first: the OPSPUT of a rewind of a long log has
 * megabytes, and an sds that grows in steps of 1 MB copied all of it again at each step. */
static sds mmoEncodeEntriesHead(robj *key, mmoEntry **e, size_t n) {
    int version = MMO_ENC_VERSION;
    size_t size = 5, klen = stringObjectLen(key);
    for (size_t i = 0; i < n; i++) {
        const mmoEntry *en = e[i];
        if (en->flags & MMO_HLLRUN) version = MMO_ENC_VERSION_HLLRUN;
        size += 96 + klen + sdslen(en->tb) + (en->elem ? sdslen(en->elem) : 0) + (en->args ? sdslen(en->args) + 64 : LONG_STR_SIZE) +
                (en->bytes ? sdslen(en->bytes) : 0) + (mmoDump(en) ? sdslen(mmoDump(en)) : 0);
    }
    sds s = sdsMakeRoomForNonGreedy(sdsempty(), size);
    mmoPutU8(&s, version);
    mmoPutU32(&s, (uint32_t)n);
    return s;
}

/* Encode n entries of key (mmoDecodeEntries()). */
static sds mmoEncodeEntries(robj *key, mmoEntry **e, size_t n) {
    sds s = mmoEncodeEntriesHead(key, e, n);
    for (size_t i = 0; i < n; i++) mmoEncodeEntry(&s, key, e[i]);
    return s;
}

typedef struct mmoReader {
    const char *p, *end;
    int ok;
} mmoReader;

static uint64_t mmoGet(mmoReader *r, int n) {
    if (!r->ok || r->end - r->p < n) {
        r->ok = 0;
        return 0;
    }
    uint64_t v = 0;
    for (int i = 0; i < n; i++) v = (v << 8) | (unsigned char)r->p[i];
    r->p += n;
    return v;
}

static sds mmoGetStr(mmoReader *r, int optional) {
    uint32_t len = (uint32_t)mmoGet(r, 4);
    if (!r->ok) return NULL;
    if (len == UINT32_MAX && optional) return NULL;
    if ((uint64_t)(r->end - r->p) < len) {
        r->ok = 0;
        return NULL;
    }
    sds s = sdsnewlen(r->p, len);
    r->p += len;
    return s;
}

/* Decode one entry and check it. Its clock is not above MVCC_CLOCK_MAX. The undo bytes of a string range must be in the
 * old value. A write past the end of the old value (SETRANGE, SETBIT, BITFIELD) has no undo bytes, and its offset is
 * after the old length. */
static mmoEntry *mmoDecodeEntry(mmoReader *r) {
    uint64_t ts = mmoGet(r, 8);
    sds tb = mmoGetStr(r, 0);
    mmoEntry *en = mmoEntryAlloc((uint8_t)mmoGet(r, 1));
    en->ts = ts;
    en->elem = mmoGetStr(r, 1);
    uint32_t argc = (uint32_t)mmoGet(r, 4);
    robj **argv = NULL;
    int got = 0;
    if (r->ok && argc >= 2 && argc <= (uint32_t)(r->end - r->p) / 4) {
        argv = zmalloc(sizeof(robj *) * argc);
        for (uint32_t i = 0; i < argc && r->ok; i++) {
            sds a = mmoGetStr(r, 0);
            if (a == NULL) break;
            argv[got++] = createObject(OBJ_STRING, a);
        }
    } else {
        r->ok = 0;
    }
    en->flags = (uint8_t)mmoGet(r, 1);
    uint64_t old_len = mmoGet(r, 8), off = mmoGet(r, 8), span = mmoGet(r, 8);
    en->bytes = mmoGetStr(r, 1);
    sds dump = mmoGetStr(r, 1);
    long long expire = (long long)mmoGet(r, 8);
    if (tb) en->tb = mmoTbGet(tb, sdslen(tb));
    sdsfree(tb);
    if (old_len || off || span || dump || expire != -1) {
        mmoUndoExt *x = mmoExt(en);
        x->old_len = old_len;
        x->off = off;
        x->span = span;
        x->dump = dump;
        x->expire = expire;
    }
    sds elem = NULL;
    int kind = r->ok && en->tb && got == (int)argc ? mmoInnerKind(argv, got, &elem) : -1;
    if (kind >= 0 && mmoEntrySetCommand(en, argv, got) != C_OK) kind = -1;
    for (int i = 0; i < got; i++) decrRefCount(argv[i]);
    zfree(argv);
    int valid = r->ok && en->ts <= MVCC_CLOCK_MAX && kind == en->kind && (kind == MMO_STRING ? en->elem == NULL : (en->elem && elem && sdscmp(en->elem, elem) == 0));
    if ((en->flags & MMO_EXPIRED) && mmoDump(en) == NULL) valid = 0;
    if ((en->flags & MMO_CHANGED) && (en->flags & MMO_EXISTED) && !(en->flags & (MMO_DELTA | MMO_HLLRUN)) && en->bytes == NULL) valid = 0;
    if ((en->flags & MMO_HLLRUN) && !mmoPlainHll(en)) valid = 0;
    if (mmoFieldExpired(en) && (en->bytes == NULL || (en->flags & (MMO_EXISTED | MMO_DELTA)))) valid = 0;
    if ((en->flags & MMO_DELTA) && (!en->additive || !(en->flags & MMO_EXISTED))) valid = 0;
    if (en->kind == MMO_STRING && en->bytes && sdslen(en->bytes) && !(en->flags & MMO_FULL) &&
        (mmoOff(en) > mmoOldLen(en) || sdslen(en->bytes) > mmoOldLen(en) - mmoOff(en)))
        valid = 0;
    if (en->kind == MMO_ZSET && en->bytes && sdslen(en->bytes) != sizeof(double)) valid = 0;
    sdsfree(elem);
    if (!valid) {
        r->ok = 0;
        mmoEntryFree(en);
        return NULL;
    }
    return en;
}

/* Return 1 if each entry of a run of HyperLogLog writes without a value comes after another entry of a run. */
static int mmoHllRunsValid(mmoEntry **e, size_t n) {
    for (size_t i = 0; i < n; i++)
        if ((e[i]->flags & MMO_HLLRUN) && (i == 0 || !mmoPlainHll(e[i - 1]))) return 0;
    return 1;
}

static void mmoFreeEntries(mmoEntry **e, size_t n) {
    for (size_t i = 0; i < n; i++) mmoEntryFree(e[i]);
    zfree(e);
}

/* Decode a list of entries. A full log (full) must also have valid runs of HyperLogLog writes (mmoHllRunsValid()).
 * Return the entries in clock order, or NULL with *n 0 if the buffer is not valid. */
static mmoEntry **mmoDecodeEntries(const char *buf, size_t len, size_t *n, int full) {
    mmoReader r = {buf, buf + len, 1};
    *n = 0;
    uint64_t version = mmoGet(&r, 1);
    if (version != 1 && version != MMO_ENC_VERSION && version != MMO_ENC_VERSION_HLLRUN) return NULL;
    uint32_t count = (uint32_t)mmoGet(&r, 4);
    if (!r.ok || count > len) return NULL;
    mmoEntry **e = zmalloc(sizeof(mmoEntry *) * (count ? count : 1));
    size_t got = 0;
    for (uint32_t i = 0; i < count; i++) {
        mmoEntry *en = mmoDecodeEntry(&r);
        if (en && (en->flags & MMO_HLLRUN) && version != MMO_ENC_VERSION_HLLRUN) {
            mmoEntryFree(en);
            en = NULL;
        }
        if (en == NULL || (got && mmoEntryCmp(e[got - 1], en) >= 0)) {
            mmoEntryFree(en);
            for (size_t j = 0; j < got; j++) mmoEntryFree(e[j]);
            zfree(e);
            return NULL;
        }
        e[got++] = en;
        replicationMMMergeYield(1);
    }
    if (r.p != r.end || (full && !mmoHllRunsValid(e, got))) {
        mmoFreeEntries(e, got);
        return NULL;
    }
    *n = got;
    return e;
}

/* An item of the log state of a key (MVCCSTATE OPS or OPSPUT) for the AOF and the replicas. It has the slot of the key,
 * so the target of a slot export gets it in order with the writes of the key. */
static void mmoEmitState(mmoKey *k, const char *item, mmoEntry **e, size_t n) {
    sds mk = mmoComposeKeyObj(k->dbid, k->key);
    robj *rec[4] = {createStringObject("MVCCSTATE", 9), createStringObject(item, strlen(item)), createObject(OBJ_STRING, mk),
                    createObject(OBJ_STRING, n ? mmoEncodeEntries(k->key, e, n) : sdsempty())};
    alsoPropagate(-1, rec, 4, mmoEmitTarget(), mmoSlot(k->key));
    for (int i = 0; i < 4; i++) decrRefCount(rec[i]);
}

/* The full log of a key (MVCCSTATE OPS), and its GC mark (OPSMARK): the full key that goes before it holds the writes of
 * the entries that the GC removed, and the receiver (a slot export, a replica) loses its own copies of these entries. */
static void mmoEmitFullLog(mmoKey *k) {
    mmoEntry **e = mmoKeyArray(k);
    mmoEmitState(k, "OPS", e, k->n);
    zfree(e);
    sds mk = mmoComposeKeyObj(k->dbid, k->key);
    uint64_t mark = mmOpsGcMark(mk, sdslen(mk));
    if (mark == 0) {
        sdsfree(mk);
        return;
    }
    robj *rec[4] = {createStringObject("MVCCSTATE", 9), createStringObject("OPSMARK", 7), createObject(OBJ_STRING, mk),
                    createStringObjectFromLongLong((long long)mark)};
    alsoPropagate(-1, rec, 4, mmoEmitTarget(), mmoSlot(k->key));
    for (int i = 0; i < 4; i++) decrRefCount(rec[i]);
}

/* The value of a string key after a rewind (MVCCSTATE OPSVAL): the target keeps its log and the TTL of the key. */
static void mmoEmitValue(mmoKey *k, robj *o) {
    robj *dec = getDecodedObject(o);
    robj *rec[4] = {createStringObject("MVCCSTATE", 9), createStringObject("OPSVAL", 6),
                    createObject(OBJ_STRING, mmoComposeKeyObj(k->dbid, k->key)), createStringObject(objectGetVal(dec), sdslen(objectGetVal(dec)))};
    alsoPropagate(-1, rec, 4, mmoEmitTarget(), mmoSlot(k->key));
    for (int i = 0; i < 4; i++) decrRefCount(rec[i]);
    decrRefCount(dec);
}

/* The TTL of a key after a rewind that applied INCREX again, or after the clock of a TTL write gave the key its TTL
 * again (MVCCSTATE OPSTTL, -1 is no TTL). */
static void mmoEmitTtl(mmoKey *k) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    long long when = dbFind(db, objectGetVal(k->key)) ? getExpire(db, k->key) : -1;
    robj *rec[4] = {createStringObject("MVCCSTATE", 9), createStringObject("OPSTTL", 6),
                    createObject(OBJ_STRING, mmoComposeKeyObj(k->dbid, k->key)), createStringObjectFromLongLong(when)};
    alsoPropagate(-1, rec, 4, mmoEmitTarget(), mmoSlot(k->key));
    for (int i = 0; i < 4; i++) decrRefCount(rec[i]);
}

static void mmoEmitFullKey(mmoKey *k) {
    int argc;
    robj **argv = replicationMMFullKeyArgv(k->dbid, k->key, &argc);
    alsoPropagate(k->dbid, argv, argc, PROPAGATE_AOF | PROPAGATE_REPL, mmoSlot(k->key));
    for (int i = 0; i < argc; i++) decrRefCount(argv[i]);
    zfree(argv);
}

static void mmoEmitElement(mmoKey *k, int kind, sds elem) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    robj *e = createStringObject(elem, sdslen(elem));
    incrRefCount(k->key);
    if (kind == MMO_HASH) {
        unsigned char *vstr = NULL;
        unsigned int vlen = 0;
        long long vll = 0, expiry = EXPIRY_NONE;
        server.mm_field_expire_hold++;
        int found = o && o->type == OBJ_HASH && hashTypeGetValue(o, elem, &vstr, &vlen, &vll, &expiry) == C_OK;
        server.mm_field_expire_hold--;
        robj *v = found ? (vstr ? createStringObject((char *)vstr, vlen) : createStringObjectFromLongLong(vll)) : NULL;
        if (found && expiry != EXPIRY_NONE) {
            robj *argv[8] = {createStringObject("HSETEX", 6), k->key, createStringObject("PXAT", 4), createStringObjectFromLongLong(expiry),
                             createStringObject("FIELDS", 6), createStringObjectFromLongLong(1), e, v};
            mmoPropagate(k->dbid, argv, 8);
        } else if (found) {
            robj *argv[4] = {createStringObject("HSET", 4), k->key, e, v};
            mmoPropagate(k->dbid, argv, 4);
        } else {
            robj *argv[3] = {createStringObject("HDEL", 4), k->key, e};
            mmoPropagate(k->dbid, argv, 3);
        }
    } else {
        double score;
        if (o && o->type == OBJ_ZSET && zsetScore(o, elem, &score) == C_OK) {
            char buf[128];
            int len = snprintf(buf, sizeof(buf), "%.17g", score);
            robj *argv[4] = {createStringObject("ZADD", 4), k->key, createStringObject(buf, len), e};
            mmoPropagate(k->dbid, argv, 4);
        } else {
            robj *argv[3] = {createStringObject("ZREM", 4), k->key, e};
            mmoPropagate(k->dbid, argv, 3);
        }
    }
}

static void mmoEmitRange(mmoKey *k, sds s, uint64_t lo, uint64_t hi) {
    if (lo > sdslen(s)) lo = sdslen(s);
    if (hi > sdslen(s)) hi = sdslen(s);
    if (hi <= lo) return;
    incrRefCount(k->key);
    robj *argv[4] = {createStringObject("SETRANGE", 8), k->key, createStringObjectFromLongLong((long long)lo), createStringObject(s + lo, hi - lo)};
    mmoPropagate(k->dbid, argv, 4);
}

/* The bytes of a large string that the rewind changed, as SETRANGE with the current bytes: the range of each put entry,
 * and the bytes after the shortest old length of the put entries (an undo cuts the string, a write makes it longer
 * again). A rewind without counters and HyperLogLog writes never makes the string shorter. */
static void mmoEmitRanges(mmoKey *k, mmoEmit *em) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    if (o == NULL || o->type != OBJ_STRING) {
        mmoEmitFullKey(k);
        return;
    }
    robj *dec = getDecodedObject(o);
    sds s = objectGetVal(dec);
    uint64_t tail = sdslen(s);
    for (size_t i = 0; i < em->nputs; i++) {
        mmoEntry *en = em->puts[i];
        if (en->kind != MMO_STRING || !(en->flags & MMO_CHANGED)) continue;
        uint64_t off = mmoOff(en), end = off + mmoSpan(en);
        if (mmoOldLen(en) < tail) tail = mmoOldLen(en);
        if (off < tail) mmoEmitRange(k, s, off, end < tail ? end : tail);
    }
    mmoEmitRange(k, s, tail, sdslen(s));
    decrRefCount(dec);
}

static uint64_t mmoCheckMix(uint64_t h, uint64_t v) {
    h = (h ^ v) * 0x9E3779B97F4A7C15ULL;
    return h ^ (h >> 29);
}

static uint64_t mmoCheckBytes(uint64_t h, const char *p, size_t len) {
    h = mmoCheckMix(h, len);
    for (size_t j = 0; j < len; j += 8) {
        uint64_t v = 0;
        for (size_t b = j; b < j + 8 && b < len; b++) v = (v << 8) | (unsigned char)p[b];
        h = mmoCheckMix(h, v);
    }
    return h;
}

/* Add an entry of a direct rewind to its check (MVCCSTATE OPSREWIND): its clock, its command and arguments, and its
 * new undo record. The undo bytes are the bytes of the value before each write, so an equal check also means an equal
 * value in the ranges of the writes. */
static uint64_t mmoCheckEntry(uint64_t h, const mmoEntry *en) {
    h = mmoCheckMix(h, en->ts);
    h = mmoCheckMix(h, ((uint64_t)en->flags << 32) | sdslen(en->tb));
    h = mmoCheckBytes(h, mmo_cmd_names[en->cmd], strlen(mmo_cmd_names[en->cmd]));
    h = mmoCheckMix(h, mmoOldLen(en));
    h = mmoCheckMix(h, mmoOff(en) ^ (mmoSpan(en) << 32));
    h = mmoCheckBytes(h, en->args, sdslen(en->args));
    return en->bytes ? mmoCheckBytes(h, en->bytes, sdslen(en->bytes)) : mmoCheckMix(h, UINT64_MAX);
}

/* Return 1 if the result of a direct rewind can go out as MVCCSTATE OPSREWIND: the records of a rewind go only to the
 * AOF (the replicas and the peers get the frame and do the rewind), the AOF has all of the data (not after a merge with
 * changes before the next AOF rewrite: aof_repl_offsets_suspended), and no background iteration that takes commands and
 * no slot export of the key gets them (their receivers can have another log or an older version). */
static int mmoRewindRecordOk(mmoKey *k) {
    if (server.rreplay_exec_depth == 0 || server.aof_repl_offsets_suspended || bgIteration_commandsWanted()) return 0;
    return !server.cluster_enabled || !clusterIsSlotExporting(mmoSlot(k->key));
}

/* The result of a direct rewind (mmoRewindDirect()) for the AOF, in a size that does not depend on the length of the
 * log: MVCCSTATE OPSREWIND <mvcc-key> <late entries> <newer> <check>, with the late entries of the rewind (one, or the
 * late entries of a batch of the key) and the number of entries of the log after the oldest of them. The AOF load has
 * the same log and value before it, so it does the same rewind (mmOpsRewindReplay()) and gets the same value and log.
 * Before, the records had the changed bytes of the value and the new undo record of each newer entry (OPSPUT): 14 MB and
 * 20 ms for 100000 newer entries. */
static void mmoEmitRewind(mmoKey *k, mmoEmit *em) {
    char buf[LONG_STR_SIZE];
    int blen = ull2string(buf, sizeof(buf), (unsigned long long)em->check);
    robj *rec[6] = {createStringObject("MVCCSTATE", 9),
                    createStringObject("OPSREWIND", 9),
                    createObject(OBJ_STRING, mmoComposeKeyObj(k->dbid, k->key)),
                    createObject(OBJ_STRING, mmoEncodeEntries(k->key, em->puts, em->nlate)),
                    createStringObjectFromLongLong((long long)(em->nputs - em->nlate)),
                    createStringObject(buf, blen)};
    alsoPropagate(-1, rec, 6, PROPAGATE_AOF, mmoSlot(k->key));
    for (int i = 0; i < 6; i++) decrRefCount(rec[i]);
    mmo.rewind_records++;
}

/* Send the result of a change of the log of a key that is not an append of one entry at its end:
 * - a direct rewind of plain string writes: the late entries and a check of the result (OPSREWIND, mmoEmitRewind())
 * - a key-level change, or a string key that does not exist after the rewind: the full key, and the full log (OPS),
 *   because a write of the full key drops the log of the key where it is applied
 * - a small string, or a string with a full undo record: its value (OPSVAL, the log stays). A rewind of the partial
 *   writes of a string does not change the TTL of the key: a write after the TTL expired the key in both orders.
 * - a large string: the changed bytes (SETRANGE)
 * - elements: the targets of the put entries
 * - the TTL of the key (OPSTTL) after a run applied INCREX again or the clock of a TTL write gave the key its TTL again
 *   (mmoSeqEnd())
 * Then the put entries (MVCCSTATE OPSPUT). */
static void mmoEmitChange(mmoKey *k, mmoEmit *em) {
    if (em->key_level) mmo.key_rewinds++;
    if (!mmReplayPropagateWanted()) {
        mmo.emits_skipped++;
        return;
    }
    if (em->direct && mmoRewindRecordOk(k)) {
        mmoEmitRewind(k, em);
        return;
    }
    if (em->key_level) {
        mmoEmitFullKey(k);
        mmoEmitFullLog(k);
        return;
    }
    if (em->nputs == 0) return;
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    int strings = 0;
    for (size_t i = 0; i < em->nputs; i++) strings |= em->puts[i]->kind == MMO_STRING;
    if (strings && (o == NULL || o->type != OBJ_STRING)) {
        mmoEmitFullKey(k);
        mmoEmitFullLog(k);
        return;
    }
    if (strings && (em->any_full || stringObjectLen(o) <= MMO_SMALL_STRING))
        mmoEmitValue(k, o);
    else if (strings)
        mmoEmitRanges(k, em);
    for (size_t i = 0; i < em->nputs; i++) {
        mmoEntry *en = em->puts[i];
        if (en->kind == MMO_STRING) continue;
        int seen = 0;
        for (size_t j = 0; j < i && !seen; j++) seen = mmoSameTarget(em->puts[j], en->kind, en->elem);
        if (!seen) mmoEmitElement(k, en->kind, en->elem);
    }
    if (em->ttl) mmoEmitTtl(k);
    mmoEmitState(k, "OPSPUT", em->puts, em->nputs);
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* The newest entry that is a barrier "which" of k (after mmoBarrier()), or NULL. */
static mmoEntry *mmoBarrierEntry(mmoKey *k, int which) {
    int b = mmoBarIdx(which);
    if (k->bar_tb[b] == NULL) return NULL;
    for (size_t i = mmoUpper(k, k->bar_ts[b], k->bar_tb[b]); i > 0; i--) {
        mmoEntry *en = mmoAt(k, i - 1);
        if (mmoClockCmp(en->ts, en->tb, k->bar_ts[b], k->bar_tb[b]) != 0) break;
        if (mmoIsBarrierEntry(which, en)) return en;
    }
    return NULL;
}

/* Return 1 if a key TTL of the clock order after the clock (ts, tb) that a newer TTL write replaced ends before the
 * entry with clock newest and before that TTL write: the key TTL just before the first TTL write that is newer than
 * (ts, tb) (else the TTL of the TTL write before (ts, tb)), or the TTL of a TTL write before the next one
 * (replicationMMTtlWritesAfter()). The runs from (ts, tb) can then
 * expire the key at an entry where the current TTL of the key does not (mmoSeqBegin(), mmoSeqCross()). */
static int mmoTtlHistoryEnds(mmoKey *k, uint64_t ts, const char *tb, uint64_t newest) {
    mmTtlWrite *w;
    int n = replicationMMTtlWritesAfter(k->dbid, k->key, ts, tb, &w);
    long long start = -1;
    if (n && w[0].has_before) {
        start = w[0].before;
    } else if (n) {
        uint64_t wts;
        sds wtb = NULL;
        if (!replicationMMTtlWriteBefore(k->dbid, k->key, ts, tb, &wts, &wtb, &start)) start = -1;
        sdsfree(wtb);
    }
    int hit = 0;
    for (int i = -1; i + 1 < n && !hit; i++) {
        long long ttl = i < 0 ? start : w[i].expire;
        uint64_t end = w[i + 1].ts < newest ? w[i + 1].ts : newest;
        hit = ttl >= 0 && ttl < (long long)(end / 1000);
    }
    replicationMMTtlWritesFree(w, n);
    return hit;
}

/* Return 1 if the entries from pos to the end of the log (the entries newer than ts and tb) can be undone and applied
 * again for one target only, without the other targets of the key: the key exists with the type of the target, no such
 * entry made the key, expired it or failed (the barrier MMO_KBAR is not newer than ts), and the TTL of the key is after
 * all of them or comes from a TTL write that is newer than all of them (mmoRun() does not expire the key for it). An old
 * entry (mmoFresh()) does not count: it is removed. */
static int mmoTailIsLocal(mmoKey *k, size_t pos, int kind, uint64_t ts, const char *tb) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    int type = kind == MMO_STRING ? OBJ_STRING : (kind == MMO_HASH ? OBJ_HASH : OBJ_ZSET);
    if (o == NULL || o->type != type) return 0;
    for (;;) {
        mmoBarrier(k, MMO_KBAR);
        if (k->bar_tb[2] == NULL || mmoClockCmp(k->bar_ts[2], k->bar_tb[2], ts, tb) <= 0) break;
        mmoEntry *b = mmoBarrierEntry(k, MMO_KBAR);
        if (b == NULL || mmoFresh(k, b)) return 0;
        mmoFreeAt(k, mmoPosOf(k, b));
    }
    const mmoEntry *last = pos < k->n ? mmoAt(k, k->n - 1) : NULL;
    uint64_t newest = last ? last->ts : ts;
    const char *newest_tb = last ? last->tb : tb;
    if (mmoTtlHistoryEnds(k, ts, tb, newest)) return 0;
    long long when = getExpire(db, k->key);
    if (when == -1 || when >= (long long)(newest / 1000)) return 1;
    uint64_t wts;
    sds wtb = NULL;
    long long wexp;
    int after = replicationMMTtlWriteAfter(k->dbid, k->key, newest, newest_tb, &wts, &wtb, &wexp);
    sdsfree(wtb);
    return after;
}

/* After the undo of entries of a run of HyperLogLog writes without a value: set the value before them, from the run in
 * the log (mmoHllBefore()). ts is the clock of the oldest undone entry. */
static void mmoHllSetBefore(mmoKey *k, uint64_t ts) {
    sds v = mmoHllBefore(k, k->n);
    if (v == NULL) return;
    mmoCtx ctx;
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    mmoBegin(&ctx, ts);
    robj *val = createObject(OBJ_STRING, v);
    if (dbFind(db, objectGetVal(k->key)))
        setKey(NULL, db, k->key, &val, SETKEY_KEEPTTL | SETKEY_ALREADY_EXIST | SETKEY_NO_SIGNAL);
    else
        dbAdd(db, k->key, &val);
    signalModifiedKey(NULL, db, k->key);
    mmoEnd(&ctx);
}

/* Add sum to the counter target of en (a string, or the field of a hash) with one INCRBY or HINCRBY at the clock ts. */
static void mmoAddToCounter(mmoKey *k, const mmoEntry *en, long long sum, uint64_t ts) {
    mmoCtx ctx;
    mmoBegin(&ctx, ts);
    incrRefCount(k->key);
    if (en->kind == MMO_HASH) {
        robj *argv[4] = {createStringObject("HINCRBY", 7), k->key, createStringObject(en->elem, sdslen(en->elem)),
                         createStringObjectFromLongLong(sum)};
        mmoCallArgs(k->dbid, argv, 4);
    } else {
        robj *argv[3] = {createStringObject("INCRBY", 6), k->key, createStringObjectFromLongLong(sum)};
        mmoCallArgs(k->dbid, argv, 3);
        signalModifiedKey(NULL, createDatabaseIfNeeded(k->dbid), k->key);
    }
    mmoEnd(&ctx);
}

/* A run of counter writes of one target that mmoUndoTail() undoes with one command: the sum of their deltas. As for
 * mmoUndo(), a hash field keeps its TTL also when the TTL is over at the time of the entries. */
typedef struct mmoUndoRun {
    const mmoEntry *first;
    long long sum;
    uint64_t ts;
    size_t n;
} mmoUndoRun;

static void mmoUndoRunFlush(mmoKey *k, mmoUndoRun *r) {
    if (r->n) {
        server.mm_field_expire_hold += r->first->kind == MMO_HASH;
        mmoAddToCounter(k, r->first, -r->sum, r->ts);
        server.mm_field_expire_hold -= r->first->kind == MMO_HASH;
    }
    if (r->n > 1) mmo.summed += r->n;
    mmo.undone += r->n;
    r->n = 0;
}

/* Undo en as a part of the run r if en is a counter write that changed an existing value of the target of the run (or
 * starts a run). Return 0 if en is not such a write: the caller undoes it alone, after mmoUndoRunFlush(). */
static int mmoUndoRunAdd(mmoKey *k, mmoUndoRun *r, mmoEntry *en) {
    if (!mmoPlain(en) || !(en->flags & MMO_CHANGED)) return 0;
    long long sum = 0;
    if (r->n && (!mmoSameTarget(r->first, en->kind, en->elem) || __builtin_add_overflow(r->sum, en->delta, &sum)))
        mmoUndoRunFlush(k, r);
    if (r->n == 0) {
        r->first = en;
        r->sum = en->delta;
    } else {
        r->sum = sum;
    }
    r->ts = en->ts;
    r->n++;
    return 1;
}

/* Undo en (the newest entry not undone yet of its target) and add it to out. An entry whose target got a newer full
 * write is removed without undo. */
static void mmoUndoOne(mmoKey *k, mmoEntry *en, mmoUndoRun *run, mmoEntry ***out, size_t *cnt, size_t *cap) {
    if (!mmoFresh(k, en)) {
        mmoEntryFree(en);
        return;
    }
    if (!mmoUndoRunAdd(k, run, en)) {
        mmoUndoRunFlush(k, run);
        mmoUndo(k, en);
    }
    if (*cnt == *cap) {
        *cap = *cap ? *cap * 2 : 16;
        *out = zrealloc(*out, sizeof(mmoEntry *) * *cap);
    }
    (*out)[(*cnt)++] = en;
    replicationMMMergeYield(1);
}

static void mmoReverse(mmoEntry **e, size_t n) {
    for (size_t i = 0; i < n / 2; i++) {
        mmoEntry *t = e[i];
        e[i] = e[n - 1 - i];
        e[n - 1 - i] = t;
    }
}

/* Undo the entries of k from pos to the end, newest first: all of them (key level), or only those of the targets in
 * elems (kind). The entries of elements come from the lists of their elements, so the cost does not depend on the
 * entries of the other elements. An entry whose target got a newer full write is removed without undo. Return the
 * undone entries, removed from the log (*n): in clock order, or at element level in clock order for each element (the
 * elements do not depend on each other, so mmoRedo() can apply them in this order). */
static mmoEntry **mmoUndoTail(mmoKey *k, size_t pos, int key_level, int kind, sds *elems, int nelems, size_t *n) {
    mmoEntry **out = NULL;
    size_t cnt = 0, cap = 0;
    mmoUndoRun run = {0};
    if (key_level || kind == MMO_STRING) {
        for (size_t i = k->n; i > pos; i--) {
            mmoEntry *en = mmoAt(k, i - 1);
            if (!key_level && !mmoSameTarget(en, kind, NULL)) continue;
            mmoRemoveAt(k, i - 1);
            mmoUndoOne(k, en, &run, &out, &cnt, &cap);
        }
        mmoUndoRunFlush(k, &run);
        if (cnt && (out[cnt - 1]->flags & MMO_HLLRUN)) mmoHllSetBefore(k, out[cnt - 1]->ts);
        mmoReverse(out, cnt);
        *n = cnt;
        return out;
    }
    mmoEntry *lim = pos ? mmoAt(k, pos - 1) : NULL;
    for (int j = 0; j < nelems; j++) {
        mmoEntry **e = NULL;
        size_t ne = mmoElemAfter(k, elems[j], lim, &e);
        size_t start = cnt;
        for (size_t i = 0; i < ne; i++) {
            if (!mmoSameTarget(e[i], kind, elems[j])) continue;
            mmoRemoveAt(k, mmoPosOf(k, e[i]));
            mmoUndoOne(k, e[i], &run, &out, &cnt, &cap);
        }
        zfree(e);
        mmoUndoRunFlush(k, &run);
        mmoReverse(out + start, cnt - start);
    }
    *n = cnt;
    return out;
}

/* Apply undone entries again, oldest first, in the runs of s. An entry that is not newer than the full write of its
 * target any more is removed. */
static void mmoRedo(mmoKey *k, mmoEntry **e, size_t n, mmoEmit *em, mmoSeq *s) {
    for (size_t i = 0; i < n; i++) {
        if (!mmoFresh(k, e[i])) {
            mmoEntryFree(e[i]);
            continue;
        }
        mmoRun(k, e[i], s);
        mmoInsertSorted(k, e[i]);
        if (em) mmoEmitPut(em, e[i]);
    }
    if (n) mmo.rewinds++;
    zfree(e);
}

/* The integer value of the target of a counter write: 0 for a hash field that does not exist. Return 0 if the value is
 * not an integer. */
static int mmoCounterValue(robj *o, mmoEntry *x, long long *v) {
    if (x->kind == MMO_STRING) return getLongLongFromObject(o, v) == C_OK;
    unsigned char *vstr = NULL;
    unsigned int vlen = 0;
    long long vll = 0, expiry = EXPIRY_NONE;
    if (hashTypeGetValue(o, x->elem, &vstr, &vlen, &vll, &expiry) != C_OK) {
        *v = 0;
        return 1;
    }
    if (vstr == NULL) {
        *v = vll;
        return 1;
    }
    return string2ll((char *)vstr, vlen, v);
}

/* Return 1 if a counter write older than the end of the log gives the result of the clock order when it is added to the
 * current value: all newer entries of the key are counter writes that changed an existing value (they are newer than
 * the barrier k->bar; an entry after the TTL of the key expired it, so it is a barrier), and no order of the writes can
 * overflow (k->abs_sum: the sum of the deltas of the log). */
static int mmoCommutes(mmoKey *k, mmoEntry *x) {
    if (!x->additive || k->n == 0) return 0;
    mmoBarrier(k, MMO_BAR);
    if (k->bar_tb[0] && mmoClockCmp(x->ts, x->tb, k->bar_ts[0], k->bar_tb[0]) <= 0) return 0;
    robj *o = dbFind(createDatabaseIfNeeded(k->dbid), objectGetVal(k->key));
    if (o == NULL || o->type != (x->kind == MMO_STRING ? OBJ_STRING : OBJ_HASH)) return 0;
    long long v;
    if (!mmoCounterValue(o, x, &v)) return 0;
    return mmoSatAdd(mmoSatAdd(mmoAbs(v), mmoAbs(x->delta)), k->abs_sum) <= (uint64_t)LLONG_MAX;
}

/* Set the old length of the record of a range write that ran out of clock order to the length before it in clock order.
 * The bytes of its range after that length were not in the string: a write there made the string longer. */
static void mmoRangeFix(mmoKey *k, mmoEntry *en, uint64_t old_len) {
    mmoUndoExt *x = mmoExt(en);
    uint64_t keep = x->off < old_len ? old_len - x->off : 0;
    if (keep > x->span) keep = x->span;
    x->old_len = old_len;
    if (!(en->flags & MMO_CHANGED) && x->span && x->off + x->span > old_len) {
        robj *o = dbFind(createDatabaseIfNeeded(k->dbid), objectGetVal(k->key));
        robj *dec = getDecodedObject(o);
        sdsfree(en->bytes);
        en->bytes = sdsnewlen((char *)objectGetVal(dec) + x->off, keep);
        decrRefCount(dec);
        en->flags |= MMO_CHANGED;
    }
    if (en->bytes && sdslen(en->bytes) > keep) sdssubstr(en->bytes, 0, keep);
}

/* Return 1 if the range write x (mmoRangeEntry()) at index pos of the log (pos < k->n) can run on the current value:
 * the key is a string, and all newer entries are range writes (they are newer than the barrier MMO_RBAR), or range
 * writes and APPEND writes (MMO_SBAR) when x does not make the string longer than the old length of the first newer
 * entry. Then no APPEND gets another offset, and the bytes of an APPEND do not depend on the value, so the APPEND
 * entries stay. The range of x is [*lo, *lo + *span).
 * The TTL of the key does not count: no newer entry expired the key, so in clock order no TTL before them was there, and
 * a TTL before them now comes from a newer write. x and the entries that run again do not expire the key. */
static int mmoRangeCommutes(mmoKey *k, mmoEntry *x, size_t pos, uint64_t *lo, uint64_t *span) {
    if (x->kind != MMO_STRING || (x->cmd != MMO_CMD_SETRANGE && x->cmd != MMO_CMD_SETBIT && x->cmd != MMO_CMD_BITFIELD)) return 0;
    if (!mmoAfterBarrier(k, MMO_SBAR, x)) return 0;
    int mixed = !mmoAfterBarrier(k, MMO_RBAR, x);
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    if (o == NULL || o->type != OBJ_STRING) return 0;
    int argc;
    robj **argv = mmoEntryCmdArgv(k->key, x, &argc);
    int ok = mmoStringRange(x, argv, argc, stringObjectLen(o), lo, span);
    mmoFreeArgv(argv, argc);
    return ok && (!mixed || *lo + *span <= mmoOldLen(mmoAt(k, pos)));
}

/* Apply a range write x that mmoRangeCommutes() accepts at index pos of the log. The newer entries that write bytes of
 * its range (and the newer entries that write bytes of those) are undone in their ranges, x runs, and they run again.
 * The other newer entries stay: their old length becomes at least the end of x. An APPEND entry is not in the closure:
 * x and the entries before it end before its offset. The length before x is the old length of the entry at pos. Only the entries that write the same bytes run again: the other newer entries cost one compare
 * each. All nodes (also a replica and the AOF load, which get MMOP) do the same steps on the same log. */
static void mmoRangeApply(mmoKey *k, mmoEntry *x, size_t pos, uint64_t lo, uint64_t span) {
    uint64_t len_at = mmoOldLen(mmoAt(k, pos)), end = span ? lo + span : 0, hl = lo, hh = lo + span;
    mmoEntry **o = NULL;
    uint64_t *prev = NULL;
    size_t no = 0, cap = 0;
    size_t j, off;
    mmoLocate(k, pos, &j, &off);
    for (; j < k->nb; j++, off = 0) {
        mmo.scanned += k->b[j]->n - off;
        for (size_t i = off; i < k->b[j]->n; i++) {
            mmoEntry *en = k->b[j]->e[i];
            uint64_t a = en->x->off, b = a + en->x->span;
            if (span && b > a && a < hh && hl < b) {
                if (no == cap) {
                    cap = cap ? cap * 2 : 8;
                    o = zrealloc(o, sizeof(mmoEntry *) * cap);
                    prev = zrealloc(prev, sizeof(uint64_t) * cap);
                }
                o[no] = en;
                prev[no++] = en->x->old_len;
                if (a < hl) hl = a;
                if (b > hh) hh = b;
            } else if (en->x->old_len < end) {
                en->x->old_len = end;
            }
        }
    }
    for (size_t i = no; i > 0; i--) {
        mmoRemoveAt(k, mmoPosOf(k, o[i - 1]));
        mmoUndoRange(k, o[i - 1]);
    }
    mmoRun(k, x, NULL);
    mmoRangeFix(k, x, len_at);
    mmoInsertSorted(k, x);
    for (size_t i = 0; i < no; i++) {
        if (!mmoFresh(k, o[i])) {
            mmoEntryFree(o[i]);
            continue;
        }
        mmoRun(k, o[i], NULL);
        mmoRangeFix(k, o[i], prev[i] > end ? prev[i] : end);
        mmoInsertSorted(k, o[i]);
    }
    zfree(o);
    zfree(prev);
    mmo.commuted++;
}

/* Return 1 if the APPEND x at index pos of the log (pos < k->n) can go in without a rewind: the key is a string, the
 * string with the packed argument of x is not longer than the limit of a string (so each write of the clock order gives
 * no error), and all newer entries are APPEND writes to the existing string (they are newer than the barrier MMO_ABAR),
 * or APPEND writes and range writes (MMO_SBAR) when each range ends before the old length of the first newer entry.
 * Then the bytes of x do not move the bytes of a range write. As for mmoRangeCommutes(), the TTL does not count. */
static int mmoAppendCommutes(mmoKey *k, mmoEntry *x, size_t pos) {
    if (x->kind != MMO_STRING || x->cmd != MMO_CMD_APPEND) return 0;
    if (!mmoAfterBarrier(k, MMO_SBAR, x)) return 0;
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    if (o == NULL || o->type != OBJ_STRING) return 0;
    if (stringObjectLen(o) + sdslen(x->args) > (uint64_t)server.proto_max_bulk_len) return 0;
    if (mmoAfterBarrier(k, MMO_ABAR, x)) return 1;
    uint64_t at = mmoOldLen(mmoAt(k, pos));
    size_t j, off;
    mmoLocate(k, pos, &j, &off);
    for (; j < k->nb; j++, off = 0) {
        mmo.scanned += k->b[j]->n - off;
        for (size_t i = off; i < k->b[j]->n; i++) {
            mmoEntry *en = k->b[j]->e[i];
            if (en->cmd != MMO_CMD_APPEND && en->x->off + en->x->span > at) return 0;
        }
    }
    return 1;
}

/* Put the bytes of an APPEND x that mmoAppendCommutes() accepts in the string at the old length of the entry at index
 * pos: this is the length before x in clock order. The newer entries get an old length that is longer by the length of
 * x, and the newer APPEND entries an offset that is longer by it. The cost is the length of the tail, with no undo and
 * no run again. */
static void mmoAppendApply(mmoKey *k, mmoEntry *x, size_t pos) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    uint64_t at = mmoOldLen(mmoAt(k, pos));
    robj *add;
    mmoUnpackArgs(x->args, &add);
    size_t n = sdslen(objectGetVal(add));
    mmoCtx ctx;
    mmoBegin(&ctx, x->ts);
    mmoEntryClearUndo(x);
    x->flags = MMO_EXISTED | MMO_CHANGED;
    mmoUndoExt *ux = mmoExt(x);
    ux->old_len = ux->off = at;
    ux->span = n;
    x->bytes = sdsempty();
    if (n) {
        int frame = mmContentRangeBegin(db, k->key, (size_t)at, SIZE_MAX);
        robj *o = dbUnshareStringValue(db, k->key, dbFind(db, objectGetVal(k->key)));
        sds s = objectGetVal(o);
        size_t len = sdslen(s);
        s = sdsMakeRoomFor(s, n);
        memmove(s + at + n, s + at, len - at);
        memcpy(s + at, objectGetVal(add), n);
        sdssetlen(s, len + n);
        s[len + n] = '\0';
        objectSetVal(o, s);
        if (frame) mmContentRangeEnd(db);
        size_t j, off;
        mmoLocate(k, pos, &j, &off);
        for (; j < k->nb; j++, off = 0) {
            mmo.scanned += k->b[j]->n - off;
            for (size_t i = off; i < k->b[j]->n; i++) {
                mmoEntry *en = k->b[j]->e[i];
                en->x->old_len += n;
                if (en->cmd == MMO_CMD_APPEND) en->x->off += n;
            }
        }
    }
    decrRefCount(add);
    signalModifiedKey(NULL, db, k->key);
    notifyKeyspaceEvent(NOTIFY_STRING, "append", k->key, k->dbid);
    server.dirty++;
    mmoEnd(&ctx);
    mmoInsertAt(k, pos, x);
    mmo.commuted++;
}

/* A plain string write for mmoRewindDirect(): APPEND, SETRANGE or SETBIT with its arguments in the packed arguments of
 * its entry (no copy). off: the offset of SETRANGE, the bit offset of SETBIT. bit: the bit value of SETBIT, -1 if it is
 * not valid (the command fails). */
typedef struct mmoPlainOp {
    mmoEntry *en;
    uint64_t off;
    const char *val;
    size_t vlen;
    int bit;
    int late;
} mmoPlainOp;

/* Read the packed arguments of an entry (mmoPackArgs()) into p and len, at most max. Return their number. */
static int mmoArgsView(sds args, const char **p, size_t *len, int max) {
    const char *s = args, *end = args + sdslen(args);
    int n = 0;
    while (s < end) {
        uint64_t l = (unsigned char)*s++;
        if (l == 255) {
            memcpy(&l, s, sizeof(l));
            s += sizeof(l);
        }
        if (n < max) {
            p[n] = s;
            len[n] = l;
        }
        n++;
        s += l;
    }
    return n;
}

/* Fill op for the entry en if mmoRewindDirect() can run it: an APPEND, or a SETRANGE or SETBIT whose range
 * mmoStringRange() accepts (a valid offset, the end not above proto-max-bulk-len). Then each run of it on an existing
 * string has the range record of mmoCaptureString(), never a full record. Return 0 if not. */
static int mmoPlainOpOf(mmoEntry *en, mmoPlainOp *op) {
    const char *p[2];
    size_t len[2];
    long long v;
    long on;
    if (en->kind != MMO_STRING || en->args == NULL) return 0;
    if (en->cmd != MMO_CMD_APPEND && en->cmd != MMO_CMD_SETRANGE && en->cmd != MMO_CMD_SETBIT) return 0;
    int n = mmoArgsView(en->args, p, len, 2);
    op->en = en;
    op->bit = -1;
    if (en->cmd == MMO_CMD_APPEND) {
        if (n != 1) return 0;
        op->off = 0;
        op->val = p[0];
        op->vlen = len[0];
        return 1;
    }
    if (n != 2 || !string2ll(p[0], len[0], &v) || v < 0) return 0;
    op->off = (uint64_t)v;
    op->val = p[1];
    op->vlen = len[1];
    uint64_t end = en->cmd == MMO_CMD_SETRANGE ? op->off + op->vlen : (op->off >> 3) + 1;
    if (end > (uint64_t)server.proto_max_bulk_len) return 0;
    if (en->cmd == MMO_CMD_SETBIT && string2l(p[1], len[1], &on) && (on & ~1) == 0) op->bit = (int)on;
    return 1;
}

/* Run the plain string write of op on the bytes *sp of an existing string, as mmoRun() with mmoCaptureString() and the
 * command do: the entry gets the range record of the bytes before the write, and MMO_CHANGED if the command changes
 * the data set (else no bytes). The checks of the command are the same: an APPEND above proto-max-bulk-len fails, a
 * SETRANGE with no bytes and a SETBIT with a bit value that is not valid change nothing, a SETBIT changes the data set if
 * it makes the string longer or changes the bit. Return 1 if it changed the data set. */
static int mmoPlainRun(mmoPlainOp *op, sds *sp) {
    mmoEntry *en = op->en;
    sds s = *sp;
    uint64_t len = sdslen(s), lo, span;
    if (en->cmd == MMO_CMD_APPEND) {
        lo = len;
        span = op->vlen;
    } else if (en->cmd == MMO_CMD_SETRANGE) {
        lo = op->off;
        span = op->vlen;
    } else {
        lo = op->off >> 3;
        span = 1;
    }
    mmoUndoExt *x = mmoExt(en);
    x->old_len = len;
    x->off = lo;
    x->span = span;
    x->expire = -1;
    uint64_t hi = en->cmd == MMO_CMD_APPEND ? lo : lo + span;
    uint64_t a = lo < len ? lo : len, b = hi < len ? hi : len;
    en->bytes = en->bytes ? sdscpylen(en->bytes, s + a, b > a ? b - a : 0) : sdsnewlen(s + a, b > a ? b - a : 0);
    en->flags = MMO_EXISTED;
    int changed = 0;
    if (en->cmd == MMO_CMD_APPEND) {
        uint64_t total = len + op->vlen;
        if (total <= (uint64_t)server.proto_max_bulk_len && total >= len) {
            s = sdscatlen(s, op->val, op->vlen);
            changed = 1;
        }
    } else if (en->cmd == MMO_CMD_SETRANGE) {
        if (op->vlen) {
            s = sdsgrowzero(s, op->off + op->vlen);
            memcpy(s + op->off, op->val, op->vlen);
            changed = 1;
        }
    } else if (op->bit >= 0) {
        uint64_t byte = op->off >> 3;
        int shift = 7 - (int)(op->off & 7);
        s = sdsgrowzero(s, byte + 1);
        int was = (((uint8_t *)s)[byte] >> shift) & 1;
        if (sdslen(s) != len || was != op->bit) {
            ((uint8_t *)s)[byte] = (uint8_t)((((uint8_t *)s)[byte] & ~(1 << shift)) | (op->bit << shift));
            changed = 1;
        }
    }
    if (changed) {
        en->flags |= MMO_CHANGED;
    } else {
        sdsfree(en->bytes);
        en->bytes = NULL;
    }
    *sp = s;
    return changed;
}

/* Return the plain writes of the late entries l (nl of them, in clock order, none in the log, l[0] older than the entry
 * of k at pos) and of the entries of k from pos to the end, merged in clock order (*n), if each is a plain string write
 * (mmoPlainOpOf()) and each entry of the log changed or kept an existing string with a range record and no other flag.
 * op->late marks the late entries. Else NULL: also if a late entry is not after the late entry before it, or has the
 * clock of an entry of the log. */
static mmoPlainOp *mmoPlainOps(mmoKey *k, mmoEntry **l, size_t nl, size_t pos, size_t *n) {
    if (pos >= k->n || nl == 0) return NULL;
    size_t cnt = k->n - pos + nl, i = 0, li = 0, j, off;
    mmoPlainOp *ops = zmalloc(sizeof(*ops) * cnt);
    mmoLocate(k, pos, &j, &off);
    int ok = 1;
    while (ok && i < cnt) {
        mmoEntry *old = j < k->nb ? k->b[j]->e[off] : NULL;
        int c = old == NULL ? 1 : (li == nl ? -1 : mmoEntryCmp(old, l[li]));
        if (c < 0) {
            ok = old->x && (old->flags & ~MMO_CHANGED) == MMO_EXISTED && mmoPlainOpOf(old, &ops[i]);
            ops[i].late = 0;
            if (++off == k->b[j]->n) {
                j++;
                off = 0;
            }
        } else {
            ok = c > 0 && (li == 0 || mmoEntryCmp(l[li - 1], l[li]) < 0) && mmoPlainOpOf(l[li], &ops[i]);
            ops[i].late = 1;
            li++;
        }
        i++;
    }
    if (!ok || !ops[0].late) {
        zfree(ops);
        return NULL;
    }
    *n = cnt;
    return ops;
}

/* Return the plain writes of mmoPlainOps() if mmoRewindDirect() can rewind them: the key is a string without a TTL, the
 * oldest late entry and the oldest entry of the log after it are fresh (the freshness of a string write depends only on
 * its clock, so the newer ones are fresh too), and no TTL write and no field TTL register of the key is newer than the
 * oldest late entry (the runs then do not cross a TTL write and do not expire the key). Else NULL. */
static mmoPlainOp *mmoRewindDirectOps(mmoKey *k, mmoEntry **l, size_t nl, size_t pos, size_t *n) {
    if (!mmo.rewind_direct || pos >= k->n) return NULL;
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    if (o == NULL || o->type != OBJ_STRING || getExpire(db, k->key) != -1) return NULL;
    mmoPlainOp *ops = mmoPlainOps(k, l, nl, pos, n);
    int ok = ops && mmoFresh(k, l[0]) && mmoFresh(k, mmoAt(k, pos));
    if (ok) {
        mmTtlWrite *w = NULL;
        mmFieldTtlReg *fr = NULL;
        int nw = replicationMMTtlWritesAfter(k->dbid, k->key, l[0]->ts, l[0]->tb, &w);
        replicationMMTtlWritesFree(w, nw);
        int nfr = replicationMMFieldTtlRegs(k->dbid, k->key, l[0]->ts, l[0]->tb, NULL, -1, &fr);
        for (int r = 0; r < nfr; r++) {
            sdsfree(fr[r].name);
            sdsfree(fr[r].tb);
        }
        zfree(fr);
        ok = nw == 0 && nfr == 0;
    }
    if (!ok) {
        zfree(ops);
        return NULL;
    }
    return ops;
}

/* The runs of a direct rewind on the bytes of the value: the undo records of the entries of the log go back on the
 * bytes, newest first, then all writes of ops (the late entries and the entries of the log, in clock order) run with new
 * undo records, and the late entries go into the log at their clocks (ops[0], the oldest late entry, at pos). The
 * content digest gets one frame of the changed bytes. With events, the keyspace events and the dirty count of the writes
 * go after the runs, so a module that gets them sees a whole value. Return the check of the result: a hash of the number
 * of entries, the new length of the value and each entry (mmoCheckEntry()). */
static uint64_t mmoRewindDirectRun(mmoKey *k, size_t pos, mmoPlainOp *ops, size_t n, int events) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    uint64_t lo = UINT64_MAX;
    for (size_t i = 0; i < n; i++) {
        mmoEntry *en = ops[i].en;
        uint64_t a;
        if (ops[i].late)
            a = en->cmd == MMO_CMD_APPEND ? UINT64_MAX : (en->cmd == MMO_CMD_SETBIT ? ops[i].off >> 3 : ops[i].off);
        else
            a = mmoOff(en) < mmoOldLen(en) ? mmoOff(en) : mmoOldLen(en);
        if (a < lo) lo = a;
    }
    mmoCtx ctx;
    mmoBegin(&ctx, ops[0].en->ts);
    int frame = mmContentRangeBegin(db, k->key, (size_t)lo, SIZE_MAX);
    robj *o = dbUnshareStringValue(db, k->key, dbFind(db, objectGetVal(k->key)));
    sds s = objectGetVal(o);
    for (size_t i = n; i > 0; i--) {
        mmoEntry *en = ops[i - 1].en;
        if (ops[i - 1].late) continue;
        if (en->flags & MMO_CHANGED) s = mmoUndoBytes(s, en);
        mmoAccountRemove(k, en);
        mmo.undone++;
    }
    int *changed = zmalloc(sizeof(int) * n);
    uint64_t h = mmoCheckMix(0, n);
    for (size_t i = 0; i < n; i++) {
        changed[i] = mmoPlainRun(&ops[i], &s);
        if (!ops[i].late) mmoAccountAdd(k, ops[i].en);
        h = mmoCheckEntry(h, ops[i].en);
    }
    h = mmoCheckMix(h, sdslen(s));
    objectSetVal(o, s);
    if (frame) mmContentRangeEnd(db);
    signalModifiedKey(NULL, db, k->key);
    for (size_t i = 0; events && i < n; i++) {
        if (!changed[i]) continue;
        int cmd = ops[i].en->cmd;
        notifyKeyspaceEvent(NOTIFY_STRING, cmd == MMO_CMD_APPEND ? "append" : (cmd == MMO_CMD_SETRANGE ? "setrange" : "setbit"),
                            k->key, k->dbid);
        server.dirty++;
    }
    if (!events) server.dirty++;
    zfree(changed);
    mmoEnd(&ctx);
    for (size_t i = 0; i < n; i++)
        if (ops[i].late) mmoInsertAt(k, pos + i, ops[i].en);
    return h;
}

/* The rewind of mmoInsert() and of mmoKeyFlush() for the plain writes of mmoRewindDirectOps(): the same value, log, undo
 * records and result (em) as mmoUndoTail(), the runs of the late entries and mmoRedo() (or the merged runs of a batch of
 * late entries of the key), in one pass on the bytes of the value (mmoRewindDirectRun()). No fake client and no call()
 * for each entry: before, a rewind of 50000 entries stopped the event loop for 75 ms. The put entries are the late
 * entries (em->nlate), then the entries of the log. */
static void mmoRewindDirect(mmoKey *k, size_t pos, mmoPlainOp *ops, size_t n, int key_level, mmoEmit *em) {
    mmoSeq seq;
    mmoSeqBegin(k, &seq, ops[0].en);
    mmoSeqFieldsOf(k, &seq, ops[0].en, key_level);
    em->check = mmoRewindDirectRun(k, pos, ops, n, 1);
    em->key_level = key_level;
    em->direct = 1;
    em->nlate = 0;
    for (size_t i = 0; i < n; i++) {
        if (!ops[i].late) continue;
        mmoEmitPut(em, ops[i].en);
        em->nlate++;
    }
    for (size_t i = 0; i < n; i++)
        if (!ops[i].late) mmoEmitPut(em, ops[i].en);
    mmoSeqEnd(k, &seq, em, NULL);
    mmo.rewinds++;
    mmo.rewinds_direct++;
    replicationMMMergeYield(n - em->nlate);
}

/* DEBUG MM-OPS-DIGEST: "<entries>:<crc64>" of the log of a key, all entries in clock order encoded without the name of
 * the key, so two keys with the same log have the same result. "0" if the key has no log. */
sds mmOpsKeyDigest(int dbid, robj *key) {
    mmoKey *k = mmoKeyGet(dbid, key, 0);
    if (k == NULL || k->n == 0) return sdsnew("0");
    mmoEntry **e = mmoKeyArray(k);
    robj *name = createStringObject("k", 1);
    sds enc = mmoEncodeEntries(name, e, k->n);
    sds out = sdscatprintf(sdsempty(), "%zu:%016llx", k->n, (unsigned long long)crc64(0, (unsigned char *)enc, sdslen(enc)));
    sdsfree(enc);
    decrRefCount(name);
    zfree(e);
    return out;
}

/* DEBUG MM-OPS-BYTES: the bytes that the log of a key has from the allocator, without the shared tie-breaks and the pending
 * frames. Unlike used_memory it has no other memory of the server, so a test can compare it with an exact limit. */
size_t mmOpsKeyAllocBytes(int dbid, robj *key) {
    mmoKey *k = mmoKeyGet(dbid, key, 0);
    if (k == NULL) return 0;
    size_t bytes = zmalloc_size(k);
    if (k->b) bytes += zmalloc_size(k->b) + zmalloc_size(k->start);
    if (k->elems) bytes += hashtableMemUsage(k->elems);
    for (size_t j = 0; j < k->nb; j++) {
        mmoBlock *b = k->b[j];
        bytes += zmalloc_size(b);
        for (size_t i = 0; i < b->n; i++) {
            const mmoEntry *en = b->e[i];
            bytes += zmalloc_size((void *)en);
            if (en->elem) bytes += sdsAllocSize(en->elem);
            if (en->args) bytes += sdsAllocSize(en->args);
            if (en->bytes) bytes += sdsAllocSize(en->bytes);
            if (en->x) bytes += zmalloc_size(en->x) + (en->x->dump ? sdsAllocSize(en->x->dump) : 0);
        }
    }
    return bytes;
}

/* DEBUG MM-OPS-REWIND-DIRECT: on 0 each rewind undoes and runs again each entry with the command (the path before
 * mmoRewindDirect()), for the tests that compare both. */
/* DEBUG MM-OPS-HOLD: with on, the pending frames of each key stay on hold in the slices of the links
 * (mmoHoldKeep()) until it is off, a client command waits for them (mmOpsDraining()) or the slot drop removes them. */
void mmOpsSetDebugHold(int on) {
    mmo.debug_hold = on;
}

void mmOpsSetRewindDirect(int on) {
    mmo.rewind_direct = on;
}

/* Add a partial write to the log of its key and apply it, at the position of its clock.
 * A HyperLogLog write is applied to the current value when mmoHllCommutes() accepts it.
 * With rewind, the newer entries are undone and applied again after it (a frame), or a counter write is added to the
 * current value (mmoCommutes()). Without rewind (the primary link, the AOF), a counter write is added to the current
 * value: the source added it so. Else the entries that are newer than it are removed (they were removed at the source,
 * which sends only writes at the end of the log).
 * x is fresh (mmOpsApplyFrame()), so the newer entries of its target are fresh too. A rewind does not look for the old
 * entries of other targets in the tail: they stay until mmoUndoTail() or the GC removes them.
 * Return 0 if the log already has the write, 1 if it was added (MMOP goes out), 2 if it changed older entries (*em).
 * With rewind 2 the write is not added if it needs the undo of newer entries: return -1. */
static int mmoInsert(mmoKey *k, mmoEntry *x, int rewind, mmoEmit *em) {
    size_t pos = mmoUpper(k, x->ts, x->tb);
    if (pos > 0 && mmoEntryCmp(mmoAt(k, pos - 1), x) == 0) return 0;
    int ends = pos < k->n && mmoTtlHistoryEnds(k, x->ts, x->tb, mmoAt(k, k->n - 1)->ts);
    if (pos < k->n && !ends && mmoHllCommutes(k, x)) {
        mmoRunHllAt(k, x, pos);
        mmoInsertAt(k, pos, x);
        mmo.commuted++;
        return 1;
    }
    mmoSeq s;
    if (pos < k->n && (rewind ? !ends && mmoCommutes(k, x) : x->additive)) {
        mmoSeqBegin(k, &s, x);
        mmoSeqFieldsOf(k, &s, x, 0);
        mmoRun(k, x, &s);
        mmoInsertAt(k, pos, x);
        mmo.commuted++;
        return mmoSeqEnd(k, &s, em, x);
    }
    uint64_t lo, span;
    if (pos < k->n && !ends && mmoRangeCommutes(k, x, pos, &lo, &span)) {
        mmoRangeApply(k, x, pos, lo, span);
        return 1;
    }
    if (pos < k->n && !ends && mmoAppendCommutes(k, x, pos)) {
        mmoAppendApply(k, x, pos);
        return 1;
    }
    if (!rewind || pos == k->n) {
        while (k->n > pos) {
            mmoFreeAt(k, k->n - 1);
        }
        mmoSeqBegin(k, &s, x);
        mmoSeqFieldsOf(k, &s, x, 0);
        mmoRun(k, x, &s);
        mmoInsertAt(k, k->n, x);
        return mmoSeqEnd(k, &s, em, x);
    }
    if (rewind == 2) return -1;
    int key_level = !mmoTailIsLocal(k, pos, x->kind, x->ts, x->tb);
    size_t n;
    mmoPlainOp *ops = mmoRewindDirectOps(k, &x, 1, pos, &n);
    if (ops) {
        mmoRewindDirect(k, pos, ops, n, key_level, em);
        zfree(ops);
        return 2;
    }
    sds elems[1] = {x->elem};
    mmoEntry **tail = mmoUndoTail(k, pos, key_level, x->kind, elems, 1, &n);
    em->key_level = key_level;
    mmoSeqBegin(k, &s, x);
    mmoSeqFieldsOf(k, &s, x, key_level);
    mmoRun(k, x, &s);
    mmoInsertSorted(k, x);
    mmoEmitPut(em, x);
    mmoRedo(k, tail, n, em, &s);
    mmoSeqEnd(k, &s, em, NULL);
    return 2;
}

/* ---------------------------------------------------------------------------------------------------------------- */

int mmOpsIsOp(struct serverCommand *cmd) {
    return cmd && cmd->proc == mmopCommand;
}

/* Parse MMOP <key> <ts> <origin> <command> <args...>: ts is a valid clock (mvccClockValid()). Return the entry, or NULL
 * if it is not valid. */
static mmoEntry *mmoParse(robj **argv, int argc) {
    if (argc < 5) return NULL;
    long long ts;
    if (getLongLongFromObject(argv[2], &ts) != C_OK || ts <= 0 || (uint64_t)ts > MVCC_CLOCK_MAX) return NULL;
    int inc = argc - 3;
    robj **in = zmalloc(sizeof(robj *) * inc);
    in[0] = getDecodedObject(argv[4]);
    in[1] = getDecodedObject(argv[1]);
    for (int i = 5; i < argc; i++) in[i - 3] = getDecodedObject(argv[i]);
    robj *origin = getDecodedObject(argv[3]);
    sds elem = NULL;
    int kind = sdslen(objectGetVal(origin)) ? mmoInnerKind(in, inc, &elem) : -1;
    mmoEntry *en = NULL;
    if (kind >= 0) {
        sds tb = sdscatfmt(sdsempty(), "%s:0", (char *)objectGetVal(origin));
        en = mmoEntryNew((uint64_t)ts, tb, kind, elem, in, inc);
        sdsfree(tb);
    } else {
        sdsfree(elem);
    }
    decrRefCount(origin);
    for (int i = 0; i < inc; i++) decrRefCount(in[i]);
    zfree(in);
    return en;
}

/* The argv of MMOP for an entry of key. */
static robj **mmoEntryArgv(robj *key, mmoEntry *en, int *argcp) {
    int cargc;
    robj **cargv = mmoEntryCmdArgv(key, en, &cargc);
    int argc = cargc + 3;
    robj **argv = zmalloc(sizeof(robj *) * argc);
    argv[0] = createStringObject("MMOP", 4);
    argv[1] = cargv[1];
    argv[2] = createStringObjectFromLongLong((long long)en->ts);
    argv[3] = createStringObject(en->tb, sdslen(en->tb) - 2);
    argv[4] = cargv[0];
    for (int i = 2; i < cargc; i++) argv[i + 3] = cargv[i];
    zfree(cargv);
    *argcp = argc;
    return argv;
}

/* Insert the fresh frame entry x in the log of k and send the result to the AOF. Return 0 if the log has it. With
 * rewind 2, x is not added if it needs a rewind: return -1. */
static int mmoApplyNow(mmoKey *k, mmoEntry *x, int rewind) {
    mmoEmit em = {0};
    server.rreplay_exec_depth++;
    int r = mmoInsert(k, x, rewind, &em);
    if (r == 0) {
        mmoEntryFree(x);
    } else if (r == 1 && !mmReplayPropagateWanted()) {
        mmo.emits_skipped++;
    } else if (r == 1) {
        int margc;
        robj **margv = mmoEntryArgv(k->key, x, &margc);
        alsoPropagate(k->dbid, margv, margc, PROPAGATE_AOF | PROPAGATE_REPL, mmoSlot(margv[1]));
        for (int i = 0; i < margc; i++) decrRefCount(margv[i]);
        zfree(margv);
    } else if (r == 2) {
        mmoEmitChange(k, &em);
    }
    server.rreplay_exec_depth--;
    zfree(em.puts);
    return r;
}

/* Index of the first pending entry of k that is newer than x. */
static size_t mmoPendUpper(mmoKey *k, const mmoEntry *x) {
    size_t lo = 0, hi = k->npend;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (mmoEntryCmp(k->pend[mid], x) <= 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

/* Add x to the pending entries of k in clock order (pos: the position of its clock in the log), and count its cost in
 * the batch. Return 1, or 0 if the pending entries have x (x is freed). */
static int mmoPendAdd(mmoKey *k, mmoEntry *x, size_t pos) {
    size_t at = mmoPendUpper(k, x);
    if (at > 0 && mmoEntryCmp(k->pend[at - 1], x) == 0 && mmoIsFullWrite(k->pend[at - 1]) == mmoIsFullWrite(x)) {
        if (k->pseq > mmo.ack_need) mmo.ack_need = k->pseq;
        mmoEntryFree(x);
        return 0;
    }
    if (k->npend == k->cappend) {
        k->cappend = k->cappend ? k->cappend * 2 : 8;
        k->pend = zrealloc(k->pend, sizeof(mmoEntry *) * k->cappend);
    }
    memmove(k->pend + at + 1, k->pend + at, sizeof(mmoEntry *) * (k->npend - at));
    k->pend[at] = x;
    size_t add = 1;
    if (k->n - pos > k->pcost) {
        add += 2 * (k->n - pos - k->pcost);
        k->pcost = k->n - pos;
    }
    if (k->hold_start) {
        k->hold_last = getMonotonicUs();
    } else {
        mmo.batch_cost += add;
        mmo.batch_frames++;
        k->bcost += add;
        k->bframes++;
    }
    mmo.queued++;
    if (k->npend++ == 0) {
        if (mmo.pending == NULL) mmo.pending = listCreate();
        listAddNodeTail(mmo.pending, k);
        server.mm_ops_pending = 1;
        k->pseq = ++mmo.pseq;
    }
    if (k->pseq > mmo.ack_need) mmo.ack_need = k->pseq;
    return 1;
}

/* Frames of string keys in one input batch (mmOpsBatchBegin()): a frame that is older than the newest entry of the log,
 * or that comes after such a frame, waits in the pending entries of its key. At the end of the batch, or before any
 * other command, mmoKeyFlush() applies them with one rewind. Without it, each late frame undid and applied again all
 * newer entries: a link that sends many late frames (after a full sync or a stall) cost the square of its lag, and
 * the event loop stopped for seconds. Return 1 if x waits, 0 if the log or the pending entries have it (x is freed),
 * -1 if it applies now. */
static int mmoQueue(mmoKey *k, mmoEntry *x) {
    if (!mmo.batch || x->kind != MMO_STRING) return -1;
    size_t pos = mmoUpper(k, x->ts, x->tb);
    if (pos > 0 && mmoEntryCmp(mmoAt(k, pos - 1), x) == 0) {
        mmoEntryFree(x);
        return 0;
    }
    if (k->npend == 0 && pos == k->n) return -1;
    return mmoPendAdd(k, x, pos);
}

/* A replayed write of one key with the clock (ts, tie_break) in an input batch (rreplayCommand()): if the key has a log
 * of string writes, and the log has pending frames (mmoQueue()) or an entry that is newer than the write, the write
 * waits in the pending entries of the key, in clock order (a full write entry: the argv in args). mmoKeyFlush() then
 * applies it at its clock in the one rewind of the key for the batch. Before, each such write undid and applied again
 * all newer entries (mmOpsSaveNewer()), after the rewind of the pending frames of its key: a link with many late full
 * writes (SET, DEL, RESTORE, a TTL write) on keys with long logs cost the square of its lag. Return 1 if the write
 * waits. */
int mmOpsQueueWrite(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break) {
    if (!mmo.batch || mmo.keys == NULL || dictSize(mmo.keys) == 0 || cmd == NULL || !(cmd->flags & CMD_WRITE) || dbid < 0 ||
        ts == 0 || tie_break == NULL)
        return 0;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    int kpos = numkeys == 1 ? result.keys[0].pos : -1;
    getKeysFreeResult(&result);
    mmoKey *k = kpos > 0 && kpos < argc ? mmoKeyGet(dbid, argv[kpos], 0) : NULL;
    if (k == NULL) return 0;
    size_t pos = mmoUpper(k, ts, tie_break);
    if (k->npend == 0 && (pos == k->n || mmoAt(k, k->n - 1)->kind != MMO_STRING)) return 0;
    robj **dec = zmalloc(sizeof(robj *) * argc);
    for (int i = 0; i < argc; i++) dec[i] = getDecodedObject(argv[i]);
    mmoEntry *x = mmoEntryAlloc(MMO_STRING);
    x->ts = ts;
    x->tb = mmoTbGet(tie_break, strlen(tie_break));
    x->cmd = MMO_CMD_FULLWRITE;
    x->args = mmoPackArgs(dec, argc);
    for (int i = 0; i < argc; i++) decrRefCount(dec[i]);
    zfree(dec);
    mmoPendAdd(k, x, pos);
    return 1;
}

/* Apply the pending full write en of k (mmOpsQueueWrite()) with the rules of a replayed write
 * (replicationMMApplyPendingWrite()). The entries of the log are not newer than en, so the write undoes nothing: it
 * drops the entries that it makes old. The rest of the rewind applies the entries that are newer than en. */
static void mmoApplyFullWrite(mmoKey *k, mmoEntry *en) {
    int argc = mmoUnpackArgs(en->args, NULL);
    robj **argv = zmalloc(sizeof(robj *) * argc);
    mmoUnpackArgs(en->args, argv);
    int depth = server.rreplay_exec_depth;
    server.rreplay_exec_depth = 0;
    replicationMMApplyPendingWrite(argv, argc, k->dbid, en->ts, en->tb);
    server.rreplay_exec_depth = depth;
    for (int i = 0; i < argc; i++) decrRefCount(argv[i]);
    zfree(argv);
}

/* The ACK of a frame on a peer link (rreplayCommand()) must not go before the frame applies: the peer then removes the
 * frame from its replay queue, and a crash before the frame is in the data and the AOF of this node loses it. A frame
 * that waits in the pending entries of a key (mmoQueue()) notes the sequence number of that key (the order in which
 * the keys got their first pending frame). Return the highest number that the frames noted since the last call, and
 * start again: 0 if no frame waits. */
unsigned long long mmOpsAckNeedTake(void) {
    unsigned long long need = mmo.ack_need;
    mmo.ack_need = 0;
    return need;
}

/* The rewinds of keys since the start (INFO mm_ops_rewinds). The link slices count the rewinds of one event loop
 * iteration with it (mm_link_iteration_max_rewinds). */
unsigned long long mmOpsRewinds(void) {
    return mmo.rewinds;
}

/* The sequence number that all keys with pending frames of now have or are below (mmOpsAckReady()), 0 if none has. */
unsigned long long mmOpsPendingSeq(void) {
    return mmo.pending && listLength(mmo.pending) ? mmo.pseq : 0;
}

/* A copy of a frame (dropped because this node has it) can be a copy of a frame that waits: its ACK waits for all keys
 * that have pending frames now. */
void mmOpsAckNeedPending(void) {
    unsigned long long seq = mmOpsPendingSeq();
    if (seq) mmo.ack_need = seq;
}

/* Return 1 if the frames that noted need (mmOpsAckNeedTake()) applied: no key with pending frames has a sequence
 * number up to need. The keys apply in the order of their numbers (mmOpsFlushPendingUntil()), so the first pending key
 * has the lowest number. A key that a client command applies before its turn keeps the ACKs until the keys before it
 * apply. */
int mmOpsAckReady(unsigned long long need) {
    if (need == 0 || mmo.pending == NULL || listLength(mmo.pending) == 0) return 1;
    mmoKey *k = listNodeValue(listFirst(mmo.pending));
    return k->pseq > need;
}

/* Return 1 if another node owns the slot of the key of k (a multi-master primary in cluster mode that lost the slot by
 * a slot config update or an atomic slot migration), as mvccSlotStateCron() drops the MVCC state of such a slot. */
static int mmoSlotLost(mmoKey *k) {
    if (!server.cluster_enabled || !server.active_replica || !server.multi_master) return 0;
    clusterNode *me = getMyClusterNode();
    clusterNode *owner = getNodeBySlot(mmoSlot(k->key));
    return me != NULL && owner != NULL && owner != me;
}

/* Remove the pending frames of k without an apply (mmoSlotLost()): the node accepted them while it owned the slot, then
 * lost the slot and deleted its keys (delKeysInSlot()), so the frames go as the keys of the slot, with
 * lazyfree-lazy-server-del. An apply made the key again in a slot of another node. The entries of the log stay for
 * the slot drop (mmOpsDropSlots()). */
static void mmoPendDrop(mmoKey *k) {
    mmoPendUnlink(k);
    mmoKey *old = zcalloc(sizeof(*old));
    old->pend = k->pend;
    old->npend = old->cappend = k->npend;
    k->pend = NULL;
    k->npend = k->cappend = 0;
    k->pcost = 0;
    mmo.slot_dropped_frames += old->npend;
    if (server.lazyfree_lazy_server_del && lazyfreeEffortIsLarge(mmoKeyEffort(old))) {
        mmoLazyLogs *job = zcalloc(sizeof(*job));
        size_t effort = mmoLazyLogsAdd(job, old);
        mmoLazyLogsSend(job, effort);
        return;
    }
    for (size_t i = 0; i < old->npend; i++) mmoEntryFree(old->pend[i]);
    zfree(old->pend);
    zfree(old);
}

/* Apply the pending entries of k (mmoQueue()) in clock order. An entry that goes in without a rewind (it commutes, or
 * it is the newest) applies as a frame, while the work of the commutes is less than one rewind from the oldest pending
 * entry: the undone entries, and the newer entries that the commutes passed (mmo.scanned: a range write or an APPEND
 * that commutes looks at each newer entry), MMO_SCAN_COST of them for one undone entry (an undo and a redo take about 2
 * microseconds, a step of a scan a few nanoseconds). Before, many late writes of one batch on a long log passed the log
 * once each, and the event loop stopped. From the first entry that needs a rewind, or after that work: undo the entries
 * that are newer than it, then apply the rest of the pending entries and the undone entries in clock order, and send the
 * change once (mmoEmitChange()). So the cost of a batch is at most about two rewinds. A pending full write
 * (mmOpsQueueWrite()) applies at its clock in this rewind (mmoApplyFullWrite()): the runs before it end their TTL
 * sequence, and the runs after it start a new one from the clock of the write, as after mmOpsRestoreNewer(); the
 * change is then the full key and the full log. As in mmOpsSaveNewer(), the key expires before the undo if its TTL
 * ended, and the lazy expire of the value at the clock of the full write waits while newer entries are still to run
 * (mmOpsExpireHeld()). When the rest of the pending entries and the entries of the log after the oldest of them are
 * plain string writes of a string without a TTL (mmoRewindDirectOps()), the rewind runs on the bytes of the value
 * (mmoRewindDirect(): one undo of the log, then all writes in clock order) with one OPSREWIND record of the late
 * entries; before, each entry ran again with call() and an OPSPUT record had all newer entries. The epoch digest gets
 * the highest clock of the pending entries as the cause of the change (mmEpochWriteApplied()). */
static void mmoKeyFlush(mmoKey *k) {
    mmoSnapBefore(k);
    if (mmoSlotLost(k)) {
        mmoPendDrop(k);
        return;
    }
    mmoEntry **all = k->pend, **p = k->pend;
    size_t n = k->npend;
    uint64_t pend_ts = 0;
    int full = 0;
    for (size_t i = 0; i < n; i++) {
        if (all[i]->ts > pend_ts) pend_ts = all[i]->ts;
        full |= mmoIsFullWrite(all[i]);
    }
    if (full) {
        k->busy++;
        replicationMMLookupReplayKey(k->dbid, k->key);
        k->busy--;
    }
    mmoPendUnlink(k);
    k->pend = NULL;
    k->npend = k->cappend = 0;
    k->pcost = 0;
    unsigned long long work = mmo.undone * MMO_SCAN_COST + mmo.scanned;
    while (n > 1 && !mmoIsFullWrite(p[0]) &&
           mmo.undone * MMO_SCAN_COST + mmo.scanned - work <= MMO_SCAN_COST * (k->n - mmoUpper(k, p[0]->ts, p[0]->tb)) &&
           mmoApplyNow(k, p[0], 2) >= 0) {
        p++;
        n--;
    }
    if (n == 1 && !mmoIsFullWrite(p[0])) {
        mmoApplyNow(k, p[0], 1);
    } else if (n >= 1) {
        mmoEmit em = {0};
        server.rreplay_exec_depth++;
        k->busy++;
        size_t pos = mmoUpper(k, p[0]->ts, p[0]->tb);
        em.key_level = full || !mmoTailIsLocal(k, pos, MMO_STRING, p[0]->ts, p[0]->tb) ||
                       !mmoTailIsLocal(k, pos, MMO_STRING, p[n - 1]->ts, p[n - 1]->tb);
        size_t nt = 0, i = 0, j = 0, nops = 0;
        mmoPlainOp *ops = full ? NULL : mmoRewindDirectOps(k, p, n, pos, &nops);
        int direct = ops != NULL;
        if (direct) {
            mmoRewindDirect(k, pos, ops, nops, em.key_level, &em);
            mmo.batch_rewinds_direct++;
            zfree(ops);
            j = n;
        }
        mmoEntry **tail = direct ? NULL : mmoUndoTail(k, pos, em.key_level, MMO_STRING, NULL, 0, &nt);
        mmoEntry *last_full = NULL;
        mmoSeq seq;
        int open = !direct && !mmoIsFullWrite(p[0]);
        if (open) mmoSeqBegin(k, &seq, p[0]);
        while (i < nt || j < n) {
            mmoEntry *en = (j == n || (i < nt && mmoEntryCmp(tail[i], p[j]) < 0)) ? tail[i++] : p[j++];
            if (mmoIsFullWrite(en)) {
                if (open) mmoSeqEnd(k, &seq, &em, NULL);
                open = 0;
                em.nputs = 0;
                em.any_full = 0;
                mmoUndone u;
                int held = i < nt || j < n;
                if (held) mmoUndoHoldBegin(&u, k->dbid, k->key, en->ts);
                mmoApplyFullWrite(k, en);
                if (held) mmoUndoHoldEnd(&u);
                mmoEntryFree(last_full);
                last_full = en;
                continue;
            }
            if (!open) {
                mmoSeqBegin(k, &seq, en);
                if (last_full) mmoSeqFields(k, &seq, last_full->ts, last_full->tb, NULL, -1);
                open = 1;
            }
            if (!mmoFresh(k, en)) {
                mmoEntryFree(en);
                continue;
            }
            mmoRun(k, en, &seq);
            mmoInsertSorted(k, en);
            mmoEmitPut(&em, en);
        }
        if (open) mmoSeqEnd(k, &seq, &em, NULL);
        mmoEntryFree(last_full);
        if (!direct && (nt || !full)) mmo.rewinds++;
        mmo.batches++;
        mmo.batched += n;
        mmoEmitChange(k, &em);
        k->busy--;
        server.rreplay_exec_depth--;
        zfree(tail);
        zfree(em.puts);
    }
    zfree(all);
    if (server.mm_content_tracking && pend_ts && sdsEncodedObject(k->key))
        mmEpochWriteApplied(k->dbid, objectGetVal(k->key), sdslen(objectGetVal(k->key)), pend_ts);
}

/* Start an input batch of a client (processInputBuffer()). The frames of the batch can wait (mmoQueue()). */
void mmOpsBatchBegin(void) {
    if (mmo.batch++ == 0) mmo.batch_start_queued = mmo.queued;
}

/* Return 1 if the pending frames of the batch cost enough entries to apply: the batch must end. The cost of a key is two
 * times the entries that are newer than its oldest pending frame (the undo and the redo of one rewind), and each pending
 * frame costs one. The batch ends at MMO_BATCH_COST_MAX when its frames pay for their rewinds (at most
 * MMO_BATCH_FRAME_COST for each frame), else at MMO_BATCH_COST_HARD. A rewind of a key with a long log costs more than
 * MMO_BATCH_COST_MAX: if the batch ended at it, each late frame of such keys had a rewind of its own, and a link with
 * many late frames (after a full sync of a peer) took hours to catch up while the flow control held the writes. The
 * frames that come after it in the batch share the rewind. */
int mmOpsBatchFull(void) {
    if (mmo.batch_cost >= MMO_BATCH_COST_HARD) return 1;
    return mmo.batch_cost >= MMO_BATCH_COST_MAX && mmo.batch_cost <= MMO_BATCH_FRAME_COST * mmo.batch_frames;
}

/* End an input batch: at the end of the outer batch the pending frames apply, if the batch queued frames. With carry
 * (a multi-master link that processes its input in time slices) they stay pending: the link applies them in the rest of
 * its slice and in the next event loop turns (mmOpsFlushPendingUntil()). The batch of a client that queued no frames
 * applies none: the input of each client is a batch. */
void mmOpsBatchEnd(int carry) {
    if (--mmo.batch == 0 && server.mm_ops_pending && !carry && mmo.queued != mmo.batch_start_queued) mmOpsFlushPending();
}

/* Apply all pending frames (mmoQueue()). Called at the end of a batch of a client that is not a sliced link, before a
 * client command that can use any key (mmOpsFlushPendingClient()), before a payload without keys
 * (mmOpsFlushPendingFor()), and before a fork, a save, a pause of the replication, a shutdown and a merge, so none of
 * them sees a key with pending frames. Out of a command, the writes run in an execution unit of their own, as in a
 * frame. */
void mmOpsFlushPending(void) {
    mmoOffSlice(UINT64_MAX, 1);
    if (mmo.pending == NULL || mmo.applying) return;
    int unit = server.execution_nesting == 0;
    if (unit) enterExecutionUnit(1, 0);
    while (listLength(mmo.pending)) {
        mmoKey *k = listNodeValue(listFirst(mmo.pending));
        mmoKeyFlush(k);
        mmoKeyDropIfEmpty(k);
    }
    server.mm_ops_pending = 0;
    if (unit) {
        exitExecutionUnit();
        postExecutionUnitOperations();
    }
}

/* The frames that a hold can delay (frames on the links while keys are on hold, with their ACKs) before all holds end:
 * half of rreplay-pending-max-entries, so the replay queue of a peer with the same limit does not get full
 * (MMQUEUEFULL), and at most MMO_HOLD_FRAMES_MAX. */
static unsigned long long mmoHoldCap(void) {
    unsigned long long cap = MMO_HOLD_FRAMES_MAX;
    if (server.rreplay_pending_max_entries > 0 && (unsigned long long)server.rreplay_pending_max_entries / 2 < cap)
        cap = (unsigned long long)server.rreplay_pending_max_entries / 2;
    return cap ? cap : 1;
}

/* Wakes the event loop while keys are on hold, so the turns check the idle and the age limits of the holds. */
static long long mmoHoldTimer(struct aeEventLoop *el, long long id, void *data) {
    UNUSED(el);
    UNUSED(id);
    UNUSED(data);
    if (mmo.held_keys == 0) {
        mmo.hold_timer = -1;
        return AE_NOMORE;
    }
    return MMO_HOLD_IDLE_US / 1000;
}

/* Return 1 if the pending frames of k stay on hold for a later slice. A catch-up (after a full sync, a stall or a
 * link fault) brings the late frames of a key in many input batches, and each batch undid and applied again the same
 * newer entries: the cost was the batches times the newer entries, so a key with a long log (a high or no
 * multi-master-ops-key-max-entries) did not catch up. A key whose rewind costs more than MMO_BATCH_COST_MAX keeps its
 * frames pending until they pay for the rewind (MMO_BATCH_FRAME_COST for each frame, as a batch), so the undone
 * entries are linear in the late frames. The hold ends when no frame of the key came for MMO_HOLD_IDLE_US (the link
 * caught up), after MMO_HOLD_MAX_US (the ACKs of the link wait for the key), and for all keys when the links brought
 * mmoHoldCap() frames during the holds. The frames of a key on hold do not count in the cost of a batch. A client
 * command, a fork, a merge and the other users of the data apply the key first, as other pending keys. */
static int mmoHoldKeep(mmoKey *k, uint64_t now) {
    size_t cost = 2 * k->pcost;
    if (mmo.hold_release || mmOpsDraining()) return 0;
    if (!mmo.debug_hold && (cost <= MMO_BATCH_COST_MAX || k->npend * MMO_BATCH_FRAME_COST >= cost)) return 0;
    if (k->hold_start) return mmo.debug_hold || (now < k->hold_start + MMO_HOLD_MAX_US && now < k->hold_last + MMO_HOLD_IDLE_US);
    k->hold_start = k->hold_last = now ? now : 1;
    mmo.held_keys++;
    mmo.holds++;
    mmo.batch_cost -= k->bcost < mmo.batch_cost ? k->bcost : mmo.batch_cost;
    mmo.batch_frames -= k->bframes < mmo.batch_frames ? k->bframes : mmo.batch_frames;
    k->bcost = k->bframes = 0;
    if (mmo.hold_timer == -1) mmo.hold_timer = aeCreateTimeEvent(server.el, MMO_HOLD_IDLE_US / 1000, mmoHoldTimer, NULL, NULL);
    return 1;
}

/* Return 1 if keys with pending frames that are not on hold remain. */
int mmOpsPendingReady(void) {
    if (mmoOffWaits()) return 1;
    if (mmo.pending == NULL) return 0;
    return listLength(mmo.pending) > (mmo.hold_release || mmOpsDraining() ? 0 : mmo.held_keys);
}

/* The start of an RREPLAY frame on a link: no frame of it waits yet (mmOpsAckNeedTake()), and it counts for the
 * frames that the holds delay (mmoHoldCap()). */
void mmOpsFrameBegin(void) {
    mmo.ack_need = 0;
    if (mmo.held_keys && ++mmo.hold_seen >= mmoHoldCap()) mmo.hold_release = 1;
}

/* Apply the pending frames one key at a time, in the order in which the keys got their first pending frame, at least
 * min_keys keys and then while the monotonic time is before deadline_us. The pending frames of a batch so apply in the
 * time slices of the links over more than one event loop turn: before, a batch up to MMO_BATCH_COST_HARD applied in one
 * step and stopped the events for 0.5 s and more. A key always applies whole: its rewind does not stop, and its cost has
 * the limit of the log of one key (multi-master-ops-key-max-entries). A key on hold (mmoHoldKeep()) stays pending and
 * does not count. Nothing applies during a pause of the replication (pauseActions() applies all before it). Return 1
 * if keys with pending frames that are not on hold remain. */
int mmOpsFlushPendingUntil(uint64_t deadline_us, int min_keys) {
    if (mmoOffWaits() && !isPausedActions(PAUSE_ACTION_REPLICA)) mmoOffSlice(deadline_us, min_keys);
    if (mmoOffWaits()) return 1;
    if (mmo.pending == NULL || listLength(mmo.pending) == 0) return 0;
    if (mmo.applying || isPausedActions(PAUSE_ACTION_REPLICA) || (min_keys <= 0 && getMonotonicUs() >= deadline_us))
        return mmOpsPendingReady();
    int unit = server.execution_nesting == 0;
    if (unit) enterExecutionUnit(1, 0);
    uint64_t now = getMonotonicUs();
    int done = 0;
    listNode *ln = listFirst(mmo.pending);
    while (ln && (done < min_keys || getMonotonicUs() < deadline_us)) {
        mmoKey *k = listNodeValue(ln);
        if (mmoHoldKeep(k, now)) {
            ln = listNextNode(ln);
            continue;
        }
        mmoKeyFlush(k);
        mmoKeyDropIfEmpty(k);
        done++;
        ln = listFirst(mmo.pending);
    }
    if (unit) {
        exitExecutionUnit();
        postExecutionUnitOperations();
    }
    return mmOpsPendingReady();
}

/* Apply the pending frames of the keys in argv (dbid). If cmd has no keys or dbid is -1, apply all pending frames when
 * all_if_none is set, else none. */
static void mmoFlushKeysOf(struct serverCommand *cmd, robj **argv, int argc, int dbid, int all_if_none) {
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = cmd && dbid >= 0 ? getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result) : 0;
    if (numkeys <= 0) {
        getKeysFreeResult(&result);
        if (all_if_none) mmOpsFlushPending();
        return;
    }
    for (int i = 0; i < numkeys && server.mm_ops_pending; i++) {
        int pos = result.keys[i].pos;
        if (pos >= 0 && pos < argc) mmoOffApplyKey(dbid, argv[pos]);
        mmoKey *k = pos >= 0 && pos < argc ? mmoKeyGet(dbid, argv[pos], 0) : NULL;
        if (k == NULL || k->npend == 0) continue;
        mmoKeyFlush(k);
        mmoKeyDropIfEmpty(k);
    }
    getKeysFreeResult(&result);
}

/* Return 1 if cmd is a script or a function call (EVAL, EVALSHA, FCALL and their read-only forms). */
static int mmoScriptCommand(struct serverCommand *cmd) {
    return cmd->proc == evalCommand || cmd->proc == evalShaCommand || cmd->proc == evalRoCommand ||
           cmd->proc == evalShaRoCommand || cmd->proc == fcallCommand || cmd->proc == fcallroCommand;
}

/* Return 1 if cmd, a command without keys, can use the data, so it sees all pending frames (mmoNeedsAll()): a write or a read
 * of the keyspace (DBSIZE, SCAN, KEYS, RANDOMKEY, FLUSHALL), a command that a node does not run while it loads its
 * data (SAVE, BGSAVE, SYNC, REPLICAOF, CLUSTER, MODULE and others), and the admin commands that run during a load but
 * save, read or stop the data in the command: DEBUG, SHUTDOWN, CLIENT PAUSE (pauseActions() in a command does not
 * apply them), CONFIG SET (it can start a rewrite of the AOF) and MMPUBLISH (a message of a peer after its writes).
 * Commands that use only the state of the server apply none: the admin commands that run during a load (LATENCY,
 * SLOWLOG, COMMANDLOG, HOTKEYS, CONFIG GET, CLIENT LIST, CLIENT KILL, ACL, MONITOR), and WAIT, WAITAOF (they wait for
 * the earlier writes of the client), ASKING, SCRIPT, FUNCTION LIST, STATS, DUMP and KILL, CLUSTER KEYSLOT and MEMORY
 * STATS and DOCTOR. Before, each of them applied all pending frames in one step, also of the keys on hold
 * (mmoHoldKeep()): on a node that caught up after a full sync, a monitor that polled LATENCY LATEST stopped the event
 * loop for each poll (264 ms and more), and the clients waited. */
static int mmoKeylessUsesData(struct serverCommand *cmd) {
    if (cmd->flags & (CMD_WRITE | CMD_READONLY | CMD_KEYSPACE_GLOBAL)) return 1;
    if (cmd->proc == waitCommand || cmd->proc == waitaofCommand || cmd->proc == askingCommand ||
        cmd->proc == scriptCommand || cmd->proc == functionListCommand || cmd->proc == functionStatsCommand ||
        cmd->proc == functionDumpCommand || cmd->proc == functionKillCommand || cmd->proc == clusterKeySlotCommand ||
        cmd->proc == memoryCommand)
        return 0;
    if (!(cmd->flags & CMD_LOADING)) return 1;
    if (!(cmd->flags & CMD_ADMIN)) return 0;
    return cmd->proc == debugCommand || cmd->proc == shutdownCommand || cmd->proc == clientPauseCommand ||
           cmd->proc == configSetCommand || cmd->proc == mmpublishCommand;
}

/* Return 1 if the key specs of the module command cmd find all its keys in its arguments, as the key specs of a native
 * command: it has a key spec that is not NOT_KEY, each key spec has a known begin search (index or keyword) and a known
 * find keys (range or keynum), and no key spec is INCOMPLETE or has VARIABLE_FLAGS (getKeysFromCommandWithSpecs() then
 * uses the key specs, not the getkeys callback). A module command with first, last and step keys
 * (ValkeyModule_CreateCommand()) has one such key spec, unless it has the getkeys-api flag. CMD_MOVABLE_KEYS does not
 * matter here: populateCommandLegacyRangeSpec() sets it also for complete key specs that are not one plain range. */
static int mmoModuleSpecsComplete(struct serverCommand *cmd) {
    int keys = 0;
    for (int j = 0; j < cmd->key_specs_num; j++) {
        keySpec *spec = cmd->key_specs + j;
        if (spec->flags & (CMD_KEY_INCOMPLETE | CMD_KEY_VARIABLE_FLAGS)) return 0;
        if (spec->begin_search_type != KSPEC_BS_INDEX && spec->begin_search_type != KSPEC_BS_KEYWORD) return 0;
        if (spec->find_keys_type != KSPEC_FK_RANGE && spec->find_keys_type != KSPEC_FK_KEYNUM) return 0;
        if (!(spec->flags & CMD_KEY_NOT_KEY)) keys++;
    }
    return keys > 0;
}

/* Return 1 if the key specs of the module command cmd find all its keys in its arguments (mmoModuleSpecsComplete()).
 * The merge admission (mmMergeAdmitCommand()) then admits it by its keys as a native command. */
int mmOpsModuleSpecsComplete(struct serverCommand *cmd) {
    return cmd->module_cmd && mmoModuleSpecsComplete(cmd);
}

/* Return 1 if the module command cmd gets its keys from the getkeys callback of its module (the getkeys-api flag, and
 * key specs that are not complete, mmoModuleSpecsComplete()). Only its arguments tell if it has keys (mmoNeedsAll()). */
static int mmoModuleGetKeys(struct serverCommand *cmd) {
    return cmd->module_cmd && (cmd->flags & CMD_MODULE_GETKEYS) && !mmoModuleSpecsComplete(cmd);
}

/* Return 1 if the command cmd can use keys that are not in its arguments, so it sees all pending frames: a module
 * command without complete key specs (mmoModuleSpecsComplete(); with the getkeys-api flag it can use any key only if
 * the callback finds no key in its arguments, mmoNeedsAll()), a native command with movable keys, MOVE and COPY (to
 * another database), and a command without keys that uses the data (mmoKeylessUsesData()). A module command with
 * complete key specs is a command with keys, as a native command: before it runs, the pending frames of its keys apply
 * (mmoFlushForCommand()). Its module can still read other keys: each key that it opens (ValkeyModule_OpenKey(),
 * ValkeyModule_KeyExists()) applies the pending frames of the key first, each read of all keys (ValkeyModule_DbSize(),
 * ValkeyModule_Scan(), ValkeyModule_RandomKey()) and each ValkeyModule_Call() of a command applies the frames that a
 * client command would see (mmOpsFlushPendingKey(), mmOpsFlushPendingAll(), call()). So the command sees the final
 * data of each key that it reads. Before, each module command waited for all pending frames (mmOpsClientWaits()): a
 * read of one JSON key of a search module in a keyspace notification applied all pending frames in one step. A script
 * or a function call applies the pending frames of its declared keys (mmoWaitsFor()). The check of a script body
 * (mmOpsLuaUsesAnyKey()) uses the same rule. */
static int mmoCmdUsesAnyKey(struct serverCommand *cmd) {
    if (mmoScriptCommand(cmd)) return 0;
    if (cmd->module_cmd) return !mmoModuleSpecsComplete(cmd);
    if ((cmd->flags & (CMD_MOVABLE_KEYS | CMD_NO_MANDATORY_KEYS)) || cmd->proc == moveCommand || cmd->proc == copyCommand)
        return 1;
    return cmd->key_specs_num == 0 && mmoKeylessUsesData(cmd);
}

/* Return 1 if the command cmd with argv in the database dbid can use any key (mmoCmdUsesAnyKey()). A command with keys
 * of no database (dbid -1) can too. A command with keys of which no key is found in its arguments uses no key (its key
 * specs are complete, as it has no movable keys): it fails on its arguments and applies no pending frame. A module
 * command with the getkeys-api flag can use any key if its getkeys callback finds no key in argv. */
static int mmoNeedsAll(struct serverCommand *cmd, robj **argv, int argc, int dbid) {
    if (mmoModuleGetKeys(cmd)) {
        if (dbid < 0) return 1;
        getKeysResult result;
        initGetKeysResult(&result);
        int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
        getKeysFreeResult(&result);
        return numkeys <= 0;
    }
    if (mmoCmdUsesAnyKey(cmd)) return 1;
    return cmd->key_specs_num > 0 && dbid < 0 && !mmoScriptCommand(cmd);
}

/* Return 1 if a key with pending frames is not one of the keys in argv of cmd (dbid). */
static int mmoPendingOutside(struct serverCommand *cmd, robj **argv, int argc, int dbid) {
    unsigned long pending = mmo.pending ? listLength(mmo.pending) : 0;
    if (mmoOffWaits()) return 1;
    if (pending == 0) return 0;
    if (dbid < 0) return 1;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    unsigned long inside = 0;
    if (numkeys > 0 && (unsigned long)numkeys >= pending) {
        unsigned long long epoch = ++mmo.seen_epoch;
        for (int i = 0; i < numkeys && inside < pending; i++) {
            int pos = result.keys[i].pos;
            mmoKey *k = pos >= 0 && pos < argc ? mmoKeyGet(dbid, argv[pos], 0) : NULL;
            if (k == NULL || k->npend == 0 || k->seen == epoch) continue;
            k->seen = epoch;
            inside++;
        }
    }
    getKeysFreeResult(&result);
    return inside < pending;
}

/* A token of a Lua 5.1 source (mmoLuaNext()): the end, a name, a short string, a long string or a short string with an
 * escape, a number, an operator or a punctuation mark (op), or a source that Lua does not compile. */
typedef enum {
    MMO_LUA_END,
    MMO_LUA_NAME,
    MMO_LUA_STR,
    MMO_LUA_RAWSTR,
    MMO_LUA_NUM,
    MMO_LUA_OP,
    MMO_LUA_BAD
} mmoLuaTokType;

typedef struct mmoLuaTok {
    mmoLuaTokType type;
    const char *p; /* The name, the contents of a short string, or the operator. */
    size_t len;
} mmoLuaTok;

/* At s[*i] == '[' or ']': skip the bracket and the '=' after it, as skip_sep() of the Lua lexer. Return the number of
 * '=' if the next character is the same bracket (it is not skipped), else -1 - that number. */
static long mmoLuaSep(const char *s, size_t len, size_t *i) {
    char b = s[*i];
    long n = 0;
    (*i)++;
    while (*i < len && s[*i] == '=') {
        (*i)++;
        n++;
    }
    return *i < len && s[*i] == b ? n : -1 - n;
}

/* Skip a long string or a long comment of the level sep, after its open bracket, as read_long_string() of the Lua
 * lexer (LUA_COMPAT_LSTR 1: "[[" in a level 0 string does not compile). Return 0 if Lua does not compile it. */
static int mmoLuaSkipLong(const char *s, size_t len, size_t *i, long sep) {
    (*i)++;
    while (*i < len) {
        if (s[*i] == '[') {
            if (mmoLuaSep(s, len, i) == sep) {
                if (sep == 0) return 0;
                (*i)++;
            }
        } else if (s[*i] == ']') {
            if (mmoLuaSep(s, len, i) == sep) {
                (*i)++;
                return 1;
            }
        } else {
            (*i)++;
        }
    }
    return 0;
}

/* Read the next token of the Lua source s from *i, as the Lua 5.1 lexer (llex()) reads it in the C locale. */
static void mmoLuaNext(const char *s, size_t len, size_t *i, mmoLuaTok *t) {
    t->p = NULL;
    t->len = 0;
    while (*i < len) {
        unsigned char c = s[*i];
        if (isspace(c)) {
            (*i)++;
        } else if (c == '-' && *i + 1 < len && s[*i + 1] == '-') {
            *i += 2;
            if (*i < len && s[*i] == '[') {
                long sep = mmoLuaSep(s, len, i);
                if (sep >= 0) {
                    if (!mmoLuaSkipLong(s, len, i, sep)) {
                        t->type = MMO_LUA_BAD;
                        return;
                    }
                    continue;
                }
            }
            while (*i < len && s[*i] != '\n' && s[*i] != '\r') (*i)++;
        } else {
            break;
        }
    }
    if (*i >= len) {
        t->type = MMO_LUA_END;
        return;
    }
    unsigned char c = s[*i];
    size_t start = *i;
    if (isalpha(c) || c == '_') {
        while (*i < len && (isalnum((unsigned char)s[*i]) || s[*i] == '_')) (*i)++;
        t->type = MMO_LUA_NAME;
        t->p = s + start;
        t->len = *i - start;
        return;
    }
    if (isdigit(c) || (c == '.' && *i + 1 < len && isdigit((unsigned char)s[*i + 1]))) {
        while (*i < len && (isdigit((unsigned char)s[*i]) || s[*i] == '.')) (*i)++;
        if (*i < len && (s[*i] == 'e' || s[*i] == 'E')) {
            (*i)++;
            if (*i < len && (s[*i] == '+' || s[*i] == '-')) (*i)++;
        }
        while (*i < len && (isalnum((unsigned char)s[*i]) || s[*i] == '_')) (*i)++;
        t->type = MMO_LUA_NUM;
        return;
    }
    if (c == '\'' || c == '"') {
        int escape = 0;
        (*i)++;
        while (*i < len && s[*i] != (char)c) {
            if (s[*i] == '\n' || s[*i] == '\r') break;
            if (s[*i] == '\\') {
                escape = 1;
                (*i)++;
                if (*i < len && (s[*i] == '\n' || s[*i] == '\r')) {
                    char nl = s[*i];
                    (*i)++;
                    if (*i < len && (s[*i] == '\n' || s[*i] == '\r') && s[*i] != nl) (*i)++;
                    continue;
                }
                if (*i >= len) break;
            }
            (*i)++;
        }
        if (*i >= len || s[*i] != (char)c) {
            t->type = MMO_LUA_BAD;
            return;
        }
        t->type = escape ? MMO_LUA_RAWSTR : MMO_LUA_STR;
        t->p = s + start + 1;
        t->len = *i - start - 1;
        (*i)++;
        return;
    }
    if (c == '[') {
        long sep = mmoLuaSep(s, len, i);
        if (sep >= 0) {
            t->type = mmoLuaSkipLong(s, len, i, sep) ? MMO_LUA_RAWSTR : MMO_LUA_BAD;
            return;
        }
        if (sep != -1) {
            t->type = MMO_LUA_BAD;
            return;
        }
        t->type = MMO_LUA_OP;
        t->p = s + start;
        t->len = 1;
        return;
    }
    (*i)++;
    if ((c == '.' && *i < len && s[*i] == '.') ||
        ((c == '=' || c == '<' || c == '>' || c == '~') && *i < len && s[*i] == '=')) {
        (*i)++;
        if (c == '.' && *i < len && s[*i] == '.') (*i)++;
    }
    t->type = MMO_LUA_OP;
    t->p = s + start;
    t->len = *i - start;
}

/* Return 1 if the token t is the name or the operator str. */
static int mmoLuaIs(mmoLuaTok *t, mmoLuaTokType type, const char *str) {
    return t->type == type && t->len == strlen(str) && !memcmp(t->p, str, t->len);
}

/* Return 1 if the command name (and the subcommand sub, if not NULL) of a server.call() in a script can use any key
 * (mmoCmdUsesAnyKey()), or is not a command of the server now (a module can add it later). A container command
 * without a literal subcommand can use any key if one of its subcommands can. */
static int mmoLuaCommandUsesAnyKey(mmoLuaTok *name, mmoLuaTok *sub) {
    robj *argv[2];
    int argc = sub ? 2 : 1;
    argv[0] = createStringObject(name->p, name->len);
    if (sub) argv[1] = createStringObject(sub->p, sub->len);
    struct serverCommand *cmd = lookupCommand(argv, argc);
    for (int j = 0; j < argc; j++) decrRefCount(argv[j]);
    if (cmd == NULL || mmoScriptCommand(cmd) || mmoCmdUsesAnyKey(cmd)) return 1;
    if (sub || cmd->subcommands_ht == NULL) return 0;
    int any = 0;
    hashtableIterator iter;
    void *next;
    hashtableInitIterator(&iter, cmd->subcommands_ht, 0);
    while (!any && hashtableNext(&iter, &next)) {
        struct serverCommand *sc = next;
        any = mmoScriptCommand(sc) || mmoCmdUsesAnyKey(sc);
    }
    hashtableCleanupIterator(&iter);
    return any;
}

/* Return 1 if the Lua script or function library code (len bytes, the first line skipped if it is a shebang "#!") can
 * call a command that can use any key (mmoCmdUsesAnyKey()), 0 if it cannot. The check is static and conservative: a
 * Lua script runs a command only with call() or pcall() of the API tables "server" and "redis" (the same table), and
 * it can get these tables only by their global names, or with the global table, the environment of a function, the
 * loader of code or the debug library (_G, getfenv, setfenv, loadstring, load, debug, require, package, module, dofile,
 * loadfile). So the code cannot call such a command if, with the tokens of the Lua lexer (no comment or string
 * hides a token): no denied name is used as a variable, each use of "server" or "redis" as a variable is a field
 * access "server.<name>", and each "server.call" and "server.pcall" is called at once with a string literal without
 * escapes as the command name, of a command of the server that cannot use any key (for a container command, with a
 * string literal subcommand, or else all its subcommands). Each other form (a command name in a variable, a
 * concatenation, an alias of server.call, a field "server[...]") can call such a command: the script waits
 * (mmoWaitsFor()). A source that Lua does not compile runs no command. */
int mmOpsLuaUsesAnyKey(const char *code, size_t len) {
    static const char *deny[] = {"_G", "getfenv", "setfenv", "loadstring", "load", "debug", "require",
                                 "package", "module", "dofile", "loadfile", "_ENV", NULL};
    size_t i = 0;
    if (len >= 2 && code[0] == '#' && code[1] == '!') {
        while (i < len && code[i] != '\n') i++;
    }
    mmoLuaTok t, prev = {MMO_LUA_END, NULL, 0};
    for (;;) {
        mmoLuaNext(code, len, &i, &t);
        if (t.type == MMO_LUA_BAD) return 1;
        if (t.type == MMO_LUA_END) return 0;
        int var = t.type == MMO_LUA_NAME && !mmoLuaIs(&prev, MMO_LUA_OP, ".") && !mmoLuaIs(&prev, MMO_LUA_OP, ":");
        prev = t;
        if (!var) continue;
        for (int j = 0; deny[j]; j++)
            if (mmoLuaIs(&t, MMO_LUA_NAME, deny[j])) return 1;
        if (!mmoLuaIs(&t, MMO_LUA_NAME, "server") && !mmoLuaIs(&t, MMO_LUA_NAME, "redis")) continue;
        mmoLuaTok dot, field, open, name, after;
        mmoLuaNext(code, len, &i, &dot);
        if (!mmoLuaIs(&dot, MMO_LUA_OP, ".")) return 1;
        mmoLuaNext(code, len, &i, &field);
        if (field.type != MMO_LUA_NAME) return 1;
        prev = field;
        if (!mmoLuaIs(&field, MMO_LUA_NAME, "call") && !mmoLuaIs(&field, MMO_LUA_NAME, "pcall")) continue;
        mmoLuaNext(code, len, &i, &open);
        mmoLuaNext(code, len, &i, &name);
        size_t resume = i;
        mmoLuaNext(code, len, &i, &after);
        if (!mmoLuaIs(&open, MMO_LUA_OP, "(") || name.type != MMO_LUA_STR) return 1;
        if (!mmoLuaIs(&after, MMO_LUA_OP, ",") && !mmoLuaIs(&after, MMO_LUA_OP, ")")) return 1;
        mmoLuaTok sub, end, *subp = NULL;
        if (mmoLuaIs(&after, MMO_LUA_OP, ",")) {
            mmoLuaNext(code, len, &i, &sub);
            mmoLuaNext(code, len, &i, &end);
            if (sub.type == MMO_LUA_STR && (mmoLuaIs(&end, MMO_LUA_OP, ",") || mmoLuaIs(&end, MMO_LUA_OP, ")"))) subp = &sub;
        }
        if (mmoLuaCommandUsesAnyKey(&name, subp)) return 1;
        i = resume;
        prev = name;
    }
}

/* Return MM_SCRIPT_KEYSPACE_NO if the code (len bytes) of a script or a function library of the scripting engine
 * cannot call a command that can use any key, else MM_SCRIPT_KEYSPACE_YES: the check of a Lua body
 * (mmOpsLuaUsesAnyKey()) for the Lua engine of the server (a static module), YES for other engines (their code is not
 * known). Cached scripts and functions keep the result (evalScriptMMKeyspace(), fcallScriptMMKeyspace()). */
int mmOpsScriptKeyspace(scriptingEngine *engine, const char *code, size_t len) {
    ValkeyModule *module = engine ? scriptingEngineGetModule(engine) : NULL;
    if (module == NULL || !module->is_static_module || strcasecmp(scriptingEngineGetName(engine), "LUA"))
        return MM_SCRIPT_KEYSPACE_YES;
    return mmOpsLuaUsesAnyKey(code, len) ? MM_SCRIPT_KEYSPACE_YES : MM_SCRIPT_KEYSPACE_NO;
}

/* Return MM_SCRIPT_KEYSPACE_YES or MM_SCRIPT_KEYSPACE_NO for the script or function of the script command cmd with argv
 * (mmOpsScriptKeyspace()), or -1 if the script is not known (NOSCRIPT, no such function, a body that does not compile):
 * it runs no command. */
static int mmoScriptState(struct serverCommand *cmd, robj **argv, int argc) {
    if (argc < 2) return -1;
    if (cmd->proc == fcallCommand || cmd->proc == fcallroCommand) return fcallScriptMMKeyspace(argv[1]);
    return evalScriptMMKeyspace(argv[1], cmd->proc == evalShaCommand || cmd->proc == evalShaRoCommand);
}

/* Return 1 if the command cmd with argv in the database dbid waits for all pending frames to apply before it runs
 * (mmOpsClientWaits()): a command that can use any key (mmoNeedsAll()), and a script or a function call that can call
 * such a command (MM_SCRIPT_KEYSPACE_YES, mmOpsLuaUsesAnyKey()) when a key that it did not declare has pending frames
 * (mmoPendingOutside()). A script cannot wait in the middle: a command in it that can use any key applied all pending
 * frames in one step and stopped the event loop. Before, a script learned this from its runs, so its first run with
 * a new branch (DBSIZE after GET) applied all pending frames in one step; the static check of its body has no such
 * gap. A script that cannot call such a command (MM_SCRIPT_KEYSPACE_NO) runs at once, also on its first run, and
 * applies the pending frames of its declared keys (mmoFlushForCommand()), and each command in it those of its own
 * keys: if all scripts waited, a node that catches up would apply the keys on hold at each script (mmoHoldKeep()), so
 * a key with a long log would get a rewind for each script, and each script would wait for all pending keys. */
static int mmoWaitsFor(struct serverCommand *cmd, robj **argv, int argc, int dbid) {
    if (mmoScriptCommand(cmd))
        return mmoScriptState(cmd, argv, argc) == MM_SCRIPT_KEYSPACE_YES && mmoPendingOutside(cmd, argv, argc, dbid);
    return mmoNeedsAll(cmd, argv, argc, dbid);
}

/* Apply the pending frames that the command cmd with argv in the database dbid can see (mmOpsFlushPendingClient()). A
 * module command with the getkeys-api flag applies the pending frames of the keys that its callback finds, or all if it
 * finds none (mmoNeedsAll()), with one call of the callback. */
static void mmoFlushForCommand(struct serverCommand *cmd, robj **argv, int argc, int dbid) {
    if (mmoModuleGetKeys(cmd)) {
        mmoFlushKeysOf(cmd, argv, argc, dbid, 1);
        return;
    }
    if (mmoNeedsAll(cmd, argv, argc, dbid)) {
        mmOpsFlushPending();
        return;
    }
    if (cmd->key_specs_num) mmoFlushKeysOf(cmd, argv, argc, dbid, 0);
}

/* EXEC: apply the pending frames of the watched keys of c (a pending frame of a watched key then fails the EXEC, as
 * before the slices) and of the keys of each queued command. */
static void mmoFlushWatchedKey(serverDb *db, robj *key) {
    mmoKey *k = server.mm_ops_pending ? mmoKeyGet(db->id, key, 0) : NULL;
    if (k == NULL || k->npend == 0) return;
    mmoKeyFlush(k);
    mmoKeyDropIfEmpty(k);
}

static void mmoFlushForExec(client *c) {
    if (c->mstate == NULL) return;
    forEachWatchedKey(c, mmoFlushWatchedKey);
    int dbid = c->db->id;
    for (int j = 0; j < c->mstate->count && server.mm_ops_pending; j++) {
        multiCmd *mc = &c->mstate->commands[j];
        if (mc->cmd->proc == selectCommand) {
            long long id;
            if (mc->argc > 1 && getLongLongFromObject(mc->argv[1], &id) == C_OK && id >= 0 && id < server.dbnum) dbid = (int)id;
            continue;
        }
        mmoFlushForCommand(mc->cmd, mc->argv, mc->argc, dbid);
    }
}

/* Return 1 if a command of the EXEC of c waits for all pending frames (mmoWaitsFor()). */
static int mmoExecNeedsAll(client *c) {
    if (c->mstate == NULL) return 0;
    int dbid = c->db->id;
    for (int j = 0; j < c->mstate->count; j++) {
        multiCmd *mc = &c->mstate->commands[j];
        if (mc->cmd->proc == selectCommand) {
            long long id;
            if (mc->argc > 1 && getLongLongFromObject(mc->argv[1], &id) == C_OK && id >= 0 && id < server.dbnum) dbid = (int)id;
            continue;
        }
        if (mmoWaitsFor(mc->cmd, mc->argv, mc->argc, dbid)) return 1;
    }
    return 0;
}

/* Return 1 if keys have pending frames on a multi-master node (not in a pause of the replication: pauseActions()
 * applies all before it, and nothing applies during it). */
static int mmoHasPending(void) {
    return server.active_replica && server.multi_master && server.mm_ops_pending &&
           (mmoOffWaits() || (mmo.pending && listLength(mmo.pending))) && !isPausedActions(PAUSE_ACTION_REPLICA);
}

/* Return 1 while all pending frames apply before other work: client commands wait for them (mmOpsClientWaits()),
 * module timers or threads wait for them (mmOpsModuleWait()), a thread asked for them (mmOpsModuleWaitAsk()), or a
 * module is loaded (mmOpsKeyspaceModule()) and keys have pending frames.
 * Meanwhile no key stays on hold (mmoHoldKeep()) and the links stop before their first command. */
int mmOpsDraining(void) {
    return (mmo.drain_ids && listLength(mmo.drain_ids)) || mmo.wait_timers || mmo.wait_threads || mmo.wait_ask ||
           ((mmo.keyspace_modules || mmoOffWaits()) && mmoHasPending());
}

/* Return 1 if the command cmd (not a queued command of a MULTI) can use the data, so it can run module callbacks that
 * read the keyspace (keyspace notifications, key-miss events): a command with keys, a command without keys that uses
 * the data (mmoKeylessUsesData()), a script and EXEC. */
static int mmoUsesData(struct serverCommand *cmd) {
    return cmd->key_specs_num > 0 || mmoKeylessUsesData(cmd) || mmoScriptCommand(cmd) || cmd->proc == execCommand;
}

/* Return 1 if the command of client c waits for all pending frames to apply (blockPostponeClient() in
 * processCommand()): a command that can use any key (mmoNeedsAll(); DBSIZE, SCAN, KEYS, RANDOMKEY, FLUSHALL, SAVE,
 * DEBUG, module commands without complete key specs), a script or a function call that can call such a command when a
 * key that it did not declare has pending frames (mmoWaitsFor()), or an EXEC with such a command. While a module is
 * loaded (mmOpsKeyspaceModule()), each command that uses the data waits (mmoUsesData()): a keyspace notification of its
 * write runs a callback of the module in the command, the callback can call such a command, and it cannot wait. Before,
 * such a command applied all pending frames in one step, also of the keys on hold, and the event loop stopped for all
 * their rewinds (200 ms and more on a node that catches up after a full sync). While a command waits, the keys on hold
 * apply as other pending keys (mmoHoldKeep()), in the slices at the start of each event loop turn
 * (replicationMMLinkSlicesStart()), one key at a time, and the links do not start new input
 * (replicationMMLinkSliceEnds()), so no new pending frame comes. When no pending frame remains, the commands run again
 * (mmOpsDrainRelease()), before the links go on. So the command sees each frame that this node got before it, as
 * before, and no turn of the event loop applies more than one slice and one key. The commands of the links and of the
 * replicas, and RREPLAY, REPLCONF and PING never wait. In a script, a module command or an EXEC that waited, no pending
 * frame remains. */
int mmOpsClientWaits(client *c) {
    if (!mmoHasPending() || mmo.applying) return 0;
    struct serverCommand *cmd = c->cmd;
    if (cmd->proc == rreplayCommand || cmd->proc == replconfCommand || cmd->proc == pingCommand) return 0;
    if (c->flag.primary || c->flag.replica || replicationMMLinkSlices(c)) return 0;
    if (c->flag.multi && cmd->proc != execCommand) return 0;
    int waits = cmd->proc == execCommand ? mmoExecNeedsAll(c) : mmoWaitsFor(cmd, c->argv, c->argc, c->db->id);
    if (!waits && !(mmo.keyspace_modules && mmoUsesData(cmd))) return 0;
    if (mmo.drain_ids == NULL) mmo.drain_ids = listCreate();
    void *id = (void *)(uintptr_t)c->id;
    if (listSearchKey(mmo.drain_ids, id) == NULL) listAddNodeTail(mmo.drain_ids, id);
    mmo.drain_waits++;
    return 1;
}

/* At the start of an event loop turn, after its pending slice (replicationMMLinkSlicesStart()): if commands, module
 * timers or threads wait (mmOpsClientWaits(), mmOpsModuleWait()) and no pending frame remains, the commands run again
 * in this turn and the threads wake up (moduleMMDrained()). Return 1 if something waited: the links go on with their
 * input in the next turn, and not before the woken module timers and threads ran (mmOpsDraining()). When
 * multi-master is off (blockedBeforeSleep()), they run again at once. */
int mmOpsDrainRelease(void) {
    if (!mmOpsDraining()) return 0;
    if (mmoHasPending()) return 0;
    int waited = (mmo.drain_ids && listLength(mmo.drain_ids)) || mmo.wait_timers || mmo.wait_threads || mmo.wait_ask;
    while (mmo.drain_ids && listLength(mmo.drain_ids)) {
        listNode *ln = listFirst(mmo.drain_ids);
        client *c = lookupClientByID((uint64_t)(uintptr_t)listNodeValue(ln));
        listDelNode(mmo.drain_ids, ln);
        if (c && c->flag.blocked && c->bstate && c->bstate->btype == BLOCKED_POSTPONE) unblockClient(c, 1);
    }
    mmo.wait_ask = 0;
    if (mmo.wait_threads) moduleMMDrained();
    return waited;
}

/* A module that is not static loaded: delta 1 (moduleInitPostOnLoadResolved()). It unloads: delta -1. A module can
 * call a command that can use any key (DBSIZE, SCAN, KEYS, a module command without complete key specs;
 * mmoCmdUsesAnyKey()) with RM_Call() in a
 * callback that cannot wait (a keyspace notification or another server event, a callback of the event loop, of a
 * blocked client or of INFO). The server cannot know before the call if a module does it: a module that did not call
 * such a command can call it in its next callback. Before, the server learned it from the first such call of each
 * module, and that call applied all pending frames in one step. So each loaded module that did not declare
 * VALKEYMODULE_OPTIONS_MM_NO_ANYKEY counts as one that calls it
 * (INFO mm_ops_keyspace_modules), and while one is loaded, all pending frames apply before other work
 * (mmOpsDraining()): no key stays on hold, the links stop before their first command while keys have pending frames,
 * and each client command that uses the data waits (mmOpsClientWaits()). So a callback in a client command that uses
 * the data sees no pending frame, and another callback (serverCron, expire, eviction, the event loop, a command
 * without keys such as INFO) applies in one step at most the late frames that the links read in the current event
 * loop turn, as an input batch did before the slices (mmOpsBatchFull()), not the frames of the keys on hold. The cost
 * while keys have pending frames: a key with a long log gets one rewind for each input batch with late frames of it,
 * and the clients wait. A static module (the Lua engine) runs commands only for the scripts, which wait before they
 * start (mmoWaitsFor()). */
void mmOpsKeyspaceModule(int delta) {
    if (delta > 0)
        mmo.keyspace_modules++;
    else if (mmo.keyspace_modules)
        mmo.keyspace_modules--;
}

/* Return 1 while a module timer or thread that waits for the pending frames (mmOpsModuleWait()) must go on waiting. */
int mmOpsModuleWaiting(void) {
    return mmoHasPending();
}

/* A module timer (thread 0) or a thread-safe context lock (thread 1) of a module that is not static: it can call a
 * command that can use any key (mmOpsKeyspaceModule()). Return 1 if keys have pending frames: the timer stays and runs after them
 * (moduleTimerHandler()), the thread waits for them (moduleMMThreadWait(), mmOpsModuleWaitDone()), and all pending
 * frames apply in the slices of the next event loop turns (mmOpsDraining()). A timer or a thread cannot wait in a
 * command, but it can wait before its callback or its lock: so its call sees each frame that this node got, and no
 * turn of the event loop applies all pending frames in one step (mm-pending-client). The links stay stopped until the
 * waiting timers ran and the waiting threads took the lock (mmOpsDrainRelease()): no new pending frame comes before
 * them, so a timer or a thread is not delayed again and again while the node catches up. */
int mmOpsModuleWait(int thread) {
    if (!mmoHasPending()) return 0;
    if (thread || !mmo.wait_timers) mmo.module_waits++;
    if (thread)
        mmo.wait_threads++;
    else
        mmo.wait_timers = 1;
    return 1;
}

/* A thread that waited (mmOpsModuleWait()) has the lock. */
void mmOpsModuleWaitDone(int thread) {
    if (thread && mmo.wait_threads) mmo.wait_threads--;
}

/* The end of a pass of the module timers (moduleTimerHandler()): skipped is 1 if timers wait for the pending frames
 * (mmOpsModuleWait()). When none waits, the links go on. */
void mmOpsModuleTimersWait(int skipped) {
    mmo.wait_timers = skipped;
}

/* A thread did not take the lock with a try (RM_ThreadSafeContextTryLock()) because keys have pending frames: all
 * pending frames apply in the slices of the next event loop turns (mmOpsDraining()), so a later try gets the lock. */
void mmOpsModuleWaitAsk(void) {
    if (!mmoHasPending()) return;
    mmo.wait_ask = 1;
    mmo.module_waits++;
}

/* Before a client command (call()), with pending frames that wait for the next slices: a command with keys applies the
 * pending frames of its keys, so it reads and writes each key as if the batch had applied in one step. A script or a
 * function call applies the pending frames of its declared keys, and each command that it runs applies the pending
 * frames of its own keys (this function runs again in call()); a script that can call a command that can use any key
 * waited for all pending frames (mmoWaitsFor()). EXEC applies the pending frames of the watched keys and of the keys of
 * its queued commands. A command that can use keys that are not in its arguments (module commands without complete key
 * specs, commands with movable keys, MOVE and COPY to another database), or a command without keys that reads or writes
 * the data, or that can save it (SAVE, BGSAVE, SYNC, DEBUG, SHUTDOWN, mmoKeylessUsesData()), applies all pending
 * frames. A client command waited for them in processCommand() (mmOpsClientWaits()), a script that can call such a
 * command before it started (mmoWaitsFor()), a module timer or thread before its callback or its lock
 * (mmOpsModuleWait()), so this applies them in one step only for a call in a module callback out of a client command
 * that uses the data (mmOpsKeyspaceModule()): at most the late frames of one input batch. Other commands without keys
 * (INFO, SELECT, MULTI, PUBLISH, LATENCY, SLOWLOG, CONFIG GET, CLIENT LIST) apply none: INFO then shows the pending
 * keys (mm_ops_pending_keys). */
void mmOpsFlushPendingClient(client *c) {
    struct serverCommand *cmd = c->cmd;
    if (!server.mm_ops_pending || mmo.applying || isPausedActions(PAUSE_ACTION_REPLICA)) return;
    int unit = server.execution_nesting == 0;
    if (unit) enterExecutionUnit(1, 0);
    if (cmd->proc == execCommand)
        mmoFlushForExec(c);
    else
        mmoFlushForCommand(cmd, c->argv, c->argc, c->db->id);
    if (unit) {
        exitExecutionUnit();
        postExecutionUnitOperations();
    }
}

/* Before the payload of an RREPLAY frame that is not MMOP: apply the pending frames of the keys that it uses, so it sees
 * them in the log (an old full write undoes the newer entries). A payload without keys, or of no database, applies all
 * pending frames. The other keys keep their pending frames to the end of the batch. */
void mmOpsFlushPendingFor(struct serverCommand *cmd, robj **argv, int argc, int dbid) {
    if (!server.mm_ops_pending || mmo.applying) return;
    mmoFlushKeysOf(cmd, argv, argc, dbid, 1);
}

/* A module reads the key key of the database dbid (RM_OpenKey(), RM_KeyExists()): apply the pending frames of the key
 * first, as before a client command with the key (mmoFlushKeysOf()). Before, a module callback out of a client command
 * (cron, expire, eviction, a keyspace notification of a replayed write) read the value without the late frames that
 * the node got. The cost is the rewind of one key, as for a client command. In a keyspace notification of a write the
 * rewind runs inside the write, also a pending full write of the key (replicationMMApplyPendingWrite() keeps the state
 * of the outer write apart, mmOpsRestoreNewer() its wrap); not in the runs of a rewind (mmo.applying). */
void mmOpsFlushPendingKey(int dbid, robj *key) {
    if (!server.mm_ops_pending || mmo.applying || isPausedActions(PAUSE_ACTION_REPLICA)) return;
    mmoOffApplyKey(dbid, key);
    mmoKey *k = mmoKeyGet(dbid, key, 0);
    if (k == NULL || k->npend == 0 || k->busy) return;
    int unit = server.execution_nesting == 0;
    if (unit) enterExecutionUnit(1, 0);
    mmoKeyFlush(k);
    mmoKeyDropIfEmpty(k);
    mmo.module_reads++;
    if (unit) {
        exitExecutionUnit();
        postExecutionUnitOperations();
    }
}

/* A module reads all keys (RM_DbSize(), RM_Scan(), RM_RandomKey()), or calls a command that can use any key in a write
 * of a peer (RM_Call(), call() applies none there): apply all pending frames first, as before such a client command
 * (mmoFlushForCommand()). A module that is not static and did not declare VALKEYMODULE_OPTIONS_MM_NO_ANYKEY keeps the
 * node in the drain mode (mmOpsKeyspaceModule()): in its own commands, timers and thread locks no frame is pending,
 * and in other callbacks at most the frames of one input batch. A module with the option breaks it here when frames
 * are pending (mmOpsNoAnyKeyBreach()): the keys on hold apply too, in one step. */
void mmOpsFlushPendingAll(void) {
    if (!server.mm_ops_pending || mmo.applying || isPausedActions(PAUSE_ACTION_REPLICA)) return;
    if (!mmoOffWaits() && (mmo.pending == NULL || listLength(mmo.pending) == 0)) return;
    mmo.module_reads++;
    mmOpsFlushPending();
}

/* Return 1 if the command of the client c (a command that a module runs with ValkeyModule_Call()) can use keys that
 * are not in its arguments (mmoNeedsAll()). */
int mmOpsCmdUsesAnyKey(client *c) {
    return c->cmd && mmoNeedsAll(c->cmd, c->argv, c->argc, c->db->id);
}

/* A module adds or removes a command, or sets the key specs of a command (moduleCreateCommandProxy(),
 * VM_SetCommandInfo(), moduleUnregisterCommands()). A cached script or function keeps the result of the check of its
 * body (mmOpsScriptKeyspace()), and the check depends on the key specs of the module commands that the body calls
 * (mmoCmdUsesAnyKey()): a module command with complete key specs is safe, an unknown command or another module command
 * is not. So a change of the module commands makes the cached results old (mmOpsCommandGen()): a module that unloads
 * and a module that loads a command of the same name without key specs would else let a script run at once that can
 * call a command that can use any key. */
void mmOpsModuleCommandsChanged(void) {
    mmo.cmd_gen++;
}

/* Return the count of changes of the module commands (mmOpsModuleCommandsChanged()). A cached script or function
 * checks its body again when the count changed since its last check. */
unsigned long long mmOpsCommandGen(void) {
    return mmo.cmd_gen;
}

/* A module that declared VALKEYMODULE_OPTIONS_MM_NO_ANYKEY reads all keys or calls a command that can use any key. Return
 * 1 and count it (INFO mm_ops_noanykey_breaks) if frames are pending, so the read applies them in one step, also the
 * keys on hold: the node is not in the drain mode for such a module. */
int mmOpsNoAnyKeyBreach(void) {
    if (!mmoHasPending() || mmo.applying) return 0;
    mmo.noanykey_breaks++;
    return 1;
}

/* Return 1 if MMOP <key> <ts> <origin> <command> <args...> is valid (mmoParse() gives an entry), else 0. */
int mmOpsFrameIsValid(robj **argv, int argc) {
    mmoEntry *x = mmoParse(argv, argc);
    if (x == NULL) return 0;
    mmoEntryFree(x);
    return 1;
}

/* Apply MMOP of an RREPLAY frame. A write that is not newer than the full write of its target is lost.
 * Return 1 if the write was applied or waits to apply (mmoQueue()), 0 if it was lost or the log has it, -1 if the frame
 * is not valid. */
int mmOpsApplyFrame(int dbid, robj **argv, int argc) {
    mmoEntry *x = mmoParse(argv, argc);
    if (x == NULL) return -1;
    mmoKey *k = mmoKeyGet(dbid, argv[1], 1);
    if (!mmoFresh(k, x)) {
        mmo.lost++;
        mmoEntryFree(x);
        mmoKeyDropIfEmpty(k);
        return 0;
    }
    int q = mmoQueue(k, x);
    if (q < 0 && k->npend) mmoKeyFlush(k);
    int r = q >= 0 ? q : mmoApplyNow(k, x, 1) != 0;
    mmoKeyDropIfEmpty(k);
    return r;
}

static int mmoClientAllowed(client *c) {
    if (c->id == CLIENT_ID_AOF || c->flag.primary) return 1;
    if (!server.active_replica || !server.multi_master_config) return 0;
    return c->slot_migration_job && isImportSlotMigrationJob(c->slot_migration_job);
}

/* MMOP <key> <ts> <origin> <command> [arg ...]
 * A partial write of a multi-master node, from the AOF load, the primary link or the import stream of an atomic slot
 * migration. These streams send it only when it is the newest write of the log of its key. */
void mmopCommand(client *c) {
    if (!mmoClientAllowed(c)) {
        addReplyError(c, "MMOP is only for the AOF load, an atomic slot migration and the primary link of a multi-master node");
        return;
    }
    replicationMMNoteFrameReceived(c, 0);
    for (int j = 1; j < c->argc; j++) {
        if (sdsEncodedObject(c->argv[j])) continue;
        robj *dec = getDecodedObject(c->argv[j]);
        decrRefCount(c->argv[j]);
        c->argv[j] = dec;
    }
    mmoEntry *x = mmoParse(c->argv, c->argc);
    if (x == NULL) {
        addReplyError(c, "MMOP is not valid");
        return;
    }
    mmoKey *k = mmoKeyGet(c->db->id, c->argv[1], 1);
    if (mmoInsert(k, x, 0, NULL) == 0) mmoEntryFree(x);
    mmoKeyDropIfEmpty(k);
    server.dirty++;
    addReply(c, shared.ok);
}

/* ---------------------------------------------------------------------------------------------------------------- */

static int mmoLocalContext(client *c) {
    if (!server.active_replica || !server.multi_master || server.loading) return 0;
    if (mmo.applying || server.rreplay_exec_depth > 0 || c->id == CLIENT_ID_AOF) return 0;
    client *cc = server.current_client;
    if (cc == NULL || cc->flag.primary || cc->flag.replica || cc->slot_migration_job) return 0;
    return 1;
}

/* Return 1 while a command runs as a partial write: from mmOpsBeforeCall() to mmOpsAfterCall(), or a run of the log. */
int mmOpsApplying(void) {
    return mmo.applying > 0;
}

/* Return 1 if the log of the key has an entry that is newer than the clock (ts, tb) (tb NULL: before all clocks with the
 * time ts). */
int mmOpsHasNewer(int dbid, robj *key, uint64_t ts, const char *tb) {
    mmoKey *k = mmoKeyGet(dbid, key, 0);
    if (k == NULL || k->n == 0) return 0;
    const mmoEntry *last = mmoAt(k, k->n - 1);
    return mmoClockAfter(last->ts, last->tb, ts, tb);
}

/* Return the clock of the newest entry of the log of the key, or 0 if the key has no log. */
uint64_t mmOpsNewestClock(int dbid, robj *key) {
    mmoKey *k = mmoKeyGet(dbid, key, 0);
    if (k == NULL || k->n == 0) return 0;
    return mmoAt(k, k->n - 1)->ts;
}

/* Return the clock of the newest entry of the log of the key (elem NULL), or of the element elem of the key, and its
 * tie-break in *tb. 0 if there is none. */
uint64_t mmOpsNewestWrite(int dbid, robj *key, sds elem, const char **tb) {
    mmoKey *k = mmoKeyGet(dbid, key, 0);
    mmoEntry *en = NULL;
    if (k != NULL && k->n) en = elem ? mmoElemNewest(k, elem) : mmoAt(k, k->n - 1);
    if (en == NULL) return 0;
    *tb = en->tb;
    return en->ts;
}

/* The members of one ZADD: the keys belong to the arguments of the command. */
static dictType mmoMemberDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = zfree,
};

/* ZADD key GT|LT ... with more than one member: put the score and the member that count for each member, in the order of
 * the command, in *pairs (indexes of the scores in in), and return their number. For a member that comes two times it is
 * the highest score (GT) or the lowest (LT). Return 0 for another command, one member, INCR or a score that is not
 * valid (the command then fails and changes nothing). */
static int mmoZaddPairs(struct serverCommand *cmd, robj **in, int inc, int **pairs, int *first) {
    if (cmd->proc != zaddCommand) return 0;
    int i = 2, gt = 0, lt = 0;
    for (; i < inc; i++) {
        sds opt = objectGetVal(in[i]);
        if (!strcasecmp(opt, "INCR")) return 0;
        if (!strcasecmp(opt, "GT"))
            gt = 1;
        else if (!strcasecmp(opt, "LT"))
            lt = 1;
        else if (strcasecmp(opt, "NX") && strcasecmp(opt, "XX") && strcasecmp(opt, "CH"))
            break;
    }
    if (gt == lt || inc - i < 4 || (inc - i) % 2) return 0;
    *first = i;
    int n = 0, valid = 1;
    int *p = zmalloc(sizeof(int) * ((inc - i) / 2));
    dict *seen = dictCreate(&mmoMemberDictType);
    for (int j = i; valid && j < inc; j += 2) {
        double score, old;
        valid = getDoubleFromObject(in[j], &score) == C_OK && !isnan(score);
        if (!valid) break;
        dictEntry *existing, *de = dictAddRaw(seen, objectGetVal(in[j + 1]), &existing);
        if (de) {
            dictSetSignedIntegerVal(de, n);
            p[n++] = j;
            continue;
        }
        int at = (int)dictGetSignedIntegerVal(existing);
        getDoubleFromObject(in[p[at]], &old);
        if (gt ? score > old : score < old) p[at] = j;
    }
    dictRelease(seen);
    if (!valid) {
        zfree(p);
        return 0;
    }
    *pairs = p;
    return n;
}

/* Return 1 if the element write en, whose undo record has the score before the write, changed the score. */
static int mmoZsetChanged(serverDb *db, robj *key, const mmoEntry *en) {
    robj *o = dbFind(db, objectGetVal(key));
    double score, old;
    if (o == NULL || o->type != OBJ_ZSET || zsetScore(o, en->elem, &score) == C_ERR) return 0;
    if (!(en->flags & MMO_EXISTED)) return 1;
    memcpy(&old, en->bytes, sizeof(old));
    return score != old;
}

/* Start a local partial write: take its clock, expire the key if its TTL is before that clock (as every node does when
 * it applies the write), and keep the undo record. */
int mmOpsBeforeCall(client *c, mmOpsCall *mc) {
    mc->active = 0;
    if (c->cmd == NULL || !mmoCommandIsPartial(c) || !mmoLocalContext(c)) return 0;
    int pfmerge = c->cmd->proc == pfmergeCommand;
    int inc = pfmerge ? 3 : c->argc;
    robj **in = zmalloc(sizeof(robj *) * inc);
    if (pfmerge) {
        in[0] = createStringObject("HLLMERGE", 8);
        in[1] = getDecodedObject(c->argv[1]);
        in[2] = createStringObject("", 0);
    } else {
        for (int i = 0; i < c->argc; i++) in[i] = getDecodedObject(c->argv[i]);
        if (c->cmd->proc == increxCommand && !mmoIncrexForm(&in, &inc, c->db, in[1])) {
            for (int i = 0; i < inc; i++) decrRefCount(in[i]);
            zfree(in);
            return 0;
        }
    }
    sds elem = NULL;
    int *pairs = NULL, first = 0;
    int npairs = pfmerge ? 0 : mmoZaddPairs(c->cmd, in, inc, &pairs, &first);
    robj **one = NULL;
    if (npairs) {
        one = zmalloc(sizeof(robj *) * (first + 2));
        memcpy(one, in, sizeof(robj *) * first);
        one[first] = in[pairs[0]];
        one[first + 1] = in[pairs[0] + 1];
    }
    int kind = pfmerge ? MMO_STRING : mmoInnerKind(one ? one : in, one ? first + 2 : inc, &elem);
    if (kind < 0) {
        zfree(one);
        zfree(pairs);
        for (int i = 0; i < inc; i++) decrRefCount(in[i]);
        zfree(in);
        return 0;
    }
    serverDb *db = c->db;
    uint64_t ts = replicationMMNextLocalClock();
    robj *o = dbFind(db, objectGetVal(c->argv[1]));
    long long when = o ? getExpire(db, c->argv[1]) : -1;
    if (when != -1 && when < (long long)(ts / 1000)) {
        mstime_t snapshot = server.cmd_time_snapshot;
        server.cmd_time_snapshot = (mstime_t)(ts / 1000);
        lookupKeyWriteWithFlags(db, c->argv[1], LOOKUP_NOTOUCH);
        server.cmd_time_snapshot = snapshot;
        ts = replicationMMNextLocalClock();
    }
    sds tb = mmoOwnTieBreak();
    mmoEntry *en = mmoEntryNew(ts, tb, kind, elem, one ? one : in, one ? first + 2 : inc);
    mc->more = NULL;
    mc->more_count = 0;
    if (en && npairs > 1) mc->more = zmalloc(sizeof(void *) * (npairs - 1));
    for (int i = 1; mc->more && i < npairs; i++) {
        one[first] = in[pairs[i]];
        one[first + 1] = in[pairs[i] + 1];
        kind = mmoInnerKind(one, first + 2, &elem);
        mmoEntry *x = mmoEntryNew(replicationMMNextLocalClock(), tb, kind, elem, one, first + 2);
        if (x == NULL) continue;
        if (dbFind(db, objectGetVal(c->argv[1]))) mmoCaptureElement(db, c->argv[1], x);
        mc->more[mc->more_count++] = x;
    }
    zfree(one);
    zfree(pairs);
    sdsfree(tb);
    mmoKey *lk = en && en->kind == MMO_STRING ? mmoKeyGet(db->id, c->argv[1], 0) : NULL;
    if (en && en->kind == MMO_STRING)
        mmoCaptureString(db, c->argv[1], en, in, inc, lk && lk->n ? mmoAt(lk, lk->n - 1) : NULL);
    else if (en)
        mmoCaptureElement(db, c->argv[1], en);
    mc->key = in[1];
    incrRefCount(mc->key);
    for (int i = 0; i < inc; i++) decrRefCount(in[i]);
    zfree(in);
    if (en == NULL) {
        decrRefCount(mc->key);
        mc->key = NULL;
        return 0;
    }
    mc->dbid = db->id;
    mc->dirty = server.dirty;
    mc->entry = en;
    mc->active = 1;
    mmo.applying++;
    return 1;
}

/* End a local partial write: a write that changed the data set is added at the end of the log of its key. */
void mmOpsAfterCall(client *c, mmOpsCall *mc) {
    mmo.applying--;
    mmoEntry *en = mc->entry;
    if (server.dirty == mc->dirty) {
        mmoEntryFree(en);
        for (int i = 0; i < mc->more_count; i++) mmoEntryFree(mc->more[i]);
        mc->entry = NULL;
        mc->more_count = 0;
        return;
    }
    if (mc->more_count) {
        int n = 0;
        for (int i = -1; i < mc->more_count; i++) {
            mmoEntry *x = i < 0 ? en : mc->more[i];
            if (!mmoZsetChanged(c->db, mc->key, x)) {
                mmoEntryFree(x);
                continue;
            }
            x->flags |= MMO_CHANGED;
            mmoKey *k = mmoKeyGet(mc->dbid, mc->key, 1);
            mmoInsertAt(k, k->n, x);
            if (n++ == 0)
                mc->entry = x;
            else
                mc->more[n - 2] = x;
        }
        if (n == 0) mc->entry = NULL;
        mc->more_count = n ? n - 1 : 0;
        return;
    }
    en->flags |= MMO_CHANGED;
    if (mmoIsHll(en)) mmoHllCanon(c->db, mc->key);
    if (en->cmd == MMO_CMD_HLLMERGE) {
        robj *o = dbFind(c->db, objectGetVal(mc->key));
        if (o == NULL || o->type != OBJ_STRING) {
            mmoEntryFree(en);
            mc->entry = NULL;
            return;
        }
        robj *v = mmoArgObj(o);
        sdsfree(en->args);
        en->args = mmoPackArgs(&v, 1);
        decrRefCount(v);
    }
    mmoKey *k = mmoKeyGet(mc->dbid, mc->key, 1);
    size_t pos = mmoUpper(k, en->ts, en->tb);
    while (k->n > pos) {
        mmoFreeAt(k, k->n - 1);
    }
    mmoInsertAt(k, k->n, en);
}

/* Propagate a local partial write as MMOP, with the clock of the write. PFMERGE goes out as HLLMERGE with the result:
 * each node merges it into its value. A ZADD with GT or LT goes out as one MMOP for each member that it changed. */
void mmOpsPropagate(mmOpsCall *mc, int target, int slot) {
    if (mc->entry == NULL) return;
    for (int m = -1; m < mc->more_count; m++) {
        mmoEntry *en = m < 0 ? mc->entry : mc->more[m];
        int argc;
        robj **argv = mmoEntryArgv(mc->key, en, &argc);
        server.mm_op_ts = en->ts;
        alsoPropagate(mc->dbid, argv, argc, target, slot);
        for (int i = 0; i < argc; i++) decrRefCount(argv[i]);
        zfree(argv);
    }
}

void mmOpsCallRelease(mmOpsCall *mc) {
    if (mc->key) decrRefCount(mc->key);
    zfree(mc->more);
    memset(mc, 0, sizeof(*mc));
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* The elements that a write of a hash or a sorted set stamps with its clock (replicationMMWriteElems()): HSET, HSETNX,
 * HDEL, HSETEX, the field TTL writes, HGETDEL, ZADD without INCR and ZREM change only these elements. Return the number
 * of elements (*elems, free with mmoFreeElems()), or 0 for another write. */
static int mmoWriteElems(struct serverCommand *cmd, robj **argv, int argc, sds **elems, int *kind) {
    *elems = NULL;
    if (cmd->group != COMMAND_GROUP_HASH && cmd->group != COMMAND_GROUP_SORTED_SET) return 0;
    *kind = cmd->group == COMMAND_GROUP_HASH ? MMO_HASH : MMO_ZSET;
    return replicationMMWriteElems(cmd, argv, argc, elems);
}

static void mmoFreeElems(sds *elems, int n) {
    for (int i = 0; i < n; i++) sdsfree(elems[i]);
    zfree(elems);
}

static int mmoFoldKeeps(mmoKey *k, size_t pos, robj *payload, mmoEntry ***e, size_t *n, robj **now);
static int mmoFoldKept(mmoKey *k, mmoSavedKey *sk);

static void mmoSaveKey(mmoSaved *s, mmoKey *k, struct serverCommand *cmd, robj **argv, int argc) {
    size_t pos = mmoUpper(k, s->ts, s->tb);
    mmoSavedKey sk = {0};
    sk.mk = mmoComposeKeyObj(k->dbid, k->key);
    sk.key_level = 1;
    if (cmd) sk.nelems = mmoWriteElems(cmd, argv, argc, &sk.elems, &sk.elem_kind);
    if (pos < k->n && sk.nelems && mmoTailIsLocal(k, pos, sk.elem_kind, s->ts, s->tb)) sk.key_level = 0;
    if (pos < k->n && mmo.fold_payload && sk.nelems == 0 && mmoFoldKeeps(k, pos, mmo.fold_payload, &sk.e, &sk.n, &sk.now)) {
        s->keys = zrealloc(s->keys, sizeof(mmoSavedKey) * (s->nkeys + 1));
        s->keys[s->nkeys++] = sk;
        return;
    }
    sk.e = pos < k->n ? mmoUndoTail(k, pos, sk.key_level, sk.elem_kind, sk.elems, sk.nelems, &sk.n) : NULL;
    s->keys = zrealloc(s->keys, sizeof(mmoSavedKey) * (s->nkeys + 1));
    s->keys[s->nkeys++] = sk;
}

static mmoSaved *mmoSavedNew(uint64_t ts, const char *tie_break) {
    mmoSaved *s = zcalloc(sizeof(*s));
    s->ts = ts;
    s->tb = sdsnew(tie_break ? tie_break : "");
    return s;
}

static mmoSaved *mmoSavedStart(mmoSaved *s) {
    if (s->nkeys == 0) {
        sdsfree(s->tb);
        zfree(s);
        return NULL;
    }
    s->prev = mmo.wrap;
    mmo.wrap = s;
    for (int i = 0; i < s->nkeys && !s->held; i++) s->held = s->keys[i].n && s->keys[i].now == NULL;
    server.mm_expire_hold += s->held;
    return s;
}

/* Before a replayed write of the full key (clock ts) of keys that have a log: undo the entries that are newer than
 * the write, from the end of the log. mmOpsRestoreNewer() applies them again after the write. HSET, HSETNX and ZADD
 * undo only the entries of their elements when the other entries do not depend on them (mmoTailIsLocal()).
 * A key whose TTL ended expires before the undo, as for each lookup of the replay path: the expire applies to the
 * current value. The undone value is the value at the clock of the write, and its TTL can be one that a newer entry
 * removed or changed: its lazy expire waits until mmOpsRestoreNewer() (mmOpsExpireHeld()).
 * Return NULL if no written key has a log. */
void *mmOpsSaveNewer(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts, const char *tie_break) {
    if (mmo.keys == NULL || dictSize(mmo.keys) == 0 || cmd == NULL || dbid < 0 || ts == 0 || mmOpsIsOp(cmd)) return NULL;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    mmoSaved *s = mmoSavedNew(ts, tie_break);
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        mmoKey *k = mmoKeyGet(dbid, argv[pos], 0);
        if (k == NULL) continue;
        replicationMMLookupReplayKey(dbid, argv[pos]);
        if ((k = mmoKeyGet(dbid, argv[pos], 0)) == NULL) continue;
        int dup = 0;
        for (int j = 0; j < s->nkeys && !dup; j++) dup = s->keys[j].k == k;
        if (dup) continue;
        mmoSaveKey(s, k, cmd, argv, argc);
        s->keys[s->nkeys - 1].k = k;
    }
    getKeysFreeResult(&result);
    return mmoSavedStart(s);
}

/* As mmOpsSaveNewer() for a replayed flush of a database (dbid -1: all databases): all keys of the database. */
void *mmOpsSaveNewerDb(int dbid, uint64_t ts, const char *tie_break) {
    if (mmo.keys == NULL || dictSize(mmo.keys) == 0 || ts == 0) return NULL;
    mmoSaved *s = mmoSavedNew(ts, tie_break);
    s->all_db = 1;
    dictIterator *di = dictGetIterator(mmo.keys);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmoKey *k = dictGetVal(de);
        if (dbid != -1 && k->dbid != dbid) continue;
        mmoSaveKey(s, k, NULL, NULL, 0);
        s->keys[s->nkeys - 1].k = k;
    }
    dictReleaseIterator(di);
    return mmoSavedStart(s);
}

static int mmoWrapped(int dbid, robj *key) {
    if (mmo.wrap == NULL) return 0;
    sds mk = mmoComposeKeyObj(dbid, key);
    int found = 0;
    for (int i = 0; i < mmo.wrap->nkeys && !found; i++) found = sdscmp(mmo.wrap->keys[i].mk, mk) == 0;
    sdsfree(mk);
    return found;
}

/* A replayed write that mmOpsSaveNewer() wraps won a type conflict on key: the old value of another type went, and the
 * new key has the reset clock of the old value (mvccResolveTypeConflicts() in replication.c). The entries of the log
 * that are newer than that reset clock ran on the old value, so an entry of the type of the new key changed nothing
 * there. Mark the key: mmOpsRestoreNewer() applies all entries of its log again on the new key, as mmOpsMergeEnd() does
 * after a merge. */
void mmOpsTypeReplaced(int dbid, robj *key) {
    if (mmo.wrap == NULL || mmo.wrap->all_db) return;
    sds mk = mmoComposeKeyObj(dbid, key);
    for (int i = 0; i < mmo.wrap->nkeys; i++)
        if (sdscmp(mmo.wrap->keys[i].mk, mk) == 0) mmo.wrap->keys[i].retype = 1;
    sdsfree(mk);
}

/* Move the entries that stay in the log of k (older than the write, mmOpsTypeReplaced()) to the undone entries of sk,
 * in clock order. They ran on the old value, which is gone, so they need no undo. */
static void mmoRetypeTake(mmoKey *k, mmoSavedKey *sk) {
    size_t m = k->n;
    if (m == 0) return;
    mmoEntry **all = zmalloc(sizeof(mmoEntry *) * (m + sk->n));
    for (size_t i = m; i > 0; i--) {
        all[i - 1] = mmoAt(k, i - 1);
        mmoRemoveAt(k, i - 1);
    }
    if (sk->n) memcpy(all + m, sk->e, sizeof(mmoEntry *) * sk->n);
    zfree(sk->e);
    sk->e = all;
    sk->n += m;
    qsort(all, sk->n, sizeof(*all), mmoEntryPtrCmp);
}

/* Return 1 if the lazy expire of a key waits: the key has the undone value of a replayed write (mmOpsSaveNewer(), a
 * pending full write in a rewind: mmoKeyFlush()) or of the fold of a long log (mmoFoldOlder()), and its TTL is after
 * the clock of that write. The TTL of an undone value is not the TTL of the key: a newer entry can remove it
 * (INCREX ... PERSIST) before it ends. At the clock of the write the key is not expired, and the runs of the newer
 * entries expire it at the clock of an entry after the TTL (mmoRun()). An expire at the time now gave a delete at the
 * clock of the TTL, and the write and the newer entries before it were lost on all nodes. A TTL that ended in the
 * current value expired before the undo, so a TTL that ended here is one of the undone value. */
int mmOpsExpireHeld(serverDb *db, robj *key) {
    if (mmo.wrap == NULL && mmo.undo_held == NULL) return 0;
    sds mk = mmoComposeKeyObj(db->id, key);
    uint64_t ts = 0;
    int found = 0;
    for (mmoSaved *s = mmo.wrap; s && !found; s = s->prev) {
        for (int i = 0; i < s->nkeys && !found; i++) {
            mmoSavedKey *sk = &s->keys[i];
            found = sk->n && sk->now == NULL && sdscmp(sk->mk, mk) == 0;
        }
        if (found) ts = s->ts;
    }
    for (mmoUndone *u = mmo.undo_held; u && !found; u = u->prev) {
        found = sdscmp(u->mk, mk) == 0;
        if (found) ts = u->ts;
    }
    sdsfree(mk);
    return found && getExpire(db, key) > (long long)(ts / 1000);
}

/* Hold the lazy expire of the undone value of a key for a write with clock ts (mmOpsExpireHeld()), until
 * mmoUndoHoldEnd(). */
static void mmoUndoHoldBegin(mmoUndone *u, int dbid, robj *key, uint64_t ts) {
    u->mk = mmoComposeKeyObj(dbid, key);
    u->ts = ts;
    u->prev = mmo.undo_held;
    mmo.undo_held = u;
    server.mm_expire_hold++;
}

static void mmoUndoHoldEnd(mmoUndone *u) {
    mmo.undo_held = u->prev;
    server.mm_expire_hold--;
    sdsfree(u->mk);
}

/* After the write: remove the entries that the write made old (mmoDropOldPrefix(), mmoDropOldElem()), apply the undone
 * entries again (after a type conflict that the write won, all entries of the log: mmOpsTypeReplaced()), and send the
 * result to the AOF and the import stream of a slot migration. The old entries of a replayed flush go with the lazyfree
 * rule of the flush (mmOpsFlushed()). */
void mmOpsRestoreNewer(void *saved) {
    mmoSaved *s = saved;
    if (s == NULL) return;
    if (mmo.wrap == s) mmo.wrap = s->prev;
    server.mm_expire_hold -= s->held;
    server.rreplay_exec_depth++;
    mmoLazyLogs *job = NULL;
    size_t effort = 0;
    for (int i = 0; i < s->nkeys; i++) {
        mmoSavedKey *sk = &s->keys[i];
        int dbid = mmoComposedDb(sk->mk, sdslen(sk->mk));
        robj *key = createStringObject(sk->mk + sizeof(uint64_t), sdslen(sk->mk) - sizeof(uint64_t));
        mmoKey *k = dbid >= 0 ? mmoKeyGet(dbid, key, sk->n > 0) : NULL;
        decrRefCount(key);
        if (k == NULL) {
            for (size_t j = 0; j < sk->n; j++) mmoEntryFree(sk->e[j]);
            zfree(sk->e);
        } else {
            mmoDropOldPrefix(k, s->lazy ? &job : NULL, &effort);
            for (int m = 0; m < sk->nelems; m++) mmoDropOldElem(k, sk->elems[m]);
            if (sk->now && !sk->retype && mmoFoldKept(k, sk)) goto next;
            if (sk->now) decrRefCount(sk->now);
            sk->now = NULL;
            if (sk->retype) mmoRetypeTake(k, sk);
            mmoEmit em = {0};
            em.key_level = sk->key_level || sk->retype;
            size_t n = sk->n;
            mmoSeq seq = {0};
            if (n) {
                mmoSeqBegin(k, &seq, sk->e[0]);
                mmoSeqFields(k, &seq, sk->retype ? sk->e[0]->ts : s->ts, sk->retype ? sk->e[0]->tb : s->tb, sk->elems,
                             em.key_level ? -1 : sk->nelems);
            }
            mmoRedo(k, sk->e, sk->n, &em, &seq);
            if (n) mmoSeqEnd(k, &seq, &em, NULL);
            if (n) mmoEmitChange(k, &em);
            zfree(em.puts);
            mmoKeyDropIfEmpty(k);
        }
    next:
        sdsfree(sk->mk);
        mmoFreeElems(sk->elems, sk->nelems);
    }
    if (job) mmoLazyLogsSend(job, effort);
    server.rreplay_exec_depth--;
    zfree(s->keys);
    sdsfree(s->tb);
    zfree(s);
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* A key changed by a write that is not a partial write of the log (a write of the full key, a delete, an expire, an
 * eviction): its log has no use any more. A replayed write that mmOpsSaveNewer() wraps keeps the log of its keys.
 * A new string object with the same content (PFCOUNT keeps its cache in an unshared copy) keeps the log. A key with
 * pending frames (an expire or an eviction between two slices of a batch) keeps them: they apply later on the new value
 * with their clocks, as frames that came after the change. lazy: the lazyfree rule of the old value (mmoKeyDrop()). */
void mmOpsKeyChanged(serverDb *db, robj *key, robj *old, robj *val, int lazy) {
    if (mmo.applying || mmo.keys == NULL || dictSize(mmo.keys) == 0) return;
    if (mmo.wrap && (mmo.wrap->all_db || mmoWrapped(db->id, key))) return;
    if (old && val && old->type == OBJ_STRING && val->type == OBJ_STRING && mmoKeyGet(db->id, key, 0) &&
        compareStringObjects(old, val) == 0)
        return;
    mmoKey *k = server.mm_ops_pending ? mmoKeyGet(db->id, key, 0) : NULL;
    if (k && k->npend) {
        mmoKeyEmptyLazy(k, lazy);
        k->pcost = 0;
        return;
    }
    mmoKeyDrop(db->id, key, lazy);
}

static int mmoKeyInSlots(mmoKey *k, const unsigned char *slots) {
    sds name = objectGetVal(k->key);
    int slot = (int)keyHashSlot(name, (int)sdslen(name));
    return (slots[slot >> 3] >> (slot & 7)) & 1;
}

/* Remove the logs of the composed keys of victims, and free the list. With lazy (the lazyfree rule of the caller) the
 * logs go to the lazy free thread when their entries are many (mmoLazyLogsSend()). */
static void mmoDropLogs(list *victims, int lazy) {
    mmoLazyLogs *job = lazy ? zcalloc(sizeof(*job)) : NULL;
    size_t effort = 0;
    listIter li;
    listNode *ln;
    listRewind(victims, &li);
    while ((ln = listNext(&li)) != NULL) {
        sds mk = listNodeValue(ln);
        mmoSnapLogBefore(mk);
        dictEntry *de = dictUnlink(mmo.keys, mk);
        sdsfree(mk);
        if (de == NULL) continue;
        mmoKey *k = dictGetVal(de);
        if (job == NULL || k->busy) {
            dictFreeUnlinkedEntry(mmo.keys, de);
            continue;
        }
        sdsfree(dictGetKey(de));
        zfree(de);
        effort += mmoLazyLogsAdd(job, k);
    }
    listRelease(victims);
    if (job) mmoLazyLogsSend(job, effort);
}

/* Return 1 if no database has keys. */
static int mmoAllDbsEmpty(void) {
    for (int j = 0; j < server.dbnum; j++)
        if (server.db[j] && kvstoreSize(server.db[j]->keys)) return 0;
    return 1;
}

/* A flush of a database (-1: all), or of the keys of slots: the logs of the keys that it removed go. lazy: the lazyfree
 * rule of the flush (FLUSHALL ASYNC, lazyfree-lazy-user-flush, lazyfree-lazy-server-del for the flush of a peer): the
 * logs go to the lazy free thread as the keys of the flush, and when all keys are gone the GC marks too (a new empty
 * table takes their place). A replayed flush keeps the logs that mmOpsSaveNewerDb() wraps and gives its rule to
 * mmOpsRestoreNewer(). */
void mmOpsFlushed(int dbid, const unsigned char *slots, int lazy) {
    if (mmo.wrap && mmo.wrap->all_db) {
        mmo.wrap->lazy = lazy;
        return;
    }
    mmSnapCancel("a flush");
    if (lazy && dbid == -1 && slots == NULL && mmo.marks && dictSize(mmo.marks) && mmoAllDbsEmpty()) {
        dict *marks = mmo.marks;
        mmo.marks = dictCreate(&mmoMarkDictType);
        mmo.marks_cursor = 0;
        if (freeDictAsync(marks)) mmo.lazy_frees++;
    } else {
        mmoMarkGc(0, dbid, slots);
    }
    if (mmo.keys == NULL || dictSize(mmo.keys) == 0) return;
    list *victims = listCreate();
    dictIterator *di = dictGetIterator(mmo.keys);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmoKey *k = dictGetVal(de);
        if (dbid != -1 && k->dbid != dbid) continue;
        if (slots && !mmoKeyInSlots(k, slots)) continue;
        if (server.db[k->dbid] && dbFind(server.db[k->dbid], objectGetVal(k->key))) continue;
        listAddNodeTail(victims, sdsdup(dictGetKey(de)));
    }
    dictReleaseIterator(di);
    mmoDropLogs(victims, lazy);
}

/* A node drops the MVCC state of slots that another node owns: the logs of their keys go. lazy: the lazyfree rule of
 * the removal of the keys of a slot (lazyfree-lazy-server-del, delKeysInSlot()). The delete hook of each key of the
 * slot frees its log first, so the logs here are the pending frames of keys that are gone (an expire or an eviction
 * between two slices, or a key of the slot that delKeysInSlot() deleted) while the next apply of the pending frames
 * did not come yet (mmoPendDrop()); on a replica and in an AOF load, none. */
void mmOpsDropSlots(const unsigned char *slots, int lazy) {
    mmSnapCancel("the node drops the logs of slots");
    if (mmo.marks) {
        list *victims = listCreate();
        dictIterator *mi = dictGetIterator(mmo.marks);
        dictEntry *me;
        while ((me = dictNext(mi)) != NULL) {
            sds mk = dictGetKey(me);
            int slot = sdslen(mk) >= sizeof(uint64_t) ? (int)keyHashSlot(mk + sizeof(uint64_t), (int)(sdslen(mk) - sizeof(uint64_t))) : 0;
            if ((slots[slot >> 3] >> (slot & 7)) & 1) listAddNodeTail(victims, sdsdup(mk));
        }
        dictReleaseIterator(mi);
        mmoMarkDropVictims(victims);
    }
    if (mmo.keys == NULL) return;
    list *victims = listCreate();
    dictIterator *di = dictGetIterator(mmo.keys);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmoKey *k = dictGetVal(de);
        if (!mmoKeyInSlots(k, slots)) continue;
        mmo.slot_dropped_frames += k->npend;
        listAddNodeTail(victims, sdsdup(dictGetKey(de)));
    }
    dictReleaseIterator(di);
    mmoDropLogs(victims, lazy);
}

static void mmoGcResumeFree(void) {
    if (mmo.gc_resume == NULL) return;
    listSetFreeMethod(mmo.gc_resume, sdsfreeVoid);
    listRelease(mmo.gc_resume);
    mmo.gc_resume = NULL;
}

/* Remove all logs of partial writes and the GC state of the logs. The GC marks stay. */
static void mmoClearLogs(void) {
    if (mmo.keys) dictEmpty(mmo.keys, NULL);
    if (mmo.long_logs) listEmpty(mmo.long_logs);
    mmo.gc_cursor = 0;
    mmo.gc_requested = 0;
    mmoGcResumeFree();
}

/* The value of a key before its first change. str: a string value, or with large only the SHA1 of its len bytes. elems: the
 * value (NULL: none) of each hash field or sorted set member that has an entry in the log. */
typedef struct mmoBefore {
    int type;
    int large;
    sds str;
    size_t len;
    long long expire;
    dict *elems;
} mmoBefore;

typedef struct mmoOffKey {
    mmoKey *k;
    mmoBefore *before;
    int evicted;
} mmoOffKey;

#define MMO_BEFORE_SMALL 64
#define MMO_BEFORE_SHA 20

static void mmoBeforeFree(mmoBefore *b) {
    if (b == NULL) return;
    sdsfree(b->str);
    if (b->elems) dictRelease(b->elems);
    zfree(b);
}

static void mmoBeforeElemFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    sdsfree(dictGetVal(de));
    zfree(de);
}

static dictType mmoBeforeElemsType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmoBeforeElemFree,
};

static void mmoOffFree(void *entry) {
    dictEntry *de = entry;
    mmoOffKey *o = dictGetVal(de);
    sdsfree(dictGetKey(de));
    mmoBeforeFree(o->before);
    if (o->k) mmoKeyFree(o->k);
    zfree(o);
    zfree(de);
}

static dictType mmoOffDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmoOffFree,
};

/* As mmoKeyMemFree(), for the table of the lazy free thread. */
static void mmoOffMemFree(void *entry) {
    dictEntry *de = entry;
    mmoOffKey *o = dictGetVal(de);
    sdsfree(dictGetKey(de));
    mmoBeforeFree(o->before);
    if (o->k) mmoKeyMemFree(o->k);
    zfree(o);
    zfree(de);
}

static dictType mmoOffMemDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmoOffMemFree,
};

/* The old logs, tie-breaks and entries to free of mmoClearLazy(). */
typedef struct mmoClearJob {
    dict *keys;
    dict *off;
    dict *tbs;
    mmoEntry **q;
    size_t nq;
} mmoClearJob;

static void mmoClearJobFree(void *ptr) {
    mmoClearJob *job = ptr;
    if (job->keys) dictRelease(job->keys);
    if (job->off) dictRelease(job->off);
    for (size_t i = 0; i < job->nq; i++) mmoEntryMemFree(job->q[i]);
    zfree(job->q);
    if (job->tbs) dictRelease(job->tbs);
    zfree(job);
}

/* Remove all logs, their GC state and the GC marks as mmOpsClear() does, but put new empty tables in place of the logs,
 * the shared tie-breaks and the GC marks, and free the old tables and the entries that wait for a later free
 * (mmoEntryFreeLater()) in the lazy free thread when large: a full sync of a plain replica and multi-master off on a
 * primary freed all logs in the event loop. The old logs get a table type that frees only memory, as the table of the
 * tie-breaks goes with them; the count of entries and the pending keys go to 0 now. Only without a merge and outside a
 * run of the logs (all entries of the node are then in these tables), and only with logs, entries to free or GC marks.
 * Return 0 if the tables stay. */
static int mmoClearLazy(void) {
    if (mmo.merge || mmo.merge_marks || mmo.wrap || mmo.undo_held || mmo.applying) return 0;
    if ((mmo.keys == NULL || dictSize(mmo.keys) == 0) && mmo.off == NULL && mmo.free_n == 0 && (mmo.marks == NULL || dictSize(mmo.marks) == 0))
        return 0;
    mmoClearJob *job = zmalloc(sizeof(*job));
    job->keys = mmo.keys;
    job->tbs = mmo.tbs;
    job->q = mmo.free_q;
    job->nq = mmo.free_n;
    job->off = mmo.off;
    mmo.off = NULL;
    size_t effort = (mmo.keys ? dictSize(mmo.keys) : 0) + (job->off ? dictSize(job->off) : 0) + mmo.entries + mmo.free_n;
    if (job->off) hashtableSetType(job->off, &mmoOffMemDictType);
    if (job->keys) {
        hashtableSetType(job->keys, &mmoKeyMemDictType);
        mmo.keys = dictCreate(&mmoKeyDictType);
    }
    if (job->tbs) {
        mmo.tbs = dictCreate(&mmoTbDictType);
        mmo.tb_gen++;
    }
    mmo.free_q = NULL;
    mmo.free_n = mmo.free_cap = 0;
    mmo.entries = 0;
    if (mmo.pending && listLength(mmo.pending)) {
        listEmpty(mmo.pending);
        mmo.held_keys = 0;
        mmo.hold_seen = 0;
        mmo.hold_release = 0;
        server.mm_ops_pending = 0;
        mmo.batch_cost = mmo.batch_frames = 0;
    }
    if (freeMemAsync(mmoClearJobFree, job, effort)) mmo.lazy_frees++;
    if (mmo.marks) {
        dict *marks = mmo.marks;
        mmo.marks = dictCreate(&mmoMarkDictType);
        if (freeDictAsync(marks)) mmo.lazy_frees++;
    }
    mmoClearLogs();
    mmoOffClear();
    return 1;
}

/* Remove all logs of partial writes, their GC state and the GC marks. With lazy (the lazyfree rule of the caller: the
 * old data of a full sync of a plain replica, multi-master off on a primary) the large tables go to the lazy free thread
 * (mmoClearLazy()). */
void mmOpsClear(int lazy) {
    mmSnapCancel("the logs of partial writes are cleared");
    if (!lazy || !mmoClearLazy()) {
        mmoOffClear();
        mmoClearLogs();
        if (mmo.marks) dictEmpty(mmo.marks, NULL);
    }
    mmo.marks_cursor = 0;
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* ---- Keys that change while multi-master is off ----
 * The first change of a key while no one maintains the logs (server.mm_kept) moves its log to mmo.off, with the value before
 * the change (mmoBefore). No other code sees this log: it does not go into an RDB, an AOF or to a replica. When
 * multi-master comes on, the node puts the value and the log from before the change back, and then does the difference
 * as one write of its own with a clock of now: INCRBY, INCRBYFLOAT or APPEND for a string, HINCRBY, HINCRBYFLOAT, HSET
 * or HDEL for a hash field, ZINCRBY, ZADD or ZREM for a sorted set member, and the new TTL. So a merge counts no older
 * write two times, and the writes from that time stay. A value that is no such difference becomes a full write
 * (but see mmoOffString()). A key
 * that does not exist any more loses its log, and gets the value of a peer in a merge.
 * The keys wait as keys with pending frames (server.mm_ops_pending): they get their write in the slices of the event loop
 * turns, before a client command that uses them, and before a save, a fork and a merge. No link of a peer goes on before
 * all of them are done (mmOpsDraining()). The plain replicas and the AOF get the old value, the log and the write. */

static sds mmoSha(const char *p, size_t len) {
    SHA1_CTX ctx;
    unsigned char out[MMO_BEFORE_SHA];
    SHA1Init(&ctx);
    while (len) {
        uint32_t n = len > (1 << 30) ? (1 << 30) : (uint32_t)len;
        SHA1Update(&ctx, (const unsigned char *)p, n);
        p += n;
        len -= n;
    }
    SHA1Final(out, &ctx);
    return sdsnewlen(out, sizeof(out));
}

/* The value of a hash field or a sorted set member as text, NULL if o does not have it. ttl (or NULL): the TTL of the field, -1 is
 * none. */
static sds mmoElemText(robj *o, int type, sds name, long long *ttl) {
    if (ttl) *ttl = -1;
    if (o == NULL || (int)o->type != type) return NULL;
    if (type == OBJ_ZSET) {
        double score;
        return zsetScore(o, name, &score) == C_OK ? sdscatprintf(sdsempty(), "%.17g", score) : NULL;
    }
    unsigned char *vstr = NULL;
    unsigned int vlen = 0;
    long long vll = 0, expiry = EXPIRY_NONE;
    server.mm_field_expire_hold++;
    int found = hashTypeGetValue(o, name, &vstr, &vlen, &vll, &expiry) == C_OK;
    server.mm_field_expire_hold--;
    if (!found) return NULL;
    if (ttl && expiry != EXPIRY_NONE) *ttl = expiry;
    return vstr ? sdsnewlen(vstr, vlen) : sdsfromlonglong(vll);
}

static mmoBefore *mmoBeforeNew(serverDb *db, robj *key, robj *o, mmoKey *k) {
    mmoBefore *b = zcalloc(sizeof(*b));
    b->type = o->type;
    b->expire = getExpire(db, key);
    if (o->type == OBJ_STRING) {
        robj *dec = getDecodedObject(o);
        b->len = sdslen(objectGetVal(dec));
        b->large = b->len > MMO_BEFORE_SMALL;
        b->str = b->large ? mmoSha(objectGetVal(dec), b->len) : sdsnewlen(objectGetVal(dec), b->len);
        decrRefCount(dec);
        return b;
    }
    b->elems = dictCreate(&mmoBeforeElemsType);
    for (size_t i = 0; i < k->n; i++) {
        sds name = mmoAt(k, i)->elem;
        if (name == NULL || dictFind(b->elems, name)) continue;
        dictAdd(b->elems, sdsdup(name), mmoElemText(o, o->type, name, NULL));
    }
    return b;
}

static void mmoPeekClear(void) {
    sdsfree(mmo.peek_mk);
    mmo.peek_mk = NULL;
    mmoBeforeFree(mmo.peek);
    mmo.peek = NULL;
}

/* A command looks up a key for a write while server.mm_kept (lookupKeyWrite()): keep the value of a key that has a log, until
 * the next such lookup. The first change of the key takes it (mmOpsKeptChanged()). */
void mmOpsKeptPeek(serverDb *db, robj *key) {
    if (mmo.applying || mmo.keys == NULL || dictSize(mmo.keys) == 0) return;
    sds mk = mmoComposeKeyObj(db->id, key);
    dictEntry *de = dictFind(mmo.keys, mk);
    robj *o = de ? dbFind(db, objectGetVal(key)) : NULL;
    if (o == NULL || (o->type != OBJ_STRING && o->type != OBJ_HASH && o->type != OBJ_ZSET)) {
        sdsfree(mk);
        return;
    }
    mmoPeekClear();
    mmo.peek_mk = mk;
    mmo.peek = mmoBeforeNew(db, key, o, dictGetVal(de));
}

/* A key changed while no one maintains the logs (server.mm_kept): its log does not give its value any more. */
void mmOpsKeptChanged(serverDb *db, robj *key) {
    if (mmo.applying || mmo.keys == NULL || dictSize(mmo.keys) == 0) return;
    sds mk = mmoComposeKeyObj(db->id, key);
    dictEntry *de = dictFind(mmo.keys, mk);
    mmoKey *k = de ? dictGetVal(de) : NULL;
    if (k == NULL || k->busy || k->npend || k->n == 0) {
        sdsfree(mk);
        if (k) mmoKeyDrop(db->id, key, server.lazyfree_lazy_server_del);
        return;
    }
    mmoSnapLogBefore(mk);
    de = dictUnlink(mmo.keys, mk);
    sdsfree(dictGetKey(de));
    zfree(de);
    mmoOffKey *o = zcalloc(sizeof(*o));
    o->k = k;
    if (mmo.peek_mk && !sdscmp(mmo.peek_mk, mk)) {
        o->before = mmo.peek;
        mmo.peek = NULL;
        mmoPeekClear();
    }
    if (mmo.off == NULL) mmo.off = dictCreate(&mmoOffDictType);
    dictDelete(mmo.off, mk);
    dictAdd(mmo.off, mk, o);
}

/* The eviction removed a key while server.mm_kept. It is no write: also if the key comes back, its value is not complete. */
void mmOpsKeptEvicted(serverDb *db, robj *key) {
    if (mmo.off == NULL) return;
    sds mk = mmoComposeKeyObj(db->id, key);
    dictEntry *de = dictFind(mmo.off, mk);
    if (de) ((mmoOffKey *)dictGetVal(de))->evicted = 1;
    sdsfree(mk);
}

static void mmoOffClear(void) {
    mmoPeekClear();
    if (mmo.off) dictRelease(mmo.off);
    mmo.off = NULL;
    mmo.off_ready = 0;
    if (mmo.pending == NULL || listLength(mmo.pending) == 0) server.mm_ops_pending = 0;
}

/* Return 1 if keys that changed while multi-master was off wait for their write. */
static int mmoOffWaits(void) {
    return mmo.off_ready;
}

unsigned long mmOpsOffCount(void) {
    return mmo.off ? dictSize(mmo.off) : 0;
}

/* Nobody maintains the logs from now on. */
void mmOpsKeptBegin(void) {
    mmo.off_ready = 0;
    if (mmo.pending == NULL || listLength(mmo.pending) == 0) server.mm_ops_pending = 0;
}

/* Multi-master maintains the logs again. own 1: the changed keys get their write as writes of this node. own 0: the primary,
 * or the AOF, sends the values, the logs and the writes. */
void mmOpsKeptResume(int own) {
    if (!own || mmOpsOffCount() == 0) {
        mmoOffClear();
        return;
    }
    mmoPeekClear();
    mmo.off_ready = 1;
    server.mm_ops_pending = 1;
}

/* Run a write of this node, as a write of a client. argv is owned by the call. */
static void mmoOwnWrite(int dbid, robj **argv, int argc) {
    struct serverCommand *cmd = lookupCommandOriginalFirst(argv, argc);
    client *c = createClient(NULL), *cur = server.current_client;
    c->raw_flag1 = 0;
    c->raw_flag2 = 0;
    c->flag.fake = 1;
    c->flag.deny_blocking = 1;
    selectDb(c, dbid);
    c->argv = zmalloc(sizeof(robj *) * argc);
    memcpy(c->argv, argv, sizeof(robj *) * argc);
    c->argc = c->argv_len = argc;
    c->cmd = c->lastcmd = c->realcmd = cmd;
    int unit = server.execution_nesting == 0;
    server.current_client = c;
    int local = mmo.emit_local;
    mmo.emit_local = 0;
    if (unit) enterExecutionUnit(1, 0);
    call(c, CMD_CALL_PROPAGATE);
    if (unit) {
        exitExecutionUnit();
        postExecutionUnitOperations();
    }
    mmo.emit_local = local;
    server.current_client = cur;
    freeClient(c);
}

#define mmoOwnWriteArgs(dbid, ...)                               \
    do {                                                         \
        robj *own_argv[] = {__VA_ARGS__};                        \
        mmoOwnWrite(dbid, own_argv, (int)numElements(own_argv)); \
    } while (0)

static robj *mmoKeyArg(robj *key) {
    incrRefCount(key);
    return key;
}

/* The difference of two numbers as text, or NULL if it is not exact. flt 1: a long double as INCRBYFLOAT, 2: a double as
 * ZINCRBY. */
static sds mmoDiff(sds from, sds to, int flt) {
    long long a, b, d;
    char buf[MAX_LONG_DOUBLE_CHARS];
    if (flt == 2) {
        double x = strtod(from, NULL), y = strtod(to, NULL), z = y - x;
        return isfinite(z) && x + z == y ? sdscatprintf(sdsempty(), "%.17g", z) : NULL;
    }
    if (string2ll(from, sdslen(from), &a) && string2ll(to, sdslen(to), &b)) return __builtin_sub_overflow(b, a, &d) ? NULL : sdsfromlonglong(d);
    long double x, y;
    if (!flt || !string2ld(from, sdslen(from), &x) || !string2ld(to, sdslen(to), &y)) return NULL;
    int len = ld2string(buf, sizeof(buf), y - x, LD_STR_HUMAN);
    long double z;
    if (len == 0 || !string2ld(buf, len, &z)) return NULL;
    sds out = sdsnewlen(buf, len);
    len = ld2string(buf, sizeof(buf), x + z, LD_STR_HUMAN);
    if ((size_t)len == sdslen(to) && !memcmp(buf, to, len)) return out;
    sdsfree(out);
    return NULL;
}

/* The kinds of the writes in a log of a string: bit 0 a counter write, bit 1 a float counter write, bit 2 another write, bit 3
 * another write that gives another value if it applies a second time. */
static int mmoLogKinds(mmoKey *k) {
    int kinds = 0;
    for (size_t i = 0; i < k->n; i++) {
        switch (mmoAt(k, i)->cmd) {
        case MMO_CMD_INCR:
        case MMO_CMD_DECR:
        case MMO_CMD_INCRBY:
        case MMO_CMD_DECRBY: kinds |= 1; break;
        case MMO_CMD_INCREX:
        case MMO_CMD_INCRBYFLOAT: kinds |= 3; break;
        case MMO_CMD_SETRANGE:
        case MMO_CMD_SETBIT:
        case MMO_CMD_PFADD:
        case MMO_CMD_HLLMERGE: kinds |= 4; break;
        default: kinds |= 12;
        }
    }
    return kinds;
}

/* Return 1 if the log k has a float write of the hash field name: then an integer write can fail on a peer, in the middle of
 * the other writes. */
static int mmoElemIsFloat(mmoKey *k, sds name) {
    for (size_t i = 0; i < k->n; i++) {
        mmoEntry *en = mmoAt(k, i);
        if (en->cmd == MMO_CMD_HINCRBYFLOAT && en->elem && !sdscmp(en->elem, name)) return 1;
    }
    return 0;
}

/* The log k is the log of its key again, after the value from before the change. The replicas and the AOF get it. */
static mmoKey *mmoOffLogBack(sds mk, mmoOffKey *o) {
    mmoKey *k = o->k;
    o->k = NULL;
    if (mmo.keys == NULL) mmo.keys = dictCreate(&mmoKeyDictType);
    mmoSnapLogBefore(mk);
    dictDelete(mmo.keys, mk);
    dictAdd(mmo.keys, sdsdup(mk), k);
    server.mm_ops_tracking = 1;
    mmoEmitFullLog(k);
    return k;
}

static void mmoOffSetExpire(serverDb *db, robj *key, long long when) {
    if (when == -1)
        removeExpire(db, key);
    else
        setExpire(NULL, db, key, when);
}

/* Return 1 if the string key o->k->key got its old value back and then the difference as a write, or needs no write: with
 * only bit, range and HyperLogLog writes in the log, the log goes. These writes can apply a second time, so a merge puts the
 * writes of a peer on this value, and a full write with a new clock would remove them. */
static int mmoOffString(sds mk, mmoOffKey *o, serverDb *db, robj *v) {
    mmoBefore *b = o->before;
    robj *key = o->k->key, *dec = getDecodedObject(v);
    sds now = objectGetVal(dec), diff = NULL, old = NULL;
    int kinds = mmoLogKinds(o->k), same = 0, append = 0;
    if (sdslen(now) >= b->len) {
        sds head = b->large ? mmoSha(now, b->len) : sdsnewlen(now, b->len);
        append = !sdscmp(head, b->str);
        same = append && sdslen(now) == b->len;
        sdsfree(head);
    }
    if (!same && !(kinds & 4)) {
        append = 0;
        if (!b->large) diff = mmoDiff(b->str, now, kinds & 2);
    }
    if (!same && diff == NULL && (!append || kinds == 4)) {
        decrRefCount(dec);
        return kinds == 4;
    }
    if (!same) {
        old = b->large ? sdsnewlen(now, b->len) : sdsdup(b->str);
        robj *val = mmoStringValue(old);
        mmo.applying++;
        setKey(NULL, db, key, &val, SETKEY_KEEPTTL | SETKEY_ALREADY_EXIST | SETKEY_NO_SIGNAL);
        mmo.applying--;
        sdsfree(old);
        mmoEmitValue(o->k, dbFind(db, objectGetVal(key)));
    }
    mmoKey *k = mmoOffLogBack(mk, o);
    if (diff) {
        long long ll;
        int whole = string2ll(diff, sdslen(diff), &ll) && !(kinds & 2);
        mmoOwnWriteArgs(db->id, createStringObject(whole ? "INCRBY" : "INCRBYFLOAT", whole ? 6 : 11), mmoKeyArg(k->key), createObject(OBJ_STRING, diff));
    } else if (!same) {
        mmoOwnWriteArgs(db->id, createStringObject("APPEND", 6), mmoKeyArg(k->key), createStringObject(now + b->len, sdslen(now) - b->len));
    }
    decrRefCount(dec);
    return 1;
}

/* One field or member of the key: the old value, as a raw change that the replicas and the AOF get. */
static void mmoOffElemBack(mmoKey *k, int type, sds name, sds old) {
    robj *elem = createStringObject(name, sdslen(name)), *key = mmoKeyArg(k->key);
    mmoCtx ctx;
    mmoBegin(&ctx, (uint64_t)ustime());
    server.mm_field_expire_hold += type == OBJ_HASH;
    if (old == NULL) {
        robj *argv[3] = {createStringObject(type == OBJ_HASH ? "HDEL" : "ZREM", 4), key, elem};
        mmoCallArgs(k->dbid, argv, 3);
    } else if (type == OBJ_HASH) {
        robj *argv[7] = {createStringObject("HSETEX", 6), key, createStringObject("KEEPTTL", 7), createStringObject("FIELDS", 6),
                         createStringObjectFromLongLong(1), elem, createStringObject(old, sdslen(old))};
        mmoCallArgs(k->dbid, argv, 7);
    } else {
        robj *argv[4] = {createStringObject("ZADD", 4), key, createStringObject(old, sdslen(old)), elem};
        mmoCallArgs(k->dbid, argv, 4);
    }
    server.mm_field_expire_hold -= type == OBJ_HASH;
    mmoEnd(&ctx);
}

/* As mmoOffString() for the fields of a hash or the members of a sorted set. All old values go back first, as the log must
 * fit the value before the first write. */
static void mmoOffElems(sds mk, mmoOffKey *o, serverDb *db, robj *v) {
    int hash = v->type == OBJ_HASH, type = v->type;
    dict *now = dictCreate(&mmoBeforeElemsType);
    dictIterator *di = dictGetIterator(o->before->elems);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds name = dictGetKey(de), old = dictGetVal(de);
        long long ttl;
        sds cur = mmoElemText(v, type, name, &ttl);
        if (old == cur || (old && cur && !sdscmp(old, cur))) {
            sdsfree(cur);
            continue;
        }
        dictAdd(now, sdsdup(name), cur);
    }
    dictReleaseIterator(di);
    di = dictGetIterator(now);
    for (int pass = 0; pass < 2; pass++) {
        while ((de = dictNext(di)) != NULL) {
            sds name = dictGetKey(de);
            sds old = dictGetVal(dictFind(o->before->elems, name));
            if ((old == NULL) != pass) continue;
            mmoOffElemBack(o->k, type, name, old);
            mmoEmitElement(o->k, hash ? MMO_HASH : MMO_ZSET, name);
        }
        dictReleaseIterator(di);
        di = dictGetIterator(now);
    }
    mmoKey *k = mmoOffLogBack(mk, o);
    robj *key = mmoKeyArg(k->key);
    for (int pass = 0; pass < 2; pass++) {
        while ((de = dictNext(di)) != NULL) {
            sds name = dictGetKey(de), cur = dictGetVal(de);
            if ((cur == NULL) != pass) continue;
            sds old = dictGetVal(dictFind(o->before->elems, name)), diff = old && cur ? mmoDiff(old, cur, hash ? 1 : 2) : NULL;
            robj *elem = createStringObject(name, sdslen(name));
            if (cur == NULL) {
                mmoOwnWriteArgs(db->id, createStringObject(hash ? "HDEL" : "ZREM", 4), mmoKeyArg(key), elem);
            } else if (diff && hash) {
                long long ll;
                int whole = string2ll(diff, sdslen(diff), &ll) && !mmoElemIsFloat(k, name);
                mmoOwnWriteArgs(db->id, createStringObject(whole ? "HINCRBY" : "HINCRBYFLOAT", whole ? 7 : 12), mmoKeyArg(key), elem, createObject(OBJ_STRING, diff));
            } else if (diff) {
                mmoOwnWriteArgs(db->id, createStringObject("ZINCRBY", 7), mmoKeyArg(key), createObject(OBJ_STRING, diff), elem);
            } else if (hash) {
                mmoOwnWriteArgs(db->id, createStringObject("HSETEX", 6), mmoKeyArg(key), createStringObject("KEEPTTL", 7), createStringObject("FIELDS", 6),
                                createStringObjectFromLongLong(1), elem, createStringObject(cur, sdslen(cur)));
            } else {
                mmoOwnWriteArgs(db->id, createStringObject("ZADD", 4), mmoKeyArg(key), createStringObject(cur, sdslen(cur)), elem);
            }
        }
        dictReleaseIterator(di);
        di = dictGetIterator(now);
    }
    dictReleaseIterator(di);
    decrRefCount(key);
    dictRelease(now);
}

/* The write of one key that changed while multi-master was off. The writes get their clock at the end of the execution unit, as
 * writes of the current client, so a client of this node is the current client until then. */
static void mmoOffApply(const_sds name) {
    sds mk = sdsdup(name);
    dictEntry *de = dictUnlink(mmo.off, mk);
    mmoOffKey *o = dictGetVal(de);
    serverDb *db = createDatabaseIfNeeded(o->k->dbid);
    robj *key = mmoKeyArg(o->k->key), *v = dbFind(db, objectGetVal(key));
    mmoBefore *b = o->before;
    if (v && !o->evicted && !keyIsExpired(db, key)) {
        int unit = server.execution_nesting == 0, done = 0;
        long long expire = getExpire(db, key);
        client *cur = server.current_client, *own = createClient(NULL);
        own->flag.fake = 1;
        server.current_client = own;
        if (unit) enterExecutionUnit(1, 0);
        mmo.emit_local = 1;
        if (b && b->type == (int)v->type) {
            int ttl = b->expire != expire;
            if (v->type != OBJ_STRING) {
                mmoOffElems(mk, o, db, v);
                done = 1;
            } else {
                done = mmoOffString(mk, o, db, v);
            }
            if (done && ttl && dbFind(db, objectGetVal(key))) {
                mmo.applying++;
                mmoOffSetExpire(db, key, b->expire);
                mmo.applying--;
                mmoKey *k = mmoKeyGet(db->id, key, 0);
                if (k) mmoEmitTtl(k);
                if (expire == -1)
                    mmoOwnWriteArgs(db->id, createStringObject("PERSIST", 7), mmoKeyArg(key));
                else
                    mmoOwnWriteArgs(db->id, createStringObject("PEXPIREAT", 9), mmoKeyArg(key), createStringObjectFromLongLong(expire));
            }
        }
        if (!done) {
            int argc;
            robj **argv = replicationMMFullKeyArgv(db->id, key, &argc);
            mmoOwnWrite(db->id, argv, argc);
            zfree(argv);
        }
        mmo.emit_local = 0;
        if (unit) {
            exitExecutionUnit();
            postExecutionUnitOperations();
        }
        server.current_client = cur;
        freeClient(own);
    }
    decrRefCount(key);
    mmoOffFree(de);
    sdsfree(mk);
    if (dictSize(mmo.off) == 0) mmoOffClear();
}

static void mmoOffApplyKey(int dbid, robj *key) {
    if (!mmo.off_ready || mmo.applying) return;
    sds mk = mmoComposeKeyObj(dbid, key);
    if (dictFind(mmo.off, mk)) mmoOffApply(mk);
    sdsfree(mk);
}

static void mmoOffScan(void *privdata, void *entry) {
    listAddNodeTail(privdata, sdsdup(dictGetKey((dictEntry *)entry)));
}

/* The writes of the keys that changed while multi-master was off, at least min_keys keys and then until the monotonic time
 * deadline_us (UINT64_MAX: all). */
static void mmoOffSlice(uint64_t deadline_us, int min_keys) {
    if (!mmo.off_ready || mmo.applying) return;
    int done = 0;
    list *keys = listCreate();
    listSetFreeMethod(keys, sdsfreeVoid);
    while (mmo.off_ready && (done < min_keys || getMonotonicUs() < deadline_us)) {
        if (listLength(keys) == 0) {
            do {
                mmo.off_cursor = hashtableScan(mmo.off, mmo.off_cursor, mmoOffScan, keys);
            } while (mmo.off_cursor && listLength(keys) == 0);
            continue;
        }
        listNode *ln = listFirst(keys);
        if (dictFind(mmo.off, listNodeValue(ln))) {
            mmoOffApply(listNodeValue(ln));
            done++;
        }
        listDelNode(keys, ln);
    }
    listRelease(keys);
}

/* A flush of the database dbid (-1: all), or SWAPDB, while no one maintains the logs: its logs and GC marks go. */
void mmOpsKeptFlushed(int dbid, int lazy) {
    if (dbid == -1) {
        mmOpsClear(lazy);
        return;
    }
    uint64_t be = htonu64((uint64_t)dbid);
    dict *tables[3] = {mmo.keys, mmo.marks, mmo.off};
    for (int i = 0; i < 3; i++) {
        if (tables[i] == NULL) continue;
        list *victims = listCreate();
        dictIterator *di = dictGetIterator(tables[i]);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            sds mk = dictGetKey(de);
            if (sdslen(mk) >= sizeof(be) && !memcmp(mk, &be, sizeof(be))) listAddNodeTail(victims, sdsdup(mk));
        }
        dictReleaseIterator(di);
        if (i == 0) {
            mmoDropLogs(victims, lazy);
        } else if (i == 1) {
            mmoMarkDropVictims(victims);
        } else {
            listIter li;
            listNode *ln;
            listRewind(victims, &li);
            while ((ln = listNext(&li)) != NULL) {
                dictDelete(mmo.off, listNodeValue(ln));
                sdsfree(listNodeValue(ln));
            }
            listRelease(victims);
        }
    }
}

static mmoKey *mmoFindComposed(const char *mvcc_key, size_t len) {
    if (mmo.keys == NULL) return NULL;
    sds mk = sdsnewlen(mvcc_key, len);
    mmSnapBeforeAccess(MM_SNAP_OPS, mk);
    dictEntry *de = dictFind(mmo.keys, mk);
    sdsfree(mk);
    return de ? dictGetVal(de) : NULL;
}

int mmOpsHasState(const char *mvcc_key, size_t len) {
    return mmoFindComposed(mvcc_key, len) != NULL;
}

/* Return 1 if the log of a key has an entry that is not one of mmOpsMergePeerHad(), so a write that came after it. */
int mmOpsHasOtherState(const char *mvcc_key, size_t len) {
    mmoKey *k = mmoFindComposed(mvcc_key, len);
    if (k == NULL) return 0;
    for (size_t i = 0; i < k->n; i++)
        if (!mmoAt(k, i)->peer_had) return 1;
    return k->npend != 0;
}

/* The encoder of the log k: first it selects the entries whose target got no newer full write (e, n), then it encodes
 * them. pos: the next entry of the part. */
typedef struct mmoEncoder {
    mmSnapEncoder enc;
    mmoKey *k;
    mmoEntry **e;
    size_t n, pos;
    int selected;
} mmoEncoder;

#define MMO_ENC_TIME_CHECK 64

static int mmoEncoderLate(uint64_t deadline, size_t i) {
    return deadline && i % MMO_ENC_TIME_CHECK == 0 && getMonotonicUs() >= deadline;
}

static int mmoEncoderStep(mmSnapEncoder *enc, uint64_t deadline) {
    mmoEncoder *w = (mmoEncoder *)enc;
    mmoKey *k = w->k;
    while (!w->selected) {
        if (w->pos == k->n) {
            w->selected = 1;
            w->pos = 0;
            if (w->n) enc->out = mmoEncodeEntriesHead(k->key, w->e, w->n);
            break;
        }
        mmoEntry *en = mmoAt(k, w->pos++);
        if (mmoFresh(k, en)) w->e[w->n++] = en;
        if (mmoEncoderLate(deadline, w->pos)) return 0;
    }
    while (w->pos < w->n) {
        mmoEncodeEntry(&enc->out, k->key, w->e[w->pos++]);
        if (mmoEncoderLate(deadline, w->pos)) return 0;
    }
    return 1;
}

static void mmoEncoderRelease(mmSnapEncoder *enc) {
    zfree(((mmoEncoder *)enc)->e);
    sdsfree(enc->out);
    zfree(enc);
}

/* A forkless save (mm_snapshot.c): the table of the logs or of the GC marks, and the number of entries and the encoder of
 * a log. */
dict *mmOpsSnapTable(int table) {
    return table == MM_SNAP_MARKS ? mmo.marks : mmo.keys;
}

size_t mmOpsSnapWeight(void *log) {
    return ((mmoKey *)log)->n;
}

/* The clock of the entry i of a log, and its tie-break in *tb. */
uint64_t mmOpsSnapClock(void *log, size_t i, const char **tb) {
    mmoEntry *e = mmoAt(log, i);
    *tb = e->tb;
    return e->ts;
}

mmSnapEncoder *mmOpsSnapEncoder(void *log) {
    mmoEncoder *w = zcalloc(sizeof(*w));
    w->enc = (mmSnapEncoder){mmoEncoderStep, mmoEncoderRelease, NULL};
    w->k = log;
    w->e = zmalloc(sizeof(mmoEntry *) * (w->k->n ? w->k->n : 1));
    return &w->enc;
}

/* The encoded log of a key, without the entries whose target got a newer full write. NULL if the key has none. */
char *mmOpsEncodeState(const char *mvcc_key, size_t len) {
    mmoKey *k = mmoFindComposed(mvcc_key, len);
    if (k == NULL) return NULL;
    mmSnapEncoder *enc = mmOpsSnapEncoder(k);
    enc->step(enc, 0);
    sds out = enc->out;
    enc->out = NULL;
    enc->release(enc);
    return out;
}

static mmoKey *mmoKeyForComposed(const char *mvcc_key, size_t len) {
    int dbid = mmoComposedDb(mvcc_key, len);
    if (dbid < 0) return NULL;
    robj *key = createStringObject(mvcc_key + sizeof(uint64_t), len - sizeof(uint64_t));
    mmoKey *k = mmoKeyGet(dbid, key, 1);
    decrRefCount(key);
    return k;
}

/* MVCCSTATE OPSTTL: the TTL of a key after a rewind of its source, -1 is no TTL. */
int mmOpsSetTtl(const char *mvcc_key, size_t len, long long when) {
    int dbid = mmoComposedDb(mvcc_key, len);
    if (dbid < 0 || when < -1) return C_ERR;
    serverDb *db = createDatabaseIfNeeded(dbid);
    robj *key = createStringObject(mvcc_key + sizeof(uint64_t), len - sizeof(uint64_t));
    if (dbFind(db, objectGetVal(key))) {
        mmo.applying++;
        if (when == -1)
            removeExpire(db, key);
        else
            setExpire(NULL, db, key, when);
        mmo.applying--;
        server.dirty++;
    }
    decrRefCount(key);
    return C_OK;
}

/* MVCCSTATE OPSVAL: the value of a string key after a rewind of its source. The log and the TTL of the key stay. */
int mmOpsSetValue(const char *mvcc_key, size_t len, const char *val, size_t vlen) {
    int dbid = mmoComposedDb(mvcc_key, len);
    if (dbid < 0) return C_ERR;
    serverDb *db = createDatabaseIfNeeded(dbid);
    robj *key = createStringObject(mvcc_key + sizeof(uint64_t), len - sizeof(uint64_t));
    robj *o = createStringObject(val, vlen);
    mmo.applying++;
    setKey(NULL, db, key, &o, SETKEY_KEEPTTL);
    mmo.applying--;
    server.dirty++;
    decrRefCount(key);
    return C_OK;
}

/* Replace the log of a key with an encoded log. Return C_ERR if it is not valid. */
int mmOpsLoadState(const char *mvcc_key, size_t len, const char *buf, size_t buflen) {
    size_t n;
    mmoEntry **e = mmoDecodeEntries(buf, buflen, &n, 1);
    if (e == NULL) return C_ERR;
    mmoKey *k = mmoKeyForComposed(mvcc_key, len);
    if (k == NULL) {
        for (size_t i = 0; i < n; i++) mmoEntryFree(e[i]);
        zfree(e);
        return C_ERR;
    }
    while (k->n) {
        mmoFreeAt(k, k->n - 1);
    }
    for (size_t i = 0; i < n; i++) mmoInsertAt(k, k->n, e[i]);
    zfree(e);
    mmoKeyDropIfEmpty(k);
    return C_OK;
}

/* Put encoded entries into the log of a key: each replaces the entry with the same clock, or is added at its clock.
 * If an entry of a run of HyperLogLog writes without a value is then not after another entry of a run, the log is not
 * valid any more: it is dropped, and C_ERR is returned. */
int mmOpsPutEntries(const char *mvcc_key, size_t len, const char *buf, size_t buflen) {
    size_t n;
    mmoEntry **e = mmoDecodeEntries(buf, buflen, &n, 0);
    if (e == NULL) return C_ERR;
    mmoKey *k = mmoKeyForComposed(mvcc_key, len);
    for (size_t i = 0; i < n; i++) {
        if (k == NULL) {
            mmoEntryFree(e[i]);
            continue;
        }
        size_t pos = mmoUpper(k, e[i]->ts, e[i]->tb);
        if (pos > 0 && mmoEntryCmp(mmoAt(k, pos - 1), e[i]) == 0) {
            mmoFreeAt(k, pos - 1);
            mmoInsertAt(k, pos - 1, e[i]);
        } else {
            mmoInsertAt(k, pos, e[i]);
        }
    }
    int valid = 1;
    for (size_t i = 0; k && i < n && valid; i++) {
        size_t pos = mmoUpper(k, e[i]->ts, e[i]->tb) - 1;
        for (size_t j = pos; j < pos + 2 && j < k->n && valid; j++)
            valid = !(mmoAt(k, j)->flags & MMO_HLLRUN) || (j > 0 && mmoPlainHll(mmoAt(k, j - 1)));
    }
    zfree(e);
    if (k == NULL) return C_ERR;
    if (!valid) {
        mmoKeyDrop(k->dbid, k->key, 0);
        return C_ERR;
    }
    mmoKeyDropIfEmpty(k);
    return C_OK;
}

/* MVCCSTATE OPSREWIND: do the direct rewind of the source (mmoEmitRewind()) with its late entries on the log and the
 * value of the key: they are the same as at the source before it, so the result is the same. The log must have the
 * number of newer entries of the source after the clock of the oldest late entry, each a plain string write, no late
 * entry may be in the log, and the check of the result must be the check of the source. Else the log of the key is not
 * the log of the source: it is dropped and a warning is logged. Return C_ERR only if the entries are not valid. */
int mmOpsRewindReplay(const char *mvcc_key, size_t len, const char *buf, size_t buflen, long long newer, uint64_t check) {
    size_t n;
    mmoEntry **e = mmoDecodeEntries(buf, buflen, &n, 0);
    if (e == NULL) return C_ERR;
    if (n == 0) {
        zfree(e);
        return C_ERR;
    }
    mmoKey *k = mmoFindComposed(mvcc_key, len);
    mmoPlainOp *ops = NULL;
    size_t cnt = 0;
    if (k && newer > 0 && k->npend == 0) {
        size_t pos = mmoUpper(k, e[0]->ts, e[0]->tb);
        serverDb *db = createDatabaseIfNeeded(k->dbid);
        robj *o = dbFind(db, objectGetVal(k->key));
        if ((pos == 0 || mmoEntryCmp(mmoAt(k, pos - 1), e[0]) != 0) && k->n - pos == (size_t)newer && o && o->type == OBJ_STRING)
            ops = mmoPlainOps(k, e, n, pos, &cnt);
        if (ops) {
            sdsfree(k->ttl_undo_tb);
            k->ttl_undo_tb = NULL;
            int ok = mmoRewindDirectRun(k, pos, ops, cnt, 0) == check;
            zfree(ops);
            zfree(e);
            e = NULL;
            if (ok) {
                mmo.rewind_replays++;
                return C_OK;
            }
        }
    }
    if (e) mmoFreeEntries(e, n);
    mmo.rewind_replay_errors++;
    serverLog(LL_WARNING, "MVCCSTATE OPSREWIND: the log of the key is not the log of the source. The log of the key is dropped.");
    if (k) mmoKeyDrop(k->dbid, k->key, 0);
    return C_OK;
}

void mmOpsDropState(const char *mvcc_key, size_t len) {
    if (mmo.keys == NULL) return;
    sds mk = sdsnewlen(mvcc_key, len);
    mmoSnapLogBefore(mk);
    dictDelete(mmo.keys, mk);
    sdsfree(mk);
}

/* Call fn for the composed key of each log. fn can look up a log (mmOpsEncodeState()): a lookup moves entries while
 * the table rehashes, so the iterator is safe (it stops the rehash). */
int mmOpsForEach(int (*fn)(const char *mvcc_key, size_t len, void *privdata), void *privdata) {
    if (mmo.keys == NULL) return C_OK;
    int ret = C_OK;
    dictIterator *di = dictGetSafeIterator(mmo.keys);
    dictEntry *de;
    while (ret == C_OK && (de = dictNext(di)) != NULL) {
        sds mk = dictGetKey(de);
        ret = fn(mk, sdslen(mk), privdata);
    }
    dictReleaseIterator(di);
    return ret;
}

unsigned long mmOpsKeyCount(void) {
    return mmo.keys ? dictSize(mmo.keys) : 0;
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* The highest GC cutoff of this node: it got all writes that are older (mmOpsMergeEnd()). The RDB and the AOF keep it. */
uint64_t mmOpsGcFloor(void) {
    return mmo.gc_floor;
}

/* The GC floor of one key (spec 017): floor, or the clock after the GC mark of the key if the mark is not older than
 * floor. The mark of a key that a slot import brought is the mark of the source, whose floor can be higher than the
 * floor of this node: the value of the key then holds the writes up to the mark, and no write of the key is between
 * the mark and the floor of the source. Else the mark is older than floor (the GC removes only older entries). */
uint64_t mmOpsKeyFloor(const char *mvcc_key, size_t len, uint64_t floor) {
    uint64_t mark = mmOpsGcMark(mvcc_key, len);
    return mark && mark >= floor ? mark + 1 : floor;
}

/* Return 1 if a fold of a peer at the clock ts is older than the GC floor of this node for the key (mmOpsKeyFloor()).
 * This node then has all writes up to its floor in its values, and the GC removed its entries that are newer than ts:
 * the fold cannot apply them again, and its value has nothing that this node does not have. The fold of a key is at the
 * clock of an older entry of its log (multi-master-ops-key-max-entries), so it can be older than the floor of a peer
 * with a higher GC cutoff. */
int mmOpsFoldBelowFloor(int dbid, robj *key, uint64_t ts) {
    sds mk = mmoComposeKeyObj(dbid, key);
    uint64_t floor = mmOpsKeyFloor(mk, sdslen(mk), mmo.gc_floor);
    sdsfree(mk);
    if (ts >= floor) return 0;
    mmo.folds_below_floor++;
    return 1;
}

void mmOpsSetGcFloor(uint64_t floor) {
    mmo.gc_floor = floor;
}

/* The GC floor of this node at the start of the current merge (mmOpsMergeBegin()). */
uint64_t mmOpsMergeLocalFloor(void) {
    return mmo.merge_floor;
}

/* The log of the key mk has each partial write since a full write that this node does not have (mvccMergeNoteOwnMark()).
 * Only this log can give the exact value when the full write comes. The progress of the peers is no proof that they have
 * these writes: a peer with a value on hold has the cover, but not the value. So the log stays until the time until
 * (seconds), while the key has that state (replicationMMKeyPartial()), in the limit of multi-master-ops-keep-memory
 * (mmoGcKeep()). A hold that is there keeps its time. */
void mmOpsHoldLog(sds mk, long long until) {
    mmoKey *k = mmoFindComposed(mk, sdslen(mk));
    if (k && k->log_hold == 0) k->log_hold = until;
}

/* Return 1 if the log k of the key mk stays (mmOpsHoldLog()). */
static int mmoLogHolds(const char *mk, size_t len, mmoKey *k) {
    if (k->log_hold == 0) return 0;
    if (k->log_hold > server.unixtime && replicationMMKeyPartial(mk, len)) return 1;
    k->log_hold = 0;
    return 0;
}

/* The floor of the kept local entries of a key in the current merge: mmOpsKeyFloor() with the GC floor of this node at its
 * start. A log that stays (mmOpsHoldLog()) has entries below the GC floor, so only the GC mark is its floor. */
uint64_t mmOpsMergeKeyFloor(const char *mk, size_t len) {
    sds key = sdsnewlen(mk, len);
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, key) : NULL;
    sdsfree(key);
    return mmOpsKeyFloor(mk, len, de && ((mmoKey *)dictGetVal(de))->log_hold ? 1 : mmo.merge_floor);
}

/* Return 1 if one of the two sides of the current merge has a log of partial writes of the key (composed key mk). */
int mmOpsMergeHasLog(sds mk) {
    return mmo.merge != NULL && dictFind(mmo.merge, mk) != NULL;
}

/* The number of keys with kept entries of the current merge (mmOpsMergeBegin()). */
unsigned long mmOpsMergeKeyCount(void) {
    return mmo.merge ? dictSize(mmo.merge) : 0;
}

/* mmOpsMergeHasLog() with the database and the name of the key. */
int mmOpsMergeHasKey(int dbid, const char *name, size_t len) {
    if (mmo.merge == NULL) return 0;
    sds mk = mmoComposeKey(dbid, name, len);
    int found = dictFind(mmo.merge, mk) != NULL;
    sdsfree(mk);
    return found;
}

/* Return 1 if fn returns 1 for each kept entry of the key mk in the current merge, of the local log or of the peer
 * log. */
int mmOpsMergeAll(sds mk, int local, int (*fn)(sds mk, uint64_t ts, const char *tb)) {
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    mmoKey *k = de ? dictGetVal(de) : NULL;
    for (size_t i = 0; k && i < k->n; i++) {
        mmoEntry *en = mmoAt(k, i);
        if (((en->flags & MMO_LOCAL_KEPT) != 0) == (local != 0) && !fn(mk, en->ts, en->tb)) return 0;
    }
    return 1;
}

/* The current merge found that the peer had each kept entry of the key mk and deleted the key: note it in the entries. They
 * go back into the log at the end of the merge, and the key goes later if no other entry came (mmOpsHasOtherState()). */
void mmOpsMergePeerHad(sds mk) {
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    mmoKey *k = de ? dictGetVal(de) : NULL;
    for (size_t i = 0; k && i < k->n; i++) mmoAt(k, i)->peer_had = 1;
}

/* Return 1 if all kept entries of the key mk in the current merge are of the local log. names (or NULL) gets the elements of
 * these entries. */
int mmOpsMergeLocalElems(sds mk, dict *names) {
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    mmoKey *k = de ? dictGetVal(de) : NULL;
    for (size_t i = 0; k && i < k->n; i++) {
        mmoEntry *en = mmoAt(k, i);
        if (!(en->flags & MMO_LOCAL_KEPT)) return 0;
        if (names == NULL || en->kind == MMO_STRING || en->elem == NULL) continue;
        sds name = sdsdup(en->elem);
        if (dictAdd(names, name, NULL) != DICT_OK) sdsfree(name);
    }
    return k != NULL;
}

/* Return 1 if fn returns 1 for each entry of the encoded log state of the key mk, 0 also if the log is not valid. */
int mmOpsLogAll(sds mk, const char *state, size_t len, int (*fn)(sds mk, uint64_t ts, const char *tb)) {
    size_t n;
    mmoEntry **e = mmoDecodeEntries(state, len, &n, 1);
    if (e == NULL) return 0;
    int all = 1;
    for (size_t i = 0; i < n; i++) {
        if (all) all = fn(mk, e[i]->ts, e[i]->tb);
        mmoEntryFree(e[i]);
    }
    zfree(e);
    return all;
}

/* The clock and the tie-break of the newest kept entry of the element elem of the key mk in the current merge, of the
 * local log or of the peer log. 0 if there is none. */
uint64_t mmOpsMergeNewestWrite(sds mk, sds elem, int local, const char **tb) {
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    mmoEntry *newest = de ? mmoElemNewest(dictGetVal(de), elem) : NULL, *en = newest;
    while (en && ((en->flags & MMO_LOCAL_KEPT) != 0) != (local != 0)) {
        en = MMO_LINK(en)->prev;
        if (en == newest) en = NULL;
    }
    if (en == NULL) return 0;
    *tb = en->tb;
    return en->ts;
}

/* Return 1 if the log of this node (local) or of the peer of the current merge has partial writes of the element elem of the
 * key mk, and the base value of the element on the other node has none of them: each one is in both logs, or it is proved that
 * the other node never had it (replicationMMOpNeverHad()). The GC of the other node can have removed a write from its log:
 * the write is then in the base value, and the sum of the base value and the log would have it two times. Not for a write that is
 * older than the floor from which the entries of the key apply (local_base or the GC floor): mmOpsMergeEnd() does not apply it,
 * so only the base value of the other node has it, and without that value the write is lost. */
int mmOpsMergeElemWritesNew(sds mk, sds elem, int local) {
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    mmoEntry *newest = de ? mmoElemNewest(dictGetVal(de), elem) : NULL;
    int found = 0;
    uint64_t floor = newest ? ((mmoKey *)dictGetVal(de))->local_base : 0;
    if (newest && floor == 0) floor = replicationMMMergeOpsFloor(mk);
    for (mmoEntry *en = newest; en; en = MMO_LINK(en)->prev == newest ? NULL : MMO_LINK(en)->prev) {
        if (!en->shared) {
            if (((en->flags & MMO_LOCAL_KEPT) != 0) != (local != 0)) continue;
            if (en->ts >= floor && replicationMMOpNeverHad(mk, !local, en->ts, en->tb) <= 0) return 0;
        }
        found = 1;
    }
    return found;
}

/* As mmOpsMergeNewestWrite(), for the oldest kept entry. */
uint64_t mmOpsMergeOldestWrite(sds mk, sds elem, int local, const char **tb) {
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    mmoEntry *newest = de ? mmoElemNewest(dictGetVal(de), elem) : NULL, *oldest = NULL;
    for (mmoEntry *en = newest; en; en = MMO_LINK(en)->prev == newest ? NULL : MMO_LINK(en)->prev)
        if (((en->flags & MMO_LOCAL_KEPT) != 0) == (local != 0) && (oldest == NULL || en->ts < oldest->ts)) oldest = en;
    if (oldest == NULL) return 0;
    *tb = oldest->tb;
    return oldest->ts;
}

/* Call fn for the composed key of each key that has kept entries in the current merge (mmOpsMergeBegin()). */
void mmOpsMergeForEachKey(void (*fn)(const char *mk, size_t len)) {
    if (mmo.merge == NULL) return;
    dictIterator *di = dictGetIterator(mmo.merge);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) fn(dictGetKey(de), sdslen(dictGetKey(de)));
    dictReleaseIterator(di);
}

static size_t mmoFirstNotOlder(mmoKey *k, uint64_t ts) {
    size_t lo = 0, hi = k->n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (mmoAt(k, mid)->ts < ts)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

/* Return 1 if a side of the current merge has an entry of the key mk with a clock from floor to ts. */
int mmOpsMergeHasEntry(sds mk, uint64_t floor, uint64_t ts) {
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    mmoKey *k = de ? dictGetVal(de) : NULL;
    size_t i = k ? mmoFirstNotOlder(k, floor) : 0;
    return k && i < k->n && mmoAt(k, i)->ts <= ts;
}

#define MMO_MERGE_RUN_MAX 1024

static void mmoMergeNotePeer(sds mk) {
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    if (de) ((mmoKey *)dictGetVal(de))->merge_peer = 1;
}

/* A full sync merge (spec 005) merges the base values of the keys, and then applies the union of the partial writes
 * of both sides in clock order (spec 017). The GC floor of a side (mmo.gc_floor) is the highest GC cutoff of the side:
 * the side got all writes that are older, so its values hold each such write that is not in its logs.
 * - mmOpsMergeBegin(): undo the local entries that are not older than the local floor; keep them for the end
 * - mmOpsMergePeerKey(): undo the peer entries that are not older than the merge floor (the higher floor of the two
 *   sides) on the loaded value; keep them for the end
 * - mmOpsMergeEnd(): apply the kept entries that are not older than the merge floor (the local floor for a key that the
 *   peer RDB does not have) and newer than the full write of their target after the merge. The base value of the side
 *   with the higher floor wins over an equal clock, so it holds the older entries (mvccMergeFloorCmp() in replication.c).
 * Two entries with the same clock and other writes are a divergence: the entry with the higher write stays (mmoWriteCmp()).
 * An entry of both sides is shared. */
static void mmoMergeKeep(const char *mk, size_t len, mmoEntry **e, size_t n) {
    if (mmo.merge == NULL) mmo.merge = dictCreate(&mmoKeyDictType);
    sds key = sdsnewlen(mk, len);
    dictEntry *de = dictFind(mmo.merge, key);
    mmoKey *k;
    if (de) {
        sdsfree(key);
        k = dictGetVal(de);
    } else {
        k = mmoKeyNew(mmoComposedDb(mk, len), mk + sizeof(uint64_t), len - sizeof(uint64_t));
        dictAdd(mmo.merge, key, k);
    }
    if (n == 0) return;
    for (size_t i = 1; i < n; i++) {
        if (mmoEntryCmp(e[i - 1], e[i]) > 0) {
            qsort(e, n, sizeof(*e), mmoEntryPtrCmp);
            break;
        }
    }
    size_t on = k->n, i = 0, j = 0;
    mmoEntry **old = mmoKeyArray(k);
    mmoKeyEmpty(k, 0);
    while (i < on || j < n) {
        mmoEntry *pick;
        int c = i == on ? 1 : (j == n ? -1 : mmoEntryCmp(old[i], e[j]));
        if (c == 0 && i < on && j < n && ((old[i]->flags ^ e[j]->flags) & MMO_LOCAL_KEPT)) old[i]->shared = e[j]->shared = 1;
        if (c < 0) {
            pick = old[i++];
        } else if (c > 0) {
            pick = e[j++];
        } else if (mmoWriteCmp(e[j], old[i]) > 0) {
            mmoEntryFree(old[i++]);
            pick = e[j++];
        } else {
            mmoEntryFree(e[j++]);
            pick = old[i++];
        }
        if (k->n && mmoEntryCmp(mmoAt(k, k->n - 1), pick) == 0) {
            if (mmoWriteCmp(pick, mmoAt(k, k->n - 1)) > 0) {
                mmoFreeAt(k, k->n - 1);
            } else {
                mmoEntryFree(pick);
                continue;
            }
        }
        mmoInsertAt(k, k->n, pick);
        replicationMMMergeYield(1);
    }
    zfree(old);
}

/* Free the entries of k at the start of a merge, with the events of the merge (replicationMMMergeYield()): the log of a
 * hot key can have millions of entries. k is then empty for mmOpsClear(). */
static void mmoKeyFreeEntriesInMerge(mmoKey *k) {
    if (k->elems) hashtableRelease(k->elems);
    k->elems = NULL;
    for (size_t j = 0; j < k->nb; j++) {
        size_t n = k->b[j]->n;
        k->b[j]->n = 0;
        for (size_t i = 0; i < n; i++) {
            mmoEntryFree(k->b[j]->e[i]);
            replicationMMMergeYield(1);
        }
    }
}

/* The first n entries of the log k leave it, and their writes stay in the value. Return 1 if the record of the key has
 * the clock of each of them (replicationMMOpGone()). A key that waits for its removal after a merge stays if one of them
 * came after the merge (replicationMMAwayWritten()). */
static int mmoEntriesGone(mmoKey *k, sds mk, size_t n) {
    int noted = 1, waits = replicationMMAwayWaits();
    for (size_t i = 0; i < n; i++) {
        mmoEntry *en = mmoAt(k, i);
        if (waits && !en->peer_had) replicationMMAwayWritten(mk);
        if (en->kind == MMO_STRING || en->elem == NULL || !replicationMMOpGone(mk, en->elem, en->ts, en->tb, 0)) noted = 0;
    }
    return noted;
}

/* A hash of all that the undo and the new run of the entries of the log k can change: the encoded log, the content and the
 * TTL of the key (a value that has only kept entries goes with the undo, and its TTL too). Return 0 if it is not known: no
 * content terms (mm_content.c), a type without them, or fields with a TTL, which the terms do not have. */
static int mmoStateHash(const mmoKey *k, const_sds mk, uint64_t *h) {
    if (!mmContentTermsValid() || mmContentInFrame()) return 0;
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    if (o && o->type != OBJ_STRING && o->type != OBJ_ZSET && (o->type != OBJ_HASH || hashTypeHasVolatileFields(o))) return 0;
    sds enc = mmOpsEncodeState(mk, sdslen(mk));
    uint64_t part[4] = {enc ? dictGenHashFunction(enc, sdslen(enc)) : 0, o ? (uint64_t)o->type + 1 : 0, o ? mmContentKeyTerm(k->dbid, objectGetVal(k->key), o) : 0,
                        o ? (uint64_t)getExpire(db, k->key) : 0};
    sdsfree(enc);
    *h = dictGenHashFunction((char *)part, sizeof(part));
    return 1;
}

/* The merge applied the kept entries m of the composed key mk: note the key for the plain replicas, but not if its log and its
 * value are as before the merge. The other changes of the key have their own notes. */
static void mmoMergeNoteLog(const mmoKey *m, const_sds mk) {
    uint64_t now;
    if (!mm_merged_notes || (m->has_before && mmoStateHash(m, mk, &now) && m->before == now)) return;
    replicationMMMergedNote(mk, sdslen(mk));
}

/* Undo the entries of the log k (composed key mk) that are not older than the GC floor of the key at the start of the
 * merge (mmOpsKeyFloor()), so the value is its base value, and keep them for mmOpsMergeEnd(). The older entries are in
 * the value and leave the log: the GC mark of the key goes to the newest of them, as for the GC (the GC raises the
 * floor at the start of a cycle and removes the entries in steps, so a log can have such entries). The mark is older
 * than the floor of the key, so the floors of this merge do not change. The log is then empty. A forkless save gets the
 * log and the value of its start first. */
static void mmoMergeTake(mmoKey *k, sds mk) {
    int first = mm_merged_notes && (mmo.merge == NULL || dictFind(mmo.merge, mk) == NULL);
    uint64_t before = 0;
    first = first && mmoStateHash(k, mk, &before);
    mmo_merge_key = mk;
    replicationMMMergeSaveKey(mk);
    mmoSnapLogBefore(mk);
    int holds = mmoLogHolds(mk, sdslen(mk), k);
    size_t n, pos = mmoFirstNotOlder(k, mmOpsKeyFloor(mk, sdslen(mk), holds ? 1 : mmo.merge_floor));
    if (pos) mmoMarkRaiseGone(k, mk, pos);
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    long long when = dbFind(db, objectGetVal(k->key)) ? getExpire(db, k->key) : -1;
    mmoEntry **e = mmoUndoTail(k, pos, 1, 0, NULL, 0, &n);
    if (when != -1 && dbFind(db, objectGetVal(k->key)) == NULL) replicationMMUndoneKeyTtl(k->dbid, k->key, when);
    for (size_t i = 0; i < n; i++) e[i]->flags |= MMO_LOCAL_KEPT;
    mmoMergeKeep(mk, sdslen(mk), e, n);
    mmoKey *m = dictGetVal(dictFind(mmo.merge, mk));
    if (holds) m->log_hold = k->log_hold;
    if (first) {
        m->has_before = 1;
        m->before = before;
    }
    zfree(e);
    mmoKeyFreeEntriesInMerge(k);
    mmo_merge_key = NULL;
}

/* A full sync merge starts: undo the entries of all keys that are not older than the GC floor of the key (mmOpsKeyFloor()),
 * so each value is its base value, and keep these entries for mmOpsMergeEnd(). The merge uses the GC floor of this node
 * at its start (mmo.merge_floor) to its end. The GC marks of this node stay: each base value holds the writes up to the
 * mark of its key, and a mark above the GC floor of the peer makes the merge of a key without a log on both sides use
 * the floor rule (mvccMergeFloorCmp() in replication.c). Without the marks, the merge used the rules without clocks
 * for such a key, and the value of the peer could win and lose the partial writes that the local GC put in the local
 * value. */
void mmOpsMergeBegin(void) {
    mmOpsFlushPending();
    mmOpsMergeEnd(0);
    mmo.merge_floor = mmo.gc_floor;
    if (mmo.keys == NULL || dictSize(mmo.keys) == 0) return;
    dictIterator *di = dictGetSafeIterator(mmo.keys);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) mmoMergeTake(dictGetVal(de), dictGetKey(de));
    dictReleaseIterator(di);
    mmoClearLogs();
}

/* In a merge (after mmOpsMergeBegin()) the clients of the node can write (replicationMMMergeAdmit()), and a partial
 * write makes a log again. Before the merge decides the value of such a key (a key of the peer RDB, mmOpsMergeJoinKey(),
 * and each key at the start of the steps after the load, mmOpsMergeJoinAll()), the log joins the merge as the logs of
 * mmOpsMergeBegin() do: its entries are undone on the value and kept, and mmOpsMergeEnd() applies them again on the
 * merged value. So a value of the peer that wins, a delete of the peer, an element merge or a type conflict does not
 * lose a partial write of a client, and the write keeps its clock (LWW). Return 1 if the key had a log. */
int mmOpsMergeJoinKey(int dbid, const char *name, size_t len) {
    if (mmo.keys == NULL || dictSize(mmo.keys) == 0) return 0;
    sds mk = mmoComposeKey(dbid, name, len);
    dictEntry *de = dictFind(mmo.keys, mk);
    if (de) {
        mmoMergeTake(dictGetVal(de), mk);
        dictDelete(mmo.keys, mk);
    }
    sdsfree(mk);
    return de != NULL;
}

/* mmOpsMergeJoinKey() for each log. fn gets the composed key of each log before its entries are undone. The steps process
 * events, and a client can make a log of a key that the walk does not reach any more. So only the logs that joined go: the
 * new log stays, as the log of a write after this walk. The merge step of its key takes it (mvccMergePeerKeyClock()). */
void mmOpsMergeJoinAll(void (*fn)(const char *mk, size_t len)) {
    if (mmo.keys == NULL || dictSize(mmo.keys) == 0) return;
    dictIterator *di = dictGetSafeIterator(mmo.keys);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds mk = dictGetKey(de);
        if (fn) fn(mk, sdslen(mk));
        mmoMergeTake(dictGetVal(de), mk);
        dictDelete(mmo.keys, mk);
    }
    dictReleaseIterator(di);
}

static robj *mmoLoadDump(sds dump, robj *key, int dbid) {
    uint16_t rdbver;
    if (verifyDumpPayload((unsigned char *)dump, sdslen(dump), &rdbver) != C_OK) return NULL;
    rio payload;
    rioInitWithBuffer(&payload, dump);
    int type = rdbLoadObjectType(&payload);
    if (type == -1) return NULL;
    int error = 0;
    robj *o = rdbLoadObject(type, &payload, objectGetVal(key), dbid, &error, 0, 0);
    return error ? NULL : o;
}

/* Return a string value with one reference and a raw encoding that the caller can change in place: v itself, or a
 * copy of it (v goes). */
static robj *mmoOwnRawString(robj *v) {
    if (v->encoding == OBJ_ENCODING_RAW && v->refcount == 1) return v;
    robj *dec = getDecodedObject(v);
    robj *raw = createRawStringObject(objectGetVal(dec), sdslen(objectGetVal(dec)));
    decrRefCount(dec);
    decrRefCount(v);
    return raw;
}

/* The merge undo of a peer entry en that expired the key restores the dump old: the elements with a peer element clock
 * after the entry (replicationMMPeerElemsAfter()) get their state in v, the value before the undo (a missing element is
 * removed), as mmoKeptSave() and mmoKeptPut() do in the database. Return old, or NULL if it has no elements. */
static robj *mmoKeptOnValue(robj *old, robj *v, mmoEntry *en, robj *key, int dbid) {
    if ((old->type != OBJ_HASH && old->type != OBJ_ZSET && old->type != OBJ_SET) || (v && v->type != old->type)) return old;
    sds *names;
    int n = replicationMMPeerElemsAfter(dbid, key, en->ts, en->tb, &names);
    server.mm_field_expire_hold++;
    for (int i = 0; i < n; i++) {
        sds name = names[i];
        if (old->type == OBJ_HASH) {
            unsigned char *vstr = NULL;
            unsigned int vlen = 0;
            long long vll = 0, ttl = EXPIRY_NONE;
            if (v && hashTypeGetValue(v, name, &vstr, &vlen, &vll, &ttl) == C_OK) {
                bool expired = false;
                sds val = vstr ? sdsnewlen(vstr, vlen) : sdsfromlonglong(vll);
                hashTypeSet(old, name, val, ttl, HASH_SET_COPY, &expired);
                sdsfree(val);
            } else {
                hashTypeDelete(old, name);
            }
        } else if (old->type == OBJ_ZSET) {
            double score;
            int out = 0;
            if (v && zsetScore(v, name, &score) == C_OK)
                zsetAdd(old, score, name, ZADD_IN_NONE, &out, NULL);
            else
                zsetDel(old, name);
        } else if (v && setTypeIsMember(v, name)) {
            setTypeAdd(old, name);
        } else {
            setTypeRemove(old, name);
        }
        sdsfree(name);
    }
    server.mm_field_expire_hold--;
    zfree(names);
    unsigned long len = old->type == OBJ_HASH ? hashTypeLength(old) : (old->type == OBJ_ZSET ? zsetLength(old) : setTypeSize(old));
    if (len == 0) {
        decrRefCount(old);
        return NULL;
    }
    return old;
}

/* Undo one peer entry on a loaded value that is not in the database. A hash field entry whose field TTL was over at
 * its clock (mmoFieldExpired()) puts back the old value with its field TTL, as mmoUndoElement() does in the database.
 * Return the new value (NULL: no key). */
static robj *mmoUndoOnValue(robj *v, long long *expire, mmoEntry *en, robj *key, int dbid) {
    if (mmoUndoesValue(en) && v) {
        if (en->kind == MMO_STRING && (en->flags & MMO_CREATED)) {
            decrRefCount(v);
            v = NULL;
        } else if (en->kind == MMO_STRING && (en->flags & MMO_DELTA)) {
            long long cur;
            if (v->type == OBJ_STRING && getLongLongFromObject(v, &cur) == C_OK) {
                decrRefCount(v);
                v = createStringObjectFromLongLongForValue(cur - en->delta);
            }
        } else if (en->kind == MMO_STRING && v->type == OBJ_STRING) {
            if (en->flags & MMO_FULL) {
                decrRefCount(v);
                v = mmoStringValue(en->bytes);
            } else {
                v = mmoOwnRawString(v);
                objectSetVal(v, mmoUndoBytes(objectGetVal(v), en));
            }
            if (en->cmd == MMO_CMD_INCREX) *expire = mmoExpire(en);
        } else if (en->kind == MMO_HASH && v->type == OBJ_HASH) {
            long long cur;
            if (mmoFieldExpired(en)) {
                bool expired = false;
                server.mm_field_expire_hold++;
                hashTypeSet(v, en->elem, en->bytes, mmoExpire(en), HASH_SET_COPY, &expired);
                server.mm_field_expire_hold--;
            } else if (en->flags & MMO_DELTA) {
                if (mmoCounterValue(v, en, &cur)) {
                    bool expired = false;
                    sds nv = sdsfromlonglong(cur - en->delta);
                    hashTypeSet(v, en->elem, nv, EXPIRY_NONE, HASH_SET_KEEP_EXPIRY, &expired);
                    sdsfree(nv);
                }
            } else if (en->flags & MMO_EXISTED) {
                bool expired = false;
                hashTypeSet(v, en->elem, en->bytes, EXPIRY_NONE, HASH_SET_KEEP_EXPIRY, &expired);
            } else {
                hashTypeDelete(v, en->elem);
            }
            if (hashTypeLength(v) == 0) {
                decrRefCount(v);
                v = NULL;
            }
        } else if (en->kind == MMO_ZSET && v->type == OBJ_ZSET) {
            if (en->flags & MMO_EXISTED) {
                double score;
                int out = 0;
                memcpy(&score, en->bytes, sizeof(score));
                zsetAdd(v, score, en->elem, ZADD_IN_NONE, &out, NULL);
            } else {
                zsetDel(v, en->elem);
            }
            if (zsetLength(v) == 0) {
                decrRefCount(v);
                v = NULL;
            }
        }
    }
    if (en->flags & MMO_EXPIRED) {
        robj *old = mmoLoadDump(mmoDump(en), key, dbid);
        if (old) {
            old = mmoKeptOnValue(old, v, en, key, dbid);
            if (v) decrRefCount(v);
            v = old;
            *expire = old ? mmoExpire(en) : -1;
        }
    }
    return v;
}

/* Undo on a loaded value v the counter writes e[lo..hi) (newest is e[hi - 1]) of one target that each changed an existing
 * value: subtract the sum of their deltas once. Return 0 (v not changed) if the target is not an integer or the sum
 * overflows: the caller then undoes them one by one. */
static int mmoUndoDeltasOnValue(robj **v, mmoEntry **e, size_t lo, size_t hi) {
    mmoEntry *a = e[hi - 1];
    long long sum = 0, cur, nv;
    for (size_t i = lo; i < hi; i++)
        if (__builtin_add_overflow(sum, e[i]->delta, &sum)) return 0;
    if (a->kind == MMO_STRING) {
        if ((*v)->type != OBJ_STRING || getLongLongFromObject(*v, &cur) != C_OK || __builtin_sub_overflow(cur, sum, &nv)) return 0;
        decrRefCount(*v);
        *v = createStringObjectFromLongLongForValue(nv);
        return 1;
    }
    if ((*v)->type != OBJ_HASH || !mmoCounterValue(*v, a, &cur) || __builtin_sub_overflow(cur, sum, &nv)) return 0;
    bool expired = false;
    sds s = sdsfromlonglong(nv);
    hashTypeSet(*v, a->elem, s, EXPIRY_NONE, HASH_SET_KEEP_EXPIRY, &expired);
    sdsfree(s);
    return 1;
}

/* A kept entry that is older than the floor of its key (mmoEntry.late). A node that was removed (REPLICAOF REMOVE, MULTIMASTER
 * FORGET) writes while the GC of the others goes on, so its writes can be older than their floor when it comes back:
 * - MMO_LATE_APPLY: it is proved that the other side never had the write, so no base value has it, and it applies. A write
 *   whose result depends on the order (MMO_LATE_LOST) applies only if it is in order (replicationMMOpInOrder())
 * - MMO_LATE_UNKNOWN: it is not known if the other side had it. It does not apply, as it could count two times
 * - an entry that is older than a fold of the other side (a new write of the full key, multi-master-ops-key-max-entries) does not
 *   apply: MMO_LATE_LOST with the proof, else MMO_LATE_UNKNOWN
 * - 0: the other side had it, so the base value has it. */
#define MMO_LATE_APPLY 1
#define MMO_LATE_LOST 2
#define MMO_LATE_UNKNOWN 3

static int mmoOrderFree(const mmoEntry *en) {
    if (en->additive || en->kind != MMO_STRING) return 1;
    return en->cmd == MMO_CMD_INCRBYFLOAT || en->cmd == MMO_CMD_PFADD || en->cmd == MMO_CMD_HLLMERGE;
}

/* Return 1 if the kept entry en is older than the floor of its key and does not apply. */
static int mmoMergeBelow(const mmoEntry *en, uint64_t floor) {
    return en->ts < floor && en->late != MMO_LATE_APPLY;
}

/* Return 1 if the entry en that applies in a merge counts in mm_ops_late_applied: it is older than floor, the clock from which the
 * entries apply on the base value, or it is older than the GC floors of the two sides (gc_floor) and the other side never had
 * it. This node can give the base value: then floor is its own, lower one. */
static int mmoMergeIsLate(const mmoEntry *en, uint64_t floor, uint64_t gc_floor) {
    return en->ts < floor || (en->late == MMO_LATE_APPLY && en->ts < gc_floor);
}

/* After the merge of the values, and before the GC marks of this node take the marks of the peer: set mmoEntry.late for the
 * kept entries of each key that are older than the floor of the key, or than the fold that gave its value. */
void mmOpsMergeLate(void) {
    if (mmo.merge == NULL) return;
    dictIterator *di = dictGetSafeIterator(mmo.merge);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmoKey *m = dictGetVal(de);
        if (m->dbid < 0) continue;
        uint64_t floor = replicationMMMergeOpsFloor(dictGetKey(de)), fold = m->n ? replicationMMFoldClock(m->dbid, m->key) : 0;
        if (fold >= floor) floor = fold + 1;
        for (size_t i = 0; i < m->n && mmoAt(m, i)->ts < floor; i++) {
            replicationMMMergeYield(1);
            mmoEntry *en = mmoAt(m, i);
            int in = !(en->flags & MMO_LOCAL_KEPT), never = replicationMMOpNeverHad(dictGetKey(de), in, en->ts, en->tb);
            if (never == 0)
                en->late = MMO_LATE_UNKNOWN;
            else if (never > 0 && fold && en->ts <= fold && !mmoFresh(m, en))
                en->late = MMO_LATE_LOST;
            else if (never > 0)
                en->late = mmoOrderFree(en) || replicationMMOpInOrder(m->dbid, m->key, dictGetKey(de), in, en->ts) ? MMO_LATE_APPLY : MMO_LATE_LOST;
        }
    }
    dictReleaseIterator(di);
}

/* A key of the peer RDB of a merge, with its peer log (state): undo the peer entries that are not older than floor on
 * the loaded value (*valp, NULL if the key did not exist before them) and keep them for mmOpsMergeEnd(). The older
 * entries stay in the value and leave the log (the GC of the peer did not reach them yet): mmOpsMergeEnd() raises the
 * GC mark of the key to the newest of them (mmo.merge_marks). Not at once: that mark can be newer than the local floor,
 * and the floors of the key for this merge (mmOpsKeyFloor()) must not change. The newest of the older entries that this node
 * never had are undone and kept too (mmOpsMergeLate()). A run of counter writes of one target
 * (at most MMO_MERGE_RUN_MAX) is undone as one sum. The older entries also tell if the value of the peer has writes that this
 * node never had (mmOpsMergeOld()). Return C_ERR if the log is not valid. */
int mmOpsMergePeerKey(int dbid, const char *name, size_t len, robj **valp, long long *expire, const char *state, size_t state_len, uint64_t floor) {
    size_t n;
    mmoEntry **e = mmoDecodeEntries(state, state_len, &n, 1);
    if (e == NULL) return C_ERR;
    size_t first = 0;
    while (first < n && e[first]->ts < floor) first++;
    sds mk = mmoComposeKey(dbid, name, len);
    int lacked = 0, unsure = 0;
    for (size_t i = 0; i < first; i++) {
        if (replicationMMOpHad(mk, 1, e[i]->ts, e[i]->tb)) continue;
        unsure = 1;
        if (!lacked) lacked = replicationMMOpNeverHad(mk, 1, e[i]->ts, e[i]->tb) > 0;
    }
    while (first && replicationMMOpNeverHad(mk, 1, e[first - 1]->ts, e[first - 1]->tb) > 0) first--;
    for (size_t i = 0; i < first; i++) {
        mmoMarkRaiseIn(&mmo.merge_marks, mk, sdslen(mk), e[i]->tb, e[i]->ts);
        replicationMMAwayOpNote(mk, e[i]->kind == MMO_STRING ? NULL : e[i]->elem, e[i]->ts, e[i]->tb);
        mmoEntryFree(e[i]);
    }
    robj *key = createStringObject(name, len);
    for (size_t i = n; i > first;) {
        size_t lo = i;
        while (lo > first && i - lo < MMO_MERGE_RUN_MAX && mmoPlain(e[lo - 1]) && (e[lo - 1]->flags & MMO_CHANGED) &&
               mmoSameTarget(e[i - 1], e[lo - 1]->kind, e[lo - 1]->elem))
            lo--;
        if (i - lo >= 2 && *valp && mmoUndoDeltasOnValue(valp, e, lo, i)) {
            mmo.summed += i - lo;
            replicationMMMergeYield(i - lo);
            i = lo;
            continue;
        }
        *valp = mmoUndoOnValue(*valp, expire, e[i - 1], key, dbid);
        replicationMMMergeYield(1);
        i--;
    }
    decrRefCount(key);
    mmoMergeKeep(mk, sdslen(mk), e + first, n - first);
    mmoMergeNotePeer(mk);
    mmoKey *m = dictGetVal(dictFind(mmo.merge, mk));
    m->peer_lacked = lacked;
    m->peer_unsure = unsure;
    sdsfree(mk);
    zfree(e);
    return C_OK;
}

/* In a merge: the log entries of the key mk below floor, on the peer (in) or on this node. *lacked: the other side never had
 * one of them, *unsure: it is not proved that it had each of them. */
void mmOpsMergeOld(sds mk, int in, uint64_t floor, int *lacked, int *unsure) {
    *lacked = *unsure = 0;
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    if (de == NULL) return;
    mmoKey *m = dictGetVal(de);
    if (in) {
        *lacked = m->peer_lacked;
        *unsure = m->peer_unsure;
        return;
    }
    for (size_t i = 0; i < m->n && mmoAt(m, i)->ts < floor; i++) {
        const mmoEntry *en = mmoAt(m, i);
        if (!(en->flags & MMO_LOCAL_KEPT) || replicationMMOpHad(mk, 0, en->ts, en->tb)) continue;
        *unsure = 1;
        if (!*lacked) *lacked = replicationMMOpNeverHad(mk, 0, en->ts, en->tb) > 0;
    }
}

/* In a merge: the peer RDB has a value, a key clock, a log or a GC mark of the key. Only then the peer floor applies to
 * the kept entries of the key (mmOpsMergeEnd()). */
void mmOpsMergeNotePeerKey(int dbid, const char *name, size_t len) {
    if (mmo.merge == NULL || dictSize(mmo.merge) == 0) return;
    sds mk = mmoComposeKey(dbid, name, len);
    mmoMergeNotePeer(mk);
    sdsfree(mk);
}

/* In a merge: the local side gives the base value of a key that the peer side can lack older writes of
 * (mvccMergePartialSide() in replication.c), also if the GC floor of the peer is higher: mmOpsMergeEnd() applies the
 * kept local entries from the floor that the key has now, not from the GC marks of the peer. exists: the key exists now.
 * Return 0 if the local side has no base: the key does not exist and has no kept local entry. */
int mmOpsMergeLocalBase(int dbid, const char *name, size_t len, int exists) {
    sds mk = mmoComposeKey(dbid, name, len);
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    uint64_t floor = mmOpsMergeKeyFloor(mk, sdslen(mk));
    sdsfree(mk);
    if (de == NULL) return exists;
    mmoKey *m = dictGetVal(de);
    for (size_t i = 0; !exists && i < m->n; i++) exists = (mmoAt(m, i)->flags & MMO_LOCAL_KEPT) != 0;
    if (exists) m->local_base = floor ? floor : 1;
    return exists;
}

/* In a merge: the kept entries of both sides apply on the base value of the key from the clock floor, not from the GC
 * marks: the base is a full write without later partial writes (mvccPartialVerdict() in replication.c). */
void mmOpsMergeBaseFrom(sds mk, uint64_t floor) {
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    if (de == NULL) return;
    ((mmoKey *)dictGetVal(de))->local_base = floor;
    ((mmoKey *)dictGetVal(de))->base_from = 1;
}

/* Return 1 if mmOpsMergeBaseFrom() gave the key a base in this merge. */
int mmOpsMergeHasBase(sds mk) {
    dictEntry *de = mmo.merge ? dictFind(mmo.merge, mk) : NULL;
    return de && ((mmoKey *)dictGetVal(de))->base_from;
}

/* The value of the key mk is on hold since the clock ts: the GC mark gets it with the origin of this node, at the end of
 * the merge as the marks of the entries that leave the log (mmo.merge_marks). */
void mmOpsMergeHeldMark(sds mk, uint64_t ts) {
    mmoMarkRaiseIn(&mmo.merge_marks, mk, sdslen(mk), server.mm_origin_id, ts);
}

/* Return 1 if an entry of the peer log of the key mk that is newer than ts left the log in this merge, because it is older
 * than the floor of the key (mmOpsMergePeerKey()): the entry can not apply on another base value. The clock of a hold of
 * this node (mmOpsMergeHeldMark()) is no entry. */
int mmOpsMergeGoneAfter(sds mk, uint64_t ts) {
    dictEntry *de = mmo.merge_marks ? dictFind(mmo.merge_marks, mk) : NULL;
    int idx[MMO_MARK_ORIGINS + 1];
    uint64_t clocks[MMO_MARK_ORIGINS + 1];
    int n = de ? mmoMarkRead(dictGetUnsignedIntegerVal(de), idx, clocks) : 0;
    for (int i = 0; i < n; i++)
        if (clocks[i] > ts && !(idx[i] && !strcasecmp(mmo.mark_origins[idx[i] - 1], server.mm_origin_id))) return 1;
    return 0;
}

/* Run the entry en of the key k in a merge (mmOpsMergeEnd()). The merge undid the partial writes of both sides. If that
 * removed the key, the run makes it again. The key then gets the TTL that was in force at the clock of en: the TTL of the
 * last TTL write before en, if it did not end and no full write or delete came after it. Each node that applied the writes
 * in the stream gave it that TTL too (mvccApplyOpTTLRegister()). A TTL write that is newer than en comes later in the
 * sequence s. */
static void mmoMergeRun(mmoKey *k, mmoEntry *en, mmoSeq *s) {
    int existed = dbFind(createDatabaseIfNeeded(k->dbid), objectGetVal(k->key)) != NULL;
    mmoRun(k, en, s);
    if (existed && !(en->flags & MMO_EXPIRED)) return;
    robj *o = dbFind(createDatabaseIfNeeded(k->dbid), objectGetVal(k->key));
    if (o == NULL || objectGetExpire(o) != -1) return;
    long long ttl;
    if (s->pending && s->w[s->iw].has_before) {
        ttl = s->w[s->iw].before;
    } else {
        uint64_t wts;
        sds wtb = NULL;
        if (!replicationMMTtlWriteBefore(k->dbid, k->key, en->ts, en->tb, &wts, &wtb, &ttl)) return;
        sdsfree(wtb);
    }
    if (ttl > (long long)(en->ts / 1000) && mmoSetTtl(k, ttl)) s->changed = 1;
}

/* The number of kept entries from e[i] (mmOpsMergeEnd()) that are counter writes of one target and apply as one sum:
 * the target exists with an integer value, no TTL of the key ends before their clocks, no one expired the key in its last
 * run, no TTL write of the runs s is between them (mmoRun() gives the key its TTL there, mmoSeqCross()), and no partial
 * sum overflows.
 * Each one then gets the undo record that mmoRun() gives it (an existing value that changed by its delta). Return 0
 * if fewer than two entries qualify: they apply one by one. A run has at most MMO_MERGE_RUN_MAX entries, so the merge
 * processes events between two runs (replicationMMMergeYield()). */
static size_t mmoMergeCounterRun(mmoKey *k, mmoEntry **e, size_t i, size_t n, uint64_t floor, const mmoSeq *s, long long *sum) {
    mmoEntry *a = e[i];
    if (!a->additive || mmoMergeBelow(a, floor)) return 0;
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    if (o == NULL || o->type != (a->kind == MMO_STRING ? OBJ_STRING : OBJ_HASH)) return 0;
    long long v;
    if (a->kind == MMO_STRING) {
        if (getLongLongFromObject(o, &v) != C_OK) return 0;
    } else {
        unsigned char *vstr = NULL;
        unsigned int vlen = 0;
        long long vll = 0, expiry = EXPIRY_NONE;
        if (hashTypeGetValue(o, a->elem, &vstr, &vlen, &vll, &expiry) != C_OK || expiry != EXPIRY_NONE) return 0;
        if (vstr == NULL)
            v = vll;
        else if (!string2ll((char *)vstr, vlen, &v))
            return 0;
    }
    long long when = getExpire(db, k->key);
    size_t j = i;
    long long acc = 0;
    while (j < n && j - i < MMO_MERGE_RUN_MAX) {
        mmoEntry *x = e[j];
        long long nv, nacc;
        if (!x->additive || mmoMergeBelow(x, floor) || !mmoSameTarget(a, x->kind, x->elem) || !mmoFresh(k, x) || mmoSeqAfter(s, x) ||
            (when != -1 && when < (long long)(x->ts / 1000)) || (x->flags & MMO_EXPIRED) || __builtin_add_overflow(v, x->delta, &nv) ||
            __builtin_add_overflow(acc, x->delta, &nacc))
            break;
        v = nv;
        acc = nacc;
        j++;
    }
    if (j - i < 2) return 0;
    *sum = acc;
    return j - i;
}

/* In a merge: each side has partial writes of a key that the other side never had, and no log has them any more. Only one value
 * stays (mvccMergeFloorCmp() in replication.c). */
void mmOpsMergeBothLack(void) {
    mmo.late_both++;
}

/* In a merge: the values of a key are different, and the value that goes has old partial writes. It is not known if the value
 * that stays has them (mvccMergeCountDoubt() in replication.c). */
void mmOpsMergeUnknown(void) {
    mmo.unknown_keys++;
}

/* The end of a merge: count and log the partial writes that are older than the GC floor. lost: also each key of
 * mmOpsMergeBothLack(). unknown: also each key of mmOpsMergeUnknown(). */
static void mmoLateReport(unsigned long late, unsigned long lost, unsigned long unknown) {
    mmo.late_applied += late;
    mmo.late_lost += lost;
    mmo.late_unknown += unknown;
    if (late) serverLog(LL_NOTICE, "MM merge: %lu applied partial writes are of a node that was not in the mesh when the GC of the other nodes passed their clocks.", late);
    if (lost)
        serverLog(LL_WARNING,
                  "MM merge: %lu partial writes, or keys with such writes, of a node that was not in the mesh are lost: the logs of the newer writes of the other nodes are gone, or both nodes have such writes without a log (mm_ops_late_lost %llu).",
                  lost, mmo.late_lost);
    if (unknown)
        serverLog(LL_WARNING,
                  "MM merge: %lu partial writes, or keys with such writes, that are older than the GC floor or a fold did not apply: it is not known if the other node had them (mm_ops_late_unknown %llu). If one of the nodes was removed from the mesh, its writes from that time can be missing: a removed node must come back with an empty data directory.",
                  unknown, mmo.late_unknown);
}

/* After the merge of the values, or after a merge that failed (floor 0): apply the kept entries of each key that are not
 * older than floor, or than the floor of the key (mmOpsKeyFloor(): the marks of this node have the peer marks now), in
 * clock order; the older entries are in the base values. A key that the peer RDB does not have (mmOpsMergeNotePeerKey(),
 * for example a key of a slot that the peer node does not own) keeps its local value, so its entries apply from the
 * local floor. The node then got all writes that are older than floor only for the data of the peer RDB: after a full
 * sync without cluster mode that is all data, and the GC floor of the node becomes floor. In a merge session
 * (replicationMMMergeKeepsNodeFloor(): cluster mode, where the peer node owns only some slots of this node, or a one-way
 * link without cluster mode, where the peer does not have the writes of the other origins of this node) the GC floor of
 * the node does not change, and each kept key that the peer RDB has gets
 * floor as the GC floor of the key (a GC mark at the clock before floor, mmOpsKeyFloor()). A key without a log on both
 * sides needs no floor: its value holds no partial write that is not in a GC mark. The entries of an element that the
 * merge keeps against an older delete (replicationMMAwayOpKept()) apply too, but they leave the log as in a GC: the
 * delete is newer, so a later merge would refuse them. The record of the key gets their clocks, or the node that made
 * the delete would not see in its own merge which element has a write that it never had. An older entry that the other
 * side never had applies too (mmOpsMergeLate()). Return the number of applied peer entries that this node did not have. */
unsigned long mmOpsMergeEnd(uint64_t floor) {
    mmoMergeMarksEnd(floor);
    unsigned long both = floor ? mmo.late_both : 0;
    unsigned long unknown = floor ? mmo.unknown_keys : 0;
    mmo.late_both = mmo.unknown_keys = 0;
    if (mmo.merge == NULL) {
        mmoLateReport(0, both, unknown);
        return 0;
    }
    dict *merge = mmo.merge;
    mmo.merge = NULL;
    int keep_floor = replicationMMMergeKeepsNodeFloor();
    unsigned long applied = 0, changes = 0, late = 0, lost = 0;
    dictIterator *di = dictGetIterator(merge);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmoKey *m = dictGetVal(de);
        if (m->dbid < 0) continue;
        mmo_merge_key = dictGetKey(de);
        mmoKey *k = mmoKeyGet(m->dbid, m->key, 1);
        mmoEntry **me = mmoKeyArray(m);
        size_t mn = m->n;
        uint64_t kfloor = floor ? mmOpsKeyFloor(dictGetKey(de), sdslen(dictGetKey(de)), m->merge_peer ? floor : (m->log_hold ? 1 : mmo.merge_floor)) : 0;
        uint64_t gc_floor = kfloor;
        if (floor && m->local_base) kfloor = m->local_base;
        if (keep_floor && m->merge_peer && floor > mmo.merge_floor) mmoMarkRaise(dictGetKey(de), sdslen(dictGetKey(de)), NULL, floor - 1);
        mmoKeyEmpty(m, 0);
        if (m->log_hold) k->log_hold = m->log_hold;
        mmoSeq seq = {0};
        if (mn) {
            mmoSeqBegin(k, &seq, me[0]);
            mmoSeqFields(k, &seq, me[0]->ts, me[0]->tb, NULL, -1);
        }
        for (size_t i = 0; i < mn; i++) {
            mmoEntry *en = me[i];
            long long sum;
            size_t run = mmoMergeCounterRun(k, me, i, mn, kfloor, &seq, &sum);
            if (run) {
                mmoAddToCounter(k, en, sum, me[i + run - 1]->ts);
                for (size_t r = i; r < i + run; r++) {
                    mmoEntry *x = me[r];
                    if (!(x->flags & MMO_LOCAL_KEPT)) changes++;
                    late += mmoMergeIsLate(x, kfloor, gc_floor);
                    x->late = x->shared = 0;
                    mmoEntryClearUndo(x);
                    x->flags = MMO_EXISTED | MMO_DELTA | MMO_CHANGED;
                    mmoInsertSorted(k, x);
                    replicationMMMergeYield(1);
                }
                applied += run;
                mmo.summed += run;
                i += run - 1;
                continue;
            }
            if (!mmoMergeBelow(en, kfloor) && floor && en->elem && !mmoFresh(k, en) && replicationMMAwayOpKept(dictGetKey(de), en->elem)) {
                if (!(en->flags & MMO_LOCAL_KEPT)) changes++;
                late += mmoMergeIsLate(en, kfloor, gc_floor);
                mmoMergeRun(k, en, &seq);
                if (replicationMMOpGone(dictGetKey(de), en->elem, en->ts, en->tb, 1))
                    mmoMarkRaiseIn(&mmo.marks, dictGetKey(de), sdslen(dictGetKey(de)), en->tb, en->ts);
                else
                    mmoMarkRaise(dictGetKey(de), sdslen(dictGetKey(de)), en->tb, en->ts);
                mmoEntryFree(en);
                applied++;
                replicationMMMergeYield(1);
                continue;
            }
            int below = mmoMergeBelow(en, kfloor), order = en->late == MMO_LATE_LOST;
            if (below || !mmoFresh(k, en)) {
                if (en->late > MMO_LATE_APPLY && (mmoFresh(k, en) ? below : en->ts <= replicationMMFoldClock(k->dbid, k->key))) {
                    lost += order;
                    unknown += !order;
                }
                if (below && !order) mmoMarkRaise(dictGetKey(de), sdslen(dictGetKey(de)), en->tb, en->ts);
                mmoEntryFree(en);
                replicationMMMergeYield(1);
                continue;
            }
            if (!(en->flags & MMO_LOCAL_KEPT)) changes++;
            en->flags &= ~MMO_LOCAL_KEPT;
            late += mmoMergeIsLate(en, kfloor, gc_floor);
            en->late = en->shared = 0;
            mmoMergeRun(k, en, &seq);
            mmoInsertSorted(k, en);
            applied++;
            replicationMMMergeYield(1);
        }
        if (mn) mmoSeqEnd(k, &seq, NULL, NULL);
        zfree(me);
        mmoKeyDropIfEmpty(k);
        mmoMergeNoteLog(m, dictGetKey(de));
        mmo_merge_key = NULL;
    }
    dictReleaseIterator(di);
    dictRelease(merge);
    if (applied) serverLog(LL_NOTICE, "MM merge: applied %lu partial writes of both sides in clock order", applied);
    mmoLateReport(late, lost + both, unknown);
    if (!keep_floor && floor > mmo.gc_floor) mmo.gc_floor = floor;
    return changes;
}

/* ---------------------------------------------------------------------------------------------------------------- */

#define MMO_GC_CHUNK 1024

/* The GC mark of a key (spec 017): the clock of the newest entry that left its log without a write of the full key (the
 * GC, or the floor of a merge), so the value holds a write that no log has. A merge of a key without a log on both
 * sides uses it: if the mark of one side is newer than the GC floor of the other side, the other side can miss that
 * write, and the side with the higher floor gives the value (mvccMergeFloorCmp() in replication.c). */
static void mmoMarkRaise(const char *mk, size_t len, const char *tie_break, uint64_t ts) {
    mmoMarkRaiseIn(&mmo.marks, mk, len, tie_break, ts);
    sds key = sdsnewlen(mk, len);
    replicationMMOpMark(key, ts);
    sdsfree(key);
}

/* Raise the mark of the key (composed key mk) for the origin of each of the first n entries of its log k. */
static void mmoMarkRaiseEntries(mmoKey *k, sds mk, size_t n) {
    sds last = NULL;
    for (size_t i = n; i-- > 0;) {
        mmoEntry *en = mmoAt(k, i);
        if (en->tb == last) continue;
        last = en->tb;
        mmoMarkRaiseIn(&mmo.marks, mk, sdslen(mk), en->tb, en->ts);
    }
}

/* The first n entries of the log k leave it, and their writes stay in the value. */
static void mmoMarkRaiseGone(mmoKey *k, sds mk, size_t n) {
    int noted = mmoEntriesGone(k, mk, n);
    mmoMarkRaiseEntries(k, mk, n);
    if (!noted) replicationMMOpMark(mk, mmoAt(k, n - 1)->ts);
}

/* The index of the origin of a tie-break ("<origin>:<replay id>", also of a fold "~<origin>") in mmo.mark_origins, 0 if
 * it has none or if the table is full. An empty name is a free index (mmoMarkOriginsFree()). */
static int mmoMarkOrigin(const char *tie_break) {
    if (tie_break == NULL) return 0;
    if (*tie_break == '~') tie_break++;
    for (int i = 0; i < CONFIG_RUN_ID_SIZE; i++)
        if (!isxdigit((unsigned char)tie_break[i])) return 0;
    int at = mmo.mark_norigins;
    for (int i = 0; i < mmo.mark_norigins; i++) {
        if (!strncasecmp(mmo.mark_origins[i], tie_break, CONFIG_RUN_ID_SIZE)) return i + 1;
        if (mmo.mark_origins[i][0] == '\0' && at == mmo.mark_norigins) at = i;
    }
    if (at == MMO_MARK_ORIGINS) return 0;
    if (mmo.mark_origins == NULL) mmo.mark_origins = zmalloc(sizeof(*mmo.mark_origins) * MMO_MARK_ORIGINS);
    memcpy(mmo.mark_origins[at], tie_break, CONFIG_RUN_ID_SIZE);
    mmo.mark_origins[at][CONFIG_RUN_ID_SIZE] = '\0';
    if (at == mmo.mark_norigins) mmo.mark_norigins++;
    return at + 1;
}

/* A full scan of the marks (mmoMarkGc()) found that they use only these indexes (bit i: the index i): the others are free
 * for new origins, so the origins of removed nodes do not fill the table. Not while a merge has marks in another table. */
static void mmoMarkOriginsFree(uint64_t used) {
    if (mmo.merge_marks) return;
    for (int i = 0; i < mmo.mark_norigins; i++)
        if (!(used >> (i + 1) & 1)) mmo.mark_origins[i][0] = '\0';
    while (mmo.mark_norigins && mmo.mark_origins[mmo.mark_norigins - 1][0] == '\0') mmo.mark_norigins--;
}

/* The indexes of the origins of a mark value and their clocks (at most MMO_MARK_ORIGINS + 1). Return their number. */
static int mmoMarkRead(uint64_t v, int *idx, uint64_t *ts) {
    if (v == 0) return 0;
    uint64_t mask = (1ULL << MMO_MARK_TS_BITS) - 1;
    mmoMarkList *l = mmoMarkListOf(v);
    if (l == NULL) {
        idx[0] = v & MMO_MARK_PACKED ? (int)(v >> MMO_MARK_TS_BITS & MMO_MARK_ORIGINS) : 0;
        ts[0] = v & MMO_MARK_PACKED ? v & mask : v;
        return 1;
    }
    for (uint64_t i = 0; i < l->n; i++) {
        idx[i] = (int)(l->o[i] >> MMO_MARK_TS_BITS & MMO_MARK_ORIGINS);
        ts[i] = l->o[i] & mask;
    }
    return (int)l->n;
}

/* The mark value of n origins. It can be a new list. A scan that runs can have passed the key, so the indexes count as used
 * for it (mmo.mark_used). */
static uint64_t mmoMarkMake(const int *idx, const uint64_t *ts, int n) {
    uint64_t top = 0;
    for (int i = 0; i < n; i++) {
        if (ts[i] > top) top = ts[i];
        mmo.mark_used |= 1ULL << idx[i];
    }
    if (top >> MMO_MARK_TS_BITS || (n == 1 && idx[0] == 0)) return top;
    if (n == 1) return MMO_MARK_PACKED | (uint64_t)idx[0] << MMO_MARK_TS_BITS | ts[0];
    mmoMarkList *l = zmalloc(sizeof(*l) + sizeof(uint64_t) * n);
    atomic_fetch_add_explicit(&mmo_mark_bytes, (long long)zmalloc_size(l), memory_order_relaxed);
    l->n = n;
    for (int i = 0; i < n; i++) l->o[i] = (uint64_t)idx[i] << MMO_MARK_TS_BITS | ts[i];
    return MMO_MARK_PACKED | MMO_MARK_LIST | (uint64_t)(uintptr_t)l;
}

/* The newest clock of a mark. */
static uint64_t mmoMarkTs(dictEntry *de) {
    int idx[MMO_MARK_ORIGINS + 1];
    uint64_t ts[MMO_MARK_ORIGINS + 1], top = 0;
    int n = mmoMarkRead(dictGetUnsignedIntegerVal(de), idx, ts);
    for (int i = 0; i < n; i++)
        if (ts[i] > top) top = ts[i];
    return top;
}

/* Raise the mark of a composed key in the dict *marks (created if NULL) to ts for the origin of tie_break (NULL: not
 * known). A clock without an origin that the mark already has with an origin is that write. */
static void mmoMarkRaiseIn(dict **marks, const char *mk, size_t len, const char *tie_break, uint64_t ts) {
    if (ts == 0) return;
    if (*marks == NULL) *marks = dictCreate(&mmoMarkDictType);
    int idx[MMO_MARK_ORIGINS + 1], origin = mmoMarkOrigin(tie_break), at = -1;
    uint64_t clocks[MMO_MARK_ORIGINS + 1];
    sds key = sdsnewlen(mk, len);
    dictEntry *de = dictFind(*marks, key);
    int n = de ? mmoMarkRead(dictGetUnsignedIntegerVal(de), idx, clocks) : 0;
    for (int i = 0; i < n; i++) {
        if (idx[i] == origin) at = i;
        if ((idx[i] == origin && clocks[i] >= ts) || (origin == 0 && clocks[i] == ts)) {
            sdsfree(key);
            return;
        }
    }
    if (marks == &mmo.marks) {
        mmSnapBefore(MM_SNAP_MARKS, key);
        replicationMMMarkMerged(key);
    }
    if (at < 0) at = n++;
    idx[at] = origin;
    clocks[at] = ts;
    if (de) {
        sdsfree(key);
        mmoMarkListFree(dictGetUnsignedIntegerVal(de));
    } else {
        dictAdd(*marks, key, NULL);
        de = dictFind(*marks, key);
    }
    dictSetUnsignedIntegerVal(de, mmoMarkMake(idx, clocks, n));
}

/* The hold of the key mk since the clock ts ends (mmOpsMergeHeldMark()): its clock leaves the GC mark. It is no write, and in
 * a later merge it looks like a write of this node that the peer never had. The entry of this node has the clock. On a plain
 * replica it is the entry of its primary: the one entry with that clock. */
void mmOpsDropHeldMark(sds mk, uint64_t ts) {
    dictEntry *de = mmo.marks ? dictFind(mmo.marks, mk) : NULL;
    int idx[MMO_MARK_ORIGINS + 1], drop = -1, same = 0;
    uint64_t clocks[MMO_MARK_ORIGINS + 1];
    int n = de ? mmoMarkRead(dictGetUnsignedIntegerVal(de), idx, clocks) : 0;
    for (int i = 0; i < n; i++) {
        if (idx[i] == 0 || clocks[i] != ts) continue;
        same++;
        drop = i;
        if (strcasecmp(mmo.mark_origins[idx[i] - 1], server.mm_origin_id)) continue;
        same = 1;
        break;
    }
    if (same != 1) return;
    mmSnapBefore(MM_SNAP_MARKS, mk);
    if (n == 1) {
        dictDelete(mmo.marks, mk);
        return;
    }
    for (int i = drop; i < n - 1; i++) {
        idx[i] = idx[i + 1];
        clocks[i] = clocks[i + 1];
    }
    mmoMarkListFree(dictGetUnsignedIntegerVal(de));
    dictSetUnsignedIntegerVal(de, mmoMarkMake(idx, clocks, n - 1));
}

/* The end of a merge (mmOpsMergeEnd()): the GC marks of this node take the marks of the peer entries that
 * mmOpsMergePeerKey() dropped below the merge floor, as the merged values hold these writes. Not after a merge that
 * failed (floor 0). */
static void mmoMergeMarksEnd(uint64_t floor) {
    dict *marks = mmo.merge_marks;
    mmo.merge_marks = NULL;
    if (marks == NULL) return;
    if (floor) {
        dictIterator *di = dictGetIterator(marks);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            int idx[MMO_MARK_ORIGINS + 1];
            uint64_t ts[MMO_MARK_ORIGINS + 1];
            int n = mmoMarkRead(dictGetUnsignedIntegerVal(de), idx, ts);
            for (int i = 0; i < n; i++)
                mmoMarkRaise(dictGetKey(de), sdslen(dictGetKey(de)), idx[i] ? mmo.mark_origins[idx[i] - 1] : NULL, ts[i]);
        }
        dictReleaseIterator(di);
    }
    dictRelease(marks);
}

/* Raise the GC mark of a key to a mark from an RDB, an AOF, the primary or a merge. The record of the key does not change:
 * from the first three it comes with its own clock of the partial writes (replicationMMOpMark()). */
void mmOpsRaiseGcMark(const char *mvcc_key, size_t len, uint64_t ts) {
    mmoMarkRaiseIn(&mmo.marks, mvcc_key, len, NULL, ts);
}

/* The origins of a mark that came with the clock of its newest write (mmOpsRaiseGcMark()): they tell all its writes, so
 * the clock without an origin goes. */
void mmOpsRaiseGcMarkOrigins(const char *mvcc_key, size_t len, const mmGcMarkOrigin *o, int n) {
    uint64_t top = 0;
    for (int i = 0; i < n; i++)
        if (o[i].ts > top) top = o[i].ts;
    if (top == 0) return;
    sds key = sdsnewlen(mvcc_key, len);
    dictEntry *de = mmo.marks ? dictFind(mmo.marks, key) : NULL;
    if (de) {
        int idx[MMO_MARK_ORIGINS + 1], m = 0;
        uint64_t ts[MMO_MARK_ORIGINS + 1];
        int have = mmoMarkRead(dictGetUnsignedIntegerVal(de), idx, ts);
        for (int i = 0; i < have; i++) {
            if (idx[i] == 0 && ts[i] == top) continue;
            idx[m] = idx[i];
            ts[m++] = ts[i];
        }
        if (m < have) {
            mmSnapBefore(MM_SNAP_MARKS, key);
            mmoMarkListFree(dictGetUnsignedIntegerVal(de));
            dictSetUnsignedIntegerVal(de, m ? mmoMarkMake(idx, ts, m) : 0);
        }
    }
    sdsfree(key);
    for (int i = 0; i < n; i++) mmoMarkRaiseIn(&mmo.marks, mvcc_key, len, o[i].origin, o[i].ts);
}

/* Replace the GC mark of a key with these origins (n 0: no mark). */
void mmOpsSetGcMarkOrigins(const char *mvcc_key, size_t len, const mmGcMarkOrigin *o, int n) {
    sds mk = sdsnewlen(mvcc_key, len);
    if (mmo.marks && dictFind(mmo.marks, mk)) {
        mmSnapBefore(MM_SNAP_MARKS, mk);
        dictDelete(mmo.marks, mk);
    }
    sdsfree(mk);
    for (int i = 0; i < n; i++) mmoMarkRaiseIn(&mmo.marks, mvcc_key, len, o[i].origin, o[i].ts);
}

static int mmoMarkOriginsOf(uint64_t v, mmGcMarkOrigin *o) {
    int idx[MMO_MARK_ORIGINS + 1];
    uint64_t ts[MMO_MARK_ORIGINS + 1];
    int n = mmoMarkRead(v, idx, ts);
    for (int i = 0; i < n; i++) o[i] = (mmGcMarkOrigin){idx[i] ? mmo.mark_origins[idx[i] - 1] : NULL, ts[i]};
    return n;
}

/* The origins of the GC mark of a key (at most MM_GC_MARK_ORIGINS_MAX), each with the clock of its newest write that left
 * the log. Return their number, 0 without a mark. */
int mmOpsGcMarkOrigins(const char *mvcc_key, size_t len, mmGcMarkOrigin *o) {
    if (mmo.marks == NULL) return 0;
    sds mk = sdsnewlen(mvcc_key, len);
    dictEntry *de = dictFind(mmo.marks, mk);
    sdsfree(mk);
    return de ? mmoMarkOriginsOf(dictGetUnsignedIntegerVal(de), o) : 0;
}

/* The origins of a GC mark in an RDB and an AOF: for each origin the 20 bytes of its ID (0: not known) and its clock
 * (u64, big endian). Add them to out. */
sds mmOpsGcMarkOriginsPack(sds out, const mmGcMarkOrigin *o, int n) {
    for (int i = 0; i < n; i++) {
        unsigned char id[CONFIG_RUN_ID_SIZE / 2] = {0};
        for (int j = 0; o[i].origin && j < CONFIG_RUN_ID_SIZE; j++) {
            char c = o[i].origin[j];
            id[j / 2] = (unsigned char)(id[j / 2] << 4 | (isdigit((unsigned char)c) ? c - '0' : tolower((unsigned char)c) - 'a' + 10));
        }
        uint64_t ts_be = htonu64(o[i].ts);
        out = sdscatlen(out, id, sizeof(id));
        out = sdscatlen(out, &ts_be, sizeof(ts_be));
    }
    return out;
}

/* Read them (o: at most MM_GC_MARK_ORIGINS_MAX, ids: the memory of their names). Return their number, 0 if not valid. */
int mmOpsGcMarkOriginsUnpack(const char *p, size_t len, mmGcMarkOrigin *o, char (*ids)[CONFIG_RUN_ID_SIZE + 1]) {
    size_t one = CONFIG_RUN_ID_SIZE / 2 + sizeof(uint64_t);
    if (len == 0 || len % one || len / one > MM_GC_MARK_ORIGINS_MAX) return 0;
    int n = (int)(len / one);
    for (int i = 0; i < n; i++, p += one) {
        int known = 0;
        uint64_t ts_be;
        for (int j = 0; j < CONFIG_RUN_ID_SIZE / 2; j++) {
            snprintf(ids[i] + 2 * j, 3, "%02x", (unsigned char)p[j]);
            if (p[j]) known = 1;
        }
        memcpy(&ts_be, p + CONFIG_RUN_ID_SIZE / 2, sizeof(ts_be));
        o[i] = (mmGcMarkOrigin){known ? ids[i] : NULL, ntohu64(ts_be)};
        if (o[i].ts > MVCC_CLOCK_MAX) return 0;
    }
    return n;
}

/* The bytes of the GC marks with more than one origin, more than those of a mark with one. */
size_t mmOpsGcMarkBytes(void) {
    long long bytes = atomic_load_explicit(&mmo_mark_bytes, memory_order_relaxed);
    return bytes > 0 ? (size_t)bytes : 0;
}

/* A forkless save (mm_snapshot.c): the clock and the origins of an entry of the table of the marks. */
uint64_t mmOpsSnapMark(dictEntry *de, mmGcMarkOrigin *o, int *n) {
    *n = mmoMarkOriginsOf(dictGetUnsignedIntegerVal(de), o);
    return mmoMarkTs(de);
}

/* The GC mark of a key, 0 if it has none. */
uint64_t mmOpsGcMark(const char *mvcc_key, size_t len) {
    if (mmo.marks == NULL) return 0;
    sds mk = sdsnewlen(mvcc_key, len);
    dictEntry *de = dictFind(mmo.marks, mk);
    sdsfree(mk);
    return de ? mmoMarkTs(de) : 0;
}

/* A delete or an overwrite of a peer with the clock ts does not apply to key: the value has a newer partial write that
 * its log does not show (mvccKeyInDoubt() in replication.c). At most one log line each second. */
void mmOpsNoteInDoubt(robj *key, uint64_t ts) {
    mmo.in_doubt++;
    if (mmo.in_doubt_log == server.unixtime) return;
    mmo.in_doubt_log = server.unixtime;
    sds name = server.hide_user_data_from_log ? sdsnew("*redacted*") : sdscatrepr(sdsempty(), objectGetVal(key), sdslen(objectGetVal(key)));
    serverLog(LL_WARNING,
              "A delete or an overwrite of a peer (clock %llu) does not apply to the key %.200s: the key has a newer partial write that the GC removed from its log. The next repair with the peer gives the key its value (mm_ops_in_doubt %llu).",
              (unsigned long long)ts, name, mmo.in_doubt);
    sdsfree(name);
}

unsigned long mmOpsGcMarkCount(void) {
    return mmo.marks ? dictSize(mmo.marks) : 0;
}

/* Call fn for each GC mark. */
int mmOpsGcMarksForEach(int (*fn)(const char *mvcc_key, size_t len, uint64_t ts, void *privdata), void *privdata) {
    if (mmo.marks == NULL) return C_OK;
    int ret = C_OK;
    dictIterator *di = dictGetSafeIterator(mmo.marks);
    dictEntry *de;
    while (ret == C_OK && (de = dictNext(di)) != NULL) {
        sds mk = dictGetKey(de);
        ret = fn(mk, sdslen(mk), mmoMarkTs(de), privdata);
    }
    dictReleaseIterator(di);
    return ret;
}

typedef struct mmoMarkScan {
    uint64_t age;
    int dbid;
    const unsigned char *slots;
    list *victims;
    uint64_t used;
} mmoMarkScan;

static void mmoMarkScanUsed(mmoMarkScan *ms, dictEntry *de) {
    int idx[MMO_MARK_ORIGINS + 1];
    uint64_t ts[MMO_MARK_ORIGINS + 1];
    int n = mmoMarkRead(dictGetUnsignedIntegerVal(de), idx, ts);
    for (int i = 0; i < n; i++) ms->used |= 1ULL << idx[i];
}

/* A mark goes when its key does not exist (a merge then has no value of this side to keep), when it is older than
 * mvcc-tombstone-max-age (not while a node that is away can lack the write, replicationMMOpMarkStays()), or with a flush of
 * its database or slots. A mark that is not older than the GC floor of this node stays, also above the memory limit: only
 * the mark tells that the value has the write (mmOpsKeyFloor()). Without it, a peer that has the write in its log applies
 * it again on this value in a merge. A mark that is not older than the state of a key that can lack older writes
 * (replicationMMKeyPartial()) also stays: it shows the start of a hold, or the later writes that only this value has. */
static void mmoMarkScanOne(void *privdata, void *entry) {
    mmoMarkScan *ms = privdata;
    dictEntry *de = entry;
    sds mk = dictGetKey(de);
    int dbid = mmoComposedDb(mk, sdslen(mk));
    uint64_t ts = mmoMarkTs(de);
    int old = ts < ms->age && !replicationMMOpMarkStays(ts), drop = dbid < 0;
    if (ts >= mmo.gc_floor) old = 0;
    if (old) {
        uint64_t since = replicationMMKeyPartial(mk, sdslen(mk));
        if (since && ts >= since) old = 0;
    }
    if (!drop && !old && ms->dbid != -2 && ms->dbid != -1 && ms->dbid != dbid) {
        mmoMarkScanUsed(ms, de);
        return;
    }
    if (!drop && !old && ms->slots) {
        int slot = (int)keyHashSlot(mk + sizeof(uint64_t), (int)(sdslen(mk) - sizeof(uint64_t)));
        if (!((ms->slots[slot >> 3] >> (slot & 7)) & 1)) {
            mmoMarkScanUsed(ms, de);
            return;
        }
    }
    if (!drop) {
        sds name = sdsnewlen(mk + sizeof(uint64_t), sdslen(mk) - sizeof(uint64_t));
        drop = server.db[dbid] == NULL || dbFind(server.db[dbid], name) == NULL;
        sdsfree(name);
        if (old && !drop) replicationMMOpMarkGone(ts);
    }
    if (drop || old)
        listAddNodeTail(ms->victims, sdsdup(mk));
    else
        mmoMarkScanUsed(ms, de);
}

static void mmoMarkDropVictims(list *victims) {
    listIter li;
    listNode *ln;
    listRewind(victims, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmSnapBefore(MM_SNAP_MARKS, listNodeValue(ln));
        dictDelete(mmo.marks, listNodeValue(ln));
        sdsfree(listNodeValue(ln));
    }
    listRelease(victims);
}

/* Remove the marks of keys that do not exist and the marks older than the age limit, until the deadline (0: a full
 * scan). dbid -2 is each database; else only the keys of the database (-1: all) and of the slots (NULL: all) that do
 * not exist (a flush). The end of a full scan frees the origins that no mark uses. */
static void mmoMarkGc(long long deadline, int dbid, const unsigned char *slots) {
    if (mmo.marks == NULL || dictSize(mmo.marks) == 0) {
        mmoMarkOriginsFree(0);
        return;
    }
    long long now = ustime();
    uint64_t age = 0;
    if (dbid == -2 && server.mvcc_tombstone_max_age > 0 && server.mvcc_tombstone_max_age < now / 1000000)
        age = (uint64_t)(now - server.mvcc_tombstone_max_age * 1000000);
    mmoMarkScan ms = {age, dbid, slots, listCreate(), 0};
    unsigned long cursor = deadline ? mmo.marks_cursor : 0;
    if (deadline && cursor == 0) mmo.mark_used = 0;
    for (unsigned long i = 1;; i++) {
        cursor = hashtableScan(mmo.marks, cursor, mmoMarkScanOne, &ms);
        if (cursor == 0 || (deadline && (i & 15) == 0 && ustime() >= deadline)) break;
    }
    mmoMarkDropVictims(ms.victims);
    if (deadline) {
        mmo.marks_cursor = cursor;
        mmo.mark_used |= ms.used;
    }
    if (cursor == 0) mmoMarkOriginsFree(deadline ? mmo.mark_used : ms.used);
}

/* forced: the cutoff of the age and the memory limit. The entries from cutoff to forced are those that a node that is
 * away can lack: they stay in a memory limit (mmoGcKeep()). */
typedef struct mmoGcCtx {
    uint64_t cutoff;
    uint64_t forced;
    list *victims;
    long long deadline;
    int stop;
} mmoGcCtx;

/* The limit of the bytes of the entries that stay after the forced cutoff, with the element state that stays for them
 * (mmOpsHoldsElems()): multi-master-ops-keep-memory, at most the half of mvcc-tombstone-max-memory. */
static size_t mmoKeepLimit(void) {
    size_t max = server.mm_ops_keep_memory;
    if (server.mvcc_tombstone_max_memory && server.mvcc_tombstone_max_memory / 2 < max) max = server.mvcc_tombstone_max_memory / 2;
    return max;
}

/* One key uses at most this part of the limit. Above it, its oldest entries go until it uses the half of its part. */
#define MMO_KEEP_KEY_PART 8

/* An estimate of the bytes of the log of a key without its entries, its names and its first block. */
#define MMO_KEEP_KEY_BYTES (sizeof(mmoKey) + 160)

/* The first n entries of the log k leave it above the limit of mmoKeepLimit(), while a node that is away can lack them. As for
 * each GC, their writes stay in the value, and the GC mark of the key is its floor (mmOpsKeyFloor()). The plain replicas
 * get the mark later (mmoKeptDropsFeed()): this can run in a scan of the logs. */
static void mmoKeepDrop(sds mk, mmoKey *k, size_t n) {
    uint64_t ts = mmoAt(k, n - 1)->ts;
    while (n) {
        size_t drop = n < MMO_GC_CHUNK ? n : MMO_GC_CHUNK;
        mmoMarkRaiseGone(k, mk, drop);
        mmoDropPrefix(k, drop);
        mmo.gc_removed += drop;
        mmo.kept_dropped += drop;
        n -= drop;
    }
    if (mmo.kept_drops == NULL) mmo.kept_drops = listCreate();
    listAddNodeTail(mmo.kept_drops, sdscatsds(sdsnewlen(&ts, sizeof(ts)), mk));
}

/* Send the drops of mmoKeepDrop() to the plain replicas. */
static void mmoKeptDropsFeed(void) {
    list *drops = mmo.kept_drops;
    mmo.kept_drops = NULL;
    if (drops == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(drops, &li);
    while ((ln = listNext(&li)) != NULL) {
        sds d = listNodeValue(ln);
        uint64_t ts;
        memcpy(&ts, d, sizeof(ts));
        replicationMMOpsFeedMark(d + sizeof(ts), sdslen(d) - sizeof(ts), ts);
        sdsfree(d);
    }
    listRelease(drops);
    if (server.mm_ops_keep_memory == 0 || server.unixtime - mmo.kept_log < 60) return;
    mmo.kept_log = server.unixtime;
    serverLog(LL_WARNING,
              "The partial writes that a peer that is away can lack use more memory than multi-master-ops-keep-memory (%zu bytes): the oldest ones left the logs (mm_ops_kept_dropped %llu). If the peer wrote a new value of such a key, only the newest write stays. A larger multi-master-ops-keep-memory keeps more of them.",
              mmoKeepLimit(), mmo.kept_dropped);
}

/* The entries of the log k below the forced cutoff stay if they are in the limit (mmoKeepLimit()), else the oldest of
 * them or all of them go. All go also if the logs come near multi-master-ops-max-entries: a fold of the key would make its
 * value a new write of the full key. Return 1 if entries left the log. */
static int mmoGcKeep(sds mk, mmoKey *k, uint64_t forced) {
    size_t n = mmoFirstNotOlder(k, forced), limit = mmoKeepLimit(), part = limit / MMO_KEEP_KEY_PART;
    if (n == 0) return 0;
    size_t fixed = MMO_KEEP_KEY_BYTES + 2 * sdsAllocSize(mk) + mmoBlockSize(k->b[0]->cap);
    size_t bytes = (size_t)((double)k->bytes * n / k->n) + fixed, drop = 0;
    long long max = server.mm_ops_max_entries;
    if (k->keep_none || limit == 0 || (max > 0 && mmo.entries > (unsigned long long)max / 10 * 8)) {
        drop = n;
    } else if (bytes > part) {
        drop = n - (size_t)((double)n * (part / 2) / bytes);
        bytes = part / 2;
    }
    if (drop < n && mmo.kept_scan_bytes + mmo.held_bytes + bytes > limit) drop = n;
    k->keep_none = 0;
    if (drop < n) {
        mmo.kept_scan_bytes += bytes;
        mmo.kept_scan_keys++;
    }
    if (drop) mmoKeepDrop(mk, k, drop);
    return drop > 0;
}

/* The scan of all logs is done: what it kept is the sum of the node. */
static void mmoKeepScanEnd(void) {
    mmo.kept_bytes = mmo.kept_scan_bytes;
    mmo.kept_keys = mmo.kept_scan_keys;
    mmo.kept_scan_bytes = 0;
    mmo.kept_scan_keys = 0;
}

/* Return 1 if the GC must not remove element state of the key mk now: its log has an entry that stays below cutoff. The
 * removal gives the key a reset clock that is newer than the entry, and the entry is then old (mmoFresh()): the merge
 * loses its write. The same if the reset clock of the key is already newer. bytes: the element state of the key, in the
 * limit of mmoKeepLimit(). Above it the next GC of the log removes the entries, and then the element state can go. */
int mmOpsHoldsElems(const char *mvcc_key, size_t len, uint64_t cutoff, uint64_t reset, size_t bytes) {
    if (mmo.keys == NULL || dictSize(mmo.keys) == 0 || server.mm_ops_keep_memory == 0) return 0;
    mmoKey *k = mmoFindComposed(mvcc_key, len);
    size_t i = k ? mmoFirstNotOlder(k, mmo.gc_floor) : 0;
    if (k == NULL || i == k->n) return 0;
    uint64_t ts = mmoAt(k, i)->ts;
    if (ts >= cutoff) return ts <= reset;
    if (k->keep_none) return 1;
    if (mmo.held_scan_bytes + mmo.kept_bytes + bytes > mmoKeepLimit())
        k->keep_none = 1;
    else
        mmo.held_scan_bytes += bytes;
    return 1;
}

/* The scan of all element entries is done (mmOpsHoldsElems()). */
void mmOpsHoldsElemsEnd(void) {
    mmo.held_bytes = mmo.held_scan_bytes;
    mmo.held_scan_bytes = 0;
}

/* The bytes of the element state that stays for the logs. */
size_t mmOpsHeldBytes(void) {
    return mmo.held_bytes;
}

/* A plain replica: its primary removed the entries of the log of a key up to the clock ts (mmoKeepDrop()). The mark of the
 * key gets their origins. */
void mmOpsDropUntil(const char *mvcc_key, size_t len, uint64_t ts) {
    mmoKey *k = mmoFindComposed(mvcc_key, len);
    size_t n = k ? mmoFirstNotOlder(k, ts + 1) : 0;
    if (n == 0) return;
    sds mk = sdsnewlen(mvcc_key, len);
    mmoMarkRaiseEntries(k, mk, n);
    sdsfree(mk);
    mmoDropPrefix(k, n);
    mmo.gc_removed += n;
    mmoKeyDropIfEmpty(k);
}

/* Before a fold of the key mk above a limit of its entries: the entries below the forced cutoff leave the log without a
 * fold, as in a GC. A fold gives the old writes the clock of a new write of the full key, which removes the writes of a
 * peer that is away. Return the log, NULL if it is empty now. */
static mmoKey *mmoKeepDropBeforeFold(sds mk, mmoKey *k) {
    size_t n = mmo.forced > mmo.gc_floor ? mmoFirstNotOlder(k, mmo.forced) : 0;
    if (n == 0) return k;
    mmoKeepDrop(mk, k, n);
    if (k->n == 0) {
        mmoKeyDropIfEmpty(k);
        k = NULL;
    }
    mmoKeptDropsFeed();
    return k ? mmoFindComposed(mk, sdslen(mk)) : NULL;
}

/* Remove the entries of a log that are older than the cutoff, MMO_GC_CHUNK entries at a time. At the deadline (0: no
 * deadline) the GC stops, and the key goes to mmo.gc_resume: the next call goes on with it first. The log of a key that waits
 * for its removal after a merge stays (mmAwayGcHolds()), and a log that can give an exact value stays in the memory limit
 * (mmOpsHoldLog()). */
static void mmoGcKey(mmoGcCtx *gc, sds mk, mmoKey *k) {
    if (mmSnapHolds(mk) || mmAwayGcHolds(mk)) return;
    size_t removed = 0;
    if (mmoLogHolds(mk, sdslen(mk), k)) {
        if (mmoGcKeep(mk, k, gc->forced > gc->cutoff ? gc->forced : gc->cutoff) && k->n == 0) listAddNodeTail(gc->victims, sdsdup(mk));
        return;
    }
    while (k->n && mmoAt(k, 0)->ts < gc->cutoff) {
        if (gc->stop) {
            if (mmo.gc_resume == NULL) mmo.gc_resume = listCreate();
            listAddNodeTail(mmo.gc_resume, sdsdup(mk));
            return;
        }
        size_t drop = 0;
        while (drop < k->n && drop < MMO_GC_CHUNK && mmoAt(k, drop)->ts < gc->cutoff) drop++;
        mmoMarkRaiseGone(k, mk, drop);
        mmoDropPrefix(k, drop);
        mmo.gc_removed += drop;
        removed += drop;
        if (gc->deadline && ustime() >= gc->deadline) gc->stop = 1;
    }
    if (k->n && gc->forced > gc->cutoff && mmoGcKeep(mk, k, gc->forced)) removed = 1;
    if (removed && k->n == 0) listAddNodeTail(gc->victims, sdsdup(mk));
}

static void mmoGcResume(mmoGcCtx *gc) {
    list *keys = mmo.gc_resume;
    mmo.gc_resume = NULL;
    if (keys == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(keys, &li);
    while ((ln = listNext(&li)) != NULL) {
        sds mk = listNodeValue(ln);
        mmoKey *k = mmSnapHolds(mk) ? NULL : mmoFindComposed(mk, sdslen(mk));
        if (k) mmoGcKey(gc, mk, k);
        sdsfree(mk);
    }
    listRelease(keys);
}

static void mmoGcScan(void *privdata, void *entry) {
    dictEntry *de = entry;
    mmoGcKey(privdata, dictGetKey(de), dictGetVal(de));
}

static void mmoGcDropVictims(mmoGcCtx *gc) {
    listIter li;
    listNode *ln;
    listRewind(gc->victims, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmoSnapLogBefore(listNodeValue(ln));
        dictDelete(mmo.keys, listNodeValue(ln));
        sdsfree(listNodeValue(ln));
    }
    listRelease(gc->victims);
}

/* Remove the entries that are older than the cutoff of the tombstone GC: no frame that is older than the cutoff can
 * come any more, and the GC marks that have no use (mmoMarkGc()). forced: the cutoff of the age and the memory limit. The
 * entries from cutoff to forced can be missing on a node that is away: they stay in a limit (mmoGcKeep()), and the GC
 * floor of the node is cutoff. Return 1 at the end of a full scan that removed entries below cutoff: the replicas then do
 * the same. */
int mmOpsGc(uint64_t cutoff, uint64_t forced, long long deadline) {
    mmOpsFlushPending();
    if (cutoff > mmo.gc_floor) mmo.gc_floor = cutoff;
    mmo.forced = forced;
    if (mmo.keys == NULL || (cutoff == 0 && forced == 0) || dictSize(mmo.keys) == 0) {
        mmo.kept_scan_bytes = mmo.kept_scan_keys = 0;
        mmoKeepScanEnd();
        if (ustime() < deadline) mmoMarkGc(deadline, -2, NULL);
        return 0;
    }
    unsigned long long removed = mmo.gc_removed;
    mmoGcCtx gc = {cutoff, forced, listCreate(), deadline, 0};
    mmoGcResume(&gc);
    for (unsigned long i = 1; !gc.stop; i++) {
        mmo.gc_cursor = hashtableScan(mmo.keys, mmo.gc_cursor, mmoGcScan, &gc);
        if (mmo.gc_cursor == 0 || ((i & 15) == 0 && ustime() >= deadline)) break;
    }
    mmoGcDropVictims(&gc);
    if (!gc.stop && ustime() < deadline) mmoMarkGc(deadline, -2, NULL);
    if (mmo.gc_removed != removed) mmo.gc_cycle_removed = 1;
    mmoKeptDropsFeed();
    if (mmo.gc_cursor != 0 || mmo.gc_resume != NULL) return 0;
    mmoKeepScanEnd();
    if (!mmo.gc_cycle_removed) return 0;
    mmo.gc_cycle_removed = 0;
    return cutoff > 0;
}

typedef struct mmoFoldCand {
    sds mk;
    size_t n;
} mmoFoldCand;

static int mmoFoldCandCmp(const void *a, const void *b) {
    size_t na = ((const mmoFoldCand *)a)->n, nb = ((const mmoFoldCand *)b)->n;
    return na < nb ? 1 : (na > nb ? -1 : 0);
}

static void mmoFoldListFree(void) {
    for (size_t i = 0; i < mmo.fold_n; i++) sdsfree(mmo.fold_keys[i]);
    zfree(mmo.fold_keys);
    mmo.fold_keys = NULL;
    mmo.fold_n = mmo.fold_pos = 0;
}

/* The keys that have a log, the key with the most entries first. */
static void mmoFoldListMake(void) {
    size_t cnt = dictSize(mmo.keys), n = 0;
    mmoFoldCand *c = zmalloc(sizeof(*c) * (cnt ? cnt : 1));
    dictIterator *di = dictGetIterator(mmo.keys);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL && n < cnt) {
        mmoKey *k = dictGetVal(de);
        c[n].mk = sdsdup(dictGetKey(de));
        c[n++].n = k->n;
    }
    dictReleaseIterator(di);
    qsort(c, n, sizeof(*c), mmoFoldCandCmp);
    mmo.fold_keys = zmalloc(sizeof(sds) * (n ? n : 1));
    for (size_t i = 0; i < n; i++) mmo.fold_keys[i] = c[i].mk;
    mmo.fold_n = n;
    mmo.fold_pos = 0;
    zfree(c);
}

/* Return 1 if the fold of k keeps its entries from pos to the end (the newer entries) without a rewind
 * (mmoFoldDirect()): the key is a string without a TTL, no TTL write or TTL undo of the key is newer than these
 * entries, each of them is a string write that is not a full write, did not make or expire the key, is not INCREX and
 * is not in a run of HyperLogLog writes, and the oldest of them is fresh (the freshness of a string write depends only on
 * its clock, so the newer ones are fresh too). Then the runs of these entries on the value at the clock of the fold
 * give the current value and the same undo records again. */
static int mmoFoldDirectOk(mmoKey *k, size_t pos) {
    if (pos >= k->n || k->ttl_undo_tb) return 0;
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    if (o == NULL || o->type != OBJ_STRING || getExpire(db, k->key) != -1) return 0;
    for (size_t i = pos; i < k->n; i++) {
        mmoEntry *en = mmoAt(k, i);
        if (en->kind != MMO_STRING || (en->flags & (MMO_CREATED | MMO_EXPIRED | MMO_HLLRUN)) || mmoIsHll(en) ||
            en->cmd == MMO_CMD_INCREX || mmoIsFullWrite(en))
            return 0;
    }
    if (!mmoFresh(k, mmoAt(k, pos))) return 0;
    mmTtlWrite *w = NULL;
    int nw = replicationMMTtlWritesAfter(k->dbid, k->key, mmoAt(k, pos)->ts, mmoAt(k, pos)->tb, &w);
    replicationMMTtlWritesFree(w, nw);
    return nw == 0;
}

/* The fold of k at the clock ts for mmoFoldDirectOk(): the value at ts comes from the undo records of the newer entries
 * on a copy of the value (mmoUndoOnValue()), the fold writes it (replicationMMFoldValue()), and then the key gets its
 * current value again and the log gets the newer entries back with their undo records, without a run of each entry.
 * Before, the fold undid and ran again half of multi-master-ops-key-max-entries entries in the data, and with the send
 * of the result it stopped the event loop for 150 ms and more. The changes of the fold are one execution unit, so the
 * content and epoch digests see only the change of the clocks of the key. */
static void mmoFoldDirect(mmoKey *k, size_t pos, uint64_t ts) {
    int dbid = k->dbid;
    serverDb *db = createDatabaseIfNeeded(dbid);
    robj *key = k->key;
    incrRefCount(key);
    robj *dec = getDecodedObject(dbFind(db, objectGetVal(key)));
    robj *now = createRawStringObject(objectGetVal(dec), sdslen(objectGetVal(dec)));
    robj *at = createRawStringObject(objectGetVal(dec), sdslen(objectGetVal(dec)));
    decrRefCount(dec);
    long long expire = -1;
    size_t n = k->n - pos;
    mmoEntry **e = zmalloc(sizeof(mmoEntry *) * n);
    for (size_t i = n; i > 0; i--) {
        e[i - 1] = mmoAt(k, pos + i - 1);
        at = mmoUndoOnValue(at, &expire, e[i - 1], key, dbid);
        mmoRemoveAt(k, pos + i - 1);
    }
    int unit = server.execution_nesting == 0;
    if (unit) enterExecutionUnit(1, 0);
    replicationMMFoldValue(dbid, key, ts, at, -1);
    if (at) decrRefCount(at);
    server.rreplay_exec_depth++;
    mmoKey *nk = mmoKeyGet(dbid, key, 1);
    mmoCtx ctx;
    mmoBegin(&ctx, e[n - 1]->ts);
    if (dbFind(db, objectGetVal(key)))
        setKey(NULL, db, key, &now, SETKEY_KEEPTTL | SETKEY_ALREADY_EXIST | SETKEY_NO_SIGNAL);
    else
        dbAdd(db, key, &now);
    mmoEnd(&ctx);
    mmoEmit em = {0};
    em.key_level = 1;
    for (size_t i = 0; i < n; i++) {
        mmoInsertSorted(nk, e[i]);
        mmoEmitPut(&em, e[i]);
    }
    zfree(e);
    mmoEmitChange(nk, &em);
    zfree(em.puts);
    mmoKeyDropIfEmpty(nk);
    server.rreplay_exec_depth--;
    if (unit) {
        exitExecutionUnit();
        postExecutionUnitOperations();
    }
    mmo.key_folds_direct++;
    decrRefCount(key);
}

/* The value of a DUMP payload of a string (NULL: not a valid string payload). */
static robj *mmoLoadStringPayload(robj *payload) {
    uint16_t rdbver = 0;
    if (!sdsEncodedObject(payload) ||
        verifyDumpPayload(objectGetVal(payload), sdslen(objectGetVal(payload)), &rdbver) == C_ERR)
        return NULL;
    rio r;
    rioInitWithBuffer(&r, objectGetVal(payload));
    if (rdbLoadObjectType(&r) != RDB_TYPE_STRING) return NULL;
    robj *o = rdbLoadObject(RDB_TYPE_STRING, &r, NULL, -1, NULL, RDBFLAGS_NONE, 0);
    if (o == NULL) return NULL;
    robj *d = getDecodedObject(o);
    decrRefCount(o);
    return d;
}

/* Before the fold of a peer (MMFOLD with the DUMP payload of a string without a TTL) on a key with newer entries from
 * pos (mmOpsSaveNewer()): if the fold keeps them without a rewind (mmoFoldDirectOk()) and their undo records on a copy
 * of the value give the value of the fold, remove them from the log without an undo. The undo of a counter write gives
 * an integer encoded value: the compare uses the string value of each encoding. *e and *n get them, *now a copy of
 * the current value. Return 1 if so. The value of the key after the fold and the runs of the entries is then the
 * current value (mmoFoldKept()). Else return 0 and change nothing: the entries go back with an undo and a run of
 * each. */
static int mmoFoldKeeps(mmoKey *k, size_t pos, robj *payload, mmoEntry ***e, size_t *n, robj **now) {
    if (!mmoFoldDirectOk(k, pos)) return 0;
    robj *fold = mmoLoadStringPayload(payload);
    if (fold == NULL) return 0;
    robj *dec = getDecodedObject(dbFind(createDatabaseIfNeeded(k->dbid), objectGetVal(k->key)));
    robj *at = createRawStringObject(objectGetVal(dec), sdslen(objectGetVal(dec)));
    long long expire = -1;
    for (size_t i = k->n; i > pos && at; i--) at = mmoUndoOnValue(at, &expire, mmoAt(k, i - 1), k->key, k->dbid);
    int same = at && at->type == OBJ_STRING && equalStringObjects(at, fold);
    if (at) decrRefCount(at);
    decrRefCount(fold);
    if (!same) {
        decrRefCount(dec);
        return 0;
    }
    *now = createRawStringObject(objectGetVal(dec), sdslen(objectGetVal(dec)));
    decrRefCount(dec);
    *n = k->n - pos;
    *e = zmalloc(sizeof(mmoEntry *) * *n);
    for (size_t i = *n; i > 0; i--) {
        (*e)[i - 1] = mmoAt(k, pos + i - 1);
        mmoRemoveAt(k, pos + i - 1);
    }
    return 1;
}

/* After the fold of a peer that mmoFoldKeeps() accepted: the key gets the value it had before the fold, and the log
 * gets the newer entries back with their undo records, without a run of each entry. Return 1 if so, 0 if the key is not
 * a string any more (then the entries run again on the value of the fold). */
static int mmoFoldKept(mmoKey *k, mmoSavedKey *sk) {
    serverDb *db = createDatabaseIfNeeded(k->dbid);
    robj *o = dbFind(db, objectGetVal(k->key));
    if (o && (o->type != OBJ_STRING || getExpire(db, k->key) != -1)) return 0;
    mmoCtx ctx;
    mmoBegin(&ctx, sk->e[sk->n - 1]->ts);
    robj *now = sk->now;
    sk->now = NULL;
    if (o)
        setKey(NULL, db, k->key, &now, SETKEY_KEEPTTL | SETKEY_ALREADY_EXIST | SETKEY_NO_SIGNAL);
    else
        dbAdd(db, k->key, &now);
    mmoEnd(&ctx);
    mmoEmit em = {0};
    em.key_level = 1;
    for (size_t i = 0; i < sk->n; i++) {
        mmoInsertSorted(k, sk->e[i]);
        mmoEmitPut(&em, sk->e[i]);
    }
    zfree(sk->e);
    mmoEmitChange(k, &em);
    zfree(em.puts);
    mmoKeyDropIfEmpty(k);
    mmo.peer_folds_direct++;
    return 1;
}

/* Run a fold of a peer (mmFoldApply() in replication.c) with its DUMP payload: a payload of a string without a TTL can
 * keep the newer entries of the key without a rewind (mmoFoldKeeps()). payload NULL ends it. */
void mmOpsFoldPayload(robj *payload) {
    mmo.fold_payload = payload;
}

/* Fold the entries of k that are not newer than the entry at pos - 1 (pos > 0): undo the newer entries, so the value is
 * the value at the clock of the fold, fold it (replicationMMFold()), apply the newer entries again and send the result to
 * the AOF and the replicas (the fold goes there as a write of the full key). The newer entries of a plain string stay
 * without a rewind (mmoFoldDirect()). A partial write that is not newer than the fold and comes later is lost on all
 * nodes. The changes of the fold are one execution unit, as in mmoFoldDirect(): each entry runs at its own clock
 * (mmoBegin()), and the digests see only the change of the clocks of the key. As in mmOpsSaveNewer(), a key whose TTL
 * ended expires before the undo, and the lazy expire of the undone value waits until the newer entries run again
 * (mmOpsExpireHeld()). Return 0 if the key expired and has no log to fold. */
static int mmoFoldOlder(mmoKey *k, size_t pos) {
    uint64_t ts = mmoAt(k, pos - 1)->ts;
    int dbid = k->dbid;
    robj *key = k->key;
    incrRefCount(key);
    int unit = server.execution_nesting == 0;
    if (unit) enterExecutionUnit(1, 0);
    replicationMMLookupReplayKey(dbid, key);
    k = mmoKeyGet(dbid, key, 0);
    if (k) pos = mmoFirstNotOlder(k, ts + 1);
    if (k && mmoFoldDirectOk(k, pos)) {
        mmoFoldDirect(k, pos, ts);
    } else if (k) {
        size_t n = 0;
        mmoEntry **e = pos < k->n ? mmoUndoTail(k, pos, 1, 0, NULL, 0, &n) : NULL;
        mmoUndone u;
        if (n) mmoUndoHoldBegin(&u, dbid, key, ts);
        replicationMMFold(dbid, key, ts);
        if (n) {
            mmoUndoHoldEnd(&u);
            server.rreplay_exec_depth++;
            mmoKey *nk = mmoKeyGet(dbid, key, 1);
            mmoEmit em = {0};
            em.key_level = 1;
            mmoSeq seq;
            mmoSeqBegin(nk, &seq, e[0]);
            mmoRedo(nk, e, n, &em, &seq);
            mmoSeqEnd(nk, &seq, &em, NULL);
            mmoEmitChange(nk, &em);
            zfree(em.puts);
            mmoKeyDropIfEmpty(nk);
            server.rreplay_exec_depth--;
        } else {
            zfree(e);
        }
    }
    decrRefCount(key);
    if (unit) {
        exitExecutionUnit();
        postExecutionUnitOperations();
    }
    return k != NULL;
}

/* The logs of string keys above multi-master-ops-key-max-entries: fold the older entries of each, so it keeps half of the
 * limit. A late write undoes and applies again the newer entries of its key, so the limit bounds the cost of one late
 * write. The log of a collection is not folded: a late write of an element undoes only the entries of that element. */
static void mmoFoldLongLogs(long long deadline) {
    long long max = server.mm_ops_key_max_entries;
    while (mmo.long_logs && listLength(mmo.long_logs)) {
        listNode *ln = listFirst(mmo.long_logs);
        sds mk = listNodeValue(ln);
        if (mmSnapHolds(mk)) break;
        mmoKey *k = mmoFindComposed(mk, sdslen(mk));
        listDelNode(mmo.long_logs, ln);
        if (k == NULL) continue;
        k->long_log = 0;
        if (max > 0 && k->n > (size_t)max && (k = mmoKeepDropBeforeFold(mk, k)) == NULL) continue;
        if (max <= 0 || k->n <= (size_t)max || replicationMMKeyIsPartial(k->dbid, k->key)) continue;
        unsigned long long before = mmo.entries;
        if (mmoFoldOlder(k, k->n - (size_t)max / 2)) mmo.key_folds++;
        mmo.folded += before > mmo.entries ? before - mmo.entries : 0;
        postExecutionUnitOperations();
        if (ustime() >= deadline) break;
    }
}

/* The limit of the logs (multi-master-ops-max-entries): above it, fold the logs of the keys with the most entries, in
 * the time limit, until the logs hold 90% of the limit. Not a key that can lack older writes (replicationMMKeyIsPartial()):
 * its fold gave its value to the nodes that have all writes. A fold is a write of the full key at the clock of the newest entry
 * of its log (replicationMMFold()): the log goes on all nodes, and a partial write that is not newer and comes later is
 * lost on all nodes. */
void mmOpsFold(long long deadline) {
    mmOpsFlushPending();
    mmoFoldLongLogs(deadline);
    long long max = server.mm_ops_max_entries;
    if (max <= 0 || mmo.keys == NULL || (mmo.fold_n == 0 && mmo.entries <= (unsigned long long)max)) {
        mmoFoldListFree();
        return;
    }
    unsigned long long low = (unsigned long long)(max - max / 10);
    if (mmo.fold_pos == mmo.fold_n) {
        mmoFoldListFree();
        mmoFoldListMake();
    }
    while (mmo.fold_pos < mmo.fold_n && mmo.entries > low) {
        sds mk = mmo.fold_keys[mmo.fold_pos++];
        if (mmSnapHolds(mk)) continue;
        mmoKey *k = mmoFindComposed(mk, sdslen(mk));
        if (k == NULL || replicationMMKeyIsPartial(k->dbid, k->key)) continue;
        if ((k = mmoKeepDropBeforeFold(mk, k)) == NULL || mmo.entries <= low) continue;
        unsigned long long before = mmo.entries;
        robj *key = k->key;
        incrRefCount(key);
        replicationMMFold(k->dbid, key, mmoAt(k, k->n - 1)->ts);
        decrRefCount(key);
        mmo.folds++;
        mmo.folded += before - mmo.entries;
        postExecutionUnitOperations();
        if (ustime() >= deadline) break;
    }
    if (mmo.entries <= low || mmo.fold_pos == mmo.fold_n) mmoFoldListFree();
}

/* A replica: the GC of its primary did a full scan with this cutoff. mmOpsGcCron() removes the entries in steps. */
void mmOpsGcRequest(uint64_t cutoff) {
    if (cutoff > mmo.gc_requested) mmo.gc_requested = cutoff;
}

/* The GC that mmOpsGcRequest() asks for, in the time limit. */
void mmOpsGcCron(long long deadline) {
    if (mmo.gc_requested == 0) return;
    mmOpsGc(mmo.gc_requested, mmo.gc_requested, deadline);
    if (mmo.gc_cursor == 0 && mmo.gc_resume == NULL) mmo.gc_requested = 0;
}

/* The GC of all logs with this cutoff and of the GC marks (mmoMarkGc()) now (an AOF load, DEBUG MM-OPS-GC). */
void mmOpsGcAll(uint64_t cutoff) {
    if (cutoff > mmo.gc_floor) mmo.gc_floor = cutoff;
    mmoMarkGc(0, -2, NULL);
    if (mmo.keys == NULL || cutoff == 0) return;
    mmoGcCtx gc = {cutoff, cutoff, listCreate(), 0, 0};
    unsigned long cursor = 0;
    do {
        cursor = hashtableScan(mmo.keys, cursor, mmoGcScan, &gc);
    } while (cursor != 0);
    mmoGcDropVictims(&gc);
}

/* Check the element lists of a log: each list has only entries of its element, in the order of the log, and the lists
 * together have each entry of an element once. Return 0 and *err if not. */
static int mmoCheckKey(mmoKey *k, char **err) {
    size_t elem_entries = 0, linked = 0;
    for (size_t i = 0; i < k->n; i++) {
        mmoEntry *en = mmoAt(k, i);
        if (en->kind != MMO_STRING && en->elem) elem_entries++;
    }
    if (k->elems) {
        hashtableIterator it;
        void *next;
        hashtableInitIterator(&it, k->elems, 0);
        while (*err == NULL && hashtableNext(&it, &next)) {
            mmoEntry *t = next, *en = MMO_LINK(t)->next;
            size_t last = 0;
            for (int first = 1; *err == NULL; first = 0) {
                size_t pos = 0;
                if (en->kind == MMO_STRING || en->elem == NULL || sdscmp(en->elem, t->elem) || MMO_LINK(MMO_LINK(en)->next)->prev != en)
                    *err = zstrdup("an element list has a wrong entry");
                else if (!mmoFindPos(k, en, &pos))
                    *err = zstrdup("an element list has an entry that is not in the log");
                else if (!first && pos <= last)
                    *err = zstrdup("an element list is not in the order of the log");
                last = pos;
                linked++;
                if (en == t) break;
                en = MMO_LINK(en)->next;
            }
        }
        hashtableCleanupIterator(&it);
    }
    if (*err == NULL && linked != elem_entries) *err = zstrdup("the element lists do not have all entries of the elements");
    return *err == NULL;
}

static void mmoCheckTbAdd(dict *refs, sds tb) {
    if (tb == NULL) return;
    dictEntry *de = dictFind(refs, tb);
    if (de == NULL) {
        dictAdd(refs, sdsdup(tb), NULL);
        de = dictFind(refs, tb);
    }
    dictIncrUnsignedIntegerVal(de, 1);
}

/* Check that the count of each shared tie-break is the count of the entries that use it, in the logs and in the
 * entries that wait for a later free. Only without a merge and outside a run of the logs (other entries are then not in
 * other tables). The logs that the lazy free thread frees must be done (mmoLazyLogsCollect()). */
static void mmoCheckTbs(char **err) {
    mmoLazyLogsCollect();
    if (mmo.lazy_logs && listLength(mmo.lazy_logs)) {
        *err = zstrdup("the lazy free thread frees logs: their tie-breaks are not released yet");
        return;
    }
    if (mmo.merge || mmo.merge_marks || mmo.wrap || mmo.undo_held || mmo.applying) return;
    dict *refs = dictCreate(&mmoTbDictType);
    if (mmo.keys) {
        dictIterator *di = dictGetIterator(mmo.keys);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            mmoKey *k = dictGetVal(de);
            for (size_t i = 0; i < k->npend; i++) mmoCheckTbAdd(refs, k->pend[i]->tb);
            for (size_t i = 0; i < k->n; i++) mmoCheckTbAdd(refs, mmoAt(k, i)->tb);
        }
        dictReleaseIterator(di);
    }
    for (size_t i = 0; i < mmo.free_n; i++) mmoCheckTbAdd(refs, mmo.free_q[i]->tb);
    unsigned long have = mmo.tbs ? dictSize(mmo.tbs) : 0;
    if (have != dictSize(refs)) {
        *err = zstrdup("the table of the tie-breaks does not have the tie-breaks of the entries");
    } else if (have) {
        dictIterator *di = dictGetIterator(mmo.tbs);
        dictEntry *de;
        while (*err == NULL && (de = dictNext(di)) != NULL) {
            dictEntry *r = dictFind(refs, dictGetKey(de));
            if (r == NULL || dictGetUnsignedIntegerVal(r) != dictGetUnsignedIntegerVal(de))
                *err = zstrdup("the count of a tie-break is not the count of the entries that use it");
        }
        dictReleaseIterator(di);
    }
    dictRelease(refs);
}

/* DEBUG MM-OPS-CHECK: check the element lists of all logs (mmoCheckKey()) and the counts of the shared tie-breaks
 * (mmoCheckTbs()). */
int mmOpsCheck(char **err) {
    *err = NULL;
    if (mmo.keys) {
        dictIterator *di = dictGetIterator(mmo.keys);
        dictEntry *de;
        while (*err == NULL && (de = dictNext(di)) != NULL) mmoCheckKey(dictGetVal(de), err);
        dictReleaseIterator(di);
    }
    if (*err == NULL) mmoCheckTbs(err);
    return *err == NULL;
}

char *mmOpsInfo(char *info) {
    return sdscatprintf(info,
                        "mm_ops_keys:%lu\r\n"
                        "mm_ops_entries:%llu\r\n"
                        "mm_ops_rewinds:%llu\r\n"
                        "mm_ops_key_rewinds:%llu\r\n"
                        "mm_ops_undone:%llu\r\n"
                        "mm_ops_lost:%llu\r\n"
                        "mm_ops_in_doubt:%llu\r\n"
                        "mm_ops_gc_removed:%llu\r\n"
                        "mm_ops_commuted:%llu\r\n"
                        "mm_ops_scanned:%llu\r\n"
                        "mm_ops_folds:%llu\r\n"
                        "mm_ops_folded:%llu\r\n"
                        "mm_ops_gc_floor:%llu\r\n"
                        "mm_ops_summed:%llu\r\n"
                        "mm_ops_batches:%llu\r\n"
                        "mm_ops_batched:%llu\r\n"
                        "mm_ops_key_folds:%llu\r\n"
                        "mm_ops_folds_below_floor:%llu\r\n"
                        "mm_ops_late_applied:%llu\r\n"
                        "mm_ops_late_lost:%llu\r\n"
                        "mm_ops_late_unknown:%llu\r\n"
                        "mm_ops_gc_marks:%lu\r\n"
                        "mm_ops_kept_keys:%lu\r\n"
                        "mm_ops_kept_bytes:%zu\r\n"
                        "mm_ops_kept_dropped:%llu\r\n"
                        "mm_ops_off_keys:%lu\r\n"
                        "mm_ops_pending_keys:%lu\r\n"
                        "mm_ops_held_keys:%lu\r\n"
                        "mm_ops_holds:%llu\r\n"
                        "mm_ops_key_folds_direct:%llu\r\n"
                        "mm_ops_peer_folds_direct:%llu\r\n"
                        "mm_ops_emits_skipped:%llu\r\n"
                        "mm_ops_lazy_free_entries:%llu\r\n"
                        "mm_ops_lazy_frees:%llu\r\n"
                        "mm_ops_tie_breaks:%lu\r\n"
                        "mm_ops_rewinds_direct:%llu\r\n"
                        "mm_ops_rewind_records:%llu\r\n"
                        "mm_ops_rewind_replays:%llu\r\n"
                        "mm_ops_rewind_replay_errors:%llu\r\n"
                        "mm_ops_batch_rewinds_direct:%llu\r\n"
                        "mm_ops_drain_waits:%llu\r\n"
                        "mm_ops_module_waits:%llu\r\n"
                        "mm_ops_keyspace_modules:%lu\r\n"
                        "mm_ops_module_reads:%llu\r\n"
                        "mm_ops_noanykey_breaks:%llu\r\n"
                        "mm_ops_old_checks:%llu\r\n"
                        "mm_ops_slot_dropped_frames:%llu\r\n",
                        mmOpsKeyCount(), mmo.entries, mmo.rewinds, mmo.key_rewinds, mmo.undone, mmo.lost, mmo.in_doubt, mmo.gc_removed, mmo.commuted, mmo.scanned, mmo.folds,
                        mmo.folded, (unsigned long long)mmo.gc_floor, mmo.summed, mmo.batches, mmo.batched, mmo.key_folds,
                        mmo.folds_below_floor, mmo.late_applied, mmo.late_lost, mmo.late_unknown, mmOpsGcMarkCount(), mmo.kept_keys, mmo.kept_bytes + mmo.held_bytes, mmo.kept_dropped, mmOpsOffCount(), mmo.pending ? listLength(mmo.pending) : 0UL, mmo.held_keys,
                        mmo.holds, mmo.key_folds_direct, mmo.peer_folds_direct, mmo.emits_skipped,
                        (unsigned long long)mmo.free_n, mmo.lazy_frees, mmo.tbs ? dictSize(mmo.tbs) : 0UL, mmo.rewinds_direct, mmo.rewind_records, mmo.rewind_replays,
                        mmo.rewind_replay_errors, mmo.batch_rewinds_direct, mmo.drain_waits, mmo.module_waits,
                        mmo.keyspace_modules, mmo.module_reads, mmo.noanykey_breaks, mmo.old_checks, mmo.slot_dropped_frames);
}
