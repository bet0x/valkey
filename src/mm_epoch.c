/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* The epoch digest of a multi-master node: the MM digest of the data at a cut that all nodes agree on, so two nodes
 * can compare their data also while all nodes write.
 *
 * Epoch j has the boundary T = j seconds of the MVCC clock. Its cut is all frames with a clock lower than T. A node
 * closes the epoch when it has all these frames (its cover of each member of the mesh is at T or higher). The epoch
 * digest is the XOR of the term of each key in the state of the cut, without:
 * - a key that got a write with a clock in the last second before T (its key clock is in that second, or a write of
 *   that second did not change its key clock): a frame of that second can come late, after a newer write of the key
 * - a deleted key: each node removes tombstones at its own time
 * - a key with a TTL whose expire clock (mmExpireClock()) is lower than T: the expire is a delete with that clock on
 *   all nodes, but each node does it at its own time
 * The term of a key is the XOR of its key clock hash, its list term, its content term (the parts of the MM digest) and,
 * for a key with a TTL, a hash of its absolute TTL.
 * A key clock with the mark of a tombstone that a partial write passed (a counter made again after a flush) has no
 * hash in the MM digest, and each node removes it at its own time: the key is in the window of a key without a key
 * clock (the old part).
 *
 * The node keeps for each database the sum of the terms of its keys (the total), and for each second of the clock after
 * the line of the oldest tracked epoch the sum of the keys with a key clock in that second (a window). The sum of the
 * old keys of an epoch is the total without the windows from one second before its boundary. A key with a TTL is also
 * in the sum of its expire bucket: the second of its expire clock, but not before the second after its key clock (the
 * expire index). An epoch removes the buckets before its boundary: a key with an old key clock and an expire clock
 * lower than T is in the old part and in such a bucket, and a key with a newer key clock is only in its window.
 * A write at or after the boundary to a key with an old key clock changes the key after the cut: the epoch keeps the
 * part of the key in its cut from before the write (frozen). A write of the last second before the boundary that comes
 * after that write excludes the key, as on a node that got the writes in order. An older write that comes after it
 * makes the epoch not valid. The expire of a key changes it at its expire clock, not at the time of this node.
 *
 * A flush (FLUSHDB, FLUSHALL) is an event of the cut with its clock F: it removes the totals and the windows of its
 * databases in one step. An epoch with its boundary after F has the flush in its cut. An epoch with its boundary at or
 * before F keeps the sum of the old keys of the flushed databases from before the flush (flushed): the state of its
 * cut. A write older than the boundary that comes after such a flush makes the epoch not valid.
 *
 * Each change of the term of a key comes here with the key. The changes of one execution unit are kept for each key
 * (pending) up to mmEpochSettle(): then the content of each key is final, and a key that moved to another window moves
 * with its full term (a walk of the key, as for the content digest). The changes of a key go to the sums one time, at the
 * settle (or before the sums are read), and the pending entry keeps what the hooks told about the key (it exists, its
 * TTL, its key clock for the window), so the settle does not look up the key again.
 *
 * The sums are kept for each part: a database, and in cluster mode a database and a slot. In cluster mode the result
 * of an epoch has the digest of each slot of this node that has all frames of the cut from the owners of the slot in
 * the peer clusters (replicationMMEpochSlots()). The epoch check of a link compares the XOR of the digests of its common
 * slots (mmEpochSlotsResult()), without a slot whose owner changed in the view of this node (its own slots and the maps
 * of the peer clusters) since one second before the boundary: the data of the cut of such a slot can be on another
 * node, or frames of a new owner can be missing here. */

#include "server.h"
#include "cluster.h"
#include "mm_epoch.h"

#define MME_TRACK 4
#define MME_RESULTS 16
#define MME_PENDING_MAX 100000
#define MME_KEYS_MAX 1000000
#define MME_OPEN_MAX 30
#define MME_KEYS_PRESIZE 1024

/* A composed key with its hash: the key of the entries of the pending table and of the tables of the keys of an epoch.
 * The hash of a key is computed one time for all these tables. key is an sds in the same allocation as the entry. */
typedef struct mmeName {
    uint64_t hash;
    sds key;
} mmeName;

/* The pending changes of one key in an execution unit, with its composed key, in the order of the first change
 * (mme.pending; a table finds them when there are many: mme.pending_idx). An entry is active when
 * a change of the term of the key came (the changes that mmEpochSettle() ends). An entry that the add of a key made
 * without a change of its term (a new key: no key clock yet) is not active: it only keeps what the hooks told about the
 * key, and it becomes active at the next change, as a new entry would.
 * clock, when: the key clock of the key for its window and its TTL at the first change.
 * delta: the sum of the changes; unapplied: the part of delta that is not in the sums yet (mmeApply()).
 * now_clock, now_when, exists: the key clock for the window, the TTL, and if the key exists, now, as the hooks told them
 * (MME_CLOCK_LOOKUP, MME_WHEN_LOOKUP, -1: not known, a lookup gives them). gone: the key left the unit
 * (mmeSettleDbs()). idx: the place of the entry in mme.pending. */
typedef struct mmePending {
    mmeName name;
    uint64_t clock;
    long long when;
    uint64_t delta;
    uint64_t unapplied;
    uint64_t cause;
    uint64_t now_clock;
    long long now_when;
    signed char exists;
    unsigned char active;
    unsigned char stamped;
    unsigned char added;
    unsigned char gone;
    unsigned long idx;
    char buf[];
} mmePending;

/* A block of memory for the pending entries of one execution unit (they go all at once at its end, mmePendingClear())
 * or for the keys of one epoch (they go with the epoch, mmeEpochFree()), so the entries need no allocation each. */
typedef struct mmeChunk {
    struct mmeChunk *next;
    size_t used;
    size_t size;
    char data[];
} mmeChunk;

/* A key of an epoch (frozen with its term before, or excluded), with its composed key after it, in the memory blocks of
 * the epoch. old: the key is in the list of the keys with an old key clock (mmeEpochKeyOld()). */
typedef struct mmeKey {
    mmeName name;
    uint64_t before;
    unsigned char excluded;
    unsigned char old;
    char buf[];
} mmeKey;

typedef struct mmeEpoch {
    long long j;
    int valid;
    int flush_cut;
    int has_pend;
    uint64_t *flushed;
    uint64_t *pend;
    uint64_t *before;
    hashtable *keys;
    mmeChunk *chunks;
    list *old;
} mmeEpoch;

typedef struct mmeResult {
    long long j;
    uint64_t lsdb;
    uint64_t digest;
    unsigned char *slots;
    uint64_t *sd;
} mmeResult;

static struct {
    int ready;
    int dirty;
    int rebuilding;
    int paused;
    int slicing;
    int restart;
    int timer;
    int scan_db;
    int scan_didx;
    size_t scan_cursor;
    int scan_held;
    kvstore *scan_kvs;
    int flush_wait;
    int flush_db;
    int flushing;
    list *survivors;
    uint64_t *tot;
    uint64_t *chk_tot;
    int nparts;
    rax *win;
    rax *chk;
    rax *ex;
    rax *chk_ex;
    uint64_t *view;
    uint64_t *since;
    long long line;
    mmePending **pending;
    unsigned long npending;
    unsigned long cap_pending;
    hashtable *pending_idx;
    mmeChunk *chunks;
    mmePending *last;
    unsigned long active;
    mmeName q;
    int q_hashed;
    rax *idx_r;
    int idx_part;
    long long idx_v;
    uint64_t *idx_sum;
    unsigned long long probes;
    uint64_t unit_ts;
    mmeEpoch ep[MME_TRACK];
    size_t chunk_mem;
    int nep;
    long long next_j;
    mmeResult res[MME_RESULTS];
    int nres;
    long long last_closed;
    sds mk;
    sds name;
    unsigned long long closed;
    unsigned long long invalid;
    unsigned long long skipped;
    unsigned long long rebuilds;
    unsigned long long walks;
    unsigned long long flushes;
    unsigned long long slices;
    unsigned long long restarts;
    unsigned long long close_keys;
    unsigned long long cron_settled;
    int sliced;
    unsigned long keys_hint;
} mme;

static void mmeDigestInto(mmeEpoch *e, int dbnum, const unsigned char *slots, uint64_t *out);
static int mmeScanPassed(sds mk);
static void mmeSliceStop(void);
static void mmeSliceStart(void);

static int mmeActive(void) {
    return server.active_replica && server.multi_master && server.mm_content_tracking;
}

/* Return 1 if the changes of the terms go to the total and the windows: while the terms are valid, and during the walk
 * of the keyspace that computes them again (mmeRoute() then takes only the keys that the walk passed). A load or a merge
 * changes the data out of the order of the frames: the terms are computed again after it. */
static int mmeRouting(void) {
    if (mme.rebuilding || mme.paused || !mmeActive()) return 0;
    if (!mme.slicing && (!mme.ready || mme.dirty)) return 0;
    if (server.loading || server.async_loading || server.mm_merging > 0) {
        mmEpochInvalidate();
        return 0;
    }
    return 1;
}

static long long mmeWin(uint64_t clock) {
    return (long long)(clock / MM_EPOCH_US);
}

static uint64_t mmeNow(void) {
    uint64_t now = (uint64_t)ustime();
    return now > server.mvcc_clock ? now : server.mvcc_clock;
}

static uint64_t mmeBoundary(const mmeEpoch *e) {
    return (uint64_t)e->j * MM_EPOCH_US;
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* The number of slots of a database in the sums: CLUSTER_SLOTS with the protocol of peer clusters (cluster mode, or a
 * standalone node with multi-master-peers), where the epoch digest is compared for the common slots of each link, else 1.
 * mmEpochCron() resets the sums when the protocol changes. */
static int mmeSlots(void) {
    return mme.sliced ? CLUSTER_SLOTS : 1;
}

/* The part of the sums of the key name in the database db: the database, and with the protocol of peer clusters also the
 * slot of the key. */
static int mmePart(int db, const char *name, size_t len) {
    if (!mme.sliced) return db;
    return db * CLUSTER_SLOTS + (int)keyHashSlot(name, (int)len);
}

/* The part of the composed key mk, or -1. */
static int mmePartOf(const char *mk, size_t len) {
    if (len < sizeof(uint64_t)) return -1;
    uint64_t dbid_be;
    memcpy(&dbid_be, mk, sizeof(dbid_be));
    uint64_t id = ntohu64(dbid_be);
    if (id >= (uint64_t)server.dbnum) return -1;
    return mmePart((int)id, mk + sizeof(uint64_t), len - sizeof(uint64_t));
}

static int mmePartDb(int part) {
    return part / mmeSlots();
}

static int mmePartSlot(int part) {
    return part % mmeSlots();
}

/* Return 1 if part is in the database dbnum (-1: all) and in the bitmap slots (NULL: all slots). */
static int mmePartIn(int part, int dbnum, const unsigned char *slots) {
    if (part < 0 || (dbnum != -1 && mmePartDb(part) != dbnum)) return 0;
    if (slots == NULL || !mme.sliced) return 1;
    int s = mmePartSlot(part);
    return (slots[s / 8] & (1 << (s % 8))) != 0;
}

/* Return 1 if the composed key mk is in the database dbnum (-1: all) and in the bitmap slots (NULL: all slots). */
static int mmeKeyIn(sds mk, int dbnum, const unsigned char *slots) {
    return mmePartIn(mmePartOf(mk, sdslen(mk)), dbnum, slots);
}

/* The totals of the parts (and of the check), allocated at the first use. */
static void mmeEnsureTotals(void) {
    int nparts = server.dbnum * mmeSlots();
    if (mme.tot && mme.nparts == nparts) return;
    zfree(mme.tot);
    zfree(mme.chk_tot);
    mme.nparts = nparts;
    mme.tot = zcalloc(sizeof(uint64_t) * mme.nparts);
    mme.chk_tot = zcalloc(sizeof(uint64_t) * mme.nparts);
}

#define MME_NO_TTL LLONG_MIN
#define MME_WHEN_LOOKUP (LLONG_MIN + 1)
#define MME_CLOCK_LOOKUP MM_EPOCH_CLOCK_LOOKUP
#define MME_IDX_KEY 12

/* The expire bucket of a key with the key clock clock and the absolute TTL when (ms, -1: none): the second of its expire
 * clock, but not before the second after its key clock. MME_NO_TTL for a key without a TTL. */
static long long mmeBucket(uint64_t clock, long long when) {
    if (when < 0) return MME_NO_TTL;
    long long ew = mmeWin(mmExpireClock(when)), cw = mmeWin(clock) + 1;
    return ew > cw ? ew : cw;
}

/* An index of sums by part and second (the windows, the expire buckets): a rax with the part and the second as the key,
 * in this order. */
static void mmeIdxKey(unsigned char k[MME_IDX_KEY], int part, long long v) {
    uint32_t p = htonl((uint32_t)part);
    uint64_t x = htonu64((uint64_t)v ^ (1ULL << 63));
    memcpy(k, &p, sizeof(p));
    memcpy(k + sizeof(p), &x, sizeof(x));
}

static int mmeIdxPartOf(const unsigned char *k) {
    uint32_t p;
    memcpy(&p, k, sizeof(p));
    return (int)ntohl(p);
}

static long long mmeIdxValOf(const unsigned char *k) {
    uint64_t x;
    memcpy(&x, k + sizeof(uint32_t), sizeof(x));
    return (long long)(ntohu64(x) ^ (1ULL << 63));
}

/* Forget the sum of the last toggle (mmeIdxToggle()): an index lost sums. */
static void mmeIdxForget(void) {
    mme.idx_r = NULL;
    mme.idx_sum = NULL;
}

/* Change the sum of the second v of the part in the index r by h. The sum of the last toggle is kept (the writes of one
 * second go to the same window): the next toggle of the same sum needs no lookup. */
static void mmeIdxToggle(rax **r, int part, long long v, uint64_t h) {
    if (h == 0 || part < 0 || v == MME_NO_TTL) return;
    if (*r == NULL) *r = raxNew();
    unsigned char k[MME_IDX_KEY];
    uint64_t *x = NULL;
    if (mme.idx_sum && mme.idx_r == *r && mme.idx_part == part && mme.idx_v == v) {
        x = mme.idx_sum;
    } else {
        mmeIdxKey(k, part, v);
        void *old = NULL;
        if (raxFind(*r, k, sizeof(k), &old)) x = old;
    }
    if (x) {
        *x ^= h;
        if (*x == 0) {
            mmeIdxKey(k, part, v);
            raxRemove(*r, k, sizeof(k), NULL);
            zfree(x);
            mmeIdxForget();
            return;
        }
    } else {
        x = zmalloc(sizeof(*x));
        *x = h;
        raxInsert(*r, k, sizeof(k), x, NULL);
    }
    mme.idx_r = *r;
    mme.idx_part = part;
    mme.idx_v = v;
    mme.idx_sum = x;
}

/* Add the sums of the index r with a second in [lo, hi] of the parts in the database dbnum (-1: all) and in the bitmap
 * slots (NULL: all) to out, one value for each slot (out[0] outside cluster mode). */
static void mmeIdxSum(rax *r, int dbnum, const unsigned char *slots, long long lo, long long hi, uint64_t *out) {
    if (r == NULL || lo > hi) return;
    unsigned char k[MME_IDX_KEY];
    mmeIdxKey(k, dbnum == -1 ? 0 : dbnum * mmeSlots(), lo);
    raxIterator it;
    raxStart(&it, r);
    raxSeek(&it, ">=", k, sizeof(k));
    while (raxNext(&it)) {
        if (it.key_len != MME_IDX_KEY) break;
        int part = mmeIdxPartOf(it.key);
        long long v = mmeIdxValOf(it.key);
        if (dbnum != -1 && mmePartDb(part) > dbnum) break;
        if (v < lo) {
            mmeIdxKey(k, part, lo);
            raxSeek(&it, ">=", k, sizeof(k));
        } else if (v > hi || !mmePartIn(part, dbnum, slots)) {
            mmeIdxKey(k, part + 1, lo);
            raxSeek(&it, ">=", k, sizeof(k));
        } else {
            out[mmePartSlot(part)] ^= *(uint64_t *)it.data;
        }
    }
    raxStop(&it);
}

/* Remove the sums of the index r with a second lower than below of the parts in the database dbnum (-1: all) and in the
 * bitmap slots (NULL: all). */
static void mmeIdxDrop(rax **r, int dbnum, const unsigned char *slots, long long below) {
    if (*r == NULL) return;
    mmeIdxForget();
    if (dbnum == -1 && slots == NULL && below == LLONG_MAX) {
        raxFreeWithCallback(*r, zfree);
        *r = NULL;
        return;
    }
    size_t n = 0, cap = 0;
    unsigned char *keys = NULL;
    raxIterator it;
    raxStart(&it, *r);
    raxSeek(&it, "^", NULL, 0);
    while (raxNext(&it)) {
        if (it.key_len != MME_IDX_KEY || mmeIdxValOf(it.key) >= below || !mmePartIn(mmeIdxPartOf(it.key), dbnum, slots))
            continue;
        if (n == cap) {
            cap = cap ? cap * 2 : 64;
            keys = zrealloc(keys, cap * MME_IDX_KEY);
        }
        memcpy(keys + n * MME_IDX_KEY, it.key, MME_IDX_KEY);
        n++;
    }
    raxStop(&it);
    for (size_t i = 0; i < n; i++) {
        void *old = NULL;
        if (raxRemove(*r, keys + i * MME_IDX_KEY, MME_IDX_KEY, &old)) zfree(old);
    }
    zfree(keys);
}

/* Return 1 if the indexes a and b have the same keys with the same sums. */
static int mmeIdxEqual(rax *a, rax *b) {
    if ((a ? raxSize(a) : 0) != (b ? raxSize(b) : 0)) return 0;
    if (a == NULL) return 1;
    int equal = 1;
    raxIterator it;
    raxStart(&it, a);
    raxSeek(&it, "^", NULL, 0);
    while (equal && raxNext(&it)) {
        void *v = NULL;
        if (!raxFind(b, it.key, it.key_len, &v) || *(uint64_t *)v != *(uint64_t *)it.data) equal = 0;
    }
    raxStop(&it);
    return equal;
}

static void mmeWindowToggle(int part, long long w, uint64_t h) {
    if (w < mme.line) return;
    mmeIdxToggle(&mme.win, part, w, h);
}

/* The windows below the line have no key of a tracked epoch: their keys are only in the total. */
static void mmeSetLine(long long line) {
    if (line <= mme.line) return;
    mme.line = line;
    mmeIdxDrop(&mme.win, -1, NULL, line);
}

/* Change the term of a key of the part with the key clock clock and the absolute TTL when by h: the total of the part,
 * the window and the expire bucket. */
static void mmeToggle(int part, uint64_t clock, long long when, uint64_t h) {
    if (h == 0 || part < 0) return;
    mmeEnsureTotals();
    mme.tot[part] ^= h;
    mmeWindowToggle(part, mmeWin(clock), h);
    mmeIdxToggle(&mme.ex, part, mmeBucket(clock, when), h);
}

/* Remove the totals, the windows and the expire buckets of the database dbnum (-1: all) in the bitmap slots (NULL:
 * all). */
static void mmeDropParts(int dbnum, const unsigned char *slots) {
    mmeEnsureTotals();
    for (int p = 0; p < mme.nparts; p++)
        if (mmePartIn(p, dbnum, slots)) mme.tot[p] = 0;
    mmeIdxDrop(&mme.win, dbnum, slots, LLONG_MAX);
    mmeIdxDrop(&mme.ex, dbnum, slots, LLONG_MAX);
}

/* An array with one value for each slot (one outside cluster mode), all 0. */
static uint64_t *mmeSlotArray(void) {
    return zcalloc(sizeof(uint64_t) * mmeSlots());
}

static sds mmeCompose(int dbid, const char *name, size_t len) {
    uint64_t dbid_be = htonu64((uint64_t)(uint32_t)dbid);
    if (mme.mk == NULL) mme.mk = sdsempty();
    sdsclear(mme.mk);
    mme.mk = sdscatlen(mme.mk, &dbid_be, sizeof(dbid_be));
    mme.mk = sdscatlen(mme.mk, name, len);
    return mme.mk;
}

static sds mmeComposed(const char *mvcc_key, size_t len) {
    if (mme.mk == NULL) mme.mk = sdsempty();
    sdsclear(mme.mk);
    mme.mk = sdscatlen(mme.mk, mvcc_key, len);
    return mme.mk;
}

/* The composed key of the name in the database dbid as the key of a lookup in the tables of the epoch digest (its hash
 * is computed at the first probe, mmeHashed()). */
static mmeName *mmeQuery(int dbid, const char *name, size_t len) {
    mme.q.key = mmeCompose(dbid, name, len);
    mme.q_hashed = 0;
    return &mme.q;
}

/* mmeQuery() for a composed key. */
static mmeName *mmeQueryComposed(const char *mvcc_key, size_t len) {
    mme.q.key = mmeComposed(mvcc_key, len);
    mme.q_hashed = 0;
    return &mme.q;
}

/* The key n with its hash. */
static mmeName *mmeHashed(mmeName *n) {
    if (n == &mme.q && !mme.q_hashed) {
        mme.q.hash = dictGenHashFunction(mme.q.key, sdslen(mme.q.key));
        mme.q_hashed = 1;
    }
    return n;
}

static const void *mmeNameOf(const void *entry) {
    return entry;
}

static uint64_t mmeNameHash(const void *key) {
    return ((const mmeName *)key)->hash;
}

static int mmeNameCompare(const void *a, const void *b) {
    const mmeName *x = a, *y = b;
    size_t len = sdslen(x->key);
    return x->hash == y->hash && len == sdslen(y->key) && memcmp(x->key, y->key, len) == 0;
}

/* The tables of the keys of the epochs: entries that start with their mmeName, in the memory blocks of their epoch (no
 * entry destructor: the blocks go with the epoch, mmeEpochFree()). */
static hashtableType mmeNameTableType = {
    .entryGetKey = mmeNameOf,
    .hashFunction = mmeNameHash,
    .keyCompare = mmeNameCompare,
};

#define MME_CHUNK_SIZE 16384

/* Memory of size bytes from the memory blocks of the list *chunks (the pending entries of the execution unit, or the
 * keys of an epoch): the entries of a list go all at once, so they need no allocation each. */
static void *mmeChunkAlloc(mmeChunk **chunks, size_t size) {
    size = (size + 7) & ~(size_t)7;
    mmeChunk *c = *chunks;
    if (c == NULL || c->used + size > c->size) {
        size_t cs = size > MME_CHUNK_SIZE ? size : MME_CHUNK_SIZE;
        c = zmalloc(sizeof(*c) + cs);
        c->used = 0;
        c->size = cs;
        c->next = *chunks;
        *chunks = c;
        mme.chunk_mem += sizeof(*c) + cs;
    }
    void *p = c->data + c->used;
    c->used += size;
    return p;
}

/* Free the memory blocks of the list *chunks. */
static void mmeChunksFree(mmeChunk **chunks) {
    while (*chunks) {
        mmeChunk *c = *chunks;
        *chunks = c->next;
        mme.chunk_mem -= sizeof(*c) + c->size;
        zfree(c);
    }
}

/* The memory of the keys of the open epochs. While a peer is down no epoch closes, so each written key is here up to
 * MME_OPEN_MAX seconds. It does not count for maxmemory (freeMemoryGetNotCountedMemory()): an eviction cannot free it,
 * and adds the evicted keys to it. MME_KEYS_MAX is its limit. */
size_t mmEpochMemory(void) {
    size_t mem = mme.chunk_mem;
    for (int i = 0; i < mme.nep; i++)
        if (mme.ep[i].keys) mem += hashtableMemUsage(mme.ep[i].keys);
    return mem;
}

/* A new entry of size size that starts with an mmeName, with a copy of the key n (hashed) after it, from the memory
 * blocks of the list *chunks. */
static void *mmeEntryNew(mmeChunk **chunks, size_t size, const mmeName *n) {
    size_t len = sdslen(n->key);
    char type = sdsReqType(len);
    size_t keysize = sdsReqSize(len, type);
    char *entry = mmeChunkAlloc(chunks, size + keysize);
    mmeName *name = (mmeName *)entry;
    name->hash = n->hash;
    name->key = sdswrite(entry + size, keysize, type, n->key, len);
    return entry;
}

/* The key clock of mk that places the key in a window: 0 without a key clock, and 0 for a key clock with the mark of a
 * tombstone that a partial write passed (each node keeps that tombstone for its own time, so it is not in the cut). */
static uint64_t mmeClockOf(sds mk) {
    if (server.mvcc_key_clock == NULL) return 0;
    return replicationMMKeyClockWindowClock(mk);
}

/* The value of the key of mk, or NULL. The name of the key is then in mme.name. */
static robj *mmeLookup(sds mk, int *dbid) {
    if (sdslen(mk) < sizeof(uint64_t)) return NULL;
    uint64_t dbid_be;
    memcpy(&dbid_be, mk, sizeof(dbid_be));
    uint64_t id = ntohu64(dbid_be);
    if (id >= (uint64_t)server.dbnum || server.db[id] == NULL) return NULL;
    if (mme.name == NULL) mme.name = sdsempty();
    sdsclear(mme.name);
    mme.name = sdscatlen(mme.name, mk + sizeof(uint64_t), sdslen(mk) - sizeof(uint64_t));
    if (dbid) *dbid = (int)id;
    return dbFind(server.db[id], mme.name);
}

/* Return 1 if the key of mk exists and has no TTL: a rebuild walks the keys with a TTL apart (mmeRebuildTtl()). */
static int mmeClockCounts(sds mk) {
    robj *o = mmeLookup(mk, NULL);
    return o != NULL && objectGetExpire(o) == -1;
}

/* Return 1 if the key of mk exists: only an existing key has a term. */
static int mmeExists(sds mk) {
    return mmeLookup(mk, NULL) != NULL;
}

/* The absolute TTL of the key of mk, -1 if it has none or does not exist. */
static long long mmeExpireOf(sds mk) {
    robj *o = mmeLookup(mk, NULL);
    return o ? objectGetExpire(o) : -1;
}

/* The term of a key now: the hash of its key clock, its list term, its content term and the hash of its TTL, 0 if it
 * does not exist. Not counted in mm_epoch_walks. */
static uint64_t mmeKeyTermWalk(sds mk) {
    int dbid = 0;
    robj *o = mmeLookup(mk, &dbid);
    if (o == NULL) return 0;
    long long when = objectGetExpire(o);
    return replicationMMKeyClockTerm(mk) ^ mmListKeyTerm(mk) ^ mmContentKeyTerm(dbid, mme.name, o) ^ replicationMMTtlTerm(mk, when);
}

/* The term of a key now (mmeKeyTermWalk()), counted in mm_epoch_walks. */
static uint64_t mmeKeyTerm(sds mk) {
    mme.walks++;
    return mmeKeyTermWalk(mk);
}

/* The part of the key mk in the cut of the epoch j now: its term if its key clock is older than the last second before
 * the boundary and it has no TTL or its expire bucket is at or after the boundary. */
static uint64_t mmeContrib(sds mk, long long j) {
    uint64_t clock = mmeClockOf(mk);
    if (mmeWin(clock) >= j - 1) return 0;
    long long when = mmeExpireOf(mk);
    if (when != -1 && mmeBucket(clock, when) <= j - 1) return 0;
    return mmeKeyTerm(mk);
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* Free the state of e. The size of its key table is kept for the size of the next tables (mmeKeysHint()). */
static void mmeEpochFree(mmeEpoch *e) {
    if (e->old) listRelease(e->old);
    e->old = NULL;
    if (e->keys) {
        mme.keys_hint = hashtableSize(e->keys);
        freeDictAsync(e->keys);
    }
    e->keys = NULL;
    mmeChunksFree(&e->chunks);
    zfree(e->before);
    e->before = NULL;
}

static void mmeEpochInvalid(mmeEpoch *e) {
    if (e->valid) mme.invalid++;
    e->valid = 0;
    mmeEpochFree(e);
}

static void mmeDropEpoch(int i) {
    mmeEpochFree(&mme.ep[i]);
    zfree(mme.ep[i].flushed);
    zfree(mme.ep[i].pend);
    memmove(&mme.ep[i], &mme.ep[i + 1], sizeof(mme.ep[0]) * (mme.nep - i - 1));
    mme.nep--;
}

static void mmeInvalidateEpochs(void) {
    for (int i = 0; i < mme.nep; i++) mmeEpochInvalid(&mme.ep[i]);
}

static void mmeUpdateLine(void) {
    long long line = mme.next_j - 1;
    for (int i = 0; i < mme.nep; i++)
        if (mme.ep[i].j - 1 < line) line = mme.ep[i].j - 1;
    mmeSetLine(line);
}

/* Track the epochs that start at or before clock: epoch j starts one second before its boundary. Each event calls this
 * before it changes data, so an epoch sees all writes of its last second. The first epoch is the next one that starts
 * after the first call: the events before were not seen. An epoch needs the windows from one second before its
 * boundary on, so it starts after the line. */
static void mmeObserve(uint64_t clock) {
    long long last = mmeWin(clock) + 1;
    if (mme.next_j == 0) mme.next_j = last + 1;
    if (last < mme.next_j) return;
    long long first = last - MME_TRACK + 1;
    if (first < mme.line + 1) first = mme.line + 1;
    if (mme.next_j < first) {
        mme.skipped += (unsigned long long)(first - mme.next_j);
        mme.next_j = first;
    }
    for (; mme.next_j <= last; mme.next_j++) {
        if (mme.nep == MME_TRACK) {
            mme.skipped++;
            continue;
        }
        mmeEpoch *e = &mme.ep[mme.nep++];
        *e = (mmeEpoch){0};
        e->j = mme.next_j;
        e->valid = mmeRouting() && !mme.slicing;
    }
    mmeUpdateLine();
}

/* The key n (hashed) of e, or NULL. */
static mmeKey *mmeEpochKey(mmeEpoch *e, mmeName *n) {
    if (e->keys == NULL || hashtableSize(e->keys) == 0) return NULL;
    mme.probes++;
    void *found = NULL;
    return hashtableFind(e->keys, mmeHashed(n), &found) ? found : NULL;
}

/* The frozen term before of a key of e that is not excluded goes in or out of the sum e->before. */
static void mmeEpochBeforeToggle(mmeEpoch *e, sds mk, uint64_t before) {
    int part = mmePartOf(mk, sdslen(mk));
    if (part < 0 || before == 0) return;
    if (e->before == NULL) e->before = mmeSlotArray();
    e->before[mmePartSlot(part)] ^= before;
}

/* The key k of e has a key clock older than the last second before the boundary now: it can have a part in the cut
 * (mmeContrib()). Only these keys (e->old) get the lookups at the close. A key clock that is in or after that second at
 * each change of the key (mmeSettleKey()) only gets higher, or the key goes, so the part of such a key stays 0. */
static void mmeEpochKeyOld(mmeEpoch *e, mmeKey *k) {
    if (k->old) return;
    k->old = 1;
    if (e->old == NULL) e->old = listCreate();
    listAddNodeTail(e->old, k);
}

/* The size for a new table of the keys of an epoch: the largest table of the tracked epochs, or of the last epoch that
 * ended (mmeEpochFree()). With a steady write rate each epoch gets about the same keys. */
static unsigned long mmeKeysHint(void) {
    unsigned long hint = mme.keys_hint;
    for (int i = 0; i < mme.nep; i++)
        if (mme.ep[i].keys && hashtableSize(mme.ep[i].keys) > hint) hint = hashtableSize(mme.ep[i].keys);
    return hint < MME_KEYS_MAX ? hint : MME_KEYS_MAX;
}

/* The key n (hashed) of e: the one that e has (created 0), else a new key, excluded or frozen with the term 0 (created
 * 1, one probe of the table; the caller sets its fields). NULL if e has no such key and is full: then e is not
 * valid. The table of e starts at the size of mmeKeysHint() if that is more than MME_KEYS_PRESIZE keys: a table that
 * grows from empty moves its keys to a new table at each doubling, and during the move each lookup probes two tables
 * (for each new key this was about one third of its epoch work). */
static mmeKey *mmeEpochKeyGet(mmeEpoch *e, mmeName *n, int *created) {
    *created = 0;
    if (e->keys == NULL) {
        e->keys = hashtableCreate(&mmeNameTableType);
        unsigned long hint = mmeKeysHint();
        if (hint > MME_KEYS_PRESIZE) hashtableTryExpand(e->keys, hint);
    }
    if (hashtableSize(e->keys) >= MME_KEYS_MAX) {
        mmeKey *k = mmeEpochKey(e, n);
        if (k == NULL) mmeEpochInvalid(e);
        return k;
    }
    mme.probes++;
    hashtablePosition pos;
    void *existing = NULL;
    if (!hashtableFindPositionForInsert(e->keys, mmeHashed(n), &pos, &existing)) return existing;
    mmeKey *k = mmeEntryNew(&e->chunks, sizeof(mmeKey), n);
    k->before = 0;
    k->excluded = 0;
    k->old = 0;
    hashtableInsertAtPosition(e->keys, k, &pos);
    *created = 1;
    return k;
}

/* A new key k of e (mmeEpochKeyGet()) with the key clock clock: frozen with its term before, or excluded. */
static void mmeEpochKeySet(mmeEpoch *e, mmeKey *k, uint64_t clock, int excluded, uint64_t before) {
    k->excluded = excluded;
    k->before = before;
    if (!excluded) mmeEpochBeforeToggle(e, k->name.key, before);
    if (mmeWin(clock) < e->j - 1) mmeEpochKeyOld(e, k);
}

/* After a change of the key n with a key clock older than the last second before the boundary of e: a key of e is old
 * (mmeEpochKeyOld()). */
static void mmeEpochKeyChangedOld(mmeEpoch *e, mmeName *n) {
    mmeKey *k = mmeEpochKey(e, n);
    if (k) mmeEpochKeyOld(e, k);
}

/* ---------------------------------------------------------------------------------------------------------------- */

#define MME_PENDING_SCAN 16

/* Remove all pending entries: the memory blocks go, except one for the next unit. */
static void mmePendingClear(void) {
    mme.last = NULL;
    mme.active = 0;
    mme.npending = 0;
    if (mme.pending_idx) {
        hashtableRelease(mme.pending_idx);
        mme.pending_idx = NULL;
    }
    if (mme.cap_pending > 1024) {
        zfree(mme.pending);
        mme.pending = NULL;
        mme.cap_pending = 0;
    }
    while (mme.chunks && (mme.chunks->next || mme.chunks->size > MME_CHUNK_SIZE)) {
        mmeChunk *c = mme.chunks;
        mme.chunks = c->next;
        zfree(c);
    }
    if (mme.chunks) mme.chunks->used = 0;
}

/* Return 1 if the entry pe is the one of the key n. */
static int mmePendingIs(const mmePending *pe, const mmeName *n) {
    size_t len = sdslen(n->key);
    return sdslen(pe->name.key) == len && memcmp(pe->name.key, n->key, len) == 0;
}

/* The pending table of the entries (no entry destructor: the entries are in the memory blocks of the unit). */
static hashtableType mmePendingIndexType = {
    .entryGetKey = mmeNameOf,
    .hashFunction = mmeNameHash,
    .keyCompare = mmeNameCompare,
};

/* The pending entry of the key n (active or not), or NULL. The entry that the last lookup found or made, and the entry
 * after it, need no probe (the hooks of one key come one after the other, and the stamp and the epoch step of a write
 * take its keys in the order of their first change); a few entries are compared by their hash, more are in a table. */
static mmePending *mmePendingFind(mmeName *n) {
    if (mme.npending == 0) return NULL;
    if (mme.last) {
        if (mmePendingIs(mme.last, n)) return mme.last;
        if (mme.last->idx + 1 < mme.npending) {
            mmePending *next = mme.pending[mme.last->idx + 1];
            if (!next->gone && mmePendingIs(next, n)) {
                mme.last = next;
                return next;
            }
        }
    }
    server.mm_key_state_lookups++;
    mme.probes++;
    mmePending *pe = NULL;
    uint64_t hash = mmeHashed(n)->hash;
    if (mme.pending_idx) {
        void *found = NULL;
        if (hashtableFind(mme.pending_idx, n, &found)) pe = found;
    } else {
        for (unsigned long i = 0; i < mme.npending && pe == NULL; i++) {
            mmePending *x = mme.pending[i];
            if (x->name.hash == hash && !x->gone && mmePendingIs(x, n)) pe = x;
        }
    }
    if (pe) mme.last = pe;
    return pe;
}

/* The active pending entry of the key n, or NULL: an entry that is not active is not a change. */
static mmePending *mmePendingActive(mmeName *n) {
    mmePending *pe = mmePendingFind(n);
    return pe && pe->active ? pe : NULL;
}

/* The pending entry of the key n: the one that exists, else a new entry that is not active and knows nothing of the
 * key. */
static mmePending *mmePendingGet(mmeName *n) {
    mmePending *pe = mmePendingFind(n);
    if (pe) return pe;
    pe = mmeChunkAlloc(&mme.chunks, sizeof(mmePending) + sdsReqSize(sdslen(n->key), sdsReqType(sdslen(n->key))));
    size_t len = sdslen(n->key);
    char type = sdsReqType(len);
    pe->name.hash = mmeHashed(n)->hash;
    pe->name.key = sdswrite((char *)pe + sizeof(mmePending), sdsReqSize(len, type), type, n->key, len);
    pe->clock = MME_CLOCK_LOOKUP;
    pe->when = MME_WHEN_LOOKUP;
    pe->delta = 0;
    pe->unapplied = 0;
    pe->cause = 0;
    pe->now_clock = MME_CLOCK_LOOKUP;
    pe->now_when = MME_WHEN_LOOKUP;
    pe->exists = -1;
    pe->active = 0;
    pe->stamped = 0;
    pe->added = 0;
    pe->gone = 0;
    if (mme.npending == mme.cap_pending) {
        mme.cap_pending = mme.cap_pending ? mme.cap_pending * 2 : 64;
        mme.pending = zrealloc(mme.pending, sizeof(*mme.pending) * mme.cap_pending);
    }
    pe->idx = mme.npending;
    mme.pending[mme.npending++] = pe;
    if (mme.pending_idx == NULL && mme.npending > MME_PENDING_SCAN) {
        mme.pending_idx = hashtableCreate(&mmePendingIndexType);
        for (unsigned long i = 0; i < mme.npending; i++)
            if (!mme.pending[i]->gone) hashtableAdd(mme.pending_idx, mme.pending[i]);
    } else if (mme.pending_idx) {
        hashtableAdd(mme.pending_idx, pe);
    }
    mme.last = pe;
    return pe;
}

/* The key clock of the key of pe for its window now: as the hooks told it, else a lookup (kept up to the next change
 * of the key clock, which the hook tells). */
static uint64_t mmePendingClockNow(mmePending *pe) {
    if (pe->now_clock == MME_CLOCK_LOOKUP) {
        pe->now_clock = mmeClockOf(pe->name.key);
    } else if (server.enable_debug_assert) {
        unsigned long long lookups = server.mm_key_state_lookups;
        serverAssert(pe->now_clock == mmeClockOf(pe->name.key));
        server.mm_key_state_lookups = lookups;
    }
    return pe->now_clock;
}

/* The TTL of the key of pe now (-1: none, or the key does not exist), as for mmePendingClockNow(). */
static long long mmePendingWhenNow(mmePending *pe) {
    if (pe->now_when == MME_WHEN_LOOKUP)
        pe->now_when = mmeExpireOf(pe->name.key);
    else if (server.enable_debug_assert)
        serverAssert(pe->now_when == mmeExpireOf(pe->name.key));
    return pe->now_when;
}

/* Return 1 if the key of pe exists now, as for mmePendingClockNow(). */
static int mmePendingExists(mmePending *pe) {
    if (pe->exists < 0)
        pe->exists = (signed char)mmeExists(pe->name.key);
    else if (server.enable_debug_assert)
        serverAssert(pe->exists == mmeExists(pe->name.key));
    return pe->exists;
}

/* pe becomes active for its first change at cause, with the fields of a new entry (mmeRoute()). */
static void mmePendingActivate(mmePending *pe, long long when, uint64_t clock, int added, uint64_t cause) {
    pe->active = 1;
    mme.active++;
    pe->clock = clock == MME_CLOCK_LOOKUP ? mmePendingClockNow(pe) : clock;
    pe->when = when == MME_WHEN_LOOKUP ? mmePendingWhenNow(pe) : when;
    pe->delta = 0;
    pe->unapplied = 0;
    pe->cause = cause;
    pe->stamped = 0;
    pe->added = added;
    server.mm_unit_work = 1;
}

/* The terms are computed again before the next epoch (replicationMMEpochRebuild()): after a load, a merge, a flush, or
 * more pending keys than MME_PENDING_MAX in one execution unit. The tracked epochs are not valid. */
void mmEpochInvalidate(void) {
    if (mme.slicing) mmeSliceStop();
    mme.dirty = 1;
    mme.flush_wait = 0;
    mmePendingClear();
    mmeInvalidateEpochs();
}

/* Change the term of the key n by h. The change goes to the window of the key clock and to the expire bucket that the
 * key had at its first change of this execution unit (when: its TTL then, MME_WHEN_LOOKUP: its TTL now), as all its
 * changes up to mmEpochSettle(). The changes go to the sums one time (mmeSettleKey(), mmeApplyPending()). The cause of
 * the change is the clock of the
 * write that names the key (mmEpochWriteTouched(): an applied frame, or a local write when it is propagated), not the
 * time of the change: a write in a transaction has the clock of the transaction, and the list term of a frame changes
 * at the end of the execution unit. A change of a key that no write of the execution unit names gets the highest clock
 * of its writes, and without a write the current clock. A change after the clock of a write of the key keeps that
 * clock: a node that applies frames late (two writes of a key in one unit) must not see them after the boundary.
 * added: the key had no term before this change (a new key), so its term at the end of the unit is the sum of its
 * changes (mmeSettleKey()). It counts only for the change that makes the entry active. clock: the key clock of the key
 * for its window (mmeClockOf()) if the caller has it, else MME_CLOCK_LOOKUP. Return the active entry of the key, or
 * NULL. */
static mmePending *mmeRoute(mmeName *n, uint64_t h, long long when, uint64_t clock, int added) {
    if (mme.slicing && !mmeScanPassed(n->key)) return NULL;
    uint64_t cause = mmeNow();
    mmeObserve(cause);
    mmePending *pe;
    if (h == 0 || mme.active >= MME_PENDING_MAX) {
        pe = mmePendingActive(n);
        if (pe == NULL) {
            if (h) mmEpochInvalidate();
            return NULL;
        }
    } else {
        pe = mmePendingGet(n);
        if (!pe->active) mmePendingActivate(pe, when, clock, added, cause);
    }
    if (!pe->stamped && cause > pe->cause) pe->cause = cause;
    pe->delta ^= h;
    pe->unapplied ^= h;
    return pe;
}

/* A content term of the key name in the database dbid changed by h (mm_content.c). added: the term of a key that the
 * change added to the keyspace. */
void mmEpochToggleKey(int dbid, const char *name, size_t len, uint64_t h, int added) {
    if (h == 0 || !mmeRouting()) return;
    mmeRoute(mmeQuery(dbid, name, len), h, MME_WHEN_LOOKUP, MME_CLOCK_LOOKUP, added);
}

/* Return 1 if the key n exists: as its pending entry knows it, else a lookup. */
static int mmeNameExists(mmeName *n) {
    mmePending *pe = mmePendingFind(n);
    return pe ? mmePendingExists(pe) : mmeExists(n->key);
}

/* A list term changed by h (mm_list.c). It counts only for a key that exists. */
void mmEpochToggleComposed(const char *mvcc_key, size_t len, uint64_t h) {
    if (h == 0 || !mmeRouting()) return;
    mmeName *n = mmeQueryComposed(mvcc_key, len);
    if (mmeNameExists(n)) mmeRoute(n, h, MME_WHEN_LOOKUP, MME_CLOCK_LOOKUP, 0);
}

/* Stop (on 1) or start again (on 0) the changes, while a digest is computed again with the same result
 * (mmListDigestRecompute() gives each list term again). */
void mmEpochPause(int on) {
    mme.paused += on ? 1 : -1;
}

/* All list states went in one step without a change of their terms (mmListClear()): the terms are computed again. */
void mmEpochListsCleared(void) {
    if (mme.slicing || mmeActive()) mmEpochInvalidate();
}

/* The key clock entry of a key changes from the hash old_h to new_h (0: no entry), and its key clock for the window
 * (mmeClockOf()) from old_window to new_window. Call it before the table changes, so the key keeps its old window up to
 * mmEpochSettle(). The key clock of a key that does not exist has no term. */
void mmEpochKeyClockChange(const char *mvcc_key, size_t len, uint64_t old_h, uint64_t new_h, uint64_t old_window, uint64_t new_window) {
    if (!mmeRouting()) return;
    mmeName *n = mmeQueryComposed(mvcc_key, len);
    mmePending *pe = mmePendingFind(n);
    if (pe ? mmePendingExists(pe) : mmeExists(n->key)) {
        if (server.enable_debug_assert) {
            unsigned long long lookups = server.mm_key_state_lookups;
            serverAssert(old_window == mmeClockOf(n->key));
            server.mm_key_state_lookups = lookups;
        }
        mmePending *routed = mmeRoute(n, old_h ^ new_h, MME_WHEN_LOOKUP, old_window, 0);
        if (routed) pe = routed;
    }
    if (pe) pe->now_clock = new_window;
}

/* A key was added (old NULL), replaced, or removed (val NULL) in db.c: its key clock, list and TTL terms count only
 * while it exists. A replace keeps the TTL of the key, so it changes nothing here. Call it after the key is in the table
 * and before the list hook for an add, after the list hook for a remove. The expire of a key (expired) is a change at
 * the expire clock of its TTL on all nodes, not at the time of this node. The key is in the table here, so its TTL is
 * the TTL of the object, and one lookup gives the hash of its key clock and its key clock for the window. The pending
 * entry of the key then knows if it exists, its TTL and its key clock: an add without a change of the term (a new key)
 * makes an entry that is not active for that. */
void mmEpochKeyChanged(serverDb *db, robj *key, robj *old, robj *val, int expired) {
    if ((old != NULL) == (val != NULL) || !mmeRouting() || db == NULL || db->id < 0 || server.db[db->id] != db) return;
    long long when = objectGetExpire(val ? val : old);
    sds name = objectGetVal(key);
    mmeName *n = mmeQuery(db->id, name, sdslen(name));
    if (mme.slicing && !mmeScanPassed(n->key)) return;
    uint64_t clock = 0;
    uint64_t h = replicationMMKeyClockTermOf(n->key, &clock) ^ mmListKeyTerm(n->key) ^ replicationMMTtlTerm(n->key, when);
    mmePending *pe;
    if (h || val == NULL || mme.npending >= MME_PENDING_MAX) {
        pe = mmeRoute(n, h, when, clock, old == NULL);
        if (pe == NULL && h == 0) pe = mmePendingFind(n);
    } else {
        uint64_t cause = mmeNow();
        mmeObserve(cause);
        unsigned long size = mme.npending;
        pe = mmePendingGet(n);
        if (pe->active && !pe->stamped && cause > pe->cause) pe->cause = cause;
        if (mme.npending > size) server.mm_unit_work = 1;
    }
    if (pe) {
        pe->exists = val != NULL;
        pe->now_when = val ? when : -1;
        pe->now_clock = clock;
    }
    if (!expired || val != NULL || when < 0) return;
    pe = mmePendingActive(n);
    uint64_t at = mmExpireClock(when);
    if (pe && (!pe->stamped || at > pe->cause)) {
        pe->cause = at;
        pe->stamped = 1;
    }
}

/* The TTL of a key changed: the hash of its TTL in its term and its expire bucket change. Call it after the change and
 * before the list hook. */
void mmEpochExpireChanged(serverDb *db, robj *key, long long old_when, long long new_when) {
    if (old_when == new_when || !mmeRouting() || db == NULL || db->id < 0 || server.db[db->id] != db) return;
    sds name = objectGetVal(key);
    mmeName *n = mmeQuery(db->id, name, sdslen(name));
    mmePending *pe = mmeRoute(n, replicationMMTtlTerm(n->key, old_when) ^ replicationMMTtlTerm(n->key, new_when), old_when,
                              MME_CLOCK_LOOKUP, 0);
    if (pe) pe->now_when = new_when;
}

/* The part of the key mk in the sums. */
static int mmePartOfKey(sds mk) {
    return mmePartOf(mk, sdslen(mk));
}

/* Put the changes of pe that are not in the sums yet into the total, the window and the expire bucket of the key at its
 * first change, as each change did before. */
static void mmeApply(mmePending *pe) {
    uint64_t u = pe->unapplied;
    pe->unapplied = 0;
    if (u == 0) return;
    int part = mmePartOfKey(pe->name.key);
    if (part < 0) return;
    mmeEnsureTotals();
    mme.tot[part] ^= u;
    mmeWindowToggle(part, mmeWin(pe->clock), u);
    mmeIdxToggle(&mme.ex, part, mmeBucket(pe->clock, pe->when), u);
}

/* Put the changes of all pending entries into the sums (mmeApply()): before the sums are read while keys are pending
 * (a content frame is open). */
static void mmeApplyPending(void) {
    if (mme.active == 0) return;
    for (unsigned long i = 0; i < mme.npending; i++) {
        mmePending *pe = mme.pending[i];
        if (pe->active && !pe->gone) mmeApply(pe);
    }
}

/* End the changes of one key: a key in another window or another expire bucket moves with its full term. A key of the
 * old part of an epoch that a write at or after the boundary changed keeps in the epoch its part of the cut from before
 * this execution unit: 0 if its expire bucket then was before the boundary. The full term of a key that the unit added
 * is the sum of its changes (pe->delta): no walk of the key (a pipeline of MSET of new keys walked each string value
 * a second time here). With enable-debug-assert the walk checks it. The changes of the unit go to the sums here, with
 * the move, and the key of a frozen key is added with one probe of the table of the epoch. */
static void mmeSettleKey(mmePending *pe) {
    mmeName *n = &pe->name;
    sds mk = n->key;
    if (!pe->stamped && mme.unit_ts) pe->cause = mme.unit_ts;
    uint64_t clock = mmePendingClockNow(pe);
    long long wa = mmeWin(pe->clock), wb = mmeWin(clock);
    long long ba = mmeBucket(pe->clock, pe->when), bb = mmeBucket(clock, mmePendingWhenNow(pe));
    int move = wa != wb && (wa >= mme.line || wb >= mme.line);
    int moveb = ba != bb;
    mmeKey *frozen[MME_TRACK] = {NULL};
    int any = 0;
    for (int i = 0; i < mme.nep; i++) {
        mmeEpoch *e = &mme.ep[i];
        if (!e->valid) continue;
        if (pe->cause < mmeBoundary(e) || wa >= e->j - 1) {
            if (wb < e->j - 1) mmeEpochKeyChangedOld(e, n);
            continue;
        }
        int created;
        mmeKey *k = mmeEpochKeyGet(e, n, &created);
        if (k == NULL) continue;
        if (!created) {
            if (wb < e->j - 1) mmeEpochKeyOld(e, k);
            continue;
        }
        frozen[i] = k;
        any = 1;
    }
    if (!move && !moveb && !any) {
        mmeApply(pe);
        return;
    }
    uint64_t t;
    if (pe->added) {
        t = pe->delta;
        if (server.enable_debug_assert) serverAssert(t == mmeKeyTermWalk(mk));
    } else {
        t = mmeKeyTerm(mk);
    }
    int part = mmePartOfKey(mk);
    uint64_t u = pe->unapplied;
    pe->unapplied = 0;
    if (u && part >= 0) {
        mmeEnsureTotals();
        mme.tot[part] ^= u;
    }
    mmeWindowToggle(part, wa, u ^ (move ? t : 0));
    if (move) mmeWindowToggle(part, wb, t);
    mmeIdxToggle(&mme.ex, part, ba, u ^ (moveb ? t : 0));
    if (moveb) mmeIdxToggle(&mme.ex, part, bb, t);
    for (int i = 0; i < mme.nep; i++) {
        if (frozen[i] == NULL || !mme.ep[i].valid) continue;
        uint64_t before = ba != MME_NO_TTL && ba <= mme.ep[i].j - 1 ? 0 : t ^ pe->delta;
        mmeEpochKeySet(&mme.ep[i], frozen[i], clock, 0, before);
    }
}

/* The end of an execution unit (a command, an AOF command, an event loop iteration): settle each pending key. Not while
 * a content frame is open: the content of its keys is not final. A pending key sets server.mm_unit_work, so the end of
 * each command calls this (afterCommand()), also of a peer frame that propagates nothing: before, the keys of all frames
 * of a link input waited for the next serverCron() and settled in one step (20000 keys, 40-150 ms). */
void mmEpochSettle(void) {
    if (mmContentInFrame()) {
        if (mme.active) server.mm_unit_work = 1;
        return;
    }
    if (mme.npending) {
        if (mme.active && mmeRouting()) {
            for (unsigned long i = 0; i < mme.npending; i++) {
                mmePending *pe = mme.pending[i];
                if (pe->active && !pe->gone) mmeSettleKey(pe);
            }
        }
        mmePendingClear();
    }
    mme.unit_ts = 0;
}

/* A write with the clock ts (a frame after it was applied, or a local write when it gets its clock) wrote the keys of
 * argv. A pending change of a key of the write gets ts as its cause. Then for each tracked epoch with a boundary after
 * ts:
 * - ts in the last second before the boundary: the key is excluded from the epoch, if its key clock is still older than
 *   that second (the write did not change the key clock), or was older at the start of the execution unit (a newer
 *   write of the unit must not freeze it), or if the key is frozen (the write came after a newer write)
 * - ts older: a frozen key makes the epoch not valid, the node cannot know the state of the key at the cut. A key that
 *   is not in the epoch and has a key clock at or after the boundary does too: a delete of a key that this node did not
 *   have changed no term, so it froze nothing, and the write is older than that delete
 * A write older than the boundary of an epoch that has a flush after its boundary (flush_cut) makes the epoch not
 * valid: the sum of the flushed keys has the state from before the write.
 * Call it for each frame, also if it did not change the data: all nodes exclude the same keys. */
void mmEpochWriteTouched(struct serverCommand *cmd, robj **argv, int argc, int dbid, uint64_t ts) {
    if (!mmeRouting() || cmd == NULL || dbid < 0) return;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    mmEpochWriteTouchedKeys(argv, argc, result.keys, numkeys, NULL, dbid, ts);
    getKeysFreeResult(&result);
}

/* mmEpochWriteTouched() with the keys of the write (getKeysFromCommandWithSpecs()) and, if clocks is not NULL, the key
 * clock of each key for its window (as mmeClockOf() gives it now, MM_EPOCH_CLOCK_LOOKUP: not known): the stamp of a
 * local write gives them (mvccStampCommandKeys()), so the keys and their key clocks are not found again. A key of an
 * epoch is found or added with one probe of its table, with the hash that the pending entry of the key has (no second
 * hash of the name). */
void mmEpochWriteTouchedKeys(robj **argv, int argc, const keyReference *keys, int numkeys, const uint64_t *clocks, int dbid, uint64_t ts) {
    if (!mmeRouting() || dbid < 0) return;
    if (ts == 0) ts = mmeNow();
    mmeObserve(ts);
    if (ts > mme.unit_ts) mme.unit_ts = ts;
    int pending = mme.active > 0;
    int any = 0;
    for (int i = 0; i < mme.nep; i++)
        if (mme.ep[i].valid && ts < mmeBoundary(&mme.ep[i])) any = 1;
    if (!any && !pending) return;
    for (int k = 0; k < numkeys; k++) {
        int pos = keys[k].pos;
        if (pos < 0 || pos >= argc || (keys[k].flags & CMD_KEY_RO) || !sdsEncodedObject(argv[pos])) continue;
        sds name = objectGetVal(argv[pos]);
        mmeName *n = mmeQuery(dbid, name, sdslen(name));
        mmePending *pk = mmePendingFind(n);
        mmePending *pe = pending && pk && pk->active ? pk : NULL;
        if (pe && (!pe->stamped || ts > pe->cause)) {
            pe->cause = ts;
            pe->stamped = 1;
        }
        if (!any) continue;
        if (pk) n = &pk->name;
        uint64_t clock;
        if (clocks && clocks[k] != MME_CLOCK_LOOKUP)
            clock = clocks[k];
        else
            clock = pk ? mmePendingClockNow(pk) : mmeClockOf(n->key);
        long long w = mmeWin(clock);
        if (pe && mmeWin(pe->clock) < w) w = mmeWin(pe->clock);
        for (int i = 0; i < mme.nep; i++) {
            mmeEpoch *e = &mme.ep[i];
            if (!e->valid || ts >= mmeBoundary(e)) continue;
            if (e->flush_cut) {
                mmeEpochInvalid(e);
                continue;
            }
            if (ts + MM_EPOCH_US >= mmeBoundary(e) && w < e->j - 1) {
                int created;
                mmeKey *ek = mmeEpochKeyGet(e, n, &created);
                if (ek == NULL) continue;
                if (created) {
                    mmeEpochKeySet(e, ek, clock, 1, 0);
                } else if (!ek->excluded) {
                    ek->excluded = 1;
                    mmeEpochBeforeToggle(e, n->key, ek->before);
                }
                continue;
            }
            mmeKey *ek = mmeEpochKey(e, n);
            if (ek == NULL) {
                if (ts + MM_EPOCH_US < mmeBoundary(e) && w >= e->j) mmeEpochInvalid(e);
                continue;
            }
            if (ek->excluded) continue;
            if (ts + MM_EPOCH_US >= mmeBoundary(e)) {
                ek->excluded = 1;
                mmeEpochBeforeToggle(e, n->key, ek->before);
            } else {
                mmeEpochInvalid(e);
            }
        }
    }
}

/* A write with the clock ts of the key name in the database dbid applied after mmEpochWriteTouched() saw its frame: a
 * frame that waited in the pending entries of the key (mm_ops.c). The changes of the key get ts as their cause, not the
 * time of the apply or the clocks of other frames of the execution unit. */
void mmEpochWriteApplied(int dbid, const char *name, size_t len, uint64_t ts) {
    if (!mmeRouting() || dbid < 0 || ts == 0) return;
    mmePending *pe = mmePendingActive(mmeQuery(dbid, name, len));
    if (pe && (!pe->stamped || ts > pe->cause)) {
        pe->cause = ts;
        pe->stamped = 1;
    }
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* Return 1 if a key of the database dbnum (-1: all) has a pending change without the clock of its write: a local write
 * that is not propagated yet. */
static int mmePendingIn(int dbnum) {
    if (mme.active == 0) return 0;
    for (unsigned long i = 0; i < mme.npending; i++) {
        mmePending *pe = mme.pending[i];
        if (pe->active && !pe->gone && !pe->stamped && mmeKeyIn(pe->name.key, dbnum, NULL)) return 1;
    }
    return 0;
}

/* Settle the pending keys of the database dbnum (-1: all) now. The entries of its keys go, also the entries that are
 * not active: the keys go. */
static void mmeSettleDbs(int dbnum) {
    for (unsigned long i = 0; i < mme.npending; i++) {
        mmePending *pe = mme.pending[i];
        if (pe->gone || !mmeKeyIn(pe->name.key, dbnum, NULL)) continue;
        if (pe->active) {
            mmeSettleKey(pe);
            mme.active--;
        }
        pe->gone = 1;
        if (mme.last == pe) mme.last = NULL;
        if (mme.pending_idx) hashtableDelete(mme.pending_idx, &pe->name);
    }
}

/* Return 1 if e has a frozen key of the database dbnum (-1: all) in the bitmap slots (NULL: all) that is not
 * excluded. */
static int mmeHasFrozen(mmeEpoch *e, int dbnum, const unsigned char *slots) {
    if (e->keys == NULL) return 0;
    int found = 0;
    hashtableIterator *it = hashtableCreateIterator(e->keys, 0);
    void *next;
    while (!found && hashtableNext(it, &next)) {
        mmeKey *k = next;
        if (!k->excluded && mmeKeyIn(k->name.key, dbnum, slots)) found = 1;
    }
    hashtableReleaseIterator(it);
    return found;
}

/* emptyData() removes all keys of the database dbnum (-1: all) now, before the hooks of db.c can see them. Call it
 * before the keys go. For a FLUSHDB or FLUSHALL of this node, the clock of the flush is known only when the flush is
 * propagated (mmEpochFlushApply()): each tracked epoch keeps the sum of the flushed databases in its cut (pend), and the
 * totals and windows of the databases go now. Without the propagation in the same execution unit (an empty of the data
 * that is not a flush of the mesh), the next mmEpochCron() makes the epochs not valid. The pending keys of the
 * databases settle first. With a pending key without the clock of its write, the epochs are not valid. */
void mmEpochEmptying(int dbnum) {
    if (mme.slicing) mmEpochInvalidate();
    if (!mmeActive()) return;
    if (!mmeRouting() || mme.flush_wait || mmContentInFrame() || mmePendingIn(dbnum)) {
        mmEpochInvalidate();
        return;
    }
    mmeObserve(mmeNow());
    mmeSettleDbs(dbnum);
    for (int i = 0; i < mme.nep; i++) {
        mmeEpoch *e = &mme.ep[i];
        if (!e->valid) continue;
        zfree(e->pend);
        e->pend = mmeSlotArray();
        mmeDigestInto(e, dbnum, NULL, e->pend);
        e->has_pend = 1;
    }
    mmeDropParts(dbnum, NULL);
    mme.flush_wait = 1;
    mme.flush_db = dbnum;
}

/* A flush of the database dbid (-1: all) with the clock ts (mvccApplyFlush()). With delete_keys 0 it follows a flush of
 * this node (mmEpochEmptying()): an epoch with the boundary at or before ts keeps the sum of its cut from before the
 * flush, the others have the flush in their cut. With delete_keys 1 it is a flush of a peer: the keys that are not newer
 * than ts go one by one, and the changes of their terms do not come here; mmEpochFlushEnd() puts the terms of the keys
 * that stay (mmEpochFlushSurvivor()) back. In cluster mode the flush of a peer is only for the bitmap slots (NULL:
 * all). An epoch with the boundary after ts that has a frozen key of the flushed parts, or a flush after its boundary,
 * is not valid: the flush came after a newer write. */
void mmEpochFlushApply(int dbid, uint64_t ts, int delete_keys, const unsigned char *slots) {
    if (mme.slicing) mmEpochInvalidate();
    if (!mmeActive()) return;
    if (!mmeRouting() || mmContentInFrame()) {
        mmEpochInvalidate();
        return;
    }
    mmeObserve(ts);
    if (!delete_keys) {
        if (!mme.flush_wait || mme.flush_db != dbid) {
            mmEpochInvalidate();
            return;
        }
        mme.flush_wait = 0;
        for (int i = 0; i < mme.nep; i++) {
            mmeEpoch *e = &mme.ep[i];
            if (e->valid && mmeBoundary(e) <= ts) {
                if (!e->has_pend) mmeEpochInvalid(e);
                if (e->flushed == NULL) e->flushed = mmeSlotArray();
                for (int s = 0; e->pend && s < mmeSlots(); s++) e->flushed[s] ^= e->pend[s];
                e->flush_cut = 1;
            }
            zfree(e->pend);
            e->pend = NULL;
            e->has_pend = 0;
        }
        mme.flushes++;
        return;
    }
    if (mme.flush_wait) {
        mmEpochInvalidate();
        return;
    }
    mmeSettleDbs(dbid);
    for (int i = 0; i < mme.nep; i++) {
        mmeEpoch *e = &mme.ep[i];
        if (!e->valid) continue;
        if (mmeBoundary(e) <= ts) {
            if (e->flushed == NULL) e->flushed = mmeSlotArray();
            mmeDigestInto(e, dbid, slots, e->flushed);
            e->flush_cut = 1;
        } else if (e->flush_cut || mmeHasFrozen(e, dbid, slots)) {
            mmeEpochInvalid(e);
        }
    }
    mmeDropParts(dbid, slots);
    if (mme.survivors == NULL) mme.survivors = listCreate();
    mme.flushing = 1;
    mme.paused++;
    mme.flushes++;
}

/* A key of the database dbid that a flush of a peer did not remove: it is newer than the flush. */
void mmEpochFlushSurvivor(int dbid, robj *key) {
    if (!mme.flushing || !sdsEncodedObject(key)) return;
    sds name = objectGetVal(key);
    listAddNodeTail(mme.survivors, sdsdup(mmeCompose(dbid, name, sdslen(name))));
}

/* The end of a flush of a peer: the terms of the keys that stay go back to the totals and the windows. */
void mmEpochFlushEnd(void) {
    if (!mme.flushing) return;
    mme.flushing = 0;
    mme.paused--;
    listIter li;
    listNode *ln;
    listRewind(mme.survivors, &li);
    while ((ln = listNext(&li)) != NULL) {
        sds mk = listNodeValue(ln);
        uint64_t t = mmeKeyTerm(mk);
        mmeToggle(mmePartOf(mk, sdslen(mk)), mmeClockOf(mk), mmeExpireOf(mk), t);
        sdsfree(mk);
        listDelNode(mme.survivors, ln);
    }
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* DEBUG MM-DIGEST-CHECK computes the total and the windows again into the check values (replicationMMEpochRebuild()),
 * from the key clocks and the list states: mmEpochRebuildEntry() for each key clock entry, mmEpochRebuildList() for each
 * list state, then mmEpochRebuildEnd(). The kept values do not change. Only a key with a key clock from the last second
 * before the line on gets a walk. */
void mmEpochRebuildBegin(void) {
    mme.rebuilding = 1;
    mmeEnsureTotals();
    memset(mme.chk_tot, 0, sizeof(uint64_t) * mme.nparts);
    mmeIdxDrop(&mme.chk, -1, NULL, LLONG_MAX);
    mmeIdxDrop(&mme.chk_ex, -1, NULL, LLONG_MAX);
}

/* Add t to the window w of the part in the windows of the check. */
static void mmeRebuildWindow(int part, long long w, uint64_t t) {
    if (w >= mme.line) mmeIdxToggle(&mme.chk, part, w, t);
}

/* A key clock entry with the hash h. The key goes to the window of mmeClockOf(). */
void mmEpochRebuildEntry(const char *mvcc_key, size_t len, uint64_t clock, uint64_t h) {
    if (!mme.rebuilding) return;
    sds mk = mmeComposed(mvcc_key, len);
    if (!mmeClockCounts(mk)) return;
    int part = mmePartOf(mk, sdslen(mk));
    mme.chk_tot[part] ^= h;
    long long w = mmeWin(replicationMMKeyClockMadeOver(mk) ? 0 : clock);
    if (w < mme.line) return;
    mmeRebuildWindow(part, w, mmeKeyTerm(mk));
}

/* A list state with the term h. */
void mmEpochRebuildList(const char *mvcc_key, size_t len, uint64_t h) {
    if (!mme.rebuilding || h == 0) return;
    if (mmeClockCounts(mmeComposed(mvcc_key, len))) mme.chk_tot[mmePartOf(mvcc_key, len)] ^= h;
}

/* The keys with a TTL: their full terms go to the totals, the windows and the expire index of the check. */
static void mmeRebuildTtl(void) {
    for (int d = 0; d < server.dbnum && d < mme.nparts / mmeSlots(); d++) {
        serverDb *db = server.db[d];
        if (db == NULL || kvstoreSize(db->expires) == 0) continue;
        kvstoreIterator *it = kvstoreIteratorInit(db->expires, HASHTABLE_ITER_SAFE);
        void *next;
        while (kvstoreIteratorNext(it, &next)) {
            robj *o = next;
            sds name = objectGetKey(o);
            sds mk = sdsdup(mmeCompose(d, name, sdslen(name)));
            uint64_t t = mmeKeyTerm(mk), clock = mmeClockOf(mk);
            int part = mmePart(d, name, sdslen(name));
            mme.chk_tot[part] ^= t;
            mmeRebuildWindow(part, mmeWin(clock), t);
            mmeIdxToggle(&mme.chk_ex, part, mmeBucket(clock, objectGetExpire(o)), t);
            sdsfree(mk);
        }
        kvstoreIteratorRelease(it);
    }
}

void mmEpochRebuildEnd(void) {
    if (!mme.rebuilding) return;
    mmeRebuildTtl();
    mme.rebuilding = 0;
    int ns = mmeSlots();
    for (int p = 0; p < mme.nparts; p++)
        mme.chk_tot[p] ^= ns == 1 ? mmContentDbDigest(p) : mmContentDbSlotDigest(mmePartDb(p), mmePartSlot(p));
}

/* ---------------------------------------------------------------------------------------------------------------- */

#define MME_SLICE_US 1000

/* The terms are computed again by a walk of the keyspace in slices of at most MME_SLICE_US (one in mmEpochCron(), then
 * one in each turn of the event loop, mmeSliceTimer()), so the event loop does not stop for the whole keyspace. The walk
 * is a scan of each hashtable of each database in turn (scan_db, scan_didx, scan_cursor): a key gets its term (without
 * the content term for a key without a TTL, which comes from the content digest at the end) in the total, its window
 * and its expire bucket at the step of its position. A change of a key that the walk passed goes to the sums as when the
 * terms are valid (mmeRoute(), mmEpochContentToggle()), and a change of a key that the walk did not pass goes nowhere:
 * the walk sees it later. A scan visits each key one time and mmeScanPassed() is exact while the hashtable does not
 * shrink (hashtablePauseAutoShrink()), and in cluster mode while it is not freed when it gets empty
 * (hashtablePauseRehashing()). The hashtable is the one at the index scan_didx of the kvstore scan_kvs: the active
 * defrag can move it. The epochs are not valid during the walk; a load, a merge, a flush or another change
 * without the hooks stops it (mmEpochInvalidate()), and the next mmEpochCron() starts it again. A walk that lost its
 * place (another hashtable at its position) begins again (restart). */
static void mmeScanHold(hashtable *ht) {
    if (server.cluster_enabled)
        hashtablePauseRehashing(ht);
    else
        hashtablePauseAutoShrink(ht);
}

/* The hashtable of the scan, NULL if the database of the scan has another keyspace now. */
static hashtable *mmeScanTable(void) {
    serverDb *db = mme.scan_db >= 0 && mme.scan_db < server.dbnum ? server.db[mme.scan_db] : NULL;
    if (db == NULL || mme.scan_kvs == NULL || db->keys != mme.scan_kvs) return NULL;
    return kvstoreGetHashtable(db->keys, mme.scan_didx);
}

/* Release the hashtable of the scan, if the database of the scan still has it. */
static void mmeScanRelease(void) {
    if (!mme.scan_held) return;
    mme.scan_held = 0;
    hashtable *ht = mmeScanTable();
    if (ht == NULL) return;
    if (server.cluster_enabled)
        hashtableResumeRehashing(ht);
    else
        hashtableResumeAutoShrink(ht);
}

/* Move the scan to the first hashtable with keys after the hashtable didx of the database db (didx -1: from the first
 * hashtable of db). At the end of the keyspace scan_db is server.dbnum. */
static void mmeScanSeek(int db, int didx) {
    for (; db < server.dbnum; db++, didx = -1) {
        serverDb *d = server.db[db];
        if (d == NULL || kvstoreSize(d->keys) == 0) continue;
        int i = didx < 0 ? kvstoreGetFirstNonEmptyHashtableIndex(d->keys) : kvstoreGetNextNonEmptyHashtableIndex(d->keys, didx);
        if (i == KVSTORE_INDEX_NOT_FOUND) continue;
        hashtable *ht = kvstoreGetHashtable(d->keys, i);
        if (ht == NULL) continue;
        mme.scan_db = db;
        mme.scan_didx = i;
        mme.scan_cursor = 0;
        mme.scan_kvs = d->keys;
        mme.scan_held = 1;
        mmeScanHold(ht);
        return;
    }
    mme.scan_db = server.dbnum;
    mme.scan_didx = 0;
    mme.scan_cursor = 0;
    mme.scan_kvs = NULL;
}

/* Return 1 if the walk passed the key name of the database dbid: its term is in the sums. A key at a position of the
 * current hashtable that the walk cannot tell (another or an empty hashtable there) makes the walk begin again. */
static int mmeScanPassedName(int dbid, const char *name, size_t len) {
    if (!mme.slicing) return 1;
    if (dbid != mme.scan_db) return dbid < mme.scan_db;
    int didx = server.cluster_enabled ? (int)keyHashSlot(name, (int)len) : 0;
    if (didx != mme.scan_didx) return didx < mme.scan_didx;
    hashtable *ht = mme.scan_held ? mmeScanTable() : NULL;
    if (ht == NULL || hashtableSize(ht) == 0) {
        mme.restart = 1;
        return 0;
    }
    if (mme.scan_cursor == 0) return 0;
    if (mme.name == NULL) mme.name = sdsempty();
    mme.name = sdscpylen(mme.name, name, len);
    return hashtableScanHasPassedKey(ht, mme.name, mme.scan_cursor);
}

static int mmeScanPassed(sds mk) {
    if (!mme.slicing) return 1;
    if (sdslen(mk) < sizeof(uint64_t)) return 0;
    uint64_t dbid_be;
    memcpy(&dbid_be, mk, sizeof(dbid_be));
    uint64_t id = ntohu64(dbid_be);
    if (id >= (uint64_t)server.dbnum) return 0;
    return mmeScanPassedName((int)id, mk + sizeof(uint64_t), sdslen(mk) - sizeof(uint64_t));
}

/* The step of the walk for one key: the key clock and list terms of a key without a TTL go to the total (its content
 * term is in the content digest), the full term of a key with a TTL goes to the total and its expire bucket, and the
 * full term of a key with a key clock from the last second before the line on goes to its window. */
static void mmeScanKey(void *privdata, void *entry) {
    UNUSED(privdata);
    robj *o = entry;
    int d = mme.scan_db;
    sds name = objectGetKey(o);
    int part = mmePart(d, name, sdslen(name));
    sds mk = mmeCompose(d, name, sdslen(name));
    long long when = objectGetExpire(o);
    uint64_t clock;
    uint64_t kc = replicationMMKeyClockTermOf(mk, &clock);
    long long w = mmeWin(clock);
    if (when == -1) {
        mme.tot[part] ^= kc ^ mmListKeyTerm(mk);
        if (w >= mme.line) mmeWindowToggle(part, w, mmeKeyTerm(mk));
    } else {
        uint64_t t = mmeKeyTerm(mk);
        mme.tot[part] ^= t;
        mmeWindowToggle(part, w, t);
        mmeIdxToggle(&mme.ex, part, mmeBucket(clock, when), t);
    }
    if (server.mm_epoch_rebuild_step_delay) usleep((useconds_t)server.mm_epoch_rebuild_step_delay);
}

/* Begin the walk (again): the sums of the keys go, the tracked epochs are not valid, and the line moves to the last
 * second before now: the next epoch starts after the walk. */
static void mmeSliceBegin(void) {
    mmeScanRelease();
    mme.slicing = 1;
    mme.restart = 0;
    mme.ready = 0;
    mme.dirty = 0;
    mmeEnsureTotals();
    memset(mme.tot, 0, sizeof(uint64_t) * mme.nparts);
    mmeIdxDrop(&mme.win, -1, NULL, LLONG_MAX);
    mmeIdxDrop(&mme.ex, -1, NULL, LLONG_MAX);
    mme.flush_wait = 0;
    mmePendingClear();
    mmeInvalidateEpochs();
    mmeSetLine(mmeWin(mmeNow()) - 1);
    mmeScanSeek(0, -1);
}

/* Stop the walk. The terms are valid only after mmeSliceDone(). */
static void mmeSliceStop(void) {
    mmeScanRelease();
    mme.slicing = 0;
    mme.restart = 0;
}

/* The end of the walk: the content digest of each part goes to its total. The first epoch that can be valid is the next
 * one whose last second starts after the walk: the writes before the walk (after the load, the merge or the flush that
 * made the terms not valid) and the writes of the keys that the walk did not pass are in no exclusion of an epoch. */
static void mmeSliceDone(void) {
    mmeSliceStop();
    if (!mmeActive() || !mmContentTermsValid()) {
        mme.ready = 0;
        mme.dirty = 1;
        return;
    }
    int ns = mmeSlots();
    for (int p = 0; p < mme.nparts; p++)
        mme.tot[p] ^= ns == 1 ? mmContentDbDigest(p) : mmContentDbSlotDigest(mmePartDb(p), mmePartSlot(p));
    long long first = mmeWin(mmeNow()) + 2;
    if (mme.next_j && mme.next_j < first) mme.skipped += (unsigned long long)(first - mme.next_j);
    if (mme.next_j < first) mme.next_j = first;
    mme.ready = 1;
    mme.dirty = 0;
    mme.rebuilds++;
}

/* One slice of the walk: steps of one bucket up to MME_SLICE_US. Not while a key has pending changes or a content frame
 * is open: the walk would see a key in the middle of its changes. */
static void mmeSlice(void) {
    if (!mme.slicing || mme.active || mmContentInFrame() || mme.paused) return;
    monotime start = getMonotonicUs();
    mme.slices++;
    while (mme.slicing) {
        if (mme.restart) {
            mme.restarts++;
            mmeSliceBegin();
        }
        if (mme.scan_db >= server.dbnum) {
            mmeSliceDone();
            break;
        }
        hashtable *ht = mmeScanTable();
        if (ht == NULL) {
            mme.restart = 1;
            continue;
        }
        mme.scan_cursor = hashtableScan(ht, mme.scan_cursor, mmeScanKey, NULL);
        if (mme.scan_cursor == 0) {
            int db = mme.scan_db, didx = mme.scan_didx;
            mmeScanRelease();
            mmeScanSeek(db, didx);
        }
        if (getMonotonicUs() - start >= MME_SLICE_US) break;
    }
    latencyAddSampleIfNeeded("mm-epoch-rebuild", (ustime_t)(getMonotonicUs() - start));
}

static long long mmeSliceTimer(struct aeEventLoop *el, long long id, void *data) {
    UNUSED(el);
    UNUSED(id);
    UNUSED(data);
    if (mme.slicing && mmeActive()) mmeSlice();
    if (mme.slicing && mmeActive()) return 0;
    mme.timer = 0;
    return AE_NOMORE;
}

/* Start the walk with its first slice. A walk that does not end in it continues in each turn of the event loop. */
static void mmeSliceStart(void) {
    mmeSliceBegin();
    mmeSlice();
    if (!mme.slicing || mme.timer) return;
    if (aeCreateTimeEvent(server.el, 0, mmeSliceTimer, NULL, NULL) != AE_ERR) mme.timer = 1;
}

/* A content term of the key name in the database dbid changed by h in the content digest (a key without a TTL,
 * mm_content.c). During the walk the content digest gives the content terms of the keys without a TTL at the end
 * (mmeSliceDone()), so the total of a key that the walk passed gets h: the walk counted the key without it. */
void mmEpochContentToggle(int dbid, const char *name, size_t len, uint64_t h) {
    if (!mme.slicing || h == 0 || dbid < 0 || dbid >= server.dbnum || !mmeRouting()) return;
    if (!mmeScanPassedName(dbid, name, len)) return;
    mmeEnsureTotals();
    mme.tot[mmePart(dbid, name, len)] ^= h;
}

/* Return 1 if the terms are not valid and the node can compute them now. */
int mmEpochNeedsRebuild(void) {
    return mmeActive() && (!mme.ready || mme.dirty) && !server.loading && !server.async_loading && server.mm_merging == 0 &&
           mmContentTermsValid() && !mmContentInFrame() && !mme.rebuilding && !mme.paused && !mme.slicing;
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* Cluster mode: note the time of each change of the owners of each slot in the view of this node
 * (replicationMMClusterSlotView()): a slot migration, a failover, CLUSTER ADDSLOTS or DELSLOTS in the cluster of this
 * node, a new map of a peer cluster. At the first call, after a reset, all slots change now. */
static void mmeTrackSlots(uint64_t now) {
    if (!mme.sliced) return;
    uint64_t *cur = zmalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
    replicationMMClusterSlotView(cur);
    int first = mme.view == NULL;
    if (first) {
        mme.view = zcalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
        mme.since = zcalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
    }
    for (int s = 0; s < CLUSTER_SLOTS; s++)
        if (first || cur[s] != mme.view[s]) mme.since[s] = now;
    zfree(mme.view);
    mme.view = cur;
}

/* Cluster mode: return 1 if the owners of the slot did not change in the view of this node since one second before the
 * boundary of the epoch j (mmeTrackSlots()). */
static int mmeSlotStable(int slot, long long j) {
    return mme.since != NULL && mme.since[slot] < (uint64_t)(j - 1) * MM_EPOCH_US;
}

/* Cluster mode: the slots of the result of the epoch j, as a bitmap: the slots of this node with all frames of the cut
 * (replicationMMEpochSlots()) and stable owners (mmeSlotStable()). */
static void mmeResultSlots(long long j, unsigned char *bits) {
    replicationMMEpochSlots((uint64_t)j * MM_EPOCH_US, bits);
    for (int s = 0; s < CLUSTER_SLOTS; s++)
        if (!mmeSlotStable(s, j)) bits[s / 8] &= ~(1 << (s % 8));
}

static void mmeResultFree(mmeResult *r) {
    zfree(r->slots);
    zfree(r->sd);
    r->slots = NULL;
    r->sd = NULL;
}

/* Keep the result of the epoch j with the digest d of each slot (d[0] outside cluster mode). In cluster mode the result
 * has the digests of the slots of mmeResultSlots() only, and its digest is their XOR. */
static void mmePushResult(long long j, uint64_t lsdb, const uint64_t *d) {
    if (mme.nres == MME_RESULTS) {
        mmeResultFree(&mme.res[0]);
        memmove(&mme.res[0], &mme.res[1], sizeof(mme.res[0]) * (MME_RESULTS - 1));
        mme.nres--;
    }
    mmeResult r = {j, lsdb, 0, NULL, NULL};
    if (!mme.sliced) {
        r.digest = d[0];
    } else {
        r.slots = zmalloc(CLUSTER_SLOTS / 8);
        mmeResultSlots(j, r.slots);
        int n = 0;
        for (int s = 0; s < CLUSTER_SLOTS; s++)
            if (r.slots[s / 8] & (1 << (s % 8))) n++;
        r.sd = zmalloc(sizeof(uint64_t) * (n ? n : 1));
        n = 0;
        for (int s = 0; s < CLUSTER_SLOTS; s++) {
            if (!(r.slots[s / 8] & (1 << (s % 8)))) continue;
            r.sd[n++] = d[s];
            r.digest ^= d[s];
        }
    }
    mme.res[mme.nres++] = r;
    mme.last_closed = j;
}

/* A merge starts: the results are of the data before it. A peer can close or send one of these epochs later than the
 * end of the merge, and the two results then show a divergence that the merge already ended (and that a repair would
 * merge again). So this node compares and sends no result from before a merge. No epoch closes during it. */
void mmEpochResultsDrop(void) {
    for (int i = 0; i < mme.nres; i++) mmeResultFree(&mme.res[i]);
    mme.nres = 0;
}

/* The newest epoch that this node closed, also if its result is gone (mmEpochResultsDrop()), 0 if none. */
long long mmEpochLastClosed(void) {
    return mme.last_closed;
}

/* Add the sums of the database dbnum (-1: all) in the bitmap slots (NULL: all) in the cut of e without the keys of the
 * epoch to out, one value for each slot (out[0] outside cluster mode): the totals without the windows from one second
 * before the boundary, without the expire buckets before the boundary, and without the current part of each key of the
 * epoch in the cut. */
static void mmeDigestInto(mmeEpoch *e, int dbnum, const unsigned char *slots, uint64_t *out) {
    mmeApplyPending();
    mmeEnsureTotals();
    int ns = mmeSlots();
    int from = dbnum == -1 ? 0 : dbnum * ns, to = dbnum == -1 ? mme.nparts : (dbnum + 1) * ns;
    for (int p = from; p < to && p < mme.nparts; p++)
        if (mme.tot[p] && mmePartIn(p, dbnum, slots)) out[mmePartSlot(p)] ^= mme.tot[p];
    mmeIdxSum(mme.win, dbnum, slots, e->j - 1, LLONG_MAX, out);
    mmeIdxSum(mme.ex, dbnum, slots, LLONG_MIN, e->j - 1, out);
    if (e->old == NULL) return;
    listIter li;
    listNode *ln;
    listRewind(e->old, &li);
    while ((ln = listNext(&li)) != NULL) {
        sds mk = ((mmeKey *)listNodeValue(ln))->name.key;
        int part = mmePartOf(mk, sdslen(mk));
        if (!mmePartIn(part, dbnum, slots)) continue;
        mme.close_keys++;
        out[mmePartSlot(part)] ^= mmeContrib(mk, e->j);
    }
}

/* The epoch digest of e for each slot in out (out[0] outside cluster mode): the sum of all parts without the keys of the
 * epoch, the frozen term of each frozen key, and the old keys of the parts that a flush after the boundary removed. */
static void mmeEpochDigest(mmeEpoch *e, uint64_t *out) {
    mmeDigestInto(e, -1, NULL, out);
    for (int s = 0; s < mmeSlots(); s++) {
        if (e->flushed) out[s] ^= e->flushed[s];
        if (e->before) out[s] ^= e->before[s];
    }
}

static void mmeReset(void) {
    if (mme.slicing) mmeSliceStop();
    while (mme.nep > 0) mmeDropEpoch(mme.nep - 1);
    mmeIdxDrop(&mme.win, -1, NULL, LLONG_MAX);
    mmeIdxDrop(&mme.ex, -1, NULL, LLONG_MAX);
    mme.ready = 0;
    mme.dirty = 1;
    mme.next_j = 0;
    mme.line = 0;
    mmEpochResultsDrop();
    mme.flush_wait = 0;
    mmePendingClear();
    zfree(mme.view);
    zfree(mme.since);
    mme.view = NULL;
    mme.since = NULL;
}

/* Each serverCron(): compute the terms again if they are not valid, track new epochs, and close the oldest tracked
 * epochs when this node has all frames of their cut (replicationMMEpochCanClose()). During a load or a merge no epoch is
 * valid (mmeRouting()). An epoch that stays open MME_OPEN_MAX seconds goes. No epoch closes while frames of an input
 * batch wait for the next slices (mmOpsFlushPendingUntil()): the cover has them, the data not yet. The keys that settle
 * here (mm_epoch_cron_settled_keys) are of changes out of a command: the end of each command settles its keys. */
void mmEpochCron(void) {
    if (!mmeActive()) {
        if (mme.ready || mme.nep || mme.nres || mme.view || mme.slicing) mmeReset();
        return;
    }
    if (mme.sliced != replicationMMClusterProto()) {
        mmeReset();
        mme.sliced = replicationMMClusterProto();
    }
    if (mme.flush_wait) mmEpochInvalidate();
    if (mmEpochNeedsRebuild()) mmeSliceStart();
    if (!mmeRouting()) mmeInvalidateEpochs();
    if (!mmContentInFrame()) mme.cron_settled += mme.active;
    mmEpochSettle();
    uint64_t now = mmeNow();
    mmeObserve(now);
    mmeTrackSlots(now);
    while (mme.nep > 0 && !server.mm_ops_pending) {
        mmeEpoch *e = &mme.ep[0];
        uint64_t lsdb = 0;
        int closable = replicationMMEpochCanClose(mmeBoundary(e), &lsdb);
        if (!closable && mmeWin(now) - e->j < MME_OPEN_MAX) break;
        if (closable && e->valid) {
            uint64_t *d = mmeSlotArray();
            mmeEpochDigest(e, d);
            mmePushResult(e->j, lsdb, d);
            zfree(d);
            mme.closed++;
        } else {
            mmeEpochInvalid(e);
        }
        mmeDropEpoch(0);
    }
    mmeUpdateLine();
}

/* The newest result. Return 0 if there is none. */
int mmEpochLatest(long long *epoch, uint64_t *lsdb, uint64_t *digest) {
    if (mme.nres == 0) return 0;
    mmeResult *r = &mme.res[mme.nres - 1];
    *epoch = r->j;
    *lsdb = r->lsdb;
    *digest = r->digest;
    return 1;
}

/* The result of an epoch. Return 0 if this node has no valid result for it. */
int mmEpochResult(long long epoch, uint64_t *lsdb, uint64_t *digest) {
    for (int i = mme.nres - 1; i >= 0; i--) {
        if (mme.res[i].j != epoch) continue;
        *lsdb = mme.res[i].lsdb;
        *digest = mme.res[i].digest;
        return 1;
    }
    return 0;
}

uint64_t siphash(const uint8_t *in, const size_t inlen, const uint8_t *k);
static const uint8_t mme_slots_seed[16] = {'v', 'a', 'l', 'k', 'e', 'y', '-', 'm', 'm', '-', 'e', 'p', 'o', 'c', 'h', 's'};

/* Cluster mode: the result of an epoch for the common slots of a link (the bitmap link, 008 C12): in sethash a hash of
 * the slots of link that are in the result and still stable (mmeSlotStable(): a new map of a peer cluster can show a
 * change after the close), in digest the XOR of their digests. The two nodes of a link compare the digests only with
 * the same sethash. Return 0 if this node has no result for the epoch, or no slot of link is in it. */
int mmEpochSlotsResult(long long epoch, const unsigned char *link, uint64_t *sethash, uint64_t *digest) {
    for (int i = mme.nres - 1; i >= 0; i--) {
        mmeResult *r = &mme.res[i];
        if (r->j != epoch) continue;
        if (r->slots == NULL) return 0;
        unsigned char bits[CLUSTER_SLOTS / 8];
        memset(bits, 0, sizeof(bits));
        uint64_t d = 0;
        int rank = 0, count = 0;
        for (int s = 0; s < CLUSTER_SLOTS; s++) {
            if (!(r->slots[s / 8] & (1 << (s % 8)))) continue;
            int idx = rank++;
            if (!(link[s / 8] & (1 << (s % 8))) || !mmeSlotStable(s, epoch)) continue;
            bits[s / 8] |= 1 << (s % 8);
            d ^= r->sd[idx];
            count++;
        }
        if (count == 0) return 0;
        *sethash = siphash(bits, sizeof(bits), mme_slots_seed);
        *digest = d;
        return 1;
    }
    return 0;
}

/* The oldest epoch that this node can still have a result for: a result of a peer for an older epoch has no match here. */
long long mmEpochOldestResult(void) {
    if (mme.nres == MME_RESULTS) return mme.res[0].j;
    return mme.nres ? mme.res[0].j : (long long)mmeWin(mmeNow()) - MME_OPEN_MAX;
}

/* DEBUG MM-DIGEST-CHECK: the totals and the windows, computed again from the data, are the kept values. */
int mmEpochCheck(char **err) {
    *err = NULL;
    if (!mmeActive() || !mme.ready || mme.dirty) return 1;
    mmEpochSettle();
    mmeApplyPending();
    replicationMMEpochRebuild();
    sds e = NULL;
    for (int p = 0; e == NULL && p < mme.nparts; p++)
        if (mme.chk_tot[p] != mme.tot[p])
            e = sdscatprintf(sdsempty(), "epoch total of db %d slot %d %016llx, computed %016llx", mmePartDb(p),
                             mme.sliced ? mmePartSlot(p) : -1, (unsigned long long)mme.tot[p],
                             (unsigned long long)mme.chk_tot[p]);
    if (e == NULL && !mmeIdxEqual(mme.win, mme.chk)) e = sdsnew("epoch windows");
    if (e == NULL && !mmeIdxEqual(mme.ex, mme.chk_ex)) e = sdsnew("epoch expire index");
    if (e == NULL) return 1;
    *err = zstrdup(e);
    sdsfree(e);
    return 0;
}

char *mmEpochInfo(char *info) {
    long long last = mme.nres ? mme.res[mme.nres - 1].j : 0;
    uint64_t digest = mme.nres ? mme.res[mme.nres - 1].digest : 0;
    unsigned long keys = 0;
    for (int i = 0; i < mme.nep; i++)
        if (mme.ep[i].keys) keys += hashtableSize(mme.ep[i].keys);
    mmeApplyPending();
    return sdscatprintf(info,
                        "mm_epoch_last:%lld\r\nmm_epoch_digest:%016llx\r\nmm_epoch_closed:%llu\r\nmm_epoch_invalid:%llu\r\n"
                        "mm_epoch_skipped:%llu\r\nmm_epoch_tracked:%d\r\nmm_epoch_keys:%lu\r\nmm_epoch_memory:%zu\r\nmm_epoch_windows:%d\r\n"
                        "mm_epoch_walks:%llu\r\nmm_epoch_rebuilds:%llu\r\nmm_epoch_rebuilding:%d\r\n"
                        "mm_epoch_rebuild_slices:%llu\r\nmm_epoch_rebuild_restarts:%llu\r\nmm_epoch_flushes:%llu\r\n"
                        "mm_epoch_close_keys:%llu\r\nmm_epoch_cron_settled_keys:%llu\r\nmm_epoch_probes:%llu\r\n"
                        "mm_convergence_busy:%d\r\n",
                        last, (unsigned long long)digest, mme.closed, mme.invalid, mme.skipped, mme.nep, keys, mmEpochMemory(),
                        mme.win ? (int)raxSize(mme.win) : 0, mme.walks, mme.rebuilds, mme.slicing, mme.slices,
                        mme.restarts, mme.flushes, mme.close_keys, mme.cron_settled, mme.probes,
                        replicationMMConvergenceBusy());
}
