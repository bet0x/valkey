/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Multi-master lists as a sequence CRDT (spec 012).
 *
 * Each list element has an ID. The order of the list is the order of the IDs. An ID is a list of levels
 * (digit, ts, origin), compared level by level; a shorter ID is smaller at the end of the common levels.
 * ts and origin are the clock and the origin of the write that made the element, so each ID is unique.
 * The elements of a write of the full key (RESTORE, SORT STORE, RENAME and so on) have base IDs: one level
 * (MML_BASE + i x MML_STEP) with the base clock of the key, the clock of that write.
 *
 * A local list write on a multi-master node goes to the AOF, the replicas and the peers as LISTOP, with the IDs
 * of the elements that it inserts, removes or sets. LISTOP gives the same result in each order. */

#include "server.h"
#include "cluster.h"
#include "mm_list.h"
#include "mm_ops.h"
#include "mm_snapshot.h"

#define MML_STEP (1ULL << 20)
#define MML_BASE (1ULL << 62)
#define MML_DIGIT_MAX (UINT64_MAX - 1)
#define MML_CHUNK 128
#define MML_MERGE_BATCH 1024
#define MML_BATCH_CHUNKS 32
#define MML_DEL_RUN 16
#define MML_INS_RUN 16
#define MML_WALK_MAX 512
#define MML_ENC_VERSION 2

typedef struct mmlClock {
    uint64_t ts;
    uint32_t origin;
} mmlClock;

typedef struct mmlLevel {
    uint64_t digit;
    uint64_t ts;
    uint32_t origin;
} mmlLevel;

typedef struct mmlId {
    uint64_t digit;
    uint64_t ts;
    uint32_t origin;
    uint32_t depth;
    mmlLevel *more;
    uint64_t vh;
} mmlId;

typedef struct mmlChunk {
    uint32_t count;
    uint32_t base;
    uint64_t first;
    mmlId *ids;
} mmlChunk;

typedef struct mmlPendingSet {
    mmlClock clock;
    sds value;
} mmlPendingSet;

/* The state of a list key.
 * evicted: this node removed the list without a delete (an eviction, a delete that does not go to the replicas), so it
 * can lack elements that the other nodes have. The base clock stays the clock of the last write of the full key.
 * removed: the list was removed and it is not known yet if the delete is a write with a clock (1, or 2 if the caller
 * frees the old state without the lazy free thread): the state keeps the base clock, the tombstones and the bounds until
 * mmlResolve() (a delete) or mmlLocalRemoved() (no delete).
 * announce: the state goes to the AOF as a full state (mmListAofAnnounce()).
 * unknown: the base IDs are for data of unknown origin (written while multi-master was off). They name no element of
 * another node, also not with the same base clock: a merge joins the lists by value (mmListMerge()). */
typedef struct mmListState {
    mmlChunk *chunks;
    size_t nchunks;
    size_t cap;
    size_t len;
    size_t *fen;
    size_t fen_cap;
    int fen_ok;
    mmlClock base;
    int pending;
    int native;
    int evicted;
    int removed;
    int announce;
    int unknown;
    uint64_t floor;
    int has_bounds;
    mmlId lo;
    mmlId hi;
    dict *tombs;
    dict *sets;
    dict *psets;
    unsigned long long gen;
    uint64_t dbase;
    uint64_t dexp;
    dict *bvals;
    uint64_t dval;
    uint64_t dterm;
    uint64_t eterm;
    sds mk;
    uint64_t gc_low;
    uint64_t gc_seen;
    struct mmlGcBig *gc_big;
} mmListState;

enum {
    MML_KIND_PUSH = 1,
    MML_KIND_POP,
    MML_KIND_MOVE,
    MML_KIND_INSERT,
    MML_KIND_SET,
    MML_KIND_REM,
    MML_KIND_TRIM,
    MML_KIND_OTHER,
};

static struct {
    dict *states;
    dict *pending;
    sds *origins;
    uint64_t *origin_hash;
    uint32_t norigins;
    dict *origin_index;
    int applying;
    unsigned long long gen;
    unsigned long long explicit_ids;
    unsigned long long tombstones;
    unsigned long long fallbacks;
    unsigned long long resyncs;
    unsigned long long changes;
    unsigned long long gc_removed;
    unsigned long long merge_removed;
    unsigned long long gc_visited;
    unsigned long long gc_step_visited;
    unsigned long long gc_step_max;
    unsigned long long gc_state_resumes;
    unsigned long long gc_lazy_frees;
    unsigned long long gc_cycles;
    list *gc_big;
    uint64_t gc_requested;
    int gc_requested_more;
    int gc_primary_drops;
    int gc_wait_end;
    unsigned long gc_cursor;
    int gc_cycle_removed;
    int propagating;
    uint64_t sets_gone;
    int off_cleared;
    int off_check;
    unsigned long off_cursor;
    unsigned char *off_dbs;
    unsigned long long merge_joined;
} mml;


/* ---------------------------------------------------------------------------------------------------------------- */

static void mmlSdsKeyEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    zfree(de);
}

/* An estimate of the memory of a tombstone or a set clock with the ID key k. */
static long long mmlClockBytes(const_sds k) {
    return (long long)(sizeof(dictEntry) + sizeof(void *) + sizeof(mmlClock) + sdslen(k));
}

static void mmlClockEntryFree(void *entry) {
    dictEntry *de = entry;
    replicationMVCCElemStateNote(((mmlClock *)dictGetVal(de))->ts, -1, -mmlClockBytes(dictGetKey(de)));
    sdsfree(dictGetKey(de));
    zfree(dictGetVal(de));
    zfree(de);
}

static void mmlPendingSetEntryFree(void *entry) {
    dictEntry *de = entry;
    mmlPendingSet *ps = dictGetVal(de);
    sdsfree(dictGetKey(de));
    if (ps) {
        sdsfree(ps->value);
        zfree(ps);
    }
    zfree(de);
}

static void mmlStateFree(mmListState *st);
static void mmlGcBigClear(void);
static robj *mmlStateList(const mmListState *st);

static void mmlStateEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    mmlStateFree(dictGetVal(de));
    zfree(de);
}

static dictType mmlSdsSetType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmlSdsKeyEntryFree,
};

static dictType mmlClockDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmlClockEntryFree,
};

static dictType mmlPendingSetDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmlPendingSetEntryFree,
};

static dictType mmlStateDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmlStateEntryFree,
};

uint64_t siphash(const uint8_t *in, const size_t inlen, const uint8_t *k);
static const uint8_t mml_digest_seed[16] = {'v', 'a', 'l', 'k', 'e', 'y', '-', 'm', 'm', '-', 'l', 'i', 's', 't', 's', '!'};

/* Origins are interned: index 0 is the empty origin (data from before multi-master, or a clock without an origin). */
static uint32_t mmlOrigin(const char *s, size_t len) {
    if (mml.origin_index == NULL) {
        mml.origin_index = dictCreate(&mmlSdsSetType);
        mml.origins = zmalloc(sizeof(sds));
        mml.origins[0] = sdsempty();
        mml.origin_hash = zmalloc(sizeof(uint64_t));
        mml.origin_hash[0] = siphash((const uint8_t *)"", 0, mml_digest_seed);
        mml.norigins = 1;
        dictAdd(mml.origin_index, sdsempty(), (void *)(uintptr_t)0);
    }
    sds name = sdsnewlen(s, len);
    dictEntry *de = dictFind(mml.origin_index, name);
    if (de) {
        sdsfree(name);
        return (uint32_t)(uintptr_t)dictGetVal(de);
    }
    mml.origins = zrealloc(mml.origins, sizeof(sds) * (mml.norigins + 1));
    mml.origins[mml.norigins] = name;
    mml.origin_hash = zrealloc(mml.origin_hash, sizeof(uint64_t) * (mml.norigins + 1));
    mml.origin_hash[mml.norigins] = siphash((const uint8_t *)name, sdslen(name), mml_digest_seed);
    dictAdd(mml.origin_index, sdsdup(name), (void *)(uintptr_t)mml.norigins);
    return mml.norigins++;
}

static uint32_t mmlOwnOrigin(void) {
    return mmlOrigin(server.mm_origin_id, strlen(server.mm_origin_id));
}

/* The origin of a clock tie-break "<origin>:<replay-id>". A NULL tie-break has the empty origin. */
static uint32_t mmlTieBreakOrigin(const char *tie_break) {
    if (tie_break == NULL) return mmlOrigin("", 0);
    const char *colon = strchr(tie_break, ':');
    return mmlOrigin(tie_break, colon ? (size_t)(colon - tie_break) : strlen(tie_break));
}

static int mmlClockCmp(mmlClock a, mmlClock b) {
    if (a.ts != b.ts) return a.ts < b.ts ? -1 : 1;
    if (a.origin == b.origin) return 0;
    int c = strcmp(mml.origins[a.origin], mml.origins[b.origin]);
    return c < 0 ? -1 : (c > 0 ? 1 : 0);
}

/* ---------------------------------------------------------------------------------------------------------------- */

static inline void mmlIdLevel(const mmlId *id, uint32_t i, mmlLevel *l) {
    if (i == 0) {
        l->digit = id->digit;
        l->ts = id->ts;
        l->origin = id->origin;
    } else {
        *l = id->more[i - 1];
    }
}

static int mmlLevelCmp(const mmlLevel *a, const mmlLevel *b) {
    if (a->digit != b->digit) return a->digit < b->digit ? -1 : 1;
    return mmlClockCmp((mmlClock){a->ts, a->origin}, (mmlClock){b->ts, b->origin});
}

static int mmlIdCmp(const mmlId *a, const mmlId *b) {
    uint32_t n = a->depth < b->depth ? a->depth : b->depth;
    for (uint32_t i = 0; i <= n; i++) {
        mmlLevel la, lb;
        mmlIdLevel(a, i, &la);
        mmlIdLevel(b, i, &lb);
        int c = mmlLevelCmp(&la, &lb);
        if (c) return c;
    }
    if (a->depth == b->depth) return 0;
    return a->depth < b->depth ? -1 : 1;
}

static void mmlIdFree(mmlId *id) {
    zfree(id->more);
    id->more = NULL;
    id->depth = 0;
}

static void mmlIdCopy(mmlId *dst, const mmlId *src) {
    *dst = *src;
    dst->more = NULL;
    if (src->depth) {
        dst->more = zmalloc(sizeof(mmlLevel) * src->depth);
        memcpy(dst->more, src->more, sizeof(mmlLevel) * src->depth);
    }
}

/* The clock of the write that made an element: the clock of the last level of its ID. */
static mmlClock mmlIdClock(const mmlId *id) {
    if (id->depth == 0) return (mmlClock){id->ts, id->origin};
    const mmlLevel *l = &id->more[id->depth - 1];
    return (mmlClock){l->ts, l->origin};
}

static void mmlIdFromLevels(mmlId *id, const mmlLevel *levels, uint32_t n) {
    id->digit = levels[0].digit;
    id->ts = levels[0].ts;
    id->origin = levels[0].origin;
    id->depth = n - 1;
    id->more = NULL;
    id->vh = 0;
    if (n > 1) {
        id->more = zmalloc(sizeof(mmlLevel) * (n - 1));
        memcpy(id->more, levels + 1, sizeof(mmlLevel) * (n - 1));
    }
}

/* The key of an ID in the per-key tables (tombstones, set clocks, pending sets). Origins are local indexes. */
static sds mmlIdKey(const mmlId *id) {
    sds k = sdsnewlen(NULL, (size_t)(id->depth + 1) * (sizeof(uint64_t) * 2 + sizeof(uint32_t)));
    char *p = k;
    for (uint32_t i = 0; i <= id->depth; i++) {
        mmlLevel l;
        mmlIdLevel(id, i, &l);
        memcpy(p, &l.digit, sizeof(uint64_t));
        p += sizeof(uint64_t);
        memcpy(p, &l.ts, sizeof(uint64_t));
        p += sizeof(uint64_t);
        memcpy(p, &l.origin, sizeof(uint32_t));
        p += sizeof(uint32_t);
    }
    return k;
}

static int mmlIdFromKey(const sds k, mmlId *id) {
    size_t step = sizeof(uint64_t) * 2 + sizeof(uint32_t);
    size_t n = sdslen(k) / step;
    if (n == 0 || n * step != sdslen(k)) return C_ERR;
    mmlLevel *levels = zmalloc(sizeof(mmlLevel) * n);
    const char *p = k;
    for (size_t i = 0; i < n; i++) {
        memcpy(&levels[i].digit, p, sizeof(uint64_t));
        p += sizeof(uint64_t);
        memcpy(&levels[i].ts, p, sizeof(uint64_t));
        p += sizeof(uint64_t);
        memcpy(&levels[i].origin, p, sizeof(uint32_t));
        p += sizeof(uint32_t);
    }
    mmlIdFromLevels(id, levels, (uint32_t)n);
    zfree(levels);
    return C_OK;
}

/* Make n IDs in order, strictly between L and R (NULL: no bound). The new last level of each ID has clock c.
 * - only R: the IDs end MML_STEP below R (a push at the head)
 * - only L: the IDs start MML_STEP above L (a push at the tail)
 * - L and R: the IDs are spread in the gap
 * - no bound: the IDs start at MML_BASE
 * If the gap at a level is too small, the ID takes a prefix level and the IDs go one level deeper.
 * The digit of a new last level is in [2, MML_DIGIT_MAX], so a prefix can always go below it. */
static void mmlAlloc(const mmlId *L, const mmlId *R, long n, mmlClock c, mmlId *out) {
    mmlLevel *levels = NULL;
    uint32_t plen = 0, pcap = 0;
    int followL = L != NULL, followR = R != NULL;
    for (uint32_t d = 0;; d++) {
        mmlLevel ll = {0}, rl = {0};
        int hasL = followL && d <= L->depth;
        int hasR = followR && d <= R->depth;
        if (hasL) mmlIdLevel(L, d, &ll);
        if (hasR) mmlIdLevel(R, d, &rl);
        uint64_t lo = hasL ? (ll.digit >= MML_DIGIT_MAX ? UINT64_MAX : ll.digit + 1) : 2;
        if (lo < 2) lo = 2;
        uint64_t hi = hasR ? (rl.digit >= 1 ? rl.digit - 1 : 0) : MML_DIGIT_MAX;
        if (hi > MML_DIGIT_MAX) hi = MML_DIGIT_MAX;
        if (lo <= hi && hi - lo >= (uint64_t)n - 1) {
            uint64_t room = hi - lo + 1;
            uint64_t step = room / ((uint64_t)n + 1);
            if (step > MML_STEP && (hasL != hasR)) step = MML_STEP;
            if (plen + 1 > pcap) {
                pcap = plen + 1;
                levels = zrealloc(levels, sizeof(mmlLevel) * pcap);
            }
            for (long i = 0; i < n; i++) {
                uint64_t digit;
                if (!hasL && !hasR && room / MML_STEP > (uint64_t)n + (MML_BASE / MML_STEP) && lo <= MML_BASE)
                    digit = MML_BASE + (uint64_t)i * MML_STEP;
                else if (step == 0)
                    digit = hasL || !hasR ? lo + (uint64_t)i : hi - (uint64_t)(n - 1 - i);
                else if (!hasL && hasR)
                    digit = hi + 1 - step * (uint64_t)(n - i);
                else
                    digit = lo - 1 + step * (uint64_t)(i + 1);
                levels[plen] = (mmlLevel){digit, c.ts, c.origin};
                mmlIdFromLevels(&out[i], levels, plen + 1);
            }
            zfree(levels);
            return;
        }
        mmlLevel p;
        if (hasL) {
            p = ll;
            followR = hasR && ll.digit == rl.digit && ll.ts == rl.ts && ll.origin == rl.origin;
        } else if (hasR && rl.digit >= 1) {
            p = (mmlLevel){rl.digit - 1, c.ts, c.origin};
            followR = 0;
        } else if (hasR) {
            p = rl;
        } else {
            serverPanic("mm list: no room for %ld IDs", n);
        }
        if (!hasL) followL = 0;
        if (plen + 1 > pcap) {
            pcap = pcap ? pcap * 2 : 4;
            levels = zrealloc(levels, sizeof(mmlLevel) * pcap);
        }
        levels[plen++] = p;
    }
}

/* Text form of an ID in LISTOP: levels joined by '/'. A level is "<digit>" (clock of the operation),
 * "<digit>:b" (base clock of the operation) or "<digit>:<ts>:<origin>". */
static void mmlIdCatText(sds *s, const mmlId *id, mmlClock op, mmlClock base) {
    for (uint32_t i = 0; i <= id->depth; i++) {
        mmlLevel l;
        mmlIdLevel(id, i, &l);
        if (i) *s = sdscatlen(*s, "/", 1);
        if (l.ts == op.ts && l.origin == op.origin)
            *s = sdscatfmt(*s, "%U", (unsigned long long)l.digit);
        else if (l.ts == base.ts && l.origin == base.origin)
            *s = sdscatfmt(*s, "%U:b", (unsigned long long)l.digit);
        else
            *s = sdscatfmt(*s, "%U:%U:%S", (unsigned long long)l.digit, (unsigned long long)l.ts, mml.origins[l.origin]);
    }
}

static robj *mmlIdObject(const mmlId *id, mmlClock op, mmlClock base) {
    sds s = sdsempty();
    mmlIdCatText(&s, id, op, base);
    return createObject(OBJ_STRING, s);
}

static int mmlParseU64(const char *s, size_t len, uint64_t *v) {
    unsigned long long x;
    if (len == 0 || len > 20 || string2ull(s, len, &x) == 0) return C_ERR;
    *v = (uint64_t)x;
    return C_OK;
}

static int mmlIdParse(const char *s, size_t len, mmlClock op, mmlClock base, mmlId *out) {
    mmlLevel stack[8];
    mmlLevel *levels = stack;
    uint32_t n = 0, cap = 8;
    const char *end = s + len;
    while (s <= end) {
        const char *slash = memchr(s, '/', end - s);
        const char *lend = slash ? slash : end;
        const char *c1 = memchr(s, ':', lend - s);
        mmlLevel l;
        if (mmlParseU64(s, (c1 ? c1 : lend) - s, &l.digit) != C_OK) goto err;
        if (c1 == NULL) {
            l.ts = op.ts;
            l.origin = op.origin;
        } else if (lend - c1 == 2 && c1[1] == 'b') {
            l.ts = base.ts;
            l.origin = base.origin;
        } else {
            const char *c2 = memchr(c1 + 1, ':', lend - c1 - 1);
            if (c2 == NULL || mmlParseU64(c1 + 1, c2 - c1 - 1, &l.ts) != C_OK) goto err;
            l.origin = mmlOrigin(c2 + 1, lend - c2 - 1);
        }
        if (n == cap) {
            cap *= 2;
            if (levels == stack) {
                levels = zmalloc(sizeof(mmlLevel) * cap);
                memcpy(levels, stack, sizeof(stack));
            } else {
                levels = zrealloc(levels, sizeof(mmlLevel) * cap);
            }
        }
        levels[n++] = l;
        if (slash == NULL) break;
        s = slash + 1;
    }
    if (n == 0) goto err;
    mmlIdFromLevels(out, levels, n);
    if (levels != stack) zfree(levels);
    return C_OK;
err:
    if (levels != stack) zfree(levels);
    return C_ERR;
}

/* ---------------------------------------------------------------------------------------------------------------- */

static void mmlChunkId(const mmListState *st, const mmlChunk *ch, uint32_t off, mmlId *out) {
    if (ch->base) {
        out->digit = MML_BASE + (ch->first + off) * MML_STEP;
        out->ts = st->base.ts;
        out->origin = st->base.origin;
        out->depth = 0;
        out->more = NULL;
        out->vh = 0;
    } else {
        *out = ch->ids[off];
    }
}

/* The content digest of a list state: a term of the key in the digest of the node (replicationMMDigestToggle()) and in
 * the epoch digest (mmEpochToggleComposed()), so that two nodes that processed the same frames but have other elements
 * in a list see a divergence.
 * - dexp: XOR of mmlExpHash() of each element without a base ID: its ID and the hash of its value (vh).
 * - dbase: XOR of mmlBaseF(i) ^ mmlBaseF(i + 1) of each base ID i in the list. A run of base IDs [a, b) gives
 *   mmlBaseF(a) ^ mmlBaseF(b), so a list with only the base IDs [0, len) gives mmlBaseF(0) ^ mmlBaseF(len) in O(1).
 * - dval: XOR of the entries of bvals: for each base ID i with a value that LSET changed, mmlBaseValF(i, value) ^
 *   mmlBaseValF(i, value of the write of the full key). All nodes with the same base clock have the same base values.
 * A list with only the base IDs [0, len) and the values of the write of the full key has the term 0, as a list without a state (a node makes the state at the first
 * list write, which can be on one node only, for example a write that changed nothing). In the digest of the node a key
 * with a TTL has the term 0, as in mm_content.c: each node expires keys at its own time. The epoch digest has the term
 * of a key with a TTL too, up to its expire clock. Else the term is a hash of the key, the length, dbase,
 * dexp and dval. mmlMix() is the finalizer of MurmurHash3. */
static uint64_t mmlMix(uint64_t x) {
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    x *= 0xc4ceb93fe53ec5d3ULL;
    x ^= x >> 33;
    return x;
}

static uint64_t mmlBaseF(uint64_t i) {
    return mmlMix(i + 0x9e3779b97f4a7c15ULL);
}

static uint64_t mmlIdHash(const mmlId *id) {
    uint64_t h = 0x6a09e667f3bcc909ULL;
    for (uint32_t i = 0; i <= id->depth; i++) {
        mmlLevel l;
        mmlIdLevel(id, i, &l);
        h = mmlMix(h ^ l.digit);
        h = mmlMix(h ^ l.ts);
        h = mmlMix(h ^ mml.origin_hash[l.origin]);
    }
    return h;
}

static uint64_t mmlExpHash(const mmlId *id) {
    return mmlMix(mmlIdHash(id) ^ mmlMix(id->vh ^ 0xbb67ae8584caa73bULL));
}

static uint64_t mmlBaseValF(uint64_t i, uint64_t vh) {
    return mmlMix(mmlBaseF(i) ^ mmlMix(vh ^ 0x3c6ef372fe94f82bULL));
}

static uint64_t mmlValueHash(robj *v) {
    if (v->encoding == OBJ_ENCODING_INT) {
        char buf[LONG_STR_SIZE];
        int len = ll2string(buf, sizeof(buf), (long)objectGetVal(v));
        return siphash((const uint8_t *)buf, len, mml_digest_seed);
    }
    return siphash((const uint8_t *)objectGetVal(v), sdslen(objectGetVal(v)), mml_digest_seed);
}

/* 1 if id is a base ID of st: one level with the base clock and a base digit. */
static int mmlIdIsBase(const mmListState *st, const mmlId *id) {
    return id->depth == 0 && id->ts == st->base.ts && id->origin == st->base.origin && id->digit >= MML_BASE &&
           (id->digit - MML_BASE) % MML_STEP == 0;
}

/* 1 if the element at offset off of chunk ch has a base ID. *i is its base index. */
static int mmlBaseIndex(const mmListState *st, const mmlChunk *ch, uint32_t off, uint64_t *i) {
    if (ch->base) {
        *i = ch->first + off;
        return 1;
    }
    if (!mmlIdIsBase(st, &ch->ids[off])) return 0;
    *i = (ch->ids[off].digit - MML_BASE) / MML_STEP;
    return 1;
}

static sds mmlBaseValKey(uint64_t i) {
    uint64_t be = htonu64(i);
    return sdsnewlen(&be, sizeof(be));
}

/* Add or remove the element at offset off of chunk ch in the content digest of st. */
static void mmlDigestFlip(mmListState *st, const mmlChunk *ch, uint32_t off) {
    uint64_t i;
    if (mmlBaseIndex(st, ch, off, &i))
        st->dbase ^= mmlBaseF(i) ^ mmlBaseF(i + 1);
    else
        st->dexp ^= mmlExpHash(&ch->ids[off]);
}

/* The element at offset off of chunk ch goes: remove it from the content digest, with the change of its base value. */
static void mmlElemRemoved(mmListState *st, const mmlChunk *ch, uint32_t off) {
    mmlDigestFlip(st, ch, off);
    uint64_t i;
    if (st->bvals == NULL || dictSize(st->bvals) == 0 || !mmlBaseIndex(st, ch, off, &i)) return;
    sds k = mmlBaseValKey(i);
    dictEntry *de = dictFind(st->bvals, k);
    if (de) {
        st->dval ^= dictGetUnsignedIntegerVal(de);
        dictDelete(st->bvals, k);
    }
    sdsfree(k);
}

/* Compute dbase, dexp and dval of st again from its sequence and its base values. */
static void mmlDigestRecalc(mmListState *st) {
    st->dbase = 0;
    st->dexp = 0;
    st->dval = 0;
    if (st->bvals) {
        dictIterator *di = dictGetIterator(st->bvals);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) st->dval ^= dictGetUnsignedIntegerVal(de);
        dictReleaseIterator(di);
    }
    for (size_t k = 0; k < st->nchunks; k++) {
        const mmlChunk *ch = &st->chunks[k];
        if (ch->base) {
            st->dbase ^= mmlBaseF(ch->first) ^ mmlBaseF(ch->first + ch->count);
            continue;
        }
        for (uint32_t off = 0; off < ch->count; off++) mmlDigestFlip(st, ch, off);
    }
}

static int mmlKeyHasExpire(const mmListState *st) {
    if (sdslen(st->mk) <= sizeof(uint64_t)) return 0;
    uint64_t dbid_be;
    memcpy(&dbid_be, st->mk, sizeof(dbid_be));
    uint64_t dbid = ntohu64(dbid_be);
    if (dbid >= (uint64_t)server.dbnum || server.db[dbid] == NULL) return 0;
    sds name = sdsnewlen(st->mk + sizeof(uint64_t), sdslen(st->mk) - sizeof(uint64_t));
    robj *o = dbFind(server.db[dbid], name);
    sdsfree(name);
    return o && objectGetExpire(o) != -1;
}

/* The content term of st without the TTL rule: the term in the epoch digest. */
static uint64_t mmlEpochTerm(const mmListState *st) {
    if (st->dexp == 0 && st->dval == 0 && st->dbase == (mmlBaseF(0) ^ mmlBaseF(st->len))) return 0;
    uint64_t parts[5];
    parts[0] = htonu64(siphash((const uint8_t *)st->mk, sdslen(st->mk), mml_digest_seed));
    parts[1] = htonu64((uint64_t)st->len);
    parts[2] = htonu64(st->dbase);
    parts[3] = htonu64(st->dexp);
    parts[4] = htonu64(st->dval);
    return siphash((const uint8_t *)parts, sizeof(parts), mml_digest_seed);
}

/* The term of st in the digest of the node: its epoch term (e), 0 for a key with a TTL. */
static uint64_t mmlDigestTerm(const mmListState *st, uint64_t e) {
    return e && mmlKeyHasExpire(st) ? 0 : e;
}

/* Put the current terms of st in the digest of the node and in the epoch digest, in place of its old terms. A state
 * that is not in the table (a peer state of a merge) has no term. */
static void mmlDigestSync(mmListState *st) {
    if (st->mk == NULL) return;
    uint64_t e = mmlEpochTerm(st);
    uint64_t t = mmlDigestTerm(st, e);
    if (t != st->dterm) {
        replicationMMDigestToggle(st->mk, st->dterm ^ t);
        st->dterm = t;
    }
    if (e != st->eterm) {
        mmEpochToggleComposed(st->mk, sdslen(st->mk), st->eterm ^ e);
        st->eterm = e;
    }
}

/* The list term of the key mk (an sds composed key) in the epoch digest, also with a TTL, 0 if it has no list state. */
uint64_t mmListKeyTerm(const char *mk) {
    if (mml.states == NULL) return 0;
    dictEntry *de = dictFind(mml.states, mk);
    mmListState *st = de ? dictGetVal(de) : NULL;
    return st ? st->eterm : 0;
}

/* Call fn for the key and the epoch term of each list state with a term in the epoch digest. */
void mmListForEachTerm(void (*fn)(const char *mk, size_t len, uint64_t term)) {
    if (mml.states == NULL) return;
    dictIterator *di = dictGetIterator(mml.states);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmListState *st = dictGetVal(de);
        if (st->eterm && st->mk) fn(st->mk, sdslen(st->mk), st->eterm);
    }
    dictReleaseIterator(di);
}

/* After the digest of the node was set to 0 (replicationMMDigestToggle() of all keys again): add the terms of each list.
 * The caller stops the changes of the epoch digest (mmEpochPause()): its epoch terms come back with the same values. */
void mmListDigestRecompute(void) {
    if (mml.states == NULL) return;
    dictIterator *di = dictGetIterator(mml.states);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmListState *st = dictGetVal(de);
        st->dterm = 0;
        st->eterm = 0;
        mmlDigestSync(st);
    }
    dictReleaseIterator(di);
}

static void mmlChunkFree(mmlChunk *ch) {
    if (ch->base) return;
    for (uint32_t i = 0; i < ch->count; i++) mmlIdFree(&ch->ids[i]);
    mml.explicit_ids -= ch->count;
    zfree(ch->ids);
    ch->ids = NULL;
}

static mmlChunk *mmlChunkInsert(mmListState *st, size_t k) {
    if (st->nchunks == st->cap) {
        st->cap = st->cap ? st->cap * 2 : 4;
        st->chunks = zrealloc(st->chunks, sizeof(mmlChunk) * st->cap);
    }
    memmove(&st->chunks[k + 1], &st->chunks[k], sizeof(mmlChunk) * (st->nchunks - k));
    st->nchunks++;
    st->fen_ok = 0;
    memset(&st->chunks[k], 0, sizeof(mmlChunk));
    return &st->chunks[k];
}

static void mmlChunkRemove(mmListState *st, size_t k) {
    memmove(&st->chunks[k], &st->chunks[k + 1], sizeof(mmlChunk) * (st->nchunks - k - 1));
    st->nchunks--;
    st->fen_ok = 0;
}

static void mmlChunkMakeExplicit(mmlChunk *ch) {
    ch->base = 0;
    ch->count = 0;
    ch->first = 0;
    ch->ids = zmalloc(sizeof(mmlId) * MML_CHUNK);
}

/* The index of the chunk positions: a Fenwick tree over the chunk counts. A change of the chunk array makes it invalid,
 * and the next lookup builds it again. A change of the count of one chunk updates it (mmlFenAdd()). */
static void mmlFenBuild(mmListState *st) {
    size_t n = st->nchunks;
    if (st->fen_cap < n + 1) {
        st->fen_cap = (n + 1) * 2;
        st->fen = zrealloc(st->fen, sizeof(size_t) * st->fen_cap);
    }
    st->fen[0] = 0;
    for (size_t i = 1; i <= n; i++) st->fen[i] = st->chunks[i - 1].count;
    for (size_t i = 1; i <= n; i++) {
        size_t j = i + (i & (~i + 1));
        if (j <= n) st->fen[j] += st->fen[i];
    }
    st->fen_ok = 1;
}

static void mmlFenAdd(mmListState *st, size_t k, long delta) {
    if (!st->fen_ok) return;
    for (size_t i = k + 1; i <= st->nchunks; i += i & (~i + 1)) st->fen[i] += delta;
}

/* The chunk that holds index idx, and the offset in it. idx == len gives the end of the last chunk. */
static size_t mmlLocate(const mmListState *cst, size_t idx, uint32_t *off) {
    mmListState *st = (mmListState *)cst;
    size_t n = st->nchunks;
    if (idx >= st->len) {
        *off = st->chunks[n - 1].count;
        return n - 1;
    }
    if (!st->fen_ok) mmlFenBuild(st);
    size_t pos = 0, step = 1;
    while (step * 2 <= n) step *= 2;
    for (; step; step /= 2) {
        if (pos + step <= n && st->fen[pos + step] <= idx) {
            pos += step;
            idx -= st->fen[pos];
        }
    }
    *off = (uint32_t)idx;
    return pos;
}

static size_t mmlChunkStart(const mmListState *cst, size_t k) {
    mmListState *st = (mmListState *)cst;
    if (!st->fen_ok) mmlFenBuild(st);
    size_t sum = 0;
    for (size_t i = k; i > 0; i -= i & (~i + 1)) sum += st->fen[i];
    return sum;
}

static void mmlIdAt(const mmListState *st, size_t idx, mmlId *out) {
    uint32_t off;
    size_t k = mmlLocate(st, idx, &off);
    mmlChunkId(st, &st->chunks[k], off, out);
}

/* Return 1 if id is in the sequence. *idx is its index, or the index where it goes. */
static int mmlFind(const mmListState *st, const mmlId *id, size_t *idx) {
    if (st->nchunks == 0) {
        *idx = 0;
        return 0;
    }
    mmlId t;
    size_t lo = 0, hi = st->nchunks;
    while (hi - lo > 1) {
        size_t mid = (lo + hi) / 2;
        mmlChunkId(st, &st->chunks[mid], 0, &t);
        if (mmlIdCmp(&t, id) <= 0)
            lo = mid;
        else
            hi = mid;
    }
    const mmlChunk *ch = &st->chunks[lo];
    uint32_t a = 0, b = ch->count;
    while (a < b) {
        uint32_t m = (a + b) / 2;
        mmlChunkId(st, ch, m, &t);
        if (mmlIdCmp(&t, id) < 0)
            a = m + 1;
        else
            b = m;
    }
    *idx = mmlChunkStart(st, lo) + a;
    if (a < ch->count) {
        mmlChunkId(st, ch, a, &t);
        return mmlIdCmp(&t, id) == 0;
    }
    return 0;
}

static void mmlBoundsAdd(mmListState *st, const mmlId *id) {
    if (!st->has_bounds) {
        mmlIdCopy(&st->lo, id);
        mmlIdCopy(&st->hi, id);
        st->has_bounds = 1;
        return;
    }
    if (mmlIdCmp(id, &st->lo) < 0) {
        mmlIdFree(&st->lo);
        mmlIdCopy(&st->lo, id);
    }
    if (mmlIdCmp(id, &st->hi) > 0) {
        mmlIdFree(&st->hi);
        mmlIdCopy(&st->hi, id);
    }
}

/* Insert a copy of id at index idx of the sequence. vh is the hash of the value of the new element. */
static void mmlInsertAt(mmListState *st, size_t idx, const mmlId *id, uint64_t vh) {
    mmlId nid;
    mmlIdCopy(&nid, id);
    nid.vh = vh;
    uint64_t eh = mmlExpHash(&nid);
    mmlChunk *ch;
    if (st->nchunks == 0) {
        ch = mmlChunkInsert(st, 0);
        mmlChunkMakeExplicit(ch);
        ch->ids[ch->count++] = nid;
        goto done;
    }
    uint32_t off;
    size_t k = mmlLocate(st, idx, &off);
    ch = &st->chunks[k];
    if (ch->base) {
        if (off == 0 && k > 0 && !st->chunks[k - 1].base && st->chunks[k - 1].count < MML_CHUNK) {
            k--;
            off = st->chunks[k].count;
        } else if (off == ch->count && k + 1 < st->nchunks && !st->chunks[k + 1].base && st->chunks[k + 1].count < MML_CHUNK) {
            k++;
            off = 0;
        } else {
            size_t at = k;
            if (off == ch->count) {
                at = k + 1;
            } else if (off > 0) {
                uint64_t first = ch->first;
                uint32_t count = ch->count;
                ch->count = off;
                mmlChunk *right = mmlChunkInsert(st, k + 1);
                right->base = 1;
                right->first = first + off;
                right->count = count - off;
                at = k + 1;
            }
            ch = mmlChunkInsert(st, at);
            mmlChunkMakeExplicit(ch);
            ch->ids[ch->count++] = nid;
            goto done;
        }
        ch = &st->chunks[k];
    }
    if (ch->count == MML_CHUNK) {
        uint32_t half = MML_CHUNK / 2;
        mmlChunk *right = mmlChunkInsert(st, k + 1);
        mmlChunkMakeExplicit(right);
        ch = &st->chunks[k];
        memcpy(right->ids, ch->ids + half, sizeof(mmlId) * (ch->count - half));
        right->count = ch->count - half;
        ch->count = half;
        if (off > half) {
            k++;
            off -= half;
        }
        ch = &st->chunks[k];
    }
    memmove(&ch->ids[off + 1], &ch->ids[off], sizeof(mmlId) * (ch->count - off));
    ch->ids[off] = nid;
    ch->count++;
    mmlFenAdd(st, k, 1);
done:
    st->len++;
    mml.explicit_ids++;
    mmlBoundsAdd(st, id);
    st->dexp ^= eh;
    mmlDigestSync(st);
}

/* The element at index idx changed its value from the hash old_vh to new_vh. An inserted ID keeps the hash of its value
 * (old_vh is not used). A base ID keeps the change against the value of the write of the full key, and no entry when
 * the value is back. */
static void mmlValueChanged(mmListState *st, size_t idx, uint64_t old_vh, uint64_t new_vh) {
    uint32_t off;
    mmlChunk *ch = &st->chunks[mmlLocate(st, idx, &off)];
    uint64_t i;
    if (!mmlBaseIndex(st, ch, off, &i)) {
        st->dexp ^= mmlExpHash(&ch->ids[off]);
        ch->ids[off].vh = new_vh;
        st->dexp ^= mmlExpHash(&ch->ids[off]);
        mmlDigestSync(st);
        return;
    }
    uint64_t delta = mmlBaseValF(i, old_vh) ^ mmlBaseValF(i, new_vh);
    if (delta == 0) return;
    st->dval ^= delta;
    if (st->bvals == NULL) st->bvals = dictCreate(&mmlSdsSetType);
    sds k = mmlBaseValKey(i);
    dictEntry *de = dictFind(st->bvals, k);
    if (de == NULL) {
        de = dictAddRaw(st->bvals, k, NULL);
        dictSetUnsignedIntegerVal(de, delta);
    } else {
        uint64_t c = dictGetUnsignedIntegerVal(de) ^ delta;
        if (c)
            dictSetUnsignedIntegerVal(de, c);
        else
            dictDelete(st->bvals, k);
        sdsfree(k);
    }
    mmlDigestSync(st);
}

/* 1 if the element at index idx has a base ID: a value change then needs the hash of the old value. */
static int mmlIsBaseAt(mmListState *st, size_t idx) {
    uint32_t off;
    mmlChunk *ch = &st->chunks[mmlLocate(st, idx, &off)];
    uint64_t i;
    return mmlBaseIndex(st, ch, off, &i);
}

static void mmlDeleteAt(mmListState *st, size_t idx) {
    uint32_t off;
    size_t k = mmlLocate(st, idx, &off);
    mmlChunk *ch = &st->chunks[k];
    mmlElemRemoved(st, ch, off);
    if (ch->base) {
        if (off == 0) {
            ch->first++;
            ch->count--;
        } else if (off == ch->count - 1) {
            ch->count--;
        } else {
            uint64_t first = ch->first;
            uint32_t count = ch->count;
            ch->count = off;
            mmlChunk *right = mmlChunkInsert(st, k + 1);
            right->base = 1;
            right->first = first + off + 1;
            right->count = count - off - 1;
            ch = &st->chunks[k];
        }
    } else {
        mmlIdFree(&ch->ids[off]);
        memmove(&ch->ids[off], &ch->ids[off + 1], sizeof(mmlId) * (ch->count - off - 1));
        ch->count--;
        mml.explicit_ids--;
    }
    mmlFenAdd(st, k, -1);
    if (ch->count == 0) {
        if (!ch->base) zfree(ch->ids);
        mmlChunkRemove(st, k);
    }
    st->len--;
    mmlDigestSync(st);
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* A list state with tombstones, set clocks and pending sets that the GC scans in steps (mmlGcBigStep()). paused is the
 * table whose automatic shrink the scan stopped: a shrink between two steps can skip entries. */
typedef struct mmlGcBig {
    sds mk;
    mmListState *st;
    int phase;
    unsigned long cursor;
    dict *paused;
    int resumed;
} mmlGcBig;

/* The tables of st go away (gone 0: a clear; gone 1: st is freed): the scan in steps of st does not use them. */
static void mmlGcBigForget(mmListState *st, int gone) {
    mmlGcBig *bk = st->gc_big;
    if (bk == NULL) return;
    bk->paused = NULL;
    if (gone) {
        bk->st = NULL;
        st->gc_big = NULL;
    }
}

/* An entry with clock ts goes into a table of st: the lower bound of the clocks of the GC (and of its scan) follows. */
static void mmlGcLower(mmListState *st, uint64_t ts) {
    if (ts < st->gc_low) st->gc_low = ts;
    if (ts < st->gc_seen) st->gc_seen = ts;
}

typedef struct mmlChunkArray {
    mmlChunk *chunks;
    size_t nchunks;
} mmlChunkArray;

/* Free the IDs and the array of n chunks without a change of the counters: only memory. */
static void mmlChunksRelease(mmlChunk *chunks, size_t n) {
    for (size_t k = 0; k < n; k++) {
        mmlChunk *ch = &chunks[k];
        if (ch->base) continue;
        for (uint32_t i = 0; i < ch->count; i++) mmlIdFree(&ch->ids[i]);
        zfree(ch->ids);
    }
    zfree(chunks);
}

/* Free the IDs of a chunk array that a list state left (mmlStateClear()), in the lazy free thread. */
static void mmlChunkArrayFree(void *ptr) {
    mmlChunkArray *a = ptr;
    mmlChunksRelease(a->chunks, a->nchunks);
    zfree(a);
}

/* Free the ID chunks of st. With lazy, the lazy free thread frees them if they are many (freeMemAsync(), the effort is
 * the count of chunks of explicit IDs). Return 1 if it does. */
static int mmlStateChunksFree(mmListState *st, int lazy) {
    size_t ids = 0, allocs = 0;
    for (size_t k = 0; k < st->nchunks; k++) {
        if (st->chunks[k].base) continue;
        ids += st->chunks[k].count;
        allocs++;
    }
    if (lazy && allocs) {
        mml.explicit_ids -= ids;
        mmlChunkArray *a = zmalloc(sizeof(*a));
        a->chunks = st->chunks;
        a->nchunks = st->nchunks;
        return freeMemAsync(mmlChunkArrayFree, a, allocs);
    }
    for (size_t k = 0; k < st->nchunks; k++) mmlChunkFree(&st->chunks[k]);
    zfree(st->chunks);
    return 0;
}

/* Remove all IDs, tombstones, set clocks and pending sets of st. With lazy (the lazyfree-lazy-* rule of the write that
 * removed or replaced the list, or the GC), large ID chunks, LSET value tables, tombstone tables, set clock tables and
 * pending set tables go to the lazy free thread: their entries hold only memory. */
static void mmlStateClear(mmListState *st, int lazy) {
    if (mmlStateChunksFree(st, lazy)) mml.gc_lazy_frees++;
    st->chunks = NULL;
    st->nchunks = st->cap = st->len = 0;
    st->fen_ok = 0;
    st->dbase = 0;
    st->dexp = 0;
    st->dval = 0;
    if (st->bvals) {
        if (!lazy)
            dictRelease(st->bvals);
        else if (freeDictAsync(st->bvals))
            mml.gc_lazy_frees++;
        st->bvals = NULL;
    }
    mmlDigestSync(st);
    if (st->has_bounds) {
        mmlIdFree(&st->lo);
        mmlIdFree(&st->hi);
        st->has_bounds = 0;
    }
    mmlGcBigForget(st, 0);
    if (st->tombs) {
        mml.tombstones -= dictSize(st->tombs);
        if (!lazy)
            dictRelease(st->tombs);
        else if (freeDictAsync(st->tombs))
            mml.gc_lazy_frees++;
        st->tombs = NULL;
    }
    if (st->sets) {
        if (!lazy)
            dictRelease(st->sets);
        else if (freeDictAsync(st->sets))
            mml.gc_lazy_frees++;
        st->sets = NULL;
    }
    if (st->psets) {
        if (!lazy)
            dictRelease(st->psets);
        else if (freeDictAsync(st->psets))
            mml.gc_lazy_frees++;
        st->psets = NULL;
    }
    st->gen = ++mml.gen;
}

static void mmlStateFree(mmListState *st) {
    if (st == NULL) return;
    mmlStateClear(st, 1);
    mmlGcBigForget(st, 1);
    sdsfree(st->mk);
    zfree(st->fen);
    zfree(st);
}

/* Free st and its tables without a change of the counters and the digests of the node: only memory, so the lazy free
 * thread can run it (mmListClear()). The scan in steps of st is gone before (mmlGcBigClear()). */
static void mmlStateMemFree(mmListState *st) {
    mmlChunksRelease(st->chunks, st->nchunks);
    if (st->bvals) dictRelease(st->bvals);
    if (st->tombs) dictRelease(st->tombs);
    if (st->sets) dictRelease(st->sets);
    if (st->psets) dictRelease(st->psets);
    if (st->has_bounds) {
        mmlIdFree(&st->lo);
        mmlIdFree(&st->hi);
    }
    sdsfree(st->mk);
    zfree(st->fen);
    zfree(st);
}

static void mmlStateMemEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    mmlStateMemFree(dictGetVal(de));
    zfree(de);
}

static dictType mmlStateMemDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmlStateMemEntryFree,
};

/* Make the sequence of a list of len elements with base IDs. lazy: as mmlStateClear(). */
static void mmlStateSetBase(mmListState *st, size_t len, int lazy) {
    mmlStateClear(st, lazy);
    st->native = st->evicted = st->removed = st->unknown = 0;
    size_t first = 0;
    while (first < len) {
        size_t count = len - first > (1UL << 30) ? (1UL << 30) : len - first;
        mmlChunk *ch = mmlChunkInsert(st, st->nchunks);
        ch->base = 1;
        ch->first = first;
        ch->count = (uint32_t)count;
        first += count;
    }
    st->len = len;
    st->dbase = mmlBaseF(0) ^ mmlBaseF(len);
    mmlDigestSync(st);
}

/* The list of st is gone, and its state must not say more than that: no elements, set clocks and base values. The base
 * clock, the tombstones and the pending sets stay. The bounds take the first and the last ID of the list, so a later
 * push on this node gets IDs outside of the elements that the other nodes still have. lazy: as mmlStateClear(). */
static void mmlStateRemoveElements(mmListState *st, int lazy) {
    if (st->len) {
        mmlId id;
        mmlIdAt(st, 0, &id);
        mmlBoundsAdd(st, &id);
        mmlIdAt(st, st->len - 1, &id);
        mmlBoundsAdd(st, &id);
    }
    int has_bounds = st->has_bounds;
    dict *tombs = st->tombs, *psets = st->psets;
    st->has_bounds = 0;
    st->tombs = st->psets = NULL;
    mmlStateClear(st, lazy);
    st->has_bounds = has_bounds;
    st->tombs = tombs;
    st->psets = psets;
    st->gc_low = 0;
}

/* The key name with its db, as the MVCC tables use it. keyobj can be an object on the stack (RDB load). */
static sds mmlComposeKey(int dbid, robj *keyobj) {
    uint64_t dbid_be = htonu64((uint64_t)(uint32_t)dbid);
    char llbuf[LONG_STR_SIZE];
    const char *name = llbuf;
    size_t name_len;
    if (keyobj->encoding == OBJ_ENCODING_INT) {
        name_len = ll2string(llbuf, sizeof(llbuf), (long long)objectGetVal(keyobj));
    } else {
        name = objectGetVal(keyobj);
        name_len = sdslen((sds)name);
    }
    sds key = sdsnewlen(NULL, sizeof(dbid_be) + name_len);
    memcpy(key, &dbid_be, sizeof(dbid_be));
    memcpy(key + sizeof(dbid_be), name, name_len);
    return key;
}

static int mmlComposedDb(const char *mk, size_t len) {
    uint64_t dbid_be;
    if (len < sizeof(dbid_be)) return -1;
    memcpy(&dbid_be, mk, sizeof(dbid_be));
    return (int)ntohu64(dbid_be);
}

static mmListState *mmlFindState(sds mk) {
    mmSnapBeforeAccess(MM_SNAP_LISTS, mk);
    if (mml.states == NULL) return NULL;
    dictEntry *de = dictFind(mml.states, mk);
    return de ? dictGetVal(de) : NULL;
}

/* The state of a key. create 1: a missing state is made with base IDs for the current list. create 2: a missing state
 * is made with no elements. The base clock of a new state is the clock of the last write of the full key (the key clock,
 * or a newer flush): a key without a state had no list writes since then. A list that this node lost without a delete
 * (replicationMMKeyIsPartial()) gets the state of an evicted list without a base clock: the other nodes have it. */
static mmListState *mmlStateGet(int dbid, robj *keyobj, int create, sds *mkp) {
    sds mk = mmlComposeKey(dbid, keyobj);
    mmListState *st = mmlFindState(mk);
    if (st || !create) {
        if (mkp)
            *mkp = mk;
        else
            sdsfree(mk);
        return st;
    }
    if (mml.states == NULL) mml.states = dictCreate(&mmlStateDictType);
    server.mm_list_tracking = 1;
    st = zcalloc(sizeof(*st));
    st->mk = sdsdup(mk);
    const char *tie_break = NULL;
    mvccTieBuf tie_buf;
    serverDb *db = createDatabaseIfNeeded(dbid);
    robj *o = create == 1 ? dbFind(db, objectGetVal(keyobj)) : NULL;
    st->evicted = o == NULL && replicationMMKeyIsPartial(dbid, keyobj);
    uint64_t reset = st->evicted ? 0 : replicationMMKeyResetClock(dbid, keyobj, &tie_break, &tie_buf);
    st->base = (mmlClock){reset, mmlTieBreakOrigin(reset ? tie_break : NULL)};
    st->gen = ++mml.gen;
    if (o && o->type == OBJ_LIST) mmlStateSetBase(st, listTypeLength(o), 1);
    dictAdd(mml.states, sdsdup(mk), st);
    if (mkp)
        *mkp = mk;
    else
        sdsfree(mk);
    return st;
}

static void mmlPendingAdd(sds mk) {
    if (mml.pending == NULL) mml.pending = dictCreate(&mmlSdsSetType);
    if (dictFind(mml.pending, mk) == NULL) dictAdd(mml.pending, sdsdup(mk), NULL);
    server.mm_unit_work = 1;
}

/* The write that st waits for has the clock base. A removed list was deleted: nothing older than the delete stays. */
static void mmlStateBaseKnown(mmListState *st, mmlClock base) {
    if (st->removed) mmlStateSetBase(st, 0, st->removed == 1);
    st->base = base;
    st->pending = 0;
    st->floor = 0;
}

static void mmlResolve(sds mk, mmListState *st, mmlClock base) {
    mmlStateBaseKnown(st, base);
    if (mml.pending) dictDelete(mml.pending, mk);
}

/* This node removed the list of st, and that is no delete: the other nodes keep it. The base clock does not change, so
 * a merge brings the elements back (mmListMerge()). The state goes to the AOF and to the replicas at the end of the
 * execution unit (mmListUnitEnd()), after the DEL that they get for the key. */
static void mmlLocalRemoved(sds mk, mmListState *st) {
    st->evicted = 1;
    st->pending = st->removed = 0;
    st->floor = 0;
    if ((server.active_replica && server.multi_master) || server.mm_mute)
        mmlPendingAdd(mk);
    else if (mml.pending)
        dictDelete(mml.pending, mk);
}

/* This node removed elements of a list, or all of them, and the peers keep them (replicationMMElemsRemovedHere()). The list
 * can then lack elements of the write of the full key, as a removed list that got a new push: a merge brings them back. */
void mmListElemsRemovedHere(int dbid, robj *key) {
    sds mk = NULL;
    robj *o = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(key));
    mmListState *st = mmlStateGet(dbid, key, o && o->type == OBJ_LIST, &mk);
    if (st && !st->pending && (o == NULL || o->type == OBJ_LIST)) {
        size_t len = o ? listTypeLength(o) : 0;
        if (st->len != len) mmlStateSetBase(st, len, 1);
        mmlLocalRemoved(mk, st);
    }
    sdsfree(mk);
}

/* The lists that this execution unit removed until now, without a clock: the removes do not go to the other nodes (a
 * script after server.set_repl(), a module that deletes a key and does not replicate it). */
void mmListLocalDeletes(void) {
    if (mml.pending == NULL || dictSize(mml.pending) == 0) return;
    dictIterator *di = dictGetSafeIterator(mml.pending);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmListState *st = mmlFindState(dictGetKey(de));
        if (st && st->pending && st->removed) mmlLocalRemoved(dictGetKey(de), st);
    }
    dictReleaseIterator(di);
}

/* Set the base clock of each key whose list was written as a full key and has no base clock yet. A key that an expire
 * removed gets its expire time. announce: the base clock goes to the AOF and to the replicas (MVCCSTATE LISTBASE), and so
 * does the state of each list that this node removed without a delete (MVCCSTATE LIST). */
static void mmlResolveAll(mmlClock base, int announce) {
    if (mml.pending == NULL || dictSize(mml.pending) == 0) return;
    dictIterator *di = dictGetSafeIterator(mml.pending);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds mk = dictGetKey(de);
        mmListState *st = mmlFindState(mk);
        if (st == NULL) {
            dictDelete(mml.pending, mk);
            continue;
        }
        if (!st->pending) {
            if (!announce) continue;
            st->announce = 1;
            replicationMMListLocalRemoved(mk, sdslen(mk));
            dictDelete(mml.pending, mk);
            continue;
        }
        mmlClock b = base;
        if (st->floor) b = (mmlClock){st->floor, mmlOrigin("", 0)};
        mmlStateBaseKnown(st, b);
        if (announce) replicationMMListBaseResolved(mk, sdslen(mk), b.ts, mml.origins[b.origin]);
        dictDelete(mml.pending, mk);
    }
    dictReleaseIterator(di);
}

void mmListAlsoPropagated(uint64_t ts) {
    if (mml.pending == NULL || dictSize(mml.pending) == 0) return;
    mmlResolveAll((mmlClock){ts, mmlOwnOrigin()}, 0);
}

void mmListResolvePending(uint64_t ts, const char *tie_break) {
    if (mml.pending == NULL || dictSize(mml.pending) == 0) return;
    mmlResolveAll((mmlClock){ts, mmlTieBreakOrigin(tie_break)}, 0);
}

/* A pending replayed write of another key runs inside a write (a module reads a key with pending late frames in a
 * keyspace notification, mmOpsFlushPendingKey()). Keep the list keys that wait for the base clock of the outer write
 * apart, so the inner write does not give them its clock. Return them for mmListPendingRestore(). */
void *mmListPendingSave(void) {
    dict *outer = mml.pending;
    mml.pending = NULL;
    return outer;
}

/* After the inner write (mmListPendingSave()): the list keys of the outer write wait again for its clock, and a key
 * that the inner write left waiting waits with them. */
void mmListPendingRestore(void *saved) {
    dict *inner = mml.pending;
    mml.pending = saved;
    if (inner == NULL) return;
    dictIterator *di = dictGetIterator(inner);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) mmlPendingAdd(dictGetKey(de));
    dictReleaseIterator(di);
    dictRelease(inner);
}

/* End of an execution unit of an active multi-master node: a full write of a list key that did not go out as a frame
 * (an expire, a write without a client) gets a new local clock as base clock, or its expire time if an expire removed
 * the key. A list that is gone without a frame is no delete (mmListLocalDeletes()). A replica waits for the base clock
 * from its primary. */
void mmListUnitEnd(void) {
    if (server.loading || (!server.multi_master && !server.mm_mute) || mml.pending == NULL || dictSize(mml.pending) == 0) return;
    client *cc = server.current_client;
    if (cc && cc->slot_migration_job && isImportSlotMigrationJob(cc->slot_migration_job)) return;
    mmListLocalDeletes();
    mmlResolveAll((mmlClock){replicationMMNextLocalClock(), mmlOwnOrigin()}, 1);
}

/* MVCCSTATE KEY item (AOF, slot import, primary): a list key that waits for its base clock gets the clock of the last
 * write of the full key. A key of a slot import waits for it: the keys come before their KEY items. */
void mmListResolveKey(const char *mvcc_key, size_t len) {
    if (mml.pending == NULL || dictSize(mml.pending) == 0) return;
    sds mk = sdsnewlen(mvcc_key, len);
    mmListState *st = mmlFindState(mk);
    int d = mmlComposedDb(mk, sdslen(mk));
    if (st && st->pending && d >= 0 && d < server.dbnum) {
        robj *keyobj = createStringObject(mk + sizeof(uint64_t), sdslen(mk) - sizeof(uint64_t));
        const char *tie_break = NULL;
        mvccTieBuf tie_buf;
        uint64_t ts = replicationMMKeyResetClock(d, keyobj, &tie_break, &tie_buf);
        mmlResolve(mk, st, st->floor ? (mmlClock){st->floor, mmlOrigin("", 0)} : (mmlClock){ts, mmlTieBreakOrigin(ts ? tie_break : NULL)});
        decrRefCount(keyobj);
    }
    sdsfree(mk);
}

/* End of an AOF load: a list without a base clock (written while multi-master was off) gets base clock 0. */
void mmListLoadDone(void) {
    mmlResolveAll((mmlClock){0, mmlOrigin("", 0)}, 0);
}

/* A key changed outside of the list operations: a write of the full key, a delete, or a write of another type.
 * The list gets base IDs and waits for its base clock (the clock of the write). An empty list that a list write
 * makes or removes is not a change of the full key. A key that its TTL expired gets the clock of the expire as base
 * clock; a key that a TTL in the past removed (EXPIREAT, SET EXAT) is a delete with the clock of that write.
 * An eviction is no write: the state keeps its base clock. For each other remove of a list it is not known yet if it is
 * a delete, so the state keeps what an eviction keeps until the clock of the delete comes (mmlStateBaseKnown()). */
void mmListKeyChanged(serverDb *db, robj *key, robj *old, robj *val, int flags, int lazy) {
    int was_list = old && old->type == OBJ_LIST;
    int is_list = val && val->type == OBJ_LIST;
    if (mml.states == NULL && !was_list && !is_list) return;
    if (mml.applying && ((was_list && val == NULL && listTypeLength(old) == 0) || (is_list && old == NULL && listTypeLength(val) == 0)))
        return;
    sds mk = NULL;
    mmListState *st = mmlStateGet(db->id, key, was_list || is_list, &mk);
    if (st == NULL) {
        sdsfree(mk);
        return;
    }
    if (was_list && val == NULL && !st->pending && !(flags & DB_FLAG_KEY_EXPIRED)) {
        if (st->len != listTypeLength(old)) mmlStateSetBase(st, listTypeLength(old), lazy);
        mmlStateRemoveElements(st, lazy);
        if (flags & DB_FLAG_KEY_EVICTED) {
            mmlLocalRemoved(mk, st);
        } else {
            st->pending = 1;
            st->removed = lazy ? 1 : 2;
            mmlPendingAdd(mk);
        }
        sdsfree(mk);
        return;
    }
    mmlStateSetBase(st, is_list ? listTypeLength(val) : 0, lazy);
    st->pending = 1;
    long long expire = old && (flags & DB_FLAG_KEY_EXPIRED) ? objectGetExpire(old) : -1;
    st->floor = expire > 0 && timestampIsExpired(expire) ? mmExpireClock(expire) : 0;
    mmlPendingAdd(mk);
    sdsfree(mk);
}

/* A DEL or UNLINK that goes out (it removed other keys, or this node removed this key without a delete) named this key, and the key does not exist here. A list
 * state of the key gets the reset of a delete, as for a key that the command removed (mmListKeyChanged()): the peers
 * apply the delete to their list, so a list insert of another node that is older than the delete must not make the
 * key again here. */
void mmListMissingKeyDeleted(serverDb *db, robj *key) {
    if (mml.states == NULL) return;
    sds mk = NULL;
    mmListState *st = mmlStateGet(db->id, key, 0, &mk);
    if (st == NULL || st->pending || st->len) {
        sdsfree(mk);
        return;
    }
    mmlStateSetBase(st, 0, 1);
    st->pending = 1;
    st->floor = 0;
    mmlPendingAdd(mk);
    sdsfree(mk);
}

/* The TTL of a key changed: a list with a TTL has the content term 0 in the digest of the node. Its term in the epoch
 * digest does not change. */
void mmListExpireChanged(serverDb *db, robj *key) {
    mmListState *st = mmlStateGet(db->id, key, 0, NULL);
    if (st) mmlDigestSync(st);
}

/* A list write that is not LISTOP changed a key in place (a replayed frame of an older node, or a write that a module
 * replicates itself). The list gets base IDs; the stamp of the write gives the base clock.
 * native 1: the clocks of the elements are not known (a frame of a node without list IDs), so an old write of the full
 * key gets the full-value repair (mvccRepairSequenceKey()) until the next write of the full key. */
void mmListNativeWrite(int dbid, robj *key, int native) {
    sds mk = NULL;
    mmListState *st = mmlStateGet(dbid, key, 1, &mk);
    robj *o = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(key));
    mmlStateSetBase(st, o && o->type == OBJ_LIST ? listTypeLength(o) : 0, 1);
    st->native = native;
    st->pending = 1;
    st->floor = 0;
    mmlPendingAdd(mk);
    sdsfree(mk);
}

int mmListIsNative(int dbid, robj *key) {
    mmListState *st = mmlStateGet(dbid, key, 0, NULL);
    return st && st->native;
}

static void mmlDropState(sds mk) {
    mmSnapBefore(MM_SNAP_LISTS, mk);
    if (mml.pending) dictDelete(mml.pending, mk);
    dictDelete(mml.states, mk);
}

void mmListDropSlots(const unsigned char *slots) {
    if (mml.states == NULL || slots == NULL) return;
    mmSnapCancel("the node drops the list states of slots");
    dictIterator *di = dictGetSafeIterator(mml.states);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds mk = dictGetKey(de);
        int slot = (int)keyHashSlot(mk + sizeof(uint64_t), (int)(sdslen(mk) - sizeof(uint64_t)));
        if (slots[slot / 8] & (1 << (slot % 8))) mmlDropState(mk);
    }
    dictReleaseIterator(di);
}

/* Hand the table *d to the lazy free thread when large (freeDictAsync()) and put a new empty table of type in its place. */
static void mmlTableFreeAsync(dict **d, dictType *type) {
    if (*d == NULL) return;
    dict *old = *d;
    *d = dictCreate(type);
    if (freeDictAsync(old)) mml.gc_lazy_frees++;
}

/* Remove all list states. With lazy (the lazyfree rule of the caller: the old data of a full sync of a plain replica,
 * MVCCSTATE LISTCLEAR ALL, multi-master off on a primary) new empty tables take the place of the tables of the states
 * and of the pending keys, and the old tables go to the lazy free thread when large: the old states get a table type
 * that frees only memory, the counters of their IDs and tombstones go to 0 now, their terms leave the digest of the
 * node in one step (replicationMMDigestDropLists()) and the epoch terms are computed again (mmEpochListsCleared()). */
void mmListClear(int lazy) {
    mmSnapCancel("the list states are cleared");
    mmlGcBigClear();
    if (lazy && mml.states && dictSize(mml.states)) {
        replicationMMDigestDropLists();
        mmEpochListsCleared();
        hashtableSetType(mml.states, &mmlStateMemDictType);
        mmlTableFreeAsync(&mml.states, &mmlStateDictType);
        mmlTableFreeAsync(&mml.pending, &mmlSdsSetType);
        mml.explicit_ids = 0;
        mml.tombstones = 0;
    }
    if (mml.pending) dictEmpty(mml.pending, NULL);
    if (mml.states) dictEmpty(mml.states, NULL);
    mml.gc_cursor = 0;
    mml.gc_cycle_removed = 0;
    mml.gc_wait_end = 0;
    mml.gc_requested = 0;
    mml.gc_requested_more = 0;
    mml.gc_primary_drops = 0;
    mml.off_check = 0;
    server.mm_list_tracking = server.active_replica && server.multi_master_config;
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* Give the key mk a state for data of unknown origin: base IDs for the len elements of its list and base clock 0. A
 * missing key gets the state of an evicted list, so a merge takes the list of the peer. */
static void mmlStateSetUnknown(mmListState *st, size_t len, int missing) {
    mmlStateSetBase(st, len, 1);
    st->base = (mmlClock){0, mmlOrigin("", 0)};
    st->evicted = missing;
    st->unknown = !missing;
    st->pending = 0;
    st->floor = 0;
    mmlDigestSync(st);
}

/* 1 if st says only that its list has len elements of unknown origin. */
static int mmlStateIsUnknown(const mmListState *st, size_t len) {
    return st->unknown && st->len == len && (st->nchunks == 0 || (st->nchunks == 1 && st->chunks[0].base)) && st->bvals == NULL &&
           st->tombs == NULL && st->sets == NULL && st->psets == NULL;
}

/* A key changed while no one maintains the list states (server.mm_kept); val is its value now, NULL if it is gone. A
 * list that has a state, or whose next state would take a clock from before the change as base clock, gets the state for
 * data of unknown origin with its length now, so the state fits the list at each time. The same for a missing key that
 * still has a key clock. After a MVCCSTATE LISTCLEAR of an older primary the state only goes, as on that primary. */
void mmListKeptChanged(serverDb *db, robj *key, robj *val) {
    if (mml.applying) return;
    sds mk = NULL;
    mmListState *st = mmlStateGet(db->id, key, 0, &mk);
    int list = val && val->type == OBJ_LIST;
    size_t len = list ? listTypeLength(val) : 0;
    int mark = 0;
    if (!mml.off_cleared && list) {
        const char *tie_break = NULL;
        mvccTieBuf tie_buf;
        mark = st != NULL || replicationMMKeyResetClock(db->id, key, &tie_break, &tie_buf) != 0;
    } else if (!mml.off_cleared && val == NULL) {
        mark = st != NULL && replicationMMKeyHasClock(db->id, key);
    }
    if (!mark) {
        if (st) mmlDropState(mk);
    } else if (st == NULL || !mmlStateIsUnknown(st, len)) {
        if (st) {
            mmSnapBefore(MM_SNAP_LISTS, mk);
        } else {
            if (mml.states == NULL) mml.states = dictCreate(&mmlStateDictType);
            st = zcalloc(sizeof(*st));
            st->mk = sdsdup(mk);
            st->gen = ++mml.gen;
            dictAdd(mml.states, sdsdup(mk), st);
        }
        mmlStateSetUnknown(st, len, !list);
    }
    sdsfree(mk);
}

/* A flush of the database dbid (-1: all) while no one maintains the states: its states go. */
void mmListKeptFlushed(int dbid, int lazy) {
    if (dbid == -1) {
        mmListClear(lazy);
        return;
    }
    if (mml.states == NULL) return;
    dictIterator *di = dictGetSafeIterator(mml.states);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds mk = dictGetKey(de);
        if (mmlComposedDb(mk, sdslen(mk)) == dbid) mmlDropState(mk);
    }
    dictReleaseIterator(di);
}

/* SWAPDB while no one maintains the states: the states of the two databases go, and mmListKeptResume() gives each list
 * in them a state for data of unknown origin. */
void mmListKeptSwapped(int id1, int id2) {
    mmListKeptFlushed(id1, 1);
    mmListKeptFlushed(id2, 1);
    if (mml.off_dbs == NULL) mml.off_dbs = zcalloc(server.dbnum);
    mml.off_dbs[id1] = mml.off_dbs[id2] = 1;
}

/* The states get no more updates from now on. */
void mmListKeptBegin(void) {
    zfree(mml.off_dbs);
    mml.off_dbs = NULL;
    server.mm_list_tracking = 0;
}

/* on 1: MVCCSTATE LISTCLEAR ALL of an older primary. It has no states, so this replica makes none until multi-master is
 * on again. The item comes before the RULES item that starts mm_kept. on 0: a full load replaces all states. */
void mmListKeptCleared(int on) {
    mml.off_cleared = on;
}

/* If the number of IDs of st is not the length of its list, or if it waits for its base clock, it becomes the state for
 * data of unknown origin. Return 1 if it did. */
static int mmlKeptVerify(mmListState *st) {
    robj *o = mmlStateList(st);
    size_t len = o ? listTypeLength(o) : 0;
    if (!st->pending && st->len == len) return 0;
    mmSnapBefore(MM_SNAP_LISTS, st->mk);
    mmlStateSetUnknown(st, len, o == NULL);
    return 1;
}

/* Multi-master maintains the states again. The states fit their lists (mmListKeptChanged()), so only the lists that still
 * waited for their base clock when it went off, and the lists of a database that SWAPDB changed, get work here.
 * mmListKeptCheck() then compares each state with its list in steps. */
void mmListKeptResume(void) {
    if (mml.pending && dictSize(mml.pending)) {
        dictIterator *di = dictGetIterator(mml.pending);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            mmListState *st = mmlFindState(dictGetKey(de));
            if (st && st->pending) mmlKeptVerify(st);
        }
        dictReleaseIterator(di);
        dictEmpty(mml.pending, NULL);
    }
    for (int d = 0; mml.off_dbs && d < server.dbnum; d++) {
        if (!mml.off_dbs[d] || server.db[d] == NULL) continue;
        kvstoreIterator *it = kvstoreIteratorInit(server.db[d]->keys, HASHTABLE_ITER_SAFE);
        void *next;
        while (kvstoreIteratorNext(it, &next)) {
            robj *o = next;
            if (o->type != OBJ_LIST) continue;
            robj *key = createStringObject(objectGetKey(o), sdslen(objectGetKey(o)));
            mmListKeptChanged(server.db[d], key, o);
            decrRefCount(key);
        }
        kvstoreIteratorRelease(it);
    }
    zfree(mml.off_dbs);
    mml.off_dbs = NULL;
    mml.off_cleared = 0;
    mml.off_check = mml.states != NULL;
    mml.off_cursor = 0;
    server.mm_list_tracking = 1;
}

static void mmlKeptCheckOne(void *privdata, void *entry) {
    mmListState *st = dictGetVal((dictEntry *)entry);
    if (!st->pending && mmlKeptVerify(st)) *(unsigned long *)privdata += 1;
}

/* After mmListKeptResume(): compare each state with its list, until the deadline. A state that does not fit would give
 * wrong elements to a merge, and it shows a write that no hook saw. */
void mmListKeptCheck(long long deadline) {
    if (!mml.off_check || server.mm_merging > 0) return;
    unsigned long bad = 0, i = 0;
    do {
        mml.off_cursor = hashtableScan(mml.states, mml.off_cursor, mmlKeptCheckOne, &bad);
    } while (mml.off_cursor != 0 && ((++i & 15) != 0 || ustime() < deadline));
    if (mml.off_cursor == 0) mml.off_check = 0;
    if (bad) serverLog(LL_WARNING, "MM list: %lu lists changed while multi-master was off, and their states did not show it. They are data of unknown origin now.", bad);
}

/* ---------------------------------------------------------------------------------------------------------------- */

static void mmlObjInsert(robj *o, size_t idx, robj *value) {
    robj *argv[1] = {value};
    listTypeTryConversionAppend(o, argv, 0, 0, NULL, NULL);
    size_t len = listTypeLength(o);
    if (idx == 0) {
        listTypePush(o, value, LIST_HEAD);
    } else if (idx >= len) {
        listTypePush(o, value, LIST_TAIL);
    } else {
        listTypeIterator *li = listTypeInitIterator(o, (long)idx, LIST_TAIL);
        listTypeEntry entry;
        serverAssert(listTypeNext(li, &entry));
        listTypeInsert(&entry, value, LIST_HEAD);
        listTypeReleaseIterator(li);
    }
}

static void mmlObjDelete(robj *o, size_t idx) {
    listTypeDelRange(o, (long)idx, 1);
    listTypeTryConversion(o, LIST_CONV_SHRINKING, NULL, NULL);
}

static void mmlObjSet(robj *o, size_t idx, robj *value) {
    robj *argv[1] = {value};
    listTypeTryConversionAppend(o, argv, 0, 0, NULL, NULL);
    listTypeReplaceAtIndex(o, (long)idx, value);
    listTypeTryConversion(o, LIST_CONV_SHRINKING, NULL, NULL);
}

static robj *mmlObjGet(robj *o, size_t idx) {
    listTypeIterator *li = listTypeInitIterator(o, (long)idx, LIST_TAIL);
    listTypeEntry entry;
    serverAssert(listTypeNext(li, &entry));
    robj *v = listTypeGet(&entry);
    listTypeReleaseIterator(li);
    return v;
}

/* Put clock c for ID key k (the table owns k). keep_newer: an existing newer clock stays. Return 1 if the table changed. */
static int mmlClockPut(mmListState *st, dict **d, sds k, mmlClock c, int keep_newer) {
    if (*d == NULL) *d = dictCreate(&mmlClockDictType);
    dictEntry *de = dictFind(*d, k);
    if (de) {
        mmlClock *cur = dictGetVal(de);
        int put = !keep_newer || mmlClockCmp(c, *cur) > 0;
        if (put) {
            replicationMVCCElemStateNote(cur->ts, 0, -mmlClockBytes(k));
            replicationMVCCElemStateNote(c.ts, 0, mmlClockBytes(k));
            *cur = c;
            mmlGcLower(st, c.ts);
        }
        sdsfree(k);
        return put;
    }
    mmlGcLower(st, c.ts);
    mmlClock *v = zmalloc(sizeof(*v));
    *v = c;
    dictAdd(*d, k, v);
    replicationMVCCElemStateNote(c.ts, 1, mmlClockBytes(k));
    return 1;
}

static int mmlTombPut(mmListState *st, sds k, mmlClock c) {
    size_t before = st->tombs ? dictSize(st->tombs) : 0;
    int put = mmlClockPut(st, &st->tombs, k, c, 1);
    mml.tombstones += dictSize(st->tombs) - before;
    return put;
}

static void mmlDictDel(dict *d, sds k) {
    if (d) dictDelete(d, k);
}

static mmlClock *mmlClockGet(dict *d, sds k) {
    dictEntry *de = d ? dictFind(d, k) : NULL;
    return de ? dictGetVal(de) : NULL;
}

/* ---------------------------------------------------------------------------------------------------------------- */

typedef struct mmlApplyCtx {
    serverDb *db;
    robj *key;
    robj *o;
    mmListState *st;
    long changes;
    long state;
} mmlApplyCtx;

static robj *mmlEnsureList(mmlApplyCtx *a) {
    if (a->o == NULL) {
        robj *o = createListListpackObject();
        mml.applying++;
        dbAdd(a->db, a->key, &o);
        mml.applying--;
        a->o = o;
    }
    return a->o;
}

static void mmlApplyIns(mmlApplyCtx *a, const mmlId *id, robj *value) {
    mmListState *st = a->st;
    mmlClock ic = mmlIdClock(id);
    if (mmlClockCmp(ic, st->base) <= 0) return;
    size_t idx;
    if (mmlFind(st, id, &idx)) return;
    sds k = NULL;
    if (st->tombs && dictSize(st->tombs)) {
        k = mmlIdKey(id);
        if (dictFind(st->tombs, k)) {
            sdsfree(k);
            return;
        }
    }
    robj *v = value;
    incrRefCount(v);
    mmlClock setc = {0, 0};
    int has_set = 0;
    if (k == NULL && st->psets && dictSize(st->psets)) k = mmlIdKey(id);
    dictEntry *de = k && st->psets ? dictFind(st->psets, k) : NULL;
    if (de) {
        mmlPendingSet *ps = dictGetVal(de);
        if (mmlClockCmp(ps->clock, ic) > 0) {
            decrRefCount(v);
            v = createStringObject(ps->value, sdslen(ps->value));
            setc = ps->clock;
            has_set = 1;
        }
        dictDelete(st->psets, k);
    }
    mmlObjInsert(mmlEnsureList(a), idx, v);
    uint64_t vh = mmlValueHash(v);
    decrRefCount(v);
    mmlInsertAt(st, idx, id, vh);
    if (has_set)
        mmlClockPut(st, &st->sets, k, setc, 0);
    else if (k)
        sdsfree(k);
    a->changes++;
}

static void mmlApplyDel(mmlApplyCtx *a, const mmlId *id, mmlClock dc) {
    mmListState *st = a->st;
    sds k = mmlIdKey(id);
    size_t idx;
    if (a->o && mmlFind(st, id, &idx)) {
        mmlObjDelete(a->o, idx);
        mmlDeleteAt(st, idx);
        mmlDictDel(st->sets, k);
        mmlTombPut(st, k, dc);
        a->changes++;
        return;
    }
    if (mmlClockCmp(mmlIdClock(id), st->base) <= 0) {
        sdsfree(k);
        return;
    }
    mmlDictDel(st->psets, k);
    a->state += mmlTombPut(st, k, dc);
}

static int mmlOpArgs(robj **argv, int argc, int j);

static int mmlSizeCmp(const void *a, const void *b) {
    size_t x = *(const size_t *)a, y = *(const size_t *)b;
    return x < y ? -1 : (x > y);
}

/* Remove the elements at the n sorted indexes idx (no duplicates) from the list o. The iterator walks over a gap of at
 * most MML_WALK_MAX elements to the next index, and starts again at a larger gap: a walk costs one step for each
 * element, a new start one step for each node of the list before the index. */
static void mmlObjDeleteSorted(robj *o, const size_t *idx, size_t n) {
    if (n == 0) return;
    listTypeIterator *li = NULL;
    listTypeEntry entry;
    size_t pos = 0;
    for (size_t d = 0; d < n; d++) {
        if (li == NULL || idx[d] - pos > MML_WALK_MAX) {
            if (li) listTypeReleaseIterator(li);
            li = listTypeInitIterator(o, (long)(idx[d] - d), LIST_TAIL);
            pos = idx[d];
        }
        for (; pos < idx[d]; pos++) serverAssert(listTypeNext(li, &entry));
        serverAssert(listTypeNext(li, &entry));
        listTypeDelete(li, &entry);
        pos++;
    }
    listTypeReleaseIterator(li);
    listTypeTryConversion(o, LIST_CONV_SHRINKING, NULL, NULL);
}

/* Remove the IDs at the n sorted indexes idx (no duplicates) from the sequence of st in one pass over the chunks. A delete
 * at a time (mmlDeleteAt()) splits chunks of base IDs, and each next lookup builds the chunk index again. */
static void mmlSeqDeleteSorted(mmListState *st, const size_t *idx, size_t n) {
    if (n == 0) return;
    size_t ncap = st->nchunks + n;
    mmlChunk *nc = zmalloc(sizeof(mmlChunk) * ncap);
    size_t nn = 0, pos = 0, d = 0;
    for (size_t k = 0; k < st->nchunks; k++) {
        mmlChunk *ch = &st->chunks[k];
        uint32_t count = ch->count;
        if (d >= n || idx[d] >= pos + count) {
            nc[nn++] = *ch;
            pos += count;
            continue;
        }
        if (ch->base) {
            uint32_t start = 0;
            while (d < n && idx[d] < pos + count) {
                uint32_t off = (uint32_t)(idx[d] - pos);
                mmlElemRemoved(st, ch, off);
                if (off > start) nc[nn++] = (mmlChunk){off - start, 1, ch->first + start, NULL};
                start = off + 1;
                d++;
            }
            if (start < count) nc[nn++] = (mmlChunk){count - start, 1, ch->first + start, NULL};
        } else {
            uint32_t w = 0;
            for (uint32_t i = 0; i < count; i++) {
                if (d < n && idx[d] == pos + i) {
                    mmlElemRemoved(st, ch, i);
                    mmlIdFree(&ch->ids[i]);
                    mml.explicit_ids--;
                    d++;
                } else {
                    ch->ids[w++] = ch->ids[i];
                }
            }
            if (w) {
                ch->count = w;
                nc[nn++] = *ch;
            } else {
                zfree(ch->ids);
            }
        }
        pos += count;
    }
    zfree(st->chunks);
    st->chunks = nc;
    st->nchunks = nn;
    st->cap = ncap;
    st->len -= n;
    st->fen_ok = 0;
    mmlDigestSync(st);
}

/* Apply the DEL and TDEL operations argv[from] to argv[to - 1] of a LISTOP as mmlApplyDel() does, but remove the
 * elements in one step (mmlObjDeleteSorted(), mmlSeqDeleteSorted()): the lookups do not change the sequence, so its index stays valid. One delete
 * at a time splits chunks of base IDs and makes each next lookup build the index again. */
static void mmlApplyDelRun(mmlApplyCtx *a, robj **argv, int argc, int from, int to, mmlClock op, mmlClock base) {
    mmListState *st = a->st;
    size_t n = 0, cap = 0;
    size_t *idx = NULL;
    for (int j = from; j < to;) {
        int nargs = mmlOpArgs(argv, argc, j);
        int tdel = !strcasecmp(objectGetVal(argv[j]), "TDEL");
        mmlClock dc = op;
        if (tdel) {
            uint64_t ts;
            if (mmlParseU64(objectGetVal(argv[j + 2]), sdslen(objectGetVal(argv[j + 2])), &ts) != C_OK) {
                j += nargs;
                continue;
            }
            dc = (mmlClock){ts, mmlOrigin(objectGetVal(argv[j + 3]), sdslen(objectGetVal(argv[j + 3])))};
        }
        mmlId id;
        mmlIdParse(objectGetVal(argv[j + 1]), sdslen(objectGetVal(argv[j + 1])), op, base, &id);
        sds k = mmlIdKey(&id);
        size_t at;
        if (a->o && mmlFind(st, &id, &at)) {
            if (n == cap) {
                cap = cap ? cap * 2 : 256;
                idx = zrealloc(idx, sizeof(size_t) * cap);
            }
            idx[n++] = at;
            mmlDictDel(st->sets, k);
            mmlTombPut(st, k, dc);
        } else if (mmlClockCmp(mmlIdClock(&id), st->base) <= 0) {
            sdsfree(k);
        } else {
            mmlDictDel(st->psets, k);
            a->state += mmlTombPut(st, k, dc);
        }
        mmlIdFree(&id);
        j += nargs;
    }
    if (n) {
        qsort(idx, n, sizeof(size_t), mmlSizeCmp);
        size_t u = 1;
        for (size_t i = 1; i < n; i++)
            if (idx[i] != idx[u - 1]) idx[u++] = idx[i];
        mmlObjDeleteSorted(a->o, idx, u);
        mmlSeqDeleteSorted(st, idx, u);
        a->changes += u;
    }
    zfree(idx);
}

typedef struct mmlBulkIns {
    size_t gap;
    mmlId id;
    robj *value;
    sds key;
    mmlClock setc;
    int has_set;
    size_t ord;
} mmlBulkIns;

static int mmlBulkInsCmp(const void *a, const void *b) {
    const mmlBulkIns *x = a, *y = b;
    if (x->gap != y->gap) return x->gap < y->gap ? -1 : 1;
    int c = mmlIdCmp(&x->id, &y->id);
    if (c) return c;
    return x->ord < y->ord ? -1 : (x->ord > y->ord);
}

/* Add id at the end of the new chunk array nc of mmlSeqInsertSorted(): to the last chunk if this pass made it and it has
 * room, else to a new explicit chunk. */
static void mmlEmitId(mmlChunk *nc, size_t *nn, size_t *fresh, mmlId id) {
    if (*fresh != *nn - 1 || *nn == 0 || nc[*fresh].count == MML_CHUNK) {
        mmlChunkMakeExplicit(&nc[*nn]);
        *fresh = *nn;
        (*nn)++;
    }
    nc[*fresh].ids[nc[*fresh].count++] = id;
}

/* Add the n new IDs of it (sorted by gap, then by ID; it[i].gap is the index of the element that the ID goes before) to
 * the sequence of st in one pass over the chunks. A chunk without a new ID is kept as it is. The IDs move to the
 * sequence. */
static void mmlSeqInsertSorted(mmListState *st, mmlBulkIns *it, size_t n) {
    if (n == 0) return;
    for (size_t i = 0; i < n; i++) st->dexp ^= mmlExpHash(&it[i].id);
    size_t ncap = st->nchunks + 2 * n + 2;
    mmlChunk *nc = zmalloc(sizeof(mmlChunk) * ncap);
    size_t nn = 0, pos = 0, d = 0, fresh = SIZE_MAX;
    for (size_t k = 0; k < st->nchunks; k++) {
        mmlChunk *ch = &st->chunks[k];
        uint32_t count = ch->count;
        if (d >= n || it[d].gap >= pos + count) {
            nc[nn++] = *ch;
            pos += count;
            continue;
        }
        if (ch->base) {
            uint32_t start = 0;
            while (d < n && it[d].gap < pos + count) {
                uint32_t off = (uint32_t)(it[d].gap - pos);
                if (off > start) nc[nn++] = (mmlChunk){off - start, 1, ch->first + start, NULL};
                start = off;
                while (d < n && it[d].gap == pos + off) mmlEmitId(nc, &nn, &fresh, it[d++].id);
            }
            if (start < count) nc[nn++] = (mmlChunk){count - start, 1, ch->first + start, NULL};
        } else {
            for (uint32_t i = 0; i < count; i++) {
                while (d < n && it[d].gap == pos + i) mmlEmitId(nc, &nn, &fresh, it[d++].id);
                mmlEmitId(nc, &nn, &fresh, ch->ids[i]);
            }
            zfree(ch->ids);
        }
        pos += count;
    }
    while (d < n) mmlEmitId(nc, &nn, &fresh, it[d++].id);
    zfree(st->chunks);
    st->chunks = nc;
    st->nchunks = nn;
    st->cap = ncap;
    st->len += n;
    mml.explicit_ids += n;
    st->fen_ok = 0;
    mmlDigestSync(st);
}

/* Apply the INS operations argv[from] to argv[to - 1] of a LISTOP as mmlApplyIns() does, but add the elements in one
 * step: the lookups do not change the sequence, so its index stays valid. One insert at a time splits chunks and makes
 * each next lookup build the index again. */
static void mmlApplyInsRun(mmlApplyCtx *a, robj **argv, int argc, int from, int to, mmlClock op, mmlClock base) {
    mmListState *st = a->st;
    size_t n = 0, cap = 0;
    mmlBulkIns *it = NULL;
    for (int j = from; j < to;) {
        int nargs = mmlOpArgs(argv, argc, j);
        mmlId id;
        mmlIdParse(objectGetVal(argv[j + 1]), sdslen(objectGetVal(argv[j + 1])), op, base, &id);
        size_t gap;
        sds k = NULL;
        int skip = mmlClockCmp(mmlIdClock(&id), st->base) <= 0 || mmlFind(st, &id, &gap);
        if (!skip && st->tombs && dictSize(st->tombs)) {
            k = mmlIdKey(&id);
            skip = dictFind(st->tombs, k) != NULL;
        }
        if (skip) {
            sdsfree(k);
            mmlIdFree(&id);
        } else {
            if (n == cap) {
                cap = cap ? cap * 2 : 64;
                it = zrealloc(it, sizeof(mmlBulkIns) * cap);
            }
            incrRefCount(argv[j + 2]);
            it[n] = (mmlBulkIns){gap, id, argv[j + 2], k, {0, 0}, 0, n};
            n++;
        }
        j += nargs;
    }
    if (n == 0) {
        zfree(it);
        return;
    }
    qsort(it, n, sizeof(mmlBulkIns), mmlBulkInsCmp);
    size_t u = 0;
    for (size_t i = 0; i < n; i++) {
        if (u && it[u - 1].gap == it[i].gap && mmlIdCmp(&it[u - 1].id, &it[i].id) == 0) {
            mmlIdFree(&it[i].id);
            decrRefCount(it[i].value);
            sdsfree(it[i].key);
            continue;
        }
        it[u++] = it[i];
    }
    for (size_t i = 0; i < u; i++) {
        if (!st->psets || dictSize(st->psets) == 0) break;
        if (it[i].key == NULL) it[i].key = mmlIdKey(&it[i].id);
        dictEntry *de = dictFind(st->psets, it[i].key);
        if (de == NULL) continue;
        mmlPendingSet *ps = dictGetVal(de);
        if (mmlClockCmp(ps->clock, mmlIdClock(&it[i].id)) > 0) {
            decrRefCount(it[i].value);
            it[i].value = createStringObject(ps->value, sdslen(ps->value));
            it[i].setc = ps->clock;
            it[i].has_set = 1;
        }
        dictDelete(st->psets, it[i].key);
    }
    robj *o = mmlEnsureList(a);
    for (size_t i = 0; i < u; i++) {
        mmlObjInsert(o, it[i].gap + i, it[i].value);
        it[i].id.vh = mmlValueHash(it[i].value);
        decrRefCount(it[i].value);
        mmlBoundsAdd(st, &it[i].id);
    }
    for (size_t i = 0; i < u; i++) {
        if (it[i].has_set)
            mmlClockPut(st, &st->sets, it[i].key, it[i].setc, 0);
        else
            sdsfree(it[i].key);
    }
    mmlSeqInsertSorted(st, it, u);
    a->changes += u;
    zfree(it);
}

/* A private copy of the value of a pending set: the pending set table holds no shared object, so the lazy free thread
 * can free it (mmlStateClear()). */
static sds mmlPendingSetValue(robj *value) {
    if (sdsEncodedObject(value)) return sdsdup(objectGetVal(value));
    return sdsfromlonglong((long)objectGetVal(value));
}

static void mmlApplySet(mmlApplyCtx *a, const mmlId *id, mmlClock sc, robj *value) {
    mmListState *st = a->st;
    if (mmlClockCmp(sc, st->base) <= 0) return;
    size_t idx;
    if (a->o && mmlFind(st, id, &idx)) {
        sds k = st->sets && dictSize(st->sets) ? mmlIdKey(id) : NULL;
        mmlClock *cur = k ? mmlClockGet(st->sets, k) : NULL;
        mmlClock ref = cur ? *cur : mmlIdClock(id);
        if (mmlClockCmp(sc, ref) > 0) {
            if (k == NULL) k = mmlIdKey(id);
            uint64_t old_vh = 0;
            if (mmlIsBaseAt(st, idx)) {
                robj *old = mmlObjGet(a->o, idx);
                old_vh = mmlValueHash(old);
                decrRefCount(old);
            }
            mmlObjSet(a->o, idx, value);
            mmlValueChanged(st, idx, old_vh, mmlValueHash(value));
            mmlClockPut(st, &st->sets, k, sc, 0);
            a->changes++;
            return;
        }
        if (k) sdsfree(k);
        return;
    }
    sds k = mmlIdKey(id);
    if ((st->tombs && dictFind(st->tombs, k)) || mmlClockCmp(mmlIdClock(id), st->base) <= 0) {
        sdsfree(k);
        return;
    }
    if (st->psets == NULL) st->psets = dictCreate(&mmlPendingSetDictType);
    dictEntry *de = dictFind(st->psets, k);
    if (de) {
        mmlPendingSet *ps = dictGetVal(de);
        if (mmlClockCmp(sc, ps->clock) > 0) {
            sdsfree(ps->value);
            ps->value = mmlPendingSetValue(value);
            ps->clock = sc;
            a->state++;
        }
        sdsfree(k);
        return;
    }
    a->state++;
    mmlGcLower(st, sc.ts);
    mmlPendingSet *ps = zmalloc(sizeof(*ps));
    ps->clock = sc;
    ps->value = mmlPendingSetValue(value);
    dictAdd(st->psets, k, ps);
}

/* An old delete of the full key with clock rc: the elements that are not newer than rc go, and rc is the new base clock. */
static void mmlApplyReset(mmlApplyCtx *a, mmlClock rc) {
    mmListState *st = a->st;
    if (mmlClockCmp(rc, st->base) <= 0) return;
    if (a->o && st->len) {
        mmlChunk *old = st->chunks;
        size_t nold = st->nchunks;
        st->chunks = NULL;
        st->nchunks = st->cap = 0;
        st->fen_ok = 0;
        size_t oldlen = st->len;
        st->len = 0;
        listTypeIterator *li = listTypeInitIterator(a->o, 0, LIST_TAIL);
        listTypeEntry entry;
        for (size_t k = 0; k < nold; k++) {
            mmlChunk *ch = &old[k];
            for (uint32_t off = 0; off < ch->count; off++) {
                serverAssert(listTypeNext(li, &entry));
                mmlId id;
                mmlChunkId(st, ch, off, &id);
                if (!ch->base && mmlClockCmp(mmlIdClock(&id), rc) > 0) {
                    mmlChunk *last = st->nchunks ? &st->chunks[st->nchunks - 1] : NULL;
                    if (last == NULL || last->count == MML_CHUNK) {
                        last = mmlChunkInsert(st, st->nchunks);
                        mmlChunkMakeExplicit(last);
                    }
                    last->ids[last->count++] = id;
                    st->len++;
                    continue;
                }
                sds key = mmlIdKey(&id);
                mmlDictDel(st->sets, key);
                sdsfree(key);
                if (!ch->base) {
                    mmlIdFree(&id);
                    mml.explicit_ids--;
                }
                listTypeDelete(li, &entry);
                a->changes++;
            }
            if (!ch->base) zfree(ch->ids);
        }
        listTypeReleaseIterator(li);
        zfree(old);
        serverAssert(st->len == listTypeLength(a->o));
        if (st->len != oldlen) listTypeTryConversion(a->o, LIST_CONV_SHRINKING, NULL, NULL);
    }
    if (st->tombs) {
        dictIterator *di = dictGetSafeIterator(st->tombs);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            if (mmlClockCmp(*(mmlClock *)dictGetVal(de), rc) <= 0) {
                dictDelete(st->tombs, dictGetKey(de));
                mml.tombstones--;
            }
        }
        dictReleaseIterator(di);
    }
    if (st->psets) {
        dictIterator *di = dictGetSafeIterator(st->psets);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL)
            if (mmlClockCmp(((mmlPendingSet *)dictGetVal(de))->clock, rc) <= 0) dictDelete(st->psets, dictGetKey(de));
        dictReleaseIterator(di);
    }
    if (st->bvals) {
        dictRelease(st->bvals);
        st->bvals = NULL;
    }
    st->base = rc;
    mmlDigestRecalc(st);
    mmlDigestSync(st);
    a->changes++;
}

/* A flush with clock ts removed the keys that are not newer (of db dbid, or all with -1; of slots, or all with NULL).
 * Each list state of a key that is not a list now gets ts as reset clock. Its origin "~" sorts after each origin ID:
 * as for a key, a write with clock ts is not newer than the flush. A list that stays was newer, and got the flush as
 * an old delete (mmListApplyOldDelete()). */
void mmListFlushed(int dbid, const unsigned char *slots, uint64_t ts) {
    if (mml.states == NULL || ts == 0) return;
    mmSnapCancel("a flush");
    mmlClock rc = {ts, mmlOrigin("~", 1)};
    dictIterator *di = dictGetSafeIterator(mml.states);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        sds mk = dictGetKey(de);
        mmListState *st = dictGetVal(de);
        int d = mmlComposedDb(mk, sdslen(mk));
        if (d < 0 || d >= server.dbnum || (dbid >= 0 && d != dbid)) continue;
        if (slots) {
            int slot = (int)keyHashSlot(mk + sizeof(uint64_t), (int)(sdslen(mk) - sizeof(uint64_t)));
            if (!(slots[slot / 8] & (1 << (slot % 8)))) continue;
        }
        sds name = sdsnewlen(mk + sizeof(uint64_t), sdslen(mk) - sizeof(uint64_t));
        robj *o = server.db[d] ? dbFind(server.db[d], name) : NULL;
        sdsfree(name);
        if (o && o->type == OBJ_LIST) continue;
        if (st->len) mmlStateSetBase(st, 0, 1);
        if (st->pending) {
            mmlResolve(mk, st, rc);
            continue;
        }
        mmlApplyCtx a = {server.db[d], NULL, NULL, st, 0, 0};
        mmlApplyReset(&a, rc);
    }
    dictReleaseIterator(di);
}

static int mmlOpClientAllowed(client *c) {
    if (c->id == CLIENT_ID_AOF || server.rreplay_exec_depth > 0 || c->flag.primary) return 1;
    if (!server.active_replica || !server.multi_master_config) return 0;
    return c->slot_migration_job && isImportSlotMigrationJob(c->slot_migration_job);
}

int mmListIsOp(struct serverCommand *cmd) {
    return cmd && cmd->proc == listopCommand;
}

/* The count of the changes of the list states and the list values that LISTOP made (elements, tombstones, pending sets,
 * resets). A LISTOP that does not change it changed nothing. */
unsigned long long mmListChangeCount(void) {
    return mml.changes;
}

/* The arguments of one LISTOP operation. Return the number of arguments, or 0 if the operation is not valid. */
static int mmlOpArgs(robj **argv, int argc, int j) {
    const char *op = objectGetVal(argv[j]);
    int n = 0;
    if (!strcasecmp(op, "INS") || !strcasecmp(op, "SET"))
        n = 3;
    else if (!strcasecmp(op, "DEL"))
        n = 2;
    else if (!strcasecmp(op, "TDEL") || !strcasecmp(op, "RESET"))
        n = !strcasecmp(op, "RESET") ? 3 : 4;
    else if (!strcasecmp(op, "TSET"))
        n = 5;
    return j + n <= argc ? n : 0;
}

/* LISTOP <key> <op-ts> <op-origin> <base-ts> <base-origin> <operation> ...
 * Operations: INS <id> <value>, DEL <id>, SET <id> <value>, TDEL <id> <ts> <origin>, TSET <id> <ts> <origin> <value>,
 * RESET <ts> <origin>. DEL and SET have the clock of the operation. op-ts and base-ts are not above MVCC_CLOCK_MAX. */
void listopCommand(client *c) {
    if (!mmlOpClientAllowed(c)) {
        addReplyError(c, "LISTOP is only for the AOF load, an atomic slot migration and the primary link of a multi-master node");
        return;
    }
    replicationMMNoteFrameReceived(c, 0);
    uint64_t op_ts, base_ts;
    for (int j = 2; j < c->argc; j++) {
        if (!sdsEncodedObject(c->argv[j])) {
            robj *dec = getDecodedObject(c->argv[j]);
            decrRefCount(c->argv[j]);
            c->argv[j] = dec;
        }
    }
    if (mmlParseU64(objectGetVal(c->argv[2]), sdslen(objectGetVal(c->argv[2])), &op_ts) != C_OK ||
        mmlParseU64(objectGetVal(c->argv[4]), sdslen(objectGetVal(c->argv[4])), &base_ts) != C_OK || op_ts > MVCC_CLOCK_MAX ||
        base_ts > MVCC_CLOCK_MAX) {
        addReplyError(c, "LISTOP clock is not valid");
        return;
    }
    mmlClock op = {op_ts, mmlOrigin(objectGetVal(c->argv[3]), sdslen(objectGetVal(c->argv[3])))};
    mmlClock base = {base_ts, mmlOrigin(objectGetVal(c->argv[5]), sdslen(objectGetVal(c->argv[5])))};
    for (int j = 6; j < c->argc;) {
        int n = mmlOpArgs(c->argv, c->argc, j);
        mmlId id;
        if (n == 0) {
            addReplyError(c, "LISTOP operation is not valid");
            return;
        }
        if (strcasecmp(objectGetVal(c->argv[j]), "RESET")) {
            if (mmlIdParse(objectGetVal(c->argv[j + 1]), sdslen(objectGetVal(c->argv[j + 1])), op, base, &id) != C_OK) {
                addReplyError(c, "LISTOP ID is not valid");
                return;
            }
            mmlIdFree(&id);
        }
        j += n;
    }

    robj *o = lookupKeyWrite(c->db, c->argv[1]);
    if (o && o->type != OBJ_LIST) {
        addReplyErrorObject(c, shared.wrongtypeerr);
        return;
    }
    sds mk = NULL;
    mmListState *st = mmlStateGet(c->db->id, c->argv[1], 1, &mk);
    if (st->len != (o ? listTypeLength(o) : 0)) {
        serverLog(LL_WARNING, "MM list: the IDs of a list do not match its length (%zu IDs, %lu elements). The list gets base IDs.",
                  st->len, o ? listTypeLength(o) : 0);
        mml.resyncs++;
        mmlStateSetBase(st, o ? listTypeLength(o) : 0, 1);
    }
    if (st->pending) mmlResolve(mk, st, st->floor ? (mmlClock){st->floor, mmlOrigin("", 0)} : base);
    sdsfree(mk);

    mmlApplyCtx a = {c->db, c->argv[1], o, st, 0, 0};
    mml.applying++;
    for (int j = 6; j < c->argc;) {
        int n = mmlOpArgs(c->argv, c->argc, j);
        const char *name = objectGetVal(c->argv[j]);
        mmlId id;
        if (!strcasecmp(name, "RESET")) {
            uint64_t ts;
            if (mmlParseU64(objectGetVal(c->argv[j + 1]), sdslen(objectGetVal(c->argv[j + 1])), &ts) == C_OK)
                mmlApplyReset(&a, (mmlClock){ts, mmlOrigin(objectGetVal(c->argv[j + 2]), sdslen(objectGetVal(c->argv[j + 2])))});
            j += n;
            continue;
        }
        if (!strcasecmp(name, "INS")) {
            int end = j, run = 0;
            while (end < c->argc && !strcasecmp(objectGetVal(c->argv[end]), "INS")) {
                end += mmlOpArgs(c->argv, c->argc, end);
                run++;
            }
            if (run >= MML_INS_RUN) {
                mmlApplyInsRun(&a, c->argv, c->argc, j, end, op, base);
                j = end;
                continue;
            }
        }
        if (!strcasecmp(name, "DEL") || !strcasecmp(name, "TDEL")) {
            int end = j, run = 0;
            while (end < c->argc && (!strcasecmp(objectGetVal(c->argv[end]), "DEL") || !strcasecmp(objectGetVal(c->argv[end]), "TDEL"))) {
                end += mmlOpArgs(c->argv, c->argc, end);
                run++;
            }
            if (run >= MML_DEL_RUN) {
                mmlApplyDelRun(&a, c->argv, c->argc, j, end, op, base);
                j = end;
                continue;
            }
        }
        mmlIdParse(objectGetVal(c->argv[j + 1]), sdslen(objectGetVal(c->argv[j + 1])), op, base, &id);
        if (!strcasecmp(name, "INS")) {
            mmlApplyIns(&a, &id, c->argv[j + 2]);
        } else if (!strcasecmp(name, "DEL")) {
            mmlApplyDel(&a, &id, op);
        } else if (!strcasecmp(name, "SET")) {
            mmlApplySet(&a, &id, op, c->argv[j + 2]);
        } else {
            uint64_t ts;
            if (mmlParseU64(objectGetVal(c->argv[j + 2]), sdslen(objectGetVal(c->argv[j + 2])), &ts) == C_OK) {
                mmlClock tc = {ts, mmlOrigin(objectGetVal(c->argv[j + 3]), sdslen(objectGetVal(c->argv[j + 3])))};
                if (!strcasecmp(name, "TDEL"))
                    mmlApplyDel(&a, &id, tc);
                else
                    mmlApplySet(&a, &id, tc, c->argv[j + 4]);
            }
        }
        mmlIdFree(&id);
        j += n;
    }
    if (a.o && listTypeLength(a.o) == 0) {
        dbDelete(c->db, c->argv[1]);
        notifyKeyspaceEvent(NOTIFY_GENERIC, "del", c->argv[1], c->db->id);
    }
    mml.applying--;
    mml.changes += a.changes + a.state;
    if (a.changes) {
        signalModifiedKey(c, c->db, c->argv[1]);
        notifyKeyspaceEvent(NOTIFY_LIST, "listop", c->argv[1], c->db->id);
    }
    server.dirty++;
    addReply(c, shared.ok);
}

/* ---------------------------------------------------------------------------------------------------------------- */

static int mmlLocalContext(client *c) {
    if (!server.active_replica || !server.multi_master || server.loading) return 0;
    if (server.rreplay_exec_depth > 0 || c->id == CLIENT_ID_AOF) return 0;
    client *cc = server.current_client;
    if (cc == NULL || cc->flag.primary || cc->flag.replica || cc->slot_migration_job) return 0;
    return 1;
}

static int mmlCommandKind(struct serverCommand *cmd) {
    if (cmd->proc == lpushCommand || cmd->proc == rpushCommand || cmd->proc == lpushxCommand || cmd->proc == rpushxCommand)
        return MML_KIND_PUSH;
    if (cmd->proc == lpopCommand || cmd->proc == rpopCommand || cmd->proc == blpopCommand || cmd->proc == brpopCommand ||
        cmd->proc == lmpopCommand || cmd->proc == blmpopCommand)
        return MML_KIND_POP;
    if (cmd->proc == lmoveCommand || cmd->proc == blmoveCommand || cmd->proc == rpoplpushCommand || cmd->proc == brpoplpushCommand)
        return MML_KIND_MOVE;
    if (cmd->proc == linsertCommand) return MML_KIND_INSERT;
    if (cmd->proc == lsetCommand) return MML_KIND_SET;
    if (cmd->proc == lremCommand) return MML_KIND_REM;
    if (cmd->proc == ltrimCommand) return MML_KIND_TRIM;
    return MML_KIND_OTHER;
}

static int mmlWhere(robj *arg, int *where) {
    if (!sdsEncodedObject(arg)) return 0;
    if (!strcasecmp(objectGetVal(arg), "left")) {
        *where = LIST_HEAD;
        return 1;
    }
    if (!strcasecmp(objectGetVal(arg), "right")) {
        *where = LIST_TAIL;
        return 1;
    }
    return 0;
}

/* Add a written key. A key that a pop names twice is added once: it is one list. */
static void mmlCallAddKey(mmListCall *mc, robj *key) {
    if (mc->kind != MML_KIND_MOVE)
        for (int i = 0; i < mc->nkeys; i++)
            if (equalStringObjects(mc->keys[i], key)) return;
    mc->keys = zrealloc(mc->keys, sizeof(robj *) * (mc->nkeys + 1));
    mc->keys[mc->nkeys++] = key;
    incrRefCount(key);
}

/* The keys of a list write and its arguments. mc->arg holds the direction: bit 0 the side of the pop (1: tail),
 * bit 1 the side of the push of a move (1: tail). */
static int mmlCallParse(client *c, mmListCall *mc) {
    struct serverCommand *cmd = c->cmd;
    robj **argv = c->argv;
    int argc = c->argc;
    int from = LIST_HEAD, to = LIST_HEAD;
    switch (mc->kind) {
    case MML_KIND_PUSH:
        mmlCallAddKey(mc, argv[1]);
        mc->arg = (cmd->proc == rpushCommand || cmd->proc == rpushxCommand) ? 1 : 0;
        return 1;
    case MML_KIND_POP:
        if (cmd->proc == lpopCommand || cmd->proc == rpopCommand) {
            mmlCallAddKey(mc, argv[1]);
            mc->arg = cmd->proc == rpopCommand;
            return 1;
        }
        if (cmd->proc == blpopCommand || cmd->proc == brpopCommand) {
            for (int j = 1; j < argc - 1; j++) mmlCallAddKey(mc, argv[j]);
            mc->arg = cmd->proc == brpopCommand;
            return 1;
        } else {
            int first = cmd->proc == lmpopCommand ? 2 : 3;
            long long numkeys;
            if (getLongLongFromObject(argv[first - 1], &numkeys) != C_OK || numkeys <= 0 || numkeys > argc - first - 1) return 0;
            if (!mmlWhere(argv[first + numkeys], &from)) return 0;
            for (int j = first; j < first + numkeys; j++) mmlCallAddKey(mc, argv[j]);
            mc->arg = from == LIST_TAIL;
            return 1;
        }
    case MML_KIND_MOVE:
        if (cmd->proc == rpoplpushCommand || cmd->proc == brpoplpushCommand) {
            from = LIST_TAIL;
            to = LIST_HEAD;
        } else if (argc < 5 || !mmlWhere(argv[3], &from) || !mmlWhere(argv[4], &to)) {
            return 0;
        }
        mmlCallAddKey(mc, argv[1]);
        mmlCallAddKey(mc, argv[2]);
        mc->arg = (from == LIST_TAIL ? 1 : 0) | (to == LIST_TAIL ? 2 : 0);
        return 1;
    case MML_KIND_INSERT:
    case MML_KIND_SET:
    case MML_KIND_REM:
    case MML_KIND_TRIM: mmlCallAddKey(mc, argv[1]); return 1;
    default: {
        getKeysResult result;
        initGetKeysResult(&result);
        int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
        for (int i = 0; i < numkeys; i++) {
            int pos = result.keys[i].pos;
            if (pos > 0 && pos < argc && !(result.keys[i].flags & CMD_KEY_RO)) mmlCallAddKey(mc, argv[pos]);
        }
        getKeysFreeResult(&result);
        return 1;
    }
    }
}

static void mmlCallAddPos(mmListCall *mc, long pos) {
    mc->pos = zrealloc(mc->pos, sizeof(long) * (mc->npos + 1));
    mc->pos[mc->npos++] = pos;
}

/* Before a local list write: record the length of each key and, for LINSERT, LSET, LREM and LTRIM, the positions. */
static void mmlCallPositions(client *c, mmListCall *mc, robj *o) {
    long len = (long)listTypeLength(o);
    if (mc->kind == MML_KIND_INSERT) {
        listTypeIterator *li = listTypeInitIterator(o, 0, LIST_TAIL);
        listTypeEntry entry;
        long i = 0;
        while (listTypeNext(li, &entry)) {
            if (c->argc > 3 && listTypeEqual(&entry, c->argv[3])) {
                mmlCallAddPos(mc, i);
                break;
            }
            i++;
        }
        listTypeReleaseIterator(li);
        mc->arg = c->argc > 2 && sdsEncodedObject(c->argv[2]) && !strcasecmp(objectGetVal(c->argv[2]), "after");
    } else if (mc->kind == MML_KIND_SET) {
        long long index;
        if (c->argc > 2 && getLongLongFromObject(c->argv[2], &index) == C_OK) {
            if (index < 0) index += len;
            if (index >= 0 && index < len) {
                mmlCallAddPos(mc, (long)index);
                robj *v = mmlObjGet(o, (size_t)index);
                mc->old_vh = mmlValueHash(v);
                decrRefCount(v);
            }
        }
    } else if (mc->kind == MML_KIND_REM) {
        long long count;
        if (c->argc < 4 || getLongLongFromObject(c->argv[2], &count) != C_OK) return;
        int from_tail = count < 0;
        if (count < 0) count = -count;
        listTypeIterator *li = listTypeInitIterator(o, from_tail ? -1 : 0, from_tail ? LIST_HEAD : LIST_TAIL);
        listTypeEntry entry;
        long i = from_tail ? len - 1 : 0;
        while (listTypeNext(li, &entry)) {
            if (listTypeEqual(&entry, c->argv[3])) {
                mmlCallAddPos(mc, i);
                if (count && mc->npos == count) break;
            }
            i += from_tail ? -1 : 1;
        }
        listTypeReleaseIterator(li);
    } else if (mc->kind == MML_KIND_TRIM) {
        long long start, end;
        if (c->argc < 4 || getLongLongFromObject(c->argv[2], &start) != C_OK || getLongLongFromObject(c->argv[3], &end) != C_OK) return;
        long ltrim, rtrim;
        if (start < 0) start = len + start;
        if (end < 0) end = len + end;
        if (start < 0) start = 0;
        if (start > end || start >= len) {
            ltrim = len;
            rtrim = 0;
        } else {
            if (end >= len) end = len - 1;
            ltrim = (long)start;
            rtrim = len - (long)end - 1;
        }
        for (long i = 0; i < ltrim; i++) mmlCallAddPos(mc, i);
        for (long i = len - rtrim; i < len; i++) mmlCallAddPos(mc, i);
    }
}

/* Start a local list write of an active multi-master node. An expired key is removed first, as the command does it.
 * A key that waits for its base clock (an expire has no frame) gets it now, as at the end of an execution unit. */
int mmListBeforeCall(client *c, mmListCall *mc) {
    struct serverCommand *cmd = c->cmd;
    mc->active = 0;
    if (cmd == NULL || !(cmd->flags & CMD_WRITE) || !(cmd->acl_categories & ACL_CATEGORY_LIST)) return 0;
    if (cmd->acl_categories & (ACL_CATEGORY_SET | ACL_CATEGORY_SORTEDSET | ACL_CATEGORY_HASH | ACL_CATEGORY_STRING | ACL_CATEGORY_STREAM))
        return 0;
    if (cmd->proc == listopCommand || !mmlLocalContext(c)) return 0;
    memset(mc, 0, sizeof(*mc));
    mc->kind = mmlCommandKind(cmd);
    mc->dbid = c->db->id;
    if (!mmlCallParse(c, mc)) {
        mmListCallRelease(mc);
        return 0;
    }
    mc->before_len = zmalloc(sizeof(long) * (mc->nkeys ? mc->nkeys : 1));
    mc->gens = zmalloc(sizeof(unsigned long long) * (mc->nkeys ? mc->nkeys : 1));
    for (int i = 0; i < mc->nkeys; i++) {
        robj *o = lookupKeyWriteWithFlags(c->db, mc->keys[i], LOOKUP_NOTOUCH | LOOKUP_NOHOTKEYS);
        int is_list = o && o->type == OBJ_LIST;
        mc->before_len[i] = is_list ? (long)listTypeLength(o) : 0;
        mmListState *st = mmlStateGet(mc->dbid, mc->keys[i], is_list ? 1 : 0, NULL);
        mc->gens[i] = st ? st->gen : 0;
        if (i == 0 && o && o->type == OBJ_LIST) mmlCallPositions(c, mc, o);
    }
    if (mml.pending && dictSize(mml.pending)) mmlResolveAll((mmlClock){replicationMMNextLocalClock(), mmlOwnOrigin()}, 1);
    mc->dirty = server.dirty;
    mc->active = 1;
    mml.applying++;
    return 1;
}

static void mmlCallAddOps(mmListCall *mc, robj *key, robj **argv, int argc) {
    mc->ops = zrealloc(mc->ops, sizeof(robj **) * (mc->nops + 1));
    mc->ops_argc = zrealloc(mc->ops_argc, sizeof(int) * (mc->nops + 1));
    mc->ops_key = zrealloc(mc->ops_key, sizeof(robj *) * (mc->nops + 1));
    mc->ops[mc->nops] = argv;
    mc->ops_argc[mc->nops] = argc;
    mc->ops_key[mc->nops] = key;
    incrRefCount(key);
    mc->nops++;
}

/* A list write whose effect on the IDs is not known: the key goes to the peers as a write of the full key. */
static void mmlCallFallback(mmListCall *mc, robj *key) {
    mml.fallbacks++;
    mmListNativeWrite(mc->dbid, key, 0);
    mmlCallAddOps(mc, key, NULL, 0);
}

typedef struct mmlOpBuilder {
    robj **argv;
    int argc;
    int cap;
    mmlClock op;
    mmlClock base;
} mmlOpBuilder;

static void mmlOpPush(mmlOpBuilder *b, robj *o) {
    if (b->argc == b->cap) {
        b->cap = b->cap ? b->cap * 2 : 16;
        b->argv = zrealloc(b->argv, sizeof(robj *) * b->cap);
    }
    b->argv[b->argc++] = o;
}

static void mmlOpInit(mmlOpBuilder *b, robj *key, mmlClock op, mmlClock base) {
    memset(b, 0, sizeof(*b));
    b->op = op;
    b->base = base;
    mmlOpPush(b, createStringObject("LISTOP", 6));
    incrRefCount(key);
    mmlOpPush(b, key);
    mmlOpPush(b, createStringObjectFromLongLong((long long)op.ts));
    mmlOpPush(b, createStringObject(mml.origins[op.origin], sdslen(mml.origins[op.origin])));
    mmlOpPush(b, createStringObjectFromLongLong((long long)base.ts));
    mmlOpPush(b, createStringObject(mml.origins[base.origin], sdslen(mml.origins[base.origin])));
}

static void mmlOpAdd(mmlOpBuilder *b, const char *name, const mmlId *id, robj *value) {
    mmlOpPush(b, createStringObject(name, strlen(name)));
    mmlOpPush(b, mmlIdObject(id, b->op, b->base));
    if (value) {
        incrRefCount(value);
        mmlOpPush(b, value);
    }
}

/* For the delete of the element at index idx of the sequence of a local write: a tombstone and DEL in the LISTOP. The
 * sequence does not change. A write that does not go to the replicas (server.mm_local_removes) is no delete: it makes no
 * tombstone. */
static void mmlLocalDelOp(mmListState *st, mmlOpBuilder *b, size_t idx) {
    mmlId id, copy;
    mmlIdAt(st, idx, &id);
    mmlIdCopy(&copy, &id);
    mmlOpAdd(b, "DEL", &copy, NULL);
    sds k = mmlIdKey(&copy);
    mmlDictDel(st->sets, k);
    mmlDictDel(st->psets, k);
    if (server.mm_local_removes)
        sdsfree(k);
    else
        mmlTombPut(st, k, b->op);
    mmlIdFree(&copy);
}

/* Delete the element at index idx of the sequence of a local write, with a tombstone, and add DEL to the LISTOP. */
static void mmlLocalDel(mmListState *st, mmlOpBuilder *b, size_t idx) {
    mmlLocalDelOp(st, b, idx);
    mmlDeleteAt(st, idx);
}

/* Insert n new elements at index idx of the sequence of a local write. value(i) gives the value of the i-th new element.
 * A push at the head gets IDs below the head element and below the lowest ID that the state inserted (st->lo: a removed
 * element can still be on a peer), a push at the tail IDs above the last element and above st->hi. The bounds have only
 * inserted IDs, not the base IDs: a list with base IDs at the head and inserted IDs at the tail has its head below st->lo. */
static void mmlLocalIns(mmListState *st, mmlOpBuilder *b, size_t idx, long n, int at_head, int at_tail, robj *o) {
    mmlId L, R;
    const mmlId *lp = NULL, *rp = NULL;
    if (at_head) {
        if (st->len) {
            mmlIdAt(st, 0, &R);
            rp = &R;
        }
        if (st->has_bounds && (rp == NULL || mmlIdCmp(&st->lo, rp) < 0)) rp = &st->lo;
    } else if (at_tail) {
        if (st->len) {
            mmlIdAt(st, st->len - 1, &L);
            lp = &L;
        }
        if (st->has_bounds && (lp == NULL || mmlIdCmp(&st->hi, lp) > 0)) lp = &st->hi;
    } else {
        if (idx > 0) {
            mmlIdAt(st, idx - 1, &L);
            lp = &L;
        }
        if (idx < st->len) {
            mmlIdAt(st, idx, &R);
            rp = &R;
        }
    }
    mmlId lcopy, rcopy;
    if (lp) mmlIdCopy(&lcopy, lp);
    if (rp) mmlIdCopy(&rcopy, rp);
    mmlId *ids = zmalloc(sizeof(mmlId) * n);
    mmlAlloc(lp ? &lcopy : NULL, rp ? &rcopy : NULL, n, b->op, ids);
    if (lp) mmlIdFree(&lcopy);
    if (rp) mmlIdFree(&rcopy);
    for (long i = 0; i < n; i++) {
        robj *v = mmlObjGet(o, idx + i);
        mmlOpAdd(b, "INS", &ids[i], v);
        uint64_t vh = mmlValueHash(v);
        decrRefCount(v);
        mmlInsertAt(st, idx + i, &ids[i], vh);
        mmlIdFree(&ids[i]);
    }
    zfree(ids);
}

void mmListAfterCall(client *c, mmListCall *mc) {
    if (!mc->active) return;
    mml.applying--;
    if (server.dirty == mc->dirty) return;
    mc->ts = replicationMMNextLocalClock();
    mmlClock op = {mc->ts, mmlOwnOrigin()};
    serverDb *db = createDatabaseIfNeeded(mc->dbid);
    int same_key = mc->kind == MML_KIND_MOVE && mc->nkeys == 2 && equalStringObjects(mc->keys[0], mc->keys[1]);
    for (int i = 0; i < mc->nkeys; i++) {
        robj *key = mc->keys[i];
        if (same_key && i == 1) break;
        robj *o = dbFind(db, objectGetVal(key));
        if (o && o->type != OBJ_LIST) continue;
        long after = o ? (long)listTypeLength(o) : 0;
        long before = mc->before_len[i];
        int changed = after != before || mc->kind == MML_KIND_SET || mc->kind == MML_KIND_OTHER || same_key;
        if (!changed) continue;
        mmListState *st = mmlStateGet(mc->dbid, key, 0, NULL);
        if (st && mc->gens[i] && st->gen != mc->gens[i]) before = 0;
        if (st == NULL && before == 0) st = mmlStateGet(mc->dbid, key, 2, NULL);
        if (st == NULL || st->pending || (long)st->len != before || mc->kind == MML_KIND_OTHER) {
            mmlCallFallback(mc, key);
            continue;
        }
        mmlOpBuilder b;
        mmlOpInit(&b, key, op, st->base);
        int ok = 1;
        int pop_tail = mc->arg & 1;
        switch (mc->kind) {
        case MML_KIND_PUSH: {
            long n = after - before;
            if (n < 0) {
                ok = 0;
                break;
            }
            if (n == 0) break;
            if (mc->arg & 1)
                mmlLocalIns(st, &b, st->len, n, 0, 1, o);
            else
                mmlLocalIns(st, &b, 0, n, 1, 0, o);
            break;
        }
        case MML_KIND_POP: {
            long n = before - after;
            if (n < 0) {
                ok = 0;
                break;
            }
            for (long j = 0; j < n; j++) mmlLocalDel(st, &b, pop_tail ? st->len - 1 : 0);
            break;
        }
        case MML_KIND_MOVE: {
            int push_tail = (mc->arg & 2) != 0;
            if (same_key) {
                if (before == 0 || after != before) {
                    ok = after == before;
                    break;
                }
                mmlLocalDel(st, &b, pop_tail ? st->len - 1 : 0);
                mmlLocalIns(st, &b, push_tail ? st->len : 0, 1, !push_tail, push_tail, o);
            } else if (i == 0) {
                long n = before - after;
                if (n < 0 || n > 1) {
                    ok = 0;
                    break;
                }
                if (n == 1) mmlLocalDel(st, &b, pop_tail ? st->len - 1 : 0);
            } else {
                long n = after - before;
                if (n < 0 || n > 1) {
                    ok = 0;
                    break;
                }
                if (n == 1) mmlLocalIns(st, &b, push_tail ? st->len : 0, 1, !push_tail, push_tail, o);
            }
            break;
        }
        case MML_KIND_INSERT:
            if (after == before) break;
            if (after != before + 1 || mc->npos != 1) {
                ok = 0;
                break;
            }
            mmlLocalIns(st, &b, (size_t)(mc->pos[0] + (mc->arg ? 1 : 0)), 1, 0, 0, o);
            break;
        case MML_KIND_SET: {
            if (mc->npos != 1 || after != before) {
                ok = 0;
                break;
            }
            mmlId id, copy;
            mmlIdAt(st, (size_t)mc->pos[0], &id);
            mmlIdCopy(&copy, &id);
            robj *v = mmlObjGet(o, (size_t)mc->pos[0]);
            mmlOpAdd(&b, "SET", &copy, v);
            mmlValueChanged(st, (size_t)mc->pos[0], mc->old_vh, mmlValueHash(v));
            decrRefCount(v);
            mmlClockPut(st, &st->sets, mmlIdKey(&copy), op, 0);
            mmlIdFree(&copy);
            break;
        }
        case MML_KIND_REM:
        case MML_KIND_TRIM: {
            if (before - after != mc->npos) {
                ok = 0;
                break;
            }
            size_t *idx = zmalloc(sizeof(size_t) * (mc->npos ? mc->npos : 1));
            for (long j = 0; j < mc->npos; j++) idx[j] = (size_t)mc->pos[j];
            qsort(idx, mc->npos, sizeof(size_t), mmlSizeCmp);
            for (long j = 0; j < mc->npos; j++) mmlLocalDelOp(st, &b, idx[j]);
            mmlSeqDeleteSorted(st, idx, mc->npos);
            zfree(idx);
            break;
        }
        }
        if (!ok || (long)st->len != after) {
            for (int j = 0; j < b.argc; j++) decrRefCount(b.argv[j]);
            zfree(b.argv);
            serverLog(LL_WARNING, "MM list: the change of a list by %s is not known. The key goes to the peers as a write of the full key.", c->cmd->fullname);
            mmlCallFallback(mc, key);
            continue;
        }
        if (b.argc > 6)
            mmlCallAddOps(mc, key, b.argv, b.argc);
        else {
            for (int j = 0; j < b.argc; j++) decrRefCount(b.argv[j]);
            zfree(b.argv);
        }
    }
}

/* Propagate a local list write: a LISTOP for each written key, or a write of the full key. All have the clock of the
 * write: a key that waits for its base clock gets it from the first propagated command. */
void mmListPropagate(mmListCall *mc, int target, int slot) {
    mml.propagating++;
    for (int i = 0; i < mc->nops; i++) {
        if (mc->ops[i] == NULL) {
            int argc;
            robj **argv = replicationMMFullKeyArgv(mc->dbid, mc->ops_key[i], &argc);
            server.mm_op_ts = mc->ts;
            alsoPropagate(mc->dbid, argv, argc, target, slot);
            for (int j = 0; j < argc; j++) decrRefCount(argv[j]);
            zfree(argv);
        } else {
            server.mm_op_ts = mc->ts;
            alsoPropagate(mc->dbid, mc->ops[i], mc->ops_argc[i], target, slot);
        }
    }
    server.mm_op_ts = 0;
    mml.propagating--;
}

/* A list write of an active multi-master node that does not come from a list command of a client (a module that
 * replicates a list command itself, for example) goes out as a write of the full key, so the list IDs stay the same on
 * all nodes. Return 1 if the write was propagated here. */
int mmListNativePropagate(int dbid, robj **argv, int argc, int target, int slot) {
    if (mml.propagating || server.loading || server.rreplay_exec_depth > 0 || argc < 2) return 0;
    client *cc = server.current_client;
    if (cc && (cc->flag.primary || cc->flag.replica || cc->slot_migration_job || cc->id == CLIENT_ID_AOF)) return 0;
    struct serverCommand *cmd = lookupCommandOrOriginal(argv, argc);
    if (cmd == NULL || cmd->proc == listopCommand || !(cmd->flags & CMD_WRITE) || !(cmd->acl_categories & ACL_CATEGORY_LIST)) return 0;
    if (cmd->acl_categories & (ACL_CATEGORY_SET | ACL_CATEGORY_SORTEDSET | ACL_CATEGORY_HASH | ACL_CATEGORY_STRING | ACL_CATEGORY_STREAM))
        return 0;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(cmd, argv, argc, GET_KEYSPEC_DEFAULT, &result);
    mml.propagating++;
    mml.fallbacks++;
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos <= 0 || pos >= argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        int fargc;
        mmListNativeWrite(dbid, argv[pos], 0);
        robj **fargv = replicationMMFullKeyArgv(dbid, argv[pos], &fargc);
        alsoPropagate(dbid, fargv, fargc, target, slot);
        for (int j = 0; j < fargc; j++) decrRefCount(fargv[j]);
        zfree(fargv);
    }
    mml.propagating--;
    getKeysFreeResult(&result);
    return 1;
}

void mmListCallRelease(mmListCall *mc) {
    for (int i = 0; i < mc->nkeys; i++) decrRefCount(mc->keys[i]);
    for (int i = 0; i < mc->nops; i++) {
        if (mc->ops[i]) {
            for (int j = 0; j < mc->ops_argc[i]; j++) decrRefCount(mc->ops[i][j]);
            zfree(mc->ops[i]);
        }
        decrRefCount(mc->ops_key[i]);
    }
    zfree(mc->keys);
    zfree(mc->before_len);
    zfree(mc->gens);
    zfree(mc->pos);
    zfree(mc->ops);
    zfree(mc->ops_argc);
    zfree(mc->ops_key);
    memset(mc, 0, sizeof(*mc));
}

/* ---------------------------------------------------------------------------------------------------------------- */

typedef struct mmlWriter {
    sds body;
    sds table;
    uint32_t ntable;
    int32_t *map;
} mmlWriter;

static void mmlPutU8(sds *s, uint8_t v) {
    *s = sdscatlen(*s, &v, 1);
}

static void mmlPutU32(sds *s, uint32_t v) {
    unsigned char b[4] = {(unsigned char)(v >> 24), (unsigned char)(v >> 16), (unsigned char)(v >> 8), (unsigned char)v};
    *s = sdscatlen(*s, b, 4);
}

static void mmlPutU64(sds *s, uint64_t v) {
    mmlPutU32(s, (uint32_t)(v >> 32));
    mmlPutU32(s, (uint32_t)v);
}

static uint32_t mmlWOrigin(mmlWriter *w, uint32_t origin) {
    if (w->map[origin] < 0) {
        w->map[origin] = (int32_t)w->ntable++;
        mmlPutU32(&w->table, (uint32_t)sdslen(mml.origins[origin]));
        w->table = sdscatsds(w->table, mml.origins[origin]);
    }
    return (uint32_t)w->map[origin];
}

static void mmlWClock(mmlWriter *w, mmlClock c) {
    mmlPutU64(&w->body, c.ts);
    mmlPutU32(&w->body, mmlWOrigin(w, c.origin));
}

static void mmlWId(mmlWriter *w, const mmlId *id) {
    mmlPutU32(&w->body, id->depth);
    for (uint32_t i = 0; i <= id->depth; i++) {
        mmlLevel l;
        mmlIdLevel(id, i, &l);
        mmlPutU64(&w->body, l.digit);
        mmlWClock(w, (mmlClock){l.ts, l.origin});
    }
}

/* The encoder of the state of a list. phase: the part that comes next, chunk: its next chunk, di: the open table of the
 * part. */
typedef struct mmlEncoder {
    mmSnapEncoder enc;
    const mmListState *st;
    mmlWriter w;
    int phase;
    size_t chunk;
    dictIterator *di;
} mmlEncoder;

enum {
    MML_ENC_HEAD,
    MML_ENC_CHUNKS,
    MML_ENC_TOMBS,
    MML_ENC_SETS,
    MML_ENC_PSETS,
    MML_ENC_BVALS,
    MML_ENC_END
};

#define MML_ENC_TIME_CHECK 64

static int mmlEncoderLate(uint64_t deadline) {
    return deadline && getMonotonicUs() >= deadline;
}

static void mmlEncodeHead(mmlWriter *w, const mmListState *st) {
    mmlWClock(w, st->base);
    mmlPutU8(&w->body, (uint8_t)((st->pending ? 1 : 0) | (st->native ? 2 : 0) | (st->evicted ? 4 : 0) |
                                 (st->removed ? 8 : 0) | (st->removed == 2 ? 16 : 0) | (st->unknown ? 32 : 0)));
    mmlPutU64(&w->body, st->floor);
    mmlPutU8(&w->body, (uint8_t)st->has_bounds);
    if (st->has_bounds) {
        mmlWId(w, &st->lo);
        mmlWId(w, &st->hi);
    }
    mmlPutU64(&w->body, st->len);
    mmlPutU32(&w->body, (uint32_t)st->nchunks);
}

static void mmlEncodeChunk(mmlWriter *w, const mmlChunk *ch) {
    replicationMMMergeYield(MML_CHUNK);
    mmlPutU8(&w->body, (uint8_t)ch->base);
    mmlPutU32(&w->body, ch->count);
    if (ch->base)
        mmlPutU64(&w->body, ch->first);
    else
        for (uint32_t j = 0; j < ch->count; j++) mmlWId(w, &ch->ids[j]);
}

static void mmlEncodeTableEntry(mmlWriter *w, int phase, dictEntry *de) {
    if (phase == MML_ENC_BVALS) {
        w->body = sdscatsds(w->body, dictGetKey(de));
        mmlPutU64(&w->body, dictGetUnsignedIntegerVal(de));
        return;
    }
    mmlId id;
    mmlIdFromKey(dictGetKey(de), &id);
    mmlWId(w, &id);
    mmlIdFree(&id);
    if (phase != MML_ENC_PSETS) {
        mmlWClock(w, *(mmlClock *)dictGetVal(de));
        return;
    }
    mmlPendingSet *ps = dictGetVal(de);
    mmlWClock(w, ps->clock);
    mmlPutU32(&w->body, (uint32_t)sdslen(ps->value));
    w->body = sdscatsds(w->body, ps->value);
}

/* Encode the table d as the part e->phase. Return 0 at the deadline: the next call goes on. The iterator is safe, so a
 * lookup between two calls does not move the entries. */
static int mmlEncodeTable(mmlEncoder *e, dict *d, uint64_t deadline) {
    if (e->di == NULL) {
        mmlPutU32(&e->w.body, d ? (uint32_t)dictSize(d) : 0);
        if (d == NULL) return 1;
        e->di = dictGetSafeIterator(d);
    }
    dictEntry *de;
    for (unsigned long i = 1; (de = dictNext(e->di)) != NULL; i++) {
        mmlEncodeTableEntry(&e->w, e->phase, de);
        if (i % MML_ENC_TIME_CHECK == 0 && mmlEncoderLate(deadline)) return 0;
    }
    dictReleaseIterator(e->di);
    e->di = NULL;
    return 1;
}

static int mmlEncoderStep(mmSnapEncoder *enc, uint64_t deadline) {
    mmlEncoder *e = (mmlEncoder *)enc;
    const mmListState *st = e->st;
    dict *tables[MML_ENC_END] = {[MML_ENC_TOMBS] = st->tombs, [MML_ENC_SETS] = st->sets, [MML_ENC_PSETS] = st->psets, [MML_ENC_BVALS] = st->bvals};
    if (e->phase == MML_ENC_HEAD) {
        mmlEncodeHead(&e->w, st);
        e->phase++;
    }
    while (e->phase == MML_ENC_CHUNKS) {
        if (e->chunk == st->nchunks) {
            e->phase++;
            break;
        }
        mmlEncodeChunk(&e->w, &st->chunks[e->chunk++]);
        if (mmlEncoderLate(deadline)) return 0;
    }
    for (; e->phase < MML_ENC_END; e->phase++)
        if (!mmlEncodeTable(e, tables[e->phase], deadline)) return 0;
    enc->out = sdsempty();
    mmlPutU8(&enc->out, MML_ENC_VERSION);
    mmlPutU32(&enc->out, e->w.ntable);
    enc->out = sdscatsds(enc->out, e->w.table);
    enc->out = sdscatsds(enc->out, e->w.body);
    return 1;
}

static void mmlEncoderClear(mmlEncoder *e) {
    if (e->di) dictReleaseIterator(e->di);
    sdsfree(e->w.table);
    sdsfree(e->w.body);
    zfree(e->w.map);
    sdsfree(e->enc.out);
}

static void mmlEncoderRelease(mmSnapEncoder *enc) {
    mmlEncoderClear((mmlEncoder *)enc);
    zfree(enc);
}

static void mmlEncoderInit(mmlEncoder *e, const mmListState *st) {
    *e = (mmlEncoder){.enc = {mmlEncoderStep, mmlEncoderRelease, NULL},
                      .st = st,
                      .w = {sdsempty(), sdsempty(), 0, zmalloc(sizeof(int32_t) * mml.norigins)}};
    for (uint32_t i = 0; i < mml.norigins; i++) e->w.map[i] = -1;
}

/* Binary form of the state of a key: version, origin table, then the body (base clock, flags (bit 0 pending, bit 1
 * native, bit 2 evicted, bit 3 removed, bit 4 removed without the lazy free, bit 5 unknown), floor, bounds, IDs, tombstones, set
 * clocks, pending sets, base values). Origins in the body are indexes into the table of the encoding.
 * The hashes of the values of inserted IDs are not in it: the load computes them from the list. */
static sds mmlEncode(const mmListState *st) {
    mmlEncoder e;
    mmlEncoderInit(&e, st);
    mmlEncoderStep(&e.enc, 0);
    sds out = e.enc.out;
    e.enc.out = NULL;
    mmlEncoderClear(&e);
    return out;
}

/* A forkless save (mm_snapshot.c): the table of the states, and the digest term, the number of elements to encode and
 * the encoder of a state. */
dict *mmListSnapTable(void) {
    return mml.states;
}

/* A number that changes with the list state of the composed key mk: 0 if it has none. */
uint64_t mmListStateMark(const char *mk) {
    dictEntry *de = mml.states ? dictFind(mml.states, mk) : NULL;
    mmListState *st = de ? dictGetVal(de) : NULL;
    if (st == NULL) return 0;
    return ((st->dterm * 31 + st->eterm) * 31 + st->len) * 31 + (st->pending ? 2 : 0) + (st->evicted ? 1 : 0) + 4;
}

uint64_t mmListSnapTerm(void *state) {
    return ((mmListState *)state)->dterm;
}

size_t mmListSnapWeight(void *state) {
    const mmListState *st = state;
    size_t n = st->nchunks * MML_CHUNK < st->len ? st->nchunks * MML_CHUNK : st->len;
    return n + (st->tombs ? dictSize(st->tombs) : 0) + (st->sets ? dictSize(st->sets) : 0) +
           (st->psets ? dictSize(st->psets) : 0) + (st->bvals ? dictSize(st->bvals) : 0);
}

mmSnapEncoder *mmListSnapEncoder(void *state) {
    mmlEncoder *e = zmalloc(sizeof(*e));
    mmlEncoderInit(e, state);
    return &e->enc;
}

typedef struct mmlReader {
    const unsigned char *p;
    const unsigned char *end;
    int err;
    uint32_t *map;
    uint32_t nmap;
} mmlReader;

static uint64_t mmlGetN(mmlReader *r, int n) {
    if (r->err || r->end - r->p < n) {
        r->err = 1;
        return 0;
    }
    uint64_t v = 0;
    for (int i = 0; i < n; i++) v = (v << 8) | r->p[i];
    r->p += n;
    return v;
}

static mmlClock mmlRClock(mmlReader *r) {
    mmlClock c;
    c.ts = mmlGetN(r, 8);
    uint32_t o = (uint32_t)mmlGetN(r, 4);
    if (o >= r->nmap) {
        r->err = 1;
        o = 0;
    }
    c.origin = r->err ? 0 : r->map[o];
    return c;
}

static int mmlRId(mmlReader *r, mmlId *id) {
    uint32_t depth = (uint32_t)mmlGetN(r, 4);
    if (r->err || depth > 1u << 20 || (size_t)(r->end - r->p) < (size_t)(depth + 1) * 20) {
        r->err = 1;
        return C_ERR;
    }
    mmlLevel *levels = zmalloc(sizeof(mmlLevel) * (depth + 1));
    for (uint32_t i = 0; i <= depth; i++) {
        levels[i].digit = mmlGetN(r, 8);
        mmlClock c = mmlRClock(r);
        levels[i].ts = c.ts;
        levels[i].origin = c.origin;
    }
    if (r->err) {
        zfree(levels);
        return C_ERR;
    }
    mmlIdFromLevels(id, levels, depth + 1);
    zfree(levels);
    return C_OK;
}

static int mmlRKeyedClocks(mmlReader *r, mmListState *st, dict **d, int tombs) {
    uint32_t n = (uint32_t)mmlGetN(r, 4);
    for (uint32_t i = 0; i < n && !r->err; i++) {
        mmlId id;
        if (mmlRId(r, &id) != C_OK) return C_ERR;
        mmlClock c = mmlRClock(r);
        sds k = mmlIdKey(&id);
        mmlIdFree(&id);
        size_t before = *d ? dictSize(*d) : 0;
        mmlClockPut(st, d, k, c, 1);
        if (tombs) mml.tombstones += dictSize(*d) - before;
    }
    return r->err ? C_ERR : C_OK;
}

static mmListState *mmlDecode(const char *buf, size_t len) {
    mmlReader r = {(const unsigned char *)buf, (const unsigned char *)buf + len, 0, NULL, 0};
    uint64_t version = mmlGetN(&r, 1);
    if (version != 1 && version != MML_ENC_VERSION) return NULL;
    uint32_t ntable = (uint32_t)mmlGetN(&r, 4);
    if (r.err || ntable > len) return NULL;
    r.map = zmalloc(sizeof(uint32_t) * (ntable ? ntable : 1));
    r.nmap = ntable;
    for (uint32_t i = 0; i < ntable; i++) {
        uint32_t olen = (uint32_t)mmlGetN(&r, 4);
        if (r.err || (size_t)(r.end - r.p) < olen) {
            zfree(r.map);
            return NULL;
        }
        r.map[i] = mmlOrigin((const char *)r.p, olen);
        r.p += olen;
    }
    mmListState *st = zcalloc(sizeof(*st));
    st->gen = ++mml.gen;
    st->base = mmlRClock(&r);
    uint8_t flags = (uint8_t)mmlGetN(&r, 1);
    st->pending = flags & 1;
    st->native = (flags & 2) != 0;
    st->evicted = (flags & 4) != 0;
    st->removed = flags & 8 ? (flags & 16 ? 2 : 1) : 0;
    st->unknown = (flags & 32) != 0;
    st->floor = mmlGetN(&r, 8);
    st->has_bounds = (int)mmlGetN(&r, 1);
    if (st->has_bounds && !r.err) {
        if (mmlRId(&r, &st->lo) != C_OK) {
            st->has_bounds = 0;
            goto err;
        }
        if (mmlRId(&r, &st->hi) != C_OK) {
            mmlIdFree(&st->lo);
            st->has_bounds = 0;
            goto err;
        }
    }
    uint64_t total = mmlGetN(&r, 8);
    uint32_t nchunks = (uint32_t)mmlGetN(&r, 4);
    for (uint32_t k = 0; k < nchunks && !r.err; k++) {
        replicationMMMergeYield(MML_CHUNK);
        int base = (int)mmlGetN(&r, 1);
        uint32_t count = (uint32_t)mmlGetN(&r, 4);
        if (r.err || count == 0 || (!base && count > MML_CHUNK)) goto err;
        mmlChunk *ch = mmlChunkInsert(st, st->nchunks);
        if (base) {
            ch->base = 1;
            ch->first = mmlGetN(&r, 8);
            ch->count = count;
        } else {
            mmlChunkMakeExplicit(ch);
            for (uint32_t j = 0; j < count; j++) {
                if (mmlRId(&r, &ch->ids[j]) != C_OK) goto err;
                ch->count++;
                mml.explicit_ids++;
            }
        }
        st->len += count;
    }
    if (r.err || st->len != total) goto err;
    mmlId prev = {0};
    int have_prev = 0;
    for (size_t k = 0; k < st->nchunks; k++) {
        replicationMMMergeYield(MML_CHUNK);
        for (uint32_t off = 0; off < st->chunks[k].count; off++) {
            mmlId cur;
            mmlChunkId(st, &st->chunks[k], off, &cur);
            if (have_prev && mmlIdCmp(&prev, &cur) >= 0) goto err;
            prev = cur;
            have_prev = 1;
        }
    }
    if (mmlRKeyedClocks(&r, st, &st->tombs, 1) != C_OK || mmlRKeyedClocks(&r, st, &st->sets, 0) != C_OK) goto err;
    uint32_t npsets = (uint32_t)mmlGetN(&r, 4);
    for (uint32_t i = 0; i < npsets && !r.err; i++) {
        mmlId id;
        if (mmlRId(&r, &id) != C_OK) goto err;
        mmlClock c = mmlRClock(&r);
        uint32_t vlen = (uint32_t)mmlGetN(&r, 4);
        if (r.err || (size_t)(r.end - r.p) < vlen) {
            mmlIdFree(&id);
            goto err;
        }
        if (st->psets == NULL) st->psets = dictCreate(&mmlPendingSetDictType);
        mmlPendingSet *ps = zmalloc(sizeof(*ps));
        ps->clock = c;
        ps->value = sdsnewlen(r.p, vlen);
        r.p += vlen;
        sds k = mmlIdKey(&id);
        mmlIdFree(&id);
        if (dictAdd(st->psets, k, ps) != DICT_OK) {
            sdsfree(k);
            sdsfree(ps->value);
            zfree(ps);
        }
    }
    uint32_t nbvals = version >= 2 ? (uint32_t)mmlGetN(&r, 4) : 0;
    for (uint32_t i = 0; i < nbvals && !r.err; i++) {
        uint64_t idx = mmlGetN(&r, 8);
        uint64_t c = mmlGetN(&r, 8);
        if (r.err || c == 0) goto err;
        if (st->bvals == NULL) st->bvals = dictCreate(&mmlSdsSetType);
        sds k = mmlBaseValKey(idx);
        dictEntry *de = dictAddRaw(st->bvals, k, NULL);
        if (de == NULL) {
            sdsfree(k);
            goto err;
        }
        dictSetUnsignedIntegerVal(de, c);
    }
    if (r.err || r.p != r.end) goto err;
    zfree(r.map);
    mmlDigestRecalc(st);
    return st;
err:
    zfree(r.map);
    mmlStateFree(st);
    return NULL;
}

int mmListHasState(const char *mvcc_key, size_t len) {
    if (mml.states == NULL) return 0;
    sds mk = sdsnewlen(mvcc_key, len);
    int found = mmlFindState(mk) != NULL;
    sdsfree(mk);
    return found;
}

char *mmListEncodeState(const char *mvcc_key, size_t len) {
    sds mk = sdsnewlen(mvcc_key, len);
    mmListState *st = mmlFindState(mk);
    sdsfree(mk);
    return st ? mmlEncode(st) : NULL;
}

/* The list of the key of st, or NULL. */
static robj *mmlStateList(const mmListState *st) {
    int d = mmlComposedDb(st->mk, sdslen(st->mk));
    if (d < 0 || d >= server.dbnum || server.db[d] == NULL) return NULL;
    sds name = sdsnewlen(st->mk + sizeof(uint64_t), sdslen(st->mk) - sizeof(uint64_t));
    robj *o = dbFind(server.db[d], name);
    sdsfree(name);
    return o && o->type == OBJ_LIST ? o : NULL;
}

/* Walk the list o with the sequence of st. check 0: set the value hash of each inserted ID. check 1: return 0 if a
 * value hash is not the hash of the value in o. */
static int mmlWalkValues(mmListState *st, robj *o, int check) {
    int ok = 1;
    listTypeIterator *li = listTypeInitIterator(o, 0, LIST_TAIL);
    listTypeEntry entry;
    for (size_t k = 0; k < st->nchunks && ok; k++) {
        mmlChunk *ch = &st->chunks[k];
        for (uint32_t off = 0; off < ch->count && ok; off++) {
            if (!listTypeNext(li, &entry)) {
                ok = 0;
                break;
            }
            if (ch->base || mmlIdIsBase(st, &ch->ids[off])) continue;
            robj *v = listTypeGet(&entry);
            uint64_t vh = mmlValueHash(v);
            decrRefCount(v);
            if (check)
                ok = ch->ids[off].vh == vh;
            else
                ch->ids[off].vh = vh;
        }
    }
    listTypeReleaseIterator(li);
    return ok;
}

/* Put the decoded state st in the table of the states, in place of the state of the key (mmListLoadState()). */
static void mmlStateInstall(const char *mvcc_key, size_t keylen, mmListState *st, robj *list) {
    if (mml.states == NULL) mml.states = dictCreate(&mmlStateDictType);
    server.mm_list_tracking = 1;
    sds mk = sdsnewlen(mvcc_key, keylen);
    mmSnapBefore(MM_SNAP_LISTS, mk);
    if (mml.pending) dictDelete(mml.pending, mk);
    dictEntry *de = dictFind(mml.states, mk);
    if (de) {
        mmlStateFree(dictGetVal(de));
        dictSetVal(mml.states, de, st);
    } else {
        dictAdd(mml.states, sdsdup(mk), st);
    }
    st->mk = sdsdup(mk);
    robj *o = list ? list : mmlStateList(st);
    if (o && o->type == OBJ_LIST && listTypeLength(o) == st->len) {
        mmlWalkValues(st, o, 0);
        mmlDigestRecalc(st);
    }
    mmlDigestSync(st);
    if (st->pending) mmlPendingAdd(mk);
    sdsfree(mk);
}

/* Set the state of a key from its binary form (RDB AUX field, MVCCSTATE LIST, slot migration, merge). The list value
 * gives the value hashes of the inserted IDs: list, if not NULL (a merge takes the state before the load adds the value
 * to the database), else the list of the key in the database. */
int mmListLoadState(const char *mvcc_key, size_t keylen, const char *buf, size_t len, robj *list) {
    mmListState *st = mmlDecode(buf, len);
    if (st == NULL) return C_ERR;
    mmlStateInstall(mvcc_key, keylen, st, list);
    return C_OK;
}

/* 1 if each entry of the base values of st is for a base ID in its sequence. */
static int mmlBaseValsValid(const mmListState *st) {
    if (st->bvals == NULL) return 1;
    int ok = 1;
    dictIterator *di = dictGetIterator(st->bvals);
    dictEntry *de;
    while (ok && (de = dictNext(di)) != NULL) {
        uint64_t be;
        memcpy(&be, dictGetKey(de), sizeof(be));
        mmlId id = {MML_BASE + ntohu64(be) * MML_STEP, st->base.ts, st->base.origin, 0, NULL, 0};
        size_t at;
        ok = mmlFind(st, &id, &at);
    }
    dictReleaseIterator(di);
    return ok;
}

/* DEBUG MM-TOMBSTONE-CHECK: add the count and the bytes of the tombstones and set clocks of all list states. */
void mmListClockState(unsigned long long *count, unsigned long long *bytes) {
    if (mml.states == NULL) return;
    dictIterator *di = dictGetIterator(mml.states);
    dictEntry *de, *ce;
    while ((de = dictNext(di)) != NULL) {
        mmListState *st = dictGetVal(de);
        dict *tables[2] = {st->tombs, st->sets};
        for (int i = 0; i < 2; i++) {
            if (tables[i] == NULL) continue;
            dictIterator *ci = dictGetIterator(tables[i]);
            while ((ce = dictNext(ci)) != NULL) {
                *count += 1;
                *bytes += (unsigned long long)mmlClockBytes(dictGetKey(ce));
            }
            dictReleaseIterator(ci);
        }
    }
    dictReleaseIterator(di);
}

/* DEBUG MM-DIGEST-CHECK: check each list state. The chunk counts give its length, its length is the length of the list,
 * the chunk array has room for cap chunks, each base value is for a base ID in the sequence, and its content term
 * computed again from its sequence, its base values and the values of its list is the term in the digest.
 * Return 0 and set *err on the first error. */
int mmListCheck(char **err) {
    *err = NULL;
    if (mml.states == NULL) return 1;
    int ok = 1;
    dictIterator *di = dictGetIterator(mml.states);
    dictEntry *de;
    while (ok && (de = dictNext(di)) != NULL) {
        mmListState *st = dictGetVal(de);
        robj *o = mmlStateList(st);
        size_t olen = o ? listTypeLength(o) : 0;
        const char *what = NULL;
        uint64_t dbase = st->dbase, dexp = st->dexp, dval = st->dval;
        size_t seq = 0;
        for (size_t k = 0; k < st->nchunks; k++) seq += st->chunks[k].count;
        if (olen != st->len || seq != st->len) {
            what = "length";
        } else if (st->chunks && st->cap > zmalloc_usable_size(st->chunks) / sizeof(mmlChunk)) {
            what = "chunk array size";
        } else if (!mmlBaseValsValid(st)) {
            what = "base value of a missing element";
        } else if (o && !mmlWalkValues(st, o, 1)) {
            what = "value hash";
        } else {
            mmlDigestRecalc(st);
            if (st->dbase != dbase || st->dexp != dexp || st->dval != dval)
                what = "term parts";
            else if (mmlEpochTerm(st) != st->eterm || mmlDigestTerm(st, st->eterm) != st->dterm)
                what = "term";
        }
        st->dbase = dbase;
        st->dexp = dexp;
        st->dval = dval;
        if (what) {
            sds name = sdscatrepr(sdsempty(), st->mk + sizeof(uint64_t), sdslen(st->mk) - sizeof(uint64_t));
            sds e = sdscatprintf(sdsempty(), "list %s of key %s", what, name);
            *err = zstrdup(e);
            sdsfree(e);
            sdsfree(name);
            ok = 0;
        }
    }
    dictReleaseIterator(di);
    return ok;
}

void mmListDropState(const char *mvcc_key, size_t len) {
    if (mml.states == NULL) return;
    sds mk = sdsnewlen(mvcc_key, len);
    mmlDropState(mk);
    sdsfree(mk);
}

/* A LIST item of the AOF or of the primary (MVCCSTATE): load the state buf of a key. The state of a list that the node
 * removed without a delete does not go in if the list is not the list of the state: the AOF or the replica did not get
 * the remove (a script after server.set_repl(), a module) and keeps the list with its state. */
int mmListLoadItem(const char *mvcc_key, size_t keylen, const char *buf, size_t len) {
    mmListState *st = mmlDecode(buf, len);
    if (st == NULL) return C_ERR;
    if (st->evicted) {
        st->mk = sdsnewlen(mvcc_key, keylen);
        robj *o = mmlStateList(st);
        sdsfree(st->mk);
        st->mk = NULL;
        if (o && (o->type != OBJ_LIST || listTypeLength(o) != st->len)) {
            mmlStateFree(st);
            return C_OK;
        }
    }
    mmlStateInstall(mvcc_key, keylen, st, NULL);
    return C_OK;
}

/* Return 1 one time after this node removed the list of the key without a delete: the AOF then gets the full state. */
int mmListAofAnnounce(const char *mvcc_key, size_t len) {
    if (mml.states == NULL) return 0;
    sds mk = sdsnewlen(mvcc_key, len);
    mmListState *st = mmlFindState(mk);
    sdsfree(mk);
    if (st == NULL || !st->announce) return 0;
    st->announce = 0;
    return 1;
}

/* The base clock of a key that waits for it (MVCCSTATE LISTBASE of the AOF or of the primary). */
int mmListApplyBase(const char *mvcc_key, size_t keylen, uint64_t ts, const char *origin) {
    sds mk = sdsnewlen(mvcc_key, keylen);
    mmListState *st = mmlFindState(mk);
    if (st && st->pending) mmlResolve(mk, st, (mmlClock){ts, mmlOrigin(origin, strlen(origin))});
    sdsfree(mk);
    return C_OK;
}

int mmListBase(const char *mvcc_key, size_t len, uint64_t *ts, const char **origin) {
    sds mk = sdsnewlen(mvcc_key, len);
    mmListState *st = mmlFindState(mk);
    sdsfree(mk);
    if (st == NULL || st->pending) return 0;
    *ts = st->base.ts;
    *origin = mml.origins[st->base.origin];
    return 1;
}

/* Return the clock of the newest list write of the key that its state still shows (an insert, a set or a remove of an
 * element), and its origin in *origin. 0 if there is none. The write of the full key (the base clock) does not count.
 * O(N) for N elements that list writes inserted. */
uint64_t mmListNewestWrite(int dbid, robj *key, const char **origin) {
    mmListState *st = mmlStateGet(dbid, key, 0, NULL);
    if (st == NULL) return 0;
    mmlClock newest = {0, 0};
    for (size_t k = 0; k < st->nchunks; k++) {
        const mmlChunk *ch = &st->chunks[k];
        for (uint32_t j = 0; !ch->base && j < ch->count; j++) {
            mmlClock c = mmlIdClock(&ch->ids[j]);
            if (mmlClockCmp(c, newest) > 0) newest = c;
        }
    }
    dict *clocks[] = {st->tombs, st->sets};
    for (int i = 0; i < 2; i++) {
        if (clocks[i] == NULL) continue;
        dictIterator *di = dictGetIterator(clocks[i]);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            mmlClock *c = dictGetVal(de);
            if (mmlClockCmp(*c, newest) > 0) newest = *c;
        }
        dictReleaseIterator(di);
    }
    if (newest.ts) *origin = mml.origins[newest.origin];
    return newest.ts;
}

unsigned long mmListStateCount(void) {
    return mml.states ? dictSize(mml.states) : 0;
}

int mmListForEach(int (*fn)(const char *mvcc_key, size_t len, void *privdata), void *privdata) {
    if (mml.states == NULL) return C_OK;
    dictIterator *di = dictGetSafeIterator(mml.states);
    dictEntry *de;
    int ret = C_OK;
    while (ret == C_OK && (de = dictNext(di)) != NULL) {
        sds mk = dictGetKey(de);
        ret = fn(mk, sdslen(mk), privdata);
    }
    dictReleaseIterator(di);
    return ret;
}

/* ---------------------------------------------------------------------------------------------------------------- */

static mmListState *mmlStateForClock(int dbid, robj *key, uint64_t ts, const char *tie_break, mmlClock *w) {
    mmListState *st = mmlStateGet(dbid, key, 0, NULL);
    if (st == NULL || st->pending || st->native) return NULL;
    *w = (mmlClock){ts, mmlTieBreakOrigin(tie_break)};
    return mmlClockCmp(*w, st->base) > 0 ? st : NULL;
}

/* Return 1 if an old write of the full key with clock (ts, tie_break) is concurrent with the list writes of the key:
 * it is newer than the base clock. */
int mmListKeyIsConcurrent(int dbid, robj *key, uint64_t ts, const char *tie_break) {
    mmlClock w;
    return mmlStateForClock(dbid, key, ts, tie_break, &w) != NULL;
}

static void mmlExecOps(int dbid, mmlOpBuilder *b) {
    if (b->argc > 6)
        replicationMMExecLocal(dbid, b->argv, b->argc);
    else {
        for (int j = 0; j < b->argc; j++) decrRefCount(b->argv[j]);
        zfree(b->argv);
    }
    b->argv = NULL;
    b->argc = b->cap = 0;
}

/* Run the operations of b as LISTOP commands with the clocks of b. All operations carry their IDs and clocks, so the
 * result is the same as one LISTOP: the INS come before the tombstones, so a batch empties the list only if the full
 * LISTOP empties it. Between two batches a merge processes events (replicationMMMergeYield()). A batch has
 * MML_MERGE_BATCH operations, or one operation for each MML_BATCH_CHUNKS chunks of the list if that is more: a batch
 * builds the index of the chunks again, so the cost of the index for each operation stays constant. */
static void mmlExecOpsBatched(int dbid, mmlOpBuilder *b) {
    if (b->argc <= 6) {
        mmlExecOps(dbid, b);
        return;
    }
    int j = 6;
    while (j < b->argc) {
        int start = j, nops = 0;
        mmListState *st = mmlStateGet(dbid, b->argv[1], 0, NULL);
        size_t limit = st ? st->nchunks / MML_BATCH_CHUNKS : 0;
        if (limit < MML_MERGE_BATCH) limit = MML_MERGE_BATCH;
        while (j < b->argc && (size_t)nops < limit) {
            int n = mmlOpArgs(b->argv, b->argc, j);
            serverAssert(n > 0);
            j += n;
            nops++;
        }
        robj **argv = zmalloc(sizeof(robj *) * (6 + j - start));
        for (int k = 0; k < 6; k++) {
            argv[k] = b->argv[k];
            incrRefCount(argv[k]);
        }
        memcpy(argv + 6, b->argv + start, sizeof(robj *) * (j - start));
        replicationMMExecLocal(dbid, argv, 6 + j - start);
        replicationMMMergeYield(nops);
    }
    for (int k = 0; k < 6; k++) decrRefCount(b->argv[k]);
    zfree(b->argv);
    b->argv = NULL;
    b->argc = b->cap = 0;
}

/* An old delete of the full key (DEL, a flush, a lost write of another type) with clock (ts, tie_break): the elements that
 * are not newer go. It goes to the AOF as LISTOP RESET. A flush has no tie-break: as in mmListFlushed(), its origin is "~".
 * Return 1 if the key has a list state. */
int mmListApplyOldDelete(int dbid, robj *key, uint64_t ts, const char *tie_break) {
    mmlClock w;
    mmListState *st = mmlStateForClock(dbid, key, ts, tie_break ? tie_break : "~", &w);
    if (st == NULL) return mmlStateGet(dbid, key, 0, NULL) != NULL;
    mmlOpBuilder b;
    mmlOpInit(&b, key, w, st->base);
    mmlOpPush(&b, createStringObject("RESET", 5));
    mmlOpPush(&b, createStringObjectFromLongLong((long long)w.ts));
    mmlOpPush(&b, createStringObject(mml.origins[w.origin], sdslen(mml.origins[w.origin])));
    mmlExecOps(dbid, &b);
    return 1;
}

typedef struct mmlSaved {
    int dbid;
    robj *key;
    mmlClock w;
    mmlOpBuilder extra;
} mmlSaved;

/* A position in the sequence of a state, for a walk in ID order. */
typedef struct mmlCursor {
    size_t chunk;
    uint32_t off;
} mmlCursor;

/* Return 1 if id is in the sequence of st. The IDs given to the calls of one walk must increase: the cursor goes forward
 * past the smaller IDs, so a walk over two sequences takes linear time. */
static int mmlCursorHas(const mmListState *st, mmlCursor *cur, const mmlId *id) {
    while (cur->chunk < st->nchunks) {
        const mmlChunk *ch = &st->chunks[cur->chunk];
        if (cur->off >= ch->count) {
            cur->chunk++;
            cur->off = 0;
            continue;
        }
        mmlId t;
        mmlChunkId(st, ch, cur->off, &t);
        int c = mmlIdCmp(&t, id);
        if (c >= 0) return c == 0;
        cur->off++;
    }
    return 0;
}

typedef struct mmlTombOp {
    mmlId id;
    mmlClock clock;
    robj *value;
} mmlTombOp;

static int mmlTombOpCmp(const void *a, const void *b) {
    return mmlIdCmp(&((const mmlTombOp *)a)->id, &((const mmlTombOp *)b)->id);
}

/* Add TDEL (or TSET for pending sets) for each entry of d that is newer than w, in ID order: the deletes of one LISTOP
 * batch are then near each other in the list (mmlObjDeleteSorted()). */
static void mmlNewerTombs(mmlOpBuilder *b, dict *d, mmlClock w, int psets) {
    if (d == NULL || dictSize(d) == 0) return;
    mmlTombOp *ops = zmalloc(sizeof(mmlTombOp) * dictSize(d));
    size_t n = 0;
    dictIterator *di = dictGetIterator(d);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        replicationMMMergeYield(1);
        mmlClock c = psets ? ((mmlPendingSet *)dictGetVal(de))->clock : *(mmlClock *)dictGetVal(de);
        if (mmlClockCmp(c, w) <= 0) continue;
        mmlIdFromKey(dictGetKey(de), &ops[n].id);
        ops[n].clock = c;
        sds pv = psets ? ((mmlPendingSet *)dictGetVal(de))->value : NULL;
        ops[n].value = pv ? createStringObject(pv, sdslen(pv)) : NULL;
        n++;
    }
    dictReleaseIterator(di);
    qsort(ops, n, sizeof(mmlTombOp), mmlTombOpCmp);
    for (size_t i = 0; i < n; i++) {
        replicationMMMergeYield(1);
        mmlClock c = ops[i].clock;
        mmlOpPush(b, createStringObject(psets ? "TSET" : "TDEL", 4));
        sds t = sdsempty();
        mmlIdCatText(&t, &ops[i].id, (mmlClock){UINT64_MAX, 0}, (mmlClock){UINT64_MAX, 0});
        mmlOpPush(b, createObject(OBJ_STRING, t));
        mmlOpPush(b, createStringObjectFromLongLong((long long)c.ts));
        mmlOpPush(b, createStringObject(mml.origins[c.origin], sdslen(mml.origins[c.origin])));
        if (psets) mmlOpPush(b, ops[i].value);
        mmlIdFree(&ops[i].id);
    }
    zfree(ops);
}

typedef struct mmlBaseSet {
    uint64_t idx;
    mmlClock clock;
} mmlBaseSet;

static int mmlBaseSetCmp(const void *a, const void *b) {
    uint64_t x = ((const mmlBaseSet *)a)->idx, y = ((const mmlBaseSet *)b)->idx;
    return x < y ? -1 : (x > y);
}

/* The set clocks of base IDs of st that are newer than w, sorted by base index. */
static mmlBaseSet *mmlNewerBaseSets(const mmListState *st, mmlClock w, size_t *np) {
    *np = 0;
    if (st->sets == NULL || dictSize(st->sets) == 0) return NULL;
    mmlBaseSet *r = NULL;
    size_t n = 0, cap = 0;
    dictIterator *di = dictGetIterator(st->sets);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        mmlClock c = *(mmlClock *)dictGetVal(de);
        if (mmlClockCmp(c, w) <= 0) continue;
        mmlId id;
        if (mmlIdFromKey(dictGetKey(de), &id) != C_OK) continue;
        if (mmlIdIsBase(st, &id)) {
            if (n == cap) {
                cap = cap ? cap * 2 : 16;
                r = zrealloc(r, sizeof(mmlBaseSet) * cap);
            }
            r[n++] = (mmlBaseSet){(id.digit - MML_BASE) / MML_STEP, c};
        }
        mmlIdFree(&id);
    }
    dictReleaseIterator(di);
    if (n > 1) qsort(r, n, sizeof(mmlBaseSet), mmlBaseSetCmp);
    *np = n;
    return r;
}

/* Add TSET of the element with ID id, value v and set clock sc to b. */
static void mmlOpTSet(mmlOpBuilder *b, const mmlId *id, mmlClock sc, robj *v) {
    mmlClock none = {UINT64_MAX, 0};
    sds t = sdsempty();
    mmlIdCatText(&t, id, none, none);
    mmlOpPush(b, createStringObject("TSET", 4));
    mmlOpPush(b, createObject(OBJ_STRING, t));
    mmlOpPush(b, createStringObjectFromLongLong((long long)sc.ts));
    mmlOpPush(b, createStringObject(mml.origins[sc.origin], sdslen(mml.origins[sc.origin])));
    incrRefCount(v);
    mmlOpPush(b, v);
}

/* Add the operations that give the elements, set clocks, tombstones and pending sets of st that are newer than w to
 * another value of the key. IDs are written with explicit clocks. An element that the target state has (target, NULL if
 * unknown) gets no INS: the INS of a known ID changes nothing. Both sequences are in ID order: if the target is not much
 * longer than st, one walk over both finds the known IDs, else a search for each newer ID. An element with a base ID
 * gets TSET if its set clock is newer than w (an LSET of a base element). Return the number of elements. */
static long mmlNewerOps(mmListState *st, robj *o, mmlClock w, mmlOpBuilder *b, mmListState *target) {
    mmlClock none = {UINT64_MAX, 0};
    long ins = 0;
    int walk = target && target->len <= 8 * st->len + MML_CHUNK;
    mmlCursor cur = {0, 0};
    size_t nbs = 0, pbs = 0;
    mmlBaseSet *bs = o && st->len == listTypeLength(o) ? mmlNewerBaseSets(st, w, &nbs) : NULL;
    if (o && st->len == listTypeLength(o)) {
        listTypeIterator *li = listTypeInitIterator(o, 0, LIST_TAIL);
        listTypeEntry entry;
        for (size_t k = 0; k < st->nchunks; k++) {
            mmlChunk *ch = &st->chunks[k];
            for (uint32_t off = 0; off < ch->count; off++) {
                serverAssert(listTypeNext(li, &entry));
                replicationMMMergeYield(1);
                mmlId id;
                mmlChunkId(st, ch, off, &id);
                uint64_t bi;
                if (pbs < nbs && mmlBaseIndex(st, ch, off, &bi)) {
                    while (pbs < nbs && bs[pbs].idx < bi) pbs++;
                    if (pbs < nbs && bs[pbs].idx == bi) {
                        robj *v = listTypeGet(&entry);
                        mmlOpTSet(b, &id, bs[pbs].clock, v);
                        decrRefCount(v);
                    }
                }
                if (ch->base || mmlClockCmp(mmlIdClock(&id), w) <= 0) continue;
                size_t at;
                int known = walk ? mmlCursorHas(target, &cur, &id) : (target && mmlFind(target, &id, &at));
                mmlClock *sc = NULL;
                if (st->sets && dictSize(st->sets)) {
                    sds key = mmlIdKey(&id);
                    sc = mmlClockGet(st->sets, key);
                    sdsfree(key);
                }
                if (known && sc == NULL) continue;
                robj *v = listTypeGet(&entry);
                sds t;
                if (!known) {
                    t = sdsempty();
                    mmlIdCatText(&t, &id, none, none);
                    ins++;
                    mmlOpPush(b, createStringObject("INS", 3));
                    mmlOpPush(b, createObject(OBJ_STRING, t));
                    incrRefCount(v);
                    mmlOpPush(b, v);
                }
                if (sc) mmlOpTSet(b, &id, *sc, v);
                decrRefCount(v);
            }
        }
        listTypeReleaseIterator(li);
    }
    zfree(bs);
    mmlNewerTombs(b, st->tombs, w, 0);
    mmlNewerTombs(b, st->psets, w, 1);
    return ins;
}

/* Before an old write of the full key with clock (ts, tie_break) that is newer than the base clock: keep the newer list
 * writes (elements, set clocks, tombstones and pending sets that are newer than the write). mmListRestoreNewer()
 * applies them again after the write. Return NULL if the key has no list state or the write is not newer than it. */
void *mmListSaveNewer(int dbid, robj *key, uint64_t ts, const char *tie_break) {
    mmlClock w;
    mmListState *st = mmlStateForClock(dbid, key, ts, tie_break, &w);
    if (st == NULL) return NULL;
    robj *o = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(key));
    if (o && o->type != OBJ_LIST) o = NULL;
    mmlSaved *s = zcalloc(sizeof(*s));
    s->dbid = dbid;
    s->key = key;
    incrRefCount(key);
    s->w = w;
    s->extra.op = w;
    mmlNewerOps(st, o, w, &s->extra, NULL);
    return s;
}

/* After the old write of the full key (and its stamp): apply the kept list writes again, as LISTOP (also in the AOF).
 * If the write made a key of another type, a newer list write wins, as a newer LISTOP frame removes a key of another
 * type (mvccResolveTypeConflicts()): the key is removed first. */
void mmListRestoreNewer(void *saved) {
    mmlSaved *s = saved;
    if (s == NULL) return;
    serverDb *db = createDatabaseIfNeeded(s->dbid);
    robj *o = dbFind(db, objectGetVal(s->key));
    if (s->extra.argc) {
        if (o && o->type != OBJ_LIST) {
            robj **argv = zmalloc(sizeof(robj *) * 2);
            argv[0] = createStringObject("DEL", 3);
            argv[1] = s->key;
            incrRefCount(s->key);
            replicationMMExecLocal(s->dbid, argv, 2);
        }
        sds mk = NULL;
        mmListState *st = mmlStateGet(s->dbid, s->key, 2, &mk);
        if (st->pending) mmlResolve(mk, st, s->w);
        sdsfree(mk);
        mmlOpBuilder b;
        mmlOpInit(&b, s->key, s->w, st->base);
        for (int j = 0; j < s->extra.argc; j++) mmlOpPush(&b, s->extra.argv[j]);
        s->extra.argc = 0;
        mmlExecOps(s->dbid, &b);
    }
    zfree(s->extra.argv);
    decrRefCount(s->key);
    zfree(s);
}

typedef struct mmlRun {
    uint64_t first;
    uint64_t count;
} mmlRun;

static void mmlRunAdd(mmlRun **r, size_t *n, size_t *cap, uint64_t first, uint64_t count) {
    if (*n && (*r)[*n - 1].first + (*r)[*n - 1].count == first) {
        (*r)[*n - 1].count += count;
        return;
    }
    if (*n == *cap) {
        *cap = *cap ? *cap * 2 : 16;
        *r = zrealloc(*r, sizeof(mmlRun) * *cap);
    }
    (*r)[(*n)++] = (mmlRun){first, count};
}

/* The base IDs of st as sorted runs of base indexes. */
static mmlRun *mmlBaseRuns(const mmListState *st, size_t *np) {
    mmlRun *r = NULL;
    size_t n = 0, cap = 0;
    for (size_t k = 0; k < st->nchunks; k++) {
        const mmlChunk *ch = &st->chunks[k];
        if (ch->base) {
            mmlRunAdd(&r, &n, &cap, ch->first, ch->count);
            continue;
        }
        for (uint32_t off = 0; off < ch->count; off++)
            if (mmlIdIsBase(st, &ch->ids[off])) mmlRunAdd(&r, &n, &cap, (ch->ids[off].digit - MML_BASE) / MML_STEP, 1);
    }
    *np = n;
    return r;
}

/* Merge of a list with the same base clock on both sides (not 0). Only the write of the full key makes base IDs, and both
 * sides have this write, so a base ID that the peer does not have was removed on the peer.
 * The tombstone of that delete can be gone after the GC, so the delete was lost on this node.
 * Call it after the newer operations of the peer (its tombstones remove the base IDs that it removed later).
 * Remove each base ID of ls that ps does not have, with DEL in LISTOP batches of the size of mmlExecOpsBatched(): one
 * array of operations for all IDs can be millions of objects.
 * With base clock 0 (data from before multi-master) the two lists can come from other writes, so nothing is removed.
 * Return the number of removed elements. */
static long mmlMergeBaseDeletes(int dbid, robj *key, mmListState *ls, mmListState *ps) {
    if (ls->base.ts == 0 || mmlClockCmp(ls->base, ps->base) != 0) return 0;
    size_t nl, np, nd = 0, capd = 0;
    mmlRun *lr = mmlBaseRuns(ls, &nl);
    mmlRun *pr = mmlBaseRuns(ps, &np);
    mmlRun *dr = NULL;
    size_t j = 0;
    for (size_t i = 0; i < nl; i++) {
        uint64_t cur = lr[i].first, end = lr[i].first + lr[i].count;
        while (cur < end) {
            while (j < np && pr[j].first + pr[j].count <= cur) j++;
            if (j < np && pr[j].first <= cur) {
                cur = pr[j].first + pr[j].count < end ? pr[j].first + pr[j].count : end;
                continue;
            }
            uint64_t next = (j < np && pr[j].first < end) ? pr[j].first : end;
            mmlRunAdd(&dr, &nd, &capd, cur, next - cur);
            cur = next;
        }
    }
    zfree(lr);
    zfree(pr);
    long removed = 0;
    mmlClock base = ls->base;
    size_t limit = ls->nchunks / MML_BATCH_CHUNKS;
    if (limit < MML_MERGE_BATCH) limit = MML_MERGE_BATCH;
    mmlOpBuilder b;
    size_t inb = 0;
    for (size_t i = 0; i < nd; i++) {
        for (uint64_t x = dr[i].first; x < dr[i].first + dr[i].count; x++) {
            if (inb == 0) mmlOpInit(&b, key, base, base);
            mmlId id = {MML_BASE + x * MML_STEP, base.ts, base.origin, 0, NULL};
            mmlOpAdd(&b, "DEL", &id, NULL);
            removed++;
            if (++inb == limit) {
                mmlExecOpsBatched(dbid, &b);
                inb = 0;
            }
        }
    }
    if (inb) mmlExecOpsBatched(dbid, &b);
    zfree(dr);
    mml.merge_removed += removed;
    return removed;
}

static int mmlHasBaseIds(const mmListState *st) {
    for (size_t k = 0; k < st->nchunks; k++)
        if (st->chunks[k].base) return 1;
    return 0;
}

static uint64_t mmlEntryHash(listTypeEntry *e) {
    size_t vlen;
    long long lval;
    unsigned char *vstr = listTypeGetValue(e, &vlen, &lval);
    if (vstr) return siphash(vstr, vlen, mml_digest_seed);
    char buf[LONG_STR_SIZE];
    int len = ll2string(buf, sizeof(buf), lval);
    return siphash((const uint8_t *)buf, len, mml_digest_seed);
}

/* A hash of the elements of the list o in their order, so that a merge can see if it changed the list. */
uint64_t mmListValueHash(robj *o) {
    uint64_t h = mmlMix((uint64_t)listTypeLength(o) + 1);
    listTypeIterator *li = listTypeInitIterator(o, 0, LIST_TAIL);
    listTypeEntry entry;
    while (listTypeNext(li, &entry)) h = mmlMix(h ^ mmlEntryHash(&entry)) + 0x9e3779b97f4a7c15ULL;
    listTypeReleaseIterator(li);
    return h;
}

static uint64_t mmlBaseValGet(const mmListState *st, uint64_t i) {
    if (st->bvals == NULL || dictSize(st->bvals) == 0) return 0;
    sds k = mmlBaseValKey(i);
    dictEntry *de = dictFind(st->bvals, k);
    sdsfree(k);
    return de ? dictGetUnsignedIntegerVal(de) : 0;
}

/* A walk over a list and its sequence. ck and coff are the chunk and offset of the current element. */
typedef struct mmlSeqIter {
    const mmListState *st;
    size_t k, ck;
    uint32_t off, coff;
    listTypeIterator *li;
    listTypeEntry e;
    mmlId id;
} mmlSeqIter;

static int mmlSeqNext(mmlSeqIter *it) {
    while (it->k < it->st->nchunks && it->off >= it->st->chunks[it->k].count) {
        it->k++;
        it->off = 0;
    }
    if (it->k >= it->st->nchunks || !listTypeNext(it->li, &it->e)) return 0;
    it->ck = it->k;
    it->coff = it->off++;
    mmlChunkId(it->st, &it->st->chunks[it->ck], it->coff, &it->id);
    return 1;
}

/* 1 if the peer value wins for an ID that both sides have with other values. A newer set clock decides (the TSET of
 * the peer is already applied, so the local clock is newer). Without set clocks (after the GC) or with the same set
 * clock, a changed value of a base ID wins over the base value, else the value with the higher hash wins: both sides
 * of a merge choose the same value. */
static int mmlMergePeerWins(mmListState *ls, mmListState *ps, mmlSeqIter *l, uint64_t vl, uint64_t vp) {
    sds k = mmlIdKey(&l->id);
    mmlClock *cl = ls->sets ? mmlClockGet(ls->sets, k) : NULL;
    mmlClock *cp = ps->sets ? mmlClockGet(ps->sets, k) : NULL;
    sdsfree(k);
    if ((cl || cp) && !(cl && cp && mmlClockCmp(*cl, *cp) == 0)) return 0;
    uint64_t i;
    if (mmlBaseIndex(ls, &ls->chunks[l->ck], l->coff, &i)) {
        uint64_t dl = mmlBaseValGet(ls, i), dp = mmlBaseValGet(ps, i);
        if (dl == 0 && dp != 0) return 1;
        if (dp == 0 && dl != 0) return 0;
    }
    return vp > vl;
}

/* Merge of a list with the same base clock on both sides, after the newer operations of the peer: give each ID that both
 * sides have with other values one value (mmlMergePeerWins()). A value of the peer goes in as TSET with a new clock of
 * this node, so a later merge in the other direction keeps it. One walk over both sequences. Return the number of
 * changed elements. */
static long mmlMergeValues(int dbid, robj *key, mmListState *ls, robj *local, mmListState *ps, robj *peer_val) {
    if (local == NULL || peer_val == NULL || mmlClockCmp(ls->base, ps->base) != 0) return 0;
    if (ls->len != listTypeLength(local) || ps->len != listTypeLength(peer_val)) return 0;
    mmlSeqIter l = {ls, 0, 0, 0, 0, listTypeInitIterator(local, 0, LIST_TAIL)};
    mmlSeqIter p = {ps, 0, 0, 0, 0, listTypeInitIterator(peer_val, 0, LIST_TAIL)};
    mmlId *ids = NULL;
    robj **vals = NULL;
    size_t n = 0, cap = 0;
    int hl = mmlSeqNext(&l), hp = mmlSeqNext(&p);
    while (hl && hp) {
        replicationMMMergeYield(1);
        int c = mmlIdCmp(&l.id, &p.id);
        if (c < 0) {
            hl = mmlSeqNext(&l);
            continue;
        }
        if (c > 0) {
            hp = mmlSeqNext(&p);
            continue;
        }
        uint64_t vl = mmlEntryHash(&l.e), vp = mmlEntryHash(&p.e);
        if (vl != vp && mmlMergePeerWins(ls, ps, &l, vl, vp)) {
            if (n == cap) {
                cap = cap ? cap * 2 : 16;
                ids = zrealloc(ids, sizeof(mmlId) * cap);
                vals = zrealloc(vals, sizeof(robj *) * cap);
            }
            mmlIdCopy(&ids[n], &l.id);
            vals[n++] = listTypeGet(&p.e);
        }
        hl = mmlSeqNext(&l);
        hp = mmlSeqNext(&p);
    }
    listTypeReleaseIterator(l.li);
    listTypeReleaseIterator(p.li);
    if (n) {
        mmlClock fc = {replicationMMNextLocalClock(), mmlOwnOrigin()};
        mmlOpBuilder b;
        mmlOpInit(&b, key, ls->base, ls->base);
        for (size_t i = 0; i < n; i++) {
            mmlOpTSet(&b, &ids[i], fc, vals[i]);
            decrRefCount(vals[i]);
            mmlIdFree(&ids[i]);
        }
        mmlExecOpsBatched(dbid, &b);
    }
    zfree(ids);
    zfree(vals);
    return (long)n;
}

/* The newest clock of an LSET that the GC removed (0: none). The element does not show that write any more, so its last
 * write is known only if this clock is old enough (mmlAwayFind()). It is in the RDB (AUX mm-away-elems). */
uint64_t mmListSetsGone(void) {
    return mml.sets_gone;
}

void mmListSetsGoneRaise(uint64_t ts) {
    if (ts > mml.sets_gone) mml.sets_gone = ts;
}

/* Remove the tombstone with the ID key k from the state st of a peer. */
static void mmlTombDrop(mmListState *st, sds k) {
    if (dictDelete(st->tombs, k) == DICT_OK) mml.tombstones--;
}

/* The elements of the list state st that the state other (NULL: no list state) does not have and has no tombstone of, and
 * that a node without them deleted: away tells for the clock of the insert, and of the last LSET, if the node had that
 * write (mmListAway). A tombstone of other with the clock of the element itself is no delete that a frame gives: a merge
 * of that node refused the element (mmListAwayRemove()). It counts as no tombstone for an element of this node (in 0), and
 * other loses it: the element waits for the save, as after the GC of the tombstone.
 * sets_gone: mmListSetsGone() of the node of st. Return the number of elements, their ID keys in *ids and the clocks of
 * their last writes in *clocks (the caller frees them). */
static size_t mmlAwayFind(const mmListState *st, mmListState *other, uint64_t sets_gone, const mmListAway *away, int in, sds **ids, uint64_t **clocks) {
    size_t n = 0, cap = 0;
    *ids = NULL;
    *clocks = NULL;
    int sets_known = away->had(away->privdata, in, sets_gone, NULL);
    mmlCursor cur = {0, 0};
    for (size_t k = 0; k < st->nchunks; k++) {
        const mmlChunk *ch = &st->chunks[k];
        for (uint32_t off = 0; off < ch->count; off++) {
            replicationMMMergeYield(1);
            mmlId id;
            mmlChunkId(st, ch, off, &id);
            if (other && mmlCursorHas(other, &cur, &id)) continue;
            mmlClock c = mmlIdClock(&id);
            if (!away->had(away->privdata, in, c.ts, mml.origins[c.origin])) continue;
            sds key = mmlIdKey(&id);
            mmlClock *sc = mmlClockGet(st->sets, key);
            int gone = sc ? away->had(away->privdata, in, sc->ts, mml.origins[sc->origin]) : sets_known;
            mmlClock *tomb = other ? mmlClockGet(other->tombs, key) : NULL;
            if (!gone || (tomb && (in || mmlClockCmp(*tomb, c) != 0))) {
                sdsfree(key);
                continue;
            }
            if (tomb) mmlTombDrop(other, key);
            if (n == cap) {
                cap = cap ? cap * 2 : 16;
                *ids = zrealloc(*ids, sizeof(sds) * cap);
                *clocks = zrealloc(*clocks, sizeof(uint64_t) * cap);
            }
            (*ids)[n] = key;
            (*clocks)[n++] = sc && sc->ts > c.ts ? sc->ts : c.ts;
        }
    }
    return n;
}

/* The elements of a list key that a node without the key deleted (mmlAwayFind()). */
size_t mmListAwayElems(int dbid, robj *key, const mmListAway *away, sds **ids, uint64_t **clocks) {
    mmListState *st = mmlStateGet(dbid, key, 0, NULL);
    robj *o = dbFind(createDatabaseIfNeeded(dbid), objectGetVal(key));
    *ids = NULL;
    *clocks = NULL;
    if (st == NULL || st->pending || o == NULL || o->type != OBJ_LIST || st->len != listTypeLength(o)) return 0;
    return mmlAwayFind(st, NULL, mml.sets_gone, away, 0, ids, clocks);
}

/* Remove the elements with the ID keys ids[0..n) of a list key, if they are there and have no LSET that is newer than
 * their clock in clocks. The removes get the clocks of the elements, so their tombstones are as old as the elements, and
 * the GC removes them. Return the number of removed elements. */
size_t mmListAwayRemove(int dbid, robj *key, sds *ids, uint64_t *clocks, size_t n) {
    mmListState *st = mmlStateGet(dbid, key, 0, NULL);
    if (st == NULL || st->pending || n == 0) return 0;
    size_t removed = 0;
    mmlOpBuilder b;
    mmlOpInit(&b, key, st->base, st->base);
    for (size_t i = 0; i < n; i++) {
        mmlId id;
        if (mmlIdFromKey(ids[i], &id) != C_OK) continue;
        mmlClock *sc = mmlClockGet(st->sets, ids[i]);
        size_t idx;
        if ((sc == NULL || sc->ts <= clocks[i]) && mmlFind(st, &id, &idx)) {
            mmlClock none = {UINT64_MAX, 0}, c = mmlIdClock(&id);
            sds t = sdsempty();
            mmlIdCatText(&t, &id, none, none);
            mmlOpPush(&b, createStringObject("TDEL", 4));
            mmlOpPush(&b, createObject(OBJ_STRING, t));
            mmlOpPush(&b, createStringObjectFromLongLong((long long)c.ts));
            mmlOpPush(&b, createStringObject(mml.origins[c.origin], sdslen(mml.origins[c.origin])));
            removed++;
        }
        mmlIdFree(&id);
    }
    mmlExecOpsBatched(dbid, &b);
    return removed;
}

/* Return 1 if a merge takes the list of the peer as the start value: its base clock is newer, or it is the same and only
 * the local list can lack elements of the write of the full key. That is a list that this node removed without a delete
 * (evicted), or, with base clock 0 (data from before multi-master, the GC removed the evicted state), a list with no
 * base ID when the peer has base IDs.
 * The clocks say nothing about a list of unknown origin: the node that has it takes the list of the peer and adds its
 * own elements, and the peer keeps its list and gets these elements with their new IDs later. If both lists are of
 * unknown origin, the node with the smaller origin ID takes the list of the peer (first). */
static int mmlMergeTakesPeer(const mmListState *ls, const mmListState *ps, int first) {
    int c = mmlClockCmp(ps->base, ls->base);
    if (ls->unknown && ps->len) return ps->unknown ? first : 1;
    if (ps->unknown && ls->len) return 0;
    if (c) return c > 0;
    if (ls->evicted) return !ps->evicted;
    return ls->base.ts == 0 && !mmlHasBaseIds(ls) && mmlHasBaseIds(ps);
}

typedef struct mmlHashPos {
    uint64_t hash;
    size_t pos;
} mmlHashPos;

static int mmlHashPosCmp(const void *a, const void *b) {
    const mmlHashPos *x = a, *y = b;
    if (x->hash != y->hash) return x->hash < y->hash ? -1 : 1;
    return x->pos < y->pos ? -1 : x->pos > y->pos;
}

/* An element of a list that the peer list does not have, and the number of peer elements before its place. */
typedef struct mmlExtra {
    size_t at;
    robj *value;
} mmlExtra;

static int mmlExtraCmp(const void *a, const void *b) {
    const mmlExtra *x = *(mmlExtra *const *)a, *y = *(mmlExtra *const *)b;
    if (x->at != y->at) return x->at < y->at ? -1 : 1;
    return x < y ? -1 : x > y;
}

/* The elements with a base ID of the list o (state st) whose value the list peer (state ps) does not have; a value that o
 * has more often than peer counts for the rest. Each one keeps its place after the element before it that the peer has. An
 * element with an inserted ID has its clock and is not one of them (mmlNewerOps()); if the peer has its ID too, it takes
 * the value of that element. Return their number (*out: free the values and the array). */
static size_t mmlExtras(mmListState *st, robj *o, mmListState *ps, robj *peer, mmlExtra **out) {
    size_t np = listTypeLength(peer), n = 0, cap = 0, i = 0, at = 0, idx = 0;
    mmlHashPos *p = zmalloc(sizeof(*p) * (np ? np : 1));
    size_t *used = zcalloc(sizeof(*used) * (np ? np : 1));
    *out = NULL;
    listTypeEntry entry;
    listTypeIterator *li = listTypeInitIterator(peer, 0, LIST_TAIL);
    while (listTypeNext(li, &entry)) {
        p[i] = (mmlHashPos){mmlEntryHash(&entry), i};
        i++;
    }
    listTypeReleaseIterator(li);
    qsort(p, np, sizeof(*p), mmlHashPosCmp);
    li = listTypeInitIterator(o, 0, LIST_TAIL);
    while (listTypeNext(li, &entry)) {
        uint64_t h = mmlEntryHash(&entry);
        size_t lo = 0, hi = np, found;
        mmlId id;
        mmlIdAt(st, idx++, &id);
        int base = mmlIdIsBase(st, &id);
        if (!base && !mmlFind(ps, &id, &found)) continue;
        while (lo < hi) {
            size_t mid = lo + (hi - lo) / 2;
            if (p[mid].hash < h)
                lo = mid + 1;
            else
                hi = mid;
        }
        if (lo < np && p[lo].hash == h && lo + used[lo] < np && p[lo + used[lo]].hash == h) {
            at = p[lo + used[lo]].pos + 1;
            used[lo]++;
            continue;
        }
        if (!base) continue;
        if (n == cap) {
            cap = cap ? cap * 2 : 16;
            *out = zrealloc(*out, sizeof(mmlExtra) * cap);
        }
        (*out)[n++] = (mmlExtra){at, listTypeGet(&entry)};
    }
    listTypeReleaseIterator(li);
    zfree(p);
    zfree(used);
    return n;
}

/* Insert the n elements x (mmlExtras()) in the list of key, which is the list of the peer with its state st now, as
 * writes of this node with a new clock. Each place gets its IDs from the state before the first insert. */
static void mmlExtrasInsert(int dbid, robj *key, mmListState *st, mmlExtra *x, size_t n) {
    mmlExtra **s = zmalloc(sizeof(*s) * n);
    for (size_t i = 0; i < n; i++) s[i] = &x[i];
    qsort(s, n, sizeof(*s), mmlExtraCmp);
    mmlOpBuilder b;
    mmlOpInit(&b, key, (mmlClock){replicationMMNextLocalClock(), mmlOwnOrigin()}, st->base);
    for (size_t i = 0, j; i < n; i = j) {
        for (j = i + 1; j < n && s[j]->at == s[i]->at;) j++;
        size_t at = s[i]->at;
        mmlId id, L, R;
        int hasl = at > 0, hasr = at < st->len;
        if (hasl) {
            mmlIdAt(st, at - 1, &id);
            mmlIdCopy(&L, !hasr && st->has_bounds && mmlIdCmp(&st->hi, &id) > 0 ? &st->hi : &id);
        }
        if (hasr) {
            mmlIdAt(st, at, &id);
            mmlIdCopy(&R, !hasl && st->has_bounds && mmlIdCmp(&st->lo, &id) < 0 ? &st->lo : &id);
        }
        mmlId *ids = zmalloc(sizeof(mmlId) * (j - i));
        mmlAlloc(hasl ? &L : NULL, hasr ? &R : NULL, (long)(j - i), b.op, ids);
        if (hasl) mmlIdFree(&L);
        if (hasr) mmlIdFree(&R);
        for (size_t k = i; k < j; k++) {
            mmlOpAdd(&b, "INS", &ids[k - i], s[k]->value);
            mmlIdFree(&ids[k - i]);
        }
        zfree(ids);
    }
    zfree(s);
    mmlExecOpsBatched(dbid, &b);
    mml.merge_joined += n;
}

/* Full sync with merge: merge the peer list of a key (peer_val, NULL if the peer has no key, and its state) into the
 * local list. The side with the newer base clock gives the start value; the newer list writes of the other side
 * are applied as LISTOP. With the same base clock, the base IDs that only this side has go (mmlMergeBaseDeletes()), but
 * not if a side removed its list without a delete (evicted): the other side then gives the start value. A peer without
 * a state has base IDs, and its key clock (peer_ts, peer_tie_break) as base clock.
 * A local list of unknown origin, or one with base clock 0 and base IDs (a file without multi-master state) when the peer
 * list has a base clock: this node takes the list of the peer, and the elements whose value it does not have go in as new
 * writes of this node (mmlExtras()), so a write from that time is not lost. The tombstones of a list of unknown origin
 * name no element of the peer.
 * away: the elements that one side has and the other side deleted, when the GC removed their tombstones (mmlAwayFind()).
 * The elements of the peer go after the merge; those of this node go to away->found().
 * Return 1 if the local key changed. */
int mmListMerge(int dbid, robj *key, robj *peer_val, const char *peer_state, size_t peer_len, uint64_t peer_ts, const char *peer_tie_break, const char *peer_origin, const mmListAway *away) {
    serverDb *db = createDatabaseIfNeeded(dbid);
    if (peer_val && peer_val->type != OBJ_LIST) return 0;
    mmListState *ps = peer_state ? mmlDecode(peer_state, peer_len) : NULL;
    if (ps == NULL) {
        ps = zcalloc(sizeof(*ps));
        ps->base = (mmlClock){peer_ts, mmlTieBreakOrigin(peer_ts ? peer_tie_break : NULL)};
        ps->gen = ++mml.gen;
        if (peer_val) mmlStateSetBase(ps, listTypeLength(peer_val), 1);
    }
    if (ps->len != (peer_val ? listTypeLength(peer_val) : 0)) {
        serverLog(LL_WARNING, "MM merge: the list IDs of the peer do not match its list. The peer list gets base IDs.");
        mmlStateSetBase(ps, peer_val ? listTypeLength(peer_val) : 0, 1);
    }
    robj *local = dbFind(db, objectGetVal(key));
    if (local && local->type != OBJ_LIST) {
        mmlStateFree(ps);
        return 0;
    }
    sds mk = NULL;
    mmListState *ls = mmlStateGet(dbid, key, 1, &mk);
    if (ls->pending) mmlResolve(mk, ls, ls->floor ? (mmlClock){ls->floor, mmlOrigin("", 0)} : (mmlClock){replicationMMNextLocalClock(), mmlOwnOrigin()});
    unsigned long long changes = mml.changes;
    int changed = 0;
    sds *in_ids = NULL, *out_ids = NULL;
    uint64_t *in_clocks = NULL, *out_clocks = NULL;
    size_t in = away->in && !ls->evicted ? mmlAwayFind(ps, ls, away->peer_sets_gone, away, 1, &in_ids, &in_clocks) : 0;
    size_t out = away->out && local && !ps->evicted ? mmlAwayFind(ls, ps, mml.sets_gone, away, 0, &out_ids, &out_clocks) : 0;
    if (mmlMergeTakesPeer(ls, ps, strcasecmp(server.mm_origin_id, peer_origin) < 0)) {
        mmlOpBuilder keep = {0};
        keep.op = ps->base;
        mmlExtra *extra = NULL;
        int join = local && peer_val && ls->base.ts == 0 && (ls->unknown || ps->base.ts != 0) && !ls->evicted && ls->len == listTypeLength(local) && mmlHasBaseIds(ls);
        size_t extras = join ? mmlExtras(ls, local, ps, peer_val, &extra) : 0;
        dict *tombs = ls->tombs;
        if (ls->unknown) ls->tombs = NULL;
        mmlNewerOps(ls, local, ps->base, &keep, ps);
        ls->tombs = tombs;
        ps->unknown = ps->unknown && local == NULL;
        robj **argv;
        int argc;
        if (peer_val) {
            long long expire = local ? getExpire(db, key) : -1;
            rio payload;
            createDumpPayload(&payload, peer_val, key, dbid);
            argc = expire == -1 ? 5 : 6;
            argv = zmalloc(sizeof(robj *) * argc);
            argv[0] = createStringObject("RESTORE", 7);
            argv[1] = key;
            incrRefCount(key);
            argv[2] = createStringObjectFromLongLong(expire == -1 ? 0 : expire);
            argv[3] = createObject(OBJ_STRING, payload.io.buffer.ptr);
            argv[4] = createStringObject("REPLACE", 7);
            if (expire != -1) argv[5] = createStringObject("ABSTTL", 6);
            replicationMMExecLocal(dbid, argv, argc);
        } else if (local) {
            argv = zmalloc(sizeof(robj *) * 2);
            argv[0] = createStringObject("DEL", 3);
            argv[1] = key;
            incrRefCount(key);
            replicationMMExecLocal(dbid, argv, 2);
        }
        sds enc = mmlEncode(ps);
        mmListLoadState(mk, sdslen(mk), enc, sdslen(enc), NULL);
        replicationMMAofListState(mk, sdslen(mk));
        sdsfree(enc);
        mmListState *ns = mmlFindState(mk);
        if (extras) {
            mmlExtrasInsert(dbid, key, ns, extra, extras);
            serverLog(LL_NOTICE, "MM merge: %zu list elements of a list without a known origin were not in the list of the peer. They go in as new writes.", extras);
            for (size_t i = 0; i < extras; i++) decrRefCount(extra[i].value);
        }
        zfree(extra);
        ns = mmlFindState(mk);
        mmlOpBuilder b;
        mmlOpInit(&b, key, ns->base, ns->base);
        for (int j = 0; j < keep.argc; j++) mmlOpPush(&b, keep.argv[j]);
        zfree(keep.argv);
        mmlExecOpsBatched(dbid, &b);
        changed = 1;
    } else if (!ps->unknown) {
        mmlOpBuilder b;
        mmlOpInit(&b, key, ls->base, ls->base);
        mmlNewerOps(ps, peer_val, ls->base, &b, ls);
        mmlExecOpsBatched(dbid, &b);
        long removed = local && !ls->evicted && !ps->evicted ? mmlMergeBaseDeletes(dbid, key, ls, ps) : 0;
        if (removed)
            serverLog(LL_NOTICE, "MM merge: removed %ld list elements with base IDs that the peer does not have (deletes that this node did not get).", removed);
        robj *merged = dbFind(db, objectGetVal(key));
        long values = mmlMergeValues(dbid, key, ls, merged && merged->type == OBJ_LIST ? merged : NULL, ps, peer_val);
        if (values)
            serverLog(LL_NOTICE, "MM merge: %ld list elements got the value of the peer (other values that the set clocks do not decide).", values);
        changed = mml.changes != changes;
    }
    if (in) {
        mmListAwayRemove(dbid, key, in_ids, in_clocks, in);
        for (size_t i = 0; i < in; i++) sdsfree(in_ids[i]);
        zfree(in_ids);
        zfree(in_clocks);
        away->refused(away->privdata, in);
    }
    if (out) away->found(away->privdata, out_ids, out_clocks, out);
    sdsfree(mk);
    mmlStateFree(ps);
    return changed;
}

/* ---------------------------------------------------------------------------------------------------------------- */

#define MML_GC_STATE_STEP 1024

typedef struct mmlGcCtx {
    uint64_t cutoff;
    list *victims;
    int steps;
    int big;
    size_t work;
} mmlGcCtx;

/* The table of phase 0 (tombstones), 1 (set clocks) or 2 (pending sets) of st. */
static dict *mmlGcPhaseDict(mmListState *st, int phase) {
    if (phase == 0) return st->tombs;
    return phase == 1 ? st->sets : st->psets;
}

/* Remove the entry de of the table of phase if it is older than the cutoff. A kept entry lowers the clock bound of the
 * scan of st (gc_seen). */
static void mmlGcEntry(mmListState *st, dict *d, int phase, dictEntry *de, uint64_t cutoff) {
    uint64_t ts = phase == 2 ? ((mmlPendingSet *)dictGetVal(de))->clock.ts : ((mmlClock *)dictGetVal(de))->ts;
    mml.gc_step_visited++;
    if (ts >= cutoff) {
        if (ts < st->gc_seen) st->gc_seen = ts;
        return;
    }
    mmSnapBefore(MM_SNAP_LISTS, st->mk);
    if (phase == 1) mmListSetsGoneRaise(ts);
    dictDelete(d, dictGetKey(de));
    if (phase == 0) mml.tombstones--;
    mml.gc_removed++;
}

/* Remove the tombstones, set clocks and pending sets of st that are older than the cutoff, all in one pass. The oldest
 * clock that stays is then the clock bound of st (gc_low): a later scan with a cutoff that is not newer skips st. */
static void mmlGcStateWalk(mmListState *st, uint64_t cutoff) {
    st->gc_seen = UINT64_MAX;
    for (int phase = 0; phase < 3; phase++) {
        dict *d = mmlGcPhaseDict(st, phase);
        if (d == NULL) continue;
        dictIterator *di = dictGetSafeIterator(d);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) mmlGcEntry(st, d, phase, de, cutoff);
        dictReleaseIterator(di);
    }
    st->gc_low = st->gc_seen;
}

/* Return 1 if a new state of the key mk would have a base clock that is not older than the base clock of the evicted
 * state st: the key clock of the evicted list is still there. The new state would then say that the write of the full
 * key is the last list write, and a merge would delete the elements of the other nodes. */
static int mmlEvictedStateNeeded(sds mk, const mmListState *st, int d) {
    robj *keyobj = createStringObject(mk + sizeof(uint64_t), sdslen(mk) - sizeof(uint64_t));
    const char *tie_break = NULL;
    mvccTieBuf tie_buf;
    uint64_t ts = replicationMMKeyResetClock(d, keyobj, &tie_break, &tie_buf);
    decrRefCount(keyobj);
    return ts != 0 && ts >= st->base.ts;
}

/* Add the state st of mk to the victims if it holds nothing that a frame can use: no element, no tombstone and no
 * pending set, an older base clock, and no list key or tombstone that stays. An evicted state stays while the key has its
 * key clock. A plain replica gets these removals from its primary (mmListGcRequest()). */
static void mmlGcVictimCheck(mmlGcCtx *gc, sds mk, mmListState *st) {
    if (mml.gc_primary_drops && !(server.active_replica && server.multi_master)) return;
    if (st->pending || st->len || st->base.ts >= gc->cutoff) return;
    if ((st->tombs && dictSize(st->tombs)) || (st->psets && dictSize(st->psets))) return;
    int d = mmlComposedDb(mk, sdslen(mk));
    if (d < 0 || d >= server.dbnum) return;
    sds name = sdsnewlen(mk + sizeof(uint64_t), sdslen(mk) - sizeof(uint64_t));
    robj *o = server.db[d] ? dbFind(server.db[d], name) : NULL;
    sdsfree(name);
    if (o ? o->type == OBJ_LIST : replicationMMHoldsTombstone(mk)) return;
    if (st->evicted && mmlEvictedStateNeeded(mk, st, d)) return;
    listAddNodeTail(gc->victims, sdsdup(mk));
}

/* One state of the scan of mml.states. A state whose clock bound is not older than the cutoff costs no walk. A state
 * with more than MML_GC_STATE_STEP entries goes to mml.gc_big (gc->steps): mmlGcBigStep() scans it in steps, and the
 * scan of mml.states stops after this bucket. */
static void mmlGcScan(void *privdata, void *entry) {
    mmlGcCtx *gc = privdata;
    dictEntry *de = entry;
    sds mk = dictGetKey(de);
    mmListState *st = dictGetVal(de);
    if ((st->gc_big && gc->steps) || mmSnapHolds(mk)) return;
    if (st->gc_low < gc->cutoff) {
        size_t n = (st->tombs ? dictSize(st->tombs) : 0) + (st->sets ? dictSize(st->sets) : 0) +
                   (st->psets ? dictSize(st->psets) : 0);
        if (gc->steps && n > MML_GC_STATE_STEP) {
            mmlGcBig *bk = zcalloc(sizeof(*bk));
            bk->mk = sdsdup(mk);
            bk->st = st;
            st->gc_big = bk;
            st->gc_seen = UINT64_MAX;
            if (mml.gc_big == NULL) mml.gc_big = listCreate();
            listAddNodeTail(mml.gc_big, bk);
            gc->big = 1;
            return;
        }
        mmlGcStateWalk(st, gc->cutoff);
        gc->work += n;
    }
    mmlGcVictimCheck(gc, mk, st);
}

typedef struct mmlGcStepCtx {
    mmListState *st;
    dict *d;
    int phase;
    uint64_t cutoff;
} mmlGcStepCtx;

static void mmlGcStepScan(void *privdata, void *entry) {
    mmlGcStepCtx *w = privdata;
    mmlGcEntry(w->st, w->d, w->phase, entry, w->cutoff);
}

/* Go on with the scan of the large state of bk to the deadline (ustime()): its tombstones, then its set clocks, then
 * its pending sets, with a cursor in each table. The automatic shrink of the table stops during its scan. An entry that
 * is put during the scan lowers the clock bound of the scan (mmlGcLower()). Return 1 at the end of the scan of the state. */
static int mmlGcBigWalk(mmlGcBig *bk, uint64_t cutoff, long long deadline) {
    mmListState *st = bk->st;
    while (bk->phase < 3) {
        dict *d = mmlGcPhaseDict(st, bk->phase);
        if (d == NULL) {
            bk->phase++;
            bk->cursor = 0;
            continue;
        }
        if (bk->paused != d) {
            hashtablePauseAutoShrink(d);
            bk->paused = d;
        }
        mmlGcStepCtx w = {st, d, bk->phase, cutoff};
        for (unsigned long i = 1;; i++) {
            bk->cursor = hashtableScan(d, bk->cursor, mmlGcStepScan, &w);
            if (bk->cursor == 0) break;
            if ((i & 63) == 0 && ustime() >= deadline) return 0;
        }
        hashtableResumeAutoShrink(d);
        bk->paused = NULL;
        bk->phase++;
    }
    st->gc_low = st->gc_seen;
    return 1;
}

static void mmlGcBigFree(mmlGcBig *bk) {
    if (bk->paused) hashtableResumeAutoShrink(bk->paused);
    if (bk->st) bk->st->gc_big = NULL;
    sdsfree(bk->mk);
    zfree(bk);
}

/* Go on with the scan of the large states (mml.gc_big) to the deadline (ustime()). A state that was freed is dropped.
 * Return 1 if no large state waits. */
static int mmlGcBigStep(mmlGcCtx *gc, long long deadline) {
    while (mml.gc_big && listLength(mml.gc_big)) {
        listNode *ln = listFirst(mml.gc_big);
        mmlGcBig *bk = listNodeValue(ln);
        if (bk->st && !mmSnapHolds(bk->mk)) {
            if (bk->resumed) mml.gc_state_resumes++;
            bk->resumed = 1;
            if (!mmlGcBigWalk(bk, gc->cutoff, deadline)) return 0;
            mmlGcVictimCheck(gc, bk->mk, bk->st);
        }
        mmlGcBigFree(bk);
        listDelNode(mml.gc_big, ln);
        if (ustime() >= deadline) break;
    }
    return mml.gc_big == NULL || listLength(mml.gc_big) == 0;
}

/* Drop the large states that wait for a scan in steps. */
static void mmlGcBigClear(void) {
    if (mml.gc_big == NULL) return;
    while (listLength(mml.gc_big)) {
        listNode *ln = listFirst(mml.gc_big);
        mmlGcBigFree(listNodeValue(ln));
        listDelNode(mml.gc_big, ln);
    }
}

/* The end of one step of the list GC: count the entries that it visited. */
static void mmlGcStepEnd(void) {
    mml.gc_visited += mml.gc_step_visited;
    if (mml.gc_step_visited > mml.gc_step_max) mml.gc_step_max = mml.gc_step_visited;
    mml.gc_step_visited = 0;
}

/* Drop the states that the scan found. The plain replicas of this node drop the same states, before the next write of this
 * node in the stream (replicationMMListGcDropped()). */
static void mmlGcDropVictims(mmlGcCtx *gc) {
    if (listLength(gc->victims) && !server.loading && server.active_replica && server.multi_master) replicationMMListGcDropped(gc->victims);
    listIter li;
    listNode *ln;
    listRewind(gc->victims, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmlDropState(listNodeValue(ln));
        sdsfree(listNodeValue(ln));
        mml.gc_removed++;
    }
    listRelease(gc->victims);
}

/* Remove list state that no frame can use: tombstones, set clocks and pending sets older than the cutoff, and the
 * state of a missing key with an older base clock and nothing else. A part of the states on each call, to the deadline
 * (ustime()): the large states first (mmlGcBigStep()), then the scan of mml.states goes on. The deadline is checked
 * also inside one large state, and a state with no entry older than the cutoff costs no walk (gc_low).
 * Return 1 at the end of a full scan that removed state: the replicas then remove the old entries too (mmListGcRequest()). */
int mmListGc(uint64_t cutoff, long long deadline) {
    if (mml.states == NULL || cutoff == 0) return 0;
    unsigned long long removed = mml.gc_removed;
    mmlGcCtx gc = {cutoff, listCreate(), 1, 0, 0};
    int big_done = mmlGcBigStep(&gc, deadline);
    if (big_done && !mml.gc_wait_end && ustime() < deadline) {
        for (unsigned long i = 1;; i++) {
            mml.gc_cursor = hashtableScan(mml.states, mml.gc_cursor, mmlGcScan, &gc);
            if (mml.gc_cursor == 0 || gc.big) break;
            if (((i & 15) == 0 || gc.work >= MML_GC_STATE_STEP) && ustime() >= deadline) break;
            if (gc.work >= MML_GC_STATE_STEP) gc.work = 0;
        }
        if (mml.gc_cursor == 0) mml.gc_wait_end = 1;
        if (gc.big) big_done = mmlGcBigStep(&gc, deadline);
    }
    mmlGcDropVictims(&gc);
    mmlGcStepEnd();
    if (mml.gc_removed != removed) mml.gc_cycle_removed = 1;
    if (!mml.gc_wait_end || !big_done) return 0;
    mml.gc_wait_end = 0;
    mml.gc_cycles++;
    if (!mml.gc_cycle_removed) return 0;
    mml.gc_cycle_removed = 0;
    return 1;
}

/* All list state with this cutoff in one pass (the load of an AOF). */
void mmListGcAll(uint64_t cutoff) {
    if (mml.states == NULL || cutoff == 0) return;
    mmlGcCtx gc = {cutoff, listCreate(), 0, 0, 0};
    unsigned long cursor = 0;
    do {
        cursor = hashtableScan(mml.states, cursor, mmlGcScan, &gc);
    } while (cursor != 0);
    mmlGcDropVictims(&gc);
    mmlGcStepEnd();
}

/* A replica: the GC of its primary did a full scan with this cutoff (MVCCSTATE LISTGC). mmListGcCron() removes the
 * old entries of the states in steps. A request during a scan needs one more full scan.
 * primary_drops: the primary sends each state that its GC removes (LIST items), so this node removes none itself: with its own
 * check, after the next write of the primary, it can keep a state that the primary removed, or remove one that the primary
 * keeps. Else (a primary of an older version) this node removes the states too. */
void mmListGcRequest(uint64_t cutoff, int primary_drops) {
    mml.gc_primary_drops = primary_drops;
    if (cutoff <= mml.gc_requested) return;
    if (mml.gc_requested || mml.gc_cursor || mml.gc_wait_end || (mml.gc_big && listLength(mml.gc_big)))
        mml.gc_requested_more = 1;
    mml.gc_requested = cutoff;
}

/* The GC that mmListGcRequest() asks for, in the time limit, until a full scan with the cutoff ends. A node with
 * multi-master on drops the request: its own GC (mmListGc()) scans the states. */
void mmListGcCron(long long deadline) {
    if (mml.gc_requested == 0) return;
    if (server.active_replica && server.multi_master) {
        mml.gc_requested = 0;
        mml.gc_requested_more = 0;
        return;
    }
    unsigned long long cycles = mml.gc_cycles;
    mmListGc(mml.gc_requested, deadline);
    if (mml.gc_cycles == cycles) return;
    if (mml.gc_requested_more)
        mml.gc_requested_more = 0;
    else
        mml.gc_requested = 0;
}

char *mmListInfo(char *info) {
    return sdscatprintf(info,
                        "mm_states_kept:%d\r\n"
                        "mm_list_keys:%lu\r\n"
                        "mm_list_ids:%llu\r\n"
                        "mm_list_tombstones:%llu\r\n"
                        "mm_list_fallbacks:%llu\r\n"
                        "mm_list_resyncs:%llu\r\n"
                        "mm_list_gc_removed:%llu\r\n"
                        "mm_list_merge_removed:%llu\r\n"
                        "mm_list_merge_joined:%llu\r\n"
                        "mm_list_gc_visited:%llu\r\n"
                        "mm_list_gc_step_max:%llu\r\n"
                        "mm_list_gc_state_resumes:%llu\r\n"
                        "mm_list_gc_big_states:%lu\r\n"
                        "mm_list_gc_lazy_frees:%llu\r\n",
                        server.mm_kept && (mmListStateCount() || mmOpsKeyCount() || mmOpsGcMarkCount() || replicationMMKeyClockCount(server.mvcc_key_clock)), mmListStateCount(), mml.explicit_ids, mml.tombstones, mml.fallbacks, mml.resyncs,
                        mml.gc_removed, mml.merge_removed, mml.merge_joined, mml.gc_visited, mml.gc_step_max, mml.gc_state_resumes,
                        mml.gc_big ? listLength(mml.gc_big) : 0UL, mml.gc_lazy_frees);
}
