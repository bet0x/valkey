/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* The content of strings, hashes, sets, sorted sets, streams and path hashes in the digest of a multi-master node.
 *
 * The term of a collection is the XOR of a hash of each element and its value; the term of a stream also has a hash of
 * its last ID (the nodes give a stream the same last ID, spec 020), so an empty stream has a term. The term of a string
 * is a hash of its length and of a polynomial of its bytes (mmcStrPolyBytes()). A hash field with a TTL has no hash, and
 * a key with a TTL has term 0: each node expires keys and fields itself, at a different time. The terms go into the MM
 * digest by XOR, so two nodes that processed the same frames have the same digest only if they have the same content.
 *
 * An element write changes the term in O(1) for each element: a frame around the command in call() reads the element
 * hashes of the elements that the command can change before and after the command. A write that changes a string in
 * place has a frame with the bytes that it can change, and changes the polynomial in O(changed bytes). A write of the
 * full key, a delete, a TTL write and a flush change the term with the hooks in db.c. A key with more than MMC_LARGE
 * elements keeps its content in a table, and a string with more than MMC_LARGE_STRING bytes its polynomial, so these
 * hooks are O(1) for it. */

#include "server.h"
#include "cluster.h"
#include "mm_content.h"

#define MMC_LARGE 128
#define MMC_LARGE_STRING 4096
#define MMC_MOD ((1ULL << 61) - 1)
#define MMC_BASE 0x0c2d5a7e3b9f1468ULL

enum {
    MMC_ELEM = 1,
    MMC_FULL,
    MMC_SPOP,
    MMC_RANGE,
};

typedef struct mmcDb {
    int dbid;
    int main;
    uint64_t digest;
    uint64_t *slots;
    dict *large;
} mmcDb;

typedef struct mmcKey {
    int dbid;
    sds name;
    int type;
    int mode;
    sds *elems;
    int nelems;
    int cap;
    uint64_t before;
    int ttl_before;
    int reset;
    uint64_t popped;
    int xadd;
    unsigned long long added;
    size_t lo;
    size_t hi;
    sds saved;
    size_t base;
    size_t oldlen;
    int str_before;
    int hll_before;
} mmcKey;

typedef struct mmcFrame {
    int nkeys;
    mmcKey *keys;
} mmcFrame;

static struct {
    int valid;
    int ndbs;
    mmcDb *dbs;
    mmcDb *temp;
    serverDb **temp_db;
    uint64_t total;
    uint64_t *slot_total;
    mmcFrame *frames;
    int nframes;
    int capframes;
    int spop_keys;
    unsigned long long recomputes;
    unsigned long long full_writes;
} mmc;

uint64_t siphash(const uint8_t *in, const size_t inlen, const uint8_t *k);
static const uint8_t mmc_seed[16] = {'v', 'a', 'l', 'k', 'e', 'y', '-', 'm', 'm', '-', 'c', 'o', 'n', 't', 'e', 'n'};

static void mmcLargeEntryFree(void *entry) {
    dictEntry *de = entry;
    sdsfree(dictGetKey(de));
    zfree(de);
}

static dictType mmcLargeDictType = {
    .entryGetKey = dictEntryGetKey,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = mmcLargeEntryFree,
};

/* ---------------------------------------------------------------------------------------------------------------- */

/* The SipHash key of the elements of a key: a hash of the key name, and the database and the type. */
static void mmcSeed(uint8_t seed[16], int dbid, const char *name, size_t len, int type) {
    uint64_t h = siphash((const uint8_t *)name, len, mmc_seed);
    uint64_t t = ((uint64_t)(uint32_t)dbid << 8) | (uint64_t)(type & 0xff);
    memrev64ifbe(&h);
    memrev64ifbe(&t);
    memcpy(seed, &h, 8);
    memcpy(seed + 8, &t, 8);
}

/* The hash of p, with a SipHash key made from the hash a of the part before it: so a field and its value, or the parts
 * of a stream entry, give one hash in which their order counts. */
static uint64_t mmcBind(uint64_t a, const uint8_t seed[16], const void *p, size_t len) {
    uint8_t k[16];
    memrev64ifbe(&a);
    memcpy(k, &a, 8);
    memcpy(k + 8, seed + 8, 8);
    return siphash(p, len, k);
}

static uint64_t mmcSetMember(const uint8_t seed[16], const char *m, size_t len) {
    return siphash((const uint8_t *)m, len, seed);
}

static uint64_t mmcHashField(const uint8_t seed[16], const char *f, size_t flen, const char *v, size_t vlen) {
    return mmcBind(siphash((const uint8_t *)f, flen, seed), seed, v, vlen);
}

static uint64_t mmcPathField(const uint8_t seed[16], const char *path, size_t plen, const char *f, size_t flen, const char *v, size_t vlen) {
    uint64_t h = mmcBind(siphash((const uint8_t *)path, plen, seed), seed, f, flen);
    return mmcBind(h ^ 0x9e3779b97f4a7c15ULL, seed, v, vlen);
}

static uint64_t mmcZsetMember(const uint8_t seed[16], const char *m, size_t len, double score) {
    uint64_t bits;
    memcpy(&bits, &score, sizeof(bits));
    memrev64ifbe(&bits);
    return mmcBind(siphash((const uint8_t *)m, len, seed), seed, &bits, sizeof(bits));
}

static uint64_t mmcStreamId(const uint8_t seed[16], const streamID *id) {
    uint64_t buf[2] = {htonu64(id->ms), htonu64(id->seq)};
    return siphash((const uint8_t *)buf, sizeof(buf), seed);
}

/* The hash of the last ID of a stream: not the hash of an entry with the same ID. */
static uint64_t mmcStreamLastId(const uint8_t seed[16], const streamID *id) {
    return mmcBind(0x6c6173742d696421ULL, seed, (uint64_t[2]){htonu64(id->ms), htonu64(id->seq)}, 2 * sizeof(uint64_t));
}

/* The hash of the entry at the position of si: its ID and its fields and values, in their order. */
static uint64_t mmcStreamEntry(const uint8_t seed[16], streamIterator *si, const streamID *id, int64_t numfields) {
    uint64_t h = mmcStreamId(seed, id);
    while (numfields--) {
        unsigned char *field, *value;
        int64_t field_len, value_len;
        streamIteratorGetField(si, &field, &value, &field_len, &value_len);
        h = mmcBind(h, seed, field, (size_t)field_len);
        h = mmcBind(h ^ 0x9e3779b97f4a7c15ULL, seed, value, (size_t)value_len);
    }
    return h;
}

static uint64_t mmcModReduce(uint64_t r) {
    r = (r & MMC_MOD) + (r >> 61);
    r = (r & MMC_MOD) + (r >> 61);
    return r == MMC_MOD ? 0 : r;
}

/* a x b mod 2^61-1, without 128-bit integers. */
static uint64_t mmcModMul(uint64_t a, uint64_t b) {
    uint64_t a0 = a & 0xffffffffULL, a1 = a >> 32, b0 = b & 0xffffffffULL, b1 = b >> 32;
    uint64_t lo = a0 * b0, mid = a1 * b0 + a0 * b1, hi = a1 * b1;
    return mmcModReduce((lo & MMC_MOD) + (lo >> 61) + (hi << 3) + (mid >> 29) + ((mid & 0x1fffffffULL) << 32));
}

static uint64_t mmcModPow(uint64_t e) {
    uint64_t r = 1, b = MMC_BASE;
    while (e) {
        if (e & 1) r = mmcModMul(r, b);
        b = mmcModMul(b, b);
        e >>= 1;
    }
    return r;
}

/* The bytes of a string value. buf keeps the digits of an integer value. */
static const char *mmcStrView(robj *o, char buf[LONG_STR_SIZE], size_t *len) {
    if (objectGetEncoding(o) == OBJ_ENCODING_INT) {
        *len = ll2string(buf, LONG_STR_SIZE, (long)objectGetVal(o));
        return buf;
    }
    *len = sdslen(objectGetVal(o));
    return objectGetVal(o);
}

/* A HyperLogLog header. Its cached cardinality (bytes 8 to 15) is not content: PFCOUNT writes it on one node only. */
static int mmcStrIsHll(const char *s, size_t len) {
    return len >= 16 && !memcmp(s, "HYLL", 4) && (unsigned char)s[4] <= 1 && !s[5] && !s[6] && !s[7];
}

/* Chunk j of a string of len bytes: bytes 7j to 7j+6, little endian, 0 after the end. s holds the bytes base to
 * base+n-1 of the string. */
static uint64_t mmcStrChunk(const char *s, size_t base, size_t n, size_t len, int hll, uint64_t j) {
    size_t first = (size_t)j * 7;
    if (first >= base && first + 8 <= base + n && first + 8 <= len && !(hll && first < 16)) {
        uint64_t w;
        memcpy(&w, s + first - base, sizeof(w));
        memrev64ifbe(&w);
        return w & 0x00ffffffffffffffULL;
    }
    uint64_t w = 0;
    for (int b = 6; b >= 0; b--) {
        size_t pos = first + b;
        unsigned char c = 0;
        if (pos < len && pos >= base && pos < base + n && !(hll && pos >= 8 && pos < 16)) c = (unsigned char)s[pos - base];
        w = (w << 8) | c;
    }
    return w;
}

#ifdef __SIZEOF_INT128__
/* A value below 2^61 + 2^7 that is x mod 2^61-1, for each 128-bit x. */
static uint64_t mmcModFold128(__uint128_t x) {
    __uint128_t y = (x & MMC_MOD) + (x >> 61);
    return (uint64_t)(y & MMC_MOD) + (uint64_t)(y >> 61);
}

/* x mod 2^61-1 for each 128-bit x. */
static uint64_t mmcModReduce128(__uint128_t x) {
    return mmcModReduce(mmcModFold128(x));
}

/* MMC_BASE^i mod 2^61-1 for i 0 to 8. */
static const uint64_t mmcBasePow[9] = {0x0000000000000001ULL, 0x0c2d5a7e3b9f1468ULL, 0x0a0630c87a776a4cULL,
                                       0x1462a16e5a1f4b94ULL, 0x0bbc7f7450e1ed2aULL, 0x1fd7fc48c9d6f842ULL,
                                       0x19fb99f15717131fULL, 0x069f49dd503849faULL, 0x059a83a889816560ULL};

/* The polynomial of a string: the sum of chunk j x MMC_BASE^j, mod 2^61-1. A change of some bytes changes only the
 * terms of their chunks, so a write in place changes it in O(changed bytes) (mmcStrPolyDelta()). Horner's rule on eight
 * chunks in each step: nine products of 62 bits fit in 128 bits, so a step has one partial reduction (the value stays
 * below 2^62) and the products do not wait for each other. The result is the same as with one chunk in each step; a
 * step of eight chunks takes about 17% less time for 1 KB than a step of four. */
static uint64_t mmcStrPolyBytes(const char *s, size_t len) {
    int hll = mmcStrIsHll(s, len);
    uint64_t p = 0, j = (len + 6) / 7;
    while (j % 8) {
        j--;
        p = mmcModReduce128((__uint128_t)p * MMC_BASE + mmcStrChunk(s, 0, len, len, hll, j));
    }
    while (j) {
        j -= 8;
        uint64_t c[8];
        if ((j + 7) * 7 + 8 <= len && !(hll && j * 7 < 16)) {
            for (int i = 0; i < 8; i++) {
                memcpy(&c[i], s + (j + i) * 7, sizeof(c[i]));
                memrev64ifbe(&c[i]);
                c[i] &= 0x00ffffffffffffffULL;
            }
        } else {
            for (int i = 0; i < 8; i++) c[i] = mmcStrChunk(s, 0, len, len, hll, j + i);
        }
        __uint128_t x = (__uint128_t)p * mmcBasePow[8] + c[0];
        for (int i = 1; i < 8; i++) x += (__uint128_t)c[i] * mmcBasePow[i];
        p = mmcModFold128(x);
    }
    return mmcModReduce(p);
}
#else
/* The polynomial of a string: the sum of chunk j x MMC_BASE^j, mod 2^61-1. A change of some bytes changes only the
 * terms of their chunks, so a write in place changes it in O(changed bytes) (mmcStrPolyDelta()). */
static uint64_t mmcStrPolyBytes(const char *s, size_t len) {
    int hll = mmcStrIsHll(s, len);
    uint64_t p = 0;
    for (uint64_t j = (len + 6) / 7; j-- > 0;) p = mmcModReduce(mmcModMul(p, MMC_BASE) + mmcStrChunk(s, 0, len, len, hll, j));
    return p;
}
#endif

static uint64_t mmcStrPoly(robj *o) {
    char buf[LONG_STR_SIZE];
    size_t len;
    const char *s = mmcStrView(o, buf, &len);
    return mmcStrPolyBytes(s, len);
}

/* The change of the polynomial of a string in the chunks of the bytes lo to hi-1. old holds the old bytes base to
 * base+n-1 (whole chunks), cur the new bytes. */
static uint64_t mmcStrPolyDelta(const char *old, size_t base, size_t n, size_t oldlen, int hll_old, const char *cur, size_t curlen, int hll_cur, size_t lo, size_t hi) {
    size_t end = oldlen > curlen ? oldlen : curlen;
    if (hi > end) hi = end;
    if (lo >= hi) return 0;
    uint64_t delta = 0, pw = 0, pj = UINT64_MAX, jend = (hi + 6) / 7;
    for (uint64_t j = lo / 7; j < jend; j++) {
        size_t first = (size_t)j * 7;
        if ((j & 7) == 0 && j + 8 <= jend && first >= 16 && first >= base && first + 56 <= base + n && first + 56 <= curlen &&
            !memcmp(old + first - base, cur + first, 56)) {
            j += 7;
            continue;
        }
        uint64_t a = mmcStrChunk(old, base, n, oldlen, hll_old, j), b = mmcStrChunk(cur, 0, curlen, curlen, hll_cur, j);
        if (a == b) continue;
        pw = pj != UINT64_MAX && j == pj + 1 ? mmcModMul(pw, MMC_BASE) : mmcModPow(j);
        pj = j;
        delta = mmcModReduce(delta + mmcModMul(mmcModReduce(b + MMC_MOD - a), pw));
    }
    return delta;
}

/* The term of a string: a hash of its polynomial and its length, with the SipHash key of the key. */
static uint64_t mmcStrTerm(int dbid, const char *name, size_t nlen, uint64_t poly, size_t len) {
    uint8_t seed[16];
    mmcSeed(seed, dbid, name, nlen, OBJ_STRING);
    uint64_t buf[2] = {htonu64(poly), htonu64((uint64_t)len)};
    return siphash((const uint8_t *)buf, sizeof(buf), seed);
}

static int mmcIsCollection(const robj *o) {
    return o && (o->type == OBJ_HASH || o->type == OBJ_SET || o->type == OBJ_ZSET || o->type == OBJ_STREAM || o->type == OBJ_PATH_HASH);
}

static int mmcHasTerm(const robj *o) {
    return o && (o->type == OBJ_STRING || mmcIsCollection(o));
}

static unsigned long mmcSize(robj *o) {
    switch (o->type) {
    case OBJ_HASH: return hashTypeLength(o);
    case OBJ_SET: return setTypeSize(o);
    case OBJ_ZSET: return zsetLength(o);
    case OBJ_STREAM: return streamLength(o);
    case OBJ_PATH_HASH: return ((pathHashObject *)objectGetVal(o))->num_fields;
    default: return 0;
    }
}

typedef struct mmcZsetWalk {
    const uint8_t *seed;
    uint64_t h;
} mmcZsetWalk;

static void mmcZsetWalkElement(void *privdata, const char *ele, size_t len, double score) {
    mmcZsetWalk *w = privdata;
    w->h ^= mmcZsetMember(w->seed, ele, len, score);
}

/* The content of a key (the XOR of its element hashes, or the string term, without the TTL rule of the key) with a
 * walk of all elements or bytes. 0 for a key of another type. */
static uint64_t mmcContentWalk(int dbid, const char *name, size_t len, robj *o) {
    if (o && o->type == OBJ_STRING) return mmcStrTerm(dbid, name, len, mmcStrPoly(o), stringObjectLen(o));
    if (!mmcIsCollection(o)) return 0;
    uint8_t seed[16];
    mmcSeed(seed, dbid, name, len, o->type);
    uint64_t h = 0;
    char buf[LONG_STR_SIZE];
    if (o->type == OBJ_HASH) {
        hashTypeIterator hi;
        hashTypeInitPersistentIterator(o, &hi);
        while (hashTypeNext(&hi) != C_ERR) {
            const char *f, *v;
            size_t flen, vlen;
            char vbuf[LONG_STR_SIZE];
            if (hi.encoding == OBJ_ENCODING_LISTPACK) {
                unsigned char *s;
                unsigned int l;
                long long ll;
                hashTypeCurrentFromListpack(&hi, OBJ_HASH_FIELD, &s, &l, &ll);
                if (s) {
                    f = (const char *)s;
                    flen = l;
                } else {
                    flen = ll2string(buf, sizeof(buf), ll);
                    f = buf;
                }
                hashTypeCurrentFromListpack(&hi, OBJ_HASH_VALUE, &s, &l, &ll);
                if (s) {
                    v = (const char *)s;
                    vlen = l;
                } else {
                    vlen = ll2string(vbuf, sizeof(vbuf), ll);
                    v = vbuf;
                }
            } else {
                f = hashTypeCurrentFromHashTable(&hi, OBJ_HASH_FIELD, &flen);
                v = hashTypeCurrentFromHashTable(&hi, OBJ_HASH_VALUE, &vlen);
            }
            h ^= mmcHashField(seed, f, flen, v, vlen);
        }
        hashTypeResetIterator(&hi);
    } else if (o->type == OBJ_SET) {
        setTypeIterator *si = setTypeInitIterator(o);
        char *str;
        size_t slen;
        int64_t ll;
        while (setTypeNext(si, &str, &slen, &ll) != -1) {
            if (str == NULL) {
                slen = ll2string(buf, sizeof(buf), ll);
                str = buf;
            }
            h ^= mmcSetMember(seed, str, slen);
        }
        setTypeReleaseIterator(si);
    } else if (o->type == OBJ_ZSET) {
        mmcZsetWalk w = {seed, 0};
        zsetForEachInRank(o, 0, -1, 0, mmcZsetWalkElement, &w);
        h = w.h;
    } else if (o->type == OBJ_PATH_HASH) {
        raxIterator ri;
        raxStart(&ri, ((pathHashObject *)objectGetVal(o))->index);
        raxSeek(&ri, "^", NULL, 0);
        while (raxNext(&ri)) {
            hashTypeIterator hi;
            hashTypeInitIterator(ri.data, &hi);
            while (hashTypeNext(&hi) != C_ERR) {
                sds f = hashTypeCurrentObjectNewSds(&hi, OBJ_HASH_FIELD);
                sds v = hashTypeCurrentObjectNewSds(&hi, OBJ_HASH_VALUE);
                h ^= mmcPathField(seed, (const char *)ri.key, ri.key_len, f, sdslen(f), v, sdslen(v));
                sdsfree(f);
                sdsfree(v);
            }
            hashTypeResetIterator(&hi);
        }
        raxStop(&ri);
    } else {
        streamIterator si;
        streamIteratorStart(&si, objectGetVal(o), NULL, NULL, 0);
        streamID id;
        int64_t numfields;
        while (streamIteratorGetID(&si, &id, &numfields)) h ^= mmcStreamEntry(seed, &si, &id, numfields);
        streamIteratorStop(&si);
        h ^= mmcStreamLastId(seed, &((stream *)objectGetVal(o))->last_id);
    }
    return h;
}

/* ---------------------------------------------------------------------------------------------------------------- */

static mmcDb *mmcDbsCreate(int main) {
    mmcDb *dbs = zcalloc(sizeof(mmcDb) * mmc.ndbs);
    for (int j = 0; j < mmc.ndbs; j++) {
        dbs[j].dbid = j;
        dbs[j].main = main;
    }
    return dbs;
}

static void mmcEnsureDbs(void) {
    if (mmc.dbs) return;
    mmc.ndbs = server.dbnum;
    mmc.dbs = mmcDbsCreate(1);
}

/* Change the term of a key by h. Only the databases of the keyspace (not a temporary database) are in the totals. */
static void mmcToggle(mmcDb *d, const char *name, size_t len, uint64_t h) {
    if (h == 0 || d == NULL) return;
    d->digest ^= h;
    if (d->main) {
        mmc.total ^= h;
        mmEpochContentToggle(d->dbid, name, len, h);
    }
    if (!replicationMMClusterProto()) return;
    int slot = (int)keyHashSlot(name, (int)len);
    if (d->slots == NULL) d->slots = zcalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
    d->slots[slot] ^= h;
    if (!d->main) return;
    if (mmc.slot_total == NULL) mmc.slot_total = zcalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
    mmc.slot_total[slot] ^= h;
}

/* Change the content term of a key by h in the epoch digest (mm_epoch.c). It has the content of a key with a TTL too.
 * added: the key is new in the keyspace (mmEpochToggleKey()). */
static void mmcEpoch(mmcDb *d, const char *name, size_t len, uint64_t h, int added) {
    if (h && d && d->main) mmEpochToggleKey(d->dbid, name, len, h, added);
}

static dictEntry *mmcLargeFind(mmcDb *d, sds name) {
    if (d == NULL || d->large == NULL) return NULL;
    return dictFind(d->large, name);
}

static void mmcLargeSet(mmcDb *d, sds name, uint64_t content) {
    if (d->large == NULL) d->large = dictCreate(&mmcLargeDictType);
    dictEntry *existing = NULL;
    sds key = sdsdup(name);
    dictEntry *de = dictAddRaw(d->large, key, &existing);
    if (de == NULL) {
        sdsfree(key);
        de = existing;
    }
    dictSetUnsignedIntegerVal(de, content);
}

static void mmcLargeDel(mmcDb *d, sds name) {
    if (d == NULL || d->large == NULL) return;
    dictDelete(d->large, name);
}

static int mmcIsLarge(robj *o) {
    if (o->type == OBJ_STRING) return stringObjectLen(o) > MMC_LARGE_STRING;
    return mmcSize(o) > MMC_LARGE;
}

/* The content of a key from the value that the table keeps for a large key: the content of a collection, the
 * polynomial of a string. */
static uint64_t mmcContentOfLarge(int dbid, const char *name, size_t len, robj *o, uint64_t lv) {
    return o->type == OBJ_STRING ? mmcStrTerm(dbid, name, len, lv, stringObjectLen(o)) : lv;
}

/* Walk a key: return its content, and in *lv the value for the table of large keys. */
static uint64_t mmcWalk(int dbid, const char *name, size_t len, robj *o, uint64_t *lv) {
    *lv = 0;
    if (!mmcHasTerm(o)) return 0;
    *lv = o->type == OBJ_STRING ? mmcStrPoly(o) : mmcContentWalk(dbid, name, len, o);
    return mmcContentOfLarge(dbid, name, len, o, *lv);
}

/* The content of a key: from the table for a large key, else with a walk. */
static uint64_t mmcContent(mmcDb *d, sds name, robj *o) {
    if (!mmcHasTerm(o)) return 0;
    dictEntry *de = mmcLargeFind(d, name);
    if (de) return mmcContentOfLarge(d->dbid, name, sdslen(name), o, dictGetUnsignedIntegerVal(de));
    return mmcContentWalk(d->dbid, name, sdslen(name), o);
}

/* Set the table entry of a key after a write of its full value: a large key gets lv, a small key no entry. */
static void mmcLargeUpdate(mmcDb *d, sds name, robj *o, uint64_t lv) {
    if (mmcHasTerm(o) && mmcIsLarge(o))
        mmcLargeSet(d, name, lv);
    else
        mmcLargeDel(d, name);
}

static void mmcClearState(mmcDb *d) {
    if (d->main) mmc.total ^= d->digest;
    d->digest = 0;
    if (d->slots) {
        if (d->main && mmc.slot_total)
            for (int s = 0; s < CLUSTER_SLOTS; s++) mmc.slot_total[s] ^= d->slots[s];
        memset(d->slots, 0, sizeof(uint64_t) * CLUSTER_SLOTS);
    }
    if (d->large) dictEmpty(d->large, NULL);
}

static void mmcClearDb(int dbid) {
    mmcClearState(&mmc.dbs[dbid]);
}

static void mmcClear(void) {
    for (int j = 0; j < mmc.ndbs; j++) mmcClearDb(j);
    mmc.total = 0;
    if (mmc.slot_total) memset(mmc.slot_total, 0, sizeof(uint64_t) * CLUSTER_SLOTS);
}

/* Compute all terms again from the data, with a walk of all keys. The epoch digest gets no change: the caller makes
 * its terms not valid if the content terms were not valid. */
static void mmcRecompute(void) {
    mmEpochPause(1);
    mmcEnsureDbs();
    mmcClear();
    for (int j = 0; j < server.dbnum && j < mmc.ndbs; j++) {
        serverDb *db = server.db[j];
        if (db == NULL) continue;
        kvstoreIterator *it = kvstoreIteratorInit(db->keys, HASHTABLE_ITER_SAFE | HASHTABLE_ITER_PREFETCH_VALUES);
        void *next;
        while (kvstoreIteratorNext(it, &next)) {
            robj *o = next;
            if (!mmcHasTerm(o)) continue;
            sds name = objectGetKey(o);
            uint64_t lv, c = mmcWalk(j, name, sdslen(name), o, &lv);
            if (mmcIsLarge(o)) mmcLargeSet(&mmc.dbs[j], name, lv);
            if (objectGetExpire(o) == -1) mmcToggle(&mmc.dbs[j], name, sdslen(name), c);
        }
        kvstoreIteratorRelease(it);
    }
    mmc.valid = 1;
    mmEpochPause(0);
}

/* Compute the terms if they are not valid, but not during a load or a command. */
static void mmcEnsure(void) {
    if (!server.mm_content_tracking || mmc.valid || server.loading || server.async_loading || mmc.nframes) return;
    mmEpochInvalidate();
    mmcRecompute();
    mmc.recomputes++;
}

/* The terms of the database db: a database of the keyspace, or a temporary database that a replica loads. NULL if the
 * terms are not kept. */
static mmcDb *mmcStateOf(serverDb *db) {
    if (!mmc.valid || db == NULL || db->id < 0) return NULL;
    mmcEnsureDbs();
    if (db->id >= mmc.ndbs) return NULL;
    if (server.db[db->id] == db) return &mmc.dbs[db->id];
    if (mmc.temp && mmc.temp_db[db->id] == db) return &mmc.temp[db->id];
    return NULL;
}

static mmcKey *mmcClaimed(int dbid, const char *name, size_t len) {
    for (int f = 0; f < mmc.nframes; f++) {
        mmcFrame *fr = &mmc.frames[f];
        for (int i = 0; i < fr->nkeys; i++) {
            mmcKey *k = &fr->keys[i];
            if (k->dbid == dbid && sdslen(k->name) == len && !memcmp(k->name, name, len)) return k;
        }
    }
    return NULL;
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* A key changed in db.c: added (old NULL), replaced, or removed (val NULL). The old term goes and the new term comes.
 * A replace keeps the TTL of the key, and old can be an object without the TTL (dbSetValue() swaps the values): val
 * gives the TTL of both. A key of a frame gets no change here: the frame gives it after the command. A string of a
 * frame that gets another value object can have other bytes out of the range of the frame: the frame then walks the
 * new value. */
void mmContentKeyChanged(serverDb *db, robj *key, robj *old, robj *val) {
    if (!mmcHasTerm(old) && !mmcHasTerm(val)) return;
    mmcDb *d = mmcStateOf(db);
    if (d == NULL) return;
    sds name = objectGetVal(key);
    mmcKey *k = d->main ? mmcClaimed(db->id, name, sdslen(name)) : NULL;
    if (k) {
        if (val == NULL || (k->mode == MMC_RANGE && old != NULL && old != val)) k->reset = 1;
        return;
    }
    if (mmcHasTerm(old)) {
        uint64_t oc = mmcContent(d, name, old);
        if (objectGetExpire(val ? val : old) == -1) mmcToggle(d, name, sdslen(name), oc);
        mmcEpoch(d, name, sdslen(name), oc, 0);
    }
    if (old) mmcLargeDel(d, name);
    if (!mmcHasTerm(val)) return;
    uint64_t lv, c = mmcWalk(db->id, name, sdslen(name), val, &lv);
    mmcLargeUpdate(d, name, val, lv);
    if (objectGetExpire(val) == -1) mmcToggle(d, name, sdslen(name), c);
    mmcEpoch(d, name, sdslen(name), c, old == NULL);
}

/* The TTL of a key changed: a key that gets a TTL loses its term, a key that loses its TTL gets it. The epoch digest
 * keeps the content term of a key with a TTL: no change there. */
void mmContentExpireChanged(serverDb *db, robj *key, robj *val, long long old_when, long long new_when) {
    if (!mmcHasTerm(val) || (old_when == -1) == (new_when == -1)) return;
    mmcDb *d = mmcStateOf(db);
    if (d == NULL) return;
    sds name = objectGetVal(key);
    if (d->main && mmcClaimed(db->id, name, sdslen(name))) return;
    mmcToggle(d, name, sdslen(name), mmcContent(d, name, val));
}

/* emptyData(): the terms of the database dbnum (-1: all) go. */
void mmContentEmptied(int dbnum) {
    if (!server.mm_content_tracking || mmc.dbs == NULL) return;
    if (dbnum == -1) {
        mmcClear();
    } else if (dbnum < mmc.ndbs) {
        mmcClearDb(dbnum);
    }
}

/* The data changed without the hooks (a swap with temporary databases without their terms): the terms are computed again. */
static void mmcInvalidate(void) {
    mmEpochInvalidate();
    mmc.valid = 0;
    if (mmc.dbs) mmcClear();
}

/* The terms of each slot are kept only with the protocol of peer clusters: a change of the protocol on a standalone node
 * computes all terms again. */
void mmContentInvalidate(void) {
    mmcInvalidate();
}

static void mmcDbsFree(mmcDb *dbs) {
    if (dbs == NULL) return;
    for (int j = 0; j < mmc.ndbs; j++) {
        zfree(dbs[j].slots);
        if (dbs[j].large) dictRelease(dbs[j].large);
    }
    zfree(dbs);
}

static void mmcTempFree(void) {
    mmcDbsFree(mmc.temp);
    mmc.temp = NULL;
    mmc.temp_db = NULL;
}

/* A replica starts to load into the temporary databases tempDb: their keys get terms too. */
void mmContentTempDbCreated(serverDb **tempDb) {
    mmcTempFree();
    if (!server.mm_content_tracking || !mmc.valid) return;
    mmcEnsureDbs();
    mmc.temp = mmcDbsCreate(0);
    mmc.temp_db = tempDb;
}

/* The temporary databases tempDb become the keyspace (swapMainDbWithTempDb()): their terms become the terms of the
 * keyspace, and the old terms go with the old data to tempDb. Without the terms of tempDb, all terms are computed again. */
void mmContentTempDbSwapped(serverDb **tempDb) {
    if (mmc.temp == NULL || mmc.temp_db != tempDb || !mmc.valid) {
        mmcTempFree();
        mmcInvalidate();
        return;
    }
    mmEpochInvalidate();
    for (int j = 0; j < mmc.ndbs; j++) {
        mmcDb *m = &mmc.dbs[j], *t = &mmc.temp[j];
        mmc.total ^= m->digest ^ t->digest;
        if (mmc.slot_total == NULL && t->slots) mmc.slot_total = zcalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
        for (int s = 0; mmc.slot_total && s < CLUSTER_SLOTS; s++)
            mmc.slot_total[s] ^= (m->slots ? m->slots[s] : 0) ^ (t->slots ? t->slots[s] : 0);
        mmcDb aux = *m;
        m->digest = t->digest;
        m->slots = t->slots;
        m->large = t->large;
        t->digest = aux.digest;
        t->slots = aux.slots;
        t->large = aux.large;
    }
}

void mmContentTempDbDiscarded(serverDb **tempDb) {
    if (mmc.temp_db == tempDb) mmcTempFree();
}

static void mmcFree(void) {
    mmcTempFree();
    mmcDbsFree(mmc.dbs);
    zfree(mmc.slot_total);
    mmc.dbs = NULL;
    mmc.slot_total = NULL;
    mmc.ndbs = 0;
    mmc.total = 0;
    mmc.valid = 0;
}

/* Content tracking is on for a multi-master node (active-replica and multi-master), and for a replica that applies the
 * frames with the multi-master rules (replicationMMUpdateContentTracking()). When it starts, the node computes all
 * terms (after a load, when the load ends). */
void mmContentSetTracking(int on) {
    if (on == server.mm_content_tracking) return;
    server.mm_content_tracking = on;
    if (!on) {
        mmcFree();
        return;
    }
    mmc.valid = 0;
    mmcEnsure();
}

/* Content tracking at startup, from the config file: the keyspace is empty, so the terms are valid. */
void mmContentStartup(int on) {
    server.mm_content_tracking = on;
    mmc.valid = on;
}

void mmContentCron(void) {
    mmcEnsure();
}

/* The content digest of the database dbid of the keyspace, 0 if the terms are not valid. */
uint64_t mmContentDbDigest(int dbid) {
    if (!mmContentTermsValid() || dbid < 0 || dbid >= mmc.ndbs || mmc.dbs == NULL) return 0;
    return mmc.dbs[dbid].digest;
}

uint64_t mmContentDigest(void) {
    mmcEnsure();
    return server.mm_content_tracking && mmc.valid ? mmc.total : 0;
}

/* Return 1 if the content terms of the keyspace are valid. */
int mmContentTermsValid(void) {
    return server.mm_content_tracking && mmc.valid;
}

/* Return 1 while a frame is open: the content terms of its keys change at its end. */
int mmContentInFrame(void) {
    return mmc.nframes > 0;
}

/* The content term of the key name with the value o in the database dbid of the keyspace, also for a key with a TTL
 * (the epoch digest has it; the MM digest does not). */
uint64_t mmContentKeyTerm(int dbid, sds name, robj *o) {
    if (!mmContentTermsValid() || dbid < 0 || dbid >= mmc.ndbs || o == NULL) return 0;
    return mmcContent(&mmc.dbs[dbid], name, o);
}

/* Cluster mode: the content digest of the slot in the database dbid of the keyspace, 0 if the terms are not valid. */
uint64_t mmContentDbSlotDigest(int dbid, int slot) {
    if (!mmContentTermsValid() || dbid < 0 || dbid >= mmc.ndbs || mmc.dbs == NULL || mmc.dbs[dbid].slots == NULL) return 0;
    if (slot < 0 || slot >= CLUSTER_SLOTS) return 0;
    return mmc.dbs[dbid].slots[slot];
}

uint64_t mmContentSlotDigest(int slot) {
    mmcEnsure();
    if (!server.mm_content_tracking || !mmc.valid || mmc.slot_total == NULL || slot < 0 || slot >= CLUSTER_SLOTS) return 0;
    return mmc.slot_total[slot];
}

unsigned long long mmContentRecomputes(void) {
    return mmc.recomputes;
}

unsigned long long mmContentFullWrites(void) {
    return mmc.full_writes;
}

unsigned long mmContentLargeKeys(void) {
    unsigned long n = 0;
    for (int j = 0; j < mmc.ndbs; j++)
        if (mmc.dbs[j].large) n += dictSize(mmc.dbs[j].large);
    return n;
}

/* ---------------------------------------------------------------------------------------------------------------- */

static uint64_t mmcElemHash(const mmcKey *k, const uint8_t seed[16], robj *o, sds e) {
    if (o == NULL || o->type != k->type) return 0;
    if (k->type == OBJ_HASH) {
        unsigned char *vstr = NULL;
        unsigned int vlen = 0;
        long long vll = 0;
        mstime_t expiry = EXPIRY_NONE;
        if (hashTypeGetValue(o, e, &vstr, &vlen, &vll, &expiry) != C_OK || expiry != EXPIRY_NONE) return 0;
        char buf[LONG_STR_SIZE];
        if (vstr == NULL) {
            vlen = ll2string(buf, sizeof(buf), vll);
            vstr = (unsigned char *)buf;
        }
        return mmcHashField(seed, e, sdslen(e), (const char *)vstr, vlen);
    }
    if (k->type == OBJ_PATH_HASH) {
        const char *path, *field;
        size_t plen, flen;
        if (pathHashElemSplit(e, sdslen(e), &path, &plen, &field, &flen) != C_OK) return 0;
        robj *payload = pathHashTypeGetPayload(o, path, plen);
        unsigned char *vstr = NULL;
        unsigned int vlen = 0;
        long long vll = 0;
        mstime_t expiry = EXPIRY_NONE;
        sds f = sdsnewlen(field, flen);
        int found = payload && hashTypeGetValue(payload, f, &vstr, &vlen, &vll, &expiry) == C_OK;
        sdsfree(f);
        if (!found) return 0;
        char buf[LONG_STR_SIZE];
        if (vstr == NULL) {
            vlen = ll2string(buf, sizeof(buf), vll);
            vstr = (unsigned char *)buf;
        }
        return mmcPathField(seed, path, plen, field, flen, (const char *)vstr, vlen);
    }
    if (k->type == OBJ_SET) return setTypeIsMember(o, e) ? mmcSetMember(seed, e, sdslen(e)) : 0;
    if (k->type == OBJ_ZSET) {
        double score;
        return zsetScore(o, e, &score) == C_OK ? mmcZsetMember(seed, e, sdslen(e), score) : 0;
    }
    if (k->type == OBJ_STREAM && sdslen(e) == sizeof(streamID)) {
        streamID id;
        memcpy(&id, e, sizeof(id));
        streamIterator si;
        streamIteratorStart(&si, objectGetVal(o), &id, &id, 0);
        streamID found;
        int64_t numfields;
        uint64_t h = 0;
        if (streamIteratorGetID(&si, &found, &numfields)) h = mmcStreamEntry(seed, &si, &found, numfields);
        streamIteratorStop(&si);
        return h;
    }
    return 0;
}

/* The hashes of the elements of a frame key, and for a stream the hash of its last ID: a stream write of a frame can
 * change the last ID (XADD, MVCCXADD, XSETID). */
static uint64_t mmcElemsHash(const mmcKey *k, robj *o) {
    if (o == NULL || o->type != k->type || (k->nelems == 0 && k->type != OBJ_STREAM)) return 0;
    uint8_t seed[16];
    mmcSeed(seed, k->dbid, k->name, sdslen(k->name), k->type);
    uint64_t h = 0;
    for (int i = 0; i < k->nelems; i++) h ^= mmcElemHash(k, seed, o, k->elems[i]);
    if (k->type == OBJ_STREAM) h ^= mmcStreamLastId(seed, &((stream *)objectGetVal(o))->last_id);
    return h;
}

static void mmcAddElem(mmcKey *k, const char *p, size_t len) {
    if (k->nelems == k->cap) {
        k->cap = k->cap ? k->cap * 2 : 8;
        k->elems = zrealloc(k->elems, sizeof(sds) * k->cap);
    }
    k->elems[k->nelems++] = sdsnewlen(p, len);
}

static void mmcAddElemObj(mmcKey *k, robj *arg) {
    robj *dec = getDecodedObject(arg);
    sds s = objectGetVal(dec);
    mmcAddElem(k, s, sdslen(s));
    decrRefCount(dec);
}

static int mmcParseStreamId(robj *arg, streamID *id) {
    robj *dec = getDecodedObject(arg);
    int ret = streamParseID(dec, id);
    decrRefCount(dec);
    return ret;
}

static void mmcAddStreamId(mmcKey *k, const streamID *id) {
    mmcAddElem(k, (const char *)id, sizeof(*id));
}

static int mmcSdsCompare(const void *a, const void *b) {
    return sdscmp(*(const sds *)a, *(const sds *)b);
}

/* Remove the elements that are more than one time in the candidates: an element hash must be in the XOR one time. */
static void mmcUniqueElems(mmcKey *k) {
    if (k->nelems < 2) return;
    qsort(k->elems, k->nelems, sizeof(sds), mmcSdsCompare);
    int n = 1;
    for (int i = 1; i < k->nelems; i++) {
        if (sdscmp(k->elems[i], k->elems[n - 1]) == 0) {
            sdsfree(k->elems[i]);
        } else {
            k->elems[n++] = k->elems[i];
        }
    }
    k->nelems = n;
}

static void mmcKeyFree(mmcKey *k) {
    for (int i = 0; i < k->nelems; i++) sdsfree(k->elems[i]);
    zfree(k->elems);
    sdsfree(k->name);
    sdsfree(k->saved);
}

typedef struct mmcPlan {
    client *c;
    serverDb *db;
    mmcFrame fr;
} mmcPlan;

/* Add a key to the frame of a command. An expired key is removed first, as the command does it. A key that an outer
 * frame has stays in the outer frame. */
static mmcKey *mmcPlanKey(mmcPlan *p, robj *keyobj, int type, int mode) {
    robj *dec = getDecodedObject(keyobj);
    sds name = objectGetVal(dec);
    int dbid = p->db->id;
    mmcKey *k = NULL;
    for (int i = 0; i < p->fr.nkeys; i++) {
        if (sdscmp(p->fr.keys[i].name, name) == 0) {
            k = &p->fr.keys[i];
            break;
        }
    }
    if (k == NULL && !mmcClaimed(dbid, name, sdslen(name))) {
        if (p->c) lookupKeyWriteWithFlags(p->db, dec, LOOKUP_NOTOUCH | LOOKUP_NOHOTKEYS);
        p->fr.keys = zrealloc(p->fr.keys, sizeof(mmcKey) * (p->fr.nkeys + 1));
        k = &p->fr.keys[p->fr.nkeys++];
        memset(k, 0, sizeof(*k));
        k->dbid = dbid;
        k->name = sdsdup(name);
        k->type = type;
        k->mode = mode;
    }
    decrRefCount(dec);
    return k;
}

static robj *mmcPlanObject(mmcPlan *p, mmcKey *k) {
    return dbFind(p->db, k->name);
}

static void mmcZsetCollectElement(void *privdata, const char *ele, size_t len, double score) {
    UNUSED(score);
    mmcAddElem(privdata, ele, len);
}

/* Elements at positions first, first + stride, ... up to the end of argv. */
static void mmcPlanArgs(mmcPlan *p, int type, int first, int stride) {
    client *c = p->c;
    mmcKey *k = mmcPlanKey(p, c->argv[1], type, MMC_ELEM);
    if (k == NULL) return;
    for (int i = first; i < c->argc; i += stride) mmcAddElemObj(k, c->argv[i]);
}

/* HGETDEL, HSETEX, HGETEX, HEXPIRE, HPEXPIRE, HEXPIREAT, HPEXPIREAT, HPERSIST: FIELDS numfields field [value] ... */
static int mmcPlanFields(mmcPlan *p, int stride) {
    client *c = p->c;
    for (int i = 2; i + 1 < c->argc; i++) {
        if (!sdsEncodedObject(c->argv[i]) || strcasecmp(objectGetVal(c->argv[i]), "FIELDS")) continue;
        long long n;
        if (getLongLongFromObject(c->argv[i + 1], &n) != C_OK || n <= 0 || i + 2 + n * stride != c->argc) return 0;
        mmcPlanArgs(p, OBJ_HASH, i + 2, stride);
        return 1;
    }
    return 0;
}

/* ZADD and GEOADD: the options, then groups of size stride with the member last. */
static int mmcPlanZadd(mmcPlan *p, int stride) {
    client *c = p->c;
    int i = 2;
    while (i < c->argc && sdsEncodedObject(c->argv[i])) {
        sds opt = objectGetVal(c->argv[i]);
        if (strcasecmp(opt, "NX") && strcasecmp(opt, "XX") && strcasecmp(opt, "GT") && strcasecmp(opt, "LT") &&
            strcasecmp(opt, "CH") && strcasecmp(opt, "INCR"))
            break;
        i++;
    }
    if (i >= c->argc || (c->argc - i) % stride) return 0;
    mmcPlanArgs(p, OBJ_ZSET, i + stride - 1, stride);
    return 1;
}

/* The first or last count elements of a sorted set (ZPOPMIN, ZPOPMAX and the blocking and ZMPOP variants). */
static void mmcPlanZpop(mmcPlan *p, robj *keyobj, int max, long long count) {
    mmcKey *k = mmcPlanKey(p, keyobj, OBJ_ZSET, MMC_ELEM);
    if (k == NULL || count <= 0) return;
    robj *o = mmcPlanObject(p, k);
    if (o == NULL || o->type != OBJ_ZSET) return;
    long end = count > LONG_MAX ? LONG_MAX : (long)count - 1;
    zsetForEachInRank(o, 0, end, max, mmcZsetCollectElement, k);
}

/* ZREMRANGEBYRANK, ZREMRANGEBYSCORE, ZREMRANGEBYLEX: the elements in the range. A range that is not valid fails the
 * command. */
static void mmcPlanZremrange(mmcPlan *p, int rangetype) {
    client *c = p->c;
    mmcKey *k = mmcPlanKey(p, c->argv[1], OBJ_ZSET, MMC_ELEM);
    if (k == NULL || c->argc != 4) return;
    robj *o = mmcPlanObject(p, k);
    if (o == NULL || o->type != OBJ_ZSET) return;
    if (rangetype == 0) {
        long long start, end;
        if (getLongLongFromObject(c->argv[2], &start) != C_OK || getLongLongFromObject(c->argv[3], &end) != C_OK) return;
        zsetForEachInRank(o, (long)start, (long)end, 0, mmcZsetCollectElement, k);
    } else {
        zsetForEachInRange(o, rangetype == 2, c->argv[2], c->argv[3], mmcZsetCollectElement, k);
    }
}

/* ZMPOP numkeys key ... MIN|MAX [COUNT count], and BZMPOP with the timeout first. */
static int mmcPlanZmpop(mmcPlan *p, int first) {
    client *c = p->c;
    long long numkeys, count = 1;
    if (first >= c->argc || getLongLongFromObject(c->argv[first], &numkeys) != C_OK || numkeys <= 0 || first + 1 + numkeys >= c->argc)
        return 0;
    int w = first + 1 + (int)numkeys;
    if (!sdsEncodedObject(c->argv[w])) return 0;
    int max = !strcasecmp(objectGetVal(c->argv[w]), "MAX");
    if (!max && strcasecmp(objectGetVal(c->argv[w]), "MIN")) return 0;
    if (w + 1 < c->argc) {
        if (w + 3 != c->argc || !sdsEncodedObject(c->argv[w + 1]) || strcasecmp(objectGetVal(c->argv[w + 1]), "COUNT") ||
            getLongLongFromObject(c->argv[w + 2], &count) != C_OK)
            return 0;
    }
    for (int i = first + 1; i < w; i++) mmcPlanZpop(p, c->argv[i], max, count);
    return 1;
}

/* SPOP: all members if the command removes the key, else the members that it propagates as SREM. */
static int mmcPlanSpop(mmcPlan *p) {
    client *c = p->c;
    long long count = 1;
    if (c->argc == 3 && (getLongLongFromObject(c->argv[2], &count) != C_OK || count < 0)) return 1;
    if (c->argc > 3) return 1;
    mmcKey *k = mmcPlanKey(p, c->argv[1], OBJ_SET, MMC_ELEM);
    if (k == NULL || count == 0) return 1;
    robj *o = mmcPlanObject(p, k);
    if (o == NULL || o->type != OBJ_SET) return 1;
    if ((unsigned long long)count < setTypeSize(o)) {
        k->mode = MMC_SPOP;
        mmc.spop_keys++;
        return 1;
    }
    setTypeIterator *si = setTypeInitIterator(o);
    char *str;
    size_t len;
    int64_t ll;
    char buf[LONG_STR_SIZE];
    while (setTypeNext(si, &str, &len, &ll) != -1) {
        if (str == NULL) {
            len = ll2string(buf, sizeof(buf), ll);
            str = buf;
        }
        mmcAddElem(k, str, len);
    }
    setTypeReleaseIterator(si);
    return 1;
}

/* The head entries that a trim of XADD or XTRIM can remove: with MAXLEN the first length - maxlen entries (one more
 * for XADD), with MINID the entries below the ID, at most the LIMIT of an approximate trim. */
static int mmcPlanStreamTrim(mmcPlan *p, int xadd) {
    client *c = p->c;
    int strategy = 0, approx = 0, limit_given = 0;
    long long maxlen = 0, limit = 0;
    streamID minid = {0, 0};
    int i = 2;
    for (; i < c->argc; i++) {
        if (!sdsEncodedObject(c->argv[i])) {
            if (xadd) break;
            return 0;
        }
        char *opt = objectGetVal(c->argv[i]);
        int more = c->argc - 1 - i;
        if (xadd && opt[0] == '*' && opt[1] == '\0') break;
        if ((!strcasecmp(opt, "MAXLEN") || !strcasecmp(opt, "MINID")) && more) {
            if (strategy) return 0;
            strategy = !strcasecmp(opt, "MAXLEN") ? 1 : 2;
            approx = 0;
            if (more >= 2 && sdsEncodedObject(c->argv[i + 1])) {
                char *next = objectGetVal(c->argv[i + 1]);
                if ((next[0] == '~' || next[0] == '=') && next[1] == '\0') {
                    approx = next[0] == '~';
                    i++;
                }
            }
            if (strategy == 1) {
                if (getLongLongFromObject(c->argv[i + 1], &maxlen) != C_OK || maxlen < 0) return 0;
            } else if (mmcParseStreamId(c->argv[i + 1], &minid) != C_OK) {
                return 0;
            }
            i++;
        } else if (!strcasecmp(opt, "LIMIT") && more) {
            if (getLongLongFromObject(c->argv[i + 1], &limit) != C_OK || limit < 0) return 0;
            limit_given = 1;
            i++;
        } else if (xadd && !strcasecmp(opt, "NOMKSTREAM")) {
            continue;
        } else if (xadd) {
            break;
        } else {
            return 0;
        }
    }
    mmcKey *k = mmcPlanKey(p, c->argv[1], OBJ_STREAM, MMC_ELEM);
    if (k == NULL) return 1;
    k->xadd = xadd;
    robj *o = mmcPlanObject(p, k);
    if (o == NULL || o->type != OBJ_STREAM) return 1;
    stream *s = objectGetVal(o);
    k->added = s->entries_added;
    if (!strategy) return 1;
    if (mustObeyClient(c) || !approx)
        limit = 0;
    else if (!limit_given)
        limit = server.stream_node_max_entries ? 100 * (long long)server.stream_node_max_entries : 0;
    long long n = -1;
    if (strategy == 1) {
        n = (long long)s->length + (xadd ? 1 : 0) - maxlen;
        if (n <= 0) return 1;
    }
    if (limit > 0 && (n < 0 || n > limit)) n = limit;
    streamIterator si;
    streamIteratorStart(&si, s, NULL, NULL, 0);
    streamID id;
    int64_t numfields;
    while ((n < 0 || n-- > 0) && streamIteratorGetID(&si, &id, &numfields)) {
        if (strategy == 2 && streamCompareID(&id, &minid) >= 0) break;
        mmcAddStreamId(k, &id);
        while (numfields--) {
            unsigned char *field, *value;
            int64_t field_len, value_len;
            streamIteratorGetField(&si, &field, &value, &field_len, &value_len);
        }
    }
    streamIteratorStop(&si);
    return 1;
}

/* Stream IDs at positions first, first + stride, ... (XDEL), or after IDS numids (XDELEX, XACKDEL). */
static int mmcPlanStreamIds(mmcPlan *p, int first, int ids_keyword) {
    client *c = p->c;
    if (ids_keyword) {
        first = -1;
        for (int i = 2; i + 1 < c->argc; i++) {
            if (!sdsEncodedObject(c->argv[i]) || strcasecmp(objectGetVal(c->argv[i]), "IDS")) continue;
            long long n;
            if (getLongLongFromObject(c->argv[i + 1], &n) != C_OK || n <= 0 || i + 2 + n != c->argc) return 0;
            first = i + 2;
            break;
        }
        if (first < 0) return 0;
    }
    mmcKey *k = mmcPlanKey(p, c->argv[1], OBJ_STREAM, MMC_ELEM);
    if (k == NULL) return 1;
    for (int i = first; i < c->argc; i++) {
        streamID id;
        if (mmcParseStreamId(c->argv[i], &id) != C_OK) return 0;
        mmcAddStreamId(k, &id);
    }
    return 1;
}

/* MVCCXADD key id numfields field value ... [id numfields field value ...] */
static int mmcPlanMvccxadd(mmcPlan *p) {
    client *c = p->c;
    mmcKey *k = mmcPlanKey(p, c->argv[1], OBJ_STREAM, MMC_ELEM);
    if (k == NULL || streamIsMvccCreate(c->argv, c->argc) || streamIsMvccLastId(c->argv, c->argc)) return 1;
    for (int j = 2; j < c->argc;) {
        streamID id;
        long long n;
        if (mmcParseStreamId(c->argv[j], &id) != C_OK || j + 1 >= c->argc || getLongLongFromObject(c->argv[j + 1], &n) != C_OK || n <= 0)
            return 0;
        mmcAddStreamId(k, &id);
        j += 2 + (int)n * 2;
    }
    return 1;
}

static void mmcAddPathField(mmcKey *k, robj *path, robj *field) {
    robj *p = getDecodedObject(path), *f = getDecodedObject(field);
    sds name = pathHashElemName(objectGetVal(p), sdslen(objectGetVal(p)), objectGetVal(f), sdslen(objectGetVal(f)));
    mmcAddElem(k, name, sdslen(name));
    sdsfree(name);
    decrRefCount(p);
    decrRefCount(f);
}

/* All fields of a path (its payload). */
static void mmcAddPathFields(mmcKey *k, const unsigned char *path, size_t plen, robj *payload) {
    hashTypeIterator hi;
    hashTypeInitIterator(payload, &hi);
    while (hashTypeNext(&hi) != C_ERR) {
        sds f = hashTypeCurrentObjectNewSds(&hi, OBJ_HASH_FIELD);
        sds name = pathHashElemName((const char *)path, plen, f, sdslen(f));
        mmcAddElem(k, name, sdslen(name));
        sdsfree(name);
        sdsfree(f);
    }
    hashTypeResetIterator(&hi);
}

/* PHSET key path [FNX|FXX] FIELDS n field value ..., PHMSET key path FIELDS n field value ... [path ...]. */
static int mmcPlanPathSet(mmcPlan *p, int single) {
    client *c = p->c;
    mmcKey *k = mmcPlanKey(p, c->argv[1], OBJ_PATH_HASH, MMC_ELEM);
    int pos = 2;
    while (pos < c->argc) {
        int path = pos++;
        if (single && pos < c->argc && sdsEncodedObject(c->argv[pos]) &&
            (!strcasecmp(objectGetVal(c->argv[pos]), "FNX") || !strcasecmp(objectGetVal(c->argv[pos]), "FXX")))
            pos++;
        long long nf;
        if (pos + 1 >= c->argc || !sdsEncodedObject(c->argv[pos]) || strcasecmp(objectGetVal(c->argv[pos]), "FIELDS") ||
            getLongLongFromObject(c->argv[pos + 1], &nf) != C_OK || nf <= 0 || nf > (c->argc - pos - 2) / 2)
            return 0;
        pos += 2;
        for (long long i = 0; i < nf; i++, pos += 2)
            if (k) mmcAddPathField(k, c->argv[path], c->argv[pos]);
    }
    return 1;
}

/* PHDEL key path [field ...]: the fields, or all fields of the path. PHPATHDEL key path [WITHSUBPATHS]: all fields of
 * the path, or of all paths that start with it. */
static int mmcPlanPathDel(mmcPlan *p, int subpaths_cmd) {
    client *c = p->c;
    if (c->argc < 3) return 0;
    mmcKey *k = mmcPlanKey(p, c->argv[1], OBJ_PATH_HASH, MMC_ELEM);
    if (k == NULL) return 1;
    if (!subpaths_cmd && c->argc > 3) {
        for (int i = 3; i < c->argc; i++) mmcAddPathField(k, c->argv[2], c->argv[i]);
        return 1;
    }
    robj *o = mmcPlanObject(p, k);
    if (o == NULL || o->type != OBJ_PATH_HASH) return 1;
    robj *dec = getDecodedObject(c->argv[2]);
    sds path = objectGetVal(dec);
    int subpaths = subpaths_cmd && c->argc == 4 && sdsEncodedObject(c->argv[3]) && !strcasecmp(objectGetVal(c->argv[3]), "WITHSUBPATHS");
    if (!subpaths) {
        robj *payload = pathHashTypeGetPayload(o, path, sdslen(path));
        if (payload) mmcAddPathFields(k, (unsigned char *)path, sdslen(path), payload);
    } else {
        raxIterator ri;
        raxStart(&ri, ((pathHashObject *)objectGetVal(o))->index);
        raxSeek(&ri, ">=", (unsigned char *)path, sdslen(path));
        while (raxNext(&ri) && ri.key_len >= sdslen(path) && !memcmp(ri.key, path, sdslen(path)))
            mmcAddPathFields(k, ri.key, ri.key_len, ri.data);
        raxStop(&ri);
    }
    decrRefCount(dec);
    return 1;
}

/* Full mode: the written keys of the command, with their content before the command. */
static void mmcPlanFull(mmcPlan *p) {
    client *c = p->c;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommandWithSpecs(c->cmd, c->argv, c->argc, GET_KEYSPEC_DEFAULT, &result);
    for (int i = 0; i < numkeys; i++) {
        int pos = result.keys[i].pos;
        if (pos < 0 || pos >= c->argc || (result.keys[i].flags & CMD_KEY_RO)) continue;
        mmcPlanKey(p, c->argv[pos], -1, MMC_FULL);
    }
    getKeysFreeResult(&result);
}

/* Plan the frame of a command. Return 0 for a command whose elements the node cannot find: full mode. */
static int mmcPlanCommand(mmcPlan *p) {
    client *c = p->c;
    struct serverCommand *cmd = c->cmd;
    void (*proc)(client *) = cmd->proc;
    int argc = c->argc;
    if (proc == hsetCommand) {
        if (argc < 4 || argc % 2) return 0;
        mmcPlanArgs(p, OBJ_HASH, 2, 2);
    } else if (proc == hsetnxCommand || proc == hincrbyCommand || proc == hincrbyfloatCommand) {
        if (argc != 4) return 0;
        mmcPlanArgs(p, OBJ_HASH, 2, argc);
    } else if (proc == hdelCommand) {
        if (argc < 3) return 0;
        mmcPlanArgs(p, OBJ_HASH, 2, 1);
    } else if (proc == hsetexCommand) {
        return mmcPlanFields(p, 2);
    } else if (proc == hgetdelCommand || proc == hgetexCommand || proc == hexpireCommand || proc == hpexpireCommand ||
               proc == hexpireatCommand || proc == hpexpireatCommand || proc == hpersistCommand) {
        return mmcPlanFields(p, 1);
    } else if (proc == saddCommand || proc == sremCommand) {
        if (argc < 3) return 0;
        mmcPlanArgs(p, OBJ_SET, 2, 1);
    } else if (proc == smoveCommand) {
        if (argc != 4) return 0;
        mmcKey *src = mmcPlanKey(p, c->argv[1], OBJ_SET, MMC_ELEM);
        if (src) mmcAddElemObj(src, c->argv[3]);
        mmcKey *dst = mmcPlanKey(p, c->argv[2], OBJ_SET, MMC_ELEM);
        if (dst && dst != src) mmcAddElemObj(dst, c->argv[3]);
    } else if (proc == spopCommand) {
        return mmcPlanSpop(p);
    } else if (proc == zaddCommand) {
        return mmcPlanZadd(p, 2);
    } else if (proc == geoaddCommand) {
        return mmcPlanZadd(p, 3);
    } else if (proc == zincrbyCommand) {
        if (argc != 4) return 0;
        mmcPlanArgs(p, OBJ_ZSET, 3, argc);
    } else if (proc == zremCommand) {
        if (argc < 3) return 0;
        mmcPlanArgs(p, OBJ_ZSET, 2, 1);
    } else if (proc == zremrangebyrankCommand) {
        mmcPlanZremrange(p, 0);
    } else if (proc == zremrangebyscoreCommand) {
        mmcPlanZremrange(p, 1);
    } else if (proc == zremrangebylexCommand) {
        mmcPlanZremrange(p, 2);
    } else if (proc == zpopminCommand || proc == zpopmaxCommand) {
        long long count = 1;
        if (argc > 3 || (argc == 3 && getLongLongFromObject(c->argv[2], &count) != C_OK)) return 0;
        mmcPlanZpop(p, c->argv[1], proc == zpopmaxCommand, count);
    } else if (proc == bzpopminCommand || proc == bzpopmaxCommand) {
        for (int i = 1; i < argc - 1; i++) mmcPlanZpop(p, c->argv[i], proc == bzpopmaxCommand, 1);
    } else if (proc == zmpopCommand) {
        return mmcPlanZmpop(p, 1);
    } else if (proc == bzmpopCommand) {
        return mmcPlanZmpop(p, 2);
    } else if (proc == xaddCommand) {
        return mmcPlanStreamTrim(p, 1);
    } else if (proc == xtrimCommand) {
        return mmcPlanStreamTrim(p, 0);
    } else if (proc == xdelCommand) {
        return mmcPlanStreamIds(p, 2, 0);
    } else if (proc == xdelexCommand || proc == xackdelCommand) {
        return mmcPlanStreamIds(p, 0, 1);
    } else if (proc == mvccxaddCommand) {
        return mmcPlanMvccxadd(p);
    } else if (proc == xsetidCommand) {
        mmcPlanKey(p, c->argv[1], OBJ_STREAM, MMC_ELEM);
    } else if (proc == phsetCommand || proc == phmsetCommand) {
        return mmcPlanPathSet(p, proc == phsetCommand);
    } else if (proc == phdelCommand || proc == phpathdelCommand) {
        return mmcPlanPathDel(p, proc == phpathdelCommand);
    } else {
        return 0;
    }
    return 1;
}

/* Add a string key to a frame that changes its bytes in place. A key that an outer frame of bytes has gets a walk
 * there: the outer range can miss the bytes of this write. */
static mmcKey *mmcPlanStringKey(mmcPlan *p, robj *keyobj, size_t lo, size_t hi) {
    mmcKey *k = mmcPlanKey(p, keyobj, OBJ_STRING, MMC_RANGE);
    if (k == NULL) {
        robj *dec = getDecodedObject(keyobj);
        mmcKey *outer = mmcClaimed(p->db->id, objectGetVal(dec), sdslen(objectGetVal(dec)));
        if (outer && outer->mode == MMC_RANGE) outer->reset = 1;
        decrRefCount(dec);
        return NULL;
    }
    k->lo = lo;
    k->hi = hi;
    return k;
}

static robj *mmcPeek(mmcPlan *p, int pos) {
    if (pos >= p->c->argc) return NULL;
    robj *dec = getDecodedObject(p->c->argv[pos]);
    robj *o = dbFind(p->db, objectGetVal(dec));
    decrRefCount(dec);
    return o;
}

static int mmcIsHllObject(robj *o) {
    if (o == NULL || o->type != OBJ_STRING) return 0;
    char buf[LONG_STR_SIZE];
    size_t len;
    const char *s = mmcStrView(o, buf, &len);
    return mmcStrIsHll(s, len);
}

static int mmcBitfieldArgsAreStrings(client *c) {
    for (int i = 2; i < c->argc; i++)
        if (!sdsEncodedObject(c->argv[i])) return 0;
    return 1;
}

/* Plan the frame of a write that can change a string in place: the bytes that it can change. Return 0 if the command
 * is not such a write. A command that does not write in place (it fails, or it adds or replaces the value with the
 * hooks in db.c) gets no key. */
static int mmcPlanString(mmcPlan *p) {
    client *c = p->c;
    void (*proc)(client *) = c->cmd->proc;
    int argc = c->argc;
    robj *o;
    if (proc == appendCommand) {
        o = mmcPeek(p, 1);
        if (argc != 3 || (o && o->type != OBJ_STRING)) return 1;
        mmcKey *k = mmcPlanStringKey(p, c->argv[1], 0, 0);
        if (k == NULL) return 1;
        robj *cur = dbFind(p->db, k->name);
        k->lo = cur ? stringObjectLen(cur) : 0;
        k->hi = k->lo + stringObjectLen(c->argv[2]);
    } else if (proc == setrangeCommand) {
        long long off;
        o = mmcPeek(p, 1);
        if (argc != 4 || (o && o->type != OBJ_STRING) || getLongLongFromObject(c->argv[2], &off) != C_OK || off < 0 || (unsigned long long)off >= SIZE_MAX / 2) return 1;
        mmcPlanStringKey(p, c->argv[1], (size_t)off, (size_t)off + stringObjectLen(c->argv[3]));
    } else if (proc == incrCommand || proc == decrCommand || proc == incrbyCommand || proc == decrbyCommand || proc == increxCommand) {
        o = mmcPeek(p, 1);
        if (o == NULL || o->type != OBJ_STRING) return 1;
        mmcPlanStringKey(p, c->argv[1], 0, SIZE_MAX);
    } else if (proc == setbitCommand) {
        unsigned long long bit;
        o = mmcPeek(p, 1);
        if (argc != 4 || (o && o->type != OBJ_STRING) || !sdsEncodedObject(c->argv[2]) ||
            !string2ull(objectGetVal(c->argv[2]), sdslen(objectGetVal(c->argv[2])), &bit) || bit / 8 >= SIZE_MAX / 2)
            return 1;
        mmcPlanStringKey(p, c->argv[1], (size_t)(bit >> 3), (size_t)(bit >> 3) + 1);
    } else if (proc == bitfieldCommand) {
        o = mmcPeek(p, 1);
        if (argc < 2 || (o && o->type != OBJ_STRING)) return 1;
        uint64_t lo = 0, hi = SIZE_MAX;
        int r = mmcBitfieldArgsAreStrings(c) ? mmOpsBitfieldSpan(c->argv, argc, &lo, &hi) : 0;
        if (r == 2) return 1;
        mmcPlanStringKey(p, c->argv[1], (size_t)lo, hi > SIZE_MAX ? SIZE_MAX : (size_t)hi);
    } else if (proc == pfaddCommand || proc == pfmergeCommand) {
        o = mmcPeek(p, 1);
        if (argc < 2 || (o && o->type != OBJ_STRING)) return 1;
        mmcPlanStringKey(p, c->argv[1], 0, SIZE_MAX);
    } else if (proc == pfdebugCommand) {
        if (!mmcIsHllObject(mmcPeek(p, 2))) return 1;
        mmcPlanStringKey(p, c->argv[2], 0, SIZE_MAX);
    } else {
        return 0;
    }
    return 1;
}

/* Commands of the collection groups that do not change elements in place: they write a full key (dbAdd(), setKey()
 * and the db.c hooks give the change), or only change consumer groups. XSETID has a frame: it changes the last ID. */
static int mmcCommandHasNoFrame(struct serverCommand *cmd) {
    void (*proc)(client *) = cmd->proc;
    return proc == sinterstoreCommand || proc == sunionstoreCommand || proc == sdiffstoreCommand ||
           proc == zunionstoreCommand || proc == zinterstoreCommand || proc == zdiffstoreCommand ||
           proc == zrangestoreCommand || proc == georadiusCommand || proc == georadiusbymemberCommand ||
           proc == geosearchstoreCommand || proc == xackCommand || proc == xclaimCommand ||
           proc == xautoclaimCommand || proc == xreadCommand || cmd->parent != NULL;
}

static int mmcCommandGroupHasElements(struct serverCommand *cmd) {
    switch (cmd->group) {
    case COMMAND_GROUP_HASH:
    case COMMAND_GROUP_SET:
    case COMMAND_GROUP_SORTED_SET:
    case COMMAND_GROUP_GEO:
    case COMMAND_GROUP_STREAM:
    case COMMAND_GROUP_PATH_HASH: return 1;
    default: return 0;
    }
}

/* The state of a string before a write in place: its polynomial and length, and a copy of the whole chunks of the
 * bytes that the write can change. */
static void mmcRangeBefore(mmcKey *k, robj *o) {
    k->str_before = o != NULL;
    if (o == NULL) return;
    char buf[LONG_STR_SIZE];
    size_t len;
    const char *s = mmcStrView(o, buf, &len);
    dictEntry *de = mmcLargeFind(&mmc.dbs[k->dbid], k->name);
    k->before = de ? dictGetUnsignedIntegerVal(de) : mmcStrPolyBytes(s, len);
    k->oldlen = len;
    k->hll_before = mmcStrIsHll(s, len);
    size_t lo = k->lo / 7 * 7;
    size_t hi = k->hi >= len ? len : (k->hi + 6) / 7 * 7;
    if (hi > len) hi = len;
    k->base = lo;
    if (lo < hi) k->saved = sdsnewlen(s + lo, hi - lo);
}

static void mmcComputeBefore(mmcPlan *p) {
    for (int i = 0; i < p->fr.nkeys; i++) {
        mmcKey *k = &p->fr.keys[i];
        robj *o = dbFind(p->db, k->name);
        k->ttl_before = o && objectGetExpire(o) != -1;
        if (k->mode == MMC_RANGE) {
            mmcRangeBefore(k, o);
        } else if (k->mode == MMC_FULL) {
            k->before = mmcContent(&mmc.dbs[k->dbid], k->name, o);
        } else if (k->mode == MMC_ELEM) {
            mmcUniqueElems(k);
            k->before = mmcElemsHash(k, o);
        }
    }
}

/* Start the frame of the plan. The terms of the databases must exist: the first write after a start can be a write of
 * elements to a key that does not exist (the frame end then needs the terms of its database). */
static void mmcPushFrame(mmcPlan *p) {
    mmcEnsureDbs();
    mmcComputeBefore(p);
    if (mmc.nframes == mmc.capframes) {
        mmc.capframes = mmc.capframes ? mmc.capframes * 2 : 4;
        mmc.frames = zrealloc(mmc.frames, sizeof(mmcFrame) * mmc.capframes);
    }
    mmc.frames[mmc.nframes++] = p->fr;
}

/* Start the frame of a write of a multi-master node that can change elements of a hash, set, sorted set or stream, or
 * the bytes of a string in place. Return 1 if the node made a frame (mmContentAfterCall() ends it). */
int mmContentBeforeCall(client *c) {
    struct serverCommand *cmd = c->cmd;
    if (cmd == NULL || !(cmd->flags & CMD_WRITE) || !mmc.valid) return 0;
    int module = (cmd->flags & CMD_MODULE) != 0;
    mmcPlan p = {c, c->db, {0, NULL}};
    if (!module && mmcPlanString(&p)) {
        if (p.fr.nkeys == 0) {
            zfree(p.fr.keys);
            return 0;
        }
        mmcPushFrame(&p);
        return 1;
    }
    if (!module && (!mmcCommandGroupHasElements(cmd) || mmcCommandHasNoFrame(cmd))) return 0;
    if (module || !mmcPlanCommand(&p)) {
        for (int i = 0; i < p.fr.nkeys; i++) {
            if (p.fr.keys[i].mode == MMC_SPOP) mmc.spop_keys--;
            mmcKeyFree(&p.fr.keys[i]);
        }
        zfree(p.fr.keys);
        p.fr.keys = NULL;
        p.fr.nkeys = 0;
        mmcPlanFull(&p);
        if (p.fr.nkeys) mmc.full_writes++;
    }
    if (p.fr.nkeys == 0) {
        zfree(p.fr.keys);
        return 0;
    }
    mmcPushFrame(&p);
    return 1;
}

/* Start a frame for a write out of call() that changes the bytes lo to hi-1 of the string key in place (the writes and
 * undo records of multi-master ops). Return 1 if the node made a frame (mmContentRangeEnd() ends it). */
int mmContentRangeBegin(serverDb *db, robj *key, size_t lo, size_t hi) {
    mmcDb *d = server.mm_content_tracking ? mmcStateOf(db) : NULL;
    if (d == NULL || !d->main) return 0;
    robj *o = dbFind(db, objectGetVal(key));
    if (o && o->type != OBJ_STRING) return 0;
    mmcPlan p = {NULL, db, {0, NULL}};
    if (mmcPlanStringKey(&p, key, lo, hi) == NULL) {
        zfree(p.fr.keys);
        return 0;
    }
    mmcPushFrame(&p);
    return 1;
}

/* SPOP propagates the members that it removes as SREM (alsoPropagate()), or a single pop as an SREM in argv. */
void mmContentPropagated(int dbid, robj **argv, int argc) {
    if (mmc.spop_keys == 0 || argc < 3 || !sdsEncodedObject(argv[0]) || strcasecmp(objectGetVal(argv[0]), "SREM")) return;
    robj *dec = getDecodedObject(argv[1]);
    sds name = objectGetVal(dec);
    mmcKey *k = mmcClaimed(dbid, name, sdslen(name));
    decrRefCount(dec);
    if (k == NULL || k->mode != MMC_SPOP) return;
    uint8_t seed[16];
    mmcSeed(seed, k->dbid, k->name, sdslen(k->name), OBJ_SET);
    for (int j = 2; j < argc; j++) {
        robj *m = getDecodedObject(argv[j]);
        k->popped ^= mmcSetMember(seed, objectGetVal(m), sdslen(objectGetVal(m)));
        decrRefCount(m);
    }
}

/* The polynomial of a string after a write of a frame: the old polynomial and the change of the bytes of the range.
 * A walk if the value object changed in the frame or the write changed the HyperLogLog header. */
static uint64_t mmcRangeAfter(mmcKey *k, robj *o) {
    char buf[LONG_STR_SIZE];
    size_t len;
    const char *s = mmcStrView(o, buf, &len);
    int hll = mmcStrIsHll(s, len);
    if (k->reset || hll != k->hll_before) return mmcStrPolyBytes(s, len);
    size_t n = k->saved ? sdslen(k->saved) : 0;
    return mmcModReduce(k->before + mmcStrPolyDelta(k->saved, k->base, n, k->oldlen, k->hll_before, s, len, hll, k->lo, k->hi));
}

/* End the change of one key of a frame: the table entry and the digest. A write of elements does not change the TTL of
 * the key, so a key with a TTL before or after it has term 0 in the MM digest. The epoch digest gets the change also
 * for a key with a TTL. */
static void mmcFinishKey(client *c, serverDb *sdb, mmcKey *k) {
    robj *o = dbFind(sdb, k->name);
    int ttl_after = o && objectGetExpire(o) != -1;
    int coll = mmcIsCollection(o);
    size_t len = sdslen(k->name);
    mmcDb *db = &mmc.dbs[k->dbid];
    if (k->mode == MMC_FULL || k->mode == MMC_RANGE) {
        uint64_t lv, after, cb = k->before;
        if (k->mode == MMC_RANGE && o && o->type == OBJ_STRING) {
            lv = mmcRangeAfter(k, o);
            after = mmcStrTerm(k->dbid, k->name, len, lv, stringObjectLen(o));
        } else {
            after = mmcWalk(k->dbid, k->name, len, o, &lv);
        }
        if (k->mode == MMC_RANGE) cb = k->str_before ? mmcStrTerm(k->dbid, k->name, len, k->before, k->oldlen) : 0;
        mmcLargeUpdate(db, k->name, o, lv);
        mmcToggle(db, k->name, len, (k->ttl_before ? 0 : cb) ^ (ttl_after ? 0 : after));
        mmcEpoch(db, k->name, len, cb ^ after, 0);
        return;
    }
    uint64_t d;
    if (k->mode == MMC_SPOP) {
        if (c->argc == 3 && sdsEncodedObject(c->argv[0]) && !strcasecmp(objectGetVal(c->argv[0]), "SREM"))
            mmContentPropagated(k->dbid, c->argv, c->argc);
        d = k->popped;
    } else {
        if (k->xadd && o && o->type == OBJ_STREAM) {
            stream *s = objectGetVal(o);
            if (s->entries_added != k->added) mmcAddStreamId(k, &s->last_id);
        }
        d = mmcElemsHash(k, o) ^ k->before;
    }
    dictEntry *de = mmcLargeFind(db, k->name);
    if (!coll) {
        mmcLargeDel(db, k->name);
    } else if (de && !k->reset) {
        dictSetUnsignedIntegerVal(de, dictGetUnsignedIntegerVal(de) ^ d);
    } else if (mmcSize(o) > MMC_LARGE) {
        mmcLargeSet(db, k->name, mmcContentWalk(k->dbid, k->name, len, o));
    } else if (de) {
        mmcLargeDel(db, k->name);
    }
    if (!k->ttl_before && !ttl_after) mmcToggle(db, k->name, len, d);
    mmcEpoch(db, k->name, len, d, 0);
}

static void mmcEndFrame(client *c, serverDb *db) {
    mmcFrame fr = mmc.frames[mmc.nframes - 1];
    for (int i = 0; i < fr.nkeys; i++) {
        mmcKey *k = &fr.keys[i];
        if (mmc.valid) mmcFinishKey(c, db, k);
        if (k->mode == MMC_SPOP) mmc.spop_keys--;
    }
    mmc.nframes--;
    for (int i = 0; i < fr.nkeys; i++) mmcKeyFree(&fr.keys[i]);
    zfree(fr.keys);
}

void mmContentAfterCall(client *c) {
    mmcEndFrame(c, c->db);
}

void mmContentRangeEnd(serverDb *db) {
    mmcEndFrame(NULL, db);
}

/* A module writes a string in place (VM_StringDMA(), VM_StringTruncate()). Out of a frame of the key, all terms are
 * computed again: the node does not know the bytes that the module changes. */
void mmContentDirectWrite(serverDb *db, robj *key) {
    mmcDb *d = server.mm_content_tracking ? mmcStateOf(db) : NULL;
    if (d == NULL) return;
    sds name = objectGetVal(key);
    if (d->main && mmcClaimed(db->id, name, sdslen(name))) return;
    mmcInvalidate();
}

/* ---------------------------------------------------------------------------------------------------------------- */

/* DEBUG MM-DIGEST-CHECK: compute all terms again and compare them with the kept terms. Return 1 if they are equal,
 * else 0 and a description of the first difference in err. The node keeps the computed terms. */
int mmContentCheck(char **err) {
    *err = NULL;
    if (!server.mm_content_tracking) {
        *err = zstrdup("content tracking is off");
        return 0;
    }
    if (!mmc.valid) {
        mmcEnsure();
        return 1;
    }
    int ndbs = mmc.ndbs;
    uint64_t total = mmc.total;
    uint64_t *db_digest = zmalloc(sizeof(uint64_t) * (ndbs ? ndbs : 1));
    dict **large = zmalloc(sizeof(dict *) * (ndbs ? ndbs : 1));
    uint64_t *slots = NULL;
    for (int j = 0; j < ndbs; j++) {
        db_digest[j] = mmc.dbs[j].digest;
        large[j] = mmc.dbs[j].large;
        mmc.dbs[j].large = NULL;
    }
    if (mmc.slot_total) {
        slots = zmalloc(sizeof(uint64_t) * CLUSTER_SLOTS);
        memcpy(slots, mmc.slot_total, sizeof(uint64_t) * CLUSTER_SLOTS);
    }
    mmcRecompute();
    sds e = NULL;
    if (total != mmc.total) e = sdscatprintf(sdsempty(), "digest %016llx, computed %016llx", (unsigned long long)total, (unsigned long long)mmc.total);
    for (int j = 0; e == NULL && j < ndbs; j++) {
        if (db_digest[j] != mmc.dbs[j].digest) {
            e = sdscatprintf(sdsempty(), "db %d digest %016llx, computed %016llx", j, (unsigned long long)db_digest[j], (unsigned long long)mmc.dbs[j].digest);
            break;
        }
        if (mmc.dbs[j].large) {
            dictIterator *di = dictGetIterator(mmc.dbs[j].large);
            dictEntry *de;
            while (e == NULL && (de = dictNext(di)) != NULL) {
                dictEntry *old = large[j] ? dictFind(large[j], dictGetKey(de)) : NULL;
                if (old == NULL || dictGetUnsignedIntegerVal(old) != dictGetUnsignedIntegerVal(de))
                    e = sdscatprintf(sdsempty(), "db %d key '%s': large key content %s", j, (char *)dictGetKey(de), old ? "differs" : "missing");
            }
            dictReleaseIterator(di);
        }
        if (large[j]) {
            dictIterator *di = dictGetIterator(large[j]);
            dictEntry *de;
            while (e == NULL && (de = dictNext(di)) != NULL) {
                sds name = dictGetKey(de);
                robj *o = server.db[j] ? dbFind(server.db[j], name) : NULL;
                uint64_t lv = 0;
                mmcWalk(j, name, sdslen(name), o, &lv);
                if (!mmcHasTerm(o) || dictGetUnsignedIntegerVal(de) != lv)
                    e = sdscatprintf(sdsempty(), "db %d key '%s': stale large key entry", j, name);
            }
            dictReleaseIterator(di);
        }
    }
    for (int s = 0; e == NULL && slots && s < CLUSTER_SLOTS; s++) {
        uint64_t now = mmc.slot_total ? mmc.slot_total[s] : 0;
        if (slots[s] != now) e = sdscatprintf(sdsempty(), "slot %d digest %016llx, computed %016llx", s, (unsigned long long)slots[s], (unsigned long long)now);
    }
    for (int j = 0; j < ndbs; j++)
        if (large[j]) dictRelease(large[j]);
    zfree(large);
    zfree(db_digest);
    zfree(slots);
    if (e == NULL) return 1;
    *err = zstrdup(e);
    sdsfree(e);
    return 0;
}
