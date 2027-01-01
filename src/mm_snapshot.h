/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef MM_SNAPSHOT_H
#define MM_SNAPSHOT_H

#include <stdint.h>
#include "sds.h"
#include "rio.h"
#include "dict.h"
#include "bgiteration.h"

/* The tables of the multi-master state of the keys, in the order of their fields in an RDB. */
enum {
    MM_SNAP_OPS,
    MM_SNAP_CLOCKS,
    MM_SNAP_LISTS,
    MM_SNAP_MARKS,
    MM_SNAP_PARTIAL,
    MM_SNAP_ELEMS,
    MM_SNAP_TABLES
};

/* A state of a key with more elements than this is encoded in steps. */
#define MM_SNAP_BIG_STATE 1024

/* An encoder of one state that can stop and go on. step() returns 1 when out is complete; out is NULL if the state has
 * nothing to save. deadline: getMonotonicUs(), 0 for no limit. The state must not change between the steps. */
typedef struct mmSnapEncoder {
    int (*step)(struct mmSnapEncoder *enc, uint64_t deadline);
    void (*release)(struct mmSnapEncoder *enc);
    sds out;
} mmSnapEncoder;

typedef struct mmSnapWriter mmSnapWriter;

extern int mm_snap_active;
extern int mm_snap_encoding;

void mmSnapTake(int table, const char *mk, size_t len);
void mmSnapTakeInMerge(const_sds mk);
int mmSnapHoldsKey(const char *mk, size_t len);
int mmSnapClientWaits(int dbid, struct serverObject *key);
void mmSnapCancel(const char *reason);
void mmSnapSaveAgain(void);
int mmSnapSplit(rio *rdb, int table);

/* The user of a save: BGSAVE and the like, the base of an AOF rewrite, or a full sync. */
typedef enum {
    MM_SNAP_SAVE,
    MM_SNAP_AOF,
    MM_SNAP_SYNC
} mmSnapOwner;

int mmSnapNeeded(void);
void mmSnapHeaderBegin(void);
mmSnapWriter *mmSnapHeaderEnd(sds header, const char *path, int complete, int kc_compat);
void mmSnapStart(bgIterator *it, mmSnapOwner owner);
void mmSnapEnd(void);
int mmSnapFailed(void);
int mmSnapDecides(void);
int mmSnapFilterSaveAux(rio *rdb);

int mmSnapWriterStart(mmSnapWriter *w, rio *rdb);
int mmSnapWriterItem(mmSnapWriter *w, rio *rdb, int *cur_db, void *item);
rio *mmSnapWriterKeyRio(mmSnapWriter *w, rio *rdb, int **cur_db);
void mmSnapWriterFree(mmSnapWriter *w);

void mmSnapDebugCommand(struct client *c);

/* The tables and the encoders of the modules that own them. */
dict *replicationMMPartialTable(void);
dict *mvccElemsTable(void);
sds replicationMMLookupKeySwap(sds buf);
uint64_t replicationMMKeyClockSnapTerm(dictEntry *de);
void replicationMMKeyClockSnapAppend(sds *buf, dictEntry *de);
size_t replicationMMElemsSnapWeight(const dictEntry *de);
mmSnapEncoder *replicationMMElemsSnapEncoder(const dictEntry *de);
dict *mmListSnapTable(void);
uint64_t mmListSnapTerm(void *state);
size_t mmListSnapWeight(void *state);
mmSnapEncoder *mmListSnapEncoder(void *state);
dict *mmOpsSnapTable(int table);
size_t mmOpsSnapWeight(void *log);
uint64_t mmOpsSnapClock(void *log, size_t i, const char **tb);
mmSnapEncoder *mmOpsSnapEncoder(void *log);

/* The filter of an RDB for a full sync with merge that leaves out the keys whose writes the replica has. */
struct mmRdbFilter;
struct mmRdbFilter *replicationMMRdbFilterTake(void);
void replicationMMRdbFilterFree(struct mmRdbFilter *f);
int replicationMMRdbFilterDecideKey(const struct mmRdbFilter *f, sds mvcc_key, int steps);
mmSnapEncoder *replicationMMRdbFilterDecider(const struct mmRdbFilter *f, const dictEntry *elems, void *log);
void replicationMMRdbFilterCount(struct mmRdbFilter *f, int keep);
int replicationMMRdbFilterSaveAuxOf(const struct mmRdbFilter *f, rio *rdb);

/* A merge notes the keys whose state changes, for the plain replicas (replication.c). */
extern int mm_merged_notes;
void replicationMMMergedNote(const char *mvcc_key, size_t len);

/* Call this before each change, insert or delete of the state of the composed key mk in a table, also if the change is in
 * place through a pointer. It saves the state of the start of the save. The logs of partial writes have their own rule for
 * the notes of a merge (mmoSnapLogBefore() in mm_ops.c). */
static inline void mmSnapBefore(int table, const_sds mk) {
    if (mm_merged_notes && table != MM_SNAP_OPS) replicationMMMergedNote(mk, sdslen(mk));
    if (mm_snap_active) mmSnapTake(table, mk, sdslen(mk));
}

/* mmSnapBefore() for a function that returns a pointer that the caller can change. The encoders of the save also call such
 * functions, only to read. */
static inline void mmSnapBeforeAccess(int table, const_sds mk) {
    if (mm_snap_active && !mm_snap_encoding) mmSnapTake(table, mk, sdslen(mk));
}

/* Return 1 if the GC and the folds must leave the key mk for a later cycle: it has a large state that is not saved. */
static inline int mmSnapHolds(const_sds mk) {
    return mm_snap_active && mmSnapHoldsKey(mk, sdslen(mk));
}

#endif
