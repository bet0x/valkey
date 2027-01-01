/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef MM_LIST_H
#define MM_LIST_H

#include <stdint.h>

struct client;
struct serverDb;
struct serverCommand;
struct serverObject;

/* A local list write of a multi-master node, from mmListBeforeCall() to mmListCallRelease(). */
typedef struct mmListCall {
    int active;
    int dbid;
    int kind;
    long long dirty;
    int nkeys;
    struct serverObject **keys;
    long *before_len;
    unsigned long long *gens;
    long *pos;
    long npos;
    long arg;
    uint64_t old_vh;
    uint64_t ts;
    int nops;
    struct serverObject ***ops;
    int *ops_argc;
    struct serverObject **ops_key;
} mmListCall;

int mmListBeforeCall(struct client *c, mmListCall *mc);
void mmListAfterCall(struct client *c, mmListCall *mc);
void mmListPropagate(mmListCall *mc, int target, int slot);
void mmListCallRelease(mmListCall *mc);

void mmListKeyChanged(struct serverDb *db, struct serverObject *key, struct serverObject *old, struct serverObject *val, int flags, int lazy);
void mmListMissingKeyDeleted(struct serverDb *db, struct serverObject *key);
void mmListExpireChanged(struct serverDb *db, struct serverObject *key);
void mmListAlsoPropagated(uint64_t ts);
/* Memory for the string of a tie-break "<origin>:<replay id>" that the key clock table keeps in its compact form
 * (mvccTieStr()). A tie-break that a function returns with such a buffer is valid as long as the buffer is. */
typedef struct mvccTieBuf {
    char s[64];
} mvccTieBuf;

void mmListResolvePending(uint64_t ts, const char *tie_break);
void *mmListPendingSave(void);
void mmListPendingRestore(void *saved);
void mmListUnitEnd(void);
void mmListLocalDeletes(void);
void mmListElemsRemovedHere(int dbid, struct serverObject *key);
void mmListResolveKey(const char *mvcc_key, size_t len);
void mmListLoadDone(void);
void mmListFlushed(int dbid, const unsigned char *slots, uint64_t ts);
void mmListDropSlots(const unsigned char *slots);
void mmListClear(int lazy);
void mmListKeptBegin(void);
void mmListKeptChanged(struct serverDb *db, struct serverObject *key, struct serverObject *val);
void mmListKeptFlushed(int dbid, int lazy);
void mmListKeptSwapped(int id1, int id2);
void mmListKeptCleared(int on);
void mmListKeptResume(void);
void mmListKeptCheck(long long deadline);
void mmListNativeWrite(int dbid, struct serverObject *key, int native);
int mmListIsNative(int dbid, struct serverObject *key);
int mmListNativePropagate(int dbid, struct serverObject **argv, int argc, int target, int slot);

int mmListIsOp(struct serverCommand *cmd);
unsigned long long mmListChangeCount(void);
int mmListKeyIsConcurrent(int dbid, struct serverObject *key, uint64_t ts, const char *tie_break);
int mmListApplyOldDelete(int dbid, struct serverObject *key, uint64_t ts, const char *tie_break);
void *mmListSaveNewer(int dbid, struct serverObject *key, uint64_t ts, const char *tie_break);
void mmListRestoreNewer(void *saved);

int mmListHasState(const char *mvcc_key, size_t len);
char *mmListEncodeState(const char *mvcc_key, size_t len);
int mmListLoadState(const char *mvcc_key, size_t keylen, const char *buf, size_t len, struct serverObject *list);
int mmListLoadItem(const char *mvcc_key, size_t keylen, const char *buf, size_t len);
int mmListAofAnnounce(const char *mvcc_key, size_t len);
int mmListApplyBase(const char *mvcc_key, size_t keylen, uint64_t ts, const char *origin);
/* The proof for the elements of a list that one side of a merge has and the other side deleted (mmAwayListHad() in
 * replication.c). had: return 1 if the side without the elements had the write with the clock ts of origin (in 1: this
 * node is that side, 0: the peer). With origin NULL: return 1 if it had each write up to ts. in, out: the test is possible
 * for the elements of the peer, and of this node. peer_sets_gone: mmListSetsGone() of the peer. found: elements of this
 * node that the peer deleted (the callee frees ids and clocks). refused: elements of the peer that this node deleted. */
typedef struct mmListAway {
    int in;
    int out;
    uint64_t peer_sets_gone;
    void *privdata;
    int (*had)(void *privdata, int in, uint64_t ts, const char *origin);
    void (*found)(void *privdata, char **ids, uint64_t *clocks, size_t n);
    void (*refused)(void *privdata, size_t n);
} mmListAway;
uint64_t mmListSetsGone(void);
void mmListSetsGoneRaise(uint64_t ts);
size_t mmListAwayElems(int dbid, struct serverObject *key, const mmListAway *away, char ***ids, uint64_t **clocks);
size_t mmListAwayRemove(int dbid, struct serverObject *key, char **ids, uint64_t *clocks, size_t n);
uint64_t mmListStateMark(const char *mk);
int mmListMerge(int dbid, struct serverObject *key, struct serverObject *peer_val, const char *peer_state, size_t peer_len, uint64_t peer_ts, const char *peer_tie_break, const char *peer_origin, const mmListAway *away);
void mmListDropState(const char *mvcc_key, size_t len);
unsigned long mmListStateCount(void);
int mmListForEach(int (*fn)(const char *mvcc_key, size_t len, void *privdata), void *privdata);
uint64_t mmListNewestWrite(int dbid, struct serverObject *key, const char **origin);
int mmListBase(const char *mvcc_key, size_t len, uint64_t *ts, const char **origin);

int mmListGc(uint64_t cutoff, long long deadline);
void mmListGcAll(uint64_t cutoff);
void mmListGcRequest(uint64_t cutoff, int primary_drops);
void mmListGcCron(long long deadline);
char *mmListInfo(char *info);
void mmListDigestRecompute(void);
uint64_t mmListKeyTerm(const char *mk);
uint64_t mmListValueHash(struct serverObject *o);
void mmListForEachTerm(void (*fn)(const char *mk, size_t len, uint64_t term));
int mmListCheck(char **err);
void mmListClockState(unsigned long long *count, unsigned long long *bytes);

uint64_t replicationMMNextLocalClock(void);
uint64_t replicationMMKeyResetClock(int dbid, struct serverObject *key, const char **tie_break, mvccTieBuf *buf);
void replicationMMExecLocal(int dbid, struct serverObject **argv, int argc);
void replicationMMAofListState(const char *mvcc_key, size_t len);
void replicationMMListGcDropped(list *keys);
void replicationMMListLocalRemoved(const char *mvcc_key, size_t len);
void replicationMMListBaseResolved(const char *mvcc_key, size_t len, uint64_t ts, const char *origin);

#endif
