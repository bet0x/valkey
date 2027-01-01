/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef MM_OPS_H
#define MM_OPS_H

#include <stdint.h>
#include <stddef.h>

struct client;
struct serverDb;
struct serverCommand;
struct serverObject;
struct rdbSaveInfo;
struct scriptingEngine;

/* A field TTL register of a hash field (replicationMMFieldTtlRegs()): the field and the clock of the field TTL write. */
typedef struct mmFieldTtlReg {
    char *name;
    uint64_t ts;
    char *tb;
} mmFieldTtlReg;

/* A TTL write of a key (replicationMMTtlWritesAfter()): its clock, its TTL (-1: none), and the key TTL just before it in
 * clock order (has_before 0: not known). */
typedef struct mmTtlWrite {
    uint64_t ts;
    char *tb;
    long long expire;
    long long before;
    int has_before;
} mmTtlWrite;

/* A local partial write of a multi-master node, from mmOpsBeforeCall() to mmOpsCallRelease(). more: the entries of the
 * other members of a ZADD with GT or LT. */
typedef struct mmOpsCall {
    int active;
    int dbid;
    long long dirty;
    void *entry;
    void **more;
    int more_count;
    struct serverObject *key;
} mmOpsCall;

int mmOpsApplying(void);
int mmOpsBeforeCall(struct client *c, mmOpsCall *mc);
int mmOpsHasNewer(int dbid, struct serverObject *key, uint64_t ts, const char *tb);
uint64_t mmOpsNewestClock(int dbid, struct serverObject *key);
uint64_t mmOpsNewestWrite(int dbid, struct serverObject *key, sds elem, const char **tb);
void replicationMMTtlWriteNote(struct serverCommand *cmd, struct serverObject **argv, int argc, int dbid);
void mmOpsAfterCall(struct client *c, mmOpsCall *mc);
void mmOpsPropagate(mmOpsCall *mc, int target, int slot);
void mmOpsCallRelease(mmOpsCall *mc);

int mmOpsIsOp(struct serverCommand *cmd);
int mmOpsApplyFrame(int dbid, struct serverObject **argv, int argc);
int mmOpsFrameIsValid(struct serverObject **argv, int argc);
int mmOpsQueueWrite(struct serverCommand *cmd, struct serverObject **argv, int argc, int dbid, uint64_t ts, const char *tie_break);
void mmOpsBatchBegin(void);
void mmOpsBatchEnd(int carry);
int mmOpsBatchFull(void);
void mmOpsFlushPending(void);
int mmOpsFlushPendingUntil(uint64_t deadline_us, int min_keys);
int mmOpsPendingReady(void);
void mmOpsFrameBegin(void);
unsigned long long mmOpsAckNeedTake(void);
unsigned long long mmOpsRewinds(void);
void mmOpsAckNeedPending(void);
unsigned long long mmOpsPendingSeq(void);
int mmOpsAckReady(unsigned long long need);
void mmOpsFlushPendingClient(struct client *c);
int mmOpsClientWaits(struct client *c);
int mmOpsDraining(void);
int mmOpsDrainRelease(void);
int mmOpsLuaUsesAnyKey(const char *code, size_t len);
int mmOpsScriptKeyspace(struct scriptingEngine *engine, const char *code, size_t len);
void mmOpsKeyspaceModule(int delta);
int mmOpsModuleWaiting(void);
int mmOpsModuleWait(int thread);
void mmOpsModuleWaitDone(int thread);
void mmOpsModuleTimersWait(int skipped);
void mmOpsModuleWaitAsk(void);
void mmOpsFlushPendingFor(struct serverCommand *cmd, struct serverObject **argv, int argc, int dbid);
void mmOpsFlushPendingKey(int dbid, struct serverObject *key);
void mmOpsFlushPendingAll(void);
int mmOpsCmdUsesAnyKey(struct client *c);
int mmOpsModuleSpecsComplete(struct serverCommand *cmd);
void mmOpsModuleCommandsChanged(void);
unsigned long long mmOpsCommandGen(void);
int mmOpsNoAnyKeyBreach(void);
void *mmOpsSaveNewer(struct serverCommand *cmd, struct serverObject **argv, int argc, int dbid, uint64_t ts, const char *tie_break);
void *mmOpsSaveNewerDb(int dbid, uint64_t ts, const char *tie_break);
void mmOpsRestoreNewer(void *saved);
void mmOpsTypeReplaced(int dbid, struct serverObject *key);

void mmOpsKeyChanged(struct serverDb *db, struct serverObject *key, struct serverObject *old, struct serverObject *val, int lazy);
void mmOpsFlushed(int dbid, const unsigned char *slots, int lazy);
void mmOpsDropSlots(const unsigned char *slots, int lazy);
void mmOpsClear(int lazy);
void mmOpsKeptPeek(serverDb *db, robj *key);
void mmOpsKeptEvicted(serverDb *db, robj *key);
void mmOpsKeptBegin(void);
void mmOpsKeptResume(int own);
unsigned long mmOpsOffCount(void);
void mmOpsKeptChanged(struct serverDb *db, struct serverObject *key);
void mmOpsKeptFlushed(int dbid, int lazy);

int mmOpsHasState(const char *mvcc_key, size_t len);
int mmOpsHasOtherState(const char *mvcc_key, size_t len);
char *mmOpsEncodeState(const char *mvcc_key, size_t len);
int mmOpsLoadState(const char *mvcc_key, size_t len, const char *buf, size_t buflen);
int mmOpsPutEntries(const char *mvcc_key, size_t len, const char *buf, size_t buflen);
int mmOpsRewindReplay(const char *mvcc_key, size_t len, const char *buf, size_t buflen, long long newer, uint64_t check);
sds mmOpsKeyDigest(int dbid, struct serverObject *key);
size_t mmOpsKeyAllocBytes(int dbid, struct serverObject *key);
int mmOpsSetValue(const char *mvcc_key, size_t len, const char *val, size_t vlen);
int mmOpsSetTtl(const char *mvcc_key, size_t len, long long when);
int mmOpsBitfieldSpan(struct serverObject **in, int inc, uint64_t *lo, uint64_t *hi);
void mmOpsDropState(const char *mvcc_key, size_t len);
int mmOpsForEach(int (*fn)(const char *mvcc_key, size_t len, void *privdata), void *privdata);
unsigned long mmOpsKeyCount(void);
unsigned long mmOpsMergeKeyCount(void);

void mmOpsMergeBegin(void);
int mmOpsMergePeerKey(int dbid, const char *name, size_t len, struct serverObject **valp, long long *expire, const char *state, size_t state_len, uint64_t floor);
void mmOpsMergeLate(void);
void mmOpsMergeBothLack(void);
void mmOpsMergeUnknown(void);
int mmOpsMergeHasLog(sds mk);
unsigned long mmOpsMergeEnd(uint64_t floor);
void mmOpsMergeBaseFrom(sds mk, uint64_t floor);
int mmOpsMergeHasBase(sds mk);
int mmOpsMergeRuns(int dbid, const char *name, size_t len);
void mmOpsMergeHeldMark(sds mk, uint64_t ts);
void mmOpsDropHeldMark(sds mk, uint64_t ts);
int mmOpsMergeGoneAfter(sds mk, uint64_t ts);
uint64_t mmOpsMergeKeyFloor(const char *mk, size_t len);
void mmOpsHoldLog(sds mk, long long until);
int mmOpsMergeLocalBase(int dbid, const char *name, size_t len, int exists);
void mmOpsMergeNotePeerKey(int dbid, const char *name, size_t len);
uint64_t mmOpsGcFloor(void);
int mmOpsFoldBelowFloor(int dbid, robj *key, uint64_t ts);
void mmOpsFoldPayload(robj *payload);
int mmOpsExpireHeld(struct serverDb *db, struct serverObject *key);
void mmOpsLazyFreeStep(void);
uint64_t mmOpsKeyFloor(const char *mvcc_key, size_t len, uint64_t floor);
void mmOpsSetGcFloor(uint64_t floor);
uint64_t mmOpsMergeLocalFloor(void);
int mmOpsMergeHasEntry(sds mk, uint64_t floor, uint64_t ts);
int mmOpsMergeHasKey(int dbid, const char *name, size_t len);
int mmOpsLogAll(sds mk, const char *state, size_t len, int (*fn)(sds mk, uint64_t ts, const char *tb));
int mmOpsMergeAll(sds mk, int local, int (*fn)(sds mk, uint64_t ts, const char *tb));
void mmOpsMergePeerHad(sds mk);
int mmOpsMergeLocalElems(sds mk, dict *names);
uint64_t mmOpsMergeNewestWrite(sds mk, sds elem, int local, const char **tb);
int mmOpsMergeElemWritesNew(sds mk, sds elem, int local);
uint64_t mmOpsMergeOldestWrite(sds mk, sds elem, int local, const char **tb);
void mmOpsMergeForEachKey(void (*fn)(const char *mk, size_t len));
int mmOpsMergeJoinKey(int dbid, const char *name, size_t len);
void mmOpsMergeJoinAll(void (*fn)(const char *mk, size_t len));
void mmOpsRaiseGcMark(const char *mvcc_key, size_t len, uint64_t ts);
uint64_t mmOpsGcMark(const char *mvcc_key, size_t len);

/* An origin of a GC mark (NULL: not known), with the clock of its newest partial write that left the log of the key. */
typedef struct mmGcMarkOrigin {
    const char *origin;
    uint64_t ts;
} mmGcMarkOrigin;
#define MM_GC_MARK_ORIGINS_MAX 64
int mmOpsGcMarkOrigins(const char *mvcc_key, size_t len, mmGcMarkOrigin *o);
void mmOpsRaiseGcMarkOrigins(const char *mvcc_key, size_t len, const mmGcMarkOrigin *o, int n);
void mmOpsSetGcMarkOrigins(const char *mvcc_key, size_t len, const mmGcMarkOrigin *o, int n);
size_t mmOpsGcMarkBytes(void);
sds mmOpsGcMarkOriginsPack(sds out, const mmGcMarkOrigin *o, int n);
int mmOpsGcMarkOriginsUnpack(const char *p, size_t len, mmGcMarkOrigin *o, char (*ids)[CONFIG_RUN_ID_SIZE + 1]);
uint64_t mmOpsSnapMark(dictEntry *de, mmGcMarkOrigin *o, int *n);
unsigned long mmOpsGcMarkCount(void);
void mmOpsNoteInDoubt(robj *key, uint64_t ts);
int mmOpsGcMarksForEach(int (*fn)(const char *mvcc_key, size_t len, uint64_t ts, void *privdata), void *privdata);

int mmOpsGc(uint64_t cutoff, uint64_t forced, long long deadline);
int mmOpsHoldsElems(const char *mvcc_key, size_t len, uint64_t cutoff, uint64_t reset, size_t bytes);
void mmOpsHoldsElemsEnd(void);
size_t mmOpsHeldBytes(void);
void mmOpsDropUntil(const char *mvcc_key, size_t len, uint64_t ts);
void mmOpsFold(long long deadline);
void mmOpsGcAll(uint64_t cutoff);
void mmOpsGcRequest(uint64_t cutoff);
void mmOpsGcCron(long long deadline);
char *mmOpsInfo(char *info);
void mmOpsSetRewindDirect(int on);
void mmOpsSetDebugHold(int on);
int mmOpsCheck(char **err);

#endif
