/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef MM_EPOCH_H
#define MM_EPOCH_H

#include <stddef.h>
#include <stdint.h>

struct serverDb;
struct serverObject;
struct serverCommand;

#define MM_EPOCH_US 1000000ULL
#define MM_EPOCH_CLOCK_LOOKUP UINT64_MAX

void mmEpochToggleKey(int dbid, const char *name, size_t len, uint64_t h, int added);
void mmEpochToggleComposed(const char *mvcc_key, size_t len, uint64_t h);
void mmEpochKeyClockChange(const char *mvcc_key, size_t len, uint64_t old_h, uint64_t new_h, uint64_t old_window, uint64_t new_window);
void mmEpochKeyChanged(struct serverDb *db, struct serverObject *key, struct serverObject *old, struct serverObject *val, int expired);
void mmEpochExpireChanged(struct serverDb *db, struct serverObject *key, long long old_when, long long new_when);
void mmEpochSettle(void);
void mmEpochInvalidate(void);
void mmEpochEmptying(int dbnum);
void mmEpochFlushApply(int dbid, uint64_t ts, int delete_keys, const unsigned char *slots);
void mmEpochFlushSurvivor(int dbid, struct serverObject *key);
void mmEpochFlushEnd(void);

void mmEpochWriteTouched(struct serverCommand *cmd, struct serverObject **argv, int argc, int dbid, uint64_t ts);
void mmEpochWriteTouchedKeys(struct serverObject **argv, int argc, const keyReference *keys, int numkeys, const uint64_t *clocks, int dbid, uint64_t ts);
void mmEpochWriteApplied(int dbid, const char *name, size_t len, uint64_t ts);

void mmEpochRebuildBegin(void);
void mmEpochRebuildEntry(const char *mvcc_key, size_t len, uint64_t clock, uint64_t h);
void mmEpochRebuildList(const char *mvcc_key, size_t len, uint64_t h);
void mmEpochRebuildEnd(void);
void mmEpochPause(int on);
void mmEpochListsCleared(void);
void mmEpochContentToggle(int dbid, const char *name, size_t len, uint64_t h);
int mmEpochNeedsRebuild(void);

void mmEpochCron(void);
size_t mmEpochMemory(void);
int mmEpochLatest(long long *epoch, uint64_t *lsdb, uint64_t *digest);
int mmEpochResult(long long epoch, uint64_t *lsdb, uint64_t *digest);
int mmEpochSlotsResult(long long epoch, const unsigned char *link, uint64_t *sethash, uint64_t *digest);
long long mmEpochOldestResult(void);
void mmEpochResultsDrop(void);
long long mmEpochLastClosed(void);
int mmEpochCheck(char **err);
char *mmEpochInfo(char *info);

#endif
