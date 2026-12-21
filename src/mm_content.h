/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef MM_CONTENT_H
#define MM_CONTENT_H

#include <stddef.h>
#include <stdint.h>

struct client;
struct serverDb;
struct serverObject;

int mmContentBeforeCall(struct client *c);
void mmContentAfterCall(struct client *c);
void mmContentPropagated(int dbid, struct serverObject **argv, int argc);
int mmContentRangeBegin(struct serverDb *db, struct serverObject *key, size_t lo, size_t hi);
void mmContentRangeEnd(struct serverDb *db);
void mmContentDirectWrite(struct serverDb *db, struct serverObject *key);

void mmContentKeyChanged(struct serverDb *db, struct serverObject *key, struct serverObject *old, struct serverObject *val);
void mmContentExpireChanged(struct serverDb *db, struct serverObject *key, struct serverObject *val, long long old_when, long long new_when);
void mmContentEmptied(int dbnum);
void mmContentTempDbCreated(serverDb **tempDb);
void mmContentTempDbSwapped(serverDb **tempDb);
void mmContentTempDbDiscarded(serverDb **tempDb);
void mmContentStartup(int on);
void mmContentSetTracking(int on);
void mmContentCron(void);

uint64_t mmContentDigest(void);
uint64_t mmContentDbDigest(int dbid);
uint64_t mmContentSlotDigest(int slot);
void mmContentInvalidate(void);
uint64_t mmContentDbSlotDigest(int dbid, int slot);
int mmContentTermsValid(void);
int mmContentInFrame(void);
uint64_t mmContentKeyTerm(int dbid, char *name, struct serverObject *o);
int mmContentCheck(char **err);
unsigned long mmContentLargeKeys(void);
unsigned long long mmContentFullWrites(void);
unsigned long long mmContentRecomputes(void);

#endif
