/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef MM_SYNC_FILE_H
#define MM_SYNC_FILE_H

#include <stdio.h>
#include "sds.h"
#include "compression.h"

struct client;
typedef struct mmSyncFile mmSyncFile;

mmSyncFile *mmSyncFileOpen(const char **why);
void mmSyncFileAttach(mmSyncFile *f, int req, int rdbver, compressionAlgo compr, int stream_db);
FILE *mmSyncFileStream(mmSyncFile *f);
const char *mmSyncFilePath(mmSyncFile *f);
int mmSyncFileStopped(mmSyncFile *f, size_t bytes);
int mmSyncFilePublish(mmSyncFile *f, size_t bytes);
int mmSyncFileSaveEnd(mmSyncFile *f, size_t bytes, int ok, int cancelled);
void mmSyncFileReplicaGone(struct client *c);
void mmSyncFileCron(void);
void mmSyncFileDebugFree(long long bytes);
sds mmSyncFileCatInfo(sds info);

#endif
