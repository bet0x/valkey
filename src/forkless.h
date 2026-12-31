#ifndef __FORKLESS_H__
#define __FORKLESS_H__

#include "server.h"

#define FORKLESS_SAVE_FILE_ITER_NAME "forkless_save_file"
#define FORKLESS_SOCKET_ITER_NAME "forkless_socket"

struct mmSyncFile;

int forklessSaveToDisk(const char *filename);
int forklessSaveToSockets(int req, int rdbver);
int forklessSaveAofBase(const char *tmpfile);
int isForklessAofSaveActive(void);
int forklessSaveToSyncFile(struct mmSyncFile *f, int req, int rdbver, compressionAlgo compr, int kc_compat, int stream_db);
void forklessSaveCancel(void);
void forklessSaveCancelReplicaSync(void);
int isForklessSaveInProgress(void);
sds forkless_catInfo(sds info);
sds forkless_catDebugInfo(sds info);
int forklessIteratorOwnsIncomingReplication(void);
void retireForklessManagedReplica(client *c);

#endif
