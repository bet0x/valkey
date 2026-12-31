/* A test module for multi-master nodes (tests/integration/replication-multimaster-modules.tcl).
 *
 * mmmod.set <value>   a write command without keys: it keeps the value in the module and replicates verbatim
 * mmmod.get           the value of the last mmmod.set, or a null reply
 * mmmod.notified      [<keyspace notifications> <notifications with VALKEYMODULE_CTX_FLAGS_REPLICATED>
 *                     <notifications with VALKEYMODULE_CTX_FLAGS_MERGING>]
 * mmmod.keyevents     one entry for each keyspace notification: <event>:<db>:<key>:<1 if VALKEYMODULE_CTX_FLAGS_MERGING else 0>
 * mmmod.flagsall      1 if ValkeyModule_GetContextFlagsAll() has VALKEYMODULE_CTX_FLAGS_MERGING, else 0
 * mmmod.memflags      [<1 if VALKEYMODULE_CTX_FLAGS_MAXMEMORY else 0> <1 if VALKEYMODULE_CTX_FLAGS_EVICT else 0>]
 * mmmod.loads         one entry for each loading event: <subevent>:<1 if VALKEYMODULE_CTX_FLAGS_MERGE_LOADING else 0>
 * mmmod.events        one entry for each "del" keyspace notification (del:<db>:<key>), each FLUSHDB server event
 *                     (flushdb_start:<db> and flushdb_end:<db>) and each MULTIMASTER_FLUSH server event
 *                     (mmflush_start:<db>:<local>:<clock> and mmflush_end:<db>:<local>:<clock>), in order
 * mmmod.reset         clear the counters, the loading events, the keyspace notifications and the del and flush events
 * mmmod.clock         [<clock> <origin id>] of ValkeyModule_MultiMasterWriteClock(), or an error
 * mmmod.dbsizein timer|thread|notify|off
 *                     call DBSIZE with ValkeyModule_Call() one time in a timer callback or in a thread with the
 *                     thread-safe context lock, which the next keyspace notification of a key "mmgo:*" starts, or in
 *                     each keyspace notification of a key "mmks:*" (notify, until off)
 * mmmod.dbsizeresult  [<DBSIZE calls> <result of the last call>]
 * mmmod.readin openkey|exists|dbsize|scan|randomkey|call|callkeyget <key>
 *                     read one time in the next keyspace notification of a key "mmrd:*": the value of <key> with
 *                     ValkeyModule_OpenKey, 1 or 0 with ValkeyModule_KeyExists, ValkeyModule_DbSize, the value of <key>
 *                     and the names of all keys with ValkeyModule_Scan, 1 if 1000 calls of ValkeyModule_RandomKey
 *                     returned <key> (else 0), or the value of <key> with ValkeyModule_Call of GET or of mmmod.keyget
 * mmmod.readresult    the result of the last read of mmmod.readin, or an empty array
 * mmmod.noanykey 1|0  set or clear VALKEYMODULE_OPTIONS_MM_NO_ANYKEY with ValkeyModule_SetModuleOptions
 * mmmod.keyget <key>  the value of the string <key> with ValkeyModule_OpenKey, or "(nil)": a command with complete key
 *                     specs (ValkeyModule_SetCommandInfo)
 * mmmod.getkeysget [<key>]
 *                     the same, with the getkeys-api flag and no key specs: the getkeys callback gives <key>, or no
 *                     key without it ("(nil)")
 * mmmod.keyset <key> <value>
 *                     set the string <key> to <value> with ValkeyModule_OpenKey and replicate the command: a write
 *                     command with complete key specs
 * mmmod.keyopenw <key> <other>
 *                     as mmmod.keyget, and also open <other> with the write mode and close it without a change: a read
 *                     command whose key specs name only <key>
 * mmmod.callloading <command> [<arg> ...]
 *                     run <command> with ValkeyModule_Call() and reply with its reply: a command with the allow-loading
 *                     flag, so it runs also while the node loads or merges an RDB */

#include "valkeymodule.h"

#include <pthread.h>
#include <string.h>

#define MM_LOADS_MAX 64
#define MM_EVENTS_MAX 256
#define MM_KEYEVENTS_MAX 1024

static ValkeyModuleString *mm_value = NULL;
static long long mm_notified = 0;
static long long mm_notified_replicated = 0;
static long long mm_notified_merging = 0;
static ValkeyModuleString *mm_keyevents[MM_KEYEVENTS_MAX];
static int mm_keyevents_count = 0;
static const char *mm_loads[MM_LOADS_MAX];
static int mm_loads_merge[MM_LOADS_MAX];
static int mm_loads_count = 0;
static ValkeyModuleString *mm_events[MM_EVENTS_MAX];
static int mm_events_count = 0;
static long long mm_dbsize_calls = 0;
static long long mm_dbsize_last = -1;
static int mm_dbsize_notify = 0;
static int mm_dbsize_go = 0;
static const char *mm_read_api = NULL;
static ValkeyModuleString *mm_read_key = NULL;
static ValkeyModuleString *mm_read_result[MM_KEYEVENTS_MAX];
static int mm_read_count = 0;

/* Call DBSIZE with ctx and keep its result (mmmod.dbsizeresult). */
static void MMDbsizeCall(ValkeyModuleCtx *ctx) {
    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, "DBSIZE", "");
    mm_dbsize_last = reply && ValkeyModule_CallReplyType(reply) == VALKEYMODULE_REPLY_INTEGER ? ValkeyModule_CallReplyInteger(reply) : -2;
    if (reply) ValkeyModule_FreeCallReply(reply);
    mm_dbsize_calls++;
}

/* The timer of mmmod.dbsizein timer. */
static void MMDbsizeTimer(ValkeyModuleCtx *ctx, void *data) {
    VALKEYMODULE_NOT_USED(data);
    MMDbsizeCall(ctx);
}

/* The thread of mmmod.dbsizein thread: DBSIZE in the database of the notification, with the thread-safe context lock. */
static void *MMDbsizeThread(void *arg) {
    ValkeyModuleCtx *tctx = arg;
    ValkeyModule_ThreadSafeContextLock(tctx);
    MMDbsizeCall(tctx);
    ValkeyModule_ThreadSafeContextUnlock(tctx);
    ValkeyModule_FreeThreadSafeContext(tctx);
    return NULL;
}

/* Start the timer or the thread of mmmod.dbsizein (mm_dbsize_go) in the keyspace notification of a key "mmgo:*". */
static void MMDbsizeGo(ValkeyModuleCtx *ctx) {
    int go = mm_dbsize_go;
    mm_dbsize_go = 0;
    if (go == 1) {
        ValkeyModule_CreateTimer(ctx, 0, MMDbsizeTimer, NULL);
        return;
    }
    ValkeyModuleCtx *tctx = ValkeyModule_GetDetachedThreadSafeContext(ctx);
    ValkeyModule_SelectDb(tctx, ValkeyModule_GetSelectedDb(ctx));
    pthread_t tid;
    if (pthread_create(&tid, NULL, MMDbsizeThread, tctx) != 0) {
        ValkeyModule_FreeThreadSafeContext(tctx);
        return;
    }
    pthread_detach(tid);
}

/* mmmod.dbsizein timer|thread|notify|off. */
static int MMDbsizeIn_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    const char *where = ValkeyModule_StringPtrLen(argv[1], NULL);
    if (!strcasecmp(where, "timer")) {
        mm_dbsize_go = 1;
    } else if (!strcasecmp(where, "thread")) {
        mm_dbsize_go = 2;
    } else if (!strcasecmp(where, "notify")) {
        mm_dbsize_notify = 1;
    } else if (!strcasecmp(where, "off")) {
        mm_dbsize_notify = 0;
        mm_dbsize_go = 0;
    } else {
        return ValkeyModule_ReplyWithError(ctx, "ERR use timer, thread, notify or off");
    }
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* Reply with the number of DBSIZE calls of mmmod.dbsizein and the result of the last one. */
static int MMDbsizeResult_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_ReplyWithArray(ctx, 2);
    ValkeyModule_ReplyWithLongLong(ctx, mm_dbsize_calls);
    return ValkeyModule_ReplyWithLongLong(ctx, mm_dbsize_last);
}

/* Add a string to the result of mmmod.readin (no more than MM_KEYEVENTS_MAX). */
static void MMReadAdd(ValkeyModuleString *s) {
    if (mm_read_count == MM_KEYEVENTS_MAX) {
        ValkeyModule_FreeString(NULL, s);
        return;
    }
    mm_read_result[mm_read_count++] = s;
}

/* Clear the result of mmmod.readin. */
static void MMReadClear(void) {
    for (int i = 0; i < mm_read_count; i++) ValkeyModule_FreeString(NULL, mm_read_result[i]);
    mm_read_count = 0;
}

/* The value of the string key, or "(nil)" if it is not a string. */
static ValkeyModuleString *MMReadValue(ValkeyModuleKey *key) {
    if (key == NULL || ValkeyModule_KeyType(key) != VALKEYMODULE_KEYTYPE_STRING) return ValkeyModule_CreateString(NULL, "(nil)", 5);
    size_t len;
    const char *ptr = ValkeyModule_StringDMA(key, &len, VALKEYMODULE_READ);
    return ValkeyModule_CreateString(NULL, ptr, len);
}

/* The scan callback of mmmod.readin scan: the name of each key, and the value of the key of mmmod.readin first. */
static void MMReadScan(ValkeyModuleCtx *ctx, ValkeyModuleString *keyname, ValkeyModuleKey *key, void *privdata) {
    VALKEYMODULE_NOT_USED(privdata);
    if (!ValkeyModule_StringCompare(keyname, mm_read_key)) {
        ValkeyModuleKey *own = key ? NULL : ValkeyModule_OpenKey(ctx, keyname, VALKEYMODULE_READ);
        ValkeyModuleString *v = MMReadValue(key ? key : own);
        if (own) ValkeyModule_CloseKey(own);
        ValkeyModule_FreeString(NULL, mm_read_result[0]);
        mm_read_result[0] = v;
    }
    MMReadAdd(ValkeyModule_CreateStringFromString(NULL, keyname));
}

/* Read as mmmod.readin asked, in a keyspace notification. */
static void MMReadNow(ValkeyModuleCtx *ctx) {
    const char *api = mm_read_api;
    mm_read_api = NULL;
    MMReadClear();
    if (!strcmp(api, "openkey")) {
        ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, mm_read_key, VALKEYMODULE_READ);
        MMReadAdd(MMReadValue(key));
        if (key) ValkeyModule_CloseKey(key);
    } else if (!strcmp(api, "exists")) {
        MMReadAdd(ValkeyModule_CreateStringFromLongLong(NULL, ValkeyModule_KeyExists(ctx, mm_read_key)));
    } else if (!strcmp(api, "dbsize")) {
        MMReadAdd(ValkeyModule_CreateStringFromLongLong(NULL, (long long)ValkeyModule_DbSize(ctx)));
    } else if (!strcmp(api, "scan")) {
        MMReadAdd(ValkeyModule_CreateString(NULL, "(nil)", 5));
        ValkeyModuleScanCursor *cursor = ValkeyModule_ScanCursorCreate();
        while (ValkeyModule_Scan(ctx, cursor, MMReadScan, NULL));
        ValkeyModule_ScanCursorDestroy(cursor);
    } else if (!strcmp(api, "randomkey")) {
        int seen = 0;
        for (int i = 0; i < 1000 && !seen; i++) {
            ValkeyModuleString *k = ValkeyModule_RandomKey(ctx);
            if (k == NULL) break;
            seen = !ValkeyModule_StringCompare(k, mm_read_key);
            ValkeyModule_FreeString(ctx, k);
        }
        MMReadAdd(ValkeyModule_CreateStringFromLongLong(NULL, seen));
    } else if (!strcmp(api, "call") || !strcmp(api, "callkeyget")) {
        ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, !strcmp(api, "call") ? "GET" : "mmmod.keyget", "s", mm_read_key);
        if (reply && ValkeyModule_CallReplyType(reply) == VALKEYMODULE_REPLY_STRING)
            MMReadAdd(ValkeyModule_CreateStringFromCallReply(reply));
        else
            MMReadAdd(ValkeyModule_CreateString(NULL, "(nil)", 5));
        if (reply) ValkeyModule_FreeCallReply(reply);
    }
}

/* mmmod.readin <api> <key>. */
static int MMReadIn_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    static const char *apis[] = {"openkey", "exists", "dbsize", "scan", "randomkey", "call", "callkeyget"};
    const char *api = ValkeyModule_StringPtrLen(argv[1], NULL);
    mm_read_api = NULL;
    for (size_t i = 0; i < sizeof(apis) / sizeof(apis[0]); i++)
        if (!strcasecmp(api, apis[i])) mm_read_api = apis[i];
    if (mm_read_api == NULL) return ValkeyModule_ReplyWithError(ctx, "ERR use openkey, exists, dbsize, scan, randomkey, call or callkeyget");
    if (mm_read_key) ValkeyModule_FreeString(NULL, mm_read_key);
    mm_read_key = ValkeyModule_CreateStringFromString(NULL, argv[2]);
    MMReadClear();
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* Reply with the result of the last read of mmmod.readin. */
static int MMReadResult_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_ReplyWithArray(ctx, mm_read_count);
    for (int i = 0; i < mm_read_count; i++) ValkeyModule_ReplyWithString(ctx, mm_read_result[i]);
    return VALKEYMODULE_OK;
}

/* mmmod.noanykey 1|0. */
static int MMNoAnyKey_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    long long on;
    if (ValkeyModule_StringToLongLong(argv[1], &on) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR use 1 or 0");
    ValkeyModule_SetModuleOptions(ctx, on ? VALKEYMODULE_OPTIONS_MM_NO_ANYKEY : 0);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* mmmod.keyget <key>: reply with the value of the string key, or "(nil)". */
static int MMKeyGet_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ);
    ValkeyModuleString *v = MMReadValue(key);
    if (key) ValkeyModule_CloseKey(key);
    ValkeyModule_ReplyWithString(ctx, v);
    ValkeyModule_FreeString(NULL, v);
    return VALKEYMODULE_OK;
}

/* mmmod.getkeysget [<key>]: give <key> to the getkeys callback, else reply as mmmod.keyget, or "(nil)" without a key. */
static int MMGetKeysGet_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc > 2) return ValkeyModule_WrongArity(ctx);
    if (ValkeyModule_IsKeysPositionRequest(ctx)) {
        if (argc == 2) ValkeyModule_KeyAtPos(ctx, 1);
        return VALKEYMODULE_OK;
    }
    if (argc == 1) return ValkeyModule_ReplyWithSimpleString(ctx, "(nil)");
    return MMKeyGet_Command(ctx, argv, argc);
}

/* mmmod.keyset <key> <value>: set the string key and replicate the command. */
static int MMKeySet_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    if (key == NULL) return ValkeyModule_ReplyWithError(ctx, "ERR the key is locked");
    int rc = ValkeyModule_StringSet(key, argv[2]);
    ValkeyModule_CloseKey(key);
    if (rc != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "WRONGTYPE the key is not a string");
    ValkeyModule_ReplicateVerbatim(ctx);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* mmmod.keyopenw <key> <other>: open <other> with the write mode without a change, then reply as mmmod.keyget. */
static int MMKeyOpenW_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleKey *other = ValkeyModule_OpenKey(ctx, argv[2], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    if (other) ValkeyModule_CloseKey(other);
    return MMKeyGet_Command(ctx, argv, 2);
}

/* mmmod.keydel <key> [replicate]: delete <key> with the key API. Without a third argument the command does not go to the
 * other nodes: only this node removes the key. */
static int MMKeyDel_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2 && argc != 3) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_WRITE);
    ValkeyModule_DeleteKey(key);
    ValkeyModule_CloseKey(key);
    if (argc == 3) ValkeyModule_ReplicateVerbatim(ctx);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* Set complete key specs of the command name: one key at index 1 with the flags, and the arity. */
static int MMKeySpecsInfo(ValkeyModuleCtx *ctx, const char *name, uint64_t flags, int arity) {
    ValkeyModuleCommand *cmd = ValkeyModule_GetCommand(ctx, name);
    if (cmd == NULL) return VALKEYMODULE_ERR;
    ValkeyModuleCommandKeySpec specs[] = {{.flags = flags,
                                           .begin_search_type = VALKEYMODULE_KSPEC_BS_INDEX,
                                           .bs.index.pos = 1,
                                           .find_keys_type = VALKEYMODULE_KSPEC_FK_RANGE,
                                           .fk.range = {0, 1, 0}},
                                          {0}};
    ValkeyModuleCommandInfo info = {.version = VALKEYMODULE_COMMAND_INFO_VERSION, .arity = arity, .key_specs = specs};
    return ValkeyModule_SetCommandInfo(cmd, &info);
}

/* Set complete key specs of mmmod.keyget and mmmod.keyopenw (read) and mmmod.keyset (write). */
static int MMKeyGetInfo(ValkeyModuleCtx *ctx) {
    uint64_t ro = VALKEYMODULE_CMD_KEY_RO | VALKEYMODULE_CMD_KEY_ACCESS;
    uint64_t rw = VALKEYMODULE_CMD_KEY_RW | VALKEYMODULE_CMD_KEY_UPDATE;
    if (MMKeySpecsInfo(ctx, "mmmod.keyget", ro, 2) == VALKEYMODULE_ERR ||
        MMKeySpecsInfo(ctx, "mmmod.keyopenw", ro, 3) == VALKEYMODULE_ERR ||
        MMKeySpecsInfo(ctx, "mmmod.keyset", rw, 3) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;
    return VALKEYMODULE_OK;
}

/* Keep the value in the module (no key) and replicate the command. */
static int MMSet_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    if (mm_value) ValkeyModule_FreeString(NULL, mm_value);
    mm_value = ValkeyModule_CreateStringFromString(NULL, argv[1]);
    ValkeyModule_ReplicateVerbatim(ctx);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* Reply with the value of the last mmmod.set. */
static int MMGet_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    if (mm_value == NULL) return ValkeyModule_ReplyWithNull(ctx);
    return ValkeyModule_ReplyWithString(ctx, mm_value);
}

/* Reply with a new multi-master write clock and the origin ID of the node. */
static int MMClock_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    uint64_t clock = 0;
    ValkeyModuleString *origin = NULL;
    if (ValkeyModule_MultiMasterWriteClock == NULL || ValkeyModule_MultiMasterWriteClock(ctx, &clock, &origin) != VALKEYMODULE_OK)
        return ValkeyModule_ReplyWithError(ctx, "ERR no multi-master write clock");
    ValkeyModule_ReplyWithArray(ctx, 2);
    ValkeyModule_ReplyWithLongLong(ctx, (long long)clock);
    ValkeyModule_ReplyWithString(ctx, origin);
    ValkeyModule_FreeString(ctx, origin);
    return VALKEYMODULE_OK;
}

/* Reply with the count of keyspace notifications and the count of those with the REPLICATED context flag. */
static int MMNotified_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_ReplyWithArray(ctx, 3);
    ValkeyModule_ReplyWithLongLong(ctx, mm_notified);
    ValkeyModule_ReplyWithLongLong(ctx, mm_notified_replicated);
    return ValkeyModule_ReplyWithLongLong(ctx, mm_notified_merging);
}

/* Reply with the keyspace notifications, each as <event>:<db>:<key>:<merge flag>. */
static int MMKeyEvents_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_ReplyWithArray(ctx, mm_keyevents_count);
    for (int i = 0; i < mm_keyevents_count; i++) ValkeyModule_ReplyWithString(ctx, mm_keyevents[i]);
    return VALKEYMODULE_OK;
}

/* Reply with 1 if the server has the MERGING context flag (it sends the keyspace notifications of a merge). */
static int MMFlagsAll_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    return ValkeyModule_ReplyWithLongLong(ctx, (ValkeyModule_GetContextFlagsAll() & VALKEYMODULE_CTX_FLAGS_MERGING) != 0);
}

/* Reply with the context flags for maxmemory and for its eviction. */
static int MMMemFlags_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    int flags = ValkeyModule_GetContextFlags(ctx);
    ValkeyModule_ReplyWithArray(ctx, 2);
    ValkeyModule_ReplyWithLongLong(ctx, (flags & VALKEYMODULE_CTX_FLAGS_MAXMEMORY) != 0);
    return ValkeyModule_ReplyWithLongLong(ctx, (flags & VALKEYMODULE_CTX_FLAGS_EVICT) != 0);
}

/* Reply with the loading events, each as <subevent>:<merge flag>. */
static int MMLoads_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_ReplyWithArray(ctx, mm_loads_count);
    for (int i = 0; i < mm_loads_count; i++) {
        ValkeyModuleString *s = ValkeyModule_CreateStringPrintf(ctx, "%s:%d", mm_loads[i], mm_loads_merge[i]);
        ValkeyModule_ReplyWithString(ctx, s);
        ValkeyModule_FreeString(ctx, s);
    }
    return VALKEYMODULE_OK;
}

/* Reply with the del and flush events. */
static int MMEvents_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_ReplyWithArray(ctx, mm_events_count);
    for (int i = 0; i < mm_events_count; i++) ValkeyModule_ReplyWithString(ctx, mm_events[i]);
    return VALKEYMODULE_OK;
}

/* Add an event to the del and flush events (no more than MM_EVENTS_MAX). */
static void MMEventAdd(ValkeyModuleString *event) {
    if (mm_events_count == MM_EVENTS_MAX) {
        ValkeyModule_FreeString(NULL, event);
        return;
    }
    mm_events[mm_events_count++] = event;
}

/* Clear the del and flush events. */
static void MMEventsClear(void) {
    for (int i = 0; i < mm_events_count; i++) ValkeyModule_FreeString(NULL, mm_events[i]);
    mm_events_count = 0;
}

/* Clear the keyspace notifications. */
static void MMKeyEventsClear(void) {
    for (int i = 0; i < mm_keyevents_count; i++) ValkeyModule_FreeString(NULL, mm_keyevents[i]);
    mm_keyevents_count = 0;
}

/* Clear the counters, the loading events and the del and flush events. */
static int MMReset_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    mm_notified = 0;
    mm_notified_replicated = 0;
    mm_notified_merging = 0;
    mm_loads_count = 0;
    MMEventsClear();
    MMKeyEventsClear();
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* Count each keyspace notification, the notifications of a replicated write and of a merge. Record each notification
 * (no more than MM_KEYEVENTS_MAX), and each "del" notification in the del and flush events. With mmmod.dbsizein
 * notify, call DBSIZE for a key "mmks:*", and start the timer or the thread of mmmod.dbsizein for a key "mmgo:*". With
 * mmmod.readin, read for a key "mmrd:*". */
static int MMKeyspace_Notification(ValkeyModuleCtx *ctx, int type, const char *event, ValkeyModuleString *key) {
    VALKEYMODULE_NOT_USED(type);
    int db = ValkeyModule_GetSelectedDb(ctx);
    int flags = ValkeyModule_GetContextFlags(ctx);
    int merging = (flags & VALKEYMODULE_CTX_FLAGS_MERGING) != 0;
    if (!strcmp(event, "del")) MMEventAdd(ValkeyModule_CreateStringPrintf(NULL, "del:%d:%s", db, ValkeyModule_StringPtrLen(key, NULL)));
    if (mm_keyevents_count < MM_KEYEVENTS_MAX)
        mm_keyevents[mm_keyevents_count++] =
            ValkeyModule_CreateStringPrintf(NULL, "%s:%d:%s:%d", event, db, ValkeyModule_StringPtrLen(key, NULL), merging);
    mm_notified++;
    if (flags & VALKEYMODULE_CTX_FLAGS_REPLICATED) mm_notified_replicated++;
    if (merging) mm_notified_merging++;
    if (mm_dbsize_notify && !strncmp(ValkeyModule_StringPtrLen(key, NULL), "mmks:", 5)) MMDbsizeCall(ctx);
    if (mm_dbsize_go && !strncmp(ValkeyModule_StringPtrLen(key, NULL), "mmgo:", 5)) MMDbsizeGo(ctx);
    if (mm_read_api && !strncmp(ValkeyModule_StringPtrLen(key, NULL), "mmrd:", 5)) MMReadNow(ctx);
    return VALKEYMODULE_OK;
}

/* Record each loading event with the MERGE_LOADING context flag at the time of the event. */
static void MMLoading_Callback(ValkeyModuleCtx *ctx, ValkeyModuleEvent e, uint64_t sub, void *data) {
    VALKEYMODULE_NOT_USED(e);
    VALKEYMODULE_NOT_USED(data);
    const char *name;
    switch (sub) {
    case VALKEYMODULE_SUBEVENT_LOADING_RDB_START: name = "rdb_start"; break;
    case VALKEYMODULE_SUBEVENT_LOADING_AOF_START: name = "aof_start"; break;
    case VALKEYMODULE_SUBEVENT_LOADING_REPL_START: name = "repl_start"; break;
    case VALKEYMODULE_SUBEVENT_LOADING_ENDED: name = "ended"; break;
    case VALKEYMODULE_SUBEVENT_LOADING_FAILED: name = "failed"; break;
    default: name = "other"; break;
    }
    if (mm_loads_count == MM_LOADS_MAX) return;
    mm_loads[mm_loads_count] = name;
    mm_loads_merge[mm_loads_count] = (ValkeyModule_GetContextFlags(ctx) & VALKEYMODULE_CTX_FLAGS_MERGE_LOADING) != 0;
    mm_loads_count++;
}

/* Record each FLUSHDB server event with its database (-1: all). */
static void MMFlush_Callback(ValkeyModuleCtx *ctx, ValkeyModuleEvent e, uint64_t sub, void *data) {
    VALKEYMODULE_NOT_USED(ctx);
    VALKEYMODULE_NOT_USED(e);
    ValkeyModuleFlushInfo *fi = data;
    const char *name = sub == VALKEYMODULE_SUBEVENT_FLUSHDB_START ? "flushdb_start" : "flushdb_end";
    MMEventAdd(ValkeyModule_CreateStringPrintf(NULL, "%s:%d", name, (int)fi->dbnum));
}

/* Record each MULTIMASTER_FLUSH server event with its database (-1: all), local flag and clock. */
static void MMMultiMasterFlush_Callback(ValkeyModuleCtx *ctx, ValkeyModuleEvent e, uint64_t sub, void *data) {
    VALKEYMODULE_NOT_USED(ctx);
    VALKEYMODULE_NOT_USED(e);
    ValkeyModuleMultiMasterFlushInfo *fi = data;
    const char *name = sub == VALKEYMODULE_SUBEVENT_MULTIMASTER_FLUSH_START ? "mmflush_start" : "mmflush_end";
    MMEventAdd(ValkeyModule_CreateStringPrintf(NULL, "%s:%d:%d:%llu", name, (int)fi->dbnum, (int)fi->local, (unsigned long long)fi->clock));
}

static int MMCallLoading_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 2) return ValkeyModule_WrongArity(ctx);
    const char *cmd = ValkeyModule_StringPtrLen(argv[1], NULL);
    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, cmd, "Ev", argv + 2, (size_t)(argc - 2));
    if (reply == NULL) return ValkeyModule_ReplyWithError(ctx, "ERR call failed");
    ValkeyModule_ReplyWithCallReply(ctx, reply);
    ValkeyModule_FreeCallReply(reply);
    return VALKEYMODULE_OK;
}

int ValkeyModule_OnLoad(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    if (ValkeyModule_Init(ctx, "mmmod", 1, VALKEYMODULE_APIVER_1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "mmmod.set", MMSet_Command, "write", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.get", MMGet_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.notified", MMNotified_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.loads", MMLoads_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.events", MMEvents_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.reset", MMReset_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.clock", MMClock_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.keyevents", MMKeyEvents_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.memflags", MMMemFlags_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.flagsall", MMFlagsAll_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.dbsizein", MMDbsizeIn_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.dbsizeresult", MMDbsizeResult_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.readin", MMReadIn_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.readresult", MMReadResult_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.noanykey", MMNoAnyKey_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.keyget", MMKeyGet_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.getkeysget", MMGetKeysGet_Command, "readonly getkeys-api", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.keyset", MMKeySet_Command, "write deny-oom", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.keyopenw", MMKeyOpenW_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.keydel", MMKeyDel_Command, "write", 1, 1, 1) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.callloading", MMCallLoading_Command, "allow-loading allow-stale", 0, 0, 0) == VALKEYMODULE_ERR ||
        MMKeyGetInfo(ctx) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;
    if (ValkeyModule_SubscribeToKeyspaceEvents(ctx, VALKEYMODULE_NOTIFY_ALL, MMKeyspace_Notification) != VALKEYMODULE_OK)
        return VALKEYMODULE_ERR;
    if (ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_Loading, MMLoading_Callback) != VALKEYMODULE_OK ||
        ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_FlushDB, MMFlush_Callback) != VALKEYMODULE_OK ||
        ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_MultiMasterFlush, MMMultiMasterFlush_Callback) != VALKEYMODULE_OK)
        return VALKEYMODULE_ERR;
    return VALKEYMODULE_OK;
}

int ValkeyModule_OnUnload(ValkeyModuleCtx *ctx) {
    VALKEYMODULE_NOT_USED(ctx);
    if (mm_value) ValkeyModule_FreeString(NULL, mm_value);
    mm_value = NULL;
    MMEventsClear();
    MMKeyEventsClear();
    MMReadClear();
    if (mm_read_key) ValkeyModule_FreeString(NULL, mm_read_key);
    mm_read_key = NULL;
    mm_read_api = NULL;
    return VALKEYMODULE_OK;
}
