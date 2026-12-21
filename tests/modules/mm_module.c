/* A test module for multi-master nodes (tests/integration/replication-multimaster-modules.tcl).
 *
 * mmmod.set <value>   a write command without keys: it keeps the value in the module and replicates verbatim
 * mmmod.get           the value of the last mmmod.set, or a null reply
 * mmmod.notified      [<keyspace notifications> <notifications with VALKEYMODULE_CTX_FLAGS_REPLICATED>]
 * mmmod.loads         one entry for each loading event: <subevent>:<1 if VALKEYMODULE_CTX_FLAGS_MERGE_LOADING else 0>
 * mmmod.reset         clear the counters and the loading events */

#include "valkeymodule.h"

#include <string.h>

#define MM_LOADS_MAX 64

static ValkeyModuleString *mm_value = NULL;
static long long mm_notified = 0;
static long long mm_notified_replicated = 0;
static const char *mm_loads[MM_LOADS_MAX];
static int mm_loads_merge[MM_LOADS_MAX];
static int mm_loads_count = 0;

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

/* Reply with the count of keyspace notifications and the count of those with the REPLICATED context flag. */
static int MMNotified_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_ReplyWithArray(ctx, 2);
    ValkeyModule_ReplyWithLongLong(ctx, mm_notified);
    return ValkeyModule_ReplyWithLongLong(ctx, mm_notified_replicated);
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

/* Clear the counters and the loading events. */
static int MMReset_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc != 1) return ValkeyModule_WrongArity(ctx);
    mm_notified = 0;
    mm_notified_replicated = 0;
    mm_loads_count = 0;
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* Count each keyspace notification, and the notifications of a replicated write. */
static int MMKeyspace_Notification(ValkeyModuleCtx *ctx, int type, const char *event, ValkeyModuleString *key) {
    VALKEYMODULE_NOT_USED(type);
    VALKEYMODULE_NOT_USED(event);
    VALKEYMODULE_NOT_USED(key);
    mm_notified++;
    if (ValkeyModule_GetContextFlags(ctx) & VALKEYMODULE_CTX_FLAGS_REPLICATED) mm_notified_replicated++;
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

int ValkeyModule_OnLoad(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    if (ValkeyModule_Init(ctx, "mmmod", 1, VALKEYMODULE_APIVER_1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "mmmod.set", MMSet_Command, "write", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.get", MMGet_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.notified", MMNotified_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.loads", MMLoads_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR ||
        ValkeyModule_CreateCommand(ctx, "mmmod.reset", MMReset_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;
    if (ValkeyModule_SubscribeToKeyspaceEvents(ctx, VALKEYMODULE_NOTIFY_ALL, MMKeyspace_Notification) != VALKEYMODULE_OK)
        return VALKEYMODULE_ERR;
    if (ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_Loading, MMLoading_Callback) != VALKEYMODULE_OK)
        return VALKEYMODULE_ERR;
    return VALKEYMODULE_OK;
}

int ValkeyModule_OnUnload(ValkeyModuleCtx *ctx) {
    VALKEYMODULE_NOT_USED(ctx);
    if (mm_value) ValkeyModule_FreeString(NULL, mm_value);
    mm_value = NULL;
    return VALKEYMODULE_OK;
}
