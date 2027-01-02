/*
 * Copyright (c) 2009-2012, Redis Ltd.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 *   * Redistributions of source code must retain the above copyright notice,
 *     this list of conditions and the following disclaimer.
 *   * Redistributions in binary form must reproduce the above copyright
 *     notice, this list of conditions and the following disclaimer in the
 *     documentation and/or other materials provided with the distribution.
 *   * Neither the name of Redis nor the names of its contributors may be used
 *     to endorse or promote products derived from this software without
 *     specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */

#ifndef VALKEY_H
#define VALKEY_H

#include "fmacros.h"
#include "config.h"
#include "compression.h"
#include "solarisfixes.h"
#include "rio.h"
#include "commands.h"
#include "allocator_defrag.h"
#include "reply_blocking.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <stddef.h>
#ifndef __cplusplus
#include <stdatomic.h>
#endif
#include <string.h>
#include <time.h>
#include <limits.h>
#include <unistd.h>
#include <stdbool.h>
#include <inttypes.h>
#include <pthread.h>
#include <syslog.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <signal.h>

#ifdef HAVE_LIBSYSTEMD
#include <systemd/sd-daemon.h>
#endif

#if !defined(static_assert) && !defined(__cplusplus)
#define static_assert _Static_assert
#endif

#include "ae.h"         /* Event driven programming library */
#include "sds.h"        /* Dynamic safe strings */
#include "dict.h"       /* Hash tables (old implementation) */
#include "hashtable.h"  /* Hash tables (new implementation) */
#include "kvstore.h"    /* Slot-based hash table */
#include "adlist.h"     /* Linked lists */
#include "zmalloc.h"    /* total memory usage aware version of malloc/free */
#include "anet.h"       /* Networking the easy way */
#include "version.h"    /* Version macro */
#include "util.h"       /* Misc functions useful in many places */
#include "latency.h"    /* Latency monitor API */
#include "sparkline.h"  /* ASCII graphs API */
#include "quicklist.h"  /* Lists are encoded as linked lists of
                           N-elements flat arrays */
#include "expire.h"     /* Expiration public API */
#include "rax.h"        /* Radix tree */
#include "connection.h" /* Connection abstraction */
#include "memory_prefetch.h"
#include "vset.h"
#include "trace/trace.h"
#include "entry.h"
#include "lrulfu.h"

/*
 * Sanity check: we require large-file support. If include order caused
 * _FILE_OFFSET_BITS to be ignored, off_t may end up 32-bit on 32-bit builds,
 * which will lead to ODR/LTO type mismatches. Fail fast at compile time.
 */
#include <sys/types.h>
static_assert(sizeof(off_t) >= 8, "off_t must be 64-bit; ensure _FILE_OFFSET_BITS=64 is in effect before system headers");

#ifdef USE_LTTNG
#define valkey_fork() do_fork()
#else
#define valkey_fork() fork()
#endif

#define dismissMemory zmadvise_dontneed

#define VALKEYMODULE_CORE 1

/* serverObject (aka robj) is currently overloaded for 2 purposes.  This is a legacy artifact.
 *   1. It's carries a reference counted STRING (a keyless value) during parsing and command execution.
 *   2. It's also used to carry a key/value pair which is inserted into the DB.  In this form, the
 *      value is not limited to being a string.
 *
 * The typedef "dbEntry" is used to explicitly connote the latter form.  It indicates a key/value
 * pair which is suitable to exist in the DB.  It might be active in the DB, or may be unlinked from
 * the DB (but still contains a key/value).  The value may be any of the Valkey data types/encodings.
 */
typedef struct serverObject robj;    // A keyless string OR a key/value pair
typedef struct serverObject dbEntry; // Explicitly a key/value pair

#include "valkeymodule.h" /* Modules API defines. */

/* Following includes allow test functions to be called from main() */
#include "zipmap.h"
#include "ziplist.h" /* Compact list data structure */
#include "sha1.h"
#include "endianconv.h"
#include "crc64.h"

struct hdr_histogram;
struct ValkeyModule;


/* helpers */
#define numElements(x) (sizeof(x) / sizeof((x)[0]))

/* min/max */
#undef min
#undef max
#define min(a, b) ((a) < (b) ? (a) : (b))
#define max(a, b) ((a) > (b) ? (a) : (b))

/* Get the pointer of the outer struct from a member address */
#define server_member2struct(struct_name, member_name, member_addr) \
    ((struct_name *)((char *)member_addr - offsetof(struct_name, member_name)))

/* Error codes */
#define C_OK 0
#define C_ERR -1
#define C_RETRY -2

/* Static server configuration */
#define CONFIG_DEFAULT_HZ 10 /* Time interrupt calls/sec. */
#define CONFIG_MIN_HZ 1
#define CONFIG_MAX_HZ 500
#define CRON_DBS_PER_CALL 16
#define CRON_DICTS_PER_DB 16
#define NET_MAX_WRITES_PER_EVENT (1024 * 64)
#define VALKEY_THREAD_STACK_SIZE (1024 * 1024 * 4)
#define PROTO_SHARED_SELECT_CMDS 10
#define OBJ_SHARED_INTEGERS 10000
#define OBJ_SHARED_BULKHDR_LEN 32
#define OBJ_SHARED_HDR_STRLEN(_len_) (((_len_) < 10) ? 4 : 5) /* see shared.mbulkhdr etc. */
#define LOG_MAX_LEN 1024                                      /* Default maximum length of syslog messages.*/
#define AOF_REWRITE_ITEMS_PER_CMD 64
#define AOF_ANNOTATION_LINE_MAX_LEN 1024
#define AOF_CRC "#CRC:"       /* CRC64 of the preceding bytes of a RESP base file written with integrity. */
#define AOF_HDR_V1 "#HDR:v1;" /* Start of a v1 AOF header. A header of another version is skipped. */
#define CONFIG_RUN_ID_SIZE 40
#define RDB_EOF_MARK_SIZE 40
#define CONFIG_REPL_BACKLOG_MIN_SIZE (1024 * 16) /* 16k */
#define CONFIG_BGSAVE_RETRY_DELAY 5              /* Wait a few secs before trying again. */
#define CONFIG_DEFAULT_MVCC_RDB_CLOCK_MAX_ENTRIES 200000
#define CONFIG_DEFAULT_MVCC_TOMBSTONE_MAX_AGE 86400
#define CONFIG_DEFAULT_RREPLAY_PENDING_MAX_ENTRIES 50000
#define RREPLAY_PENDING_AUTO_MAX_MEMORY (256ull * 1024 * 1024)
#define CONFIG_DEFAULT_MM_OPS_MAX_ENTRIES 10000000
#define CONFIG_DEFAULT_MM_OPS_KEY_MAX_ENTRIES 100000
#define CONFIG_DEFAULT_MM_OPS_KEEP_MEMORY (64 * 1024 * 1024)
#define CONFIG_DEFAULT_PID_FILE "/var/run/valkey.pid"
#define CONFIG_DEFAULT_BINDADDR_COUNT 2
#define CONFIG_DEFAULT_BINDADDR \
    {"*", "-::*"}
#define CONFIG_BINDADDR_MAX 16
#define CONFIG_MIN_RESERVED_FDS 32
#define CONFIG_DEFAULT_PROC_TITLE_TEMPLATE "{title} {listen-addr} {server-mode}"
#define DEFAULT_WAIT_BEFORE_RDB_CLIENT_FREE 5       /* Grace period in seconds for replica main \
                                                     * channel to establish psync. */
#define LOADING_PROCESS_EVENTS_INTERVAL_DEFAULT 100 /* Default: 0.1 seconds */
#if !defined(DEBUG_FORCE_DEFRAG)
#define CONFIG_ACTIVE_DEFRAG_DEFAULT 0
#else
#define CONFIG_ACTIVE_DEFRAG_DEFAULT 1
#endif

/* Bucket sizes for client eviction pools. Each bucket stores clients with
 * memory usage of up to twice the size of the bucket below it. */
#define CLIENT_MEM_USAGE_BUCKET_MIN_LOG 15 /* Bucket sizes start at up to 32KB (2^15) */
#define CLIENT_MEM_USAGE_BUCKET_MAX_LOG 33 /* Bucket for largest clients: sizes above 4GB (2^32) */
#define CLIENT_MEM_USAGE_BUCKETS (1 + CLIENT_MEM_USAGE_BUCKET_MAX_LOG - CLIENT_MEM_USAGE_BUCKET_MIN_LOG)

/* Children process will exit with this status code to signal that the
 * process terminated without an error: this is useful in order to kill
 * a saving child (RDB or AOF one), without triggering in the parent the
 * write protection that is normally turned on on write errors.
 * Usually children that are terminated with SIGUSR1 will exit with this
 * special code. */
#define SERVER_CHILD_NOERROR_RETVAL 255

/* Reading copy-on-write info is sometimes expensive and may slow down child
 * processes that report it continuously. We measure the cost of obtaining it
 * and hold back additional reading based on this factor. */
#define CHILD_COW_DUTY_CYCLE 100

/* When child process is performing write to connset it iterates on the set
 * writing a chunk of the available data to send on each connection.
 * This constant defines the maximal size of the chunk to use. */
#define RIO_CONNSET_WRITE_MAX_CHUNK_SIZE 16384

/* Instantaneous metrics tracking. */
#define STATS_METRIC_SAMPLES 16 /* Number of samples per metric. */
typedef enum {
    STATS_METRIC_COMMAND = 0,             /* Number of commands executed. */
    STATS_METRIC_NET_INPUT,               /* Bytes read from network. */
    STATS_METRIC_NET_OUTPUT,              /* Bytes written to network. */
    STATS_METRIC_NET_INPUT_REPLICATION,   /* Bytes read from network during replication. */
    STATS_METRIC_NET_OUTPUT_REPLICATION,  /* Bytes written to network during replication. */
    STATS_METRIC_EL_CYCLE,                /* Number of eventloop cycled. */
    STATS_METRIC_EL_DURATION,             /* Eventloop duration. */
    STATS_METRIC_IO_WAIT,                 /* IO queue size */
    STATS_METRIC_MAIN_THREAD_ACTIVE_TIME, /* Main-thread active time */
    STATS_METRIC_COUNT                    /* Total count */
} instantaneous_metric_type;

/* Protocol and I/O related defines */
#define PROTO_IOBUF_LEN (1024 * 16)         /* Generic I/O buffer size */
#define PROTO_REPLY_CHUNK_BYTES (16 * 1024) /* 16k output buffer */
#define PROTO_INLINE_MAX_SIZE (1024 * 64)   /* Max size of inline reads */
#define PROTO_MBULK_BIG_ARG (1024 * 32)
#define PROTO_RESIZE_THRESHOLD (1024 * 32)     /* Threshold for determining whether to resize query buffer */
#define PROTO_REPLY_MIN_BYTES (1024)           /* the lower limit on reply buffer size */
#define REDIS_AUTOSYNC_BYTES (1024 * 1024 * 4) /* Sync file every 4MB. */

#define REPLY_BUFFER_DEFAULT_PEAK_RESET_TIME 5000     /* 5 seconds */
#define REPLY_BUFFER_SIZE_UNAUTHENTICATED_CLIENT 1024 /* 1024 bytes */

/* When configuring the server eventloop, we setup it so that the total number
 * of file descriptors we can handle are server.maxclients + RESERVED_FDS +
 * a few more to stay safe. Since RESERVED_FDS defaults to 32, we add 96
 * in order to make sure of not over provisioning more than 128 fds. */
#define CONFIG_FDSET_INCR (CONFIG_MIN_RESERVED_FDS + 96)

/* OOM Score Adjustment classes. */
#define CONFIG_OOM_PRIMARY 0
#define CONFIG_OOM_REPLICA 1
#define CONFIG_OOM_BGCHILD 2
#define CONFIG_OOM_COUNT 3

extern int configOOMScoreAdjValuesDefaults[CONFIG_OOM_COUNT];

/* Command flags that describe ACLs categories. */
#define ACL_CATEGORY_KEYSPACE (1ULL << 0)
#define ACL_CATEGORY_READ (1ULL << 1)
#define ACL_CATEGORY_WRITE (1ULL << 2)
#define ACL_CATEGORY_SET (1ULL << 3)
#define ACL_CATEGORY_SORTEDSET (1ULL << 4)
#define ACL_CATEGORY_LIST (1ULL << 5)
#define ACL_CATEGORY_HASH (1ULL << 6)
#define ACL_CATEGORY_STRING (1ULL << 7)
#define ACL_CATEGORY_BITMAP (1ULL << 8)
#define ACL_CATEGORY_HYPERLOGLOG (1ULL << 9)
#define ACL_CATEGORY_GEO (1ULL << 10)
#define ACL_CATEGORY_STREAM (1ULL << 11)
#define ACL_CATEGORY_PUBSUB (1ULL << 12)
#define ACL_CATEGORY_ADMIN (1ULL << 13)
#define ACL_CATEGORY_FAST (1ULL << 14)
#define ACL_CATEGORY_SLOW (1ULL << 15)
#define ACL_CATEGORY_BLOCKING (1ULL << 16)
#define ACL_CATEGORY_DANGEROUS (1ULL << 17)
#define ACL_CATEGORY_CONNECTION (1ULL << 18)
#define ACL_CATEGORY_TRANSACTION (1ULL << 19)
#define ACL_CATEGORY_SCRIPTING (1ULL << 20)
#define ACL_CATEGORY_PATHHASH (1ULL << 21)

/* Key-spec flags *
 * -------------- */
/* The following refer what the command actually does with the value or metadata
 * of the key, and not necessarily the user data or how it affects it.
 * Each key-spec may must have exactly one of these. Any operation that's not
 * distinctly deletion, overwrite or read-only would be marked as RW. */
#define CMD_KEY_RO (1ULL << 0) /* Read-Only - Reads the value of the key, but \
                                * doesn't necessarily returns it. */
#define CMD_KEY_RW (1ULL << 1) /* Read-Write - Modifies the data stored in the \
                                * value of the key or its metadata. */
#define CMD_KEY_OW (1ULL << 2) /* Overwrite - Overwrites the data stored in \
                                * the value of the key. */
#define CMD_KEY_RM (1ULL << 3) /* Deletes the key. */
/* The following refer to user data inside the value of the key, not the metadata
 * like LRU, type, cardinality. It refers to the logical operation on the user's
 * data (actual input strings / TTL), being used / returned / copied / changed,
 * It doesn't refer to modification or returning of metadata (like type, count,
 * presence of data). Any write that's not INSERT or DELETE, would be an UPDATE.
 * Each key-spec may have one of the writes with or without access, or none: */
#define CMD_KEY_ACCESS (1ULL << 4) /* Returns, copies or uses the user data from \
                                    * the value of the key. */
#define CMD_KEY_UPDATE (1ULL << 5) /* Updates data to the value, new value may \
                                    * depend on the old value. */
#define CMD_KEY_INSERT (1ULL << 6) /* Adds data to the value with no chance of \
                                    * modification or deletion of existing data. */
#define CMD_KEY_DELETE (1ULL << 7) /* Explicitly deletes some content \
                                    * from the value of the key. */
/* Other flags: */
#define CMD_KEY_NOT_KEY (1ULL << 8)         /* A 'fake' key that should be routed \
                                             * like a key in cluster mode but is  \
                                             * excluded from other key checks. */
#define CMD_KEY_INCOMPLETE (1ULL << 9)      /* Means that the keyspec might not point \
                                             * out to all keys it should cover */
#define CMD_KEY_VARIABLE_FLAGS (1ULL << 10) /* Means that some keys might have \
                                             * different flags depending on arguments */

/* Key flags for when access type is unknown */
#define CMD_KEY_FULL_ACCESS (CMD_KEY_RW | CMD_KEY_ACCESS | CMD_KEY_UPDATE)

/* Key flags for how key is removed */
#define DB_FLAG_KEY_NONE 0
#define DB_FLAG_KEY_DELETED (1ULL << 0)
#define DB_FLAG_KEY_EXPIRED (1ULL << 1)
#define DB_FLAG_KEY_EVICTED (1ULL << 2)
#define DB_FLAG_KEY_OVERWRITE (1ULL << 3)

/* Channel flags share the same flag space as the key flags */
#define CMD_CHANNEL_PATTERN (1ULL << 11)     /* The argument is a channel pattern */
#define CMD_CHANNEL_SUBSCRIBE (1ULL << 12)   /* The command subscribes to channels */
#define CMD_CHANNEL_UNSUBSCRIBE (1ULL << 13) /* The command unsubscribes to channels */
#define CMD_CHANNEL_PUBLISH (1ULL << 14)     /* The command publishes to channels. */

/* AOF states */
#define AOF_OFF 0          /* AOF is off */
#define AOF_ON 1           /* AOF is on */
#define AOF_WAIT_REWRITE 2 /* AOF waits rewrite to start appending */

/* AOF return values for loadAppendOnlyFiles() and loadSingleAppendOnlyFile() */
#define AOF_OK 0
#define AOF_NOT_EXIST 1
#define AOF_EMPTY 2
#define AOF_OPEN_ERR 3
#define AOF_FAILED 4
#define AOF_TRUNCATED 5

/* RDB return values for rdbLoad. */
#define RDB_OK 0
#define RDB_NOT_EXIST 1    /* RDB file doesn't exist. */
#define RDB_INCOMPATIBLE 2 /* RDB version or signature is not compatible */
#define RDB_FAILED 3       /* Failed to load the RDB file. */

/* Command doc flags */
#define CMD_DOC_NONE 0
#define CMD_DOC_DEPRECATED (1 << 0) /* Command is deprecated */
#define CMD_DOC_SYSCMD (1 << 1)     /* System (internal) command */

/* Client capabilities */
#define CLIENT_CAPA_REDIRECT (1 << 0) /* Indicate that the client can handle redirection */

/* Client block type (btype field in client structure)
 * if CLIENT_BLOCKED flag is set. */
typedef enum blocking_type {
    BLOCKED_NONE,     /* Not blocked, no CLIENT_BLOCKED flag set. */
    BLOCKED_LIST,     /* BLPOP & co. */
    BLOCKED_WAIT,     /* WAIT for synchronous replication. */
    BLOCKED_MODULE,   /* Blocked by a loadable module. */
    BLOCKED_STREAM,   /* XREAD. */
    BLOCKED_ZSET,     /* BZPOP et al. */
    BLOCKED_POSTPONE, /* Blocked by processCommand, re-try processing later. */
    BLOCKED_SHUTDOWN, /* SHUTDOWN. */
    BLOCKED_INUSE,    /* Key in use by background thread. */
    BLOCKED_MMOWNER,  /* A write of an owned key waits for the reply of the owner (mm_owner.c). */
    BLOCKED_NUM,      /* Number of blocked states. */
    BLOCKED_END       /* End of enumeration */
} blocking_type;

/* Client request types */
#define PROTO_REQ_INLINE 1
#define PROTO_REQ_MULTIBULK 2

/* Client classes for client limits, currently used only for
 * the max-client-output-buffer limit implementation. */
#define CLIENT_TYPE_NORMAL 0      /* Normal req-reply clients + MONITORs */
#define CLIENT_TYPE_REPLICA 1     /* Replicas. */
#define CLIENT_TYPE_PUBSUB 2      /* Clients subscribed to PubSub channels. */
#define CLIENT_TYPE_PRIMARY 3     /* Primary. */
#define CLIENT_TYPE_SLOT_IMPORT 4 /* Slot import. */
#define CLIENT_TYPE_SLOT_EXPORT 5 /* Slot export. */
#define CLIENT_TYPE_COUNT 6       /* Total number of client types. */
#define CLIENT_TYPE_OBUF_COUNT 3  /* Number of clients to expose to output \
                                     buffer configuration. Just the first  \
                                     three: normal, replica, pubsub. */

/* Type of commandlog */
typedef enum {
    COMMANDLOG_TYPE_SLOW = 0,
    COMMANDLOG_TYPE_LARGE_REQUEST,
    COMMANDLOG_TYPE_LARGE_REPLY,
    COMMANDLOG_TYPE_NUM
} commandlog_type;

/* Configuration and entry list of different types of command logs */
typedef struct commandlog {
    list *entries;
    long long entry_id;
    long long threshold;
    unsigned long max_len;
} commandlog;

/* Replica replication state. Used in server.repl_state for replicas to remember
 * what to do next. */
typedef enum {
    REPL_STATE_NONE = 0,   /* No active replication */
    REPL_STATE_CONNECT,    /* Must connect to primary */
    REPL_STATE_CONNECTING, /* Connecting to primary */
    /* --- Handshake states, must be ordered --- */
    REPL_STATE_RECEIVE_PING_REPLY,    /* Wait for PING reply */
    REPL_STATE_SEND_HANDSHAKE,        /* Send handshake sequence to primary */
    REPL_STATE_RECEIVE_AUTH_REPLY,    /* Wait for AUTH reply */
    REPL_STATE_RECEIVE_PORT_REPLY,    /* Wait for REPLCONF reply */
    REPL_STATE_RECEIVE_IP_REPLY,      /* Wait for REPLCONF reply */
    REPL_STATE_RECEIVE_CAPA_REPLY,    /* Wait for REPLCONF reply */
    REPL_STATE_RECEIVE_VERSION_REPLY, /* Wait for REPLCONF reply */
    REPL_STATE_RECEIVE_UUID_REPLY,    /* Wait for REPLCONF reply */
    REPL_STATE_RECEIVE_NODEID_REPLY,  /* Wait for REPLCONF reply */
    REPL_STATE_SEND_PSYNC,            /* Send PSYNC */
    REPL_STATE_RECEIVE_PSYNC_REPLY,   /* Wait for PSYNC reply */
    /* --- End of handshake states --- */
    REPL_STATE_TRANSFER,  /* Receiving .rdb from primary */
    REPL_STATE_CONNECTED, /* Connected to primary */
} repl_state;

/* Replica rdb-channel replication state. Used in server.repl_rdb_channel_state for
 * replicas to remember what to do next. */
typedef enum {
    REPL_DUAL_CHANNEL_STATE_NONE = 0,         /* No active rdb channel sync */
    REPL_DUAL_CHANNEL_SEND_HANDSHAKE,         /* Send handshake sequence to primary */
    REPL_DUAL_CHANNEL_RECEIVE_AUTH_REPLY,     /* Wait for AUTH reply */
    REPL_DUAL_CHANNEL_RECEIVE_REPLCONF_REPLY, /* Wait for REPLCONF reply */
    REPL_DUAL_CHANNEL_RECEIVE_ENDOFF,         /* Wait for $ENDOFF reply */
    REPL_DUAL_CHANNEL_RDB_LOAD,               /* Loading rdb using rdb channel */
    REPL_DUAL_CHANNEL_RDB_LOADED,
} repl_rdb_channel_state;

typedef enum {
    REPL_BIO_DISK_SAVE_STATE_NONE = 0,    /* No active disk-saving Bio thread */
    REPL_BIO_DISK_SAVE_STATE_IN_PROGRESS, /* The disk-saving Bio job has been created */
    REPL_BIO_DISK_SAVE_STATE_FINISHED,    /* The disk-saving Bio job finished */
    REPL_BIO_DISK_SAVE_STATE_FAIL         /* The disk-saving Bio job failed */
} replica_bio_disk_save_state;

/* The state of an in progress coordinated failover */
typedef enum {
    NO_FAILOVER = 0,        /* No failover in progress */
    FAILOVER_WAIT_FOR_SYNC, /* Waiting for target replica to catch up */
    FAILOVER_IN_PROGRESS    /* Waiting for target replica to accept
                             * PSYNC FAILOVER request. */
} failover_state;


/* State of replicas from the POV of the primary. Used in client->replstate.
 * In SEND_BULK and ONLINE state the replica receives new updates
 * in its output queue. In the WAIT_BGSAVE states instead the server is waiting
 * to start the next background saving in order to send updates to it. */
#define REPLICA_STATE_WAIT_BGSAVE_START 6 /* We need to produce a new RDB file. */
#define REPLICA_STATE_WAIT_BGSAVE_END 7   /* Waiting RDB file creation to finish. */
#define REPLICA_STATE_SEND_BULK 8         /* Sending RDB file to replica. */
#define REPLICA_STATE_ONLINE 9            /* RDB file transmitted, sending just updates. */
#define REPLICA_STATE_RDB_TRANSMITTED 10  /* RDB file transmitted - This state is used only for \
                                           * a replica that only wants RDB without replication buffer  */
#define REPLICA_STATE_BG_RDB_LOAD 11      /* Main channel of a replica which uses dual channel replication. */

/* Replica capability flags */
#define REPLICA_CAPA_NONE 0
#define REPLICA_CAPA_EOF (1 << 0)               /* Can parse the RDB EOF streaming format. */
#define REPLICA_CAPA_PSYNC2 (1 << 1)            /* Supports PSYNC2 protocol. */
#define REPLICA_CAPA_DUAL_CHANNEL (1 << 2)      /* Supports dual channel replication sync */
#define REPLICA_CAPA_SKIP_RDB_CHECKSUM (1 << 3) /* Supports skipping RDB checksum for sync requests. */
#define REPLICA_CAPA_LZ4 (1 << 4)               /* Accepts LZ4 streaming-compressed replication payloads. */
#define REPLICA_CAPA_ZSTD (1 << 5)              /* Accepts Zstd streaming-compressed replication payloads. */
#define REPLICA_CAPA_INBAND_REPL (1 << 6)       /* Supports RDB_OPCODE_UPDATE for inline replication. */
#define REPLICA_CAPA_COMPRESSION_MASK (REPLICA_CAPA_LZ4 | REPLICA_CAPA_ZSTD)
#define REPLICA_CAPA_RREPLAY_PEER (1 << 7)   /* Internal peer link for multi-master RREPLAY forwarding. */
#define REPLICA_CAPA_MM_ACK (1 << 8)         /* A multi-master replica: it sends REPLCONF ACK each few ms while it applies the stream. */
#define REPLICA_CAPA_MM_HOLD_ID (1 << 9)     /* A multi-master peer link: it reads the origin of +MMHOLD requests. */
#define REPLICA_CAPA_MM_HOLD_STALL (1 << 10) /* A multi-master peer link: it reads the stalled peers of +MMHOLD requests. */
#define REPLICA_CAPA_MM_REF (1 << 11)        /* A multi-master replica: it takes a reference frame (MMREF) on the forward link of its primary. */
#define REPLICA_CAPA_MM_REF_VIA (1 << 12)    /* A multi-master peer link: it reads +MMREFVIA and sends reference frames that name a via node. */
#define REPLICA_CAPA_MM_GETACK (1 << 13)     /* A multi-master peer link: it reads +MMGETACK and sends REPLCONF ACK to its primary. */
#define REPLICA_CAPA_MM_RESTART (1 << 14)    /* A multi-master peer link: it reads +MMRESTART, the restart notice of a clean shutdown. */
#define REPLICA_CAPA_MM_KC (1 << 15)         /* A multi-master replica: it loads the key clocks of an RDB in batches (mvcc-kc-<n>). */
#define REPLICA_CAPA_MM_ADD_WINS (1 << 16)   /* A multi-master node with mm-set-conflict add-wins (REPLCONF mm-set-conflict). */

/* Replica capability strings */
#define REPLICA_CAPA_SKIP_RDB_CHECKSUM_STR "skip-rdb-checksum" /* Supports skipping RDB checksum for sync requests. */
#define REPLICA_CAPA_LZ4_STR "lz4"                             /* Accepts LZ4 streaming-compressed replication payloads. */
#define REPLICA_CAPA_ZSTD_STR "zstd"                           /* Accepts Zstd streaming-compressed replication payloads. */
#define REPLICA_CAPA_INBAND_REPL_STR "inband-repl"             /* Supports RDB_OPCODE_UPDATE for inline replication. */
#define REPLICA_CAPA_RREPLAY_PEER_STR "rreplay-peer"
#define REPLICA_CAPA_MM_ACK_STR "mm-ack"
#define REPLICA_CAPA_MM_HOLD_ID_STR "mm-hold-id"
#define REPLICA_CAPA_MM_HOLD_STALL_STR "mm-hold-stall"
#define REPLICA_CAPA_MM_REF_STR "mm-ref"
#define REPLICA_CAPA_MM_REF_VIA_STR "mm-ref-via"
#define REPLICA_CAPA_MM_GETACK_STR "mm-getack"
#define REPLICA_CAPA_MM_RESTART_STR "mm-restart"
#define REPLICA_CAPA_MM_KC_STR "mm-kc"
#define REPLICA_CAPA_MM_KEPT_STR "mm-kept"     /* Sets mm_keeps of the replica link, as MM-KEPT 1 of REPLCONF ACK. */
#define REPLICA_CAPA_MM_MERGED_STR "mm-merged" /* Sets mm_merged of the replica link, as MM-MERGED 1 of REPLCONF ACK. */

/* Replica requirements */
#define REPLICA_REQ_NONE 0
#define REPLICA_REQ_RDB_EXCLUDE_DATA (1 << 0)      /* Exclude data from RDB */
#define REPLICA_REQ_RDB_EXCLUDE_FUNCTIONS (1 << 1) /* Exclude functions from RDB */
#define REPLICA_REQ_RDB_CHANNEL (1 << 2)           /* Use dual-channel-replication */
#define REPLICA_REQ_MM_FILTER (1 << 3)             /* Multi-master: an RDB without the keys that the replica has (PSYNC MM-COVER) */
#define REPLICA_REQ_MM_MERGE (1 << 4)              /* Multi-master: a merge session of a peer node: no slot imports and no data of importing slots */
/* Mask of all bits in the replica requirements bitfield that represent non-standard (filtered) RDB requirements */
#define REPLICA_REQ_RDB_MASK (REPLICA_REQ_RDB_EXCLUDE_DATA | REPLICA_REQ_RDB_EXCLUDE_FUNCTIONS)

/* Synchronous read timeout - replica side */
#define CONFIG_REPL_SYNCIO_TIMEOUT 5

/* The default number of replication backlog blocks to trim per call. */
#define REPL_BACKLOG_TRIM_BLOCKS_PER_CALL 64

/* In order to quickly find the requested offset for PSYNC requests,
 * we index some nodes in the replication buffer linked list into a rax. */
#define REPL_BACKLOG_INDEX_PER_BLOCKS 64

/* List related stuff */
#define LIST_HEAD 0
#define LIST_TAIL 1
#define ZSET_MIN 0
#define ZSET_MAX 1

/* Sort operations */
#define SORT_OP_GET 0

/* Log levels */
#define LL_DEBUG 0
#define LL_VERBOSE 1
#define LL_NOTICE 2
#define LL_WARNING 3
#define LL_NOTHING 4
#define LL_RAW (1 << 10) /* Modifier to log without timestamp */

/* mm-set-conflict: the winner of an add and a remove of a set member that did not see each other */
#define MM_DEAD_NODE_TIMEOUT_MIN 10 /* The shortest mm-dead-node-timeout in seconds. */
#define MM_SET_CONFLICT_LWW 0      /* The newer clock wins. */
#define MM_SET_CONFLICT_ADD_WINS 1 /* An add that is newer than the newest add that the remove saw wins. */

/* Supervision options */
#define SUPERVISED_NONE 0
#define SUPERVISED_AUTODETECT 1
#define SUPERVISED_SYSTEMD 2
#define SUPERVISED_UPSTART 3


/* Append only defines */
#define REPL_MAX_WRITTEN_BEFORE_FSYNC (1024 * 1024 * 8) /* 8 MB */
#define AOF_FSYNC_NO 0
#define AOF_FSYNC_ALWAYS 1
#define AOF_FSYNC_EVERYSEC 2

enum {
    AOF_BIO_FLUSH_IDLE = 0,
    AOF_BIO_FLUSH_PENDING,
    AOF_BIO_FLUSH_DONE,
    AOF_BIO_FLUSH_ERR,
};

/* Replication diskless load defines */
#define REPL_DISKLESS_LOAD_DISABLED 0
#define REPL_DISKLESS_LOAD_WHEN_DB_EMPTY 1
#define REPL_DISKLESS_LOAD_SWAPDB 2
#define REPL_DISKLESS_LOAD_FLUSH_BEFORE_LOAD 3

/* TLS Client Authentication */
#define TLS_CLIENT_AUTH_NO 0
#define TLS_CLIENT_AUTH_YES 1
#define TLS_CLIENT_AUTH_OPTIONAL 2

/* TLS Client Certificate Authentication */
#define TLS_CLIENT_FIELD_OFF 0
#define TLS_CLIENT_FIELD_CN 1
#define TLS_CLIENT_FIELD_URI 2

/* Enable protected config/command */
#define PROTECTED_ACTION_ALLOWED_NO 0
#define PROTECTED_ACTION_ALLOWED_YES 1
#define PROTECTED_ACTION_ALLOWED_LOCAL 2

/* Sets operations codes */
#define SET_OP_UNION 0
#define SET_OP_DIFF 1
#define SET_OP_INTER 2

/* oom-score-adj defines */
#define OOM_SCORE_ADJ_NO 0
#define OOM_SCORE_RELATIVE 1
#define OOM_SCORE_ADJ_ABSOLUTE 2

/* Server maxmemory strategies. Instead of using just incremental number
 * for this defines, we use a set of flags so that testing for certain
 * properties common to multiple policies is faster. */
#define MAXMEMORY_FLAG_LRU (1 << 0)
#define MAXMEMORY_FLAG_LFU (1 << 1)
#define MAXMEMORY_FLAG_ALLKEYS (1 << 2)

#define MAXMEMORY_VOLATILE_LRU ((0 << 8) | MAXMEMORY_FLAG_LRU)
#define MAXMEMORY_VOLATILE_LFU ((1 << 8) | MAXMEMORY_FLAG_LFU)
#define MAXMEMORY_VOLATILE_TTL (2 << 8)
#define MAXMEMORY_VOLATILE_RANDOM (3 << 8)
#define MAXMEMORY_ALLKEYS_LRU ((4 << 8) | MAXMEMORY_FLAG_LRU | MAXMEMORY_FLAG_ALLKEYS)
#define MAXMEMORY_ALLKEYS_LFU ((5 << 8) | MAXMEMORY_FLAG_LFU | MAXMEMORY_FLAG_ALLKEYS)
#define MAXMEMORY_ALLKEYS_RANDOM ((6 << 8) | MAXMEMORY_FLAG_ALLKEYS)
#define MAXMEMORY_NO_EVICTION (7 << 8)

/* Units */
#define UNIT_SECONDS 0
#define UNIT_MILLISECONDS 1

/* SHUTDOWN flags */
#define SHUTDOWN_NOFLAGS 0         /* No flags. */
#define SHUTDOWN_SAVE (1 << 0)     /* Force SAVE on SHUTDOWN even if no save points are configured. */
#define SHUTDOWN_NOSAVE (1 << 1)   /* Don't SAVE on SHUTDOWN. */
#define SHUTDOWN_NOW (1 << 2)      /* Don't wait for replicas to catch up. */
#define SHUTDOWN_FORCE (1 << 3)    /* Don't let errors prevent shutdown. */
#define SHUTDOWN_SAFE (1 << 4)     /* Shutdown only when safe. */
#define SHUTDOWN_FAILOVER (1 << 5) /* Trigger failover when shutting down a primary. */

/* Command call flags, see call() function */
#define CMD_CALL_NONE 0
#define CMD_CALL_PROPAGATE_AOF (1 << 0)
#define CMD_CALL_PROPAGATE_REPL (1 << 1)
#define CMD_CALL_FROM_MODULE (1 << 2) /* From RM_Call */
#define CMD_CALL_PROPAGATE (CMD_CALL_PROPAGATE_AOF | CMD_CALL_PROPAGATE_REPL)
#define CMD_CALL_FULL (CMD_CALL_PROPAGATE)

/* Command propagation flags, see propagateNow() function */
#define PROPAGATE_NONE 0
#define PROPAGATE_AOF 1
#define PROPAGATE_REPL 2
#define PROPAGATE_MM_LOCAL 4    /* Multi-master: only to the replication stream of this node, as is (not to the peers, no RREPLAY). */
#define PROPAGATE_SLOT_EXPORT 8 /* Multi-master: only to the slot export jobs (a write of an RREPLAY frame, an MM expire or eviction delete). */

/* Actions pause types */
#define PAUSE_ACTION_CLIENT_WRITE (1 << 0)
#define PAUSE_ACTION_CLIENT_ALL (1 << 1) /* must be bigger than PAUSE_ACTION_CLIENT_WRITE */
#define PAUSE_ACTION_EXPIRE (1 << 2)
#define PAUSE_ACTION_EVICT (1 << 3)
#define PAUSE_ACTION_REPLICA (1 << 4) /* pause replica traffic */

/* Sets log format */
typedef enum {
    LOG_FORMAT_LEGACY = 0,
    LOG_FORMAT_LOGFMT,
    LOG_FORMAT_JSON
} log_format_type;

/* Sets log timestamp format */
typedef enum {
    LOG_TIMESTAMP_LEGACY = 0,
    LOG_TIMESTAMP_ISO8601,
    LOG_TIMESTAMP_MILLISECONDS
} log_timestamp_type;

typedef enum {
    RDB_VERSION_CHECK_STRICT = 0,
    RDB_VERSION_CHECK_RELAXED
} rdb_version_check_type;

typedef enum {
    RDB_COMPRESSION_NO = 0, /* Disable RDB compression. */
    RDB_COMPRESSION_YES,    /* Use the default compression algorithm. */
    RDB_COMPRESSION_LZF,    /* Pin legacy per-string LZF compression. */
    RDB_COMPRESSION_LZ4,    /* Pin whole-stream LZ4 compression. */
    RDB_COMPRESSION_ZSTD    /* Pin whole-stream Zstandard compression. */
} rdb_compression_mode;

typedef enum {
    REPL_COMPRESSION_NO = 0, /* Disable replication compression. */
    REPL_COMPRESSION_YES,    /* Use the default compression algorithm (currently LZ4). */
    REPL_COMPRESSION_LZ4,    /* Pin whole-stream LZ4 compression. */
    REPL_COMPRESSION_ZSTD    /* Pin whole-stream Zstandard compression. */
} repl_compression_mode;

#define REPL_COMPRESSION_CAPA_UNKNOWN -1

/* Structure representing a non-owning view of a buffer.
 * A stringRef struct does not manage the underlying memory, so its destruction
 * will not free the buffer. */
typedef struct stringRef {
    const char *buf; /* Pointer to the externalized buffer */
    size_t len;      /* Length of the buffer */
} stringRef;

/* common sets of actions to pause/unpause */
#define PAUSE_ACTIONS_CLIENT_WRITE_SET \
    (PAUSE_ACTION_CLIENT_WRITE | PAUSE_ACTION_EXPIRE | PAUSE_ACTION_EVICT | PAUSE_ACTION_REPLICA)
#define PAUSE_ACTIONS_CLIENT_ALL_SET \
    (PAUSE_ACTION_CLIENT_ALL | PAUSE_ACTION_EXPIRE | PAUSE_ACTION_EVICT | PAUSE_ACTION_REPLICA)

/* Client pause purposes. Each purpose has its own end time and pause type. */
typedef enum {
    PAUSE_BY_CLIENT_COMMAND = 0,
    PAUSE_DURING_SHUTDOWN,
    PAUSE_DURING_FAILOVER,
    PAUSE_DURING_SLOT_MIGRATION,
    NUM_PAUSE_PURPOSES /* This value is the number of purposes above. */
} pause_purpose;

typedef struct {
    uint32_t paused_actions; /* Bitmask of actions */
    mstime_t end;
} pause_event;

/* Ways that a clusters endpoint can be described */
typedef enum {
    CLUSTER_ENDPOINT_TYPE_IP = 0,          /* Show IP address */
    CLUSTER_ENDPOINT_TYPE_HOSTNAME,        /* Show hostname */
    CLUSTER_ENDPOINT_TYPE_UNKNOWN_ENDPOINT /* Show NULL or empty */
} cluster_endpoint_type;

/* Cluster persist config mode. */
typedef enum {
    CLUSTER_CONFIGFILE_SAVE_BEHAVIOR_SYNC = 0,    /* Perform a synchronous save, exit the process if it fails. */
    CLUSTER_CONFIGFILE_SAVE_BEHAVIOR_BEST_EFFORT, /* Save asynchronously via BIO thread on a "best-effort" basis, process will not exit if it fails. */
} cluster_persist_config_mode;

/* RDB write target type. */
typedef enum {
    RDB_WRITE_TARGET_NONE = 0,
    RDB_WRITE_TARGET_DISK = 1,  /* RDB is written to disk. */
    RDB_WRITE_TARGET_SOCKET = 2 /* RDB is written to replica socket. */
} rdbWriteTarget;

/* RDB bgsave type. */
typedef enum {
    RDB_BGSAVE_TYPE_NONE = 0,
    RDB_BGSAVE_TYPE_FORK = 1,    /* Fork-based bgsave. */
    RDB_BGSAVE_TYPE_FORKLESS = 2 /* Forkless bgsave. */
} rdbBgsaveType;

/* Policy for server.forkless_policy */
typedef enum {
    FORKLESS_POLICY_REQUIRE_FORK,   /* Always fork; never use forkless. */
    FORKLESS_POLICY_PREFER_FORKLESS /* Forkless, falling back to fork when it cannot be served. */
} forklessPolicy;

/* Replica failover policy for server.cluster_replica_no_failover. */
typedef enum {
    CLUSTER_REPLICA_NO_FAILOVER_NO = 0,   /* Allow automatic failover (default). */
    CLUSTER_REPLICA_NO_FAILOVER_YES,      /* Never start a failover; sets CLUSTER_NODE_NOFAILOVER. */
    CLUSTER_REPLICA_NO_FAILOVER_IF_EMPTY, /* Refuse automatic failover only while the replica is empty. */
} cluster_replica_no_failover_policy;

/* Keyspace changes notification classes. Every class is associated with a
 * character for configuration purposes. */
#define NOTIFY_KEYSPACE (1 << 0)   /* K */
#define NOTIFY_KEYEVENT (1 << 1)   /* E */
#define NOTIFY_GENERIC (1 << 2)    /* g */
#define NOTIFY_STRING (1 << 3)     /* $ */
#define NOTIFY_LIST (1 << 4)       /* l */
#define NOTIFY_SET (1 << 5)        /* s */
#define NOTIFY_HASH (1 << 6)       /* h */
#define NOTIFY_ZSET (1 << 7)       /* z */
#define NOTIFY_EXPIRED (1 << 8)    /* x */
#define NOTIFY_EVICTED (1 << 9)    /* e */
#define NOTIFY_STREAM (1 << 10)    /* t */
#define NOTIFY_KEY_MISS (1 << 11)  /* m (Note: This one is excluded from NOTIFY_ALL on purpose) */
#define NOTIFY_LOADED (1 << 12)    /* module only key space notification, indicate a key loaded from rdb */
#define NOTIFY_MODULE (1 << 13)    /* d, module key space notification */
#define NOTIFY_NEW (1 << 14)       /* n, new key notification */
#define NOTIFY_PATH_HASH (1 << 15) /* p */
#define NOTIFY_ALL                                                                                            \
    (NOTIFY_GENERIC | NOTIFY_STRING | NOTIFY_LIST | NOTIFY_SET | NOTIFY_HASH | NOTIFY_ZSET | NOTIFY_EXPIRED | \
     NOTIFY_EVICTED | NOTIFY_STREAM | NOTIFY_MODULE | NOTIFY_PATH_HASH) /* A flag */

/* Period in milliseconds between successive clusterCron() executions */
#define CLUSTER_CRON_PERIOD_MS 100

/* Using the following macro you can run code inside serverCron() with the
 * specified period, specified in milliseconds.
 * The actual resolution depends on server.hz. */
#define run_with_period(_ms_) if (((_ms_) <= 1000 / server.hz) || !(server.cronloops % ((_ms_) / (1000 / server.hz))))

/* We can print the stacktrace, so our assert is defined this way: */
#define serverAssertWithInfo(_c, _o, _e) \
    (likely(_e) ? (void)0 : (_serverAssertWithInfo(_c, _o, #_e, __FILE__, __LINE__), valkey_unreachable()))
#define serverAssert(_e) (likely(_e) ? (void)0 : (_serverAssert(#_e, __FILE__, __LINE__), valkey_unreachable()))
#define serverPanic(...) _serverPanic(__FILE__, __LINE__, __VA_ARGS__), valkey_unreachable()

/* The following macros provide a conditional assertion that is only executed
 * when the server config 'enable-debug-assert' is true. This is useful for adding
 * assertions that are too computationally expensive or risky to run in normal
 * operation, but are valuable for debugging or testing. */
#define debugServerAssert(...) (server.enable_debug_assert ? serverAssert(__VA_ARGS__) : (void)0)
#define debugServerAssertWithInfo(...) (server.enable_debug_assert ? serverAssertWithInfo(__VA_ARGS__) : (void)0)

/* latency histogram per command init settings */
#define LATENCY_HISTOGRAM_MIN_VALUE 1L          /* >= 1 nanosec */
#define LATENCY_HISTOGRAM_MAX_VALUE 1000000000L /* <= 1 secs */
#define LATENCY_HISTOGRAM_PRECISION 2           /* Maintain a value precision of 2 significant digits across LATENCY_HISTOGRAM_MIN_VALUE and                  \
                                                 * LATENCY_HISTOGRAM_MAX_VALUE range. Value quantization within the range will thus be no larger than 1/100th \
                                                 * (or 1%) of any value. The total size per histogram should sit around 40 KiB Bytes. */

/* Busy module flags, see busy_module_yield_flags */
#define BUSY_MODULE_YIELD_NONE (0)
#define BUSY_MODULE_YIELD_EVENTS (1 << 0)
#define BUSY_MODULE_YIELD_CLIENTS (1 << 1)

/* IO poll */
typedef enum {
    AE_IO_STATE_NONE,
    AE_IO_STATE_POLL,
    AE_IO_STATE_DONE
} AeIoState;

/*-----------------------------------------------------------------------------
 * Data types
 *----------------------------------------------------------------------------*/

/* Generic set command string object set flags */
#define ARGS_NO_FLAGS 0
#define ARGS_SET_NX (1 << 0)    /* Set if key not exists. */
#define ARGS_SET_XX (1 << 1)    /* Set if key exists. */
#define ARGS_EX (1 << 2)        /* Set if time in seconds is given */
#define ARGS_PX (1 << 3)        /* Set if time in ms in given */
#define ARGS_KEEPTTL (1 << 4)   /* Set and keep the ttl */
#define ARGS_SET_GET (1 << 5)   /* Set if want to get key before set */
#define ARGS_EXAT (1 << 6)      /* Set if timestamp in second is given */
#define ARGS_PXAT (1 << 7)      /* Set if timestamp in ms is given */
#define ARGS_PERSIST (1 << 8)   /* Set if we need to remove the ttl */
#define ARGS_SET_IFEQ (1 << 9)  /* Set if we need compare and set */
#define ARGS_ARGV3 (1 << 10)    /* Set if the value is at argv[3]; otherwise it's \
                                 * at argv[2]. */
#define ARGS_SET_FNX (1 << 11)  /* Set if key item not exists. */
#define ARGS_SET_FXX (1 << 12)  /* Set if key item exists. */
#define ARGS_SET_IFNE (1 << 13) /* Set only if values are not equal */
#define ARGS_BYINT (1 << 14)    /* Set if the value needs to be incremented by an integer. */
#define ARGS_BYFLOAT (1 << 15)  /* Set if the value needs to be incremented by a float. */
#define ARGS_LBOUND (1 << 16)   /* Set if lower bound is specified. */
#define ARGS_UBOUND (1 << 17)   /* Set if upper bound is specified. */
#define ARGS_SATURATE (1 << 18) /* Set if saturation is enabled. */
#define ARGS_ENX (1 << 19)      /* Set if expire only when no ttl exists. */

#define ARGS_SET_CONDITIONAL \
    (ARGS_SET_NX | ARGS_SET_XX | ARGS_SET_IFEQ | ARGS_SET_IFNE)

/* An Object, that is a type able to hold a string / list / set */

/* The actual Object */
#define OBJ_STRING 0 /* String object. */
#define OBJ_LIST 1   /* List object. */
#define OBJ_SET 2    /* Set object. */
#define OBJ_ZSET 3   /* Sorted set object. */
#define OBJ_HASH 4   /* Hash object. */

/* The "module" object type is a special one that signals that the object
 * is one directly managed by a module. In this case the value points
 * to a moduleValue struct, which contains the object value (which is only
 * handled by the module itself) and the ValkeyModuleType struct which lists
 * function pointers in order to serialize, deserialize, AOF-rewrite and
 * free the object.
 *
 * Inside the RDB file, module types are encoded as OBJ_MODULE followed
 * by a 64 bit module type ID, which has a 54 bits module-specific signature
 * in order to dispatch the loading to the right module, plus a 10 bits
 * encoding version. */
#define OBJ_MODULE 5    /* Module object. */
#define OBJ_STREAM 6    /* Stream object. */
#define OBJ_PATH_HASH 7 /* Path hash object. */
#define OBJ_TYPE_MAX 8  /* Maximum number of object types */

typedef struct ValkeyModuleType moduleType;

/* Macro to check if the client is in the middle of module based authentication. */
#define clientHasModuleAuthInProgress(c) (((c)->module_data && (c)->module_data->module_auth_ctx != NULL))

/* Objects encoding. Some kind of objects like Strings and Hashes can be
 * internally represented in multiple ways. The 'encoding' field of the object
 * is set to one of this fields for this object. */
#define OBJ_ENCODING_RAW 0        /* Raw representation */
#define OBJ_ENCODING_INT 1        /* Encoded as integer */
#define OBJ_ENCODING_HASHTABLE 2  /* Encoded as a hashtable */
#define OBJ_ENCODING_ZIPMAP 3     /* No longer used: old hash encoding. */
#define OBJ_ENCODING_LINKEDLIST 4 /* No longer used: old list encoding. */
#define OBJ_ENCODING_ZIPLIST 5    /* No longer used: old list/hash/zset encoding. */
#define OBJ_ENCODING_INTSET 6     /* Encoded as intset */
#define OBJ_ENCODING_BTREE 7      /* Encoded as B+tree (fbtree) */
#define OBJ_ENCODING_EMBSTR 8     /* Embedded sds string encoding */
#define OBJ_ENCODING_QUICKLIST 9  /* Encoded as linked list of listpacks */
#define OBJ_ENCODING_STREAM 10    /* Encoded as a radix tree of listpacks */
#define OBJ_ENCODING_LISTPACK 11  /* Encoded as a listpack */
#define OBJ_ENCODING_LISTPACK2 12 /* Encoded as a listpack with metadata tag */
#define OBJ_ENCODING_PATH_HASH 13 /* Path hash backed by a radix tree */

#define OBJ_REFCOUNT_BITS 29
#define OBJ_SHARED_REFCOUNT ((1 << OBJ_REFCOUNT_BITS) - 1) /* Global object never destroyed. */
#define OBJ_STATIC_REFCOUNT ((1 << OBJ_REFCOUNT_BITS) - 2) /* Object allocated in the stack. */
#define OBJ_FIRST_SPECIAL_REFCOUNT OBJ_STATIC_REFCOUNT

/* The serverObject struct is variable in size. It has several static fields that are always present,
 * followed by several optional variable-sized fields. The static fields are `type` through `refcount`
 * in the struct-defined order:
 *
 *    +------+----------+-----+-----------+-----------+-----------+----------+----
 *    | type | encoding | lru | hasexpire | hasembkey | hasembval | refcount | ...
 *    +------+----------+-----+-----------+-----------+-----------+----------+----
 *
 * The optional variable-sized embedded data has 2 possible layouts. If value is embedded (hasembval == 1)
 *  the `val_ptr` pointer is not used - instead the val data is embedded:
 *
 *    +------+----------+-----+------------+----------+--------+----------+-----------------+---------+------------+
 *    | type | encoding | lru | has* flags | refcount | expire | metadata | key_header_size | key sds | value data |
 *    +------+----------+-----+------------+----------+--------+----------+-----------------+---------+------------+
 *                                                      ^        ^          ^                 ^         ^
 *                                                      |        |          |                 |         |
 *                                                      |        |          |                 |         +--- present because hasembval == 1
 *                                                      |        |          |                 |
 *                                                      |        +----------+-----------------+--- present if hasembkey == 1
 *                                                      |
 *                                                      |
 *                                                      +--- present if hasexpire == 1
 *
 * Otherwise value is not embedded and we use the `val_ptr` pointer:
 *
 *    +------+----------+-----+------------+----------+---------+--------+----------+-----------------+---------+
 *    | type | encoding | lru | has* flags | refcount | val_ptr | expire | metadata | key_header_size | key sds |
 *    +------+----------+-----+------------+----------+---------+--------+----------+-----------------+---------+
 *                                                      ^         ^        ^          ^                 ^
 *                                                      |         |        |          |                 |
 *                                                      |         |        +----------+-----------------+--- present if hasembkey == 1
 *                                                      |         |
 *                                                      |         |
 *                                                      |         +--- present if hasexpire == 1
 *                                                      |
 *                                                      +--- present because hasembval == 0
 */

struct serverObject {
    unsigned type : 4;
    unsigned encoding : 4;
    unsigned lru : LRULFU_BITS;
    unsigned hasexpire : 1;
    unsigned hasembkey : 1;
    unsigned hasembval : 1;
    unsigned refcount : OBJ_REFCOUNT_BITS;
    void *val_ptr; /* Not always present. Use objectGetVal(obj) and
                    * objectSetVal(obj, val) instead. */
};
static_assert(sizeof(struct serverObject) <= 8 + sizeof(void *), "unexpected size - verify struct is packed correctly");

/* The string name for an object's type as listed above
 * Native types are checked against the OBJ_STRING, OBJ_LIST, OBJ_* defines,
 * and Module types have their registered name returned. */
char *getObjectTypeName(robj *);

/* Macro used to initialize an Object allocated on the stack.
 * Note that this macro is taken near the structure definition to make sure
 * we'll update it when the structure is changed, to avoid bugs like
 * bug #85 introduced exactly in this way. */
#define initStaticStringObject(_var, _ptr)   \
    do {                                     \
        _var.refcount = OBJ_STATIC_REFCOUNT; \
        _var.type = OBJ_STRING;              \
        _var.encoding = OBJ_ENCODING_RAW;    \
        _var.hasexpire = 0;                  \
        _var.hasembkey = 0;                  \
        _var.hasembval = 0;                  \
        _var.val_ptr = _ptr;                 \
    } while (0)

struct evictionPoolEntry; /* Defined in evict.c */

typedef struct payloadHeader payloadHeader; /* Defined in networking.c */

typedef struct ClientReplyBlockFlags {
    uint8_t buf_encoded : 1; /* True if reply block buf content is encoded (e.g. for copy avoidance) */
    uint8_t reserved : 7;
} ClientReplyBlockFlags;

/* This structure is used in order to represent the output buffer of a client,
 * which is actually a linked list of blocks like that, that is: client->reply. */
typedef struct clientReplyBlock {
    size_t size, used;
    payloadHeader *last_header; /* points to a last header in an encoded buffer */
    ClientReplyBlockFlags flag;
    char buf[];
} clientReplyBlock;

/* Replication buffer blocks is the list of replBufBlock.
 *
 * +--------------+       +--------------+       +--------------+
 * | refcount = 1 |  ...  | refcount = 0 |  ...  | refcount = 2 |
 * +--------------+       +--------------+       +--------------+
 *      |                                            /       \
 *      |                                           /         \
 *      |                                          /           \
 *  Repl Backlog                               Replica_A    Replica_B
 *
 * Each replica or replication backlog increments only the refcount of the
 * 'ref_repl_buf_node' which it points to. So when replica walks to the next
 * node, it should first increase the next node's refcount, and when we trim
 * the replication buffer nodes, we remove node always from the head node which
 * refcount is 0. If the refcount of the head node is not 0, we must stop
 * trimming and never iterate the next node. */

/* Similar with 'clientReplyBlock', it is used for shared buffers between
 * all replica clients and replication backlog. */
typedef struct replBufBlock {
    int refcount;          /* Number of replicas or repl backlog using. */
    long long id;          /* The unique incremental number. */
    long long repl_offset; /* Start replication offset of the block. */
    size_t size, used;
    char buf[];
} replBufBlock;

/* Database representation. There are multiple databases identified
 * by integers from 0 (the default database) up to the max configured
 * database. The database number is the 'id' field in the structure. */
typedef struct serverDb {
    kvstore *keys;                        /* The keyspace for this DB */
    kvstore *expires;                     /* Timeout of keys with a timeout set */
    kvstore *keys_with_volatile_items;    /* Keys with volatile items */
    dict *blocking_keys;                  /* Keys with clients waiting for data (BLPOP)*/
    dict *blocking_keys_unblock_on_nokey; /* Keys with clients waiting for
                                           * data, and should be unblocked if key is deleted (XREADEDGROUP).
                                           * This is a subset of blocking_keys*/
    dict *ready_keys;                     /* Blocked keys that received a PUSH */
    dict *watched_keys;                   /* WATCHED keys for MULTI/EXEC CAS */
    int id;                               /* Database ID */
    struct {
        long long avg_ttl;    /* Average TTL, just for stats */
        unsigned long cursor; /* Cursor of the active expire cycle. */
    } expiry[ACTIVE_EXPIRY_TYPE_COUNT];

    /* fields related to dirty key tracking
     * for consistent writes with reply-blocking */
    hashtable *uncommitted_keys; /* Map of dirty keys to the offset that must be durably committed */
    long long dirty_repl_offset; /* Replication offset for a dirty DB */
} serverDb;

/* forward declaration for functions ctx */
typedef struct functionsLibCtx functionsLibCtx;

/* Holding object that need to be populated during
 * rdb loading. On loading end it is possible to decide
 * whether not to set those objects on their rightful place.
 * For example: dbarray need to be set as main database on
 *              successful loading and dropped on failure. */
typedef struct rdbLoadingCtx {
    serverDb **dbarray;
    functionsLibCtx *functions_lib_ctx;
    client *update_client; /* Fake client for executing inline replication commands during RDB load. */
} rdbLoadingCtx;

typedef sds (*rdbAuxFieldEncoder)(int flags);
typedef int (*rdbAuxFieldDecoder)(int flags, sds s);

/* Client MULTI/EXEC state */
typedef struct multiCmd {
    robj **argv;
    int argv_len;
    int argc;
    struct serverCommand *cmd;
    int slot;
} multiCmd;

typedef struct multiState {
    multiCmd *commands;             /* Array of MULTI commands */
    int count;                      /* Total number of MULTI commands */
    int cmd_flags;                  /* The accumulated command flags OR-ed together.
                                       So if at least a command has a given flag, it
                                       will be set in this field. */
    int cmd_inv_flags;              /* Same as cmd_flags, OR-ing the ~flags. so that it
                                       is possible to know if all the commands have a
                                       certain flag. */
    size_t argv_len_sums;           /* mem used by all commands arguments */
    int alloc_count;                /* total number of multiCmd struct memory reserved. */
    list watched_keys;              /* List of watchedKey for iteration and cleanup. */
    size_t watched_keys_mem;        /* Memory used by watched key robj objects. */
    hashtable **watched_keys_by_db; /* Per-db hashtable for O(1) watched key lookup.
                                       Array of size server.dbnum, lazily allocated.
                                       Each hashtable stores watchedKey* directly. */
    int transaction_db_id;          /* Currently SELECTed DB id in transaction context */
} multiState;

/* This structure holds the blocking operation state for a client.
 * The fields used depend on client->bstate.btype. */
typedef struct blockingState {
    /* Generic fields. */
    blocking_type btype;  /* Type of blocking op if CLIENT_BLOCKED. */
    mstime_t timeout;     /* Blocking operation timeout. If UNIX current time
                           * is > timeout then the operation timed out. */
    int unblock_on_nokey; /* Whether to unblock the client when at least one of the keys
                             is deleted or does not exist anymore */
    union {
        listNode *client_waiting_acks_list_node; /* list node in server.clients_waiting_acks list. */
        listNode *postponed_list_node;           /* list node in server.postponed_clients */
        listNode *generic_blocked_list_node;     /* generic placeholder for blocked clients utility lists.
                                                    Since a client cannot be blocked multiple times, we can assume
                                                    it will be held in only one extra utility list, so it is ok to maintain
                                                    a union of these listNode references. */
    };

    /* BLOCKED_LIST, BLOCKED_ZSET and BLOCKED_STREAM or any other Keys related blocking */
    dict *keys; /* The keys we are blocked on */

    /* BLOCKED_WAIT */
    int numreplicas;      /* Number of replicas we are waiting for ACK. */
    int numlocal;         /* Indication if WAITAOF is waiting for local fsync. */
    long long reploffset; /* Replication offset to reach. */

    /* BLOCKED_MODULE */
    void *module_blocked_handle; /* ValkeyModuleBlockedClient structure.
                                    which is opaque for the Redis core, only
                                    handled in module.c. */

    void *async_rm_call_handle; /* ValkeyModuleAsyncRMCallPromise structure.
                                   which is opaque for the Redis core, only
                                   handled in module.c. */

    /* BLOCKED_MMOWNER */
    void *mm_owner_req; /* The forwarded request (mm_owner.c). */
} blockingState;

/* The following structure represents a node in the server.ready_keys list,
 * where we accumulate all the keys that had clients blocked with a blocking
 * operation such as B[LR]POP, but received new data in the context of the
 * last executed command.
 *
 * After the execution of every command or script, we iterate over this list to check
 * if as a result we should serve data to clients blocked, unblocking them.
 * Note that server.ready_keys will not have duplicates as there dictionary
 * also called ready_keys in every structure representing a database,
 * where we make sure to remember if a given key was already added in the
 * server.ready_keys list. */
typedef struct readyList {
    serverDb *db;
    robj *key;
} readyList;

/* This structure represents a user. This is useful for ACLs, the
 * user is associated to the connection after the connection is authenticated.
 * If there is no associated user, the connection uses the default user. */
#define USER_COMMAND_BITS_COUNT 1024 /* The total number of command bits     \
                                       in the user structure. The last valid \
                                       command ID we can set in the user     \
                                       is USER_COMMAND_BITS_COUNT-1. */
#define USER_FLAG_ENABLED (1 << 0)   /* The user is active. */
#define USER_FLAG_DISABLED (1 << 1)  /* The user is disabled. */
#define USER_FLAG_NOPASS (1 << 2)    /* The user requires no password, any   \
                                        provided password will work. For the \
                                        default user, this also means that   \
                                        no AUTH is needed, and every         \
                                        connection is immediately            \
                                        authenticated. */
#define USER_FLAG_ROLE (1 << 3)      /* This user entry represents a role, \
                                        not a regular user. Stored in the  \
                                        Roles rax instead of Users. */

#define SELECTOR_FLAG_ROOT (1 << 0)        /* This is the root user permission \
                                            * selector. */
#define SELECTOR_FLAG_ALLKEYS (1 << 1)     /* The user can mention any key. */
#define SELECTOR_FLAG_ALLCOMMANDS (1 << 2) /* The user can run all commands. */
#define SELECTOR_FLAG_ALLCHANNELS (1 << 3) /* The user can mention any Pub/Sub \
                                              channel. */
#define SELECTOR_FLAG_ALLDBS (1 << 4)      /* Allow all databases */


typedef struct user {
    sds name;         /* The username as an SDS string. */
    uint32_t flags;   /* See USER_FLAG_* */
    list *passwords;  /* A list of SDS valid passwords for this user (NULL for roles). */
    list *selectors;  /* A list of selectors this user validates commands
                         against. This list will always contain at least
                         one selector for backwards compatibility. */
    list *roles;      /* For users: the roles held by the user, kept in the
                         order they were assigned. Elements are `user *`
                         pointers owned by the Roles rax (NULL for roles). */
    dict *members;    /* For roles: the users holding this role, keyed by their
                         `user *` pointer (NULL for users). */
    robj *acl_string; /* cached string represent of ACLs */
} user;

/* With multiplexing we need to take per-client state.
 * Clients are taken in a linked list. */

#define CLIENT_ID_AOF (UINT64_MAX)                 /* Reserved ID for the AOF client. If you   \
                                                      need more reserved IDs use UINT64_MAX-1, \
                                                      -2, ... and so forth. */
#define CLIENT_ID_CACHED_RESPONSE (UINT64_MAX - 1) /* Client for cached response, see createCachedResponseClient. */

/* Replication backlog is not a separate memory, it just is one consumer of
 * the global replication buffer. This structure records the reference of
 * replication buffers. Since the replication buffer block list may be very long,
 * it would cost much time to search replication offset on partial resync, so
 * we use one rax tree to index some blocks every REPL_BACKLOG_INDEX_PER_BLOCKS
 * to make searching offset from replication buffer blocks list faster. */
typedef struct replBacklog {
    listNode *ref_repl_buf_node; /* Referenced node of replication buffer blocks,
                                  * see the definition of replBufBlock. */
    size_t unindexed_count;      /* The count from last creating index block. */
    rax *blocks_index;           /* The index of recorded blocks of replication
                                  * buffer for quickly searching replication
                                  * offset on partial resynchronization. */
    long long histlen;           /* Backlog actual data length */
    long long offset;            /* Replication "primary offset" of first
                                  * byte in the replication backlog buffer.*/
} replBacklog;

typedef struct replDataBuf {
    list *blocks; /* List of replDataBufBlock */
    size_t mem;   /* Total allocated memory including buffer metadata and list nodes */
    size_t len;   /* Total replication data bytes pending processing */
    size_t peak;  /* Peak value of len during buffer lifetime */
} replDataBuf;

typedef struct {
    list *clients;
    size_t mem_usage_sum;
} clientMemUsageBucket;

#ifdef LOG_REQ_RES
/* Structure used to log client's requests and their
 * responses (see logreqres.c) */
typedef struct {
    /* General */
    int argv_logged; /* 1 if the command was logged */
    /* Vars for log buffer */
    unsigned char *buf; /* Buffer holding the data (request and response) */
    size_t used;
    size_t capacity;
    /* Vars for offsets within the client's reply */
    struct {
        /* General */
        int saved; /* 1 if we already saved the offset (first time we call addReply*) */
        /* Offset within the static reply buffer */
        size_t bufpos;
        /* Offset within the reply block list */
        struct {
            int index;
            size_t used;
        } last_node;
    } offset;
} clientReqResInfo;
#endif

typedef enum {
    CLIENT_IDLE = 0,        /* Initial state: client is idle. */
    CLIENT_PENDING_IO = 1,  /* Main-thread sets this state when client is sent to IO-thread for read/write. */
    CLIENT_COMPLETED_IO = 2 /* IO-thread sets this state after completing IO operation. */
} clientIOState;

typedef struct ClientFlags {
    uint64_t primary : 1;                  /* This client is a primary */
    uint64_t replica : 1;                  /* This client is a replica */
    uint64_t monitor : 1;                  /* This client is a replica monitor, see MONITOR */
    uint64_t multi : 1;                    /* This client is in a MULTI context */
    uint64_t blocked : 1;                  /* The client is waiting in a blocking operation */
    uint64_t dirty_cas : 1;                /* Watched keys modified. EXEC will fail. */
    uint64_t close_after_reply : 1;        /* Close after writing entire reply. */
    uint64_t unblocked : 1;                /* This client was unblocked and is stored in server.unblocked_clients */
    uint64_t script : 1;                   /* This is a non connected client used by Lua */
    uint64_t asking : 1;                   /* Client issued the ASKING command */
    uint64_t close_asap : 1;               /* Close this client ASAP */
    uint64_t unix_socket : 1;              /* Client connected via Unix domain socket */
    uint64_t dirty_exec : 1;               /* EXEC will fail for errors while queueing */
    uint64_t primary_force_reply : 1;      /* Queue replies even if is primary */
    uint64_t force_aof : 1;                /* Force AOF propagation of current cmd. */
    uint64_t force_repl : 1;               /* Force replication of current cmd. */
    uint64_t pre_psync : 1;                /* Instance don't understand PSYNC. */
    uint64_t readonly : 1;                 /* Cluster client is in read-only state. */
    uint64_t pubsub : 1;                   /* Client is in Pub/Sub mode. */
    uint64_t prevent_aof_prop : 1;         /* Don't propagate to AOF. */
    uint64_t prevent_repl_prop : 1;        /* Don't propagate to replicas. */
    uint64_t prevent_prop : 1;             /* Don't propagate to AOF or replicas. */
    uint64_t pending_write : 1;            /* Client has output to send but a write handler is yet not installed. */
    uint64_t pending_read : 1;             /* Client has output to send but a write handler is yet not installed. */
    uint64_t buf_encoded : 1;              /* True if c->buf content is encoded (e.g. for copy avoidance) */
    uint64_t reply_off : 1;                /* Don't send replies to client. */
    uint64_t reply_skip_next : 1;          /* Set CLIENT_REPLY_SKIP for next cmd */
    uint64_t reply_skip : 1;               /* Don't send just this reply. */
    uint64_t lua_debug : 1;                /* Run EVAL in debug mode. */
    uint64_t lua_debug_sync : 1;           /* EVAL debugging without fork() */
    uint64_t module : 1;                   /* Non connected client used by some module. */
    uint64_t protected : 1;                /* Client should not be freed for now. */
    uint64_t executing_command : 1;        /* Indicates that the client is currently in the process of handling a command. */
    uint64_t pending_command : 1;          /* Indicates the client has a fully parsed command ready for execution. */
    uint64_t tracking : 1;                 /* Client enabled keys tracking in order to perform client side caching. */
    uint64_t tracking_broken_redir : 1;    /* Target client is invalid. */
    uint64_t tracking_bcast : 1;           /* Tracking in BCAST mode. */
    uint64_t tracking_optin : 1;           /* Tracking in opt-in mode. */
    uint64_t tracking_optout : 1;          /* Tracking in opt-out mode. */
    uint64_t tracking_caching : 1;         /* CACHING yes/no was given, depending on optin/optout mode. */
    uint64_t tracking_noloop : 1;          /* Don't send invalidation messages about writes performed by myself. */
    uint64_t in_to_table : 1;              /* This client is in the timeout table. */
    uint64_t protocol_error : 1;           /* Protocol error chatting with it. */
    uint64_t close_after_command : 1;      /* Close after executing commands and writing entire reply. */
    uint64_t deny_blocking : 1;            /* Indicate that the client should not be blocked. */
    uint64_t repl_rdbonly : 1;             /* This client is a replica that only wants RDB without replication buffer. */
    uint64_t no_evict : 1;                 /* This client is protected against client memory eviction. */
    uint64_t mm_forward_link : 1;          /* Multi-master: the client of a forward link of this node (replicationMMClientIsLink()). */
    uint64_t allow_oom : 1;                /* Client used by RM_Call is allowed to fully execute scripts even when in OOM */
    uint64_t no_touch : 1;                 /* This client will not touch LFU/LRU stats. */
    uint64_t pushing : 1;                  /* This client is pushing notifications. */
    uint64_t module_auth_has_result : 1;   /* Indicates a client in the middle of module based auth had been authenticated
                                              from the Module. */
    uint64_t module_prevent_aof_prop : 1;  /* Module client do not want to propagate to AOF */
    uint64_t module_prevent_repl_prop : 1; /* Module client do not want to propagate to replica */
    uint64_t reexecuting_command : 1;      /* The client is re-executing the command. */
    uint64_t processing_command : 1;       /* The client is inside processCommandAndResetClient(). */
    uint64_t replication_done : 1;         /* Indicate that replication has been done on the client */
    uint64_t skip_stream_proxy : 1;        /* Skip one propagation from primary stream to downstream replicas. */
    uint64_t authenticated : 1;            /* Indicate a client has successfully authenticated */
    uint64_t ever_authenticated : 1;       /* Indicate a client was ever successfully authenticated during it's lifetime */
    uint64_t protected_rdb_channel : 1;    /* Dual channel replication sync: Protects the RDB client from premature \
                                            * release during full sync. This flag is used to ensure that the RDB client, which \
                                            * references the first replication data block required by the replica, is not \
                                            * released prematurely. Protecting the client is crucial for prevention of \
                                            * synchronization failures: \
                                            * If the RDB client is released before the replica initiates PSYNC, the primary \
                                            * will reduce the reference count (o->refcount) of the block needed by the replica.
                                            * \
                                            * This could potentially lead to the removal of the required data block, resulting \
                                            * in synchronization failures. Such failures could occur even in scenarios where \
                                            * the replica only needs an additional 4KB beyond the minimum size of the
                                            * repl_backlog.
                                            * By using this flag, we ensure that the RDB client remains intact until the replica
                                            * \ has successfully initiated PSYNC. */
    uint64_t repl_rdb_channel : 1;         /* Dual channel replication sync: track a connection which is used for rdb snapshot */
    uint64_t dont_cache_primary : 1;       /* In some cases we don't want to cache the primary. For example, the replica
                                            * knows that it does not need the cache and required a full sync. With this
                                            * flag, we won't cache the primary in freeClient. */
    uint64_t fake : 1;                     /* This is a fake client without a real connection. */
    uint64_t import_source : 1;            /* This client is importing data to server and can visit expired key. */
    uint64_t buffered_reply : 1;           /* Indicates the reply for the current command was buffered, either in client::reply
                                              or client::buf. */
    uint64_t keyspace_notified : 1;        /* Indicates that a keyspace notification was triggered during the execution of the
                                              current command. */
    uint64_t argv_borrowed : 1;            /* The argv array and its elements are borrowed from the caller (VM_CallArgv) and must not be freed. */
    uint64_t throttled : 1;                /* Currently queued in a throttler */
    uint64_t throttle_checked : 1;         /* Already passed throttle check for this command */
    uint64_t throttle_multi : 1;           /* Matches multiple throttlers */
    uint64_t priority_source : 1;          /* Client connection originated from priority-subnets */
    uint64_t forkless_managed : 1;         /* Client is owned by forkless save. Written only on the
                                            * main thread. The save thread only reads it */
    uint64_t mm_owner_proxy : 1;           /* A link that forwards writes of owned keys (REPLCONF mm-owner-proxy). */
    uint64_t mm_writer : 1;                /* READWRITE on a cluster replica with multi-master-cluster-replica-writes. */
} ClientFlags;
/* Ensure ClientFlags never silently grows beyond two uint64_t words.
 * If this fires, move a flag to a separate field or widen the limit. */
static_assert(sizeof(ClientFlags) <= sizeof(uint64_t) * 2,
              "ClientFlags exceeds 128 bits; add a new word or remove a flag");

typedef struct ClientPubSubData {
    hashtable *pubsub_channels;      /* channels a client is interested in (SUBSCRIBE) */
    hashtable *pubsub_patterns;      /* patterns a client is interested in (PSUBSCRIBE) */
    hashtable *pubsubshard_channels; /* shard level channels a client is interested in (SSUBSCRIBE) */
    size_t pubsub_object_mem;        /* Memory used by channel/pattern name robj objects. */
    /* If this client is in tracking mode and this field is non zero,
     * invalidation messages for keys fetched by this client will be sent to
     * the specified client ID. */
    uint64_t client_tracking_redirection;
    rax *client_tracking_prefixes; /* A dictionary of prefixes we are already
                                      subscribed to in BCAST mode, in the
                                      context of client side caching. */
} ClientPubSubData;

/* Max decoded bytes processed before yielding to the event loop. This is
 * shared by steady-state and dual-channel replication paths. */
#define REPL_DECODE_EVENT_BUDGET (1024 * 1024)

/* Bound compression work and staging memory for one write dispatch. */
#define REPL_COMPRESSION_BATCH_SIZE (1024 * 1024)

/* Primary-side compression state for one replica link. */
typedef struct replicaCompressionState {
    streamCompressor compressor;     /* Codec state retained across replication write batches. */
    bool envelope_written;           /* The VCS envelope is emitted once per link. */
    sds out_buf;                     /* Compressed bytes waiting for the socket. */
    size_t out_buf_pos;              /* Next byte to send from out_buf. */
    size_t batch_uncompressed_bytes; /* Backlog bytes represented by out_buf. */
    size_t batch_stream_bytes;       /* Multi-master: the stream bytes of out_buf with mm-skip markers, or 0. */
    size_t frame_uncompressed_bytes; /* Raw bytes accumulated in the current codec frame. */
    size_t frame_max_bytes;          /* Close a frame at this raw-byte threshold, or 0 to keep it open. */
    long long compressed_bytes;      /* Completed batches, for INFO replication. */
    long long uncompressed_bytes;    /* Completed batches, for INFO replication. */
} replicaCompressionState;

/* Multi-master: the reason of a merge ask of a peer (REPLCONF mm-ask-reason before mm-repair-request or REPLICAOF,
 * mm-first-contact or mm-repair on its forward link). NONE: a peer of an older version, which gives no reason. */
#define MM_ASK_NONE 0
#define MM_ASK_FIRST_CONTACT 1
#define MM_ASK_LOST_FRAMES 2
#define MM_ASK_RESTART 3
#define MM_ASK_PUSH 4

/* Multi-master flow control: the state of one link of this node to a peer (replicationMMFlowCron()). */
typedef struct mmFlowSource {
    int state;            /* 0: below the high marks, 1: above a mark (the mesh holds its writes), 2: no progress (ignored) */
    int by_time;          /* 1 if the link went above the apply lag mark, 0 if above the size mark. */
    long long done;       /* Units with ACK (frames, or bytes of the stream) at the last progress. */
    long long progress;   /* The last time (ms) that a unit got its ACK, or that the link had no units. */
    int peer;             /* A replica: 1 if it is a multi-master peer (set each MM_FLOW_CHECK_MS). */
    long long lag_ms;     /* The apply lag of the link at the last check, in ms. */
    int acked;            /* A replica: 1 after its first REPLCONF ACK while online (its apply lag counts after it). */
    int linked;           /* A replica: 1 if a forward link of its origin to this node connected (it is a peer). */
    int link_checked;     /* A replica: 1 after the first check for a forward link of its origin (or a mark). */
    long long ack_us;     /* Time (us) of the last ACK. */
    long long start_us;   /* Time (us) of the first ACK after the link had no units without ACK. */
    long long lat_min_us; /* The lowest time (us) from the send of a unit to its ACK: the round trip of the link. */
    long long lat_at_us;  /* Time (us) of lat_min_us. */
    long long busy_us;    /* Time (us) in the current rate window that the peer used for units of this link. */
    long long busy_done;  /* Units with ACK in that time. */
    double rate;          /* Units that the peer applies in each ms, 0 if not known. */
    long long rate_us;    /* Time (us) of the last ACK that counted in a rate window (the last sample of the rate). */
    long long load_until; /* A forward link: time (ms) to which its upstream loads its data (a load notice), 0: no load. */
    long long ignored_at; /* Time (ms) at which the link went to state 2. */
    int guard;            /* 1 while the link is near the limit that closes it, and holds the writes (mmFlowGuard()). */
    long long heard;      /* Time (ms) of the last sign of the peer on this link: an ACK or a reply line. */
    int cu_state;         /* Catch-up: 0 a link that came back and was not checked yet, 1 in catch-up, 2 not in catch-up. */
    int cu_hold;          /* 1 while the link in catch-up holds the writes: its new units pass half of its units with ACK. */
    int cu_above;         /* 1 from the time the link reached a mark to the time it is below half of each mark. */
    long long cu_end;     /* The end of the units of the link (frames queued, or the stream offset) at the start of the catch-up. */
    long long own;        /* The end of the own units of the link: own frames queued, or bytes of own writes in the stream. */
    long long cu_own;     /* own at the start of the catch-up. */
    long long cu_done;    /* The units with ACK of the link at the start of the catch-up. */
} mmFlowSource;

typedef struct ClientReplicationData {
    int repl_state;                          /* Replication state if this is a replica. */
    int repl_start_cmd_stream_on_ack;        /* Install replica write handler on first ACK. */
    int repldbfd;                            /* Replication DB file descriptor. */
    off_t repldboff;                         /* Replication DB file offset. */
    off_t repldbsize;                        /* Replication DB file size. */
    sds replpreamble;                        /* Replication DB preamble. */
    struct mmSyncFile *mm_sync_file;         /* The growing file of the full sync of this replica (mm_sync_file.c), or NULL. */
    int mm_sync_before_merge;                /* 1 if a merge with changes ended the history of the RDB that this replica gets: no stream after it. */
    size_t mm_sync_file_refused;             /* The length of the last write from it that the link did not take, or 0. */
    long long read_reploff;                  /* Read replication offset if this is a primary. */
    long long reploff;                       /* Applied replication offset if this is a primary. */
    long long repl_applied;                  /* Applied replication data count in querybuf, if this is a replica. */
    int repl_applied_dbid;                   /* DB selected at repl_applied in the stream, if this is a slot import. */
    long long repl_ack_off;                  /* Replication ack offset, if this is a replica. */
    long long repl_aof_off;                  /* Replication AOF fsync ack offset, if this is a replica. */
    long long repl_ack_time;                 /* Replication ack time, if this is a replica. */
    long long repl_last_partial_write;       /* The last time the server did a partial write from the RDB child pipe to this
                                                replica  */
    long long psync_initial_offset;          /* FULLRESYNC reply offset other replicas
                                                copying this replica output buffer
                                                should use. */
    char replid[CONFIG_RUN_ID_SIZE + 1];     /* primary replication ID (if primary). */
    int replica_listening_port;              /* As configured with: REPLCONF listening-port */
    char *replica_addr;                      /* Optionally given by REPLCONF ip-address */
    sds replica_uuid;                        /* Optionally given by REPLCONF uuid */
    sds mm_merge_cover;                      /* PSYNC MM-COVER: the cover of each origin of the replica, for a filtered RDB. */
    sds mm_merge_origin;                     /* REPLCONF mm-merge: the origin ID of the node of a merge session. */
    unsigned long long mm_moved_id;          /* REPLCONF mm-moved: the next frame with this replay id was moved from another node. */
    int mm_ask_reason;                       /* REPLCONF mm-ask-reason: the reason of the next merge ask on this forward link (MM_ASK_*). */
    int mm_writer;                           /* REPLCONF mm-writer: 1 for a writer replica of this cluster, 2 for a writer replica of this node. */
    long long mm_writer_state_ms;            /* REPLCONF ACK MM-WRITER on a replica link: mstime() of the last report, 0 if none. */
    int mm_writer_state_mode;                /* REPLCONF ACK MM-WRITER: 1 if the writer mode of the replica is on. */
    unsigned long long mm_writer_state_pending; /* REPLCONF ACK MM-WRITER: the writer frames of the replica without an ACK. */
    int mm_elems;                               /* REPLCONF ACK MM-ELEMS on a replica link: 1 if the replica knows MVCCSTATE ELEMS, -1 if not, 0 before its first ACK. */
    int mm_keeps;                               /* REPLCONF ACK MM-KEPT or capa mm-kept: the replica keeps its list states while multi-master is off on its primary. */
    int mm_merged;                              /* REPLCONF ACK MM-MERGED or capa mm-merged: 1 if the replica applies MVCCSTATE MERGED, -1 if not, 0 if not known. */
    unsigned long long mm_boot;              /* REPLCONF mm-boot: the first replay id of the process of the origin of this link. */
    unsigned long long mm_from;              /* REPLCONF mm-from: the first replay id of the origin of this link from which the link carries all its frames. */
    int mm_boot_known;                       /* 1 if this node had the progress of the process of REPLCONF mm-boot before this link (an earlier link of it). */
    uint64_t mm_data_from;                   /* REPLCONF mm-data-from: each frame of the origin of this link with a higher clock is on this link or applied. */
    int mm_data_from_set;                    /* 1 after REPLCONF mm-data-from on this link. */
    uint64_t mm_own_from;                    /* Cluster mode: each own write of the origin of this link with a higher clock got a frame, and no such frame was lost (REPLCONF mm-own-from). */
    int mm_own_from_set;
    int mm_data_from_fresh;                  /* 1 if the data-from clock of this link counts the frames that this process applied (mm-data-fresh). */
    dict *mm_data_tags;                      /* The process tag of each origin of the sender of this link (REPLCONF mm-data-tags, PSYNC MM-DATA-TAGS). */
    uint64_t mm_lost_from;                   /* PSYNC MM-DATA-TAGS: the replica can lack its own writes mm_lost_from+1..mm_lost_to (mmAwayOwnLost() there). */
    uint64_t mm_lost_to;                     /* 0: it lacks none. */
    char mm_lost_origin[CONFIG_RUN_ID_SIZE]; /* The origin ID of the replica in that entry. */
    uint64_t mm_data_tag_gen;                /* The gen of the own tag that this forward link of an origin told last, 0 if none. */
    int mm_data_tag_seen;                    /* 1 if this forward link of an origin told the tag of its process (REPLCONF mm-data-tag, mmDataTagLinkEnsure()). */
    list *mm_held_replies;                   /* Peer link: the ACKs that wait for their frames to apply, in order. */
    long long mm_ref_wait_ms;                /* Peer link: monotonic time (ms) when its reference frame started to wait, 0 if none. */
    uint64_t mm_ahead_clock;                 /* Peer or primary link: the clock of its frame on hold because of mm-max-clock-ahead, 0 if none. */
    long long mm_ahead_told_ms;              /* Peer link: monotonic time (ms) of the last +MMCLOCKAHEAD. */
    long long mm_ahead_log_ms;               /* Peer or primary link: monotonic time (ms) of the last log line of a hold. */
    long long mm_ahead_ok_ms;                /* Peer link: monotonic time (ms) of the last clock heartbeat that was not on hold. */
    char mm_ref_via[CONFIG_RUN_ID_SIZE + 1]; /* Peer link: the origin ID of the primary sent with +MMREFVIA, empty if none. */
    unsigned long long mm_input_seen;        /* Peer link: net_input_bytes at the last reachability check of its peer. */
    time_t mm_input_at;                      /* Peer link: Unix time when that check saw new input, 0 if never. */
    uint64_t mm_ref_via_primary;             /* Peer link: the client ID of the primary link when +MMREFVIA was sent. */
    int mm_relays;                           /* Peer link in cluster mode: 1 if its last frame went on to a peer cluster (a relayed
                                                frame or a frame of a writer replica). */
    int replica_version;                     /* Version on the form 0xMMmmpp. */
    int replica_capa;                        /* Replica capabilities: REPLICA_CAPA_* bitwise OR. */
    _Atomic(int) forkless_pending_close;     /* Main thread asks the forkless save to hand this replica
                                              * back for closing. Atomic (relaxed) since both threads access it without a lock. */
    short replica_req;                       /* Replica requirements: REPLICA_REQ_* */
    uint64_t associated_rdb_client_id;       /* The client id of this replica's rdb connection */
    time_t rdb_client_disconnect_time;       /* Time of the first freeClient call on this client. Used for delaying free. */
    listNode *ref_repl_buf_node;             /* Referenced node of replication buffer blocks,
                                               see the definition of replBufBlock. */
    size_t ref_block_pos;                    /* Access position of referenced buffer block,
                                               i.e. the next offset to send. */
    sds replica_nodeid;                      /* Node id in cluster mode. */

    replicaCompressionState *repl_compression;      /* Primary-side compression state for this link, or NULL for plaintext. */
    mmFlowSource mm_flow;                           /* Multi-master flow control: the lag of this replica (a peer). */
    long long mm_write_end;                         /* Multi-master: the stream offset at the end of the bytes that the
                                                       last write to the socket tried to send. */
    char mm_peer[CONFIG_RUN_ID_SIZE + 1];           /* The origin ID of a multi-master node that opened this link (replconfNotePeer()), or empty. */
    unsigned long long mm_skip_boot;                /* Replica: REPLCONF mm-echo-skip, the first replay id of its process. The
                                                       stream leaves out its own frames from this id on. 0: full stream. */
    struct mmSkipPlan *mm_skip_plan;                /* Replica with mm_skip_boot: the next write, stream bytes and markers. */
    sds mm_skip_out;                                /* Replica with mm_skip_boot: the marker bytes of the plan. */
    size_t mm_skip_pending;                         /* Replica with mm_skip_boot: unsent bytes of the last marker, at the
                                                       start of mm_skip_out. They go before the next stream byte. */
    long long mm_skip_rx;                           /* Primary link: the length of the stream that REPLCONF mm-skip left out. */
    int mm_frame_reject;                            /* Primary link: 1 if the frame in process is not valid on this node and the
                                                       link closes before it (rreplayFrameRejected()): the offset stays before
                                                       the frame and the frame does not go into the stream of this node. */
    long long mm_skip_note_prev;                    /* Primary link: reploff before the RREPLAY frame of mm_skip_note. */
    unsigned long long mm_skip_note_id;             /* Primary link: the replay id of mm_skip_note. */
    char mm_skip_note[CONFIG_RUN_ID_SIZE + 1];      /* Primary link: the origin of the frame that the stream proxy feeds next,
                                                       empty if none. */
    char mm_primary_origin[CONFIG_RUN_ID_SIZE + 1]; /* Primary link: the origin ID of the primary (+MMBOOT reply of the
                                                       handshake), empty if not known. */
    unsigned long long mm_primary_boot;             /* Primary link: the first replay id of the process of the primary
                                                       that accepted this link (+MMBOOT), 0 if not known. */
    char mm_follow_replid[CONFIG_RUN_ID_SIZE + 1];  /* Replica: the replication ID of this node in the last +FULLRESYNC
                                                       or +CONTINUE to it, empty if none. */
    char mm_restart_token[CONFIG_RUN_ID_SIZE + 1];  /* Replica: REPLCONF mm-restart-token, the token of the last save
                                                       before a shutdown that the replica started from, empty if none. */
} ClientReplicationData;

#define MM_SKIP_PLAN_IOV 256

/* Multi-master: one write to a replica that takes REPLCONF mm-echo-skip. Each entry is stream bytes, or a marker
 * (REPLCONF mm-skip <n>) in place of n bytes of frames that the replica has: its own frames, and the frames that it
 * put into its stream (the replica is the primary of this node). With multi-master-no-forward a marker also goes in
 * place of the frames of other origins: they are in the stream only for the plain replicas. */
typedef struct mmSkipPlan {
    int iovcnt;
    size_t total;  /* Bytes of all entries. */
    long long end; /* The stream offset after the plan. */
    struct iovec iov[MM_SKIP_PLAN_IOV];
    long long adv[MM_SKIP_PLAN_IOV];        /* The cursor advance when the entry was written: its length, or n. */
    uint32_t frames[MM_SKIP_PLAN_IOV];      /* The frames that a marker leaves out. */
    uint32_t loop_frames[MM_SKIP_PLAN_IOV]; /* Of them, the frames of other origins that the replica sent in its stream. */
    long long loop_bytes[MM_SKIP_PLAN_IOV]; /* Their bytes. */
    uint32_t nofwd_frames[MM_SKIP_PLAN_IOV]; /* Of them, the frames of other origins kept from the replica by no-forward. */
    long long nofwd_bytes[MM_SKIP_PLAN_IOV]; /* Their bytes. */
    unsigned char marker[MM_SKIP_PLAN_IOV]; /* 1 for a marker. */
} mmSkipPlan;

typedef struct ClientModuleData {
    void *module_blocked_client;               /* Pointer to the ValkeyModuleBlockedClient associated with this
                                                * client. This is set in case of module authentication before the
                                                * unblocked client is reprocessed to handle reply callbacks. */
    void *module_auth_ctx;                     /* Ongoing / attempted module based auth callback's ctx.
                                                * This is only tracked within the context of the command attempting
                                                * authentication. If not NULL, it means module auth is in progress. */
    ValkeyModuleUserChangedFunc auth_callback; /* Module callback to execute
                                                * when the authenticated user
                                                * changes. */
    void *auth_callback_privdata;              /* Private data that is passed when the auth
                                                * changed callback is executed. Opaque for
                                                * the Server Core. */
    void *auth_module;                         /* The module that owns the callback, which is used
                                                * to disconnect the client if the module is
                                                * unloaded for cleanup. Opaque for the Server Core.*/
} ClientModuleData;

/* Parser state and parse result of a command from a client's input buffer. */
typedef struct parsedCommand {
    int read_flags; /* complete, error or 0 (parsing not complete) */
    int argc;
    robj **argv;
    int argv_len;
    int slot;
    size_t argv_len_sum;
    unsigned long long input_bytes;
    struct serverCommand *cmd;
} parsedCommand;

/* Queue of parsed commands. */
typedef struct {
    parsedCommand *cmds;
    uint16_t len; /* Number of elements in the queue. */
    uint16_t off; /* Offset to the next element to execute. */
    uint16_t cap; /* Allocation size (capacity) of the ps array. */
} cmdQueue;

typedef struct LastWrittenBuf {
    char *buf;       /* Last buffer that has been written to the client connection
                      * Last buffer is either c->buf or c->reply list node (i.e. buf from a clientReplyBlock) */
    size_t bufpos;   /* The buffer has been written until this position */
    size_t data_len; /* The actual reply length written from this buffer
                      * This length differs from bufpos in case of copy avoidance */
} LastWrittenBuf;

/* Forward declaration of slotMigrationJob */
typedef struct slotMigrationJob slotMigrationJob;

typedef struct client {
    /* Basic client information and connection. */
    uint64_t id; /* Client incremental unique ID. */
    connection *conn;
    /* Input buffer and command parsing fields */
    sds querybuf;        /* Buffer we use to accumulate client queries. */
    size_t qb_pos;       /* The position we have read in querybuf. */
    size_t qb_applied;   /* Right boundary of the *current* command in querybuf.
                          * qb_pos may run ahead due to multi-command parsing, so
                          * we use qb_applied (replicated clients only) to advance
                          * reploff by exactly this command's bytes. */
    robj **argv;         /* Arguments of current command. */
    int argc;            /* Num of arguments of current command. */
    int argv_len;        /* Size of argv array (may be more than argc) */
    size_t argv_len_sum; /* Sum of lengths of objects in argv list. */
    int reqtype;         /* Request protocol type: PROTO_REQ_* */
    int multibulklen;    /* Number of multi bulk arguments left to read. */
    long bulklen;        /* Length of bulk argument in multi bulk request. */
    long long woff;      /* Last write global replication offset. */
    cmdQueue cmd_queue;  /* Parsed commands queue */
    /* Command execution state and command information */
    struct serverCommand *cmd;        /* Current command. */
    struct serverCommand *lastcmd;    /* Last command executed. */
    struct serverCommand *realcmd;    /* The original command that was executed by the client */
    struct serverCommand *parsed_cmd; /* The command that was parsed. */
    time_t last_interaction;          /* Time of the last interaction, used for timeout */
    serverDb *db;                     /* Pointer to currently SELECTed DB. */
    /* Client state structs. */
    ClientPubSubData *pubsub_data;    /* Required for: pubsub commands and tracking. lazily initialized when first needed */
    ClientReplicationData *repl_data; /* Required for Replication operations. lazily initialized when first needed */
    ClientModuleData *module_data;    /* Required for Module operations. lazily initialized when first needed */
    multiState *mstate;               /* MULTI/EXEC state, lazily initialized when first needed */
    blockingState *bstate;            /* Blocking state, lazily initialized when first needed */
    /* Output buffer and reply handling */
    long duration;                       /* Current command duration. Used for measuring latency of blocking/non-blocking cmds */
    char *buf;                           /* Output buffer */
    size_t buf_usable_size;              /* Usable size of buffer. */
    list *reply;                         /* List of reply objects to send to the client. */
    listNode *io_last_reply_block;       /* Last client reply block when sent to IO thread */
    size_t io_last_bufpos;               /* The client's bufpos at the time it was sent to the IO thread */
    LastWrittenBuf io_last_written;      /* Track state for last written buffer */
    unsigned long long reply_bytes;      /* Tot bytes of objects in reply list. */
    listNode clients_pending_write_node; /* list node in clients_pending_write or in clients_pending_io_write list */
    size_t bufpos;
    payloadHeader *last_header; /* Pointer to the last header in a buffer when using copy avoidance */
    int original_argc;          /* Num of arguments of original command if arguments were rewritten. */
    robj **original_argv;       /* Arguments of original command if arguments were rewritten. */
    uint32_t redact_arg_bitmap; /* Bitmap of argument indexes that should be redacted in logs. */
    /* Client flags and state indicators */
    union {
        struct {
            uint64_t raw_flag1;
            uint64_t raw_flag2;
        };
        struct ClientFlags flag;
    };
    /* Cache Locality: Grouped with 'flag' for getClientType() hot path. */
    slotMigrationJob *slot_migration_job; /* Pointer to the slot migration job, or NULL. */
    uint16_t write_flags;                 /* Client Write flags - used to communicate the client write state. */
    volatile uint8_t io_read_state;       /* Indicate the IO read state of the client */
    volatile uint8_t io_write_state;      /* Indicate the IO write state of the client */
    uint8_t resp;                         /* RESP protocol version. Can be 2 or 3. */
    uint8_t cur_tid;                      /* ID of IO thread currently performing IO for this client */
    /* In updateClientMemoryUsage() we track the memory usage of
     * each client and add it to the sum of all the clients of a given type,
     * however we need to remember what was the old contribution of each
     * client, and in which category the client was, in order to remove it
     * before adding it the new value. */
    uint8_t last_memory_type;
    uint8_t capa; /* Client capabilities: CLIENT_CAPA* macros. */
    /* Statistics and metrics */
    unsigned long long net_input_bytes;           /* Total network input bytes read from this client. */
    unsigned long long net_input_bytes_curr_cmd;  /* Total network input bytes read for the* execution of this client's current command. */
    unsigned long long net_output_bytes;          /* Total network output bytes sent to this client. */
    unsigned long long commands_processed;        /* Total count of commands this client executed. */
    unsigned long long net_output_bytes_curr_cmd; /* Total network output bytes sent to this client, by the current command. */
    _Atomic(size_t) io_tracked_reply_len;         /* Total size of BULK_STR_REF replies tracked by I/O threads. */
    size_t buf_peak;                              /* Peak used size of buffer in last 5 sec interval. */
    int nwritten;                                 /* Number of bytes of the last write. */
    int nread;                                    /* Number of bytes of the last read. */
    int read_flags;                               /* Client Read flags - used to communicate the client read state. */
    int slot;                                     /* The slot the client is executing against. Set to -1 if no slot is being used */
    listNode *mem_usage_bucket_node;
    clientMemUsageBucket *mem_usage_bucket;
    /* In updateClientMemoryUsage() we track the memory usage of
     * each client and add it to the sum of all the clients of a given type,
     * however we need to remember what was the old contribution of each
     * client, and in which category the client was, in order to remove it
     * before adding it the new value. */
    size_t last_memory_usage;
    /* Fields after this point are less frequently used */
    listNode *client_list_node;        /* list node in client list */
    mstime_t buf_peak_last_reset_time; /* keeps the last time the buffer peak value was reset */
    size_t querybuf_peak;              /* Recent (100ms or more) peak of querybuf size. */
    dictEntry *cur_script;             /* Cached pointer to the dictEntry of the script being executed. */
    user *user;                        /* User associated with this connection */
    time_t obuf_soft_limit_reached_time;
    list *deferred_reply_errors;             /* Used for module thread safe contexts. */
    robj *name;                              /* As set by CLIENT SETNAME. */
    robj *lib_name;                          /* The client library name as set by CLIENT SETINFO. */
    robj *lib_ver;                           /* The client library version as set by CLIENT SETINFO. */
    sds peerid;                              /* Cached peer ID. */
    sds sockname;                            /* Cached connection target address. */
    time_t ctime;                            /* Client creation time. */
    list *deferred_reply;                    /* List of reply objects to be sent to the client, typically after
                                                the client has been unblocked. */
    unsigned long long deferred_reply_bytes; /* Total bytes of objects in the blocked client pending list.*/
    /* Throttling */
    struct throttler *throttler;       /* Current throttler this client is queued in, or NULL */
    listNode *throttle_node;           /* Node in throttler's client_queue */
    monotime throttle_start;           /* When this client was queued for throttling */
    struct trendCalculator *cob_trend; /* Per-replica COB size trend (NULL if not replica) */
#ifdef LOG_REQ_RES
    clientReqResInfo reqres;
#endif
    struct clientReplyBlockingState reply_blocking_state;
} client;

/* Forward declaration */
bool isImportSlotMigrationJob(slotMigrationJob *job);

/* Absolute postpone mask from client IO offload state and forkless ownership (not artificial READ hold). */
static inline int clientConnPostponeMaskFromIOState(client *c) {
    int mask = 0;
    if (c->io_read_state != CLIENT_IDLE) mask |= CONN_POSTPONE_READ;
    if (c->io_write_state != CLIENT_IDLE) mask |= CONN_POSTPONE_WRITE;
    if (c->flag.forkless_managed) mask |= CONN_POSTPONE_WRITE;
    return mask;
}

/* Get the class of a client, used in order to enforce limits to different
 * classes of clients.
 *
 * The function will return one of the following:
 * CLIENT_TYPE_NORMAL -> Normal client, including MONITOR
 * CLIENT_TYPE_REPLICA  -> replica
 * CLIENT_TYPE_PUBSUB -> Client subscribed to Pub/Sub channels
 * CLIENT_TYPE_PRIMARY -> The client representing our replication primary.
 */
static inline int getClientType(client *c) {
    if (unlikely(c->flag.primary)) return CLIENT_TYPE_PRIMARY;
    /* Even though MONITOR clients are marked as replicas, we
     * want the expose them as normal clients. */
    if (unlikely(c->flag.replica) && !c->flag.monitor) return CLIENT_TYPE_REPLICA;
    if (c->flag.pubsub) return CLIENT_TYPE_PUBSUB;
    if (unlikely(c->slot_migration_job)) return isImportSlotMigrationJob(c->slot_migration_job) ? CLIENT_TYPE_SLOT_IMPORT : CLIENT_TYPE_SLOT_EXPORT;
    return CLIENT_TYPE_NORMAL;
}


/* When a command generates a lot of discrete elements to the client output buffer, it is much faster to
 * skip certain types of initialization. This type is used to indicate a client that has been initialized
 * and can be used with addWritePreparedReply* functions. A client can be cast into this type with
 * prepareClientForFutureWrites(client *c). */
typedef struct writePreparedClient writePreparedClient;

/* ACL information */
typedef struct aclInfo {
    long long user_auth_failures;         /* Auth failure counts on user level */
    long long invalid_cmd_accesses;       /* Invalid command accesses that user doesn't have permission to */
    long long invalid_key_accesses;       /* Invalid key accesses that user doesn't have permission to */
    long long invalid_channel_accesses;   /* Invalid channel accesses that user doesn't have permission to */
    long long acl_access_denied_tls_cert; /* TLS clients with cert not matching any existing user. */
    long long invalid_db_accesses;        /* Invalid database accesses that user doesn't have permission to */
} aclInfo;

struct saveparam {
    time_t seconds;
    int changes;
};

struct sentinelLoadQueueEntry {
    int argc;
    sds *argv;
    int linenum;
    sds line;
};

struct sentinelConfig {
    list *pre_monitor_cfg;
    list *monitor_cfg;
    list *post_monitor_cfg;
};

struct sharedObjectsStruct {
    robj *ok, *err, *emptybulk, *czero, *cone, *pong, *space, *queued, *null[4], *nullarray[4], *emptymap[4],
        *emptyset[4], *emptyarray, *wrongtypeerr, *nokeyerr, *syntaxerr, *sameobjecterr, *outofrangeerr, *noscripterr,
        *loadingerr, *slowevalerr, *slowscripterr, *slowmoduleerr, *bgsaveerr, *primarydownerr, *roreplicaerr,
        *loadingerr_variants[2], *slowevalerr_variants[2], *slowscripterr_variants[2], *slowmoduleerr_variants[2],
        *bgsaveerr_variants[2],
        *execaborterr, *noautherr, *noreplicaserr, *mmqueuefullerr, *busykeyerr, *oomerr, *plus, *messagebulk, *pmessagebulk,
        *subscribebulk, *unsubscribebulk, *psubscribebulk, *punsubscribebulk, *del, *unlink, *rpop, *lpop, *lpush, *zadd,
        *rpoplpush, *lmove, *blmove, *zpopmin, *zpopmax, *emptyscan, *multi, *exec, *left, *right, *hset, *hsetex, *hincrby, *hdel, *hpexpireat, *hpersist, *srem,
        *xgroup, *xclaim, *xdel, *xack, *script, *replconf, *eval, *cluster, *syncslots, *persist, *set, *pexpireat, *pexpire, *time, *pxat, *absttl,
        *retrycount, *force, *justid, *entriesread, *lastid, *ping, *setid, *keepttl, *load, *createconsumer, *getack,
        *special_asterisk, *special_equals, *default_username, *redacted, *ssubscribebulk, *sunsubscribebulk, *fields,
        *finish, *state, *success, *failed, *name, *message,
        *smessagebulk, *select[PROTO_SHARED_SELECT_CMDS], *integers[OBJ_SHARED_INTEGERS],
        *mbulkhdr[OBJ_SHARED_BULKHDR_LEN], /* "*<value>\r\n" */
        *bulkhdr[OBJ_SHARED_BULKHDR_LEN],  /* "$<value>\r\n" */
        *maphdr[OBJ_SHARED_BULKHDR_LEN],   /* "%<value>\r\n" */
        *sethdr[OBJ_SHARED_BULKHDR_LEN];
    sds minstring, maxstring;
};

/* OrderedIndex - full definition in ordered_index.h */
typedef struct OrderedIndex OrderedIndex;

typedef struct zset {
    hashtable *ht;
    OrderedIndex *oi;
} zset;

/* Lookup-key marking for fbtree hashtable disambiguation.
 * Packed fbtree items ([score][ele]) are stored in the hashtable. When doing
 * a lookup with a plain sds key, we mark it so the hash/compare callbacks
 * can distinguish it from a packed stored item. */
#define ZSET_LOOKUP_TYPE5_MARKER 6
static inline void zsetMarkLookupKey(sds s) {
    if (sdsType(s) == SDS_TYPE_5)
        s[-1] = (s[-1] & ~SDS_TYPE_MASK) | ZSET_LOOKUP_TYPE5_MARKER;
    else
        sdsSetAuxBit(s, 0, 1);
}
static inline void zsetUnmarkLookupKey(sds s) {
    unsigned char type = s[-1] & SDS_TYPE_MASK;
    if (type == ZSET_LOOKUP_TYPE5_MARKER)
        s[-1] = (s[-1] & ~SDS_TYPE_MASK) | SDS_TYPE_5;
    else
        sdsSetAuxBit(s, 0, 0);
}
static inline int zsetIsLookupKey(const_sds s) {
    unsigned char type = s[-1] & SDS_TYPE_MASK;
    return type == ZSET_LOOKUP_TYPE5_MARKER || sdsGetAuxBit(s, 0);
}

typedef struct clientBufferLimitsConfig {
    unsigned long long hard_limit_bytes;
    unsigned long long soft_limit_bytes;
    time_t soft_limit_seconds;
} clientBufferLimitsConfig;

extern clientBufferLimitsConfig clientBufferLimitsDefaults[CLIENT_TYPE_OBUF_COUNT];

/* The serverOp structure defines an Operation, that is an instance of
 * a command with an argument vector, database ID, propagation target
 * (PROPAGATE_*), and command pointer.
 *
 * Currently only used to additionally propagate more commands to AOF/Replication
 * after the propagation of the executed command. */
typedef struct serverOp {
    robj **argv;
    int argc, dbid, target, slot;
    uint64_t mm_ts; /* Multi-master: clock of a local write that goes out as an RREPLAY frame, or 0. */
} serverOp;

/* Defines an array of Operations. There is an API to add to this
 * structure in an easy way.
 *
 * int serverOpArrayAppend(serverOpArray *oa, int dbid, robj **argv, int argc, int target);
 * void serverOpArrayFree(serverOpArray *oa);
 */
typedef struct serverOpArray {
    serverOp *ops;
    int numops;
    int capacity;
} serverOpArray;

/* This structure is returned by the getMemoryOverheadData() function in
 * order to return memory overhead information. */
struct serverMemOverhead {
    size_t peak_allocated;
    size_t total_allocated;
    size_t startup_allocated;
    size_t repl_backlog;
    size_t replicas_repl_buffer;
    size_t clients_replicas;
    size_t clients_normal;
    size_t cluster_links;
    size_t cluster_slot_import;
    size_t cluster_slot_export;
    size_t aof_buffer;
    size_t lua_caches;
    size_t functions_caches;
    size_t overhead_total;
    size_t dataset;
    size_t total_keys;
    size_t bytes_per_key;
    float dataset_perc;
    float peak_perc;
    float total_frag;
    ssize_t total_frag_bytes;
    float allocator_frag;
    ssize_t allocator_frag_bytes;
    float allocator_rss;
    ssize_t allocator_rss_bytes;
    float rss_extra;
    size_t rss_extra_bytes;
    size_t num_dbs;
    size_t overhead_db_hashtable_lut;
    size_t overhead_db_hashtable_rehashing;
    unsigned long db_dict_rehashing_count;
    struct {
        size_t dbid;
        size_t overhead_ht_main;
        size_t overhead_ht_expires;
    } *db;
};

/* Replication error behavior determines the replica behavior
 * when it receives an error over the replication stream. In
 * either case the error is logged. */
typedef enum {
    PROPAGATION_ERR_BEHAVIOR_IGNORE = 0,
    PROPAGATION_ERR_BEHAVIOR_PANIC,
    PROPAGATION_ERR_BEHAVIOR_PANIC_ON_REPLICAS
} replicationErrorBehavior;

/* A configured upstream endpoint (REPLICAOF ADD). */
typedef struct valkeyUpstream {
    sds host;
    int port;
    int mesh_explicit; /* 1 after MULTIMASTER ADD, until the upstream sends its origin ID (automatic mesh). */
} valkeyUpstream;

struct mmPeerCluster;

typedef struct rreplayPendingFrame {
    unsigned long long replay_id;
    sds frame;
    int sent_once;     /* 1 if the frame was sent on the current connection and is awaiting ACK. */
    int moved;         /* Cluster mode: 1 if the frame was moved from the link of a node that does not own its slot (-MMMOVED). */
    uint64_t clock;    /* Cluster mode: the clock in the frame header (the lowest clock of the frame), 0 if not known. */
    long long sent_us; /* Monotonic time (us) of the last send of the frame. */
    int applied;       /* 1 if the peer applied the frame (+MMAPPLIED) and its ACK waits for the AOF of the peer. */
    int via_ref;       /* 1 if the frame was sent on the current connection as a reference frame through a via node. */
    size_t mem;        /* The memory of the entry in *owner_mem and in the total of all queues. */
    size_t *owner_mem; /* The memory count of the list that has the entry, NULL if it is in none. */
    int primary_moved; /* Writer replica: 1 if its primary answered -MMMOVED (it reset the keys of the frame on its replicas). */
    int foreign;       /* A primary that was a writer replica: 1 if the keys of the frame went from it (another shard owns its slot). */
    int parked;        /* Cluster mode: 1 if a copy of the frame waits for a map of each peer cluster (a link in no map). */
} rreplayPendingFrame;

/* Runtime state holder for configured upstreams. */
#define MM_WALL_SAMPLES 8

/* The log of the attempts to connect that fail one after the other for the same reason (mmRetryLogFailed()). */
typedef struct mmRetryLog {
    sds error;               /* The reason of the last failed attempt, NULL after an attempt that succeeded. */
    long long logged_ms;     /* Monotonic time (ms) of the last line in the log. */
    unsigned long long more; /* Failed attempts after that line. */
} mmRetryLog;

typedef struct valkeyUpstreamRuntime {
    sds host;
    int port;
    client *link_client;                         /* Forwarding connection client for this upstream, when available. */
    connection *forward_conn;                    /* Pending outbound forwarding connection, when connecting. */
    sds replybuf;                                /* Small parser buffer for peer-forwarding command replies. */
    int active_link;                             /* 1 when this upstream is currently active at runtime. */
    int repl_state;                              /* Last known replication state for this upstream link. */
    long long reploff;                           /* Last known replication offset for this upstream link. */
    time_t last_io_at;                           /* Unix time of the last input of the forward link when it stopped, or 0. */
    time_t down_since;                           /* Unix time when the forward link stopped, 0 while it is up or before it was up. */
    time_t input_at;                             /* Unix time of the last input (a reply of the peer) on the forward link, 0 if none. */
    long long last_connect_attempt_sec;          /* Last outbound connect attempt timestamp. */
    mmRetryLog link_retry;                       /* The failed attempts of the forward link. */
    mmRetryLog sync_retry;                       /* The failed attempts of the link to this upstream as the primary. */
    int link_refused;                            /* 1 if this upstream closed the last forward link with an error reply: the log lines of a new link wait until it accepts that link. */
    sds ask_line;                                /* The log line of a merge request on a link that waits for that, or NULL. */
    int ask_line_level;                          /* The log level of ask_line. */
    long long forward_conn_ms;                   /* Monotonic ms when the pending forward_conn started to connect. */
    unsigned long long replay_last_sent_id;      /* Last replay-id sent to this peer. */
    unsigned long long replay_last_acked_id;     /* Last replay-id acked by this peer. */
    unsigned long long replay_last_received_id;  /* Last replay-id received from this peer. */
    unsigned long long replay_tx_frames;         /* Total replay frames sent to this peer. */
    unsigned long long replay_rx_frames;         /* Total replay frames received from this peer. */
    unsigned long long replay_ack_frames;        /* Total replay ACK replies received from this peer. */
    unsigned long long replay_queued_frames;     /* Total frames added to the replay queue (the flow control counts the new frames of a catch-up). */
    unsigned long long replay_queued_own;        /* The own frames of replay_queued_frames. */
    unsigned long long replay_pending_dropped;   /* Total pending replay frames dropped by queue cap. */
    unsigned long long replay_fullsync_requests; /* Total peer full-sync requests sent after queue overflow. */
    int replay_fullsync_required;                /* 1 when queue overflow requires peer full-sync before incremental replay. */
    int replicates_from_us;                      /* 1 if this upstream was seen as an online replica of this node. */
    time_t replicates_from_us_seen;              /* Last time this upstream was seen as an online replica of this node. */
    int links_to_us;                             /* 1 if this upstream was seen with a forward link to this node (it has this node as upstream). */
    time_t links_to_us_seen;                     /* Last time this upstream was seen with a forward link to this node. */
    long long links_checked_ms;                  /* Last look for both roles between two crons (monotonic ms), upstreamRuntimeHasUsAsUpstream(). */
    unsigned long long replay_dropped_inflight;  /* Sent frames dropped by the queue cap that still wait for an ACK. */
    uint64_t replay_dropped_clock;               /* Highest clock of an own frame among them (standalone multi-master). */
    unsigned long long replay_dropped_unapplied; /* Of these, the frames without +MMAPPLIED (the last ones). */
    unsigned long long replay_applied;           /* Queue entries at the head that the peer applied, without ACK. */
    unsigned long long replay_applied_frames;    /* Frames that the peer reported applied (+MMAPPLIED). */
    listNode *replay_applied_node;               /* The last of these entries, or NULL. */
    sds peer_origin_id;                          /* Origin ID of this upstream, from its reply to REPLCONF mm-clock. */
    sds mm_flow_peer;                            /* Origin ID of the peer for flow control: the last one that the upstream told, kept over a new link until it tells it again. */
    int mm_origin_flow_ask;                      /* 1 from the link up to the reply to the REPLCONF mm-origin of the handshake that only flow control uses. */
    int mm_origin_told;                          /* 1 when the upstream told its origin ID (+MMORIGIN) on the current forward link: mm_flow_peer is that ID. */
    sds mm_prev_origin_id;                       /* Cluster mode: the origin ID of the last connection, until the peer node sends its origin ID again. */
    int mm_clock_unsupported;                    /* 1 if this upstream replied with an error to REPLCONF mm-clock. Reset on each new link. */
    int mm_digest_unsupported;                   /* 1 if this upstream replied with an error to REPLCONF mm-digest. Reset on each new link. */
    int mm_gc_unsupported;                       /* 1 if this upstream replied with an error to REPLCONF mm-gc. Reset on each new link. */
    int mm_epoch_unsupported;                    /* 1 if this upstream replied with an error to REPLCONF mm-epoch. Reset on each new link. */
    time_t mm_peer_diverged;                     /* Time of the last +MMDIVERGED reply: the digest of this upstream and of this node differ. */
    int mm_links_unsupported;                    /* 1 if this upstream replied with an error to REPLCONF mm-links. Reset on each new link. */
    int mm_boot_unsupported;                     /* 1 if this upstream replied with an error to REPLCONF mm-boot. Reset on each new link. */
    int mm_from_unsupported;                     /* 1 if this upstream replied with an error to REPLCONF mm-from. Reset on each new link. */
    unsigned long long own_from;                 /* The first own replay id from which each own frame goes on this link with an ACK (a lost frame raises it). */
    unsigned long long own_from_sent;            /* The last value of REPLCONF mm-from on the current link, 0 if none. */
    uint64_t own_data_from;                      /* Highest clock of an own frame that is not in the queue of this link and goes on it no more (ACK, drop, before the entry). */
    uint64_t link_frame_clock;                   /* mm_frame_clock when the current forward link connected. */
    int own_data_from_announce;                  /* 1 if REPLCONF mm-data-from must go before the next frame (a new link, own frames lost). */
    int mm_own_from_unsupported;                 /* 1 if this peer node replied with an error to REPLCONF mm-own-from. Reset on each new link. */
    uint64_t mm_own_from_told;                   /* The value of the last REPLCONF mm-own-from on this link, 0: none. */
    int mm_data_from_unsupported;                /* 1 if this upstream replied with an error to REPLCONF mm-data-from or mm-data-clock. Reset on each new link. */
    unsigned long long mm_data_fresh_boot;       /* The process of the upstream that asked for a data-from clock without its lost ACKs (+MMDATAFRESH), 0: none. */
    int mm_data_tags_announce;                   /* 1 if REPLCONF mm-data-tags must go before the next frame or claim (a new link, a changed tag). */
    int mm_data_chain_unsupported;               /* 1 if this upstream replied with an error to REPLCONF mm-data-chain. Reset on each new link. */
    int mm_data_tags_unsupported;                /* 1 if this upstream replied with an error to REPLCONF mm-data-tags or mm-data-tag. Reset on each new link. */
    uint64_t own_data_told;                      /* The last REPLCONF mm-data-clock on the current link. */
    long long own_data_told_ms;                  /* Time of the last REPLCONF mm-data-clock. */
    int mm_waiting_unsupported;                  /* 1 if this upstream replied with an error to REPLCONF mm-waiting. Reset on each new link. */
    unsigned long long mm_waiting_sent;          /* Cluster mode: the last value of REPLCONF mm-waiting on this link, ULLONG_MAX if none. */
    int mm_relay_unsupported;                    /* Cluster mode: 1 if this upstream replied with an error to a relay command (mm-relay-*). Reset on each new link. */
    unsigned long long mm_relay_records_sent;    /* Cluster mode: the relay record sequence number sent on this link, 0 on a new link. */
    int mm_relay_claimed;                        /* Cluster mode: 1 if the last REPLCONF mm-relay-clock on this link had entries. */
    int mm_cover_unsupported;                    /* 1 if this upstream replied with an error to REPLCONF mm-cover. Reset on each new link. */
    int mm_wallclock_unsupported;                /* 1 if this upstream replied with an error to REPLCONF mm-wallclock. Reset on each new link. */
    int mm_publish_unsupported;                  /* 1 if this upstream replied with an error to MMPUBLISH. Reset on each new link. */
    long long mm_restart_until;                  /* Monotonic time (ms) to which this upstream stays the primary after its restart notice (+MMRESTART), 0: none. */
    int mm_restart_waited;                       /* 1 if a failed connection to this upstream as the primary waited for its restart. */
    long long mm_wall_offset[MM_WALL_SAMPLES];   /* Wall clock of this upstream minus the wall clock of this node, in us, of each sample. */
    long long mm_wall_rtt[MM_WALL_SAMPLES];      /* Round trip time of each sample, in us. */
    time_t mm_wall_time[MM_WALL_SAMPLES];        /* Time of each sample, 0 if the slot is empty. */
    int mm_wall_next;                            /* Slot of the next sample. */
    dict *mm_cover_runs;                         /* Relay runs on this link: origin -> the highest clock of a frame of the origin before the run. */
    dict *mm_data_runs;                          /* Data runs on this link: origin -> the highest clock of a write of the origin that the upstream maybe lacks (bit 63: the run needs the full sync mm_relay_sync). */
    unsigned long long mm_relay_boot;            /* First replay id of the process of this upstream (+MMRELAYDATA): the data runs hold for that process only. 0: not known. */
    sds mm_evict_need;                           /* The last REPLCONF mm-evict-has value on the current link, or NULL. */
    int mm_evict_has;                            /* The reply to mm_evict_need: 1: this upstream has these writes, 0: not, -1: no reply yet. */
    int mm_evict_loaded;                         /* The load of the floors of evicted keys after which this node asked for a merge from this upstream (mvccEvictedAskCron()). */
    int mm_relay_boot_seen;                      /* 1 if the upstream told mm_relay_boot on the current link. 0: the value is from the RDB or an earlier link, and can be of an earlier process. */
    int mm_relay_runs_left;                      /* 1 if a frame left the queue of this link with an ACK while mm_relay_boot was 0: the data runs then do not stay over a new link. */
    sds mm_relay_sync;                           /* "<replid>:<offset>" of the full sync of this upstream from this node that started the data runs, or NULL. */
    sds mm_relay_sent;                           /* The last REPLCONF mm-relay-data value on the current link, or NULL. */
    long long mm_relay_sent_ms;                  /* Time of the last REPLCONF mm-relay-data. */
    int mm_relay_data_unsupported;               /* 1 if this upstream replied with an error to REPLCONF mm-relay-data. Reset on each new link. */
    unsigned long long mm_links_sent_changes;    /* LSDB change count of the last records sent on this link. */
    uint64_t mm_links_peer_digest;               /* LSDB digest of the last +MMLINKS reply. */
    int mm_links_peer_known;                     /* 1 if mm_links_peer_digest is set on this link. */
    int mm_mesh_unsupported;                     /* 1 if this upstream replied with an error to REPLCONF mm-mesh. Reset on each new link. */
    int mm_mesh_peer_known;                      /* 1 if mm_mesh_peer_digest is set on this link. */
    uint64_t mm_mesh_peer_digest;                /* Mesh table digest of the last +MMMESH reply. */
    unsigned long long mm_mesh_sent_changes;     /* Mesh table change count of the last table sent on this link. */
    unsigned long long mm_clock_sent;            /* Total REPLCONF mm-clock heartbeats sent to this upstream. */
    int repair_pending;                          /* 1 after a sync request for lost frames, until this upstream is an online replica of this node. */
    time_t repair_requested_at;                  /* Time of the first sync request for lost frames. */
    int first_contact;                           /* 1 while the repair request is for the writes of this node from before the link (a new upstream). */
    int restart_merge;                           /* 1 while the repair request is only for the frames that a new process of this upstream can lack (+MMDATAFRESH). */
    int restart_asked;                           /* Step 1 of the restart repair of this node: 1 after the ask to merge from this node (mmRestartRepairAskEarly()). */
    sds restart_cover;                           /* The covers of the data that this process can lack (REPLCONF mm-restart-cover), or NULL. */
    time_t restart_cover_at;                     /* Time of the last REPLCONF mm-restart-cover on this link. */
    int restart_lacks;                           /* Replies in a row that tell that the upstream lacks data and that no merge comes. */
    int mm_restart_cover_unsupported;            /* 1 if this upstream does not support REPLCONF mm-restart-cover. */
    sds readd_origin;                            /* Origin ID of the upstream at this address that REPLICAOF REMOVE removed before in this process, or NULL (mmUpstreamRemovedNote()). */
    int readd_merged;                            /* 1 if a merge with changes came into this node after that removal: the upstream can lack its writes. */
    int readd;                                   /* 1 while the first contact of a re-added upstream waits for its origin ID and link type (mmUpstreamReaddCheck()). */
    int mm_from_state;                           /* Reply +MMFROM <known> <hole> to REPLCONF mm-from on this link: 0 none yet, 1 the upstream did not have the progress of this process, 2 it had it. */
    int mm_from_hole;                            /* 1 if the +MMFROM reply of this link told a hole of the link (frames that the link does not carry and the upstream did not process). */
    int repair_session;                          /* 1 while the repair request asks for a merge session (REPLCONF mm-first-contact): the upstream does not have this node as upstream. */
    int repair_unsent;                           /* 1 while a repair request waits until the link type is known (one-way or two-way). */
    int mm_back_ask;                             /* 1 if this upstream must merge the keys of mm_back from this node (mmBackCron()). */
    int merge_push;                              /* 1 while the repair request is a merge push: a merge of this node brought writes that this upstream can lack. */
    int mm_set_conflict_refused;                 /* 1 if this upstream refused the mm-set-conflict value of this node (one log line). Reset when it accepts it. */
    int mm_session_unsupported;                  /* 1 if this upstream replied with an error to REPLCONF mm-first-contact. Reset on each new link. */
    int mm_inactive_refused;                     /* 1 if this upstream refused a multi-master REPLCONF option because multi-master is not active on it. Reset on each new link. */
    int mm_repair_request_unsupported;           /* 1 if this upstream does not know REPLCONF mm-repair-request (an older version): the repair request uses REPLICAOF. Reset on each new link. */
    int mm_ask_reason_unsupported;               /* 1 if this upstream replied with an error to REPLCONF mm-ask-reason. Reset on each new link. */
    long long repair_sent_ms;                    /* Cluster mode: time of the last REPLCONF mm-repair to the peer. Standalone: time of the first REPLCONF mm-first-contact of the request. */
    sds merged_token;                            /* Cluster mode: token of a merge from the peer that completed, to confirm with REPLCONF mm-merged on each new link until +MMMERGEDACK. */
    list *replay_pending_frames;                 /* Pending outbound replay frames awaiting ACK on peer-forward links. */
    struct mmPeerCluster *mm_cluster;            /* Cluster mode: the peer cluster of this node. NULL if not known yet. */
    uint64_t mm_map_used;                        /* The map read that the last connect of a link to a standalone node used (mmStandaloneLinkMay()). */
    time_t mm_unlink_sent;                       /* Cluster mode: time of REPLCONF mm-unlink before the removal of the link, 0 if not sent. */
    int mm_unlinked;                             /* Cluster mode: 1 if the peer confirmed REPLCONF mm-unlink (or does not support it). */
    int mm_unlink_peer_unsupported;              /* Cluster mode: 1 if the peer replied with an error to REPLCONF mm-unlink-peer: it gets mm-unlink. */
    int mm_unlink_again;                         /* Cluster mode: the peer replied +MMUNLINKED wait: send mm-unlink-peer again. */
    int mm_unlink_unlinked_peer;                 /* Cluster mode: the peer replied +MMUNLINKED none: its origin has no link to this node. */
    int mm_writer;                               /* A forward link of a writer replica to a node of its own cluster. */
    int mm_writer_accepted;                      /* The node answered +MMWRITER to REPLCONF mm-writer. */
    unsigned long long mm_writer_rejected_id;    /* +MMREJECTED on a writer link: the replay id of the frame that the node
                                                    skipped; its ACK drops it (mmWriterFrameRejected()). */
    time_t mm_writer_refused_since;              /* Writer link: start of the refusals of the link by the node (an error before +MMWRITER), 0 if not refused. */
    time_t mm_writer_refused_logged;             /* Writer link: time of the last log of a refusal. */
    int mm_carry_known;                          /* Writer link: the node sends +MMCARRY (the frames of this node that it carries to the peer clusters). */
    int mm_carry_hold;                           /* Writer link: the node lost frames for a peer cluster and its repair is not complete. */
    uint64_t mm_carry_min;                       /* Writer link: the lowest clock of a frame of this node that the node did not deliver to each peer cluster, 0 if none. */
    sds mm_node_id;                              /* Cluster mode: the node ID of the peer node in the slot map of its peer cluster, NULL if not known. */
    int mm_dead;                                 /* Cluster mode: 1 if this node removed the peer node as dead (mm-dead-node-timeout), 2: its link
                                                    is up again and it did not merge from this node yet. */
    int mm_dead_gc;                              /* The GC by progress does not wait for the removed peer node. */
    int mm_dead_refused;                         /* The reasons why the peer node was not removed, in the log already. */
    uint64_t mm_dead_claim;                      /* The highest claim (REPLCONF mm-clock) for the removed peer node until it merged from this node. */
    long long mm_dead_silent;                    /* Monotonic ms of the last sign of the peer node while its link is down, 0: the link is up. */
    long long mm_dead_updated;                   /* The fields updated and direct_ms of the progress of the peer node at the last check. */
    long long mm_dead_direct;
    long long mm_dead_failed;                    /* Monotonic ms since when each read of CLUSTER NODES shows the peer node as failed, 0: none. */
    long long mm_dead_failed_at;                 /* Monotonic ms of the last such read. */
    mmFlowSource mm_flow;                        /* Multi-master flow control: the frames of the queue without ACK. */
    size_t replay_pending_mem;                   /* Memory of the frames in replay_pending_frames. */
    size_t relay_wait_mem;                       /* Memory of the frames in relay_wait. */
    list *relay_wait;                            /* Frames of other origins of a removed upstream that wait for room in the queue. */
    int relay_hold;                              /* 1 while the queue is near rreplay-pending-max-entries and the links that relay frames wait. */
    unsigned long long relay_done;               /* ACKs and applied frames of the queue at its last ACK. */
    long long relay_ack_ms;                      /* Monotonic ms of the last ACK or +MMAPPLIED of the queue, 0: none. */
    long long relay_progress_ms;                 /* Monotonic ms of the last time the queue was below half of rreplay-pending-max-entries. */
    int relay_lost;                              /* 1 if the queue lost frames of other origins that it did not send, before the repair of its peer. */
    int mm_hold_unsupported;                     /* The peer does not support REPLCONF mm-hold. */
    uint64_t mm_ref_replica;                     /* Client ID of the replica of this node that is this upstream and takes reference frames, 0 if none known. */
    char mm_ref_via[CONFIG_RUN_ID_SIZE + 1];     /* +MMREFVIA: the origin ID of the primary whose stream brings the frames of this node to the peer, empty if none. */
    long long mm_ahead_refused_ms;               /* +MMCLOCKAHEAD: how far (ms) the clock of the frame on hold is above the limit of the peer. */
    long long mm_ahead_until;                    /* Monotonic time (ms) to which the last +MMCLOCKAHEAD is valid, 0 if none. */
    long long mm_ahead_log_ms;                   /* Monotonic time (ms) of the last log line of +MMCLOCKAHEAD. */
    int mm_ref_mode;                             /* Send plan of the current own frame (mmRefPlan()): MM_REF_FULL, MM_REF_SELF or MM_REF_VIA. */
    int mm_ref_drop;                             /* 1 if the link must close: the link of its via node stopped with reference frames without ACK. */
    int mm_ref_stream_off;                       /* 1 if the stream of this upstream does not bring the frames of this node (+MMREFSTREAM 0, or mm_inactive_refused): it is not a via node. Reset on each new link. */
} valkeyUpstreamRuntime;

/* This structure can be optionally passed to RDB save/load functions in
 * order to implement additional functionalities, by storing and loading
 * metadata to the RDB file.
 *
 * For example, to use select a DB at load time, useful in
 * replication in order to make sure that chained replicas (replicas of replicas)
 * select the correct DB and are able to accept the stream coming from the
 * top-level primary. */
typedef struct rdbSaveInfo {
    /* Used saving and loading. */
    int repl_stream_db; /* DB to select in server.primary client. */

    /* Used only loading. */
    int repl_id_is_set;                            /* True if repl_id field is set. */
    char repl_id[CONFIG_RUN_ID_SIZE + 1];          /* Replication ID. */
    long long repl_offset;                         /* Replication offset. */
    int repl_masters_count;                        /* Number of configured upstreams persisted in RDB AUX. */
    sds *repl_masters;                             /* Upstreams encoded as "<host>|<port>". */
    int repl_runtime_count;                        /* Number of upstream runtime entries persisted in RDB AUX. */
    sds *repl_runtime_entries;                     /* Runtime entries encoded as "<host>|<port>|<sent>|<acked>|<tx>|<rx>|<ack>". */
    int repl_runtime_pending_count;                /* Number of pending replay queue entries persisted in RDB AUX. */
    sds *repl_runtime_pending_entries;             /* Pending entries encoded as "<runtime-idx:u64><replay-id:u64><resp-frame-bytes...>". */
    int rreplay_seen_count;                        /* Number of persisted dedupe keys from RREPLAY. */
    sds *rreplay_seen_entries;                     /* Dedupe keys encoded as "<origin-uuid>:<replay-id>". */
    uint64_t mvcc_clock;                           /* Global MVCC logical clock persisted in RDB AUX. */
    dict *mvcc_key_clock;                          /* Key clocks and tie-breaks loaded from RDB AUX (one entry for each key). */
    sds mvcc_flush_aux;                            /* mvcc-flush AUX value: "<db>:<ts>,...". */
    sds mm_funcs_aux;                              /* mm-funcs AUX value: the clocks of the function libraries (T-117). */
    sds mvcc_slot_flush_aux;                       /* mvcc-slot-flush AUX value: "<db>:<first-slot>-<last-slot>:<ts>,...". */
    sds mm_slot_proof_aux;                         /* mm-slot-proof AUX value (replicationMMSlotProofAux()). */
    sds mm_slot_proof_moved_aux;                   /* mm-slot-proof-moved AUX value (replicationMMSlotProofMovedAux()). */
    sds mm_cluster_synced_aux;                     /* mm-cluster-synced AUX value: "<origin>,<origin>,...". */
    sds mm_mesh_left_aux;                          /* mm-mesh-left AUX value: "*" or "<origin>:<drop-time>,...". */
    sds mm_dead_nodes_aux;                         /* mm-dead-nodes AUX value: "<node-id>:<clock>:<gc>,..." (cluster mode). */
    sds mm_peer_nodes_aux;                         /* mm-peer-nodes AUX value: the text of mm-peers.local. */
    sds mm_slot_owners_aux;                        /* mm-slot-owners AUX value (replicationMMSlotOwnersAux()). */
    sds mm_slot_applied_aux;                       /* mm-slot-applied AUX value: the replay ids of each origin and slot. */
    list *mvcc_elems_aux;                          /* mvcc-elems-N AUX values (sds), element clocks of one key each. */
    list *mm_list_aux;                             /* mm-list-N AUX values (sds): u32 length, key, list state (mm_list.c). */
    list *mm_ops_aux;                              /* mm-ops-N AUX values (sds): u32 length, key, log of partial writes (mm_ops.c). */
    uint64_t mm_ops_floor;                         /* mm-ops-floor AUX value: the GC floor of the logs of partial writes. */
    list *mm_gcorigins_aux;                        /* mm-gcorigins-N AUX values (sds): the origins of the GC marks. */
    list *mm_gcmarks_aux;                          /* mm-gcmarks-N AUX values (sds): the GC marks of the keys (mm_ops.c). */
    list *mm_partial_aux;                          /* mm-partial-N AUX values (sds): the keys that can lack older writes (mvccPartialGet()). */
    list *mm_held_aux;                             /* mm-held-N AUX values (sds): the keys on hold, each with the clock of its hold in its GC mark, or 0 (mvccHeldKeys()). */
    int mm_held_known;                             /* There is an mm-held-set AUX value: a key that no mm-held-N has is not on hold. */
    int mm_away_elems;                             /* There is an mm-away-elems AUX value (replicationMMAwayElemsAux()). */
    int mm_away_ages;                              /* There is an mm-away-ages AUX value: the node uses the records of a forced GC (mvccAges). */
    uint64_t mm_away_ops_gone;                     /* Its clock: the newest partial write whose GC mark is gone. */
    int mm_away_unshown_set;                       /* There is an mm-away-unshown AUX value (replicationMMAwayUnshownAux()). */
    uint64_t mm_away_unshown;                      /* Its clock: no write that no clock, log or GC mark shows is newer. */
    int mm_away_compared;                          /* The node had equal digests with all members, and no data without a clock came later. */
    uint64_t mm_away_known;                        /* The node then lost no write up to this clock. */
    uint64_t mm_away_list_sets;                    /* Its clock: mmListSetsGone() of the node. */
    sds mm_evicted_floors;                         /* mm-evicted-floors AUX value: the floors for late frames of evicted keys, by slot (mvccEvictedFloorsEncode(), NULL: none). */
    uint64_t mm_removed_clock;                     /* mm-removed-clock AUX value: the last remove without a delete. */
    char mm_origin_id[CONFIG_RUN_ID_SIZE + 1];     /* mm-origin-id AUX value, or an empty string. */
    int mm_kept;                                   /* mm-kept AUX value: 1: no one maintained the list states and logs of partial writes of the node, 2: its writes kept their clocks (server.mm_mute). */
    int mm_rules;                                  /* mm-rules AUX value: the node applied the frames with the multi-master rules. */
    unsigned long long rreplay_seq;                /* mm-replay-seq AUX value. */
    uint64_t mm_frame_clock;                       /* mm-frame-clock AUX value: the highest clock of an own frame. */
    int mm_frame_clock_set;                        /* 1 if the RDB has the mm-frame-clock AUX field. */
    char mm_own_replid[CONFIG_RUN_ID_SIZE + 1];    /* mm-own-replid AUX value: the replication ID, if it was this node's own ID (MM). */
    char mm_shutdown_save[CONFIG_RUN_ID_SIZE + 1]; /* mm-shutdown-save AUX value: the origin ID, if the file is the last save before a shutdown (MM). */
    char mm_shutdown_token[CONFIG_RUN_ID_SIZE + 1]; /* mm-shutdown-token AUX value: a random ID of that save, used once at startup (MM). */
    int mm_primary_set;                             /* 1 if the mm-primary-stream AUX value is valid (MM). */
    char mm_primary_replid[CONFIG_RUN_ID_SIZE + 1]; /* mm-primary-stream: the replication ID of the stream of the primary. */
    long long mm_primary_reploff;                   /* mm-primary-stream: the offset of this node in that stream. */
    int mm_primary_db;                              /* mm-primary-stream: the DB of that stream. */
    int mm_primary_port;                            /* mm-primary-stream: the port of the primary. */
    char mm_primary_host[NET_HOST_STR_LEN];         /* mm-primary-stream: the host of the primary. */
    sds mm_applied_aux;                            /* mm-applied AUX value: "<origin>:<replay-id>,...". */
    sds mm_seen_aux;                               /* mm-seen AUX value: "<origin>:<first>-<last>,...", the processed replay ids. */
    sds mm_cover_aux;                              /* mm-cover AUX value: "<token>|<primary-token>|<origin>:<cover>:<max-clock>,...". */
    sds mm_data_cover_aux;                         /* mm-data-cover AUX value: "<flags>|<origin>:<data cover>,..." (replicationMMDataCoverAux()). */
    sds mm_data_clamped_aux;                       /* mm-data-clamped AUX value: "<origin>:<clock>,..." (replicationMMDataClampedAux()). */
    sds mm_data_written_aux;                       /* mm-data-written AUX value: "|<origin>:<clock>,..." (replicationMMDataWrittenAux()). */
    sds mm_data_merged_aux;                        /* mm-data-merged AUX value: "<run floor>|<origin>:<clock>,..." (replicationMMDataMergedAux()). */
    sds mm_link_data_aux;                          /* mm-link-data AUX value: the data state of each upstream link (replicationMMLinkDataAux()). */
    sds mm_forgotten_aux;                          /* mm-forgotten AUX value: "<origin>:<cover>:<max-clock>,...". */
    int mvcc_kc_compat;                            /* Save: the key clocks as one mvcc-key-<n> and mvcc-tb-<n> field each. */
    uint64_t mvcc_kc_digest;                       /* Load: the digest terms of the key clocks of the mvcc-kc-<n> fields (bulk merge). */
    unsigned long long mvcc_kc_kept;               /* Load: the key clocks of these fields that the GC of the node does not remove. */
    int mvcc_kc_no_bulk;                           /* Load: a merge cannot take these key clocks as a whole. */
    list *mvcc_kc_folds;                           /* Load: composed keys of the key clocks with a fold tie-break (bulk merge). */
} rdbSaveInfo;

#define MVCC_CLOCK_AHEAD_WARN_US 1000000
/* The highest valid MVCC clock. A clock is the time in microseconds with a logical counter in the low digits
 * (mvccNextLocalClock()), so a real clock is far below this bound (about the year 146000). The frames, the AOF and
 * MVCCSTATE carry a clock as a signed 64-bit number, and the code adds counters and margins to clocks: the space above
 * the bound keeps these values in range. A clock from a frame, an RDB, an AOF, MVCCSTATE or MVCCRESTORE above the
 * bound is not valid (mvccClockValid()) and is refused. */
#define MVCC_CLOCK_MAX ((uint64_t)(LLONG_MAX / 2))
#define RDB_SAVE_INFO_INIT {-1, 0, "0000000000000000000000000000000000000000", -1, 0, NULL, 0, NULL, 0, NULL, 0, NULL, 0, NULL}

struct malloc_stats {
    size_t zmalloc_used;
    size_t process_rss;
    size_t allocator_allocated;
    size_t allocator_active;
    size_t allocator_resident;
    size_t allocator_muzzy;
    size_t allocator_frag_smallbins_bytes;
};

/*-----------------------------------------------------------------------------
 * Cached state per client connection type flags (bitwise or)
 *-----------------------------------------------------------------------------*/

#define CACHE_CONN_TYPE_TLS (1 << 0)
#define CACHE_CONN_TYPE_IPv6 (1 << 1)
#define CACHE_CONN_TYPE_RESP3 (1 << 2)
#define CACHE_CONN_TYPE_MAX (1 << 3)

#define RESP_CACHE_INDEX_MAX 2                       /* [0]=RESP2, [1]=RESP3 */
#define RESP_CACHE_INDEX(resp) ((resp) == 3 ? 1 : 0) /* Convert RESP version to cache array index */

/*-----------------------------------------------------------------------------
 * TLS Context Configuration
 *----------------------------------------------------------------------------*/

typedef struct serverTLSContextConfig {
    char *cert_file;            /* Server side and optionally client side cert file name */
    char *key_file;             /* Private key filename for cert_file */
    char *key_file_pass;        /* Optional password for key_file */
    char *client_cert_file;     /* Certificate to use as a client; if none, use cert_file */
    char *client_key_file;      /* Private key filename for client_cert_file */
    char *client_key_file_pass; /* Optional password for client_key_file */
    char *alt_cert_file;        /* Alternate server side cert file name */
    char *alt_key_file;         /* Private key filename for alt_cert_file */
    char *alt_key_file_pass;    /* Optional password for alt_key_file */
    int client_auth_user;       /* Field to be used for automatic TLS authentication based on client TLS certificate */
    char *dh_params_file;
    char *ca_cert_file;
    char *ca_cert_dir;
    char *protocols;
    char *ciphers;
    char *ciphersuites;
    char *groups;
    int prefer_server_ciphers;
    int session_caching;
    int session_cache_size;
    int session_cache_timeout;
    int auto_reload_interval;
} serverTLSContextConfig;

/*-----------------------------------------------------------------------------
 * Unix Context Configuration
 *----------------------------------------------------------------------------*/

typedef struct serverUnixContextConfig {
    char *group;       /* UNIX socket group */
    unsigned int perm; /* UNIX socket permission (see mode_t) */
} serverUnixContextConfig;

/*-----------------------------------------------------------------------------
 * RDMA Context Configuration
 *----------------------------------------------------------------------------*/
typedef struct serverRdmaContextConfig {
    char *bindaddr[CONFIG_BINDADDR_MAX];
    int bindaddr_count;
    int port;
    int rx_size;
    int completion_vector;
} serverRdmaContextConfig;

/*-----------------------------------------------------------------------------
 * AOF manifest definition
 *----------------------------------------------------------------------------*/
typedef enum {
    AOF_FILE_TYPE_BASE = 'b', /* BASE file */
    AOF_FILE_TYPE_HIST = 'h', /* HISTORY file */
    AOF_FILE_TYPE_INCR = 'i', /* INCR file */
} aof_file_type;

typedef struct {
    sds file_name;           /* file name */
    long long file_seq;      /* file sequence */
    aof_file_type file_type; /* file type */
    int integrity;           /* Written with integrity headers. */
    int has_checksum;        /* Whether last_checksum is known. */
    uint64_t last_checksum;  /* For a base, the running checksum when it was created, where the
                                first INCR file's chain starts. */
} aofInfo;

typedef struct {
    aofInfo *base_aof_info;       /* BASE file information. NULL if there is no BASE file. */
    list *incr_aof_list;          /* INCR AOFs list. We may have multiple INCR AOF when rewrite fails. */
    list *history_aof_list;       /* HISTORY AOF list. When the AOFRW success, The aofInfo contained in
                                     `base_aof_info` and `incr_aof_list` will be moved to this list. We
                                     will delete these AOF files when AOFRW finish. */
    long long curr_base_file_seq; /* The sequence number used by the current BASE file. */
    long long curr_incr_file_seq; /* The sequence number used by the current INCR file. */
    int dirty;                    /* 1 Indicates that the aofManifest in the memory is inconsistent with
                                     disk, we need to persist it immediately. */
} aofManifest;

/* A parsed AOF header, see aofParseHeader(). */
typedef struct {
    long long len;     /* Length of the block that follows the header. */
    uint64_t checksum; /* Running checksum at the end of the block. */
    int has_checksum;
    size_t checksum_start; /* Offset of the checksum value in the header line. */
    size_t checksum_end;   /* Offset right after the checksum value. */
    long long reploff;     /* Replication offset at the end of the block. */
    int has_reploff;
    char replid[CONFIG_RUN_ID_SIZE + 1]; /* Replication ID. */
    int has_replid;
} aofHeader;

/*-----------------------------------------------------------------------------
 * Global server state
 *----------------------------------------------------------------------------*/

/* AIX defines hz to __hz, we don't use this define and in order to allow
 * the server build on AIX we need to undef it. */
#ifdef _AIX
#undef hz
#endif

#define CHILD_TYPE_NONE 0
#define CHILD_TYPE_RDB 1
#define CHILD_TYPE_AOF 2
#define CHILD_TYPE_LDB 3
#define CHILD_TYPE_MODULE 4
#define CHILD_TYPE_SLOT_MIGRATION 5

typedef enum childInfoType {
    CHILD_INFO_TYPE_CURRENT_INFO,
    CHILD_INFO_TYPE_AOF_COW_SIZE,
    CHILD_INFO_TYPE_RDB_COW_SIZE,
    CHILD_INFO_TYPE_MODULE_COW_SIZE,
    CHILD_INFO_TYPE_SLOT_MIGRATION_COW_SIZE,
    CHILD_INFO_TYPE_REPL_OUTPUT_BYTES
} childInfoType;

struct valkeyServer {
    /* General */
    pid_t pid;                                        /* Main process pid. */
    pthread_t main_thread_id;                         /* Main thread id */
    char *configfile;                                 /* Absolute config file path, or NULL */
    char *executable;                                 /* Absolute executable file path. */
    char **exec_argv;                                 /* Executable argv vector (copy). */
    mode_t umask;                                     /* The umask value of the process on startup */
    int hz;                                           /* serverCron() calls frequency in hertz */
    int clients_hz;                                   /* clientsTimeProc() frequency in hertz */
    int in_fork_child;                                /* indication that this is a fork child */
    serverDb **db;                                    /* each db created when it's first used */
    hashtable *commands;                              /* Command table */
    hashtable *orig_commands;                         /* Command table before command renaming. */
    sds command_response_cache[RESP_CACHE_INDEX_MAX]; /* Cached COMMAND response: [0]=RESP2, [1]=RESP3 */
    aeEventLoop *el;                                  /* Main event loop */
    _Atomic(AeIoState) io_poll_state;                 /* Indicates the state of the IO polling. */
    int io_ae_fired_events;                           /* Number of poll events received by the IO thread. */
    rax *errors;                                      /* Errors table */
    volatile sig_atomic_t shutdown_asap;              /* Shutdown ordered by signal handler. */
    mstime_t shutdown_mstime;                         /* Timestamp to limit graceful shutdown. */
    int last_sig_received;                            /* Indicates the last SIGNAL received, if any (e.g., SIGINT or SIGTERM). */
    int shutdown_flags;                               /* Flags passed to prepareForShutdown(). */
    int activerehashing;                              /* Incremental rehash in serverCron() */
    int active_defrag_cpu_percent;                    /* Current desired CPU percentage for active defrag */
    char *pidfile;                                    /* PID file path */
    int arch_bits;                                    /* 32 or 64 depending on sizeof(long) */
    int cronloops;                                    /* Number of times the cron function run */
    char runid[CONFIG_RUN_ID_SIZE + 1];               /* ID always different at every exec. */
    int sentinel_mode;                                /* True if this instance is a Sentinel. */
    size_t initial_memory_usage;                      /* Bytes used after initialization. */
    int always_show_logo;                             /* Show logo even for non-stdout logging. */
    int in_exec;                                      /* Are we inside EXEC? */
    int in_call;                                      /* Nesting level within the call() function. */
    int busy_module_yield_flags;                      /* Are we inside a busy module? (triggered by RM_Yield). see BUSY_MODULE_YIELD_ flags. */
    const char *busy_module_yield_reply;              /* When non-null, we are inside RM_Yield. */
    char *ignore_warnings;                            /* Config: warnings that should be ignored. */
    int client_pause_in_transaction;                  /* Was a client pause executed during this Exec? */
    int server_del_keys_in_slot;                      /* The server is deleting the keys in the dirty slot. */
    int thp_enabled;                                  /* If true, THP is enabled. */
    size_t page_size;                                 /* The page size of OS. */
    /* Modules */
    dict *moduleapi;                   /* Exported core APIs dictionary for modules. */
    dict *sharedapi;                   /* Like moduleapi but containing the APIs that
                                          modules share with each other. */
    dict *module_configs_queue;        /* Dict that stores module configurations from .conf file until after modules are loaded
                                          during startup or arguments to loadex. */
    list *loadmodule_queue;            /* List of modules to load at startup. */
    int module_pipe[2];                /* Pipe used to awake the event loop by module threads. */
    int aof_pipe[2];                   /* Pipe used by BIO to wake event loop after AOF flush. */
    pid_t child_pid;                   /* PID of current child */
    int child_type;                    /* Type of current child */
    _Atomic(int) module_gil_acquiring; /* Indicates whether the GIL is being acquiring by the main thread. */
    _Atomic(int) module_gil_acquired;  /* Indicates if the main thread has the GIL acquired. */
    /* Networking */
    int port;                              /* TCP listening port */
    int tls_port;                          /* TLS listening port */
    int tcp_backlog;                       /* TCP listen() backlog */
    int mptcp;                             /* Use Multipath TCP */
    char *bindaddr[CONFIG_BINDADDR_MAX];   /* Addresses we should bind to */
    int bindaddr_count;                    /* Number of addresses in server.bindaddr[] */
    char *bind_source_addr;                /* Source address to bind on for outgoing connections */
    char *unixsocket;                      /* UNIX socket path */
    connListener listeners[CONN_TYPE_MAX]; /* TCP/Unix/TLS even more types */
    uint32_t socket_mark_id;               /* ID for listen socket marking */
    connListener clistener;                /* Cluster bus listener */
    list *clients;                         /* List of active clients */
    list *clients_to_close;                /* Clients to close asynchronously */
    list *clients_pending_write;           /* There is to write or install handler. */
    list *replicas, *monitors;             /* List of replicas and MONITORs */
    list *upstreams;                       /* Configured upstream endpoints (REPLICAOF ADD). */
    list *upstream_runtime;                /* Runtime state for each configured upstream. */
    rax *replicas_waiting_psync;           /* Radix tree for tracking replicas awaiting partial synchronization.
                                            * Key: RDB client ID
                                            * Value: RDB client object
                                            * This structure holds dual-channel sync replicas from the start of their
                                            * RDB transfer until their main channel establishes partial synchronization. */
    client *current_client;                /* The client that triggered the command execution (External or AOF). */
    client *executing_client;              /* The client executing the current command (possibly script or module). */

#ifdef LOG_REQ_RES
    char *req_res_logfile; /* Path of log file for logging all requests and their replies. If NULL, no logging will be
                              performed */
    unsigned int client_default_resp;
#endif

    /* Stuff for client mem eviction */
    clientMemUsageBucket *client_mem_usage_buckets;

    rax *clients_timeout_table; /* Radix tree for blocked clients timeouts. */
    int execution_nesting;      /* Execution nesting level.
                                 * e.g. call(), async module stuff (timers, events, etc.),
                                 * cron stuff (active expire, eviction) */
    rax *clients_index;         /* Active clients dictionary by client ID. */
    uint32_t paused_actions;    /* Bitmask of actions that are currently paused */
    list *postponed_clients;    /* List of postponed clients */
    pause_event client_pause_per_purpose[NUM_PAUSE_PURPOSES];
    char neterr[ANET_ERR_LEN];                /* Error buffer for anet.c */
    dict *migrate_cached_sockets;             /* MIGRATE cached sockets */
    _Atomic(uint64_t) next_client_id;         /* Next client unique ID. Incremental. */
    int protected_mode;                       /* Don't accept external connections. */
    int io_threads_num;                       /* Number of IO threads to use. */
    int active_io_threads_num;                /* Current number of active IO threads, includes main thread. */
    int io_threads_always_active;             /* Activate all IO threads regardless of load size. */
    int prefetch_batch_max_size;              /* Maximum number of keys to prefetch in a single batch */
    long long events_processed_while_blocked; /* processEventsWhileBlocked() */
    int enable_protected_configs;             /* Enable the modification of protected configs, see PROTECTED_ACTION_ALLOWED_* */
    int enable_debug_cmd;                     /* Enable DEBUG commands, see PROTECTED_ACTION_ALLOWED_* */
    int enable_module_cmd;                    /* Enable MODULE commands, see PROTECTED_ACTION_ALLOWED_* */
    int enable_debug_assert;                  /* Enable debug asserts */
    int debug_client_enforce_reply_list;      /* Force client to always use the reply list */
    int debug_force_free_primary_async;       /* Force freeClient on primary to use async path */
    /* Reply construction copy avoidance */
    int min_io_threads_copy_avoid;           /* Minimum number of IO threads for copy avoidance in reply construction */
    int min_string_size_copy_avoid_threaded; /* Minimum bulk string size for copy avoidance in reply construction when IO threads enabled */
    int min_string_size_copy_avoid;          /* Minimum bulk string size for copy avoidance in reply construction when IO threads disabled */
    /* RDB / AOF loading information */
    volatile sig_atomic_t loading;       /* We are loading data from disk if true */
    volatile sig_atomic_t async_loading; /* We are loading data without blocking the db being served */
    off_t loading_total_bytes;
    off_t loading_rdb_used_mem;
    off_t loading_loaded_bytes;
    time_t loading_start_time;
    off_t loading_process_events_interval_bytes;
    time_t loading_process_events_interval_ms;
    /* Fields used only for stats */
    time_t stat_starttime;                                 /* Server start time */
    long long stat_numcommands;                            /* Number of processed commands */
    long long stat_numconnections;                         /* Number of connections received */
    long long stat_expiredkeys;                            /* Number of expired keys */
    long long stat_expiredfields;                          /* Number of expired hash fields */
    double stat_expired_keys_stale_perc;                   /* Percentage of keys probably expired */
    double stat_expired_keys_with_vola_stale_perc;         /* Percentage of keys probably expired */
    long long stat_expired_time_cap_reached_count;         /* Early expire cycle stops.*/
    long long stat_expire_cycle_time_used;                 /* Cumulative microseconds used. */
    long long stat_evictedkeys;                            /* Number of evicted keys (maxmemory) */
    long long stat_evictedclients;                         /* Number of evicted clients */
    long long stat_evictedscripts;                         /* Number of evicted lua scripts. */
    long long stat_total_eviction_exceeded_time;           /* Total time over the memory limit, unit us */
    monotime stat_last_eviction_exceeded_time;             /* Timestamp of current eviction start, unit us */
    long long stat_keyspace_hits;                          /* Number of successful lookups of keys */
    long long stat_keyspace_misses;                        /* Number of failed lookups of keys */
    long long stat_active_defrag_hits;                     /* number of allocations moved */
    long long stat_active_defrag_misses;                   /* number of allocations scanned but not moved */
    long long stat_active_defrag_key_hits;                 /* number of keys with moved allocations */
    long long stat_active_defrag_key_misses;               /* number of keys scanned and not moved */
    long long stat_active_defrag_scanned;                  /* number of dictEntries scanned */
    long long stat_total_active_defrag_time;               /* Total time memory fragmentation over the limit, unit us */
    monotime stat_last_active_defrag_time;                 /* Timestamp of current active defrag start */
    size_t stat_peak_memory;                               /* Max used memory record */
    long long stat_aof_rewrites;                           /* number of aof file rewrites performed */
    long long stat_aofrw_consecutive_failures;             /* The number of consecutive failures of aofrw */
    long long stat_rdb_saves;                              /* number of rdb saves performed */
    long long stat_fork_time;                              /* Time needed to perform latest fork() */
    double stat_fork_rate;                                 /* Fork rate in GB/sec. */
    long long stat_total_forks;                            /* Total count of fork. */
    long long stat_forkless_fallbacks_module;              /* Forkless fallbacks caused by loaded modules. */
    long long stat_forkless_fallbacks_slot_import;         /* Forkless fallbacks caused by slot imports. */
    long long stat_forkless_fallbacks_exclude_data;        /* Forkless fallbacks caused by data-excluding RDB requests. */
    long long stat_forkless_fallbacks_missing_inband_repl; /* Forkless fallbacks caused by missing inline replication support. */
    long long stat_forkless_fallbacks_compression;         /* Forkless fallbacks caused by stream compression. */
    long long stat_rejected_conn;                          /* Clients rejected because of maxclients */
    long long stat_rejected_priority_conn;                 /* Prioritized clients rejected because of maxclients */
    long long stat_num_active_priority_clients;            /* Number of active prioritized clients */
    long long stat_sync_full;                              /* Number of full resyncs with replicas. */
    long long stat_sync_partial_ok;                        /* Number of accepted PSYNC requests. */
    long long stat_sync_partial_err;                       /* Number of unaccepted PSYNC requests. */
    commandlog commandlog[COMMANDLOG_TYPE_NUM];            /* Logs of commands. */
    struct malloc_stats cron_malloc_stats;                 /* sampled in serverCron(). */
    long long stat_net_input_bytes;                        /* Bytes read from network. */
    long long stat_net_output_bytes;                       /* Bytes written to network. */
    long long stat_net_repl_input_bytes;                   /* Bytes read during replication, added to stat_net_input_bytes in 'info'. */
    /* Bytes written during replication, added to stat_net_output_bytes in 'info'. */
    long long stat_net_repl_output_bytes;
    long long stat_net_cluster_slot_import_bytes;       /* Bytes read from slot import sources. */
    long long stat_net_cluster_slot_export_bytes;       /* Bytes written to slot export sources. */
    size_t stat_current_cow_peak;                       /* Peak size of copy on write bytes. */
    size_t stat_current_cow_bytes;                      /* Copy on write bytes while child is active. */
    monotime stat_current_cow_updated;                  /* Last update time of stat_current_cow_bytes */
    _Atomic(size_t) stat_current_save_keys_processed;   /* Processed keys while save is active. */
    _Atomic(size_t) stat_current_save_keys_total;       /* Number of keys when save started. */
    size_t stat_rdb_cow_bytes;                          /* Copy on write bytes during RDB saving. */
    size_t stat_aof_cow_bytes;                          /* Copy on write bytes during AOF rewrite. */
    size_t stat_module_cow_bytes;                       /* Copy on write bytes during module fork. */
    size_t stat_slot_migration_cow_bytes;               /* Copy on write bytes during slot migration fork. */
    double stat_module_progress;                        /* Module save progress. */
    size_t stat_clients_type_memory[CLIENT_TYPE_COUNT]; /* Mem usage by type */
    size_t stat_cluster_links_memory;                   /* Mem usage by cluster links */
    long long stat_cluster_threaded_reads_processed;    /* Cluster reads completed by I/O threads */
    long long stat_cluster_threaded_writes_processed;   /* Cluster writes completed by I/O threads */
    long long stat_cluster_threaded_accepts_processed;  /* Cluster accepts completed by I/O threads */
    long long stat_cluster_io_main_thread_fallbacks;    /* Cluster I/O ops handled on the main thread because dispatch failed */
    long long
        stat_unexpected_error_replies;                 /* Number of unexpected (aof-loading, replica to primary, etc.) error replies */
    long long stat_total_error_replies;                /* Total number of issued error replies ( command + rejected errors ) */
    long long stat_dump_payload_sanitizations;         /* Number deep dump payloads integrity validations. */
    long long stat_io_reads_processed;                 /* Number of read events processed by IO threads */
    long long stat_io_reads_pending;                   /* Number of read events pending in IO threads */
    long long stat_io_writes_processed;                /* Number of write events processed by IO threads */
    long long stat_io_writes_pending;                  /* Number of write events pending in IO threads */
    long long stat_io_freed_objects;                   /* Number of objects freed by IO threads */
    long long stat_io_accept_offloaded;                /* Number of offloaded accepts */
    long long stat_poll_processed_by_io_threads;       /* Total number of poll jobs processed by IO */
    long long stat_total_reads_processed;              /* Total number of read events processed */
    long long stat_total_writes_processed;             /* Total number of write events processed */
    long long stat_client_qbuf_limit_disconnections;   /* Total number of clients reached query buf length limit */
    long long stat_client_outbuf_limit_disconnections; /* Total number of clients reached output buf length limit */
    long long stat_total_prefetch_entries;             /* Total number of prefetched dict entries */
    long long stat_total_prefetch_batches;             /* Total number of prefetched batches */
    /* The following two are used to track instantaneous metrics, like
     * number of operations per second, network traffic. */
    struct {
        long long last_sample_base;  /* The divisor of last sample window */
        long long last_sample_value; /* The dividend of last sample window */
        long long samples[STATS_METRIC_SAMPLES];
        int idx;
    } inst_metric[STATS_METRIC_COUNT];
    long long stat_reply_buffer_shrinks; /* Total number of output buffer shrinks */
    long long stat_reply_buffer_expands; /* Total number of output buffer expands */
    monotime el_start;
    /* Main thread utilization tracking */
    monotime stat_active_time; /* Cumulative active time for main thread in microseconds */
    bool el_iteration_active;  /* Tracks if any work was done in the current event loop iteration */
    /* The following two are used to record the max number of commands executed in one eventloop.
     * Note that commands in transactions are also counted. */
    long long el_cmd_cnt_start;
    long long el_cmd_cnt_max;
    /* Record the previous baseline and peak number of priority commands executed in one priority cycle. */
    long long priority_el_cmd_cnt_prev;
    long long priority_el_cmd_cnt_max;
    /* The sum of active-expire, active-defrag and all other tasks done by cron and beforeSleep,
       but excluding read, write and AOF, which are counted by other sets of metrics. */
    monotime el_cron_duration;
    durationStats duration_stats[EL_DURATION_TYPE_NUM];

    /* Configuration */
    int verbosity;               /* Loglevel verbosity */
    int hide_user_data_from_log; /* Hide or redact user data, or data that may contain user data, from the log. */
    int maxidletime;             /* Client timeout in seconds */
    int tcpkeepalive;            /* Set SO_KEEPALIVE if non-zero. */
    int active_expire_enabled;   /* Can be disabled for testing purposes. */
    int active_expire_effort;    /* From 1 (default) to 10, active effort. */
    int lazy_expire_disabled;    /* If > 0, don't trigger lazy expire */
    int active_defrag_enabled;
    int skip_checksum_validation;                /* Disable checksum validation for RDB and RESTORE payload. */
    int rdb_version_check;                       /* Try to load RDB produced by a future version. */
    int jemalloc_bg_thread;                      /* Enable jemalloc background thread */
    int active_defrag_configuration_changed;     /* Config changed; need to recompute active_defrag_cpu_percent. */
    size_t active_defrag_ignore_bytes;           /* minimum amount of fragmentation waste to start active defrag */
    int active_defrag_threshold_lower;           /* minimum percentage of fragmentation to start active defrag */
    int active_defrag_threshold_upper;           /* maximum percentage of fragmentation at which we use maximum effort */
    int active_defrag_cpu_min;                   /* minimal effort for defrag in CPU percentage */
    int active_defrag_cpu_max;                   /* maximal effort for defrag in CPU percentage */
    int active_defrag_cycle_us;                  /* standard duration of defrag cycle */
    unsigned long active_defrag_max_scan_fields; /* maximum number of fields of set/hash/zset/list to process from
                                                    within the main dict scan */
    size_t client_max_querybuf_len;              /* Limit for client query buffer length */
    int config_databases;                        /* Total number of configured DBs in standalone */
    int config_databases_cluster;                /* Total number of configured DBs in cluster mode */
    int dbnum;                                   /* Total number of initialized DBs */
    int *created_db_ids;                         /* Ids of non-NULL server.db[] entries, ascending */
    int created_db_count;                        /* Number of entries in created_db_ids */
    int created_db_capacity;                     /* Allocated length of created_db_ids */
    int supervised;                              /* 1 if supervised, 0 otherwise. */
    int supervised_mode;                         /* See SUPERVISED_* */
    int daemonize;                               /* True if running as a daemon */
    int set_proc_title;                          /* True if change proc title */
    char *proc_title_template;                   /* Process title template format */
    clientBufferLimitsConfig client_obuf_limits[CLIENT_TYPE_OBUF_COUNT];
    int extended_redis_compat;                 /* True if extended Redis OSS compatibility is enabled */
    int pause_cron;                            /* Don't run cron tasks (debug) */
    int dict_resizing;                         /* Whether to allow main dict and expired dict to be resized (debug) */
    int latency_tracking_enabled;              /* 1 if extended latency tracking is enabled, 0 otherwise. */
    double *latency_tracking_info_percentiles; /* Extended latency tracking info output percentile list configuration. */
    int latency_tracking_info_percentiles_len;
    unsigned int max_new_tls_conns_per_cycle; /* The maximum number of tls connections that will be accepted during each
                                                    invocation of the event loop. */
    unsigned int max_new_conns_per_cycle;     /* The maximum number of tcp connections that will be accepted during each
                                                    invocation of the event loop. */
    int priority_preemptive_poll_interval_us; /* Priority event loop preemptive poll interval in microseconds */
    /* AOF persistence */
    int aof_enabled;                    /* AOF configuration */
    int aof_state;                      /* AOF_(ON|OFF|WAIT_REWRITE) */
    int aof_fsync;                      /* Kind of fsync() policy */
    char *aof_filename;                 /* Basename of the AOF file and manifest file */
    char *aof_dirname;                  /* Name of the AOF directory */
    int aof_no_fsync_on_rewrite;        /* Don't fsync if a rewrite is in prog. */
    int aof_rewrite_perc;               /* Rewrite AOF if % growth is > M and... */
    off_t aof_rewrite_min_size;         /* the AOF file is at least N bytes. */
    off_t aof_rewrite_base_size;        /* AOF size on latest startup or rewrite. */
    off_t aof_current_size;             /* AOF current size (Including BASE + INCRs). */
    off_t aof_last_incr_size;           /* The size of the latest incr AOF. */
    off_t aof_last_incr_fsync_offset;   /* AOF offset which is already requested to be synced to disk.
                                         * Compare with the aof_last_incr_size. */
    int aof_flush_sleep;                /* Micros to sleep before flush. (used by tests) */
    int aof_rewrite_scheduled;          /* Rewrite once BGSAVE terminates. */
    sds aof_buf;                        /* AOF buffer, written before entering the event loop */
    int aof_fd;                         /* File descriptor of currently selected AOF file */
    int aof_selected_db;                /* Currently selected DB in AOF */
    mstime_t aof_flush_postponed_start; /* mstime of postponed AOF flush */
    mstime_t aof_last_fsync;            /* mstime of last fsync() */
    time_t aof_rewrite_time_last;       /* Time used by last AOF rewrite run. */
    time_t aof_rewrite_time_start;      /* Current AOF rewrite start time. */
    int aof_rewrite_forkless;           /* The current AOF rewrite has no child (rewriteAppendOnlyFileForkless()). */
    time_t aof_cur_timestamp;           /* Current record timestamp in AOF */
    int aof_timestamp_enabled;          /* Enable record timestamp in AOF */
    int aof_integrity_check;            /* Enable metadata integrity check in AOF */
    int aof_integrity_active;           /* The current INCR file is written with integrity headers. */
    uint64_t aof_running_checksum;      /* Current AOF running checksum */

    int aof_repl_offsets;                         /* Record the replication offset in AOF headers. */
    char aof_last_replid[CONFIG_RUN_ID_SIZE + 1]; /* Replication ID last recorded in the current INCR file. */
    bool aof_repl_offsets_suspended;              /* Replica-only write bypassed AOF; suspend reploff until rewrite. */
    bool aof_repl_diverged_during_rewrite;        /* Replica-only write occurred after the active rewrite forked. */

    uint64_t aof_rewrite_base_checksum;        /* AOF running checksum at the start of rewrite */
    int aof_rewrite_integrity;                 /* The INCR file opened at the start of rewrite has integrity headers. */
    sds aof_retry_buf;                         /* Unwritten remainder of a partially written AOF block (header + commands).
                                                  It must be written before anything else. */
    int aof_lastbgrewrite_status;              /* C_OK or C_ERR */
    unsigned long aof_delayed_fsync;           /* delayed AOF fsync() counter */
    int aof_rewrite_incremental_fsync;         /* fsync incrementally while aof rewriting? */
    int rdb_save_incremental_fsync;            /* fsync incrementally while rdb saving? */
    int aof_last_write_status;                 /* C_OK or C_ERR */
    int aof_last_write_errno;                  /* Valid if aof write/fsync status is ERR */
    int aof_load_truncated;                    /* Don't stop on unexpected AOF EOF. */
    int aof_use_rdb_preamble;                  /* Specify base AOF to use RDB encoding on AOF rewrites. */
    int aof_rewrite_use_rdb_preamble;          /* Base AOF to use RDB encoding on AOF rewrites start. */
    _Atomic(int) aof_bio_fsync_status;         /* Status of AOF fsync in bio job. */
    _Atomic(int) aof_bio_fsync_errno;          /* Errno of AOF fsync in bio job. */
    aofManifest *aof_manifest;                 /* Used to track AOFs. */
    int aof_disable_auto_gc;                   /* If disable automatically deleting HISTORY type AOFs?
                                                  default no. (for testings). */
    _Atomic(int) aof_bio_flush_state;          /* AOF always-fsync BIO-thread flush state. */
    _Atomic(int) aof_bio_flush_errno;          /* Errno of AOF always-fsync BIO-thread flush. */
    _Atomic(off_t) aof_bio_flush_size;         /* Bytes written by the last BIO-thread flush. */
    int bio_aof_offload_enabled;               /* Enable/disable BIO AOF offload
                                                * and dirty key tracking. */
    long long aof_offload_soft_timeout;        /* ms an offloaded AOF write may take before it is logged
                                                * and counted; 0 = never. */
    long long aof_offload_hard_timeout;        /* ms an offloaded AOF write may hang before the
                                                * server exits; 0 = never. */
    size_t debug_aof_offload_short_write;      /* DEBUG aof-offload-short-write: write only this many
                                                * bytes of the next offloaded AOF write; 0 = off. */
    size_t aof_bio_flush_buf_alloc;            /* Allocation size of the AOF buffer an offloaded write
                                                * is writing; 0 when none is in flight. */
    mstime_t aof_bio_flush_start;              /* When the in-flight offloaded AOF write was submitted. */
    int aof_bio_flush_timed_out;               /* The in-flight offloaded write passed the timeout. */
    long long stat_aof_offload_flush_timeouts; /* Offloaded writes that passed the timeout. */
    long long stat_aof_offloaded_flushes;      /* AOF flushes that the BIO thread wrote and fsynced. */
    reply_blocking_t reply_blocking;           /* Reply-blocking state container. */

    /* RDB persistence */
    long long dirty;                      /* Changes to DB from the last save */
    long long dirty_before_bgsave;        /* Used to restore dirty on failed BGSAVE */
    long long rdb_last_load_keys_expired; /* number of expired keys when loading RDB */
    long long rdb_last_load_keys_loaded;  /* number of loaded keys when loading RDB */
    struct saveparam *saveparams;         /* Save points array for RDB */
    int saveparamslen;                    /* Number of saving points */
    char *rdb_filename;                   /* Name of RDB file */
    int rdb_compression;                  /* RDB compression mode */
    int repl_compression;                 /* Replication compression mode */
    int rdb_checksum;                     /* Use RDB checksum? */
    int rdb_del_sync_files;               /* Remove RDB files used only for SYNC if
                                             the instance does not use persistence. */
    int forkless_infrastructure_enabled;  /* Enable forkless options support. */
    time_t lastsave;                      /* Unix time of last successful save */
    time_t lastbgsave_try;                /* Unix time of last attempted bgsave */
    time_t rdb_save_time_last;            /* Time used by last RDB save run. */
    time_t rdb_save_time_start;           /* Current RDB save start time. */
    int rdb_bgsave_scheduled;             /* BGSAVE when possible if true. */
    rdbWriteTarget rdb_write_target;      /* Type of save by active child. */
    rdbBgsaveType cur_bgsave_type;        /* Current bgsave type. */
    rdbBgsaveType lastbgsave_type;        /* Last completed bgsave type. */
    compressionAlgo rdb_child_sync_algo;  /* Streaming compression used by the active replication disk child. */
    int lastbgsave_status;                /* C_OK or C_ERR */
    int stop_writes_on_bgsave_err;        /* Don't allow writes if can't BGSAVE */
    int rdb_pipe_read;                    /* RDB pipe used to transfer the rdb data */
                                          /* to the parent process in diskless repl. */
    int rdb_child_exit_pipe;              /* Used by the diskless parent allow child exit. */
    connection **rdb_pipe_conns;          /* Connections which are currently the */
    int rdb_pipe_numconns;                /* target of diskless rdb fork child. */
    int rdb_pipe_numconns_writing;        /* Number of rdb conns with pending writes. */
    char *rdb_pipe_buff;                  /* In diskless replication, this buffer holds data */
    int rdb_pipe_bufflen;                 /* that was read from the rdb pipe. */
    int rdb_key_save_delay;               /* Delay in microseconds between keys while
                                           * writing aof or rdb. (for testings). negative
                                           * value means fractions of microseconds (on average). */
    int forkless_policy;                  /* Fork vs forkless policy: FORKLESS_POLICY_REQUIRE_FORK or _PREFER_FORKLESS */
    int mm_node_fsync_delay;              /* Delay in microseconds of the flush of mm-node.local (tests). */
    long long mm_aof_written_reploff;     /* Multi-master: the replication offset that is written to the AOF file. */
    long long mm_aof_flush_reploff;       /* Multi-master: the replication offset of the last AOF flush (also offloaded)
                                           * or background fsync job. */
    int key_load_delay;                   /* Delay in microseconds between keys while
                                           * loading aof or rdb. (for testings). negative
                                           * value means fractions of microseconds (on average). */
    /* Pipe and data structures for child -> parent info sharing. */
    int child_info_pipe[2]; /* Pipe used to write the child_info_data. */
    int child_info_nread;   /* Num of bytes of the last read from pipe */
    /* Propagation of commands in AOF / replication */
    serverOpArray also_propagate; /* Additional command to propagate. */
    int replication_allowed;      /* Are we allowed to replicate? */
    /* Logging */
    char *logfile;            /* Path of log file */
    int syslog_enabled;       /* Is syslog enabled? */
    char *syslog_ident;       /* Syslog ident */
    int syslog_facility;      /* Syslog facility */
    int crashlog_enabled;     /* Enable signal handler for crashlog.
                               * disable for clean core dumps. */
    volatile int crashed;     /* True if the server has crashed, used in catClientInfoString
                               * to indicate that no wait for IO threads is needed. */
    int memcheck_enabled;     /* Enable memory check on crash. */
    int use_exit_on_panic;    /* Use exit() on panic and assert rather than
                               * abort(). useful for Valgrind. */
    int log_format;           /* Print log in specific format */
    int log_timestamp_format; /* Timestamp format in log */
    /* Shutdown */
    int shutdown_timeout;    /* Graceful shutdown time limit in seconds. */
    int shutdown_on_sigint;  /* Shutdown flags configured for SIGINT. */
    int shutdown_on_sigterm; /* Shutdown flags configured for SIGTERM. */

    /* Replication (primary) */
    char replid[CONFIG_RUN_ID_SIZE + 1];        /* My current replication ID. */
    char replid2[CONFIG_RUN_ID_SIZE + 1];       /* replid inherited from primary*/
    long long primary_repl_offset;              /* My current replication offset */
    long long second_replid_offset;             /* Accept offsets up to this for replid2. */
    _Atomic(long long) fsynced_reploff_pending; /* Largest replication offset to
                                                 * potentially have been fsynced, applied to
                                                   fsynced_reploff only when AOF state is AOF_ON
                                                   (not during the initial rewrite) */
    long long fsynced_reploff;                  /* Largest replication offset that has been confirmed to be fsynced */
    int replicas_eldb;                          /* Last SELECTed DB in replication output */
    int repl_ping_replica_period;               /* Primary pings the replica every N seconds */
    replBacklog *repl_backlog;                  /* Replication backlog for partial syncs */
    long long repl_backlog_size;                /* Backlog circular buffer size */
    replDataBuf pending_repl_data;              /* Replication data buffer for dual-channel-replication */
    time_t repl_backlog_time_limit;             /* Time without replicas after the backlog
                                                   gets released. */
    time_t repl_no_replicas_since;              /* We have no replicas since that time.
                                                 Only valid if server.replicas len is 0. */
    int repl_min_replicas_to_write;             /* Min number of replicas to write. */
    int repl_min_replicas_max_lag;              /* Max lag of <count> replicas to write. */
    int repl_good_replicas_count;               /* Number of replicas with lag <= max_lag. */
    int repl_diskless_sync;                     /* Primary send RDB to replicas sockets directly. */
    int repl_diskless_load;                     /* Replica parse RDB directly from the socket.
                                                 * see REPL_DISKLESS_LOAD_* enum */
    int repl_diskless_sync_delay;               /* Delay to start a diskless repl BGSAVE. */
    int repl_diskless_sync_max_replicas;        /* Max replicas for diskless repl BGSAVE
                                                 * delay (start sooner if they all connect). */
    int dual_channel_replication;               /* Config used to determine if the replica should
                                                 * use dual channel replication for full syncs. */
    _Atomic(int) replica_bio_disk_save_state;   /* Flag set by the bio thread to indicate that the
                                                 * RDB save to disk has completed, or failed */
    _Atomic(bool) replica_bio_abort_save;       /* Flag set by main thread, used to signal to replica's
                                                 * disk-saving bio thread to abort the save */
    long long bio_stat_net_repl_input_bytes;    /* Used to calculate stat_net_repl_input_bytes on the
                                                 * replica's bio thread without touching main thread vars */
    off_t bio_repl_transfer_size;               /* Used to calculate bio_repl_transfer_size on the
                                                 * replica's bio thread without touching main thread vars */
    off_t bio_repl_transfer_read;               /* Used to calculate bio_repl_transfer_read on the
                                                 * replica's bio thread without touching main thread vars */
    int wait_before_rdb_client_free;            /* Grace period in seconds for replica main channel
                                                 * to establish psync. */
    int debug_pause_after_fork;                 /* Debug param that pauses the main process
                                                 * after a replication fork() (for bgsave). */
    int debug_pause_before_psync;               /* Replica pauses (SIGSTOP) right before
                                                 * sending PSYNC to its primary. */
    size_t repl_buffer_mem;                     /* The memory of replication buffer. */
    list *repl_buffer_blocks;                   /* Replication buffers blocks list
                                                 * (serving replica clients and repl backlog) */
    /* Replication (replica) */
    int active_replica;                                          /* If enabled, this node may accept writes while being a replica. */
    int multi_master_config;                                     /* The multi-master config. */
    int mm_replicaof_no_one;                                     /* The config or the command line has "replicaof no one": the start restores no upstreams. */
    int mm_cluster_replica_writes;                               /* multi-master-cluster-replica-writes: a cluster replica accepts writes of writer clients. */
    int mm_writer_exec;                                          /* A write of a writer client runs on a writer replica (multi-master is on for it). */
    int multi_master;                                            /* Multi-master is active: multi_master_config, and in cluster mode only on a primary. */
    int mm_primary_rules;                                        /* A replica: its primary applies the frames with the multi-master rules (replicationMMRules()). */
    char *mm_cluster_peers;                                      /* multi-master-peers config: "<host>:<port> ...", one node of each peer cluster. */
    list *mm_peer_clusters;                                      /* Cluster mode: one mmPeerCluster (replication.c) for each peer cluster. */
    int mm_cluster_map_interval;                                 /* multi-master-peers-map-interval: seconds between two reads of the slot map of a peer cluster. */
    unsigned long long mm_cluster_moved_rejected;                /* Cluster mode: frames rejected with -MMMOVED, because this node does not own their slot. */
    unsigned long long mm_cluster_moved_frames;                  /* Cluster mode: frames of this node sent again to another node after -MMMOVED. */
    unsigned long long mm_cluster_map_refreshes;                 /* Cluster mode: slot maps read from the peer clusters. */
    unsigned long long mm_cluster_map_reads;                     /* Cluster mode: reads of a slot map of a peer cluster that started. */
    unsigned long long mm_merge_skipped_db_keys;                 /* Keys of a merge RDB in a database that this node does not have. */
    uint64_t **mvcc_slot_flush_clock;                            /* Cluster mode: for each DB, NULL or the flush clock of each slot. */
    int multi_master_no_forward;                                 /* If enabled, do not forward received replay frames. */
    int mm_auto_mesh;                                            /* multi-master-auto-mesh: join and leave a full mesh automatically. */
    dict *rreplay_seen;                                          /* Recent replay frames for dedupe. Key: "<origin-uuid>:<replay-id>" */
    list *rreplay_seen_order;                                    /* FIFO order for replay dedupe eviction. Values are sds keys in rreplay_seen. */
    dict *mm_publish_seen;                                       /* Pub/Sub messages of other origins (MMPUBLISH). Key: origin ID, value: its window. */
    unsigned long long mm_publish_seq;                           /* Sequence number of the last Pub/Sub message of this node. */
    unsigned long long mm_publish_sent;                          /* Pub/Sub messages of the clients of this node sent to the mesh. */
    unsigned long long mm_publish_received;                      /* Pub/Sub messages of other nodes published on this node. */
    unsigned long long mm_publish_copies;                        /* Copies and old Pub/Sub messages of other nodes, dropped. */
    unsigned long long rreplay_seq;                              /* Local replay sequence generator used for outbound RREPLAY. */
    unsigned long long rreplay_boot_seq;                         /* First replay id of this process. A frame of this origin with a lower id is from before the restart. */
    uint64_t mm_frame_clock;                                     /* Highest clock of a frame of this node (AUX mm-frame-clock). */
    char mm_origin_id[CONFIG_RUN_ID_SIZE + 1];                   /* Origin ID in RREPLAY frames. It stays the same after a restart (RDB or config). */
    char *mm_origin_id_config;                                   /* multi-master-origin-id config, or NULL. */
    long long rreplay_pending_max_entries;                       /* Per-upstream pending replay frame queue cap. */
    unsigned long long rreplay_pending_max_memory;               /* Per-upstream pending replay frame queue cap in bytes, 0: automatic. */
    long long mm_ops_max_entries;                                /* Limit of the entries of the partial write logs (0: no limit). */
    long long mm_ops_key_max_entries;                            /* Limit of the entries of the partial write log of one key (0: no limit). */
    unsigned long long mm_ops_keep_memory;                       /* Bytes. Limit of the partial writes that stay after a forced GC for a peer that is away. */
    dict *mvcc_key_clock;                                        /* Key-level LWW clock and tie-break ("<uuid>:<id>") of each key, one entry for each key (replication.c). Key: binary(dbid)+key-bytes, Value: the clock (replicationMMKeyClockEntryClock()). */
    uint64_t mvcc_clock;                                         /* Monotonic local logical clock used by replay frames. */
    int rreplay_exec_depth;                                      /* > 0 while the payload of an RREPLAY frame executes. */
    uint64_t mm_op_ts;                                           /* Clock that the next alsoPropagate() of a local write uses, or 0. */
    uint64_t mm_feed_ts;                                         /* Clock of the command that propagateNow() sends, or 0. */
    int mm_held_links;                                           /* A multi-master link kept frames during a load (canParseCommand(), replicationMMLoadPostpones()). */
    int mm_merging;                                              /* Depth of replicationMergeRdbMVCCState(): a merge of a peer RDB is in progress. */
    int mm_merge_loading;                                        /* 1 from the start of a load that merges into the local data to the end event of the load. */
    int mm_merge_serving;                                        /* A client command runs during a merge: 1 reads and writes, 2 reads only (replicationMMMergeAdmit()). */
    int mm_flow_control;                                         /* multi-master-flow-control: hold client writes while a link to a peer lags. */
    int mm_merge_step_delay;                                     /* Microseconds of sleep for each 1024 steps of a full sync merge (hidden, test only). */
    int mm_epoch_rebuild_step_delay;                             /* Microseconds of sleep for each key of the walk that computes the epoch terms again (hidden, test only). */
    int mm_primary_restart_wait;                                 /* multi-master-primary-restart-wait: ms that a node keeps its primary after its restart notice, 0: none. */
    int mm_flow_max_lag;                                         /* multi-master-flow-max-lag: apply lag (ms) of a link to a peer that holds client writes, 0: none. */
    int mm_apply_delay;                                          /* Microseconds of sleep before each RREPLAY frame (hidden, test only). */
    long long mm_flow_hold_until;                                /* Monotonic time (ms) to which this node holds the writes of its clients. */
    int mm_flow_hold_origins;                                    /* Origin nodes that ask this node to hold now. */
    int mm_flow_loading_peers;                                   /* Peers that load their data now (load notices): no hold for their links. */
    unsigned long long mm_flow_releases;                         /* Releases from peers that ended a hold. */
    unsigned long long mm_flow_hold_clears;                      /* Times the hold requests of the peers were dropped (flow control or multi-master off). */
    int mm_flow_holding;                                         /* 1 while this node holds the writes of its clients. */
    int mm_flow_local;                                           /* 1 while a link of this node lags: it holds its client writes, and asks the mesh to hold unless only links in catch-up with own frames lag. */
    long long mm_flow_hold_start;                                /* Start (ms) of the current hold. */
    unsigned long long mm_flow_holds;                            /* Holds of the client writes. */
    unsigned long long mm_flow_hold_ms;                          /* Time of all ended holds, in ms. */
    unsigned long long mm_flow_postponed;                        /* Client commands that waited for the end of a hold. */
    unsigned long long mm_flow_stalls;                           /* Links that did not get less lag in the stall time: no hold for them. */
    unsigned long long mm_flow_received;                         /* Hold requests from peers. */
    char mm_flow_reason[NET_HOST_PORT_STR_LEN + 16];             /* The link that started the current local lag. */
    int mm_flow_reason_kind;                                     /* Why that link holds: 0 its size, 1 its apply lag, 2 its catch-up. */
    long long mm_flow_link_lag_ms;                               /* The highest apply lag (ms) of a link to a peer at the last check. */
    unsigned long long mm_flow_time_lags;                        /* Links that went above the apply lag mark. */
    unsigned long long mm_flow_size_lags;                        /* Links that went above the size mark (frames or bytes). */
    unsigned long long mm_flow_resumes;                          /* Links that hold the writes again after they did not catch up. */
    unsigned long long mm_flow_catchups;                         /* Links that came back with units without ACK and started a catch-up. */
    long long mm_flow_own_bytes;                                 /* Bytes of own writes in the replication stream (RREPLAY frames of this node). */
    int mm_flow_catchup_links;                                   /* Links in catch-up now. */
    int mm_flow_stalled_peers;                                   /* Peers that are stalled now: no hold for their links. */
    unsigned long long mm_flow_peer_stalls;                      /* Peers that became stalled. */
    unsigned long long mm_flow_guards;                           /* Links that held the writes near the limit that closes them. */
    unsigned long long mm_flow_relay_holds;                      /* Times that a queue near rreplay-pending-max-entries stopped the links that relay frames. */
    int mm_flow_relay_holding;                                   /* Queues that stop the links that relay frames now. */
    int mm_flow_relay_held;                                      /* 1 if a link stopped its input for a queue near its limit (it continues at the end of the hold). */
    unsigned long long mm_relay_source_skipped;                  /* Relayed frames that did not go back to the upstream that sent them. */
    unsigned long long mm_relay_waited;                          /* Frames of removed upstreams that waited for room in the queue of another upstream. */
    int mm_sliced_links;                                         /* A multi-master link stopped its input for this event loop iteration. */
    unsigned long long mm_forkless_frame_waits;                  /* Frames that waited for a key that a forkless save writes. */
    unsigned long long mm_forkless_claim_waits;                  /* Internal writes that waited in the main thread for such a key. */
    unsigned long long mm_link_slices;                           /* Times that a multi-master link stopped its input at the end of its time slice or batch budget. */
    unsigned long long mm_link_iteration_max_us;                 /* The longest time of the multi-master links in one event loop iteration. */
    unsigned long long mm_link_iteration_max_rewinds;            /* The most key rewinds of the multi-master links in one event loop iteration. */
    unsigned long long mm_link_turn_max_us;                      /* The longest time of the multi-master links in one event loop turn (file events and beforeSleep()). */
    unsigned long long mm_link_turn_max_cmds;                    /* The most commands of the multi-master links in one event loop turn. */
    monotime mm_el_turn;                                         /* el_start of the turn in which processEventsWhileBlocked() polled events (mmEventLoopPoll()). */
    monotime mm_el_mark;                                         /* The last poll of events in that turn. */
    monotime mm_el_stop_max;                                     /* The longest time between two polls of events in that turn. */
    monotime mm_log_write;                                       /* Time of this event loop turn in writes to the server log (mm-log-write). */
    int mm_ops_tracking;                                         /* Keys have logs of partial writes (mm_ops.c). */
    int mm_ops_pending;                                          /* Frames of partial writes wait for the end of an input batch (mmOpsFlushPending()). */
    char *mm_owned_keys;                                         /* multi-master-owned-keys: glob patterns of owned keys. */
    char *mm_key_owner;                                          /* multi-master-key-owner: "self" or "<host>:<port>". */
    int mm_owner_timeout;                                        /* multi-master-owner-timeout in milliseconds. */
    int mm_owner_max_blocked;                                    /* multi-master-owner-max-blocked. */
    int mm_kept;                                                 /* The list states and logs of partial writes stay, and multi-master is off. */
    int mm_mute;                                                 /* mm_kept on a node that is no replica: its writes keep their clocks, and no peer or replica gets them (replicationMMMuteWrite()). */
    int mm_mute_depth;                                           /* > 0: multi-master is on for the state of a write of mm_mute (replicationMMMuteBegin()). */
    int mm_mute_skip;                                            /* > 0: what alsoPropagate() gets is no write for mm_mute: its state is done, or it is an expire or an eviction. */
    int mm_list_tracking;                                        /* The list writes of keys have IDs (mm_list.c): multi-master, or a replica of it. */
    unsigned long long mm_key_state_lookups;                     /* Lookups of the key state of multi-master: the key clock table and the pending epoch changes. */
    int mm_local_removes;                                        /* The call that runs now does not go to the replicas: its removes are no deletes (replicationMMKeyRemovedHere()). */
    int mm_unit_work;                                            /* A multi-master step waits for the end of the execution unit (mmEpochSettle(), mmListUnitEnd(), replicationMMModuleRemovesEnd()). */
    int mm_content_tracking;                                     /* The content of hashes, sets, sorted sets and streams is in the MM digest (mm_content.c). */
    uint64_t *mvcc_db_flush_clock;                               /* For each DB: clock of the last FLUSHDB/FLUSHALL. A key is never older than this clock. Not in cluster mode. */
    dict *mvcc_elems_table;                                      /* Element clocks of hashes, sets and sorted sets, and the reset clock of lists and streams. */
    unsigned long long mvcc_sequence_repairs;                    /* Full values of lists and streams sent after a concurrent write. */
    unsigned long long mm_stream_group_clocks;                   /* Clocks of XGROUP CREATE that this node keeps (mvccStreamGroupChanged()). */
    unsigned long long mm_stream_last_ids;                       /* Writes in the last-ID registers of the streams (mvccStreamLastAdd()). */
    unsigned long long stat_mm_stream_inserts;                   /* Stream entries of other nodes added below the last ID of the stream. */
    unsigned long long stat_mm_stream_tag_conflicts;             /* Known origins with the same stream tag as this node. */
    unsigned long long mvcc_type_conflicts;                      /* Replayed writes to a key of another type, resolved with LWW. */
    unsigned long long mvcc_clock_ahead_frames;                  /* Frames with a clock more than MVCC_CLOCK_AHEAD_WARN_US ahead of the local time. */
    unsigned long long mvcc_bad_clock_frames;                    /* RREPLAY frames refused for a clock that is not valid (mvccClockValid()). */
    unsigned long long mvcc_bad_clocks;                          /* Clock inputs refused as not valid: frames, RDB, AOF, MVCCSTATE, MVCCRESTORE, REPLCONF. */
    dict *mm_origin_progress;                                    /* Progress of each origin on this node. Key: origin ID, value: mmOriginProgress (replication.c). */
    dict *mm_applied;                                            /* Highest replay id that this node processed for each other origin. Key: origin ID, value: uint64_t pointer. */
    unsigned long long mm_applied_own;                           /* Highest replay id of a frame of this node, for the current origin ID. */
    uint64_t mvcc_digest;                                        /* XOR of a hash of (key, key clock, tie-break) for each key clock. */
    int mm_divergence_repair;                                    /* If enabled, a confirmed divergence starts a full sync with merge. */
    int mm_remove_deleted_keys;                                  /* If enabled, a merge finds the keys that a node deleted while its peer was away. */
    int mm_hold_tombstones;                                      /* The GC by age keeps the tombstones that a peer can lack. */
    int mm_divergence_confirm_time;                              /* Seconds that a digest difference at the same progress must stay before it is a divergence. */
    int mm_max_clock_skew;                                       /* Milliseconds. A node whose clock is farther from the median clock of its peers refuses local writes. 0: off. */
    int mm_set_conflict;                                         /* MM_SET_CONFLICT_*: the winner of a concurrent add and remove of a set member. */
    int mm_max_clock_ahead;                                      /* Milliseconds. A peer clock that is more than this ahead of the local time is not applied (replicationMMClockAheadHolds()). 0: off. */
    unsigned long long mm_clock_ahead_refused;                   /* Frames and clock heartbeats on hold and merges refused because of mm-max-clock-ahead. */
    long long mm_clock_skew_us;                                  /* Wall clock of this node minus the median wall clock of this node and its peers, the part that the samples prove (each sample less half of its round trip time). */
    int mm_clock_skew_peers;                                     /* Peers with a wall clock sample in mm_clock_skew_us. */
    int mm_clock_skew_refusing;                                  /* 1 while local writes are refused because of mm-max-clock-skew. */
    unsigned long long mm_clock_skew_refused_writes;             /* Local writes refused because of mm-max-clock-skew. */
    int mm_dead_node_timeout;                                    /* Seconds without a sign of a node of the mesh before a majority of the nodes removes it. 0: off. */
    int mm_min_peers;                                            /* Peers that a multi-master node must reach to accept local writes. 0: off. */
    int mm_min_peers_max_lag;                                    /* Seconds since the last input of a peer link for which the peer still counts as reachable. */
    int mm_reachable_peers;                                      /* Peers (origins) with input on a link in the last mm_min_peers_max_lag seconds. */
    int mm_isolated;                                             /* 1 while local writes are refused because of multi-master-min-peers. */
    unsigned long long mm_isolated_rejected;                     /* Local writes refused because of multi-master-min-peers. */
    unsigned long long mm_divergence_detected;                   /* Confirmed divergences with a peer. */
    unsigned long long mm_divergence_repairs;                    /* Repair syncs that this node asked for after a divergence. */
    unsigned long long mm_first_contact_requests;                /* Merge requests to new upstreams for the writes from before the link. */
    unsigned long long mm_readd_continued;                       /* Re-added upstreams of the same process that continued their link without a merge. */
    unsigned long long mm_first_contact_merges;                  /* Merge sessions from peers that have this node as upstream (REPLCONF mm-first-contact: older writes, lost frames of a one-way link, merge push). */
    unsigned long long mm_session_fallbacks;                     /* Failed merge sessions from an upstream of this node that became a full sync with merge (a primary switch). */
    unsigned long long mm_merge_asks[5];                         /* Merge asks of peers that this node got (mm-repair-request or REPLICAOF on a forward link, mm-first-contact, mm-repair), by reason (MM_ASK_*). */
    unsigned long long mm_restart_merge_requests;                /* Merge requests to upstreams whose new process lacks frames that an earlier process acknowledged (+MMDATAFRESH). */
    unsigned long long mm_merge_push_requests;                   /* Merge pushes: requests to upstreams to merge from this node after a merge with changes. */
    int mm_own_replid;                                           /* 1 if server.replid is the own ID of this node (MM): no other node has this history. */
    unsigned long long mm_merge_changes_last;                    /* Changes that the last full sync with merge made to the local data. */
    long long mm_merge_last_ms;                                  /* Time of the merge step of the last full sync with merge. */
    unsigned long long mm_merge_replid_changes;                  /* Merges with changes: each one gave this node a new replication ID. */
    unsigned long long mm_merge_served_cmds;                     /* Client commands that ran during a full sync with merge. */
    unsigned long long mm_merge_held_cmds;                       /* Client commands that waited for the end of a merge (a key of the merge, or a command that can use any key). */
    unsigned long long mm_merge_module_held_keys;                /* Keys and commands on hold of a merge that a module used in a served command, out of its key specs. */
    long long mm_merge_held_max_ms;                              /* The longest wait of a held client command of a merge (ms). */
    unsigned long long mm_merge_fast_keys;                       /* Keys of merges without local state, taken without the compare of the two sides. */
    unsigned long long mm_merge_bulk_loads;                      /* Merges into a node with few keys that took the key clocks of the peer RDB as a whole. */
    unsigned long long mm_merge_bulk_keys;                       /* Keys of these merges added without a merge step of their own. */
    unsigned long long mm_merge_elems_moved;                     /* Peer element entries that a merge moved to a key without a copy. */
    unsigned long long mm_merge_elems_decoded;                   /* Element entries that merges decoded (peer entries, one decode each). */
    unsigned long long mm_merge_hold_lazy_frees;                 /* Tables of the keys on hold of a merge freed in the lazy free thread. */
    unsigned long long mm_kept_replica_psyncs;                   /* PSYNCs accepted with the ID that a replica followed when a merge changed the
                                                                    ID of this node (the primary of this node, not disconnected by the merge). */
    unsigned long long mm_kept_replica_restart_psyncs;           /* Of mm_kept_replica_psyncs: PSYNCs of a new process of a kept replica after its
                                                                    clean restart (REPLCONF mm-restart and mm-restart-token). */
    unsigned long long mm_switch_psyncs;                         /* PSYNCs of a replica after its primary switch, continued without a full sync (+MMSWITCH). */
    unsigned long long mm_switch_refused;                        /* PSYNCs with MM-SWITCH that needed a full sync with merge. */
    unsigned long long mm_switch_continues;                      /* Primary switches of this node continued without a full sync. */
    unsigned long long mm_switch_dropped;                        /* Frames of the stream after a primary switch that the cover showed as copies. */
    unsigned long long mm_merge_filter_rdbs;                     /* RDBs for a full sync with merge without the keys that the replica has (PSYNC MM-COVER). */
    unsigned long long mm_merge_filter_refused;                  /* PSYNC MM-COVER requests that got an RDB with all keys. */
    unsigned long long mm_merge_session_import_rdbs;             /* Merge session RDBs without the data of the importing slots. */
    unsigned long long mm_merge_filter_shared;                   /* Filtered RDBs for more than one replica (the lowest cover of each origin). */
    unsigned long long mm_merge_filter_gc_holds;                 /* GC cycles (each second) whose cutoff stopped at the cover of a replica that waits for its filtered RDB. */
    unsigned long long mm_snapshot_check_failures;               /* Forkless saves whose check of the multi-master state failed (mm_snapshot.c). */
    unsigned long long mm_snapshot_restarts;                     /* Forkless saves that multi-master stopped and started again later. */
    unsigned long long mm_aof_forkless_rewrites;                 /* AOF rewrites that started without a fork. */
    int mm_snapshot_use_fork;                                    /* The next save uses fork: the check of the last forkless save failed. */
    unsigned long long mm_sync_files;                            /* Full syncs without a fork, by a temporary file (mm_sync_file.c). */
    unsigned long long mm_sync_file_no_space;                    /* Full syncs that used fork because the disk had too little free space for the file. */
    unsigned long long mm_sync_file_failed;                      /* Full syncs without a fork that stopped with an error. */
    unsigned long long mm_sync_file_disk_full;                   /* Of mm_sync_file_failed: the disk became full. */
    unsigned long long mm_merged_feeds;                          /* MVCCSTATE commands with merged keys that this node sent. */
    unsigned long long mm_merged_fallbacks;                      /* Merges with changes that could not go to the plain replicas in the stream. */
    unsigned long long mm_merged_applied;                        /* Merged keys that this node applied from its primary. */
    unsigned long long mm_merge_kept_syncs;                      /* Full syncs that a merge with changes of this node did not stop. */
    unsigned long long mm_merge_dropped_syncs;                   /* Replicas whose full sync a merge with changes of this node stopped. */
    int mm_sync_use_fork;                                        /* The next full sync uses fork: the last one without a fork failed. */
    unsigned long long mm_merge_kept_rdb_children;               /* Full syncs with merge that kept the RDB child (a small received RDB). */
    unsigned long long mm_merge_filtered;                        /* Full syncs with merge of this node from a filtered peer RDB. */
    unsigned long long mm_merge_filtered_keys;                   /* Keys in the filtered peer RDBs. */
    unsigned long long mm_merge_filtered_skipped;                /* Keys that the peers left out of their filtered RDBs. */
    unsigned long long mm_primary_restart_notices;               /* Restart notices (+MMRESTART) received from upstreams. */
    unsigned long long mm_primary_restart_waits;                 /* Restarts of the primary for which this node kept the primary and waited. */
    unsigned long long mm_primary_restart_timeouts;              /* Waits that ended without the primary: the next upstream became the primary. */
    int mm_loaded_shutdown_save;                                 /* 1 if the RDB loaded at startup was the last save before a shutdown of this node. */
    int mm_restart_repair;                                       /* Repair after a restart that can have lost queued frames: 0 none, 1 merge from each upstream, 2 the upstreams merge from this node. */
    uint64_t mvcc_gc_progress_clock;                             /* Last clock up to which each node of the mesh applied all frames. 0 if not known. */
    unsigned long long rreplay_relay_skipped;                    /* Frames not relayed to the upstreams, because the mesh is closed. */
    unsigned long long rreplay_stale_relayed;                    /* Frames that were stale here and were relayed, so that all nodes process them. */
    unsigned long long rreplay_progress_dropped;                 /* Copies of frames that the progress of the direct link of the origin shows as processed. */
    unsigned long long rreplay_range_dropped;                    /* Copies of frames that the processed replay id ranges of the origin show as processed. */
    unsigned long long rreplay_ranges_overflow;                  /* Oldest processed replay id ranges removed because an origin had too many ranges. */
    unsigned long long mm_expire_sent;                           /* Expires of this node sent to the peers as MMEXPIRED frames. */
    unsigned long long mm_expire_skipped;                        /* Expires of this node not sent: the node had all frames older than the expire time. */
    unsigned long long mm_expire_received;                       /* MMEXPIRED frames of the peers applied on this node. */
    unsigned long long mm_expire_split;                          /* Expires of keys with a write newer than the expire: the newer writes stay. */
    long long mm_expire_same_when;                               /* The expire time of an MMEXPIRED that this node applies as its own expire (no frame), or -1. */
    list *mm_expire_pending;                                     /* Keys of local writes with a clock after the TTL of the key (replicationMMExpirePendingRun()). */
    int mm_expire_hold;                                          /* > 0: a replayed write holds the lazy expire of some keys (replicationMMExpireHeld()). */
    int mm_field_expire_hold;                                    /* > 0: hash fields do not expire by time (a field TTL register, spec 017). */
    unsigned long long rreplay_relay_tree_skipped;               /* Relays to an upstream that the link-state tree of the origin made unnecessary. */
    long long mvcc_rdb_clock_max_entries;                        /* Deprecated, no effect: each RDB has all key clocks. */
    long long mvcc_tombstone_max_age;                            /* Seconds. MVCC clocks of deleted keys and elements older than this are removed. 0: never. */
    unsigned long long mvcc_tombstone_max_memory;                /* Bytes. Above it the GC removes the oldest tombstones and element clocks. 0: no limit. */
    unsigned long long mvcc_rdb_clock_entries_dropped_last_save; /* Deprecated, always 0: no save drops key clocks. */
    char *primary_user;                                          /* AUTH with this user and primary_auth with primary */
    sds primary_auth;                                            /* AUTH with this password with primary */
    char *primary_host;                                          /* Hostname of primary */
    int primary_port;                                            /* Port of primary */
    int repl_timeout;                                            /* Timeout after N seconds of primary idle */
    client *primary;                                             /* Client that is primary for this replica */
    uint64_t rdb_client_id;                                      /* Rdb client id as it defined at primary side */
    struct {
        connection *conn;
        char replid[CONFIG_RUN_ID_SIZE + 1];
        long long reploff;
        long long read_reploff;
        int dbid;
    } repl_provisional_primary;
    client *cached_primary;               /* Cached primary to be reused for PSYNC. */
    rio *loading_rio;                     /* Pointer to the rio object currently used for loading data. */
    int repl_syncio_timeout;              /* Timeout for synchronous I/O calls */
    int repl_state;                       /* Replication status if the instance is a replica */
    int repl_rdb_channel_state;           /* State of the replica's rdb channel during dual-channel-replication */
    off_t repl_transfer_size;             /* Size of RDB to read from primary during sync. */
    off_t repl_transfer_read;             /* Amount of RDB read from primary during sync. */
    off_t repl_transfer_last_fsync_off;   /* Offset when we fsync-ed last time. */
    connection *repl_transfer_s;          /* Replica -> Primary SYNC connection */
    connection *repl_rdb_transfer_s;      /* Primary FULL SYNC connection (RDB download) */
    int repl_transfer_fd;                 /* Replica -> Primary SYNC temp file descriptor */
    char *repl_transfer_tmpfile;          /* Replica-> Primary SYNC temp file name */
    _Atomic(time_t) repl_transfer_lastio; /* Unix time of the latest read, for timeout */
    int repl_serve_stale_data;            /* Serve stale data when link is down? */
    int repl_replica_ro;                  /* Replica is read only? */
    int repl_replica_ignore_maxmemory;    /* If true replicas do not evict. */
    time_t repl_down_since;               /* Unix time at which link with primary went down */
    int repl_disable_tcp_nodelay;         /* Disable TCP_NODELAY after SYNC? */
    int repl_mptcp;                       /* Use Multipath TCP for replica on client side */
    int replica_priority;                 /* Reported in INFO and used by Sentinel. */
    int replica_announced;                /* If true, replica is announced by Sentinel */
    int replica_announce_port;            /* Give the primary this listening port. */
    char *replica_announce_ip;            /* Give the primary this ip address. */
    int propagation_error_behavior;       /* Configures the behavior of the replica
                                           * when it receives an error on the replication stream */
    int repl_ignore_disk_write_error;     /* Configures whether replicas panic when unable to
                                           * persist writes to AOF. */

    int repl_compression_advertised;             /* Compression algorithm advertised in the current upstream
                                                  * handshake, or REPL_COMPRESSION_CAPA_UNKNOWN before REPLCONF capa. */
    struct streamPushReader *repl_stream_reader; /* Decoder for the upstream command stream, or NULL for plaintext. */

    /* The following two fields is where we store primary PSYNC replid/offset
     * while the PSYNC is in progress. At the end we'll copy the fields into
     * the server->primary client structure. */
    char primary_replid[CONFIG_RUN_ID_SIZE + 1];   /* Primary PSYNC runid. */
    long long primary_initial_offset;              /* Primary PSYNC offset. */
    bool primary_initial_offset_in_rdb;            /* Set on +FULLRESYNC <replid> -1: start offset
                                                    * comes from the RDB repl-offset aux field. */
    int repl_replica_lazy_flush;                   /* Lazy FLUSHALL before loading DB? */
    monotime repl_full_sync_start_time;            /* Monotonic time when full sync started. */
    long long repl_full_sync_complete_duration_ms; /* Duration of the last successful full sync in ms. */
    /* Import Mode */
    int import_mode; /* If true, server is in import mode and forbid expiration and eviction. */
    /* Synchronous replication. */
    list *clients_waiting_acks; /* Clients waiting in WAIT or WAITAOF. */
    int get_ack_from_replicas;  /* If true we send REPLCONF GETACK. */
    /* Limits */
    unsigned int maxclients;                    /* Max number of simultaneous clients */
    unsigned int maxclients_reserved;           /* Client connection slots reserved for priority subnets */
    char *priority_subnets;                     /* Raw priority-subnets string config */
    anetSubnet *priority_subnets_array;         /* Compiled priority subnets array */
    int priority_subnets_count;                 /* Count of compiled priority subnets */
    unsigned long long maxmemory;               /* Max number of memory bytes to use */
    ssize_t maxmemory_clients;                  /* Memory limit for total client buffers */
    ssize_t maxmemory_scripts;                  /* Memory limit for cached EVAL scripts */
    int maxmemory_policy;                       /* Policy for key eviction */
    int maxmemory_samples;                      /* Precision of random sampling */
    int maxmemory_eviction_tenacity;            /* Aggressiveness of eviction processing */
    long long proto_max_bulk_len;               /* Protocol bulk length maximum size. */
    int oom_score_adj_values[CONFIG_OOM_COUNT]; /* Linux oom_score_adj configuration */
    int oom_score_adj;                          /* If true, oom_score_adj is managed */
    int disable_thp;                            /* If true, disable THP by syscall */
    /* Blocked clients */
    unsigned int blocked_clients; /* # of clients executing a blocking cmd.*/
    unsigned int blocked_clients_by_type[BLOCKED_NUM];
    list *unblocked_clients; /* list of clients to unblock before next loop */
    list *ready_keys;        /* List of readyList structures for BLPOP & co */
    /* Client side caching. */
    unsigned int tracking_clients;  /* # of clients with tracking enabled.*/
    size_t tracking_table_max_keys; /* Max number of keys in tracking table. */
    list *tracking_pending_keys;    /* tracking invalidation keys pending to flush */
    list *pending_push_messages;    /* pending publish or other push messages to flush */
    /* Sort parameters - qsort_r() is only available under BSD so we
     * have to take this state global, in order to pass it to sortCompare() */
    int sort_desc;
    int sort_alpha;
    int sort_bypattern;
    int sort_store;
    /* Zip structure config, see redis.conf for more information  */
    size_t hash_max_listpack_entries;
    size_t hash_max_listpack_value;
    size_t set_max_intset_entries;
    size_t set_max_listpack_entries;
    size_t set_max_listpack_value;
    size_t zset_max_listpack_entries;
    size_t zset_max_listpack_value;
    size_t hll_sparse_max_bytes;
    size_t stream_node_max_bytes;
    long long stream_node_max_entries;
    /* List parameters */
    int list_max_listpack_size;
    int list_compress_depth;
    /* time cache */
    _Atomic(time_t) unixtime;     /* Unix time sampled every cron cycle. */
    time_t timezone;              /* Cached timezone. As set by tzset(). */
    _Atomic(int) daylight_active; /* Currently in daylight saving time. */
    mstime_t mstime;              /* 'unixtime' in milliseconds. */
    ustime_t ustime;              /* 'unixtime' in microseconds. */
    mstime_t cmd_time_snapshot;   /* Time snapshot of the root execution nesting. */
    size_t blocking_op_nesting;   /* Nesting level of blocking operation, used to reset blocked_last_cron. */
    long long blocked_last_cron;  /* Indicate the mstime of the last time we did cron jobs from a blocking operation */
    /* Pubsub */
    kvstore *pubsub_channels;      /* Map channels to list of subscribed clients */
    dict *pubsub_patterns;         /* A dict of pubsub_patterns */
    int notify_keyspace_events;    /* Events to propagate via Pub/Sub. This is an
                                      xor of NOTIFY_... flags. */
    kvstore *pubsubshard_channels; /* Map shard channels in every slot to list of subscribed clients */
    unsigned int pubsub_clients;   /* # of clients in Pub/Sub mode */
    unsigned int watching_clients; /* # of clients are watching keys */
    /* Cluster */
    int cluster_enabled;                                   /* Is cluster enabled? */
    int cluster_port;                                      /* Set the cluster port for a node. */
    mstime_t cluster_node_timeout;                         /* Cluster node timeout. */
    mstime_t cluster_ping_interval;                        /* A debug configuration for setting how often cluster nodes send ping messages. */
    int cluster_message_gossip_perc;                       /* A configuration for setting the percentage of peer nodes to be gossiped in ping/pong messages. */
    char *cluster_configfile;                              /* Cluster auto-generated config file name. */
    int cluster_configfile_save_behavior;                  /* Cluster config file save behavior. */
    _Atomic(int) cluster_config_save_status;               /* Status of cluster config save. */
    _Atomic(time_t) cluster_config_last_save_time;         /* Unix time of last successful cluster config save. */
    struct clusterState *cluster;                          /* State of the cluster */
    int cluster_migration_barrier;                         /* Cluster replicas migration barrier. */
    int cluster_allow_replica_migration;                   /* Automatic replica migrations to orphaned primaries and from empty primaries */
    int cluster_replica_validity_factor;                   /* Replica max data age for failover. */
    int cluster_require_full_coverage;                     /* If true, put the cluster down if
                                                              there is at least an uncovered slot.*/
    int cluster_replica_no_failover;                       /* Replica failover policy (NO/YES/IF_EMPTY). */
    char *cluster_announce_ip;                             /* IP address to announce on cluster bus. */
    char *cluster_announce_client_ipv4;                    /* IPv4 for clients, to announce on cluster bus. */
    char *cluster_announce_client_ipv6;                    /* IPv6 for clients, to announce on cluster bus. */
    char *cluster_announce_hostname;                       /* hostname to announce on cluster bus. */
    char *cluster_announce_human_nodename;                 /* Human readable node name assigned to a node. */
    int cluster_preferred_endpoint_type;                   /* Use the announced hostname when available. */
    int cluster_announce_port;                             /* base port to announce on cluster bus. */
    int cluster_announce_tls_port;                         /* TLS port to announce on cluster bus. */
    int cluster_announce_bus_port;                         /* bus port to announce on cluster bus. */
    int cluster_announce_client_port;                      /* TCP port for clients to announce on cluster bus. */
    int cluster_announce_client_tls_port;                  /* TLS port for clients to announce on cluster bus. */
    int cluster_module_flags;                              /* Set of flags that modules are able
                                                              to set in order to suppress certain
                                                              native Redis Cluster features. Check the
                                                              VALKEYMODULE_CLUSTER_FLAG_*. */
    int cluster_allow_reads_when_down;                     /* Are reads allowed when the cluster
                                                            is down? */
    int cluster_config_file_lock_fd;                       /* cluster config fd, will be flocked. */
    unsigned long long cluster_link_msg_queue_limit_bytes; /* Memory usage limit on individual link msg queue */
    int cluster_drop_packet_filter;                        /* Debug config that allows tactically
                                                            * dropping packets of a specific type */
    unsigned long cluster_blacklist_ttl;                   /* Duration in seconds that a node is denied re-entry into
                                                            * the cluster after it is forgotten with CLUSTER FORGET. */
    sds hash_seed;                                         /* Configurable DB hash seed */
    int cluster_slot_stats_enabled;                        /* Cluster slot usage statistics tracking enabled. */
    mstime_t cluster_mf_timeout;                           /* Milliseconds to do a manual failover. */
    unsigned int cluster_replica_priority;                 /* Replica priority from cluster-replica-priority. */
    unsigned long cluster_slot_migration_log_max_len;      /* Maximum count of migrations to display in the
                                                            * migration log, after which we will clear finished
                                                            * migrations. */
    ssize_t slot_migration_max_failover_repl_bytes;        /* Maximum amount of in flight bytes for a slot migration
                                                            * failover to be attempted. */
    int slot_migration_pipe_read;                          /* Slot migration pipe used to transfer the slots data */
    int slot_migration_child_exit_pipe;                    /* Used by the slot migration parent allow child exit. */
    connection *slot_migration_pipe_conn;                  /* Connection of the slot migration target client. The slot
                                                            * snapshot data read from the pipe is written to it. */
    char *slot_migration_pipe_buff;                        /* In slot migration, this buffer holds slot snapshot data. */
    ssize_t slot_migration_pipe_bufflen;                   /* that was read from the slot migration pipe. */
    /* Debug config that goes along with cluster_drop_packet_filter. When set, the link is closed on packet drop. */
    uint32_t debug_cluster_close_link_on_packet_drop : 1;
    /* Debug config to control the random ping. When set, we will disable the random ping in clusterCron. */
    uint32_t debug_cluster_disable_random_ping : 1;
    /* Debug config to control the reconnection. When set, we will disable the reconnection in clusterCron. */
    uint32_t debug_cluster_disable_reconnection : 1;
    /* Debug config to expose intermediary slot migration states. */
    uint32_t debug_slot_migration_prevent_pause : 1;
    uint32_t debug_slot_migration_prevent_failover : 1;
    uint32_t debug_slot_migration_mm_no_applied : 1;
    /* Multi-master debug config: when set, the old MVCC state is not removed (tombstone GC). */
    uint32_t debug_mm_no_merged : 1; /* DEBUG MM-MERGED-CAPA 0: this replica does not tell that it applies MVCCSTATE MERGED. */
    uint32_t debug_mm_gc_pause : 1;
    uint32_t debug_mm_switch_oldest : 1; /* A primary switch without a full sync starts at the oldest position of the stream. */
    /* Multi-master debug config: when set, the slot maps of the peer clusters are not refreshed. */
    uint32_t debug_mm_map_pause : 1;
    /* Multi-master debug config: a wall clock reply of an upstream is handled as if it arrived this many us later. */
    long long debug_mm_wallclock_reply_delay;
    /* Multi-master debug config: this many asks for a repair sync (+MMREPAIR replies) are lost, as on a link that closes. */
    int debug_mm_repair_reply_drop;
    /* Multi-master debug config: the repair queue starts no sync, and a queued sync waits. */
    uint32_t debug_mm_repair_pause : 1;
    /* Multi-master debug config: this many merge confirmations (REPLCONF mm-merged) are lost, and their link closes. */
    int debug_mm_merged_lose;
    int debug_mm_merged_lose_port;
    /* Multi-master debug config: this many merge sessions of this node fail when the RDB transfer starts. */
    int debug_mm_session_fail;
    long long debug_mm_session_disk_bytes; /* DEBUG MM-SESSION-DISK: the next merge session cannot write more to its file. */
    int debug_mm_session_disk_ms;          /* The time of the write that fails. */
    /* Multi-master debug config: act as an older version for the repair request: send REPLICAOF and no merge session on
     * a two-way link, and refuse REPLCONF mm-repair-request as an unknown option. 2: also refuse REPLCONF mm-first-contact. */
    int debug_mm_repair_request_off;
    int debug_mm_heartbeat_off;
    int debug_mm_origin_reply_drop; /* Multi-master debug config: the forward link to the upstream with this port ignores +MMORIGIN (0: none). */
    int debug_mm_merge_cover_off; /* Multi-master debug config: send no MM-COVER with PSYNC (an RDB with all keys). */
    int debug_mm_merge_per_key;   /* Multi-master debug config: a merge into a node with few keys merges each key (no bulk load). */
    int debug_mm_merge_load_delay; /* Multi-master debug config: ms that the load of a merge waits at its start, with events. */
    /* Multi-master debug config: this many frames of the stream of the primary are dropped without a process. */
    int debug_mm_stream_drop;
    sds debug_mm_frame_reject; /* DEBUG MM-FRAME-REJECT: the original name of a command that peer frames may not carry. */
    /* Debug config to override the failover delay (in ms). */
    int debug_cluster_failover_delay;
    /* Debug config to force the next failover election to run in a specific
     * epoch (testing only). -1 means don't override; consumed once. */
    long long debug_cluster_failover_epoch;
    sds cached_cluster_slot_info[CACHE_CONN_TYPE_MAX]; /* Index in array is a bitwise or of CACHE_CONN_TYPE_* */
    /* Scripting */
    mstime_t busy_reply_threshold;  /* Script / module timeout in milliseconds */
    int pre_command_oom_state;      /* OOM before command (script?) was started */
    int script_disable_deny_script; /* Allow running commands marked "noscript" inside a script. */
    int lua_enable_insecure_api;    /* Config to enable insecure api */
    int lua_insecure_api_current;   /* Current value of if insecure apis are enabled, used to determine if flush is needed. */
    /* Lazy free */
    int lazyfree_lazy_eviction;
    int lazyfree_lazy_expire;
    int lazyfree_lazy_server_del;
    int lazyfree_lazy_user_del;
    int lazyfree_lazy_user_flush;
    /* Latency monitor */
    long long latency_monitor_threshold;
    dict *latency_events;
    /* ACLs */
    char *acl_filename;           /* ACL Users file. NULL if not configured. */
    unsigned long acllog_max_len; /* Maximum length of the ACL LOG list. */
    sds requirepass;              /* Remember the cleartext password set with
                                     the old "requirepass" directive for
                                     backward compatibility with Redis <= 5. */
    int acl_pubsub_default;       /* Default ACL pub/sub channels flag */
    aclInfo acl_info;             /* ACL info */
    /* Assert & bug reporting */
    int watchdog_period; /* Software watchdog period in ms. 0 = off */
    /* System hardware info */
    size_t system_memory_size; /* Total memory in system as reported by OS */
    /* TLS Configuration */
    int tls_cluster;
    int tls_replication;
    int tls_auth_clients;
    serverTLSContextConfig tls_ctx_config;
    long long tls_server_cert_expire_time;
    long long tls_server_alt_cert_expire_time;
    long long tls_client_cert_expire_time;
    long long tls_ca_cert_expire_time;
    sds tls_server_cert_serial;
    sds tls_server_alt_cert_serial;
    sds tls_client_cert_serial;
    sds tls_ca_cert_serial;
    serverUnixContextConfig unix_ctx_config;
    serverRdmaContextConfig rdma_ctx_config;
    /* cpu affinity */
    char *server_cpulist;         /* cpu affinity list of server main/io thread. */
    char *bio_cpulist;            /* cpu affinity list of bio thread. */
    char *aof_rewrite_cpulist;    /* cpu affinity list of aof rewrite process. */
    char *bgsave_cpulist;         /* cpu affinity list of bgsave process. */
    char *slot_migration_cpulist; /* cpu affinity list of slot migration process. */
    /* Sentinel config */
    struct sentinelConfig *sentinel_config; /* sentinel config to load at startup time. */
    /* Coordinate failover info */
    mstime_t failover_end_time;              /* Deadline for failover command. */
    int force_failover;                      /* If true then failover will be forced at the
                                              * deadline; otherwise, failover is aborted. */
    char *target_replica_host;               /* Failover target host. If null during a
                                              * failover then any replica can be used. */
    int target_replica_port;                 /* Failover target port */
    int failover_state;                      /* Failover state */
    int cluster_allow_pubsubshard_when_down; /* Is pubsubshard allowed when the cluster
                                                is down, doesn't affect pubsub global. */
    long reply_buffer_peak_reset_time;       /* The amount of time (in milliseconds) to wait between reply buffer peak resets */
    int reply_buffer_resizing_enabled;       /* Is reply buffer resizing enabled (1 by default) */
    sds availability_zone;                   /* When run in a cloud environment we can configure the availability zone it is running in */
    /* Local environment */
    char *locale_collate;
    char *debug_context; /* A free-form string that has no impact on server except being included in a crash report. */
    int debug_force_tls_write_error;
    /* Hot key detection parameters */
    int hotkeys_sampling_percentage; /* Percentage (1-100) of key accesses sampled for hot-key detection. */
    int hotkeys_top_k;               /* Number of top keys to track (Space-Saving K); 0 disables detection. */
    int hotkeys_window_seconds;      /* Length of the QPS accounting window in seconds. */
    struct spaceSavingManager *hotkeys_manager;
};

#define MAX_KEYS_BUFFER 256

typedef struct {
    int pos;   /* The position of the key within the client array */
    int flags; /* The flags associated with the key access, see
                  CMD_KEY_* for more information */
} keyReference;

/* A result structure for the various getkeys function calls. It lists the
 * keys as indices to the provided argv. This functionality is also re-used
 * for returning channel information.
 */
typedef struct {
    int numkeys;                           /* Number of key indices return */
    int size;                              /* Available array size */
    keyReference *keys;                    /* Key indices array, points to keysbuf or heap */
    keyReference keysbuf[MAX_KEYS_BUFFER]; /* Pre-allocated buffer, to save heap allocations */
} getKeysResult;

static inline void initGetKeysResult(getKeysResult *result) {
    result->numkeys = 0;
    result->size = MAX_KEYS_BUFFER;
    result->keys = NULL;
}

/* Key specs definitions.
 *
 * Brief: This is a scheme that tries to describe the location
 * of key arguments better than the old [first,last,step] scheme
 * which is limited and doesn't fit many commands.
 *
 * There are two steps:
 * 1. begin_search (BS): in which index should we start searching for keys?
 * 2. find_keys (FK): relative to the output of BS, how can we will which args are keys?
 *
 * There are two types of BS:
 * 1. index: key args start at a constant index
 * 2. keyword: key args start just after a specific keyword
 *
 * There are two kinds of FK:
 * 1. range: keys end at a specific index (or relative to the last argument)
 * 2. keynum: there's an arg that contains the number of key args somewhere before the keys themselves
 */

/* WARNING! Must be synced with generate-command-code.py and ValkeyModuleKeySpecBeginSearchType */
typedef enum {
    KSPEC_BS_INVALID = 0, /* Must be 0 */
    KSPEC_BS_UNKNOWN,
    KSPEC_BS_INDEX,
    KSPEC_BS_KEYWORD
} kspec_bs_type;

/* WARNING! Must be synced with generate-command-code.py and ValkeyModuleKeySpecFindKeysType */
typedef enum {
    KSPEC_FK_INVALID = 0, /* Must be 0 */
    KSPEC_FK_UNKNOWN,
    KSPEC_FK_RANGE,
    KSPEC_FK_KEYNUM
} kspec_fk_type;

/* WARNING! This struct must match ValkeyModuleCommandKeySpec */
typedef struct {
    /* Declarative data */
    const char *notes;
    uint64_t flags;
    kspec_bs_type begin_search_type;
    union {
        struct {
            /* The index from which we start the search for keys */
            int pos;
        } index;
        struct {
            /* The keyword that indicates the beginning of key args */
            const char *keyword;
            /* An index in argv from which to start searching.
             * Can be negative, which means start search from the end, in reverse
             * (Example: -2 means to start in reverse from the penultimate arg) */
            int startfrom;
        } keyword;
    } bs;
    kspec_fk_type find_keys_type;
    union {
        /* NOTE: Indices in this struct are relative to the result of the begin_search step!
         * These are: range.lastkey, keynum.keynumidx, keynum.firstkey */
        struct {
            /* Index of the last key.
             * Can be negative, in which case it's not relative. -1 indicating till the last argument,
             * -2 one before the last and so on. */
            int lastkey;
            /* How many args should we skip after finding a key, in order to find the next one. */
            int keystep;
            /* If lastkey is -1, we use limit to stop the search by a factor. 0 and 1 mean no limit.
             * 2 means 1/2 of the remaining args, 3 means 1/3, and so on. */
            int limit;
        } range;
        struct {
            /* Index of the argument containing the number of keys to come */
            int keynumidx;
            /* Index of the fist key (Usually it's just after keynumidx, in
             * which case it should be set to keynumidx+1). */
            int firstkey;
            /* How many args should we skip after finding a key, in order to find the next one. */
            int keystep;
        } keynum;
    } fk;
} keySpec;

#ifdef LOG_REQ_RES

/* Must be synced with generate-command-code.py */
typedef enum {
    JSON_TYPE_STRING,
    JSON_TYPE_INTEGER,
    JSON_TYPE_BOOLEAN,
    JSON_TYPE_OBJECT,
    JSON_TYPE_ARRAY,
} jsonType;

typedef struct jsonObjectElement {
    jsonType type;
    const char *key;
    union {
        const char *string;
        long long integer;
        int boolean;
        struct jsonObject *object;
        struct {
            struct jsonObject **objects;
            int length;
        } array;
    } value;
} jsonObjectElement;

typedef struct jsonObject {
    struct jsonObjectElement *elements;
    int length;
} jsonObject;

#endif

/* WARNING! This struct must match ValkeyModuleCommandHistoryEntry */
typedef struct {
    const char *since;
    const char *changes;
} commandHistory;

/* Must be synced with COMMAND_GROUP_STR and generate-command-code.py */
typedef enum {
    COMMAND_GROUP_GENERIC,
    COMMAND_GROUP_STRING,
    COMMAND_GROUP_LIST,
    COMMAND_GROUP_SET,
    COMMAND_GROUP_SORTED_SET,
    COMMAND_GROUP_HASH,
    COMMAND_GROUP_PUBSUB,
    COMMAND_GROUP_TRANSACTIONS,
    COMMAND_GROUP_CONNECTION,
    COMMAND_GROUP_SERVER,
    COMMAND_GROUP_SCRIPTING,
    COMMAND_GROUP_HYPERLOGLOG,
    COMMAND_GROUP_CLUSTER,
    COMMAND_GROUP_SENTINEL,
    COMMAND_GROUP_GEO,
    COMMAND_GROUP_STREAM,
    COMMAND_GROUP_BITMAP,
    COMMAND_GROUP_PATH_HASH,
    COMMAND_GROUP_MODULE,
} serverCommandGroup;

typedef void serverCommandProc(client *c);
typedef int serverGetKeysProc(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);

/* Returns a heap-allocated array of argv indices that hold a database id
 * argument to be validated by db-level ACL. The caller dereferences each
 * argv[positions[i]] (via getLongLongFromObject) to obtain the dbid value.
 * On success, *count is set to the array length.
 *
 * Returns NULL on syntax error or if the command has no dbid arguments;
 * *count is unspecified in that case.
 *
 * Caller should free the returned array. */
typedef int *commandDbIdArgs(robj **argv, int argc, int *count);

/* Command structure.
 *
 * Note that the command table is in commands.c and it is auto-generated.
 *
 * This is the meaning of the flags:
 *
 * CMD_WRITE:       Write command (may modify the key space).
 *                  WARNING: a command marked CMD_WRITE (or CMD_MAY_REPLICATE)
 *                  is accepted by the RDB inline-replication opcode
 *                  (RDB_OPCODE_UPDATE) and will be executed through a fake
 *                  client, with ACL checks bypassed, when such an RDB is
 *                  loaded - including a persisted dump.rdb or AOF preamble, not
 *                  only a live replication stream. Only mark a command with
 *                  these flags if it is safe to run unconditionally on load.
 *
 * CMD_READONLY:    Commands just reading from keys without changing the content.
 *                  Note that commands that don't read from the keyspace such as
 *                  TIME, SELECT, INFO, administrative commands, and connection
 *                  or transaction related commands (multi, exec, discard, ...)
 *                  are not flagged as read-only commands, since they affect the
 *                  server or the connection in other ways.
 *
 * CMD_DENYOOM:     May increase memory usage once called. Don't allow if out
 *                  of memory.
 *
 * CMD_MODULE:      Command exported by module.
 *
 * CMD_ADMIN:       Administrative command, like SAVE or SHUTDOWN.
 *
 * CMD_PUBSUB:      Pub/Sub related command.
 *
 * CMD_NOSCRIPT:    Command not allowed in scripts.
 *
 * CMD_BLOCKING:    The command has the potential to block the client.
 *
 * CMD_LOADING:     Allow the command while loading the database.
 *
 * CMD_NO_ASYNC_LOADING: Deny during async loading (when a replica uses diskless
 *                       sync swapdb, and allows access to the old dataset)
 *
 * CMD_STALE:       Allow the command while a replica has stale data but is not
 *                  allowed to serve this data.
 *
 * CMD_SKIP_MONITOR:  Do not automatically propagate the command on MONITOR.
 *
 * CMD_SKIP_COMMANDLOG:  Do not automatically propagate the command to the commandlog.
 *
 * CMD_ASKING:      Perform an implicit ASKING for this command, so the
 *                  command will be accepted in cluster mode if the slot is marked
 *                  as 'importing'.
 *
 * CMD_FAST:        Fast command: O(1) or O(log(N)) command that should never
 *                  delay its execution as long as the kernel scheduler is giving
 *                  us time. Note that commands that may trigger a DEL as a side
 *                  effect (like SET) are not fast commands.
 *
 * CMD_NO_AUTH:     Command doesn't require authentication
 *
 * CMD_MAY_REPLICATE:   Command may produce replication traffic, but should be
 *                      allowed under circumstances where write commands are disallowed.
 *                      Examples include PUBLISH, which replicates pubsub messages,and
 *                      EVAL, which may execute write commands, which are replicated,
 *                      or may just execute read commands. A command cannot be marked
 *                      both CMD_WRITE and CMD_MAY_REPLICATE
 *                      WARNING: like CMD_WRITE, a command marked CMD_MAY_REPLICATE
 *                      is accepted by the RDB inline-replication opcode and runs
 *                      on load through a fake client with ACL checks bypassed. Only
 *                      mark a command with it if it is safe to run unconditionally
 *                      on load.
 *
 * CMD_SENTINEL:    This command is present in sentinel mode.
 *
 * CMD_ONLY_SENTINEL: This command is present only when in sentinel mode.
 *                    And should be removed from redis.
 *
 * CMD_NO_MANDATORY_KEYS: This key arguments for this command are optional.
 *
 * CMD_PROTECTED: The command is a protected command, see enable-debug-command for more details.
 *
 * CMD_MODULE_GETKEYS: Use the modules getkeys interface.
 *
 * CMD_MODULE_NO_CLUSTER: Deny on cluster.
 *
 * CMD_NO_MULTI: The command is not allowed inside a transaction
 *
 * CMD_MOVABLE_KEYS: The legacy range spec doesn't cover all keys. Populated by
 *                   populateCommandLegacyRangeSpec.
 *
 * CMD_ALLOW_BUSY: The command can run while another command is running for
 *                 a long time (timed out script, module command that yields)
 *
 * CMD_MODULE_GETCHANNELS: Use the modules getchannels interface.
 *
 * CMD_TOUCHES_ARBITRARY_KEYS: The command may touch (and cause lazy-expire)
 *                             arbitrary key (i.e not provided in argv)
 *
 * CMD_ALL_DBS: The command works with all databases.
 *
 * CMD_WRITE_FIRSTKEY_ONLY: The command must be CMD_WRITE.  It only modifies the first key.
 *                          Other keys are read-only.  Example: SUNIONSTORE
 *
 * CMD_KEYSPACE_GLOBAL: The command reads or scans the entire keyspace with no
 *                      key argument, so its result depends on any uncommitted
 *                      write. Reply blocking holds its reply on the global
 *                      replication offset. Examples: KEYS, SCAN, RANDOMKEY
 *                      Commands that only count keys (DBSIZE, INFO) are not flagged
 *                      on purpose: a count is not authoritative.
 *
 * The following additional flags are only used in order to put commands
 * in a specific ACL category. Commands can have multiple ACL categories.
 * See valkey.conf for the exact meaning of each.
 *
 * @keyspace, @read, @write, @set, @sortedset, @list, @hash, @string, @bitmap,
 * @hyperloglog, @stream, @pathhash, @admin, @fast, @slow, @pubsub, @blocking, @dangerous,
 * @connection, @transaction, @scripting, @geo.
 *
 * Note that:
 *
 * 1) The read-only flag implies the @read ACL category.
 * 2) The write flag implies the @write ACL category.
 * 3) The fast flag implies the @fast ACL category.
 * 4) The admin flag implies the @admin and @dangerous ACL category.
 * 5) The pub-sub flag implies the @pubsub ACL category.
 * 6) The lack of fast flag implies the @slow ACL category.
 * 7) The non obvious "keyspace" category includes the commands
 *    that interact with keys without having anything to do with
 *    specific data structures, such as: DEL, RENAME, MOVE, SELECT,
 *    TYPE, EXPIRE*, PEXPIRE*, TTL, PTTL, ...
 */
struct serverCommand {
    /* Declarative data */
    const char *declared_name;    /* A string representing the command declared_name.
                                   * It is a const char * for native commands and SDS for module commands. */
    const char *summary;          /* Summary of the command (optional). */
    const char *complexity;       /* Complexity description (optional). */
    const char *since;            /* Debut version of the command (optional). */
    int doc_flags;                /* Flags for documentation (see CMD_DOC_*). */
    const char *replaced_by;      /* In case the command is deprecated, this is the successor command. */
    const char *deprecated_since; /* In case the command is deprecated, when did it happen? */
    serverCommandGroup group;     /* Command group */
    commandHistory *history;      /* History of the command */
    int num_history;
    const char **tips; /* An array of strings that are meant to be tips for clients/proxies regarding this command */
    int num_tips;
    serverCommandProc *proc;        /* Command implementation */
    int arity;                      /* Number of arguments, it is possible to use -N to say >= N */
    uint64_t flags;                 /* Command flags, see CMD_*. */
    uint64_t acl_categories;        /* ACl categories, see ACL_CATEGORY_*. */
    commandDbIdArgs *get_dbid_args; /* Function to get database IDs used by this command */
    keySpec *key_specs;
    int key_specs_num;
    /* Use a function to determine keys arguments in a command line.
     * Used for Cluster redirect (may be NULL) */
    serverGetKeysProc *getkeys_proc;
    int num_args; /* Length of args array. */
    /* Nested prefetch: argv index of the field/member used for the inner hashtable
     * lookup. 0 means disabled. Used by the prefetch system to find the lookup key. */
    int member_arg_index;
    /* Array of subcommands (may be NULL) */
    struct serverCommand *subcommands;
    /* Array of arguments (may be NULL) */
    struct serverCommandArg *args;
#ifdef LOG_REQ_RES
    /* Reply schema */
    struct jsonObject *reply_schema;
#endif

    /* Runtime populated data */
    long long microseconds, calls, rejected_calls, failed_calls;
    int id;           /* Command ID. This is a progressive ID starting from 0 that
                         is assigned at runtime, and is used in order to check
                         ACLs. A connection is able to execute a given command if
                         the user associated to the connection has this command
                         bit set in the bitmap of allowed commands. */
    sds fullname;     /* Includes parent name if any: "parentcmd|childcmd". Unchanged if command is renamed. */
    sds current_name; /* Same as fullname, becomes a separate string if command is renamed. */
    struct hdr_histogram
        *latency_histogram;        /* Points to the command latency command histogram (unit of time nanosecond). */
    keySpec legacy_range_key_spec; /* The legacy (first,last,step) key spec is
                                    * still maintained (if applicable) so that
                                    * we can still support the reply format of
                                    * COMMAND INFO and COMMAND GETKEYS */
    hashtable *subcommands_ht;     /* Subcommands hash table. The key is the subcommand sds name
                                    * (not the fullname), and the value is the serverCommand structure pointer. */
    struct serverCommand *parent;
    struct ValkeyModuleCommand *module_cmd; /* A pointer to the module command data (NULL if native command) */
    sds info_cache[RESP_CACHE_INDEX_MAX];   /* Cached COMMAND INFO response: [0]=RESP2, [1]=RESP3 */
    int mm_only;                            /* MM_CMD_*: a multi-master command that upstream Valkey does not know. */
};

/* The mm_only kinds of serverCommand. Without active-replica and multi-master in the config, an MM_CMD_USER command
 * does not exist for each client. Without active-replica (the default), an MM_CMD_INTERNAL command does not exist for a
 * client that is not the AOF load, the primary link, the payload of an RREPLAY frame or the import client of an atomic
 * slot migration. With active-replica and multi-master no (a runtime switch), the peer links keep their frames. An
 * MM_CMD_STATE command (MULTIMASTER KEYINFO) reads the multi-master state of the data, so it exists also on a plain
 * replica of a multi-master node, which has that state (replicationMMRules()). An MM_CMD_KEPT command (MULTIMASTER
 * CLEARSTATE) exists also while multi-master is off and the node keeps its states (server.mm_kept). */
#define MM_CMD_USER 1
#define MM_CMD_INTERNAL 2
#define MM_CMD_STATE 3
#define MM_CMD_KEPT 4

struct serverError {
    long long count;
};

struct serverFunctionSym {
    char *name;
    unsigned long pointer;
};

typedef struct _serverSortObject {
    robj *obj;
    union {
        double score;
        robj *cmpobj;
    } u;
} serverSortObject;

typedef struct _serverSortOperation {
    int type;
    robj *pattern;
} serverSortOperation;

/* Structure to hold list iteration abstraction. */
typedef struct {
    robj *subject;
    unsigned char encoding;
    unsigned char direction; /* Iteration direction */

    unsigned char *lpi;  /* listpack iterator */
    quicklistIter *iter; /* quicklist iterator */
} listTypeIterator;

/* Structure for an entry while iterating over a list. */
typedef struct {
    listTypeIterator *li;
    unsigned char *lpe;   /* Entry in listpack */
    quicklistEntry entry; /* Entry in quicklist */
} listTypeEntry;

/* Structure to hold set iteration abstraction. */
typedef struct {
    robj *subject;
    int encoding;
    int ii; /* intset iterator */
    hashtableIterator *hashtable_iterator;
    unsigned char *lpi; /* listpack iterator */
} setTypeIterator;

/* Enum for the available hashTypeIterator's */
typedef enum {
    HASH_ITER_ALL = 0,    /* Iterate all fields */
    HASH_ITER_VOLATILE,   /* Iterate only fields which carry a ttl */
    HASH_ITER_PERSISTENT, /* Iterate only fields which do not carry a ttl */
} hashIteratorType;

/* Structure to hold hash iteration abstraction. Note that iteration over
 * hashes involves both fields and values. Because it is possible that
 * not both are required, store pointers in the iterator to avoid
 * unnecessary memory allocation for fields/values. */
typedef struct {
    robj *subject;
    int encoding;
    hashIteratorType iterator_type;
    bool include_expired;
    unsigned char *fptr, *vptr;

    hashtableIterator iter;
    vsetIterator viter;
    void *next;

} hashTypeIterator;

typedef struct scanOptions {
    long count;      /* COUNT option. */
    sds pat;         /* MATCH pattern. */
    long long type;  /* TYPE filter. */
    int patlen;      /* MATCH pattern length. */
    int use_pattern; /* MATCH is active. */
    int only_keys;   /* NOVALUES/NOSCORES option. */
    int input_slot;  /* SLOT option, or -1. */
    int match_slot;  /* MATCH hashtag slot, or -1. */
} scanOptions;

typedef struct clusterScanCtx {
    int slot;
    int final_slot;
    bool advance_to_next_slot;
    const char *fp;
} clusterScanCtx;

#include "stream.h" /* Stream data type header file. */

#define OBJ_HASH_FIELD 1
#define OBJ_HASH_VALUE 2

/*-----------------------------------------------------------------------------
 * Extern declarations
 *----------------------------------------------------------------------------*/

extern struct valkeyServer server;

static inline bool onServerMainThread(void) {
    return pthread_equal(server.main_thread_id, pthread_self()) != 0;
}

extern struct sharedObjectsStruct shared;
extern dictType objectKeyPointerValueDictType;
extern hashtableType objectHashtableType;
extern dictType objectKeyHeapPointerValueDictType;
extern dictType sdsKeyHeapPointerValueDictType;
extern hashtableType setHashtableType;
extern hashtableType zsetHashtableType;
extern hashtableType kvstoreKeysHashtableType;
extern hashtableType kvstoreExpiresHashtableType;
extern double R_Zero, R_PosInf, R_NegInf, R_Nan;
extern hashtableType hashHashtableType;
extern hashtableType hashWithVolatileItemsHashtableType;
extern dictType stringSetDictType;
extern dictType externalStringType;
extern dictType sdsHashDictType;
extern hashtableType clientHashtableType;
extern hashtableType kvstoreChannelHashtableType;
extern hashtableType sdsReplyHashtableType;
extern dictType keylistDictType;
extern list *modules;

/*-----------------------------------------------------------------------------
 * Functions prototypes
 *----------------------------------------------------------------------------*/

/* Command metadata */
void populateCommandLegacyRangeSpec(struct serverCommand *c);
void detectWriteFirstkeyOnlyCommand(struct serverCommand *c);

/* Utils */
mstime_t commandTimeSnapshot(void);
uint64_t crc64(uint64_t crc, const unsigned char *s, uint64_t l);
void exitFromChild(int retcode);
long long serverPopcount(void *s, long count);
int serverSetProcTitle(char *title);
int validateProcTitleTemplate(const char *templ);
int serverCommunicateSystemd(const char *sd_notify_msg);
void serverSetCpuAffinity(const char *cpulist);
void dictVanillaFree(void *val);

/* ERROR STATS constants */

/* Once the errors RAX reaches this limit, instead of tracking custom
 * errors (e.g. LUA), we track the error under the prefix below. */
#define ERRORSTATS_LIMIT 128
#define ERRORSTATS_OVERFLOW_ERR "ERRORSTATS_OVERFLOW"

/* afterErrorReply flags */

/* Indicating that we should not update error stats after sending error reply. */
#define ERR_REPLY_FLAG_NO_STATS_UPDATE (1ULL << 0)
/* Indicates the error message is custom (e.g. from LUA). */
#define ERR_REPLY_FLAG_CUSTOM (1ULL << 1)

/* networking.c -- Networking and Client related operations */

/* Read flags for various read errors and states */
#define READ_FLAGS_QB_LIMIT_REACHED (1 << 0)
#define READ_FLAGS_ERROR_BIG_INLINE_REQUEST (1 << 1)
#define READ_FLAGS_ERROR_BIG_MULTIBULK (1 << 2)
#define READ_FLAGS_ERROR_INVALID_MULTIBULK_LEN (1 << 3)
#define READ_FLAGS_ERROR_UNAUTHENTICATED_MULTIBULK_LEN (1 << 4)
#define READ_FLAGS_ERROR_UNAUTHENTICATED_BULK_LEN (1 << 5)
#define READ_FLAGS_ERROR_BIG_BULK_COUNT (1 << 6)
#define READ_FLAGS_ERROR_MBULK_UNEXPECTED_CHARACTER (1 << 7)
#define READ_FLAGS_ERROR_MBULK_INVALID_BULK_LEN (1 << 8)
#define READ_FLAGS_ERROR_UNEXPECTED_INLINE_FROM_REPLICATED_CLIENT (1 << 9)
#define READ_FLAGS_ERROR_UNBALANCED_QUOTES (1 << 10)
#define READ_FLAGS_INLINE_ZERO_QUERY_LEN (1 << 11)
#define READ_FLAGS_PARSING_NEGATIVE_MBULK_LEN (1 << 12)
#define READ_FLAGS_PARSING_COMPLETED (1 << 13)
#define READ_FLAGS_REPLICATED (1 << 14)
#define READ_FLAGS_DONT_PARSE (1 << 15)
#define READ_FLAGS_AUTH_REQUIRED (1 << 16)
#define READ_FLAGS_COMMAND_NOT_FOUND (1 << 17)
#define READ_FLAGS_BAD_ARITY (1 << 18)
#define READ_FLAGS_NO_KEYS (1 << 19)
#define READ_FLAGS_CROSSSLOT (1 << 20)
#define READ_FLAGS_PREFETCHED (1 << 21)
#define READ_FLAGS_ERROR_INVALID_CRLF (1 << 22)
#define READ_FLAGS_ERROR_NUL_IN_INLINE_PROTOCOL (1 << 23)

/* Write flags for various write errors and states */
#define WRITE_FLAGS_WRITE_ERROR (1 << 0)
#define WRITE_FLAGS_IS_REPLICA (1 << 1)
/* Unlike a retryable socket write error, a compression error is fatal. The IO
 * thread reports it here for the main thread to disconnect the replica. */
#define WRITE_FLAGS_COMPRESSION_ERROR (1 << 2)

client *createClient(connection *conn);
int freeClient(client *c);
void freeClientAsync(client *c);
void freeClientOrCloseLater(client *c, int async);
void logInvalidUseAndFreeClientAsync(client *c, const char *fmt, ...);
void beforeNextClient(client *c);
void clearClientConnectionState(client *c);
void resetClient(client *c);
void resetClientIOState(client *c);
void discardCommandQueue(client *c);
void freeClientOriginalArgv(client *c);
void freeClientArgv(client *c);
void sendReplyToClient(connection *conn);
int isDeferredReplyEnabled(client *c);
void initDeferredReplyBuffer(client *c);
void *addReplyDeferredLen(client *c);
void setDeferredArrayLen(client *c, void *node, long length);
void setDeferredMapLen(client *c, void *node, long length);
void setDeferredSetLen(client *c, void *node, long length);
void setDeferredAttributeLen(client *c, void *node, long length);
void setDeferredPushLen(client *c, void *node, long length);
int processInputBuffer(client *c);
void acceptCommonHandler(connection *conn, struct ClientFlags flags, char *ip);
int validatePrioritySubnets(const char *subnets_str, const char **err);
int updatePrioritySubnets(const char *subnets_str);
void readQueryFromClient(connection *conn);
int prepareClientToWrite(client *c);
writePreparedClient *prepareClientForFutureWrites(client *c);
void addReplyNull(client *c);
void addWritePreparedReplyNull(writePreparedClient *c);
void addReplyNullArray(client *c);
void addReplyBool(client *c, int b);
void addReplyVerbatim(client *c, const char *s, size_t len, const char *ext);
void addReplyProto(client *c, const char *s, size_t len);
void AddReplyFromClient(client *c, client *src);
void commitDeferredReplyBuffer(client *c, int skip_if_blocked);
void addReplyBulk(client *c, robj *obj);
void addReplyBulkCString(client *c, const char *s);
void addReplyBulkCBuffer(client *c, const void *p, size_t len);
void addWritePreparedReplyBulkCBuffer(writePreparedClient *c, const void *p, size_t len);
void addReplyBulkLongLong(client *c, long long ll);
void addWritePreparedReplyBulkLongLong(writePreparedClient *c, long long ll);
void addReply(client *c, robj *obj);
void addReplyStatusLength(client *c, const char *s, size_t len);
void addReplySds(client *c, sds s);
void addReplyBulkSds(client *c, sds s);
void addWritePreparedReplyBulkSds(writePreparedClient *c, sds s);
void setDeferredReplyBulkSds(client *c, void *node, sds s);
void addReplyErrorObject(client *c, robj *err);
void addReplyOrErrorObject(client *c, robj *reply);
void afterErrorReply(client *c, const char *s, size_t len, int flags);
void addReplyErrorFormatInternal(client *c, int flags, const char *fmt, va_list ap);
void addReplyErrorSdsEx(client *c, sds err, int flags);
void addReplyErrorSdsExSafe(client *c, sds err, int flags);
void addReplyErrorSds(client *c, sds err);
void addReplyErrorSdsSafe(client *c, sds err);
void addReplyError(client *c, const char *err);
void addReplyErrorArity(client *c);
void addReplyErrorExpireTime(client *c);
void addReplyStatus(client *c, const char *status);
void addReplyDouble(client *c, double d);
void addReplyBigNum(client *c, const char *num, size_t len);
void addReplyHumanLongDouble(client *c, long double d);
void addReplyLongLong(client *c, long long ll);
void addReplyArrayLen(client *c, long length);
void addWritePreparedReplyArrayLen(writePreparedClient *c, long length);
void addReplyMapLen(client *c, long length);
void addWritePreparedReplyMapLen(writePreparedClient *c, long length);
void addReplySetLen(client *c, long length);
void addReplyAttributeLen(client *c, long length);
void addReplyPushLen(client *c, long length);
void addReplyHelp(client *c, const char **help);
void addExtendedReplyHelp(client *c, const char **help, const char **extended_help);
void addReplySubcommandSyntaxError(client *c);
void addReplyLoadedModules(client *c);
void copyReplicaOutputBuffer(client *dst, client *src);
void addListRangeReply(client *c, robj *o, long start, long end, int reverse);
void deferredAfterErrorReply(client *c, list *errors);
size_t getStringObjectSdsUsedMemory(robj *o);
size_t getStringObjectMemory(robj *o);
void freeClientReplyValue(void *o);
void *dupClientReplyValue(void *o);
char *getClientPeerId(client *c);
char *getClientSockname(client *c);
int isClientConnIpV6(client *c);
sds catClientInfoString(sds s, client *client, int hide_user_data);
sds catClientInfoShortString(sds s, client *client, int hide_user_data);
sds getAllClientsInfoString(int type, int hide_user_data);
int clientSetName(client *c, robj *name, const char **err);
bool clientCommandArgShouldBeRedacted(client *c, int arg_index);
void rewriteClientCommandVector(client *c, int argc, ...);
void rewriteClientCommandArgument(client *c, int i, robj *newval);
void replaceClientCommandVector(client *c, int argc, robj **argv);
void redactClientCommandArgument(client *c, int argc);
size_t getClientOutputBufferMemoryUsage(client *c);
size_t getClientMemoryUsage(client *c, size_t *output_buffer_mem_usage);
int freeClientsInAsyncFreeQueue(void);
int closeClientOnOutputBufferLimitReached(client *c, int async);
int getClientTypeByName(char *name);
char *getClientTypeName(int client_class);
void flushReplicasOutputBuffers(void);
void disconnectReplicas(void);
void evictClients(void);
int listenToPort(connListener *fds);
void pauseActions(pause_purpose purpose, mstime_t end, uint32_t actions);
void unpauseActions(pause_purpose purpose);
uint32_t isPausedActions(uint32_t action_bitmask);
uint32_t isPausedActionsWithUpdate(uint32_t action_bitmask);
char *getPausedReason(pause_purpose purpose);
uint32_t getPausedActionsWithPurpose(pause_purpose purpose);
mstime_t getPausedActionTimeout(uint32_t action, pause_purpose *purpose);
void updatePausedActions(void);
void unblockPostponedClients(void);
void processEventsWhileBlocked(void);
void whileBlockedCron(void);
void mmEventLoopPoll(void);
void blockingOperationStarts(void);
void blockingOperationEnds(void);
int handleClientsWithPendingWrites(void);
void adjustThreadedIOIfNeeded(void);
int clientHasPendingReplies(client *c);
int clientHasUnsentOutput(client *c);
int updateClientMemUsageAndBucket(client *c);
void removeClientFromMemUsageBucket(client *c, int allow_eviction);
void unlinkClient(client *c);
void removeFromServerClientList(client *c);
int writeToClient(client *c);
void linkClient(client *c);
void protectClient(client *c);
void unprotectClient(client *c);
void initSharedQueryBuf(void);
void freeSharedQueryBuf(void);
int isSharedQueryBufRegistered(int tid);
client *lookupClientByID(uint64_t id);
int authRequired(client *c);
void clientSetUser(client *c, user *u, int authenticated);
void putClientInPendingWriteQueue(client *c);
client *createCachedResponseClient(int resp);
void deleteCachedResponseClient(client *recording_client);
void waitForClientIO(client *c);
void ioThreadReadQueryFromClient(client *c);
void ioThreadWriteToClient(client *c);
int canParseCommand(client *c);
int processClientIOReadsDone(client *c);
void processClientIOWriteDone(client *c);
void releaseReplyReferences(client *c);
void resetLastWrittenBuf(client *c);
int clientConnPostponeMask(client *c);

int parseExtendedCommandArgumentsOrReply(client *c, int command_type, int start_idx, int max_args, int *flags, int *unit, int *expire_idx, robj **expire, int *compare_idx, robj **compare_val, robj **incrby_val, robj **lbound_val, robj **ubound_val);

/* logreqres.c - logging of requests and responses */
void reqresReset(client *c, int free_buf);
void reqresSaveClientReplyOffset(client *c);
size_t reqresAppendRequest(client *c);
size_t reqresAppendResponse(client *c);

#ifdef __GNUC__
void addReplyErrorFormatEx(client *c, int flags, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
void addReplyErrorFormat(client *c, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
void addReplyStatusFormat(client *c, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
#else
void addReplyErrorFormatEx(client *c, int flags, const char *fmt, ...);
void addReplyErrorFormat(client *c, const char *fmt, ...);
void addReplyStatusFormat(client *c, const char *fmt, ...);
#endif

/* Client side caching (tracking mode) */
void enableTracking(client *c, uint64_t redirect_to, struct ClientFlags options, robj **prefix, size_t numprefix);
void disableTracking(client *c);
void trackingRememberKeys(client *tracking, client *executing);
void trackingInvalidateKey(client *c, robj *keyobj, int bcast);
void trackingScheduleKeyInvalidation(uint64_t client_id, robj *keyobj);
void trackingHandlePendingKeyInvalidations(void);
bool trackingHasPendingKeyInvalidations(void);
void trackingInvalidateKeysOnFlush(int async);
void trackingInvalidateKeyHeld(client *c, robj *keyobj);
void trackingInvalidateKeysOnFlushHeld(int async);
void freeTrackingRadixTree(rax *rt);
void freeTrackingRadixTreeAsync(rax *rt);
void freeErrorsRadixTreeAsync(rax *errors);
void trackingLimitUsedSlots(void);
void trackingSweepDeadClients(void);
void trackingSweepFull(void);
int defragTrackingTable(monotime endtime);
uint64_t trackingGetTotalItems(void);
uint64_t trackingGetTotalKeys(void);
uint64_t trackingGetTotalPrefixes(void);
void trackingBroadcastInvalidationMessages(void);
int checkPrefixCollisionsOrReply(client *c, robj **prefix, size_t numprefix);

/* List data type */
void listTypePush(robj *subject, robj *value, int where);
robj *listTypePop(robj *subject, int where);
unsigned long listTypeLength(const robj *subject);
listTypeIterator *listTypeInitIterator(robj *subject, long index, unsigned char direction);
void listTypeReleaseIterator(listTypeIterator *li);
void listTypeSetIteratorDirection(listTypeIterator *li, listTypeEntry *entry, unsigned char direction);
int listTypeNext(listTypeIterator *li, listTypeEntry *entry);
robj *listTypeGet(listTypeEntry *entry);
unsigned char *listTypeGetValue(listTypeEntry *entry, size_t *vlen, long long *lval);
void listTypeInsert(listTypeEntry *entry, robj *value, int where);
void listTypeReplace(listTypeEntry *entry, robj *value);
int listTypeReplaceAtIndex(robj *o, long index, robj *value);
int listTypeEqual(listTypeEntry *entry, robj *o);
void listTypeDelete(listTypeIterator *iter, listTypeEntry *entry);
robj *listTypeDup(robj *o);
void listTypeDelRange(robj *o, long start, long stop);
void popGenericCommand(client *c, int where);
void listElementsRemoved(client *c, robj *key, int where, robj *o, long count, int *deleted);
typedef enum {
    LIST_CONV_AUTO,
    LIST_CONV_GROWING,
    LIST_CONV_SHRINKING,
} list_conv_type;
typedef void (*beforeConvertCB)(void *data);
void listTypeTryConversion(robj *o, list_conv_type lct, beforeConvertCB fn, void *data);
void listTypeTryConversionAppend(robj *o, robj **argv, int start, int end, beforeConvertCB fn, void *data);

/* MULTI/EXEC/WATCH... */
void unwatchAllKeys(client *c);
void initClientMultiState(client *c);
void freeClientMultiState(client *c);
void queueMultiCommand(client *c, uint64_t cmd_flags);
size_t multiStateMemOverhead(client *c);
void touchWatchedKey(serverDb *db, robj *key);
void forEachWatchedKey(client *c, void (*fn)(serverDb *db, robj *key));
int mmReplayPropagateWanted(void);
int isWatchedKeyExpired(client *c);
void touchAllWatchedKeysInDb(serverDb *emptied, serverDb *replaced_with);
void discardTransaction(client *c);
void flagTransaction(client *c);
void execCommandAbort(client *c, sds error);
int execGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);

/* Object implementation */
void decrRefCount(robj *o);
void incrRefCount(robj *o);
robj *makeObjectShared(robj *o);
void freeStringObject(robj *o);
void freeListObject(robj *o);
void freeSetObject(robj *o);
void freeZsetObject(robj *o);
void freeHashObject(robj *o);
void dismissObject(robj *o, size_t dump_size);
size_t objectComputeSize(robj *key, robj *o, size_t sample_size, int dbid);
robj *createObject(int type, void *ptr);
void initObjectLRUOrLFU(robj *o);
robj *createStringObject(const char *ptr, size_t len);
robj *createStringObjectFromSds(const_sds s);
robj *createRawStringObject(const char *ptr, size_t len);
robj *tryCreateRawStringObject(const char *ptr, size_t len);
robj *tryCreateStringObject(const char *ptr, size_t len);
robj *dupStringObject(const robj *o);
int isSdsRepresentableAsLongLong(sds s, long long *llval);
int isObjectRepresentableAsLongLong(robj *o, long long *llongval);
robj *tryObjectEncoding(robj *o);
robj *tryObjectEncodingEx(robj *o, int try_trim);
void ownEncodableStringArgs(robj **argv, int argc);
robj *getDecodedObject(robj *o);
size_t stringObjectLen(robj *o);
size_t getStringObjectLen(robj *o);
robj *createStringObjectFromLongLong(long long value);
robj *createStringObjectFromLongLongForValue(long long value);
robj *createStringObjectFromLongLongWithSds(long long value);
robj *createStringObjectFromLongDouble(long double value, int humanfriendly);
robj *createQuicklistObject(int fill, int compress);
robj *createListListpackObject(void);
robj *createSetObject(void);
robj *createIntsetObject(void);
robj *createSetListpackObject(void);
robj *createHashObject(void);
robj *createPathHashObject(void);
robj *createZsetObject(void);
robj *createZsetListpackObject(void);
robj *createStreamObject(void);
robj *createModuleObject(moduleType *mt, void *value);
int getLongFromObjectOrReply(client *c, robj *o, long *target, const char *msg);
int getPositiveLongFromObjectOrReply(client *c, robj *o, long *target, const char *msg);
int getRangeLongFromObjectOrReply(client *c, robj *o, long min, long max, long *target, const char *msg);
int checkType(client *c, robj *o, int type);
int getLongLongFromObjectOrReply(client *c, robj *o, long long *target, const char *msg);
int getDoubleFromObjectOrReply(client *c, robj *o, double *target, const char *msg);
int getDoubleFromObject(const robj *o, double *target);
int getLongLongFromObject(robj *o, long long *target);
int getLongDoubleFromObject(robj *o, long double *target);
int getLongDoubleFromObjectOrReply(client *c, robj *o, long double *target, const char *msg);
int getIntFromObjectOrReply(client *c, robj *o, int *target, const char *msg);
char *strEncoding(int encoding);
int compareStringObjects(const robj *a, const robj *b);
int collateStringObjects(const robj *a, const robj *b);
int equalStringObjects(robj *a, robj *b);
void trimStringObjectIfNeeded(robj *o, int trim_small_values);
#define sdsEncodedObject(objptr) (objectGetEncoding(objptr) == OBJ_ENCODING_RAW || objectGetEncoding(objptr) == OBJ_ENCODING_EMBSTR)

/* Objects with val and/or key embedded */
robj *objectSetKeyAndExpire(robj *o, const_sds key, long long expire);
robj *objectSetExpire(robj *o, long long expire);
void objectSetVal(robj *o, void *val);
void objectUnembedVal(robj *o);
void *objectGetVal(const robj *o);
sds objectGetKey(const robj *o);
mstime_t objectGetExpire(const robj *o);
uint8_t objectGetLFUFrequency(robj *o);
uint8_t objectGetLFUFrequencyReadOnly(const robj *o);
uint32_t objectGetLRUIdleSecs(robj *o);
uint32_t objectGetIdleness(robj *o);

/* Accessor functions for serverObject fields.
 * Use these instead of direct field access for encapsulation. */
int objectGetType(const robj *o);
void objectSetType(robj *o, int type);
int objectGetEncoding(const robj *o);
void objectSetEncoding(robj *o, int encoding);
unsigned int objectGetRefcount(const robj *o);
unsigned int objectGetLRU(const robj *o);
void objectSetLRU(robj *o, unsigned int lru);
/* Object metadata management */
void objectSetMetadataSize(size_t size);
size_t objectGetMetadataSize(const robj *o);
void *objectGetMetadata(const robj *o);
void objectCopyMetadata(robj *dst, const robj *src);

/* Synchronous I/O with timeout */
ssize_t syncWrite(int fd, char *ptr, ssize_t size, long long timeout);
ssize_t syncRead(int fd, char *ptr, ssize_t size, long long timeout);
ssize_t syncReadLine(int fd, char *ptr, ssize_t size, long long timeout);

/* Replication */
int prepareReplicasToWrite(void);
int getReplicationSendLimit(listNode **last_node, size_t *last_pos);
int replicaCursorBeforeSendLimit(client *c, listNode *limit_node, size_t limit_pos);
void wakeReplicasForDurableProgress(void);
int replicationWaitsForAofRewrite(void);
void replicationFeedReplicas(int dictid, robj **argv, int argc);
void replicationFeedReplicasMMLocal(int dictid, robj **argv, int argc);
int replicationMMHandlePrimaryLocalCommand(client *c);
void replicationMMNoteFrameReceived(client *c, unsigned long long replay_id);
int replicationMMHoldsInput(client *c);
int replicationMMLoadPostpones(client *c);
void replicationMMLoadCron(void);
int replicationMMAckWaitsForDisk(const client *c);
int replicationMMMergeNotOnDisk(void);
int replicationMMMergeHoldsReplies(void);
int replicationMMMergeKeepsNodeFloor(void);
void replicationMMAofOffsetMove(void);
void replicationMMAofOffsetNote(void);
void replicationMMAofRewriteStarted(void);
void replicationMMAofRewriteEnded(int ok);
void replicationMMAofRewriteRefused(long long failures);
void replicationMMAofStopped(void);
long long replicationMMMergeNotInAofSec(void);
int replicationMMShutdownAofBegin(void);
int replicationMMShutdownAofWaits(void);
void replicationMMShutdownAofLog(void);
void replicationMMQueueHeldLinks(void);
int replicationMMLinkSlices(client *c);
int replicationMMRelayHoldsInput(client *c);
unsigned long long replicationMMRelayWaiting(void);
int replicationMMLinkSliceEnds(client *c, monotime start, int first);
void replicationMMLinkSliceDone(monotime start, unsigned long cmds, unsigned long long rewinds_start);
void replicationMMLinkSlicesStart(void);

/* Run the statements of the arguments after name and add their time to the latency monitor as the event name
 * (LATENCY LATEST) if it is at least latency-monitor-threshold, on a multi-master node only. The multi-master steps that can stop the event loop
 * have their own events (mm-*), so a slow probe shows the step. */
#define mmLatencyRun(name, ...)                                                                 \
    do {                                                                                        \
        if (server.latency_monitor_threshold && server.active_replica && server.multi_master) { \
            ustime_t mm_lat_start_ = ustime();                                                  \
            __VA_ARGS__;                                                                        \
            ustime_t mm_lat_used_ = ustime() - mm_lat_start_;                                   \
            latencyAddSampleIfNeeded(name, mm_lat_used_);                                       \
        } else {                                                                                \
            __VA_ARGS__;                                                                        \
        }                                                                                       \
    } while (0)
void replicationMMReleaseHeldReplies(void);
void replicationMMNoteFack(void);
void replicationMMGetackCheck(void);
int replicationMMSendGetack(void);
void replicationMMStreamFrameDone(long long prev_offset);
void replicationMMMergeYield(unsigned long steps);
void replicationMMMergeYieldUnit(void);
void replicationMMMergeSaveKey(const_sds mk);
int replicationMMLinkCommandWaitsForLoad(client *c);
void replicationMMMergeLoadStarts(void);
void replicationMMMergeKeyChanged(serverDb *db, robj *keyobj);
void replicationMMMergeLoadEnds(int success);
#define MM_MERGE_ADMIT_NONE 0
#define MM_MERGE_ADMIT_SERVE 1
#define MM_MERGE_ADMIT_HOLD 2
#define MM_MERGE_ADMIT_OOM 3
int replicationMMMergeAdmit(client *c, int is_write_command, int is_denyoom_command);
void replicationMMMergeServeBegin(void);
unsigned long replicationMMMergeEvictTimeLimitUs(void);
int replicationMMMergeKeepsEvictKey(int dbid, robj *keyobj);
void replicationMMMergeModuleKey(const char *module, int dbid, robj *keyobj, int write);
void replicationMMMergeModuleCall(const char *module, client *c);
void replicationMMMergeServeEnd(void);
int replicationMMMergeActive(void);
int replicationMMMergeLoading(void);
int replicationMMMergeIgnoresSlotImports(void);
int replicationMMMergeKeepsExpired(serverDb *db, robj *key);
void replicationMMMergeServeCron(void);
void replicationFeedPrimaryWithRReplay(int dictid, robj **argv, int argc);
void replicationRReplayBatchBegin(void);
void replicationRReplayBatchEnd(void);
void replicationFeedStreamFromPrimaryStream(char *buf, size_t buflen);
void replicationFeedStreamFromSlotImport(int start_dbid, int end_dbid, char *buf, size_t buflen);
void replicationDetachUpstreamRuntimeClient(client *c);
sds replicationMMOriginProgressInfo(sds info);
int replicationMMDivergedOrigins(void);
typedef struct mmHealth {
    const char *status;
    int ready;
    int synced;
    int peers_configured;
    int peers_connected;
    unsigned long long pending_frames;
} mmHealth;
void replicationMMHealth(mmHealth *h);
int replicationMMRestartRepairDefersChildren(void);
int replicationMMDigestCheck(char **err);
long long replicationMMWriterEchoCheck(long long count, char **err);
long long replicationMMWriterSortCheck(long long count, char **err);
int replicationMMDebugDropKeyClock(int dbid, robj *keyobj);
void replicationMMDigestToggle(sds mvcc_key, uint64_t h);
void replicationMMDigestDropLists(void);
uint64_t replicationMMKeyClockTerm(sds mk);
uint64_t replicationMMKeyClockTermOf(sds mk, uint64_t *clock);
int replicationMMKeyClockMadeOver(sds mk);
uint64_t replicationMMKeyClockWindowClock(sds mk);
uint64_t replicationMMTtlTerm(sds mk, long long when);
int replicationMMConvergenceBusy(void);
int replicationMMEpochCanClose(uint64_t boundary, uint64_t *lsdb);
void replicationMMClusterSlotView(uint64_t *view);
void replicationMMEpochSlots(uint64_t boundary, unsigned char *bits);
void replicationMMEpochRebuild(void);
sds replicationMMLinkStateInfo(sds info);
sds replicationMMCoverInfo(sds info);
sds replicationMMDataCoverInfo(sds info);
sds replicationMMCoverAux(void);
sds replicationMMClusterSyncedAux(void);
sds replicationMMSlotProofAux(void);
sds replicationMMSlotProofMovedAux(void);
sds replicationMMSlotProofExport(list *slot_ranges);
uint64_t replicationMMSlotProofLost(void);
void replicationMMSlotProofTake(sds value, uint64_t lost);
sds replicationMMSlotLostExport(list *slot_ranges);
void replicationMMSlotLostTake(sds value, list *slot_ranges);
void replicationMMSlotGained(int slot);
sds replicationMMMeshLeftAux(void);
sds replicationMMDeadNodesAux(void);
sds replicationMMPeerNodesAux(void);
sds replicationMMSlotOwnersAux(void);
void replicationMMPeerNodesLoad(const rdbSaveInfo *rsi);
sds replicationMMSlotAppliedAux(void);
void replicationMMClusterApplyRdb(const rdbSaveInfo *rsi);
void replicationMMAofFeed(void);
void replicationMMAofFed(robj **argv, int argc);
void replicationMMAofNewFile(void);
void replicationMMAofAnnotation(const char *line);
int replicationMMRewriteAof(rio *aof);
void replicationMMFileLoaded(const rdbSaveInfo *rsi);
void replicationMMFrameClockFloor(void);
void replicationMMAofLoadStart(void);
void replicationMMAofCommandLoaded(client *c);
void replicationMMAofShutdownMark(void);
void replicationMMAofShutdownCancel(void);
void replicationMMShutdownNotice(int rdb_saved);
void replicationMMOwnLostSave(void);
void replicationMMPrimaryLinkUp(void);
void replicationMMAofShutdownLoad(rdbSaveInfo *rsi, int aof_ret);
void replicationMMAofMarkConsume(void);
void replicationMMCoverLoad(const rdbSaveInfo *rsi, int from_primary, int replace);
void replicationMMOwnReplidAfterLoad(const rdbSaveInfo *rsi, int rsi_is_valid);
sds replicationMMPrimaryStreamAux(void);
void replicationMMRdbShutdownSaveUse(rdbSaveInfo *rsi);
void replicationMMStartupRepair(void);
void replicationMMOwnReplidConfigChanged(void);
void replicationMMUpdateActive(void);
void replicationMMKeptKeyChanged(serverDb *db, robj *key, robj *val);
void replicationMMKeptFlushNote(int dbid, int slot);
void replicationMMKeptFlushed(int dbid, int slot, int lazy);
void replicationMMKeptSwapped(int id1, int id2);
void replicationMMKeptLoadDone(void);
int replicationMMLoadKept(const rdbSaveInfo *rsi);
void replicationMMLoadKeptStart(void);
void replicationMMLoadKeptRdb(const rdbSaveInfo *rsi);
void replicationMMLoadKeptAgain(void);
void replicationMMMuteBegin(void);
void replicationMMMuteEnd(void);
int replicationMMMuteWrite(int dbid, robj **argv, int argc, int target, int slot);
int replicationMMMuteTarget(int dbid, robj **argv, int argc, int target);
void replicationMMMuteNoteKey(int dbid, robj *key);
void replicationMMMuteExpired(int dbid, robj *key, long long when, int deleted);
void replicationMMMuteRemoved(int dbid, robj *key, robj *val);
int replicationMMMuteFeeds(void);
unsigned long replicationMMMuteKeyCount(void);
void replicationMMMuteFeedUntil(uint64_t deadline_us, int min_keys);
void replicationMMMuteFeedKey(int dbid, robj *key);
void replicationMMMuteSwapped(int id1, int id2);
int replicationMMKeyHasClock(int dbid, robj *key);
int replicationMMRules(void);
int replicationMMAddWins(void);
void replicationMVCCKeyGoesWithTtl(int dbid, robj *keyobj);
void replicationMMUndoneKeyTtl(int dbid, robj *keyobj, long long when);
void replicationMMUnblockClosingPrimary(client *c);
int replicationMMFrameWaitsForSave(client *c);
void replicationMMClaimKey(serverDb *db, const_sds key);
int replicationFollowsPrimaryFrames(void);
void replicationMMUpdateContentTracking(void);
void replicationMMClusterPeersChanged(void);
int replicationMMClusterProto(void);
int replicationMMHasUpstreams(void);
sds replicationMMClusterInfo(sds info);
int replicationPrimaryReplayQueueIsFull(void);
int replicationMMClusterWriter(void);
int replicationMMClusterWriterReady(void);
int replicationMMClusterWriterClient(client *c);
int replicationMMClusterWriterCall(client *c);
int replicationMMClusterWriterAllows(client *c);
int replicationMMClusterWriterQueueFull(void);
int replicationMMClusterWriterHolds(void);
int replicationMMClusterWriterKeyless(client *c);
sds replicationMMClusterWriterSkewRefusal(void);
int replicationMMClusterWriterRestartSync(void);
int replicationMMClusterWriterShutdownWait(void);
void replicationMMClusterWriterShutdownLog(void);
sds replicationMMClusterWriterInfo(sds info);
sds replicationMMClockSkewRefusal(void);
sds replicationMMIsolatedRefusal(void);
void replicationMMIsolationUpdate(void);
int replicationMMWallclockOf(valkeyUpstreamRuntime *runtime, long long *offset, long long *rtt);

/* The values of one peer link of a multi-master node: a master_<n> line of INFO and an entry of MULTIMASTER PEERS. */
typedef struct mmPeerLinkView {
    const char *host;
    int port;
    const char *state;       /* up, down or disconnected */
    int active;              /* 1 for the link of the primary of the replication stream */
    long long offset;        /* -1 if not known */
    const char *offset_unit; /* bytes (the stream link) or clock (the replay ID of a peer link) */
    int last_io_seconds_ago;
    long long down_seconds;
    int sync_in_progress; /* 1 while the stream link loads a full sync */
    unsigned long long replay_last_sent;
    unsigned long long replay_last_acked;
    unsigned long long replay_backlog;
    unsigned long long replay_tx_frames;
    unsigned long long replay_rx_frames;
    unsigned long long replay_ack_frames;
    unsigned long long replay_pending_frames;
    unsigned long long replay_pending_dropped;
    unsigned long long replay_fullsync_requests;
    int replay_fullsync_required;
    int replicates_from_us;
    int links_to_us;
    const char *origin; /* origin ID of the peer, "-" if not known */
    unsigned long long mm_clock_sent;
    int mm_clock_unsupported;
    int mm_digest_unsupported;
    int mm_links_unsupported;
    int mm_boot_unsupported;
    int mm_cover_unsupported;
    int mm_hold_unsupported;
    int mm_epoch_unsupported;
    int repair_pending;
    long long clock_offset_us;
    long long clock_rtt_us;
    long long replay_lag_ms;
    long long clock_ahead_held_ms;    /* this node holds the frames of the peer (mm-max-clock-ahead): ms above the limit */
    long long clock_ahead_refused_ms; /* the peer holds the frames of this node: ms above its limit */
} mmPeerLinkView;
list *mmPeerLinkList(void);
void mmPeerLinkViewFill(list *l, listNode *ln, mmPeerLinkView *v);
int replicationMMCommandCannotReplicate(struct serverCommand *cmd);
int replicationMMDbNotShared(int dbid);
int replicationMMDerivedPropagate(int dbid, robj **argv, int argc, int target, int slot);
robj **replicationMMFullKeyArgv(int dbid, robj *key, int *argcp);
int replicationMMFuncDeleteInactive(sds name);
int replicationMMFuncSaveAux(rio *rdb);
int replicationMMFuncRewriteAof(rio *aof);
void replicationMMFuncMergeCollect(sds code);
void replicationMMFuncInfo(unsigned long *inactive, unsigned long *deletes, unsigned long long *digest);
void resetReplicationBuffer(void);
void feedReplicationBuffer(char *buf, size_t len);
void freeReplicaReferencedReplBuffer(client *replica);
void replicationFeedMonitors(client *c, list *monitors, int dictid, robj **argv, int argc);
void updateReplicasWaitingBgsave(int bgsaveerr, int type);
void replicationCron(void);
void handleBioThreadFinishedRDBDownload(void);
void replicationStartPendingFork(void);
void replicationHandlePrimaryDisconnection(void);
void replicationCachePrimary(client *c);
void resizeReplicationBacklog(void);
void replicationSetPrimary(char *ip, int port, int full_sync_required, bool disconnect_blocked);
void replicationUnsetPrimary(void);
void replicationApplyRdbConfiguredUpstreams(const rdbSaveInfo *rsi);
void replicationApplyRdbUpstreamRuntimeState(const rdbSaveInfo *rsi);
void replicationApplyRdbRReplaySeen(const rdbSaveInfo *rsi);
void replicationApplyRdbOrigin(const rdbSaveInfo *rsi);
int replicationMMNodeLock(void);
void replicationMMNodeUnlock(void);
int replicationMMNodeMove(void);
void replicationMMNodeCloseInChild(void);
void replicationMMNodeSave(void);
void replicationMMEnableAtRuntime(void);
int replicationMMLoadRuns(void);
void replicationMMNodeRead(void);
void replicationMMNoteLoadedOrigin(const rdbSaveInfo *rsi);
void replicationMMStateFilesFlush(void);
void replicationInitOrigin(void);
void replicationApplyRdbMVCCState(const rdbSaveInfo *rsi, int lazy);
void replicationMergeRdbMVCCState(rdbSaveInfo *rsi);
sds replicationMMAppliedAux(void);
sds replicationMMSeenAux(void);
uint64_t replicationMVCCGetKeyClock(int dbid, robj *key);
void replicationMVCCKeyExpired(int dbid, robj *key, long long when);
void replicationMMExpireSend(int dbid, robj *key, long long when);
void replicationMVCCKeyExpireDeleted(int dbid, robj *key, long long when);
void replicationMMExpirePendingRun(void);
void replicationMMClockRaise(uint64_t clock);
int replicationMMExpireHeld(serverDb *db, robj *key);
/* Return 1 if ts is a valid MVCC clock: 1 to MVCC_CLOCK_MAX. */
static inline int mvccClockValid(uint64_t ts) {
    return ts > 0 && ts <= MVCC_CLOCK_MAX;
}
int mvccClockFromObject(robj *o, uint64_t *ts, int zero_ok);
int mvccClockFromString(const char *s, size_t len, uint64_t *ts, int zero_ok);
void mvccClockBadInput(const char *what, const char *value);
/* The last absolute TTL (ms) whose expire clock (mmExpireClock()) is not above MVCC_CLOCK_MAX: about the year 146000. */
#define MM_EXPIRE_CLOCK_MAX_MS ((long long)((MVCC_CLOCK_MAX - 999) / 1000))
/* The clock of the expire of a key with the absolute TTL when (ms): the last microsecond of the millisecond when. A key is
 * expired when the time is after when (timestampIsExpired()), so a write with a clock in the millisecond when was for the
 * key. The clock saturates: a TTL after MM_EXPIRE_CLOCK_MAX_MS gives MVCC_CLOCK_MAX (no valid clock is after it, so each
 * write is before the expire), a TTL before 0 gives 0. The result depends only on when: each node gets the same clock. */
static inline uint64_t mmExpireClock(long long when) {
    if (when < 0) return 0;
    if (when > MM_EXPIRE_CLOCK_MAX_MS) return MVCC_CLOCK_MAX;
    return (uint64_t)when * 1000 + 999;
}
void replicationMVCCTombstoneCron(void);
void replicationMVCCKeyPresence(serverDb *db, sds key, int exists);
void replicationMVCCTombstonesStale(int dbid);
void replicationMVCCTombstones(unsigned long long *count, unsigned long long *bytes);
void replicationMVCCElemStateNote(uint64_t ts, int count, long long bytes);
void replicationMVCCElemState(unsigned long long *count, unsigned long long *bytes);
void replicationMVCCAges(unsigned long long *count, unsigned long long *bytes, unsigned long long *refused);
void replicationMVCCLimitStats(unsigned long long *cuts, unsigned long long *cutoff);
int replicationMVCCTombstoneCheck(char **err);
/* Return 1 if the node has key clocks. db.c tells the changes of the keys only then, so a node without multi-master has no cost. */
static inline int replicationMVCCHasKeyClocks(void) {
    return server.mvcc_key_clock != NULL && dictSize(server.mvcc_key_clock) != 0;
}
void replicationMVCCGcCron(void);
int replicationMMAwaySaveDone(int ok);
int replicationMMAwaySaveAgain(void);
void replicationMMKeyMissingNote(void);
void replicationMMNoteEviction(void);
void replicationMMKeyRemovedHere(int dbid, robj *key, robj *val);
struct mmElemsBefore;
struct mmElemsBefore *replicationMMElemsBefore(client *c);
void replicationMMElemsRemovedHere(struct mmElemsBefore *b);
void replicationMMKeyExpiredHere(int dbid, robj *key);
void replicationMMModuleRemove(int dbid, robj *key, robj *val);
void replicationMMModuleRemovesEnd(void);
int replicationMMKeyWasRemovedHere(int dbid, robj *key);
int replicationMMKeyIsPartial(int dbid, robj *key);
void replicationMMPartialHoldTime(long long ms);
int replicationMMHoldsTombstone(sds mk);
void replicationMMRemoveDeletedKeysChanged(void);
int mvccGcBusy(void);
long long replicationMMFieldReclaimTime(long long now);
unsigned long long mvccGcKeyClockScans(void);
unsigned long long mvccGcElemsKeyResumes(void);
unsigned long mvccElemsCount(void);
unsigned long long mvccElemsPackedCount(void);
unsigned long long mvccKeyElemsLazyFrees(void);
unsigned long long mvccGcElemsRemoved(void);
unsigned long mvccGcElemsBigKeys(void);
void mvccGcFeedStats(unsigned long long *fed_keys, unsigned long long *fed_elems, unsigned long long *psync_refused);
size_t rreplaySeenRangeCount(void);
int replicationMMFlowHolds(client *c, int is_may_replicate_command);
int replicationMMRefWaits(client *c);
void replicationMMFrameDenied(client *c);
int replicationMMClockAheadHolds(client *c);
unsigned long replicationMMClockAheadHeldLinks(void);
void replicationMMClockAheadView(valkeyUpstreamRuntime *runtime, long long *held_ms, long long *refused_ms);
int replicationMMMergeClockAhead(const rdbSaveInfo *rsi);
sds replicationMMRefInfo(sds info);
void replicationMMSkipReset(void);
int replicationMMSkipPlan(client *c, listNode *last_node, size_t last_pos);
long long replicationMMSkipPlanWritten(client *c, ssize_t written);
sds replicationMMSkipInfo(sds info);
long long replicationMMSkipReceived(client *c, long long prev_offset);
void replicationMMSkipNoteFed(client *c, long long prev_offset, long long fed_from);
void replicationMMMergedDone(client *c, long long fed_from);
int replicationMMMergedFeedKeys(int dbid, robj **keys, int n);
void replicationMMSkipFree(client *c);
void replicationMMFlowCron(void);
const char *replicationMMFlowStalledIds(void);
const char *replicationMMFlowReason(void);
int replicationMVCCSaveAuxFields(rio *rdb);
int replicationMVCCSaveOpsAuxFields(rio *rdb);
void replicationMMMergeOpsSent(rdbSaveInfo *rsi);
void replicationMMMergeKeysCount(long long count);
void replicationMVCCMergeKeyEnd(void);
int replicationMMMergeBulkCandidate(void);
int replicationMMGcRemoves(uint64_t ts);
void replicationMMMergeKeyPrefetch(serverDb *db, sds key);
int replicationMMMergeKeyHash(serverDb *db, sds key, uint64_t *hash);
void replicationMVCCSetKeyClock(int dbid, robj *key, uint64_t ts);
int replicationMVCCRestoreClock(client *c, robj *arg, uint64_t *ts);
int replicationMVCCMergeLoadedKey(serverDb *db, sds key, robj **valp, long long *expire, rdbSaveInfo *rsi);
void refreshGoodReplicasCount(void);
int checkGoodReplicasStatus(void);
void processClientsWaitingReplicas(void);
void unblockClientWaitingReplicas(client *c);
int replicationCountAcksByOffset(long long offset);
int replicationCountAOFAcksByOffset(long long offset);
void replicationSendNewlineToPrimary(void);
long long replicationGetReplicaOffset(void);
char *replicationGetReplicaName(client *c);
long long getPsyncInitialOffset(void);
int replicationSetupReplicaForFullResync(client *replica, long long offset);
void changeReplicationId(void);
void clearReplicationId2(void);
void replicationMMKeptReplicasClear(void);
int replicationMMKeptReplicasCount(void);
void replicationMMSwitchReset(void);
void replicationMMSwitchCron(void);
int replicationMMSwitchPoints(void);
void replicationMMSwitchMergedRdb(const rdbSaveInfo *rsi);
sds replicationMMSwitchProgress(void);
sds replicationMMMergeCover(const char *host, int port, unsigned long max_held);
sds replicationMMDataTagsArg(void);
void replicationMMNoteMergeCover(client *c);
int replicationMMRdbFilterBegin(int req, int rdbver, compressionAlgo compr);
void replicationMMDataRunsForked(int req, int rdbver, compressionAlgo compr);
void replicationMMRdbFilterEnd(void);
int replicationMMRdbFilterImports(void);
int replicationMMRdbFilterLeavesImports(void);
int replicationMMRdbFilterKeepSlot(int slot);
int replicationMMRdbFilterActive(void);
int replicationMMRdbFilterKeep(sds mvcc_key);
int replicationMMRdbFilterKeepKey(int dbid, sds key);
int replicationMMRdbFilterSaveAux(rio *rdb);
void replicationMMMergeFilteredNote(sds value);
uint64_t replicationMMGcHigh(void);
void replicationMMGcHighLoad(uint64_t high);
int replicationMMLoadKeepsState(void);
void replicationMMLoadDropState(int aof);
int replicationMMRdbAuxNeeded(void);
int replicaofMMOffBadArity(client *c);
sds replicationMMForgottenAux(void);
sds replicationMMDataCoverAux(int chains);
sds replicationMMAwayElemsAux(void);
sds replicationMMAwayAgesAux(void);
sds replicationMMAwayUnshownAux(void);
int replicationMMAwayUnshownParse(const char *value, uint64_t *clock, int *compared, uint64_t *known);
sds replicationMMDataClampedAux(void);
sds replicationMMDataMergedAux(void);
sds replicationMMDataWrittenAux(void);
sds replicationMMLinkDataAux(int complete_runtimes);
void replicationMMDataEpochNew(void);
void replicationMMRefStreamTell(void);
size_t replicationMMQueueMemory(void);
size_t replicationMMLinkBufferMemory(void);
int replicationMMClientIsLink(const client *c);
unsigned long long replicationMMQueueMemoryMax(void);
unsigned long replicationMMForgottenCount(void);
void replicationMMShutdownToken(char *token);
void createReplicationBacklog(void);
void freeReplicationBacklog(void);
void replicationCachePrimaryUsingMyself(void);
void feedReplicationBacklog(void *ptr, size_t len);
void incrementalTrimReplicationBacklog(size_t blocks);
int canFeedReplicaReplBuffer(client *replica);
void rebaseReplicationBuffer(long long base_repl_offset);
void showLatestBacklog(void);
void rdbPipeReadHandler(struct aeEventLoop *eventLoop, int fd, void *clientData, int mask);
void rdbPipeWriteHandlerConnRemoved(struct connection *conn);
int rdbRegisterAuxField(char *auxfield, rdbAuxFieldEncoder encoder, rdbAuxFieldDecoder decoder);
void slotMigrationPipeReadHandler(struct aeEventLoop *eventLoop, int fd, void *clientData, int mask);
void clearFailoverState(bool success);
void updateFailoverStatus(void);
void abortFailover(const char *err);
const char *getFailoverStateString(void);
sds getReplicaPortString(void);
int sendCurrentOffsetToReplica(client *replica, int dbid);
void replicationSyncFileSent(client *replica);
int replicaRdbVersion(client *replica);
/* Full-sync compression policy: select the codec and gate replica eligibility on capability. */
compressionAlgo replSelectFullSyncCompression(int replica_capa);
bool isReplicaInCohort(client *replica, int req, int rdbver, compressionAlgo compr);
void addRdbReplicaToPsyncWait(client *replica);
void initClientReplicationData(client *c);
void freeClientReplicationData(client *c);
ssize_t replDecodeToQueryBuf(client *primary, const void *wire_buf, size_t wire_len, size_t output_budget);
bool replStreamHasPendingDecode(void);
void replicaReceiveRDBFromPrimaryToDisk(connection *conn, int is_dual_channel, compressionAlgo target_algo);
void replicationMMRdbCheckRun(void *check);
void replicationMMReceiveRun(void *receive);
void replicationMMReceiveCron(void);
sds replicationSendAuth(connection *conn, const char *user, size_t user_len, const char *pass, size_t pass_len);
sds receiveSynchronousResponse(connection *conn);
ConnectionType *connTypeOfReplication(void);
robj *generateSelectCommand(int dictid);

/* Generic persistence functions */
void startLoadingFile(size_t size, char *filename, int rdbflags);
void startLoading(size_t size, int rdbflags, int async);
void loadingAbsProgress(off_t pos);
void loadingIncrProgress(off_t size);
void stopLoading(int success);
void updateLoadingFileName(char *filename);
void startSaving(int rdbflags);
void stopSaving(int success);
int allPersistenceDisabled(void);

#define DISK_ERROR_TYPE_AOF 1  /* Don't accept writes: AOF errors. */
#define DISK_ERROR_TYPE_RDB 2  /* Don't accept writes: RDB errors. */
#define DISK_ERROR_TYPE_NONE 0 /* No problems, we can accept writes. */
int writeCommandsDeniedByDiskError(void);
sds writeCommandsGetDiskErrorMessage(int);

/* RDB persistence */
#include "rdb.h"
#include "mm_list.h"
#include "mm_content.h"
#include "mm_epoch.h"
#include "mm_ops.h"
void killRDBChild(void);
int bg_unlink(const char *filename);

/* AOF persistence */
void flushAppendOnlyFile(int force);
void feedAppendOnlyFile(int dictid, robj **argv, int argc);
sds catAppendOnlyGenericCommand(sds dst, int argc, robj **argv);
void aofRemoveTempFile(pid_t childpid, int from_signal);
int rewriteAppendOnlyFileBackground(void);
int loadAppendOnlyFiles(aofManifest *am, rdbSaveInfo *rsi);
void aofRecordReplicationOffset(void);
void aofMarkReplOffsetDiverged(void);
void stopAppendOnly(void);
int startAppendOnly(void);
int restartAOFWithSyncRdb(void);
void backgroundRewriteDoneHandler(int exitcode, int bysignal);
void killAppendOnlyChild(void);
int aofRewriteInProgress(void);
void aofForklessRewriteDone(int ok, int stopped);
void aofForklessUseFork(void);
void restartAOFAfterSYNC(void);
void aofLoadManifestFromDisk(void);
void aofOpenIfNeededOnServerStart(void);
void aofManifestFree(aofManifest *am);
int aofParseHeader(const char *line, size_t linelen, aofHeader *hdr, const char **err);
int aofParseUint64(const char *s, size_t len, uint64_t *out);
uint64_t aofChecksumHeader(uint64_t crc, const char *line, size_t linelen, const aofHeader *hdr);
int aofChecksumBlock(FILE *fp, long long len, char *buf, uint64_t *crc);
int aofDelHistoryFiles(void);
int aofManifestJobOpen(void);
int aofManifestJobEnd(int wait);
void aofManifestJobRun(void *arg);
void aofManifestDebug(int file_ms, int dir_ms, int dir_fail);
int aofRewriteLimited(void);
long long aofRewriteRetrySec(void);
void aofRewriteDebugDelay(int minutes, int seconds);
int rewriteSlotToAppendOnlyFileRio(rio *aof, int db_num, int hashslot, size_t *key_count);
int aofIOFlushInProgress(void);
long long aofOffloadFlushInFlightMs(void);
void aofSyncNextFlush(void);
void aofOffloadFlushCheckStuck(void);
void aofPipeReadable(aeEventLoop *el, int fd, void *privdata, int mask);
int rewriteSelectDbRio(rio *aof, int db_num);

/* Child info */
void openChildInfoPipe(void);
void closeChildInfoPipe(void);
void sendChildInfoGeneric(childInfoType info_type, size_t keys, size_t repl_output_bytes, double progress, char *pname);
void sendChildCowInfo(childInfoType info_type, char *pname);
void sendChildInfo(childInfoType info_type, size_t keys, char *pname);
void receiveChildInfo(void);

/* Fork helpers */
int serverFork(int purpose);
int hasActiveChildProcess(void);
int isSaveInProgress(void);
int hasActiveSaveOrChild(void);
int isForkBgsaveInProgress(void);
void resetChildState(void);
int isMutuallyExclusiveChildType(int type);

/* acl.c -- Authentication related prototypes. */
extern rax *Users;
extern rax *Roles;
extern user *DefaultUser;
void ACLInit(void);
int ACLModuleHasCommandRules(const struct ValkeyModule *module, sds *rule_out);
/* Return values for ACLCheckAllPerm(). */
#define ACL_OK 0                    /* Permission granted */
#define ACL_DENIED_DB 1             /* Database access denied */
#define ACL_DENIED_CMD 2            /* Command execution denied */
#define ACL_DENIED_KEY 3            /* Key access denied */
#define ACL_DENIED_AUTH 4           /* Only used for ACL LOG entries. */
#define ACL_DENIED_CHANNEL 5        /* Only used for pub/sub commands */
#define ACL_INVALID_TLS_CERT_AUTH 6 /* Only used for TLS Auto-authentication */

/* Context values for addACLLogEntry(). */
#define ACL_LOG_CTX_TOPLEVEL 0
#define ACL_LOG_CTX_LUA 1
#define ACL_LOG_CTX_MULTI 2
#define ACL_LOG_CTX_MODULE 3
#define ACL_LOG_CTX_SCRIPT 4

/* ACL key permission types */
#define ACL_READ_PERMISSION (1 << 0)
#define ACL_WRITE_PERMISSION (1 << 1)
#define ACL_ALL_PERMISSION (ACL_READ_PERMISSION | ACL_WRITE_PERMISSION)

/* Return codes for Authentication functions to indicate the result. */
typedef enum {
    AUTH_OK = 0,
    AUTH_ERR,
    AUTH_NOT_HANDLED,
    AUTH_BLOCKED
} AuthResult;

int ACLCheckUserCredentials(robj *username, robj *password);
int ACLAuthenticateUser(client *c, robj *username, robj *password, robj **err);
void addAuthErrReply(client *c, robj *err);
unsigned long ACLGetCommandID(sds cmdname);
user *ACLGetUserByName(const char *name, size_t namelen);
int ACLUserCheckKeyPerm(user *u, const char *key, int keylen, int flags, bool is_prefix);
int ACLUserCheckChannelPerm(user *u, sds channel, int literal);
int ACLCheckAllUserCommandPerm(user *u, struct serverCommand *cmd, robj **argv, int argc, int dbid, int *idxptr);
int ACLUserCheckCmdWithUnrestrictedKeyAccess(user *u, struct serverCommand *cmd, robj **argv, int argc, int dbid, int flags);
int ACLCheckAllPerm(client *c, int *idxptr);
int ACLSetUser(user *u, const char *op, ssize_t oplen);
sds ACLStringSetUser(user *u, sds username, sds *argv, int argc);
uint64_t ACLGetCommandCategoryFlagByName(const char *name);
int ACLAddCommandCategory(const char *name, uint64_t flag);
void ACLCleanupCategoriesOnFailure(size_t num_acl_categories_added);
int ACLAppendUserForLoading(sds *argv, int argc, int *argc_err);
const char *ACLSetStringError(void);
robj *ACLDescribeUser(user *u);
void ACLLoadUsersAtStartup(void);
void addReplyCommandCategories(client *c, struct serverCommand *cmd);
user *ACLCreateUnlinkedUser(void);
void ACLFreeUserAndKillClients(user *u);
void addACLLogEntry(client *c, int reason, int context, int argpos, sds username, sds object);
sds getAclErrorMessage(int acl_res, user *user, struct serverCommand *cmd, sds errored_val, int verbose);
void ACLUpdateDefaultUserPassword(sds password);
sds genValkeyInfoStringACLStats(sds info);
void ACLRecomputeCommandBitsFromCommandRulesAllUsers(void);
user *ACLGetRoleByName(const char *name, size_t namelen);
int ACLAppendRoleForLoading(sds *argv, int argc, int *argc_err);

/* Sorted sets data type */

/* Input flags. */
#define ZADD_IN_NONE 0
#define ZADD_IN_INCR (1 << 0) /* Increment the score instead of setting it. */
#define ZADD_IN_NX (1 << 1)   /* Don't touch elements not already existing. */
#define ZADD_IN_XX (1 << 2)   /* Only touch elements already existing. */
#define ZADD_IN_GT (1 << 3)   /* Only update existing when new scores are higher. */
#define ZADD_IN_LT (1 << 4)   /* Only update existing when new scores are lower. */

/* Output flags. */
#define ZADD_OUT_NOP (1 << 0)     /* Operation not performed because of conditionals.*/
#define ZADD_OUT_NAN (1 << 1)     /* Only touch elements already existing. */
#define ZADD_OUT_ADDED (1 << 2)   /* The element was new and was added. */
#define ZADD_OUT_UPDATED (1 << 3) /* The element already existed, score updated. */

/* Struct to hold an inclusive/exclusive range spec by score comparison. */
typedef struct {
    double min, max;
    int minex, maxex; /* are min or max exclusive? */
} zrangespec;

/* Struct to hold an inclusive/exclusive range spec by lexicographic comparison. */
typedef struct {
    sds min, max;     /* May be set to shared.(minstring|maxstring) */
    int minex, maxex; /* are min or max exclusive? */
} zlexrangespec;

/* Zset range comparison utilities (used by both listpack and ordered index encodings) */
int zsetScoreGteMin(double value, zrangespec *spec);
int zsetScoreLteMax(double value, zrangespec *spec);
int zsetLexCompare(const char *a, size_t alen, sds b);
int zsetLexGteMin(const char *value, size_t len, zlexrangespec *spec);
int zsetLexLteMax(const char *value, size_t len, zlexrangespec *spec);

/* flags for incrCommandFailedCalls */
#define ERROR_COMMAND_REJECTED (1 << 0) /* Indicate to update the command rejected stats */
#define ERROR_COMMAND_FAILED (1 << 1)   /* Indicate to update the command failed stats */

double zzlGetScore(unsigned char *sptr);
int zzlValidateScores(unsigned char *zl);
void zzlNext(unsigned char *zl, unsigned char **eptr, unsigned char **sptr);
void zzlPrev(unsigned char *zl, unsigned char **eptr, unsigned char **sptr);
unsigned char *zzlFirstInRange(unsigned char *zl, zrangespec *range);
unsigned char *zzlLastInRange(unsigned char *zl, zrangespec *range);
unsigned long zsetLength(const robj *zobj);
void zsetConvert(robj *zobj, int encoding);
void zsetConvertToListpackIfNeeded(robj *zobj, size_t maxelelen, size_t totelelen);
int zsetScore(robj *zobj, sds member, double *score);
typedef void (*zsetElementCallback)(void *privdata, const char *ele, size_t len, double score);
void zsetForEachInRank(robj *zobj, long start, long end, int reverse, zsetElementCallback fn, void *privdata);
int zsetForEachInRange(robj *zobj, int bylex, robj *min, robj *max, zsetElementCallback fn, void *privdata);
int zsetAdd(robj *zobj, double score, sds ele, int in_flags, int *out_flags, double *newscore);
int zsetDel(robj *zobj, sds ele);
robj *zsetDup(robj *o);
void genericZpopCommand(client *c,
                        robj **keyv,
                        int keyc,
                        int where,
                        int emitkey,
                        long count,
                        int use_nested_array,
                        int reply_nil_when_empty,
                        int *deleted);
sds lpGetObject(unsigned char *sptr);
void zsetFreeLexRange(zlexrangespec *spec);
int zsetParseLexRange(robj *min, robj *max, zlexrangespec *spec);
unsigned char *zzlFirstInLexRange(unsigned char *zl, zlexrangespec *range);
unsigned char *zzlLastInLexRange(unsigned char *zl, zlexrangespec *range);
int zzlLexValueGteMin(unsigned char *p, zlexrangespec *spec);
int zzlLexValueLteMax(unsigned char *p, zlexrangespec *spec);

/* Core functions */
int getMaxmemoryState(size_t *total, size_t *logical, size_t *tofree, float *level);
size_t freeMemoryGetNotCountedMemory(void);
int overMaxmemoryAfterAlloc(size_t moremem);
uint64_t getCommandFlags(client *c);
void prepareCommand(client *c);
void prepareCommandQueue(client *c);
void unprepareCommand(client *c);
int processCommand(client *c);
int processPendingCommandAndInputBuffer(client *c);
int processCommandAndResetClient(client *c);
void setupSignalHandlers(void);
#ifdef USE_LIBBACKTRACE
void initLibbacktraceFrameState(void);
#endif
int createSocketAcceptHandler(connListener *sfd, aeFileProc *accept_handler);
connListener *listenerByType(int type);
int changeListener(connListener *listener);
struct serverCommand *lookupSubcommand(struct serverCommand *container, sds sub_name);
struct serverCommand *lookupCommand(robj **argv, int argc);
struct serverCommand *lookupCommandBySdsLogic(hashtable *commands, sds s);
struct serverCommand *lookupCommandBySds(sds s);
struct serverCommand *lookupCommandByCStringLogic(hashtable *commands, const char *s);
struct serverCommand *lookupCommandByCString(const char *s);
struct serverCommand *lookupCommandOrOriginal(robj **argv, int argc);
struct serverCommand *lookupCommandOriginalFirst(robj **argv, int argc);
struct serverCommand *lookupOriginalCommandByCString(const char *s);
int commandCheckExistence(client *c, sds *err);
int commandCheckArity(struct serverCommand *cmd, int argc, sds *err);
void startCommandExecution(void);
int incrCommandStatsOnError(struct serverCommand *cmd, int flags);
void call(client *c, int flags);
void alsoPropagate(int dbid, robj **argv, int argc, int target, int slot);
void alsoPropagateEffect(client *c, robj **argv, int argc);
void postExecutionUnitOperations(void);
void serverOpArrayFree(serverOpArray *oa);
void forceCommandPropagation(client *c, int flags);
void preventCommandPropagation(client *c);
void preventCommandAOF(client *c);
void preventCommandReplication(client *c);
void commandlogPushCurrentCommand(client *c, struct serverCommand *cmd);
void updateCommandLatencyHistogram(struct hdr_histogram **latency_histogram, int64_t duration_hist);
int prepareForShutdown(client *c, int flags);
void replyToClientsBlockedOnShutdown(void);
int abortShutdown(void);
void afterCommand(client *c);
int isReplicatedClient(client *c);
int mustObeyClient(client *c);
bool clientSupportStandAloneRedirect(client *c);
#ifdef __GNUC__
void _serverLog(int level, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
void serverLogFromHandler(int level, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
#else
void serverLogFromHandler(int level, const char *fmt, ...);
void _serverLog(int level, const char *fmt, ...);
#endif
void serverLogRaw(int level, const char *msg);
void serverLogRawFromHandler(int level, const char *msg);
void usage(void);
void updateDictResizePolicy(void);
void populateCommandTable(void);
void resetCommandTableStats(hashtable *commands);
void resetErrorTableStats(void);
void adjustOpenFilesLimit(void);
void incrementErrorCount(const char *fullerr, size_t namelen);
void closeListeningSockets(int unlink_unix_socket);
void updateCachedTime(int update_daylight_info);
void bytesToHuman(char *s, size_t size, unsigned long long n);
void enterExecutionUnit(int update_cached_time, long long us);
void exitExecutionUnit(void);
void resetServerStats(void);
void monitorActiveDefrag(void);
void defragWhileBlocked(void);
const char *evictPolicyToString(void);
size_t objectComputeSize(robj *key, robj *o, size_t sample_size, int dbid);
robj *createStringObjectWithKeyAndExpire(const char *ptr, size_t len, const_sds key, long long expire);
struct serverMemOverhead *getMemoryOverheadData(void);
void freeMemoryOverheadData(struct serverMemOverhead *mh);
void checkChildrenDone(void);
int setOOMScoreAdj(int process_class);
void rejectCommandFormat(client *c, int notify_modules, const char *fmt, ...);
void *activeDefragAlloc(void *ptr);
sds activeDefragSds(sds sdsptr);
robj *activeDefragStringOb(robj *ob);
void dismissSds(sds s);
void dismissMemoryInChild(void);
void tlsResetCertInfo(void);
void trackInstantaneousMetric(int metric, long long current_value, long long current_base, long long factor);
long long getInstantaneousMetric(int metric);

#define RESTART_SERVER_NONE 0
#define RESTART_SERVER_GRACEFULLY (1 << 0)     /* Do proper shutdown. */
#define RESTART_SERVER_CONFIG_REWRITE (1 << 1) /* CONFIG REWRITE before restart.*/
int restartServer(client *c, int flags, mstime_t delay);
int getCachedKeySlot(sds key);
int calculateKeySlot(sds key);

/* kvstore wrappers */
int getKVStoreIndexForKey(sds key);
int getKVStoreIndexUsingCachedSlot(sds key);
int dbExpand(serverDb *db, uint64_t db_size, int try_expand);
int dbExpandExpires(serverDb *db, uint64_t db_size, int try_expand);
robj *dbFind(serverDb *db, sds key);
robj *dbFindExpires(serverDb *db, sds key);
robj *dbFindExpiresWithDictIndex(serverDb *db, sds key, int dict_index);
unsigned long long dbSize(serverDb *db);
unsigned long long dbScan(serverDb *db, unsigned long long cursor, kvstoreScanFunction scan_cb, void *privdata);

/* Set data type */
robj *setTypeCreate(sds value, size_t size_hint);
int setTypeAdd(robj *subject, sds value);
int setTypeAddAux(robj *set, char *str, size_t len, int64_t llval, int str_is_sds);
int setTypeRemove(robj *subject, sds value);
int setTypeRemoveAux(robj *set, char *str, size_t len, int64_t llval, int str_is_sds);
int setTypeIsMember(robj *subject, sds value);
int setTypeIsMemberAux(robj *set, char *str, size_t len, int64_t llval, int str_is_sds);
setTypeIterator *setTypeInitIterator(robj *subject);
void setTypeReleaseIterator(setTypeIterator *si);
int setTypeNext(setTypeIterator *si, char **str, size_t *len, int64_t *llele);
sds setTypeNextObject(setTypeIterator *si);
int setTypeRandomElement(robj *setobj, char **str, size_t *len, int64_t *llele);
unsigned long setTypeSize(const robj *subject);
void setTypeConvert(robj *subject, int enc);
int setTypeConvertAndExpand(robj *setobj, int enc, unsigned long cap, int panic);
robj *setTypeDup(robj *o);

/* Hash data type */
#define HASH_SET_TAKE_FIELD (1 << 0)
#define HASH_SET_TAKE_VALUE (1 << 1)
#define HASH_SET_KEEP_EXPIRY (1 << 2)
#define HASH_SET_COPY 0


long long hashTypeVolatileCount(robj *o);                                    /* total volatile fields, incl. expired-unreaped */
long long hashTypeListpackGetExpiry(unsigned char *zl, unsigned char *vptr); /* expiry of the pair whose value entry is vptr, or EXPIRY_NONE */
bool hashTypeListpackFieldIsValid(long long expiry);                         /* listpack mirror of validateEntry: is a field with this expiry visible now */
void hashTypeFreeVolatileSet(robj *o);                                       /* needed only for freeHashObject */
void hashTypeTrackEntry(robj *o, entry *entry);                              /* needed only for rdbLoadObject */
void hashTypeUpdateVolatileCount(robj *o, long delta);                       /* exported only for rdbLoadObject's HASH_2-to-listpack path */
size_t hashTypeScanDefrag(robj *ob, size_t cursor, void *(*defragAlloc)(void *));
size_t hashTypeDeleteExpiredFields(robj *o, mstime_t now, unsigned long max_fields, robj **out_fields);

void hashTypeConvert(robj *o, int enc);
void hashTypeTryConversion(robj *subject, robj **argv, int start, int end);
int hashTypeExists(robj *o, sds key);
bool hashTypeDelete(robj *o, sds key);
unsigned long hashTypeLength(const robj *o);
void hashTypeInitIterator(robj *subject, hashTypeIterator *hi);
void hashTypeInitVolatileIterator(robj *subject, hashTypeIterator *hi, bool include_expired);
void hashTypeInitPersistentIterator(robj *subject, hashTypeIterator *hi);
void hashTypeResetIterator(hashTypeIterator *hi);
int hashTypeNext(hashTypeIterator *hi);
void hashTypeCurrentFromListpack(hashTypeIterator *hi,
                                 int what,
                                 unsigned char **vstr,
                                 unsigned int *vlen,
                                 long long *vll);
char *hashTypeCurrentFromHashTable(hashTypeIterator *hi, int what, size_t *len);
sds hashTypeCurrentObjectNewSds(hashTypeIterator *hi, int what);
long long hashTypeCurrentExpiry(robj *o, hashTypeIterator *hi);
robj *hashTypeLookupWriteOrCreate(client *c, robj *key);
int hashTypeGetValue(robj *o, sds field, unsigned char **vstr, unsigned int *vlen, long long *vll, long long *expiry);
void createDumpPayload(rio *payload, robj *o, robj *key, int dbid);
robj *hashTypeGetValueObject(robj *o, sds field);
int hashTypeSet(robj *o, sds field, sds value, mstime_t expiry, int flags, bool *expired_overwritten);
robj *hashTypeDup(robj *o);
bool hashTypeHasVolatileFields(robj *o);
int hashTypeUpdateAsStringRef(robj *o, sds field, const char *buf, size_t len);
bool hashTypeHasStringRef(robj *o, sds field);

/* Path hash data type */
typedef struct pathHashObject {
    rax *index;
    uint64_t num_fields;
} pathHashObject;

void freePathHashObject(robj *o);
robj *pathHashTypeDup(robj *o);
size_t pathHashTypeMemUsage(robj *o, size_t sample_size);
void pathHashTypeDigest(unsigned char *digest, robj *o);
void pathHashTypePauseRehashing(pathHashObject *path_hash);
void pathHashTypeResumeRehashing(pathHashObject *path_hash);
size_t pathHashTypeCount(robj *o, const unsigned char *prefix, size_t prefix_len);
int rewritePathHashObject(rio *r, robj *key, robj *o);
sds pathHashElemName(const char *path, size_t path_len, const char *field, size_t field_len);
int pathHashElemSplit(const char *name, size_t len, const char **path, size_t *path_len, const char **field, size_t *field_len);
robj *pathHashTypeGetPayload(robj *o, const char *path, size_t path_len);
void phsetCommand(client *c);
void phmsetCommand(client *c);
void phgetCommand(client *c);
void phmgetCommand(client *c);
void phgetallCommand(client *c);
void phpathexistsCommand(client *c);
void phdelCommand(client *c);
void phprefixesCommand(client *c);
void phpathdelCommand(client *c);
void phscanCommand(client *c);
void phpathscanCommand(client *c);
void phpathcountCommand(client *c);

/* Pub / Sub */
int pubsubUnsubscribeAllChannels(client *c, int notify);
int pubsubUnsubscribeShardAllChannels(client *c, int notify);
void pubsubShardUnsubscribeAllChannelsInSlot(unsigned int slot);
int pubsubUnsubscribeAllPatterns(client *c, int notify);
int pubsubPublishMessage(robj *channel, robj *message, int sharded);
int pubsubPublishMessageAndPropagateToCluster(robj *channel, robj *message, int sharded);
int pubsubPublishMessageFromPeers(robj *channel, robj *message, int sharded);
int pubsubPublishMessageHeld(robj *channel, robj *message, int sharded, long long offset);
void addReplyPubsubMessage(client *c, robj *channel, robj *msg, robj *message_bulk);
int serverPubsubSubscriptionCount(void);
int serverPubsubShardSubscriptionCount(void);
size_t pubsubMemOverhead(client *c);
void unmarkClientAsPubSub(client *c);
int pubsubTotalSubscriptions(void);
hashtable *getClientPubSubChannels(client *c);
hashtable *getClientPubSubShardChannels(client *c);
void initClientPubSubData(client *c);
void freeClientPubSubData(client *c);

/* Keyspace events notification */
void notifyKeyspaceEvent(int type, char *event, robj *key, int dbid);
int keyspaceEventsStringToFlags(char *classes);
sds keyspaceEventsFlagsToString(int flags);

/* Configuration */
/* Configuration Flags */
#define MODIFIABLE_CONFIG 0             /* This is the implied default for a standard \
                                         * config, which is mutable. */
#define IMMUTABLE_CONFIG (1ULL << 0)    /* Can this value only be set at startup? */
#define SENSITIVE_CONFIG (1ULL << 1)    /* Does this value contain sensitive information */
#define DEBUG_CONFIG (1ULL << 2)        /* Values that are useful for debugging. */
#define MULTI_ARG_CONFIG (1ULL << 3)    /* This config receives multiple arguments. */
#define HIDDEN_CONFIG (1ULL << 4)       /* This config is hidden in `config get <pattern>` (used for tests/debugging) */
#define PROTECTED_CONFIG (1ULL << 5)    /* Becomes immutable if enable-protected-configs is enabled. */
#define DENY_LOADING_CONFIG (1ULL << 6) /* This config is forbidden during loading. */
#define ALIAS_CONFIG (1ULL << 7)        /* For configs with multiple names, this flag is set on the alias. */
#define MODULE_CONFIG (1ULL << 8)       /* This config is a module config */
#define VOLATILE_CONFIG (1ULL << 9)     /* The config is a reference to the config data and not the config data itself (ex. \
                                         * a file name containing more configuration like a tls key). In this case we want  \
                                         * to apply the configuration change even if the new config value is the same as    \
                                         * the old. */

/* Numeric Flags */
#define INTEGER_CONFIG 0              /* No flags means a simple integer configuration */
#define MEMORY_CONFIG (1 << 0)        /* Indicates if this value can be loaded as a memory value */
#define PERCENT_CONFIG (1 << 1)       /* Indicates if this value can be loaded as a percent (and stored as a negative int) */
#define OCTAL_CONFIG (1 << 2)         /* This value uses octal representation */
#define UNSIGNED_CONFIG (1 << 3)      /* This value uses unsigned representation */
#define SIGNED_MEMORY_CONFIG (1 << 4) /* A MEMORY_CONFIG that also accepts plain negative integers */

/* Enum Configs contain an array of configEnum objects that match a string with an integer. */
typedef struct configEnum {
    char *name;
    int val;
} configEnum;

/* Type of configuration. */
typedef enum {
    BOOL_CONFIG,
    NUMERIC_CONFIG,
    STRING_CONFIG,
    SDS_CONFIG,
    ENUM_CONFIG,
    SPECIAL_CONFIG,
} configType;

void loadServerConfig(char *filename, char config_from_stdin, char *options);
void appendServerSaveParams(time_t seconds, int changes);
void resetServerSaveParams(void);
struct rewriteConfigState; /* Forward declaration to export API. */
int rewriteConfigRewriteLine(struct rewriteConfigState *state, const char *option, sds line, int force);
void rewriteConfigMarkAsProcessed(struct rewriteConfigState *state, const char *option);
int rewriteConfig(char *path, int force_write);
void initConfigValues(void);
void removeConfig(sds name);
sds getConfigDebugInfo(void);
int allowProtectedAction(int config, client *c);
void updateSharedObjectsWithCompat(void);
void initServerClientMemUsageBuckets(void);
void freeServerClientMemUsageBuckets(void);

/* Module Configuration */
typedef struct ModuleConfig ModuleConfig;
int performModuleConfigSetFromName(sds name, sds value, const char **err);
int performModuleConfigSetDefaultFromName(sds name, const char **err);
void addModuleBoolConfig(const char *module_name, const char *name, int flags, void *privdata, int default_val);
void addModuleStringConfig(const char *module_name, const char *name, int flags, void *privdata, sds default_val);
void addModuleEnumConfig(const char *module_name,
                         const char *name,
                         int flags,
                         void *privdata,
                         int default_val,
                         configEnum *enum_vals);
void addModuleNumericConfig(const char *module_name,
                            const char *name,
                            int flags,
                            void *privdata,
                            long long default_val,
                            int conf_flags,
                            long long lower,
                            long long upper);
void addModuleUnsignedNumericConfig(const char *module_name,
                                    const char *name,
                                    int flags,
                                    void *privdata,
                                    unsigned long long default_val,
                                    int conf_flags,
                                    unsigned long long lower,
                                    unsigned long long upper);
void addModuleConfigApply(list *module_configs, ModuleConfig *module_config);
int moduleConfigApplyConfig(list *module_configs, const char **err, const char **err_arg_name);
int getModuleBoolConfig(ModuleConfig *module_config);
int setModuleBoolConfig(ModuleConfig *config, int val, const char **err);
sds getModuleStringConfig(ModuleConfig *module_config);
int setModuleStringConfig(ModuleConfig *config, sds strval, const char **err);
int getModuleEnumConfig(ModuleConfig *module_config);
int setModuleEnumConfig(ModuleConfig *config, int val, const char **err);
long long getModuleNumericConfig(ModuleConfig *module_config);
int setModuleNumericConfig(ModuleConfig *config, long long val, const char **err);
unsigned long long getModuleUnsignedNumericConfig(ModuleConfig *module_config);
int setModuleUnsignedNumericConfig(ModuleConfig *config, unsigned long long val, const char **err);

/* db.c -- Keyspace access API */
int removeExpire(serverDb *db, robj *key);
void deleteExpiredKeyAndPropagateWithDictIndex(serverDb *db, robj *keyobj, int dict_index);
void deleteExpiredKeyFromOverwriteAndPropagate(client *c, robj *keyobj);
void propagateDeletion(serverDb *db, robj *key, int lazy, int slot);
int propagateFieldsDeletion(serverDb *db, robj *o, size_t n_fields, robj *fields[], int slot);
size_t dbReclaimExpiredFields(robj *o, serverDb *db, mstime_t now, unsigned long max_entries, int didx);
int keyIsExpired(serverDb *db, robj *key);
long long getExpire(serverDb *db, robj *key);
robj *setExpire(client *c, serverDb *db, robj *key, long long when);
int checkAlreadyExpired(mstime_t when);
robj *lookupKeyRead(serverDb *db, robj *key);
robj *lookupKeyWrite(serverDb *db, robj *key);
robj *lookupKeyReadOrReply(client *c, robj *key, robj *reply);
robj *lookupKeyWriteOrReply(client *c, robj *key, robj *reply);
robj *lookupKeyReadWithFlags(serverDb *db, robj *key, int flags);
robj *lookupKeyWriteWithFlags(serverDb *db, robj *key, int flags);
robj *objectCommandLookup(client *c, robj *key);
robj *objectCommandLookupOrReply(client *c, robj *key, robj *reply);
int objectSetLRUOrLFU(robj *val, long long lfu_freq, long long lru_idle_secs);
#define LOOKUP_NONE 0
#define LOOKUP_NOTOUCH (1 << 0)   /* Don't update LRU. */
#define LOOKUP_NONOTIFY (1 << 1)  /* Don't trigger keyspace event on key misses. */
#define LOOKUP_NOSTATS (1 << 2)   /* Don't update keyspace hits/misses counters. */
#define LOOKUP_WRITE (1 << 3)     /* Delete expired keys even in replicas. */
#define LOOKUP_NOEXPIRE (1 << 4)  /* Avoid deleting lazy expired keys. */
#define LOOKUP_NOHOTKEYS (1 << 5) /* Don't feed hot-key detection (introspection). */
#define LOOKUP_NOEFFECTS \
    (LOOKUP_NONOTIFY | LOOKUP_NOSTATS | LOOKUP_NOTOUCH | LOOKUP_NOEXPIRE | LOOKUP_NOHOTKEYS) /* Avoid any effects from fetching the key */

void dbAdd(serverDb *db, robj *key, robj **valref);
int dbAddRDBLoad(serverDb *db, sds key, robj **valref);
int dbAddRDBLoadWithHash(serverDb *db, sds key, uint64_t hash, robj **valref);
void dbReplaceValue(serverDb *db, robj *key, robj **valref);

#define SETKEY_KEEPTTL 1
#define SETKEY_NO_SIGNAL 2
#define SETKEY_ALREADY_EXIST 4
#define SETKEY_DOESNT_EXIST 8
#define SETKEY_ADD_OR_UPDATE 16 /* Key most likely doesn't exists */
void setKey(client *c, serverDb *db, robj *key, robj **valref, int flags);
robj *dbRandomKey(serverDb *db);
int dbGenericDelete(serverDb *db, robj *key, int async, int flags);
int dbSyncDelete(serverDb *db, robj *key);
int dbDelete(serverDb *db, robj *key);
robj *dbUnshareStringValue(serverDb *db, robj *key, robj *o);

#define EMPTYDB_NO_FLAGS 0           /* No flags. */
#define EMPTYDB_ASYNC (1 << 0)       /* Reclaim memory in another thread. */
#define EMPTYDB_NOFUNCTIONS (1 << 1) /* Indicate not to flush the functions. */
typedef int(emptyDataHashtableFilter)(int didx);
long long emptyData(int dbnum, int flags, void(callback)(hashtable *));
long long emptyDbStructure(serverDb **dbarray, int dbnum, int async, void(callback)(hashtable *));
void resetDbExpiryState(serverDb *db);
int parseFlushCommandFlags(client *c, int *flags);
int parseFlushCommandFlagsOrReply(client *c, int *flags);
void flushAllDataAndResetRDB(int flags);
long long dbTotalServerKeyCount(void);
serverDb *initTempDb(int id);
void discardTempDb(serverDb **tempDb);
int selectDb(client *c, int id);
void signalModifiedKey(client *c, serverDb *db, robj *key);
void signalFlushedDb(int dbid, int async);
int parseScanOptionsOrReply(client *c, robj *o, int start_idx, bool allow_slot, scanOptions *opts);
void scanGenericCommand(client *c, robj *o, unsigned long long cursor);
void scanGenericCommandWithOptions(client *c, robj *o, unsigned long long cursor, const scanOptions *opts, const clusterScanCtx *cluster_ctx);
int parseScanCursorOrReply(client *c, sds buf, unsigned long long *cursor);
int dbAsyncDelete(serverDb *db, robj *key);
void emptyDbAsync(serverDb *db);
size_t lazyfreeGetPendingObjectsCount(void);
size_t lazyfreeGetFreedObjectsCount(void);
void lazyfreeResetStats(void);
void freeObjAsync(robj *key, robj *obj, int dbid);
size_t lazyfreeGetFreeEffort(robj *key, robj *obj, int dbid);
void freeReplicationBacklogRefMemAsync(list *blocks, rax *index);
void freePendingReplDataBufAsync(list *pending_repl_data_blocks);
int freeDictAsync(dict *d);
int freeMemAsync(void (*free_fn)(void *), void *ptr, size_t effort);
int lazyfreeEffortIsLarge(size_t effort);
void dbUntrackKeyWithVolatileItems(serverDb *db, robj *o);
void dbTrackKeyWithVolatileItems(serverDb *db, robj *o);
void dbUpdateObjectWithVolatileItemsTracking(serverDb *db, robj *o);

/* API to get key arguments from commands */
#define GET_KEYSPEC_DEFAULT 0
#define GET_KEYSPEC_INCLUDE_NOT_KEYS (1 << 0) /* Consider 'fake' keys as keys */
#define GET_KEYSPEC_RETURN_PARTIAL (1 << 1)   /* Return all keys that can be found */

int getKeysFromCommandWithSpecs(struct serverCommand *cmd,
                                robj **argv,
                                int argc,
                                int search_flags,
                                getKeysResult *result);
keyReference *getKeysPrepareResult(getKeysResult *result, int numkeys);
int getKeysFromCommand(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int getKeysUsingKeySpecs(struct serverCommand *cmd, robj **argv, int argc, int search_flags, getKeysResult *result);
int doesCommandHaveKeys(struct serverCommand *cmd);
int getChannelsFromCommand(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int doesCommandHaveChannelsWithFlags(struct serverCommand *cmd, int flags);
void getKeysFreeResult(getKeysResult *result);
int sintercardGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int msetexGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int zunionInterDiffGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int zunionInterDiffStoreGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int evalGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int functionGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int sortGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int sortROGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int migrateGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int georadiusGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int xreadGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int lmpopGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int blmpopGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int zmpopGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int bzmpopGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int setGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);
int bitfieldGetKeys(struct serverCommand *cmd, robj **argv, int argc, getKeysResult *result);

unsigned short crc16(const char *buf, int len);

/* Sentinel */
void initSentinelConfig(void);
void initSentinel(void);
void sentinelTimer(void);
const char *sentinelHandleConfiguration(char **argv, int argc);
void queueSentinelConfig(sds *argv, int argc, int linenum, sds line);
void loadSentinelConfigFromQueue(void);
void sentinelIsRunning(void);
void sentinelCheckConfigFile(void);
void sentinelCommand(client *c);
void sentinelInfoCommand(client *c);
void sentinelPublishCommand(client *c);
void sentinelRoleCommand(client *c);

/* valkey-check-rdb & aof */
int redis_check_rdb(char *rdbfilename, FILE *fp);
int redis_check_rdb_main(int argc, char **argv, FILE *fp);
int redis_check_aof_main(int argc, char **argv);

/* Scripting */
void freeEvalScripts(dict *scripts, list *scripts_lru_list, list *engine_callbacks);
void freeEvalScriptsAsync(dict *scripts, list *scripts_lru_list, list *engine_callbacks);
void freeFunctionsAsync(functionsLibCtx *lib_ctx, list *engine_callbacks);
void sha1hex(char *digest, char *script, size_t len);
unsigned long evalMemory(void);
dict *evalCtxScriptsDict(void);
unsigned long scriptsMemoryOverhead(void);
unsigned long evalScriptsMemoryOverhead(void);
void startScriptsEvictionTimeProc(void);
uint64_t evalGetCommandFlags(client *c, uint64_t orig_flags);
uint64_t fcallGetCommandFlags(client *c, uint64_t orig_flags);
/* Multi-master: what the static check of the code of a script or a function showed (mmOpsScriptKeyspace()): not checked
 * yet, it cannot call a command that can use any key, or it can (DBSIZE, SCAN, KEYS, a module command). */
#define MM_SCRIPT_KEYSPACE_UNKNOWN 0
#define MM_SCRIPT_KEYSPACE_NO 1
#define MM_SCRIPT_KEYSPACE_YES 2
int evalScriptMMKeyspace(robj *script, int evalsha);
int fcallScriptMMKeyspace(robj *function_name);
int isInsideYieldingLongCommand(void);

/* Cache of recently used small arguments to avoid malloc calls. */
#define LUA_CMD_OBJCACHE_SIZE 32
#define LUA_CMD_OBJCACHE_MAX_LEN 64

/* Blocked clients API */
void processUnblockedClients(void);
void initClientBlockingState(client *c);
void freeClientBlockingState(client *c);
void resetBlockedClientPendingReply(client *c);
void blockClient(client *c, int btype);
void unblockClient(client *c, int queue_for_reprocessing);
void unblockClientOnTimeout(client *c);
void unblockClientOnError(client *c, const char *err_str);
void queueClientForReprocessing(client *c);
int blockedClientMayTimeout(client *c);
void replyToBlockedClientTimedOut(client *c);
int getTimeoutFromObjectOrReply(client *c, robj *object, mstime_t *timeout, int unit);
void disconnectOrRedirectAllBlockedClients(void);
void handleClientsBlockedOnKeys(void);
void signalKeyAsReady(serverDb *db, robj *key, int type);
void blockForKeys(client *c, int btype, robj **keys, int numkeys, mstime_t timeout, int unblock_on_nokey);
void blockClientShutdown(client *c);
void blockPostponeClient(client *c);
void blockClientInUseOnKeys(client *c, int num_keys, robj *keys[]);
void unblockClientsInUseOnKey(robj *key);
void unblockClientsInUseOnAllKeys(void);
void blockClientForReplicaAck(client *c, mstime_t timeout, long long offset, int numreplicas, int numlocal);
void replicationRequestAckFromReplicas(void);
void signalDeletedKeyAsReady(serverDb *db, robj *key, int type);
void updateStatsOnUnblock(client *c, long blocked_us, long reply_us, int failed_or_rejected);
void scanDatabaseForDeletedKeys(serverDb *emptied, serverDb *replaced_with);
void totalNumberOfStatefulKeys(unsigned long *blocking_keys,
                               unsigned long *blocking_keys_on_nokey,
                               unsigned long *watched_keys);
void blockedBeforeSleep(void);

/* timeout.c -- Blocked clients timeout and connections timeout. */
void addClientToTimeoutTable(client *c);
void removeClientFromTimeoutTable(client *c);
void handleBlockedClientsTimeout(void);
void encodeTimeoutKey(client *c, uint64_t timeout, unsigned char *buf_out);
void decodeTimeoutKey(unsigned char *buf, uint64_t *timeout_ptr, client **client_ptr);
int clientsCronHandleTimeout(client *c, mstime_t now_ms);

/* evict.c -- maxmemory handling and LRU eviction. */
void evictionPoolAlloc(void);
#define EVICT_OK 0
#define EVICT_RUNNING 1
#define EVICT_FAIL 2
int performEvictions(void);
int replicaIgnoresMaxmemory(void);
void startEvictionTimeProc(void);

/* Keys hashing/comparison functions for dict.c and hashtable.c hash tables. */
uint8_t *getConfigurableHashSeed(void);
uint64_t dictSdsHash(const void *key);
uint64_t dictSdsCaseHash(const void *key);
uint64_t dictObjHash(const void *key);
uint64_t dictCStrHash(const void *key);
uint64_t dictCStrCaseHash(const void *key);
uint64_t dictEncObjHash(const void *key);
int dictSdsKeyCompare(const void *key1, const void *key2);
int dictSdsKeyCaseCompare(const void *key1, const void *key2);
int dictObjKeyCompare(const void *key1, const void *key2);
int dictCStrKeyCompare(const void *key1, const void *key2);
int dictCStrKeyCaseCompare(const void *key1, const void *key2);
int dictEncObjKeyCompare(const void *key1, const void *key2);
void dictSdsDestructor(void *val);
void dictListDestructor(void *val);
void dictEntryDestructorSdsKey(void *entry);
void dictEntryDestructorSdsKeyValue(void *entry);
void dictEntryDestructorSdsKeyListValue(void *entry);

/* Git SHA1 */
char *serverGitSHA1(void);
char *serverGitDirty(void);
uint64_t serverBuildId(void);
const char *serverBuildIdRaw(void);
char *serverBuildIdString(void);

/* Commands prototypes */
void authCommand(client *c);
void pingCommand(client *c);
void echoCommand(client *c);
void commandCommand(client *c);
void commandCountCommand(client *c);
void commandListCommand(client *c);
void commandInfoCommand(client *c);
void invalidateCommandCache(void);
void commandGetKeysCommand(client *c);
void commandGetKeysAndFlagsCommand(client *c);
void commandHelpCommand(client *c);
void commandDocsCommand(client *c);
void setCommand(client *c);
void setnxCommand(client *c);
void setexCommand(client *c);
void psetexCommand(client *c);

void delexGenericCommand(client *c, int flag, robj *compare_value);
void delexCommand(client *c);
void delifeqCommand(client *c);
void getCommand(client *c);
void getexCommand(client *c);
void getdelCommand(client *c);
void delCommand(client *c);
void unlinkCommand(client *c);
void existsCommand(client *c);
void setbitCommand(client *c);
void getbitCommand(client *c);
void bitfieldCommand(client *c);
void bitfieldroCommand(client *c);
void setrangeCommand(client *c);
void getrangeCommand(client *c);
void incrCommand(client *c);
void decrCommand(client *c);
void incrbyCommand(client *c);
void decrbyCommand(client *c);
void incrbyfloatCommand(client *c);
void increxCommand(client *c);
void selectCommand(client *c);
void swapdbCommand(client *c);
void randomkeyCommand(client *c);
void keysCommand(client *c);
void scanCommand(client *c);
void dbsizeCommand(client *c);
void lastsaveCommand(client *c);
void saveCommand(client *c);
void bgsaveCommand(client *c);
void bgrewriteaofCommand(client *c);
void shutdownCommand(client *c);
void slowlogCommand(client *c);
void commandlogCommand(client *c);
void moveCommand(client *c);
void copyCommand(client *c);
void renameCommand(client *c);
void renamenxCommand(client *c);
void lpushCommand(client *c);
void rpushCommand(client *c);
void lpushxCommand(client *c);
void rpushxCommand(client *c);
void linsertCommand(client *c);
void lpopCommand(client *c);
void rpopCommand(client *c);
void lmpopCommand(client *c);
void llenCommand(client *c);
void lindexCommand(client *c);
void lrangeCommand(client *c);
void ltrimCommand(client *c);
void typeCommand(client *c);
void lsetCommand(client *c);
void saddCommand(client *c);
void sremCommand(client *c);
void smoveCommand(client *c);
void sismemberCommand(client *c);
void smismemberCommand(client *c);
void scardCommand(client *c);
void spopCommand(client *c);
void srandmemberCommand(client *c);
void sinterCommand(client *c);
void sinterCardCommand(client *c);
void sinterstoreCommand(client *c);
void sunionCommand(client *c);
void sunionstoreCommand(client *c);
void sdiffCommand(client *c);
void sdiffstoreCommand(client *c);
void sscanCommand(client *c);
void syncCommand(client *c);
void flushdbCommand(client *c);
void flushallCommand(client *c);
void sortCommand(client *c);
void sortroCommand(client *c);
void lremCommand(client *c);
void lposCommand(client *c);
void rpoplpushCommand(client *c);
void lmoveCommand(client *c);
void infoCommand(client *c);
void mgetCommand(client *c);
void monitorCommand(client *c);
void expireCommand(client *c);
void expireatCommand(client *c);
void pexpireCommand(client *c);
void pexpireatCommand(client *c);
void getsetCommand(client *c);
void ttlCommand(client *c);
void touchCommand(client *c);
void pttlCommand(client *c);
void expiretimeCommand(client *c);
void pexpiretimeCommand(client *c);
void persistCommand(client *c);
void replicaofCommand(client *c);
void multimasterCommand(client *c);
sds replicationMMMeshInfo(sds info);
void roleCommand(client *c);
void debugCommand(client *c);
void msetCommand(client *c);
void msetnxCommand(client *c);
void msetexCommand(client *c);
void zaddCommand(client *c);
void zincrbyCommand(client *c);
void zrangeCommand(client *c);
void zrangebyscoreCommand(client *c);
void zrevrangebyscoreCommand(client *c);
void zrangebylexCommand(client *c);
void zrevrangebylexCommand(client *c);
void zcountCommand(client *c);
void zlexcountCommand(client *c);
void zrevrangeCommand(client *c);
void zcardCommand(client *c);
void zremCommand(client *c);
void zscoreCommand(client *c);
void zmscoreCommand(client *c);
void zremrangebyscoreCommand(client *c);
void zremrangebylexCommand(client *c);
void zpopminCommand(client *c);
void zpopmaxCommand(client *c);
void zmpopCommand(client *c);
void bzpopminCommand(client *c);
void bzpopmaxCommand(client *c);
void bzmpopCommand(client *c);
void zrandmemberCommand(client *c);
void multiCommand(client *c);
void execCommand(client *c);
void discardCommand(client *c);
void blpopCommand(client *c);
void brpopCommand(client *c);
void blmpopCommand(client *c);
void brpoplpushCommand(client *c);
void blmoveCommand(client *c);
void appendCommand(client *c);
void strlenCommand(client *c);
void zrankCommand(client *c);
void zrevrankCommand(client *c);
void hsetCommand(client *c);
void hsetnxCommand(client *c);
void hsetexCommand(client *c);
void mmnextidCommand(client *c);

#define MM_OWNER_NONE 0
#define MM_OWNER_SELF 1
#define MM_OWNER_REMOTE 2
#define MM_OWNER_MIXED 3
#define MM_OWNER_UNKNOWN 4
int mmOwnerActive(void);
int mmOwnerClassify(struct serverCommand *cmd, robj **argv, int argc);
const char *mmOwnerRejectReason(client *c, int cmd_class, int nested);
void mmOwnerForward(client *c);
void mmOwnerTimedOut(client *c);
int mmOwnerClientUnblock(client *c, int error);
void mmOwnerUnblocked(client *c);
unsigned long mmOwnerBlockingLinks(void);
void mmOwnerCron(void);
void mmOwnerNotePeerWrite(struct serverCommand *cmd, robj **argv, int argc);
void mmOwnerConfigChanged(void);
void mmOwnerMapChanged(const char *seed_host, int seed_port);
sds mmOwnerInfo(sds info);
int replicationMMPeerClusterSlotNode(const char *seed_host, int seed_port, int slot, const char **host, int *port);
int replicationMMPeerClusterReadMap(const char *seed_host, int seed_port);
void hgetexCommand(client *c);
void hgetCommand(client *c);
void hgetdelCommand(client *c);
void hmgetCommand(client *c);
void hdelCommand(client *c);
void hlenCommand(client *c);
void hstrlenCommand(client *c);
void zremrangebyrankCommand(client *c);
void zunionstoreCommand(client *c);
void zinterstoreCommand(client *c);
void zdiffstoreCommand(client *c);
void zunionCommand(client *c);
void zinterCommand(client *c);
void zinterCardCommand(client *c);
void zrangestoreCommand(client *c);
void zdiffCommand(client *c);
void zscanCommand(client *c);
void hkeysCommand(client *c);
void hvalsCommand(client *c);
void hgetallCommand(client *c);
void hexistsCommand(client *c);
void hscanCommand(client *c);
void hrandfieldCommand(client *c);
void hexpireCommand(client *c);
void hexpireatCommand(client *c);
void hpexpireCommand(client *c);
void hpexpireatCommand(client *c);
void httlCommand(client *c);
void hpttlCommand(client *c);
void hexpiretimeCommand(client *c);
void hpexpiretimeCommand(client *c);
void hpersistCommand(client *c);
void configSetCommand(client *c);
void configGetCommand(client *c);
void configResetStatCommand(client *c);
void configRewriteCommand(client *c);
void configHelpCommand(client *c);
void configInfoCommand(client *c);
void hincrbyCommand(client *c);
void hincrbyfloatCommand(client *c);
void subscribeCommand(client *c);
void unsubscribeCommand(client *c);
void psubscribeCommand(client *c);
void punsubscribeCommand(client *c);
void publishCommand(client *c);
void pubsubCommand(client *c);
void spublishCommand(client *c);
void ssubscribeCommand(client *c);
void sunsubscribeCommand(client *c);
void watchCommand(client *c);
void unwatchCommand(client *c);
void clusterCommand(client *c);
void clusterKeySlotCommand(client *c);
void clusterSlotStatsCommand(client *c);
void clusterscanCommand(client *c);
void restoreCommand(client *c);
void mvccrestoreCommand(client *c);
void mvccstateCommand(client *c);
void listopCommand(client *c);
void mmopCommand(client *c);
void mmfoldCommand(client *c);
void mmexpiredCommand(client *c);
void mvccxaddCommand(client *c);
void mvccsremCommand(client *c);
void replicationMMSlotExportFeed(void);
void replicationMMSlotExportStarted(void);
const char *replicationMMSlotEstablishCapa(void);
int replicationMMSlotSnapshot(rio *aof, list *slot_ranges, int held, int floors);
sds replicationMMSlotAppliedExport(list *slot_ranges);
const char *replicationMMSlotMigrationCapa(void);
int replicationMMRefuseSetSlot(client *c);
int replicationMMCommandPausesWithWrites(client *c);
void replicationMMBusyEnded(void);
unsigned long replicationMVCCSlotFlushClockCount(void);
extern dictType mvccKeyClockDictType;
dict *replicationMMKeyClockTableCreate(int load);
unsigned long replicationMMKeyClockCount(dict *d);
unsigned long replicationMMKeyTieBreakCount(dict *d);
uint64_t *replicationMMKeyClockEntryClock(dictEntry *de);
const char *replicationMMKeyClockEntryTieBreak(dictEntry *de, mvccTieBuf *buf);
int replicationMMKeyClockLoadAdd(dict *d, const char *mk, size_t len, uint64_t ts);
void replicationMMKeyClockLoadTieBreak(dict *d, const char *mk, size_t len, const char *tb, size_t tblen);
int replicationMMKeyClockLoadEntry(dict *d, const char *mk, size_t len, uint64_t ts, const char *tb, size_t tblen, int *added, uint64_t *term);
void migrateCommand(client *c);
void askingCommand(client *c);
void readonlyCommand(client *c);
void readwriteCommand(client *c);
int verifyDumpPayload(unsigned char *p, size_t len, uint16_t *rdbver_ptr);
void dumpCommand(client *c);
void objectCommand(client *c);
void memoryCommand(client *c);
void clientCommand(client *c);
void clientHelpCommand(client *c);
void clientIDCommand(client *c);
void clientInfoCommand(client *c);
void clientListCommand(client *c);
void clientReplyCommand(client *c);
void clientNoEvictCommand(client *c);
void clientKillCommand(client *c);
void clientUnblockCommand(client *c);
void clientSetNameCommand(client *c);
void clientGetNameCommand(client *c);
void clientUnpauseCommand(client *c);
void clientPauseCommand(client *c);
void clientTrackingCommand(client *c);
void clientCachingCommand(client *c);
void clientGetredirCommand(client *c);
void clientTrackingInfoCommand(client *c);
void clientNoTouchCommand(client *c);
void clientCapaCommand(client *c);
void clientImportSourceCommand(client *c);
void helloCommand(client *c);
void clientSetinfoCommand(client *c);
void evalCommand(client *c);
void evalRoCommand(client *c);
void evalShaCommand(client *c);
void evalShaRoCommand(client *c);
void scriptCommand(client *c);
void fcallCommand(client *c);
void fcallroCommand(client *c);
void functionLoadCommand(client *c);
void functionDeleteCommand(client *c);
void functionKillCommand(client *c);
void functionStatsCommand(client *c);
void functionListCommand(client *c);
void functionHelpCommand(client *c);
void functionFlushCommand(client *c);
void functionRestoreCommand(client *c);
void functionDumpCommand(client *c);
void timeCommand(client *c);
void bitopCommand(client *c);
void bitcountCommand(client *c);
void bitposCommand(client *c);
void replconfCommand(client *c);
void rreplayCommand(client *c);
void mmpublishCommand(client *c);
void replicationMMClusterPublish(robj *channel, robj *message, int sharded);
void waitCommand(client *c);
void waitaofCommand(client *c);
void georadiusbymemberCommand(client *c);
void georadiusbymemberroCommand(client *c);
void georadiusCommand(client *c);
void georadiusroCommand(client *c);
void geoaddCommand(client *c);
void geohashCommand(client *c);
void geoposCommand(client *c);
void geodistCommand(client *c);
void geosearchCommand(client *c);
void geosearchstoreCommand(client *c);
void pfselftestCommand(client *c);
void pfaddCommand(client *c);
void pfcountCommand(client *c);
void pfmergeCommand(client *c);
void pfdebugCommand(client *c);
void latencyCommand(client *c);
void moduleCommand(client *c);
void securityWarningCommand(client *c);
void xaddCommand(client *c);
void xrangeCommand(client *c);
void xrevrangeCommand(client *c);
void xlenCommand(client *c);
void xreadCommand(client *c);
void xgroupCommand(client *c);
void xsetidCommand(client *c);
void xackCommand(client *c);
void xpendingCommand(client *c);
void xclaimCommand(client *c);
void xautoclaimCommand(client *c);
void xinfoCommand(client *c);
void xdelCommand(client *c);
void xackdelCommand(client *c);
void xdelexCommand(client *c);
void xtrimCommand(client *c);
void lolwutCommand(client *c);
void aclCommand(client *c);
void lcsCommand(client *c);
void quitCommand(client *c);
void resetCommand(client *c);
void failoverCommand(client *c);
void hotkeysGetCommand(client *c);
void hotkeysResetCommand(client *c);
void hotkeysHelpCommand(client *c);

/* Helper functions for getting database id args from argv, argc */
int *selectDbIdArgs(robj **argv, int argc, int *count);
int *swapdbDbIdArgs(robj **argv, int argc, int *count);
int *moveDbIdArgs(robj **argv, int argc, int *count);
int *copyDbIdArgs(robj **argv, int argc, int *count);

#if defined(__GNUC__)
void *calloc(size_t count, size_t size) __attribute__((deprecated));
void free(void *ptr) __attribute__((deprecated));
void *malloc(size_t size) __attribute__((deprecated));
void *realloc(void *ptr, size_t size) __attribute__((deprecated));
#endif

/* Debugging stuff */
void _serverAssertWithInfo(const client *c, const robj *o, const char *estr, const char *file, int line);
void _serverAssert(const char *estr, const char *file, int line);
#ifdef __GNUC__
void _serverPanic(const char *file, int line, const char *msg, ...) __attribute__((format(printf, 3, 4)));
#else
void _serverPanic(const char *file, int line, const char *msg, ...);
#endif
void serverLogObjectDebugInfo(const robj *o);
void setupDebugSigHandlers(void);
void setupSigSegvHandler(void);
void removeSigSegvHandlers(void);
const char *getSafeInfoString(const char *s, size_t len, char **tmp);
dict *genInfoSectionDict(robj **argv, int argc, char **defaults, int *out_all, int *out_everything);
void releaseInfoSectionDict(dict *sec);
sds genValkeyInfoString(dict *section_dict, int all_sections, int everything);
sds genModulesInfoString(sds info);
void applyWatchdogPeriod(void);
void watchdogScheduleSignal(int period);
void serverLogHexDump(int level, char *descr, void *value, size_t len);
int memtest_preserving_test(unsigned long *m, size_t bytes, int passes);
void mixDigest(unsigned char *digest, const void *ptr, size_t len);
void mixObjectValueDigest(serverDb *db, robj *keyobj, unsigned char *digest, robj *o);
void xorDigest(unsigned char *digest, const void *ptr, size_t len);
sds catSubCommandFullname(const char *parent_name, const char *sub_name);
void commandAddSubcommand(struct serverCommand *parent, struct serverCommand *subcommand);
void debugSleepFull(long long usec);
void debugDelay(int usec);
void killThreads(void);
void makeThreadKillable(void);
serverDb *createDatabase(int id);
int dbHasNoKeys(int dbid);
bool dbsHaveNoKeys(void);
serverDb *createDatabaseIfNeeded(int id);
serverDb *createDatabaseInArrayIfNeeded(serverDb **dbarray, int id);
void trackCreatedDatabase(int id);

/* Returns the first position at or after pos in server.created_db_ids that
 * holds an id greater than last_id, or created_db_count when there is none. */
static inline int createdDbIndexAfter(int pos, int last_id) {
    while (pos < server.created_db_count && server.created_db_ids[pos] <= last_id) pos++;
    return pos;
}

/* Iterates over the databases that exist in server.db[], in ascending id order.
 * Databases are created lazily, and the NULL entries of server.db[] are not
 * visited. 'db' is a serverDb * declared by the caller.
 *
 * The loop body may create databases, for example through a module callback.
 * The loop remembers the id of the last visited database and moves to the
 * first id greater than it, so every database that existed when the loop
 * started is visited exactly once. A database created with an id greater than
 * the current one is visited too; one created with a smaller id is not. */
#define forEachCreatedDb(db)                                                                \
    for (int _cdb_idx = 0, _cdb_last = -1;                                                  \
         (_cdb_idx = createdDbIndexAfter(_cdb_idx, _cdb_last)) < server.created_db_count && \
         ((db) = server.db[_cdb_last = server.created_db_ids[_cdb_idx]], 1);                \
         _cdb_idx++)
void swapMainDbWithTempDb(serverDb **tempDb);
sds getVersion(void);
void debugPauseProcess(void);

/* Use macro for checking log level to avoid evaluating arguments in cases log
 * should be ignored due to low level. */
#define serverLog(level, ...)                           \
    do {                                                \
        if (((level) & 0xff) < server.verbosity) break; \
        _serverLog(level, __VA_ARGS__);                 \
    } while (0)

/* dualChannelServerLog - Log messages related to dual-channel operations
 * This macro wraps the serverLog function, prepending "<Dual Channel>"
 * to the log message. */
#define dualChannelServerLog(level, ...) serverLog(level, "Dual channel replication: " __VA_ARGS__)

#define replicaBioSaveServerLog(level, ...) serverLog(level, "Replica bio thread: " __VA_ARGS__)

#define serverDebug(fmt, ...) printf("DEBUG %s:%d > " fmt "\n", __FILE__, __LINE__, __VA_ARGS__)
#define serverDebugMark() printf("-- MARK %s:%d --\n", __FILE__, __LINE__)

void serverInitThreadAttribute(pthread_attr_t *attr);
int iAmPrimary(void);

#define STRINGIFY_(x) #x
#define STRINGIFY(x) STRINGIFY_(x)

#endif
