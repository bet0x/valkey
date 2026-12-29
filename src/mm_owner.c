/* Owned keys of a multi-master mesh: the writes of keys that match multi-master-owned-keys go to one owner node, so
 * commands such as INCR give the replies of one node. See val-specs spec 018. */

#include "server.h"
#include "connection.h"
#include "cluster.h"
#include <math.h>

typedef struct mmOwnerLink mmOwnerLink;

typedef enum {
    MMOW_REQ_CLIENT,
    MMOW_REQ_INTERNAL,
    MMOW_REQ_LINK_ID,
    MMOW_REQ_UNBLOCK,
} mmOwnerReqKind;

/* block_ms: the time that a blocking command can wait on the owner (0: no limit).
 * unblock: CLIENT UNBLOCK of the waiting client ('t': TIMEOUT, 'e': ERROR).
 * target: the ID of the request that a CLIENT UNBLOCK on the owner is for. */
typedef struct mmOwnerReq {
    uint64_t id;
    uint64_t client_id;
    mmOwnerReqKind kind;
    mmOwnerLink *link;
    long long block_ms;
    int started;
    char unblock;
    uint64_t target;
} mmOwnerReq;

/* A blocking link carries one blocking command at a time. It is in mmow.busy (idle_since 0) or in mmow.idle (node). */
struct mmOwnerLink {
    sds name;
    sds host;
    int port;
    int resp;
    connection *conn;
    int connected;
    sds obuf;
    sds rbuf;
    list *pending;
    int db;
    mstime_t fail_time;
    int blocking;
    long long owner_client_id;
    mstime_t idle_since;
    listNode *node;
};

static struct {
    sds *patterns;
    int npatterns;
    int self;
    sds host;
    int port;
    dict *links;
    list *busy;
    list *idle;
    uint64_t next_req_id;
    unsigned long long forwarded;
    unsigned long long errors;
    unsigned long long conflicts;
    unsigned long long waiting;
    time_t conflict_log;
} mmow;

#define MMOW_MAX_REPLY_DEPTH 64
#define MMOW_RETRY_MS 1000
#define MMOW_IDLE_MAX 64
#define MMOW_IDLE_MS 10000
#define MMOW_UNBLOCK_MS 5000

static int mmowKeyMatches(robj *key) {
    robj *d = getDecodedObject(key);
    sds k = objectGetVal(d);
    int match = 0;
    for (int i = 0; i < mmow.npatterns && !match; i++)
        match = stringmatchlen(mmow.patterns[i], (int)sdslen(mmow.patterns[i]), k, (int)sdslen(k), 0);
    decrRefCount(d);
    return match;
}

int mmOwnerActive(void) {
    return server.active_replica && server.multi_master && mmow.npatterns > 0;
}

/* The owner of the keys of a write command, from the view of this node. */
int mmOwnerClassify(struct serverCommand *cmd, robj **argv, int argc) {
    if (!mmOwnerActive() || cmd == NULL || !(cmd->flags & CMD_WRITE)) return MM_OWNER_NONE;
    getKeysResult result;
    initGetKeysResult(&result);
    int n = getKeysFromCommand(cmd, argv, argc, &result);
    int owned = 0, other = 0;
    for (int i = 0; i < n; i++) {
        int pos = result.keys[i].pos;
        if (pos <= 0 || pos >= argc) continue;
        if (mmowKeyMatches(argv[pos]))
            owned++;
        else
            other++;
    }
    getKeysFreeResult(&result);
    if (!owned) return MM_OWNER_NONE;
    if (mmow.self) return MM_OWNER_SELF;
    if (mmow.host == NULL) return MM_OWNER_UNKNOWN;
    return other ? MM_OWNER_MIXED : MM_OWNER_REMOTE;
}

/* The error for a write of owned keys that this node cannot forward, or NULL if the write can run or go to the owner.
 * nested: the write is a part of a transaction, a script or a module call. */
const char *mmOwnerRejectReason(client *c, int class, int nested) {
    if (class == MM_OWNER_MIXED) return "-MMOWNER the keys of the command have more than one owner";
    if (class == MM_OWNER_UNKNOWN) return "-MMOWNER multi-master-key-owner is not set";
    if (class != MM_OWNER_REMOTE) return NULL;
    if (c->flag.mm_owner_proxy) return "-MMOWNER the owner configuration is not the same on all nodes";
    if (nested || c->flag.multi) return "-MMOWNER this node is not the owner of the key";
    return NULL;
}

static sds mmowAppendCommand(sds buf, int argc, robj **argv) {
    buf = sdscatfmt(buf, "*%i\r\n", argc);
    for (int i = 0; i < argc; i++) {
        robj *d = getDecodedObject(argv[i]);
        sds a = objectGetVal(d);
        buf = sdscatfmt(buf, "$%U\r\n", (unsigned long long)sdslen(a));
        buf = sdscatlen(buf, a, sdslen(a));
        buf = sdscatlen(buf, "\r\n", 2);
        decrRefCount(d);
    }
    return buf;
}

static sds mmowAppendStrings(sds buf, int argc, const char **argv) {
    buf = sdscatfmt(buf, "*%i\r\n", argc);
    for (int i = 0; i < argc; i++) buf = sdscatfmt(buf, "$%U\r\n%s\r\n", (unsigned long long)strlen(argv[i]), argv[i]);
    return buf;
}

static mmOwnerReq *mmowPush(mmOwnerLink *l, uint64_t client_id, mmOwnerReqKind kind) {
    mmOwnerReq *r = zcalloc(sizeof(*r));
    r->id = ++mmow.next_req_id;
    r->client_id = client_id;
    r->kind = kind;
    r->link = l;
    listAddNodeTail(l->pending, r);
    if (kind == MMOW_REQ_CLIENT) mmow.waiting++;
    return r;
}

/* The length of the first complete RESP reply in buf: 0 if it is not complete, -1 if it is not valid RESP. */
static long long mmowReplyLen(const char *buf, size_t len, int depth) {
    if (len == 0) return 0;
    if (depth > MMOW_MAX_REPLY_DEPTH) return -1;
    const char *nl = memchr(buf, '\n', len);
    if (nl == NULL) return 0;
    size_t hdr = (size_t)(nl - buf) + 1;
    if (hdr < 3 || buf[hdr - 2] != '\r') return -1;
    long long n = 0;
    char t = buf[0];
    switch (t) {
    case '+':
    case '-':
    case ':':
    case '_':
    case ',':
    case '#':
    case '(': return (long long)hdr;
    case '$':
    case '!':
    case '=':
        if (!string2ll(buf + 1, hdr - 3, &n)) return -1;
        if (n < 0) return (long long)hdr;
        if (len < hdr + (size_t)n + 2) return 0;
        return (long long)hdr + n + 2;
    case '*':
    case '~':
    case '>':
    case '%':
    case '|': {
        if (!string2ll(buf + 1, hdr - 3, &n)) return -1;
        if (n < 0) return (long long)hdr;
        if (t == '%' || t == '|') n *= 2;
        if (t == '|') n++;
        size_t pos = hdr;
        for (long long i = 0; i < n; i++) {
            long long l = mmowReplyLen(buf + pos, len - pos, depth + 1);
            if (l <= 0) return l;
            pos += (size_t)l;
        }
        return (long long)pos;
    }
    default: return -1;
    }
}

/* The client that waits for the reply of the request req_id: NULL if it was freed or unblocked. */
static client *mmowWaitingClient(uint64_t client_id, uint64_t req_id) {
    client *c = lookupClientByID(client_id);
    if (c == NULL || !c->flag.blocked || c->bstate == NULL || c->bstate->btype != BLOCKED_MMOWNER) return NULL;
    mmOwnerReq *r = c->bstate->mm_owner_req;
    return r && r->id == req_id ? c : NULL;
}

static void mmowSetDeadline(client *c, mstime_t deadline) {
    removeClientFromTimeoutTable(c);
    c->bstate->timeout = deadline;
    addClientToTimeoutTable(c);
}

static void mmowUnblock(client *c, int failed) {
    updateStatsOnUnblock(c, 0, 0, failed ? ERROR_COMMAND_FAILED : 0);
    c->flag.pending_command = 0;
    unblockClient(c, 1);
}

/* End the wait of a client for CLIENT UNBLOCK without an answer of the owner. Its blocking link closes, so the owner
 * drops the command. */
static void mmowEndUnblock(client *c, char unblock) {
    if (unblock == 'e')
        addReplyError(c, "-UNBLOCKED client unblocked via CLIENT UNBLOCK");
    else
        addReplyNullArray(c);
    mmowUnblock(c, unblock == 'e');
}

static mmOwnerLink *mmowLinkGet(const char *host, int port, int resp);

static void mmowLinkRelease(mmOwnerLink *l) {
    listRelease(l->pending);
    sdsfree(l->obuf);
    sdsfree(l->rbuf);
    sdsfree(l->host);
    sdsfree(l->name);
    zfree(l);
}

/* Close the link and fail its waiting commands (not the command of client skip_id). A link that did not connect is not
 * tried again for MMOW_RETRY_MS; a link that was connected is tried again with the next command.
 * A blocking link is freed: the caller must not use it again. why NULL: a normal close, without a log line. */
static void mmowLinkFail(mmOwnerLink *l, const char *why, uint64_t skip_id) {
    int idle = l->idle_since != 0;
    sds reason = why ? sdsnew(why) : NULL;
    if (l->conn) {
        connClose(l->conn);
        l->conn = NULL;
        if (reason) serverLog(idle ? LL_VERBOSE : LL_WARNING, "MM owner link to %s:%d: %s.", l->host, l->port, reason);
    }
    l->fail_time = l->connected ? 0 : mstime();
    if (l->blocking && l->fail_time && reason) mmowLinkGet(l->host, l->port, l->resp)->fail_time = l->fail_time;
    l->connected = 0;
    l->db = -1;
    sdsclear(l->obuf);
    sdsclear(l->rbuf);
    listNode *ln;
    while ((ln = listFirst(l->pending)) != NULL) {
        mmOwnerReq *r = listNodeValue(ln);
        listDelNode(l->pending, ln);
        if (r->kind == MMOW_REQ_CLIENT) {
            mmow.waiting--;
            client *c = r->client_id == skip_id ? NULL : mmowWaitingClient(r->client_id, r->id);
            if (c) {
                c->bstate->mm_owner_req = NULL;
                addReplyErrorFormat(c, "-MMOWNERDOWN the link to the owner %s:%d closed: %s", l->host, l->port, reason ? reason : "not used");
                mmow.errors++;
                mmowUnblock(c, 1);
            }
        } else if (r->kind == MMOW_REQ_UNBLOCK) {
            client *c = mmowWaitingClient(r->client_id, r->target);
            if (c) mmowEndUnblock(c, r->unblock);
        }
        zfree(r);
    }
    sdsfree(reason);
    if (l->blocking) {
        listDelNode(idle ? mmow.idle : mmow.busy, l->node);
        mmowLinkRelease(l);
    }
}

static void mmowWriteHandler(connection *conn);

static void mmowFlush(mmOwnerLink *l) {
    if (l->conn == NULL || !l->connected || sdslen(l->obuf) == 0) return;
    ssize_t n = connWrite(l->conn, l->obuf, sdslen(l->obuf));
    if (n < 0) {
        if (connGetState(l->conn) != CONN_STATE_CONNECTED)
            mmowLinkFail(l, "write error", 0);
        else
            connSetWriteHandler(l->conn, mmowWriteHandler);
        return;
    }
    sdsrange(l->obuf, n, -1);
    if (sdslen(l->obuf) > 0)
        connSetWriteHandler(l->conn, mmowWriteHandler);
    else
        connSetWriteHandler(l->conn, NULL);
}

static void mmowWriteHandler(connection *conn) {
    mmOwnerLink *l = connGetPrivateData(conn);
    mmowFlush(l);
}

static int mmowLinkConnect(mmOwnerLink *l);

/* Send CLIENT UNBLOCK for the blocking command of c to the owner, on the shared link. The client gets the reply that the
 * owner then gives to the command: an element that the owner removed before the unblock is not lost. */
static void mmowSendUnblock(client *c, mmOwnerReq *r) {
    mmOwnerLink *l = r->link;
    mmOwnerLink *s = mmowLinkGet(l->host, l->port, l->resp);
    if (l->owner_client_id == 0 || (s->conn == NULL && mmowLinkConnect(s) != C_OK)) {
        mmowEndUnblock(c, r->unblock);
        return;
    }
    char id[32];
    ll2string(id, sizeof(id), l->owner_client_id);
    const char *unblock[] = {"CLIENT", "UNBLOCK", id, r->unblock == 'e' ? "ERROR" : "TIMEOUT"};
    s->obuf = mmowAppendStrings(s->obuf, 4, unblock);
    mmOwnerReq *u = mmowPush(s, c->id, MMOW_REQ_UNBLOCK);
    u->target = r->id;
    u->unblock = r->unblock;
    mmowSetDeadline(c, mstime() + (server.mm_owner_timeout ? server.mm_owner_timeout : MMOW_UNBLOCK_MS));
    mmowFlush(s);
}

/* The owner answered all commands before the blocking command of the link, so it is reachable and the block starts. The
 * limit is now the block time and then multi-master-owner-timeout for the reply. C_ERR: the link was freed. */
static int mmowBlockStarts(mmOwnerLink *l) {
    listNode *ln = listFirst(l->pending);
    mmOwnerReq *r = ln ? listNodeValue(ln) : NULL;
    if (r == NULL || r->kind != MMOW_REQ_CLIENT) return C_OK;
    client *c = mmowWaitingClient(r->client_id, r->id);
    if (c == NULL) return C_OK;
    r->started = 1;
    if (r->unblock) {
        mmowSendUnblock(c, r);
        return c->flag.blocked ? C_OK : C_ERR;
    }
    mstime_t limit = mstime() + server.mm_owner_timeout;
    int forever = !server.mm_owner_timeout || !r->block_ms || r->block_ms > LLONG_MAX - limit;
    mmowSetDeadline(c, forever ? 0 : limit + r->block_ms);
    return C_OK;
}

/* A reply of the owner: the reply of an internal command (AUTH, HELLO, REPLCONF, SELECT) must not be an error. The reply of
 * a client command goes to the client as it is. A user without CLIENT ID and CLIENT UNBLOCK on the owner is allowed: then
 * an unblock closes the blocking link. C_ERR: the link closed. */
static int mmowDeliver(mmOwnerLink *l, const char *buf, size_t len) {
    listNode *ln = listFirst(l->pending);
    if (ln == NULL) {
        mmowLinkFail(l, "a reply without a request", 0);
        return C_ERR;
    }
    mmOwnerReq *r = listNodeValue(ln);
    listDelNode(l->pending, ln);
    if (r->kind == MMOW_REQ_UNBLOCK) {
        client *c = buf[0] == '-' ? mmowWaitingClient(r->client_id, r->target) : NULL;
        if (c) mmowEndUnblock(c, r->unblock);
        zfree(r);
        return C_OK;
    }
    if (r->kind == MMOW_REQ_LINK_ID) {
        zfree(r);
        if (buf[0] != ':' || !string2ll(buf + 1, len - 3, &l->owner_client_id)) l->owner_client_id = 0;
        return C_OK;
    }
    if (r->kind == MMOW_REQ_INTERNAL) {
        zfree(r);
        if (buf[0] == '-') {
            sds why = sdscatlen(sdsnew("the owner refused the handshake: "), buf + 1, len > 3 ? len - 3 : 0);
            mmowLinkFail(l, why, 0);
            sdsfree(why);
            return C_ERR;
        }
        return l->blocking ? mmowBlockStarts(l) : C_OK;
    }
    mmow.waiting--;
    client *c = mmowWaitingClient(r->client_id, r->id);
    int unblocked = r->unblock != 0;
    zfree(r);
    if (c) {
        c->bstate->mm_owner_req = NULL;
        addReplyProto(c, buf, len);
        if (buf[0] == '-') mmow.errors++;
        mmowUnblock(c, buf[0] == '-');
    }
    if (!l->blocking) return C_OK;
    listUnlinkNode(mmow.busy, l->node);
    listLinkNodeHead(mmow.idle, l->node);
    l->idle_since = mstime();
    if (unblocked || listLength(mmow.idle) > MMOW_IDLE_MAX) {
        mmowLinkFail(l, NULL, 0);
        return C_ERR;
    }
    return C_OK;
}

static void mmowReadHandler(connection *conn) {
    mmOwnerLink *l = connGetPrivateData(conn);
    char buf[PROTO_IOBUF_LEN];
    ssize_t n = connRead(conn, buf, sizeof(buf));
    if (n <= 0) {
        if (n == 0 || connGetState(conn) != CONN_STATE_CONNECTED) mmowLinkFail(l, n == 0 ? "the owner closed the connection" : connGetLastError(conn), 0);
        return;
    }
    l->rbuf = sdscatlen(l->rbuf, buf, (size_t)n);
    size_t pos = 0;
    while (pos < sdslen(l->rbuf)) {
        long long len = mmowReplyLen(l->rbuf + pos, sdslen(l->rbuf) - pos, 0);
        if (len == 0) break;
        if (len < 0) {
            mmowLinkFail(l, "a reply that is not valid", 0);
            return;
        }
        if (mmowDeliver(l, l->rbuf + pos, (size_t)len) != C_OK) return;
        pos += (size_t)len;
    }
    sdsrange(l->rbuf, (ssize_t)pos, -1);
}

static void mmowConnected(connection *conn) {
    mmOwnerLink *l = connGetPrivateData(conn);
    if (connGetState(conn) != CONN_STATE_CONNECTED) {
        mmowLinkFail(l, connGetLastError(conn), 0);
        return;
    }
    l->connected = 1;
    if (l->blocking && server.tcpkeepalive) connKeepAlive(conn, server.tcpkeepalive);
    connSetReadHandler(conn, mmowReadHandler);
    mmowFlush(l);
}

/* Connect to the owner. The handshake goes first in the pipeline: AUTH (as the peer links), HELLO 3 for a RESP3 link,
 * REPLCONF mm-owner-proxy, and CLIENT ID for a blocking link (for CLIENT UNBLOCK). */
static int mmowLinkConnect(mmOwnerLink *l) {
    l->conn = connCreate(connTypeOfReplication());
    if (l->conn == NULL) {
        mmowLinkFail(l, "no connection type", 0);
        return C_ERR;
    }
    connSetPrivateData(l->conn, l);
    if (connConnect(l->conn, l->host, l->port, server.bind_source_addr, server.repl_mptcp, mmowConnected) == C_ERR) {
        mmowLinkFail(l, connGetLastError(l->conn), 0);
        return C_ERR;
    }
    l->db = -1;
    if (server.primary_auth) {
        const char *auth[] = {"AUTH", server.primary_user ? server.primary_user : server.primary_auth, server.primary_auth};
        l->obuf = mmowAppendStrings(l->obuf, server.primary_user ? 3 : 2, auth);
        mmowPush(l, 0, MMOW_REQ_INTERNAL);
    }
    if (l->resp == 3) {
        const char *hello[] = {"HELLO", "3"};
        l->obuf = mmowAppendStrings(l->obuf, 2, hello);
        mmowPush(l, 0, MMOW_REQ_INTERNAL);
    }
    const char *replconf[] = {"REPLCONF", "mm-owner-proxy", server.mm_origin_id};
    l->obuf = mmowAppendStrings(l->obuf, 3, replconf);
    mmowPush(l, 0, MMOW_REQ_INTERNAL);
    if (l->blocking) {
        const char *client_id[] = {"CLIENT", "ID"};
        l->obuf = mmowAppendStrings(l->obuf, 2, client_id);
        mmowPush(l, 0, MMOW_REQ_LINK_ID);
    }
    return C_OK;
}

static mmOwnerLink *mmowLinkCreate(sds name, const char *host, int port, int resp) {
    mmOwnerLink *l = zcalloc(sizeof(*l));
    l->name = name;
    l->host = sdsnew(host);
    l->port = port;
    l->resp = resp;
    l->obuf = sdsempty();
    l->rbuf = sdsempty();
    l->pending = listCreate();
    l->db = -1;
    return l;
}

static mmOwnerLink *mmowLinkGet(const char *host, int port, int resp) {
    if (mmow.links == NULL) mmow.links = dictCreate(&stringSetDictType);
    sds name = sdscatfmt(sdsempty(), "%s:%i/%i", host, port, resp);
    dictEntry *de = dictFind(mmow.links, name);
    if (de) {
        sdsfree(name);
        return dictGetVal(de);
    }
    mmOwnerLink *l = mmowLinkCreate(name, host, port, resp);
    dictAdd(mmow.links, sdsdup(name), l);
    return l;
}

/* The open links for blocking commands. They use file descriptors of maxclients. */
unsigned long mmOwnerBlockingLinks(void) {
    return mmow.busy ? listLength(mmow.busy) + listLength(mmow.idle) : 0;
}

/* A link for one blocking command: an idle one, or a new one. NULL: the limit is reached. */
static mmOwnerLink *mmowBlockingLinkTake(const char *host, int port, int resp) {
    if (mmow.busy == NULL) {
        mmow.busy = listCreate();
        mmow.idle = listCreate();
    }
    if (listLength(mmow.busy) >= (unsigned long)server.mm_owner_max_blocked) return NULL;
    listIter li;
    listNode *ln;
    listRewind(mmow.idle, &li);
    while ((ln = listNext(&li)) != NULL) {
        mmOwnerLink *l = listNodeValue(ln);
        if (l->port != port || l->resp != resp || strcmp(l->host, host)) continue;
        listUnlinkNode(mmow.idle, ln);
        listLinkNodeTail(mmow.busy, ln);
        l->idle_since = 0;
        return l;
    }
    while (listLength(mmow.idle) && mmOwnerBlockingLinks() >= (unsigned long)server.mm_owner_max_blocked)
        mmowLinkFail(listNodeValue(listLast(mmow.idle)), NULL, 0);
    if (listLength(server.clients) + getClusterConnectionsCount() + mmOwnerBlockingLinks() >= server.maxclients) return NULL;
    mmOwnerLink *l = mmowLinkCreate(sdsempty(), host, port, resp);
    l->blocking = 1;
    listAddNodeTail(mmow.busy, l);
    l->node = listLast(mmow.busy);
    return l;
}

/* Close the blocking links that no command used for MMOW_IDLE_MS. */
void mmOwnerCron(void) {
    while (mmow.idle && listLength(mmow.idle)) {
        mmOwnerLink *l = listNodeValue(listLast(mmow.idle));
        if (mstime() - l->idle_since < MMOW_IDLE_MS) return;
        mmowLinkFail(l, NULL, 0);
    }
}

/* 1 if the command can block on the owner, with the block time in ms (0: no limit, or not known for a module command).
 * XREADGROUP without BLOCK cannot block. A block time that is not valid gives an error at once, so it cannot block. */
static int mmowBlockTime(client *c, long long *ms) {
    *ms = 0;
    if (!(c->cmd->flags & CMD_BLOCKING)) return 0;
    if (c->cmd->flags & CMD_MODULE) return 1;
    if (c->cmd->proc == xreadCommand) {
        for (int i = 1; i + 1 < c->argc; i++) {
            char *arg = objectGetVal(c->argv[i]);
            if (!strcasecmp(arg, "streams")) return 0;
            if (!strcasecmp(arg, "block")) return getLongLongFromObject(c->argv[i + 1], ms) == C_OK && *ms >= 0;
            if (!strcasecmp(arg, "group"))
                i += 2;
            else if (!strcasecmp(arg, "count"))
                i++;
        }
        return 0;
    }
    long double sec;
    int pos = c->cmd->proc == blmpopCommand || c->cmd->proc == bzmpopCommand ? 1 : c->argc - 1;
    if (getLongDoubleFromObject(c->argv[pos], &sec) != C_OK || sec < 0 || sec * 1000 > (long double)LLONG_MAX) return 0;
    *ms = (long long)ceill(sec * 1000);
    return 1;
}

static void mmowLinkFree(mmOwnerLink *l) {
    int blocking = l->blocking;
    mmowLinkFail(l, "the owner configuration changed", 0);
    if (!blocking) mmowLinkRelease(l);
}

/* The address of the owner of the keys of c: the configured node, or in cluster mode the primary of the slot in the
 * configured peer cluster. */
static int mmowResolve(client *c, const char **host, int *port) {
    if (!server.cluster_enabled) {
        *host = mmow.host;
        *port = mmow.port;
        return C_OK;
    }
    return replicationMMPeerClusterSlotNode(mmow.host, mmow.port, c->slot, host, port);
}

/* Send the command of c to the owner and block c until the reply comes.
 * A command that can block goes on a link of its own, so it does not hold the commands of the other clients. It goes after
 * a SELECT: the reply to the SELECT shows that the owner is reachable (mmowBlockStarts()). */
void mmOwnerForward(client *c) {
    const char *host;
    int port;
    if (mmowResolve(c, &host, &port) != C_OK) {
        mmow.errors++;
        rejectCommandFormat(c, 0, "-MMOWNERDOWN the owner of the slot in %s:%d is not known", mmow.host, mmow.port);
        return;
    }
    int resp = c->resp >= 3 ? 3 : 2;
    long long block_ms;
    int blocking = mmowBlockTime(c, &block_ms);
    mmOwnerLink *l = mmowLinkGet(host, port, resp);
    int down = l->conn == NULL && l->fail_time && mstime() - l->fail_time < MMOW_RETRY_MS;
    if (blocking && !down && (l = mmowBlockingLinkTake(host, port, resp)) == NULL) {
        mmow.errors++;
        rejectCommandFormat(c, 0, "-MMOWNER too many blocking commands wait for the owner (multi-master-owner-max-blocked, maxclients)");
        return;
    }
    if (down || (l->conn == NULL && mmowLinkConnect(l) != C_OK)) {
        mmow.errors++;
        rejectCommandFormat(c, 0, "-MMOWNERDOWN the owner %s:%d is not reachable", host, port);
        return;
    }
    if (blocking || l->db != c->db->id) {
        char db[32];
        ll2string(db, sizeof(db), c->db->id);
        const char *select[] = {"SELECT", db};
        l->obuf = mmowAppendStrings(l->obuf, 2, select);
        mmowPush(l, 0, MMOW_REQ_INTERNAL);
        l->db = c->db->id;
    }
    l->obuf = mmowAppendCommand(l->obuf, c->argc, c->argv);
    mmOwnerReq *r = mmowPush(l, c->id, MMOW_REQ_CLIENT);
    r->block_ms = block_ms;
    mmow.forwarded++;
    initClientBlockingState(c);
    c->bstate->timeout = server.mm_owner_timeout ? mstime() + server.mm_owner_timeout : 0;
    c->bstate->mm_owner_req = r;
    blockClient(c, BLOCKED_MMOWNER);
    mmowFlush(l);
}

/* No reply from the owner in multi-master-owner-timeout: the link is closed, because the replies after it cannot be
 * matched any more. */
void mmOwnerTimedOut(client *c) {
    mmOwnerReq *r = c->bstate->mm_owner_req;
    mmOwnerLink *l = r ? r->link : NULL;
    c->bstate->mm_owner_req = NULL;
    addReplyErrorFormat(c, "-MMOWNERTIMEOUT no reply from the owner %s:%d", l ? l->host : "?", l ? l->port : 0);
    mmow.errors++;
    updateStatsOnUnblock(c, 0, 0, ERROR_COMMAND_FAILED);
    if (l) mmowLinkFail(l, "no reply in multi-master-owner-timeout", c->id);
}

/* CLIENT UNBLOCK of a client that waits for the owner. 0: the client stays blocked.
 * - A command that does not block has no block time that can end, so TIMEOUT does nothing, as upstream for such a command.
 *   ERROR ends its wait. Its reply is dropped when it comes, and the link stays for the other clients.
 * - A blocking command gets the answer of the owner (mmowSendUnblock()). */
int mmOwnerClientUnblock(client *c, int error) {
    mmOwnerReq *r = c->bstate->mm_owner_req;
    if (r == NULL || (!r->link->blocking && !error)) return 0;
    if (!r->link->blocking) {
        mmowEndUnblock(c, 'e');
        return 1;
    }
    if (r->unblock) return 1;
    r->unblock = error ? 'e' : 't';
    if (r->started) mmowSendUnblock(c, r);
    return 1;
}

/* The client does not wait any more (it disconnected, or the node unblocked it). Its blocking link closes, and the owner
 * drops the command as for a client that disconnects. */
void mmOwnerUnblocked(client *c) {
    mmOwnerReq *r = c->bstate->mm_owner_req;
    c->bstate->mm_owner_req = NULL;
    if (r && r->link->blocking) mmowLinkFail(r->link, NULL, c->id);
}

/* A frame of a peer wrote owned keys on the owner: two nodes write them. */
void mmOwnerNotePeerWrite(struct serverCommand *cmd, robj **argv, int argc) {
    if (!mmow.self || cmd == NULL || cmd->proc == delCommand || cmd->proc == unlinkCommand) return;
    if (mmOwnerClassify(cmd, argv, argc) != MM_OWNER_SELF) return;
    mmow.conflicts++;
    if (server.unixtime - mmow.conflict_log >= 60) {
        mmow.conflict_log = server.unixtime;
        serverLog(LL_WARNING, "MM owner: a peer wrote an owned key (%s). Another node writes owned keys: check multi-master-key-owner on all nodes.", cmd->fullname);
    }
}

/* Parse multi-master-owned-keys and multi-master-key-owner. The links to an old owner close. */
void mmOwnerConfigChanged(void) {
    if (mmow.patterns) sdsfreesplitres(mmow.patterns, mmow.npatterns);
    mmow.patterns = NULL;
    mmow.npatterns = 0;
    if (server.mm_owned_keys && server.mm_owned_keys[0]) mmow.patterns = sdssplitargs(server.mm_owned_keys, &mmow.npatterns);
    if (mmow.patterns == NULL) mmow.npatterns = 0;
    sdsfree(mmow.host);
    mmow.host = NULL;
    mmow.port = 0;
    mmow.self = 0;
    if (server.mm_key_owner && !strcasecmp(server.mm_key_owner, "self")) {
        mmow.self = 1;
    } else if (server.mm_key_owner && server.mm_key_owner[0]) {
        char *colon = strrchr(server.mm_key_owner, ':');
        mmow.host = sdsnewlen(server.mm_key_owner, (size_t)(colon - server.mm_key_owner));
        if (mmow.host[0] == '[' && sdslen(mmow.host) > 2 && mmow.host[sdslen(mmow.host) - 1] == ']') sdsrange(mmow.host, 1, -2);
        mmow.port = atoi(colon + 1);
    }
    while (mmow.busy && listLength(mmow.busy)) mmowLinkFree(listNodeValue(listFirst(mmow.busy)));
    while (mmow.idle && listLength(mmow.idle)) mmowLinkFree(listNodeValue(listFirst(mmow.idle)));
    if (mmow.links) {
        dictIterator *di = dictGetSafeIterator(mmow.links);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) mmowLinkFree(dictGetVal(de));
        dictReleaseIterator(di);
        dictEmpty(mmow.links, NULL);
    }
}

sds mmOwnerInfo(sds info) {
    const char *role = !mmOwnerActive() ? "none" : mmow.self ? "owner"
                                                             : "forward";
    return sdscatprintf(info,
                        "mm_owner_role:%s\r\n"
                        "mm_owner_forwarded:%llu\r\n"
                        "mm_owner_errors:%llu\r\n"
                        "mm_owner_pending:%llu\r\n"
                        "mm_owner_links:%lu\r\n"
                        "mm_owner_blocked:%lu\r\n"
                        "mm_owner_blocking_links:%lu\r\n"
                        "mm_owner_conflicts:%llu\r\n",
                        role, mmow.forwarded, mmow.errors, mmow.waiting, mmow.links ? dictSize(mmow.links) : 0UL,
                        mmow.busy ? listLength(mmow.busy) : 0UL, mmOwnerBlockingLinks(),
                        mmow.conflicts);
}
