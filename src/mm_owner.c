/* Owned keys of a multi-master mesh: the writes of keys that match multi-master-owned-keys go to one owner node, so
 * commands such as INCR give the replies of one node. See val-specs spec 018. */

#include "server.h"
#include "connection.h"

typedef struct mmOwnerLink mmOwnerLink;

typedef struct mmOwnerReq {
    uint64_t client_id;
    int internal;
    mmOwnerLink *link;
} mmOwnerReq;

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
};

static struct {
    sds *patterns;
    int npatterns;
    int self;
    sds host;
    int port;
    dict *links;
    unsigned long long forwarded;
    unsigned long long errors;
    unsigned long long conflicts;
    unsigned long long waiting;
    time_t conflict_log;
} mmow;

#define MMOW_MAX_REPLY_DEPTH 64
#define MMOW_RETRY_MS 1000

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

static mmOwnerReq *mmowPush(mmOwnerLink *l, uint64_t client_id, int internal) {
    mmOwnerReq *r = zmalloc(sizeof(*r));
    r->client_id = client_id;
    r->internal = internal;
    r->link = l;
    listAddNodeTail(l->pending, r);
    if (!internal) mmow.waiting++;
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

/* The client that waits for the reply of r: NULL if it was freed or unblocked. */
static client *mmowWaitingClient(mmOwnerReq *r) {
    client *c = lookupClientByID(r->client_id);
    if (c == NULL || !c->flag.blocked || c->bstate == NULL || c->bstate->btype != BLOCKED_MMOWNER ||
        c->bstate->mm_owner_req != r)
        return NULL;
    return c;
}

static void mmowUnblock(client *c, int failed) {
    updateStatsOnUnblock(c, 0, 0, failed ? ERROR_COMMAND_FAILED : 0);
    c->flag.pending_command = 0;
    unblockClient(c, 1);
}

/* Close the link and fail its waiting commands (not the command of client skip_id). A link that did not connect is not
 * tried again for MMOW_RETRY_MS; a link that was connected is tried again with the next command. */
static void mmowLinkFail(mmOwnerLink *l, const char *why, uint64_t skip_id) {
    if (l->conn) {
        connClose(l->conn);
        l->conn = NULL;
        serverLog(LL_WARNING, "MM owner link to %s:%d: %s.", l->host, l->port, why);
    }
    l->fail_time = l->connected ? 0 : mstime();
    l->connected = 0;
    l->db = -1;
    sdsclear(l->obuf);
    sdsclear(l->rbuf);
    listNode *ln;
    while ((ln = listFirst(l->pending)) != NULL) {
        mmOwnerReq *r = listNodeValue(ln);
        listDelNode(l->pending, ln);
        if (!r->internal) {
            mmow.waiting--;
            client *c = r->client_id == skip_id ? NULL : mmowWaitingClient(r);
            if (c) {
                addReplyErrorFormat(c, "-MMOWNERDOWN the link to the owner %s:%d closed", l->host, l->port);
                mmow.errors++;
                mmowUnblock(c, 1);
            }
        }
        zfree(r);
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

/* A reply of the owner: the reply of an internal command (AUTH, HELLO, REPLCONF, SELECT) must not be an error. The reply of
 * a client command goes to the client as it is. */
static int mmowDeliver(mmOwnerLink *l, const char *buf, size_t len) {
    listNode *ln = listFirst(l->pending);
    if (ln == NULL) {
        mmowLinkFail(l, "a reply without a request", 0);
        return C_ERR;
    }
    mmOwnerReq *r = listNodeValue(ln);
    listDelNode(l->pending, ln);
    if (r->internal) {
        zfree(r);
        if (buf[0] == '-') {
            sds why = sdscatlen(sdsnew("the owner refused the handshake: "), buf + 1, len > 3 ? len - 3 : 0);
            mmowLinkFail(l, why, 0);
            sdsfree(why);
            return C_ERR;
        }
        return C_OK;
    }
    mmow.waiting--;
    client *c = mmowWaitingClient(r);
    zfree(r);
    if (c) {
        addReplyProto(c, buf, len);
        if (buf[0] == '-') mmow.errors++;
        mmowUnblock(c, buf[0] == '-');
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
    connSetReadHandler(conn, mmowReadHandler);
    mmowFlush(l);
}

/* Connect to the owner. The handshake goes first in the pipeline: AUTH (as the peer links), HELLO 3 for a RESP3 link,
 * REPLCONF mm-owner-proxy. */
static int mmowLinkConnect(mmOwnerLink *l) {
    l->conn = connCreate(connTypeOfReplication());
    if (l->conn == NULL) return C_ERR;
    connSetPrivateData(l->conn, l);
    if (connConnect(l->conn, l->host, l->port, server.bind_source_addr, server.repl_mptcp, mmowConnected) == C_ERR) {
        mmowLinkFail(l, connGetLastError(l->conn), 0);
        return C_ERR;
    }
    l->db = -1;
    if (server.primary_auth) {
        const char *auth[] = {"AUTH", server.primary_user ? server.primary_user : server.primary_auth, server.primary_auth};
        l->obuf = mmowAppendStrings(l->obuf, server.primary_user ? 3 : 2, auth);
        mmowPush(l, 0, 1);
    }
    if (l->resp == 3) {
        const char *hello[] = {"HELLO", "3"};
        l->obuf = mmowAppendStrings(l->obuf, 2, hello);
        mmowPush(l, 0, 1);
    }
    const char *replconf[] = {"REPLCONF", "mm-owner-proxy", server.mm_origin_id};
    l->obuf = mmowAppendStrings(l->obuf, 3, replconf);
    mmowPush(l, 0, 1);
    return C_OK;
}

static mmOwnerLink *mmowLinkGet(const char *host, int port, int resp) {
    if (mmow.links == NULL) mmow.links = dictCreate(&stringSetDictType);
    sds name = sdscatfmt(sdsempty(), "%s:%i/%i", host, port, resp);
    dictEntry *de = dictFind(mmow.links, name);
    if (de) {
        sdsfree(name);
        return dictGetVal(de);
    }
    mmOwnerLink *l = zcalloc(sizeof(*l));
    l->name = name;
    l->host = sdsnew(host);
    l->port = port;
    l->resp = resp;
    l->obuf = sdsempty();
    l->rbuf = sdsempty();
    l->pending = listCreate();
    l->db = -1;
    dictAdd(mmow.links, sdsdup(name), l);
    return l;
}

static void mmowLinkFree(mmOwnerLink *l) {
    mmowLinkFail(l, "the owner configuration changed", 0);
    listRelease(l->pending);
    sdsfree(l->obuf);
    sdsfree(l->rbuf);
    sdsfree(l->host);
    sdsfree(l->name);
    zfree(l);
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

/* Send the command of c to the owner and block c until the reply comes. */
void mmOwnerForward(client *c) {
    const char *host;
    int port;
    if (mmowResolve(c, &host, &port) != C_OK) {
        mmow.errors++;
        rejectCommandFormat(c, 0, "-MMOWNERDOWN the owner of the slot in %s:%d is not known", mmow.host, mmow.port);
        return;
    }
    mmOwnerLink *l = mmowLinkGet(host, port, c->resp >= 3 ? 3 : 2);
    if (l->conn == NULL) {
        if ((l->fail_time && mstime() - l->fail_time < MMOW_RETRY_MS) || mmowLinkConnect(l) != C_OK) {
            mmow.errors++;
            rejectCommandFormat(c, 0, "-MMOWNERDOWN the owner %s:%d is not reachable", l->host, l->port);
            return;
        }
    }
    if (l->db != c->db->id) {
        char db[32];
        ll2string(db, sizeof(db), c->db->id);
        const char *select[] = {"SELECT", db};
        l->obuf = mmowAppendStrings(l->obuf, 2, select);
        mmowPush(l, 0, 1);
        l->db = c->db->id;
    }
    l->obuf = mmowAppendCommand(l->obuf, c->argc, c->argv);
    mmOwnerReq *r = mmowPush(l, c->id, 0);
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
    addReplyErrorFormat(c, "-MMOWNERTIMEOUT no reply from the owner %s:%d", l ? l->host : "?", l ? l->port : 0);
    mmow.errors++;
    updateStatsOnUnblock(c, 0, 0, ERROR_COMMAND_FAILED);
    if (l) mmowLinkFail(l, "no reply in multi-master-owner-timeout", c->id);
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
                        "mm_owner_conflicts:%llu\r\n",
                        role, mmow.forwarded, mmow.errors, mmow.waiting, mmow.links ? dictSize(mmow.links) : 0UL,
                        mmow.conflicts);
}
