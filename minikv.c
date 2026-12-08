/*
 * minikv - a small Redis-compatible in-memory key-value server.
 *
 * Design:
 *   - single-threaded event loop: epoll on Linux, WSAPoll on Windows (non-blocking sockets)
 *   - RESP protocol parser (arrays of bulk strings, plus inline commands)
 *   - custom open-addressing hash table (linear probing, tombstones, FNV-1a)
 *   - key expiry: lazy on access + incremental active sweep
 *   - append-only file (AOF) persistence, replayed on startup
 *
 * Commands: PING ECHO SET(EX/PX/PXAT) GET DEL EXISTS INCR DECR EXPIRE
 *           PEXPIREAT TTL DBSIZE FLUSHALL FLUSHDB SELECT QUIT
 *           (COMMAND and CONFIG return empty arrays for client compatibility)
 *
 * Usage: ./minikv [port] [aof_path|none]      (defaults: 6379, appendonly.aof)
 * Builds on Linux (epoll) and Windows (Winsock + WSAPoll). Listens on 127.0.0.1 only.
 */
#ifdef _WIN32
#define __USE_MINGW_ANSI_STDIO 1
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0601 /* WSAPoll needs Vista or newer */
#endif
#define WIN32_LEAN_AND_MEAN
#include <winsock2.h>
#include <ws2tcpip.h>
#include <io.h>
#include <fcntl.h>
#else
#define _GNU_SOURCE
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#endif
#if defined(_WIN32) || defined(MINIKV_POLL)
#define USE_POLL 1 /* poll()-style event loop (Windows always; Linux with -DMINIKV_POLL for testing) */
#endif
#if defined(MINIKV_POLL) && !defined(_WIN32)
#include <poll.h>
#define WSAPoll(f, n, t) poll((f), (nfds_t)(n), (t))
typedef short SHORT;
typedef unsigned long ULONG;
#endif
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* ---- platform shims (Linux and Windows/Winsock) ---- */
#ifdef _WIN32
typedef SOCKET sock_t;
#define INVALID_SOCK INVALID_SOCKET
#define sock_close closesocket
#define strncasecmp _strnicmp
#define fsync_file(fd) _commit(fd)
#else
typedef int sock_t;
#define INVALID_SOCK (-1)
#define sock_close close
#define fsync_file(fd) fdatasync(fd)
#endif
#ifndef O_BINARY
#define O_BINARY 0 /* Windows must open the AOF in binary mode or \n becomes \r\n */
#endif
#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif

#define MAX_EVENTS 512
#define MAX_ARGS 64
#define MAX_BULK (64LL * 1024 * 1024)
#define MAX_LINE 65536
#define MAX_IN (128UL * 1024 * 1024)
#define MAX_OUT (256UL * 1024 * 1024)
#define INIT_CAP 1024
#define CRON_MS 100

/* ------------------------------------------------------------------ */
/* Utilities                                                          */
/* ------------------------------------------------------------------ */

static void die(const char *msg) {
    perror(msg);
    exit(1);
}

static void *xmalloc(size_t n) {
    void *p = malloc(n ? n : 1);
    if (!p) die("malloc");
    return p;
}

static void *xcalloc(size_t n, size_t sz) {
    void *p = calloc(n ? n : 1, sz);
    if (!p) die("calloc");
    return p;
}

static void *xrealloc(void *p, size_t n) {
    void *r = realloc(p, n);
    if (!r) die("realloc");
    return r;
}

static char *xdup(const char *s, size_t n) {
    char *d = xmalloc(n);
    memcpy(d, s, n);
    return d;
}

static int64_t now_ms(void) {
#ifdef _WIN32
    FILETIME ft; /* 100 ns ticks since 1601-01-01 */
    uint64_t t;
    GetSystemTimeAsFileTime(&ft);
    t = ((uint64_t)ft.dwHighDateTime << 32) | ft.dwLowDateTime;
    return (int64_t)((t - 116444736000000000ULL) / 10000ULL);
#else
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
#endif
}

static int file_truncate(const char *path, long long len) {
#ifdef _WIN32
    int fd = open(path, O_RDWR | O_BINARY);
    int r;
    if (fd < 0) return -1;
    r = _chsize_s(fd, len);
    close(fd);
    return r;
#else
    return truncate(path, (off_t)len);
#endif
}

/* Parse a base-10 integer from a non-NUL-terminated buffer. Strict. */
static int parse_ll(const char *s, size_t n, long long *out) {
    char tmp[24];
    char *end;
    long long v;
    if (n == 0 || n >= sizeof tmp) return 0;
    memcpy(tmp, s, n);
    tmp[n] = '\0';
    if (isspace((unsigned char)tmp[0])) return 0;
    errno = 0;
    v = strtoll(tmp, &end, 10);
    if (errno != 0 || end == tmp || *end != '\0') return 0;
    *out = v;
    return 1;
}

/* Growable byte buffer. */
typedef struct {
    char *p;
    size_t len, cap;
} Buf;

static void buf_reserve(Buf *b, size_t extra) {
    size_t nc;
    if (b->len + extra <= b->cap) return;
    nc = b->cap ? b->cap : 256;
    while (nc < b->len + extra) nc *= 2;
    b->p = xrealloc(b->p, nc);
    b->cap = nc;
}

static void buf_append(Buf *b, const void *d, size_t n) {
    buf_reserve(b, n);
    memcpy(b->p + b->len, d, n);
    b->len += n;
}

static void buf_prefix_num(Buf *b, char prefix, long long n) {
    char tmp[40];
    int len = snprintf(tmp, sizeof tmp, "%c%lld\r\n", prefix, n);
    buf_append(b, tmp, (size_t)len);
}

/* RESP replies */
static void reply_ok(Buf *b) { buf_append(b, "+OK\r\n", 5); }
static void reply_int(Buf *b, long long n) { buf_prefix_num(b, ':', n); }
static void reply_null(Buf *b) { buf_append(b, "$-1\r\n", 5); }
static void reply_empty_array(Buf *b) { buf_append(b, "*0\r\n", 4); }

static void reply_bulk(Buf *b, const char *s, size_t n) {
    buf_prefix_num(b, '$', (long long)n);
    buf_append(b, s, n);
    buf_append(b, "\r\n", 2);
}

static void reply_err(Buf *b, const char *msg) {
    buf_append(b, "-ERR ", 5);
    buf_append(b, msg, strlen(msg));
    buf_append(b, "\r\n", 2);
}

static void reply_arity(Buf *b, const char *name) {
    char tmp[96];
    snprintf(tmp, sizeof tmp, "wrong number of arguments for '%s' command", name);
    reply_err(b, tmp);
}

/* ------------------------------------------------------------------ */
/* Hash table: open addressing, linear probing, tombstone deletion     */
/* ------------------------------------------------------------------ */

enum { SLOT_EMPTY = 0, SLOT_USED = 1, SLOT_TOMB = 2 };

typedef struct {
    char *key;
    char *val;
    size_t klen, vlen;
    int64_t exp; /* absolute unix time in ms, 0 = no expiry */
    uint8_t state;
} Entry;

static Entry *tab;
static size_t cap, used, tomb;
static size_t exp_cursor;
static int64_t cur_ms; /* cached once per event-loop iteration */

static uint64_t hash_bytes(const char *k, size_t n) {
    uint64_t h = 1469598103934665603ULL; /* FNV-1a, 64-bit */
    for (size_t i = 0; i < n; i++) {
        h ^= (uint8_t)k[i];
        h *= 1099511628211ULL;
    }
    return h;
}

static void tab_init(size_t c) {
    tab = xcalloc(c, sizeof(Entry));
    cap = c;
    used = tomb = 0;
    exp_cursor = 0;
}

/* Returns the entry for key, or NULL. Does not check expiry. */
static Entry *tab_find(const char *k, size_t kl) {
    size_t mask = cap - 1;
    size_t i = hash_bytes(k, kl) & mask;
    for (;;) {
        Entry *e = &tab[i];
        if (e->state == SLOT_EMPTY) return NULL;
        if (e->state == SLOT_USED && e->klen == kl && memcmp(e->key, k, kl) == 0)
            return e;
        i = (i + 1) & mask;
    }
}

/* First free (empty or tombstone) slot on the probe path of key. */
static Entry *tab_free_slot(Entry *t, size_t c, const char *k, size_t kl) {
    size_t mask = c - 1;
    size_t i = hash_bytes(k, kl) & mask;
    for (;;) {
        if (t[i].state != SLOT_USED) return &t[i];
        i = (i + 1) & mask;
    }
}

static void tab_resize(size_t nc) {
    Entry *old = tab;
    size_t oc = cap;
    Entry *nt = xcalloc(nc, sizeof(Entry));
    for (size_t i = 0; i < oc; i++) {
        if (old[i].state == SLOT_USED) {
            Entry *e = tab_free_slot(nt, nc, old[i].key, old[i].klen);
            *e = old[i];
        }
    }
    free(old);
    tab = nt;
    cap = nc;
    tomb = 0;
    exp_cursor = 0;
}

static void tab_del(Entry *e) {
    free(e->key);
    free(e->val);
    e->key = e->val = NULL;
    e->state = SLOT_TOMB;
    used--;
    tomb++;
}

static void tab_set(const char *k, size_t kl, const char *v, size_t vl, int64_t exp) {
    Entry *e = tab_find(k, kl);
    if (e) {
        char *nv = xdup(v, vl);
        free(e->val);
        e->val = nv;
        e->vlen = vl;
        e->exp = exp;
        return;
    }
    /* Keep (used + tombstones) under 70% load; grow if live load is high. */
    if ((used + tomb + 1) * 10 > cap * 7) {
        size_t nc = ((used + 1) * 2 > cap) ? cap * 2 : cap;
        tab_resize(nc);
    }
    e = tab_free_slot(tab, cap, k, kl);
    if (e->state == SLOT_TOMB) tomb--;
    e->key = xdup(k, kl);
    e->val = xdup(v, vl);
    e->klen = kl;
    e->vlen = vl;
    e->exp = exp;
    e->state = SLOT_USED;
    used++;
}

/* Lookup with lazy expiry. */
static Entry *lookup(const char *k, size_t kl) {
    Entry *e = tab_find(k, kl);
    if (e && e->exp > 0 && e->exp <= cur_ms) {
        tab_del(e);
        return NULL;
    }
    return e;
}

/* Incremental active expiry: sweep a bounded number of slots per tick. */
static void active_expire(void) {
    size_t n = cap < 512 ? cap : 512;
    for (size_t i = 0; i < n; i++) {
        Entry *e = &tab[exp_cursor];
        if (e->state == SLOT_USED && e->exp > 0 && e->exp <= cur_ms) tab_del(e);
        exp_cursor = (exp_cursor + 1) & (cap - 1);
    }
}

static void tab_flush(void) {
    for (size_t i = 0; i < cap; i++) {
        if (tab[i].state == SLOT_USED) {
            free(tab[i].key);
            free(tab[i].val);
        }
    }
    free(tab);
    tab_init(INIT_CAP);
}

/* ------------------------------------------------------------------ */
/* Append-only file                                                   */
/* ------------------------------------------------------------------ */

static Buf aof_buf;
static int aof_fd = -1;
static int aof_unsynced;

static void aof_append_cmd(int argc, char **argv, const size_t *alen) {
    if (aof_fd < 0) return;
    buf_prefix_num(&aof_buf, '*', argc);
    for (int i = 0; i < argc; i++) {
        buf_prefix_num(&aof_buf, '$', (long long)alen[i]);
        buf_append(&aof_buf, argv[i], alen[i]);
        buf_append(&aof_buf, "\r\n", 2);
    }
}

static void aof_flush(void) {
    size_t off = 0;
    if (aof_fd < 0 || aof_buf.len == 0) return;
    while (off < aof_buf.len) {
        size_t chunk = aof_buf.len - off;
        long long n;
        if (chunk > (1u << 30)) chunk = 1u << 30;
        n = write(aof_fd, aof_buf.p + off, (unsigned)chunk);
        if (n < 0) {
            if (errno == EINTR) continue;
            die("aof write");
        }
        off += (size_t)n;
    }
    aof_buf.len = 0;
    aof_unsynced = 1;
}

static void aof_sync(void) {
    if (aof_fd >= 0 && aof_unsynced) {
        fsync_file(aof_fd);
        aof_unsynced = 0;
    }
}

/* ------------------------------------------------------------------ */
/* RESP parser                                                        */
/* ------------------------------------------------------------------ */

/*
 * Parse one command from buf.
 *   returns 1  -> complete command parsed; argv/alen point INTO buf
 *           0  -> need more data
 *          -1  -> protocol error
 */
static int parse_command(char *buf, size_t len, int *argc, char **argv, size_t *alen,
                         size_t *consumed) {
    char *end = buf + len;
    char *nl;
    if (len == 0) return 0;

    if (buf[0] == '*') {
        long long n, bl;
        char *p;
        nl = memchr(buf, '\n', len);
        if (!nl) return len > MAX_LINE ? -1 : 0;
        if (nl[-1] != '\r') return -1;
        if (!parse_ll(buf + 1, (size_t)(nl - 1 - (buf + 1)), &n)) return -1;
        if (n < 0 || n > MAX_ARGS) return -1;
        p = nl + 1;
        for (long long i = 0; i < n; i++) {
            if (p >= end) return 0;
            if (*p != '$') return -1;
            nl = memchr(p, '\n', (size_t)(end - p));
            if (!nl) return (end - p) > 32 ? -1 : 0;
            if (nl[-1] != '\r') return -1;
            if (!parse_ll(p + 1, (size_t)(nl - 1 - (p + 1)), &bl)) return -1;
            if (bl < 0 || bl > MAX_BULK) return -1;
            p = nl + 1;
            if ((size_t)(end - p) < (size_t)bl + 2) return 0;
            if (p[bl] != '\r' || p[bl + 1] != '\n') return -1;
            argv[i] = p;
            alen[i] = (size_t)bl;
            p += bl + 2;
        }
        *argc = (int)n;
        *consumed = (size_t)(p - buf);
        return 1;
    }

    /* Inline command: whitespace-separated tokens terminated by newline. */
    nl = memchr(buf, '\n', len);
    if (!nl) return len > MAX_LINE ? -1 : 0;
    {
        char *e = (nl > buf && nl[-1] == '\r') ? nl - 1 : nl;
        char *s = buf;
        int n = 0;
        while (s < e) {
            char *t;
            while (s < e && (*s == ' ' || *s == '\t')) s++;
            if (s >= e) break;
            t = s;
            while (s < e && *s != ' ' && *s != '\t') s++;
            if (n >= MAX_ARGS) return -1;
            argv[n] = t;
            alen[n] = (size_t)(s - t);
            n++;
        }
        *argc = n;
        *consumed = (size_t)(nl - buf) + 1;
        return 1;
    }
}

/* ------------------------------------------------------------------ */
/* Command execution                                                  */
/* ------------------------------------------------------------------ */

typedef struct Client {
    sock_t fd;
    size_t idx; /* slot in the Windows client table */
    Buf in, out;
    size_t outpos;
    int want_write;
    int closing;
} Client;

#define IS(name) (cl == sizeof(name) - 1 && strncasecmp(cmd, (name), cl) == 0)

static int do_incr(Buf *o, char *key, size_t kl, long long delta) {
    Entry *e = lookup(key, kl);
    long long cur = 0;
    int64_t exp = 0;
    char tmp[24];
    int n;
    if (e) {
        if (!parse_ll(e->val, e->vlen, &cur)) {
            reply_err(o, "value is not an integer or out of range");
            return 0;
        }
        exp = e->exp;
    }
    if ((delta > 0 && cur > LLONG_MAX - delta) || (delta < 0 && cur < LLONG_MIN - delta)) {
        reply_err(o, "increment or decrement would overflow");
        return 0;
    }
    cur += delta;
    n = snprintf(tmp, sizeof tmp, "%lld", cur);
    tab_set(key, kl, tmp, (size_t)n, exp);
    reply_int(o, cur);
    return 1;
}

/* Shared by EXPIRE and PEXPIREAT. abs_ms is an absolute time in ms. */
static void do_expire_at(Buf *o, char **argv, size_t *alen, int64_t abs_ms, int replay) {
    Entry *e = lookup(argv[1], alen[1]);
    if (!e) {
        reply_int(o, 0);
        return;
    }
    reply_int(o, 1);
    if (abs_ms <= cur_ms) {
        char *la[2] = {"DEL", argv[1]};
        size_t ll[2] = {3, alen[1]};
        tab_del(e);
        if (!replay) aof_append_cmd(2, la, ll);
    } else {
        char num[24];
        char *la[3];
        size_t ll[3];
        e->exp = abs_ms;
        if (!replay) {
            la[0] = "PEXPIREAT";
            la[1] = argv[1];
            la[2] = num;
            ll[0] = 9;
            ll[1] = alen[1];
            ll[2] = (size_t)snprintf(num, sizeof num, "%lld", (long long)abs_ms);
            aof_append_cmd(3, la, ll);
        }
    }
}

static void exec_command(Client *c, int argc, char **argv, size_t *alen, int replay) {
    Buf *o = &c->out;
    char *cmd = argv[0];
    size_t cl = alen[0];
    int dirty = 0; /* log the original command to the AOF if set */

    if (IS("GET")) {
        Entry *e;
        if (argc != 2) { reply_arity(o, "get"); return; }
        e = lookup(argv[1], alen[1]);
        if (e) reply_bulk(o, e->val, e->vlen);
        else reply_null(o);
    } else if (IS("SET")) {
        int64_t exp = 0;
        if (argc < 3) { reply_arity(o, "set"); return; }
        for (int i = 3; i < argc; i += 2) {
            long long v;
            if (i + 1 >= argc) { reply_err(o, "syntax error"); return; }
            if (!parse_ll(argv[i + 1], alen[i + 1], &v) || v <= 0)
                { reply_err(o, "value is not an integer or out of range"); return; }
            if (alen[i] == 2 && strncasecmp(argv[i], "EX", 2) == 0) {
                if (v > LLONG_MAX / 1000 - cur_ms / 1000)
                    { reply_err(o, "invalid expire time in 'set' command"); return; }
                exp = cur_ms + v * 1000;
            } else if (alen[i] == 2 && strncasecmp(argv[i], "PX", 2) == 0) {
                exp = cur_ms + v;
            } else if (alen[i] == 4 && strncasecmp(argv[i], "PXAT", 4) == 0) {
                exp = v;
            } else {
                { reply_err(o, "syntax error"); return; }
            }
        }
        tab_set(argv[1], alen[1], argv[2], alen[2], exp);
        reply_ok(o);
        if (!replay) {
            if (exp) {
                /* Log an absolute expiry so replay is time-independent. */
                char num[24];
                char *la[5];
                size_t ll[5];
                la[0] = "SET";
                la[1] = argv[1];
                la[2] = argv[2];
                la[3] = "PXAT";
                la[4] = num;
                ll[0] = 3;
                ll[1] = alen[1];
                ll[2] = alen[2];
                ll[3] = 4;
                ll[4] = (size_t)snprintf(num, sizeof num, "%lld", (long long)exp);
                aof_append_cmd(5, la, ll);
            } else {
                dirty = 1;
            }
        }
    } else if (IS("DEL")) {
        long long n = 0;
        if (argc < 2) { reply_arity(o, "del"); return; }
        for (int i = 1; i < argc; i++) {
            Entry *e = lookup(argv[i], alen[i]);
            if (e) {
                tab_del(e);
                n++;
            }
        }
        reply_int(o, n);
        dirty = n > 0;
    } else if (IS("EXISTS")) {
        long long n = 0;
        if (argc < 2) { reply_arity(o, "exists"); return; }
        for (int i = 1; i < argc; i++)
            if (lookup(argv[i], alen[i])) n++;
        reply_int(o, n);
    } else if (IS("INCR") || IS("DECR")) {
        if (argc != 2) { reply_arity(o, IS("INCR") ? "incr" : "decr"); return; }
        dirty = do_incr(o, argv[1], alen[1], IS("INCR") ? 1 : -1);
    } else if (IS("EXPIRE")) {
        long long s;
        if (argc != 3) { reply_arity(o, "expire"); return; }
        if (!parse_ll(argv[2], alen[2], &s)) { reply_err(o, "value is not an integer or out of range"); return; }
        if (s > LLONG_MAX / 1000 - cur_ms / 1000 || s < -(LLONG_MAX / 1000 - cur_ms / 1000))
            { reply_err(o, "invalid expire time in 'expire' command"); return; }
        do_expire_at(o, argv, alen, cur_ms + s * 1000, replay);
    } else if (IS("PEXPIREAT")) {
        long long ms;
        if (argc != 3) { reply_arity(o, "pexpireat"); return; }
        if (!parse_ll(argv[2], alen[2], &ms)) { reply_err(o, "value is not an integer or out of range"); return; }
        do_expire_at(o, argv, alen, ms, replay);
    } else if (IS("TTL")) {
        Entry *e;
        if (argc != 2) { reply_arity(o, "ttl"); return; }
        e = lookup(argv[1], alen[1]);
        if (!e) reply_int(o, -2);
        else if (e->exp == 0) reply_int(o, -1);
        else reply_int(o, (e->exp - cur_ms + 500) / 1000);
    } else if (IS("PING")) {
        if (argc == 1) buf_append(o, "+PONG\r\n", 7);
        else if (argc == 2) reply_bulk(o, argv[1], alen[1]);
        else reply_arity(o, "ping");
    } else if (IS("ECHO")) {
        if (argc != 2) { reply_arity(o, "echo"); return; }
        reply_bulk(o, argv[1], alen[1]);
    } else if (IS("DBSIZE")) {
        reply_int(o, (long long)used);
    } else if (IS("FLUSHALL") || IS("FLUSHDB")) {
        tab_flush();
        reply_ok(o);
        dirty = 1;
    } else if (IS("SELECT")) {
        if (argc != 2) { reply_arity(o, "select"); return; }
        if (alen[1] == 1 && argv[1][0] == '0') reply_ok(o);
        else reply_err(o, "DB index is out of range");
    } else if (IS("COMMAND") || IS("CONFIG")) {
        reply_empty_array(o);
    } else if (IS("QUIT")) {
        reply_ok(o);
        c->closing = 1;
    } else {
        char tmp[64];
        size_t n = cl < 32 ? cl : 32;
        for (size_t i = 0; i < n; i++)
            tmp[i] = (cmd[i] >= 32 && cmd[i] < 127) ? cmd[i] : '?';
        tmp[n] = '\0';
        {
            char msg[128];
            snprintf(msg, sizeof msg, "unknown command '%s'", tmp);
            reply_err(o, msg);
        }
    }

    if (dirty && !replay) aof_append_cmd(argc, argv, alen);
}

/* Replay the AOF into the table. Truncates a corrupt/partial tail. */
static void aof_load(const char *path) {
    FILE *f = fopen(path, "rb");
    long size;
    char *data;
    size_t off = 0, loaded = 0;
    Client dummy;
    char *argv[MAX_ARGS];
    size_t alen[MAX_ARGS];

    if (!f) return;
    fseek(f, 0, SEEK_END);
    size = ftell(f);
    fseek(f, 0, SEEK_SET);
    if (size <= 0) {
        fclose(f);
        return;
    }
    data = xmalloc((size_t)size);
    if (fread(data, 1, (size_t)size, f) != (size_t)size) die("aof read");
    fclose(f);

    memset(&dummy, 0, sizeof dummy);
    while (off < (size_t)size) {
        int argc;
        size_t used_;
        int r = parse_command(data + off, (size_t)size - off, &argc, argv, alen, &used_);
        if (r != 1) break;
        if (argc > 0) exec_command(&dummy, argc, argv, alen, 1);
        dummy.out.len = 0;
        off += used_;
        loaded++;
    }
    if (off < (size_t)size) {
        fprintf(stderr, "AOF: corrupt or truncated tail at byte %zu; truncating\n", off);
        if (file_truncate(path, (long long)off) != 0) perror("truncate");
    }
    fprintf(stderr, "AOF: replayed %zu commands, %zu keys\n", loaded, used);
    free(dummy.out.p);
    free(data);
}

/* ------------------------------------------------------------------ */
/* Networking                                                         */
/* ------------------------------------------------------------------ */

static volatile sig_atomic_t stop_flag;

static void on_signal(int sig) {
    (void)sig;
    stop_flag = 1;
}

/* ---- thin socket layer: the only place that differs per platform ---- */

static long long net_recv(sock_t s, void *buf, size_t n) {
#ifdef _WIN32
    return recv(s, (char *)buf, (int)n, 0);
#else
    return read(s, buf, n);
#endif
}

static long long net_send(sock_t s, const void *buf, size_t n) {
#ifdef _WIN32
    if (n > (1u << 20)) n = 1u << 20;
    return send(s, (const char *)buf, (int)n, 0);
#else
    return send(s, buf, n, MSG_NOSIGNAL);
#endif
}

static int net_would_block(void) {
#ifdef _WIN32
    return WSAGetLastError() == WSAEWOULDBLOCK;
#else
    return errno == EAGAIN || errno == EWOULDBLOCK;
#endif
}

static int net_interrupted(void) {
#ifdef _WIN32
    return WSAGetLastError() == WSAEINTR;
#else
    return errno == EINTR;
#endif
}

static void net_set_nonblock(sock_t s) {
#ifdef _WIN32
    u_long one = 1;
    ioctlsocket(s, FIONBIO, &one);
#else
    int fl = fcntl(s, F_GETFL, 0);
    fcntl(s, F_SETFL, fl | O_NONBLOCK);
#endif
}

/* ---- event layer: epoll on Linux, WSAPoll on Windows ---- */

#ifdef USE_POLL

static Client **wclients; /* all connected clients; Client.idx is its slot */
static size_t wn, wcap;

static int ev_add_client(Client *c) {
    if (wn == wcap) {
        wcap = wcap ? wcap * 2 : 64;
        wclients = xrealloc(wclients, wcap * sizeof *wclients);
    }
    c->idx = wn;
    wclients[wn++] = c;
    return 0;
}

static void ev_del_client(Client *c) {
    Client *last = wclients[--wn];
    wclients[c->idx] = last;
    last->idx = c->idx;
}

static void ev_set_write(Client *c, int w) {
    (void)c;
    (void)w; /* the poll loop reads c->want_write every iteration */
}

#else

static int ep = -1;

static int ev_add_client(Client *c) {
    struct epoll_event ev;
    ev.events = EPOLLIN;
    ev.data.ptr = c;
    return epoll_ctl(ep, EPOLL_CTL_ADD, c->fd, &ev);
}

static void ev_del_client(Client *c) {
    epoll_ctl(ep, EPOLL_CTL_DEL, c->fd, NULL);
}

static void ev_set_write(Client *c, int w) {
    struct epoll_event ev;
    ev.events = EPOLLIN | (w ? EPOLLOUT : 0);
    ev.data.ptr = c;
    epoll_ctl(ep, EPOLL_CTL_MOD, c->fd, &ev);
}

#endif

static void client_close(Client *c) {
    ev_del_client(c);
    sock_close(c->fd);
    free(c->in.p);
    free(c->out.p);
    free(c);
}

static void set_want_write(Client *c, int w) {
    if (c->want_write == w) return;
    c->want_write = w;
    ev_set_write(c, w);
}

/* Write pending output. Returns 0 if the client is still alive, 1 if closed. */
static int client_flush(Client *c) {
    while (c->outpos < c->out.len) {
        long long n = net_send(c->fd, c->out.p + c->outpos, c->out.len - c->outpos);
        if (n > 0) {
            c->outpos += (size_t)n;
        } else if (n < 0 && net_interrupted()) {
            continue;
        } else if (n < 0 && net_would_block()) {
            break;
        } else {
            client_close(c);
            return 1;
        }
    }
    if (c->outpos == c->out.len) {
        c->out.len = c->outpos = 0;
        if (c->closing) {
            client_close(c);
            return 1;
        }
        set_want_write(c, 0);
    } else {
        if (c->out.len - c->outpos > MAX_OUT) {
            client_close(c);
            return 1;
        }
        set_want_write(c, 1);
    }
    return 0;
}

static void process_input(Client *c) {
    char *argv[MAX_ARGS];
    size_t alen[MAX_ARGS];
    size_t off = 0;
    while (off < c->in.len && !c->closing) {
        int argc;
        size_t consumed;
        int r = parse_command(c->in.p + off, c->in.len - off, &argc, argv, alen, &consumed);
        if (r == 0) break;
        if (r < 0) {
            buf_append(&c->out, "-ERR Protocol error\r\n", 21);
            c->closing = 1;
            off = c->in.len;
            break;
        }
        off += consumed;
        if (argc > 0) exec_command(c, argc, argv, alen, 0);
    }
    if (off > 0) {
        memmove(c->in.p, c->in.p + off, c->in.len - off);
        c->in.len -= off;
    }
}

/* Returns 1 if the client was closed. */
static int handle_read(Client *c) {
    long long n;
    buf_reserve(&c->in, 16384);
    n = net_recv(c->fd, c->in.p + c->in.len, c->in.cap - c->in.len);
    if (n == 0) {
        client_close(c);
        return 1;
    }
    if (n < 0) {
        if (net_would_block() || net_interrupted()) return 0;
        client_close(c);
        return 1;
    }
    c->in.len += (size_t)n;
    if (c->in.len > MAX_IN) {
        client_close(c);
        return 1;
    }
    process_input(c);
    aof_flush(); /* log before replying */
    return client_flush(c);
}

static void accept_clients(sock_t lfd) {
    for (;;) {
        Client *c;
        int one = 1;
        sock_t fd;
#ifdef __linux__
        fd = accept4(lfd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
#else
        fd = accept(lfd, NULL, NULL);
        if (fd != INVALID_SOCK) net_set_nonblock(fd);
#endif
        if (fd == INVALID_SOCK) {
            if (net_interrupted()) continue;
            break; /* would block, out of descriptors, ... */
        }
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, (const char *)&one, sizeof one);
        c = xcalloc(1, sizeof *c);
        c->fd = fd;
        if (ev_add_client(c) != 0) {
            sock_close(fd);
            free(c);
        }
    }
}

static sock_t listen_on(int port) {
    struct sockaddr_in addr;
    sock_t fd = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (fd == INVALID_SOCK) die("socket");
#ifndef _WIN32
    {
        int one = 1; /* on Windows SO_REUSEADDR would allow port hijacking */
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    }
#endif
    net_set_nonblock(fd);
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK); /* local only: no firewall prompt, no exposure */
    addr.sin_port = htons((uint16_t)port);
    if (bind(fd, (struct sockaddr *)&addr, sizeof addr) != 0) die("bind");
    if (listen(fd, 511) != 0) die("listen");
    return fd;
}

/* Periodic work: active expiry every 100 ms, AOF fdatasync every second. */
static void housekeeping(void) {
    static int64_t last_cron, last_sync;
    if (cur_ms - last_cron >= CRON_MS) {
        active_expire();
        last_cron = cur_ms;
    }
    if (cur_ms - last_sync >= 1000) { /* appendfsync everysec */
        aof_sync();
        last_sync = cur_ms;
    }
}

#ifdef USE_POLL

static void event_loop(sock_t lfd) {
    struct pollfd *fds = NULL;
    size_t fcap = 0;
    while (!stop_flag) {
        size_t cnt = wn, i;
        int n;
        if (cnt + 1 > fcap) {
            fcap = (cnt + 1) * 2;
            fds = xrealloc(fds, fcap * sizeof *fds);
        }
        fds[0].fd = lfd;
        fds[0].events = POLLRDNORM;
        fds[0].revents = 0;
        for (i = 0; i < cnt; i++) {
            fds[i + 1].fd = wclients[i]->fd;
            fds[i + 1].events = (SHORT)(POLLRDNORM | (wclients[i]->want_write ? POLLWRNORM : 0));
            fds[i + 1].revents = 0;
        }
        n = WSAPoll(fds, (ULONG)(cnt + 1), CRON_MS);
        cur_ms = now_ms();
        if (n > 0) {
            /* Walk high to low: closing a client swaps the LAST slot into its
             * place, and everything above the current index was already handled. */
            for (i = cnt; i > 0; i--) {
                short re = fds[i].revents;
                Client *c = wclients[i - 1];
                if (!re) continue;
                if (re & (POLLRDNORM | POLLHUP | POLLERR)) {
                    if (handle_read(c)) continue;
                }
                if (re & POLLWRNORM) client_flush(c);
            }
            if (fds[0].revents & POLLRDNORM) accept_clients(lfd);
        }
        housekeeping();
    }
    free(fds);
}

#else

static void event_loop(sock_t lfd) {
    struct epoll_event ev, events[MAX_EVENTS];
    ep = epoll_create1(EPOLL_CLOEXEC);
    if (ep < 0) die("epoll_create1");
    ev.events = EPOLLIN;
    ev.data.ptr = NULL; /* NULL marks the listening socket */
    if (epoll_ctl(ep, EPOLL_CTL_ADD, lfd, &ev) != 0) die("epoll_ctl");

    while (!stop_flag) {
        int n = epoll_wait(ep, events, MAX_EVENTS, CRON_MS);
        cur_ms = now_ms();
        for (int i = 0; i < n; i++) {
            Client *c = events[i].data.ptr;
            uint32_t evs = events[i].events;
            if (c == NULL) {
                accept_clients(lfd);
                continue;
            }
            if (evs & (EPOLLIN | EPOLLHUP | EPOLLERR)) {
                if (handle_read(c)) continue;
            }
            if (evs & EPOLLOUT) client_flush(c);
        }
        housekeeping();
    }
}

#endif

int main(int argc, char **argv) {
    int port = 6379;
    const char *aof_path = "appendonly.aof";
    sock_t lfd;

    if (argc > 1) port = atoi(argv[1]);
    if (argc > 2) aof_path = argv[2];
    if (port <= 0 || port > 65535) {
        fprintf(stderr, "usage: %s [port] [aof_path|none]\n", argv[0]);
        return 1;
    }

#ifdef _WIN32
    {
        WSADATA wsa;
        if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
            fprintf(stderr, "WSAStartup failed\n");
            return 1;
        }
    }
    signal(SIGINT, on_signal); /* Ctrl+C */
    signal(SIGTERM, on_signal);
#else
    signal(SIGPIPE, SIG_IGN);
    {
        struct sigaction sa;
        memset(&sa, 0, sizeof sa);
        sa.sa_handler = on_signal; /* no SA_RESTART: epoll_wait must see EINTR */
        sigaction(SIGINT, &sa, NULL);
        sigaction(SIGTERM, &sa, NULL);
    }
#endif

    tab_init(INIT_CAP);
    cur_ms = now_ms();
    if (strcmp(aof_path, "none") != 0) {
        aof_load(aof_path);
        aof_fd = open(aof_path, O_WRONLY | O_APPEND | O_CREAT | O_BINARY | O_CLOEXEC, 0644);
        if (aof_fd < 0) die("open aof");
    }

    lfd = listen_on(port);
    fprintf(stderr, "minikv listening on 127.0.0.1:%d (aof: %s)\n", port,
            aof_fd >= 0 ? aof_path : "off");
    fflush(stderr);

    event_loop(lfd);

    aof_flush();
    aof_sync();
    fprintf(stderr, "minikv shutting down\n");
    return 0;
}
