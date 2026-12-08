/*
 * bench - a small load generator for minikv (and any Redis-compatible server).
 * Works on Linux and Windows, so no redis-benchmark is needed.
 *
 * Usage: bench [port] [requests] [connections] [pipeline] [value_bytes]
 *   defaults:  6379     200000       50           1          64
 *
 * Each round, every connection sends `pipeline` commands, then reads all the
 * replies. Latency is measured per connection per round (send -> all replies
 * received), so with pipeline > 1 it is the latency of a whole batch.
 */
#ifdef _WIN32
#define __USE_MINGW_ANSI_STDIO 1
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0601
#endif
#define WIN32_LEAN_AND_MEAN
#include <winsock2.h>
#include <ws2tcpip.h>
typedef SOCKET sock_t;
#define sock_close closesocket
#else
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
typedef int sock_t;
#define INVALID_SOCKET (-1)
#define sock_close close
#endif
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define KEYSPACE 100000

static double now_us(void) {
#ifdef _WIN32
    LARGE_INTEGER f, c;
    QueryPerformanceFrequency(&f);
    QueryPerformanceCounter(&c);
    return (double)c.QuadPart * 1e6 / (double)f.QuadPart;
#else
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1e6 + (double)ts.tv_nsec / 1e3;
#endif
}

static uint64_t rng = 88172645463325252ULL;
static uint32_t rnd(void) { /* xorshift64 */
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    return (uint32_t)(rng >> 11);
}

typedef struct {
    sock_t fd;
    char *rb;
    size_t rlen, rcap;
    double t_send;
} Conn;

static void die(const char *m) {
    fprintf(stderr, "bench: %s\n", m);
    exit(1);
}

static void send_all(sock_t fd, const char *p, size_t n) {
    while (n > 0) {
        int w = send(fd, p, (int)(n > (1u << 20) ? (1u << 20) : n), 0);
        if (w <= 0) die("send failed (is the server running?)");
        p += w;
        n -= (size_t)w;
    }
}

/* Length of the first complete RESP reply in buf, or 0 if incomplete. */
static size_t reply_len(const char *b, size_t n) {
    if (n == 0) return 0;
    const char *nl = memchr(b, '\n', n);
    if (!nl) return 0;
    size_t hdr = (size_t)(nl - b) + 1;
    if (b[0] == '$') {
        long len = atol(b + 1);
        if (len < 0) return hdr;
        return n >= hdr + (size_t)len + 2 ? hdr + (size_t)len + 2 : 0;
    }
    return hdr; /* + - : */
}

static void read_replies(Conn *c, int count) {
    while (count > 0) {
        size_t l = reply_len(c->rb, c->rlen);
        if (l) {
            if (c->rb[0] == '-') die("server returned an error reply");
            memmove(c->rb, c->rb + l, c->rlen - l);
            c->rlen -= l;
            count--;
            continue;
        }
        if (c->rlen == c->rcap) {
            c->rcap = c->rcap ? c->rcap * 2 : 4096;
            c->rb = realloc(c->rb, c->rcap);
            if (!c->rb) die("out of memory");
        }
        int r = recv(c->fd, c->rb + c->rlen, (int)(c->rcap - c->rlen), 0);
        if (r <= 0) die("connection closed while reading replies");
        c->rlen += (size_t)r;
    }
}

static int cmp_dbl(const void *a, const void *b) {
    double x = *(const double *)a, y = *(const double *)b;
    return (x > y) - (x < y);
}

static void run(const char *name, int is_set, int port, int requests, int nconn, int pipe,
                int vsize) {
    Conn *cs = calloc((size_t)nconn, sizeof *cs);
    int rounds = requests / (nconn * pipe);
    if (rounds < 1) rounds = 1;
    size_t nsamples = (size_t)rounds * (size_t)nconn, si = 0;
    double *lat = malloc(nsamples * sizeof *lat);
    char *val = malloc((size_t)vsize + 1);
    size_t bufsz = (size_t)pipe * ((size_t)vsize + 128) + 64;
    char *buf = malloc(bufsz);
    if (!cs || !lat || !val || !buf) die("out of memory");
    memset(val, 'x', (size_t)vsize);
    val[vsize] = '\0';

    for (int i = 0; i < nconn; i++) {
        struct sockaddr_in a;
        int one = 1;
        cs[i].fd = socket(AF_INET, SOCK_STREAM, 0);
        if (cs[i].fd == INVALID_SOCKET) die("socket");
        memset(&a, 0, sizeof a);
        a.sin_family = AF_INET;
        a.sin_port = htons((unsigned short)port);
        a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (connect(cs[i].fd, (struct sockaddr *)&a, sizeof a) != 0)
            die("connect failed (is the server running on that port?)");
        setsockopt(cs[i].fd, IPPROTO_TCP, TCP_NODELAY, (const char *)&one, sizeof one);
    }

    double t0 = now_us();
    for (int r = 0; r < rounds; r++) {
        for (int i = 0; i < nconn; i++) {
            size_t len = 0;
            for (int k = 0; k < pipe; k++) {
                char key[24];
                int kl = snprintf(key, sizeof key, "key:%06u", rnd() % KEYSPACE);
                if (is_set)
                    len += (size_t)snprintf(buf + len, bufsz - len,
                                            "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", kl, key,
                                            vsize, val);
                else
                    len += (size_t)snprintf(buf + len, bufsz - len, "*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n", kl,
                                            key);
            }
            cs[i].t_send = now_us();
            send_all(cs[i].fd, buf, len);
        }
        for (int i = 0; i < nconn; i++) {
            read_replies(&cs[i], pipe);
            lat[si++] = (now_us() - cs[i].t_send) / 1000.0; /* ms */
        }
    }
    double secs = (now_us() - t0) / 1e6;
    long long total = (long long)rounds * nconn * pipe;
    double sum = 0;
    qsort(lat, nsamples, sizeof *lat, cmp_dbl);
    for (size_t i = 0; i < nsamples; i++) sum += lat[i];
    printf("%-4s pipeline=%-3d conns=%-3d %10.0f req/s   avg=%.3f ms  p50=%.3f ms  p99=%.3f ms\n",
           name, pipe, nconn, (double)total / secs, sum / (double)nsamples,
           lat[nsamples / 2], lat[(size_t)((double)nsamples * 0.99)]);
    fflush(stdout);

    for (int i = 0; i < nconn; i++) {
        sock_close(cs[i].fd);
        free(cs[i].rb);
    }
    free(cs);
    free(lat);
    free(val);
    free(buf);
}

int main(int argc, char **argv) {
    int port = argc > 1 ? atoi(argv[1]) : 6379;
    int requests = argc > 2 ? atoi(argv[2]) : 200000;
    int nconn = argc > 3 ? atoi(argv[3]) : 50;
    int pipe = argc > 4 ? atoi(argv[4]) : 1;
    int vsize = argc > 5 ? atoi(argv[5]) : 64;
    if (port <= 0 || requests <= 0 || nconn <= 0 || pipe <= 0 || vsize < 0 || vsize > 65536) {
        fprintf(stderr, "usage: %s [port] [requests] [connections] [pipeline] [value_bytes]\n",
                argv[0]);
        return 1;
    }
#ifdef _WIN32
    {
        WSADATA w;
        if (WSAStartup(MAKEWORD(2, 2), &w) != 0) die("WSAStartup");
    }
#endif
    run("SET", 1, port, requests, nconn, pipe, vsize);
    run("GET", 0, port, requests, nconn, pipe, vsize);
    return 0;
}
