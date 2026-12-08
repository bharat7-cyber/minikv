# minikv

A small Redis-compatible in-memory key-value server written in C (about 1,100 lines, no dependencies beyond the OS socket API).
It speaks the real Redis wire protocol, so Redis clients work with it unchanged. It runs on **Windows** (Winsock) and **Linux** (epoll),
and listens on `127.0.0.1` only.

## Quick start on Windows (no Ubuntu/WSL needed)

You need only **Python 3** (for the tests and the small client). Get it from the Microsoft Store or python.org.

**Option A: use the ready-made executables** in `prebuilt\`:

```bat
prebuilt\minikv.exe 6379 data.aof
```

Leave that window open (Ctrl+C stops it). If Windows Defender SmartScreen warns about an unsigned program, choose
"More info", then "Run anyway". You can avoid this by building it yourself (Option B). In a second window:

```bat
python cli.py                      :: interactive prompt
python cli.py 6379 SET name ayush  :: or one command
python cli.py 6379 GET name
```

**Option B: build it yourself** (recommended, so you know exactly what you run). Download **w64devkit** (a portable GCC for Windows:
unzip it, no installer, no admin rights), run `w64devkit.exe`, then:

```sh
cd /c/Users/<you>/Downloads/minikv     # the folder with minikv.c
make                                    # builds minikv.exe and bench.exe
make test                               # 17 tests, ~10 seconds
```

Without `make`: `gcc -O2 -o minikv.exe minikv.c -lws2_32` and `gcc -O2 -o bench.exe bench.c -lws2_32`.

**Run the tests** (from a normal PowerShell, in the project folder, after building):

```bat
python tests\test_minikv.py minikv.exe             :: if you built it yourself (Option B)
python tests\test_minikv.py prebuilt\minikv.exe    :: if you use the ready-made one (Option A)
```

**Benchmark** (two windows):

```bat
minikv.exe 6379 none                :: (use prebuilt\minikv.exe and prebuilt\bench.exe for Option A)
bench.exe 6379 200000 50 1          :: port, requests, connections, pipeline depth
bench.exe 6379 400000 50 16
```

## Quick start on Linux

```sh
make                      # gcc, -Wall -Wextra -Wpedantic -Wshadow: zero warnings
./minikv 6379 data.aof    # port, AOF path ("none" disables persistence)
python3 cli.py 6379 set hello world      # or: redis-cli -p 6379 ...
make test                 # 17 black-box tests
make test-asan            # same tests on an AddressSanitizer + UBSan build
make test-poll            # same tests on the poll() loop that Windows uses
./bench.sh                # benchmark; also benchmarks redis-server if installed
```

## Design

| Piece | Choice | Why |
|---|---|---|
| Concurrency | single thread; `epoll` on Linux, `WSAPoll` on Windows; non-blocking sockets | no locks; same model as Redis |
| Protocol | RESP arrays of bulk strings, plus inline commands | Redis client compatible |
| Parser | zero-copy: arguments point into the connection's read buffer; returns *complete / need more / error* | handles pipelining and fragmented packets |
| Storage | custom open-addressing hash table, linear probing, FNV-1a, tombstone deletion | cache-friendly, no per-bucket allocation |
| Resizing | grows when live load exceeds 50%; rehashes in place when tombstones push load past 70% | keeps probe sequences short |
| Expiry | lazy (on access) + incremental active sweep (512 slots per 100 ms) | keys that are never read still get freed |
| Persistence | append-only file of RESP commands, synced once per second, replayed on startup | like Redis `appendfsync everysec` |
| AOF correctness | relative TTLs are logged as absolute timestamps (`SET ... PXAT`, `PEXPIREAT`); a torn tail is truncated on load | replay is time-independent and crash-tolerant |
| Backpressure | replies are buffered; write-readiness is watched only while output is pending; clients with >256 MB pending are dropped | a slow reader cannot block the loop |
| Portability | a thin layer (`net_recv`, `net_send`, `ev_*`, `now_ms`, `file_truncate`) isolates every OS difference | one code base for both systems |

Commands: `PING ECHO SET (EX/PX/PXAT) GET DEL EXISTS INCR DECR EXPIRE PEXPIREAT TTL DBSIZE FLUSHALL FLUSHDB SELECT QUIT`
(`COMMAND` and `CONFIG` return empty arrays so standard clients and benchmark tools work).

## Verification

- 17 tests: command semantics, binary-safe values (including embedded `\r\n`), integer overflow, expiry (lazy and background),
  20k-command pipelines, 1-byte-per-packet input, inline commands, 5 MB values, 50k-key growth with tombstone reuse,
  malformed protocol, mid-command disconnects, a slow reader that forces output buffering, 40 concurrent clients,
  AOF persistence across 4 restarts, and recovery from a torn AOF tail.
- Differential fuzz test: 30,000 random `SET/GET/DEL/INCR/DECR/EXISTS` operations compared reply-by-reply with a Python `dict`.
- Linux build, poll() build, and ASan + UBSan builds of both: all 17 tests pass with no sanitizer reports.
  Valgrind memcheck under load (Linux epoll build): 0 errors, 0 bytes lost.
- **Windows caveat:** the Windows executables are cross-compiled with MinGW-w64 with zero warnings, but they were *not executed on a
  real Windows machine* during development. The Windows event loop was validated by compiling the identical code path on Linux
  (`make test-poll`). The Windows-only pieces (Winsock startup, `FILETIME` clock, `_commit`, `_chsize_s`, binary-mode file I/O) are small,
  but run `python tests\test_minikv.py minikv.exe` yourself to confirm on your machine.

## Measured performance (Linux, same tool for every server)

Environment: Linux VM with **1 vCPU shared by the server and the load generator**, gcc 13 `-O2`, 50 connections,
64-byte values, 100k random keys, 300,000 requests per run, using this repo's `bench` tool. Real Redis 7.0.15 was measured with the same tool.

| Server | SET, no pipeline | GET, no pipeline | SET, pipeline 16 | GET, pipeline 16 |
|---|---|---|---|---|
| minikv (no AOF) | ~311k req/s | ~290k req/s | ~1.29M req/s | ~1.13M req/s |
| minikv (AOF everysec) | ~252k req/s | ~278k req/s | ~0.92M req/s | ~1.21M req/s |
| Redis 7.0.15 | ~292k req/s | ~287k req/s | ~0.68M req/s | ~0.88M req/s |

Read this as "same ballpark as Redis on this machine", not as "faster than Redis": Redis does far more per request (many data types,
replication, memory accounting), the load generator shares the one core with the server, and results vary run to run.
**Numbers on your Windows laptop will differ. Run `bench.exe` and quote your own numbers.**

## Known limitations

- Strings only; a small command subset; IPv4 loopback only; no auth; no replication.
- AOF is never compacted (no rewrite); a long-running instance's file grows without bound.
- Rehashing is all-at-once (a very large table causes a latency spike on resize; Redis rehashes incrementally).
- Single-threaded: one slow command (such as a 64 MB value) delays everyone.
- The Windows `WSAPoll` loop rebuilds its descriptor array each iteration, which is O(clients); fine for hundreds of connections, not for tens of thousands (the Linux epoll path does not have this cost).

## Ideas to extend it (good interview talking points)

1. Incremental rehashing (two tables, migrate a few buckets per command).
2. AOF rewrite/compaction.
3. `MGET`/`MSET`, `KEYS`/`SCAN`, and an `INFO` command.
4. LRU or approximate-LRU eviction with a memory limit.
5. A slab/arena allocator to cut `malloc` calls on the hot path, then profile.
6. On Windows, replace `WSAPoll` with I/O completion ports (IOCP).
