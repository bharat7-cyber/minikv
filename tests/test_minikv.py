#!/usr/bin/env python3
"""Black-box tests for minikv. Usage: python3 tests/test_minikv.py ./minikv

Starts the server on a free port, talks raw RESP over sockets (no Redis client
library), and checks behaviour, persistence, robustness and a randomized
differential test against a Python dict used as the reference model.
"""
import os
import random
import shlex
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

# Path to the server binary. Works for "./minikv" on Linux and "minikv.exe" on Windows;
# may also be a command with arguments, e.g. "wine ./minikv.exe".
_default = "minikv.exe" if sys.platform == "win32" else "./minikv"
BINARY = sys.argv[1] if len(sys.argv) > 1 else _default


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def encode(*args):
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        if isinstance(a, str):
            a = a.encode()
        elif isinstance(a, int):
            a = str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(a), a))
    return b"".join(out)


class Conn:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.buf = b""

    def close(self):
        self.sock.close()

    def _fill(self):
        d = self.sock.recv(65536)
        if not d:
            raise ConnectionError("server closed connection")
        self.buf += d

    def _line(self):
        while b"\r\n" not in self.buf:
            self._fill()
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def read_reply(self):
        line = self._line()
        t, rest = line[:1], line[1:]
        if t == b"+":
            return rest.decode()
        if t == b"-":
            return Exception(rest.decode())
        if t == b":":
            return int(rest)
        if t == b"$":
            n = int(rest)
            if n < 0:
                return None
            while len(self.buf) < n + 2:
                self._fill()
            data, self.buf = self.buf[:n], self.buf[n + 2:]
            return data
        if t == b"*":
            return [self.read_reply() for _ in range(int(rest))]
        raise ValueError("bad reply %r" % line)

    def cmd(self, *args):
        self.sock.sendall(encode(*args))
        return self.read_reply()

    def send_raw(self, data):
        self.sock.sendall(data)


class Server:
    def __init__(self, aof=None):
        self.port = free_port()
        self.aof = aof or "none"
        self.proc = None

    def start(self):
        self.proc = subprocess.Popen(
            shlex.split(BINARY, posix=(sys.platform != "win32")) + [str(self.port), self.aof],
            stderr=subprocess.PIPE,
        )
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                return self
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("server did not start")

    def stop(self, sig=signal.SIGINT):
        if self.proc and self.proc.poll() is None:
            if sys.platform == "win32":
                self.proc.terminate()  # AOF is written before each reply, so nothing is lost
            else:
                self.proc.send_signal(sig)
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        err = self.proc.stderr.read().decode() if self.proc else ""
        return err

    def conn(self):
        return Conn(self.port)


PASSED = []


def test(fn):
    PASSED.append(fn)
    return fn


def is_err(x):
    return isinstance(x, Exception)


@test
def basic_commands(s):
    c = s.conn()
    assert c.cmd("PING") == "PONG"
    assert c.cmd("PING", "hi") == b"hi"
    assert c.cmd("ECHO", "yo") == b"yo"
    assert c.cmd("SET", "k", "v") == "OK"
    assert c.cmd("GET", "k") == b"v"
    assert c.cmd("SET", "k", "v2") == "OK"
    assert c.cmd("GET", "k") == b"v2"
    assert c.cmd("GET", "missing") is None
    assert c.cmd("EXISTS", "k", "missing", "k") == 2
    assert c.cmd("DBSIZE") == 1
    assert c.cmd("DEL", "k", "missing") == 1
    assert c.cmd("DEL", "k") == 0
    assert c.cmd("GET", "k") is None
    assert c.cmd("set", "lower", "case") == "OK"  # case-insensitive
    assert c.cmd("SET", "", "empty-key") == "OK"
    assert c.cmd("GET", "") == b"empty-key"
    assert c.cmd("SET", "e", "") == "OK"
    assert c.cmd("GET", "e") == b""
    assert c.cmd("FLUSHALL") == "OK"
    assert c.cmd("DBSIZE") == 0


@test
def binary_safe_values(s):
    c = s.conn()
    val = bytes(range(256)) + b"\r\n$3\r\nfoo\r\n*1\r\n"
    assert c.cmd("SET", "bin", val) == "OK"
    assert c.cmd("GET", "bin") == val


@test
def incr_decr(s):
    c = s.conn()
    assert c.cmd("INCR", "n") == 1
    assert c.cmd("INCR", "n") == 2
    assert c.cmd("DECR", "n") == 1
    assert c.cmd("DECR", "fresh") == -1
    c.cmd("SET", "s", "abc")
    assert is_err(c.cmd("INCR", "s"))
    c.cmd("SET", "big", "9223372036854775807")
    assert is_err(c.cmd("INCR", "big"))
    assert c.cmd("GET", "big") == b"9223372036854775807"
    c.cmd("SET", "small", "-9223372036854775808")
    assert is_err(c.cmd("DECR", "small"))


@test
def errors(s):
    c = s.conn()
    assert is_err(c.cmd("NOSUCH"))
    assert is_err(c.cmd("GET"))
    assert is_err(c.cmd("SET", "a"))
    assert is_err(c.cmd("SET", "a", "b", "EX"))
    assert is_err(c.cmd("SET", "a", "b", "EX", "abc"))
    assert is_err(c.cmd("SET", "a", "b", "EX", "0"))
    assert is_err(c.cmd("SET", "a", "b", "BOGUS", "1"))
    assert is_err(c.cmd("EXPIRE", "a", "x"))
    # connection still usable after errors
    assert c.cmd("PING") == "PONG"


@test
def expiry(s):
    c = s.conn()
    assert c.cmd("SET", "a", "1", "PX", "150") == "OK"
    assert c.cmd("SET", "b", "2", "EX", "100") == "OK"
    assert c.cmd("SET", "c", "3") == "OK"
    assert c.cmd("TTL", "c") == -1
    assert c.cmd("TTL", "nope") == -2
    assert 98 <= c.cmd("TTL", "b") <= 100
    assert c.cmd("EXPIRE", "c", 100) == 1
    assert 98 <= c.cmd("TTL", "c") <= 100
    assert c.cmd("EXPIRE", "nope", 10) == 0
    time.sleep(0.3)
    assert c.cmd("GET", "a") is None  # lazily/actively expired
    assert c.cmd("GET", "b") == b"2"
    # EXPIRE with non-positive seconds deletes the key
    assert c.cmd("EXPIRE", "b", 0) == 1
    assert c.cmd("GET", "b") is None
    # overwriting with SET clears the TTL
    c.cmd("SET", "c", "again")
    assert c.cmd("TTL", "c") == -1
    # INCR keeps the TTL
    c.cmd("SET", "n", "5", "EX", "100")
    c.cmd("INCR", "n")
    assert c.cmd("TTL", "n") > 0


@test
def active_expiry_frees_keys(s):
    c = s.conn()
    for i in range(2000):
        c.send_raw(encode("SET", "t%d" % i, "x", "PX", "100"))
    for i in range(2000):
        c.read_reply()
    assert c.cmd("DBSIZE") == 2000
    time.sleep(1.5)  # never touch the keys: only the background sweep can drop them
    assert c.cmd("DBSIZE") == 0


@test
def pipelining(s):
    c = s.conn()
    n = 20000
    c.send_raw(b"".join(encode("SET", "p%d" % i, "v%d" % i) for i in range(n)))
    c.send_raw(b"".join(encode("GET", "p%d" % i) for i in range(n)))
    for _ in range(n):
        assert c.read_reply() == "OK"
    for i in range(n):
        assert c.read_reply() == b"v%d" % i


@test
def fragmented_input(s):
    c = s.conn()
    data = encode("SET", "frag", "value") + encode("GET", "frag")
    for b in data:  # one byte per packet
        c.send_raw(bytes([b]))
        time.sleep(0.0005)
    assert c.read_reply() == "OK"
    assert c.read_reply() == b"value"


@test
def inline_commands(s):
    c = s.conn()
    c.send_raw(b"SET inline works\r\n")
    assert c.read_reply() == "OK"
    c.send_raw(b"GET inline\n")
    assert c.read_reply() == b"works"
    c.send_raw(b"PING\r\n")
    assert c.read_reply() == "PONG"


@test
def large_values(s):
    c = s.conn()
    for size in (1, 1000, 16383, 16384, 16385, 100000, 5 * 1024 * 1024):
        val = os.urandom(size)
        assert c.cmd("SET", "big", val) == "OK"
        assert c.cmd("GET", "big") == val


@test
def many_keys_resize_and_tombstones(s):
    c = s.conn()
    n = 50000
    for start in range(0, n, 5000):
        c.send_raw(b"".join(encode("SET", "k%d" % i, "v%d" % i) for i in range(start, start + 5000)))
        for _ in range(5000):
            assert c.read_reply() == "OK"
    assert c.cmd("DBSIZE") == n
    # delete every other key, then re-insert different ones (exercises tombstone reuse)
    for start in range(0, n, 5000):
        c.send_raw(b"".join(encode("DEL", "k%d" % i) for i in range(start, start + 5000, 2)))
        for _ in range(2500):
            c.read_reply()
    assert c.cmd("DBSIZE") == n // 2
    for i in range(0, n, 997):
        want = None if i % 2 == 0 else b"v%d" % i
        assert c.cmd("GET", "k%d" % i) == want
    for start in range(0, n, 5000):
        c.send_raw(b"".join(encode("SET", "z%d" % i, "w") for i in range(start, start + 5000)))
        for _ in range(5000):
            c.read_reply()
    assert c.cmd("DBSIZE") == n // 2 + n
    assert c.cmd("GET", "z49999") == b"w"
    assert c.cmd("GET", "k1") == b"v1"


@test
def protocol_errors_close_connection(s):
    c = s.conn()
    c.send_raw(b"*2\r\n$3\r\nGET\r\nbogus\r\n")
    r = c.read_reply()
    assert is_err(r)
    try:
        c.sock.settimeout(2)
        assert c.sock.recv(10) == b""
    except ConnectionResetError:
        pass
    # server is still healthy for other clients
    assert s.conn().cmd("PING") == "PONG"
    # absurd bulk length is rejected, not allocated
    c2 = s.conn()
    c2.send_raw(b"*1\r\n$99999999999\r\n")
    assert is_err(c2.read_reply())
    assert s.conn().cmd("PING") == "PONG"


@test
def client_disconnect_midway(s):
    for _ in range(50):
        c = s.conn()
        c.send_raw(encode("SET", "half", "x" * 1000)[:500])
        c.close()
    assert s.conn().cmd("PING") == "PONG"


@test
def slow_reader_gets_all_data(s):
    """Server must buffer replies when the client doesn't read (EPOLLOUT path)."""
    c = s.conn()
    big = b"x" * (1024 * 1024)
    c.cmd("SET", "big", big)
    n = 40
    c.send_raw(encode("GET", "big") * n)
    time.sleep(0.5)  # let the server hit EAGAIN on send
    for _ in range(n):
        assert c.read_reply() == big
    assert c.cmd("PING") == "PONG"


@test
def concurrent_clients(s):
    errors = []

    def worker(wid):
        try:
            c = s.conn()
            for i in range(300):
                k = "w%d:%d" % (wid, i)
                assert c.cmd("SET", k, k) == "OK"
                assert c.cmd("GET", k) == k.encode()
                assert c.cmd("INCR", "shared") > 0
        except Exception as e:  # noqa: BLE001
            errors.append(repr(e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(40)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert not errors, errors[:3]
    c = s.conn()
    assert c.cmd("GET", "shared") == b"%d" % (40 * 300)
    assert c.cmd("DBSIZE") == 40 * 300 + 1


@test
def differential_fuzz_vs_dict(s):
    """Random ops against a Python dict model; every reply must match."""
    rnd = random.Random(1234)
    c = s.conn()
    model = {}
    keys = ["key%d" % i for i in range(60)]
    for step in range(30000):
        op = rnd.choice(["SET", "SET", "GET", "GET", "DEL", "INCR", "DECR", "EXISTS"])
        k = rnd.choice(keys)
        if op == "SET":
            v = rnd.choice([str(rnd.randint(-1000, 1000)), "x" * rnd.randint(0, 40)])
            assert c.cmd("SET", k, v) == "OK"
            model[k] = v.encode()
        elif op == "GET":
            assert c.cmd("GET", k) == model.get(k), (step, k)
        elif op == "DEL":
            assert c.cmd("DEL", k) == (1 if model.pop(k, None) is not None else 0)
        elif op == "EXISTS":
            assert c.cmd("EXISTS", k) == (1 if k in model else 0)
        else:
            d = 1 if op == "INCR" else -1
            cur = model.get(k)
            try:
                nv = (int(cur) if cur is not None else 0) + d
                if cur is not None and (cur != str(int(cur)).encode()):
                    raise ValueError
            except ValueError:
                assert is_err(c.cmd(op, k)), (step, op, k, cur)
                continue
            assert c.cmd(op, k) == nv, (step, op, k)
            model[k] = str(nv).encode()
    assert c.cmd("DBSIZE") == len(model)


def check_clean(err):
    """Sanitizer builds report memory errors / UB on the server's stderr."""
    for marker in ("AddressSanitizer", "runtime error", "UndefinedBehavior"):
        assert marker not in err, err[:2000]


def run_plain(name, fn):
    s = Server().start()
    try:
        fn(s)
    finally:
        err = s.stop()
    check_clean(err)
    return err


def run_persistence():
    d = tempfile.mkdtemp()
    aof = os.path.join(d, "t.aof")

    s = Server(aof).start()
    c = s.conn()
    c.cmd("SET", "a", "1")
    c.cmd("SET", "b", "two")
    c.cmd("SET", "gone", "x")
    c.cmd("DEL", "gone")
    c.cmd("INCR", "ctr")
    c.cmd("INCR", "ctr")
    c.cmd("SET", "ttl", "v", "EX", "1000")
    c.cmd("SET", "short", "v", "PX", "300")
    c.cmd("SET", "later", "v")
    c.cmd("EXPIRE", "later", 500)
    c.cmd("SET", "wiped", "1")
    c.cmd("FLUSHALL")
    c.cmd("SET", "after", "flush")
    c.cmd("SET", "bin", bytes(range(256)))
    s.stop()

    time.sleep(0.4)  # "short" expires while the server is down
    s2 = Server(aof)
    s2.port = free_port()
    s2.start()
    c = s2.conn()
    assert c.cmd("GET", "a") is None  # wiped by FLUSHALL
    assert c.cmd("GET", "after") == b"flush"
    assert c.cmd("GET", "bin") == bytes(range(256))
    assert c.cmd("GET", "gone") is None
    assert c.cmd("GET", "ctr") is None  # before FLUSHALL
    assert c.cmd("GET", "short") is None
    c.cmd("SET", "k", "v", "EX", "1000")
    c.cmd("SET", "ctr", "5")
    c.cmd("INCR", "ctr")
    s2.stop()

    s3 = Server(aof)
    s3.port = free_port()
    s3.start()
    c = s3.conn()
    assert c.cmd("GET", "ctr") == b"6"
    assert 990 <= c.cmd("TTL", "k") <= 1000  # absolute expiry survives restarts
    # a corrupt/truncated tail must be dropped, valid prefix kept
    s3.stop()
    with open(aof, "ab") as f:
        f.write(b"*3\r\n$3\r\nSET\r\n$4\r\nbad")  # cut mid-command
    s4 = Server(aof)
    s4.port = free_port()
    s4.start()
    c = s4.conn()
    assert c.cmd("GET", "ctr") == b"6"
    assert c.cmd("GET", "bad") is None
    c.cmd("SET", "post", "recovery")
    err = s4.stop()
    assert "truncating" in err, err
    check_clean(err)
    s5 = Server(aof)
    s5.port = free_port()
    s5.start()
    assert s5.conn().cmd("GET", "post") == b"recovery"
    s5.stop()


def main():
    failures = 0
    for fn in PASSED:
        t0 = time.time()
        try:
            run_plain(fn.__name__, fn)
            print("PASS  %-40s %.2fs" % (fn.__name__, time.time() - t0))
        except Exception as e:  # noqa: BLE001
            failures += 1
            import traceback
            print("FAIL  %-40s %r" % (fn.__name__, e))
            traceback.print_exc()
    t0 = time.time()
    try:
        run_persistence()
        print("PASS  %-40s %.2fs" % ("aof_persistence_and_recovery", time.time() - t0))
    except Exception as e:  # noqa: BLE001
        failures += 1
        import traceback
        print("FAIL  aof_persistence_and_recovery %r" % e)
        traceback.print_exc()
    total = len(PASSED) + 1
    print("\n%d/%d passed" % (total - failures, total))
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
