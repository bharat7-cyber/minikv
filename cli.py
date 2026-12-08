#!/usr/bin/env python3
"""A tiny redis-cli replacement for minikv (works on Windows, Linux, macOS).

Usage:
    python cli.py                      interactive prompt on port 6379
    python cli.py 7000                 interactive prompt on port 7000
    python cli.py 7000 SET name ayush  run one command and exit
"""
import shlex
import socket
import sys


def encode(args):
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        b = a.encode()
        out.append(b"$%d\r\n%s\r\n" % (len(b), b))
    return b"".join(out)


class Reader:
    def __init__(self, sock):
        self.sock, self.buf = sock, b""

    def _fill(self):
        d = self.sock.recv(65536)
        if not d:
            raise ConnectionError("server closed the connection")
        self.buf += d

    def line(self):
        while b"\r\n" not in self.buf:
            self._fill()
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def reply(self, depth=0):
        line = self.line()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            return "(error) " + rest.decode()
        if kind == b":":
            return "(integer) " + rest.decode()
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return "(nil)"
            while len(self.buf) < n + 2:
                self._fill()
            data, self.buf = self.buf[:n], self.buf[n + 2:]
            return '"%s"' % data.decode(errors="replace")
        if kind == b"*":
            n = int(rest)
            if n == 0:
                return "(empty array)"
            return "\n".join("%d) %s" % (i + 1, self.reply(depth + 1)) for i in range(n))
        return "(unexpected reply %r)" % line


def main():
    port = 6379
    args = sys.argv[1:]
    if args and args[0].isdigit():
        port, args = int(args[0]), args[1:]
    try:
        sock = socket.create_connection(("127.0.0.1", port), timeout=10)
    except OSError as e:
        print("Could not connect to minikv on port %d: %s" % (port, e))
        print("Start the server first, e.g.:  minikv.exe %d" % port)
        return 1
    rd = Reader(sock)

    def run(tokens):
        sock.sendall(encode(tokens))
        print(rd.reply())

    if args:
        run(args)
        return 0
    print("Connected to minikv on 127.0.0.1:%d. Type commands, or 'exit' to quit." % port)
    while True:
        try:
            line = input("minikv> ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            return 0
        if not line:
            continue
        if line.lower() in ("exit", "quit"):
            return 0
        try:
            run(shlex.split(line))
        except ValueError as e:
            print("(parse error) %s" % e)
        except ConnectionError as e:
            print(e)
            return 1


if __name__ == "__main__":
    sys.exit(main())
