# Works on Linux, and on Windows from a MinGW-w64 shell (e.g. w64devkit): `make`
CC      ?= gcc
CFLAGS  ?= -O2 -std=gnu11 -Wall -Wextra -Wpedantic -Wshadow

ifeq ($(OS),Windows_NT)
  EXE  := .exe
  LIBS := -lws2_32
  PY   := python
else
  EXE  :=
  LIBS :=
  PY   := python3
endif

SAN := -O1 -g -std=gnu11 -Wall -Wextra -fsanitize=address,undefined -fno-omit-frame-pointer

all: minikv$(EXE) bench$(EXE)

minikv$(EXE): minikv.c
	$(CC) $(CFLAGS) -o $@ $< $(LIBS)

bench$(EXE): bench.c
	$(CC) -O2 -Wall -Wextra -o $@ $< $(LIBS)

test: minikv$(EXE)
	$(PY) tests/test_minikv.py ./minikv$(EXE)

# Linux-only extras -------------------------------------------------------
minikv-asan: minikv.c
	$(CC) $(SAN) -o $@ $<

minikv-poll: minikv.c            # Linux build of the poll() loop that Windows uses
	$(CC) $(CFLAGS) -DMINIKV_POLL -o $@ $<

test-asan: minikv-asan
	$(PY) tests/test_minikv.py ./minikv-asan

test-poll: minikv-poll
	$(PY) tests/test_minikv.py ./minikv-poll

bench-run: all
	./bench.sh

clean:
	rm -f minikv minikv.exe bench bench.exe minikv-asan minikv-poll *.aof

.PHONY: all test test-asan test-poll bench-run clean
