# Status: stabilization notes (updated 2026-12-02)

Two stabilization passes, run while siesta, oblomov and scheherazade were one source tree and
tested together: the first on a Fedora 43 laptop (2026-11-30, 6 cores, 7.2 GB), the second
on a Rocky Linux 10.2 server (2026-12-02, 48 cores, 251 GB). This file keeps what concerns
siesta; the other two repositories keep their parts. Test runs below cover all three at once.

## Verdict

- **siesta: ready for staging or a canary** (as part of the default stack with `oblomov::curl`,
  `oblomov::beast` and scheherazade). Clean on GCC 14, GCC 15 and Clang 21, Debug and Release,
  under stress, ASan (with leak detection), UBSan and TSan; memory flat over a 60-minute
  soak. Before full production: CI.
- **Compiler:** build production with **Clang 21** (never failed, fastest in the benchmarks)
  or GCC 14. Keep GCC 15 in CI as a canary: it miscompiled this code once and its h2 hang is
  still unexplained.

## Environments

| | 2026-11-30 (laptop) | 2026-12-02 (server) |
|---|---|---|
| OS | Fedora 43, x86-64 | Rocky Linux 10.2, x86-64, kernel 6.12 |
| GCC | 15.2.1 | 14.3.1 (system) and 15.2.1 (gcc-toolset-15) |
| Clang | 21.1.8 | 21.1.8 |
| CMake | 3.31 | 3.31.8 |
| OpenSSL | 3.5.4 | 3.5.5 |
| librdkafka | 2.14.1 | 2.1.1 |
| Boost | 1.83 | 1.83 |
| libcurl | 8.15 | runtime only (`libcurl.so.4`), vendored headers |
| Kafka broker | 3.9.1 | 3.9.1 and 4.3.2 (KRaft), Java 21 |

Sanitizer runtimes missing on the server: `gcc-toolset-15-libasan-devel` / `-libubsan-devel`
and GCC 14's `libubsan`, so GCC was checked with ASan only (GCC 14), UBSan with Clang only.

## Fixed

### 2026-12-02

1. **`siesta::blocking` serialized bursts on one thread** (`include/siesta/blocking.hpp`,
   `blocking_pool::submit`). A thread notified but not yet awake still counted as idle, so a
   burst of calls all notified the same sleeping thread and no new threads started. Under CPU
   load: 32 calls of 50 ms ran on **1 thread in 1.65 s** instead of 8 threads in 200 ms. Now a
   thread starts whenever queued jobs outnumber idle threads. This was the `siesta.blocking`
   timeout of the first pass; anything that bursts DNS lookups or file I/O was affected.
2. **GCC 15 structured bindings in coroutines, the rest of them.** The first pass
   missed three `co_await`-in-binding sites because the `co_await` was on the next
   line (`oblomov/tests/websocket.cpp`, `tests/asio.cpp`, `tests/asio_native.cpp`),
   and GCC 15 `-O2` flags any by-value binding that lives across a suspension with
   `'<anonymous>' may be used uninitialized`: one in the library
   (`oblomov/include/oblomov/http.hpp`, the HTTP/3 duplex path) and five in tests. All
   rewritten; GCC 15 Release now builds with **0 warnings** (was 13). The rule is in
   `STYLE.md`. A multi-line search finds no `co_await` binding left.
3. **Test bugs:** `tests/stress.cpp` destroyed its stats before the timer engine whose
   late callbacks count into them (ASan: stack-use-after-scope); the WebSocket test expected
   exactly 99 pongs for 99 pings, but the client keeps at most 64 pending (RFC 6455 only
   requires the latest) and one 64 KiB read can hold ~65 pings, so it now accepts 64..99 and
   prints the count when it fails; `tests/net.cpp` Happy Eyeballs retries when the port is
   taken on the other address family.

### 2026-11-30 (first pass)

1. **Happy Eyeballs race** in `tcp_stream::connect(host, port)` (`include/siesta/net.hpp`):
   a failure between `changed.reset()` and the snapshot of `failed` looked spurious, so the
   next address waited the full 250 ms stagger. Verified on 2026-12-02 (no `siesta.net` failure
   in 120 loaded suite runs).

## Test results (2026-12-02)

All with `OBLOMOV_HTTP=ON`, so the native client is covered too: 32 tests per build.

| Run | Result |
|---|---|
| 6 builds (GCC 14, GCC 15, Clang × Debug, Release), 10 loaded rounds each, twice | 599/600 suite runs per pass, no hangs. The failures: `oblomov.websocket` (fixed there) and one `oblomov.http` abort (oblomov's native client) |
| ASan + UBSan + leak detection, Clang | 30/30 after the `siesta.stress` test fix |
| ASan + leak detection, GCC 14 | 30/30 |
| TSan, Clang | 30/30 with scheherazade's `tests/tsan.supp`; `siesta.net` reported once in 11 runs, a false positive (below) |
| Kafka broker tests, 3.9.1 | 5/5, the first on a fresh broker |
| Kafka broker tests, 4.3.2 | 3/3, no changes needed for 4.x |
| Packaging, `OBLOMOV_HTTP` off and on | pass |

**TSan on `siesta.net`, judged a false positive:** a `std::system_error` thrown on a blocking-pool
thread is read on the loop thread (after `rethrow_exception`) and later freed by the pool thread
leaving its `catch`. libstdc++'s exception refcount is atomic but runs in the uninstrumented
`libstdc++.so`, so TSan doesn't see the ordering. Not suppressed: a suppression broad enough
would hide real races in the blocking pool.

## Performance (2026-12-02, Release, idle server)

**siesta micro-benchmarks** (`siesta_bench`, best of 5, ns/op):

| | Clang 21 | GCC 14 | GCC 15 | Asio baseline (Clang) |
|---|---|---|---|---|
| post + run | 36.7 | 37.3 | 38.2 | 49.2 |
| spawn a task on the loop | 196 | 209 | 219 | 626 (`co_spawn`) |
| `co_await` a child task | 29.9 | 29.0 | 33.1 | 28.5 |
| `with_timeout(child, 1s)` | 544 | 585 | 582 | |
| callback from another thread, round trip | 8735 | 7544 | 6818 | 13044 (`std::promise`) |
| `sync::mutex` uncontended | 18.7 | 19.6 | 28.9 | 17.8 (`std::mutex`) |
| channel ping, capacity 1024 | 20.5 | 61.3 | 74.2 | |
| TCP ping-pong 64 B, 1 connection | 14824 | 14980 | 14991 | 15601 |
| TCP ping-pong 64 B, 64 connections, 4 threads | 7148 | 7006 | 7234 | |

siesta matches or beats Asio everywhere it has a baseline (spawning is 3× cheaper). TCP is
bound by the kernel's loopback path (Asio is the same). Clang is fastest overall; GCC is 3×
slower on the buffered channel and GCC 15 is 50% slower on uncontended `sync::mutex` and
`sync::semaphore`. Oddity worth a look: `sync::mutex` with 64 tasks contending on 2 threads
(~1300 ns) is slower than on 8 (~550 ns).

## Long-run memory

A soak of the default stack in one process (4-thread pool): each round produces 2048
records with 64 senders, consumes and commits them, makes 256 `oblomov::curl` GETs (one in
eight cancelled by a 50 µs timeout), and runs siesta's timeout, `when_any`, `blocking` and
channel paths. RSS once a minute.

- 60 minutes (Clang `-O2`): **1453 rounds, no errors**: ~3M records produced and consumed,
  ~372k HTTP requests (46,496 of them cancelled by the timeout, exactly the intended 32 per
  round). **RSS flat: 15.6 MB at minute 10, 15.7 MB at the end**; +64 kB over the last 40
  minutes, +4 kB over the last 10. No leak. Combined with ASan's leak detection (clean), the
  default stack holds memory steady; hours-long runs in staging remain worthwhile.

| minute | 0 | 10 | 20 | 30 | 40 | 50 | 60 |
|---|---|---|---|---|---|---|---|
| RSS (kB) | 14432 | 15568 | 15620 | 15652 | 15664 | 15680 | 15684 |

## Open items, in order

1. CI: GCC 14 + GCC 15 + Clang, Debug + Release, ASan (leaks on) + UBSan, TSan, the packaging
   test, and a nightly stress loop with the watchdog. Install GCC 15 explicitly (CI images
   ship 13/14) or use a `fedora:43` container.
2. A longer soak (hours) in staging; ARM and other distros.

## Reproducing

| Issue | Needs |
|---|---|
| GCC 15 binding corruption | GCC 15, Debug, thread pool, parallel load; `-DSIESTA_NO_CACHE` (the frame cache hides it) and 6 copies of `oblomov_test`. To see it, put a `co_await` back into a binding in `http.hpp` |
| Blocking pool burst | CPU saturated (e.g. 96 busy loops on 48 cores), then 32 `blocking` calls at once after one earlier call left a thread idle |
| Happy Eyeballs race | `localhost` resolving to **both** `::1` and `127.0.0.1`, plus load |

**Memory:** header-only code is heavy to compile; plan ~1.5-2 GB per compile job.

## Stress tools (not in the tree: recreate these)

`hammer.sh <binary> <rounds> <parallel>`: runs a test binary in parallel batches and
counts failures (exit 124 is a 400 s timeout, i.e. a hang).

```bash
#!/bin/bash
T=$1; R=$2; P=$3; d=$(mktemp -d); cd "$(dirname "$T")"
for r in $(seq 1 $R); do
  for k in $(seq 1 $P); do ( timeout 400 "$T" >/dev/null 2>$d/err.$r.$k; echo $? >$d/rc.$r.$k ) & done; wait
done
crash=0; total=0
for f in $d/rc.*; do total=$((total+1)); rc=$(cat $f)
  [ "$rc" != 0 ] && { crash=$((crash+1)); echo "rc=$rc: $(tail -c 150 ${f/rc./err.})"; }; done
echo "failures $crash / $total"; rm -rf $d
```

`hangwatch.sh <build dir> <rounds> <out dir>`: runs the suite under load; any `*_test`
older than `LIMIT` seconds gets all thread stacks dumped by gdb, then is killed. Needs
`kernel.yama.ptrace_scope=0`, or run it as root.

```bash
#!/bin/bash
B=$1; R=$2; OUT=$3; LIMIT=${LIMIT:-150}; mkdir -p "$OUT"
( while true; do
    for pid in $(pgrep -f '_test$|_test '); do
      exe=$(readlink /proc/$pid/exe 2>/dev/null) || continue
      case "$exe" in "$B"/*) ;; *) continue ;; esac
      age=$(ps -o etimes= -p $pid | tr -d ' '); [ -n "$age" ] && [ "$age" -gt "$LIMIT" ] || continue
      f="$OUT/hang.$(basename "$exe").$pid.txt"; [ -e "$f" ] && continue
      echo "HANG $(basename "$exe") pid $pid after ${age}s" | tee -a "$OUT/summary.txt"
      timeout 120 gdb -q -batch -p $pid -ex "set pagination off" -ex "thread apply all bt 40" >"$f" 2>&1
      kill -9 $pid
    done; sleep 5; done ) & watch=$!
cd "$B"
for i in $(seq 1 "$R"); do
  ctest -j3 --output-on-failure --timeout 400 -E '^packaging$|^scheherazade.broker$' >"$OUT/round.$i.log" 2>&1
  echo "round $i: $(grep 'tests passed' "$OUT/round.$i.log")" | tee -a "$OUT/summary.txt"
done; kill $watch
```

On Fedora and Rocky, crashed tests leave cores in systemd-coredump: `coredumpctl list`, then
`coredumpctl debug <pid>` and `bt`. siesta's tests' `CHECK` calls `abort()` on failure, so a
SIGABRT there is a failed check, not a crash; look at frame #3 for the line.
