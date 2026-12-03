# siesta

Coroutines for C++20 on Linux: a task type, a runtime to run tasks on, and the tools to turn any asynchronous library into tasks.

## About

**What it is.** C++20 added coroutines to the language but no library to use them with: no task type, nothing to run them on, no timeouts, no way to wait for two things at once. siesta is that library. It's header-only.
- **`siesta::task<T>`:** a coroutine you `co_await`, with cancellation through `std::stop_token`.
- **A runtime:** a single-threaded event loop and a work-stealing thread pool, with timers and an epoll reactor. Boost.Asio can replace it, chosen at compile time.
- **Combinators:** `when_all`, `when_any`, `with_timeout`, `task_scope` for groups of tasks, and `attempt` for errors as values.
- **Synchronisation for tasks:** `mutex`, `semaphore`, `event` and `channel`, which suspend the task instead of blocking the thread.
- **I/O:** TCP, UDP and Unix sockets, DNS, TLS (OpenSSL), files (io_uring or threads), signals, child processes and file watching.
- **Bridges for libraries that know nothing about coroutines:** `adapt<>` for callbacks, `net::descriptor` for file descriptors, `blocking()` for blocking calls.

**Why.** A library wrapped once in siesta gives every caller timeouts, cancellation and concurrency, without the caller knowing what's underneath. oblomov (HTTP) and scheherazade (Kafka) are built this way, and [`docs/integrating.md`](docs/integrating.md) shows how to do the same for any other library. Compared with Asio's own coroutines:
- **Cancellation is structured.** A timeout or a failure cancels everything started below it, and nothing is left running in the background.
- **The task type is close to C++26's `std::execution::task`,** so moving to the standard later changes little.
- **It's as fast or faster:** see the benchmark tables under "Design notes".

**Use it** for Linux services in C++20 that spend their time waiting: on networks, message queues, databases, other processes. **Don't use it** for CPU-bound parallel computing (a parallel algorithms library or TBB fits better), or off Linux (the runtime needs epoll; CMake refuses other systems for now).

**Status:** ready for staging or a canary as part of the default stack (see [`STATUS.md`](STATUS.md)). It's clean under stress tests, ASan, UBSan and TSan on GCC 14, GCC 15 and Clang 21. Not done yet: the io_uring file engine has never run (the test machines disable io_uring), there's no `std::execution` backend, and the smaller open items are listed at the end of this file.

**Needs:** Linux, a C++20 compiler and threads. Optional: OpenSSL 3 for `siesta::tls`, Boost 1.80+ for `siesta::asio`.

**The name.** A siesta is the afternoon nap: work stops, and picks up again later where it left off. That is what a coroutine does at every `co_await`, and siesta is where it naps until it can go on.

## How it's built

siesta is a **logical execution layer** for C++20 coroutines (naming rules: [`STYLE.md`](STYLE.md)). You pass in an executor and run your tasks. A callback-based library gets wrapped into a coroutine contract once, and then works everywhere. `siesta::task` is our own coroutine type. The physical engine underneath only schedules work and runs timers, and it's chosen at compile time. By default it's siesta's own runtime, which needs nothing beyond the standard library. Boost.Asio is optional, and `std::execution` can be added once standard libraries ship it.

```
 user code / adapters / contracts      ← siesta:: only
 ─────────────────────────────────
 task.hpp       siesta::task<T>          ← our coroutine type + the suspend primitive
 core.hpp       spawn, run, adapt, all/any, timeout, ...
 task_scope.hpp, completion_source.hpp, sync.hpp, result.hpp
 blocking.hpp   blocking(fn): blocking calls on the blocking pool
 net.hpp        TCP / Unix / UDP sockets, DNS, any fd        ┐
 tls.hpp        TLS over any stream (OpenSSL)                │ POSIX, separate includes
 fs.hpp         files (io_uring, or the blocking pool)       │
 os.hpp         signals, child processes, file watching     ┘
 ─────────────────────────────────
 backend.hpp    backend contract       ← post, strand, work guard, timer, contexts, (I/O readiness)
 ─────────────────────────────────
 native/        siesta's runtime (default): event loop, work-stealing pool, timers, epoll reactor
 asio/          Boost.Asio (optional)  + interop.hpp: asio::use_task, asio::from, asio::to
```

## Using it

```cpp
#include <siesta/siesta.hpp>
using namespace siesta;

task<std::string> fetch(legacy::client& c, std::string key) {
    co_return co_await adapt<void(std::error_code, std::string)>([&](auto cb) {
        auto id = c.fetch(key, cb);
        return [&c, id] { c.cancel(id); };         // optional cancel hook
    });
}

task<void> app(legacy::client& c) {
    auto got = co_await when_all(fetch(c, "a"), fetch(c, "b"));
    auto& [a, b] = got;                        // not `auto [a, b] = co_await`: see STYLE.md
    auto v      = co_await with_timeout(fetch(c, "slow"), 100ms);
}

int main() {
    run(app(client));                          // simplest
    // on a pool:     thread_pool workers(4); run(workers, app(client));
    // your own loop: event_loop loop; spawn(loop, app(client)); loop.run();
}
```

## `task<T>` semantics

These are close to C++26 `std::execution::task`, so moving to the standard later changes as little as possible.

- **Lazy, move-only, awaited once, as an rvalue.** Write `co_await f()` or `co_await std::move(t)`.
- **Scheduler affinity.** A task always resumes on its own executor.
- **Children start inline on the same executor.** A loop of children that complete synchronously doesn't grow the stack, whatever the compiler or optimisation level.
- **Cancellation uses `std::stop_token`,** inherited from the awaiting task. `when_any`, `with_timeout` and `task_scope::stop()` request it. Cooperative code can read `co_await this_task::stop_token()`.
- **Plain `co_await` works from any coroutine.** `task` is a standard awaitable.
  - Inside another `task`, the child inherits the caller's executor and stop token.
  - From any other coroutine type (your own, cppcoro, ...), the task runs on `global::executor()` and the caller resumes there. That's a lazily created thread pool, which you can replace with `global::set(ex)`.
  - From `asio::awaitable`, see the Asio interop section below.
- **Inside a task, only siesta awaitables can be `co_await`ed.** Anything else gets a clear compile error that points you to `adapt<>`, or to the backend interop for Asio.

## Logical API (`core.hpp`)

| | |
|---|---|
| `task<T>`, `executor`, `event_loop`, `thread_pool` | Vocabulary types |
| `spawn(ex, t [, on_done])` | Start without waiting. Escaped exceptions surface from `run()`. |
| `run([ex,] t)` | Start and block. Use in `main` and tests. |
| `post(ex, fn)`, `make_strand(ex)` | Plain scheduling and serialisation |
| `co_await this_task::executor()` / `this_task::stop_token()` | Context of the current task |
| `global::executor()` / `global::set(ex)` | Where tasks run when awaited from a non-siesta coroutine |
| `co_await run_on(ex, t)` | Run on another executor, then come back |
| `co_await sleep_for(d)` / `sleep_for(tp)` | Timers, cancellable |
| `co_await when_all(t...)` → `tuple` | The first failure cancels the rest. Always waits for every child. |
| `co_await when_any(t...)` → `variant` | The first completion wins, and the rest are cancelled and awaited |
| `co_await with_timeout(t, d)` | Throws `timeout_error` |
| `co_await adapt<Sig>(init [, cancel])` | Converts a callback API into a task |
| `completion_source<T>` | A one-shot result, set from anywhere, awaited by many |
| `task_scope` | `co_await task_scope::here()` (or `task_scope(executor)`), `spawn` children, `stop()`, `co_await join()` |
| `sync::mutex`, `sync::semaphore`, `sync::event`, `sync::channel<T>` | Synchronisation between tasks (see below) |
| `to_task(a)` | An awaiter as a `task<T>`, when you need to store one |

**Leaf operations are awaiters, not tasks.** `adapt`, `sleep_for`, `m.lock()`, `s.acquire()`, `ev.wait()`, `ch.send()` and `ch.recv()` return a small awaitable with no coroutine frame of its own. You `co_await` them as before, and everything that takes a task (`spawn`, `run`, `run_on`, `when_all`, `when_any`, `with_timeout`, `attempt`, `task_scope::spawn`) takes them too. Like tasks, they are lazy: nothing happens until they are awaited.

### `adapt` guarantees
- **The callback fits existing APIs.** It's **copyable** (works with `std::function`), **thread-safe** and **call-once**.
- **Resumption is controlled.** The task never resumes inside the callback or while `init` is still running. It always resumes on its own executor, and the event loop stays alive while the operation is pending.
- **Errors become exceptions.** A leading error channel argument is thrown. Supported types are `std::error_code`, `boost::system::error_code`, `std::exception_ptr`, and your own via `error_traits<E>`.
- **Dropped callbacks are reported.** If the library drops the callback without calling it, the task gets `abandoned_error`.
- **Cancellation comes in two modes.** In both, your cancel hook (the callable `init` returns) runs.
  - `cancel_mode::immediate` (default): the task resumes right away with `cancelled_error`. Use it for operations that own their data.
  - `cancel_mode::wait`: the task resumes only once the operation actually reports back. Use it when the operation writes into memory the task owns.

## Errors as values (`result.hpp`)

Exceptions stay the default. To handle an error as a value instead, wrap any task in `attempt`:

```cpp
auto r = co_await attempt(http.get(url));   // result<response>: never throws
if (!r) log(r.error().message());           // std::error_code
else use(*r);

auto n = run(attempt(job()));               // composes: attempt(adapt<...>(...)), attempt(m.lock(1s)), ...
```

- **`result<T>`** is `expected<T, std::error_code>`.
- **`expected` is `std::expected` on C++23.** On C++20, siesta provides a compatible subset with the same names.
- **Exceptions map to codes:**
  - a `std::system_error`, including `cancelled_error`, `timeout_error`, `oblomov::error` and `shahrzad::error`, keeps its code
  - Boost/Asio errors keep theirs on the Asio backend, through a backend hook
  - `abandoned_error` and `channel_closed_error` map to `siesta::errc`
  - anything else becomes `errc::unknown_exception`

## Synchronisation (`sync.hpp`)

These suspend the task instead of blocking the thread, so they're safe on thread pools and can be held across `co_await`. All of them are thread-safe, FIFO-fair and cancellable.

```cpp
sync::mutex m;                 auto lock   = co_await m.lock();     // RAII guard; lock(d), try_lock()
sync::semaphore s(3);          auto permit = co_await s.acquire();  // RAII permit; acquire(d), release(n)
sync::event ev;                co_await ev.wait();  ev.set();       // manual reset; wait(d) -> bool
sync::channel<T> ch(capacity); co_await ch.send(v);                 // 0 = rendezvous; close()
                               while (auto v = co_await ch.recv())  // nullopt once closed and drained
```

**Timeouts:** prefer the built-in overloads that take a duration (`lock(d)`, `acquire(d)`, `wait(d)`, `recv(d)`). They remove the waiter from the queue atomically, so nothing is lost when a timeout races with a handoff. Acquisitions return RAII objects, which makes even `with_timeout(m.lock(), d)` safe. A channel value discarded by `when_any` or `with_timeout` is lost, though, so use `recv(d)` for channels.

## I/O beyond the executor

Every kind of I/O ends up as one of three shapes, and siesta has a primitive for each:

| how completion is signalled | siesta primitive | built on it |
|---|---|---|
| **readiness:** an fd becomes readable or writable | the reactor (`backend::io_handle`) | `net.hpp`, `os.hpp`, `tls.hpp` |
| **completion:** a callback, or the kernel finishing an operation | `adapt<>`, `completer` | library adapters; `fs.hpp` on io_uring |
| **blocking:** there is no async API at all | `blocking(fn)` | `net::resolve`, `fs.hpp` without io_uring |

These headers are separate includes (POSIX, not in `siesta.hpp`) except `blocking.hpp`. They work on either backend, except where noted below.

### Blocking calls (`blocking.hpp`, in `siesta.hpp`)

```cpp
auto v = co_await blocking([] { return some_blocking_call(); });
co_await blocking([](std::stop_token st) { /* check st now and then */ });
```

- **The function runs on the blocking pool:** separate threads that may block as long as they like. The executors that run tasks never block.
- **The pool grows on demand,** one thread per call in flight, up to `SIESTA_BLOCKING_THREADS` (default 512); more calls queue. Idle threads exit after 10 s (like tokio's `spawn_blocking`).
- **Cancellation:**
  - a call that hasn't started is dropped (`cancelled_error`);
  - a running call gets a stop request through its `std::stop_token` if it takes one;
  - the task always resumes after the function returns, so whatever the call references stays alive.

### Sockets (`net.hpp`)

```cpp
#include <siesta/net.hpp>

auto addrs = co_await net::resolve("example.com", 443);     // getaddrinfo on the blocking pool
auto c = co_await net::tcp_stream::connect("example.com", 80); // resolve, then try each address
net::tcp_listener l(net::endpoint::loopback(8080));          // bind + listen; port 0 picks one
net::tcp_stream s = co_await l.accept();
std::size_t n = co_await s.read_some(buf);                   // one syscall's worth; 0 = end of stream
co_await s.write("hello");                                   // all of it
co_await with_timeout(s.read(buf), 1s);                      // fill buf (or end of stream)

net::unix_listener ul(net::endpoint::unix_path("/run/app.sock")); // "@name": abstract namespace
auto ab = net::unix_stream::pair(); auto& [a, b] = ab;       // socketpair
net::udp_socket u(net::endpoint::any(9000));
co_await u.send_to("datagram", peer); auto got = co_await u.receive_from(buf); // pair: length, sender

net::descriptor d(fd);                                       // any non-blocking fd: pipe, eventfd, tty, a library's fd
co_await d.readable(); co_await d.read_some(buf); co_await d.write(data);
```

- **Syscall first, wait only on `EAGAIN`.** Data already waiting costs no suspension.
- **Cancellation** (`with_timeout`, `when_any`, `task_scope::stop()`) ends a wait with `cancelled_error`, and the socket stays usable. `close()` ends waits in progress the same way.
- **One reader and one writer may wait at a time** (full duplex). A task resumes on its own executor.
- **Sockets follow the tasks that use them** (native runtime).
  - A socket is watched by the reactor of the context its task runs on.
  - It moves to another context when a task there waits and nothing is waiting elsewhere, or when its old context is gone. So a connection may outlive the loop it was opened on, which a connection pool needs.
  - **Asio backend:** Asio's own rule applies instead: a socket must not outlive the context of its first wait.
- **Errors are `std::system_error` with the errno,** so `attempt()` gives `std::errc` values. `resolve()` failures use `net::resolve_category()` (getaddrinfo's `EAI_*`).
- **`net::descriptor::readable()` is level-triggered:** it returns at once while data is waiting, however much was read before. Regular files can't be waited on (epoll refuses them): use `fs.hpp`.
- **Ownership:** `net::descriptor` borrows its fd unless given `descriptor::adopt`. Release or close the descriptor before closing a borrowed fd.

### TLS (`tls.hpp`, CMake target `siesta::tls`, OpenSSL 3)

```cpp
tls::context ctx(tls::role::client);                  // system CAs; the server is verified
tls::stream s(ctx, co_await net::tcp_stream::connect("example.com", 443));
co_await s.handshake("example.com");                  // SNI + host name (or IP) check
co_await s.write(request); auto n = co_await s.read_some(buf);   // 0: the peer's close_notify
co_await s.shutdown();

tls::context server(tls::role::server);
server.use_certificate_chain(pem); server.use_private_key(key_pem);
tls::stream c(server, co_await listener.accept()); co_await c.handshake();
```

- **OpenSSL works on memory buffers and never touches the socket.** Encrypted bytes go through the wrapped stream (`tcp_stream`, `unix_stream`, or any stream with the same calls), so every wait is an ordinary siesta wait: cancellable, on the task's executor.
- **Full duplex:** one task may read while another writes. OpenSSL calls are short and serialised by a mutex that is never held across a suspension. Encrypted output and input are each serialised by a `sync::mutex`, so records stay in order.
  - **A reader never waits for a writer.** A writer blocked on a full socket holds the output lock. If a read then had to wait for that lock to send its own (rare) output, nobody would read, the peer's buffers would fill, and both sides would stall. So a reader leaves its output to whoever is writing, through a "flush wanted" flag that the writer checks before letting go. Writers do wait, which gives backpressure. TSan's slower timing found this deadlock.
- **Ending a connection:**
  - A peer that drops the connection without close_notify ends a read with `tls::error` (`SSL_R_UNEXPECTED_EOF_WHILE_READING`), since a truncation looks the same.
  - `context::allow_unclean_close()` makes that a plain end of stream, as browsers and curl do when the HTTP framing tells where the body ends.
- **Also available:** ALPN (`set_alpn` on the context, or per connection on a client `tls::stream` before its handshake), client certificates (`set_verify_peer` on a server), and PEM text or files.
- **Errors** are `tls::error` (a `std::system_error` with OpenSSL's reason code).

### Files (`fs.hpp`)

```cpp
auto f = co_await fs::file::open("data.bin", fs::open_mode::read_write | fs::open_mode::create);
std::size_t n = co_await f.read_at(offset, buf);       // one read; 0 at end of file
co_await f.write_at(offset, data);                      // all of it
co_await f.read(buf); co_await f.write(data);           // at the file's own position (or the end: open_mode::append)
co_await f.sync();
std::string s = co_await fs::read_file("config.toml");
co_await fs::write_file("out.txt", s);
```

- **Two engines; `fs::engine()` tells which one is in use:**
  - **`io_uring`:** the kernel performs reads, writes and fsyncs asynchronously. One helper thread owns the ring and submits and collects; other threads hand requests to it through a lock-free stack and an eventfd. It is used when `io_uring_setup` works and the kernel has the operations (Linux 5.6+, checked with `IORING_REGISTER_PROBE`).
  - **`threads`:** the blocking pool runs `pread` / `pwrite`. Used otherwise, or when `SIESTA_FS_ENGINE=threads` is set.
- **Cancellation:** an operation that hasn't started is dropped. One in flight is cancelled where the kernel can (`IORING_OP_ASYNC_CANCEL`). The task resumes only once the kernel is done with its buffer.
- **`open` runs on the blocking pool; `size()` and `close()` run inline.** They are metadata calls.
- **Status:** the io_uring engine is written against the raw syscalls (no liburing). It is **untested so far**, because the development machine has io_uring disabled (`kernel.io_uring_disabled = 2`, the RHEL default). The test suite runs on whichever engine is available, and runs itself again on `threads` when io_uring is there.

### Signals, processes, file watching (`os.hpp`)

```cpp
os::signal_set sigs{SIGINT, SIGTERM};   int s = co_await sigs.wait();

auto p = os::process::spawn({"git", "status"}, {.out = os::stdio::pipe});
std::string out = /* read p.out() until 0 */;  int code = co_await p.wait();   // -N: killed by signal N

os::file_watcher w;  w.add("/etc/app");  auto e = co_await w.next();   // e.mask & IN_CLOSE_WRITE, e.name
```

- **`signal_set`:**
  - One process-wide handler writes each signal to the self-pipe of every set holding it, so every set gets each delivery, and deliveries made before anyone waits are kept.
  - While a set holds a signal, the signal's default action is replaced; the previous disposition comes back when the last set lets go.
  - As with any POSIX signal, the same standard signal sent twice while still pending arrives once.
- **`process`** (Linux):
  - `posix_spawnp` starts the child, with stdin, stdout and stderr each set to inherit, pipe or `/dev/null`, plus `cwd` and `env` options.
  - `wait()` suspends on a pidfd (Linux 5.3+); older kernels fall back to `waitpid` on the blocking pool.
  - A process destroyed while still running is killed and reaped: no zombie, no orphan. `release()` opts out.
- **`file_watcher`** (Linux): inotify; events that arrive together are returned one at a time.

## Asio interop (`asio/interop.hpp`, CMake target `siesta::asio`)

This works with either backend.
- **Native backend (the default):** Asio I/O objects live on an `io_context` that you run, e.g. on its own thread. (For plain TCP, `net.hpp` needs no Asio at all.) A task awaiting an Asio operation still resumes on its own siesta executor. An Asio coroutine awaiting a task runs that task on `global::executor()` and resumes on its own executor.
- **Asio backend:** siesta executors *are* Asio executors, so tasks and Asio code share `io_context`s directly.

```cpp
// inside a siesta::task
auto n = co_await sock.async_read_some(buf, siesta::asio::use_task); // any Asio op -> task
int  v = co_await siesta::asio::from(io.get_executor(), existing_asio_awaitable()); // asio::awaitable -> task
                                                         // (Asio backend: from(awaitable) runs it on the task's executor)

// inside an asio::awaitable: a task is a native Asio async operation
int  w = co_await my_task();
auto f = my_task()(boost::asio::use_future);              // any completion token works
make_parallel_group(my_task(), timer.async_wait(boost::asio::deferred));
```

**Cancellation works in both directions.**
- **Stopping a task cancels the Asio operation it's waiting on.** The task resumes only after Asio has completed that operation, so buffers are never used after the task moves on.
- **Cancelling from the Asio side** (`parallel_group`, a cancellation slot) sends a stop request to the task.

If `T` isn't default-constructible, use `siesta::asio::to(task)`.

An Asio context that a completion is posted to must outlive the post. This is ordinary Asio practice. Asio wakes its thread after queueing, so destroying an `asio::thread_pool` the moment a future becomes ready races with the siesta thread that posted.

## Writing adapters and contracts

**Step by step, with the rules and a test checklist: [`docs/integrating.md`](docs/integrating.md)** (examples: `examples/legacy.cpp`, `examples/integration.cpp`).

A *contract* is an interface whose operations return `siesta::task`, e.g. `weather_service` in `examples/legacy.cpp`. An *adapter* implements it on top of a concrete library, usually with `adapt`. User code depends only on the contract. Contracts are separate projects on top of siesta, with their own names; siesta doesn't know about them.

Gotcha: give coroutine lambdas their state as **parameters, not captures**. The closure is a temporary that's destroyed before the lazy task runs.

## Libraries built on siesta

These are separate repositories that carry siesta as a git submodule:

- **oblomov**: an HTTP client contract with adapters on libcurl, Boost.Beast, and siesta's own `net` + `tls` (no third-party library).
- **scheherazade** (namespace `shahrzad`): a Kafka producer/consumer contract with a librdkafka adapter.

## Adding a backend

Implement the small contract in `backend.hpp`: an executor, `post`, `make_strand`, a work guard, `wait_until` (a timer), `event_loop` and `thread_pool`. The task machinery, combinators and `adapt` are reused as they are. C++26 has no timers, so a `std::execution` backend needs its own timer source. For `net.hpp`, a backend also provides `io_handle` (readiness of a file descriptor, with cancellable waits); without it, only `net.hpp` is unavailable.

The acceptance criteria:
- `tests/runtime.cpp` passes. It tests the backend contract directly: posting order, the end of `run()`, `stop()`/`restart()`, exceptions, work guards, timer order and cross-thread cancellation, pool `join()`, stealing, strands, and lifetimes.
- `tests/core.cpp`, `sync.cpp`, `result.cpp`, `stress.cpp`, `blocking.cpp`, `net.cpp`, `fs.cpp`, `os.cpp` and `tls.cpp` pass **unchanged**.
- The `layering` test passes. It fails if any logical header names Boost, Asio or stdexec.

CMake builds all of these against both backends when Boost is available (`siesta.<suite>` and `siesta.<suite>.on_asio`).

## Benchmarks and stress tests

```sh
cmake -S . -B build-release -G Ninja -DCMAKE_BUILD_TYPE=Release && cmake --build build-release
./build-release/siesta_bench                                # SIESTA_BENCH_SCALE=10 for longer runs
SIESTA_STRESS_SECONDS=60 ./build-release/siesta_stress_test   # SIESTA_STRESS_SEED=n to reproduce
```

`siesta_stress_test` runs randomised scenarios on a 16-thread pool, with a hang watchdog:
- **`adapt` against cancellation:** callbacks that are dropped, doubled or inline, against random timeouts
- **random `when_all` trees:** with failures and executor hops, checked against an oracle
- **a pipeline cancelled mid-flight:** channel, semaphore and mutex together; no value may be lost or duplicated and no lock or permit leaked
- **a channel racing with `close()`:** every kind of send and receive (`try_`, timed, plain), random capacities and task counts; every value whose send succeeded arrives exactly once, and each producer's values in order

It's part of `ctest` (3 s by default).

## Requirements

- **Linux** (tested on x86-64). CMake refuses other systems for now.
- **A C++20 compiler with coroutines.** Tested with GCC 14.3, GCC 15.2 and Clang 21.1; older versions are untested.
- **CMake 3.20+** to build or install. The installed library also works without CMake, through pkg-config.

siesta is **header-only**: there is nothing of its own to compile or link, and so no ABI to keep compatible. A target only adds the system libraries its features need:

| Target | Needs |
|---|---|
| `siesta::siesta` | threads |
| `siesta::tls` | OpenSSL 3 (built if found) |
| `siesta::asio` | Boost 1.80+, headers only (built if found) |

## Using it in your project

### Installed, with `find_package`

```sh
cmake -S . -B build -DSIESTA_TESTS=OFF -DSIESTA_EXAMPLES=OFF -DSIESTA_BENCHMARKS=OFF
cmake --install build --prefix /opt/siesta
```

```cmake
find_package(siesta 0.1 REQUIRED)
target_link_libraries(app PRIVATE siesta::siesta)   # also siesta::tls, siesta::asio if they were built
```

Configure your project with `-DCMAKE_PREFIX_PATH=/opt/siesta`.

### From source: `FetchContent`, `add_subdirectory` or a git submodule

```cmake
include(FetchContent)
FetchContent_Declare(siesta GIT_REPOSITORY <url> GIT_TAG <tag>)   # or SOURCE_DIR <path>
FetchContent_MakeAvailable(siesta)
target_link_libraries(app PRIVATE siesta::siesta)
```

As a subproject it builds no tests, examples or benchmarks and doesn't touch your compile options. The targets have the same names as when installed. Libraries built on siesta (oblomov, scheherazade) carry it as a git submodule in `external/siesta` and use the including project's `siesta::siesta` when there is one, so two of them in one build share one siesta.

### Without CMake: pkg-config

The install also writes one relocatable `.pc` file per target: `siesta`, `siesta-tls`, `siesta-asio`.

```sh
export PKG_CONFIG_PATH=/opt/siesta/lib64/pkgconfig    # lib/<triplet>/pkgconfig on Debian
c++ -std=c++20 app.cpp $(pkg-config --cflags --libs siesta)
```

Pass `-std=c++20` (or later) yourself: pkg-config can't express a minimum standard, while the CMake targets require C++20 on their own.

Version 0.1: the API may still change between minor versions, so `find_package` accepts only the same minor version.

## Build

```sh
cmake -S . -B build -G Ninja && cmake --build build && (cd build && ctest)
cmake --install build --prefix <prefix>     # then find_package(siesta) / siesta::siesta, or pkg-config siesta
```

Tests, examples and benchmarks are on at the top level (`SIESTA_TESTS`, `SIESTA_EXAMPLES`, `SIESTA_BENCHMARKS`). The `packaging` test ([`tests/packaging`](tests/packaging)) installs siesta, uses `FetchContent`, and uses pkg-config after the install has been moved; each time it builds and runs a small consumer. Sanitizer builds are ordinary CMake flags, e.g. `-DCMAKE_CXX_FLAGS=-fsanitize=thread`.

- **siesta itself needs only Linux, a C++20 compiler and threads.** Boost is optional.
- **If Boost (1.80+) is found,** you also get `siesta::asio` for the interop, the Asio interop tests, and every logical suite run a second time on the Asio backend.
- **If OpenSSL 3 is found,** you also get `siesta::tls` (`tls.hpp`). Like `siesta::asio`, it is exported separately, so only its users need OpenSSL.
- **`-DSIESTA_ASIO_BACKEND=ON`** runs siesta on Boost.Asio instead of its own runtime. Without CMake, define `SIESTA_ASIO_BACKEND`.
- **`-DSIESTA_SPIN_US=n`** sets how long idle runtime threads spin before sleeping (default 20; 0 disables it). `-DSIESTA_NO_CACHE` turns off the frame cache.
- **Run-time settings:** `SIESTA_BLOCKING_THREADS` caps the blocking pool (default 512); `SIESTA_FS_ENGINE=threads` keeps `fs.hpp` off io_uring.

## Design notes and future work

### The runtime (`native/`)

Both contexts implement the backend contract, as Asio's `io_context` and `thread_pool` did. Posting never takes a lock. Only threads that go to sleep or wake one make system calls: a futex per context (other platforms use a condition variable on that path only), or, once a context has a reactor, `epoll_wait` and an eventfd.

- **`event_loop`:** single-threaded.
  - Posts from its own thread go to a plain local queue. Posts from other threads go to a lock-free stack that the loop takes whole.
  - It checks other threads' posts at least every 64 functions.
  - Timers live in a heap on the loop thread, so `sleep_for(0)` makes no system call.
- **`thread_pool`:** work-stealing.
  - Each worker has a bounded lock-free queue (256 slots). An idle worker steals half of another worker's queue.
  - Posts from outside the pool go to a shared lock-free queue that one worker at a time drains into its own.
  - Wake-ups are throttled the way tokio does it: while a woken worker is still searching, new posts wake nobody else.
  - Timers and I/O run on a helper thread, started when the pool first uses either.
- **I/O (Linux, `reactor.hpp`):** each loop or pool gets an epoll reactor on first use (edge-triggered, one registration per descriptor for both directions).
  - Each direction of a descriptor is one atomic slot (empty, ready, or a waiter) that the poller and the waiter race on with a CAS, so waiting, cancelling and polling take no lock.
  - An `event_loop` polls its reactor itself: every 64 functions, while spinning, and as its way of sleeping (`epoll_wait` instead of the futex; posts from other threads then write an eventfd). A readiness wake-up resumes the task on the loop thread with no hop.
  - A pool's reactor runs on its helper thread, which posts the ready tasks to the workers.
  - Descriptors are reference-counted, and the poller frees closed ones only after the batch of events they could still be in.
- **Spin before sleeping:** an idle thread looks for work for up to 20 µs, with growing pauses between looks, before sleeping in the kernel. At most half of a pool's workers spin at once. Waking a sleeping thread costs several microseconds on each side, so this is what makes cross-thread hand-offs fast. A pool worker's spin is adaptive: it doubles after a spin that found work and halves (down to 1/32) after one that didn't, so threads that rarely find anything stop taking cycles from busy SMT siblings.
- **`strand`:** runs its functions one at a time, in batches of up to 64, on another executor.
- **Executors** are one pointer. Copying or destroying one for a loop or pool never touches the context, so a callback that a library drops late can't touch a destroyed loop. Strand executors are reference-counted.
- **The end of `run()` is safe against a late `work_finished()`.** When the last unit of work is released on another thread, `run()` may return and the caller may destroy a temporary loop at once. The releasing thread must be done with the loop by then. So the work count has a "pin" part: a thread that may take the count to zero pins the context until it has woken the runner, and `run()` / `join()` wait for pins to clear before returning. While more work remains, `work_finished()` is a single CAS with no pin. `tests/runtime.cpp` reproduces the race (TSan flags the old code). Asio's `io_context` has the same race inside Asio itself, so that test runs on the native runtime only.
- **Contexts are not over-aligned,** and a `static_assert` keeps it that way. The pool's cache-line-padded counters live on the heap. A C++20 coroutine frame is only allocated with `operator new(size_t)` alignment, so an over-aligned local, such as a pool inside a member of a local, would be misaligned. This was found as a crash in scheherazade, whose producer holds a pool.

Same siesta code on each backend (ns/op, best of 5 runs; 24-core EPYC 7451, 4 NUMA nodes):

| case | Asio backend | native |
|---|---:|---:|
| post + run, plain functions | 124 | 37 |
| `co_await` child task | 31 | 27 |
| `spawn` on a loop | 490 | 227 |
| `when_all` of 2 | 911 | 419 |
| `sleep_for(0)` | 10,622 | 346 |
| `with_timeout(child, 1s)` | 1,138 | 594 |
| hop to a 1-thread pool and back | 13,653 | 1,205 |
| callback completing on another thread | 13,395 | 8,893 |
| pool: 1M posts from one outside thread | 2,793 | 1,117 |
| pool: fan-out tree of posts from inside | 3,203 | 58 |
| pool: 64 tasks × `sleep_for(0)` | 3,281 | 696 |
| strand on a pool, 4 posting threads | 562 | 222 |
| `sync::mutex`, 64 tasks on 8 threads | 2,344 | 591 |
| `sync::mutex`, 64 tasks on 2 threads | **889** | **1,248** |
| channel, 4 producers × 4 consumers, 8 threads | 234 | 215 |
| TCP ping-pong, 64 B, 1 connection (raw `asio::awaitable`: 15,406) | 22,667 | 14,970 |
| TCP ping-pong, 64 connections, 1 loop | 19,829 | 14,517 |
| TCP ping-pong, 64 connections, 4 threads | 20,194 | 6,870 |

TCP over loopback is bound by the syscalls (four per round trip at least). The native reactor matches raw Asio coroutines there and scales across a pool. The one loss is `sync::mutex` with 64 tasks on 2 threads (see open items).

**Contended channels.** The channel's buffer is a lock-free ring (see below). Before it, 4×4 on 8 threads took 955 ns natively against 440 on the Asio backend: with truly parallel workers, 0.9 operations per value found the channel's combiner busy and fell into the park-and-resume path, although only 0.08 had to wait for real. Now 99.5 % of sends and receives take the lock-free path on both backends. What is left is the hardware cost of 8 cores sharing two cache lines, so the result depends on where the OS places the threads: about 260 ns on either backend within one NUMA node, 215–850 across all four.

Two task-layer fixes found while measuring this benefit both backends:
- **`when_any` no longer rethrows its losers' `cancelled_error` internally.** Throwing and catching costs about 2 µs.
- **`cancelled_error` and `timeout_error` are now built once and shared.** A `std::system_error` formats its message under a locale lock. Together these took `with_timeout` from 4.6 µs to 0.6 µs.

### Lock-free runtime

siesta's own code takes no locks: no `std::mutex`, no condition variable.

- **`suspend` (under `adapt`, `sync` and every bridge):** one atomic flag word (`initiating`, `claimed`, `done`, `cancelled`, `hooked`) decides the races between completion, cancellation and the end of `init`. Whoever arrives second does the follow-up (resume, or call the cancel hook), so each happens exactly once.
- **`when_all` / `when_any`:** an atomic countdown plus a "first failure / winner" flag.
- **`task_scope`, `completion_source`:** an atomic count or state, plus a lock-free stack of waiters that the completing side takes in one exchange.
- **`run(ex, t)`:** waits with `std::atomic::wait` (a futex), not a condition variable.
- **The global executor:** an atomic pointer. Replaced executors are kept until exit, because a reader may still be copying one.
- **`sync` primitives:**
  - **What a caller can observe is a plain atomic, changed on the spot:** locked or not, the permit count, set or not, closed or not. `try_lock`, `try_acquire`, an uncontended `lock()` / `acquire()`, `unlock`, `release`, `set` and `reset` are a CAS or a store.
  - **Parked waiters stay in an intrusive FIFO** so cancellations and timeouts can remove one from the middle. The queue belongs to whichever thread is working on it (`detail::combiner`). Other threads push their request onto a lock-free stack, and the owner applies it before letting go.
  - **A task about to park spins briefly first** (64 pause instructions). Handing its request over would mean suspending and being resumed through the executor later.
  - **The owner posts the wake-ups only after letting go of the queue**, so others can use the queue meanwhile.
  - **Lost wake-ups are prevented with a Dekker-style check.** A waiter registers (`pending`) and then looks at the state; `unlock` / `release` / `set` change the state and then look at `pending`.
  - **No overtaking:** `try_lock` / `try_acquire` fail while anyone is waiting, so the FIFO order holds.
- **`sync::channel`'s buffer is a lock-free bounded ring** (crossbeam's `ArrayQueue`: Vyukov's design with lap/index stamps, any capacity, no division). A send that fits and a receive that finds a value take one CAS each and never touch the combiner, which only handles tasks that really park (buffer full or empty, and every rendezvous on a capacity-0 channel).
  - **Wake-ups:** after a lock-free push, the sender checks whether a receiver is parked (and vice versa). A parking task announces itself first and then looks at the ring, where a claimed but unwritten slot already counts. One of the two always sees the other.
  - **Order:** fast paths are skipped while tasks of the same kind are parked, values already buffered go before a parked sender's, and the combiner refills the ring from parked senders oldest first. So each producer's values arrive in order, and parked tasks are served FIFO.
  - **`close()`** marks the ring's tail: no push starts after it, and a receive waits out a push that had already claimed its slot. So "closed and empty" is final, and no successful send can be lost.

**What is not lock-free:**
1. **Sleeping and waking threads** use a futex, or a condition variable off Linux. Posting doesn't. On the Asio backend, Asio's scheduler takes a mutex on every `post`.
   - **The blocking pool** (`blocking()`) has a mutex and a condition variable: its threads exist to block, so its queue may too.
   - **`tls::stream`** serialises its (short, non-blocking) OpenSSL calls with a mutex.
   - **`os::signal_set`** registers sets under a mutex; the signal handler itself takes none.
2. **`std::stop_token` callbacks** (standard library) and the allocator are as they are.
3. **`channel::try_send` / `try_recv` must return an answer.** When the lock-free buffer can't decide (a rendezvous channel, or tasks parked on the other side) and another thread is working on the channel's queue right then, they wait for it to apply their request. Everything else either finishes or hands its request over, and never waits for another thread.
4. **Operations that complete inside the queue owner must not throw.** A throwing move of a channel's `T`, or running out of memory there, ends in `std::terminate`.

**Verification:** every suite (core, sync, result, runtime, stress, and both Asio interop tests) is clean under ThreadSanitizer on both backends, including repeated runs. They also pass under ASan, GCC and Clang, and when restricted to 1–2 CPUs. A model checker (GenMC, CDSChecker, Relacy) would still give stronger guarantees than TSan.

### Allocations

Something that suspends needs state that can outlive the awaiting frame (the library may drop its callback later). The work below keeps the number of such blocks low, and a per-thread cache makes the remaining ones cheap:

- **One block per suspension.** It holds the result, the completer count (abandon detection), the cancel hook (typed, stored inline) and the stop callback (typed, inline). There is no separate guard object and no `std::function`.
- **Leaf operations have no coroutine frame** (see "Leaf operations are awaiters" above).
- **Sync fast paths allocate nothing.** A free mutex, a free semaphore unit, a set event, or a channel value that can be handed over at once is decided in `await_ready`. Only a task that really parks gets the suspension state and a queue node.
- **No exception objects on success.** `abandoned_error` is only built when an operation is really abandoned.
- **Blocks are recycled per thread (`cache.hpp`).** Coroutine frames (through the promise's `operator new`), suspension states, waiter nodes, combiner hand-offs and internal shared state come from a per-thread cache: 64-byte size classes up to 2 KiB, at most 16 blocks per class and 128 KiB per thread, the rest goes back to `malloc`. A block freed on another thread joins that thread's cache. Asio does the same for its own frames and handlers. This is internal: no API changes.
  - **Off under AddressSanitizer** (detected automatically), so a use-after-free on a frame is still reported. `-DSIESTA_NO_CACHE` turns it off elsewhere.
  - **The one remaining steady-state allocation is `when_all`'s `std::stop_source`,** which the standard library allocates itself. Removing it would mean replacing `std::stop_token` in the API.

| allocations per operation (steady state) | before | blocks | malloc calls now |
|---|---:|---:|---:|
| awaiting a child task | 1 | 1 | 0 |
| `spawn` | 2 | 2 | 0 |
| `adapt`, inline callback | 4 | 1 | 0 |
| `sleep_for` | 6 | 2 (suspension + timer) | 0 |
| `when_all` of two child tasks | 12 | 8 (both child frames included) | 1 (`stop_source`) |
| uncontended `lock()`, `acquire()`, `wait()` on a set event | 2–4 | 0 | 0 |
| channel `send` + `recv`, value handed over | 9 | 0 | 0 |
| channel / mutex where tasks really park | 3+ | 2–3 | 0 |

**Effect** (`siesta_bench`, before the lock-free and allocation work → now, ns/op):

| case | before | now |
|---|---:|---:|
| `sync::mutex` uncontended (`std::mutex`: 18) | 80 | 20 |
| `sync::mutex`, 64 tasks, 8 threads | 5670 | 2480 |
| `sync::semaphore` uncontended | 77 | 15 |
| channel ping, capacity 0 | 1311 | 474 |
| channel ping, capacity 1024 | 949 | 55 |
| channel 4×4, 8 threads | 2033 | 487 |
| `when_all` (2 sync children) | 1242 | 876 |
| `adapt`, inline callback | 343 | 142 |
| awaiting a child task | 43 | 31 |

**Compared with `asio::awaitable`** doing the same work. These are ns/op on the same machine, measured on the Asio backend before the native runtime existed; see the runtime section for the current numbers. Asio has no coroutine mutex, so its "mutex" is a 1-slot channel.

| case | siesta | Asio |
|---|---:|---:|
| awaiting a child coroutine | 31 | 35 |
| spawn | ~420 | ~700 |
| `when_all` of 2 (Asio: `a() && b()`) | 887 | 1412 |
| callback op, completes inline | 132 | 153 |
| callback op, completes on another thread | 13,600 | 13,600 |
| `sleep_for(0)` | 9,900 | 9,100 |
| channel ping, capacity 0 / 1024 | 505 / 61 | 582 / 706 |
| channel 4×4, 8 threads | 421 | 4,153 |
| mutex uncontended / 64 tasks on 8 threads | 20 / 2,719 | 338 / 4,095 |

Both make 0 malloc calls per operation in steady state, except `when_all` (siesta: 1). Cross-thread latency is the same in both: it is the kernel waking a thread.

### Other open items
- **`spawn` without `on_done` on a thread pool:** an escaped exception is rethrown on a pool thread, which ends in `std::terminate`. Route it to a configurable handler instead.
- **`sync::mutex` with many tasks on 2 threads is slower than on the Asio backend** (1,248 vs 889 ns). Every hand-off parks and resumes a task, and the two workers keep stealing tasks from each other. On 8 threads native is 4× faster.
- **`std::stop_token` registration** takes a short lock in libstdc++, shared by all tasks of one `task_scope`. It no longer shows up in channel profiles; a stop token of siesta's own would remove it.
- **Coroutine locals must not be over-aligned** (C++20 only allocates frames with `operator new(size_t)`). siesta's own types respect this. C++26 aligned frame allocation would lift it.
- **On the native backend, `attempt()` maps `boost::system::system_error` to `unknown_exception`.** The Asio backend's hook keeps the code.
- **Inside a task, arbitrary third-party awaitables are rejected;** only siesta awaitables, `adapt<>` and backend interop work.
- **Awaiting `task<T>` from Asio needs a default-constructible `T`;** `asio::to()` covers the rest.
- **Not yet built:** a stdexec / `std::execution` backend, standalone-Asio (non-Boost) support.
- **I/O:**
  - The native reactor is Linux-only (epoll); elsewhere `net.hpp` needs the Asio backend.
  - A pool's I/O wake-ups go through its helper thread (one hop); a loop's don't.
  - The io_uring file engine is untested until it runs on a machine that allows io_uring.
  - `os::process` and `os::file_watcher` are Linux-only.
  - **Asio backend, edge-triggered waits:** Asio starts `async_wait` without a speculative check, and its epoll is edge-triggered. Readiness that arrived after the caller's `EAGAIN` but before Asio registered the wait would not wake it. So the strand checks with `poll()` right after registering, and if the fd is ready it cancels the descriptor's waits. A wait cancelled without asking reports "ready", which at worst is a spurious wake-up.
  - **Signals under TSan:** ThreadSanitizer runs a signal handler only when the receiving thread enters an intercepted call. A worker asleep in siesta's raw futex syscall never does, so `tests/os.cpp` sends signals with `raise()` in TSan builds.
  - **Asio backend:** an `io_handle` watches a `dup()` of the fd. That way the caller can close and reuse the fd number at once, while Asio removes its registration later on its strand. Before this, a failed connect followed by a new socket with the same number made Asio unregister the new socket.
- **Not yet built:** an async read/write lock, latch and barrier.
