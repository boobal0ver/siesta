# Integrating a library with siesta

How to wrap an existing library, C or C++, so its operations become `siesta::task`s. This guide is short on purpose: it tells you which siesta primitive fits which kind of API, and the rules that keep the wrapper correct. For the reference of each primitive, see [`../README.md`](../README.md).

Two runnable examples go with it:
- [`examples/legacy.cpp`](../examples/legacy.cpp): a C++ library with `std::function` callbacks and cancel-by-id.
- [`examples/integration.cpp`](../examples/integration.cpp): a C-style library with a blocking `open`, a notification fd, and `void*` callbacks.

Both are built with the examples (`siesta_legacy`, `siesta_integration`).

## The three layers

```
 user code     depends only on the contract
 contract      an interface whose operations return task<T>      e.g. shahrzad::abstract::producer, oblomov::client
 adapter       implements the contract on one library            e.g. shahrzad::producer, oblomov::curl::client
```

- **Keep the contract small and library-free.** It names your domain types (`message`, `delivery`, `response`), not the library's. Then you can swap the library, or write a fake for tests.
- **The adapter is the only place that knows the library.** It owns the library handle, converts errors to `std::system_error`, and turns each library call into a task with one of the shapes below.
- **Name things by the rules in [`../STYLE.md`](../STYLE.md):** the contract in your project's namespace, the adapter in a sub-namespace named after the library.

## Step 1: find the shape of each operation

Go through the library's API one operation at a time and ask how it tells you it's done.

| how the library signals completion | siesta primitive | in this tree |
|---|---|---|
| a callback, once per operation | `adapt<Sig>` | `integration.cpp` `ack`, `legacy.cpp`, scheherazade `send` / `commit`, `oblomov::curl::client` |
| an fd becomes readable or writable | `net::descriptor::readable()` / `writable()` | `integration.cpp` `next`, the curl engine's sockets |
| a "something arrived" notification from the library's thread, many results behind it | `sync::event` + a task that drains | scheherazade's `queue_pump` (`rdkafka.hpp`) |
| one event that any number of tasks wait for | `completion_source<T>` | scheherazade admin results |
| a stream of values the library pushes | `sync::channel<T>` | |
| nothing: the call just blocks | `blocking(fn)` | `integration.cpp` `open`, `net::resolve`, scheherazade's offset queries |

**If a library offers both a callback and an fd, prefer the fd for streams of events and the callback for one-off operations.** One readiness wait serves many results; one `adapt` serves exactly one.

## Step 2: the recipes

### A callback per operation: `adapt`

```cpp
task<double> temperature(std::string city) {
    co_return co_await adapt<void(std::error_code, double)>([&](auto cb) {
        int id = client_.get_temperature(city, cb);   // cb is copyable, thread-safe, call-once
        return [this, id] { client_.cancel(id); };    // optional: the cancel hook
    });
}
```

- **The signature is the callback's.** A leading `std::error_code` (or `std::exception_ptr`, or your own type through `error_traits<E>`) becomes an exception; the rest is the result. Several values come back as a tuple.
- **`init` runs right away, on the awaiting task's thread.** The task never resumes inside `init` or inside the callback, so a library that calls back inline, or on its own thread, is fine.
- **Return a cancel hook** if the library can cancel. It runs when the task is stopped (`with_timeout`, `when_any`, `task_scope::stop()`).
- **Choose the cancel mode by who owns the memory:**
  - `cancel_mode::immediate` (default): the task resumes at once with `cancelled_error`. Right when the operation owns its data (it copied the request, it allocates the result).
  - `cancel_mode::wait`: the task resumes only when the library reports back. Use it whenever the library writes into memory the task owns, such as a buffer you passed in. Otherwise the library writes into a frame that's gone. It needs a library that still calls back after a cancel (most report "cancelled" as an error); one that drops the callback then gives `abandoned_error`, and one that keeps it forever hangs the task.
- **C APIs take a function pointer and a `void*`.** The callback travels on the heap, and a captureless trampoline frees it after calling it:

  ```cpp
  co_await adapt<void(std::error_code)>([&](auto cb) {
      using callback = decltype(cb);
      lib_ack(handle_, id,
              [](void* user, int err) {
                  std::unique_ptr<callback> cb(static_cast<callback*>(user));
                  (*cb)(err ? std::error_code(err, std::generic_category()) : std::error_code{});
              },
              new callback(std::move(cb)));
  });
  ```

  If the library can fail without ever calling back, free the heap copy on that path too. A copy that's destroyed uncalled gives the task `abandoned_error`. A copy that leaks makes the task wait forever.

### An fd: `net::descriptor`

```cpp
net::descriptor ready_{lib_fd(handle_)};       // borrows the fd: the library closes it

task<std::optional<message>> next() {
    for (;;) {
        if (auto m = lib_try_next(handle_)) co_return m;   // try first: no suspension if data waits
        if (lib_ended(handle_)) co_return std::nullopt;
        co_await ready_.readable();                       // wait only when there's nothing
    }
}
```

- **Try first, wait second.** Waits are level-triggered: `readable()` returns at once while the fd is ready, so you never miss an event, and a loop that doesn't drain is fine.
- **The fd must be non-blocking.** Most libraries' notification fds are.
- **One reader and one writer may wait at a time** on a descriptor. If several tasks call `next()`, serialise them with a `sync::mutex`, or have one task read and hand values out through a `sync::channel`.
- **Stop watching before the library closes the fd:** call `ready_.release()` in the adapter's destructor before closing the library handle. If the library opens and closes sockets itself (curl does), drop the descriptor when it says the socket is going away, not later: the fd number can be reused at once.
- **This works on the native runtime on Linux, and on the Asio backend.** Sockets follow the task that uses them, so the same adapter works on an `event_loop` and on a `thread_pool`.

### Notifications with many results behind them: `sync::event`

Some libraries fill an internal queue and tell you only that it went from empty to non-empty, from their own thread (librdkafka's `rd_kafka_queue_cb_event_enable`). Set a `sync::event` from that callback, and have one task wait for it and drain the queue:

```cpp
// library thread
static void on_ready(void* self) { static_cast<adapter*>(self)->ready_.set(); }

// a task on your executor
for (;;) {
    ready_.reset();                    // reset first, drain second: a notification during the drain isn't lost
    while (auto r = lib_poll(q_)) deliver(*r);
    co_await ready_.wait();
}
```

scheherazade's `detail::queue_pump` is the full version: it runs only while requests are outstanding, so it never keeps an `event_loop`'s `run()` going.

### One event, many waiters: `completion_source`

```cpp
completion_source<metadata> ready;
lib_on_connected(handle_, [ready](metadata m) { ready.set_value(std::move(m)); });   // copies share state
auto m = co_await ready.wait();                                                    // any number of tasks
```

### A pushed stream: `sync::channel`

When the library pushes values from its own thread, `try_send` them into a bounded `sync::channel<T>`, and the contract's `next()` becomes `co_await ch.recv()`. If the channel is full, either drop or pause the library (most have a pause call). Don't block the library's thread to wait for space unless the library says that's allowed. `close()` the channel when the library says the stream ended: readers drain what's left and then get `nullopt`.

### No async API at all: `blocking`

```cpp
auto* h = co_await blocking([name] {
    int err = 0;
    if (auto* h = lib_open(name.c_str(), &err)) return h;
    throw std::system_error(err, std::generic_category(), "lib_open");
});
```

- **The function runs on siesta's blocking pool.** Executor threads never block, so other tasks keep running.
- **Cancellation can't interrupt a call that's already running.** The task resumes only after the function returns, so whatever the function references stays alive. If the function takes a `std::stop_token`, it gets a stop request and can end early.
- **Capture by value.** The function may still be running while the awaiting task is being cancelled.

### A library that must be called from one thread

curl's multi handle, and many C libraries, may be used from only one thread at a time. Give the adapter its own `event_loop` on a thread of its own, and `post()` every library call to it. That needs no locks, and the library's callbacks run on that thread too. `oblomov/include/oblomov/curl.hpp` does this; its header comment explains why it doesn't use the caller's executor. If the library is merely not reentrant, a `make_strand(ex)` on a pool is enough.

## Step 3: rules that keep it correct

These come from bugs we actually had.

- **Coroutine lambdas take their state as parameters, not captures.** The lambda object is a temporary that's gone before the lazy task runs:
  ```cpp
  scope.spawn([](feed& f, int id) -> task<void> { co_await f.ack(id); }(feed, id));   // right
  scope.spawn([&feed, id]() -> task<void> { co_await feed.ack(id); }());             // use after free
  ```
- **No by-value structured binding that lives across a `co_await`** (GCC 15 miscompiles it; see STYLE.md). Bind by reference to a named result:
  ```cpp
  auto got = co_await when_all(a(), b());
  auto& [x, y] = got;
  ```
- **Never block an executor thread.** No `sleep`, no blocking library call, no `std::mutex` held while you wait for something. Use `blocking()` or the library's async API.
- **Library callbacks only complete things.** In a callback on the library's thread, call the `adapt` callback, `set()` an event, `try_send` to a channel: nothing that touches task state directly.
- **A late callback must not touch a destroyed adapter.** With `cancel_mode::immediate`, the task moves on while the library still holds the callback. Capture only what the callback owns, and make the adapter's destructor stop the library (or wait for its outstanding callbacks) before freeing what they use.
- **`task_scope` doesn't wait in its destructor.** Always `co_await scope.join()`.
- **Coroutine locals must not be over-aligned** (no `alignas(64)` members in a local). C++20 frames get only `operator new` alignment.

## Step 4: test it

A wrapper that passes one happy-path call proves little. Before you rely on it:

1. **Run it on both kinds of executor:** an `event_loop` (`run(t)`) and a `thread_pool` (`run(pool, t)`). Threading bugs show up on the pool.
2. **Cancel every operation mid-flight** with `with_timeout(op, short)`, then use the adapter again. It must still work, and nothing may leak.
3. **Make the library misbehave,** with a fake if you have to: call back inline (inside `init`), call back from another thread, never call back (the task must get `abandoned_error`, not hang), fail every operation.
4. **Run the tests under ASan + UBSan and under TSan.** If the library isn't built with TSan, it reports races inside the library's own synchronisation. Suppress by library name only, never your own code: see scheherazade's `tests/tsan.supp`, and its `tests/tsan_threads.cpp` for a library that uses C11 `thrd_*` threads.
5. **Run a loop for minutes, not seconds,** and watch the RSS. `siesta_stress_test` is the model.

## Real adapters to read

| | file | what to look at |
|---|---|---|
| HTTP over libcurl | `oblomov/include/oblomov/curl.hpp` | an engine on its own `event_loop`; sockets as descriptors; curl's timer as a siesta timer; back-pressure by pausing transfers |
| Kafka over librdkafka | scheherazade: `include/shahrzad/shahrzad.hpp`, `detail/rdkafka.hpp` | `adapt` with C callbacks; `queue_pump`; blocking-only calls on a thread of the client; rebalance hooks that may `co_await` |
| HTTP over Boost.Beast | `oblomov/include/oblomov/beast.hpp` | an Asio library through `siesta::asio::use_task` |
