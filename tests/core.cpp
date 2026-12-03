// Backend conformance suite.
//
// Uses ONLY the logical layer: no Boost, no Asio, no std::execution names.
// Every backend must pass this file unchanged -- that is what "user code
// keeps working when the physical execution changes" means in practice.

#include <siesta/siesta.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <future>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

using namespace siesta;
using namespace std::chrono_literals;

static int failures = 0;
#define CHECK(expr)                                                                       \
    do {                                                                                  \
        if (!(expr)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #expr); \
            ++failures;                                                                   \
        }                                                                                 \
    } while (0)

template <class E, class F>
bool throws(F&& f) {
    try {
        f();
    } catch (const E&) {
        return true;
    } catch (...) {
    }
    return false;
}

// ---------------------------------------------------------------------------
// A "legacy" callback library: completes on its own threads, supports cancel.
struct legacy_lib {
    std::atomic<int> cancelled{0};

    void fetch(std::string key, std::function<void(std::error_code, std::string)> cb,
               std::chrono::milliseconds delay = 2ms) {
        std::thread([key, cb, delay] {
            std::this_thread::sleep_for(delay);
            if (key == "missing")
                cb(std::make_error_code(std::errc::no_such_file_or_directory), {});
            else
                cb({}, "value:" + key);
        }).detach();
    }
    void ping(std::function<void()> cb) { cb(); }                // completes inline
    void twice(std::function<void(int)> cb) { cb(1), cb(2); }    // buggy: calls twice
    void pair(std::function<void(std::exception_ptr, int, std::string)> cb) { cb(nullptr, 7, "x"); }
    std::vector<std::function<void(int)>> parked;
    void hang(std::function<void(int)> cb) { parked.push_back(cb); } // keeps cb, never calls
    void drop(std::function<void(int)>) {}                            // discards cb
};

task<std::string> fetch(legacy_lib& lib, std::string key, std::chrono::milliseconds delay = 2ms) {
    co_return co_await adapt<void(std::error_code, std::string)>(
        [&](auto cb) { lib.fetch(key, cb, delay); });
}

task<void> test_adapt() {
    legacy_lib lib;
    CHECK(co_await fetch(lib, "a") == "value:a");

    bool threw = false;
    try {
        co_await fetch(lib, "missing");
    } catch (const std::system_error& e) {
        threw = e.code() == std::errc::no_such_file_or_directory;
    }
    CHECK(threw);

    co_await adapt<void()>([&](auto cb) { lib.ping(cb); });
    CHECK(co_await adapt<void(int)>([&](auto cb) { lib.twice(cb); }) == 1);

    auto got_n_s = co_await adapt<void(std::exception_ptr, int, std::string)>([&](auto cb) { lib.pair(cb); });
    auto& [n, s] = got_n_s; // bound apart from the co_await: GCC 15 bug
    CHECK(n == 7 && s == "x");

    threw = false;
    try {
        co_await adapt<void()>([](auto) { throw std::runtime_error("init failed"); });
    } catch (const std::runtime_error& e) {
        threw = std::string(e.what()) == "init failed";
    }
    CHECK(threw);

    // Library drops the callback: the coroutine is resumed with an error,
    // never silently destroyed or hung.
    threw = false;
    try {
        co_await adapt<void(int)>([&](auto cb) { lib.drop(cb); });
    } catch (const abandoned_error&) {
        threw = true;
    }
    CHECK(threw);
}

task<void> test_cancellation() {
    legacy_lib lib;

    // A callback that never comes back can still be timed out ...
    bool expired = false;
    try {
        co_await with_timeout(adapt<void(int)>([&](auto cb) { lib.hang(cb); }), 5ms);
    } catch (const timeout_error&) {
        expired = true;
    }
    CHECK(expired);

    // ... and the cancel hook lets the adapter abort the real operation.
    try {
        co_await with_timeout(adapt<void(int)>([&](auto cb) {
                                  lib.hang(cb);
                                  return [&] { ++lib.cancelled; };
                              }),
                              5ms);
    } catch (const timeout_error&) {
    }
    CHECK(lib.cancelled == 1);
    for (auto& cb : lib.parked)
        cb(1); // late completions after cancellation are ignored

    // Fast enough -> value.
    CHECK(co_await with_timeout(fetch(lib, "k", 1ms), 2s) == "value:k");
}

task<void> test_when_all_any() {
    legacy_lib lib;
    auto got_a_b_nothing = co_await when_all(fetch(lib, "a", 5ms), fetch(lib, "b", 1ms), sleep_for(1ms));
    auto& [a, b, nothing] = got_a_b_nothing; // bound apart from the co_await: GCC 15 bug
    CHECK(a == "value:a" && b == "value:b");
    (void)nothing;

    // First failure is rethrown, the slow sibling is cancelled.
    auto t0 = std::chrono::steady_clock::now();
    bool threw = false;
    try {
        co_await when_all(fetch(lib, "missing", 1ms), sleep_for(10s));
    } catch (const std::system_error& e) {
        threw = e.code() == std::errc::no_such_file_or_directory;
    }
    CHECK(threw);
    CHECK(std::chrono::steady_clock::now() - t0 < 2s);

    auto r = co_await when_any(fetch(lib, "slow", 200ms), fetch(lib, "fast", 1ms));
    CHECK(r.index() == 1 && std::get<1>(r) == "value:fast");
}

task<void> test_completion_source() {
    completion_source<int> cs;
    std::thread([cs] {
        std::this_thread::sleep_for(2ms);
        cs.set_value(42);
    }).detach();
    auto got_x_y = co_await when_all(cs.wait(), cs.wait()); // many waiters
    auto& [x, y] = got_x_y; // bound apart from the co_await: GCC 15 bug
    CHECK(x == 42 && y == 42);
    CHECK(co_await cs.wait() == 42);                        // already ready
    CHECK(throws<std::logic_error>([&] { cs.set_value(1); }));

    completion_source<> never;
    bool expired = false;
    try {
        co_await with_timeout(never.wait(), 2ms);
    } catch (const timeout_error&) {
        expired = true;
    }
    CHECK(expired);

    completion_source<> err;
    err.set_error(std::make_exception_ptr(std::runtime_error("boom")));
    bool threw = false;
    try {
        co_await err.wait();
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);
}

task<void> test_task_scope() {
    task_scope group(co_await this_task::executor());
    std::atomic<int> done{0};
    for (int i = 0; i < 10; ++i)
        group.spawn([](std::atomic<int>& d, int i) -> task<void> {
            co_await sleep_for(std::chrono::milliseconds(i));
            ++d;
        }(done, i));
    co_await group.join();
    CHECK(done == 10);

    auto here = co_await task_scope::here(); // the same, on this task's executor
    here.spawn([](std::atomic<int>& d) -> task<void> {
        co_await sleep_for(1ms);
        ++d;
    }(done));
    co_await here.join();
    CHECK(done == 11 && here.active() == 0);

    task_scope failing(co_await this_task::executor());
    failing.spawn([]() -> task<int> { throw std::runtime_error("child"); co_return 0; }());
    failing.spawn(sleep_for(1ms));
    bool threw = false;
    try {
        co_await failing.join();
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);
}

// ---------------------------------------------------------------------------
// Own-task specifics.

task<int> one() { co_return 1; }

task<void> test_task_semantics() {
    // Symmetric transfer: a million synchronously-completing children must not
    // grow the stack.
    long sum = 0;
    for (int i = 0; i < 1'000'000; ++i)
        sum += co_await one();
    CHECK(sum == 1'000'000);

    // on to the executor we're already on is a plain inline await.
    CHECK(co_await run_on(co_await this_task::executor(), one()) == 1);

    // Lazy: nothing runs until awaited.
    bool ran = false;
    auto t = [](bool& r) -> task<void> { r = true; co_return; }(ran);
    CHECK(!ran);
    co_await std::move(t);
    CHECK(ran);

    // Cooperative cancellation through this_task::stop_token().
    auto r = co_await when_any(
        []() -> task<int> {
            auto stop = co_await this_task::stop_token();
            while (!stop.stop_requested())
                co_await sleep_for(1ms);
            co_return -1;
        }(),
        []() -> task<int> { co_await sleep_for(3ms); co_return 7; }());
    CHECK(r.index() == 1 && std::get<1>(r) == 7);

    // task_scope::stop() cancels all children.
    task_scope group(co_await this_task::executor());
    for (int i = 0; i < 5; ++i)
        group.spawn(sleep_for(10s));
    group.stop();
    bool stopped = false;
    try {
        co_await group.join();
    } catch (const cancelled_error&) {
        stopped = true;
    }
    CHECK(stopped);
}

// cancel_mode::wait: on timeout the hook runs, but the task only resumes when
// the operation actually reports back (safe for caller-owned buffers).
task<void> test_cancel_mode_wait() {
    struct op {
        std::function<void(std::error_code, int)> cb;
        std::atomic<bool> finished{false};
    } o;
    auto t0 = std::chrono::steady_clock::now();
    bool stopped = false;
    try {
        co_await with_timeout(adapt<void(std::error_code, int)>(
                                  [&](auto cb) {
                                      o.cb = cb;
                                      return [&] {
                                          std::thread([&] { // library acknowledges cancel later
                                              std::this_thread::sleep_for(20ms);
                                              o.finished = true;
                                              o.cb(std::make_error_code(std::errc::operation_canceled), 0);
                                          }).detach();
                                      };
                                  },
                                  cancel_mode::wait),
                              2ms);
    } catch (const timeout_error&) {
        stopped = true;
    }
    CHECK(stopped);
    CHECK(o.finished);                                         // waited for the real completion
    CHECK(std::chrono::steady_clock::now() - t0 >= 20ms);
}

// ---------------------------------------------------------------------------
// Plain standard co_await from a coroutine type that knows nothing about
// siesta: the task runs on global::executor(), the caller resumes there.

struct plain_coroutine {
    struct promise_type {
        plain_coroutine get_return_object() { return {}; }
        std::suspend_never initial_suspend() noexcept { return {}; }
        std::suspend_never final_suspend() noexcept { return {}; }
        void return_void() {}
        void unhandled_exception() { std::terminate(); }
    };
};

task<int> add_after_sleep(int a, int b) {
    co_await sleep_for(1ms);
    co_return a + b;
}
task<void> fails() {
    co_await sleep_for(1ms);
    throw std::runtime_error("from task");
}

plain_coroutine foreign_caller(std::promise<int>& out) {
    try {
        int v = co_await add_after_sleep(40, 2);
        v += co_await one();
        try {
            co_await fails();
        } catch (const std::runtime_error&) {
            v += 100;
        }
        out.set_value(v);
    } catch (...) {
        out.set_exception(std::current_exception());
    }
}

void test_foreign_await() {
    std::promise<int> p;
    auto f = p.get_future();
    foreign_caller(p);
    CHECK(f.wait_for(5s) == std::future_status::ready && f.get() == 143);
}

// Run on a pool; hop between executors; serialise with a strand.
void test_executors() {
    thread_pool pool(4);
    legacy_lib lib;

    CHECK(run(pool, fetch(lib, "pool")) == "value:pool");

    auto serial = make_strand(pool);
    int counter = 0; // unsynchronised on purpose: the strand serialises
    run(pool, [](executor serial, int& counter) -> task<void> {
        task_scope group(serial);
        for (int i = 0; i < 100; ++i)
            group.spawn([](int& c) -> task<void> {
                for (int k = 0; k < 100; ++k) {
                    ++c;
                    co_await sleep_for(0ms);
                }
            }(counter));
        co_await group.join();
    }(serial, counter));
    CHECK(counter == 100 * 100);

    // on: compute on the pool, come back to the caller's executor.
    event_loop io;
    std::thread::id loop_thread, pool_thread, after;
    // Note: coroutine lambdas take state as parameters, never as captures --
    // the closure is a temporary that dies before the lazy coroutine runs.
    spawn(io, [](executor pool, std::thread::id& lt, std::thread::id& pt, std::thread::id& af) -> task<void> {
        lt = std::this_thread::get_id();
        co_await run_on(pool, [](std::thread::id& pt) -> task<void> {
            pt = std::this_thread::get_id();
            co_return;
        }(pt));
        af = std::this_thread::get_id();
    }(pool.get_executor(), loop_thread, pool_thread, after));
    io.run();
    CHECK(loop_thread == after && pool_thread != loop_thread);

    std::atomic<bool> posted{false};
    post(pool, [&] { posted = true; });
    pool.join();
    CHECK(posted);
}

// Fire & forget: an escaped exception must not be silently lost.
void test_spawn_errors() {
    event_loop io;
    spawn(io, []() -> task<void> { throw std::runtime_error("lost?"); co_return; }());
    CHECK(throws<std::runtime_error>([&] { io.run(); }));

    event_loop loop2;
    std::exception_ptr seen;
    int value = 0;
    spawn(loop2, []() -> task<int> { co_return 5; }(), [&](std::exception_ptr e, int v) {
        seen = e;
        value = v;
    });
    loop2.run();
    CHECK(!seen && value == 5);
}

int main() {
    run(test_adapt());
    run(test_cancellation());
    run(test_when_all_any());
    run(test_completion_source());
    run(test_task_scope());
    run(test_task_semantics());
    run(test_cancel_mode_wait());
    test_executors();
    test_foreign_await();
    test_spawn_errors();

    if (failures) {
        std::fprintf(stderr, "%d failure(s)\n", failures);
        return EXIT_FAILURE;
    }
    std::puts("logical conformance: all tests passed");
}
