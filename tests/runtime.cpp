// The backend contract (backend.hpp), tested directly through siesta::backend.
// Backend-independent: runs against the native runtime and the Asio backend.

#include <siesta/siesta.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
using siesta::backend;
using clock_type = std::chrono::steady_clock;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c);                                 \
            std::abort();                                                                                              \
        }                                                                                                              \
    } while (0)

static void test_loop_order_and_end() {
    backend::event_loop loop;
    auto ex = loop.get_executor();
    std::vector<int> seen;
    for (int i = 0; i < 100; ++i)
        backend::post(ex, [&, i] {
            seen.push_back(i);
            if (i == 0)
                backend::post(ex, [&] { seen.push_back(1000); }); // goes after the 99 already queued
        });
    loop.run(); // returns: nothing left
    CHECK(seen.size() == 101);
    for (int i = 0; i < 100; ++i)
        CHECK(seen[i] == i);
    CHECK(seen[100] == 1000);

    // stopped after running out; restart() makes it usable again
    bool ran = false;
    backend::post(ex, [&] { ran = true; });
    loop.run();
    CHECK(!ran);
    loop.restart();
    loop.run();
    CHECK(ran);
}

static void test_loop_cross_thread_fifo() {
    backend::event_loop loop;
    auto ex = loop.get_executor();
    std::optional<backend::work_guard> guard(std::in_place, ex);
    constexpr int n = 200000;
    std::vector<int> seen;
    seen.reserve(n);
    std::thread producer([&] {
        for (int i = 0; i < n; ++i)
            backend::post(ex, [&, i] { seen.push_back(i); });
        backend::post(ex, [&] { guard.reset(); }); // released on the loop thread
    });
    loop.run();
    producer.join();
    CHECK(seen.size() == std::size_t(n));
    for (int i = 0; i < n; ++i)
        CHECK(seen[i] == i);
}

static void test_loop_exception_and_guard() {
    backend::event_loop loop;
    auto ex = loop.get_executor();
    int after = 0;
    backend::post(ex, [] { throw std::runtime_error("boom"); });
    backend::post(ex, [&] { ++after; });
    bool caught = false;
    try {
        loop.run();
    } catch (const std::runtime_error&) {
        caught = true;
    }
    CHECK(caught);
    CHECK(after == 0);
    loop.run(); // the rest still runs
    CHECK(after == 1);

    // a guard released from another thread ends run()
    loop.restart();
    std::optional<backend::work_guard> g(std::in_place, ex);
    std::thread t([&] {
        std::this_thread::sleep_for(20ms);
        g.reset();
    });
    auto t0 = clock_type::now();
    loop.run();
    CHECK(clock_type::now() - t0 >= 15ms);
    t.join();
}

template <class Ctx>
static void test_timers(Ctx& ctx) {
    constexpr bool pooled = std::is_same_v<Ctx, backend::thread_pool>;
    auto ex = ctx.get_executor();
    std::atomic<int> order{0};
    std::atomic<int> got[4] = {-1, -1, -1, -1};
    std::atomic<int> cancelled_result{-1}, late_cancel{-1};
    auto now = clock_type::now();
    // added out of order; fire in deadline order
    auto h3 = backend::wait_until(ex, now + 30ms, [&](bool f) { got[3] = f ? order++ : -2; });
    auto h1 = backend::wait_until(ex, now + 10ms, [&](bool f) { got[1] = f ? order++ : -2; });
    auto h2 = backend::wait_until(ex, now + 20ms, [&](bool f) { got[2] = f ? order++ : -2; });
    auto h0 = backend::wait_until(ex, now - 1ms, [&](bool f) { got[0] = f ? order++ : -2; }); // already due
    auto hc = backend::wait_until(ex, now + 10s, [&](bool f) { cancelled_result = f; });
    auto hl = backend::wait_until(ex, now + 5ms, [&](bool f) { late_cancel = f; });
    std::thread canceller([hc] {
        std::this_thread::sleep_for(2ms);
        hc.cancel();
        hc.cancel(); // twice: no effect
    });
    if constexpr (!pooled) {
        ctx.run(); // returns once all six completed (pending timers are work)
    } else {
        while (got[3] == -1)
            std::this_thread::sleep_for(1ms);
        while (cancelled_result == -1 || late_cancel == -1)
            std::this_thread::sleep_for(1ms);
    }
    canceller.join();
    hl.cancel(); // after it fired: no effect
    CHECK(got[0] == 0 && got[1] == 1 && got[2] == 2 && got[3] == 3);
    CHECK(cancelled_result == 0);
    CHECK(late_cancel == 1);
    auto elapsed = clock_type::now() - now;
    CHECK(elapsed >= 30ms && elapsed < 5s); // the cancelled 10 s timer did not hold things up
}

static void test_pool() {
    constexpr int outside = 100000;
    std::atomic<long> count{0};
    {
        backend::thread_pool pool(8);
        auto ex = pool.get_executor();
        for (int i = 0; i < outside; ++i)
            backend::post(ex, [&] { count.fetch_add(1, std::memory_order_relaxed); });
        // fan-out from inside: a binary tree of posts, 2^17 leaves
        struct fan {
            static void go(const backend::executor& ex, int depth, std::atomic<long>& c) {
                if (depth == 0) {
                    c.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
                backend::post(ex, [ex, depth, &c] { go(ex, depth - 1, c); });
                backend::post(ex, [ex, depth, &c] { go(ex, depth - 1, c); });
            }
        };
        backend::post(ex, [ex, &count] { fan::go(ex, 17, count); });
        pool.join(); // waits for all of it
        CHECK(count == outside + (1 << 17));
    }

    // work spreads: 8 tasks that each block 50 ms take ~50 ms, not 400
    {
        backend::thread_pool pool(8);
        auto ex = pool.get_executor();
        auto t0 = clock_type::now();
        backend::post(ex, [ex] {
            for (int i = 0; i < 8; ++i)
                backend::post(ex, [] { std::this_thread::sleep_for(50ms); });
        });
        pool.join();
        CHECK(clock_type::now() - t0 < 300ms);
    }

    // a guard keeps join() waiting
    {
        backend::thread_pool pool(2);
        std::atomic<bool> released{false};
        auto g = std::make_unique<backend::work_guard>(pool.get_executor());
        std::thread t([&] {
            std::this_thread::sleep_for(30ms);
            released = true;
            g.reset();
        });
        pool.join();
        CHECK(released);
        t.join();
    }
}

static void test_strand() {
    backend::thread_pool pool(8);
    auto s = backend::make_strand(pool.get_executor());
    long plain = 0; // not atomic: the strand serialises
    std::atomic<int> inside{0};
    bool overlap = false;
    std::vector<int> order;
    std::vector<std::thread> producers;
    for (int p = 0; p < 4; ++p)
        producers.emplace_back([&, p] {
            for (int i = 0; i < 25000; ++i)
                backend::post(s, [&, p, i] {
                    if (inside.fetch_add(1) != 0)
                        overlap = true;
                    ++plain;
                    if (p == 0)
                        order.push_back(i);
                    inside.fetch_sub(1);
                });
        });
    for (auto& t : producers)
        t.join();
    pool.join();
    CHECK(!overlap);
    CHECK(plain == 100000);
    CHECK(order.size() == 25000);
    for (int i = 0; i < 25000; ++i)
        CHECK(order[i] == i); // FIFO per producer
}

static void test_nested_and_lifetimes() {
    // a private loop run inside a pool worker (what siesta::run does)
    backend::thread_pool pool(2);
    std::atomic<int> v{0};
    backend::post(pool.get_executor(), [&] { v = siesta::run([]() -> siesta::task<int> { co_return 7; }()); });
    pool.join();
    CHECK(v == 7);

    // an executor copy outliving its loop is harmless to destroy
    std::optional<backend::executor> late;
    {
        backend::event_loop loop;
        late.emplace(loop.get_executor());
    }
    late.reset();

    // a strand executor keeps the strand alive after the loop has run it
    backend::event_loop loop;
    std::optional<backend::executor> s(backend::make_strand(loop.get_executor()));
    int hits = 0;
    for (int i = 0; i < 10; ++i)
        backend::post(*s, [&] { ++hits; });
    s.reset(); // last handle gone while work is queued
    loop.run();
    CHECK(hits == 10);
}

static void test_tasks_on_pool_timers() {
    // sleep_for on a pool, with many concurrent sleepers and timeouts
    backend::thread_pool pool(4);
    std::atomic<int> woke{0}, timed_out{0};
    siesta::run(pool, [](std::atomic<int>& woke, std::atomic<int>& timed_out) -> siesta::task<void> {
        siesta::task_scope scope(co_await siesta::this_task::executor());
        for (int i = 0; i < 1000; ++i)
            scope.spawn([](int i, std::atomic<int>& w, std::atomic<int>& t) -> siesta::task<void> {
                co_await siesta::sleep_for(std::chrono::microseconds(i * 7 % 3000));
                ++w;
                try {
                    co_await siesta::with_timeout(siesta::sleep_for(1s), std::chrono::microseconds(500 + i % 500));
                } catch (const siesta::timeout_error&) {
                    ++t;
                }
            }(i, woke, timed_out));
        co_await scope.join();
    }(woke, timed_out));
    pool.join();
    CHECK(woke == 1000);
    CHECK(timed_out == 1000);
}

// The last unit of work is released on another thread while run() may
// return at any moment, and the context is destroyed right after: the
// releasing thread must be done with it by then (ASan / TSan check this).
// Native runtime only: Asio's io_context has this race itself (its
// work_finished() locks the scheduler after the count reached zero).
static void test_destroy_right_after_foreign_finish() {
#if !defined(SIESTA_ASIO_BACKEND)
    for (int i = 0; i < 3000; ++i) {
        std::thread t;
        {
            backend::event_loop loop;
            auto guard = std::make_unique<backend::work_guard>(loop.get_executor());
            t = std::thread([g = std::move(guard)]() mutable { g.reset(); });
            loop.run();
        } // destroyed here, possibly while t is still inside work_finished()
        t.join();
    }
    for (int i = 0; i < 300; ++i) {
        std::thread t;
        {
            backend::thread_pool pool(2);
            auto guard = std::make_unique<backend::work_guard>(pool.get_executor());
            t = std::thread([g = std::move(guard)]() mutable { g.reset(); });
            pool.join();
        }
        t.join();
    }
#endif
}

int main() {
    test_loop_order_and_end();
    test_loop_cross_thread_fifo();
    test_loop_exception_and_guard();
    {
        backend::event_loop loop;
        test_timers(loop);
    }
    {
        backend::thread_pool pool(4);
        test_timers(pool);
        pool.join();
    }
    test_pool();
    test_strand();
    test_nested_and_lifetimes();
    test_tasks_on_pool_timers();
    test_destroy_right_after_foreign_finish();
    std::puts("runtime: all tests passed");
}
