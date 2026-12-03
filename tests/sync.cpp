// Sync primitives under real parallelism (thread pool). Logical layer only:
// no backend names, so it is part of the conformance suite.

#include <siesta/siesta.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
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

struct counters {
    std::atomic<int> inside{0};
    std::atomic<int> max_inside{0};
    std::atomic<int> violations{0};
    long plain = 0; // deliberately non-atomic: protected by the primitive

    void enter(int limit) {
        int now = ++inside;
        int seen = max_inside.load();
        while (now > seen && !max_inside.compare_exchange_weak(seen, now)) {
        }
        if (now > limit)
            ++violations;
    }
    void leave() { --inside; }
};

// --- sync::mutex ---------------------------------------------------------------

task<void> mutex_worker(sync::mutex& m, counters& c) {
    for (int i = 0; i < 200; ++i) {
        auto lock = co_await m.lock();
        c.enter(1);
        ++c.plain;
        co_await sleep_for(0ms); // holding an sync::mutex across co_await is fine
        ++c.plain;
        c.leave();
    }
}

task<void> test_mutex() {
    sync::mutex m;
    counters c;
    task_scope group(co_await this_task::executor());
    for (int i = 0; i < 16; ++i)
        group.spawn(mutex_worker(m, c));
    co_await group.join();
    CHECK(c.violations == 0);
    CHECK(c.plain == 16 * 200 * 2);
    CHECK(m.try_lock().has_value());
}

// Timeouts and cancellations racing with lock hand-off must never lose the
// lock: afterwards the mutex is free and the count adds up.
task<void> mutex_racer(sync::mutex& m, counters& c, std::atomic<int>& timeouts, bool use_with_timeout) {
    for (int i = 0; i < 300; ++i) {
        try {
            auto lock = use_with_timeout ? co_await with_timeout(m.lock(), 50us) : co_await m.lock(50us);
            c.enter(1);
            ++c.plain;
            c.leave();
        } catch (const timeout_error&) {
            ++timeouts;
        }
    }
}

task<void> test_mutex_timeout_races() {
    sync::mutex m;
    counters c;
    std::atomic<int> timeouts{0};
    task_scope group(co_await this_task::executor());
    for (int i = 0; i < 16; ++i)
        group.spawn(mutex_racer(m, c, timeouts, i % 2 == 0));
    co_await group.join();
    CHECK(c.violations == 0);
    CHECK(c.plain + timeouts == 16 * 300);
    CHECK(m.try_lock().has_value()); // nothing leaked
}

// --- sync::semaphore -----------------------------------------------------------

task<void> sem_worker(sync::semaphore& s, counters& c) {
    for (int i = 0; i < 20; ++i) {
        auto permit = co_await s.acquire();
        c.enter(3);
        co_await sleep_for(0ms);
        c.leave();
    }
}

task<void> test_semaphore() {
    sync::semaphore s(3);
    counters c;
    task_scope group(co_await this_task::executor());
    for (int i = 0; i < 20; ++i)
        group.spawn(sem_worker(s, c));
    co_await group.join();
    CHECK(c.violations == 0);
    CHECK(c.max_inside >= 2);
    CHECK(s.available() == 3);

    // Signalling use: release without acquire, detach to consume.
    sync::semaphore sig(0);
    bool expired = false;
    try {
        auto p = co_await sig.acquire(2ms);
        (void)p;
    } catch (const timeout_error&) {
        expired = true;
    }
    CHECK(expired);
    sig.release();
    (co_await sig.acquire()).detach();
    CHECK(sig.available() == 0);
}

// --- sync::event ---------------------------------------------------------------

task<void> test_event() {
    sync::event ev;
    std::atomic<int> woken{0};
    task_scope group(co_await this_task::executor());
    for (int i = 0; i < 10; ++i)
        group.spawn([](sync::event& e, std::atomic<int>& w) -> task<void> {
            co_await e.wait();
            ++w;
        }(ev, woken));
    co_await sleep_for(2ms);
    CHECK(woken == 0);
    ev.set();
    co_await group.join();
    CHECK(woken == 10);
    co_await ev.wait(); // already set: immediate
    ev.reset();
    CHECK(!(co_await ev.wait(2ms)));
}

// --- channel -------------------------------------------------------------------

task<void> producer(sync::channel<int>& ch, int from, int n) {
    for (int i = 0; i < n; ++i)
        co_await ch.send(from + i);
}
task<void> consumer(sync::channel<int>& ch, std::atomic<long>& sum, std::atomic<int>& count) {
    while (auto v = co_await ch.recv()) {
        sum += *v;
        ++count;
    }
}

task<void> test_channel(std::size_t capacity) {
    sync::channel<int> ch(capacity);
    std::atomic<long> sum{0};
    std::atomic<int> count{0};
    auto ex = co_await this_task::executor();
    task_scope consumers(ex);
    for (int i = 0; i < 4; ++i)
        consumers.spawn(consumer(ch, sum, count));
    task_scope producers(ex);
    for (int p = 0; p < 4; ++p)
        producers.spawn(producer(ch, p * 1000, 500));
    co_await producers.join();
    ch.close();
    co_await consumers.join();
    long expected = 0;
    for (int p = 0; p < 4; ++p)
        for (int i = 0; i < 500; ++i)
            expected += p * 1000 + i;
    CHECK(count == 2000);
    CHECK(sum == expected);

    bool threw = false;
    try {
        co_await ch.send(1);
    } catch (const channel_closed_error&) {
        threw = true;
    }
    CHECK(threw);
}

task<void> test_channel_edges() {
    // Close drains the buffer before reporting end-of-stream.
    sync::channel<std::string> ch(4);
    co_await ch.send("a");
    co_await ch.send("b");
    ch.close();
    CHECK(*co_await ch.recv() == "a");
    CHECK(*co_await ch.recv() == "b");
    CHECK(!(co_await ch.recv()).has_value());

    // recv(d) times out without losing a later value.
    sync::channel<int> c2(1);
    bool expired = false;
    try {
        co_await c2.recv(2ms);
    } catch (const timeout_error&) {
        expired = true;
    }
    CHECK(expired);
    int v = 7;
    CHECK(c2.try_send(v));
    CHECK(c2.try_recv() == 7);

    // A blocked sender on a full channel is released by close().
    sync::channel<int> c3(0);
    {
        bool threw = false;
        auto ex = co_await this_task::executor();
        completion_source<bool> result;
        spawn(ex, [](sync::channel<int>& c, completion_source<bool> r) -> task<void> {
            try {
                co_await c.send(1);
                r.set_value(false);
            } catch (const channel_closed_error&) {
                r.set_value(true);
            }
        }(c3, result));
        co_await sleep_for(2ms);
        c3.close();
        threw = co_await result.wait();
        CHECK(threw);
    }

    // Move-only payloads.
    sync::channel<std::unique_ptr<int>> c4(1);
    co_await c4.send(std::make_unique<int>(5));
    auto p = co_await c4.recv();
    CHECK(p && *p && **p == 5);
}

int main() {
    thread_pool pool(8);
    run(pool, test_mutex());
    run(pool, test_mutex_timeout_races());
    run(pool, test_semaphore());
    run(pool, test_event());
    run(pool, test_channel(0));
    run(pool, test_channel(16));
    run(pool, test_channel_edges());
    pool.join();

    if (failures) {
        std::fprintf(stderr, "%d failure(s)\n", failures);
        return EXIT_FAILURE;
    }
    std::puts("sync primitives: all tests passed");
}
