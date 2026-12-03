// siesta::blocking: blocking calls on the blocking pool. Backend-independent.

#include <siesta/siesta.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <thread>

using namespace siesta;
using namespace std::chrono_literals;
using clock_type = std::chrono::steady_clock;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c);                                 \
            std::abort();                                                                                              \
        }                                                                                                              \
    } while (0)

static task<void> basics(bool one_thread) {
    auto me = std::this_thread::get_id();
    std::thread::id ran_on;
    int v = co_await blocking([&] {
        ran_on = std::this_thread::get_id();
        return 41;
    });
    CHECK(v == 41);
    CHECK(ran_on != me);                          // on the pool
    CHECK(!one_thread || std::this_thread::get_id() == me); // and back on the loop
    co_await blocking([] {});                     // void
    std::string s = co_await blocking([] { return std::string(1000, 'x'); });
    CHECK(s.size() == 1000);

    bool caught = false;
    try {
        co_await blocking([]() -> int { throw std::runtime_error("boom"); });
    } catch (const std::runtime_error& e) {
        caught = std::string(e.what()) == "boom";
    }
    CHECK(caught);
}

// Calls run in parallel: 32 calls of 50 ms take about 50 ms, not 1.6 s.
static task<void> parallel_calls() {
    auto t0 = clock_type::now();
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    std::atomic<int> done{0};
    for (int i = 0; i < 32; ++i)
        group.spawn([](std::atomic<int>& done) -> task<void> {
            co_await blocking([] { std::this_thread::sleep_for(50ms); });
            ++done;
        }(done));
    co_await group.join();
    CHECK(done == 32);
    CHECK(clock_type::now() - t0 < 1s);
}

// A running call gets a stop request through its stop_token; the task
// resumes only when it returns.
static task<void> cooperative_stop() {
    std::atomic<bool> saw_stop{false}, returned{false};
    auto t0 = clock_type::now();
    bool timed_out = false;
    try {
        co_await with_timeout(blocking([&](std::stop_token st) {
                                  while (!st.stop_requested())
                                      std::this_thread::sleep_for(1ms);
                                  saw_stop = true;
                                  std::this_thread::sleep_for(20ms); // still finishing up
                                  returned = true;
                              }),
                              20ms);
    } catch (const timeout_error&) {
        timed_out = true;
    }
    CHECK(timed_out && saw_stop && returned); // resumed only after it returned
    CHECK(clock_type::now() - t0 < 2s);
}

// With every pool thread busy, a queued call that is cancelled never runs.
static task<void> queued_call_dropped(int threads) {
    std::atomic<bool> release{false};
    std::atomic<int> started{0};
    auto ex = co_await this_task::executor();
    task_scope busy(ex);
    for (int i = 0; i < threads; ++i)
        busy.spawn([](std::atomic<bool>& release, std::atomic<int>& started) -> task<void> {
            co_await blocking([&] {
                ++started;
                while (!release)
                    std::this_thread::sleep_for(1ms);
            });
        }(release, started));
    while (started < threads)
        co_await sleep_for(1ms);

    std::atomic<bool> ran{false};
    bool timed_out = false;
    auto t0 = clock_type::now();
    try {
        co_await with_timeout(blocking([&] { ran = true; }), 20ms);
    } catch (const timeout_error&) {
        timed_out = true;
    }
    CHECK(timed_out);
    CHECK(clock_type::now() - t0 < 1s); // didn't wait for a thread to free up
    release = true;
    co_await busy.join();
    co_await blocking([] {}); // the queue moves on
    CHECK(!ran);
}

int main() {
    constexpr int threads = 8;
    ::setenv("SIESTA_BLOCKING_THREADS", std::to_string(threads).c_str(), 1); // before the pool's first use

    run(basics(true));
    run(parallel_calls());   // more calls than threads: they queue, still ~4 rounds
    run(cooperative_stop());
    run(queued_call_dropped(threads));
    thread_pool pool(4);
    run(pool, basics(false));
    run(pool, cooperative_stop());
    run(pool, queued_call_dropped(threads));
    pool.join();
    CHECK(detail::blocking_pool::instance().threads() <= std::size_t(threads));
    std::puts("blocking: all tests passed");
}
