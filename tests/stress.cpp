// Randomised stress tests on a 16-thread pool. Logical layer only.
//
//   SIESTA_STRESS_SECONDS=30 ./siesta_stress_test  (default: 3 s, ctest)
//   SIESTA_STRESS_SEED=1234  ./siesta_stress_test  (reproduce a run)
//
// A watchdog aborts the process if a round hangs (lost wake-up / deadlock).
// Scenarios:
//   A. adapt vs cancellation races: random completion delay, random
//      timeout, callbacks that are dropped / called twice / called inline
//   B. random all trees with failures and executor hops, checked
//      against a synchronous oracle
//   C. channel + semaphore + mutex pipeline cancelled at a random moment:
//      no value lost or duplicated, no permit or lock leaked
//   D. channel send / try_send / recv / recv(timeout) / try_recv racing
//      with close(): exactly-once delivery, per-producer FIFO

#include <siesta/siesta.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <map>
#include <optional>
#include <mutex>
#include <random>
#include <string>
#include <thread>

using namespace siesta;
using namespace std::chrono_literals;
using clock_type = std::chrono::steady_clock;

static std::atomic<int> failures{0};
#define CHECK(expr)                                                                       \
    do {                                                                                  \
        if (!(expr)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #expr); \
            ++failures;                                                                   \
        }                                                                                 \
    } while (0)

static unsigned env_or(const char* name, unsigned dflt) {
    const char* v = std::getenv(name);
    return v ? static_cast<unsigned>(std::strtoul(v, nullptr, 10)) : dflt;
}

// A delayed-callback engine on its own threads: the "legacy library".
class timer_engine {
    std::mutex m_;
    std::condition_variable cv_;
    std::multimap<clock_type::time_point, std::function<void()>> q_;
    bool stop_ = false;
    std::vector<std::thread> threads_;

public:
    explicit timer_engine(int n) {
        for (int i = 0; i < n; ++i)
            threads_.emplace_back([this] {
                std::unique_lock lk(m_);
                for (;;) {
                    if (stop_ && q_.empty())
                        return;
                    if (q_.empty()) {
                        cv_.wait(lk);
                        continue;
                    }
                    auto due = q_.begin()->first;
                    if (clock_type::now() < due) {
                        cv_.wait_until(lk, due);
                        continue;
                    }
                    auto f = std::move(q_.begin()->second);
                    q_.erase(q_.begin());
                    lk.unlock();
                    f();
                    lk.lock();
                }
            });
    }
    ~timer_engine() {
        {
            std::lock_guard lk(m_);
            stop_ = true;
        }
        cv_.notify_all();
        for (auto& t : threads_)
            t.join();
    }
    void after(std::chrono::microseconds d, std::function<void()> f) {
        {
            std::lock_guard lk(m_);
            q_.emplace(clock_type::now() + d, std::move(f));
        }
        cv_.notify_all();
    }
};

// Totals over the whole run, printed at the end to show the races were hit.
static std::atomic<long> total_ok{0}, total_timeout{0}, total_abandoned{0}, total_hooks{0};
static std::atomic<long> total_trees_failed{0}, total_trees_ok{0};
static std::atomic<long> total_sent{0}, total_left{0};

// --- A. adapt vs cancellation ---------------------------------------------------------------

struct stats_a {
    std::atomic<long> ok{0}, timed_out{0}, abandoned{0}, hooks{0}, late_callbacks{0};
};

task<void> adapt_racer(timer_engine& engine, stats_a& st, unsigned seed, int iterations) {
    std::mt19937 rng(seed);
    for (int i = 0; i < iterations; ++i) {
        const int expected = static_cast<int>(rng());
        const auto lag = std::chrono::microseconds(rng() % 400);
        const auto limit = std::chrono::microseconds(rng() % 400);
        const unsigned mode = rng() % 20; // 0: drop, 1: twice, 2-3: inline, else delayed

        auto op = adapt<void(std::error_code, int)>([&](auto cb) {
            if (mode == 0)
                return std::function<void()>{}; // drop the callback
            if (mode == 2 || mode == 3) {
                cb(std::error_code{}, expected);
                return std::function<void()>{};
            }
            engine.after(lag, [cb, expected, mode, &st] {
                cb(std::error_code{}, expected);
                if (mode == 1)
                    cb(std::error_code{}, expected + 1); // must be ignored
                ++st.late_callbacks;
            });
            return std::function<void()>([&st] { ++st.hooks; });
        });

        auto r = co_await attempt(with_timeout(std::move(op), limit));
        if (r) {
            CHECK(*r == expected);
            ++st.ok;
        } else if (r.error() == std::errc::timed_out) {
            ++st.timed_out;
        } else if (r.error() == errc::abandoned) {
            CHECK(mode == 0);
            ++st.abandoned;
        } else {
            std::fprintf(stderr, "A: unexpected error %s\n", r.error().message().c_str());
            ++failures;
        }
    }
}

void scenario_a(thread_pool& pool, unsigned seed) {
    stats_a st;             // before the engine: its destructor runs the late callbacks, which count in st
    timer_engine engine(4);
    const int tasks = 64, iterations = 50;
    run(pool, [](timer_engine& e, stats_a& st, unsigned seed) -> task<void> {
        task_scope group(co_await this_task::executor());
        for (int t = 0; t < tasks; ++t)
            group.spawn(adapt_racer(e, st, seed + static_cast<unsigned>(t), iterations));
        co_await group.join();
    }(engine, st, seed));
    CHECK(st.ok + st.timed_out + st.abandoned == tasks * iterations);
    CHECK(st.hooks <= st.timed_out); // hooks only run for cancelled operations
    total_ok += st.ok;
    total_timeout += st.timed_out;
    total_abandoned += st.abandoned;
    total_hooks += st.hooks;
}

// --- B. all trees vs oracle -----------------------------------------------------------

// Deterministic tree: leaves either return a value or fail; all fails if
// any child fails. The oracle computes the same thing synchronously.
struct outcome {
    bool failed;
    long value;
};

outcome oracle(unsigned seed, int depth) {
    std::mt19937 rng(seed);
    if (depth == 0 || rng() % 3 == 0) {
        bool fail = rng() % 11 == 0;
        return {fail, fail ? 0 : static_cast<long>(rng() % 1000)};
    }
    unsigned n = 2 + rng() % 2;
    outcome acc{false, 0};
    for (unsigned i = 0; i < n; ++i) {
        auto c = oracle(rng(), depth - 1);
        acc.failed |= c.failed;
        acc.value += c.value;
    }
    return acc.failed ? outcome{true, 0} : acc;
}

task<long> tree(unsigned seed, int depth, executor other) {
    std::mt19937 rng(seed);
    if (depth == 0 || rng() % 3 == 0) {
        bool fail = rng() % 11 == 0;
        long v = fail ? 0 : static_cast<long>(rng() % 1000);
        if (rng() % 4 == 0)
            co_await sleep_for(std::chrono::microseconds(rng() % 200));
        if (fail)
            throw std::system_error(std::make_error_code(std::errc::io_error));
        co_return v;
    }
    unsigned n = 2 + rng() % 2;
    unsigned s1 = rng(), s2 = rng(), s3 = rng();
    bool hop = rng() % 5 == 0;
    if (n == 2) {
        auto got_a_b = co_await when_all(tree(s1, depth - 1, other),
                                        hop ? run_on(other, tree(s2, depth - 1, other)) : tree(s2, depth - 1, other));
        auto& [a, b] = got_a_b; // bound apart from the co_await: GCC 15 bug
        co_return a + b;
    }
    auto got_a_b_c = co_await when_all(tree(s1, depth - 1, other), tree(s2, depth - 1, other),
                                       hop ? run_on(other, tree(s3, depth - 1, other)) : tree(s3, depth - 1, other));
    auto& [a, b, c] = got_a_b_c; // bound apart from the co_await: GCC 15 bug
    co_return a + b + c;
}

void scenario_b(thread_pool& pool, unsigned seed) {
    const int trees = 200;
    std::atomic<int> checked{0};
    run(pool, [](unsigned seed, std::atomic<int>& checked) -> task<void> {
        auto ex = co_await this_task::executor();
        executor other = make_strand(ex); // hop target
        task_scope group(ex);
        for (int i = 0; i < trees; ++i)
            group.spawn([](unsigned s, executor other, std::atomic<int>& checked) -> task<void> {
                auto expect = oracle(s, 5);
                auto got = co_await attempt(tree(s, 5, other));
                if (expect.failed) {
                    CHECK(!got && got.error() == std::errc::io_error);
                    ++total_trees_failed;
                } else {
                    CHECK(got && *got == expect.value);
                    ++total_trees_ok;
                }
                ++checked;
            }(seed * 7919u + static_cast<unsigned>(i), other, checked));
        co_await group.join();
    }(seed, checked));
    CHECK(checked == trees);
}

// --- C. cancelled pipeline -----------------------------------------------------------------

struct pipeline_state {
    std::atomic<long> sent_n{0}, sent_sum{0}, recv_n{0}, recv_sum{0};
    std::atomic<int> inside{0}, violations{0};
    long protected_ops = 0; // guarded by the sync::mutex
};

task<void> producer(sync::channel<long>& ch, pipeline_state& st, long id, int n) {
    for (int i = 0; i < n; ++i) {
        long v = id * 1'000'000 + i;
        co_await ch.send(v);
        // No suspension between a successful send and the bookkeeping.
        ++st.sent_n;
        st.sent_sum += v;
    }
}

task<void> consumer(sync::channel<long>& ch, sync::semaphore& sem, sync::mutex& m, pipeline_state& st) {
    for (;;) {
        auto permit = co_await sem.acquire();
        auto v = co_await ch.recv();
        if (!v)
            co_return;
        ++st.recv_n; // recorded before the next suspension point
        st.recv_sum += *v;
        auto lock = co_await m.lock();
        struct occupancy { // RAII: cancellation below must not skip the decrement
            std::atomic<int>& n;
            ~occupancy() { --n; }
        } occ{st.inside};
        if (++st.inside != 1)
            ++st.violations;
        ++st.protected_ops;
        co_await sleep_for(0us); // hold the sync::mutex across a suspension (may be cancelled)
    } // occupancy ends before the lock is released (reverse declaration order)
}

void scenario_c(thread_pool& pool, unsigned seed) {
    std::mt19937 rng(seed);
    const std::size_t capacity = rng() % 9; // includes 0 = rendezvous
    const auto stop_after = std::chrono::microseconds(rng() % 3000);

    sync::channel<long> ch(capacity);
    sync::semaphore sem(3);
    sync::mutex m;
    pipeline_state st;

    run(pool, [](sync::channel<long>& ch, sync::semaphore& sem, sync::mutex& m, pipeline_state& st,
                       std::chrono::microseconds stop_after) -> task<void> {
        task_scope group(co_await this_task::executor());
        for (long p = 0; p < 4; ++p)
            group.spawn(producer(ch, st, p, 2000));
        for (int c = 0; c < 4; ++c)
            group.spawn(consumer(ch, sem, m, st));
        co_await sleep_for(stop_after);
        group.stop(); // cancel everything mid-flight
        try {
            co_await group.join();
        } catch (const cancelled_error&) {
        }
    }(ch, sem, m, st, stop_after));

    long left_n = 0, left_sum = 0;
    while (auto v = ch.try_recv()) {
        ++left_n;
        left_sum += *v;
    }
    CHECK(st.violations == 0);
    CHECK(st.sent_n == st.recv_n + left_n);       // nothing lost, nothing duplicated
    CHECK(st.sent_sum == st.recv_sum + left_sum);
    CHECK(sem.available() == 3);                   // no permit leaked
    CHECK(m.try_lock().has_value());               // no lock leaked
    total_sent += st.sent_n;
    total_left += left_n;
}

// --- D. channel: every kind of send / recv, racing with close() ---------------------------
//
// Values are (producer, index). Checked: every value whose send succeeded is
// received exactly once (none after a failed send); each consumer sees each
// producer's values in order (FIFO); everything ends (no lost wake-up).

static std::atomic<long> total_d_values{0}, total_d_rejected{0};

struct channel_state {
    std::atomic<long> sent_n{0}, sent_sum{0}, recv_n{0}, recv_sum{0}, rejected{0};
    std::atomic<int> order_violations{0};
};

task<void> d_producer(sync::channel<long>& ch, channel_state& st, long id, int n, unsigned seed) {
    std::mt19937 rng(seed);
    try {
        for (int i = 0; i < n; ++i) {
            long v = id * 1'000'000 + i;
            switch (rng() % 4) {
            case 0: { // try_send, falling back to send
                long w = v;
                if (!ch.try_send(w))
                    co_await ch.send(v);
                break;
            }
            case 1:
                if (rng() % 8 == 0)
                    co_await sleep_for(0us);
                [[fallthrough]];
            default:
                co_await ch.send(v);
            }
            ++st.sent_n;
            st.sent_sum += v;
        }
    } catch (const channel_closed_error&) {
        ++st.rejected;
    }
}

task<void> d_consumer(sync::channel<long>& ch, channel_state& st, unsigned seed) {
    std::mt19937 rng(seed);
    std::map<long, long> last; // producer -> last index seen
    for (;;) {
        std::optional<long> v;
        switch (rng() % 4) {
        case 0:
            v = ch.try_recv();
            if (!v)
                v = co_await ch.recv();
            break;
        case 1:
            try {
                v = co_await ch.recv(std::chrono::microseconds(rng() % 50));
            } catch (const timeout_error&) {
                continue;
            }
            break;
        default:
            v = co_await ch.recv();
        }
        if (!v)
            co_return; // closed and drained
        ++st.recv_n;
        st.recv_sum += *v;
        long producer = *v / 1'000'000, index = *v % 1'000'000;
        auto [it, fresh] = last.try_emplace(producer, index);
        if (!fresh) {
            if (index <= it->second)
                ++st.order_violations;
            it->second = index;
        }
    }
}

void scenario_d(thread_pool& pool, unsigned seed) {
    std::mt19937 rng(seed);
    static constexpr std::size_t capacities[] = {0, 1, 2, 3, 7, 64};
    const std::size_t capacity = capacities[rng() % 6];
    const int producers = 1 + rng() % 6, consumers = 1 + rng() % 6;
    const auto close_after = std::chrono::microseconds(rng() % 4000);

    sync::channel<long> ch(capacity);
    channel_state st;
    run(pool, [](sync::channel<long>& ch, channel_state& st, int producers, int consumers,
                 std::chrono::microseconds close_after, unsigned seed) -> task<void> {
        auto ex = co_await this_task::executor();
        task_scope senders(ex), receivers(ex);
        for (int c = 0; c < consumers; ++c)
            receivers.spawn(d_consumer(ch, st, seed * 31 + c));
        for (long p = 0; p < producers; ++p)
            senders.spawn(d_producer(ch, st, p, 3000, seed * 17 + static_cast<unsigned>(p)));
        co_await sleep_for(close_after);
        ch.close(); // races with sends in flight
        co_await senders.join();
        co_await receivers.join(); // they drain what is buffered, then see the close
    }(ch, st, producers, consumers, close_after, seed));

    CHECK(st.order_violations == 0);
    CHECK(st.sent_n == st.recv_n); // nothing lost (closed: receivers drained everything)
    CHECK(st.sent_sum == st.recv_sum);
    CHECK(!ch.try_recv());
    total_d_values += st.recv_n;
    total_d_rejected += st.rejected;
}

// --- driver --------------------------------------------------------------------------------

int main() {
    const unsigned seconds = env_or("SIESTA_STRESS_SECONDS", 3);
    const unsigned seed = env_or("SIESTA_STRESS_SEED", std::random_device{}());
    std::printf("stress: %u s, seed %u\n", seconds, seed);

    std::atomic<long> heartbeat{0};
    std::atomic<const char*> current{"start"};
    std::atomic<bool> done{false};
    std::thread watchdog([&] {
        long last = -1;
        auto last_change = clock_type::now();
        while (!done) {
            std::this_thread::sleep_for(100ms);
            long h = heartbeat;
            if (h != last) {
                last = h;
                last_change = clock_type::now();
            } else if (clock_type::now() - last_change > 30s) {
                std::fprintf(stderr, "stress: HANG in scenario %s (seed %u)\n", current.load(), seed);
                std::abort();
            }
        }
    });

    thread_pool pool(16);
    const auto end = clock_type::now() + std::chrono::seconds(seconds);
    unsigned round = 0;
    do {
        current = "A (adapt vs cancellation)";
        scenario_a(pool, seed + round);
        ++heartbeat;
        current = "B (all trees)";
        scenario_b(pool, seed + round);
        ++heartbeat;
        current = "C (cancelled pipeline)";
        scenario_c(pool, seed + round);
        ++heartbeat;
        current = "D (channel vs close)";
        scenario_d(pool, seed + round);
        ++heartbeat;
        ++round;
    } while (clock_type::now() < end && failures == 0);
    pool.join();
    done = true;
    watchdog.join();

    if (failures) {
        std::fprintf(stderr, "stress: %d failure(s) (seed %u, round %u)\n", failures.load(), seed, round);
        return EXIT_FAILURE;
    }
    std::printf("stress: %u rounds passed\n", round);
    std::printf("  A adapt:    %ld ok, %ld timed out (%ld cancel hooks), %ld abandoned\n", total_ok.load(),
                total_timeout.load(), total_hooks.load(), total_abandoned.load());
    std::printf("  B trees:    %ld ok, %ld failed as predicted\n", total_trees_ok.load(), total_trees_failed.load());
    std::printf("  C pipeline: %ld values sent before cancellation, %ld left buffered, none lost\n",
                total_sent.load(), total_left.load());
    std::printf("  D channel:  %ld values through, %ld sends rejected by close, none lost or reordered\n",
                total_d_values.load(), total_d_rejected.load());
}
