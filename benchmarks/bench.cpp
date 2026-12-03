// siesta micro-benchmarks. Build in Release:
//   cmake -S . -B build-release -G Ninja -DCMAKE_BUILD_TYPE=Release
//   cmake --build build-release --target siesta_bench
//   ./build-release/siesta_bench            (SIESTA_BENCH_SCALE=10 for longer runs)
//
// Each benchmark runs 5 times; the best run is reported (least noise).
// Baselines with raw Asio / std are included where one exists (Asio ones
// only when built with Boost: SIESTA_BENCH_ASIO_BASELINES). Build with
// -DSIESTA_ASIO_BACKEND=ON to measure siesta on the Asio backend instead of its
// own runtime.

#include <siesta/siesta.hpp>

#ifdef SIESTA_BENCH_ASIO_BASELINES
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/as_tuple.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>
#endif

#if __has_include(<sys/socket.h>)
#include <siesta/net.hpp>
#define SIESTA_BENCH_NET 1
#endif

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <functional>
#include <future>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using namespace siesta;
#ifdef SIESTA_BENCH_ASIO_BASELINES
namespace bnet = boost::asio;
#endif
using clock_type = std::chrono::steady_clock;

static std::size_t scale() {
    if (const char* s = std::getenv("SIESTA_BENCH_SCALE"))
        return std::max(1, std::atoi(s));
    return 1;
}

// f(n) performs n operations. Reports ns/op and ops/s of the best of 5 runs.
template <class F>
void bench(const char* group, const char* name, std::size_t n, F&& f) {
    n *= scale();
    double best = 1e300;
    for (int rep = 0; rep < 5; ++rep) {
        auto t0 = clock_type::now();
        f(n);
        double s = std::chrono::duration<double>(clock_type::now() - t0).count();
        best = std::min(best, s);
    }
    double ns = best * 1e9 / static_cast<double>(n);
    std::printf("%-12s %-46s %10.1f ns/op %12.0f ops/s\n", group, name, ns, 1e9 / ns);
}

// --- helpers -------------------------------------------------------------------------------

task<int> one() { co_return 1; }
#ifdef SIESTA_BENCH_ASIO_BASELINES
bnet::awaitable<int> asio_one() { co_return 1; }
#endif

// A "legacy" engine thread that invokes queued callbacks (a cross-thread completion).
class callback_thread {
    std::mutex m_;
    std::condition_variable cv_;
    std::deque<std::function<void()>> q_;
    bool stop_ = false;
    std::thread t_{[this] {
        for (;;) {
            std::function<void()> f;
            {
                std::unique_lock lk(m_);
                cv_.wait(lk, [&] { return stop_ || !q_.empty(); });
                if (q_.empty())
                    return;
                f = std::move(q_.front());
                q_.pop_front();
            }
            f();
        }
    }};

public:
    ~callback_thread() {
        {
            std::lock_guard lk(m_);
            stop_ = true;
        }
        cv_.notify_one();
        t_.join();
    }
    void submit(std::function<void()> f) {
        {
            std::lock_guard lk(m_);
            q_.push_back(std::move(f));
        }
        cv_.notify_one();
    }
};

// --- tasks ---------------------------------------------------------------------------------

void bench_tasks() {
    bench("runtime", "post + run (plain functions)", 1'000'000, [](std::size_t n) {
        event_loop loop;
        std::size_t count = 0;
        for (std::size_t i = 0; i < n; ++i)
            post(loop, [&] { ++count; });
        loop.run();
    });

#ifdef SIESTA_BENCH_ASIO_BASELINES
    bench("baseline", "asio::post + run (no coroutine)", 1'000'000, [](std::size_t n) {
        bnet::io_context ctx;
        std::size_t count = 0;
        for (std::size_t i = 0; i < n; ++i)
            bnet::post(ctx, [&] { ++count; });
        ctx.run();
    });
#endif

    bench("task", "co_await child task (sync completion)", 5'000'000, [](std::size_t n) {
        run([](std::size_t n) -> task<void> {
            long s = 0;
            for (std::size_t i = 0; i < n; ++i)
                s += co_await one();
            if (s < 0)
                std::abort();
        }(n));
    });

#ifdef SIESTA_BENCH_ASIO_BASELINES
    bench("baseline", "co_await asio::awaitable child", 5'000'000, [](std::size_t n) {
        bnet::io_context ctx;
        bnet::co_spawn(
            ctx,
            [](std::size_t n) -> bnet::awaitable<void> {
                long s = 0;
                for (std::size_t i = 0; i < n; ++i)
                    s += co_await asio_one();
                if (s < 0)
                    std::abort();
            }(n),
            bnet::detached);
        ctx.run();
    });
#endif

    bench("task", "spawn task on loop", 1'000'000, [](std::size_t n) {
        event_loop io;
        for (std::size_t i = 0; i < n; ++i)
            spawn(io, one(), [](std::exception_ptr, int) {});
        io.run();
    });

#ifdef SIESTA_BENCH_ASIO_BASELINES
    bench("baseline", "co_spawn asio::awaitable on io_context", 1'000'000, [](std::size_t n) {
        bnet::io_context ctx;
        for (std::size_t i = 0; i < n; ++i)
            bnet::co_spawn(ctx, asio_one(), bnet::detached);
        ctx.run();
    });
#endif

    bench("task", "when_all(2 sync children)", 500'000, [](std::size_t n) {
        run([](std::size_t n) -> task<void> {
            for (std::size_t i = 0; i < n; ++i)
                co_await when_all(one(), one());
        }(n));
    });

    bench("task", "sleep_for(0) (timer round trip)", 500'000, [](std::size_t n) {
        run([](std::size_t n) -> task<void> {
            for (std::size_t i = 0; i < n; ++i)
                co_await sleep_for(std::chrono::nanoseconds(0));
        }(n));
    });

    bench("task", "with_timeout(child, 1s)", 500'000, [](std::size_t n) {
        run([](std::size_t n) -> task<void> {
            for (std::size_t i = 0; i < n; ++i)
                co_await with_timeout(one(), std::chrono::seconds(1));
        }(n));
    });

    bench("task", "run_on(pool) round trip from loop", 100'000, [](std::size_t n) {
        thread_pool pool(1);
        run([](std::size_t n, executor pool) -> task<void> {
            for (std::size_t i = 0; i < n; ++i)
                co_await run_on(pool, one());
        }(n, pool.get_executor()));
        pool.join();
    });
}

// --- thread pool -----------------------------------------------------------------------------

void bench_pool() {
    bench("pool", "1M posts from one outside thread, 8 threads", 1'000'000, [](std::size_t n) {
        thread_pool pool(8);
        std::atomic<long> c{0};
        auto ex = pool.get_executor();
        for (std::size_t i = 0; i < n; ++i)
            post(ex, [&] { c.fetch_add(1, std::memory_order_relaxed); });
        pool.join();
    });

    bench("pool", "fan-out tree of posts from inside, 8 threads", std::size_t(1) << 20, [](std::size_t n) {
        thread_pool pool(8);
        std::atomic<long> c{0};
        auto ex = pool.get_executor();
        struct fan {
            static void go(executor ex, int d, std::atomic<long>& c) {
                if (d == 0) {
                    c.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
                post(ex, [ex, d, &c] { go(ex, d - 1, c); });
                post(ex, [ex, d, &c] { go(ex, d - 1, c); });
            }
        };
        int depth = 0;
        while ((std::size_t(1) << depth) < n)
            ++depth;
        post(ex, [ex, depth, &c] { fan::go(ex, depth, c); });
        pool.join();
    });

    bench("pool", "strand: 4 posting threads, 8 pool threads", 400'000, [](std::size_t n) {
        thread_pool pool(8);
        auto s = make_strand(pool);
        long c = 0;
        std::vector<std::thread> posters;
        for (int p = 0; p < 4; ++p)
            posters.emplace_back([&] {
                for (std::size_t i = 0; i < n / 4; ++i)
                    post(s, [&] { ++c; });
            });
        for (auto& t : posters)
            t.join();
        pool.join();
    });

    bench("pool", "64 tasks x sleep_for(0), 8 threads", 200'000, [](std::size_t n) {
        thread_pool pool(8);
        run(pool, [](std::size_t n) -> task<void> {
            task_scope g(co_await this_task::executor());
            for (int t = 0; t < 64; ++t)
                g.spawn([](std::size_t per) -> task<void> {
                    for (std::size_t i = 0; i < per; ++i)
                        co_await sleep_for(std::chrono::nanoseconds(0));
                }(n / 64));
            co_await g.join();
        }(n));
        pool.join();
    });
}

// --- adapt ---------------------------------------------------------------------------------

void bench_adapt() {
    bench("adapt", "callback completes inline", 2'000'000, [](std::size_t n) {
        run([](std::size_t n) -> task<void> {
            for (std::size_t i = 0; i < n; ++i)
                co_await adapt<void(int)>([](auto cb) { cb(1); });
        }(n));
    });

    bench("adapt", "callback from another thread (round trip)", 200'000, [](std::size_t n) {
        callback_thread engine;
        run([](std::size_t n, callback_thread& engine) -> task<void> {
            for (std::size_t i = 0; i < n; ++i)
                co_await adapt<void(int)>([&](auto cb) { engine.submit([cb] { cb(1); }); });
        }(n, engine));
    });

    bench("baseline", "same round trip, std::promise/future", 200'000, [](std::size_t n) {
        callback_thread engine;
        for (std::size_t i = 0; i < n; ++i) {
            std::promise<int> p;
            auto f = p.get_future();
            engine.submit([&p] { p.set_value(1); });
            f.get();
        }
    });

    bench("result", "attempt(child task)", 2'000'000, [](std::size_t n) {
        run([](std::size_t n) -> task<void> {
            for (std::size_t i = 0; i < n; ++i)
                (void)co_await attempt(one());
        }(n));
    });
}

// --- sync primitives -----------------------------------------------------------------------

void bench_sync() {
    bench("sync", "sync::mutex lock/unlock, uncontended", 2'000'000, [](std::size_t n) {
        run([](std::size_t n) -> task<void> {
            sync::mutex m;
            for (std::size_t i = 0; i < n; ++i)
                auto g = co_await m.lock();
        }(n));
    });

    bench("baseline", "std::mutex lock/unlock, uncontended", 20'000'000, [](std::size_t n) {
        std::mutex m;
        long x = 0;
        for (std::size_t i = 0; i < n; ++i) {
            std::lock_guard g(m);
            ++x;
        }
        if (x < 0)
            std::abort();
    });

    for (unsigned threads : {1u, 2u, 8u}) {
        std::string name = "sync::mutex, 64 tasks contending, " + std::to_string(threads) + " threads";
        bench("sync", name.c_str(), 200'000, [threads](std::size_t n) {
            thread_pool pool(threads);
            sync::mutex m;
            long counter = 0;
            run(pool, [](std::size_t n, sync::mutex& m, long& counter) -> task<void> {
                task_scope group(co_await this_task::executor());
                const std::size_t per = n / 64;
                for (int t = 0; t < 64; ++t)
                    group.spawn([](std::size_t per, sync::mutex& m, long& c) -> task<void> {
                        for (std::size_t i = 0; i < per; ++i) {
                            auto g = co_await m.lock();
                            ++c;
                        }
                    }(per, m, counter));
                co_await group.join();
            }(n, m, counter));
            pool.join();
        });
    }

    bench("sync", "sync::semaphore acquire/release, uncontended", 2'000'000, [](std::size_t n) {
        run([](std::size_t n) -> task<void> {
            sync::semaphore s(1);
            for (std::size_t i = 0; i < n; ++i)
                auto p = co_await s.acquire();
        }(n));
    });

    for (std::size_t cap : {std::size_t(0), std::size_t(1024)}) {
        std::string name = "channel ping (1 producer, 1 consumer), cap " + std::to_string(cap);
        bench("channel", name.c_str(), 500'000, [cap](std::size_t n) {
            run([](std::size_t n, std::size_t cap) -> task<void> {
                sync::channel<int> ch(cap);
                auto ex = co_await this_task::executor();
                task_scope group(ex);
                group.spawn([](sync::channel<int>& ch, std::size_t n) -> task<void> {
                    for (std::size_t i = 0; i < n; ++i)
                        co_await ch.send(static_cast<int>(i));
                    ch.close();
                }(ch, n));
                long sum = 0;
                while (auto v = co_await ch.recv())
                    sum += *v;
                co_await group.join();
                if (sum < 0)
                    std::abort();
            }(n, cap));
        });
    }

    bench("channel", "4 producers x 4 consumers, cap 256, 8 threads", 1'000'000, [](std::size_t n) {
        thread_pool pool(8);
        run(pool, [](std::size_t n) -> task<void> {
            sync::channel<int> ch(256);
            auto ex = co_await this_task::executor();
            task_scope consumers(ex), producers(ex);
            std::atomic<long> sum{0};
            for (int c = 0; c < 4; ++c)
                consumers.spawn([](sync::channel<int>& ch, std::atomic<long>& sum) -> task<void> {
                    while (auto v = co_await ch.recv())
                        sum += *v;
                }(ch, sum));
            for (int p = 0; p < 4; ++p)
                producers.spawn([](sync::channel<int>& ch, std::size_t per) -> task<void> {
                    for (std::size_t i = 0; i < per; ++i)
                        co_await ch.send(1);
                }(ch, n / 4));
            co_await producers.join();
            ch.close();
            co_await consumers.join();
        }(n));
        pool.join();
    });
}

#ifdef SIESTA_BENCH_NET
// --- sockets -------------------------------------------------------------------------------

static task<void> net_echo(siesta::net::tcp_stream s) {
    char buf[64];
    for (;;) {
        std::size_t n = co_await s.read_some(std::span<char>(buf));
        if (n == 0)
            co_return;
        co_await s.write(std::string_view(buf, n));
    }
}

// `conns` connections, each doing n / conns 64-byte round trips.
static task<void> net_pingpong(std::size_t n, int conns) {
    siesta::net::tcp_listener l(siesta::net::endpoint::loopback(), 1024);
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn([](siesta::net::tcp_listener& l, int conns) -> task<void> {
        auto ex = co_await this_task::executor();
        task_scope servers(ex);
        for (int i = 0; i < conns; ++i)
            servers.spawn(net_echo(co_await l.accept()));
        co_await servers.join();
    }(l, conns));
    for (int i = 0; i < conns; ++i)
        group.spawn([](siesta::net::endpoint ep, std::size_t rounds) -> task<void> {
            auto c = co_await siesta::net::tcp_stream::connect(ep);
            c.set_no_delay();
            char msg[64] = {};
            for (std::size_t r = 0; r < rounds; ++r) {
                co_await c.write(std::string_view(msg, sizeof msg));
                co_await c.read(std::span<char>(msg));
            }
            c.shutdown_send();
        }(l.local_endpoint(), n / conns));
    co_await group.join();
}

#ifdef SIESTA_BENCH_ASIO_BASELINES
static boost::asio::awaitable<void> asio_pingpong(std::size_t n) {
    using boost::asio::ip::tcp;
    auto ex = co_await boost::asio::this_coro::executor;
    tcp::acceptor acc(ex, {boost::asio::ip::address_v4::loopback(), 0});
    boost::asio::co_spawn(
        ex,
        [](tcp::acceptor& acc) -> boost::asio::awaitable<void> {
            auto s = co_await acc.async_accept(boost::asio::use_awaitable);
            char buf[64];
            for (;;) {
                auto got_ec_k = co_await s.async_read_some(boost::asio::buffer(buf),
                                                          boost::asio::as_tuple(boost::asio::use_awaitable));
                auto& [ec, k] = got_ec_k; // bound apart from the co_await: GCC 15 bug
                if (ec)
                    co_return;
                co_await boost::asio::async_write(s, boost::asio::buffer(buf, k), boost::asio::use_awaitable);
            }
        }(acc),
        boost::asio::detached);
    tcp::socket c(ex);
    co_await c.async_connect(acc.local_endpoint(), boost::asio::use_awaitable);
    c.set_option(tcp::no_delay(true));
    char msg[64] = {};
    for (std::size_t r = 0; r < n; ++r) {
        co_await boost::asio::async_write(c, boost::asio::buffer(msg), boost::asio::use_awaitable);
        co_await boost::asio::async_read(c, boost::asio::buffer(msg), boost::asio::use_awaitable);
    }
    c.shutdown(tcp::socket::shutdown_send);
}
#endif

static void bench_net() {
    bench("net", "tcp ping-pong 64 B, 1 connection, loop", 100'000, [](std::size_t n) { run(net_pingpong(n, 1)); });
#ifdef SIESTA_BENCH_ASIO_BASELINES
    bench("baseline", "same with asio::awaitable on io_context", 100'000, [](std::size_t n) {
        boost::asio::io_context io;
        boost::asio::co_spawn(io, asio_pingpong(n), boost::asio::detached);
        io.run();
    });
#endif
    bench("net", "tcp ping-pong 64 B, 64 connections, loop", 400'000, [](std::size_t n) { run(net_pingpong(n, 64)); });
    bench("net", "tcp ping-pong 64 B, 64 connections, 4 threads", 400'000, [](std::size_t n) {
        thread_pool pool(4);
        run(pool, net_pingpong(n, 64));
        pool.join();
    });
}
#endif

int main() {
    std::printf("siesta benchmarks (best of 5, scale %zu)\n\n", scale());
    bench_tasks();
    std::puts("");
    bench_pool();
    std::puts("");
    bench_adapt();
    std::puts("");
    bench_sync();
#ifdef SIESTA_BENCH_NET
    std::puts("");
    bench_net();
#endif
}
