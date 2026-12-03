// Asio-backend interop: siesta::task living alongside existing Asio code.
// This is the "people already use Asio executors" story.

#include <siesta/siesta.hpp>
#include <siesta/asio/interop.hpp>

#include <boost/asio/bind_executor.hpp>
#include <boost/asio/deferred.hpp>
#include <boost/asio/experimental/parallel_group.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/read_until.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/write.hpp>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <string>
#include <thread>

using namespace siesta;
using namespace std::chrono_literals;
namespace net = boost::asio;
using tcp = net::ip::tcp;

static int failures = 0;
#define CHECK(expr)                                                                       \
    do {                                                                                  \
        if (!(expr)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #expr); \
            ++failures;                                                                   \
        }                                                                                 \
    } while (0)

// The user's existing Asio coroutine...
net::awaitable<int> existing_asio_code() {
    net::steady_timer t(co_await net::this_coro::executor, 1ms);
    co_await t.async_wait(net::use_awaitable);
    co_return 41;
}

// ...awaited from a siesta task, and a task awaited from Asio.
task<int> siesta_code() { co_return co_await asio::from(existing_asio_code()) + 1; }

// Plain co_await of a task inside asio::awaitable: a task is an Asio async operation.
net::awaitable<int> asio_awaits_siesta() { co_return co_await siesta_code(); }

// Asio cancels a task: the timer wins the parallel_group, the task gets a stop
// request and its sleep is cancelled promptly.
task<int> long_sleep() {
    co_await sleep_for(10s);
    co_return 1;
}
net::awaitable<bool> asio_cancels_task() {
    auto ex = co_await net::this_coro::executor;
    net::steady_timer timer(ex, 5ms);
    auto t0 = std::chrono::steady_clock::now();
    auto got_group =
        co_await net::experimental::make_parallel_group(long_sleep(), timer.async_wait(net::deferred))
            .async_wait(net::experimental::wait_for_one(), net::use_awaitable);
    auto& [order, e_task, v_task, e_timer] = got_group;
    bool stopped = false;
    try {
        if (e_task)
            std::rethrow_exception(e_task);
    } catch (const cancelled_error&) {
        stopped = true;
    }
    (void)v_task;
    (void)e_timer;
    co_return order[0] == 1 && stopped && std::chrono::steady_clock::now() - t0 < 2s;
}

// A legacy API reporting boost::system::error_code.
void legacy_boost(std::function<void(boost::system::error_code, int)> cb) {
    std::thread([cb] { cb(net::error::connection_refused, 0); }).detach();
}

// Native Asio operations inside tasks via the siesta::asio::use_task token.
task<std::string> tcp_roundtrip() {
    auto ex = co_await this_task::executor();
    tcp::acceptor acceptor(ex, {net::ip::address_v4::loopback(), 0});

    task_scope group(ex);
    group.spawn([](tcp::acceptor& acc) -> task<void> {
        auto sock = co_await acc.async_accept(siesta::asio::use_task);
        std::string buf;
        auto n = co_await net::async_read_until(sock, net::dynamic_buffer(buf), '\n', siesta::asio::use_task);
        co_await net::async_write(sock, net::buffer(buf.data(), n), siesta::asio::use_task);
    }(acceptor));

    tcp::socket client(ex);
    co_await client.async_connect(acceptor.local_endpoint(), siesta::asio::use_task);
    co_await net::async_write(client, net::buffer(std::string_view("ping\n")), siesta::asio::use_task);
    std::string buf;
    auto n = co_await net::async_read_until(client, net::dynamic_buffer(buf), '\n', siesta::asio::use_task);
    co_await group.join();
    co_return buf.substr(0, n);
}

// Stopping a task cancels the Asio operation it awaits; the task resumes only
// after Asio has completed it (cancel_mode::wait semantics).
task<bool> cancel_native_read() {
    auto ex = co_await this_task::executor();
    tcp::acceptor acceptor(ex, {net::ip::address_v4::loopback(), 0});
    tcp::socket client(ex);
    co_await client.async_connect(acceptor.local_endpoint(), siesta::asio::use_task);
    auto server = co_await acceptor.async_accept(siesta::asio::use_task);

    char byte;
    try {
        co_await with_timeout(net::async_read(server, net::buffer(&byte, 1), siesta::asio::use_task), 5ms);
    } catch (const timeout_error&) {
        co_return true;
    }
    co_return false;
}

int main() {
    // Plug into a user-owned io_context: just pass the executor.
    net::io_context ctx;
    int a = 0, b = 0;
    spawn(ctx.get_executor(), siesta_code(), [&](std::exception_ptr, int v) { a = v; });
    net::co_spawn(ctx, asio_awaits_siesta(), [&](std::exception_ptr, int v) { b = v; });
    ctx.run();
    CHECK(a == 42 && b == 42);

    bool asio_cancelled = false;
    net::co_spawn(ctx, asio_cancels_task(), [&](std::exception_ptr, bool ok) { asio_cancelled = ok; });
    ctx.restart();
    ctx.run();
    CHECK(asio_cancelled);

    // Any completion token works, e.g. use_future.
    net::thread_pool pool(2);
    auto fut = siesta_code()(net::bind_executor(pool, net::use_future));
    CHECK(fut.get() == 42);
    pool.join();

    bool refused = false;
    try {
        run(adapt<void(boost::system::error_code, int)>([](auto cb) { legacy_boost(cb); }));
    } catch (const boost::system::system_error& e) {
        refused = e.code() == net::error::connection_refused;
    }
    CHECK(refused);

    CHECK(run(tcp_roundtrip()) == "ping\n");
    CHECK(run(cancel_native_read()));

    if (failures) {
        std::fprintf(stderr, "%d failure(s)\n", failures);
        return EXIT_FAILURE;
    }
    std::puts("asio interop: all tests passed");
}
