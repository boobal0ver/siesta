// Asio interop on siesta's own runtime: Asio I/O objects live on an
// io_context running on its own thread; siesta tasks run on siesta executors.
// (tests/asio.cpp covers the Asio backend, where the two share executors.)

#include <siesta/siesta.hpp>
#include <siesta/asio/interop.hpp>

#include <boost/asio/bind_executor.hpp>
#include <boost/asio/deferred.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/experimental/parallel_group.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/read_until.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_future.hpp>
#include <boost/asio/write.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <string>
#include <thread>

static_assert(!siesta::asio::detail::shared_executors, "build this test with the native backend");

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

// The application's I/O thread.
struct io_thread {
    net::io_context io;
    net::executor_work_guard<net::io_context::executor_type> work = net::make_work_guard(io);
    std::thread t{[this] { io.run(); }};
    ~io_thread() {
        work.reset();
        t.join();
    }
    net::any_io_executor ex() { return io.get_executor(); }
};

net::awaitable<int> existing_asio_code() {
    net::steady_timer t(co_await net::this_coro::executor, 1ms);
    co_await t.async_wait(net::use_awaitable);
    co_return 41;
}

task<int> siesta_code(net::any_io_executor io) { co_return co_await asio::from(io, existing_asio_code()) + 1; }

// An Asio coroutine awaiting a task: the task runs on siesta's global
// executor; the coroutine resumes on its own io_context.
net::awaitable<bool> asio_awaits_siesta(net::any_io_executor io) {
    int v = co_await siesta_code(io);
    co_return v == 42 && io.target<net::io_context::executor_type>()->running_in_this_thread();
}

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

// Sockets on the io_context, awaited from a task on a siesta event loop: every
// co_await resumes on the loop's thread.
task<std::string> tcp_roundtrip(net::any_io_executor io, bool same_thread = true) {
    auto ex = co_await this_task::executor();
    auto me = std::this_thread::get_id();
    std::atomic<bool> stayed{true}; // both tasks write it (in parallel, on a pool)
    tcp::acceptor acceptor(io, {net::ip::address_v4::loopback(), 0});

    task_scope group(ex);
    group.spawn([](tcp::acceptor& acc, std::thread::id me, std::atomic<bool>& stayed) -> task<void> {
        auto sock = co_await acc.async_accept(siesta::asio::use_task);
        if (std::this_thread::get_id() != me)
            stayed = false;
        std::string buf;
        auto n = co_await net::async_read_until(sock, net::dynamic_buffer(buf), '\n', siesta::asio::use_task);
        co_await net::async_write(sock, net::buffer(buf.data(), n), siesta::asio::use_task);
        if (std::this_thread::get_id() != me)
            stayed = false;
    }(acceptor, me, stayed));

    tcp::socket client(io);
    co_await client.async_connect(acceptor.local_endpoint(), siesta::asio::use_task);
    if (std::this_thread::get_id() != me)
        stayed = false;
    co_await net::async_write(client, net::buffer(std::string_view("ping\n")), siesta::asio::use_task);
    std::string buf;
    auto n = co_await net::async_read_until(client, net::dynamic_buffer(buf), '\n', siesta::asio::use_task);
    if (std::this_thread::get_id() != me)
        stayed = false;
    co_await group.join();
    co_return stayed || !same_thread ? buf.substr(0, n) : "resumed on the wrong thread";
}

// Stopping a task cancels the Asio operation (on the io_context's thread);
// the task resumes once Asio has completed it.
task<bool> cancel_native_read(net::any_io_executor io) {
    tcp::acceptor acceptor(io, {net::ip::address_v4::loopback(), 0});
    tcp::socket client(io);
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

void legacy_boost(std::function<void(boost::system::error_code, int)> cb) {
    std::thread([cb] { cb(net::error::connection_refused, 0); }).detach();
}

int main() {
    io_thread io;

    CHECK(run(siesta_code(io.ex())) == 42);

    auto f1 = net::co_spawn(io.io, asio_awaits_siesta(io.ex()), net::use_future);
    CHECK(f1.get());

    auto f2 = net::co_spawn(io.io, asio_cancels_task(), net::use_future);
    CHECK(f2.get());

    // Any completion token works. (The Asio context a completion is posted to
    // must outlive the post: Asio signals its sleeping thread after queueing,
    // so destroying an asio::thread_pool right after the future is ready
    // races with the siesta thread that posted.)
    auto fut = siesta_code(io.ex())(net::bind_executor(io.ex(), net::use_future));
    CHECK(fut.get() == 42);

    bool refused = false;
    try {
        run(adapt<void(boost::system::error_code, int)>([](auto cb) { legacy_boost(cb); }));
    } catch (const boost::system::system_error& e) {
        refused = e.code() == net::error::connection_refused;
    }
    CHECK(refused);

    CHECK(run(tcp_roundtrip(io.ex())) == "ping\n");
    CHECK(run(cancel_native_read(io.ex())));

    // and on a siesta pool
    thread_pool wp(4);
    CHECK(run(wp, tcp_roundtrip(io.ex(), false)) == "ping\n");
    CHECK(run(wp, cancel_native_read(io.ex())));
    wp.join();

    if (failures) {
        std::fprintf(stderr, "%d failure(s)\n", failures);
        return EXIT_FAILURE;
    }
    std::puts("asio interop (native backend): all tests passed");
}
