// siesta::net: sockets on the backend's readiness primitive. Backend-
// independent: runs on the native runtime and on the Asio backend.

#include <siesta/net.hpp>
#include <siesta/siesta.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

using namespace siesta;
using namespace std::chrono_literals;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c);                                 \
            std::abort();                                                                                              \
        }                                                                                                              \
    } while (0)

// Echoes until the peer shuts down its side.
static task<void> echo(net::tcp_stream s) {
    char buf[4096];
    for (;;) {
        std::size_t n = co_await s.read_some(std::span<char>(buf));
        if (n == 0)
            co_return;
        co_await s.write(std::string_view(buf, n));
    }
}

static task<void> serve(net::tcp_listener& l, int connections) {
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    for (int i = 0; i < connections; ++i)
        group.spawn(echo(co_await l.accept()));
    co_await group.join();
}

static task<std::string> roundtrip() {
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn(serve(l, 1));
    auto c = co_await net::tcp_stream::connect(l.local_endpoint());
    c.set_no_delay();
    CHECK(c.remote_endpoint() == l.local_endpoint());
    co_await c.write("hello, ");
    co_await c.write("siesta");
    c.shutdown_send();
    std::string got(64, '\0');
    got.resize(co_await c.read(std::span<char>(got))); // to end of stream
    co_await group.join();
    co_return got;
}

static void test_roundtrip() {
    CHECK(run(roundtrip()) == "hello, siesta");
    thread_pool pool(4);
    CHECK(run(pool, roundtrip()) == "hello, siesta");
    pool.join();
}

// Many connections, many messages each, both directions: nothing lost,
// reordered or duplicated.
static task<void> chatty_client(net::endpoint ep, int id, int messages) {
    auto c = co_await net::tcp_stream::connect(ep);
    c.set_no_delay();
    for (int m = 0; m < messages; ++m) {
        char out[32];
        int len = std::snprintf(out, sizeof out, "%08d:%08d|", id, m);
        co_await c.write(std::string_view(out, len));
        char in[32];
        CHECK(co_await c.read(std::span<char>(in, len)) == std::size_t(len));
        CHECK(std::memcmp(in, out, len) == 0);
    }
    c.shutdown_send();
    char rest[1];
    CHECK(co_await c.read_some(std::span<char>(rest)) == 0);
}

static task<void> many(int clients, int messages) {
    net::tcp_listener l(net::endpoint::loopback(), 1024);
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn(serve(l, clients));
    for (int i = 0; i < clients; ++i)
        group.spawn(chatty_client(l.local_endpoint(), i, messages));
    co_await group.join();
}

static void test_many_connections() {
    run(many(64, 200));
    thread_pool pool(4);
    run(pool, many(64, 200));
    pool.join();
}

// More than the socket buffers hold: writes have to wait for the reader.
static task<void> bulk(std::size_t bytes) {
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn([](net::tcp_listener& l, std::size_t bytes) -> task<void> {
        auto s = co_await l.accept();
        std::vector<char> data(bytes);
        for (std::size_t i = 0; i < bytes; ++i)
            data[i] = static_cast<char>(i * 7 + 3);
        co_await s.write(std::as_bytes(std::span(data)));
        s.shutdown_send();
    }(l, bytes));
    auto c = co_await net::tcp_stream::connect(l.local_endpoint());
    co_await sleep_for(20ms); // let the writer fill the buffers and block
    std::vector<char> got(bytes + 1);
    std::size_t n = co_await c.read(std::span<char>(got));
    CHECK(n == bytes);
    for (std::size_t i = 0; i < bytes; ++i)
        if (got[i] != static_cast<char>(i * 7 + 3)) {
            CHECK(!"corrupted");
            break;
        }
    co_await group.join();
}

static void test_bulk() {
    run(bulk(16 << 20));
    thread_pool pool(2);
    run(pool, bulk(16 << 20));
    pool.join();
}

// A timed-out read leaves the connection usable.
static task<void> timeout_then_use() {
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn(serve(l, 1));
    auto c = co_await net::tcp_stream::connect(l.local_endpoint());
    char b[8];
    bool timed_out = false;
    auto t0 = std::chrono::steady_clock::now();
    try {
        co_await with_timeout(c.read_some(std::span<char>(b)), 20ms);
    } catch (const timeout_error&) {
        timed_out = true;
    }
    CHECK(timed_out);
    CHECK(std::chrono::steady_clock::now() - t0 < 2s);
    co_await c.write("ping");
    CHECK(co_await c.read(std::span<char>(b, 4)) == 4);
    CHECK(std::string_view(b, 4) == "ping");
    c.shutdown_send();
    co_await group.join();
}

static void test_timeout() {
    run(timeout_then_use());
    thread_pool pool(2);
    run(pool, timeout_then_use());
    pool.join();
}

// close() from another task ends a pending read with cancelled_error.
static task<void> close_while_reading() {
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn(serve(l, 1));
    auto c = co_await net::tcp_stream::connect(l.local_endpoint());
    task_scope reader(ex);
    std::atomic<bool> cancelled{false};
    reader.spawn([](net::tcp_stream& c, std::atomic<bool>& cancelled) -> task<void> {
        char b[1];
        try {
            co_await c.read_some(std::span<char>(b));
        } catch (const cancelled_error&) {
            cancelled = true;
        }
    }(c, cancelled));
    co_await sleep_for(10ms);
    c.close(); // the server sees end of stream
    co_await reader.join();
    co_await group.join();
    CHECK(cancelled);
}

static task<bool> accept_cancelled_by_close(net::tcp_listener& l) {
    try {
        co_await l.accept();
    } catch (const cancelled_error&) {
        co_return true;
    }
    co_return false;
}

static task<void> close_listener() {
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    std::atomic<bool> ok{false};
    group.spawn([](net::tcp_listener& l, std::atomic<bool>& ok) -> task<void> {
        ok = co_await accept_cancelled_by_close(l);
    }(l, ok));
    co_await sleep_for(10ms);
    l.close();
    co_await group.join();
    CHECK(ok);
}

static void test_close() {
    run(close_while_reading());
    run(close_listener());
    {
        thread_pool pool(2);
        run(pool, close_while_reading());
        pool.join();
    }
    thread_pool pool(2);
    run(pool, close_listener());
    pool.join();
}

static task<std::error_code> refused() {
    // a port nobody listens on: bind one, close it
    net::endpoint ep;
    {
        net::tcp_listener l(net::endpoint::loopback());
        ep = l.local_endpoint();
    }
    try {
        co_await net::tcp_stream::connect(ep);
    } catch (const std::system_error& e) {
        co_return e.code();
    }
    co_return {};
}

static void test_errors() {
    CHECK(run(refused()) == std::errc::connection_refused);
    net::endpoint dead = [] {
        net::tcp_listener l(net::endpoint::loopback());
        return l.local_endpoint();
    }();
    auto r = run(attempt(net::tcp_stream::connect(dead)));
    CHECK(!r && r.error() == std::errc::connection_refused);
    bool bad = false;
    try {
        net::endpoint("not an address", 1);
    } catch (const std::invalid_argument&) {
        bad = true;
    }
    CHECK(bad);
    CHECK(net::endpoint("::1", 80).to_string() == "[::1]:80");
    CHECK(net::endpoint("10.0.0.1", 8080).to_string() == "10.0.0.1:8080");
}

static task<void> ipv6() {
    net::tcp_listener l(net::endpoint("::1", 0));
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn(serve(l, 1));
    auto c = co_await net::tcp_stream::connect(l.local_endpoint());
    co_await c.write("v6");
    char b[2];
    CHECK(co_await c.read(std::span<char>(b)) == 2);
    c.shutdown_send();
    co_await group.join();
}

static void test_ipv6() {
    try {
        net::tcp_listener probe(net::endpoint("::1", 0));
    } catch (const std::system_error&) {
        std::puts("  (no IPv6 loopback: skipped)");
        return;
    }
    run(ipv6());
}

// Level-triggered readiness of a plain fd, signalled from another thread.
static task<void> pipe_reader(int rd, int expected) {
    net::descriptor d(rd);
    int got = 0;
    while (got < expected) {
        co_await d.readable();
        char c;
        // read one byte at a time: readable() must still return at once
        // while more is waiting
        while (got < expected && ::read(rd, &c, 1) == 1) {
            CHECK(c == static_cast<char>('a' + got % 26));
            ++got;
            if (got % 3 == 0)
                break;
        }
    }
}

static void test_descriptor() {
    int fds[2];
    CHECK(::pipe2(fds, O_NONBLOCK | O_CLOEXEC) == 0);
    constexpr int n = 3000;
    std::thread writer([&] {
        for (int i = 0; i < n; ++i) {
            char c = static_cast<char>('a' + i % 26);
            while (::write(fds[1], &c, 1) != 1)
                std::this_thread::yield();
            if (i % 100 == 0)
                std::this_thread::sleep_for(100us);
        }
    });
    run(pipe_reader(fds[0], n));
    writer.join();

    thread_pool pool(2);
    std::thread writer2([&] {
        std::this_thread::sleep_for(5ms);
        for (int i = 0; i < n; ++i) {
            char c = static_cast<char>('a' + i % 26);
            while (::write(fds[1], &c, 1) != 1)
                std::this_thread::yield();
        }
    });
    run(pool, pipe_reader(fds[0], n));
    writer2.join();
    pool.join();
    ::close(fds[0]);
    ::close(fds[1]);
}

// On a strand of a pool, and a socket used from two tasks (reader + writer).
static task<void> full_duplex() {
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn(serve(l, 1));
    auto c = co_await net::tcp_stream::connect(l.local_endpoint());
    constexpr int n = 2000;
    task_scope duplex(ex);
    duplex.spawn([](net::tcp_stream& c) -> task<void> {
        for (int i = 0; i < n; ++i) {
            char b[4];
            std::memcpy(b, &i, 4);
            co_await c.write(std::string_view(b, 4));
        }
        c.shutdown_send();
    }(c));
    duplex.spawn([](net::tcp_stream& c) -> task<void> {
        for (int i = 0; i < n; ++i) {
            char b[4];
            CHECK(co_await c.read(std::span<char>(b)) == 4);
            int v;
            std::memcpy(&v, b, 4);
            CHECK(v == i);
        }
    }(c));
    co_await duplex.join();
    co_await group.join();
}

static void test_duplex() {
    run(full_duplex());
    thread_pool pool(4);
    run(make_strand(pool), full_duplex());
    run(pool, full_duplex());
    pool.join();
}

// --- Unix sockets, UDP, resolve, descriptor streams --------------------------

static std::string scratch_path(const char* name) {
    return "/tmp/siesta_net_test_" + std::to_string(::getpid()) + "_" + name;
}

static task<void> unix_echo(net::endpoint ep) {
    net::unix_listener l(ep);
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn([](net::unix_listener& l) -> task<void> {
        auto s = co_await l.accept();
        char buf[64];
        for (;;) {
            std::size_t n = co_await s.read_some(std::span<char>(buf));
            if (n == 0)
                co_return;
            co_await s.write(std::string_view(buf, n));
        }
    }(l));
    auto c = co_await net::unix_stream::connect(ep);
    co_await c.write("over unix");
    c.shutdown_send();
    std::string got(32, '\0');
    got.resize(co_await c.read(std::span<char>(got)));
    CHECK(got == "over unix");
    co_await group.join();
}

static task<void> socket_pair() {
    auto ab = net::unix_stream::pair();
    auto& [a, b] = ab;
    co_await a.write("ab");
    char buf[2];
    CHECK(co_await b.read(std::span<char>(buf)) == 2);
    CHECK(std::string_view(buf, 2) == "ab");
}

static void test_unix() {
    auto path = scratch_path("sock");
    ::unlink(path.c_str());
    run(unix_echo(net::endpoint::unix_path(path)));
    CHECK(net::endpoint::unix_path(path).to_string() == "unix:" + path);
    ::unlink(path.c_str());
    run(unix_echo(net::endpoint::unix_path("@" + path))); // abstract: no file
    CHECK(net::endpoint::unix_path("@x").address() == "@x");
    run(socket_pair());
    thread_pool pool(2);
    run(pool, socket_pair());
    pool.join();
}

static task<void> udp_roundtrip() {
    net::udp_socket server(net::endpoint::loopback());
    net::udp_socket client(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn([](net::udp_socket& server) -> task<void> {
        for (int i = 0; i < 100; ++i) {
            char buf[64];
            auto got_n_from = co_await server.receive_from(std::span<char>(buf));
            auto& [n, from] = got_n_from; // bound apart from the co_await: GCC 15 bug
            co_await server.send_to(std::string_view(buf, n), from);
        }
    }(server));
    for (int i = 0; i < 100; ++i) {
        std::string msg = "datagram " + std::to_string(i);
        co_await client.send_to(msg, server.local_endpoint());
        char buf[64];
        auto got_n_from = co_await with_timeout(client.receive_from(std::span<char>(buf)), 2s);
        auto& [n, from] = got_n_from; // bound apart from the co_await: GCC 15 bug
        CHECK(from == server.local_endpoint());
        CHECK(std::string_view(buf, n) == msg);
    }
    co_await group.join();
}

static void test_udp() {
    run(udp_roundtrip());
    thread_pool pool(2);
    run(pool, udp_roundtrip());
    pool.join();
}

static task<void> resolve_and_connect() {
    auto addrs = co_await net::resolve("localhost", 80);
    CHECK(!addrs.empty());
    for (auto& a : addrs)
        CHECK(a.address() == "127.0.0.1" || a.address() == "::1");
    auto v4 = co_await net::resolve("127.0.0.1", 9, AF_INET);
    CHECK(v4.size() == 1 && v4[0].to_string() == "127.0.0.1:9");

    bool failed = false;
    try {
        co_await net::resolve("no-such-host.invalid", 80);
    } catch (const std::system_error& e) {
        failed = e.code().category() == net::resolve_category();
    }
    CHECK(failed);

    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn(serve(l, 1));
    auto c = co_await net::tcp_stream::connect("localhost", l.local_endpoint().port());
    co_await c.write("by name");
    c.shutdown_send();
    std::string got(16, '\0');
    got.resize(co_await c.read(std::span<char>(got)));
    CHECK(got == "by name");
    co_await group.join();
}

static void test_resolve() { run(resolve_and_connect()); }

static task<void> pipe_stream(int rd, int wr) {
    net::descriptor in(rd), out(wr);
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    std::string big(1 << 20, 'x'); // more than a pipe buffer: the writer must wait
    for (std::size_t i = 0; i < big.size(); ++i)
        big[i] = static_cast<char>('a' + i % 26);
    group.spawn([](net::descriptor& out, const std::string& big) -> task<void> {
        co_await out.write(big);
    }(out, big));
    std::string got(big.size(), '\0');
    CHECK(co_await in.read(std::span<char>(got)) == big.size());
    CHECK(got == big);
    co_await group.join();
}

static void test_descriptor_stream() {
    int fds[2];
    CHECK(::pipe2(fds, O_NONBLOCK | O_CLOEXEC) == 0);
    run(pipe_stream(fds[0], fds[1]));
    thread_pool pool(2);
    run(pool, pipe_stream(fds[0], fds[1]));
    pool.join();
    ::close(fds[0]);
    ::close(fds[1]);
}

// A connection outlives the loop it was opened on, then moves between a
// pool and loops (native runtime: registrations follow the tasks).
static void test_migration() {
#if !defined(SIESTA_ASIO_BACKEND)
    net::tcp_listener l(net::endpoint::loopback());
    thread_pool server_pool(2);
    spawn(server_pool, serve(l, 1));
    std::optional<net::tcp_stream> c;
    auto ping = [](net::tcp_stream& c, std::string msg) -> task<void> {
        co_await c.write(msg);
        std::string got(msg.size(), '\0');
        CHECK(co_await c.read(std::span<char>(got)) == msg.size());
        CHECK(got == msg);
    };
    c.emplace(run(net::tcp_stream::connect(l.local_endpoint()))); // a temporary loop, gone afterwards
    run(ping(*c, "first"));                                       // another one
    {
        thread_pool pool(2);
        for (int i = 0; i < 20; ++i)
            run(pool, ping(*c, "pool " + std::to_string(i)));
        pool.join();
    }
    for (int i = 0; i < 20; ++i)
        run(ping(*c, "loop " + std::to_string(i)));
    c->shutdown_send();
    c.reset();
    server_pool.join();
#endif
}

// Happy Eyeballs: localhost's first address is a black hole (a listener
// whose backlog is full: the kernel drops further SYNs, so a connect there
// just hangs), the other family has a server on the same port. The connect
// must win on the second address after the stagger, not after a timeout.
static int raw_listener(const net::endpoint& ep, int backlog) {
    int fd = ::socket(ep.data()->sa_family, SOCK_STREAM, 0);
    int one = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    if (ep.data()->sa_family == AF_INET6)
        ::setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &one, sizeof one);
    if (::bind(fd, ep.data(), ep.size()) != 0 || ::listen(fd, backlog) != 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

static task<void> happy_eyeballs() {
    auto addrs = co_await net::resolve("localhost", 0);
    int first = addrs[0].data()->sa_family;
    std::optional<net::endpoint> other;
    for (auto& a : addrs)
        if (a.data()->sa_family != first)
            other = a;
    if (!other) {
        std::puts("  happy eyeballs: localhost has one address family here, skipped");
        co_return;
    }
    auto other_ep = net::endpoint::from(other->data(), other->size());
    std::string text = other_ep.data()->sa_family == AF_INET ? "127.0.0.1" : "::1";
    // The black hole, on the first family, with its backlog filled, and the
    // server on the other family on the same port. The port is ephemeral on
    // the first family only: another process may hold the same number on the
    // other one, so pick another port when it does.
    int hole = -1;
    std::uint16_t port = 0;
    std::vector<int> fillers;
    std::optional<net::tcp_listener> server;
    for (int tries = 0; !server; ++tries) {
        CHECK(tries < 50);
        net::endpoint hole_ep = addrs[0];
        hole = raw_listener(hole_ep, 0);
        CHECK(hole >= 0);
        sockaddr_storage ss{};
        socklen_t len = sizeof ss;
        ::getsockname(hole, reinterpret_cast<sockaddr*>(&ss), &len);
        auto bound = net::endpoint::from(reinterpret_cast<sockaddr*>(&ss), len);
        port = bound.port();
        try {
            server.emplace(net::endpoint(text, port));
        } catch (const std::system_error& e) {
            CHECK(e.code() == std::errc::address_in_use);
            ::close(hole);
            continue;
        }
        for (int i = 0; i < 4; ++i) { // backlog 0 holds one or two: more than enough
            int f = ::socket(first, SOCK_STREAM | SOCK_NONBLOCK, 0);
            (void)::connect(f, bound.data(), bound.size());
            fillers.push_back(f);
        }
    }
    co_await sleep_for(50ms);
    net::tcp_listener& l = *server;
    task_scope srv(co_await this_task::executor());
    srv.spawn(serve(l, 1));
    auto t0 = std::chrono::steady_clock::now();
    auto c = co_await net::tcp_stream::connect("localhost", port);
    auto took = std::chrono::steady_clock::now() - t0;
    CHECK(c.remote_endpoint().data()->sa_family != first);
    CHECK(took >= 200ms && took < 2s);
    co_await c.write(std::string_view("ok"));
    char b[2];
    CHECK(co_await c.read(std::span<char>(b, 2)) == 2);
    c.close();
    co_await srv.join();
    // a refused first address: the next one at once, no stagger
    ::close(hole);
    for (int f : fillers)
        ::close(f);
    net::tcp_listener l2{net::endpoint(text, 0)};
    srv.spawn(serve(l2, 1));
    t0 = std::chrono::steady_clock::now();
    auto c2 = co_await net::tcp_stream::connect("localhost", l2.local_endpoint().port());
    // Under 200 ms: no 250 ms stagger after the refusal. Print the time if not, to tell load from a stagger.
    auto took2 = std::chrono::steady_clock::now() - t0;
    if (took2 >= 200ms)
        std::fprintf(stderr, "happy eyeballs: the refused address took %lld ms\n",
                     static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(took2).count()));
    CHECK(took2 < 200ms);
    c2.close();
    co_await srv.join();
    // nothing anywhere: the last error
    std::uint16_t closed_port;
    {
        net::tcp_listener gone{net::endpoint(text, 0)};
        closed_port = gone.local_endpoint().port();
    }
    bool refused = false;
    try {
        co_await net::tcp_stream::connect("localhost", closed_port);
    } catch (const std::system_error& e) {
        refused = e.code() == std::errc::connection_refused;
    }
    CHECK(refused);
    // interleaving
    std::vector<net::endpoint> mixed{net::endpoint("::1", 1), net::endpoint("::2", 1), net::endpoint("::3", 1),
                                     net::endpoint("127.0.0.1", 1), net::endpoint("127.0.0.2", 1)};
    auto order = net::detail::interleave(mixed);
    CHECK(order.size() == 5 && order[0] == mixed[0] && order[1] == mixed[3] && order[2] == mixed[1] &&
          order[3] == mixed[4] && order[4] == mixed[2]);
}

static void test_happy_eyeballs() {
    run(happy_eyeballs());
    thread_pool pool(4);
    run(pool, happy_eyeballs());
}

int main() {
    test_roundtrip();
    test_many_connections();
    test_bulk();
    test_timeout();
    test_close();
    test_errors();
    test_ipv6();
    test_descriptor();
    test_duplex();
    test_unix();
    test_udp();
    test_resolve();
    test_descriptor_stream();
    test_migration();
    test_happy_eyeballs();
    std::puts("net: all tests passed");
}
