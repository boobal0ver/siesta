#pragma once
// Sockets and file descriptors on siesta's runtime (POSIX).
//
//   net::endpoint                    IPv4 / IPv6 address + port, or a Unix socket path
//   co_await net::resolve("host", 443)            DNS (getaddrinfo on the blocking pool)
//   net::tcp_listener l(ep)          bind + listen; co_await l.accept()
//   co_await net::tcp_stream::connect(ep)         or connect("host", port)
//   net::unix_listener / net::unix_stream         the same over Unix sockets; unix_stream::pair()
//   co_await s.read_some(buf) / s.write_some(buf)   one syscall's worth
//   co_await s.read(buf) / s.write(buf)             all of it (read: or end of stream)
//   net::udp_socket u(ep)            co_await u.send_to(buf, ep) / u.receive_from(buf)
//   net::descriptor d(fd)            any non-blocking fd (pipe, eventfd, tty, a library's fd):
//                                    co_await d.readable() / d.writable(), and read/write as above
//
// Built on the backend's readiness primitive (backend::io_handle): epoll in
// siesta's own runtime, a posix::stream_descriptor on the Asio backend.
//
// Guarantees:
// - Operations try the syscall first and only wait when it would block, so
//   data that is already there costs no suspension.
// - Cancellation (when_any, with_timeout, task_scope::stop()) ends a wait
//   at once with cancelled_error; bytes already transferred by read() /
//   write() before that are lost to the caller, as with Asio's composed ops.
// - close() (or destroying the object) completes waits in progress with
//   cancelled_error.
// - A socket is watched by the context of the task that waits on it, and
//   follows the tasks that use it: it moves to another context when a task
//   there waits while nothing waits elsewhere, or when its context is gone
//   (a socket may outlive the loop it was first used on). Continuations run
//   on the waiting task's executor. Waits in progress at once: at most one
//   reader and one writer. (Asio backend: Asio's rule holds instead -- a
//   socket must not outlive the context of its first wait.)
// - Errors are std::system_error with the errno (generic_category), so
//   attempt() maps them to std::errc. resolve() failures use
//   net::resolve_category() (getaddrinfo's EAI_* codes).
// - Regular files can't be waited on (epoll refuses them): use <siesta/fs.hpp>.

#include <siesta/blocking.hpp>
#include <siesta/core.hpp>
#include <siesta/errors.hpp>
#include <siesta/sync.hpp>
#include <siesta/task.hpp>
#include <siesta/task_scope.hpp>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace siesta {

template <class B>
concept backend_with_io = requires(typename B::io_handle& h, const typename B::executor& ex) {
    requires std::constructible_from<typename B::io_handle, const typename B::executor&, int>;
    h.wait(ex, B::io_dir::read, [](bool) {}).cancel();
};

namespace net {

static_assert(backend_with_io<backend>, "this backend has no I/O readiness (backend::io_handle)");

using io_dir = backend::io_dir;

// --- endpoint ----------------------------------------------------------------

class endpoint {
public:
    endpoint() noexcept = default;

    // A numeric address ("127.0.0.1", "::1"); throws std::invalid_argument.
    endpoint(std::string_view ip, std::uint16_t port) {
        std::string s(ip);
        auto* v4 = reinterpret_cast<sockaddr_in*>(&addr_);
        auto* v6 = reinterpret_cast<sockaddr_in6*>(&addr_);
        if (::inet_pton(AF_INET, s.c_str(), &v4->sin_addr) == 1) {
            v4->sin_family = AF_INET;
            v4->sin_port = htons(port);
            len_ = sizeof(sockaddr_in);
        } else if (::inet_pton(AF_INET6, s.c_str(), &v6->sin6_addr) == 1) {
            v6->sin6_family = AF_INET6;
            v6->sin6_port = htons(port);
            len_ = sizeof(sockaddr_in6);
        } else {
            throw std::invalid_argument("siesta::net::endpoint: not a numeric IP address: " + s);
        }
    }

    // A Unix socket path. A leading '@' means Linux's abstract namespace
    // (no file; gone with the last socket).
    static endpoint unix_path(std::string_view path) {
        endpoint e;
        auto* un = reinterpret_cast<sockaddr_un*>(&e.addr_);
        if (path.size() >= sizeof(un->sun_path))
            throw std::invalid_argument("siesta::net::endpoint: Unix socket path too long");
        un->sun_family = AF_UNIX;
        std::memcpy(un->sun_path, path.data(), path.size());
        if (!path.empty() && path[0] == '@')
            un->sun_path[0] = '\0';
        e.len_ = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + path.size() + (path[0] == '@' ? 0 : 1));
        return e;
    }

    static endpoint loopback(std::uint16_t port = 0) { return endpoint("127.0.0.1", port); }
    static endpoint any(std::uint16_t port = 0) { return endpoint("0.0.0.0", port); }

    static endpoint from(const sockaddr* a, socklen_t len) noexcept {
        endpoint e;
        if (len > sizeof(e.addr_))
            len = sizeof(e.addr_);
        std::memcpy(&e.addr_, a, len);
        e.len_ = len;
        return e;
    }

    int family() const noexcept { return addr_.ss_family; }
    std::uint16_t port() const noexcept {
        if (family() == AF_INET)
            return ntohs(reinterpret_cast<const sockaddr_in*>(&addr_)->sin_port);
        if (family() == AF_INET6)
            return ntohs(reinterpret_cast<const sockaddr_in6*>(&addr_)->sin6_port);
        return 0;
    }
    std::string address() const {
        if (family() == AF_UNIX) {
            auto* un = reinterpret_cast<const sockaddr_un*>(&addr_);
            std::size_t n = len_ > offsetof(sockaddr_un, sun_path) ? len_ - offsetof(sockaddr_un, sun_path) : 0;
            if (n == 0)
                return {};
            if (un->sun_path[0] == '\0')
                return "@" + std::string(un->sun_path + 1, n - 1);
            return std::string(un->sun_path, ::strnlen(un->sun_path, n));
        }
        char buf[INET6_ADDRSTRLEN] = {};
        if (family() == AF_INET)
            ::inet_ntop(AF_INET, &reinterpret_cast<const sockaddr_in*>(&addr_)->sin_addr, buf, sizeof buf);
        else if (family() == AF_INET6)
            ::inet_ntop(AF_INET6, &reinterpret_cast<const sockaddr_in6*>(&addr_)->sin6_addr, buf, sizeof buf);
        return buf;
    }
    std::string to_string() const {
        if (family() == AF_UNIX)
            return "unix:" + address();
        return family() == AF_INET6 ? "[" + address() + "]:" + std::to_string(port())
                                    : address() + ":" + std::to_string(port());
    }

    const sockaddr* data() const noexcept { return reinterpret_cast<const sockaddr*>(&addr_); }
    socklen_t size() const noexcept { return len_; }

    friend bool operator==(const endpoint& a, const endpoint& b) noexcept {
        return a.len_ == b.len_ && std::memcmp(&a.addr_, &b.addr_, a.len_) == 0;
    }

private:
    sockaddr_storage addr_{};
    socklen_t len_ = 0;
};

namespace detail {

[[noreturn]] inline void throw_errno(int e, const char* what) {
    throw std::system_error(e, std::generic_category(), what);
}

inline void set_nonblocking(int fd) {
    int fl = ::fcntl(fd, F_GETFL, 0);
    if (fl < 0 || ::fcntl(fd, F_SETFL, fl | O_NONBLOCK) < 0)
        throw_errno(errno, "fcntl");
}

inline bool would_block(int e) noexcept { return e == EAGAIN || e == EWOULDBLOCK; }

// A file descriptor plus its registration with the backend, made on the
// first wait (from the waiting task's executor).
class watched_fd {
public:
    watched_fd() noexcept = default;
    watched_fd(int fd, bool owned) noexcept : fd_(fd), owned_(owned) {}
    watched_fd(watched_fd&& o) noexcept
        : fd_(std::exchange(o.fd_, -1)), owned_(o.owned_), io_(o.io_.exchange(none, std::memory_order_acq_rel)) {}
    watched_fd& operator=(watched_fd&& o) noexcept {
        if (this != &o) {
            close();
            fd_ = std::exchange(o.fd_, -1);
            owned_ = o.owned_;
            io_.store(o.io_.exchange(none, std::memory_order_acq_rel), std::memory_order_release);
        }
        return *this;
    }
    ~watched_fd() { close(); }

    int fd() const noexcept { return fd_; }
    bool is_open() const noexcept { return fd_ >= 0; }

    // Stops watching (pending waits end with cancelled_error), then closes
    // the fd if owned.
    void close() noexcept {
        std::uintptr_t v = io_.exchange(none, std::memory_order_acq_rel);
        if (v > busy)
            delete reinterpret_cast<backend::io_handle*>(v);
        if (fd_ >= 0 && owned_)
            ::close(fd_);
        fd_ = -1;
    }
    int release() noexcept {
        std::uintptr_t v = io_.exchange(none, std::memory_order_acq_rel);
        if (v > busy)
            delete reinterpret_cast<backend::io_handle*>(v);
        return std::exchange(fd_, -1);
    }

    // Suspends until the fd may be ready in that direction (spuriously
    // too: the caller retries its syscall). A stop request cancels the wait
    // and resumes once it is gone, so the next wait can start right away.
    auto wait(io_dir dir) {
        return siesta::detail::suspend<void>(cancel_mode::wait, [this, dir](siesta::detail::completer<void> c) {
            if (fd_ < 0)
                throw std::system_error(std::make_error_code(std::errc::bad_file_descriptor), "siesta::net");
            auto w = io(c.get_executor()).wait(c.get_executor(), dir, [c](bool ready) {
                if (ready)
                    c.set_value();
                else
                    c.set_error(siesta::detail::cancelled_ptr()); // cancelled or closed
            });
            return [w] { w.cancel(); };
        });
    }

private:
    static constexpr std::uintptr_t none = 0, busy = 1;

    backend::io_handle& io(const executor& ex) {
        for (;;) {
            std::uintptr_t v = io_.load(std::memory_order_acquire);
            if (v > busy)
                return *reinterpret_cast<backend::io_handle*>(v);
            if (v == none && io_.compare_exchange_strong(v, busy, std::memory_order_acq_rel)) {
                try {
                    auto* h = new backend::io_handle(ex, fd_);
                    io_.store(reinterpret_cast<std::uintptr_t>(h), std::memory_order_release);
                    return *h;
                } catch (...) {
                    io_.store(none, std::memory_order_release);
                    throw;
                }
            }
            std::this_thread::yield(); // another task is registering it right now
        }
    }

    int fd_ = -1;
    bool owned_ = true;
    std::atomic<std::uintptr_t> io_{none};
};

inline endpoint name_of(int fd, bool peer) {
    sockaddr_storage a{};
    socklen_t len = sizeof a;
    int r = peer ? ::getpeername(fd, reinterpret_cast<sockaddr*>(&a), &len)
                 : ::getsockname(fd, reinterpret_cast<sockaddr*>(&a), &len);
    if (r < 0)
        throw_errno(errno, peer ? "getpeername" : "getsockname");
    return endpoint::from(reinterpret_cast<sockaddr*>(&a), len);
}

} // namespace detail

// --- streams -----------------------------------------------------------------

namespace detail {

inline int open_socket(int family, int type) {
    int fd = ::socket(family, type | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0)
        throw_errno(errno, "socket");
    return fd;
}

// A non-blocking connect, finished when the socket becomes writable.
inline task<watched_fd> connect_fd(endpoint ep, int type) {
    watched_fd fd(open_socket(ep.family(), type), true);
    if (::connect(fd.fd(), ep.data(), ep.size()) < 0) {
        if (errno != EINPROGRESS && errno != EINTR && errno != EAGAIN)
            throw_errno(errno, "connect");
        for (;;) {
            co_await fd.wait(io_dir::write);
            int err = 0;
            socklen_t len = sizeof err;
            if (::getsockopt(fd.fd(), SOL_SOCKET, SO_ERROR, &err, &len) < 0)
                throw_errno(errno, "getsockopt");
            if (err)
                throw_errno(err, "connect");
            sockaddr_storage peer{};
            socklen_t plen = sizeof peer;
            if (::getpeername(fd.fd(), reinterpret_cast<sockaddr*>(&peer), &plen) == 0)
                break;
            if (errno != ENOTCONN)
                throw_errno(errno, "connect");
            // not connected yet: the readiness was spurious
        }
    }
    co_return fd;
}

inline task<int> accept_fd(watched_fd& l) {
    for (;;) {
        int fd = ::accept4(l.fd(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd >= 0)
            co_return fd;
        int e = errno;
        if (e == EINTR || e == ECONNABORTED)
            continue;
        if (!would_block(e))
            throw_errno(e, "accept");
        co_await l.wait(io_dir::read);
    }
}

// read / write on a watched fd. Sockets use recv / send (no SIGPIPE), other
// fds read / write.
class byte_stream {
public:
    // Up to buf.size() bytes; 0 at end of stream.
    task<std::size_t> read_some(std::span<std::byte> buf) {
        for (;;) {
            ssize_t n = socket_ ? ::recv(fd_.fd(), buf.data(), buf.size(), 0) : ::read(fd_.fd(), buf.data(), buf.size());
            if (n >= 0)
                co_return static_cast<std::size_t>(n);
            if (errno == EINTR)
                continue;
            if (!would_block(errno))
                throw_errno(errno, socket_ ? "recv" : "read");
            co_await fd_.wait(io_dir::read);
        }
    }
    task<std::size_t> read_some(std::span<char> buf) { return read_some(std::as_writable_bytes(buf)); }

    // At least one byte, unless buf is empty.
    task<std::size_t> write_some(std::span<const std::byte> buf) {
        for (;;) {
            ssize_t n = socket_ ? ::send(fd_.fd(), buf.data(), buf.size(), MSG_NOSIGNAL)
                                : ::write(fd_.fd(), buf.data(), buf.size());
            if (n >= 0)
                co_return static_cast<std::size_t>(n);
            if (errno == EINTR)
                continue;
            if (!would_block(errno))
                throw_errno(errno, socket_ ? "send" : "write");
            co_await fd_.wait(io_dir::write);
        }
    }
    task<std::size_t> write_some(std::string_view s) { return write_some(std::as_bytes(std::span(s))); }

    // Fills buf, or stops at end of stream; returns the bytes read.
    task<std::size_t> read(std::span<std::byte> buf) {
        std::size_t got = 0;
        while (got < buf.size()) {
            std::size_t n = co_await read_some(buf.subspan(got));
            if (n == 0)
                break;
            got += n;
        }
        co_return got;
    }
    task<std::size_t> read(std::span<char> buf) { return read(std::as_writable_bytes(buf)); }

    task<void> write(std::span<const std::byte> buf) {
        while (!buf.empty())
            buf = buf.subspan(co_await write_some(buf));
    }
    task<void> write(std::string_view s) { return write(std::as_bytes(std::span(s))); }

    bool is_open() const noexcept { return fd_.is_open(); }
    int native_handle() const noexcept { return fd_.fd(); }
    void close() noexcept { fd_.close(); }
    int release() noexcept { return fd_.release(); } // stops watching; the caller owns the fd

protected:
    byte_stream() noexcept = default;
    byte_stream(watched_fd fd, bool socket) noexcept : fd_(std::move(fd)), socket_(socket) {}

    watched_fd fd_;
    bool socket_ = true;
};

// A connected stream socket.
class stream_socket : public byte_stream {
public:
    void shutdown_send() {
        if (::shutdown(fd_.fd(), SHUT_WR) < 0)
            throw_errno(errno, "shutdown");
    }
    endpoint local_endpoint() const { return name_of(fd_.fd(), false); }
    endpoint remote_endpoint() const { return name_of(fd_.fd(), true); }

protected:
    using byte_stream::byte_stream;
};

template <class Stream>
class basic_listener {
public:
    basic_listener() noexcept = default;
    // Binds and listens. TCP: SO_REUSEADDR, and port 0 picks a free port
    // (see local_endpoint()). Unix: the path must not exist yet.
    explicit basic_listener(const endpoint& ep, int backlog = SOMAXCONN) : fd_(open_socket(ep.family(), SOCK_STREAM), true) {
        if (ep.family() != AF_UNIX) {
            int one = 1;
            ::setsockopt(fd_.fd(), SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
        }
        if (::bind(fd_.fd(), ep.data(), ep.size()) < 0)
            throw_errno(errno, "bind");
        if (::listen(fd_.fd(), backlog) < 0)
            throw_errno(errno, "listen");
    }

    task<Stream> accept() { co_return Stream(watched_fd(co_await accept_fd(fd_), true)); }

    endpoint local_endpoint() const { return name_of(fd_.fd(), false); }
    bool is_open() const noexcept { return fd_.is_open(); }
    int native_handle() const noexcept { return fd_.fd(); }
    void close() noexcept { fd_.close(); }

private:
    watched_fd fd_;
};

} // namespace detail

// --- resolve -----------------------------------------------------------------

// getaddrinfo's EAI_* codes.
inline const std::error_category& resolve_category() noexcept {
    struct category final : std::error_category {
        const char* name() const noexcept override { return "siesta.resolve"; }
        std::string message(int e) const override { return ::gai_strerror(e); }
    };
    static const category c;
    return c;
}

// Addresses of `host` (a name or a numeric address), in getaddrinfo's order.
// Runs getaddrinfo on the blocking pool. family: AF_UNSPEC, AF_INET, AF_INET6.
inline constexpr struct resolve_fn {
    task<std::vector<endpoint>> operator()(std::string_view host, std::uint16_t port, int family = AF_UNSPEC) const {
        return run(std::string(host), port, family);
    }

private:
    static task<std::vector<endpoint>> run(std::string host, std::uint16_t port, int family) {
        { // a numeric address needs no lookup (and no thread hop)
            in6_addr probe;
            int f = ::inet_pton(AF_INET, host.c_str(), &probe) == 1    ? AF_INET
                    : ::inet_pton(AF_INET6, host.c_str(), &probe) == 1 ? AF_INET6
                                                                       : AF_UNSPEC;
            if (f != AF_UNSPEC && (family == AF_UNSPEC || family == f))
                co_return std::vector<endpoint>{endpoint(host, port)};
        }
        co_return co_await blocking([host = std::move(host), port, family] {
            addrinfo hints{};
            hints.ai_family = family;
            hints.ai_socktype = SOCK_STREAM;
            hints.ai_flags = AI_ADDRCONFIG;
            addrinfo* res = nullptr;
            int rc = ::getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &res);
            if (rc == EAI_SYSTEM)
                detail::throw_errno(errno, "getaddrinfo");
            if (rc != 0)
                throw std::system_error(rc, resolve_category(), "resolve " + host);
            std::vector<endpoint> out;
            for (addrinfo* a = res; a; a = a->ai_next)
                out.push_back(endpoint::from(a->ai_addr, a->ai_addrlen));
            ::freeaddrinfo(res);
            return out;
        });
    }
} resolve{};

// --- TCP ---------------------------------------------------------------------

namespace detail {
// RFC 8305 section 4: alternate the families, the first one first.
inline std::vector<endpoint> interleave(std::vector<endpoint> addrs) {
    if (addrs.empty())
        return addrs;
    int first = addrs[0].data()->sa_family;
    std::vector<endpoint> a, b, out;
    for (auto& e : addrs)
        (e.data()->sa_family == first ? a : b).push_back(std::move(e));
    for (std::size_t i = 0; i < a.size() || i < b.size(); ++i) {
        if (i < a.size())
            out.push_back(std::move(a[i]));
        if (i < b.size())
            out.push_back(std::move(b[i]));
    }
    return out;
}
} // namespace detail

class tcp_stream : public detail::stream_socket {
public:
    tcp_stream() noexcept = default;
    // Adopts a connected socket (made non-blocking).
    explicit tcp_stream(int fd) : stream_socket(detail::watched_fd(fd, true), true) { detail::set_nonblocking(fd); }
    explicit tcp_stream(detail::watched_fd fd) noexcept : stream_socket(std::move(fd), true) {}

    static task<tcp_stream> connect(endpoint ep) { co_return tcp_stream(co_await detail::connect_fd(ep, SOCK_STREAM)); }

    // Resolves host, then connects with Happy Eyeballs (RFC 8305): the
    // addresses alternate between families (starting with getaddrinfo's
    // first), a new attempt starts every `stagger` while earlier ones are
    // still pending (or at once when one fails), and the first to connect
    // wins; the rest are cancelled. So an address that silently drops
    // packets (typically broken IPv6) costs `stagger`, not a connect
    // timeout. Throws the last error if none connects.
    static task<tcp_stream> connect(std::string_view host, std::uint16_t port,
                                    std::chrono::milliseconds stagger = std::chrono::milliseconds(250)) {
        return connect_host(std::string(host), port, stagger);
    }

    void set_no_delay(bool on = true) {
        int v = on;
        if (::setsockopt(fd_.fd(), IPPROTO_TCP, TCP_NODELAY, &v, sizeof v) < 0)
            detail::throw_errno(errno, "setsockopt");
    }

private:
    static task<tcp_stream> connect_host(std::string host, std::uint16_t port, std::chrono::milliseconds stagger) {
        auto addrs = detail::interleave(co_await resolve(host, port));
        if (addrs.empty())
            throw std::system_error(EAI_NONAME, resolve_category(), "connect");
        if (addrs.size() == 1)
            co_return co_await connect(addrs[0]);

        struct race {
            std::mutex m;
            std::optional<tcp_stream> winner;
            std::exception_ptr last;
            std::size_t failed = 0;
            sync::event changed;
        };
        auto r = std::make_shared<race>();
        auto attempts = co_await task_scope::here();
        std::size_t started = 0;
        // Failures already answered with the next attempt. Kept across waits, not re-read after
        // each reset: an attempt counts its failure before it signals `changed`, so a snapshot
        // taken after the reset could already include it, and its wake-up would look spurious
        // (the next address then waited a whole stagger).
        std::size_t handled = 0;
        std::exception_ptr outer; // our own cancellation
        try {
            for (;;) {
                if (started < addrs.size()) {
                    attempts.spawn([](std::shared_ptr<race> r, endpoint ep) -> task<void> {
                        try {
                            auto s = co_await connect(ep);
                            std::lock_guard lk(r->m);
                            if (!r->winner)
                                r->winner = std::move(s);
                        } catch (const cancelled_error&) {
                            co_return; // lost the race
                        } catch (...) {
                            std::lock_guard lk(r->m);
                            r->last = std::current_exception();
                            ++r->failed;
                        }
                        r->changed.set();
                    }(r, addrs[started]));
                    ++started;
                }
                for (;;) {
                    r->changed.reset(); // then check, then wait: a change after the check sets it again
                    {
                        std::lock_guard lk(r->m);
                        if (r->winner || r->failed == addrs.size())
                            break;
                        if (r->failed > handled) {
                            handled = r->failed;
                            break; // one failed: the next at once
                        }
                    }
                    if (started == addrs.size()) {
                        co_await r->changed.wait();
                        continue;
                    }
                    auto woke = co_await when_any(r->changed.wait(), sleep_for(stagger));
                    if (woke.index() == 1)
                        break; // the stagger passed: the next attempt
                }
                std::lock_guard lk(r->m);
                if (r->winner || r->failed == addrs.size())
                    break;
            }
        } catch (...) {
            outer = std::current_exception();
        }
        attempts.stop();
        try {
            co_await attempts.join();
        } catch (...) {
        }
        if (outer)
            std::rethrow_exception(outer);
        std::lock_guard lk(r->m);
        if (r->winner)
            co_return std::move(*r->winner);
        std::rethrow_exception(r->last);
    }
};

using tcp_listener = detail::basic_listener<tcp_stream>;

// --- Unix sockets ------------------------------------------------------------

class unix_stream : public detail::stream_socket {
public:
    unix_stream() noexcept = default;
    explicit unix_stream(int fd) : stream_socket(detail::watched_fd(fd, true), true) { detail::set_nonblocking(fd); }
    explicit unix_stream(detail::watched_fd fd) noexcept : stream_socket(std::move(fd), true) {}

    static task<unix_stream> connect(endpoint ep) { co_return unix_stream(co_await detail::connect_fd(ep, SOCK_STREAM)); }
    static task<unix_stream> connect(std::string_view path) { return connect(endpoint::unix_path(path)); }

    // Two connected ends (socketpair).
    static std::pair<unix_stream, unix_stream> pair() {
        int fds[2];
        if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, fds) < 0)
            detail::throw_errno(errno, "socketpair");
        return {unix_stream(detail::watched_fd(fds[0], true)), unix_stream(detail::watched_fd(fds[1], true))};
    }
};

using unix_listener = detail::basic_listener<unix_stream>;

// --- UDP ---------------------------------------------------------------------

class udp_socket {
public:
    udp_socket() noexcept = default;
    // Bound to ep (port 0: any free port).
    explicit udp_socket(const endpoint& ep) : fd_(detail::open_socket(ep.family(), SOCK_DGRAM), true) {
        if (::bind(fd_.fd(), ep.data(), ep.size()) < 0)
            detail::throw_errno(errno, "bind");
    }

    // One datagram; it is sent whole or not at all.
    task<std::size_t> send_to(std::span<const std::byte> buf, endpoint to) {
        for (;;) {
            ssize_t n = ::sendto(fd_.fd(), buf.data(), buf.size(), MSG_NOSIGNAL, to.data(), to.size());
            if (n >= 0)
                co_return static_cast<std::size_t>(n);
            if (errno == EINTR)
                continue;
            if (!detail::would_block(errno))
                detail::throw_errno(errno, "sendto");
            co_await fd_.wait(io_dir::write);
        }
    }
    task<std::size_t> send_to(std::string_view s, endpoint to) { return send_to(std::as_bytes(std::span(s)), to); }

    // One datagram (truncated to buf.size()) and its sender.
    task<std::pair<std::size_t, endpoint>> receive_from(std::span<std::byte> buf) {
        for (;;) {
            sockaddr_storage from{};
            socklen_t len = sizeof from;
            ssize_t n = ::recvfrom(fd_.fd(), buf.data(), buf.size(), 0, reinterpret_cast<sockaddr*>(&from), &len);
            if (n >= 0)
                co_return std::pair{static_cast<std::size_t>(n), endpoint::from(reinterpret_cast<sockaddr*>(&from), len)};
            if (errno == EINTR)
                continue;
            if (!detail::would_block(errno))
                detail::throw_errno(errno, "recvfrom");
            co_await fd_.wait(io_dir::read);
        }
    }
    task<std::pair<std::size_t, endpoint>> receive_from(std::span<char> buf) {
        return receive_from(std::as_writable_bytes(buf));
    }

    void set_broadcast(bool on = true) {
        int v = on;
        if (::setsockopt(fd_.fd(), SOL_SOCKET, SO_BROADCAST, &v, sizeof v) < 0)
            detail::throw_errno(errno, "setsockopt");
    }

    endpoint local_endpoint() const { return detail::name_of(fd_.fd(), false); }
    bool is_open() const noexcept { return fd_.is_open(); }
    int native_handle() const noexcept { return fd_.fd(); }
    void close() noexcept { fd_.close(); }

private:
    detail::watched_fd fd_;
};

// --- descriptor --------------------------------------------------------------

// Any non-blocking file descriptor: a pipe, an eventfd, a tty, a library's
// notification fd. readable() / writable() are level-triggered: they return
// at once while the fd is ready, however it got there. read / write as on
// a stream (with read(2) / write(2)). Doesn't own the fd unless told to.
// Regular files are always "ready" to the kernel: use <siesta/fs.hpp>.
class descriptor : public detail::byte_stream {
public:
    enum ownership : bool { borrow = false, adopt = true };

    descriptor() noexcept = default;
    explicit descriptor(int fd, ownership own = borrow) : byte_stream(detail::watched_fd(fd, own), false) {}

    task<void> readable() { return ready(POLLIN, io_dir::read); }
    task<void> writable() { return ready(POLLOUT, io_dir::write); }

private:
    task<void> ready(short events, io_dir dir) {
        for (;;) {
            pollfd p{fd_.fd(), events, 0};
            if (::poll(&p, 1, 0) > 0)
                co_return; // ready, or an error / hang-up the caller's syscall will report
            co_await fd_.wait(dir);
        }
    }
};

} // namespace net
} // namespace siesta
