#pragma once
// Files as tasks (POSIX; io_uring on Linux when the kernel allows it).
//
//   auto f = co_await fs::file::open("data.bin", fs::open_mode::read);
//   std::size_t n = co_await f.read_at(offset, buf);      // one read; 0 at end of file
//   co_await f.write_at(offset, data);                     // all of it
//   co_await f.read(buf) / f.write(data)                   // at the file's own position
//   co_await f.sync();
//   std::string s = co_await fs::read_file("config.toml");
//   co_await fs::write_file("out.txt", s);
//
// Regular files can't be waited on with epoll (the kernel always calls
// them ready, and then blocks on the disk). Two engines do the work:
//
//   io_uring  the kernel performs reads, writes and fsyncs asynchronously;
//             one helper thread submits them and collects completions.
//             Used when io_uring_setup works (Linux 5.6+, and not disabled
//             by kernel.io_uring_disabled or a seccomp filter).
//   threads   the blocking pool (siesta::blocking) runs pread / pwrite.
//
// fs::engine() tells which one is in use; SIESTA_FS_ENGINE=threads forces
// the second. Opening, closing and fstat are quick metadata calls and run
// on the blocking pool / inline either way.
//
// Cancellation: an operation not started yet is dropped; one in flight is
// cancelled where the kernel can (io_uring: IORING_OP_ASYNC_CANCEL), and
// the task resumes only once the kernel is done with its buffer, with
// cancelled_error. Errors are std::system_error with the errno.

#include <siesta/blocking.hpp>
#include <siesta/cache.hpp>
#include <siesta/core.hpp>
#include <siesta/errors.hpp>
#include <siesta/task.hpp>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#if defined(__linux__) && __has_include(<linux/io_uring.h>)
#include <linux/io_uring.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#define SIESTA_FS_URING 1
#endif

#include <algorithm>
#include <atomic>
#include <exception>
#include <filesystem>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>

namespace siesta::fs {

enum class open_mode : unsigned {
    read = 1,
    write = 2,
    read_write = 3,
    create = 4,    // create if missing
    truncate = 8,  // empty it first
    append = 16,   // write() goes to the end (write_at still writes where it's told)
    exclusive = 32 // with create: fail if it exists
};
constexpr open_mode operator|(open_mode a, open_mode b) noexcept {
    return static_cast<open_mode>(static_cast<unsigned>(a) | static_cast<unsigned>(b));
}
constexpr bool has(open_mode m, open_mode f) noexcept { return (static_cast<unsigned>(m) & static_cast<unsigned>(f)) != 0; }

namespace detail {

[[noreturn]] inline void throw_errno(int e, const char* what) {
    throw std::system_error(e, std::generic_category(), what);
}

#if defined(SIESTA_FS_URING)

// --- the io_uring engine -------------------------------------------------------
//
// One ring per process, owned by one helper thread: only it touches the
// submission and completion queues, so they need no lock. Other threads
// hand requests over through a lock-free stack and an eventfd that the
// helper keeps a poll armed on.

struct uring_req : siesta::detail::cache::cached {
    enum kind_t : std::uint8_t { io, cancel } kind = io;
    std::uint8_t opcode = 0;
    int fd = -1;
    std::uint64_t addr = 0;
    std::uint32_t len = 0;
    std::uint64_t off = 0;
    std::uint32_t op_flags = 0;
    uring_req* next = nullptr;
    uring_req* target = nullptr;       // cancel: the request to cancel (a reference is held)
    bool completed = false;            // helper thread only
    std::atomic<std::uint32_t> refs{1};

    virtual void done(int /*res*/) noexcept {}
    virtual ~uring_req() = default;
    void retain() noexcept { refs.fetch_add(1, std::memory_order_relaxed); }
    void release() noexcept {
        if (refs.fetch_sub(1, std::memory_order_acq_rel) == 1)
            delete this;
    }
};

class uring {
public:
    // The process's ring, or nullptr when io_uring can't be used.
    static uring* get() {
        static uring* u = [] () -> uring* {
            if (const char* e = std::getenv("SIESTA_FS_ENGINE"); e && std::string_view(e) == "threads")
                return nullptr;
            auto* r = new uring;
            if (!r->ok_) {
                delete r;
                return nullptr;
            }
            r->start();
            return r; // never destroyed: its thread runs until exit
        }();
        return u;
    }

    bool supports(std::uint8_t op) const noexcept { return op < 64 && (ops_ >> op & 1); }

    // Any thread. The request's done() runs on the helper thread.
    void submit(uring_req* r) noexcept {
        uring_req* t = queue_.load(std::memory_order_relaxed);
        do
            r->next = t;
        while (!queue_.compare_exchange_weak(t, r, std::memory_order_release, std::memory_order_relaxed));
        if (!signalled_.exchange(true, std::memory_order_acq_rel)) {
            std::uint64_t one = 1;
            [[maybe_unused]] auto n = ::write(ev_, &one, sizeof one);
        }
    }

    // Any thread: cancel r if it is still in flight (r stays referenced until then).
    void cancel(uring_req* r) noexcept {
        uring_req* c;
        try {
            c = new uring_req;
        } catch (...) {
            return; // the operation just completes normally
        }
        c->kind = uring_req::cancel;
        r->retain();
        c->target = r;
        submit(c);
    }

private:
    static constexpr std::uint64_t wake_tag = 1, cancel_tag = 2; // user_data that isn't a request

    uring() {
        io_uring_params p{};
        fd_ = static_cast<int>(::syscall(__NR_io_uring_setup, 256, &p));
        if (fd_ < 0)
            return;
        sq_entries_ = p.sq_entries;
        cq_entries_ = p.cq_entries;
        std::size_t sq_size = p.sq_off.array + p.sq_entries * sizeof(std::uint32_t);
        std::size_t cq_size = p.cq_off.cqes + p.cq_entries * sizeof(io_uring_cqe);
        bool single = p.features & IORING_FEAT_SINGLE_MMAP;
        if (single)
            sq_size = cq_size = std::max(sq_size, cq_size);
        sq_map_ = ::mmap(nullptr, sq_size, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd_, IORING_OFF_SQ_RING);
        if (sq_map_ == MAP_FAILED) {
            fail();
            return;
        }
        sq_map_size_ = sq_size;
        cq_map_ = single ? sq_map_
                         : ::mmap(nullptr, cq_size, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd_,
                                  IORING_OFF_CQ_RING);
        if (cq_map_ == MAP_FAILED) {
            fail();
            return;
        }
        cq_map_size_ = single ? 0 : cq_size;
        sqes_size_ = p.sq_entries * sizeof(io_uring_sqe);
        sqes_ = static_cast<io_uring_sqe*>(::mmap(nullptr, sqes_size_, PROT_READ | PROT_WRITE,
                                                  MAP_SHARED | MAP_POPULATE, fd_, IORING_OFF_SQES));
        if (sqes_ == MAP_FAILED) {
            sqes_ = nullptr;
            fail();
            return;
        }
        auto* sq = static_cast<char*>(sq_map_);
        auto* cq = static_cast<char*>(cq_map_);
        sq_head_ = reinterpret_cast<std::uint32_t*>(sq + p.sq_off.head);
        sq_tail_ = reinterpret_cast<std::uint32_t*>(sq + p.sq_off.tail);
        sq_mask_ = *reinterpret_cast<std::uint32_t*>(sq + p.sq_off.ring_mask);
        sq_array_ = reinterpret_cast<std::uint32_t*>(sq + p.sq_off.array);
        cq_head_ = reinterpret_cast<std::uint32_t*>(cq + p.cq_off.head);
        cq_tail_ = reinterpret_cast<std::uint32_t*>(cq + p.cq_off.tail);
        cq_mask_ = *reinterpret_cast<std::uint32_t*>(cq + p.cq_off.ring_mask);
        cqes_ = reinterpret_cast<io_uring_cqe*>(cq + p.cq_off.cqes);

        // Which operations this kernel has (IORING_REGISTER_PROBE: 5.6+).
        constexpr unsigned n_ops = 64;
        alignas(io_uring_probe) unsigned char buf[sizeof(io_uring_probe) + n_ops * sizeof(io_uring_probe_op)] = {};
        auto* probe = reinterpret_cast<io_uring_probe*>(buf);
        if (::syscall(__NR_io_uring_register, fd_, IORING_REGISTER_PROBE, probe, n_ops) < 0) {
            fail();
            return;
        }
        for (unsigned i = 0; i <= probe->last_op && i < n_ops; ++i)
            if (probe->ops[i].flags & IO_URING_OP_SUPPORTED)
                ops_ |= std::uint64_t(1) << i;
        if (!supports(IORING_OP_READ) || !supports(IORING_OP_WRITE) || !supports(IORING_OP_POLL_ADD)) {
            fail();
            return;
        }

        ev_ = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (ev_ < 0) {
            fail();
            return;
        }
        ok_ = true;
    }

    void fail() noexcept {
        if (sqes_)
            ::munmap(sqes_, sqes_size_);
        if (cq_map_ && cq_map_ != MAP_FAILED && cq_map_ != sq_map_)
            ::munmap(cq_map_, cq_map_size_);
        if (sq_map_ && sq_map_ != MAP_FAILED)
            ::munmap(sq_map_, sq_map_size_);
        if (fd_ >= 0)
            ::close(fd_);
        fd_ = -1;
    }

    void start() {
        std::thread([this] { drive(); }).detach();
    }

    // Helper thread only.
    io_uring_sqe* next_sqe() noexcept {
        std::uint32_t tail = *sq_tail_;
        std::uint32_t head = std::atomic_ref<std::uint32_t>(*sq_head_).load(std::memory_order_acquire);
        if (tail - head >= sq_entries_)
            return nullptr;
        std::uint32_t idx = tail & sq_mask_;
        io_uring_sqe* sqe = &sqes_[idx];
        std::memset(sqe, 0, sizeof *sqe);
        sq_array_[idx] = idx;
        std::atomic_ref<std::uint32_t>(*sq_tail_).store(tail + 1, std::memory_order_release);
        ++to_submit_;
        return sqe;
    }

    bool fill(uring_req* r) noexcept {
        if (r->kind == uring_req::cancel) {
            if (!r->target->completed) {
                io_uring_sqe* sqe = next_sqe();
                if (!sqe)
                    return false;
                sqe->opcode = IORING_OP_ASYNC_CANCEL;
                sqe->fd = -1;
                sqe->addr = reinterpret_cast<std::uint64_t>(r->target);
                sqe->user_data = cancel_tag;
                ++in_flight_;
            }
            r->target->release();
            r->release();
            return true;
        }
        if (in_flight_ >= cq_entries_)
            return false; // the completion queue could overflow: wait for some to finish
        io_uring_sqe* sqe = next_sqe();
        if (!sqe)
            return false;
        sqe->opcode = r->opcode;
        sqe->fd = r->fd;
        sqe->addr = r->addr;
        sqe->len = r->len;
        sqe->off = r->off;
        sqe->rw_flags = static_cast<int>(r->op_flags);
        sqe->user_data = reinterpret_cast<std::uint64_t>(r);
        ++in_flight_;
        return true;
    }

    void arm_wake() noexcept {
        io_uring_sqe* sqe = next_sqe();
        if (!sqe)
            return; // next round
        sqe->opcode = IORING_OP_POLL_ADD;
        sqe->fd = ev_;
        sqe->poll32_events = POLLIN;
        sqe->user_data = wake_tag;
        ++in_flight_;
        wake_armed_ = true;
    }

    void drive() {
        uring_req* backlog = nullptr; // FIFO of requests that didn't fit yet
        uring_req* backlog_tail = nullptr;
        for (;;) {
            // New requests, oldest first, behind the backlog.
            uring_req* fresh = nullptr;
            for (auto* r = queue_.exchange(nullptr, std::memory_order_acquire); r;) {
                auto* n = r->next;
                r->next = fresh;
                fresh = r;
                r = n;
            }
            if (fresh) {
                if (backlog_tail)
                    backlog_tail->next = fresh;
                else
                    backlog = fresh;
                for (backlog_tail = fresh; backlog_tail->next;)
                    backlog_tail = backlog_tail->next;
            }
            if (!wake_armed_)
                arm_wake();
            while (backlog && fill(backlog)) {
                backlog = backlog->next;
                if (!backlog)
                    backlog_tail = nullptr;
            }

            int n = static_cast<int>(::syscall(__NR_io_uring_enter, fd_, to_submit_, 1, IORING_ENTER_GETEVENTS, nullptr, 0));
            if (n >= 0)
                to_submit_ -= std::min<std::uint32_t>(to_submit_, static_cast<std::uint32_t>(n));
            else if (errno != EINTR && errno != EBUSY && errno != EAGAIN)
                std::terminate(); // the ring is unusable: nothing sane left to do

            std::uint32_t head = *cq_head_;
            std::uint32_t tail = std::atomic_ref<std::uint32_t>(*cq_tail_).load(std::memory_order_acquire);
            for (; head != tail; ++head) {
                io_uring_cqe& cqe = cqes_[head & cq_mask_];
                --in_flight_;
                if (cqe.user_data == wake_tag) {
                    std::uint64_t v;
                    [[maybe_unused]] auto r = ::read(ev_, &v, sizeof v);
                    signalled_.store(false, std::memory_order_release); // after the read; requests are taken next round
                    wake_armed_ = false;
                } else if (cqe.user_data != cancel_tag) {
                    auto* r = reinterpret_cast<uring_req*>(cqe.user_data);
                    r->completed = true;
                    r->done(cqe.res);
                    r->release();
                }
            }
            std::atomic_ref<std::uint32_t>(*cq_head_).store(head, std::memory_order_release);
        }
    }

    bool ok_ = false;
    int fd_ = -1;
    int ev_ = -1;
    std::uint64_t ops_ = 0;
    void* sq_map_ = nullptr;
    void* cq_map_ = nullptr;
    std::size_t sq_map_size_ = 0, cq_map_size_ = 0, sqes_size_ = 0;
    io_uring_sqe* sqes_ = nullptr;
    io_uring_cqe* cqes_ = nullptr;
    std::uint32_t *sq_head_ = nullptr, *sq_tail_ = nullptr, *sq_array_ = nullptr;
    std::uint32_t *cq_head_ = nullptr, *cq_tail_ = nullptr;
    std::uint32_t sq_mask_ = 0, cq_mask_ = 0, sq_entries_ = 0, cq_entries_ = 0;
    std::uint32_t to_submit_ = 0, in_flight_ = 0;
    bool wake_armed_ = false;
    std::atomic<uring_req*> queue_{nullptr};
    std::atomic<bool> signalled_{false};
};

template <class R>
struct uring_req_for final : uring_req {
    siesta::detail::completer<R> c;
    explicit uring_req_for(siesta::detail::completer<R> cc) : c(std::move(cc)) {}
    void done(int res) noexcept override {
        siesta::detail::completer<R> d(std::move(c));
        if (res == -ECANCELED)
            d.set_error(siesta::detail::cancelled_ptr());
        else
            d.set_value(res);
    }
};

// One io_uring operation; returns its result (a byte count, or -errno).
inline auto uring_call(uring* u, std::uint8_t opcode, int fd, const void* addr, std::uint32_t len, std::uint64_t off) {
    return siesta::detail::suspend<int>(cancel_mode::wait, [=](siesta::detail::completer<int> c) {
        auto* r = new uring_req_for<int>(std::move(c));
        r->opcode = opcode;
        r->fd = fd;
        r->addr = reinterpret_cast<std::uint64_t>(addr);
        r->len = len;
        r->off = off;
        r->retain(); // the cancel hook's reference
        u->submit(r);
        struct hook {
            uring* u;
            uring_req* r;
            hook(uring* uu, uring_req* rr) noexcept : u(uu), r(rr) {}
            hook(const hook& o) noexcept : u(o.u), r(o.r) { r->retain(); }
            hook& operator=(const hook&) = delete;
            ~hook() { r->release(); }
            void operator()() const noexcept { u->cancel(r); }
        };
        return hook(u, r);
    });
}

#endif // SIESTA_FS_URING

} // namespace detail

// "io_uring" or "threads": the engine that performs reads and writes.
inline const char* engine() noexcept {
#if defined(SIESTA_FS_URING)
    if (detail::uring::get())
        return "io_uring";
#endif
    return "threads";
}

class file {
public:
    file() noexcept = default;
    explicit file(int fd, bool append = false) noexcept : fd_(fd), append_(append) {} // adopts fd
    file(file&& o) noexcept : fd_(std::exchange(o.fd_, -1)), pos_(o.pos_), append_(o.append_) {}
    file& operator=(file&& o) noexcept {
        if (this != &o) {
            close();
            fd_ = std::exchange(o.fd_, -1);
            pos_ = o.pos_;
            append_ = o.append_;
        }
        return *this;
    }
    ~file() { close(); }

    static task<file> open(std::filesystem::path path, open_mode mode = open_mode::read, unsigned perms = 0644) {
        int flags = O_CLOEXEC;
        bool r = has(mode, open_mode::read), w = has(mode, open_mode::write) || has(mode, open_mode::append);
        flags |= r && w ? O_RDWR : w ? O_WRONLY : O_RDONLY;
        if (has(mode, open_mode::create))
            flags |= O_CREAT;
        if (has(mode, open_mode::truncate))
            flags |= O_TRUNC;
        if (has(mode, open_mode::append))
            flags |= O_APPEND;
        if (has(mode, open_mode::exclusive))
            flags |= O_EXCL;
        int fd = co_await blocking([&path, flags, perms] {
            int f;
            do
                f = ::open(path.c_str(), flags, perms);
            while (f < 0 && errno == EINTR);
            if (f < 0)
                detail::throw_errno(errno, "open");
            return f;
        });
        co_return file(fd, has(mode, open_mode::append));
    }

    // One read at `offset`: up to buf.size() bytes, 0 at end of file.
    task<std::size_t> read_at(std::uint64_t offset, std::span<std::byte> buf) {
        co_return co_await pread_op(offset, buf);
    }
    task<std::size_t> read_at(std::uint64_t offset, std::span<char> buf) {
        return read_at(offset, std::as_writable_bytes(buf));
    }

    // Writes all of buf at `offset`.
    task<void> write_at(std::uint64_t offset, std::span<const std::byte> buf) {
        while (!buf.empty()) {
            std::size_t n = co_await pwrite_op(offset, buf);
            offset += n;
            buf = buf.subspan(n);
        }
    }
    task<void> write_at(std::uint64_t offset, std::string_view s) { return write_at(offset, std::as_bytes(std::span(s))); }

    // At the file's own position, which they advance. read() fills buf or
    // stops at end of file; write() writes it all (at the end, in append mode).
    task<std::size_t> read(std::span<std::byte> buf) {
        std::size_t got = 0;
        while (got < buf.size()) {
            std::size_t n = co_await pread_op(pos_, buf.subspan(got));
            if (n == 0)
                break;
            got += n;
            pos_ += n;
        }
        co_return got;
    }
    task<std::size_t> read(std::span<char> buf) { return read(std::as_writable_bytes(buf)); }

    task<void> write(std::span<const std::byte> buf) {
        while (!buf.empty()) {
            std::size_t n = co_await pwrite_op(append_ ? append_offset : pos_, buf);
            if (!append_)
                pos_ += n;
            buf = buf.subspan(n);
        }
    }
    task<void> write(std::string_view s) { return write(std::as_bytes(std::span(s))); }

    void seek(std::uint64_t pos) noexcept { pos_ = pos; }
    std::uint64_t position() const noexcept { return pos_; }

    std::uint64_t size() const {
        struct stat st{};
        if (::fstat(fd_, &st) < 0)
            detail::throw_errno(errno, "fstat");
        return static_cast<std::uint64_t>(st.st_size);
    }

    // Data and metadata to the disk (fsync).
    task<void> sync() {
#if defined(SIESTA_FS_URING)
        if (auto* u = detail::uring::get(); u && u->supports(IORING_OP_FSYNC)) {
            int r = co_await detail::uring_call(u, IORING_OP_FSYNC, fd_, nullptr, 0, 0);
            if (r < 0)
                detail::throw_errno(-r, "fsync");
            co_return;
        }
#endif
        co_await blocking([fd = fd_] {
            if (::fsync(fd) < 0)
                detail::throw_errno(errno, "fsync");
        });
    }

    bool is_open() const noexcept { return fd_ >= 0; }
    int native_handle() const noexcept { return fd_; }
    void close() noexcept {
        if (fd_ >= 0)
            ::close(std::exchange(fd_, -1));
    }
    int release() noexcept { return std::exchange(fd_, -1); }

private:
    static constexpr std::uint64_t append_offset = ~std::uint64_t(0); // "the current end" (O_APPEND)

    // At most 1 GiB per operation (a single read / write may not take more).
    static std::uint32_t chunk(std::size_t n) noexcept { return static_cast<std::uint32_t>(std::min<std::size_t>(n, 1u << 30)); }

    task<std::size_t> pread_op(std::uint64_t offset, std::span<std::byte> buf) {
#if defined(SIESTA_FS_URING)
        if (auto* u = detail::uring::get()) {
            for (;;) {
                int r = co_await detail::uring_call(u, IORING_OP_READ, fd_, buf.data(), chunk(buf.size()), offset);
                if (r >= 0)
                    co_return static_cast<std::size_t>(r);
                if (r != -EINTR && r != -EAGAIN)
                    detail::throw_errno(-r, "read");
            }
        }
#endif
        co_return co_await blocking([fd = fd_, offset, buf] {
            for (;;) {
                ssize_t r = ::pread(fd, buf.data(), chunk(buf.size()), static_cast<off_t>(offset));
                if (r >= 0)
                    return static_cast<std::size_t>(r);
                if (errno != EINTR)
                    detail::throw_errno(errno, "read");
            }
        });
    }

    task<std::size_t> pwrite_op(std::uint64_t offset, std::span<const std::byte> buf) {
#if defined(SIESTA_FS_URING)
        if (auto* u = detail::uring::get()) {
            for (;;) {
                int r = co_await detail::uring_call(u, IORING_OP_WRITE, fd_, buf.data(), chunk(buf.size()), offset);
                if (r >= 0)
                    co_return static_cast<std::size_t>(r);
                if (r != -EINTR && r != -EAGAIN)
                    detail::throw_errno(-r, "write");
            }
        }
#endif
        co_return co_await blocking([fd = fd_, offset, buf] {
            for (;;) {
                ssize_t r = offset == append_offset ? ::write(fd, buf.data(), chunk(buf.size()))
                                                    : ::pwrite(fd, buf.data(), chunk(buf.size()), static_cast<off_t>(offset));
                if (r >= 0)
                    return static_cast<std::size_t>(r);
                if (errno != EINTR)
                    detail::throw_errno(errno, "write");
            }
        });
    }

    int fd_ = -1;
    std::uint64_t pos_ = 0;
    bool append_ = false;
};

// The whole file.
inline constexpr struct read_file_fn {
    task<std::string> operator()(std::filesystem::path path) const {
        auto f = co_await file::open(std::move(path));
        std::string out;
        std::size_t hint = static_cast<std::size_t>(f.size());
        out.resize(hint ? hint : 4096);
        std::size_t got = 0;
        for (;;) {
            if (got == out.size())
                out.resize(out.size() * 2); // it grew meanwhile
            std::size_t n = co_await f.read_at(got, std::span<char>(out).subspan(got));
            if (n == 0)
                break;
            got += n;
        }
        out.resize(got);
        co_return out;
    }
} read_file{};

// Creates or replaces the file with `data`.
inline constexpr struct write_file_fn {
    task<void> operator()(std::filesystem::path path, std::string_view data) const {
        auto f = co_await file::open(std::move(path), open_mode::write | open_mode::create | open_mode::truncate);
        co_await f.write_at(0, data);
    }
} write_file{};

} // namespace siesta::fs
