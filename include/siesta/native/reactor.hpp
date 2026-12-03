#pragma once
// I/O readiness for siesta's own runtime (Linux: epoll, edge-triggered).
//
// A descriptor is registered once, for both directions. Each direction has
// one slot that the poller and the waiter race on with a single CAS:
//
//   empty    nobody waits, no readiness seen
//   ready    readiness arrived while nobody waited; the next wait completes
//            at once (it may be stale: the caller retries its syscall and
//            waits again on EAGAIN)
//   waiter   a pending wait; whoever takes it out (poller: ready, cancel or
//            close: not ready) completes it
//
// So waiting, cancelling and polling never lock. One thread polls a
// reactor at a time: an event_loop polls its own (inline, between and
// instead of sleeping); a thread_pool polls its on the helper thread that
// also runs its timers.
//
// Lifetime: a descriptor is reference-counted (its owner, each wait, and
// the epoll registration). The registration's reference is dropped by the
// polling thread after the batch of events it may appear in, so a socket
// closed on another thread never leaves a dangling pointer in a batch.
// The reactor itself is reference-counted too (its context and each live
// descriptor): a context that goes away orphans it, and it lives on, with
// nobody polling it, until its last socket moves elsewhere or closes.

#include <siesta/native/parker.hpp>
#include <siesta/native/queue.hpp>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <exception>
#include <optional>
#include <system_error>

#if defined(__linux__)
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#define SIESTA_NATIVE_IO 1
#endif

namespace siesta::detail::native {

enum class io_dir : unsigned char { read = 0, write = 1 };

namespace detail {

#if defined(SIESTA_NATIVE_IO)

struct descriptor;

// A pending wait. fire() queues it on the executor its callback runs on.
struct io_wait : op {
    std::atomic<std::uint32_t> refs{2}; // its handle's + the slot's (which goes with the queued op)
    bool ready = false;                 // written by whoever took it from the slot, before fire()
    io_dir dir = io_dir::read;
    descriptor* d = nullptr;

    virtual ~io_wait();
    virtual void fire() noexcept = 0;
    void retain() noexcept { refs.fetch_add(1, std::memory_order_relaxed); }
    void release() noexcept {
        if (refs.fetch_sub(1, std::memory_order_acq_rel) == 1)
            delete this;
    }
};

class reactor;

struct descriptor : cached {
    static constexpr std::uintptr_t empty = 0, ready = 1;

    int fd = -1;
    reactor* owner = nullptr;
    std::atomic<std::uintptr_t> slots[2]{};
    std::atomic<std::uint32_t> refs{2}; // the owner's + the epoll registration's
    descriptor* next_retired = nullptr;

    void retain() noexcept { refs.fetch_add(1, std::memory_order_relaxed); }
    void release() noexcept {
        if (refs.fetch_sub(1, std::memory_order_acq_rel) == 1)
            delete this;
    }

    // Poller: readiness for one direction.
    void signal(io_dir dir) noexcept {
        auto& s = slots[static_cast<int>(dir)];
        std::uintptr_t v = s.load(std::memory_order_acquire);
        for (;;) {
            if (v == ready)
                return;
            if (s.compare_exchange_weak(v, v == empty ? ready : empty, std::memory_order_acq_rel,
                                        std::memory_order_acquire)) {
                if (v != empty) {
                    auto* w = reinterpret_cast<io_wait*>(v);
                    w->ready = true;
                    w->fire();
                }
                return;
            }
        }
    }

    // Waiter: false if readiness was already recorded (the caller completes
    // w at once).
    bool arm(io_dir dir, io_wait* w) noexcept {
        auto& s = slots[static_cast<int>(dir)];
        std::uintptr_t v = s.load(std::memory_order_acquire);
        for (;;) {
            if (v == ready) {
                if (s.compare_exchange_weak(v, empty, std::memory_order_acq_rel, std::memory_order_acquire))
                    return false;
            } else if (v != empty) {
                std::terminate(); // two waits in one direction: checked by the caller first
            } else if (s.compare_exchange_weak(v, reinterpret_cast<std::uintptr_t>(w), std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
                return true;
            }
        }
    }

    bool busy(io_dir dir) const noexcept { return slots[static_cast<int>(dir)].load(std::memory_order_acquire) > ready; }

    // Takes w out if it is still pending: the caller completes it.
    bool disarm(io_wait* w) noexcept {
        auto v = reinterpret_cast<std::uintptr_t>(w);
        return slots[static_cast<int>(w->dir)].compare_exchange_strong(v, empty, std::memory_order_acq_rel);
    }

    // Close: completes whatever waits, with ready == false.
    void cancel_all() noexcept {
        for (auto& s : slots) {
            std::uintptr_t v = s.load(std::memory_order_acquire);
            while (v > ready && !s.compare_exchange_weak(v, empty, std::memory_order_acq_rel, std::memory_order_acquire))
                ;
            if (v > ready) {
                auto* w = reinterpret_cast<io_wait*>(v);
                w->ready = false;
                w->fire();
            }
        }
    }
};

inline io_wait::~io_wait() {
    if (d)
        d->release();
}

class reactor {
public:
    reactor() {
        ep_ = ::epoll_create1(EPOLL_CLOEXEC);
        if (ep_ < 0)
            throw std::system_error(errno, std::system_category(), "epoll_create1");
        ev_ = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (ev_ < 0) {
            int e = errno;
            ::close(ep_);
            throw std::system_error(e, std::system_category(), "eventfd");
        }
        epoll_event e{};
        e.events = EPOLLIN; // level-triggered: read when reported
        e.data.ptr = nullptr;
        if (::epoll_ctl(ep_, EPOLL_CTL_ADD, ev_, &e) < 0) {
            int err = errno;
            ::close(ev_);
            ::close(ep_);
            throw std::system_error(err, std::system_category(), "epoll_ctl");
        }
    }
    reactor(const reactor&) = delete;
    reactor& operator=(const reactor&) = delete;
    ~reactor() {
        free_retired();
        ::close(ev_);
        ::close(ep_);
    }

    void retain() noexcept { refs_.fetch_add(1, std::memory_order_relaxed); }
    void release() noexcept {
        if (refs_.fetch_sub(1, std::memory_order_acq_rel) == 1)
            delete this;
    }
    // Its context is gone: nobody polls it any more.
    void orphan() noexcept {
        orphaned_.store(true, std::memory_order_release);
        release();
    }
    bool orphaned() const noexcept { return orphaned_.load(std::memory_order_acquire); }

    // Watches fd (non-blocking, not owned) in both directions. The
    // descriptor holds a reference to the reactor until remove().
    descriptor* add(int fd) {
        auto* d = new descriptor;
        d->fd = fd;
        d->owner = this;
        epoll_event e{};
        e.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLPRI | EPOLLET;
        e.data.ptr = d;
        if (::epoll_ctl(ep_, EPOLL_CTL_ADD, fd, &e) < 0) {
            int err = errno;
            delete d;
            throw std::system_error(err, std::system_category(), "epoll_ctl");
        }
        registered_.fetch_add(1, std::memory_order_relaxed);
        retain();
        return d;
    }

    // Stops watching (any thread). Pending waits complete with ready == false.
    // The registration's reference is dropped by the poller (or when the
    // reactor goes). Drops the descriptor's reference to the reactor: the
    // caller must not touch it afterwards.
    void remove(descriptor* d) noexcept {
        ::epoll_ctl(ep_, EPOLL_CTL_DEL, d->fd, nullptr);
        d->cancel_all();
        registered_.fetch_sub(1, std::memory_order_relaxed);
        descriptor* t = retired_.load(std::memory_order_relaxed);
        do
            d->next_retired = t;
        while (!retired_.compare_exchange_weak(t, d, std::memory_order_release, std::memory_order_relaxed));
        release();
    }

    // Anything registered: worth polling without sleeping.
    bool active() const noexcept { return registered_.load(std::memory_order_relaxed) != 0; }

    // Wakes the poller (any thread). Writes the eventfd once until polled.
    void notify() noexcept {
        if (!signalled_.exchange(true, std::memory_order_seq_cst)) {
            std::uint64_t one = 1;
            [[maybe_unused]] auto n = ::write(ev_, &one, sizeof one);
        }
    }

    // One thread at a time. Waits until readiness, notify() or the deadline
    // (nullopt: no deadline; a past one: just looks). Returns the number of
    // descriptor events (each completes up to two waits).
    std::size_t poll(std::optional<clock::time_point> deadline) {
        epoll_event evs[128];
        int n = wait(evs, 128, deadline);
        std::size_t count = 0;
        for (int i = 0; i < n; ++i) {
            auto* d = static_cast<descriptor*>(evs[i].data.ptr);
            if (!d) {
                std::uint64_t v;
                [[maybe_unused]] auto r = ::read(ev_, &v, sizeof v);
                // After the read: a notify() in between sees `true` and
                // skips its write, but this thread is awake and re-checks.
                signalled_.store(false, std::memory_order_seq_cst);
                continue;
            }
            ++count;
            std::uint32_t e = evs[i].events;
            if (e & (EPOLLIN | EPOLLRDHUP | EPOLLPRI | EPOLLHUP | EPOLLERR))
                d->signal(io_dir::read);
            if (e & (EPOLLOUT | EPOLLHUP | EPOLLERR))
                d->signal(io_dir::write);
        }
        free_retired(); // none of them can still be in a batch
        return count;
    }

private:
    int wait(epoll_event* evs, int max, std::optional<clock::time_point> deadline) {
        for (;;) {
            int n;
            if (!deadline) {
                n = ::epoll_wait(ep_, evs, max, -1);
            } else {
                auto left = *deadline - clock::now();
                if (left <= clock::duration::zero()) {
                    n = ::epoll_wait(ep_, evs, max, 0);
                } else {
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 35))
                    if (pwait2_) { // nanosecond timeouts (Linux 5.11)
                        auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(left).count();
                        timespec ts{static_cast<time_t>(ns / 1'000'000'000), static_cast<long>(ns % 1'000'000'000)};
                        n = ::epoll_pwait2(ep_, evs, max, &ts, nullptr);
                        if (n < 0 && errno == ENOSYS) {
                            pwait2_ = false;
                            continue;
                        }
                    } else
#endif
                    {
                        auto ms = std::chrono::ceil<std::chrono::milliseconds>(left).count();
                        n = ::epoll_wait(ep_, evs, max, ms > 1'000'000 ? 1'000'000 : static_cast<int>(ms));
                    }
                }
            }
            if (n >= 0)
                return n;
            if (errno != EINTR)
                return 0;
            if (deadline && clock::now() >= *deadline)
                return 0;
        }
    }

    void free_retired() noexcept {
        for (descriptor* d = retired_.exchange(nullptr, std::memory_order_acquire); d;)
            std::exchange(d, d->next_retired)->release();
    }

    int ep_ = -1;
    int ev_ = -1;
    bool pwait2_ = true;
    std::atomic<long> refs_{1}; // the context's + one per live descriptor
    std::atomic<bool> orphaned_{false};
    std::atomic<bool> signalled_{false};
    std::atomic<std::size_t> registered_{0};
    std::atomic<descriptor*> retired_{nullptr};
};

#endif // SIESTA_NATIVE_IO

} // namespace detail
} // namespace siesta::detail::native
