#pragma once
// An event count for sleeping threads: read prepare(), re-check your
// condition, then wait(seen). Any wake_*() after prepare() makes wait()
// return at once, so a wake-up between the check and the sleep is not lost.
// Linux: a futex. Elsewhere: a mutex and condition variable (only the
// sleep/wake path uses them, never a post).

#include <atomic>
#include <chrono>
#include <cstdint>
#include <optional>

#if defined(__linux__)
#include <climits>
#include <ctime>
#include <linux/futex.h>
#include <sys/syscall.h>
#include <unistd.h>
#else
#include <condition_variable>
#include <mutex>
#endif

#if defined(__x86_64__) || defined(__i386__) || defined(_M_X64) || defined(_M_IX86)
#include <immintrin.h>
#endif

#ifndef SIESTA_SPIN_US
#define SIESTA_SPIN_US 20
#endif

namespace siesta::detail::native::detail {

using clock = std::chrono::steady_clock;

// How long an idle thread polls for work before it sleeps in the kernel.
// Waking a sleeping thread costs several microseconds on both sides; a short
// spin catches the work that arrives right after (a completion from another
// thread, the next item of a stream). 0 disables it.
inline constexpr std::chrono::microseconds spin_time{SIESTA_SPIN_US};

inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__) || defined(_M_X64) || defined(_M_IX86)
    _mm_pause();
#elif defined(__aarch64__) || defined(__arm__)
    __asm__ __volatile__("yield");
#endif
}

// Calls ready() until it returns true or `until`, with exponentially
// growing pauses in between (1, 2, 4 ... 256): a few dozen looks per spin,
// so a spinning thread doesn't keep pulling the cache lines that busy
// threads are writing.
template <class F>
bool spin_until(clock::time_point until, F ready) {
    if (spin_time.count() == 0)
        return false;
    for (unsigned pauses = 1;; pauses = pauses < 256 ? pauses * 2 : pauses) {
        if (ready())
            return true;
        for (unsigned i = 0; i < pauses; ++i)
            cpu_relax();
        if (clock::now() >= until)
            return ready();
    }
}

class parker {
    std::atomic<std::uint32_t> word_{0};
#if !defined(__linux__)
    std::mutex m_;
    std::condition_variable cv_;
#endif

public:
    std::uint32_t prepare() const noexcept { return word_.load(std::memory_order_seq_cst); }

#if defined(__linux__)
    // steady_clock is CLOCK_MONOTONIC on Linux; FUTEX_WAIT_BITSET takes an
    // absolute deadline on that clock.
    void wait(std::uint32_t seen, std::optional<clock::time_point> deadline) noexcept {
        static_assert(sizeof(word_) == sizeof(std::uint32_t));
        auto* addr = reinterpret_cast<std::uint32_t*>(&word_);
        if (deadline) {
            auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(deadline->time_since_epoch()).count();
            if (ns < 0)
                ns = 0;
            timespec ts{static_cast<time_t>(ns / 1'000'000'000), static_cast<long>(ns % 1'000'000'000)};
            ::syscall(SYS_futex, addr, FUTEX_WAIT_BITSET | FUTEX_PRIVATE_FLAG, seen, &ts, nullptr,
                      FUTEX_BITSET_MATCH_ANY);
        } else {
            ::syscall(SYS_futex, addr, FUTEX_WAIT | FUTEX_PRIVATE_FLAG, seen, nullptr, nullptr, 0);
        }
    }
    void wake_one() noexcept { wake(1); }
    void wake_all() noexcept { wake(INT_MAX); }

private:
    void wake(int n) noexcept {
        word_.fetch_add(1, std::memory_order_seq_cst);
        ::syscall(SYS_futex, reinterpret_cast<std::uint32_t*>(&word_), FUTEX_WAKE | FUTEX_PRIVATE_FLAG, n, nullptr,
                  nullptr, 0);
    }
#else
    void wait(std::uint32_t seen, std::optional<clock::time_point> deadline) {
        std::unique_lock lk(m_);
        if (word_.load(std::memory_order_seq_cst) != seen)
            return;
        if (deadline)
            cv_.wait_until(lk, *deadline);
        else
            cv_.wait(lk);
    }
    void wake_one() {
        {
            std::lock_guard lk(m_);
            word_.fetch_add(1, std::memory_order_seq_cst);
        }
        cv_.notify_one();
    }
    void wake_all() {
        {
            std::lock_guard lk(m_);
            word_.fetch_add(1, std::memory_order_seq_cst);
        }
        cv_.notify_all();
    }
#endif
};

} // namespace siesta::detail::native::detail
