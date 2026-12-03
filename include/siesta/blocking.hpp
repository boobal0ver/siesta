#pragma once
// Running blocking calls without blocking a task's thread.
//
//   auto v = co_await blocking([] { return some_blocking_call(); });
//   co_await blocking([](std::stop_token st) { ...check st now and then... });
//
// The function runs on siesta's blocking pool: separate threads that may
// block for as long as they like (disk, DNS, a synchronous driver), so the
// executors that run tasks never do. The task resumes on its own executor
// with the result, or the exception the function threw.
//
// The pool grows on demand, one thread per call in flight, up to
// SIESTA_BLOCKING_THREADS (default 512; more calls queue), and a thread
// that has been idle for 10 s exits (tokio's spawn_blocking does the same).
//
// Cancellation (with_timeout, when_any, task_scope::stop()):
// - a call that hasn't started yet is dropped: the task gets cancelled_error
// - a running call can't be interrupted. If the function takes a
//   std::stop_token, a stop is requested on it; either way the task resumes
//   once the function returns (so whatever it references stays alive).
//
// The pool is the one place in siesta that uses a mutex and a condition
// variable: its threads exist to block, so their queue may block too.

#include <siesta/cache.hpp>
#include <siesta/core.hpp>
#include <siesta/errors.hpp>
#include <siesta/task.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdlib>
#include <deque>
#include <exception>
#include <memory>
#include <mutex>
#include <stop_token>
#include <thread>
#include <type_traits>
#include <utility>

#ifndef SIESTA_BLOCKING_THREADS
#define SIESTA_BLOCKING_THREADS 512
#endif

namespace siesta {
namespace detail {

struct blocking_job : cache::cached {
    static constexpr int queued = 0, running = 1, dropped = 2;
    std::atomic<int> state{queued};
    std::stop_source stop{std::nostopstate};
    virtual void run() noexcept = 0;     // called once, if not dropped
    virtual void dropped_now() noexcept = 0; // cancelled before it started
    virtual ~blocking_job() = default;
};

class blocking_pool {
public:
    static blocking_pool& instance() {
        static auto* p = new blocking_pool; // never destroyed: idle threads may outlive main()
        return *p;
    }

    void submit(std::shared_ptr<blocking_job> j) {
        blocking_job* j_raw = j.get();
        std::unique_lock lk(m_);
        q_.push_back(std::move(j));
        // idle_ still counts a thread that was notified but hasn't woken up yet,
        // and each idle thread takes one queued job. So a new thread is needed
        // when there are more queued jobs than idle threads, not merely when no
        // thread is idle: otherwise a burst of calls all notify the same
        // sleeping thread and run one after another on it.
        if (q_.size() <= idle_ || threads_ >= max_) {
            lk.unlock();
            cv_.notify_one();
            return;
        }
        {
            ++threads_;
            lk.unlock();
            try {
                std::thread([this] { work(); }).detach();
            } catch (...) { // no thread: the caller gets the error (the job is dropped)
                lk.lock();
                --threads_;
                for (auto it = q_.begin(); it != q_.end(); ++it)
                    if (it->get() == j_raw) {
                        q_.erase(it);
                        break;
                    }
                throw;
            }
        }
    }

    std::size_t threads() {
        std::lock_guard lk(m_);
        return threads_;
    }

private:
    blocking_pool() {
        if (const char* v = std::getenv("SIESTA_BLOCKING_THREADS"))
            if (long n = std::strtol(v, nullptr, 10); n > 0)
                max_ = static_cast<std::size_t>(n);
    }

    void work() {
        std::unique_lock lk(m_);
        for (;;) {
            ++idle_;
            bool got = cv_.wait_for(lk, std::chrono::seconds(10), [&] { return !q_.empty(); });
            --idle_;
            if (!got) {
                --threads_;
                return;
            }
            auto j = std::move(q_.front());
            q_.pop_front();
            lk.unlock();
            int s = blocking_job::queued;
            if (j->state.compare_exchange_strong(s, blocking_job::running, std::memory_order_acq_rel))
                j->run();
            j.reset();
            lk.lock();
        }
    }

    std::mutex m_;
    std::condition_variable cv_;
    std::deque<std::shared_ptr<blocking_job>> q_;
    std::size_t threads_ = 0;
    std::size_t idle_ = 0;
    std::size_t max_ = SIESTA_BLOCKING_THREADS;
};

template <class F>
auto blocking_result() {
    if constexpr (std::is_invocable_v<F&, std::stop_token>)
        return std::type_identity<std::invoke_result_t<F&, std::stop_token>>{};
    else
        return std::type_identity<std::invoke_result_t<F&>>{};
}
template <class F>
using blocking_result_t = typename decltype(blocking_result<F>())::type;

template <class F, class R>
struct blocking_job_for final : blocking_job {
    F f;
    completer<R> c;
    blocking_job_for(F fn, completer<R> cc) : f(std::move(fn)), c(std::move(cc)) {}

    void run() noexcept override {
        completer<R> done(std::move(c)); // released when this returns: the task's state needn't wait for the job
        try {
            if constexpr (std::is_invocable_v<F&, std::stop_token>) {
                if constexpr (std::is_void_v<R>) {
                    f(stop.get_token());
                    done.set_value();
                } else {
                    done.set_value(f(stop.get_token()));
                }
            } else if constexpr (std::is_void_v<R>) {
                f();
                done.set_value();
            } else {
                done.set_value(f());
            }
        } catch (...) {
            done.set_error(std::current_exception());
        }
    }
    void dropped_now() noexcept override {
        completer<R> done(std::move(c));
        done.set_error(detail::cancelled_ptr());
    }
};

} // namespace detail

inline constexpr struct blocking_fn {
    template <class F>
    auto operator()(F f) const {
        using R = detail::blocking_result_t<F>;
        return detail::suspend<R>(cancel_mode::wait, [f = std::move(f)](detail::completer<R> c) mutable {
            auto j = detail::cache::make_shared<detail::blocking_job_for<F, R>>(std::move(f), std::move(c));
            if constexpr (std::is_invocable_v<F&, std::stop_token>)
                j->stop = std::stop_source();
            detail::blocking_pool::instance().submit(j);
            return [j] {
                int s = detail::blocking_job::queued;
                if (j->state.compare_exchange_strong(s, detail::blocking_job::dropped, std::memory_order_acq_rel))
                    j->dropped_now(); // never started
                else
                    j->stop.request_stop(); // running: ask (no-op if f takes no stop_token)
            };
        });
    }
} blocking{};

} // namespace siesta
