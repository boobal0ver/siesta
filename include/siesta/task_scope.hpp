#pragma once
// task_scope: spawn many child tasks, then wait for all of them.
// The building block for servers ("accept, spawn a session, repeat") without
// leaking work or losing errors.
//
//   auto s = co_await task_scope::here();   // or task_scope s(executor)
//   for (...) s.spawn(handle(conn));
//   co_await s.join();            // rethrows the first child failure
//
// stop() cancels all children (via their stop tokens).
// The scope does not wait in its destructor; always co_await join().

#include <siesta/core.hpp>

#include <atomic>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <stop_token>

namespace siesta {

class task_scope {
    // Lock-free: an atomic child count plus a stack of joiners. Whoever
    // brings the count to zero, or a joiner that finds it at zero, takes the
    // whole stack and resumes it.
    struct joiner : detail::cache::cached {
        std::function<void()> resume;
        joiner* next = nullptr;
    };
    struct state {
        std::atomic<std::size_t> active{0};
        std::atomic<bool> failed{false};
        std::exception_ptr first_error; // written by the child that set `failed`
        std::atomic<joiner*> joiners{nullptr};
        std::stop_source stop;

        void wake_joiners() {
            for (auto* j = joiners.exchange(nullptr, std::memory_order_seq_cst); j;) {
                std::unique_ptr<joiner> owned(std::exchange(j, j->next));
                owned->resume();
            }
        }
        ~state() {
            for (auto* j = joiners.load(std::memory_order_relaxed); j;)
                delete std::exchange(j, j->next); // joins that were cancelled
        }
    };
    std::shared_ptr<state> s_ = siesta::detail::cache::make_shared<state>();
    executor ex_;

    static void finished(const std::shared_ptr<state>& s, std::exception_ptr e) {
        if (e && !s->failed.exchange(true, std::memory_order_relaxed))
            s->first_error = std::move(e);
        if (s->active.fetch_sub(1, std::memory_order_seq_cst) == 1)
            s->wake_joiners();
    }

public:
    template <executor_like X>
    explicit task_scope(X&& where) : ex_(detail::to_executor(std::forward<X>(where))) {}

    // A scope whose children run on the calling task's executor.
    static task<task_scope> here() { co_return task_scope(co_await this_task::executor()); }

    template <class T>
    void spawn(task<T> t) {
        s_->active.fetch_add(1, std::memory_order_relaxed);
        try {
            detail::start(ex_, s_->stop.get_token(), std::move(t),
                          [s = s_](std::exception_ptr e, auto&&) { finished(s, std::move(e)); });
        } catch (...) {
            finished(s_, nullptr);
            throw;
        }
    }

    template <awaiter A>
    void spawn(A a) {
        s_->active.fetch_add(1, std::memory_order_relaxed);
        try {
            detail::start(ex_, s_->stop.get_token(), std::move(a),
                          [s = s_](std::exception_ptr e, auto&&) { finished(s, std::move(e)); });
        } catch (...) {
            finished(s_, nullptr);
            throw;
        }
    }

    void stop() { s_->stop.request_stop(); }

    std::size_t active() const { return s_->active.load(std::memory_order_acquire); }

    task<void> join() {
        auto s = s_;
        co_await adapt<void()>([s](auto cb) {
            auto* j = new joiner{{}, std::move(cb)};
            j->next = s->joiners.load(std::memory_order_relaxed);
            while (!s->joiners.compare_exchange_weak(j->next, j, std::memory_order_seq_cst,
                                                     std::memory_order_relaxed)) {
            }
            // Pushed before looking: a child finishing after this load sees us.
            if (s->active.load(std::memory_order_seq_cst) == 0)
                s->wake_joiners();
        });
        if (s->first_error)
            std::rethrow_exception(s->first_error);
    }
};

} // namespace siesta
