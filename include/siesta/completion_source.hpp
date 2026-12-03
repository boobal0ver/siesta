#pragma once
// completion_source<T>: a one-shot result that one side sets (from any
// thread) and any number of coroutines await. Like C#'s
// TaskCompletionSource. Use it when the completion comes from an event
// rather than from a single callback you can hand to adapt<>.
//
//   completion_source<int> ready;
//   legacy.on_ready([ready](int v) { ready.set_value(v); });
//   int v = co_await ready.wait();
//
// Copies share state. Waiting is cancellable (with_timeout works).

#include <siesta/core.hpp>

#include <atomic>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

namespace siesta {

template <class T = void>
class completion_source {
    // Lock-free: waiters sit on an atomic stack; completing swaps in the
    // `closed` marker and resumes everything that was on it.
    struct waiter : detail::cache::cached {
        std::function<void()> resume;
        waiter* next = nullptr;
    };
    struct state {
        std::atomic<bool> claimed{false};
        std::atomic<waiter*> waiters{nullptr}; // or closed() once completed
        std::optional<value_t<T>> value;       // written before closing
        std::exception_ptr error;

        static waiter* closed() noexcept { return reinterpret_cast<waiter*>(alignof(waiter)); }

        ~state() {
            for (auto* w = waiters.load(std::memory_order_relaxed); w && w != closed();)
                delete std::exchange(w, w->next); // waits that were cancelled
        }
    };
    std::shared_ptr<state> s_ = siesta::detail::cache::make_shared<state>();

    template <class Fill>
    void complete(Fill fill) const {
        if (s_->claimed.exchange(true, std::memory_order_acquire))
            throw std::logic_error("siesta::completion_source already completed");
        try {
            fill(*s_);
        } catch (...) {
            s_->claimed.store(false, std::memory_order_release);
            throw;
        }
        waiter* fifo = nullptr; // resume in arrival order
        for (auto* w = s_->waiters.exchange(state::closed(), std::memory_order_acq_rel); w;) {
            waiter* next = w->next;
            w->next = fifo;
            fifo = w;
            w = next;
        }
        while (fifo) {
            std::unique_ptr<waiter> owned(std::exchange(fifo, fifo->next));
            owned->resume();
        }
    }

public:
    template <class U = value_t<T>>
        requires(!std::is_void_v<T>)
    void set_value(U&& v) const {
        complete([&](state& s) { s.value.emplace(std::forward<U>(v)); });
    }
    void set_value() const
        requires std::is_void_v<T>
    {
        complete([](state& s) { s.value.emplace(); });
    }
    void set_error(std::exception_ptr e) const {
        complete([&](state& s) { s.error = std::move(e); });
    }

    bool ready() const { return s_->waiters.load(std::memory_order_acquire) == state::closed(); }

    // Returns a copy of the value, so any number of coroutines may wait.
    task<T> wait() const {
        auto s = s_;
        co_await adapt<void()>([s](auto cb) {
            auto* w = new waiter{{}, std::move(cb)};
            w->next = s->waiters.load(std::memory_order_acquire);
            for (;;) {
                if (w->next == state::closed()) {
                    std::unique_ptr<waiter> owned(w);
                    owned->resume();
                    return;
                }
                if (s->waiters.compare_exchange_weak(w->next, w, std::memory_order_release,
                                                     std::memory_order_acquire))
                    return; // stale entries after cancel are no-ops
            }
        });
        if (s->error)
            std::rethrow_exception(s->error);
        if constexpr (!std::is_void_v<T>)
            co_return *s->value;
    }
};

} // namespace siesta
