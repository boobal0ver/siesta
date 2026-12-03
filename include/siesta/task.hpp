#pragma once
// siesta::task<T> -- our own coroutine type. It's backend-independent: the
// backend only supplies post / work tracking / timers.
//
// Semantics (deliberately close to C++26 std::execution::task):
//   * lazy: nothing runs until the task is co_awaited or spawned
//   * move-only, awaited once, as an rvalue: co_await f()  /  co_await std::move(t)
//   * scheduler affinity: a task always resumes on its executor
//   * awaiting a child task starts it inline on the same executor; loops of
//     synchronously completing children don't grow the stack
//   * cancellation via std::stop_token, inherited from the awaiting task
//   * any coroutine can co_await a task (standard operator co_await); from a
//     non-siesta coroutine it runs on global::executor()
//   * inside a task, only siesta awaitables can be co_awaited (other async
//     APIs go through adapt<>, or backend interop such as use_task / asio::from)

#include <siesta/backend.hpp>
#include <siesta/cache.hpp>
#include <siesta/errors.hpp>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <stop_token>
#include <thread>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace siesta {

using executor = backend::executor;

// void results inside all / any / internal plumbing become monostate.
template <class T>
using value_t = std::conditional_t<std::is_void_v<T>, std::monostate, T>;

template <class T = void>
class task;

namespace detail {
struct executor_tag {
    explicit executor_tag() = default;
};
struct stop_tag {
    explicit stop_tag() = default;
};
} // namespace detail

// Like std::this_thread, for the running task:
//   co_await this_task::executor()    the executor the current task runs on
//   co_await this_task::stop_token()  std::stop_token for cooperative cancellation
namespace this_task {
inline detail::executor_tag executor() noexcept { return detail::executor_tag{}; }
inline detail::stop_tag stop_token() noexcept { return detail::stop_tag{}; }
} // namespace this_task

// How a suspended operation reacts to a stop request.
enum class cancel_mode {
    immediate, // resume with cancelled_error right away, run the cancel hook
    wait,      // run the cancel hook, resume when the operation completes
    ignore,    // not cancellable
};

// Marker for awaiter types task accepts in co_await.
template <class A>
concept awaiter = static_cast<bool>(std::remove_cvref_t<A>::is_siesta_awaiter);

// What co_await on a siesta awaiter produces.
template <class A>
using await_result_t = decltype(std::declval<std::remove_cvref_t<A>&>().await_resume());

namespace detail {
template <class X>
struct is_task : std::false_type {};
template <class T>
struct is_task<task<T>> : std::true_type {};

template <class X>
struct awaited {
    using type = await_result_t<X>;
};
template <class T>
struct awaited<task<T>> {
    using type = T;
};
} // namespace detail

// Leaf operations (adapt, sleep_for, m.lock(), ch.recv(), ...) are awaiters,
// not tasks: they need no coroutine frame. Everything that takes a task --
// spawn, run, run_on, when_all, when_any, with_timeout, attempt,
// task_scope::spawn -- takes those awaiters as well.
template <class X>
concept task_like = detail::is_task<std::remove_cvref_t<X>>::value || awaiter<X>;

// The result type of co_await on a task or awaiter.
template <class X>
using awaited_t = typename detail::awaited<std::remove_cvref_t<X>>::type;

namespace detail {

template <class>
inline constexpr bool always_false = false;

template <class V>
struct ready_awaiter {
    V v;
    bool await_ready() const noexcept { return true; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    V await_resume() { return std::move(v); }
};

template <class U>
struct task_awaiter;
template <class U>
struct foreign_awaiter;
struct task_access;

struct promise_base : cache::cached { // frames come from the per-thread cache
    executor ex{};
    std::stop_token stop{};
    std::coroutine_handle<> continuation{};
    bool hop = false;  // continuation lives on another executor
    executor hop_ex{}; // ...this one
    std::optional<backend::work_guard> hop_work; // keeps hop_ex's context alive meanwhile
    // Child/parent handshake: whoever arrives second continues the parent.
    // (Portable replacement for symmetric transfer, which GCC only turns into
    // a tail call with optimisation and without sanitizers.)
    std::atomic<bool> handshake{false};

    std::suspend_always initial_suspend() noexcept { return {}; }

    template <class U>
    task_awaiter<U> await_transform(task<U>&& t) noexcept;

    ready_awaiter<executor> await_transform(executor_tag) { return {ex}; }
    ready_awaiter<std::stop_token> await_transform(stop_tag) noexcept { return {stop}; }

    template <awaiter A>
    A&& await_transform(A&& a) noexcept {
        return std::forward<A>(a);
    }

    template <class X>
    void await_transform(X&&) {
        static_assert(always_false<X>,
                      "siesta::task can only co_await: siesta tasks (as rvalues: co_await f() or "
                      "co_await std::move(t)), this_task::executor(), this_task::stop_token(), and siesta "
                      "awaiters. Wrap callback APIs with adapt<>, and backend-native operations with "
                      "the backend interop (e.g. siesta/asio/interop.hpp).");
    }
};

struct final_awaiter {
    bool await_ready() const noexcept { return false; }

    template <class P>
    std::coroutine_handle<> await_suspend(std::coroutine_handle<P> h) noexcept {
        promise_base& p = h.promise();
        std::coroutine_handle<> cont = p.continuation;
        if (!cont)
            return std::noop_coroutine();
        if (p.hop) {
            executor ex = p.hop_ex; // copy: the frame may be destroyed once posted
            std::optional<backend::work_guard> work;
            if (p.hop_work) {
                work.emplace(std::move(*p.hop_work));
                p.hop_work.reset();
            }
            backend::post(ex, [cont] { cont.resume(); });
            return std::noop_coroutine(); // `work` released after post() returned
        }
        if (p.handshake.exchange(true, std::memory_order_acq_rel))
            return cont; // finished asynchronously: the parent is suspended, resume it
        return std::noop_coroutine(); // finished synchronously: the parent continues itself
    }
    void await_resume() const noexcept {}
};

template <class T>
struct task_promise final : promise_base {
    static_assert(!std::is_reference_v<T>, "task<T&> is not supported; return a pointer or reference_wrapper");

    std::variant<std::monostate, T, std::exception_ptr> result;

    task<T> get_return_object() noexcept;
    final_awaiter final_suspend() noexcept { return {}; }

    template <class U = T>
        requires std::convertible_to<U&&, T>
    void return_value(U&& v) {
        result.template emplace<1>(std::forward<U>(v));
    }
    void unhandled_exception() noexcept { result.template emplace<2>(std::current_exception()); }

    T take() {
        if (result.index() == 2)
            std::rethrow_exception(std::get<2>(result));
        return std::move(std::get<1>(result));
    }
    // Without rethrowing (exceptions are slow): drive() uses this.
    void take_into(std::exception_ptr& e, std::optional<T>& v) {
        if (result.index() == 2)
            e = std::move(std::get<2>(result));
        else
            v.emplace(std::move(std::get<1>(result)));
    }
};

template <>
struct task_promise<void> final : promise_base {
    std::exception_ptr error;

    task<void> get_return_object() noexcept;
    final_awaiter final_suspend() noexcept { return {}; }
    void return_void() noexcept {}
    void unhandled_exception() noexcept { error = std::current_exception(); }

    void take() {
        if (error)
            std::rethrow_exception(error);
    }
    void take_into(std::exception_ptr& e, std::optional<std::monostate>& v) {
        if (error)
            e = std::move(error);
        else
            v.emplace();
    }
};

} // namespace detail

template <class T>
class [[nodiscard]] task {
public:
    using promise_type = detail::task_promise<T>;
    using value_type = T;

    task(task&& o) noexcept : h_(std::exchange(o.h_, {})) {}
    task& operator=(task&& o) noexcept {
        if (this != &o) {
            if (h_)
                h_.destroy();
            h_ = std::exchange(o.h_, {});
        }
        return *this;
    }
    task(const task&) = delete;
    task& operator=(const task&) = delete;
    ~task() {
        if (h_)
            h_.destroy();
    }

    explicit operator bool() const noexcept { return static_cast<bool>(h_); }

    // Standard awaitable: lets ANY coroutine type co_await a task.
    // (Inside a siesta::task, task_promise::await_transform takes precedence and
    // passes on the caller's executor and stop token instead.) From a foreign
    // coroutine the task runs on global::executor() and the caller resumes
    // there.
    detail::foreign_awaiter<T> operator co_await() && noexcept;

    // Backend completion-token bridge: when the backend interop is included
    // (e.g. <siesta/asio/interop.hpp>), a task is also a native
    // async operation: std::move(t)(token). That is what lets asio::awaitable
    // co_await a task directly.
    template <class Token>
        requires requires(task&& t, Token&& tok) { siesta_initiate(std::move(t), std::forward<Token>(tok)); }
    decltype(auto) operator()(Token&& tok) && {
        return siesta_initiate(std::move(*this), std::forward<Token>(tok));
    }

private:
    friend promise_type;
    friend struct detail::task_access;
    explicit task(std::coroutine_handle<promise_type> h) noexcept : h_(h) {}

    std::coroutine_handle<promise_type> h_;
};

namespace detail {

struct task_access {
    template <class T>
    static std::coroutine_handle<task_promise<T>> handle(const task<T>& t) noexcept {
        return t.h_;
    }
};

template <class T>
task<T> task_promise<T>::get_return_object() noexcept {
    return task<T>(std::coroutine_handle<task_promise<T>>::from_promise(*this));
}
inline task<void> task_promise<void>::get_return_object() noexcept {
    return task<void>(std::coroutine_handle<task_promise<void>>::from_promise(*this));
}

// co_await child: same executor, inherited stop token. The child starts
// inline; if it completes synchronously the parent continues without
// suspending (no stack growth however many children run in a loop).
template <class U>
struct task_awaiter {
    task<U> t;

    bool await_ready() const noexcept { return false; }

    template <class P>
    bool await_suspend(std::coroutine_handle<P> parent) {
        auto h = task_access::handle(t);
        promise_base& c = h.promise();
        promise_base& p = parent.promise();
        c.continuation = parent;
        c.ex = p.ex;
        c.stop = p.stop;
        c.hop = false;
        c.handshake.store(false, std::memory_order_relaxed);
        h.resume();
        // true: child still running, it will resume us; false: it's done, go on.
        return !c.handshake.exchange(true, std::memory_order_acq_rel);
    }

    U await_resume() { return task_access::handle(t).promise().take(); }
    void resume_into(std::exception_ptr& e, std::optional<value_t<U>>& v) {
        task_access::handle(t).promise().take_into(e, v);
    }
};

template <class U>
task_awaiter<U> promise_base::await_transform(task<U>&& t) noexcept {
    assert(t && "co_await on an empty (moved-from) task");
    return task_awaiter<U>{std::move(t)};
}

// co_await child on another executor; hop back to ours when it finishes.
template <class U>
struct run_on_awaiter {
    static constexpr bool is_siesta_awaiter = true;

    executor target;
    task<U> t;

    bool await_ready() const noexcept { return false; }

    template <class P>
    bool await_suspend(std::coroutine_handle<P> parent) {
        auto h = task_access::handle(t);
        promise_base& c = h.promise();
        promise_base& p = parent.promise();
        c.continuation = parent;
        c.stop = p.stop;
        c.ex = target;
        if (target == p.ex) { // already there: behave like a plain co_await
            c.hop = false;
            c.handshake.store(false, std::memory_order_relaxed);
            h.resume();
            return !c.handshake.exchange(true, std::memory_order_acq_rel);
        }
        c.hop = true;
        c.hop_ex = p.ex;
        c.hop_work.emplace(p.ex);
        executor tgt = target; // copy: don't touch the frame after posting
        backend::post(tgt, [h] { h.resume(); });
        return true;
    }

    U await_resume() { return task_access::handle(t).promise().take(); }
};

// --- detached roots: how a task is started from non-coroutine code ----------

struct root {
    struct promise_type : promise_base {
        root get_return_object() noexcept {
            return root{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_never final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::terminate(); }
    };
    std::coroutine_handle<promise_type> h;
};

// Awaits A and stores its outcome instead of rethrowing an exception
// (a throw costs microseconds; when_any's cancelled losers always end in one).
template <class A, class V>
struct capture_awaiter {
    static constexpr bool is_siesta_awaiter = true;
    A a;
    std::exception_ptr* e;
    std::optional<V>* v;
    bool await_ready() { return a.await_ready(); }
    template <class P>
    auto await_suspend(std::coroutine_handle<P> h) {
        return a.await_suspend(h);
    }
    void await_resume() { a.resume_into(*e, *v); }
};

template <class X, class F>
root drive(X t, F on_done) { // X: a task or a siesta awaiter
    using T = awaited_t<X>;
    using V = value_t<T>;
    executor ex = co_await this_task::executor();
    std::exception_ptr e;
    std::optional<V> v;
    try {
        if constexpr (is_task<X>::value) {
            co_await capture_awaiter<task_awaiter<T>, V>{task_awaiter<T>{std::move(t)}, &e, &v};
        } else if constexpr (requires { t.resume_into(e, v); }) {
            co_await capture_awaiter<X, V>{std::move(t), &e, &v};
        } else if constexpr (std::is_void_v<T>) {
            co_await std::move(t);
            v.emplace();
        } else {
            v.emplace(co_await std::move(t));
        }
    } catch (...) {
        e = std::current_exception();
    }
    try {
        on_done(std::move(e), std::move(v));
    } catch (...) {
        // A throwing completion handler surfaces from the context's run().
        backend::post(ex, [x = std::current_exception()] { std::rethrow_exception(x); });
    }
}

// Start `t` (a task or awaiter) on `ex`. on_done(std::exception_ptr,
// std::optional<value_t<T>>) runs on `ex` when it finishes.
template <class X, class F>
void start(executor ex, std::stop_token stop, X t, F&& on_done) {
    auto r = drive<X, std::decay_t<F>>(std::move(t), std::forward<F>(on_done));
    auto& p = r.h.promise();
    p.ex = ex;
    p.stop = std::move(stop);
    try {
        backend::post(ex, [h = r.h] { h.resume(); });
    } catch (...) {
        r.h.destroy();
        throw;
    }
}

} // namespace detail

// --- global executor -----------------------------------------------------------
//
// Used when a task is awaited from a non-siesta coroutine, which has no
// executor to inherit. Defaults to a lazily created process-wide thread pool.

namespace detail {
// Lock-free: readers copy *current. Replaced executors are retired, not
// freed (a reader may still be copying one) -- set() is meant for startup.
struct global_state {
    struct retired {
        executor ex;
        retired* next;
    };
    std::atomic<retired*> current{nullptr};
    ~global_state() {
        for (auto* r = current.load(); r;)
            delete std::exchange(r, r->next);
    }
};
inline global_state& global_storage() {
    static global_state s;
    return s;
}
inline backend::thread_pool& global_pool() {
    static backend::thread_pool pool(std::max(2u, std::thread::hardware_concurrency()));
    return pool;
}
// Pushes `ex` as the new current one; the old ones stay reachable behind it.
inline void global_push(executor ex) {
    auto& s = global_storage();
    auto* r = new global_state::retired{std::move(ex), s.current.load(std::memory_order_relaxed)};
    while (!s.current.compare_exchange_weak(r->next, r, std::memory_order_acq_rel, std::memory_order_relaxed)) {
    }
}
} // namespace detail

namespace global {

inline siesta::executor executor() {
    auto& s = detail::global_storage();
    auto* r = s.current.load(std::memory_order_acquire);
    if (!r) { // first use: install the default pool unless set() got there first
        auto* d = new detail::global_state::retired{detail::global_pool().get_executor(), nullptr};
        if (s.current.compare_exchange_strong(r, d, std::memory_order_acq_rel, std::memory_order_acquire))
            r = d;
        else
            delete d;
    }
    return r->ex;
}

// Replace the global executor (e.g. with your application's loop).
inline void set(siesta::executor ex) { detail::global_push(std::move(ex)); }

} // namespace global

namespace detail {

// co_await task from a foreign coroutine: start it on the default executor,
// resume the caller there when it finishes.
template <class U>
struct foreign_awaiter {
    task<U> t;
    std::exception_ptr error;
    std::optional<value_t<U>> value;

    bool await_ready() const noexcept { return false; }

    void await_suspend(std::coroutine_handle<> caller) {
        start(global::executor(), {}, std::move(t),
              [this, caller](std::exception_ptr e, std::optional<value_t<U>> v) {
                  error = std::move(e);
                  value = std::move(v);
                  caller.resume(); // don't touch `this` afterwards
              });
    }

    U await_resume() {
        if (error)
            std::rethrow_exception(error);
        if constexpr (!std::is_void_v<U>)
            return std::move(*value);
    }
};

} // namespace detail

template <class T>
detail::foreign_awaiter<T> task<T>::operator co_await() && noexcept {
    return detail::foreign_awaiter<T>{std::move(*this), nullptr, std::nullopt};
}

namespace detail {

// --- suspend: the one primitive every bridge is built on --------------------
//
// co_await suspend<R>(mode, init): init(c) starts an operation; c completes it
// from any thread with c.set_value(...) / c.set_error(eptr). Guarantees:
//   * the task never resumes while init is still running, and never inside
//     the caller of c: completion during init resumes right after init
//     returns; later completion is posted to the task's executor
//   * the executor's work is held while pending
//   * stop requests follow `mode`; if init returns a callable it is the
//     cancel hook
//   * destroying every copy of c without completing -> abandoned_error

// Resumptions collected instead of posted right away; see resume_batch.
struct deferred_resume {
    std::coroutine_handle<> h;
    executor ex;
    std::optional<backend::work_guard> work;
};

// While set (on this thread), completions queue their resumption here
// instead of posting it. sync's combiner uses it so that the slow part of a
// wake-up, the post, happens after it has let go of the waiter queue.
inline thread_local std::vector<deferred_resume>* resume_batch = nullptr;

inline void post_all(std::vector<deferred_resume>& batch) {
    for (auto& r : batch) {
        backend::post(r.ex, [h = r.h] { h.resume(); });
        r.work.reset(); // only after post() returned
    }
    batch.clear();
}

// One allocation per suspension, holding everything: the result, the cancel
// hook (typed, stored inline) and the stop callback (typed, inline).
// Lifetime is an intrusive count: the awaiter holds one reference, every
// completer copy another.
//
// Lock-free: one atomic flag word decides every race.
//   claimed    a completion (value, error, cancellation) won; later ones are ignored
//   done       ...and its result is written
//   initiating init is still running: whoever clears this or sets `done`
//              second resumes the task (inline after init, or posted)
//   cancelled  a stop request arrived
//   hooked     the cancel hook is stored: whoever sets this or `cancelled`
//              second calls it
template <class R>
struct suspend_state : cache::cached {
    using V = value_t<R>;

    static constexpr unsigned initiating = 1, claimed = 2, done = 4, cancelled = 8, hooked = 16;

    struct on_stop {
        suspend_state* s;
        void operator()() const noexcept { s->request_cancel(); }
    };

    std::atomic<unsigned> flags{initiating};
    std::atomic<std::uint32_t> refs{1};       // the awaiter + each completer copy
    std::atomic<std::uint32_t> completers{0}; // live completer copies: 0 without completing -> abandoned
    std::coroutine_handle<> h;
    executor ex;
    std::optional<backend::work_guard> work;
    cancel_mode mode = cancel_mode::immediate;
    std::exception_ptr error;
    std::optional<V> value;
    std::optional<std::stop_callback<on_stop>> stop_cb;

    suspend_state() = default;
    suspend_state(const suspend_state&) = delete;
    suspend_state& operator=(const suspend_state&) = delete;
    virtual ~suspend_state() = default;

    // The cancel hook, if the derived state stores one.
    virtual void call_hook() {}
    virtual void drop_hook() noexcept {}

    void retain() noexcept { refs.fetch_add(1, std::memory_order_relaxed); }
    void release() noexcept {
        if (refs.fetch_sub(1, std::memory_order_acq_rel) == 1)
            delete this;
    }

    void complete(std::exception_ptr e, std::optional<V> v) {
        unsigned f = flags.fetch_or(claimed, std::memory_order_acq_rel);
        if (f & claimed)
            return;
        if (e && (f & cancelled))
            e = detail::cancelled_ptr();
        error = std::move(e);
        value = std::move(v);
        f = flags.fetch_or(done, std::memory_order_acq_rel);
        if (f & initiating)
            return; // await_suspend resumes once init has returned
        std::optional<backend::work_guard> w(std::move(work));
        work.reset();
        if (resume_batch) {
            resume_batch->push_back({h, ex, std::move(w)});
            return;
        }
        backend::post(ex, [h = h] { h.resume(); });
        w.reset(); // only after post() returned (see TSan note in git history)
    }

    // Called by the stop callback only (await_resume waits for it to return).
    void request_cancel() {
        unsigned f = flags.fetch_or(cancelled, std::memory_order_acq_rel);
        if (f & (cancelled | claimed))
            return;
        if (mode == cancel_mode::immediate)
            complete(detail::cancelled_ptr(), std::nullopt);
        if (f & hooked)
            call_hook();
    }

    // The hook is stored: from now on a stop request calls it.
    void arm_hook() {
        if (flags.fetch_or(hooked, std::memory_order_acq_rel) & cancelled)
            call_hook(); // stop was requested while init was running
    }

    bool completed() const noexcept { return flags.load(std::memory_order_acquire) & claimed; }

    // End of await_suspend: true = stay suspended, false = resume now.
    bool finish_initiation() {
        if (!(flags.fetch_and(~initiating, std::memory_order_acq_rel) & done))
            return true;
        work.reset();
        return false;
    }
};

template <class R, class Hook>
struct suspend_state_with final : suspend_state<R> {
    std::optional<Hook> hook;
    void call_hook() override { (*hook)(); }
    void drop_hook() noexcept override { hook.reset(); }
};

// The handle an operation completes through. Copyable (fits std::function),
// thread-safe, call-once; when the last copy goes away without completing,
// the task resumes with abandoned_error.
template <class R>
class completer {
    suspend_state<R>* s_ = nullptr;

    void reset() noexcept {
        if (auto* s = std::exchange(s_, nullptr)) {
            if (s->completers.fetch_sub(1, std::memory_order_acq_rel) == 1 && !s->completed()) {
                try { // (checked first: building the exception allocates)
                    s->complete(std::make_exception_ptr(abandoned_error{}), std::nullopt); // no-op if done
                } catch (...) {
                }
            }
            s->release();
        }
    }

public:
    explicit completer(suspend_state<R>* s) noexcept : s_(s) {
        s->retain();
        s->completers.fetch_add(1, std::memory_order_relaxed);
    }
    completer(const completer& o) noexcept : s_(o.s_) {
        if (s_) {
            s_->retain();
            s_->completers.fetch_add(1, std::memory_order_relaxed);
        }
    }
    completer(completer&& o) noexcept : s_(std::exchange(o.s_, nullptr)) {}
    completer& operator=(completer o) noexcept {
        std::swap(s_, o.s_);
        return *this;
    }
    ~completer() { reset(); }

    void set_value() const
        requires std::is_void_v<R>
    {
        s_->complete(nullptr, std::monostate{});
    }
    template <class U>
        requires(!std::is_void_v<R>)
    void set_value(U&& v) const {
        s_->complete(nullptr, std::optional<R>(std::in_place, std::forward<U>(v)));
    }
    void set_error(std::exception_ptr e) const { s_->complete(std::move(e), std::nullopt); }

    // The executor of the awaiting task (immutable while pending).
    const executor& get_executor() const noexcept { return s_->ex; }
};

template <class R, class Init>
class suspend_awaiter {
    using ret = std::decay_t<std::invoke_result_t<Init&&, completer<R>>>;
    static constexpr bool has_hook = [] {
        if constexpr (std::is_void_v<ret>)
            return false;
        else
            return std::is_invocable_v<ret&>;
    }();
    using state = std::conditional_t<has_hook, suspend_state_with<R, ret>, suspend_state<R>>;

public:
    static constexpr bool is_siesta_awaiter = true;

    suspend_awaiter(cancel_mode mode, Init init) : mode_(mode), init_(std::move(init)) {}
    suspend_awaiter(suspend_awaiter&& o) noexcept(std::is_nothrow_move_constructible_v<Init>)
        : mode_(o.mode_), init_(std::move(o.init_)), st_(std::exchange(o.st_, nullptr)) {}
    suspend_awaiter& operator=(suspend_awaiter&&) = delete;
    ~suspend_awaiter() {
        if (st_) // never resumed (the coroutine was destroyed while suspended)
            done_with(st_);
    }

    bool await_ready() const noexcept { return false; }

    template <class P>
    bool await_suspend(std::coroutine_handle<P> h) {
        promise_base& p = h.promise();
        auto* st = new state();
        st_ = st;
        st->h = h;
        st->ex = p.ex;
        st->mode = mode_;
        st->work.emplace(p.ex);

        if (mode_ != cancel_mode::ignore && p.stop.stop_possible()) {
            if (p.stop.stop_requested()) {
                st->flags.fetch_or(state::cancelled, std::memory_order_relaxed);
                st->complete(detail::cancelled_ptr(), std::nullopt);
                return st->finish_initiation();
            }
            st->stop_cb.emplace(p.stop, typename state::on_stop{st});
        }

        {
            Init init = std::move(init_);
            completer<R> c(st);
            auto keep_alive = c; // so an init exception wins over abandoned_error
            if (!st->completed()) { // else: cancelled while registering
                try {
                    if constexpr (std::is_void_v<ret>) {
                        std::move(init)(std::move(c));
                    } else if constexpr (has_hook) {
                        st->hook.emplace(std::move(init)(std::move(c)));
                        bool set = true;
                        if constexpr (std::is_constructible_v<bool, ret&>)
                            set = static_cast<bool>(*st->hook); // e.g. an empty std::function
                        if (set)
                            st->arm_hook();
                    } else {
                        (void)std::move(init)(std::move(c)); // e.g. a returned request id
                    }
                } catch (...) {
                    st->complete(std::current_exception(), std::nullopt);
                }
            }
        } // completer copies released here: a dropped callback is detected now
        return st->finish_initiation();
    }

    R await_resume() {
        std::unique_ptr<state, done_with_fn> st(std::exchange(st_, nullptr));
        // Take the exception out of the shared state: the state may be
        // destroyed later on a foreign thread (when the library drops its last
        // callback copy), and the exception object should die on ours.
        if (auto err = std::exchange(st->error, nullptr))
            std::rethrow_exception(std::move(err));
        if constexpr (!std::is_void_v<R>)
            return R(std::move(*st->value));
    }
    // await_resume without rethrowing (used by drive()).
    void resume_into(std::exception_ptr& e, std::optional<value_t<R>>& v) {
        std::unique_ptr<state, done_with_fn> st(std::exchange(st_, nullptr));
        if ((e = std::exchange(st->error, nullptr)))
            return;
        if constexpr (std::is_void_v<R>)
            v.emplace();
        else
            v.emplace(std::move(*st->value));
    }

private:
    static void done_with(state* st) noexcept {
        st->stop_cb.reset(); // waits for a running request_cancel()
        st->drop_hook();     // breaks hook -> completer -> state cycles
        st->release();
    }
    struct done_with_fn {
        void operator()(state* st) const noexcept { done_with(st); }
    };

    cancel_mode mode_;
    Init init_;
    state* st_ = nullptr;
};

template <class R, class Init>
suspend_awaiter<R, std::decay_t<Init>> suspend(cancel_mode mode, Init&& init) {
    return {mode, std::forward<Init>(init)};
}

// Turn any siesta awaiter into a task (so it composes with all etc).
template <class R, class A>
task<R> as_task(A a) {
    if constexpr (std::is_void_v<R>)
        co_await std::move(a);
    else
        co_return co_await std::move(a);
}

} // namespace detail

// A task or awaiter as a task (an awaiter gets a coroutine frame around it).
template <class T>
task<T> to_task(task<T> t) noexcept {
    return t;
}
template <awaiter A>
task<await_result_t<A>> to_task(A a) {
    return detail::as_task<await_result_t<A>>(std::move(a));
}

template <class X>
using task_for = decltype(to_task(std::declval<X>()));
} // namespace siesta
