#pragma once
// The logical execution API. Everything here is implemented on top of
// siesta::task and the small backend contract -- no backend specifics.
//
//   siesta::task<T>              coroutine return type (task.hpp)
//   siesta::executor             where tasks run
//   siesta::event_loop           single-threaded context
//   siesta::thread_pool          multi-threaded context
//
//   spawn(ex, task [, done])   start, don't wait
//   run([ex,] task)            start, block until done (main/tests)
//   post(ex, fn)               schedule a plain callable
//   make_strand(ex)            serialising executor
//
//   co_await this_task::executor() / this_task::stop_token()
//   co_await run_on(ex, task)        run a child on another executor
//   co_await sleep_for(d) / sleep_until(tp)
//   co_await when_all(t...)          -> tuple<V...>
//   co_await when_any(t...)          -> variant<V...>
//   co_await with_timeout(t, d)      -> T or throws timeout_error
//   co_await adapt<Sig>(init [, cancel_mode])   callback API -> task
//
// Anywhere an executor is expected you can pass a context instead
// (event_loop, thread_pool, or anything with get_executor()).
//
// The free functions are function objects, so argument-dependent lookup into
// backend namespaces can never hijack or make calls ambiguous.

#include <siesta/backend.hpp>
#include <siesta/errors.hpp>
#include <siesta/task.hpp>

#include <chrono>
#include <atomic>
#include <concepts>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

namespace siesta {

using event_loop = backend::event_loop;
using thread_pool = backend::thread_pool;

template <class X>
concept executor_like =
    std::convertible_to<X, executor> ||
    requires(X& x) { { x.get_executor() } -> std::convertible_to<executor>; };

namespace detail {
template <class X>
executor to_executor(X&& x) {
    if constexpr (std::convertible_to<X, executor>)
        return executor(std::forward<X>(x));
    else
        return executor(x.get_executor());
}
} // namespace detail

// --- starting work ----------------------------------------------------------

inline constexpr struct spawn_fn {
    // Fire & forget. An escaped exception propagates out of the context's
    // run() -- it is never silently dropped.
    template <executor_like X, class T>
    void operator()(X&& where, task<T> t) const {
        detail::start(detail::to_executor(std::forward<X>(where)), {}, std::move(t),
                      [](std::exception_ptr e, auto&&) {
                          if (e)
                              std::rethrow_exception(e);
                      });
    }
    // on_done(std::exception_ptr) for task<void>,
    // on_done(std::exception_ptr, T) for task<T> (T{} on failure).
    template <executor_like X, class T, class F>
    void operator()(X&& where, task<T> t, F&& on_done) const {
        detail::start(detail::to_executor(std::forward<X>(where)), {}, std::move(t),
                      [f = std::forward<F>(on_done)](std::exception_ptr e, std::optional<value_t<T>> v) mutable {
                          if constexpr (std::is_void_v<T>) {
                              f(std::move(e));
                          } else {
                              static_assert(std::is_default_constructible_v<T>,
                                            "spawn(ex, task<T>, on_done): T must be default-constructible "
                                            "(it is passed as T{} on failure)");
                              f(std::move(e), v ? std::move(*v) : T{});
                          }
                      });
    }
    template <executor_like X, awaiter A>
    void operator()(X&& where, A a) const {
        detail::start(detail::to_executor(std::forward<X>(where)), {}, std::move(a),
                      [](std::exception_ptr e, auto&&) {
                          if (e)
                              std::rethrow_exception(e);
                      });
    }
    template <executor_like X, awaiter A, class F>
    void operator()(X&& where, A a, F&& on_done) const {
        (*this)(std::forward<X>(where), to_task(std::move(a)), std::forward<F>(on_done));
    }
} spawn{};

inline constexpr struct run_fn {
    // Runs on a private event loop on the calling thread.
    template <class T>
    T operator()(task<T> t) const {
        event_loop loop;
        std::exception_ptr err;
        std::optional<value_t<T>> val;
        bool done = false;
        detail::start(loop.get_executor(), {}, std::move(t),
                      [&](std::exception_ptr e, std::optional<value_t<T>> v) {
                          err = std::move(e);
                          if (v)
                              val.emplace(std::move(*v));
                          done = true;
                      });
        loop.run();
        if (!done)
            throw std::logic_error("siesta::run: the task is suspended but nothing is left "
                                   "that could resume it");
        if (err)
            std::rethrow_exception(err);
        if constexpr (!std::is_void_v<T>)
            return std::move(*val);
    }

    // Runs on `where`, which must be driven by other thread(s) (e.g. a
    // pool). Never call this from a thread that drives `where`.
    template <executor_like X, class T>
    T operator()(X&& where, task<T> t) const {
        struct state {
            std::atomic<bool> done{false};
            std::exception_ptr err;
            std::optional<value_t<T>> val;
        };
        auto st = siesta::detail::cache::make_shared<state>(); // the callback may still notify after we returned
        detail::start(detail::to_executor(std::forward<X>(where)), {}, std::move(t),
                      [st](std::exception_ptr e, std::optional<value_t<T>> v) {
                          st->err = std::move(e);
                          if (v)
                              st->val.emplace(std::move(*v));
                          st->done.store(true, std::memory_order_release);
                          st->done.notify_one();
                      });
        st->done.wait(false, std::memory_order_acquire);
        if (st->err)
            std::rethrow_exception(st->err);
        if constexpr (!std::is_void_v<T>)
            return std::move(*st->val);
    }

    template <awaiter A>
    await_result_t<A> operator()(A a) const {
        return (*this)(to_task(std::move(a)));
    }
    template <executor_like X, awaiter A>
    await_result_t<A> operator()(X&& where, A a) const {
        return (*this)(std::forward<X>(where), to_task(std::move(a)));
    }
} run{};

inline constexpr struct post_fn {
    template <executor_like X, class F>
    void operator()(X&& where, F&& f) const {
        backend::post(detail::to_executor(std::forward<X>(where)), std::forward<F>(f));
    }
} post{};

inline constexpr struct make_strand_fn {
    template <executor_like X>
    executor operator()(X&& where) const {
        return backend::make_strand(detail::to_executor(std::forward<X>(where)));
    }
} make_strand{};

// --- inside a task ------------------------------------------------------------

namespace detail {
template <class T>
task<T> run_on_task(executor ex, task<T> t) {
    if constexpr (std::is_void_v<T>)
        co_await run_on_awaiter<T>{std::move(ex), std::move(t)};
    else
        co_return co_await run_on_awaiter<T>{std::move(ex), std::move(t)};
}

inline auto sleep_until_op(std::chrono::steady_clock::time_point tp) {
    return suspend<void>(cancel_mode::immediate, [tp](completer<void> c) {
        auto timer = backend::wait_until(c.get_executor(), tp, [c](bool) { c.set_value(); });
        return [timer] { timer.cancel(); };
    });
}
} // namespace detail

inline constexpr struct run_on_fn {
    // Run `t` on `where`; the caller resumes on its own executor afterwards.
    template <executor_like X, class T>
    task<T> operator()(X&& where, task<T> t) const {
        return detail::run_on_task(detail::to_executor(std::forward<X>(where)), std::move(t));
    }
    template <executor_like X, awaiter A>
    task<await_result_t<A>> operator()(X&& where, A a) const {
        return (*this)(std::forward<X>(where), to_task(std::move(a)));
    }
} run_on{};

inline constexpr struct sleep_until_fn {
    auto operator()(std::chrono::steady_clock::time_point tp) const { return detail::sleep_until_op(tp); }
} sleep_until{};

inline constexpr struct sleep_for_fn {
    template <class Rep, class Period>
    auto operator()(std::chrono::duration<Rep, Period> d) const {
        return detail::sleep_until_op(std::chrono::steady_clock::now() +
                                        std::chrono::duration_cast<std::chrono::steady_clock::duration>(d));
    }
} sleep_for{};

// --- all / any --------------------------------------------------------
//
// Children run concurrently on the caller's executor, with a stop token that
// is linked to the caller's. Both always wait for every child to finish
// (structured concurrency), so no child outlives the call.

namespace detail {

struct forward_stop {
    std::stop_source* to;
    void operator()() const noexcept { to->request_stop(); }
};
using stop_link = std::optional<std::stop_callback<forward_stop>>;

template <class... X, class... T>
task<std::tuple<value_t<T>...>> when_all_impl(std::type_identity<std::tuple<T...>>, X... ts) {
    struct state {
        std::stop_source src;
        std::atomic<std::size_t> remaining{sizeof...(T)};
        std::atomic<bool> failed{false};
        std::exception_ptr first_error; // written by the child that set `failed`
        std::tuple<std::optional<value_t<T>>...> results; // one slot per child
        std::optional<completer<void>> done;
    };
    executor ex = co_await this_task::executor();
    std::stop_token parent = co_await this_task::stop_token();
    auto st = siesta::detail::cache::make_shared<state>();
    stop_link link;
    if (parent.stop_possible())
        link.emplace(parent, forward_stop{&st->src});
    std::tuple<X...> tasks(std::move(ts)...);

    co_await suspend<void>(cancel_mode::ignore, [&](completer<void> c) {
        st->done.emplace(std::move(c));
        [&]<std::size_t... I>(std::index_sequence<I...>) {
            (start(ex, st->src.get_token(), std::move(std::get<I>(tasks)),
                   [st](std::exception_ptr e, auto v) {
                       if (!e)
                           std::get<I>(st->results).emplace(std::move(*v));
                       else if (!st->failed.exchange(true, std::memory_order_relaxed)) {
                           st->first_error = std::move(e);
                           st->src.request_stop(); // cancel the siblings
                       }
                       if (st->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1)
                           st->done->set_value();
                   }),
             ...);
        }(std::index_sequence_for<T...>{});
    });

    link.reset();
    // Take the exception out: the state may die last on a child's thread,
    // and the exception object should die on ours.
    if (auto err = std::exchange(st->first_error, nullptr))
        std::rethrow_exception(std::move(err));
    co_return [&]<std::size_t... I>(std::index_sequence<I...>) {
        return std::tuple<value_t<T>...>(std::move(*std::get<I>(st->results))...);
    }(std::index_sequence_for<T...>{});
}

template <class... X, class... T>
task<std::variant<value_t<T>...>> when_any_impl(std::type_identity<std::tuple<T...>>, X... ts) {
    struct state {
        std::stop_source src;
        std::atomic<std::size_t> remaining{sizeof...(T)};
        std::atomic<bool> decided{false};
        std::exception_ptr error; // written by the winner
        std::optional<std::variant<value_t<T>...>> result;
        std::optional<completer<void>> done;
    };
    executor ex = co_await this_task::executor();
    std::stop_token parent = co_await this_task::stop_token();
    auto st = siesta::detail::cache::make_shared<state>();
    stop_link link;
    if (parent.stop_possible())
        link.emplace(parent, forward_stop{&st->src});
    std::tuple<X...> tasks(std::move(ts)...);

    co_await suspend<void>(cancel_mode::ignore, [&](completer<void> c) {
        st->done.emplace(std::move(c));
        [&]<std::size_t... I>(std::index_sequence<I...>) {
            (start(ex, st->src.get_token(), std::move(std::get<I>(tasks)),
                   [st](std::exception_ptr e, auto v) {
                       if (!st->decided.exchange(true, std::memory_order_relaxed)) {
                           if (e)
                               st->error = std::move(e);
                           else
                               st->result.emplace(std::in_place_index<I>, std::move(*v));
                           st->src.request_stop(); // cancel the losers
                       }
                       if (st->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1)
                           st->done->set_value();
                   }),
             ...);
        }(std::index_sequence_for<T...>{});
    });

    link.reset();
    if (auto err = std::exchange(st->error, nullptr)) // see when_all
        std::rethrow_exception(std::move(err));
    co_return std::move(*st->result);
}

} // namespace detail

inline constexpr struct when_all_fn {
    // All must succeed. The first failure cancels the others and is rethrown.
    // Tasks or awaiters, mixed freely.
    template <task_like... X>
        requires(sizeof...(X) > 0)
    task<std::tuple<value_t<awaited_t<X>>...>> operator()(X... xs) const {
        return detail::when_all_impl(std::type_identity<std::tuple<awaited_t<X>...>>{}, std::move(xs)...);
    }
} when_all{};

inline constexpr struct when_any_fn {
    // First to complete (value or exception) wins; the others are cancelled.
    // result.index() tells which one won.
    template <task_like... X>
        requires(sizeof...(X) > 0)
    task<std::variant<value_t<awaited_t<X>>...>> operator()(X... xs) const {
        return detail::when_any_impl(std::type_identity<std::tuple<awaited_t<X>...>>{}, std::move(xs)...);
    }
} when_any{};

namespace detail {
template <class X, class T = awaited_t<X>>
task<T> with_timeout_task(X t, std::chrono::steady_clock::duration d) {
    auto r = co_await when_any(std::move(t), sleep_for(d));
    if (r.index() == 1)
        std::rethrow_exception(detail::timeout_ptr());
    if constexpr (!std::is_void_v<T>)
        co_return std::move(std::get<0>(r));
}
} // namespace detail

inline constexpr struct with_timeout_fn {
    template <task_like X, class Rep, class Period>
    task<awaited_t<X>> operator()(X t, std::chrono::duration<Rep, Period> d) const {
        return detail::with_timeout_task(std::move(t),
                                         std::chrono::duration_cast<std::chrono::steady_clock::duration>(d));
    }
} with_timeout{};

// --- adapt: callback API -> task ------------------------------------------------
//
//   co_await adapt<void(std::error_code, std::string)>([&](auto cb) {
//       legacy.fetch(key, cb);
//   });
//
// Signature mapping (E = any type with error_traits<E>: std::error_code,
// boost::system::error_code, std::exception_ptr, or your own):
//   void()               -> task<void>
//   void(E)              -> task<void>,  throws on error
//   void(E, T)           -> task<T>,     throws on error
//   void(T)              -> task<T>
//   void([E,] A, B, ...) -> task<std::tuple<A, B, ...>>
//
// `cb` is copyable (fits std::function), thread-safe and call-once. The task
// never resumes inside `cb` or while `init` is still running, always on its
// own executor, and the executor is kept alive while pending. If the library
// drops every copy of `cb` without calling it -> abandoned_error.
//
// Cancellation (when_any, with_timeout, stop tokens): if `init` returns a
// callable, it is invoked so you can abort the underlying operation.
//   cancel_mode::immediate (default): the task resumes right away with
//     cancelled_error; a late cb call is ignored. Right for operations that
//     own their data. Do NOT use it if the operation writes into memory the
//     task owns -- it may still be running.
//   cancel_mode::wait: the task resumes when cb is actually called (errors
//     reported as cancelled_error). Right for operations that write into
//     caller buffers; requires the library to call back after cancellation.
//
//   co_await adapt<void(std::error_code, std::string)>([&](auto cb) {
//       auto id = legacy.fetch(key, cb);
//       return [&legacy, id] { legacy.cancel(id); };
//   });

namespace detail {

template <class... V>
struct values_result {
    using type = std::tuple<V...>;
};
template <>
struct values_result<> {
    using type = void;
};
template <class V>
struct values_result<V> {
    using type = V;
};

template <class Sig>
struct sig_info;
template <>
struct sig_info<void()> {
    static constexpr bool has_error = false;
    using result = void;
};
template <class A0, class... A>
struct sig_info<void(A0, A...)> {
    static constexpr bool has_error = error_like<std::decay_t<A0>>;
    using result = std::conditional_t<has_error, typename values_result<std::decay_t<A>...>::type,
                                      typename values_result<std::decay_t<A0>, std::decay_t<A>...>::type>;
};

template <class Sig, class C>
class callback;

template <class... A, class C>
class callback<void(A...), C> {
    C c_;

    template <class... X>
    void set_values(X&&... x) const {
        if constexpr (sizeof...(X) == 0)
            c_.set_value();
        else if constexpr (sizeof...(X) == 1)
            c_.set_value(std::forward<X>(x)...);
        else
            c_.set_value(std::tuple<std::decay_t<X>...>(std::forward<X>(x)...));
    }
    template <class E, class... X>
    void with_error(E&& e, X&&... x) const {
        using traits = error_traits<std::decay_t<E>>;
        if (traits::failed(e))
            c_.set_error(traits::to_exception(e));
        else
            set_values(std::forward<X>(x)...);
    }

public:
    explicit callback(C c) : c_(std::move(c)) {}

    void operator()(A... a) const {
        if constexpr (sig_info<void(A...)>::has_error)
            with_error(std::forward<A>(a)...);
        else
            set_values(std::forward<A>(a)...);
    }
};

} // namespace detail

template <class Sig>
using adapt_t = typename detail::sig_info<Sig>::result;

template <class Sig>
struct adapt_fn {
    // An awaiter (no coroutine frame): co_await it, or pass it to
    // when_all / with_timeout / spawn / ... like a task.
    template <class Init>
    auto operator()(Init init, cancel_mode mode = cancel_mode::immediate) const {
        using R = adapt_t<Sig>;
        return detail::suspend<R>(mode, [init = std::move(init)](detail::completer<R> c) mutable {
            return std::move(init)(detail::callback<Sig, detail::completer<R>>(std::move(c)));
        });
    }
};

template <class Sig>
inline constexpr adapt_fn<Sig> adapt{};

} // namespace siesta
