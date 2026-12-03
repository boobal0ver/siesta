#pragma once
// Interop between siesta::task and existing Boost.Asio code.
//
//   use_task                    completion token: any Asio async operation
//                               returns a siesta::task
//       auto n = co_await sock.async_read_some(buf, use_task);
//
//   co_await my_task();         inside asio::awaitable: a task is a native
//                               Asio async operation (any completion token)
//   asio::from(awaitable)       -> siesta::task      (await Asio coroutines)
//   asio::to(task)              -> asio::awaitable (for non-default-
//                               constructible T)
//
// Cancellation works both ways. Stopping a task cancels the Asio operation
// it awaits (and the task resumes only once that operation has completed, so
// buffers are never used after the task moves on); cancelling the Asio side
// requests stop on the awaited task.
//
// Works with either siesta backend:
//   * Asio backend: siesta executors are Asio executors; tasks and Asio code
//     share io_contexts directly.
//   * native backend (default): Asio I/O objects live on an io_context you
//     run (e.g. on its own thread). A task awaiting an Asio operation resumes
//     on its own siesta executor; an Asio coroutine awaiting a task runs it on
//     global::executor() and resumes on its own executor. asio::from() then
//     needs the Asio executor to run the awaitable on.

#include <siesta/asio/errors.hpp>
#include <siesta/core.hpp>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/append.hpp>
#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/system_executor.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <exception>
#include <memory>
#include <stop_token>
#include <optional>
#include <type_traits>
#include <utility>

namespace siesta::asio {

struct use_task_t {
    constexpr use_task_t() = default;
};
inline constexpr use_task_t use_task{};

namespace detail {
// True when siesta runs on the Asio backend (siesta executors are Asio executors).
inline constexpr bool shared_executors = std::is_convertible_v<siesta::executor, boost::asio::any_io_executor> &&
                                         std::is_convertible_v<boost::asio::any_io_executor, siesta::executor>;

// Where a task started for an Asio caller runs.
template <class Handler>
siesta::executor task_executor(const Handler& h) {
    if constexpr (shared_executors)
        return boost::asio::get_associated_executor(h, siesta::global::executor());
    else
        return siesta::global::executor();
}
} // namespace detail

} // namespace siesta::asio

template <class R, class... Args>
class boost::asio::async_result<siesta::asio::use_task_t, R(Args...)> {
public:
    // Some libraries (e.g. Beast) name this in their declared return types.
    using return_type = siesta::task<siesta::adapt_t<void(Args...)>>;

    template <class Initiation, class... InitArgs>
    static auto initiate(Initiation&& initiation, siesta::asio::use_task_t, InitArgs&&... args) {
        using sig = void(Args...);
        using result = siesta::adapt_t<sig>;
        using C = siesta::detail::completer<result>;

        auto init = [initiation = std::forward<Initiation>(initiation),
                     ... args = std::forward<InitArgs>(args)](C c) mutable {
            // Asio cancellation slots aren't thread-safe: emit on the I/O
            // object's executor (Asio initiations expose it).
            std::optional<boost::asio::any_io_executor> io_ex;
            if constexpr (requires { initiation.get_executor(); })
                io_ex.emplace(initiation.get_executor());
            else if constexpr (siesta::asio::detail::shared_executors)
                io_ex.emplace(c.get_executor());
            auto signal = siesta::detail::cache::make_shared<boost::asio::cancellation_signal>();
            siesta::detail::callback<sig, C> cb(c);
            std::move(initiation)(boost::asio::bind_cancellation_slot(
                                      signal->slot(),
                                      [signal, cb](auto&&... a) { cb(std::forward<decltype(a)>(a)...); }),
                                  std::move(args)...);
            return [signal, io_ex = std::move(io_ex)] {
                if (io_ex)
                    boost::asio::post(*io_ex, [signal] { signal->emit(boost::asio::cancellation_type::terminal); });
                else // no executor known: emit from the thread requesting stop
                    signal->emit(boost::asio::cancellation_type::terminal);
            };
        };
        return siesta::detail::as_task<result>(
            siesta::detail::suspend<result>(siesta::cancel_mode::wait, std::move(init)));
    }
};

namespace siesta {

// Completion-token bridge (found by ADL from task::operator()(token)): makes
// every task a native Asio async operation, so
//   co_await my_task();                       // inside asio::awaitable
//   std::move(t)(asio::use_future);           // any completion token
//   make_parallel_group(std::move(t), ...);   // Asio composition
// The task runs on the handler's associated executor (global::executor() if
// it has none); Asio cancellation becomes a stop request on the task.
namespace detail {
template <class T>
using task_signature_t = std::conditional_t<std::is_void_v<T>, void(std::exception_ptr), void(std::exception_ptr, T)>;
} // namespace detail

template <class T, class Token>
    requires boost::asio::completion_token_for<Token, detail::task_signature_t<T>>
auto siesta_initiate(task<T>&& t, Token&& token) {
    namespace net = boost::asio;
    using sig = detail::task_signature_t<T>;
    return net::async_initiate<Token, sig>(
        [](auto handler, task<T> t) {
            executor ex = asio::detail::task_executor(handler);
            net::any_io_executor done_ex = net::get_associated_executor(handler, net::system_executor());
            auto stop = siesta::detail::cache::make_shared<std::stop_source>();
            auto slot = net::get_associated_cancellation_slot(handler);
            if (slot.is_connected())
                slot.assign([stop](net::cancellation_type) { stop->request_stop(); });
            detail::start(ex, stop->get_token(), std::move(t),
                          [h = std::move(handler), done_ex, stop](std::exception_ptr e,
                                                                  std::optional<value_t<T>> v) mutable {
                              net::get_associated_cancellation_slot(h).clear();
                              if constexpr (std::is_void_v<T>) {
                                  net::post(done_ex, net::append(std::move(h), std::move(e)));
                              } else {
                                  static_assert(std::is_default_constructible_v<T>,
                                                "awaiting task<T> as an Asio operation needs a default-"
                                                "constructible T (Asio passes T{} on failure); use asio::to()");
                                  net::post(done_ex,
                                            net::append(std::move(h), std::move(e), v ? std::move(*v) : T{}));
                              }
                          });
        },
        token, std::move(t)); // async_initiate takes the token by lvalue reference
}

namespace asio {

// Runs an Asio coroutine on `ex` and awaits it.
template <class T>
task<T> from(boost::asio::any_io_executor ex, boost::asio::awaitable<T, boost::asio::any_io_executor> aw) {
    if constexpr (std::is_void_v<T>)
        co_await boost::asio::co_spawn(ex, std::move(aw), use_task);
    else
        co_return co_await boost::asio::co_spawn(ex, std::move(aw), use_task);
}

// Asio backend only: runs it on the awaiting task's own executor.
template <class T, class E = executor> // E: dependent, so the branch below is only checked when taken
task<T> from(boost::asio::awaitable<T, boost::asio::any_io_executor> aw) {
    static_assert(detail::shared_executors || sizeof(T*) == 0,
                  "with the native backend, say which io_context runs the Asio coroutine: "
                  "asio::from(io.get_executor(), awaitable)");
    if constexpr (detail::shared_executors) {
        E ex = co_await this_task::executor();
        if constexpr (std::is_void_v<T>)
            co_await from(boost::asio::any_io_executor(ex), std::move(aw));
        else
            co_return co_await from(boost::asio::any_io_executor(ex), std::move(aw));
    }
}

template <class T>
boost::asio::awaitable<T, boost::asio::any_io_executor> to(task<T> t) {
    namespace net = boost::asio;
    using V = value_t<T>;
    std::optional<V> r = co_await net::async_initiate<const net::use_awaitable_t<>&,
                                                      void(std::exception_ptr, std::optional<V>)>(
        [](auto handler, task<T> t) {
            executor ex = asio::detail::task_executor(handler);
            net::any_io_executor done_ex = net::get_associated_executor(handler);
            siesta::detail::start(ex, {}, std::move(t),
                          [h = std::move(handler), done_ex](std::exception_ptr e, std::optional<V> v) mutable {
                              net::post(done_ex, net::append(std::move(h), std::move(e), std::move(v)));
                          });
        },
        net::use_awaitable, std::move(t));
    if constexpr (!std::is_void_v<T>)
        co_return std::move(*r);
}

} // namespace asio
} // namespace siesta
