#pragma once
// Backend selection + the backend contract.
//
// siesta has two layers:
//
//   logical  (siesta::task, spawn, adapt, when_all, task_scope, ...)
//            Implemented once, in terms of the small contract below. User
//            code and adapters only ever see this layer.
//
//   physical (siesta::backend)
//            Where work physically runs. Selected at compile time:
//              default            siesta's own runtime (siesta/native/backend.hpp)
//              SIESTA_ASIO_BACKEND  Boost.Asio (siesta/asio/backend.hpp)
//
// siesta::task is our own coroutine type. A backend does not provide the
// coroutine machinery, only scheduling, work tracking and timers. To add a
// backend, write a struct modelling `backend_like` and build with:
//   -DSIESTA_BACKEND=::my::backend -DSIESTA_BACKEND_HEADER='<my/backend.hpp>'
//
// ---------------------------------------------------------------------------
// Backend contract (B is the backend struct):
//
//   B::executor              copyable, equality-comparable handle to an
//                            execution resource
//   B::event_loop                  single-threaded context: get_executor(), run(),
//                            stop(). run() returns once there is no more work.
//                            Exceptions thrown by posted functions propagate
//                            out of run().
//   B::thread_pool                  pool(n), get_executor(), join(), stop()
//   B::work_guard            work_guard(executor): while alive, the context's
//                            run() does not return for lack of work.
//                            Move-constructible.
//
//   B::post(ex, f)           run f() later on ex. Never inline.
//   B::make_strand(ex)            executor that runs posted functions one at a time
//   B::code_of(eptr)         optional: std::optional<std::error_code> for
//                            backend exception types (used by attempt())
//   B::wait_until(ex, tp, f) call f(bool fired) on ex at steady time tp.
//                            Returns a copyable handle; handle.cancel() is
//                            thread-safe and makes it complete early with false.
//                            A pending wait counts as work.
//
// (std::execution note: C++26 has schedulers but no timers, so a std
// backend needs a timer source of its own.)
// ---------------------------------------------------------------------------

#include <siesta/errors.hpp>

#include <chrono>
#include <concepts>
#include <utility>

#if defined(SIESTA_BACKEND)
#if defined(SIESTA_BACKEND_HEADER)
#include SIESTA_BACKEND_HEADER
#endif
#elif defined(SIESTA_ASIO_BACKEND) // Boost.Asio: io_context, thread_pool, steady_timer
#include <siesta/asio/backend.hpp>
#define SIESTA_BACKEND ::siesta::detail::asio::backend
#else // siesta's own runtime (the default)
#include <siesta/native/backend.hpp>
#define SIESTA_BACKEND ::siesta::detail::native::backend
#endif

namespace siesta {

namespace detail {
struct noop {
    void operator()() const noexcept {}
};
struct noop_timer_cb {
    void operator()(bool) const noexcept {}
};
} // namespace detail

template <class B>
concept backend_like =
    requires {
        typename B::executor;
        typename B::event_loop;
        typename B::thread_pool;
        typename B::work_guard;
    } &&
    std::copy_constructible<typename B::executor> && std::equality_comparable<typename B::executor> &&
    std::move_constructible<typename B::work_guard> &&
    std::constructible_from<typename B::work_guard, const typename B::executor&> &&
    requires(const typename B::executor& ex, typename B::event_loop& loop,
             std::chrono::steady_clock::time_point tp) {
        { loop.get_executor() } -> std::convertible_to<typename B::executor>;
        loop.run();
        B::post(ex, detail::noop{});
        { B::make_strand(ex) } -> std::convertible_to<typename B::executor>;
        B::wait_until(ex, tp, detail::noop_timer_cb{}).cancel();
    };

using backend = SIESTA_BACKEND;
static_assert(backend_like<backend>, "SIESTA_BACKEND does not model siesta::backend_like");

} // namespace siesta
