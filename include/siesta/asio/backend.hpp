#pragma once
// Physical backend: Boost.Asio. Provides scheduling, work tracking and
// timers. The coroutine type itself is siesta::task, not asio::awaitable.
//
// User code includes <siesta/siesta.hpp>, not this file. To mix with
// existing Asio code see <siesta/asio/interop.hpp>.

#include <siesta/cache.hpp>
#include <siesta/asio/errors.hpp>
#include <siesta/errors.hpp>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#if defined(BOOST_ASIO_HAS_POSIX_STREAM_DESCRIPTOR) || !defined(_WIN32)
#include <boost/asio/posix/stream_descriptor.hpp>
#include <fcntl.h>
#include <poll.h>
#include <cerrno>
#define SIESTA_ASIO_IO 1
#endif
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/system/error_code.hpp>
#include <boost/system/system_error.hpp>

#include <chrono>
#include <exception>
#include <atomic>
#include <memory>
#include <optional>
#include <system_error>
#include <utility>

namespace siesta {

namespace detail::asio {

struct backend {
    using executor = boost::asio::any_io_executor;
    using event_loop = boost::asio::io_context;
    using thread_pool = boost::asio::thread_pool;
    using work_guard = boost::asio::executor_work_guard<executor>;

    template <class F>
    static void post(const executor& ex, F&& f) {
        boost::asio::post(ex, std::forward<F>(f));
    }

    static executor make_strand(const executor& ex) { return boost::asio::make_strand(ex); }

    // Optional hook used by attempt(): error code of a backend-specific exception.
    static std::optional<std::error_code> code_of(const std::exception_ptr& e) {
        try {
            std::rethrow_exception(e);
        } catch (const boost::system::system_error& x) {
            return std::error_code(x.code());
        } catch (...) {
            return std::nullopt;
        }
    }

    class timer_handle {
        std::shared_ptr<boost::asio::steady_timer> t_;

    public:
        explicit timer_handle(std::shared_ptr<boost::asio::steady_timer> t) : t_(std::move(t)) {}
        // Asio IO objects aren't thread-safe: cancel on the timer's executor.
        void cancel() const {
            boost::asio::post(t_->get_executor(), [t = t_] { t->cancel(); });
        }
    };

    template <class F>
    static timer_handle wait_until(const executor& ex, std::chrono::steady_clock::time_point tp, F on_fire) {
        // On a strand: cancel() may be called from any thread, and on a
        // multi-threaded context two posted cancels could otherwise run at
        // once (Asio timers aren't thread-safe).
        auto t = siesta::detail::cache::make_shared<boost::asio::steady_timer>(boost::asio::make_strand(ex), tp);
        t->async_wait([t, f = std::move(on_fire)](const boost::system::error_code& ec) mutable { f(!ec); });
        return timer_handle(std::move(t));
    }

#if defined(SIESTA_ASIO_IO)
    enum class io_dir : unsigned char { read = 0, write = 1 };

    // Readiness through a posix::stream_descriptor on a dup() of the fd. All
    // its calls run on a strand (Asio I/O objects aren't thread-safe), so it
    // stops watching asynchronously -- watching a duplicate means the
    // caller may close its fd at once: when the number is reused, Asio's
    // late epoll removal can't hit the new file.
    // Asio cancels both directions at once, so a wait that is cancelled
    // without having asked for it reports "ready": the caller's syscall
    // retry then simply waits again.
    class io_handle {
        static int duplicate(int fd) {
            int d = ::fcntl(fd, F_DUPFD_CLOEXEC, 0);
            if (d < 0)
                throw std::system_error(errno, std::generic_category(), "dup");
            return d;
        }
        struct state {
            boost::asio::posix::stream_descriptor d;
            state(const executor& ex, int fd) : d(boost::asio::make_strand(ex), duplicate(fd)) {}
        };
        std::shared_ptr<state> st_;

    public:
        class wait_handle {
            std::shared_ptr<state> st_;
            std::shared_ptr<std::atomic<bool>> cancelled_;

        public:
            wait_handle(std::shared_ptr<state> st, std::shared_ptr<std::atomic<bool>> c)
                : st_(std::move(st)), cancelled_(std::move(c)) {}
            void cancel() const {
                cancelled_->store(true, std::memory_order_release);
                boost::asio::post(st_->d.get_executor(), [st = st_] { st->d.cancel(); });
            }
        };

        io_handle(const executor& ex, int fd) : st_(siesta::detail::cache::make_shared<state>(ex, fd)) {}
        io_handle(io_handle&&) noexcept = default;
        io_handle& operator=(io_handle&&) noexcept = default;
        ~io_handle() {
            if (st_) // completes pending waits (operation_aborted), then closes the duplicate
                boost::asio::post(st_->d.get_executor(), [st = st_] {
                    boost::system::error_code ignored;
                    st->d.cancel(ignored);
                    st->d.close(ignored);
                });
        }

        template <class F>
        wait_handle wait(const executor& ex, io_dir dir, F f) {
            auto cancelled = siesta::detail::cache::make_shared<std::atomic<bool>>(false);
            auto type = dir == io_dir::read ? boost::asio::posix::descriptor_base::wait_read
                                            : boost::asio::posix::descriptor_base::wait_write;
            boost::asio::post(st_->d.get_executor(), [st = st_, type, cancelled, ex, f = std::move(f)]() mutable {
                if (!st->d.is_open()) { // closed before the wait started
                    boost::asio::post(ex, [f = std::move(f)]() mutable { f(false); });
                    return;
                }
                st->d.async_wait(type, [st, cancelled, ex, f = std::move(f)](const boost::system::error_code& ec) mutable {
                    bool ready = !(ec && (cancelled->load(std::memory_order_acquire) || !st->d.is_open()));
                    boost::asio::post(ex, [f = std::move(f), ready]() mutable { f(ready); });
                });
                // Asio starts waits without a speculative check, on edge-
                // triggered epoll: readiness that arrived before the wait was
                // registered (after the caller's EAGAIN) would not wake it.
                // So look now; if it is ready, end the wait(s) at once -- a
                // wait cancelled without asking reports "ready", which is
                // at worst a spurious wake-up.
                pollfd p{st->d.native_handle(), static_cast<short>(type == boost::asio::posix::descriptor_base::wait_read ? POLLIN : POLLOUT), 0};
                if (::poll(&p, 1, 0) > 0) {
                    boost::system::error_code ignored;
                    st->d.cancel(ignored);
                }
            });
            return wait_handle(st_, std::move(cancelled));
        }
    };
    using io_wait_handle = io_handle::wait_handle;
#endif
};

} // namespace detail::asio
} // namespace siesta
