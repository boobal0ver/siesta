#pragma once
// Logical error vocabulary. No backend dependencies.

#include <concepts>
#include <exception>
#include <stdexcept>
#include <system_error>

namespace siesta {

// Thrown into a coroutine whose operation was cancelled (e.g. it lost a
// any race or hit timeout).
struct cancelled_error : std::system_error {
    cancelled_error()
        : std::system_error(std::make_error_code(std::errc::operation_canceled),
                            "siesta: operation cancelled") {}
};

// Thrown by timeout.
struct timeout_error : std::system_error {
    timeout_error()
        : std::system_error(std::make_error_code(std::errc::timed_out),
                            "siesta: operation timed out") {}
};

namespace detail {
// One shared instance each. Building a system_error formats its message
// (strerror and a locale lookup under a lock), which cost more than the rest
// of a cancellation. Catch them by const reference.
inline const std::exception_ptr& cancelled_ptr() {
    static const std::exception_ptr p = std::make_exception_ptr(cancelled_error{});
    return p;
}
inline const std::exception_ptr& timeout_ptr() {
    static const std::exception_ptr p = std::make_exception_ptr(timeout_error{});
    return p;
}
} // namespace detail

// Thrown by adapt<> when every copy of the callback was destroyed without
// being called (the legacy library dropped it), so the operation can never
// complete.
struct abandoned_error : std::runtime_error {
    abandoned_error()
        : std::runtime_error("siesta: callback destroyed without being called") {}
};

// Thrown by channel<T>::send() on a closed channel.
struct channel_closed_error : std::runtime_error {
    channel_closed_error() : std::runtime_error("siesta: channel closed") {}
};

// error_traits<E> tells adapt<Sig> that a leading callback argument of type E
// is an error channel, and how to turn it into an exception.
// Specialise it for your library's error type, e.g.:
//
//   template <> struct siesta::error_traits<mylib::status> {
//       static bool failed(const mylib::status& s) { return !s.ok(); }
//       static std::exception_ptr to_exception(const mylib::status& s) {
//           return std::make_exception_ptr(mylib::error(s));
//       }
//   };
template <class E>
struct error_traits {};

template <>
struct error_traits<std::error_code> {
    static bool failed(const std::error_code& e) noexcept { return static_cast<bool>(e); }
    static std::exception_ptr to_exception(const std::error_code& e) {
        return std::make_exception_ptr(std::system_error(e));
    }
};

template <>
struct error_traits<std::exception_ptr> {
    static bool failed(const std::exception_ptr& e) noexcept { return static_cast<bool>(e); }
    static std::exception_ptr to_exception(const std::exception_ptr& e) noexcept { return e; }
};

template <class E>
concept error_like = requires(const E& e) {
    { error_traits<E>::failed(e) } -> std::convertible_to<bool>;
    { error_traits<E>::to_exception(e) } -> std::same_as<std::exception_ptr>;
};

} // namespace siesta
