#pragma once
// Errors as values, alongside exceptions.
//
//   siesta::expected<T, E>    std::expected on C++23, otherwise a compatible
//                                subset implemented here (same names/semantics)
//   siesta::result<T>         expected<T, std::error_code>
//   co_await attempt(t)             runs task t, returns result<T>, never throws
//
//   auto r = co_await attempt(http.get(url));
//   if (!r) log(r.error().message()); else use(*r);
//
// attempt() composes with everything: attempt(adapt<...>(...)), run(attempt(t)),
// attempt(when_all(...)), attempt(m.lock(1s)) ...
//
// Exceptions are mapped to std::error_code:
//   std::system_error (incl. cancelled, timed_out, http::error)
//                                   -> its code()
//   backend errors (e.g. boost::system::system_error) -> their code
//   abandoned / closed              -> siesta::errc::{abandoned, closed}
//   anything else                   -> siesta::errc::unknown_exception
// Define SIESTA_USE_OWN_EXPECTED to use the built-in type even on C++23.

#include <siesta/core.hpp>
#include <siesta/errors.hpp>

#include <cstdlib>
#include <exception>
#include <optional>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>
#include <version>

#if defined(__cpp_lib_expected) && __cpp_lib_expected >= 202202L && !defined(SIESTA_USE_OWN_EXPECTED)
#include <expected>
#define SIESTA_HAS_STD_EXPECTED 1
#else
#define SIESTA_HAS_STD_EXPECTED 0
#endif

// --- siesta::errc ----------------------------------------------------------------

namespace siesta {

enum class errc {
    abandoned = 1,     // callback destroyed without being called
    channel_closed,    // send() on a closed channel
    unknown_exception, // an exception without an error code
};

inline const std::error_category& category() noexcept {
    struct impl final : std::error_category {
        const char* name() const noexcept override { return "siesta"; }
        std::string message(int c) const override {
            switch (static_cast<errc>(c)) {
            case errc::abandoned: return "callback destroyed without being called";
            case errc::channel_closed: return "channel closed";
            case errc::unknown_exception: return "unknown exception";
            }
            return "unknown siesta error";
        }
    };
    static const impl c;
    return c;
}

inline std::error_code make_error_code(errc e) noexcept { return {static_cast<int>(e), category()}; }

} // namespace siesta

template <>
struct std::is_error_code_enum<siesta::errc> : std::true_type {};

// --- siesta::expected ---------------------------------------------------------------

namespace siesta {

#if SIESTA_HAS_STD_EXPECTED

using std::bad_expected_access;
using std::expected;
using std::unexpect;
using std::unexpect_t;
using std::unexpected;

#else

template <class E>
class unexpected {
    E e_;

public:
    constexpr explicit unexpected(E e) : e_(std::move(e)) {}
    constexpr const E& error() const& noexcept { return e_; }
    constexpr E& error() & noexcept { return e_; }
    constexpr E&& error() && noexcept { return std::move(e_); }
};
template <class E>
unexpected(E) -> unexpected<E>;

struct unexpect_t {
    explicit unexpect_t() = default;
};
inline constexpr unexpect_t unexpect{};

template <class E>
class bad_expected_access : public std::exception {
    E e_;

public:
    explicit bad_expected_access(E e) : e_(std::move(e)) {}
    const char* what() const noexcept override { return "bad expected access"; }
    const E& error() const& noexcept { return e_; }
};

namespace detail {
template <class E>
[[noreturn]] void throw_bad_expected_access(const E& e) {
#if defined(__cpp_exceptions)
    throw bad_expected_access<E>(e);
#else
    (void)e;
    std::abort();
#endif
}
template <class T>
inline constexpr bool is_unexpected = false;
template <class E>
inline constexpr bool is_unexpected<unexpected<E>> = true;
} // namespace detail

// Subset of std::expected: construction, has_value/bool, value, error,
// operator* / ->, value_or, error_or, comparison with values and unexpected.
template <class T, class E>
class expected {
    std::variant<T, E> v_; // index 0 = value, 1 = error

public:
    using value_type = T;
    using error_type = E;
    using unexpected_type = unexpected<E>;

    constexpr expected()
        requires std::is_default_constructible_v<T>
        : v_(std::in_place_index<0>) {}

    template <class U = T>
        requires(std::is_constructible_v<T, U &&> && !std::is_same_v<std::remove_cvref_t<U>, expected> &&
                 !detail::is_unexpected<std::remove_cvref_t<U>> &&
                 !std::is_same_v<std::remove_cvref_t<U>, std::in_place_t>)
    constexpr expected(U&& v) : v_(std::in_place_index<0>, std::forward<U>(v)) {}

    template <class G>
    constexpr expected(const unexpected<G>& u) : v_(std::in_place_index<1>, u.error()) {}
    template <class G>
    constexpr expected(unexpected<G>&& u) : v_(std::in_place_index<1>, std::move(u).error()) {}

    template <class... A>
    constexpr explicit expected(std::in_place_t, A&&... a) : v_(std::in_place_index<0>, std::forward<A>(a)...) {}
    template <class... A>
    constexpr explicit expected(unexpect_t, A&&... a) : v_(std::in_place_index<1>, std::forward<A>(a)...) {}

    constexpr bool has_value() const noexcept { return v_.index() == 0; }
    constexpr explicit operator bool() const noexcept { return has_value(); }

    constexpr T& value() & {
        if (!has_value())
            detail::throw_bad_expected_access(error());
        return std::get<0>(v_);
    }
    constexpr const T& value() const& {
        if (!has_value())
            detail::throw_bad_expected_access(error());
        return std::get<0>(v_);
    }
    constexpr T&& value() && {
        if (!has_value())
            detail::throw_bad_expected_access(error());
        return std::get<0>(std::move(v_));
    }

    constexpr E& error() & noexcept { return std::get<1>(v_); }
    constexpr const E& error() const& noexcept { return std::get<1>(v_); }
    constexpr E&& error() && noexcept { return std::get<1>(std::move(v_)); }

    constexpr T& operator*() & noexcept { return std::get<0>(v_); }
    constexpr const T& operator*() const& noexcept { return std::get<0>(v_); }
    constexpr T&& operator*() && noexcept { return std::get<0>(std::move(v_)); }
    constexpr T* operator->() noexcept { return &std::get<0>(v_); }
    constexpr const T* operator->() const noexcept { return &std::get<0>(v_); }

    template <class U>
    constexpr T value_or(U&& d) const& {
        return has_value() ? **this : static_cast<T>(std::forward<U>(d));
    }
    template <class U>
    constexpr T value_or(U&& d) && {
        return has_value() ? std::move(**this) : static_cast<T>(std::forward<U>(d));
    }
    template <class G = E>
    constexpr E error_or(G&& d) const& {
        return has_value() ? static_cast<E>(std::forward<G>(d)) : error();
    }

    template <class U>
    friend constexpr bool operator==(const expected& x, const U& v)
        requires(!detail::is_unexpected<U> && !std::is_same_v<U, expected>)
    {
        return x.has_value() && *x == v;
    }
    template <class G>
    friend constexpr bool operator==(const expected& x, const unexpected<G>& u) {
        return !x.has_value() && x.error() == u.error();
    }
};

template <class E>
class expected<void, E> {
    std::optional<E> e_;

public:
    using value_type = void;
    using error_type = E;
    using unexpected_type = unexpected<E>;

    constexpr expected() noexcept = default;
    template <class G>
    constexpr expected(const unexpected<G>& u) : e_(u.error()) {}
    template <class G>
    constexpr expected(unexpected<G>&& u) : e_(std::move(u).error()) {}
    template <class... A>
    constexpr explicit expected(unexpect_t, A&&... a) : e_(std::in_place, std::forward<A>(a)...) {}

    constexpr bool has_value() const noexcept { return !e_; }
    constexpr explicit operator bool() const noexcept { return has_value(); }
    constexpr void value() const {
        if (e_)
            detail::throw_bad_expected_access(*e_);
    }
    constexpr void operator*() const noexcept {}
    constexpr E& error() & noexcept { return *e_; }
    constexpr const E& error() const& noexcept { return *e_; }
    constexpr E&& error() && noexcept { return std::move(*e_); }
    template <class G = E>
    constexpr E error_or(G&& d) const& {
        return has_value() ? static_cast<E>(std::forward<G>(d)) : *e_;
    }
};

#endif

template <class T>
using result = expected<T, std::error_code>;

// --- exceptions -> error codes ----------------------------------------------------------

namespace detail {
template <class B> // optional backend hook: B::code_of(eptr) -> optional<error_code>
std::optional<std::error_code> backend_error_code(const std::exception_ptr& e) {
    if constexpr (requires { B::code_of(e); })
        return B::code_of(e);
    else
        return std::nullopt;
}
} // namespace detail

inline std::error_code code_of(const std::exception_ptr& e) {
    if (!e)
        return {};
    if (std::optional<std::error_code> c = detail::backend_error_code<backend>(e))
        return *c;
    try {
        std::rethrow_exception(e);
    } catch (const std::system_error& x) {
        return x.code();
    } catch (const abandoned_error&) {
        return errc::abandoned;
    } catch (const channel_closed_error&) {
        return errc::channel_closed;
    } catch (...) {
        return errc::unknown_exception;
    }
}

// --- attempt ----------------------------------------------------------------------------

namespace detail {
template <class T>
task<result<T>> attempt_task(task<T> t) {
    std::exception_ptr ep;
    try {
        if constexpr (std::is_void_v<T>) {
            co_await std::move(t);
            co_return result<void>{};
        } else {
            co_return result<T>(std::in_place, co_await std::move(t));
        }
    } catch (...) {
        ep = std::current_exception();
    }
    co_return result<T>(unexpected(code_of(ep)));
}
} // namespace detail

inline constexpr struct attempt_fn {
    template <class T>
    task<result<T>> operator()(task<T> t) const {
        return detail::attempt_task(std::move(t));
    }
    template <awaiter A>
    task<result<await_result_t<A>>> operator()(A a) const {
        return detail::attempt_task(to_task(std::move(a)));
    }
} attempt{};

} // namespace siesta
