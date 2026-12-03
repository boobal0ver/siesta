// result<T> / attempt(): errors as values. Built twice: C++20 (built-in
// expected) and C++23 (std::expected). Logical layer only.

#include <siesta/siesta.hpp>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>

using namespace siesta;
using namespace std::chrono_literals;

static int failures = 0;
#define CHECK(expr)                                                                       \
    do {                                                                                  \
        if (!(expr)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #expr); \
            ++failures;                                                                   \
        }                                                                                 \
    } while (0)

task<int> value() { co_return 42; }
task<void> nothing() { co_return; }
task<int> fails_with(std::errc e) {
    throw std::system_error(std::make_error_code(e));
    co_return 0;
}
task<int> fails_unknown() {
    throw 17; // not a std::exception at all
    co_return 0;
}

void legacy(std::function<void(std::error_code, std::string)> cb) {
    std::thread([cb] { cb(std::make_error_code(std::errc::connection_refused), {}); }).detach();
}

task<void> test_try() {
    auto v = co_await attempt(value());
    CHECK(v && *v == 42 && v.value() == 42);

    auto n = co_await attempt(nothing());
    CHECK(n.has_value());

    auto e = co_await attempt(fails_with(std::errc::permission_denied));
    CHECK(!e && e.error() == std::errc::permission_denied);
    CHECK(e.value_or(-1) == -1);

    auto u = co_await attempt(fails_unknown());
    CHECK(!u && u.error() == errc::unknown_exception);

    // Composes with adapt: the callback's error_code comes through unchanged.
    auto a = co_await attempt(adapt<void(std::error_code, std::string)>([](auto cb) { legacy(cb); }));
    CHECK(!a && a.error() == std::errc::connection_refused);

    // Abandoned callback.
    auto ab = co_await attempt(adapt<void(int)>([](auto) {}));
    CHECK(!ab && ab.error() == errc::abandoned);

    // Timeouts and cancellation become codes too.
    auto t = co_await attempt(with_timeout(adapt<void(int)>([](auto cb) {
                                            std::thread([cb] {
                                                std::this_thread::sleep_for(50ms);
                                                cb(1);
                                            }).detach();
                                        }),
                                        2ms));
    CHECK(!t && t.error() == std::errc::timed_out);

    sync::mutex m;
    auto held = co_await m.lock();
    auto l = co_await attempt(m.lock(2ms));
    CHECK(!l && l.error() == std::errc::timed_out);

    sync::channel<int> ch(1);
    ch.close();
    auto s = co_await attempt(ch.send(1));
    CHECK(!s && s.error() == errc::channel_closed);

    // Composes with all.
    auto both = co_await attempt(when_all(value(), fails_with(std::errc::io_error)));
    CHECK(!both && both.error() == std::errc::io_error);
}

void test_expected_api() {
    result<int> ok = 5;
    result<int> bad = unexpected(std::make_error_code(std::errc::invalid_argument));
    CHECK(ok == 5 && !(bad == 5));
    CHECK(bad == unexpected(std::make_error_code(std::errc::invalid_argument)));
    CHECK(bad.error_or(std::error_code{}) == std::errc::invalid_argument);
    CHECK(ok.error_or(std::error_code{}) == std::error_code{});

    bool threw = false;
    try {
        (void)bad.value();
    } catch (const bad_expected_access<std::error_code>& x) {
        threw = x.error() == std::errc::invalid_argument;
    }
    CHECK(threw);

    result<std::string> s(std::in_place, 3, 'x');
    CHECK(s->size() == 3 && *s == "xxx");

    result<void> v;
    result<void> verr = unexpected(make_error_code(errc::abandoned));
    CHECK(v && !verr && verr.error().category() == category());
}

int main() {
    test_expected_api();
    // run also composes: no exception crosses main().
    auto r = run(attempt(fails_with(std::errc::timed_out)));
    CHECK(!r && r.error() == std::errc::timed_out);
    run(test_try());

    if (failures) {
        std::fprintf(stderr, "%d failure(s)\n", failures);
        return EXIT_FAILURE;
    }
    std::printf("result: all tests passed (%s)\n",
                SIESTA_HAS_STD_EXPECTED ? "std::expected" : "siesta::expected");
}
