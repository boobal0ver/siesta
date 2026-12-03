#pragma once
// siesta::list_view<T>: a read-only view of contiguous elements, for
// parameters. It is a std::span<const T> that also takes a braced list:
//
//   void set_alpn(siesta::list_view<std::string_view> protocols);
//   ctx.set_alpn({"h2", "http/1.1"});   // a braced list
//   ctx.set_alpn(names);                // a std::vector, std::array or span
//
// Like every view it must outlive its use. A braced list lives until the end
// of the full expression, which covers `co_await f({...})` but not a named
// variable.
//
// siesta::string_range: any range whose elements convert to std::string_view
// (std::vector<std::string>, std::array<const char*, N>, a span of views...),
// for parameters that take a list of strings.

#include <concepts>
#include <initializer_list>
#include <ranges>
#include <span>
#include <string_view>

namespace siesta {

template <class T>
struct list_view : std::span<const T> {
    using std::span<const T>::span;
    list_view() = default;
    list_view(std::span<const T> s) noexcept : std::span<const T>(s) {}
    list_view(std::initializer_list<T> l) noexcept : std::span<const T>(l.begin(), l.size()) {}
};

template <class R>
concept string_range =
    std::ranges::input_range<R> && std::convertible_to<std::ranges::range_reference_t<R>, std::string_view>;

} // namespace siesta
