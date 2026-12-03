# Style

These rules apply to siesta and to every library built on it (oblomov, scheherazade, ...).

## Names

1. **Everything is lowercase `snake_case`**: types, functions, variables, namespaces, files, concepts. The only exceptions are macros, which are `UPPER_CASE` and prefixed with the project name (`SIESTA_BACKEND`, `SCHEHERAZADE_TESTS`).
2. **Readable beats short.** Use the established name when one exists, as in the standard library, Asio or C++26 `std::execution`: `when_all`, `when_any`, `with_timeout`, `sleep_for`, `sleep_until`, `event_loop`, `thread_pool`, `make_strand`, `run_on`, `task_scope`, `cancelled_error`. Don't shorten a clear name just to make it shorter.
3. **Move a word into a namespace only when it's really a scope** (a family of related things, or a third-party library), not just to save characters:

   | not this | this |
   |---|---|
   | `async_mutex`, `async_semaphore` | `sync::mutex`, `sync::semaphore` |
   | `curl_client`, `beast_client` | `oblomov::curl::client`, `oblomov::beast::client` |
   | `this_executor()` | `this_task::executor()` |
   | `set_default_executor(ex)` | `global::set(ex)` |
   | `from_asio`, `to_asio` | `asio::from`, `asio::to` |

4. **The same operation with a timeout is an overload, not a new name**: `lock()` and `lock(1s)`, `recv()` and `recv(1s)`. Keep separate names where the arguments mean different things, like `sleep_for(duration)` versus `sleep_until(time_point)`.
5. **Exceptions end in `_error`**: `siesta::cancelled_error`, `timeout_error`, `abandoned_error`, `channel_closed_error`. A library's general failure type is just `error` in its namespace: `oblomov::error`, `shahrzad::error`.
6. **Don't collide with the C library.** A name that's also a POSIX function (`sleep`, `select`, `poll`, ...) causes ambiguity under `using namespace siesta;`.
7. **Variables must not reuse type names.** Name variables by their role: `event_loop io;`, `thread_pool workers(8);`, `task_scope group(ex);`.

## Namespaces and projects

- **Each project has its own top-level namespace and name,** which never contains another project's name. The HTTP library is `oblomov`, not `siesta_http` or `siesta::http`.
- **The namespace may be a short form of the project name.** The project name is what you clone, install and configure: the repository, the CMake package and its options, the pkg-config files, the test and program names (`scheherazade`, `find_package(scheherazade)`, `SCHEHERAZADE_TESTS`, `scheherazade.rdkafka`). The namespace is what you type in code: the C++ namespace, the include directory and the CMake targets (`shahrzad::producer`, `<shahrzad/shahrzad.hpp>`, `shahrzad::shahrzad`). Where they are the same (siesta, oblomov), there is nothing to choose.
- **A library refers to siesta with a qualified name** (`siesta::task<T>`) in its public headers, so it doesn't re-export siesta names.
- **What users need is in the project's root namespace** (`shahrzad::producer`, `siesta::task`). A sub-namespace only when it means something to users: a family of related things (`siesta::net`, `siesta::sync`), the interfaces (`shahrzad::abstract`), or a backend users really choose between (`oblomov::curl`, `oblomov::beast`, `oblomov::http`).
- **Everything else goes in `detail`,** in a `detail/` header where it is large (`<shahrzad/detail/rdkafka.hpp>`). That includes a backend users don't choose by name: siesta's runtimes are `siesta::detail::native` and `siesta::detail::asio`, and scheherazade's librdkafka code is `shahrzad::detail`. Never a name with a double underscore (`__detail`): those are reserved for the compiler and the standard library.
- **Interfaces with no third-party dependency go in `<namespace>::abstract`,** with their own header (`<shahrzad/abstract.hpp>`), so code can be written and tested against them without the library behind them.
- **The public API is made of function objects** (`inline constexpr struct when_all_fn {...} when_all{};`), so argument-dependent lookup can't hijack it.

## Files and layout

```
<project>/                 one git repository per project
  CMakeLists.txt           standalone project
  STYLE.md  STATUS.md      these rules (the same file in every repository); stabilization notes
  include/<namespace>/*.hpp  short file names: task.hpp, sync.hpp, client.hpp; <namespace>.hpp includes the main API
  include/<namespace>/detail/  internals
  tests/  examples/  benchmarks/
  tests/packaging/         installs the project and builds a consumer every supported way
  external/siesta/         a library built on siesta: siesta as a git submodule
```

- **A library built on siesta takes siesta from the including project** if it already has `siesta::siesta`, else from its `external/siesta` submodule, else installed (`find_package(siesta)`, also with `-D<PROJECT>_BUNDLED_SIESTA=OFF`). Its packaging test covers both.

- **CMake targets** are `<namespace>::<namespace>` (what most users link), `<namespace>::abstract` for interfaces alone where they are split off, and `<namespace>::<backend>` for a backend users choose, e.g. `oblomov::curl`. Options are `<PROJECT>_TESTS` and `<PROJECT>_EXAMPLES`, plus `<PROJECT>_<ADAPTER>` for an adapter that is opt-in (`OBLOMOV_HTTP`). Test names are `<project>.<suite>`.
- **Headers use `#pragma once`.** Include order is: the project's own headers, then other projects, then third-party libraries, then the standard library.

## Code

- C++20 is required, and C++23 features are used when available (`std::expected`).
- Formatting follows the existing code: 4-space indent, braces on the same line, about 120 columns.
- Comments explain *why* and give guarantees, not what the code obviously does.

## Parameters

- **Take strings as `std::string_view`** and byte buffers as `std::span`, so callers can pass whatever they hold without a copy or a conversion.
- **Take a list as `siesta::list_view<T>`** (a `std::span<const T>` that also takes a braced list), and a list of strings as any `siesta::string_range` plus a `std::initializer_list<std::string_view>` overload, so `std::vector<std::string>` and `{"a", "b"}` both work.
- **Take file paths as `const std::filesystem::path&`** (or by value in a coroutine): it takes a `std::string`, a `std::string_view` and a literal.
- **A view must not outlive its use in a coroutine.** Tasks are lazy: a `string_view` parameter of a coroutine dangles if the caller's string is gone before the task runs. A coroutine that keeps a string past its first suspension takes it from a plain function: `task<T> f(std::string_view s) { return f_impl(std::string(s)); }`. The everyday calls copy what they are given (`oblomov::client::get`, `shahrzad::abstract::producer::send`), so their tasks can be stored; a view-only path for hot code is named for it (`send(request)`, `send_borrowed(record)`) and its contract type says it is views.
- **A string the object keeps** is taken as `std::string_view` and copied into its member.
- Don't put `co_await` inside `?:`, `||` or `&&`: GCC has miscompiled such expressions (a condition came out wrong although every value in it was right). Await into a variable first: `bool ok = co_await f(); if (!ok || ...)`.
- **In a coroutine, no structured binding by value whose hidden object lives across a `co_await`,** and never one initialized from `co_await`. GCC 15 corrupts that hidden object when the await really suspends (heap corruption under load), and warns `'<anonymous>' may be used uninitialized` at `-O2` on the remaining cases. Await into a named variable and bind by reference: `auto got = co_await f(); auto& [a, b] = got;`. For a range-for over a braced list: `for (auto& item : {...}) { auto& [a, b] = item; ... }`. Plain functions are unaffected.
