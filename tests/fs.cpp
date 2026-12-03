// siesta::fs: files on io_uring or the blocking pool. Backend-independent.
// Runs itself a second time with SIESTA_FS_ENGINE=threads when io_uring is
// available, so both engines are tested.

#include <siesta/fs.hpp>
#include <siesta/siesta.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <system_error>
#include <thread>

#include <sys/wait.h>
#include <unistd.h>

using namespace siesta;
using namespace std::chrono_literals;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c);                                 \
            std::abort();                                                                                              \
        }                                                                                                              \
    } while (0)

static std::string dir;

static std::string pattern(std::size_t n, unsigned seed) {
    std::string s(n, '\0');
    for (std::size_t i = 0; i < n; ++i)
        s[i] = static_cast<char>((i * 2654435761u + seed) >> 13);
    return s;
}

static task<void> whole_files() {
    auto data = pattern(3 << 20, 1); // 3 MB
    co_await fs::write_file(dir + "/whole", data);
    CHECK(co_await fs::read_file(dir + "/whole") == data);
    co_await fs::write_file(dir + "/whole", "short"); // replaced, not overwritten
    CHECK(co_await fs::read_file(dir + "/whole") == "short");
    co_await fs::write_file(dir + "/empty", "");
    CHECK((co_await fs::read_file(dir + "/empty")).empty());
}

static task<void> errors() {
    bool missing = false;
    try {
        co_await fs::read_file(dir + "/no-such-file");
    } catch (const std::system_error& e) {
        missing = e.code() == std::errc::no_such_file_or_directory;
    }
    CHECK(missing);
    bool exists = false;
    try {
        co_await fs::file::open(dir + "/whole", fs::open_mode::write | fs::open_mode::create | fs::open_mode::exclusive);
    } catch (const std::system_error& e) {
        exists = e.code() == std::errc::file_exists;
    }
    CHECK(exists);
    auto r = co_await attempt(fs::read_file(dir + "/no-such-file"));
    CHECK(!r && r.error() == std::errc::no_such_file_or_directory);
}

static task<void> positioned() {
    auto f = co_await fs::file::open(dir + "/pos", fs::open_mode::read_write | fs::open_mode::create | fs::open_mode::truncate);
    co_await f.write_at(1 << 20, "end");  // sparse: a hole before it
    co_await f.write_at(0, "start");
    CHECK(f.size() == (1u << 20) + 3);
    char buf[8] = {};
    CHECK(co_await f.read_at(0, std::span<char>(buf, 5)) == 5 && std::string_view(buf, 5) == "start");
    CHECK(co_await f.read_at(1 << 20, std::span<char>(buf)) == 3 && std::string_view(buf, 3) == "end");
    CHECK(co_await f.read_at((1 << 20) + 3, std::span<char>(buf)) == 0); // end of file
    CHECK(co_await f.read_at(10, std::span<char>(buf, 4)) == 4 && buf[0] == 0); // the hole reads as zeros

    // own position
    f.seek(0);
    co_await f.write("abc");
    co_await f.write("def");
    CHECK(f.position() == 6);
    f.seek(0);
    char six[6];
    CHECK(co_await f.read(std::span<char>(six)) == 6 && std::string_view(six, 6) == "abcdef");
    co_await f.sync();

    // append
    {
        auto a = co_await fs::file::open(dir + "/log", fs::open_mode::write | fs::open_mode::create | fs::open_mode::truncate);
    }
    for (int i = 0; i < 3; ++i) {
        auto a = co_await fs::file::open(dir + "/log", fs::open_mode::append);
        co_await a.write("line " + std::to_string(i) + "\n");
    }
    CHECK(co_await fs::read_file(dir + "/log") == "line 0\nline 1\nline 2\n");
}

// Many reads at once, from many tasks: each gets its own range.
static task<void> parallel_reads() {
    constexpr std::size_t size = 16 << 20, piece = 64 << 10;
    auto data = pattern(size, 7);
    co_await fs::write_file(dir + "/big", data);
    auto f = co_await fs::file::open(dir + "/big");
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    std::atomic<int> ok{0};
    for (std::size_t off = 0; off < size; off += piece)
        group.spawn([](fs::file& f, std::size_t off, const std::string& data, std::atomic<int>& ok) -> task<void> {
            std::string buf(piece, '\0');
            std::size_t got = 0;
            while (got < piece) {
                std::size_t n = co_await f.read_at(off + got, std::span<char>(buf).subspan(got));
                CHECK(n > 0);
                got += n;
            }
            if (buf == data.substr(off, piece))
                ++ok;
        }(f, off, data, ok));
    co_await group.join();
    CHECK(ok == int(size / piece));
}

static void all(const char* where) {
    run(whole_files());
    run(errors());
    run(positioned());
    run(parallel_reads());
    thread_pool pool(4);
    run(pool, whole_files());
    run(pool, positioned());
    run(pool, parallel_reads());
    pool.join();
    std::printf("fs (%s, engine %s): all tests passed\n", where, fs::engine());
}

int main(int argc, char** argv) {
    char tmpl[] = "/tmp/siesta_fs_test_XXXXXX";
    dir = ::mkdtemp(tmpl);
    all("first run");
    for (const char* f : {"whole", "empty", "pos", "log", "big"})
        ::unlink((dir + "/" + f).c_str());
    ::rmdir(dir.c_str());

    if (std::string_view(fs::engine()) == "io_uring" && argc == 1) { // the fallback too
        ::setenv("SIESTA_FS_ENGINE", "threads", 1);
        pid_t pid = ::fork();
        if (pid == 0) {
            ::execv("/proc/self/exe", argv);
            std::_Exit(127);
        }
        int st = 0;
        ::waitpid(pid, &st, 0);
        CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);
    }
}
