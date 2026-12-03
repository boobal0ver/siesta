// siesta::os: signals, child processes, file watching. Backend-independent.

#include <siesta/os.hpp>
#include <siesta/siesta.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <system_error>
#include <thread>

#include <fcntl.h>
#include <signal.h>
#include <unistd.h>

using namespace siesta;
using namespace std::chrono_literals;
using clock_type = std::chrono::steady_clock;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c);                                 \
            std::abort();                                                                                              \
        }                                                                                                              \
    } while (0)

// --- signals -----------------------------------------------------------------

// ThreadSanitizer delays a signal handler until its thread enters an
// intercepted call; one asleep in a raw futex syscall never does. There,
// signals are sent to this thread only (raise), where TSan runs the
// handler at once.
#if defined(__SANITIZE_THREAD__)
#define SIESTA_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define SIESTA_TSAN 1
#endif
#endif
static void send_to_self(int sig) {
#if defined(SIESTA_TSAN)
    ::raise(sig);
#else
    ::kill(::getpid(), sig);
#endif
}

static task<void> signals() {
    os::signal_set a{SIGUSR1, SIGUSR2};
    os::signal_set b{SIGUSR1};
#if defined(SIESTA_TSAN)
    std::thread t;
    send_to_self(SIGUSR1);
#else
    std::thread t([] {
        std::this_thread::sleep_for(5ms);
        ::kill(::getpid(), SIGUSR1);
    });
#endif
    CHECK(co_await a.wait() == SIGUSR1);
    CHECK(co_await b.wait() == SIGUSR1); // every set gets it
    if (t.joinable())
        t.join();

    send_to_self(SIGUSR2); // before anyone waits: kept
    std::this_thread::sleep_for(5ms); // (two standard signals pending at once merge into one)
    send_to_self(SIGUSR2);
    std::this_thread::sleep_for(5ms);
    CHECK(co_await a.wait() == SIGUSR2);
    CHECK(co_await a.wait() == SIGUSR2);

    bool timed_out = false; // b doesn't hold SIGUSR2
    try {
        co_await with_timeout(b.wait(), 10ms);
    } catch (const timeout_error&) {
        timed_out = true;
    }
    CHECK(timed_out);
}

static void test_signals() {
    run(signals());
    thread_pool pool(2);
    run(pool, signals());
    pool.join();
    struct sigaction now{};
    ::sigaction(SIGUSR1, nullptr, &now);
    CHECK(now.sa_handler == SIG_DFL); // restored after the last set
}

// --- processes ---------------------------------------------------------------

static task<std::string> read_all(net::descriptor& d) {
    std::string out;
    char buf[4096];
    for (;;) {
        std::size_t n = co_await d.read_some(std::span<char>(buf));
        if (n == 0)
            co_return out;
        out.append(buf, n);
    }
}

static task<void> processes() {
    {
        auto p = os::process::spawn({"sh", "-c", "exit 3"});
        CHECK(co_await p.wait() == 3);
        CHECK(co_await p.wait() == 3); // again: same answer
        CHECK(!p.running());
    }
    {
        auto p = os::process::spawn({"sh", "-c", "kill -TERM $$"});
        CHECK(co_await p.wait() == -SIGTERM);
    }
    { // stdin -> cat -> stdout, more than a pipe holds, both directions at once
        auto p = os::process::spawn({"cat"}, {.in = os::stdio::pipe, .out = os::stdio::pipe, .err = os::stdio::inherit, .cwd = {}, .env = {}});
        std::string data(1 << 20, '\0');
        for (std::size_t i = 0; i < data.size(); ++i)
            data[i] = static_cast<char>('a' + i % 26);
        auto ex = co_await this_task::executor();
        task_scope writer(ex);
        writer.spawn([](os::process& p, const std::string& data) -> task<void> {
            co_await p.in().write(data);
            p.in().close(); // end of file for cat
        }(p, data));
        std::string got = co_await read_all(p.out());
        co_await writer.join();
        CHECK(got == data);
        CHECK(co_await p.wait() == 0);
    }
    { // stderr, cwd and environment
        auto p = os::process::spawn({"sh", "-c", "pwd; echo \"$SIESTA_X\" >&2"},
                                    {.out = os::stdio::pipe, .err = os::stdio::pipe, .cwd = "/", .env = std::vector<std::string>{"SIESTA_X=42"}});
        CHECK(co_await read_all(p.out()) == "/\n");
        CHECK(co_await read_all(p.err()) == "42\n");
        CHECK(co_await p.wait() == 0);
    }
    { // a timed-out wait, then kill
        auto p = os::process::spawn({"sleep", "100"}, {.in = os::stdio::null, .out = os::stdio::null, .err = os::stdio::inherit, .cwd = {}, .env = {}});
        bool timed_out = false;
        try {
            co_await with_timeout(p.wait(), 20ms);
        } catch (const timeout_error&) {
            timed_out = true;
        }
        CHECK(timed_out && p.running());
        p.kill();
        CHECK(co_await p.wait() == -SIGTERM);
    }
    { // not found
        bool failed = false;
        try {
            os::process::spawn({"siesta-no-such-program"});
        } catch (const std::system_error& e) {
            failed = e.code() == std::errc::no_such_file_or_directory;
        }
        CHECK(failed);
    }
    { // destroyed while running: killed and reaped at once
        auto t0 = clock_type::now();
        int pid;
        {
            auto p = os::process::spawn({"sleep", "100"});
            pid = p.pid();
        }
        CHECK(clock_type::now() - t0 < 5s);
        CHECK(::kill(pid, 0) < 0 && errno == ESRCH); // gone (reaped, not a zombie)
    }
}

static void test_processes() {
    run(processes());
    thread_pool pool(4);
    run(pool, processes());
    // many at once
    run(pool, []() -> task<void> {
        auto ex = co_await this_task::executor();
        task_scope group(ex);
        std::atomic<int> sum{0};
        for (int i = 0; i < 32; ++i)
            group.spawn([](int i, std::atomic<int>& sum) -> task<void> {
                auto p = os::process::spawn({"sh", "-c", "exit " + std::to_string(i % 7)});
                sum += co_await p.wait();
            }(i, sum));
        co_await group.join();
        int expected = 0;
        for (int i = 0; i < 32; ++i)
            expected += i % 7;
        CHECK(sum == expected);
    }());
    pool.join();
}

// --- file watching -----------------------------------------------------------

static task<void> watch(std::string dir) {
    os::file_watcher w;
    int id = w.add(dir);
    std::thread t([dir] {
        std::this_thread::sleep_for(5ms);
        int fd = ::open((dir + "/hello.txt").c_str(), O_CREAT | O_WRONLY, 0600);
        (void)!::write(fd, "x", 1);
        ::close(fd);
        ::unlink((dir + "/hello.txt").c_str());
    });
    bool created = false, written = false, deleted = false;
    while (!deleted) {
        auto e = co_await with_timeout(w.next(), 5s);
        CHECK(e.watch == id);
        if (e.name != "hello.txt")
            continue;
        created |= (e.mask & IN_CREATE) != 0;
        written |= (e.mask & IN_CLOSE_WRITE) != 0;
        deleted |= (e.mask & IN_DELETE) != 0;
    }
    t.join();
    CHECK(created && written && deleted);
}

static void test_file_watcher() {
    char tmpl[] = "/tmp/siesta_os_test_XXXXXX";
    std::string dir = ::mkdtemp(tmpl);
    run(watch(dir));
    thread_pool pool(2);
    run(pool, watch(dir));
    pool.join();
    ::rmdir(dir.c_str());
}

int main() {
    test_signals();
    test_processes();
    test_file_watcher();
    std::puts("os: all tests passed");
}
