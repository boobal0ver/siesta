#pragma once
// Operating-system events as tasks (POSIX; process and file_watcher: Linux).
//
//   os::signal_set sigs{SIGINT, SIGTERM};   int s = co_await sigs.wait();
//   auto p = os::process::spawn({"ls", "-l"}, {.out = os::stdio::pipe});
//   co_await p.out().read(buf);  int code = co_await p.wait();
//   os::file_watcher w;  w.add("/etc");  auto e = co_await w.next();
//
// All three are built on net::descriptor: a self-pipe that a signal handler
// writes to, a pidfd that becomes readable when the child exits, and an
// inotify fd. So they work on either backend and wake the waiting task on
// its own executor.

#include <siesta/blocking.hpp>
#include <siesta/core.hpp>
#include <siesta/list_view.hpp>
#include <siesta/net.hpp>
#include <siesta/task.hpp>

#include <fcntl.h>
#include <signal.h>
#include <spawn.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#if defined(__linux__)
#include <sys/inotify.h>
#include <sys/syscall.h>
#endif

#include <atomic>
#include <cerrno>
#include <climits>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <initializer_list>
#include <mutex>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

extern char** environ;

namespace siesta::os {

namespace detail {

[[noreturn]] inline void throw_errno(int e, const char* what) {
    throw std::system_error(e, std::generic_category(), what);
}

// --- signals -------------------------------------------------------------------
//
// One handler per signal for the whole process. It writes the signal number
// to the self-pipe of every signal_set that wants it: a write and atomic
// loads, both async-signal-safe. Sets register under a mutex (rare).

inline constexpr int max_sets_per_signal = 32;

struct signal_registry {
    std::atomic<int> pipes[NSIG][max_sets_per_signal];
    int users[NSIG] = {};
    struct sigaction previous[NSIG];
    std::mutex m;

    signal_registry() {
        for (auto& sig : pipes)
            for (auto& p : sig)
                p.store(-1, std::memory_order_relaxed);
    }

    static signal_registry& instance() {
        static auto* r = new signal_registry; // never destroyed: the handler may run during exit
        return *r;
    }

    static void handler(int sig) {
        int saved = errno;
        auto& r = instance();
        unsigned char b = static_cast<unsigned char>(sig);
        for (auto& p : r.pipes[sig]) {
            int fd = p.load(std::memory_order_acquire);
            if (fd >= 0)
                [[maybe_unused]] auto n = ::write(fd, &b, 1); // full pipe: the set has plenty pending already
        }
        errno = saved;
    }

    void add(int sig, int fd) {
        if (sig <= 0 || sig >= NSIG || sig == SIGKILL || sig == SIGSTOP)
            throw std::invalid_argument("siesta::os::signal_set: signal can't be caught");
        std::lock_guard lk(m);
        auto& slots = pipes[sig];
        auto* slot = &slots[0];
        for (; slot != std::end(slots) && slot->load(std::memory_order_relaxed) >= 0; ++slot)
            ;
        if (slot == std::end(slots))
            throw std::length_error("siesta::os::signal_set: too many sets for one signal");
        slot->store(fd, std::memory_order_release);
        if (users[sig]++ == 0) {
            struct sigaction sa{};
            sa.sa_handler = &handler;
            sigemptyset(&sa.sa_mask);
            sa.sa_flags = SA_RESTART;
            if (::sigaction(sig, &sa, &previous[sig]) < 0) {
                int e = errno;
                --users[sig];
                slot->store(-1, std::memory_order_release);
                throw_errno(e, "sigaction");
            }
        }
    }

    void remove(int sig, int fd) noexcept {
        std::lock_guard lk(m);
        for (auto& p : pipes[sig])
            if (p.load(std::memory_order_relaxed) == fd) {
                p.store(-1, std::memory_order_release);
                if (--users[sig] == 0)
                    ::sigaction(sig, &previous[sig], nullptr); // the previous disposition again
                return;
            }
    }
};

} // namespace detail

// Delivers signals to tasks. While at least one set holds a signal, its
// default action (e.g. ending the process on SIGTERM) is replaced by
// delivery to the sets; every set that holds it gets each delivery
// (deliveries before anyone waits are kept, up to a pipe's worth). As
// always with POSIX signals, the same standard signal sent again while
// still pending is delivered once. The previous disposition is restored
// when the last set lets go.
class signal_set {
public:
    signal_set() {
        int fds[2];
        if (::pipe2(fds, O_NONBLOCK | O_CLOEXEC) < 0)
            detail::throw_errno(errno, "pipe2");
        read_ = net::descriptor(fds[0], net::descriptor::adopt);
        write_ = fds[1];
    }
    signal_set(std::initializer_list<int> sigs) : signal_set() {
        for (int s : sigs)
            add(s);
    }
    signal_set(const signal_set&) = delete;
    signal_set& operator=(const signal_set&) = delete;
    ~signal_set() {
        for (int s : sigs_)
            detail::signal_registry::instance().remove(s, write_);
        ::close(write_);
    }

    void add(int sig) {
        for (int s : sigs_)
            if (s == sig)
                return;
        detail::signal_registry::instance().add(sig, write_);
        sigs_.push_back(sig);
    }
    void remove(int sig) {
        for (auto it = sigs_.begin(); it != sigs_.end(); ++it)
            if (*it == sig) {
                detail::signal_registry::instance().remove(sig, write_);
                sigs_.erase(it);
                return;
            }
    }

    // The next signal (its number).
    task<int> wait() {
        unsigned char b = 0;
        co_await read_.read(std::as_writable_bytes(std::span(&b, 1)));
        co_return static_cast<int>(b);
    }

private:
    net::descriptor read_;
    int write_ = -1;
    std::vector<int> sigs_;
};

// --- processes -----------------------------------------------------------------

#if defined(__linux__)

enum class stdio { inherit, pipe, null };

struct process_options {
    stdio in = stdio::inherit;  // pipe: write to it through process::in()
    stdio out = stdio::inherit; // pipe: read it through process::out()
    stdio err = stdio::inherit; // pipe: process::err()
    std::optional<std::string> cwd;
    std::optional<std::vector<std::string>> env; // "NAME=value"; default: this process's
};

// A child process. wait() suspends until it exits, through a pidfd. A
// process that is destroyed while still running is killed (SIGKILL) and
// reaped, so no zombie and no orphan is left behind; release() opts out.
class process {
public:
    process() noexcept = default;
    process(process&& o) noexcept
        : pid_(std::exchange(o.pid_, -1)), status_(o.status_), pidfd_(std::move(o.pidfd_)), in_(std::move(o.in_)),
          out_(std::move(o.out_)), err_(std::move(o.err_)) {}
    process& operator=(process&& o) noexcept {
        if (this != &o) {
            reap_or_kill();
            pid_ = std::exchange(o.pid_, -1);
            status_ = o.status_;
            pidfd_ = std::move(o.pidfd_);
            in_ = std::move(o.in_);
            out_ = std::move(o.out_);
            err_ = std::move(o.err_);
        }
        return *this;
    }
    ~process() { reap_or_kill(); }

    // Starts argv[0], looked up in PATH. Throws std::system_error if it
    // can't be started (e.g. not found).
    static process spawn(std::initializer_list<std::string_view> argv, const process_options& opt = {}) {
        return spawn(std::span(argv), opt);
    }
    template <string_range R>
    static process spawn(R&& argv_in, const process_options& opt = {}) {
        std::vector<std::string> argv(std::ranges::begin(argv_in), std::ranges::end(argv_in));
        if (argv.empty())
            throw std::invalid_argument("siesta::os::process::spawn: empty argv");
        process p;
        int in[2] = {-1, -1}, out[2] = {-1, -1}, err[2] = {-1, -1};
        struct closer {
            int* fds[3];
            ~closer() {
                for (int* f : fds)
                    for (int i = 0; i < 2; ++i)
                        if (f[i] >= 0)
                            ::close(f[i]);
            }
        } cleanup{{in, out, err}};
        auto make_pipe = [](int* fds) {
            if (::pipe2(fds, O_CLOEXEC) < 0)
                detail::throw_errno(errno, "pipe2");
        };
        if (opt.in == stdio::pipe)
            make_pipe(in);
        if (opt.out == stdio::pipe)
            make_pipe(out);
        if (opt.err == stdio::pipe)
            make_pipe(err);

        posix_spawn_file_actions_t fa;
        posix_spawn_file_actions_init(&fa);
        struct fa_guard {
            posix_spawn_file_actions_t* fa;
            ~fa_guard() { posix_spawn_file_actions_destroy(fa); }
        } fag{&fa};
        auto route = [&](stdio how, int* fds, int target, bool child_reads) {
            if (how == stdio::pipe)
                posix_spawn_file_actions_adddup2(&fa, child_reads ? fds[0] : fds[1], target); // dup2 clears CLOEXEC
            else if (how == stdio::null)
                posix_spawn_file_actions_addopen(&fa, target, "/dev/null", child_reads ? O_RDONLY : O_WRONLY, 0);
        };
        route(opt.in, in, 0, true);
        route(opt.out, out, 1, false);
        route(opt.err, err, 2, false);
        if (opt.cwd)
            posix_spawn_file_actions_addchdir_np(&fa, opt.cwd->c_str());

        std::vector<char*> args;
        for (auto& a : argv)
            args.push_back(const_cast<char*>(a.c_str()));
        args.push_back(nullptr);
        std::vector<char*> envs;
        char** envp = environ;
        if (opt.env) {
            for (auto& e : *opt.env)
                envs.push_back(const_cast<char*>(e.c_str()));
            envs.push_back(nullptr);
            envp = envs.data();
        }

        pid_t pid;
        if (int e = ::posix_spawnp(&pid, args[0], &fa, nullptr, args.data(), envp))
            detail::throw_errno(e, "posix_spawnp");
        p.pid_ = pid;

        int pfd = static_cast<int>(::syscall(SYS_pidfd_open, pid, 0));
        if (pfd >= 0) {
            ::fcntl(pfd, F_SETFD, FD_CLOEXEC);
            p.pidfd_ = net::descriptor(pfd, net::descriptor::adopt);
        } // else (kernel < 5.3): wait() falls back to waitpid on the blocking pool

        auto ours = [](int fd) {
            int fl = ::fcntl(fd, F_GETFL, 0);
            ::fcntl(fd, F_SETFL, fl | O_NONBLOCK);
            return net::descriptor(fd, net::descriptor::adopt);
        };
        if (opt.in == stdio::pipe) {
            p.in_ = ours(std::exchange(in[1], -1));
        }
        if (opt.out == stdio::pipe)
            p.out_ = ours(std::exchange(out[0], -1));
        if (opt.err == stdio::pipe)
            p.err_ = ours(std::exchange(err[0], -1));
        return p; // the child's ends close with `cleanup`
    }

    int pid() const noexcept { return pid_; }

    // The pipes, if requested. Close in() to send end-of-file.
    net::descriptor& in() noexcept { return in_; }
    net::descriptor& out() noexcept { return out_; }
    net::descriptor& err() noexcept { return err_; }

    // Exit code, or minus the signal that ended it (as Python's returncode).
    // Waiting again returns the same value.
    task<int> wait() {
        if (status_)
            co_return *status_;
        if (pidfd_.is_open()) {
            co_await pidfd_.readable();
            siginfo_t info{};
            if (::waitid(static_cast<idtype_t>(P_PIDFD), static_cast<id_t>(pidfd_.native_handle()), &info, WEXITED) < 0)
                detail::throw_errno(errno, "waitid");
            status_ = decode(info);
        } else {
            int pid = pid_;
            int st = co_await blocking([pid] {
                int s = 0;
                while (::waitpid(pid, &s, 0) < 0)
                    if (errno != EINTR)
                        detail::throw_errno(errno, "waitpid");
                return s;
            });
            status_ = WIFEXITED(st) ? WEXITSTATUS(st) : -WTERMSIG(st);
        }
        pidfd_.close();
        co_return *status_;
    }

    void kill(int sig = SIGTERM) {
        if (status_ || pid_ < 0)
            return;
        int r = pidfd_.is_open()
                    ? static_cast<int>(::syscall(SYS_pidfd_send_signal, pidfd_.native_handle(), sig, nullptr, 0))
                    : ::kill(pid_, sig);
        if (r < 0 && errno != ESRCH)
            detail::throw_errno(errno, "kill");
    }

    bool running() const noexcept { return pid_ >= 0 && !status_; }

    // Leaves the child alone (no kill, no reap); returns its pid.
    int release() noexcept {
        pidfd_.close();
        status_ = 0;
        return std::exchange(pid_, -1);
    }

private:
    static int decode(const siginfo_t& info) noexcept {
        return info.si_code == CLD_EXITED ? info.si_status : -info.si_status;
    }

    void reap_or_kill() noexcept {
        if (pid_ < 0 || status_)
            return;
        try {
            kill(SIGKILL);
        } catch (...) {
        }
        int s = 0;
        while (::waitpid(pid_, &s, 0) < 0 && errno == EINTR)
            ;
        status_ = -SIGKILL;
    }

    int pid_ = -1;
    std::optional<int> status_;
    net::descriptor pidfd_;
    net::descriptor in_, out_, err_;
};

// --- file watching -------------------------------------------------------------

// inotify: changes to files and directories.
class file_watcher {
public:
    struct event {
        int watch = -1;       // as returned by add()
        std::uint32_t mask = 0; // IN_CREATE, IN_MODIFY, ... (IN_Q_OVERFLOW: events were lost)
        std::string name;     // inside a watched directory; empty for the watched path itself
    };

    static constexpr std::uint32_t default_mask =
        IN_CREATE | IN_DELETE | IN_MODIFY | IN_CLOSE_WRITE | IN_MOVED_FROM | IN_MOVED_TO | IN_DELETE_SELF;

    file_watcher() {
        int fd = ::inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
        if (fd < 0)
            detail::throw_errno(errno, "inotify_init1");
        fd_ = net::descriptor(fd, net::descriptor::adopt);
    }

    int add(const std::filesystem::path& path, std::uint32_t mask = default_mask) {
        int w = ::inotify_add_watch(fd_.native_handle(), path.c_str(), mask);
        if (w < 0)
            detail::throw_errno(errno, "inotify_add_watch");
        return w;
    }
    void remove(int watch) { ::inotify_rm_watch(fd_.native_handle(), watch); }

    // The next event (several that arrived together are returned one by one).
    task<event> next() {
        while (pending_.empty()) {
            alignas(inotify_event) char buf[16 * (sizeof(inotify_event) + NAME_MAX + 1)];
            std::size_t n = co_await fd_.read_some(std::span<char>(buf));
            for (std::size_t off = 0; off < n;) {
                auto* e = reinterpret_cast<const inotify_event*>(buf + off);
                pending_.push_back({e->wd, e->mask, e->len ? std::string(e->name) : std::string()});
                off += sizeof(inotify_event) + e->len;
            }
        }
        event e = std::move(pending_.front());
        pending_.pop_front();
        co_return e;
    }

private:
    net::descriptor fd_;
    std::deque<event> pending_;
};

#endif // __linux__

} // namespace siesta::os
