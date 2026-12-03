// Wrapping a C-style library in siesta: the shapes legacy.cpp doesn't show.
// Read with docs/integrating.md.
//
// The pretend library `feed` looks like most real C libraries:
//   feed::open    blocks (a handshake)                 -> siesta::blocking
//   feed::fd      becomes readable when messages wait  -> net::descriptor::readable
//   feed::next    takes one message, never blocks
//   feed::ack     async; a C function pointer + void*  -> adapt<>
//
// The adapter turns that into a contract whose operations are tasks. User
// code sees only the contract.

#include <siesta/net.hpp>
#include <siesta/siesta.hpp>

#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <deque>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <system_error>
#include <thread>

using namespace siesta;
using namespace std::chrono_literals;

// ---- a third-party library we don't control ---------------------------------

namespace feed {
struct client {
    int rd = -1, wr = -1; // one byte in the pipe per message waiting, plus one at the end
    std::mutex m;
    std::deque<std::pair<int, std::string>> q;
    bool ended = false;
    std::atomic<bool> stopping{false};
    std::thread producer;
};

// Blocks for a while; nullptr and *err on failure.
inline client* open(const char* name, int* err) {
    std::this_thread::sleep_for(50ms);
    if (std::string(name) == "nowhere") {
        *err = ECONNREFUSED;
        return nullptr;
    }
    auto* c = new client;
    int p[2];
    if (::pipe2(p, O_NONBLOCK | O_CLOEXEC) != 0) {
        *err = errno;
        delete c;
        return nullptr;
    }
    c->rd = p[0];
    c->wr = p[1];
    c->producer = std::thread([c] { // messages arrive on the library's own thread
        for (int id = 1; id <= 20 && !c->stopping; ++id) {
            std::this_thread::sleep_for(2ms);
            std::lock_guard lk(c->m);
            c->q.emplace_back(id, "price " + std::to_string(100 + id));
            (void)!::write(c->wr, "m", 1);
        }
        std::lock_guard lk(c->m);
        c->ended = true;
        (void)!::write(c->wr, "e", 1);
    });
    return c;
}

// Readable while messages wait (or the feed has ended).
inline int fd(client* c) { return c->rd; }

// 1: got one; 0: nothing yet; -1: the feed has ended. Never blocks.
inline int next(client* c, int* id, std::string* body) {
    std::lock_guard lk(c->m);
    if (c->q.empty())
        return c->ended ? -1 : 0;
    char b;
    (void)!::read(c->rd, &b, 1);
    *id = c->q.front().first;
    *body = std::move(c->q.front().second);
    c->q.pop_front();
    return 1;
}

// Completes later on a thread of the library's own: done(user, 0) or done(user, errno).
// Always calls done, exactly once.
inline void ack(client*, int id, void (*done)(void* user, int err), void* user) {
    std::thread([=] {
        std::this_thread::sleep_for(id == 7 ? 200ms : 5ms); // message 7's ack is slow
        done(user, id == 13 ? EPROTO : 0);                  // and message 13's fails
    }).detach();
}

inline void close(client* c) {
    c->stopping = true;
    c->producer.join();
    ::close(c->rd);
    ::close(c->wr);
    delete c;
}
} // namespace feed

// ---- 1. the contract ----------------------------------------------------------

struct message {
    int id = 0;
    std::string body;
};

struct message_feed {
    virtual ~message_feed() = default;
    virtual task<std::optional<message>> next() = 0; // nullopt: the feed has ended
    virtual task<void> ack(int id) = 0;
};

// ---- 2. the adapter -----------------------------------------------------------

class feed_adapter final : public message_feed {
    feed::client* c_;
    net::descriptor ready_; // borrows feed's fd: the library closes it, not us

    explicit feed_adapter(feed::client* c) : c_(c), ready_(feed::fd(c)) {}

public:
    // Shape: blocking only. Runs on siesta's blocking pool; no executor thread blocks.
    static task<std::unique_ptr<feed_adapter>> open(std::string name) {
        feed::client* c = co_await blocking([name] {
            int err = 0;
            feed::client* c = feed::open(name.c_str(), &err);
            if (!c)
                throw std::system_error(err, std::generic_category(), "feed::open " + name);
            return c;
        });
        co_return std::unique_ptr<feed_adapter>(new feed_adapter(c));
    }

    ~feed_adapter() override {
        ready_.release(); // stop watching the fd before the library closes it
        feed::close(c_);
    }

    // Shape: readiness. Try first; wait on the fd only when there's nothing.
    // One task may call next() at a time (one reader per descriptor).
    task<std::optional<message>> next() override {
        for (;;) {
            message m;
            int r = feed::next(c_, &m.id, &m.body);
            if (r > 0)
                co_return m;
            if (r < 0)
                co_return std::nullopt;
            co_await ready_.readable(); // cancellable: with_timeout etc. end this wait
        }
    }

    // Shape: one callback per operation, C style. adapt<> gives a callback
    // `cb`; a C API can't take it directly, so it travels as void* on the
    // heap, and the trampoline frees it after calling it.
    task<void> ack(int id) override {
        co_await adapt<void(std::error_code)>([&](auto cb) {
            using callback = decltype(cb);
            feed::ack(
                c_, id,
                [](void* user, int err) {
                    std::unique_ptr<callback> cb(static_cast<callback*>(user));
                    (*cb)(err ? std::error_code(err, std::generic_category()) : std::error_code{});
                },
                new callback(std::move(cb)));
        });
    }
};

// ---- 3. user code: only the contract -----------------------------------------

task<void> consume(message_feed& feed) {
    auto acks = co_await task_scope::here();
    while (auto m = co_await feed.next()) {
        std::cout << "got " << m->id << ": " << m->body << "\n";
        // Acks run concurrently with reading. Parameters, not captures:
        // the lambda object is gone before the task runs.
        acks.spawn([](message_feed& feed, int id) -> task<void> {
            auto r = co_await attempt(with_timeout(feed.ack(id), 100ms));
            if (!r)
                std::cout << "ack " << id << ": " << r.error().message() << "\n";
        }(feed, m->id));
    }
    co_await acks.join(); // a task_scope doesn't wait in its destructor
    std::cout << "feed ended\n";
}

task<void> app() {
    auto bad = co_await attempt(feed_adapter::open("nowhere"));
    if (!bad)
        std::cout << "open nowhere: " << bad.error().message() << "\n";

    auto feed = co_await feed_adapter::open("prices");
    co_await consume(*feed);
}

int main() {
    run(app()); // the same code runs on a pool: thread_pool p(4); run(p, app());
}
