#pragma once
// siesta's own runtime: the default backend. No dependencies beyond the
// standard library (and the futex syscall on Linux).
//
//   event_loop    single-threaded. Posts from its own thread go to a plain
//                 local queue; posts from other threads go to a lock-free
//                 stack it takes whole. Timers run on the loop thread.
//   thread_pool   n workers. Each has a bounded lock-free queue (256) that
//                 idle workers steal half of; posts from outside go to a
//                 shared lock-free queue. Wake-ups are throttled: while a
//                 worker is searching for work, posts wake nobody else.
//                 Timers and I/O run on a helper thread started on first
//                 use.
//   strand        runs its functions one at a time, in batches, on another
//                 executor.
//
// Posting never takes a lock. Only sleeping and waking threads make
// syscalls (one futex per context). An idle thread first spins for up to
// SIESTA_SPIN_US (default 20 us) with growing pauses, since waking a sleeping
// thread costs several microseconds on both sides.
//
// I/O (Linux): each loop or pool gets an epoll reactor on first use (see
// reactor.hpp). A loop polls it itself: between functions now and then,
// while spinning, and as its way of sleeping. backend::io_handle is the
// readiness primitive <siesta/net.hpp> builds on.
//
// Work tracking and semantics follow the backend contract in backend.hpp:
// run() returns when nothing is queued and no work_guard / timer is
// pending; exceptions from posted functions leave run() (on a pool thread
// they end the program, as with any std::thread).

#include <siesta/cache.hpp>
#include <siesta/native/parker.hpp>
#include <siesta/native/queue.hpp>
#include <siesta/native/reactor.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace siesta::detail::native {

class executor;
class event_loop;
class thread_pool;

namespace detail {

using cached = siesta::detail::cache::cached;

class context;

// The context whose run loop / worker is running on this thread.
inline thread_local context* current = nullptr;
inline thread_local std::size_t worker_index = 0;


// --- timers ------------------------------------------------------------------------------

struct timer_node;

// Per context. Any thread adds and cancels (lock-free stacks); one owner
// thread (the loop thread / the pool's timer thread) keeps the heap.
class timer_service {
public:
    timer_service() = default;
    timer_service(const timer_service&) = delete;
    timer_service& operator=(const timer_service&) = delete;
    ~timer_service();

    // True if the owner should be woken: the timer may be earlier than its sleep.
    bool add(timer_node* n) noexcept;
    void cancel(timer_node* n) noexcept;

    bool pending() const noexcept {
        return inserts_.load(std::memory_order_seq_cst) ||
               next_.load(std::memory_order_relaxed) != std::numeric_limits<clock::rep>::max();
    }
    bool has_inserts() const noexcept { return inserts_.load(std::memory_order_seq_cst) != nullptr; }

    // Owner: merges adds and cancels, fires what is due (posting each
    // callback to its executor), and returns the next deadline.
    std::optional<clock::time_point> process(clock::time_point now);

private:
    static constexpr std::size_t npos = std::size_t(-1);

    void heap_push(timer_node* n);
    void heap_erase(std::size_t i) noexcept;
    bool up(std::size_t i) noexcept;
    void down(std::size_t i) noexcept;
    void put(std::size_t i, timer_node* n) noexcept;

    std::atomic<timer_node*> inserts_{nullptr};
    std::atomic<timer_node*> cancels_{nullptr};
    std::vector<timer_node*> heap_;
    std::atomic<clock::rep> next_{std::numeric_limits<clock::rep>::max()};

    friend struct timer_node;
};

// --- contexts ----------------------------------------------------------------------------

class alignas(8) context {
public:
    context(const context&) = delete;
    context& operator=(const context&) = delete;
    virtual ~context() {
#if defined(SIESTA_NATIVE_IO)
        if (reactor* r = reactor_.load(std::memory_order_acquire))
            r->orphan(); // its sockets may outlive us: they move on when next waited on
#endif
    }

    // Queue o (never runs it inline). Must not fail: o is already allocated.
    virtual void post(op* o) noexcept = 0;

    // Strands forward these to the context they run on.
    context* base() const noexcept { return base_; }
    // work_ holds (outstanding work << 16) | pins. A pin is a thread inside
    // work_finished() that may take the count to zero and then wake the
    // runner: run() / join() wait for pins to go before they return, since
    // the caller may destroy the context right after (a temporary loop).
    static constexpr long work_unit = 1L << 16, pin_mask = work_unit - 1;

    void work_started() noexcept { base_->work_.fetch_add(work_unit, std::memory_order_relaxed); }
    void work_finished() noexcept {
        auto& w = base_->work_;
        long v = w.load(std::memory_order_relaxed);
        while (v >= 2 * work_unit) // more remains: nobody to wake, no pin needed
            if (w.compare_exchange_weak(v, v - work_unit, std::memory_order_seq_cst, std::memory_order_relaxed))
                return;
        v = w.fetch_add(1 - work_unit, std::memory_order_seq_cst); // one less, pinned
        if ((v >> 16) == 1)
            base_->on_idle();
        w.fetch_sub(1, std::memory_order_seq_cst); // the last touch
    }
    long work_count() const noexcept { return work_.load(std::memory_order_seq_cst) >> 16; }
    void wait_unpinned() const noexcept {
        while (work_.load(std::memory_order_acquire) & pin_mask)
            cpu_relax();
    }
    timer_service& timers() noexcept { return base_->timers_; }
    void timer_added(bool earlier) noexcept { base_->on_timer(earlier); }

#if defined(SIESTA_NATIVE_IO)
    // The base context's reactor, if it has one yet.
    reactor* io_if_any() const noexcept { return base_->reactor_.load(std::memory_order_seq_cst); }

    // The base context's reactor, created on first use.
    reactor& io() {
        context* b = base_;
        reactor* r = b->reactor_.load(std::memory_order_acquire);
        if (r)
            return *r;
        auto* fresh = new reactor;
        if (!b->reactor_.compare_exchange_strong(r, fresh, std::memory_order_seq_cst)) {
            delete fresh;
            return *r;
        }
        b->on_reactor(*fresh);
        return *fresh;
    }
#endif

    bool counted() const noexcept { return counted_; }
    void retain() noexcept { refs_.fetch_add(1, std::memory_order_relaxed); }
    void release() noexcept {
        if (refs_.fetch_sub(1, std::memory_order_acq_rel) == 1)
            delete this;
    }

protected:
    explicit context(bool counted, context* base = nullptr) noexcept
        : counted_(counted), base_(base ? base : this) {}

    virtual void on_idle() noexcept {}               // the work count dropped to zero
    virtual void on_timer(bool /*earlier*/) noexcept {} // a timer was added

#if defined(SIESTA_NATIVE_IO)
    // The reactor was just created: whoever sleeps must switch to polling it.
    virtual void on_reactor(reactor&) noexcept {}
    std::atomic<reactor*> reactor_{nullptr};
#endif

    std::atomic<long> work_{0};
    timer_service timers_;

private:
    const bool counted_; // strands are reference counted; loops and pools are owned by the user
    std::atomic<long> refs_{0};
    context* const base_;
};

} // namespace detail

// A handle to a context. Copyable, comparable. For strands it holds a
// reference; for loops and pools it is a plain pointer whose copies never
// touch the context (one may outlive it, e.g. inside a callback that a
// library drops late), as with Asio's executors.
class executor {
    std::uintptr_t p_ = 0; // context pointer | 1 if reference counted

    detail::context* ptr() const noexcept { return reinterpret_cast<detail::context*>(p_ & ~std::uintptr_t(1)); }
    void retain() const noexcept {
        if (p_ & 1)
            ptr()->retain();
    }
    void release() const noexcept {
        if (p_ & 1)
            ptr()->release();
    }

public:
    executor() noexcept = default;
    explicit executor(detail::context* c) noexcept
        : p_(reinterpret_cast<std::uintptr_t>(c) | (c && c->counted() ? 1 : 0)) {
        retain();
    }
    executor(const executor& o) noexcept : p_(o.p_) { retain(); }
    executor(executor&& o) noexcept : p_(std::exchange(o.p_, 0)) {}
    executor& operator=(executor o) noexcept {
        std::swap(p_, o.p_);
        return *this;
    }
    ~executor() { release(); }

    detail::context* get() const noexcept { return ptr(); }
    explicit operator bool() const noexcept { return p_ != 0; }
    friend bool operator==(const executor& a, const executor& b) noexcept { return a.p_ == b.p_; }
};

namespace detail {

struct timer_node : op {
    static constexpr std::uint8_t pending = 0, fired = 1, cancelled = 2;

    std::atomic<std::uint32_t> refs{2}; // the timer service's + the first handle's
    std::atomic<std::uint8_t> state{pending};
    clock::time_point when;
    std::size_t index = timer_service::npos; // in the heap (owner only)
    timer_node* next_insert = nullptr;
    timer_node* next_cancel = nullptr;
    executor target; // where the callback runs
    context* base = nullptr;

    virtual ~timer_node() = default;
    void retain() noexcept { refs.fetch_add(1, std::memory_order_relaxed); }
    void release() noexcept {
        if (refs.fetch_sub(1, std::memory_order_acq_rel) == 1)
            delete this;
    }
};

template <class F>
struct timer_for final : timer_node, cached {
    F f;
    explicit timer_for(F g) : f(std::move(g)) { fn = &call; }

    static void call(op* o, bool run) {
        auto* self = static_cast<timer_for*>(static_cast<timer_node*>(o));
        struct finish {
            timer_for* self;
            context* base;
            ~finish() {
                self->release();
                base->work_finished();
            }
        } done{self, self->base};
        if (run)
            self->f(self->state.load(std::memory_order_acquire) == fired);
    }
};

#if defined(SIESTA_NATIVE_IO)
template <class F>
struct io_wait_for final : io_wait, cached {
    F f;
    executor target; // where the callback runs
    context* base = nullptr;
    explicit io_wait_for(F g) : f(std::move(g)) { fn = &call; }

    void fire() noexcept override { target.get()->post(this); }

    static void call(op* o, bool run) {
        auto* self = static_cast<io_wait_for*>(static_cast<io_wait*>(o));
        struct finish {
            io_wait_for* self;
            context* base;
            ~finish() {
                self->release();
                base->work_finished();
            }
        } done{self, self->base};
        if (run)
            self->f(self->ready);
    }
};
#endif

inline timer_service::~timer_service() {
    for (timer_node* n : heap_)
        n->release();
    for (auto* n = inserts_.exchange(nullptr); n;)
        std::exchange(n, n->next_insert)->release();
    for (auto* n = cancels_.exchange(nullptr); n;)
        std::exchange(n, n->next_cancel)->release();
}

inline bool timer_service::add(timer_node* n) noexcept {
    timer_node* t = inserts_.load(std::memory_order_relaxed);
    do
        n->next_insert = t;
    while (!inserts_.compare_exchange_weak(t, n, std::memory_order_seq_cst, std::memory_order_relaxed));
    return n->when.time_since_epoch().count() < next_.load(std::memory_order_seq_cst);
}

inline void timer_service::cancel(timer_node* n) noexcept {
    std::uint8_t s = timer_node::pending;
    if (!n->state.compare_exchange_strong(s, timer_node::cancelled, std::memory_order_acq_rel))
        return; // fired, or already cancelled
    n->refs.fetch_add(2, std::memory_order_relaxed); // the callback's + the cancel request's
    timer_node* t = cancels_.load(std::memory_order_relaxed);
    do
        n->next_cancel = t;
    while (!cancels_.compare_exchange_weak(t, n, std::memory_order_release, std::memory_order_relaxed));
    n->target.get()->post(n); // runs the callback with fired == false
}

inline std::optional<clock::time_point> timer_service::process(clock::time_point now) {
    for (auto* n = inserts_.exchange(nullptr, std::memory_order_seq_cst); n;) {
        timer_node* x = std::exchange(n, n->next_insert);
        if (x->state.load(std::memory_order_acquire) == timer_node::pending)
            heap_push(x);
        else
            x->release(); // cancelled before it got here
    }
    for (auto* n = cancels_.exchange(nullptr, std::memory_order_acquire); n;) {
        timer_node* x = std::exchange(n, n->next_cancel);
        if (x->index != npos) {
            heap_erase(x->index);
            x->release();
        }
        x->release();
    }
    while (!heap_.empty() && heap_[0]->when <= now) {
        timer_node* x = heap_[0];
        heap_erase(0);
        std::uint8_t s = timer_node::pending;
        if (x->state.compare_exchange_strong(s, timer_node::fired, std::memory_order_acq_rel))
            x->target.get()->post(x); // the heap's reference goes with it
        else
            x->release();
    }
    if (heap_.empty()) {
        next_.store(std::numeric_limits<clock::rep>::max(), std::memory_order_seq_cst);
        return std::nullopt;
    }
    next_.store(heap_[0]->when.time_since_epoch().count(), std::memory_order_seq_cst);
    return heap_[0]->when;
}

inline void timer_service::put(std::size_t i, timer_node* n) noexcept {
    heap_[i] = n;
    n->index = i;
}
inline bool timer_service::up(std::size_t i) noexcept {
    bool moved = false;
    timer_node* n = heap_[i];
    while (i > 0) {
        std::size_t p = (i - 1) / 2;
        if (!(n->when < heap_[p]->when))
            break;
        put(i, heap_[p]);
        i = p;
        moved = true;
    }
    put(i, n);
    return moved;
}
inline void timer_service::down(std::size_t i) noexcept {
    timer_node* n = heap_[i];
    for (;;) {
        std::size_t c = 2 * i + 1;
        if (c >= heap_.size())
            break;
        if (c + 1 < heap_.size() && heap_[c + 1]->when < heap_[c]->when)
            ++c;
        if (!(heap_[c]->when < n->when))
            break;
        put(i, heap_[c]);
        i = c;
    }
    put(i, n);
}
inline void timer_service::heap_push(timer_node* n) {
    heap_.push_back(n);
    put(heap_.size() - 1, n);
    up(heap_.size() - 1);
}
inline void timer_service::heap_erase(std::size_t i) noexcept {
    timer_node* gone = heap_[i];
    timer_node* last = heap_.back();
    heap_.pop_back();
    gone->index = npos;
    if (i < heap_.size()) {
        put(i, last);
        if (!up(i))
            down(i);
    }
}

// --- strand ------------------------------------------------------------------------------

class strand final : public context, public cached {
    struct runner : op {
        strand* s;
    };

    executor inner_;
    op_stack queue_;
    op_list batch_; // the running batch (runner only)
    std::atomic<bool> scheduled_{false};
    runner runner_;

    void schedule() noexcept {
        if (!scheduled_.exchange(true, std::memory_order_acq_rel)) {
            retain(); // held by the queued runner
            inner_.get()->post(&runner_);
        }
    }

    static void run_batch(op* o, bool run) {
        strand* s = static_cast<runner*>(o)->s;
        if (!run) { // the inner context is going away
            s->batch_.discard_all();
            s->queue_.discard_all();
            s->release();
            return;
        }
        struct finish {
            strand* s;
            ~finish() { s->done(); } // also when a function throws
        } f{s};
        s->batch_.push_reversed(s->queue_.take());
        for (int k = 0; k < 64; ++k) {
            op* x = s->batch_.pop();
            if (!x)
                break;
            x->run();
        }
    }

    void done() noexcept {
        if (!batch_.empty()) { // more to do: stay scheduled, let others run first
            inner_.get()->post(&runner_);
            return;
        }
        scheduled_.store(false, std::memory_order_seq_cst);
        if (!queue_.empty() && !scheduled_.exchange(true, std::memory_order_acq_rel)) {
            inner_.get()->post(&runner_);
            return;
        }
        release();
    }

public:
    explicit strand(executor inner) noexcept
        : context(true, inner.get()->base()), inner_(std::move(inner)) {
        runner_.fn = &run_batch;
        runner_.s = this;
    }

    void post(op* o) noexcept override {
        queue_.push(o);
        schedule();
    }
};

} // namespace detail

// --- event_loop ----------------------------------------------------------------------------

class event_loop final : public detail::context {
public:
    event_loop() noexcept : context(false) {}
    ~event_loop() override {
        wait_unpinned();
        local_.discard_all();
        remote_.discard_all();
    }

    executor get_executor() noexcept { return executor(this); }

    // Runs until there is no more work, or stop(). Returns the number of
    // functions run. After it returns, it returns at once until restart().
    std::size_t run() {
        if (stopped_.load(std::memory_order_acquire))
            return 0;
        struct scope {
            detail::context* prev;
            explicit scope(detail::context* c) noexcept : prev(std::exchange(detail::current, c)) {}
            ~scope() { detail::current = prev; }
        } in(this);

        std::size_t count = 0;
        unsigned tick = 0;
        for (;;) {
            if (stopped_.load(std::memory_order_relaxed)) {
                wait_unpinned();
                return count;
            }
            if (local_.empty() || (++tick & 63) == 0) { // also every 64th: fairness to other threads
                local_.push_reversed(remote_.take());
                if (timers_.pending())
                    timers_.process(detail::clock::now());
                if ((tick & 63) == 0)
                    poll_io();
            }
            if (detail::op* o = local_.pop()) {
                ++count;
                o->run();
                continue;
            }

            if (work_count() == 0 && remote_.empty()) {
                stopped_.store(true, std::memory_order_relaxed);
                wait_unpinned();
                return count;
            }
            std::optional<detail::clock::time_point> deadline;
            if (timers_.pending()) {
                deadline = timers_.process(detail::clock::now());
                if (!local_.empty())
                    continue;
            }
            if (poll_io())
                continue;
            { // a short spin first: work from another thread (or the network) often follows closely
                auto until = detail::clock::now() + detail::spin_time;
                if (deadline && *deadline < until)
                    until = *deadline;
                if (detail::spin_until(until, [&] {
                        return !remote_.empty() || timers_.has_inserts() ||
                               (work_.load(std::memory_order_relaxed) >> 16) == 0 ||
                               stopped_.load(std::memory_order_relaxed) || poll_io();
                    }) ||
                    (deadline && detail::clock::now() >= *deadline))
                    continue;
            }
            std::uint32_t seen = park_.prepare();
            sleeping_.store(true, std::memory_order_seq_cst);
            if (!remote_.empty() || timers_.has_inserts() || work_count() == 0 ||
                stopped_.load(std::memory_order_seq_cst)) {
                sleeping_.store(false, std::memory_order_relaxed);
                continue;
            }
#if defined(SIESTA_NATIVE_IO)
            if (detail::reactor* r = io_if_any()) // sleeps in epoll_wait: wakers write its eventfd
                r->poll(deadline);
            else
#endif
                park_.wait(seen, deadline);
            sleeping_.store(false, std::memory_order_relaxed);
        }
    }

    void stop() noexcept {
        stopped_.store(true, std::memory_order_seq_cst);
        park_.wake_all();
#if defined(SIESTA_NATIVE_IO)
        if (detail::reactor* r = io_if_any())
            r->notify();
#endif
    }
    void restart() noexcept { stopped_.store(false, std::memory_order_release); }
    bool stopped() const noexcept { return stopped_.load(std::memory_order_acquire); }

    void post(detail::op* o) noexcept override {
        if (detail::current == this) {
            local_.push(o);
            return;
        }
        remote_.push(o);
        if (sleeping_.load(std::memory_order_seq_cst))
            wake();
    }

private:
    // The loop thread sleeps on the futex until a reactor exists, then in
    // epoll_wait. A waker that saw no reactor wakes the futex; one that saw
    // it writes the eventfd. on_reactor() does both once, for a sleeper
    // that chose before the reactor appeared.
    void wake() noexcept {
#if defined(SIESTA_NATIVE_IO)
        if (detail::reactor* r = io_if_any()) {
            r->notify();
            return;
        }
#endif
        park_.wake_one();
    }
#if defined(SIESTA_NATIVE_IO)
    void on_reactor(detail::reactor& r) noexcept override {
        park_.wake_all();
        r.notify();
    }
#endif

    // Loop thread: completes the waits that are ready, without blocking.
    // True if that queued anything here.
    bool poll_io() {
#if defined(SIESTA_NATIVE_IO)
        detail::reactor* r = io_if_any();
        if (r && r->active() && r->poll(detail::clock::time_point{}))
            return !local_.empty() || !remote_.empty();
#endif
        return false;
    }

    void on_idle() noexcept override {
        if (sleeping_.load(std::memory_order_seq_cst))
            wake();
    }
    void on_timer(bool earlier) noexcept override {
        if (earlier && detail::current != this && sleeping_.load(std::memory_order_seq_cst))
            wake();
    }

    detail::op_list local_; // loop thread only
    detail::op_stack remote_;
    detail::parker park_;
    std::atomic<bool> sleeping_{false};
    std::atomic<bool> stopped_{false};
};

// --- thread_pool -----------------------------------------------------------------------------

class thread_pool final : public detail::context {
public:
    explicit thread_pool(std::size_t threads = std::thread::hardware_concurrency())
        : context(false), n_(threads ? threads : 1), workers_(new worker[n_]) {
        work_.store(work_unit, std::memory_order_relaxed); // the pool's own, released by join()
        for (std::size_t i = 0; i < n_; ++i)
            workers_[i].t = std::thread([this, i] { work(i); });
    }
    ~thread_pool() override {
        stop();
        join();
        for (std::size_t i = 0; i < n_; ++i)
            workers_[i].q.discard_all();
        while (detail::op* o = sh_->inject.pop())
            o->discard();
    }
    thread_pool(const thread_pool&) = delete;
    thread_pool& operator=(const thread_pool&) = delete;

    executor get_executor() noexcept { return executor(this); }

    // Waits until there is no more work (or stop() was called), then for
    // the threads to exit.
    void join() {
        if (!joined_.exchange(true, std::memory_order_acq_rel))
            work_finished();
        for (std::size_t i = 0; i < n_; ++i)
            if (workers_[i].t.joinable())
                workers_[i].t.join();
        if (driver_.joinable()) {
            driver_stop_.store(true, std::memory_order_seq_cst);
            driver_park_.wake_all();
#if defined(SIESTA_NATIVE_IO)
            if (detail::reactor* r = io_if_any())
                r->notify();
#endif
            driver_.join();
        }
        wait_unpinned();
    }

    // The threads exit after the function they are running; queued work is
    // dropped when the pool is destroyed.
    void stop() noexcept {
        stopping_.store(true, std::memory_order_seq_cst);
        sh_->park.wake_all();
    }

    void post(detail::op* o) noexcept override {
        if (!(detail::current == this && workers_[detail::worker_index].q.push(o)))
            inject(o);
        notify();
    }

private:
    struct alignas(64) worker {
        detail::ring q;
        std::thread t;
    };

    void inject(detail::op* o) noexcept {
        sh_->inject_size.fetch_add(1, std::memory_order_seq_cst);
        sh_->inject.push(o);
    }

    // Wake one sleeper unless a woken worker is still looking for work
    // (it will find this, or wake the next one when it finds something).
    void notify() noexcept {
        if (sh_->searching.load(std::memory_order_seq_cst) == 0 && sh_->idle.load(std::memory_order_seq_cst) != 0)
            sh_->park.wake_one();
    }

    void on_idle() noexcept override { sh_->park.wake_all(); } // join(): re-check for the end
    // Timers and I/O readiness of a pool are handled by one helper thread,
    // started on first use. It sleeps like an event_loop does: on a futex,
    // or in epoll_wait once there is a reactor.
    void start_driver() noexcept {
        if (!driver_started_.load(std::memory_order_acquire))
            std::call_once(driver_once_, [this] {
                driver_ = std::thread([this] { drive(); });
                driver_started_.store(true, std::memory_order_release);
            });
    }
    void wake_driver() noexcept {
#if defined(SIESTA_NATIVE_IO)
        if (detail::reactor* r = io_if_any()) {
            r->notify();
            return;
        }
#endif
        driver_park_.wake_one();
    }
    void on_timer(bool earlier) noexcept override {
        start_driver();
        if (earlier)
            wake_driver();
    }
#if defined(SIESTA_NATIVE_IO)
    void on_reactor(detail::reactor& r) noexcept override {
        start_driver();
        driver_park_.wake_all();
        r.notify();
    }
#endif

    void drive() {
        for (;;) {
            std::uint32_t seen = driver_park_.prepare();
            if (driver_stop_.load(std::memory_order_seq_cst))
                return;
            auto next = timers_.process(detail::clock::now());
            if (timers_.has_inserts())
                continue;
#if defined(SIESTA_NATIVE_IO)
            if (detail::reactor* r = io_if_any()) {
                r->poll(next);
                continue;
            }
#endif
            driver_park_.wait(seen, next);
        }
    }

    bool all_empty() const noexcept {
        if (sh_->inject_size.load(std::memory_order_seq_cst) != 0)
            return false;
        for (std::size_t i = 0; i < n_; ++i)
            if (!workers_[i].q.empty())
                return false;
        return true;
    }

    // Everyone idle, nothing queued, no work pending: join() may finish.
    bool finished() const noexcept {
        return sh_->idle.load(std::memory_order_seq_cst) == n_ && work_count() == 0 &&
               all_empty() && sh_->idle.load(std::memory_order_seq_cst) == n_;
    }

    detail::op* from_inject(std::size_t i) noexcept {
        if (sh_->inject_size.load(std::memory_order_relaxed) == 0 ||
            sh_->inject_busy.exchange(true, std::memory_order_acquire))
            return nullptr;
        detail::op* first = nullptr;
        unsigned moved = 0;
        while (moved < detail::ring::cap / 2) {
            detail::op* o = sh_->inject.pop();
            if (!o)
                break;
            sh_->inject_size.fetch_sub(1, std::memory_order_relaxed);
            if (!first) {
                first = o;
            } else if (!workers_[i].q.push(o)) {
                inject(o);
                break;
            } else {
                ++moved;
            }
        }
        sh_->inject_busy.store(false, std::memory_order_release);
        if (moved)
            notify(); // others may steal some
        return first;
    }

    struct thief { // per worker thread
        std::uint32_t seed;
        unsigned tick = 0;
    };

    detail::op* steal(std::size_t i, thief& me) noexcept {
        if (n_ == 1)
            return nullptr;
        me.seed ^= me.seed << 13;
        me.seed ^= me.seed >> 17;
        me.seed ^= me.seed << 5;
        std::size_t start = me.seed % n_;
        for (std::size_t k = 0; k < n_; ++k) {
            std::size_t j = (start + k) % n_;
            if (j == i)
                continue;
            if (detail::op* o = workers_[j].q.steal_into(workers_[i].q))
                return o;
        }
        return nullptr;
    }

    detail::op* find(std::size_t i, thief& me) noexcept {
        worker& w = workers_[i];
        if (++me.tick % 61 == 0) // fairness: work from outside isn't starved by local work
            if (detail::op* o = from_inject(i))
                return o;
        if (detail::op* o = w.q.pop())
            return o;
        if (detail::op* o = from_inject(i))
            return o;
        return steal(i, me);
    }

    void work(std::size_t i) {
        detail::current = this;
        detail::worker_index = i;
        thief me{static_cast<std::uint32_t>(i * 2654435761u + 1)};
        auto run = [](detail::op* o) { o->run(); };
        bool searching = false;
        // Adaptive: a spin that finds work doubles the next one's length, a
        // spin that doesn't halves it. Spinning threads that rarely find
        // anything only slow the busy ones down (they share cores with SMT,
        // and keep the scheduler from placing busy threads close together).
        auto budget = std::chrono::duration_cast<detail::clock::duration>(detail::spin_time);
        const auto max_budget = budget;
        const auto min_budget = max_budget / 32;
        for (;;) {
            if (detail::op* o = find(i, me)) {
                if (searching) {
                    searching = false;
                    if (sh_->searching.fetch_sub(1, std::memory_order_seq_cst) == 1)
                        notify(); // the last searcher found work: there may be more
                }
                run(o);
                continue;
            }
            if (stopping_.load(std::memory_order_acquire) || done_.load(std::memory_order_acquire))
                return;
            // Spin a while before sleeping -- as a searcher, so posts don't
            // wake anyone meanwhile. At most half the workers spin at once.
            if (!searching && sh_->searching.load(std::memory_order_relaxed) * 2 < n_) {
                sh_->searching.fetch_add(1, std::memory_order_seq_cst);
                searching = true;
            }
            if (searching) {
                detail::op* o = nullptr;
                detail::spin_until(detail::clock::now() + budget, [&] {
                    o = find(i, me);
                    return o || stopping_.load(std::memory_order_relaxed) || done_.load(std::memory_order_relaxed);
                });
                budget = o ? std::min(budget * 2, max_budget) : std::max(budget / 2, min_budget);
                if (o) {
                    searching = false;
                    if (sh_->searching.fetch_sub(1, std::memory_order_seq_cst) == 1)
                        notify();
                    run(o);
                    continue;
                }
                searching = false;
                sh_->searching.fetch_sub(1, std::memory_order_seq_cst);
            }

            sh_->idle.fetch_add(1, std::memory_order_seq_cst);
            std::uint32_t seen = sh_->park.prepare();
            if (!all_empty()) {
                sh_->idle.fetch_sub(1, std::memory_order_seq_cst);
                continue;
            }
            if (finished()) {
                done_.store(true, std::memory_order_seq_cst);
                sh_->park.wake_all();
                return;
            }
            if (stopping_.load(std::memory_order_seq_cst) || done_.load(std::memory_order_seq_cst))
                return;
            sh_->park.wait(seen, std::nullopt);
            sh_->idle.fetch_sub(1, std::memory_order_seq_cst);
            sh_->searching.fetch_add(1, std::memory_order_seq_cst);
            searching = true;
        }
    }

    // The contended counters, each on its own cache line. They live on the
    // heap so that thread_pool itself isn't over-aligned: a C++20 coroutine
    // frame only gets operator new(size_t) alignment, so a task with a
    // thread_pool local (or member of a local) would otherwise be misaligned.
    struct shared {
        detail::mpsc inject; // posts from outside the pool, and overflow
        alignas(64) std::atomic<std::size_t> inject_size{0};
        std::atomic<bool> inject_busy{false}; // one worker drains it at a time
        detail::parker park;
        alignas(64) std::atomic<std::size_t> idle{0};
        std::atomic<std::size_t> searching{0};
    };

    std::size_t n_;
    std::unique_ptr<worker[]> workers_;
    std::unique_ptr<shared> sh_ = std::make_unique<shared>();
    std::atomic<bool> stopping_{false};
    std::atomic<bool> done_{false};
    std::atomic<bool> joined_{false};

    detail::parker driver_park_;
    std::thread driver_;
    std::once_flag driver_once_;
    std::atomic<bool> driver_started_{false};
    std::atomic<bool> driver_stop_{false};
};

static_assert(alignof(event_loop) <= alignof(std::max_align_t) && alignof(thread_pool) <= alignof(std::max_align_t),
              "contexts must not be over-aligned: they end up in coroutine frames");

// --- the backend ---------------------------------------------------------------------------

struct backend {
    using executor = native::executor;
    using event_loop = native::event_loop;
    using thread_pool = native::thread_pool;

    class work_guard {
        executor ex_;

    public:
        explicit work_guard(const executor& ex) noexcept : ex_(ex) { ex_.get()->work_started(); }
        work_guard(work_guard&& o) noexcept : ex_(std::move(o.ex_)) {}
        work_guard(const work_guard&) = delete;
        work_guard& operator=(const work_guard&) = delete;
        ~work_guard() {
            if (ex_)
                ex_.get()->work_finished();
        }
    };

    template <class F>
    static void post(const executor& ex, F&& f) {
        ex.get()->post(new detail::op_for<std::decay_t<F>>(std::forward<F>(f)));
    }

    static executor make_strand(const executor& ex) { return executor(new detail::strand(ex)); }

    class timer_handle {
        detail::timer_node* n_;

    public:
        explicit timer_handle(detail::timer_node* n) noexcept : n_(n) {} // adopts a reference
        timer_handle(const timer_handle& o) noexcept : n_(o.n_) { n_->retain(); }
        timer_handle& operator=(const timer_handle&) = delete;
        ~timer_handle() { n_->release(); }
        // Thread-safe; the callback then runs with false (unless it fired).
        void cancel() const noexcept { n_->base->timers().cancel(n_); }
    };

    // Calls f(bool fired) on ex at tp; a pending wait counts as work.
    template <class F>
    static timer_handle wait_until(const executor& ex, std::chrono::steady_clock::time_point tp, F f) {
        auto* n = new detail::timer_for<F>(std::move(f));
        n->when = tp;
        n->target = ex;
        n->base = ex.get()->base();
        n->base->work_started();
        timer_handle h(n);
        n->base->timer_added(n->base->timers().add(n));
        return h;
    }

#if defined(SIESTA_NATIVE_IO)
    using io_dir = native::io_dir;

    class io_wait_handle {
        detail::io_wait* w_;

    public:
        explicit io_wait_handle(detail::io_wait* w) noexcept : w_(w) {} // adopts a reference
        io_wait_handle(const io_wait_handle& o) noexcept : w_(o.w_) { w_->retain(); }
        io_wait_handle& operator=(const io_wait_handle&) = delete;
        ~io_wait_handle() { w_->release(); }
        // Thread-safe; the callback then runs with false (unless it completed).
        void cancel() const noexcept {
            if (w_->d->disarm(w_)) {
                w_->ready = false;
                w_->fire();
            }
        }
    };

    // Watches a non-blocking file descriptor (not owned) for readiness, on
    // the reactor of ex's context. Destroying it completes pending waits
    // with false.
    class io_handle {
        struct state : detail::cached {
            std::atomic<bool> moving{false};
            detail::descriptor* d = nullptr;
            int fd = -1;
        };
        std::unique_ptr<state> st_;

        static void drop(detail::descriptor* d) noexcept {
            d->owner->remove(d); // (drops its reference to the reactor)
            d->release();
        }

        // The registration to wait on from ex. A socket follows the tasks
        // that use it: it moves to ex's context when its own context is
        // gone, or when nothing is waiting on it there.
        detail::descriptor* registration_for(const executor& ex) {
            struct guard {
                std::atomic<bool>& f;
                explicit guard(std::atomic<bool>& g) noexcept : f(g) {
                    while (f.exchange(true, std::memory_order_acquire))
                        detail::cpu_relax();
                }
                ~guard() { f.store(false, std::memory_order_release); }
            } g(st_->moving);
            detail::descriptor* d = st_->d;
            detail::reactor* here = d->owner;
            if (here->orphaned() || (ex.get()->base()->io_if_any() != here && !d->busy(io_dir::read) &&
                                     !d->busy(io_dir::write))) {
                detail::reactor& there = ex.get()->io();
                if (&there != here) {
                    detail::descriptor* nd = there.add(st_->fd);
                    drop(d);
                    st_->d = d = nd;
                }
            }
            return d;
        }

    public:
        io_handle(const executor& ex, int fd) : st_(std::make_unique<state>()) {
            st_->fd = fd;
            st_->d = ex.get()->io().add(fd);
        }
        io_handle(io_handle&&) noexcept = default;
        io_handle& operator=(io_handle&& o) noexcept {
            std::swap(st_, o.st_);
            return *this;
        }
        ~io_handle() {
            if (st_)
                drop(st_->d);
        }

        // Calls f(bool ready) on ex once the descriptor may be ready in that
        // direction (or with false when cancelled). Readiness may be
        // spurious: retry the syscall, and wait again on EAGAIN. One wait per
        // direction at a time. A pending wait counts as work.
        template <class F>
        io_wait_handle wait(const executor& ex, io_dir dir, F f) {
            detail::descriptor* d = registration_for(ex);
            if (d->busy(dir))
                throw std::logic_error("siesta: a second wait in the same direction on one descriptor");
            auto* w = new detail::io_wait_for<F>(std::move(f));
            w->dir = dir;
            w->d = d;
            d->retain();
            w->target = ex;
            w->base = ex.get()->base();
            w->base->work_started();
            io_wait_handle h(w);
            if (!d->arm(dir, w)) {
                w->ready = true;
                w->fire();
            }
            return h;
        }
    };
#endif
};

} // namespace siesta::detail::native
