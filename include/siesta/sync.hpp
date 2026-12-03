#pragma once
// Coroutine-friendly synchronisation primitives. They suspend the task
// instead of blocking the thread, so they are safe to use (and to hold)
// across co_await on any executor, including thread pools.
//
//   sync::mutex       auto lock = co_await m.lock();          (RAII guard)
//   sync::semaphore   auto permit = co_await s.acquire();     (RAII permit)
//   sync::event       co_await ev.wait();   ev.set();
//   sync::channel<T>  co_await ch.send(v);  auto v = co_await ch.recv();
//
// All of them:
//   * are thread-safe and FIFO-fair (waiters are served in arrival order)
//   * resume waiters on their own executor, never inside the caller of
//     unlock()/release()/set()/send()
//   * are cancellable via stop tokens: a cancelled waiter is removed from
//     the queue without losing a lock, permit or value
//   * take an optional timeout: lock(d), acquire(d), wait(d), recv(d)
//
// Timeouts: prefer those overloads over with_timeout()/when_any(). They are atomic
// with respect to the queue. Acquisitions return RAII objects, so even when
// wrapped in when_any() a discarded result releases itself -- but a channel value
// discarded by when_any() is lost; use recv(d) for that.
//
// A primitive must outlive every task waiting on it (as with std::mutex).
//
// No locks inside. The state a caller can observe -- locked or not, the
// permit count, set or not, closed or not -- is a plain atomic that each
// operation changes on the spot. Only the queue of parked waiters is
// "owned" by whichever thread is currently working on it (detail::combiner):
// requests from other threads are pushed onto a lock-free stack that the
// owner applies before letting go, so nobody ever waits for the owner.
// The one exception is channel::try_send / try_recv: they need an answer, so
// under contention they wait until the owner has applied their request.

#include <siesta/core.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstddef>
#include <functional>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <utility>
#include <variant>
#include <vector>

namespace siesta {

namespace detail {

// Serialises work on a primitive's waiter queue without a lock. The thread
// that finds it idle runs its function right away and then everything
// others handed over meanwhile; everyone else pushes their function and
// returns at once. Functions must not throw.
class combiner {
    struct op : cache::cached {
        op* next = nullptr;
        virtual void run() noexcept = 0;
        virtual ~op() = default;
    };
    template <class F>
    struct op_for final : op {
        F f;
        explicit op_for(F fn) : f(std::move(fn)) {}
        void run() noexcept override { f(); }
    };

    static constexpr std::uintptr_t idle = 0, busy = 1;
    static constexpr int spins = 64;

public:
    static void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();
#elif defined(__aarch64__)
        asm volatile("yield");
#endif
    }

private:
    std::atomic<std::uintptr_t> state_{idle}; // idle, busy, or busy + top of the handed-over stack

    void drain() noexcept {
        for (;;) {
            std::uintptr_t s = busy;
            if (state_.compare_exchange_strong(s, idle, std::memory_order_acq_rel, std::memory_order_acquire))
                return;
            op* fifo = nullptr; // the stack is newest first
            for (auto* o = reinterpret_cast<op*>(state_.exchange(busy, std::memory_order_acq_rel)); o;) {
                op* next = o->next;
                o->next = fifo;
                fifo = o;
                o = next;
            }
            while (fifo) {
                std::unique_ptr<op> o(std::exchange(fifo, fifo->next));
                o->run();
            }
        }
    }

    // Holding the queue: run f and everything handed over, then let go and
    // only then post the wake-ups they caused.
    template <class F>
    void run_owned(F& f) noexcept {
        if (resume_batch) { // nested in another combiner: that one posts
            f();
            drain();
            return;
        }
        // The batch's buffer is kept per thread and reused (no allocation per run).
        static thread_local std::vector<deferred_resume> spare;
        std::vector<deferred_resume> batch = std::move(spare);
        batch.clear();
        resume_batch = &batch;
        f();
        drain();
        resume_batch = nullptr;
        post_all(batch); // leaves it empty
        spare = std::move(batch);
    }

public:
    combiner() = default;
    combiner(const combiner&) = delete;
    combiner& operator=(const combiner&) = delete;

    // Runs f now if nobody else is working on the queue.
    template <class F>
    bool try_run(F& f) noexcept {
        std::uintptr_t s = idle;
        if (!state_.compare_exchange_strong(s, busy, std::memory_order_acquire, std::memory_order_relaxed))
            return false;
        run_owned(f);
        return true;
    }

    // try_run(), retried for a short while (a bounded number of spins) when
    // another thread is on the queue. For a task about to park: a hand-over
    // would make it suspend and later be resumed through the executor, which
    // costs far more than waiting out a short stint.
    template <class F>
    bool try_run_soon(F& f) noexcept {
        for (int i = 0;; ++i) {
            if (state_.load(std::memory_order_relaxed) == idle && try_run(f))
                return true;
            if (i == spins)
                return false;
            cpu_relax();
        }
    }

    // Runs f now, or hands it to the thread that is working on the queue.
    template <class F>
    void run(F f) {
        if (try_run(f))
            return;
        auto* o = new op_for<F>(std::move(f));
        std::uintptr_t s = state_.load(std::memory_order_relaxed);
        for (;;) {
            if (s == idle) {
                if (state_.compare_exchange_weak(s, busy, std::memory_order_acquire, std::memory_order_relaxed)) {
                    std::unique_ptr<op> owned(o);
                    auto run_it = [&] { owned->run(); };
                    run_owned(run_it);
                    return;
                }
                continue;
            }
            o->next = s == busy ? nullptr : reinterpret_cast<op*>(s);
            if (state_.compare_exchange_weak(s, reinterpret_cast<std::uintptr_t>(o), std::memory_order_release,
                                             std::memory_order_relaxed))
                return;
        }
    }

    // Like run(), but returns only once f has run.
    template <class F>
    void run_and_wait(F f) {
        if (try_run_soon(f))
            return;
        auto ran = siesta::detail::cache::make_shared<std::atomic<bool>>(false); // notified after we may have returned
        run([&f, ran] {
            f();
            ran->store(true, std::memory_order_release);
            ran->notify_one();
        });
        ran->wait(false, std::memory_order_acquire);
    }
};


// Bounded multi-producer / multi-consumer FIFO of values: crossbeam's
// ArrayQueue (Vyukov's design with lap|index stamps: no division). A
// channel's buffer: values move through it with one CAS each, so producers
// and consumers that never have to wait never meet in the channel's
// combiner. close() marks the tail: no push starts after it, and pop()
// waits out a push that already claimed its slot, so "empty" after close
// is final. Claiming a slot is a full barrier (a seq_cst CAS on head or
// tail): the caller may then look at who is parked on the other side. A
// parker announces itself (arrive(): a full barrier) and then looks at the
// ring, where a claimed slot counts as taken / filled even before the
// value is written (it waits for it), and the load that decides "empty" /
// "full" comes after a full fence. So one of the two sees the other.
// Moves of T must not throw.
template <class T>
class value_ring {
    struct slot {
        std::atomic<std::size_t> stamp;
        alignas(T) unsigned char storage[sizeof(T)];
        T* get() noexcept { return std::launder(reinterpret_cast<T*>(storage)); }
    };

    static std::size_t pow2_above(std::size_t n) noexcept {
        std::size_t p = 1;
        while (p <= n)
            p <<= 1;
        return p;
    }

    const std::size_t cap_;
    const std::size_t mark_;    // in tail_: closed
    const std::size_t one_lap_; // stamps are lap | index
    std::unique_ptr<slot[]> slots_;
    // Each counter on a cache line of its own, apart from the read-mostly
    // fields above -- by padding, not alignas: a channel is often a
    // coroutine local, and C++20 frames are only max_align_t aligned.
    char pad0_[64];
    std::atomic<std::size_t> head_{0};
    char pad1_[64 - sizeof(std::atomic<std::size_t>)];
    std::atomic<std::size_t> tail_{0};
    char pad2_[64 - sizeof(std::atomic<std::size_t>)];

    std::size_t next(std::size_t stamp) const noexcept {
        std::size_t index = stamp & (mark_ - 1);
        return index + 1 < cap_ ? stamp + 1 : (stamp & ~(one_lap_ - 1)) + one_lap_;
    }

    // After a lost CAS: others are on the same cache line; retrying at once
    // only makes it bounce more.
    static void back_off(unsigned& fails) noexcept {
        unsigned n = 1u << (fails < 6 ? fails++ : 6);
        for (unsigned i = 0; i < n; ++i)
            combiner::cpu_relax();
    }

public:
    enum class push_result { ok, full, closed };

    explicit value_ring(std::size_t cap)
        : cap_(cap), mark_(pow2_above(cap)), one_lap_(mark_ * 2), slots_(cap ? new slot[cap] : nullptr) {
        for (std::size_t i = 0; i < cap_; ++i)
            slots_[i].stamp.store(i, std::memory_order_relaxed);
    }
    value_ring(const value_ring&) = delete;
    value_ring& operator=(const value_ring&) = delete;
    ~value_ring() {
        while (pop())
            ;
    }

    std::size_t capacity() const noexcept { return cap_; }

    // Moves from v only on ok.
    push_result push(T& v) noexcept {
        std::size_t tail = tail_.load(std::memory_order_relaxed);
        unsigned fails = 0;
        for (;;) {
            if (tail & mark_)
                return push_result::closed;
            if (cap_ == 0)
                return push_result::full;
            slot& s = slots_[tail & (mark_ - 1)];
            std::size_t stamp = s.stamp.load(std::memory_order_acquire);
            if (stamp == tail) {
                if (tail_.compare_exchange_weak(tail, next(tail), std::memory_order_seq_cst,
                                                std::memory_order_relaxed)) {
                    ::new (static_cast<void*>(s.storage)) T(std::move(v));
                    s.stamp.store(tail + 1, std::memory_order_release);
                    return push_result::ok;
                }
                back_off(fails);
            } else if (stamp + one_lap_ == tail + 1) { // still holds the value from one lap ago
                std::atomic_thread_fence(std::memory_order_seq_cst);
                if (head_.load(std::memory_order_relaxed) + one_lap_ == tail)
                    return push_result::full;
                back_off(fails); // a pop is freeing it right now
                tail = tail_.load(std::memory_order_relaxed);
            } else {
                back_off(fails);
                tail = tail_.load(std::memory_order_relaxed);
            }
        }
    }

    std::optional<T> pop() noexcept {
        if (cap_ == 0)
            return std::nullopt;
        std::size_t head = head_.load(std::memory_order_relaxed);
        unsigned fails = 0;
        for (;;) {
            slot& s = slots_[head & (mark_ - 1)];
            std::size_t stamp = s.stamp.load(std::memory_order_acquire);
            if (stamp == head + 1) {
                if (head_.compare_exchange_weak(head, next(head), std::memory_order_seq_cst,
                                                std::memory_order_relaxed)) {
                    std::optional<T> v(std::move(*s.get()));
                    s.get()->~T();
                    s.stamp.store(head + one_lap_, std::memory_order_release);
                    return v;
                }
                back_off(fails);
            } else if (stamp == head) { // not written in this lap
                std::atomic_thread_fence(std::memory_order_seq_cst);
                if ((tail_.load(std::memory_order_relaxed) & ~mark_) == head)
                    return std::nullopt; // empty
                back_off(fails); // a push claimed it and is writing it right now
                head = head_.load(std::memory_order_relaxed);
            } else {
                back_off(fails);
                head = head_.load(std::memory_order_relaxed);
            }
        }
    }

    void close() noexcept { tail_.fetch_or(mark_, std::memory_order_seq_cst); }
    bool closed() const noexcept { return tail_.load(std::memory_order_seq_cst) & mark_; }
};

// A parked task: its completer plus an optional payload (a channel sender's
// value). The links are only touched by the primitive's combiner.
template <class R, class Payload = std::monostate>
struct waiter {
    completer<R> c;
    Payload payload{};
    waiter* prev = nullptr;
    waiter* next = nullptr;
    std::shared_ptr<waiter> self;        // the queue's reference, while queued
    std::function<void()> cancel_timer;  // set before the combiner sees the node
    std::atomic<bool> expired{false};    // its deadline passed

    explicit waiter(completer<R> cc) : c(std::move(cc)) {}
    waiter(completer<R> cc, Payload p) : c(std::move(cc)), payload(std::move(p)) {}
};

// Intrusive FIFO of waiters, touched only inside the combiner -- except
// arrive() / pending(): the number of waiters that arrived and were not
// served, cancelled or timed out yet (queued or about to be), which lets
// the lock-free fast paths know whether anyone is waiting.
template <class Node>
class waiter_list {
    Node* head_ = nullptr;
    Node* tail_ = nullptr;
    std::atomic<std::size_t> pending_{0};

    std::shared_ptr<Node> unlink(Node& n) noexcept {
        (n.prev ? n.prev->next : head_) = n.next;
        (n.next ? n.next->prev : tail_) = n.prev;
        n.prev = n.next = nullptr;
        return std::move(n.self);
    }

public:
    waiter_list() = default;
    waiter_list(const waiter_list&) = delete;
    waiter_list& operator=(const waiter_list&) = delete;
    ~waiter_list() {
        while (head_)
            unlink(*head_);
    }

    void arrive() noexcept { pending_.fetch_add(1, std::memory_order_seq_cst); }
    Node* front() const noexcept { return head_; }
    std::size_t pending() const noexcept { return pending_.load(std::memory_order_seq_cst); }

    // `n` is done waiting (served, cancelled or timed out).
    void settle(Node& n) noexcept {
        pending_.fetch_sub(1, std::memory_order_seq_cst);
        if (n.cancel_timer)
            std::exchange(n.cancel_timer, nullptr)();
    }

    bool empty() const noexcept { return !head_; }

    void push(std::shared_ptr<Node> n) noexcept {
        Node* p = n.get();
        p->self = std::move(n);
        p->prev = tail_;
        (tail_ ? tail_->next : head_) = p;
        tail_ = p;
    }
    std::shared_ptr<Node> pop() noexcept {
        auto n = unlink(*head_);
        settle(*n);
        return n;
    }
    bool remove(Node& n) noexcept {
        if (!n.self)
            return false; // served already
        auto keep = unlink(n);
        settle(n);
        return true;
    }
    template <class F>
    void take_all(F f) {
        while (head_)
            f(pop());
    }
};

using deadline_t = std::optional<std::chrono::steady_clock::time_point>;

template <class D>
deadline_t deadline_after(D d) {
    return std::chrono::steady_clock::now() + std::chrono::duration_cast<std::chrono::steady_clock::duration>(d);
}

// The cancel hook of a parked waiter: takes it out of the queue.
template <class Node>
struct unpark {
    combiner* comb;
    waiter_list<Node>* list;
    std::shared_ptr<Node> n; // null: it never got queued
    void operator()() const {
        if (n)
            comb->run([list = list, n = n] {
                if (list->remove(*n))
                    n->c.set_error(detail::cancelled_ptr());
            });
    }
};

// Park the current task on `list` unless `fast(node)` completes it right
// away. `fast` runs inside the combiner. A granted waiter is completed by
// whoever pops it. Cancellation and the optional deadline remove it from the
// queue (cancelled_error / timeout_error); if it was granted first, the
// grant wins. Returns an awaiter; make_node runs inside await_suspend.
template <class R, class Node, class Fast, class MakeNode>
auto park(combiner& comb, waiter_list<Node>& list, Fast fast, MakeNode make_node, deadline_t deadline = {}) {
    return suspend<R>(cancel_mode::wait, [comb = &comb, list = &list, fast = std::move(fast),
                                          make_node = std::move(make_node), deadline](completer<R> c) mutable {
        std::shared_ptr<Node> n = make_node(std::move(c));
        list->arrive();
        enum { open, granted, queued } state = open;
        auto first_try = [&] {
            if (fast(*n)) {
                list->settle(*n);
                state = granted;
            } else if (!deadline) {
                list->push(n);
                state = queued;
            }
        };
        comb->try_run_soon(first_try);
        if (state == granted)
            return unpark<Node>{comb, list, nullptr};
        if (state == open) { // busy, or a deadline to arm first
            if (deadline) {
                auto timer = backend::wait_until(
                    n->c.get_executor(), *deadline, [comb, list, w = std::weak_ptr<Node>(n)](bool fired) {
                        auto n = w.lock();
                        if (!fired || !n)
                            return; // cancelled because the waiter was served
                        n->expired.store(true, std::memory_order_release);
                        comb->run([list, n] {
                            if (list->remove(*n))
                                n->c.set_error(detail::timeout_ptr());
                        });
                    });
                n->cancel_timer = [timer] { timer.cancel(); };
            }
            comb->run([list, n, fast]() mutable {
                if (fast(*n)) {
                    list->settle(*n);
                } else if (n->expired.load(std::memory_order_acquire)) { // fired before we got here
                    list->settle(*n);
                    n->c.set_error(detail::timeout_ptr());
                } else {
                    list->push(n);
                }
            });
        }
        return unpark<Node>{comb, list, std::move(n)};
    });
}

// The awaiter every blocking sync operation returns: await_ready tries the
// lock-free fast path (no allocation at all when it succeeds); otherwise
// await_suspend parks. `stash` carries a value between the steps (a
// channel's value to send, or one received on the fast path).
//   ready(stash) -> bool                    done without suspending?
//   make_park(stash) -> park awaiter        called only when suspending
//   finish(fast, stash, optional<park>&)    the result
template <class V, class Ready, class MakePark, class Finish>
class fast_or_park {
    using park_t = std::invoke_result_t<MakePark&, std::optional<V>&>;

    std::optional<V> stash_;
    Ready ready_;
    MakePark make_park_;
    Finish finish_;
    std::optional<park_t> park_;
    bool fast_ = false;

public:
    static constexpr bool is_siesta_awaiter = true;

    fast_or_park(std::optional<V> stash, Ready ready, MakePark make_park, Finish finish)
        : stash_(std::move(stash)), ready_(std::move(ready)), make_park_(std::move(make_park)),
          finish_(std::move(finish)) {}

    bool await_ready() { return fast_ = ready_(stash_); }

    template <class P>
    bool await_suspend(std::coroutine_handle<P> h) {
        park_.emplace(make_park_(stash_));
        return park_->await_suspend(h);
    }

    decltype(auto) await_resume() { return finish_(fast_, stash_, park_); }
};

template <class V, class Ready, class MakePark, class Finish>
fast_or_park<V, Ready, MakePark, Finish> make_fast_or_park(std::optional<V> stash, Ready ready, MakePark make_park,
                                                            Finish finish) {
    return {std::move(stash), std::move(ready), std::move(make_park), std::move(finish)};
}

template <class Node>
auto make_waiter() {
    return [](auto c) { return siesta::detail::cache::make_shared<Node>(std::move(c)); };
}

} // namespace detail

namespace sync {

// ---------------------------------------------------------------------------

class mutex {
    using node = detail::waiter<void>;

    std::atomic<bool> locked_{false};
    detail::combiner combiner_;
    detail::waiter_list<node> waiters_;

    bool take() noexcept {
        bool expected = false;
        return locked_.compare_exchange_strong(expected, true, std::memory_order_seq_cst);
    }

    // Inside the combiner: give a free lock to the oldest waiter.
    void grant() noexcept {
        if (!waiters_.empty() && take())
            waiters_.pop()->c.set_value();
    }

    void unlock() {
        locked_.store(false, std::memory_order_seq_cst);
        if (waiters_.pending() != 0) // checked after freeing: an arrival either sees it free or is seen here
            combiner_.run([this] { grant(); });
    }

    auto park(detail::deadline_t deadline) {
        return detail::park<void>(
            combiner_, waiters_,
            [this](node& n) {
                if (!waiters_.empty() || !take()) // no overtaking
                    return false;
                n.c.set_value();
                return true;
            },
            detail::make_waiter<node>(), deadline);
    }

    bool try_take() noexcept { return waiters_.pending() == 0 && take(); }

    auto lock_op(detail::deadline_t deadline) {
        return detail::make_fast_or_park(
            std::optional<std::monostate>(), [this](auto&) { return try_take(); },
            [this, deadline](auto&) { return park(deadline); },
            [this](bool fast, auto&, auto& parked) {
                if (!fast)
                    parked->await_resume();
                return guard(*this);
            });
    }

public:
    class [[nodiscard]] guard {
        mutex* m_;

    public:
        explicit guard(mutex& m) noexcept : m_(&m) {}
        guard(guard&& o) noexcept : m_(std::exchange(o.m_, nullptr)) {}
        guard& operator=(guard&& o) noexcept {
            if (this != &o) {
                unlock();
                m_ = std::exchange(o.m_, nullptr);
            }
            return *this;
        }
        ~guard() { unlock(); }
        void unlock() noexcept {
            if (m_)
                std::exchange(m_, nullptr)->unlock();
        }
        bool owns_lock() const noexcept { return m_ != nullptr; }
    };

    mutex() = default;
    mutex(const mutex&) = delete;
    mutex& operator=(const mutex&) = delete;

    // Fails while the lock is taken or tasks are waiting for it.
    std::optional<guard> try_lock() {
        if (!try_take())
            return std::nullopt;
        return std::optional<guard>(std::in_place, *this);
    }

    // An awaiter producing a guard; allocation-free when the lock is free.
    auto lock() { return lock_op({}); }

    // Throws timeout_error if not acquired within `d`.
    template <class Rep, class Period>
    auto lock(std::chrono::duration<Rep, Period> d) {
        return lock_op(detail::deadline_after(d));
    }
};

// ---------------------------------------------------------------------------

class semaphore {
    using node = detail::waiter<void>;

    std::atomic<std::size_t> count_;
    detail::combiner combiner_;
    detail::waiter_list<node> waiters_;

    bool take() noexcept {
        std::size_t c = count_.load(std::memory_order_seq_cst);
        while (c > 0)
            if (count_.compare_exchange_weak(c, c - 1, std::memory_order_seq_cst))
                return true;
        return false;
    }

    // Inside the combiner: hand free units to the oldest waiters.
    void grant() noexcept {
        while (!waiters_.empty() && take())
            waiters_.pop()->c.set_value();
    }

    auto park(detail::deadline_t deadline) {
        return detail::park<void>(
            combiner_, waiters_,
            [this](node& n) {
                if (!waiters_.empty() || !take()) // no overtaking
                    return false;
                n.c.set_value();
                return true;
            },
            detail::make_waiter<node>(), deadline);
    }

    bool try_take() noexcept { return waiters_.pending() == 0 && take(); }

    auto acquire_op(detail::deadline_t deadline) {
        return detail::make_fast_or_park(
            std::optional<std::monostate>(), [this](auto&) { return try_take(); },
            [this, deadline](auto&) { return park(deadline); },
            [this](bool fast, auto&, auto& parked) {
                if (!fast)
                    parked->await_resume();
                return permit(*this);
            });
    }

public:
    // Returns its unit to the semaphore when destroyed (unless detached).
    class [[nodiscard]] permit {
        semaphore* s_;

    public:
        explicit permit(semaphore& s) noexcept : s_(&s) {}
        permit(permit&& o) noexcept : s_(std::exchange(o.s_, nullptr)) {}
        permit& operator=(permit&& o) noexcept {
            if (this != &o) {
                release();
                s_ = std::exchange(o.s_, nullptr);
            }
            return *this;
        }
        ~permit() { release(); }
        void release() noexcept {
            if (s_)
                std::exchange(s_, nullptr)->release();
        }
        // Consume the unit for good (signalling use: don't give it back).
        void detach() noexcept { s_ = nullptr; }
    };

    explicit semaphore(std::size_t initial) : count_(initial) {}
    semaphore(const semaphore&) = delete;
    semaphore& operator=(const semaphore&) = delete;

    // Fails while no unit is free or tasks are waiting for one.
    std::optional<permit> try_acquire() {
        if (!try_take())
            return std::nullopt;
        return std::optional<permit>(std::in_place, *this);
    }

    // An awaiter producing a permit; allocation-free when a unit is free.
    auto acquire() { return acquire_op({}); }

    template <class Rep, class Period>
    auto acquire(std::chrono::duration<Rep, Period> d) {
        return acquire_op(detail::deadline_after(d));
    }

    void release(std::size_t n = 1) {
        count_.fetch_add(n, std::memory_order_seq_cst);
        if (waiters_.pending() != 0)
            combiner_.run([this] { grant(); });
    }

    // Free units right now (waiters may be about to take them).
    std::size_t available() const { return count_.load(std::memory_order_acquire); }
};

// ---------------------------------------------------------------------------

// Manual-reset event: set() releases every current and future waiter until
// reset().
class event {
    using node = detail::waiter<void>;

    std::atomic<bool> set_;
    detail::combiner combiner_;
    detail::waiter_list<node> waiters_;

    auto park(detail::deadline_t deadline) {
        return detail::park<void>(
            combiner_, waiters_,
            [this](node& n) {
                if (!set_.load(std::memory_order_seq_cst))
                    return false;
                n.c.set_value();
                return true;
            },
            detail::make_waiter<node>(), deadline);
    }

public:
    explicit event(bool initially_set = false) : set_(initially_set) {}
    event(const event&) = delete;
    event& operator=(const event&) = delete;

    void set() {
        set_.store(true, std::memory_order_seq_cst);
        if (waiters_.pending() != 0) // everyone queued by now was waiting for this set()
            combiner_.run([this] { waiters_.take_all([](auto n) { n->c.set_value(); }); });
    }
    void reset() { set_.store(false, std::memory_order_seq_cst); }
    bool is_set() const { return set_.load(std::memory_order_acquire); }

    // An awaiter; allocation-free when already set.
    auto wait() {
        return detail::make_fast_or_park(
            std::optional<std::monostate>(), [this](auto&) { return is_set(); },
            [this](auto&) { return park({}); },
            [](bool fast, auto&, auto& parked) {
                if (!fast)
                    parked->await_resume();
            });
    }

    // true if set, false on timeout.
    template <class Rep, class Period>
    auto wait(std::chrono::duration<Rep, Period> d) {
        return detail::make_fast_or_park(
            std::optional<std::monostate>(), [this](auto&) { return is_set(); },
            [this, deadline = detail::deadline_after(d)](auto&) { return park(deadline); },
            [](bool fast, auto&, auto& parked) {
                if (fast)
                    return true;
                try {
                    parked->await_resume();
                } catch (const timeout_error&) {
                    return false;
                }
                return true;
            });
    }
};

// ---------------------------------------------------------------------------

// Multi-producer / multi-consumer channel.
//   capacity 0: rendezvous -- send() waits for a receiver
//   capacity N: send() waits only while N values are buffered
// close(): pending and future recv() drain the buffer, then get nullopt;
// pending and future send() throw channel_closed_error.
//
//   while (auto v = co_await ch.recv()) use(*v);
//
// The buffer is a lock-free ring: a send that fits and a recv that finds a
// value touch only the ring (one CAS each), so busy producers and consumers
// don't serialise on the channel. The combiner is only for tasks that park
// (buffer full or empty, and every rendezvous), and for waking them: after
// a lock-free push, a sender looks whether a receiver is parked (and the
// other way round); a parking task re-checks the ring after announcing
// itself. One of the two always sees the other.
template <class T>
class channel {
    using recv_node = detail::waiter<std::optional<T>>;
    using send_node = detail::waiter<void, std::optional<T>>;
    using ring_t = detail::value_ring<T>;

    enum class put_result { delivered, full, closed };

    std::atomic<bool> closed_{false};
    ring_t ring_;
    detail::combiner combiner_;
    // Touched only inside combiner_ (but for pending()).
    detail::waiter_list<recv_node> receivers_;
    detail::waiter_list<send_node> senders_;

    // --- inside the combiner ---

    // Parked senders' values into free space, oldest first. True if any.
    bool refill() noexcept {
        bool any = false;
        while (send_node* s = senders_.front()) {
            if (ring_.push(*s->payload) != ring_t::push_result::ok)
                break;
            senders_.pop()->c.set_value();
            any = true;
        }
        return any;
    }

    // Buffered values to parked receivers, parked senders into the space.
    void dispatch() {
        for (;;) {
            bool moved = false;
            while (!receivers_.empty()) {
                auto v = ring_.pop();
                if (!v)
                    break;
                receivers_.pop()->c.set_value(std::move(v));
                moved = true;
            }
            if (!refill() && !moved)
                return;
        }
    }

    // A receiver's attempt: the oldest value, if any.
    std::optional<T> take() {
        if (ring_.capacity() != 0)
            if (auto v = ring_.pop()) {
                refill();
                return v;
            }
        if (send_node* s = senders_.front()) { // rendezvous (or a refill not applied yet)
            std::optional<T> v(std::move(*s->payload));
            senders_.pop()->c.set_value();
            return v;
        }
        return std::nullopt;
    }

    // A sender's attempt.
    put_result put(T& v) {
        if (closed_.load(std::memory_order_seq_cst))
            return put_result::closed;
        if (ring_.capacity())
            dispatch(); // values already buffered go first
        if (!receivers_.empty()) { // so the buffer is empty
            receivers_.pop()->c.set_value(std::optional<T>(std::move(v)));
            return put_result::delivered;
        }
        switch (ring_.push(v)) {
        case ring_t::push_result::ok:
            return put_result::delivered;
        case ring_t::push_result::full:
            return put_result::full;
        default:
            return put_result::closed;
        }
    }

    // --- lock-free side ---

    // After a lock-free push / pop: wake whoever parked on the other side.
    void pushed() { // (the push's CAS was a full barrier)
        if (receivers_.pending())
            combiner_.run([this] { dispatch(); });
    }
    void popped() {
        if (senders_.pending())
            combiner_.run([this] { dispatch(); });
    }

    // Without the combiner, if no earlier sender is parked (FIFO).
    std::optional<put_result> fast_put(T& v) {
        if (ring_.capacity() == 0 || senders_.pending())
            return std::nullopt;
        switch (ring_.push(v)) {
        case ring_t::push_result::ok:
            pushed();
            return put_result::delivered;
        case ring_t::push_result::closed:
            return put_result::closed;
        default:
            return std::nullopt;
        }
    }

    // A value, or nullopt for "closed and drained"; nothing: must park. If
    // no earlier receiver is parked (FIFO).
    std::optional<std::optional<T>> fast_take() {
        if (ring_.capacity() == 0 || receivers_.pending())
            return std::nullopt;
        bool closed = ring_.closed(); // before pop(): then its "empty" is final
        if (auto v = ring_.pop()) {
            popped();
            return std::optional<std::optional<T>>(std::move(v));
        }
        if (closed)
            return std::optional<std::optional<T>>(std::optional<T>());
        return std::nullopt;
    }

    auto recv_op(detail::deadline_t deadline) {
        return detail::make_fast_or_park(
            std::optional<std::optional<T>>(),
            [this](std::optional<std::optional<T>>& got) {
                if ((got = fast_take()))
                    return true;
                if (ring_.capacity() == 0) {
                    auto attempt = [&] {
                        bool closed = ring_.closed();
                        if (auto v = take())
                            got.emplace(std::move(v));
                        else if (closed)
                            got.emplace();
                    };
                    combiner_.try_run(attempt);
                }
                return got.has_value();
            },
            [this, deadline](auto&) { return recv_park(deadline); },
            [](bool fast, std::optional<std::optional<T>>& got, auto& parked) -> std::optional<T> {
                if (fast)
                    return std::move(*got);
                return parked->await_resume();
            });
    }

    auto recv_park(detail::deadline_t deadline) {
        return detail::park<std::optional<T>>(
            combiner_, receivers_,
            [this](recv_node& n) {
                bool closed = ring_.closed(); // before take(): then "nothing" is final
                if (auto v = take()) {
                    n.c.set_value(std::move(v));
                    return true;
                }
                if (closed) {
                    n.c.set_value(std::optional<T>());
                    return true;
                }
                return false;
            },
            detail::make_waiter<recv_node>(), deadline);
    }

public:
    explicit channel(std::size_t capacity = 0) : ring_(capacity) {}
    channel(const channel&) = delete;
    channel& operator=(const channel&) = delete;

    // An awaiter; allocation-free when the value can be handed over at once.
    auto send(T v) {
        return detail::make_fast_or_park(
            std::optional<T>(std::move(v)),
            [this](std::optional<T>& v) { // true: delivered (v emptied) or closed (v kept)
                put_result r = put_result::full;
                if (auto f = fast_put(*v)) {
                    r = *f;
                } else if (ring_.capacity() == 0) {
                    auto attempt = [&] { r = put(*v); };
                    combiner_.try_run(attempt);
                }
                if (r == put_result::delivered)
                    v.reset();
                return r != put_result::full;
            },
            [this](std::optional<T>& v) {
                return detail::park<void>(
                    combiner_, senders_,
                    [this](send_node& n) {
                        switch (put(*n.payload)) {
                        case put_result::delivered:
                            n.c.set_value();
                            return true;
                        case put_result::closed:
                            n.c.set_error(std::make_exception_ptr(channel_closed_error{}));
                            return true;
                        case put_result::full:
                            break;
                        }
                        return false;
                    },
                    [&v](auto c) { return siesta::detail::cache::make_shared<send_node>(std::move(c), std::move(v)); });
            },
            [](bool fast, std::optional<T>& v, auto& parked) {
                if (!fast)
                    parked->await_resume();
                else if (v)
                    throw channel_closed_error{};
            });
    }

    // Moves from `v` only on success.
    bool try_send(T& v) {
        put_result r = put_result::closed;
        if (auto f = fast_put(v))
            r = *f;
        else
            combiner_.run_and_wait([&] { r = put(v); });
        if (r == put_result::closed)
            throw channel_closed_error{};
        return r == put_result::delivered;
    }

    // nullopt once the channel is closed and drained.
    // An awaiter; allocation-free when a value (or the close) is there.
    auto recv() { return recv_op({}); }

    // Throws timeout_error if nothing arrives within `d`.
    template <class Rep, class Period>
    auto recv(std::chrono::duration<Rep, Period> d) {
        return recv_op(detail::deadline_after(d));
    }

    std::optional<T> try_recv() {
        if (auto got = fast_take())
            return std::move(*got);
        std::optional<T> v;
        combiner_.run_and_wait([&] { v = take(); });
        return v;
    }

    void close() {
        closed_.store(true, std::memory_order_seq_cst);
        ring_.close();
        combiner_.run([this] {
            senders_.take_all([](auto s) { s->c.set_error(std::make_exception_ptr(channel_closed_error{})); });
            dispatch(); // receivers drain the buffer...
            receivers_.take_all([](auto r) { r->c.set_value(std::optional<T>()); }); // ...then get nullopt
        });
    }

    bool is_closed() const { return closed_.load(std::memory_order_acquire); }
};

static_assert(alignof(channel<int>) <= alignof(std::max_align_t) && alignof(mutex) <= alignof(std::max_align_t),
              "sync primitives must not be over-aligned: they end up in coroutine frames");

} // namespace sync
} // namespace siesta
