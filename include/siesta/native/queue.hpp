#pragma once
// The queues of siesta's own runtime. All intrusive: an op is the queued
// function itself, so queueing allocates nothing.

#include <siesta/cache.hpp>

#include <atomic>
#include <cstdint>
#include <utility>

namespace siesta::detail::native::detail {

using cached = siesta::detail::cache::cached;

// --- operations --------------------------------------------------------------------------

// An intrusive queue entry. fn(op, true) runs and frees it; fn(op, false)
// frees it without running (a context destroyed with work queued).
struct op {
    std::atomic<op*> next{nullptr};
    void (*fn)(op*, bool) = nullptr;
    void run() { fn(this, true); }
    void discard() noexcept { fn(this, false); }
};

template <class F>
struct op_for final : op, cached {
    F f;
    template <class G>
    explicit op_for(G&& g) : f(std::forward<G>(g)) {
        fn = &call;
    }
    static void call(op* o, bool run) {
        auto* self = static_cast<op_for*>(o);
        if (!run) {
            delete self;
            return;
        }
        F g(std::move(self->f));
        delete self; // freed before running: g may post, and reuse the block
        g();
    }
};

// Single-threaded FIFO.
struct op_list {
    op* head = nullptr;
    op* tail = nullptr;

    bool empty() const noexcept { return !head; }
    void push(op* o) noexcept {
        o->next.store(nullptr, std::memory_order_relaxed);
        if (tail)
            tail->next.store(o, std::memory_order_relaxed);
        else
            head = o;
        tail = o;
    }
    op* pop() noexcept {
        op* o = head;
        if (o) {
            head = o->next.load(std::memory_order_relaxed);
            if (!head)
                tail = nullptr;
        }
        return o;
    }
    // Appends a chain taken from an op_stack (newest first), oldest first.
    void push_reversed(op* chain) noexcept {
        op* last = chain;
        op* first = nullptr;
        while (chain) {
            op* n = chain->next.load(std::memory_order_relaxed);
            chain->next.store(first, std::memory_order_relaxed);
            first = chain;
            chain = n;
        }
        if (!first)
            return;
        if (tail)
            tail->next.store(first, std::memory_order_relaxed);
        else
            head = first;
        tail = last;
    }
    void discard_all() noexcept {
        while (op* o = pop())
            o->discard();
    }
};

// Lock-free multi-producer stack; the consumer takes it whole.
struct op_stack {
    std::atomic<op*> top{nullptr};

    void push(op* o) noexcept {
        op* t = top.load(std::memory_order_relaxed);
        do
            o->next.store(t, std::memory_order_relaxed);
        while (!top.compare_exchange_weak(t, o, std::memory_order_seq_cst, std::memory_order_relaxed));
    }
    op* take() noexcept { return top.exchange(nullptr, std::memory_order_acquire); }
    bool empty() const noexcept { return !top.load(std::memory_order_seq_cst); }
    void discard_all() noexcept {
        op_list l;
        l.push_reversed(take());
        l.discard_all();
    }
};

// Bounded single-producer, multi-consumer FIFO: a pool worker's queue. The
// owner pushes; anyone pops or steals (claiming slots by CAS on head).
class ring {
public:
    static constexpr std::uint32_t cap = 256;

    bool push(op* o) noexcept { // owner only
        std::uint32_t t = tail_.load(std::memory_order_relaxed);
        if (t - head_.load(std::memory_order_acquire) >= cap)
            return false;
        slots_[t % cap].store(o, std::memory_order_relaxed);
        tail_.store(t + 1, std::memory_order_seq_cst);
        return true;
    }
    op* pop() noexcept {
        std::uint32_t h = head_.load(std::memory_order_acquire);
        for (;;) {
            if (h == tail_.load(std::memory_order_acquire))
                return nullptr;
            op* o = slots_[h % cap].load(std::memory_order_relaxed);
            if (head_.compare_exchange_weak(h, h + 1, std::memory_order_acq_rel, std::memory_order_acquire))
                return o;
        }
    }
    // Moves half (rounded up) of this ring into `to` -- the caller's own,
    // empty ring -- and returns one of them to run.
    op* steal_into(ring& to) noexcept {
        std::uint32_t h = head_.load(std::memory_order_acquire);
        for (;;) {
            std::uint32_t n = tail_.load(std::memory_order_acquire) - h;
            if (n == 0 || n > cap)
                return nullptr;
            std::uint32_t take = n - n / 2;
            std::uint32_t tt = to.tail_.load(std::memory_order_relaxed);
            for (std::uint32_t i = 0; i < take; ++i) // beyond to's tail: invisible until published
                to.slots_[(tt + i) % cap].store(slots_[(h + i) % cap].load(std::memory_order_relaxed),
                                                std::memory_order_relaxed);
            if (head_.compare_exchange_weak(h, h + take, std::memory_order_acq_rel, std::memory_order_acquire)) {
                op* last = to.slots_[(tt + take - 1) % cap].load(std::memory_order_relaxed);
                if (take > 1)
                    to.tail_.store(tt + take - 1, std::memory_order_seq_cst);
                return last;
            }
        }
    }
    bool empty() const noexcept {
        return tail_.load(std::memory_order_seq_cst) == head_.load(std::memory_order_seq_cst);
    }
    void discard_all() noexcept {
        while (op* o = pop())
            o->discard();
    }

private:
    alignas(64) std::atomic<std::uint32_t> head_{0};
    alignas(64) std::atomic<std::uint32_t> tail_{0};
    std::atomic<op*> slots_[cap]{};
};

// Intrusive multi-producer, single-consumer FIFO (Vyukov). pop() may
// return nullptr while a push is half done; the caller retries later.
class mpsc {
    std::atomic<op*> head_;
    op* tail_;
    op stub_;

public:
    mpsc() noexcept : head_(&stub_), tail_(&stub_) {}
    mpsc(const mpsc&) = delete;
    mpsc& operator=(const mpsc&) = delete;

    void push(op* o) noexcept {
        o->next.store(nullptr, std::memory_order_relaxed);
        op* prev = head_.exchange(o, std::memory_order_acq_rel);
        prev->next.store(o, std::memory_order_release);
    }
    op* pop() noexcept { // one consumer at a time
        op* tail = tail_;
        op* next = tail->next.load(std::memory_order_acquire);
        if (tail == &stub_) {
            if (!next)
                return nullptr;
            tail_ = next;
            tail = next;
            next = next->next.load(std::memory_order_acquire);
        }
        if (next) {
            tail_ = next;
            return tail;
        }
        if (tail != head_.load(std::memory_order_acquire))
            return nullptr;
        push(&stub_);
        next = tail->next.load(std::memory_order_acquire);
        if (next) {
            tail_ = next;
            return tail;
        }
        return nullptr;
    }
};

} // namespace siesta::detail::native::detail
