#pragma once
// A per-thread cache of freed memory blocks, used for siesta's internal
// allocations (coroutine frames, suspension states, waiter nodes, shared
// state). After warm-up, a steady stream of operations reuses the same
// blocks instead of calling malloc.
//
//   * sizes are rounded up to 64-byte classes; blocks above 2 KiB bypass it
//   * at most `depth` blocks per class and `max_bytes` per thread are kept;
//     the rest go back to malloc. A block freed on another thread joins that
//     thread's cache.
//   * off under AddressSanitizer (so use-after-free is still caught) or
//     with SIESTA_NO_CACHE defined: every call goes to malloc/free

#include <cstddef>
#include <cstdlib>
#include <memory>
#include <new>
#include <utility>

#if defined(__SANITIZE_ADDRESS__)
#define SIESTA_CACHE_ASAN 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define SIESTA_CACHE_ASAN 1
#endif
#endif

namespace siesta::detail::cache {

#if defined(SIESTA_NO_CACHE) || defined(SIESTA_CACHE_ASAN)
inline constexpr bool enabled = false;
#else
inline constexpr bool enabled = true;
#endif

inline constexpr std::size_t granule = 64;
inline constexpr std::size_t classes = 32; // up to 2 KiB
inline constexpr unsigned depth = 16;
inline constexpr std::size_t max_bytes = 128 * 1024;

struct block {
    block* next;
};

// Trivially destructible, so it stays usable during thread exit; `closed`
// is set once its contents were freed (blocks freed later go to free()).
struct lists {
    block* head[classes];
    unsigned count[classes];
    std::size_t bytes;
    bool armed;  // the cleaner below is registered
    bool closed; // the thread is exiting
};

inline thread_local constinit lists local{};

struct cleaner {
    ~cleaner() {
        for (std::size_t c = 0; c < classes; ++c)
            while (block* b = local.head[c]) {
                local.head[c] = b->next;
                std::free(b);
            }
        local.closed = true;
    }
};
inline thread_local cleaner clean;

[[noreturn]] inline void out_of_memory() { throw std::bad_alloc(); }

inline void* allocate(std::size_t n) {
    if constexpr (enabled) {
        std::size_t c = (n + granule - 1) / granule; // 1-based class
        if (c != 0 && c <= classes) {
            lists& l = local;
            if (block* b = l.head[c - 1]) {
                l.head[c - 1] = b->next;
                --l.count[c - 1];
                l.bytes -= c * granule;
                return b;
            }
            n = c * granule; // so the block fits any request of its class later
        }
    }
    if (void* p = std::malloc(n == 0 ? 1 : n))
        return p;
    out_of_memory();
}

inline void deallocate(void* p, std::size_t n) noexcept {
    if constexpr (enabled) {
        std::size_t c = (n + granule - 1) / granule;
        if (c != 0 && c <= classes) {
            lists& l = local;
            if (!l.closed && l.count[c - 1] < depth && l.bytes + c * granule <= max_bytes) {
                if (!l.armed) {
                    l.armed = true;
                    (void)&clean; // registers the cleaner for this thread's exit
                }
                auto* b = static_cast<block*>(p);
                b->next = l.head[c - 1];
                l.head[c - 1] = b;
                ++l.count[c - 1];
                l.bytes += c * granule;
                return;
            }
        }
    }
    std::free(p);
}

// Mix-in: class-specific operator new/delete through the cache. The sized
// delete gets the dynamic size (virtual destructors) or the frame size
// (coroutine promises).
struct cached {
    static void* operator new(std::size_t n) { return allocate(n); }
    static void operator delete(void* p, std::size_t n) noexcept { deallocate(p, n); }
};

// A standard allocator over the cache, for std::allocate_shared.
template <class T>
struct allocator {
    using value_type = T;
    allocator() noexcept = default;
    template <class U>
    allocator(const allocator<U>&) noexcept {}
    T* allocate(std::size_t n) {
        if (n > std::size_t(-1) / sizeof(T))
            out_of_memory();
        if constexpr (alignof(T) > __STDCPP_DEFAULT_NEW_ALIGNMENT__)
            return static_cast<T*>(::operator new(n * sizeof(T), std::align_val_t(alignof(T))));
        else
            return static_cast<T*>(cache::allocate(n * sizeof(T)));
    }
    void deallocate(T* p, std::size_t n) noexcept {
        if constexpr (alignof(T) > __STDCPP_DEFAULT_NEW_ALIGNMENT__)
            ::operator delete(p, n * sizeof(T), std::align_val_t(alignof(T)));
        else
            cache::deallocate(p, n * sizeof(T));
    }
    template <class U>
    bool operator==(const allocator<U>&) const noexcept {
        return true;
    }
};

template <class T, class... A>
std::shared_ptr<T> make_shared(A&&... a) {
    return std::allocate_shared<T>(allocator<T>{}, std::forward<A>(a)...);
}

} // namespace siesta::detail::cache
