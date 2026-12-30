#pragma once

#include <atomic>
#include <cassert>
#include <cstdlib>
#include <limits>
#include <new>

namespace txn_block_allocation {
inline std::atomic<std::size_t> largest_allowed{std::numeric_limits<std::size_t>::max()};
class Guard {
  public:
    explicit Guard(std::size_t limit) : previous_(largest_allowed.exchange(limit)) {}
    ~Guard() { largest_allowed.store(previous_); }
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;
  private:
    std::size_t previous_;
};
}

#if defined(__GNUC__)
__attribute__((noinline))
#endif
void* operator new(std::size_t bytes) {
    if (bytes > txn_block_allocation::largest_allowed.load(std::memory_order_relaxed)) throw std::bad_alloc();
    void* memory = std::malloc(bytes == 0U ? 1U : bytes);
    if (!memory) throw std::bad_alloc();
    return memory;
}
#if defined(__GNUC__)
__attribute__((noinline))
#endif
void operator delete(void* memory) noexcept { std::free(memory); }
void* operator new[](std::size_t bytes) { return ::operator new(bytes); }
void operator delete[](void* memory) noexcept { ::operator delete(memory); }
void operator delete(void* memory, std::size_t) noexcept { ::operator delete(memory); }
void operator delete[](void* memory, std::size_t) noexcept { ::operator delete(memory); }
// Buffers of the standard algorithms come from these. Without a replacement they
// would be allocated elsewhere and freed here.
void* operator new(std::size_t bytes, const std::nothrow_t&) noexcept {
    try { return ::operator new(bytes); }
    catch (const std::bad_alloc&) { return nullptr; }
}
void* operator new[](std::size_t bytes, const std::nothrow_t& tag) noexcept { return ::operator new(bytes, tag); }
void operator delete(void* memory, const std::nothrow_t&) noexcept { ::operator delete(memory); }
void operator delete[](void* memory, const std::nothrow_t&) noexcept { ::operator delete(memory); }

#include "aligned_allocation_replacement.hpp"

namespace txn_block_allocation {
inline void CalibrateAligned() {
    {
        Guard bounded(128U);
        assert(aligned_allocation_test::Refused(1024U));
    }
    aligned_allocation_test::Succeeds(1024U);
}
}
