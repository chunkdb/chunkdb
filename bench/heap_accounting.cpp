#include "heap_accounting.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <limits>
#include <memory>
#include <new>
#include <utility>

namespace {

using chunkdb::bench::HeapTag;

struct Allocation {
    void* base = nullptr;
    std::size_t requested_bytes = 0;
    HeapTag tag = HeapTag::kCount;
};

// The replacement can be called before main and during static destruction.
constinit std::array<chunkdb::bench::HeapCounters, chunkdb::bench::kHeapTagNames.size()> counters_by_tag{};
constinit std::atomic_flag counters_locked{};
constinit thread_local bool record_allocations = false;
constinit thread_local HeapTag current_tag = HeapTag::kOther;

class CounterGuard {
public:
    CounterGuard() noexcept {
        // The guard covers only counter arithmetic and snapshots.
        while (counters_locked.test_and_set(std::memory_order_acquire)) {}
    }
    ~CounterGuard() { counters_locked.clear(std::memory_order_release); }
    CounterGuard(const CounterGuard&) = delete;
    CounterGuard& operator=(const CounterGuard&) = delete;
};

constexpr std::size_t kDefaultAlignment = __STDCPP_DEFAULT_NEW_ALIGNMENT__;

void* TryAllocate(std::size_t bytes, std::size_t alignment) noexcept {
    alignment = std::max(alignment, alignof(Allocation));
    const std::size_t size = std::max(bytes, std::size_t{1});
    const std::size_t overhead = sizeof(Allocation) + (alignment - 1);
    if (size > std::numeric_limits<std::size_t>::max() - overhead) return nullptr;

    void* const base = std::malloc(size + overhead);
    if (base == nullptr) return nullptr;

    // Reserve space for the header immediately before the aligned result.
    void* buffer = static_cast<Allocation*>(base) + 1;
    std::size_t space = size + overhead - sizeof(Allocation);
    void* const result = std::align(alignment, size, buffer, space);
    const auto tag = record_allocations ? current_tag : HeapTag::kCount;
    ::new (static_cast<Allocation*>(result) - 1) Allocation{base, bytes, tag};
    if (tag != HeapTag::kCount) {
        const CounterGuard guard;
        auto& counters = counters_by_tag[static_cast<std::size_t>(tag)];
        counters.live_bytes += bytes;
        ++counters.live_allocations;
        ++counters.total_allocations;
    }
    return result;
}

void* Allocate(std::size_t bytes, std::size_t alignment) {
    for (;;) {
        if (void* const result = TryAllocate(bytes, alignment)) return result;
        const std::new_handler handler = std::get_new_handler();
        if (handler == nullptr) throw std::bad_alloc();
        handler();
    }
}

void Deallocate(void* ptr) noexcept {
    if (ptr == nullptr) return;
    const auto* allocation = std::launder(static_cast<const Allocation*>(ptr) - 1);
    if (allocation->tag != HeapTag::kCount) {
        const CounterGuard guard;
        auto& counters = counters_by_tag[static_cast<std::size_t>(allocation->tag)];
        counters.live_bytes -= allocation->requested_bytes;
        --counters.live_allocations;
    }
    std::free(allocation->base);
}

}  // namespace

namespace chunkdb::bench {

HeapTagScope::HeapTagScope(HeapTag tag) noexcept
    : previous_(std::exchange(current_tag, tag)) {}

HeapTagScope::~HeapTagScope() { current_tag = previous_; }

HeapAccountingScope::HeapAccountingScope() noexcept
    : previously_recording_(std::exchange(record_allocations, true)) {}

HeapAccountingScope::~HeapAccountingScope() { record_allocations = previously_recording_; }

HeapSnapshot ReadHeapSnapshot() noexcept {
    const CounterGuard guard;
    HeapSnapshot snapshot{.by_tag = counters_by_tag};
    for (const auto& counters : snapshot.by_tag) {
        snapshot.total.live_bytes += counters.live_bytes;
        snapshot.total.live_allocations += counters.live_allocations;
        snapshot.total.total_allocations += counters.total_allocations;
    }
    return snapshot;
}

}  // namespace chunkdb::bench

void* operator new(std::size_t bytes) { return Allocate(bytes, kDefaultAlignment); }
void* operator new[](std::size_t bytes) { return Allocate(bytes, kDefaultAlignment); }
void* operator new(std::size_t bytes, std::align_val_t alignment) {
    return Allocate(bytes, static_cast<std::size_t>(alignment));
}
void* operator new[](std::size_t bytes, std::align_val_t alignment) {
    return Allocate(bytes, static_cast<std::size_t>(alignment));
}

void* operator new(std::size_t bytes, const std::nothrow_t&) noexcept {
    return TryAllocate(bytes, kDefaultAlignment);
}
void* operator new[](std::size_t bytes, const std::nothrow_t&) noexcept {
    return TryAllocate(bytes, kDefaultAlignment);
}
void* operator new(std::size_t bytes, std::align_val_t alignment, const std::nothrow_t&) noexcept {
    return TryAllocate(bytes, static_cast<std::size_t>(alignment));
}
void* operator new[](std::size_t bytes, std::align_val_t alignment, const std::nothrow_t&) noexcept {
    return TryAllocate(bytes, static_cast<std::size_t>(alignment));
}

void operator delete(void* ptr) noexcept { Deallocate(ptr); }
void operator delete[](void* ptr) noexcept { Deallocate(ptr); }
void operator delete(void* ptr, std::size_t) noexcept { Deallocate(ptr); }
void operator delete[](void* ptr, std::size_t) noexcept { Deallocate(ptr); }
void operator delete(void* ptr, std::align_val_t) noexcept { Deallocate(ptr); }
void operator delete[](void* ptr, std::align_val_t) noexcept { Deallocate(ptr); }
void operator delete(void* ptr, std::size_t, std::align_val_t) noexcept { Deallocate(ptr); }
void operator delete[](void* ptr, std::size_t, std::align_val_t) noexcept { Deallocate(ptr); }
void operator delete(void* ptr, const std::nothrow_t&) noexcept { Deallocate(ptr); }
void operator delete[](void* ptr, const std::nothrow_t&) noexcept { Deallocate(ptr); }
void operator delete(void* ptr, std::align_val_t, const std::nothrow_t&) noexcept { Deallocate(ptr); }
void operator delete[](void* ptr, std::align_val_t, const std::nothrow_t&) noexcept { Deallocate(ptr); }
