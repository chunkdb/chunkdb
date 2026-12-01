#include "heap_accounting.hpp"

#include <cstddef>
#include <latch>
#include <new>
#include <stdexcept>
#include <thread>

namespace chunkdb::bench {

void CheckHeapAccounting() {
    constexpr std::size_t kWorkloadBytes = 137;
    constexpr std::size_t kBackgroundBytes = 251;
    // Exercise the replacement operators even in optimized builds.
    void* (*const volatile allocate)(std::size_t, const std::nothrow_t&) noexcept = &::operator new;
    void (*const volatile deallocate)(void*) noexcept = &::operator delete;

    std::latch start_background(1), background_allocated(1), release_background(1);
    void* workload = nullptr;
    bool background_succeeded = false;
    std::thread background([&] {
        start_background.wait();
        void* const other = allocate(kBackgroundBytes, std::nothrow);
        background_succeeded = other != nullptr;
        background_allocated.count_down();
        release_background.wait();
        deallocate(other);
        deallocate(workload);
    });

    const HeapCounters baseline = ReadHeapCounters();
    HeapCounters after_allocate;
    HeapCounters both_live;
    bool workload_succeeded = false;
    {
        const HeapAccountingScope accounting;
        workload = allocate(kWorkloadBytes, std::nothrow);
        workload_succeeded = workload != nullptr;
        after_allocate = ReadHeapCounters();
        start_background.count_down();
        background_allocated.wait();
        both_live = ReadHeapCounters();
    }
    release_background.count_down();
    background.join();
    const HeapCounters after_free = ReadHeapCounters();

    if (!workload_succeeded || !background_succeeded) {
        throw std::runtime_error("heap accounting test allocation failed");
    }
    if (after_allocate.live_bytes != baseline.live_bytes + kWorkloadBytes ||
        after_allocate.live_allocations != baseline.live_allocations + 1U ||
        after_allocate.total_allocations != baseline.total_allocations + 1U) {
        throw std::runtime_error("heap counters did not record the workload allocation");
    }
    if (both_live.live_bytes != after_allocate.live_bytes ||
        both_live.live_allocations != after_allocate.live_allocations ||
        both_live.total_allocations != after_allocate.total_allocations) {
        throw std::runtime_error("heap counters included a background allocation");
    }
    if (after_free.live_bytes != baseline.live_bytes ||
        after_free.live_allocations != baseline.live_allocations ||
        after_free.total_allocations != after_allocate.total_allocations) {
        throw std::runtime_error("heap counters did not retire the workload allocation on free");
    }
}

}  // namespace chunkdb::bench
