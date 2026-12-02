#include "heap_accounting.hpp"

#include <cstddef>
#include <cstdint>
#include <latch>
#include <new>
#include <stdexcept>
#include <string>
#include <thread>

namespace chunkdb::bench {

namespace {

template <typename Allocate, typename Deallocate, typename... Options>
void CheckAllocationVariant(const char* name, std::size_t alignment, Allocate allocate, Deallocate deallocate,
                            Options... options) {
    // Preserve the exact allocation and deallocation calls in optimized builds.
    const volatile Allocate call_new = allocate;
    const volatile Deallocate call_delete = deallocate;
    constexpr std::size_t kBytes = 137;
    const HeapAccountingScope accounting;
    const auto baseline = ReadHeapCounters();
    void* const ptr = call_new(kBytes, options...);
    const bool aligned = ptr != nullptr && reinterpret_cast<std::uintptr_t>(ptr) % alignment == 0U;
    const auto live = ReadHeapCounters();
    call_delete(ptr, options...);
    const auto freed = ReadHeapCounters();

    if (!aligned) throw std::runtime_error(std::string(name) + " returned incorrectly aligned storage");
    if (live.live_bytes != baseline.live_bytes + kBytes ||
        live.live_allocations != baseline.live_allocations + 1U ||
        live.total_allocations != baseline.total_allocations + 1U ||
        freed.live_bytes != baseline.live_bytes ||
        freed.live_allocations != baseline.live_allocations ||
        freed.total_allocations != live.total_allocations) {
        throw std::runtime_error(std::string(name) + " reported incorrect allocation or free counters");
    }
}

}  // namespace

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

    using NewArray = void* (*)(std::size_t);
    using DeleteArray = void (*)(void*) noexcept;
    using AlignedNew = void* (*)(std::size_t, std::align_val_t);
    using AlignedDelete = void (*)(void*, std::align_val_t) noexcept;
    constexpr std::size_t kOverAlignment = 4U * __STDCPP_DEFAULT_NEW_ALIGNMENT__;
    constexpr auto over_aligned = static_cast<std::align_val_t>(kOverAlignment);
    CheckAllocationVariant("array new/delete", __STDCPP_DEFAULT_NEW_ALIGNMENT__,
        static_cast<NewArray>(&::operator new[]), static_cast<DeleteArray>(&::operator delete[]));
    CheckAllocationVariant("over-aligned new/delete", kOverAlignment,
        static_cast<AlignedNew>(&::operator new), static_cast<AlignedDelete>(&::operator delete), over_aligned);
    CheckAllocationVariant("over-aligned array new/delete", kOverAlignment,
        static_cast<AlignedNew>(&::operator new[]), static_cast<AlignedDelete>(&::operator delete[]), over_aligned);
}

}  // namespace chunkdb::bench
