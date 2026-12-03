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
    const auto baseline = ReadHeapSnapshot();
    void* const ptr = call_new(kBytes, options...);
    const bool aligned = ptr != nullptr && reinterpret_cast<std::uintptr_t>(ptr) % alignment == 0U;
    const auto live = ReadHeapSnapshot();
    call_delete(ptr, options...);
    const auto freed = ReadHeapSnapshot();
    constexpr auto other = static_cast<std::size_t>(HeapTag::kOther);

    if (!aligned) throw std::runtime_error(std::string(name) + " returned incorrectly aligned storage");
    if (live.total.live_bytes != baseline.total.live_bytes + kBytes ||
        live.total.live_allocations != baseline.total.live_allocations + 1U ||
        live.total.total_allocations != baseline.total.total_allocations + 1U ||
        freed.total.live_bytes != baseline.total.live_bytes ||
        freed.total.live_allocations != baseline.total.live_allocations ||
        freed.total.total_allocations != live.total.total_allocations ||
        live.by_tag[other].live_bytes != baseline.by_tag[other].live_bytes + kBytes) {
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

    const HeapSnapshot baseline = ReadHeapSnapshot();
    HeapSnapshot after_allocate;
    HeapSnapshot both_live;
    bool workload_succeeded = false;
    {
        const HeapAccountingScope accounting;
        {
            const HeapTagScope tag(HeapTag::kWalPath);
            workload = allocate(kWorkloadBytes, std::nothrow);
        }
        workload_succeeded = workload != nullptr;
        after_allocate = ReadHeapSnapshot();
        start_background.count_down();
        background_allocated.wait();
        both_live = ReadHeapSnapshot();
    }
    release_background.count_down();
    background.join();
    const HeapSnapshot after_free = ReadHeapSnapshot();

    if (!workload_succeeded || !background_succeeded) {
        throw std::runtime_error("heap accounting test allocation failed");
    }
    constexpr auto wal_path = static_cast<std::size_t>(HeapTag::kWalPath);
    if (after_allocate.total.live_bytes != baseline.total.live_bytes + kWorkloadBytes ||
        after_allocate.total.live_allocations != baseline.total.live_allocations + 1U ||
        after_allocate.total.total_allocations != baseline.total.total_allocations + 1U ||
        after_allocate.by_tag[wal_path].live_bytes != baseline.by_tag[wal_path].live_bytes + kWorkloadBytes) {
        throw std::runtime_error("heap counters did not record the workload allocation");
    }
    if (both_live.total.live_bytes != after_allocate.total.live_bytes ||
        both_live.total.live_allocations != after_allocate.total.live_allocations ||
        both_live.total.total_allocations != after_allocate.total.total_allocations) {
        throw std::runtime_error("heap counters included a background allocation");
    }
    if (after_free.total.live_bytes != baseline.total.live_bytes ||
        after_free.total.live_allocations != baseline.total.live_allocations ||
        after_free.total.total_allocations != after_allocate.total.total_allocations ||
        after_free.by_tag[wal_path].live_bytes != baseline.by_tag[wal_path].live_bytes ||
        after_free.by_tag[wal_path].live_allocations != baseline.by_tag[wal_path].live_allocations ||
        after_free.by_tag[wal_path].total_allocations != after_allocate.by_tag[wal_path].total_allocations) {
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
