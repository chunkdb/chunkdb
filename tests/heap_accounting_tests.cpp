#include "heap_accounting.hpp"
#include "bench_data_dir.hpp"
#include "chunkdb/file_layout.hpp"
#include "../src/wal_path.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <latch>
#include <limits>
#include <new>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

namespace chunkdb::bench {

namespace {

std::uint64_t WalPathAllocations() {
    return ReadHeapSnapshot().by_tag[static_cast<std::size_t>(HeapTag::kWalPath)].total_allocations;
}

void CheckNativeWalPath() {
    const Geometry two_dimensions(GeometryConfig{});
    const Geometry three_dimensions(GeometryConfig{.dims = 3});
    const auto root = std::filesystem::temp_directory_path();
    const auto long_root = root / std::string(600, 'a');
    const ChunkCoord extreme{std::numeric_limits<std::int64_t>::min(), -20, 91};
    const auto with_separator = root / "";
    const ChunkCoord negative{-7, 4};
    const WalPathBuffer two(with_separator, two_dimensions, negative);
    const auto expected_two = ChunkWalPath(with_separator, two_dimensions, negative);
    if (two.name().native() != expected_two.native())
        throw std::runtime_error("native WAL path diverged for a negative coordinate");
#ifdef _WIN32
    const auto narrow_root = with_separator.string();
    if (two.name(narrow_root, with_separator.native().size()).string() != expected_two.string())
        throw std::runtime_error("native WAL path changed the pending-sync key");
#endif
    const auto expected = ChunkWalPath(long_root, three_dimensions, extreme);
    const HeapAccountingScope accounting;
    {
        const WalPathBuffer first(long_root, three_dimensions, extreme);
        const WalPathBuffer nested(long_root, three_dimensions, {9, -1, 2});
        if (first.name().path() != expected ||
            nested.name().path() != ChunkWalPath(long_root, three_dimensions, {9, -1, 2}))
            throw std::runtime_error("long or nested 3D native WAL path diverged");
    }
    const auto before = WalPathAllocations();
    const WalPathBuffer reused(long_root, three_dimensions, extreme);
    if (reused.name().path() != expected || WalPathAllocations() != before)
        throw std::runtime_error("long WAL path did not reuse overflow storage");
}

void CheckWalPathAllocations() {
    const OwnedDataDir directory(WorkspacePath(std::filesystem::temp_directory_path(), "chunkdb-wal-path"));
    ChunkStore store(StoreConfig{
        .geometry = {},
        .data_dir = directory.path(),
        .durability_mode = DurabilityMode::kFsyncWal,
        .max_loaded_chunks = 8,
        .max_open_wal_streams = 1,
    });
    const auto second = static_cast<std::int64_t>(store.geometry().config().chunk_width_blocks);
    const HeapAccountingScope accounting;
    store.SetBlockBits(0, 0, "1111000011110000");
    store.SetBlockBits(second, 0, "1111000011110000");
    const auto before_reopens = WalPathAllocations();
    const auto opens = store.WalOpenCountForTests();
    store.SetBlockBits(0, 0, "0000111100001111");
    store.SetBlockBits(second, 0, "0000111100001111");
    store.SetBlockBits(0, 0, "1111000011110000");
    if (WalPathAllocations() != before_reopens || store.WalOpenCountForTests() != opens + 3U ||
        store.ApproxLoadedChunkCount() != 2U)
        throw std::runtime_error("alternating resident WALs allocated another path or did not reopen");

    const ChunkCoord conditional_coord{0, 1};
    auto conditional = store.ReadChunkState(conditional_coord);
    conditional.payload.front() = 1U;
    conditional.presence_bitmap.front() = 1U;
    const auto before_reference = WalPathAllocations();
    const auto reference = ChunkWalPath(store.data_dir(), store.geometry(), conditional_coord);
    if (reference.empty() || WalPathAllocations() == before_reference)
        throw std::runtime_error("expected a counted owning WAL path");
    const auto before_conditional = WalPathAllocations();
    const auto result = store.WriteChunkState(conditional_coord, std::move(conditional), std::nullopt, true);
    if (!result.ok || WalPathAllocations() != before_conditional)
        throw std::runtime_error("conditional write allocated a WAL path or failed");
    auto replacement = store.ReadChunkState(conditional_coord);
    replacement.payload.front() ^= 1U;
    const auto before_replacement = WalPathAllocations();
    const auto replaced = store.WriteChunkState(conditional_coord, std::move(replacement), result.version);
    if (!replaced.ok || WalPathAllocations() != before_replacement)
        throw std::runtime_error("conditional replacement allocated a WAL path or failed");

    const ChunkCoord txn_coord{0, 2};
    auto state = store.ReadChunkState(txn_coord);
    state.payload.front() = 2U;
    state.presence_bitmap.front() = 1U;
    // This WAL already exists, but its append stream was retired at the cap.
    const ChunkCoord existing_coord{1, 0};
    auto existing = store.ReadChunkState(existing_coord);
    existing.payload.front() ^= 1U;
    auto snapshot = store.BeginTxnSnapshot(std::chrono::seconds(30));
    const auto before_txn = WalPathAllocations();
    const auto revision = store.CommitTransaction(*snapshot, {}, {
        {.coord = txn_coord, .state = std::move(state)},
        {.coord = existing_coord, .state = std::move(existing)},
    });
    if (revision == 0U || WalPathAllocations() != before_txn)
        throw std::runtime_error("transaction allocated a WAL path or failed");
}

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
    CheckNativeWalPath();
    CheckWalPathAllocations();
}

}  // namespace chunkdb::bench
