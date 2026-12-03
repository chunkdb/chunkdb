#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace chunkdb::bench {

struct HeapCounters {
    std::uint64_t live_bytes = 0;
    std::uint64_t live_allocations = 0;
    std::uint64_t total_allocations = 0;
};

enum class HeapTag { kOther, kWalPath, kWalStreamPool, kWalParentCache, kCount };
inline constexpr std::array<std::string_view, static_cast<std::size_t>(HeapTag::kCount)> kHeapTagNames{
    "other", "wal_path", "wal_stream_pool", "wal_parent_cache",
};

struct HeapSnapshot {
    HeapCounters total{};
    std::array<HeapCounters, kHeapTagNames.size()> by_tag{};
};

// An allocation retains its originating tag until freed on any thread.
class HeapTagScope {
public:
    explicit HeapTagScope(HeapTag tag) noexcept;
    ~HeapTagScope();
    HeapTagScope(const HeapTagScope&) = delete;
    HeapTagScope& operator=(const HeapTagScope&) = delete;

private:
    HeapTag previous_;
};

// Record allocations originating on this thread while the scope is active.
class HeapAccountingScope {
public:
    HeapAccountingScope() noexcept;
    ~HeapAccountingScope();
    HeapAccountingScope(const HeapAccountingScope&) = delete;
    HeapAccountingScope& operator=(const HeapAccountingScope&) = delete;

private:
    bool previously_recording_ = false;
};

// Includes every recorded allocation, even when released by another thread.
[[nodiscard]] HeapSnapshot ReadHeapSnapshot() noexcept;

#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING_TESTS
void CheckHeapAccounting();
#endif

}  // namespace chunkdb::bench
