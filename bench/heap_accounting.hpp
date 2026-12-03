#pragma once

#include <cstdint>

namespace chunkdb::bench {

struct HeapCounters {
    std::uint64_t live_bytes = 0;
    std::uint64_t live_allocations = 0;
    std::uint64_t total_allocations = 0;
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
[[nodiscard]] HeapCounters ReadHeapCounters() noexcept;

#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING_TESTS
void CheckHeapAccounting();
#endif

}  // namespace chunkdb::bench
