#pragma once

#include <cstdint>

namespace chunkdb::bench {

struct HeapCounters {
    std::uint64_t live_bytes = 0;
    std::uint64_t live_allocations = 0;
    std::uint64_t total_allocations = 0;
};

// Counts successful calls to this executable's replaceable global new.
[[nodiscard]] HeapCounters ReadHeapCounters() noexcept;

}  // namespace chunkdb::bench
