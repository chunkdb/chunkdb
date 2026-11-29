#pragma once

#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <limits>
#include <new>

namespace owner_artifact_allocation {
inline std::atomic<std::size_t> limit{std::numeric_limits<std::size_t>::max()};
inline std::atomic<std::size_t> calls{0U}, denied{0U};
inline std::atomic<std::size_t> outstanding{0U}, peak{0U};

struct alignas(std::max_align_t) Allocation {
    std::size_t bytes = 0U;
};

class PeakOutstanding {
  public:
    // Measurements are local to sequential test sections. Fixture allocations
    // are already live at the baseline and remain live for the measurement.
    PeakOutstanding() : baseline_(outstanding.load()) { peak.store(baseline_); }
    [[nodiscard]] std::size_t bytes() const { return peak.load() - baseline_; }

  private:
    std::size_t baseline_;
};

class Guard {
  public:
    explicit Guard(std::size_t bytes) : previous_(limit.exchange(bytes)) {}
    ~Guard() { limit.store(previous_); }
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;
  private:
    std::size_t previous_;
};
}

void* operator new(std::size_t bytes) {
    using namespace owner_artifact_allocation;
    ++calls;
    if (bytes > limit.load() || bytes > std::numeric_limits<std::size_t>::max() - sizeof(Allocation)) {
        ++denied;
        throw std::bad_alloc();
    }
    const auto payload = bytes == 0U ? 1U : bytes;
    auto* memory = std::malloc(sizeof(Allocation) + payload);
    if (!memory) throw std::bad_alloc();
    auto* allocation = ::new (memory) Allocation{bytes};
    const auto live = outstanding.fetch_add(bytes) + bytes;
    auto previous = peak.load();
    while (previous < live && !peak.compare_exchange_weak(previous, live)) {}
    return allocation + 1;
}
#if defined(__GNUC__)
__attribute__((noinline))
#endif
void operator delete(void* memory) noexcept {
    if (!memory) return;
    auto* allocation = static_cast<owner_artifact_allocation::Allocation*>(memory) - 1;
    owner_artifact_allocation::outstanding.fetch_sub(allocation->bytes);
    std::free(allocation);
}
void* operator new[](std::size_t bytes) { return ::operator new(bytes); }
void operator delete[](void* memory) noexcept { ::operator delete(memory); }
void operator delete(void* memory, std::size_t) noexcept { ::operator delete(memory); }
void operator delete[](void* memory, std::size_t) noexcept { ::operator delete(memory); }

#include "aligned_allocation_replacement.hpp"

namespace owner_artifact_allocation {
inline void CalibrateAligned() {
    {
        Guard bounded(128U);
        const auto before = denied.load();
        assert(aligned_allocation_test::Refused(1024U) && denied.load() > before);
    }
    aligned_allocation_test::Succeeds(1024U);
}
}
