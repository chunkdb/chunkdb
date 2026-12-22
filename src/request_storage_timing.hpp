#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <utility>

namespace chunkdb {

enum class RequestStoragePhase : std::size_t {
    kFileWrite, kSync, kCheckpointPublish, kClockWait, kChunkLockWait,
    kCheckpointOwnershipWait, kCheckpointPublishWait, kWalStreamWait, kWalDrain, kUnmeasured
};

// Nested operations charge their innermost phase only. The unmeasured
// interval is obtained from the statement's execution time in the report.
struct RequestStorageTiming {
    using Clock = std::chrono::steady_clock;
    static constexpr auto kPhases = static_cast<std::size_t>(RequestStoragePhase::kUnmeasured);
    std::array<Clock::duration, kPhases> elapsed{};
    Clock::time_point entered{};
    RequestStoragePhase active = RequestStoragePhase::kUnmeasured;

    RequestStoragePhase Enter(RequestStoragePhase phase, Clock::time_point now) noexcept {
        if (active != RequestStoragePhase::kUnmeasured) {
            elapsed[static_cast<std::size_t>(active)] += now - entered;
        }
        entered = now;
        return std::exchange(active, phase);
    }
};

inline thread_local RequestStorageTiming* request_storage_timing = nullptr;

class ScopedRequestStorageTiming {
  public:
    explicit ScopedRequestStorageTiming(RequestStorageTiming* timing) noexcept
        : previous_(std::exchange(request_storage_timing, timing)) {}
    ~ScopedRequestStorageTiming() { request_storage_timing = previous_; }
    ScopedRequestStorageTiming(const ScopedRequestStorageTiming&) = delete;
    ScopedRequestStorageTiming& operator=(const ScopedRequestStorageTiming&) = delete;

  private:
    RequestStorageTiming* previous_;
};

class RequestStorageTimer {
  public:
    explicit RequestStorageTimer(RequestStoragePhase phase) noexcept : timing_(request_storage_timing) {
        if (timing_) previous_ = timing_->Enter(phase, RequestStorageTiming::Clock::now());
    }
    ~RequestStorageTimer() {
        if (timing_) timing_->Enter(previous_, RequestStorageTiming::Clock::now());
    }
    RequestStorageTimer(const RequestStorageTimer&) = delete;
    RequestStorageTimer& operator=(const RequestStorageTimer&) = delete;

  private:
    RequestStorageTiming* timing_;
    RequestStoragePhase previous_ = RequestStoragePhase::kUnmeasured;
};

}  // namespace chunkdb
