#pragma once

#include "server_socket.hpp"

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <optional>

namespace chunkdb::server_detail {

enum class ReceiveSpinOutcome { kReady, kFallback, kYield };

struct ReceiveSpinSnapshot {
    std::uint64_t attempts = 0U;
    std::uint64_t probes = 0U;
    std::uint64_t ready = 0U;
    std::uint64_t yielded = 0U;
    std::optional<double> cpu_s{};
};

// Only the benchmark installs a counter. The CPU clock belongs to the
// calling socket owner's thread and counts both user and kernel time.
class ReceiveSpinCounter {
  public:
    using CpuClock = std::optional<double> (*)();
    explicit ReceiveSpinCounter(CpuClock clock) : clock_(clock) {}
    [[nodiscard]] std::optional<double> CpuNow() const { return clock_(); }
    void Record(ReceiveSpinOutcome outcome, std::uint64_t probes, std::optional<double> start) {
        const auto end = CpuNow();
        if (start && end && *end >= *start) {
            cpu_ns_.fetch_add(static_cast<std::uint64_t>(std::llround((*end - *start) * 1e9)),
                std::memory_order_relaxed);
            cpu_windows_.fetch_add(1U, std::memory_order_relaxed);
        }
        probes_.fetch_add(probes, std::memory_order_relaxed);
        if (outcome == ReceiveSpinOutcome::kReady) ready_.fetch_add(1U, std::memory_order_relaxed);
        if (outcome == ReceiveSpinOutcome::kYield) yielded_.fetch_add(1U, std::memory_order_relaxed);
        attempts_.fetch_add(1U, std::memory_order_relaxed);
    }

    // Called after all producers have joined.
    [[nodiscard]] ReceiveSpinSnapshot Snapshot() const {
        const auto attempts = attempts_.load(std::memory_order_relaxed);
        ReceiveSpinSnapshot out{.attempts = attempts,
            .probes = probes_.load(std::memory_order_relaxed), .ready = ready_.load(std::memory_order_relaxed),
            .yielded = yielded_.load(std::memory_order_relaxed)};
        if (cpu_windows_.load(std::memory_order_relaxed) == attempts)
            out.cpu_s = static_cast<double>(cpu_ns_.load(std::memory_order_relaxed)) / 1e9;
        return out;
    }

  private:
    const CpuClock clock_;
    std::atomic<std::uint64_t> attempts_{0U}, probes_{0U}, ready_{0U}, yielded_{0U};
    std::atomic<std::uint64_t> cpu_ns_{0U}, cpu_windows_{0U};
};

inline constexpr std::size_t kReceiveSpinWarmReads = 2U;

inline std::size_t ReceiveSpinStreak(std::size_t streak, bool arrived_in_window) noexcept {
    if (!arrived_in_window) return 0U;
    return streak < kReceiveSpinWarmReads ? streak + 1U : streak;
}

template <typename ShouldYield>
ReceiveSpinOutcome SpinForSocketRead(SocketHandle socket, std::chrono::steady_clock::time_point deadline,
    ShouldYield should_yield, ReceiveSpinCounter* counter) {
    const auto cpu_start = counter ? counter->CpuNow() : std::nullopt;
    std::uint64_t probes = 0U;
    ReceiveSpinOutcome outcome = ReceiveSpinOutcome::kFallback;
    for (;;) {
        if (should_yield()) {
            outcome = ReceiveSpinOutcome::kYield;
            break;
        }
        if (std::chrono::steady_clock::now() >= deadline) break;
#ifdef _WIN32
        WSAPOLLFD input{socket, POLLRDNORM, 0};
        const int ready = WSAPoll(&input, 1, 0);
#else
        pollfd input{socket, POLLIN, 0};
        const int ready = poll(&input, 1, 0);
#endif
        ++probes;
        if (ready > 0) {
            if (should_yield()) outcome = ReceiveSpinOutcome::kYield;
            else if (std::chrono::steady_clock::now() < deadline) outcome = ReceiveSpinOutcome::kReady;
            break;
        }
        if (ready < 0 && !IsSocketInterruptedError(CurrentSocketErrorCode())) break;
    }
    if (counter) counter->Record(outcome, probes, cpu_start);
    return outcome;
}
}  // namespace chunkdb::server_detail
