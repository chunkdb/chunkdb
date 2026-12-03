#pragma once

#include <optional>

#ifdef __linux__
#include <atomic>
#include <pthread.h>
#endif
#ifndef _WIN32
#include <time.h>
#endif

namespace chunkdb::server_bench::detail {

#ifndef _WIN32
inline std::optional<double> PosixCpuSeconds(clockid_t id) noexcept {
    timespec now{};
    if (clock_gettime(id, &now) != 0) return std::nullopt;
    return static_cast<double>(now.tv_sec) + static_cast<double>(now.tv_nsec) / 1e9;
}

inline std::optional<double> PosixThreadCpuSeconds() noexcept {
    return PosixCpuSeconds(CLOCK_THREAD_CPUTIME_ID);
}
#endif

// A clock registered by its owning thread can be sampled from the benchmark
// coordinator at the request boundaries, without interrupting the owner.
class ThreadCpuCounter {
  public:
    void TrackCurrent() noexcept {
#ifdef __linux__
        if (attempted_) return;
        attempted_ = true;
        clockid_t id{};
        if (pthread_getcpuclockid(pthread_self(), &id) != 0) return;
        if (const auto first = PosixCpuSeconds(id)) {
            first_ = *first;
            clock_.store(id, std::memory_order_release);
        }
#endif
    }

    [[nodiscard]] std::optional<double> Read() const noexcept {
#ifdef __linux__
        const auto id = clock_.load(std::memory_order_acquire);
        if (id != 0) return PosixCpuSeconds(id);
#endif
        return std::nullopt;
    }

    [[nodiscard]] std::optional<double> Delta(std::optional<double> start, std::optional<double> end) const noexcept {
#ifdef __linux__
        if (!end || clock_.load(std::memory_order_acquire) == 0) return std::nullopt;
        const auto first = start.value_or(first_);
        if (*end >= first) return *end - first;
#else
        (void)start;
        (void)end;
#endif
        return std::nullopt;
    }

  private:
#ifdef __linux__
    bool attempted_ = false; // Only read and written by the owner.
    double first_ = 0.0; // Published with the clock ID.
    std::atomic<clockid_t> clock_{0};
#endif
};

// A missing or regressed counter cannot describe CPU use during an interval.
template <typename Counter>
Counter CpuCounterDelta(std::optional<Counter> start, std::optional<Counter> end) {
    if (!start || !end || *end < *start) return Counter{};
    return *end - *start;
}

}  // namespace chunkdb::server_bench::detail
