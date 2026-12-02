#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <vector>

#include "bench_statistics.hpp"
#include "chunkdb/server_bench.hpp"

namespace chunkdb::server_bench::detail {

using DeliveryClock = std::chrono::steady_clock;

class WatchFrontierLag {
  public:
    void Sample(std::uint64_t current, std::uint64_t target, DeliveryClock::time_point end) {
        if (current >= target) return;
        revisions_ = target - current;
        target_ = target;
        end_ = end;
    }
    void Advance(std::uint64_t revision, DeliveryClock::time_point received) {
        if (!target_ || revision < *target_) return;
        catch_up_s_ = std::chrono::duration<double>(received - end_).count();
        target_.reset();
    }
    [[nodiscard]] std::uint64_t revisions() const noexcept { return revisions_; }
    [[nodiscard]] double catch_up_s() const noexcept { return catch_up_s_; }

  private:
    std::uint64_t revisions_ = 0U;
    std::optional<std::uint64_t> target_{};
    DeliveryClock::time_point end_{};
    double catch_up_s_ = 0.0;
};

// Commit lag is diagnostic. Use nearest rank with 0.1 ms upper bounds
// through 100 ms, then use the highest recorded value in the overflow bin.
class CommitLagHistogram {
  public:
    void Add(double ms) {
        ++samples_;
        const auto bucket = ms <= kFineBuckets / 10.0 ? static_cast<std::size_t>(std::ceil(ms * 10.0)) : kOverflow;
        ++buckets_[bucket];
        max_ms_ = std::max(max_ms_, ms);
    }
    [[nodiscard]] std::size_t samples() const noexcept { return samples_; }
    [[nodiscard]] double Percentile(double p) const {
        if (samples_ == 0U) return 0.0;
        const auto rank = static_cast<std::size_t>(std::ceil(p / 100.0 * static_cast<double>(samples_)));
        std::size_t seen = 0U;
        for (std::size_t i = 0U; i <= kFineBuckets; ++i) {
            seen += buckets_[i];
            if (seen >= rank) return static_cast<double>(i) / 10.0;
        }
        return max_ms_;
    }

  private:
    static constexpr std::size_t kFineBuckets = 1000U;
    static constexpr std::size_t kOverflow = kFineBuckets + 1U;
    std::array<std::size_t, kOverflow + 1U> buckets_{};
    std::size_t samples_ = 0U;
    double max_ms_ = 0.0;
};

// Each writer owns disjoint request indices. One reader records receipts
// in a separate fixed-size array. Summarize runs after all threads join.
class WatchWriteAudit {
  public:
    explicit WatchWriteAudit(std::size_t requests) : writes_(requests), receipts_(requests) {}

    void Write(std::size_t request, std::uint64_t revision, DeliveryClock::time_point sent) {
        writes_[request] = {revision, sent};
    }
    void Receive(std::uint64_t request, std::uint64_t revision, DeliveryClock::time_point received) {
        if (request >= receipts_.size() || receipts_[static_cast<std::size_t>(request)].revision != 0U)
            throw std::runtime_error("unexpected or duplicate benchmark watch tag");
        receipts_[static_cast<std::size_t>(request)] = {revision, received};
    }
    [[nodiscard]] WatchWriteDelivery Summarize(std::uint64_t baseline) const {
        WatchWriteDelivery result;
        std::vector<std::uint64_t> expected;
        std::vector<double> lag_ms;
        for (std::size_t i = 0U; i < writes_.size(); ++i) {
            const auto& write = writes_[i];
            const auto& receipt = receipts_[i];
            // No-ops return the existing chunk version. Replies at or below
            // baseline are from the fill or earlier. Repeated later replies
            // refer to one mutation in this run, regardless of arrival order.
            if (write.revision <= baseline) continue;
            expected.push_back(write.revision);
            if (receipt.revision != write.revision) continue;
            ++result.matched_changes;
            if (receipt.at >= write.at)
                lag_ms.push_back(std::chrono::duration<double, std::milli>(receipt.at - write.at).count());
        }
        std::sort(expected.begin(), expected.end());
        result.expected_changes = static_cast<std::size_t>(std::unique(expected.begin(), expected.end()) - expected.begin());
        std::sort(lag_ms.begin(), lag_ms.end());
        result.send_lag_samples = lag_ms.size();
        result.send_lag_p50_ms = bench::PercentileFromSorted(lag_ms, 50.0);
        result.send_lag_p99_ms = bench::PercentileFromSorted(lag_ms, 99.0);
        return result;
    }

  private:
    struct Event {
        std::uint64_t revision = 0U;
        DeliveryClock::time_point at{};
    };
    std::vector<Event> writes_, receipts_;
};

}  // namespace chunkdb::server_bench::detail
