#pragma once

#include <algorithm>
#include <array>
#include <atomic>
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

// Nearest rank with 0.1 ms bins through 100 ms. Beyond that, use eight
// bins per power of two so stalls cannot collapse both percentiles to max.
class CommitLagHistogram {
  public:
    void Add(double ms) {
        ++samples_;
        auto bucket = kOverflow;
        if (ms <= kFineBuckets / 10.0) bucket = static_cast<std::size_t>(std::ceil(ms * 10.0));
        else {
            int exponent = 0;
            auto fraction = std::frexp(ms / 100.0, &exponent);
            if (fraction == 0.5) { --exponent; fraction = 1.0; }
            if (exponent <= kTailPowers) {
                const auto within = static_cast<std::size_t>(std::ceil((fraction * 2.0 - 1.0) * kBinsPerPower));
                bucket = kFineBuckets + static_cast<std::size_t>(exponent - 1) * kBinsPerPower + std::max(std::size_t{1U}, within);
            }
        }
        ++buckets_[bucket];
        max_ms_ = std::max(max_ms_, ms);
    }
    [[nodiscard]] std::size_t samples() const noexcept { return samples_; }
    [[nodiscard]] double Percentile(double p) const {
        if (samples_ == 0U) return 0.0;
        const auto rank = static_cast<std::size_t>(std::ceil(p / 100.0 * static_cast<double>(samples_)));
        std::size_t seen = 0U;
        for (std::size_t i = 0U; i < kOverflow; ++i) {
            seen += buckets_[i];
            if (seen < rank) continue;
            if (i <= kFineBuckets) return static_cast<double>(i) / 10.0;
            const auto tail = i - kFineBuckets - 1U;
            return std::min(max_ms_, std::ldexp(100.0 * (1.0 + static_cast<double>(tail % kBinsPerPower + 1U) / kBinsPerPower),
                static_cast<int>(tail / kBinsPerPower)));
        }
        return max_ms_;
    }

  private:
    static constexpr std::size_t kFineBuckets = 1000U;
    static constexpr std::size_t kBinsPerPower = 8U;
    static constexpr int kTailPowers = 44;
    static constexpr std::size_t kOverflow = kFineBuckets + kTailPowers * kBinsPerPower + 1U;
    std::array<std::size_t, kOverflow + 1U> buckets_{};
    std::size_t samples_ = 0U;
    double max_ms_ = 0.0;
};

enum class WatchStage : std::size_t { kDecode, kEncode, kEncoded, kPublished, kQueued, kSent, kCount };

// One instrumented subscription on a spawned server. Revision slots are
// bounded by the request count, and each timestamp has a single producer.
class WatchStageTrace {
  public:
    explicit WatchStageTrace(std::size_t requests) : marks_(requests) {}
    void Arm(std::uint64_t baseline) noexcept { baseline_.store(baseline, std::memory_order_release); }
    void Mark(WatchStage stage, std::uint64_t revision, DeliveryClock::time_point time = DeliveryClock::now()) noexcept {
        const auto index = Index(revision);
        if (index < marks_.size()) marks_[index][static_cast<std::size_t>(stage)].store(time.time_since_epoch().count(),
            std::memory_order_relaxed);
    }
    [[nodiscard]] DeliveryClock::time_point At(WatchStage stage, std::uint64_t revision) const noexcept {
        const auto index = Index(revision);
        return DeliveryClock::time_point(DeliveryClock::duration(index < marks_.size() ?
            marks_[index][static_cast<std::size_t>(stage)].load(std::memory_order_relaxed) : 0));
    }
  private:
    using Marks = std::array<std::atomic<DeliveryClock::duration::rep>, static_cast<std::size_t>(WatchStage::kCount)>;
    [[nodiscard]] std::size_t Index(std::uint64_t revision) const noexcept {
        const auto baseline = baseline_.load(std::memory_order_acquire);
        if (revision <= baseline || revision - baseline > marks_.size()) return marks_.size();
        return static_cast<std::size_t>(revision - baseline - 1U);
    }
    std::atomic<std::uint64_t> baseline_{0U};
    std::vector<Marks> marks_;
};

// Each writer owns disjoint request indices. One reader records receipts
// in a separate fixed-size array. Summarize runs after all threads join.
class WatchWriteAudit {
  public:
    explicit WatchWriteAudit(std::size_t requests) : writes_(requests), receipts_(requests) {}

    void Write(std::size_t request, std::uint64_t revision, DeliveryClock::time_point sent,
        DeliveryClock::time_point replied = {}) {
        writes_[request] = {revision, sent, replied};
    }
    void Receive(std::uint64_t request, std::uint64_t revision, DeliveryClock::time_point received,
        DeliveryClock::time_point socket_read = {}) {
        if (request >= receipts_.size() || receipts_[static_cast<std::size_t>(request)].revision != 0U)
            throw std::runtime_error("unexpected or duplicate benchmark watch tag");
        receipts_[static_cast<std::size_t>(request)] = {revision, received, socket_read};
    }
    [[nodiscard]] WatchWriteDelivery Summarize(std::uint64_t baseline, const WatchStageTrace* trace = nullptr) const {
        WatchWriteDelivery result;
        std::vector<std::uint64_t> expected;
        std::vector<double> lag_ms;
        constexpr std::array names{"write_reply_to_decode", "decode", "encode", "encode_to_ring", "ring_to_queue",
            "queue_to_socket", "socket_to_recv", "recv_to_observed", "send_to_write_reply", "write_reply_to_observed"};
        std::array<std::vector<double>, names.size()> stages;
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
            if (!trace) continue;
            const auto mark = [&](WatchStage stage) { return trace->At(stage, write.revision); };
            const std::array points{write.boundary, mark(WatchStage::kDecode), mark(WatchStage::kEncode),
                mark(WatchStage::kEncoded), mark(WatchStage::kPublished), mark(WatchStage::kQueued),
                mark(WatchStage::kSent), receipt.boundary, receipt.at};
            for (std::size_t j = 0U; j + 1U < points.size(); ++j)
                if (points[j] != DeliveryClock::time_point{} && points[j + 1U] != DeliveryClock::time_point{})
                    stages[j].push_back(std::chrono::duration<double, std::micro>(points[j + 1U] - points[j]).count());
            if (write.boundary != DeliveryClock::time_point{}) {
                stages[points.size() - 1U].push_back(std::chrono::duration<double, std::micro>(write.boundary - write.at).count());
                stages[points.size()].push_back(std::chrono::duration<double, std::micro>(receipt.at - write.boundary).count());
            }
        }
        std::sort(expected.begin(), expected.end());
        result.expected_changes = static_cast<std::size_t>(std::unique(expected.begin(), expected.end()) - expected.begin());
        std::sort(lag_ms.begin(), lag_ms.end());
        result.send_lag_samples = lag_ms.size();
        result.send_lag_p50_ms = bench::PercentileFromSorted(lag_ms, 50.0);
        result.send_lag_p99_ms = bench::PercentileFromSorted(lag_ms, 99.0);
        if (trace) for (std::size_t i = 0U; i < stages.size(); ++i) {
            auto& samples = stages[i];
            std::sort(samples.begin(), samples.end());
            result.stages.push_back({.name = names[i], .samples = samples.size(),
                .p50_us = bench::PercentileFromSorted(samples, 50.0), .p99_us = bench::PercentileFromSorted(samples, 99.0)});
        }
        return result;
    }

  private:
    struct Event {
        std::uint64_t revision = 0U;
        DeliveryClock::time_point at{};
        DeliveryClock::time_point boundary{};
    };
    std::vector<Event> writes_, receipts_;
};

}  // namespace chunkdb::server_bench::detail
