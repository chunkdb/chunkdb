#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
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
    // Only the first arrival at the outstanding frontier closes the CPU window.
    bool Advance(std::uint64_t revision, DeliveryClock::time_point received) {
        if (!target_ || revision < *target_) return false;
        catch_up_s_ = std::chrono::duration<double>(received - end_).count();
        target_.reset();
        return true;
    }
    [[nodiscard]] std::uint64_t revisions() const noexcept { return revisions_; }
    [[nodiscard]] double catch_up_s() const noexcept { return catch_up_s_; }

  private:
    std::uint64_t revisions_ = 0U;
    std::optional<std::uint64_t> target_{};
    DeliveryClock::time_point end_{};
    double catch_up_s_ = 0.0;
};

// Keep exact values within the benchmark's sample budget. External writes
// can add observations beyond that budget, so count them separately.
class CommitLagSamples {
  public:
    explicit CommitLagSamples(std::size_t limit) : limit_(limit) { lag_ms_.reserve(limit); }
    void Add(double ms) {
        ++samples_;
        if (lag_ms_.size() < limit_) lag_ms_.push_back(ms);
    }
    void Summarize(WatcherResult& result) {
        std::sort(lag_ms_.begin(), lag_ms_.end());
        result.commit_lag_samples = samples_;
        result.commit_lag_percentile_samples = lag_ms_.size();
        result.commit_lag_p50_ms = bench::PercentileFromSorted(lag_ms_, 50.0);
        result.commit_lag_p99_ms = bench::PercentileFromSorted(lag_ms_, 99.0);
    }

  private:
    std::vector<double> lag_ms_;
    std::size_t limit_;
    std::size_t samples_ = 0U;
};

enum class WatchStage : std::size_t { kDecode, kEncode, kEncoded, kPublished, kQueued, kSent, kCut,
    kWalFlushStart, kWalFlushEnd, kCheckpointStart, kCheckpointEnd, kVersionWaitStart, kVersionWaitEnd, kCount };

// One instrumented subscription on a spawned server. Revision slots are
// bounded by the request count, and each timestamp has a single producer.
class WatchStageTrace {
  public:
    explicit WatchStageTrace(std::size_t requests) : marks_(requests), cuts_(requests) {}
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
    void RecordProducerCut(std::uint64_t clock, std::uint64_t producer) noexcept {
        const auto count = cuts_recorded_.load(std::memory_order_relaxed);
        if (count == cuts_.size()) return;
        cuts_[count] = {clock, producer};
        cuts_recorded_.store(count + 1U, std::memory_order_release);
    }
    [[nodiscard]] WatchProducerCut SummarizeProducerCuts() const noexcept {
        WatchProducerCut result;
        result.samples = cuts_recorded_.load(std::memory_order_acquire);
        for (std::size_t i = 0U; i < result.samples; ++i) {
            const auto& cut = cuts_[i];
            if (cut.clock > cut.producer) ++result.limited_samples;
            if (i == 0U || cut.clock - cut.producer > result.clock_at_largest_gap - result.producer_at_largest_gap) {
                result.clock_at_largest_gap = cut.clock;
                result.producer_at_largest_gap = cut.producer;
            }
        }
        return result;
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
    struct Cut { std::uint64_t clock = 0U, producer = 0U; };
    // Only the sender appends. A report reads a fixed prefix while the sender can finish a later cut.
    std::vector<Cut> cuts_;
    std::atomic<std::size_t> cuts_recorded_{0U};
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
    [[nodiscard]] WatchWriteDelivery Summarize(std::uint64_t baseline, const WatchStageTrace* trace = nullptr,
        DeliveryClock::time_point writes_start = {}, DeliveryClock::time_point writes_end = {}) const {
        WatchWriteDelivery result;
        if (writes_end > writes_start) result.rates.emplace();
        auto last_drained = writes_end;
        std::vector<std::uint64_t> expected;
        std::vector<double> lag_ms;
        constexpr std::array names{"write_reply_to_decode", "decode", "encode", "encode_to_ring", "ring_to_queue",
            "queue_to_socket", "socket_to_recv", "recv_to_observed", "send_to_write_reply", "write_reply_to_observed",
            "write_reply_to_cut", "cut_to_decode", "wal_batch_flush", "inline_checkpoint", "version_clock_wait"};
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
            if (result.rates && receipt.at >= writes_start) {
                if (receipt.at <= writes_end) ++result.rates->changes_during_writes;
                else {
                    ++result.rates->changes_after_writes;
                    last_drained = std::max(last_drained, receipt.at);
                }
            }
            if (receipt.at >= write.at)
                lag_ms.push_back(std::chrono::duration<double, std::milli>(receipt.at - write.at).count());
            if (!trace) continue;
            const auto mark = [&](WatchStage stage) { return trace->At(stage, write.revision); };
            const std::array points{write.boundary, mark(WatchStage::kDecode), mark(WatchStage::kEncode),
                mark(WatchStage::kEncoded), mark(WatchStage::kPublished), mark(WatchStage::kQueued),
                mark(WatchStage::kSent), receipt.boundary, receipt.at};
            const auto record = [&](std::size_t index, DeliveryClock::time_point from, DeliveryClock::time_point to) {
                if (from != DeliveryClock::time_point{} && to != DeliveryClock::time_point{})
                    stages[index].push_back(std::chrono::duration<double, std::micro>(to - from).count());
            };
            for (std::size_t j = 0U; j + 1U < points.size(); ++j) record(j, points[j], points[j + 1U]);
            const auto cut = mark(WatchStage::kCut);
            record(points.size() - 1U, write.at, write.boundary);
            record(points.size(), write.boundary, receipt.at);
            record(points.size() + 1U, write.boundary, cut);
            record(points.size() + 2U, cut, points[1]);
            record(points.size() + 3U, mark(WatchStage::kWalFlushStart), mark(WatchStage::kWalFlushEnd));
            record(points.size() + 4U, mark(WatchStage::kCheckpointStart), mark(WatchStage::kCheckpointEnd));
            record(points.size() + 5U, mark(WatchStage::kVersionWaitStart), mark(WatchStage::kVersionWaitEnd));
        }
        std::sort(expected.begin(), expected.end());
        result.expected_changes = static_cast<std::size_t>(std::unique(expected.begin(), expected.end()) - expected.begin());
        std::sort(lag_ms.begin(), lag_ms.end());
        result.send_lag_samples = lag_ms.size();
        result.send_lag_p50_ms = bench::PercentileFromSorted(lag_ms, 50.0);
        result.send_lag_p99_ms = bench::PercentileFromSorted(lag_ms, 99.0);
        if (auto& rates = result.rates) {
            rates->changes_per_second_during_writes = static_cast<double>(rates->changes_during_writes) /
                std::chrono::duration<double>(writes_end - writes_start).count();
            if (last_drained > writes_end)
                rates->changes_per_second_during_drain = static_cast<double>(rates->changes_after_writes) /
                    std::chrono::duration<double>(last_drained - writes_end).count();
        }
        if (trace) result.producer_cut = trace->SummarizeProducerCuts();
        if (trace) for (std::size_t i = 0U; i < stages.size(); ++i) {
            auto& samples = stages[i];
            std::sort(samples.begin(), samples.end());
            result.stages.push_back({.name = names[i], .samples = samples.size(),
                .p50_us = bench::PercentileFromSorted(samples, 50.0), .p99_us = bench::PercentileFromSorted(samples, 99.0),
                .max_us = samples.empty() ? std::nullopt : std::optional{samples.back()}});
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
