#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <shared_mutex>

#include "chunkdb/statement_mutex.hpp"

namespace chunkdb {
class RegularChunkMutex;
enum class StatementStopReason { kNone, kCancelled, kKilled, kTimeout };

class StatementStoppedError : public std::runtime_error {
  public:
    explicit StatementStoppedError(StatementStopReason reason);
    [[nodiscard]] StatementStopReason reason() const noexcept { return reason_; }
  private:
    StatementStopReason reason_;
};

// Decision admission and stopping use the same mutex, so a not-applied reply
// cannot replace an operation that has already entered its irreversible phase.
class StatementControl {
  public:
    using Clock = std::chrono::steady_clock;
    using Now = Clock::time_point (*)() noexcept;
    enum class Phase { kQueued, kRunning, kDecisionEntered, kComplete };
    inline static constexpr std::uint64_t kMaxTimeoutMs = 86400000U;
    StatementControl(Clock::time_point admitted, std::uint64_t timeout_ms, Now now = &Clock::now);
    bool Start();
    // The worker that started the statement gave it back before it did
    // anything, and Start follows again. True if a stop came meanwhile, which
    // TakeQueuedStop then finds.
    bool Requeue();
    bool RequestStop(StatementStopReason reason);
    std::optional<StatementStopReason> TakeQueuedStop();
    void Check();
    void EnterDecision();
    // Result admission must observe any accepted pre-decision stop.
    // decision_entered, when given, receives whether the decision was entered.
    std::optional<StatementStopReason> Complete(bool* decision_entered = nullptr);
    [[nodiscard]] Phase phase() const;
    [[nodiscard]] bool decision_entered() const;
    [[nodiscard]] std::optional<Clock::time_point> deadline() const noexcept { return deadline_; }
    // I/O can reuse its monotonic clock sample for all ordinary timers.
    [[nodiscard]] Clock::time_point DeadlineNow(Clock::time_point sampled_now) const noexcept {
        return now_ == &Clock::now ? sampled_now : now_();
    }
    [[nodiscard]] std::stop_token StopToken();
    // The statement's latest progress, for SHOW CONNECTIONS; std::nullopt
    // until it reports one and again once it completes.
    void ReportProgress(const StatementProgress& progress);
    [[nodiscard]] std::optional<StatementProgress> progress() const;
  private:
    friend struct StatementControlTestAccess;
    bool ExpireLocked();
    static std::optional<Clock::time_point> Deadline(Clock::time_point admitted, std::uint64_t timeout_ms);
    const std::optional<Clock::time_point> deadline_;
    const Now now_;
    mutable std::mutex mutex_;
    Phase phase_ = Phase::kQueued;
    StatementStopReason reason_ = StatementStopReason::kNone;
    // Set with reason_, under mutex_: Check without a deadline needs no lock
    // until a stop was requested.
    std::atomic<bool> stopped_{false};
    bool decision_entered_ = false;
    std::stop_source stop_{std::nostopstate};
    // Its own mutex, so a listing never waits for a stop or a decision.
    mutable std::mutex progress_mutex_;
    std::optional<StatementProgress> progress_;
};

// Runs `hook` on this thread each time the current statement enters its
// irreversible decision (EnterStatementDecision), just before the decision
// is entered; a hook that throws fails the statement before its change, and a
// stop requested meanwhile still stops it. `entered` is set once the
// decision is accepted, before any durable change of the statement.
class ScopedDecisionHook {
  public:
    ScopedDecisionHook(std::function<void()> hook, bool& entered) noexcept;
    ~ScopedDecisionHook();
    ScopedDecisionHook(const ScopedDecisionHook&) = delete;
    ScopedDecisionHook& operator=(const ScopedDecisionHook&) = delete;
  private:
    friend void EnterStatementDecision();
    std::function<void()> hook_;
    bool& entered_;
    ScopedDecisionHook* previous_;
};

class ScopedStatementControl {
  public:
    explicit ScopedStatementControl(StatementControl* current) noexcept;
    ~ScopedStatementControl();
    ScopedStatementControl(const ScopedStatementControl&) = delete;
    ScopedStatementControl& operator=(const ScopedStatementControl&) = delete;
  private:
    StatementControl* previous_;
};

namespace detail {
extern thread_local constinit StatementControl* current_statement;
}

void CheckStatementCancellation();
void EnterStatementDecision();
// Reports the current statement's progress; does nothing outside a statement.
void ReportStatementProgress(const StatementProgress& progress);
[[nodiscard]] std::string StatementStoppedReply(StatementStopReason reason);
[[nodiscard]] std::stop_token StatementStopToken();
[[nodiscard]] std::unique_lock<RegularChunkMutex> LockStatementChunk(RegularChunkMutex& mutex);
[[nodiscard]] std::shared_lock<RegularChunkMutex> LockStatementChunkShared(RegularChunkMutex& mutex);
// Enter the statement-aware wait after a failed try_lock_shared().
[[nodiscard]] std::shared_lock<RegularChunkMutex> WaitStatementChunkShared(RegularChunkMutex& mutex);
}  // namespace chunkdb
