#include "statement_control.hpp"
#include "wait_test_hook.hpp"
#include "request_storage_timing.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/statement_mutex.hpp"

#include <utility>

namespace chunkdb {
thread_local constinit StatementControl* detail::current_statement = nullptr;
namespace {
using detail::current_statement;
thread_local ScopedDecisionHook* decision_hook = nullptr;

const char* StopMessage(StatementStopReason reason) {
    switch (reason) {
        case StatementStopReason::kCancelled: return "statement cancelled before its commit decision";
        case StatementStopReason::kKilled: return "connection killed before the statement commit decision";
        case StatementStopReason::kTimeout: return "statement deadline expired before its commit decision";
        case StatementStopReason::kNone: break;
    }
    throw std::logic_error("a stopped statement needs a stop reason");
}
}  // namespace

StatementStoppedError::StatementStoppedError(StatementStopReason reason)
    : std::runtime_error(StopMessage(reason)), reason_(reason) {}

std::optional<StatementControl::Clock::time_point> StatementControl::Deadline(
    Clock::time_point admitted, std::uint64_t timeout_ms) {
    if (timeout_ms == 0U) return std::nullopt;
    if (timeout_ms > kMaxTimeoutMs) throw std::invalid_argument("statement_timeout_ms exceeds 86400000");
    const auto interval = std::chrono::duration_cast<Clock::duration>(std::chrono::milliseconds(timeout_ms));
    if (admitted > Clock::time_point::max() - interval)
        throw std::invalid_argument("statement deadline exceeds the monotonic clock range");
    return admitted + interval;
}

StatementControl::StatementControl(Clock::time_point admitted, std::uint64_t timeout_ms, Now now)
    : deadline_(Deadline(admitted, timeout_ms)), now_(now) {
    if (now_ == nullptr) throw std::invalid_argument("a statement needs a monotonic clock");
}

bool StatementControl::ExpireLocked() {
    if (phase_ >= Phase::kDecisionEntered || reason_ != StatementStopReason::kNone ||
        !deadline_) return false;
    if (now_() < *deadline_) return false;
    reason_ = StatementStopReason::kTimeout;
    stopped_.store(true, std::memory_order_release);
    return true;
}

bool StatementControl::Start() {
    std::stop_source stop(std::nostopstate);
    bool started = false;
    {
        std::lock_guard lock(mutex_);
        if (ExpireLocked()) stop = stop_;
        if (phase_ == Phase::kQueued && reason_ == StatementStopReason::kNone) {
            phase_ = Phase::kRunning;
            started = true;
        }
    }
    stop.request_stop();
    return started;
}

bool StatementControl::Requeue() {
    std::lock_guard lock(mutex_);
    if (phase_ == Phase::kRunning) phase_ = Phase::kQueued;
    return reason_ != StatementStopReason::kNone;
}

bool StatementControl::RequestStop(StatementStopReason reason) {
    if (reason == StatementStopReason::kNone) throw std::invalid_argument("stop reason must be specified");
    std::stop_source stop(std::nostopstate);
    bool accepted = false;
    {
        std::lock_guard lock(mutex_);
        if (phase_ >= Phase::kDecisionEntered || reason_ != StatementStopReason::kNone) return false;
        const bool expired = ExpireLocked();
        if (reason == StatementStopReason::kTimeout && !expired) return false;
        if (!expired) {
            reason_ = reason;
            stopped_.store(true, std::memory_order_release);
            accepted = true;
        } else accepted = reason == StatementStopReason::kTimeout;
        stop = stop_;
    }
    stop.request_stop();
    return accepted;
}

std::optional<StatementStopReason> StatementControl::TakeQueuedStop() {
    std::stop_source stop(std::nostopstate);
    std::optional<StatementStopReason> result;
    {
        std::lock_guard lock(mutex_);
        if (ExpireLocked()) stop = stop_;
        if (phase_ == Phase::kQueued && reason_ != StatementStopReason::kNone) {
            result = reason_;
            phase_ = Phase::kComplete;
        }
    }
    stop.request_stop();
    return result;
}

void StatementControl::Check() {
    // Without a deadline only RequestStop sets a reason, and it publishes stopped_.
    if (!deadline_ && !stopped_.load(std::memory_order_acquire)) return;
    std::stop_source stop(std::nostopstate);
    StatementStopReason reason;
    {
        std::lock_guard lock(mutex_);
        if (phase_ >= Phase::kDecisionEntered) return;
        if (ExpireLocked()) stop = stop_;
        reason = reason_;
    }
    stop.request_stop();
    if (reason != StatementStopReason::kNone) throw StatementStoppedError(reason);
}

void StatementControl::EnterDecision() {
    std::stop_source stop(std::nostopstate);
    StatementStopReason reason;
    {
        std::lock_guard lock(mutex_);
        if (phase_ == Phase::kDecisionEntered) return;
        if (phase_ == Phase::kComplete) throw std::logic_error("completed statement cannot enter a decision");
        if (phase_ == Phase::kQueued) throw std::logic_error("queued statement cannot enter a decision");
        if (ExpireLocked()) stop = stop_;
        reason = reason_;
        if (reason == StatementStopReason::kNone) {
            phase_ = Phase::kDecisionEntered;
            decision_entered_ = true;
        }
    }
    stop.request_stop();
    if (reason != StatementStopReason::kNone) throw StatementStoppedError(reason);
}

std::optional<StatementStopReason> StatementControl::Complete(bool* decision_entered) {
    std::stop_source stop(std::nostopstate);
    std::optional<StatementStopReason> result;
    {
        std::lock_guard lock(mutex_);
        if (decision_entered) *decision_entered = decision_entered_;
        if (ExpireLocked()) stop = stop_;
        if (reason_ != StatementStopReason::kNone) result = reason_;
        phase_ = Phase::kComplete;
    }
    // A finished statement no longer runs, so a listing shows no progress.
    { std::lock_guard lock(progress_mutex_); progress_.reset(); }
    stop.request_stop();
    return result;
}

StatementControl::Phase StatementControl::phase() const {
    std::lock_guard lock(mutex_);
    return phase_;
}
bool StatementControl::decision_entered() const {
    std::lock_guard lock(mutex_);
    return decision_entered_;
}

std::stop_token StatementControl::StopToken() {
    std::stop_source stop(std::nostopstate);
    bool stopped;
    {
        std::lock_guard lock(mutex_);
        if (!stop_.stop_possible()) stop_ = std::stop_source{};
        stop = stop_;
        stopped = reason_ != StatementStopReason::kNone;
    }
    if (stopped) stop.request_stop();
    return stop.get_token();
}

void StatementControl::ReportProgress(const StatementProgress& progress) {
    std::lock_guard lock(progress_mutex_);
    progress_ = progress;
}
std::optional<StatementProgress> StatementControl::progress() const {
    std::lock_guard lock(progress_mutex_);
    return progress_;
}

ScopedStatementControl::ScopedStatementControl(StatementControl* current) noexcept
    : previous_(current_statement) { current_statement = current; }
ScopedStatementControl::~ScopedStatementControl() { current_statement = previous_; }
void CheckStatementCancellation() { if (current_statement) current_statement->Check(); }
void EnterStatementDecision() {
    // First, while a stop can still be accepted: a statement whose hook fails
    // is stopped or fails before the decision, never refused as too late.
    auto* const hook = decision_hook;
    if (hook != nullptr && hook->hook_) hook->hook_();
    if (current_statement) current_statement->EnterDecision();
    if (hook != nullptr) hook->entered_ = true;
}
ScopedDecisionHook::ScopedDecisionHook(std::function<void()> hook, bool& entered) noexcept
    : hook_(std::move(hook)), entered_(entered), previous_(std::exchange(decision_hook, this)) {}
ScopedDecisionHook::~ScopedDecisionHook() { decision_hook = previous_; }
void ReportStatementProgress(const StatementProgress& progress) {
    if (current_statement) current_statement->ReportProgress(progress);
}
std::stop_token StatementStopToken() {
    return current_statement ? current_statement->StopToken() : std::stop_token{};
}
void StatementMutex::lock() {
    std::unique_lock lock(mutex_);
    const auto stopped = StatementStopToken();
#ifdef CHUNKDB_FAILPOINTS
    if (locked_) WaitTestHook::Notify(WaitTestHook::Point::kStatementMutex);
#endif
    if (!changed_.wait(lock, stopped, [this] { return !locked_; })) {
        changed_.notify_all();
        CheckStatementCancellation();
    }
    try { CheckStatementCancellation(); }
    catch (const StatementStoppedError&) { changed_.notify_all(); throw; }
    locked_ = true;
}
bool StatementMutex::try_lock() {
    std::unique_lock lock(mutex_, std::try_to_lock);
    if (!lock.owns_lock() || locked_) return false;
    CheckStatementCancellation();
    locked_ = true;
    return true;
}
void StatementMutex::unlock() noexcept {
    { std::lock_guard lock(mutex_); locked_ = false; }
    changed_.notify_all();
}

RegularChunkMutex::Waiter::Waiter(RegularChunkMutex& mutex) : owner(mutex) {
    if (++owner.waiters_ == 1U) owner.state_.fetch_or(kWaiters, std::memory_order_relaxed);
}

RegularChunkMutex::Waiter::~Waiter() {
    if (--owner.waiters_ == 0U) owner.state_.fetch_and(~kWaiters, std::memory_order_relaxed);
}

RegularChunkMutex::WriterWaiter::WriterWaiter(RegularChunkMutex& mutex) : owner(mutex) {
    if (++owner.writers_ == 1U) owner.state_.fetch_or(kWaitingWriter, std::memory_order_relaxed);
    owner.NotifyLocked();
}

RegularChunkMutex::WriterWaiter::~WriterWaiter() {
    if (--owner.writers_ == 0U) {
        owner.state_.fetch_and(~kWaitingWriter, std::memory_order_relaxed);
        owner.NotifyLocked();
    }
}

void RegularChunkMutex::WakeWaiters() {
    std::lock_guard lock(mutex_);
    NotifyLocked();
}

bool RegularChunkMutex::WaitForLock(bool shared, std::optional<std::chrono::steady_clock::time_point> deadline,
    const std::stop_token& cancelled) {
    const auto stopped = [&] {
        return cancelled.stop_requested() || (deadline && std::chrono::steady_clock::now() >= *deadline);
    };
    if (stopped()) return false;
    std::unique_lock lock(mutex_);
    if (stopped()) return false;
    std::optional<WriterWaiter> writer;
    if (!shared) writer.emplace(*this);

    const auto acquire = [&] { return !stopped() && (shared ? try_lock_shared() : try_lock()); };
    if (!acquire()) {
        if (stopped()) return false;
        // The predicate rechecks ownership after registration. A release either
        // precedes registration in state_'s modification order or sees the
        // waiter bit and takes mutex_ before notifying.
        const Waiter waiter(*this);
        const bool acquired = deadline ? changed_.wait_until(lock, cancelled, *deadline, acquire)
                                       : changed_.wait(lock, cancelled, acquire);
        if (!acquired) return false;
    }
    if (stopped()) {
        // The predicate may have acquired the lock while the stop or deadline
        // won the race. Release it with the notification mutex already held.
        state_.fetch_sub(shared ? kReader : kExclusive, std::memory_order_release);
        NotifyLocked();
        return false;
    }
    return true;
}

std::unique_lock<RegularChunkMutex> LockStatementChunk(RegularChunkMutex& mutex) {
    if (!mutex.try_lock()) {
        const RequestStorageTimer wait(RequestStoragePhase::kChunkLockWait);
        if (!mutex.lock(StatementStopToken())) CheckStatementCancellation();
    }
    std::unique_lock lock(mutex, std::adopt_lock);
    CheckStatementCancellation();
    return lock;
}
std::shared_lock<RegularChunkMutex> LockStatementChunkShared(RegularChunkMutex& mutex) {
    if (!mutex.try_lock_shared()) return WaitStatementChunkShared(mutex);
    std::shared_lock lock(mutex, std::adopt_lock);
    CheckStatementCancellation();
    return lock;
}
std::shared_lock<RegularChunkMutex> WaitStatementChunkShared(RegularChunkMutex& mutex) {
    const RequestStorageTimer wait(RequestStoragePhase::kChunkLockWait);
    if (!mutex.lock_shared(StatementStopToken())) CheckStatementCancellation();
    std::shared_lock lock(mutex, std::adopt_lock);
    CheckStatementCancellation();
    return lock;
}
std::string StatementStoppedReply(StatementStopReason reason) {
    if (reason == StatementStopReason::kKilled)
        return Protocol::Error("CANCELLED", StopMessage(reason), {{"applied", "false"}, {"reason", "connection_killed"}});
    const auto code = reason == StatementStopReason::kTimeout ? "TIMEOUT" : "CANCELLED";
    return Protocol::Error(code, StopMessage(reason), {{"applied", "false"}});
}
}  // namespace chunkdb
