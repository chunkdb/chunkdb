#include "slot_watch.hpp"

#include <algorithm>
#include <iterator>
#include <utility>

#include "change_feed.hpp"
#include "feed_protocol.hpp"
#include "feed_slot_logging.hpp"
#include "feed_slot_partitions.hpp"
#include "feed_slots.hpp"
#include "replication_writes.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/logging.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {
bool Charge(std::atomic<std::size_t>& counter, std::size_t bytes, std::size_t limit) {
    if (bytes == 0U) return true;
    if (bytes > limit) return false;
    auto used = counter.load(std::memory_order_acquire);
    for (;;) {
        if (used > limit - bytes) return false;
        if (counter.compare_exchange_weak(used, used + bytes, std::memory_order_acq_rel)) return true;
    }
}
void RequireServing(const SlotLeadership* leadership) {
    if (leadership && !leadership->serving()) leadership->refuse();
}
}  // namespace

void FeedSlotGroup::RefreshLocked(Clock::time_point now) {
    if (invalid_ || error_) return;
    if (!dirty_ && (!next_expiry_ || now < *next_expiry_)) return;
    next_expiry_.reset();
    const auto expired = std::erase_if(members_, [&](const auto& item) {
        const auto& member = item.second;
        if (member.claim || !member.closed_at) return false;
        const auto expires = *member.closed_at + std::chrono::milliseconds(static_cast<std::int64_t>(member.timeout_ms));
        if (now >= expires) return true;
        if (!next_expiry_ || expires < *next_expiry_) next_expiry_ = expires;
        return false;
    });
    dirty_ = dirty_ || expired != 0U;
    if (dirty_) Publish(Plan());
}

FeedSlotAssignments FeedSlotGroup::Plan(std::string_view joining) const {
    FeedSlotAssignments assignments;
    std::vector<std::uint16_t> reserved;
    for (const auto& [name, member] : members_) {
        if (member.claim && member.claim->departing) continue;
        if (member.disconnected) reserved.insert(reserved.end(), member.target.begin(), member.target.end());
        else assignments.emplace(name, member.target);
    }
    if (!joining.empty()) assignments.try_emplace(std::string(joining));
    BalanceFeedSlotMembers(assignments, count_, reserved);
    return assignments;
}

void FeedSlotGroup::Publish(FeedSlotAssignments assignments) noexcept {
    for (auto& [name, target] : assignments) {
        auto& member = members_.find(name)->second;
        member.target = std::move(target);
        if (member.claim && member.claim->member_ready &&
            member.target != member.claim->partitions)
            member.claim->rebalance.store(true, std::memory_order_release);
    }
    dirty_ = false;
    changed_.notify_all();
}

bool FeedSlotGroup::Refresh(Clock::time_point now) {
    std::lock_guard lock(mutex_);
    RefreshLocked(now);
    return !members_.empty() || error_ != nullptr;
}

void FeedSlotGroup::Reserve(const std::shared_ptr<FeedSlotClaim>& claim, std::uint64_t timeout_ms,
    const std::function<void(std::string_view)>& authorize, bool unowned) {
    std::lock_guard lock(mutex_);
    const auto now = Clock::now();
    RefreshLocked(now);
    if (invalid_) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    if (error_) std::rethrow_exception(error_);
    // While the first authenticated WATCH is binding the owner, another
    // user needs takeover-level authority to fence that pending watch.
    if (unowned && authorize)
        for (const auto& item : members_)
            if (!item.second.user.empty()) authorize(item.second.user);
    if (const auto found = members_.find(claim->member); found != members_.end()) {
        auto& member = found->second;
        if (authorize) authorize(member.user);
        if (member.claim || member.disconnected) throw FeedSlotBusyError("slot member is already registered", "member_busy");
        if (member.timeout_ms != timeout_ms) throw std::invalid_argument("a rejoining member must keep its ACK TIMEOUT");
        EnterStatementDecision();
        member.claim = claim;
        return;
    }
    std::size_t used = 0U;
    for (const auto& item : members_) {
        if (item.second.claim && item.second.claim->departing) continue;
        used += item.second.disconnected ? item.second.target.size() : 1U;
    }
    if (used >= count_) throw FeedSlotBusyError("slot group has no partition for another member", "group_full");
    auto plan = Plan(claim->member);
    decltype(members_) prepared;
    auto member = prepared.extract(prepared.emplace(claim->member,
        Member{.user = claim->user, .timeout_ms = timeout_ms, .claim = claim}).first);
    // All allocations precede the decision. Publish the plan and fences
    // together while donors cannot leave or pin their previous shares.
    EnterStatementDecision();
    members_.insert(std::move(member));
    Publish(std::move(plan));
}

void FeedSlotGroup::Await(const std::shared_ptr<FeedSlotClaim>& claim) {
    std::unique_lock lock(mutex_);
    const auto ready = [&] {
        RefreshLocked(Clock::now());
        if (invalid_) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
        if (error_) std::rethrow_exception(error_);
        const auto& target = members_.find(claim->member)->second.target;
        if (target.empty()) throw std::logic_error("slot group member has no assigned partition");
        return std::none_of(members_.begin(), members_.end(), [&](const auto& item) {
            const auto& other = item.second.claim;
            return other && other != claim && other->member_ready &&
                FeedSlotPartitionsOverlap(target, other->partitions);
        });
    };
    changed_.wait(lock, ready);
    claim->partitions = members_.find(claim->member)->second.target;
    claim->member_ready = true;
}

bool FeedSlotGroup::BeginLeave(const std::shared_ptr<FeedSlotClaim>& claim) noexcept {
    std::lock_guard lock(mutex_);
    if (claim->rebalance.load(std::memory_order_acquire)) return false;
    claim->departing = true;
    return true;
}

std::vector<std::shared_ptr<FeedSlotClaim>> FeedSlotGroup::ReadyClaims() {
    std::lock_guard lock(mutex_);
    std::vector<std::shared_ptr<FeedSlotClaim>> result;
    for (const auto& item : members_) {
        const auto& claim = item.second.claim;
        if (claim && claim->member_ready && claim->valid.load(std::memory_order_acquire)) result.push_back(claim);
    }
    return result;
}

void FeedSlotGroup::Disconnect(const std::shared_ptr<FeedSlotClaim>& claim) noexcept {
    std::lock_guard lock(mutex_);
    const auto found = members_.find(claim->member);
    if (found == members_.end() || found->second.claim != claim || claim->departing ||
        claim->rebalance.load(std::memory_order_acquire)) return;
    // Pin the member's current target before a concurrent join can make a
    // plan. If a rebalance already fenced it, that plan takes precedence.
    found->second.disconnected = true;
    dirty_ = true;
}

void FeedSlotGroup::Finish(const std::shared_ptr<FeedSlotClaim>& claim, End end, Clock::time_point now) noexcept {
    std::lock_guard lock(mutex_);
    const auto found = members_.find(claim->member);
    if (found == members_.end() || found->second.claim != claim) return;
    auto& member = found->second;
    claim->valid.store(false, std::memory_order_release);
    if (end == End::kLeave || (end == End::kAbandon && !member.closed_at)) {
        members_.erase(found);
    } else {
        member.claim.reset();
        if (end != End::kAbandon) {
            member.closed_at = now;
            member.disconnected = end == End::kDisconnect;
        }
    }
    dirty_ = true;
    changed_.notify_all();
}

void FeedSlotGroup::Fail(std::exception_ptr error) noexcept {
    std::lock_guard lock(mutex_);
    if (!error_) error_ = std::move(error);
    changed_.notify_all();
}

void FeedSlotGroup::Invalidate() noexcept {
    std::lock_guard lock(mutex_);
    invalid_ = true;
    for (const auto& item : members_)
        if (const auto& claim = item.second.claim) claim->valid.store(false, std::memory_order_release);
    members_.clear();
    changed_.notify_all();
}

std::shared_ptr<SlotWatch> SlotWatch::Create(std::shared_ptr<Table> table,
    std::string name, FeedOptions options, bool takeover, std::string user,
    const std::function<void(std::string_view)>& authorize_owner, std::string peer,
    std::shared_ptr<const SlotLeadership> leadership) {
    if (options.areas.size() > kMaxFeedAreas) throw std::invalid_argument("a watch takes at most 64 areas");
    for (const auto& area : options.areas) {
        if (area.first.x > area.last.x || area.first.y > area.last.y)
            throw std::invalid_argument("feed area bounds are reversed");
        if (area.dims != table->Info().geometry.dims || (area.dims == 2U && (area.first.z != 0 || area.last.z != 0)) ||
            (area.dims == 3U && area.first.z > area.last.z))
            throw std::invalid_argument("feed area dimensionality or z bounds are invalid");
    }
    if (options.progress_interval.count() <= 0 || options.progress_interval.count() > INT32_MAX)
        throw std::invalid_argument("feed progress interval must be between 1 and 2147483647 milliseconds");
    if (options.ack_timeout_ms && *options.ack_timeout_ms == 0U)
        throw std::invalid_argument("ACK TIMEOUT must be positive");
    if (options.buffer_bytes && *options.buffer_bytes == 0U) throw std::invalid_argument("feed buffer must be positive");
    auto [slot, claim] = [&] {
        try {
            return table->ClaimFeedSlot(name, options, takeover, std::move(user), authorize_owner, std::move(peer),
                leadership.get());
        } catch (const std::exception&) {
            // The end of a term also ends what a new watch waits for.
            RequireServing(leadership.get());
            throw;
        }
    }();
    // Keep a guard until the watch takes responsibility for releasing the
    // member, including on failures before the subscription has been made.
    const auto release = [&](FeedSlotClaim* member) noexcept {
        if (const auto group = member->group.lock())
            group->Finish(claim, FeedSlotGroup::End::kAbandon, FeedSlotGroup::Clock::now());
    };
    std::unique_ptr<FeedSlotClaim, decltype(release)> guard(claim.get(), release);
    options.areas = slot.filters.areas;
    options.column_ids = slot.filters.column_ids;
    options.no_before = slot.filters.no_before; options.chunks = slot.filters.chunks;
    options.channels = slot.filters.channels;
    if (const auto& lineage = table->lineage(); options.after && lineage && !lineage->partial_restore &&
        options.after->epoch == lineage->parent_epoch && options.after->revision == lineage->fork_revision)
        options.after->epoch = table->store_id();
    auto start = slot.position;
    // Without AFTER the saved position decides; a restore or swap moved it, so
    // the consumer's state is not at it.
    const bool resync = options.after
        ? options.after->epoch != start.epoch || options.after->revision > claim->completed
        : slot.resync;
    if (options.after && !resync) start.revision = std::max(start.revision, options.after->revision);
    auto floors = FeedSlotPartitionFloors(slot, claim->partitions);
    if (options.member) options.partitions = claim->partitions;
    auto result = std::shared_ptr<SlotWatch>(new SlotWatch(std::move(table), claim, start,
        std::move(options), resync, std::move(floors), std::move(leadership)));
    (void)guard.release();
    result->acknowledged_ = slot.position.revision;
    result->written_ = slot.position.revision;
    FeedOptions live_options = result->options_;
    live_options.after.reset();
    live_options.ack_timeout_ms.reset();
    live_options.member.reset();
    live_options.areas.clear();
    live_options.channels.clear();
    live_options.column_ids.reset(); live_options.no_before = false;
    result->live_ = result->table_->SubscribeFeed(live_options, true);
    result->join_ = result->live_->position().revision;
    result->joined_ = start.revision >= result->join_;
    { std::lock_guard lock(result->claim_->owner_mutex); result->claim_->owner = result; }
    return result;
}
std::string SlotWatch::BindOwner(const std::function<void(std::string_view)>& authorize_owner, const OwnerChange& change) {
    try {
        if (!change) return table_->BindClaimedFeedSlotOwner(claim_, authorize_owner);
        if (auto owner = table_->ClaimedFeedSlotOwner(claim_, authorize_owner)) return std::move(*owner);
        change(claim_->name, claim_->user);
        // Another watch of the slot can have bound it first.
        return table_->ClaimedFeedSlotOwner(claim_, authorize_owner).value();
    }
    catch (const std::exception&) {
        // The attach was never granted: free the slot now, not when the
        // catch-up worker drops this watch.
        claim_->valid.store(false, std::memory_order_release);
        Cancel();
        throw;
    }
}
SlotWatch::SlotWatch(std::shared_ptr<Table> table, std::shared_ptr<FeedSlotClaim> claim,
    FeedPosition start, FeedOptions options, bool resync, std::vector<std::uint64_t> partition_floors,
    std::shared_ptr<const SlotLeadership> leadership)
    : table_(std::move(table)), claim_(std::move(claim)), generation_(claim_),
      member_claim_(claim_->generation.empty() ? nullptr : claim_), table_bytes_(claim_->output_bytes), pool_(claim_->excess), leadership_(std::move(leadership)), start_(start), options_(std::move(options)),
      member_generation_(claim_->generation), partition_floors_(std::move(partition_floors)),
      quota_(budget()), sent_(start.revision), acknowledged_(start.revision), written_(start.revision), resync_(resync), cursor_(start), next_progress_(std::chrono::steady_clock::now() + options_.progress_interval) {}
SlotWatch::~SlotWatch() {
    ReleaseMember();
    (void)LeaveExcessQueue();
    Release(unsent_ - excess_ + receipts_.size() * kReceiptBytes, excess_);
}
bool SlotWatch::LeaveExcessQueue() noexcept {
    if (!std::exchange(queued_, false)) return false;
    std::lock_guard lock(pool_->mutex);
    const bool head = pool_->waiters.front() == this;
    std::erase(pool_->waiters, this);
    return head;
}
void SlotWatch::Release(std::size_t shared, std::size_t excess) noexcept {
    if (shared != 0U) table_bytes_->fetch_sub(shared, std::memory_order_acq_rel);
    if (excess != 0U) pool_->bytes.fetch_sub(excess, std::memory_order_acq_rel);
}
void SlotWatch::SetQuota(std::size_t bytes) { std::lock_guard lock(mutex_); quota_ = bytes; }
std::optional<SlotWatch::Output> SlotWatch::Take(std::size_t room, bool terminal) {
    std::lock_guard lock(mutex_);
    // The I/O loop may have entered its ordinary pull before the fence.
    // Only its handoff path can take the rebalance control after the fence.
    if (member_transport_ && !terminal && Rebalancing()) return std::nullopt;
    if (output_size_ == 0U) return std::nullopt;
    const auto& front = output_[output_head_];
    if (terminal && !front.terminal) return std::nullopt;
    if (front.bytes->size() > room) return std::nullopt;
    return PopOutput();
}
std::size_t SlotWatch::TakeBatch(std::span<Output> batch, std::size_t quota) {
    std::lock_guard lock(mutex_);
    quota_ = quota;
    if (member_transport_ && Rebalancing()) return 0U;
    const auto limit = std::min(batch.size(), output_size_);
    std::size_t count = 0U;
    while (count < limit) {
        auto& output = batch[count++];
        output = PopOutput();
        const bool terminal = output.close || output.resume;
        if (terminal) break;
    }
    return count;
}
void SlotWatch::ReserveOutput(std::size_t additional) {
    const auto needed = output_size_ + additional;
    if (needed <= output_.size()) return;
    std::vector<Output> next(std::max(needed, std::min(kReadyBatch, output_.size() * 2U)));
    for (std::size_t i = 0U; i < output_size_; ++i) next[i] = std::move(output_[OutputIndex(i)]);
    output_.swap(next);
    output_head_ = 0U;
}
std::size_t SlotWatch::OutputIndex(std::size_t offset) const noexcept {
    const auto index = output_head_ + offset;
    return index < output_.size() ? index : index - output_.size();
}
void SlotWatch::PushOutput(Output&& output) noexcept {
    output_[OutputIndex(output_size_)] = std::move(output);
    ++output_size_;
}
SlotWatch::Output SlotWatch::PopOutput() noexcept {
    auto result = std::move(output_[output_head_]);
    output_head_ = OutputIndex(1U);
    --output_size_;
    bytes_ -= result.bytes->size();
    return result;
}
void SlotWatch::Sent(std::uint64_t revision) {
    SentAt(revision, options_.ack_timeout_ms ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{});
}
void SlotWatch::SentAt(std::uint64_t revision, std::chrono::steady_clock::time_point now) {
    std::lock_guard lock(mutex_);
    sent_ = std::max(sent_, revision);
    if (!options_.ack_timeout_ms) return;
    const auto receipt = std::find_if(receipts_.begin(), receipts_.end(),
        [&](const auto& item) { return item.revision == revision && !item.sent; });
    if (receipt != receipts_.end()) receipt->sent = now;
}
bool SlotWatch::ExpireAckDeadline(std::chrono::steady_clock::time_point now) {
    std::lock_guard lock(mutex_);
    if (cancelled_ || unwatch_) return false;
    return AckDeadlineExpiredLocked(now);
}
std::optional<std::chrono::steady_clock::time_point> SlotWatch::AckDeadline() const {
    using Clock = std::chrono::steady_clock;
    using Milliseconds = std::chrono::milliseconds;
    if (!options_.ack_timeout_ms) return std::nullopt;
    std::lock_guard lock(mutex_);
    if (cancelled_ || unwatch_ || takeover_ || finished_ || ack_expired_ ||
        receipts_.empty() || !receipts_.front().sent) return std::nullopt;
    constexpr auto max_ms = std::chrono::duration_cast<Milliseconds>(Clock::duration::max()).count();
    if (*options_.ack_timeout_ms > static_cast<std::uint64_t>(max_ms)) return std::nullopt;
    const auto timeout = std::chrono::ceil<Clock::duration>(Milliseconds(static_cast<Milliseconds::rep>(*options_.ack_timeout_ms)));
    const auto sent = *receipts_.front().sent;
    if (sent >= Clock::time_point::max() - timeout) return std::nullopt;
    return sent + timeout;
}
bool SlotWatch::AckDeadlineExpiredLocked(std::chrono::steady_clock::time_point now) {
    if (ack_expired_) return true;
    if (!options_.ack_timeout_ms || receipts_.empty() || !receipts_.front().sent) return false;
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - *receipts_.front().sent).count();
    if (elapsed < 0 || static_cast<std::uint64_t>(elapsed) < *options_.ack_timeout_ms) return false;
    ack_expired_ = true;  // Fence subsequent ACK validation before releasing the queue lock.
    return true;
}
void SlotWatch::ClearReceipts() noexcept {
    table_bytes_->fetch_sub(receipts_.size() * kReceiptBytes, std::memory_order_acq_rel);
    receipts_.clear();
}
void SlotWatch::Consumed(std::size_t bytes) {
    AdvanceOutput(bytes, std::nullopt);
}
void SlotWatch::AdvanceOutput(std::size_t bytes, std::optional<std::uint64_t> sent) {
    std::lock_guard lock(mutex_);
    if (bytes > unsent_) throw std::logic_error("slot output charge underflow");
    if (sent) sent_ = std::max(sent_, *sent);
    // Output is consumed in order, and excess output is its front.
    const auto excess = std::min(bytes, excess_);
    unsent_ -= bytes;
    excess_ -= excess;
    Release(bytes - excess, excess);
}
SlotWatch::AckResult SlotWatch::Ack(std::uint64_t revision, std::string_view generation) {
    std::lock_guard lock(mutex_);
    if (takeover_ || ack_expired_ || member_finishing_ || Rebalancing() || (finished_ && !cancelled_ && !unwatch_))
        return AckResult::kTerminal;
    if (finished_ || cancelled_ || unwatch_) throw std::invalid_argument("slot watch has ended");
    if (generation != member_generation_) return AckResult::kStaleGeneration;
    const auto now = std::chrono::steady_clock::now();
    if (AckDeadlineExpiredLocked(now)) return AckResult::kTerminal;
    if (revision > sent_ || revision < acknowledged_) throw std::invalid_argument("ACK decreases or exceeds the last revision sent");
    for (const auto& receipt : receipts_) {
        if (receipt.revision > revision) break;
        if (!receipt.sent) throw std::logic_error("ACK crossed an unsent mutation receipt");
    }
    acknowledged_ = revision;
    Count(SlotDeliveryMetrics::kAcks);
    // Finish resets claim_ outside mutex_; generation_ stays.
    if (const auto claim = generation_.lock()) claim->last_ack.store(now.time_since_epoch().count(), std::memory_order_release);
    while (!receipts_.empty() && receipts_.front().revision <= revision) {
        receipts_.pop_front();
        table_bytes_->fetch_sub(kReceiptBytes, std::memory_order_acq_rel);
    }
    return AckResult::kAccepted;
}
void SlotWatch::Unwatch() {
    std::lock_guard lock(mutex_);
    if (takeover_ || AckDeadlineExpiredLocked(std::chrono::steady_clock::now())) return;
    if (!member_generation_.empty()) {
        if (const auto claim = generation_.lock())
            if (const auto group = claim->group.lock(); group && !group->BeginLeave(claim)) return;
    }
    unwatch_ = true;
}
void SlotWatch::NotifySocket() noexcept {
    if (io_ready_.load(std::memory_order_acquire)) {
        if (auto notifier = notifier_.lock()) {
            notifier->WakeSlotSocket(*this);
            return;
        }
    }
    if (options_.notify) options_.notify();
}
void SlotWatch::FlushSocketWake() noexcept {
    if (std::exchange(socket_wake_pending_, false)) NotifySocket();
}
void SlotWatch::NotifyWork(WorkSignal signal) noexcept {
    if (io_ready_.load(std::memory_order_acquire)) {
        if (auto notifier = notifier_.lock()) {
            notifier->WakeSlotWork(*this, signal);
            return;
        }
    }
    if (options_.notify) options_.notify();
}
void SlotWatch::Cancel() noexcept {
    CancelAt(!member_generation_.empty() ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{});
}
void SlotWatch::CancelAt(std::chrono::steady_clock::time_point now) noexcept {
    {
        std::lock_guard lock(mutex_);
        if (cancelled_ || (finished_ && member_generation_.empty())) return;
        if (!member_generation_.empty()) {
            disconnected_at_ = now;
            if ((active_ || member_reply_sent_) && !unwatch_ && !finished_ && !AckDeadlineExpiredLocked(now)) {
                if (const auto claim = generation_.lock())
                    if (const auto group = claim->group.lock()) group->Disconnect(claim);
            }
        }
        cancelled_ = true;
    }
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kAfterSlotCancel, 0U);
    NotifyWork();
    NotifySocket();
}
void SlotWatch::MarkTakeoverReady() noexcept {
    takeover_ready_.store(true, std::memory_order_release);
}
void SlotWatch::MemberReplySent() {
    std::lock_guard lock(mutex_);
    member_reply_sent_ = true;
}
bool SlotWatch::Activate() {
    std::lock_guard lock(mutex_);
    io_ready_.store(true, std::memory_order_release);
    return !std::exchange(active_, true);
}
void SlotWatch::RequestTakeoverAndWait() {
    std::unique_lock lock(mutex_);
    takeover_ = true; // Serialize with ACK validation; acknowledged_ is now frozen.
    lock.unlock();
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kAfterTakeoverFence, 0U);
    NotifyWork();
    NotifySocket();
    lock.lock();
    closed_cv_.wait(lock, [&] { return finished_ && socket_closed_; });
    if (takeover_error_) std::rethrow_exception(takeover_error_);
}
bool SlotWatch::ReleaseConnectionForReturn() {
    if (auto generation = generation_.lock()) {
        // Serialize ordinary UNWATCH ownership release with reservation of a
        // takeover. A pending handoff must close this socket, never return it.
        std::lock_guard lock(generation->owner_mutex);
        if (generation->takeover_pending.load(std::memory_order_acquire)) return false;
        takeover_ready_.store(false, std::memory_order_release);
    } else takeover_ready_.store(false, std::memory_order_release);
    io_ready_.store(false, std::memory_order_release);
    ReleaseMember();
    return true;
}
bool SlotWatch::TakingOver() const { std::lock_guard lock(mutex_); return takeover_; }
bool SlotWatch::Rebalancing() const {
    return member_claim_ && member_claim_->rebalance.load(std::memory_order_acquire);
}
void SlotWatch::ReleaseMember() noexcept {
    if (member_generation_.empty()) return;
    const auto claim = generation_.lock();
    const auto group = claim ? claim->group.lock() : nullptr;
    if (!group) return;
    FeedSlotGroup::End end;
    std::optional<std::chrono::steady_clock::time_point> disconnected;
    {
        std::lock_guard lock(mutex_);
        end = member_end_;
        disconnected = disconnected_at_;
    }
    const auto now = end == FeedSlotGroup::End::kDisconnect && disconnected ? *disconnected : FeedSlotGroup::Clock::now();
    group->Finish(claim, end, now);
    if (options_.notify) options_.notify();
}
void SlotWatch::SocketClosed() noexcept {
    bool finished;
    { std::lock_guard lock(mutex_); socket_closed_ = true; finished = finished_; }
    if (finished) ReleaseMember();
    closed_cv_.notify_all();
}
bool SlotWatch::Finished() const { std::lock_guard lock(mutex_); return finished_; }
bool SlotWatch::AckTimedOut() const { std::lock_guard lock(mutex_); return finished_ && ack_expired_; }
void SlotWatch::Finish(std::optional<Output> control, FeedSlotGroup::End end) {
    // Reserve the terminal frame's place while cancellation can still use
    // the claim. Only this worker can grow the queue during teardown.
    if (control) {
        if (auto* hook = hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kBeforeSlotTerminalAllocation, 0U);
        control->terminal = true;
        std::lock_guard lock(mutex_);
        ReserveOutput(1U);
    }
    if (end == FeedSlotGroup::End::kLeave && claim_)
        if (const auto group = claim_->group.lock()) (void)group->BeginLeave(claim_);
    // Archive/subscription destruction can enter table control; never do it
    // on the socket thread or while holding its queue lock.
    pending_.reset();
    projected_ = false;
    merge_.Clear();
    merged_.reset();
    prepared_.reset();
    (void)LeaveExcessQueue();  // The credit wake also serves the next waiter.
    archive_.reset();
    archive_continuation_.reset();
    archive_open_.reset();
    archive_pass_.reset();
    archive_history_.reset();
    if (live_) {
        if (const auto notifier = notifier_.lock()) {
            retirement_.front().table = table_;
            retirement_.front().subscription = std::move(live_);
            notifier->RetireSlotFeed(retirement_);
        } else live_.reset();
    }
    claim_.reset();
    bool release_member;
    {
        std::lock_guard lock(mutex_);
        if (cancelled_ || ack_expired_ || takeover_ || Rebalancing()) {
            // Untaken output is the back of the unsent output.
            const auto taken = unsent_ - bytes_;
            const auto excess = excess_ > taken ? excess_ - taken : 0U;
            unsent_ -= bytes_;
            excess_ -= excess;
            Release(bytes_ - excess, excess);
            for (std::size_t i = 0U; i < output_size_; ++i) output_[OutputIndex(i)] = {};
            output_head_ = output_size_ = bytes_ = 0U;
        }
        if (!cancelled_ && !takeover_ && control) {
            const auto size = control->bytes->size();
            bytes_ += size;
            unsent_ += size;
            table_bytes_->fetch_add(size, std::memory_order_acq_rel);
            PushOutput(std::move(*control));
        }
        ClearReceipts();
        if (!member_generation_.empty() && ack_expired_) end = FeedSlotGroup::End::kLeave;
        member_end_ = end;
        finished_ = true;
        release_member = !member_transport_ || socket_closed_;
    }
    if (release_member) ReleaseMember();
    closed_cv_.notify_all();
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kAfterSlotFinish, 0U);
    NotifyWork(WorkSignal::kCredit);
    NotifySocket();
}
void SlotWatch::StageAck(bool wait) {
    std::uint64_t acknowledged;
    { std::lock_guard lock(mutex_); acknowledged = acknowledged_; }
    if (acknowledged <= std::max(written_, staged_)) return;
    const FeedPosition position{start_.epoch, acknowledged};
    if (wait) table_->StageClaimedFeedSlotAck(claim_, position);
    else if (!table_->TryStageClaimedFeedSlotAck(claim_, position)) {
        Count(SlotDeliveryMetrics::kAckStageDeferred);
        return;
    }
    staged_ = acknowledged;
}
void SlotWatch::RequireLeadership() const { RequireServing(leadership_.get()); }
bool SlotWatch::FlushAck() {
    FlushSocketWake();
    std::uint64_t acknowledged;
    { std::lock_guard lock(mutex_); acknowledged = acknowledged_; }
    const bool member_handoff = !member_generation_.empty();
    const FeedPosition position{start_.epoch, acknowledged};
    if (leadership_) {
        // The next entry of the group has it. Its application wakes this worker,
        // and the end of the term ends the watch.
        table_->StageClaimedFeedSlotAck(claim_, position);
        written_ = table_->ReadClaimedFeedSlotStatus(claim_).position.revision;
        return acknowledged <= written_;
    }
    if (!member_handoff) table_->StageClaimedFeedSlotAck(claim_, position);
    if (table_->ReadClaimedFeedSlotStatus(claim_).durable_watermark < acknowledged)
        table_->SyncClaimedFeedSlot(claim_);
    if (member_handoff) table_->PersistClaimedMemberAck(claim_, position, written_);
    else table_->FlushClaimedFeedSlotAcks(claim_, true);
    written_ = table_->ReadClaimedFeedSlotStatus(claim_).position.revision;
    return acknowledged <= written_;
}

void SlotWatch::Build(Prepared& prepared) const {
    const auto& original = prepared.original;
    const bool mutation = original->kind == FeedEntry::Kind::kChange || original->kind == FeedEntry::Kind::kChunks;
    std::vector<Column> columns;
    if (original->kind == FeedEntry::Kind::kSchema && options_.column_ids) columns = original->columns;
    else if (mutation && (options_.column_ids || prepared.schema != original->schema_version))
        columns = table_->geometry().LayoutAt(original->schema_version).schema().columns;
    if (prepared.filtered && mutation) {
        // The archive reader or CHUNKS projection already selected the items.
        const bool kept = FeedEntryKept(*original, !options_.areas.empty(), !original->messages.empty());
        prepared.entry = kept ? original : nullptr;
    } else {
        const auto selected = mutation ? PartitionFeedEntry(original, partition_floors_, options_.chunks) : original;
        if (!selected) prepared.entry.reset();
        else if (options_.chunks && mutation)
            prepared.entry = ChunkFeedEntry(selected, table_->geometry(), options_.areas, options_.column_ids);
        else prepared.entry = FilterFeedEntry(selected, options_.areas, options_.column_ids, options_.no_before, columns);
    }
    prepared.built = true;
    const auto& entry = prepared.entry;
    prepared.send = entry != nullptr;
    if (!entry) return;
    prepared.kind = entry->kind;
    prepared.schema_version = entry->schema_version;
    const bool data = entry->kind == FeedEntry::Kind::kChange || entry->kind == FeedEntry::Kind::kChunks;
    if (data && prepared.schema != entry->schema_version) {
        FeedEntry metadata;
        metadata.kind = FeedEntry::Kind::kSchema;
        metadata.position = entry->position;
        metadata.schema_version = entry->schema_version;
        metadata.columns = columns;
        const auto geometry = table_->geometry();
        metadata.dims = geometry.dims();
        if (geometry.has_chunk_column_history())
            metadata.chunk_columns = geometry.ChunkColumnsLayoutAt(entry->schema_version).schema().columns;
        auto projected = FilterFeedEntry(std::make_shared<const FeedEntry>(std::move(metadata)), {}, options_.column_ids, false, columns);
        prepared.next.push_back(Output{projected->protocol_frame ? projected->protocol_frame : std::make_shared<const std::string>(EncodeFeedEntry(*projected))});
    }
    auto frame = entry->protocol_frame ? entry->protocol_frame : std::make_shared<const std::string>(EncodeFeedEntry(*entry));
    const bool eligible = data || entry->kind == FeedEntry::Kind::kProgress;
    prepared.next.push_back({std::move(frame), eligible ? std::optional<std::uint64_t>(entry->position.revision) : std::nullopt});
    prepared.size = 0U;
    for (const auto& output : prepared.next) prepared.size += output.bytes->size();
    if (options_.ack_timeout_ms && data) prepared.receipt.push_back({entry->position.revision, {}});
    prepared.receipt_bytes = prepared.receipt.size() * kReceiptBytes;
}
SlotWatch::Admission SlotWatch::Admit(Prepared& prepared, bool& left_head, bool& wake_socket) {
    std::lock_guard lock(mutex_);
    if (cancelled_ || unwatch_ || ack_expired_ || takeover_) return Admission::kWait;
    const auto size = prepared.size, receipt_bytes = prepared.receipt_bytes;
    const auto table_budget = budget();
    if (receipt_bytes > table_budget || size > table_budget - receipt_bytes)
        throw std::length_error("slot change exceeds the table feed buffer");
    // A watch waiting for anything but its pool turn gives up its place in
    // the queue, and joins at the back when it needs the pool again.
    const auto charge = size + receipt_bytes;
    const bool excess = charge > quota_;
    // Changes and schema frames queue; progress and resync frames never do.
    const bool queues = prepared.kind != FeedEntry::Kind::kProgress && prepared.kind != FeedEntry::Kind::kResync;
    const auto wait_elsewhere = [&] {
        if (LeaveExcessQueue()) left_head = true;
        if (excess && queues) prepared.Drop(); // Only the head keeps a frame above the share built.
        return Admission::kWait;
    };
    const auto wait_for_table_credit = [&] {
        CountWait(SlotDeliveryMetrics::kTableCreditWaits, SlotDeliveryMetrics::kCreditWaitNs);
        waiting_table_credit_ = true;
        return wait_elsewhere();
    };
    const auto wait_for_watch_credit = [&] {
        CountWait(SlotDeliveryMetrics::kWatchCreditWaits, SlotDeliveryMetrics::kCreditWaitNs);
        return wait_elsewhere();
    };
    // Unacknowledged receipts stay within the share; the first one always fits.
    const auto held = receipts_.size() * kReceiptBytes;
    if (held != 0U && (held > quota_ || receipt_bytes > quota_ - held)) return wait_for_watch_credit();
    if (!excess) {
        if (held > quota_ - charge || unsent_ > quota_ - charge - held) return wait_for_watch_credit();
        if (!prepared.built) return Admission::kBuild;
        ReserveOutput(prepared.next.size());
        if (!Charge(*table_bytes_, charge, table_budget)) return wait_for_table_credit();
    } else if (!queues) {
        // Progress and resync frames are a few bytes and are rebuilt for each
        // attempt, so they never queue: they use the pool whenever this watch
        // has no unsent output and the pool has room.
        if (unsent_ != 0U) {
            CountWait(SlotDeliveryMetrics::kWatchCreditWaits, SlotDeliveryMetrics::kCreditWaitNs);
            return Admission::kWait;
        }
        ReserveOutput(prepared.next.size());
        if (!Charge(pool_->bytes, size, table_budget)) return wait_for_table_credit();
        excess_ = size;
        for (auto& output : prepared.next) output.excess = true;
    } else {
        // A change or schema frame larger than the share waits until this
        // watch has no unsent output, then for its turn in the table's pool
        // queue. Only the head keeps its built form, so the waiting frames
        // held outside the counters are at most one per table.
        if (unsent_ != 0U) {
            CountWait(SlotDeliveryMetrics::kWatchCreditWaits, SlotDeliveryMetrics::kCreditWaitNs);
            prepared.Drop();
            return Admission::kWait;
        }
        std::lock_guard pool_lock(pool_->mutex);
        auto& waiters = pool_->waiters;
        if (!queued_) { waiters.push_back(this); queued_ = true; }
        if (waiters.front() != this) {
            CountWait(SlotDeliveryMetrics::kPoolWaits, SlotDeliveryMetrics::kCreditWaitNs);
            waiting_pool_turn_ = true;
            prepared.Drop();
            return Admission::kWait;
        }
        if (size > table_budget - std::min(table_budget, pool_->bytes.load(std::memory_order_acquire))) {
            CountWait(SlotDeliveryMetrics::kTableCreditWaits, SlotDeliveryMetrics::kCreditWaitNs);
            waiting_table_credit_ = true;
            return Admission::kWait;
        }
        if (!prepared.built) return Admission::kBuild;
        ReserveOutput(prepared.next.size());
        // Only the catch-up worker charges, so no admission saw a refund.
        if (!Charge(pool_->bytes, size, table_budget)) return Admission::kWait;
        if (!Charge(*table_bytes_, receipt_bytes, table_budget)) {
            // It waits for table room, not its turn: leave like any other such wait.
            Release(0U, size);
            waiters.pop_front(); queued_ = false; left_head = true;
            prepared.Drop();
            CountWait(SlotDeliveryMetrics::kTableCreditWaits, SlotDeliveryMetrics::kCreditWaitNs);
            waiting_table_credit_ = true;
            return Admission::kWait;
        }
        waiters.pop_front(); queued_ = false;
        left_head = true;
        excess_ = size;
        for (auto& output : prepared.next) output.excess = true;
    }
    receipts_.splice(receipts_.end(), prepared.receipt);
    wake_socket = output_size_ == 0U;
    for (auto& output : prepared.next) PushOutput(std::move(output));
    bytes_ += size;
    unsent_ += size;
    return Admission::kAdmitted;
}
bool SlotWatch::Publish(const std::shared_ptr<const FeedEntry>& original, bool filtered) {
    {
        std::lock_guard lock(mutex_);
        const auto limit = batching_ ? kDeliveryBatch : 1U;
        if (output_size_ >= limit) {
            CountWait(SlotDeliveryMetrics::kQueueFull, SlotDeliveryMetrics::kCreditWaitNs);
            return false;
        }
    }
    if (!prepared_ || prepared_->original != original || prepared_->schema != schema_ || prepared_->filtered != filtered) {
        // A different entry gives up this watch's place in the pool queue.
        if (LeaveExcessQueue()) NotifyWork(WorkSignal::kPoolTurn);
        prepared_.emplace();
        prepared_->original = original;
        prepared_->schema = schema_;
        prepared_->filtered = filtered;
        Build(*prepared_);
    }
    if (!prepared_->send) { prepared_.reset(); return true; }
    bool wake_socket = false;
    for (;;) {
        bool left_head = false;
        const auto admission = Admit(*prepared_, left_head, wake_socket);
        if (left_head) NotifyWork(WorkSignal::kPoolTurn); // The next waiter may proceed.
        if (admission == Admission::kAdmitted) break;
        if (admission == Admission::kWait) return false;
        Build(*prepared_);
    }
    // A frame that fits the share after all leaves the queue; success wakes the next waiter.
    if (queued_ && LeaveExcessQueue()) NotifyWork(WorkSignal::kPoolTurn);
    const auto kind = prepared_->kind;
    const auto schema_version = prepared_->schema_version;
    const auto size = prepared_->size;
    Count(SlotDeliveryMetrics::kAdmissions);
    prepared_.reset();
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kAfterAdmission, size);
    if (kind == FeedEntry::Kind::kProgress)
        if (auto* hook = hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterProgressAdmission, size);
    if (kind == FeedEntry::Kind::kChange || kind == FeedEntry::Kind::kChunks || kind == FeedEntry::Kind::kSchema) schema_ = schema_version;
    if (kind == FeedEntry::Kind::kChange || kind == FeedEntry::Kind::kChunks || kind == FeedEntry::Kind::kProgress)
        next_progress_ = std::chrono::steady_clock::now() + options_.progress_interval;
    if (wake_socket) {
        if (batching_ && member_generation_.empty() && !options_.ack_timeout_ms) socket_wake_pending_ = true;
        else NotifySocket();
    }
    return true;
}
bool SlotWatch::Progress(std::uint64_t durable_watermark) {
    // The cursor has passed the merged pushes; no progress before their frame.
    if (Merging()) return FlushMerge();
    const auto now = std::chrono::steady_clock::now();
    if (now < next_progress_) {
        if (measured_wait_ == SlotDeliveryMetrics::kIdleNs)
            CountWait(SlotDeliveryMetrics::kProgressWaits, SlotDeliveryMetrics::kProgressWaitNs);
        progress_wait_ = next_progress_;
        return false;
    }
    next_progress_ = now + options_.progress_interval;
    auto position = cursor_;
    if (joined_ && live_ && !pending_) {
        const auto live_position = live_->Progress();
        if (!live_position) { progress_wait_ = next_progress_; return false; }
        position.revision = std::max(position.revision, live_position->revision);
    }
    position.revision = std::min(position.revision, durable_watermark);
    auto entry = std::make_shared<FeedEntry>();
    entry->kind = FeedEntry::Kind::kProgress;
    entry->position = position;
    return Publish(entry);
}
void SlotWatch::ArchiveOpen::Read() {
    const auto opening = std::chrono::steady_clock::now();
    after.revision = requested_revision.load(std::memory_order_acquire);
    try {
        reader.emplace(table->ReadFeedArchiveForSlot(name, after));
        reader->ContinueFrom(std::move(continuation), table->slot_continuation_bytes_, budget);
    } catch (const std::exception&) { error = std::current_exception(); }
    continuation.reset();
    elapsed = std::chrono::steady_clock::now() - opening;
    ready.store(true, std::memory_order_release);
}
bool SlotWatch::OpenArchive() {
    if (!archive_open_) {
        StartArchive(archive_open_, claim_->name, cursor_, std::move(archive_continuation_));
    }
    if (!archive_open_->ready.load(std::memory_order_acquire)) {
        CountWait(SlotDeliveryMetrics::kDiscoveryWaits, SlotDeliveryMetrics::kDiscoveryWaitNs);
        return false;
    }
    auto opened = std::move(archive_open_);
    if (!claim_->valid.load(std::memory_order_acquire)) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    if (opened->error) std::rethrow_exception(opened->error);
    archive_ = std::move(opened->reader);
    ArchiveAdopted(*opened, *archive_);
    if (Filtered())
        archive_->Filter({options_.areas, options_.column_ids, options_.no_before, options_.chunks, options_.channels}, partition_floors_);
    return true;
}
void SlotWatch::StartArchive(std::shared_ptr<ArchiveOpen>& request, std::string name, FeedPosition after,
    std::shared_ptr<FeedArchiveReader::Continuation> continuation) {
    // The open must be able to finish without holding any watch claim.
    request = std::make_shared<ArchiveOpen>(table_, std::move(name), after, std::move(continuation),
        std::min(budget(), live_->buffer_bytes()));
    if (const auto notifier = notifier_.lock()) notifier->QueueSlotArchive(*this, request);
    else request->Read();
}
void SlotWatch::ArchiveAdopted(const ArchiveOpen& opened, const FeedArchiveReader& reader) {
    Count(SlotDeliveryMetrics::kDiscoveryNs, static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(opened.elapsed).count()));
    auto elapsed = opened.elapsed;
    if (auto* hook = hook_.load(std::memory_order_acquire)) {
        hook->Run(FeedDeliveryTestHook::Point::kSlotArchiveAdopted, static_cast<std::size_t>(work_token_));
        elapsed = hook->ArchiveOpenElapsed(elapsed);
    }
    LogArchiveResync(reader.through().revision);
    if (elapsed >= kSlowFeedSlotOperation) {
        LogFeedSlotDiagnostic([&] {
            LogMessage(LogLevel::kWarn, LogComponent::kServer, "slot archive reader was slow to open",
                {{"slot", claim_->name}, {"ms", std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count())}});
        });
    }
}
void SlotWatch::LogArchiveResync(std::uint64_t through) {
    if (!std::exchange(archive_after_live_resync_, false)) return;
    LogFeedSlotDiagnostic([&] {
        LogMessage(LogLevel::kInfo, LogComponent::kServer, "slot watch reads the archive",
            {{"slot", claim_->name}, {"cursor", std::to_string(cursor_.revision)},
             {"live", std::to_string(join_)}, {"durable", std::to_string(through)}});
    });
}
bool SlotWatch::ArchivePass::Covers(FeedPosition after, const std::shared_ptr<ChangeFeed>& source, bool chunks) const noexcept {
    if (feed.owner_before(source) || source.owner_before(feed)) return false;
    if (after.epoch != floor.epoch || after.revision < floor.revision) return false;
    if (chunks && forms_after && after.revision < *forms_after) return false;
    if (chunks && !forms_after && after.revision < covered) return false;
    if (after.revision > covered && after.revision - covered > kMaxJoinLead) return false;
    if (!error && (opening || can_lower_start)) return true;
    return after.revision <= (reader ? reader->through().revision : covered);
}
void SlotWatch::ArchivePass::Evict() noexcept {
    floor.revision = records.front().revision;
    bytes -= records.front().bytes;
    records.pop_front();
    ++first_record;
}
std::shared_ptr<SlotWatch::ArchivePass> SlotWatch::ArchiveHistory::Find(FeedPosition after,
    const std::shared_ptr<ChangeFeed>& source, bool chunks, bool join) {
    std::erase_if(passes, [](const auto& pass) { return pass.expired(); });
    std::shared_ptr<ArchivePass> best, pending;
    for (const auto& weak : passes) {
        const auto pass = weak.lock();
        if (!pass || pass->error) continue;
        if (pass->Covers(after, source, chunks)) {
            if (!best || pass->covered > best->covered) best = pass;
        } else if (join && pass->can_lower_start && !pass->reader && after.revision < pass->floor.revision &&
            pass->latest_start - after.revision <= ArchivePass::kMaxJoinLead &&
            after.epoch == pass->floor.epoch && !pass->feed.owner_before(source) && !source.owner_before(pass->feed)) {
            if (!pending || pass->floor.revision < pending->floor.revision) pending = pass;
        }
    }
    if (best) {
        if (best->can_lower_start) best->latest_start = std::max(best->latest_start, after.revision);
        return best;
    }
    if (!pending) return {};
    pending->floor = after;
    pending->covered = after.revision;
    if (pending->opening)
        pending->opening->requested_revision.store(after.revision, std::memory_order_release);
    return pending;
}
std::size_t SlotWatch::ArchiveHistory::Bytes() const {
    std::size_t total = 0U;
    for (const auto& weak : passes) if (const auto candidate = weak.lock()) total += candidate->bytes;
    return total;
}
void SlotWatch::ArchiveHistory::Store(ArchivePass& pass, ArchivePass::Record record) {
    pass.records.push_back(std::move(record));
    pass.covered = pass.records.back().revision;
    pass.bytes += pass.records.back().bytes;
}
bool SlotWatch::ArchiveHistory::Append(const std::shared_ptr<ArchivePass>& pass,
    FeedArchiveReader::SharedChange change, std::size_t limit) {
    const auto revision = change.entry->position.revision;
    auto bytes = FeedEntryRetainedBytes(*change.entry);
    if (bytes > limit - sizeof(ArchivePass::Record)) {
        change.entry.reset();
        bytes = 0U;
    }
    bytes += sizeof(ArchivePass::Record);
    ArchivePass::Record record{++sequence, revision, bytes, std::move(change)};
    if (Bytes() > limit - bytes) {
        staged.emplace(Staged{pass, std::move(record), limit});
        return false;
    }
    Store(*pass, std::move(record));
    return true;
}
std::size_t SlotWatch::ArchiveHistory::PublishStaged() {
    auto next = std::move(*staged);
    staged.reset();
    const auto pass = next.pass.lock();
    if (!pass) return 0U;
    auto total = Bytes();
    std::size_t evicted = 0U;
    // Ready watches have had a chance to take the retained entries. Reclaim
    // a batch now so the next decode turn can append several revisions.
    while (total > next.limit - next.record.bytes || (evicted < kDeliveryBatch && total > next.limit / 2U)) {
        std::shared_ptr<ArchivePass> oldest;
        for (const auto& weak : passes) if (const auto candidate = weak.lock(); candidate && !candidate->records.empty()) {
            if (!oldest || candidate->records.front().sequence < oldest->records.front().sequence) oldest = candidate;
        }
        total -= oldest->records.front().bytes;
        oldest->Evict();
        ++evicted;
    }
    Store(*pass, std::move(next.record));
    return evicted;
}
void SlotWatch::ArchiveReadHook() {
    // Deliver the current batch before replay can block in a filesystem read.
    FlushSocketWake();
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kBeforeSlotArchiveRead, static_cast<std::size_t>(work_token_));
}
bool SlotWatch::ReplayYield(std::size_t* replay_budget) {
    if (!replay_budget || *replay_budget != 0U) return false;
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kSlotReplayYield, static_cast<std::size_t>(work_token_));
    return true;
}
std::shared_ptr<const FeedEntry> SlotWatch::ProjectArchiveChange(const FeedArchiveReader::SharedChange& change) const {
    const auto& entry = change.entry;
    if (!change.message_on_first && !options_.channels.empty())
        throw std::runtime_error("an archived feed message is not on the first frame");
    if (!FeedEntryMatchesChannels(*entry, options_.channels)) return nullptr;
    const auto geometry = table_->geometry();
    const auto& columns = geometry.LayoutAt(entry->schema_version).schema().columns;
    const auto keep = [&](const auto& item) {
        return FeedSlotPartitionIncludes(partition_floors_, item.chunk, entry->position.revision) &&
            FeedAreaHolds(options_.areas, entry->dims, item.chunk);
    };
    const bool owns_message = entry->message_chunk &&
        FeedSlotPartitionIncludes(partition_floors_, *entry->message_chunk, entry->position.revision);
    auto selected = std::make_shared<FeedEntry>();
    selected->kind = entry->kind;
    selected->position = entry->position;
    selected->schema_version = entry->schema_version;
    selected->commit_time_ms = entry->commit_time_ms;
    selected->user = entry->user;
    selected->dims = entry->dims;
    selected->columns = entry->columns;
    selected->chunk_columns = entry->chunk_columns;
    selected->messages = entry->messages;
    selected->message_chunk = entry->message_chunk;
    selected->tag = entry->tag;
    selected->txn = entry->txn;
    if (options_.chunks) {
        selected->chunk_forms_complete = true;
        std::copy_if(entry->chunk_forms.begin(), entry->chunk_forms.end(), std::back_inserter(selected->chunk_forms), keep);
        return ChunkFeedEntry(selected, geometry, {}, options_.column_ids, owns_message && options_.areas.empty());
    }
    std::copy_if(entry->blocks.begin(), entry->blocks.end(), std::back_inserter(selected->blocks), keep);
    std::copy_if(entry->chunk_changes.begin(), entry->chunk_changes.end(), std::back_inserter(selected->chunk_changes), keep);
    if (!FeedEntryKept(*selected, !options_.areas.empty(), owns_message)) {
        if (options_.column_ids) (void)FeedProjectionIndexes(columns, *options_.column_ids);
        return nullptr;
    }
    auto projected = FilterFeedEntry(selected, {}, options_.column_ids, options_.no_before, columns);
    if (!projected->protocol_frame) selected->protocol_frame = std::make_shared<const std::string>(EncodeFeedEntry(*selected));
    return projected;
}
bool SlotWatch::DeliverArchiveRecord(const ArchivePass::Record& record, std::uint64_t durable) {
    if (record.revision > durable) {
        CountWait(SlotDeliveryMetrics::kDurableWaits, SlotDeliveryMetrics::kDurableWaitNs);
        return Progress(durable);
    }
    if (archive_after_live_resync_) {
        const auto& pass = *archive_pass_;
        LogArchiveResync(pass.reader ? pass.reader->through().revision : pass.covered);
    }
    const auto& change = record.change;
    if (!change.entry || (options_.chunks ? !change.entry->chunk_forms_complete : !change.rows_complete)) {
        // A projection can fit even when the full change does not.
        archive_exact_through_ = record.revision;
        return true;
    }
    archive_.reset();
    archive_continuation_.reset();
    pending_ = Filtered() ? ProjectArchiveChange(change) : change.entry;
    ++*archive_next_;
    if (!pending_) { cursor_.revision = record.revision; return true; }
    if (options_.chunks && pending_->protocol_frame->size() > budget())
        throw std::length_error("archived change exceeds the table feed buffer");
    return Deliver(Filtered());
}
void SlotWatch::StartSharedPass(bool retry_own_cursor) {
    archive_pass_ = std::make_shared<ArchivePass>(cursor_, live_->feed_);
    archive_pass_->can_lower_start = !retry_own_cursor;
    archive_pass_->retry_own_cursor = retry_own_cursor;
    archive_history_->passes.push_back(archive_pass_);
    archive_next_.reset();
}
bool SlotWatch::HasArchiveOffer() const noexcept {
    return !archive_exact_through_ && archive_pass_ && !archive_pass_->records.empty() &&
        archive_pass_->Covers(cursor_, live_->feed_, options_.chunks) &&
        cursor_.revision < archive_pass_->records.back().revision;
}
bool SlotWatch::WorkSharedArchive(std::uint64_t durable, std::size_t* replay_budget,
    std::chrono::steady_clock::time_point deadline) {
    if (pending_) return Deliver(Filtered());
    const auto& source = live_->feed_;
    if (!archive_pass_ || !archive_pass_->Covers(cursor_, source, options_.chunks)) {
        if (archive_pass_ && cursor_.revision < archive_pass_->floor.revision)
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kSlotArchiveWindowMiss, static_cast<std::size_t>(work_token_));
        archive_next_.reset();
        archive_pass_ = archive_history_->Find(cursor_, source, options_.chunks, true);
        if (!archive_pass_) {
            if (durable <= cursor_.revision) {
                CountWait(SlotDeliveryMetrics::kDurableWaits, SlotDeliveryMetrics::kDurableWaitNs);
                return Progress(durable);
            }
            StartSharedPass();
        }
    }
    auto& pass = *archive_pass_;
    const auto end = pass.first_record + pass.records.size();
    if (!archive_next_ || *archive_next_ < pass.first_record ||
        (*archive_next_ < end && pass.records[*archive_next_ - pass.first_record].revision <= cursor_.revision)) {
        const auto next = std::upper_bound(pass.records.begin(), pass.records.end(), cursor_.revision,
            [](auto revision, const auto& record) { return revision < record.revision; });
        archive_next_ = pass.first_record + static_cast<std::size_t>(next - pass.records.begin());
    }
    if (*archive_next_ < end) return DeliverArchiveRecord(pass.records[*archive_next_ - pass.first_record], durable);
    cursor_.revision = std::max(cursor_.revision, std::min(durable, pass.covered));
    if (pass.error) std::rethrow_exception(pass.error);
    // A pass started behind this one can join it once it reaches the retained
    // window, without decoding their common suffix a second time.
    if (!pass.retry_own_cursor && archive_history_->passes.size() > 1U) {
        auto peer = archive_history_->Find(cursor_, source, options_.chunks);
        if (peer && peer != archive_pass_) {
            archive_pass_ = std::move(peer);
            archive_next_.reset();
            return true;
        }
    }
    if (archive_history_->staged) {
        CountWait(SlotDeliveryMetrics::kWindowWaits, SlotDeliveryMetrics::kWindowWaitNs);
        return false;
    }
    if (!pass.reader && !pass.opening) {
        if (cursor_.revision >= join_) {
            joined_ = true;
            archive_pass_.reset();
            archive_.reset();
            archive_continuation_.reset();
            return true;
        }
        if (durable <= cursor_.revision) {
            CountWait(SlotDeliveryMetrics::kDurableWaits, SlotDeliveryMetrics::kDurableWaitNs);
            return Progress(durable);
        }
        if (archive_history_->last_finished == archive_pass_) archive_history_->last_finished.reset();
        const auto after = pass.can_lower_start ? pass.floor : cursor_;
        StartArchive(pass.opening, {}, after, std::move(pass.continuation));
    }
    if (pass.opening) {
        if (!pass.opening->ready.load(std::memory_order_acquire)) {
            CountWait(SlotDeliveryMetrics::kDiscoveryWaits, SlotDeliveryMetrics::kDiscoveryWaitNs);
            waiting_archive_ = true;
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kSlotArchiveWaiting, static_cast<std::size_t>(work_token_));
            return false;
        }
        auto opened = std::move(pass.opening);
        if (pass.can_lower_start && pass.floor.revision < opened->after.revision) {
            // An earlier watcher joined after discovery took its snapshot.
            // Reopen the merged range before decoding any WAL frames.
            StartArchive(pass.opening, {}, pass.floor, {});
            return true;
        }
        if (opened->error) {
            pass.error = opened->error;
            if (cursor_.revision > opened->after.revision) {
                StartSharedPass(true);
                return true;
            }
            std::rethrow_exception(pass.error);
        }
        pass.can_lower_start = false;
        pass.reader = std::move(opened->reader);
        ArchiveAdopted(*opened, *pass.reader);
        if (cursor_.revision > pass.reader->through().revision) {
            archive_pass_.reset();
            archive_next_.reset();
            return true;
        }
    }
    auto& reader = *pass.reader;
    if (!pass.forms_after && source->has_chunk_watchers()) pass.forms_after = pass.covered;
    // Leave room for a turn of small changes even with tiny socket queues.
    // Apply each watch's wire budget after deriving its projection.
    const auto window_bytes = std::max(table_->FeedBufferBytes(), std::size_t{256U * 1024U});
    reader.SetEntryBudget(window_bytes);
    ArchiveReadHook();
    FeedArchiveReader::SharedChange change;
    const auto fail = [&] {
        pass.error = std::current_exception();
        pass.reader.reset();
        if (cursor_.revision <= pass.covered) return false;
        // A fresh capture at this cursor can omit damaged sealed history
        // entirely below it. Any damage in the new capture remains terminal.
        StartSharedPass(true);
        return true;
    };
    try {
        const auto start = MetricStart();
        (void)reader.ScanNext(replay_budget, deadline, &change, pass.forms_after.has_value());
        CountTime(SlotDeliveryMetrics::kArchiveScanNs, start);
    } catch (const std::logic_error&) {
        if (fail()) return true;
        throw;
    } catch (const std::runtime_error&) {
        if (fail()) return true;
        throw;
    }
    if (change.entry) {
        if (!archive_history_->Append(archive_pass_, std::move(change), window_bytes)) {
            if (replay_budget) *replay_budget = 0U;
            return true;
        }
        if (pass.covered <= cursor_.revision) { ++*archive_next_; return true; }
        return DeliverArchiveRecord(pass.records.back(), durable);
    }
    if (ReplayYield(replay_budget)) return true;
    pass.covered = reader.through().revision;
    pass.continuation = reader.FinishPass();
    pass.reader.reset();
    pass.retry_own_cursor = false;
    archive_history_->last_finished = archive_pass_;
    return true;
}
bool SlotWatch::WorkArchive(std::uint64_t durable, std::size_t* replay_budget,
    std::chrono::steady_clock::time_point deadline) {
    if (archive_history_ && !archive_exact_through_) return WorkSharedArchive(durable, replay_budget, deadline);
    bool opened = false;
    if (!archive_) {
        if (durable <= cursor_.revision) {
            CountWait(SlotDeliveryMetrics::kDurableWaits, SlotDeliveryMetrics::kDurableWaitNs);
            return Progress(durable);
        }
        if (!OpenArchive()) return false;
        opened = true;
    }
    if (!pending_) {
        archive_->SetEntryBudget(budget());
        ArchiveReadHook();
        const auto start = MetricStart();
        pending_ = archive_->ScanNext(replay_budget, deadline);
        CountTime(SlotDeliveryMetrics::kArchiveScanNs, start);
        if (!pending_ && ReplayYield(replay_budget)) return true;
        if (archive_exact_through_) {
            if (!pending_ && archive_->through().revision < *archive_exact_through_) {
                archive_continuation_ = archive_->FinishPass();
                archive_.reset();
                return true;
            }
            if (!pending_ || pending_->position.revision != *archive_exact_through_)
                throw std::runtime_error("shared slot archive revision missing on reread");
        }
    }
    if (pending_) {
        const bool delivered = Deliver(Filtered());
        if (archive_exact_through_ && cursor_.revision == *archive_exact_through_)
            archive_exact_through_.reset();
        return delivered || opened;
    }
    cursor_ = archive_->through();
    joined_ = cursor_.revision >= join_;
    if (!joined_) archive_continuation_ = archive_->FinishPass();
    archive_.reset();
    return true;
}
bool SlotWatch::CanBatchReadyChanges() const noexcept {
    return live_ && schema_ != 0U && !pending_ && !prepared_ && !queued_ && !resync_ && !archive_exact_through_ &&
        !Filtered() && !options_.ack_timeout_ms && member_generation_.empty() &&
        (joined_ || (archive_pass_ && archive_next_ && !archive_after_live_resync_ && !archive_ && !archive_continuation_));
}
std::size_t SlotWatch::WorkReadyChanges(std::uint64_t durable) {
    // A batch uses the same checked status, schema and output credit for a
    // ready prefix. Control frames, projection and WAL reads go through Work.
    const auto table_budget = budget();
    std::array<FeedSubscription::SlotFrames::Frame, kReadyBatch> frames{};
    FeedSubscription::SlotFrames batch{.frames = frames, .room = std::min(table_budget, kDeliveryBatchBytes),
        .through = durable, .schema = schema_};
    std::unique_lock lock(mutex_, std::defer_lock);
    if (joined_) {
        batch.frames = batch.frames.first(kDeliveryBatch);
        live_->CopySlotChanges(cursor_.revision, batch);
        if (batch.count < 2U) return 0U;
    } else if (!archive_pass_->Covers(cursor_, live_->feed_, false) || *archive_next_ < archive_pass_->first_record) {
        return 0U;
    }
    lock.lock();
    if (cancelled_ || unwatch_ || takeover_) return 0U;
    if (!claim_->valid.load(std::memory_order_acquire)) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    const auto used = table_bytes_->load(std::memory_order_acquire);
    const auto room = std::min(quota_ - std::min(quota_, unsent_), table_budget - std::min(table_budget, used));
    const auto queue_limit = joined_ ? kDeliveryBatch : kReadyBatch;
    const auto queue_room = queue_limit - std::min(queue_limit, output_size_);
    if (room == 0U || queue_room < 2U) return 0U;
    std::size_t count = 0U;
    std::size_t bytes = 0U;
    if (joined_) {
        const auto limit = std::min(batch.count, queue_room);
        while (count < limit && frames[count].size <= room - bytes) bytes += frames[count++].size;
    } else {
        // The shared replay window belongs to this worker. Limit the copy
        // to what this watch can queue before taking any frame references.
        const auto archive_room = std::min(batch.room, room);
        batch.room = archive_room;
        batch.frames = batch.frames.first(queue_room);
        const auto first = *archive_next_ - archive_pass_->first_record;
        const auto& records = archive_pass_->records;
        for (std::size_t i = first; i < records.size(); ++i) {
            const auto& record = records[i];
            const auto& change = record.change;
            if (record.revision <= cursor_.revision || !change.rows_complete || !change.entry || !batch.Append(*change.entry))
                break;
        }
        count = batch.count;
        bytes = archive_room - batch.room;
    }
    if (count < 2U) return 0U;
    ReserveOutput(count);
    if (!Charge(*table_bytes_, bytes, table_budget)) return 0U;
    if (output_size_ == 0U) socket_wake_pending_ = true;
    for (std::size_t i = 0U; i < count; ++i)
        PushOutput({std::move(frames[i].bytes), frames[i].revision});
    bytes_ += bytes;
    unsent_ += bytes;
    lock.unlock();
    cursor_.revision = frames[count - 1U].revision;
    if (joined_) {
        live_->position_ = cursor_;
        live_->Track(cursor_.revision);
    } else *archive_next_ += count;
    Count(SlotDeliveryMetrics::kAdmissions, count);
    Count(SlotDeliveryMetrics::kReadyBatches);
    Count(joined_ ? SlotDeliveryMetrics::kReadyLiveChanges : SlotDeliveryMetrics::kReadyArchiveChanges, count);
    if (auto* hook = hook_.load(std::memory_order_acquire))
        for (std::size_t i = 0U; i < count; ++i) hook->Run(FeedDeliveryTestHook::Point::kAfterAdmission, frames[i].size);
    next_progress_ = std::chrono::steady_clock::now() + options_.progress_interval;
    return count;
}
bool SlotWatch::Work(bool stage_ack, std::size_t* replay_budget, std::chrono::steady_clock::time_point deadline,
    std::size_t* batch_steps) {
    bool cancelled, unwatch, takeover, admitted, expired;
    {
        std::lock_guard lock(mutex_);
        if (finished_ || (!active_ && !cancelled_)) return false;
        cancelled = cancelled_; unwatch = unwatch_; takeover = takeover_; expired = ack_expired_;
        admitted = active_ || member_reply_sent_;
    }
    RequireLeadership();
    if (takeover) {
        // In a group the new watch waits for the position, with a deadline and a
        // stop. This one must not: a server that stops runs it once more only.
        if (leadership_) StageAck(true);
        else if (!FlushAck()) return false;
        Finish(std::nullopt);
        return true;
    }
    if (cancelled) {
        if (!member_generation_.empty()) {
            // Nobody waits for the last ACK of a lost connection in a group. The
            // next owner of its partitions can get those changes again.
            if (admitted && leadership_) StageAck(true);
            else if (admitted && !FlushAck()) return false;
            const auto end = !admitted ? FeedSlotGroup::End::kAbandon
                : (unwatch || expired) ? FeedSlotGroup::End::kLeave
                : Rebalancing() ? FeedSlotGroup::End::kRejoin : FeedSlotGroup::End::kDisconnect;
            Finish(std::nullopt, end);
            return true;
        }
        StageAck(true);
        Finish(std::nullopt);
        return true;
    }
    if (unwatch) {
        if (!FlushAck()) return false;
        Finish(Output{std::make_shared<const std::string>(Protocol::SimpleString("OK")), {}, false, true});
        return true;
    }
    if (options_.ack_timeout_ms && ExpireAckDeadline(std::chrono::steady_clock::now())) {
        if (!FlushAck()) return false;
        Finish(Output{std::make_shared<const std::string>(Protocol::Error("TIMEOUT", "oldest mutation was not acknowledged",
            {{"reason", "ack_timeout"}})), {}, true, false});
        return true;
    }
    if (const auto group = claim_->group.lock()) {
        (void)group->Refresh(std::chrono::steady_clock::now());
        if (Rebalancing()) {
            if (!FlushAck()) return false;
            std::string push = ">3\r\n";
            Protocol::AppendBulk(push, "rebalance");
            Protocol::AppendBulk(push, StoreIdHex(start_.epoch));
            Protocol::AppendInteger(push, written_);
            Finish(Output{std::make_shared<const std::string>(std::move(push)), {}, false, true},
                FeedSlotGroup::End::kRejoin);
            return true;
        }
    }
    const auto status_start = MetricStart();
    const auto slot = table_->ReadClaimedFeedSlotStatus(claim_, socket_wake_pending_ ? this : nullptr);
    CountTime(SlotDeliveryMetrics::kStatusNs, status_start);
    if (stage_ack) {
        written_ = slot.position.revision;
        // The table's frontier worker persists periodic ACKs. A watch's
        // delivery turn only stages them, so retention and fsync do not run here.
        StageAck(false);
    }
    if (batch_steps) {
        const auto ready = WorkReadyChanges(slot.durable_watermark);
        if (ready != 0U) {
            *batch_steps = ready;
            return true;
        }
    }
    if (resync_) {
        auto entry = std::make_shared<FeedEntry>();
        entry->kind = FeedEntry::Kind::kResync;
        entry->position = start_;
        entry->protocol_frame = std::make_shared<const std::string>(EncodeFeedResync(start_, table_->lineage()));
        if (!Publish(entry)) return false;
        resync_ = false;
        return true;
    }
    bool changed = false;
    if (!live_) {
        FeedOptions options = options_;
        options.after.reset();
        options.ack_timeout_ms.reset();
        options.member.reset();
        options.areas.clear();
        options.channels.clear();
        options.column_ids.reset(); options.no_before = false;
        live_ = table_->SubscribeFeed(options, true);
        join_ = live_->position().revision;
        joined_ = cursor_.revision >= join_;
        changed = true;
    }
    if (!joined_) return WorkArchive(slot.durable_watermark, replay_budget, deadline) || changed;
    if (!pending_) pending_ = live_->Next();
    if (!pending_) return Progress(slot.durable_watermark) || changed;
    if (pending_->kind == FeedEntry::Kind::kEnd) {
        const auto cause = table_->watch_end_cause_.load(std::memory_order_acquire);
        if (cause == FeedEndCause::kDropped) throw TableNotFoundError(std::string(FeedEndMessage(cause)));
        throw std::runtime_error(std::string(FeedEndMessage(cause)));
    }
    if (pending_->kind == FeedEntry::Kind::kResync) {
        join_ = pending_->position.revision;
        joined_ = false;
        archive_after_live_resync_ = true;
        pending_.reset();
        return true;
    }
    if (pending_->position.revision <= cursor_.revision) { pending_.reset(); projected_ = false; return true; }
    if (pending_->position.revision > slot.durable_watermark) {
        CountWait(SlotDeliveryMetrics::kDurableWaits, SlotDeliveryMetrics::kDurableWaitNs);
        // The pending entry is already read from the live ring. Progress
        // may cover the processed prefix, with any merged pushes sent first.
        if (auto* hook = hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kSlotWaitingForDurable, 0U);
        return Progress(slot.durable_watermark) || changed;
    }
    return Deliver(false) || changed;
}
bool SlotWatch::Deliver(bool filtered) {
    // Partitioned slots deliver each change under its own revision.
    const bool coalesce = options_.chunks && partition_floors_.empty();
    const bool mutation = pending_->kind == FeedEntry::Kind::kChange || pending_->kind == FeedEntry::Kind::kChunks;
    // The archive omits the frame for skipped mutations. Skip them before
    // CHUNKS can merge them, while still moving the progress cursor.
    if (mutation && (filtered ? !pending_->protocol_frame : !FeedEntryMatchesChannels(*pending_, options_.channels))) {
        cursor_ = pending_->position;
        pending_.reset();
        projected_ = false;
        return true;
    }
    if (coalesce && mutation && !filtered && !projected_) {
        // Projected once, so a waiting push keeps its built frame and its place in the pool queue.
        auto projected = ChunkFeedEntry(pending_, table_->geometry(), options_.areas, options_.column_ids);
        if (!projected) { cursor_ = pending_->position; pending_.reset(); return true; }
        pending_ = std::move(projected);
        projected_ = true;
    }
    // While earlier output is unsent, chunks pushes merge.
    if (coalesce && pending_->kind == FeedEntry::Kind::kChunks && (Merging() || Lagging())) {
        std::size_t quota;
        { std::lock_guard lock(mutex_); quota = quota_; }
        if (!merged_ && merge_.Add(pending_, quota)) {
            cursor_ = pending_->position; pending_.reset(); projected_ = false;
            return true;
        }
        // Another schema version or a full merge waits for the merged frame.
        // An empty merge cannot take a push above the share; it is published alone.
        if (Merging()) return FlushMerge();
    }
    if (!FlushMerge()) return false;
    if (!Publish(pending_, filtered || projected_)) return false;
    cursor_ = pending_->position; pending_.reset(); projected_ = false;
    return true;
}
bool SlotWatch::FlushMerge() {
    if (!merged_) {
        if (merge_.empty()) return true;
        if (Lagging()) return false;
        merged_ = merge_.Take();
    }
    if (!Publish(merged_, true)) return false;
    merged_.reset();
    return true;
}
bool SlotWatch::WorkBatch() {
    // CHUNKS keeps one queued push so its lag-driven merge still observes
    // the same unsent-output boundary.
    batching_ = !options_.chunks;
    std::size_t replay_budget = kDeliveryBatch;
    constexpr auto kTurnTime = std::chrono::microseconds(250);
    constexpr std::size_t kClockCheckSteps = 8U;
    const auto start = std::chrono::steady_clock::now();
    const auto deadline = start + kTurnTime;
    if (metrics_ && measured_turn_end_ != std::chrono::steady_clock::time_point{})
        Count(measured_wait_, static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
            start - measured_turn_end_).count()));
    Count(SlotDeliveryMetrics::kTurns);
    bool more = true;
    bool tried_ready = false;
    std::size_t steps = 0U;
    while (steps < kDeliveryBatch) {
        if (metrics_) measured_wait_ = SlotDeliveryMetrics::kIdleNs;
        std::size_t batch_steps = 1U;
        // A pending change can clear or a replay cursor can join during the
        // turn. Try the ready prefix once, as soon as it becomes eligible.
        const bool try_ready = !tried_ready && CanBatchReadyChanges();
        more = WorkStep(steps == 0U, &replay_budget, deadline, try_ready ? &batch_steps : nullptr);
        tried_ready |= try_ready;
        steps += batch_steps;
        if (!more) break;
        if (replay_budget == 0U) {
            Count(SlotDeliveryMetrics::kReplayLimit);
            break;
        }
        if (steps >= kDeliveryBatch) {
            Count(SlotDeliveryMetrics::kTurnStepLimit);
            break;
        }
        if ((batch_steps > 1U || steps % kClockCheckSteps == 0U) && std::chrono::steady_clock::now() >= deadline) {
            Count(SlotDeliveryMetrics::kTurnTimeLimit);
            break;
        }
    }
    Count(SlotDeliveryMetrics::kSteps, steps);
    batching_ = false;
    FlushSocketWake();
    if (metrics_) {
        measured_turn_end_ = std::chrono::steady_clock::now();
        Count(SlotDeliveryMetrics::kTurnNs, static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
            measured_turn_end_ - start).count()));
        if (more) measured_wait_ = SlotDeliveryMetrics::kRunnableNs;
    }
    return more;
}
bool SlotWatch::WorkStep() { return WorkStep(true, nullptr, std::chrono::steady_clock::time_point::max()); }
bool SlotWatch::WorkStep(bool stage_ack, std::size_t* replay_budget, std::chrono::steady_clock::time_point deadline,
    std::size_t* batch_steps) {
    progress_wait_.reset();
    waiting_table_credit_ = false;
    waiting_pool_turn_ = false;
    waiting_archive_ = false;
    const auto finish_failure = [&](std::string_view code, std::string_view message, const std::exception& error) {
        LogMessage(LogLevel::kError, LogComponent::kServer, "slot watch terminated", {{"error", error.what()}});
        bool no_control;
        bool unpersisted;
        { std::lock_guard lock(mutex_); no_control = cancelled_ || takeover_;
          member_finishing_ = !member_generation_.empty();
          unpersisted = acknowledged_ > written_;
          if (takeover_) takeover_error_ = std::current_exception(); }
        // The log of a group still takes a staged ACK.
        if (unpersisted && claim_ && !leadership_)
            if (const auto group = claim_->group.lock()) group->Fail(std::current_exception());
        if (no_control) { Finish(std::nullopt); return; }
        // One bounded terminal control must fit even a tiny data quota.
        // A loss reason belongs to SLOT_LOST, not to a table that ended.
        const auto* lost = code == "SLOT_LOST" ? dynamic_cast<const FeedSlotLostError*>(&error) : nullptr;
        const auto* outcome = dynamic_cast<const WriteOutcomeUnknownError*>(&error);
        const auto detail = message.substr(0U, 96U);
        const auto reply = outcome
            ? Protocol::Error("OUTCOME_UNKNOWN", detail, {{"reason", "slot_watch_failed"}, {"stage", outcome->stage()}})
            : lost ? Protocol::Error(code, detail, {{"reason", "slot_watch_failed"}, {"slot_reason", lost->reason()}})
                   : Protocol::Error(code, detail, {{"reason", "slot_watch_failed"}});
        Finish(Output{std::make_shared<const std::string>(reply), {}, true, false});
    };
    const auto fail = [&](std::string_view code, const std::exception& error) {
        FlushSocketWake();
        // A concurrent drop may have moved the files before publishing Gone.
        // A fence encountered while checking that state is terminal locally.
        // A table fenced or recovered is not dropped: say how to resume.
        try {
            if (!table_->Acquire()) {
                const auto cause = table_->watch_end_cause_.load(std::memory_order_acquire);
                if (cause != FeedEndCause::kDropped) {
                    finish_failure("INTERNAL", FeedEndMessage(cause), error);
                    return;
                }
                code = "NO_TABLE";
            }
        }
        catch (const FeatureRecoveryRequiredError& fenced) {
            finish_failure("INTERNAL", fenced.what(), fenced);
            return;
        }
        catch (const MigrationRecoveryRequiredError& fenced) {
            finish_failure("INTERNAL", kMigrationRecoveryRequiredMessage, fenced);
            return;
        }
        catch (const FeedRecoveryRequiredError& fenced) {
            finish_failure("INTERNAL", kFeedRecoveryRequiredMessage, fenced);
            return;
        }
        finish_failure(code, error.what(), error);
    };
    const auto refused = [&](const ReplicationWriteRefused& error) {
        FlushSocketWake();
        bool no_control;
        {
            std::lock_guard lock(mutex_);
            no_control = cancelled_ || takeover_;
            member_finishing_ = !member_generation_.empty();
            if (takeover_) takeover_error_ = std::current_exception();
        }
        LogMessage(LogLevel::kInfo, LogComponent::kServer, "slot watch ended with the leadership of this member",
            {{"slot", claim_ ? claim_->name : std::string{}}, {"leader_id", error.leader()}});
        if (no_control) { Finish(std::nullopt); return; }
        Finish(Output{std::make_shared<const std::string>(Protocol::Error("INVALID_ARGUMENT",
            "this member no longer leads the group; attach to the slot at its leader",
            {{"reason", error.reason()}, {"leader_id", error.leader()}, {"leader_endpoint", error.endpoint()}})), {}, true, false});
    };
    try {
        try { return Work(stage_ack, replay_budget, deadline, batch_steps); }
        catch (const std::exception&) {
            // What a member reports after its term says nothing about the slot,
            // which the new leader delivers.
            RequireLeadership();
            throw;
        }
    }
    catch (const ReplicationWriteRefused& error) { refused(error); }
    catch (const FeatureRecoveryRequiredError& error) { finish_failure("INTERNAL", error.what(), error); }
    catch (const MigrationRecoveryRequiredError& error) { finish_failure("INTERNAL", kMigrationRecoveryRequiredMessage, error); }
    catch (const TableNotFoundError& error) { fail("NO_TABLE", error); }
    catch (const FeedSlotLostError& error) { fail("SLOT_LOST", error); }
    catch (const FeedSlotNotFoundError& error) { fail("SLOT_LOST", FeedSlotLostError(error.what(), "slot_dropped")); }
    catch (const WriteOutcomeUnknownError& error) { finish_failure("OUTCOME_UNKNOWN", error.what(), error); }
    catch (const std::length_error& error) { fail("OUT_OF_RANGE", error); }
    catch (const std::logic_error& error) { fail("INTERNAL", error); }
    catch (const std::runtime_error& error) { fail("INTERNAL", error); }
    return true;
}
}  // namespace chunkdb
