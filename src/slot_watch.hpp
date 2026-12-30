#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <exception>
#include <functional>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <vector>

#include "chunkdb/table_catalog.hpp"
#include "feed_protocol.hpp"
#include "feed_slot_partitions.hpp"

namespace chunkdb {
class ChunkServer;
class IdleIo;
class ServerByteBudget;
class FeedIo;
class StatementControl;
class FeedSlotGroup;
struct ConnectionRecord;
struct ServerConnection;
namespace server_detail {
struct ParameterFrameProgress;
}

// Optional per-slot counters for the in-process delivery benchmark. Normal
// delivery has no counter storage and reads no diagnostic clocks.
struct SlotDeliveryMetrics {
    enum Metric : std::size_t {
        kTurns, kSteps, kTurnStepLimit, kTurnTimeLimit, kReplayLimit,
        kStatusNs, kAckStageDeferred, kDurableWaits, kDiscoveryWaits, kDiscoveryNs,
        kArchiveScanNs, kQueueFull, kWatchCreditWaits, kTableCreditWaits, kPoolWaits,
        kAdmissions, kSocketWakes, kPulls, kPulledFrames, kWrites, kOfferedFrames,
        kWriteBlocked, kWrittenBytes, kAcks, kWindowWaits, kProgressWaits, kTurnNs,
        kRunnableNs, kDurableWaitNs, kDiscoveryWaitNs, kCreditWaitNs, kWindowWaitNs, kProgressWaitNs, kIdleNs,
        kReadyBatches, kReadyLiveChanges, kReadyArchiveChanges, kCount
    };
    std::array<std::atomic<std::uint64_t>, kCount> values{};
};

// Isolated delivery schedule hook. Install before test writes and retain it
// until the server stops. Transport fixtures can script received chunks and
// shorten a write while exercising the real parser and socket handoff.
struct FeedDeliveryTestHook {
    enum class Point { kBeforeIoDrain, kBeforeIoJoin, kAfterIoJoin, kBeforeCatchUpJoin, kAfterCatchUpJoin,
        kBeforeWorkerJoin, kAfterWorkerJoin, kBeforeClientShutdown, kAfterClientShutdown, kBeforeClientIdleRead,
        kBeforePendingWait, kBeforePendingShutdown, kAfterRunPendingStop,
        kWorkerReady, kAfterPendingWait, kBeforeWorkerHandle, kAfterWorkerHandle,
        kBeforeWorkerClose, kAfterWorkerClose, kBeforeClientRead, kAfterClientRead,
        kBeforeIoScan, kAfterIoAdd, kAfterAdmission, kAfterProgressAdmission, kAfterPartialFeedWrite, kAfterBlockedFeedWrite, kAfterAckTimeoutClose, kBeforeSlotAck, kAfterSlotFinish, kBeforeReturnClient,
        kAfterClientIoCancel, kBeforeWorkerRegister, kBeforeAccept, kAfterTakeoverFence, kAfterTakeoverClose, kAfterSlotAck, kAfterTakeoverReserved, kBeforeResumedClientQueue, kIdleQueueBackpressure,
        kBeforeQueuedStopScan, kAfterQueuedStopClaim, kBeforeStatementStart, kAfterStatementStartRefused,
        kAfterStatementQueued, kAfterDirectWorkerDispatch, kAfterFeedReplyQueue, kFeedInputBackpressure, kAfterRunningStopPublication,
        kBeforeReplyBufferWrite, kAfterReplyBufferWrite, kAfterBlockedReplyWrite, kAfterAuthReplyScheduled,
        kAfterPayloadCreditQueued, kAfterPayloadCreditGranted, kAfterPayloadCreditRefused, kAfterStatementTrackerScan,
        kAfterInputReadRegistered,
        kBeforeBufferedStatementPublication, kBeforeBufferedPointExecution, kBeforeTakeoverReservation,
        kBeforeWorkerIdleHandoff, kBeforeWorkerReceive, kBeforePlainWorkerWait, kBeforeInputDeadlineService, kBeforeIdleTimeoutClose,
        kAfterSlotCancel, kAfterSlotSocketClose,
        kBeforeListenerPublication, kAfterListenerPublication, kAfterAcceptError, kBeforeListenerPoll,
        kBeforeHandshakeDeadlineService,
        kBeforeIoPoll, // Passes the number of watch sockets polled.
        kBeforeCatchUpWait, kBeforeIdleWatchAdoption, kAfterMemberWatchReply, kBeforeTimedReplyResume,
        kBeforeDeferredPipelineInsert, kBeforeDeferredPipelineDeadline, kAfterDeferredPipelineRegistered,
        kAfterPipelineReleaseQueued,
        kSlotDeadlineDue, kSlotSweep, kSlotTargetedWork, kBeforePlainFeedWrite,
        kBeforeSlotTerminalAllocation, kBeforeSlotArchiveRead, kSlotWaitingForDurable, kSlotReplayYield,
        kBeforeSlotArchiveOpen, kSlotArchiveQueued, kSlotArchiveReady, kSlotArchiveAdopted,
        kAfterOrdinaryFeedBatch, // Passes the number of queued frames.
        kAfterBackupFailure, kAfterBackupPeerInput,
        kBeforeBackupTerminalDecision, // Passes the socket handle.
        kSlotArchiveWindowMiss, kSlotArchiveWaiting, kSlotArchiveEvicted,
    };
    virtual ~FeedDeliveryTestHook() = default;
    virtual void Run(Point point, std::size_t bytes) = 0;
    enum class OrdinaryFrameStage { kQueued, kSent };
    virtual bool ObserveOrdinaryFrames() const noexcept { return false; }
    virtual void ObserveOrdinaryFrame(OrdinaryFrameStage, std::uint64_t, std::chrono::steady_clock::time_point) noexcept {}
    virtual std::shared_ptr<SlotDeliveryMetrics> ObserveSlot(std::string_view) noexcept { return {}; }
    virtual std::size_t ClientReadChunk(std::uint64_t, std::span<char>, std::size_t received) { return received; }
    // The snapshot is valid for this call. Null marks a normal end of framing; a frame that times out or fails to parse sends no null.
    virtual void ClientFrameProgress(std::uint64_t, const server_detail::ParameterFrameProgress*) {}
    virtual std::size_t ReplyWriteLimit(std::uint64_t, std::size_t, std::size_t offered) { return offered; }
    virtual std::size_t PlainSlotWriteLimit(std::size_t limit) const noexcept { return limit; }
    // Leave this reply pending without socket readiness so the deadline drives its next step.
    virtual bool HoldReplyWrite(std::uint64_t) { return false; }
    // Inject the socket error for this send attempt, or use the real syscall.
    virtual std::optional<int> PlainReplySendError(std::uint64_t, int) { return std::nullopt; }
    virtual std::optional<int> ListenerPollError() { return std::nullopt; }
    virtual std::chrono::milliseconds PipelineFlushDelay(std::chrono::milliseconds delay) const noexcept { return delay; }
    virtual int TlsWorkerWaitTimeout(std::uint64_t, int timeout_ms) const noexcept { return timeout_ms; }
    virtual int PlainWorkerWaitTimeout(std::uint64_t, int timeout_ms) const noexcept { return timeout_ms; }
    virtual auto StatementClock() const noexcept -> decltype(&std::chrono::steady_clock::now) { return nullptr; }
    // Only the archive open diagnostic uses this duration.
    virtual std::chrono::steady_clock::duration ArchiveOpenElapsed(std::chrono::steady_clock::duration elapsed) const noexcept { return elapsed; }
    virtual bool FailFeedRegistration() noexcept { return false; }
    virtual std::chrono::milliseconds SlotSweepInterval(std::chrono::milliseconds interval) const noexcept { return interval; }
};
struct FeedDeliveryTestAccess {
    static std::size_t FillActiveClientSendQueue(ChunkServer& server, int bytes);
    // Fill the send queue of the server socket whose peer uses `peer_port`, so its next write blocks.
    static std::size_t FillPeerSendQueue(ChunkServer& server, std::uint16_t peer_port);
    static void SetHook(ChunkServer& server, FeedDeliveryTestHook* hook);
    // Observe existing scheduling without adding a wake before shutdown.
    static void SetObserverHook(ChunkServer& server, FeedDeliveryTestHook* hook);
    // Collect ordinary frame timings without installing hooks in request workers.
    static void SetFeedIoObserverHook(ChunkServer& server, FeedDeliveryTestHook* hook);
    static void SetPendingObserverHook(ChunkServer& server, FeedDeliveryTestHook* hook);
    static std::shared_ptr<StatementControl> CurrentStatement(ChunkServer& server, std::uint64_t id);
    static std::shared_ptr<SlotWatch> Member(ChunkServer& server, std::string_view name);
    static bool Kill(ChunkServer& server, std::uint64_t id);
    static std::shared_ptr<ConnectionRecord> Record(ChunkServer& server, std::uint64_t id);
    // Integration fixtures inspect transport state only while its owner is at a barrier.
    static std::shared_ptr<ServerConnection> TransportConnection(ChunkServer& server, std::uint64_t id);
    static bool ConnectionStillOwned(ChunkServer& server, std::uint64_t id);
    // Whether the connection's socket is nonblocking; nothing where that cannot be read.
    static std::optional<bool> SocketNonBlocking(ChunkServer& server, std::uint64_t id);
    // The receive and send timeouts of a connection's socket in milliseconds, where readable.
    static std::optional<std::pair<long, long>> SocketTimeouts(ChunkServer& server, std::uint64_t id);
    static void WakeTransport(ChunkServer& server);
    static std::shared_ptr<void> ReserveReplyCredit(ChunkServer& server, std::size_t bytes);
    static std::shared_ptr<void> ReservePipelineReplyCredit(ChunkServer& server, std::size_t bytes);
    // Holds `bytes` of the SHOW CONNECTIONS output reserve.
    static std::shared_ptr<void> ReserveListingReplyCredit(ChunkServer& server, std::size_t bytes);
    static std::shared_ptr<ServerByteBudget> BlockSyntaxBudget(ChunkServer& server);
    static std::shared_ptr<IdleIo> Transport(ChunkServer& server);
    // For a connection the I/O thread holds idle; nullopt when it is gone.
    static std::optional<std::size_t> RequestLineCapacity(ChunkServer& server, std::uint64_t id);
  private:
    static void InstallHook(ChunkServer& server, FeedDeliveryTestHook* hook, bool wake);
};

// Table-wide pool for slot frames above their watch share. Waiters are
// admitted in arrival order; only the catch-up worker charges the pool.
struct FeedExcessPool {
    std::atomic<std::size_t> bytes{0U};
    std::mutex mutex;
    std::deque<const SlotWatch*> waiters;  // Guarded by mutex.
};

// The term of a replication group's leader that a slot watch belongs to. Only the
// leader delivers a slot, so the watch ends with the term. The callers hold no
// lease of a table.
struct SlotLeadership {
    std::uint64_t term = 0U;
    // Whether this member still leads in this term.
    std::function<bool()> serving{};
    // Throws ReplicationWriteRefused with the leader that this member knows.
    std::function<void()> refuse{};
    // Returns once its argument is true after another entry with slot positions.
    std::function<void(const std::function<bool()>&)> await_progress{};
};

struct FeedSlotClaim {
    std::string name;
    std::atomic<bool> valid{true};
    std::atomic<bool> takeover_pending{false};
    std::mutex owner_mutex;
    std::weak_ptr<SlotWatch> owner;
    const std::string user;
    // Set before the watch receives this claim, after a takeover if needed.
    std::uint64_t completed;
    // Table-wide slot output charges: output within watch shares and
    // receipts, and output above a share. Each stays within the table budget.
    const std::shared_ptr<std::atomic<std::size_t>> output_bytes;
    const std::shared_ptr<FeedExcessPool> excess;
    // The "[address]:port" of the watch's client; empty when unknown.
    const std::string peer;
    // When the watch's last accepted ACK arrived, as steady_clock ticks since
    // its epoch; kNoAck before the first.
    static constexpr std::chrono::steady_clock::rep kNoAck = std::numeric_limits<std::chrono::steady_clock::rep>::min();
    std::atomic<std::chrono::steady_clock::rep> last_ack{kNoAck};
    // The partitions held, sorted; empty for the whole slot. Set before the
    // claim is published.
    std::vector<std::uint16_t> partitions{};
    // Set and cleared under exclusive table admission. While set, this
    // claim blocks overlapping claims but holds no watch.
    bool takeover_reserved = false;
    std::string member{};
    std::weak_ptr<FeedSlotGroup> group{};
    std::string generation{};
    // Read and written under the group mutex. The assigned partitions
    // themselves stay immutable after member_ready is set.
    bool member_ready = false;
    bool departing = false;
    // SlotLeadership::term, 0 without a replication group.
    std::uint64_t term = 0U;
    // Sticky for this generation, including after a second membership change.
    std::atomic<bool> rebalance{false};
    FeedSlotClaim(std::string value, std::uint64_t revision, std::shared_ptr<std::atomic<std::size_t>> bytes,
        std::shared_ptr<FeedExcessPool> pool, std::string owner_user, std::string client = {})
        : name(std::move(value)), user(std::move(owner_user)), completed(revision), output_bytes(std::move(bytes)),
          excess(std::move(pool)), peer(std::move(client)) {}
};

// One partitioned slot's transient membership. Never hold its mutex across
// table admission, record I/O, or socket I/O.
class FeedSlotGroup {
  public:
    using Clock = std::chrono::steady_clock;
    enum class End { kAbandon, kLeave, kDisconnect, kRejoin };
    explicit FeedSlotGroup(std::uint32_t count) : count_(count) {}
    void Reserve(const std::shared_ptr<FeedSlotClaim>& claim, std::uint64_t timeout_ms,
        const std::function<void(std::string_view)>& authorize, bool unowned);
    void Await(const std::shared_ptr<FeedSlotClaim>& claim);
    [[nodiscard]] bool BeginLeave(const std::shared_ptr<FeedSlotClaim>& claim) noexcept;
    [[nodiscard]] std::vector<std::shared_ptr<FeedSlotClaim>> ReadyClaims();
    void Disconnect(const std::shared_ptr<FeedSlotClaim>& claim) noexcept;
    void Finish(const std::shared_ptr<FeedSlotClaim>& claim, End end, Clock::time_point now) noexcept;
    void Fail(std::exception_ptr error) noexcept;
    void Invalidate() noexcept;
    // Resolves expired reservations and publishes new targets.
    [[nodiscard]] bool Refresh(Clock::time_point now);

  private:
    void RefreshLocked(Clock::time_point now);
    [[nodiscard]] FeedSlotAssignments Plan(std::string_view joining = {}) const;
    void Publish(FeedSlotAssignments assignments) noexcept;
    struct Member {
        std::string user{};
        std::uint64_t timeout_ms = 0U;
        // The plan can move ahead of the transport. Claimed partitions stay
        // immutable until the old generation finishes its transport.
        std::vector<std::uint16_t> target{};
        std::shared_ptr<FeedSlotClaim> claim{};
        std::optional<Clock::time_point> closed_at{};
        bool disconnected = false;
    };
    const std::uint32_t count_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::map<std::string, Member, std::less<>> members_;
    std::exception_ptr error_{};
    std::optional<Clock::time_point> next_expiry_{};
    bool dirty_ = false;
    bool invalid_ = false;
};

// Socket operations only touch the bounded queue and control fields. A single
// catch-up worker owns the archive and subscription, including their cleanup.
class SlotWatch : public std::enable_shared_from_this<SlotWatch> {
  public:
    struct Output {
        std::shared_ptr<const std::string> bytes{};
        std::optional<std::uint64_t> revision{};
        bool close = false;
        bool resume = false;
        bool charged = true;
        // Charged to the table excess pool; must be written within the client I/O deadline.
        bool excess = false;
        bool terminal = false;
    };
    // `authorize_owner` throws to refuse a user name: the slot's recorded
    // owner, and on takeover the user of the replaced watch. `user` is the
    // claim's user; claiming leaves owner binding to BindOwner. `peer` is the
    // "[address]:port" of the watch's client, which SHOW SLOTS reports.
    // `leadership` is null without a replication group.
    static std::shared_ptr<SlotWatch> Create(std::shared_ptr<Table> table,
        std::string name, FeedOptions options, bool takeover = false, std::string user = {},
        const std::function<void(std::string_view)>& authorize_owner = {}, std::string peer = {},
        std::shared_ptr<const SlotLeadership> leadership = {});
    ~SlotWatch();
    [[nodiscard]] FeedPosition position() const noexcept { return start_; }
    [[nodiscard]] const std::string& member_generation() const noexcept { return member_generation_; }
    [[nodiscard]] const std::vector<std::uint16_t>& member_partitions() const noexcept { return options_.partitions; }
    // Returns the recorded owner, binding or authorizing under the records
    // lock before activation. A failure releases the claim. With `change` the
    // log of a replication group records the first owner: it gets the name of the
    // slot and the user, and returns when this member has applied that.
    using OwnerChange = std::function<void(const std::string& slot, const std::string& user)>;
    [[nodiscard]] std::string BindOwner(const std::function<void(std::string_view)>& authorize_owner,
        const OwnerChange& change = {});
    [[nodiscard]] std::size_t budget() const noexcept { return options_.buffer_bytes.value_or(table_->FeedBufferBytes()); }
    [[nodiscard]] std::optional<Output> Take(std::size_t room, bool terminal = false);
    void SetQuota(std::size_t bytes);
    void Sent(std::uint64_t revision);
    void Consumed(std::size_t bytes);
    // Accepted acknowledgements have no wire reply. A queued terminal
    // control ends ACK processing. A wrong generation leaves the watch open.
    enum class AckResult { kAccepted, kTerminal, kStaleGeneration };
    AckResult Ack(std::uint64_t revision, std::string_view generation = {});
    void Unwatch();
    void Cancel() noexcept;
    // The statement worker calls this before writing a successful WATCH SLOT reply.
    void MarkTakeoverReady() noexcept;
    // The transport has written the complete successful member WATCH reply.
    void MemberReplySent();
    // True when the feed I/O thread first enables delivery.
    bool Activate();
    // Only the catch-up worker calls these operations. A step returns false
    // when it changed nothing: it waits for an event that wakes the worker.
    bool WorkStep();
    [[nodiscard]] bool Finished() const;
    [[nodiscard]] bool AckTimedOut() const;
    [[nodiscard]] bool TakingOver() const;
    [[nodiscard]] bool Rebalancing() const;
    void SocketClosed() noexcept;
    [[nodiscard]] bool ReleaseConnectionForReturn();

  private:
    friend class FeedIo;
    friend class Table;
    friend struct FeedDeliveryTestAccess;
    friend struct SlotAckDeadlineTestAccess;
    [[nodiscard]] std::size_t TakeBatch(std::span<Output> batch, std::size_t quota);
    // A non-timed socket write reports the last complete eligible frame
    // together with the byte credit for both complete and partial frames.
    void AdvanceOutput(std::size_t bytes, std::optional<std::uint64_t> sent);
    // Reserve before charging credit, while holding the queue mutex.
    void ReserveOutput(std::size_t additional);
    [[nodiscard]] std::size_t OutputIndex(std::size_t offset) const noexcept;
    void PushOutput(Output&& output) noexcept;
    [[nodiscard]] Output PopOutput() noexcept;
    enum class WorkSignal { kLocal, kCredit, kPoolTurn };
    struct RetiredFeed {
        std::shared_ptr<Table> table{};
        std::unique_ptr<FeedSubscription> subscription{};
    };
    struct ArchiveOpen {
        const std::shared_ptr<Table> table{};
        const std::string name{};
        // Discovery snapshots the earliest requested start before opening.
        std::atomic<std::uint64_t> requested_revision{0U};
        FeedPosition after{};
        std::atomic<bool> ready{false};
        std::optional<FeedArchiveReader> reader{};
        std::shared_ptr<FeedArchiveReader::Continuation> continuation{};
        std::size_t budget = 0U;
        std::exception_ptr error{};
        std::chrono::steady_clock::duration elapsed{};
        ArchiveOpen(std::shared_ptr<Table> table, std::string name, FeedPosition after,
            std::shared_ptr<FeedArchiveReader::Continuation> continuation, std::size_t budget)
            : table(std::move(table)), name(std::move(name)), requested_revision(after.revision), after(after),
              continuation(std::move(continuation)), budget(budget) {}
        void Read();
    };
    struct ArchivePass {
        static constexpr std::uint64_t kMaxJoinLead = 64U;
        struct Record {
            std::uint64_t sequence = 0U;
            std::uint64_t revision = 0U;
            std::size_t bytes = 0U;
            FeedArchiveReader::SharedChange change{};
        };
        ArchivePass(FeedPosition after, const std::shared_ptr<ChangeFeed>& source)
            : feed(source), floor(after), covered(after.revision), latest_start(after.revision) {}
        const std::weak_ptr<ChangeFeed> feed{};
        FeedPosition floor{};
        std::uint64_t covered = 0U;
        // Greatest attached cursor while discovery can still move its start.
        std::uint64_t latest_start = 0U;
        bool can_lower_start = true;
        bool retry_own_cursor = false;
        std::optional<std::uint64_t> forms_after{};
        std::deque<Record> records{};
        std::size_t first_record = 0U;
        std::size_t bytes = 0U;
        std::shared_ptr<ArchiveOpen> opening{};
        std::optional<FeedArchiveReader> reader{};
        std::shared_ptr<FeedArchiveReader::Continuation> continuation{};
        std::exception_ptr error{};
        [[nodiscard]] bool Covers(FeedPosition after, const std::shared_ptr<ChangeFeed>& source, bool chunks) const noexcept;
        void Evict() noexcept;
    };
    // Catch-up worker only. The latest completed window can be reused after
    // its last reader has joined live delivery. It carries no retention pin.
    struct ArchiveHistory {
        struct Staged {
            std::weak_ptr<ArchivePass> pass{};
            ArchivePass::Record record{};
            std::size_t limit = 0U;
        };
        std::vector<std::weak_ptr<ArchivePass>> passes{};
        std::shared_ptr<ArchivePass> last_finished{};
        std::uint64_t sequence = 0U;
        // At most one decoded revision waits for a table delivery round.
        std::optional<Staged> staged{};
        bool offering = false, offer_more = false, resume_offer = false;
        [[nodiscard]] std::shared_ptr<ArchivePass> Find(FeedPosition after, const std::shared_ptr<ChangeFeed>& source,
            bool chunks, bool join = false);
        [[nodiscard]] bool Append(const std::shared_ptr<ArchivePass>& pass, FeedArchiveReader::SharedChange change, std::size_t limit);
        std::size_t PublishStaged();
      private:
        [[nodiscard]] std::size_t Bytes() const;
        void Store(ArchivePass& pass, ArchivePass::Record record);
    };
    // The server supplies these wakes at registration. Core-only users still
    // use FeedOptions::notify and need no socket transport.
    struct Notifier {
        virtual ~Notifier() = default;
        virtual void WakeSlotSocket(SlotWatch& slot) noexcept = 0;
        virtual void WakeSlotWork(const SlotWatch& slot, WorkSignal signal) noexcept = 0;
        virtual void QueueSlotArchive(SlotWatch& slot, const std::shared_ptr<ArchiveOpen>& request) = 0;
        virtual void RetireSlotFeed(std::list<RetiredFeed>& feed) noexcept = 0;
    };
    std::atomic<FeedDeliveryTestHook*> hook_{nullptr};
    std::shared_ptr<SlotDeliveryMetrics> metrics_{};
    std::chrono::steady_clock::time_point measured_turn_end_{};
    SlotDeliveryMetrics::Metric measured_wait_ = SlotDeliveryMetrics::kIdleNs;
    void Count(SlotDeliveryMetrics::Metric metric, std::uint64_t value = 1U) const noexcept {
        if (metrics_) metrics_->values[metric].fetch_add(value, std::memory_order_relaxed);
    }
    [[nodiscard]] auto MetricStart() const noexcept {
        return metrics_ ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
    }
    void CountTime(SlotDeliveryMetrics::Metric metric, std::chrono::steady_clock::time_point since) const noexcept {
        if (metrics_) Count(metric, static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - since).count()));
    }
    void CountWait(SlotDeliveryMetrics::Metric count, SlotDeliveryMetrics::Metric duration) noexcept {
        if (!metrics_) return;
        Count(count);
        measured_wait_ = duration;
    }
    std::atomic<bool> takeover_ready_{false};
    std::atomic<bool> io_ready_{false};
    std::atomic<bool> io_pending_{false};
    // Set once by FeedIo before Activate publishes io_ready_.
    std::weak_ptr<Notifier> notifier_{};
    std::uint64_t work_token_ = 0U;
    SlotWatch(std::shared_ptr<Table> table, std::shared_ptr<FeedSlotClaim> claim,
        FeedPosition start, FeedOptions options, bool resync, std::vector<std::uint64_t> partition_floors,
        std::shared_ptr<const SlotLeadership> leadership);
    // Throws ReplicationWriteRefused once the term of the watch is over.
    void RequireLeadership() const;
    // `filtered`: the source already contains only what this watch sends.
    bool Publish(const std::shared_ptr<const FeedEntry>& entry, bool filtered = false);
    // True when replay needs to restrict entries before budgeting.
    [[nodiscard]] bool Filtered() const noexcept {
        return !options_.areas.empty() || options_.column_ids || options_.no_before || options_.chunks ||
            !partition_floors_.empty() || !options_.channels.empty();
    }
    void Finish(std::optional<Output> control, FeedSlotGroup::End end = FeedSlotGroup::End::kLeave);
    void CancelAt(std::chrono::steady_clock::time_point now) noexcept;
    void ReleaseMember() noexcept;
    static constexpr std::size_t kDeliveryBatch = 64U;
    static constexpr std::size_t kReadyBatch = 256U;
    static constexpr std::size_t kDeliveryBatchBytes = 64U * 1024U;
    // True when the worker must schedule another turn without an external wake.
    bool WorkBatch();
    bool WorkStep(bool stage_ack, std::size_t* replay_budget, std::chrono::steady_clock::time_point deadline,
        std::size_t* batch_steps = nullptr);
    bool Work(bool stage_ack, std::size_t* replay_budget, std::chrono::steady_clock::time_point deadline,
        std::size_t* batch_steps);
    [[nodiscard]] bool CanBatchReadyChanges() const noexcept;
    std::size_t WorkReadyChanges(std::uint64_t durable);
    [[nodiscard]] bool OpenArchive();
    void StartArchive(std::shared_ptr<ArchiveOpen>& request, std::string name, FeedPosition after,
        std::shared_ptr<FeedArchiveReader::Continuation> continuation);
    void ArchiveAdopted(const ArchiveOpen& opened, const FeedArchiveReader& reader);
    void LogArchiveResync(std::uint64_t through);
    bool WorkArchive(std::uint64_t durable, std::size_t* replay_budget, std::chrono::steady_clock::time_point deadline);
    bool WorkSharedArchive(std::uint64_t durable, std::size_t* replay_budget, std::chrono::steady_clock::time_point deadline);
    [[nodiscard]] bool HasArchiveOffer() const noexcept;
    void StartSharedPass(bool retry_own_cursor = false);
    bool DeliverArchiveRecord(const ArchivePass::Record& record, std::uint64_t durable);
    bool ReplayYield(std::size_t* replay_budget);
    void ArchiveReadHook();
    std::shared_ptr<const FeedEntry> ProjectArchiveChange(const FeedArchiveReader::SharedChange& change) const;
    void StageAck(bool wait);
    // Whether the accepted ACK is persisted. In a replication group the worker
    // does not wait for the log: false until the entry with the ACK is applied.
    bool FlushAck();
    // True when it published a progress frame, or the merged pushes before it.
    bool Progress(std::uint64_t durable_watermark);
    // Publishes or merges `pending_`, which the archive reader already
    // filtered when `filtered`; false when it waits for room.
    bool Deliver(bool filtered);
    // Publishes the merged pushes once no output is unsent; true when none wait.
    bool FlushMerge();
    [[nodiscard]] bool Merging() const noexcept { return merged_ != nullptr || !merge_.empty(); }
    [[nodiscard]] bool Lagging() const { std::lock_guard lock(mutex_); return unsent_ != 0U; }
    void SentAt(std::uint64_t revision, std::chrono::steady_clock::time_point now);
    [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> AckDeadline() const;
    bool ExpireAckDeadline(std::chrono::steady_clock::time_point now);
    bool AckDeadlineExpiredLocked(std::chrono::steady_clock::time_point now);
    void ClearReceipts() noexcept;
    void NotifySocket() noexcept;
    void FlushSocketWake() noexcept;
    void NotifyWork(WorkSignal signal = WorkSignal::kLocal) noexcept;
    void Release(std::size_t shared, std::size_t excess) noexcept;
    void RequestTakeoverAndWait();
    struct MutationReceipt {
        std::uint64_t revision;
        std::optional<std::chrono::steady_clock::time_point> sent{};
    };
    // Includes the list node and allocator bookkeeping; allocation precedes admission.
    static constexpr std::size_t kReceiptBytes = sizeof(MutationReceipt) + 4U * sizeof(void*);
    // The next frame while it waits for room. Its built form is kept within
    // the share and at the head of the pool queue, and dropped otherwise.
    // No default member initializers: the type must be default-constructible
    // while SlotWatch is incomplete, and emplace() value-initializes it.
    struct Prepared {
        std::shared_ptr<const FeedEntry> original;
        std::uint64_t schema;
        bool send, built, filtered;
        FeedEntry::Kind kind;
        std::uint64_t schema_version;
        std::size_t size, receipt_bytes;
        std::shared_ptr<const FeedEntry> entry;
        std::list<Output> next;
        std::list<MutationReceipt> receipt;
        void Drop() noexcept { built = false; entry.reset(); next.clear(); receipt.clear(); }
    };
    void Build(Prepared& prepared) const;
    enum class Admission { kAdmitted, kWait, kBuild };
    // Sets left_head when this watch gave up the head of the pool queue.
    Admission Admit(Prepared& prepared, bool& left_head, bool& wake_socket);
    // True when this watch was at the head of the pool queue.
    bool LeaveExcessQueue() noexcept;
    const std::shared_ptr<Table> table_;
    std::shared_ptr<FeedSlotClaim> claim_;
    const std::weak_ptr<FeedSlotClaim> generation_;
    // The transport needs the rebalance fence even after DROP removes the
    // group and the worker releases its claim.
    const std::shared_ptr<FeedSlotClaim> member_claim_;
    const std::shared_ptr<std::atomic<std::size_t>> table_bytes_;
    const std::shared_ptr<FeedExcessPool> pool_;
    const std::shared_ptr<const SlotLeadership> leadership_;
    const FeedPosition start_;
    const FeedOptions options_;
    const std::string member_generation_;
    // Together with options_, these scope the prepared-frame cache to this
    // watch's area set, projection and partition floors. Slot watches do
    // not join the live feed's shared projection cache.
    const std::vector<std::uint64_t> partition_floors_{};
    mutable std::mutex mutex_;
    std::condition_variable closed_cv_;
    std::exception_ptr takeover_error_;
    bool takeover_ = false, socket_closed_ = false;
    // A real transport releases a member only after retiring its old output.
    bool member_transport_ = false; // Set before publishing to the worker.
    bool member_reply_sent_ = false;
    bool member_finishing_ = false;
    FeedSlotGroup::End member_end_ = FeedSlotGroup::End::kAbandon;
    std::optional<std::chrono::steady_clock::time_point> disconnected_at_{};
    // Only the catch-up worker appends. The ring uses output_.size() as its
    // storage capacity, and pulls leave the queued suffix in place.
    std::vector<Output> output_;
    std::size_t output_head_ = 0U, output_size_ = 0U;
    std::size_t bytes_ = 0, unsent_ = 0;
    // The front of the unsent output charged to the pool: one frame above
    // the share, admitted only when nothing else was unsent.
    std::size_t excess_ = 0;
    bool queued_ = false;  // Worker-only; pool_->waiters itself is guarded by pool_->mutex.
    std::size_t quota_;
    std::uint64_t sent_, acknowledged_, written_;
    std::uint64_t staged_ = 0U;
    std::list<MutationReceipt> receipts_;
    bool ack_expired_ = false;
    bool cancelled_ = false, unwatch_ = false, finished_ = false, active_ = false;
    // Worker-only fields.
    bool batching_ = false;
    bool socket_wake_pending_ = false;
    bool waiting_table_credit_ = false;
    bool waiting_pool_turn_ = false;
    bool waiting_archive_ = false;
    bool resync_, joined_ = false;
    bool archive_after_live_resync_ = false;
    FeedPosition cursor_;
    std::uint64_t join_ = 0, schema_ = 0;
    std::unique_ptr<FeedSubscription> live_;
    // Reserve the retirement node at attach, before Finish can need it.
    std::list<RetiredFeed> retirement_{1U};
    std::optional<FeedArchiveReader> archive_;
    std::shared_ptr<FeedArchiveReader::Continuation> archive_continuation_{};
    std::shared_ptr<ArchiveOpen> archive_open_{};
    // A filtered watch may need an exact reread of one revision whose full
    // representation did not fit in the shared window.
    std::optional<std::uint64_t> archive_exact_through_{};
    std::shared_ptr<ArchiveHistory> archive_history_{};
    std::shared_ptr<ArchivePass> archive_pass_{};
    std::optional<std::size_t> archive_next_{};
    std::shared_ptr<const FeedEntry> pending_;
    // `pending_` holds the chunks push this watch sends.
    bool projected_ = false;
    // While output is unsent, a CHUNKS slot merges its pushes here. `merged_`
    // is their push taken for publication; the merge is then empty.
    FeedChunksMerge merge_;
    std::shared_ptr<const FeedEntry> merged_;
    std::optional<Prepared> prepared_;
    std::chrono::steady_clock::time_point next_progress_;
    // Set when the worker found progress otherwise ready to send.
    std::optional<std::chrono::steady_clock::time_point> progress_wait_{};
};
}  // namespace chunkdb
