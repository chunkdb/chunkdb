#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <stop_token>
#include <thread>

#include "chunkdb/byte_budget.hpp"
#include "chunkdb/change_feed.hpp"
#include "chunkdb/geometry.hpp"

namespace chunkdb {

// The current write scope's identity; an empty view denotes anonymity.
[[nodiscard]] std::string_view CurrentWriteUser() noexcept;
[[nodiscard]] const WriteMetadata* CurrentWriteMetadata() noexcept;

// Isolated deterministic hook, like the transaction pause points. Tests must
// install it before starting writers and retain it until the feed stops.
struct FeedTestHook {
    using Clock = std::chrono::steady_clock;
    enum class WritePhase { kWalFlush, kInlineCheckpoint, kVersionClockWait };
    enum class Point { kBeforeSlot, kAfterVersion, kAfterClock, kBeforeMerge, kBeforeMergeDrain, kBeforeResume, kAfterResume,
        kBeforeLingerPause, kBeforeProjectionJoin, kBeforeMaintenanceVersion, kBeforeNextWait, kBeforeCompletionWait,
        kBeforeDecode, kBeforeEncode, kAfterEncode, kAfterRingAppend };
    virtual ~FeedTestHook() = default;
    virtual void Run(Point point, std::uint64_t revision) = 0;
    virtual void ObserveProducerCut(std::uint64_t, std::uint64_t) noexcept {}
    virtual void ObserveWritePhase(WritePhase, std::uint64_t, Clock::time_point, Clock::time_point) noexcept {}
};

struct FeedWritePhaseTiming {
    FeedTestHook* hook;
    FeedTestHook::WritePhase phase;
    std::uint64_t revision;
    FeedTestHook::Clock::time_point started = hook ? FeedTestHook::Clock::now() : FeedTestHook::Clock::time_point{};
    ~FeedWritePhaseTiming() {
        if (hook) hook->ObserveWritePhase(phase, revision, started, FeedTestHook::Clock::now());
    }
};
struct FeedTestAccess {
#ifdef CHUNKDB_FAILPOINTS
    static void SynchronizeCompletionWait(ChunkStore& store);
#endif
    static void SetHook(Table& table, FeedTestHook* hook);
    // Quiescent tests only: install before starting writers, remove after joining them.
    static void SetWriteHook(Table& table, FeedTestHook* hook);
    static void SetWriteHook(ChunkStore& store, FeedTestHook* hook);
    static std::uint64_t Watermark(Table& table);
    static std::size_t BufferedBytes(Table& table);
    // What the budget holds for an entry a live watch delivered.
    static std::size_t LiveEntryBytes(const FeedEntry& entry);
    // The ring mutex, for tests that check whether a free happens under it.
    static std::mutex& RingMutex(Table& table);
    static bool WaitLingerExpired(Table& table, std::chrono::milliseconds timeout);
    static bool Capturing(Table& table);
    static void ExpireLinger(Table& table);
    static bool WaitLingerDraining(Table& table, std::chrono::milliseconds timeout);
    static void CancelLingerTimer(Table& table);
};

class FeedProducerRegistry;
struct ChunkIndexRecord;
struct LiveFeedEntry;

// Subscriptions with the same filters share one projected entry, with its
// frame, per ring entry. Only their readers use it; writers and the sender
// never do. Items stay until every member has read past them or the ring
// floor passes them, within the group's share of the feed budget. Items are
// freed outside the group's mutex, and callers holding the ring mutex free
// the ones they collect after releasing it.
class FeedProjectionGroup {
    struct Item {
        std::uint64_t revision = 0;
        std::weak_ptr<const FeedEntry> source;
        // Null when `source` itself is the projection: the ring holds and charges it.
        std::shared_ptr<const FeedEntry> result;
        bool identity = false;
        std::size_t bytes = 0;
    };

  public:
    // Removed items, which the caller destroys once it holds no feed lock.
    using Released = std::vector<Item>;
    struct Key {
        std::vector<FeedArea> areas;
        std::optional<std::vector<std::uint32_t>> column_ids;
        bool no_before = false;
        bool chunks = false;
        std::vector<std::string> channels{};
        friend bool operator==(const Key&, const Key&) = default;
    };
    explicit FeedProjectionGroup(Key key) : key_(std::move(key)) {}
    [[nodiscard]] const Key& key() const noexcept { return key_; }
    // The shared projection of `source`, which may be null for one that keeps nothing.
    [[nodiscard]] std::optional<std::shared_ptr<const FeedEntry>> Find(
        const std::shared_ptr<const FeedEntry>& source, std::uint64_t floor, Released& released);
    // The share is `budget` divided by the current group count, read under the group's mutex.
    void Add(const std::shared_ptr<const FeedEntry>& source, std::shared_ptr<const FeedEntry> result,
             std::size_t budget, const std::atomic<std::size_t>& groups);
    // Drops items through `floor` and the oldest beyond `limit`, after a new group shrank the share.
    void Trim(std::size_t limit, std::uint64_t floor, Released& released);
    void Join(std::uint64_t position);
    void Move(std::uint64_t from, std::uint64_t to);
    void Leave(std::uint64_t position) noexcept;

  private:
    // Move the oldest items to `released`; without memory for that, they are freed in place.
    void Prune(std::uint64_t through, Released& released) noexcept;
    void Pop(std::size_t count, Released& released) noexcept;
    const Key key_;
    std::mutex mutex_;
    std::deque<Item> items_;                 // Ascending revisions.
    std::multiset<std::uint64_t> positions_; // Each member's last read revision.
    std::size_t bytes_ = 0;
};

class ChangeFeed : public std::enable_shared_from_this<ChangeFeed> {
  public:
    // `total`, when given, is the live feed limit shared by every table
    // (--feed-total-bytes); each byte this feed holds counts toward both.
    ChangeFeed(StoreId epoch, std::size_t budget, std::shared_ptr<ServerByteBudget> total = nullptr);
    ~ChangeFeed();
    void Resume(ChunkStore& store, bool ordinary = true);
    void Pause();
    // Exclusive table control only, after Pause has drained and joined the sender.
    void ResizeBudget(std::size_t budget);
    // Record why the feed ended so each watch can report the terminal reply.
    void End(FeedEndCause cause = FeedEndCause::kStopped);
    [[nodiscard]] bool attached() const noexcept { return clock_ != nullptr; }
    [[nodiscard]] std::size_t budget() const noexcept { return budget_.load(std::memory_order_acquire); }
    [[nodiscard]] std::uint64_t CompletedWatermark() const;
    void NotifyDurableWatermark();
    // A slot watch's live reader (`slot`) receives ring entries unprojected and
    // joins no projection group: the watch projects each entry itself.
    [[nodiscard]] std::unique_ptr<FeedSubscription> Subscribe(std::weak_ptr<Table> table, const FeedOptions& options,
        std::vector<std::string> channels, bool slot);
    // Control only, with the table closed to writers and checkpoint publication locked.
    void EnableReplication(ChunkStore& store);
    void DisableReplication() noexcept { replication_capture_.store(false, std::memory_order_release); }
    [[nodiscard]] bool capturing_replication() const noexcept { return replication_capture_.load(std::memory_order_acquire); }
    [[nodiscard]] bool has_replication_watchers() const noexcept {
        return replication_watchers_.load(std::memory_order_acquire) != 0U;
    }
    [[nodiscard]] bool has_ordinary_watchers() const noexcept {
        return ordinary_watchers_.load(std::memory_order_acquire) != 0U;
    }
    [[nodiscard]] bool has_chunk_watchers() const noexcept {
        return chunk_watchers_.load(std::memory_order_acquire) != 0U;
    }
    // Called under checkpoint publication after the index decision is visible.
    // On a follower, `replicated` is the source event's revision, which must be
    // above the follower's clock; the event takes it and advances the clock.
    void RecordCollection(ChunkStore& store, const ChunkIndexRecord& record,
        std::optional<std::uint64_t> replicated = std::nullopt);
    void RecordCompaction(ChunkStore& store, std::uint64_t before,
        std::optional<std::uint64_t> replicated = std::nullopt);

  private:
    friend class FeedWriteGuard;
    friend class FeedProducerRegistry;
    friend class FeedSubscription;
    friend struct FeedTestAccess;
    friend class Table;
    struct RawFrame {
        ChunkCoord coord;
        std::optional<std::size_t> block;
        std::vector<std::uint8_t> payload;
        std::vector<std::uint8_t> presence;
        std::vector<std::uint8_t> vars;
        std::vector<std::uint8_t> wal;
        std::vector<std::uint8_t> chunk_columns;
        bool written = false;
    };
    struct RawWrite {
        RawWrite* next = nullptr;
        RawWrite* allocated_next = nullptr;
        std::uint64_t revision = 0;
        std::vector<std::uint8_t> user;
        std::size_t bytes = 0;
        std::size_t used = 0;
        std::vector<RawFrame> frames;
    };
    struct alignas(128) Producer {
        struct alignas(128) WriteContext {
            ChangeFeed* feed = nullptr;
            Producer* producer = nullptr;
            RawWrite* write = nullptr;
            std::uint64_t revision = 0;
            bool dropped = false;
            bool active = false;
        };
        Producer* next = nullptr;  // Immutable after registration.
        std::atomic<std::uint64_t> bound{0};
        FeedTestHook* hook = nullptr; // Writer-private; changed only by quiescent tests.
        std::atomic<RawWrite*> incoming{nullptr};
        std::atomic<RawWrite*> recycled{nullptr};
        // Sender takes this only when reclaiming idle capacity at the byte limit.
        std::atomic<bool> reclaiming{false};
        RawWrite* allocated = nullptr;  // Edited under reclaiming; freed after quiescence.
        RawWrite* pending = nullptr;    // Sender only, in ascending order.
        RawWrite* tail = nullptr;
        WriteContext context;  // Writer only; at most one active guard per producer.
        ~Producer();
        RawWrite* Take(ChangeFeed& feed);
        void Recycle(RawWrite* write) noexcept;
        void Publish(RawWrite* write) noexcept;
        void Collect() noexcept;
    };
    struct Retained {
        std::shared_ptr<LiveFeedEntry> entry;
        std::size_t bytes;
    };
    struct History {
        std::deque<Retained> entries{};
        std::uint64_t floor = 0U;
        std::uint64_t reset = 0U;
    };
    struct Decoded {
        std::shared_ptr<LiveFeedEntry> entry{};
        std::shared_ptr<LiveFeedEntry> replication{};
    };
    bool Reserve(std::size_t bytes) noexcept;
    [[nodiscard]] std::size_t EntryBudget() const noexcept;
    // Writers: Reserve, evicting the oldest retained entries before refusing a capture.
    bool ReserveCapture(std::size_t bytes) noexcept;
    bool ReserveWithEviction(std::size_t bytes) noexcept; // under mutex_
    bool EvictOldest() noexcept; // under mutex_
    void Release(std::size_t bytes) noexcept;
    void Lost(std::uint64_t revision) noexcept;
    void Wake() noexcept;
    std::uint64_t Watermark(bool include_maintenance = true, FeedTestHook* sender_hook = nullptr) const;
    void ResumeImpl(ChunkStore& store, bool ordinary);
    // Exclusive timer restoration must fail before reopening a table if Resume
    // captured an error for subscribers instead of throwing it.
    void RethrowError() const;
    [[nodiscard]] bool HasError() const;
    void Fail(std::exception_ptr error);
    void Send();
    // Under mutex_: puts a filtered reader into the projection group of its
    // filters, at its position; `released` holds what other groups trimmed.
    void JoinGroup(FeedSubscription& subscription, bool chunks, FeedProjectionGroup::Released& released);
    void Merge(std::uint64_t watermark, std::size_t& queued_since_notify);
    void Append(History& history, std::shared_ptr<LiveFeedEntry> entry, std::size_t bytes, RawWrite* consumed = nullptr);
    // Insert queued maintenance at the same ordered cut as writes. Caller holds mutex_.
    bool DrainMaintenance(std::uint64_t through, bool discard = false);
    void RecordMaintenance(ChunkStore& store, const ChunkIndexRecord* collected, std::uint64_t before,
        std::optional<std::uint64_t> replicated);
    void LoseMaintenance(ChunkStore& store);
    bool ReclaimSpare(std::size_t needed) noexcept;
    void DiscardBuffers(RawWrite& write) noexcept;
    void Recycle(Producer& producer, RawWrite* write) noexcept;
    void ClearRing();
    std::shared_ptr<const FeedEntry> Next(FeedSubscription& subscription, std::chrono::milliseconds timeout,
        std::size_t* scan_budget = nullptr);
    Decoded Decode(const RawWrite& write, FeedTestHook* hook) const;
    void RunHook(FeedTestHook::Point point, std::uint64_t version) const;

    const StoreId epoch_;
    std::atomic<std::size_t> budget_;
    const std::shared_ptr<ServerByteBudget> total_;
    std::shared_ptr<FeedProducerRegistry> producers_;
    void ClearProducerBuffers();
    // Raw node/buffer capacity (staged, queued and cached) plus typed ring entries.
    std::atomic<std::size_t> bytes_{0};
    std::atomic<std::uint64_t> lost_until_{0};
    std::atomic<bool> wake_{false};
    std::atomic<bool> stopping_{false};
    std::atomic<std::size_t> chunk_watchers_{0U};
    std::atomic<std::size_t> ordinary_watchers_{0U};
    std::atomic<std::size_t> replication_watchers_{0U};
    // Set by exclusive table control with checkpoint publication locked.
    std::atomic<bool> replication_capture_{false};
    std::atomic<FeedTestHook*> hook_{nullptr};
    std::thread sender_;
    // Set before reserving a maintenance revision, cleared after its event or gap is published.
    std::atomic<std::uint64_t> maintenance_bound_{0U};
    // Changed only with the sender stopped.
    bool ordinary_capture_ = true;
    // Sender sees a stable store/geometry between Resume and Pause. Readers
    // hold mutex_ while using clock_; Pause clears it before the store closes.
    std::atomic<std::uint64_t>* clock_ = nullptr;
    std::uint64_t ceiling_ = 0;
    std::atomic<std::uint64_t>* ceiling_clock_ = nullptr;
    std::optional<Geometry> geometry_;
    std::optional<TableLineage> lineage_;
    FeatureFlags features_{};
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    History ordinary_, replication_;
    std::deque<Retained> maintenance_;
    std::uint64_t replication_start_ = 0U;
    // A maintenance decision without a feed entry can change the state at this revision.
    std::optional<std::uint64_t> maintenance_gap_;
    bool replication_started_empty_ = false;
    std::uint64_t recovery_ceiling_ = 0U;
    std::uint64_t watermark_ = 0;
    std::uint64_t drained_watermark_ = 0;
    bool closed_ = false;
    FeedEndCause end_cause_ = FeedEndCause::kStopped;
    std::exception_ptr error_;
    mutable ChunkState before_scratch_, after_scratch_;
    mutable std::vector<std::uint8_t> value_scratch_;
    std::vector<std::weak_ptr<const std::function<void()>>> notifications_;
    // Under mutex_; the count bounds each group's share of the budget.
    std::vector<std::weak_ptr<FeedProjectionGroup>> groups_;
    std::atomic<std::size_t> group_count_{0U};
    void Notify();
};

// The store owns this registry independently of subscriptions. Registered nodes
// stay alive until the store closes, including across feed End/Resume cycles.
class FeedProducerRegistry : public std::enable_shared_from_this<FeedProducerRegistry> {
  public:
    FeedProducerRegistry();
    ~FeedProducerRegistry();
    [[nodiscard]] bool Completed(std::atomic<std::uint64_t>& clock, std::uint64_t through) const;
    [[nodiscard]] std::uint64_t CompletedFrontier(const std::atomic<std::uint64_t>& clock) const;
    // Waits until Completed(clock, through), the optional deadline passes or
    // stopped is requested. Returns whether the writes completed. Writers wake
    // it only while a waiter is counted: one load when there is none.
    // The test hook runs once with the mutex held on an incomplete predicate.
    [[nodiscard]] bool WaitCompleted(std::atomic<std::uint64_t>& clock, std::uint64_t through,
        std::optional<std::chrono::steady_clock::time_point> deadline, std::stop_token stopped,
        const std::function<void()>& on_wait_for_tests = {});
    // After a producer cleared its bound.
    void NotifyCompletionWaiters() noexcept;
  private:
    friend class ChangeFeed;
    friend class FeedWriteGuard;
    friend struct FeedTestAccess;
    ChangeFeed::Producer& ThreadProducer();
    const std::uint64_t id_;
    std::atomic<ChangeFeed::Producer*> head_{nullptr};
    std::atomic<FeedTestHook*> hook_{nullptr};
    std::atomic<std::uint32_t> completion_waiters_{0U};
    std::mutex completion_mutex_;
    std::condition_variable_any completion_cv_;
};

// Every mutation publishes its own producer bound until its outcome is
// settled. Some write paths retain it through postcommit work.
// A table lease pins the optional capture feed for the guard lifetime.
class FeedWriteGuard {
  public:
    explicit FeedWriteGuard(ChunkStore& store);
    ~FeedWriteGuard();
    FeedWriteGuard(const FeedWriteGuard&) = delete;
    FeedWriteGuard& operator=(const FeedWriteGuard&) = delete;
    void Before(ChunkCoord coord, const std::vector<std::uint8_t>& payload,
                const std::vector<std::uint8_t>& presence, const ChunkVars& vars,
                const ChunkColumnState* chunk_columns = nullptr, bool written = false) {
        if (state_ != nullptr && !state_->dropped) CopyBefore(coord, payload, presence, vars.EncodedBytes(), chunk_columns, written);
    }
    void BeforeBlock(ChunkCoord coord, const std::vector<std::uint8_t>& payload,
                     const std::vector<std::uint8_t>& presence, const ChunkVars& vars,
                     const ChunkLayout& layout, std::size_t block,
                     const ChunkColumnState* chunk_columns = nullptr, bool written = false) {
        if (state_ != nullptr && !state_->dropped) CopyBlock(coord, payload, presence, vars, layout, block, chunk_columns, written);
    }
    void Version(std::uint64_t revision) {
        if (auto* hook = producer_->hook) {
            if (version_wait_started_ != FeedTestHook::Clock::time_point{})
                hook->ObserveWritePhase(FeedTestHook::WritePhase::kVersionClockWait, revision,
                    version_wait_started_, FeedTestHook::Clock::now());
            hook->Run(FeedTestHook::Point::kAfterVersion, revision);
        }
        if (state_ != nullptr) {
            state_->revision = revision;
            state_->feed->RunHook(FeedTestHook::Point::kAfterVersion, revision);
        }
    }
    void Capture(const std::vector<std::uint8_t>& batch, std::size_t frame_bytes) {
        if (state_ != nullptr && !state_->dropped) CopyFrame(batch, frame_bytes);
    }
    [[nodiscard]] FeedTestHook* WriteHook() const noexcept { return producer_->hook; }
    // A completed capture can release its bound before postcommit work.
    void Commit(bool complete = false) noexcept {
        if (state_ == nullptr) return;
        Publish();
        if (complete) {
            Finish();
            state_ = nullptr;
            producer_ = nullptr;
        }
    }

  private:
    friend class ChunkStore;
    // Called only before a token has been issued, on entry to the clock's slow path.
    void BeforeVersionClockWait(std::uint64_t candidate, FeedTestHook::Clock::time_point started) noexcept;
    // Releases a capacity charge if reserve() throws before allocating it.
    struct GrowthReservation {
        FeedWriteGuard& guard;
        std::size_t bytes;
        bool allocated = false;
        ~GrowthReservation() {
            if (!allocated) {
                guard.state_->feed->Release(bytes);
                guard.state_->write->bytes -= bytes;
            }
        }
    };
    void Start(ChangeFeed& feed, std::atomic<std::uint64_t>& clock);
    void Finish() noexcept;
    void CopyBefore(ChunkCoord coord, const std::vector<std::uint8_t>& payload,
                    const std::vector<std::uint8_t>& presence, std::span<const std::uint8_t> vars,
                    const ChunkColumnState* chunk_columns, bool written);
    void CopyFrame(const std::vector<std::uint8_t>& batch, std::size_t frame_bytes);
    bool Charge(std::size_t bytes) noexcept;
    ChangeFeed::RawFrame* NewFrame(ChunkCoord coord);
    void CopyBlock(ChunkCoord coord, const std::vector<std::uint8_t>& payload,
                   const std::vector<std::uint8_t>& presence, const ChunkVars& vars,
                   const ChunkLayout& layout, std::size_t block,
                   const ChunkColumnState* chunk_columns, bool written);
    bool ResizeBuffer(std::vector<std::uint8_t>& target, std::size_t size);
    bool CopyBuffer(std::vector<std::uint8_t>& target, std::span<const std::uint8_t> source);
    void Publish() noexcept;
    FeedProducerRegistry* registry_ = nullptr;
    ChangeFeed::Producer* producer_ = nullptr;
    ChangeFeed::Producer::WriteContext* state_ = nullptr;
    FeedTestHook::Clock::time_point version_wait_started_{};
};

}  // namespace chunkdb
