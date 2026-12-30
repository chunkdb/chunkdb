#pragma once

#include <atomic>
#include <condition_variable>
#include <chrono>
#include <functional>
#include <limits>
#include <mutex>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "feed_slot_records.hpp"
#include "feed_prefix.hpp"

namespace chunkdb {
class ChangeFeed;
class FeedSlots;
struct FeedSlotStatus;
struct FeedSlotTestHook {
    enum class Point { kBeforeFlush, kBeforeSync, kBeforePersist, kAfterRetention, kFeedDisabled, kAfterAckPersist, kAfterDrain,
        kBeforeOwnerPersist, kBeforeMemberGroupCreate, kAfterMemberClaim, kAfterMemberHolder, kSlotLookup,
        kBeforeAckWorkerWait, kBetweenRetentionBatches };
    virtual ~FeedSlotTestHook() = default;
    virtual void Run(Point point, std::uint64_t captured) = 0;
    // Only the diagnostic timestamps use this clock.
    virtual std::chrono::steady_clock::time_point SyncTime(std::chrono::steady_clock::time_point now) const noexcept { return now; }
    virtual std::chrono::steady_clock::duration AckRetentionElapsed(std::chrono::steady_clock::duration elapsed) noexcept { return elapsed; }
    virtual std::chrono::steady_clock::time_point AckWorkerTime(std::chrono::steady_clock::time_point now) const noexcept { return now; }
    virtual std::chrono::steady_clock::time_point SyncWorkerTime(std::chrono::steady_clock::time_point now) const noexcept { return now; }
};
struct FeedSlotTestAccess {
    static void Sync(Table& table);
    static FeedSlotStatus GetStatus(Table& table, std::string_view name);
    static std::size_t PrefixEntries(Table& table);
    static FeedArchiveReader CompletedPrefix(Table& table, std::string_view name, FeedPosition after);
    static void EnableChunkForms(FeedArchiveReader& reader, std::size_t budget);
    static void SetEntryBudget(FeedArchiveReader& reader, std::size_t budget);
    using Continuation = std::shared_ptr<FeedArchiveReader::Continuation>;
    static void Continue(FeedArchiveReader& reader, Continuation saved,
        const std::shared_ptr<std::atomic<std::size_t>>& bytes, std::size_t limit);
    static Continuation FinishPass(FeedArchiveReader& reader);
    static std::shared_ptr<const FeedEntry> Next(FeedArchiveReader& reader, std::size_t& frame_budget,
        std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::time_point::max());
    static void Filter(FeedArchiveReader& reader, const FeedSlotFilters& filters);
    static void Retain(Table& table);
    static void SetHook(Table& table, FeedSlotTestHook* hook);
    // For a store opened without a table. The caller stops the worker first.
    static void SetHook(ChunkStore& store, FeedSlotTestHook* hook);
    static FeedSlots& Slots(ChunkStore& store);
    static void StageAck(Table& table, std::string_view name, FeedPosition position, const std::vector<std::uint16_t>& partitions = {});
    static bool StageAndFlushAck(Table& table, std::string_view name, FeedPosition position,
        const std::vector<std::uint16_t>& partitions);
    static bool FlushAcks(Table& table, bool force, std::chrono::steady_clock::time_point now);
};

// The Table owns this state across store replacements. The current manager's
// records mutex protects it; replacement drains leases and stops that manager.
struct FeedSlotAckState {
    // Slots without partitions, by name.
    std::map<std::string, std::uint64_t, std::less<>> pending;
    // Partitioned slots, by name and partition.
    std::map<std::pair<std::string, std::uint16_t>, std::uint64_t> partition_pending;
    // A definite pre-publication failure protects these slots' saved history
    // during the retry window. Both survive a worker restart.
    std::set<std::string, std::less<>> deferred;
    // The term of the leader that these acknowledgements were given to. 0
    // without a replication group.
    std::uint64_t term = 0U;
    std::optional<std::chrono::steady_clock::time_point> retry_until{};
    std::chrono::steady_clock::time_point flushed = std::chrono::steady_clock::now();
    // Only the current worker reads or changes the deadline. Stop joins it
    // before restart or store replacement, which preserves the deadline.
    std::chrono::steady_clock::time_point next_check = std::chrono::steady_clock::now();
    [[nodiscard]] bool empty() const noexcept { return pending.empty() && partition_pending.empty(); }
    void Erase(std::string_view name) noexcept {
        if (const auto found = pending.find(name); found != pending.end()) pending.erase(found);
        std::erase_if(partition_pending, [&](const auto& item) { return item.first.first == name; });
        if (const auto found = deferred.find(name); found != deferred.end()) deferred.erase(found);
        if (deferred.empty()) retry_until.reset();
    }
};

struct FeedSlotStatus {
    FeedPosition position{};
    std::uint64_t durable_watermark = 0U;
};

// What the checkpoints of many chunks still have to sync, so that they share the
// syncs of their directories and the others run side by side.
struct ArchiveSyncs {
    // Read once for all chunks, because a reader can pin the archive meanwhile.
    bool archive = false;
    // PrepareArchive goes over the chunks twice: a descriptor may name a base only
    // once that is durable. The first time it leaves out the descriptors of the
    // `linked` chunks. SyncArchive follows each time.
    enum class Step { kLink, kDescribe, kReady } step = Step::kLink;
    std::vector<ChunkCoord> linked{};
    bool archive_directory = false;
    std::unordered_set<std::string> files{};
    std::unordered_set<std::string> directories{};
};

// Store-owned state. The table stops its worker before pausing/replacing the
// feed or the store. Lock order is chunk -> publish -> files -> records; no
// operation holding records takes a chunk or publish lock.
//
// A table that a replication group manages takes its slots, their positions and
// losses only from the log. Its frontier is its applied revision, because the
// log keeps every applied frame, and nothing here syncs a WAL for it. The thread
// that applies the log needs the records, so no file work of such a table holds
// their lock while the table is open.
class FeedSlots {
  public:
    // With `wal_archive`, every checkpoint archives its WAL and retention
    // removes only segments the WAL archiver has staged.
    FeedSlots(ChunkStore& store, std::size_t max_bytes, std::chrono::milliseconds interval,
        bool interval_explicit, bool wal_archive);
    // Read-only admission before rollback/tail repair or alias removal.
    static void ValidateRecoveryAliases(const ChunkStore& store);
    ~FeedSlots();
    void Start(std::shared_ptr<ChangeFeed> feed);
    void Stop();
    // Feature activation calls this with table admission paused and the
    // slot worker stopped.
    void UseSharedDurability() noexcept;
    [[nodiscard]] bool active() const noexcept;
    [[nodiscard]] std::size_t max_bytes() const noexcept { return max_bytes_; }
    [[nodiscard]] bool ArchiveRequired() const noexcept;
    // Slots or pinned readers: the worker that syncs slots and retains runs.
    [[nodiscard]] bool WorkerRequired() const noexcept;
    // `partitions` is 1 for a slot without partitions, or 2 to 256.
    [[nodiscard]] FeedSlot Create(std::string_view name, std::uint64_t completed, bool if_not_exists = false, const FeedSlotFilters& filters = {},
        std::optional<std::string> owner = std::nullopt, std::uint32_t partitions = 1U);
    // Throws std::out_of_range when `slot` would not fit the records.
    void RequireRoom(const FeedSlotRecord& slot) const;
    // Records the first owner, or authorizes against the owner already on disk.
    [[nodiscard]] std::string BindOwner(std::string_view name, std::string user,
        const std::function<void(std::string_view)>& authorize_owner);
    void Drop(std::string_view name, bool if_exists = false);
    // The effect of an entry of the log on a closed table whose WAL and positions
    // are durable. A restart can repeat it. The new slot starts at `position`, a
    // revision that nothing else has. `Drop` with `if_exists` is the third one.
    void CreateDecided(FeedSlotRecord slot, std::uint64_t position);
    void SetDecidedOwner(std::string_view name, const std::string& owner);
    // Throws std::out_of_range when the records have no room for this owner.
    void RequireOwnerRoom(std::string_view name, const std::string& owner) const;
    void Advance(std::string_view name, FeedPosition position);
    void UseAckState(const std::shared_ptr<FeedSlotAckState>& state) noexcept { acknowledgements_ = state; }
    // For the given partitions of a partitioned slot; empty for all of them.
    // `term` is that of the leader the acknowledgement was given to. The first one
    // of a later term discards those of an earlier term.
    void StageAck(std::string_view name, FeedPosition position, const std::vector<std::uint16_t>& partitions = {},
        std::uint64_t term = 0U);
    // A delivery turn can retry staging after the current records operation.
    bool TryStageAck(std::string_view name, FeedPosition position, const std::vector<std::uint16_t>& partitions,
        std::uint64_t term = 0U);
    // Force a retiring member's accepted position without exposing a newly
    // staged ACK to the background batch before this handoff sees its result.
    bool PersistMemberAck(std::string_view name, FeedPosition position, const std::vector<std::uint16_t>& partitions);
    enum class AckFlush { kIdle, kPublished, kDeferred };
    AckFlush FlushAcks(bool force, std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now(),
        bool defer_unpublished = false);
    // What the leader of a group puts into its log: the positions acknowledged in
    // its term that the frontier covers, then with `check_limits`, which lists the
    // archive, the slots over their size limit once those positions apply.
    // Acknowledgements stay pending until ApplyProgress brings their positions, so
    // a caller that asks again before that gets them again.
    [[nodiscard]] std::vector<FeedSlotDecision> DecideProgress(std::uint64_t term = 0U, bool check_limits = true) const;
    // Applies decisions of the log to the records in memory. `applied` is the
    // table's revision after every entry before this one. Throws without a
    // change when a decision does not fit this table.
    void ApplyProgress(std::uint64_t applied, const std::vector<FeedSlotDecision>& decisions);
    // Makes the table's WAL durable, and then the positions that were applied
    // before the call. Removes the archive that they released.
    void MakeProgressDurable();
    [[nodiscard]] std::vector<FeedSlot> List(bool include_lost = false, std::string_view prefix = {},
        const std::function<void(std::size_t)>& reserve = {}) const;
    [[nodiscard]] FeedSlot Get(std::string_view name) const;
    // Returns only positions and reports an unavailable slot by exception.
    [[nodiscard]] FeedSlotStatus GetStatus(std::string_view name, const std::vector<std::uint16_t>& held = {}) const;
    // Slots, lost ones included.
    [[nodiscard]] std::size_t size() const;
    // The records in memory, which on a managed table can be ahead of the file.
    // With `keep_archive` and a slot that is not lost, retention removes
    // nothing while `archive` lives, so what these records need stays.
    struct Capture {
        FeedSlotRecords records{};
        std::shared_ptr<void> archive{};
    };
    [[nodiscard]] Capture CaptureRecords(bool keep_archive) const;
    [[nodiscard]] FeedArchiveReader Reader(FeedPosition after);
    [[nodiscard]] FeedArchiveReader ReaderCompletedPrefix(std::string_view slot_name, FeedPosition after);
    [[nodiscard]] FeedWalPrefixIndex& prefix_index() noexcept { return prefix_index_; }
    // Under the chunk and checkpoint publish locks. Returns the target WAL
    // path, or empty when this segment has no frames. With `shared` it syncs only
    // the new descriptor and notes the rest there.
    [[nodiscard]] std::filesystem::path PrepareArchive(ChunkCoord coord, ArchiveSyncs* shared = nullptr);
    // The archive directory first, so that no crash loses both names of a WAL that
    // moved there.
    void SyncArchive(ArchiveSyncs& shared);
    void Sync(std::uint64_t completed);
    // Removes the archive that no slot needs, a few files at a time, and lets
    // checkpoints go on in between.
    void Retain();
    // Hard-links each archived segment and its base descriptor not staged
    // yet into `directory` and syncs it; the segments then count as staged.
    // Returns how many segments it staged. `before_links` runs before the
    // first link, once `directory` exists.
    std::size_t StageForArchive(const std::filesystem::path& directory, const std::function<void()>& before_links);

  private:
    friend class Table;
    friend struct FeedSlotTestAccess;
    struct SyncTiming;
    // Under mutex_.
    [[nodiscard]] const FeedSlotRecord* LookupSlot(std::string_view name) const;
    [[nodiscard]] const FeedSlotRecord& FindSlot(std::string_view name) const;
    [[nodiscard]] const FeedSlotRecord& SlotForAck(std::string_view name, FeedPosition position) const;
    void StageAckLocked(std::string_view name, FeedPosition position, const std::vector<std::uint16_t>& partitions,
        std::uint64_t term);
    bool Persist(FeedSlotRecords next, bool rebuild_index = false, bool defer_unpublished = false);
    // The file part of Persist. False when the write was deferred.
    bool WriteRecords(const FeedSlotRecords& next, bool defer_unpublished);
    // The file holds `written` with the first `progress` applications.
    void RecordsWritten(const FeedSlotRecords& written, std::uint64_t progress) noexcept;
    void RequireLocalPositions() const;
    [[nodiscard]] std::vector<FeedSlotDecision> DecideAcks() const;
    // Drops acknowledgements that the records cover or cannot take any more.
    void SettleAcks();
    // Live slots of `records` that retain more than max_bytes_. Under the publish
    // lock.
    [[nodiscard]] std::vector<std::string> SlotsOverLimit(const FeedSlotRecords& records) const;
    void AdvanceFrontier(std::uint64_t applied);
    // The same for a store that can have failed.
    void RaiseFrontier(std::uint64_t applied);
    void Run();
    void Sync(std::uint64_t completed, bool periodic);
    bool SyncImpl(std::uint64_t completed, SyncTiming& timing, bool periodic);
    void RecoverAliases();
    // Archive bytes retained after each written position, from one listing.
    [[nodiscard]] std::vector<std::uint64_t> RetainedBytes(const std::vector<std::uint64_t>& positions) const;
    ChunkStore& store_;
    const std::size_t max_bytes_;
    // The replication log decides positions and losses.
    const bool managed_;
    const bool skip_periodic_flush_;
    bool fast_frontier_;
    std::chrono::milliseconds interval_;
    // Held for the slot file and the archive of a managed table instead of
    // mutex_, and before it.
    mutable std::mutex files_mutex_;
    mutable std::mutex mutex_;
    // Changes to the published records and name index hold both mutexes, in
    // this order. Status readers need only status_mutex_, with no filesystem
    // work under it.
    mutable std::mutex status_mutex_;
    FeedSlotRecords records_;
    // Indices into records_.slots in name order. Record rewrites preserve
    // vector order except for CREATE and DROP, which publish a new index.
    std::vector<std::size_t> slot_index_{};
    // The lowest live position in the file, or the maximum. Retention goes by
    // it, because a restart continues from the file. Under mutex_. On an open
    // managed table it changes only under files_mutex_ too.
    std::uint64_t durable_floor_ = std::numeric_limits<std::uint64_t>::max();
    // Applications of decisions that changed records_, and how many of them the
    // file has. Under mutex_.
    std::uint64_t progress_applied_ = 0U;
    std::uint64_t progress_written_ = 0U;
    FeedWalPrefixIndex prefix_index_;
    std::shared_ptr<FeedSlotAckState> acknowledgements_ = std::make_shared<FeedSlotAckState>();
    std::shared_ptr<std::atomic<std::size_t>> readers_;
    std::shared_ptr<ChangeFeed> feed_;
    std::mutex worker_mutex_;
    std::condition_variable worker_cv_;
    bool stop_ = true;
    // Owned by the current worker. Stop joins it before Start uses the saved deadline.
    std::optional<std::chrono::steady_clock::time_point> next_sync_{};
    std::thread worker_;
    std::atomic<FeedSlotTestHook*> hook_{nullptr};
    // Whether this store prepared the archive directory, syncing its parent.
    std::atomic<bool> archive_dir_prepared_{false};
    // Whether a pass synced every WAL and image; under the WAL barrier lock.
    bool synced_ = false;
    const bool wal_archive_;
    // Archived WAL file names the WAL archiver has staged; under mutex_.
    std::set<std::string> staged_;
};

}  // namespace chunkdb
