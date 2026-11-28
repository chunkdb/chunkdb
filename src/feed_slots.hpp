#pragma once

#include <atomic>
#include <condition_variable>
#include <chrono>
#include <mutex>
#include <map>
#include <set>
#include <thread>

#include "feed_slot_records.hpp"
#include "feed_prefix.hpp"

namespace chunkdb {
class ChangeFeed;
struct FeedSlotTestHook {
    enum class Point { kBeforeFlush, kBeforeSync, kBeforePersist, kAfterRetention, kFeedDisabled, kAfterAckPersist, kAfterDrain };
    virtual ~FeedSlotTestHook() = default;
    virtual void Run(Point point, std::uint64_t captured) = 0;
    // Only the diagnostic timestamps use this clock.
    virtual std::chrono::steady_clock::time_point SyncTime(std::chrono::steady_clock::time_point now) const noexcept { return now; }
    virtual std::chrono::steady_clock::duration AckRetentionElapsed(std::chrono::steady_clock::duration elapsed) noexcept { return elapsed; }
};
struct FeedSlotTestAccess {
    static void Sync(Table& table);
    static std::size_t PrefixEntries(Table& table);
    static FeedArchiveReader CompletedPrefix(Table& table, std::string_view name, FeedPosition after);
    static void EnableChunkForms(FeedArchiveReader& reader, std::size_t budget);
    static void SetEntryBudget(FeedArchiveReader& reader, std::size_t budget);
    static void Filter(FeedArchiveReader& reader, const FeedSlotFilters& filters);
    static void Retain(Table& table);
    static void SetHook(Table& table, FeedSlotTestHook* hook);
    static void StageAck(Table& table, std::string_view name, FeedPosition position);
    static bool FlushAcks(Table& table, bool force, std::chrono::steady_clock::time_point now);
};

// The Table owns this state across store replacements. The current manager's
// records mutex protects it; replacement drains leases and stops that manager.
struct FeedSlotAckState {
    std::map<std::string, std::uint64_t> pending;
    std::chrono::steady_clock::time_point flushed = std::chrono::steady_clock::now();
};

// Store-owned state. The table stops its worker before pausing/replacing the
// feed or the store. Lock order is chunk -> publish -> records; no operation
// holding records takes a chunk or publish lock.
class FeedSlots {
  public:
    // With `wal_archive`, every checkpoint archives its WAL and retention
    // removes only segments the WAL archiver has staged.
    FeedSlots(ChunkStore& store, std::size_t max_bytes, std::chrono::milliseconds interval, bool wal_archive = false);
    // Read-only admission before rollback/tail repair or alias removal.
    static void ValidateRecoveryAliases(const ChunkStore& store);
    ~FeedSlots();
    void Start(std::shared_ptr<ChangeFeed> feed);
    void Stop();
    [[nodiscard]] bool active() const noexcept;
    [[nodiscard]] std::size_t max_bytes() const noexcept { return max_bytes_; }
    [[nodiscard]] bool ArchiveRequired() const noexcept;
    // Slots or pinned readers: the worker that syncs slots and retains runs.
    [[nodiscard]] bool WorkerRequired() const noexcept;
    [[nodiscard]] FeedSlot Create(std::string_view name, std::uint64_t completed, bool if_not_exists = false, const FeedSlotFilters& filters = {},
        std::optional<std::string> owner = std::nullopt);
    // Records `owner` for a slot that has none; a recorded owner never changes.
    void BindOwner(std::string_view name, const std::string& owner);
    void Drop(std::string_view name, bool if_exists = false);
    void Advance(std::string_view name, FeedPosition position);
    void UseAckState(const std::shared_ptr<FeedSlotAckState>& state) noexcept { acknowledgements_ = state; }
    void StageAck(std::string_view name, FeedPosition position);
    bool FlushAcks(bool force, std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now());
    [[nodiscard]] std::vector<FeedSlot> List(bool include_lost = false) const;
    [[nodiscard]] FeedSlot Get(std::string_view name) const;
    // Slots, lost ones included.
    [[nodiscard]] std::size_t size() const;
    [[nodiscard]] FeedArchiveReader Reader(FeedPosition after);
    [[nodiscard]] FeedArchiveReader ReaderCompletedPrefix(std::string_view slot_name, FeedPosition after);
    [[nodiscard]] FeedWalPrefixIndex& prefix_index() noexcept { return prefix_index_; }
    // Under the chunk and checkpoint publish locks. Returns the target WAL
    // path, or empty when this segment has no frames.
    [[nodiscard]] std::filesystem::path PrepareArchive(ChunkCoord coord);
    void Sync(std::uint64_t completed);
    void Retain();
    // Hard-links each archived segment and its base descriptor not staged
    // yet into `directory` and syncs it; the segments then count as staged.
    // Returns how many segments it staged.
    std::size_t StageForArchive(const std::filesystem::path& directory);

  private:
    friend struct FeedSlotTestAccess;
    struct SyncTiming;
    void Persist(FeedSlotRecords next);
    void Run();
    bool SyncImpl(std::uint64_t completed, SyncTiming& timing);
    void RecoverAliases();
    // Archive bytes retained after each written position, from one listing.
    [[nodiscard]] std::vector<std::uint64_t> RetainedBytes(const std::vector<std::uint64_t>& positions) const;
    ChunkStore& store_;
    const std::size_t max_bytes_;
    const std::chrono::milliseconds interval_;
    mutable std::mutex mutex_;
    FeedSlotRecords records_;
    FeedWalPrefixIndex prefix_index_;
    std::shared_ptr<FeedSlotAckState> acknowledgements_ = std::make_shared<FeedSlotAckState>();
    std::shared_ptr<std::atomic<std::size_t>> readers_;
    std::shared_ptr<ChangeFeed> feed_;
    std::mutex worker_mutex_;
    std::condition_variable worker_cv_;
    bool stop_ = true;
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
