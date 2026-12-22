#pragma once

#include <atomic>
#include <deque>
#include <filesystem>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <vector>

#include "populated_index_format.hpp"

namespace chunkdb {

inline constexpr std::string_view kChunkIndexFileName = "chunkdb.index";

class CoordinateArtifactTestHook {
  public:
    virtual ~CoordinateArtifactTestHook() = default;
    virtual void BeforeStatus(const std::filesystem::path& path) = 0;
};
void SetCoordinateArtifactTestHook(CoordinateArtifactTestHook* hook) noexcept;

class CoordinatePublicationTestHook {
  public:
    virtual ~CoordinatePublicationTestHook() = default;
    // A write published a population change of `coord`: its revision and
    // then its populated flag.
    virtual void AfterPopulationChange(const ChunkCoord& coord) noexcept = 0;
};
void SetCoordinatePublicationTestHook(CoordinatePublicationTestHook* hook) noexcept;

// Consecutive coordinates of the index with an upper bound of their
// revisions, so a page of changes after a revision skips an unchanged run
// whole instead of visiting each coordinate in it.
// One cache line each, so writers raising neighbouring runs do not share one.
struct alignas(64) CoordinateRun {
    std::atomic<std::uint64_t> maximum_revision{0U};
    // The owning index mutex protects the boundary and the count.
    ChunkCoord first{};
    std::size_t nodes = 0U;
};

struct ChunkCoordinateNode {
    std::atomic<std::uint64_t> revision{0U};
    std::atomic<bool> populated{false};
    std::atomic<std::uint32_t> present_blocks{0U};
    // Serialized by this coordinate's checkpoint file ownership.
    std::uint64_t checkpoint_count_revision = 0U;
    std::uint32_t checkpoint_blocks = 0U;
    bool has_count_file = false;
    bool rewrite_count_file = false;
    [[nodiscard]] bool NeedsCheckpointCount(std::uint64_t at, std::size_t count) const noexcept {
        return rewrite_count_file || (at > checkpoint_count_revision && count != checkpoint_blocks);
    }
    // The owning index mutex protects this independently checked boundary.
    // On a serving writer, changes also hold the coordinate's chunk lock.
    std::optional<ChunkIndexRecord> retained_empty;
    [[nodiscard]] bool IsRetainedTombstone(std::uint64_t at) const noexcept {
        return retained_empty && retained_empty->kind == ChunkIndexKind::kDeleted && retained_empty->revision == at;
    }
    // Set and moved under the owning index mutex; a writer reads it after
    // storing the revision (sequentially consistent on both sides).
    std::atomic<CoordinateRun*> run{nullptr};
};

class ChunkCoordinateIndex;

struct CoordinateStatsDelta {
    std::int64_t chunks = 0;
    std::int64_t present_blocks = 0;
    std::int64_t tombstones = 0;
};

// The caller retains its pinned chunk and exclusive chunk lock until this
// reservation is published or destroyed; cache_slot is borrowed for that span.
class CoordinateReservation {
  public:
    CoordinateReservation() = default;
    CoordinateReservation(const CoordinateReservation&) = delete;
    CoordinateReservation& operator=(const CoordinateReservation&) = delete;
    CoordinateReservation(CoordinateReservation&& other) noexcept;
    CoordinateReservation& operator=(CoordinateReservation&& other) noexcept;
    ~CoordinateReservation();
    // A transaction accumulates deltas while it publishes member identities.
    void Publish(bool populated, std::uint64_t revision, std::size_t before, std::size_t after,
        CoordinateStatsDelta* transaction_delta = nullptr) noexcept;

  private:
    friend class ChunkCoordinateIndex;
    void Reset() noexcept;
    ChunkCoordinateIndex* owner_ = nullptr;
    ChunkCoordinateNode* node_ = nullptr;
    ChunkCoordinateNode** cache_slot_ = nullptr;
    ChunkCoord coord_{};
    bool inserted_ = false;
    std::set<ChunkCoord>::node_type live_node_;
};

struct CoordinatePage {
    std::vector<ChunkCoord> coords;
    bool more = false;
};

struct RecoveredCoordinateIdentity {
    ChunkCoord coord;
    std::uint64_t revision = 0U;
    bool populated = false;
    std::uint32_t present_blocks = 0U;
};

class ChunkCoordinateIndex {
  public:
    ChunkCoordinateIndex(std::filesystem::path root, const Geometry& geometry,
        StoreId table_id, bool read_only);
    // Publishes the empty inventory before its owning manifest or table name.
    static bool InitializeEmpty(const std::filesystem::path& root, const Geometry& geometry,
        const StoreId& table_id);
    [[nodiscard]] static std::optional<StoreId> UnpublishedEmptyIdentity(
        const std::filesystem::path& root, std::uint8_t dims);

    // Admission is read-only; repairs start only after all other structures pass.
    void CompleteRecovery();
    void AdmitUnlistedLog(const LargeChunkCoord& coord);
    void AdmitCount(const std::filesystem::path& path, const ChunkCoord& coord);
    void AdmitCountTemporary(std::filesystem::path path);
    // Candidate construction only; no request may use this owner yet.
    void ObserveRecovered(const ChunkCoord& coord, const ChunkState& state);
    void ObserveRecoveredIdentity(const RecoveredCoordinateIdentity& state);
    // Prepare every allocation and validate the complete publication before
    // atomically replacing only the changed nodes of a read-only index.
    void RefreshReadOnly(std::span<const RecoveredCoordinateIdentity> updates,
        const ChunkCoordinateIndex& retained, const std::function<void()>& validate);
    // A borrowed node is used only under its canonical chunk's exclusive lock.
    [[nodiscard]] ChunkCoordinateNode* Find(const ChunkCoord& coord);
    [[nodiscard]] bool IsPopulationCandidate(const ChunkCoord& coord) const;
    [[nodiscard]] CoordinateReservation Prepare(const ChunkCoord& coord, ChunkCoordinateNode** cache_slot);
    // Pages stop after `until` (inclusive) when it is given.
    [[nodiscard]] CoordinatePage Page(bool has_cursor, const ChunkCoord& cursor, std::size_t limit,
        std::optional<std::uint64_t> since = {}, const ChunkCoord* until = nullptr) const;
    // The coordinates populated at revision `snapshot`, with every write up to
    // it published: those populated now and those changed after it. A reader
    // checks each one against the snapshot.
    [[nodiscard]] CoordinatePage SnapshotPage(bool has_cursor, const ChunkCoord& cursor, std::size_t limit,
        std::uint64_t snapshot, const ChunkCoord* until = nullptr) const;
    // The first indexed coordinate at or after `from`, written or retained;
    // every coordinate a page can list is one.
    [[nodiscard]] bool FirstCoordinateFrom(const ChunkCoord& from, ChunkCoord* found) const;
    // Exclusive current-state preparation does not make a history promise.
    [[nodiscard]] CoordinatePage CurrentPage(bool has_cursor, const ChunkCoord& cursor, std::size_t limit) const;
    [[nodiscard]] std::vector<RecoveredCoordinateIdentity> CurrentIdentities(
        bool has_cursor, const ChunkCoord& cursor) const;
    [[nodiscard]] std::uint64_t CurrentRevision(const ChunkCoord& coord) const;
    [[nodiscard]] std::optional<ChunkCoord> LastIdentity() const;
    // Includes unwritten reservations so the cursor advances over at most
    // one page of map nodes even when none of them has a revision.
    [[nodiscard]] std::vector<RecoveredCoordinateIdentity> IndexBuildPage(
        const std::optional<ChunkCoord>& cursor, const ChunkCoord& last) const;
    [[nodiscard]] std::optional<ChunkIndexRecord> EmptyBoundary(const ChunkCoord& coord) const;
    [[nodiscard]] std::uint64_t maximum_recovered_revision() const noexcept { return maximum_recovered_revision_; }
    [[nodiscard]] std::uint64_t retained_deletion_floor() const noexcept { return deletion_floor_.load(std::memory_order_acquire); }
    [[nodiscard]] bool failed() const noexcept { return failed_.load(std::memory_order_acquire); }
    [[nodiscard]] bool has_written_identities() const noexcept { return any_written_.load(std::memory_order_acquire); }
    [[nodiscard]] std::uint64_t inventory_generation() const noexcept { return inventory_generation_.load(std::memory_order_acquire); }
    [[nodiscard]] std::uint64_t tombstone_count() const;
    [[nodiscard]] std::uint64_t populated_count() const;
    // True if this call installed a new deletion boundary.
    bool PublishTombstone(const ChunkIndexRecord& record);
    // Several with one sync for each coordinate log and one inventory, all or
    // none. The number of new boundaries.
    std::size_t PublishTombstones(std::span<const ChunkIndexRecord> records);
    [[nodiscard]] StoreCoordinateStats stats() const;
    [[nodiscard]] std::uint64_t present_blocks() const noexcept { return present_blocks_.load(std::memory_order_relaxed); }
    // A transaction calls this once after publishing all its members.
    void PublishStatsDelta(const CoordinateStatsDelta& delta) noexcept;
    // The caller owns the coordinate's checkpoint files and has published
    // the image identified by the record.
    void PublishCheckpointCount(ChunkCoordinateNode& node, const ChunkIndexRecord& record);
    // After the tombstone and its replication event have been published.
    void RemoveCheckpointCount(const ChunkCoord& coord, ChunkCoordinateNode* node);
    // Syncs each directory once.
    void RemoveCheckpointCounts(std::span<const ChunkIndexRecord> records);
    void Compact(std::uint64_t before, std::uint64_t completed_frontier);

  private:
    friend class CoordinateReservation;
    struct Shard {
        IndexInventoryEntry inventory;
        std::uint64_t observed_bytes = 0U;
        bool installed_replacement = false;
    };
    using Coordinates = std::map<ChunkCoord, ChunkCoordinateNode>;
    using Runs = std::map<ChunkCoord, CoordinateRun*>;
    void Check() const;
    // Run upkeep, under mutex_ once requests may use the index. A run splits
    // above kRunNodes; ReserveRunSplits makes the next `splits` splits
    // allocation-free, so attaching a node never throws.
    void ReserveRunSplits(std::size_t splits);
    void AttachRun(Coordinates::iterator at) noexcept;
    void DetachRun(ChunkCoordinateNode& node) noexcept;
    void SplitRun(Runs::iterator run) noexcept;
    // Under mutex_: visits in order, after `from` (from it when `inclusive`) or
    // from the start without `has_from`, each
    // coordinate whose revision exceeds `since`, skipping runs whose maximum
    // does not. Stops before a coordinate `visit` refuses, or once `budget`
    // runs and coordinates are examined, setting where to resume
    // (inclusive) in `resume` and returning true; returns false at the end or
    // past `until` (inclusive) when it is given.
    template <class Visit>
    bool WalkChanged(bool has_from, const ChunkCoord& from, bool inclusive, std::uint64_t since,
        std::size_t budget, ChunkCoord& resume, const ChunkCoord* until, Visit&& visit) const;
    void ReleaseReservation(CoordinateReservation& reservation) noexcept;
    void PublishPresentBlockDelta(std::int64_t delta) noexcept;
    void PublishReservation(CoordinateReservation& reservation, bool populated, std::uint64_t revision,
        std::size_t before, std::size_t after, CoordinateStatsDelta* transaction_delta) noexcept;
    // Checks the record against what the index holds. Null if the boundary is
    // there already. Requires publication_mutex_, as the next one does.
    [[nodiscard]] ChunkCoordinateNode* PrepareTombstone(const ChunkIndexRecord& record);
    void AppendRecords(std::span<const ChunkIndexRecord* const> records);
    void PublishInventory(const IndexInventoryHeader& header, std::span<const IndexInventoryEntry> entries);
    void AdmitLog(const Shard& shard, const std::filesystem::path& path, std::uint64_t cut);
    [[nodiscard]] std::filesystem::path LogPath(const LargeChunkCoord& coord) const;
    [[nodiscard]] std::filesystem::path StagePath(const LargeChunkCoord& coord) const;

    std::filesystem::path root_;
    const Geometry& geometry_;
    StoreId table_id_;
    bool read_only_;
    mutable std::mutex mutex_;
    Coordinates coordinates_;
    std::set<ChunkCoord> populated_;
    // Stats publish complete transaction deltas under mutex_ independently of scan membership.
    std::uint64_t populated_stats_count_ = 0U;
    // Lower boundary -> run; the first run starts at the lowest coordinate
    // and is never removed. Runs are reused, not freed: a writer may still
    // raise the maximum of a run its node just left, which only widens it.
    Runs runs_;
    std::deque<CoordinateRun> run_storage_;
    std::vector<CoordinateRun*> free_runs_;
    std::vector<Runs::node_type> spare_run_entries_;
    std::mutex publication_mutex_;
    IndexInventoryHeader inventory_;
    std::map<LargeChunkCoord, Shard> shards_;
    std::map<LargeChunkCoord, Shard> unlisted_;
    // Latest legacy live records, retained until a tombstone supersedes them.
    std::map<ChunkCoord, ChunkIndexRecord> retained_live_hints_;
    std::map<ChunkCoord, ChunkIndexRecord> recovered_count_records_;
    std::vector<std::filesystem::path> count_temporaries_;
    std::uint64_t maximum_recovered_revision_ = 0U;
    std::atomic<std::uint64_t> present_blocks_{0U};
    std::atomic<std::uint64_t> tombstones_{0U};
    std::atomic<std::uint64_t> deletion_floor_{0U};
    std::atomic<bool> failed_{false};
    std::atomic<std::uint64_t> inventory_generation_{0U};
    std::atomic<bool> any_written_{false};
};

}  // namespace chunkdb
