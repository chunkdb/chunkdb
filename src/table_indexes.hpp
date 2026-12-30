#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <utility>

#include "chunk_store_internal.hpp"
#include "chunkdb/byte_budget.hpp"
#include "chunkdb/statement_mutex.hpp"
#include "secondary_index.hpp"
#include "statement_control.hpp"

namespace chunkdb {

inline constexpr std::size_t kTableIndexStageBytes = 64U * 1024U * 1024U;
// What the builds of all parts of a sharded table capture together, and how often one
// part is built because it reached a limit.
inline constexpr std::size_t kPartsCaptureBytes = 4U * kTableIndexStageBytes;
inline constexpr std::size_t kMaxPartBuilds = 4U;
// For the statement whose build did not live until its publication.
inline constexpr const char* kIndexBuildStopped = "the index build was stopped by another statement, by too many "
    "changes to the table since it began, or by a failed write to its files; repeat it when the table has fewer writes";
[[nodiscard]] std::size_t ReadOnlyIndexHandleLimit() noexcept;

struct StoreManifest;
struct TableIndexBuild;
struct ReadOnlyIndexCharge;
class IndexRecoveryError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

[[nodiscard]] IndexIdentity TableIndexIdentity(const StoreManifest& manifest, const TableIndexDefinition& definition);
[[nodiscard]] std::filesystem::path TableIndexDirectory(
    const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id);
[[nodiscard]] bool OwnsTableIndexDirectory(const std::filesystem::path& path, const StoreId& epoch, std::uint32_t id);
[[nodiscard]] bool OwnsTableIndexDirectory(const std::filesystem::path& path, const StoreId& epoch);
[[nodiscard]] bool TableIndexSlotAvailable(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id);
void RemoveOwnedTableIndex(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id);
// Invalidates the revision binding before an offline clock replacement.
void InvalidateTableIndexes(const std::filesystem::path& root, const StoreManifest& manifest);

class IndexLookupBusyError : public std::runtime_error {
  public:
    IndexLookupBusyError(const char* message, const char* reason) : std::runtime_error(message), reason_(reason) {}
    [[nodiscard]] const char* reason() const noexcept { return reason_; }
  private:
    const char* reason_;
};

[[nodiscard]] bool IndexFileResourceExhausted(const std::error_code& code);

// Bytes of a capture, also taken from the budget of the statement if it has one.
class CaptureCharge {
  public:
    explicit CaptureCharge(std::shared_ptr<ServerByteBudget> shared = {}) noexcept : shared_(std::move(shared)) {}
    CaptureCharge(CaptureCharge&& other) noexcept : shared_(std::move(other.shared_)), bytes_(std::exchange(other.bytes_, 0U)) {}
    CaptureCharge& operator=(CaptureCharge&& other) noexcept {
        std::swap(shared_, other.shared_);
        std::swap(bytes_, other.bytes_);
        return *this;
    }
    ~CaptureCharge() {
        if (shared_) shared_->Release(bytes_);
    }
    [[nodiscard]] std::size_t bytes() const noexcept { return bytes_; }
    // Another part of this one, without bytes yet.
    [[nodiscard]] CaptureCharge Part() const noexcept { return CaptureCharge(shared_); }
    [[nodiscard]] bool TryAdd(std::size_t bytes) noexcept {
        if (shared_ && !shared_->TryReserve(bytes)) return false;
        bytes_ += bytes;
        return true;
    }
    void Join(CaptureCharge& part) noexcept { bytes_ += std::exchange(part.bytes_, 0U); }

  private:
    std::shared_ptr<ServerByteBudget> shared_;
    std::size_t bytes_ = 0U;
};
// Which limit ended a capture.
enum class CaptureLimit : std::uint8_t { kNone, kTable, kStatement };

class TableSecondaryIndexes {
  public:
    explicit TableSecondaryIndexes(std::atomic<bool>& recovery) : recovery_required(recovery) {}
    struct Index {
        std::size_t column = 0U;
        std::uint32_t id = 0U;
        std::uint32_t prefix = 0U;
        std::unique_ptr<SecondaryIndex> layers{};
        std::optional<std::stop_source> build_stop{};
        // Charged under mutation admission across both listed and resident capture.
        CaptureCharge captured{};
        // Of the build, set before its stop.
        std::shared_ptr<std::atomic<CaptureLimit>> reached{};
    };
    // Declared before the layers so their buffers and handles close before
    // the reservation returns to the process-wide cache.
    std::shared_ptr<ReadOnlyIndexCharge> read_only_charge{};
    std::vector<Index> indexes{};
    std::size_t staging_budget = kTableIndexStageBytes;
    std::size_t capture_budget = kTableIndexStageBytes;
    // Take this before the mutation's chunk locks. WAL stream admission may
    // need a chunk lock another indexed writer would otherwise be holding.
    StatementMutex staging;
    // Written under both staging and mutex. Readers hold either lock.
    // Advances on each published indexed mutation,
    // including one whose new key was absent from a reader's candidates.
    std::uint64_t published = 0U;
    // Protects the layers during flush, admission, disk preparation and
    // publication. Resident key encoding and WAL I/O happen outside it.
    std::mutex mutex;
    std::atomic<bool>& recovery_required;
    // A reader can reopen its cached files after detecting damage. Writer
    // recovery uses the store-wide fence above.
    std::atomic<bool> read_only_failed{false};
#ifdef CHUNKDB_FAILPOINTS
    std::atomic<const std::function<void()>*> before_admission_for_tests{nullptr};
#endif
    void NoteFailedLayersLocked() noexcept;
    void FlushLocked(ChunkStore& store, bool include_capture = true);
};

struct ReadOnlyIndexLookup {
    std::shared_ptr<TableSecondaryIndexes> owner{};
    std::pair<std::uint64_t, std::uint64_t> generation{};
};

struct ReadOnlySecondaryIndexes {
    struct Slot {
        std::weak_ptr<TableSecondaryIndexes> owner{};
        std::pair<std::uint64_t, std::uint64_t> generation{};
        std::optional<std::uint64_t> changes_cursor{};
        IndexManifest manifest{};
    };
    ~ReadOnlySecondaryIndexes();
    StatementMutex mutex;
    std::array<Slot, kMaxTableIndexes> slots{};
};

struct TableIndexBuild {
    TableIndexDefinition definition{};
    std::weak_ptr<ChunkStore> store_owner{};
    std::stop_source stop{};
    std::atomic<std::uint64_t> chunks_done{0U};
    std::atomic<std::uint64_t> chunks_total{0U};
    // A replicated change publishes this build, so nobody else may discard it.
    std::atomic<bool> taken{false};
    // A change from a replication log stopped this build, which is no failure.
    std::atomic<bool> interrupted{false};
    // A statement ended the index and not only this build, so no other one follows.
    std::atomic<bool> dropped{false};
    // One for the builds of all parts of a sharded table.
    std::shared_ptr<ServerByteBudget> capture_budget{};
    const std::shared_ptr<std::atomic<CaptureLimit>> reached = std::make_shared<std::atomic<CaptureLimit>>(CaptureLimit::kNone);
    mutable std::mutex mutex;
    std::condition_variable_any completed;
    // The scan is over, and its pin about to go.
    bool scanned = false;
    // The table no longer captures for this build.
    bool finished = false;
    // What the scan left for the publication: a base or a failure.
    SecondaryIndex::BuildBase base{};
    std::exception_ptr failure{};

    // kFailed also if the capture stopped or the table closed after the scan.
    enum class State { kScanning, kReady, kFailed };
    [[nodiscard]] State state() const;
    // Whether the build ended only because it had to wait for others too long, or because
    // the others took the common budget. A new one can then do better.
    [[nodiscard]] bool Outgrown() const;
    void EndScan(SecondaryIndex::BuildBase scanned_base, std::exception_ptr scan_failure);
    // False if `stopped` ended the wait first.
    [[nodiscard]] bool AwaitScan(std::stop_token stopped);
    [[nodiscard]] SecondaryIndex::BuildBase Scan(ChunkStore& store, const std::optional<ChunkCoord>& last,
        const std::filesystem::path& directory, std::uint64_t generation);
};

[[nodiscard]] TableSecondaryIndexes::Index PrepareTableIndexBuild(
    const std::filesystem::path& root, const StoreManifest& manifest, const ChunkLayout& layout, const TableIndexBuild& build);
void RemoveTableIndexBuildWorkspace(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id);
#ifdef CHUNKDB_FAILPOINTS
enum class IndexBuildTestPoint { kAfterChunk, kAfterScan, kEvictionDrainContended, kBeforeMaintenanceRestart };
using IndexBuildTestHook = std::function<void(IndexBuildTestPoint, std::stop_token)>;
void SetIndexBuildHookForTests(const IndexBuildTestHook* hook) noexcept;
void RunIndexBuildHookForTests(IndexBuildTestPoint point, std::stop_token stopped);
#endif

// Select the write path before any chunk locks. The unindexed specialization
// reuses this decision through commit and inline checkpointing.
template <typename Mutation>
decltype(auto) ChunkStore::WithSecondaryIndexMutation(Mutation&& mutation, bool writes) {
    if (auto* indexes = secondary_indexes_.get(); indexes != nullptr && writes) {
        const auto admission = LockSecondaryIndexMutation(*indexes);
        return mutation.template operator()<true>();
    }
    return mutation.template operator()<false>();
}

// A directory transaction prepares every table before publishing any layer.
// The caller holds mutation admission until publication or destruction.
struct PreparedTableIndexes {
    TableSecondaryIndexes* owner = nullptr;
    TableSecondaryIndexes::Index* capture = nullptr;
    CaptureCharge charge{};
    std::vector<SecondaryIndex::PreparedChunk> captured;
    std::vector<SecondaryIndex::PreparedChunk> prepared;
    std::vector<SecondaryIndex::PreparedRun> runs;

    void Publish() noexcept {
        std::lock_guard lock(owner->mutex);
        for (auto& run : runs) run.Publish();
        for (auto& update : prepared) update.Publish();
        if (!captured.empty() && !capture->build_stop->stop_requested()) {
            for (auto& update : captured) update.Publish();
            capture->captured.Join(charge);
        }
        ++owner->published;
    }
};

template <bool Indexed, typename Visit, typename Commit>
ChunkStore::IndexCheckpoint ChunkStore::CommitWithSecondaryIndexes(std::uint64_t revision, Visit&& visit, Commit&& commit) {
    if constexpr (!Indexed) {
        commit([]() noexcept {});
        return &ChunkStore::SkipSecondaryIndexFlush;
    } else {
        PreparedTableIndexes updates;
        PrepareSecondaryIndexes(revision, visit, updates);
        commit([&]() noexcept { updates.Publish(); });
        return &ChunkStore::FlushKnownSecondaryIndexes;
    }
}

template <typename Visit>
void ChunkStore::PrepareSecondaryIndexes(std::uint64_t revision, Visit&& visit, PreparedTableIndexes& result) {
    auto* const owner = secondary_indexes_.get();
    result.owner = owner;
    std::size_t bytes = 0U;
    std::size_t chunks = 0U;
    const auto& layout = geometry_.layout();
    const auto budget = owner->staging_budget;
    // DDL keeps the single build last. A checkpoint may cancel it, but
    // cannot change the vector while this mutation holds a table lease.
    auto ready = std::span(owner->indexes);
    auto* const capture = ready.back().build_stop ? &ready.back() : nullptr;
    if (capture) ready = ready.first(ready.size() - 1U);
    const auto remaining_capture = capture && !capture->build_stop->stop_requested()
        ? owner->capture_budget - std::min(capture->captured.bytes(), owner->capture_budget) : 0U;
    result.capture = capture;
    std::size_t capture_bytes = 0U;
    visit([&](const ChunkCoord&, const std::vector<std::uint8_t>& presence,
              const std::vector<std::uint8_t>&, const ChunkVars& vars) {
        ++chunks;
        if (bytes >= budget && capture_bytes >= remaining_capture) return;
        const auto present = PresentBlockCount(presence);
        for (const auto& index : ready) {
            if (bytes >= budget) break;
            const auto entries = index.layers->StagingEntries(present, vars);
            bytes += std::min(budget - bytes, SecondaryIndex::StageBytes(entries, index.layers->key_bytes()));
        }
        if (capture_bytes < remaining_capture) {
            const auto entries = capture->layers->StagingEntries(present, vars);
            capture_bytes += std::min(remaining_capture - capture_bytes,
                SecondaryIndex::StageBytes(entries, capture->layers->key_bytes()));
        }
    });
    RequireSecondaryIndexWrite(*owner, bytes);
    auto& captured = result.captured;
    if (capture && chunks != 0U && !capture->build_stop->stop_requested()) {
        result.charge = capture->captured.Part();
        const auto limit = capture_bytes == remaining_capture ? CaptureLimit::kTable
            : result.charge.TryAdd(capture_bytes) ? CaptureLimit::kNone : CaptureLimit::kStatement;
        if (limit != CaptureLimit::kNone) {
            capture->reached->store(limit);
            capture->build_stop->request_stop();
        } else {
            captured.reserve(chunks);
            visit([&](const ChunkCoord& coord, const std::vector<std::uint8_t>& presence,
                      const std::vector<std::uint8_t>& payload, const ChunkVars& vars) {
                CheckStatementCancellation();
                auto entries = ChunkIndexEntries(layout, capture->column, capture->prefix, coord, presence, payload, vars,
                    capture->layers->StagingEntries(PresentBlockCount(presence), vars));
                captured.push_back(capture->layers->PrepareChunk(coord, revision, std::move(entries)));
            });
        }
    }
    if (bytes == budget) {
        auto& runs = result.runs;
        runs.reserve(ready.size());
        {
            std::lock_guard lock(owner->mutex);
            try {
                for (const auto& index : ready) {
                    runs.push_back(index.layers->PrepareRun(revision, chunks, [&](const auto& emit) {
                        visit([&](const ChunkCoord& coord, const std::vector<std::uint8_t>& presence,
                                  const std::vector<std::uint8_t>& payload, const ChunkVars& vars) {
                            emit(coord, presence, payload, vars);
                        });
                    }, this));
                }
            } catch (const std::exception&) {
                owner->NoteFailedLayersLocked();
                throw;
            }
        }
        return;
    }
    auto& prepared = result.prepared;
    prepared.reserve(chunks * ready.size());
    if (!ready.empty()) {
        visit([&](const ChunkCoord& coord, const std::vector<std::uint8_t>& presence,
                  const std::vector<std::uint8_t>& payload, const ChunkVars& vars) {
            CheckStatementCancellation();
            const auto present = PresentBlockCount(presence);
            for (const auto& index : ready) {
                auto entries = ChunkIndexEntries(layout, index.column, index.prefix, coord, presence, payload, vars,
                    index.layers->StagingEntries(present, vars));
                prepared.push_back(index.layers->PrepareChunk(coord, revision, std::move(entries)));
            }
        });
    }
}

}  // namespace chunkdb
