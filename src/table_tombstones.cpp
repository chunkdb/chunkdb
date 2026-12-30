#include "chunkdb/table_catalog.hpp"

#include <algorithm>
#include "chunk_coordinate_index.hpp"
#include "change_feed.hpp"
#include "chunk_store_internal.hpp"
#include "replication_group.hpp"
#include "replication_writes.hpp"
#include "statement_control.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"

namespace chunkdb {
namespace {

constexpr const char* kFenceTombstoneReopen = "tombstone compaction could not reopen it";
constexpr const char* kFenceTombstoneCompaction = "tombstone compaction failed during publication";

template <typename Fn>
class ScopeExit {
  public:
    explicit ScopeExit(Fn fn) : fn_(std::move(fn)) {}
    ScopeExit(const ScopeExit&) = delete;
    ScopeExit& operator=(const ScopeExit&) = delete;
    ~ScopeExit() { if (active_) fn_(); }
    void Dismiss() noexcept { active_ = false; }
  private:
    Fn fn_;
    bool active_ = true;
};
}

std::uint64_t TableCatalog::CompactTombstones(std::string_view name, std::uint64_t before, std::uint64_t leader_term) {
    RequireWritable("COMPACT TOMBSTONES");
    if (replication_group_ && replication_group_->writes)
        return replication_group_->writes->CompactTombstones(Require(name), before, leader_term);
    return CompactTableTombstones(Require(name), before, std::nullopt).value();
}

bool TableCatalog::ApplyReplicatedCompaction(const std::shared_ptr<Table>& table, std::uint64_t before,
    std::uint64_t revision) {
    RequireWritable("APPLY");
    return CompactTableTombstones(table, before, revision).has_value();
}

// `replicated` is the revision of the compaction, for a follower and for a
// member of a replication group that did not decide it.
std::optional<std::uint64_t> TableCatalog::CompactTableTombstones(const std::shared_ptr<Table>& table, std::uint64_t before,
    std::optional<std::uint64_t> replicated, const CompactionDecision& decide) {
    auto metadata = LockFeatureMetadataShared();
    std::unique_lock ddl(table->ddl_mutex_);
    if (!replicated && !decide) table->RequireLocalDdl("COMPACT TOMBSTONES");
    StopIndexBuild(*table);
    const auto options = table->Info().options;
    auto fence = PrepareFence(table, table->name_, kFenceTombstoneReopen);
    auto store = table->BeginExclusive();
    if (!store) throw TableNotFoundError("table was dropped");
    ScopeExit retire([&] { FenceTable(*table, options, std::move(fence)); store.reset(); });
    bool publication_started = false;
    try {
        std::lock_guard operations(operations_mutex_);
        migration_health_->Check();
        store->ThrowIfDurabilityPoisoned();
        if (store->allow_multiple_processes_)
            throw std::invalid_argument("tombstone compaction requires a single-process table");
        const auto completed = store->CompletedRevision();
        if (!completed) throw std::invalid_argument("tombstone compaction requires a writer frontier");
        if (replicated) {
            if (!store->RevisionsFromLog()) throw std::logic_error("APPLY into a table that is not a follower");
            if (before <= 1U || before > *replicated)
                throw std::invalid_argument("the compaction bound is outside the push's revisions");
            if (*completed >= *replicated) {
                table->EndExclusive(store, options);
                retire.Dismiss();
                return std::nullopt;
            }
            store->ReserveReplicatedRevision(*replicated);
        }
        // Everything below the source's revision is complete on a follower.
        auto frontier = replicated.value_or(*completed);
        // A replication log only takes a compaction that raises the floor. A
        // restart can find it done, but no chunk holds its revision.
        if (before <= 1U || frontier == 0U ||
            (decide && std::min(before - 1U, frontier) <= store->RetainedDeletionFloor())) {
            if (replicated && decide) {
                store->MakeAppliedDurable();
                (void)decide(*store, frontier);
                (void)store->ApplyReplicatedProgress(*replicated);
            }
            const auto floor = store->RetainedDeletionFloor();
            table->EndExclusive(store, options);
            retire.Dismiss();
            return floor;
        }
        if (decide) {
            // Every member compacts with one bound and one revision. The
            // decision names this change in the directory, and a restart then
            // takes every earlier write of the table for durable.
            store->MakeAppliedDurable();
            const auto [bound, revision] = decide(*store, frontier);
            before = bound;
            replicated = frontier = revision;
            store->ReserveReplicatedRevision(revision);
        }
        // From here a failure fences the table: a stop is no longer accepted,
        // and the reply is the compaction's real result.
        EnterStatementDecision();
        const auto unsynced = std::make_shared<ChunkStore::UnsyncedArtifacts>();
        store->HandOverUnsyncedOnClose(unsynced);
        publication_started = true;
        fence.mapped().reason = kFenceTombstoneCompaction;
        // A current WAL may omit the REQUIRED metadata initialized by an old
        // retained base. Publish complete durable current states before that
        // base can disappear, while each checkpoint owns its normal locks.
        // The table is closed since the barrier before a decision.
        if (!decide) store->WalBarrier();
        // The first frame that a replication group writes onto a deleted
        // chunk has all its columns, and the leader has collected the empty
        // chunks. Only a table with chunk columns can still have WALs from
        // before the group that need the old base.
        const bool replay_base = !store->managed_ || !store->geometry_.chunk_schema().columns.empty();
        bool have_cursor = false;
        ChunkCoord cursor{};
        while (replay_base) {
            const auto page = store->coordinate_index_->CurrentPage(have_cursor, cursor, kMaxChunkScanLimit);
            for (const auto& coord : page.coords) {
                auto chunk = store->TryGetLoadedChunk(coord);
                const bool artifact = std::filesystem::exists(ChunkDataPath(store->data_dir_, store->geometry_, coord)) ||
                    std::filesystem::exists(ChunkWalPath(store->data_dir_, store->geometry_, coord));
                if (!artifact && !chunk) continue;
                if (store->managed_ && (!store->coordinate_index_->EmptyBoundary(coord) ||
                        !std::filesystem::exists(ChunkWalPath(store->data_dir_, store->geometry_, coord)))) continue;
                if (!chunk) {
                    // Exclusive table ownership keeps this off-cache state
                    // canonical without consuming global container credit.
                    auto loaded = store->LoadChunkPayload(coord, true);
                    if (loaded.revision == 0U) continue;
                    BringChunkColumnsToSchema(store->geometry_, loaded.schema_version,
                        store->geometry_.chunk_schema().version, &loaded.chunk_columns);
                    BringToCurrentSchema(store->geometry_, loaded.schema_version, loaded.presence_bitmap,
                        &loaded.payload, &loaded.vars);
                    chunk = std::make_shared<ChunkStore::RegularChunk>(
                        std::move(loaded.payload), std::move(loaded.presence_bitmap));
                    chunk->vars = std::move(loaded.vars);
                    chunk->chunk_columns = std::move(loaded.chunk_columns);
                    chunk->version = loaded.revision;
                    chunk->written = true;
                    chunk->commit_time_ms = loaded.commit_time_ms;
                    chunk->wal_bytes = loaded.wal_bytes;
                    chunk->wal_header_written = loaded.wal_header_written;
                    chunk->wal_size_needs_probe = loaded.wal_header_written;
                }
                std::unique_lock lock(chunk->mutex);
                // Exclusive admission does not stop background checkpoints.
                store->AwaitChunkFilesLocked(lock, *chunk);
                if (!chunk->written) continue;
                if (!artifact) {
                    const auto retained = store->coordinate_index_->EmptyBoundary(coord);
                    if (retained && retained->revision == chunk->version &&
                        !ChunkPopulated(store->geometry_, chunk->presence_bitmap, chunk->chunk_columns.get())) continue;
                }
                if (!store->CheckpointChunk(coord, chunk, nullptr, nullptr, ChunkStore::CheckpointFailureLog::kCaller))
                    throw std::runtime_error("tombstone compaction could not checkpoint current state");
            }
            if (!page.more) break;
            have_cursor = true;
            cursor = page.coords.back();
        }
        const auto replication = store->replication_checkpoint_feed_;
        {
            // Collection cannot overlap staged decisions or their bracket.
            std::unique_lock maintenance(store->backup_maintenance_mutex_);
            std::unique_lock publication(store->checkpoint_publish_mutex_);
            ChunkStore::SnapshotGenerationWriteGuard snapshot(store.get());
            store->coordinate_index_->Compact(before, frontier);
            snapshot.Finish();
        }
        store.reset();
        if (unsynced->durability_failed_on_close)
            throw std::runtime_error("table durability failed while closing after tombstone compaction");
        store = OpenStore(table->name_, table->dir_, table->geometry().config(), 0U, options);
        store->AdoptUnsynced(*unsynced);
        // An ordinary store opens at its reserved ceiling, above every
        // revision it issued. As for a schema step, the event takes its
        // revision there, so a follower that applied it is at the source's.
        if (replication)
            replication->RecordCompaction(*store, std::min(before - 1U, frontier) + 1U, replicated);
        // The new follower store recovered the last commit's revision. As for
        // progress, a restart returns there and the source sends the
        // compaction again.
        if (replicated) (void)store->ApplyReplicatedProgress(*replicated);
        const auto floor = store->RetainedDeletionFloor();
        table->EndExclusive(store, options);
        retire.Dismiss();
        return floor;
    } catch (const std::exception& error) {
        if (publication_started) {
            retire.Dismiss();
            FenceTable(*table, options, std::move(fence));
            store.reset();
            ddl.unlock();
            metadata.unlock();
            try {
                LogMessage(LogLevel::kError, LogComponent::kStore,
                    "tombstone compaction failed; the table is fenced until RECOVER TABLE or a restart",
                    {{"table", table->name_}, {"error", error.what()}});
            } catch (const std::exception&) {
                // Preserve the compaction failure if logging also fails.
            }
        } else if (store) {
            // If resuming the old owner fails, the prepared fence closes admission.
            table->EndExclusive(store, options);
            retire.Dismiss();
        }
        throw;
    }
}

}  // namespace chunkdb
