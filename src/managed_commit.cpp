#include <algorithm>
#include <chrono>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "change_feed.hpp"
#include "checkpoint.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/change_feed.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "feature_flags.hpp"
#include "feed_slots.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "statement_control.hpp"
#include "txn_block_rows.hpp"
#include "txn_stage.hpp"
#include "wal_replay.hpp"
#include "wal_writer.hpp"

// Commits of a replication group with synchronous writes
// (docs/design/SYNCHRONOUS_WRITES.md). A commit is one native WAL frame for each
// changed chunk, decided on the leader and applied unchanged by every member.
namespace chunkdb {
namespace {

// A frame without its revision, which only the log order gives.
struct ManagedFrame {
    std::size_t table = 0U;
    std::unique_ptr<WalFrameBuilder> builder{};
};

// A chunk without content has revision 0 here. Members can remember its
// deletion differently, but they agree that it is empty.
template <class Chunk>
std::uint64_t ContentRevision(const Geometry& geometry, const Chunk& chunk) {
    return ChunkPopulated(geometry, chunk.presence_bitmap, chunk.chunk_columns.get()) ? chunk.version : 0U;
}

template <class Chunk>
ChunkState CopyChunk(const Chunk& chunk) {
    return {.version = chunk.version, .payload = chunk.payload, .presence_bitmap = chunk.presence_bitmap,
        .vars = chunk.vars, .written = chunk.written, .commit_time_ms = chunk.commit_time_ms,
        .chunk_columns = chunk.chunk_columns};
}

[[noreturn]] void Diverged(const ChunkStore& store, const ChunkCoord& coord, const std::string& detail) {
    throw std::runtime_error("table " + store.data_dir().filename().string() + ", chunk (" + std::to_string(coord.x) +
        "," + std::to_string(coord.y) + "," + std::to_string(coord.z) +
        ") differs from the replication log: " + detail);
}

}  // namespace

std::uint64_t ChunkStore::ManagedContentRevision(const ChunkCoord& coord) {
    const auto chunk = GetOrLoadRegularChunk(coord);
    const auto lock = LockStatementChunkShared(chunk->mutex);
    return ContentRevision(geometry_, *chunk);
}

std::uint64_t ChunkStore::ManagedRevisionFloor() const noexcept {
    return std::max(managed_clock_floor_, version_clock_.load(std::memory_order_seq_cst));
}

void ChunkStore::StageManagedCommit(ReplicationWrites& writes, ManagedCommit& commit) {
    auto& tables = commit.tables;
    const auto* metadata = CurrentWriteMetadata();
    TxnGroupPlan planned(tables);
    if (!PlanTransactionGroup(planned, tables, commit.deadline, metadata, commit.request != nullptr, nullptr,
            /*managed=*/true))
        return;
    if (planned.member_count == 0U) {
        // Nothing to replicate: the current revision is the answer.
        for (auto& table : tables)
            if (table.edit) table.edit->applied = true;
        return;
    }

    const auto writers = std::count_if(tables.begin(), tables.end(), [](const TxnGroupTable& table) { return table.writer; });
    std::unique_lock order(writes.order_mutex_, std::defer_lock);
    WriteEntry entry{.txn = 0U, .created_ms = UnixMillisNow(), .user = std::string(CurrentWriteUser())};
    if (writers > 1 || commit.request) {
        // The frames name the transaction, so its number comes first.
        order.lock();
        entry.txn = writes.NextTxn();
    }
    if (commit.request) entry.request = *commit.request;
    const auto identity = TransactionGroupIdentity(planned, tables, entry.txn);

    // The frames keep pointers into the entry until they are finished.
    entry.tables.reserve(tables.size());
    std::vector<ManagedFrame> frames;
    frames.reserve(planned.member_count);
    for (std::size_t i = 0U; i < tables.size(); ++i) {
        if (!tables[i].writer) continue;
        auto& store = *tables[i].store;
        auto& part = *planned.parts[i];
        auto& plan = part.plan;
        auto& output = entry.tables.emplace_back();
        output.epoch = store.store_id_;
        output.name = tables[i].name;
        output.chunks.reserve(plan.changes.size());
        const auto& layout = store.geometry_.layout();
        const auto user = (store.features_.incompat & kFeatureFeedSlots) != 0U
            ? std::optional<std::string_view>(entry.user) : std::nullopt;
        // A stamped or timed write took its time before its checks.
        const bool timed = plan.commit_time_ms != 0U;
        for (const auto& change : plan.changes) {
            const auto& chunk = *change.target->chunk;
            if (!timed) plan.commit_time_ms = store.NextCommitTimeMs(chunk);
            auto& member = output.chunks.emplace_back();
            member.coord = change.target->coord;
            member.before_revision = ContentRevision(store.geometry_, chunk);
            std::optional<ChunkState> rows;
            if (change.write == nullptr) {
                // The rows of an open transaction, on the chunk as it is now.
                rows = CopyChunk(chunk);
                for (const auto& row : plan.rebase->rows)
                    if (row.key.chunk == member.coord) OverlayTxnBlockRow(layout, *rows, row.key.index, row.after);
                rows->written = true;
                if (!rows->chunk_columns) rows->chunk_columns = store.geometry_.default_chunk_columns();
            }
            const auto& state = change.write != nullptr ? change.write->state : *rows;
            const bool first = &change == &plan.changes.front();
            auto builder = std::make_unique<WalFrameBuilder>(&member.frame, layout.schema().version,
                std::vector<std::uint8_t>{}, user, false, first ? part.metadata.message : nullptr,
                first ? part.metadata.tag : nullptr, first ? std::span<const std::uint8_t>(identity) : std::span<const std::uint8_t>{});
            AppendDiffSpans(builder.get(), 0U, chunk.payload, state.payload);
            AppendDiffSpans(builder.get(), store.geometry_.ChunkPayloadBytes(), chunk.presence_bitmap, state.presence_bitmap);
            AppendVarDiff(builder.get(), chunk.vars, state.vars);
            // A member can hold an empty chunk without its columns.
            const auto* columns = state.chunk_columns.get();
            if (columns != nullptr && (member.before_revision == 0U || !chunk.chunk_columns ||
                    columns->bytes != chunk.chunk_columns->bytes))
                builder->AppendChunkColumns(*columns);
            if (builder->record_count() == 0U)
                builder->AppendSpan(static_cast<std::uint32_t>(store.geometry_.ChunkPayloadBytes()),
                    state.presence_bitmap.data(), state.presence_bitmap.size());
            frames.push_back({entry.tables.size() - 1U, std::move(builder)});
        }
        output.commit_time_ms = plan.changes.empty() ? 0U : plan.commit_time_ms;
    }

    if (!order.owns_lock()) order.lock();
    std::size_t written = 0U;
    for (const auto& table : tables) {
        if (!table.writer) continue;
        auto& output = entry.tables[written++];
        if (!output.chunks.empty()) output.revision = writes.NextRevision(*table.store);
        if (!table.statement) continue;
        std::vector<ChunkCoord> changed;
        changed.reserve(output.chunks.size());
        for (const auto& chunk : output.chunks) changed.push_back(chunk.coord);
        table.statement->reply(table.store->ReportedVersion(output.revision), changed);
    }
    for (auto& frame : frames) {
        const auto& table = entry.tables[frame.table];
        (void)frame.builder->Finish(table.revision, table.commit_time_ms);
    }
    writes.Stage(commit, entry);
}

void ChunkStore::ApplyManagedCommit(std::span<ChunkStore* const> stores, const WriteEntry& entry, bool redo,
    std::vector<std::pair<StoreId, ChunkCoord>>* emptied) {
    const ScopedWriteUser user(entry.user);
    const auto count = entry.tables.size();
    if (stores.size() != count) throw std::logic_error("a replicated write has another number of tables");
    std::vector<std::unique_lock<StatementMutex>> admissions;
    std::pmr::vector<TxnStage::Target> targets;
    std::vector<std::vector<TxnChunkWrite>> writes(count);
    std::size_t chunks = 0U;
    for (std::size_t i = 0U; i < count; ++i) {
        const auto& table = entry.tables[i];
        if (table.chunks.empty()) continue;
        auto& store = *stores[i];
        if (!store.managed_ || store.access_mode_ != AccessMode::kReadWrite || store.store_id_ != table.epoch)
            throw std::logic_error("a replicated write names a table this member does not manage");
        store.ThrowIfDurabilityPoisoned();
        if (store.secondary_indexes_) admissions.push_back(LockSecondaryIndexMutation(*store.secondary_indexes_));
        writes[i].resize(table.chunks.size());
        for (std::size_t c = 0U; c < table.chunks.size(); ++c)
            targets.push_back(TxnStage::Target{.coord = table.chunks[c].coord, .write = c, .chunk = nullptr, .store = &store});
        chunks += table.chunks.size();
    }
    TxnStage::HeldLocks locks(std::pmr::get_default_resource());
    TxnStage::Lock(targets, locks, std::chrono::steady_clock::now() + std::chrono::hours(24));

    // Every frame is validated and applied to a private state first.
    std::vector<std::unique_ptr<TxnStage>> plans(count);
    std::vector<std::optional<PreparedTableIndexes>> indexes(count);
    std::size_t offset = 0U;
    for (std::size_t i = 0U; i < count; ++i) {
        const auto& table = entry.tables[i];
        if (table.chunks.empty()) continue;
        auto& store = *stores[i];
        auto& plan = *(plans[i] = std::make_unique<TxnStage>(std::pmr::get_default_resource()));
        plan.targets = std::span(targets).subspan(offset, table.chunks.size());
        offset += table.chunks.size();
        plan.changes.reserve(table.chunks.size());
        for (std::size_t c = 0U; c < table.chunks.size(); ++c) {
            const auto& target = plan.targets[c];
            const auto& chunk = *target.chunk;
            const auto& member = table.chunks[c];
            if (target.store != &store || target.coord != member.coord) throw std::logic_error("unordered replicated write");
            if (redo && chunk.version >= table.revision) {
                // The stopped process may have left this frame without a
                // sync, and the applied position will cover it.
                store.NoteUnsyncedFile(ChunkWalPath(store.data_dir_, store.geometry_, member.coord));
                store.NoteUnsyncedDir(ChunkWalPath(store.data_dir_, store.geometry_, member.coord).parent_path());
                continue;
            }
            if (const auto held = ContentRevision(store.geometry_, chunk); held != member.before_revision)
                Diverged(store, member.coord, "it has revision " + std::to_string(held) + ", the write follows " +
                    std::to_string(member.before_revision));
            auto& write = writes[i][c];
            write.coord = member.coord;
            write.state = CopyChunk(chunk);
            const auto frame = ReplayFeedFrame(member.frame, store.geometry_, &write.state, store.features_);
            if (frame.revision != table.revision || frame.commit_time_ms != table.commit_time_ms)
                Diverged(store, member.coord, "its frame has another identity");
            plan.changes.push_back(TxnStage::Change{.target = &target, .write = &write});
            plan.changes.back().bytes = member.frame;
        }
        if (plan.changes.empty()) continue;

        // Everything that can fail without touching a file.
        const ScopedDurabilitySync sync(store.durability_sync_state_.get());
        store.ReserveReplicatedRevision(table.revision);
        plan.version = table.revision;
        plan.commit_time_ms = table.commit_time_ms;
        // A snapshot can still open at the old clock.
        plan.keep_states = true;
        plan.feed.emplace(store);
        plan.feed->Version(plan.version);
        for (auto& change : plan.changes) {
            auto& chunk = *change.target->chunk;
            change.before_count = chunk.present_blocks;
            change.native_bytes = change.bytes.size() +
                (chunk.wal_header_written ? 0U : ChunkWalHeaderBytes(store.geometry_.dims()));
            change.keep.coordinate = store.coordinate_index_->Prepare(change.target->coord, &chunk.coordinate_node);
            plan.feed->Before(change.target->coord, chunk.payload, chunk.presence_bitmap, chunk.vars,
                chunk.chunk_columns.get(), chunk.written);
            plan.feed->Capture(change.bytes, change.bytes.size());
            change.keep.node = TxnHistory::Reserve(change.target->coord, plan.version, ChunkState{});
        }
        if (store.secondary_indexes_)
            store.PrepareSecondaryIndexes(plan.version, [&](const auto& visit) { plan.VisitIndexes(visit); },
                indexes[i].emplace());
    }

    // The log holds the decision, so no intent is needed: a restart finds the
    // chunks that have the revision and applies the rest again. The frames
    // go out without a sync for the same reason.
    for (std::size_t i = 0U; i < count; ++i) {
        if (!plans[i]) continue;
        auto& store = *stores[i];
        const ScopedDurabilitySync sync(store.durability_sync_state_.get());
        for (auto& change : plans[i]->changes) {
            auto& chunk = change.target->chunk;
            if (!chunk->wal_batch.empty()) throw std::logic_error("a managed chunk has a staged local write");
            chunk->wal_batch = std::move(change.bytes);
            chunk->pending_wal_flush_updates = 1U;
            try {
                store.FlushWalBatch(change.target->coord, chunk, /*force_sync=*/false, /*allow_pool=*/chunks == 1U);
            } catch (const std::exception&) {
                chunk->wal_batch.clear();
                chunk->pending_wal_flush_updates = 0U;
                throw;
            }
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_WRITE_AFTER_FRAME_ONCE");
        }
    }

    // As for a follower's group: the clocks first, every producer bound held
    // until all tables have published.
    for (std::size_t i = 0U; i < count; ++i) {
        if (!plans[i]) continue;
        auto& store = *stores[i];
        const auto next = entry.tables[i].revision + 1U;
        if (store.version_clock_.load(std::memory_order_seq_cst) < next)
            store.version_clock_.store(next, std::memory_order_seq_cst);
        // A later leader must not give a commit an earlier time.
        auto last = store.last_commit_time_ms_.load(std::memory_order_relaxed);
        while (last < entry.tables[i].commit_time_ms && !store.last_commit_time_ms_.compare_exchange_weak(
                last, entry.tables[i].commit_time_ms, std::memory_order_relaxed, std::memory_order_relaxed)) {}
        plans[i]->keep_states = store.txn_history_->OpenCount() > 0U;
    }
    for (std::size_t i = 0U; i < count; ++i) {
        if (!plans[i] || plans[i]->changes.empty()) continue;
        if (indexes[i]) indexes[i]->Publish();
        stores[i]->PublishTxnStage(*plans[i], nullptr);
        if (!emptied) continue;
        for (const auto& change : plans[i]->changes) {
            const auto& chunk = *change.target->chunk;
            if (!ChunkPopulated(stores[i]->geometry_, chunk.presence_bitmap, chunk.chunk_columns.get()))
                emptied->emplace_back(stores[i]->store_id_, change.target->coord);
        }
    }
    for (const auto& plan : plans)
        if (plan && plan->feed) plan->feed->Commit();
    locks.Release();
    for (const auto& plan : plans)
        if (plan) plan->feed.reset();
    admissions.clear();

    for (std::size_t i = 0U; i < count; ++i) {
        if (!plans[i]) continue;
        auto& store = *stores[i];
        const ScopedDurabilitySync sync(store.durability_sync_state_.get());
        for (const auto& change : plans[i]->changes) {
            try {
                const auto& chunk = change.target->chunk;
                std::unique_lock lock(chunk->mutex);
                if (!store.BackgroundRelaxedCheckpoints()) store.AwaitChunkFilesLocked(lock, *chunk);
                store.MaybeCheckpointChunk(change.target->coord, chunk, &ChunkStore::FlushSecondaryIndexes);
            } catch (const std::exception& error) {
                LogMessage(LogLevel::kWarn, LogComponent::kRecovery,
                    "replicated write kept its WAL after a checkpoint failure", {{"error", error.what()}});
            }
        }
    }
}

bool ChunkStore::UncollectedDeletion(const ChunkCoord& coord, std::uint64_t* version, std::uint64_t* commit_time_ms) {
    const auto chunk = GetOrLoadRegularChunk(coord);
    std::unique_lock lock(chunk->mutex);
    if (!chunk->written || chunk->version == 0U ||
            ChunkPopulated(geometry_, chunk->presence_bitmap, chunk->chunk_columns.get()))
        return false;
    const auto retained = coordinate_index_->EmptyBoundary(coord);
    if (retained && retained->kind == ChunkIndexKind::kDeleted && retained->revision == chunk->version) return false;
    *version = chunk->version;
    *commit_time_ms = chunk->commit_time_ms;
    return true;
}

bool ChunkStore::ApplyManagedCollection(const MaintenanceEntry& entry) {
    if (!managed_ || access_mode_ != AccessMode::kReadWrite || store_id_ != entry.epoch)
        throw std::logic_error("a replicated collection names a table this member does not manage");
    ThrowIfDurabilityPoisoned();
    ReserveReplicatedRevision(entry.last_revision());
    // A tombstone hides what its chunk was before the frames of the live WAL,
    // and the archive of a slot needs that. A repeat finds it there.
    // The syncs are shared, because the entries behind this one wait for them.
    ArchiveSyncs shared;
    shared.archive = feed_slots_->ArchiveRequired();
    if (shared.archive) {
        const ScopedDurabilitySync sync(durability_sync_state_.get());
        const std::shared_lock maintenance(backup_maintenance_mutex_, std::try_to_lock);
        if (!maintenance.owns_lock()) return false;
        const auto prepare = [&](const CollectedChunk& member) {
            const auto chunk = GetOrLoadRegularChunk(member.coord);
            std::unique_lock lock(chunk->mutex);
            AwaitChunkFilesLocked(lock, *chunk);
            if (!chunk->written || chunk->version != member.version ||
                    ChunkPopulated(geometry_, chunk->presence_bitmap, chunk->chunk_columns.get()))
                return;
            FlushWalBatch(member.coord, chunk, /*force_sync=*/false);
            const std::lock_guard publish(checkpoint_publish_mutex_);
            (void)feed_slots_->PrepareArchive(member.coord, &shared);
        };
        for (const auto& member : entry.chunks) prepare(member);
        feed_slots_->SyncArchive(shared);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_COLLECT_AFTER_LINKS_ONCE");
        shared.step = ArchiveSyncs::Step::kDescribe;
        const std::set<ChunkCoord> linked(shared.linked.begin(), shared.linked.end());
        for (const auto& member : entry.chunks)
            if (linked.contains(member.coord)) prepare(member);
        feed_slots_->SyncArchive(shared);
        shared.step = ArchiveSyncs::Step::kReady;
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_COLLECT_AFTER_ARCHIVE_BASE_ONCE");
    }
    std::pmr::vector<TxnStage::Target> targets;
    targets.reserve(entry.chunks.size());
    for (std::size_t i = 0U; i < entry.chunks.size(); ++i)
        targets.push_back(TxnStage::Target{.coord = entry.chunks[i].coord, .write = i, .chunk = nullptr, .store = this});
    std::vector<std::pair<ChunkCoord, std::shared_ptr<RegularChunk>>> collected;
    {
        const ScopedDurabilitySync sync(durability_sync_state_.get());
        TxnStage::HeldLocks locks(std::pmr::get_default_resource());
        TxnStage::Lock(targets, locks, std::chrono::steady_clock::now() + std::chrono::hours(24));
        std::shared_lock maintenance(backup_maintenance_mutex_, std::try_to_lock);
        if (!maintenance.owns_lock()) return false;
        // Two members can remember different deletions of one chunk. The
        // tombstone is only a hint for scans, so this member keeps its own.
        std::vector<ChunkIndexRecord> records;
        std::vector<std::uint64_t> revisions;
        for (const auto& target : targets) {
            const auto& member = entry.chunks[target.write];
            const auto& chunk = *target.chunk;
            if (!chunk.written || chunk.version != member.version ||
                    ChunkPopulated(geometry_, chunk.presence_bitmap, chunk.chunk_columns.get()))
                continue;
            records.push_back({.kind = ChunkIndexKind::kDeleted, .coord = member.coord, .revision = chunk.version,
                .commit_time_ms = chunk.commit_time_ms, .schema_version = geometry_.chunk_schema().version});
            revisions.push_back(entry.revision + target.write);
            collected.emplace_back(member.coord, target.chunk);
        }
        if (!records.empty()) {
            // As for one empty chunk in CheckpointChunk, but the tombstones of
            // the entry share their syncs. The log holds the deletions, so
            // their WALs need none.
            FlushSecondaryIndexes(*this);
            std::vector<ChunkCoord> coordinates;
            coordinates.reserve(records.size());
            for (const auto& record : records) coordinates.push_back(record.coord);
            SnapshotGenerationWriteGuard snapshot(this, coordinates);
            {
                const std::lock_guard publish(checkpoint_publish_mutex_);
                (void)coordinate_index_->PublishTombstones(records);
                if (replication_checkpoint_feed_)
                    for (std::size_t i = 0U; i < records.size(); ++i)
                        replication_checkpoint_feed_->RecordCollection(*this, records[i], revisions[i]);
                coordinate_index_->RemoveCheckpointCounts(records);
            }
            snapshot.Finish();
        }
    }
    // Only files are left, which any later checkpoint of the chunk removes
    // too if a backup keeps them now.
    for (const auto& [coord, chunk] : collected) {
        std::unique_lock lock(chunk->mutex);
        AwaitChunkFilesLocked(lock, *chunk);
        if (chunk->written && !ChunkPopulated(geometry_, chunk->presence_bitmap, chunk->chunk_columns.get()))
            (void)CheckpointChunk(coord, chunk, nullptr, nullptr, CheckpointFailureLog::kCheckpoint,
                &ChunkStore::FlushSecondaryIndexes, std::nullopt, &shared);
    }
    {
        const ScopedDurabilitySync sync(durability_sync_state_.get());
        feed_slots_->SyncArchive(shared);
    }
    // Every member's clock follows the entry, whatever it collected.
    if (version_clock_.load(std::memory_order_seq_cst) <= entry.last_revision())
        version_clock_.store(entry.last_revision() + 1U, std::memory_order_seq_cst);
    managed_position_.store(std::max(managed_position_.load(std::memory_order_relaxed), entry.last_revision()),
        std::memory_order_release);
    return true;
}

}  // namespace chunkdb
