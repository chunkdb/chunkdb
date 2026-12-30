#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <mutex>
#include <new>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "commit_txn.hpp"
#include "durability_io.hpp"
#include "decimal.hpp"
#include "statement_control.hpp"
#include "table_indexes.hpp"
#include "block_checks.hpp"
#include "chunk_store_internal.hpp"
#include "chunk_vars_storage.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/server_defaults.hpp"
#include "txn_history.hpp"
#include "txn_group.hpp"
#include "chunkdb/protocol.hpp"
#include "txn_block_memory.hpp"
#include "txn_block_rows.hpp"
#include "txn_block_stage.hpp"
#include "txn_stage.hpp"
#include "wal_writer.hpp"
#include "wal_path.hpp"
#include "change_feed.hpp"
#include "feature_flags.hpp"
#include "feed_prefix.hpp"
#include "feed_slots.hpp"

namespace chunkdb {

namespace {

// Spans of a commit frame closer than this many bytes are logged as one: a
// span record costs nine bytes before its data.
constexpr std::size_t kTxnSpanMergeGap = 16;

// True, once, when the failpoint `key` holds `value`.
[[nodiscard]] bool ConsumeFailpointAt(const char* key, std::size_t value) {
    if constexpr (!kFailpointsCompiled) {
        (void)key;
        (void)value;
        return false;
    }
    const char* text = std::getenv(key);
    if (text == nullptr || text[0] == '\0') {
        return false;
    }
    if (ParseDecimal<std::uint64_t>(text) != value) {
        return false;
    }
    return ConsumeFailpointEnv(key);
}

[[nodiscard]] std::string CoordText(const ChunkCoord& coord) {
    return "(" + std::to_string(coord.x) + "," + std::to_string(coord.y) + ")";
}

}  // namespace

void AppendDiffSpans(
    WalFrameBuilder* frame,
    std::size_t base,
    const std::vector<std::uint8_t>& before,
    const std::vector<std::uint8_t>& after) {
    bool open = false;
    std::size_t begin = 0;
    std::size_t end = 0;
    for (std::size_t i = 0; i < after.size(); ++i) {
        if (before[i] == after[i]) {
            continue;
        }
        if (open && i - end <= kTxnSpanMergeGap) {
            end = i + 1U;
            continue;
        }
        if (open) {
            frame->AppendSpan(static_cast<std::uint32_t>(base + begin), after.data() + begin, end - begin);
        }
        open = true;
        begin = i;
        end = i + 1U;
    }
    if (open) {
        frame->AppendSpan(static_cast<std::uint32_t>(base + begin), after.data() + begin, end - begin);
    }
}

void AppendVarDiff(WalFrameBuilder* frame, const ChunkVars& before, const ChunkVars& after) {
    auto old_it = before.begin();
    auto new_it = after.begin();
    while (old_it != before.end() || new_it != after.end()) {
        if (new_it == after.end() || (old_it != before.end() && (*old_it).key < (*new_it).key)) {
            frame->AppendVarDel((*old_it).key);
            ++old_it;
        } else if (old_it == before.end() || (*new_it).key < (*old_it).key) {
            frame->AppendVarPut((*new_it).key, (*new_it).value);
            ++new_it;
        } else {
            const auto old_value = (*old_it).value;
            const auto new_value = (*new_it).value;
            if (!std::equal(old_value.begin(), old_value.end(), new_value.begin(), new_value.end())) {
                frame->AppendVarPut((*new_it).key, new_value);
            }
            ++old_it;
            ++new_it;
        }
    }
}

std::unique_ptr<TxnSnapshot> ChunkStore::BeginTxnSnapshot(std::chrono::milliseconds max_duration) {
    if (max_duration.count() <= 0) {
        throw std::invalid_argument("a transaction's duration limit must be positive");
    }
    const auto duration = std::min(max_duration, kMaxTxnDuration);
    return RegisterTxnSnapshot(std::chrono::steady_clock::now() + duration);
}

std::unique_ptr<TxnSnapshot> ChunkStore::RegisterTxnSnapshot(std::chrono::steady_clock::time_point deadline) {
    if (access_mode_ == AccessMode::kReadOnly) {
        throw std::invalid_argument("transactions need a table opened read-write");
    }
    if (allow_multiple_processes_) {
        throw std::invalid_argument(
            "transactions are refused on a table shared by several writer processes: its history would not see "
            "every write");
    }
    return txn_history_->Register(txn_history_, version_clock_, deadline);
}

void ChunkStore::WaitForTxnSnapshotWrites(const TxnSnapshot& snapshot) {
    // A write that took a version at or below the snapshot publishes its
    // coordinate before it completes; the waiting reader is woken as such
    // writes clear their bounds.
    if (write_producers_->Completed(version_clock_, snapshot.version())) return;
    const auto stopped = StatementStopToken();
    if (write_producers_->WaitCompleted(version_clock_, snapshot.version(), snapshot.deadline_, stopped)) return;
    if (stopped.stop_requested()) {
        CheckStatementCancellation();
        throw std::runtime_error("the statement stopped while its snapshot waited for writes");
    }
    throw TransactionConflictError(
        TxnConflictReason::kDuration, "the transaction's duration limit passed while its snapshot waited for writes");
}

void ChunkStore::EndTxnSnapshot(TxnSnapshot& snapshot) noexcept {
    if (snapshot.history_ != nullptr) {
        snapshot.history_->End(snapshot);
    }
}

bool ChunkStore::OwnsTxnSnapshot(const TxnSnapshot& snapshot) const noexcept {
    return snapshot.history_ == txn_history_;
}

void ChunkStore::RequireRegisteredTxnSnapshot(const TxnSnapshot& snapshot) const {
    RequireOwnTxnSnapshot(snapshot);
    txn_history_->RequireRegistered(snapshot);
}

void ChunkStore::RequireOwnTxnSnapshot(const TxnSnapshot& snapshot) const {
    if (snapshot.history_ != txn_history_) {
        throw std::invalid_argument("the transaction belongs to another table");
    }
}

void ChunkStore::ApplyTxnHistory(
    const TxnSnapshot& snapshot,
    const ChunkCoord& chunk_coord,
    bool with_vars,
    ChunkRangeEntry* entry, bool with_payload) {
    (void)txn_history_->VisitAt(snapshot, chunk_coord, [&](const TxnKeptState& kept) {
        const auto state = kept.View();
        if (with_payload) entry->payload.assign(state.payload.begin(), state.payload.end());
        else entry->payload.clear();
        entry->presence_bitmap.assign(state.presence_bitmap.begin(), state.presence_bitmap.end());
        entry->version = state.version;
        entry->commit_time_ms = state.commit_time_ms;
        entry->chunk_columns = state.CopyMetadata();
        if (with_vars) {
            entry->vars = state.vars;
        }
    });
}

ChunkState ChunkStore::ReadChunkStateAt(const TxnSnapshot& snapshot, std::int64_t chunk_x, std::int64_t chunk_y) {
    if (geometry_.dims() != 2) throw std::invalid_argument("chunk coordinates require 3 axes");
    return ReadChunkStateAt(snapshot, ChunkCoord{chunk_x, chunk_y});
}

ChunkState ChunkStore::ReadChunkStateAt(const TxnSnapshot& snapshot, const ChunkCoord& chunk_coord) {
    return ReadChunkStateAt(snapshot, chunk_coord, {});
}

ChunkState ChunkStore::ReadChunkStateAt(const TxnSnapshot& snapshot, const ChunkCoord& chunk_coord,
    const detail::ChunkStoragePolicyPtr& policy) {
    RequireOwnTxnSnapshot(snapshot);
    const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
    ChunkState state;
    auto lock = LockStatementChunkShared(regular_chunk->mutex);
    if (!txn_history_->VisitAt(snapshot, chunk_coord, [&](const TxnKeptState& kept) {
            state = kept.View().CopyState(policy);
        })) {
        state.payload = regular_chunk->payload;
        state.presence_bitmap = regular_chunk->presence_bitmap;
        state.version = regular_chunk->version;
        state.vars = policy.get() ? detail::ChunkVarsStorageAccess::Clone(regular_chunk->vars, policy) : regular_chunk->vars;
        state.written = regular_chunk->written;
        state.commit_time_ms = regular_chunk->commit_time_ms;
        state.chunk_columns = regular_chunk->chunk_columns;
    }
    return state;
}

TxnBlockSnapshot ChunkStore::ReadBlockAtSnapshot(const TxnSnapshot& snapshot,
    const ChunkCoord& chunk_coord, std::size_t block_index, std::pmr::memory_resource* resource) {
    RequireOwnTxnSnapshot(snapshot);
    (void)geometry_.ChunkToLarge(chunk_coord);
    if (block_index >= geometry_.layout().block_count())
        throw std::invalid_argument("transaction block index is outside its chunk");
    TxnBlockSnapshot result(resource);
    const auto capture = [&](const auto& state, std::size_t metadata_variable_bytes, std::size_t metadata_bytes) {
        result.row = CaptureTxnBlockRow(geometry_.layout(), state.payload, state.presence_bitmap,
            state.vars, block_index, resource);
        result.version = state.version;
        result.commit_time_ms = state.commit_time_ms;
        result.written = state.written;
        result.block_variable_bytes = state.vars.encoded_size();
        result.chunk_variable_bytes = state.written ? metadata_variable_bytes : 0U;
        result.chunk_metadata_bytes = metadata_bytes;
    };
    const auto chunk = GetOrLoadRegularChunk(chunk_coord);
    // The same chunk-to-history order is used when publishing kept states.
    // Select the source before allocating so a newer large row cannot consume
    // the budget of a small historical observation.
    auto lock = LockStatementChunkShared(chunk->mutex);
    if (!txn_history_->VisitAt(snapshot, chunk_coord, [&](const TxnKeptState& kept) {
            const auto state = kept.View();
            capture(state, state.metadata_variable_bytes, state.metadata_bytes.size());
        }))
        capture(*chunk, chunk->chunk_columns ? chunk->chunk_columns->variable_bytes : 0U,
            chunk->chunk_columns ? chunk->chunk_columns->bytes.size() : 0U);
    return result;
}

std::optional<std::vector<ColumnValue>> ChunkStore::GetBlockAt(
    const TxnSnapshot& snapshot,
    std::int64_t block_x,
    std::int64_t block_y) {
    RequireOwnTxnSnapshot(snapshot);
    const ChunkCoord chunk_coord = geometry_.BlockToChunk(block_x, block_y);
    const auto [local_x, local_y] = geometry_.BlockToLocal(block_x, block_y);
    const std::size_t block_index = geometry_.LocalBlockIndex(local_x, local_y);
    return ReadBlockAtAddress(chunk_coord, block_index, false, &snapshot).values;
}

BlockReadMetadata ChunkStore::GetBlockWithVersionAt(
    const TxnSnapshot& snapshot, std::int64_t block_x, std::int64_t block_y) {
    RequireOwnTxnSnapshot(snapshot);
    const auto coord = geometry_.BlockToChunk(block_x, block_y);
    const auto [local_x, local_y] = geometry_.BlockToLocal(block_x, block_y);
    const auto index = geometry_.LocalBlockIndex(local_x, local_y);
    return ReadBlockAtAddress(coord, index, true, &snapshot);
}

bool ChunkStore::ChunkChangedSince(const TxnSnapshot& snapshot, std::int64_t chunk_x, std::int64_t chunk_y) {
    if (geometry_.dims() != 2U) throw std::invalid_argument("chunk coordinates must match the table dimensions");
    return ChunkChangedSince(snapshot, ChunkCoord{chunk_x, chunk_y});
}

bool ChunkStore::ChunkChangedSince(const TxnSnapshot& snapshot, const ChunkCoord& chunk_coord) {
    RequireOwnTxnSnapshot(snapshot);
    const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
    // A write keeps its chunk's state before it releases the chunk's lock.
    auto lock = LockStatementChunkShared(regular_chunk->mutex);
    return txn_history_->ChangedSince(snapshot, chunk_coord);
}

std::size_t ChunkStore::TxnKeptStateCountForTests() const {
    return txn_history_->KeptCount();
}

std::size_t ChunkStore::TxnKeptBytesForTests() const {
    return txn_history_->KeptBytes();
}

std::size_t ChunkStore::TxnRegisteredCountForTests() const {
    return txn_history_->RegisteredCount();
}

std::size_t ChunkStore::TxnHistoryBytes() const noexcept {
    return txn_history_->KeptBytesCounter().load(std::memory_order_acquire);
}

std::size_t ChunkStore::OpenTransactionCount() const {
    return txn_history_->RegisteredCount();
}

void ChunkStore::ArmTxnPauseForTests(TxnPausePoint point) {
    txn_history_->ArmPauseForTests(point);
}

bool ChunkStore::WaitForTxnPauseForTests(TxnPausePoint point) {
    return txn_history_->WaitForPauseForTests(point);
}

void ChunkStore::ResumeTxnForTests(TxnPausePoint point) {
    txn_history_->ResumeForTests(point);
}

void ChunkStore::AppendTxnFrameLocked(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& chunk,
    const std::vector<std::uint8_t>& bytes,
    bool new_wal,
    bool& artifact_touched) {
    const WalPathBuffer wal_buffer(data_dir_, geometry_, chunk_coord);
    const auto wal_path = WalPathName(wal_buffer);
    std::filesystem::path wal_parent;
    std::span<const std::uint8_t> header;
    if (new_wal) {
        wal_parent = wal_path.parent_path();
        EnsureWalParentDirectoryCached(wal_parent, /*force_refresh=*/false, /*durable_sync=*/true);
        header = std::span<const std::uint8_t>(bytes).first(ChunkWalHeaderBytes(geometry_.dims()));
    }
    constexpr auto kind = WalAppendKind::kTransaction;
    WalAppendStream stream;
#ifdef _WIN32
    // Windows verifies the parent volume's ACL support even on an open of an
    // existing WAL. Supply the parent without constructing an owning WAL path.
    if (!new_wal) wal_parent = wal_path.parent_path();
    const auto* known_parent = &wal_parent;
#else
    const auto* known_parent = new_wal ? &wal_parent : nullptr;
#endif
    OpenWalAppendFile(chunk_coord, stream, wal_path, new_wal, kind, artifact_touched, header,
        known_parent);
    AppendWalRecords(stream, wal_path, bytes, kind);
    SyncWalAppend(wal_path, new_wal ? &wal_parent : nullptr);
    if (new_wal) chunk->wal_header_written = true;
}

std::uint64_t ChunkStore::CommitTransaction(
    TxnSnapshot& snapshot,
    const std::vector<ChunkCoord>& read_set,
    std::vector<TxnChunkWrite> writes) {
    return CommitTransactionImpl(snapshot, read_set, std::move(writes), nullptr);
}

std::uint64_t ChunkStore::CommitTransactionWithReads(
    TxnSnapshot& snapshot,
    const std::vector<ChunkCoord>& read_set,
    std::vector<TxnChunkWrite> writes,
    std::vector<TxnTableReads> other_reads) {
    if (writes.empty()) throw std::invalid_argument("cross-table read validation requires a write");
    return CommitTransactionImpl(snapshot, read_set, std::move(writes), nullptr, std::move(other_reads));
}

std::unique_lock<std::mutex> ChunkStore::LockReplicationApply() {
    std::unique_lock lock(replication_apply_mutex_);
    ThrowIfDurabilityPoisoned();
    return lock;
}

bool ChunkStore::ApplyReplicatedCommit(
    std::uint64_t revision, std::uint64_t commit_time_ms, std::vector<TxnChunkWrite> writes, const CommitTxn* txn,
    const std::string* tag) {
    if (!follower_base_) throw std::logic_error("APPLY into a table that is not a follower");
    if (access_mode_ == AccessMode::kReadOnly) throw std::invalid_argument("store is read-only");
    RequireFeature(features_, *FindFeature("feed_slots"));
    if (revision == 0U) throw std::invalid_argument("the push's revision is out of range");
    ThrowIfDurabilityPoisoned();
    if (revision < version_clock_.load(std::memory_order_acquire)) return false;
    if (writes.empty()) return ApplyReplicatedProgress(revision);
    if (txn != nullptr) RequireFeature(features_, *FindFeature("commit_groups"));
    if (tag != nullptr) RequireFeature(features_, *FindFeature("write_tags"));
    const auto encoded = txn != nullptr ? EncodeCommitTxn(*txn) : std::vector<std::uint8_t>{};
    auto snapshot = BeginTxnSnapshot(std::chrono::hours(24));
    const ReplicatedIdentity identity{.revision = revision, .commit_time_ms = commit_time_ms, .txn = encoded, .tag = tag};
    (void)CommitTransactionImpl(*snapshot, {}, std::move(writes), &identity);
    return true;
}

bool ChunkStore::ApplyReplicatedProgress(std::uint64_t revision) {
    if (!RevisionsFromLog()) throw std::logic_error("APPLY into a table that is not a follower");
    if (access_mode_ == AccessMode::kReadOnly) throw std::invalid_argument("store is read-only");
    if (follower_base_) RequireFeature(features_, *FindFeature("feed_slots"));
    ThrowIfDurabilityPoisoned();
    if (revision < version_clock_.load(std::memory_order_acquire)) return false;
    ReserveReplicatedRevision(revision);
    version_clock_.store(revision + 1U, std::memory_order_seq_cst);
    if (managed_) managed_position_.store(revision, std::memory_order_release);
    return true;
}

std::uint64_t ChunkStore::CommitTransactionImpl(
    TxnSnapshot& snapshot,
    const std::vector<ChunkCoord>& read_set,
    std::vector<TxnChunkWrite> writes,
    const ReplicatedIdentity* replicated, std::vector<TxnTableReads> other_reads,
    const TxnBlockDeltas* deltas, TxnBlockMemoryResource* block_memory) {
    if ((deltas == nullptr) != (block_memory == nullptr) || (replicated && deltas))
        throw std::logic_error("invalid block transaction commit context");
    const bool sparse_writes = deltas && std::any_of(deltas->rows().begin(), deltas->rows().end(),
        [](const auto& entry) { return entry.second.action != TxnBlockAction::kObserve; });
    return WithSecondaryIndexMutation([&]<bool Indexed>() {
        return CommitTransactionAdmitted<Indexed>(&snapshot, read_set, std::move(writes), replicated,
            std::move(other_reads), deltas, block_memory, sparse_writes, nullptr);
    }, !writes.empty() || sparse_writes);
}

void ChunkStore::CommitStatementGroup(std::vector<TxnChunkWrite> writes, const StatementGroup& group,
    const std::vector<ChunkCoord>& reads, std::vector<TxnTableReads> other_reads) {
    if (allow_multiple_processes_)
        throw std::invalid_argument("grouped writes require an exclusive writer process");
    if (writes.empty()) {
        // WITHIN can leave a selection without chunks.
        if (access_mode_ == AccessMode::kReadOnly) throw std::invalid_argument("store is read-only");
        ThrowIfDurabilityPoisoned();
        group.reply(0U, {});
        return;
    }
    (void)WithSecondaryIndexMutation([&]<bool Indexed>() {
        return CommitTransactionAdmitted<Indexed>(nullptr, reads, std::move(writes), nullptr, std::move(other_reads),
            nullptr, nullptr, false, &group);
    });
}

bool ChunkStore::PrepareStatementWrite(const StatementGroup& group, const RegularChunk& chunk,
    std::uint64_t commit_time_ms, TxnChunkWrite& write) const {
    CheckStatementCancellation();
    if (!group.prepare(chunk, commit_time_ms, write)) return false;
    PrepareTxnChunkState(write.state, chunk.vars, chunk.written ? chunk.chunk_columns.get() : nullptr);
    write.state.written = true;
    return true;
}

void ChunkStore::TxnStage::Lock(std::pmr::vector<Target>& targets, HeldLocks& locks,
    std::optional<std::chrono::steady_clock::time_point> deadline) {
    std::sort(targets.begin(), targets.end(), [](const Target& lhs, const Target& rhs) {
        if (lhs.store != rhs.store) return lhs.store->store_id() < rhs.store->store_id();
        return TxnCoordLess{}(lhs.coord, rhs.coord);
    });
    if (std::adjacent_find(targets.begin(), targets.end(), [](const Target& lhs, const Target& rhs) {
            return lhs.store == rhs.store && lhs.coord == rhs.coord;
        }) != targets.end())
        throw std::logic_error("a transaction chunk has both sparse and whole state");
    // Loaded and pinned before any is locked: a load may evict, and a
    // pinned chunk is never evicted.
    const auto stop = StatementStopToken();
    for (auto& target : targets) {
        CheckStatementCancellation();
        target.chunk = target.store->GetOrLoadRegularChunk(target.coord, kNoChunkLoadCheckpoint, deadline, stop);
    }

    locks.held.reserve(targets.size());
    ReserveThreadChunkLocks(targets.size());
    for (;;) {
        bool waited_for_queue = false;
        for (const auto& target : targets) {
            const bool exclusive = target.write != kNoWrite || target.sparse_write;
            auto& mutex = target.chunk->mutex;
            const bool locked = !deadline ? (exclusive ? mutex.lock(stop) : mutex.lock_shared(stop))
                : exclusive ? mutex.lock_until(*deadline, stop) : mutex.lock_shared_until(*deadline, stop);
            if (!locked) {
                CheckStatementCancellation();
                throw TransactionConflictError(TxnConflictReason::kDuration,
                    "the transaction's duration limit passed while waiting for a chunk lock");
            }
            if (exclusive) {
                std::unique_lock files(mutex, std::adopt_lock);
                // A transaction writes the chunk's WAL itself.
                target.store->AwaitStatementChunkFilesLocked(files, *target.chunk, deadline);
                if (target.store->QueuedCheckpointBlocksLocked(*target.chunk)) {
                    // The same worker may first need an earlier chunk in
                    // this lock set. Reacquire in order before validation.
                    locks.Release();
                    target.store->AwaitQueuedCheckpointLocked(files, target.coord, *target.chunk, deadline);
                    waited_for_queue = true;
                    break;
                }
                (void)files.release();
            }
            locks.held.emplace_back(target.chunk.get(), exclusive);
            NoteThreadHoldsChunkLock(target.chunk.get());
        }
        if (!waited_for_queue) break;
    }

    for (const auto& target : targets) {
        if (target.chunk->wal_repair_failed) {
            throw std::runtime_error(
                "chunk " + CoordText(target.coord) +
                " is fail-closed: its WAL could not be repaired; reopen the store with RECOVER TABLE or a restart");
        }
    }
}

void ChunkStore::ValidateTxnWrites(std::vector<TxnChunkWrite>& writes, bool with_states) const {
    std::sort(writes.begin(), writes.end(), [](const TxnChunkWrite& lhs, const TxnChunkWrite& rhs) {
        return TxnCoordLess{}(lhs.coord, rhs.coord);
    });
    for (std::size_t i = 0; i < writes.size(); ++i) {
        if (i > 0 && writes[i].coord == writes[i - 1].coord) {
            throw std::invalid_argument("chunk " + CoordText(writes[i].coord) + " is written twice");
        }
        if (!with_states) continue;
        auto& state = writes[i].state;
        if (state.payload.size() != geometry_.ChunkPayloadBytes()) {
            throw std::invalid_argument("payload byte length does not match configured chunk size");
        }
        if (state.presence_bitmap.size() != ChunkPresenceBitmapBytes(geometry_)) {
            throw std::invalid_argument("presence byte length does not match configured chunk block count");
        }
        MaskUnusedPayloadBits(geometry_, &state.payload);
        MaskUnusedPresenceBits(geometry_, &state.presence_bitmap);
        CanonicalizeAbsentBlocks(geometry_, state.presence_bitmap, &state.payload);
        geometry_.layout().RequireValidVars(state.vars, state.presence_bitmap);
        RequirePendingFits(state.payload, state.presence_bitmap, &state.vars);
        if (state.chunk_columns) {
            const auto variable_bytes = ValidateChunkColumns(geometry_.chunk_schema(), state.chunk_columns->bytes);
            if (state.chunk_columns->variable_bytes != variable_bytes)
                state.chunk_columns = std::make_shared<const ChunkColumnState>(ChunkColumnState{
                    .bytes = state.chunk_columns->bytes, .variable_bytes = variable_bytes});
        }
    }
}

void ChunkStore::TxnStage::ValidateLocked(ChunkStore& store, std::vector<TxnChunkWrite>& writes) const {
    for (const auto& target : targets) {
        if (target.write == kNoWrite) {
            continue;
        }
        auto& state = writes[target.write].state;
        if (!state.chunk_columns && !target.chunk->written && store.geometry_.chunk_columns_require_initialization()) {
            throw std::invalid_argument("a first write must supply the REQUIRED chunk columns");
        }
        if (!state.chunk_columns && (state.written || ChunkPresent(state.presence_bitmap)))
            state.chunk_columns = store.geometry_.default_chunk_columns();
        store.RequireVarWriteSize(target.chunk->vars.encoded_size(), state.vars.encoded_size(),
            state.chunk_columns ? state.chunk_columns->variable_bytes : 0U,
            target.chunk->written && target.chunk->chunk_columns ? target.chunk->chunk_columns->variable_bytes : 0U);
    }
}

// Checks and selects the changed chunks under their locks. Nothing is
// written and no revision is taken yet.
void ChunkStore::PlanTxnStage(TxnStage& plan, std::vector<TxnChunkWrite>& writes, const ReplicatedIdentity* replicated,
    const TxnBlockDeltas* deltas, const WriteMetadata* metadata_for_wal, bool force_change) {
    using Change = TxnStage::Change;
    constexpr auto kNoWrite = TxnStage::kNoWrite;
    const auto targets = plan.targets;
    auto& changes = plan.changes;
    auto* memory = changes.get_allocator().resource();
    auto& rebase = plan.rebase;
    auto& commit_time_ms = plan.commit_time_ms;
    const auto* message = metadata_for_wal ? metadata_for_wal->message : nullptr;
    // APPLY retains the primary's time and row bytes. A local transaction
    // stamps its changed blocks under the locks before the checks read them.
    const bool stamp_commit_time = replicated == nullptr && !geometry_.layout().commit_time_columns().empty();
    const bool timed = replicated == nullptr && commit_time_ms != 0U;
    if (replicated != nullptr) commit_time_ms = replicated->commit_time_ms;
    if (stamp_commit_time) [[unlikely]] {
        for (const auto& target : targets) {
            if (!timed && (target.write != kNoWrite || target.sparse_write)) commit_time_ms = NextCommitTimeMs(*target.chunk);
        }
        for (const auto& target : targets) {
            if (target.write == kNoWrite) continue;
            auto& state = writes[target.write].state;
            const auto& chunk = *target.chunk;
            geometry_.layout().StampCommitTime(chunk.payload, chunk.presence_bitmap, state.presence_bitmap,
                VarChangedBlocks(chunk.vars, state.vars, geometry_.layout().block_count()), commit_time_ms, &state.payload,
                state.unset_times);
        }
    }

    auto& sparse_chunks = plan.sparse_chunks;
    if (deltas && !deltas->rows().empty()) {
        std::pmr::vector<TxnBlockCurrentChunk> current(memory);
        for (const auto& target : targets) {
            if (target.store != this || target.whole) continue;
            auto& chunk = *target.chunk;
            current.push_back({target.coord, chunk.version, chunk.written, chunk.payload, chunk.presence_bitmap,
                &chunk.vars, chunk.chunk_columns.get()});
            if (target.sparse_write)
                sparse_chunks.push_back({target.coord, chunk.payload, chunk.presence_bitmap, &chunk.vars,
                    &chunk.chunk_columns, &chunk.version, &chunk.commit_time_ms, &chunk.written, &chunk.present_blocks});
        }
        rebase.emplace(PlanTxnBlockRebase(*deltas, store_id_, geometry_, current, var_max_chunk_bytes_, memory));
        const auto& layout = geometry_.layout();
        for (auto& row : rebase->rows) {
            if (!row.after.present) continue;
            const auto& before = deltas->rows().find(row.key)->second.before.row;
            if (stamp_commit_time) {
                for (std::size_t i = 0U; i < row.after.cells.size(); ++i) {
                    auto& cell = row.after.cells[i];
                    if (!layout.schema().columns[i].default_commit_time) continue;
                    if (!cell.unset && (before.present ? (cell != before.cells[i]) :
                        std::any_of(cell.bytes.begin(), cell.bytes.end(), [](std::uint8_t byte) { return byte != 0U; })))
                        continue;
                    cell.unset = false;
                    for (std::size_t byte = 0U; byte < cell.bytes.size(); ++byte)
                        cell.bytes[byte] = static_cast<std::uint8_t>(commit_time_ms >> (8U * byte));
                }
            }
            RequireTxnBlockPendingFits(layout, row.after);
            if (const auto* checks = geometry_.checks())
                checks->RequireTxnBlock(row.key.chunk, row.key.index, row.after, &before, /*defer_commit_time=*/false);
        }
    }
    for (const auto& target : targets) {
        if (target.sparse_write && rebase) {
            const auto it = std::lower_bound(rebase->chunks.begin(), rebase->chunks.end(), target.coord,
                [](const TxnBlockPlannedChunk& chunk, ChunkCoord coord) { return chunk.coord < coord; });
            if (it != rebase->chunks.end() && it->coord == target.coord)
                changes.push_back(Change{.target = &target, .write = nullptr, .sparse = &*it});
        }
        if (target.write == kNoWrite) {
            continue;
        }
        auto& write = writes[target.write];
        const auto& chunk = *target.chunk;
        const bool same_metadata = write.state.chunk_columns ? chunk.chunk_columns &&
            write.state.chunk_columns->bytes == chunk.chunk_columns->bytes : !chunk.chunk_columns;
        // APPLY writes every chunk of the primary's commit: each took its revision.
        if (replicated == nullptr && write.state.payload == chunk.payload &&
            write.state.presence_bitmap == chunk.presence_bitmap && write.state.vars == chunk.vars &&
            same_metadata && (!write.state.written || chunk.written)) {
            continue;
        }
        // Under the locks, against the chunk the transaction read: only the
        // blocks it changed are evaluated, and nothing is written yet.
        if (const auto* checks = geometry_.checks())
            checks->RequireChanged(target.coord, write.state.payload, write.state.presence_bitmap, write.state.vars,
                chunk.payload, chunk.presence_bitmap, chunk.vars);
        changes.push_back(Change{.target = &target, .write = &write});
    }
    if (changes.empty()) {
        if (message == nullptr && !force_change) return;
        // A transaction that publishes a message or has an ID commits even
        // when it changes nothing: its first written chunk carries the frame.
        for (const auto& target : targets) {
            if (target.write != kNoWrite) {
                auto& write = writes[target.write];
                if (!target.chunk->written && !write.state.chunk_columns) {
                    const auto& defaults = geometry_.default_chunk_columns();
                    if (defaults) RequireVarWrite(target.chunk->vars, {}, defaults->variable_bytes, 0U);
                    write.state.chunk_columns = defaults;
                }
                changes.push_back(Change{.target = &target, .write = &write});
                break;
            }
            if (target.sparse_write) {
                const auto& chunk = *target.chunk;
                const TxnBlockCurrentChunk before{target.coord, chunk.version, chunk.written, chunk.payload,
                    chunk.presence_bitmap, &chunk.vars, chunk.chunk_columns.get()};
                auto forced = PlanTxnBlockChunk(geometry_, before, memory);
                RequireTxnBlockVariableLimit(forced, before, var_max_chunk_bytes_);
                rebase->chunks.push_back(std::move(forced));
                changes.push_back(Change{.target = &target, .write = nullptr, .sparse = &rebase->chunks.back()});
                break;
            }
        }
        if (changes.empty()) throw std::logic_error("a transaction's message or ID has no written chunk");
    }
}

// Takes the revision and builds every frame of a stage with changes. `txn` is
// the encoded TXN value of a cross-table commit, empty for another commit.
void ChunkStore::BuildTxnStage(TxnStage& plan, const ReplicatedIdentity* replicated, TxnBlockMemoryResource* block_memory,
    const WriteMetadata* metadata_for_wal, std::span<const std::uint8_t> txn) {
    auto& changes = plan.changes;
    auto* memory = changes.get_allocator().resource();
    auto& rebase = plan.rebase;
    auto& block_stage = plan.block_stage;
    auto& feed = plan.feed;
    auto& commit_time_ms = plan.commit_time_ms;
    const auto* message = metadata_for_wal ? metadata_for_wal->message : nullptr;
    const auto* tag = metadata_for_wal ? metadata_for_wal->tag : nullptr;
    const bool whole_writes = std::any_of(plan.targets.begin(), plan.targets.end(),
        [](const auto& target) { return target.write != TxnStage::kNoWrite; });

    if (BackgroundRelaxedCheckpoints())
        for (const auto& change : changes)
            CheckChunkCheckpointFailureLocked(change.target->coord, change.target->chunk);

    const ScopedDurabilitySync sync_scope(durability_sync_state_.get());
    if (replicated != nullptr) ReserveReplicatedRevision(replicated->revision);

    // Each WAL's size becomes a durable boundary the transaction can go back
    // to.
    for (std::size_t i = 0; i < changes.size(); ++i) {
        auto& change = changes[i];
        const auto& chunk = change.target->chunk;
        // The shared pool may be full of streams of chunks this commit holds.
        const WalPathBuffer wal_buffer(data_dir_, geometry_, change.target->coord);
        const auto wal_path = WalPathName(wal_buffer);
        MakeWalBoundaryDurableLocked(change.target->coord, chunk, /*own_stream=*/true, wal_path);
        // The commit appends through a stream of its own, and the pool gets
        // the slot back.
        CloseWalAppendStream(chunk);
        change.boundary = CurrentWalFileSize(*chunk, wal_path);
        change.before_count = chunk->present_blocks;
        change.new_wal = change.boundary == 0U || !chunk->wal_header_written;
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TXN_BOUNDARY_FAIL_ONCE")) {
            throw std::runtime_error("injected failure while setting a transaction's WAL boundaries");
        }
    }

    // One version for every chunk. Taken after the chunks are locked and
    // flushed, so it is above every frame in their WALs.
    // Optional so that its producer bound ends once the outcome is settled,
    // before the intent removal and the inline checkpoints below.
    feed.emplace(*this);
    const auto version = plan.version = replicated != nullptr ? replicated->revision : NextChunkVersion(&*feed);
    feed->Version(version);
    // A stamped or timed write took its time before its checks.
    if (replicated == nullptr && commit_time_ms == 0U) {
        for (const auto& change : changes) {
            commit_time_ms = NextCommitTimeMs(*change.target->chunk);
        }
    }
    // Loaded after the version was taken, as a plain write does.
    // Replication keeps the clock at its old position until the commit point.
    // A snapshot can still open at that position, so reserve its history now.
    plan.keep_states = replicated != nullptr || (whole_writes && txn_history_->OpenCount() > 0U);
    if (rebase && !rebase->chunks.empty()) {
        auto account = MakeTxnBlockStorageAccount(*block_memory);
        block_stage.emplace(PreparedTxnBlockStage::PrepareForCommit(
            *rebase, geometry_, plan.sparse_chunks, txn_history_, account, version));
        std::pmr::vector<TxnBlockMutableChunk>(memory).swap(plan.sparse_chunks);
    }

    // Everything that allocates happens before the intent.
    for (auto& change : changes) {
        const auto& chunk = *change.target->chunk;
        change.keep.coordinate = coordinate_index_->Prepare(change.target->coord, &change.target->chunk->coordinate_node);
        if (change.new_wal) {
            change.bytes = BuildWalHeader(change.target->coord, store_id_, features_, geometry_.dims());
        }
        feed->Before(change.target->coord, chunk.payload, chunk.presence_bitmap, chunk.vars, chunk.chunk_columns.get(), chunk.written);
        const auto user = replicated != nullptr ? std::optional{CurrentWriteUser()} : SlotWriteUser();
        // The first frame carries the commit's message, tag and transaction.
        const bool first_frame = &change == &changes.front();
        WalFrameBuilder frame(&change.bytes, geometry_.layout().schema().version, {}, user, false,
            first_frame ? message : nullptr, first_frame ? tag : nullptr,
            first_frame ? txn : std::span<const std::uint8_t>{});
        const auto* metadata = change.write ? change.write->state.chunk_columns.get() : block_stage->Metadata(change.target->coord);
        const auto& presence = change.write ? change.write->state.presence_bitmap : chunk.presence_bitmap;
        if (change.write) {
            const auto& state = change.write->state;
            AppendDiffSpans(&frame, 0U, chunk.payload, state.payload);
            AppendDiffSpans(&frame, geometry_.ChunkPayloadBytes(), chunk.presence_bitmap, state.presence_bitmap);
            AppendVarDiff(&frame, chunk.vars, state.vars);
        } else {
            block_stage->AppendSpans(change.target->coord, kTxnSpanMergeGap, frame, memory);
            for (const auto& variable : change.sparse->variables) {
                if (variable.removed) frame.AppendVarDel(variable.key);
                else frame.AppendVarPut(variable.key, variable.value);
            }
        }
        if (metadata && (!chunk.chunk_columns || metadata->bytes != chunk.chunk_columns->bytes))
            frame.AppendChunkColumns(*metadata);
        if (frame.record_count() == 0U)
            frame.AppendSpan(static_cast<std::uint32_t>(geometry_.ChunkPayloadBytes()), presence.data(), presence.size());
        const auto frame_bytes = frame.Finish(version, commit_time_ms);
        change.native_bytes = change.bytes.size();
        if (feed_slots_ && feed_slots_->ArchiveRequired())
            change.prefix.emplace(feed_slots_->prefix_index().Prepare(change.target->coord, change.boundary,
                change.bytes, geometry_.dims()));
        feed->Capture(change.bytes, frame_bytes);
        if (plan.keep_states && change.write) {
            change.keep.node = TxnHistory::Reserve(change.target->coord, version, ChunkState{});
        }
    }
}

void ChunkStore::PublishTxnStage(TxnStage& plan, TxnBlockMemoryResource* block_memory) noexcept {
    auto& block_stage = plan.block_stage;
    const auto version = plan.version;
    const auto commit_time_ms = plan.commit_time_ms;
    if (block_stage) block_stage->ApplyForCommit();
    // Memory takes the new states; the replaced ones go to the history (into
    // nodes made before the intent) for older snapshots. Moves only.
    CoordinateStatsDelta stats_delta;
    for (auto& change : plan.changes) {
        auto& chunk = *change.target->chunk;
        std::optional<ChunkState> previous;
        if (change.write) {
            previous.emplace(ChunkState{
                .version = chunk.version,
                .payload = std::move(chunk.payload),
                .presence_bitmap = std::move(chunk.presence_bitmap),
                .vars = std::move(chunk.vars),
                .written = chunk.written,
                .commit_time_ms = chunk.commit_time_ms,
                .chunk_columns = chunk.chunk_columns,
            });
            chunk.payload = std::move(change.write->state.payload);
            chunk.presence_bitmap = std::move(change.write->state.presence_bitmap);
            chunk.vars = std::move(change.write->state.vars);
            if (block_memory) {
                if (const auto policy = detail::ChunkVarsStorageAccess::Policy(chunk.vars); policy.get())
                    policy->TransferToRegularStorage();
            }
            chunk.chunk_columns = std::move(change.write->state.chunk_columns);
            chunk.present_blocks = PresentBlockCount(chunk.presence_bitmap);
        }
        chunk.version = version;
        chunk.written = true;
        chunk.commit_time_ms = commit_time_ms;
        change.keep.coordinate.Publish(chunk.present_blocks != 0U || ChunkColumnsPopulated(geometry_, chunk.chunk_columns.get()),
            version, change.before_count, chunk.present_blocks, &stats_delta);
        chunk.pending_updates += 1;
        chunk.wal_bytes += change.native_bytes;
        if (plan.keep_states && previous) {
            TxnHistory::Fill(change.keep.node, std::move(*previous));
            txn_history_->Publish(change.keep.node);
        }
    }
    if (block_stage) {
        block_stage->Commit();
        block_stage.reset();
    }
    coordinate_index_->PublishStatsDelta(stats_delta);
}

template <bool Indexed>
std::uint64_t ChunkStore::CommitTransactionAdmitted(
    TxnSnapshot* snapshot,
    const std::vector<ChunkCoord>& read_set,
    std::vector<TxnChunkWrite> writes,
    const ReplicatedIdentity* replicated, std::vector<TxnTableReads> other_reads,
    const TxnBlockDeltas* deltas, TxnBlockMemoryResource* block_memory, bool sparse_writes,
    const StatementGroup* group) {
    if (snapshot) RequireOwnTxnSnapshot(*snapshot);
    if (access_mode_ == AccessMode::kReadOnly) {
        throw std::invalid_argument("store is read-only");
    }
    // APPLY holds the per-store apply lock and its table lease. The lock
    // serializes progress and commits, the lease excludes reopen, and a
    // follower refuses local revision allocation. Cold loads validate their
    // revisions against this clock without advancing it.
    if (replicated != nullptr && replicated->revision < version_clock_.load(std::memory_order_seq_cst))
        throw std::invalid_argument("the push's revision is not above the follower's revision");
    // Only a local COMMIT uses metadata from the write scope; APPLY keeps the
    // source's tag.
    const WriteMetadata source_metadata{.message = nullptr, .tag = replicated != nullptr ? replicated->tag : nullptr};
    const auto* write_metadata = replicated == nullptr ? WriteMetadataForWal() : &source_metadata;
    const auto* message = write_metadata ? write_metadata->message : nullptr;
    if (message != nullptr && writes.empty() && !sparse_writes)
        throw std::invalid_argument("a transaction's message needs a write");

    // Everything the caller passed is checked before any chunk is touched.
    // APPLY takes the primary's commit whatever this table's limit: a commit
    // it refused would stop the follower for good.
    const std::size_t written_limit = replicated != nullptr
        ? std::max(writes.size(), query_limits_.txn_max_written_chunks) : query_limits_.txn_max_written_chunks;
    if (writes.size() > written_limit) {
        throw std::invalid_argument(
            "a transaction writes at most " + std::to_string(query_limits_.txn_max_written_chunks) + " chunks");
    }
    std::vector<ChunkCoord> reads = read_set;
    std::sort(reads.begin(), reads.end(), TxnCoordLess{});
    reads.erase(std::unique(reads.begin(), reads.end()), reads.end());
    const auto too_many_reads = [&] {
        return std::invalid_argument(
            "a transaction reads at most " + std::to_string(query_limits_.txn_max_read_chunks) + " chunks");
    };
    if (reads.size() > query_limits_.txn_max_read_chunks) throw too_many_reads();
    for (const auto& participant : other_reads) {
        // Only a statement, which has no snapshot itself, reads another table
        // without one.
        if (!participant.store || (participant.snapshot == nullptr) != (group != nullptr) ||
            participant.store->store_id() == store_id())
            throw std::invalid_argument("invalid cross-table transaction read participant");
        if (participant.snapshot) participant.store->RequireOwnTxnSnapshot(*participant.snapshot);
    }
    std::sort(other_reads.begin(), other_reads.end(), [](const auto& lhs, const auto& rhs) {
        return lhs.store->store_id() < rhs.store->store_id();
    });
    std::size_t read_count = reads.size();
    for (std::size_t i = 0; i < other_reads.size(); ++i) {
        auto& participant = other_reads[i];
        if (i != 0U && other_reads[i - 1U].store->store_id() == participant.store->store_id())
            throw std::invalid_argument("duplicate cross-table transaction read participant");
        std::sort(participant.coords.begin(), participant.coords.end(), TxnCoordLess{});
        participant.coords.erase(std::unique(participant.coords.begin(), participant.coords.end()), participant.coords.end());
        if (participant.coords.size() > query_limits_.txn_max_read_chunks - read_count) throw too_many_reads();
        read_count += participant.coords.size();
        participant.store->ThrowIfDurabilityPoisoned();
    }
    // A statement supplies coordinates first. PrepareTxnChunkState validates
    // each result against its locked source below.
    ValidateTxnWrites(writes, /*with_states=*/group == nullptr);

    // From here the transaction ends whatever happens, except for an invalid
    // value found under the locks.
    class EndSnapshotOnExit {
      public:
        EndSnapshotOnExit(ChunkStore* store, TxnSnapshot* snapshot) : store_(store), snapshot_(snapshot) {}
        EndSnapshotOnExit(const EndSnapshotOnExit&) = delete;
        EndSnapshotOnExit& operator=(const EndSnapshotOnExit&) = delete;
        ~EndSnapshotOnExit() {
            if (armed_ && snapshot_) {
                store_->EndTxnSnapshot(*snapshot_);
            }
        }
        void Disarm() noexcept { armed_ = false; }

      private:
        ChunkStore* store_;
        TxnSnapshot* snapshot_;
        bool armed_ = true;
    } end_snapshot(this, snapshot);
    if (writes.empty() && !sparse_writes) {
        // A transaction that wrote nothing read one consistent snapshot; it
        // only has to still be registered.
        txn_history_->ValidateAndEnd(*snapshot, {});
        return 0;
    }
    ThrowIfDurabilityPoisoned();

    // The chunks in epoch and coordinate order, each once: written ones
    // locked exclusively, read ones shared.
    using Target = TxnStage::Target;
    constexpr auto kNoWrite = TxnStage::kNoWrite;
    auto* memory = deltas && !deltas->rows().empty() ? deltas->resource() : nullptr;
    for (const auto& participant : other_reads)
        if (memory == nullptr && participant.deltas && !participant.deltas->rows().empty())
            memory = participant.deltas->resource();
    if (memory == nullptr) memory = std::pmr::get_default_resource();
    std::pmr::vector<Target> targets(memory);
    targets.reserve(writes.size() + read_count);
    for (std::size_t i = 0; i < writes.size(); ++i) {
        targets.push_back(Target{.coord = writes[i].coord, .write = i, .chunk = nullptr, .store = this});
    }
    for (const auto& coord : reads) {
        if (!std::binary_search(
                writes.begin(), writes.end(), TxnChunkWrite{.coord = coord, .state = {}},
                [](const TxnChunkWrite& lhs, const TxnChunkWrite& rhs) {
                    return TxnCoordLess{}(lhs.coord, rhs.coord);
                })) {
            targets.push_back(Target{.coord = coord, .write = kNoWrite, .chunk = nullptr, .store = this});
        }
    }
    for (const auto& participant : other_reads)
        for (const auto& coord : participant.coords)
            targets.push_back(Target{.coord = coord, .write = kNoWrite, .chunk = nullptr, .store = participant.store});
    // Each sparse chunk contributes one lock target. Only the writer can
    // contain deltas that change rows.
    const auto add_sparse = [&](ChunkStore* store, const TxnBlockDeltas* journal) {
        if (!journal) return;
        const auto first = targets.size();
        std::size_t written = writes.size();
        for (const auto& [key, entry] : journal->rows()) {
            if (targets.size() == first || targets.back().coord != key.chunk) {
                targets.push_back(Target{.coord = key.chunk, .write = kNoWrite, .chunk = nullptr,
                    .store = store, .whole = false});
                if (store != this && ++read_count > query_limits_.txn_max_read_chunks) throw too_many_reads();
            }
            if (entry.action == TxnBlockAction::kObserve) continue;
            if (store != this) throw std::invalid_argument("a cross-table read participant has block writes");
            if (!targets.back().sparse_write && ++written > written_limit)
                throw std::invalid_argument("a transaction writes at most " + std::to_string(written_limit) + " chunks");
            targets.back().sparse_write = true;
        }
    };
    add_sparse(this, deltas);
    for (const auto& participant : other_reads) add_sparse(participant.store, participant.deltas);
    TxnStage::HeldLocks locks(memory);
    TxnStage::Lock(targets, locks, snapshot ? std::optional{snapshot->deadline_} : std::nullopt);
    TxnStage plan(memory);
    plan.targets = targets;
    ThrowIfDurabilityPoisoned();
    for (const auto& participant : other_reads) participant.store->ThrowIfDurabilityPoisoned();
    if (group) {
        // NOW() and DEFAULT COMMIT_TIME see one time across all members.
        for (const auto& target : targets)
            if (target.write != kNoWrite) plan.commit_time_ms = NextCommitTimeMs(*target.chunk);
        if (group->locked)
            for (const auto& target : targets) group->locked(*target.store, target.coord, *target.chunk);
        for (auto& target : targets)
            if (target.write != kNoWrite &&
                !PrepareStatementWrite(*group, *target.chunk, plan.commit_time_ms, writes[target.write])) target.write = kNoWrite;
    } else {
        try {
            plan.ValidateLocked(*this, writes);
        } catch (const std::invalid_argument&) {
            end_snapshot.Disarm();
            throw;
        }
    }

    // With every touched chunk locked no write can come between this check
    // and the commit, so two transactions that read what the other writes
    // cannot both commit.
    // This checks the read dependency, while durability is provided for
    // the changed chunks below. Relaxed inputs need their own WAL barrier.
    if (snapshot) {
        std::vector<ChunkCoord> coords;
        coords.reserve(writes.size() + reads.size());
        for (const auto& target : targets) {
            if (target.store == this && target.whole) coords.push_back(target.coord);
        }
        for (const auto& participant : other_reads) {
            auto& store = *participant.store;
            store.txn_history_->ValidateAndEnd(*participant.snapshot, participant.coords);
            if (!participant.deltas || participant.deltas->rows().empty()) continue;
            auto first = std::lower_bound(targets.begin(), targets.end(), store.store_id(),
                [](const Target& target, const StoreId& epoch) { return target.store->store_id() < epoch; });
            std::pmr::vector<TxnBlockCurrentChunk> current(memory);
            for (; first != targets.end() && first->store == &store; ++first) {
                if (first->whole) continue;
                const auto& chunk = *first->chunk;
                current.push_back({first->coord, chunk.version, chunk.written, chunk.payload, chunk.presence_bitmap,
                    &chunk.vars, chunk.chunk_columns.get()});
            }
            (void)PlanTxnBlockRebase(*participant.deltas, store.store_id(), store.geometry_, current,
                store.var_max_chunk_bytes_, memory);
        }
        txn_history_->ValidateAndEnd(*snapshot, coords);
    }

    PlanTxnStage(plan, writes, replicated, deltas, write_metadata);
    if (group) {
        for (const auto& change : plan.changes) group->changed(*change.target->chunk, *change.write);
        if (plan.changes.empty()) group->reply(0U, {});
    }
    if (plan.changes.empty()) return 0U;
    BuildTxnStage(plan, replicated, block_memory, write_metadata,
        replicated != nullptr ? replicated->txn : std::span<const std::uint8_t>{});
    auto& changes = plan.changes;
    auto& feed = plan.feed;
    const auto version = plan.version;
    const ScopedDurabilitySync sync_scope(durability_sync_state_.get());
    TxnIntent intent{.state = TxnIntentState::kRollback, .version = version, .entries = {}};
    intent.entries.reserve(changes.size());
    for (const auto& change : changes)
        intent.entries.push_back({.coord = change.target->coord, .wal_boundary = change.boundary});
    const auto intent_path = TxnIntentPath(data_dir_, version);
    const auto intent_dir = intent_path.parent_path();
    const auto rollback_record = SerializeTxnIntent(intent, geometry_.dims(), store_id_, written_limit);
    intent.state = TxnIntentState::kCommitted;
    const auto commit_record = SerializeTxnIntent(intent, geometry_.dims(), store_id_, written_limit);

    // From the intent to its commit form, read-only processes do not take
    // these chunks.
    std::vector<ChunkCoord> changed_coordinates;
    changed_coordinates.reserve(changes.size());
    for (const auto& change : changes) changed_coordinates.push_back(change.target->coord);
    if (group) group->reply(ReportedVersion(version), changed_coordinates);
    SnapshotGenerationWriteGuard snapshot_write(this, changed_coordinates);
    bool intent_visible = false;
    try {
        EnsureIntentDirectoryPrepared(intent_dir);
        AtomicWrite(intent_path, rollback_record, /*fsync_file=*/true, /*fsync_directory=*/true, &intent_visible);
    } catch (const std::exception&) {
        bool cleaned = true;
        if (intent_visible) {
            // Published but not synced: no WAL changed yet, so the intent
            // just has to go, durably, before any of them takes a write.
            try {
                ThrowIfDurabilityPoisoned();
                std::error_code remove_ec;
                if (!std::filesystem::remove(intent_path, remove_ec) || remove_ec) {
                    throw std::runtime_error("failed to remove " + intent_path.string());
                }
                SyncDirectoryPath(intent_dir);
            } catch (const std::exception& cleanup_error) {
                cleaned = false;
                for (const auto& change : changes) {
                    change.target->chunk->wal_repair_failed = true;
                }
                durability_poisoned_.store(true, std::memory_order_release);
                PoisonDurability(
                    "a transaction intent was published but neither synced nor removed: " +
                    std::string(cleanup_error.what()));
            }
        }
        if (cleaned) {
            snapshot_write.Finish();
        }
        throw;
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_INTENT_PUBLISH_ONCE");

    // Made before the commit point, so reporting an unknown outcome after it
    // cannot fail (copying an exception does not allocate).
    const WriteOutcomeUnknownError unknown_outcome(
        "the transaction may or may not be applied: its commit record " + intent_path.string() +
        " could not be made durable; the table is fail-closed until RECOVER TABLE or a restart",
        WriteOutcomeUnknownError::Stage::kTransactionCommitSync);

    // Before the commit point: a failure goes back to the boundaries.
    bool commit_durable = true;
    std::string commit_sync_error;
    IndexCheckpoint flush_indexes = &ChunkStore::FlushSecondaryIndexes;
    try {
        for (std::size_t i = 0; i <= changes.size(); ++i) {
            if (ConsumeFailpointAt("CHUNKDB_FAILPOINT_TXN_APPEND_FAIL_AT", i)) {
                throw std::runtime_error(
                    "injected failure after " + std::to_string(i) + " of " + std::to_string(changes.size()) +
                    " transaction frames");
            }
            if (ConsumeFailpointAt("CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", i)) {
                ExitAbruptly(86);
            }
            if (i == changes.size()) {
                break;
            }
            auto& change = changes[i];
            AppendTxnFrameLocked(change.target->coord, change.target->chunk, change.bytes,
                change.new_wal, change.append_started);
            if (change.prefix) feed_slots_->prefix_index().Commit(std::move(*change.prefix));
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_COMMIT_PUBLISH_ONCE");
        flush_indexes = CommitWithSecondaryIndexes<Indexed>(version,
            [&](const auto& stage) { plan.VisitIndexes(stage); }, [&](const auto& publish) {
            // Replacing the intent with its commit form is the commit point.
            bool replaced = false;
            try {
                AtomicWrite(
                    intent_path,
                    commit_record,
                    /*fsync_file=*/true,
                    /*fsync_directory=*/true,
                    &replaced,
                    "CHUNKDB_FAILPOINT_TXN_COMMIT_INTENT_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", true, EnterStatementDecision);
            } catch (...) {
                if (!replaced) {
                    throw;
                }
                // The visible commit form may survive a crash. Keep it for
                // recovery without confirming it with a second directory sync.
                ScopedDurabilitySync::Fail();
                commit_durable = false;
                try {
                    commit_sync_error = CurrentExceptionMessage();
                } catch (const std::bad_alloc&) {
                    commit_sync_error.clear();
                }
            }
            publish();
        });
    } catch (...) {
        const std::string error = CurrentExceptionMessage();
        // Nothing is committed: the WALs go back to their boundaries, then
        // the intent goes. While the intent stays, the next start truncates
        // every WAL it lists, so none of them may take another write.
        if (durability_poisoned_.load(std::memory_order_acquire)) {
            // The durable rollback intent still owns these boundaries.
            // Keep the generation open and let recovery neutralize the WALs.
            for (const auto& change : changes) change.target->chunk->wal_repair_failed = true;
            throw std::runtime_error(
                "the transaction was not applied: " + error +
                "; the store is fail-closed until RECOVER TABLE or a restart");
        }
        std::string repair_error;
        for (auto& change : changes) {
            if (!change.append_started) {
                continue;
            }
            try {
                const WalPathBuffer wal_buffer(data_dir_, geometry_, change.target->coord);
                TruncateWalTail(change.target->coord, change.target->chunk, change.boundary, /*force_sync=*/true,
                    WalPathName(wal_buffer));
            } catch (const std::exception& truncate_error) {
                repair_error = truncate_error.what();
                break;
            }
        }
        if (repair_error.empty()) {
            try {
                if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TXN_INTENT_REMOVE_FAIL_ONCE")) {
                    throw std::runtime_error("injected transaction intent removal failure");
                }
                std::error_code remove_ec;
                if (!std::filesystem::remove(intent_path, remove_ec) || remove_ec) {
                    throw std::runtime_error(
                        "failed to remove transaction intent " + intent_path.string() +
                        (remove_ec ? " (" + remove_ec.message() + ")" : std::string()));
                }
                SyncDirectoryPath(intent_dir);
            } catch (const std::exception& remove_error) {
                repair_error = remove_error.what();
            }
        }
        if (!repair_error.empty()) {
            for (const auto& change : changes) {
                change.target->chunk->wal_repair_failed = true;
            }
            const std::string reason =
                "repairing the WALs of a failed transaction failed: " + repair_error + " (after: " + error + ")";
            LogMessage(
                LogLevel::kError,
                LogComponent::kRecovery,
                "failed to repair the WALs of a failed transaction; poisoning store",
                {{"version", std::to_string(version)}, {"error", error}, {"repair_error", repair_error}});
            PoisonDurability(reason);
            // The generation stays odd until a restart repairs the WALs.
            throw std::runtime_error(
                "the transaction was not applied: " + error + "; its WALs could not be repaired (" + repair_error +
                "), the table is fail-closed until RECOVER TABLE or a restart, whose recovery removes the transaction");
        }
        snapshot_write.Finish();
        throw;
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE");

    // Committed. From here no failure may escape: an error would read as
    // "not applied", and a retry would apply the transaction twice. What
    // follows is either non-throwing or contained, as after an ordinary
    // write's commit point (FinishOrdinaryMutationLocked).

    if (replicated != nullptr) {
        // The pre-WAL check and APPLY admission keep the live clock at or
        // below version. The producer bound stays held while a new snapshot
        // sees this revision, and an older one counted itself before reading
        // the clock.
        version_clock_.store(version + 1U, std::memory_order_seq_cst);
        plan.keep_states = txn_history_->OpenCount() > 0U;
    }

    PublishTxnStage(plan, block_memory);
    if (!commit_durable) {
        // A writer waiting on one of these chunks may have passed the table
        // check. Recovery may still cut its WAL back to the rollback intent.
        for (const auto& change : changes) change.target->chunk->wal_repair_failed = true;
        durability_poisoned_.store(true, std::memory_order_release);
    }
    feed->Commit();
    locks.Release();
    txn_history_->PauseForTests(TxnPausePoint::kBeforePostCommitOutcome);

    // Called inside a handler: names the exception being handled.
    const auto log_contained = [](const char* message, std::uint64_t commit_version) noexcept {
        try {
            LogMessage(
                LogLevel::kWarn,
                LogComponent::kRecovery,
                message,
                {{"version", std::to_string(commit_version)}, {"error", CurrentExceptionMessage()}});
        } catch (...) {
            // Logging is best-effort; the commit stands.
        }
    };

    if (!commit_durable) {
        // The fence is already in force. Record the reason and report the
        // uncertain outcome of the visible commit record.
        try {
            PoisonDurability(
                "transaction commit record " + intent_path.string() +
                " could not be made durable: " + commit_sync_error);
        } catch (...) {
            // The store is fail-closed already; only the reason is missing.
        }
        try {
            throw WriteOutcomeUnknownError(
                "the transaction may or may not be applied: its commit record could not be made durable (" +
                commit_sync_error + "); the table is fail-closed until RECOVER TABLE or a restart",
                WriteOutcomeUnknownError::Stage::kTransactionCommitSync);
        } catch (const WriteOutcomeUnknownError&) {
            throw;
        } catch (...) {
            throw unknown_outcome;
        }
    }
    // The outcome is settled and published: a snapshot that includes this
    // commit, and a backup cut, need not wait for the cleanup below.
    feed.reset();
    txn_history_->PauseForTests(TxnPausePoint::kBeforePostCommitCheckpoints);

    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_INTENT_UNLINK_ONCE");
    try {
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TXN_INTENT_UNLINK_FAIL_ONCE")) {
            throw std::runtime_error("injected transaction intent unlink failure");
        }
        std::error_code remove_ec;
        if (!std::filesystem::remove(intent_path, remove_ec) || remove_ec) {
            throw std::runtime_error(
                "failed to remove " + intent_path.string() +
                (remove_ec ? " (" + remove_ec.message() + ")" : std::string()));
        }
        SyncDirectoryPath(intent_dir);
    } catch (...) {
        // A retained commit form keeps the frames at the next start, as an
        // absent intent does.
        log_contained("transaction committed but its intent could not be removed", version);
    }
    try {
        snapshot_write.Finish();
    } catch (...) {
        // Committed; the epoch stays failed, so later transitions fail
        // closed until restart.
        log_contained("transaction committed but snapshot generation could not be republished", version);
    }

    // The usual checkpoint checks, one chunk at a time; a failure is retried
    // by a later write, as after an ordinary write.
    for (const auto& change : changes) {
        try {
            const auto& chunk = change.target->chunk;
            std::unique_lock lock(chunk->mutex);
            if (!BackgroundRelaxedCheckpoints()) AwaitChunkFilesLocked(lock, *chunk);
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TXN_AFTER_COMMIT_THROW_ONCE")) {
                // Not a std::exception: whatever is thrown is contained.
                throw 86;
            }
            MaybeCheckpointChunk(change.target->coord, chunk, flush_indexes);
        } catch (...) {
            log_contained("transaction committed in WAL but checkpoint handling failed; retaining WAL for retry", version);
        }
    }
    return version;
}

namespace {
std::pmr::memory_resource* GroupMemory(std::span<const TxnGroupTable> tables) {
    std::pmr::memory_resource* memory = std::pmr::get_default_resource();
    for (const auto& table : tables)
        if (table.memory) memory = table.memory;
    return memory;
}
}  // namespace

ChunkStore::TxnGroupPlan::TxnGroupPlan(std::span<const TxnGroupTable> tables)
    : memory(GroupMemory(tables)), targets(memory), locks(memory) {}

namespace {
// Of a push, or of the current write scope.
const std::string* GroupTag(const std::vector<TxnGroupTable>& tables, const WriteMetadata* metadata,
    const CommitTxn* source) {
    if (source != nullptr) return tables.front().source_tag;
    return metadata != nullptr ? metadata->tag : nullptr;
}

// Whether the commit is a cross-table one. A commit that writes one table is
// a group for its ID or its replication log only.
bool WritesSeveralTables(const std::vector<TxnGroupTable>& tables) {
    return std::count_if(tables.begin(), tables.end(), [](const TxnGroupTable& table) { return table.writer; }) > 1;
}
}  // namespace

// Locks every chunk of the group and decides it: conditions, snapshots,
// checks and the changed chunks. Nothing is written and no revision is taken.
// False when an edit refuses the write.
bool ChunkStore::PlanTransactionGroup(TxnGroupPlan& group, std::vector<TxnGroupTable>& tables,
    std::chrono::steady_clock::time_point deadline, const WriteMetadata* metadata, bool force_change,
    const CommitTxn* source, bool managed) {
    constexpr auto kNoWrite = TxnStage::kNoWrite;
    for (const auto& table : tables)
        if (table.snapshot) deadline = std::min(deadline, table.snapshot->deadline_);
    // A table that a statement only reads has no snapshot either.
    const bool statement_group = managed && std::any_of(tables.begin(), tables.end(),
        [](const TxnGroupTable& table) { return table.statement != nullptr; });
    for (auto& table : tables) {
        auto& store = *table.store;
        if (table.snapshot) store.RequireOwnTxnSnapshot(*table.snapshot);
        else if (table.writer ? !table.edit && !(table.statement && managed) : !statement_group)
            throw std::logic_error("a transaction table has no snapshot");
        store.ThrowIfDurabilityPoisoned();
        if (!table.writer) continue;
        RequireFeature(store.features_, *FindFeature("commit_groups"));
        if (store.managed_ != managed) throw std::logic_error("a managed table changes only through the replication log");
        if (store.access_mode_ != AccessMode::kReadWrite || store.allow_multiple_processes_ ||
            store.follower_base_.has_value() != (source != nullptr))
            throw std::invalid_argument(source != nullptr ? "a replicated group requires writable follower tables"
                                                          : "cross-table transactions require writable primary tables");
        if (source != nullptr &&
            (table.source_revision == 0U || table.source_revision < store.version_clock_.load(std::memory_order_seq_cst)))
            throw std::invalid_argument("the push's revision is not above the follower's revision");
        // An edit has its state, and that state its checks, under the locks.
        if (table.edit) table.writes.assign(1U, TxnChunkWrite{.coord = table.edit->coord, .state = {}});
        else store.ValidateTxnWrites(table.writes, /*with_states=*/table.statement == nullptr);
        // A managed commit changes no index here: applying it does.
        if (store.secondary_indexes_ && !managed)
            group.admissions.push_back(LockSecondaryIndexMutation(*store.secondary_indexes_));
    }

    auto& targets = group.targets;
    std::size_t written = 0U;
    for (const auto& table : tables) {
        const auto& writes = table.writes;
        for (std::size_t i = 0; i < writes.size(); ++i)
            targets.push_back({writes[i].coord, i, nullptr, table.store});
        written += writes.size();
        for (const auto& coord : table.reads) {
            const auto at = std::lower_bound(writes.begin(), writes.end(), coord,
                [](const TxnChunkWrite& write, const ChunkCoord& key) { return write.coord < key; });
            if (at == writes.end() || at->coord != coord)
                targets.push_back({coord, kNoWrite, nullptr, table.store});
        }
        if (!table.deltas) continue;
        const auto first = targets.size();
        for (const auto& [key, entry] : table.deltas->rows()) {
            if (targets.size() == first || targets.back().coord != key.chunk)
                targets.push_back({key.chunk, kNoWrite, nullptr, table.store, false});
            if (entry.action != TxnBlockAction::kObserve && !targets.back().sparse_write) {
                ++written;
                targets.back().sparse_write = true;
            }
        }
    }
    // APPLY takes the primary's commit whatever this directory's limit.
    if (source == nullptr && written > tables.front().store->query_limits_.txn_max_written_chunks)
        throw std::invalid_argument("cross-table transaction exceeds the written chunk limit");

    TxnStage::Lock(targets, group.locks, deadline);
    for (const auto& table : tables) {
        if (!table.statement || !table.statement->locked) continue;
        for (const auto& target : targets) table.statement->locked(*target.store, target.coord, *target.chunk);
    }
    // One time for the whole commit, so that a restore to a time never falls
    // between two of its tables. Taken with every chunk locked, it is at or
    // above the clock of each written table. A follower keeps the times of the
    // source, and zero lets a commit of one table take its own time later.
    std::uint64_t shared_time_ms = 0U;
    if (source == nullptr && WritesSeveralTables(tables)) {
        for (const auto& target : targets)
            if (target.write != kNoWrite || target.sparse_write)
                shared_time_ms = std::max(shared_time_ms, target.store->NextCommitTimeMs(*target.chunk));
    }
    auto& parts = group.parts;
    parts.reserve(tables.size());
    auto& member_count = group.member_count;
    const auto* tag = GroupTag(tables, metadata, source);
    std::size_t offset = 0U;
    for (auto& table : tables) {
        auto& store = *table.store;
        store.ThrowIfDurabilityPoisoned();
        auto& part = *parts.emplace_back(std::make_unique<TxnGroupPlan::Participant>(group.memory));
        auto& plan = part.plan;
        const auto begin = offset;
        std::vector<ChunkCoord> whole;
        while (offset < targets.size() && targets[offset].store == &store) {
            const auto& target = targets[offset++];
            if (target.whole) whole.push_back(target.coord);
        }
        plan.targets = std::span(targets).subspan(begin, offset - begin);
        if (table.writer) plan.commit_time_ms = shared_time_ms;
        if (auto* edit = table.edit) {
            const auto& chunk = *plan.targets.front().chunk;
            auto& state = table.writes.front().state;
            state = {.version = chunk.version, .payload = chunk.payload, .presence_bitmap = chunk.presence_bitmap,
                .vars = chunk.vars, .written = chunk.written, .commit_time_ms = chunk.commit_time_ms,
                .chunk_columns = chunk.chunk_columns};
            if (shared_time_ms == 0U) plan.commit_time_ms = store.NextCommitTimeMs(chunk);
            edit->revision = store.ReportedVersion(chunk.version);
            if (!edit->apply(state, plan.commit_time_ms)) return false;
            store.ValidateTxnWrites(table.writes);
        }
        if (const auto* statement = table.statement) {
            if (shared_time_ms == 0U)
                for (const auto& target : plan.targets)
                    if (target.write != kNoWrite) plan.commit_time_ms = store.NextCommitTimeMs(*target.chunk);
            for (auto& target : std::span(targets).subspan(begin, offset - begin))
                if (target.write != kNoWrite &&
                    !store.PrepareStatementWrite(*statement, *target.chunk, plan.commit_time_ms, table.writes[target.write]))
                    target.write = kNoWrite;
        } else {
            plan.ValidateLocked(store, table.writes);
        }
        if (table.snapshot) store.txn_history_->ValidateAndEnd(*table.snapshot, whole);
        part.metadata = {.message = table.publishes_message && metadata ? metadata->message : nullptr,
            .tag = table.writer ? tag : nullptr};
        if (part.metadata.message) RequireFeature(store.features_, *FindFeature("messages"));
        if (part.metadata.tag) RequireFeature(store.features_, *FindFeature("write_tags"));
        part.replicated = {.revision = table.source_revision, .commit_time_ms = table.source_time_ms, .txn = {}, .tag = {}};
        // The decision of a commit with an ID needs a frame, so the last
        // written table logs one when no table changed.
        const bool force_last = force_change && table.writer && member_count == 0U &&
            std::none_of(tables.begin() + static_cast<std::ptrdiff_t>(parts.size()), tables.end(),
                [](const TxnGroupTable& later) { return later.writer; });
        store.PlanTxnStage(plan, table.writes, source != nullptr ? &part.replicated : nullptr, table.deltas,
            &part.metadata, force_last);
        if (!table.writer && !plan.changes.empty()) throw std::logic_error("read participant has changes");
        if (table.statement) {
            for (const auto& change : plan.changes) table.statement->changed(*change.target->chunk, *change.write);
            if (plan.changes.empty()) table.statement->reply(0U, {});
        }
        member_count += plan.changes.size();
    }
    if (offset != targets.size()) throw std::logic_error("unordered transaction tables");
    // Before any table takes its revision: no later commit of a changed table
    // gets an earlier time. A refused commit leaves the clocks of the other
    // tables alone.
    for (std::size_t i = 0U; i < tables.size(); ++i) {
        if (parts[i]->plan.changes.empty()) continue;
        auto& clock = tables[i].store->last_commit_time_ms_;
        auto last = clock.load(std::memory_order_relaxed);
        while (last < shared_time_ms && !clock.compare_exchange_weak(
                last, shared_time_ms, std::memory_order_relaxed, std::memory_order_relaxed)) {}
    }
    return true;
}

std::vector<std::uint8_t> ChunkStore::TransactionGroupIdentity(const TxnGroupPlan& group,
    const std::vector<TxnGroupTable>& tables, std::uint64_t txn) {
    if (!WritesSeveralTables(tables)) return {};
    CommitTxn identity{.id = txn};
    for (std::size_t i = 0; i < tables.size(); ++i)
        if (!group.parts[i]->plan.changes.empty())
            identity.tables.push_back({tables[i].name, tables[i].store->store_id_});
    if (identity.tables.size() > kMaxCommitTxnTables)
        throw std::invalid_argument("a transaction changes at most " + std::to_string(kMaxCommitTxnTables) + " tables");
    std::sort(identity.tables.begin(), identity.tables.end(),
        [](const auto& lhs, const auto& rhs) { return lhs.name < rhs.name; });
    return EncodeCommitTxn(identity);
}

// The catalog owns the directory slot and all participant leases. Keep all
// producer bounds and chunk locks until every table has published its state.
std::string ChunkStore::CommitTransactionGroup(TxnGroupJournal& journal, std::vector<TxnGroupTable> tables,
    std::chrono::steady_clock::time_point deadline, const CommitTxn* source) {
    auto& decision = journal.decision;
    // As in a one-table APPLY, the scope's message and tag are not the source's.
    const auto* metadata = source == nullptr ? CurrentWriteMetadata() : nullptr;
    if (const auto* tag = GroupTag(tables, metadata, source)) decision.tag.emplace(tag->begin(), tag->end());
    for (const auto& table : tables)
        if (table.snapshot) deadline = std::min(deadline, table.snapshot->deadline_);
    TxnGroupPlan planned(tables);
    auto& parts = planned.parts;
    auto& locks = planned.locks;
    const auto& member_count = planned.member_count;
    if (!PlanTransactionGroup(planned, tables, deadline, metadata, decision.request.has_value(), source, false)) return {};
    if (!member_count) return "_\r\n";

    // Every frame names the complete set of changed tables, so all plans
    // come before the first frame. A follower keeps the source's identity. A
    // commit that writes one table is here for its ID only and stays a
    // one-table commit in its frames and feed.
    const auto encoded_txn = source != nullptr ? EncodeCommitTxn(*source)
        : TransactionGroupIdentity(planned, tables, decision.txn);
    for (std::size_t i = 0; i < tables.size(); ++i) {
        auto& table = tables[i];
        if (!table.writer) continue;
        auto& store = *table.store;
        auto& part = *parts[i];
        auto& plan = part.plan;
        if (!plan.changes.empty())
            store.BuildTxnStage(plan, source != nullptr ? &part.replicated : nullptr, table.memory, &part.metadata, encoded_txn);
        decision.versions.push_back({store.store_id_, plan.version, table.name});
        if (!plan.changes.empty() && store.secondary_indexes_)
            store.PrepareSecondaryIndexes(plan.version,
                [&](const auto& visit) { plan.VisitIndexes(visit); }, part.indexes.emplace());
    }

    // Build the result, feed frames and index updates before the first intent.
    auto reply = TxnGroupReply(decision);
    decision.members.reserve(member_count);
    for (std::size_t i = 0; i < tables.size(); ++i) {
        auto& store = *tables[i].store;
        auto& part = *parts[i];
        for (auto& change : part.plan.changes) {
            CheckStatementCancellation();
            const auto coord = change.target->coord;
            part.coords.push_back(coord);
            const WalGroupRef group{decision.id, member_count, decision.members.size()};
            auto& member = decision.members.emplace_back();
            member.table_epoch = store.store_id_;
            member.dims = store.geometry_.dims();
            member.coord = coord;
            member.revision = part.plan.version;
            member.schema_version = store.geometry_.layout().schema().version;
            member.commit_time_ms = part.plan.commit_time_ms;
            member.wal_before_bytes = change.boundary;
            const auto retained = store.coordinate_index_->EmptyBoundary(coord);
            BindTxnGroupMember(member, store.data_dir_, store.geometry_, store.features_,
                retained ? &*retained : nullptr, group, change.bytes);
        }
    }
    const WriteOutcomeUnknownError unknown(
        "the cross-table transaction may have committed; restart the writer to recover the directory decision",
        WriteOutcomeUnknownError::Stage::kTransactionCommitSync, /*restart_required=*/true);
    struct Generations {
        std::vector<std::unique_ptr<SnapshotGenerationWriteGuard>> active;
        ~Generations() { while (!active.empty()) active.pop_back(); }
        void Finish() {
            while (!active.empty()) {
                active.back()->Finish();
                active.pop_back();
            }
        }
    } generations;
    generations.active.reserve(parts.size());
    const auto fence = [&](const char* error) noexcept {
        journal.Fence();
        for (std::size_t i = 0; i < parts.size(); ++i) {
            if (!tables[i].writer) continue;
            for (auto& change : parts[i]->plan.changes) change.target->chunk->wal_repair_failed = true;
            tables[i].store->durability_poisoned_.store(true, std::memory_order_release);
        }
        try {
            const auto reason = "a cross-table transaction needs writer recovery: " + std::string(error);
            for (const auto& table : tables)
                if (table.writer) table.store->PoisonDurability(reason);
            LogMessage(LogLevel::kError, LogComponent::kRecovery,
                "cross-table transaction left a pending decision; its tables are fail-closed until a writer restart",
                {{"txn", std::to_string(decision.txn)}, {"error", error}});
        } catch (const std::exception&) {
            // The fence is in force; only the reason is missing.
        }
    };
    bool prepared = false;
    bool decided = false;
    try {
        for (std::size_t i = 0; i < parts.size(); ++i)
            if (!parts[i]->coords.empty())
                generations.active.push_back(std::make_unique<SnapshotGenerationWriteGuard>(
                    tables[i].store, parts[i]->coords));
        journal.Prepare(prepared);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_INTENT_PUBLISH_ONCE");
        std::size_t ordinal = 0U;
        const auto check_append = [&] {
            if (ConsumeFailpointAt("CHUNKDB_FAILPOINT_TXN_APPEND_FAIL_AT", ordinal))
                throw std::runtime_error("injected cross-table transaction append failure");
            if (ConsumeFailpointAt("CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", ordinal)) ExitAbruptly(86);
            CheckStatementCancellation();
        };
        check_append();
        for (std::size_t i = 0; i < parts.size(); ++i) {
            auto& store = *tables[i].store;
            const ScopedDurabilitySync sync(store.durability_sync_state_.get());
            for (auto& change : parts[i]->plan.changes) {
                // A feed reader seeds a coordinate it does not know from the
                // live WAL, and refuses a GROUP frame. The native positions
                // go in first: readers stop below this unfinished revision.
                if (change.prefix) {
                    store.feed_slots_->prefix_index().Commit(std::move(*change.prefix));
                    change.prefix_published = true;
                }
                store.AppendTxnFrameLocked(change.target->coord, change.target->chunk, change.bytes,
                    change.new_wal, change.append_started);
                ++ordinal;
                check_append();
            }
        }
        for (const auto& table : tables) table.store->ThrowIfDurabilityPoisoned();
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_COMMIT_PUBLISH_ONCE");
        journal.Decide(decided, deadline);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE");

        // Checkpoints can proceed independently once every grouped tail
        // has been atomically replaced by its replayable native frame.
        ordinal = 0U;
        for (std::size_t i = 0; i < parts.size(); ++i) {
            auto& store = *tables[i].store;
            const ScopedDurabilitySync sync(store.durability_sync_state_.get());
            for (auto& change : parts[i]->plan.changes) {
                const auto wal = ChunkWalPath(store.data_dir_, store.geometry_, change.target->coord);
                std::lock_guard publish(store.checkpoint_publish_mutex_);
                InstallTxnGroupMember(wal, decision.members[ordinal], {decision.id, member_count, ordinal});
                ++ordinal;
                CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TXN_GROUP_AFTER_INSTALL_ONCE");
            }
        }
        for (std::size_t i = 0; i < parts.size(); ++i) {
            if (!tables[i].edit) continue;
            tables[i].edit->applied = true;
            tables[i].edit->revision = parts[i]->plan.version;
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_INTENT_UNLINK_ONCE");
        journal.Retire(true);
    } catch (const std::exception& error) {
        if (decided) {
            fence(error.what());
            throw unknown;
        }
        try {
            if (prepared) {
                for (std::size_t i = 0; i < parts.size(); ++i) {
                    auto& store = *tables[i].store;
                    const ScopedDurabilitySync sync(store.durability_sync_state_.get());
                    store.ThrowIfDurabilityPoisoned();
                    for (auto& change : parts[i]->plan.changes) {
                        if (!change.append_started) {
                            if (change.prefix_published)
                                store.feed_slots_->prefix_index().Truncate(change.target->coord, change.boundary);
                            continue;
                        }
                        const WalPathBuffer path(store.data_dir_, store.geometry_, change.target->coord);
                        store.TruncateWalTail(change.target->coord, change.target->chunk, change.boundary,
                            true, store.WalPathName(path));
                    }
                }
                journal.Retire(false);
            }
            generations.Finish();
        } catch (const std::exception& repair_error) {
            fence(repair_error.what());
            throw;
        }
        throw;
    }

    if (source != nullptr) {
        // As for one follower, the clocks advance only at the commit point.
        // Every producer bound stays held until all tables published, so no
        // snapshot certifies a cut between them.
        for (std::size_t i = 0; i < parts.size(); ++i) {
            auto& plan = parts[i]->plan;
            auto& store = *tables[i].store;
            store.version_clock_.store(plan.version + 1U, std::memory_order_seq_cst);
            plan.keep_states = store.txn_history_->OpenCount() > 0U;
        }
    }
    for (std::size_t i = 0; i < parts.size(); ++i) {
        auto& part = *parts[i];
        auto& store = *tables[i].store;
        if (part.plan.changes.empty()) continue;
        if (part.indexes) part.indexes->Publish();
        store.PublishTxnStage(part.plan, tables[i].memory);
    }
    for (const auto& part : parts)
        if (part->plan.feed) part->plan.feed->Commit();
    journal.Published();
    try {
        generations.Finish();
    } catch (const std::exception& error) {
        fence(error.what());
        throw unknown;
    }
    locks.Release();
    for (const auto& table : tables)
        table.store->txn_history_->PauseForTests(TxnPausePoint::kBeforePostCommitOutcome);
    for (auto& part : parts) part->plan.feed.reset();
    for (std::size_t i = 0; i < parts.size(); ++i) {
        auto& store = *tables[i].store;
        const ScopedDurabilitySync sync(store.durability_sync_state_.get());
        for (const auto& change : parts[i]->plan.changes) {
            try {
                const auto& chunk = change.target->chunk;
                std::unique_lock lock(chunk->mutex);
                if (!store.BackgroundRelaxedCheckpoints()) store.AwaitChunkFilesLocked(lock, *chunk);
                store.MaybeCheckpointChunk(change.target->coord, chunk, &ChunkStore::FlushSecondaryIndexes);
            } catch (const std::exception& error) {
                LogMessage(LogLevel::kWarn, LogComponent::kRecovery,
                    "cross-table commit retained WAL after checkpoint failure", {{"error", error.what()}});
            }
        }
    }
    return reply;
}

}  // namespace chunkdb
