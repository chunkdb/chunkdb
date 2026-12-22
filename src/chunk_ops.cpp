#include <algorithm>
#include <array>
#include <cstdlib>
#include <limits>
#include <mutex>
#include <random>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "block_checks.hpp"
#include "chunk_store_internal.hpp"
#include "statement_control.hpp"
#include "table_indexes.hpp"
#include "checkpoint.hpp"
#include "durability_io.hpp"
#include "chunkdb/bit_codec.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "txn_history.hpp"
#include "wal_writer.hpp"
#include "wal_path.hpp"
#include "change_feed.hpp"

namespace chunkdb {

template <bool Indexed>
bool ChunkStore::ApplyFullChunkStateLocked(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& chunk,
    std::vector<std::uint8_t> new_payload,
    std::vector<std::uint8_t> new_presence,
    VarUpdate var_update,
    std::shared_ptr<const ChunkColumnState> chunk_columns, bool force_write) {
    const bool supplied_chunk_columns = chunk_columns != nullptr;
    if (!chunk_columns) chunk_columns = chunk->chunk_columns ? chunk->chunk_columns : geometry_.default_chunk_columns();
    if (!chunk->written && geometry_.chunk_columns_require_initialization() && !supplied_chunk_columns)
        throw std::invalid_argument("a first write must supply the REQUIRED chunk columns");
    const bool metadata_changed = chunk_columns ?
        !chunk->chunk_columns || chunk_columns->bytes != chunk->chunk_columns->bytes : chunk->chunk_columns != nullptr;
    // A write that publishes a message commits even an unchanged state.
    const auto* metadata = WriteMetadataForWal();
    const auto* message = metadata ? metadata->message : nullptr;
    if (new_payload == chunk->payload && new_presence == chunk->presence_bitmap &&
        var_update.empty() && !metadata_changed && (!force_write || chunk->written) && message == nullptr) {
        return false;
    }
    std::optional<std::uint64_t> stamped_time;
    if (!geometry_.layout().commit_time_columns().empty()) [[unlikely]] {
        stamped_time = NextCommitTimeMs(*chunk);
        geometry_.layout().StampCommitTime(chunk->payload, chunk->presence_bitmap, new_presence,
            VarChangedBlocks(chunk->vars, var_update, geometry_.layout().block_count()), *stamped_time, &new_payload);
    }
    RequireVarWrite(chunk->vars, var_update, chunk_columns ? chunk_columns->variable_bytes : 0U,
        chunk->written && chunk->chunk_columns ? chunk->chunk_columns->variable_bytes : 0U);
    RequirePendingFits(new_payload, new_presence);
    if (const auto* checks = geometry_.checks())
        checks->RequireChangedAfter(
            chunk_coord, new_payload, new_presence, var_update, chunk->payload, chunk->presence_bitmap, chunk->vars);
    // A WAL whose failed write or transaction could not be repaired takes
    // nothing more until a restart repairs it.
    if (chunk->wal_repair_failed) {
        throw std::runtime_error(
            "chunk (" + std::to_string(chunk_coord.x) + "," + std::to_string(chunk_coord.y) +
            ") is fail-closed: its WAL could not be repaired; reopen the store with RECOVER TABLE or a restart");
    }

    // The whole canonical state is logged as one WAL frame starting at
    // offset zero. Replay applies a frame completely or not at all, so the
    // mutation is atomic across crash recovery for every geometry.

    // The rollback boundary below must cover every acknowledged frame and be
    // durable before an intent names it: a rollback to it would cut off
    // frames still in the batch, and a boundary past the synced end of the
    // WAL can be gone after a power loss, leaving an intent that cannot be
    // applied. A relaxed write, or a process that crashed, may also have
    // left the image this frame's value records apply over without a sync.
    if (BackgroundRelaxedCheckpoints()) CheckChunkCheckpointFailureLocked(chunk_coord, chunk);
    const ScopedDurabilitySync sync_scope(durability_sync_state_.get());
    const WalPathBuffer wal_buffer(data_dir_, geometry_, chunk_coord);
    const auto wal_path = WalPathName(wal_buffer);
    MakeWalBoundaryDurableLocked(chunk_coord, chunk, /*own_stream=*/false, wal_path);

    // Reserve the version token before anything about this mutation can become
    // visible. Reserving (and, if needed, persisting a higher ceiling) up front
    // means a version-allocation failure happens before the WAL append, so a
    // conditional mutation can never be committed on disk and then fail while
    // trying to obtain a token. A reserved-but-unused token is simply skipped,
    // which is harmless: the clock only has to stay monotonic.
    FeedWriteGuard feed(*this);
    feed.Before(chunk_coord, chunk->payload, chunk->presence_bitmap, chunk->vars, chunk->chunk_columns.get(), chunk->written);
    const std::uint64_t reserved_version = NextChunkVersion();
    feed.Version(reserved_version);
    const std::uint64_t commit_time_ms = stamped_time ? *stamped_time : NextCommitTimeMs(*chunk);
    // The state this write replaces, while a transaction is open.
    TxnKeep keep =
        PrepareTxnKeepLocked(chunk_coord, *chunk, reserved_version, supplied_chunk_columns, /*whole_chunk=*/true);

    // Snapshot every component needed for a full rollback. CurrentWalFileSize
    // throws on an inspection error rather than reporting an empty WAL, so a
    // failed rollback can never silently drop the truncation baseline.
    const std::uint64_t committed_wal_size = CurrentWalFileSize(*chunk, wal_path);
    const bool sync_required = durability_mode_ != DurabilityMode::kRelaxed;
    const auto saved_wal_batch = chunk->wal_batch;
    const auto saved_pending_updates = chunk->pending_updates;
    const auto saved_wal_bytes = chunk->wal_bytes;
    const auto saved_pending_wal_flush_updates = chunk->pending_wal_flush_updates;
    const WriteOutcomeUnknownError unknown_outcome(
        "the conditional write may or may not be applied: its commit record could not be made durable"
        "; the store is fail-closed until RECOVER TABLE or a restart",
        WriteOutcomeUnknownError::Stage::kConditionalCommitSync);
    SnapshotGenerationWriteGuard snapshot_write(this, chunk_coord);
    std::filesystem::path rollback_intent_path;
    try {
        rollback_intent_path =
            WriteConditionalRollbackIntent(chunk_coord, *chunk, committed_wal_size);
    } catch (...) {
        snapshot_write.Finish();
        throw;
    }

    // Intent establishment completed. Only now may the live vectors change.
    // The replaced vectors are kept for a rollback, not copied.
    auto previous_payload = std::exchange(chunk->payload, std::move(new_payload));
    auto previous_presence = std::exchange(chunk->presence_bitmap, std::move(new_presence));
    auto previous_chunk_columns = std::exchange(chunk->chunk_columns, std::move(chunk_columns));

    bool commit_record_durable = false;
    IndexCheckpoint flush_indexes = &ChunkStore::FlushSecondaryIndexes;
    VarUndo var_undo;
    try {
        if (!var_update.empty()) {
            var_undo = ApplyVarUpdate(&chunk->vars, std::move(var_update));
        }
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CONDITIONAL_AFTER_INTENT_PUBLISH_ONCE")) {
            throw std::runtime_error(
                "injected conditional failure after rollback-intent publication");
        }
        // Log the payload and the presence bitmap as separate spans: a span
        // never straddles the payload/presence boundary, so replay's shape
        // guard stays strict even when a large state splits into several
        // records. The frame keeps the whole replace atomic.
        WalFrameBuilder frame(&chunk->wal_batch, geometry_.layout().schema().version, {}, SlotWriteUser(),
            false, message, metadata ? metadata->tag : nullptr);
        // Sized once, so a large state is not copied again as the batch grows.
        frame.Reserve(
            WalFrameBuilder::SpanRecordBytes(chunk->payload.size()) +
            WalFrameBuilder::SpanRecordBytes(chunk->presence_bitmap.size()) +
            WalFrameBuilder::VarUpdateRecordBytes(chunk->vars, var_undo) +
            (metadata_changed && chunk->chunk_columns ?
                    WalFrameBuilder::ChunkColumnsRecordBytes(*chunk->chunk_columns) : 0U));
        frame.AppendSpan(0U, chunk->payload.data(), chunk->payload.size());
        frame.AppendSpan(
            static_cast<std::uint32_t>(geometry_.ChunkPayloadBytes()),
            chunk->presence_bitmap.data(),
            chunk->presence_bitmap.size());
        frame.AppendVarUpdate(chunk->vars, var_undo);
        if (metadata_changed && chunk->chunk_columns) frame.AppendChunkColumns(*chunk->chunk_columns);
        const std::size_t appended_bytes = frame.Finish(reserved_version, commit_time_ms);
        feed.Capture(chunk->wal_batch, appended_bytes);

        // One mutation, whatever its record count.
        chunk->pending_wal_flush_updates += 1;
        if (sync_required || chunk->pending_wal_flush_updates >= wal_group_commit_updates_) {
            FlushWalBatch(chunk_coord, chunk, sync_required, /*allow_pool=*/true, WalFlushMode::kConditional, &wal_path);
        }

        chunk->pending_updates += 1;
        chunk->wal_bytes += appended_bytes;

        PauseConditionalMutationForTests(
            ConditionalMutationPausePoint::kAfterWalAppend);

        // Deterministic hook simulating a post-append failure (e.g. a later
        // durability step) that forces the rollback path with the rejected
        // record already on disk.
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CONDITIONAL_AFTER_WAL_APPEND_ONCE")) {
            throw std::runtime_error("injected conditional-mutation failure after WAL append");
        }

        // Publishing and syncing CKRC is the commit point. Recovery preserves
        // the WAL whether the committed marker or its later unlink survives.
        flush_indexes = CommitWithSecondaryIndexes<Indexed>(reserved_version,
            [&](const auto& stage) { stage(chunk_coord, chunk->presence_bitmap, chunk->payload, chunk->vars); },
            [&](const auto& publish) {
                commit_record_durable = PublishConditionalCommitIntent(rollback_intent_path, committed_wal_size);
                if (!commit_record_durable && durability_poisoned_.load(std::memory_order_acquire)) {
                    // Recovery may still find the rollback form of this intent.
                    chunk->wal_repair_failed = true;
                }
                publish();
            });
    } catch (const std::exception& error) {
        // CKRB still owns the prior boundary, so fully roll back memory and
        // the WAL tail. If local repair cannot finish, startup repeats the
        // repair before replay and the live store is poisoned.
        chunk->payload = std::move(previous_payload);
        chunk->presence_bitmap = std::move(previous_presence);
        chunk->chunk_columns = std::move(previous_chunk_columns);
        UndoVarUpdate(&chunk->vars, std::move(var_undo));
        chunk->wal_batch = saved_wal_batch;
        chunk->pending_updates = saved_pending_updates;
        chunk->wal_bytes = saved_wal_bytes;
        chunk->pending_wal_flush_updates = saved_pending_wal_flush_updates;
        try {
            ThrowIfDurabilityPoisoned();
            // Synced in every mode before the intent goes: once it is gone,
            // nothing else would cut the rejected frame off after a crash.
            TruncateWalTail(chunk_coord, chunk, committed_wal_size, /*force_sync=*/true, wal_path);
            std::error_code remove_intent_ec;
            std::filesystem::remove(rollback_intent_path, remove_intent_ec);
            if (remove_intent_ec) {
                throw std::runtime_error(
                    "failed to clear rollback intent after WAL repair: " +
                    rollback_intent_path.string() + " (" +
                    remove_intent_ec.message() + ")");
            }
            SyncDirectoryPath(rollback_intent_path.parent_path());
        } catch (const std::exception& truncate_error) {
            // The freshly appended WAL record could not be neutralized, so on a
            // later crash recovery repairs it from the retained durable intent.
            // Memory has already been rolled back, so continuing to serve would
            // leave memory and disk incoherent. Fail closed first, with a
            // reason that cannot fail to build, then name it and log it.
            chunk->wal_repair_failed = true;
            PoisonDurability(std::string());
            try {
                PoisonDurability(
                    "WAL rollback after a rejected conditional mutation on chunk (" +
                    std::to_string(chunk_coord.x) + "," + std::to_string(chunk_coord.y) +
                    ") failed: " + truncate_error.what());
                LogMessage(
                    LogLevel::kError,
                    LogComponent::kRecovery,
                    "failed to neutralize WAL after rejected conditional mutation; poisoning store",
                    {
                        {"chunk_x", std::to_string(chunk_coord.x)},
                        {"chunk_y", std::to_string(chunk_coord.y)},
                        {"error", truncate_error.what()},
                    });
            } catch (...) {
                // The store is fail-closed already; only the reason or the
                // log line is missing.
            }
        }
        if (const auto* outcome = dynamic_cast<const WriteOutcomeUnknownError*>(&error);
            outcome != nullptr && outcome->stage() == "wal_append_repair") {
            // Local repair removed the tail, or the durable rollback intent
            // still owns it. Either way recovery cannot apply this write.
            chunk->wal_repair_failed = true;
            PoisonDurability(std::string());
            snapshot_write.Finish();
            throw std::runtime_error(
                "the conditional write was rejected after WAL append repair failed; "
                "reopen the store with RECOVER TABLE or a restart");
        }
        snapshot_write.Finish();
        throw;
    }

    chunk->version = reserved_version;
    chunk->written = true;
    chunk->commit_time_ms = commit_time_ms;
    const auto before_count = std::exchange(chunk->present_blocks, PresentBlockCount(chunk->presence_bitmap));
    keep.coordinate.Publish(chunk->present_blocks != 0U || ChunkColumnsPopulated(geometry_, chunk->chunk_columns.get()),
        reserved_version, before_count, chunk->present_blocks);
    // Still under the chunk's lock, so no read sees the new state without
    // the kept one. No rollback needs the replaced state any more: it is
    // freed before the checkpoint serializes the new one.
    if (!keep.node.empty()) {
        TxnHistory::FillPayload(keep.node, std::move(previous_payload), std::move(previous_presence));
        txn_history_->Publish(keep.node);
        keep.node = TxnHistory::Reservation{};
    }
    std::vector<std::uint8_t>().swap(previous_payload);
    std::vector<std::uint8_t>().swap(previous_presence);
    feed.Commit();
    if (!commit_record_durable) {
        throw unknown_outcome;
    }
    // Past the commit point a failed warning must not turn the committed
    // mutation into a command error. Called inside a handler: names the
    // exception being handled.
    const auto log_committed = [&chunk_coord](const char* message) noexcept {
        try {
            LogMessage(
                LogLevel::kWarn,
                LogComponent::kRecovery,
                message,
                {
                    {"chunk_x", std::to_string(chunk_coord.x)},
                    {"chunk_y", std::to_string(chunk_coord.y)},
                    {"error", CurrentExceptionMessage()},
                });
        } catch (...) {
            // Logging is best-effort; the committed mutation stands.
        }
    };
    try {
        ClearCommittedConditionalIntent(rollback_intent_path);
    } catch (...) {
        // The mutation is committed. CKRC is safe if retained: startup removes
        // it without truncating any WAL bytes. If the unlink survives, normal
        // replay reaches the same committed state.
        log_committed("conditional mutation committed but intent cleanup was incomplete");
    }

    try {
        MaybeCheckpointChunk(chunk_coord, chunk, flush_indexes);
    } catch (...) {
        log_committed(
            "conditional mutation committed in WAL but checkpoint handling failed; "
            "retaining committed mutation for retry");
    }
    try {
        snapshot_write.Finish();
    } catch (...) {
        // The mutation is already committed; a generation-publication
        // failure here must not surface as a command error. The epoch stays
        // failed, so subsequent transitions fail closed until restart.
        log_committed(
            "conditional mutation committed but snapshot generation could not be republished");
    }
    return true;
}

ChunkMutationResult ChunkStore::CasChunkState(
    std::int64_t chunk_x,
    std::int64_t chunk_y,
    std::uint64_t expected_version,
    std::string_view payload_bits,
    std::string_view presence_bits) {
    RequireBitStringBlocks();
    if (access_mode_ == AccessMode::kReadOnly) {
        throw std::invalid_argument("store is read-only");
    }
    ThrowIfDurabilityPoisoned();
    if (payload_bits.size() != geometry_.ChunkPayloadBits()) {
        throw std::invalid_argument("payload bit string length does not match configured chunk size");
    }
    if (presence_bits.size() != geometry_.ChunkBlockCount()) {
        throw std::invalid_argument("presence bit string length does not match configured chunk block count");
    }
    if (!BitCodec::IsBitString(payload_bits) || !BitCodec::IsBitString(presence_bits)) {
        throw std::invalid_argument("bit strings must contain only 0 and 1");
    }
    auto payload = EmptyPayload();
    BitCodec::WriteBits(payload, 0, payload_bits);
    auto presence = EmptyPresenceBitmap();
    BitCodec::WriteBits(presence, 0, presence_bits);
    return CasChunkStateBytes(chunk_x, chunk_y, expected_version, payload, presence);
}

ChunkMutationResult ChunkStore::CasChunkStateBytes(
    std::int64_t chunk_x,
    std::int64_t chunk_y,
    std::uint64_t expected_version,
    const std::vector<std::uint8_t>& payload,
    const std::vector<std::uint8_t>& presence_bitmap) {
    if (geometry_.dims() != 2U) throw std::invalid_argument("chunk coordinates must match the table dimensions");
    if (access_mode_ == AccessMode::kReadOnly) {
        throw std::invalid_argument("store is read-only");
    }
    ThrowIfDurabilityPoisoned();
    if (payload.size() != geometry_.ChunkPayloadBytes()) {
        throw std::invalid_argument("payload byte length does not match configured chunk size");
    }
    if (presence_bitmap.size() != ChunkPresenceBitmapBytes(geometry_)) {
        throw std::invalid_argument("presence byte length does not match configured chunk block count");
    }
    auto new_payload = payload;
    MaskUnusedPayloadBits(geometry_, &new_payload);
    auto new_presence = presence_bitmap;
    MaskUnusedPresenceBits(geometry_, &new_presence);
    CanonicalizeAbsentBlocks(geometry_, new_presence, &new_payload);

    const ChunkCoord chunk_coord{chunk_x, chunk_y};
    return WithSecondaryIndexMutation([&]<bool Indexed>() -> ChunkMutationResult {
        const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
        auto lock = LockStatementChunk(regular_chunk->mutex);
        AwaitIntentChunkFilesLocked(lock, chunk_coord, *regular_chunk);

        if (ReportedVersion(regular_chunk->version) != expected_version) {
            return ChunkMutationResult{.ok = false, .version = ReportedVersion(regular_chunk->version)};
        }
        RequirePendingNotNullKept(regular_chunk->vars, new_presence);
        auto var_update = VarUpdateForState(regular_chunk->vars, new_presence);

        (void)ApplyFullChunkStateLocked<Indexed>(
            chunk_coord,
            regular_chunk,
            std::move(new_payload),
            std::move(new_presence),
            std::move(var_update));
        return ChunkMutationResult{.ok = true, .version = ReportedVersion(regular_chunk->version)};
    });
}

ChunkMutationResult ChunkStore::ApplyChunkBatch(
    std::int64_t chunk_x,
    std::int64_t chunk_y,
    bool has_expected_version,
    std::uint64_t expected_version,
    const std::vector<ChunkBatchOp>& ops) {
    if (geometry_.dims() != 2U) throw std::invalid_argument("chunk coordinates must match the table dimensions");
    RequireBitStringBlocks();
    if (access_mode_ == AccessMode::kReadOnly) {
        throw std::invalid_argument("store is read-only");
    }
    ThrowIfDurabilityPoisoned();
    if (ops.empty() || ops.size() > kMaxChunkBatchOps) {
        throw std::invalid_argument(
            "batch must contain between 1 and " + std::to_string(kMaxChunkBatchOps) + " operations");
    }

    const ChunkCoord chunk_coord{chunk_x, chunk_y};
    const std::size_t block_bits = geometry_.config().block_bits;
    for (const auto& op : ops) {
        const ChunkCoord op_chunk = geometry_.BlockToChunk(op.x, op.y);
        if (!(op_chunk == chunk_coord)) {
            throw std::invalid_argument(
                "batch block (" + std::to_string(op.x) + "," + std::to_string(op.y) +
                ") is outside the target chunk");
        }
        if (op.set) {
            if (op.bits.size() != block_bits) {
                throw std::invalid_argument("bit string length does not match configured block_bits");
            }
            if (!BitCodec::IsBitString(op.bits)) {
                throw std::invalid_argument("bit string must contain only 0 and 1");
            }
        }
    }

    return WithSecondaryIndexMutation([&]<bool Indexed>() -> ChunkMutationResult {
        const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
        auto lock = LockStatementChunk(regular_chunk->mutex);
        AwaitIntentChunkFilesLocked(lock, chunk_coord, *regular_chunk);

        if (has_expected_version && ReportedVersion(regular_chunk->version) != expected_version) {
            return ChunkMutationResult{.ok = false, .version = ReportedVersion(regular_chunk->version)};
        }

        auto new_payload = regular_chunk->payload;
        auto new_presence = regular_chunk->presence_bitmap;
        const std::string zero_bits(block_bits, '0');
        for (const auto& op : ops) {
            const auto [local_x, local_y] = geometry_.BlockToLocal(op.x, op.y);
            const std::size_t block_index = geometry_.LocalBlockIndex(local_x, local_y);
            BitCodec::WriteBits(new_payload, block_index * block_bits, op.set ? op.bits : zero_bits);
            SetBlockPresent(&new_presence, block_index, op.set);
        }

        // A table of bit strings has no text or bytes columns.
        (void)ApplyFullChunkStateLocked<Indexed>(
            chunk_coord, regular_chunk, std::move(new_payload), std::move(new_presence), VarUpdate{});
        return ChunkMutationResult{.ok = true, .version = ReportedVersion(regular_chunk->version)};
    });
}

ChunkState ChunkStore::ReadChunkState(std::int64_t chunk_x, std::int64_t chunk_y) {
    if (geometry_.dims() != 2) throw std::invalid_argument("chunk coordinates require 3 axes");
    return ReadChunkState(ChunkCoord{chunk_x, chunk_y});
}

ChunkState ChunkStore::ReadChunkState(const ChunkCoord& chunk_coord) {
    const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
    auto lock = LockStatementChunkShared(regular_chunk->mutex);
    return ChunkState{
        .version = ReportedVersion(regular_chunk->version),
        .payload = regular_chunk->payload,
        .presence_bitmap = regular_chunk->presence_bitmap,
        .vars = regular_chunk->vars,
        .written = regular_chunk->written,
        .commit_time_ms = regular_chunk->commit_time_ms,
        .chunk_columns = regular_chunk->chunk_columns,
    };
}

ChunkMutationResult ChunkStore::WriteChunkState(
    std::int64_t chunk_x,
    std::int64_t chunk_y,
    ChunkState state,
    std::optional<std::uint64_t> expected_version) {
    if (geometry_.dims() != 2) throw std::invalid_argument("chunk coordinates require 3 axes");
    return WriteChunkState(ChunkCoord{chunk_x, chunk_y}, std::move(state), expected_version);
}

ChunkMutationResult ChunkStore::WriteChunkState(const ChunkCoord& chunk_coord, ChunkState state,
    std::optional<std::uint64_t> expected_version, bool if_absent) {
    if (access_mode_ == AccessMode::kReadOnly) {
        throw std::invalid_argument("store is read-only");
    }
    ThrowIfDurabilityPoisoned();
    if (state.payload.size() != geometry_.ChunkPayloadBytes()) {
        throw std::invalid_argument("payload byte length does not match configured chunk size");
    }
    if (state.presence_bitmap.size() != ChunkPresenceBitmapBytes(geometry_)) {
        throw std::invalid_argument("presence byte length does not match configured chunk block count");
    }
    MaskUnusedPayloadBits(geometry_, &state.payload);
    MaskUnusedPresenceBits(geometry_, &state.presence_bitmap);
    CanonicalizeAbsentBlocks(geometry_, state.presence_bitmap, &state.payload);
    // Every value is checked before the chunk is touched.
    geometry_.layout().RequireValidVars(state.vars, state.presence_bitmap);
    RequirePendingFits(state.payload, state.presence_bitmap, &state.vars);
    if (state.chunk_columns) {
        const auto variable_bytes = ValidateChunkColumns(geometry_.chunk_schema(), state.chunk_columns->bytes);
        if (geometry_.chunk_schema().columns.empty()) state.chunk_columns.reset();
        else if (state.chunk_columns->variable_bytes != variable_bytes)
            state.chunk_columns = std::make_shared<const ChunkColumnState>(ChunkColumnState{
                .bytes = state.chunk_columns->bytes, .variable_bytes = variable_bytes});
    }

    return WithSecondaryIndexMutation([&]<bool Indexed>() -> ChunkMutationResult {
        const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
        auto lock = LockStatementChunk(regular_chunk->mutex);
        if (expected_version || if_absent) {
            AwaitIntentChunkFilesLocked(lock, chunk_coord, *regular_chunk);
        } else {
            AwaitChunkBacklogLocked(lock, chunk_coord, regular_chunk);
        }
        if (expected_version.has_value() && ReportedVersion(regular_chunk->version) != *expected_version) {
            return ChunkMutationResult{.ok = false, .version = ReportedVersion(regular_chunk->version)};
        }
        if (if_absent && ChunkPopulated(geometry_, regular_chunk->presence_bitmap, regular_chunk->chunk_columns.get()))
            return ChunkMutationResult{.ok = false, .version = ReportedVersion(regular_chunk->version)};
        if (!state.chunk_columns && !regular_chunk->written && geometry_.chunk_columns_require_initialization())
            throw std::invalid_argument("a first write must supply the REQUIRED chunk columns");
        if (!state.chunk_columns) state.chunk_columns = geometry_.default_chunk_columns();
        VarUpdate var_update;
        if (state.vars.Encode() != regular_chunk->vars.Encode()) {
            var_update.replace = std::move(state.vars);
        }
        RequireVarWrite(regular_chunk->vars, var_update,
            state.chunk_columns ? state.chunk_columns->variable_bytes : 0U,
            regular_chunk->written && regular_chunk->chunk_columns ? regular_chunk->chunk_columns->variable_bytes : 0U);
        if (expected_version.has_value() || if_absent) {
            // As CHUNKPUT IF: the conditional write path (docs/design/PERSISTENCE.md).
            // Every other write, a first write included, is an ordinary one.
            (void)ApplyFullChunkStateLocked<Indexed>(
                chunk_coord,
                regular_chunk,
                std::move(state.payload),
                std::move(state.presence_bitmap),
                std::move(var_update), std::move(state.chunk_columns), true);
            return ChunkMutationResult{.ok = true, .version = ReportedVersion(regular_chunk->version)};
        }
        const std::uint64_t version = ApplyChunkStateLocked<Indexed>(
            chunk_coord,
            regular_chunk,
            std::move(state.payload),
            std::move(state.presence_bitmap),
            std::move(var_update), std::move(state.chunk_columns), /*force_write=*/true);
        return ChunkMutationResult{.ok = true, .version = ReportedVersion(version)};
    });
}

void ChunkStore::TransformTxnChunkState(ChunkState& state, const std::function<void(ChunkState&)>& transform) const {
    const auto vars = state.vars;
    if (!state.written && geometry_.chunk_columns_require_initialization()) state.chunk_columns.reset();
    const auto chunk_columns = state.chunk_columns;
    transform(state);
    PrepareTxnChunkState(state, vars, chunk_columns.get());
    state.written = true;
}

ChunkMutationResult ChunkStore::TransformChunkState(const ChunkCoord& coord,
    std::optional<std::uint64_t> expected_version, bool if_absent,
    const std::function<void(ChunkState&)>& transform) {
    return TransformChunkStateImpl(coord, expected_version, if_absent, transform, /*conditional=*/true);
}

ChunkMutationResult ChunkStore::EditChunkBlocks(const ChunkCoord& coord,
    std::optional<std::uint64_t> expected_version, bool if_absent, const std::function<void(ChunkState&)>& edit) {
    return TransformChunkStateImpl(coord, expected_version, if_absent, edit, expected_version.has_value() || if_absent);
}

ChunkMutationResult ChunkStore::TransformChunkStateImpl(const ChunkCoord& coord,
    std::optional<std::uint64_t> expected_version, bool if_absent,
    const std::function<void(ChunkState&)>& transform, bool conditional) {
    if (access_mode_ == AccessMode::kReadOnly) throw std::invalid_argument("store is read-only");
    if (!transform) throw std::invalid_argument("chunk transformation must be present");
    ThrowIfDurabilityPoisoned();
    return WithSecondaryIndexMutation([&]<bool Indexed>() -> ChunkMutationResult {
        const auto chunk = GetOrLoadRegularChunk(coord);
        auto lock = LockStatementChunk(chunk->mutex);
        if (conditional) {
            AwaitIntentChunkFilesLocked(lock, coord, *chunk);
        } else {
            AwaitChunkBacklogLocked(lock, coord, chunk);
        }
        if (expected_version && ReportedVersion(chunk->version) != *expected_version)
            return {.ok = false, .version = ReportedVersion(chunk->version)};
        if (if_absent && ChunkPopulated(geometry_, chunk->presence_bitmap, chunk->chunk_columns.get()))
            return {.ok = false, .version = ReportedVersion(chunk->version)};
        ChunkState next{.version = chunk->version, .payload = chunk->payload,
            .presence_bitmap = chunk->presence_bitmap, .vars = chunk->vars, .written = chunk->written,
            .commit_time_ms = chunk->commit_time_ms, .chunk_columns = chunk->chunk_columns};
        if (!chunk->written && geometry_.chunk_columns_require_initialization()) next.chunk_columns.reset();
        transform(next);
        PrepareTxnChunkState(next, chunk->vars, chunk->written ? chunk->chunk_columns.get() : nullptr);
        if (geometry_.chunk_schema().columns.empty()) next.chunk_columns.reset();
        VarUpdate variables;
        if (next.vars.Encode() != chunk->vars.Encode()) variables.replace = std::move(next.vars);
        if (!conditional) {
            const auto version = ApplyChunkStateLocked<Indexed>(coord, chunk, std::move(next.payload),
                std::move(next.presence_bitmap), std::move(variables), std::move(next.chunk_columns), /*force_write=*/true);
            return {.ok = true, .version = ReportedVersion(version)};
        }
        (void)ApplyFullChunkStateLocked<Indexed>(coord, chunk, std::move(next.payload), std::move(next.presence_bitmap),
            std::move(variables), std::move(next.chunk_columns), true);
        return {.ok = true, .version = ReportedVersion(chunk->version)};
    });
}

}  // namespace chunkdb
