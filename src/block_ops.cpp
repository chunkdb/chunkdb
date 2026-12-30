#include "chunkdb/chunk_store.hpp"

#include "block_checks.hpp"
#include "checkpoint.hpp"
#include "statement_chunk_read.hpp"
#include "table_indexes.hpp"
#include "chunk_store_internal.hpp"
#include "chunk_vars_storage.hpp"
#include "eviction.hpp"
#include "process_lock.hpp"
#include "replication_writes.hpp"
#include "wal_replay.hpp"
#include "wal_stream_pool.hpp"
#include "txn_history.hpp"
#include "wal_writer.hpp"
#include "change_feed.hpp"

#include <algorithm>
#include <array>
#include <bitset>
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <optional>
#include <random>
#include <sstream>
#include <type_traits>
#include <variant>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <unordered_set>
#include <vector>

#include "chunkdb/bit_codec.hpp"
#include "chunkdb/chunk_columns.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/zrle.hpp"

#ifdef _WIN32
#include <fcntl.h>
#include <io.h>
#include <stdio.h>
#include <windows.h>
#else
#include <fcntl.h>
#include <signal.h>
#include <sys/file.h>
#include <sys/resource.h>
#include <unistd.h>
#endif

#include <shared_mutex>

namespace chunkdb {
namespace {
void RequireTwoDimensionalChunks(const Geometry& geometry) {
    if (geometry.dims() != 2U) throw std::invalid_argument("chunk coordinates require 3 axes");
}
}  // namespace

bool ChunkStore::BlockExists(std::int64_t block_x, std::int64_t block_y) {
    const auto [chunk_coord, block_index] = geometry_.BlockToChunkAndIndex(block_x, block_y);
    return BlockExistsAtAddress(chunk_coord, block_index);
}

bool ChunkStore::BlockExists3D(std::int64_t x, std::int64_t y, std::int64_t z) {
    const auto [coord, index] = geometry_.BlockToChunkAndIndex(x, y, z);
    return BlockExistsAtAddress(coord, index);
}

bool ChunkStore::BlockExistsAtAddress(const ChunkCoord& chunk_coord, std::size_t block_index) {
    const auto regular_chunk = GetPointReadChunk(chunk_coord);
    auto lock = LockPointReadChunk(regular_chunk->mutex);
    return BlockPresent(regular_chunk->presence_bitmap, block_index);
}

std::string ChunkStore::GetBlockBits(std::int64_t block_x, std::int64_t block_y) {
    RequireBitStringBlocks();
    const auto [chunk_coord, block_index] = geometry_.BlockToChunkAndIndex(block_x, block_y);
    const std::size_t bit_offset = block_index * geometry_.config().block_bits;

    const auto regular_chunk = GetPointReadChunk(chunk_coord);
    auto lock = LockPointReadChunk(regular_chunk->mutex);
    if (!BlockPresent(regular_chunk->presence_bitmap, block_index)) {
        return std::string(geometry_.config().block_bits, '0');
    }
    return BitCodec::ExtractBits(regular_chunk->payload, bit_offset, geometry_.config().block_bits);
}

std::optional<std::string> ChunkStore::ReadBlockBits(
    std::int64_t block_x,
    std::int64_t block_y) {
    RequireBitStringBlocks();
    const auto [chunk_coord, block_index] = geometry_.BlockToChunkAndIndex(block_x, block_y);
    return ReadBlockBitsAtAddress(chunk_coord, block_index);
}

std::string ChunkStore::GetBlockBits3D(std::int64_t x, std::int64_t y, std::int64_t z) {
    if (auto bits = ReadBlockBits3D(x, y, z)) return std::move(*bits);
    return std::string(geometry_.config().block_bits, '0');
}

std::optional<std::string> ChunkStore::ReadBlockBits3D(std::int64_t x, std::int64_t y, std::int64_t z) {
    RequireBitStringBlocks();
    const auto [coord, index] = geometry_.BlockToChunkAndIndex(x, y, z);
    return ReadBlockBitsAtAddress(coord, index);
}

std::optional<std::string> ChunkStore::ReadBlockBitsAtAddress(const ChunkCoord& chunk_coord, std::size_t block_index) {
    const std::size_t bit_offset = block_index * geometry_.config().block_bits;

    const auto regular_chunk = GetPointReadChunk(chunk_coord);
    auto lock = LockPointReadChunk(regular_chunk->mutex);
    if (!BlockPresent(regular_chunk->presence_bitmap, block_index)) {
        return std::nullopt;
    }
    return BitCodec::ExtractBits(regular_chunk->payload, bit_offset, geometry_.config().block_bits);
}

TxnKeep ChunkStore::PrepareTxnKeepLocked(
    const ChunkCoord& chunk_coord,
    RegularChunk& chunk,
    std::uint64_t version, bool supplies_chunk_columns, bool whole_chunk) {
    if (!chunk.written && !supplies_chunk_columns) {
        if (geometry_.chunk_columns_require_initialization())
            throw std::invalid_argument("a first write must supply the REQUIRED chunk columns");
        if (const auto& baseline = geometry_.default_chunk_columns())
            RequireVarWrite(chunk.vars, {}, baseline->variable_bytes, 0U);
    }
    auto coordinate = coordinate_index_->Prepare(chunk_coord, &chunk.coordinate_node);
    // Loaded after the version was taken (txn_history.hpp).
    if (txn_history_->OpenCount() == 0U) {
        return TxnKeep{.node = {}, .coordinate = std::move(coordinate)};
    }
    txn_history_->PauseForTests(TxnPausePoint::kWriteAfterOpenCount);
    return TxnKeep{
        .node = TxnHistory::Reserve(
            chunk_coord,
            version,
            ChunkState{
                .version = chunk.version,
                .payload = whole_chunk ? std::vector<std::uint8_t>{} : chunk.payload,
                .presence_bitmap = whole_chunk ? std::vector<std::uint8_t>{} : chunk.presence_bitmap,
                .vars = chunk.vars,
                .written = chunk.written,
                .commit_time_ms = chunk.commit_time_ms,
                .chunk_columns = chunk.chunk_columns,
            }),
        .coordinate = std::move(coordinate),
    };
}

template <bool Indexed>
void ChunkStore::FinishOrdinaryMutationLocked(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& chunk,
    std::size_t appended_bytes,
    std::uint64_t reserved_version,
    std::uint64_t commit_time_ms,
    FeedWriteGuard& feed,
    TxnKeep* keep,
    std::optional<std::size_t> next_present_blocks,
    std::vector<std::uint8_t>* replaced_payload,
    std::vector<std::uint8_t>* replaced_presence) {
    // A WAL whose failed write or transaction could not be repaired takes
    // nothing more until a restart repairs it.
    if (chunk->wal_repair_failed) {
        throw std::runtime_error(
            "chunk (" + std::to_string(chunk_coord.x) + "," + std::to_string(chunk_coord.y) +
            ") is fail-closed: its WAL could not be repaired; reopen the store with RECOVER TABLE or a restart");
    }
    // Group commit counts mutations, whatever number of records each one
    // appended (docs/storage-format/wal-frames.md).
    const bool sync_required = durability_mode_ != DurabilityMode::kRelaxed;
    auto* const write_hook = feed.WriteHook();
    const auto flush_indexes = CommitWithSecondaryIndexes<Indexed>(reserved_version,
        [&](const auto& stage) { stage(chunk_coord, chunk->presence_bitmap, chunk->payload, chunk->vars); },
        [&](const auto& publish) {
            ThrowIfDurabilityPoisoned();
            EnterStatementDecision();
            chunk->pending_wal_flush_updates += 1;
            chunk->pending_updates += 1;
            chunk->wal_bytes += appended_bytes;

            // In relaxed mode a background checkpoint may own the files and
            // will flush the batch when it ends.
            if (sync_required ||
                (chunk->pending_wal_flush_updates >= wal_group_commit_updates_ && !chunk->checkpoint_io)) {
                // The caller rolls back memory, batch, and counters on failure.
                const FeedWritePhaseTiming timing{write_hook, FeedTestHook::WritePhase::kWalFlush, reserved_version};
                FlushWalBatch(chunk_coord, chunk, sync_required, /*allow_pool=*/true, WalFlushMode::kOrdinary);
            }
            publish();
        });

    // Commit point passed: in synced modes the records are durable, in
    // relaxed mode they are accepted into the group-commit batch. From here
    // on NO failure may escape this function — a throw would reach the
    // caller's rollback (which restores memory and truncates the staged
    // batch) and contradict an already-committed write. The inline checkpoint
    // failure is logged and retained for retry; even the logging itself must
    // not throw out (e.g. bad_alloc), so it is fully contained.
    chunk->version = reserved_version;
    chunk->written = true;
    chunk->commit_time_ms = commit_time_ms;
    const auto before_count = std::exchange(chunk->present_blocks,
        next_present_blocks ? *next_present_blocks : PresentBlockCount(chunk->presence_bitmap));
    if (keep != nullptr)
        keep->coordinate.Publish(chunk->present_blocks != 0U ||
            ChunkColumnsPopulated(geometry_, chunk->chunk_columns.get()), reserved_version,
            before_count, chunk->present_blocks);
    if (!chunk->chunk_columns) chunk->chunk_columns = geometry_.default_chunk_columns();
    // Still under the chunk's lock, so no read sees the new state without
    // the kept one.
    if (keep != nullptr && !keep->node.empty()) {
        txn_history_->PauseForTests(TxnPausePoint::kWriteAfterMembership);
        if (replaced_payload != nullptr) {
            TxnHistory::FillPayload(keep->node, std::move(*replaced_payload), std::move(*replaced_presence));
        }
        txn_history_->Publish(keep->node);
    }
    if (replaced_payload != nullptr) {
        // No rollback needs the replaced state any more: it is freed before
        // the checkpoint serializes the new one. Moves and frees only.
        std::vector<std::uint8_t>().swap(*replaced_payload);
        std::vector<std::uint8_t>().swap(*replaced_presence);
        if (keep != nullptr) {
            keep->node = TxnHistory::Reservation{};
        }
    }
    // A captured relaxed revision is complete once its memory and history
    // are published. Release its bound before a checkpoint can block the
    // sender's ordered prefix. A threshold flush that can still reject this
    // mutation has already succeeded by this point.
    if (!sync_required) feed.Commit(/*complete=*/true);
    try {
        MaybeCheckpointChunk(chunk_coord, chunk, flush_indexes, write_hook);
    } catch (...) {
        try {
            LogMessage(
                LogLevel::kWarn,
                LogComponent::kStore,
                BackgroundRelaxedCheckpoints()
                    ? "ordinary mutation committed but checkpoint scheduling failed; retaining changes for retry"
                    : "ordinary mutation committed but inline checkpoint failed; retaining changes for retry",
                {
                    {"chunk_x", std::to_string(chunk_coord.x)},
                    {"chunk_y", std::to_string(chunk_coord.y)},
                });
        } catch (...) {
            // Logging is best-effort; the committed mutation stands.
        }
    }
    if (sync_required) feed.Commit();
}

void ChunkStore::SetBlockBits(std::int64_t block_x, std::int64_t block_y, std::string_view bits) {
    const auto [coord, index] = geometry_.BlockToChunkAndIndex(block_x, block_y);
    SetBlockBitsAtAddress(coord, index, bits);
}

void ChunkStore::SetBlockBits3D(std::int64_t x, std::int64_t y, std::int64_t z, std::string_view bits) {
    const auto [coord, index] = geometry_.BlockToChunkAndIndex(x, y, z);
    SetBlockBitsAtAddress(coord, index, bits);
}

void ChunkStore::SetBlockBitsAtAddress(const ChunkCoord& chunk_coord, std::size_t block_index, std::string_view bits) {
    RequireBitStringBlocks();
    if (access_mode_ == AccessMode::kReadOnly) {
        throw std::invalid_argument("store is read-only");
    }
    ThrowIfDurabilityPoisoned();
    if (bits.size() != geometry_.config().block_bits) {
        throw std::invalid_argument("bit string length does not match configured block_bits");
    }
    if (!BitCodec::IsBitString(bits)) {
        throw std::invalid_argument("bit string must contain only 0 and 1");
    }
    if (const auto& pending = geometry_.layout().schema().pending;
        pending.has_value() && !pending->check.has_value() && !ValueFits(pending->type, BitsValue{.digits = std::string(bits)})) {
        throw std::invalid_argument(
            "the block's bits are being narrowed to " + ColumnTypeName(pending->type) + ", which does not hold this value");
    }

    WithSecondaryIndexMutation([&]<bool Indexed>() {
        const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
        auto lock = LockStatementChunk(regular_chunk->mutex);
        AwaitChunkBacklogLocked(lock, chunk_coord, regular_chunk);
        WriteBlockBitsLocked<Indexed>(chunk_coord, regular_chunk, block_index, bits, true);
    });
}

template <bool Indexed, class... Pinned>
void ChunkStore::WriteBlockBitsLocked(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& regular_chunk,
    std::size_t block_index,
    std::string_view bits,
    bool present,
    Pinned... pinned_commit_time_ms) {
    static_assert(sizeof...(Pinned) <= 1U);
    const std::size_t bit_offset = block_index * geometry_.config().block_bits;
    const std::size_t begin_byte = bit_offset / 8U;
    const std::size_t end_byte = (bit_offset + bits.size() - 1U) / 8U;
    const std::size_t touched_bytes = end_byte - begin_byte + 1U;
    const std::size_t presence_byte_index = block_index / 8U;

    // The touched bytes before and after the write, worked out aside: the
    // chunk changes only once the write has its version.
    auto& previous_bytes = regular_chunk->scratch_before;
    previous_bytes.assign(
        regular_chunk->payload.begin() + static_cast<std::ptrdiff_t>(begin_byte),
        regular_chunk->payload.begin() + static_cast<std::ptrdiff_t>(begin_byte + touched_bytes));
    // One per thread and reused, so the write allocates nothing once it has
    // grown.
    thread_local std::vector<std::uint8_t> next_bytes;
    next_bytes = previous_bytes;
    // SET validated the digits before cache admission. UNSET and expiry
    // supply zeroes.
    BitCodec::detail::WriteValidatedBits(next_bytes, bit_offset % 8U, bits);
    const std::uint8_t previous_presence_byte = regular_chunk->presence_bitmap[presence_byte_index];
    const auto presence_mask = static_cast<std::uint8_t>(1U << (block_index % 8U));
    const auto next_presence_byte = present ? static_cast<std::uint8_t>(previous_presence_byte | presence_mask)
                                            : static_cast<std::uint8_t>(previous_presence_byte & ~presence_mask);

    const bool payload_changed = next_bytes != previous_bytes;
    const bool presence_changed = previous_presence_byte != next_presence_byte;
    // A write that publishes a message commits even when it changes nothing.
    const auto* metadata = WriteMetadataForWal();
    const auto* message = metadata ? metadata->message : nullptr;
    if (!payload_changed && !presence_changed && message == nullptr) {
        return;
    }
    if (const auto* checks = geometry_.checks(); checks != nullptr && present) {
        // Evaluated on the block as written before a version is reserved;
        // the chunk holds its own bytes again either way.
        auto* const touched = regular_chunk->payload.data() + begin_byte;
        std::copy(next_bytes.begin(), next_bytes.end(), touched);
        try {
            checks->RequireBlock(chunk_coord, regular_chunk->payload, regular_chunk->vars, block_index);
        } catch (...) {
            std::copy(previous_bytes.begin(), previous_bytes.end(), touched);
            throw;
        }
        std::copy(previous_bytes.begin(), previous_bytes.end(), touched);
    }

    // Snapshot every component needed for a full rollback, mirroring the
    // conditional path: a rejected mutation must leave memory, the staged
    // batch, the counters, and the WAL file exactly as before the command.
    const std::size_t saved_wal_batch_size = regular_chunk->wal_batch.size();
    const auto saved_pending_updates = regular_chunk->pending_updates;
    const auto saved_wal_bytes = regular_chunk->wal_bytes;
    const auto saved_pending_wal_flush_updates = regular_chunk->pending_wal_flush_updates;
    FeedWriteGuard feed(*this);
    feed.BeforeBlock(chunk_coord, regular_chunk->payload, regular_chunk->presence_bitmap, regular_chunk->vars,
        geometry_.layout(), block_index, regular_chunk->chunk_columns.get(), regular_chunk->written);
    try {
        // Reserve the version token before any WAL staging so a
        // version-clock failure is a clean pre-WAL error.
        const std::uint64_t reserved_version = NextChunkVersion(&feed);
        feed.Version(reserved_version);
        TxnKeep keep = PrepareTxnKeepLocked(chunk_coord, *regular_chunk, reserved_version);
        std::copy(
            next_bytes.begin(),
            next_bytes.end(),
            regular_chunk->payload.begin() + static_cast<std::ptrdiff_t>(begin_byte));
        regular_chunk->presence_bitmap[presence_byte_index] = next_presence_byte;
        std::uint64_t commit_time_ms = 0;
        if constexpr (sizeof...(Pinned) == 0U) commit_time_ms = NextCommitTimeMs(*regular_chunk);
        else commit_time_ms = (pinned_commit_time_ms, ...);
        // One mutation is one WAL frame, applied all-or-nothing on replay.
        WalFrameBuilder frame(&regular_chunk->wal_batch, geometry_.layout().schema().version, {}, SlotWriteUser(),
            false, message, metadata ? metadata->tag : nullptr);
        if (payload_changed) {
            frame.AppendSpan(
                static_cast<std::uint32_t>(begin_byte),
                regular_chunk->payload.data() + begin_byte,
                touched_bytes);
        }
        // An unchanged write keeps its presence byte as the frame's record.
        if (presence_changed || !payload_changed) {
            frame.AppendSpan(
                static_cast<std::uint32_t>(geometry_.ChunkPayloadBytes() + presence_byte_index),
                &regular_chunk->presence_bitmap[presence_byte_index],
                1U);
        }
        const std::size_t appended_bytes = frame.Finish(reserved_version, commit_time_ms);
        feed.Capture(regular_chunk->wal_batch, appended_bytes);

        FinishOrdinaryMutationLocked<Indexed>(
            chunk_coord,
            regular_chunk,
            appended_bytes,
            reserved_version,
            commit_time_ms,
            feed,
            &keep, presence_changed ? (present ? regular_chunk->present_blocks + 1U : regular_chunk->present_blocks - 1U) :
                regular_chunk->present_blocks);
    } catch (...) {
        std::copy(
            previous_bytes.begin(),
            previous_bytes.end(),
            regular_chunk->payload.begin() + static_cast<std::ptrdiff_t>(begin_byte));
        regular_chunk->presence_bitmap[presence_byte_index] = previous_presence_byte;
        // The batch is only ever appended to within this op (a successful
        // flush clears it but then never reaches this catch), so truncating
        // back to the pre-op length restores the exact saved content without
        // an O(batch) copy on every write.
        regular_chunk->wal_batch.resize(saved_wal_batch_size);
        regular_chunk->pending_updates = saved_pending_updates;
        regular_chunk->wal_bytes = saved_wal_bytes;
        regular_chunk->pending_wal_flush_updates = saved_pending_wal_flush_updates;
        throw;
    }
}

struct ChunkStore::BlockWrite {
    struct Edit {
        const ChunkLayout::FixedColumn* fixed = nullptr;
        bool null = false;
        // Offset of the value (as EncodeColumnValue writes it) in `values`.
        std::size_t value = 0;
    };
    // A byte range of PAYLOAD the write touches, and where its previous
    // bytes are kept in RegularChunk::scratch_before.
    struct Range {
        std::size_t begin = 0;
        std::size_t size = 0;
        std::size_t saved = 0;
    };

    std::vector<Edit> edits;
    std::vector<std::uint8_t> values;
    // Text and bytes values: what each should be afterwards, any order;
    // values already so are dropped when the write is applied.
    std::vector<VarChange> var_changes;
    // Per schema column: given by the caller.
    std::vector<std::uint8_t> given;
    std::vector<Range> ranges;
    // The ranges' bytes after the write, laid out as the saved ones.
    std::vector<std::uint8_t> after;

    // An edit whose value starts as zero bytes; the pointer is valid until
    // the next Add.
    std::uint8_t* Add(const ChunkLayout::FixedColumn* fixed, bool null) {
        const std::size_t offset = values.size();
        values.resize(offset + (fixed->width + 7U) / 8U, 0U);
        edits.push_back(Edit{.fixed = fixed, .null = null, .value = offset});
        return values.data() + offset;
    }
};

ChunkStore::BlockWrite& ChunkStore::ThreadBlockWrite() {
    // One per thread and reused, so a block write allocates nothing once its
    // buffers have grown.
    thread_local BlockWrite write;
    write.edits.clear();
    write.values.clear();
    write.var_changes.clear();
    write.given.clear();
    write.ranges.clear();
    write.after.clear();
    return write;
}

void ChunkStore::UnsetBlock(std::int64_t block_x, std::int64_t block_y) {
    (void)UnsetBlock(block_x, block_y, std::nullopt);
}

ChunkMutationResult ChunkStore::UnsetBlock(
    std::int64_t block_x,
    std::int64_t block_y,
    std::optional<std::uint64_t> expected_version) {
    const auto coord = geometry_.BlockToChunk(block_x, block_y);
    const auto [local_x, local_y] = geometry_.BlockToLocal(block_x, block_y);
    return UnsetBlockAtAddress(coord, geometry_.LocalBlockIndex(local_x, local_y), expected_version);
}

void ChunkStore::UnsetBlock3D(std::int64_t x, std::int64_t y, std::int64_t z) {
    (void)UnsetBlock3D(x, y, z, std::nullopt);
}

ChunkMutationResult ChunkStore::UnsetBlock3D(std::int64_t x, std::int64_t y, std::int64_t z,
    std::optional<std::uint64_t> expected_version) {
    const auto coord = geometry_.BlockToChunk(x, y, z);
    const auto local = geometry_.BlockToLocal(x, y, z);
    return UnsetBlockAtAddress(coord, geometry_.LocalBlockIndex(local[0], local[1], local[2]), expected_version);
}

ChunkMutationResult ChunkStore::UnsetBlockAtAddress(const ChunkCoord& chunk_coord, std::size_t block_index,
    std::optional<std::uint64_t> expected_version) {
    if (access_mode_ == AccessMode::kReadOnly) {
        throw std::invalid_argument("store is read-only");
    }
    ThrowIfDurabilityPoisoned();
    return WithSecondaryIndexMutation([&]<bool Indexed>() -> ChunkMutationResult {
        if (!geometry_.layout().bit_string_blocks()) {
            auto& write = PrepareUnsetBlockWrite(block_index);
            const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
            auto lock = LockStatementChunk(regular_chunk->mutex);
            AwaitChunkBacklogLocked(lock, chunk_coord, regular_chunk);
            if (expected_version.has_value() && ReportedVersion(regular_chunk->version) != *expected_version) {
                return ChunkMutationResult{.ok = false, .version = ReportedVersion(regular_chunk->version)};
            }
            WriteBlockColumnsLocked<Indexed>(chunk_coord, regular_chunk, block_index, write, false);
            return ChunkMutationResult{.ok = true, .version = ReportedVersion(regular_chunk->version)};
        }

        const std::string zero_bits(geometry_.config().block_bits, '0');

        const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
        auto lock = LockStatementChunk(regular_chunk->mutex);
        AwaitChunkBacklogLocked(lock, chunk_coord, regular_chunk);
        if (expected_version.has_value() && ReportedVersion(regular_chunk->version) != *expected_version) {
            return ChunkMutationResult{.ok = false, .version = ReportedVersion(regular_chunk->version)};
        }
        WriteBlockBitsLocked<Indexed>(chunk_coord, regular_chunk, block_index, zero_bits, false);
        return ChunkMutationResult{.ok = true, .version = ReportedVersion(regular_chunk->version)};
    });
}

void ChunkStore::RequireBitStringBlocks() const {
    if (!geometry_.layout().bit_string_blocks()) {
        throw std::invalid_argument("bit strings need a table with one bits(N) column that is not NULL");
    }
}

void ChunkStore::SetBlock(
    std::int64_t block_x,
    std::int64_t block_y,
    const std::vector<ColumnAssignment>& values) {
    (void)SetBlock(block_x, block_y, values, std::nullopt);
}

ChunkMutationResult ChunkStore::SetBlock(
    std::int64_t block_x,
    std::int64_t block_y,
    const std::vector<ColumnAssignment>& values,
    std::optional<std::uint64_t> expected_version) {
    const auto coord = geometry_.BlockToChunk(block_x, block_y);
    const auto [local_x, local_y] = geometry_.BlockToLocal(block_x, block_y);
    return SetBlockAtAddress(coord, geometry_.LocalBlockIndex(local_x, local_y), values, expected_version);
}

void ChunkStore::SetBlock3D(std::int64_t x, std::int64_t y, std::int64_t z,
    const std::vector<ColumnAssignment>& values) {
    (void)SetBlock3D(x, y, z, values, std::nullopt);
}

ChunkMutationResult ChunkStore::SetBlock3D(std::int64_t x, std::int64_t y, std::int64_t z,
    const std::vector<ColumnAssignment>& values, std::optional<std::uint64_t> expected_version) {
    const auto coord = geometry_.BlockToChunk(x, y, z);
    const auto local = geometry_.BlockToLocal(x, y, z);
    return SetBlockAtAddress(coord, geometry_.LocalBlockIndex(local[0], local[1], local[2]), values, expected_version);
}

ChunkMutationResult ChunkStore::SetBlockByIndex(std::int64_t x, std::int64_t y, std::int64_t z,
    const std::vector<BlockColumnValue>& values, std::optional<std::uint64_t> expected_version) {
    if (geometry_.dims() == 3U) {
        const auto coord = geometry_.BlockToChunk(x, y, z);
        const auto local = geometry_.BlockToLocal(x, y, z);
        return SetBlockAtAddress(coord, geometry_.LocalBlockIndex(local[0], local[1], local[2]), values, expected_version);
    }
    const auto coord = geometry_.BlockToChunk(x, y);
    const auto [local_x, local_y] = geometry_.BlockToLocal(x, y);
    return SetBlockAtAddress(coord, geometry_.LocalBlockIndex(local_x, local_y), values, expected_version);
}

template <typename Assignment>
ChunkMutationResult ChunkStore::SetBlockAtAddress(const ChunkCoord& chunk_coord, std::size_t block_index,
    const std::vector<Assignment>& values, std::optional<std::uint64_t> expected_version) {
    if (access_mode_ == AccessMode::kReadOnly) {
        throw std::invalid_argument("store is read-only");
    }
    ThrowIfDurabilityPoisoned();
    // Every value is checked before the chunk is touched.
    auto& write = PrepareSetBlockWrite(values, block_index);

    return WithSecondaryIndexMutation([&]<bool Indexed>() -> ChunkMutationResult {
        const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
        auto lock = LockStatementChunk(regular_chunk->mutex);
        AwaitChunkBacklogLocked(lock, chunk_coord, regular_chunk);
        if (expected_version.has_value() && ReportedVersion(regular_chunk->version) != *expected_version) {
            return ChunkMutationResult{.ok = false, .version = ReportedVersion(regular_chunk->version)};
        }
        if (!BlockPresent(regular_chunk->presence_bitmap, block_index)) {
            AddNewBlockColumns(write, block_index);
        }
        WriteBlockColumnsLocked<Indexed>(chunk_coord, regular_chunk, block_index, write, true);
        return ChunkMutationResult{.ok = true, .version = ReportedVersion(regular_chunk->version)};
    });
}

template <typename Assignment>
ChunkStore::BlockWrite& ChunkStore::PrepareSetBlockWrite(
    const std::vector<Assignment>& values,
    std::size_t block_index) const {
    const auto& layout = geometry_.layout();
    const auto& columns = layout.schema().columns;
    const auto key_of = [block_index](const Column& column) {
        return VarKey{.column_id = column.id, .block_index = static_cast<std::uint32_t>(block_index)};
    };
    auto& write = ThreadBlockWrite();
    write.given.assign(columns.size(), 0U);
    for (const auto& assignment : values) {
        const std::size_t index = [&] {
            if constexpr (std::is_same_v<Assignment, BlockColumnValue>) {
                return assignment.index;
            } else {
                const auto found = layout.FindColumn(assignment.column);
                if (found == std::string_view::npos)
                    throw std::invalid_argument("the table has no column " + assignment.column);
                return found;
            }
        }();
        const auto& column = columns[index];
        if (write.given[index] != 0U) {
            throw std::invalid_argument("column " + column.name + " is given twice");
        }
        write.given[index] = 1U;
        const auto* fixed = layout.FixedColumnAt(index);
        const bool null = std::holds_alternative<std::monostate>(assignment.value);
        if (const auto& pending = layout.schema().pending;
            pending.has_value() && pending->column_id == column.id &&
            (null ? pending->not_null : !ValueFits(pending->type, assignment.value))) {
            throw std::invalid_argument(
                pending->not_null ? "column " + column.name + " cannot be NULL while DROP NULL checks its values"
                                  : "column " + column.name + " is being narrowed to " + ColumnTypeName(pending->type) +
                                        ", which does not hold this value");
        }
        if (null && !column.nullable) {
            throw std::invalid_argument("column " + column.name + " cannot be NULL");
        }
        if (fixed == nullptr) {
            // No entry is NULL, or the empty value of a column that cannot be
            // NULL.
            auto bytes = null ? std::vector<std::uint8_t>{} : EncodeVarValue(column, assignment.value);
            write.var_changes.push_back(VarChange{
                .key = key_of(column),
                .value = null || (bytes.empty() && !column.nullable)
                             ? std::nullopt
                             : std::optional<std::vector<std::uint8_t>>(std::move(bytes)),
            });
            continue;
        }
        if (null) {
            (void)write.Add(fixed, true);
            continue;
        }
        EncodeColumnValue(column, assignment.value, write.Add(fixed, false));
    }

    return write;
}

void ChunkStore::AddNewBlockColumns(BlockWrite& write, std::size_t block_index) const {
    const auto& layout = geometry_.layout();
    const auto& columns = layout.schema().columns;
    const auto key_of = [block_index](const Column& column) {
        return VarKey{.column_id = column.id, .block_index = static_cast<std::uint32_t>(block_index)};
    };
    // A new block: every column not given takes its DEFAULT, NULL, or
    // zero; a REQUIRED one must be given.
    for (std::size_t index = 0; index < columns.size(); ++index) {
        if (write.given[index] != 0U) {
            continue;
        }
        const auto& column = columns[index];
        if (column.required) {
            throw std::invalid_argument("column " + column.name + " is REQUIRED: a new block must give it");
        }
        if (column.nullable && !column.has_default) {
            // The column takes NULL, which a DROP NULL check refuses.
            if (const auto& pending = layout.schema().pending;
                pending.has_value() && pending->not_null && pending->column_id == column.id) {
                throw std::invalid_argument(
                    "column " + column.name + ": a new block must give it while DROP NULL checks its values");
            }
        }
        const auto* fixed = layout.FixedColumnAt(index);
        if (fixed == nullptr) {
            // A new block has no values yet: only a default that is not
            // stored as no entry is written.
            if (column.has_default && (!column.default_value.empty() || column.nullable)) {
                write.var_changes.push_back(VarChange{.key = key_of(column), .value = column.default_value});
            }
        } else if (column.has_default) {
            std::copy(column.default_value.begin(), column.default_value.end(), write.Add(fixed, false));
        } else {
            (void)write.Add(fixed, column.nullable);
        }
    }
}

namespace {
ColumnValue DecodeFeedColumnValue(const Column& column, const std::uint8_t* bytes) {
    if (column.type.kind != ColumnKind::kBits) return DecodeColumnValue(column, bytes);
    static constexpr auto digits = [] {
        std::array<std::array<char, 8>, 256> result{};
        for (std::size_t value = 0U; value < result.size(); ++value)
            for (std::size_t bit = 0U; bit < 8U; ++bit)
                result[value][bit] = ((value >> bit) & 1U) != 0U ? '1' : '0';
        return result;
    }();
    BitsValue value;
    value.digits.resize(column.type.size);
    for (std::size_t at = 0U; at < value.digits.size(); at += 8U) {
        const auto count = std::min<std::size_t>(8U, value.digits.size() - at);
        std::copy_n(digits[bytes[at / 8U]].data(), count, value.digits.data() + at);
    }
    return value;
}

ColumnValue CopyBlockVariable(const Column& column, const ChunkVars& vars, std::size_t block_index) {
    const auto value = vars.Find(VarKey{.column_id = column.id, .block_index = static_cast<std::uint32_t>(block_index)});
    if (value) return DecodeVarValue(column, *value);
    if (column.nullable) return std::monostate{};
    return DecodeVarValue(column, {});
}

bool BlockFixedPresent(const ChunkLayout::FixedColumn& fixed, const std::uint8_t* payload, std::size_t index) {
    return fixed.validity == ChunkLayout::kNoValidity ||
        ((payload[fixed.validity + index / 8U] >> (index % 8U)) & 1U) != 0U;
}

ColumnValue DecodeBlockFixed(const Column& column, const std::uint8_t* packed, std::size_t shift,
    std::uint32_t width, std::vector<std::uint8_t>* scratch = nullptr) {
    std::array<std::uint8_t, 8U> small_value;
    if (shift != 0U || width % 8U != 0U) {
        const auto bytes = (width + 7U) / 8U;
        auto* dest = small_value.data();
        if (bytes > small_value.size()) {
            if (scratch != nullptr) {
                scratch->resize(bytes);
                dest = scratch->data();
            } else {
                // The schema bounds the requested scratch size to 8192 bytes.
                thread_local std::vector<std::uint8_t> read_scratch;
                read_scratch.resize(bytes);
                dest = read_scratch.data();
            }
        }
        ReadValueBits(packed, shift, dest, width);
        packed = dest;
    }
    return scratch != nullptr ? DecodeFeedColumnValue(column, packed) : DecodeColumnValue(column, packed);
}

// Copy the bytes spanning each fixed value and preserve its validity bit.
// The leading bit offset and byte count come from the layout in both passes.
// Each span uses at most two extra bytes for rounding and the leading bits.
thread_local std::array<std::uint8_t, (kMaxFixedBitsPerBlock + 7U) / 8U + 2U * kMaxColumnsPerTable> packed_block;

class BlockReadSnapshot {
  public:
    BlockReadSnapshot(const ChunkLayout& layout, std::size_t index) : layout_(layout), index_(index) {}

    void Copy(std::span<const std::uint8_t> payload, const ChunkVars& vars) {
        auto* out = packed_block.data();
        for (const auto& fixed : layout_.fixed_columns()) {
            const bool present = BlockFixedPresent(fixed, payload.data(), index_);
            valid_.set(fixed.column, present);
            if (!present) continue;
            const auto bit = index_ * fixed.width;
            const auto bytes = (bit % 8U + fixed.width + 7U) / 8U;
            std::memcpy(out, payload.data() + fixed.values + bit / 8U, bytes);
            out += bytes;
        }
        if (layout_.has_var_columns()) {
            const auto& columns = layout_.schema().columns;
            values_.resize(columns.size());
            // A variable value already has its result representation in the
            // chunk. Copy it into its final owner while its bytes are stable.
            for (std::size_t i = 0U; i < columns.size(); ++i)
                if (layout_.FixedColumnAt(i) == nullptr)
                    values_[i] = CopyBlockVariable(columns[i], vars, index_);
        }
    }

    std::vector<ColumnValue> Decode(bool packed_bits) && {
        const auto& columns = layout_.schema().columns;
        const auto* in = packed_block.data();
        const auto decode = [&](const ChunkLayout::FixedColumn& fixed) -> ColumnValue {
            if (!valid_.test(fixed.column)) return std::monostate{};
            const auto shift = index_ * fixed.width % 8U;
            const auto* source = in;
            in += (shift + fixed.width + 7U) / 8U;
            const auto& column = columns[fixed.column];
            // RESP carries bits as a bulk byte string. Keep inline digit
            // strings when a byte vector would add a heap allocation.
            if (packed_bits && column.type.kind == ColumnKind::kBits && fixed.width > std::string{}.capacity()) {
                BytesValue value;
                value.bytes.resize((fixed.width + 7U) / 8U);
                ReadValueBits(source, shift, value.bytes.data(), fixed.width);
                return value;
            }
            return DecodeBlockFixed(column, source, shift, fixed.width);
        };
        if (values_.empty()) {
            values_.reserve(columns.size());
            for (const auto& fixed : layout_.fixed_columns()) values_.push_back(decode(fixed));
        } else {
            for (const auto& fixed : layout_.fixed_columns()) values_[fixed.column] = decode(fixed);
        }
        return std::move(values_);
    }

  private:
    const ChunkLayout& layout_;
    std::size_t index_;
    std::bitset<kMaxColumnsPerTable> valid_;
    std::vector<ColumnValue> values_;
};
}  // namespace

std::vector<ColumnValue> DecodeBlockColumns(
    const ChunkLayout& layout,
    std::span<const std::uint8_t> payload_bytes,
    const ChunkVars& vars,
    std::size_t block_index,
    std::vector<std::uint8_t>* scratch) {
    std::vector<ColumnValue> values;
    values.reserve(layout.schema().columns.size());
    const std::uint8_t* payload = payload_bytes.data();
    for (std::size_t index = 0; index < layout.schema().columns.size(); ++index) {
        const auto& column = layout.schema().columns[index];
        const auto* fixed = layout.FixedColumnAt(index);
        if (fixed == nullptr) {
            values.push_back(CopyBlockVariable(column, vars, block_index));
        } else if (!BlockFixedPresent(*fixed, payload, block_index)) {
            values.emplace_back(std::monostate{});
        } else {
            const auto bit = block_index * fixed->width;
            values.push_back(DecodeBlockFixed(column, payload + fixed->values + bit / 8U, bit % 8U, fixed->width, scratch));
        }
    }
    return values;
}

std::optional<std::vector<ColumnValue>> ChunkStore::GetBlock(std::int64_t block_x, std::int64_t block_y) {
    const auto [chunk_coord, block_index] = geometry_.BlockToChunkAndIndex(block_x, block_y);
    return ReadBlockAtAddress(chunk_coord, block_index, false).values;
}

std::optional<std::vector<ColumnValue>> ChunkStore::GetBlock3D(std::int64_t x, std::int64_t y, std::int64_t z) {
    const auto [coord, index] = geometry_.BlockToChunkAndIndex(x, y, z);
    return ReadBlockAtAddress(coord, index, false).values;
}

BlockReadMetadata ChunkStore::GetBlockWithVersion(std::int64_t block_x, std::int64_t block_y) {
    const auto [coord, index] = geometry_.BlockToChunkAndIndex(block_x, block_y);
    return ReadBlockAtAddress(coord, index, true);
}

BlockReadMetadata ChunkStore::GetBlockWithVersion3D(std::int64_t x, std::int64_t y, std::int64_t z) {
    const auto [coord, index] = geometry_.BlockToChunkAndIndex(x, y, z);
    return ReadBlockAtAddress(coord, index, true);
}

BlockReadMetadata ChunkStore::ReadBlockForReply(std::int64_t x, std::int64_t y, std::int64_t z, bool with_version) {
    const auto [coord, index] = geometry_.dims() == 3U ? geometry_.BlockToChunkAndIndex(x, y, z)
                                                     : geometry_.BlockToChunkAndIndex(x, y);
    return ReadBlockAtAddress(coord, index, with_version, nullptr, /*packed_bits=*/true);
}

BlockReadMetadata ChunkStore::ReadBlockAtAddress(
    const ChunkCoord& coord, std::size_t index, bool with_version, const TxnSnapshot* snapshot, bool packed_bits) {
    const auto chunk = GetPointReadChunk(coord);
    BlockReadMetadata result;
    BlockReadSnapshot block(geometry_.layout(), index);
    bool present = false;
    const auto capture = [&](const auto& state) {
        if (with_version)
            result.version = state.written ? std::optional<std::uint64_t>(ReportedVersion(state.version)) : std::nullopt;
        present = BlockPresent(state.presence_bitmap, index);
        if (present) block.Copy(state.payload, state.vars);
    };
    {
        auto lock = LockPointReadChunk(chunk->mutex);
        capture(*chunk);
    }
    if (snapshot != nullptr)
        (void)txn_history_->VisitAt(*snapshot, coord, [&](const TxnKeptState& kept) { capture(kept.View()); });
    if (present) result.values = std::move(block).Decode(packed_bits);
    return result;
}

std::optional<std::vector<ColumnValue>> ChunkStore::GetBlock3DAt(
    const TxnSnapshot& snapshot, std::int64_t x, std::int64_t y, std::int64_t z) {
    return GetBlockWithVersion3DAt(snapshot, x, y, z).values;
}

BlockReadMetadata ChunkStore::GetBlockWithVersion3DAt(
    const TxnSnapshot& snapshot, std::int64_t x, std::int64_t y, std::int64_t z) {
    RequireOwnTxnSnapshot(snapshot);
    const auto coord = geometry_.BlockToChunk(x, y, z);
    const auto local = geometry_.BlockToLocal(x, y, z);
    const auto index = geometry_.LocalBlockIndex(local[0], local[1], local[2]);
    return ReadBlockAtAddress(coord, index, true, &snapshot);
}

ChunkStore::BlockWrite& ChunkStore::PrepareUnsetBlockWrite(std::size_t block_index) const {
    auto& write = ThreadBlockWrite();
    for (const auto& fixed : geometry_.layout().fixed_columns()) {
        (void)write.Add(&fixed, fixed.validity != ChunkLayout::kNoValidity);
    }
    for (const auto& column : geometry_.layout().schema().columns) {
        if (!IsFixedWidth(column.type.kind)) {
            write.var_changes.push_back(VarChange{
                .key = VarKey{.column_id = column.id, .block_index = static_cast<std::uint32_t>(block_index)},
                .value = std::nullopt,
            });
        }
    }
    return write;
}

void ChunkStore::SetBlockInState(
    ChunkState& state,
    std::int64_t block_x,
    std::int64_t block_y,
    const std::vector<ColumnAssignment>& values) const {
    const auto [local_x, local_y] = geometry_.BlockToLocal(block_x, block_y);
    const std::size_t block_index = geometry_.LocalBlockIndex(local_x, local_y);
    SetBlockInStateAtIndex(state, block_index, values,
        geometry_.checks() != nullptr ? std::optional(geometry_.BlockToChunk(block_x, block_y)) : std::nullopt);
}

void ChunkStore::SetBlockInState3D(ChunkState& state, std::int64_t x, std::int64_t y, std::int64_t z,
    const std::vector<ColumnAssignment>& values) const {
    const auto local = geometry_.BlockToLocal(x, y, z);
    SetBlockInStateAtIndex(state, geometry_.LocalBlockIndex(local[0], local[1], local[2]), values,
        geometry_.checks() != nullptr ? std::optional(geometry_.BlockToChunk(x, y, z)) : std::nullopt);
}

void ChunkStore::SetBlockInStateByIndex(ChunkState& state, std::int64_t x, std::int64_t y, std::int64_t z,
    const std::vector<BlockColumnValue>& values) const {
    if (geometry_.dims() == 3U) {
        const auto local = geometry_.BlockToLocal(x, y, z);
        SetBlockInStateAtIndex(state, geometry_.LocalBlockIndex(local[0], local[1], local[2]), values,
            geometry_.checks() != nullptr ? std::optional(geometry_.BlockToChunk(x, y, z)) : std::nullopt);
        return;
    }
    const auto [local_x, local_y] = geometry_.BlockToLocal(x, y);
    SetBlockInStateAtIndex(state, geometry_.LocalBlockIndex(local_x, local_y), values,
        geometry_.checks() != nullptr ? std::optional(geometry_.BlockToChunk(x, y)) : std::nullopt);
}

template <typename Assignment>
void ChunkStore::SetBlockInStateAtIndex(ChunkState& state, std::size_t block_index,
    const std::vector<Assignment>& values, const std::optional<ChunkCoord>& coord,
    std::vector<VarChange>* deferred) const {
    auto& write = PrepareSetBlockWrite(values, block_index);
    const bool created = !BlockPresent(state.presence_bitmap, block_index);
    if (created) {
        AddNewBlockColumns(write, block_index);
    }
    if (coord.has_value()) {
        // Evaluated before the state changes: the block's bytes in place for
        // the call, its text and bytes values as overrides; `state` holds
        // its own bytes again either way.
        auto& saved = ThreadSavedBytes();
        saved.clear();
        const auto keep = [&](std::size_t begin, std::size_t size) {
            for (std::size_t at = begin; at < begin + size; ++at) saved.push_back(state.payload[at]);
        };
        for (const auto& edit : write.edits) {
            const std::size_t bit = edit.fixed->values * 8U + block_index * edit.fixed->width;
            keep(bit / 8U, (bit + edit.fixed->width - 1U) / 8U - bit / 8U + 1U);
            if (edit.fixed->validity != ChunkLayout::kNoValidity) keep(edit.fixed->validity + block_index / 8U, 1U);
        }
        const auto restore = [&] {
            std::size_t next = 0U;
            for (const auto& edit : write.edits) {
                const std::size_t bit = edit.fixed->values * 8U + block_index * edit.fixed->width;
                for (std::size_t at = bit / 8U; at <= (bit + edit.fixed->width - 1U) / 8U; ++at) state.payload[at] = saved[next++];
                if (edit.fixed->validity != ChunkLayout::kNoValidity)
                    state.payload[edit.fixed->validity + block_index / 8U] = saved[next++];
            }
        };
        WriteEditsToPayload(state.payload, block_index, write);
        try {
            // DEFAULT COMMIT_TIME columns take their value at COMMIT, which
            // evaluates the checks that read them.
            geometry_.checks()->RequireBlock(*coord, state.payload, state.vars, block_index, write.var_changes,
                /*defer_commit_time=*/true);
        } catch (...) {
            restore();
            throw;
        }
        restore();
    }
    ApplyBlockWriteToState(state, block_index, write, true, deferred);
    // The commit can compare the block with one that it deleted before.
    const auto& layout = geometry_.layout();
    for (std::size_t place = 0U; place < layout.commit_time_columns().size(); ++place) {
        const bool given = write.given[layout.fixed_columns()[layout.commit_time_columns()[place]].column] != 0U;
        if (created || given) SetTimeUnset(layout, &state, place, block_index, !given);
    }
}

void ChunkStore::SetTxnBlockInState(ChunkState& state, const ChunkCoord& coord, std::size_t block_index,
    const std::vector<ColumnAssignment>& values, std::vector<VarChange>* deferred) const {
    SetBlockInStateAtIndex(state, block_index, values,
        geometry_.checks() != nullptr ? std::optional(coord) : std::nullopt, deferred);
}

void ChunkStore::WriteEditsToPayload(std::vector<std::uint8_t>& payload, std::size_t block_index, const BlockWrite& write) {
    for (const auto& edit : write.edits) {
        WriteValueBits(
            payload.data(),
            edit.fixed->values * 8U + block_index * edit.fixed->width,
            write.values.data() + edit.value,
            edit.fixed->width);
        if (edit.fixed->validity != ChunkLayout::kNoValidity) {
            auto& byte = payload[edit.fixed->validity + block_index / 8U];
            const auto mask = static_cast<std::uint8_t>(1U << (block_index % 8U));
            byte = edit.null ? static_cast<std::uint8_t>(byte & ~mask) : static_cast<std::uint8_t>(byte | mask);
        }
    }
}

std::vector<std::uint8_t>& ChunkStore::ThreadSavedBytes() {
    // One per thread and reused, so a checked write allocates nothing once
    // it has grown.
    thread_local std::vector<std::uint8_t> saved;
    return saved;
}

void ChunkStore::UnsetBlockInState(ChunkState& state, std::int64_t block_x, std::int64_t block_y) const {
    const auto [local_x, local_y] = geometry_.BlockToLocal(block_x, block_y);
    const std::size_t block_index = geometry_.LocalBlockIndex(local_x, local_y);
    UnsetBlockInStateAtIndex(state, block_index);
}

void ChunkStore::UnsetBlockInState3D(ChunkState& state, std::int64_t x, std::int64_t y, std::int64_t z) const {
    const auto local = geometry_.BlockToLocal(x, y, z);
    UnsetBlockInStateAtIndex(state, geometry_.LocalBlockIndex(local[0], local[1], local[2]));
}

void ChunkStore::UnsetBlockInStateAtIndex(ChunkState& state, std::size_t block_index,
    std::vector<VarChange>* deferred) const {
    if (geometry_.layout().bit_string_blocks()) {
        BitCodec::WriteBits(
            state.payload, block_index * geometry_.config().block_bits, std::string(geometry_.config().block_bits, '0'));
        SetBlockPresent(&state.presence_bitmap, block_index, false);
        return;
    }
    ApplyBlockWriteToState(state, block_index, PrepareUnsetBlockWrite(block_index), false, deferred);
}

void ChunkStore::ApplyBlockWriteToState(
    ChunkState& state,
    std::size_t block_index,
    BlockWrite& write,
    bool present,
    std::vector<VarChange>* deferred) const {
    // Checked against the copy's values before anything changes, as
    // WriteBlockColumnsLocked does against the chunk's.
    VarUpdate var_update;
    for (auto& change : write.var_changes) {
        const auto current = state.vars.Find(change.key);
        const bool same = change.value.has_value()
                              ? current.has_value() &&
                                    std::equal(current->begin(), current->end(), change.value->begin(), change.value->end())
                              : !current.has_value();
        if (!same) {
            var_update.changes.push_back(std::move(change));
        }
    }
    std::sort(var_update.changes.begin(), var_update.changes.end(), [](const VarChange& lhs, const VarChange& rhs) {
        return lhs.key < rhs.key;
    });
    const auto& metadata = state.chunk_columns ? state.chunk_columns : geometry_.default_chunk_columns();
    if (present && !state.written && geometry_.chunk_columns_require_initialization())
        throw std::invalid_argument("a first write must supply the REQUIRED chunk columns");
    if (deferred == nullptr)
        RequireVarWrite(state.vars, var_update, metadata ? metadata->variable_bytes : 0U,
            state.written && metadata ? metadata->variable_bytes : 0U);
    else
        deferred->insert(deferred->end(), std::make_move_iterator(var_update.changes.begin()),
            std::make_move_iterator(var_update.changes.end()));

    WriteEditsToPayload(state.payload, block_index, write);
    SetBlockPresent(&state.presence_bitmap, block_index, present);
    if (deferred == nullptr && !var_update.changes.empty()) {
        if (detail::ChunkVarsStorageAccess::Policy(state.vars).get()) {
            // A promoted transaction edits a charged private draft. Remove
            // the old entries first so replacements grow from the final cut.
            for (const auto& edit : var_update.changes) state.vars.Remove(edit.key);
            for (const auto& edit : var_update.changes)
                if (edit.value) state.vars.Assign(edit.key, *edit.value);
        } else {
            (void)ApplyVarUpdate(&state.vars, std::move(var_update));
        }
    }
    if ((present || state.written) && !state.chunk_columns) state.chunk_columns = metadata;
}

std::optional<std::vector<ColumnValue>> ChunkStore::BlockInState(
    const ChunkState& state,
    std::int64_t block_x,
    std::int64_t block_y) const {
    const auto [local_x, local_y] = geometry_.BlockToLocal(block_x, block_y);
    const std::size_t block_index = geometry_.LocalBlockIndex(local_x, local_y);
    return BlockInStateAtIndex(state, block_index);
}

std::optional<std::vector<ColumnValue>> ChunkStore::BlockInState3D(
    const ChunkState& state, std::int64_t x, std::int64_t y, std::int64_t z) const {
    const auto local = geometry_.BlockToLocal(x, y, z);
    return BlockInStateAtIndex(state, geometry_.LocalBlockIndex(local[0], local[1], local[2]));
}

std::optional<std::vector<ColumnValue>> ChunkStore::BlockInStateAtIndex(const ChunkState& state, std::size_t block_index) const {
    if (!BlockPresent(state.presence_bitmap, block_index)) {
        return std::nullopt;
    }
    return DecodeBlockColumns(geometry_.layout(), state.payload, state.vars, block_index);
}

void ChunkStore::PrepareTxnChunkState(ChunkState& state, const ChunkVars& current,
    const ChunkColumnState* current_chunk_columns) const {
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
    } else if (current_chunk_columns == nullptr && geometry_.chunk_columns_require_initialization()) {
        throw std::invalid_argument("a first write must supply the REQUIRED chunk columns");
    } else state.chunk_columns = geometry_.default_chunk_columns();
    RequireVarWriteSize(current.encoded_size(), state.vars.encoded_size(),
        state.chunk_columns ? state.chunk_columns->variable_bytes : 0U,
        current_chunk_columns ? current_chunk_columns->variable_bytes : 0U);
}

template <bool Indexed, class... Pinned>
void ChunkStore::WriteBlockColumnsLocked(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& chunk,
    std::size_t block_index,
    BlockWrite& write,
    bool present,
    Pinned... pinned_commit_time_ms) {
    static_assert(sizeof...(Pinned) <= 1U);
    // The text and bytes values that change, ascending, checked against the
    // table's limit before anything changes.
    VarUpdate var_update;
    if (!write.var_changes.empty()) {
        std::sort(write.var_changes.begin(), write.var_changes.end(), [](const VarChange& lhs, const VarChange& rhs) {
            return lhs.key < rhs.key;
        });
        for (auto& change : write.var_changes) {
            const auto current = chunk->vars.Find(change.key);
            const bool same = change.value.has_value()
                                  ? current.has_value() && std::equal(current->begin(), current->end(),
                                                                      change.value->begin(), change.value->end())
                                  : !current.has_value();
            if (!same) {
                var_update.changes.push_back(std::move(change));
            }
        }
        const auto& metadata = chunk->chunk_columns ? chunk->chunk_columns : geometry_.default_chunk_columns();
        RequireVarWrite(chunk->vars, var_update, metadata ? metadata->variable_bytes : 0U,
            chunk->written && metadata ? metadata->variable_bytes : 0U);
    }

    // Per column its value's bytes and the byte of its validity bit. Columns
    // are byte-aligned arrays, so the ranges never overlap.
    auto& ranges = write.ranges;
    auto& saved = chunk->scratch_before;
    saved.clear();
    const auto keep = [&](std::size_t begin, std::size_t size) {
        ranges.push_back(BlockWrite::Range{.begin = begin, .size = size, .saved = saved.size()});
        saved.insert(
            saved.end(),
            chunk->payload.begin() + static_cast<std::ptrdiff_t>(begin),
            chunk->payload.begin() + static_cast<std::ptrdiff_t>(begin + size));
    };
    for (const auto& edit : write.edits) {
        const std::size_t bit = edit.fixed->values * 8U + block_index * edit.fixed->width;
        keep(bit / 8U, (bit + edit.fixed->width - 1U) / 8U - bit / 8U + 1U);
        if (edit.fixed->validity != ChunkLayout::kNoValidity) {
            keep(edit.fixed->validity + block_index / 8U, 1U);
        }
    }
    const std::size_t presence_byte_index = block_index / 8U;
    const std::uint8_t previous_presence_byte = chunk->presence_bitmap[presence_byte_index];
    const auto restore = [&] {
        for (const auto& range : ranges) {
            std::copy_n(
                saved.begin() + static_cast<std::ptrdiff_t>(range.saved),
                static_cast<std::ptrdiff_t>(range.size),
                chunk->payload.begin() + static_cast<std::ptrdiff_t>(range.begin));
        }
        chunk->presence_bitmap[presence_byte_index] = previous_presence_byte;
    };

    // The ranges' bytes after the write, worked out aside in write.after,
    // laid out as `saved`: the chunk changes only once the write has its
    // version.
    auto& after = write.after;
    after.assign(saved.begin(), saved.end());
    std::size_t next_range = 0;
    for (const auto& edit : write.edits) {
        const std::size_t bit = edit.fixed->values * 8U + block_index * edit.fixed->width;
        const auto& value_range = ranges[next_range++];
        WriteValueBits(
            after.data() + value_range.saved,
            bit - value_range.begin * 8U,
            write.values.data() + edit.value,
            edit.fixed->width);
        if (edit.fixed->validity != ChunkLayout::kNoValidity) {
            auto& byte = after[ranges[next_range++].saved];
            const auto mask = static_cast<std::uint8_t>(1U << (block_index % 8U));
            byte = edit.null ? static_cast<std::uint8_t>(byte & ~mask) : static_cast<std::uint8_t>(byte | mask);
        }
    }
    const auto presence_mask = static_cast<std::uint8_t>(1U << (block_index % 8U));
    const auto next_presence_byte = present ? static_cast<std::uint8_t>(previous_presence_byte | presence_mask)
                                            : static_cast<std::uint8_t>(previous_presence_byte & ~presence_mask);

    const auto changed = [&](const BlockWrite::Range& range) {
        return !std::equal(
            saved.begin() + static_cast<std::ptrdiff_t>(range.saved),
            saved.begin() + static_cast<std::ptrdiff_t>(range.saved + range.size),
            after.begin() + static_cast<std::ptrdiff_t>(range.saved));
    };
    const bool presence_changed = previous_presence_byte != next_presence_byte;
    // DEFAULT COMMIT_TIME columns take the commit time when the block is new
    // or another of its values changes, unless the write changes them itself.
    std::optional<std::uint64_t> stamped_time;
    if (present && !geometry_.layout().commit_time_columns().empty()) [[unlikely]] {
        const auto& layout = geometry_.layout();
        const auto& stamp_columns = layout.commit_time_columns();
        const auto stamps = [&](const ChunkLayout::FixedColumn* fixed) {
            const auto index = static_cast<std::size_t>(fixed - layout.fixed_columns().data());
            return std::find(stamp_columns.begin(), stamp_columns.end(), index) != stamp_columns.end();
        };
        constexpr std::size_t kChangedByWrite = std::numeric_limits<std::size_t>::max();
        bool block_changed = presence_changed || !var_update.empty();
        // Each edited commit-time column with its value range, or
        // kChangedByWrite when the write changes it.
        std::vector<std::pair<const ChunkLayout::FixedColumn*, std::size_t>> edited;
        std::size_t next = 0;
        for (const auto& edit : write.edits) {
            const std::size_t value_range = next++;
            bool edit_changed = changed(ranges[value_range]);
            if (edit.fixed->validity != ChunkLayout::kNoValidity) edit_changed = changed(ranges[next++]) || edit_changed;
            block_changed = block_changed || edit_changed;
            if (stamps(edit.fixed)) edited.emplace_back(edit.fixed, edit_changed ? kChangedByWrite : value_range);
        }
        if (block_changed) {
            if constexpr (sizeof...(Pinned) == 0U) stamped_time = NextCommitTimeMs(*chunk);
            else stamped_time = (pinned_commit_time_ms, ...);
            std::array<std::uint8_t, 8> time{};
            for (std::size_t i = 0; i < time.size(); ++i) time[i] = static_cast<std::uint8_t>(*stamped_time >> (8U * i));
            for (const auto index : stamp_columns) {
                const auto* fixed = &layout.fixed_columns()[index];
                const std::size_t bit = fixed->values * 8U + block_index * fixed->width;
                const auto found = std::find_if(edited.begin(), edited.end(), [&](const auto& entry) { return entry.first == fixed; });
                std::size_t range_index = 0;
                if (found == edited.end()) {
                    const std::size_t size = (bit + fixed->width - 1U) / 8U - bit / 8U + 1U;
                    keep(bit / 8U, size);
                    after.insert(after.end(), saved.end() - static_cast<std::ptrdiff_t>(size), saved.end());
                    range_index = ranges.size() - 1U;
                } else if (found->second == kChangedByWrite) {
                    continue;
                } else {
                    range_index = found->second;
                }
                const auto& range = ranges[range_index];
                WriteValueBits(after.data() + range.saved, bit - range.begin * 8U, time.data(), fixed->width);
            }
        }
    }
    // A write that publishes a message commits even when it changes nothing.
    const auto* metadata = WriteMetadataForWal();
    const auto* message = metadata ? metadata->message : nullptr;
    if (!presence_changed && var_update.empty() && std::none_of(ranges.begin(), ranges.end(), changed) &&
        message == nullptr) {
        return;
    }
    if (const auto* checks = geometry_.checks(); checks != nullptr && present) {
        // Evaluated on the block as written before a version is reserved:
        // its bytes in place for the call, its text and bytes values as
        // overrides; the chunk holds its own bytes again either way.
        for (const auto& range : ranges) {
            std::copy_n(after.begin() + static_cast<std::ptrdiff_t>(range.saved), static_cast<std::ptrdiff_t>(range.size),
                chunk->payload.begin() + static_cast<std::ptrdiff_t>(range.begin));
        }
        try {
            checks->RequireBlock(chunk_coord, chunk->payload, chunk->vars, block_index, var_update.changes);
        } catch (...) {
            restore();
            throw;
        }
        restore();
    }

    // Snapshot every component needed for a full rollback, as SetBlockBits
    // does: a rejected mutation must leave memory, the staged batch, the
    // counters, and the WAL file exactly as before the command.
    const std::size_t saved_wal_batch_size = chunk->wal_batch.size();
    const auto saved_pending_updates = chunk->pending_updates;
    const auto saved_wal_bytes = chunk->wal_bytes;
    const auto saved_pending_wal_flush_updates = chunk->pending_wal_flush_updates;
    VarUndo var_undo;
    FeedWriteGuard feed(*this);
    feed.BeforeBlock(chunk_coord, chunk->payload, chunk->presence_bitmap, chunk->vars,
        geometry_.layout(), block_index, chunk->chunk_columns.get(), chunk->written);
    try {
        const std::uint64_t reserved_version = NextChunkVersion(&feed);
        feed.Version(reserved_version);
        TxnKeep keep = PrepareTxnKeepLocked(chunk_coord, *chunk, reserved_version);
        for (const auto& range : ranges) {
            std::copy_n(
                after.begin() + static_cast<std::ptrdiff_t>(range.saved),
                static_cast<std::ptrdiff_t>(range.size),
                chunk->payload.begin() + static_cast<std::ptrdiff_t>(range.begin));
        }
        chunk->presence_bitmap[presence_byte_index] = next_presence_byte;
        if (!var_update.empty()) {
            var_undo = ApplyVarUpdate(&chunk->vars, std::move(var_update));
        }
        std::uint64_t commit_time_ms = 0;
        if constexpr (sizeof...(Pinned) == 0U) commit_time_ms = stamped_time ? *stamped_time : NextCommitTimeMs(*chunk);
        else commit_time_ms = (pinned_commit_time_ms, ...);
        // One mutation is one WAL frame, applied all-or-nothing on replay.
        WalFrameBuilder frame(&chunk->wal_batch, geometry_.layout().schema().version, {}, SlotWriteUser(),
            false, message, metadata ? metadata->tag : nullptr);
        for (const auto& range : ranges) {
            if (changed(range)) {
                frame.AppendSpan(
                    static_cast<std::uint32_t>(range.begin), chunk->payload.data() + range.begin, range.size);
            }
        }
        if (presence_changed) {
            frame.AppendSpan(
                static_cast<std::uint32_t>(geometry_.ChunkPayloadBytes() + presence_byte_index),
                &chunk->presence_bitmap[presence_byte_index],
                1U);
        }
        frame.AppendVarUpdate(chunk->vars, var_undo);
        // An unchanged write that publishes a message keeps its presence
        // byte as the frame's record.
        if (frame.record_count() == 0U) {
            frame.AppendSpan(
                static_cast<std::uint32_t>(geometry_.ChunkPayloadBytes() + presence_byte_index),
                &chunk->presence_bitmap[presence_byte_index],
                1U);
        }
        const std::size_t appended_bytes = frame.Finish(reserved_version, commit_time_ms);
        feed.Capture(chunk->wal_batch, appended_bytes);

        FinishOrdinaryMutationLocked<Indexed>(chunk_coord, chunk, appended_bytes, reserved_version, commit_time_ms, feed, &keep,
            presence_changed ? (present ? chunk->present_blocks + 1U : chunk->present_blocks - 1U) : chunk->present_blocks);
    } catch (...) {
        restore();
        UndoVarUpdate(&chunk->vars, std::move(var_undo));
        chunk->wal_batch.resize(saved_wal_batch_size);
        chunk->pending_updates = saved_pending_updates;
        chunk->wal_bytes = saved_wal_bytes;
        chunk->pending_wal_flush_updates = saved_pending_wal_flush_updates;
        throw;
    }
}

// Xcode 26.3 leaves these two out of its release build.
template void ChunkStore::WriteBlockColumnsLocked<false>(
    const ChunkCoord&, const std::shared_ptr<RegularChunk>&, std::size_t, BlockWrite&, bool);
template void ChunkStore::WriteBlockColumnsLocked<true>(
    const ChunkCoord&, const std::shared_ptr<RegularChunk>&, std::size_t, BlockWrite&, bool);

void ChunkStore::RequirePendingFits(
    const std::vector<std::uint8_t>& payload,
    const std::vector<std::uint8_t>& presence,
    const ChunkVars* vars) const {
    const auto& layout = geometry_.layout();
    const auto& pending = layout.schema().pending;
    // An ADD CHECK in progress names no column; BlockChecks enforces it.
    if (!pending.has_value() || pending->check.has_value()) {
        return;
    }
    const std::size_t index = layout.IndexOfId(pending->column_id);
    const auto* fixed = layout.FixedColumnAt(index);
    const Column& column = layout.schema().columns[index];
    const auto refuse = [&](std::size_t block) {
        return std::invalid_argument(
            pending->not_null ? "column " + column.name + " cannot be NULL while DROP NULL checks its values, as block index " +
                                    std::to_string(block) + " is"
                              : "column " + column.name + " is being narrowed to " + ColumnTypeName(pending->type) +
                                    ", which does not hold the value of block index " + std::to_string(block));
    };
    if (fixed == nullptr) {
        if (vars == nullptr) {
            return;  // the write keeps the chunk's text and bytes values
        }
        if (pending->not_null) {
            RequirePendingNotNullKept(*vars, presence);
            return;
        }
        for (const auto entry : *vars) {
            if (entry.key.column_id == column.id && !ValueFits(pending->type, DecodeVarValue(column, entry.value))) {
                throw refuse(entry.key.block_index);
            }
        }
        return;
    }
    std::vector<std::uint8_t> bytes((fixed->width + 7U) / 8U);
    for (std::size_t block = 0; block < layout.block_count(); ++block) {
        if (!BlockPresent(presence, block)) {
            continue;
        }
        if (fixed->validity != ChunkLayout::kNoValidity && ((payload[fixed->validity + block / 8U] >> (block % 8U)) & 1U) == 0U) {
            if (pending->not_null) throw refuse(block);
            continue;
        }
        ReadValueBits(payload.data(), fixed->values * 8U + block * fixed->width, bytes.data(), fixed->width);
        if (!ValueFits(pending->type, DecodeColumnValue(column, bytes.data()))) {
            throw refuse(block);
        }
    }
}

void ChunkStore::RequirePendingNotNullKept(const ChunkVars& vars, const std::vector<std::uint8_t>& presence) const {
    const auto& layout = geometry_.layout();
    const auto& pending = layout.schema().pending;
    if (!pending.has_value() || !pending->not_null) {
        return;
    }
    const std::size_t index = layout.IndexOfId(pending->column_id);
    if (layout.FixedColumnAt(index) != nullptr) {
        return;  // RequirePendingFits reads its validity bits
    }
    // No entry of a NULL text or bytes column is NULL.
    std::vector<bool> stored(layout.block_count(), false);
    for (const auto entry : vars) {
        if (entry.key.column_id == pending->column_id) stored[entry.key.block_index] = true;
    }
    for (std::size_t block = 0; block < layout.block_count(); ++block) {
        if (!stored[block] && BlockPresent(presence, block)) {
            throw std::invalid_argument(
                "column " + layout.schema().columns[index].name +
                " cannot be NULL while DROP NULL checks its values, as block index " + std::to_string(block) + " is");
        }
    }
}

namespace {

[[nodiscard]] std::string DescribeValue(const ColumnValue& value) {
    return std::visit(
        [](const auto& v) -> std::string {
            using T = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<T, std::monostate>) {
                return "NULL";
            } else if constexpr (std::is_same_v<T, bool>) {
                return v ? "true" : "false";
            } else if constexpr (std::is_same_v<T, BitsValue>) {
                return v.digits;
            } else if constexpr (std::is_same_v<T, std::string>) {
                return "'" + v + "'";
            } else if constexpr (std::is_same_v<T, BytesValue>) {
                return std::to_string(v.bytes.size()) + " bytes";
            } else {
                std::ostringstream out;
                out << v;
                return out.str();
            }
        },
        value);
}

}  // namespace

std::optional<std::string> ChunkStore::FindValueNotFitting(
    std::uint32_t column_id, const ColumnType& type, bool refuse_null) {
    const auto& layout = geometry_.layout();
    const std::size_t index = layout.IndexOfId(column_id);
    if (index == std::string_view::npos) {
        throw std::invalid_argument("the table has no column with id " + std::to_string(column_id));
    }
    const Column& column = layout.schema().columns[index];
    Column target = column;
    target.type = type;
    // Before any value is fitted to the type.
    ValidateColumnType(target);
    const auto* fixed = layout.FixedColumnAt(index);
    const std::uint32_t width = geometry_.config().chunk_width_blocks;
    const std::uint32_t height = geometry_.config().chunk_height_blocks;
    const std::uint32_t depth = geometry_.config().chunk_depth_blocks;
    // An axis past int64 as [chunk, local], as WATCH reports it.
    const auto axis = [](std::int64_t chunk, std::uint32_t blocks, std::size_t local) {
        const auto absolute = BlockCoordinate(chunk, blocks, local);
        return absolute.has_value() ? std::to_string(*absolute)
                                    : "[" + std::to_string(chunk) + ", " + std::to_string(local) + "]";
    };
    const auto describe = [&](const ChunkCoord& coord, std::size_t block, const ColumnValue& value) {
        const std::size_t plane = static_cast<std::size_t>(width) * height;
        std::string text = "block (" + axis(coord.x, width, block % width) + ", " +
                           axis(coord.y, height, (block / width) % height);
        if (geometry_.dims() == 3U) {
            text += ", " + axis(coord.z, depth, block / plane);
        }
        return text + ") holds " + DescribeValue(value);
    };
    std::vector<std::uint8_t> bytes(fixed != nullptr ? (fixed->width + 7U) / 8U : 0U);
    bool has_cursor = false;
    ChunkCoord cursor{};
    while (true) {
        const auto page = ScanPopulatedChunks(has_cursor, cursor, kMaxChunkScanLimit);
        for (const auto& coord : page.coords) {
            if (managed_) ReplicationWrites::RequireDecidingLeader();
            const auto chunk = GetOrLoadRegularChunk(coord);
            auto lock = LockStatementChunkShared(chunk->mutex);
            if (fixed == nullptr) {
                // A present block without an entry holds NULL.
                std::vector<bool> stored(refuse_null ? layout.block_count() : 0U, false);
                for (const auto entry : chunk->vars) {
                    if (entry.key.column_id != column_id) {
                        continue;
                    }
                    if (refuse_null) stored[entry.key.block_index] = true;
                    const ColumnValue value = DecodeVarValue(column, entry.value);
                    if (!ValueFits(type, value)) {
                        return describe(coord, entry.key.block_index, value);
                    }
                }
                for (std::size_t block = 0; block < stored.size(); ++block) {
                    if (!stored[block] && BlockPresent(chunk->presence_bitmap, block)) {
                        return describe(coord, block, std::monostate{});
                    }
                }
                continue;
            }
            for (std::size_t block = 0; block < layout.block_count(); ++block) {
                if (!BlockPresent(chunk->presence_bitmap, block)) {
                    continue;
                }
                if (fixed->validity != ChunkLayout::kNoValidity &&
                    ((chunk->payload[fixed->validity + block / 8U] >> (block % 8U)) & 1U) == 0U) {
                    if (refuse_null) return describe(coord, block, std::monostate{});
                    continue;
                }
                ReadValueBits(chunk->payload.data(), fixed->values * 8U + block * fixed->width, bytes.data(), fixed->width);
                const ColumnValue value = DecodeColumnValue(column, bytes.data());
                if (!ValueFits(type, value)) {
                    return describe(coord, block, value);
                }
            }
        }
        if (!page.has_more || page.coords.empty()) {
            return std::nullopt;
        }
        cursor = page.coords.back();
        has_cursor = true;
    }
}

std::optional<std::string> ChunkStore::FindCheckFailure(const Geometry* pending) {
    const auto* checks = (pending ? *pending : geometry_).checks();
    if (checks == nullptr) throw std::logic_error("no ADD CHECK is in progress");
    bool has_cursor = false;
    ChunkCoord cursor{};
    while (true) {
        const auto page = ScanPopulatedChunks(has_cursor, cursor, kMaxChunkScanLimit);
        for (const auto& coord : page.coords) {
            if (managed_) ReplicationWrites::RequireDecidingLeader();
            const auto chunk = GetOrLoadRegularChunk(coord);
            auto lock = LockStatementChunkShared(chunk->mutex);
            if (auto failure = checks->FindPendingFailure(coord, chunk->payload, chunk->presence_bitmap, chunk->vars)) {
                return failure;
            }
        }
        if (!page.has_more || page.coords.empty()) {
            return std::nullopt;
        }
        cursor = page.coords.back();
        has_cursor = true;
    }
}

bool ChunkStore::HasPresentBlocks() {
    // A populated chunk may hold only chunk metadata, so check its blocks,
    // read without loading the chunk into the cache.
    bool has_cursor = false;
    ChunkCoord cursor{};
    while (true) {
        const auto page = ScanPopulatedChunks(has_cursor, cursor, kMaxChunkScanLimit);
        for (const auto& coord : page.coords) {
            ChunkRangeEntry state;
            if (ReadPopulatedChunkStateNoCache(coord, &state, false) && ChunkPresent(state.presence_bitmap)) {
                return true;
            }
        }
        if (!page.has_more || page.coords.empty()) {
            return false;
        }
        cursor = page.coords.back();
        has_cursor = true;
    }
}

bool ChunkStore::ChunkExists(std::int64_t chunk_x, std::int64_t chunk_y) {
    RequireTwoDimensionalChunks(geometry_);
    const ChunkCoord chunk_coord{chunk_x, chunk_y};
    const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
    auto lock = LockStatementChunkShared(regular_chunk->mutex);
    return ChunkPresent(regular_chunk->presence_bitmap);
}

void ChunkStore::SetChunkBits(std::int64_t chunk_x, std::int64_t chunk_y, std::string_view bits) {
    RequireBitStringBlocks();
    SetChunkStateBits(
        chunk_x,
        chunk_y,
        bits,
        std::string(geometry_.ChunkBlockCount(), '1'));
}

void ChunkStore::SetChunkStateBits(
    std::int64_t chunk_x,
    std::int64_t chunk_y,
    std::string_view payload_bits,
    std::string_view presence_bits) {
    RequireTwoDimensionalChunks(geometry_);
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
    if (!BitCodec::IsBitString(payload_bits)) {
        throw std::invalid_argument("payload bit string must contain only 0 and 1");
    }
    if (!BitCodec::IsBitString(presence_bits)) {
        throw std::invalid_argument("presence bit string must contain only 0 and 1");
    }

    auto payload = EmptyPayload();
    BitCodec::WriteBits(payload, 0, payload_bits);
    auto presence_bitmap = EmptyPresenceBitmap();
    BitCodec::WriteBits(presence_bitmap, 0, presence_bits);
    ApplyChunkState({chunk_x, chunk_y}, std::move(payload), std::move(presence_bitmap));
}

std::uint64_t ChunkStore::SetChunkPayloadBytes(
    std::int64_t chunk_x,
    std::int64_t chunk_y,
    const std::vector<std::uint8_t>& payload) {
    return SetChunkStateBytes(chunk_x, chunk_y, payload, FullPresenceBitmap(geometry_));
}

std::uint64_t ChunkStore::SetChunkStateBytes(
    std::int64_t chunk_x,
    std::int64_t chunk_y,
    const std::vector<std::uint8_t>& payload,
    const std::vector<std::uint8_t>& presence_bitmap) {
    RequireTwoDimensionalChunks(geometry_);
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

    auto canonical_payload = payload;
    MaskUnusedPayloadBits(geometry_, &canonical_payload);
    auto canonical_presence = presence_bitmap;
    MaskUnusedPresenceBits(geometry_, &canonical_presence);
    const auto revision = ApplyChunkState({chunk_x, chunk_y}, std::move(canonical_payload), std::move(canonical_presence));
    return ReportedVersion(revision);
}

std::uint64_t ChunkStore::ApplyChunkState(
    const ChunkCoord& chunk_coord,
    std::vector<std::uint8_t> payload,
    std::vector<std::uint8_t> presence_bitmap) {
    CanonicalizeAbsentBlocks(geometry_, presence_bitmap, &payload);
    RequirePendingFits(payload, presence_bitmap);

    return WithSecondaryIndexMutation([&]<bool Indexed>() -> std::uint64_t {
        const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
        auto lock = LockStatementChunk(regular_chunk->mutex);
        AwaitChunkBacklogLocked(lock, chunk_coord, regular_chunk);
        RequirePendingNotNullKept(regular_chunk->vars, presence_bitmap);
        // Values of blocks the state makes absent go.
        auto var_update = VarUpdateForState(regular_chunk->vars, presence_bitmap);
        return ApplyChunkStateLocked<Indexed>(
            chunk_coord, regular_chunk, std::move(payload), std::move(presence_bitmap), std::move(var_update));
    });
}

template <bool Indexed>
std::uint64_t ChunkStore::ApplyChunkStateLocked(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& regular_chunk,
    std::vector<std::uint8_t> payload,
    std::vector<std::uint8_t> presence_bitmap,
    VarUpdate var_update,
    std::shared_ptr<const ChunkColumnState> chunk_columns, bool force_write) {
    std::optional<std::uint64_t> stamped_time;
    if (!geometry_.layout().commit_time_columns().empty()) [[unlikely]] {
        stamped_time = NextCommitTimeMs(*regular_chunk);
        geometry_.layout().StampCommitTime(regular_chunk->payload, regular_chunk->presence_bitmap, presence_bitmap,
            VarChangedBlocks(regular_chunk->vars, var_update, geometry_.layout().block_count()), *stamped_time, &payload);
    }
    const bool payload_changed = payload != regular_chunk->payload;
    const bool presence_changed = presence_bitmap != regular_chunk->presence_bitmap;
    const bool supplied_chunk_columns = chunk_columns != nullptr;
    const bool metadata_changed = supplied_chunk_columns &&
        (!regular_chunk->chunk_columns || chunk_columns->bytes != regular_chunk->chunk_columns->bytes);
    // A never-written chunk's first write commits even an unchanged state
    // and logs the whole state, as the conditional path does: a frame needs
    // a record.
    const bool first_write = force_write && !regular_chunk->written;
    // A write that publishes a message commits even an unchanged state.
    const auto* metadata = WriteMetadataForWal();
    const auto* message = metadata ? metadata->message : nullptr;
    const bool unchanged = !payload_changed && !presence_changed && var_update.empty() && !metadata_changed && !first_write;
    if (unchanged && message == nullptr) {
        return regular_chunk->version;
    }
    if (const auto* checks = geometry_.checks())
        checks->RequireChangedAfter(chunk_coord, payload, presence_bitmap, var_update, regular_chunk->payload,
            regular_chunk->presence_bitmap, regular_chunk->vars);

    // Reserve the version token before the chunk changes, so a version-clock
    // failure is a clean pre-WAL error and an open transaction can keep the
    // state this write replaces.
    FeedWriteGuard feed(*this);
    feed.Before(chunk_coord, regular_chunk->payload, regular_chunk->presence_bitmap, regular_chunk->vars,
        regular_chunk->chunk_columns.get(), regular_chunk->written);
    const std::uint64_t reserved_version = NextChunkVersion(&feed);
    feed.Version(reserved_version);
    // Refuses a first write without its REQUIRED chunk columns before the
    // chunk changes.
    TxnKeep keep = PrepareTxnKeepLocked(chunk_coord, *regular_chunk, reserved_version,
        supplied_chunk_columns, /*whole_chunk=*/true);

    auto previous_payload = std::exchange(regular_chunk->payload, std::move(payload));
    auto previous_presence = std::exchange(regular_chunk->presence_bitmap, std::move(presence_bitmap));
    auto previous_chunk_columns = metadata_changed
        ? std::exchange(regular_chunk->chunk_columns, std::move(chunk_columns)) : regular_chunk->chunk_columns;

    // Snapshot every component needed for a full rollback, mirroring the
    // conditional path.
    const std::size_t saved_wal_batch_size = regular_chunk->wal_batch.size();
    const auto saved_pending_updates = regular_chunk->pending_updates;
    const auto saved_wal_bytes = regular_chunk->wal_bytes;
    const auto saved_pending_wal_flush_updates = regular_chunk->pending_wal_flush_updates;
    VarUndo var_undo;
    try {
        if (!var_update.empty()) {
            var_undo = ApplyVarUpdate(&regular_chunk->vars, std::move(var_update));
        }
        const std::uint64_t commit_time_ms = stamped_time ? *stamped_time : NextCommitTimeMs(*regular_chunk);
        // A full-chunk replace can span several records; the frame makes the
        // whole replace atomic across crash recovery.
        WalFrameBuilder frame(&regular_chunk->wal_batch, geometry_.layout().schema().version, {}, SlotWriteUser(),
            false, message, metadata ? metadata->tag : nullptr);
        const bool log_payload = payload_changed || first_write;
        // An unchanged state keeps its presence as the frame's record.
        const bool log_presence = presence_changed || first_write || unchanged;
        // Sized once, so a large state is not copied again as the batch grows.
        frame.Reserve(
            (log_payload ? WalFrameBuilder::SpanRecordBytes(regular_chunk->payload.size()) : 0U) +
            (log_presence ? WalFrameBuilder::SpanRecordBytes(regular_chunk->presence_bitmap.size()) : 0U) +
            WalFrameBuilder::VarUpdateRecordBytes(regular_chunk->vars, var_undo) +
            (metadata_changed ? WalFrameBuilder::ChunkColumnsRecordBytes(*regular_chunk->chunk_columns) : 0U));
        if (log_payload) {
            frame.AppendSpan(0U, regular_chunk->payload.data(), regular_chunk->payload.size());
        }
        if (log_presence) {
            frame.AppendSpan(
                static_cast<std::uint32_t>(geometry_.ChunkPayloadBytes()),
                regular_chunk->presence_bitmap.data(),
                regular_chunk->presence_bitmap.size());
        }
        frame.AppendVarUpdate(regular_chunk->vars, var_undo);
        if (metadata_changed) frame.AppendChunkColumns(*regular_chunk->chunk_columns);
        const std::size_t appended_bytes = frame.Finish(reserved_version, commit_time_ms);
        feed.Capture(regular_chunk->wal_batch, appended_bytes);

        // Last in the try: it throws only before its commit point, and only
        // after that point does it take the replaced vectors, so the catch
        // below always restores them intact.
        FinishOrdinaryMutationLocked<Indexed>(
            chunk_coord,
            regular_chunk,
            appended_bytes,
            reserved_version,
            commit_time_ms,
            feed,
            &keep,
            /*next_present_blocks=*/std::nullopt,
            &previous_payload,
            &previous_presence);
    } catch (...) {
        regular_chunk->payload = std::move(previous_payload);
        regular_chunk->presence_bitmap = std::move(previous_presence);
        regular_chunk->chunk_columns = std::move(previous_chunk_columns);
        UndoVarUpdate(&regular_chunk->vars, std::move(var_undo));
        // The batch is only ever appended to within this op (a successful
        // flush clears it but then never reaches this catch), so truncating
        // back to the pre-op length restores the exact saved content without
        // an O(batch) copy on every write.
        regular_chunk->wal_batch.resize(saved_wal_batch_size);
        regular_chunk->pending_updates = saved_pending_updates;
        regular_chunk->wal_bytes = saved_wal_bytes;
        regular_chunk->pending_wal_flush_updates = saved_pending_wal_flush_updates;
        throw;
    }
    return regular_chunk->version;
}

template std::uint64_t ChunkStore::ApplyChunkStateLocked<false>(
    const ChunkCoord&, const std::shared_ptr<RegularChunk>&, std::vector<std::uint8_t>, std::vector<std::uint8_t>,
    VarUpdate, std::shared_ptr<const ChunkColumnState>, bool);
template std::uint64_t ChunkStore::ApplyChunkStateLocked<true>(
    const ChunkCoord&, const std::shared_ptr<RegularChunk>&, std::vector<std::uint8_t>, std::vector<std::uint8_t>,
    VarUpdate, std::shared_ptr<const ChunkColumnState>, bool);

VarUpdate ChunkStore::VarUpdateForState(const ChunkVars& current, const std::vector<std::uint8_t>& presence) {
    VarUpdate update;
    for (const auto entry : current) {
        if (!BlockPresent(presence, entry.key.block_index)) {
            update.changes.push_back(VarChange{.key = entry.key, .value = std::nullopt});
        }
    }
    return update;
}

void ChunkStore::RequireVarWrite(const ChunkVars& current, const VarUpdate& update,
    std::size_t chunk_variable_bytes, std::size_t previous_chunk_variable_bytes) const {
    if (update.empty() && chunk_variable_bytes == previous_chunk_variable_bytes) {
        return;
    }
    RequireVarWriteSize(current.encoded_size(), VarsSizeAfter(current, update), chunk_variable_bytes, previous_chunk_variable_bytes);
}

void ChunkStore::RequireVarWriteSize(std::size_t before_block_bytes, std::size_t after_block_bytes,
    std::size_t chunk_variable_bytes, std::size_t previous_chunk_variable_bytes) const {
    // A chunk over a lowered limit may still shrink.
    if (after_block_bytes > kVarMaxChunkBytesLimit || chunk_variable_bytes > kVarMaxChunkBytesLimit - after_block_bytes)
        throw std::invalid_argument("block and chunk values exceed the combined variable-byte limit");
    const auto after = after_block_bytes + chunk_variable_bytes;
    const auto before = before_block_bytes + previous_chunk_variable_bytes;
    if (after > var_max_chunk_bytes_ && after > before) {
        throw std::invalid_argument(
            "the text and bytes values of the chunk would take " + std::to_string(after) +
            " bytes, more than var_max_chunk_bytes (" + std::to_string(var_max_chunk_bytes_) + ")");
    }
}

std::string ChunkStore::GetChunkBits(std::int64_t chunk_x, std::int64_t chunk_y) {
    RequireTwoDimensionalChunks(geometry_);
    RequireBitStringBlocks();
    const ChunkCoord chunk_coord{chunk_x, chunk_y};
    const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
    auto lock = LockStatementChunkShared(regular_chunk->mutex);
    return BitCodec::ExtractBits(regular_chunk->payload, 0, geometry_.ChunkPayloadBits());
}

std::vector<std::uint8_t> ChunkStore::GetChunkPayloadBytes(std::int64_t chunk_x, std::int64_t chunk_y) {
    RequireTwoDimensionalChunks(geometry_);
    const ChunkCoord chunk_coord{chunk_x, chunk_y};
    const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
    auto lock = LockStatementChunkShared(regular_chunk->mutex);
    return regular_chunk->payload;
}

std::string ChunkStore::GetChunkStateBits(std::int64_t chunk_x, std::int64_t chunk_y) {
    RequireTwoDimensionalChunks(geometry_);
    RequireBitStringBlocks();
    const ChunkCoord chunk_coord{chunk_x, chunk_y};
    const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
    auto lock = LockStatementChunkShared(regular_chunk->mutex);
    return BitCodec::ExtractBits(regular_chunk->payload, 0, geometry_.ChunkPayloadBits()) + "|" +
           PresenceBitsText(geometry_, regular_chunk->presence_bitmap);
}

std::vector<std::uint8_t> ChunkStore::GetChunkStateBytes(std::int64_t chunk_x, std::int64_t chunk_y) {
    RequireTwoDimensionalChunks(geometry_);
    const ChunkCoord chunk_coord{chunk_x, chunk_y};
    const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
    auto lock = LockStatementChunkShared(regular_chunk->mutex);
    return BuildChunkStateBytes(geometry_, regular_chunk->payload, regular_chunk->presence_bitmap);
}

std::vector<ColumnValue> ChunkStore::ChunkColumnValues(const ChunkColumnState* state) const {
    const auto& schema = geometry_.chunk_schema();
    if (state == nullptr) state = geometry_.default_chunk_columns().get();
    if (state == nullptr) return std::vector<ColumnValue>(schema.columns.size());
    return DecodeChunkColumns(schema, state->bytes);
}

std::vector<ColumnValue> ChunkStore::BlockAfterSet(const std::vector<ColumnValue>* before,
    const std::vector<ColumnAssignment>& values, std::span<const std::size_t> slots, std::uint64_t commit_time_ms) const {
    const auto& layout = geometry_.layout();
    const auto& columns = layout.schema().columns;
    std::vector<ColumnValue> after(columns.size());
    for (const std::size_t index : slots) {
        const auto& column = columns.at(index);
        const auto* fixed = layout.FixedColumnAt(index);
        const auto given = std::find_if(values.begin(), values.end(),
            [&](const ColumnAssignment& assignment) { return assignment.column == column.name; });
        if (given != values.end()) {
            const ColumnValue& value = given->value;
            if (std::holds_alternative<std::monostate>(value)) continue;
            if (fixed != nullptr) {
                // As stored: an f32 or bits value reads back in its stored form.
                after[index] = DecodeColumnValue(column, EncodeColumnValue(column, value).data());
            } else {
                const auto bytes = EncodeVarValue(column, value);
                // An empty value of a column without NULL is stored as no entry.
                after[index] = DecodeVarValue(column, bytes);
            }
            continue;
        }
        if (before != nullptr) {
            after[index] = (*before)[index];
            continue;
        }
        // A new block: as AddNewBlockColumns writes it.
        if (fixed != nullptr) {
            if (column.has_default) after[index] = DecodeColumnValue(column, column.default_value.data());
            else if (!column.nullable)
                after[index] = DecodeColumnValue(column, std::vector<std::uint8_t>((fixed->width + 7U) / 8U).data());
        } else if (column.has_default && (!column.default_value.empty() || column.nullable)) {
            after[index] = DecodeVarValue(column, column.default_value);
        } else if (!column.nullable) {
            after[index] = DecodeVarValue(column, {});
        }
    }
    if (layout.commit_time_columns().empty() || std::none_of(slots.begin(), slots.end(),
            [&](std::size_t index) { return columns[index].default_commit_time; })) [[likely]]
        return after;
    // DEFAULT COMMIT_TIME columns, as the write stamps them: the commit time
    // when the block is new or another of its stored values changes, unless
    // the write changes the column's stored value itself.
    const auto stored = [&](const Column& column, std::size_t index,
                            const ColumnValue& value) -> std::optional<std::vector<std::uint8_t>> {
        if (std::holds_alternative<std::monostate>(value)) return std::nullopt;
        if (layout.FixedColumnAt(index) != nullptr) return EncodeColumnValue(column, value);
        auto bytes = EncodeVarValue(column, value);
        // An empty value of a column without NULL is stored as no entry.
        if (bytes.empty() && !column.nullable) return std::nullopt;
        return bytes;
    };
    // The value a write gives column `index`, against the block before it;
    // an absent block's fixed values read as zero bytes.
    const auto changes = [&](std::size_t index, const ColumnValue& value) {
        const auto& column = columns[index];
        if (before != nullptr) return stored(column, index, value) != stored(column, index, (*before)[index]);
        if (column.default_commit_time) return stored(column, index, value) != stored(column, index, std::uint64_t{0});
        return true;
    };
    const auto index_of = [&](const ColumnAssignment& assignment) {
        return static_cast<std::size_t>(std::find_if(columns.begin(), columns.end(),
            [&](const Column& column) { return column.name == assignment.column; }) - columns.begin());
    };
    const bool block_changed = before == nullptr || std::any_of(values.begin(), values.end(), [&](const auto& assignment) {
        const auto index = index_of(assignment);
        return index < columns.size() && changes(index, assignment.value);
    });
    if (!block_changed) return after;
    for (const std::size_t index : slots) {
        if (!columns[index].default_commit_time) continue;
        const auto given = std::find_if(values.begin(), values.end(),
            [&](const ColumnAssignment& assignment) { return assignment.column == columns[index].name; });
        if (given != values.end() && changes(index, given->value)) continue;
        after[index] = commit_time_ms;
    }
    return after;
}

std::vector<ColumnValue> DecodeBlockSlots(const ChunkLayout& layout, std::span<const std::uint8_t> payload,
    const ChunkVars& vars, std::size_t block_index, std::span<const std::size_t> slots) {
    const auto& columns = layout.schema().columns;
    std::vector<ColumnValue> values(columns.size());
    std::vector<std::uint8_t> bytes;
    for (const std::size_t index : slots) {
        const auto& column = columns.at(index);
        const auto* fixed = layout.FixedColumnAt(index);
        if (fixed == nullptr) {
            const auto value = vars.Find(VarKey{.column_id = column.id, .block_index = static_cast<std::uint32_t>(block_index)});
            if (value.has_value()) values[index] = DecodeVarValue(column, *value);
            else if (!column.nullable) values[index] = DecodeVarValue(column, {});
            continue;
        }
        if (fixed->validity != ChunkLayout::kNoValidity &&
            ((payload[fixed->validity + block_index / 8U] >> (block_index % 8U)) & 1U) == 0U) {
            continue;
        }
        bytes.resize((fixed->width + 7U) / 8U);
        ReadValueBits(payload.data(), fixed->values * 8U + block_index * fixed->width, bytes.data(), fixed->width);
        values[index] = DecodeColumnValue(column, bytes.data());
    }
    return values;
}

bool ChunkStore::DecideBlockInState(ChunkState& state, std::int64_t x, std::int64_t y, std::int64_t z, bool remove,
    std::span<const std::size_t> block_slots, bool read_chunk_columns, std::uint64_t commit_time_ms,
    BlockWriteDecision decide) const {
    const bool deep = geometry_.dims() == 3U;
    const auto block_index = (deep ? geometry_.BlockToChunkAndIndex(x, y, z) : geometry_.BlockToChunkAndIndex(x, y)).second;
    std::optional<std::vector<ColumnValue>> values;
    if (BlockPresent(state.presence_bitmap, block_index))
        values = DecodeBlockSlots(geometry_.layout(), state.payload, state.vars, block_index, block_slots);
    std::vector<ColumnValue> chunk_columns;
    if (read_chunk_columns) chunk_columns = ChunkColumnValues(state.chunk_columns.get());
    std::vector<ColumnAssignment> assignments;
    const BlockWriteView view{.values = values ? &*values : nullptr, .chunk_columns = chunk_columns,
        .version = ReportedVersion(state.version), .commit_time_ms = commit_time_ms, .written = state.written};
    if (!decide(view, assignments)) return false;
    if (remove) {
        if (deep) UnsetBlockInState3D(state, x, y, z);
        else UnsetBlockInState(state, x, y);
    } else if (deep) {
        SetBlockInState3D(state, x, y, z, assignments);
    } else {
        SetBlockInState(state, x, y, assignments);
    }
    return true;
}

ChunkMutationResult ChunkStore::WriteBlockDecided(std::int64_t x, std::int64_t y, std::int64_t z, bool remove,
    std::span<const std::size_t> block_slots, bool read_chunk_columns, BlockWriteDecision decide) {
    if (access_mode_ == AccessMode::kReadOnly) {
        throw std::invalid_argument("store is read-only");
    }
    ThrowIfDurabilityPoisoned();
    ChunkCoord chunk_coord;
    std::size_t block_index = 0;
    if (geometry_.dims() == 3U) {
        chunk_coord = geometry_.BlockToChunk(x, y, z);
        const auto local = geometry_.BlockToLocal(x, y, z);
        block_index = geometry_.LocalBlockIndex(local[0], local[1], local[2]);
    } else {
        chunk_coord = geometry_.BlockToChunk(x, y);
        const auto [local_x, local_y] = geometry_.BlockToLocal(x, y);
        block_index = geometry_.LocalBlockIndex(local_x, local_y);
    }

    return WithSecondaryIndexMutation([&]<bool Indexed>() -> ChunkMutationResult {
        const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
        auto lock = LockStatementChunk(regular_chunk->mutex);
        AwaitChunkBacklogLocked(lock, chunk_coord, regular_chunk);
        // The block as it is now, read under the lock the write keeps.
        const bool present = BlockPresent(regular_chunk->presence_bitmap, block_index);
        std::optional<std::vector<ColumnValue>> values;
        if (present) values = DecodeBlockSlots(geometry_.layout(), regular_chunk->payload, regular_chunk->vars, block_index, block_slots);
        std::vector<ColumnValue> chunk_columns;
        if (read_chunk_columns) chunk_columns = ChunkColumnValues(regular_chunk->chunk_columns.get());
        // NOW() is the commit time: issued here and taken by the write.
        const std::uint64_t commit_time_ms = NextCommitTimeMs(*regular_chunk);
        std::vector<ColumnAssignment> assignments;
        const BlockWriteView view{.values = values ? &*values : nullptr, .chunk_columns = chunk_columns,
            .version = ReportedVersion(regular_chunk->version), .commit_time_ms = commit_time_ms, .written = regular_chunk->written};
        if (!decide(view, assignments)) {
            return ChunkMutationResult{.ok = false, .version = ReportedVersion(regular_chunk->version)};
        }
        if (!remove) {
            auto& write = PrepareSetBlockWrite(assignments, block_index);
            if (!present) AddNewBlockColumns(write, block_index);
            WriteBlockColumnsLocked<Indexed>(chunk_coord, regular_chunk, block_index, write, true, commit_time_ms);
        } else if (!geometry_.layout().bit_string_blocks()) {
            WriteBlockColumnsLocked<Indexed>(
                chunk_coord, regular_chunk, block_index, PrepareUnsetBlockWrite(block_index), false, commit_time_ms);
        } else {
            const std::string zero_bits(geometry_.config().block_bits, '0');
            WriteBlockBitsLocked<Indexed>(chunk_coord, regular_chunk, block_index, zero_bits, false, commit_time_ms);
        }
        return ChunkMutationResult{.ok = true, .version = ReportedVersion(regular_chunk->version)};
    });
}

}  // namespace chunkdb
