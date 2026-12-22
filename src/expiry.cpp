#include <array>
#include <atomic>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "chunk_store_internal.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunk_coordinate_index.hpp"
#include "statement_control.hpp"
#include "table_indexes.hpp"
#include "txn_group.hpp"

// Expiry by a table's expire_column (docs/reference/tables/expiry.md). The
// catalog runs the passes on the shared maintenance pool; each deletion is
// an ordinary commit, so the WAL, the feed and the slots see it.
namespace chunkdb {

namespace {

// The present blocks of a chunk whose time in `column` has passed.
[[nodiscard]] std::vector<std::size_t> ExpiredBlocks(const ChunkLayout::FixedColumn& column,
    std::span<const std::uint8_t> payload, std::span<const std::uint8_t> presence, std::size_t blocks,
    std::uint64_t now_ms) {
    std::vector<std::size_t> expired;
    for (std::size_t block = 0; block < blocks; ++block) {
        if (!BlockPresent(presence, block)) continue;
        if (column.validity != ChunkLayout::kNoValidity &&
            ((payload[column.validity + block / 8U] >> (block % 8U)) & 1U) == 0U)
            continue;
        std::array<std::uint8_t, 8> bytes{};
        ReadValueBits(payload.data(), column.values * 8U + block * column.width, bytes.data(), column.width);
        std::uint64_t time = 0U;
        for (std::size_t i = 0; i < bytes.size(); ++i) time |= static_cast<std::uint64_t>(bytes[i]) << (8U * i);
        // Zero means no expiry, like NULL.
        if (time != 0U && time <= now_ms) expired.push_back(block);
    }
    return expired;
}

#ifdef CHUNKDB_FAILPOINTS
std::atomic<void (*)()> expiry_decide_hook_for_tests{nullptr};
#endif

}  // namespace

#ifdef CHUNKDB_FAILPOINTS
void ChunkStore::SetExpiryDecideHookForTests(void (*hook)()) noexcept {
    expiry_decide_hook_for_tests.store(hook, std::memory_order_release);
}
#endif

ExpiryPass ChunkStore::ExpireBlocks(std::uint32_t column_id, bool has_cursor, ChunkCoord cursor,
    std::size_t max_chunks, std::uint64_t now_ms, std::atomic<std::uint64_t>* deleted_total) {
    if (access_mode_ == AccessMode::kReadOnly) throw std::invalid_argument("store is read-only");
    if (follower()) throw std::invalid_argument("a follower takes its revisions only through APPLY");
    ThrowIfDurabilityPoisoned();
    const auto& layout = geometry_.layout();
    const auto index = layout.IndexOfId(column_id);
    const auto* column = index == std::string_view::npos ? nullptr : layout.FixedColumnAt(index);
    if (column == nullptr || layout.schema().columns[index].type != ColumnType{.kind = ColumnKind::kUnsigned, .size = 64U})
        throw std::invalid_argument("the expire_column is not a u64 column of the table");
    if (max_chunks == 0U) throw std::invalid_argument("an expiry pass reads at least one chunk");
    ExpiryPass pass;
    // Taking the frontier acquires every covered producer's index publication;
    // candidates are hints, each read once.
    (void)CompletedRevision();
    const auto page = CoordinateIndexForScan()->Page(has_cursor, cursor, max_chunks);
    for (const auto& coord : page.coords) {
        CheckStatementCancellation();
        ++pass.chunks;
        const auto deleted = ExpireChunkBlocks(coord, *column, now_ms);
        pass.deleted += deleted;
        if (deleted_total != nullptr && deleted != 0U)
            deleted_total->fetch_add(deleted, std::memory_order_relaxed);
    }
    pass.more = page.more;
    if (!page.coords.empty()) pass.next = page.coords.back();
    return pass;
}

std::size_t ChunkStore::ExpireChunkBlocks(const ChunkCoord& coord, const ChunkLayout::FixedColumn& column,
    std::uint64_t now_ms) {
    const auto blocks = geometry_.layout().block_count();
    {
        // Most chunks hold nothing expired: read them without the cache.
        ChunkRangeEntry state;
        if (!ReadPopulatedChunkStateNoCache(coord, &state, false)) return 0U;
        if (ExpiredBlocks(column, state.payload, state.presence_bitmap, blocks, now_ms).empty()) return 0U;
    }
#ifdef CHUNKDB_FAILPOINTS
    if (auto* hook = expiry_decide_hook_for_tests.load(std::memory_order_acquire)) hook();
#endif
    if (managed_) {
        // One more commit through the replication log, decided on the chunk
        // as it is when the log takes it.
        std::size_t deleted = 0U;
        TxnGroupEdit edit{.coord = coord, .apply = [&](ChunkState& state, std::uint64_t) {
            const auto expired = ExpiredBlocks(column, state.payload, state.presence_bitmap, blocks, now_ms);
            if (expired.empty()) return false;
            for (const auto block : expired) SetBlockPresent(&state.presence_bitmap, block, false);
            CanonicalizeAbsentBlocks(geometry_, state.presence_bitmap, &state.payload);
            (void)ApplyVarUpdate(&state.vars, VarUpdateForState(state.vars, state.presence_bitmap));
            deleted = expired.size();
            return true;
        }};
        resources_->managed_hooks_->commit(*this, edit);
        return edit.applied ? deleted : 0U;
    }
    const auto expire = [&]<bool Indexed>() -> std::size_t {
        const auto chunk = GetOrLoadRegularChunk(coord);
        auto lock = LockStatementChunk(chunk->mutex);
        // The sweep shares the pool with queued checkpoints. Leave the
        // chunk for a later sweep if this turn would wait for a worker.
        if (!AwaitChunkBacklogLocked(lock, coord, chunk, /*wait_for_queue=*/false)) return 0U;
        // Decided again under the lock: a write since the read may have moved
        // the time or deleted the block.
        const auto expired = ExpiredBlocks(column, chunk->payload, chunk->presence_bitmap, blocks, now_ms);
        if (expired.empty()) return 0U;
        auto presence = chunk->presence_bitmap;
        for (const auto block : expired) SetBlockPresent(&presence, block, false);
        auto payload = chunk->payload;
        CanonicalizeAbsentBlocks(geometry_, presence, &payload);
        auto var_update = VarUpdateForState(chunk->vars, presence);
        (void)ApplyChunkStateLocked<Indexed>(coord, chunk, std::move(payload), std::move(presence), std::move(var_update));
        return expired.size();
    };
    if (auto* indexes = secondary_indexes_.get()) {
        // A writer holding staging may be waiting for a checkpoint queued
        // behind this expiry turn. Leave the chunk for the next sweep.
        const std::unique_lock admission(indexes->staging, std::try_to_lock);
        if (!admission.owns_lock()) return 0U;
        if (SecondaryIndexRecoveryRequired()) throw SecondaryIndexRecoveryRequiredError();
        return expire.template operator()<true>();
    }
    return expire.template operator()<false>();
}

}  // namespace chunkdb
