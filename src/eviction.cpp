#include "eviction.hpp"

#include <algorithm>
#include <chrono>
#include <exception>
#include <optional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>

#include "chunkdb/logging.hpp"
#include "chunkdb/file_layout.hpp"
#include "txn_history.hpp"
#include "wal_stream_pool.hpp"
#include "wal_writer.hpp"
#include "maintenance_pool.hpp"

namespace chunkdb {

namespace {
constexpr std::int64_t kEvictionFailureBackoffMs = 1000;
}  // namespace

[[nodiscard]] std::size_t EvictionLowerWatermark(std::size_t max_loaded_chunks) {
    const std::size_t hysteresis = std::max<std::size_t>(256, max_loaded_chunks / 16);
    if (hysteresis >= max_loaded_chunks) {
        return 1;
    }
    return max_loaded_chunks - hysteresis;
}
std::uint64_t ChunkStore::EvictionSnapshotBuildCountForTests() const noexcept {
    return stats_eviction_snapshot_builds_.load(std::memory_order_relaxed);
}

std::uint64_t ChunkStore::EvictionRefillLargeChunkScanCountForTests() const noexcept {
    return stats_eviction_refill_large_chunk_scans_.load(std::memory_order_relaxed);
}

std::size_t ChunkStore::EvictionLargeChunkRingSizeForTests() const noexcept {
    std::lock_guard lock(large_chunks_mutex_);
    return eviction_large_chunk_ring_.size();
}

std::uint64_t ChunkStore::EvictionPostPassLargeChunkCheckCountForTests() const noexcept {
    return stats_eviction_post_pass_large_chunk_checks_.load(std::memory_order_relaxed);
}

void ChunkStore::ClearEvictionCandidatesForTests() {
    std::lock_guard lock(eviction_state_mutex_);
    eviction_candidates_.clear();
    eviction_cursor_ = 0;
}

void ChunkStore::RegisterEvictionCandidate(
    const LargeChunkCoord& large_coord,
    const ChunkCoord& chunk_coord,
    std::uint64_t recorded_tick) {
    std::lock_guard lock(eviction_state_mutex_);
    if (eviction_cursor_ > 0 &&
        (eviction_cursor_ > 8192 || eviction_cursor_ * 2 > eviction_candidates_.size())) {
        eviction_candidates_.erase(
            eviction_candidates_.begin(),
            eviction_candidates_.begin() + static_cast<std::ptrdiff_t>(eviction_cursor_));
        eviction_cursor_ = 0;
    }

    eviction_candidates_.push_back(EvictionCandidate{
        .large_coord = large_coord,
        .chunk_coord = chunk_coord,
        .recorded_tick = recorded_tick,
    });
}

void ChunkStore::RemoveLargeChunkFromEvictionRing(const LargeChunkCoord& large_coord) {
    if (eviction_large_chunk_ring_.empty()) {
        eviction_large_chunk_cursor_ = 0;
        return;
    }

    std::size_t write_index = 0;
    std::size_t removed_before_cursor = 0;
    const std::size_t old_size = eviction_large_chunk_ring_.size();
    for (std::size_t read_index = 0; read_index < old_size; ++read_index) {
        if (eviction_large_chunk_ring_[read_index] == large_coord) {
            if (read_index < eviction_large_chunk_cursor_) {
                ++removed_before_cursor;
            }
            continue;
        }
        if (write_index != read_index) {
            eviction_large_chunk_ring_[write_index] = eviction_large_chunk_ring_[read_index];
        }
        ++write_index;
    }

    if (write_index == old_size) {
        return;
    }

    eviction_large_chunk_ring_.resize(write_index);
    if (eviction_large_chunk_ring_.empty()) {
        eviction_large_chunk_cursor_ = 0;
        return;
    }

    if (removed_before_cursor >= eviction_large_chunk_cursor_) {
        eviction_large_chunk_cursor_ = 0;
    } else {
        eviction_large_chunk_cursor_ -= removed_before_cursor;
        if (eviction_large_chunk_cursor_ >= eviction_large_chunk_ring_.size()) {
            eviction_large_chunk_cursor_ %= eviction_large_chunk_ring_.size();
        }
    }
}

bool ChunkStore::RefillEvictionCandidatesBounded() {
    std::vector<EvictionCandidate> refill;
    std::size_t examined_large_chunks = 0;

    {
        std::lock_guard global_lock(large_chunks_mutex_);
        if (eviction_large_chunk_ring_.empty()) {
            return false;
        }

        const std::size_t ring_size = eviction_large_chunk_ring_.size();
        std::size_t visited_slots = 0;
        while (visited_slots < ring_size && examined_large_chunks < kEvictionRefillLargeChunkBudget) {
            const LargeChunkCoord large_coord = eviction_large_chunk_ring_[eviction_large_chunk_cursor_];
            eviction_large_chunk_cursor_ =
                (eviction_large_chunk_cursor_ + 1) % ring_size;
            ++visited_slots;

            auto large_it = large_chunks_.find(large_coord);
            if (large_it == large_chunks_.end()) {
                continue;
            }

            ++examined_large_chunks;
            const auto& large_chunk = large_it->second;
            std::lock_guard chunk_lock(large_chunk->mutex);
            for (const auto& [chunk_coord, regular_chunk] : large_chunk->chunks) {
                if (regular_chunk.use_count() == 1) {
                    refill.push_back(EvictionCandidate{
                        .large_coord = large_coord,
                        .chunk_coord = chunk_coord,
                        .recorded_tick =
                            regular_chunk->last_access_tick.load(std::memory_order_relaxed),
                    });
                }
            }
        }
    }

    stats_eviction_snapshot_builds_.fetch_add(1, std::memory_order_relaxed);
    stats_eviction_refill_large_chunk_scans_.fetch_add(
        examined_large_chunks,
        std::memory_order_relaxed);

    if (refill.empty()) {
        return false;
    }

    // Least-recently-used candidates first so eviction prefers cold chunks.
    std::sort(
        refill.begin(),
        refill.end(),
        [](const EvictionCandidate& lhs, const EvictionCandidate& rhs) {
            return lhs.recorded_tick < rhs.recorded_tick;
        });

    std::lock_guard lock(eviction_state_mutex_);
    if (eviction_cursor_ > 0 && eviction_cursor_ == eviction_candidates_.size()) {
        eviction_candidates_.clear();
        eviction_cursor_ = 0;
    }
    eviction_candidates_.insert(
        eviction_candidates_.end(),
        refill.begin(),
        refill.end());
    return true;
}

// Eviction runs in three steps so that the WAL flush and the checkpoint,
// which sync files in the synced modes, do not hold the large-chunk lock
// and stall loads of the other chunks of the same large chunk:
//
// 1. Under the large-chunk lock the victim is found unused (its map entry is
//    the only reference) and pinned: this pass takes a second reference.
// 2. Under the chunk's lock alone the batch is flushed and a due checkpoint
//    runs.
// 3. Under the large-chunk lock again, then the chunk's lock, the chunk is
//    removed only if nothing used it after step 2: the map entry and the pin
//    are its only references, its batch is empty and, in the
//    recency-respecting pass, no one touched it. Otherwise it stays. Just
//    before the removal the removal counter is bumped, under both locks.
//
// What this relies on:
// - The chunk stays in the map until step 3 erases it, so a load of it
//   during steps 2 and 3 gets this same object and waits for its lock; it
//   is never loaded a second time from files a checkpoint is replacing.
// - Everything else that finds a chunk in the cache (loads, writers, the
//   background checkpoint, barriers, backup) takes its reference under the
//   large-chunk lock. The pin makes the count two, so no other eviction pass
//   takes the chunk (it needs a count of one) and step 3 sees every such
//   user that took it meanwhile.
// - The WAL stream pool also takes references, from weak pointers under its
//   own mutex, to close idle streams; it closes one only after try_lock on
//   the chunk's lock and changes nothing else. Step 3 closes the stream
//   under the chunk's lock, which drops the chunk from the pool, and checks
//   the count again after it, so a pool reference taken before then keeps
//   the chunk and none can be taken later.
// - The pin is dropped before the erase, so the erase destroys the object as
//   before and a later load is not counted as a duplicate.
// - A writer that took the chunk meanwhile changes it under the chunk's
//   lock, after step 2. It either leaves its frames in the batch, which
//   keeps the chunk cached, or wrote them to the WAL as the mode requires
//   and checkpointed as it would anyway, so the files hold every
//   acknowledged write when step 3 removes it. A writer that leaves the WAL
//   unrepaired keeps the chunk too.
// - The no-cache read trusts files only when the chunk was absent before
//   and after it read them and the removal counter did not move. Every
//   change to the chunk's files is made by the load that caches it or under
//   its lock while it is cached; the bump follows the last of them, under
//   that lock, and precedes the erase, under the large-chunk lock. A read
//   that finds the chunk gone after the erase therefore sees the bump, and
//   a read that loaded the counter after it reads files no one changes
//   until the next load.
// - A failed flush or checkpoint throws out of step 2 with the chunk still
//   in the map and the pin released: nothing is removed, as before.
bool ChunkStore::TryEvictCandidate(
    const EvictionCandidate& candidate,
    bool respect_recency,
    bool background,
    std::size_t* removed,
    std::vector<LargeChunkCoord>* maybe_empty_large_chunks) {
    std::shared_ptr<LargeChunk> large_chunk;
    {
        std::lock_guard global_lock(large_chunks_mutex_);
        auto large_it = large_chunks_.find(candidate.large_coord);
        if (large_it == large_chunks_.end()) {
            return false;
        }
        large_chunk = large_it->second;
    }

    std::shared_ptr<RegularChunk> regular_chunk;
    {
        std::lock_guard large_lock(large_chunk->mutex);
        const auto it = large_chunk->chunks.find(candidate.chunk_coord);
        if (it == large_chunk->chunks.end()) {
            return false;
        }
        if (it->second.use_count() != 1) {
            return false;
        }

        // Second chance: a chunk accessed after its tick was recorded is hot;
        // skip it in the recency-respecting pass instead of evicting it.
        if (respect_recency &&
            it->second->last_access_tick.load(std::memory_order_relaxed) >
                candidate.recorded_tick) {
            stats_eviction_recency_skips_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        regular_chunk = it->second;
    }

    bool defer_checkpoint = false;
    {
        std::unique_lock chunk_lock(regular_chunk->mutex);
        AwaitChunkFilesLocked(chunk_lock, *regular_chunk);
        if (background && !CanRunBackgroundEviction()) return false;
        // Its WAL past the last good point is not committed state, so memory
        // is the only right copy until a restart repairs the WAL.
        if (regular_chunk->wal_repair_failed) {
            return false;
        }
        const bool had_pending_wal = !regular_chunk->wal_batch.empty();
        try {
            FlushWalBatch(candidate.chunk_coord, regular_chunk,
                durability_mode_ != DurabilityMode::kRelaxed, /*allow_pool=*/false, WalFlushMode::kEviction);
            // A fenced store keeps batches it cannot flush during eviction.
            // Continue looking for a clean victim instead of failing a read.
            if (!regular_chunk->wal_batch.empty()) return false;
        } catch (const WriteOutcomeUnknownError& error) {
            if (error.stage() != "wal_append_repair") throw;
            // The batch belongs to earlier writes. The statement that
            // triggered eviction has yet to make any change.
            throw std::runtime_error("eviction could not repair its WAL: " + std::string(error.what()));
        }
        // A poisoned store refuses checkpoints (CheckpointChunk); its chunks
        // are still evicted, keeping their WAL for the next load.
        if (regular_chunk->deferred_wal_compaction && IsCheckpointDue(regular_chunk) &&
            !durability_poisoned_.load(std::memory_order_acquire) && !SnapshotGenerationFailed() &&
            (background || !shared_durability_log_)) {
            if (BackgroundRelaxedCheckpoints()) {
                // The flushed WAL is replayable. Let the worker compact it
                // after removal, even if the cache miss was on another table.
                defer_checkpoint = !SecondaryIndexRecoveryRequired();
            } else if (!secondary_indexes_) {
                CheckpointChunk(candidate.chunk_coord, regular_chunk, nullptr, nullptr,
                    CheckpointFailureLog::kCheckpoint, &ChunkStore::SkipSecondaryIndexFlush);
            } else if (!SecondaryIndexRecoveryRequired()) {
                // A cache miss can evict a chunk from any table. Keep the
                // replayable WAL when eviction runs on a request thread.
                if (background) {
                    CheckpointChunk(candidate.chunk_coord, regular_chunk, nullptr, nullptr,
                        CheckpointFailureLog::kCheckpoint, &ChunkStore::FlushKnownSecondaryIndexes);
                } else {
                    defer_checkpoint = true;
                }
            }
        }
        if (had_pending_wal) {
            stats_eviction_forced_wal_flushes_with_data_.fetch_add(1, std::memory_order_relaxed);
        } else {
            stats_eviction_forced_wal_flushes_empty_batch_.fetch_add(1, std::memory_order_relaxed);
        }
        CloseWalAppendStream(regular_chunk);
    }
    PauseCacheForTests(CachePausePoint::kEvictionBeforeRemoval, candidate.chunk_coord);

    std::unique_lock large_lock(large_chunk->mutex);
    const auto it = large_chunk->chunks.find(candidate.chunk_coord);
    if (it == large_chunk->chunks.end() || it->second != regular_chunk) {
        throw std::logic_error(
            "chunk (" + std::to_string(candidate.chunk_coord.x) + "," +
            std::to_string(candidate.chunk_coord.y) + ") left the cache while an eviction held it");
    }
    if (regular_chunk.use_count() != 2) {
        return false;
    }
    // A chunk used since step 1 is hot: the same second chance as there.
    if (respect_recency &&
        regular_chunk->last_access_tick.load(std::memory_order_relaxed) > candidate.recorded_tick) {
        stats_eviction_recency_skips_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    {
        std::unique_lock chunk_lock(regular_chunk->mutex);
        AwaitChunkFilesLocked(chunk_lock, *regular_chunk);
        if (background && !CanRunBackgroundEviction()) return false;
        if (regular_chunk->wal_repair_failed || !regular_chunk->wal_batch.empty()) {
            return false;
        }
        // A writer may have opened a stream again after step 2.
        CloseWalAppendStream(regular_chunk);
        if (regular_chunk.use_count() != 2) {
            return false;
        }
        // A resident chunk has at most one retained entry; a cold chunk can
        // request compaction through the bounded queue after removal.
        if (regular_chunk->ordinary_checkpoint_queued) ForgetQueuedCheckpoint(candidate.chunk_coord);
        eviction_removals_.fetch_add(1, std::memory_order_release);
    }

    regular_chunk.reset();
    large_chunk->chunks.erase_at(it);
    if (removed != nullptr) {
        *removed += 1;
    }
    if (maybe_empty_large_chunks != nullptr) {
        maybe_empty_large_chunks->push_back(candidate.large_coord);
    }
    if (defer_checkpoint) {
        large_lock.unlock();
        DeferEvictedCheckpoint(candidate.chunk_coord);
    }
    return true;
}

std::optional<std::uint64_t> ChunkStore::PeekEvictionCandidateTick() {
    while (true) {
        {
            std::lock_guard lock(eviction_state_mutex_);
            if (eviction_cursor_ < eviction_candidates_.size()) {
                return eviction_candidates_[eviction_cursor_].recorded_tick;
            }
        }
        if (!RefillEvictionCandidatesBounded()) {
            return std::nullopt;
        }
    }
}

bool ChunkStore::PopEvictionCandidate(EvictionCandidate* candidate) {
    std::lock_guard lock(eviction_state_mutex_);
    if (eviction_cursor_ >= eviction_candidates_.size()) {
        return false;
    }
    *candidate = eviction_candidates_[eviction_cursor_++];
    return true;
}

void ChunkStore::FinishEvictedChunks(
    std::size_t removed,
    std::vector<LargeChunkCoord> maybe_empty_large_chunks) {
    if (removed == 0) {
        return;
    }
    loaded_chunk_count_.fetch_sub(removed, std::memory_order_relaxed);
    resources_->loaded_chunks_.fetch_sub(removed, std::memory_order_relaxed);
    stats_evictions_.fetch_add(removed, std::memory_order_relaxed);

    std::lock_guard global_lock(large_chunks_mutex_);
    std::sort(
        maybe_empty_large_chunks.begin(),
        maybe_empty_large_chunks.end(),
        [](const LargeChunkCoord& lhs, const LargeChunkCoord& rhs) { return lhs < rhs; });
    maybe_empty_large_chunks.erase(
        std::unique(maybe_empty_large_chunks.begin(), maybe_empty_large_chunks.end()),
        maybe_empty_large_chunks.end());
    stats_eviction_post_pass_large_chunk_checks_.fetch_add(
        maybe_empty_large_chunks.size(),
        std::memory_order_relaxed);
    for (const auto& large_coord : maybe_empty_large_chunks) {
        auto it = large_chunks_.find(large_coord);
        if (it == large_chunks_.end()) {
            continue;
        }
        auto large_chunk = it->second;
        bool erase_large_chunk = false;
        {
            std::lock_guard large_lock(large_chunk->mutex);
            erase_large_chunk = large_chunk->chunks.empty();
            if (erase_large_chunk) {
                // Retire it while holding the same mutex a racing loader has
                // to take: the loader rechecks the flag after acquiring the
                // mutex and starts over, instead of populating a container
                // that is about to leave `large_chunks_`.
                large_chunk->retired = true;
            }
        }
        if (erase_large_chunk) {
            RemoveLargeChunkFromEvictionRing(it->first);
            large_chunks_.erase_at(it);
        }
    }
}

void ChunkStore::MaybeEvictChunks(bool background) {
    StoreResources& resources = *resources_;
    const auto loaded_hint = resources.loaded_chunks_.load(std::memory_order_relaxed);
    // The count limit uses the count this caller saw, as without a byte limit.
    if (loaded_hint <= resources.max_loaded_chunks_ && !CacheBytesOverLimit()) {
        return;
    }

    const std::size_t lower_watermark = EvictionLowerWatermark(resources.max_loaded_chunks_);
    const std::size_t required = loaded_hint > resources.max_loaded_chunks_ && loaded_hint > lower_watermark
        ? loaded_hint - lower_watermark : 0;
    // The byte limit has the same hysteresis: a pass that starts above it
    // ends at most max_cache_bytes - max_cache_bytes / 16 when it can.
    const std::size_t max_bytes = resources.max_cache_bytes_;
    const std::uint64_t bytes_target = max_bytes - std::min<std::size_t>(max_bytes, std::max<std::size_t>(max_bytes / 16U, 1U));
    const auto bytes_over = [&] {
        return max_bytes != 0U && resources.cache_bytes_->load(std::memory_order_relaxed) > bytes_target;
    };
    std::size_t bytes_estimate = 0;
    const auto bytes = max_bytes == 0U ? 0U : resources.cache_bytes_->load(std::memory_order_relaxed);
    if (bytes > bytes_target) {
        const auto average = std::max<std::uint64_t>(bytes / std::max<std::uint64_t>(loaded_hint, 1U), 1U);
        bytes_estimate = static_cast<std::size_t>((bytes - bytes_target) / average) + 1U;
    }
    if (required == 0 && bytes_estimate == 0) {
        return;
    }
    const std::size_t probe_budget = std::max<std::size_t>(64, (required + bytes_estimate) * 16);

    // The budget is shared: victims come from every store using it, coldest
    // first by the shared access clock, so a busy store takes the memory an
    // idle one does not use.
    struct Victim {
        ChunkStore* store = nullptr;
        std::size_t removed = 0;
        std::vector<LargeChunkCoord> maybe_empty_large_chunks;
        bool exhausted = false;
        bool failed = false;
    };
    const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now().time_since_epoch())
                            .count();
    std::shared_lock stores_lock(resources.stores_mutex_);
    // The registry keeps all victims alive until the pass exits. A worker
    // that was waiting for it may have lost admission in the meantime.
    if (background && !CanRunBackgroundEviction()) return;
    std::vector<Victim> victims;
    victims.reserve(resources.stores_.size());
    for (ChunkStore* store : resources.stores_) {
        if (background && !store->CanRunBackgroundEviction()) continue;
        if (store != this &&
            store->eviction_skip_until_ms_.load(std::memory_order_relaxed) > now_ms) {
            continue;
        }
        victims.push_back(Victim{
            .store = store,
            .removed = 0,
            .maybe_empty_large_chunks = {},
            .exhausted = false,
            .failed = false,
        });
    }
    std::size_t removed = 0;
    std::size_t probes = 0;
    std::exception_ptr own_failure;

    const auto run_pass = [&](bool respect_recency) {
        for (auto& victim : victims) {
            victim.exhausted = false;
        }
        while ((removed < required || bytes_over()) && probes < probe_budget && own_failure == nullptr) {
            if (background && !CanRunBackgroundEviction()) break;
            Victim* coldest = nullptr;
            std::uint64_t coldest_tick = 0;
            for (auto& victim : victims) {
                if (victim.exhausted || victim.failed) {
                    continue;
                }
                const auto tick = victim.store->PeekEvictionCandidateTick();
                if (!tick.has_value()) {
                    victim.exhausted = true;
                    continue;
                }
                if (coldest == nullptr || *tick < coldest_tick) {
                    coldest = &victim;
                    coldest_tick = *tick;
                }
            }
            if (coldest == nullptr) {
                break;
            }
            EvictionCandidate candidate{};
            if (!coldest->store->PopEvictionCandidate(&candidate)) {
                continue;
            }
            ++probes;
            const std::size_t before = coldest->removed;
            try {
                (void)coldest->store->TryEvictCandidate(
                    candidate,
                    respect_recency,
                    background,
                    &coldest->removed,
                    &coldest->maybe_empty_large_chunks);
            } catch (const std::exception& e) {
                if (coldest->store == this) {
                    own_failure = std::current_exception();
                    break;
                }
                // Another store could not flush its chunk (I/O error,
                // fail-closed store). Its chunk stays cached; that store
                // reports the failure on its own commands. Skip it so it
                // cannot stop this store from loading chunks, here and in
                // the passes of the next second.
                coldest->failed = true;
                coldest->store->eviction_skip_until_ms_.store(
                    now_ms + kEvictionFailureBackoffMs, std::memory_order_relaxed);
                LogMessage(
                    LogLevel::kError,
                    LogComponent::kStore,
                    "eviction of another store's chunk failed; skipping that store for a second",
                    {
                        {"data_dir", coldest->store->data_dir_.string()},
                        {"error", e.what()},
                    });
            }
            removed += coldest->removed - before;
        }
    };

    // First pass prefers cold chunks and gives recently touched chunks a
    // second chance. If that makes no progress while evictable chunks may
    // still exist, a second pass evicts by recorded recency order regardless
    // of later touches so the cache bound is still enforced.
    run_pass(true);
    if (removed == 0 && own_failure == nullptr) {
        run_pass(false);
    }

    stats_eviction_probes_.fetch_add(probes, std::memory_order_relaxed);
    if (removed == 0) {
        stats_eviction_no_progress_cycles_.fetch_add(1, std::memory_order_relaxed);
    }
    // Account for what was removed even when this store's own eviction
    // failed part way, so the shared count never drifts upward.
    for (auto& victim : victims) {
        victim.store->FinishEvictedChunks(
            victim.removed, std::move(victim.maybe_empty_large_chunks));
    }
    if (own_failure != nullptr) {
        std::rethrow_exception(own_failure);
    }
}

void ChunkStore::RequestEviction() {
    if (!background_maintenance_) {
        MaybeEvictChunks();
        return;
    }

    // Above one hysteresis band the loading thread applies backpressure
    // inline. Pinned or failed chunks can still prevent reaching the target.
    const std::size_t max_loaded_chunks = resources_->max_loaded_chunks_;
    const std::size_t lower_watermark = EvictionLowerWatermark(max_loaded_chunks);
    const std::size_t hysteresis = max_loaded_chunks - std::min(lower_watermark, max_loaded_chunks);
    const std::size_t hard_bound = max_loaded_chunks + std::max<std::size_t>(hysteresis, 1);
    const std::size_t max_bytes = resources_->max_cache_bytes_;
    const bool bytes_past_hard_bound = max_bytes != 0U &&
        resources_->cache_bytes_->load(std::memory_order_relaxed) >
            max_bytes + std::max<std::size_t>(max_bytes / 16U, 1U);
    if (resources_->loaded_chunks_.load(std::memory_order_relaxed) > hard_bound || bytes_past_hard_bound) {
        MaybeEvictChunks();
        return;
    }

    if (!EnqueueBackgroundEviction()) MaybeEvictChunks();
}

}  // namespace chunkdb
