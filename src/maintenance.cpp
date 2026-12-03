#include <chrono>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include "chunk_store_internal.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "maintenance_pool.hpp"
#include "snapshot_generation.hpp"

namespace chunkdb {

namespace {

constexpr auto kSharedLogReclamationRetryDelay = std::chrono::seconds(1);
constexpr auto kReclaimImmediately = std::chrono::steady_clock::time_point::min();

// Runs a best-effort logging action, containing any exception (e.g. bad_alloc
// while formatting). Used on a maintenance worker, where an exception escaping
// a noexcept function would std::terminate the server.
template <typename LogAction>
void LogBestEffort(LogAction&& action) noexcept {
    try {
        std::forward<LogAction>(action)();
    } catch (...) {
    }
}

}  // namespace

bool ChunkStore::NeedsMaintenanceTask() const noexcept {
    return access_mode_ != AccessMode::kReadOnly &&
        (background_maintenance_ || resources_->max_cache_bytes() != 0U ||
            shared_durability_log_ || BackgroundRelaxedCheckpoints());
}

void ChunkStore::StartMaintenanceThread() {
    if (!NeedsMaintenanceTask()) return;
    std::lock_guard lock(maintenance_mutex_);
    if (maintenance_task_) return;
    maintenance_pool_ = resources_->MaintenanceWorkers();
    maintenance_task_ = maintenance_pool_->MakeTask([this] { return MaintenanceStep(); });
    maintenance_stop_.store(false, std::memory_order_release);
    const bool reclaim_ready = SharedLogReclamationReady();
    if ((!maintenance_checkpoint_queue_.empty() || maintenance_eviction_requested_ || reclaim_ready) &&
        !maintenance_pool_->Notify(maintenance_task_)) {
        maintenance_eviction_requested_ = false;
        maintenance_shared_log_due_.reset();
    } else if (maintenance_shared_log_due_ && !reclaim_ready) {
        (void)maintenance_pool_->NotifyAt(maintenance_task_, *maintenance_shared_log_due_);
    }
}

void ChunkStore::StopMaintenanceThread() noexcept {
    std::shared_ptr<MaintenanceTask> task;
    std::shared_ptr<MaintenancePool> pool;
    {
        std::lock_guard lock(maintenance_mutex_);
        maintenance_stop_.store(true, std::memory_order_release);
        task = maintenance_task_;
        pool = maintenance_pool_;
    }
    if (!task) return;
    if (auto error = pool->CancelAndWait(task)) {
        stats_background_checkpoint_failures_.fetch_add(1, std::memory_order_relaxed);
        LogBestEffort([&] {
            try { std::rethrow_exception(error); }
            catch (const std::exception& failure) {
                LogMessage(LogLevel::kError, LogComponent::kStore,
                    "background maintenance failed", {{"error", failure.what()}});
            }
        });
    }
    std::lock_guard lock(maintenance_mutex_);
    maintenance_task_.reset();
    maintenance_pool_.reset();
}

bool ChunkStore::CanRunBackgroundEviction() const {
    const auto& catalog_fenced = resources_->catalog_fenced_;
    return !maintenance_stop_.load(std::memory_order_acquire) &&
        !(catalog_fenced && catalog_fenced->load(std::memory_order_acquire)) &&
        !durability_poisoned_.load(std::memory_order_acquire) &&
        (!snapshot_generation_mapping_ || !snapshot_generation_mapping_->IsFailed());
}

bool ChunkStore::EnqueueBackgroundEviction(bool defer_while_stopped) {
    std::lock_guard lock(maintenance_mutex_);
    if (maintenance_stop_.load(std::memory_order_relaxed)) {
        // Exclusive catalog work can checkpoint while the store task is
        // paused. Its restart will submit this request, or the store closes.
        if (defer_while_stopped) maintenance_eviction_requested_ = true;
        return false;
    }
    if (!maintenance_task_) return false;
    if (maintenance_eviction_requested_) return true;
    maintenance_eviction_requested_ = true;
    if (maintenance_pool_->Notify(maintenance_task_)) return true;
    maintenance_eviction_requested_ = false;
    return false;
}

void ChunkStore::RequestSharedLogReclamation(bool under_pressure) noexcept {
    std::lock_guard lock(maintenance_mutex_);
    maintenance_shared_log_under_pressure_ |= under_pressure;
    if (maintenance_shared_log_due_) return;
    maintenance_shared_log_due_ = kReclaimImmediately;
    if (maintenance_task_ && !maintenance_stop_.load(std::memory_order_relaxed) &&
        !maintenance_pool_->Notify(maintenance_task_)) maintenance_shared_log_due_.reset();
}

bool ChunkStore::SharedLogReclamationReady() const {
    // The caller holds maintenance_mutex_. The clock is only needed during
    // a retry delay, never when a writer requests a first reclamation turn.
    return maintenance_shared_log_due_ &&
        (*maintenance_shared_log_due_ == kReclaimImmediately ||
            std::chrono::steady_clock::now() >= *maintenance_shared_log_due_);
}

bool ChunkStore::MaintenanceStep() {
    bool have_checkpoint = false;
    bool run_eviction = false;
    bool reclaim_shared_log = false;
    bool shared_log_under_pressure = false;
    {
        std::lock_guard lock(maintenance_mutex_);
        if (maintenance_stop_.load(std::memory_order_relaxed)) return false;
        if (SharedLogReclamationReady()) {
            if (*maintenance_shared_log_due_ != kReclaimImmediately) maintenance_pool_->CancelDelayed(maintenance_task_);
            maintenance_shared_log_due_.reset();
            reclaim_shared_log = true;
            shared_log_under_pressure = std::exchange(maintenance_shared_log_under_pressure_, false);
        } else {
            have_checkpoint = !maintenance_checkpoint_queue_.empty();
        }
    }

    if (reclaim_shared_log) {
        try {
            ReclaimSharedLog(WalBarrierMode::kReclamation, shared_log_under_pressure);
        } catch (const std::exception& error) {
            LogBestEffort([&] {
                LogMessage(LogLevel::kError, LogComponent::kStore,
                    "shared durability segment reclamation failed", {{"error", error.what()}});
            });
            // A durability fence needs writer recovery. A healthy table can
            // finish failed housekeeping on a later turn even when idle.
            if (!durability_poisoned_.load(std::memory_order_acquire) && !SnapshotGenerationFailed()) {
                std::lock_guard lock(maintenance_mutex_);
                maintenance_shared_log_under_pressure_ |= shared_log_under_pressure;
                maintenance_shared_log_due_ = std::chrono::steady_clock::now() + kSharedLogReclamationRetryDelay;
                if (!maintenance_stop_.load(std::memory_order_relaxed))
                    (void)maintenance_pool_->NotifyAt(maintenance_task_, *maintenance_shared_log_due_);
            }
        }
    }
    bool checkpoint_blocked = false;
    if (have_checkpoint) {
        // Leave the job queued until admission opens. The gate schedules
        // another turn when the backup releases it, outside the pool.
        // The callback takes maintenance_mutex_, so enter without that lock.
        checkpoint_blocked = !backup_maintenance_mutex_.TryLockSharedOrNotify([](void* store) {
                static_cast<ChunkStore*>(store)->WakeBackgroundCheckpoints();
            }, this);
        if (!checkpoint_blocked) {
            const std::shared_lock admission(backup_maintenance_mutex_, std::adopt_lock);
            std::optional<ChunkCoord> chunk_coord;
            {
                std::lock_guard lock(maintenance_mutex_);
                if (!maintenance_stop_.load(std::memory_order_relaxed) && !maintenance_checkpoint_queue_.empty()) {
                    chunk_coord = maintenance_checkpoint_queue_.front();
                    maintenance_checkpoint_queue_.pop_front();
                    maintenance_checkpoint_queued_keys_.erase(*chunk_coord);
                }
            }
            if (chunk_coord) RunBackgroundCheckpoint(*chunk_coord);
        }
    }
    if (!reclaim_shared_log && (!have_checkpoint || checkpoint_blocked)) {
        std::lock_guard lock(maintenance_mutex_);
        if (maintenance_eviction_requested_ && !maintenance_stop_.load(std::memory_order_relaxed)) {
            maintenance_eviction_requested_ = false;
            run_eviction = true;
        }
    }
    if (run_eviction) {
        // MaybeEvictChunks flushes/checkpoints dirty chunks and can throw
        // on a transient I/O error or when the store is already fail-closed
        // (odd snapshot generation). An exception escaping a pool turn would
        // end background maintenance for this store. A
        // failed background eviction is survivable — the request path
        // re-evicts inline under backpressure — so log and continue. The
        // whole block (including the best-effort logging, which can throw
        // under memory pressure) is contained so nothing escapes the turn.
        try {
            MaybeEvictChunks(/*background=*/true);
        } catch (const std::exception& e) {
            stats_background_eviction_failures_.fetch_add(1, std::memory_order_relaxed);
            try {
                LogMessage(
                    LogLevel::kError,
                    LogComponent::kStore,
                    "background eviction failed; inline eviction will retry under memory pressure",
                    {{"error", e.what()}});
            } catch (...) {
            }
        } catch (...) {
            stats_background_eviction_failures_.fetch_add(1, std::memory_order_relaxed);
            try {
                LogMessage(
                    LogLevel::kError,
                    LogComponent::kStore,
                    "background eviction failed; inline eviction will retry under memory pressure",
                    {{"error", "unknown"}});
            } catch (...) {
            }
        }
    }
    std::lock_guard lock(maintenance_mutex_);
    return !maintenance_stop_.load(std::memory_order_relaxed) &&
        ((!checkpoint_blocked && !maintenance_checkpoint_queue_.empty()) ||
            maintenance_eviction_requested_ || SharedLogReclamationReady());
}

bool ChunkStore::EnqueueBackgroundCheckpoint(const ChunkCoord& chunk_coord, CheckpointQueuePolicy policy) {
    {
        std::lock_guard lock(maintenance_mutex_);
        const bool stopped = maintenance_stop_.load(std::memory_order_relaxed);
        if (stopped ? policy != CheckpointQueuePolicy::kRetainResident : !maintenance_task_) {
            return false;
        }
        if (maintenance_checkpoint_queued_keys_.contains(chunk_coord)) {
            return true;
        }
        if (policy != CheckpointQueuePolicy::kRetainResident &&
            maintenance_checkpoint_queue_.size() >= background_checkpoint_queue_limit_) {
            if (policy == CheckpointQueuePolicy::kInlineOnFull)
                stats_background_queue_full_inline_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        const auto queued = maintenance_checkpoint_queue_.insert(maintenance_checkpoint_queue_.end(), chunk_coord);
        try {
            maintenance_checkpoint_queued_keys_.emplace(chunk_coord, queued);
        } catch (const std::exception&) {
            maintenance_checkpoint_queue_.erase(queued);
            throw;
        }
        // A checkpoint finishing during a pause can leave a due suffix.
        // Keep its resident entry for the next maintenance registration.
        if (!stopped && !maintenance_pool_->Notify(maintenance_task_)) {
            maintenance_checkpoint_queue_.erase(queued);
            maintenance_checkpoint_queued_keys_.erase(chunk_coord);
            return false;
        }
    }
    return true;
}

void ChunkStore::QueueRelaxedCheckpointLocked(const ChunkCoord& coord, RegularChunk& chunk) {
    if (!chunk.ordinary_checkpoint_queued)
        chunk.ordinary_checkpoint_queued = EnqueueBackgroundCheckpoint(coord, CheckpointQueuePolicy::kRetainResident);
}

void ChunkStore::ForgetQueuedCheckpoint(const ChunkCoord& chunk_coord) {
    std::lock_guard lock(maintenance_mutex_);
    const auto queued = maintenance_checkpoint_queued_keys_.find(chunk_coord);
    if (queued == maintenance_checkpoint_queued_keys_.end()) return;
    maintenance_checkpoint_queue_.erase(queued->second);
    maintenance_checkpoint_queued_keys_.erase(queued);
}

void ChunkStore::WakeBackgroundCheckpoints() {
    std::lock_guard lock(maintenance_mutex_);
    if (!maintenance_stop_.load(std::memory_order_relaxed) && maintenance_task_ &&
        (!maintenance_checkpoint_queue_.empty() || maintenance_eviction_requested_)) {
        (void)maintenance_pool_->Notify(maintenance_task_);
    }
}

void ChunkStore::DeferEvictedCheckpoint(const ChunkCoord& chunk_coord) noexcept {
    if (!BackgroundRelaxedCheckpoints() && !background_maintenance_) return;
    try {
        (void)EnqueueBackgroundCheckpoint(chunk_coord, CheckpointQueuePolicy::kBestEffort);
    } catch (const std::exception& error) {
        LogBestEffort([&] {
            LogMessage(LogLevel::kWarn, LogComponent::kStore, "cannot queue evicted chunk; keeping its WAL",
                {{"error", error.what()}});
        });
    }
}

void ChunkStore::RunBackgroundCheckpoint(const ChunkCoord& chunk_coord) noexcept {
    std::shared_ptr<RegularChunk> chunk;
    try {
        chunk = TryGetLoadedChunk(chunk_coord);
        if (!chunk && (BackgroundRelaxedCheckpoints() || secondary_indexes_) && !SecondaryIndexRecoveryRequired() &&
            std::filesystem::exists(ChunkWalPath(data_dir_, geometry_, chunk_coord))) {
            // Inline eviction kept a replayable WAL. Checkpoint it from a
            // normal cache entry so concurrent writes still share its lock.
            chunk = GetOrLoadRegularChunk(chunk_coord);
        }
    } catch (const std::exception& e) {
        // A lookup failure drops this dequeued attempt. A later eligible
        // write can request another checkpoint.
        stats_background_checkpoint_failures_.fetch_add(1, std::memory_order_relaxed);
        LogBestEffort([&]() {
            LogMessage(
                LogLevel::kError,
                LogComponent::kStore,
                "background checkpoint lookup failed; dequeued request dropped",
                {
                    {"chunk_x", std::to_string(chunk_coord.x)},
                    {"chunk_y", std::to_string(chunk_coord.y)},
                    {"error", e.what()},
                });
        });
        return;
    } catch (...) {
        stats_background_checkpoint_failures_.fetch_add(1, std::memory_order_relaxed);
        LogBestEffort([&]() {
            LogMessage(
                LogLevel::kError,
                LogComponent::kStore,
                "background checkpoint lookup failed; dequeued request dropped",
                {
                    {"chunk_x", std::to_string(chunk_coord.x)},
                    {"chunk_y", std::to_string(chunk_coord.y)},
                    {"error", "unknown"},
                });
        });
        return;
    }
    if (chunk == nullptr) {
        // Eviction flushed the batch. There is no usable cold WAL
        // to compact from this task.
        return;
    }

    std::unique_lock lock(chunk->mutex);
    if (std::exchange(chunk->ordinary_checkpoint_queued, false))
        backup_maintenance_mutex_.StartSharedWork(chunk->checkpoint_start_generation);
    AwaitChunkFilesLocked(lock, *chunk);
    const bool eligible = chunk->pending_updates >= checkpoint_update_interval_ ||
                          chunk->wal_bytes >= checkpoint_wal_bytes_ ||
                          chunk->deferred_wal_compaction;
    if (!eligible) {
        return;
    }

    try {
        // Writes go on while the files are replaced, so the writer that
        // revisits this chunk does not wait out the checkpoint's syncs.
        if (!CheckpointChunk(chunk_coord, chunk, nullptr, &lock)) return;
        stats_background_checkpoints_.fetch_add(1, std::memory_order_relaxed);
        // Those writes held back their group-commit flush and their
        // checkpoint check (MaybeCheckpointChunk); both happen here. A failed
        // flush keeps the batch, and the chunk's next write retries it.
        if (chunk->pending_wal_flush_updates >= wal_group_commit_updates_) {
            try {
                FlushWalBatch(chunk_coord, chunk, false);
            } catch (const std::exception& flush_error) {
                LogBestEffort([&]() {
                    LogMessage(
                        LogLevel::kError,
                        LogComponent::kStore,
                        "WAL flush after a background checkpoint failed; next write retries",
                        {
                            {"chunk_x", std::to_string(chunk_coord.x)},
                            {"chunk_y", std::to_string(chunk_coord.y)},
                            {"error", flush_error.what()},
                        });
                });
            }
        }
        if (IsCheckpointDue(chunk)) {
            if (BackgroundRelaxedCheckpoints()) QueueRelaxedCheckpointLocked(chunk_coord, *chunk);
            else (void)EnqueueBackgroundCheckpoint(chunk_coord, CheckpointQueuePolicy::kBestEffort);
        }
    } catch (const std::exception& e) {
        if (!lock.owns_lock()) lock.lock();
        stats_background_checkpoint_failures_.fetch_add(1, std::memory_order_relaxed);
        // The next eligible write resubmits a relaxed server checkpoint.
        // Inline-capable paths can also try again in the caller.
        chunk->checkpoint_error = std::current_exception();
        LogBestEffort([&]() {
            LogMessage(
                LogLevel::kError,
                LogComponent::kStore,
                "background checkpoint failed; keeping it due",
                {
                    {"chunk_x", std::to_string(chunk_coord.x)},
                    {"chunk_y", std::to_string(chunk_coord.y)},
                    {"error", e.what()},
                });
        });
    } catch (...) {
        if (!lock.owns_lock()) lock.lock();
        stats_background_checkpoint_failures_.fetch_add(1, std::memory_order_relaxed);
        chunk->checkpoint_error = std::current_exception();
        LogBestEffort([&]() {
            LogMessage(
                LogLevel::kError,
                LogComponent::kStore,
                "background checkpoint failed; keeping it due",
                {
                    {"chunk_x", std::to_string(chunk_coord.x)},
                    {"chunk_y", std::to_string(chunk_coord.y)},
                    {"error", "unknown"},
                });
        });
    }
}

}  // namespace chunkdb
