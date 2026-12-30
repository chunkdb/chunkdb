#include "checkpoint.hpp"
#include "wait_test_hook.hpp"
#include "request_storage_timing.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <ios>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/zrle.hpp"
#include "durability_io.hpp"
#include "feature_flags.hpp"
#include "feed_slots.hpp"
#include "feed_prefix.hpp"
#include "shared_durability_log.hpp"
#include "wal_stream_pool.hpp"
#include "wal_writer.hpp"
#include "chunk_coordinate_index.hpp"
#include "change_feed.hpp"
#include "secondary_index.hpp"
#include "statement_control.hpp"

#ifdef _WIN32
#include <fcntl.h>
#include <io.h>
#include <windows.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

namespace chunkdb {

namespace {

// I/O exception constructors format their own messages. Keep the original
// diagnostic and give each throw fresh storage while preserving typed catches.
template <typename Error>
class CheckpointIoError final : public Error {
  public:
    template <typename... Args>
    CheckpointIoError(const char* message, Args&&... args)
        : Error(std::forward<Args>(args)...), message_(message) {}

    const char* what() const noexcept override { return message_.c_str(); }

  private:
    std::string message_;
};

}  // namespace

void ChunkStore::CheckpointError::Capture(const std::exception* error) noexcept {
    *this = {};
    if (!error) {
        kind = Kind::kUnknown;
        return;
    }
    if (dynamic_cast<const std::bad_alloc*>(error)) {
        kind = dynamic_cast<const std::bad_array_new_length*>(error) ? Kind::kBadArrayNewLength : Kind::kBadAlloc;
        return;
    }

    const auto* file = dynamic_cast<const std::filesystem::filesystem_error*>(error);
    std::string_view table;
    if (const auto* io = dynamic_cast<const std::system_error*>(error)) {
        code = io->code();
        if (const auto* sync = dynamic_cast<const SyncFailedError*>(io)) {
            kind = Kind::kSync;
            fenced_table = sync->fenced_table();
        } else if (file) {
            kind = Kind::kFilesystem;
        } else if (dynamic_cast<const std::ios_base::failure*>(io)) {
            kind = Kind::kStream;
        } else {
            kind = Kind::kSystem;
        }
    } else if (const auto* unknown = dynamic_cast<const WriteOutcomeUnknownError*>(error)) {
        kind = Kind::kWriteOutcomeUnknown;
        outcome_stage = unknown->stage_;
        table = unknown->table();
    } else if (dynamic_cast<const IndexRunReadError*>(error)) {
        kind = Kind::kIndexRunRead;
    } else if (dynamic_cast<const SecondaryIndexRecoveryRequiredError*>(error)) {
        kind = Kind::kIndexRecoveryRequired;
    } else if (dynamic_cast<const std::invalid_argument*>(error)) {
        kind = Kind::kInvalidArgument;
    } else if (dynamic_cast<const std::out_of_range*>(error)) {
        kind = Kind::kOutOfRange;
    } else if (dynamic_cast<const std::length_error*>(error)) {
        kind = Kind::kLength;
    } else if (dynamic_cast<const std::logic_error*>(error)) {
        kind = Kind::kLogic;
    } else if (dynamic_cast<const std::overflow_error*>(error)) {
        kind = Kind::kOverflow;
    } else {
        kind = Kind::kRuntime;
    }

    try {
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CHECKPOINT_ERROR_ALLOC_FAIL_ONCE")) throw std::bad_alloc();
        auto captured = std::make_unique<Details>();
        captured->message = error->what();
        if (file) {
            captured->path1 = file->path1();
            captured->path2 = file->path2();
        }
        if (!table.empty()) captured->table = table;
        details = std::move(captured);
    } catch (const std::bad_alloc&) {
        // Raise can still report the original failure with a generic message.
    }
}

[[noreturn]] void ChunkStore::CheckpointError::Raise() const {
    const char* message = details ? details->message.c_str() : "checkpoint failed";
    switch (kind) {
        case Kind::kRuntime: throw std::runtime_error(message);
        case Kind::kLogic: throw std::logic_error(message);
        case Kind::kInvalidArgument: throw std::invalid_argument(message);
        case Kind::kLength: throw std::length_error(message);
        case Kind::kOutOfRange: throw std::out_of_range(message);
        case Kind::kOverflow: throw std::overflow_error(message);
        case Kind::kSystem:
            throw CheckpointIoError<std::system_error>(message, code);
        case Kind::kFilesystem:
            if (!details) throw CheckpointIoError<std::filesystem::filesystem_error>(message, "", code);
            throw CheckpointIoError<std::filesystem::filesystem_error>(message, "",
                std::filesystem::path(details->path1.native().c_str()),
                std::filesystem::path(details->path2.native().c_str()), code);
        case Kind::kSync:
            throw CheckpointIoError<SyncFailedError>(message, std::system_error(code), fenced_table);
        case Kind::kStream:
            throw CheckpointIoError<std::ios_base::failure>(message, "", code);
        case Kind::kIndexRunRead: throw IndexRunReadError(message);
        case Kind::kIndexRecoveryRequired: throw SecondaryIndexRecoveryRequiredError();
        case Kind::kWriteOutcomeUnknown: {
            WriteOutcomeUnknownError outcome(message, outcome_stage);
            if (!details || details->table.empty()) throw outcome;
            throw WriteOutcomeUnknownError(outcome, std::make_shared<const std::string>(details->table.c_str()));
        }
        case Kind::kBadArrayNewLength: throw std::bad_array_new_length();
        case Kind::kBadAlloc: throw std::bad_alloc();
        case Kind::kUnknown: throw std::runtime_error("unknown checkpoint failure");
        case Kind::kNone: break;
    }
    throw std::logic_error("no checkpoint error to report");
}

[[nodiscard]] std::size_t CheckpointHysteresisTarget(std::size_t lower_bound) noexcept {
    if (lower_bound <= 1) {
        return lower_bound;
    }

    const std::size_t extra = std::max<std::size_t>(1, lower_bound / 2);
    if (lower_bound > std::numeric_limits<std::size_t>::max() - extra) {
        return std::numeric_limits<std::size_t>::max();
    }
    return lower_bound + extra;
}

[[nodiscard]] bool CheckpointMetricReachedTrigger(std::size_t value, std::size_t lower_bound) noexcept {
    if (lower_bound == 0) {
        return false;
    }
    return value >= CheckpointHysteresisTarget(lower_bound);
}
bool ChunkStore::IsCheckpointDue(const std::shared_ptr<RegularChunk>& chunk) noexcept {
    if (chunk == nullptr) {
        return false;
    }

    const bool updates_eligible = chunk->pending_updates >= checkpoint_update_interval_;
    const bool wal_eligible = chunk->wal_bytes >= checkpoint_wal_bytes_;
    const bool eligible = updates_eligible || wal_eligible;

    if (!eligible) {
        chunk->checkpoint_due_armed = false;
        return false;
    }

    chunk->checkpoint_due_armed = true;

    if (CheckpointMetricReachedTrigger(chunk->pending_updates, checkpoint_update_interval_) ||
        CheckpointMetricReachedTrigger(chunk->wal_bytes, checkpoint_wal_bytes_)) {
        return true;
    }

    return false;
}

bool ChunkStore::CheckpointHardBoundReached(std::size_t updates, std::size_t wal_bytes) const noexcept {
    return updates / 4U >= checkpoint_update_interval_ || wal_bytes / 4U >= checkpoint_wal_bytes_;
}

void ChunkStore::AwaitChunkFilesLocked(std::unique_lock<RegularChunkMutex>& lock, const RegularChunk& chunk) {
#ifdef CHUNKDB_FAILPOINTS
    if (chunk.checkpoint_io) WaitTestHook::Notify(WaitTestHook::Point::kCheckpointIo);
#endif
    checkpoint_io_cv_.wait(lock, [&] { return !chunk.checkpoint_io; });
}

template <typename Ready>
void ChunkStore::AwaitStatementCheckpointIoLocked(std::unique_lock<RegularChunkMutex>& lock, Ready ready,
    std::optional<std::chrono::steady_clock::time_point> deadline) {
    if (ready()) return;
#ifdef CHUNKDB_FAILPOINTS
    WaitTestHook::Notify(WaitTestHook::Point::kCheckpointIo);
#endif
    const RequestStorageTimer request_wait(RequestStoragePhase::kCheckpointOwnershipWait);
    const auto stop = StatementStopToken();
    if (!stop.stop_possible() && !deadline) {
        checkpoint_io_cv_.wait(lock, ready);
        return;
    }
    // The wait retakes the chunk lock through this, so a stop also ends that
    // admission; the predicate then ends the wait without the lock.
    struct StoppableRelock {
        RegularChunkMutex& mutex;
        std::stop_token stop;
        std::optional<std::chrono::steady_clock::time_point> deadline{};
        bool owned = true;
        void unlock() { owned = false; mutex.unlock(); }
        void lock() { owned = deadline ? mutex.lock_until(*deadline, stop) : mutex.lock(stop); }
    } relock{*lock.release(), stop, deadline};
    const auto done = [&] { return !relock.owned || ready(); };
    const bool ready_now = deadline ? checkpoint_io_cv_.wait_until(relock, stop, *deadline, done)
                                    : checkpoint_io_cv_.wait(relock, stop, done);
    if (relock.owned) lock = std::unique_lock<RegularChunkMutex>(relock.mutex, std::adopt_lock);
    if (relock.owned && ready_now) return;
    CheckStatementCancellation();
    if (deadline) throw TransactionConflictError(TxnConflictReason::kDuration,
        "the transaction's duration limit passed while waiting for checkpoint I/O");
    throw std::logic_error("a statement left a checkpoint wait without a stop");
}

void ChunkStore::AwaitStatementChunkFilesLocked(std::unique_lock<RegularChunkMutex>& lock, const RegularChunk& chunk,
    std::optional<std::chrono::steady_clock::time_point> deadline) {
    AwaitStatementCheckpointIoLocked(lock, [&] { return !chunk.checkpoint_io; }, deadline);
}

bool ChunkStore::QueuedCheckpointBlocksLocked(const RegularChunk& chunk) {
    return BackgroundRelaxedCheckpoints() && !chunk.checkpoint_io && !chunk.checkpoint_error &&
        CheckpointHardBoundReached(chunk.pending_updates, chunk.wal_bytes) &&
        backup_maintenance_mutex_.SharedAdmissionOpen();
}

void ChunkStore::AwaitQueuedCheckpointLocked(std::unique_lock<RegularChunkMutex>& lock, const ChunkCoord& coord,
    RegularChunk& chunk, std::optional<std::chrono::steady_clock::time_point> deadline) {
    // A large WAL can already be at the bound on its first load. Ensure it
    // has a worker job before waiting, even if this request has yet to write.
    QueueRelaxedCheckpointLocked(coord, chunk);
    if (!chunk.ordinary_checkpoint_queued)
        throw std::runtime_error("checkpoint maintenance is unavailable");
    const auto generation = chunk.checkpoint_start_generation;
    const RequestStorageTimer request_wait(RequestStoragePhase::kCheckpointOwnershipWait);
    const auto stop = StatementStopToken();
    lock.unlock();
    if (backup_maintenance_mutex_.WaitForSharedWork(chunk.checkpoint_start_generation, generation, stop, deadline)) {
        if (!deadline) {
            lock = LockStatementChunk(chunk.mutex);
            return;
        }
        if (chunk.mutex.lock_until(*deadline, stop)) {
            lock = std::unique_lock<RegularChunkMutex>(chunk.mutex, std::adopt_lock);
            return;
        }
    }
    CheckStatementCancellation();
    if (deadline) throw TransactionConflictError(TxnConflictReason::kDuration,
        "the transaction's duration limit passed while waiting for a queued checkpoint");
    throw std::logic_error("a statement left a queued checkpoint wait without a stop");
}

bool ChunkStore::AwaitChunkBacklogLocked(std::unique_lock<RegularChunkMutex>& lock, const ChunkCoord& coord,
    const std::shared_ptr<RegularChunk>& owner, bool wait_for_queue) {
    auto& chunk = *owner;
    // What the running checkpoint absorbs is not backlog; the writes since
    // are, and they wait once they reach the bound an inline checkpoint
    // would enforce.
    for (;;) {
        AwaitStatementCheckpointIoLocked(lock, [&] {
            return !chunk.checkpoint_io ||
                   !CheckpointHardBoundReached(
                       chunk.pending_updates - chunk.checkpoint_io_updates,
                       chunk.wal_bytes - chunk.checkpoint_io_wal_bytes);
        });
        if (!QueuedCheckpointBlocksLocked(chunk)) break;
        if (!wait_for_queue) {
            QueueRelaxedCheckpointLocked(coord, chunk);
            return false;
        }
        AwaitQueuedCheckpointLocked(lock, coord, chunk);
    }
    CheckChunkCheckpointFailureLocked(coord, owner);
    return true;
}

void ChunkStore::AwaitBoundaryChunkFilesLocked(std::unique_lock<RegularChunkMutex>& lock, const ChunkCoord& coord,
    RegularChunk& chunk) {
    for (;;) {
        AwaitStatementChunkFilesLocked(lock, chunk);
        if (!QueuedCheckpointBlocksLocked(chunk)) return;
        AwaitQueuedCheckpointLocked(lock, coord, chunk);
    }
}

void ChunkStore::CheckChunkCheckpointFailureLocked(const ChunkCoord& coord,
    const std::shared_ptr<RegularChunk>& owner) {
    auto& chunk = *owner;
    if (chunk.checkpoint_error && durability_mode_ == DurabilityMode::kRelaxed && !chunk.checkpoint_io &&
        CheckpointHardBoundReached(chunk.pending_updates, chunk.wal_bytes)) {
        if (BackgroundRelaxedCheckpoints()) {
            // Backup needs the replayable WAL. After it releases admission,
            // report the real failure and queue another worker attempt.
            std::shared_lock admission(backup_maintenance_mutex_, std::try_to_lock);
            if (admission.owns_lock()) {
                QueueRelaxedCheckpointLocked(coord, chunk);
                chunk.checkpoint_error.Raise();
            }
        } else {
            (void)CheckpointChunk(coord, owner);
        }
    }
}

void ChunkStore::MaybeCheckpointChunk(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& chunk,
    IndexCheckpoint flush_indexes,
    FeedTestHook* write_hook) {
    // A background checkpoint owns the files; it schedules the next one for
    // the writes made meanwhile when it ends (RunBackgroundCheckpoint).
    if (chunk->checkpoint_io) {
        return;
    }
    if (!IsCheckpointDue(chunk)) {
        return;
    }

    if (BackgroundRelaxedCheckpoints()) {
        QueueRelaxedCheckpointLocked(chunk_coord, *chunk);
        return;
    }
    if (durability_mode_ != DurabilityMode::kRelaxed && background_maintenance_ && !chunk->checkpoint_error) {
        // Bounded deferral: while checkpoints run in the background the WAL
        // may keep growing, but only up to a hard multiple of the configured
        // thresholds. Past that the writer checkpoints inline (backpressure).
        const bool hard_bound_exceeded = CheckpointHardBoundReached(chunk->pending_updates, chunk->wal_bytes);
        if (!hard_bound_exceeded && EnqueueBackgroundCheckpoint(chunk_coord, CheckpointQueuePolicy::kInlineOnFull)) {
            return;
        }
    }

    // Foreground policy and legacy maintenance backpressure run in the caller.
    const FeedWritePhaseTiming timing{write_hook, FeedTestHook::WritePhase::kInlineCheckpoint, chunk->version};
    try {
        (void)CheckpointChunk(chunk_coord, chunk, nullptr, nullptr, CheckpointFailureLog::kCheckpoint, flush_indexes);
    } catch (const std::exception& error) {
        if (durability_mode_ == DurabilityMode::kRelaxed)
            chunk->checkpoint_error.Capture(&error);
        throw;
    }
}

void ChunkStore::CheckpointForTests(std::int64_t chunk_x, std::int64_t chunk_y) {
    const ChunkCoord chunk_coord{chunk_x, chunk_y};
    const auto chunk = GetOrLoadRegularChunk(chunk_coord);
    std::unique_lock lock(chunk->mutex);
    AwaitChunkFilesLocked(lock, *chunk);
    CheckpointChunk(chunk_coord, chunk);
}

bool ChunkStore::ApplyReplicatedCollection(std::uint64_t revision, const ChunkCoord& coord,
    std::uint64_t version, std::uint64_t commit_time_ms) {
    if (!follower_base_) throw std::logic_error("APPLY into a table that is not a follower");
    if (access_mode_ == AccessMode::kReadOnly) throw std::invalid_argument("store is read-only");
    ThrowIfDurabilityPoisoned();
    if (revision < version_clock_.load(std::memory_order_acquire))
        throw std::invalid_argument("the push's revision is not above the follower's revision");
    ReserveReplicatedRevision(revision);
    const auto chunk = GetOrLoadRegularChunk(coord);
    {
        auto lock = LockStatementChunk(chunk->mutex);
        AwaitStatementChunkFilesLocked(lock, *chunk);
        if (!chunk->written && version != 0U && version <= RetainedDeletionFloor()) {
            // A restart returned the position to before this collection, but
            // a later compaction had already dropped its tombstone. Only the
            // follower's own feed still needs the event.
            const std::lock_guard publish(checkpoint_publish_mutex_);
            if (replication_checkpoint_feed_)
                replication_checkpoint_feed_->RecordCollection(*this, {.kind = ChunkIndexKind::kDeleted, .coord = coord,
                    .revision = version, .commit_time_ms = commit_time_ms,
                    .schema_version = geometry_.chunk_schema().version}, revision);
        } else {
            if (!chunk->written || chunk->version != version || chunk->commit_time_ms != commit_time_ms ||
                ChunkPopulated(geometry_, chunk->presence_bitmap, chunk->chunk_columns.get()))
                throw std::invalid_argument("the collected chunk is not the follower's deletion at version " + std::to_string(version));
            // A backup owns the files and the coordinate index until it has
            // linked them. A tombstone published meanwhile could be above its
            // cut, and the backup may be draining the caller's lease.
            if (!CheckpointChunk(coord, chunk, nullptr, nullptr, CheckpointFailureLog::kCheckpoint,
                    &ChunkStore::FlushSecondaryIndexes, revision)) return false;
        }
    }
    (void)ApplyReplicatedProgress(revision);
    return true;
}

// Under the chunk's and the checkpoint publication lock, with the commit that
// emptied the chunk durable: makes its deletion boundary the replay base.
void ChunkStore::PublishCollectionLocked(const ChunkCoord& coord, const RegularChunk& chunk,
    std::optional<std::uint64_t> collect) {
    const ChunkIndexRecord record{.kind = ChunkIndexKind::kDeleted, .coord = coord,
        .revision = chunk.version, .commit_time_ms = chunk.commit_time_ms,
        .schema_version = geometry_.chunk_schema().version};
    // A collection sent again after a restart can find the tombstone; the
    // follower's own feed still needs the event.
    const bool published = coordinate_index_->PublishTombstone(record);
    if ((published || collect) && replication_checkpoint_feed_)
        replication_checkpoint_feed_->RecordCollection(*this, record, collect);
    coordinate_index_->RemoveCheckpointCount(coord, chunk.coordinate_node);
}

void ChunkStore::EnsureImageDirectoryPrepared(const std::filesystem::path& directory) {
    const std::string key = CanonicalPathKey(directory);
    {
        std::lock_guard lock(image_dir_cache_mutex_);
        if (image_dir_cache_.contains(key)) {
            return;
        }
    }
    if (!EnsureDirectoryPathExists(directory, /*durable_sync=*/true)) {
        SyncParentDirectory(directory);
    }
    std::lock_guard lock(image_dir_cache_mutex_);
    image_dir_cache_.insert(key);
}

bool ChunkStore::CheckpointChunk(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& chunk,
    bool* out_image_committed,
    std::unique_lock<RegularChunkMutex>* release,
    CheckpointFailureLog failure_log,
    IndexCheckpoint flush_indexes,
    std::optional<std::uint64_t> collect,
    ArchiveSyncs* shared) {
    const auto archive_required = [&] { return shared ? shared->archive : feed_slots_->ArchiveRequired(); };
    const auto sync_directory = [&](const std::filesystem::path& path) {
        if (shared) shared->directories.insert(path.string());
        else SyncDirectoryPath(path);
    };
    if (measure_io_phases_ && release != nullptr)
        stats_background_checkpoint_attempts_.fetch_add(1, std::memory_order_relaxed);
    const ScopedIoPhaseTimer timing(measure_io_phases_
        ? (release ? &stats_background_checkpoint_us_ : &stats_inline_checkpoint_us_) : nullptr);
    if (out_image_committed != nullptr) {
        *out_image_committed = false;
    }
    if (chunk->checkpoint_io) {
        throw std::logic_error("chunk files are owned by a running background checkpoint");
    }
    // Writes change a chunk's memory without measuring it; each checkpoint
    // measures it again for the cache byte limit.
    const auto previous_charge = chunk->cache_charge;
    RechargeCacheLocked(*chunk);
    struct RequestEvictionOnExit {
        ChunkStore& store;
        bool needed = false;
        ~RequestEvictionOnExit() {
            // Submit after releasing the checkpoint's publication locks. A
            // worker runs the same bounded pass as on a miss.
            if (needed) (void)store.EnqueueBackgroundEviction(/*defer_while_stopped=*/true);
        }
    } eviction{*this, chunk->cache_charge > previous_charge && CacheBytesOverLimit()};
    std::shared_lock maintenance_lock(backup_maintenance_mutex_, std::defer_lock);
    if (release == nullptr && !maintenance_lock.try_lock()) {
        chunk->checkpoint_due_armed = true;
        return false;
    }
    // A poisoned store may hold a rejected frame in a WAL that a pending
    // rollback intent still needs at the next start, or a frame of unknown
    // outcome that memory lacks; replacing that WAL with an image would make
    // the store unopenable or decide the outcome behind recovery's back.
    ThrowIfDurabilityPoisoned();
    // Runs can lead the image (or another chunk's WAL). Recovery compares
    // revisions before it trusts them. Flush before replacing the replay
    // base, so failure keeps the checkpoint eligible for retry.
    flush_indexes(*this);
    const ScopedDurabilitySync sync_scope(durability_sync_state_.get());
    const auto wal_path = ChunkWalPath(data_dir_, geometry_, chunk_coord);
    const NativeFilePath wal_name(wal_path);
    // WAL offsets may be reused after removal. Persist coverage before any
    // checkpoint publication can make this WAL generation obsolete.
    if (shared_durability_log_ && chunk->wal_header_written) {
        MakeWalBoundaryDurableLocked(chunk_coord, chunk, /*own_stream=*/false, wal_name);
        shared_durability_log_->Cover(chunk_coord);
    }
    // The image and the WAL change, in relaxed mode without a sync.
    chunk->wal_boundary_durable = false;
    if (!ChunkPopulated(geometry_, chunk->presence_bitmap, chunk->chunk_columns.get())) {
        // The retained producing boundary replaces the image as replay base.
        // Make the producing WAL durable before publishing that authority. With
        // `shared` that has happened.
        FlushWalBatch(chunk_coord, chunk, /*force_sync=*/shared == nullptr, /*allow_pool=*/true, WalFlushMode::kLive, &wal_name);
    }
    if (archive_required()) {
        // Nonempty checkpoints must not publish an image ahead of staged
        // history. The archive keeps each individual frame, including relaxed
        // group-commit frames that ordinary checkpoints absorb into the image.
        FlushWalBatch(chunk_coord, chunk, false, /*allow_pool=*/true, WalFlushMode::kLive, &wal_name);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEED_AFTER_WAL_FLUSH_ONCE");
    }
    SnapshotGenerationWriteGuard snapshot_write(this, chunk_coord);
    bool image_committed = false;
    const auto data_path = ChunkDataPath(data_dir_, geometry_, chunk_coord);

    // Serialize the entire publish step (image replace + WAL removal + unsynced
    // bookkeeping) against WalBarrier's drain, which sets the durability floor.
    // Without this a barrier could drain the tracked WAL, then this checkpoint
    // could remove that WAL and add an unsynced replacement image that the
    // in-flight barrier never syncs, silently dropping a write the barrier
    // promised durable. With it, the publication either completes before the
    // drain, which hands its unsynced artifacts to the barrier, or reads the
    // floor below and publishes strictly. Lock ordering is chunk->mutex
    // (already held) -> checkpoint_publish_mutex_; WalBarrier's drain takes
    // only checkpoint_publish_mutex_, so there is no cycle.
    NoteCheckpointPublishAttemptForTests();
    std::unique_lock<std::mutex> publish_lock(checkpoint_publish_mutex_, std::defer_lock);
    {
        const RequestStorageTimer request_wait(RequestStoragePhase::kCheckpointPublishWait);
        const ScopedIoPhaseTimer wait(measure_io_phases_ ? &stats_checkpoint_publish_wait_us_ : nullptr);
        publish_lock.lock();
    }
    const RequestStorageTimer publish(RequestStoragePhase::kCheckpointPublish);
    if (barrier_syncing_.load(std::memory_order_acquire)) {
        checkpoint_publishes_during_barrier_syncs_.fetch_add(1, std::memory_order_relaxed);
    }

    // While `release` is unlocked the chunk is marked checkpoint_io: ordinary
    // writes only append to memory and the batch, and every other path that
    // touches the chunk's files waits for the mark to clear. Retaking the
    // chunk lock gives up the publish lock first, keeping the lock order
    // chunk->mutex -> checkpoint_publish_mutex_.
    struct FilesRelease {
        ChunkStore& store;
        RegularChunk& chunk;
        std::unique_lock<RegularChunkMutex>* lock;
        std::unique_lock<std::mutex>& publish;
        bool active = false;
        void Retake() {
            if (!active || lock->owns_lock()) return;
            if (publish.owns_lock()) publish.unlock();
            lock->lock();
        }
        ~FilesRelease() {
            if (!active) return;
            Retake();
            chunk.checkpoint_io = false;
            store.checkpoint_io_cv_.notify_all();
        }
    } files{*this, *chunk, release, publish_lock};
    // The batch bytes and group-commit updates the image absorbs.
    std::size_t absorbed_batch_bytes = 0;
    std::size_t absorbed_flush_updates = 0;
    bool wal_removed_unlocked = false;
    bool shared_wal_removal_pending = false;

    try {
        const bool archive_enabled = archive_required();
        const auto archive_path = archive_enabled ? feed_slots_->PrepareArchive(chunk_coord, shared) : std::filesystem::path{};
        const bool chunk_populated = ChunkPopulated(geometry_, chunk->presence_bitmap, chunk->chunk_columns.get());
        // A follower never collects on its own: its empty chunks keep an
        // image until the primary's collection arrives through APPLY. One
        // whose tombstone is durable already only has its files left.
        const auto retained = !chunk_populated && RevisionsFromLog() && !collect
            ? coordinate_index_->EmptyBoundary(chunk_coord) : std::optional<ChunkIndexRecord>{};
        const bool collected = retained && retained->kind == ChunkIndexKind::kDeleted && retained->revision == chunk->version;
        // The checkpoint replaces the WAL, so in every mode where
        // acknowledgements promise durability (fsync-wal as well as
        // fsync-checkpoint) the image must be durable before the WAL is
        // removed; otherwise removing a durable WAL would silently downgrade
        // the contract to the strength of an unsynced image. A tombstone is
        // newer than either file, so then the order in which a crash loses
        // the removals does not matter. The next barrier syncs them.
        const bool strict = archive_enabled || (!collected && (durability_mode_ != DurabilityMode::kRelaxed ||
            barrier_durability_floor_.load(std::memory_order_acquire)));
        if (!chunk_populated && (!RevisionsFromLog() || collect || collected)) {
            if (chunk->version != 0U) {
                if (!shared && (!collected || archive_enabled) && std::filesystem::exists(wal_path)) SyncFilePath(wal_path);
                PublishCollectionLocked(chunk_coord, *chunk, collect);
                // The tombstone is durable; the image and WAL still hold the same empty state.
                CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_EMPTY_GC_AFTER_TOMBSTONE_ONCE");
            }
            // Empty-chunk garbage collection: a chunk with no present blocks
            // is observably identical to an absent chunk, so its storage
            // artifacts are reclaimed instead of writing an empty image. The
            // data image is removed before the WAL so a crash between the two
            // steps replays the (empty-state) WAL over an absent image.
            std::error_code remove_ec;
            std::filesystem::remove(data_path, remove_ec);
            if (remove_ec) {
                throw std::runtime_error(
                    "failed to remove empty chunk image: " + data_path.string() +
                    " (ec=" + std::to_string(remove_ec.value()) +
                    ", msg='" + remove_ec.message() + "')");
            }
            if (ConsumeFailpointEnv(
                    "CHUNKDB_FAILPOINT_EMPTY_GC_AFTER_IMAGE_REMOVE_ONCE")) {
                throw std::runtime_error(
                    "injected empty-chunk GC failure after image removal");
            }
            // In strict modes, make the image removal durable before
            // deleting the WAL that carries the empty state. A crash at
            // any later boundary then sees either the old image plus the
            // empty WAL, or no image plus the empty WAL. With `shared` the
            // tombstone is newer than both, so their order does not matter.
            if (strict) {
                sync_directory(data_path.parent_path());
                if (ConsumeFailpointEnv(
                        "CHUNKDB_FAILPOINT_EMPTY_GC_AFTER_IMAGE_DIR_SYNC_ONCE")) {
                    throw std::runtime_error(
                        "injected empty-chunk GC failure after image directory sync");
                }
            } else {
                NoteUnsyncedDir(data_path.parent_path());
            }
            image_committed = true;
            stats_empty_chunk_gcs_.fetch_add(1, std::memory_order_relaxed);
        } else {
            const auto image = SerializeChunkImage(
                geometry_,
                chunk_coord,
                chunk->payload,
                chunk->presence_bitmap,
                checkpoint_compression_,
                chunk->version,
                chunk->commit_time_ms,
                store_id_,
                &chunk->vars,
                chunk->chunk_columns.get());
            if (!chunk->coordinate_node && chunk->written) {
                chunk->coordinate_node = coordinate_index_->Find(chunk_coord);
                if (!chunk->coordinate_node) throw std::logic_error("written chunk is missing from the coordinate index");
            }
            auto* const coordinate = chunk->coordinate_node;
            std::optional<ChunkIndexRecord> count_record;
            if (coordinate && coordinate->NeedsCheckpointCount(chunk->version, chunk->present_blocks)) {
                count_record.emplace(ChunkIndexRecord{.kind = ChunkIndexKind::kLive, .coord = chunk_coord,
                    .revision = chunk->version, .commit_time_ms = chunk->commit_time_ms,
                    .schema_version = geometry_.chunk_schema().version,
                    .present_blocks = static_cast<std::uint32_t>(chunk->present_blocks)});
            }
            // A durable hint must have a durable image even in relaxed mode.
            const bool sync_image = strict || count_record.has_value();
            if (ConsumeFailpointEnv(
                    "CHUNKDB_FAILPOINT_CHECKPOINT_BEFORE_IMAGE_REPLACE_ONCE")) {
                throw std::runtime_error(
                    "injected checkpoint failure before image replacement");
            }
            // In relaxed mode no write needs the files before its
            // acknowledgement, so the image and WAL replacement, with their
            // syncs, run without the chunk lock. A feed archive keeps every
            // frame and is published under the lock.
            if (release != nullptr && durability_mode_ == DurabilityMode::kRelaxed && !archive_enabled) {
                absorbed_batch_bytes = chunk->wal_batch.size();
                absorbed_flush_updates = chunk->pending_wal_flush_updates;
                chunk->checkpoint_io_updates = chunk->pending_updates;
                chunk->checkpoint_io_wal_bytes = chunk->wal_bytes;
                CloseWalAppendStream(chunk);
                chunk->checkpoint_io = true;
                files.active = true;
                release->unlock();
            }
            if (sync_image) {
                EnsureImageDirectoryPrepared(data_path.parent_path());
            }
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CHECKPOINT_IMAGE_ENOSPC_ONCE")) {
                throw std::system_error(ENOSPC, std::generic_category(),
                    "injected ENOSPC while writing checkpoint image " + data_path.string());
            }
            AtomicWrite(data_path, image, sync_image, sync_image, &image_committed);
            if (checkpoint_compression_ == CheckpointCompression::kZrle) {
                stats_compressed_checkpoint_images_.fetch_add(1, std::memory_order_relaxed);
            }
            if (!sync_image) {
                NoteUnsyncedFile(data_path);
            }
            if (count_record) coordinate_index_->PublishCheckpointCount(*coordinate, *count_record);
        }

        if (ConsumeFailpointEnv(
                "CHUNKDB_FAILPOINT_CHECKPOINT_AFTER_IMAGE_REPLACE_ONCE")) {
            throw std::runtime_error(
                "injected checkpoint failure after image replacement");
        }
        PauseCheckpointBeforeWalRemovalForTests();
        ThrowIfDurabilityPoisoned();
        if (archive_enabled) CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEED_AFTER_IMAGE_PUBLISH_ONCE");
        if (!files.active) CloseWalAppendStream(chunk);
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CHECKPOINT_WAL_REMOVE_FAIL_ONCE")) {
            throw std::runtime_error(
                "injected checkpoint WAL removal failure: " + wal_path.string());
        }
        std::error_code ec;
        if (!archive_path.empty()) {
            ec = MovePathNoReplace(wal_path, archive_path);
            if (ec) {
                // A failed exclusive-rename fallback may have published the
                // archive without removing the live name. Do not continue
                // writing ambiguous duplicate segments.
                if (std::filesystem::exists(archive_path))
                    PoisonDurability("archive WAL rename failed after target publication: " + ec.message());
            }
        } else {
            std::filesystem::remove(wal_path, ec);
        }
        if (ec) {
            throw std::runtime_error(
                "failed to remove checkpointed WAL: " + wal_path.string() +
                " (ec=" + std::to_string(ec.value()) +
                ", msg='" + ec.message() + "')");
        }
        // A new shared append can reuse offset zero without syncing the
        // native directory. Fence on any failure until the unlink is durable,
        // including a failure to open the directory for sync.
        shared_wal_removal_pending = shared_durability_log_ != nullptr;
        // The WAL is gone even if a later step fails: the next append must
        // start a new WAL with its header (and sync its directory entry), and
        // the WAL size that schedules checkpoints starts again from zero.
        // Without the chunk lock that waits until it is retaken.
        if (files.active) {
            wal_removed_unlocked = true;
        } else {
            chunk->wal_header_written = false;
            chunk->wal_bytes = 0;
            if (feed_slots_) feed_slots_->prefix_index().Truncate(chunk_coord, 0U);
        }
        if (!archive_path.empty()) {
            if (shared) shared->archive_directory = true;
            else SyncDirectoryPath(archive_path.parent_path());
            sync_directory(wal_path.parent_path());
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEED_AFTER_WAL_RENAME_ONCE");
        }
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_EMPTY_GC_AFTER_WAL_REMOVE_ONCE")) {
            throw std::runtime_error(
                "injected empty-chunk GC failure after WAL removal");
        }
        // The image and the WAL share the chunk's large-chunk directory.
        if (strict) {
            sync_directory(data_path.parent_path());
            shared_wal_removal_pending = false;
        } else {
            NoteUnsyncedDir(data_path.parent_path());
        }

        if (!chunk_populated) {
            // Opportunistically drop the per-large-chunk directory once it is
            // empty. Losing the race against a concurrent create is fine: the
            // remove fails with directory-not-empty, or the creator retries
            // through the existing invalidate-and-recreate path.
            const auto parent = data_path.parent_path();
            std::error_code dir_ec;
            const bool dir_removed = std::filesystem::remove(parent, dir_ec);
            if (dir_ec && dir_ec != std::errc::directory_not_empty &&
                dir_ec != std::errc::no_such_file_or_directory) {
                LogMessage(
                    LogLevel::kWarn,
                    LogComponent::kStore,
                    "failed to remove empty chunk directory",
                    {
                        {"path", parent.string()},
                        {"ec", std::to_string(dir_ec.value())},
                        {"msg", dir_ec.message()},
                    });
            }
            if (dir_removed) {
                InvalidateWalParentDirectoryCache(parent);
                {
                    std::lock_guard lock(image_dir_cache_mutex_);
                    image_dir_cache_.erase(CanonicalPathKey(parent));
                }
                if (strict) {
                    sync_directory(data_dir_);
                } else {
                    NoteUnsyncedDir(data_dir_);
                }
            }
        }

        stats_checkpoints_.fetch_add(1, std::memory_order_relaxed);
        if (files.active) {
            // Writes made meanwhile stay pending, in memory and in the batch
            // behind the absorbed frames, for the next WAL.
            files.Retake();
            if (feed_slots_) feed_slots_->prefix_index().Truncate(chunk_coord, 0U);
            chunk->pending_updates -= chunk->checkpoint_io_updates;
            chunk->wal_bytes -= chunk->checkpoint_io_wal_bytes;
            chunk->pending_wal_flush_updates -= absorbed_flush_updates;
            chunk->wal_batch.erase(
                chunk->wal_batch.begin(), chunk->wal_batch.begin() + static_cast<std::ptrdiff_t>(absorbed_batch_bytes));
            chunk->checkpoint_due_armed = false;
            chunk->deferred_wal_compaction = false;
            chunk->wal_header_written = false;
        } else {
            chunk->pending_updates = 0;
            chunk->wal_bytes = 0;
            chunk->checkpoint_due_armed = false;
            chunk->deferred_wal_compaction = false;
            chunk->pending_wal_flush_updates = 0;
            chunk->wal_batch.clear();
            chunk->wal_header_written = false;
        }
        if (out_image_committed != nullptr) {
            *out_image_committed = image_committed;
        }
        snapshot_write.Finish();
        chunk->checkpoint_error = {};
        return true;
    } catch (const std::exception& e) {
        if (shared_wal_removal_pending) ScopedDurabilitySync::Fail();
        if (files.active) {
            files.Retake();
            if (wal_removed_unlocked) {
                chunk->wal_header_written = false;
                chunk->wal_bytes -= chunk->checkpoint_io_wal_bytes;
                if (feed_slots_) feed_slots_->prefix_index().Truncate(chunk_coord, 0U);
            }
        }
        if (out_image_committed != nullptr) {
            *out_image_committed = image_committed;
        }
        // Every checkpoint failure boundary leaves a reader-safe old/new
        // combination: the prior WAL remains until image publication is
        // complete, and a published image may coexist with that WAL. Close
        // this generation so readers can still use the old/new pair. An
        // unpublished temporary file can be rewritten in a later checkpoint,
        // while a failed sync of a live artifact has already fenced the store.
        snapshot_write.Finish();
        if (failure_log == CheckpointFailureLog::kCheckpoint) {
            try {
                LogMessage(
                    LogLevel::kError,
                    LogComponent::kRecovery,
                    "checkpoint failed",
                    {
                        {"chunk_x", std::to_string(chunk_coord.x)},
                        {"chunk_y", std::to_string(chunk_coord.y)},
                        {"image_committed", image_committed ? "true" : "false"},
                        {"error", e.what()},
                    });
            } catch (const std::bad_alloc&) {
                // Losing the log line must not replace the checkpoint failure.
            }
        }
        throw;
    }
}

}  // namespace chunkdb
