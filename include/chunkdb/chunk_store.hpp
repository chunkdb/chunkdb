#pragma once

#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <condition_variable>
#include <exception>
#include <filesystem>
#include <functional>
#include <fstream>
#include <initializer_list>
#include <memory>
#include <map>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <type_traits>
#include <list>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "chunkdb/byte_budget.hpp"
#include "chunkdb/checked_shared_mutex.hpp"
#include "chunkdb/chunk_vars.hpp"
#include "chunkdb/backup_gate.hpp"
#include "chunkdb/area_selector.hpp"
#include "chunkdb/detail/flat_chunk_registry.hpp"
#include "chunkdb/geometry.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/server_defaults.hpp"
#include "chunkdb/types.hpp"
#include "chunkdb/txn_block_row.hpp"
#include "chunkdb/wal_append_stream.hpp"

namespace chunkdb {

class NativeFilePath;
class WalPathBuffer;

class ChangeFeed;
class FeedWriteGuard;
struct FeedTestHook;
class SnapshotGenerationMapping;
class ChunkCoordinateIndex;
struct WriteMetadata;
struct CommitTxn;
struct TxnGroupTable;
struct TxnGroupEdit;
class TxnGroupJournal;
struct PreparedTableIndexes;
struct ChunkCoordinateNode;
struct ChunkIndexRecord;
struct ArchiveSyncs;
struct WriteEntry;
struct MaintenanceEntry;
struct TablePart;
struct ManagedCommit;
class ReplicationWrites;
struct VersionClockWaitTestHook;
class DurabilitySyncState;
class SharedDurabilityLog;
struct WalDurabilityTiming;

#if defined(__MINGW32__) && \
    (!defined(CHUNKDB_MINGW_SERIAL_CHUNK_LOCKS) || CHUNKDB_MINGW_SERIAL_CHUNK_LOCKS)
// MinGW winpthreads shared_mutex has shown unstable lock assertions under high contention
// in CI; fallback preserves correctness by serializing shared/exclusive access on Windows+MinGW.
inline constexpr bool kSerialChunkReaders = true;
inline constexpr const char* kChunkLockModeName = "serial-mutex";
#else
inline constexpr bool kSerialChunkReaders = false;
inline constexpr const char* kChunkLockModeName = "shared-mutex";
#endif

class RegularChunkMutex {
  public:
    void lock() { if (!try_lock()) (void)WaitForLock(false, {}, {}); }
    [[nodiscard]] bool lock(std::stop_token cancelled) {
        return WaitForLock(false, {}, cancelled);
    }
    [[nodiscard]] bool lock_until(std::chrono::steady_clock::time_point deadline, std::stop_token cancelled) {
        return WaitForLock(false, deadline, cancelled);
    }
    bool try_lock() {
        auto state = state_.load(std::memory_order_relaxed);
        while ((state & (kExclusive | kReaderMask)) == 0U) {
            if (state_.compare_exchange_weak(state, state | kExclusive,
                    std::memory_order_acquire, std::memory_order_relaxed)) return true;
        }
        return false;
    }
    void unlock() {
        if ((state_.fetch_sub(kExclusive, std::memory_order_release) & kWaiters) != 0U) WakeWaiters();
    }
    void lock_shared() { if (!try_lock_shared()) (void)WaitForLock(true, {}, {}); }
    [[nodiscard]] bool lock_shared(std::stop_token cancelled) {
        return WaitForLock(true, {}, cancelled);
    }
    [[nodiscard]] bool lock_shared_until(std::chrono::steady_clock::time_point deadline, std::stop_token cancelled) {
        return WaitForLock(true, deadline, cancelled);
    }
    bool try_lock_shared() {
        constexpr auto blocked = kExclusive | kWaitingWriter | (kSerialChunkReaders ? kReaderMask : 0U);
        auto state = state_.load(std::memory_order_relaxed);
        while ((state & blocked) == 0U && (state & kReaderMask) != kReaderMask) {
            if (state_.compare_exchange_weak(state, state + kReader,
                    std::memory_order_acquire, std::memory_order_relaxed)) return true;
        }
        return false;
    }
    void unlock_shared() {
        const auto previous = state_.fetch_sub(kReader, std::memory_order_release);
        if ((previous & kWaiters) != 0U) {
            const auto readers = previous & kReaderMask;
            if (readers == kReader || readers == kReaderMask) WakeWaiters();
        }
    }
  private:
    friend struct StatementChunkLockTestAccess;
    static constexpr std::size_t kExclusive = 1U;
    static constexpr std::size_t kWaitingWriter = 2U;
    static constexpr std::size_t kWaiters = 4U;
    static constexpr std::size_t kReader = 8U;
    static constexpr std::size_t kReaderMask = ~(kReader - 1U);

    // Wait registration and notification use mutex_. Lock ownership and
    // waiting-writer priority are updated together in state_. All updates
    // are RMWs so a lock acquire observes preceding releases of the payload.
    struct Waiter {
        explicit Waiter(RegularChunkMutex& mutex);
        Waiter(const Waiter&) = delete;
        Waiter& operator=(const Waiter&) = delete;
        ~Waiter();
        RegularChunkMutex& owner;
    };
    struct WriterWaiter {
        explicit WriterWaiter(RegularChunkMutex& mutex);
        WriterWaiter(const WriterWaiter&) = delete;
        WriterWaiter& operator=(const WriterWaiter&) = delete;
        ~WriterWaiter();
        RegularChunkMutex& owner;
    };
    bool WaitForLock(bool shared, std::optional<std::chrono::steady_clock::time_point> deadline,
        const std::stop_token& cancelled);
    void NotifyLocked() { if (waiters_ != 0U) changed_.notify_all(); }
    void WakeWaiters();

    std::atomic<std::size_t> state_{0U};
    std::mutex mutex_;
    std::condition_variable_any changed_;
    std::size_t writers_ = 0U, waiters_ = 0U;
};

[[nodiscard]] inline constexpr const char* ChunkLockModeName() noexcept {
    return kChunkLockModeName;
}

// kFsyncWal and kFsyncCheckpoint behave the same: every write syncs its WAL
// before it returns, and every checkpoint syncs its image before it removes
// a WAL. Both are kept for stored manifests and configurations.
enum class DurabilityMode {
    kRelaxed = 0,
    kFsyncWal = 1,
    kFsyncCheckpoint = 2,
};

enum class AccessMode {
    kReadWrite = 0,
    kReadOnly = 1,
};

enum class CheckpointCompression {
    kNone = 0,
    kZrle = 1,
};

enum class ConditionalMutationPausePoint {
    kNone = 0,
    // The frame is built; the statement has not reached its decision.
    kBeforeWalAppend,
    // The frame is in the WAL file, inside its snapshot-generation bracket.
    kAfterWalAppend,
    // The append failed; the WAL still holds what it wrote.
    kBeforeWalRollback,
};

enum class ReadOnlySnapshotArtifact {
    kImage,
    kWal,
    kIntent,
    // A failed snapshot-artifact observation, before the next retry.
    kUnstableObservation,
};

struct ReadOnlySnapshotPausePoint {
    std::size_t collection = 0;
    ReadOnlySnapshotArtifact artifact = ReadOnlySnapshotArtifact::kImage;
};

[[nodiscard]] CheckpointCompression ParseCheckpointCompression(std::string_view text);
[[nodiscard]] const char* CheckpointCompressionName(CheckpointCompression compression) noexcept;

[[nodiscard]] DurabilityMode ParseDurabilityMode(std::string_view text);
[[nodiscard]] const char* DurabilityModeName(DurabilityMode mode) noexcept;
[[nodiscard]] const char* AccessModeName(AccessMode mode) noexcept;

struct StoreCoordinateStats {
    std::uint64_t chunks = 0U;
    std::uint64_t present_blocks = 0U;
    std::uint64_t tombstones = 0U;
    std::uint64_t retained_deletion_floor = 0U;
};

struct WalDurabilityTimingStats {
    std::uint64_t sync_calls = 0U;
    std::uint64_t sync_ns = 0U;
    std::uint64_t shared_groups = 0U;
    std::uint64_t shared_writes = 0U;
    std::uint64_t shared_append_ns = 0U;
    std::uint64_t shared_queue_wait_ns = 0U;
    std::uint64_t shared_log_bytes = 0U;
    std::uint64_t shared_native_frame_bytes = 0U;
    std::uint64_t shared_rotations = 0U;
};

struct StoreRuntimeStats {
    std::uint64_t evictions = 0;
    std::uint64_t checkpoints = 0;
    std::uint64_t wal_batch_flushes = 0;
    std::uint64_t unique_loaded_chunks = 0;
    std::uint64_t open_wal_streams = 0;
    std::uint64_t eviction_snapshot_builds = 0;
    std::uint64_t eviction_probes = 0;
    std::uint64_t eviction_no_progress_cycles = 0;
    std::uint64_t eviction_forced_wal_flushes = 0;
    std::uint64_t eviction_forced_wal_flushes_with_data = 0;
    std::uint64_t eviction_forced_wal_flushes_empty_batch = 0;
    std::uint64_t eviction_recency_skips = 0;
    std::uint64_t empty_chunk_gcs = 0;
    std::uint64_t wal_barriers = 0;
    std::uint64_t wal_barrier_full_syncs = 0;
    std::uint64_t background_checkpoints = 0;
    std::uint64_t background_checkpoint_failures = 0;
    std::uint64_t background_queue_full_inline = 0;
    std::uint64_t background_queue_depth = 0;
    std::uint64_t compressed_checkpoint_images = 0;
    // Chunk states writes copied for open transaction snapshots, their bytes,
    // and the bytes of the states kept now (--txn-history-bytes).
    std::uint64_t txn_history_copies = 0;
    std::uint64_t txn_history_copied_bytes = 0;
    std::uint64_t txn_history_bytes = 0;
    // Durable writes of the version clock ceiling and their total time, and
    // each writer's time spent obtaining a ceiling, including failed attempts.
    std::uint64_t version_clock_extensions = 0;
    std::uint64_t version_clock_extension_us = 0;
    std::uint64_t version_clock_wait_us = 0;
    // Successful WAL batch syncs and the mutations they covered, including
    // one sync per shared-log group that includes an ordinary append.
    std::uint64_t wal_batch_syncs = 0;
    std::uint64_t wal_batch_synced_updates = 0;
    std::optional<WalDurabilityTimingStats> wal_durability_timing{};
    std::uint64_t inline_checkpoint_us = 0;
    std::uint64_t background_checkpoint_us = 0;
    std::uint64_t background_checkpoint_attempts = 0;
    std::uint64_t checkpoint_publish_wait_us = 0;
    std::uint64_t wal_batch_flush_us = 0;
    std::uint64_t wal_batch_append_us = 0;
};

// Random identity of a data directory, recorded in its manifest.
using StoreId = std::array<std::uint8_t, 16>;

struct TableLineage {
    StoreId parent_epoch{};
    std::uint64_t fork_revision = 0U;
    // The source cut identifies the backup but cannot resume a consumer.
    bool partial_restore = false;
    friend bool operator==(const TableLineage&, const TableLineage&) = default;
};

// Feature flags of a store and of each file it writes
// (docs/storage-format/feature-flags.md). A reader that does not know a bit of
//   incompat  - must not open the store,
//   ro_compat - may open it read-only and must not write,
//   compat    - may ignore it.
struct FeatureFlags {
    std::uint32_t incompat = 0;
    std::uint32_t ro_compat = 0;
    std::uint32_t compat = 0;
};

// Bits of StoreConfig::geometry_fields, one per GeometryConfig field.
enum GeometryField : std::uint32_t {
    kGeometryLargeChunkWidth = 1U << 0U,
    kGeometryLargeChunkHeight = 1U << 1U,
    kGeometryChunkWidth = 1U << 2U,
    kGeometryChunkHeight = 1U << 3U,
    kGeometryBlockBits = 1U << 4U,
    kGeometryDimensions = 1U << 5U,
    kGeometryLargeChunkDepth = 1U << 6U,
    kGeometryChunkDepth = 1U << 7U,
};
inline constexpr std::uint32_t kAllGeometryFields =
    kGeometryLargeChunkWidth | kGeometryLargeChunkHeight | kGeometryChunkWidth |
    kGeometryChunkHeight | kGeometryBlockBits | kGeometryDimensions |
    kGeometryLargeChunkDepth | kGeometryChunkDepth;

// Settings of a table, recorded in its manifest and changeable after
// creation (docs/storage-format/table-manifest.md).
// A table's durable definition. Runs bind to the id, column id and prefix.
struct TableIndexDefinition {
    std::string name{};
    std::uint32_t id = 0U;
    std::uint32_t column_id = 0U;
    std::uint32_t prefix = 0U;
    friend bool operator==(const TableIndexDefinition&, const TableIndexDefinition&) = default;
};
inline constexpr std::size_t kMaxTableIndexes = 16U;
inline constexpr std::uint32_t kMaxIndexKeyBytes = 256U;
class TableSecondaryIndexes;
struct ReadOnlySecondaryIndexes;
struct ReadOnlyIndexLookup;
struct TableIndexBuild;
class StatementMutex;
struct StoreManifest;

struct TableOptions {
    DurabilityMode durability_mode = DurabilityMode::kRelaxed;
    std::size_t checkpoint_update_interval = 256;
    std::size_t checkpoint_wal_bytes = 1024 * 1024;
    std::size_t wal_group_commit_updates = kDefaultWalGroupCommitUpdates;
    CheckpointCompression checkpoint_compression = CheckpointCompression::kNone;
    // The most bytes the values of a chunk's text and bytes columns may take,
    // as ChunkVars::encoded_size.
    std::size_t var_max_chunk_bytes = kDefaultVarMaxChunkBytes;
    // Absent limits inherit the catalog defaults when the table opens.
    std::optional<std::size_t> feed_buffer_bytes{};
    std::optional<std::size_t> slot_max_bytes{};
    // Id of the u64 block column whose time, in Unix ms, deletes a block
    // once it has passed (expiry); 0 for none.
    std::uint32_t expire_column = 0U;
    // The most bytes the table's files may take before its writes are
    // refused with DISK_FULL; absent for no limit.
    std::optional<std::size_t> max_disk_bytes{};
};

class StoreResources;
class ReplicationGenesis;
class MaintenancePool;
class MaintenanceTask;

class ChunkCacheFullError : public std::runtime_error {
  public:
    ChunkCacheFullError() : std::runtime_error("large-chunk cache capacity reached") {}
};

// A write refused before it changed anything because the disk is nearly full
// (--min-free-disk-bytes) or the table reached its max_disk_bytes option.
class DiskFullError : public std::runtime_error {
  public:
    DiskFullError(std::string reason, std::vector<std::pair<std::string, std::string>> keys, const std::string& message)
        : std::runtime_error(message), reason_(std::move(reason)), keys_(std::move(keys)) {}
    [[nodiscard]] const std::string& reason() const noexcept { return reason_; }
    [[nodiscard]] const std::vector<std::pair<std::string, std::string>>& keys() const noexcept { return keys_; }

  private:
    std::string reason_;
    std::vector<std::pair<std::string, std::string>> keys_;
};

// Byte limits the tables of one server share; zero turns a limit off.
struct ServerByteLimits {
    // Memory of the chunks in the cache, as measured when a chunk loads and
    // at each of its checkpoints; past it eviction runs as past
    // max_loaded_chunks.
    std::size_t cache_max_bytes = 0U;
    // Live change-feed buffers of every table, on top of each table's
    // feed_buffer_bytes.
    std::size_t feed_total_bytes = 0U;
    // Chunk states kept for open transactions in every table, on top of each
    // table's txn_history_bytes.
    std::size_t txn_history_total_bytes = 0U;
};
class ProcessLock;
class CommitOwnerContext;
class CommitOwnerDirectoryContext;
class CommitOwnerStoreAdmission;

// Default limit of the chunk states a store keeps for open transactions.
inline constexpr std::size_t kDefaultTxnHistoryBytes = 64ULL * 1024ULL * 1024ULL;

struct QueryLimits {
    std::size_t max_area_chunks = 4096U;
    std::size_t max_area_response_bytes = 64ULL * 1024ULL * 1024ULL;
    std::size_t txn_max_written_chunks = 1024U;
    std::size_t txn_max_read_chunks = 8192U;

    bool operator==(const QueryLimits&) const = default;
};

inline void RequireValidQueryLimits(const QueryLimits& limits) {
    if (limits.max_area_chunks == 0U) throw std::invalid_argument("max_area_chunks must be > 0");
    if (limits.max_area_response_bytes == 0U) throw std::invalid_argument("max_area_response_bytes must be > 0");
    if (limits.txn_max_written_chunks == 0U) throw std::invalid_argument("txn_max_written_chunks must be > 0");
    if (limits.txn_max_read_chunks == 0U) throw std::invalid_argument("txn_max_read_chunks must be > 0");
}

inline constexpr std::uint64_t kMinSharedDurabilitySegmentBytes = 1024U * 1024U;
inline constexpr std::uint64_t kDefaultSharedDurabilitySegmentBytes = 16U * 1024U * 1024U;
inline constexpr std::uint64_t kMaxSharedDurabilitySegmentBytes = 64U * 1024U * 1024U;

struct StoreConfig {
    // Geometry is fixed when a store is created and recorded in its manifest.
    // A new store is created with `geometry`. An existing store opens with the
    // recorded geometry, and every field named in `geometry_fields` must
    // match it or the store refuses to open.
    GeometryConfig geometry;
    std::uint32_t geometry_fields = kAllGeometryFields;
    // The columns of a new store; geometry.block_bits must then be their
    // FixedBitsPerBlock. Without it a new store has one column
    // bits(geometry.block_bits). An existing store opens with its recorded
    // columns, and a given schema must equal them.
    std::optional<TableSchema> schema = std::nullopt;
    std::filesystem::path data_dir;

    DurabilityMode durability_mode = DurabilityMode::kRelaxed;
    std::size_t checkpoint_update_interval = 256;
    std::size_t checkpoint_wal_bytes = 1024 * 1024;
    std::size_t wal_group_commit_updates = kDefaultWalGroupCommitUpdates;

    std::size_t max_loaded_chunks = kDefaultMaxLoadedChunks;
    std::size_t max_open_wal_streams = 1024;
    bool allow_multiple_processes = false;
    AccessMode access_mode = AccessMode::kReadWrite;

    // When true, checkpoint compaction and cache eviction use shared workers.
    bool background_maintenance = false;
    std::size_t background_checkpoint_queue_limit = 4096;
    std::size_t maintenance_workers = 8;

    // Optional compression for newly written checkpoint images. Off by
    // default; images written by older versions remain readable either way.
    CheckpointCompression checkpoint_compression = CheckpointCompression::kNone;

    // As TableOptions.
    std::size_t var_max_chunk_bytes = kDefaultVarMaxChunkBytes;

    // Cache and WAL-stream budgets shared with the other stores of this
    // process (the tables of one server). When null, the store gets budgets
    // of its own sized by max_loaded_chunks and max_open_wal_streams, which
    // are then ignored for a shared one.
    // The maintenance worker count also belongs to the shared resources.
    std::shared_ptr<StoreResources> resources = nullptr;
    // The byte limits of budgets of its own; ignored for shared resources.
    ServerByteLimits byte_limits{};
    // False when the caller already holds the writer lock of the data
    // directory this store belongs to (a table of a data directory).
    bool acquire_process_lock = true;
    // The durable lower bound for the first token an ordinary writer issues.
    // The catalog uses the directory version floor to prevent token reuse
    // when a table takes a name by CREATE, RESTORE TABLE, SWAP TABLES or RENAME TO.
    std::uint64_t initial_version_floor = 0;
    // The most bytes of chunk states the store keeps for open transactions
    // (docs/design/TRANSACTIONS_DESIGN.md); past it the oldest transactions are
    // unregistered.
    std::size_t txn_history_bytes = kDefaultTxnHistoryBytes;
    // Per durable change-feed slot, including archived base images.
    std::size_t slot_max_bytes = 1024ULL * 1024ULL * 1024ULL;
    std::chrono::milliseconds slot_sync_interval{100};
    // Every checkpoint seals its WAL into the feed archive, which keeps each
    // segment until the WAL archiver has staged it (docs/design/WAL_ARCHIVE.md).
    bool wal_archive = false;
    // The chunk-column domain, sharing the block schema's revision history.
    std::optional<TableSchema> chunk_schema = std::nullopt;
    QueryLimits query_limits{};
    // Opaque catalog admission; never a caller-supplied scope value.
    std::shared_ptr<const CommitOwnerContext> commit_owner_context{};
    // Borrowed during open when locking is delegated. A catalog passes its
    // exclusive writer lock to admit shared durability for an existing table.
    // Without it, a store opened with acquire_process_lock=false or
    // allow_multiple_processes takes a short exclusive lock to create a new
    // directory; when another holder has that lock, the store opens what the
    // holder has published, and refuses while its creation is unfinished, so a
    // caller that holds its own lock passes it here.
    const ProcessLock* bootstrap_process_lock = nullptr;
    // Honor even a default-valued interval as an override. Other values are
    // always explicit. Otherwise the worker chooses a default for the mode.
    bool slot_sync_interval_explicit = false;
    bool measure_wal_durability = false;
    // Move the first relaxed revision reservation to table open.
    bool prime_relaxed_clock = false;
    // Diagnostic wall time for checkpoint and batch I/O phases.
    bool measure_io_phases = false;
    // Server policy for relaxed checkpoints. Embedded callers inherit
    // background_maintenance unless they choose a policy explicitly.
    std::optional<bool> background_relaxed_checkpoints{};
    std::uint64_t shared_durability_segment_bytes = kDefaultSharedDurabilitySegmentBytes;
    // The table changes only by applying entries of the replication log.
    bool managed = false;
};

// Defaults for world-oriented reads; request admission uses QueryLimits.
inline constexpr std::size_t kMaxChunkRangeChunks = QueryLimits{}.max_area_chunks;
inline constexpr std::size_t kMaxChunkScanLimit = 1024;
inline constexpr std::size_t kMaxChunkBatchOps = 1024;
// Default byte budget; area admission uses QueryLimits and scan admission
// retains this bound independently.
inline constexpr std::size_t kMaxChunkRangeResponseBytes = QueryLimits{}.max_area_response_bytes;
// Legacy test-policy constants retained for source compatibility. Snapshot
// publications now close synchronously when the last active writer finishes.
inline constexpr std::uint64_t kDefaultSnapshotGenerationLingerMs = 50;
inline constexpr std::size_t kDefaultSnapshotGenerationLingerMaxBrackets = 512;

struct ChunkScanPage {
    std::vector<ChunkCoord> coords;
    bool has_more = false;
};

// One bounded expiry pass (ChunkStore::ExpireBlocks).
struct ExpiryPass {
    // Chunk identities the pass visited, populated or not.
    std::size_t chunks = 0U;
    // Blocks it deleted.
    std::size_t deleted = 0U;
    // Whether identities remain after `next`, the last one visited.
    bool more = false;
    ChunkCoord next{};
};

struct ChunkRangeEntry {
    ChunkCoord coord;
    // Packed, as GetChunkStateBytes returns them.
    std::vector<std::uint8_t> payload;
    std::vector<std::uint8_t> presence_bitmap;
    // The chunk version, as GetChunkVersion returns it.
    std::uint64_t version = 0;
    // The text and bytes values, when the read asked for them.
    ChunkVars vars{};
    std::uint64_t commit_time_ms = 0U;
    std::shared_ptr<const ChunkColumnState> chunk_columns{};
};

struct ChunkAreaPage {
    // Requested cells remain, whether populated or empty.
    bool has_more = false;
    // Last admitted cell when more remain; otherwise null.
    std::optional<ChunkCoord> after{};
};

// The final argument reports whether the selector has any following cell.
using ChunkAreaVisitor = std::function<bool(const ChunkCoord&, std::optional<ChunkRangeEntry>&&, bool)>;

// A populated chunk whose area entry cannot fit an otherwise empty page.
// `required` is the size of a reply holding only that entry, when measured.
class AreaEntryTooLargeError : public std::out_of_range {
  public:
    AreaEntryTooLargeError(const ChunkCoord& coord, std::uint8_t dims, std::size_t limit,
                           std::optional<std::size_t> required = {})
        : std::out_of_range(Message(coord, dims, limit, required)),
          coord_(coord), dims_(dims), limit_(limit), required_(required) {}
    [[nodiscard]] const ChunkCoord& coord() const noexcept { return coord_; }
    [[nodiscard]] std::uint8_t dims() const noexcept { return dims_; }
    [[nodiscard]] std::size_t limit() const noexcept { return limit_; }
    [[nodiscard]] std::optional<std::size_t> required() const noexcept { return required_; }

  private:
    static std::string Message(const ChunkCoord& coord, std::uint8_t dims, std::size_t limit,
                               std::optional<std::size_t> required) {
        std::string chunk = "[" + std::to_string(coord.x) + ", " + std::to_string(coord.y);
        if (dims == 3U) chunk += ", " + std::to_string(coord.z);
        chunk += "]";
        return "the area entry for chunk " + chunk +
            (required ? " needs " + std::to_string(*required) + " bytes and" : "") +
            " exceeds the " + std::to_string(limit) +
            "-byte response limit; read it with GET CHUNK or fewer COLUMNS, then continue AFTER it";
    }
    ChunkCoord coord_;
    std::uint8_t dims_;
    std::size_t limit_;
    std::optional<std::size_t> required_;
};

// A chunk's whole state: what GET CHUNK and SET CHUNK carry
// (docs/protocol/chunk-form.md).
struct ChunkState {
    std::uint64_t version = 0;
    std::vector<std::uint8_t> payload{};
    std::vector<std::uint8_t> presence_bitmap{};
    ChunkVars vars{};
    // A recovered artifact or successful mutation, rather than a read-only
    // cache entry. GET CHUNK can distinguish absence from a written tombstone.
    bool written = false;
    std::uint64_t commit_time_ms = 0U;
    std::shared_ptr<const ChunkColumnState> chunk_columns{};
    // Of a state that a commit will stamp: the DEFAULT COMMIT_TIME values that
    // no write gave since the block was created. One bitmap of the blocks for
    // each of ChunkLayout::commit_time_columns(), or empty for none.
    std::vector<std::uint8_t> unset_times{};
};

struct ChunkIdentityScanEntry {
    ChunkCoord coord{};
    std::uint64_t version = 0U;
    std::uint64_t commit_time_ms = 0U;
    // Present only for populated entries when the scan requests data.
    std::optional<ChunkState> data{};
};

struct ChunkIdentityScanPage {
    std::vector<ChunkIdentityScanEntry> entries;
    bool has_more = false;
    // A read-only process cannot establish the writer's completed frontier.
    std::optional<std::uint64_t> position;
    std::uint64_t retained_deletion_floor = 0U;
    // When more remain: the last identity the page visited, kept or not.
    std::optional<ChunkCoord> after;
};

// Which identities a scan keeps (SCAN CHUNKS WHERE). `keep` may change the
// state it is given and returns false to leave the identity out of the page.
struct ChunkScanFilter {
    // When set, decides each identity from its state, which it may change.
    std::function<bool(const ChunkCoord&, ChunkRangeEntry&)> keep;
    // Whether `keep` reads text and bytes values.
    bool needs_vars = false;
    // When set, only identities with an x from `x_range.first` to
    // `x_range.second` are visited, and of them only those `covers` accepts
    // reach `keep`; both are checked before the state is read.
    std::optional<std::pair<std::int64_t, std::int64_t>> x_range{};
    std::function<bool(const ChunkCoord&)> covers{};
};

class TombstoneHistoryLostError : public std::invalid_argument {
  public:
    TombstoneHistoryLostError(std::uint64_t floor, std::optional<std::uint64_t> position = {})
        : std::invalid_argument("requested revision is below the retained deletion floor"),
          floor_(floor), position_(position) {}
    [[nodiscard]] std::uint64_t retained_deletion_floor() const noexcept { return floor_; }
    [[nodiscard]] std::optional<std::uint64_t> position() const noexcept { return position_; }
  private:
    std::uint64_t floor_;
    std::optional<std::uint64_t> position_;
};

// A block and its producing chunk version, captured under one read boundary.
struct BlockReadMetadata {
    std::optional<std::uint64_t> version;
    std::optional<std::vector<ColumnValue>> values;
};

// SET (`set` true, `bits`) or UNSET.
struct ChunkBatchOp {
    bool set = false;
    std::int64_t x = 0;
    std::int64_t y = 0;
    std::string bits{};
};

// The block a computed write reads under its chunk's lock
// (ChunkStore::WriteBlockDecided).
struct BlockWriteView {
    // The block's values in schema order, or null when the block is absent.
    const std::vector<ColumnValue>* values = nullptr;
    // The chunk columns in chunk-schema order, when asked for.
    std::span<const ColumnValue> chunk_columns{};
    // The chunk's version.
    std::uint64_t version = 0;
    // The commit time the write takes when it changes the chunk.
    std::uint64_t commit_time_ms = 0;
    // Whether the chunk has a version a read reports; a never-written
    // chunk has none.
    bool written = false;
};

// Decides a computed write from the block as it is: false changes nothing;
// for a SET, it fills `values`. It refers to a callable that outlives the
// call it is passed to, and never allocates.
class BlockWriteDecision {
  public:
    template <class F>
        requires(!std::is_same_v<std::remove_cvref_t<F>, BlockWriteDecision> &&
                 std::is_invocable_r_v<bool, F&, const BlockWriteView&, std::vector<ColumnAssignment>&>)
    BlockWriteDecision(F&& decide) noexcept  // NOLINT(google-explicit-constructor)
        : object_(static_cast<const void*>(std::addressof(decide))),
          call_([](const void* object, const BlockWriteView& block, std::vector<ColumnAssignment>& values) {
              return static_cast<bool>(
                  (*static_cast<std::remove_reference_t<F>*>(const_cast<void*>(object)))(block, values));
          }) {}
    bool operator()(const BlockWriteView& block, std::vector<ColumnAssignment>& values) const {
        return call_(object_, block, values);
    }

  private:
    const void* object_;
    bool (*call_)(const void*, const BlockWriteView&, std::vector<ColumnAssignment>&);
};

struct ChunkMutationResult {
    bool ok = false;
    // On success: the chunk version after the mutation.
    // On version mismatch: the current chunk version.
    std::uint64_t version = 0;
};

// The IF <expr> of SET BLOCK or DELETE BLOCK is false or unknown: nothing
// changed. `current` is the chunk's version (CONDITION_FAILED current=).
class ConditionFailedError : public std::runtime_error {
  public:
    explicit ConditionFailedError(std::uint64_t current)
        : std::runtime_error("the condition does not hold; nothing changed"), current_(current) {}
    [[nodiscard]] std::uint64_t current() const noexcept { return current_; }
  private:
    std::uint64_t current_;
};

// A write failed after a point where it may already be applied, for
// example its WAL bytes could not be removed after a failed append. The
// store is fail-closed until restart; the caller must treat the outcome as
// unknown (any other write error means "not applied").
class WriteOutcomeUnknownError : public std::runtime_error {
  public:
    enum class Stage {
        kPublication, kWalAppendRepair, kTransactionCommitSync,
        kSlotRecords, kFeatureActivation, kBarrierSync, kIndexManifest, kTablePromotion, kReplicationQuorum
    };
    explicit WriteOutcomeUnknownError(std::string message, Stage stage = Stage::kPublication, bool restart_required = false)
        : std::runtime_error(std::move(message)), stage_(stage), restart_required_(restart_required) {}
    WriteOutcomeUnknownError(const WriteOutcomeUnknownError& error, std::shared_ptr<const std::string> table) noexcept
        : std::runtime_error(error), stage_(error.stage_), restart_required_(error.restart_required_), table_(std::move(table)) {}
    // Whether only a writer restart settles the outcome. RECOVER TABLE is
    // enough otherwise.
    [[nodiscard]] bool restart_required() const noexcept { return restart_required_; }
    [[nodiscard]] std::string_view table() const noexcept { return table_ ? std::string_view(*table_) : std::string_view{}; }
    [[nodiscard]] std::string_view stage() const noexcept {
        switch (stage_) {
            case Stage::kWalAppendRepair: return "wal_append_repair";
            case Stage::kTransactionCommitSync: return "transaction_commit_sync";
            case Stage::kSlotRecords: return "slot_records";
            case Stage::kFeatureActivation: return "feature_activation";
            case Stage::kBarrierSync: return "barrier_sync";
            case Stage::kIndexManifest: return "index_manifest";
            case Stage::kTablePromotion: return "table_promotion";
            case Stage::kReplicationQuorum: return "replication_quorum";
            case Stage::kPublication: return "write_publication";
        }
        return "write_publication";
    }
  private:
    friend class ChunkStore;
    Stage stage_;
    bool restart_required_;
    // Copies of a prepared outcome error after publication must never allocate.
    std::shared_ptr<const std::string> table_{};
};

class SecondaryIndexRecoveryRequiredError : public std::runtime_error {
  public:
    SecondaryIndexRecoveryRequiredError()
        : std::runtime_error("secondary index needs recovery; use RECOVER TABLE or reopen the store") {}
};

// Transactions (docs/design/TRANSACTIONS_DESIGN.md).

// Default transaction admission limits; historical codecs use record extents.
inline constexpr std::size_t kMaxTxnWrittenChunks = QueryLimits{}.txn_max_written_chunks;
inline constexpr std::size_t kMaxTxnReadChunks = QueryLimits{}.txn_max_read_chunks;

// Why a transaction ended without writing anything.
enum class TxnConflictReason {
    // A chunk it read or wrote changed after its snapshot.
    kChunkChanged,
    // It was open longer than its duration limit.
    kDuration,
    // The store's kept states reached their byte limit.
    kHistoryLimit,
    // The table was altered or dropped after the snapshot.
    kTableChanged,
    // A table could not be included in a completed directory cut.
    kSnapshotBusy,
    // The range of the transaction went to another group.
    kRangeMoved,
    // The range of the transaction is being handed over.
    kRangeFrozen,
};

[[nodiscard]] const char* TxnConflictReasonName(TxnConflictReason reason) noexcept;

// The transaction ended without changing anything; running it again may
// succeed.
class TransactionConflictError : public std::runtime_error {
  public:
    TransactionConflictError(TxnConflictReason reason, const std::string& message)
        : std::runtime_error(message), reason_(reason) {}

    [[nodiscard]] TxnConflictReason reason() const noexcept { return reason_; }

  private:
    TxnConflictReason reason_;
};

class TxnHistory;
class TxnBlockDeltas;
class TxnBlockMemoryResource;
class CommandEngine;
struct TxnKeep;

// A transaction's snapshot of one store: reads through it see the store as
// of version(), the last version the store had issued when it was taken.
// It stays registered until the transaction commits, ends, or is
// unregistered by a limit; destroying it ends it.
class TxnSnapshot {
  public:
    TxnSnapshot(const TxnSnapshot&) = delete;
    TxnSnapshot& operator=(const TxnSnapshot&) = delete;
    ~TxnSnapshot();

    [[nodiscard]] std::uint64_t version() const noexcept { return version_; }

  private:
    friend class TxnHistory;
    friend class ChunkStore;

    TxnSnapshot() = default;

    std::shared_ptr<TxnHistory> history_;
    std::uint64_t version_ = 0;
    // When the snapshot's duration ends; set once at registration.
    std::chrono::steady_clock::time_point deadline_{};
    // Guarded by the history's lock.
    bool registered_ = false;
    // Set when a limit unregistered the snapshot.
    std::optional<TxnConflictReason> end_reason_;
    std::multimap<std::uint64_t, TxnSnapshot*>::iterator by_version_{};
    std::multimap<std::chrono::steady_clock::time_point, TxnSnapshot*>::iterator by_deadline_{};
};

// A chunk a transaction writes and its new state; state.version is not
// used.
struct TxnChunkWrite {
    ChunkCoord coord{};
    ChunkState state{};
};

class ChunkStore;

// Read dependencies on another leased store at the same directory cut.
struct TxnTableReads {
    ChunkStore* store = nullptr;
    // Null only for a standalone statement, which reads under its locks.
    TxnSnapshot* snapshot = nullptr;
    std::vector<ChunkCoord> coords{};
    const TxnBlockDeltas* deltas = nullptr;
};

// A transaction's area read: its private copy of a chunk in place of the
// snapshot's (null when it has none), and the chunks the read covered,
// populated or not.
struct TxnAreaRead {
    std::function<const ChunkState*(const ChunkCoord&)> overlay{};
    std::vector<ChunkCoord>* covered = nullptr;
};

// Test pause points of transactions.
enum class TxnPausePoint {
    kNone = 0,
    // A snapshot registration has read its version and is about to publish
    // it, under the history lock.
    kRegisterBeforePublish,
    // A plain write took its version and found an open transaction, under
    // its chunk's lock.
    kWriteAfterOpenCount,
    // A plain write that keeps a state published its chunk's coordinate index
    // membership and not yet the kept state, under its chunk's lock.
    kWriteAfterMembership,
    // The transaction released its chunk locks, before publishing any
    // uncertain outcome and completing its post-commit bookkeeping.
    kBeforePostCommitOutcome,
    // The transaction ended its producer bound after its outcome was settled,
    // before it removes its intent and runs its inline checkpoints.
    kBeforePostCommitCheckpoints,
    kCount,
};

// Test pause points of eviction and of the no-cache read, for one chunk.
enum class CachePausePoint {
    // An eviction flushed and checkpointed the chunk and holds no lock,
    // before it takes the large-chunk lock to remove it.
    kEvictionBeforeRemoval = 0,
    // A no-cache read found the chunk outside the cache, before it reads
    // the eviction counter.
    kNoCacheReadBeforeDisk,
    // A no-cache read read the chunk's image, before it reads its WAL.
    kNoCacheReadBeforeWal,
    // A container's credit is reserved, before its allocation/publication.
    kLargeChunkAfterReservation,
    // Failed-load retirement is published, before the last local owner leaves.
    kLargeChunkAfterRetirement,
    // CHECK TABLE took the eviction count for a chunk outside the cache,
    // before it reads the chunk's files.
    kCheckTableBeforeRead,
    // CHECK TABLE read those files, before it looks for a race.
    kCheckTableAfterRead,
    // A writable cache miss owns the container and is about to read files.
    kColdChunkBeforeLoad,
    kCount,
};

#ifdef CHUNKDB_FAILPOINTS
enum class CacheLockTestPoint { kBeforeWait, kBeforeWake, kPointReadContainerBusy };
using CacheLockTestHook = std::function<void(CacheLockTestPoint)>;
#endif

class ChunkStore {
  public:
    explicit ChunkStore(StoreConfig config);
    ~ChunkStore();

    ChunkStore(const ChunkStore&) = delete;
    ChunkStore& operator=(const ChunkStore&) = delete;

    [[nodiscard]] const Geometry& geometry() const noexcept { return geometry_; }
    [[nodiscard]] const QueryLimits& query_limits() const noexcept { return query_limits_; }
    [[nodiscard]] const std::shared_ptr<StoreResources>& resources() const noexcept {
        return resources_;
    }
    [[nodiscard]] const StoreId& store_id() const noexcept { return store_id_; }
    [[nodiscard]] const std::optional<TableLineage>& lineage() const noexcept { return lineage_; }
    // A follower table changes only through APPLY (docs/design/REPLICATION_APPLY.md).
    [[nodiscard]] bool follower() const noexcept { return follower_base_.has_value(); }
    // The chunk version clients see and conditional writes compare. A written
    // chunk last changed before this table took its name by SWAP TABLES,
    // RENAME TO or RESTORE TABLE shows the name floor recorded then: every
    // version a table that held the name issued is below it, and this table's
    // writes are above it, so a version read under the name before never
    // matches. Stored revisions, which positions use, keep their values.
    // Followers have no effective name floor and report primary revisions.
    [[nodiscard]] std::uint64_t ReportedVersion(std::uint64_t stored) const noexcept {
        return stored < name_floor_ && stored != 0U ? name_floor_ : stored;
    }
    [[nodiscard]] std::uint64_t name_floor() const noexcept { return name_floor_; }
    // The range of a part of a sharded table, or null for any other table.
    [[nodiscard]] const TablePart* part() const noexcept { return part_.get(); }
    [[nodiscard]] const FeatureFlags& features() const noexcept { return features_; }
    [[nodiscard]] const std::filesystem::path& data_dir() const noexcept { return data_dir_; }
    [[nodiscard]] DurabilityMode durability_mode() const noexcept { return durability_mode_; }
    [[nodiscard]] AccessMode access_mode() const noexcept { return access_mode_; }
    [[nodiscard]] CheckpointCompression checkpoint_compression() const noexcept {
        return checkpoint_compression_;
    }
    [[nodiscard]] std::size_t var_max_chunk_bytes() const noexcept { return var_max_chunk_bytes_; }

    [[nodiscard]] bool BlockExists(std::int64_t block_x, std::int64_t block_y);
    [[nodiscard]] std::string GetBlockBits(std::int64_t block_x, std::int64_t block_y);
    // The block's bits, or std::nullopt when it is unset; one read of the
    // chunk, so presence and bits always agree.
    [[nodiscard]] std::optional<std::string> ReadBlockBits(
        std::int64_t block_x,
        std::int64_t block_y);
    void SetBlockBits(std::int64_t block_x, std::int64_t block_y, std::string_view bits);
    // Removes the block with all its values.
    void UnsetBlock(std::int64_t block_x, std::int64_t block_y);
    // UnsetBlock that, given `expected_version`, changes nothing and returns
    // the current version when the chunk's version differs; otherwise the
    // chunk version after the write.
    [[nodiscard]] ChunkMutationResult UnsetBlock(
        std::int64_t block_x,
        std::int64_t block_y,
        std::optional<std::uint64_t> expected_version);
    // Writes the given columns of a block (docs/design/COLUMNS_DESIGN.md). A new
    // block takes, for each column not given, its DEFAULT, NULL for a NULL
    // column, or zero; it is refused while a REQUIRED column is missing.
    // Throws std::invalid_argument for an unknown or repeated column and for
    // a value that does not fit its column; nothing changes then.
    void SetBlock(std::int64_t block_x, std::int64_t block_y, const std::vector<ColumnAssignment>& values);
    // SetBlock with `expected_version` as for UnsetBlock above.
    [[nodiscard]] ChunkMutationResult SetBlock(
        std::int64_t block_x,
        std::int64_t block_y,
        const std::vector<ColumnAssignment>& values,
        std::optional<std::uint64_t> expected_version);
    // One value per column of geometry().layout().schema(), in its order, or
    // std::nullopt when the block is absent.
    [[nodiscard]] std::optional<std::vector<ColumnValue>> GetBlock(std::int64_t block_x, std::int64_t block_y);
    [[nodiscard]] BlockReadMetadata GetBlockWithVersion(std::int64_t block_x, std::int64_t block_y);
    // Three-axis counterparts require a three-dimensional table, including z = 0.
    [[nodiscard]] bool BlockExists3D(std::int64_t x, std::int64_t y, std::int64_t z);
    [[nodiscard]] std::string GetBlockBits3D(std::int64_t x, std::int64_t y, std::int64_t z);
    [[nodiscard]] std::optional<std::string> ReadBlockBits3D(std::int64_t x, std::int64_t y, std::int64_t z);
    void SetBlockBits3D(std::int64_t x, std::int64_t y, std::int64_t z, std::string_view bits);
    void UnsetBlock3D(std::int64_t x, std::int64_t y, std::int64_t z);
    [[nodiscard]] ChunkMutationResult UnsetBlock3D(std::int64_t x, std::int64_t y, std::int64_t z,
        std::optional<std::uint64_t> expected_version);
    void SetBlock3D(std::int64_t x, std::int64_t y, std::int64_t z, const std::vector<ColumnAssignment>& values);
    [[nodiscard]] ChunkMutationResult SetBlock3D(std::int64_t x, std::int64_t y, std::int64_t z,
        const std::vector<ColumnAssignment>& values, std::optional<std::uint64_t> expected_version);
    [[nodiscard]] std::optional<std::vector<ColumnValue>> GetBlock3D(std::int64_t x, std::int64_t y, std::int64_t z);
    // SET BLOCK (`remove` false) or DELETE BLOCK whose condition or values
    // read the block (docs/design/EXPRESSIONS_DESIGN.md): `decide` runs
    // under the chunk's lock, so no write comes between the read and the
    // write. When it returns false nothing changes, and the result is not ok
    // with the current version; otherwise as SetBlock and UnsetBlock. `z` is
    // used by a three-dimensional table. `decide` sees the block columns at
    // `block_slots` (schema indexes; the others are NULL), and the chunk
    // columns when `read_chunk_columns`. What `decide` throws changes nothing.
    [[nodiscard]] ChunkMutationResult WriteBlockDecided(std::int64_t x, std::int64_t y, std::int64_t z, bool remove,
        std::span<const std::size_t> block_slots, bool read_chunk_columns, BlockWriteDecision decide);
    // The chunk columns `state` holds (the defaults when null), in chunk-schema
    // order; NULL for a column without a value.
    [[nodiscard]] std::vector<ColumnValue> ChunkColumnValues(const ChunkColumnState* state) const;
    // The values at `slots` (schema indexes; the others are NULL) of the
    // block a SET BLOCK of `values` leaves, as a later read decodes them:
    // given columns take their values, the others keep `before` or, for an
    // absent block (`before` null), take what a new block takes. DEFAULT
    // COMMIT_TIME columns take `commit_time_ms` as the write stamps them; in
    // a table with one, `before` holds the values of the given columns too.
    // Throws for a value the column does not hold, as the write would.
    [[nodiscard]] std::vector<ColumnValue> BlockAfterSet(const std::vector<ColumnValue>* before,
        const std::vector<ColumnAssignment>& values, std::span<const std::size_t> slots,
        std::uint64_t commit_time_ms) const;
    [[nodiscard]] BlockReadMetadata GetBlockWithVersion3D(std::int64_t x, std::int64_t y, std::int64_t z);
    // The first stored value of column `column_id` that `type` does not
    // hold, or with `refuse_null` the first NULL, as "block (x, y) holds
    // <value>" ("block (x, y, z) ..." in a 3D table; an axis past int64 as
    // [chunk, local]), or std::nullopt when every one fits. Reads every
    // populated chunk (TableCatalog::NarrowColumn, TableCatalog::DropColumnNull).
    [[nodiscard]] std::optional<std::string> FindValueNotFitting(
        std::uint32_t column_id, const ColumnType& type, bool refuse_null = false);
    // The first present block the ADD CHECK in progress refuses, described
    // as BlockChecks::FindPendingFailure does, or std::nullopt when none
    // does. Reads every populated chunk (TableCatalog::AddCheck).
    // With `pending`, that one's added check on this table's blocks.
    [[nodiscard]] std::optional<std::string> FindCheckFailure(const Geometry* pending = nullptr);
    // Whether memory, images or WALs contain any present block. Callers that
    // use the answer to change a schema must exclude concurrent writers.
    [[nodiscard]] bool HasPresentBlocks();

    [[nodiscard]] bool ChunkExists(std::int64_t chunk_x, std::int64_t chunk_y);
    void SetChunkBits(std::int64_t chunk_x, std::int64_t chunk_y, std::string_view bits);
    [[nodiscard]] std::string GetChunkBits(std::int64_t chunk_x, std::int64_t chunk_y);
    [[nodiscard]] std::vector<std::uint8_t> GetChunkPayloadBytes(std::int64_t chunk_x, std::int64_t chunk_y);
    void SetChunkStateBits(
        std::int64_t chunk_x,
        std::int64_t chunk_y,
        std::string_view payload_bits,
        std::string_view presence_bits);
    [[nodiscard]] std::string GetChunkStateBits(std::int64_t chunk_x, std::int64_t chunk_y);
    [[nodiscard]] std::vector<std::uint8_t> GetChunkStateBytes(std::int64_t chunk_x, std::int64_t chunk_y);
    // Packed-byte counterparts of SetChunkBits / SetChunkStateBits. The
    // payload must be exactly ChunkPayloadBytes() long and the presence bitmap
    // exactly ChunkPresenceBitmapBytes() long (the layout CHUNKGET STATE returns);
    // padding bits past the used range are ignored and stored as zero.
    // Both return the chunk version after the write (the current one when
    // nothing changed).
    std::uint64_t SetChunkPayloadBytes(
        std::int64_t chunk_x,
        std::int64_t chunk_y,
        const std::vector<std::uint8_t>& payload);
    std::uint64_t SetChunkStateBytes(
        std::int64_t chunk_x,
        std::int64_t chunk_y,
        const std::vector<std::uint8_t>& payload,
        const std::vector<std::uint8_t>& presence_bitmap);


    // World-oriented reads. Populated-ness of each chunk is evaluated
    // atomically per chunk at read time. Absent chunks probed by these reads
    // are not inserted into the cache, with one bounded exception: after
    // kNoCacheReadAttempts contended attempts on one chunk, the read falls
    // back to the authoritative cache path, which loads (and caches) that
    // chunk to preserve read-your-writes consistency.
    [[nodiscard]] ChunkScanPage ScanPopulatedChunks(
        bool has_cursor,
        ChunkCoord cursor,
        std::size_t limit);
    // With `filter`, every candidate visited counts toward `limit`, including
    // those it rejects before reading their state. With `area`, only identities
    // inside it are visited, still in ascending x, y, z order.
    [[nodiscard]] ChunkIdentityScanPage ScanChunkIdentities(
        bool has_cursor, ChunkCoord cursor, std::size_t limit,
        std::optional<std::uint64_t> since = {}, bool with_data = false,
        const ChunkScanFilter* filter = nullptr, const ChunkAreaSelector* area = nullptr);
    // ScanChunkIdentities as of a snapshot: the chunks populated at the
    // snapshot, with their state and version then, also those a later write
    // emptied; `position` is the snapshot's revision. It first waits for the
    // writes the snapshot includes, so the coordinate index lists their
    // chunks: past the snapshot's duration it throws TransactionConflictError,
    // and a stopped statement ends the wait. Throws std::invalid_argument for
    // another store's snapshot, and as the snapshot reads do.
    [[nodiscard]] ChunkIdentityScanPage ScanChunkIdentitiesAt(const TxnSnapshot& snapshot,
        bool has_cursor, ChunkCoord cursor, std::size_t limit, bool with_data = false,
        const ChunkScanFilter* filter = nullptr, const ChunkAreaSelector* area = nullptr);
    // Expiry (docs/reference/tables/expiry.md): visits at most `max_chunks`
    // chunk identities after `cursor` in coordinate order and deletes their
    // present blocks whose u64 column `column_id` holds a time t with
    // 0 < t <= now_ms. Each chunk with such blocks is one ordinary commit of
    // the current write user, decided under its chunk lock; other chunks
    // are read without entering the cache. When supplied, deleted_total
    // counts each successful chunk even if a later chunk fails. Follower
    // stores receive these deletes through APPLY.
    [[nodiscard]] ExpiryPass ExpireBlocks(std::uint32_t column_id, bool has_cursor, ChunkCoord cursor,
        std::size_t max_chunks, std::uint64_t now_ms, std::atomic<std::uint64_t>* deleted_total = nullptr);
#ifdef CHUNKDB_FAILPOINTS
    // Runs between a chunk's read without the cache and its chunk lock.
    static void SetExpiryDecideHookForTests(void (*hook)()) noexcept;
#endif
    // With `with_vars`, each entry carries its text and bytes values, and
    // they count toward the response-byte limit.
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRange(
        std::int64_t chunk_x0,
        std::int64_t chunk_y0,
        std::int64_t chunk_x1,
        std::int64_t chunk_y1,
        bool with_vars = false);
    // Radius-oriented world read: returns the populated chunks whose chunk
    // coordinate lies within Euclidean distance `radius_chunks` of the
    // center, ordered by ascending cx then cy. Bounded by the same chunk
    // count and response-byte limits as ReadChunkRange.
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRadius(
        std::int64_t center_x,
        std::int64_t center_y,
        std::int64_t radius_chunks,
        bool with_vars = false);

    // Visits requested cells, including empty cells; the caller owns encoding.
    // `after` can lie outside the selector: the page starts at the next cell.
    // A false result leaves that cell beyond the returned continuation cursor;
    // for the page's first visited cell it throws AreaEntryTooLargeError when
    // that cell is populated, and std::out_of_range when it is empty.
    // txn_read.covered records observed candidates; publish it only after a
    // complete successful reply, including when the last candidate was refused.
    // With may_match, still visit every requested cell but read state only
    // for coordinates the caller's index plan kept.
    [[nodiscard]] ChunkAreaPage VisitChunkArea(
        const ChunkAreaSelector& selector, std::optional<ChunkCoord> after, std::size_t limit,
        const ChunkAreaVisitor& visitor, bool with_vars = true,
        const TxnSnapshot* snapshot = nullptr, const TxnAreaRead& txn_read = {},
        const std::function<bool(const ChunkCoord&)>& may_match = {});

    // Explicit three-axis area reads require a three-dimensional table,
    // including when every z coordinate is zero.
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRange3D(
        std::int64_t x0, std::int64_t y0, std::int64_t z0,
        std::int64_t x1, std::int64_t y1, std::int64_t z1, bool with_vars = false);
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRadius3D(
        std::int64_t cx, std::int64_t cy, std::int64_t cz,
        std::int64_t radius_chunks, bool with_vars = false);
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRange3DAt(
        const TxnSnapshot& snapshot,
        std::int64_t x0, std::int64_t y0, std::int64_t z0,
        std::int64_t x1, std::int64_t y1, std::int64_t z1,
        bool with_vars = false, const TxnAreaRead& txn_read = {});
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRadius3DAt(
        const TxnSnapshot& snapshot,
        std::int64_t cx, std::int64_t cy, std::int64_t cz,
        std::int64_t radius_chunks, bool with_vars = false, const TxnAreaRead& txn_read = {});

    // The chunk's state and conditional-write version read under one lock.
    // A retained empty chunk has an empty presence bitmap and keeps a version.
    [[nodiscard]] ChunkState ReadChunkState(std::int64_t chunk_x, std::int64_t chunk_y);
    [[nodiscard]] ChunkState ReadChunkState(const ChunkCoord& chunk_coord);
    // Replaces the chunk's payload, presence and text and bytes values as
    // one mutation; `state.version` is not used. Throws std::invalid_argument
    // when a size does not match the table, a value is not one of a present
    // block of a text or bytes column, or a value does not fit; nothing
    // changes then. With `expected_version` as SetBlock.
    [[nodiscard]] ChunkMutationResult WriteChunkState(
        std::int64_t chunk_x,
        std::int64_t chunk_y,
        ChunkState state,
        std::optional<std::uint64_t> expected_version);
    [[nodiscard]] ChunkMutationResult WriteChunkState(
        const ChunkCoord& chunk_coord, ChunkState state,
        std::optional<std::uint64_t> expected_version, bool if_absent = false);
    // The callback edits an isolated copy under the chunk's exclusive lock.
    // It must not reenter this store, and is not called after a failed condition.
    [[nodiscard]] ChunkMutationResult TransformChunkState(
        const ChunkCoord& chunk_coord, std::optional<std::uint64_t> expected_version,
        bool if_absent, const std::function<void(ChunkState&)>& transform);
    // Edit an isolated chunk as above, using the ordinary WAL path without IF.
    [[nodiscard]] ChunkMutationResult EditChunkBlocks(
        const ChunkCoord& chunk_coord, std::optional<std::uint64_t> expected_version,
        bool if_absent, const std::function<void(ChunkState&)>& edit);

    // Returns the conditional-write version, or zero for a chunk without a
    // producing commit. ScanChunkIdentities exposes stored revisions.
    [[nodiscard]] std::uint64_t GetChunkVersion(std::int64_t chunk_x, std::int64_t chunk_y);
    // Completed commit frontier, including terminal reservation gaps. A
    // read-only process cannot establish the writer's frontier and returns null.
    [[nodiscard]] std::optional<std::uint64_t> CompletedRevision() const;
    // Populated chunks, metadata-only chunks included.
    [[nodiscard]] std::uint64_t PopulatedChunkCount();
    [[nodiscard]] StoreCoordinateStats CoordinateStats();
    [[nodiscard]] std::optional<std::uint64_t> SampledPresentBlocks() const noexcept;
    [[nodiscard]] std::uint64_t RetainedTombstoneCount();
    [[nodiscard]] std::uint64_t RetainedDeletionFloor();
    [[nodiscard]] bool HasWrittenChunkIdentities() const;
    // Damage chunkdb_verify finds in a chunk's files: its code, the file
    // relative to the table directory, and what is wrong.
    struct ChunkFileDamage {
        std::string code;
        std::filesystem::path path;
        std::string detail;
    };
    // Checks the image and WAL of chunk `coord` as chunkdb_verify checks
    // them (CHECK TABLE). A cached chunk is checked under its exclusive lock,
    // so statements on that chunk wait for the check; a chunk that is not
    // cached is read without locks and read again when a load or an eviction
    // races the read. After repeated races it is loaded, checked and evicted
    // again; when that load fails, the damage the last read found is returned.
    // Returns the first damage, or nothing for sound files or a chunk without
    // files. The checkpoint can stop a long WAL replay.
    [[nodiscard]] std::optional<ChunkFileDamage> CheckChunkFiles(const ChunkCoord& coord,
        const std::function<void()>& read_checkpoint = {});
    [[nodiscard]] ChunkMutationResult CasChunkState(
        std::int64_t chunk_x,
        std::int64_t chunk_y,
        std::uint64_t expected_version,
        std::string_view payload_bits,
        std::string_view presence_bits);
    // CasChunkState with packed bytes (the CHUNKGET STATE layout); sizes as
    // for SetChunkStateBytes.
    [[nodiscard]] ChunkMutationResult CasChunkStateBytes(
        std::int64_t chunk_x,
        std::int64_t chunk_y,
        std::uint64_t expected_version,
        const std::vector<std::uint8_t>& payload,
        const std::vector<std::uint8_t>& presence_bitmap);
    [[nodiscard]] ChunkMutationResult ApplyChunkBatch(
        std::int64_t chunk_x,
        std::int64_t chunk_y,
        bool has_expected_version,
        std::uint64_t expected_version,
        const std::vector<ChunkBatchOp>& ops);

    // Explicit global durability barrier: when this returns, every write
    // acknowledged before the call began is durable on stable storage,
    // regardless of the configured durability mode. Failures propagate.
    void WalBarrier();

    // Transactions (docs/design/TRANSACTIONS_DESIGN.md). A snapshot sees the store
    // as of the last version issued when it was taken, until `max_duration`
    // passes. Throws std::invalid_argument on a read-only store and on one
    // opened with allow_multiple_processes: its history would not see every
    // write.
    [[nodiscard]] std::unique_ptr<TxnSnapshot> BeginTxnSnapshot(std::chrono::milliseconds max_duration);
    // Whether the snapshot was taken of this store: a table altered or
    // dropped since has another.
    [[nodiscard]] bool OwnsTxnSnapshot(const TxnSnapshot& snapshot) const noexcept;
    // Unregisters the snapshot (ROLLBACK); a later use of it is an error.
    void EndTxnSnapshot(TxnSnapshot& snapshot) noexcept;
    // Reads as of the snapshot. Throw TransactionConflictError when a limit
    // unregistered it, and std::invalid_argument when it has ended or belongs
    // to another store. The version reported is the chunk's as of the
    // snapshot.
    [[nodiscard]] ChunkState ReadChunkStateAt(const TxnSnapshot& snapshot, std::int64_t chunk_x, std::int64_t chunk_y);
    [[nodiscard]] ChunkState ReadChunkStateAt(const TxnSnapshot& snapshot, const ChunkCoord& chunk_coord);
    // Owns only the selected row; the allocation-only resource outlives it
    // and must not re-enter storage while snapshot locks are held.
    [[nodiscard]] TxnBlockSnapshot ReadBlockAtSnapshot(const TxnSnapshot& snapshot,
        const ChunkCoord& chunk_coord, std::size_t block_index,
        std::pmr::memory_resource* resource = std::pmr::get_default_resource());
    [[nodiscard]] std::optional<std::vector<ColumnValue>> GetBlockAt(
        const TxnSnapshot& snapshot,
        std::int64_t block_x,
        std::int64_t block_y);
    [[nodiscard]] BlockReadMetadata GetBlockWithVersionAt(
        const TxnSnapshot& snapshot, std::int64_t block_x, std::int64_t block_y);
    [[nodiscard]] std::optional<std::vector<ColumnValue>> GetBlock3DAt(
        const TxnSnapshot& snapshot, std::int64_t x, std::int64_t y, std::int64_t z);
    [[nodiscard]] BlockReadMetadata GetBlockWithVersion3DAt(
        const TxnSnapshot& snapshot, std::int64_t x, std::int64_t y, std::int64_t z);
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRangeAt(
        const TxnSnapshot& snapshot,
        std::int64_t chunk_x0,
        std::int64_t chunk_y0,
        std::int64_t chunk_x1,
        std::int64_t chunk_y1,
        bool with_vars = false,
        const TxnAreaRead& txn_read = {});
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRadiusAt(
        const TxnSnapshot& snapshot,
        std::int64_t center_x,
        std::int64_t center_y,
        std::int64_t radius_chunks,
        bool with_vars = false,
        const TxnAreaRead& txn_read = {});
    // Whether a write changed the chunk after the snapshot.
    [[nodiscard]] bool ChunkChangedSince(const TxnSnapshot& snapshot, std::int64_t chunk_x, std::int64_t chunk_y);
    [[nodiscard]] bool ChunkChangedSince(const TxnSnapshot& snapshot, const ChunkCoord& chunk_coord);
    // Commits a transaction: `writes` (each chunk once) apply all together
    // or not at all, also across a crash, and are durable when this returns
    // in every durability mode. Every chunk in `read_set` and `writes` must
    // be unchanged since the snapshot. Returns the version every changed
    // chunk now has, or 0 when no write changes its chunk (without writes
    // the snapshot only has to be still registered). Throws
    // std::invalid_argument past query_limits()'s written/read chunk bounds
    // or for an invalid state, leaving the snapshot registered; otherwise
    // the snapshot ends whatever happens. Throws TransactionConflictError
    // when a chunk changed or a limit unregistered the snapshot, and other
    // errors when the commit failed; in both cases nothing changed, except
    // for a WriteOutcomeUnknownError (the commit record could not be made
    // durable).
    std::uint64_t CommitTransaction(
        TxnSnapshot& snapshot,
        const std::vector<ChunkCoord>& read_set,
        std::vector<TxnChunkWrite> writes);
    // When writing only this store, also validates reads of other stores
    // under chunk locks held through publication. The caller holds all
    // participating table leases until this returns.
    std::uint64_t CommitTransactionWithReads(
        TxnSnapshot& snapshot,
        const std::vector<ChunkCoord>& read_set,
        std::vector<TxnChunkWrite> writes,
        std::vector<TxnTableReads> other_reads);
    // Follower tables only: APPLY of a primary's commit or progress. The
    // caller holds LockReplicationApply() across reading the chunks it
    // replaces and applying, and sets the commit's user (ScopedWriteUser).
    // A commit writes every chunk in `writes` at `revision` and
    // `commit_time_ms`, also an unchanged one, whole or not at all, and is
    // durable when this returns, as CommitTransaction. Both return false,
    // changing nothing, when `revision` is not above CompletedRevision().
    // Apply admission rejects fenced stores before checking that revision.
    [[nodiscard]] std::unique_lock<std::mutex> LockReplicationApply();
    // `txn` keeps the identity of a cross-table commit whose other tables
    // this directory does not hold. `tag` is the source commit's write tag
    // and needs the table's `write_tags` feature.
    [[nodiscard]] bool ApplyReplicatedCommit(
        std::uint64_t revision, std::uint64_t commit_time_ms, std::vector<TxnChunkWrite> writes,
        const CommitTxn* txn = nullptr, const std::string* tag = nullptr);
    [[nodiscard]] bool ApplyReplicatedProgress(std::uint64_t revision);
    // Follower tables only, under LockReplicationApply(): retires the files of
    // an empty chunk behind its tombstone, as the primary's checkpoint did,
    // and moves the follower to `revision`. The chunk must hold exactly the
    // deletion of `version`, or none when the retained deletion floor covers
    // it. Applying it again after a restart is allowed. Returns false,
    // changing nothing, while a backup owns the table's files.
    [[nodiscard]] bool ApplyReplicatedCollection(std::uint64_t revision, const ChunkCoord& coord,
        std::uint64_t version, std::uint64_t commit_time_ms);
    // A transaction's writes go to its private copy of a chunk: SET BLOCK and
    // DELETE BLOCK applied to `state`, the chunk holding the block, with the
    // checks SetBlock and UnsetBlock make. Throw std::invalid_argument and
    // leave `state` unchanged when a value does not fit.
    void SetBlockInState(
        ChunkState& state,
        std::int64_t block_x,
        std::int64_t block_y,
        const std::vector<ColumnAssignment>& values) const;
    void UnsetBlockInState(ChunkState& state, std::int64_t block_x, std::int64_t block_y) const;
    void SetBlockInState3D(ChunkState& state, std::int64_t x, std::int64_t y, std::int64_t z,
        const std::vector<ColumnAssignment>& values) const;
    void UnsetBlockInState3D(ChunkState& state, std::int64_t x, std::int64_t y, std::int64_t z) const;
    // A whole new state for a transaction's copy (SET CHUNK), checked and
    // canonicalized as WriteChunkState does; `current` is the copy it
    // replaces.
    void PrepareTxnChunkState(ChunkState& state, const ChunkVars& current,
        const ChunkColumnState* current_chunk_columns = nullptr) const;
    // The block's values in `state`, the chunk holding it, as GetBlock
    // returns them.
    [[nodiscard]] std::optional<std::vector<ColumnValue>> BlockInState(
        const ChunkState& state,
        std::int64_t block_x,
        std::int64_t block_y) const;
    [[nodiscard]] std::optional<std::vector<ColumnValue>> BlockInState3D(
        const ChunkState& state, std::int64_t x, std::int64_t y, std::int64_t z) const;

    [[nodiscard]] std::size_t ApproxLoadedChunkCount() const;
    // This store's share of the cache byte budget estimate, refreshed at load,
    // read-only refresh and checkpoint, and released with the cached instance.
    [[nodiscard]] std::uint64_t LoadedChunkBytes() const noexcept;
    // The bytes of the chunk states kept for open transactions, and the
    // transactions with a snapshot of this store (BeginTxnSnapshot) that
    // neither ended nor were ended by a limit.
    [[nodiscard]] std::size_t TxnHistoryBytes() const noexcept;
    [[nodiscard]] std::size_t OpenTransactionCount() const;
    [[nodiscard]] StoreRuntimeStats RuntimeStats() const noexcept;
    // Commit time (Unix ms) of the chunk's last mutation, as loaded or set.
    [[nodiscard]] std::uint64_t ChunkCommitTimeForTests(std::int64_t chunk_x, std::int64_t chunk_y);
    [[nodiscard]] std::uint64_t WalOpenCountForTests() const noexcept;
    [[nodiscard]] std::uint64_t WalParentPrepareCountForTests() const noexcept;
    [[nodiscard]] std::uint64_t ChunkFileProbeCountForTests() const noexcept;
    [[nodiscard]] std::uint64_t OpenWalStreamCountForTests() const noexcept;
    [[nodiscard]] std::size_t MaxOpenWalStreamsForTests() const noexcept;
    [[nodiscard]] std::uint64_t EvictionSnapshotBuildCountForTests() const noexcept;
    [[nodiscard]] std::uint64_t EvictionRefillLargeChunkScanCountForTests() const noexcept;
    [[nodiscard]] std::size_t EvictionLargeChunkRingSizeForTests() const noexcept;
    [[nodiscard]] std::uint64_t EvictionPostPassLargeChunkCheckCountForTests() const noexcept;
    void ClearEvictionCandidatesForTests();
    // Checkpoints the chunk now, as a due checkpoint would.
    void CheckpointForTests(std::int64_t chunk_x, std::int64_t chunk_y);
    [[nodiscard]] bool IsChunkLoadedForTests(std::int64_t chunk_x, std::int64_t chunk_y) const;
    void ForceUnsyncedOverflowForTests();
    // Files, directories and swept directories the next barrier syncs.
    [[nodiscard]] std::size_t UnsyncedTrackedCountForTests() const;
    // Directories whose every file the next barrier syncs.
    [[nodiscard]] std::size_t UnsyncedSweptDirCountForTests() const;
    [[nodiscard]] bool UnsyncedOverflowFlagForTests() const;
    // Lowers the bound on tracked artifacts, so a test reaches the fallbacks
    // without writing tens of thousands of files.
    void SetUnsyncedLimitForTests(std::size_t limit);
    // Pauses the next barrier once it has drained the unsynced set, while it
    // still excludes checkpoint publication.
    void ArmBarrierAfterDrainPauseForTests();
    [[nodiscard]] bool WaitForBarrierAfterDrainForTests();
    void ResumeBarrierAfterDrainForTests();
    // Pauses the next barrier after it allows checkpoint publication again,
    // before its first sync.
    void ArmBarrierBeforeSyncPauseForTests();
    [[nodiscard]] bool WaitForBarrierBeforeSyncForTests();
    void ResumeBarrierBeforeSyncForTests();
    // Checkpoint publications that began while a barrier's sync phase (from
    // the drain to the last sync) was in progress.
    [[nodiscard]] std::uint64_t CheckpointPublishesDuringBarrierSyncsForTests() const noexcept {
        return checkpoint_publishes_during_barrier_syncs_.load(std::memory_order_relaxed);
    }
    // Pauses the next barrier after it has written pending batches, before
    // it drains the unsynced set.
    void ArmBarrierBeforeDrainPauseForTests();
    [[nodiscard]] bool WaitForBarrierBeforeDrainForTests();
    void ResumeBarrierBeforeDrainForTests();
    // Pauses the given number of new rollback boundaries just before they
    // take the shared lock to sync. With after_failure, pause after a sync
    // fails while still holding the lock.
    void ArmWalBoundarySyncPauseForTests(bool after_failure = false, std::size_t arrivals = 1U);
    [[nodiscard]] bool WaitForWalBoundarySyncPauseForTests();
    [[nodiscard]] bool WaitForWalBoundarySyncWaiterForTests();
    void ResumeWalBoundarySyncForTests();
    // Pause after releasing the WAL boundary lock and before the outer
    // failure handler can publish the fence.
    void ArmWalBoundaryFailureAfterUnlockForTests();
    [[nodiscard]] bool WaitForWalBoundaryFailureAfterUnlockForTests();
    void ResumeWalBoundaryFailureAfterUnlockForTests();
    void ArmCheckpointBeforeWalRemovalPauseForTests();
    [[nodiscard]] bool WaitForCheckpointBeforeWalRemovalForTests();
    void ResumeCheckpointBeforeWalRemovalForTests();
    // Pauses the next opening of `chunk`'s WAL stream, with its place in the
    // stream pool reserved, just before the file is opened.
    void ArmWalOpenPauseForTests(const ChunkCoord& chunk);
    [[nodiscard]] bool WaitForWalOpenPauseForTests();
    void ResumeWalOpenForTests();
    // Pauses the next write of the version clock ceiling, by the extension
    // thread or by a writer, before it writes; resuming with `fail` makes
    // that write fail.
    void ArmVersionClockExtensionPauseForTests();
    [[nodiscard]] bool WaitForVersionClockExtensionPauseForTests();
    void ResumeVersionClockExtensionForTests(bool fail);
    // Install while no clock waiters are running and keep it alive until they finish.
    void SetVersionClockWaitHookForTests(VersionClockWaitTestHook* hook) noexcept {
        version_clock_wait_hook_.store(hook, std::memory_order_release);
    }
    // Takes the next version token, as a mutation does.
    [[nodiscard]] std::uint64_t ReserveChunkVersionForTests() { return NextChunkVersion(); }
    // The durable ceiling no issued token reaches.
    [[nodiscard]] std::uint64_t VersionClockCeilingForTests() const noexcept {
        return version_clock_ceiling_.load(std::memory_order_acquire);
    }
    // Pauses the next thread that reaches `point` for `chunk`. Points are
    // armed independently.
    void ArmCachePauseForTests(CachePausePoint point, const ChunkCoord& chunk);
    [[nodiscard]] bool WaitForCachePauseForTests(CachePausePoint point);
    void ResumeCachePauseForTests(CachePausePoint point);
    // Every WAL append holds its chunk, with its stream open, this long.
    void SetWalAppendHoldForTests(std::chrono::milliseconds hold) noexcept {
        wal_append_hold_ms_for_tests_.store(hold.count(), std::memory_order_relaxed);
    }
    // Pauses the next preparation of a WAL directory once the directory
    // exists, before it is recorded as prepared.
    void ArmWalDirPreparePauseForTests();
    [[nodiscard]] bool WaitForWalDirPreparePauseForTests();
    void ResumeWalDirPrepareForTests();
    // Threads waiting for another thread's preparation of the same WAL
    // directory.
    [[nodiscard]] std::size_t WalDirPrepareWaitersForTests() const;
    void ArmCheckpointPublishAttemptForTests(bool pause = false);
    [[nodiscard]] bool WaitForCheckpointPublishAttemptForTests();
    void ResumeCheckpointPublishAttemptForTests();
    void ArmConditionalMutationPauseForTests(
        ConditionalMutationPausePoint point);
    [[nodiscard]] bool WaitForConditionalMutationPauseForTests();
    void ResumeConditionalMutationForTests();
    void ArmReadOnlySnapshotPausesForTests(
        std::vector<ReadOnlySnapshotPausePoint> points);
    // Non-zero means the cache handed out two live objects for one chunk;
    // see the duplicate-instance check in GetOrLoadRegularChunk.
    [[nodiscard]] std::uint64_t DuplicateChunkInstancesForTests() const noexcept {
        return stats_duplicate_chunk_instances_.load(std::memory_order_relaxed);
    }
    // Entries in the registry behind that check; one per live instance.
    [[nodiscard]] std::size_t LiveChunkInstanceEntriesForTests() const;
    // Removes a never-written chunk from the cache without the eviction's
    // check that nothing else holds it, and returns its object. Holding it
    // keeps an instance alive past its removal, which eviction never allows,
    // so a test can observe the duplicate-instance check. Null if the chunk
    // is not cached.
    [[nodiscard]] std::shared_ptr<const void> TakeChunkFromCacheForTests(
        std::int64_t chunk_x, std::int64_t chunk_y);

    [[nodiscard]] bool WaitForReadOnlySnapshotPauseForTests();
    void ResumeReadOnlySnapshotForTests();

    // Transactions: what the history holds, and pause points. The first
    // thread to reach an armed point waits there until it is resumed.
    [[nodiscard]] std::size_t TxnKeptStateCountForTests() const;
    [[nodiscard]] std::size_t TxnKeptBytesForTests() const;
    [[nodiscard]] std::size_t TxnRegisteredCountForTests() const;
    // The history itself, for tests that stage physical kept states into it.
    [[nodiscard]] const std::shared_ptr<TxnHistory>& TxnHistoryForTests() const noexcept { return txn_history_; }
    void ArmTxnPauseForTests(TxnPausePoint point);
    [[nodiscard]] bool WaitForTxnPauseForTests(TxnPausePoint point);
    void ResumeTxnForTests(TxnPausePoint point);

    // Legacy test controls retained for source compatibility. Setting a linger
    // policy or flushing it has no effect; completed publication is synchronous
    // and SnapshotGenerationLingerPendingForTests always returns false.
    void SetSnapshotGenerationLingerForTests(
        std::uint64_t window_ms,
        std::size_t max_brackets);
    [[nodiscard]] bool SnapshotGenerationLingerPendingForTests() const;
    [[nodiscard]] std::uint64_t SnapshotGenerationForTests() const;
    [[nodiscard]] std::uint64_t SnapshotGenerationOddPublicationsForTests()
        const noexcept;
    [[nodiscard]] std::uint64_t SnapshotGenerationEvenPublicationsForTests()
        const noexcept;
    void FlushSnapshotGenerationLingerForTests();

    // WAL writers capture identity only while durable feed slots are active.
    [[nodiscard]] std::optional<std::string_view> SlotWriteUser() const noexcept;
    // The message the current write scope publishes (ScopedWriteMessage), or
    // null. Throws before anything is staged when the table lacks the
    // `messages` feature.
    [[nodiscard]] const WriteMetadata* WriteMetadataForWal() const;

  private:
    friend class StoreResources;
    friend class TableCatalog;
    friend class ReplicationWrites;
    friend class ReplicationGenesis;
    friend struct TxnGroupTable;
    friend struct TableIndexBuild;
    friend class Table;
    friend class CommandEngine;
    friend class SecondaryIndex;
    friend class ChangeFeed;
    friend class FeedWriteGuard;
    friend struct FeedTestAccess;
    friend struct TxnSnapshotTestAccess;
    friend class FeedSlots;
    friend struct FeedSlotTestAccess;
    friend struct BackupTestAccess;
    friend struct ChunkMapBenchAccess;
    friend struct FeatureActivationTestAccess;
    friend struct UnsyncedTestAccess;
    friend class WalArchiver;
    friend struct TableIndexTestAccess;
    friend struct LargeChunkCacheTestAccess;

    struct ArchiveSeal {
        // Every frame at or below it is in a sealed segment.
        std::uint64_t revision = 0;
        // Every subsequent commit of the table has a time at least this high.
        // Zero when the archiver could not certify that property.
        std::uint64_t time_bound_ms = 0;
    };
    // Seals the sampled time cut, or a revision cut sampled as backup does,
    // into archived WAL segments by checkpointing each
    // chunk whose live WAL holds one; std::nullopt when a running backup
    // deferred a checkpoint (docs/design/WAL_ARCHIVE.md).
    [[nodiscard]] std::optional<ArchiveSeal> SealForArchive(std::optional<ArchiveSeal> sampled);
    // Hard-links every archived segment and its base descriptor not staged
    // yet into `directory`, syncs it, then lets slot retention remove what is
    // staged. Returns how many segments it staged. `before_links` runs once
    // `directory` exists and before the first link of a new segment.
    std::size_t StageForArchive(const std::filesystem::path& directory, const std::function<void()>& before_links);

    // What a WAL barrier still has to sync (see unsynced_files_).
    struct UnsyncedArtifacts {
        std::unordered_set<std::string> files;
        std::unordered_set<std::string> dirs;
        std::unordered_set<std::string> swept_dirs;
        bool overflow = false;
        bool durability_failed_on_close = false;
    };
    // TABLESET and a failed TABLEDROP replace a table's store with a new one
    // and must carry over what the old one owed: its group-commit batches,
    // flushed by a call that reports failure (the destructor's flush only
    // logs), and the artifacts a later WALFLUSH must still sync, which the
    // destructor hands to `sink` after its own last flush and the new store
    // adopts.
    void FlushWalBatchesForReopen();
    // Read-only stores: fails when the directory now holds another store (a
    // table dropped and created again under the same name).
    void RequireStoreStillOnDisk() const;
    void HandOverUnsyncedOnClose(std::shared_ptr<UnsyncedArtifacts> sink);
    // Returns true when the close leaves no unsynced or unflushed writes.
    // Hands over pending artifacts on an in-process reopen.
    [[nodiscard]] bool SyncUnsyncedOnClose(bool flushed) noexcept;
    void AdoptUnsynced(const UnsyncedArtifacts& artifacts);
    // The drain and sync of what was written without a sync, shared by
    // WalBarrier and feed slot passes. The caller holds wal_barrier_mutex_,
    // takes under checkpoint_publish_mutex_ and restores what it took
    // (RestoreUnsynced) when the sync fails. The take includes the artifacts
    // of rollback boundaries still in flight. An overflowed set syncs the
    // whole data directory.
    [[nodiscard]] UnsyncedArtifacts TakeUnsynced();
    // Returns the number of file sync attempts, including files found by sweeps.
    [[nodiscard]] std::size_t SyncUnsynced(const UnsyncedArtifacts& drained);
    [[nodiscard]] std::unique_lock<detail::CheckedSharedMutex> LockWalBoundarySyncCompletion();

    class SnapshotGenerationWriteGuard {
      public:
        enum class Scope { kChunkArtifacts, kIndexManifest };
        explicit SnapshotGenerationWriteGuard(ChunkStore* store, std::span<const ChunkCoord> coordinates = {},
            Scope scope = Scope::kChunkArtifacts);
        SnapshotGenerationWriteGuard(ChunkStore* store, const ChunkCoord& coordinate)
            : SnapshotGenerationWriteGuard(store, std::span(&coordinate, 1U)) {}
        ~SnapshotGenerationWriteGuard();

        SnapshotGenerationWriteGuard(
            const SnapshotGenerationWriteGuard&) = delete;
        SnapshotGenerationWriteGuard& operator=(
            const SnapshotGenerationWriteGuard&) = delete;

        void Finish();

      private:
        ChunkStore* store_ = nullptr;
        bool nested_on_same_thread_ = false;
        Scope scope_ = Scope::kChunkArtifacts;
        bool finished_ = false;
    };

    struct CheckpointError {
        explicit operator bool() const noexcept { return kind != Kind::kNone; }
        void Capture(const std::exception* error) noexcept;
        [[noreturn]] void Raise() const;

      private:
        enum class Kind : std::uint8_t {
            kNone, kUnknown, kBadAlloc, kBadArrayNewLength, kRuntime, kLogic, kInvalidArgument,
            kLength, kOutOfRange, kOverflow, kSystem, kFilesystem, kSync, kStream, kIndexRunRead,
            kIndexRecoveryRequired, kWriteOutcomeUnknown
        };

        struct Details {
            std::string message{};
            std::filesystem::path path1{};
            std::filesystem::path path2{};
            std::string table{};
        };

        // Preserve the error classification even if copying the diagnostic fails.
        Kind kind = Kind::kNone;
        bool fenced_table = false;
        WriteOutcomeUnknownError::Stage outcome_stage = WriteOutcomeUnknownError::Stage::kPublication;
        std::error_code code{};
        std::unique_ptr<const Details> details{};
    };

    struct RegularChunk {
        explicit RegularChunk(
            std::vector<std::uint8_t> payload_bytes,
            std::vector<std::uint8_t> presence_bytes)
            : payload(std::move(payload_bytes)),
              presence_bitmap(std::move(presence_bytes)) {
            for (const auto byte : presence_bitmap) present_blocks += std::popcount(byte);
        }

        std::vector<std::uint8_t> payload;
        std::vector<std::uint8_t> presence_bitmap;
        // Values of text and bytes columns (ChunkLayout::RequireValidVars).
        ChunkVars vars;
        std::shared_ptr<const ChunkColumnState> chunk_columns{};
        std::size_t present_blocks = 0U;
        ChunkCoordinateNode* coordinate_node = nullptr;
        std::size_t pending_updates = 0;
        std::size_t wal_bytes = 0;
        bool checkpoint_due_armed = false;
        bool deferred_wal_compaction = false;

        std::size_t pending_wal_flush_updates = 0;
        std::uint64_t version = 0;
        bool written = false;
        // Commit time (Unix ms) of the mutation that produced `version`; zero
        // when unknown.
        std::uint64_t commit_time_ms = 0;
        // Checkpoint failure state is read and updated with mutex held.
        CheckpointError checkpoint_error{};
        bool ordinary_checkpoint_queued = false;
        // The worker advances this under both the chunk and admission gate
        // locks. A reader can use either lock to see checkpoint progress.
        std::uint64_t checkpoint_start_generation = 0;
        // A background checkpoint is replacing this chunk's image and WAL
        // without holding `mutex` (CheckpointChunk). Until it ends, ordinary
        // writes change only memory and the batch, and every other change
        // waits (AwaitChunkFilesLocked). The counters hold what it absorbs.
        bool checkpoint_io = false;
        std::size_t checkpoint_io_updates = 0;
        std::size_t checkpoint_io_wal_bytes = 0;
        // Read-only stores: the stable snapshot generation this copy was read
        // at (LoadedChunkPayload::read_only_generation).
        std::pair<std::uint64_t, std::uint64_t> read_only_generation{};
        // A failed write's WAL bytes could not be removed (the store is
        // poisoned). Memory holds the chunk's committed state and the WAL
        // past its last good point does not, so the chunk stays cached
        // until a restart.
        bool wal_repair_failed = false;
        // This process made the chunk's image, its WAL (file and directory
        // entry), their directory's entry and the absence of whatever was
        // removed durable, and nothing changed them without a sync since
        // (MakeWalBoundaryDurableLocked). Cleared by an unsynced append, a
        // new WAL, a truncation and a checkpoint.
        bool wal_boundary_durable = false;
        std::vector<std::uint8_t> wal_batch;
        std::vector<std::uint8_t> scratch_before;
        // Pool retirement and checkpoint close release the stream and its
        // POSIX stdio buffer. A flush supplies the path independently.
        std::unique_ptr<WalAppendStream> wal_append_stream{};
        // A replay or earlier WAL operation can require probing for a
        // rollback baseline even when the stream is closed or the header
        // flag is clear. Fresh pooled appends can skip the size probe.
        bool wal_size_needs_probe = false;
        bool wal_header_written = false;
        // Mirrors WalAppendStreamOpen(*this). Written only under `mutex`;
        // atomic because the shared WAL stream pool reads it for other chunks
        // (of any store) under its own mutex alone, where touching the
        // stream or the pointer to it is a race.
        std::atomic<bool> wal_stream_initialized{false};

        std::atomic<std::uint64_t> last_access_tick{0};
        // What the chunk counts toward StoreResources::CacheBytes; changed
        // under `mutex` (RechargeCacheLocked) and released by its deleter.
        std::size_t cache_charge = 0;
        // Set before the cache publishes the chunk; a temporary off-cache
        // copy (COMPACT TOMBSTONES, a slot baseline) is never charged.
        bool cache_owned = false;
        mutable RegularChunkMutex mutex;
    };

    struct EvictionCandidate {
        LargeChunkCoord large_coord;
        ChunkCoord chunk_coord;
        std::uint64_t recorded_tick = 0;
    };

    class LargeChunkReservation {
      public:
        explicit LargeChunkReservation(std::shared_ptr<StoreResources> owner);
        LargeChunkReservation(LargeChunkReservation&& other) noexcept = default;
        LargeChunkReservation(const LargeChunkReservation&) = delete;
        LargeChunkReservation& operator=(const LargeChunkReservation&) = delete;
        ~LargeChunkReservation();
      private:
        std::shared_ptr<StoreResources> owner_;
    };

    // Cache locks keep the native mutex on the ordinary path. A store shares
    // one wake-up channel for the transaction waiters on its cache locks.
    struct CacheLockWait {
        std::mutex mutex;
        std::condition_variable changed;
        void Wake() noexcept;
#ifdef CHUNKDB_FAILPOINTS
        void RunTestHook(CacheLockTestPoint point) const {
            if (const auto* hook = test_hook.load(std::memory_order_acquire)) (*hook)(point);
        }
        std::atomic<const CacheLockTestHook*> test_hook{nullptr};
#endif
    };
    class CacheMutex {
      public:
        explicit CacheMutex(CacheLockWait& wait) : wait_(wait) {}
        void lock() { mutex_.lock(); }
        bool try_lock() { return mutex_.try_lock(); }
        void unlock() noexcept {
            if (UnlockAndCheckWaiters()) wait_.Wake();
        }
        // The caller must keep this mutex alive through the waiter check and
        // wake the store's wait channel if this returns true.
        [[nodiscard]] bool UnlockAndCheckWaiters() noexcept {
            mutex_.unlock();
            return waiters_.load() != 0U;
        }
        [[nodiscard]] bool lock_wait(std::optional<std::chrono::steady_clock::time_point> deadline, std::stop_token stop);

      private:
        CacheLockWait& wait_;
        std::mutex mutex_;
        std::atomic<std::size_t> waiters_{0U};
    };

    struct LargeChunk {
        LargeChunk(LargeChunkReservation reservation, CacheLockWait& wait)
            : reservation(std::move(reservation)), mutex(wait) {}
        LargeChunkReservation reservation;
        CacheMutex mutex;
        detail::FlatChunkRegistry<ChunkCoord, RegularChunk, ChunkCoordHash> chunks;
        // Set under `mutex` when this container is dropped from
        // `large_chunks_` because it went empty. A thread that fetched this
        // object before the removal and then blocked on `mutex` must not
        // insert into it: the container is unreachable, so a later lookup
        // would build a second live instance of the same chunk and the
        // survivor's checkpoint would discard whatever was written through
        // the orphan. Such a thread rechecks this flag and retries.
        bool retired = false;
    };

    const QueryLimits query_limits_;
    std::unique_ptr<CommitOwnerStoreAdmission> owner_admission_;
    Geometry geometry_;
    // Declared before the cache so borrowed node pointers outlive cached chunks.
    std::shared_ptr<ChunkCoordinateIndex> coordinate_index_;
    std::shared_ptr<ChunkCoordinateIndex> read_only_retained_index_;
    // Cold reads use this mutex only to copy or publish the retained index.
    std::mutex read_only_retained_index_mutex_;
    // Only scans and table stats serialize coordinate rebuilds here.
    std::mutex coordinate_index_refresh_mutex_;
    std::atomic<std::uint64_t> read_only_present_blocks_{0U};
    std::atomic<bool> read_only_present_blocks_valid_{false};
    std::pair<std::uint64_t, std::uint64_t> coordinate_index_generation_{};
    std::optional<std::uint64_t> coordinate_index_changes_cursor_;
    bool coordinate_index_complete_ = false;
    std::vector<ChunkCoord> coordinate_startup_candidates_;
    std::filesystem::path data_dir_;
#ifdef _WIN32
    std::string data_dir_narrow_{};
#endif
    DurabilityMode durability_mode_;
    AccessMode access_mode_;
    bool allow_multiple_processes_;
    std::size_t checkpoint_update_interval_;
    std::size_t checkpoint_wal_bytes_;
    std::size_t wal_group_commit_updates_;
    CheckpointCompression checkpoint_compression_ = CheckpointCompression::kNone;
    std::size_t var_max_chunk_bytes_ = kDefaultVarMaxChunkBytes;
    std::shared_ptr<StoreResources> resources_;
    bool acquire_process_lock_ = true;
    std::uint64_t initial_version_floor_ = 0;
    // Chunk directories prepared for synced image writes by this store.
    std::mutex image_dir_cache_mutex_;
    std::unordered_set<std::string> image_dir_cache_;
    // Set once a parent sync by this store confirmed .chunkdb.intents.
    std::atomic<bool> intent_dir_prepared_{false};

    // Held while the store is open, unless the directory's owner holds it.
    std::unique_ptr<ProcessLock> process_lock_;
    std::shared_ptr<const CommitOwnerDirectoryContext> commit_owner_context_;

    std::filesystem::path snapshot_generation_path_;
    StoreId store_id_{};
    std::optional<TableLineage> lineage_;
    // The follower option's base revision; std::nullopt for an ordinary table.
    std::optional<std::uint64_t> follower_base_;
    // A table of a replication group.
    bool managed_ = false;
    std::uint64_t managed_clock_floor_ = 0U;
    // A managed table's last revision without a chunk, and what its position
    // record holds. The second one belongs to PersistManagedPosition.
    std::atomic<std::uint64_t> managed_position_{0U};
    std::uint64_t persisted_position_ = 0U;
    // Serializes APPLY on a follower.
    std::mutex replication_apply_mutex_;
    // The effective name floor (ReportedVersion); 0 for followers or when absent.
    std::uint64_t name_floor_ = 0;
    std::shared_ptr<const TablePart> part_{};
    FeatureFlags features_{};
    std::uint64_t snapshot_generation_ = 0;
    // The generation record existed when the store opened (a writer never
    // removes it); a later read that finds none fails closed.
    bool snapshot_generation_record_seen_ = false;
    std::unique_ptr<SnapshotGenerationMapping> snapshot_generation_mapping_;
    std::atomic<std::uint64_t> stats_snapshot_generation_odd_publications_{0};
    std::atomic<std::uint64_t> stats_snapshot_generation_even_publications_{0};

    // Chunks of this store in the cache; resources_ counts all stores.
    std::atomic<std::uint64_t> loaded_chunk_count_{0};
    // Until this steady-clock time (ms), eviction passes of other stores skip
    // this one: flushing one of its chunks failed (a fail-closed store would
    // otherwise be retried, and logged, on every load in every store).
    std::atomic<std::int64_t> eviction_skip_until_ms_{0};
    std::atomic<std::uint64_t> stats_evictions_{0};
    std::atomic<std::uint64_t> stats_checkpoints_{0};
    std::atomic<std::uint64_t> stats_wal_batch_flushes_{0};
    std::atomic<std::uint64_t> stats_wal_batch_syncs_{0};
    std::atomic<std::uint64_t> stats_wal_batch_synced_updates_{0};
    std::atomic<std::uint64_t> stats_unique_loaded_chunks_{0};
    std::atomic<std::uint64_t> stats_wal_open_count_{0};
    std::atomic<std::uint64_t> stats_eviction_snapshot_builds_{0};
    std::atomic<std::uint64_t> stats_eviction_probes_{0};
    std::atomic<std::uint64_t> stats_eviction_no_progress_cycles_{0};
    std::atomic<std::uint64_t> stats_eviction_post_pass_large_chunk_checks_{0};
    // Bumped by an eviction under the victim's lock and its large-chunk lock
    // just before it removes the victim, after the last change to its files;
    // the no-cache read compares it (ReadPopulatedChunkStateNoCache).
    std::atomic<std::uint64_t> eviction_removals_{0};
    std::atomic<std::uint64_t> stats_eviction_forced_wal_flushes_with_data_{0};
    std::atomic<std::uint64_t> stats_eviction_forced_wal_flushes_empty_batch_{0};
    std::atomic<std::uint64_t> stats_eviction_refill_large_chunk_scans_{0};
    std::atomic<std::uint64_t> stats_wal_parent_prepare_calls_{0};
    // Path lookups of a chunk's image, WAL or their directory made by a
    // chunk load or for a WAL's size (CurrentWalFileSize).
    mutable std::atomic<std::uint64_t> stats_chunk_file_probes_{0};
    std::atomic<std::uint64_t> stats_eviction_recency_skips_{0};
    std::atomic<std::uint64_t> stats_empty_chunk_gcs_{0};
    std::atomic<std::uint64_t> stats_wal_barriers_{0};
    std::atomic<std::uint64_t> stats_wal_barrier_full_syncs_{0};
    std::atomic<std::uint64_t> stats_background_checkpoints_{0};
    std::atomic<std::uint64_t> stats_background_checkpoint_failures_{0};
    std::atomic<std::uint64_t> stats_background_eviction_failures_{0};
    std::atomic<std::uint64_t> stats_background_queue_full_inline_{0};
    std::atomic<std::uint64_t> stats_compressed_checkpoint_images_{0};
    std::atomic<std::uint64_t> stats_version_clock_extensions_{0};
    std::atomic<std::uint64_t> stats_version_clock_extension_us_{0};
    std::atomic<std::uint64_t> stats_version_clock_wait_us_{0};

    // Also exists without a feed. Its per-thread nodes remain stable through
    // postcommit durability work and feed subscription recreation.
    std::shared_ptr<class FeedProducerRegistry> write_producers_;

    // Checkpoints take the shared side without waiting under chunk locks.
    // Backup holds the exclusive side only while linking its file set.
    BackupMaintenanceGate backup_maintenance_mutex_;

    // Store-wide monotonic chunk version clock. Versions are issued strictly
    // below version_clock_ceiling_, and the ceiling is persisted (fsynced)
    // before any version in its range is issued, so versions never repeat
    // across eviction or restart of a read-write store. Read-only stores
    // leave the clock unused and issue random epoch tokens instead.
    std::atomic<std::uint64_t> version_clock_{0};
    std::atomic<std::uint64_t> version_clock_ceiling_{0};
    // This store opened with no changes in [opened_clock_, first_version_clock_).
    // A fresh feed can use that interval while the clock is still untouched.
    std::uint64_t opened_clock_ = 0U;
    std::uint64_t first_version_clock_ = 0U;
    // Explicit live resumes below this exclusive ceiling may include lost writes.
    std::uint64_t feed_recovery_ceiling_ = 0U;
    // Latest commit time this store instance issued (Unix ms).
    std::atomic<std::uint64_t> last_commit_time_ms_{0};
    // Guards the extension state below; no ceiling write happens under it.
    std::mutex version_clock_mutex_;
    // Notified when the ceiling write in flight ends.
    std::condition_variable version_clock_extended_;
    // At most one ceiling write at a time, on the extension thread or by a
    // writer at the ceiling.
    bool version_clock_extension_in_flight_ = false;
    // Set at the end of construction and cleared at shutdown: extensions
    // ahead of the ceiling start only in between.
    bool version_clock_early_extensions_ = false;
    // Writes the next ceiling while writers below the current one go on;
    // joined before the next one starts and at shutdown.
    std::thread version_clock_extender_;
    std::filesystem::path version_clock_path_;

    // Set when a durability/rollback step could not be completed. Once set the
    // store refuses further mutations and barriers (fail-closed); the reason is
    // preserved for the error surfaced to callers.
    std::atomic<bool> durability_poisoned_{false};
    std::unique_ptr<DurabilitySyncState> durability_sync_state_;
    std::unique_ptr<WalDurabilityTiming> wal_durability_timing_{};
    std::unique_ptr<SharedDurabilityLog> shared_durability_log_;
    bool shared_log_close_certified_ = false;
    mutable std::mutex poison_mutex_;
    std::string poison_reason_;

    // Serializes a checkpoint's image-replace + WAL-removal "publish" step
    // against WalBarrier's drain, so a publication either records its
    // unsynced artifacts before the drain or sees the durability floor the
    // barrier sets with it and publishes durably.
    mutable std::mutex checkpoint_publish_mutex_;
    // Checkpoints can run while table admission and its regular feed are paused.
    // Protected by checkpoint_publish_mutex_; kept while the sender is paused.
    std::shared_ptr<ChangeFeed> replication_checkpoint_feed_{};

    // Files/directories written without an fsync in relaxed paths. The WAL
    // barrier drains this set. Above unsynced_limit_ entries the files of
    // large-chunk directories are tracked by their directory instead, and
    // the barrier syncs every file of such a swept directory. When that is
    // still too many, the overflow flag forces the next barrier to sync the
    // whole data directory.
    static constexpr std::size_t kMaxUnsyncedTracked = 65536;
    mutable std::mutex unsynced_mutex_;
    std::unordered_set<std::string> unsynced_files_;
    std::unordered_set<std::string> unsynced_dirs_;
    std::unordered_set<std::string> unsynced_swept_dirs_;
    // Taken out of the set by a rollback boundary that syncs them itself,
    // until that sync ends; a barrier drain includes them.
    std::unordered_multiset<std::string> unsynced_files_in_flight_;
    std::unordered_multiset<std::string> unsynced_dirs_in_flight_;
    bool unsynced_overflow_ = false;
    std::size_t unsynced_limit_ = kMaxUnsyncedTracked;
    std::shared_ptr<UnsyncedArtifacts> unsynced_handover_;
    // Serializes concurrent WalBarrier callers so each caller's guarantee
    // covers everything acknowledged before its own call began.
    mutable std::mutex wal_barrier_mutex_;
    // Under wal_barrier_mutex_. Until a full sync or a complete handover,
    // the tracked paths cover only writes since this store opened, so the
    // next explicit barrier syncs the whole data directory.
    bool recovery_sweep_pending_ = false;
    // Boundaries hold a shared lock until their native sync result is known.
    // A barrier or slot pass takes it exclusively at its completion point.
    detail::CheckedSharedMutex wal_boundary_sync_mutex_ =
        detail::MakeCheckedSharedMutex("ChunkStore::wal_boundary_sync_mutex_");
    mutable std::mutex durability_hook_mutex_;
    std::condition_variable durability_hook_cv_;
    bool barrier_after_drain_armed_ = false;
    bool barrier_after_drain_reached_ = false;
    bool barrier_after_drain_resumed_ = false;
    bool barrier_before_sync_armed_ = false;
    bool barrier_before_sync_reached_ = false;
    bool barrier_before_sync_resumed_ = false;
    bool barrier_before_drain_armed_ = false;
    bool barrier_before_drain_reached_ = false;
    bool barrier_before_drain_resumed_ = false;
    std::atomic<bool> wal_boundary_sync_pause_armed_{false};
    std::size_t wal_boundary_sync_pause_remaining_ = 0;
    bool wal_boundary_sync_pause_on_failure_ = false;
    bool wal_boundary_sync_pause_reached_ = false;
    bool wal_boundary_sync_pause_resumed_ = false;
    bool wal_boundary_sync_waiter_ = false;
    bool wal_boundary_failure_after_unlock_armed_ = false;
    bool wal_boundary_failure_after_unlock_reached_ = false;
    bool wal_boundary_failure_after_unlock_resumed_ = false;
    bool checkpoint_before_wal_remove_armed_ = false;
    bool checkpoint_before_wal_remove_reached_ = false;
    bool checkpoint_before_wal_remove_resumed_ = false;
    bool checkpoint_publish_attempt_armed_ = false;
    bool checkpoint_publish_attempt_paused_ = false;
    // Under durability_hook_mutex_, except the armed flag.
    std::atomic<bool> version_clock_pause_armed_{false};
    bool version_clock_pause_reached_ = false;
    bool version_clock_pause_resumed_ = false;
    bool version_clock_pause_fail_ = false;
    std::atomic<VersionClockWaitTestHook*> version_clock_wait_hook_{nullptr};
    std::atomic<bool> wal_open_pause_armed_{false};
    std::atomic<bool> wal_dir_prepare_pause_armed_{false};
    bool wal_dir_prepare_pause_reached_ = false;
    bool wal_dir_prepare_pause_resumed_ = false;
    std::atomic<std::int64_t> wal_append_hold_ms_for_tests_{0};
    std::optional<ChunkCoord> wal_open_pause_chunk_;
    bool wal_open_pause_reached_ = false;
    bool wal_open_pause_resumed_ = false;
    struct CachePause {
        std::optional<ChunkCoord> chunk;
        bool reached = false;
        bool resumed = false;
    };
    // Under durability_hook_mutex_; cache_pauses_armed_ has a bit per armed
    // point, so an unarmed point costs one atomic load.
    std::array<CachePause, static_cast<std::size_t>(CachePausePoint::kCount)> cache_pauses_{};
    std::atomic<unsigned> cache_pauses_armed_{0};
    bool checkpoint_publish_attempt_reached_ = false;
    ConditionalMutationPausePoint conditional_pause_point_ =
        ConditionalMutationPausePoint::kNone;
    bool conditional_pause_reached_ = false;
    bool conditional_pause_resumed_ = false;
    mutable std::mutex read_only_snapshot_pause_mutex_;
    std::condition_variable read_only_snapshot_pause_cv_;
    std::vector<ReadOnlySnapshotPausePoint> read_only_snapshot_pause_points_;
    std::size_t read_only_snapshot_pause_index_ = 0;
    bool read_only_snapshot_pause_reached_ = false;
    bool read_only_snapshot_pause_resumed_ = false;
    // Once a barrier has drained the unsynced set, later relaxed-mode
    // checkpoint/GC replacement must not downgrade durable state by deleting
    // a WAL in favor of an unsynced image: neither one the barrier is still
    // syncing nor one it has synced. A durable WAL boundary (a transaction
    // commit or a conditional write) sets it too, as does opening an
    // initialized store.
    std::atomic<bool> barrier_durability_floor_{false};
    // Set from a barrier's drain until its last sync ends, for
    // CheckpointPublishesDuringBarrierSyncsForTests.
    std::atomic<bool> barrier_syncing_{false};
    std::atomic<std::uint64_t> checkpoint_publishes_during_barrier_syncs_{0};

    // Snapshots of open transactions and the chunk states they need
    // (txn_history.hpp). Shared with the snapshots, which may outlive the
    // store.
    std::shared_ptr<TxnHistory> txn_history_;

    // Background maintenance (checkpoints + eviction) state.
    bool background_maintenance_ = false;
    const bool background_relaxed_checkpoints_ = false;
    std::size_t background_checkpoint_queue_limit_ = 4096;
    mutable std::mutex maintenance_mutex_;
    std::list<ChunkCoord> maintenance_checkpoint_queue_;
    std::unordered_map<ChunkCoord, std::list<ChunkCoord>::iterator, ChunkCoordHash> maintenance_checkpoint_queued_keys_;
    bool maintenance_eviction_requested_ = false;
    std::optional<std::chrono::steady_clock::time_point> maintenance_shared_log_due_{};
    bool maintenance_shared_log_under_pressure_ = false;
    // Also sampled by a worker choosing victims across stores.
    std::atomic<bool> maintenance_stop_{false};
    std::shared_ptr<MaintenancePool> maintenance_pool_;
    std::shared_ptr<MaintenanceTask> maintenance_task_;
    // Notified when a background checkpoint stops owning a chunk's files.
    std::condition_variable_any checkpoint_io_cv_;

    mutable std::mutex wal_parent_cache_mutex_;
    std::condition_variable wal_parent_cache_cv_;
    std::unordered_set<std::string> wal_parent_dir_cache_;
    // Directories a thread is preparing, outside wal_parent_cache_mutex_,
    // and the threads waiting for one of them.
    std::unordered_set<std::string> wal_parent_dir_preparing_;
    std::size_t wal_parent_dir_waiters_ = 0;

    mutable CacheLockWait cache_lock_wait_;
    mutable CacheMutex large_chunks_mutex_{cache_lock_wait_};
    detail::FlatChunkRegistry<LargeChunkCoord, LargeChunk, LargeChunkCoordHash> large_chunks_;
    std::vector<LargeChunkCoord> eviction_large_chunk_ring_;
    // The last RegularChunk handed out per coordinate. If a fresh load finds
    // the previous instance still alive, two objects for one chunk exist at
    // once and writes made through the older one can be discarded by whoever
    // checkpoints from the newer.
    //
    // An entry lives exactly as long as its instance: RegularChunkDeleter
    // erases it when the instance dies, so the registry holds no more
    // entries than there are live instances. `mutex` is a leaf: nothing else
    // is locked while it is held, and no RegularChunk is released under it,
    // so a deleter may run with any other lock held.
    struct LiveChunkInstances {
        struct Entry {
            // Identifies the instance after `ref` has expired, so that a
            // dying instance erases only its own entry, not one a newer
            // load registered for the same coordinate.
            const RegularChunk* instance = nullptr;
            std::weak_ptr<RegularChunk> ref;
        };
        std::mutex mutex;
        std::unordered_map<ChunkCoord, Entry, ChunkCoordHash> entries;
        // The shared cache byte count (StoreResources::CacheBytes), which a
        // dying instance leaves by its cache_charge.
        std::shared_ptr<std::atomic<std::uint64_t>> cache_bytes;
        std::atomic<std::uint64_t> table_cache_bytes{0U};
    };
    // Owns every RegularChunk the cache loads. It shares the registry rather
    // than pointing at the store, because the WAL stream pool of another
    // store can release an instance last, after this store is gone.
    struct RegularChunkDeleter {
        std::shared_ptr<LiveChunkInstances> registry;
        ChunkCoord coord;
        void operator()(RegularChunk* chunk) const noexcept;
    };
    std::shared_ptr<LiveChunkInstances> live_chunk_instances_ =
        std::make_shared<LiveChunkInstances>();
    std::atomic<std::uint64_t> stats_duplicate_chunk_instances_{0};
    std::size_t eviction_large_chunk_cursor_ = 0;
    mutable std::mutex eviction_state_mutex_;
    std::vector<EvictionCandidate> eviction_candidates_;
    std::size_t eviction_cursor_ = 0;

    struct LoadedChunkPayload {
        std::vector<std::uint8_t> payload;
        std::vector<std::uint8_t> presence_bitmap;
        // The schema version the state is laid out by; 0 for the empty state
        // of a chunk without an image (docs/design/COLUMNS_DESIGN.md).
        std::uint64_t schema_version = 0;
        // Persisted chunk revision from the image and the last WAL frame;
        // zero when the chunk has no producing commit.
        std::uint64_t revision = 0;
        std::uint64_t commit_time_ms = 0;
        std::size_t wal_bytes = 0;
        bool deferred_wal_compaction = false;
        bool wal_header_written = false;
        ChunkVars vars{};
        std::shared_ptr<const ChunkColumnState> chunk_columns{};
        // Read-only stores: the stable snapshot generation the files were
        // read at (session, mapped counter).
        std::pair<std::uint64_t, std::uint64_t> read_only_generation{};
    };

    [[nodiscard]] static std::unique_lock<CacheMutex> LockCache(
        CacheMutex& mutex, std::optional<std::chrono::steady_clock::time_point> deadline, std::stop_token stop = {});
    [[nodiscard]] std::shared_ptr<LargeChunk> GetOrCreateLargeChunk(const LargeChunkCoord& large_coord,
        std::optional<std::chrono::steady_clock::time_point> deadline, std::stop_token stop);
    void RetireEmptyLargeChunk(const LargeChunkCoord& coord, const std::shared_ptr<LargeChunk>& expected,
        bool nonblocking = false);
    inline static const std::function<void()> kNoChunkLoadCheckpoint{};
    [[nodiscard]] std::shared_ptr<RegularChunk> GetOrLoadRegularChunk(const ChunkCoord& chunk_coord,
        const std::function<void()>& read_checkpoint = kNoChunkLoadCheckpoint,
        std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt, std::stop_token stop = {});
    [[nodiscard]] std::shared_ptr<RegularChunk> GetPointReadChunk(const ChunkCoord& chunk_coord);
    // Loads a read-only store's cached chunk again when the table changed
    // since it was read (chunk_cache.cpp).
    void RefreshReadOnlyChunk(const ChunkCoord& chunk_coord, RegularChunk& chunk);
    [[nodiscard]] static std::size_t ChunkCacheAllocationBytes(const RegularChunk& chunk) noexcept;
    // Measures the chunk's memory again and moves the shared cache byte
    // count by the difference; under the chunk's lock, or before it is shared.
    void RechargeCacheLocked(RegularChunk& chunk) noexcept;
    // Whether the shared cache passed --cache-max-bytes; false without it.
    [[nodiscard]] bool CacheBytesOverLimit() const noexcept;

    [[nodiscard]] std::vector<std::uint8_t> EmptyPayload() const;
    [[nodiscard]] std::vector<std::uint8_t> EmptyPresenceBitmap() const;
    // Shared tail of every full-chunk replace: takes canonical-size packed
    // buffers, canonicalizes absent blocks, and applies them under the chunk
    // lock with the ordinary WAL/rollback discipline, dropping the values of
    // blocks that become absent. Returns the chunk version after the write.
    std::uint64_t ApplyChunkState(
        const ChunkCoord& chunk_coord,
        std::vector<std::uint8_t> payload,
        std::vector<std::uint8_t> presence_bitmap);
    // ApplyChunkState with the chunk's mutex held and the value changes
    // given; returns the chunk version after it. Given chunk columns replace
    // the chunk's; the caller has checked their variable-byte quota;
    // force_write commits a never-written chunk even when the state equals
    // the empty one it has. The ordinary write path of every unconditional
    // whole-state SET CHUNK: earlier relaxed writes stay in their batch.
    template <bool Indexed>
    std::uint64_t ApplyChunkStateLocked(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& regular_chunk,
        std::vector<std::uint8_t> payload,
        std::vector<std::uint8_t> presence_bitmap,
        VarUpdate var_update,
        std::shared_ptr<const ChunkColumnState> chunk_columns = {}, bool force_write = false);
    // The value update of a full-chunk write leaving `presence`: removing the
    // values of blocks that become absent. Empty when nothing changes.
    [[nodiscard]] static VarUpdate VarUpdateForState(
        const ChunkVars& current,
        const std::vector<std::uint8_t>& presence);
    // Throws std::invalid_argument when `update` would make the chunk's values
    // take more than var_max_chunk_bytes; a chunk already over a lowered
    // limit may still shrink.
    void RequireVarWrite(const ChunkVars& current, const VarUpdate& update,
        std::size_t chunk_variable_bytes = 0U, std::size_t previous_chunk_variable_bytes = 0U) const;
    void RequireVarWriteSize(std::size_t before_block_bytes, std::size_t after_block_bytes,
        std::size_t chunk_variable_bytes, std::size_t previous_chunk_variable_bytes) const;
    [[nodiscard]] LoadedChunkPayload LoadChunkPayload(const ChunkCoord& chunk_coord, bool authoritative_prefix = false,
        const std::shared_ptr<ChunkCoordinateIndex>& recovery_index = {},
        const std::function<void()>& read_checkpoint = kNoChunkLoadCheckpoint);
    [[nodiscard]] std::vector<ChunkCoord> AdmitCoordinateArtifacts(ChunkCoordinateIndex& index);
    bool AdmitCoordinateArtifact(const std::filesystem::path& path, const ChunkCoord& coord);
    void PrepareCoordinateIndex();
    void InitializeCoordinateIndex();
    void InitializeSecondaryIndexes(const StoreManifest& manifest);
    [[nodiscard]] ReadOnlyIndexLookup OpenReadOnlyIndex(std::uint32_t id);
    void ValidateReadOnlyIndex(const ReadOnlyIndexLookup& lookup) const;
    using IndexCheckpoint = void (*)(ChunkStore&);
    static void SkipSecondaryIndexFlush(ChunkStore&) noexcept {}
    static void FlushSecondaryIndexes(ChunkStore& store);
    static void FlushKnownSecondaryIndexes(ChunkStore& store);
    [[nodiscard]] static std::unique_lock<StatementMutex> LockSecondaryIndexMutation(TableSecondaryIndexes& indexes);
    template <typename Mutation>
    decltype(auto) WithSecondaryIndexMutation(Mutation&& mutation, bool writes = true);
    [[nodiscard]] bool SecondaryIndexRecoveryRequired() const noexcept;
    void RequireSecondaryIndexWrite(TableSecondaryIndexes& owner, std::size_t reserved_bytes);
    template <typename Visit>
    void PrepareSecondaryIndexes(std::uint64_t revision, Visit&& visit, PreparedTableIndexes& result);
    template <bool Indexed, typename Visit, typename Commit>
    IndexCheckpoint CommitWithSecondaryIndexes(std::uint64_t revision, Visit&& visit, Commit&& commit);
    // Catalog health is read without a lease, while index DDL can install
    // or remove the layer owner with ordinary admission paused.
    std::atomic<bool> secondary_index_recovery_required_{false};
    std::unique_ptr<TableSecondaryIndexes> secondary_indexes_{};
    std::unique_ptr<ReadOnlySecondaryIndexes> read_only_secondary_indexes_{};
    std::shared_ptr<const std::vector<TableIndexDefinition>> index_definitions_{};

    [[nodiscard]] std::shared_ptr<ChunkCoordinateIndex> CoordinateIndexForScan(bool only_if_idle = false);
    // ScanChunkIdentities, or ScanChunkIdentitiesAt with `snapshot`.
    [[nodiscard]] ChunkIdentityScanPage ScanChunkIdentitiesImpl(const TxnSnapshot* snapshot, bool has_cursor,
        ChunkCoord cursor, std::size_t limit, std::optional<std::uint64_t> since, bool with_data,
        const ChunkScanFilter* filter, const ChunkAreaSelector* area);
    // Waits until every write the snapshot includes has completed (see
    // ScanChunkIdentitiesAt).
    void WaitForTxnSnapshotWrites(const TxnSnapshot& snapshot);
    [[nodiscard]] std::optional<ChunkIndexRecord> RetainedEmptyBoundaryForArchive(const ChunkCoord& coord);
    [[nodiscard]] std::shared_ptr<ChunkCoordinateIndex> RetainedIndexForSnapshot();
    void RememberReadOnlyRetainedIndex(const std::shared_ptr<ChunkCoordinateIndex>& candidate);
    // Before a loaded chunk can append, drops what replay could not use: the
    // bytes after the last valid frame, or (`keep_bytes` zero) a WAL left by
    // an interrupted creation. Appending after them would put new frames
    // where replay never reaches. Runs as a snapshot-generation transition.
    void TrimWalForAppend(const ChunkCoord& chunk_coord, const std::filesystem::path& wal_path, std::size_t keep_bytes);

    void TouchChunk(const std::shared_ptr<RegularChunk>& chunk) noexcept;
    void RegisterEvictionCandidate(
        const LargeChunkCoord& large_coord,
        const ChunkCoord& chunk_coord,
        std::uint64_t recorded_tick);
    void RemoveLargeChunkFromEvictionRing(const LargeChunkCoord& large_coord);
    [[nodiscard]] bool RefillEvictionCandidatesBounded();
    [[nodiscard]] bool TryEvictCandidate(
        const EvictionCandidate& candidate,
        bool respect_recency,
        bool background,
        std::size_t* removed,
        std::vector<LargeChunkCoord>* maybe_empty_large_chunks);
    // Recorded tick of the next eviction candidate of this store, refilling
    // the candidate list when it is used up; std::nullopt when this store has
    // no evictable chunk.
    [[nodiscard]] std::optional<std::uint64_t> PeekEvictionCandidateTick();
    [[nodiscard]] bool PopEvictionCandidate(EvictionCandidate* candidate);
    // Bookkeeping after an eviction pass removed `removed` chunks of this
    // store: counters and the large chunks the pass may have emptied.
    void FinishEvictedChunks(
        std::size_t removed,
        std::vector<LargeChunkCoord> maybe_empty_large_chunks);
    // Brings the cache shared through resources_ back under its budget by
    // evicting the coldest chunks of any store sharing it.
    void MaybeEvictChunks(bool background = false);
    void RequestEviction();

    [[nodiscard]] std::shared_ptr<RegularChunk> TryGetLoadedChunk(const ChunkCoord& chunk_coord) const;
    // Whether the chunk has a present block; fills `out` (payload,
    // presence, version, and the values with `with_vars`) unless it is null.
    // With `snapshot`, as of it.
    [[nodiscard]] bool ReadPopulatedChunkStateNoCache(
        const ChunkCoord& chunk_coord,
        ChunkRangeEntry* out,
        bool with_vars,
        const TxnSnapshot* snapshot = nullptr, bool include_empty = false, bool identity_only = false);
    // `vars_problem` receives WalReplayResult::vars_problem (empty when the
    // values are consistent).
    [[nodiscard]] bool ReadPopulatedChunkStateFromDisk(
        const ChunkCoord& chunk_coord,
        ChunkRangeEntry* out,
        bool with_vars,
        std::string* vars_problem, bool include_empty = false, bool identity_only = false);
    [[nodiscard]] std::size_t ChunkRangeEntryCostBytes() const noexcept;
    [[nodiscard]] std::shared_ptr<ChunkCoordinateIndex> CoordinateIndexForArea(const TxnSnapshot* snapshot);
    // False when `index` (from CoordinateIndexForArea) shows the chunk had no
    // populated state at `snapshot`, or now when `snapshot` is null; the
    // caller then skips reading it.
    [[nodiscard]] bool AreaChunkMayBePopulated(
        const ChunkCoordinateIndex* index, const ChunkCoord& coord, const TxnSnapshot* snapshot);
    // Adds the chunk when populated. `vars_bytes` counts the values read so
    // far with `with_vars`; they and max_entries entries share the
    // response-byte limit.
    void AppendPopulatedChunkRangeEntry(
        const ChunkCoordinateIndex* index,
        const ChunkCoord& coord,
        std::size_t max_entries,
        const char* operation_name,
        bool with_vars,
        std::size_t* vars_bytes,
        std::vector<ChunkRangeEntry>* entries,
        const TxnSnapshot* snapshot,
        const TxnAreaRead* txn_read);

    // ExpireBlocks for one chunk: the blocks it deleted.
    [[nodiscard]] std::size_t ExpireChunkBlocks(const ChunkCoord& coord, const ChunkLayout::FixedColumn& column,
        std::uint64_t now_ms);
    // Issues the next version token; requires a read-write store.
    [[nodiscard]] std::uint64_t NextChunkVersion(FeedWriteGuard* writer = nullptr);
    // Commit time for a mutation of `chunk`: the wall clock in Unix ms, never
    // below a time this store instance already issued or the chunk's own
    // last commit time. Requires the chunk's exclusive lock.
    [[nodiscard]] std::uint64_t NextCommitTimeMs(const RegularChunk& chunk);
    // Loads, initializes, or migrates the persisted version clock.
    // `store_preexisting` says chunk data or bookkeeping already exists, so a
    // missing clock can be reported; only the checked initialized marker
    // proves that this store previously exposed deterministic version tokens.
    void InitializeVersionClock(bool store_preexisting, const std::error_code& inventory_error);
    // One step toward a durable ceiling above `minimum`, under `lock` on
    // version_clock_mutex_: waits for the ceiling write in flight, or writes
    // one with the mutex released. The caller checks the ceiling again.
    void AdvanceVersionClockCeilingLocked(std::unique_lock<std::mutex>& lock, std::uint64_t minimum);
    // Starts writing the range after `ceiling` on the extension thread,
    // unless a write is in flight, the ceiling moved, no range is left or
    // the store is not open for it.
    void StartVersionClockExtension(std::uint64_t ceiling);
    void StartVersionClockExtensionLocked(std::uint64_t ceiling);
    void RunVersionClockExtension(std::uint64_t ceiling) noexcept;
    // Durably writes `ceiling` to the clock record.
    void WriteVersionClockCeiling(std::uint64_t ceiling);
    void PauseVersionClockExtensionIfArmed();
    // Waits for the extension in flight and starts no other.
    void StopVersionClockExtension() noexcept;
    // Reserve space for a replicated revision without advancing the live clock.
    void ReserveReplicatedRevision(std::uint64_t revision);
    // Moves the clock past a persisted chunk revision seen at load time, so
    // tokens issued from now on are above every revision the store holds even
    // when the clock bookkeeping was lost and restarted low.
    void RaiseVersionClockAbove(std::uint64_t revision);
    // A follower's clock starts just above the revision its data holds.
    // `slot_frontier` is the highest position that the slot file can hold.
    void StartFollowerClock(std::uint64_t slot_frontier);
    // The commit identity APPLY gives CommitTransactionImpl.
    struct ReplicatedIdentity {
        std::uint64_t revision = 0U;
        std::uint64_t commit_time_ms = 0U;
        // The encoded identity of the source's cross-table commit, or empty.
        std::span<const std::uint8_t> txn{};
        // The source commit's write tag; a commit of several tables passes it
        // with the group instead.
        const std::string* tag = nullptr;
    };
    friend class CommandEngine;
    struct TxnStage;
    // Sorts the writes and checks each. Without `with_states` only the
    // coordinates are known yet.
    void ValidateTxnWrites(std::vector<TxnChunkWrite>& writes, bool with_states = true) const;
    // Checks and selects the changed chunks under their locks. With
    // `force_change` a stage that changes nothing still commits its first
    // written chunk, as with a message.
    void PlanTxnStage(TxnStage& plan, std::vector<TxnChunkWrite>& writes, const ReplicatedIdentity* replicated,
        const TxnBlockDeltas* deltas, const WriteMetadata* metadata_for_wal, bool force_change = false);
    void BuildTxnStage(TxnStage& plan, const ReplicatedIdentity* replicated, TxnBlockMemoryResource* block_memory,
        const WriteMetadata* metadata_for_wal, std::span<const std::uint8_t> txn);
    void PublishTxnStage(TxnStage& plan, TxnBlockMemoryResource* block_memory) noexcept;
    // With `source`, every table is a follower and the group keeps that
    // identity, the tables' source revisions and commit times.
    static std::string CommitTransactionGroup(TxnGroupJournal& journal, std::vector<TxnGroupTable> tables,
        std::chrono::steady_clock::time_point deadline, const CommitTxn* source);
    struct TxnGroupPlan;
    [[nodiscard]] static bool PlanTransactionGroup(TxnGroupPlan& group, std::vector<TxnGroupTable>& tables,
        std::chrono::steady_clock::time_point deadline, const WriteMetadata* metadata, bool force_change,
        const CommitTxn* source, bool managed);
    // The encoded TXN value of a commit over several tables, or empty.
    [[nodiscard]] static std::vector<std::uint8_t> TransactionGroupIdentity(const TxnGroupPlan& group,
        const std::vector<TxnGroupTable>& tables, std::uint64_t txn);
    // Commits of a replication group (managed_commit.cpp). The leader plans a
    // write and puts its whole effect in the log. Every member, the leader
    // included, then changes its tables only by applying the entry.
    static void StageManagedCommit(ReplicationWrites& writes, ManagedCommit& commit);
    // `redo` skips chunks that already have the entry's revision, after a
    // restart that kept part of it. An error leaves the tables unusable.
    // `emptied` receives the chunks that the entry left without content.
    static void ApplyManagedCommit(std::span<ChunkStore* const> stores, const WriteEntry& entry, bool redo,
        std::vector<std::pair<StoreId, ChunkCoord>>* emptied = nullptr);
    // Applies a collection with a few syncs, however many chunks it has.
    // False, with nothing changed, while a backup owns the files. A chunk that
    // has other content already, after a restart, stays as it is.
    [[nodiscard]] bool ApplyManagedCollection(const MaintenanceEntry& entry);
    // Whether the chunk is empty and its files still wait for a collection.
    // Fills in the deletion that a tombstone would keep.
    [[nodiscard]] bool UncollectedDeletion(const ChunkCoord& coord, std::uint64_t* version, std::uint64_t* commit_time_ms);
    // The revision of the chunk's content, 0 for an empty one.
    [[nodiscard]] std::uint64_t ManagedContentRevision(const ChunkCoord& coord);
    // Makes the revision of the last change that no chunk holds durable, so
    // that a restart reports the same position. One caller at a time.
    void PersistManagedPosition();
    // WalBarrier before a change that the log decided. A restart then takes every
    // earlier write and slot position of the table for durable, and a reopened
    // table reads its slots from their file.
    void MakeAppliedDurable();
    // The lowest revision a leader can give next, above every one this table
    // or an earlier owner of its name ever reported.
    [[nodiscard]] std::uint64_t ManagedRevisionFloor() const noexcept;
    // Whether the revisions of this table come from a log or a primary.
    [[nodiscard]] bool RevisionsFromLog() const noexcept { return managed_ || follower_base_.has_value(); }
    // SET BLOCK and SET CHUNK on a copy of the chunk a commit with an ID holds
    // locked, with the checks WriteBlockDecided and TransformChunkState make.
    [[nodiscard]] bool DecideBlockInState(ChunkState& state, std::int64_t x, std::int64_t y, std::int64_t z,
        bool remove, std::span<const std::size_t> block_slots, bool read_chunk_columns, std::uint64_t commit_time_ms,
        BlockWriteDecision decide) const;
    void TransformTxnChunkState(ChunkState& state, const std::function<void(ChunkState&)>& transform) const;
    void RequireRegisteredTxnSnapshot(const TxnSnapshot& snapshot) const;
    [[nodiscard]] ChunkState ReadChunkStateAt(const TxnSnapshot& snapshot, const ChunkCoord& chunk_coord,
        const detail::ChunkStoragePolicyPtr& policy);
    std::uint64_t CommitTransactionImpl(TxnSnapshot& snapshot, const std::vector<ChunkCoord>& read_set,
        std::vector<TxnChunkWrite> writes, const ReplicatedIdentity* replicated,
        std::vector<TxnTableReads> other_reads = {}, const TxnBlockDeltas* deltas = nullptr,
        TxnBlockMemoryResource* block_memory = nullptr);
    // A standalone statement reads the current states under the entire
    // lock set. Every callback runs before the durable decision.
    struct StatementGroup {
        // Each locked chunk, before the first `prepare`. Its state stays as it
        // is until the commit. Null for a statement that reads only the chunk
        // it prepares.
        std::function<void(const ChunkStore&, const ChunkCoord&, const RegularChunk&)> locked;
        // False leaves the locked chunk untouched.
        std::function<bool(const RegularChunk&, std::uint64_t, TxnChunkWrite&)> prepare;
        // Only changed chunks, after stamping and checks.
        std::function<void(const RegularChunk&, const TxnChunkWrite&)> changed;
        std::function<void(std::uint64_t, std::span<const ChunkCoord>)> reply;
    };
    // `reads` of this table and `other_reads`, without a snapshot, are locked
    // shared with the written chunks. Without any only `reply` runs.
    void CommitStatementGroup(std::vector<TxnChunkWrite> writes, const StatementGroup& group,
        const std::vector<ChunkCoord>& reads = {}, std::vector<TxnTableReads> other_reads = {});
    // Makes the new state of one locked chunk; false leaves the chunk alone.
    [[nodiscard]] bool PrepareStatementWrite(const StatementGroup& group, const RegularChunk& chunk,
        std::uint64_t commit_time_ms, TxnChunkWrite& write) const;
    template <bool Indexed>
    std::uint64_t CommitTransactionAdmitted(TxnSnapshot* snapshot, const std::vector<ChunkCoord>& read_set,
        std::vector<TxnChunkWrite> writes, const ReplicatedIdentity* replicated,
        std::vector<TxnTableReads> other_reads, const TxnBlockDeltas* deltas,
        TxnBlockMemoryResource* block_memory, bool sparse_writes, const StatementGroup* group);
    // Raises an ordinary writer's clock to its floors after recovery, durably
    // before its first token, and records the opening interval for feeds.
    void RaiseVersionClockToFloor();
    void PrimeVersionClock();
    [[nodiscard]] std::uint64_t FeedStartClock(std::uint64_t clock) const noexcept;
    [[nodiscard]] bool CanExposeRelaxedFeedRevisions() const noexcept;
    // `table_relaxed`: the manifest stores relaxed, whatever this open uses.
    void InitializeFeedRecoveryCut(std::uint64_t previous_snapshot, std::uint64_t previous_ceiling, bool table_relaxed);
    void PreserveFeedRecoveryCut(std::uint64_t ceiling);
    void WriteFeedRecoveryCeiling(std::uint64_t ceiling);
    // Called with table leases drained and WAL batches flushed, before a
    // manifest records mode `next`. A crash after that leaves no evidence that
    // the session was relaxed.
    void PreserveFeedRecoveryCutBeforeModeChange(DurabilityMode next);
    // Called before sampling a cut for a backup or an archive seal. A cut still
    // below the recovery ceiling can equal a lost revision that a client
    // holds, so this reserves one revision past it. An exhausted clock stays.
    void PassFeedRecoveryCut();
    // Called with table leases drained, before checking a name move's floor.
    [[nodiscard]] std::uint64_t VersionClockCeilingForNameMove();
    // An ordinary table taking a name needs room for a reservation above its name floor.
    static void RequireWritableNameFloor(std::uint64_t name_floor);
    // Resolves the conditional intents an earlier build left behind. This
    // build writes none.
    void RecoverConditionalRollbackIntents(bool validate_only = false);
    void EnsureIntentDirectoryPrepared(const std::filesystem::path& directory);
    // Creates the manifest of a new store, or confirms the existing one
    // still records the geometry this store opened with.
    [[nodiscard]] StoreManifest InitializeStoreManifest(const ProcessLock* bootstrap_owner, const StoreConfig& config);
    [[nodiscard]] std::uint64_t InitializeSnapshotGeneration(bool store_preexisting);
    void FinishSnapshotGenerationRecovery();
    void BeginSnapshotGenerationWrite();
    void FinishSnapshotGenerationWrite();
    void AbandonSnapshotGenerationWrite(
        bool fail_epoch) noexcept;
    // The mapped bracket is volatile; only a clean writer close publishes
    // the durable session fence even, after all shutdown artifact writes.
    void CloseSnapshotGeneration() noexcept;
    // Fail-closed durability guard. When a rollback or durability step cannot
    // be completed, the store is poisoned so it stops accepting mutations and
    // barriers rather than continuing to serve while on-disk state may be
    // inconsistent with acknowledged results.
    void PoisonDurability(std::string reason) noexcept;
    void ThrowIfDurabilityPoisoned() const;
    [[nodiscard]] std::unique_ptr<TxnSnapshot> RegisterTxnSnapshot(std::chrono::steady_clock::time_point deadline);
    [[nodiscard]] bool SnapshotGenerationFailed() const;

    [[nodiscard]] ChunkMutationResult TransformChunkStateImpl(
        const ChunkCoord& coord, std::optional<std::uint64_t> expected_version, bool if_absent,
        const std::function<void(ChunkState&)>& transform, bool conditional);
    // The conditional write path (IF VERSION, IF ABSENT, CAS and chunk
    // transformations): makes the chunk's earlier acknowledged writes durable
    // in every mode, then commits by appending one WAL frame. In relaxed mode
    // the frame may stay batched (docs/design/PERSISTENCE.md).
    template <bool Indexed>
    [[nodiscard]] bool ApplyFullChunkStateLocked(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& chunk,
        std::vector<std::uint8_t> new_payload,
        std::vector<std::uint8_t> new_presence,
        VarUpdate var_update,
        std::shared_ptr<const ChunkColumnState> chunk_columns = {}, bool force_write = false);

    void NoteUnsyncedFile(NativeFilePath path);
    void NoteUnsyncedDir(const std::filesystem::path& path);
    // Keeps the unsynced set within unsynced_limit_. Requires unsynced_mutex_.
    void LimitUnsyncedLocked();
    // Puts artifacts from an interrupted drain back into the unsynced set;
    // out of memory, it sets the overflow flag instead.
    void RestoreUnsynced(UnsyncedArtifacts drained);

    void StartMaintenanceThread();
    void StopMaintenanceThread() noexcept;
    [[nodiscard]] bool NeedsMaintenanceTask() const noexcept;
    bool MaintenanceStep();
    [[nodiscard]] bool SharedLogReclamationReady() const;
    void RequestSharedLogReclamation(bool under_pressure = false) noexcept;
    enum class WalBarrierMode { kExplicit, kReclamation, kClose };
    void ReclaimSharedLog(WalBarrierMode mode, bool under_pressure = false);
    [[nodiscard]] std::optional<std::uint64_t> RunWalBarrier(WalBarrierMode mode, bool under_pressure = false);
    [[nodiscard]] bool CanRunBackgroundEviction() const;
    [[nodiscard]] bool EnqueueBackgroundEviction(bool defer_while_stopped = false);
    enum class CheckpointQueuePolicy { kInlineOnFull, kRetainResident, kBestEffort };
    [[nodiscard]] bool EnqueueBackgroundCheckpoint(const ChunkCoord& chunk_coord, CheckpointQueuePolicy policy);
    [[nodiscard]] bool BackgroundRelaxedCheckpoints() const noexcept {
        return background_relaxed_checkpoints_;
    }
    void QueueRelaxedCheckpointLocked(const ChunkCoord& coord, RegularChunk& chunk);
    void ForgetQueuedCheckpoint(const ChunkCoord& chunk_coord);
    void WakeBackgroundCheckpoints();
    void DeferEvictedCheckpoint(const ChunkCoord& chunk_coord) noexcept;
    // The caller owns shared backup maintenance admission.
    void RunBackgroundCheckpoint(const ChunkCoord& chunk_coord) noexcept;
    // Waits, releasing `lock`, while a background checkpoint owns the
    // chunk's files. Cleanup and background paths wait without a stop.
    void AwaitChunkFilesLocked(std::unique_lock<RegularChunkMutex>& lock, const RegularChunk& chunk);
    // The same wait for a statement before its decision: a stop ends it and
    // the chunk lock's retaking after it, and throws StatementStoppedError
    // with `lock` released.
    void AwaitStatementChunkFilesLocked(std::unique_lock<RegularChunkMutex>& lock, const RegularChunk& chunk,
        std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt);
    [[nodiscard]] bool QueuedCheckpointBlocksLocked(const RegularChunk& chunk);
    void AwaitQueuedCheckpointLocked(std::unique_lock<RegularChunkMutex>& lock, const ChunkCoord& coord,
        RegularChunk& chunk, std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt);
    // Waits at the hard bound while a checkpoint is queued or owns the chunk's files.
    // At the bound after a relaxed checkpoint failure, retries or queues
    // the checkpoint and can report its error before a new mutation.
    // Pool sweeps can decline the mutation if it would wait for a queued turn.
    bool AwaitChunkBacklogLocked(std::unique_lock<RegularChunkMutex>& lock, const ChunkCoord& coord,
        const std::shared_ptr<RegularChunk>& owner, bool wait_for_queue = true);
    void AwaitBoundaryChunkFilesLocked(std::unique_lock<RegularChunkMutex>& lock, const ChunkCoord& coord,
        RegularChunk& chunk);
    void CheckChunkCheckpointFailureLocked(const ChunkCoord& coord, const std::shared_ptr<RegularChunk>& owner);
    template <typename Ready>
    void AwaitStatementCheckpointIoLocked(std::unique_lock<RegularChunkMutex>& lock, Ready ready,
        std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt);
    [[nodiscard]] bool CheckpointHardBoundReached(std::size_t updates, std::size_t wal_bytes) const noexcept;
    // Before a synced checkpoint publishes an image into `directory`. A
    // chunk directory this store has not prepared itself may have been made
    // by a preparation that failed before its parent was synced, here or in
    // an earlier process, so its parent is synced unless this call creates
    // it; a failed preparation is not recorded.
    void EnsureImageDirectoryPrepared(const std::filesystem::path& directory);

    // kConditional appends to the native WAL and syncs the cut of a rejected
    // frame in every durability mode.
    enum class WalFlushMode { kLive, kOrdinary, kConditional, kEviction, kClose };
    [[nodiscard]] NativeFilePath WalPathName(const WalPathBuffer& buffer) const noexcept;
    void FlushWalBatch(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& chunk,
        bool force_sync,
        bool allow_pool = true,
        WalFlushMode mode = WalFlushMode::kLive,
        const NativeFilePath* known_path = nullptr);
    static void SyncRemovedWalDirectory(
        NativeFilePath wal_path,
        bool inject_failure = false);
    // Before a transaction names the WAL's size as a rollback boundary, or a
    // conditional write appends after it: writes the chunk's batch with a
    // sync and, unless this process already made them durable
    // (wal_boundary_durable), syncs the chunk's image, its WAL, their
    // directory and the table directory, and drops them from the unsynced
    // set. A recovery truncating to the boundary then finds the WAL at least
    // that long, over the image it was written over, after a power loss too.
    // `own_stream` writes the batch without taking a stream from the shared
    // pool. Requires the chunk's exclusive lock.
    void MakeWalBoundaryDurableLocked(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& chunk,
        bool own_stream,
        NativeFilePath wal_path);
    // Removes `files` and `dirs` from the unsynced set for a caller that
    // syncs them itself; returns those that were in it. They stay in flight,
    // and every barrier drain includes them, until FinishForgottenUnsynced.
    [[nodiscard]] UnsyncedArtifacts ForgetUnsynced(
        std::initializer_list<NativeFilePath> files,
        std::initializer_list<std::reference_wrapper<const std::filesystem::path>> dirs);
    // Ends the caller's own sync of `forgotten`: they are no longer in
    // flight and, if `restore` is set, are tracked again.
    void FinishForgottenUnsynced(const UnsyncedArtifacts& forgotten, bool restore);
    // Adds `artifacts` to the unsynced set. Requires unsynced_mutex_.
    void InsertUnsyncedLocked(const UnsyncedArtifacts& artifacts);
    [[nodiscard]] std::uint64_t CurrentWalFileSize(
        const RegularChunk& chunk, NativeFilePath wal_path) const;
    // Truncates the chunk's WAL file back to `committed_size` bytes (removing
    // records appended by a failed mutation) and re-syncs it in synced modes.
    // A committed_size of zero removes the WAL file entirely.
    void TruncateWalTail(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& chunk,
        std::uint64_t committed_size,
        bool force_sync,
        NativeFilePath wal_path);
    void PauseCheckpointBeforeWalRemovalForTests();
    void PauseWalOpenForTests(const ChunkCoord& chunk);
    void PauseCacheForTests(CachePausePoint point, const ChunkCoord& chunk);
    void PauseWalDirPrepareForTests();
    void PauseWalBoundarySyncForTests(bool failed = false);
    void PauseWalBoundaryFailureAfterUnlockForTests();
    void NoteCheckpointPublishAttemptForTests();
    void PauseConditionalMutationForTests(
        ConditionalMutationPausePoint point);
    void PauseReadOnlySnapshotForTests(
        std::size_t collection,
        ReadOnlySnapshotArtifact artifact);
    enum class WalAppendKind { kPooledBatch, kTemporaryBatch, kTransaction };
    // The parent is prepared by the caller before reserving a pooled slot.
    void OpenWalAppendFile(
        const ChunkCoord& chunk_coord,
        WalAppendStream& stream,
        NativeFilePath path,
        bool first_create,
        WalAppendKind kind,
        bool& artifact_touched,
        std::span<const std::uint8_t> inline_header = {},
        const std::filesystem::path* known_parent = nullptr);
    void AppendWalRecords(
        WalAppendStream& stream,
        NativeFilePath path,
        std::span<const std::uint8_t> bytes,
        WalAppendKind kind);
    static void SyncWalAppend(
        NativeFilePath path,
        const std::filesystem::path* new_wal_parent);
    void EnsureWalAppendStream(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& chunk,
        NativeFilePath path,
        bool& first_create,
        std::filesystem::path& wal_parent,
        bool& artifact_touched);
    void EnsureWalParentDirectoryCached(
        const std::filesystem::path& wal_parent_path,
        bool force_refresh,
        bool durable_sync);
    void InvalidateWalParentDirectoryCache(const std::filesystem::path& wal_parent_path);
    // True when the chunk currently owns an open WAL append stream. Reads the
    // lazily allocated stream, so the caller must hold the chunk's `mutex`;
    // code that only holds the stream pool's mutex must use the
    // wal_stream_initialized flag instead.
    [[nodiscard]] static bool WalAppendStreamOpen(const RegularChunk& chunk) noexcept {
        return chunk.wal_append_stream != nullptr && chunk.wal_append_stream->is_open();
    }
    void CloseWalAppendStream(const std::shared_ptr<RegularChunk>& chunk) noexcept;
    // Under the pool's mutex: the least recently used idle stream of another
    // chunk, with its entry removed and its chunk's mutex held by this thread,
    // or null when every stream is busy.
    [[nodiscard]] std::shared_ptr<RegularChunk> TakeIdleWalStreamLocked(
        const std::shared_ptr<RegularChunk>& opening_chunk);
    // Reserves a place in the shared pool for `opening_chunk`'s stream; at
    // the cap, takes the place of the least recently used idle stream and
    // closes it. Openers are served in arrival order. Throws when the pool
    // makes no progress for kWalStreamCapacityWaitTimeout.
    void ReserveWalStreamSlot(const std::shared_ptr<RegularChunk>& opening_chunk);
    void TouchWalStreamState(const std::shared_ptr<RegularChunk>& chunk) noexcept;

    [[nodiscard]] bool FlushAllPendingWalBatches() noexcept;
    // Closes the WAL append stream of every cached chunk (shutdown).
    [[nodiscard]] bool CloseAllWalStreams() noexcept;
    [[nodiscard]] bool IsCheckpointDue(const std::shared_ptr<RegularChunk>& chunk) noexcept;

    // Shared tail of every ordinary (non-conditional) mutation. The caller
    // has already staged this mutation's delta records into chunk->wal_batch
    // (memory only). Bumps the pending counters, performs the mode-required
    // flush, and — once the flush has succeeded (the commit point) — assigns
    // the reserved version and runs the inline checkpoint, whose failure is
    // post-commit and therefore logged and retained for retry rather than
    // returned as a command error. A flush failure throws with the WAL file
    // already neutralized by FlushWalBatch's repair; the caller must then
    // restore its memory state, wal_batch, and counters.
    // The columns one block write sets (block_ops.cpp).
    struct BlockWrite;
    // Slots resolved by CommandEngine against this store's leased layout.
    struct BlockColumnValue {
        std::size_t index = 0U;
        ColumnValue value{};
    };
    [[nodiscard]] ChunkMutationResult SetBlockByIndex(std::int64_t x, std::int64_t y, std::int64_t z,
        const std::vector<BlockColumnValue>& values, std::optional<std::uint64_t> expected_version);
    void SetBlockInStateByIndex(ChunkState& state, std::int64_t x, std::int64_t y, std::int64_t z,
        const std::vector<BlockColumnValue>& values) const;
    [[nodiscard]] bool BlockExistsAtAddress(const ChunkCoord& coord, std::size_t index);
    [[nodiscard]] std::optional<std::string> ReadBlockBitsAtAddress(const ChunkCoord& coord, std::size_t index);
    void SetBlockBitsAtAddress(const ChunkCoord& coord, std::size_t index, std::string_view bits);
    [[nodiscard]] ChunkMutationResult UnsetBlockAtAddress(const ChunkCoord& coord, std::size_t index,
        std::optional<std::uint64_t> expected_version);
    template <typename Assignment>
    [[nodiscard]] ChunkMutationResult SetBlockAtAddress(const ChunkCoord& coord, std::size_t index,
        const std::vector<Assignment>& values, std::optional<std::uint64_t> expected_version);
    // The reply encoder can consume wide bits(N) as BytesValue. Typed callers get BitsValue.
    [[nodiscard]] BlockReadMetadata ReadBlockForReply(std::int64_t x, std::int64_t y, std::int64_t z, bool with_version);
    [[nodiscard]] BlockReadMetadata ReadBlockAtAddress(const ChunkCoord& coord, std::size_t index,
        bool with_version, const TxnSnapshot* snapshot = nullptr, bool packed_bits = false);
    // With `coord`, the table has checks: the block must pass them, and a
    // block that fails leaves `state` as it was.
    template <typename Assignment>
    void SetBlockInStateAtIndex(ChunkState& state, std::size_t index, const std::vector<Assignment>& values,
        const std::optional<ChunkCoord>& coord, std::vector<VarChange>* deferred = nullptr) const;
    // With `deferred`, the block's text and bytes changes are appended there
    // and `state.vars` stays as it was: an area write edits each block once
    // and merges the changes of all of a chunk's blocks in one pass.
    void SetTxnBlockInState(ChunkState& state, const ChunkCoord& coord, std::size_t index,
        const std::vector<ColumnAssignment>& values, std::vector<VarChange>* deferred = nullptr) const;
    void UnsetBlockInStateAtIndex(ChunkState& state, std::size_t index,
        std::vector<VarChange>* deferred = nullptr) const;
    [[nodiscard]] std::optional<std::vector<ColumnValue>> BlockInStateAtIndex(const ChunkState& state, std::size_t index) const;
    // This thread's BlockWrite, emptied.
    static BlockWrite& ThreadBlockWrite();
    // SET BLOCK's values of block `block_index`, checked and encoded, in this
    // thread's BlockWrite.
    template <typename Assignment>
    BlockWrite& PrepareSetBlockWrite(const std::vector<Assignment>& values, std::size_t block_index) const;
    // Adds the columns a new block takes when not given (DEFAULT, NULL or
    // zero); throws for a REQUIRED one.
    void AddNewBlockColumns(BlockWrite& write, std::size_t block_index) const;
    // Clears every column of block `block_index`, in this thread's
    // BlockWrite.
    BlockWrite& PrepareUnsetBlockWrite(std::size_t block_index) const;
    // Applies `write` to a state outside the store. With `deferred`, the
    // caller applies the text and bytes changes and checks their size.
    void ApplyBlockWriteToState(ChunkState& state, std::size_t block_index, BlockWrite& write, bool present,
        std::vector<VarChange>* deferred = nullptr) const;
    // Writes the fixed-width values and validity bits of `write` into
    // `payload`.
    static void WriteEditsToPayload(std::vector<std::uint8_t>& payload, std::size_t block_index, const BlockWrite& write);
    // This thread's buffer for bytes a write puts back.
    static std::vector<std::uint8_t>& ThreadSavedBytes();
    // Writes `write` and the block's presence as one WAL frame, or changes
    // nothing when it throws. Called with the chunk's mutex held. The write
    // issues its commit time, or takes the one a computed write read as
    // NOW() (WriteBlockDecided), given as the one value of `pinned`.
    template <bool Indexed, class... Pinned>
    void WriteBlockColumnsLocked(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& chunk,
        std::size_t block_index,
        BlockWrite& write,
        bool present,
        Pinned... pinned_commit_time_ms);
    // Writes one block of a bit-string table (`present`) or removes it
    // (`bits` all zero), as one WAL frame. Called with the chunk's mutex
    // held. The commit time as for WriteBlockColumnsLocked.
    template <bool Indexed, class... Pinned>
    void WriteBlockBitsLocked(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& regular_chunk,
        std::size_t block_index,
        std::string_view bits,
        bool present,
        Pinned... pinned_commit_time_ms);
    // The bit-string commands need a table with one bits(N) column that is
    // not NULL.
    void RequireBitStringBlocks() const;
    // While a narrowing is in progress, throws std::invalid_argument when a
    // whole-chunk write's state holds a value of that column the narrower
    // type does not, or, during a DROP NULL check, a NULL of that column;
    // `vars` are the write's text and bytes values, when it carries them.
    void RequirePendingFits(
        const std::vector<std::uint8_t>& payload,
        const std::vector<std::uint8_t>& presence,
        const ChunkVars* vars = nullptr) const;
    // During a DROP NULL check of a text or bytes column, throws
    // std::invalid_argument when a write without text and bytes values,
    // which keeps `vars`, leaves a block of `presence` without its value.
    void RequirePendingNotNullKept(const ChunkVars& vars, const std::vector<std::uint8_t>& presence) const;
    // `keep`, when it holds a state, is published to the transaction
    // history once the commit point passed. A whole-chunk write passes the
    // payload and presence it replaced: at the commit point they move into
    // `keep`, or are freed, before the inline checkpoint.
    template <bool Indexed>
    void FinishOrdinaryMutationLocked(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& chunk,
        std::size_t appended_bytes,
        std::uint64_t reserved_version,
        std::uint64_t commit_time_ms,
        FeedWriteGuard& feed,
        TxnKeep* keep,
        std::optional<std::size_t> next_present_blocks = {},
        std::vector<std::uint8_t>* replaced_payload = nullptr,
        std::vector<std::uint8_t>* replaced_presence = nullptr);
    // Called by a write under its chunk's exclusive lock after it took
    // `version` and before it changes the chunk: while a transaction is open,
    // a copy of the chunk's state to keep, tagged `version`; otherwise empty
    // (one atomic load). A whole-chunk write (`whole_chunk`) keeps the
    // payload and presence it replaces without a copy: they are moved in
    // with TxnHistory::FillPayload once the write is committed.
    [[nodiscard]] TxnKeep PrepareTxnKeepLocked(
        const ChunkCoord& chunk_coord,
        RegularChunk& chunk,
        std::uint64_t version, bool supplies_chunk_columns = false,
        bool whole_chunk = false);
    // Resolves the transaction intents a crash left (writer open).
    void RecoverTransactionIntents(bool validate_only = false);
    // Throws std::invalid_argument unless `snapshot` is of this store.
    void RequireOwnTxnSnapshot(const TxnSnapshot& snapshot) const;
    // Replaces `entry`'s state with the one `snapshot` sees when a write
    // changed the chunk after it; `entry` holds the chunk's current state,
    // read under its lock or from its files before this call.
    void ApplyTxnHistory(
        const TxnSnapshot& snapshot,
        const ChunkCoord& chunk_coord,
        bool with_vars,
        ChunkRangeEntry* entry, bool with_payload = true);
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkAreaEntriesImpl(
        const ChunkAreaSelector& selector, bool with_vars,
        const TxnSnapshot* snapshot, const TxnAreaRead* txn_read);
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRangeImpl(
        const TxnSnapshot* snapshot,
        const TxnAreaRead* txn_read,
        std::int64_t chunk_x0,
        std::int64_t chunk_y0,
        std::int64_t chunk_x1,
        std::int64_t chunk_y1,
        bool with_vars);
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRadiusImpl(
        const TxnSnapshot* snapshot,
        const TxnAreaRead* txn_read,
        std::int64_t center_x,
        std::int64_t center_y,
        std::int64_t radius_chunks,
        bool with_vars);
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRange3DImpl(
        const TxnSnapshot* snapshot, const TxnAreaRead* txn_read,
        std::int64_t x0, std::int64_t y0, std::int64_t z0,
        std::int64_t x1, std::int64_t y1, std::int64_t z1, bool with_vars);
    [[nodiscard]] std::vector<ChunkRangeEntry> ReadChunkRadius3DImpl(
        const TxnSnapshot* snapshot, const TxnAreaRead* txn_read,
        std::int64_t cx, std::int64_t cy, std::int64_t cz,
        std::int64_t radius_chunks, bool with_vars);
    // Commit helper (txn_commit.cpp), called with the chunk's lock held.
    // Appends `bytes` (a frame, after a WAL header when `new_wal`) to the
    // chunk's WAL through a stream of its own, syncs and closes it.
    void AppendTxnFrameLocked(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& chunk,
        const std::vector<std::uint8_t>& bytes,
        bool new_wal,
        bool& artifact_touched);

    // The caller holds the chunk lock.
    void MaybeCheckpointChunk(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& chunk,
        IndexCheckpoint flush_indexes,
        FeedTestHook* write_hook = nullptr);
    // A caller that fences a table can take responsibility for the diagnostic.
    enum class CheckpointFailureLog { kCheckpoint, kCaller };
    // Writes/removes the on-disk image for the chunk and drops the WAL. When
    // `out_image_committed` is non-null it is set true once the on-disk image
    // reflects the checkpoint's target state, so a caller whose atomicity
    // depends on the image can distinguish a pre-replace failure (nothing
    // committed, safe to roll back) from a post-replace durability failure.
    // A maintenance worker passes `release` (the chunk lock) while it owns
    // shared backup admission. A relaxed checkpoint of a populated chunk
    // without a feed archive temporarily drops that chunk lock and retakes
    // it before returning or propagating a failure.
    // `collect`, on a follower, is the revision of the source's collection of
    // this empty chunk; without it a follower keeps the chunk's empty image.
    // `shared` takes the syncs of an empty chunk whose tombstone is durable, and
    // whose archive is prepared where a slot needs one.
    bool CheckpointChunk(
        const ChunkCoord& chunk_coord,
        const std::shared_ptr<RegularChunk>& chunk,
        bool* out_image_committed = nullptr,
        std::unique_lock<RegularChunkMutex>* release = nullptr,
        CheckpointFailureLog failure_log = CheckpointFailureLog::kCheckpoint,
        IndexCheckpoint flush_indexes = &ChunkStore::FlushSecondaryIndexes,
        std::optional<std::uint64_t> collect = std::nullopt,
        ArchiveSyncs* shared = nullptr);
    void PublishCollectionLocked(const ChunkCoord& coord, const RegularChunk& chunk, std::optional<std::uint64_t> collect);

    void AcquireProcessLock(bool allow_multiple_processes);
    void ReleaseProcessLock() noexcept;

    // Keep the existing hot fields at their offsets and the read-mostly
    // attachment away from counters changed by ordinary writes.
    std::atomic<class ChangeFeed*> feed_{nullptr};
    std::atomic<bool> feed_slots_active_{false};
    std::atomic<bool> feed_watchers_active_{false};
    std::shared_ptr<class FeedSlots> feed_slots_;

    const bool prime_relaxed_clock_ = false;
    const bool measure_io_phases_ = false;
    std::atomic<std::uint64_t> stats_inline_checkpoint_us_{0};
    std::atomic<std::uint64_t> stats_background_checkpoint_us_{0};
    std::atomic<std::uint64_t> stats_background_checkpoint_attempts_{0};
    std::atomic<std::uint64_t> stats_checkpoint_publish_wait_us_{0};
    std::atomic<std::uint64_t> stats_wal_batch_flush_us_{0};
    std::atomic<std::uint64_t> stats_wal_batch_append_us_{0};
};

// Budgets that the stores of one process share: the number of cached chunks
// and the number of open WAL append streams (file descriptors belong to the
// process). Eviction and stream reuse pick victims across every store that
// uses the same StoreResources, ordered by one access clock.
class StoreResources {
  public:
    // max_open_wal_streams is lowered to fit the process file limit.
    StoreResources(std::size_t max_loaded_chunks, std::size_t max_open_wal_streams,
                   std::size_t maintenance_workers = 8, const ServerByteLimits& byte_limits = {});

    StoreResources(const StoreResources&) = delete;
    StoreResources& operator=(const StoreResources&) = delete;

    [[nodiscard]] std::size_t max_loaded_chunks() const noexcept { return max_loaded_chunks_; }
    [[nodiscard]] std::size_t max_open_wal_streams() const noexcept {
        return max_open_wal_streams_;
    }
    // Chunks cached by all stores.
    [[nodiscard]] std::uint64_t LoadedChunkCount() const noexcept {
        return loaded_chunks_.load(std::memory_order_relaxed);
    }
    // Memory of the chunks cached by all stores (ServerByteLimits).
    [[nodiscard]] std::uint64_t CacheBytes() const noexcept {
        return cache_bytes_->load(std::memory_order_relaxed);
    }
    // Zero when the cache has no byte limit.
    [[nodiscard]] std::size_t max_cache_bytes() const noexcept { return max_cache_bytes_; }
    // Null when the limit is off.
    [[nodiscard]] const std::shared_ptr<ServerByteBudget>& feed_budget() const noexcept { return feed_budget_; }
    [[nodiscard]] const std::shared_ptr<ServerByteBudget>& txn_history_budget() const noexcept {
        return txn_history_budget_;
    }
    [[nodiscard]] std::uint64_t LargeChunkCount() const noexcept {
        return large_chunks_count_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::size_t max_large_chunks() const noexcept { return max_large_chunks_; }
    [[nodiscard]] std::uint64_t LargeChunkRefusals() const noexcept {
        return large_chunks_refusals_.load(std::memory_order_relaxed);
    }
    // WAL append streams open in all stores.
    [[nodiscard]] std::size_t OpenWalStreamCount() const;

  private:
    friend class ChunkStore;
    friend class FeedSlots;
    friend class Table;
    friend class TableCatalog;
    friend struct ExpiryTestAccess;
    friend struct TableIndexTestAccess;

    [[nodiscard]] std::shared_ptr<MaintenancePool> MaintenanceWorkers();
    // Where expiry sweeps run. In a replication group a deletion waits for
    // its application, which can wait for a checkpoint queued on the shared
    // workers. Sweeps then have a worker of their own.
    [[nodiscard]] std::shared_ptr<MaintenancePool> ExpiryWorkers();
    const std::size_t maintenance_workers_;
    std::mutex maintenance_pool_mutex_;
    std::shared_ptr<MaintenancePool> maintenance_pool_;
    std::shared_ptr<MaintenancePool> expiry_pool_;
    // Set before any catalog stores register. Standalone stores have no catalog fence.
    std::shared_ptr<const std::atomic<bool>> catalog_fenced_{};
    // How background work writes on a member of a replication group. Set by the
    // catalog before it starts any.
    struct ManagedHooks {
        // Whether this member gives the store new revisions.
        std::function<bool(const ChunkStore&)> leading{};
        std::function<void(ChunkStore&, TxnGroupEdit&)> commit{};
        // A slot has an acknowledgement that no log entry has yet. Runs under
        // the lock of the slot records.
        std::function<void()> acknowledged{};
    };
    std::shared_ptr<const ManagedHooks> managed_hooks_{};

    struct WalStreamState {
        std::weak_ptr<ChunkStore::RegularChunk> chunk;
        const ChunkStore* owner = nullptr;
        // The entry's place in wal_stream_lru_.
        std::list<ChunkStore::RegularChunk*>::iterator lru_position;
        // A place reserved while the chunk's stream is being opened, outside
        // wal_stream_mutex_; it counts against the cap but is not idle.
        bool opening = false;
    };

    // Under wal_stream_mutex_: forgets an entry, in the map and the order.
    void EraseWalStreamLocked(
        std::unordered_map<ChunkStore::RegularChunk*, WalStreamState>::iterator entry) noexcept;

    void RegisterStore(ChunkStore* store);
    // Removes `store` from eviction, waiting for running passes, and drops
    // its chunks from the shared count.
    void UnregisterStore(ChunkStore* store) noexcept;
    // Drops whatever stream entries of `store` are left; its chunks close
    // their streams before it goes away.
    void ForgetWalStreams(const ChunkStore* store) noexcept;
    [[nodiscard]] std::uint64_t NextAccessTick() noexcept {
        return access_clock_.fetch_add(1, std::memory_order_relaxed) + 1U;
    }

    std::size_t max_loaded_chunks_;
    std::size_t max_large_chunks_;
    const std::size_t max_cache_bytes_;
    const std::shared_ptr<std::atomic<std::uint64_t>> cache_bytes_ =
        std::make_shared<std::atomic<std::uint64_t>>(0U);
    const std::shared_ptr<ServerByteBudget> feed_budget_;
    const std::shared_ptr<ServerByteBudget> txn_history_budget_;
    std::size_t max_open_wal_streams_;
    std::atomic<std::uint64_t> large_chunks_count_{0};
    std::atomic<std::uint64_t> large_chunks_refusals_{0};
    std::atomic<std::uint64_t> loaded_chunks_{0};
    std::atomic<std::uint64_t> access_clock_{0};
    // Held shared by an eviction pass, exclusively to add or remove a store,
    // so a store never leaves while a pass works on its chunks.
    mutable detail::CheckedSharedMutex stores_mutex_ = detail::MakeCheckedSharedMutex("StoreResources::stores_mutex_");
    std::vector<ChunkStore*> stores_;

    // Guards the pool. Opening a stream reserves its place under it, so the
    // shared cap holds, and opens the file after releasing it.
    mutable std::mutex wal_stream_mutex_;
    // Signalled when a place is freed or a stream registered, and when the
    // queue of openers moves.
    std::condition_variable wal_stream_cv_;
    // Openers waiting for a place are served in arrival order: each takes a
    // ticket, and only the one being served looks for a place.
    std::uint64_t wal_stream_next_ticket_ = 0;
    std::uint64_t wal_stream_serving_ticket_ = 0;
    // Tickets whose openers gave up before being served.
    std::unordered_set<std::uint64_t> wal_stream_abandoned_tickets_;
    std::size_t wal_stream_waiters_ = 0;
    // Bumped whenever a place is freed or a stream registered; a waiter
    // gives up only after a timeout without it.
    std::uint64_t wal_stream_progress_ = 0;
    // Places reserved for streams being opened; while there are any, the
    // pool is still moving.
    std::size_t wal_stream_opening_ = 0;
    // Where the last victim search stopped, so the next one goes on from
    // there instead of trying the same busy streams again.
    ChunkStore::RegularChunk* wal_stream_scan_resume_ = nullptr;
    std::unordered_map<ChunkStore::RegularChunk*, WalStreamState> open_wal_streams_;
    // The keys of open_wal_streams_, least recently used first. Touching an
    // entry moves it to the back and nothing walks the whole list on the
    // write path: an entry whose chunk is gone is dropped when it reaches
    // the front.
    std::list<ChunkStore::RegularChunk*> wal_stream_lru_;
};

}  // namespace chunkdb
