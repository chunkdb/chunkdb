#include "chunkdb/chunk_store.hpp"
#include "feed_slots.hpp"
#include "change_feed.hpp"

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunk_coordinate_index.hpp"
#include "eviction.hpp"
#include "process_lock.hpp"
#include "snapshot_generation.hpp"
#include "store_manifest.hpp"
#include "table_indexes.hpp"
#include "commit_owner_bootstrap.hpp"
#include "backup.hpp"
#include "durability_io.hpp"
#include "shared_durability_log.hpp"
#include "txn_history.hpp"
#include "wal_replay.hpp"
#include "wal_stream_pool.hpp"
#include "wal_writer.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <limits>
#include <optional>
#include <random>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <unordered_set>
#include <vector>

#include "chunkdb/bit_codec.hpp"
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

namespace chunkdb {

[[nodiscard]] std::string CanonicalPathKey(const std::filesystem::path& path) {
    // Store paths are built from the data directory, resolved once when the
    // store opens, and names the store chooses, which are never links; a
    // lexical form identifies them without asking the filesystem, so the
    // caches it keys cost no system call per WAL open or checkpoint.
    if (path.is_absolute()) {
        return path.lexically_normal().string();
    }
    std::error_code ec;
    const auto absolute = std::filesystem::absolute(path, ec);
    if (!ec) {
        return absolute.lexically_normal().string();
    }
    return path.lexically_normal().string();
}


StartupRecoveryScan ScanStartupRecovery(const std::filesystem::path& data_dir, std::uint64_t file_limit) {
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_STARTUP_INVENTORY_LOW_CAP_ONCE"))
        file_limit = std::min(file_limit, std::uint64_t{1});
    StartupRecoveryScan result;
    std::error_code exists_ec;
    if (!std::filesystem::exists(data_dir, exists_ec) || exists_ec) {
        result.scan_error = exists_ec;
        return result;
    }

    std::uint64_t examined = 0;
    const std::filesystem::recursive_directory_iterator end;
    std::error_code it_ec;
    for (std::filesystem::recursive_directory_iterator it(data_dir, it_ec);
         it != end && !it_ec;
         it.increment(it_ec)) {
        // Only chunkdb's own entries; others may not even be readable.
        if (it.depth() == 0 && !IsStoreEntryName(it->path().filename().string())) {
            it.disable_recursion_pending();
            continue;
        }
        std::error_code status_ec;
        const bool regular = it->is_regular_file(status_ec);
        if (status_ec) {
            result.scan_error = status_ec;
            break;
        }
        if (!regular) {
            continue;
        }
        if (examined >= file_limit) {
            result.scan_capped = true;
            break;
        }
        ++examined;
        const auto ext = it->path().extension();
        if (ext == ".wal") {
            ++result.wal_files;
        } else if (ext == ".chk") {
            ++result.checkpoint_files;
        }
    }
    if (it_ec && !result.scan_error) result.scan_error = it_ec;
    return result;
}

namespace {
// Returns the store manifest, or std::nullopt when `data_dir` may be
// initialized as a new store. Throws when it holds chunkdb state without a
// manifest, or when read-only mode finds no manifest.
std::optional<StoreManifest> ReadManifestOrRequireNewStore(
    const std::filesystem::path& data_dir,
    AccessMode access_mode, std::uint8_t dims) {
    auto manifest = ReadStoreManifest(data_dir);
    if (const auto pending = CommitOwnerBootstrap::PendingStandaloneManifest(data_dir, access_mode)) return pending;
    if (manifest.has_value()) {
        return manifest;
    }
    if (access_mode == AccessMode::kReadOnly) {
        throw std::runtime_error(
            "store directory " + data_dir.string() + " has no " +
            std::string(kStoreManifestFileName) +
            "; read-only mode opens only an initialized store");
    }
    if (const auto entry = FindStoreEntry(data_dir)) {
        // A concurrent first start (possible without the writer lock) may
        // have published its manifest after the read above.
        manifest = ReadStoreManifest(data_dir);
        if (manifest.has_value()) {
            return manifest;
        }
        if (CommitOwnerBootstrap::UnpublishedEmptyIdentity(data_dir, dims)) return {};
        throw std::runtime_error(
            "store directory " + data_dir.string() + " has no " +
            std::string(kStoreManifestFileName) + " but holds chunkdb data (found '" +
            *entry + "'): it is not a table of this chunkdb build (written by an older "
            "build, or a data directory rather than a table)");
    }
    return std::nullopt;
}

FeatureFlags StoreOpenFeatures(const StoreConfig& config, const StoreManifest& manifest) {
    if ((manifest.features.incompat & kFeatureSharedDurabilityLog) != 0U) {
        if (manifest.follower)
            throw std::invalid_argument("follower tables cannot use shared_durability_log; APPLY requires native WAL durability");
        if (config.wal_archive)
            throw std::invalid_argument("WAL archiving cannot open tables with shared_durability_log; archive seals require native WAL ranges");
        RequireCompatibleTableOptions(manifest.features, DecodeTableOptions(manifest.options));
        if (config.access_mode == AccessMode::kReadOnly ||
            (!config.allow_multiple_processes && (config.acquire_process_lock || config.bootstrap_process_lock) &&
                config.durability_mode != DurabilityMode::kRelaxed))
            return kKnownFeatures;
    }
    return kCommonOpenFeatures;
}

// Chooses the geometry a store opens with before anything on disk is touched,
// so a refused open leaves the data directory exactly as it was. The writer
// lock is not held yet; InitializeStoreManifest repeats the check under it.
Geometry OpenStoreGeometry(const StoreConfig& config, const CommitOwnerStoreAdmission* admission) {
    if (config.data_dir.empty()) {
        throw std::invalid_argument("data_dir must not be empty");
    }
    RequireNotBackupDirectory(config.data_dir, config.access_mode);
    const auto manifest = admission ? std::optional<StoreManifest>(admission->manifest()) :
        ReadManifestOrRequireNewStore(config.data_dir, config.access_mode, config.geometry.dims);
    if (!manifest.has_value()) {
        const auto schema = config.schema ? *config.schema : SingleBitsColumnSchema(config.geometry.block_bits);
        if (const auto reason = UnsupportedSchemaReason(schema); !reason.empty()) {
            throw std::invalid_argument(reason);
        }
        auto geometry = config.chunk_schema ? Geometry(config.geometry, schema, *config.chunk_schema) :
                                              Geometry(config.geometry, schema);
        return geometry;
    }
    RequireOpenableFeatures(manifest->features, config.access_mode, StoreOpenFeatures(config, *manifest));
    if (const auto reason = UnsupportedSchemaReason(manifest->schema); !reason.empty()) {
        throw std::runtime_error("table " + config.data_dir.string() + " cannot be opened: " + reason);
    }
    if (config.schema.has_value() && *config.schema != manifest->schema) {
        throw std::runtime_error(
            "data directory " + config.data_dir.string() +
            " was created with different columns; omit the schema or pass the stored one");
    }
    if (config.chunk_schema && *config.chunk_schema != *manifest->chunk_schema)
        throw std::runtime_error("data directory was created with different chunk columns");

    const auto& stored = manifest->geometry;
    const auto& requested = config.geometry;
    const std::uint32_t fields = config.geometry_fields;
    std::string mismatches;
    const auto check = [&](GeometryField field, const char* name,
                           std::uint32_t stored_value, std::uint32_t requested_value) {
        if ((fields & field) != 0U && stored_value != requested_value) {
            mismatches += std::string(mismatches.empty() ? "" : ", ") + name + " " +
                          std::to_string(requested_value) + " (stored " +
                          std::to_string(stored_value) + ")";
        }
    };
    check(kGeometryLargeChunkWidth, "large_chunk_width",
          stored.large_chunk_width_chunks, requested.large_chunk_width_chunks);
    check(kGeometryLargeChunkHeight, "large_chunk_height",
          stored.large_chunk_height_chunks, requested.large_chunk_height_chunks);
    check(kGeometryChunkWidth, "chunk_width",
          stored.chunk_width_blocks, requested.chunk_width_blocks);
    check(kGeometryChunkHeight, "chunk_height",
          stored.chunk_height_blocks, requested.chunk_height_blocks);
    check(kGeometryBlockBits, "block_bits", stored.block_bits, requested.block_bits);
    check(kGeometryDimensions, "dims", stored.dims, requested.dims);
    check(kGeometryLargeChunkDepth, "large_chunk_depth", stored.large_chunk_depth_chunks, requested.large_chunk_depth_chunks);
    check(kGeometryChunkDepth, "chunk_depth", stored.chunk_depth_blocks, requested.chunk_depth_blocks);
    if (!mismatches.empty()) {
        throw std::runtime_error(
            "data directory " + config.data_dir.string() +
            " was created with a different geometry: requested " + mismatches +
            "; stored geometry is " + DescribeGeometry(stored) +
            ". Geometry is fixed when a store is created: omit the geometry "
            "settings or pass the stored values");
    }
    auto geometry = Geometry(stored, manifest->schema, *manifest->chunk_schema);
    return geometry;
}
}  // namespace

std::uint64_t CurrentProcessIdValue() {
#ifdef _WIN32
    return static_cast<std::uint64_t>(GetCurrentProcessId());
#else
    return static_cast<std::uint64_t>(::getpid());
#endif
}

#ifdef CHUNKDB_FAILPOINTS
namespace {
std::atomic<std::uint64_t (*)()> unix_millis_clock_for_tests{nullptr};
}  // namespace

void SetUnixMillisClockForTests(std::uint64_t (*clock)()) noexcept {
    unix_millis_clock_for_tests.store(clock, std::memory_order_release);
}
#endif

std::uint64_t UnixMillisNow() {
#ifdef CHUNKDB_FAILPOINTS
    if (auto* clock = unix_millis_clock_for_tests.load(std::memory_order_acquire)) return clock();
#endif
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(now).count());
}

std::vector<bool> VarChangedBlocks(const ChunkVars& before, const VarUpdate& update, std::size_t blocks) {
    if (update.replace) return VarChangedBlocks(before, *update.replace, blocks);
    std::vector<bool> changed(blocks, false);
    for (const auto& change : update.changes) {
        const auto current = before.Find(change.key);
        const bool same = change.value ? current && std::equal(current->begin(), current->end(),
                                                               change.value->begin(), change.value->end())
                                       : !current;
        if (!same && change.key.block_index < blocks) changed[change.key.block_index] = true;
    }
    return changed;
}

std::vector<bool> VarChangedBlocks(const ChunkVars& before, const ChunkVars& after, std::size_t blocks) {
    std::vector<bool> changed(blocks, false);
    const auto mark = [&](const VarKey& key) {
        if (key.block_index < blocks) changed[key.block_index] = true;
    };
    auto left = before.begin();
    auto right = after.begin();
    while (left != before.end() || right != after.end()) {
        if (right == after.end() || (left != before.end() && (*left).key < (*right).key)) {
            mark((*left++).key);
        } else if (left == before.end() || (*right).key < (*left).key) {
            mark((*right++).key);
        } else {
            const auto a = *left++;
            const auto b = *right++;
            if (!std::equal(a.value.begin(), a.value.end(), b.value.begin(), b.value.end())) mark(a.key);
        }
    }
    return changed;
}

std::int64_t FloorDiv(std::int64_t value, std::int64_t divisor) {
    if (divisor <= 0) {
        throw std::invalid_argument("divisor must be > 0");
    }
    std::int64_t q = value / divisor;
    const std::int64_t r = value % divisor;
    if (r != 0 && ((r < 0) != (divisor < 0))) {
        --q;
    }
    return q;
}

bool ConsumeFailpointEnv(const char* key) {
    if constexpr (!kFailpointsCompiled) {
        (void)key;
        return false;
    }
    const char* value = std::getenv(key);
    if (value == nullptr || value[0] == '\0') {
        return false;
    }
#ifdef _WIN32
    (void)_putenv_s(key, "");
#else
    (void)unsetenv(key);
#endif
    return true;
}

void ExitAbruptly(int code) noexcept {
#ifdef _WIN32
    // std::_Exit ends in ExitProcess, which terminates the other threads
    // wherever they are and then runs DLL detach in this thread: C runtime
    // stream flushes and thread library cleanup. A lock a terminated thread
    // held stays held, and that cleanup can wait for it forever.
    // TerminateProcess runs neither. Waiting on this process returns only if
    // the termination failed to end this thread.
    if (TerminateProcess(GetCurrentProcess(), static_cast<UINT>(code)) != 0)
        (void)WaitForSingleObject(GetCurrentProcess(), INFINITE);
    std::abort();
#else
    std::_Exit(code);
#endif
}

[[nodiscard]] std::chrono::milliseconds ConsumeFailpointDelayMs(const char* key) {
    if constexpr (!kFailpointsCompiled) {
        (void)key;
        return std::chrono::milliseconds(0);
    }
    const char* value = std::getenv(key);
    if (value == nullptr || value[0] == '\0') {
        return std::chrono::milliseconds(0);
    }

    std::uint64_t delay_ms = 0;
    try {
        std::size_t consumed = 0;
        delay_ms = static_cast<std::uint64_t>(std::stoull(value, &consumed, 10));
        if (consumed != std::strlen(value)) {
            delay_ms = 0;
        }
    } catch (...) {
        delay_ms = 0;
    }
#ifdef _WIN32
    (void)_putenv_s(key, "");
#else
    (void)unsetenv(key);
#endif
    return std::chrono::milliseconds(delay_ms);
}


DurabilityMode ParseDurabilityMode(std::string_view text) {
    if (text == "relaxed") {
        return DurabilityMode::kRelaxed;
    }
    if (text == "fsync-wal") {
        return DurabilityMode::kFsyncWal;
    }
    if (text == "fsync-checkpoint") {
        return DurabilityMode::kFsyncCheckpoint;
    }
    throw std::invalid_argument(
        "invalid durability mode: " + std::string(text) +
        " (expected relaxed|fsync-wal|fsync-checkpoint)");
}

const char* DurabilityModeName(DurabilityMode mode) noexcept {
    switch (mode) {
        case DurabilityMode::kRelaxed:
            return "relaxed";
        case DurabilityMode::kFsyncWal:
            return "fsync-wal";
        case DurabilityMode::kFsyncCheckpoint:
            return "fsync-checkpoint";
    }
    return "unknown";
}

const char* AccessModeName(AccessMode mode) noexcept {
    switch (mode) {
        case AccessMode::kReadWrite:
            return "read-write";
        case AccessMode::kReadOnly:
            return "read-only";
    }
    return "unknown";
}

CheckpointCompression ParseCheckpointCompression(std::string_view text) {
    if (text == "none") {
        return CheckpointCompression::kNone;
    }
    if (text == "zrle") {
        return CheckpointCompression::kZrle;
    }
    throw std::invalid_argument(
        "invalid checkpoint compression: " + std::string(text) + " (expected none|zrle)");
}

const char* CheckpointCompressionName(CheckpointCompression compression) noexcept {
    switch (compression) {
        case CheckpointCompression::kNone:
            return "none";
        case CheckpointCompression::kZrle:
            return "zrle";
    }
    return "unknown";
}

ChunkStore::ChunkStore(StoreConfig config)
    : query_limits_(config.query_limits),
      owner_admission_(CommitOwnerBootstrap::BeginStoreAdmission(config)),
      geometry_(OpenStoreGeometry(config, owner_admission_.get())),
      data_dir_(std::move(config.data_dir)),
      durability_mode_(config.durability_mode),
      access_mode_(config.access_mode),
      allow_multiple_processes_(config.allow_multiple_processes),
      checkpoint_update_interval_(config.checkpoint_update_interval),
      checkpoint_wal_bytes_(config.checkpoint_wal_bytes),
      wal_group_commit_updates_(config.wal_group_commit_updates),
      checkpoint_compression_(config.checkpoint_compression),
      var_max_chunk_bytes_(config.var_max_chunk_bytes),
      resources_(
          config.resources != nullptr
              ? std::move(config.resources)
              : std::make_shared<StoreResources>(
                    config.max_loaded_chunks, config.max_open_wal_streams, config.maintenance_workers,
                    config.byte_limits)),
      acquire_process_lock_(config.acquire_process_lock),
      initial_version_floor_(config.initial_version_floor),
      background_maintenance_(config.background_maintenance),
      background_relaxed_checkpoints_(config.durability_mode == DurabilityMode::kRelaxed &&
          config.background_relaxed_checkpoints.value_or(config.background_maintenance)),
      background_checkpoint_queue_limit_(config.background_checkpoint_queue_limit),
      prime_relaxed_clock_(config.prime_relaxed_clock &&
          config.durability_mode == DurabilityMode::kRelaxed),
      measure_io_phases_(config.measure_io_phases) {
    RequireValidQueryLimits(query_limits_);
    if (access_mode_ == AccessMode::kReadWrite)
        durability_sync_state_ = std::make_unique<DurabilitySyncState>(durability_poisoned_);
    if (config.measure_wal_durability && access_mode_ == AccessMode::kReadWrite)
        wal_durability_timing_ = std::make_unique<WalDurabilityTiming>();
    write_producers_ = std::make_shared<FeedProducerRegistry>();
    if (data_dir_.empty()) {
        throw std::invalid_argument("data_dir must not be empty");
    }
    // The configured root may be an alias; child paths remain symlink-free.
    data_dir_ = std::filesystem::weakly_canonical(data_dir_);
#ifdef _WIN32
    data_dir_narrow_ = data_dir_.string();
#endif
    if (checkpoint_update_interval_ == 0) {
        throw std::invalid_argument("checkpoint_update_interval must be > 0");
    }
    if (checkpoint_wal_bytes_ == 0) {
        throw std::invalid_argument("checkpoint_wal_bytes must be > 0");
    }
    if (wal_group_commit_updates_ == 0) {
        throw std::invalid_argument("wal_group_commit_updates must be > 0");
    }
    if ((background_maintenance_ || BackgroundRelaxedCheckpoints()) && background_checkpoint_queue_limit_ == 0) {
        throw std::invalid_argument("background_checkpoint_queue_limit must be > 0");
    }
    RequireValidVarLimit(var_max_chunk_bytes_);
    if (config.txn_history_bytes == 0) {
        throw std::invalid_argument("txn_history_bytes must be > 0");
    }
    txn_history_ = std::make_shared<TxnHistory>(config.txn_history_bytes, resources_->txn_history_budget());
    live_chunk_instances_->cache_bytes = resources_->cache_bytes_;


    const auto recovery_start = std::chrono::steady_clock::now();
    const auto startup_scan = ScanStartupRecovery(data_dir_);

    // Decide, before this process creates any artifact, whether the store was
    // already initialized. The explicit initialized marker is written only
    // after the first valid version record. A lock directory alone is not
    // sufficient evidence because lock bootstrap precedes version
    // initialization and may survive a crash or failed constructor.
    bool store_preexisting =
        startup_scan.wal_files > 0 || startup_scan.checkpoint_files > 0 ||
        startup_scan.scan_capped;
    {
        std::error_code marker_ec;
        if (std::filesystem::exists(data_dir_ / "chunkdb.version", marker_ec) || marker_ec) {
            store_preexisting = true;
        }
        std::error_code initialized_ec;
        if (std::filesystem::exists(
                data_dir_ / ".chunkdb.initialized", initialized_ec) ||
            initialized_ec) {
            store_preexisting = true;
        }
        std::error_code recovery_ec;
        if (std::filesystem::exists(data_dir_ / kFeedRecoveryFileName, recovery_ec) || recovery_ec) {
            store_preexisting = true;
        }
    }

    if (access_mode_ == AccessMode::kReadWrite) {
        EnsureWriterDataDirectory(StoreManifestPath(data_dir_));
    } else {
        std::error_code data_dir_ec;
        const auto data_dir_status =
            std::filesystem::status(data_dir_, data_dir_ec);
        if (data_dir_ec ||
            !std::filesystem::is_directory(data_dir_status)) {
            throw std::runtime_error(
                "read-only data directory is unavailable: " +
                data_dir_.string() +
                (data_dir_ec
                     ? " (" + data_dir_ec.message() + ")"
                     : std::string()));
        }
    }
    AcquireProcessLock(config.allow_multiple_processes);
    RequireNoPendingNativeWalConversion(data_dir_);
    std::unique_ptr<ProcessLock> bootstrap_lock;
    const auto* bootstrap_owner = process_lock_ ? process_lock_.get() : config.bootstrap_process_lock;
    if (access_mode_ == AccessMode::kReadWrite && !owner_admission_ && !bootstrap_owner &&
        (!ReadStoreManifest(data_dir_) || CommitOwnerBootstrap::ReadPending(data_dir_))) {
        try {
            bootstrap_lock = std::make_unique<ProcessLock>(data_dir_);
            bootstrap_owner = bootstrap_lock.get();
        } catch (const std::runtime_error&) {
            // Another writer, such as one of a shared-writer store, holds the
            // lock while it creates the store: open what it published, as an
            // initialization that lost the race did before owners existed.
            if (!ReadStoreManifest(data_dir_) || CommitOwnerBootstrap::ReadPending(data_dir_)) throw;
        }
    }
    try {
        // Coordination locks live in the existing lock namespace, excluded
        // from legacy artifact detection. Own the table before manifest temp
        // cleanup/publication even when the catalog process guard is disabled.
        if (access_mode_ == AccessMode::kReadWrite) {
            snapshot_generation_mapping_ =
                std::make_unique<SnapshotGenerationMapping>(data_dir_);
        }
        // Initialize the checked inventory and manifest before chunk data.
        const auto manifest = InitializeStoreManifest(bootstrap_owner, config);
        const bool marked = (features_.incompat & kFeatureSharedDurabilityLog) != 0U;
        const bool recover_shared_log = marked && access_mode_ == AccessMode::kReadWrite;
        if (!marked && access_mode_ == AccessMode::kReadWrite && !allow_multiple_processes_ && bootstrap_owner)
            RemoveSharedDurabilityPreparation(data_dir_, manifest.store_id, manifest.geometry.dims);
        if (access_mode_ == AccessMode::kReadWrite && allow_multiple_processes_ && !manifest.indexes.empty())
            throw std::invalid_argument("secondary indexes require a single writer");
        if (owner_admission_) {
            commit_owner_context_ = owner_admission_->owner();
        } else if ((features_.incompat & kFeatureCommitGroups) != 0U) {
            StoreConfig owner_config;
            owner_config.data_dir = data_dir_; owner_config.access_mode = access_mode_;
            owner_admission_ = CommitOwnerBootstrap::BeginStoreAdmission(owner_config);
            commit_owner_context_ = owner_admission_->owner();
        }
        if (access_mode_ != AccessMode::kReadOnly)
            CleanupAtomicTmpArtifacts(StoreManifestPath(data_dir_));
        // Slots refuse multi-process writers before recovery can change any
        // artifact. Read-only opening only inspects their checked metadata.
        const auto slots = ReadFeedSlotRecords(data_dir_, store_id_, geometry_.dims());
        if ((slots || std::filesystem::exists(data_dir_ / kFeedArchiveDirName)) && (features_.incompat & kFeatureFeedSlots) == 0U)
            throw std::runtime_error("chunkdb.slots requires the feed slots storage feature");
        if (slots && slots->filter_format && (features_.incompat & kFeatureSlotFilters) == 0U)
            throw std::runtime_error("chunkdb.slots filters require the slot filters storage feature");
        if (slots && slots->partition_format && (features_.incompat & kFeatureSlotPartitions) == 0U)
            throw std::runtime_error("chunkdb.slots partitions require the slot partitions storage feature");
        if (config.allow_multiple_processes && slots &&
            std::any_of(slots->slots.begin(), slots->slots.end(), [](const auto& slot) { return !slot.lost; }))
            throw std::invalid_argument("feed slots require a single-process table");
        const auto prepare_native_recovery = [&] {
            if (access_mode_ == AccessMode::kReadWrite) FeedSlots::ValidateRecoveryAliases(*this);
            PrepareCoordinateIndex();
            RecoverTransactionIntents(true);
            RecoverConditionalRollbackIntents(true);
        };
        // With no shared redo, validate native evidence before publishing an
        // odd recovery generation, preserving read-only inspection on refusal.
        if (!recover_shared_log) prepare_native_recovery();
        InitializeVersionClock(store_preexisting, startup_scan.scan_error);
        // The last session issued tokens only below this ceiling. Sample it
        // before priming reserves a range for the new one.
        const auto previous_ceiling = version_clock_ceiling_.load(std::memory_order_relaxed);
        if (prime_relaxed_clock_ && access_mode_ == AccessMode::kReadWrite && !RevisionsFromLog()) {
            // Reserving tokens changes no chunk artifacts. Do it before an
            // I/O failure could strand a clean table in an odd session.
            PrimeVersionClock();
        }
        const auto previous_snapshot = InitializeSnapshotGeneration(store_preexisting);
        InitializeFeedRecoveryCut(previous_snapshot, previous_ceiling,
            DecodeTableOptions(manifest.options).durability_mode == DurabilityMode::kRelaxed);
        if (recover_shared_log) {
            const ScopedDurabilitySync sync_scope(durability_sync_state_.get());
            shared_durability_log_ = std::make_unique<SharedDurabilityLog>(
                data_dir_, geometry_, store_id_, features_, durability_poisoned_,
                stats_wal_batch_syncs_, stats_wal_batch_synced_updates_, previous_snapshot,
                [this] { RequestSharedLogReclamation(); }, wal_durability_timing_.get(),
                !DecodeTableOptions(manifest.options).max_disk_bytes, config.shared_durability_segment_bytes);
            prepare_native_recovery();
        }
        // A managed table writes its WAL without a sync, and the log can
        // redo it only from a durable image.
        if (access_mode_ == AccessMode::kReadWrite && (store_preexisting || managed_)) {
            // Persist the barrier durability floor conservatively across
            // restart without another fragile bookkeeping file: every
            // previously initialized store uses durable checkpoint
            // replacement from this point forward.
            barrier_durability_floor_.store(true, std::memory_order_release);
            // A process crash or a failed reopen can leave readable WALs
            // and images without the previous writer's list of dirty paths.
            recovery_sweep_pending_ = true;
        }
        RecoverConditionalRollbackIntents();
        RecoverTransactionIntents();
        if (access_mode_ == AccessMode::kReadWrite) {
            // A process may have unlinked a rollback intent and stopped
            // before syncing the directory. Even an empty scan must settle
            // that unlink before a later append can reuse the WAL boundary.
            (void)SyncDirectoryPathIfPresent(ConditionalIntentDirectory(data_dir_));
        }
        InitializeCoordinateIndex();
        // Recover the primary's exact position on a follower. Ordinary tables
        // raise their clocks to the local floors after recovering all revisions.
        if (RevisionsFromLog()) {
            StartFollowerClock();
        } else {
            RaiseVersionClockToFloor();
        }
        InitializeSecondaryIndexes(manifest);
        FinishSnapshotGenerationRecovery();
        feed_slots_ = std::make_shared<FeedSlots>(*this, config.slot_max_bytes, config.slot_sync_interval,
            config.slot_sync_interval_explicit, config.wal_archive && access_mode_ == AccessMode::kReadWrite);
        if (shared_durability_log_) {
            const ScopedDurabilitySync sync_scope(durability_sync_state_.get());
            shared_durability_log_->PublishRecovered(version_clock_.load(std::memory_order_relaxed) - 1U);
        }
    } catch (...) {
        // AcquireProcessLock starts the metadata heartbeat. A throwing
        // constructor does not run ChunkStore's destructor, so release the
        // lock explicitly before unwinding (otherwise std::thread destruction
        // would terminate the process).
        shared_durability_log_.reset();
        ReleaseProcessLock();
        throw;
    }

    const auto recovery_elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - recovery_start);
    LogMessage(
        LogLevel::kInfo,
        LogComponent::kRecovery,
        "startup recovery summary",
        {
            {"checkpoint_files", std::to_string(startup_scan.checkpoint_files)},
            {"wal_files", std::to_string(startup_scan.wal_files)},
            {"scan_capped", startup_scan.scan_capped ? "true" : "false"},
            {"scan_error", std::to_string(startup_scan.scan_error.value())},
            {"replay_mode", "lazy-on-load"},
            {"elapsed_ms", std::to_string(recovery_elapsed_ms.count())},
        });
    LogMessage(
        LogLevel::kInfo,
        LogComponent::kStore,
        "store initialized",
        {
            {"data_dir", data_dir_.string()},
            {"store_id", StoreIdHex(store_id_)},
            {"geometry", DescribeGeometry(geometry_.config())},
            {"durability_mode", DurabilityModeName(durability_mode_)},
            {"access_mode", AccessModeName(access_mode_)},
            {"max_loaded_chunks", std::to_string(resources_->max_loaded_chunks())},
            {"max_open_wal_streams", std::to_string(resources_->max_open_wal_streams())},
            {"background_maintenance", background_maintenance_ ? "on" : "off"},
            {"background_relaxed_checkpoints", BackgroundRelaxedCheckpoints() ? "on" : "off"},
        });

    owner_admission_.reset();
    resources_->RegisterStore(this);
    if (NeedsMaintenanceTask()) {
        try {
            StartMaintenanceThread();
        } catch (...) {
            resources_->UnregisterStore(this);
            shared_durability_log_.reset();
            ReleaseProcessLock();
            throw;
        }
    }
    if (access_mode_ != AccessMode::kReadOnly) {
        // Last, so no extension thread outlives a constructor that throws.
        std::lock_guard lock(version_clock_mutex_);
        version_clock_early_extensions_ = true;
    }
}

StoreManifest ChunkStore::InitializeStoreManifest(const ProcessLock* bootstrap_owner, const StoreConfig& config) {
    const auto manifest_path = StoreManifestPath(data_dir_);
    const auto pending = CommitOwnerBootstrap::ReadPending(data_dir_);
    auto manifest = owner_admission_ ? std::optional<StoreManifest>(owner_admission_->ReadCurrentManifest()) :
        ReadManifestOrRequireNewStore(data_dir_, access_mode_, geometry_.dims());
    if (!manifest.has_value() || pending) {
        if (!bootstrap_owner) throw std::runtime_error("initial owner creation requires its exclusive bootstrap lock");
        const auto unpublished_id = pending ? std::optional<StoreId>{} :
            CommitOwnerBootstrap::UnpublishedEmptyIdentity(data_dir_, geometry_.dims());
        const TableOptions options{
            .durability_mode = durability_mode_,
            .checkpoint_update_interval = checkpoint_update_interval_,
            .checkpoint_wal_bytes = checkpoint_wal_bytes_,
            .wal_group_commit_updates = wal_group_commit_updates_,
            .checkpoint_compression = checkpoint_compression_,
            .var_max_chunk_bytes = var_max_chunk_bytes_,
        };
        const StoreManifest created{
            .features = kTableBaselineFeatures,
            .geometry = geometry_.config(),
            .store_id = pending ? manifest->store_id : (unpublished_id ? *unpublished_id : NewStoreId()),
            .options = EncodeTableOptions(options),
            .schema = geometry_.layout().schema(),
            .chunk_schema = geometry_.chunk_schema(),
        };
        manifest = CommitOwnerBootstrap::InitializeStandalone(data_dir_, created, geometry_, *bootstrap_owner);
    }
    RequireOpenableFeatures(manifest->features, access_mode_, StoreOpenFeatures(config, *manifest));
    if (!SameGeometry(manifest->geometry, geometry_.config())) {
        throw std::runtime_error(
            "store manifest " + manifest_path.string() +
            " changed while the store was opening: it records " +
            DescribeGeometry(manifest->geometry) + ", the store opened with " +
            DescribeGeometry(geometry_.config()));
    }
    if (manifest->schema != geometry_.layout().schema() || *manifest->chunk_schema != geometry_.chunk_schema()) {
        throw std::runtime_error(
            "store manifest " + manifest_path.string() + " changed its columns while the store was opening");
    }
    store_id_ = manifest->store_id;
    lineage_ = manifest->lineage;
    follower_base_ = manifest->follower;
    managed_ = config.managed;
    name_floor_ = follower() ? 0U : manifest->name_floor;
    features_ = manifest->features;
    return std::move(*manifest);
}

bool ChunkStore::SyncUnsyncedOnClose(bool flushed) noexcept {
    // A clean close makes what this store wrote without a sync durable, as
    // FLUSH WAL does. Files an earlier process left unsynced wait for the
    // first FLUSH WAL after the next open.
    // A store that TABLESET or a failed TABLEDROP replaces hands it to the
    // new store instead.
    if (access_mode_ == AccessMode::kReadOnly || durability_poisoned_.load(std::memory_order_acquire)) {
        return false;
    }
    {
        std::lock_guard lock(unsynced_mutex_);
        if (unsynced_handover_ != nullptr) {
            return flushed && !unsynced_overflow_ && unsynced_files_.empty() && unsynced_dirs_.empty() && unsynced_swept_dirs_.empty();
        }
    }
    const char* failure_message =
        "close could not sync writes made without a sync; they may be lost on power loss";
    const auto log_failure = [this, &failure_message](const char* error) noexcept {
        try {
            LogMessage(
                LogLevel::kError,
                LogComponent::kStore,
                failure_message,
                {{"data_dir", data_dir_.string()}, {"error", error}});
        } catch (...) {
        }
    };
    try {
        if (shared_durability_log_) {
            failure_message = "close could not complete the native WAL barrier and shared log reclamation";
            ReclaimSharedLog(WalBarrierMode::kClose);
        } else {
            (void)RunWalBarrier(WalBarrierMode::kClose);
        }
        if (shared_durability_log_ && !SnapshotGenerationFailed()) {
            failure_message = "close could not publish the settled shared durability prefix";
            const ScopedDurabilitySync sync_scope(durability_sync_state_.get());
            shared_durability_log_->PublishCleanClose(
                version_clock_.load(std::memory_order_relaxed) - 1U, snapshot_generation_ + 1U);
            shared_log_close_certified_ = true;
        }
        return true;
    } catch (const std::exception& e) {
        log_failure(e.what());
    } catch (...) {
        log_failure("unknown");
    }
    return false;
}

void ChunkStore::RequireStoreStillOnDisk() const {
    const auto manifest = ReadStoreManifest(data_dir_);
    if (!manifest.has_value() || manifest->store_id != store_id_) {
        throw std::runtime_error(
            "table directory " + data_dir_.string() + " no longer holds store " + StoreIdHex(store_id_) +
            " that this reader opened: the table was dropped");
    }
}

ChunkStore::~ChunkStore() {
    maintenance_stop_.store(true, std::memory_order_release);
    if (feed_slots_) feed_slots_->Stop();
    // First, so no eviction pass of another store works on this one while it
    // shuts down. Its chunks leave the shared cache with it.
    resources_->UnregisterStore(this);
    StopMaintenanceThread();
    StopVersionClockExtension();
    // A clean close persists pending batches. Queued compactions can be
    // discarded because the next writer can replay their WALs.
    const bool flushed = FlushAllPendingWalBatches();
    const bool synced = SyncUnsyncedOnClose(flushed);
    // The stream pool is shared with other stores: give its slots back now
    // instead of when the chunks are destroyed.
    const bool drained = CloseAllWalStreams();
    resources_->ForgetWalStreams(this);
    if (drained && (!shared_durability_log_ || shared_log_close_certified_)) {
        try {
            // The even snapshot record certifies read-only coherence. Keep
            // an independent feed cut if the close could leave live writes lost.
            if (CanExposeRelaxedFeedRevisions() && !synced)
                PreserveFeedRecoveryCut(version_clock_ceiling_.load(std::memory_order_relaxed));
            CloseSnapshotGeneration();
        } catch (const std::exception& error) {
            // Leave the existing odd snapshot record as recovery evidence.
            try {
                LogMessage(LogLevel::kError, LogComponent::kStore, "cannot save the live watch recovery cut",
                    {{"data_dir", data_dir_.string()}, {"error", error.what()}});
            } catch (const std::exception&) {
                // The odd record already protects the next open.
            }
        }
    }
    {
        std::lock_guard lock(unsynced_mutex_);
        if (unsynced_handover_ != nullptr) {
            unsynced_handover_->files = std::move(unsynced_files_);
            unsynced_handover_->dirs = std::move(unsynced_dirs_);
            unsynced_handover_->swept_dirs = std::move(unsynced_swept_dirs_);
            // An incomplete list still requires a full sync after another reopen.
            unsynced_handover_->overflow = unsynced_overflow_ || recovery_sweep_pending_;
            unsynced_handover_->durability_failed_on_close = durability_poisoned_.load(std::memory_order_acquire);
            if (!drained) unsynced_handover_->durability_failed_on_close = true;
        }
    }
    snapshot_generation_mapping_.reset();
    shared_durability_log_.reset();
    ReleaseProcessLock();
}

std::size_t ChunkStore::ApproxLoadedChunkCount() const {
    return static_cast<std::size_t>(loaded_chunk_count_.load(std::memory_order_relaxed));
}

std::uint64_t ChunkStore::LoadedChunkBytes() const noexcept {
    return live_chunk_instances_->table_cache_bytes.load(std::memory_order_relaxed);
}

StoreRuntimeStats ChunkStore::RuntimeStats() const noexcept {
    const auto forced_with_data = stats_eviction_forced_wal_flushes_with_data_.load(std::memory_order_relaxed);
    const auto forced_empty = stats_eviction_forced_wal_flushes_empty_batch_.load(std::memory_order_relaxed);
    return StoreRuntimeStats{
        .evictions = stats_evictions_.load(std::memory_order_relaxed),
        .checkpoints = stats_checkpoints_.load(std::memory_order_relaxed),
        .wal_batch_flushes = stats_wal_batch_flushes_.load(std::memory_order_relaxed),
        .unique_loaded_chunks = stats_unique_loaded_chunks_.load(std::memory_order_relaxed),
        .open_wal_streams = OpenWalStreamCountForTests(),
        .eviction_snapshot_builds = stats_eviction_snapshot_builds_.load(std::memory_order_relaxed),
        .eviction_probes = stats_eviction_probes_.load(std::memory_order_relaxed),
        .eviction_no_progress_cycles = stats_eviction_no_progress_cycles_.load(std::memory_order_relaxed),
        .eviction_forced_wal_flushes = forced_with_data + forced_empty,
        .eviction_forced_wal_flushes_with_data = forced_with_data,
        .eviction_forced_wal_flushes_empty_batch = forced_empty,
        .eviction_recency_skips = stats_eviction_recency_skips_.load(std::memory_order_relaxed),
        .empty_chunk_gcs = stats_empty_chunk_gcs_.load(std::memory_order_relaxed),
        .wal_barriers = stats_wal_barriers_.load(std::memory_order_relaxed),
        .wal_barrier_full_syncs = stats_wal_barrier_full_syncs_.load(std::memory_order_relaxed),
        .background_checkpoints = stats_background_checkpoints_.load(std::memory_order_relaxed),
        .background_checkpoint_failures =
            stats_background_checkpoint_failures_.load(std::memory_order_relaxed),
        .background_queue_full_inline =
            stats_background_queue_full_inline_.load(std::memory_order_relaxed),
        .background_queue_depth =
            [this]() -> std::uint64_t {
                std::lock_guard lock(maintenance_mutex_);
                return maintenance_checkpoint_queue_.size();
            }(),
        .compressed_checkpoint_images =
            stats_compressed_checkpoint_images_.load(std::memory_order_relaxed),
        .txn_history_copies = txn_history_->CopiedStates(),
        .txn_history_copied_bytes = txn_history_->CopiedBytes(),
        .txn_history_bytes = TxnHistoryBytes(),
        .version_clock_extensions = stats_version_clock_extensions_.load(std::memory_order_relaxed),
        .version_clock_extension_us = stats_version_clock_extension_us_.load(std::memory_order_relaxed),
        .version_clock_wait_us = stats_version_clock_wait_us_.load(std::memory_order_relaxed),
        .wal_batch_syncs = stats_wal_batch_syncs_.load(std::memory_order_relaxed),
        .wal_batch_synced_updates = stats_wal_batch_synced_updates_.load(std::memory_order_relaxed),
        .wal_durability_timing = wal_durability_timing_ ? std::optional{wal_durability_timing_->Snapshot()} : std::nullopt,
        .inline_checkpoint_us = stats_inline_checkpoint_us_.load(std::memory_order_relaxed),
        .background_checkpoint_us = stats_background_checkpoint_us_.load(std::memory_order_relaxed),
        .background_checkpoint_attempts = stats_background_checkpoint_attempts_.load(std::memory_order_relaxed),
        .checkpoint_publish_wait_us = stats_checkpoint_publish_wait_us_.load(std::memory_order_relaxed),
        .wal_batch_flush_us = stats_wal_batch_flush_us_.load(std::memory_order_relaxed),
        .wal_batch_append_us = stats_wal_batch_append_us_.load(std::memory_order_relaxed),
    };
}

std::uint64_t ChunkStore::WalOpenCountForTests() const noexcept {
    return stats_wal_open_count_.load(std::memory_order_relaxed);
}

std::uint64_t ChunkStore::WalParentPrepareCountForTests() const noexcept {
    return stats_wal_parent_prepare_calls_.load(std::memory_order_relaxed);
}

std::uint64_t ChunkStore::ChunkFileProbeCountForTests() const noexcept {
    return stats_chunk_file_probes_.load(std::memory_order_relaxed);
}

std::uint64_t ChunkStore::OpenWalStreamCountForTests() const noexcept {
    std::lock_guard lock(resources_->wal_stream_mutex_);
    std::uint64_t open = 0;
    for (const auto& [_, state] : resources_->open_wal_streams_) {
        if (state.owner == this) {
            ++open;
        }
    }
    return open;
}

std::size_t ChunkStore::MaxOpenWalStreamsForTests() const noexcept {
    return resources_->max_open_wal_streams();
}

}  // namespace chunkdb
