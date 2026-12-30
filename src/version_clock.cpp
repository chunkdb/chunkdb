#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <limits>
#include <mutex>
#include <new>
#include <random>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "chunk_store_internal.hpp"
#include "checkpoint.hpp"
#include "request_storage_timing.hpp"
#include "durability_io.hpp"
#include "shared_file_input.hpp"
#include "change_feed.hpp"
#include "chunk_coordinate_index.hpp"
#include "feed_slots.hpp"
#include "chunkdb/bit_codec.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "wal_writer.hpp"

namespace chunkdb {

namespace {

[[nodiscard]] std::uint64_t MicrosecondsSince(std::chrono::steady_clock::time_point started) {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - started).count());
}

// Leave enough issued-token headroom for a slow ceiling sync during ordinary
// writes. Use the original smaller reservations near exhaustion.
constexpr std::uint64_t kRelaxedVersionClockBatch = 1U << 20U;
constexpr std::uint64_t kVersionClockBatch = 1U << 16U;
constexpr auto kLastFullVersionReservationStart =
    std::numeric_limits<std::uint64_t>::max() - kRelaxedVersionClockBatch;
constexpr auto kLastVersionReservationStart =
    std::numeric_limits<std::uint64_t>::max() - kVersionClockBatch;

constexpr std::uint64_t ReservationBatch(std::uint64_t start, DurabilityMode durability) noexcept {
    return durability == DurabilityMode::kRelaxed && start <= kLastFullVersionReservationStart
        ? kRelaxedVersionClockBatch : kVersionClockBatch;
}

constexpr std::uint64_t OpeningVersionFloor(std::uint64_t directory_floor, std::uint64_t name_floor) noexcept {
    constexpr auto max = std::numeric_limits<std::uint64_t>::max();
    return std::max(directory_floor, name_floor == max ? max : name_floor + 1U);
}

// Persisted version-clock bookkeeping format (data_dir/chunkdb.version). The
// record is exactly kVersionClockRecordSize bytes:
//   [0, 4)   magic "CKVR"
//   [4, 12)  little-endian u64 reserved ceiling (exclusive upper bound over
//            every version token this store may already have issued)
//   [12, 16) little-endian u32 CRC32 of bytes [0, 12)
// Any deviation (short, long, wrong magic, bad CRC, or a zero ceiling) is
// treated as damage, never as a fresh clock, so a lost or corrupted record can
// never silently reset the clock and reissue an already-exposed token.
constexpr std::array<std::uint8_t, 4> kVersionClockMagic = {'C', 'K', 'V', 'R'};
constexpr std::array<std::uint8_t, 4> kInitializedMarkerMagic = {'C', 'K', 'I', 'D'};

[[nodiscard]] std::vector<std::uint8_t> SerializeInitializedMarker() {
    std::vector<std::uint8_t> bytes;
    bytes.reserve(kInitializedMarkerRecordSize);
    bytes.insert(bytes.end(), kInitializedMarkerMagic.begin(), kInitializedMarkerMagic.end());
    WriteLe64(bytes, 1U);
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

[[nodiscard]] bool IsValidInitializedMarker(const std::vector<std::uint8_t>& bytes) {
    return bytes.size() == kInitializedMarkerRecordSize &&
           std::equal(kInitializedMarkerMagic.begin(), kInitializedMarkerMagic.end(), bytes.begin()) &&
           ReadLe64(bytes, 4U) == 1U &&
           ReadLe32(bytes, 12U) == Crc32(bytes.data(), 12U);
}

}  // namespace

std::vector<std::uint8_t> SerializeVersionClockRecord(std::uint64_t ceiling) {
    std::vector<std::uint8_t> bytes;
    bytes.reserve(kVersionClockRecordSize);
    bytes.insert(bytes.end(), kVersionClockMagic.begin(), kVersionClockMagic.end());
    WriteLe64(bytes, ceiling);
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

// Parses a version-clock record, returning true only for a structurally and
// checksum-valid record with a non-zero ceiling.
bool TryParseVersionClockRecord(
    const std::vector<std::uint8_t>& bytes,
    std::uint64_t* out_ceiling) {
    if (bytes.size() != kVersionClockRecordSize) {
        return false;
    }
    if (!std::equal(kVersionClockMagic.begin(), kVersionClockMagic.end(), bytes.begin())) {
        return false;
    }
    if (ReadLe32(bytes, 12U) != Crc32(bytes.data(), 12U)) {
        return false;
    }
    const std::uint64_t ceiling = ReadLe64(bytes, 4U);
    if (ceiling == 0U) {
        return false;
    }
    *out_ceiling = ceiling;
    return true;
}

namespace {
constexpr std::array<std::uint8_t, 4> kTablePositionMagic = {'C', 'K', 'P', 'O'};
}  // namespace

std::vector<std::uint8_t> SerializeTablePosition(std::uint64_t revision) {
    std::vector<std::uint8_t> bytes(kTablePositionMagic.begin(), kTablePositionMagic.end());
    WriteLe64(bytes, revision);
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

std::uint64_t ParseTablePosition(const std::vector<std::uint8_t>& bytes) {
    if (bytes.size() != kTablePositionRecordSize ||
        !std::equal(kTablePositionMagic.begin(), kTablePositionMagic.end(), bytes.begin()) ||
        ReadLe32(bytes, 12U) != Crc32(bytes.data(), 12U) ||
        ReadLe64(bytes, 4U) == std::numeric_limits<std::uint64_t>::max())
        throw std::runtime_error("expected a checked CKPO/u64/CRC32 record");
    return ReadLe64(bytes, 4U);
}

std::optional<std::uint64_t> ReadFeedRecoveryCeiling(const std::filesystem::path& data_dir) {
    const auto path = data_dir / kFeedRecoveryFileName;
    const auto bytes = ReadOptionalRegularFile(path, kVersionClockRecordSize, "live watch recovery record");
    if (!bytes) return std::nullopt;
    std::uint64_t ceiling = 0U;
    if (!TryParseVersionClockRecord(*bytes, &ceiling))
        throw std::runtime_error("invalid live watch recovery record: " + path.string());
    return ceiling;
}

bool IsValidInitializedStoreMarker(const std::vector<std::uint8_t>& bytes) {
    return IsValidInitializedMarker(bytes);
}

std::vector<std::uint8_t> SerializeInitializedStoreMarker() {
    return SerializeInitializedMarker();
}

std::uint64_t NewChunkVersionToken() {
    static std::mutex rng_mutex;
    static std::mt19937_64 rng([] {
        std::random_device device;
        return (static_cast<std::uint64_t>(device()) << 32U) ^ device();
    }());

    std::uint64_t epoch = 0;
    {
        std::lock_guard lock(rng_mutex);
        epoch = rng();
    }
    return ((epoch & 0xFFFFFFFFULL) << 32U) | 1ULL;
}

std::optional<std::uint64_t> ChunkStore::CompletedRevision() const {
    if (access_mode_ == AccessMode::kReadOnly) return std::nullopt;
    return write_producers_->CompletedFrontier(version_clock_);
}

void ChunkStore::InitializeVersionClock(bool store_preexisting, const std::error_code& inventory_error) {
    if (access_mode_ == AccessMode::kReadOnly) {
        return;
    }
    // In every durability mode: an earlier relaxed session made the cut
    // uncertain, and switching the mode does not bring its writes back.
    feed_recovery_ceiling_ = ReadFeedRecoveryCeiling(data_dir_).value_or(0U);
    version_clock_path_ = data_dir_ / "chunkdb.version";
    const auto initialized_marker_path = data_dir_ / ".chunkdb.initialized";
    // A crash while either record was being replaced leaves its temp file.
    CleanupAtomicTmpArtifacts(version_clock_path_);
    CleanupAtomicTmpArtifacts(initialized_marker_path);

    std::error_code initialized_exists_ec;
    const bool initialized_marker_present =
        std::filesystem::exists(initialized_marker_path, initialized_exists_ec);
    if (initialized_exists_ec) {
        throw std::runtime_error(
            "cannot inspect initialized-store marker " +
            initialized_marker_path.string() + ": " +
            initialized_exists_ec.message());
    }
    if (initialized_marker_present) {
        const auto advice = "; run chunkdb_admin rebuild-version-clock to replace it";
        try {
            if (!IsValidInitializedMarker(LoadFile(initialized_marker_path, kInitializedMarkerRecordSize)))
                throw std::runtime_error("initialized-store marker is invalid: " + initialized_marker_path.string() + advice);
        } catch (const FileSizeLimitError& error) {
            throw std::runtime_error("initialized-store marker is invalid: " + std::string(error.what()) + advice);
        }
    }

    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_VERSION_STAT_FAIL_ONCE")) {
        throw std::runtime_error(
            "injected version bookkeeping inspection failure: " +
            version_clock_path_.string());
    }
    std::error_code exists_ec;
    const bool present = std::filesystem::exists(version_clock_path_, exists_ec);
    if (exists_ec) {
        // The bookkeeping cannot even be inspected. Refusing is the only way to
        // keep the deterministic guarantee: a stat failure is not proof of a
        // fresh store, and resetting the clock here could reissue a token a
        // previous instance already exposed.
        throw std::runtime_error(
            "cannot inspect version bookkeeping " + version_clock_path_.string() +
            " (ec=" + std::to_string(exists_ec.value()) + ", msg='" + exists_ec.message() +
            "'); refusing to open so a stale chunk version can never be reissued");
    }

    if (!present) {
        if (initialized_marker_present) {
            // The checked marker proves that deterministic tokens were exposed
            // from this store. Starting a fresh clock could reissue one.
            throw std::runtime_error(
                "version bookkeeping " + version_clock_path_.string() +
                " is missing but the valid initialized-store marker proves "
                "that persisted version tokens were previously issued; the "
                "deterministic chunk-version guarantee cannot be honored. "
                "Restore the file from backup, run chunkdb_admin "
                "rebuild-version-clock, or intentionally reinitialize the "
                "whole store; refusing to open with a reset clock");
        }
        if (inventory_error) {
            throw std::runtime_error(
                "both version bookkeeping records are missing: " + version_clock_path_.string() +
                " and " + initialized_marker_path.string() +
                "; startup inventory is unavailable (ec=" + std::to_string(inventory_error.value()) +
                ", msg='" + inventory_error.message() + "'), so this cannot be proved a new store. "
                "Restore a consistent backup, run chunkdb_admin rebuild-version-clock, or intentionally "
                "reinitialize the whole store; refusing to open with a reset clock");
        }
        if (store_preexisting) {
            throw std::runtime_error(
                "both version bookkeeping records are missing: " + version_clock_path_.string() +
                " and " + initialized_marker_path.string() +
                "; chunk artifacts, a live watch recovery record or a capped startup scan prevent proving this is a new store. "
                "Restore a consistent backup, run chunkdb_admin rebuild-version-clock, or intentionally "
                "reinitialize the whole store; refusing to open with a reset clock");
        }
        // Nothing proves that deterministic tokens were ever exposed: a new
        // store, or one whose initialization stopped after the manifest.
        // Persist the clock first and the marker second; a crash between them
        // is recognized by the valid clock on the next startup.
        const auto first = std::max<std::uint64_t>(1U, initial_version_floor_);
        version_clock_.store(first, std::memory_order_relaxed);
        version_clock_ceiling_.store(first, std::memory_order_relaxed);
        AtomicWrite(
            version_clock_path_,
            SerializeVersionClockRecord(first),
            /*fsync_file=*/true,
            /*fsync_directory=*/true,
            /*out_replaced=*/nullptr,
            /*after_rename_failpoint=*/nullptr,
            // Clock bookkeeping must not consume the generic ATOMICWRITE
            // failpoints a test armed for a data-path write; the clock has
            // its own VERSION_RESERVE_FAIL_ONCE hook.
            /*enable_generic_failpoints=*/false);
        AtomicWrite(
            initialized_marker_path,
            SerializeInitializedMarker(),
            /*fsync_file=*/true,
            /*fsync_directory=*/true,
            /*out_replaced=*/nullptr,
            /*after_rename_failpoint=*/nullptr,
            // Clock bookkeeping must not consume the generic ATOMICWRITE
            // failpoints a test armed for a data-path write; the clock has
            // its own VERSION_RESERVE_FAIL_ONCE hook.
            /*enable_generic_failpoints=*/false);
        return;
    }

    std::vector<std::uint8_t> bytes;
    std::uintmax_t record_size = kVersionClockRecordSize;
    try {
        std::error_code size_ec;
        record_size = std::filesystem::file_size(version_clock_path_, size_ec);
        if (size_ec) {
            throw std::runtime_error(
                "failed to inspect record size: " + size_ec.message());
        }
        if (record_size == kVersionClockRecordSize) {
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_VERSION_READ_FAIL_ONCE")) {
                throw std::runtime_error("injected version bookkeeping read failure");
            }
            bytes = LoadFile(version_clock_path_, kVersionClockRecordSize);
        }
    } catch (const std::exception& e) {
        // Present but unreadable: treat as damage, never as a reset
        // opportunity. The offline rebuild refuses an unreadable clock too, so
        // the file's access must be fixed first.
        throw std::runtime_error(
            "version bookkeeping " + version_clock_path_.string() +
            " exists but could not be read (" + e.what() +
            "); refusing to open so a stale chunk version can never be reissued");
    }
    if (record_size != kVersionClockRecordSize) {
        throw std::runtime_error(
            "version bookkeeping " + version_clock_path_.string() +
            " exists but could not be read (record size is " + std::to_string(record_size) +
            " bytes, expected " + std::to_string(kVersionClockRecordSize) +
            "); refusing to open so a stale chunk version can never be reissued; "
            "run chunkdb_admin rebuild-version-clock to replace it");
    }

    std::uint64_t persisted_ceiling = 0;
    if (!TryParseVersionClockRecord(bytes, &persisted_ceiling)) {
        throw std::runtime_error(
            "version bookkeeping " + version_clock_path_.string() +
            " is malformed, truncated, oversized, or corrupt (size=" +
            std::to_string(bytes.size()) + " bytes, expected " +
            std::to_string(kVersionClockRecordSize) +
            "); refusing to open so a stale chunk version can never be reissued; run chunkdb_admin rebuild-version-clock to replace it");
    }

    if (persisted_ceiling < feed_recovery_ceiling_) {
        throw std::runtime_error(
            "version bookkeeping " + version_clock_path_.string() + " reserves revisions below " +
            std::to_string(persisted_ceiling) + ", but the live watch recovery record proves reservations below " +
            std::to_string(feed_recovery_ceiling_) +
            "; refusing to open so a stale chunk version can never be reissued; "
            "run chunkdb_admin rebuild-version-clock to replace it");
    }

    // Every token ever issued before this start-up was strictly below the last
    // persisted ceiling. Starting the clock there guarantees new tokens are at
    // or above it, so a stale version can never match after a restart. Token
    // zero is reserved as the "no version" sentinel.
    version_clock_.store(persisted_ceiling, std::memory_order_relaxed);
    version_clock_ceiling_.store(persisted_ceiling, std::memory_order_relaxed);
    if (!initialized_marker_present) {
        // Initialization stopped between the clock and the marker. The valid
        // clock record already proves initialization; persist the marker
        // before this instance can expose another token.
        AtomicWrite(
            initialized_marker_path,
            SerializeInitializedMarker(),
            /*fsync_file=*/true,
            /*fsync_directory=*/true,
            /*out_replaced=*/nullptr,
            /*after_rename_failpoint=*/nullptr,
            // Clock bookkeeping must not consume the generic ATOMICWRITE
            // failpoints a test armed for a data-path write; the clock has
            // its own VERSION_RESERVE_FAIL_ONCE hook.
            /*enable_generic_failpoints=*/false);
    }
}

void ChunkStore::RaiseVersionClockToFloor() {
    if (access_mode_ == AccessMode::kReadOnly) {
        return;
    }
    // The data directory's version floor is above every token a table that
    // gave up a name issued (DROP TABLE, RENAME TO, SWAP TABLES). A table that
    // takes such a name by RESTORE TABLE, SWAP TABLES or RENAME TO opens at
    // it or above its own name floor, which its unchanged chunks report.
    // A directory floor left by DROP can exhaust the clock. Persist the
    // lower bound even if a batch no longer fits, so the table can open for reads.
    const auto floor = OpeningVersionFloor(initial_version_floor_, name_floor_);
    opened_clock_ = version_clock_.load(std::memory_order_relaxed);
    first_version_clock_ = std::max(opened_clock_, floor);
    if (first_version_clock_ == opened_clock_) return;
    if (first_version_clock_ <= kLastVersionReservationStart) {
        RaiseVersionClockAbove(first_version_clock_ - 1U);
        return;
    }
    if (first_version_clock_ > version_clock_ceiling_.load(std::memory_order_relaxed)) {
        // Recovery runs before enabling early extensions or serving writes.
        WriteVersionClockCeiling(first_version_clock_);
        version_clock_ceiling_.store(first_version_clock_, std::memory_order_release);
    }
    version_clock_.store(first_version_clock_, std::memory_order_relaxed);
}

void ChunkStore::PrimeVersionClock() {
    // The startup owner has exclusive access and no client can issue a
    // token yet. Move the first required reservation off the request path.
    const auto next = std::max(version_clock_.load(std::memory_order_relaxed),
        OpeningVersionFloor(initial_version_floor_, name_floor_));
    if (next >= version_clock_ceiling_.load(std::memory_order_relaxed) &&
        next <= kLastVersionReservationStart) {
        std::unique_lock lock(version_clock_mutex_);
        AdvanceVersionClockCeilingLocked(lock, next);
    }
}

std::uint64_t ChunkStore::FeedStartClock(std::uint64_t clock) const noexcept {
    return clock == first_version_clock_ ? opened_clock_ : clock;
}

bool ChunkStore::CanExposeRelaxedFeedRevisions() const noexcept {
    return access_mode_ == AccessMode::kReadWrite && !allow_multiple_processes_ && !RevisionsFromLog() &&
        durability_mode_ == DurabilityMode::kRelaxed;
}

void ChunkStore::InitializeFeedRecoveryCut(
    std::uint64_t previous_snapshot, std::uint64_t previous_ceiling, bool table_relaxed) {
    // This session's clean close erases the odd record, so save the cut even
    // if this session itself cannot serve a watch: a multi-process writer, or
    // a synced override of a table whose stored mode is relaxed.
    if (access_mode_ != AccessMode::kReadWrite || RevisionsFromLog() ||
        (durability_mode_ != DurabilityMode::kRelaxed && !table_relaxed)) return;
    // An untouched restore records exactly fork + 1. Its published image
    // proves continuity at the fork, and any new reservation would already
    // have raised the persisted ceiling.
    if ((previous_snapshot & 1U) != 0U && previous_ceiling > 1U &&
        (!lineage_ || lineage_->fork_revision != previous_ceiling - 1U))
        PreserveFeedRecoveryCut(previous_ceiling);
}

void ChunkStore::PreserveFeedRecoveryCut(std::uint64_t ceiling) {
    if (ceiling <= 1U || ceiling <= feed_recovery_ceiling_) return;
    // Keep the ambiguous boundary across a subsequent clean close with no
    // writes. The live cut itself never consumes a version or changes the clock.
    WriteFeedRecoveryCeiling(ceiling);
    feed_recovery_ceiling_ = ceiling;
}

void ChunkStore::WriteFeedRecoveryCeiling(std::uint64_t ceiling) {
    const auto path = data_dir_ / kFeedRecoveryFileName;
    CleanupAtomicTmpArtifacts(path);
    AtomicWrite(path, SerializeVersionClockRecord(ceiling), true, true, nullptr, nullptr, /*enable_generic_failpoints=*/false);
}

void ChunkStore::PreserveFeedRecoveryCutBeforeModeChange(DurabilityMode next) {
    if (!CanExposeRelaxedFeedRevisions() || next == DurabilityMode::kRelaxed) return;
    {
        // A running slot pass holds what it took until its syncs end.
        std::lock_guard barrier_lock(wal_barrier_mutex_);
        std::lock_guard lock(unsynced_mutex_);
        if (!unsynced_overflow_ && unsynced_files_.empty() && unsynced_dirs_.empty() && unsynced_swept_dirs_.empty())
            return;
    }
    // Only the record changes. If the caller fails, this store keeps serving
    // and has lost nothing, so its own ceiling stays.
    WriteFeedRecoveryCeiling(std::max(VersionClockCeilingForNameMove(), feed_recovery_ceiling_));
}

void ChunkStore::PassFeedRecoveryCut() {
    if (RevisionsFromLog()) return;
    const auto clock = version_clock_.load(std::memory_order_seq_cst);
    if (clock > feed_recovery_ceiling_ || clock > kLastVersionReservationStart) return;
    (void)NextChunkVersion();
}

std::uint64_t ChunkStore::VersionClockCeilingForNameMove() {
    std::unique_lock lock(version_clock_mutex_);
    version_clock_extended_.wait(lock, [this] { return !version_clock_extension_in_flight_; });
    ThrowIfDurabilityPoisoned();
    // A publication interrupted before its directory sync can leave a
    // higher record visible than the ceiling published to writers.
    // Reopening after the move would use it.
    std::uint64_t recorded = 0U;
    if (std::filesystem::file_size(version_clock_path_) != kVersionClockRecordSize ||
        !TryParseVersionClockRecord(LoadFile(version_clock_path_, kVersionClockRecordSize), &recorded)) {
        throw std::runtime_error("invalid version clock record before name move: " + version_clock_path_.string());
    }
    return std::max(recorded, version_clock_ceiling_.load(std::memory_order_relaxed));
}

void ChunkStore::RequireWritableNameFloor(std::uint64_t name_floor) {
    if (name_floor >= kLastVersionReservationStart) {
        throw std::overflow_error("chunk version clock exhausted above name floor");
    }
}

void ChunkStore::WriteVersionClockCeiling(std::uint64_t ceiling) {
    // Persists the new ceiling before any token at or above the old one is
    // issued, so a crash can never leave issued tokens above the durable
    // ceiling.
    ThrowIfDurabilityPoisoned();
    if (version_clock_pause_armed_.load(std::memory_order_acquire)) PauseVersionClockExtensionIfArmed();
    const ScopedDurabilitySync sync_scope(durability_sync_state_.get());
    AtomicWrite(
        version_clock_path_,
        SerializeVersionClockRecord(ceiling),
        /*fsync_file=*/true,
        /*fsync_directory=*/true,
        /*out_replaced=*/nullptr,
        // Clock bookkeeping must not consume the generic ATOMICWRITE
        // failpoints a test armed for a data-path write.
        /*after_rename_failpoint=*/kFailpointsCompiled ?
            "CHUNKDB_FAILPOINT_VERSION_EXTENSION_AFTER_REPLACE_BEFORE_DIR_SYNC_ONCE" : nullptr,
        /*enable_generic_failpoints=*/false,
        /*before_replace=*/[] {
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_VERSION_EXTENSION_BEFORE_REPLACE_ONCE");
        },
        /*after_replace_crash_failpoint=*/"CHUNKDB_FAILPOINT_CRASH_VERSION_EXTENSION_AFTER_REPLACE_ONCE");
}

void ChunkStore::AdvanceVersionClockCeilingLocked(std::unique_lock<std::mutex>& lock, std::uint64_t minimum) {
    if (version_clock_extension_in_flight_) {
        VersionClockWaitTestHook* hook = nullptr;
        if constexpr (kFailpointsCompiled) {
            hook = version_clock_wait_hook_.load(std::memory_order_acquire);
            if (hook != nullptr) hook->Run(VersionClockWaitTestHook::Point::kBeforeWait);
        }
        version_clock_extended_.wait(lock, [this, minimum, hook, &lock] {
            const bool covered = version_clock_ceiling_.load(std::memory_order_relaxed) > minimum;
            if (hook != nullptr && covered) {
                lock.unlock();
                hook->Run(VersionClockWaitTestHook::Point::kCeilingPublished);
                lock.lock();
            }
            // Another extension may have started by the time this writer wakes.
            return covered || !version_clock_extension_in_flight_;
        });
        return;
    }
    if (minimum > kLastVersionReservationStart) {
        throw std::overflow_error("chunk version clock exhausted");
    }
    const std::uint64_t ceiling = minimum + ReservationBatch(minimum, durability_mode_);
    version_clock_extension_in_flight_ = true;
    // A failed write leaves the ceiling in place. Waiters can try a fresh
    // publication if the store is still writable.
    struct FinishExtension {
        ChunkStore& store;
        std::unique_lock<std::mutex>& lock;
        ~FinishExtension() {
            if (!lock.owns_lock()) lock.lock();
            store.version_clock_extension_in_flight_ = false;
            store.version_clock_extended_.notify_all();
        }
    } finish{*this, lock};
    lock.unlock();
    const auto started = std::chrono::steady_clock::now();
    WriteVersionClockCeiling(ceiling);
    const auto elapsed_us = MicrosecondsSince(started);
    lock.lock();
    // Counted before the ceiling is published, so a reader of the ceiling
    // sees the count.
    stats_version_clock_extensions_.fetch_add(1U, std::memory_order_relaxed);
    stats_version_clock_extension_us_.fetch_add(elapsed_us, std::memory_order_relaxed);
    version_clock_ceiling_.store(ceiling, std::memory_order_release);
}

void ChunkStore::StartVersionClockExtension(std::uint64_t ceiling) {
    const RequestStorageTimer timing(RequestStoragePhase::kClockWait);
    std::lock_guard lock(version_clock_mutex_);
    StartVersionClockExtensionLocked(ceiling);
}

void ChunkStore::StartVersionClockExtensionLocked(std::uint64_t ceiling) {
    if (!version_clock_early_extensions_ || version_clock_extension_in_flight_ ||
        durability_poisoned_.load(std::memory_order_acquire) ||
        version_clock_ceiling_.load(std::memory_order_acquire) != ceiling ||
        ceiling > kLastVersionReservationStart) {
        return;
    }
    // The previous extension thread cleared the in-flight flag under this
    // mutex as its last locked step, so joining it does not wait on the
    // mutex held here.
    if (version_clock_extender_.joinable()) version_clock_extender_.join();
    // A writer at the ceiling can still sync the record if the worker cannot start.
    try {
        version_clock_extender_ = std::thread([this, ceiling] { RunVersionClockExtension(ceiling); });
    } catch (const std::system_error&) {
        return;
    } catch (const std::bad_alloc&) {
        return;
    }
    version_clock_extension_in_flight_ = true;
}

void ChunkStore::RunVersionClockExtension(std::uint64_t ceiling) noexcept {
    const std::uint64_t next = ceiling + ReservationBatch(ceiling, durability_mode_);
    const auto started = std::chrono::steady_clock::now();
    bool written = false;
    try {
        WriteVersionClockCeiling(next);
        written = true;
    } catch (const std::exception& error) {
        // Nothing was issued from the next range. A writer at the ceiling
        // retries a failed preparation, or gets the error from the fence.
        const bool fenced = durability_poisoned_.load(std::memory_order_acquire);
        try {
            LogMessage(
                LogLevel::kWarn, LogComponent::kStore,
                fenced ? "version clock extension failed; the store is fail-closed"
                       : "version clock extension failed; writers at the ceiling retry it",
                {{"data_dir", data_dir_.string()}, {"error", error.what()}});
        } catch (const std::bad_alloc&) {
        } catch (const std::length_error&) {
        } catch (const std::runtime_error&) {
        }
    }
    const auto elapsed_us = MicrosecondsSince(started);
    {
        std::lock_guard lock(version_clock_mutex_);
        if (written) {
            stats_version_clock_extensions_.fetch_add(1U, std::memory_order_relaxed);
            stats_version_clock_extension_us_.fetch_add(elapsed_us, std::memory_order_relaxed);
            version_clock_ceiling_.store(next, std::memory_order_release);
        }
        version_clock_extension_in_flight_ = false;
    }
    version_clock_extended_.notify_all();
}

void ChunkStore::PauseVersionClockExtensionIfArmed() {
    std::unique_lock lock(durability_hook_mutex_);
    if (!version_clock_pause_armed_.exchange(false, std::memory_order_acq_rel)) return;
    version_clock_pause_reached_ = true;
    durability_hook_cv_.notify_all();
    durability_hook_cv_.wait(lock, [this] { return version_clock_pause_resumed_; });
    if (version_clock_pause_fail_) throw std::runtime_error("injected version clock extension failure");
}

void ChunkStore::ArmVersionClockExtensionPauseForTests() {
    std::lock_guard lock(durability_hook_mutex_);
    version_clock_pause_reached_ = false;
    version_clock_pause_resumed_ = false;
    version_clock_pause_fail_ = false;
    version_clock_pause_armed_.store(true, std::memory_order_release);
}

bool ChunkStore::WaitForVersionClockExtensionPauseForTests() {
    std::unique_lock lock(durability_hook_mutex_);
    return durability_hook_cv_.wait_for(lock, std::chrono::seconds(10), [this] { return version_clock_pause_reached_; });
}

void ChunkStore::ResumeVersionClockExtensionForTests(bool fail) {
    std::lock_guard lock(durability_hook_mutex_);
    version_clock_pause_fail_ = fail;
    version_clock_pause_resumed_ = true;
    durability_hook_cv_.notify_all();
}

void ChunkStore::StopVersionClockExtension() noexcept {
    std::thread extender;
    {
        std::lock_guard lock(version_clock_mutex_);
        version_clock_early_extensions_ = false;
        extender = std::move(version_clock_extender_);
    }
    {
        // A held test pause must not keep shutdown waiting.
        std::lock_guard lock(durability_hook_mutex_);
        version_clock_pause_armed_.store(false, std::memory_order_release);
        version_clock_pause_resumed_ = true;
        durability_hook_cv_.notify_all();
    }
    // The write in flight finishes: the record holds its ceiling or the one
    // before, both above every issued token.
    if (extender.joinable()) extender.join();
}

void ChunkStore::ReserveReplicatedRevision(std::uint64_t revision) {
    // Like an ordinary reservation, the issued revision must be below the
    // durable ceiling. Its successor can equal the ceiling but cannot wrap.
    ThrowIfDurabilityPoisoned();
    if (revision == std::numeric_limits<std::uint64_t>::max())
        throw std::invalid_argument("the push's revision is out of range");
    if (revision < version_clock_ceiling_.load(std::memory_order_acquire)) return;
    std::unique_lock lock(version_clock_mutex_);
    while (revision >= version_clock_ceiling_.load(std::memory_order_acquire)) {
        AdvanceVersionClockCeilingLocked(lock, revision);
        ThrowIfDurabilityPoisoned();
    }
}

std::uint64_t ChunkStore::NextChunkVersion(FeedWriteGuard* writer) {
    if (follower_base_) throw std::invalid_argument("a follower takes its revisions only through APPLY");
    if (managed_) throw std::logic_error("a managed table takes its revisions from the replication log");
    if (access_mode_ == AccessMode::kReadOnly) {
        return NewChunkVersionToken();
    }

    // Deterministic hook for the "version reservation fails before the mutation
    // is visible" test. Because conditional mutations reserve the token before
    // any WAL append, throwing here leaves nothing to roll back.
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_VERSION_RESERVE_FAIL_ONCE")) {
        throw std::runtime_error("injected version reservation failure");
    }

    // The clock only advances below the durable ceiling, so it never passes
    // the ceiling and can never wrap: an exhausted clock refuses every later
    // reservation instead of issuing token zero or a reused token.
    std::uint64_t candidate = version_clock_.load(std::memory_order_seq_cst);
    while (true) {
        const std::uint64_t ceiling = version_clock_ceiling_.load(std::memory_order_acquire);
        if (candidate >= ceiling) {
            const RequestStorageTimer wait(RequestStoragePhase::kClockWait);
            // Reserved range exhausted: wait for a higher durable ceiling
            // before issuing any token at or above it. Throws, leaving the
            // clock unchanged, when the write fails or no higher ceiling
            // exists. The wait counts from here, so a writer blocked behind
            // another writer's extension counts too.
            struct RecordWait {
                std::atomic<std::uint64_t>& total;
                std::chrono::steady_clock::time_point started = std::chrono::steady_clock::now();
                ~RecordWait() { total.fetch_add(MicrosecondsSince(started), std::memory_order_relaxed); }
            } waiting{stats_version_clock_wait_us_};
            const auto announced = candidate;
            if (writer != nullptr) writer->BeforeVersionClockWait(candidate, waiting.started);
            std::unique_lock lock(version_clock_mutex_);
            ThrowIfDurabilityPoisoned();
            candidate = version_clock_.load(std::memory_order_seq_cst);
            if (candidate >= version_clock_ceiling_.load(std::memory_order_acquire)) {
                // A later range can be exhausted while taking the mutex.
                // Publish that higher bound before waiting, outside the mutex.
                if (writer != nullptr && candidate > announced) continue;
                AdvanceVersionClockCeilingLocked(lock, candidate);
                ThrowIfDurabilityPoisoned();
                candidate = version_clock_.load(std::memory_order_seq_cst);
            }
            continue;
        }
        // Sequentially consistent: a write loads the open-transaction count
        // after taking its version, and a transaction snapshot reads the
        // clock after counting itself open (txn_history.hpp), so one of the
        // two always sees the other.
        if (version_clock_.compare_exchange_weak(
                candidate, candidate + 1U, std::memory_order_seq_cst, std::memory_order_seq_cst)) {
            // Exactly one writer starts the next range when half the size
            // of the next reservation remains in the current range.
            const auto remaining = ceiling - candidate;
            if ((remaining == kVersionClockBatch / 2U || remaining == kRelaxedVersionClockBatch / 2U) &&
                remaining == ReservationBatch(ceiling, durability_mode_) / 2U) {
                StartVersionClockExtension(ceiling);
            }
            return candidate;
        }
    }
}

std::uint64_t ChunkStore::NextCommitTimeMs(const RegularChunk& chunk) {
#ifdef CHUNKDB_BENCH_CONSTANT_COMMIT_TIME
    // Benchmark builds only: a fixed time per chunk, without the clock read
    // and the shared monotonic step, so a paired run measures their cost.
    return std::max<std::uint64_t>(chunk.commit_time_ms, 1U);
#else
    const std::uint64_t floor = std::max(UnixMillisNow(), chunk.commit_time_ms);
    std::uint64_t last = last_commit_time_ms_.load(std::memory_order_relaxed);
    while (true) {
        const std::uint64_t issued = std::max(floor, last);
        if (last_commit_time_ms_.compare_exchange_weak(
                last, issued, std::memory_order_relaxed, std::memory_order_relaxed)) {
            return issued;
        }
    }
#endif
}

void ChunkStore::RaiseVersionClockAbove(std::uint64_t revision) {
    if (access_mode_ == AccessMode::kReadOnly || revision == 0 ||
        revision == std::numeric_limits<std::uint64_t>::max()) {
        return;
    }
    if (version_clock_.load(std::memory_order_relaxed) > revision) {
        return;
    }
    if (durability_poisoned_.load(std::memory_order_acquire)) return;
    const RequestStorageTimer timing(RequestStoragePhase::kClockWait);
    std::unique_lock lock(version_clock_mutex_);
    const std::uint64_t next = revision + 1;
    while (version_clock_.load(std::memory_order_relaxed) <= revision &&
           next >= version_clock_ceiling_.load(std::memory_order_acquire)) {
        if (durability_poisoned_.load(std::memory_order_acquire)) return;
        AdvanceVersionClockCeilingLocked(lock, next);
    }
    if (durability_poisoned_.load(std::memory_order_acquire) ||
        version_clock_.load(std::memory_order_relaxed) > revision) {
        return;
    }
    // NextChunkVersion takes tokens without this mutex, so the clock may have
    // moved past `next` since the check: only ever raise it, or tokens
    // already issued would be issued again.
    std::uint64_t current = version_clock_.load(std::memory_order_relaxed);
    while (current < next &&
           !version_clock_.compare_exchange_weak(current, next, std::memory_order_relaxed, std::memory_order_relaxed)) {
    }
    // The raise can pass the token that starts the next range's write.
    const std::uint64_t ceiling = version_clock_ceiling_.load(std::memory_order_acquire);
    if (ceiling - next <= ReservationBatch(ceiling, durability_mode_) / 2U) StartVersionClockExtensionLocked(ceiling);
}

void ChunkStore::StartFollowerClock(std::uint64_t slot_frontier) {
    if (!RevisionsFromLog() || access_mode_ == AccessMode::kReadOnly) return;
    // The persisted ceiling is above every token this table ever reported.
    managed_clock_floor_ = std::max(version_clock_.load(std::memory_order_relaxed),
        OpeningVersionFloor(initial_version_floor_, name_floor_));
    // A follower takes its versions from the primary: its revision is the
    // highest one its data holds (every applied commit, collection and
    // compaction left one in the coordinate index) or its base. Progress
    // applied before the start is not kept. The clock may start below its
    // persisted ceiling, which only bounds tokens; the directory's version
    // floor does not apply.
    std::uint64_t position = std::max(follower_base_.value_or(0U), coordinate_index_->maximum_recovered_revision());
    if (managed_) {
        // No source sends its last collection, compaction or change of the
        // table again, so this member keeps that revision itself.
        const auto path = data_dir_ / kTablePositionFileName;
        try {
            if (const auto bytes = ReadOptionalRegularFile(path, kTablePositionRecordSize, "table position"))
                position = std::max(position, ParseTablePosition(*bytes));
        } catch (const std::runtime_error& error) {
            throw std::runtime_error("table position " + path.string() + ": " + error.what());
        }
        persisted_position_ = position;
        // A server of its own can have acknowledged a slot up to a revision that
        // no chunk holds. A leader that gave it again would hide that write from
        // the slot.
        position = std::max(position, slot_frontier);
        managed_position_.store(position, std::memory_order_relaxed);
    }
    // The chunks of a managed table that took a name report the name floor. The
    // ceiling goes above it, because the next move and a DROP take their floor
    // from the ceiling. An equal floor would give one name a version twice. A
    // follower of a source has no name floor.
    ReserveReplicatedRevision(std::max(position, name_floor_));
    version_clock_.store(position + 1U, std::memory_order_seq_cst);
}

void ChunkStore::PersistManagedPosition() {
    const auto position = managed_position_.load(std::memory_order_acquire);
    if (position <= persisted_position_) return;
    const ScopedDurabilitySync sync(durability_sync_state_.get());
    AtomicWrite(data_dir_ / kTablePositionFileName, SerializeTablePosition(position), true, true, nullptr, nullptr, false);
    persisted_position_ = position;
}

void ChunkStore::MakeAppliedDurable() {
    if (managed_) feed_slots_->MakeProgressDurable();
    else WalBarrier();
}

std::uint64_t ChunkStore::ChunkCommitTimeForTests(std::int64_t chunk_x, std::int64_t chunk_y) {
    const auto regular_chunk = GetOrLoadRegularChunk(ChunkCoord{chunk_x, chunk_y});
    std::shared_lock lock(regular_chunk->mutex);
    return regular_chunk->commit_time_ms;
}

std::uint64_t ChunkStore::GetChunkVersion(std::int64_t chunk_x, std::int64_t chunk_y) {
    if (geometry_.dims() != 2U) throw std::invalid_argument("chunk coordinates must match the table dimensions");
    const ChunkCoord chunk_coord{chunk_x, chunk_y};
    const auto regular_chunk = GetOrLoadRegularChunk(chunk_coord);
    std::shared_lock lock(regular_chunk->mutex);
    return ReportedVersion(regular_chunk->version);
}

bool ChunkStore::HasWrittenChunkIdentities() const {
    const auto index = const_cast<ChunkStore*>(this)->CoordinateIndexForScan();
    if (!index) throw std::runtime_error("coordinate index is not initialized");
    return index->has_written_identities();
}

}  // namespace chunkdb
