#pragma once

#include <atomic>
#include <bit>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <istream>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/chunk_vars.hpp"
#include "chunkdb/geometry.hpp"
#include "chunkdb/types.hpp"
#include "chunk_file_header.hpp"

namespace chunkdb {
struct ChunkIndexRecord;

struct WalDurabilityTiming {
    using Clock = std::chrono::steady_clock;

    [[nodiscard]] static std::uint64_t Nanoseconds(Clock::time_point start, Clock::time_point end) noexcept {
        return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count());
    }

    void RecordSync(Clock::time_point start, Clock::time_point end) noexcept {
        sync_ns.fetch_add(Nanoseconds(start, end), std::memory_order_relaxed);
        sync_calls.fetch_add(1U, std::memory_order_relaxed);
    }

    [[nodiscard]] WalDurabilityTimingStats Snapshot() const noexcept {
        return {
            .sync_calls = sync_calls.load(std::memory_order_relaxed),
            .sync_ns = sync_ns.load(std::memory_order_relaxed),
            .shared_groups = shared_groups.load(std::memory_order_relaxed),
            .shared_writes = shared_writes.load(std::memory_order_relaxed),
            .shared_append_ns = shared_append_ns.load(std::memory_order_relaxed),
            .shared_queue_wait_ns = shared_queue_wait_ns.load(std::memory_order_relaxed),
            .shared_log_bytes = shared_log_bytes.load(std::memory_order_relaxed),
            .shared_native_frame_bytes = shared_native_frame_bytes.load(std::memory_order_relaxed),
            .shared_rotations = shared_rotations.load(std::memory_order_relaxed),
        };
    }

    std::atomic<std::uint64_t> sync_calls{0U};
    std::atomic<std::uint64_t> sync_ns{0U};
    std::atomic<std::uint64_t> shared_groups{0U};
    std::atomic<std::uint64_t> shared_writes{0U};
    std::atomic<std::uint64_t> shared_append_ns{0U};
    std::atomic<std::uint64_t> shared_queue_wait_ns{0U};
    std::atomic<std::uint64_t> shared_log_bytes{0U};
    std::atomic<std::uint64_t> shared_native_frame_bytes{0U};
    std::atomic<std::uint64_t> shared_rotations{0U};
};

class ScopedIoPhaseTimer {
public:
    explicit ScopedIoPhaseTimer(std::atomic<std::uint64_t>* total) noexcept : total_(total) {
        if (total_) started_ = std::chrono::steady_clock::now();
    }
    ~ScopedIoPhaseTimer() {
        if (total_) {
            const auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - started_).count();
            total_->fetch_add(static_cast<std::uint64_t>(us), std::memory_order_relaxed);
        }
    }
    ScopedIoPhaseTimer(const ScopedIoPhaseTimer&) = delete;
    ScopedIoPhaseTimer& operator=(const ScopedIoPhaseTimer&) = delete;

private:
    std::atomic<std::uint64_t>* total_;
    std::chrono::steady_clock::time_point started_{};
};

// Called inside a handler: names the exception being handled.
[[nodiscard]] inline std::string CurrentExceptionMessage() {
    try {
        throw;
    } catch (const std::exception& error) {
        return error.what();
    } catch (...) {
        return "unknown error";
    }
}

// Admit expected ownership and complete streamed shape before allocating bytes.
[[nodiscard]] std::vector<std::uint8_t> LoadRecoveryTxnIntent(const std::filesystem::path& path,
    std::uint8_t expected_dims, const StoreId& expected_table_id);
[[nodiscard]] std::map<ChunkCoord, std::uint64_t> ReadWalRollbackCuts(const std::filesystem::path& table,
    const Geometry& geometry, const StoreId& epoch);

void ValidateRollbackWalBoundary(const std::filesystem::path& data_dir, const Geometry& geometry,
    const StoreId& table_id, FeatureFlags features, const ChunkCoord& coord, std::uint64_t boundary,
    const ChunkIndexRecord* retained = nullptr);
void ValidateRollbackArchiveAliases(const std::filesystem::path& data_dir, const Geometry& geometry,
    const std::map<ChunkCoord, std::uint64_t>& cuts);

struct StartupRecoveryScan {
    std::uint64_t wal_files = 0;
    std::uint64_t checkpoint_files = 0;
    bool scan_capped = false;
    std::error_code scan_error;
};
// A bounded inventory, also used as conservative evidence of previous initialization.
[[nodiscard]] StartupRecoveryScan ScanStartupRecovery(
    const std::filesystem::path& data_dir, std::uint64_t file_limit = 100'000);

inline constexpr std::size_t kWalMagicSize = 8;

// Chunk image (docs/storage-format/checkpoint-images.md): a fixed header, a directory
// of sections, a header CRC over both, then the section bodies.
inline constexpr std::size_t kImageMagicSize = 8;
inline constexpr std::uint8_t kImageMagic[kImageMagicSize] = {'C', 'H', 'K', 'I', 'M', 'A', 'G', 'E'};
inline constexpr std::uint16_t kImageFormatVersion = 2;
// magic, version u16, section_count u16, three u32 feature sets, store id,
// chunk_x, chunk_y, revision, commit_time_ms.
// Two-dimensional sizes retained for callers constructing explicit 2D fixtures.
// Runtime file paths use ChunkImageFixedHeaderBytes / ChunkWalHeaderBytes.
inline constexpr std::size_t kImageFixedHeaderSize = 76U;
// type u16, flags u16, stored_size u32, raw_size u32, crc32 u32.
inline constexpr std::size_t kImageSectionEntrySize = 16U;
inline constexpr std::uint16_t kImageMaxSections = 64U;
inline constexpr std::uint16_t kImageSectionPayload = 1U;
inline constexpr std::uint16_t kImageSectionPresence = 2U;
// Values of text and bytes columns (ChunkVars::Encode); only in images of
// chunks that have some.
inline constexpr std::uint16_t kImageSectionVars = 3U;
// The schema version (u64) the image's sections are laid out by; only in
// images of tables past version 1.
inline constexpr std::uint16_t kImageSectionSchema = 4U;
inline constexpr std::uint16_t kImageSectionChunkColumns = 5U;
inline constexpr std::uint16_t kImageSectionFlagZrle = 1U;
// WAL (docs/storage-format/delta-logs.md): a checksummed file header, then an
// append-only sequence of frames, one per mutation.
inline constexpr std::uint8_t kWalMagic[kWalMagicSize] = {'C', 'H', 'K', 'W', 'A', 'L', 'O', 'G'};
inline constexpr std::uint16_t kWalFormatVersion = 2;
// The 2D header has magic, version u16, reserved u16, dimensions and three
// reserved bytes, three u32 feature sets, store id, x and y, then its CRC.
// A 3D header adds z before the CRC. Use ChunkWalHeaderBytes for either size.
inline constexpr std::size_t kWalHeaderSize = 64U;
inline constexpr std::uint64_t kMaxChunkImageFileBytes = 256ULL * 1024ULL * 1024ULL;
inline constexpr std::uint64_t kMaxChunkImageRawBytes = 256ULL * 1024ULL * 1024ULL;
inline constexpr std::uint64_t kMaxWalFrameBytes = 256ULL * 1024ULL * 1024ULL;
inline constexpr std::uint64_t kMaxChunkColumnsSectionBytes = kVarMaxChunkBytesLimit + 4ULL +
    static_cast<std::uint64_t>(kMaxColumnsPerTable) * (16ULL + (kMaxFixedBitsPerBlock + 7ULL) / 8ULL);
inline constexpr std::size_t kWalFrameMagicSize = 4;
inline constexpr std::uint8_t kWalFrameMagic[kWalFrameMagicSize] = {'F', 'R', 'M', '2'};
// magic, revision u64, commit_time_ms u64, frame_flags u16, tlv_size u16,
// record_count u32, body_size u32; the TLV area and a header CRC follow.
inline constexpr std::size_t kWalFrameFixedHeaderSize = kWalFrameMagicSize + 8U + 8U + 2U + 2U + 4U + 4U;
inline constexpr std::size_t kWalFrameHeaderCrcSize = 4U;
inline constexpr std::size_t kWalFrameTrailerSize = 4U;
// A full-empty recovery frame emitted by collection, not a user mutation.
inline constexpr std::uint16_t kWalFrameGc = 1U;
// An ordinary native frame admitted by the table's shared durability log.
inline constexpr std::uint16_t kWalFrameSharedDurability = 0x2U;
// Record: type u8, size u32, then `size` body bytes.
inline constexpr std::size_t kWalRecordHeaderSize = 1U + 4U;
inline constexpr std::uint8_t kWalRecordSpan = 1U;
// A span body: byte_offset u32, then the bytes to write there.
inline constexpr std::size_t kWalSpanOffsetSize = 4U;
// Variable-length values (chunkdb/chunk_vars.hpp). VAR_PUT: one VARS entry
// (column_id u32, block_index u32, byte_length u32, value bytes). VAR_DEL:
// column_id u32, block_index u32. VAR_REPLACE: a whole VARS section. A frame
// holds VAR_PUT/VAR_DEL records in strictly ascending key order, or one
// VAR_REPLACE and neither of them.
inline constexpr std::uint8_t kWalRecordVarPut = 2U;
inline constexpr std::uint8_t kWalRecordVarDel = 3U;
inline constexpr std::uint8_t kWalRecordVarReplace = 4U;
inline constexpr std::uint8_t kWalRecordChunkColumns = 5U;
// TLV entry: type u16, length u16, value.
inline constexpr std::size_t kWalTlvHeaderSize = 4U;
inline constexpr std::uint16_t kWalTlvTag = 1U;
// The schema version (u64) the frame's records are laid out by; only in
// frames of tables past version 1.
inline constexpr std::uint16_t kWalTlvSchema = 2U;
inline constexpr std::uint16_t kWalTlvUser = 3U;
inline constexpr std::uint16_t kWalTlvGroup = 4U;
// An application message (FeedMessage): channel length u8, the channel,
// then the payload; at most one per frame and one frame per commit, and only
// in tables with the `messages` feature.
inline constexpr std::uint16_t kWalTlvMessage = 5U;
inline constexpr std::uint16_t kWalTlvWriteTag = 6U;
// The directory transaction id and the changed tables of a cross-table commit
// (CommitTxn), on the first frame of each table; needs `commit_groups`.
inline constexpr std::uint16_t kWalTlvTxn = 7U;
inline constexpr std::uint64_t kWriterHeartbeatIntervalMs = 250;
inline constexpr std::uint64_t kWriterStaleThresholdMs = 5000;
inline constexpr std::uint64_t kAtomicTmpCurrentPidCleanupMinAgeMs = 500;
inline constexpr int kAtomicWriteRetryCount = 6;
inline constexpr auto kAtomicWriteRetryBaseDelay = std::chrono::milliseconds(2);
inline constexpr std::size_t kWalOpenStreamsFdReserve = 32;
inline constexpr auto kWalStreamCapacityWaitTimeout = std::chrono::milliseconds(1000);
// How often the opener being served looks again for a stream that became
// idle; freed places and registered streams wake it at once.
inline constexpr auto kWalStreamCapacityRetryInterval = std::chrono::milliseconds(10);
// Streams one victim search visits at most while holding the pool's mutex.
inline constexpr std::size_t kWalStreamScanBudget = 16;
inline constexpr std::size_t kEvictionRefillLargeChunkBudget = 16;

struct ChunkStateImage {
    std::vector<std::uint8_t> payload;
    std::vector<std::uint8_t> presence_bitmap;
    // Revision and commit time of the last mutation the image captures.
    std::uint64_t revision = 0;
    std::uint64_t commit_time_ms = 0;
    // Feature flags of the features this image uses.
    FeatureFlags features;
    // Valid for the table's columns (ChunkLayout::RequireValidVars).
    ChunkVars vars;
    // The schema version the image is laid out by.
    std::uint64_t schema_version = 1;
    std::shared_ptr<const ChunkColumnState> chunk_columns{};
};

void WriteLe16(std::vector<std::uint8_t>& out, std::uint16_t value);
void WriteLe32(std::vector<std::uint8_t>& out, std::uint32_t value);
void WriteLe64(std::vector<std::uint8_t>& out, std::uint64_t value);
[[nodiscard]] std::uint16_t ReadLe16(const std::vector<std::uint8_t>& data, std::size_t offset);
[[nodiscard]] std::uint32_t ReadLe32(const std::vector<std::uint8_t>& data, std::size_t offset);
[[nodiscard]] std::uint64_t ReadLe64(const std::vector<std::uint8_t>& data, std::size_t offset);

[[nodiscard]] std::size_t ChunkPresenceBitmapBytes(const Geometry& geometry) noexcept;
[[nodiscard]] std::size_t ChunkStateBytes(const Geometry& geometry) noexcept;
void MaskUnusedPresenceBits(const Geometry& geometry, std::vector<std::uint8_t>* presence_bitmap);
void MaskUnusedPayloadBits(const Geometry& geometry, std::vector<std::uint8_t>* payload);
[[nodiscard]] std::vector<std::uint8_t> FullPresenceBitmap(const Geometry& geometry);
[[nodiscard]] bool BlockPresent(std::span<const std::uint8_t> presence_bitmap, std::size_t block_index);
void SetBlockPresent(std::vector<std::uint8_t>* presence_bitmap, std::size_t block_index, bool present);
// Whether no write gave the time of the block in the DEFAULT COMMIT_TIME column
// at `place` in layout.commit_time_columns() (ChunkState::unset_times).
void SetTimeUnset(const ChunkLayout& layout, ChunkState* state, std::size_t place, std::size_t block_index, bool unset);
[[nodiscard]] bool ChunkPresent(const std::vector<std::uint8_t>& presence_bitmap) noexcept;
[[nodiscard]] std::size_t PresentBlockCount(std::span<const std::uint8_t> presence_bitmap) noexcept;
[[nodiscard]] bool ChunkPopulated(const Geometry& geometry, const std::vector<std::uint8_t>& presence_bitmap,
    const ChunkColumnState* chunk_columns) noexcept;
// Same test over borrowed bytes, such as a retained transaction state view.
[[nodiscard]] bool ChunkPopulated(const Geometry& geometry, std::span<const std::uint8_t> presence_bitmap,
    bool metadata_present, std::span<const std::uint8_t> metadata_bytes) noexcept;
[[nodiscard]] bool ChunkColumnsPopulated(const Geometry& geometry, const ChunkColumnState* chunk_columns) noexcept;
[[nodiscard]] std::string PresenceBitsText(
    const Geometry& geometry,
    const std::vector<std::uint8_t>& presence_bitmap);
void CanonicalizeAbsentBlocks(
    const Geometry& geometry,
    const std::vector<std::uint8_t>& presence_bitmap,
    std::vector<std::uint8_t>* payload);
[[nodiscard]] std::vector<std::uint8_t> BuildChunkStateBytes(
    const Geometry& geometry,
    const std::vector<std::uint8_t>& payload,
    const std::vector<std::uint8_t>& presence_bitmap);
void SplitChunkStateBytes(
    const Geometry& geometry,
    const std::vector<std::uint8_t>& state,
    std::vector<std::uint8_t>* payload,
    std::vector<std::uint8_t>* presence_bitmap);

[[nodiscard]] std::string CanonicalPathKey(const std::filesystem::path& path);
[[nodiscard]] std::uint64_t CurrentProcessIdValue();
// The wall clock in Unix ms: commit times and expiry decisions read it.
[[nodiscard]] std::uint64_t UnixMillisNow();
#ifdef CHUNKDB_FAILPOINTS
// Replaces the wall clock of UnixMillisNow; nullptr restores it.
void SetUnixMillisClockForTests(std::uint64_t (*clock)()) noexcept;
#endif
// Per block of a chunk of `blocks` blocks: whether a text or bytes value
// of the block differs between `before` and `before` with `update`
// applied, or `after`.
[[nodiscard]] std::vector<bool> VarChangedBlocks(const ChunkVars& before, const VarUpdate& update, std::size_t blocks);
[[nodiscard]] std::vector<bool> VarChangedBlocks(const ChunkVars& before, const ChunkVars& after, std::size_t blocks);
[[nodiscard]] std::int64_t FloorDiv(std::int64_t value, std::int64_t divisor);
// Whether failure injection is compiled in (CHUNKDB_FAILPOINTS, on in test
// builds). Without it every failpoint reads as unset and the environment is
// never consulted.
#ifdef CHUNKDB_FAILPOINTS
inline constexpr bool kFailpointsCompiled = true;
enum class BarrierTestPoint { kBeforeLock, kLockContended, kBeforeSyncPause };
// Each barrier takes the current callback at entry. Keep it alive until that barrier finishes.
void SetBarrierHookForTests(const std::function<void(BarrierTestPoint)>* hook) noexcept;
#else
inline constexpr bool kFailpointsCompiled = false;
#endif
[[nodiscard]] bool ConsumeFailpointEnv(const char* key);
[[nodiscard]] std::chrono::milliseconds ConsumeFailpointDelayMs(const char* key);
struct VersionClockWaitTestHook {
    enum class Point { kBeforeWait, kCeilingPublished };
    virtual ~VersionClockWaitTestHook() = default;
    // kBeforeWait runs under the clock mutex; kCeilingPublished can pause outside it.
    virtual void Run(Point point) = 0;
};
// Ends the process at once with `code`, as a crash does: no destructors,
// exit handlers, stream flushes or, on Windows, DLL detach notifications.
// Crash failpoints and crash test children end through it while other
// threads still run.
[[noreturn]] void ExitAbruptly(int code) noexcept;
inline void CrashAtFailpoint(const char* key) noexcept {
    if (kFailpointsCompiled && key != nullptr && ConsumeFailpointEnv(key)) ExitAbruptly(86);
}
[[nodiscard]] bool IsProcessAlive(std::int64_t pid);

[[nodiscard]] std::vector<std::uint8_t> LoadFile(
    const std::filesystem::path& path, std::uint64_t limit = std::numeric_limits<std::uint64_t>::max());
inline constexpr std::size_t kVersionClockRecordSize = 16U;
// The last revision of a table in a replication group that no chunk holds: of
// a change of the table itself, a collection or a compaction.
inline constexpr std::string_view kTablePositionFileName = "chunkdb.position";
inline constexpr std::size_t kTablePositionRecordSize = 16U;
[[nodiscard]] std::vector<std::uint8_t> SerializeTablePosition(std::uint64_t revision);
// Throws std::runtime_error for a damaged record.
[[nodiscard]] std::uint64_t ParseTablePosition(const std::vector<std::uint8_t>& bytes);
inline constexpr std::size_t kInitializedMarkerRecordSize = 16U;
inline constexpr std::size_t kRollbackIntentRecordSize = 16U;
// `chunkdb.version`: magic "CKVR", little-endian u64 exclusive ceiling,
// then CRC32 over the preceding 12 bytes (16 bytes total).
[[nodiscard]] std::vector<std::uint8_t> SerializeVersionClockRecord(
    std::uint64_t ceiling);
[[nodiscard]] bool TryParseVersionClockRecord(
    const std::vector<std::uint8_t>& bytes,
    std::uint64_t* out_ceiling);
// `chunkdb.feed-recovery` holds the same record: the exclusive ceiling of the
// live revisions a crash may have lost. Absent unless a table needed one.
inline constexpr std::string_view kFeedRecoveryFileName = "chunkdb.feed-recovery";
// The recorded ceiling, or nullopt without the file. Damage throws.
[[nodiscard]] std::optional<std::uint64_t> ReadFeedRecoveryCeiling(const std::filesystem::path& data_dir);
// `chunkdb.snapshot`: magic "CKSG", little-endian u64 generation,
// then CRC32 over the preceding 12 bytes (16 bytes total).
[[nodiscard]] std::vector<std::uint8_t> SerializeSnapshotGenerationRecord(
    std::uint64_t generation);
[[nodiscard]] bool TryParseSnapshotGenerationRecord(
    const std::vector<std::uint8_t>& bytes,
    std::uint64_t* out_generation);
enum class ConditionalIntentState {
    kRollback,
    kCommitted,
};
struct ConditionalIntentRecord {
    ConditionalIntentState state = ConditionalIntentState::kRollback;
    std::uint64_t wal_boundary = 0U;
};
[[nodiscard]] std::vector<std::uint8_t> ReadConditionalIntentBytes(const std::filesystem::path& path);
[[nodiscard]] ConditionalIntentRecord ReadConditionalIntent(const std::filesystem::path& path);
[[nodiscard]] bool TryParseConditionalIntent(
    const std::vector<std::uint8_t>& bytes,
    ConditionalIntentState* out_state,
    std::uint64_t* out_committed_wal_size);
[[nodiscard]] bool TryParseConditionalRollbackIntent(
    const std::vector<std::uint8_t>& bytes,
    std::uint64_t* out_committed_wal_size);
[[nodiscard]] bool IsValidInitializedStoreMarker(
    const std::vector<std::uint8_t>& bytes);
// `.chunkdb.initialized`: magic "CKID", little-endian u64 1, then CRC32 over
// the preceding 12 bytes (16 bytes total).
[[nodiscard]] std::vector<std::uint8_t> SerializeInitializedStoreMarker();

// Conditional-intent artifacts live in one dedicated shallow directory so
// startup recovery scans O(pending intents) files instead of recursively
// walking the whole data tree. The intent file name embeds the WAL path
// relative to the data directory with `__` as the separator, which is
// unambiguous for the layout grammar (`L_<i>_<j>/C_<x>_<y>.wal`).
inline constexpr std::string_view kConditionalIntentDirName = ".chunkdb.intents";
// Process-lock control directory (holds writer.lock / writer.meta). It is not
// storage state and its lock file is held with exclusive open semantics on
// Windows, so data-directory walks that sync or read storage artifacts must
// skip it.
inline constexpr std::string_view kProcessLockDirName = ".chunkdb.lock";
[[nodiscard]] std::filesystem::path ConditionalIntentDirectory(
    const std::filesystem::path& data_dir);
[[nodiscard]] std::filesystem::path ConditionalIntentPath(
    const std::filesystem::path& data_dir,
    const Geometry& geometry,
    const ChunkCoord& coord);

// Serializes a chunk image. With zrle compression each section is stored
// compressed; the section CRCs cover the raw bytes either way. Non-empty
// `vars` adds a VARS section.
[[nodiscard]] std::vector<std::uint8_t> SerializeChunkImage(
    const Geometry& geometry,
    const ChunkCoord& chunk_coord,
    const std::vector<std::uint8_t>& payload,
    const std::vector<std::uint8_t>& presence_bitmap,
    CheckpointCompression compression,
    std::uint64_t revision,
    std::uint64_t commit_time_ms,
    const StoreId& store_id,
    const ChunkVars* vars = nullptr,
    const ChunkColumnState* chunk_columns = nullptr);
// The WAL file header for a chunk of this store.
[[nodiscard]] std::vector<std::uint8_t> BuildWalHeader(
    const ChunkCoord& chunk_coord,
    const StoreId& store_id,
    const FeatureFlags& features,
    std::uint8_t dims = 2);
// Parses and fully validates a chunk image of this store: header CRC, store
// id, coordinate, a non-zero revision, feature flags within the store's,
// the section directory, every section's size and CRC, and the VARS section
// (ChunkLayout::RequireValidVars). Throws std::runtime_error naming the
// defect.
// Moves chunk state laid out by schema version `version` (0: the empty state
// of no image) to the table's current version.
void BringToCurrentSchema(
    const Geometry& geometry,
    std::uint64_t version,
    const std::vector<std::uint8_t>& presence,
    std::vector<std::uint8_t>* payload,
    ChunkVars* vars);
[[nodiscard]] std::shared_ptr<const ChunkColumnState> DefaultChunkColumnsAt(
    const Geometry& geometry, std::uint64_t schema_version);
[[nodiscard]] bool ChunkColumnsPopulatedAt(
    const Geometry& geometry, std::uint64_t schema_version, const ChunkColumnState* state);
void BringChunkColumnsToSchema(
    const Geometry& geometry, std::uint64_t from_version, std::uint64_t to_version,
    std::shared_ptr<const ChunkColumnState>* state);
// Seed replay at a checked committed-empty boundary rather than applying a
// resurrection over a stale pre-deletion image. Equal-version artifacts must
// be empty under the current schema; older artifacts cannot override the cut.
bool ApplyRetainedEmptyBase(const Geometry& geometry, const ChunkIndexRecord& boundary,
    std::uint64_t& revision, std::uint64_t& commit_time_ms, std::uint64_t& schema_version,
    std::vector<std::uint8_t>& payload, std::vector<std::uint8_t>& presence, ChunkVars& vars,
    std::shared_ptr<const ChunkColumnState>& chunk_columns);
// The state comes back laid out by the image's own schema version
// (ChunkStateImage::schema_version); ReplayWal or BringToCurrentSchema moves
// it to the current one.
[[nodiscard]] ChunkStateImage ParseChunkImage(
    const std::vector<std::uint8_t>& bytes,
    const Geometry& geometry,
    const ChunkCoord& expected_chunk_coord,
    const StoreId& store_id,
    const FeatureFlags& store_features);
// Validates the measured file and complete directory from the same open file
// before allocating any section body.
// Value lookups reserve their working state at admission and use this scope
// for transient storage buffers whose size is known only after reading a
// header. Ordinary reads have no active capture.
class ScopedChunkReadCapture {
  public:
    explicit ScopedChunkReadCapture(const std::function<void(std::size_t)>* reserve) noexcept
        : previous_(current_) { current_ = reserve; }
    ~ScopedChunkReadCapture() { current_ = previous_; }
    ScopedChunkReadCapture(const ScopedChunkReadCapture&) = delete;
    ScopedChunkReadCapture& operator=(const ScopedChunkReadCapture&) = delete;
    static void Grow(std::size_t bytes) {
        if (current_ != nullptr) (*current_)(bytes);
    }
    [[nodiscard]] static bool Active() noexcept { return current_ != nullptr; }
  private:
    inline static thread_local const std::function<void(std::size_t)>* current_ = nullptr;
    const std::function<void(std::size_t)>* previous_;
};

[[nodiscard]] std::vector<std::uint8_t> LoadChunkImageFile(
    const std::filesystem::path& path, const Geometry& geometry, ChunkCoord coord,
    const StoreId& store_id, FeatureFlags store_features);
// Rewind and read the already measured and pinned image generation.
[[nodiscard]] std::vector<std::uint8_t> ReadChunkImageStream(
    std::istream& input, std::uint64_t file_size, const std::filesystem::path& label,
    const Geometry& geometry, ChunkCoord coord, const StoreId& store_id, FeatureFlags store_features);

// The values of block `block_index` of a state laid out by `layout`, one per
// column in schema order; the block must be present.
[[nodiscard]] std::vector<ColumnValue> DecodeBlockColumns(
    const ChunkLayout& layout,
    std::span<const std::uint8_t> payload,
    const ChunkVars& vars,
    std::size_t block_index,
    std::vector<std::uint8_t>* scratch = nullptr);

// Like DecodeBlockColumns, but decode the specified columns and leave NULL
// in all other schema slots.
[[nodiscard]] std::vector<ColumnValue> DecodeBlockSlots(const ChunkLayout& layout, std::span<const std::uint8_t> payload,
    const ChunkVars& vars, std::size_t block_index, std::span<const std::size_t> slots);

// Read-only stores cannot persist the deterministic clock and use an opaque
// process-local random token instead. Read-write stores use NextChunkVersion.
[[nodiscard]] std::uint64_t NewChunkVersionToken();

// The absolute coordinate of block `local` of chunk `chunk` on one axis of
// `width` blocks, or std::nullopt when it lies outside int64; it is then
// told as the pair [chunk, local] (docs/protocol/watch-and-durable-slots.md).
[[nodiscard]] inline std::optional<std::int64_t> BlockCoordinate(std::int64_t chunk, std::uint32_t width, std::size_t local) {
    const auto factor = static_cast<std::uint64_t>(width);
    const auto offset = static_cast<std::uint64_t>(local);
    if (chunk >= 0) {
        const auto limit = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) - offset;
        if (static_cast<std::uint64_t>(chunk) > limit / factor)
            return std::nullopt;
        return static_cast<std::int64_t>(static_cast<std::uint64_t>(chunk) * factor + offset);
    }
    // The first block of the chunk containing INT64_MIN can lie below it
    // for a non-power-of-two width; add the local offset before converting.
    const auto magnitude = 0ULL - static_cast<std::uint64_t>(chunk);
    const auto limit = (1ULL << 63U) + offset;
    if (magnitude > limit / factor)
        return std::nullopt;
    return std::bit_cast<std::int64_t>(std::uint64_t{0} - (magnitude * factor - offset));
}

}  // namespace chunkdb
