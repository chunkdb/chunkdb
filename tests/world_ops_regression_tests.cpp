// Focused regression tests for the ChunkDB remediation pass. Each test would
// fail on the specific defect it guards:
//   - CHUNKRANGE/CHUNKRADIUS extreme coordinates, byte budget, loop termination
//   - CHUNKPUT IF/CHUNKBATCH failure atomicity incl. WAL neutralization on restart
//   - deterministic chunk-version monotonicity across many reloads
//   - WALFLUSH bounded-tracking overflow fallback (success + fail-closed retry)
//   - WALFLUSH directory tracking, parallel syncs and checkpoints while it syncs
//   - eviction residency (a recently used chunk stays resident)
//   - scan contention fallback (a raced chunk is read through the cache)
//   - background checkpoint I/O failure: retry, reporting, and recovery
//   - empty-chunk GC failpoint ordering
//   - oversized-geometry rejection for conditional mutations

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "chunkdb/bit_codec.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/protocol.hpp"
#include "../src/chunk_store_internal.hpp"
#include "chunk_file_header.hpp"
#include "checkpoint.hpp"
#include "backup_metadata_test_access.hpp"
#include "test_utils.hpp"

#ifndef _WIN32
#include <unistd.h>
#endif

namespace {

void SetEnvVar(const char* key, const char* value) {
#ifdef _WIN32
    _putenv_s(key, value);
#else
    setenv(key, value, 1);
#endif
}

void UnsetEnvVar(const char* key) {
#ifdef _WIN32
    _putenv_s(key, "");
#else
    unsetenv(key);
#endif
}

class ScopedEnv {
  public:
    ScopedEnv(const char* key, const char* value) : key_(key) { SetEnvVar(key_, value); }
    ~ScopedEnv() { UnsetEnvVar(key_); }
    ScopedEnv(const ScopedEnv&) = delete;
    ScopedEnv& operator=(const ScopedEnv&) = delete;

  private:
    const char* key_;
};

std::vector<std::uint8_t> ReadFileBytes(const std::filesystem::path& path) {
    std::ifstream input(path, std::ios::binary);
    assert(input.is_open());
    return {
        std::istreambuf_iterator<char>(input),
        std::istreambuf_iterator<char>()};
}

void WriteFileBytes(
    const std::filesystem::path& path,
    const std::vector<std::uint8_t>& bytes) {
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    assert(output.is_open());
    output.write(
        reinterpret_cast<const char*>(bytes.data()),
        static_cast<std::streamsize>(bytes.size()));
    output.flush();
    assert(output.good());
}

bool HasRollbackIntent(const std::filesystem::path& data_dir) {
    for (const auto& entry :
         std::filesystem::recursive_directory_iterator(data_dir)) {
        if (entry.is_regular_file() &&
            entry.path().extension() == ".rollback") {
            return true;
        }
    }
    return false;
}

chunkdb::StoreConfig BaseConfig(const std::filesystem::path& data_dir) {
    return chunkdb::StoreConfig{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 5,
        },
        .data_dir = data_dir,
        .durability_mode = chunkdb::DurabilityMode::kRelaxed,
        .checkpoint_update_interval = 1000,
        .checkpoint_wal_bytes = 1024 * 1024,
        .wal_group_commit_updates = 1,
        .max_loaded_chunks = 128,
        .allow_multiple_processes = false,
    };
}

// ---- CHUNKRANGE / CHUNKRADIUS bounds and extreme coordinates ---------------

void TestRangeExtremeCoordinatesTerminate() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-range-extreme");
    chunkdb::ChunkStore store(BaseConfig(dir.path()));

    constexpr std::int64_t kMin = std::numeric_limits<std::int64_t>::min();
    constexpr std::int64_t kMax = std::numeric_limits<std::int64_t>::max();

    // The full-domain request must be rejected as a bounded error (too many
    // chunks) rather than overflowing or looping forever.
    bool threw = false;
    try {
        (void)store.ReadChunkRange(kMin, 0, kMax, 0);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    assert(threw);

    // A single-element range ending at INT64_MAX must terminate normally.
    const auto at_max = store.ReadChunkRange(kMax, kMax, kMax, kMax);
    assert(at_max.empty());  // nothing populated there
    const auto at_min = store.ReadChunkRange(kMin, kMin, kMin, kMin);
    assert(at_min.empty());

    // A populated single-element range at INT64_MAX round-trips.
    store.SetChunkStateBits(
        kMax,
        kMax,
        std::string(store.geometry().ChunkPayloadBits(), '1'),
        std::string(store.geometry().ChunkBlockCount(), '1'));
    const auto populated = store.ReadChunkRange(kMax, kMax, kMax, kMax);
    assert(populated.size() == 1);
    assert(populated[0].coord.x == kMax && populated[0].coord.y == kMax);
}

void TestRangeByteBudget() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-range-bytes");
    // A geometry whose per-chunk state (288 KiB) is large enough that only
    // 227 chunks fit inside the 64 MiB response cap.
    auto config = BaseConfig(dir.path());
    config.geometry = {
        .large_chunk_width_chunks = 2,
        .large_chunk_height_chunks = 2,
        .chunk_width_blocks = 512,
        .chunk_height_blocks = 512,
        .block_bits = 8,
    };
    chunkdb::ChunkStore store(config);

    const auto payload_bits = std::string(store.geometry().ChunkPayloadBits(), '1');
    const auto presence_bits = std::string(store.geometry().ChunkBlockCount(), '1');
    auto payload = std::vector<std::uint8_t>(store.geometry().ChunkPayloadBytes(), 0U);
    auto presence = std::vector<std::uint8_t>((store.geometry().ChunkBlockCount() + 7U) / 8U, 0U);
    chunkdb::BitCodec::WriteBits(payload, 0, payload_bits);
    chunkdb::BitCodec::WriteBits(presence, 0, presence_bits);
    // A 16x16 (256-chunk) range would exceed 64 MiB. Populate it and confirm
    // the byte cap rejects the request instead of allocating it.
    for (std::int64_t cx = 0; cx < 16; ++cx) {
        for (std::int64_t cy = 0; cy < 16; ++cy) {
            store.SetChunkStateBytes(cx, cy, payload, presence);
        }
    }
    bool threw = false;
    try {
        (void)store.ReadChunkRange(0, 0, 15, 15);
    } catch (const std::out_of_range&) {
        threw = true;
    }
    assert(threw);

    // A small sub-range stays within budget and returns entries.
    const auto ok = store.ReadChunkRange(0, 0, 1, 1);
    assert(ok.size() == 4);
}

void TestRadiusReads() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-radius");
    chunkdb::ChunkStore store(BaseConfig(dir.path()));
    const auto payload = std::string(store.geometry().ChunkPayloadBits(), '1');
    const auto presence = std::string(store.geometry().ChunkBlockCount(), '1');

    // Populate a plus-shape of chunks around the origin plus a corner.
    const std::vector<std::pair<std::int64_t, std::int64_t>> populated = {
        {0, 0}, {1, 0}, {-1, 0}, {0, 1}, {0, -1}, {2, 2}};
    for (const auto& [cx, cy] : populated) {
        store.SetChunkStateBits(cx, cy, payload, presence);
    }

    // Radius 1 (disc) includes the plus but excludes the (2,2) corner.
    const auto within = store.ReadChunkRadius(0, 0, 1);
    std::set<std::pair<std::int64_t, std::int64_t>> got;
    for (const auto& entry : within) {
        got.insert({entry.coord.x, entry.coord.y});
    }
    assert(got.count({0, 0}) == 1);
    assert(got.count({1, 0}) == 1);
    assert(got.count({0, -1}) == 1);
    assert(got.count({2, 2}) == 0);
    // Ascending (cx, cy) ordering.
    for (std::size_t i = 1; i < within.size(); ++i) {
        const auto& a = within[i - 1].coord;
        const auto& b = within[i].coord;
        assert(a.x < b.x || (a.x == b.x && a.y < b.y));
    }

    // Negative radius is rejected; an over-large radius is rejected before any
    // read (disc would exceed the configured chunk bound).
    bool neg_threw = false;
    try {
        (void)store.ReadChunkRadius(0, 0, -1);
    } catch (const std::invalid_argument&) {
        neg_threw = true;
    }
    assert(neg_threw);
    bool big_threw = false;
    try {
        (void)store.ReadChunkRadius(0, 0, 1000);
    } catch (const std::invalid_argument&) {
        big_threw = true;
    }
    assert(big_threw);
}

// ---- Conditional-mutation failure atomicity --------------------------------

void TestBatchCheckpointFailureKeepsCommitAcrossReopen() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-batch-atomic");
    auto config = BaseConfig(dir.path());
    config.durability_mode = chunkdb::DurabilityMode::kFsyncCheckpoint;
    config.checkpoint_update_interval = 1;  // checkpoint fires on the batch

    const std::string old_payload = "10101";
    {
        chunkdb::ChunkStore store(config);
        // 1. Create an existing chunk (this also checkpoints it durably).
        store.SetBlockBits(0, 0, old_payload);
        assert(store.GetBlockBits(0, 0) == old_payload);

        // Once the single full-state WAL record commits, a later checkpoint
        // failure cannot be returned as though the batch were absent.
        std::vector<chunkdb::ChunkBatchOp> ops;
        ops.push_back({.set = true, .x = 0, .y = 0, .bits = "01010"});
        chunkdb::ChunkMutationResult result;
        {
            ScopedEnv fp(
                "CHUNKDB_FAILPOINT_CHECKPOINT_BEFORE_IMAGE_REPLACE_ONCE", "1");
            result = store.ApplyChunkBatch(0, 0, false, 0, ops);
        }
        assert(result.ok);
        assert(store.GetBlockBits(0, 0) == "01010");

        store.SetBlockBits(1, 1, "11100");
        store.WalBarrier();
        assert(store.GetBlockBits(0, 0) == "01010");
    }

    // Reopening preserves the acknowledged batch and the later write.
    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "01010");
        assert(recovered.GetBlockBits(1, 1) == "11100");
    }
}

void TestCasCheckpointFailureKeepsCommitAcrossReopen() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-cas-atomic");
    auto config = BaseConfig(dir.path());
    config.durability_mode = chunkdb::DurabilityMode::kFsyncCheckpoint;
    config.checkpoint_update_interval = 1;
    const chunkdb::Geometry geometry(config.geometry);
    const std::string payload(geometry.ChunkPayloadBits(), '0');
    const std::string presence(geometry.ChunkBlockCount(), '1');
    std::uint64_t committed_version = 0U;

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "11111");
        const auto version = store.GetChunkVersion(0, 0);
        const auto state_before = store.GetChunkStateBits(0, 0);

        chunkdb::ChunkMutationResult result;
        {
            constexpr const char* kFailpoint = "CHUNKDB_FAILPOINT_CHECKPOINT_BEFORE_IMAGE_REPLACE_ONCE";
            ScopedEnv fp(kFailpoint, "1");
            result = store.CasChunkState(
                0,
                0,
                version,
                payload,
                presence);
            const char* armed = std::getenv(kFailpoint);
            assert(armed == nullptr || armed[0] == '\0');
        }
        assert(result.ok && result.version > version);
        committed_version = result.version;
        assert(store.GetChunkStateBits(0, 0) != state_before);
    }
    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "00000");
        assert(recovered.GetChunkStateBits(0, 0) == payload + "|" + presence);
        assert(recovered.GetChunkVersion(0, 0) == committed_version);
    }
}

// ---- Deterministic version monotonicity ------------------------------------

void TestVersionMonotonicAcrossManyReloads() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-version-clock");
    auto config = BaseConfig(dir.path());

    std::set<std::uint64_t> seen;
    std::uint64_t last = 0;
    int write = 0;
    for (int restart = 0; restart < 12; ++restart) {
        chunkdb::ChunkStore store(config);
        if (restart > 0) {
            // The persisted revision survives the restart unchanged.
            assert(store.GetChunkVersion(0, 0) == last);
        }
        for (int i = 0; i < 5; ++i, ++write) {
            store.SetBlockBits(0, 0, write % 2 == 0 ? "10101" : "01010");
            const auto v = store.GetChunkVersion(0, 0);
            // Each content change issues a version that is unique and
            // strictly greater than every version issued before, including
            // across restarts.
            assert(seen.insert(v).second);
            assert(v > last);
            last = v;
        }
    }
}

// A clock whose durable ceiling is at the top of the token range refuses
// every write, however many follow, and never wraps to token zero.
void TestExhaustedVersionClockRefusesEveryWrite() {
    constexpr auto kMax = std::numeric_limits<std::uint64_t>::max();
    for (const std::uint64_t ceiling : {kMax, kMax - 1U}) {
        chunkdb::test::ScopedTempDir dir("chunkdb-reg-version-exhausted");
        const auto config = BaseConfig(dir.path());
        std::uint64_t revision = 0;
        std::string bits;
        {
            chunkdb::ChunkStore store(config);
            store.SetBlockBits(0, 0, "10101");
            revision = store.GetChunkVersion(0, 0);
            bits = store.GetBlockBits(0, 0);
        }
        const auto clock_path = dir.path() / "chunkdb.version";
        WriteFileBytes(clock_path, chunkdb::SerializeVersionClockRecord(ceiling));
        for (int reopen = 0; reopen < 2; ++reopen) {
            chunkdb::ChunkStore store(config);
            for (int write = 0; write < 3; ++write) {
                bool refused = false;
                try {
                    store.SetBlockBits(write, 0, "01010");
                } catch (const std::overflow_error& error) {
                    refused = std::string(error.what()).find("chunk version clock exhausted") != std::string::npos;
                }
                assert(refused);
            }
            assert(store.GetChunkVersion(0, 0) == revision);
            assert(store.GetBlockBits(0, 0) == bits);
            assert(store.GetBlockBits(1, 0) == "00000");
            assert(ReadFileBytes(clock_path) == chunkdb::SerializeVersionClockRecord(ceiling));
        }
    }
}

// Writers that reach an exhausted clock at the same time all take the
// refusal path: none is issued a token, and the clock record stays as it was.
void TestExhaustedVersionClockRefusesConcurrentWrites() {
    constexpr auto kCeiling = std::numeric_limits<std::uint64_t>::max();
    constexpr int kThreads = 8;
    constexpr int kWritesPerThread = 8;
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-version-exhausted-mt");
    const auto config = BaseConfig(dir.path());
    std::uint64_t revision = 0;
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
        revision = store.GetChunkVersion(0, 0);
    }
    const auto clock_path = dir.path() / "chunkdb.version";
    WriteFileBytes(clock_path, chunkdb::SerializeVersionClockRecord(kCeiling));

    chunkdb::ChunkStore store(config);
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::atomic<int> refused{0};
    std::atomic<int> other{0};
    std::vector<std::thread> writers;
    for (int t = 0; t < kThreads; ++t) {
        writers.emplace_back([&, t] {
            ready.fetch_add(1);
            while (!go.load()) {
                std::this_thread::yield();
            }
            for (int write = 0; write < kWritesPerThread; ++write) {
                try {
                    // Distinct chunks, so the writers meet only at the clock.
                    store.SetBlockBits(16 + t * 16, write * 16, "01010");
                    other.fetch_add(1);
                } catch (const std::overflow_error& error) {
                    if (std::string(error.what()).find("chunk version clock exhausted") != std::string::npos) {
                        refused.fetch_add(1);
                    } else {
                        other.fetch_add(1);
                    }
                } catch (...) {
                    other.fetch_add(1);
                }
            }
        });
    }
    while (ready.load() < kThreads) {
        std::this_thread::yield();
    }
    go.store(true);
    for (auto& writer : writers) {
        writer.join();
    }
    assert(refused.load() == kThreads * kWritesPerThread);
    assert(other.load() == 0);
    assert(store.GetChunkVersion(0, 0) == revision);
    assert(store.GetBlockBits(0, 0) == "10101");
    for (int t = 0; t < kThreads; ++t) {
        for (int write = 0; write < kWritesPerThread; ++write) {
            assert(store.GetBlockBits(16 + t * 16, write * 16) == "00000");
        }
    }
    assert(ReadFileBytes(clock_path) == chunkdb::SerializeVersionClockRecord(kCeiling));
}

// A pre-2.0 artifact inside a store can only be damage or a copied file: the
// engine reads only the current format and fails the load instead of
// interpreting it.
void TestPre20ArtifactsAreRejected() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-pre20-image");
    auto config = BaseConfig(dir.path());
    config.checkpoint_update_interval = 1;
    const chunkdb::Geometry geometry(config.geometry);
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
    }
    const auto image_path = chunkdb::ChunkDataPath(dir.path(), geometry, {0, 0});
    auto image = ReadFileBytes(image_path);
    assert(image.size() > 10U);
    const std::string pre20_magic = "CHKDATA1";  // images of 1.x and 2.0 development builds
    std::copy(pre20_magic.begin(), pre20_magic.end(), image.begin());
    WriteFileBytes(image_path, image);
    const auto clock_before = ReadFileBytes(dir.path() / "chunkdb.version");
    bool rejected = false;
    try {
        chunkdb::ChunkStore store(config);
        (void)store.GetBlockBits(0, 0);
    } catch (const std::exception& e) {
        rejected = std::string(e.what()).find("chunk file header magic mismatch") != std::string::npos;
    }
    assert(rejected);
    assert(ReadFileBytes(image_path) == image && ReadFileBytes(dir.path() / "chunkdb.version") == clock_before);

    // The 8-byte clock ceiling of development builds before the checked record.
    chunkdb::test::ScopedTempDir clock_dir("chunkdb-reg-pre20-clock");
    const auto clock_config = BaseConfig(clock_dir.path());
    { chunkdb::ChunkStore store(clock_config); }
    WriteFileBytes(clock_dir.path() / "chunkdb.version", std::vector<std::uint8_t>(8, 0x11U));
    rejected = false;
    try {
        chunkdb::ChunkStore store(clock_config);
    } catch (const std::exception& e) {
        rejected = std::string(e.what()).find("version bookkeeping") != std::string::npos;
    }
    assert(rejected);
}

void TestBothVersionRecordsMissingRefusesWithoutPublication() {
    for (const bool checkpoint : {false, true}) {
        chunkdb::test::ScopedTempDir dir("chunkdb-reg-both-version-records");
        auto config = BaseConfig(dir.path());
        if (checkpoint) config.checkpoint_update_interval = 1;
        std::uint64_t revision = 0;
        {
            chunkdb::ChunkStore store(config);
            store.SetBlockBits(0, 0, "10101");
            revision = store.GetChunkVersion(0, 0);
        }
        const auto scan = chunkdb::ScanStartupRecovery(dir.path());
        assert(checkpoint ? scan.checkpoint_files > 0 : scan.wal_files > 0);
        const auto generation = ReadFileBytes(dir.path() / "chunkdb.snapshot");
        assert(std::filesystem::remove(dir.path() / "chunkdb.version"));
        assert(std::filesystem::remove(dir.path() / ".chunkdb.initialized"));
        bool refused = false;
        try { chunkdb::ChunkStore writer(config); }
        catch (const std::runtime_error& error) {
            const std::string message = error.what();
            refused = message.find("both version bookkeeping records are missing") != std::string::npos &&
                      message.find("Restore a consistent backup") != std::string::npos;
        }
        assert(refused);
        assert(!std::filesystem::exists(dir.path() / "chunkdb.version"));
        assert(!std::filesystem::exists(dir.path() / ".chunkdb.initialized"));
        assert(ReadFileBytes(dir.path() / "chunkdb.snapshot") == generation);
        config.access_mode = chunkdb::AccessMode::kReadOnly;
        chunkdb::ChunkStore reader(config);
        assert(!reader.CompletedRevision());
        const auto block = reader.GetBlockWithVersion(0, 0);
        assert(block.version == revision && block.values);
    }
    // No chunk artifacts: interrupted manifest-only initialization stays valid.
    chunkdb::test::ScopedTempDir empty("chunkdb-reg-empty-version-records");
    const auto config = BaseConfig(empty.path());
    { chunkdb::ChunkStore store(config); }
    assert(std::filesystem::remove(empty.path() / "chunkdb.version"));
    assert(std::filesystem::remove(empty.path() / ".chunkdb.initialized"));
    { chunkdb::ChunkStore store(config); assert(store.CompletedRevision()); }
    assert(std::filesystem::exists(empty.path() / "chunkdb.version"));
    assert(std::filesystem::exists(empty.path() / ".chunkdb.initialized"));
}

void TestStartupInventoryCapClassification() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-inventory-cap");
    const auto own = dir.path() / "L_0_0";
    std::filesystem::create_directory(own);
    for (const char* name : {"a.bin", "b.bin", "c.bin"}) WriteFileBytes(own / name, {});
    const auto complete = chunkdb::ScanStartupRecovery(dir.path(), 3U);
    assert(!complete.scan_capped && complete.wal_files == 0U && complete.checkpoint_files == 0U);
    // Unknown extension files still consume the inventory bound; a partial
    // scan cannot prove the directory contains no initialized chunk artifacts.
    const auto partial = chunkdb::ScanStartupRecovery(dir.path(), 2U);
    assert(partial.scan_capped && partial.wal_files == 0U && partial.checkpoint_files == 0U);
}


void TestStartupInventoryErrorRefusesWithoutPublication() {
    chunkdb::test::ScopedTempDir wrong_root("chunkdb-reg-inventory-not-directory");
    const auto file = wrong_root.path() / "file";
    WriteFileBytes(file, {});
    const auto invalid = chunkdb::ScanStartupRecovery(file);
    assert(invalid.scan_error && !invalid.scan_capped);
    assert(invalid.wal_files == 0U && invalid.checkpoint_files == 0U);

#ifndef _WIN32
    // Permissions produce an actual recursive-iterator failure, not a capped
    // inventory or a production failpoint. Root can read mode-000 directories.
    if (geteuid() == 0) {
        std::fprintf(stderr, "SKIP unreadable startup inventory: root bypasses directory permissions\n");
        return;
    }
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-inventory-unreadable");
    auto config = BaseConfig(dir.path());
    std::uint64_t revision = 0;
    {
        chunkdb::ChunkStore writer(config);
        writer.SetBlockBits(0, 0, "10101");
        revision = writer.GetChunkVersion(0, 0);
    }
    const auto generation = ReadFileBytes(dir.path() / "chunkdb.snapshot");
    const auto own = chunkdb::ChunkWalPath(dir.path(), chunkdb::Geometry(config.geometry), {0, 0}).parent_path();
    const auto readable = std::filesystem::status(own).permissions();
    struct RestorePermissions {
        std::filesystem::path path;
        std::filesystem::perms permissions;
        ~RestorePermissions() {
            std::error_code error;
            std::filesystem::permissions(path, permissions, error);
        }
    } restore{own, readable};
    std::filesystem::permissions(own, std::filesystem::perms::none);
    const auto scan = chunkdb::ScanStartupRecovery(dir.path());
    assert(scan.scan_error == std::errc::permission_denied);
    assert(!scan.scan_capped && scan.wal_files == 0U && scan.checkpoint_files == 0U);
    assert(std::filesystem::remove(dir.path() / "chunkdb.version"));
    assert(std::filesystem::remove(dir.path() / ".chunkdb.initialized"));
    bool refused = false;
    try { chunkdb::ChunkStore writer(config); }
    catch (const std::filesystem::filesystem_error& error) {
        // Complete coordinate admission now detects this unavailable shard
        // before revision bookkeeping can publish a replacement clock.
        refused = error.code() == std::errc::permission_denied;
    }
    catch (const std::runtime_error& error) {
        const std::string message = error.what();
        refused = message.find("startup inventory is unavailable") != std::string::npos &&
                  message.find("Restore a consistent backup") != std::string::npos;
    }
    assert(refused);
    assert(!std::filesystem::exists(dir.path() / "chunkdb.version"));
    assert(!std::filesystem::exists(dir.path() / ".chunkdb.initialized"));
    assert(ReadFileBytes(dir.path() / "chunkdb.snapshot") == generation);
    std::filesystem::permissions(own, readable);
    config.access_mode = chunkdb::AccessMode::kReadOnly;
    chunkdb::ChunkStore reader(config);
    assert(!reader.CompletedRevision());
    const auto block = reader.GetBlockWithVersion(0, 0);
    assert(block.version == revision && block.values);
#endif
}

void TestVersionBookkeepingDamageFailsClosed() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-version-damage");
    const auto config = BaseConfig(dir.path());
    const auto version_path = dir.path() / "chunkdb.version";

    std::uint64_t stale = 0;
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
        stale = store.GetChunkVersion(0, 0);
    }
    auto valid_record = ReadFileBytes(version_path);
    assert(valid_record.size() == 16);
    const auto marker_path = dir.path() / ".chunkdb.initialized";
    const auto valid_marker = ReadFileBytes(marker_path);
    assert(std::filesystem::remove(marker_path));

    // The valid clock restores the missing marker and keeps the persisted
    // revision. The retained token matches until the next mutation advances it.
    std::uint64_t advanced = 0;
    {
        chunkdb::ChunkStore store(config);
        assert(ReadFileBytes(marker_path) == valid_marker);
        assert(store.GetChunkVersion(0, 0) == stale);
        const std::vector<chunkdb::ChunkBatchOp> ops = {
            {.set = true, .x = 0, .y = 0, .bits = "01010"}};
        const auto batch = store.ApplyChunkBatch(0, 0, true, stale, ops);
        assert(batch.ok);
        advanced = batch.version;
        assert(advanced > stale);
        const auto state = store.GetChunkStateBits(0, 0);
        const auto separator = state.find('|');
        const auto cas = store.CasChunkState(
            0, 0, stale, state.substr(0, separator), state.substr(separator + 1));
        assert(!cas.ok);
    }

    const auto expect_damage_rejected = [&](const std::vector<std::uint8_t>* replacement) {
        if (replacement == nullptr) {
            std::error_code ec;
            assert(std::filesystem::remove(version_path, ec));
            assert(!ec);
        } else {
            WriteFileBytes(version_path, *replacement);
        }
        bool threw = false;
        try {
            chunkdb::ChunkStore damaged(config);
        } catch (const std::exception&) {
            threw = true;
        }
        assert(threw);
        WriteFileBytes(version_path, valid_record);
        chunkdb::ChunkStore healthy(config);
        // The persisted revision is unaffected by bookkeeping repair, and a
        // fresh mutation still issues a strictly newer token.
        assert(healthy.GetChunkVersion(0, 0) == advanced);
        healthy.SetBlockBits(1, 1, healthy.GetBlockBits(1, 1) == "11111" ? "00000" : "11111");
        assert(healthy.GetChunkVersion(0, 0) > advanced);
        advanced = healthy.GetChunkVersion(0, 0);
        valid_record = ReadFileBytes(version_path);
    };

    expect_damage_rejected(nullptr);
    const std::vector<std::uint8_t> truncated(valid_record.begin(), valid_record.begin() + 7);
    expect_damage_rejected(&truncated);
    auto corrupt = valid_record;
    corrupt[5] ^= 0x80U;
    expect_damage_rejected(&corrupt);
    auto oversized = valid_record;
    oversized.push_back(0U);
    expect_damage_rejected(&oversized);

    for (const char* failpoint :
         {"CHUNKDB_FAILPOINT_VERSION_STAT_FAIL_ONCE",
          "CHUNKDB_FAILPOINT_VERSION_READ_FAIL_ONCE"}) {
        bool threw = false;
        {
            ScopedEnv fp(failpoint, "1");
            try {
                chunkdb::ChunkStore damaged(config);
            } catch (const std::exception&) {
                threw = true;
            }
        }
        assert(threw);
        chunkdb::ChunkStore healthy(config);
        assert(healthy.GetChunkVersion(0, 0) != stale);
        valid_record = ReadFileBytes(version_path);
    }
}

enum class ConditionalKind {
    kCas,
    kBatch,
};

void ApplyConditional(
    ConditionalKind kind,
    chunkdb::ChunkStore* store,
    std::uint64_t expected_version) {
    if (kind == ConditionalKind::kCas) {
        (void)store->CasChunkState(
            0,
            0,
            expected_version,
            std::string(store->geometry().ChunkPayloadBits(), '1'),
            std::string(store->geometry().ChunkBlockCount(), '1'));
    } else {
        const std::vector<chunkdb::ChunkBatchOp> ops = {
            {.set = true, .x = 0, .y = 0, .bits = "01010"}};
        (void)store->ApplyChunkBatch(
            0, 0, true, expected_version, ops);
    }
}

void RunIntentEstablishmentFailureCase(
    ConditionalKind kind,
    const char* failpoint) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-intent-establish");
    auto config = BaseConfig(dir.path());
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1'000'000;

    const bool published = std::string_view(failpoint) == "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE";
    std::uint64_t expected = 0;
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
        expected = store.GetChunkVersion(0, 0);

        bool threw = false;
        {
            ScopedEnv fp(failpoint, "1");
            try {
                ApplyConditional(kind, &store, expected);
            } catch (const std::exception&) {
                threw = true;
            }
        }
        assert(threw);
        assert(store.GetChunkVersion(0, 0) == expected);
        assert(store.GetBlockBits(0, 0) == "10101");
        assert(HasRollbackIntent(dir.path()) == published);

        bool refused = false;
        try { store.SetBlockBits(1, 1, "11100"); }
        catch (const std::runtime_error& error) {
            refused = std::string_view(error.what()).find("fail-closed") != std::string_view::npos;
        }
        assert(refused == published);
    }
    {
        chunkdb::ChunkStore restarted(config);
        assert(restarted.GetBlockBits(0, 0) == "10101");
        if (published) {
            assert(!restarted.BlockExists(1, 1));
            restarted.SetBlockBits(1, 1, "11100");
        }
        assert(restarted.GetBlockBits(1, 1) == "11100");
        assert(!HasRollbackIntent(dir.path()));
    }
    {
        chunkdb::ChunkStore crash_style_restart(config);
        assert(crash_style_restart.GetBlockBits(0, 0) == "10101");
        assert(crash_style_restart.GetBlockBits(1, 1) == "11100");
    }
}

void TestIntentEstablishmentFailuresLeaveLiveStateUsable() {
    for (const auto kind : {ConditionalKind::kCas, ConditionalKind::kBatch}) {
        for (const char* failpoint :
             {"CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_WRITE_FAIL_ONCE",
              "CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_SYNC_FAIL_ONCE",
              "CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_CLOSE_FAIL_ONCE",
              "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE",
              "CHUNKDB_FAILPOINT_CONDITIONAL_BEFORE_INTENT_PUBLISH_ONCE"}) {
            RunIntentEstablishmentFailureCase(kind, failpoint);
        }
    }
}

void RunPreExistingCommittedIntentFailureCase(
    ConditionalKind kind,
    const char* failpoint) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-intent-preexisting");
    auto config = BaseConfig(dir.path());
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1'000'000;

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
        {
            ScopedEnv retain(
                "CHUNKDB_FAILPOINT_CONDITIONAL_INTENT_UNLINK_FAIL_ONCE", "1");
            ApplyConditional(kind, &store, store.GetChunkVersion(0, 0));
        }
        const std::string committed =
            kind == ConditionalKind::kCas ? "11111" : "01010";
        assert(store.GetBlockBits(0, 0) == committed);
        assert(HasRollbackIntent(dir.path()));
        store.SetBlockBits(0, 0, "00001");
        store.SetBlockBits(2, 2, "00001");

        bool threw = false;
        {
            ScopedEnv fp(failpoint, "1");
            try {
                ApplyConditional(kind, &store, store.GetChunkVersion(0, 0));
            } catch (const std::exception&) {
                threw = true;
            }
        }
        assert(threw);
        assert(store.GetBlockBits(0, 0) == "00001");
        assert(store.GetBlockBits(2, 2) == "00001");
        store.SetBlockBits(1, 1, "00110");
        store.WalBarrier();
    }
    {
        chunkdb::ChunkStore restarted(config);
        assert(restarted.GetBlockBits(0, 0) == "00001");
        assert(restarted.GetBlockBits(1, 1) == "00110");
        assert(restarted.GetBlockBits(2, 2) == "00001");
        assert(!HasRollbackIntent(dir.path()));
    }
}

void TestPreExistingCommittedIntentFailuresAreSafe() {
    for (const auto kind : {ConditionalKind::kCas, ConditionalKind::kBatch}) {
        RunPreExistingCommittedIntentFailureCase(
            kind, "CHUNKDB_FAILPOINT_ROLLBACK_INTENT_INSPECT_FAIL_ONCE");
        RunPreExistingCommittedIntentFailureCase(
            kind, "CHUNKDB_FAILPOINT_ROLLBACK_INTENT_REPLACE_FAIL_ONCE");
    }
}

void TestCommittedIntentCleanupFailuresRemainCommitted() {
    for (const auto kind : {ConditionalKind::kCas, ConditionalKind::kBatch}) {
        for (const bool sync_failure : {false, true}) {
            chunkdb::test::ScopedTempDir dir("chunkdb-reg-intent-commit-cleanup");
            auto config = BaseConfig(dir.path());
            config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
            config.checkpoint_update_interval = 1'000'000;
            config.checkpoint_wal_bytes = 1'000'000;
            const auto committed = kind == ConditionalKind::kCas ? "11111" : "01010";
            {
                chunkdb::ChunkStore store(config);
                store.SetBlockBits(0, 0, "10101");
                ScopedEnv failure(sync_failure ?
                    "CHUNKDB_FAILPOINT_CONDITIONAL_INTENT_AFTER_UNLINK_BEFORE_DIR_SYNC_ONCE" :
                    "CHUNKDB_FAILPOINT_CONDITIONAL_INTENT_UNLINK_FAIL_ONCE", "1");
                ApplyConditional(kind, &store, store.GetChunkVersion(0, 0));
                assert(store.GetBlockBits(0, 0) == committed);
                bool fenced = false;
                try { store.WalBarrier(); }
                catch (const std::runtime_error& error) {
                    fenced = std::string_view(error.what()).find("fail-closed") != std::string_view::npos;
                }
                assert(fenced == sync_failure);
            }
            chunkdb::ChunkStore restarted(config);
            assert(restarted.GetBlockBits(0, 0) == committed);
            assert(!HasRollbackIntent(dir.path()));
        }
    }
}

// Fails every log line containing `needle` while it exists.
class FailingLogSink {
  public:
    FailingLogSink(const char* needle, int* failed) {
        chunkdb::SetLogSinkForTests([needle, failed](const std::string& line) {
            if (line.find(needle) != std::string::npos) {
                ++*failed;
                throw std::bad_alloc();
            }
        });
    }
    ~FailingLogSink() { chunkdb::ResetLogSinkForTests(); }
    FailingLogSink(const FailingLogSink&) = delete;
    FailingLogSink& operator=(const FailingLogSink&) = delete;
};

void RunRejectedConditionalRollbackCase(
    ConditionalKind kind,
    const char* rollback_failpoint,
    bool seed_existing_wal,
    const char* failing_log = nullptr) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-conditional-rollback");
    auto config = BaseConfig(dir.path());
    config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.checkpoint_update_interval = 1000000;
    config.checkpoint_wal_bytes = 1000000;

    {
        chunkdb::ChunkStore store(config);
        if (seed_existing_wal) {
            store.SetBlockBits(0, 0, "10101");
        }
        const auto expected = store.GetChunkVersion(0, 0);

        bool threw = false;
        std::string error;
        int failed_logs = 0;
        {
            ScopedEnv after_append(
                "CHUNKDB_FAILPOINT_CONDITIONAL_AFTER_WAL_APPEND_ONCE", "1");
            ScopedEnv rollback_failure(rollback_failpoint, "1");
            std::optional<FailingLogSink> sink;
            if (failing_log != nullptr) sink.emplace(failing_log, &failed_logs);
            try {
                if (kind == ConditionalKind::kCas) {
                    (void)store.CasChunkState(
                        0,
                        0,
                        expected,
                        std::string(store.geometry().ChunkPayloadBits(), '1'),
                        std::string(store.geometry().ChunkBlockCount(), '1'));
                } else {
                    const std::vector<chunkdb::ChunkBatchOp> ops = {
                        {.set = true, .x = 0, .y = 0, .bits = "01010"}};
                    (void)store.ApplyChunkBatch(0, 0, true, expected, ops);
                }
            } catch (const std::exception& e) {
                threw = true;
                error = e.what();
            }
        }
        assert(threw);
        // A failed log line neither replaces the error nor skips failing closed.
        assert(failed_logs == (failing_log != nullptr ? 1 : 0));
        assert(error.find("injected conditional-mutation failure after WAL append") != std::string::npos);
        assert(store.GetBlockBits(0, 0) ==
               (seed_existing_wal ? "10101" : "00000"));

        // Rollback failure poisons all later durability-changing operations.
        bool barrier_threw = false;
        try {
            store.WalBarrier();
        } catch (const std::exception&) {
            barrier_threw = true;
        }
        assert(barrier_threw);
    }

    // Startup consumes the durable rollback intent before WAL replay.
    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) ==
               (seed_existing_wal ? "10101" : "00000"));
        recovered.SetBlockBits(1, 1, "11100");
        recovered.WalBarrier();
    }
    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) ==
               (seed_existing_wal ? "10101" : "00000"));
        assert(recovered.GetBlockBits(1, 1) == "11100");
    }
}

void TestConditionalRollbackFailuresRecoverFailClosed() {
    for (const auto kind : {ConditionalKind::kCas, ConditionalKind::kBatch}) {
        RunRejectedConditionalRollbackCase(
            kind, "CHUNKDB_FAILPOINT_WAL_EXISTS_STAT_FAIL_ONCE", false);
        RunRejectedConditionalRollbackCase(
            kind, "CHUNKDB_FAILPOINT_WAL_REMOVE_FAIL_ONCE", false);
        RunRejectedConditionalRollbackCase(
            kind, "CHUNKDB_FAILPOINT_WAL_ROLLBACK_SYNC_FAIL_ONCE", false);
        RunRejectedConditionalRollbackCase(
            kind, "CHUNKDB_FAILPOINT_WAL_RESIZE_FAIL_ONCE", true);
        RunRejectedConditionalRollbackCase(
            kind, "CHUNKDB_FAILPOINT_WAL_ROLLBACK_SYNC_FAIL_ONCE", true);
        RunRejectedConditionalRollbackCase(
            kind,
            "CHUNKDB_FAILPOINT_WAL_REMOVE_FAIL_ONCE",
            false,
            "failed to neutralize WAL after rejected conditional mutation");
        RunRejectedConditionalRollbackCase(
            kind,
            "CHUNKDB_FAILPOINT_WAL_RESIZE_FAIL_ONCE",
            true,
            "failed to neutralize WAL after rejected conditional mutation");
    }
}

void RunConditionalPreCommitFailureCase(
    ConditionalKind kind,
    const char* failpoint,
    bool seed_existing_wal) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-conditional-precommit");
    auto config = BaseConfig(dir.path());
    config.checkpoint_update_interval = 1000000;
    config.checkpoint_wal_bytes = 1000000;

    {
        chunkdb::ChunkStore store(config);
        if (seed_existing_wal) {
            store.SetBlockBits(0, 0, "10101");
        }
        const auto expected = store.GetChunkVersion(0, 0);
        bool threw = false;
        {
            ScopedEnv fp(failpoint, "1");
            try {
                if (kind == ConditionalKind::kCas) {
                    (void)store.CasChunkState(
                        0,
                        0,
                        expected,
                        std::string(store.geometry().ChunkPayloadBits(), '1'),
                        std::string(store.geometry().ChunkBlockCount(), '1'));
                } else {
                    const std::vector<chunkdb::ChunkBatchOp> ops = {
                        {.set = true, .x = 0, .y = 0, .bits = "01010"}};
                    (void)store.ApplyChunkBatch(0, 0, true, expected, ops);
                }
            } catch (const std::exception&) {
                threw = true;
            }
        }
        assert(threw);
        assert(store.GetBlockBits(0, 0) ==
               (seed_existing_wal ? "10101" : "00000"));
        store.SetBlockBits(1, 1, "11100");
        store.WalBarrier();
    }
    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) ==
               (seed_existing_wal ? "10101" : "00000"));
        assert(recovered.GetBlockBits(1, 1) == "11100");
    }
}

void TestConditionalPreCommitFailuresRemainAbsent() {
    for (const auto kind : {ConditionalKind::kCas, ConditionalKind::kBatch}) {
        RunConditionalPreCommitFailureCase(
            kind, "CHUNKDB_FAILPOINT_VERSION_RESERVE_FAIL_ONCE", false);
        RunConditionalPreCommitFailureCase(
            kind, "CHUNKDB_FAILPOINT_WAL_OPEN_ONCE", false);
        RunConditionalPreCommitFailureCase(
            kind, "CHUNKDB_FAILPOINT_WAL_SIZE_STAT_FAIL_ONCE", true);
        RunConditionalPreCommitFailureCase(
            kind, "CHUNKDB_FAILPOINT_CONDITIONAL_AFTER_INTENT_PUBLISH_ONCE", true);
        RunConditionalPreCommitFailureCase(
            kind, "CHUNKDB_FAILPOINT_CONDITIONAL_AFTER_WAL_APPEND_ONCE", true);
        RunConditionalPreCommitFailureCase(
            kind, "CHUNKDB_FAILPOINT_CONDITIONAL_BEFORE_COMMIT_PUBLISH_ONCE", true);
    }
}

void RunConditionalCheckpointFailureCase(
    ConditionalKind kind,
    const char* failpoint) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-conditional-checkpoint");
    auto config = BaseConfig(dir.path());
    config.durability_mode = chunkdb::DurabilityMode::kFsyncCheckpoint;
    config.checkpoint_update_interval = 1;

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
        const auto expected = store.GetChunkVersion(0, 0);
        ScopedEnv fp(failpoint, "1");
        if (kind == ConditionalKind::kCas) {
            const auto result = store.CasChunkState(
                0,
                0,
                expected,
                std::string(store.geometry().ChunkPayloadBits(), '1'),
                std::string(store.geometry().ChunkBlockCount(), '1'));
            assert(result.ok);
            assert(store.GetBlockBits(0, 0) == "11111");
        } else {
            const std::vector<chunkdb::ChunkBatchOp> ops = {
                {.set = true, .x = 0, .y = 0, .bits = "01010"}};
            const auto result =
                store.ApplyChunkBatch(0, 0, true, expected, ops);
            assert(result.ok);
            assert(store.GetBlockBits(0, 0) == "01010");
        }
    }
    chunkdb::ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) ==
           (kind == ConditionalKind::kCas ? "11111" : "01010"));
}

void TestConditionalCheckpointFailuresDoNotBecomePostCommitErrors() {
    for (const auto kind : {ConditionalKind::kCas, ConditionalKind::kBatch}) {
        RunConditionalCheckpointFailureCase(
            kind, "CHUNKDB_FAILPOINT_CHECKPOINT_BEFORE_IMAGE_REPLACE_ONCE");
        RunConditionalCheckpointFailureCase(
            kind, "CHUNKDB_FAILPOINT_CHECKPOINT_AFTER_IMAGE_REPLACE_ONCE");
    }
}

void RunCommittedWarningFailureCase(
    ConditionalKind kind,
    const char* failpoint,
    bool checkpoint_each_write) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-conditional-warning");
    auto config = BaseConfig(dir.path());
    if (checkpoint_each_write) {
        config.durability_mode = chunkdb::DurabilityMode::kFsyncCheckpoint;
        config.checkpoint_update_interval = 1;
    } else {
        config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
        config.checkpoint_update_interval = 1'000'000;
        config.checkpoint_wal_bytes = 1'000'000;
    }
    const std::string committed =
        kind == ConditionalKind::kCas ? "11111" : "01010";

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
        const auto expected = store.GetChunkVersion(0, 0);
        int failed_warnings = 0;
        bool threw = false;
        {
            FailingLogSink sink("conditional mutation committed", &failed_warnings);
            ScopedEnv fp(failpoint, "1");
            try {
                ApplyConditional(kind, &store, expected);
            } catch (const std::exception&) {
                threw = true;
            }
        }
        assert(failed_warnings == 1);
        assert(!threw);
        assert(store.GetBlockBits(0, 0) == committed);
    }
    chunkdb::ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == committed);
}

void TestConditionalCommittedWarningFailuresKeepTheCommit() {
    for (const auto kind : {ConditionalKind::kCas, ConditionalKind::kBatch}) {
        RunCommittedWarningFailureCase(
            kind, "CHUNKDB_FAILPOINT_CONDITIONAL_INTENT_UNLINK_FAIL_ONCE", false);
        RunCommittedWarningFailureCase(
            kind, "CHUNKDB_FAILPOINT_CHECKPOINT_BEFORE_IMAGE_REPLACE_ONCE", true);
        RunCommittedWarningFailureCase(
            kind, "CHUNKDB_FAILPOINT_SNAPSHOT_GENERATION_END_FAIL_ONCE", false);
    }
}

// Throws a value that is not a std::exception from one post-commit step: the
// intent directory sync after its unlink, or an inline checkpoint directory sync.
void RunCommittedNonStdFailureCase(ConditionalKind kind, bool checkpoint_each_write) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-conditional-nonstd");
    auto config = BaseConfig(dir.path());
    if (checkpoint_each_write) {
        config.durability_mode = chunkdb::DurabilityMode::kFsyncCheckpoint;
        config.checkpoint_update_interval = 1;
    } else {
        config.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
        config.checkpoint_update_interval = 1'000'000;
        config.checkpoint_wal_bytes = 1'000'000;
    }
    const std::string committed =
        kind == ConditionalKind::kCas ? "11111" : "01010";

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
        const auto expected = store.GetChunkVersion(0, 0);
        const chunkdb::ChunkCoord coord;
        const auto root = std::filesystem::weakly_canonical(dir.path());
        const auto intent = chunkdb::ConditionalIntentPath(root, store.geometry(), coord);
        const auto image_dir = chunkdb::ChunkDataPath(root, store.geometry(), coord).parent_path();
        int injected = 0;
        bool intent_seen = false;
        bool intent_cleared = false;
        bool threw = false;
        {
            struct ResetObservers {
                ~ResetObservers() {
                    chunkdb::SetDirectorySyncObserverForTests({});
                }
            } reset;
            chunkdb::SetDirectorySyncObserverForTests([&](const std::filesystem::path& path) {
                if (injected != 0) return;
                if (intent_cleared) {
                    // Past the commit point only the inline checkpoint
                    // syncs the image directory.
                    if (checkpoint_each_write && path == image_dir) {
                        ++injected;
                        throw 7;
                    }
                    return;
                }
                if (path != intent.parent_path()) return;
                // The first sync without the intent after it was written
                // follows its unlink, past the commit point.
                if (std::filesystem::exists(intent)) {
                    intent_seen = true;
                } else if (intent_seen) {
                    intent_cleared = true;
                    if (!checkpoint_each_write) {
                        ++injected;
                        throw 7;
                    }
                }
            });
            try {
                ApplyConditional(kind, &store, expected);
            } catch (...) {
                threw = true;
            }
        }
        assert(injected == 1);
        assert(!threw);
        assert(store.GetBlockBits(0, 0) == committed);
    }
    chunkdb::ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == committed);
}

void TestConditionalCommittedNonStdFailuresKeepTheCommit() {
    for (const auto kind : {ConditionalKind::kCas, ConditionalKind::kBatch}) {
        RunCommittedNonStdFailureCase(kind, false);
        RunCommittedNonStdFailureCase(kind, true);
    }
}

// ---- WALFLUSH overflow fallback --------------------------------------------

// Records the files synced through SyncFilePath while it exists.
class SyncedFileLog {
  public:
    SyncedFileLog() {
        chunkdb::SetFileSyncObserverForTests([this](const std::filesystem::path& path) {
            std::lock_guard lock(mutex_);
            paths_.push_back(path);
        });
    }
    ~SyncedFileLog() { chunkdb::SetFileSyncObserverForTests({}); }
    SyncedFileLog(const SyncedFileLog&) = delete;
    SyncedFileLog& operator=(const SyncedFileLog&) = delete;

    [[nodiscard]] bool Contains(const std::filesystem::path& path) const {
        std::lock_guard lock(mutex_);
        return std::any_of(paths_.begin(), paths_.end(), [&](const std::filesystem::path& synced) {
            std::error_code ec;
            return synced.lexically_normal() == path.lexically_normal() ||
                   (std::filesystem::equivalent(synced, path, ec) && !ec);
        });
    }

  private:
    mutable std::mutex mutex_;
    std::vector<std::filesystem::path> paths_;
};

void TestBarrierOverflowFallbackSucceeds() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-overflow");
    chunkdb::ChunkStore store(BaseConfig(dir.path()));
    store.SetBlockBits(0, 0, "10101");
    store.SetBlockBits(40, 40, "11111");

    // Force the bounded-tracking overflow without writing 65k files.
    store.ForceUnsyncedOverflowForTests();
    assert(store.UnsyncedOverflowFlagForTests());

    store.WalBarrier();  // full-directory-sync fallback path
    assert(!store.UnsyncedOverflowFlagForTests());
    assert(store.RuntimeStats().wal_barrier_full_syncs >= 1);
    assert(store.RuntimeStats().wal_barriers >= 1);
}

void AssertBarrierFenced(chunkdb::ChunkStore& store) {
    try {
        store.WalBarrier();
        assert(false);
    } catch (const std::runtime_error& error) {
        assert(std::string_view(error.what()).find("fail-closed") != std::string_view::npos);
    }
}

void TestBarrierSyncFailureFencesStore() {
    for (const bool overflow : {false, true}) {
        chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-failclosed");
        chunkdb::ChunkStore store(BaseConfig(dir.path()));
        store.SetBlockBits(0, 0, "10101");
        if (overflow) store.ForceUnsyncedOverflowForTests();
        {
            ScopedEnv fp("CHUNKDB_FAILPOINT_BARRIER_FSYNC_EIO_ONCE", "1");
            try {
                store.WalBarrier();
                assert(false);
            } catch (const chunkdb::WriteOutcomeUnknownError& error) {
                assert(error.stage() == "barrier_sync");
            }
        }
        AssertBarrierFenced(store);
        assert(store.RuntimeStats().wal_barriers == 0U);
        assert(store.GetBlockBits(0, 0) == "10101");
        try {
            store.SetBlockBits(1, 0, "11111");
            assert(false);
        } catch (const std::runtime_error& error) {
            assert(std::string_view(error.what()).find("fail-closed") != std::string_view::npos);
        }
    }
}

void TestBarrierInterruptedBeforeSyncCanRetry() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-interrupted");
    chunkdb::ChunkStore store(BaseConfig(dir.path()));
    store.SetBlockBits(0, 0, "10101");
    {
        ScopedEnv failure("CHUNKDB_FAILPOINT_BARRIER_SYNC_FAIL_ONCE", "1");
        try {
            store.WalBarrier();
            assert(false);
        } catch (const std::runtime_error& error) {
            assert(std::string_view(error.what()).find("injected barrier sync failure") != std::string_view::npos);
        }
    }
    assert(store.UnsyncedTrackedCountForTests() > 0U);
    store.WalBarrier();
    assert(store.UnsyncedTrackedCountForTests() == 0U);
}

void RunBarrierCheckpointReplacementCase(bool overflow) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-replacement");
    auto config = BaseConfig(dir.path());
    config.checkpoint_update_interval = 1;
    chunkdb::ChunkStore store(config);

    // This acknowledged relaxed write is the state the barrier must protect.
    store.SetBlockBits(0, 0, "10101");
    store.ArmCheckpointBeforeWalRemovalPauseForTests();

    std::exception_ptr writer_error;
    std::thread writer([&] {
        try {
            // Triggers checkpoint replacement and pauses after the unsynced
            // image exists but before its tracked WAL is removed.
            store.SetBlockBits(1, 0, "01010");
        } catch (...) {
            writer_error = std::current_exception();
        }
    });
    assert(store.WaitForCheckpointBeforeWalRemovalForTests());
    if (overflow) {
        store.ForceUnsyncedOverflowForTests();
    }

    std::exception_ptr barrier_one_error;
    std::exception_ptr barrier_two_error;
    std::thread barrier_one([&] {
        try {
            store.WalBarrier();
        } catch (...) {
            barrier_one_error = std::current_exception();
        }
    });
    std::thread barrier_two([&] {
        try {
            store.WalBarrier();
        } catch (...) {
            barrier_two_error = std::current_exception();
        }
    });

    store.ResumeCheckpointBeforeWalRemovalForTests();
    writer.join();
    barrier_one.join();
    barrier_two.join();
    assert(writer_error == nullptr);
    assert(barrier_one_error == nullptr);
    assert(barrier_two_error == nullptr);
    assert(store.UnsyncedTrackedCountForTests() == 0);
    assert(!store.UnsyncedOverflowFlagForTests());
    if (overflow) {
        assert(store.RuntimeStats().wal_barrier_full_syncs >= 1);
    }
}

void TestBarrierCoversConcurrentCheckpointReplacement() {
    RunBarrierCheckpointReplacementCase(false);
    RunBarrierCheckpointReplacementCase(true);
}

void RunBarrierAfterDrainReplacementCase(bool overflow) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-after-drain");
    auto config = BaseConfig(dir.path());
    config.checkpoint_update_interval = 2;  // hysteresis trigger is 3 updates

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");  // acknowledged, unsynced WAL
        if (overflow) {
            store.ForceUnsyncedOverflowForTests();
        }
        store.ArmBarrierAfterDrainPauseForTests();
        store.ArmCheckpointPublishAttemptForTests();

        std::exception_ptr barrier_error;
        std::thread barrier([&] {
            try {
                store.WalBarrier();
            } catch (...) {
                barrier_error = std::current_exception();
            }
        });
        assert(store.WaitForBarrierAfterDrainForTests());

        std::atomic<bool> writer_done{false};
        std::exception_ptr writer_error;
        std::thread writer([&] {
            try {
                store.SetBlockBits(1, 0, "01010");
                store.SetBlockBits(2, 0, "11100");
            } catch (...) {
                writer_error = std::current_exception();
            }
            writer_done.store(true, std::memory_order_release);
        });
        assert(store.WaitForCheckpointPublishAttemptForTests());
        // The checkpoint reached publication after the barrier drained, but
        // cannot replace the WAL while the barrier holds the publish lock.
        assert(!writer_done.load(std::memory_order_acquire));

        store.ResumeBarrierAfterDrainForTests();
        barrier.join();
        writer.join();
        assert(barrier_error == nullptr);
        assert(writer_error == nullptr);
    }

    // The later checkpoint ran after the successful barrier. It must preserve
    // the barrier's durability floor rather than replacing the synced WAL with
    // an unsynced image.
    chunkdb::ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == "10101");
    assert(recovered.GetBlockBits(1, 0) == "01010");
    assert(recovered.GetBlockBits(2, 0) == "11100");
}

void TestBarrierAfterDrainReplacementCannotDowngradeDurability() {
    RunBarrierAfterDrainReplacementCase(false);
    RunBarrierAfterDrainReplacementCase(true);
}

void TestBarrierCoversConcurrentEmptyChunkGc() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-gc");
    auto config = BaseConfig(dir.path());
    config.checkpoint_update_interval = 1;
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");

        store.ArmCheckpointBeforeWalRemovalPauseForTests();
        std::exception_ptr gc_error;
        std::thread gc([&] {
            try {
                store.UnsetBlock(0, 0);
            } catch (...) {
                gc_error = std::current_exception();
            }
        });
        assert(store.WaitForCheckpointBeforeWalRemovalForTests());

        std::exception_ptr barrier_error;
        std::thread barrier([&] {
            try {
                store.WalBarrier();
            } catch (...) {
                barrier_error = std::current_exception();
            }
        });
        store.ResumeCheckpointBeforeWalRemovalForTests();
        gc.join();
        barrier.join();
        assert(gc_error == nullptr);
        assert(barrier_error == nullptr);
        assert(!store.BlockExists(0, 0));
    }
    chunkdb::ChunkStore recovered(config);
    assert(!recovered.BlockExists(0, 0));
}

void TestBarrierTracksDirectoriesAboveLimit() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-swept");
    const auto config = BaseConfig(dir.path());
    {
        chunkdb::ChunkStore store(config);
        store.SetUnsyncedLimitForTests(6);
        // Four chunks in each of two large-chunk directories: eight WALs and
        // two directories are more than six entries, so the WALs are tracked
        // by their directories.
        for (const std::int64_t x : {0, 4, 8, 12}) {
            for (const std::int64_t y : {0, 4}) {
                store.SetBlockBits(x, y, "10101");
            }
        }
        assert(!store.UnsyncedOverflowFlagForTests());
        assert(store.UnsyncedSweptDirCountForTests() == 2U);
        const auto tracked = store.UnsyncedTrackedCountForTests();
        assert(tracked <= 6U);
        // A file in a swept directory adds nothing.
        store.SetBlockBits(1, 1, "01010");
        assert(store.UnsyncedTrackedCountForTests() == tracked);

        {
            // The barrier syncs every WAL of both swept directories.
            const SyncedFileLog synced;
            store.WalBarrier();
            const chunkdb::Geometry geometry(config.geometry);
            for (const std::int64_t x : {0, 4, 8, 12}) {
                for (const std::int64_t y : {0, 4}) {
                    assert(synced.Contains(
                        chunkdb::ChunkWalPath(dir.path(), geometry, geometry.BlockToChunk(x, y))));
                }
            }
        }
        assert(store.UnsyncedTrackedCountForTests() == 0U);
        assert(!store.UnsyncedOverflowFlagForTests());
        assert(store.RuntimeStats().wal_barrier_full_syncs == 0U);

        // More changed directories than the limit: the next barrier syncs the
        // whole data directory.
        store.SetUnsyncedLimitForTests(2);
        for (const std::int64_t x : {16, 24, 32}) {
            store.SetBlockBits(x, 0, "11111");
        }
        assert(store.UnsyncedOverflowFlagForTests());
        store.WalBarrier();
        assert(!store.UnsyncedOverflowFlagForTests());
        assert(store.RuntimeStats().wal_barrier_full_syncs == 1U);
    }
    chunkdb::ChunkStore recovered(config);
    assert(recovered.GetBlockBits(12, 4) == "10101");
    assert(recovered.GetBlockBits(1, 1) == "01010");
    assert(recovered.GetBlockBits(32, 0) == "11111");
}

void TestBarrierParallelSyncFailureFencesStore() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-parallel-fail");
    chunkdb::ChunkStore store(BaseConfig(dir.path()));
    // Enough files for the barrier to sync them on several threads.
    for (std::int64_t i = 0; i < 64; ++i) {
        store.SetBlockBits(i * 4, 0, "10101");
    }
    const auto tracked = store.UnsyncedTrackedCountForTests();
    assert(tracked >= 64U);

    // One file sync fails, on whichever thread takes it: the barrier reports
    // it and refuses any retry.
    bool threw = false;
    {
        ScopedEnv fp("CHUNKDB_FAILPOINT_BARRIER_FILE_SYNC_FAIL_ONCE", "1");
        try {
            store.WalBarrier();
        } catch (const chunkdb::WriteOutcomeUnknownError& error) {
            threw = error.stage() == "barrier_sync";
        }
    }
    assert(threw);
    AssertBarrierFenced(store);
    assert(store.RuntimeStats().wal_barriers == 0U);
}

void TestBarrierSyncsPendingBatchesInItsSyncStep() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-pending");
    auto config = BaseConfig(dir.path());
    config.wal_group_commit_updates = 8;
    {
        chunkdb::ChunkStore store(config);
        for (std::int64_t i = 0; i < 32; ++i) {
            store.SetBlockBits(i * 4, 0, "10101");
        }
        // The batches are still in memory.
        assert(store.UnsyncedTrackedCountForTests() == 0U);

        // The barrier writes them without a sync and leaves their WALs to its
        // sync step. A failure there fences the store.
        bool threw = false;
        {
            ScopedEnv fp("CHUNKDB_FAILPOINT_BARRIER_FSYNC_EIO_ONCE", "1");
            try {
                store.WalBarrier();
            } catch (const chunkdb::WriteOutcomeUnknownError& error) {
                threw = error.stage() == "barrier_sync";
            }
        }
        assert(threw);
        assert(std::filesystem::exists(
            chunkdb::ChunkWalPath(dir.path(), store.geometry(), store.geometry().BlockToChunk(31 * 4, 0))));
        AssertBarrierFenced(store);
    }
    chunkdb::ChunkStore recovered(config);
    assert(recovered.GetBlockBits(31 * 4, 0) == "10101");
}

void TestBarrierAllowsCheckpointsWhileSyncing() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-concurrent");
    auto config = BaseConfig(dir.path());
    config.checkpoint_update_interval = 2;  // hysteresis trigger is 3 updates
    const chunkdb::Geometry geometry(config.geometry);
    const auto large_dir = chunkdb::LargeChunkDirectory(
        dir.path(), geometry.ChunkToLarge(geometry.BlockToChunk(0, 0)));

    std::mutex syncs_mutex;
    std::size_t large_dir_syncs = 0;
    chunkdb::SetDirectorySyncObserverForTests([&](const std::filesystem::path& path) {
        std::error_code ec;
        if (std::filesystem::equivalent(path, large_dir, ec) && !ec) {
            std::lock_guard lock(syncs_mutex);
            ++large_dir_syncs;
        }
    });
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");  // acknowledged, unsynced WAL
        store.ArmBarrierBeforeSyncPauseForTests();

        std::exception_ptr barrier_error;
        std::thread barrier([&] {
            try {
                store.WalBarrier();
            } catch (...) {
                barrier_error = std::current_exception();
            }
        });
        assert(store.WaitForBarrierBeforeSyncForTests());
        {
            std::lock_guard lock(syncs_mutex);
            large_dir_syncs = 0;
        }
        const auto checkpoints = store.RuntimeStats().checkpoints;
        const auto overlapping = store.CheckpointPublishesDuringBarrierSyncsForTests();

        // The barrier has drained the WAL of chunk (0, 0) but not synced it.
        // A checkpoint replaces that WAL with an image: it sees the barrier's
        // durability floor and syncs the image and its directory itself.
        // Outside Windows it does so while the barrier still has to sync, and
        // writers on other chunks proceed too. On Windows the barrier keeps
        // publication excluded until its syncs end, so the checkpoint waits.
#ifdef _WIN32
        constexpr bool kPublishesDuringSyncs = false;
#else
        constexpr bool kPublishesDuringSyncs = true;
#endif
        if constexpr (!kPublishesDuringSyncs) {
            store.ArmCheckpointPublishAttemptForTests();
        }
        std::vector<std::future<void>> writers;
        writers.push_back(std::async(std::launch::async, [&store] {
            store.SetBlockBits(1, 0, "01010");
            store.SetBlockBits(2, 0, "11100");
        }));
        if constexpr (!kPublishesDuringSyncs) {
            assert(store.WaitForCheckpointPublishAttemptForTests());
            assert(writers.front().wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
        }
        for (std::int64_t t = 1; t <= 3; ++t) {
            writers.push_back(std::async(std::launch::async, [&store, t] {
                for (std::int64_t i = 0; i < 16; ++i) {
                    store.SetBlockBits(t * 16 + (i % 8), 0, "00111");
                }
            }));
        }
        if constexpr (!kPublishesDuringSyncs) {
            store.ResumeBarrierBeforeSyncForTests();
        }
        for (auto& writer : writers) {
            assert(writer.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
            writer.get();
        }
        assert(store.RuntimeStats().checkpoints > checkpoints);
        // Outside Windows a checkpoint published while the barrier still had
        // to sync; on Windows every publication waited for the syncs to end.
        if constexpr (kPublishesDuringSyncs) {
            assert(store.CheckpointPublishesDuringBarrierSyncsForTests() > overlapping);
        } else {
            assert(store.CheckpointPublishesDuringBarrierSyncsForTests() == overlapping);
        }
        {
            std::lock_guard lock(syncs_mutex);
            assert(large_dir_syncs > 0U);
        }

        if constexpr (kPublishesDuringSyncs) {
            store.ResumeBarrierBeforeSyncForTests();
        }
        barrier.join();
        assert(barrier_error == nullptr);
        store.WalBarrier();
        assert(store.UnsyncedTrackedCountForTests() == 0U);
    }
    chunkdb::SetDirectorySyncObserverForTests({});

    chunkdb::ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == "10101");
    assert(recovered.GetBlockBits(1, 0) == "01010");
    assert(recovered.GetBlockBits(2, 0) == "11100");
    assert(recovered.GetBlockBits(3 * 16 + 7, 0) == "00111");
}

void TestSweptDirectoryCountsOnce() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-swept-count");
    chunkdb::ChunkStore store(BaseConfig(dir.path()));
    store.SetUnsyncedLimitForTests(3);
    // Two WALs and the entry of L_0_0, then a WAL and the entry of L_1_0:
    // five entries collapse into two swept directories, which are within the
    // limit when each directory counts once.
    store.SetBlockBits(0, 0, "10101");
    store.SetBlockBits(4, 0, "10101");
    store.SetBlockBits(8, 0, "10101");
    assert(!store.UnsyncedOverflowFlagForTests());
    assert(store.UnsyncedSweptDirCountForTests() == 2U);
    assert(store.UnsyncedTrackedCountForTests() == 2U);
    store.WalBarrier();
    assert(store.RuntimeStats().wal_barrier_full_syncs == 0U);
}

// A conditional write or a transaction commit makes its chunk's WAL boundary
// durable by syncing the chunk's artifacts itself, taking them out of the
// unsynced set first. A barrier that drains meanwhile must still sync them:
// the boundary's own syncs have not finished, and may fail.
void RunBarrierConcurrentBoundaryCase(bool transaction) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-boundary");
    auto config = BaseConfig(dir.path());
    config.wal_group_commit_updates = 8;
    const chunkdb::Geometry geometry(config.geometry);
    const auto wal = chunkdb::ChunkWalPath(dir.path(), geometry, geometry.BlockToChunk(0, 0));
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");  // acknowledged, in the pending batch

        // The barrier writes the batch without a sync and records the WAL.
        store.ArmBarrierBeforeDrainPauseForTests();
        std::exception_ptr barrier_error;
        std::thread barrier([&] {
            try {
                store.WalBarrier();
            } catch (...) {
                barrier_error = std::current_exception();
            }
        });
        assert(store.WaitForBarrierBeforeDrainForTests());

        // The boundary takes the WAL out of the unsynced set and pauses before
        // its own syncs.
        store.ArmWalBoundarySyncPauseForTests();
        std::exception_ptr boundary_error;
        std::thread boundary([&] {
            try {
                if (transaction) {
                    auto snapshot = store.BeginTxnSnapshot(std::chrono::seconds(30));
                    auto state = store.ReadChunkStateAt(*snapshot, 0, 0);
                    state.payload[0] ^= 1U;
                    (void)store.CommitTransaction(
                        *snapshot, {}, {chunkdb::TxnChunkWrite{.coord = {0, 0}, .state = std::move(state)}});
                } else {
                    const auto state = store.ReadChunkState(0, 0);
                    auto payload = state.payload;
                    payload[0] ^= 1U;
                    assert(store.CasChunkStateBytes(0, 0, state.version, payload, state.presence_bitmap).ok);
                }
            } catch (...) {
                boundary_error = std::current_exception();
            }
        });
        assert(store.WaitForWalBoundarySyncPauseForTests());

        {
            const SyncedFileLog synced;
            store.ResumeBarrierBeforeDrainForTests();
            barrier.join();
            assert(barrier_error == nullptr);
            // The barrier synced the WAL itself.
            assert(synced.Contains(wal));
        }
        store.ResumeWalBoundarySyncForTests();
        boundary.join();
        assert(boundary_error == nullptr);
    }
    chunkdb::ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) != "10101");
}

void TestBarrierCoversConcurrentRollbackBoundary() {
    RunBarrierConcurrentBoundaryCase(/*transaction=*/false);
    RunBarrierConcurrentBoundaryCase(/*transaction=*/true);
}

// The first barrier can finish before the concurrent boundary fails.
// That failure must still fence the next barrier.
void TestFailedBoundaryAfterDrainFencesNextBarrier() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-boundary-fail");
    auto config = BaseConfig(dir.path());
    config.wal_group_commit_updates = 8;
    const chunkdb::Geometry geometry(config.geometry);
    const auto wal = chunkdb::ChunkWalPath(dir.path(), geometry, geometry.BlockToChunk(0, 0));
    chunkdb::ChunkStore store(config);
    store.SetBlockBits(0, 0, "10101");

    store.ArmBarrierBeforeDrainPauseForTests();
    std::exception_ptr barrier_error;
    std::thread barrier([&] {
        try {
            store.WalBarrier();
        } catch (...) {
            barrier_error = std::current_exception();
        }
    });
    assert(store.WaitForBarrierBeforeDrainForTests());
    store.ArmWalBoundarySyncPauseForTests();
    bool boundary_failed = false;
    std::thread boundary([&] {
        const auto state = store.ReadChunkState(0, 0);
        auto payload = state.payload;
        payload[0] ^= 1U;
        try {
            (void)store.CasChunkStateBytes(0, 0, state.version, payload, state.presence_bitmap);
        } catch (const std::exception&) {
            boundary_failed = true;
        }
    });
    assert(store.WaitForWalBoundarySyncPauseForTests());
    store.ResumeBarrierBeforeDrainForTests();
    barrier.join();
    assert(barrier_error == nullptr);
    assert(store.UnsyncedTrackedCountForTests() == 0U);

    {
        ScopedEnv fp("CHUNKDB_FAILPOINT_WAL_BOUNDARY_SYNC_FAIL_ONCE", "1");
        store.ResumeWalBoundarySyncForTests();
        boundary.join();
    }
    assert(boundary_failed);
    const SyncedFileLog synced;
    AssertBarrierFenced(store);
    assert(!synced.Contains(wal));
}

// A failed append to a WAL with another link (a backup's hard link) replaces
// the WAL by a new file under its name. Once a barrier has set the durability
// floor, that rename is synced at once, as every other WAL replacement is.
void TestRollbackReplaceAfterFloorSyncsEntry() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-barrier-replace");
    const auto config = BaseConfig(dir.path());
    const chunkdb::Geometry geometry(config.geometry);
    const auto chunk = geometry.BlockToChunk(0, 0);
    const auto wal = chunkdb::ChunkWalPath(dir.path(), geometry, chunk);
    const auto large_dir = chunkdb::LargeChunkDirectory(dir.path(), geometry.ChunkToLarge(chunk));
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
        store.WalBarrier();  // sets the durability floor
        const chunkdb::test::ScopedTempDir link_dir("chunkdb-reg-barrier-replace-link");
        std::filesystem::create_hard_link(wal, link_dir.path() / "wal-link");

        std::mutex syncs_mutex;
        std::size_t large_dir_syncs = 0;
        chunkdb::SetDirectorySyncObserverForTests([&](const std::filesystem::path& path) {
            std::error_code ec;
            if (std::filesystem::equivalent(path, large_dir, ec) && !ec) {
                std::lock_guard lock(syncs_mutex);
                ++large_dir_syncs;
            }
        });
        bool threw = false;
        {
            ScopedEnv fp("CHUNKDB_FAILPOINT_WAL_BATCH_SYNC_FAIL_ONCE", "1");
            try {
                store.SetBlockBits(1, 0, "01010");
            } catch (const std::exception&) {
                threw = true;
            }
        }
        chunkdb::SetDirectorySyncObserverForTests({});
        assert(threw);
        assert(std::filesystem::hard_link_count(wal) == 1U);
        {
            std::lock_guard lock(syncs_mutex);
            assert(large_dir_syncs > 0U);
        }
    }
    chunkdb::ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == "10101");
    assert(!recovered.BlockExists(1, 0));
}

// ---- Eviction residency ----------------------------------------------------

void TestEvictionKeepsRecentlyUsedResident() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-evict-residency");
    auto config = BaseConfig(dir.path());
    config.max_loaded_chunks = 8;
    chunkdb::ChunkStore store(config);

    for (int i = 0; i < 8; ++i) {
        store.SetBlockBits(static_cast<std::int64_t>(i) * 8, 0, "10101");
    }
    // Push well past the bound so eviction must run, keeping chunk 0 hot on
    // every iteration so it stays ahead of each eviction refill: recency must
    // keep a continuously used chunk resident rather than merely reloadable.
    for (int i = 8; i < 40; ++i) {
        (void)store.GetBlockBits(0, 0);
        store.SetBlockBits(static_cast<std::int64_t>(i) * 8, 0, "11111");
    }

    assert(store.RuntimeStats().evictions > 0);
    // The continuously used chunk is still resident (not merely reloadable),
    // while a long-untouched early chunk was evicted.
    assert(store.IsChunkLoadedForTests(0, 0));
    assert(!store.IsChunkLoadedForTests(8, 0));
}

// ---- Scan contention fallback ----------------------------------------------

// A scan whose disk read of a chunk is raced on every attempt falls back to
// the cache path: the chunk is then cached, and the scan and the cached
// state agree with the last write.
void TestScanContentionFallbackCachesTheChunk() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-scan-fallback");
    auto config = BaseConfig(dir.path());
    // Loading one chunk evicts the other, so each write below evicts the
    // chunk written before it and flushes its WAL.
    config.max_loaded_chunks = 1;
    chunkdb::ChunkStore store(config);

    // The other chunk sorts first, so the scan reads it from the cache
    // before the raced chunk (0, 0).
    store.SetBlockBits(0, 0, "10101");
    store.SetBlockBits(-64, 0, "01110");
    assert(!store.IsChunkLoadedForTests(0, 0));
    assert(store.IsChunkLoadedForTests(-16, 0));

    const chunkdb::ChunkCoord raced{0, 0};
    constexpr auto before_disk = chunkdb::CachePausePoint::kNoCacheReadBeforeDisk;
    constexpr auto before_wal = chunkdb::CachePausePoint::kNoCacheReadBeforeWal;
    store.ArmCachePauseForTests(before_wal, raced);
    auto scan = std::async(std::launch::async, [&] { return store.ScanPopulatedChunks(false, {}, 16); });
    // One raced attempt per kNoCacheReadAttempts in src/world_read.cpp.
    // Inside each hold, (0, 0) is loaded and evicted again: the eviction
    // makes the attempt retry, and the next attempt finds it uncached.
    const char* const values[] = {"10001", "10010", "10011"};
    for (std::size_t attempt = 0; attempt < std::size(values); ++attempt) {
        assert(store.WaitForCachePauseForTests(before_wal));
        store.SetBlockBits(0, 0, values[attempt]);
        store.SetBlockBits(-64, 0, "01110");
        assert(!store.IsChunkLoadedForTests(0, 0));
        const bool next = attempt + 1U < std::size(values);
        if (next) store.ArmCachePauseForTests(before_disk, raced);
        store.ResumeCachePauseForTests(before_wal);
        if (next) {
            // Once the next attempt arrives, the previous WAL pause has
            // returned and its slot can safely be rearmed.
            assert(store.WaitForCachePauseForTests(before_disk));
            store.ArmCachePauseForTests(before_wal, raced);
            store.ResumeCachePauseForTests(before_disk);
        }
    }
    const auto page = scan.get();

    // The fallback inserted the chunk into the cache.
    assert(store.IsChunkLoadedForTests(0, 0));
    assert(page.coords.size() == 2 && !page.has_more);
    assert(page.coords[0].x == -16 && page.coords[0].y == 0);
    assert(page.coords[1].x == 0 && page.coords[1].y == 0);
    assert(store.GetBlockBits(0, 0) == "10011");
    assert(store.GetBlockBits(-64, 0) == "01110");
}

// ---- Background checkpoint I/O failure --------------------------------------

void TestBackgroundCheckpointFailureRetriesAndRecovers() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-bg-fail");
    auto config = BaseConfig(dir.path());
    config.durability_mode = chunkdb::DurabilityMode::kFsyncCheckpoint;
    config.checkpoint_update_interval = 1;
    config.background_maintenance = true;
    const auto data_path =
        chunkdb::ChunkDataPath(dir.path(), chunkdb::Geometry(config.geometry), {0, 0});

    {
        chunkdb::ChunkStore store(config);
        // Warm the persisted version clock first so its own atomic write does
        // not consume the one-shot failpoint intended for the checkpoint.
        (void)store.GetChunkVersion(0, 0);
        // Fail the first checkpoint image write (on the maintenance thread).
        {
            ScopedEnv fp("CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_SYNC_FAIL_ONCE", "1");
            store.SetBlockBits(0, 0, "10101");
            // Give the maintenance thread a bounded chance to observe the fault.
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (store.RuntimeStats().background_checkpoint_failures == 0 &&
                   std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        }
        assert(store.RuntimeStats().background_checkpoint_failures >= 1);

        // A later eligible write retries the checkpoint inline so the image is
        // eventually written and the error surfaces deterministically.
        store.SetBlockBits(0, 0, "01010");
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!std::filesystem::exists(data_path) &&
               std::chrono::steady_clock::now() < deadline) {
            store.SetBlockBits(0, 0, "10101");
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        assert(std::filesystem::exists(data_path));
    }

    // Data is fully recoverable after shutdown.
    config.background_maintenance = false;
    chunkdb::ChunkStore recovered(config);
    const auto bits = recovered.GetBlockBits(0, 0);
    assert(bits == "10101" || bits == "01010");
}

// ---- Empty-chunk GC failpoint ordering -------------------------------------

// A relaxed write to a chunk whose background checkpoint is syncing its files
// returns without waiting for those syncs, up to the deferred-checkpoint hard
// bound, and every write made meanwhile survives a reopen.
void TestWritesDoNotWaitForBackgroundCheckpointSyncs() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-bg-sync");
    auto config = BaseConfig(dir.path());
    config.checkpoint_update_interval = 1;
    config.background_maintenance = true;
    {
        chunkdb::ChunkStore store(config);
        // The barrier's floor makes every later checkpoint sync its files.
        store.WalBarrier();
        store.ArmCheckpointBeforeWalRemovalPauseForTests();
        store.SetBlockBits(0, 0, "10101");
        assert(store.WaitForCheckpointBeforeWalRemovalForTests());

        // The hard bound is 4 x checkpoint_update_interval writes since the
        // paused checkpoint took its image.
        auto writes = std::async(std::launch::async, [&] {
            store.SetBlockBits(1, 0, "01010");
            store.SetBlockBits(2, 0, "11100");
            store.UnsetBlock(1, 0);
            store.SetBlockBits(3, 0, "00111");
        });
        const bool writes_returned = writes.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
        auto bounded = std::async(std::launch::async, [&] { store.SetBlockBits(0, 1, "11011"); });
        const bool bounded_waited = bounded.wait_for(std::chrono::milliseconds(200)) != std::future_status::ready;
        store.ResumeCheckpointBeforeWalRemovalForTests();
        writes.get();
        bounded.get();
        assert(writes_returned);
        assert(bounded_waited);
        assert(store.GetBlockBits(2, 0) == "11100");
        assert(!store.BlockExists(1, 0));
        store.WalBarrier();
    }
    config.background_maintenance = false;
    chunkdb::ChunkStore reopened(config);
    assert(reopened.GetBlockBits(0, 0) == "10101");
    assert(!reopened.BlockExists(1, 0));
    assert(reopened.GetBlockBits(2, 0) == "11100");
    assert(reopened.GetBlockBits(3, 0) == "00111");
    assert(reopened.GetBlockBits(0, 1) == "11011");
}

void TestRelaxedServerQueuesOrdinaryCheckpoints(std::size_t wal_threshold) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-relaxed-server-checkpoint");
    auto config = BaseConfig(dir.path());
    config.checkpoint_update_interval = 1U;
    config.checkpoint_wal_bytes = wal_threshold;
    config.background_checkpoint_queue_limit = 1U;
    config.background_relaxed_checkpoints = true;
    config.measure_io_phases = true;
    const auto width = static_cast<std::int64_t>(config.geometry.chunk_width_blocks);
    constexpr std::int64_t queued_chunks = 12;
    {
        chunkdb::ChunkStore store(config);
        store.WalBarrier();
        store.ArmCheckpointBeforeWalRemovalPauseForTests();
        auto trigger = std::async(std::launch::async, [&] { store.SetBlockBits(0, 0, "10101"); });
        const bool checkpoint_started = store.WaitForCheckpointBeforeWalRemovalForTests();
        const bool trigger_returned = trigger.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
        const auto checkpoint_stats = store.RuntimeStats();
        assert(checkpoint_stats.background_checkpoint_attempts == 1U && checkpoint_stats.background_checkpoints == 0U);
        auto other = std::async(std::launch::async, [&] {
            store.SetBlockBits(1, 0, "11111");  // The active checkpoint's suffix fits in the backlog.
            for (std::int64_t x = 1; x <= queued_chunks; ++x)
                for (const auto bits : {"11111", "00001", "10001", "01010"})
                    store.SetBlockBits(x * width, 0, bits);
        });
        assert(other.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
        other.get();
        assert(store.RuntimeStats().background_queue_depth == static_cast<std::size_t>(queued_chunks));

        // None of these four chunks can accept a fifth write while their
        // jobs are still behind the paused checkpoint.
        std::vector<std::future<void>> blocked;
        for (std::int64_t x = 1; x <= 4; ++x)
            blocked.push_back(std::async(std::launch::async, [&, x] { store.SetBlockBits(x * width, 0, "11100"); }));
        chunkdb::BackupTestAccess::WaitForQueuedWriters(store, blocked.size());
        for (std::int64_t x = 1; x <= 4; ++x) assert(store.GetBlockBits(x * width, 0) == "01010");

        // A transaction reads an earlier queued chunk and writes a later
        // one. It must release the earlier lock before waiting on the queue.
        auto transaction = std::async(std::launch::async, [&] {
            auto snapshot = store.BeginTxnSnapshot(std::chrono::seconds(30));
            auto state = store.ReadChunkStateAt(*snapshot, {queued_chunks, 0});
            chunkdb::BitCodec::WriteBits(state.payload, 0, "10101");
            return store.CommitTransaction(*snapshot, {{5, 0}, {queued_chunks, 0}},
                {{.coord = {queued_chunks, 0}, .state = std::move(state)}});
        });
        chunkdb::BackupTestAccess::WaitForQueuedWriters(store, blocked.size() + 1U);
        store.ResumeCheckpointBeforeWalRemovalForTests();
        trigger.get();
        for (auto& writer : blocked) writer.get();
        assert(transaction.get() != 0U);
        assert(checkpoint_started && trigger_returned);
        store.WalBarrier();
        chunkdb::BackupTestAccess::WaitForMaintenance(store);
        assert(store.RuntimeStats().background_queue_full_inline == 0U);
        assert(store.RuntimeStats().inline_checkpoint_us == 0U);
    }
    // The live worker advanced every queued chunk, including the idle ones.
    const chunkdb::Geometry geometry(config.geometry);
    for (std::int64_t x = 0; x <= queued_chunks; ++x)
        assert(std::filesystem::exists(chunkdb::ChunkDataPath(dir.path(), geometry, {x, 0})));
    chunkdb::ChunkStore reopened(config);
    assert(reopened.GetBlockBits(0, 0) == "10101");
    assert(reopened.GetBlockBits(1, 0) == "11111");
    for (std::int64_t x = 1; x <= queued_chunks; ++x)
        assert(reopened.GetBlockBits(x * width, 0) == (x <= 4 ? "11100" : x == queued_chunks ? "10101" : "01010"));
}

void TestMaintenancePauseAndCloseKeepQueuedWal() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-pause-queued-checkpoint");
    auto config = BaseConfig(dir.path());
    config.maintenance_workers = 1;
    config.background_relaxed_checkpoints = true;
    config.checkpoint_update_interval = 1;
    config.wal_group_commit_updates = 100;
    const auto width = config.geometry.chunk_width_blocks;
    auto store = std::make_unique<chunkdb::ChunkStore>(config);
    const auto pool = chunkdb::BackupTestAccess::MaintenanceWorkers(*store);
    const chunkdb::Geometry geometry(config.geometry);
    const auto image = chunkdb::ChunkDataPath(dir.path(), geometry, {0, 0});

    // Keep the table's job queued behind an unrelated task. Pausing the
    // table must complete while that other task still occupies the worker.
    std::promise<void> first_entered, first_release;
    const auto first_released = first_release.get_future();
    const auto first = pool->MakeTask([&] {
        first_entered.set_value();
        first_released.wait();
        return false;
    });
    assert(pool->Notify(first));
    assert(first_entered.get_future().wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    store->SetBlockBits(0, 0, "10101");
    auto stopped = std::async(std::launch::async, [&] { chunkdb::BackupTestAccess::StopMaintenance(*store); });
    const bool stopped_while_queued = stopped.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
    first_release.set_value();
    stopped.get();
    assert(stopped_while_queued);
    assert(store->RuntimeStats().background_queue_depth == 1U && !std::filesystem::exists(image));
    chunkdb::BackupTestAccess::StartMaintenance(*store);
    chunkdb::BackupTestAccess::WaitForMaintenance(*store);
    assert(std::filesystem::exists(image));

    // Closing a store with another queued checkpoint flushes its pending
    // batch into the WAL without waiting for the image to be written.
    std::promise<void> second_entered, second_release;
    const auto second_released = second_release.get_future();
    const auto second = pool->MakeTask([&] {
        second_entered.set_value();
        second_released.wait();
        return false;
    });
    assert(pool->Notify(second));
    assert(second_entered.get_future().wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    store->SetBlockBits(width, 0, "01010");
    auto closed = std::async(std::launch::async, [&] { store.reset(); });
    const bool closed_while_queued = closed.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
    second_release.set_value();
    closed.get();
    assert(!pool->Wait(second));
    assert(closed_while_queued);
    assert(!std::filesystem::exists(chunkdb::ChunkDataPath(dir.path(), geometry, {1, 0})));
    assert(std::filesystem::exists(chunkdb::ChunkWalPath(dir.path(), geometry, {1, 0})));
    chunkdb::ChunkStore reopened(config);
    assert(reopened.GetBlockBits(0, 0) == "10101");
    assert(reopened.GetBlockBits(width, 0) == "01010");
}

void TestRelaxedServerDefersCompactionOnEviction() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-relaxed-server-eviction");
    auto config = BaseConfig(dir.path());
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
        store.WalBarrier();
    }
    const chunkdb::Geometry geometry(config.geometry);
    const auto image = chunkdb::ChunkDataPath(dir.path(), geometry, {0, 0});
    assert(!std::filesystem::exists(image));
    config.checkpoint_wal_bytes = 1U;
    config.background_relaxed_checkpoints = true;
    config.measure_io_phases = true;
    {
        chunkdb::ChunkStore store(config);
        assert(store.GetBlockBits(0, 0) == "10101");
        chunkdb::BackupTestAccess::Evict(store, {0, 0});
        chunkdb::BackupTestAccess::WaitForMaintenance(store);
        const auto stats = store.RuntimeStats();
        assert(stats.background_checkpoints == 1U && stats.inline_checkpoint_us == 0U);
        assert(std::filesystem::exists(image));
    }
    chunkdb::ChunkStore reopened(config);
    assert(reopened.GetBlockBits(0, 0) == "10101");
}

void TestReportsPersistentRelaxedCheckpointError(bool background) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-bg-checkpoint-error");
    auto config = BaseConfig(dir.path());
    config.background_maintenance = !background;
    config.background_relaxed_checkpoints = background;
    config.checkpoint_update_interval = 1U;
    config.measure_io_phases = true;
    chunkdb::ChunkStore store(config);
    constexpr const char* failpoint = "CHUNKDB_FAILPOINT_CHECKPOINT_IMAGE_ENOSPC_ONCE";
    for (const auto bits : {"11111", "00001", "10001", "01010"}) {
        ScopedEnv fail(failpoint, "1");
        store.SetBlockBits(0, 0, bits);
        if (background) chunkdb::BackupTestAccess::WaitForMaintenance(store);
    }
    const auto version = store.GetChunkVersion(0, 0);
    const auto wal = chunkdb::ChunkWalPath(store.data_dir(), store.geometry(), {0, 0});
    const auto wal_bytes = ReadFileBytes(wal);
    assert(!wal_bytes.empty());
    const auto expect_disk_error = [&](const auto& mutate) {
        bool refused = false;
        try {
            mutate();
        } catch (const std::system_error& error) {
            refused = error.code() == std::errc::no_space_on_device;
        }
        assert(refused && store.GetChunkVersion(0, 0) == version && store.GetBlockBits(0, 0) == "01010");
        if (background) chunkdb::BackupTestAccess::WaitForMaintenance(store);
    };
    const auto expect_persistent_error = [&](const auto& mutate) {
        ScopedEnv fail(failpoint, "1");
        const auto before = store.RuntimeStats();
        expect_disk_error(mutate);
        assert(ReadFileBytes(wal) == wal_bytes);
        if (background) {
            const auto after = store.RuntimeStats();
            assert(after.background_checkpoint_attempts == before.background_checkpoint_attempts + 1U);
            assert(after.background_checkpoint_failures == before.background_checkpoint_failures + 1U);
            assert(after.inline_checkpoint_us == 0U);
        }
    };
    const auto ordinary_write = [&] { store.SetBlockBits(0, 0, "10011"); };
    expect_persistent_error(ordinary_write);
    if (background) {
        const auto change = [](chunkdb::ChunkState& state) { chunkdb::BitCodec::WriteBits(state.payload, 0, "10011"); };
        auto changed = store.ReadChunkState(0, 0);
        change(changed);
        expect_persistent_error([&] {
            (void)store.CasChunkStateBytes(0, 0, version, changed.payload, changed.presence_bitmap);
        });
        expect_persistent_error([&] {
            (void)store.ApplyChunkBatch(0, 0, true, version, {{.set = true, .x = 0, .y = 0, .bits = "10011"}});
        });
        expect_persistent_error([&] { (void)store.WriteChunkState({0, 0}, changed, version); });
        expect_persistent_error([&] { (void)store.TransformChunkState({0, 0}, version, false, change); });
        expect_persistent_error([&] {
            auto snapshot = store.BeginTxnSnapshot(std::chrono::seconds(30));
            auto state = store.ReadChunkStateAt(*snapshot, {0, 0});
            change(state);
            (void)store.CommitTransaction(*snapshot, {{0, 0}}, {{.coord = {0, 0}, .state = std::move(state)}});
        });
        expect_disk_error(ordinary_write);  // This request schedules a successful retry.
    }
    ordinary_write();
    assert(store.GetBlockBits(0, 0) == "10011");
}

void TestReportsRelaxedCheckpointErrorDuringRetry(bool disk_full_first, bool replace_in_catch) {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-bg-checkpoint-error-retry");
    auto config = BaseConfig(dir.path());
    config.background_relaxed_checkpoints = true;
    config.checkpoint_update_interval = 1U;
    chunkdb::ChunkStore store(config);
    constexpr const char* disk_full = "CHUNKDB_FAILPOINT_CHECKPOINT_IMAGE_ENOSPC_ONCE";
    constexpr const char* wal_remove = "CHUNKDB_FAILPOINT_CHECKPOINT_WAL_REMOVE_FAIL_ONCE";
    for (const auto bits : {"11111", "00001", "10001", "01010"}) {
        ScopedEnv fail(disk_full_first ? disk_full : wal_remove, "1");
        store.SetBlockBits(0, 0, bits);
        chunkdb::BackupTestAccess::WaitForMaintenance(store);
    }
    const auto version = store.GetChunkVersion(0, 0);
    const auto wal = chunkdb::ChunkWalPath(store.data_dir(), store.geometry(), {0, 0});
    const auto image = chunkdb::ChunkDataPath(store.data_dir(), store.geometry(), {0, 0});
    const auto wal_bytes = ReadFileBytes(wal);
    assert(!wal_bytes.empty());
    const auto failures = store.RuntimeStats().background_checkpoint_failures;
    ScopedEnv fail_retry(disk_full_first ? wal_remove : disk_full, "1");
    std::promise<void> retry_failed;
    auto failure_logged = retry_failed.get_future();
    std::atomic<int> resume_retry{0};
    chunkdb::SetLogSinkForTests([&](const std::string& line) {
        // The inner checkpoint catches and logs either failure before the
        // worker's outer handler replaces the saved error.
        if (line.find(" checkpoint failed ") == std::string::npos ||
            line.find(" image_committed=") == std::string::npos) return;
        retry_failed.set_value();
        resume_retry.wait(0, std::memory_order_relaxed);
    });
    const auto finish_retry = [&] {
        resume_retry.store(1, std::memory_order_relaxed);
        resume_retry.notify_one();
        chunkdb::BackupTestAccess::WaitForMaintenance(store);
        chunkdb::ResetLogSinkForTests();
    };
    const auto check_error = [&](const std::runtime_error& error, bool expect_disk_full) {
        const auto* io = dynamic_cast<const std::system_error*>(&error);
        if (expect_disk_full) {
            const std::system_error expected(ENOSPC, std::generic_category(),
                "injected ENOSPC while writing checkpoint image " + image.string());
            assert(io && io->code() == std::errc::no_space_on_device);
            assert(std::string_view(error.what()) == expected.what());
        } else {
            assert(!io);
            assert(std::string_view(error.what()) == "injected checkpoint WAL removal failure: " + wal.string());
        }
    };
    try {
        store.SetBlockBits(0, 0, "10011");
        assert(false && "write at the backlog bound must report the checkpoint error");
    } catch (const std::runtime_error& error) {
        assert(failure_logged.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
        check_error(error, disk_full_first);
        if (replace_in_catch) {
            finish_retry();
            check_error(error, disk_full_first);
        }
    }
    // Releasing after the catch leaves the writer's reads and destruction
    // unordered with the worker's replacement under ThreadSanitizer.
    if (!replace_in_catch) finish_retry();

    assert(store.RuntimeStats().background_checkpoint_failures == failures + 1U);
    assert(ReadFileBytes(wal) == wal_bytes);
    if (replace_in_catch) {
        // This refusal reports the replacement and queues a successful retry.
        try {
            store.SetBlockBits(0, 0, "10011");
            assert(false && "the next write must report the retry failure");
        } catch (const std::runtime_error& error) {
            check_error(error, !disk_full_first);
        }
        chunkdb::BackupTestAccess::WaitForMaintenance(store);
    }
    assert(store.GetChunkVersion(0, 0) == version);
    assert(store.GetBlockBits(0, 0) == "01010");
}

// A background checkpoint that fails after taking its image, with the WAL
// kept or already removed, keeps the writes made while it synced; a barrier
// issued meanwhile waits for it and every write survives a reopen.
void TestBackgroundCheckpointFailureKeepsWritesMadeDuringSyncs() {
    for (const char* failpoint :
         {"CHUNKDB_FAILPOINT_CHECKPOINT_WAL_REMOVE_FAIL_ONCE",
          "CHUNKDB_FAILPOINT_EMPTY_GC_AFTER_WAL_REMOVE_ONCE"}) {
        chunkdb::test::ScopedTempDir dir("chunkdb-reg-bg-sync-fail");
        auto config = BaseConfig(dir.path());
        config.checkpoint_update_interval = 1;
        config.background_maintenance = true;
        {
            chunkdb::ChunkStore store(config);
            store.WalBarrier();
            store.ArmCheckpointBeforeWalRemovalPauseForTests();
            store.SetBlockBits(0, 0, "10101");
            assert(store.WaitForCheckpointBeforeWalRemovalForTests());
            {
                ScopedEnv fp(failpoint, "1");
                store.SetBlockBits(1, 0, "01010");
                store.SetBlockBits(2, 0, "11100");
                auto barrier = std::async(std::launch::async, [&] { store.WalBarrier(); });
                const bool barrier_waited =
                    barrier.wait_for(std::chrono::milliseconds(200)) != std::future_status::ready;
                store.ResumeCheckpointBeforeWalRemovalForTests();
                barrier.get();
                assert(barrier_waited);
            }
            assert(store.RuntimeStats().background_checkpoint_failures >= 1);
            assert(store.GetBlockBits(1, 0) == "01010");
            store.SetBlockBits(3, 0, "00111");
            store.WalBarrier();
        }
        config.background_maintenance = false;
        chunkdb::ChunkStore reopened(config);
        assert(reopened.GetBlockBits(0, 0) == "10101");
        assert(reopened.GetBlockBits(1, 0) == "01010");
        assert(reopened.GetBlockBits(2, 0) == "11100");
        assert(reopened.GetBlockBits(3, 0) == "00111");
    }
}

// Checkpoints that run beside a writer keep each write, whether its frame
// was absorbed into the image or written to the next WAL.
void TestBackgroundCheckpointsKeepConcurrentWrites() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-bg-concurrent");
    auto config = BaseConfig(dir.path());
    config.checkpoint_update_interval = 3;
    config.wal_group_commit_updates = 2;
    config.background_maintenance = true;
    std::vector<std::string> expected(32);
    {
        chunkdb::ChunkStore store(config);
        store.WalBarrier();
        for (std::size_t i = 0U; i < 1500U; ++i) {
            const std::size_t block = (i * 7U) % expected.size();
            std::string bits(5, '0');
            for (std::size_t b = 0U; b < bits.size(); ++b) bits[b] = ((i >> b) & 1U) != 0U ? '1' : '0';
            store.SetBlockBits(static_cast<std::int64_t>(block % 8U), static_cast<std::int64_t>(block / 8U), bits);
            expected[block] = bits;
        }
        store.WalBarrier();
    }
    config.background_maintenance = false;
    chunkdb::ChunkStore reopened(config);
    for (std::size_t block = 0U; block < expected.size(); ++block) {
        assert(reopened.GetBlockBits(static_cast<std::int64_t>(block % 8U), static_cast<std::int64_t>(block / 8U)) ==
               expected[block]);
    }
}

void TestEmptyChunkGcOrderingAndRecovery() {
    for (const char* failpoint :
         {"CHUNKDB_FAILPOINT_EMPTY_GC_AFTER_IMAGE_REMOVE_ONCE",
          "CHUNKDB_FAILPOINT_EMPTY_GC_AFTER_IMAGE_DIR_SYNC_ONCE",
          "CHUNKDB_FAILPOINT_EMPTY_GC_AFTER_WAL_REMOVE_ONCE"}) {
        chunkdb::test::ScopedTempDir dir("chunkdb-reg-empty-gc-boundary");
        auto config = BaseConfig(dir.path());
        config.durability_mode = chunkdb::DurabilityMode::kFsyncCheckpoint;
        config.checkpoint_update_interval = 1;

        {
            chunkdb::ChunkStore store(config);
            store.SetBlockBits(0, 0, "10101");
            {
                ScopedEnv fp(failpoint, "1");
                // The GC boundary failure happens after the unset is
                // committed in the WAL, so the command reports success
                // and the cleanup is retried by recovery.
                store.UnsetBlock(0, 0);
            }
            assert(!store.BlockExists(0, 0));
        }

        // At every removal/sync boundary, recovery must observe the empty
        // state. The empty WAL is retained until the image removal is
        // durable, so the old value cannot be resurrected.
        {
            chunkdb::ChunkStore recovered(config);
            assert(!recovered.BlockExists(0, 0));
            recovered.SetBlockBits(0, 0, "11111");
        }
        {
            chunkdb::ChunkStore recovered(config);
            assert(recovered.GetBlockBits(0, 0) == "11111");
        }
    }
}

// ---- Oversized geometry rejection ------------------------------------------

chunkdb::StoreConfig LargeGeometryConfig(const std::filesystem::path& data_dir) {
    auto config = BaseConfig(data_dir);
    // 512x512 blocks at 8 bits = 256 KiB payload: the chunk state spans
    // several 64 KiB WAL records, so one mutation is a multi-record frame.
    config.geometry = {
        .large_chunk_width_chunks = 2,
        .large_chunk_height_chunks = 2,
        .chunk_width_blocks = 512,
        .chunk_height_blocks = 512,
        .block_bits = 8,
    };
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1'000'000'000;
    return config;
}

void TestLargeGeometryConditionalMutationIsAtomic() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-large-geometry");
    const auto config = LargeGeometryConfig(dir.path());
    const std::string ones_payload(512U * 512U * 8U, '1');
    const std::string ones_presence(512U * 512U, '1');
    std::uint64_t committed_version = 0;
    {
        chunkdb::ChunkStore store(config);
        // No single-record bound any more: the multi-record frame is atomic.
        const auto cas = store.CasChunkState(
            0, 0, store.GetChunkVersion(0, 0), ones_payload, ones_presence);
        assert(cas.ok);
        committed_version = cas.version;
        assert(store.GetChunkBits(0, 0) == ones_payload);
    }
    {
        chunkdb::ChunkStore reopened(config);
        const auto reopened_version = reopened.GetChunkVersion(0, 0);
        if (reopened_version != committed_version) {
            std::fprintf(
                stderr, "large geometry: committed=%llu reopened=%llu\n",
                static_cast<unsigned long long>(committed_version),
                static_cast<unsigned long long>(reopened_version));
        }
        assert(reopened_version == committed_version);
        assert(reopened.GetChunkBits(0, 0) == ones_payload);
    }
}

void TestTornFrameIsIgnoredAsAWhole() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-torn-frame");
    const auto config = LargeGeometryConfig(dir.path());
    const chunkdb::Geometry geometry(config.geometry);
    const auto wal_path = chunkdb::ChunkWalPath(dir.path(), geometry, {0, 0});
    const std::string first(geometry.ChunkPayloadBits(), '0');
    std::string second(geometry.ChunkPayloadBits(), '1');
    std::uint64_t first_version = 0;
    {
        chunkdb::ChunkStore store(config);
        store.SetChunkBits(0, 0, first);
        first_version = store.GetChunkVersion(0, 0);
        store.SetChunkBits(0, 0, second);
        store.WalBarrier();
    }
    // Cut the WAL in the middle of the second mutation's frame: replay must
    // drop the whole frame, never a prefix of its records.
    const auto full = ReadFileBytes(wal_path);
    const auto first_frame = chunkdb::ChunkWalHeaderBytes(geometry.dims());
    const auto first_record = first_frame + chunkdb::kWalFrameFixedHeaderSize + chunkdb::kWalFrameHeaderCrcSize;
    assert(full.size() > first_record);
    // These writes carry no frame TLVs. The body size is the last fixed field.
    assert(chunkdb::ReadLe16(full, first_frame + 22U) == 0U);
    const auto body_size = chunkdb::ReadLe32(full, first_frame + chunkdb::kWalFrameFixedHeaderSize - 4U);
    const auto after_first = first_record + body_size + chunkdb::kWalFrameTrailerSize;
    assert(after_first < full.size());
    assert(chunkdb::ReadLe64(full, first_frame + chunkdb::kWalFrameMagicSize) == first_version);
    assert(chunkdb::ReadLe64(full, after_first + chunkdb::kWalFrameMagicSize) > first_version);
    const std::size_t cut = after_first + (full.size() - after_first) / 2U;
    std::vector<std::uint8_t> torn(full.begin(), full.begin() + static_cast<std::ptrdiff_t>(cut));
    WriteFileBytes(wal_path, torn);
    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetChunkBits(0, 0) == first);
        assert(recovered.GetChunkVersion(0, 0) == first_version);
    }

    // A flipped byte_offset inside a record is caught by the frame CRC
    // rather than applied at the wrong place. The first
    // record's offset follows its type (1 byte) and size (4 bytes).
    auto flipped = full;
    assert(full[first_record] == chunkdb::kWalRecordSpan);
    const auto first_record_offset_field = first_record + chunkdb::kWalRecordHeaderSize;
    flipped[first_record_offset_field + 1] ^= 0x01U;
    // A flipped frame header field is caught by the header CRC.
    auto header_flip = full;
    header_flip[first_frame + chunkdb::kWalFrameMagicSize] ^= 0x01U;  // revision byte
    // Either damages the first frame while the second, acknowledged one
    // follows it: that is not a crash artifact, so the load fails and the
    // file is left exactly as it is instead of losing the second frame.
    const auto require_checksum_failure = [&](const std::vector<std::uint8_t>& damaged, std::string_view reason) {
        WriteFileBytes(wal_path, damaged);
        bool refused = false;
        try {
            chunkdb::ChunkStore recovered(config);
            (void)recovered.ChunkExists(0, 0);
        } catch (const std::runtime_error& error) {
            refused = std::string_view(error.what()).find(
                "damaged before its end (" + std::string(reason) + " at byte ") != std::string_view::npos;
        }
        assert(refused);
        assert(ReadFileBytes(wal_path) == damaged);
    };
    require_checksum_failure(flipped, "frame_crc_mismatch");
    require_checksum_failure(header_flip, "frame_header_crc_mismatch");
}

void TestRevisionStableAcrossEviction() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-revision-eviction");
    auto config = BaseConfig(dir.path());
    config.max_loaded_chunks = 1;
    chunkdb::ChunkStore store(config);
    store.SetBlockBits(0, 0, "10101");
    const auto version = store.GetChunkVersion(0, 0);
    // Touch other chunks so (0,0) is evicted and reloaded from disk.
    for (std::int64_t i = 1; i <= 8; ++i) {
        store.SetBlockBits(i * 4, i * 4, "11111");
    }
    assert(store.GetChunkVersion(0, 0) == version);
    const std::vector<chunkdb::ChunkBatchOp> ops = {{.set = true, .x = 0, .y = 0, .bits = "01010"}};
    const auto batch = store.ApplyChunkBatch(0, 0, true, version, ops);
    assert(batch.ok);
    assert(batch.version > version);
    assert(store.GetBlockBits(0, 0) == "01010");
}

// The revision must survive a checkpoint: it is carried by the v4 image
// header, not only by the WAL frames that the checkpoint discards.
void TestRevisionSurvivesCheckpointImage() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-revision-checkpoint");
    auto config = BaseConfig(dir.path());
    config.checkpoint_update_interval = 1;
    const chunkdb::Geometry geometry(config.geometry);
    const auto image_path = chunkdb::ChunkDataPath(dir.path(), geometry, {0, 0});
    const auto wal_path = chunkdb::ChunkWalPath(dir.path(), geometry, {0, 0});

    std::uint64_t version = 0;
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
        version = store.GetChunkVersion(0, 0);
    }
    // Checkpointed: the image is the only artifact left carrying the revision.
    assert(std::filesystem::exists(image_path));
    assert(!std::filesystem::exists(wal_path));

    {
        chunkdb::ChunkStore reopened(config);
        assert(reopened.GetChunkVersion(0, 0) == version);
        assert(reopened.GetBlockBits(0, 0) == "10101");
        // A token retained across the checkpoint still commits.
        const std::vector<chunkdb::ChunkBatchOp> ops = {
            {.set = true, .x = 0, .y = 0, .bits = "01010"}};
        const auto batch = reopened.ApplyChunkBatch(0, 0, true, version, ops);
        assert(batch.ok);
        assert(batch.version > version);
    }
}

// The image header CRC covers the revision, so a flip there is rejected
// instead of handing out a corrupted CHUNKVER token.
void TestImageHeaderCrcCorruptionRejected() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-image-header-crc");
    auto config = BaseConfig(dir.path());
    config.checkpoint_update_interval = 1;
    const chunkdb::Geometry geometry(config.geometry);
    const auto image_path = chunkdb::ChunkDataPath(dir.path(), geometry, {0, 0});

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "10101");
    }
    const auto image = ReadFileBytes(image_path);
    const auto count = static_cast<std::uint16_t>(image[10U] | (static_cast<unsigned>(image[11U]) << 8U));
    const auto crc_at = chunkdb::ChunkImageHeaderBytes(geometry.dims(), count) - 4U;
    const auto revision_at = 44U + 8U * geometry.dims();
    const auto time_at = 52U + 8U * geometry.dims();
    assert(image.size() > crc_at + 4U);
    assert(image[8] == 2U && image[9] == 0U);

    for (const std::size_t offset : {static_cast<std::size_t>(revision_at), static_cast<std::size_t>(revision_at + 7U),
             static_cast<std::size_t>(time_at), chunkdb::ChunkImageFixedHeaderBytes(geometry.dims()), crc_at}) {
        auto corrupt = image;
        corrupt[offset] ^= 0x01U;
        WriteFileBytes(image_path, corrupt);
        bool threw = false;
        try {
            chunkdb::ChunkStore store(config);
            (void)store.GetBlockBits(0, 0);
        } catch (const std::exception& error) {
            threw = true;
            if (std::string(error.what()).find("header checksum mismatch") ==
                std::string::npos) {
                std::fprintf(stderr, "unexpected image error: %s\n", error.what());
            }
            assert(
                std::string(error.what()).find("header checksum mismatch") !=
                std::string::npos);
        }
        assert(threw);
    }

    // Restoring the image makes the chunk readable again with its revision.
    WriteFileBytes(image_path, image);
    chunkdb::ChunkStore healthy(config);
    assert(healthy.GetBlockBits(0, 0) == "10101");
}

void TestReadOnlyStoreSeesPersistedRevision() {
    chunkdb::test::ScopedTempDir dir("chunkdb-reg-readonly-revision");
    auto config = BaseConfig(dir.path());
    std::uint64_t version = 0;
    {
        chunkdb::ChunkStore writer(config);
        writer.SetBlockBits(0, 0, "10101");
        writer.WalBarrier();
        version = writer.GetChunkVersion(0, 0);
    }
    auto read_only = config;
    read_only.access_mode = chunkdb::AccessMode::kReadOnly;
    chunkdb::ChunkStore reader(read_only);
    assert(reader.GetChunkVersion(0, 0) == version);
    assert(reader.GetBlockBits(0, 0) == "10101");
}

}  // namespace

int main() {
    TestRangeExtremeCoordinatesTerminate();
    TestRangeByteBudget();
    TestRadiusReads();
    TestBatchCheckpointFailureKeepsCommitAcrossReopen();
    TestCasCheckpointFailureKeepsCommitAcrossReopen();
    TestVersionMonotonicAcrossManyReloads();
    TestExhaustedVersionClockRefusesEveryWrite();
    TestExhaustedVersionClockRefusesConcurrentWrites();
    TestPre20ArtifactsAreRejected();
    TestVersionBookkeepingDamageFailsClosed();
    TestBothVersionRecordsMissingRefusesWithoutPublication();
    TestStartupInventoryCapClassification();
    TestStartupInventoryErrorRefusesWithoutPublication();
    TestIntentEstablishmentFailuresLeaveLiveStateUsable();
    TestPreExistingCommittedIntentFailuresAreSafe();
    TestCommittedIntentCleanupFailuresRemainCommitted();
    TestConditionalRollbackFailuresRecoverFailClosed();
    TestConditionalPreCommitFailuresRemainAbsent();
    TestConditionalCheckpointFailuresDoNotBecomePostCommitErrors();
    TestConditionalCommittedWarningFailuresKeepTheCommit();
    TestConditionalCommittedNonStdFailuresKeepTheCommit();
    TestBarrierOverflowFallbackSucceeds();
    TestBarrierSyncFailureFencesStore();
    TestBarrierInterruptedBeforeSyncCanRetry();
    TestBarrierCoversConcurrentCheckpointReplacement();
    TestBarrierAfterDrainReplacementCannotDowngradeDurability();
    TestBarrierCoversConcurrentEmptyChunkGc();
    TestBarrierTracksDirectoriesAboveLimit();
    TestBarrierParallelSyncFailureFencesStore();
    TestBarrierSyncsPendingBatchesInItsSyncStep();
    TestBarrierAllowsCheckpointsWhileSyncing();
    TestSweptDirectoryCountsOnce();
    TestBarrierCoversConcurrentRollbackBoundary();
    TestFailedBoundaryAfterDrainFencesNextBarrier();
    TestRollbackReplaceAfterFloorSyncsEntry();
    TestEvictionKeepsRecentlyUsedResident();
    TestScanContentionFallbackCachesTheChunk();
    TestBackgroundCheckpointFailureRetriesAndRecovers();
    TestWritesDoNotWaitForBackgroundCheckpointSyncs();
    TestRelaxedServerQueuesOrdinaryCheckpoints(1U << 20U);
    TestRelaxedServerQueuesOrdinaryCheckpoints(std::numeric_limits<std::size_t>::max() / 4U + 1U);
    TestMaintenancePauseAndCloseKeepQueuedWal();
    TestRelaxedServerDefersCompactionOnEviction();
    TestReportsPersistentRelaxedCheckpointError(false);
    TestReportsPersistentRelaxedCheckpointError(true);
    for (const bool disk_full_first : {true, false}) {
        TestReportsRelaxedCheckpointErrorDuringRetry(disk_full_first, /*replace_in_catch=*/false);
        TestReportsRelaxedCheckpointErrorDuringRetry(disk_full_first, /*replace_in_catch=*/true);
    }
    TestBackgroundCheckpointFailureKeepsWritesMadeDuringSyncs();
    TestBackgroundCheckpointsKeepConcurrentWrites();
    TestEmptyChunkGcOrderingAndRecovery();
    TestLargeGeometryConditionalMutationIsAtomic();
    TestTornFrameIsIgnoredAsAWhole();
    TestRevisionStableAcrossEviction();
    TestRevisionSurvivesCheckpointImage();
    TestImageHeaderCrcCorruptionRejected();
    TestReadOnlyStoreSeesPersistedRevision();
    return 0;
}
