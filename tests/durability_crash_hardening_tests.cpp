#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunk_coordinate_index.hpp"
#include "commit_owner_bootstrap.hpp"
#include "populated_index_format.hpp"
#include "store_manifest.hpp"

#ifdef _WIN32
#include <windows.h>
#else
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace {

std::uint64_t CurrentPid() {
#ifdef _WIN32
    return static_cast<std::uint64_t>(::GetCurrentProcessId());
#else
    return static_cast<std::uint64_t>(::getpid());
#endif
}

std::filesystem::path TempDataDir(const std::string& suffix) {
    const auto base = std::filesystem::temp_directory_path();
    const auto tick = static_cast<long long>(
        std::filesystem::file_time_type::clock::now().time_since_epoch().count());
    static std::atomic<std::uint64_t> counter{0};
    const std::uint64_t seq = counter.fetch_add(1, std::memory_order_relaxed);
    return base / (
        "chunkdb-crash-hardening-" + suffix + "-" + std::to_string(tick) + "-" +
        std::to_string(CurrentPid()) + "-" + std::to_string(seq));
}

void RemoveAllWithRetry(const std::filesystem::path& path) {
    constexpr int kAttempts = 80;
    constexpr auto kSleep = std::chrono::milliseconds(25);

    for (int attempt = 0; attempt < kAttempts; ++attempt) {
        std::error_code remove_ec;
        std::filesystem::remove_all(path, remove_ec);
        std::error_code exists_ec;
        if (!std::filesystem::exists(path, exists_ec) && !exists_ec) {
            return;
        }
        std::this_thread::sleep_for(kSleep);
    }

    std::error_code remove_ec;
    std::filesystem::remove_all(path, remove_ec);
    std::error_code exists_ec;
    if (std::filesystem::exists(path, exists_ec) || exists_ec) {
        throw std::runtime_error("failed to remove temp dir: " + path.string());
    }
}

chunkdb::StoreConfig BuildConfig(
    const std::filesystem::path& data_dir,
    chunkdb::DurabilityMode mode) {
    return chunkdb::StoreConfig{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 8,
        },
        .data_dir = data_dir,
        .durability_mode = mode,
        .checkpoint_update_interval = 1,
        .checkpoint_wal_bytes = 128,
        .wal_group_commit_updates = 1,
        .max_loaded_chunks = 64,
        .allow_multiple_processes = true,
    };
}

void SetEnvVar(const char* key, const char* value) {
#ifdef _WIN32
    const int rc = _putenv_s(key, value);
    assert(rc == 0);
#else
    const int rc = setenv(key, value, 1);
    assert(rc == 0);
#endif
}

void UnsetEnvVar(const char* key) {
#ifdef _WIN32
    const int rc = _putenv_s(key, "");
    assert(rc == 0);
#else
    const int rc = unsetenv(key);
    assert(rc == 0);
#endif
}

class ScopedEnv {
  public:
    ScopedEnv(const char* key, const char* value) : key_(key) {
        const char* previous = std::getenv(key_);
        if (previous != nullptr) {
            had_previous_ = true;
            previous_ = previous;
        }
        SetEnvVar(key_, value);
    }

    ~ScopedEnv() {
        if (had_previous_) {
            SetEnvVar(key_, previous_.c_str());
        } else {
            UnsetEnvVar(key_);
        }
    }

  private:
    const char* key_;
    bool had_previous_ = false;
    std::string previous_;
};

class ScopedLogCapture {
  public:
    explicit ScopedLogCapture(chunkdb::LogLevel level)
        : previous_level_(chunkdb::GetLogLevel()) {
        chunkdb::SetLogLevel(level);
        chunkdb::SetLogSinkForTests([this](const std::string& line) {
            std::lock_guard lock(mutex_);
            lines_.push_back(line);
        });
    }

    ~ScopedLogCapture() {
        chunkdb::ResetLogSinkForTests();
        chunkdb::SetLogLevel(previous_level_);
    }

    [[nodiscard]] bool Contains(std::string_view needle) const {
        std::lock_guard lock(mutex_);
        for (const auto& line : lines_) {
            if (line.find(needle) != std::string::npos) {
                return true;
            }
        }
        return false;
    }

  private:
    chunkdb::LogLevel previous_level_;
    mutable std::mutex mutex_;
    std::vector<std::string> lines_;
};

std::vector<std::uint8_t> ReadBytes(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    assert(in.is_open());

    in.seekg(0, std::ios::end);
    const std::streamoff size = in.tellg();
    assert(size >= 0);
    in.seekg(0, std::ios::beg);

    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(size));
    if (!bytes.empty()) {
        in.read(reinterpret_cast<char*>(bytes.data()), size);
    }
    assert(in.good() || in.eof());
    return bytes;
}

void AppendRaw(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
    std::ofstream out(path, std::ios::binary | std::ios::app);
    assert(out.is_open());
    if (!bytes.empty()) {
        out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    }
    out.flush();
    assert(out.good());
}

void WriteLe16(std::vector<std::uint8_t>* out, std::uint16_t v) {
    out->push_back(static_cast<std::uint8_t>(v & 0xFFU));
    out->push_back(static_cast<std::uint8_t>((v >> 8U) & 0xFFU));
}

void WriteLe32(std::vector<std::uint8_t>* out, std::uint32_t v) {
    out->push_back(static_cast<std::uint8_t>(v & 0xFFU));
    out->push_back(static_cast<std::uint8_t>((v >> 8U) & 0xFFU));
    out->push_back(static_cast<std::uint8_t>((v >> 16U) & 0xFFU));
    out->push_back(static_cast<std::uint8_t>((v >> 24U) & 0xFFU));
}

std::vector<std::filesystem::path> TmpArtifactsForTarget(const std::filesystem::path& target_path) {
    const auto parent = target_path.parent_path();
    if (!std::filesystem::exists(parent)) {
        return {};
    }

    const std::string prefix = target_path.filename().string() + ".tmp.";
    std::vector<std::filesystem::path> artifacts;
    for (const auto& entry : std::filesystem::directory_iterator(parent)) {
        if (!entry.is_regular_file()) {
            continue;
        }
        const auto name = entry.path().filename().string();
        if (name.rfind(prefix, 0) == 0) {
            artifacts.push_back(entry.path());
        }
    }
    return artifacts;
}

void RunCrashChild(const std::string& executable, std::string_view mode,
    const std::filesystem::path& directory, int expected, std::string_view extra_args = {}) {
    std::string command = "\"" + executable + "\" " + std::string(mode) + " \"" + directory.string() + "\"";
    if (!extra_args.empty()) command.append(" ").append(extra_args);
#ifdef _WIN32
    // cmd strips the command's outer quotes before interpreting its arguments.
    command = "\"" + command + "\"";
#endif
    const int status = std::system(command.c_str());
#ifdef _WIN32
    assert(status == expected);
#else
    assert(status != -1 && WIFEXITED(status) && WEXITSTATUS(status) == expected);
#endif
}

void TestCrashPointAfterTempFlushBeforeRename() {
    const auto data_dir = TempDataDir("failpoint-after-temp-flush");
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncCheckpoint);

    const chunkdb::Geometry geometry(config.geometry);
    const chunkdb::ChunkCoord coord = geometry.BlockToChunk(0, 0);
    const auto data_path = chunkdb::ChunkDataPath(data_dir, geometry, coord);

    std::vector<std::uint8_t> baseline;
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "11110000");
        assert(std::filesystem::exists(data_path));
        baseline = ReadBytes(data_path);

        {
            ScopedEnv fp("CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE", "1");
            // The WAL append is the commit point: an inline-checkpoint
            // failure after it is logged and retried, never returned as a
            // command error, so the acknowledgement can never contradict
            // the durable outcome.
            store.SetBlockBits(0, 0, "00001111");
        }

        assert(store.GetBlockBits(0, 0) == "00001111");
        assert(std::filesystem::exists(data_path));
        const auto after_fail = ReadBytes(data_path);
        assert(after_fail == baseline);
        assert(!TmpArtifactsForTarget(data_path).empty());
    }

    const auto artifacts = TmpArtifactsForTarget(data_path);
    assert(!artifacts.empty());
    const auto old = std::filesystem::file_time_type::clock::now() - std::chrono::hours(1);
    for (const auto& artifact : artifacts) std::filesystem::last_write_time(artifact, old);
    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "00001111");
    }
    assert(TmpArtifactsForTarget(data_path).empty());

    RemoveAllWithRetry(data_dir);
}

void TestOrphanTempArtifactCleanup() {
    const auto data_dir = TempDataDir("orphan-cleanup");
    auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kRelaxed);
    config.checkpoint_update_interval = 1;

    const chunkdb::Geometry geometry(config.geometry);
    const chunkdb::ChunkCoord coord = geometry.BlockToChunk(1, 1);
    const auto data_path = chunkdb::ChunkDataPath(data_dir, geometry, coord);
    const auto orphan_path = std::filesystem::path(data_path.string() + ".tmp.orphan-manual");

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(1, 1, "10101010");
    }

    {
        std::ofstream out(orphan_path, std::ios::binary | std::ios::trunc);
        assert(out.is_open());
        out << "orphan";
    }
    assert(std::filesystem::exists(orphan_path));

    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(1, 1) == "10101010");
    }

    assert(!std::filesystem::exists(orphan_path));
    RemoveAllWithRetry(data_dir);
}

[[noreturn]] void RunCheckpointTempSyncCrashChild(const std::filesystem::path& data_dir) {
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncCheckpoint);
    chunkdb::ChunkStore store(config);
    const auto coord = store.geometry().BlockToChunk(0, 0);
    const auto data_path = chunkdb::ChunkDataPath(store.data_dir(), store.geometry(), coord);
    const auto wal_path = chunkdb::ChunkWalPath(store.data_dir(), store.geometry(), coord);
    store.SetBlockBits(0, 0, "00110011");
    const auto baseline = ReadBytes(data_path);

    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
    std::atomic<bool> wal_synced{false};
    struct ResetSyncObserver {
        ~ResetSyncObserver() { chunkdb::SetFileSyncObserverForTests({}); }
    } reset_sync_observer;
    chunkdb::SetFileSyncObserverForTests([&](const std::filesystem::path& path) {
        if (path == wal_path) wal_synced.store(true, std::memory_order_relaxed);
    });
    constexpr const char* kFailpoint = "CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_SYNC_FAIL_ONCE";
    ScopedEnv fail(kFailpoint, "1");
    // The WAL commit precedes the inline checkpoint, so this must succeed.
    store.SetBlockBits(0, 0, "11001100");
    assert(wal_synced.load(std::memory_order_relaxed));
    const char* armed = std::getenv(kFailpoint);
    assert(armed == nullptr || armed[0] == '\0');
    assert(logs.Contains("inline checkpoint failed"));
#ifdef _WIN32
    assert(logs.Contains("failed to flush temporary file"));
#elif defined(__APPLE__)
    assert(logs.Contains("failed to F_FULLFSYNC file"));
#else
    assert(logs.Contains("failed to fdatasync file"));
#endif
    assert(logs.Contains(data_path.filename().string() + ".tmp."));
    assert(store.GetBlockBits(0, 0) == "11001100");
    assert(ReadBytes(data_path) == baseline);
    // Leave pending writes and maintenance untouched by the store destructor.
    chunkdb::ExitAbruptly(86);
}

void TestCheckpointTempSyncFailureKeepsAcknowledgedWrite(const std::string& executable) {
    const auto data_dir = TempDataDir("sync-fail");
    RunCrashChild(executable, "--checkpoint-temp-sync-crash-child", data_dir, 86);
    {
        chunkdb::ChunkStore recovered(BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncCheckpoint));
        assert(recovered.GetBlockBits(0, 0) == "11001100");
    }

    RemoveAllWithRetry(data_dir);
}

[[noreturn]] void RunRelaxedCheckpointCrashChild(const std::filesystem::path& data_dir) {
    auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kRelaxed);
    config.checkpoint_update_interval = 2U;
    config.wal_group_commit_updates = 100U;
    config.background_relaxed_checkpoints = true;
    chunkdb::ChunkStore store(config);
    store.SetBlockBits(0, 0, "00000001");
    store.WalBarrier();  // Keep an older frame in the live WAL.
    store.SetBlockBits(0, 0, "00000010");
    store.ArmCheckpointBeforeWalRemovalPauseForTests();
    store.SetBlockBits(1, 0, "00000011");
    assert(store.WaitForCheckpointBeforeWalRemovalForTests());
    store.SetBlockBits(0, 0, "00000100");  // Accepted into the next batch.
    assert(store.GetBlockBits(0, 0) == "00000100");
    chunkdb::ExitAbruptly(86);
}

void TestCrashDuringRelaxedBackgroundCheckpoint(const std::string& executable) {
    const auto data_dir = TempDataDir("relaxed-background-checkpoint");
    RunCrashChild(executable, "--relaxed-background-checkpoint-crash-child", data_dir, 86);
    {
        chunkdb::ChunkStore store(BuildConfig(data_dir, chunkdb::DurabilityMode::kRelaxed));
        assert(store.GetBlockBits(0, 0) == "00000010");
        assert(store.GetBlockBits(1, 0) == "00000011");
        const auto checkpoint_version = store.GetChunkVersion(0, 0);
        store.SetBlockBits(0, 0, "00000101");
        assert(store.GetChunkVersion(0, 0) > checkpoint_version);
        store.WalBarrier();
    }
    RemoveAllWithRetry(data_dir);
}

void TestCrashPointAfterRenameBeforeDirSync() {
    const auto data_dir = TempDataDir("failpoint-after-rename-before-dirsync");
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncCheckpoint);

    {
        chunkdb::ChunkStore seed(config);
        seed.SetBlockBits(0, 0, "01010101");
    }

    {
        chunkdb::ChunkStore store(config);
        assert(store.GetBlockBits(0, 0) == "01010101");
        ScopedEnv fp("CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", "1");
        // Post-replace directory-sync failure is post-commit: the command
        // succeeds because the WAL already holds the write.
        store.SetBlockBits(0, 0, "10101010");
        assert(store.GetBlockBits(0, 0) == "10101010");
        try {
            store.WalBarrier();
            assert(false);
        } catch (const std::runtime_error& error) {
            assert(std::string(error.what()).find("fail-closed") != std::string::npos);
        }
    }

    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "10101010");
    }

    RemoveAllWithRetry(data_dir);
}

void TestAcknowledgedWritesSurviveRepeatedCheckpointSyncFailures() {
    const auto data_dir = TempDataDir("checkpoint-sync-failures-repeated");
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncCheckpoint);
    const chunkdb::Geometry geometry(config.geometry);
    const auto coord = geometry.BlockToChunk(0, 0);
    const auto image = chunkdb::ChunkDataPath(data_dir, geometry, coord);
    std::string expected = "00000000";
    constexpr const char* failpoint = "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE";

    {
        chunkdb::ChunkStore seed(config);
        seed.SetBlockBits(0, 0, expected);
    }

    for (int i = 0; i < 8; ++i) {
        const std::string next = (i % 2 == 0) ? "11110000" : "00001111";
        const auto previous_image = ReadBytes(image);
        {
            chunkdb::ChunkStore store(config);
            const auto wal = chunkdb::ChunkWalPath(store.data_dir(), geometry, coord);
            assert(store.GetBlockBits(0, 0) == expected);
            ScopedEnv fp(failpoint, "1");
            // Post-replace boundary failures are post-commit successes.
            bool wal_synced = false;
            chunkdb::SetFileSyncObserverForTests([&](const std::filesystem::path& path) {
                if (path == wal) wal_synced = true;
            });
            store.SetBlockBits(0, 0, next);
            chunkdb::SetFileSyncObserverForTests({});
            const char* remaining = std::getenv(failpoint);
            assert(remaining == nullptr || remaining[0] == '\0');
            assert(wal_synced);
            assert(std::filesystem::file_size(wal) > chunkdb::ChunkWalHeaderBytes(geometry.dims()));
        }
        // Model loss of the image rename by restoring the prior durable image.
        // Only the retained WAL can provide the newly acknowledged value.
        {
            std::ofstream out(image, std::ios::binary | std::ios::trunc);
            out.write(reinterpret_cast<const char*>(previous_image.data()),
                static_cast<std::streamsize>(previous_image.size()));
            out.close();
            assert(out.good());
        }

        {
            chunkdb::ChunkStore recovered(config);
            assert(recovered.GetBlockBits(0, 0) == next);
            recovered.CheckpointForTests(coord.x, coord.y);
        }
        expected = next;
    }

    RemoveAllWithRetry(data_dir);
}

void TestConditionalRollbackSurvivesLossOfWalUnlink() {
    const auto data_dir = TempDataDir("conditional-lost-wal-unlink");
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncCheckpoint);
    std::filesystem::path wal;
    std::filesystem::path intent;
    const auto saved_wal = data_dir / "rejected-wal.copy";
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "01010101");
        const auto coord = store.geometry().BlockToChunk(0, 0);
        wal = chunkdb::ChunkWalPath(store.data_dir(), store.geometry(), coord);
        intent = chunkdb::ConditionalIntentPath(store.data_dir(), store.geometry(), coord);
        assert(!std::filesystem::exists(wal));
        auto next = store.ReadChunkState(coord);
        const auto version = next.version;
        next.payload[0] ^= 0xffU;
        unsigned unlink_syncs = 0U;
        chunkdb::SetFileSyncObserverForTests([&](const std::filesystem::path& path) {
            if (path == wal) std::filesystem::copy_file(wal, saved_wal, std::filesystem::copy_options::overwrite_existing);
        });
        chunkdb::SetDirectorySyncObserverForTests([&](const std::filesystem::path& path) {
            if (path == wal.parent_path() && std::filesystem::exists(saved_wal) && !std::filesystem::exists(wal)) {
                ++unlink_syncs;
                // Report a failed confirmation without a native sync error,
                // so the conditional caller reaches the absent-WAL retry.
                throw std::runtime_error("injected WAL unlink sync confirmation failure");
            }
        });
        bool rejected = false;
        {
            ScopedEnv append("CHUNKDB_FAILPOINT_WAL_AFTER_FILE_SYNC_BEFORE_DIR_SYNC_ONCE", "1");
            try { (void)store.WriteChunkState(coord, std::move(next), version); }
            catch (const chunkdb::WriteOutcomeUnknownError&) { assert(false); }
            catch (const std::runtime_error&) { rejected = true; }
        }
        chunkdb::SetDirectorySyncObserverForTests({});
        chunkdb::SetFileSyncObserverForTests({});
        assert(rejected && unlink_syncs == 2U && std::filesystem::exists(saved_wal));
        assert(!std::filesystem::exists(wal) && std::filesystem::exists(intent));
    }
    // The WAL is absent at startup, but the unlink still needs a sync.
    chunkdb::SetDirectorySyncObserverForTests([&](const std::filesystem::path& path) {
        if (path == wal.parent_path()) throw std::runtime_error("injected startup WAL unlink sync failed");
    });
    bool startup_failed = false;
    try { chunkdb::ChunkStore recovered(config); }
    catch (const std::runtime_error& error) {
        startup_failed = std::string_view(error.what()).find("startup WAL unlink sync failed") != std::string_view::npos;
    }
    chunkdb::SetDirectorySyncObserverForTests({});
    assert(startup_failed && std::filesystem::exists(intent));

    // Model power loss restoring the rejected WAL entry before the next start.
    assert(std::filesystem::copy_file(saved_wal, wal));
    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "01010101");
        assert(!std::filesystem::exists(wal) && !std::filesystem::exists(intent));
    }
    RemoveAllWithRetry(data_dir);
}

void TestWalFirstCreateAfterFileSyncBeforeDirSync() {
    const auto data_dir = TempDataDir("wal-first-create-after-file-sync-before-dirsync");
    auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
    config.checkpoint_update_interval = 1;
    config.checkpoint_wal_bytes = 1'000'000;

    const chunkdb::Geometry geometry(config.geometry);
    const chunkdb::ChunkCoord coord = geometry.BlockToChunk(0, 0);
    const auto wal_path = chunkdb::ChunkWalPath(data_dir, geometry, coord);

    {
        chunkdb::ChunkStore seed(config);
        seed.SetBlockBits(0, 0, "01010101");
    }

    if (std::filesystem::exists(wal_path)) {
        std::filesystem::remove(wal_path);
    }
    assert(!std::filesystem::exists(wal_path));

    bool threw = false;
    {
        chunkdb::ChunkStore store(config);
        assert(store.GetBlockBits(0, 0) == "01010101");
        ScopedEnv fp("CHUNKDB_FAILPOINT_WAL_AFTER_FILE_SYNC_BEFORE_DIR_SYNC_ONCE", "1");
        try {
            store.SetBlockBits(0, 0, "10101010");
        } catch (const std::runtime_error& error) {
            threw = std::string_view(error.what()).find(
                "injected WAL sync failure after file sync before directory sync") != std::string_view::npos;
        }
        assert(store.GetBlockBits(0, 0) == "01010101");
        assert(!std::filesystem::exists(wal_path));
        const auto stats = store.RuntimeStats();
        assert(stats.wal_batch_syncs == 0U && stats.wal_batch_synced_updates == 0U);
    }
    assert(threw);

    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "01010101");
    }

    RemoveAllWithRetry(data_dir);
}

void TestCheckpointFirstCreateAfterDirectoryCreateBeforeParentSync() {
    const auto data_dir = TempDataDir("checkpoint-dir-create-before-parent-sync");
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncCheckpoint);

    const chunkdb::Geometry geometry(config.geometry);
    const chunkdb::ChunkCoord coord = geometry.BlockToChunk(0, 0);
    const chunkdb::LargeChunkCoord large_coord = geometry.ChunkToLarge(coord);
    const auto large_dir = chunkdb::LargeChunkDirectory(data_dir, large_coord);
    const auto data_path = chunkdb::ChunkDataPath(data_dir, geometry, coord);

    bool threw = false;
    {
        chunkdb::ChunkStore store(config);
        ScopedEnv fp("CHUNKDB_FAILPOINT_DIR_CREATE_BEFORE_PARENT_SYNC_ONCE", "1");
        try {
            store.SetBlockBits(0, 0, "11110000");
        } catch (const std::exception&) {
            threw = true;
        }
        assert(std::filesystem::exists(large_dir));
        assert(!std::filesystem::exists(data_path));
    }
    assert(threw);

    {
        chunkdb::ChunkStore recovered(config);
        recovered.SetBlockBits(0, 0, "11110000");
        assert(recovered.GetBlockBits(0, 0) == "11110000");
    }

    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "11110000");
    }

    RemoveAllWithRetry(data_dir);
}

// A chunk directory made by a preparation that failed before syncing its
// parent is in the parent only once a sync makes its entry durable. A
// synced checkpoint that later publishes an image into it, in the same
// process or after a restart, must sync the parent first: the checkpoint
// then removes the WAL, and a crash could lose the directory with the image.
void TestCheckpointAfterFailedDirectoryPreparationSyncsParent() {
    for (const bool restart : {false, true}) {
        const auto data_dir = TempDataDir("checkpoint-dir-failed-prepare-parent-sync");
        const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncCheckpoint);
        const chunkdb::Geometry geometry(config.geometry);
        const auto large_dir = chunkdb::LargeChunkDirectory(
            data_dir, geometry.ChunkToLarge(geometry.BlockToChunk(0, 0)));
        const auto data_path = chunkdb::ChunkDataPath(data_dir, geometry, geometry.BlockToChunk(0, 0));

        // Directories synced, in order, while a write publishes its image,
        // each with whether the image existed when it was synced.
        std::mutex mutex;
        std::vector<std::pair<std::filesystem::path, bool>> synced;
        bool recording = false;
        chunkdb::SetDirectorySyncObserverForTests([&](const std::filesystem::path& path) {
            std::lock_guard lock(mutex);
            if (recording) {
                synced.emplace_back(path, std::filesystem::exists(data_path));
            }
        });
        const auto same = [](const std::filesystem::path& a, const std::filesystem::path& b) {
            std::error_code ec;
            return std::filesystem::equivalent(a, b, ec) && !ec;
        };
        {
            std::optional<chunkdb::ChunkStore> store(std::in_place, config);
            bool threw = false;
            {
                ScopedEnv fp("CHUNKDB_FAILPOINT_DIR_CREATE_BEFORE_PARENT_SYNC_ONCE", "1");
                try {
                    store->SetBlockBits(0, 0, "11110000");
                } catch (const std::exception&) {
                    threw = true;
                }
            }
            assert(threw);
            assert(std::filesystem::exists(large_dir));
            if (restart) {
                store.reset();
                store.emplace(config);
            }
            {
                std::lock_guard lock(mutex);
                recording = true;
            }
            store->SetBlockBits(0, 0, "00001111");
            assert(std::filesystem::exists(data_path));
        }
        chunkdb::SetDirectorySyncObserverForTests({});

        // The parent was synced before the image was published: the first
        // sync of the chunk directory once the image is in it.
        bool parent_synced = false;
        bool published = false;
        for (const auto& [path, image_present] : synced) {
            if (same(path, data_dir)) {
                parent_synced = true;
            }
            if (same(path, large_dir) && image_present) {
                published = true;
                break;
            }
        }
        assert(published);
        assert(parent_synced);

        {
            chunkdb::ChunkStore recovered(config);
            assert(recovered.GetBlockBits(0, 0) == "00001111");
        }

        RemoveAllWithRetry(data_dir);
    }
}

void TestWalFirstCreateAfterDirectoryCreateBeforeParentSync() {
    const auto data_dir = TempDataDir("wal-dir-create-before-parent-sync");
    auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1'000'000;

    const chunkdb::Geometry geometry(config.geometry);
    const chunkdb::ChunkCoord coord = geometry.BlockToChunk(0, 0);
    const chunkdb::LargeChunkCoord large_coord = geometry.ChunkToLarge(coord);
    const auto large_dir = chunkdb::LargeChunkDirectory(data_dir, large_coord);
    const auto wal_path = chunkdb::ChunkWalPath(data_dir, geometry, coord);
    const auto data_path = chunkdb::ChunkDataPath(data_dir, geometry, coord);

    bool threw = false;
    {
        chunkdb::ChunkStore store(config);
        ScopedEnv fp("CHUNKDB_FAILPOINT_DIR_CREATE_BEFORE_PARENT_SYNC_ONCE", "1");
        try {
            store.SetBlockBits(0, 0, "00001111");
        } catch (const std::exception&) {
            threw = true;
        }
        assert(std::filesystem::exists(large_dir));
        assert(!std::filesystem::exists(wal_path));
        assert(!std::filesystem::exists(data_path));
    }
    assert(threw);

    {
        chunkdb::ChunkStore recovered(config);
        recovered.SetBlockBits(0, 0, "00001111");
        assert(recovered.GetBlockBits(0, 0) == "00001111");
    }

    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "00001111");
    }

    RemoveAllWithRetry(data_dir);
}

// Records the directories synced while it lives.
class DirectorySyncLog {
  public:
    DirectorySyncLog() {
        chunkdb::SetDirectorySyncObserverForTests([this](const std::filesystem::path& path) {
            std::lock_guard lock(mutex_);
            synced_.push_back(path);
        });
    }
    ~DirectorySyncLog() { chunkdb::SetDirectorySyncObserverForTests({}); }

    void Clear() {
        std::lock_guard lock(mutex_);
        synced_.clear();
    }
    [[nodiscard]] bool Synced(const std::filesystem::path& directory) const {
        std::lock_guard lock(mutex_);
        for (const auto& path : synced_) {
            std::error_code ec;
            if (std::filesystem::equivalent(path, directory, ec) && !ec) {
                return true;
            }
        }
        return false;
    }

  private:
    mutable std::mutex mutex_;
    std::vector<std::filesystem::path> synced_;
};

chunkdb::StoreConfig WalReuseConfig(const std::filesystem::path& data_dir) {
    auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
    config.allow_multiple_processes = false;
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1'000'000;
    return config;
}

int RunWalCreateCrashChild(const std::filesystem::path& data_dir) {
    chunkdb::ChunkStore store(WalReuseConfig(data_dir));
    const auto wal = chunkdb::ChunkWalPath(store.data_dir(), store.geometry(), {0, 0});
    // Stop inside SyncWalAppend, after the file sync and before the name is durable.
    chunkdb::SetFileSyncObserverForTests([&](const auto& path) {
        if (path == wal) chunkdb::ExitAbruptly(86);
    });
    store.SetBlockBits(0, 0, "01010101");
    chunkdb::SetFileSyncObserverForTests({});
    return 3;
}

void TestWalReuseAfterCreateCrash(const std::string& executable) {
    const auto data_dir = TempDataDir("wal-reuse-after-create-crash");
    RunCrashChild(executable, "--wal-create-crash-child", data_dir, 86);
    {
        chunkdb::ChunkStore store(WalReuseConfig(data_dir));
        const auto wal = chunkdb::ChunkWalPath(store.data_dir(), store.geometry(), {0, 0});
        assert(store.GetBlockBits(0, 0) == "01010101");
        const auto before = std::filesystem::file_size(wal);
        DirectorySyncLog log;
        store.SetBlockBits(1, 0, "10101010");
        assert(std::filesystem::file_size(wal) > before);
        assert(log.Synced(wal.parent_path()));
        assert(log.Synced(store.data_dir()));
    }
    RemoveAllWithRetry(data_dir);
}

// A WAL directory made by a preparation that failed before syncing its
// parent is in the parent only once a sync makes its entry durable. The
// next write into it, in the same process or after a restart, must sync the
// parent before it is acknowledged: a crash right after the acknowledgement
// may otherwise lose the directory and the acknowledged WAL with it.
void TestWalAfterFailedDirectoryPreparationSyncsParent() {
    for (const bool restart : {false, true}) {
        const auto data_dir = TempDataDir("wal-dir-failed-prepare-parent-sync");
        auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
        config.checkpoint_update_interval = 1'000'000;
        config.checkpoint_wal_bytes = 1'000'000;

        const chunkdb::Geometry geometry(config.geometry);
        const auto large_dir = chunkdb::LargeChunkDirectory(
            data_dir, geometry.ChunkToLarge(geometry.BlockToChunk(0, 0)));
        DirectorySyncLog log;
        bool acknowledged_after_parent_sync = false;
        {
            std::optional<chunkdb::ChunkStore> store(std::in_place, config);
            bool threw = false;
            {
                ScopedEnv fp("CHUNKDB_FAILPOINT_DIR_CREATE_BEFORE_PARENT_SYNC_ONCE", "1");
                try {
                    store->SetBlockBits(0, 0, "11110000");
                } catch (const std::exception&) {
                    threw = true;
                }
            }
            assert(threw);
            assert(std::filesystem::exists(large_dir));
            if (restart) {
                store.reset();
                store.emplace(config);
            }
            log.Clear();
            store->SetBlockBits(0, 0, "00001111");
            // The crash point: the write is acknowledged.
            acknowledged_after_parent_sync = log.Synced(data_dir);
        }
        assert(acknowledged_after_parent_sync);

        {
            chunkdb::ChunkStore recovered(config);
            assert(recovered.GetBlockBits(0, 0) == "00001111");
        }

        RemoveAllWithRetry(data_dir);
    }
}

// A WAL flush failure is a pre-commit failure: the command must error, the
// in-memory value must roll back, the appended bytes must be neutralized so
// the rejected value cannot resurrect after restart. The store keeps serving
// reads and refuses writes until reopened.
void TestRejectedWriteAfterWalSyncFailureDoesNotResurrect() {
    const auto data_dir = TempDataDir("wal-sync-fail-rollback");
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "11110000");

        bool threw = false;
        {
            ScopedEnv fp("CHUNKDB_FAILPOINT_WAL_BATCH_FSYNC_EIO_ONCE", "1");
            try {
                store.SetBlockBits(0, 0, "00001111");
            } catch (const chunkdb::SyncFailedError& error) {
                threw = error.fenced_table();
            }
        }
        assert(threw);
        assert(store.GetBlockBits(0, 0) == "11110000");
        const auto stats = store.RuntimeStats();
        assert(stats.wal_batch_syncs == 1U && stats.wal_batch_synced_updates == 1U);
        try {
            store.SetBlockBits(1, 0, "10101010");
            assert(false);
        } catch (const std::runtime_error& error) {
            assert(std::string(error.what()).find("fail-closed") != std::string::npos);
        }
    }

    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "11110000");
        assert(!recovered.BlockExists(1, 0));
        recovered.SetBlockBits(1, 0, "10101010");
    }

    RemoveAllWithRetry(data_dir);
}

void TestVersionClockDirectorySyncFailureFencesStore() {
    const auto data_dir = TempDataDir("clock-dir-sync-failure");
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
    {
        chunkdb::ChunkStore store(config);
        {
            ScopedEnv fault("CHUNKDB_FAILPOINT_FULL_SYNC_DIRECTORY_FAIL_ONCE", "1");
            try {
                store.SetBlockBits(0, 0, "11110000");
                assert(false);
            } catch (const chunkdb::SyncFailedError& error) {
                assert(error.fenced_table());
#ifdef _WIN32
                assert(error.code() == std::error_code(ERROR_IO_DEVICE, std::system_category()));
#else
                assert(error.code() == std::errc::io_error);
#endif
            }
        }
        assert(store.GetChunkVersion(0, 0) == 0U);
        try {
            store.SetBlockBits(0, 0, "11110000");
            assert(false);
        } catch (const std::runtime_error& error) {
            assert(std::string(error.what()).find("fail-closed") != std::string::npos);
        }
    }
    {
        chunkdb::ChunkStore recovered(config);
        recovered.SetBlockBits(0, 0, "11110000");
        assert(recovered.GetChunkVersion(0, 0) > 0U);
    }
    RemoveAllWithRetry(data_dir);
}

// Same rejection contract in relaxed group-commit mode: earlier acknowledged
// batched writes survive, the rejected write does not, in memory or on disk.
void TestRelaxedGroupCommitFlushFailureRollsBackOnlyRejectedWrite() {
    const auto data_dir = TempDataDir("relaxed-group-commit-rollback");
    auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kRelaxed);
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1'000'000;
    config.wal_group_commit_updates = 2;

    {
        chunkdb::ChunkStore store(config);
        // One acknowledged write stays in the in-memory batch; the group
        // flush comes with the second.
        store.SetBlockBits(0, 0, "11110000");

        bool threw = false;
        {
            ScopedEnv fp("CHUNKDB_FAILPOINT_WAL_BATCH_SYNC_FAIL_ONCE", "1");
            try {
                // Second write reaches the group limit and triggers the
                // failing flush.
                store.SetBlockBits(1, 0, "00001111");
            } catch (const std::exception&) {
                threw = true;
            }
        }
        assert(threw);
        assert(store.GetBlockBits(0, 0) == "11110000");
        assert(!store.BlockExists(1, 0));
    }

    {
        chunkdb::ChunkStore recovered(config);
        // Clean shutdown flushed the restored batch: the acknowledged write
        // survives, the rejected one does not.
        assert(recovered.GetBlockBits(0, 0) == "11110000");
        assert(!recovered.BlockExists(1, 0));
    }

    RemoveAllWithRetry(data_dir);
}

// The audit's CDB-DEF-7 reproduction, inverted to the fixed contract: a
// checkpoint failure after the image was atomically replaced is post-commit,
// so the ordinary SET succeeds and the value is durable — the client reply
// and the durable outcome agree.
void TestOrdinaryWriteCheckpointFailureAfterImageReplaceIsCommitted() {
    const auto data_dir = TempDataDir("ordinary-after-image-replace");
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncCheckpoint);

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "11110000");
        {
            ScopedEnv fp("CHUNKDB_FAILPOINT_CHECKPOINT_AFTER_IMAGE_REPLACE_ONCE", "1");
            store.SetBlockBits(0, 0, "00001111");
        }
        assert(store.GetBlockBits(0, 0) == "00001111");
    }

    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "00001111");
        assert(recovered.BlockExists(0, 0));
    }

    RemoveAllWithRetry(data_dir);
}

// A failure publishing the even snapshot generation happens AFTER the WAL
// flush has committed the records, so it is post-commit: an ordinary SET must
// still succeed (not return -ERR for a durable write), the value must persist,
// and no duplicate records may resurface on restart. Regression test for the
// audit finding that the ordinary path surfaced this post-commit failure as a
// command error and rolled back a durable write.
void TestOrdinaryWriteGenerationPublishFailureIsCommitted() {
    const auto data_dir = TempDataDir("ordinary-generation-publish-fail");
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);

    {
        chunkdb::ChunkStore store(config);
        store.SetSnapshotGenerationLingerForTests(0, 0);
        store.SetBlockBits(0, 0, "11110000");
        {
            // Fires inside the even-generation publication that closes the
            // bracket, i.e. after the WAL append committed.
            ScopedEnv fp("CHUNKDB_FAILPOINT_SNAPSHOT_GENERATION_END_FAIL_ONCE", "1");
            store.SetBlockBits(0, 0, "00001111");
        }
        assert(store.GetBlockBits(0, 0) == "00001111");
    }

    {
        chunkdb::ChunkStore recovered(config);
        // Committed value present, and exactly it — no duplicate/older record
        // resurrected from a rolled-back batch.
        assert(recovered.GetBlockBits(0, 0) == "00001111");
        assert(recovered.BlockExists(0, 0));
    }

    RemoveAllWithRetry(data_dir);
}

void TestTornWalTailIgnored() {
    const auto data_dir = TempDataDir("torn-wal-tail");
    auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kRelaxed);
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1'000'000;

    const chunkdb::Geometry geometry(config.geometry);
    const chunkdb::ChunkCoord coord = geometry.BlockToChunk(0, 0);
    const auto wal_path = chunkdb::ChunkWalPath(data_dir, geometry, coord);

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "11110000");
        store.SetBlockBits(1, 0, "00001111");
    }

    assert(std::filesystem::exists(wal_path));

    // Append one intentionally corrupted tail record:
    // DLT1 + byte_offset + data_size + bad_crc + one byte data.
    std::vector<std::uint8_t> corrupt;
    corrupt.push_back('D');
    corrupt.push_back('L');
    corrupt.push_back('T');
    corrupt.push_back('1');
    WriteLe32(&corrupt, 0U);
    WriteLe16(&corrupt, 1U);
    WriteLe32(&corrupt, 0xDEADBEEFU);
    corrupt.push_back(0xAAU);
    AppendRaw(wal_path, corrupt);

    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == "11110000");
        assert(recovered.GetBlockBits(1, 0) == "00001111");
    }

    RemoveAllWithRetry(data_dir);
}

void TestWindowsDirectorySyncCapabilityUnavailableFailsClosed() {
#ifdef _WIN32
    const auto data_dir = TempDataDir("windows-dir-sync-unavailable");
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);

    {
        ScopedEnv fp("CHUNKDB_FAILPOINT_WINDOWS_DIRECTORY_SYNC_CAPABILITY_ERROR_ONCE", "1");
        bool threw = false;
        try {
            chunkdb::ChunkStore store(config);
            store.SetBlockBits(0, 0, "11110000");
        } catch (const std::runtime_error& error) {
            threw = true;
            const std::string message = error.what();
            assert(message.find("strict durability requires Windows directory sync capability") !=
                   std::string::npos);
        }
        assert(threw);
    }

    assert(logs.Contains("ERROR store pid="));
    assert(logs.Contains(
        "strict durability unavailable on Windows; directory sync capability missing"));
    assert(logs.Contains("step=directory_sync"));
    assert(logs.Contains(
        "impact=\"strict durability mode cannot be honored on this filesystem/runtime\""));

    RemoveAllWithRetry(data_dir);
#endif
}

void ApplyConditionalForCrash(
    chunkdb::ChunkStore* store,
    const std::string& kind,
    std::uint64_t expected_version) {
    if (kind == "cas") {
        (void)store->CasChunkState(
            0,
            0,
            expected_version,
            std::string(store->geometry().ChunkPayloadBits(), '1'),
            std::string(store->geometry().ChunkBlockCount(), '1'));
        return;
    }
    assert(kind == "batch");
    const std::vector<chunkdb::ChunkBatchOp> ops = {
        {.set = true, .x = 0, .y = 0, .bits = "01010101"}};
    (void)store->ApplyChunkBatch(
        0, 0, true, expected_version, ops);
}

int RunConditionalCrashChild(
    const std::filesystem::path& data_dir,
    const std::string& kind,
    const char* failpoint) {
    auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1'000'000;
    chunkdb::ChunkStore store(config);
    // These boundaries are about the odd/even publications of one bracket, so
    // publish even inline instead of deferring it to the linger closer.
    store.SetSnapshotGenerationLingerForTests(0, 0);
    const auto expected = store.GetChunkVersion(0, 0);
    SetEnvVar(failpoint, "1");
    ApplyConditionalForCrash(&store, kind, expected);
    UnsetEnvVar(failpoint);
    return 3;
}

int RunConditionalRecoveryCrashChild(const std::filesystem::path& data_dir) {
    SetEnvVar("CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_RECOVERY_AFTER_WAL_UNLINK_ONCE", "1");
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
    chunkdb::ChunkStore recovered(config);
    return 3;
}

int RunPostRecoveryWriteCrashChild(
    const std::filesystem::path& data_dir) {
    auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1'000'000;
    chunkdb::ChunkStore store(config);
    store.SetBlockBits(1, 1, "00110011");
    store.WalBarrier();
    chunkdb::ExitAbruptly(87);
}

// Opens a new store with the failpoint armed; the store's initialization ends
// the process at the manifest publication boundary the failpoint names.
int RunManifestCrashChild(
    const std::filesystem::path& data_dir,
    const char* failpoint) {
    auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
    config.geometry.block_bits = 9;
    SetEnvVar(failpoint, "1");
    chunkdb::ChunkStore store(config);
    UnsetEnvVar(failpoint);
    return 3;
}

bool HasConditionalIntent(const std::filesystem::path& data_dir) {
    for (const auto& entry :
         std::filesystem::recursive_directory_iterator(data_dir)) {
        if (entry.is_regular_file() &&
            entry.path().extension() == ".rollback") {
            return true;
        }
    }
    return false;
}

void RunConditionalCrashBoundaryCase(
    const std::string& executable,
    const std::string& kind,
    const char* failpoint,
    bool expect_committed) {
    const auto data_dir = TempDataDir("conditional-intent-crash");
    auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1'000'000;

    {
        chunkdb::ChunkStore seed(config);
        seed.SetBlockBits(0, 0, "10101010");
        seed.WalBarrier();
    }

    RunCrashChild(executable, "--conditional-crash-child", data_dir, 86, kind + " " + failpoint);

    {
        auto read_only_config = config;
        read_only_config.access_mode = chunkdb::AccessMode::kReadOnly;
        bool failed_closed = false;
        try {
            chunkdb::ChunkStore reader(read_only_config);
            (void)reader.GetBlockBits(0, 0);
        } catch (const std::exception& error) {
            failed_closed =
                std::string(error.what()).find(
                    "needs recovery") !=
                    std::string::npos ||
                std::string(error.what()).find(
                    "snapshot generation") !=
                    std::string::npos;
        }
        assert(failed_closed);
    }

    const std::string expected =
        expect_committed
            ? (kind == "cas" ? "11111111" : "01010101")
            : "10101010";
    {
        chunkdb::ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == expected);
        assert(!HasConditionalIntent(data_dir));
    }

    RunCrashChild(executable, "--post-recovery-write-crash-child", data_dir, 87);

    {
        chunkdb::ChunkStore restarted(config);
        assert(restarted.GetBlockBits(0, 0) == expected);
        assert(restarted.GetBlockBits(1, 1) == "00110011");
        assert(!HasConditionalIntent(data_dir));
    }

    RemoveAllWithRetry(data_dir);
}

void TestConditionalRecoverySyncsPreviouslyUnlinkedWal(const std::string& executable) {
    const auto temporary = TempDataDir("conditional-recovery-retry");
    std::filesystem::create_directory(temporary);
    const auto data_dir = std::filesystem::canonical(temporary);
    const auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
    const chunkdb::Geometry geometry(config.geometry);
    const auto wal = chunkdb::ChunkWalPath(data_dir, geometry, {0, 0});
    const auto intent = chunkdb::ConditionalIntentPath(data_dir, geometry, {0, 0});
    const auto crash = [&](std::string_view arguments, std::string_view suffix = {}) {
        std::string command = "\"" + executable + "\" " + std::string(arguments) + " \"" + data_dir.string() + "\"" +
            std::string(suffix);
#ifdef _WIN32
        command = "\"" + command + "\"";
        assert(std::system(command.c_str()) == 86);
#else
        const int status = std::system(command.c_str());
        assert(status != -1 && WIFEXITED(status) && WEXITSTATUS(status) == 86);
#endif
    };
    crash("--conditional-crash-child", " cas CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_BEFORE_COMMIT_PUBLISH_ONCE");
    assert(std::filesystem::file_size(wal) > chunkdb::ChunkWalHeaderBytes(geometry.dims()));
    const auto original_intent = chunkdb::LoadFile(intent);
    std::uint64_t boundary = 1U;
    assert(chunkdb::TryParseConditionalRollbackIntent(original_intent, &boundary) && boundary == 0U);

    crash("--conditional-recovery-crash-child");
    assert(!std::filesystem::exists(wal));
    assert(chunkdb::LoadFile(intent) == original_intent);
    bool synced_wal_directory = false;
    bool synced_intent_removal = false;
    chunkdb::SetDirectorySyncObserverForTests([&](const std::filesystem::path& directory) {
        if (directory == wal.parent_path() && std::filesystem::exists(intent))
            synced_wal_directory = true;
        if (directory == intent.parent_path() && !std::filesystem::exists(intent)) {
            assert(synced_wal_directory);
            synced_intent_removal = true;
        }
    });
    {
        chunkdb::ChunkStore recovered(config);
        assert(synced_intent_removal && !std::filesystem::exists(intent));
        assert(!recovered.ReadChunkState(0, 0).written);
    }
    chunkdb::SetDirectorySyncObserverForTests({});
    RemoveAllWithRetry(data_dir);
}

void TestConditionalIntentCrashBoundaries(const std::string& executable) {
    struct Boundary {
        const char* failpoint;
        bool committed;
    };
    const std::vector<Boundary> boundaries = {
        {"CHUNKDB_FAILPOINT_CRASH_SNAPSHOT_GENERATION_AFTER_BEGIN_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_BEFORE_INTENT_PUBLISH_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_AFTER_INTENT_PUBLISH_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_BEFORE_COMMIT_PUBLISH_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_AFTER_COMMIT_PUBLISH_ONCE", true},
        {"CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_BEFORE_INTENT_CLEAR_ONCE", true},
        {"CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_AFTER_INTENT_UNLINK_ONCE", true},
        {"CHUNKDB_FAILPOINT_CRASH_SNAPSHOT_GENERATION_BEFORE_END_ONCE", true},
    };
    for (const auto& kind : {"cas", "batch"}) {
        for (const auto& boundary : boundaries) {
            RunConditionalCrashBoundaryCase(
                executable, kind, boundary.failpoint, boundary.committed);
        }
    }
}

// The empty checked inventory precedes manifest publication and preserves the
// table identity if initialization restarts before the manifest is published.
void TestManifestCrashBoundaries(const std::string& executable) {
    const auto run_child = [&](const std::filesystem::path& data_dir, const char* failpoint) {
        RunCrashChild(executable, "--manifest-crash-child", data_dir, 86, failpoint);
    };
    const auto names = [](const std::filesystem::path& data_dir) {
        std::vector<std::string> entries;
        for (const auto& entry : std::filesystem::directory_iterator(data_dir)) {
            entries.push_back(entry.path().filename().string());
        }
        return entries;
    };
    const auto empty_inventory = [](const std::filesystem::path& data_dir,
        const chunkdb::StoreManifest& manifest) {
        const auto path = data_dir / chunkdb::kChunkIndexFileName;
        std::ifstream input(path, std::ios::binary);
        assert(input);
        assert(manifest.chunk_schema);
        const chunkdb::Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
        unsigned entries = 0;
        const auto header = chunkdb::ReadIndexInventory(input, std::filesystem::file_size(path),
            geometry, manifest.store_id, [&](const auto&) { ++entries; });
        assert(header.table_id == manifest.store_id && header.dims == geometry.dims() &&
            header.generation == 1U && header.count == 0U && entries == 0U &&
            header.retained_deletion_floor == 0U && !header.compaction_pending &&
            header.compaction_through == 0U);
    };

    {
        const auto data_dir = TempDataDir("manifest-crash-before-publish");
        run_child(data_dir, "CHUNKDB_FAILPOINT_CRASH_MANIFEST_BEFORE_PUBLISH_ONCE");
        // The creation decision, the empty inventory, the INACTIVE owner root
        // and the unpublished manifest are present; none owns a populated
        // chunk or retained deletion decision.
        auto entries = names(data_dir);
        std::erase(entries, std::string(".chunkdb.lock"));
        assert(entries.size() == 4U);
        assert(std::erase(entries, std::string(chunkdb::kChunkIndexFileName)) == 1U);
        assert(std::erase(entries, std::string(chunkdb::kCommitOwnerBootstrapName)) == 1U);
        assert(std::erase(entries, std::string("chunkdb.groups.owner")) == 1U);
        assert(entries[0].rfind("table.manifest.tmp.", 0) == 0);
        const auto decision = chunkdb::CommitOwnerBootstrap::ReadPending(data_dir);
        assert(decision && chunkdb::LoadFile(data_dir / entries[0]) == decision->manifest);
        const auto unpublished = chunkdb::ParseStoreManifest(decision->manifest);
        assert(unpublished.geometry.block_bits == 9U);
        empty_inventory(data_dir, unpublished);

        // The decision fixed the geometry and identities: another geometry
        // refuses and leaves every byte in place.
        const auto files = [&] {
            std::vector<std::pair<std::string, std::vector<std::uint8_t>>> bytes;
            for (const auto& name : names(data_dir))
                if (name != ".chunkdb.lock") bytes.emplace_back(name, chunkdb::LoadFile(data_dir / name));
            std::sort(bytes.begin(), bytes.end());
            return bytes;
        };
        const auto before = files();
        auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
        config.geometry.block_bits = 11;
        bool refused = false;
        try {
            chunkdb::ChunkStore store(config);
        } catch (const std::exception&) {
            refused = true;
        }
        assert(refused && files() == before);

        // Restart completes the recorded decision.
        config.geometry_fields = 0;
        {
            chunkdb::ChunkStore store(config);
            assert(store.store_id() == unpublished.store_id);
            assert(chunkdb::LoadFile(chunkdb::StoreManifestPath(data_dir)) == decision->manifest);
            empty_inventory(data_dir, *chunkdb::ReadStoreManifest(data_dir));
            store.SetBlockBits(0, 0, "101010101");
        }
        assert(!chunkdb::CommitOwnerBootstrap::ReadPending(data_dir));
        for (const auto& name : names(data_dir)) {
            assert(name.rfind("table.manifest.tmp.", 0) != 0);
        }
        {
            chunkdb::ChunkStore reopened(config);
            assert(reopened.geometry().config().block_bits == 9U);
            assert(reopened.GetBlockBits(0, 0) == "101010101");
        }
        RemoveAllWithRetry(data_dir);
    }

    {
        const auto data_dir = TempDataDir("manifest-crash-after-publish");
        run_child(data_dir, "CHUNKDB_FAILPOINT_CRASH_MANIFEST_AFTER_PUBLISH_ONCE");
        // The published manifest and checked empty inventory share identity;
        // the creation decision and its INACTIVE owner root remain.
        auto entries = names(data_dir);
        std::erase(entries, std::string(".chunkdb.lock"));
        assert(entries.size() == 4U);
        assert(std::erase(entries, std::string(chunkdb::kChunkIndexFileName)) == 1U);
        assert(std::erase(entries, std::string(chunkdb::kCommitOwnerBootstrapName)) == 1U);
        assert(std::erase(entries, std::string("chunkdb.groups.owner")) == 1U);
        assert(entries[0] == "table.manifest");
        const auto manifest_bytes = chunkdb::LoadFile(data_dir / "table.manifest");
        const auto index_bytes = chunkdb::LoadFile(data_dir / chunkdb::kChunkIndexFileName);
        empty_inventory(data_dir, chunkdb::ParseStoreManifest(manifest_bytes));

        auto config = BuildConfig(data_dir, chunkdb::DurabilityMode::kFsyncWal);
        config.geometry.block_bits = 11;
        bool refused = false;
        try {
            chunkdb::ChunkStore store(config);
        } catch (const std::exception& e) {
            refused = std::string(e.what()).find("block_bits 11 (stored 9)") != std::string::npos;
        }
        assert(refused);
        assert(chunkdb::LoadFile(data_dir / "table.manifest") == manifest_bytes);
        assert(chunkdb::LoadFile(data_dir / chunkdb::kChunkIndexFileName) == index_bytes);

        config.geometry_fields = 0;
        {
            chunkdb::ChunkStore store(config);
            assert(store.geometry().config().block_bits == 9U);
            store.SetBlockBits(0, 0, "101010101");
        }
        assert(!chunkdb::CommitOwnerBootstrap::ReadPending(data_dir));
        assert(chunkdb::LoadFile(data_dir / "table.manifest") == manifest_bytes);
        {
            chunkdb::ChunkStore reopened(config);
            assert(reopened.GetBlockBits(0, 0) == "101010101");
        }
        RemoveAllWithRetry(data_dir);
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 5 && std::string(argv[1]) == "--conditional-crash-child") {
        return RunConditionalCrashChild(argv[2], argv[3], argv[4]);
    }
    if (argc == 3 && std::string(argv[1]) == "--conditional-recovery-crash-child") {
        return RunConditionalRecoveryCrashChild(argv[2]);
    }
    if (argc == 3 && std::string(argv[1]) == "--post-recovery-write-crash-child") {
        return RunPostRecoveryWriteCrashChild(argv[2]);
    }
    if (argc == 3 && std::string(argv[1]) == "--checkpoint-temp-sync-crash-child") {
        RunCheckpointTempSyncCrashChild(argv[2]);
    }
    if (argc == 3 && std::string(argv[1]) == "--wal-create-crash-child") {
        return RunWalCreateCrashChild(argv[2]);
    }
    if (argc == 3 && std::string(argv[1]) == "--relaxed-background-checkpoint-crash-child") {
        RunRelaxedCheckpointCrashChild(argv[2]);
    }
    if (argc == 4 && std::string(argv[1]) == "--manifest-crash-child") {
        return RunManifestCrashChild(argv[2], argv[3]);
    }
    if (argc == 2 && std::string(argv[1]) == "--manifest-boundaries-only") {
        TestManifestCrashBoundaries(argv[0]);
        return 0;
    }
    TestCrashPointAfterTempFlushBeforeRename();
    TestCrashPointAfterRenameBeforeDirSync();
    TestAcknowledgedWritesSurviveRepeatedCheckpointSyncFailures();
    TestConditionalRollbackSurvivesLossOfWalUnlink();
    TestCheckpointFirstCreateAfterDirectoryCreateBeforeParentSync();
    TestCheckpointAfterFailedDirectoryPreparationSyncsParent();
    TestWalFirstCreateAfterFileSyncBeforeDirSync();
    TestWalReuseAfterCreateCrash(argv[0]);
    TestWalFirstCreateAfterDirectoryCreateBeforeParentSync();
    TestWalAfterFailedDirectoryPreparationSyncsParent();
    TestOrphanTempArtifactCleanup();
    TestCheckpointTempSyncFailureKeepsAcknowledgedWrite(argv[0]);
    TestCrashDuringRelaxedBackgroundCheckpoint(argv[0]);
    TestRejectedWriteAfterWalSyncFailureDoesNotResurrect();
    TestVersionClockDirectorySyncFailureFencesStore();
    TestRelaxedGroupCommitFlushFailureRollsBackOnlyRejectedWrite();
    TestOrdinaryWriteCheckpointFailureAfterImageReplaceIsCommitted();
    TestOrdinaryWriteGenerationPublishFailureIsCommitted();
    TestTornWalTailIgnored();
    TestWindowsDirectorySyncCapabilityUnavailableFailsClosed();
    TestConditionalIntentCrashBoundaries(argv[0]);
    TestConditionalRecoverySyncsPreviouslyUnlinkedWal(argv[0]);
    TestManifestCrashBoundaries(argv[0]);
    return 0;
}
