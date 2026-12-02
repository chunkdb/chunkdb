#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <latch>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "chunkdb/file_layout.hpp"
#include "txn_test_utils.hpp"
#include "../src/checkpoint.hpp"
#include "../src/process_lock.hpp"
#include "../src/shared_durability_log.hpp"
#include "../src/store_manifest.hpp"

namespace {
using namespace chunkdb;

constexpr std::string_view kBefore = "10000000";
constexpr std::string_view kAfter = "01000000";
constexpr std::string_view kAbsent = "00000000";
constexpr const char* kAfterSync = "CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_AFTER_SYNC_ONCE";
constexpr const char* kTornRecord = "CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_TORN_RECORD_ONCE";
constexpr const char* kSyncFailure = "CHUNKDB_FAILPOINT_SHARED_LOG_SYNC_FAIL_ONCE";

StoreConfig Config(const std::filesystem::path& path, DurabilityMode mode = DurabilityMode::kFsyncWal) {
    auto config = txn_test::Config(path, mode, 8U);
    config.checkpoint_update_interval = 10'000U;
    config.checkpoint_wal_bytes = 10'000'000U;
    config.background_maintenance = false;
    return config;
}

std::filesystem::path Segment(const StoreConfig& config) {
    return config.data_dir / kSharedDurabilityDirectory / kSharedDurabilitySegment;
}

std::filesystem::path Wal(const StoreConfig& config, std::int64_t block_x) {
    const Geometry geometry(config.geometry);
    return ChunkWalPath(config.data_dir, geometry, geometry.BlockToChunk(block_x, 0));
}

void PrepareMarkedStore(const StoreConfig& config) {
    {
        ChunkStore store(config);
        assert((store.features().incompat & kFeatureSharedDurabilityLog) == 0U);
    }
    const ProcessLock owner(config.data_dir);
    auto manifest = *ReadStoreManifest(config.data_dir);
    InitializeSharedDurabilityLog(config.data_dir, manifest.store_id, manifest.geometry.dims);
    manifest.features.incompat |= kFeatureSharedDurabilityLog;
    AtomicWrite(StoreManifestPath(config.data_dir), SerializeStoreManifest(manifest), true, true);
}

template <typename Function>
void Refuses(const Function& run, std::string_view reason) {
    try {
        run();
    } catch (const std::runtime_error& error) {
        assert(std::string_view(error.what()).find(reason) != std::string_view::npos);
        return;
    }
    assert(false);
}

struct FirstGroupGate final : SharedDurabilityLogTestHook {
    explicit FirstGroupGate(std::ptrdiff_t writers) : queued(writers) {}
    void Queued() noexcept override { queued.count_down(); }
    void BeforeSync() noexcept override {
        if (syncs.fetch_add(1U, std::memory_order_relaxed) != 0U) return;
        syncing.count_down();
        release.wait();
    }
    std::latch queued;
    std::latch syncing{1}, release{1};
    std::atomic<unsigned> syncs{0U};
};

void TestConcurrentWriters() {
    test::ScopedTempDir dir("chunkdb-shared-log-concurrent");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        constexpr std::int64_t writers = 6;
        FirstGroupGate gate(static_cast<std::ptrdiff_t>(writers));
        SetSharedDurabilityLogTestHook(&gate);
        std::atomic<unsigned> replies{0U};
        const auto write = [&](std::int64_t index) {
            store.SetBlockBits(index * 4, 0, kBefore);
            replies.fetch_add(1U, std::memory_order_relaxed);
        };
        auto first = std::async(std::launch::async, write, 0);
        gate.syncing.wait();
        std::vector<std::future<void>> followers;
        for (std::int64_t i = 1; i < writers; ++i)
            followers.push_back(std::async(std::launch::async, write, i));
        gate.queued.wait();
        assert(replies.load(std::memory_order_relaxed) == 0U);
        assert(store.RuntimeStats().wal_batch_syncs == 0U);
        gate.release.count_down();
        first.get();
        for (auto& follower : followers) follower.get();
        SetSharedDurabilityLogTestHook(nullptr);
        const auto stats = store.RuntimeStats();
        assert(gate.syncs.load(std::memory_order_relaxed) == 2U);
        assert(stats.wal_batch_syncs == 2U);
        assert(stats.wal_batch_synced_updates == static_cast<std::uint64_t>(writers));
        assert(stats.wal_batch_flushes == static_cast<std::uint64_t>(writers));
        store.SetBlockBits(0, 0, kBefore);
        assert(store.RuntimeStats().wal_batch_syncs == 2U);
    }
    ChunkStore recovered(config);
    for (std::int64_t i = 0; i < 6; ++i) assert(recovered.GetBlockBits(i * 4, 0) == kBefore);
}

void TestSingleWriterAndBarrier() {
    test::ScopedTempDir dir("chunkdb-shared-log-single");
    const auto config = Config(dir.path(), DurabilityMode::kFsyncCheckpoint);
    PrepareMarkedStore(config);
    ChunkStore store(config);
    auto state = store.ReadChunkState(0, 0);
    state.payload[0] = 1U;
    state.presence_bitmap[0] = 1U;
    const auto wal = Wal(config, 0);
    const auto segment = Segment(config);
    std::atomic<unsigned> log_syncs{0U}, wal_syncs{0U};
    SetFileSyncObserverForTests([&](const auto& path) {
        if (path.filename() == segment.filename()) log_syncs.fetch_add(1U, std::memory_order_relaxed);
        if (path.filename() == wal.filename()) wal_syncs.fetch_add(1U, std::memory_order_relaxed);
    });
    (void)store.WriteChunkState(0, 0, std::move(state), std::nullopt);
    assert(store.GetBlockBits(0, 0) == kBefore);
    assert(log_syncs.load(std::memory_order_relaxed) == 1U);
    assert(wal_syncs.load(std::memory_order_relaxed) == 0U);
    assert(store.RuntimeStats().wal_batch_synced_updates == 1U);
    store.WalBarrier();
    SetFileSyncObserverForTests({});
    assert(wal_syncs.load(std::memory_order_relaxed) == 1U);
}

void TestLogSyncFailure() {
    test::ScopedTempDir dir("chunkdb-shared-log-failure");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
        const auto committed_bytes = std::filesystem::file_size(Segment(config));
        {
            txn_test::ScopedEnv fault(kSyncFailure, "1");
            Refuses([&] { store.SetBlockBits(4, 0, kAfter); }, "sync");
        }
        assert(std::filesystem::file_size(Segment(config)) == committed_bytes);
        assert(!std::filesystem::exists(Wal(config, 4)));
        Refuses([&] { store.SetBlockBits(8, 0, kAfter); }, "fail-closed");
        Refuses([&] { store.WalBarrier(); }, "fail-closed");
    }
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kBefore);
    assert(recovered.GetBlockBits(4, 0) == kAbsent);
    assert(recovered.GetBlockBits(8, 0) == kAbsent);
}

void TestCheckpointCoverage() {
    test::ScopedTempDir dir("chunkdb-shared-log-checkpoint");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
        store.CheckpointForTests(0, 0);
        assert(!std::filesystem::exists(Wal(config, 0)));
        store.SetBlockBits(0, 0, kAfter);
    }
    // Recovery must skip the older frame whose WAL had the same offsets.
    assert(std::filesystem::remove(Wal(config, 0)));
    {
        ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == kAfter);
    }
    ChunkStore reopened(config);
    assert(reopened.GetBlockBits(0, 0) == kAfter);
}

void TestAdmission() {
    test::ScopedTempDir dir("chunkdb-shared-log-admission");
    auto config = Config(dir.path());
    PrepareMarkedStore(config);
    config.access_mode = AccessMode::kReadOnly;
    Refuses([&] { ChunkStore store(config); }, "incompat=0x10000");
    config.access_mode = AccessMode::kReadWrite;
    config.durability_mode = DurabilityMode::kRelaxed;
    Refuses([&] { ChunkStore store(config); }, "incompat=0x10000");
    config.durability_mode = DurabilityMode::kFsyncWal;
    config.allow_multiple_processes = true;
    Refuses([&] { ChunkStore store(config); }, "incompat=0x10000");
    config.allow_multiple_processes = false;
    assert(std::filesystem::remove(Segment(config)));
    Refuses([&] { ChunkStore store(config); }, "missing or non-plain path");
}

int CrashChild(const std::filesystem::path& table, std::string_view scenario) {
    ChunkStore store(Config(table));
    store.SetBlockBits(0, 0, kBefore);
    store.SetBlockBits(1, 0, kAfter);
    txn_test::ScopedEnv armed(scenario == "torn" ? kTornRecord : kAfterSync, "1");
    if (scenario == "coverage") store.CheckpointForTests(0, 0);
    else store.SetBlockBits(4, 0, kBefore);
    return 3;
}

int RunCrashChild(const std::string& executable, const std::filesystem::path& table, std::string_view scenario) {
    std::string command = "\"" + executable + "\" --child \"" + table.string() + "\" ";
    command += scenario;
#ifdef _WIN32
    return std::system(("\"" + command + "\"").c_str());
#else
    const auto result = std::system(command.c_str());
    return result != -1 && WIFEXITED(result) ? WEXITSTATUS(result) : -1;
#endif
}

void TestCrash(const std::string& executable, std::string_view scenario) {
    test::ScopedTempDir dir("chunkdb-shared-log-crash");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    assert(RunCrashChild(executable, config.data_dir, scenario) == 86);
    const auto segment_size = std::filesystem::file_size(Segment(config));
    if (scenario != "coverage") {
        // Model loss of writes to the unsynced native WAL. The child has
        // really crashed, so shutdown did not certify any native WAL.
        const auto first_wal = Wal(config, 0);
        if (scenario == "synced") {
            // Lose the first frame's data pages while the later native
            // frame survives. Keep the native header and both offsets.
            const auto log = LoadFile(Segment(config));
            const auto length = ReadLe32(log, 40U + 36U);
            const std::vector<char> zeros(length);
            std::fstream output(first_wal, std::ios::in | std::ios::out | std::ios::binary);
            output.seekp(static_cast<std::streamoff>(ChunkWalHeaderBytes(config.geometry.dims)));
            output.write(zeros.data(), static_cast<std::streamsize>(zeros.size()));
            output.close();
            assert(output.good());
        } else {
            std::filesystem::resize_file(first_wal, std::filesystem::file_size(first_wal) - 3U);
        }
        assert(std::filesystem::remove(Wal(config, 4)));
    }
    const auto third_value = scenario == "synced" ? kBefore : kAbsent;
    {
        ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == kBefore);
        assert(recovered.GetBlockBits(1, 0) == kAfter);
        assert(recovered.GetBlockBits(4, 0) == third_value);
        if (scenario == "torn") assert(std::filesystem::file_size(Segment(config)) < segment_size);
        else assert(std::filesystem::file_size(Segment(config)) == segment_size);
        if (scenario == "coverage") assert(std::filesystem::exists(Wal(config, 0)));
    }
    const auto recovered_size = std::filesystem::file_size(Wal(config, 0));
    ChunkStore reopened(config);
    assert(reopened.GetBlockBits(1, 0) == kAfter);
    assert(reopened.GetBlockBits(4, 0) == third_value);
    assert(std::filesystem::file_size(Wal(config, 0)) == recovered_size);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--child") return CrashChild(argv[2], argv[3]);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        for (const auto scenario : {"synced", "torn", "coverage"}) TestCrash(argv[0], scenario);
    } else {
        TestConcurrentWriters();
        TestSingleWriterAndBarrier();
        TestLogSyncFailure();
        TestCheckpointCoverage();
        TestAdmission();
    }
}
