#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <latch>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#ifndef _WIN32
#include <sys/wait.h>
#else
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

#include "chunkdb/file_layout.hpp"
#include "txn_test_utils.hpp"
#include "../src/checkpoint.hpp"
#include "../src/process_lock.hpp"
#include "../src/shared_durability_log.hpp"
#include "../src/store_manifest.hpp"
#include "../src/verify.hpp"

namespace {
using namespace chunkdb;

constexpr std::string_view kBefore = "10000000";
constexpr std::string_view kAfter = "01000000";
constexpr std::string_view kAbsent = "00000000";
constexpr const char* kAfterSync = "CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_AFTER_SYNC_ONCE";
constexpr const char* kTornRecord = "CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_TORN_RECORD_ONCE";
constexpr const char* kSyncFailure = "CHUNKDB_FAILPOINT_SHARED_LOG_SYNC_FAIL_ONCE";
constexpr const char* kNativeBeforeSync = "CHUNKDB_FAILPOINT_CRASH_WAL_BATCH_BEFORE_SYNC_ONCE";
constexpr const char* kRepairRange = "CHUNKDB_FAILPOINT_CRASH_SHARED_REDO_RANGE_ONCE";
constexpr std::uint64_t kSegmentHeader = 40U;
constexpr std::uint64_t kGroupHeader = 24U;
constexpr std::uint64_t kGroupFooter = 20U;
constexpr std::uint64_t kRecordHeader = 44U;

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
        if (syncs.fetch_add(1U, std::memory_order_relaxed) == 0U) {
            syncing.count_down();
            release.wait();
        } else if (crash_second_group) {
            acknowledged.wait();
            ExitAbruptly(86);
        }
    }
    std::latch queued;
    std::latch syncing{1}, release{1};
    std::latch acknowledged{1};
    std::atomic<unsigned> syncs{0U};
    bool crash_second_group = false;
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
            bool fenced = false;
            try { store.SetBlockBits(4, 0, kAfter); }
            catch (const SyncFailedError& error) { fenced = error.fenced_table(); }
            assert(fenced);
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

void TestForegroundEviction() {
    test::ScopedTempDir dir("chunkdb-shared-log-eviction");
    auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
    }
    const auto wal = Wal(config, 0);
    const auto segment_size = std::filesystem::file_size(Segment(config));
    config.max_loaded_chunks = 1U;
    config.checkpoint_wal_bytes = 1U;
    ChunkStore store(config);
    assert(store.GetBlockBits(0, 0) == kBefore);
    assert(store.IsChunkLoadedForTests(0, 0));
    assert(store.GetBlockBits(4, 0) == kAbsent);
    assert(!store.IsChunkLoadedForTests(0, 0));
    assert(std::filesystem::exists(wal));
    assert(std::filesystem::file_size(Segment(config)) == segment_size);
    assert(store.RuntimeStats().checkpoints == 0U);
}

int CrashChild(const std::filesystem::path& table, std::string_view scenario) {
    if (scenario == "repair-range") {
        txn_test::ScopedEnv armed(kRepairRange, "1");
        ChunkStore store(Config(table));
        return 3;
    }
    ChunkStore store(Config(table));
    if (scenario == "orphan") {
        txn_test::ScopedEnv armed(kNativeBeforeSync, "1");
        store.SetBlockBits(0, 0, kBefore);
        return 3;
    }
    if (scenario == "acknowledged") {
        assert(store.GetBlockBits(0, 0) == kAbsent);
        store.SetBlockBits(1, 0, kAfter);
        ExitAbruptly(86);
    }
    if (scenario == "conditional-tail") {
        store.SetBlockBits(0, 0, kBefore);
        auto state = store.ReadChunkState(0, 0);
        const auto expected = state.version;
        state.payload[0] = 2U;
        txn_test::ScopedEnv armed(kNativeBeforeSync, "1");
        (void)store.WriteChunkState(0, 0, std::move(state), expected);
        return 3;
    }
    if (scenario == "next-group") {
        FirstGroupGate gate(3);
        gate.crash_second_group = true;
        SetSharedDurabilityLogTestHook(&gate);
        auto first = std::async(std::launch::async, [&] {
            store.SetBlockBits(0, 0, kBefore);
            gate.acknowledged.count_down();
        });
        gate.syncing.wait();
        auto second = std::async(std::launch::async, [&] { store.SetBlockBits(4, 0, kAfter); });
        auto third = std::async(std::launch::async, [&] { store.SetBlockBits(8, 0, kAfter); });
        gate.queued.wait();
        gate.release.count_down();
        first.get();
        second.get();
        third.get();
        SetSharedDurabilityLogTestHook(nullptr);
        return 3;
    }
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

void ZeroBytes(const std::filesystem::path& path, std::uint64_t at, std::size_t count) {
    const std::vector<char> zeros(count);
    std::fstream output(path, std::ios::in | std::ios::out | std::ios::binary);
    output.seekp(static_cast<std::streamoff>(at));
    output.write(zeros.data(), static_cast<std::streamsize>(zeros.size()));
    output.close();
    assert(output.good());
}

std::uint64_t NextGroup(const std::vector<std::uint8_t>& log, std::uint64_t at) {
    return at + kGroupHeader + ReadLe64(log, static_cast<std::size_t>(at + 12U)) + kGroupFooter;
}

std::uint32_t FirstFrameBytes(const std::vector<std::uint8_t>& log, std::uint64_t group) {
    return ReadLe32(log, static_cast<std::size_t>(group + kGroupHeader + 36U));
}

void TestSurvivingOrphan(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-shared-log-orphan");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    assert(RunCrashChild(executable, dir.path(), "orphan") == 86);
    const auto wal = Wal(config, 0);
    const auto native = LoadFile(wal);
    const auto header = ChunkWalHeaderBytes(config.geometry.dims);
    assert(native.size() > header);
    assert(ReadLe16(native, header + 20U) == kWalFrameSharedDurability);
    assert(std::filesystem::file_size(Segment(config)) == kSegmentHeader);
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors == 0U);
    assert(findings.str().find("shared_durability_wal_repair_pending") != std::string::npos);
    assert(LoadFile(wal) == native);

    // The first restart must discard the intact orphan before acknowledging
    // an append to this same chunk. The child exits before a clean close.
    assert(RunCrashChild(executable, dir.path(), "acknowledged") == 86);
    assert(std::filesystem::remove(wal));
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kAbsent);
    assert(recovered.GetBlockBits(1, 0) == kAfter);
}

void TestPendingNativeRollback(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-shared-log-conditional-tail");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    assert(RunCrashChild(executable, dir.path(), "conditional-tail") == 86);
    const auto wal = Wal(config, 0);
    const auto native = LoadFile(wal);
    const auto log = LoadFile(Segment(config));
    const auto boundary = ChunkWalHeaderBytes(config.geometry.dims) + FirstFrameBytes(log, kSegmentHeader);
    assert(native.size() > boundary);
    // Damage the rejected suffix and leave a later checked native header.
    // Only the existing rollback intent authorizes ignoring this damage.
    ZeroBytes(wal, boundary, native.size() - boundary);
    std::ofstream output(wal, std::ios::app | std::ios::binary);
    output.write(reinterpret_cast<const char*>(native.data() + boundary),
        static_cast<std::streamsize>(native.size() - boundary));
    output.close();
    assert(output.good());
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors == 0U);
    assert(std::filesystem::file_size(wal) > boundary);
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kBefore);
    assert(std::filesystem::file_size(wal) == boundary);
}

void TestFullLengthTornGroup(const std::string& executable, bool tear_header) {
    test::ScopedTempDir dir("chunkdb-shared-log-torn-group");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    assert(RunCrashChild(executable, dir.path(), "next-group") == 86);
    const auto segment = Segment(config);
    const auto log = LoadFile(segment);
    const auto second = NextGroup(log, kSegmentHeader);
    assert(NextGroup(log, second) == log.size());
    const auto first_frame = second + kGroupHeader + kRecordHeader;
    const auto second_record = first_frame + FirstFrameBytes(log, second);
    assert(ReadLe32(log, static_cast<std::size_t>(second_record + 36U)) > 0U);
    if (tear_header) {
        ZeroBytes(segment, second, kGroupHeader);
    } else {
        const auto damage_at = first_frame + kWalFrameFixedHeaderSize;
        std::fstream output(segment, std::ios::in | std::ios::out | std::ios::binary);
        output.seekp(static_cast<std::streamoff>(damage_at));
        output.put(static_cast<char>(log[static_cast<std::size_t>(damage_at)] ^ 1U));
        output.close();
        assert(output.good());
    }
    assert(std::filesystem::file_size(segment) == log.size());
    const auto damaged = LoadFile(segment);
    assert(LoadFile(Wal(config, 4)).size() > ChunkWalHeaderBytes(config.geometry.dims));
    assert(LoadFile(Wal(config, 8)).size() > ChunkWalHeaderBytes(config.geometry.dims));
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors == 0U);
    assert(findings.str().find("shared_durability_group_torn") != std::string::npos);
    assert(LoadFile(segment) == damaged);
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kBefore);
    assert(recovered.GetBlockBits(4, 0) == kAbsent);
    assert(recovered.GetBlockBits(8, 0) == kAbsent);
    assert(std::filesystem::file_size(segment) == second);
}

class ObserveReplacement final : public SharedDurabilityLogTestHook {
  public:
    explicit ObserveReplacement(const std::filesystem::path& link) : link_(link) {}
    void Queued() noexcept override {}
    void BeforeSync() noexcept override {}
    void BeforeWalReplace(const std::filesystem::path&) override {
        ++replacements;
#ifdef _WIN32
        // An exclusive open of the old inode proves recovery closed its
        // own reader before forcing the classic replacement path.
        const auto handle = CreateFileW(link_.c_str(), GENERIC_READ, 0U, nullptr, OPEN_EXISTING,
            FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
        assert(handle != INVALID_HANDLE_VALUE);
        assert(CloseHandle(handle) != 0);
        assert(_putenv_s("CHUNKDB_FAILPOINT_RENAME_INFO_EX_UNSUPPORTED_ONCE", "1") == 0);
#endif
    }
    unsigned replacements = 0U;
  private:
    [[maybe_unused]] const std::filesystem::path& link_;
};

void TestCoalescedRedo(const std::string& executable, bool linked) {
    test::ScopedTempDir dir("chunkdb-shared-log-ranges");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
        store.SetBlockBits(1, 0, kAfter);
        store.SetBlockBits(2, 0, kBefore);
    }
    const auto wal = Wal(config, 0);
    const auto original = LoadFile(wal);
    const auto log = LoadFile(Segment(config));
    const auto first = FirstFrameBytes(log, kSegmentHeader);
    const auto second = FirstFrameBytes(log, NextGroup(log, kSegmentHeader));
    const auto header = ChunkWalHeaderBytes(config.geometry.dims);
    ZeroBytes(wal, header, first + second);
    const auto damaged = LoadFile(wal);
    const auto link = dir.path() / "pinned-wal";
    ObserveReplacement observed(link);
    if (linked) {
        std::filesystem::create_hard_link(wal, link);
        SetSharedDurabilityLogTestHook(&observed);
    } else {
        assert(RunCrashChild(executable, dir.path(), "repair-range") == 86);
        const auto interrupted = LoadFile(wal);
        assert(interrupted.size() == original.size());
        assert(std::equal(interrupted.begin(), interrupted.begin() + header + first, original.begin()));
        assert(std::equal(interrupted.begin() + header + first, interrupted.end(), damaged.begin() + header + first));
    }
    {
        ChunkStore recovered(config);
        SetSharedDurabilityLogTestHook(nullptr);
        assert(recovered.GetBlockBits(0, 0) == kBefore);
        assert(recovered.GetBlockBits(1, 0) == kAfter);
        assert(recovered.GetBlockBits(2, 0) == kBefore);
        assert(LoadFile(wal) == original);
    }
    if (linked) {
        assert(observed.replacements == 1U);
        assert(LoadFile(link) == damaged);
#ifdef _WIN32
        const auto* remaining = std::getenv("CHUNKDB_FAILPOINT_RENAME_INFO_EX_UNSUPPORTED_ONCE");
        assert(remaining == nullptr || remaining[0] == '\0');
#endif
    }
}

void TestOfflineVerifier() {
    test::ScopedTempDir dir("chunkdb-shared-log-verify");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
        store.SetBlockBits(4, 0, kAfter);
    }
    const auto segment = Segment(config);
    const auto wal = Wal(config, 0);
    const auto log = LoadFile(segment);
    std::ostringstream healthy;
    assert(VerifyDataDirectory(dir.path(), healthy).errors == 0U);
    assert(healthy.str().find("shared_durability_wal_repair_pending") == std::string::npos);
    assert(std::filesystem::remove(wal));
    std::ostringstream absent_wal;
    assert(VerifyDataDirectory(dir.path(), absent_wal).errors == 0U);
    assert(absent_wal.str().find("shared_durability_wal_repair_pending") != std::string::npos);
    assert(!std::filesystem::exists(wal) && LoadFile(segment) == log);

    ZeroBytes(segment, kSegmentHeader, kGroupHeader);
    const auto damaged_log = LoadFile(segment);
    std::ostringstream damaged;
    assert(VerifyDataDirectory(dir.path(), damaged).errors != 0U);
    assert(damaged.str().find("shared_durability_log_invalid") != std::string::npos);
    assert(damaged.str().find("precedes a later checked group boundary") != std::string::npos);
    assert(LoadFile(segment) == damaged_log);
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
            ZeroBytes(first_wal, ChunkWalHeaderBytes(config.geometry.dims), FirstFrameBytes(log, kSegmentHeader));
        } else {
            std::filesystem::resize_file(first_wal, std::filesystem::file_size(first_wal) - 3U);
        }
        if (scenario == "synced") assert(std::filesystem::remove(Wal(config, 4)));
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
        TestSurvivingOrphan(argv[0]);
        TestPendingNativeRollback(argv[0]);
        for (const bool tear_header : {false, true}) TestFullLengthTornGroup(argv[0], tear_header);
        for (const bool linked : {false, true}) TestCoalescedRedo(argv[0], linked);
    } else {
        TestConcurrentWriters();
        TestSingleWriterAndBarrier();
        TestLogSyncFailure();
        TestCheckpointCoverage();
        TestAdmission();
        TestForegroundEviction();
        TestOfflineVerifier();
    }
}
