#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <latch>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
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

#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/feed_slots.hpp"
#include "chunkdb/table_catalog.hpp"
#include "conditional_intent_test_utils.hpp"
#include "feed_completion_test_access.hpp"
#include "txn_test_utils.hpp"
#include "../src/backup.hpp"
#include "../src/checkpoint.hpp"
#include "../src/chunk_store_internal.hpp"
#include "../src/feature_activation_records.hpp"
#include "../src/feed_slots.hpp"
#include "../src/maintenance_pool.hpp"
#include "../src/process_lock.hpp"
#include "../src/replication_genesis.hpp"
#include "../src/replication_group.hpp"
#include "../src/shared_durability_log.hpp"
#include "../src/store_manifest.hpp"
#include "../src/verify.hpp"
#include "../src/wal_archive.hpp"

namespace chunkdb {
struct WalArchiveTestAccess {
    static void Stop(TableCatalog& catalog) { catalog.archiver_->Stop(false); }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;

constexpr std::string_view kBefore = "10000000";
constexpr std::string_view kAfter = "01000000";
constexpr std::string_view kAbsent = "00000000";
constexpr const char* kAfterSync = "CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_AFTER_SYNC_ONCE";
constexpr const char* kTornRecord = "CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_TORN_RECORD_ONCE";
constexpr const char* kSyncFailure = "CHUNKDB_FAILPOINT_SHARED_LOG_SYNC_FAIL_ONCE";
constexpr const char* kRollbackSyncFailure = "CHUNKDB_FAILPOINT_SHARED_LOG_ROLLBACK_SYNC_FAIL_ONCE";
constexpr const char* kCrashDuringRollback = "CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_ROLLBACK_BEFORE_SYNC_ONCE";
constexpr const char* kCheckpointFailure = "CHUNKDB_FAILPOINT_CHECKPOINT_BEFORE_IMAGE_REPLACE_ONCE";
constexpr const char* kAfterWalRemoval = "CHUNKDB_FAILPOINT_EMPTY_GC_AFTER_WAL_REMOVE_ONCE";
constexpr const char* kNativeBeforeSync = "CHUNKDB_FAILPOINT_CRASH_WAL_BATCH_BEFORE_SYNC_ONCE";
constexpr const char* kRepairRange = "CHUNKDB_FAILPOINT_CRASH_SHARED_REDO_RANGE_ONCE";
constexpr std::uint64_t kSegmentHeader = 40U;
constexpr std::uint64_t kSmallSegmentTarget = kSegmentHeader + 1U;
constexpr std::uint64_t kPaddedSegmentTarget = 4096U;
constexpr std::uint64_t kGroupHeader = 24U;
constexpr std::uint64_t kGroupFooter = 20U;
constexpr std::uint64_t kRecordHeader = 44U;
constexpr std::string_view kSecondSegment = "segment-0000000000000002";
constexpr std::string_view kThirdSegment = "segment-0000000000000003";
constexpr const char* kCrashAfterActivation = "CHUNKDB_FAILPOINT_CRASH_SHARED_ROTATION_CUT_SYNCED_ONCE";
constexpr const char* kCrashAfterRetirement = "CHUNKDB_FAILPOINT_CRASH_SHARED_RETIREMENT_CUT_SYNCED_ONCE";
constexpr const char* kCrashBeforeSuccessorRename = "CHUNKDB_FAILPOINT_CRASH_SHARED_BEFORE_SUCCESSOR_ONCE";
constexpr const char* kCrashDuringSuccessorPadding = "CHUNKDB_FAILPOINT_CRASH_SHARED_SUCCESSOR_PADDING_ONCE";
constexpr const char* kCrashDuringInitialPadding = "CHUNKDB_FAILPOINT_CRASH_SHARED_INITIAL_PADDING_ONCE";
constexpr const char* kBeforeActivationDecision = "CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_DECISION_ONCE";
constexpr const char* kActivationAcknowledged = "catalog-activation-acknowledged";
constexpr const char* kBeforeFirstActivationManifest = "CHUNKDB_FAILPOINT_FEATURE_TABLE_0_BEFORE_PUBLISH_ONCE";
constexpr const char* kBeforeActivationJournalRemoval = "CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_PENDING_REMOVE_ONCE";

StoreConfig Config(const std::filesystem::path& path, DurabilityMode mode = DurabilityMode::kFsyncWal) {
    auto config = txn_test::Config(path, mode, 8U);
    config.checkpoint_update_interval = 10'000U;
    config.checkpoint_wal_bytes = 10'000'000U;
    config.background_maintenance = false;
    return config;
}

CatalogConfig SharedCatalogConfig(const StoreConfig& config) {
    auto catalog = CatalogConfigFromStoreConfig(config);
    catalog.shared_durability_log_for_new_tables = true;
    return catalog;
}

std::filesystem::path Segment(const StoreConfig& config, std::string_view name = kSharedDurabilitySegment) {
    return config.data_dir / kSharedDurabilityDirectory / name;
}

// What the creation of a replication group does with the tables of its directory.
void ConvertToNativeWal(const std::filesystem::path& root) {
    const ProcessLock writer(root);
    const ProcessLock serving(root, ProcessLock::Mode::kServingManaged);
    ReplicationGenesis::ConvertSharedLogs(root, writer);
}

std::string Genesis(const std::filesystem::path& root) {
    return ReplicationDigestHex(ReplicationGenesis::Digest(root, ReadDataDirManifest(root).value(), false));
}

std::filesystem::path Settled(const StoreConfig& config) {
    return config.data_dir / kSharedDurabilityDirectory / kSharedDurabilitySettled;
}

bool LegacySegmentHeaderMatches(const StoreConfig& config, std::string_view name, std::uint64_t number) {
    // The pre-padding reader compares every byte against its generated v2 header.
    const auto manifest = ReadStoreManifest(config.data_dir);
    assert(manifest);
    std::vector<std::uint8_t> expected{'C', 'K', 'D', 'L'};
    WriteLe16(expected, 2U);
    expected.push_back(manifest->geometry.dims);
    expected.push_back(0U);
    expected.insert(expected.end(), manifest->store_id.begin(), manifest->store_id.end());
    WriteLe64(expected, number);
    WriteLe32(expected, 0U);
    WriteLe32(expected, Crc32(expected.data(), expected.size()));
    const auto segment = LoadFile(Segment(config, name));
    return segment.size() >= expected.size() && std::equal(expected.begin(), expected.end(), segment.begin());
}

std::filesystem::path Wal(const StoreConfig& config, std::int64_t block_x) {
    const Geometry geometry(config.geometry);
    return ChunkWalPath(config.data_dir, geometry, geometry.BlockToChunk(block_x, 0));
}

void PrepareMarkedStore(const StoreConfig& config, bool preallocate = false) {
    {
        ChunkStore store(config);
        assert((store.features().incompat & kFeatureSharedDurabilityLog) == 0U);
    }
    const ProcessLock owner(config.data_dir);
    auto manifest = *ReadStoreManifest(config.data_dir);
    InitializeSharedDurabilityLog(config.data_dir, manifest.store_id, manifest.geometry.dims, preallocate);
    if (preallocate)
        InitializeSharedDurabilityLog(config.data_dir, manifest.store_id, manifest.geometry.dims, preallocate);
    manifest.features.incompat |= kFeatureSharedDurabilityLog;
    AtomicWrite(StoreManifestPath(config.data_dir), SerializeStoreManifest(manifest), true, true);
}

template <typename Function>
void Refuses(const Function& run, std::string_view reason) {
    try {
        run();
    } catch (const std::exception& error) {
        const bool matched = std::string_view(error.what()).find(reason) != std::string_view::npos;
        if (!matched) std::fprintf(stderr, "expected refusal %.*s, got %s\n",
            static_cast<int>(reason.size()), reason.data(), error.what());
        assert(matched);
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
    auto config = Config(dir.path());
    config.measure_wal_durability = true;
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
        assert(stats.wal_durability_timing);
        assert(stats.wal_durability_timing->sync_calls == 2U);
        assert(stats.wal_durability_timing->shared_groups == 2U);
        assert(stats.wal_durability_timing->shared_writes == static_cast<std::uint64_t>(writers));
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

void TestFailedCheckpointUnlinkSync() {
    test::ScopedTempDir dir("chunkdb-shared-log-unlink-failure");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
        txn_test::ScopedEnv failure(kAfterWalRemoval, "1");
        Refuses([&] { store.CheckpointForTests(0, 0); }, "after WAL removal");
        assert(!std::filesystem::exists(Wal(config, 0)));
        Refuses([&] { store.SetBlockBits(0, 0, kAfter); }, "fail-closed");
    }
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kBefore);
    recovered.SetBlockBits(0, 0, kAfter);
}

void TestActivateAfterCheckpointUnlink() {
    test::ScopedTempDir dir("chunkdb-shared-log-activate-after-unlink");
    const auto config = Config(dir.path());
    auto options = CatalogConfigFromStoreConfig(config);
    options.shared_durability_log_for_new_tables = false;
    TableCatalog catalog(options);
    const auto table = catalog.Create("world", config.geometry, catalog.default_options());
    std::filesystem::path wal;
    {
        const auto lease = table->Acquire();
        auto& store = lease->store();
        wal = ChunkWalPath(store.data_dir(), store.geometry(), {0, 0});
        store.SetBlockBits(0, 0, kBefore);
        txn_test::ScopedEnv failure(kAfterWalRemoval, "1");
        Refuses([&] { store.CheckpointForTests(0, 0); }, "after WAL removal");
        assert(!std::filesystem::exists(wal));
    }
    // Activation reuses the open store and its directory cache.
    std::atomic<bool> synced{false};
    SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == wal.parent_path() && !std::filesystem::exists(wal)) synced = true;
    });
    assert(catalog.EnableFeature("shared_durability_log"));
    table->Acquire()->store().SetBlockBits(0, 0, kAfter);
    SetDirectorySyncObserverForTests({});
    assert(synced);
}

struct QueuedGroupGate final : SharedDurabilityLogTestHook {
    void Queued() noexcept override {
        // Submit serializes these callbacks under the queue lock.
        if (++queued == 3U) current_queued.count_down();
        if (queued == 5U) next_queued.count_down();
    }
    void BeforeSync() noexcept override {
        if (++syncs == 1U) {
            first_sync.count_down();
            release_first.wait();
        } else if (syncs == 2U) {
            second_sync.count_down();
            release_second.wait();
        } else {
            assert(syncs == 3U && expect_third);
            third_sync.count_down();
            release_third.wait();
        }
    }
    bool expect_third = false;
    unsigned queued = 0U, syncs = 0U;
    std::latch current_queued{1}, next_queued{1}, first_sync{1}, release_first{1};
    std::latch second_sync{1}, release_second{1}, third_sync{1}, release_third{1};
};

enum class GroupOutcome { kSuccess, kSyncFailure, kRollbackFailure };

void TestQueuedGroups(GroupOutcome outcome) {
    test::ScopedTempDir dir("chunkdb-shared-log-queued");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        QueuedGroupGate gate;
        gate.expect_third = outcome == GroupOutcome::kSuccess;
        SetSharedDurabilityLogTestHook(&gate);
        enum class Result { kAcknowledged, kDefiniteFailure, kUnknown };
        const auto write = [&](std::int64_t block) {
            try {
                store.SetBlockBits(block, 0, block == 0 ? kBefore : kAfter);
                return Result::kAcknowledged;
            } catch (const WriteOutcomeUnknownError& error) {
                assert(error.stage() == "wal_append_repair");
                return Result::kUnknown;
            } catch (const SyncFailedError& error) {
                assert(error.fenced_table());
                return Result::kDefiniteFailure;
            }
        };
        auto first = std::async(std::launch::async, write, 0);
        gate.first_sync.wait();
        auto current_a = std::async(std::launch::async, write, 4);
        auto current_b = std::async(std::launch::async, write, 8);
        gate.current_queued.wait();
        gate.release_first.count_down();
        assert(first.get() == Result::kAcknowledged);
        gate.second_sync.wait();
        auto next_a = std::async(std::launch::async, write, 12);
        auto next_b = std::async(std::launch::async, write, 16);
        gate.next_queued.wait();
        if (outcome == GroupOutcome::kSuccess) {
            // The third group reuses the first wait queue. Its leader and
            // follower must still wait for their own sync to finish.
            gate.release_second.count_down();
            gate.third_sync.wait();
            assert(current_a.get() == Result::kAcknowledged);
            assert(current_b.get() == Result::kAcknowledged);
            assert(next_a.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
            assert(next_b.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
            gate.release_third.count_down();
            assert(next_a.get() == Result::kAcknowledged);
            assert(next_b.get() == Result::kAcknowledged);
        } else {
            const bool rollback_failure = outcome == GroupOutcome::kRollbackFailure;
            txn_test::ScopedEnv sync_fault(kSyncFailure, "1");
            txn_test::ScopedEnv rollback_fault(kRollbackSyncFailure, rollback_failure ? "1" : "");
            gate.release_second.count_down();
            const auto current_result = rollback_failure ? Result::kUnknown : Result::kDefiniteFailure;
            assert(current_a.get() == current_result);
            assert(current_b.get() == current_result);
            assert(next_a.get() == Result::kDefiniteFailure);
            assert(next_b.get() == Result::kDefiniteFailure);
        }
        SetSharedDurabilityLogTestHook(nullptr);
        if (outcome == GroupOutcome::kSuccess) {
            assert(store.RuntimeStats().wal_batch_synced_updates == 5U);
            assert(store.RuntimeStats().wal_batch_syncs == 3U);
        } else {
            assert(store.RuntimeStats().wal_batch_synced_updates == 1U);
            assert(store.RuntimeStats().wal_batch_syncs == 1U);
            Refuses([&] { store.SetBlockBits(20, 0, kAfter); }, "fail-closed");
            Refuses([&] { store.WalBarrier(); }, "fail-closed");
            for (const auto block : {4, 8, 12, 16}) assert(!std::filesystem::exists(Wal(config, block)));
        }
    }
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kBefore);
    for (const auto block : {4, 8, 12, 16})
        assert(recovered.GetBlockBits(block, 0) == (outcome == GroupOutcome::kSuccess ? kAfter : kAbsent));
    assert(recovered.GetBlockBits(20, 0) == kAbsent);
}

void TestAdmission() {
    test::ScopedTempDir dir("chunkdb-shared-log-admission");
    auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore writer(config);
        writer.SetBlockBits(0, 0, kBefore);
    }
    config.access_mode = AccessMode::kReadOnly;
    {
        ChunkStore reader(config);
        assert(reader.GetBlockBits(0, 0) == kBefore);
    }
    config.access_mode = AccessMode::kReadWrite;
    config.durability_mode = DurabilityMode::kRelaxed;
    Refuses([&] { ChunkStore store(config); }, "incompat=0x10000");
    config.durability_mode = DurabilityMode::kFsyncWal;
    config.allow_multiple_processes = true;
    Refuses([&] { ChunkStore store(config); }, "incompat=0x10000");
    config.allow_multiple_processes = false;
    config.wal_archive = true;
    {
        ChunkStore archived(config);
        assert(archived.GetBlockBits(0, 0) == kBefore);
    }
    config.wal_archive = false;
    config.acquire_process_lock = false;
    Refuses([&] { ChunkStore store(config); }, "incompat=0x10000");
    config.acquire_process_lock = true;
    assert(std::filesystem::remove(Segment(config)));
    config.access_mode = AccessMode::kReadOnly;
    Refuses([&] { ChunkStore store(config); }, "missing or non-plain path");
    config.access_mode = AccessMode::kReadWrite;
    Refuses([&] { ChunkStore store(config); }, "missing or non-plain path");
    // Writer startup publishes its recovery generation before opening the log.
    config.access_mode = AccessMode::kReadOnly;
    Refuses([&] { ChunkStore store(config); }, "last writer stopped without closing it");
}

void TestCatalogBackupAndRestore() {
    test::ScopedTempDir dir("chunkdb-shared-log-catalog");
    const auto root = std::filesystem::canonical(dir.path());
    const auto source = root / "source";
    const auto backup = root / "backup";
    const auto target = root / "restored";
    auto config = SharedCatalogConfig(Config(source));
    StoreId epoch{};
    {
        TableCatalog writer(config);
        const auto table = writer.Create("world", Config(source).geometry, config.default_options);
        epoch = table->store_id();
        const auto store = table->Acquire();
        assert((store->store().features().incompat & kFeatureSharedDurabilityLog) != 0U);
        auto read_config = config;
        read_config.access_mode = AccessMode::kReadOnly;
        TableCatalog reader(read_config);
        assert(reader.Require("world")->Acquire()->store().GetBlockBits(0, 0) == kAbsent);
        store->store().SetBlockBits(0, 0, kBefore);
        assert(reader.Require("world")->Acquire()->store().GetBlockBits(0, 0) == kBefore);
        const auto unsynced = store->store().UnsyncedTrackedCountForTests();
        assert(unsynced > 0U);
        const auto saved = writer.BackupTo(backup, {});
        assert(saved.tables.size() == 1U && saved.tables.front().epoch == epoch);
        assert(store->store().UnsyncedTrackedCountForTests() == unsynced);
        store->store().SetBlockBits(0, 0, kAfter);
    }
    std::ostringstream findings;
    for (const auto& path : {source, backup}) assert(VerifyDataDirectory(path, findings).errors == 0U);
    {
        auto multi = config;
        multi.data_dir = root / "multi";
        multi.allow_multiple_processes = true;
        TableCatalog catalog(multi);
        const char* publish_fault = "CHUNKDB_FAILPOINT_RESTORE_TABLE_PUBLISH_FAIL_ONCE";
        txn_test::ScopedEnv fault(publish_fault, "1");
        Refuses([&] { (void)catalog.RestoreTable({.backup = backup, .table = "world", .name = "copy"}); },
            "shared_durability_log restore requires a single-process catalog");
        assert(std::getenv(publish_fault) != nullptr);
        assert(!catalog.Find("copy") && !std::filesystem::exists(multi.data_dir / "tables" / "copy"));
    }

    config.data_dir = backup;
    config.access_mode = AccessMode::kReadOnly;
    {
        TableCatalog inspection(config);
        assert(inspection.Require("world")->Acquire()->store().GetBlockBits(0, 0) == kBefore);
    }

    RestoreBackup(backup, target);
    config.data_dir = target;
    config.access_mode = AccessMode::kReadWrite;
    {
        TableCatalog restored(config);
        const auto table = restored.Require("world");
        assert(table->store_id() != epoch);
        const auto store = table->Acquire();
        assert(store->store().GetBlockBits(0, 0) == kBefore);
        store->store().SetBlockBits(4, 0, kAfter);
        const auto copied = restored.RestoreTable({.backup = backup, .table = "world", .name = "copy"});
        assert(copied.epoch != epoch && copied.epoch != table->store_id());
        const auto copy = restored.Require("copy")->Acquire();
        assert(copy->store().GetBlockBits(0, 0) == kBefore && copy->store().GetBlockBits(4, 0) == kAbsent);
    }
    assert(VerifyDataDirectory(target, findings).errors == 0U);
}

std::atomic<std::uint64_t> archive_clock_ms{1000U};

// The time of each write and of each pass is part of what these tests restore.
struct ArchiveClock {
    ArchiveClock() {
        archive_clock_ms.store(1000U);
        SetUnixMillisClockForTests(+[] { return archive_clock_ms.load(); });
    }
    ~ArchiveClock() { SetUnixMillisClockForTests(nullptr); }
    static std::uint64_t Advance() { return archive_clock_ms += 10U; }
};

CatalogConfig ArchivedCatalogConfig(const std::filesystem::path& root) {
    auto config = SharedCatalogConfig(Config(root / "source"));
    config.wal_archive.directory = root / "archive";
    config.wal_archive.interval = std::chrono::hours(24);
    return config;
}

// Without its own worker, so that the test chooses each pass.
std::unique_ptr<TableCatalog> OpenArchivedCatalog(const CatalogConfig& config) {
    auto catalog = std::make_unique<TableCatalog>(config);
    WalArchiveTestAccess::Stop(*catalog);
    return catalog;
}

std::uint64_t ArchivePass(TableCatalog& catalog) {
    catalog.RunArchivePass();
    const auto status = catalog.ArchiveStatus();
    assert(status && !status->error && !status->tables.empty());
    return status->last_seal_ms;
}

std::uint64_t WriteWorld(TableCatalog& catalog, std::int64_t x, std::string_view bits) {
    const auto lease = catalog.Require("world")->Acquire();
    lease->store().SetBlockBits(x, 0, bits);
    return lease->store().GetChunkVersion(x / 4, 0);
}

bool Marked(TableCatalog& catalog, std::string_view name = "world") {
    return (catalog.Require(name)->Acquire()->store().features().incompat & kFeatureSharedDurabilityLog) != 0U;
}

using WorldBlocks = std::vector<std::pair<std::int64_t, std::string_view>>;

void CheckWorld(TableCatalog& catalog, const WorldBlocks& blocks) {
    const auto lease = catalog.Require("world")->Acquire();
    for (const auto& [x, bits] : blocks) assert(lease->store().GetBlockBits(x, 0) == bits);
}

// A restored table keeps its log. The second start sees what the first one
// left, so a frame that the log does not certify would be gone by then.
void CheckRestoredWorld(const std::filesystem::path& target, const WorldBlocks& blocks, bool marked = true) {
    const auto verify = [&] {
        std::ostringstream findings;
        const auto errors = VerifyDataDirectory(target, findings).errors;
        if (errors != 0U) std::fprintf(stderr, "%s\n", findings.str().c_str());
        assert(errors == 0U);
    };
    verify();
    for (const std::string_view added : {kBefore, kAfter}) {
        TableCatalog restored(SharedCatalogConfig(Config(target)));
        assert(Marked(restored) == marked);
        CheckWorld(restored, blocks);
        (void)WriteWorld(restored, 40, added);
        CheckWorld(restored, {{40, added}});
    }
    verify();
}

void ExpectHealthyArchive(const std::filesystem::path& root) {
    std::ostringstream findings;
    const auto errors = VerifyWalArchive(root / "archive", findings).errors;
    if (errors != 0U) std::fprintf(stderr, "%s\n", findings.str().c_str());
    assert(errors == 0U);
}

void TestArchiveOfMarkedTable() {
    const ArchiveClock clock;
    test::ScopedTempDir dir("chunkdb-shared-log-archive");
    const auto root = std::filesystem::canonical(dir.path());
    const auto backup = root / "backup", archive = root / "archive";
    const auto config = ArchivedCatalogConfig(root);
    {
        TableCatalog plain(SharedCatalogConfig(Config(config.data_dir)));
        assert(plain.EnableFeature("wal_archive_time"));
    }
    std::uint64_t revision = 0U, time = 0U, first = 0U, second = 0U;
    {
        const auto catalog = OpenArchivedCatalog(config);
        const auto table = catalog->Create("world", Config(config.data_dir).geometry, catalog->default_options());
        assert(Marked(*catalog));
        const auto write = [&](std::int64_t x, std::string_view bits) {
            (void)clock.Advance();
            return WriteWorld(*catalog, x, bits);
        };
        const auto pass = [&] {
            (void)clock.Advance();
            const auto seal = ArchivePass(*catalog);
            assert(catalog->ArchiveStatus()->tables.front().time_bound_ms != 0U);
            return seal;
        };
        (void)write(0, kBefore);
        (void)pass();
        (void)write(4, kBefore);
        (void)catalog->BackupTo(backup, {});
        revision = write(0, kAfter);
        time = archive_clock_ms.load();
        (void)write(4, kAfter);
        first = pass();
        (void)write(8, kBefore);
        second = pass();

        // The segments hold the frames as the log marked them.
        std::size_t marked = 0U;
        for (const auto& entry : std::filesystem::directory_iterator(archive / WalArchiveTableDirName(table->store_id()))) {
            if (entry.path().extension() != ".wal") continue;
            const auto segment = LoadFile(entry.path());
            if (ReadLe16(segment, ChunkWalHeaderBytes(2U) + 20U) == kWalFrameSharedDurability) ++marked;
        }
        assert(marked >= 4U);

        const auto copied = catalog->RestoreTable({.backup = backup, .table = "world", .name = "copy"});
        assert(copied.epoch != table->store_id() && Marked(*catalog, "copy"));
        assert(catalog->Require("copy")->Acquire()->store().GetBlockBits(4, 0) == kBefore);
    }
    ExpectHealthyArchive(root);
    {
        // The chain goes on after a restart.
        const auto catalog = OpenArchivedCatalog(config);
        CheckWorld(*catalog, {{0, kAfter}, {4, kAfter}, {8, kBefore}});
        (void)ArchivePass(*catalog);
    }
    assert(RestoreArchiveSeal(backup, root / "first", archive, first).empty());
    CheckRestoredWorld(root / "first", {{0, kAfter}, {4, kAfter}, {8, kAbsent}});
    assert(RestoreArchiveSeal(backup, root / "second", archive, second).empty());
    CheckRestoredWorld(root / "second", {{0, kAfter}, {4, kAfter}, {8, kBefore}});
    assert(RestoreArchiveRevision(backup, root / "revision", archive, revision).revision == revision);
    CheckRestoredWorld(root / "revision", {{0, kAfter}, {4, kBefore}, {8, kAbsent}});
    assert(RestoreArchiveTime(backup, root / "time", archive, time).size() == 1U);
    CheckRestoredWorld(root / "time", {{0, kAfter}, {4, kBefore}, {8, kAbsent}});
}

// The log starts between two seals. The catalog of the restore is older than
// it, and with `relaxed` so are the options of the table.
void TestArchiveAcrossActivation(bool relaxed) {
    const ArchiveClock clock;
    test::ScopedTempDir dir("chunkdb-shared-log-archive-activation");
    const auto root = std::filesystem::canonical(dir.path());
    const auto archive = root / "archive";
    auto config = ArchivedCatalogConfig(root);
    config.shared_durability_log_for_new_tables = false;
    {
        auto plain = SharedCatalogConfig(Config(config.data_dir));
        TableCatalog catalog(plain);
        assert(catalog.EnableFeature("wal_archive_time"));
    }
    std::uint64_t before = 0U, time = 0U, last = 0U;
    {
        const auto catalog = OpenArchivedCatalog(config);
        auto options = catalog->default_options();
        if (relaxed) options.durability_mode = DurabilityMode::kRelaxed;
        (void)catalog->Create("world", Config(config.data_dir).geometry, options);
        (void)clock.Advance();
        (void)WriteWorld(*catalog, 0, kBefore);
        (void)clock.Advance();
        (void)ArchivePass(*catalog);
        (void)clock.Advance();
        (void)catalog->BackupTo(root / "older", {});
        before = clock.Advance();
        (void)clock.Advance();
        if (relaxed) {
            TableOptionsUpdate update;
            update.durability_mode = DurabilityMode::kFsyncWal;
            catalog->SetOptions("world", update);
        }
        assert(!Marked(*catalog) && catalog->EnableFeature("shared_durability_log") && Marked(*catalog));
        (void)WriteWorld(*catalog, 0, kAfter);
        (void)WriteWorld(*catalog, 4, kBefore);
        (void)clock.Advance();
        (void)catalog->BackupTo(root / "newer", {});
        (void)clock.Advance();
        (void)WriteWorld(*catalog, 4, kAfter);
        time = archive_clock_ms.load();
        (void)clock.Advance();
        (void)WriteWorld(*catalog, 8, kBefore);
        (void)clock.Advance();
        last = ArchivePass(*catalog);
    }
    ExpectHealthyArchive(root);
    assert(RestoreArchiveTime(root / "older", root / "before", archive, before).size() == 1U);
    CheckRestoredWorld(root / "before", {{0, kBefore}, {4, kAbsent}}, /*marked=*/false);
    for (const auto* backup : {"older", "newer"}) {
        const auto target = root / (std::string(backup) + "-time");
        assert(RestoreArchiveTime(root / backup, target, archive, time).size() == 1U);
        CheckRestoredWorld(target, {{0, kAfter}, {4, kAfter}, {8, kAbsent}});
        const auto sealed = root / (std::string(backup) + "-seal");
        assert(RestoreArchiveSeal(root / backup, sealed, archive, last).empty());
        CheckRestoredWorld(sealed, {{0, kAfter}, {4, kAfter}, {8, kBefore}});
    }
}

void TestConversionEndsArchiveChain() {
    test::ScopedTempDir dir("chunkdb-shared-log-archive-conversion");
    const auto root = std::filesystem::canonical(dir.path());
    const auto config = ArchivedCatalogConfig(root);
    const auto chain = config.data_dir / kWalArchiveStagingName / kWalArchiveChainName;
    {
        const auto catalog = OpenArchivedCatalog(config);
        (void)catalog->Create("world", Config(config.data_dir).geometry, catalog->default_options());
        (void)WriteWorld(*catalog, 0, kBefore);
        (void)ArchivePass(*catalog);
    }
    assert(std::filesystem::exists(chain));
    // No archive gets the segments that the conversion seals.
    ConvertToNativeWal(config.data_dir);
    assert(!std::filesystem::exists(chain.parent_path()));
    const auto catalog = OpenArchivedCatalog(config);
    assert(!Marked(*catalog));
    CheckWorld(*catalog, {{0, kBefore}});
    (void)WriteWorld(*catalog, 0, kAfter);
    (void)ArchivePass(*catalog);
    // The archive still has the marked segments of the first chain.
    ExpectHealthyArchive(root);
}

// The conversion writes the segments of a slot again under the names that the
// old archive has with other bytes.
void TestConversionOfRetainedSegmentsNeedsNewArchive() {
    test::ScopedTempDir dir("chunkdb-shared-log-archive-conversion-slot");
    const auto root = std::filesystem::canonical(dir.path());
    auto config = ArchivedCatalogConfig(root);
    const auto feed = config.data_dir / "tables/world" / kFeedArchiveDirName;
    const auto segments = [&feed] {
        std::map<std::string, std::vector<std::uint8_t>> files;
        for (const auto& entry : std::filesystem::directory_iterator(feed))
            if (entry.path().extension() == ".wal") files.emplace(entry.path().filename().string(), LoadFile(entry.path()));
        return files;
    };
    std::map<std::string, std::vector<std::uint8_t>> marked;
    {
        const auto catalog = OpenArchivedCatalog(config);
        const auto table = catalog->Create("world", Config(config.data_dir).geometry, catalog->default_options());
        (void)table->CreateFeedSlot("behind");
        for (const auto bits : {kBefore, kAfter}) {
            (void)WriteWorld(*catalog, 0, bits);
            (void)ArchivePass(*catalog);
        }
        marked = segments();
        assert(marked.size() == 2U);
    }
    ConvertToNativeWal(config.data_dir);
    const auto native = segments();
    assert(native.size() == marked.size());
    for (const auto& [name, bytes] : marked) assert(native.contains(name) && native.at(name) != bytes);
    {
        const auto catalog = OpenArchivedCatalog(config);
        Refuses([&] { catalog->RunArchivePass(); }, "start once without archiving, then archive into a new directory");
        const auto status = catalog->ArchiveStatus();
        assert(status && status->error && status->last_seal_ms == 0U);
    }
    // The refused chain changed nothing that the old one lists.
    ExpectHealthyArchive(root);
    {
        auto plain = config;
        plain.wal_archive = {};
        const TableCatalog ended(plain);
    }
    config.wal_archive.directory = root / "next" / "archive";
    {
        const auto catalog = OpenArchivedCatalog(config);
        (void)ArchivePass(*catalog);
        (void)WriteWorld(*catalog, 4, kBefore);
        (void)ArchivePass(*catalog);
        CheckWorld(*catalog, {{0, kAfter}, {4, kBefore}});
    }
    ExpectHealthyArchive(root / "next");
}

// A pass that failed before its seal leaves marked segments with a manifest
// that no table position names after the table is gone.
void TestArchiveOfDroppedTableAfterActivation() {
    test::ScopedTempDir dir("chunkdb-shared-log-archive-dropped");
    const auto root = std::filesystem::canonical(dir.path());
    const auto archive = root / "archive", away = root / "away";
    auto config = ArchivedCatalogConfig(root);
    config.shared_durability_log_for_new_tables = false;
    const auto catalog = OpenArchivedCatalog(config);
    const auto files = archive /
        WalArchiveTableDirName(catalog->Create("world", Config(config.data_dir).geometry, catalog->default_options())->store_id());
    const auto count = [&files](std::string_view extension) {
        std::size_t found = 0U;
        for (const auto& entry : std::filesystem::directory_iterator(files))
            if (entry.path().extension() == extension) ++found;
        return found;
    };
    (void)WriteWorld(*catalog, 0, kBefore);
    (void)ArchivePass(*catalog);
    assert(!Marked(*catalog) && count(".manifest") == 1U && count(".wal") == 1U);
    std::filesystem::rename(archive, away);
    assert(catalog->EnableFeature("shared_durability_log") && Marked(*catalog));
    (void)WriteWorld(*catalog, 0, kAfter);
    bool failed = false;
    try { catalog->RunArchivePass(); }
    catch (const std::exception&) { failed = true; }
    assert(failed && !std::filesystem::exists(archive));
    catalog->Drop("world");
    std::filesystem::rename(away, archive);
    catalog->RunArchivePass();
    assert(!catalog->ArchiveStatus()->error && count(".manifest") == 2U && count(".wal") == 2U);
    ExpectHealthyArchive(root);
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

struct ObserveRecovery final : SharedDurabilityLogTestHook {
    void Queued() noexcept override {}
    void BeforeSync() noexcept override {}
    void RecoveryScan(std::uint64_t from) override { start = from; }
    void RecoveryWal(const ChunkCoord&) override { ++native_wals; }
    std::uint64_t start = 0U;
    unsigned native_wals = 0U;
};

struct SmallSegments : SharedDurabilityLogTestHook {
    explicit SmallSegments(std::uint64_t target_bytes = kSmallSegmentTarget) : target(target_bytes) {
        SetSharedDurabilityLogTestHook(this);
    }
    ~SmallSegments() override { SetSharedDurabilityLogTestHook(nullptr); }
    void Queued() noexcept override {}
    void BeforeSync() noexcept override {}
    std::uint64_t SegmentTargetBytes(std::uint64_t) const noexcept override { return target; }
    const std::uint64_t target;
};

void TestReadOnlyOpenDuringWriterStart() {
    test::ScopedTempDir dir("chunkdb-shared-log-reader-startup");
    auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore closed(config);
        closed.SetBlockBits(0, 0, kBefore);
    }
    struct Pause final : SharedDurabilityLogTestHook {
        void Queued() noexcept override {}
        void BeforeSync() noexcept override {}
        void BeforeReadOnlyCertificate() override {
            entered.set_value();
            assert(resume.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
        }
        std::promise<void> entered{}, release{};
        std::future<void> resume = release.get_future();
    } pause;
    auto ready = pause.entered.get_future();
    SetSharedDurabilityLogTestHook(&pause);
    auto read_config = config;
    read_config.access_mode = AccessMode::kReadOnly;
    auto reader = std::async(std::launch::async, [&] { return std::make_unique<ChunkStore>(read_config); });
    assert(ready.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    ChunkStore writer(config);
    writer.SetBlockBits(0, 0, kAfter);
    pause.release.set_value();
    assert(reader.get()->GetBlockBits(0, 0) == kAfter);
    SetSharedDurabilityLogTestHook(nullptr);
}

std::mutex maintenance_turn_mutex;
std::promise<void>* next_maintenance_turn = nullptr;
std::size_t maintenance_turns_remaining = 0U;

void ObserveMaintenanceTurn() noexcept {
    std::lock_guard lock(maintenance_turn_mutex);
    if (next_maintenance_turn && --maintenance_turns_remaining == 0U)
        std::exchange(next_maintenance_turn, nullptr)->set_value();
}

class MaintenanceTurn {
  public:
    explicit MaintenanceTurn(std::size_t turns = 1U) {
        std::lock_guard lock(maintenance_turn_mutex);
        assert(next_maintenance_turn == nullptr && turns != 0U);
        next_maintenance_turn = &done_;
        maintenance_turns_remaining = turns;
        MaintenancePool::SetTurnEndHookForTests(&ObserveMaintenanceTurn);
    }
    ~MaintenanceTurn() {
        // Keep the promise alive until any callback signaling it has finished.
        std::lock_guard lock(maintenance_turn_mutex);
        MaintenancePool::SetTurnEndHookForTests(nullptr);
        next_maintenance_turn = nullptr;
    }
    void Wait() { assert(completed_.wait_for(std::chrono::seconds(10)) == std::future_status::ready); }

  private:
    std::promise<void> done_;
    std::future<void> completed_ = done_.get_future();
};

void TestCatalogRotationRetry() {
    for (const auto* fault_name : {"CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_HEADER_ENOSPC_ONCE",
             "CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_TEMP_SYNC_FAIL_ONCE"}) {
        test::ScopedTempDir dir("chunkdb-shared-log-catalog-rotation");
        const auto config = Config(dir.path());
        const auto catalog_config = SharedCatalogConfig(config);
        // The hook outlives the catalog, whose maintenance threads may still call it.
        std::atomic<unsigned> attempts{0U};
        std::promise<void> retry_entered, release_retry;
        auto retry = retry_entered.get_future();
        auto resume = release_retry.get_future();
        const std::function<void(BarrierTestPoint)> pause_retry = [&](BarrierTestPoint point) {
            if (point != BarrierTestPoint::kBeforeLock || attempts.fetch_add(1U) != 1U) return;
            retry_entered.set_value();
            resume.wait();
        };
        {
            SmallSegments small;
            TableCatalog catalog(catalog_config);
            const auto table = catalog.Create("world", config.geometry, catalog_config.default_options);
            const auto lease = table->Acquire();
            auto& store = lease->store();
            const auto log_dir = store.data_dir() / kSharedDurabilityDirectory;
            const auto old = log_dir / kSharedDurabilitySegment;
            const auto original_cut = LoadFile(log_dir / kSharedDurabilitySettled);
            MaintenanceTurn turns(2U);
            txn_test::ScopedEnv fault(fault_name, "1");
            SetBarrierHookForTests(&pause_retry);
            store.SetBlockBits(0, 0, kBefore);
            assert(retry.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
            assert(!catalog.Fence("world") && LoadFile(log_dir / kSharedDurabilitySettled) == original_cut);
            assert(!std::filesystem::exists(log_dir / kSecondSegment));
            const auto old_size = std::filesystem::file_size(old);
            store.SetBlockBits(4, 0, kAfter);
            assert(std::filesystem::file_size(old) > old_size);
            release_retry.set_value();
            turns.Wait();
            assert(!catalog.Fence("world") && !std::filesystem::exists(old));
        }
        SetBarrierHookForTests(nullptr);
        TableCatalog reopened(catalog_config);
        const auto lease = reopened.Require("world")->Acquire();
        assert(lease->store().GetBlockBits(0, 0) == kBefore && lease->store().GetBlockBits(4, 0) == kAfter);
    }
}

void TestCatalogDiskPressureRetiresSmallSegment() {
    test::ScopedTempDir dir("chunkdb-shared-log-catalog-quota");
    auto config = Config(dir.path());
    // One wide block keeps the checkpoint small while each changed write
    // adds almost 8 KiB of redo.
    config.geometry.chunk_width_blocks = 1U;
    config.geometry.chunk_height_blocks = 1U;
    config.geometry.block_bits = 65'528U;
    auto catalog_config = SharedCatalogConfig(config);
    catalog_config.disk_check_interval = std::chrono::hours(1);
    auto options = catalog_config.default_options;
    // Leave room for the 128 KiB snapshot change ring and the checkpoint.
    options.max_disk_bytes = 256U * 1024U;
    TableCatalog catalog(catalog_config);
    const auto table = catalog.Create("world", config.geometry, options);
    const auto lease = table->Acquire();
    auto& store = lease->store();
    const auto old = store.data_dir() / kSharedDurabilityDirectory / kSharedDurabilitySegment;
    assert(std::filesystem::file_size(old) == kSegmentHeader);
    catalog.SampleDisk();
    catalog.RequireDiskRoom(table.get());
    const std::string before(config.geometry.block_bits, '1');
    std::string after(config.geometry.block_bits, '0');
    after.front() = '1';
    for (unsigned i = 0U; i < 36U; ++i) {
        store.SetBlockBits(0, 0, i % 2U == 0U ? before : after);
    }
    store.CheckpointForTests(0, 0);
    assert(std::filesystem::file_size(old) > *options.max_disk_bytes);
    MaintenanceTurn turn;
    catalog.SampleDisk();
    Refuses([&] { catalog.RequireDiskRoom(table.get()); }, "max_disk_bytes");
    turn.Wait();
    assert(!std::filesystem::exists(old));
    catalog.SampleDisk();
    catalog.RequireDiskRoom(table.get());
    assert(store.GetBlockBits(0, 0) == after);
    store.SetBlockBits(0, 0, before);
    assert(store.GetBlockBits(0, 0) == before);
}

void TestSegmentRetirement() {
    test::ScopedTempDir dir("chunkdb-shared-log-retire");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        SmallSegments small;
        ChunkStore store(config);
        {
            MaintenanceTurn turn;
            store.SetBlockBits(0, 0, kBefore);
            turn.Wait();
        }
        assert(!std::filesystem::exists(Segment(config)));
        assert(std::filesystem::file_size(Segment(config, kSecondSegment)) == kSmallSegmentTarget);
        auto marker = LoadFile(Settled(config));
        assert(marker.size() == 76U && ReadLe16(marker, 4U) == 2U);
        assert(ReadLe64(marker, 24U) == 2U && ReadLe64(marker, 32U) == kSegmentHeader && ReadLe64(marker, 56U) == 2U);
        {
            MaintenanceTurn turn;
            store.SetBlockBits(4, 0, kAfter);
            turn.Wait();
        }
        assert(!std::filesystem::exists(Segment(config, kSecondSegment)));
        assert(std::filesystem::file_size(Segment(config, kThirdSegment)) == kSmallSegmentTarget);
    }
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors == 0U);
    assert(findings.str().find("shared_durability_wal_repair_pending") == std::string::npos);
    ChunkStore reopened(config);
    assert(reopened.GetBlockBits(0, 0) == kBefore && reopened.GetBlockBits(4, 0) == kAfter);
}

void TestReclamationFailure(const char* fault, std::string_view fence_reason = "fail-closed", bool first_unlinked = false) {
    test::ScopedTempDir dir("chunkdb-shared-log-retire-failure");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        SmallSegments small;
        ChunkStore store(config);
        {
            txn_test::ScopedEnv fail(fault, "1");
            MaintenanceTurn turn;
            store.SetBlockBits(0, 0, kBefore);
            turn.Wait();
        }
        assert(std::filesystem::exists(Segment(config)) == !first_unlinked);
        if (!first_unlinked) assert(std::filesystem::file_size(Segment(config)) > kSegmentHeader);
        Refuses([&] { store.SetBlockBits(4, 0, kAfter); }, fence_reason);
    }
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kBefore);
    assert(recovered.GetBlockBits(4, 0) == kAbsent);
}

void TestRetirementRetriesWithoutWrites(const char* fault, std::uint64_t native_barriers) {
    test::ScopedTempDir dir("chunkdb-shared-log-retire-retry");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    SmallSegments small;
    ChunkStore store(config);
    const auto log_dir = store.data_dir() / kSharedDurabilityDirectory;
    unsigned directory_syncs = 0U;
    SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == log_dir) ++directory_syncs;
    });
    {
        txn_test::ScopedEnv fail(fault, "1");
        MaintenanceTurn turns(2U);
        store.SetBlockBits(0, 0, kBefore);
        turns.Wait();
    }
    SetDirectorySyncObserverForTests({});
    // The single write requested one turn. The second attempts reclamation
    // after the one-shot failure, while the store is still open and idle.
    assert(!std::filesystem::exists(Segment(config)));
    const auto marker = LoadFile(Settled(config));
    assert(ReadLe64(marker, 24U) == 2U);
    // Successor, activation record, retirement record, and durable removal.
    assert(directory_syncs == 4U);
    assert(store.RuntimeStats().wal_barriers == native_barriers);
    assert(store.GetBlockBits(0, 0) == kBefore);
}

void TestSuccessorHeaderNoSpaceKeepsActiveSegment() {
    test::ScopedTempDir dir("chunkdb-shared-log-successor-no-space");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        SmallSegments small;
        std::atomic<unsigned> attempts{0U};
        std::promise<void> retry_entered, release_retry;
        auto retry = retry_entered.get_future();
        auto resume = release_retry.get_future();
        const std::function<void(BarrierTestPoint)> pause_retry = [&](BarrierTestPoint point) {
            if (point != BarrierTestPoint::kBeforeLock || attempts.fetch_add(1U) != 1U) return;
            retry_entered.set_value();
            resume.wait();
        };
        ChunkStore store(config);
        const auto original_cut = LoadFile(Settled(config));
        txn_test::ScopedEnv fault("CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_HEADER_ENOSPC_ONCE", "1");
        MaintenanceTurn turns(2U);
        SetBarrierHookForTests(&pause_retry);
        store.SetBlockBits(0, 0, kBefore);
        // Stop the retry before it can publish, so this write must use the
        // original segment after the partial temporary header was removed.
        assert(retry.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
        assert(LoadFile(Settled(config)) == original_cut);
        for (const auto& entry : std::filesystem::directory_iterator(Segment(config).parent_path()))
            assert(!entry.path().filename().string().starts_with(kSecondSegment));
        const auto old_size = std::filesystem::file_size(Segment(config));
        store.SetBlockBits(4, 0, kAfter);
        assert(std::filesystem::file_size(Segment(config)) > old_size);
        assert(store.GetBlockBits(4, 0) == kAfter);
        release_retry.set_value();
        turns.Wait();
        SetBarrierHookForTests(nullptr);
        assert(!std::filesystem::exists(Segment(config)));
        assert(std::filesystem::file_size(Segment(config, kSecondSegment)) == kSmallSegmentTarget);
    }
    ChunkStore reopened(config);
    assert(reopened.GetBlockBits(0, 0) == kBefore);
    assert(reopened.GetBlockBits(4, 0) == kAfter);
}

void TestSuccessorPaddingSpaceErrorRetiresWithGrowingSegment(const char* fault_name) {
    test::ScopedTempDir dir("chunkdb-shared-log-padding-no-space");
    auto config = Config(dir.path());
    config.measure_wal_durability = true;
    PrepareMarkedStore(config);
    {
        SmallSegments small(kSegmentHeader + 2U);
        ChunkStore store(config);
        MaintenanceTurn turn;
        txn_test::ScopedEnv fault(fault_name, "1");
        store.SetBlockBits(0, 0, kBefore);
        turn.Wait();
        // The first maintenance turn retires the old segment despite the
        // failure after some padding was written. It publishes a checked v2.
        assert(!std::filesystem::exists(Segment(config)));
        assert(std::filesystem::file_size(Segment(config, kSecondSegment)) == kSegmentHeader);
        assert(LegacySegmentHeaderMatches(config, kSecondSegment, 2U));
        assert(ReadLe64(LoadFile(Settled(config)), 24U) == 2U);
        assert(store.RuntimeStats().wal_barriers == 1U);
        assert(store.RuntimeStats().wal_durability_timing->shared_rotations == 1U);
        assert(store.GetBlockBits(0, 0) == kBefore);
    }
    ChunkStore reopened(config);
    assert(reopened.GetBlockBits(0, 0) == kBefore);
}

void TestStaleReclamationSkipsNativeBarrier() {
    test::ScopedTempDir dir("chunkdb-shared-log-stale-reclamation");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    SmallSegments small;
    ChunkStore store(config);
    std::atomic<bool> first{true};
    std::promise<void> entered, release;
    auto paused = entered.get_future();
    auto resume = release.get_future();
    const std::function<void(BarrierTestPoint)> pause_first = [&](BarrierTestPoint point) {
        if (point != BarrierTestPoint::kBeforeLock || !first.exchange(false)) return;
        entered.set_value();
        resume.wait();
    };
    MaintenanceTurn turns(2U);
    SetBarrierHookForTests(&pause_first);
    store.SetBlockBits(0, 0, kBefore);
    assert(paused.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    // The first turn has taken its request, but the old segment is still
    // active. A second group crosses the next notice threshold there.
    store.SetBlockBits(4, 0, kAfter);
    release.set_value();
    turns.Wait();
    SetBarrierHookForTests(nullptr);
    assert(!std::filesystem::exists(Segment(config)));
    assert(std::filesystem::file_size(Segment(config, kSecondSegment)) == kSmallSegmentTarget);
    assert(store.RuntimeStats().wal_barriers == 1U);
}

void TestWritersAndBarrierContinueDuringSuccessorPreparation() {
    test::ScopedTempDir dir("chunkdb-shared-log-prepare-concurrent");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    struct PausePadding final : SmallSegments {
        void BeforeSuccessorPadding() override {
            entered.set_value();
            release.wait();
        }
        std::promise<void> entered;
        std::latch release{1};
    } pause;
    auto preparing = pause.entered.get_future();
    ChunkStore store(config);
    MaintenanceTurn turns(2U);
    store.SetBlockBits(0, 0, kBefore);
    assert(preparing.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    const auto old_size = std::filesystem::file_size(Segment(config));
    auto write = std::async(std::launch::async, [&] { store.SetBlockBits(4, 0, kAfter); });
    assert(write.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    write.get();
    assert(std::filesystem::file_size(Segment(config)) > old_size);
    auto barrier = std::async(std::launch::async, [&] { store.WalBarrier(); });
    assert(barrier.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    barrier.get();
    assert(store.RuntimeStats().wal_barriers == 1U);
    assert(!std::filesystem::exists(Segment(config, kSecondSegment)));
    pause.release.count_down();
    turns.Wait();
    assert(!std::filesystem::exists(Segment(config)));
    assert(std::filesystem::file_size(Segment(config, kSecondSegment)) == kSmallSegmentTarget);
    assert(store.GetBlockBits(0, 0) == kBefore && store.GetBlockBits(4, 0) == kAfter);
}

void TestRotationHandsTurnToQueuedWriters() {
    test::ScopedTempDir dir("chunkdb-shared-log-rotation-turn");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    struct RotationGate final : SmallSegments {
        explicit RotationGate(std::filesystem::path path) : successor(std::move(path)) {}
        void Queued() noexcept override {
            if (++queued == 4U) followers_queued.count_down();
        }
        void BeforeSync() noexcept override {
            if (++syncs == 2U) {
                leader_syncing.count_down();
                release_leader.wait();
            } else if (syncs == 3U) {
                followers_after_rotation = std::filesystem::exists(successor);
            }
        }
        // Later groups can request more rotations. Gate only the first.
        void BeforeSuccessorPadding() override {
            if (padding_seen.exchange(true)) return;
            preparing.count_down();
            release_padding.wait();
        }
        void RotationWaiting() noexcept override {
            if (!waiting_seen.exchange(true)) rotation_waiting.count_down();
        }
        const std::filesystem::path successor;
        unsigned queued = 0U, syncs = 0U;
        bool followers_after_rotation = false;
        std::atomic<bool> padding_seen{false}, waiting_seen{false};
        std::latch preparing{1}, release_padding{1}, rotation_waiting{1};
        std::latch leader_syncing{1}, release_leader{1}, followers_queued{1};
    } gate(Segment(config, kSecondSegment));
    {
        ChunkStore store(config);
        const auto write = [&](std::int64_t block) { store.SetBlockBits(block, 0, kAfter); };
        write(0);
        gate.preparing.wait();
        auto leader = std::async(std::launch::async, write, 4);
        gate.leader_syncing.wait();
        auto follower_a = std::async(std::launch::async, write, 8);
        auto follower_b = std::async(std::launch::async, write, 12);
        gate.followers_queued.wait();
        gate.release_padding.count_down();
        gate.rotation_waiting.wait();
        assert(!std::filesystem::exists(gate.successor));
        gate.release_leader.count_down();
        // No other writer arrives, so each handoff must wake its successor.
        for (auto* writer : {&leader, &follower_a, &follower_b}) writer->get();
        assert(gate.followers_after_rotation);
        assert(store.RuntimeStats().wal_batch_syncs == 3U);
        assert(store.RuntimeStats().wal_batch_synced_updates == 4U);
    }
    ChunkStore recovered(config);
    for (const auto block : {0, 4, 8, 12}) assert(recovered.GetBlockBits(block, 0) == kAfter);
}

void TestSmallLogCloseSyncsNativeWal() {
    test::ScopedTempDir dir("chunkdb-shared-log-small-close");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    unsigned synced = 0U;
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
        const auto wal = ChunkWalPath(store.data_dir(), store.geometry(), store.geometry().BlockToChunk(0, 0));
        SetFileSyncObserverForTests([&synced, wal](const auto& path) { if (path == wal) ++synced; });
    }
    SetFileSyncObserverForTests({});
    assert(synced == 1U);
    assert(std::filesystem::exists(Segment(config)));
    assert(!std::filesystem::exists(Segment(config, kSecondSegment)));
}

struct ReclamationProducerWait final : FeedTestHook {
    void Run(Point point, std::uint64_t) override {
        if (point == Point::kBeforeCompletionWait) entered.set_value();
    }
    std::promise<void> entered;
};

// The child writes on both sides of a seal and stops, or it stops inside the
// checkpoint of a pass. The archive then gets every acknowledged write.
int ArchiveCrashChild(const std::filesystem::path& root, std::string_view point) {
    const auto catalog = OpenArchivedCatalog(ArchivedCatalogConfig(root));
    (void)catalog->Create("world", Config(root).geometry, catalog->default_options());
    (void)WriteWorld(*catalog, 0, kBefore);
    (void)ArchivePass(*catalog);
    (void)catalog->BackupTo(root / "backup", {});
    (void)WriteWorld(*catalog, 0, kAfter);
    (void)ArchivePass(*catalog);
    (void)WriteWorld(*catalog, 0, kBefore);
    (void)WriteWorld(*catalog, 4, kAfter);
    if (point == "acknowledged") ExitAbruptly(86);
    const auto name = "CHUNKDB_FAILPOINT_CRASH_FEED_" + std::string(point) + "_ONCE";
    const txn_test::ScopedEnv armed(name.c_str(), "1");
    catalog->RunArchivePass();
    return 3;
}

int CrashChild(const std::filesystem::path& table, std::string_view scenario) {
    if (constexpr std::string_view archive = "archive-"; scenario.starts_with(archive))
        return ArchiveCrashChild(table, scenario.substr(archive.size()));
    if (scenario.starts_with("CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_")) {
        SmallSegments small(kPaddedSegmentTarget);
        const std::string point(scenario);
        txn_test::ScopedEnv armed(point.c_str(), "1");
        ConvertToNativeWal(table);
        return 3;
    }
    if (scenario == kCrashDuringInitialPadding || scenario == kBeforeActivationDecision) {
        SmallSegments small(kPaddedSegmentTarget);
        TableCatalog catalog(CatalogConfigFromStoreConfig(Config(table)));
        const std::string point(scenario);
        txn_test::ScopedEnv armed(point.c_str(), "1");
        (void)catalog.EnableFeature("shared_durability_log");
        return 3;
    }
    if (scenario == kActivationAcknowledged || scenario == kBeforeFirstActivationManifest ||
        scenario == kBeforeActivationJournalRemoval) {
        auto config = CatalogConfigFromStoreConfig(Config(table));
        auto catalog = std::make_shared<TableCatalog>(config);
        if (scenario != kActivationAcknowledged) {
            const std::string point(scenario);
            txn_test::ScopedEnv armed(point.c_str(), "1");
            (void)catalog->EnableFeature("shared_durability_log");
            return 3;
        }
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3").starts_with('%'));
        assert(engine.Execute(session, "ENABLE FEATURE 'shared_durability_log'") == "+OK\r\n");
        assert(engine.Execute(session, "SET BLOCK 1 0 IN alpha bits = b'01000000'").starts_with(':'));
        const auto lease = catalog->Require("alpha")->Acquire();
        assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) != 0U);
        assert(lease->store().UnsyncedTrackedCountForTests() > 0U);
        ExitAbruptly(86);
    }
    if (scenario == "catalog-acknowledged") {
        const auto config = Config(table);
        TableCatalog catalog(SharedCatalogConfig(config));
        const auto created = catalog.Create("world", config.geometry, catalog.default_options());
        created->Acquire()->store().SetBlockBits(0, 0, kBefore);
        ExitAbruptly(86);
    }
    if (scenario == "catalog-conditional-tail") {
        auto config = CatalogConfigFromStoreConfig(Config(table));
        config.shared_durability_log_for_new_tables = false;
        TableCatalog catalog(config);
        const auto lease = catalog.Require("alpha")->Acquire();
        auto& store = lease->store();
        auto state = store.ReadChunkState(0, 0);
        const auto expected = state.version;
        state.payload[0] = 2U;
        txn_test::ScopedEnv armed(kNativeBeforeSync, "1");
        (void)store.WriteChunkState(0, 0, std::move(state), expected);
        return 3;
    }
    if (scenario.starts_with("CHUNKDB_FAILPOINT_CRASH_SHARED_")) {
        SmallSegments small(scenario == kCrashDuringSuccessorPadding ? kSmallSegmentTarget + 1U : kSmallSegmentTarget);
        ChunkStore store(Config(table));
        const std::string name(scenario);
        txn_test::ScopedEnv armed(name.c_str(), "1");
        MaintenanceTurn turn;
        store.SetBlockBits(0, 0, kBefore);
        turn.Wait();
        return 3;
    }
    if (scenario == "cross-segment" || scenario == "cross-segment-coverage") {
        SmallSegments small;
        ChunkStore store(Config(table));
        store.ArmBarrierBeforeDrainPauseForTests();
        store.SetBlockBits(0, 0, kBefore);
        assert(store.WaitForBarrierBeforeDrainForTests());
        if (scenario == "cross-segment-coverage") store.CheckpointForTests(0, 0);
        store.SetBlockBits(1, 0, kAfter);
        store.SetBlockBits(4, 0, kBefore);
        ExitAbruptly(86);
    }
    if (scenario == "retire-with-writer") {
        const auto config = Config(table);
        SmallSegments small;
        ReclamationProducerWait producer_wait;
        auto waiting = producer_wait.entered.get_future();
        ChunkStore store(config);
        txn_test::ScopedEnv armed(kCrashAfterRetirement, "1");
        FeedTestAccess::SetWriteHook(store, &producer_wait);
        store.ArmWalOpenPauseForTests(store.geometry().BlockToChunk(4, 0));
        auto writer = std::async(std::launch::async, [&] { store.SetBlockBits(4, 0, kAfter); });
        assert(store.WaitForWalOpenPauseForTests());
        MaintenanceTurn turn;
        store.SetBlockBits(0, 0, kBefore);
        // Observe the producer wait itself while the writer still holds its
        // chunk. Waiting on that chunk in the native walk cannot signal this.
        assert(waiting.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
        FeedTestAccess::SynchronizeCompletionWait(store);
        store.ResumeWalOpenForTests();
        writer.get();
        turn.Wait();
        return 3;
    }
    if (scenario == "repair-range") {
        txn_test::ScopedEnv armed(kRepairRange, "1");
        ChunkStore store(Config(table));
        return 3;
    }
    if (scenario == "reuse-after-unlink") {
        const auto config = Config(std::filesystem::canonical(table));
        const auto wal = Wal(config, 0);
        std::atomic<bool> removal_synced{false};
        SetDirectorySyncObserverForTests([&](const auto& path) {
            if (path == wal.parent_path() && !std::filesystem::exists(wal)) removal_synced = true;
        });
        ChunkStore recovered(config);
        assert(recovered.GetBlockBits(0, 0) == kBefore);
        recovered.SetBlockBits(0, 0, kAfter);
        ExitAbruptly(removal_synced ? 86 : 87);
    }
    if (scenario == "recover-and-crash") {
        const auto config = Config(table);
        const auto start = ReadLe64(LoadFile(Settled(config)), 32U);
        const auto old_wal = Wal(config, 0).filename();
        const auto new_wal = Wal(config, 4).filename();
        unsigned old_syncs = 0U, new_syncs = 0U;
        SetFileSyncObserverForTests([&](const auto& path) {
            if (path.filename() == old_wal) ++old_syncs;
            if (path.filename() == new_wal) ++new_syncs;
        });
        ObserveRecovery observed;
        SetSharedDurabilityLogTestHook(&observed);
        ChunkStore recovered(config);
        assert(observed.start == start && observed.native_wals == 2U);
        assert(old_syncs == 0U && new_syncs == 1U);
        ExitAbruptly(86);
    }
    ChunkStore store(Config(table));
    if (scenario == "checkpoint-unlink") {
        txn_test::ScopedEnv failure(kAfterWalRemoval, "1");
        Refuses([&] { store.CheckpointForTests(0, 0); }, "after WAL removal");
        ExitAbruptly(86);
    }
    if (scenario == "rollback-crash") {
        store.SetBlockBits(0, 0, kBefore);
        txn_test::ScopedEnv sync_fault(kSyncFailure, "1");
        txn_test::ScopedEnv crash(kCrashDuringRollback, "1");
        store.SetBlockBits(4, 0, kAfter);
        return 3;
    }
    if (scenario == "checkpoint-reuse" || scenario == "failed-checkpoint") {
        store.SetBlockBits(0, 0, kBefore);
        if (scenario == "checkpoint-reuse") {
            store.CheckpointForTests(0, 0);
            assert(!std::filesystem::exists(Wal(Config(table), 0)));
            store.SetBlockBits(0, 0, kAfter);
        } else {
            const auto segment = Segment(Config(table));
            const auto before_cover = std::filesystem::file_size(segment);
            txn_test::ScopedEnv fault(kCheckpointFailure, "1");
            Refuses([&] { store.CheckpointForTests(0, 0); }, "before image replacement");
            assert(std::filesystem::file_size(segment) > before_cover);
            store.SetBlockBits(1, 0, kAfter);
            store.SetBlockBits(2, 0, kBefore);
        }
        ExitAbruptly(86);
    }
    if (scenario == "three-writes") {
        store.SetBlockBits(0, 0, kBefore);
        store.SetBlockBits(1, 0, kAfter);
        store.SetBlockBits(2, 0, kBefore);
        ExitAbruptly(86);
    }
    if (scenario == "settled-tail") {
        store.SetBlockBits(4, 0, kAfter);
        ExitAbruptly(86);
    }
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

void TestPaddedSegment() {
    test::ScopedTempDir dir("chunkdb-shared-log-padding");
    const auto config = Config(dir.path());
    {
        SmallSegments small(kPaddedSegmentTarget);
        PrepareMarkedStore(config, true);
    }
    const auto segment = Segment(config);
    const auto empty = LoadFile(segment);
    assert(empty.size() == kPaddedSegmentTarget);
    assert(std::all_of(empty.begin() + static_cast<std::ptrdiff_t>(kSegmentHeader), empty.end(),
        [](auto byte) { return byte == 0U; }));
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
        assert(std::filesystem::file_size(segment) == empty.size());
    }
    const auto first = LoadFile(segment);
    const auto first_end = NextGroup(first, kSegmentHeader);
    assert(first_end == ReadLe64(LoadFile(Settled(config)), 32U));
    assert(ReadLe16(first, 4U) == 3U);
    assert(!LegacySegmentHeaderMatches(config, kSharedDurabilitySegment, 1U));
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors == 0U);
    assert(findings.str().find("shared_durability_group_torn") == std::string::npos);
    assert(LoadFile(segment) == first);
    {
        auto read_only = config;
        read_only.access_mode = AccessMode::kReadOnly;
        ChunkStore reader(read_only);
        assert(reader.GetBlockBits(0, 0) == kBefore);
    }
    {
        ObserveRecovery observed;
        SetSharedDurabilityLogTestHook(&observed);
        ChunkStore store(config);
        SetSharedDurabilityLogTestHook(nullptr);
        assert(observed.start == first_end && observed.native_wals == 0U);
        store.SetBlockBits(4, 0, kAfter);
    }
    const auto second = LoadFile(segment);
    const auto second_end = NextGroup(second, first_end);
    assert(second.size() == empty.size() && second_end > first_end && second_end < second.size());
    assert(std::equal(first.begin(), first.begin() + static_cast<std::ptrdiff_t>(first_end), second.begin()));
    assert(std::all_of(second.begin() + static_cast<std::ptrdiff_t>(second_end), second.end(),
        [](auto byte) { return byte == 0U; }));
    ChunkStore store(config);
    assert(store.GetBlockBits(0, 0) == kBefore && store.GetBlockBits(4, 0) == kAfter);
}

void TestLegacySegmentZeroTailIsTorn() {
    test::ScopedTempDir dir("chunkdb-shared-log-legacy-zero-tail");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
    }
    const auto segment = Segment(config);
    const auto end = std::filesystem::file_size(segment);
    assert(LegacySegmentHeaderMatches(config, kSharedDurabilitySegment, 1U));
    std::filesystem::resize_file(segment, end + 16U);
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors == 0U);
    assert(findings.str().find("shared_durability_group_torn") != std::string::npos);
    assert(std::filesystem::file_size(segment) == end + 16U);
    ChunkStore recovered(config);
    assert(std::filesystem::file_size(segment) == end);
    assert(recovered.GetBlockBits(0, 0) == kBefore);
}

void TestCatalogQuotaTrimsPadding() {
    test::ScopedTempDir dir("chunkdb-shared-log-quota-padding");
    const auto config = Config(dir.path());
    const auto catalog_config = SharedCatalogConfig(config);
    SmallSegments small(kPaddedSegmentTarget);
    TableCatalog catalog(catalog_config);
    const auto table = catalog.Create("world", config.geometry, catalog_config.default_options);
    std::filesystem::path segment;
    {
        const auto lease = table->Acquire();
        segment = lease->store().data_dir() / kSharedDurabilityDirectory / kSharedDurabilitySegment;
        lease->store().SetBlockBits(0, 0, kBefore);
    }
    assert(std::filesystem::file_size(segment) == kPaddedSegmentTarget);
    TableOptionsUpdate update;
    update.max_disk_bytes = 1024U * 1024U;
    catalog.SetOptions("world", update);
    const auto log = LoadFile(segment);
    assert(log.size() < kPaddedSegmentTarget && NextGroup(log, kSegmentHeader) == log.size());
    const auto lease = table->Acquire();
    assert(lease->store().GetBlockBits(0, 0) == kBefore);
    lease->store().SetBlockBits(4, 0, kAfter);
    assert(std::filesystem::file_size(segment) > log.size());
}

void TestActivationFailureDiscardsPreparation() {
    test::ScopedTempDir dir("chunkdb-shared-log-activation-quota");
    const auto config = Config(dir.path());
    auto catalog_config = CatalogConfigFromStoreConfig(config);
    catalog_config.shared_durability_log_for_new_tables = false;
    catalog_config.disk_check_interval = std::chrono::hours(1);
    constexpr std::uint64_t reservation = 2U * 1024U * 1024U;
    SmallSegments small(reservation);
    TableCatalog catalog(catalog_config);
    const auto alpha = catalog.Create("alpha", config.geometry, catalog_config.default_options);
    const auto beta = catalog.Create("beta", config.geometry, catalog_config.default_options);
    const auto segment = alpha->Acquire()->store().data_dir() / kSharedDurabilityDirectory / kSharedDurabilitySegment;
    const auto obstruction = beta->Acquire()->store().data_dir() / kSharedDurabilityDirectory;
    {
        std::ofstream file(obstruction, std::ios::binary);
        file.put('x');
        file.close();
        assert(file.good());
    }
    Refuses([&] { (void)catalog.EnableFeature("shared_durability_log"); }, kSharedDurabilityDirectory);
    assert(!ReadFeatureActivationJournal(dir.path()));
    assert(!std::filesystem::exists(segment.parent_path()));
    assert((alpha->Acquire()->store().features().incompat & kFeatureSharedDurabilityLog) == 0U);
    TableOptionsUpdate update;
    update.max_disk_bytes = 1024U * 1024U;
    catalog.SetOptions("alpha", update);
    catalog.SampleDisk();
    catalog.RequireDiskRoom(alpha.get());
    alpha->Acquire()->store().SetBlockBits(4, 0, kAfter);
    assert(std::filesystem::remove(obstruction));

    assert(catalog.EnableFeature("shared_durability_log"));
    assert(!ReadFeatureActivationJournal(dir.path()));
    assert(std::filesystem::file_size(segment) == kSegmentHeader);
    catalog.SampleDisk();
    catalog.RequireDiskRoom(alpha.get());
    const auto lease = alpha->Acquire();
    assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) != 0U);
    lease->store().SetBlockBits(0, 0, kBefore);
    assert(lease->store().GetBlockBits(0, 0) == kBefore);
    assert(lease->store().GetBlockBits(4, 0) == kAfter);
}

void TestCatalogDefaultReservationAndOptOut() {
    test::ScopedTempDir dir("chunkdb-shared-log-default-reservation");
    const auto config = Config(dir.path());
    auto catalog_config = CatalogConfigFromStoreConfig(config);
    const auto check = [&](TableCatalog& catalog, std::string_view name, std::uint64_t expected_size) {
        const auto lease = catalog.Require(name)->Acquire();
        const auto log = lease->store().data_dir() / kSharedDurabilityDirectory;
        assert(((lease->store().features().incompat & kFeatureSharedDurabilityLog) != 0U) == (expected_size != 0U));
        if (expected_size != 0U) assert(std::filesystem::file_size(log / kSharedDurabilitySegment) == expected_size);
        else assert(!std::filesystem::exists(log));
    };
    {
        TableCatalog catalog(catalog_config);
        (void)catalog.Create("default_size", config.geometry, catalog.default_options());
        check(catalog, "default_size", kDefaultSharedDurabilitySegmentBytes);
    }
    catalog_config.shared_durability_segment_bytes = kMinSharedDurabilitySegmentBytes;
    {
        TableCatalog catalog(catalog_config);
        (void)catalog.Create("custom_size", config.geometry, catalog.default_options());
        check(catalog, "custom_size", kMinSharedDurabilitySegmentBytes);
        check(catalog, "default_size", kDefaultSharedDurabilitySegmentBytes);
    }
    catalog_config.shared_durability_log_for_new_tables = false;
    TableCatalog catalog(catalog_config);
    (void)catalog.Create("native", config.geometry, catalog.default_options());
    check(catalog, "native", 0U);
    check(catalog, "default_size", kDefaultSharedDurabilitySegmentBytes);
}

std::uint32_t FirstFrameBytes(const std::vector<std::uint8_t>& log, std::uint64_t group) {
    return ReadLe32(log, static_cast<std::size_t>(group + kGroupHeader + 36U));
}

void TestRollbackCrash(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-shared-log-rollback-crash");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    assert(RunCrashChild(executable, dir.path(), "rollback-crash") == 86);
    const auto log = LoadFile(Segment(config));
    assert(NextGroup(log, kSegmentHeader) == log.size());
    // The native rollback had yet to run when the leader stopped.
    const auto pending = LoadFile(Wal(config, 4));
    const auto header = ChunkWalHeaderBytes(config.geometry.dims);
    assert(pending.size() > header);
    assert(ReadLe16(pending, header + 20U) == kWalFrameSharedDurability);
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kBefore);
    assert(recovered.GetBlockBits(4, 0) == kAbsent);
}

void TestCheckpointCoverage(const std::string& executable, bool failed_checkpoint) {
    test::ScopedTempDir dir("chunkdb-shared-log-checkpoint");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    assert(RunCrashChild(executable, dir.path(), failed_checkpoint ? "failed-checkpoint" : "checkpoint-reuse") == 86);
    const auto wal = Wal(config, 0);
    if (failed_checkpoint) {
        // Cover synced the older frame. Lose only the subsequent native appends.
        const auto log = LoadFile(Segment(config));
        const auto boundary = ChunkWalHeaderBytes(config.geometry.dims) + FirstFrameBytes(log, kSegmentHeader);
        assert(std::filesystem::file_size(wal) > boundary);
        std::filesystem::resize_file(wal, boundary);
    } else {
        // The new WAL used the same offsets after a successful checkpoint.
        assert(std::filesystem::remove(wal));
    }
    const auto check = [&](ChunkStore& store) {
        assert(store.GetBlockBits(0, 0) == (failed_checkpoint ? kBefore : kAfter));
        assert(store.GetBlockBits(1, 0) == (failed_checkpoint ? kAfter : kAbsent));
        assert(store.GetBlockBits(2, 0) == (failed_checkpoint ? kBefore : kAbsent));
    };
    {
        ChunkStore recovered(config);
        check(recovered);
    }
    ChunkStore reopened(config);
    check(reopened);
}

void TestCheckpointUnlinkCrash(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-shared-log-unlink-crash");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
    }
    const auto wal = Wal(config, 0);
    const auto old_wal = LoadFile(wal);
    assert(RunCrashChild(executable, dir.path(), "checkpoint-unlink") == 86);
    assert(!std::filesystem::exists(wal));
    const auto result = RunCrashChild(executable, dir.path(), "reuse-after-unlink");
    assert(result == 86 || result == 87);
    // Lose the new WAL name. The old entry can return only if the writer
    // never synced the directory between unlink and reuse of offset zero.
    assert(std::filesystem::remove(wal));
    if (result == 87) AtomicWrite(wal, old_wal, true, true);
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kAfter);
    assert(result == 86);
}

void TestFailedNativeSyncRedo(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-shared-log-writeback");
    const auto config = Config(std::filesystem::canonical(dir.path()));
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
    }
    const auto wal = Wal(config, 0);
    const auto prefix = std::filesystem::file_size(wal);
    {
        SmallSegments small;
        ChunkStore store(config);
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_BARRIER_FILE_SYNC_FAIL_ONCE", "1");
        MaintenanceTurn turn;
        store.SetBlockBits(1, 0, kAfter);
        turn.Wait();
        Refuses([&] { store.WalBarrier(); }, "FLUSH WAL sync failed");
    }
    const auto cut = LoadFile(Settled(config));
    const auto sealed = LoadFile(Segment(config));
    const auto cached = LoadFile(wal);
    assert(cached.size() > prefix);
    // Fail the native sync again during recovery, after the active segment
    // is synced. No part of the recovery cut may be published on failure.
    {
        const auto active = Segment(config, kSecondSegment);
        std::optional<txn_test::ScopedEnv> failure;
        SetFileSyncObserverForTests([&](const auto& path) {
            if (path == active) failure.emplace("CHUNKDB_FAILPOINT_FULL_SYNC_FILE_FAIL_ONCE", "1");
        });
        Refuses([&] { ChunkStore retry(config); }, wal.filename().string());
        SetFileSyncObserverForTests({});
        assert(failure && LoadFile(Settled(config)) == cut && LoadFile(Segment(config)) == sealed);
        assert(LoadFile(wal) == cached);
    }
    // The failed writeback left the expected bytes readable. Stop recovery
    // after rewriting that identical frame but before syncing it.
    assert(RunCrashChild(executable, dir.path(), "repair-range") == 86);
    assert(LoadFile(Settled(config)) == cut && LoadFile(Segment(config)) == sealed);
    assert(LoadFile(wal) == cached);
    // A second, cold restart sees only the old durable native prefix.
    std::filesystem::resize_file(wal, prefix);
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kBefore && recovered.GetBlockBits(1, 0) == kAfter);
    assert(LoadFile(wal) == cached && !std::filesystem::exists(Segment(config)));
}

void TestSettledPrefix(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-shared-log-settled-prefix");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
        auto state = store.ReadChunkState(0, 0);
        const auto expected = state.version;
        state.payload[0] = 2U;
        (void)store.WriteChunkState(0, 0, std::move(state), expected);
    }
    const auto old_size = std::filesystem::file_size(Segment(config));
    auto marker = LoadFile(Settled(config));
    assert(ReadLe64(marker, 32U) == old_size && ReadLe64(marker, 48U) != 0U);
    assert(RunCrashChild(executable, dir.path(), "settled-tail") == 86);
    const auto end = std::filesystem::file_size(Segment(config));
    assert(end > old_size && LoadFile(Settled(config)) == marker);
    assert(RunCrashChild(executable, dir.path(), "recover-and-crash") == 86);
    marker = LoadFile(Settled(config));
    assert(ReadLe64(marker, 32U) == end && ReadLe64(marker, 48U) == 0U);

    for (const bool clean : {false, true}) {
        ObserveRecovery observed;
        SetSharedDurabilityLogTestHook(&observed);
        unsigned native_syncs = 0U;
        SetFileSyncObserverForTests([&](const auto& path) {
            if (path.extension() == ".wal") ++native_syncs;
        });
        ChunkStore reopened(config);
        SetFileSyncObserverForTests({});
        SetSharedDurabilityLogTestHook(nullptr);
        assert(observed.start == end && observed.native_wals == (clean ? 0U : 2U));
        assert(native_syncs == 0U);
        assert(reopened.GetBlockBits(0, 0) == kAfter);
        assert(reopened.GetBlockBits(4, 0) == kAfter);
    }
}

void TestInvalidSettledPrefix() {
    test::ScopedTempDir dir("chunkdb-shared-log-invalid-settled");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, kBefore);
    }
    auto marker = LoadFile(Settled(config));
    assert(marker.size() == 60U);
    marker.back() ^= 1U;
    AtomicWrite(Settled(config), marker, true, true);
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors != 0U);
    assert(findings.str().find("invalid settled prefix record") != std::string::npos);
    Refuses([&] { ChunkStore store(config); }, "invalid settled prefix record");
    assert(LoadFile(Settled(config)) == marker);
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
    // Only an earlier build's rollback intent authorizes ignoring this damage.
    (void)test::LeaveEarlierBuildIntent(config.data_dir, Geometry(config.geometry), {0, 0}, /*committed=*/false, boundary);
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

// A conditional frame goes to the native WAL without shared redo. Recovery
// keeps it when it is whole and discards it when a crash lost its bytes.
void TestNativeConditionalTail(const std::string& executable) {
    for (const bool lost : {false, true}) {
        test::ScopedTempDir dir("chunkdb-shared-log-native-tail");
        const auto config = Config(dir.path());
        PrepareMarkedStore(config);
        assert(RunCrashChild(executable, dir.path(), "conditional-tail") == 86);
        assert(!std::filesystem::exists(ConditionalIntentDirectory(config.data_dir)));
        const auto wal = Wal(config, 0);
        const auto size = std::filesystem::file_size(wal);
        const auto boundary = ChunkWalHeaderBytes(config.geometry.dims) +
            FirstFrameBytes(LoadFile(Segment(config)), kSegmentHeader);
        assert(size > boundary);
        if (lost) ZeroBytes(wal, boundary, static_cast<std::size_t>(size - boundary));
        std::ostringstream findings;
        assert(VerifyDataDirectory(dir.path(), findings).errors == 0U);
        std::uint64_t synced = 0U;
        SetFileSyncObserverForTests([&](const auto& path) {
            if (path.filename() == wal.filename()) synced = std::filesystem::file_size(path);
        });
        ChunkStore recovered(config);
        SetFileSyncObserverForTests({});
        // Later shared redo starts at this end, so it is durable first.
        assert(synced == (lost ? boundary : size));
        assert(recovered.GetBlockBits(0, 0) == (lost ? kBefore : kAfter));
        assert(std::filesystem::file_size(wal) == (lost ? boundary : size));
    }
}

// A crashed process left a whole conditional frame without a sync in a table
// with native durability. Activation syncs it before a write acknowledged
// through the shared log can follow it.
void TestActivationSyncsEarlierNativeTail(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-shared-log-activation-tail");
    const auto config = Config(dir.path());
    auto catalog_config = CatalogConfigFromStoreConfig(config);
    catalog_config.shared_durability_log_for_new_tables = false;
    {
        TableCatalog catalog(catalog_config);
        const auto table = catalog.Create("alpha", config.geometry, catalog.default_options());
        table->Acquire()->store().SetBlockBits(0, 0, kBefore);
    }
    const auto wal = Wal(Config(dir.path() / "tables" / "alpha"), 0);
    const auto boundary = std::filesystem::file_size(wal);
    assert(RunCrashChild(executable, dir.path(), "catalog-conditional-tail") == 86);
    const auto size = std::filesystem::file_size(wal);
    assert(size > boundary);
    TableCatalog catalog(catalog_config);
    std::uint64_t synced = 0U;
    SetFileSyncObserverForTests([&](const auto& path) {
        if (path.filename() == wal.filename()) synced = std::filesystem::file_size(path);
    });
    assert(catalog.EnableFeature("shared_durability_log"));
    SetFileSyncObserverForTests({});
    assert(synced == size);
    const auto lease = catalog.Require("alpha")->Acquire();
    auto& store = lease->store();
    assert((store.features().incompat & kFeatureSharedDurabilityLog) != 0U);
    assert(store.GetBlockBits(0, 0) == kAfter);
    store.SetBlockBits(1, 0, kBefore);
    assert(store.GetBlockBits(1, 0) == kBefore);
}

void TestFullLengthTornGroup(const std::string& executable, bool tear_header) {
    test::ScopedTempDir dir("chunkdb-shared-log-torn-group");
    const auto config = Config(dir.path());
    {
        SmallSegments small(kPaddedSegmentTarget);
        PrepareMarkedStore(config, true);
    }
    assert(RunCrashChild(executable, dir.path(), "next-group") == 86);
    const auto segment = Segment(config);
    const auto log = LoadFile(segment);
    const auto second = NextGroup(log, kSegmentHeader);
    assert(NextGroup(log, second) < log.size() && log.size() == kPaddedSegmentTarget);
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
    assert(RunCrashChild(executable, dir.path(), "three-writes") == 86);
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
    {
        SmallSegments small(kPaddedSegmentTarget);
        PrepareMarkedStore(config, true);
    }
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
    auto read_only = config;
    read_only.access_mode = AccessMode::kReadOnly;
    Refuses([&] { ChunkStore reader(read_only); }, "last writer stopped without closing it");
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

void TestCatalogCrash(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-shared-log-catalog-crash");
    assert(RunCrashChild(executable, dir.path(), "catalog-acknowledged") == 86);
    const auto config = Config(dir.path() / "tables" / "world");
    assert(std::filesystem::remove(Wal(config, 0)));
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors == 0U);
    assert(findings.str().find("shared_durability_wal_repair_pending") != std::string::npos);
    assert(!std::filesystem::exists(Wal(config, 0)));
    TableCatalog recovered(CatalogConfigFromStoreConfig(Config(dir.path())));
    assert(recovered.Require("world")->Acquire()->store().GetBlockBits(0, 0) == kBefore);
}

void TestArchiveCrash(const std::string& executable, std::string_view point) {
    test::ScopedTempDir dir("chunkdb-shared-log-archive-crash");
    const auto root = std::filesystem::canonical(dir.path());
    assert(RunCrashChild(executable, root, "archive-" + std::string(point)) == 86);
    if (point == "acknowledged") {
        // Only the log was synced since the last seal.
        const auto world = Config(root / "source" / "tables" / "world");
        for (const auto x : {0, 4}) assert(std::filesystem::remove(Wal(world, x)));
    }
    const WorldBlocks written{{0, kBefore}, {4, kAfter}};
    std::uint64_t seal = 0U;
    {
        const auto catalog = OpenArchivedCatalog(ArchivedCatalogConfig(root));
        CheckWorld(*catalog, written);
        seal = ArchivePass(*catalog);
    }
    ExpectHealthyArchive(root);
    assert(RestoreArchiveSeal(root / "backup", root / "restored", root / "archive", seal).empty());
    CheckRestoredWorld(root / "restored", written);
}

void TestNativeConversionCrash(const std::string& executable, std::string_view point, bool decided, bool native) {
    test::ScopedTempDir dir("chunkdb-shared-log-native-conversion");
    SmallSegments small(kPaddedSegmentTarget);
    auto config = SharedCatalogConfig(Config(dir.path()));
    config.slot_sync_interval = std::chrono::hours(1);
    config.slot_sync_interval_explicit = true;
    const auto path = dir.path() / "tables/world";
    const auto pending = path / kNativeWalConversionFileName;
    StoreId epoch{};
    FeedPosition start{};
    FeedPosition through{};
    std::array<std::uint64_t, 4U> revisions{};
    const auto check_history = [&](Table& table) {
        auto history = table.ReadFeedArchive(start);
        assert(history.through() == through);
        const auto expect_bits = [](const auto& row, std::string_view expected) {
            assert(row.has_value() == !expected.empty());
            if (row) assert(row->size() == 1U && std::get<BitsValue>(row->front()).digits == expected);
        };
        const auto expect_change = [&](std::uint64_t revision, std::int64_t x, std::string_view before, std::string_view after) {
            const auto entry = history.Next();
            assert(entry && entry->kind == FeedEntry::Kind::kChange);
            assert((entry->position == FeedPosition{epoch, revision}));
            assert(entry->blocks.size() == 1U);
            const auto& block = entry->blocks.front();
            assert(block.x == x && block.y == 0);
            expect_bits(block.before, before);
            expect_bits(block.after, after);
        };
        expect_change(revisions[0], 0, {}, kBefore);
        expect_change(revisions[1], 0, kBefore, kAfter);
        expect_change(revisions[2], 4, {}, kBefore);
        expect_change(revisions[3], 4, kBefore, {});
        assert(!history.Next());
    };
    {
        TableCatalog catalog(config);
        (void)catalog.EnableFeature("feature_activation");
        (void)catalog.EnableFeature("catalog_revision");
        const auto table = catalog.Create("world", Config(path).geometry, config.default_options);
        epoch = table->store_id();
        start = table->CreateFeedSlot("consumer").position;
        {
            auto lease = table->Acquire();
            auto& store = lease->store();
            store.SetBlockBits(0, 0, kBefore);
            revisions[0] = store.GetChunkVersion(0, 0);
            store.CheckpointForTests(0, 0);  // Keep an archive from before conversion.
            store.SetBlockBits(0, 0, kAfter);
            revisions[1] = store.GetChunkVersion(0, 0);
            store.SetBlockBits(4, 0, kBefore);
            revisions[2] = store.GetChunkVersion(1, 0);
            store.UnsetBlock(4, 0);
            revisions[3] = store.GetChunkVersion(1, 0);
        }
        // Archive readers stop at the persisted slot frontier, even for
        // writes already acknowledged by fsync-wal.
        FeedSlotTestAccess::Sync(*table);
        through = {epoch, FeedSlotTestAccess::GetStatus(*table, "consumer").durable_watermark};
        assert(through.revision >= revisions.back());
        check_history(*table);
    }
    Refuses([&] { (void)Genesis(dir.path()); }, "requires native WAL tables");
    assert(RunCrashChild(executable, dir.path(), point) == 86);
    assert(std::filesystem::exists(pending) == decided);
    assert(((ReadStoreManifest(path)->features.incompat & kFeatureSharedDurabilityLog) == 0U) == native);
    assert(std::filesystem::is_directory(path / kSharedDurabilityDirectory));
    if (decided) {
        Refuses([&] { (void)Genesis(dir.path()); }, "native WAL conversion is pending");
        Refuses([&] { const TableCatalog refused(config); }, "native WAL conversion is pending");
    }
    ConvertToNativeWal(dir.path());
    const auto genesis = Genesis(dir.path());
    ConvertToNativeWal(dir.path());
    assert(Genesis(dir.path()) == genesis);
    assert(!std::filesystem::exists(pending) && !std::filesystem::exists(path / kSharedDurabilityDirectory));
    assert(!std::filesystem::exists(Wal(Config(path), 0)) && !std::filesystem::exists(Wal(Config(path), 4)));
    TableCatalog reopened(config);
    const auto table = reopened.Require("world");
    assert(table->store_id() == epoch && table->Info().options.durability_mode == DurabilityMode::kFsyncWal);
    {
        auto lease = table->Acquire();
        assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) == 0U);
        assert(lease->store().GetBlockBits(0, 0) == kAfter && lease->store().GetBlockBits(4, 0) == kAbsent);
        assert(lease->store().RetainedTombstoneCount() == 1U);
    }
    const auto slots = table->ListFeedSlots();
    assert(slots.size() == 1U && slots.front().name == "consumer" && slots.front().position == start);
    assert(slots.front().durable_watermark == through.revision);
    check_history(*table);
}

void TestOnlineActivationCrash(const std::string& executable) {
    for (std::string_view point : {kBeforeFirstActivationManifest, kBeforeActivationJournalRemoval, kActivationAcknowledged}) {
        test::ScopedTempDir dir("chunkdb-shared-log-online-activation-crash");
        auto config = CatalogConfigFromStoreConfig(Config(dir.path()));
        config.shared_durability_log_for_new_tables = false;
        const auto table_config = Config(dir.path() / "tables" / "alpha");
        const auto wal = Wal(table_config, 0);
        {
            TableCatalog catalog(config);
            for (const auto* name : {"alpha", "beta"}) {
                const auto table = catalog.Create(name, table_config.geometry, config.default_options);
                const auto lease = table->Acquire();
                assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) == 0U);
                lease->store().SetBlockBits(0, 0, kBefore);
            }
        }
        const auto native = LoadFile(wal);
        const auto header = ChunkWalHeaderBytes(table_config.geometry.dims);
        assert(native.size() > header && (ReadLe32(native, 16U) & kFeatureSharedDurabilityLog) == 0U);
        assert(RunCrashChild(executable, dir.path(), point) == 86);
        const auto pending = ReadFeatureActivationJournal(dir.path());
        if (point == kActivationAcknowledged) {
            assert(!pending);
            const auto appended = LoadFile(wal);
            assert(appended.size() > native.size() && std::equal(native.begin(), native.end(), appended.begin()));
            // Keep the native header and pre-activation frame. Model loss of
            // only the unsynced suffix that the shared log must recover.
            std::filesystem::resize_file(wal, native.size());
        } else {
            assert(pending && pending->feature == kFeatureSharedDurabilityLog && pending->tables.size() == 2U);
            for (const auto* name : {"alpha", "beta"}) {
                const auto manifest = ReadStoreManifest(dir.path() / "tables" / name);
                assert(manifest && ((manifest->features.incompat & kFeatureSharedDurabilityLog) != 0U) ==
                    (point == kBeforeActivationJournalRemoval));
            }
            if (point == kBeforeFirstActivationManifest) {
                // Owner admission runs before the constructor takes a writer lock.
                Refuses([&] { ChunkStore standalone(table_config); }, "catalog-owned table requires its checked directory admission");
                assert(std::filesystem::exists(Segment(table_config)));
            }
        }
        TableCatalog recovered(config);
        assert(!ReadFeatureActivationJournal(dir.path()));
        for (const auto* name : {"alpha", "beta"}) {
            const auto lease = recovered.Require(name)->Acquire();
            assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) != 0U);
            assert(lease->store().GetBlockBits(0, 0) == kBefore);
            const bool acknowledged = point == kActivationAcknowledged && std::string_view(name) == "alpha";
            assert(lease->store().GetBlockBits(1, 0) == (acknowledged ? kAfter : kAbsent));
        }
    }
}

void TestCrashDuringInitialPreparation(const std::string& executable, std::string_view point) {
    test::ScopedTempDir dir("chunkdb-shared-log-initial-padding-crash");
    const auto config = Config(dir.path());
    auto catalog_config = CatalogConfigFromStoreConfig(config);
    catalog_config.shared_durability_log_for_new_tables = false;
    const auto table_config = Config(dir.path() / "tables" / "alpha");
    {
        TableCatalog catalog(catalog_config);
        const auto table = catalog.Create("alpha", config.geometry, catalog.default_options());
        table->Acquire()->store().SetBlockBits(0, 0, kBefore);
    }
    assert(RunCrashChild(executable, dir.path(), point) == 86);
    assert(!ReadFeatureActivationJournal(dir.path()));
    const auto segment = Segment(table_config);
    if (point == kCrashDuringInitialPadding) {
        assert(!std::filesystem::exists(segment));
        const auto prefix = std::string(kSharedDurabilitySegment) + ".tmp.";
        unsigned temporaries = 0U;
        for (const auto& entry : std::filesystem::directory_iterator(segment.parent_path())) {
            assert(entry.path().filename().string().starts_with(prefix));
            assert(std::filesystem::file_size(entry.path()) == kSegmentHeader + (kPaddedSegmentTarget - kSegmentHeader) / 2U);
            ++temporaries;
        }
        assert(temporaries == 1U);
    } else {
        assert(std::filesystem::file_size(segment) == kPaddedSegmentTarget);
    }
    TableCatalog recovered(catalog_config);
    assert(!std::filesystem::exists(segment.parent_path()));
    const auto table = recovered.Require("alpha");
    {
        const auto lease = table->Acquire();
        assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) == 0U);
        assert(lease->store().GetBlockBits(0, 0) == kBefore);
    }
    SmallSegments small(kPaddedSegmentTarget);
    assert(recovered.EnableFeature("shared_durability_log"));
    assert(std::filesystem::file_size(segment) == kPaddedSegmentTarget);
}

void TestReclamationCrash(const std::string& executable, const char* point,
    bool native_durable, bool first_retired, bool first_unlinked, bool lose_successor_rename = false, bool trim_sealed = false) {
    test::ScopedTempDir dir("chunkdb-shared-log-retire-crash");
    const auto config = Config(dir.path());
    if (trim_sealed) {
        SmallSegments small(kPaddedSegmentTarget);
        PrepareMarkedStore(config, true);
        assert(std::filesystem::file_size(Segment(config)) == kPaddedSegmentTarget);
    } else PrepareMarkedStore(config);
    assert(RunCrashChild(executable, config.data_dir, point) == 86);
    const auto has_temporary = [&] {
        const auto prefix = std::string(kSecondSegment) + ".tmp.";
        for (const auto& entry : std::filesystem::directory_iterator(Segment(config).parent_path())) {
            if (entry.path().filename().string().starts_with(prefix)) {
                assert(std::filesystem::file_size(entry.path()) == kSmallSegmentTarget);
                return true;
            }
        }
        return false;
    };
    const bool crashed_before_rename = std::string_view(point) == kCrashBeforeSuccessorRename ||
        std::string_view(point) == kCrashDuringSuccessorPadding;
    assert(has_temporary() == crashed_before_rename);
    const auto marker = LoadFile(Settled(config));
    assert(ReadLe64(marker, 24U) == (first_retired ? 2U : 1U));
    assert(std::filesystem::exists(Segment(config)) == !first_unlinked);
    if (std::filesystem::exists(Segment(config, kSecondSegment))) {
        assert(std::filesystem::file_size(Segment(config, kSecondSegment)) == kSmallSegmentTarget);
        assert(ReadLe16(LoadFile(Segment(config, kSecondSegment)), 4U) == 3U);
        assert(!LegacySegmentHeaderMatches(config, kSecondSegment, 2U));
    }
    if (trim_sealed) {
        const auto extent = std::filesystem::file_size(Segment(config));
        assert(extent > kSegmentHeader && extent < kPaddedSegmentTarget && extent == ReadLe64(marker, 64U));
        assert(ReadLe16(LoadFile(Segment(config)), 4U) == 3U);
    } else if (std::filesystem::exists(Segment(config)))
        assert(LegacySegmentHeaderMatches(config, kSharedDurabilitySegment, 1U));
    if (lose_successor_rename) assert(std::filesystem::remove(Segment(config, kSecondSegment)));
    if (!native_durable) assert(std::filesystem::remove(Wal(config, 0)));
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors == 0U);
    assert((findings.str().find("shared_durability_wal_repair_pending") != std::string::npos) == !native_durable);
    {
        ChunkStore recovered(config);
        assert(!has_temporary());
        assert(recovered.GetBlockBits(0, 0) == kBefore);
        assert(std::filesystem::exists(Wal(config, 0)));
        if (ReadLe16(marker, 4U) == 2U) assert(!std::filesystem::exists(Segment(config)));
        else assert(!std::filesystem::exists(Segment(config, kSecondSegment)));
    }
    ChunkStore reopened(config);
    assert(reopened.GetBlockBits(0, 0) == kBefore);
}

void TestRedoAcrossSegments(const std::string& executable, bool checkpoint) {
    test::ScopedTempDir dir("chunkdb-shared-log-cross-segment");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    assert(RunCrashChild(executable, dir.path(), checkpoint ? "cross-segment-coverage" : "cross-segment") == 86);
    assert(std::filesystem::remove(Wal(config, 0)));
    assert(std::filesystem::remove(Wal(config, 4)));
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors == 0U);
    assert(findings.str().find("shared_durability_wal_repair_pending") != std::string::npos);
    assert(!std::filesystem::exists(Wal(config, 0)) && !std::filesystem::exists(Wal(config, 4)));
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kBefore);
    assert(recovered.GetBlockBits(1, 0) == kAfter);
    assert(recovered.GetBlockBits(4, 0) == kBefore);
    assert(!std::filesystem::exists(Segment(config)));
}

void TestRetirementWaitsForWriter(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-shared-log-retire-producer");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    assert(RunCrashChild(executable, dir.path(), "retire-with-writer") == 86);
    const auto marker = LoadFile(Settled(config));
    assert(ReadLe64(marker, 24U) == 2U && ReadLe64(marker, 32U) == kSegmentHeader);
    assert(std::filesystem::file_size(Segment(config, kSecondSegment)) > kSegmentHeader);
    assert(std::filesystem::exists(Segment(config)));
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors == 0U);
    assert(findings.str().find("shared_durability_wal_repair_pending") == std::string::npos);
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == kBefore && recovered.GetBlockBits(4, 0) == kAfter);
    const auto version = recovered.GetBlockWithVersion(4, 0).version;
    assert(version && *version <= ReadLe64(marker, 40U));
    assert(!std::filesystem::exists(Segment(config)));
}

void TestRefusesDamagedSegments(const std::string& executable, std::string_view damage) {
    test::ScopedTempDir dir("chunkdb-shared-log-segment-damage");
    const auto config = Config(dir.path());
    PrepareMarkedStore(config);
    const bool unpublished = damage == "unpublished-nonzero";
    assert(RunCrashChild(executable, dir.path(), unpublished
        ? "CHUNKDB_FAILPOINT_CRASH_SHARED_SUCCESSOR_SYNCED_ONCE" : "cross-segment") == 86);
    auto reason = "missing or non-plain path";
    if (damage == "active-missing") assert(std::filesystem::remove(Segment(config, kSecondSegment)));
    else if (damage == "sealed-missing") assert(std::filesystem::remove(Segment(config)));
    else if (damage == "sealed-short") {
        std::filesystem::resize_file(Segment(config), kSegmentHeader);
        reason = "sealed segment length mismatch";
    } else if (unpublished) {
        const auto successor = Segment(config, kSecondSegment);
        assert(std::filesystem::file_size(successor) == kSmallSegmentTarget);
        std::fstream output(successor, std::ios::in | std::ios::out | std::ios::binary);
        output.seekp(static_cast<std::streamoff>(kSegmentHeader));
        output.put('x');
        output.close();
        assert(output.good());
        reason = "unpublished successor is not empty";
    } else {
        const auto sealed = std::filesystem::file_size(Segment(config));
        const auto bytes = damage == "sealed-zeroed" ? sealed - kSegmentHeader : kGroupHeader;
        ZeroBytes(Segment(config), kSegmentHeader, static_cast<std::size_t>(bytes));
        reason = "damaged group in a sealed segment";
    }
    std::ostringstream findings;
    assert(VerifyDataDirectory(dir.path(), findings).errors != 0U);
    assert(findings.str().find(reason) != std::string::npos);
    Refuses([&] { ChunkStore store(config); }, reason);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--child") return CrashChild(argv[2], argv[3]);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        for (const auto scenario : {"synced", "torn", "coverage"}) TestCrash(argv[0], scenario);
        TestCatalogCrash(argv[0]);
        for (const auto* point : {"acknowledged", "AFTER_WAL_FLUSH", "AFTER_IMAGE_PUBLISH", "AFTER_WAL_RENAME"})
            TestArchiveCrash(argv[0], point);
        TestNativeConversionCrash(argv[0], "CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_AFTER_CHECKPOINT_ONCE", false, false);
        TestNativeConversionCrash(argv[0], "CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_AFTER_DECISION_ONCE", true, false);
        TestNativeConversionCrash(argv[0], "CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_AFTER_MANIFEST_RENAME_ONCE", true, true);
        TestNativeConversionCrash(argv[0], "CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_DURING_RETIRE_ONCE", true, true);
        TestOnlineActivationCrash(argv[0]);
        for (const auto* point : {kCrashDuringInitialPadding, kBeforeActivationDecision})
            TestCrashDuringInitialPreparation(argv[0], point);
        TestSurvivingOrphan(argv[0]);
        TestPendingNativeRollback(argv[0]);
        TestNativeConditionalTail(argv[0]);
        TestActivationSyncsEarlierNativeTail(argv[0]);
        TestRollbackCrash(argv[0]);
        for (const bool failed : {false, true}) TestCheckpointCoverage(argv[0], failed);
        TestFailedNativeSyncRedo(argv[0]);
        TestCheckpointUnlinkCrash(argv[0]);
        TestSettledPrefix(argv[0]);
        for (const bool tear_header : {false, true}) TestFullLengthTornGroup(argv[0], tear_header);
        for (const bool linked : {false, true}) TestCoalescedRedo(argv[0], linked);
        for (const auto* point : {kCrashBeforeSuccessorRename, kCrashDuringSuccessorPadding,
                 "CHUNKDB_FAILPOINT_CRASH_SHARED_SUCCESSOR_BEFORE_SYNC_ONCE",
                 "CHUNKDB_FAILPOINT_CRASH_SHARED_SUCCESSOR_SYNCED_ONCE",
                 "CHUNKDB_FAILPOINT_CRASH_SHARED_BEFORE_ROTATION_CUT_ONCE",
                 "CHUNKDB_FAILPOINT_CRASH_SHARED_ROTATION_CUT_BEFORE_SYNC_ONCE", kCrashAfterActivation})
            TestReclamationCrash(argv[0], point, false, false, false);
        TestReclamationCrash(argv[0], "CHUNKDB_FAILPOINT_CRASH_SHARED_SUCCESSOR_BEFORE_SYNC_ONCE", false, false, false, true);
        TestReclamationCrash(argv[0], kCrashAfterActivation, false, false, false, false, true);
        for (const auto* point : {"CHUNKDB_FAILPOINT_CRASH_SHARED_RETIREMENT_AFTER_NATIVE_SYNC_ONCE",
                 "CHUNKDB_FAILPOINT_CRASH_SHARED_BEFORE_RETIREMENT_CUT_ONCE"})
            TestReclamationCrash(argv[0], point, true, false, false);
        for (const auto* point : {"CHUNKDB_FAILPOINT_CRASH_SHARED_RETIREMENT_CUT_BEFORE_SYNC_ONCE", kCrashAfterRetirement})
            TestReclamationCrash(argv[0], point, true, true, false);
        TestReclamationCrash(argv[0], "CHUNKDB_FAILPOINT_CRASH_SHARED_RETIREMENT_AFTER_UNLINK_ONCE", true, true, true);
        TestReclamationCrash(argv[0], "CHUNKDB_FAILPOINT_CRASH_SHARED_RETIREMENT_UNLINK_SYNCED_ONCE", true, true, true);
        for (const bool checkpoint : {false, true}) TestRedoAcrossSegments(argv[0], checkpoint);
        TestRetirementWaitsForWriter(argv[0]);
        for (const auto damage : {"active-missing", "sealed-missing", "sealed-short", "sealed-damaged",
                 "sealed-zeroed", "unpublished-nonzero"})
            TestRefusesDamagedSegments(argv[0], damage);
    } else {
        TestConcurrentWriters();
        TestSingleWriterAndBarrier();
        TestLogSyncFailure();
        TestFailedCheckpointUnlinkSync();
        TestActivateAfterCheckpointUnlink();
        for (const auto outcome : {GroupOutcome::kSuccess, GroupOutcome::kSyncFailure, GroupOutcome::kRollbackFailure})
            TestQueuedGroups(outcome);
        TestAdmission();
        TestCatalogBackupAndRestore();
        TestArchiveOfMarkedTable();
        for (const bool relaxed : {false, true}) TestArchiveAcrossActivation(relaxed);
        TestConversionEndsArchiveChain();
        TestConversionOfRetainedSegmentsNeedsNewArchive();
        TestArchiveOfDroppedTableAfterActivation();
        TestReadOnlyOpenDuringWriterStart();
        TestCatalogRotationRetry();
        TestCatalogDiskPressureRetiresSmallSegment();
        TestCatalogQuotaTrimsPadding();
        TestActivationFailureDiscardsPreparation();
        TestCatalogDefaultReservationAndOptOut();
        TestForegroundEviction();
        TestOfflineVerifier();
        TestInvalidSettledPrefix();
        TestSegmentRetirement();
        TestSuccessorHeaderNoSpaceKeepsActiveSegment();
        for (const auto* fault : {"CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_PADDING_ENOSPC_ONCE",
                 "CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_PADDING_EDQUOT_ONCE"})
            TestSuccessorPaddingSpaceErrorRetiresWithGrowingSegment(fault);
        TestStaleReclamationSkipsNativeBarrier();
        TestWritersAndBarrierContinueDuringSuccessorPreparation();
        TestRotationHandsTurnToQueuedWriters();
        TestPaddedSegment();
        TestLegacySegmentZeroTailIsTorn();
        TestSmallLogCloseSyncsNativeWal();
        for (const auto* fault : {"CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_BEFORE_DIR_SYNC_FAIL_ONCE",
                 "CHUNKDB_FAILPOINT_SHARED_ROTATION_CUT_BEFORE_DIR_SYNC_FAIL_ONCE"})
            TestReclamationFailure(fault);
        for (const auto* fault : {"CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_DIR_SYNC_EIO_ONCE",
                 "CHUNKDB_FAILPOINT_SHARED_ROTATION_CUT_DIR_SYNC_EIO_ONCE", "CHUNKDB_FAILPOINT_BARRIER_FILE_SYNC_FAIL_ONCE"})
            TestReclamationFailure(fault, "FLUSH WAL sync failed");
        TestReclamationFailure("CHUNKDB_FAILPOINT_SHARED_RETIREMENT_CUT_DIR_SYNC_EIO_ONCE");
        TestReclamationFailure("CHUNKDB_FAILPOINT_SHARED_RETIREMENT_UNLINK_SYNC_FAIL_ONCE", "fail-closed", true);
        TestRetirementRetriesWithoutWrites("CHUNKDB_FAILPOINT_SHARED_RETIREMENT_CUT_BEFORE_DIR_SYNC_FAIL_ONCE", 2U);
        TestRetirementRetriesWithoutWrites("CHUNKDB_FAILPOINT_SHARED_RETIREMENT_UNLINK_FAIL_ONCE", 1U);
        TestRetirementRetriesWithoutWrites("CHUNKDB_FAILPOINT_SHARED_RETIREMENT_BEFORE_UNLINK_DIR_SYNC_FAIL_ONCE", 1U);
    }
}
