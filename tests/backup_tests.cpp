#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <fstream>
#include <future>
#include <mutex>
#include <sstream>
#include <map>
#include <memory>
#include <set>
#include "wal_writer.hpp"
#include "txn_history.hpp"
#include <thread>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <sys/stat.h>
#include <unistd.h>
#endif

#include "backup.hpp"
#include "backup_metadata_test_access.hpp"
#include "change_feed.hpp"
#include "checkpoint.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/logging.hpp"
#include "durability_io.hpp"
#include "feed_completion_test_access.hpp"
#include "feed_test_utils.hpp"
#include "feed_slot_records.hpp"
#include "shared_file_input.hpp"
#include "snapshot_generation.hpp"
#include "store_manifest.hpp"
#include "wal_replay.hpp"
#include "verify.hpp"
#include "directory_alias_test_utils.hpp"
#include "backup_windows_path.hpp"

namespace {
using namespace chunkdb;
using namespace std::chrono_literals;
using txn_test::CounterBits;
using txn_test::ReadCounter;
using txn_test::WriteCounter;
using txn_test::ScopedEnv;
using test::ScopedTempDir;

CatalogConfig Config(const std::filesystem::path& path, DurabilityMode mode = DurabilityMode::kRelaxed) {
    auto config = feed_test::Config(path);
    config.default_options.durability_mode = mode;
    config.default_options.wal_group_commit_updates = 64;
    return config;
}
template <typename F> std::string Error(F&& f) {
    try { f(); } catch (const std::exception& e) { return e.what(); }
    return {};
}
class Pause final : public BackupTestHook {
  public:
    explicit Pause(Point point, std::string_view table = {}) : point_(point), table_(table) {}
    void Run(Point point, std::string_view table, std::uint64_t revision) override {
        if (point != point_ || (!table_.empty() && table != table_)) return;
        std::unique_lock lock(mutex_);
        if (entered_) return;
        entered_ = true; revision_ = revision; cv_.notify_all();
        cv_.wait(lock, [&] { return released_; });
    }
    std::uint64_t Wait() {
        std::unique_lock lock(mutex_);
        assert(cv_.wait_for(lock, 10s, [&] { return entered_; }));
        return revision_;
    }
    void Release() { std::lock_guard lock(mutex_); released_ = true; cv_.notify_all(); }
  private:
    Point point_;
    std::string_view table_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool entered_ = false, released_ = false;
    std::uint64_t revision_ = 0;
};
ChunkState ReadBackup(const std::filesystem::path& root, std::string_view table, ChunkCoord coord) {
    const auto dir = root / "tables" / table;
    const auto manifest = *ReadStoreManifest(dir);
    const Geometry geometry(manifest.geometry, manifest.schema);
    ChunkState state{.version = 0, .payload = std::vector<std::uint8_t>(geometry.ChunkPayloadBytes()),
        .presence_bitmap = std::vector<std::uint8_t>(ChunkPresenceBitmapBytes(geometry)), .vars = {}};
    std::uint64_t schema = 0;
    const auto image = ChunkDataPath(dir, geometry, coord);
    if (std::filesystem::exists(image)) {
        auto parsed = ParseChunkImage(LoadFile(image), geometry, coord, manifest.store_id, manifest.features);
        state.version = parsed.revision; schema = parsed.schema_version;
        state.payload = std::move(parsed.payload); state.presence_bitmap = std::move(parsed.presence_bitmap); state.vars = std::move(parsed.vars);
    }
    const auto wal = ChunkWalPath(dir, geometry, coord);
    if (std::filesystem::exists(wal)) {
        const auto replay = ReplayWal(LoadFile(wal), geometry, coord, manifest.store_id, manifest.features,
            state.version, schema, &state.payload, &state.presence_bitmap, &state.vars);
        assert((replay.torn_creation || replay.replayable) &&
            (!replay.tail_truncated_or_corrupt || replay.stopped_at_crash_tail) && replay.vars_problem.empty());
        state.version = std::max(state.version, replay.revision);
    }
    return state;
}
void CrcChunks() {
    const std::string text = "123456789";
    const auto* data = reinterpret_cast<const std::uint8_t*>(text.data());
    assert(Crc32(data, text.size()) == 0xcbf43926U);
    assert(Crc32Extend(0, nullptr, 0) == 0U);
    for (std::size_t split = 0; split <= text.size(); ++split) {
        const auto first = Crc32Extend(0, data, split);
        assert(Crc32Extend(first, nullptr, 0) == first);
        assert(Crc32Extend(first, data + split, text.size() - split) == Crc32(data, text.size()));
    }
}

void RetainedIdentityCutAndRestore() {
    ScopedTempDir temporary("chunkdb-backup-retained-identity");
    const auto root = std::filesystem::canonical(temporary.path());
    TableCatalog catalog(Config(root / "source"));
    (void)feed_test::CreateDefault(catalog);
    auto lease = catalog.Find("default")->Acquire();
    auto& store = lease->store();
    WriteCounter(store, {0, 0}, 7U);
    store.CheckpointForTests(0, 0);
    store.UnsetBlock(0, 0);
    const auto retained = store.ReadChunkState(0, 0);
    store.CheckpointForTests(0, 0);
    assert(retained.written && retained.version != 0U && retained.commit_time_ms != 0U);
    assert(!std::filesystem::exists(ChunkDataPath(store.data_dir(), store.geometry(), {0, 0})));
    assert(!std::filesystem::exists(ChunkWalPath(store.data_dir(), store.geometry(), {0, 0})));
    Pause pause(BackupTestHook::Point::kBeforeCopy);
    catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    (void)pause.Wait();
    WriteCounter(store, {0, 0}, 9U);
    store.UnsetBlock(0, 0);
    store.CheckpointForTests(0, 0);
    const auto source_log = LargeChunkDirectory(store.data_dir(), {0, 0}) / kChunkIndexFileName;
    const auto source_size = std::filesystem::file_size(source_log);
    pause.Release();
    const auto result = backup.get();
    catalog.SetBackupHookForTests(nullptr);
    const auto backup_table = root / "backup/tables/default";
    const auto backup_log = LargeChunkDirectory(backup_table, {0, 0}) / kChunkIndexFileName;
    assert(std::filesystem::file_size(backup_log) < source_size);
    const auto record = ReadBackupRecord(root / "backup");
    ValidateBackupInventory(root / "backup", record);
    assert(result.tables[0].revision == retained.version);
    RestoreBackup(root / "backup", root / "restored");
    TableCatalog restored(Config(root / "restored"));
    auto restored_lease = restored.Find("default")->Acquire();
    const auto state = restored_lease->store().ReadChunkState(0, 0);
    assert(state.written && state.version == retained.version && state.commit_time_ms == retained.commit_time_ms);
    assert(restored_lease->store().HasWrittenChunkIdentities());
    assert(restored_lease->store().store_id() != store.store_id());
    restored_lease->store().SetBlockBits(0, 0, CounterBits(11U));
    assert(ReadCounter(restored_lease->store(), {0, 0}) == 11U);
    const auto manifest = *ReadStoreManifest(backup_table);
    const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
    auto payload = std::vector<std::uint8_t>(geometry.ChunkPayloadBytes(), 0U);
    auto presence = std::vector<std::uint8_t>(ChunkPresenceBitmapBytes(geometry), 0U);
    payload[0] = 7U;
    presence[0] = 1U;
    const auto image = ChunkDataPath(backup_table, geometry, {0, 0});
    AtomicWrite(image, SerializeChunkImage(geometry, {0, 0}, payload, presence,
        CheckpointCompression::kNone, retained.version, retained.commit_time_ms, manifest.store_id), true, true);
    auto overlap = record;
    overlap.files.push_back(InspectBackupFile(root / "backup", image.lexically_relative(root / "backup")));
    AtomicWrite(root / "backup" / kBackupMarkerName, SerializeBackupRecord(overlap), true, true);
    assert(!Error([&] { ValidateBackupInventory(root / "backup", overlap); }).empty());
    assert(!Error([&] { RestoreBackup(root / "backup", root / "overlap"); }).empty());
    assert(!std::filesystem::exists(root / "overlap"));
    std::filesystem::remove(image);
    AtomicWrite(root / "backup" / kBackupMarkerName, SerializeBackupRecord(record), true, true);
    auto corrupt = LoadFile(backup_log);
    corrupt.back() ^= 1U;
    AtomicWrite(backup_log, corrupt, true, true);
    auto damaged = record;
    for (auto& file : damaged.files)
        if (file.relative_path == std::filesystem::path("tables/default/L_0_0/chunkdb.index"))
            file = InspectBackupFile(root / "backup", file.relative_path);
    AtomicWrite(root / "backup" / kBackupMarkerName, SerializeBackupRecord(damaged), true, true);
    assert(!Error([&] { RestoreBackup(root / "backup", root / "damaged"); }).empty());
    assert(!std::filesystem::exists(root / "damaged"));
}

void FailedIndexRefusesBackup() {
    ScopedTempDir temporary("chunkdb-backup-failed-coordinate-index");
    const auto root = std::filesystem::canonical(temporary.path());
    TableCatalog catalog(Config(root / "source"));
    (void)feed_test::CreateDefault(catalog);
    auto lease = catalog.Find("default")->Acquire();
    auto& store = lease->store();
    WriteCounter(store, {0, 0}, 7U);
    store.CheckpointForTests(0, 0);
    store.UnsetBlock(0, 0);
    store.WalBarrier();
    SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == store.data_dir()) throw std::runtime_error("injected retained inventory sync outcome");
    });
    const auto failure = Error([&] { store.CheckpointForTests(0, 0); });
    SetDirectorySyncObserverForTests({});
    assert(failure.find("injected retained inventory sync outcome") != std::string::npos);
    assert(Error([&] { (void)catalog.BackupTo(root / "backup", {}); }).find("failed coordinate index") != std::string::npos);
    assert(!std::filesystem::exists(root / "backup" / kBackupMarkerName));
}

void CancelBetweenBoundedWalReplayReads() {
    ScopedTempDir temporary("chunkdb-backup-cancel-streaming-wal");
    const auto root = std::filesystem::canonical(temporary.path());
    TableCatalog catalog(Config(root / "source"));
    (void)feed_test::CreateDefault(catalog);
    catalog.ChangeColumns("default", [](const TableSchema& schema) {
        return AddColumn(schema, {.id = 0U, .name = "data", .type = {ColumnKind::kBytes, 1024U * 1024U},
            .nullable = true, .default_value = {}});
    });
    {
        auto lease = catalog.Find("default")->Acquire();
        (void)lease->store().SetBlock(0, 0, {{"data", BytesValue{std::vector<std::uint8_t>(512U * 1024U, 7U)}}}, {});
    }
    class ReadPause final : public BackupTestHook {
      public:
        void Run(Point point, std::string_view, std::uint64_t) override {
            if (point != Point::kBeforeWalReplayRead) return;
            std::unique_lock lock(mutex_);
            if (++reads_ != 8U) return;
            entered_ = true;
            condition_.notify_all();
            condition_.wait(lock, [&] { return released_; });
        }
        void Wait() {
            std::unique_lock lock(mutex_);
            assert(condition_.wait_for(lock, 10s, [&] { return entered_; }));
        }
        void Release() { std::lock_guard lock(mutex_); released_ = true; condition_.notify_all(); }
        std::size_t reads() { std::lock_guard lock(mutex_); return reads_; }
      private:
        std::mutex mutex_;
        std::condition_variable condition_;
        std::size_t reads_ = 0U;
        bool entered_ = false, released_ = false;
    } pause;
    std::stop_source cancellation;
    catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] {
        return Error([&] { (void)catalog.BackupTo(root / "backup", {.cancelled = cancellation.get_token()}); });
    });
    pause.Wait();
    assert(cancellation.request_stop());
    pause.Release();
    assert(backup.get().find("backup cancelled") != std::string::npos);
    catalog.SetBackupHookForTests(nullptr);
    assert(pause.reads() == 8U);
    assert(!std::filesystem::exists(root / "backup" / kBackupMarkerName));
}
void CutAndProgress(DurabilityMode mode) {
    ScopedTempDir temp("chunkdb-backup-cut");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source", target = root / "backup";
    TableCatalog catalog(Config(source, mode));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto slot = table->CreateFeedSlot("reader", false, {}, "alice");
    auto lease = table->Acquire();
    auto& store = lease->store();
    WriteCounter(store, {0, 0}, 11); store.CheckpointForTests(0, 0);
    WriteCounter(store, {1, 0}, 22);  // cached batch must be flushed before linking
    const auto before = store.GetChunkVersion(1, 0);
    Pause pause(BackupTestHook::Point::kAfterCut);
    catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(target, {}); });
    const auto cut = pause.Wait();
    assert(cut >= before);
    auto writer = std::async(std::launch::async, [&] { WriteCounter(store, {0, 0}, 33); WriteCounter(store, {2, 0}, 44); });
    assert(writer.wait_for(10s) == std::future_status::ready); writer.get();
    store.CheckpointForTests(0, 0);  // deferred while the backup owns maintenance
    const auto image = ChunkDataPath(store.data_dir(), store.geometry(), {0, 0});
    assert(ParseChunkImage(LoadFile(image), store.geometry(), {0, 0}, slot.position.epoch, ReadStoreManifest(store.data_dir())->features).revision <= cut);
    pause.Release();
    const auto result = backup.get(); catalog.SetBackupHookForTests(nullptr);
    assert(result.tables.size() == 1U && result.tables[0].revision == cut && result.files_count > 4U && result.bytes > 0U);
    const auto record = ReadBackupRecord(target); ValidateBackupInventory(target, record);
    assert(txn_test::CounterOf(ReadBackup(target, "default", {0, 0})) == 11U);
    assert(txn_test::CounterOf(ReadBackup(target, "default", {1, 0})) == 22U);
    assert(txn_test::CounterOf(ReadBackup(target, "default", {2, 0})) == 0U);
    const auto slots = *ReadFeedSlotRecords(target / "tables/default", slot.position.epoch);
    assert(slots.slots.size() == 1U && slots.slots[0].name == "reader" && slots.durable_watermark <= cut);
    assert(slots.slots[0].owner == "alice");
    assert(!std::filesystem::exists(target / "tables/default" / kFeedArchiveDirName));
    // A later checkpoint retries the deferred image replacement and preserves the live write.
    store.CheckpointForTests(0, 0);
    assert(ParseChunkImage(LoadFile(image), store.geometry(), {0, 0}, slot.position.epoch, ReadStoreManifest(store.data_dir())->features).revision > cut);
    assert(ReadCounter(store, {0, 0}) == 33U);
    assert(!Error([&] { TableCatalog refused(Config(target)); }).empty());
    auto direct = txn_test::Config(target / "tables/default", mode);
    assert(!Error([&] { ChunkStore refused(direct); }).empty());
    RestoreBackup(target, root / "restored");
    std::ostringstream verification;
    assert(VerifyDataDirectory(root / "restored", verification).errors == 0U);
    TableCatalog restored(Config(root / "restored", mode));
    auto restored_table = restored.Find("default");
    assert(restored_table->Info().store_id != slot.position.epoch);
    assert(restored_table->ListFeedSlots().front().owner == "alice"); // The slot keeps its owner.
    auto restored_lease = restored_table->Acquire();
    assert(ReadCounter(restored_lease->store(), {0, 0}) == 11U);
    assert(ReadCounter(restored_lease->store(), {1, 0}) == 22U);
    assert(ReadCounter(restored_lease->store(), {2, 0}) == 0U);
}
void AcknowledgedLoad(DurabilityMode mode) {
    ScopedTempDir temp("chunkdb-backup-load");
    const auto root = std::filesystem::canonical(temp.path());
    auto config = Config(root / "source", mode);
    config.default_options.checkpoint_update_interval = 2;
    config.default_options.checkpoint_wal_bytes = 1024;
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    (void)catalog.Create("a", txn_test::Config({}).geometry, config.default_options);
    (void)catalog.Create("b", txn_test::Config({}).geometry, config.default_options);
    class LoadHook final : public BackupTestHook {
      public:
        void Run(Point point, std::string_view table, std::uint64_t revision) override {
            if (point == Point::kAfterCut) {
                std::lock_guard lock(mutex); cuts[std::string(table)] = revision; cv.notify_all();
            }
            copy.Run(point, table, revision);
        }
        void AwaitCut(const std::string& table) {
            std::unique_lock lock(mutex); assert(cv.wait_for(lock, 20s, [&] { return cuts.contains(table); }));
        }
        std::mutex mutex; std::condition_variable cv;
        std::map<std::string, std::uint64_t> cuts;
        Pause copy{Point::kBeforeCopy};
    } hook;
    catalog.SetBackupHookForTests(&hook);
    struct Ack { ChunkCoord coord; ChunkState state; };
    struct Writer { std::string name; std::vector<Ack> acknowledged; std::promise<void> started; std::future<void> done; };
    std::array<Writer, 3> writers;
    const std::array<std::string, 3> names{"default", "a", "b"};
    for (std::size_t i = 0; i < writers.size(); ++i) {
        auto& writer = writers[i]; writer.name = names[i];
        writer.done = std::async(std::launch::async, [&writer, &catalog, &hook] {
            const auto table = catalog.Find(writer.name);
            for (std::uint32_t value = 1; value <= 20; ++value) {
                if (value == 6) { writer.started.set_value(); hook.AwaitCut(writer.name); }
                auto lease = table->Acquire(); auto& store = lease->store();
                const auto note = [&](ChunkCoord coord) { writer.acknowledged.push_back({coord, store.ReadChunkState(coord.x, coord.y)}); };
                WriteCounter(store, {0, 0}, value); note({0, 0});
                const auto column = store.geometry().layout().schema().columns[0].name;
                const auto conditional = store.SetBlock(4, 0, {{column, BitsValue{CounterBits(value + 100)}}}, store.GetChunkVersion(1, 0));
                assert(conditional.ok); note({1, 0});
                auto whole = store.ReadChunkState(2, 0); txn_test::SetCounter(&whole, value + 200);
                (void)store.SetChunkStateBytes(2, 0, whole.payload, whole.presence_bitmap); note({2, 0});
                auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
                std::vector<TxnChunkWrite> writes;
                for (const ChunkCoord coord : {ChunkCoord{0, 0}, ChunkCoord{1, 0}}) {
                    auto state = store.ReadChunkStateAt(*snapshot, coord.x, coord.y);
                    txn_test::SetCounter(&state, value + 300);
                    writes.push_back({.coord = coord, .state = std::move(state)});
                }
                (void)store.CommitTransaction(*snapshot, {}, std::move(writes)); note({0, 0}); note({1, 0});
                WriteCounter(store, {3, 0}, value); note({3, 0});
                store.UnsetBlock(12, 0); note({3, 0}); store.CheckpointForTests(3, 0);
                if (value >= 6) { WriteCounter(store, {4, 0}, value + 400); note({4, 0}); }
            }
            auto lease = table->Acquire(); auto& store = lease->store();
            assert(store.RuntimeStats().checkpoints > 0U);
            assert(store.RuntimeStats().empty_chunk_gcs > 0U);
        });
    }
    for (auto& writer : writers) writer.started.get_future().wait();
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    hook.copy.Wait();
    for (auto& writer : writers) { assert(writer.done.wait_for(20s) == std::future_status::ready); writer.done.get(); }
    hook.copy.Release(); const auto result = backup.get(); catalog.SetBackupHookForTests(nullptr);
    assert(result.tables.size() == writers.size());
    RestoreBackup(root / "backup", root / "restored");
    std::ostringstream report; assert(VerifyDataDirectory(root / "restored", report).errors == 0U);
    TableCatalog restored(Config(root / "restored", mode));
    for (const auto& writer : writers) {
        const auto cut = std::find_if(result.tables.begin(), result.tables.end(), [&](const auto& t) { return t.name == writer.name; });
        assert(cut != result.tables.end());
        std::map<std::pair<std::int64_t, std::int64_t>, ChunkState> expected;
        bool later = false;
        for (const auto& ack : writer.acknowledged) {
            if (ack.state.version <= cut->revision) expected[{ack.coord.x, ack.coord.y}] = ack.state;
            else later = true;
        }
        assert(later && expected.size() == 4U);
        std::printf("backup load mode=%s table=%s acknowledged=%zu cut=%llu verified_chunks=5\n",
            DurabilityModeName(mode), writer.name.c_str(), writer.acknowledged.size(), static_cast<unsigned long long>(cut->revision));
        auto restored_table = restored.Find(writer.name);
        assert(restored_table->Info().store_id != cut->epoch);
        auto lease = restored_table->Acquire();
        for (std::int64_t x = 0; x <= 4; ++x) {
            const auto actual = lease->store().ReadChunkState(x, 0);
            const auto state = expected.find({x, 0});
            if (state == expected.end()) assert(!ChunkPresent(actual.presence_bitmap));
            else assert(actual.payload == state->second.payload && actual.presence_bitmap == state->second.presence_bitmap && actual.vars == state->second.vars);
        }
    }
}
void CopyReleasesHoldsAndBusy() {
    ScopedTempDir temp("chunkdb-backup-copy");
    const auto root = std::filesystem::canonical(temp.path());
    TableCatalog catalog(Config(root / "source"));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    { auto lease = table->Acquire(); WriteCounter(lease->store(), {0, 0}, 7); }
    Pause pause(BackupTestHook::Point::kBeforeCopy); catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    pause.Wait();
    bool busy = false;
    try { (void)catalog.BackupTo(root / "other", {}); } catch (const BackupBusyError&) { busy = true; }
    assert(busy && !std::filesystem::exists(root / "other"));
    auto ddl = std::async(std::launch::async, [&] {
        TableOptionsUpdate options;
        options.checkpoint_update_interval = 1U;
        catalog.SetOptions("default", options);
        auto reopened = catalog.Find("default");
        (void)reopened->CreateFeedSlot("after");
        auto lease = reopened->Acquire(); WriteCounter(lease->store(), {0, 0}, 9); lease->store().CheckpointForTests(0, 0);
    });
    assert(ddl.wait_for(10s) == std::future_status::ready); ddl.get();
    pause.Release(); (void)backup.get(); catalog.SetBackupHookForTests(nullptr);
    assert(txn_test::CounterOf(ReadBackup(root / "backup", "default", {0, 0})) == 7U);
}
void TargetAndCancellation() {
    ScopedTempDir temp("chunkdb-backup-target");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    TableCatalog catalog(Config(source));
    (void)feed_test::CreateDefault(catalog);
    assert(!Error([&] { (void)catalog.BackupTo(source / "nested", {}); }).empty());
    assert(!std::filesystem::exists(source / "nested"));
    const auto occupied = root / "occupied";
    std::filesystem::create_directory(occupied); std::ofstream(occupied / "keep") << "foreign";
    assert(!Error([&] { (void)catalog.BackupTo(occupied, {}); }).empty());
    assert(LoadFile(occupied / "keep") == std::vector<std::uint8_t>({'f','o','r','e','i','g','n'}));
    std::stop_source early; early.request_stop();
    assert(!Error([&] { (void)catalog.BackupTo(root / "early", {.cancelled = early.get_token()}); }).empty());
    assert(!std::filesystem::exists(root / "early"));
    Pause pause(BackupTestHook::Point::kBeforeCopy); catalog.SetBackupHookForTests(&pause);
    std::stop_source cancel;
    auto backup = std::async(std::launch::async, [&] { return Error([&] { (void)catalog.BackupTo(root / "cancelled", {.cancelled = cancel.get_token()}); }); });
    pause.Wait(); cancel.request_stop(); pause.Release(); assert(backup.get().find("cancelled") != std::string::npos);
    catalog.SetBackupHookForTests(nullptr);
    assert(std::filesystem::exists(root / "cancelled" / kBackupIncompleteName));
    assert(!std::filesystem::exists(root / "cancelled" / kBackupMarkerName));
    (void)catalog.BackupTo(root / "later", {});
}
class CompletionWaitNotice final : public BackupTestHook {
  public:
    void Run(Point point, std::string_view, std::uint64_t revision) override {
        if (point == Point::kWaitingForCompletion) entered_.set_value(revision);
    }
    std::uint64_t Wait(ChunkStore& store) {
        auto cut = entered_.get_future();
        assert(cut.wait_for(10s) == std::future_status::ready);
        FeedTestAccess::SynchronizeCompletionWait(store);
        return cut.get();
    }
  private:
    std::promise<std::uint64_t> entered_;
};
void CompletionWaitSleepsUntilCancelOrWrite() {
    ScopedTempDir temp("chunkdb-backup-completion-wait");
    const auto root = std::filesystem::canonical(temp.path());
    TableCatalog catalog(Config(root / "source", DurabilityMode::kFsyncWal));
    (void)feed_test::CreateDefault(catalog);
    auto lease = catalog.Find("default")->Acquire();
    auto& store = lease->store();
    WriteCounter(store, {0, 0}, 1);
    auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
    auto state = store.ReadChunkStateAt(*snapshot, 0, 0);
    txn_test::SetCounter(&state, 2);
    std::vector<TxnChunkWrite> writes{{.coord = {0, 0}, .state = std::move(state)}};
    constexpr auto point = TxnPausePoint::kBeforePostCommitOutcome;
    store.ArmTxnPauseForTests(point);
    auto transaction = std::async(std::launch::async, [&] {
        return store.CommitTransaction(*snapshot, {}, std::move(writes));
    });
    assert(store.WaitForTxnPauseForTests(point));

    CompletionWaitNotice cancelled_wait;
    catalog.SetBackupHookForTests(&cancelled_wait);
    std::stop_source cancel;
    auto cancelled = std::async(std::launch::async, [&] {
        return Error([&] { (void)catalog.BackupTo(root / "cancelled", {.cancelled = cancel.get_token()}); });
    });
    const auto cancelled_cut = cancelled_wait.Wait(store);
    cancel.request_stop();
    assert(cancelled.wait_for(10s) == std::future_status::ready);
    assert(cancelled.get() == "backup cancelled");
    assert(std::filesystem::exists(root / "cancelled" / kBackupIncompleteName));
    assert(!std::filesystem::exists(root / "cancelled" / kBackupMarkerName));

    CompletionWaitNotice completed_wait;
    catalog.SetBackupHookForTests(&completed_wait);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "later", {}); });
    const auto completed_cut = completed_wait.Wait(store);
    store.ResumeTxnForTests(point);
    assert(backup.wait_for(10s) == std::future_status::ready);
    const auto result = backup.get();
    catalog.SetBackupHookForTests(nullptr);
    const auto committed = transaction.get();
    assert(cancelled_cut >= committed && completed_cut >= committed);
    assert(result.tables.size() == 1U && result.tables[0].revision == completed_cut);
    assert(txn_test::CounterOf(ReadBackup(root / "later", "default", {0, 0})) == 2U);
}
void CompletionAndPoison() {
    ScopedTempDir temp("chunkdb-backup-completion");
    const auto root = std::filesystem::canonical(temp.path());
    TableCatalog catalog(Config(root / "source", DurabilityMode::kFsyncWal));
    (void)feed_test::CreateDefault(catalog);
    auto lease = catalog.Find("default")->Acquire(); auto& store = lease->store();
    WriteCounter(store, {0, 0}, 1);
    auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
    auto state = store.ReadChunkStateAt(*snapshot, 0, 0); txn_test::SetCounter(&state, 2);
    std::vector<TxnChunkWrite> writes{{.coord = {0, 0}, .state = std::move(state)}};
    store.ArmTxnPauseForTests(TxnPausePoint::kBeforePostCommitOutcome);
    ScopedEnv failure("CHUNKDB_FAILPOINT_TXN_COMMIT_INTENT_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", "1");
    auto transaction = std::async(std::launch::async, [&] { return Error([&] { (void)store.CommitTransaction(*snapshot, {}, std::move(writes)); }); });
    assert(store.WaitForTxnPauseForTests(TxnPausePoint::kBeforePostCommitOutcome));
    // The sync failure fences the table before the transaction returns its
    // unknown outcome and before a backup can wait for or copy that cut.
    assert(ReadCounter(store, {0, 0}) == 2U);
    assert(Error([&] { WriteCounter(store, {1, 0}, 99); }).find("fail-closed") != std::string::npos);
    assert(Error([&] { (void)catalog.BackupTo(root / "poisoned", {}); }).find("fail-closed") != std::string::npos);
    assert(std::filesystem::exists(root / "poisoned" / kBackupIncompleteName));
    store.ResumeTxnForTests(TxnPausePoint::kBeforePostCommitOutcome);
    assert(transaction.get().find("may or may not be applied") != std::string::npos);
    assert(!std::filesystem::exists(root / "poisoned" / kBackupMarkerName));
}
// A commit held after its outcome is settled, with its committed intent still on
// disk, does not hold a backup: the backup carries the commit's frames without the
// intent, and the restored table holds the committed state at the commit's version.
void CommitBeforeIntentRemoval() {
    ScopedTempDir temp("chunkdb-backup-commit-intent");
    const auto root = std::filesystem::canonical(temp.path());
    TableCatalog catalog(Config(root / "source", DurabilityMode::kFsyncWal));
    (void)feed_test::CreateDefault(catalog);
    std::uint64_t version = 0U;
    {
        auto lease = catalog.Find("default")->Acquire(); auto& store = lease->store();
        WriteCounter(store, {0, 0}, 1);
        auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
        auto first = store.ReadChunkStateAt(*snapshot, 0, 0); txn_test::SetCounter(&first, 2);
        auto second = store.ReadChunkStateAt(*snapshot, 1, 0); txn_test::SetCounter(&second, 3);
        std::vector<TxnChunkWrite> writes{{.coord = {0, 0}, .state = std::move(first)}, {.coord = {1, 0}, .state = std::move(second)}};
        constexpr auto point = TxnPausePoint::kBeforePostCommitCheckpoints;
        store.ArmTxnPauseForTests(point);
        auto transaction = std::async(std::launch::async, [&] { return store.CommitTransaction(*snapshot, {}, std::move(writes)); });
        assert(store.WaitForTxnPauseForTests(point));
        version = store.GetChunkVersion(0, 0);
        assert(version > 0U && store.GetChunkVersion(1, 0) == version);
        assert(std::filesystem::exists(TxnIntentPath(store.data_dir(), version)));
        auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
        const bool finished = backup.wait_for(30s) == std::future_status::ready;
        store.ResumeTxnForTests(point);
        assert(finished);
        const auto result = backup.get();
        assert(result.tables.size() == 1U && result.tables[0].revision >= version);
        assert(transaction.get() == version);
        assert(!std::filesystem::exists(TxnIntentPath(store.data_dir(), version)));
    }
    assert(!std::filesystem::exists(TxnIntentPath(root / "backup" / "tables" / "default", version)));
    RestoreBackup(root / "backup", root / "restored");
    std::ostringstream report;
    assert(VerifyDataDirectory(root / "restored", report).errors == 0U);
    assert(report.str().find("txn_") == std::string::npos);
    TableCatalog restored(Config(root / "restored", DurabilityMode::kFsyncWal));
    auto restored_lease = restored.Find("default")->Acquire();
    auto& restored_store = restored_lease->store();
    assert(ReadCounter(restored_store, {0, 0}) == 2U && ReadCounter(restored_store, {1, 0}) == 3U);
    assert(restored_store.GetChunkVersion(0, 0) == version && restored_store.GetChunkVersion(1, 0) == version);
}
void FailedGenerationAndEmptyCatalog() {
    ScopedTempDir temp("chunkdb-backup-generation");
    const auto root = std::filesystem::canonical(temp.path());
    TableCatalog catalog(Config(root / "source"));
    (void)feed_test::CreateDefault(catalog);
    {
        auto lease = catalog.Find("default")->Acquire(); auto& store = lease->store();
        store.SetSnapshotGenerationLingerForTests(0, 0);
        ScopedEnv failure("CHUNKDB_FAILPOINT_SNAPSHOT_GENERATION_END_FAIL_ONCE", "1");
        WriteCounter(store, {0, 0}, 1);
        (void)Error([&] { store.WalBarrier(); });
        assert((store.SnapshotGenerationForTests() & 1U) != 0U);
        assert(Error([&] { (void)catalog.BackupTo(root / "failed", {}); }).find("snapshot") != std::string::npos);
    }
    catalog.Drop("default");
    const auto result = catalog.BackupTo(root / "empty", {});
    assert(result.tables.empty()); ValidateBackupInventory(root / "empty", ReadBackupRecord(root / "empty"));
}
void SaveBytes(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
    std::filesystem::create_directories(path.parent_path());
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    out.close(); assert(out);
}
void ColdRecovery(unsigned defect) {
    ScopedTempDir temp("chunkdb-backup-cold");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    auto config = Config(source, DurabilityMode::kFsyncWal);
    config.shared_durability_log_for_new_tables = false;
    std::filesystem::path wal;
    std::uint64_t boundary = 0, version = 0;
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        auto lease = catalog.Find("default")->Acquire(); auto& store = lease->store();
        WriteCounter(store, {0, 0}, 11); store.WalBarrier();
        wal = ChunkWalPath(store.data_dir(), store.geometry(), {0, 0}); boundary = std::filesystem::file_size(wal);
        WriteCounter(store, {0, 0}, 22); store.WalBarrier(); version = store.GetChunkVersion(0, 0);
    }
    auto bytes = LoadFile(wal);
    if (defect == 0) { bytes.pop_back(); SaveBytes(wal, bytes); }
    if (defect == 1) { bytes.resize(kWalHeaderSize / 2U); SaveBytes(wal, bytes); }
    if (defect == 2) { bytes[static_cast<std::size_t>(boundary) - 5U] ^= 1U; SaveBytes(wal, bytes); }
    if (defect == 3) {
        const TxnIntent intent{.state = TxnIntentState::kRollback, .version = version,
            .entries = {{.coord = {0, 0}, .wal_boundary = boundary}}};
        const auto manifest = ReadStoreManifest(source / "tables/default");
        SaveBytes(TxnIntentPath(source / "tables/default", version),
            SerializeTxnIntent(intent, manifest->geometry.dims, manifest->store_id));
    }
    if (defect == 4) std::filesystem::rename(wal, wal.parent_path() / "C_00_0.wal");
    if (defect == 2 || defect == 4) {
        assert(!Error([&] {
            TableCatalog catalog(config);
            (void)catalog.BackupTo(root / "backup", {});
        }).empty());
        assert(!std::filesystem::exists(root / "backup" / kBackupMarkerName));
    } else {
        TableCatalog catalog(config);
        auto lease = catalog.Find("default")->Acquire();
        assert(!lease->store().IsChunkLoadedForTests(0, 0));
        (void)catalog.BackupTo(root / "backup", {});
        assert(!lease->store().IsChunkLoadedForTests(0, 0));
        assert(txn_test::CounterOf(ReadBackup(root / "backup", "default", {0, 0})) == (defect == 1 ? 0U : 11U));
        assert(!std::filesystem::exists(root / "backup" / "tables/default/.chunkdb.intents"));
        RestoreBackup(root / "backup", root / "restored");
        std::ostringstream report; assert(VerifyDataDirectory(root / "restored", report).errors == 0U);
    }
}
void PlainWriterBounds(bool before_slot) {
    ScopedTempDir temp("chunkdb-backup-plain-bound");
    const auto root = std::filesystem::canonical(temp.path());
    TableCatalog catalog(Config(root / "source"));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    { auto lease = table->Acquire(); WriteCounter(lease->store(), {0, 0}, 11); }
    feed_test::Pause writer_pause(before_slot ? FeedTestHook::Point::kBeforeSlot : FeedTestHook::Point::kAfterVersion);
    FeedTestAccess::SetWriteHook(*table, &writer_pause);
    auto writer = std::async(std::launch::async, [&] {
        auto lease = table->Acquire(); WriteCounter(lease->store(), {0, 0}, 22);
    });
    const auto revision = writer_pause.Wait();
    Pause backup_pause(before_slot ? BackupTestHook::Point::kAfterCut : BackupTestHook::Point::kWaitingForCompletion);
    catalog.SetBackupHookForTests(&backup_pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    const auto cut = backup_pause.Wait();
    if (before_slot) assert(cut < revision);
    else assert(cut >= revision);
    // An included writer may need the wait mutex to finish its scope.
    if (!before_slot) backup_pause.Release();
    writer_pause.Release(); writer.get();
    FeedTestAccess::SetWriteHook(*table, nullptr);
    if (before_slot) backup_pause.Release();
    (void)backup.get(); catalog.SetBackupHookForTests(nullptr);
    assert(txn_test::CounterOf(ReadBackup(root / "backup", "default", {0, 0})) == (before_slot ? 11U : 22U));
}
void EndedFeedDoesNotClearNewProducers() {
    ScopedTempDir temp("chunkdb-backup-feed-recreation");
    TableCatalog catalog(Config(temp.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    auto ended_subscription = table->SubscribeFeed();
    auto ended_feed = BackupTestAccess::FeedOwner(*table);
    table->StopFeed();
    ended_subscription.reset();
    { auto lease = table->Acquire(); WriteCounter(lease->store(), {0, 0}, 11); }
    auto current = table->SubscribeFeed();
    feed_test::Pause pause(FeedTestHook::Point::kAfterVersion);
    FeedTestAccess::SetHook(*table, &pause);
    auto writer = std::async(std::launch::async, [&] {
        auto lease = table->Acquire(); WriteCounter(lease->store(), {0, 0}, 22);
    });
    const auto revision = pause.Wait();
    ended_feed.reset(); // Its registry is now owned by a different active feed.
    pause.Release(); writer.get(); FeedTestAccess::SetHook(*table, nullptr);
    const auto event = feed_test::Next(*current);
    assert(event->position.revision == revision);
    assert(event->blocks[0].before == std::vector<ColumnValue>{BitsValue{CounterBits(11)}});
    assert(event->blocks[0].after == std::vector<ColumnValue>{BitsValue{CounterBits(22)}});
    current.reset();
    { auto lease = table->Acquire(); WriteCounter(lease->store(), {0, 0}, 33); }
    auto reopened = table->SubscribeFeed();
    { auto lease = table->Acquire(); WriteCounter(lease->store(), {0, 0}, 44); }
    assert(feed_test::Next(*reopened)->blocks[0].after == std::vector<ColumnValue>{BitsValue{CounterBits(44)}});
}
void PerTableDdlProgress() {
    ScopedTempDir temp("chunkdb-backup-table-ddl");
    const auto root = std::filesystem::canonical(temp.path());
    auto config = Config(root / "source");
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    (void)catalog.Create("a", txn_test::Config({}).geometry, config.default_options);
    (void)catalog.Create("b", txn_test::Config({}).geometry, config.default_options);
    // The backup linked a already. Its pin can drop while b's links are pending.
    Pause pause(BackupTestHook::Point::kAfterCut, "b"); catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    pause.Wait();
    auto changed = config.default_options; changed.wal_group_commit_updates = 32;
    auto pinned = std::async(std::launch::async, [&] { catalog.SetOptions("b", changed); });
    assert(pinned.wait_for(100ms) == std::future_status::timeout);
    auto other = std::async(std::launch::async, [&] {
        catalog.SetOptions("a", changed);
        (void)catalog.Create("c", txn_test::Config({}).geometry, config.default_options);
    });
    assert(other.wait_for(10s) == std::future_status::ready); other.get();
    pause.Release(); (void)backup.get(); pinned.get(); catalog.SetBackupHookForTests(nullptr);
    assert(catalog.Find("a")->Info().options.wal_group_commit_updates == 32);
    assert(catalog.Find("b")->Info().options.wal_group_commit_updates == 32);
    assert(catalog.Find("c") != nullptr);
}

void MultiTableCommonCut(DurabilityMode mode) {
    ScopedTempDir temp("chunkdb-backup-common-cut");
    const auto root = std::filesystem::canonical(temp.path());
    const auto config = Config(root / "source", mode);
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    const auto a = catalog.Create("a", txn_test::Config({}).geometry, config.default_options);
    const auto b = catalog.Find("default");
    const auto write = [](const std::shared_ptr<Table>& table, std::uint32_t value) {
        const auto lease = table->Acquire();
        auto& store = lease->store();
        WriteCounter(store, {0, 0}, value);
        store.CheckpointForTests(0, 0);
        return store.GetChunkVersion(0, 0);
    };
    const auto before_a = write(a, 1U);
    const auto before_b = write(b, 1U);
    Pause cut(BackupTestHook::Point::kAfterCut, "a");
    catalog.SetBackupHookForTests(&cut);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    assert(cut.Wait() == before_a);
    // These dependent writes are both after the common cut even though b's
    // files have not been linked. Including only b would be an impossible state.
    assert(write(a, 2U) > before_a);
    assert(write(b, 2U) > before_b);
    cut.Release();
    const auto result = backup.get();
    catalog.SetBackupHookForTests(nullptr);
    assert(result.tables.size() == 2U);
    assert(result.tables[0].name == "a" && result.tables[0].revision == before_a);
    assert(result.tables[1].name == "default" && result.tables[1].revision == before_b);
    ValidateBackupInventory(root / "backup", ReadBackupRecord(root / "backup"));
    RestoreBackup(root / "backup", root / "restored");
    TableCatalog restored(Config(root / "restored", mode));
    assert(ReadCounter(restored.Find("a")->Acquire()->store(), {0, 0}) == 1U);
    assert(ReadCounter(restored.Find("default")->Acquire()->store(), {0, 0}) == 1U);
}

void CancelMultiTableCapture() {
    ScopedTempDir temp("chunkdb-backup-cancel-common-cut");
    const auto root = std::filesystem::canonical(temp.path());
    const auto config = Config(root / "source");
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    auto a = catalog.Create("a", txn_test::Config({}).geometry, config.default_options);
    auto b = catalog.Find("default");
    if (b->store_id() < a->store_id()) std::swap(a, b);
    auto held = b->Acquire();
    std::stop_source cancel;
    auto backup = std::async(std::launch::async, [&] {
        return Error([&] { (void)catalog.BackupTo(root / "cancelled", {.cancelled = cancel.get_token()}); });
    });
    BackupTestAccess::WaitForAdmissionPause(*b);
    assert(!a->TryAcquire());
    auto competing = std::async(std::launch::async, [&] {
        try { (void)catalog.BackupTo(root / "busy", {}); }
        catch (const BackupBusyError&) { return true; }
        return false;
    });
    assert(competing.wait_for(10s) == std::future_status::ready && competing.get());
    assert(!std::filesystem::exists(root / "busy"));
    cancel.request_stop();
    assert(backup.wait_for(10s) == std::future_status::ready);
    assert(backup.get().find("cancelled") != std::string::npos);
    held.reset();
    for (const auto& table : {a, b}) {
        const auto lease = table->TryAcquire();
        assert(lease && BackupTestAccess::TrySharedMaintenance(lease->store()));
    }
    assert(std::filesystem::exists(root / "cancelled" / kBackupIncompleteName));
    assert(!std::filesystem::exists(root / "cancelled" / kBackupMarkerName));
    assert(catalog.BackupTo(root / "next", {}).tables.size() == 2U);
}

void CommitDuringBackup(BackupTestHook::Point point, bool writes_both = false) {
    ScopedTempDir temp("chunkdb-backup-commit");
    const auto root = std::filesystem::canonical(temp.path());
    auto catalog = std::make_shared<TableCatalog>(Config(root / "source"));
    CommandEngine engine(EngineConfig{.require_auth = false, .txn_max_duration = 60s}, catalog);
    SessionState session;
    const auto run = [&](std::string_view line) { return engine.Execute(session, std::string(line) + "\r\n"); };
    assert(run("HELLO 3").starts_with("%"));
    assert(run("CREATE TABLE src (n u8) CHUNK 2 x 2") == "+OK\r\n");
    assert(run("CREATE TABLE dst (n u8) CHUNK 2 x 2") == "+OK\r\n");
    assert(run("BEGIN") == "+OK\r\n");
    assert(run("GET BLOCK 0 0 FROM src") == "_\r\n");
    assert(run("SET BLOCK 0 0 IN dst n = 1") == "_\r\n");
    if (writes_both) assert(run("SET BLOCK 0 0 IN src n = 2") == "_\r\n");
    Pause paused(point);
    catalog->SetBackupHookForTests(&paused);
    auto backup = std::async(std::launch::async, [&] { return catalog->BackupTo(root / "backup", {}); });
    paused.Wait();
    auto commit = std::async(std::launch::async, [&] { return run("COMMIT"); });
    const bool committed_while_paused = commit.wait_for(10s) == std::future_status::ready;
    paused.Release();
    assert(committed_while_paused);
    const auto reply = commit.get();
    const auto result = backup.get();
    assert(result.tables.size() == 2U && result.tables[0].name == "dst");
    catalog->SetBackupHookForTests(nullptr);
    const bool included = point == BackupTestHook::Point::kBeforeStagingCreate;
    if (writes_both) {
        assert(reply.starts_with("%2\r\n"));
        assert(run("GET BLOCK 0 0 FROM src") == "*1\r\n:2\r\n");
        RestoreBackup(root / "backup", root / "restored");
        TableCatalog restored(Config(root / "restored"));
        for (const auto& name : {"src", "dst"}) {
            const auto row = restored.Require(name)->Acquire()->store().GetBlock(0, 0);
            assert(row.has_value() == included);
            if (row) assert(std::get<std::uint64_t>((*row)[0]) == (std::string_view(name) == "src" ? 2U : 1U));
        }
    } else {
        assert(reply.starts_with(':'));
        const auto committed = std::stoull(reply.substr(1U));
        if (included) assert(result.tables[0].revision == committed);
        else assert(result.tables[0].revision < committed);
    }
    assert(run("GET BLOCK 0 0 FROM dst") == "*1\r\n:1\r\n");
}

void CommitWhileDdlWaitsForBackup(bool waits_for_pin) {
    ScopedTempDir temp("chunkdb-backup-ddl-and-commit");
    const auto root = std::filesystem::canonical(temp.path());
    auto catalog = std::make_shared<TableCatalog>(Config(root / "source"));
    CommandEngine engine(EngineConfig{.require_auth = false, .txn_max_duration = 60s}, catalog);
    SessionState txn;
    const auto run = [&](std::string_view line) { return engine.Execute(txn, std::string(line) + "\r\n"); };
    assert(run("HELLO 3").starts_with('%'));
    assert(run("CREATE TABLE src (n u8) CHUNK 2 x 2") == "+OK\r\n");
    assert(run("CREATE TABLE dst (n u8) CHUNK 2 x 2") == "+OK\r\n");
    assert(run("CREATE TABLE spare (n u8) CHUNK 2 x 2") == "+OK\r\n");
    assert(run("BEGIN") == "+OK\r\n");
    assert(run("GET BLOCK 0 0 FROM src") == "_\r\n");
    assert(run("SET BLOCK 0 0 IN dst n = 1") == "_\r\n");
    Pause linking(BackupTestHook::Point::kAfterCut, "spare");
    catalog->SetBackupHookForTests(&linking);
    auto backup = std::async(std::launch::async, [&] { return catalog->BackupTo(root / "backup", {}); });
    linking.Wait();
    struct DdlArrival final : MigrationTestHook {
        std::promise<void> arrived;
        void Run(Point at, std::string_view table) override {
            if (at == Point::kBeforeTableExclusive && table == "spare") arrived.set_value();
        }
    } ddl_arrival;
    if (waits_for_pin) catalog->SetMigrationTestHook(&ddl_arrival);
    auto ddl = std::async(std::launch::async, [&] {
        if (waits_for_pin) {
            auto options = catalog->default_options();
            options.wal_group_commit_updates = 32U;
            catalog->SetOptions("spare", options);
        } else catalog->Drop("spare");
    });
    if (waits_for_pin) assert(ddl_arrival.arrived.get_future().wait_for(10s) == std::future_status::ready);
    else BackupTestAccess::WaitMetadata(*catalog, true);
    auto commit = std::async(std::launch::async, [&] {
        const auto reply = run("COMMIT");
        assert(reply.starts_with(':'));
        assert(run("BEGIN READ ONLY") == "+OK\r\n");
        assert(run("GET BLOCK 0 0 FROM dst") == "*1\r\n:1\r\n");
        return run("COMMIT");
    });
    const bool finished = commit.wait_for(10s) == std::future_status::ready;
    const bool ddl_still_waiting = ddl.wait_for(0s) == std::future_status::timeout;
    linking.Release();
    assert(finished && ddl_still_waiting && commit.get() == "_\r\n");
    assert(backup.get().tables.size() == 3U);
    ddl.get();
    catalog->SetMigrationTestHook(nullptr);
    catalog->SetBackupHookForTests(nullptr);
}
void ColdPinAndStagingAlias() {
    ScopedTempDir temp("chunkdb-backup-cold-pin");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    {
        TableCatalog catalog(Config(source));
        (void)feed_test::CreateDefault(catalog);
        auto lease = catalog.Find("default")->Acquire();
        for (std::int64_t x = 0; x < 24; ++x) {
            WriteCounter(lease->store(), {x, 0}, 10 + x);
            lease->store().CheckpointForTests(x, 0);
            WriteCounter(lease->store(), {x, 0}, 20 + x);
        }
    }
    TableCatalog catalog(Config(source));
    std::filesystem::create_directory(root / "stage");
    test::CreateDirectoryAlias(root / "stage", source / kBackupStagingName);
    auto lease = catalog.Find("default")->Acquire(); auto& store = lease->store();
    const auto loaded = store.RuntimeStats().unique_loaded_chunks;
    const auto registered = BackupTestAccess::LargeRegistrySize(store);
    const auto ring = store.EvictionLargeChunkRingSizeForTests();
    Pause pause(BackupTestHook::Point::kBeforeCopy); catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    pause.Wait();
    for (std::int64_t x = 0; x < 24; ++x) assert(!store.IsChunkLoadedForTests(x, 0));
    assert(store.RuntimeStats().unique_loaded_chunks == loaded);
    assert(BackupTestAccess::LargeRegistrySize(store) == registered);
    assert(store.EvictionLargeChunkRingSizeForTests() == ring);
    // Loading and mutating a cold chunk after pin must leave its captured
    // prefix stable and its later write outside this backup's cut.
    WriteCounter(store, {0, 0}, 77);
    pause.Release(); (void)backup.get(); catalog.SetBackupHookForTests(nullptr);
    for (std::int64_t x = 0; x < 24; ++x)
        assert(txn_test::CounterOf(ReadBackup(root / "backup", "default", {x, 0})) == static_cast<std::uint32_t>(20 + x));
}
void ColdTailRepairPreservesPinnedInode() {
    ScopedTempDir temp("chunkdb-backup-cold-trim");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    std::filesystem::path wal;
    {
        TableCatalog catalog(Config(source));
        (void)feed_test::CreateDefault(catalog);
        auto lease = catalog.Find("default")->Acquire();
        WriteCounter(lease->store(), {0, 0}, 11); lease->store().WalBarrier();
        wal = ChunkWalPath(lease->store().data_dir(), lease->store().geometry(), {0, 0});
    }
    const auto boundary = std::filesystem::file_size(wal);
    TableCatalog catalog(Config(source));
    // Startup admits every producing identity; introduce the recoverable tail
    // after that admission so this fixture exercises repair of a pinned inode.
    { std::ofstream output(wal, std::ios::binary | std::ios::app); output.put('F'); }
    Pause pause(BackupTestHook::Point::kBeforeCopy); catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    pause.Wait();
    auto lease = catalog.Find("default")->Acquire();
    assert(ReadCounter(lease->store(), {0, 0}) == 11U);
    assert(std::filesystem::file_size(wal) == boundary); // Normal recovery trimmed live tail.
    pause.Release(); (void)backup.get(); catalog.SetBackupHookForTests(nullptr);
    const auto copied = root / "backup/tables/default" / std::filesystem::relative(wal, source / "tables/default");
    assert(std::filesystem::file_size(copied) == boundary + 1U); // Whole cold WAL retained.
    RestoreBackup(root / "backup", root / "restored");
    std::ostringstream report; assert(VerifyDataDirectory(root / "restored", report).errors == 0U);
    TableCatalog restored(Config(root / "restored"));
    auto restored_lease = restored.Find("default")->Acquire();
    assert(ReadCounter(restored_lease->store(), {0, 0}) == 11U);
}
void ConditionalRollbackPreservesPinnedPrefix() {
    ScopedTempDir temp("chunkdb-backup-pinned-rollback");
    const auto root = std::filesystem::canonical(temp.path());
    auto config = Config(root / "source");
    config.default_options.wal_group_commit_updates = 1; // The rejected frame reaches the WAL file.
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    auto lease = catalog.Find("default")->Acquire(); auto& store = lease->store();
    WriteCounter(store, {0, 0}, 11); store.WalBarrier();
    Pause pause(BackupTestHook::Point::kBeforeCopy); catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    const auto wal = ChunkWalPath(store.data_dir(), store.geometry(), {0, 0});
    pause.Wait();
    const auto before = std::filesystem::file_size(wal);
    assert(std::filesystem::hard_link_count(wal) == 2U);
    const auto previous = store.ReadChunkState(0, 0);
    auto next = previous; txn_test::SetCounter(&next, 22);
    {
        ScopedEnv fail("CHUNKDB_FAILPOINT_WAL_BATCH_SYNC_FAIL_ONCE", "1");
        assert(Error([&] { (void)store.WriteChunkState(0, 0, next, previous.version); }).find("injected WAL batch sync failure") != std::string::npos);
    }
    assert(ReadCounter(store, {0, 0}) == 11U);
    assert(std::filesystem::file_size(wal) == before);
    assert(std::filesystem::hard_link_count(wal) == 1U); // Replacement detached the live rollback inode.
    pause.Release(); (void)backup.get(); catalog.SetBackupHookForTests(nullptr);
    assert(txn_test::CounterOf(ReadBackup(root / "backup", "default", {0, 0})) == 11U);
    WriteCounter(store, {0, 0}, 33); assert(ReadCounter(store, {0, 0}) == 33U);
}
void CleanupWarningAndAliasRestart() {
    ScopedTempDir temp("chunkdb-backup-cleanup-warning");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    {
        TableCatalog catalog(Config(source));
        (void)feed_test::CreateDefault(catalog);
        std::filesystem::create_directory(root / "stage");
        test::CreateDirectoryAlias(root / "stage", source / kBackupStagingName);
        std::filesystem::create_directories(source / kBackupStagingName);
        std::ofstream(source / kBackupStagingName / "foreign") << "retain";
        { auto lease = catalog.Find("default")->Acquire(); WriteCounter(lease->store(), {0, 0}, 11); }
        ScopedEnv fail("CHUNKDB_FAILPOINT_BACKUP_STAGING_CLEANUP_FAIL_ONCE", "1");
        const auto result = catalog.BackupTo(root / "backup", {});
        assert(result.bytes > 0U);
        ValidateBackupInventory(root / "backup", ReadBackupRecord(root / "backup"));
        assert(!std::filesystem::is_empty(source / kBackupStagingName));
    }
    {
        TableCatalog catalog(Config(source));
        assert(LoadFile(source / kBackupStagingName / "foreign") == std::vector<std::uint8_t>({'r','e','t','a','i','n'}));
        assert(std::distance(std::filesystem::directory_iterator(source / kBackupStagingName), std::filesystem::directory_iterator{}) == 1);
#ifndef _WIN32
        assert(std::filesystem::is_symlink(source / kBackupStagingName));
#endif
        auto lease = catalog.Find("default")->Acquire(); assert(ReadCounter(lease->store(), {0, 0}) == 11U);
    }
}
void StagingCleanupAliasReplacement() {
    ScopedTempDir temp("chunkdb-backup-staging-cleanup-alias");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    const auto identity = NewStoreId();
    const auto stage = source / kBackupStagingName / (StoreIdHex(identity) + "." + StoreIdHex(NewStoreId()));
    const auto retained = root / "retained";
    const auto outside = root / "outside";
    SaveBytes(stage / "keep", {'s'});
    SaveBytes(outside / "keep", {'o'});
    bool replaced = false;
    struct ResetLog { ~ResetLog() { ResetLogSinkForTests(); } } reset;
    SetLogSinkForTests([&](const std::string& line) {
        if (!replaced && line.find("removing interrupted backup staging") != std::string::npos) {
            std::filesystem::rename(stage, retained);
            test::CreateDirectoryAlias(outside, stage);
            replaced = true;
        }
    });
    RemoveOrphanedBackupStaging(source, identity);
    ResetLogSinkForTests();
    assert(replaced);
    assert(LoadFile(outside / "keep") == std::vector<std::uint8_t>{'o'});
    assert(LoadFile(retained / "keep") == std::vector<std::uint8_t>{'s'});
}

void StagingCleanupRootReplacement() {
#ifdef _WIN32
    ScopedTempDir temp("chunkdb-backup-staging-cleanup-root");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    const auto staging = source / kBackupStagingName;
    const auto identity = NewStoreId();
    const auto name = StoreIdHex(identity) + "." + StoreIdHex(NewStoreId());
    const auto retained = root / "retained";
    const auto outside = root / "outside";
    SaveBytes(staging / name / "keep", {'s'});
    SaveBytes(outside / name / "keep", {'o'});
    bool attempted = false, replaced = false;
    struct ResetLog { ~ResetLog() { ResetLogSinkForTests(); } } reset;
    SetLogSinkForTests([&](const std::string& line) {
        if (!attempted && line.find("removing interrupted backup staging") != std::string::npos) {
            attempted = true;
            std::error_code error;
            std::filesystem::rename(staging, retained, error);
            if (!error) { test::CreateDirectoryAlias(outside, staging); replaced = true; }
        }
    });
    RemoveOrphanedBackupStaging(source, identity);
    ResetLogSinkForTests();
    assert(attempted);
    assert(LoadFile(outside / name / "keep") == std::vector<std::uint8_t>{'o'});
    if (replaced) assert(LoadFile(retained / name / "keep") == std::vector<std::uint8_t>{'s'});
#endif
}

void OrphanedStagingCleanup() {
    ScopedTempDir temp("chunkdb-backup-orphaned-staging");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    const auto staging = source / kBackupStagingName;
    struct Log {
        std::mutex mutex;
        std::string text;
        explicit Log(const std::function<void()>& on_remove = {}) {
            SetLogSinkForTests([this, on_remove](const std::string& line) {
                if (on_remove && line.find("removing interrupted backup staging") != std::string::npos) on_remove();
                std::lock_guard lock(mutex);
                text += line + "\n";
            });
        }
        ~Log() { ResetLogSinkForTests(); }
        bool Has(std::string_view needle) { std::lock_guard lock(mutex); return text.find(needle) != std::string::npos; }
    };
    const auto entries = [&] {
        std::set<std::string> names;
        for (const auto& entry : std::filesystem::directory_iterator(staging)) names.insert(entry.path().filename().string());
        return names;
    };
    StoreId identity{};
    const auto owned = [&] { return staging / (StoreIdHex(identity) + "." + StoreIdHex(NewStoreId())); };
    SaveBytes(root / "outside" / "keep", {'k'});
    std::set<std::string> kept;
    std::filesystem::path published, guarded;
    {
        TableCatalog catalog(Config(source));
        (void)feed_test::CreateDefault(catalog);
        { auto lease = catalog.Find("default")->Acquire(); WriteCounter(lease->store(), {0, 0}, 11); }
        identity = ReadDataDirManifest(source)->data_dir_id;
        // Never removed: foreign names, backup destinations and links out of the root.
        SaveBytes(staging / "foreign" / "keep", {'f'});
        published = owned(); SaveBytes(published / kBackupMarkerName, {'p'});
        guarded = owned(); SaveBytes(guarded / kBackupIncompleteName, {'C', 'K', 'B', 'I'});
        test::CreateDirectoryAlias(root / "outside", owned());
        kept = entries();
        struct Interrupt final : BackupTestHook {
            void Run(Point point, std::string_view, std::uint64_t) override {
                if (point == Point::kBeforeCopy) throw std::runtime_error("interrupted backup");
            }
        } interrupt;
        // On the heap: freeing it ends its mutex for ThreadSanitizer, which a stack slot reused by a later object does not.
        const auto log = std::make_unique<Log>([&] { catalog.Drop("absent", /*if_exists=*/true); });
        // An interrupted backup whose own cleanup fails leaves its staging behind.
        catalog.SetBackupHookForTests(&interrupt);
        {
            ScopedEnv fail("CHUNKDB_FAILPOINT_BACKUP_STAGING_CLEANUP_FAIL_ONCE", "1");
            assert(Error([&] { (void)catalog.BackupTo(root / "interrupted", {}); }) == "interrupted backup");
        }
        catalog.SetBackupHookForTests(nullptr);
        assert(log->Has("backup staging cleanup failed") && entries().size() == kept.size() + 1U);
        assert(std::filesystem::exists(root / "interrupted" / kBackupIncompleteName));
        // The next backup removes it before staging its own files.
        auto next = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "next", {}); });
        assert(next.wait_for(10s) == std::future_status::ready);
        (void)next.get();
        assert(log->Has("removing interrupted backup staging"));
        ValidateBackupInventory(root / "next", ReadBackupRecord(root / "next"));
        assert(entries() == kept);
        assert(log->Has("unowned backup staging entry retained") && log->Has("backup destination in backup staging retained"));
        // A running backup keeps its staging while another one is refused.
        Pause pause(BackupTestHook::Point::kBeforeCopy); catalog.SetBackupHookForTests(&pause);
        auto running = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "running", {}); });
        pause.Wait();
        const auto pinned = entries();
        assert(pinned.size() == kept.size() + 1U);
        bool busy = false;
        try { (void)catalog.BackupTo(root / "busy", {}); } catch (const BackupBusyError&) { busy = true; }
        assert(busy && entries() == pinned);
        pause.Release(); (void)running.get(); catalog.SetBackupHookForTests(nullptr);
        assert(entries() == kept);
    }
    const auto left = owned(); SaveBytes(left / "tables" / "default" / "link", {'l'});
    {
        // Without the writer lock another process may still be running that backup.
        auto multi = Config(source); multi.allow_multiple_processes = true;
        TableCatalog catalog(multi);
        assert(std::filesystem::exists(left));
    }
    {
        // A writer start keeps what it cannot remove, with a warning, and opens normally.
        const auto log = std::make_unique<Log>();
        ScopedEnv fail("CHUNKDB_FAILPOINT_BACKUP_STAGING_CLEANUP_FAIL_ONCE", "1");
        TableCatalog catalog(Config(source));
        assert(log->Has("backup staging cleanup failed") && std::filesystem::exists(left));
        auto lease = catalog.Find("default")->Acquire(); assert(ReadCounter(lease->store(), {0, 0}) == 11U);
    }
    { TableCatalog catalog(Config(source)); assert(entries() == kept); }
    assert(LoadFile(root / "outside" / "keep") == std::vector<std::uint8_t>{'k'});
    assert(LoadFile(staging / "foreign" / "keep") == std::vector<std::uint8_t>{'f'});
    assert(std::filesystem::exists(published / kBackupMarkerName) && std::filesystem::exists(guarded / kBackupIncompleteName));
}
void TargetComponentReplacement() {
    const std::wstring long_name = L"C:\\root\\" + std::wstring(300U, L'x');
    const auto extended = L"\\\\?\\" + long_name;
    assert(BackupWindowsApiName(extended, true) == extended);
    assert(BackupWindowsApiName(long_name, false) == extended);
    assert(BackupWindowsComparisonName(extended) == long_name);
    assert(BackupWindowsApiName(L"\\\\?\\C:\\short", true) == L"\\\\?\\C:\\short");
    assert(BackupWindowsApiName(L"\\\\?\\C:\\short", false) == L"C:\\short");
    assert(BackupWindowsApiName(L"\\\\?\\UNC\\server\\share\\folder", true) == L"\\\\?\\UNC\\server\\share\\folder");
    for (const auto* spelling : {L"\\\\server\\share\\folder\\..\\child", L"\\\\?\\UNC\\server\\share\\child",
        L"//server/share/./child/"}) {
        const auto parts = SplitBackupWindowsPath(spelling);
        assert(parts.root == L"\\\\server\\share\\");
        assert(parts.components == std::vector<std::wstring>{L"child"});
        assert(parts.Name() == L"\\\\server\\share\\child");
    }
    assert(SplitBackupWindowsPath(L"\\\\server\\share").components.empty());
    assert(SplitBackupWindowsPath(L"\\\\?\\C:\\root\\..\\leaf").Name() == L"C:\\leaf");
    assert(SplitBackupWindowsPath(L"C:/../../leaf").Name() == L"C:\\leaf");
    assert(BackupWindowsParentApiName(L"\\\\?\\C:\\root\\leaf") == L"\\\\?\\C:\\root");
    assert(BackupWindowsParentApiName(L"\\\\?\\C:\\leaf") == L"\\\\?\\C:\\");
    assert(BackupWindowsParentApiName(L"\\\\?\\C:\\") == L"\\\\?\\C:\\");
    assert(BackupWindowsParentApiName(L"\\\\?\\UNC\\server\\share\\leaf") == L"\\\\?\\UNC\\server\\share\\");
    assert(BackupWindowsParentApiName(L"\\\\server\\share\\leaf") == L"\\\\server\\share\\");
    assert(BackupWindowsParentApiName(L"\\\\server\\share") == L"\\\\server\\share\\");
    assert(BackupWindowsRelativeName(L"\\\\?\\C:\\root\\nested\\leaf", L"\\\\?\\C:\\root") == L"nested\\leaf");
    assert(BackupWindowsRelativeName(L"\\\\?\\UNC\\server\\share\\root\\leaf", L"\\\\?\\UNC\\server\\share\\root") == L"leaf");
    assert(BackupWindowsRelativeName(L"\\\\server\\share\\root/leaf", L"\\\\?\\UNC\\server\\share\\root\\") == L"leaf");
    assert(BackupWindowsRelativeName(L"\\\\?\\C:\\leaf", L"C:\\") == L"leaf");
    for (const auto* spelling : {L"\\\\?\\D:\\root\\leaf", L"\\\\?\\C:\\root-other\\leaf",
             L"\\\\?\\C:\\other\\leaf", L"\\\\?\\C:\\root", L"\\\\?\\C:\\root\\..\\leaf"}) {
        bool refused = false;
        try { (void)BackupWindowsRelativeName(spelling, L"\\\\?\\C:\\root"); }
        catch (const std::invalid_argument&) { refused = true; }
        assert(refused);
    }
    for (const auto* spelling : {L"\\\\server", L"\\\\server\\", L"C:relative", L"\\relative"}) {
        bool refused = false;
        try { (void)SplitBackupWindowsPath(spelling); }
        catch (const std::invalid_argument&) { refused = true; }
        assert(refused);
    }
    ScopedTempDir temp("chunkdb-backup-path-races");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    std::filesystem::create_directory(source);
    SaveBytes(source / "file", {'x'});
    struct Replace : BackupTestHook {
        std::filesystem::path component, retained, outside;
        Point expected;
        Replace(std::filesystem::path c, std::filesystem::path r, std::filesystem::path o, Point p)
            : component(std::move(c)), retained(std::move(r)), outside(std::move(o)), expected(p) {}
        void Run(Point point, std::string_view, std::uint64_t) override {
            if (point != expected) return;
            std::filesystem::rename(component, retained);
            test::CreateDirectoryAlias(outside, component);
        }
    };
    for (unsigned scenario = 0; scenario < 3U; ++scenario) {
        const auto base = root / std::to_string(scenario);
        const auto outside = root / ("outside" + std::to_string(scenario));
        std::filesystem::create_directory(base); std::filesystem::create_directory(outside);
        const auto component = base / "component";
        std::filesystem::create_directory(component);
        Replace replace(component, base / "retained", outside, scenario == 0U ?
            BackupTestHook::Point::kBeforeTargetCreate : BackupTestHook::Point::kBeforeCopyCreate);
        const auto error = scenario == 0U ? Error([&] {
            const auto target = ResolveBackupTarget(base, "component/new/backup");
            PrepareBackupTarget(source, target, &replace);
        }) : Error([&] {
            const auto destination = scenario == 1U ? base : component;
            (void)CopyBackupFile(source / "file", destination,
                scenario == 1U ? "component/new/file" : "file", 1U, {}, &replace);
        });
        assert(std::filesystem::is_empty(outside));
        assert(!error.empty());
    }
    const auto base = root / "before-admission";
    const auto component = base / "component";
    const auto outside = root / "outside-admission";
    std::filesystem::create_directories(component);
    std::filesystem::create_directory(outside);
    TableCatalog catalog(Config(root / "catalog"));
    const auto target = ResolveBackupTarget(base, "component/new/backup");
    std::filesystem::rename(component, base / "retained");
    test::CreateDirectoryAlias(outside, component);
    const auto error = Error([&] { (void)catalog.BackupTo(target, {}); });
    assert(!error.empty() && std::filesystem::is_empty(outside));
    const auto inner_base = root / "inside-resolution";
    const auto inner_component = inner_base / "component";
    const auto other_inside = inner_base / "other";
    std::filesystem::create_directories(inner_component);
    std::filesystem::create_directory(other_inside);
    Replace during_resolution(inner_component, inner_base / "retained", other_inside,
        BackupTestHook::Point::kAfterTargetValidation);
    const auto inner_target = ResolveBackupTarget(inner_base, "component/new/backup", &during_resolution);
    const auto inner_error = Error([&] { (void)catalog.BackupTo(inner_target, {}); });
    assert(!inner_error.empty() && std::filesystem::is_empty(other_inside));
}
void PathDurabilityFailuresRemainGuarded() {
#ifdef __APPLE__
    ScopedTempDir temp("chunkdb-backup-path-sync");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    std::filesystem::create_directory(source); SaveBytes(source / "file", {'x'});
    for (const auto* kind : {"DIRECTORY", "FILE"}) {
        const auto destination = root / kind;
        PrepareBackupTarget(source, destination);
        const auto key = "CHUNKDB_FAILPOINT_FULL_SYNC_" + std::string(kind) + "_FAIL_ONCE";
        ScopedEnv fail(key.c_str(), "1");
        assert(Error([&] { (void)CopyBackupFile(source / "file", destination, "file", 1U); }).find("F_FULLFSYNC") != std::string::npos);
        assert(std::filesystem::exists(destination / kBackupIncompleteName));
        assert(!std::filesystem::exists(destination / kBackupMarkerName));
    }
    ScopedEnv fail("CHUNKDB_FAILPOINT_FULL_SYNC_DIRECTORY_FAIL_ONCE", "1");
    const auto target = root / "new" / "backup";
    assert(Error([&] { PrepareBackupTarget(source, target); }).find("F_FULLFSYNC") != std::string::npos);
    assert(!std::filesystem::exists(target / kBackupIncompleteName));
#endif
}
// The --backup-dir root, each existing directory below it and an existing
// target must belong to the server user or root and not be writable by group
// or others. Directories above the root are not checked.
void SharedTargetDirectories() {
#ifndef _WIN32
    ScopedTempDir temp("chunkdb-backup-shared-target");
    const auto root = std::filesystem::canonical(temp.path());
    TableCatalog catalog(Config(root / "source"));
    (void)feed_test::CreateDefault(catalog);
    const auto refused = [](const std::string& error, const std::filesystem::path& directory) {
        return error.find("not writable by group or others: " + directory.string()) != std::string::npos;
    };
    const auto backups = root / "backups";
    std::filesystem::create_directory(backups);
    const BackupOptions configured{.backup_directory = backups};
    const auto shared = backups / "shared";
    std::filesystem::create_directory(shared);
    std::filesystem::permissions(shared, std::filesystem::perms::all);
    assert(refused(Error([&] { (void)catalog.BackupTo(shared, {}); }), shared));
    assert(refused(Error([&] { (void)catalog.BackupTo(ResolveBackupTarget(backups, "shared/daily"), configured); }), shared));
    assert(std::filesystem::is_empty(shared));
    const auto readable = std::filesystem::perms::owner_all | std::filesystem::perms::group_read |
        std::filesystem::perms::group_exec | std::filesystem::perms::others_read | std::filesystem::perms::others_exec;
    std::filesystem::permissions(shared, readable);
    std::filesystem::permissions(backups, std::filesystem::perms::owner_all | std::filesystem::perms::group_all);
    assert(refused(Error([&] { (void)catalog.BackupTo(ResolveBackupTarget(backups, "shared/daily"), configured); }), backups));
    assert(refused(Error([&] { (void)catalog.BackupTo(ResolveBackupTarget(backups, "fresh"), configured); }), backups));
    assert(std::filesystem::is_empty(shared) && !std::filesystem::exists(backups / "fresh"));
    std::filesystem::permissions(backups, readable);
    (void)catalog.BackupTo(ResolveBackupTarget(backups, "shared/daily"), configured);
    std::filesystem::create_directory(shared / "existing", shared);
    (void)catalog.BackupTo(ResolveBackupTarget(backups, "shared/existing"), configured);
    assert(std::filesystem::exists(shared / "daily" / kBackupMarkerName) && std::filesystem::exists(shared / "existing" / kBackupMarkerName));
    // A root-owned 0755 directory passes the check; without root privileges
    // the walk then stops only because it cannot create the missing child.
    if (::geteuid() != 0) {
        struct stat status {};
        if (::stat("/", &status) == 0 && status.st_uid == 0 && (status.st_mode & (S_IWGRP | S_IWOTH)) == 0) {
            const auto error = Error([&] {
                PrepareBackupTarget(root / "source", "/" + root.filename().string() + "/backup", nullptr, "/");
            });
            assert(!error.empty() && error.find("not writable by group or others") == std::string::npos);
        }
    }
#endif
}
void StagingCollisionRetainsExistingEntry() {
    ScopedTempDir temp("chunkdb-backup-stage-collision");
    const auto root = std::filesystem::canonical(temp.path());
    TableCatalog catalog(Config(root / "source"));
    (void)feed_test::CreateDefault(catalog);
    struct Collision : BackupTestHook {
        std::filesystem::path parent, existing;
        explicit Collision(std::filesystem::path path) : parent(std::move(path)) {}
        void Run(Point point, std::string_view name, std::uint64_t) override {
            if (point != Point::kBeforeStagingCreate) return;
            existing = parent / name;
            std::filesystem::create_directory(existing);
            SaveBytes(existing / "keep", {'k'});
        }
    } collision(root / "source" / kBackupStagingName);
    catalog.SetBackupHookForTests(&collision);
    assert(Error([&] { (void)catalog.BackupTo(root / "backup", {}); }).find("already exists") != std::string::npos);
    catalog.SetBackupHookForTests(nullptr);
    assert(std::filesystem::is_directory(collision.existing));
    assert(LoadFile(collision.existing / "keep") == std::vector<std::uint8_t>{'k'});
}
void StagingOwnerValidation() {
    ScopedTempDir temp("chunkdb-backup-stage-ownership");
    const auto root = std::filesystem::canonical(temp.path());
    const auto identity = NewStoreId();
    const auto nonce = StoreIdHex(NewStoreId());
    const auto stage = root / (StoreIdHex(identity) + "." + nonce);
    std::filesystem::create_directory(stage); WriteBackupStagingOwner(stage, identity);
    assert(IsOwnedBackupStaging(stage, identity));
    assert(!IsOwnedBackupStaging(stage, NewStoreId()));
    const auto renamed = root / StoreIdHex(NewStoreId());
    std::filesystem::rename(stage, renamed);
    assert(!IsOwnedBackupStaging(renamed, identity));
    std::filesystem::rename(renamed, stage);
    const auto guard = stage / kBackupStagingOwnerName;
    auto bytes = LoadFile(guard); bytes[4] ^= 1U; SaveBytes(guard, bytes);
    // Ownership is recorded by the directory name before the guard exists.
    assert(IsOwnedBackupStaging(stage, identity));
    const auto nonce_only = root / nonce;
    std::filesystem::create_directory(nonce_only);
    std::vector<std::uint8_t> old_guard{'C', 'K', 'B', 'S'};
    old_guard.insert(old_guard.end(), identity.begin(), identity.end());
    old_guard.insert(old_guard.end(), nonce.begin(), nonce.end());
    WriteLe32(old_guard, Crc32(old_guard));
    SaveBytes(nonce_only / kBackupStagingOwnerName, old_guard);
    assert(!IsOwnedBackupStaging(nonce_only, identity));
    assert(!Error([&] { WriteBackupStagingOwner(nonce_only, identity); }).empty());
    const auto unguarded = root / StoreIdHex(NewStoreId());
    std::filesystem::create_directory(unguarded); assert(!IsOwnedBackupStaging(unguarded, identity));
    const auto owned_name = StoreIdHex(identity) + "." + StoreIdHex(NewStoreId());
    const auto pre_guard = root / owned_name;
    std::filesystem::create_directory(pre_guard);
    assert(IsOwnedBackupStaging(pre_guard, identity));
    assert(!IsOwnedBackupStaging(pre_guard, NewStoreId()));
    WriteBackupStagingOwner(pre_guard, identity);
    assert(IsOwnedBackupStaging(pre_guard, identity));
    const auto malformed = root / (StoreIdHex(identity) + ".not-a-nonce");
    std::filesystem::create_directory(malformed); assert(!IsOwnedBackupStaging(malformed, identity));
    const auto alias = root / StoreIdHex(NewStoreId());
    test::CreateDirectoryAlias(stage, alias); assert(!IsOwnedBackupStaging(alias, identity));
    const auto named_alias = root / (StoreIdHex(identity) + "." + StoreIdHex(NewStoreId()));
    test::CreateDirectoryAlias(stage, named_alias); assert(!IsOwnedBackupStaging(named_alias, identity));
}
void BatchedEvictionDuringPin() {
    ScopedTempDir temp("chunkdb-backup-batched-eviction");
    const auto root = std::filesystem::canonical(temp.path());
    TableCatalog catalog(Config(root / "source"));
    (void)feed_test::CreateDefault(catalog);
    auto lease = catalog.Find("default")->Acquire(); auto& store = lease->store();
    WriteCounter(store, {0, 0}, 71);
    assert(store.IsChunkLoadedForTests(0, 0));
    assert(!std::filesystem::exists(ChunkWalPath(store.data_dir(), store.geometry(), {0, 0})));
    Pause pause(BackupTestHook::Point::kBeforeLargeChunkPin); catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    const auto cut = pause.Wait();
    BackupTestAccess::Evict(store, {0, 0});
    assert(!store.IsChunkLoadedForTests(0, 0));
    assert(std::filesystem::exists(ChunkWalPath(store.data_dir(), store.geometry(), {0, 0})));
    pause.Release(); const auto result = backup.get(); catalog.SetBackupHookForTests(nullptr);
    assert(result.tables.size() == 1U && result.tables[0].revision == cut);
    RestoreBackup(root / "backup", root / "restored");
    TableCatalog restored(Config(root / "restored")); auto restored_lease = restored.Find("default")->Acquire();
    assert(ReadCounter(restored_lease->store(), {0, 0}) == 71U);
    assert(BackupTestAccess::LargeRegistrySize(store) == 0U && store.EvictionLargeChunkRingSizeForTests() == 0U);
}
void WaitingBackupDefersCheckpoints() {
    ScopedTempDir temp("chunkdb-backup-maintenance-fairness");
    const auto root = std::filesystem::canonical(temp.path());
    TableCatalog catalog(Config(root / "source"));
    (void)feed_test::CreateDefault(catalog);
    auto lease = catalog.Find("default")->Acquire(); auto& store = lease->store();
    WriteCounter(store, {0, 0}, 11); WriteCounter(store, {1, 0}, 22);
    auto first_checkpoint = BackupTestAccess::SharedMaintenance(store);
    Pause pause(BackupTestHook::Point::kAfterCut); catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    BackupTestAccess::WaitForGateWaiter(store);
    assert(!BackupTestAccess::TrySharedMaintenance(store));
    // Overlapping checkpoints must defer while the first checkpoint still
    // owns the shared gate and backup has registered exclusive admission.
    store.CheckpointForTests(0, 0); store.CheckpointForTests(1, 0);
    for (const ChunkCoord coord : {ChunkCoord{0, 0}, ChunkCoord{1, 0}})
        assert(!std::filesystem::exists(ChunkDataPath(store.data_dir(), store.geometry(), coord)));
    first_checkpoint.unlock(); pause.Wait();
    assert(!BackupTestAccess::TrySharedMaintenance(store));
    pause.Release(); (void)backup.get(); catalog.SetBackupHookForTests(nullptr);
    assert(BackupTestAccess::TrySharedMaintenance(store));
    store.CheckpointForTests(0, 0);
    assert(std::filesystem::exists(ChunkDataPath(store.data_dir(), store.geometry(), {0, 0})));
}
// A DROP TABLE issued while a backup lists and pins its tables waits for the
// backup's metadata capture: the backup holds the table, and the drop then
// removes it.
void DropWaitsForSnapshotPins() {
    ScopedTempDir temp("chunkdb-backup-dropped-table");
    const auto root = std::filesystem::canonical(temp.path());
    const auto config = Config(root / "source"); TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    (void)catalog.Create("a", txn_test::Config({}).geometry, config.default_options);
    Pause pause(BackupTestHook::Point::kBeforeTablePin); catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    pause.Wait();
    auto drop = std::async(std::launch::async, [&] { catalog.Drop("a"); });
    // Before the common cut, backup still owns exclusive feature admission.
    BackupTestAccess::WaitFeatureMetadataReader(catalog);
    pause.Release();
    const auto result = backup.get(); catalog.SetBackupHookForTests(nullptr);
    drop.get();
    assert(!catalog.Find("a"));
    const auto record = ReadBackupRecord(root / "backup"); ValidateBackupInventory(root / "backup", record);
    assert(result.tables.size() == 2U && record.tables.size() == 2U);
    assert(std::filesystem::exists(root / "backup/tables/a"));
    RestoreBackup(root / "backup", root / "restored");
    TableCatalog restored(Config(root / "restored")); assert(restored.Find("a") && restored.Find("default"));
}

void PopulateRetainedIndex(Table& table) {
    auto lease = table.Acquire();
    auto& store = lease->store();
    WriteCounter(store, {0, 0}, 7U);
    store.CheckpointForTests(0, 0);
    store.UnsetBlock(0, 0);
    store.CheckpointForTests(0, 0);
}

#ifdef _WIN32
void DirectoryMoveWithOpenIndexLinks() {
    ScopedTempDir temp("chunkdb-open-index-links");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    TableCatalog catalog(Config(source));
    const auto table = catalog.Create("a", txn_test::Config({}).geometry, catalog.default_options());
    PopulateRetainedIndex(*table);
    const auto table_dir = source / "tables" / "a";
    const auto live = table_dir / kChunkIndexFileName;
    const auto parked = source / ".chunkdb.dropped" / "a";
    std::filesystem::create_directories(parked.parent_path());
    const auto index = (std::filesystem::path("tables/a") / kChunkIndexFileName).generic_string();
    Pause pause(BackupTestHook::Point::kAfterCopySourceOpen, index);
    catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    pause.Wait();
    std::filesystem::path staged;
    {
        const auto staging = std::filesystem::directory_iterator(source / kBackupStagingName);
        assert(staging != std::filesystem::directory_iterator{});
        staged = staging->path() / index;
    }
    assert(std::filesystem::equivalent(live, staged));

    // Match DROP's close-before-move order. The writer's snapshot mappings
    // would otherwise be open through names inside the directory being moved.
    auto store = BackupTestAccess::BeginExclusive(*table);
    assert(store && store.use_count() == 1);
    store.reset();
    BackupTestAccess::EndExclusive(*table, nullptr);
    {
        SharedFileHandle input(live, /*sequential=*/true);
        const auto error = MoveDirectoryNoReplace(table_dir, parked);
        const auto denied = std::error_code(ERROR_ACCESS_DENIED, std::system_category());
        if (error != denied) std::fprintf(stderr, "directory move with live link open: %s\n", error.message().c_str());
        assert(error == denied);
        assert(std::filesystem::exists(live) && !std::filesystem::exists(parked));
    }
    // The same backup handle is still open. Only the live-name handle closed.
    const auto error = MoveDirectoryNoReplace(table_dir, parked);
    if (error) std::fprintf(stderr, "directory move with only the backup's staged link open: %s\n", error.message().c_str());
    assert(!error && !std::filesystem::exists(table_dir));
    assert(std::filesystem::equivalent(parked / kChunkIndexFileName, staged));
    pause.Release();
    assert(backup.get().tables.size() == 1U);
    catalog.SetBackupHookForTests(nullptr);
    ValidateBackupInventory(root / "backup", ReadBackupRecord(root / "backup"));
}
#endif

void DropDuringStagedIndexRead(bool populated) {
    ScopedTempDir temp("chunkdb-backup-open-staged-index");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    TableCatalog catalog(Config(source));
    const auto table = catalog.Create("a", txn_test::Config({}).geometry, catalog.default_options());
    if (populated) PopulateRetainedIndex(*table);
    const auto index = std::filesystem::path("tables/a") / kChunkIndexFileName;
    const auto live = source / index;
    const auto relative = index.generic_string();
    Pause pause(BackupTestHook::Point::kAfterCopySourceOpen, relative);
    catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    pause.Wait();
    // Backup opened the coordinate index through its staging link. Hold that
    // reader open across DROP.
    {
        const auto staging = std::filesystem::directory_iterator(source / kBackupStagingName);
        assert(staging != std::filesystem::directory_iterator{});
        assert(std::filesystem::equivalent(staging->path() / index, live));
    }
#ifdef _WIN32
    {
        // A reader through either name would prevent this exclusive open.
        const auto handle = CreateFileW(live.c_str(), GENERIC_READ, 0, nullptr, OPEN_EXISTING,
            FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
        assert(handle == INVALID_HANDLE_VALUE && GetLastError() == ERROR_SHARING_VIOLATION);
    }
#endif
    auto drop = std::async(std::launch::async, [&] { catalog.Drop("a"); });
    assert(drop.wait_for(10s) == std::future_status::ready);
    drop.get();
    assert(!catalog.Find("a") && !std::filesystem::exists(live.parent_path()));
    pause.Release();
    assert(backup.get().tables.size() == 1U);
    catalog.SetBackupHookForTests(nullptr);
    ValidateBackupInventory(root / "backup", ReadBackupRecord(root / "backup"));
    assert(std::filesystem::exists(root / "backup" / index));
}

void DropDuringStagedIndexRead() {
    DropDuringStagedIndexRead(/*populated=*/false);
    DropDuringStagedIndexRead(/*populated=*/true);
}

void DropMoveFailureReturnsError() {
    ScopedTempDir temp("chunkdb-drop-move-error");
    const auto source = std::filesystem::canonical(temp.path()) / "source";
    auto catalog = std::make_shared<TableCatalog>(Config(source));
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    const auto run = [&](std::string_view line) { return engine.Execute(session, std::string(line) + "\r\n"); };
    assert(run("HELLO 3").starts_with('%'));
    assert(run("CREATE TABLE a (n u8) CHUNK 2 x 2") == "+OK\r\n");
    {
#ifdef _WIN32
        const auto dir = source / "tables" / "a";
        // Deny delete sharing on the source directory, forcing a real move failure.
        const auto handle = CreateFileW(dir.c_str(), FILE_LIST_DIRECTORY, FILE_SHARE_READ | FILE_SHARE_WRITE,
            nullptr, OPEN_EXISTING, FILE_FLAG_BACKUP_SEMANTICS, nullptr);
        assert(handle != INVALID_HANDLE_VALUE);
        const std::unique_ptr<void, decltype(&CloseHandle)> pinned(handle, &CloseHandle);
        std::atomic<bool> named{false};
        SetLogSinkForTests([&, own = "process=" + std::to_string(GetCurrentProcessId())](const std::string& line) {
            if (line.find("holds a file of a directory that cannot move") != std::string::npos && line.find(own) != std::string::npos)
                named = true;
        });
#else
        const ScopedEnv fail("CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE", "1");
#endif
        assert(run("DROP TABLE a") == "-ERR INTERNAL reason=internal internal error\r\n");
#ifdef _WIN32
        SetLogSinkForTests({});
        assert(named);
#endif
        assert(catalog->Find("a") && run("GET BLOCK 0 0 FROM a") == "_\r\n");
        assert(run("PING") == "+PONG\r\n");
    }
    assert(run("DROP TABLE a") == "+OK\r\n");
    assert(!catalog->Find("a"));
#ifdef _WIN32
    // A holder that lets go during the retries does not fail the statement.
    assert(run("CREATE TABLE a (n u8) CHUNK 2 x 2") == "+OK\r\n");
    const auto handle = CreateFileW((source / "tables" / "a").c_str(), FILE_LIST_DIRECTORY, FILE_SHARE_READ | FILE_SHARE_WRITE,
        nullptr, OPEN_EXISTING, FILE_FLAG_BACKUP_SEMANTICS, nullptr);
    assert(handle != INVALID_HANDLE_VALUE);
    auto drop = std::async(std::launch::async, [&] { return run("DROP TABLE a"); });
    std::this_thread::sleep_for(20ms);
    assert(CloseHandle(handle));
    assert(drop.get() == "+OK\r\n");
#endif
}

void CancelCatalogWaitAndRestrictions() {
    ScopedTempDir temp("chunkdb-backup-waits");
    const auto root = std::filesystem::canonical(temp.path());
    const auto source = root / "source";
    {
        TableCatalog catalog(Config(source));
        (void)feed_test::CreateDefault(catalog);
        auto table = catalog.Find("default");
        const auto run_wait = [&](const char* name, const std::function<void()>& await_waiter) {
            std::stop_source cancel;
            auto backup = std::async(std::launch::async, [&] {
                return Error([&] { (void)catalog.BackupTo(root / name, {.cancelled = cancel.get_token()}); });
            });
            // Observed under the waiter's mutex, after wait released it:
            // cancellation is requested only once the holder blocks backup.
            await_waiter();
            cancel.request_stop();
            assert(backup.wait_for(10s) == std::future_status::ready);
            assert(backup.get().find("cancelled") != std::string::npos);
            assert(std::filesystem::exists(root / name / kBackupIncompleteName));
        };
        // Catalog DDL serialization no longer belongs to backup's wait path.
        {
            auto operations = BackupTestAccess::Operations(catalog);
            (void)catalog.BackupTo(root / "operations", {});
        }
        {
            auto exclusive = BackupTestAccess::BeginExclusive(*table);
            run_wait("pin", [&] { BackupTestAccess::WaitForPinWaiter(*table); });
            BackupTestAccess::EndExclusive(*table, std::move(exclusive));
        }
        {
            auto lease = table->Acquire();
            auto maintenance = BackupTestAccess::Maintenance(lease->store());
            run_wait("maintenance", [&] { BackupTestAccess::WaitForGateWaiter(lease->store()); });
        }
        std::future<void> exclusive;
        {
            auto pin = BackupTestAccess::Pin(*table);
            exclusive = std::async(std::launch::async, [&] {
                auto store = BackupTestAccess::BeginExclusive(*table);
                BackupTestAccess::EndExclusive(*table, std::move(store));
            });
            auto lease = table->Acquire(); // pins prevent the transition to Busy
            WriteCounter(lease->store(), {0, 0}, 77);
        }
        exclusive.get();
    }
    auto readonly = Config(source); readonly.access_mode = AccessMode::kReadOnly;
    { TableCatalog catalog(readonly); assert(!Error([&] { (void)catalog.BackupTo(root / "ro", {}); }).empty()); }
    auto multi = Config(source); multi.allow_multiple_processes = true;
    { TableCatalog catalog(multi); assert(!Error([&] { (void)catalog.BackupTo(root / "multi", {}); }).empty()); }
}
}
// A background checkpoint that writes a chunk's files without its lock holds
// maintenance admission, so a backup waits for it, then pins the image, the
// WAL and the coordinate index it leaves, with the write made meanwhile.
void BackupWaitsForBackgroundCheckpointFiles() {
    ScopedTempDir temp("chunkdb-backup-checkpoint-files");
    const auto root = std::filesystem::canonical(temp.path());
    auto config = Config(root / "source");
    config.background_maintenance = true;
    config.default_options.checkpoint_update_interval = 1U;
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    {
        auto lease = catalog.Find("default")->Acquire();
        auto& store = lease->store();
        store.WalBarrier();
        store.ArmCheckpointBeforeWalRemovalPauseForTests();
        WriteCounter(store, {0, 0}, 7U);
        assert(store.WaitForCheckpointBeforeWalRemovalForTests());
        WriteCounter(store, {0, 0}, 8U);
        auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
        const bool waited = backup.wait_for(200ms) != std::future_status::ready;
        store.ResumeCheckpointBeforeWalRemovalForTests();
        (void)backup.get();
        assert(waited);
    }
    ValidateBackupInventory(root / "backup", ReadBackupRecord(root / "backup"));
    RestoreBackup(root / "backup", root / "restored");
    TableCatalog restored(Config(root / "restored"));
    auto lease = restored.Find("default")->Acquire();
    assert(ReadCounter(lease->store(), {0, 0}) == 8U);
}

void DeferredCheckpointResumesAfterBackup() {
    ScopedTempDir temp("chunkdb-backup-resume-checkpoint");
    const auto root = std::filesystem::canonical(temp.path());
    auto config = Config(root / "source");
    config.background_relaxed_checkpoints = true;
    config.default_options.checkpoint_update_interval = 2U;
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    auto lease = catalog.Find("default")->Acquire();
    auto& store = lease->store();
    WriteCounter(store, {0, 0}, 7U);
    WriteCounter(store, {0, 0}, 8U);
    const auto image = ChunkDataPath(store.data_dir(), store.geometry(), {0, 0});

    Pause pause(BackupTestHook::Point::kAfterCut);
    catalog.SetBackupHookForTests(&pause);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    pause.Wait();
    store.ArmCheckpointBeforeWalRemovalPauseForTests();
    WriteCounter(store, {0, 0}, 9U);
    BackupTestAccess::WaitForDeferredCheckpoint(store);
    for (std::uint64_t value = 10U; value <= 17U; ++value) WriteCounter(store, {0, 0}, value);
    BackupTestAccess::CheckEvictionRunsWhileCheckpointDeferred(store);
    assert(!std::filesystem::exists(image));
    pause.Release();
    (void)backup.get();
    catalog.SetBackupHookForTests(nullptr);

    assert(store.WaitForCheckpointBeforeWalRemovalForTests());
    store.ResumeCheckpointBeforeWalRemovalForTests();
    store.WalBarrier();
    assert(std::filesystem::exists(image));
    assert(store.RuntimeStats().background_checkpoints == 1U);
    assert(ReadCounter(store, {0, 0}) == 17U);
}

void BackupAdmissionReleasesQueuedWriter() {
    ScopedTempDir temp("chunkdb-backup-wakes-queued-writer");
    const auto root = std::filesystem::canonical(temp.path());
    auto config = Config(root / "source");
    config.background_relaxed_checkpoints = true;
    config.default_options.checkpoint_update_interval = 1U;
    config.maintenance_workers = 1U;
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    auto lease = catalog.Find("default")->Acquire();
    auto& store = lease->store();
    const auto pool = BackupTestAccess::MaintenanceWorkers(store);
    std::promise<void> entered, release;
    const auto released = release.get_future();
    const auto blocker = pool->MakeTask([&] { entered.set_value(); released.wait(); return false; });
    assert(pool->Notify(blocker));
    assert(entered.get_future().wait_for(10s) == std::future_status::ready);
    for (std::uint32_t value = 1U; value <= 4U; ++value) WriteCounter(store, {0, 0}, value);
    auto writer = std::async(std::launch::async, [&] { WriteCounter(store, {0, 0}, 5U); });
    BackupTestAccess::WaitForQueuedWriters(store, 1U);

    Pause cut(BackupTestHook::Point::kAfterCut);
    catalog.SetBackupHookForTests(&cut);
    auto backup = std::async(std::launch::async, [&] { return catalog.BackupTo(root / "backup", {}); });
    cut.Wait();
    const bool writer_returned = writer.wait_for(10s) == std::future_status::ready;
    cut.Release();
    release.set_value();
    (void)backup.get();
    catalog.SetBackupHookForTests(nullptr);
    writer.get();
    assert(writer_returned);
    BackupTestAccess::WaitForMaintenance(store);
    assert(ReadCounter(store, {0, 0}) == 5U);
}

void DropDiscardsQueuedCheckpoints() {
    ScopedTempDir temp("chunkdb-drop-queued-checkpoints");
    auto config = Config(temp.path());
    config.background_relaxed_checkpoints = true;
    config.default_options.checkpoint_update_interval = 1U;
    config.maintenance_workers = 1U;
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    std::promise<void> entered, release;
    const auto released = release.get_future();
    std::shared_ptr<MaintenancePool> pool;
    std::shared_ptr<MaintenanceTask> blocker;
    {
        auto lease = catalog.Find("default")->Acquire();
        auto& store = lease->store();
        pool = BackupTestAccess::MaintenanceWorkers(store);
        blocker = pool->MakeTask([&] { entered.set_value(); released.wait(); return false; });
        assert(pool->Notify(blocker));
        assert(entered.get_future().wait_for(10s) == std::future_status::ready);
        for (std::int64_t x = 0; x < 8; ++x) WriteCounter(store, {x, 0}, 7U);
        assert(store.RuntimeStats().background_queue_depth == 8U);
    }
    auto drop = std::async(std::launch::async, [&] { catalog.Drop("default"); });
    const bool dropped_while_queued = drop.wait_for(10s) == std::future_status::ready;
    release.set_value();
    drop.get();
    assert(!pool->Wait(blocker));
    assert(dropped_while_queued && catalog.Find("default") == nullptr);
}

int main(int argc, char** argv) {
#ifdef _WIN32
    SetErrorMode(SEM_FAILCRITICALERRORS | SEM_NOGPFAULTERRORBOX);
    _set_error_mode(_OUT_TO_STDERR);
#endif
    if (argc == 2 && std::string_view(argv[1]) == "--retained-index") { RetainedIdentityCutAndRestore(); FailedIndexRefusesBackup(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--cancel-wal-replay") { CancelBetweenBoundedWalReplayReads(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--batched-eviction") { BatchedEvictionDuringPin(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--waiting-maintenance") {
        WaitingBackupDefersCheckpoints(); DeferredCheckpointResumesAfterBackup(); BackupAdmissionReleasesQueuedWriter(); return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--dropped-table") {
#ifdef _WIN32
        DirectoryMoveWithOpenIndexLinks();
#endif
        DropDuringStagedIndexRead(); DropWaitsForSnapshotPins(); DropMoveFailureReturnsError();
        DropDiscardsQueuedCheckpoints(); return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--cold-registry") { ColdPinAndStagingAlias(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--review-pin-regressions") {
        BatchedEvictionDuringPin(); WaitingBackupDefersCheckpoints(); DropWaitsForSnapshotPins(); ColdPinAndStagingAlias(); return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--staging-collision-regression") { StagingCollisionRetainsExistingEntry(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--staging-owner-regression") { StagingOwnerValidation(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--staging-cleanup-alias") { StagingCleanupAliasReplacement(); StagingCleanupRootReplacement(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--staging-cleanup-root") { StagingCleanupRootReplacement(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--orphaned-staging") { OrphanedStagingCleanup(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--path-regressions") { TargetComponentReplacement(); StagingOwnerValidation(); StagingCollisionRetainsExistingEntry(); PathDurabilityFailuresRemainGuarded(); SharedTargetDirectories(); return 0; }
    TargetComponentReplacement(); StagingCollisionRetainsExistingEntry(); PathDurabilityFailuresRemainGuarded(); SharedTargetDirectories();
    if (argc == 2 && std::string_view(argv[1]) == "--completion") {
        CompletionWaitSleepsUntilCancelOrWrite(); CompletionAndPoison(); CommitBeforeIntentRemoval(); return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--generation") { FailedGenerationAndEmptyCatalog(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--pin-regressions") {
        PlainWriterBounds(true); PlainWriterBounds(false); EndedFeedDoesNotClearNewProducers();
        PerTableDdlProgress(); ColdPinAndStagingAlias(); ColdTailRepairPreservesPinnedInode();
        ConditionalRollbackPreservesPinnedPrefix(); CleanupWarningAndAliasRestart(); StagingOwnerValidation(); return 0;
    }
    PlainWriterBounds(true); PlainWriterBounds(false); EndedFeedDoesNotClearNewProducers();
    BatchedEvictionDuringPin(); WaitingBackupDefersCheckpoints(); BackupWaitsForBackgroundCheckpointFiles();
#ifdef _WIN32
    DirectoryMoveWithOpenIndexLinks();
#endif
    DropDuringStagedIndexRead(); DropWaitsForSnapshotPins(); DropMoveFailureReturnsError();
    DeferredCheckpointResumesAfterBackup();
    BackupAdmissionReleasesQueuedWriter();
    DropDiscardsQueuedCheckpoints();
    PerTableDdlProgress(); ColdPinAndStagingAlias(); ColdTailRepairPreservesPinnedInode();
    ConditionalRollbackPreservesPinnedPrefix(); CleanupWarningAndAliasRestart(); OrphanedStagingCleanup(); StagingOwnerValidation(); StagingCleanupAliasReplacement(); StagingCleanupRootReplacement();
    CrcChunks();
    RetainedIdentityCutAndRestore();
    FailedIndexRefusesBackup();
    CancelBetweenBoundedWalReplayReads();
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal, DurabilityMode::kFsyncCheckpoint}) {
        CutAndProgress(mode); AcknowledgedLoad(mode);
    }
    CopyReleasesHoldsAndBusy(); TargetAndCancellation(); CompletionWaitSleepsUntilCancelOrWrite();
    CompletionAndPoison(); CommitBeforeIntentRemoval(); FailedGenerationAndEmptyCatalog(); CancelCatalogWaitAndRestrictions();
    for (unsigned defect = 0; defect < 5U; ++defect) ColdRecovery(defect);
    CancelMultiTableCapture();
    CommitDuringBackup(BackupTestHook::Point::kBeforeStagingCreate);
    CommitDuringBackup(BackupTestHook::Point::kAfterCut);
    CommitDuringBackup(BackupTestHook::Point::kBeforeCopy);
    CommitDuringBackup(BackupTestHook::Point::kBeforeStagingCreate, true);
    CommitDuringBackup(BackupTestHook::Point::kAfterCut, true);
    CommitWhileDdlWaitsForBackup(false);
    CommitWhileDdlWaitsForBackup(true);
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal, DurabilityMode::kFsyncCheckpoint})
        MultiTableCommonCut(mode);
    std::puts("backup core passed: single-table and common cuts in 3 modes, concurrent load, cold recovery and focused regressions");
}
