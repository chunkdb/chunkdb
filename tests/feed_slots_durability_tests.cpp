#include <algorithm>
#include <atomic>
#include <cassert>
#include <condition_variable>
#include <fstream>
#include <future>
#include <ios>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <vector>
#include <utility>

#include "feed_slots.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "directory_alias_test_utils.hpp"
#include "feature_flags.hpp"
#include "feed_test_utils.hpp"
#include "slot_watch.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::feed_test;
using chunkdb::test::ScopedTempDir;

class DiagnosticSink {
  public:
    explicit DiagnosticSink(LogSink sink) { SetLogSinkForTests(std::move(sink)); }
    ~DiagnosticSink() { ResetLogSinkForTests(); }
    DiagnosticSink(const DiagnosticSink&) = delete;
    DiagnosticSink& operator=(const DiagnosticSink&) = delete;
};

CatalogConfig Configuration(const std::filesystem::path& path) {
    auto config = Config(path);
    config.slot_sync_interval = std::chrono::hours(1);
    config.default_options.wal_group_commit_updates = 1000U;
    return config;
}
std::filesystem::path TablePath(const std::filesystem::path& root) { return root / "tables" / "default"; }
std::size_t Archives(const std::filesystem::path& root) {
    const auto path = TablePath(root) / kFeedArchiveDirName;
    if (!std::filesystem::exists(path)) return 0U;
    std::size_t result = 0U;
    for (const auto& file : std::filesystem::directory_iterator(path))
        if (file.path().extension() == ".wal") ++result;
    return result;
}
class SyncPause : public FeedSlotTestHook {
  public:
    explicit SyncPause(Point point) : point_(point) {}
    void Run(Point point, std::uint64_t captured) override {
        if (point != point_) return;
        std::unique_lock lock(mutex_);
        if (entered_) return;
        entered_ = true;
        captured_ = captured;
        cv_.notify_all();
        cv_.wait(lock, [&] { return released_; });
    }
    std::uint64_t Wait() {
        std::unique_lock lock(mutex_);
        assert(cv_.wait_for(lock, 10s, [&] { return entered_; }));
        return captured_;
    }
    void Release() {
        std::lock_guard lock(mutex_);
        released_ = true;
        cv_.notify_all();
    }
  private:
    Point point_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool entered_ = false, released_ = false;
    std::uint64_t captured_ = 0U;
};

class SlotDiagnosticClock : public FeedSlotTestHook {
  public:
    void Run(Point point, std::uint64_t) override {
        if (point == Point::kBeforeFlush || point == Point::kBeforeSync) time_ += 300ms;
        if (point == Point::kBeforePersist) time_ += persist;
    }
    std::chrono::steady_clock::time_point SyncTime(std::chrono::steady_clock::time_point) const noexcept override {
        return time_;
    }
    std::chrono::milliseconds persist{400};
  private:
    std::chrono::steady_clock::time_point time_{};
};

void InlineCheckpointKeepsSlotBehindLiveWatch() {
    ScopedTempDir directory("chunkdb-feed-slots-live-prefix");
    auto config = Configuration(directory.path());
    config.default_options.checkpoint_update_interval = 1U;
    TableCatalog catalog(config);
    auto table = feed_test::CreateDefault(catalog);
    const auto start = table->CreateFeedSlot("consumer").position;
    auto slot = SlotWatch::Create(table, "consumer", {.progress_interval = 1h});
    assert(slot->Activate() && slot->position() == start);
    auto ordinary = table->SubscribeFeed();
    struct FrontierPause : FeedSlotTestHook {
        SyncPause flush{Point::kBeforeFlush};
        SyncPause persist{Point::kBeforePersist};
        void Run(Point point, std::uint64_t revision) override {
            flush.Run(point, revision);
            persist.Run(point, revision);
        }
    } pass;
    FeedSlotTestAccess::SetHook(*table, &pass);
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        store.ArmCheckpointPublishAttemptForTests(/*pause=*/true);
        std::thread writer([&] { store.SetBlockBits(0, 0, Bits(1)); });
        assert(store.WaitForCheckpointPublishAttemptForTests());
        const auto live = Next(*ordinary);
        assert(live->kind == FeedEntry::Kind::kChange && live->position.revision > start.revision);
        std::thread sync([&] { FeedSlotTestAccess::Sync(*table); });
        assert(pass.flush.Wait() == live->position.revision);
        const auto withheld = [&] {
            assert(FeedSlotTestAccess::GetStatus(*table, "consumer").durable_watermark == start.revision);
            assert(ReadFeedSlotRecords(TablePath(directory.path()), start.epoch)->durable_watermark == start.revision);
            (void)slot->WorkStep();
            assert(!slot->Take(kDefaultFeedBufferBytes));
        };
        withheld();
        pass.flush.Release();
        store.ResumeCheckpointPublishAttemptForTests();
        writer.join();
        assert(pass.persist.Wait() == live->position.revision);
        withheld();
        pass.persist.Release();
        sync.join();

        assert(FeedSlotTestAccess::GetStatus(*table, "consumer").durable_watermark == live->position.revision);
        assert(slot->WorkStep());
        const auto schema = slot->Take(kDefaultFeedBufferBytes);
        assert(schema && !schema->revision);
        slot->Consumed(schema->bytes->size());
        const auto change = slot->Take(kDefaultFeedBufferBytes);
        assert(change && change->revision == live->position.revision && *change->bytes == *live->protocol_frame);
        slot->Sent(*change->revision);
        slot->Consumed(change->bytes->size());
        (void)slot->WorkStep();
        assert(!slot->Take(kDefaultFeedBufferBytes));
    }
    FeedSlotTestAccess::SetHook(*table, nullptr);
    slot->Cancel();
    (void)slot->WorkStep();
}

void UnfinishedWriterHoldsDurableFrontier() {
    ScopedTempDir directory("chunkdb-feed-slots-pending-writer");
    TableCatalog catalog(Configuration(directory.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto start = table->CreateFeedSlot("consumer").position;
    { auto lease = table->Acquire();
      (void)lease->store().ReadChunkState(0, 0);
      (void)lease->store().ReadChunkState(1, 0); }
    Pause writer_pause(FeedTestHook::Point::kAfterVersion);
    FeedTestAccess::SetHook(*table, &writer_pause);
    std::thread low([&] { auto lease = table->Acquire(); lease->store().SetBlockBits(0, 0, Bits(1U)); });
    const auto reserved = writer_pause.Wait();
    std::uint64_t high_revision;
    { auto lease = table->Acquire();
      lease->store().SetBlockBits(4, 0, Bits(2U));
      high_revision = lease->store().GetChunkVersion(1, 0); }
    assert(high_revision > reserved);
    SyncPause sync_pause(FeedSlotTestHook::Point::kBeforeFlush);
    FeedSlotTestAccess::SetHook(*table, &sync_pause);
    std::thread sync([&] { FeedSlotTestAccess::Sync(*table); });
    const auto captured = sync_pause.Wait();
    assert(captured < reserved);
    writer_pause.Release();
    low.join();
    sync_pause.Release();
    sync.join();
    FeedTestAccess::SetHook(*table, nullptr);
    FeedSlotTestAccess::SetHook(*table, nullptr);
    const auto records = ReadFeedSlotRecords(TablePath(directory.path()), start.epoch);
    assert(records->durable_watermark == captured && records->durable_watermark < high_revision);
    { auto reader = table->ReadFeedArchive(start); assert(!reader.Next()); }
    FeedSlotTestAccess::Sync(*table);
    assert(table->ListFeedSlots()[0].durable_watermark >= high_revision);
    auto reader = table->ReadFeedArchive(start);
    assert(reader.Next()->position.revision == reserved);
    assert(reader.Next()->position.revision == high_revision);
    assert(!reader.Next());
}

void WritesDuringSyncWaitForNextPass() {
    ScopedTempDir directory("chunkdb-feed-slots-captured-frontier");
    TableCatalog catalog(Configuration(directory.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto start = table->CreateFeedSlot("consumer").position;
    std::uint64_t first;
    { auto lease = table->Acquire();
      (void)lease->store().ReadChunkState(1, 0);
      lease->store().SetBlockBits(0, 0, Bits(1U));
      first = lease->store().GetChunkVersion(0, 0); }
    SyncPause pause(FeedSlotTestHook::Point::kBeforeSync);
    FeedSlotTestAccess::SetHook(*table, &pause);
    std::thread sync([&] { FeedSlotTestAccess::Sync(*table); });
    const auto captured = pause.Wait();
    assert(captured >= first);
    std::uint64_t later;
    { auto lease = table->Acquire();
      lease->store().SetBlockBits(4, 0, Bits(2U));
      later = lease->store().GetChunkVersion(1, 0); }
    assert(later > captured);
    pause.Release();
    sync.join();
    FeedSlotTestAccess::SetHook(*table, nullptr);
    assert(ReadFeedSlotRecords(TablePath(directory.path()), start.epoch)->durable_watermark == captured);
    { auto reader = table->ReadFeedArchive(start);
      assert(reader.Next()->position.revision == first && !reader.Next()); }
    FeedSlotTestAccess::Sync(*table);
    assert(table->ListFeedSlots()[0].durable_watermark >= later);
    auto reader = table->ReadFeedArchive({start.epoch, first});
    assert(reader.Next()->position.revision == later && !reader.Next());
}

// Records every file and directory synced while it exists.
class SyncLog {
  public:
    SyncLog() {
        SetFileSyncObserverForTests([this](const std::filesystem::path& path) {
            std::lock_guard lock(mutex_);
            paths_.push_back(path);
            ++files_;
        });
        SetDirectorySyncObserverForTests([this](const std::filesystem::path& path) { Add(path); });
    }
    ~SyncLog() {
        SetFileSyncObserverForTests({});
        SetDirectorySyncObserverForTests({});
    }
    SyncLog(const SyncLog&) = delete;
    SyncLog& operator=(const SyncLog&) = delete;
    [[nodiscard]] bool Contains(const std::filesystem::path& path) const {
        const auto wanted = std::filesystem::weakly_canonical(path);
        std::lock_guard lock(mutex_);
        return std::any_of(paths_.begin(), paths_.end(),
            [&](const auto& synced) { return std::filesystem::weakly_canonical(synced) == wanted; });
    }
    [[nodiscard]] std::size_t FileCount() const {
        std::lock_guard lock(mutex_);
        return files_;
    }
  private:
    void Add(const std::filesystem::path& path) { std::lock_guard lock(mutex_); paths_.push_back(path); }
    mutable std::mutex mutex_;
    std::vector<std::filesystem::path> paths_;
    std::size_t files_ = 0U;
};
// Every large-chunk directory and WAL of the table, and the archive directory.
std::vector<std::filesystem::path> StoreArtifacts(const std::filesystem::path& root) {
    std::vector<std::filesystem::path> result{TablePath(root) / kFeedArchiveDirName};
    assert(std::filesystem::is_directory(result.front()));
    std::size_t wals = 0U;
    for (const auto& directory : std::filesystem::directory_iterator(TablePath(root))) {
        if (!directory.is_directory() || !directory.path().filename().string().starts_with("L_")) continue;
        result.push_back(directory.path());
        for (const auto& file : std::filesystem::directory_iterator(directory.path()))
            if (file.path().extension() == ".wal") { result.push_back(file.path()); ++wals; }
    }
    assert(result.size() >= 4U && wals >= 2U);
    return result;
}
void SetBlocks(Table& table, std::initializer_list<std::pair<std::int64_t, std::int64_t>> blocks, std::uint32_t value) {
    auto lease = table.Acquire();
    for (const auto& [x, y] : blocks) lease->store().SetBlockBits(x, y, Bits(value));
}
std::filesystem::path WalOf(Table& table, const std::filesystem::path& root, std::int64_t x, std::int64_t y) {
    auto lease = table.Acquire();
    const auto& geometry = lease->store().geometry();
    return ChunkWalPath(TablePath(root), geometry, geometry.BlockToChunk(x, y));
}

// A store's first pass syncs every WAL, large-chunk directory and the archive
// directory: files written before this process opened the table included.
void FirstPassSyncsEveryFile() {
    ScopedTempDir directory("chunkdb-feed-slots-first-pass");
    {
        TableCatalog catalog(Configuration(directory.path()));
        (void)feed_test::CreateDefault(catalog);
        auto table = catalog.Find("default");
        (void)table->CreateFeedSlot("consumer");
        SetBlocks(*table, {{0, 0}, {16, 0}}, 1U);
        { auto lease = table->Acquire(); lease->store().CheckpointForTests(0, 0); }
        SetBlocks(*table, {{0, 0}, {40, 40}}, 2U);
    }
    SlotDiagnosticClock clock;
    TableCatalog catalog(Configuration(directory.path()));
    auto table = catalog.Find("default");
    FeedSlotTestAccess::SetHook(*table, &clock);
    const SyncLog synced;
    std::string warning;
    const auto caller = std::this_thread::get_id();
    const DiagnosticSink sink([&](const std::string& line) {
        if (std::this_thread::get_id() == caller && line.find("feed slot pass was slow") != std::string::npos) warning = line;
    });
    FeedSlotTestAccess::Sync(*table);
    const auto artifacts = StoreArtifacts(directory.path());
    for (const auto& path : artifacts) assert(synced.Contains(path));
    const auto files = [](const std::string& line) {
        const auto at = line.find(" files=");
        assert(at != std::string::npos);
        return std::stoull(line.substr(at + 7U));
    };
    assert(warning.find("first_pass=true") != std::string::npos);
    const auto wals = std::count_if(artifacts.begin(), artifacts.end(), [](const auto& path) { return path.extension() == ".wal"; });
    assert(files(warning) >= static_cast<std::size_t>(wals));

    // No frontier advance or pending writes: only the overflow sweep syncs files.
    { auto lease = table->Acquire(); lease->store().ForceUnsyncedOverflowForTests(); }
    const auto before = synced.FileCount();
    warning.clear();
    FeedSlotTestAccess::Sync(*table);
    assert(warning.find("first_pass=false") != std::string::npos && warning.find("whole_directory=true") != std::string::npos);
    assert(synced.FileCount() > before && files(warning) == synced.FileCount() - before);
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

void SlowSlotPassWarnsAfterPublishing() {
    ScopedTempDir directory("chunkdb-feed-slots-warning");
    SlotDiagnosticClock clock;
    TableCatalog catalog(Configuration(directory.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    (void)table->CreateFeedSlot("consumer");
    bool notified = false;
    const auto caller = std::this_thread::get_id();
    auto witness = table->SubscribeFeed({.notify = [&] {
        if (std::this_thread::get_id() == caller) notified = true;
    }});
    FeedSlotTestAccess::SetHook(*table, &clock);
    std::string warning;
    std::future<std::uint64_t> durable;
    bool notified_before_warning = false, could_take_locks = false;
    const DiagnosticSink sink([&](const std::string& line) {
        if (std::this_thread::get_id() != caller || line.find("feed slot pass was slow") == std::string::npos) return;
        warning = line;
        notified_before_warning = notified;
        durable = std::async(std::launch::async, [&] {
            const auto watermark = table->ListFeedSlots().front().durable_watermark;
            auto lease = table->Acquire();
            lease->store().WalBarrier();
            return watermark;
        });
        could_take_locks = durable.wait_for(10s) == std::future_status::ready;
        throw std::ios_base::failure("injected slot diagnostic output failure");
    });
    SetBlocks(*table, {{0, 0}}, 1U);
    clock.persist = 399ms;
    FeedSlotTestAccess::Sync(*table);
    assert(warning.empty());

    SetBlocks(*table, {{0, 0}}, 2U);
    std::uint64_t revision;
    { auto lease = table->Acquire(); revision = lease->store().GetChunkVersion(0, 0); }
    clock.persist = 400ms;
    notified = false;
    FeedSlotTestAccess::Sync(*table);
    FeedSlotTestAccess::SetHook(*table, nullptr);
    assert(warning.find(" WARN store ") != std::string::npos);
    assert(warning.find("total_ms=1000 flush_ms=300 sync_ms=300 persist_ms=400") != std::string::npos);
    assert(warning.find(" chunks=1 ") != std::string::npos);
    assert(notified_before_warning && could_take_locks && durable.get() == revision);
    SetBlocks(*table, {{0, 0}}, 3U); // The diagnostic failure did not fence the store.
}

void SlowSlotWorkerWarnsAfterRetention() {
    struct SlowAck : FeedSlotTestHook {
        void Run(Point point, std::uint64_t) override {
            if (point == Point::kAfterAckPersist) persisted = true;
            if (point == Point::kAfterRetention) retained = std::exchange(persisted, false);
        }
        std::chrono::steady_clock::duration AckRetentionElapsed(std::chrono::steady_clock::duration) noexcept override {
            return std::exchange(retained, false) ? 1s : 0s;
        }
        bool persisted = false, retained = false;
    } hook;
    ScopedTempDir directory("chunkdb-feed-slots-ack-warning");
    TableCatalog catalog(Configuration(directory.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto start = table->CreateFeedSlot("consumer").position;
    SetBlocks(*table, {{0, 0}}, 1U);
    FeedSlotTestAccess::Sync(*table);
    const auto frontier = table->ListFeedSlots().front().durable_watermark;
    assert(frontier > start.revision);
    std::promise<std::string> logged;
    auto warning = logged.get_future();
    const DiagnosticSink sink([&](const std::string& line) {
        if (line.find("feed slot acknowledgement and retention step was slow") != std::string::npos) logged.set_value(line);
    });
    FeedSlotTestAccess::SetHook(*table, &hook);
    FeedSlotTestAccess::StageAck(*table, "consumer", {start.epoch, frontier});
    assert(warning.wait_for(10s) == std::future_status::ready);
    const auto line = warning.get();
    assert(line.find(" WARN store ") != std::string::npos && line.ends_with(" total_ms=1000 slots=1"));
    assert(table->ListFeedSlots().front().position.revision == frontier);
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

// Change the worker clock only after ordinary subscription admission has
// joined the old worker, when the feed is about to resume.
class AckWorkerSchedule final : public FeedSlotTestHook, public FeedTestHook {
  public:
    using Clock = std::chrono::steady_clock;
    Clock::time_point AckWorkerTime(Clock::time_point) const noexcept override {
        return Clock::time_point(Clock::duration(ticks_.load()));
    }
    Clock::time_point SyncWorkerTime(Clock::time_point now) const noexcept override {
        return sync_due_.exchange(false) ? now + 1h : now;
    }
    void Run(FeedTestHook::Point point, std::uint64_t) override {
        if (point != FeedTestHook::Point::kBeforeResume) return;
        const auto advance = advance_.exchange(0);
        if (advance == 0) return;
        ticks_.fetch_add(advance);
        sync_due_.store(sync_on_resume_.exchange(false));
        ++restarts_;
    }
    void Run(FeedSlotTestHook::Point point, std::uint64_t) override {
        std::lock_guard lock(mutex_);
        if (point == FeedSlotTestHook::Point::kAfterAckPersist) ++persisted_;
        if (point == FeedSlotTestHook::Point::kAfterRetention) ++retained_;
        if (point != FeedSlotTestHook::Point::kBeforeAckWorkerWait) return;
        observed_restart_ = restarts_.load();
        cv_.notify_all();
    }
    void AdvanceOnResume(bool sync_due = false, std::chrono::milliseconds advance = 100ms) {
        sync_on_resume_.store(sync_due);
        advance_.store(std::chrono::duration_cast<Clock::duration>(advance).count());
    }
    void StartClock() { ticks_.store((Clock::now() + 1s).time_since_epoch().count()); }
    void RequirePersistedBeforeWait(unsigned restart, unsigned writes, unsigned retentions = 0U) {
        std::unique_lock lock(mutex_);
        assert(cv_.wait_for(lock, 10s, [&] { return observed_restart_ == restart; }));
        assert(persisted_ == writes);
        assert(retained_ >= retentions);
    }
  private:
    std::atomic<Clock::duration::rep> ticks_{0};
    std::atomic<Clock::duration::rep> advance_{0};
    std::atomic<bool> sync_on_resume_{false};
    mutable std::atomic<bool> sync_due_{false};
    std::atomic<unsigned> restarts_{0U};
    std::mutex mutex_;
    std::condition_variable cv_;
    std::optional<unsigned> observed_restart_{};
    unsigned persisted_ = 0U, retained_ = 0U;
};

void AckDeadlineSurvivesRestart() {
    AckWorkerSchedule schedule;
    ScopedTempDir directory("chunkdb-feed-slots-ack-restart");
    TableCatalog catalog(Configuration(directory.path()));
    auto table = feed_test::CreateDefault(catalog);
    const auto start = table->CreateFeedSlot("consumer").position;
    SetBlocks(*table, {{0, 0}}, 1U);
    FeedSlotTestAccess::Sync(*table);
    const auto frontier = table->ListFeedSlots().front().durable_watermark;
    assert(frontier > start.revision);
    // AFTER establishes the client's already applied position. Accept its
    // ACK through a real slot watch and keep that watch alive during churn.
    auto slot = SlotWatch::Create(table, "consumer", {.after = FeedPosition{start.epoch, frontier}, .progress_interval = 1h});
    assert(slot->Activate() && slot->Ack(frontier) == SlotWatch::AckResult::kAccepted);
    schedule.StartClock();
    FeedSlotTestAccess::SetHook(*table, &schedule);
    schedule.RequirePersistedBeforeWait(0U, 0U);
    (void)slot->WorkStep();
    assert(table->ListFeedSlots().front().position == start);

    FeedTestAccess::SetHook(*table, &schedule);
    schedule.AdvanceOnResume();
    auto ordinary = table->SubscribeFeed();
    schedule.RequirePersistedBeforeWait(1U, 1U);
    assert(table->ListFeedSlots().front().position.revision == frontier);
    FeedTestAccess::SetHook(*table, nullptr);
    FeedSlotTestAccess::SetHook(*table, nullptr);
    slot->Cancel();
    assert(slot->WorkStep());
}

void FrontierRunsBeforeAckCheck(bool explicit_interval) {
    class FrontierPause final : public SyncPause {
      public:
        using Clock = std::chrono::steady_clock;
        explicit FrontierPause(bool full_pass) : SyncPause(Point::kBeforePersist), full_pass_(full_pass) {}
        Clock::time_point AckWorkerTime(Clock::time_point) const noexcept override { return ack_time_; }
        void Run(Point point, std::uint64_t captured) override {
            assert((full_pass_ || point != Point::kBeforeFlush) && "periodic fsync-wal pass swept resident chunks");
            if (point == Point::kBeforePersist && captured > baseline) {
                entered_ = true;
                SyncPause::Run(point, captured);
            }
            if (point == Point::kBeforeAckWorkerWait && std::exchange(entered_, false))
                std::call_once(published_once_, [&] { published.set_value(); });
        }
        std::uint64_t baseline = 0U;
        std::promise<void> published;
      private:
        const bool full_pass_;
        const Clock::time_point ack_time_ = Clock::now() - 1h;
        bool entered_ = false;
        std::once_flag published_once_;
    } pause(explicit_interval);
    ScopedTempDir directory("chunkdb-feed-slots-fast-frontier");
    auto config = Config(directory.path());
    config.shared_durability_log_for_new_tables = false;
    config.default_options.durability_mode = DurabilityMode::kFsyncWal;
    if (explicit_interval) config.slot_sync_interval = 150ms;
    TableCatalog catalog(config);
    auto table = feed_test::CreateDefault(catalog);
    const auto start = table->CreateFeedSlot("consumer").position;
    pause.baseline = start.revision;
    auto live = table->SubscribeFeed();
    auto published = pause.published.get_future();
    FeedSlotTestAccess::SetHook(*table, &pause);
    SetBlocks(*table, {{0, 0}}, 1U);
    const auto change = Next(*live);
    assert(change->kind == FeedEntry::Kind::kChange && change->position.revision > start.revision);
    const auto cut = pause.Wait();
    const auto waiting = FeedSlotTestAccess::GetStatus(*table, "consumer");
    pause.Release();
    assert(cut == change->position.revision && waiting.durable_watermark == start.revision);
    assert(published.wait_for(10s) == std::future_status::ready);
    FeedSlotTestAccess::SetHook(*table, nullptr);
    const auto records = ReadFeedSlotRecords(TablePath(directory.path()), start.epoch);
    assert(records && records->durable_watermark == cut && records->slots.front().written == start.revision);
    auto reader = table->ReadFeedArchive(start);
    const auto replay = reader.Next();
    assert(replay && replay->position == change->position && !reader.Next());
}

void FrontierDeadlineSurvivesRestart(bool shared_log) {
    class FrontierSchedule final : public FeedTestHook, public FeedSlotTestHook {
      public:
        using Clock = std::chrono::steady_clock;
        Clock::time_point AckWorkerTime(Clock::time_point) const noexcept override { return frozen_; }
        Clock::time_point SyncWorkerTime(Clock::time_point) const noexcept override {
            return resumed_.load() ? frozen_ + 2h : frozen_;
        }
        void Run(FeedTestHook::Point point, std::uint64_t) override {
            // Admission has already joined the old worker here.
            if (point == FeedTestHook::Point::kBeforeResume) resumed_.store(true);
        }
        void Run(FeedSlotTestHook::Point point, std::uint64_t captured) override {
            if (point == FeedSlotTestHook::Point::kBeforeFlush) swept_ = true;
            if (point == FeedSlotTestHook::Point::kBeforePersist) {
                if (resumed_.load()) {
                    assert(synced.Contains(wal));
                    assert(synced.Contains(wal.parent_path()));
                }
                captured_ = captured;
            }
            if (point == FeedSlotTestHook::Point::kBeforeAckWorkerWait && resumed_.load())
                std::call_once(first_wait_, [&] { before_wait.set_value(std::pair{captured_, swept_}); });
        }
        std::promise<std::pair<std::uint64_t, bool>> before_wait;
        SyncLog synced;
        std::filesystem::path wal;
      private:
        const Clock::time_point frozen_ = Clock::now() - 1h;
        std::atomic<bool> resumed_{false};
        std::once_flag first_wait_;
        std::uint64_t captured_ = 0U;
        bool swept_ = false;
    };
    for (const auto interval : {0ms, 100ms, 150ms}) {
        FrontierSchedule schedule;
        ScopedTempDir directory("chunkdb-feed-slots-frontier-restart");
        auto store_config = txn_test::Config(directory.path(), DurabilityMode::kFsyncWal);
        assert(store_config.slot_sync_interval.count() == 100);
        if (interval != 0ms) store_config.slot_sync_interval = interval;
        // A default-valued override uses the full pass. Other non-default
        // values remain valid for callers that only assign the duration.
        store_config.slot_sync_interval_explicit = interval == 100ms;
        auto config = CatalogConfigFromStoreConfig(store_config);
        config.shared_durability_log_for_new_tables = shared_log;
        assert(config.slot_sync_interval.count() == store_config.slot_sync_interval.count());
        TableCatalog catalog(config);
        auto table = feed_test::CreateDefault(catalog);
        const auto start = table->CreateFeedSlot("consumer").position;
        schedule.wal = WalOf(*table, directory.path(), 0, 0);
        FeedSlotTestAccess::SetHook(*table, &schedule);
        auto before_wait = schedule.before_wait.get_future();
        std::uint64_t revision;
        {
            auto lease = table->Acquire();
            assert(((lease->store().features().incompat & kFeatureSharedDurabilityLog) != 0U) == shared_log);
            lease->store().SetBlockBits(0, 0, Bits(1U));
            revision = lease->store().GetChunkVersion(0, 0);
        }
        // A shared group made the change durable. The slot pass still
        // owes the native archive file and its directory a sync.
        assert(schedule.synced.Contains(schedule.wal) == !shared_log);
        assert(FeedSlotTestAccess::GetStatus(*table, "consumer").durable_watermark == start.revision);
        FeedTestAccess::SetHook(*table, &schedule);
        auto ordinary = table->SubscribeFeed();
        assert(before_wait.wait_for(10s) == std::future_status::ready);
        const auto [captured, swept] = before_wait.get();
        assert(captured == revision && swept == (interval != 0ms));
        assert(FeedSlotTestAccess::GetStatus(*table, "consumer").durable_watermark == revision);
        FeedTestAccess::SetHook(*table, nullptr);
        FeedSlotTestAccess::SetHook(*table, nullptr);
    }
}

void FastFrontierPublicationDoesNotHoldWriterLocks() {
    for (const bool conditional : {true, false}) {
        SyncPause pause(FeedSlotTestHook::Point::kBeforePersist);
        ScopedTempDir directory("chunkdb-feed-slots-frontier-publish");
        auto config = Config(directory.path());
        config.shared_durability_log_for_new_tables = false;
        config.default_options.durability_mode = DurabilityMode::kFsyncWal;
        config.default_options.checkpoint_update_interval = 2U;
        config.background_maintenance = false;
        TableCatalog catalog(config);
        auto table = feed_test::CreateDefault(catalog);
        const auto start = table->CreateFeedSlot("consumer").position;
        FeedSlotTestAccess::SetHook(*table, &pause);
        auto lease = table->Acquire();
        auto& store = lease->store();
        store.SetBlockBits(0, 0, Bits(1U));
        const auto cut = pause.Wait();
        assert(cut > start.revision);
        if (conditional) store.ArmWalBoundarySyncPauseForTests();
        else store.ArmCheckpointPublishAttemptForTests();
        auto writer = std::async(std::launch::async, [&] {
            if (conditional) {
                const auto state = store.ReadChunkState(0, 0);
                auto payload = state.payload;
                payload[0] ^= 1U;
                return store.CasChunkStateBytes(0, 0, state.version, payload, state.presence_bitmap).ok;
            }
            store.SetBlockBits(0, 0, Bits(2U));
            // The threshold of two uses a hysteresis target of three.
            store.SetBlockBits(0, 0, Bits(3U));
            return true;
        });
        const bool reached = conditional ? store.WaitForWalBoundarySyncPauseForTests()
                                         : store.WaitForCheckpointPublishAttemptForTests();
        if (conditional) store.ResumeWalBoundarySyncForTests();
        const bool finished = writer.wait_for(10s) == std::future_status::ready;
        pause.Release();
        const bool applied = writer.get();
        lease.reset();
        FeedSlotTestAccess::SetHook(*table, nullptr);
        assert(reached && finished && applied);
    }
}

void BackgroundAckFailure(bool ambiguous) {
    AckWorkerSchedule schedule;
    ScopedTempDir directory("chunkdb-feed-slots-background-ack-failure");
    TableCatalog catalog(Configuration(directory.path()));
    auto table = feed_test::CreateDefault(catalog);
    const auto start = table->CreateFeedSlot("consumer").position;
    SetBlocks(*table, {{0, 0}}, 1U);
    FeedSlotTestAccess::Sync(*table);
    const auto frontier = table->ListFeedSlots().front().durable_watermark;
    assert(frontier > start.revision);
    const auto file = TablePath(directory.path()) / kFeedSlotsFileName;
    const auto before = LoadFile(file);
    std::promise<std::string> logged;
    auto message = logged.get_future();
    std::once_flag observed;
    const DiagnosticSink sink([&](const std::string& line) {
        if (line.find("acknowledgement persistence deferred") != std::string::npos ||
            line.find("feed slot durability frozen") != std::string::npos)
            std::call_once(observed, [&] { logged.set_value(line); });
    });
    schedule.StartClock();
    FeedSlotTestAccess::SetHook(*table, &schedule);
    schedule.RequirePersistedBeforeWait(0U, 0U);
    FeedSlotTestAccess::StageAck(*table, "consumer", {start.epoch, frontier});
    FeedTestAccess::SetHook(*table, &schedule);
    std::unique_ptr<FeedSubscription> ordinary;
    {
        txn_test::ScopedEnv failure(ambiguous ? "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE"
            : "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE", "1");
        schedule.AdvanceOnResume();
        ordinary = table->SubscribeFeed();
        assert(message.wait_for(10s) == std::future_status::ready);
        const auto line = message.get();
        if (ambiguous) assert(line.find("feed slot durability frozen") != std::string::npos);
        else assert(line.find("acknowledgement persistence deferred") != std::string::npos);
    }
    assert(table->ListFeedSlots().front().position == start);
    if (ambiguous) {
        assert(LoadFile(file) != before);
        assert(txn_test::Throws([&] { SetBlocks(*table, {{0, 0}}, 2U); }));
    } else {
        assert(LoadFile(file) == before);
        SetBlocks(*table, {{0, 0}}, 2U);
        schedule.RequirePersistedBeforeWait(1U, 0U);
        schedule.AdvanceOnResume();
        ordinary.reset();
        schedule.RequirePersistedBeforeWait(2U, 1U);
        assert(table->ListFeedSlots().front().position.revision == frontier);
    }
    FeedTestAccess::SetHook(*table, nullptr);
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

void DeferredAckProtectsRetention() {
    AckWorkerSchedule schedule;
    ScopedTempDir directory("chunkdb-feed-slots-deferred-ack-retention");
    auto config = Configuration(directory.path());
    config.slot_max_bytes = 1U;
    TableCatalog catalog(config);
    auto table = feed_test::CreateDefault(catalog);
    const auto start = table->CreateFeedSlot("consumer").position;
    (void)table->CreateFeedSlot("unacknowledged");
    {
        auto lease = table->Acquire();
        lease->store().SetBlockBits(0, 0, Bits(1U));
        lease->store().CheckpointForTests(0, 0);
    }
    FeedSlotTestAccess::Sync(*table);
    const auto frontier = table->ListFeedSlots().front().durable_watermark;
    assert(frontier > start.revision && Archives(directory.path()) == 1U);
    schedule.StartClock();
    FeedSlotTestAccess::SetHook(*table, &schedule);
    schedule.RequirePersistedBeforeWait(0U, 0U);
    FeedSlotTestAccess::StageAck(*table, "consumer", {start.epoch, frontier});
    FeedTestAccess::SetHook(*table, &schedule);
    std::unique_ptr<FeedSubscription> ordinary;
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE", "1");
        schedule.AdvanceOnResume(true);
        ordinary = table->SubscribeFeed();
        schedule.RequirePersistedBeforeWait(1U, 0U, 1U);
    }
    const auto slots = table->ListFeedSlots();
    assert(slots.size() == 1U && slots.front().name == "consumer" && slots.front().position == start);
    assert(Archives(directory.path()) == 1U);
    schedule.AdvanceOnResume();
    ordinary.reset();
    schedule.RequirePersistedBeforeWait(2U, 1U, 2U);
    const auto saved = table->ListFeedSlots();
    assert(saved.size() == 1U && saved.front().position.revision == frontier);
    assert(Archives(directory.path()) == 0U);
    FeedTestAccess::SetHook(*table, nullptr);
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

void PersistentAckFailureFencesTable() {
    AckWorkerSchedule schedule;
    ScopedTempDir directory("chunkdb-feed-slots-persistent-ack-failure");
    auto config = Configuration(directory.path());
    config.slot_max_bytes = 1U;
    TableCatalog catalog(config);
    auto table = feed_test::CreateDefault(catalog);
    const auto start = table->CreateFeedSlot("consumer").position;
    {
        auto lease = table->Acquire();
        lease->store().SetBlockBits(0, 0, Bits(1U));
        lease->store().CheckpointForTests(0, 0);
    }
    FeedSlotTestAccess::Sync(*table);
    const auto frontier = table->ListFeedSlots().front().durable_watermark;
    const auto file = TablePath(directory.path()) / kFeedSlotsFileName;
    const auto before = LoadFile(file);
    assert(frontier > start.revision && Archives(directory.path()) == 1U);

    std::promise<std::string> frozen;
    auto failure_log = frozen.get_future();
    std::once_flag observed;
    const DiagnosticSink sink([&](const std::string& line) {
        if (line.find("feed slot durability frozen") != std::string::npos)
            std::call_once(observed, [&] { frozen.set_value(line); });
    });
    schedule.StartClock();
    FeedSlotTestAccess::SetHook(*table, &schedule);
    schedule.RequirePersistedBeforeWait(0U, 0U);
    FeedSlotTestAccess::StageAck(*table, "consumer", {start.epoch, frontier});
    FeedTestAccess::SetHook(*table, &schedule);
    std::unique_ptr<FeedSubscription> ordinary;
    constexpr auto failpoint = "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE";
    {
        txn_test::ScopedEnv failure(failpoint, "1");
        schedule.AdvanceOnResume(true);
        ordinary = table->SubscribeFeed();
        schedule.RequirePersistedBeforeWait(1U, 0U, 1U);
    }
    assert(LoadFile(file) == before && Archives(directory.path()) == 1U);
    SetBlocks(*table, {{0, 0}}, 2U); // A definite failure leaves the store writable during the retry window.
    {
        txn_test::ScopedEnv failure(failpoint, "1");
        schedule.AdvanceOnResume(false, 500ms);
        ordinary.reset();
        schedule.RequirePersistedBeforeWait(2U, 0U, 1U);
    }
    assert(LoadFile(file) == before && Archives(directory.path()) == 1U);
    {
        // Fail every attempted publication. The second deferral and worker
        // restarts must not extend the deadline set by the first failure.
        txn_test::ScopedEnv failure(failpoint, "1");
        schedule.AdvanceOnResume(false, 500ms);
        ordinary = table->SubscribeFeed();
        assert(failure_log.wait_for(10s) == std::future_status::ready);
        assert(failure_log.get().find("after temp flush and close before replace") != std::string::npos);
    }
    assert(txn_test::Throws([&] { SetBlocks(*table, {{0, 0}}, 3U); }));
    assert(txn_test::Throws([&] { FeedSlotTestAccess::Retain(*table); }));
    assert(table->ListFeedSlots().front().position == start);
    assert(LoadFile(file) == before && Archives(directory.path()) == 1U);
    FeedTestAccess::SetHook(*table, nullptr);
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

void CompletedArchivePassAllowsReclamation() {
    ScopedTempDir directory("chunkdb-feed-slots-completed-pass-retention");
    TableCatalog catalog(Configuration(directory.path()));
    auto table = feed_test::CreateDefault(catalog);
    const auto start = table->CreateFeedSlot("consumer").position;
    {
        auto lease = table->Acquire();
        lease->store().SetBlockBits(0, 0, Bits(1U));
        lease->store().CheckpointForTests(0, 0);
    }
    SetBlocks(*table, {{40, 40}}, 2U);
    FeedSlotTestAccess::Sync(*table);
    const auto frontier = table->ListFeedSlots().front().durable_watermark;
    auto reader = FeedSlotTestAccess::CompletedPrefix(*table, "consumer", start);
    const auto credit = std::make_shared<std::atomic<std::size_t>>(0U);
    FeedSlotTestAccess::Continue(reader, {}, credit, 1U << 20U);
    const auto first = reader.Next();
    const auto last = reader.Next();
    assert(first && last && first->position.revision < frontier && last->position.revision == frontier);
    const auto saved = FeedSlotTestAccess::FinishPass(reader);
    assert(saved && credit->load() != 0U && Archives(directory.path()) == 1U);
    table->AdvanceFeedSlot("consumer", last->position);
    assert(Archives(directory.path()) == 0U && credit->load() != 0U);
}

// After the first pass, a pass syncs what was written since the previous one:
// a new WAL and its large-chunk directory, but not a WAL left unchanged.
void LaterPassSyncsNewWal() {
    ScopedTempDir directory("chunkdb-feed-slots-later-pass");
    TableCatalog catalog(Configuration(directory.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto start = table->CreateFeedSlot("consumer").position;
    SetBlocks(*table, {{0, 0}}, 1U);
    FeedSlotTestAccess::Sync(*table);
    const auto old_wal = WalOf(*table, directory.path(), 0, 0);
    const auto new_wal = WalOf(*table, directory.path(), 40, 40);
    assert(!std::filesystem::exists(new_wal.parent_path()));
    SetBlocks(*table, {{40, 40}}, 2U);
    {
        const SyncLog synced;
        FeedSlotTestAccess::Sync(*table);
        assert(synced.Contains(new_wal) && synced.Contains(new_wal.parent_path()));
        assert(!synced.Contains(old_wal));
    }
    auto reader = table->ReadFeedArchive(start);
    assert(reader.Next() && reader.Next() && !reader.Next());
}

// A pass that takes the unsynced set while a rollback boundary has taken its
// chunk's WAL out of it, but not synced it yet, syncs that WAL before it
// persists the durable frontier.
class FrontierWitness : public FeedSlotTestHook {
  public:
    FrontierWitness(const SyncLog& synced, std::filesystem::path wal) : synced_(synced), wal_(std::move(wal)) {}
    void Run(Point point, std::uint64_t) override {
        std::unique_lock lock(mutex_);
        if (point == Point::kBeforePersist) { persisted_after_sync_ = synced_.Contains(wal_); return; }
        if (point != Point::kBeforeSync || entered_) return;
        entered_ = true;
        cv_.notify_all();
        cv_.wait(lock, [&] { return released_; });
    }
    void Wait() { std::unique_lock lock(mutex_); assert(cv_.wait_for(lock, 10s, [&] { return entered_; })); }
    void Release() { std::lock_guard lock(mutex_); released_ = true; cv_.notify_all(); }
    [[nodiscard]] bool PersistedAfterSync() { std::lock_guard lock(mutex_); return persisted_after_sync_; }
  private:
    const SyncLog& synced_;
    const std::filesystem::path wal_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool entered_ = false, released_ = false, persisted_after_sync_ = false;
};
void PassCoversPausedBoundary() {
    ScopedTempDir directory("chunkdb-feed-slots-boundary");
    TableCatalog catalog(Configuration(directory.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    (void)table->CreateFeedSlot("consumer");
    SetBlocks(*table, {{0, 0}}, 1U); // Pending in the group-commit batch.
    const auto wal = WalOf(*table, directory.path(), 0, 0);
    const SyncLog synced;
    FrontierWitness witness(synced, wal);
    FeedSlotTestAccess::SetHook(*table, &witness);
    // The pass writes the batch, records the WAL and stops before its take.
    std::thread pass([&] { FeedSlotTestAccess::Sync(*table); });
    witness.Wait();
    auto lease = table->Acquire();
    auto& store = lease->store();
    store.ArmWalBoundarySyncPauseForTests();
    std::exception_ptr boundary_error;
    std::thread boundary([&] {
        try {
            const auto state = store.ReadChunkState(0, 0);
            auto payload = state.payload;
            payload[0] ^= 1U;
            assert(store.CasChunkStateBytes(0, 0, state.version, payload, state.presence_bitmap).ok);
        } catch (const std::exception&) { boundary_error = std::current_exception(); }
    });
    assert(store.WaitForWalBoundarySyncPauseForTests());
    witness.Release();
    pass.join();
    assert(witness.PersistedAfterSync());
    store.ResumeWalBoundarySyncForTests();
    boundary.join();
    if (boundary_error) std::rethrow_exception(boundary_error);
    lease.reset();
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

void PassWaitsForFailedBoundarySync() {
    enum class Pass { kBarrier, kFullSlot, kFastSlot };
    for (const auto kind : {Pass::kBarrier, Pass::kFullSlot, Pass::kFastSlot}) {
        const bool slot_pass = kind != Pass::kBarrier;
        const bool fast_slot = kind == Pass::kFastSlot;
        SyncPause pause(FeedSlotTestHook::Point::kBeforeSync);
        ScopedTempDir directory("chunkdb-failed-boundary-overlap");
        auto config = Configuration(directory.path());
        if (fast_slot) {
            config.shared_durability_log_for_new_tables = false;
            config.default_options.durability_mode = DurabilityMode::kFsyncWal;
            config.slot_sync_interval = kDefaultSlotSyncInterval;
        }
        TableCatalog catalog(config);
        (void)CreateDefault(catalog);
        auto table = catalog.Require("default");
        const auto start = table->CreateFeedSlot("consumer").position;
        const auto records = TablePath(directory.path()) / kFeedSlotsFileName;
        const auto before = LoadFile(records);
        if (slot_pass) FeedSlotTestAccess::SetHook(*table, &pause);
        std::promise<void> frozen;
        auto worker_failure = frozen.get_future();
        std::once_flag reported;
        const DiagnosticSink sink([&](const std::string& line) {
            if (line.find("feed slot durability frozen") != std::string::npos)
                std::call_once(reported, [&] { frozen.set_value(); });
        });
        SetBlocks(*table, {{0, 0}}, 1U);
        auto lease = table->Acquire();
        auto& store = lease->store();
        if (!slot_pass) store.ArmBarrierBeforeDrainPauseForTests();
        std::future<bool> pass;
        if (!fast_slot) {
            pass = std::async(std::launch::async, [&] {
                try {
                    if (slot_pass) FeedSlotTestAccess::Sync(*table);
                    else store.WalBarrier();
                } catch (const std::runtime_error& error) {
                    return std::string_view(error.what()).starts_with("store is fail-closed");
                }
                return false;
            });
        }
        if (slot_pass) (void)pause.Wait();
        else assert(store.WaitForBarrierBeforeDrainForTests());

        store.ArmWalBoundarySyncPauseForTests(/*after_failure=*/true);
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_WAL_BOUNDARY_FSYNC_EIO_ONCE", "1");
        auto boundary = std::async(std::launch::async, [&] {
            const auto state = store.ReadChunkState(0, 0);
            auto payload = state.payload;
            payload[0] ^= 1U;
            try {
                (void)store.CasChunkStateBytes(0, 0, state.version, payload, state.presence_bitmap);
            } catch (const std::runtime_error& error) {
                return std::string_view(error.what()).starts_with("the write was not applied: a WAL boundary sync failed:");
            }
            return false;
        });
        assert(store.WaitForWalBoundarySyncPauseForTests());
        if (slot_pass) pause.Release();
        else store.ResumeBarrierBeforeDrainForTests();
        const bool waited = store.WaitForWalBoundarySyncWaiterForTests();
        store.ResumeWalBoundarySyncForTests();
        const bool boundary_rejected = boundary.get();
        const bool pass_rejected = fast_slot ? worker_failure.wait_for(10s) == std::future_status::ready : pass.get();
        // Clearing the hook drains leases under exclusive table admission.
        lease.reset();
        if (slot_pass) FeedSlotTestAccess::SetHook(*table, nullptr);
        assert(waited && boundary_rejected && pass_rejected);
        assert(catalog.Fence("default").has_value());
        assert(LoadFile(records) == before);
        assert(table->ListFeedSlots().front().durable_watermark == start.revision);
    }
}

// A pass syncs what it drained without the publish lock, so a write and the
// checkpoint it triggers finish while the pass still waits for its syncs. That
// checkpoint is strict: the archive it publishes is synced, and the frontier
// the pass persists covers only what the pass captured. On Windows the pass
// keeps the publish lock through its syncs, so the checkpoint waits for them
// and publishes after the pass with the same results.
void CheckpointDoesNotWaitForPassSyncs() {
#ifdef _WIN32
    constexpr bool kPublishesDuringSyncs = false;
#else
    constexpr bool kPublishesDuringSyncs = true;
#endif
    ScopedTempDir directory("chunkdb-feed-slots-unlocked-syncs");
    TableCatalog catalog(Configuration(directory.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto start = table->CreateFeedSlot("consumer").position;
    SetBlocks(*table, {{0, 0}}, 1U);
    std::uint64_t first;
    { auto lease = table->Acquire(); first = lease->store().GetChunkVersion(0, 0); }
    const SyncLog synced;
    SyncPause pause(FeedSlotTestHook::Point::kAfterDrain);
    FeedSlotTestAccess::SetHook(*table, &pause);
    std::thread pass([&] { FeedSlotTestAccess::Sync(*table); });
    const auto captured = pause.Wait();
    assert(captured >= first);
    const auto wal = WalOf(*table, directory.path(), 0, 0);
    std::uint64_t later, publishes;
    bool archived_synced;
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        const auto before = store.CheckpointPublishesDuringBarrierSyncsForTests();
        if constexpr (!kPublishesDuringSyncs) store.ArmCheckpointPublishAttemptForTests();
        auto checkpoint = std::async(std::launch::async, [&] {
            store.SetBlockBits(0, 0, Bits(2U));
            store.CheckpointForTests(0, 0);
        });
        if constexpr (!kPublishesDuringSyncs) {
            // The checkpoint reaches publication and waits for the paused pass.
            assert(store.WaitForCheckpointPublishAttemptForTests());
            assert(checkpoint.wait_for(0s) == std::future_status::timeout);
            pause.Release();
        }
        // Outside Windows the pass stays paused before its syncs until the checkpoint ends.
        assert(checkpoint.wait_for(10s) == std::future_status::ready);
        checkpoint.get();
        later = store.GetChunkVersion(0, 0);
        publishes = store.CheckpointPublishesDuringBarrierSyncsForTests() - before;
        // The WAL was synced before the checkpoint archived it: by the
        // checkpoint outside Windows, where the pass has not synced yet.
        archived_synced = synced.Contains(wal);
    }
    assert(later > captured && publishes == (kPublishesDuringSyncs ? 1U : 0U) && archived_synced);
    if constexpr (kPublishesDuringSyncs) pause.Release();
    pass.join();
    FeedSlotTestAccess::SetHook(*table, nullptr);
    assert(Archives(directory.path()) == 1U && !std::filesystem::exists(wal));
    assert(ReadFeedSlotRecords(TablePath(directory.path()), start.epoch)->durable_watermark == captured);
    { auto reader = table->ReadFeedArchive(start);
      assert(reader.Next()->position.revision == first && !reader.Next()); }
    FeedSlotTestAccess::Sync(*table);
    auto reader = table->ReadFeedArchive({start.epoch, first});
    assert(reader.Next()->position.revision == later && !reader.Next());
}

void AmbiguousAcknowledgementPreservesArchives() {
    ScopedTempDir directory("chunkdb-feed-slots-ack-failure");
    const auto config = Configuration(directory.path());
    FeedPosition start;
    std::uint64_t frontier;
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        auto table = catalog.Find("default");
        start = table->CreateFeedSlot("consumer").position;
        { auto lease = table->Acquire();
          lease->store().SetBlockBits(0, 0, Bits(1U));
          lease->store().CheckpointForTests(0, 0); }
        FeedSlotTestAccess::Sync(*table);
        frontier = table->ListFeedSlots()[0].durable_watermark;
        const auto count = Archives(directory.path());
        assert(count > 0U);
        { txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", "1");
          assert(txn_test::Throws([&] { table->AdvanceFeedSlot("consumer", {start.epoch, frontier}); })); }
        assert(table->ListFeedSlots()[0].position == start);
        assert(Archives(directory.path()) == count);
        assert(txn_test::Throws([&] { FeedSlotTestAccess::Retain(*table); }));
        assert(txn_test::Throws([&] { FeedSlotTestAccess::Sync(*table); }));
        { auto lease = table->Acquire();
          assert(txn_test::Throws([&] { lease->store().SetBlockBits(0, 0, Bits(2U)); })); }
    }
    TableCatalog reopened(config);
    auto table = reopened.Find("default");
    assert(table->ListFeedSlots()[0].position.revision == frontier);
    FeedSlotTestAccess::Retain(*table);
    assert(Archives(directory.path()) == 0U);
}

// An archive directory made by a preparation that failed before syncing its
// parent is in the parent only once a sync makes its entry durable. The next
// archive into it, in the same process or after a restart, must sync the
// parent before the archive is relied on: the checkpoint then removes the
// WAL the slot still needs, and a crash could lose the directory with it.
// The checked archive belongs to a chunk whose directory was prepared before
// the failure, so preparing a chunk directory does not sync the same parent
// by coincidence in the same process; after a restart that preparation syncs
// it as well.
void ArchiveAfterFailedDirectoryPreparationSyncsParent() {
    for (const bool restart : {false, true}) {
        ScopedTempDir directory("chunkdb-feed-slots-archive-dir");
        const auto config = Configuration(directory.path());
        const auto table_dir = TablePath(directory.path());
        const auto archive_dir = table_dir / kFeedArchiveDirName;
        // Directories synced while recording, with whether the archive held
        // a WAL when each was synced.
        std::mutex mutex;
        std::vector<std::pair<std::filesystem::path, bool>> synced;
        bool recording = false;
        const auto archived = [&] { return Archives(directory.path()) > 0U; };
        SetDirectorySyncObserverForTests([&](const std::filesystem::path& path) {
            std::lock_guard lock(mutex);
            if (recording) synced.emplace_back(path, archived());
        });
        const auto same = [](const std::filesystem::path& a, const std::filesystem::path& b) {
            std::error_code ec;
            return std::filesystem::equivalent(a, b, ec) && !ec;
        };
        {
            std::optional<TableCatalog> catalog(std::in_place, config);
            (void)feed_test::CreateDefault(*catalog);
            auto table = catalog->Find("default");
            // Chunk (0, 0) is in large chunk (0, 0) and chunk (2, 0), block
            // (8, 0), in large chunk (1, 0).
            { auto lease = table->Acquire();
              lease->store().SetBlockBits(0, 0, Bits(1U));
              lease->store().SetBlockBits(8, 0, Bits(1U));
              lease->store().CheckpointForTests(0, 0);
              lease->store().CheckpointForTests(2, 0); }
            (void)table->CreateFeedSlot("consumer");
            // With a slot every checkpoint syncs like a synced mode: this
            // one prepares chunk (2, 0)'s directory and, having no WAL to
            // archive, does not make the archive directory.
            { auto lease = table->Acquire();
              lease->store().CheckpointForTests(2, 0); }
            assert(!std::filesystem::exists(archive_dir));
            { auto lease = table->Acquire();
              lease->store().SetBlockBits(0, 0, Bits(2U));
              txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_DIR_CREATE_BEFORE_PARENT_SYNC_ONCE", "1");
              assert(txn_test::Throws([&] { lease->store().CheckpointForTests(0, 0); })); }
            assert(std::filesystem::exists(archive_dir));
            assert(!archived());
            if (restart) {
                table.reset();
                catalog.reset();
                catalog.emplace(config);
                table = catalog->Find("default");
            }
            { auto lease = table->Acquire();
              lease->store().SetBlockBits(8, 0, Bits(3U));
              {
                  std::lock_guard lock(mutex);
                  recording = true;
              }
              lease->store().CheckpointForTests(2, 0); }
            assert(archived());
        }
        SetDirectorySyncObserverForTests({});

        // The table directory was synced before the archive directory was
        // synced holding the archived WAL.
        bool parent_synced = false;
        bool relied_on = false;
        for (const auto& [path, holds_wal] : synced) {
            if (same(path, table_dir)) parent_synced = true;
            if (same(path, archive_dir) && holds_wal) {
                relied_on = true;
                break;
            }
        }
        assert(relied_on);
        assert(parent_synced);
    }
}

void LimitLossKeepsFastSlotAndSurvivesRestart() {
    ScopedTempDir directory("chunkdb-feed-slots-limit");
    auto config = Configuration(directory.path());
    config.slot_max_bytes = 1U;
    FeedPosition start;
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        auto table = catalog.Find("default");
        start = table->CreateFeedSlot("slow").position;
        (void)table->CreateFeedSlot("fast");
        { auto lease = table->Acquire();
          lease->store().SetBlockBits(0, 0, Bits(1U));
          lease->store().CheckpointForTests(0, 0); }
        FeedSlotTestAccess::Sync(*table);
        const auto frontier = table->ListFeedSlots()[0].durable_watermark;
        auto reader = table->ReadFeedArchive(start);
        std::string log;
        SetLogSinkForTests([&](const std::string& line) { log += line; });
        table->AdvanceFeedSlot("fast", {start.epoch, frontier});
        ResetLogSinkForTests();
        const auto slots = table->ListFeedSlots();
        assert(slots.size() == 1U && slots[0].name == "fast" && slots[0].position.revision == frontier);
        assert(log.find("feed slot lost") != std::string::npos && log.find("slow") != std::string::npos);
        const auto records = ReadFeedSlotRecords(TablePath(directory.path()), start.epoch);
        assert(records->slots.size() == 2U && records->slots[0].lost && !records->slots[1].lost);
        bool lost = false;
        try { table->AdvanceFeedSlot("slow", {start.epoch, frontier}); }
        catch (const FeedSlotLostError&) { lost = true; }
        assert(lost && Archives(directory.path()) > 0U);
        assert(reader.Next() && !reader.Next());
    }
    TableCatalog reopened(config);
    auto table = reopened.Find("default");
    assert(table->ListFeedSlots().size() == 1U);
    bool lost = false;
    try { table->AdvanceFeedSlot("slow", start); }
    catch (const FeedSlotLostError&) { lost = true; }
    assert(lost);
    FeedSlotTestAccess::Retain(*table);
    assert(Archives(directory.path()) == 0U);
}

void SlotRecordSyncFailureFreezesFrontier() {
    ScopedTempDir directory("chunkdb-feed-slots-record-sync-failure");
    TableCatalog catalog(Configuration(directory.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto start = table->CreateFeedSlot("consumer").position;
    { auto lease = table->Acquire(); lease->store().SetBlockBits(0, 0, Bits(1U)); }
    const auto before = LoadFile(TablePath(directory.path()) / kFeedSlotsFileName);
    struct FailRecordSync : FeedSlotTestHook {
        std::optional<txn_test::ScopedEnv> failure;
        void Run(Point point, std::uint64_t) override {
            if (point == Point::kBeforePersist)
                failure.emplace("CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_SYNC_FAIL_ONCE", "1");
        }
    } hook;
    FeedSlotTestAccess::SetHook(*table, &hook);
    assert(txn_test::Throws([&] { FeedSlotTestAccess::Sync(*table); }));
    FeedSlotTestAccess::SetHook(*table, nullptr);
    hook.failure.reset();
    assert(LoadFile(TablePath(directory.path()) / kFeedSlotsFileName) == before);
    assert(table->ListFeedSlots()[0].durable_watermark == start.revision);
    assert(txn_test::Throws([&] { FeedSlotTestAccess::Sync(*table); }));
    assert(txn_test::Throws([&] { FeedSlotTestAccess::Retain(*table); }));
    { auto lease = table->Acquire();
      assert(txn_test::Throws([&] { lease->store().SetBlockBits(0, 0, Bits(2U)); })); }
}

void SlotRecordsStartupAndTemporaryCleanup() {
    ScopedTempDir directory("chunkdb-feed-slots-startup-records");
    auto config = Configuration(directory.path());
    FeedPosition start;
    { TableCatalog catalog(config); (void)CreateDefault(catalog); start = catalog.Find("default")->CreateFeedSlot("consumer").position; }
    const auto record = TablePath(directory.path()) / kFeedSlotsFileName;
    const auto temporary = TablePath(directory.path()) / "chunkdb.slots.tmp.interrupted";
    const auto save = [](const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
        assert(out.good());
    };
    const auto valid = LoadFile(record);
    save(temporary, {1U, 2U});
    config.access_mode = AccessMode::kReadOnly;
    { TableCatalog catalog(config);
      assert(catalog.Find("default")->ListFeedSlots()[0].position == start);
      assert(std::filesystem::exists(temporary) && LoadFile(temporary) == std::vector<std::uint8_t>({1U, 2U})); }
    config.access_mode = AccessMode::kReadWrite;
    { TableCatalog catalog(config); assert(!std::filesystem::exists(temporary)); }
    auto corrupt = valid;
    corrupt.back() ^= 1U;
    save(record, corrupt);
    assert(txn_test::Throws([&] { TableCatalog catalog(config); }));
    assert(LoadFile(record) == corrupt);
    config.access_mode = AccessMode::kReadOnly;
    assert(txn_test::Throws([&] { TableCatalog catalog(config); }));
    assert(LoadFile(record) == corrupt);
    save(record, valid);

    const auto saved = directory.path() / "saved-slots";
    std::filesystem::rename(record, saved);
    { TableCatalog catalog(config); assert(catalog.Find("default")->ListFeedSlots().empty()); }
    {
        test::ScopedDirectoryAlias dangling(directory.path() / "missing-slots-target", record);
        assert(txn_test::Throws([&] { TableCatalog catalog(config); }));
        config.access_mode = AccessMode::kReadWrite;
        assert(txn_test::Throws([&] { TableCatalog catalog(config); }));
        assert(!std::filesystem::exists(directory.path() / "missing-slots-target"));
    }
    std::filesystem::rename(saved, record);
    { TableCatalog catalog(config); assert(catalog.Find("default")->ListFeedSlots().at(0).position == start); }

    config.access_mode = AccessMode::kReadWrite;
    config.allow_multiple_processes = true;
    assert(txn_test::Throws([&] { TableCatalog catalog(config); }));
}

void SyncFailureFreezesFrontier() {
    ScopedTempDir directory("chunkdb-feed-slots-sync-failure");
    TableCatalog catalog(Configuration(directory.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto start = table->CreateFeedSlot("consumer").position;
    { auto lease = table->Acquire(); lease->store().SetBlockBits(0, 0, Bits(1U)); }
    const auto before = LoadFile(TablePath(directory.path()) / kFeedSlotsFileName);
    { txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_FULL_SYNC_FILE_FAIL_ONCE", "1");
      assert(txn_test::Throws([&] { FeedSlotTestAccess::Sync(*table); })); }
    assert(LoadFile(TablePath(directory.path()) / kFeedSlotsFileName) == before);
    assert(table->ListFeedSlots()[0].durable_watermark == start.revision);
    assert(txn_test::Throws([&] { FeedSlotTestAccess::Sync(*table); }));
    assert(txn_test::Throws([&] { table->AdvanceFeedSlot("consumer", start); }));
    { auto lease = table->Acquire();
      assert(txn_test::Throws([&] { lease->store().SetBlockBits(0, 0, Bits(2U)); })); }
}
}  // namespace

int main() {
    InlineCheckpointKeepsSlotBehindLiveWatch();
    UnfinishedWriterHoldsDurableFrontier();
    WritesDuringSyncWaitForNextPass();
    FirstPassSyncsEveryFile();
    SlowSlotPassWarnsAfterPublishing();
    SlowSlotWorkerWarnsAfterRetention();
    AckDeadlineSurvivesRestart();
    FrontierRunsBeforeAckCheck(false);
    FrontierRunsBeforeAckCheck(true);
    for (const bool shared_log : {false, true}) FrontierDeadlineSurvivesRestart(shared_log);
    FastFrontierPublicationDoesNotHoldWriterLocks();
    BackgroundAckFailure(false);
    BackgroundAckFailure(true);
    DeferredAckProtectsRetention();
    PersistentAckFailureFencesTable();
    CompletedArchivePassAllowsReclamation();
    LaterPassSyncsNewWal();
    PassCoversPausedBoundary();
    PassWaitsForFailedBoundarySync();
    CheckpointDoesNotWaitForPassSyncs();
    AmbiguousAcknowledgementPreservesArchives();
    ArchiveAfterFailedDirectoryPreparationSyncsParent();
    LimitLossKeepsFastSlotAndSurvivesRestart();
    SlotRecordSyncFailureFreezesFrontier();
    SlotRecordsStartupAndTemporaryCleanup();
    SyncFailureFreezesFrontier();
}
