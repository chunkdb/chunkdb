#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <future>
#include <optional>
#include <string>
#include <string_view>

#include "change_feed.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feed_test_utils.hpp"
#include "statement_control.hpp"
#include "test_utils.hpp"

namespace chunkdb {
struct CatalogTxnTestAccess {
    static void WaitPaused(Table& table) {
        std::unique_lock lock(table.mutex_);
        assert(table.cv_.wait_for(lock, std::chrono::seconds{10}, [&] {
            return table.state_.load(std::memory_order_seq_cst) == Table::State::kBusy;
        }));
    }
    static bool SameFeedAndStore(Table& table, const void* feed, const void* store) {
        std::lock_guard lock(table.mutex_);
        return table.feed_.get() == feed && table.store_.get() == store && table.feed_->attached();
    }
    static const void* Feed(Table& table) {
        std::lock_guard lock(table.mutex_);
        return table.feed_.get();
    }
    static void FailFeed(Table& table) {
        table.feed_cleanup_failed_.store(true, std::memory_order_release);
        table.cv_.notify_all();
    }
    static std::shared_lock<BackupMaintenanceGate> Metadata(TableCatalog& catalog) {
        return std::shared_lock(catalog.feature_metadata_gate_);
    }
    static auto Pause(Table& table, std::stop_token stop = {}) {
        return table.PauseAdmission(stop);
    }
    static void SetFailed(Table& table, bool failed) {
        table.state_.store(failed ? Table::State::kFailed : Table::State::kOpen, std::memory_order_seq_cst);
    }
    static std::size_t ActiveLeases(const Table& table) {
        return table.active_leases_.load(std::memory_order_seq_cst);
    }
};
struct BackupTestAccess {
    static void Poison(ChunkStore& store) { store.PoisonDurability("snapshot isolation fixture"); }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using namespace std::chrono_literals;

CatalogConfig Config(const std::filesystem::path& path) {
    CatalogConfig config;
    config.data_dir = path;
    config.background_maintenance = false;
    config.default_options.durability_mode = DurabilityMode::kRelaxed;
    config.default_options.checkpoint_update_interval = 1'000'000U;
    return config;
}

void CommonCutKeepsFeedAttached() {
    test::ScopedTempDir directory("chunkdb-catalog-snapshot");
    TableCatalog catalog(Config(directory.path()));
    std::vector<std::shared_ptr<Table>> tables;
    for (const char* name : {"a", "b"})
        tables.push_back(catalog.Create(name, {1U, 1U, 2U, 2U, 8U}, catalog.default_options()));
    std::sort(tables.begin(), tables.end(), [](const auto& first, const auto& second) {
        return first->store_id() < second->store_id();
    });
    const auto& first = tables[0];
    const auto& second = tables[1];
    auto feed = first->SubscribeFeed();
    auto lease = first->Acquire();
    auto& store = lease->store();
    store.SetBlockBits(0, 0, "11111111");
    const auto before = store.ReadChunkState(0, 0);
    const auto initial = feed->Next(10s);
    assert(initial && initial->kind == FeedEntry::Kind::kChange);
    const auto* feed_owner = CatalogTxnTestAccess::Feed(*first);
    store.ArmTxnPauseForTests(TxnPausePoint::kRegisterBeforePublish);
    auto capture = std::async(std::launch::async, [&] { return catalog.CaptureTxnSnapshots(60s); });
    assert(store.WaitForTxnPauseForTests(TxnPausePoint::kRegisterBeforePublish));
    assert(first->TryAcquire());
    ChunkState late;
    {
        auto other = second->Acquire();
        other->store().SetBlockBits(0, 0, "00110011");
        late = other->store().ReadChunkState(0, 0);
    }
    assert(CatalogTxnTestAccess::SameFeedAndStore(*first, feed_owner, &store));
    store.ResumeTxnForTests(TxnPausePoint::kRegisterBeforePublish);
    auto snapshots = capture.get();
    assert(snapshots.size() == 2U && snapshots[0].table == first && snapshots[1].table == second);
    const std::array<ChunkState, 2> expected{before, late};
    for (std::size_t i = 0; i < snapshots.size(); ++i) {
        auto current = snapshots[i].table->Acquire();
        current->store().SetBlockBits(0, 0, "00000000");
        const auto original = current->store().ReadChunkStateAt(*snapshots[i].snapshot, 0, 0);
        assert(original.payload == expected[i].payload && original.presence_bitmap == expected[i].presence_bitmap);
        assert(original.version == expected[i].version && original.commit_time_ms == expected[i].commit_time_ms);
    }
    const auto next = feed->Next(10s);
    assert(next && next->kind == FeedEntry::Kind::kChange && next->position.revision > initial->position.revision);
    const auto created = catalog.Create("later", {1U, 1U, 2U, 2U, 8U}, catalog.default_options());
    assert(std::none_of(snapshots.begin(), snapshots.end(), [&](const auto& entry) { return entry.table == created; }));
}

void CaptureRejectsRevisionDrift() {
    test::ScopedTempDir directory("chunkdb-catalog-snapshot-drift");
    TableCatalog catalog(Config(directory.path()));
    auto first = catalog.Create("a", {1U, 1U, 2U, 2U, 8U}, catalog.default_options());
    auto last = catalog.Create("b", {1U, 1U, 2U, 2U, 8U}, catalog.default_options());
    if (last->store_id() < first->store_id()) std::swap(first, last);
    const auto last_lease = last->Acquire();
    auto& last_store = last_lease->store();
    last_store.ArmTxnPauseForTests(TxnPausePoint::kRegisterBeforePublish);
    auto capture = std::async(std::launch::async, [&] { return catalog.CaptureTxnSnapshots(60s); });
    assert(last_store.WaitForTxnPauseForTests(TxnPausePoint::kRegisterBeforePublish));
    const auto lease = first->TryAcquire();
    assert(lease);
    lease->store().SetBlockBits(0, 0, "10000000");
    last_store.ResumeTxnForTests(TxnPausePoint::kRegisterBeforePublish);
    const auto cut = capture.get();
    assert(cut.size() == 2U && cut.front().table == first && cut.back().table == last);
    assert(!cut.front().snapshot && cut.front().unavailable && cut.back().snapshot && !cut.back().unavailable);
    assert(lease->store().TxnRegisteredCountForTests() == 0U);
}

void CancelledPauseRestoresAdmission(bool fail_feed) {
    test::ScopedTempDir directory("chunkdb-catalog-snapshot-cancel");
    TableCatalog catalog(Config(directory.path()));
    auto table = catalog.Create("t", {1U, 1U, 2U, 2U, 8U}, catalog.default_options());
    auto lease = table->Acquire();
    std::stop_source stop;
    auto capture = std::async(std::launch::async, [&] {
        try { (void)CatalogTxnTestAccess::Pause(*table, stop.get_token()); }
        catch (const std::runtime_error& error) {
            return std::string_view(error.what()).find("cancelled") != std::string_view::npos;
        }
        return false;
    });
    CatalogTxnTestAccess::WaitPaused(*table);
    if (fail_feed) CatalogTxnTestAccess::FailFeed(*table);
    stop.request_stop();
    assert(capture.wait_for(10s) == std::future_status::ready && capture.get());
    lease.reset();
    if (fail_feed) {
        bool refused = false;
        try { (void)table->Acquire(); }
        catch (const FeedRecoveryRequiredError&) { refused = true; }
        assert(refused);
    } else {
        auto current = table->Acquire();
        assert(current.has_value());
        current->store().SetBlockBits(0, 0, "11111111");
    }
}

void SnapshotDoesNotWaitForFeatureMetadata() {
    test::ScopedTempDir directory("chunkdb-catalog-snapshot-duration");
    TableCatalog catalog(Config(directory.path()));
    auto table = catalog.Create("t", {1U, 1U, 2U, 2U, 8U}, catalog.default_options());
    auto gate = CatalogTxnTestAccess::Metadata(catalog);
    auto capture = std::async(std::launch::async, [&] { return catalog.CaptureTxnSnapshots(5s); });
    assert(capture.wait_for(10s) == std::future_status::ready);
    const auto cut = capture.get();
    assert(cut.size() == 1U && cut.front().snapshot);
    gate.unlock();
    auto current = table->Acquire();
    assert(current.has_value());
}

void SnapshotIsolatesUnavailableTables() {
    test::ScopedTempDir directory("chunkdb-catalog-snapshot-unavailable");
    auto catalog = std::make_shared<TableCatalog>(Config(directory.path()));
    auto first = catalog->Create("a", {1U, 1U, 2U, 2U, 8U}, catalog->default_options());
    auto second = catalog->Create("b", {1U, 1U, 2U, 2U, 8U}, catalog->default_options());
    if (second->store_id() < first->store_id()) std::swap(first, second);
    CommandEngine engine(EngineConfig{.require_auth = false, .txn_max_duration = 60s}, catalog);
    SessionState session;
    const auto run = [&](std::string_view line) { return engine.Execute(session, std::string(line) + "\r\n"); };
    assert(run("HELLO 3").starts_with("%"));
    feed_test::Pause stalled(FeedTestHook::Point::kAfterVersion);
    FeedTestAccess::SetWriteHook(*second, &stalled);
    auto writer = std::async(std::launch::async, [&] { second->Acquire()->store().SetBlockBits(0, 0, "10000000"); });
    (void)stalled.Wait();
    auto healthy = std::async(std::launch::async, [&] {
        assert(run("BEGIN") == "+OK\r\n");
        assert(run("PING") == "+PONG\r\n");
        assert(run("GET BLOCK 0 0 FROM " + first->name()) == "_\r\n");
        const auto ordinary = first->TryAcquire();
        assert(ordinary);
        ordinary->store().SetBlockBits(1, 0, "10000000");
        assert(ordinary->store().GetBlockBits(1, 0) == "10000000");
        return run("GET BLOCK 0 0 FROM " + second->name());
    });
    const bool answered = healthy.wait_for(10s) == std::future_status::ready;
    stalled.Release();
    writer.get();
    assert(answered && healthy.get().starts_with("-ERR CONFLICT reason=snapshot_busy"));
    FeedTestAccess::SetWriteHook(*second, nullptr);
    assert(run("ROLLBACK") == "+OK\r\n");
    BackupTestAccess::Poison(second->Acquire()->store());
    assert(run("BEGIN") == "+OK\r\n");
    assert(run("PING") == "+PONG\r\n");
    assert(run("GET BLOCK 0 0 FROM " + first->name()) == "_\r\n");
    assert(run("GET BLOCK 0 0 FROM " + second->name()) == "-ERR INTERNAL reason=internal internal error\r\n");
    assert(run("COMMIT") == "_\r\n");
}

void FinalRegistrationChecks(bool cancel) {
    test::ScopedTempDir directory("chunkdb-catalog-snapshot-register");
    TableCatalog catalog(Config(directory.path()));
    auto table = catalog.Create("t", {1U, 1U, 2U, 2U, 8U}, catalog.default_options());
    auto lease = table->Acquire();
    auto& store = lease->store();
    store.ArmTxnPauseForTests(TxnPausePoint::kRegisterBeforePublish);
    lease.reset();
    std::stop_source stop;
    const auto duration = cancel ? 60s : 1s;
    auto capture = std::async(std::launch::async, [&] {
        try { (void)catalog.CaptureTxnSnapshots(duration, stop.get_token()); }
        catch (const TransactionConflictError& error) {
            return !cancel && error.reason() == TxnConflictReason::kDuration;
        } catch (const std::runtime_error& error) {
            return cancel && std::string_view(error.what()).find("cancelled") != std::string_view::npos;
        }
        return false;
    });
    assert(store.WaitForTxnPauseForTests(TxnPausePoint::kRegisterBeforePublish));
    assert(capture.wait_for(0s) == std::future_status::timeout);
    if (cancel) stop.request_stop();
    else {
        // Keep the final registration blocked through its duration. This
        // explicit deadline wait tests expiration, not execution ordering.
        std::mutex mutex;
        std::condition_variable cv;
        std::unique_lock lock(mutex);
        (void)cv.wait_for(lock, duration, [] { return false; });
    }
    store.ResumeTxnForTests(TxnPausePoint::kRegisterBeforePublish);
    assert(capture.wait_for(10s) == std::future_status::ready && capture.get());
    auto current = table->Acquire();
    assert(current && current->store().TxnRegisteredCountForTests() == 0U);
}

void CohortOrderAndOriginalOwners() {
    test::ScopedTempDir directory("chunkdb-catalog-cohort");
    TableCatalog catalog(Config(directory.path()));
    for (const char* name : {"a", "b", "untouched"})
        (void)catalog.Create(name, {1U, 1U, 2U, 2U, 8U}, catalog.default_options());
    auto snapshots = catalog.CaptureTxnSnapshots(60s);
    std::vector<CatalogTxnParticipant> participants;
    for (const auto& entry : snapshots)
        if (entry.table->name() != "untouched") participants.push_back({entry.table, entry.snapshot.get()});
    std::reverse(participants.begin(), participants.end());
    auto changed_options = catalog.default_options();
    changed_options.checkpoint_update_interval = 2'000'000U;
    catalog.SetOptions("untouched", changed_options);
    {
        auto leases = catalog.AcquireTxnTables(participants, std::chrono::milliseconds::max());
        assert(leases.size() == 2U && leases[0].table->store_id() < leases[1].table->store_id());
        for (const auto& lease : leases) {
            assert(CatalogTxnTestAccess::ActiveLeases(*lease.table) == 1U);
            const auto original = std::find_if(snapshots.begin(), snapshots.end(), [&](const auto& entry) {
                return entry.table == lease.table;
            });
            assert(original != snapshots.end() && lease.lease.store().OwnsTxnSnapshot(*original->snapshot));
        }
    }
    for (const auto& entry : participants) assert(CatalogTxnTestAccess::ActiveLeases(*entry.table) == 0U);
    // ALTER keeps the Table and epoch but replaces its history owner.
    const auto original = participants.front().table;
    catalog.SetOptions(original->name(), changed_options);
    assert(catalog.Find(original->name()) == original);
    bool refused = false;
    try { (void)catalog.AcquireTxnTables(participants, 60s); }
    catch (const TransactionConflictError& error) { refused = error.reason() == TxnConflictReason::kTableChanged; }
    assert(refused);
    for (const auto& entry : participants) assert(CatalogTxnTestAccess::ActiveLeases(*entry.table) == 0U);
    // A new table under an old name cannot join an original cohort.
    const auto old_name = original->name();
    catalog.Drop(old_name);
    (void)catalog.Create(old_name, {1U, 1U, 2U, 2U, 8U}, catalog.default_options());
    refused = false;
    try { (void)catalog.AcquireTxnTables(participants, 60s); }
    catch (const TransactionConflictError& error) { refused = error.reason() == TxnConflictReason::kTableChanged; }
    assert(refused && CatalogTxnTestAccess::ActiveLeases(*original) == 0U);
}

void CohortWaitsAndRefusals() {
    test::ScopedTempDir directory("chunkdb-catalog-cohort-refusals");
    TableCatalog catalog(Config(directory.path()));
    std::vector<CatalogTxnParticipant> participants;
    for (const char* name : {"a", "b"})
        participants.push_back({catalog.Create(name, {1U, 1U, 2U, 2U, 8U}, catalog.default_options()), nullptr});
    std::sort(participants.begin(), participants.end(), [](const auto& left, const auto& right) {
        return left.table->store_id() < right.table->store_id();
    });
    const auto invalid = [&](std::span<const CatalogTxnParticipant> entries, std::chrono::milliseconds duration) {
        bool refused = false;
        try { (void)catalog.AcquireTxnTables(entries, duration); }
        catch (const std::invalid_argument&) { refused = true; }
        assert(refused);
    };
    invalid({}, 60s);
    invalid(participants, 0ms);
    const std::array<CatalogTxnParticipant, 1U> missing{{{nullptr, nullptr}}};
    invalid(missing, 60s);
    const std::array duplicates{participants[0], participants[0]};
    invalid(duplicates, 60s);
    {
        test::ScopedTempDir foreign_directory("chunkdb-catalog-cohort-foreign");
        TableCatalog foreign(Config(foreign_directory.path()));
        const std::array<CatalogTxnParticipant, 1U> foreign_owner{{{
            foreign.Create("a", {1U, 1U, 2U, 2U, 8U}, foreign.default_options()), nullptr}}};
        bool refused = false;
        try { (void)catalog.AcquireTxnTables(foreign_owner, 60s); }
        catch (const TransactionConflictError& error) { refused = error.reason() == TxnConflictReason::kTableChanged; }
        assert(refused && CatalogTxnTestAccess::ActiveLeases(*foreign_owner[0].table) == 0U);
    }
    {
        // An unrelated DDL operation can hold feature metadata while it waits.
        auto metadata = CatalogTxnTestAccess::Metadata(catalog);
        assert(catalog.AcquireTxnTables(participants, 5s).size() == participants.size());
        std::stop_source stop;
        stop.request_stop();
        bool cancelled = false;
        try { (void)catalog.AcquireTxnTables(participants, 60s, stop.get_token()); }
        catch (const std::runtime_error& error) {
            cancelled = std::string_view(error.what()).find("cancelled") != std::string_view::npos;
        }
        assert(cancelled);
    }
    {
        // An independent table control can remain busy without catalog admission.
        auto paused = CatalogTxnTestAccess::Pause(*participants.back().table);
        bool expired = false;
        try { (void)catalog.AcquireTxnTables(participants, 100ms); }
        catch (const TransactionConflictError& error) { expired = error.reason() == TxnConflictReason::kDuration; }
        assert(expired);
        for (const auto& entry : participants) assert(CatalogTxnTestAccess::ActiveLeases(*entry.table) == 0U);
    }
    auto leases = catalog.AcquireTxnTables(participants, 60s);
    assert(leases.size() == participants.size());
}

struct CohortPause final : MigrationTestHook {
    Point point;
    std::promise<void> entered;
    std::shared_future<void> resume;
    CohortPause(Point at, std::shared_future<void> resumed) : point(at), resume(std::move(resumed)) {}
    void Run(Point at, std::string_view) override {
        if (at != point) return;
        entered.set_value();
        resume.wait();
    }
};

void CohortCancellationAfterAdmission(bool busy) {
    test::ScopedTempDir directory("chunkdb-catalog-cohort-cancel");
    TableCatalog catalog(Config(directory.path()));
    std::vector<CatalogTxnParticipant> participants;
    for (const char* name : {"a", "b"})
        participants.push_back({catalog.Create(name, {1U, 1U, 2U, 2U, 8U}, catalog.default_options()), nullptr});
    std::sort(participants.begin(), participants.end(), [](const auto& left, const auto& right) {
        return left.table->store_id() < right.table->store_id();
    });
    std::promise<void> resume;
    CohortPause hook(busy ? MigrationTestHook::Point::kBeforeTxnLeaseWait :
        MigrationTestHook::Point::kBeforeTxnCohortPublication, resume.get_future().share());
    auto entered = hook.entered.get_future();
    // The pause type is private to Table; an optional preserves its lifetime
    // while allowing the final-publication case to keep both tables open.
    auto paused = busy ? std::optional{CatalogTxnTestAccess::Pause(*participants.back().table)} : std::nullopt;
    catalog.SetMigrationTestHook(&hook);
    std::stop_source stop;
    auto capture = std::async(std::launch::async, [&] {
        try { (void)catalog.AcquireTxnTables(participants, 60s, stop.get_token()); }
        catch (const std::runtime_error& error) {
            return std::string_view(error.what()).find("cancelled") != std::string_view::npos;
        }
        return false;
    });
    assert(entered.wait_for(10s) == std::future_status::ready);
    assert(CatalogTxnTestAccess::ActiveLeases(*participants.front().table) == static_cast<std::size_t>(!busy));
    assert(CatalogTxnTestAccess::ActiveLeases(*participants.back().table) == static_cast<std::size_t>(!busy));
    stop.request_stop();
    resume.set_value();
    assert(capture.wait_for(10s) == std::future_status::ready && capture.get());
    catalog.SetMigrationTestHook(nullptr);
    for (const auto& entry : participants) assert(CatalogTxnTestAccess::ActiveLeases(*entry.table) == 0U);
}
// A background checkpoint writes a chunk's files without its lock. Snapshot
// cohorts, table cohorts, snapshot block reads and area pages take admission
// or read memory, so none of them waits for it. The image it serialized
// under the lock keeps the variable value a write replaces meanwhile.
void CohortsDuringBackgroundCheckpointFiles() {
    test::ScopedTempDir directory("chunkdb-catalog-snapshot-checkpoint-files");
    auto config = Config(directory.path());
    config.background_maintenance = true;
    config.default_options.checkpoint_update_interval = 1U;
    const std::string replaced = "written while the checkpoint owns the files";
    {
        auto catalog = std::make_shared<TableCatalog>(config);
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState writer, reader;
        const auto run = [&](SessionState& session, const std::string& command) {
            return engine.Execute(session, command + "\r\n");
        };
        assert(run(writer, "HELLO 3").starts_with("%") && run(reader, "HELLO 3").starts_with("%"));
        assert(run(writer, "CREATE TABLE t (n u8 DEFAULT 0, s text(64) NULL) CHUNK 1 x 1") == "+OK\r\n");
        assert(run(writer, "CREATE TABLE u (n u8 DEFAULT 0) CHUNK 1 x 1") == "+OK\r\n");
        ChunkStore* store = nullptr;
        {
            auto lease = catalog->Require("t")->Acquire();
            store = &lease->store();
        }
        assert(run(writer, "SET BLOCK 0 0 IN t n = 1, s = 'before'").starts_with(":"));
        // Absorb the pending update, so the next write only makes a
        // checkpoint due for a worker.
        store->CheckpointForTests(0, 0);
        store->ArmCheckpointBeforeWalRemovalPauseForTests();
        assert(run(writer, "SET BLOCK 0 0 IN t n = 2, s = 'serialized under the lock'").starts_with(":"));
        assert(store->WaitForCheckpointBeforeWalRemovalForTests());
        auto write = std::async(std::launch::async, [&] {
            return run(writer, "SET BLOCK 0 0 IN t n = 3, s = '" + replaced + "'");
        });
        const bool wrote = write.wait_for(10s) == std::future_status::ready;
        const auto version = wrote ? std::stoull(write.get().substr(1U)) : 0U;
        auto cohort = std::async(std::launch::async, [&] {
            auto snapshots = catalog->CaptureTxnSnapshots(10s);
            std::vector<CatalogTxnParticipant> participants;
            std::optional<TxnBlockSnapshot> block;
            for (const auto& captured : snapshots) {
                participants.push_back({captured.table, captured.snapshot.get()});
                if (captured.table->name() == "t")
                    block.emplace(store->ReadBlockAtSnapshot(*captured.snapshot, ChunkCoord{0, 0}, 0U));
            }
            const auto leases = catalog->AcquireTxnTables(participants, 10s);
            return block && block->written && block->row.present && block->version == version &&
                leases.size() == 2U;
        });
        const bool admitted = cohort.wait_for(10s) == std::future_status::ready;
        auto page = std::async(std::launch::async, [&] { return run(reader, "GET AREA 0 0 TO 1 0 FROM t LIMIT 1"); });
        const bool paged = page.wait_for(10s) == std::future_status::ready;
        store->ResumeCheckpointBeforeWalRemovalForTests();
        assert(wrote && admitted && paged);
        assert(cohort.get());
        const auto reply = page.get();
        assert(reply.starts_with("%") && reply.find(replaced) != std::string::npos);
        catalog->WalBarrier();
    }
    config.background_maintenance = false;
    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    assert(engine.Execute(session, "GET BLOCK 0 0 FROM t\r\n").find(replaced) != std::string::npos);
}

void DdlWaitsForCrossTableCommit(std::string_view ddl, bool writes_both) {
    test::ScopedTempDir directory("chunkdb-catalog-cross-table-commit");
    auto catalog = std::make_shared<TableCatalog>(Config(directory.path()));
    CommandEngine engine(EngineConfig{.require_auth = false, .txn_max_duration = 60s}, catalog);
    SessionState transaction, admin;
    const auto run = [&](SessionState& session, std::string_view command) {
        return engine.Execute(session, std::string(command) + "\r\n");
    };
    assert(run(transaction, "HELLO 3").starts_with("%") && run(admin, "HELLO 3").starts_with("%"));
    assert(run(admin, "CREATE TABLE writer (n u8) CHUNK 1 x 1") == "+OK\r\n");
    assert(run(admin, "CREATE TABLE dependency (n u8) CHUNK 1 x 1") == "+OK\r\n");
    assert(run(admin, "CREATE TABLE spare (n u8) CHUNK 1 x 1") == "+OK\r\n");
    assert(run(transaction, "BEGIN") == "+OK\r\n");
    assert(run(transaction, "GET BLOCK 0 0 FROM dependency") == "_\r\n");
    assert(run(transaction, "SET BLOCK 0 0 IN writer n = 1") == "_\r\n");
    if (writes_both) assert(run(transaction, "SET BLOCK 0 0 IN dependency n = 2") == "_\r\n");
    const auto dependency = catalog->Require("dependency");
    const auto writer_table = catalog->Require("writer");
    const auto writer_lease = writer_table->Acquire();
    auto& writer = writer_lease->store();
    constexpr auto point = TxnPausePoint::kBeforePostCommitOutcome;
    writer.ArmTxnPauseForTests(point);
    auto commit = std::async(std::launch::async, [&] { return run(transaction, "COMMIT"); });
    assert(writer.WaitForTxnPauseForTests(point));
    auto change = std::async(std::launch::async, [&] {
        StatementControl control(std::chrono::steady_clock::now(), 0U);
        assert(control.Start());
        ScopedStatementControl current(&control);
        return run(admin, ddl);
    });
    CatalogTxnTestAccess::WaitPaused(*dependency);
    assert(CatalogTxnTestAccess::ActiveLeases(*dependency) == 1U);
    assert(change.wait_for(0s) == std::future_status::timeout);
    writer.ResumeTxnForTests(point);
    assert(commit.get().starts_with(writes_both ? "%2\r\n" : ":"));
    assert(change.get() == "+OK\r\n");
    assert(run(admin, "GET BLOCK 0 0 FROM writer") == "*1\r\n:1\r\n");
}

// SHOW METRICS leaves out the store samples of a table that an exclusive
// statement waits for, or one that failed, instead of waiting for it or
// failing; its chunkdb_table_fenced sample stays.
void MetricsSkipBusyAndFailedTables() {
    test::ScopedTempDir directory("chunkdb-catalog-metrics-busy");
    auto catalog = std::make_shared<TableCatalog>(Config(directory.path()));
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState admin;
    const auto run = [&](const std::string& command) { return engine.Execute(admin, command + "\r\n"); };
    assert(run("HELLO 3").starts_with("%"));
    assert(run("CREATE TABLE a (n u8 DEFAULT 0) CHUNK 1 x 1") == "+OK\r\n");
    assert(run("CREATE TABLE b (n u8 DEFAULT 0) CHUNK 1 x 1") == "+OK\r\n");
    const auto table = catalog->Require("a");
    auto lease = table->Acquire();
    auto alter = std::async(std::launch::async, [&] { return run("ALTER TABLE a SET checkpoint_updates = 3"); });
    CatalogTxnTestAccess::WaitPaused(*table);
    auto render = std::async(std::launch::async, [&] { return engine.RenderMetrics(); });
    const bool prompt = render.wait_for(5s) == std::future_status::ready;
    lease.reset();
    assert(prompt);
    const auto busy = render.get();
    const auto only_fenced_sample = [](const std::string& text) {
        const auto first = text.find("table=\"a\"");
        return first != std::string::npos && text.find("table=\"a\"", first + 1U) == std::string::npos &&
            text.find("\nchunkdb_table_fenced{table=\"a\"} 0\n") != std::string::npos;
    };
    assert(only_fenced_sample(busy));
    assert(busy.find("chunkdb_checkpoints_total{table=\"b\"} ") != std::string::npos);
    assert(busy.find("\nchunkdb_slot_frontier_frozen{table=\"b\"} 0\n") != std::string::npos);
    assert(alter.get() == "+OK\r\n");
    const auto serving = engine.RenderMetrics();
    assert(serving.find("chunkdb_checkpoints_total{table=\"a\"} ") != std::string::npos);
    assert(serving.find("\nchunkdb_slot_frontier_frozen{table=\"a\"} 0\n") != std::string::npos);

    CatalogTxnTestAccess::SetFailed(*table, true);
    std::string failed;
    try { failed = engine.RenderMetrics(); } catch (const std::exception&) {}
    CatalogTxnTestAccess::SetFailed(*table, false);
    assert(only_fenced_sample(failed));
    assert(failed.find("chunkdb_checkpoints_total{table=\"b\"} ") != std::string::npos);
}
}  // namespace

int main() {
    MetricsSkipBusyAndFailedTables();
    CommonCutKeepsFeedAttached();
    CaptureRejectsRevisionDrift();
    SnapshotIsolatesUnavailableTables();
    CancelledPauseRestoresAdmission(false);
    CancelledPauseRestoresAdmission(true);
    SnapshotDoesNotWaitForFeatureMetadata();
    FinalRegistrationChecks(true);
    FinalRegistrationChecks(false);
    CohortOrderAndOriginalOwners();
    CohortWaitsAndRefusals();
    CohortCancellationAfterAdmission(true);
    CohortCancellationAfterAdmission(false);
    CohortsDuringBackgroundCheckpointFiles();
    for (const bool writes_both : {false, true}) {
        DdlWaitsForCrossTableCommit("DROP TABLE dependency", writes_both);
        DdlWaitsForCrossTableCommit("SWAP TABLES dependency, spare", writes_both);
        DdlWaitsForCrossTableCommit("ALTER TABLE dependency RENAME TO moved", writes_both);
    }
}
