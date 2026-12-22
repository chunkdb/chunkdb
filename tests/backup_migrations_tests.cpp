#include <atomic>
#include <cassert>
#include <condition_variable>
#include <exception>
#include <functional>
#include <future>
#include <mutex>
#include <sstream>
#include <variant>

#include "migrations_test_utils.hpp"
#include "backup_metadata_test_access.hpp"
#include "catalog_test_utils.hpp"
#include "../src/backup.hpp"
#include "../src/checkpoint.hpp"
#include "../src/migrations.hpp"
#include "../src/store_manifest.hpp"
#include "../src/verify.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::migration_test;
using namespace std::chrono_literals;

class BackupPause final : public BackupTestHook {
  public:
    explicit BackupPause(Point point, std::string table = {}) : point_(point), table_(std::move(table)) {}
    void Run(Point point, std::string_view table, std::uint64_t) override {
        if (point != point_ || (!table_.empty() && table != table_)) return;
        std::unique_lock lock(mutex_);
        if (entered_) return;
        entered_ = true; cv_.notify_all();
        cv_.wait(lock, [&] { return released_; });
    }
    void Wait() { std::unique_lock lock(mutex_); assert(cv_.wait_for(lock, 10s, [&] { return entered_; })); }
    void Release() { std::lock_guard lock(mutex_); released_ = true; cv_.notify_all(); }
  private:
    Point point_;
    std::string table_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool entered_ = false, released_ = false;
};
class MigrationPause final : public MigrationTestHook {
  public:
    MigrationPause(Point point, std::string name) : point_(point), name_(std::move(name)) {}
    void Run(Point point, std::string_view name) override {
        if (point != point_ || name != name_) return;
        std::unique_lock lock(mutex_);
        entered_ = true; cv_.notify_all();
        if (point == Point::kPrepared) cv_.wait(lock, [&] { return released_; });
    }
    void Wait() { std::unique_lock lock(mutex_); assert(cv_.wait_for(lock, 10s, [&] { return entered_; })); }
    void Release() { std::lock_guard lock(mutex_); released_ = true; cv_.notify_all(); }
  private:
    Point point_;
    std::string name_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool entered_ = false, released_ = false;
};
MigrationRequest Add(std::string name, std::string column) {
    MigrationRequest request;
    request.kind = MigrationRequest::Kind::kAlter;
    request.table = "realm";
    request.record.name = std::move(name);
    request.record.statement = "ALTER TABLE realm ADD COLUMN " + column + " u8 NULL";
    request.alter = [column = std::move(column)](StoreManifest& manifest) {
        manifest.schema = AddColumn(manifest.schema, Column{.name = column, .type = {ColumnKind::kUnsigned, 8U}, .nullable = true, .default_value = {}});
    };
    return request;
}
template <typename T> void Ready(std::future<T>& future) { assert(future.wait_for(10s) == std::future_status::ready); }
void Validate(const std::filesystem::path& path) {
    ValidateBackupInventory(path, ReadBackupRecord(path));
    std::ostringstream findings;
    const auto verified = VerifyDataDirectory(path, findings);
    if (verified.errors) { std::fprintf(stderr, "%s", findings.str().c_str()); std::abort(); }
}

// Direct catalog calls use resolved targets, as ResolveBackupTarget does for BACKUP.
void RestoreHistory() {
    test::ScopedTempDir source("chunkdb-backup-migrations-history"), target("chunkdb-backup-migrations-copy"), restored("chunkdb-backup-migrations-restored");
    const std::string both = "MIGRATE 'both' CREATE TABLE other (n u8) CHUNK 2 x 2; ALTER TABLE realm ADD COLUMN side u8 NULL";
    StoreId source_id;
    std::vector<MigrationRecord> records;
    {
        Engine e(source.path());
        Reply(e.Run(std::string("MIGRATE 'create_realm' ") + kCreate), "+applied\r\n");
        Reply(e.Run("MIGRATE 'add' ALTER TABLE realm ADD COLUMN extra u8 NULL"), "+applied\r\n");
        Reply(e.Run("MIGRATE 'slot' CREATE SLOT 'resume' ON realm"), "+applied\r\n");
        Reply(e.Run(both), "+applied\r\n");
        source_id = ReadDataDirManifest(source.path())->data_dir_id;
        records = e.catalog->Migrations();
        (void)e.catalog->BackupTo(std::filesystem::canonical(target.path()), {});
    }
    Validate(target.path());
    assert(ReadMigrationRecords(target.path()) == records);
    RestoreBackup(target.path(), restored.path());
    assert(ReadDataDirManifest(restored.path())->data_dir_id != source_id);
    assert(ReadMigrationRecords(restored.path()) == records);
    Engine e(restored.path());
    Reply(e.Run(std::string("MIGRATE 'create_realm' ") + kCreate), "+skipped\r\n");
    Reply(e.Run("MIGRATE 'add' ALTER TABLE realm ADD COLUMN extra u8 NULL"), "+skipped\r\n");
    Reply(e.Run("MIGRATE 'slot' CREATE SLOT 'resume' ON realm"), "+skipped\r\n");
    Reply(e.Run(both), "+skipped\r\n");
    assert(e.catalog->Require("other")->Info().schema.columns.front().name == "n");
    assert(e.catalog->Find("realm")->Info().schema.version == 3U);
    assert(e.catalog->Find("realm")->ListFeedSlots().size() == 1U);
}

void MetadataCutAndCopyProgress() {
    test::ScopedTempDir source("chunkdb-backup-migrations-cut"), target("chunkdb-backup-migrations-cut-copy");
    Engine e(source.path()); Reply(e.Run(std::string("MIGRATE 'create_realm' ") + kCreate), "+applied\r\n");
    BackupPause pin(BackupTestHook::Point::kAfterPin, "realm");
    e.catalog->SetBackupHookForTests(&pin);
    auto backup = std::async(std::launch::async, [&] { return e.catalog->BackupTo(std::filesystem::canonical(target.path()), {}); }); pin.Wait();
    auto migration = std::async(std::launch::async, [&] { return e.catalog->Migrate(Add("later", "extra"), nullptr); });
    BackupTestAccess::WaitMetadata(*e.catalog, true);
    pin.Release(); Ready(backup); (void)backup.get(); Ready(migration); assert(migration.get());
    e.catalog->SetBackupHookForTests(nullptr);
    Validate(target.path());
    assert(ReadMigrationRecords(target.path()).size() == 1U);
    assert(ReadStoreManifest(target.path()/"tables/realm")->schema.version == 1U);

    test::ScopedTempDir second("chunkdb-backup-migrations-copy-progress");
    BackupPause copy(BackupTestHook::Point::kBeforeCopyCreate); e.catalog->SetBackupHookForTests(&copy);
    auto copying = std::async(std::launch::async, [&] { return e.catalog->BackupTo(std::filesystem::canonical(second.path()), {}); }); copy.Wait();
    auto during_copy = std::async(std::launch::async, [&] { return e.catalog->Migrate(Add("during_copy", "more"), nullptr); });
    Ready(during_copy); assert(during_copy.get()); copy.Release(); Ready(copying); (void)copying.get();
    e.catalog->SetBackupHookForTests(nullptr);
    Validate(second.path());
    assert(ReadMigrationRecords(second.path()).size() == 2U);
    assert(ReadStoreManifest(second.path()/"tables/realm")->schema.version == 2U);
}

void CleanupWhileMigrationHoldsAdmission(bool stream) {
    test::ScopedTempDir source("chunkdb-backup-cleanup-migration"), target("chunkdb-backup-cleanup-target");
    Engine e(source.path()); Reply(e.Run(kCreate), "+OK\r\n");
    BackupPause paused(stream ? BackupTestHook::Point::kBeforePublish : BackupTestHook::Point::kBeforeCopy);
    MigrationPause prepared(MigrationTestHook::Point::kPrepared, "during_cleanup");
    e.catalog->SetBackupHookForTests(&paused);
    e.catalog->SetMigrationTestHook(&prepared);
    std::stop_source cancelled;
    std::promise<void> trailer;
    auto trailer_sent = trailer.get_future();
    const auto destination = std::filesystem::canonical(target.path());
    auto backup = std::async(std::launch::async, [&] {
        if (stream) {
            auto staged = e.catalog->BackupStream({});
            while (!staged->Next().last) {}
            assert(std::filesystem::is_empty(source.path() / kBackupStagingName));
            trailer.set_value();
            staged.reset();
            return;
        }
        try {
            (void)e.catalog->BackupTo(destination, {.cancelled = cancelled.get_token()});
        } catch (const std::runtime_error& error) {
            assert(std::string_view(error.what()) == "backup cancelled");
            return;
        }
        assert(false && "cancelled backup succeeded");
    });
    paused.Wait();
    auto migration = std::async(std::launch::async, [&] { return e.catalog->Migrate(Add("during_cleanup", "extra"), nullptr); });
    prepared.Wait();
    if (!stream) cancelled.request_stop();
    paused.Release();
    // Keep the migration in shared metadata admission until the backup has returned.
    if (stream) { Ready(trailer_sent); trailer_sent.get(); }
    Ready(backup); backup.get();
    assert(std::filesystem::is_empty(source.path() / kBackupStagingName));
    if (!stream) assert(std::filesystem::exists(destination / kBackupIncompleteName));
    prepared.Release(); Ready(migration); assert(migration.get());
    e.catalog->SetMigrationTestHook(nullptr); e.catalog->SetBackupHookForTests(nullptr);
}

// A client that has read the whole archive can start another backup, also while
// the server still holds the finished stream.
void AStreamEndsWithItsLastFragment() {
    test::ScopedTempDir source("chunkdb-backup-stream-end");
    Engine e(source.path()); Reply(e.Run(kCreate), "+OK\r\n");
    const auto first = e.catalog->BackupStream({});
    bool busy = false;
    try { (void)e.catalog->BackupStream({}); }
    catch (const BackupBusyError&) { busy = true; }
    assert(busy);
    while (!first->Next().last) {}
    const auto second = e.catalog->BackupStream({});
    while (!second->Next().last) {}
}

void GrantCoherence() {
    test::ScopedTempDir source("chunkdb-backup-migrations-grant"), target("chunkdb-backup-migrations-grant-copy");
    Engine e(source.path(), true);
    MigrationRequest grant; grant.kind = MigrationRequest::Kind::kGrant; grant.record = {"grant", 0, "admin", "GRANT READ ON realm TO admin"};
    grant.table = "realm"; grant.user = "admin"; grant.right = Right::kRead;
    MigrationPause prepared(MigrationTestHook::Point::kPrepared, "grant"); e.catalog->SetMigrationTestHook(&prepared);
    auto migration = std::async(std::launch::async, [&] { return e.catalog->Migrate(grant, e.users.get()); }); prepared.Wait();
    auto backup = std::async(std::launch::async, [&] { return e.catalog->BackupTo(std::filesystem::canonical(target.path()), {}); });
    BackupTestAccess::WaitMetadata(*e.catalog, false);
    prepared.Release(); Ready(migration); assert(migration.get()); Ready(backup); (void)backup.get();
    e.catalog->SetMigrationTestHook(nullptr); Validate(target.path());
    assert(ReadMigrationRecords(target.path()).size() == 1U);
    assert(ReadUsersFile(target.path())->users.at("admin").grants.at("realm") == Right::kRead);
}

// DROP TABLE waits for a backup that has pinned the table and has not yet
// saved the users: the backup holds the table with its grants, and the drop
// then removes both.
void DropWaitsForBackupMetadata() {
    test::ScopedTempDir source("chunkdb-backup-migrations-drop"), target("chunkdb-backup-migrations-drop-copy");
    Engine e(source.path(), true); Reply(e.Run(kCreate), "+OK\r\n");
    Reply(e.Run("GRANT READ ON realm TO admin"), "+OK\r\n");
    BackupPause pin(BackupTestHook::Point::kAfterPin, "realm"); e.catalog->SetBackupHookForTests(&pin);
    auto backup = std::async(std::launch::async, [&] { return e.catalog->BackupTo(std::filesystem::canonical(target.path()), {}); }); pin.Wait();
    auto drop = std::async(std::launch::async, [&] { e.catalog->Drop("realm", e.users.get(), false); });
    BackupTestAccess::WaitMetadata(*e.catalog, true);
    assert(e.catalog->Find("realm") != nullptr);
    pin.Release(); Ready(backup); (void)backup.get(); Ready(drop); drop.get();
    e.catalog->SetBackupHookForTests(nullptr); Validate(target.path());
    assert(ReadStoreManifest(target.path() / "tables/realm"));
    assert(ReadUsersFile(target.path())->users.at("admin").grants.at("realm") == Right::kRead);
    assert(e.catalog->Find("realm") == nullptr);
    assert(!ReadUsersFile(source.path())->users.at("admin").grants.contains("realm"));
}

void CancelAdmission() {
    test::ScopedTempDir source("chunkdb-backup-migrations-cancel"), target("chunkdb-backup-migrations-cancel-copy");
    Engine e(source.path()); Reply(e.Run(kCreate), "+OK\r\n");
    BackupPause pin(BackupTestHook::Point::kAfterPin, "realm"); e.catalog->SetBackupHookForTests(&pin);
    auto backup = std::async(std::launch::async, [&] { return e.catalog->BackupTo(std::filesystem::canonical(target.path()), {}); }); pin.Wait();
    std::stop_source stop; auto request = Add("cancelled", "extra"); request.cancelled = stop.get_token();
    auto migration = std::async(std::launch::async, [&] {
        try { (void)e.catalog->Migrate(request, nullptr); } catch (const std::exception& error) { return std::string(error.what()); }
        return std::string{};
    });
    BackupTestAccess::WaitMetadata(*e.catalog, true); stop.request_stop(); Ready(migration);
    assert(migration.get() == "migration cancelled");
    assert(e.catalog->Migrations().empty());
    pin.Release(); Ready(backup); (void)backup.get(); e.catalog->SetBackupHookForTests(nullptr); Validate(target.path());
}

void InvalidLedgerAndFencedBackup() {
    test::ScopedTempDir source("chunkdb-backup-migrations-validation"), target("chunkdb-backup-migrations-invalid"), failed("chunkdb-backup-migrations-fenced");
    Engine e(source.path()); Reply(e.Run(std::string("MIGRATE 'create_realm' ") + kCreate), "+applied\r\n");
    (void)e.catalog->BackupTo(std::filesystem::canonical(target.path()), {});
    auto record = ReadBackupRecord(target.path());
    const auto records = ReadMigrationRecords(target.path());
    AtomicWrite(target.path()/kMigrationsFileName, EncodeMigrationRecords(NewStoreId(), records), true, true);
    for (auto& file : record.files) if (file.relative_path == kMigrationsFileName) file = InspectBackupFile(target.path(), file.relative_path);
    bool rejected = false;
    try { ValidateBackupContents(target.path(), record); } catch (const std::exception&) { rejected = true; }
    assert(rejected);
    {
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE", "1");
        Error(e.Run("MIGRATE 'pending' ALTER TABLE realm ADD COLUMN extra u8 NULL"), "OUTCOME_UNKNOWN");
    }
    assert(ReadMigrationJournal(source.path()));
    rejected = false;
    try { (void)e.catalog->BackupTo(std::filesystem::canonical(failed.path()), {}); } catch (const MigrationRecoveryRequiredError&) { rejected = true; }
    assert(rejected && std::filesystem::is_empty(failed.path()));
}

// A backup already admitted by the healthy catalog must recheck health
// after waiting for a migration's durable decision and cleanup.
void PendingDecisionWhileBackupWaits() {
    test::ScopedTempDir source("chunkdb-backup-pending-migration"),
        failed("chunkdb-backup-pending-migration-incomplete"),
        rejected_restore("chunkdb-backup-pending-migration-rejected-restore"),
        target("chunkdb-backup-pending-migration-completed"),
        restored("chunkdb-backup-pending-migration-restored");
    StoreId source_id;
    std::vector<MigrationRecord> records;
    {
        MigrationPause prepared(MigrationTestHook::Point::kPrepared, "pending");
        struct CaptureCount final : BackupTestHook {
            std::atomic<unsigned> captures{0U}, copies{0U};
            void Run(Point point, std::string_view, std::uint64_t) override {
                if (point == Point::kAfterPin) captures.fetch_add(1U);
                if (point == Point::kBeforeCopy) copies.fetch_add(1U);
            }
        } capture;
        Engine e(source.path(), true);
        Reply(e.Run(std::string("MIGRATE 'create_realm' ") + kCreate), "+applied\r\n");
        assert(e.Run("SET BLOCK 0 0 IN realm v=300").front() == ':');
        source_id = ReadDataDirManifest(source.path())->data_dir_id;
        e.catalog->SetMigrationTestHook(&prepared);
        e.catalog->SetBackupHookForTests(&capture);
        auto request = Add("pending", "extra");
        request.record.user = "admin";
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE", "1");
        auto migration = std::async(std::launch::async, [&] {
            try { (void)e.catalog->Migrate(request, e.users.get()); }
            catch (const MigrationRecoveryRequiredError&) { return true; }
            return false;
        });
        prepared.Wait();
        assert(!ReadMigrationJournal(source.path()));
        std::exception_ptr admission_failure;
        auto backup = std::async(std::launch::async, [&] {
            try { (void)e.catalog->BackupTo(std::filesystem::canonical(failed.path()), {}); }
            catch (const MigrationRecoveryRequiredError&) { return true; }
            catch (const std::exception& error) {
                std::fprintf(stderr, "BACKUP failed before metadata admission: %s\n", error.what());
                BackupTestAccess::NoteMetadataFailure(*e.catalog, admission_failure);
                throw;
            }
            return false;
        });
        try { BackupTestAccess::WaitMetadata(*e.catalog, false, &admission_failure); }
        catch (const std::exception&) {
            prepared.Release();
            migration.wait(); backup.wait();
            e.catalog->SetMigrationTestHook(nullptr);
            e.catalog->SetBackupHookForTests(nullptr);
            throw;
        }
        assert(backup.wait_for(0s) == std::future_status::timeout);
        const auto guard = LoadFile(failed.path() / kBackupIncompleteName);
        assert(guard == std::vector<std::uint8_t>({'C', 'K', 'B', 'I'}));
        prepared.Release();
        Ready(migration); assert(migration.get());
        Ready(backup); assert(backup.get());
        e.catalog->SetMigrationTestHook(nullptr);
        e.catalog->SetBackupHookForTests(nullptr);
        assert(capture.captures.load() == 0U && capture.copies.load() == 0U);
        const auto journal = ReadMigrationJournal(source.path());
        assert(journal && journal->data_dir_id == source_id && journal->record.name == "pending");
        ValidateMigrationJournal(source.path(), *journal);
        const auto pending = LoadFile(source.path() / kMigrationPendingFileName);
        const auto ledger = ReadMigrationRecords(source.path());
        assert(ledger.size() == 1U && ledger.front().name == "create_realm");
        assert(LoadFile(failed.path() / kBackupIncompleteName) == guard);
        assert(!std::filesystem::exists(failed.path() / kBackupMarkerName));
        assert(!std::filesystem::exists(failed.path() / kMigrationsFileName));
        assert(std::filesystem::is_empty(failed.path() / "tables"));
        bool refused = false;
        try { RestoreBackup(failed.path(), rejected_restore.path()); }
        catch (const std::runtime_error&) { refused = true; }
        assert(refused && std::filesystem::is_empty(rejected_restore.path()));
        assert(LoadFile(source.path() / kMigrationPendingFileName) == pending);
        assert(ReadMigrationRecords(source.path()) == ledger);
    }
    {
        Engine reopened(source.path(), true);
        assert(!ReadMigrationJournal(source.path()));
        assert(ReadDataDirManifest(source.path())->data_dir_id == source_id);
        records = reopened.catalog->Migrations();
        assert(records.size() == 2U && records.back().name == "pending");
        const auto table = reopened.catalog->Find("realm");
        assert(table->Info().schema.version == 2U && table->Info().schema.columns.back().name == "extra");
        Reply(reopened.Run("GET BLOCK 0 0 FROM realm"), "*2\r\n:300\r\n_\r\n");
        {
            auto lease = table->Acquire();
            const auto row = lease->store().GetBlock(0, 0);
            assert(row && row->size() == 2U && std::get<std::uint64_t>(row->front()) == 300U);
            assert(std::holds_alternative<std::monostate>(row->back()));
        }
        (void)reopened.catalog->BackupTo(std::filesystem::canonical(target.path()), {});
    }
    Validate(target.path());
    assert(ReadMigrationRecords(target.path()) == records);
    assert(!ReadMigrationJournal(target.path()));
    RestoreBackup(target.path(), restored.path());
    assert(ReadDataDirManifest(restored.path())->data_dir_id != source_id);
    assert(ReadMigrationRecords(restored.path()) == records);
    Engine copy(restored.path(), true);
    Reply(copy.Run(std::string("MIGRATE 'create_realm' ") + kCreate), "+skipped\r\n");
    Reply(copy.Run("MIGRATE 'pending' ALTER TABLE realm ADD COLUMN extra u8 NULL"), "+skipped\r\n");
    assert(copy.catalog->Find("realm")->Info().schema.version == 2U);
    assert(copy.catalog->Migrations() == records);
    Reply(copy.Run("GET BLOCK 0 0 FROM realm"), "*2\r\n:300\r\n_\r\n");
}

class PoisonAdmission final : public MigrationTestHook {
  public:
    void Run(Point point, std::string_view name) override {
        std::unique_lock lock(mutex_);
        if (point == Point::kPrepared && name == "poison") {
            prepared_ = true; cv_.notify_all();
            cv_.wait(lock, [&] { return released_; });
        } else if (point == Point::kBeforeCatalogAdmission && name == "default") {
            admitted_ = true; cv_.notify_all();
        }
    }
    void Wait(bool prepared) {
        std::unique_lock lock(mutex_);
        assert(cv_.wait_for(lock, 10s, [&] { return prepared ? prepared_ : admitted_; }));
    }
    void Release() { std::lock_guard lock(mutex_); released_ = true; cv_.notify_all(); }
  private:
    std::mutex mutex_;
    std::condition_variable cv_;
    bool prepared_ = false, admitted_ = false, released_ = false;
};
void PoisonWhileOrdinaryDdlWaits() {
    test::ScopedTempDir source("chunkdb-backup-migrations-poison-admission");
    {
        Engine e(source.path()); Reply(e.Run(kCreate), "+OK\r\n");
        (void)test::CreateBitsTable(*e.catalog, txn_test::Config({}).geometry);
        auto original = e.catalog->Find("default");
        PoisonAdmission hook; e.catalog->SetMigrationTestHook(&hook);
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE", "1");
        auto migration = std::async(std::launch::async, [&] {
            try { (void)e.catalog->Migrate(Add("poison", "extra"), nullptr); }
            catch (const MigrationRecoveryRequiredError&) { return true; }
            return false;
        }); hook.Wait(true);
        auto ddl = std::async(std::launch::async, [&] {
            try { e.catalog->SetOptions("default", e.catalog->default_options()); }
            catch (const MigrationRecoveryRequiredError&) { return true; }
            return false;
        }); hook.Wait(false); hook.Release();
        Ready(migration); assert(migration.get()); Ready(ddl); assert(ddl.get());
        assert(!e.catalog->Find("default"));
        bool refused = false;
        try { (void)original->Acquire(); } catch (const MigrationRecoveryRequiredError&) { refused = true; }
        assert(refused);
        e.catalog->SetMigrationTestHook(nullptr);
    }
    Engine reopened(source.path());
    assert(reopened.catalog->Find("default") && reopened.catalog->Find("default")->Info().schema.version == 1U);
    assert(reopened.catalog->Find("realm")->Info().schema.version == 2U);
    assert(reopened.catalog->Migrations().size() == 1U);
}

// A released backup pin or admission pause holds the store no longer: the
// exclusive section the release admits may close it and open the table again,
// which a second open writer of the same table refuses.
void ReleaseDropsStore() {
    struct Released final : MigrationTestHook {
        Point point = Point::kAfterBackupPinRelease;
        std::mutex mutex;
        std::condition_variable cv;
        bool checked = false;
        void Run(Point at, std::string_view name) override {
            if (at != point || name != "realm") return;
            std::unique_lock lock(mutex);
            assert(cv.wait_for(lock, 10s, [&] { return checked; }));
        }
        void Check() { std::lock_guard lock(mutex); checked = true; cv.notify_all(); }
    };
    test::ScopedTempDir source("chunkdb-backup-migrations-release");
    Engine e(source.path()); Reply(e.Run(kCreate), "+OK\r\n");
    const auto table = e.catalog->Find("realm");
    const auto options = table->Info().options;
    using Hold = void (*)(Table&, const std::function<void()>&);
    for (const auto& [point, hold] : {std::pair<MigrationTestHook::Point, Hold>{MigrationTestHook::Point::kAfterBackupPinRelease, &BackupTestAccess::WhilePinned},
             std::pair<MigrationTestHook::Point, Hold>{MigrationTestHook::Point::kAfterAdmissionResume, &BackupTestAccess::WhilePaused}}) {
        Released released; released.point = point;
        e.catalog->SetMigrationTestHook(&released);
        std::future<long> holders;
        // The hook keeps the releasing thread just past the release while the
        // exclusive section counts the store's holders.
        hold(*table, [&] {
            holders = std::async(std::launch::async, [&] {
                auto store = BackupTestAccess::BeginExclusive(*table);
                const long count = store.use_count();
                released.Check();
                BackupTestAccess::EndExclusive(*table, std::move(store), options);
                return count;
            });
        });
        Ready(holders); assert(holders.get() == 1);
        e.catalog->SetMigrationTestHook(nullptr);
    }
    assert(e.Run("SET BLOCK 0 0 IN realm v=1").front() == ':');
}

void OrdinaryDdlAndMigration() {
    test::ScopedTempDir source("chunkdb-backup-migrations-ddl"), target("chunkdb-backup-migrations-ddl-copy");
    Engine e(source.path()); Reply(e.Run(kCreate), "+OK\r\n");
    BackupPause pin(BackupTestHook::Point::kAfterPin, "realm"); e.catalog->SetBackupHookForTests(&pin);
    auto backup = std::async(std::launch::async, [&] { return e.catalog->BackupTo(std::filesystem::canonical(target.path()), {}); }); pin.Wait();
    MigrationPause entering(MigrationTestHook::Point::kBeforeTableExclusive, "realm"); e.catalog->SetMigrationTestHook(&entering);
    auto ddl = std::async(std::launch::async, [&] {
        e.catalog->ChangeColumns("realm", [](const TableSchema& schema) { return AddColumn(schema, Column{.name = "ordinary", .type = {ColumnKind::kUnsigned, 8U}, .nullable = true, .default_value = {}}); });
    }); entering.Wait();
    auto migration = std::async(std::launch::async, [&] { return e.catalog->Migrate(Add("named", "named"), nullptr); });
    BackupTestAccess::WaitMetadata(*e.catalog, true);
    auto unrelated = std::async(std::launch::async, [&] { return e.catalog->Create("unrelated", e.catalog->Find("realm")->geometry().config(), e.catalog->default_options(), e.catalog->Find("realm")->Info().schema); });
    Ready(unrelated); assert(unrelated.get());
    pin.Release(); Ready(backup); (void)backup.get(); Ready(ddl); ddl.get(); Ready(migration); assert(migration.get());
    e.catalog->SetMigrationTestHook(nullptr); e.catalog->SetBackupHookForTests(nullptr);
    assert(e.catalog->Find("realm")->Info().schema.version == 3U); Validate(target.path());
}
}
int main(int argc, char** argv) {
    PendingDecisionWhileBackupWaits();
    if (argc == 2 && std::string_view(argv[1]) == "--pending-decision") {
        std::puts("backup migrations: pending decision refusal/recovery passed");
        return 0;
    }
    assert(argc == 1);
    RestoreHistory(); MetadataCutAndCopyProgress(); AStreamEndsWithItsLastFragment(); GrantCoherence(); DropWaitsForBackupMetadata(); CancelAdmission(); InvalidLedgerAndFencedBackup(); PoisonWhileOrdinaryDdlWaits(); OrdinaryDdlAndMigration(); ReleaseDropsStore();
    CleanupWhileMigrationHoldsAdmission(false); CleanupWhileMigrationHoldsAdmission(true);
    std::puts("backup migrations: 13 groups passed");
}
