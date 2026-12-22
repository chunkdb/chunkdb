// RESTORE TABLE into a running catalog, SWAP TABLES and ALTER TABLE ... RENAME
// TO (docs/design/RESTORE_TABLE.md).
#include <algorithm>
#include <limits>
#include <new>
#include <stdexcept>
#include <stop_token>
#include <thread>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "durability_io.hpp"
#include "directory_alias_test_utils.hpp"
#include "feed_slots.hpp"
#include "feature_flags.hpp"
#include "migrations_records.hpp"
#include "restore_table_test_utils.hpp"
#include "statement_control.hpp"
#include "table_swap_guard.hpp"
#include "txn_test_utils.hpp"

namespace chunkdb {
struct BackupTestAccess {
    static bool CanActivateFeature(TableCatalog& catalog) {
        if (!catalog.feature_metadata_gate_.try_lock()) return false;
        catalog.feature_metadata_gate_.unlock();
        return true;
    }
};
}

namespace {
using namespace chunkdb;
using namespace chunkdb::restore_table_test;

void RestoresIntoNewName() {
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal}) {
        Source source(mode);
        StoreId restored{};
        {
            TableCatalog catalog(source.Config());
            std::uint64_t reported_files = 0U, reported_bytes = 0U, total_files = 0U, total_bytes = 0U, calls = 0U;
            auto request = source.Request();
            request.progress = [&](std::uint64_t files, std::uint64_t bytes, std::uint64_t all_files, std::uint64_t all_bytes) {
                // The totals come first, before any file is copied.
                if (calls++ == 0U) assert(files == 0U && bytes == 0U && all_files > 0U && all_bytes > 0U);
                else assert(files > reported_files && bytes >= reported_bytes);
                assert(files <= all_files && bytes <= all_bytes);
                // Not visible until the restore publishes it.
                assert(catalog.Find("t_restored") == nullptr && !std::filesystem::exists(source.data / "tables/t_restored"));
                reported_files = files; reported_bytes = bytes; total_files = all_files; total_bytes = all_bytes;
            };
            const auto result = catalog.RestoreTable(request);
            assert(result.name == "t_restored" && result.parent_epoch == source.epoch && result.fork_revision == source.cut);
            assert(result.files == total_files && reported_files == total_files && calls == total_files + 1U);
            assert(result.bytes == total_bytes && reported_bytes == total_bytes && total_bytes > 0U);
            restored = result.epoch;
            source.CheckRestored(catalog, "t_restored", restored);
            const auto names = catalog.List();
            assert(names.size() == 2U && names[0].name == "t" && names[1].name == "t_restored");
            // The restored table serves writes after its cut.
            auto lease = catalog.Require("t_restored")->Acquire();
            lease->store().SetBlockBits(0, 1, "01000000");
            assert(lease->store().GetChunkVersion(0, 0) > source.cut);
            assert(Entries(source.data / ".chunkdb.staging") == 0U);
        }
        Verified(source.data);
        Verified(source.backup);
        TableCatalog reopened(source.Config());
        assert(reopened.Require("t_restored")->store_id() == restored);
        assert(reopened.Require("t_restored")->Acquire()->store().GetBlockBits(0, 1) == "01000000");
        // A second restore of the same cut gets another identity.
        const auto again = reopened.RestoreTable(source.Request("t_again"));
        assert(again.epoch != restored && again.epoch != source.epoch);
        source.CheckRestored(reopened, "t_again", again.epoch);
    }
}

void KeepsTheBackedUpName() {
    Source source;
    TableCatalog catalog(source.Config());
    // Read from the dropped table after the backup cut.
    const auto stale = catalog.Require("t")->Acquire()->store().GetChunkVersion(4, 0);
    assert(stale > source.cut);
    catalog.Drop("t");
    auto request = source.Request("t");
    const auto result = catalog.RestoreTable(request);
    const auto table = catalog.Require("t");
    assert(table->store_id() == result.epoch && result.epoch != source.epoch);
    assert(table->Acquire()->store().GetBlockBits(8, 0) == "00000011");
    // The restored clock starts above the dropped table's, not at the cut's successor.
    RefusesStaleVersion(catalog, "t", stale);
}

void RestoreBeforeWriteTagsActivation() {
    test::ScopedTempDir dir("chunkdb-restore-before-write-tags");
    // Match the resolved root used by RESTORE TABLE before its no-follow walk.
    const auto root = std::filesystem::canonical(dir.path());
    const auto legacy = [](const std::filesystem::path& path) {
        CatalogConfig config;
        config.data_dir = path;
        config.background_maintenance = false;
        { TableCatalog initialized(config); }
        auto manifest = *ReadDataDirManifest(path);
        manifest.features.incompat &= ~kFeatureWriteTags;
        AtomicWrite(DataDirManifestPath(path), SerializeDataDirManifest(manifest), true, true);
        return config;
    };
    const auto config = legacy(root / "source");
    TableCatalog catalog(config);
    const auto table = catalog.Create("t", SourceGeometry(), catalog.default_options());
    {
        auto lease = table->Acquire();
        lease->store().SetBlockBits(0, 0, "00000011");
    }
    const auto before = root / "before";
    (void)catalog.BackupTo(before, {});
    assert(catalog.EnableFeature("write_tags"));
    const auto restored = catalog.RestoreTable({.backup = before, .table = "t", .name = "restored"});
    const auto restored_table = catalog.Require("restored");
    assert(restored_table->store_id() == restored.epoch);
    {
        const auto lease = restored_table->Acquire();
        assert((lease->store().features().incompat & kFeatureWriteTags) != 0U);
        assert(lease->store().GetBlockBits(0, 0) == "00000011");
    }
    assert((ReadStoreManifest(before / "tables/t")->features.incompat & kFeatureWriteTags) == 0U);

    {
        const std::string tag = "after activation";
        const ScopedWriteMetadata write(WriteMetadata{.tag = &tag});
        auto lease = table->Acquire();
        lease->store().SetBlockBits(1, 0, "00000101");
    }
    const auto after = root / "after";
    (void)catalog.BackupTo(after, {});
    TableCatalog destination(legacy(root / "destination"));
    assert(Throws<std::invalid_argument>([&] {
        (void)destination.RestoreTable({.backup = after, .table = "t", .name = "refused"});
    }).find("the backed-up table has features") != std::string::npos);
    assert(!destination.Find("refused") && Entries(destination.data_dir() / ".chunkdb.staging") == 0U);
}

// After RESTORE ... AS t_restored and SWAP TABLES, `t` reaches the restored
// table, whose clock the restore started at the cut's successor; a version a
// client read from the live `t` after the cut never matches it.
void SwapRefusesStaleVersions() {
    Source source;
    std::uint64_t stale = 0U;
    {
        TableCatalog catalog(source.Config());
        (void)catalog.RestoreTable(source.Request());
        stale = catalog.Require("t")->Acquire()->store().GetChunkVersion(4, 0);
        assert(stale > source.cut);
        catalog.SwapTables("t", "t_restored");
        RefusesStaleVersion(catalog, "t", stale);
    }
    // The floor that keeps them apart is durable.
    TableCatalog catalog(source.Config());
    RefusesStaleVersion(catalog, "t", stale);
}

// RENAME TO onto the name of a dropped table starts the renamed table's clock
// above the dropped table's, and a table created later under the old name
// starts above the renamed table's.
void RenameRefusesStaleVersions() {
    Source source;
    TableCatalog catalog(source.Config());
    (void)catalog.Create("u", SourceGeometry(), catalog.default_options());
    std::uint64_t old_name_stale = 0U;
    {
        auto lease = catalog.Require("u")->Acquire();
        lease->store().SetBlockBits(8, 0, "00001111");
        old_name_stale = lease->store().GetChunkVersion(4, 0);
    }
    // A version of `t` at or above every version `u` has reserved.
    std::uint64_t stale = 0U;
    {
        auto lease = catalog.Require("t")->Acquire();
        lease->store().SetBlockBits(8, 0, "00011111");
        stale = lease->store().GetChunkVersion(4, 0);
    }
    assert(stale > old_name_stale);
    catalog.Drop("t");
    catalog.RenameTable("u", "t", nullptr);
    RefusesStaleVersion(catalog, "t", stale);
    (void)catalog.Create("u", SourceGeometry(), catalog.default_options());
    RefusesStaleVersion(catalog, "u", old_name_stale);
}

// Writes block (8, 0) of `name` until chunk (4, 0) has `version`; the clock
// gives one version per write.
void WriteToVersion(TableCatalog& catalog, std::string_view name, std::uint64_t version) {
    auto lease = catalog.Require(name)->Acquire();
    auto& store = lease->store();
    // Each write changes the block, so each takes a version.
    for (std::uint64_t i = 0U; store.GetChunkVersion(4, 0) < version; ++i)
        store.SetBlockBits(8, 0, i % 2U == 0U ? "01010101" : "01010100");
    assert(store.GetChunkVersion(4, 0) == version);
}

// Creates `u`, an unrelated table whose chunk (4, 0) has the version that a
// client read from chunk (4, 0) of `t`, with other data; returns that version.
std::uint64_t SameVersionOtherData(TableCatalog& catalog) {
    const auto version = catalog.Require("t")->Acquire()->store().GetChunkVersion(4, 0);
    (void)catalog.Create("u", SourceGeometry(), catalog.default_options());
    WriteToVersion(catalog, "u", version);
    assert(catalog.Require("u")->Acquire()->store().GetBlockBits(8, 0) !=
           catalog.Require("t")->Acquire()->store().GetBlockBits(8, 0));
    return version;
}

// A write conditioned on `stale`, a version a client read under `name` from
// the table that held the name before, is refused by the table that holds it
// now, also where one of its existing chunks carries the same number.
void RefusesExistingStaleVersion(TableCatalog& catalog, std::string_view name, std::uint64_t stale) {
    auto lease = catalog.Require(name)->Acquire();
    auto& store = lease->store();
    const auto bits = store.GetBlockBits(8, 0);
    assert(!store.UnsetBlock(8, 0, stale).ok);
    assert(store.GetBlockBits(8, 0) == bits);
    auto current = store.ReadChunkState(4, 0);
    const auto version = store.GetChunkVersion(4, 0);
    assert(version == store.name_floor() && current.version == version);
    assert(store.SetChunkStateBytes(4, 0, current.payload, current.presence_bitmap) == version);
    store.UnsetBlockInState(current, 8, 0);
    const auto result = store.WriteChunkState(4, 0, std::move(current), version);
    assert(result.ok && result.version > version && !store.BlockExists(8, 0));
}

// The backup of `u` at `source.root / "other"`, restored under `name`.
TableRestoreRequest OtherRequest(const Source& source, std::string name) {
    return TableRestoreRequest{.backup = source.root / "other", .table = "u", .name = std::move(name)};
}

// RESTORE ... AS u_restored and SWAP TABLES t, u_restored: `t` then reaches a
// table whose chunk (4, 0) has the version a client read from `t`.
void SwapRefusesExistingStaleVersion() {
    Source source;
    TableCatalog catalog(source.Config());
    const auto stale = SameVersionOtherData(catalog);
    (void)catalog.BackupTo(source.root / "other", {});
    (void)catalog.RestoreTable(OtherRequest(source, "u_restored"));
    catalog.SwapTables("t", "u_restored");
    RefusesExistingStaleVersion(catalog, "t", stale);
}

// DROP TABLE t and RESTORE ... AS t from a backup of another table.
void RestoreAfterDropRefusesExistingStaleVersion() {
    Source source;
    TableCatalog catalog(source.Config());
    const auto stale = SameVersionOtherData(catalog);
    (void)catalog.BackupTo(source.root / "other", {});
    catalog.Drop("t");
    (void)catalog.RestoreTable(OtherRequest(source, "t"));
    RefusesExistingStaleVersion(catalog, "t", stale);
}

// DROP TABLE t and ALTER TABLE u RENAME TO t.
void RenameOntoDroppedRefusesExistingStaleVersion() {
    Source source;
    TableCatalog catalog(source.Config());
    const auto stale = SameVersionOtherData(catalog);
    catalog.Drop("t");
    catalog.RenameTable("u", "t", nullptr);
    RefusesExistingStaleVersion(catalog, "t", stale);
}

void RestoreKeepsOwnerStableDuringRewrite() {
    Source source;
    auto config = source.Config();
    config.data_dir = source.root / "destination";
    { TableCatalog initialized(config); }
    auto directory = *ReadDataDirManifest(config.data_dir);
    directory.features.incompat &= ~kFeatureCommitGroups;
    directory.commit_owner.reset();
    AtomicWrite(DataDirManifestPath(config.data_dir), SerializeDataDirManifest(directory), true, true);
    assert(std::filesystem::remove(config.data_dir / "chunkdb.groups.owner"));
    TableCatalog catalog(config);

    bool rewrite_checked = false;
    struct ResetObserver { ~ResetObserver() { SetDirectorySyncObserverForTests({}); } } reset_observer;
    SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path.parent_path().filename() != ".chunkdb.staging") return;
        const auto manifest = ReadStoreManifest(path);
        if (manifest && manifest->store_id != source.epoch) {
            assert(!BackupTestAccess::CanActivateFeature(catalog));
            rewrite_checked = true;
        }
    });
    auto request = source.Request();
    request.progress = [&](std::uint64_t files, std::uint64_t, std::uint64_t, std::uint64_t) {
        if (files == 0U) assert(catalog.EnableFeature("commit_groups"));
    };
    const auto restored = catalog.RestoreTable(request);
    assert(rewrite_checked);
    const auto scope = ReadDataDirManifest(config.data_dir)->commit_owner;
    assert(scope && scope != ReadDataDirManifest(source.backup)->commit_owner);
    assert(ReadStoreManifest(config.data_dir / "tables" / request.name)->commit_owner == scope);
    const auto table = catalog.Require(request.name);
    assert(table->store_id() == restored.epoch);
    assert(table->Acquire()->store().GetBlockBits(8, 0) == "00000011");
}

// DROP TABLE and RENAME TO whose grants cannot be written after the move:
// the users in memory already follow the change, the catalog refuses
// statements, and the next start writes the grants (#306).
void GrantWriteFailures() {
    for (const bool rename : {false, true}) {
        Source source;
        {
            TableCatalog catalog(source.Config());
            const auto users = OpenUsers(source.data);
            users->Grant("admin", "t", Right::kWrite);
            {
                txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_CATALOG_GRANTS_WRITE_FAIL_ONCE", "1");
                Throws([&] {
                    if (rename) catalog.RenameTable("t", "t_old", users.get());
                    else catalog.Drop("t", users.get(), false);
                });
            }
            assert(!users->Find("admin")->grants.contains("t"));
            assert(GrantOn(source.data, "t") == Right::kWrite && std::filesystem::exists(source.data / "chunkdb.migration.pending"));
            Throws<MigrationRecoveryRequiredError>([&] { (void)catalog.Migrations(); });
        }
        TableCatalog catalog(source.Config());
        assert(!std::filesystem::exists(source.data / "chunkdb.migration.pending"));
        assert(!GrantOn(source.data, "t") && (catalog.Find("t") == nullptr));
        if (rename) {
            assert(catalog.Require("t_old")->store_id() == source.epoch && GrantOn(source.data, "t_old") == Right::kWrite);
        } else {
            assert(catalog.TableCount() == 0U);
        }
    }
}

// A refused rename whose grant journal cannot be removed, and a rename whose
// move reports an error after it took effect, fence the catalog: the next
// start removes the journal of the table still in place, or completes the
// one of the table under its new name (#306).
void GrantJournalRefusals() {
    const auto pending = [](const Source& source) { return std::filesystem::exists(source.data / "chunkdb.migration.pending"); };
    for (const bool moved : {false, true}) {
        Source source;
        {
            TableCatalog catalog(source.Config());
            const auto users = OpenUsers(source.data);
            users->Grant("admin", "t", Right::kWrite);
            {
                txn_test::ScopedEnv move(moved ? "CHUNKDB_FAILPOINT_RENAME_TABLE_MOVE_FAIL_AFTER_RENAME_ONCE"
                                               : "CHUNKDB_FAILPOINT_RENAME_TABLE_MOVE_FAIL_ONCE", "1");
                txn_test::ScopedEnv discard("CHUNKDB_FAILPOINT_CATALOG_JOURNAL_DISCARD_FAIL_ONCE", "1");
                Throws([&] { catalog.RenameTable("t", "t_old", users.get()); });
            }
            assert(pending(source));
            Throws<MigrationRecoveryRequiredError>([&] { (void)catalog.Migrations(); });
            Throws<MigrationRecoveryRequiredError>([&] { catalog.RecoverTable(moved ? "t_old" : "t"); });
        }
        TableCatalog catalog(source.Config());
        assert(!pending(source));
        const std::string name = moved ? "t_old" : "t", other = moved ? "t" : "t_old";
        assert(catalog.Require(name)->store_id() == source.epoch && catalog.Find(other) == nullptr);
        assert(GrantOn(source.data, name) == Right::kWrite && !GrantOn(source.data, other));
    }
}

void RenameGrantJournalOnDirectorySyncFailure() {
    Source source;
    {
        TableCatalog catalog(source.Config());
        OpenUsers(source.data)->Grant("admin", "t", Right::kRead);
        {
            txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_RENAME_TABLE_SYNC_FAIL_ONCE", "1");
            // The on-disk grant participates even without a live registry.
            const auto error = Throws<SyncFailedError>([&] { catalog.RenameTable("t", "t_old", nullptr); });
            assert(error.find((source.data / "tables").string()) != std::string::npos);
        }
        assert(catalog.Fence("t") && catalog.Fence("t_old"));
        assert(!catalog.Find("t") && !catalog.Find("t_old"));
        const auto journal = ReadMigrationJournal(source.data);
        assert(journal && journal->catalog_operation && journal->directory_action == MigrationDirectoryAction::kRename);
        assert(journal->table == "t" && journal->operation_name == "t_old");
        assert(GrantOn(source.data, "t") == Right::kRead && !GrantOn(source.data, "t_old"));
        Throws<MigrationRecoveryRequiredError>([&] { catalog.WalBarrier(); });
        Throws<MigrationRecoveryRequiredError>([&] { catalog.RecoverTable("t_old"); });
    }
    TableCatalog recovered(source.Config());
    assert(!ReadMigrationJournal(source.data) && !recovered.Find("t"));
    assert(recovered.Require("t_old")->store_id() == source.epoch);
    assert(!GrantOn(source.data, "t") && GrantOn(source.data, "t_old") == Right::kRead);
}

void RenameGrantJournalOnNameFloorFailure() {
    Source source;
    TableCatalog catalog(source.Config());
    const auto users = OpenUsers(source.data);
    users->Grant("admin", "t", Right::kWrite);
    const auto check_grants = [&] {
        assert(!ReadMigrationJournal(source.data));
        assert(GrantOn(source.data, "t") == Right::kWrite && !GrantOn(source.data, "t_old"));
        assert(catalog.Find("t_old") == nullptr);
    };
    {
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_NAME_FLOOR_WRITE_FAIL_ONCE", "1");
        assert(Throws([&] { catalog.RenameTable("t", "t_old", users.get()); }) == "injected name floor write failure");
    }
    check_grants();
    assert(catalog.Require("t")->store_id() == source.epoch && !catalog.Fence("t"));
    {
        const auto table_dir = source.data / "tables/t";
        struct ResetObserver { ~ResetObserver() { SetDirectorySyncObserverForTests({}); } } reset_observer;
        SetDirectorySyncObserverForTests([&](const auto& path) {
            if (path != table_dir) return;
            const auto manifest = ReadStoreManifest(table_dir);
            if (manifest && manifest->name_floor != 0U)
                throw std::runtime_error("injected name floor sync failure");
        });
        assert(Throws([&] { catalog.RenameTable("t", "t_old", users.get()); }) == "injected name floor sync failure");
    }
    check_grants();
    const auto fence = catalog.Fence("t");
    assert(catalog.Find("t") == nullptr && fence && fence->reason.find("name floor") != std::string::npos);
    catalog.RecoverTable("t");
    assert(catalog.Require("t")->store_id() == source.epoch);
}

void SharedWriterRefusesGrantJournal() {
    test::ScopedTempDir directory("chunkdb-shared-grant-journal");
    CatalogConfig config;
    config.data_dir = directory.path();
    config.allow_multiple_processes = true;
    TableCatalog catalog(config);
    const auto table = catalog.Create("t", GeometryConfig{}, catalog.default_options());
    const auto users = OpenUsers(config.data_dir);
    users->Grant("admin", "t", Right::kWrite);
    for (const bool rename : {false, true}) {
        const auto error = Throws<std::invalid_argument>([&] {
            if (rename) catalog.RenameTable("t", "t_old", users.get());
            else catalog.Drop("t", users.get(), false);
        });
        assert(error.find("single-process catalog") != std::string::npos);
        assert(catalog.Find("t") == table && catalog.Find("t_old") == nullptr);
        assert(GrantOn(config.data_dir, "t") == Right::kWrite);
        assert(!ReadMigrationJournal(config.data_dir));
    }
}

void DropGrantPreparationAllocationFailure() {
    Source source;
    TableCatalog catalog(source.Config());
    const auto users = OpenUsers(source.data);
    users->Grant("admin", "t", Right::kWrite);
    struct FailAfterPublication final : MigrationTestHook {
        void Run(Point point, std::string_view) override {
            if (point == Point::kPrepared) throw std::bad_alloc();
        }
    } hook;
    catalog.SetMigrationTestHook(&hook);
    Throws<std::bad_alloc>([&] { catalog.Drop("t", users.get(), false); });
    catalog.SetMigrationTestHook(nullptr);
    assert(!ReadMigrationJournal(source.data));
    assert(GrantOn(source.data, "t") == Right::kWrite);
    (void)catalog.Migrations();
    assert(catalog.Fences().empty() && catalog.Require("t")->store_id() == source.epoch);
}

void RefusedDropDiscardsJournalAndKeepsDurabilityFence(bool shared_log) {
    Source source(DurabilityMode::kFsyncWal, true, shared_log);
    TableCatalog catalog(source.Config());
    const auto users = OpenUsers(source.data);
    users->Grant("admin", "t", Right::kWrite);
    {
        auto lease = catalog.Require("t")->Acquire();
        txn_test::ScopedEnv fail(shared_log ? "CHUNKDB_FAILPOINT_SHARED_LOG_SYNC_FAIL_ONCE" :
            "CHUNKDB_FAILPOINT_WAL_BATCH_FSYNC_EIO_ONCE", "1");
        Throws([&] { lease->store().SetBlockBits(8, 0, "00000010"); });
    }
    {
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE", "1");
        Throws([&] { catalog.Drop("t", users.get(), false); });
    }
    assert(catalog.Fence("t") && !catalog.Find("t"));
    assert(!ReadMigrationJournal(source.data) && GrantOn(source.data, "t") == Right::kWrite);
    catalog.RecoverTable("t");
    assert(catalog.Require("t")->store_id() == source.epoch);
    assert(GrantOn(source.data, "t") == Right::kWrite);
}

void LeavesNothingAfterRefusal(const Source& source, TableCatalog& catalog) {
    assert(Entries(source.data / ".chunkdb.staging") == 0U);
    assert(Entries(source.data / "tables") == 1U && catalog.TableCount() == 1U);
    assert(catalog.Find("t_restored") == nullptr && catalog.Fences().empty());
}

void Refusals() {
    Source source;
    {
        TableCatalog catalog(source.Config());
        Throws<TableExistsError>([&] { (void)catalog.RestoreTable(source.Request("t")); });
        Throws<std::invalid_argument>([&] { (void)catalog.RestoreTable(source.Request("Bad.Name")); });
        auto missing = source.Request();
        missing.table = "absent";
        assert(Throws<std::invalid_argument>([&] { (void)catalog.RestoreTable(missing); }).find("no table 'absent'") != std::string::npos);
        LeavesNothingAfterRefusal(source, catalog);
    }
    {
        // A stored option that differs from an explicit server flag would
        // refuse the next start, so it is refused before publication.
        auto config = source.Config();
        config.default_options.durability_mode = DurabilityMode::kFsyncWal;
        config.default_option_fields = kOptionFieldDurabilityMode;
        TableOptions fsync = config.default_options;
        {
            TableCatalog catalog(source.Config());
            catalog.SetOptions("t", fsync);
        }
        TableCatalog catalog(config);
        assert(Throws<std::invalid_argument>([&] { (void)catalog.RestoreTable(source.Request()); })
                   .find("server option flags differ") != std::string::npos);
        LeavesNothingAfterRefusal(source, catalog);
    }
    {
        auto config = source.Config();
        config.access_mode = AccessMode::kReadOnly;
        TableCatalog catalog(config);
        Throws<std::invalid_argument>([&] { (void)catalog.RestoreTable(source.Request()); });
        assert(catalog.Find("t_restored") == nullptr);
        assert(Throws<std::invalid_argument>([&] { catalog.SwapTables("t", "default"); }).find("read-only") != std::string::npos);
    }
    {
        // A recognized table feature still has to be enabled at the destination.
        auto config = source.Config();
        config.data_dir = source.root / "without-messages";
        { TableCatalog initialized(config); }
        auto directory = *ReadDataDirManifest(config.data_dir);
        assert((directory.features.incompat & kFeatureMessages) != 0U);
        directory.features.incompat &= ~kFeatureMessages;
        AtomicWrite(DataDirManifestPath(config.data_dir), SerializeDataDirManifest(directory), true, true);
        TableCatalog destination(config);
        assert(Throws<std::invalid_argument>([&] { (void)destination.RestoreTable(source.Request()); })
                   .find("but this data directory gives its tables") != std::string::npos);
        assert(destination.TableCount() == 0U && destination.Fences().empty());
        assert(destination.EnableFeature("messages"));
        (void)destination.RestoreTable(source.Request());
        assert(destination.Find("t_restored") != nullptr);
    }
}

// Copy a backup into `copy` and damage it with `damage`; the restore is
// refused and leaves nothing behind.
template <typename Damage>
void RefusesDamagedBackup(const Damage& damage, std::string_view expected) {
    Source source;
    const auto copy = source.root / "damaged";
    std::filesystem::copy(source.backup, copy, std::filesystem::copy_options::recursive);
    damage(copy);
    TableCatalog catalog(source.Config());
    auto request = source.Request();
    request.backup = copy;
    const auto error = Throws([&] { (void)catalog.RestoreTable(request); });
    if (error.find(expected) == std::string::npos) std::cerr << error << '\n';
    assert(error.find(expected) != std::string::npos);
    LeavesNothingAfterRefusal(source, catalog);
}

std::filesystem::path FirstChunkFile(const std::filesystem::path& table, std::string_view extension) {
    for (const auto& entry : std::filesystem::recursive_directory_iterator(table))
        if (entry.path().extension() == extension) return entry.path();
    assert(false && "no chunk file");
    return {};
}

void DamagedBackups() {
    RefusesDamagedBackup([](const auto& copy) {
        const auto image = FirstChunkFile(copy / "tables/t", ".chk");
        auto bytes = LoadFile(image);
        bytes.back() ^= 0x5AU;
        AtomicWrite(image, bytes, true, true);
    }, "checksum");
    RefusesDamagedBackup([](const auto& copy) {
        const auto wal = FirstChunkFile(copy / "tables/t", ".wal");
        auto bytes = LoadFile(wal);
        bytes.push_back(0U);
        AtomicWrite(wal, bytes, true, true);
    }, "length mismatch");
    RefusesDamagedBackup([](const auto& copy) {
        AtomicWrite(copy / "tables/t/extra.bin", std::vector<std::uint8_t>{1U}, true, true);
    }, "unexpected backup file");
    RefusesDamagedBackup([](const auto& copy) {
        AtomicWrite(copy / kBackupIncompleteName, std::vector<std::uint8_t>{'C', 'K', 'B', 'I'}, true, true);
    }, "incomplete");
#ifndef _WIN32
    RefusesDamagedBackup([](const auto& copy) {
        const auto wal = FirstChunkFile(copy / "tables/t", ".wal");
        const auto moved = copy / "elsewhere.wal";
        std::filesystem::rename(wal, moved);
        std::filesystem::create_symlink(moved, wal);
    }, "unsafe backup entry");
#endif
}

void RefusesShardRedirectedAfterInventoryWalk() {
    Source source;
    TableCatalog catalog(source.Config());
    auto request = source.Request();
    const auto shard = FirstChunkFile(source.backup / "tables/t", ".wal").parent_path();
    const auto moved = source.root / "relocated-shard";
    std::optional<test::ScopedDirectoryAlias> redirect;
    request.progress = [&](std::uint64_t files, std::uint64_t, std::uint64_t, std::uint64_t) {
        if (files != 0U) return;
        std::filesystem::rename(shard, moved);
        redirect.emplace(moved, shard);
    };
    const auto error = Throws([&] { (void)catalog.RestoreTable(request); });
    assert(redirect.has_value() && error.find("safe directory") != std::string::npos);
    LeavesNothingAfterRefusal(source, catalog);
}

void RefusesDamagedBackupOwner() {
    RefusesDamagedBackup([](const auto& copy) {
        auto record = ReadBackupRecord(copy);
        const auto entry = std::find_if(record.files.begin(), record.files.end(),
            [](const auto& file) { return file.relative_path == kDataDirManifestFileName; });
        assert(entry != record.files.end());
        entry->crc32 ^= 1U;
        AtomicWrite(copy / kBackupMarkerName, SerializeBackupRecord(record), true, true);
    }, "backup inventory checksum mismatch: chunkdb.manifest");
    RefusesDamagedBackup([](const auto& copy) {
        assert(std::filesystem::remove(copy / "chunkdb.groups.owner"));
    }, "claimed owner is not initial INACTIVE generation one");
    RefusesDamagedBackup([](const auto& copy) {
        auto record = ReadBackupRecord(copy);
        assert(std::erase_if(record.files, [](const auto& file) { return file.relative_path == "chunkdb.groups.owner"; }) == 1U);
        AtomicWrite(copy / kBackupMarkerName, SerializeBackupRecord(record), true, true);
    }, "backup inventory is missing the canonical commit owner");
    RefusesDamagedBackup([](const auto& copy) {
        auto record = ReadBackupRecord(copy);
        const auto owner = std::find_if(record.files.begin(), record.files.end(),
            [](const auto& file) { return file.relative_path == "chunkdb.groups.owner"; });
        assert(owner != record.files.end());
        owner->crc32 ^= 1U;
        AtomicWrite(copy / kBackupMarkerName, SerializeBackupRecord(record), true, true);
    }, "backup inventory checksum or length mismatch: chunkdb.groups.owner");
    RefusesDamagedBackup([](const auto& copy) {
        auto directory = *ReadDataDirManifest(copy);
        CommitOwnerRoot owner;
        owner.scope = *directory.commit_owner;
        owner.generation = 2U;
        const auto bytes = SerializeCommitOwnerRoot(owner);
        AtomicWrite(copy / "chunkdb.groups.owner", {bytes.begin(), bytes.end()}, true, true);
    }, "claimed owner is not initial INACTIVE generation one");
}

void InjectedFailures() {
    Source source;
    {
        TableCatalog catalog(source.Config());
        {
            txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_RESTORE_TABLE_PUBLISH_FAIL_ONCE", "1");
            Throws([&] { (void)catalog.RestoreTable(source.Request()); });
        }
        LeavesNothingAfterRefusal(source, catalog);
        {
            // After the rename, a table that cannot open is moved out again.
            txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_RESTORE_TABLE_OPEN_FAIL_ONCE", "1");
            Throws([&] { (void)catalog.RestoreTable(source.Request()); });
        }
        LeavesNothingAfterRefusal(source, catalog);
        assert(Entries(source.data / ".chunkdb.dropped") == 0U);
        {
            // When it cannot be moved out either, its name is fenced.
            txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_RESTORE_TABLE_OPEN_FAIL_ONCE", "1");
            txn_test::ScopedEnv undo("CHUNKDB_FAILPOINT_RESTORE_TABLE_UNDO_FAIL_ONCE", "1");
            Throws([&] { (void)catalog.RestoreTable(source.Request()); });
        }
        assert(catalog.Find("t_restored") == nullptr && catalog.Fence("t_restored").has_value());
        Throws<TableFencedError>([&] { (void)catalog.RestoreTable(source.Request()); });
        catalog.RecoverTable("t_restored");
        const auto table = catalog.Require("t_restored");
        source.CheckRestored(catalog, "t_restored", table->store_id());
    }
    Verified(source.data);
}

void FailedRestoreNameFloor() {
    Source source;
    std::uint64_t stale = 0U;
    {
        TableCatalog catalog(source.Config());
        stale = catalog.Require("t")->Acquire()->store().GetChunkVersion(4, 0);
        catalog.Drop("t");
        for (const char* point : {"CHUNKDB_FAILPOINT_NAME_FLOOR_WRITE_FAIL_ONCE",
                 "CHUNKDB_FAILPOINT_RESTORE_TABLE_PUBLISH_FAIL_ONCE"}) {
            txn_test::ScopedEnv fail(point, "1");
            assert(Throws([&] { (void)catalog.RestoreTable(source.Request("t")); }).find("injected") != std::string::npos);
            assert(catalog.Find("t") == nullptr && catalog.Fences().empty());
            assert(Entries(source.data / ".chunkdb.staging") == 0U);
        }
        {
            txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_RESTORE_TABLE_OPEN_FAIL_ONCE", "1");
            txn_test::ScopedEnv undo("CHUNKDB_FAILPOINT_RESTORE_TABLE_UNDO_FAIL_ONCE", "1");
            assert(Throws([&] { (void)catalog.RestoreTable(source.Request("t")); }).find("opening a restored table") != std::string::npos);
        }
        assert(catalog.Find("t") == nullptr && catalog.Fence("t").has_value());
        catalog.RecoverTable("t");
        auto lease = catalog.Require("t")->Acquire();
        auto& store = lease->store();
        const auto floor = ReadStoreManifest(source.data / "tables/t")->name_floor;
        const auto result = store.UnsetBlock(8, 0, stale);
        assert(!result.ok && result.version == floor && floor > stale);
        assert(store.GetBlockBits(8, 0) == "00000011" && store.GetChunkVersion(4, 0) == floor);
    }
    TableCatalog catalog(source.Config());
    auto lease = catalog.Require("t")->Acquire();
    auto& store = lease->store();
    const auto floor = ReadStoreManifest(source.data / "tables/t")->name_floor;
    const auto rejected = store.UnsetBlock(8, 0, stale);
    assert(!rejected.ok && rejected.version == floor && store.GetBlockBits(8, 0) == "00000011");
    const auto accepted = store.UnsetBlock(8, 0, store.GetChunkVersion(4, 0));
    assert(accepted.ok && accepted.version > floor && !store.BlockExists(8, 0));
}

// RECOVER TABLE of a fenced name leaves the private copy of a restore still
// copying into that name; that restore then finds the recovered table and is
// refused, removing its copy itself.
void RecoverLeavesRunningRestore() {
    Source source;
    TableCatalog catalog(source.Config());
    auto request = source.Request();
    bool recovered = false;
    request.progress = [&](std::uint64_t files, std::uint64_t, std::uint64_t, std::uint64_t) {
        if (files != 0U || recovered) return;
        recovered = true;
        assert(Entries(source.data / ".chunkdb.staging") == 1U);
        {
            // A second restore of the name publishes it but can neither open
            // it nor move it out again, so the name is fenced.
            txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_RESTORE_TABLE_OPEN_FAIL_ONCE", "1");
            txn_test::ScopedEnv undo("CHUNKDB_FAILPOINT_RESTORE_TABLE_UNDO_FAIL_ONCE", "1");
            Throws([&] { (void)catalog.RestoreTable(source.Request()); });
        }
        assert(catalog.Fence("t_restored").has_value());
        catalog.RecoverTable("t_restored");
        assert(catalog.Find("t_restored") != nullptr);
        // The running restore keeps its copy.
        assert(Entries(source.data / ".chunkdb.staging") == 1U);
    };
    Throws<TableExistsError>([&] { (void)catalog.RestoreTable(request); });
    assert(recovered && Entries(source.data / ".chunkdb.staging") == 0U);
    source.CheckRestored(catalog, "t_restored", catalog.Require("t_restored")->store_id());
}

void Cancellation() {
    Source source;
    TableCatalog catalog(source.Config());
    std::stop_source stop;
    auto request = source.Request();
    request.cancelled = stop.get_token();
    // A stop after the first file leaves copied files in staging, which the refusal removes.
    request.progress = [&](std::uint64_t files, std::uint64_t, std::uint64_t all_files, std::uint64_t) {
        if (files == 0U) return;
        assert(files == 1U && all_files > 1U && Entries(source.data / ".chunkdb.staging") > 0U);
        stop.request_stop();
    };
    assert(Throws([&] { (void)catalog.RestoreTable(request); }).find("cancelled") != std::string::npos);
    LeavesNothingAfterRefusal(source, catalog);
    // A stop at the totals, before any file is copied.
    std::stop_source first;
    request.cancelled = first.get_token();
    request.progress = [&](std::uint64_t, std::uint64_t, std::uint64_t, std::uint64_t) { first.request_stop(); };
    assert(Throws([&] { (void)catalog.RestoreTable(request); }).find("cancelled") != std::string::npos);
    LeavesNothingAfterRefusal(source, catalog);
    std::stop_source before;
    before.request_stop();
    request.cancelled = before.get_token();
    request.progress = {};
    assert(Throws([&] { (void)catalog.RestoreTable(request); }).find("cancelled") != std::string::npos);
    LeavesNothingAfterRefusal(source, catalog);
}


// A restored table and the live one, with their epochs.
struct Swapped {
    Source source;
    TableCatalog catalog{source.Config()};
    StoreId restored = catalog.RestoreTable(source.Request()).epoch;

    // Each name reaches the other table's data, epoch and slots.
    void Check(bool exchanged) {
        const auto t = catalog.Require("t"), other = catalog.Require("t_restored");
        const auto& live = exchanged ? other : t;
        const auto& copy = exchanged ? t : other;
        assert(live->store_id() == source.epoch && copy->store_id() == restored);
        assert(copy->lineage() && *copy->lineage() == (TableLineage{source.epoch, source.cut}));
        assert(live->Acquire()->store().GetBlockBits(8, 0) == "11111111");
        assert(copy->Acquire()->store().GetBlockBits(8, 0) == "00000011");
        const auto slots = copy->ListFeedSlots();
        assert(slots.size() == 1U && slots[0].position == (FeedPosition{restored, source.cut}));
        assert(live->ListFeedSlots().at(0).position.epoch == source.epoch);
    }
};

void SwapsNames() {
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal}) {
        Swapped swapped{Source(mode)};
        const std::array old_tables{swapped.catalog.Require("t"), swapped.catalog.Require("t_restored")};
        std::array watches{old_tables[0]->SubscribeFeed(), old_tables[1]->SubscribeFeed()};
        swapped.catalog.SwapTables("t", "t_restored");
        swapped.Check(true);
        // The old table objects are gone; their watches end.
        for (std::size_t i = 0U; i < old_tables.size(); ++i) {
            assert(!old_tables[i]->Acquire().has_value());
            const auto ended = watches[i]->Next(std::chrono::seconds(5));
            assert(ended && ended->kind == FeedEntry::Kind::kEnd && ended->protocol_frame &&
                   ended->protocol_frame->find("swapped") != std::string::npos);
            watches[i].reset();
        }
        // Writes under the new names are acknowledged and stay there.
        swapped.catalog.Require("t")->Acquire()->store().SetBlockBits(0, 1, "00010000");
        swapped.catalog.Require("t_restored")->Acquire()->store().SetBlockBits(0, 1, "00100000");
        // Either order names the same exchange; swapping again restores both.
        swapped.catalog.SwapTables("t_restored", "t");
        swapped.Check(false);
        swapped.catalog.SwapTables("t", "t_restored");
        assert(Entries(swapped.source.data / "tables") == 2U);
    }
}

void SwapSurvivesRestart() {
    Source source;
    StoreId restored{};
    {
        TableCatalog catalog(source.Config());
        restored = catalog.RestoreTable(source.Request()).epoch;
        catalog.SwapTables("t", "t_restored");
        catalog.Require("t")->Acquire()->store().SetBlockBits(0, 1, "00010000");
    }
    Verified(source.data);
    TableCatalog catalog(source.Config());
    assert(catalog.Require("t")->store_id() == restored && catalog.Require("t_restored")->store_id() == source.epoch);
    assert(catalog.Require("t")->Acquire()->store().GetBlockBits(0, 1) == "00010000");
}

// A consumer of `t` resumes by name: the exact fork position continues on
// the restored table, a later position of the old epoch resyncs.
void FeedAfterSwap(bool raised_floor, bool missed_write = false) {
    Source source(DurabilityMode::kRelaxed, /*with_slot=*/!missed_write);
    TableCatalog catalog(source.Config());
    if (raised_floor) {
        const auto table = catalog.Create("temporary", SourceGeometry(), catalog.default_options());
        table->Acquire()->store().SetBlockBits(0, 0, "00100000");
        catalog.Drop("temporary");
        assert(DataDirVersionFloor(*ReadDataDirManifest(source.data)) > source.cut);
    }
    const auto restored = catalog.RestoreTable(source.Request()).epoch;
    FeedOptions exact;
    exact.after = FeedPosition{source.epoch, source.cut};
    if (missed_write) {
        const auto copy = catalog.Require("t_restored");
        // No slot or watch captured this change. A fresh watch must resync
        // even though the rest of the jump from the fork was empty.
        copy->Acquire()->store().SetBlockBits(0, 0, "00100000");
        auto fresh = copy->SubscribeFeed(exact);
        const auto resync = fresh->Next(std::chrono::seconds(5));
        assert(resync && resync->kind == FeedEntry::Kind::kResync);
    }
    catalog.SwapTables("t", "t_restored");
    const auto t = catalog.Require("t");
    auto continuing = t->SubscribeFeed(exact);
    if (missed_write) {
        const auto resync = continuing->Next(std::chrono::seconds(5));
        assert(resync && resync->kind == FeedEntry::Kind::kResync);
        return;
    }
    FeedOptions later;
    later.after = FeedPosition{source.epoch, source.cut + 1U};
    auto resyncing = t->SubscribeFeed(later);
    const auto resync = resyncing->Next(std::chrono::seconds(5));
    assert(resync && resync->kind == FeedEntry::Kind::kResync);
    assert(resync->protocol_frame && resync->protocol_frame->find(StoreIdHex(source.epoch)) != std::string::npos);
    std::uint64_t written = 0U;
    {
        auto lease = t->Acquire();
        lease->store().SetBlockBits(0, 1, "00010000");
        written = lease->store().GetChunkVersion(0, 0);
    }
    const auto change = continuing->Next(std::chrono::seconds(5));
    assert(change && change->kind == FeedEntry::Kind::kChange);
    assert(change->position == (FeedPosition{restored, written}));
}

void ReopenedLiveWatchAtCeiling(DurabilityMode mode, bool exhausted) {
    test::ScopedTempDir dir("chunkdb-reopened-watch-ceiling");
    CatalogConfig config;
    config.data_dir = dir.path();
    config.default_options.durability_mode = mode;
    {
        TableCatalog catalog(config);
        const auto table = catalog.Create("t", SourceGeometry(), catalog.default_options());
        table->Acquire()->store().SetBlockBits(0, 0, "00000011");
    }
    const auto table_dir = dir.path() / "tables/t";
    const auto clock_path = table_dir / "chunkdb.version";
    if (exhausted) {
        AtomicWrite(clock_path, SerializeVersionClockRecord(std::numeric_limits<std::uint64_t>::max()), true, true);
        // Model an unclosed fsync-wal writer at the end of its range.
        AtomicWrite(table_dir / "chunkdb.snapshot", SerializeSnapshotGenerationRecord(3U), true, true);
    }
    const auto clock = LoadFile(clock_path);
    std::uint64_t ceiling = 0U;
    assert(TryParseVersionClockRecord(clock, &ceiling));
    TableCatalog catalog(config);
    const auto table = catalog.Require("t");
    const FeedPosition after{table->store_id(), ceiling - 1U};
    {
        const auto lease = table->Acquire();
        assert(lease->store().CompletedRevision() == after.revision);
        assert(lease->store().GetBlockBits(0, 0) == "00000011");
    }
    const auto resumed = table->SubscribeFeed({.after = after});
    assert(!resumed->Next());
    assert(LoadFile(clock_path) == clock);
    assert(!std::filesystem::exists(table_dir / "chunkdb.feed-recovery"));
}

void PrimedOpenKeepsTheCrashedCeiling() {
    test::ScopedTempDir dir("chunkdb-watch-cut-primed-open");
    CatalogConfig config;
    config.data_dir = dir.path();
    config.default_options.durability_mode = DurabilityMode::kRelaxed;
    config.prime_relaxed_clock = true;
    {
        TableCatalog catalog(config);
        const auto table = catalog.Create("t", SourceGeometry(), catalog.default_options());
        table->Acquire()->store().SetBlockBits(0, 0, "00000011");
    }
    const auto table_dir = dir.path() / "tables/t";
    const auto clock_path = table_dir / "chunkdb.version";
    const auto crashed = LoadFile(clock_path);
    AtomicWrite(table_dir / "chunkdb.snapshot", SerializeSnapshotGenerationRecord(3U), true, true);
    TableCatalog recovered(config);
    // Opening reserves a new range. The cut covers only the crashed session.
    assert(LoadFile(clock_path) != crashed);
    assert(LoadFile(table_dir / "chunkdb.feed-recovery") == crashed);
}

void FailedCloseSyncRequiresLiveWatchResync() {
    test::ScopedTempDir dir("chunkdb-watch-cut-failed-close");
    CatalogConfig config;
    config.data_dir = dir.path();
    config.default_options.durability_mode = DurabilityMode::kRelaxed;
    auto catalog = std::make_unique<TableCatalog>(config);
    auto table = catalog->Create("t", SourceGeometry(), catalog->default_options());
    const auto epoch = table->store_id();
    table->Acquire()->store().SetBlockBits(0, 0, "00000011");
    table.reset();
    const auto table_dir = dir.path() / "tables/t";
    const auto clock = LoadFile(table_dir / "chunkdb.version");
    std::uint64_t ceiling = 0U;
    assert(TryParseVersionClockRecord(clock, &ceiling));
    {
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_BARRIER_SYNC_FAIL_ONCE", "1");
        catalog.reset();
    }
    std::uint64_t snapshot = 0U;
    assert(TryParseSnapshotGenerationRecord(LoadFile(table_dir / "chunkdb.snapshot"), &snapshot));
    assert((snapshot & 1U) == 0U); // Coherence alone does not certify durability.
    assert(LoadFile(table_dir / "chunkdb.feed-recovery") == clock);

    TableCatalog reopened(config);
    const FeedPosition after{epoch, ceiling - 1U};
    auto watch = reopened.Require("t")->SubscribeFeed({.after = after});
    const auto resync = watch->Next(std::chrono::seconds(5));
    assert(resync && resync->kind == FeedEntry::Kind::kResync && resync->position == after);
    assert(LoadFile(table_dir / "chunkdb.version") == clock);
}

void ExhaustedNameFloor() {
    Source source;
    constexpr auto max = std::numeric_limits<std::uint64_t>::max();
    {
        TableCatalog catalog(source.Config());
        (void)catalog.Create("exhausted", SourceGeometry(), catalog.default_options());
    }
    AtomicWrite(source.data / "tables/exhausted/chunkdb.version", SerializeVersionClockRecord(max), true, true);
    {
        TableCatalog catalog(source.Config());
        const auto table = catalog.Require("exhausted");
        {
            const auto watch = table->SubscribeFeed();
            const auto resumed = table->SubscribeFeed({.after = watch->position()});
            assert(!resumed->Next());
        }
        assert(Throws<std::overflow_error>([&] { catalog.RenameTable("exhausted", "other", nullptr); })
                   .find("version clock exhausted") != std::string::npos);
        assert(Throws<std::overflow_error>([&] { catalog.SwapTables("exhausted", "t"); })
                   .find("version clock exhausted") != std::string::npos);
        assert(catalog.Require("t")->store_id() == source.epoch && catalog.Find("other") == nullptr);
        assert(catalog.Find("exhausted") && catalog.Fences().empty());
        assert(DataDirVersionFloor(*ReadDataDirManifest(source.data)) == 0U);
        catalog.Drop("exhausted");
        assert(DataDirVersionFloor(*ReadDataDirManifest(source.data)) == max);
    }
    TableCatalog catalog(source.Config());
    assert(Throws<std::overflow_error>([&] { (void)catalog.RestoreTable(source.Request()); })
               .find("version clock exhausted") != std::string::npos);
    assert(catalog.Find("t_restored") == nullptr && Entries(source.data / ".chunkdb.staging") == 0U);
    std::uint64_t ceiling = 0U;
    assert(TryParseVersionClockRecord(LoadFile(source.data / "tables/t/chunkdb.version"), &ceiling) && ceiling == max);
    auto lease = catalog.Require("t")->Acquire();
    auto& store = lease->store();
    assert(store.GetBlockBits(8, 0) == "11111111");
    assert(Throws<std::overflow_error>([&] { store.SetBlockBits(8, 0, "00100000"); })
               .find("version clock exhausted") != std::string::npos);
    assert(store.GetBlockBits(8, 0) == "11111111");
}

void RefusesNameMoveAfterEarlyExtension() {
    Source source;
    constexpr std::uint64_t range = 65536U;
    constexpr auto max = std::numeric_limits<std::uint64_t>::max();
    constexpr auto first = max - 2U * range - 1U;
    constexpr auto ceiling = first + range;
    constexpr auto extension_trigger = ceiling - range / 2U;
    const auto record = source.data / "tables/t/chunkdb.version";
    AtomicWrite(record, SerializeVersionClockRecord(first), true, true);
    TableCatalog catalog(source.Config());
    const auto table = catalog.Require("t");
    auto lease = table->Acquire();
    auto& store = lease->store();
    assert(store.CompletedRevision() == first - 1U);
    for (std::uint64_t token = first; token < extension_trigger; ++token) {
        assert(store.ReserveChunkVersionForTests() == token);
    }
    store.ArmVersionClockExtensionPauseForTests();
    assert(store.ReserveChunkVersionForTests() == extension_trigger);
    assert(store.WaitForVersionClockExtensionPauseForTests());
    // Replace the record without publishing the new ceiling to live writers.
    txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_VERSION_EXTENSION_AFTER_REPLACE_BEFORE_DIR_SYNC_ONCE", "1");
    store.ResumeVersionClockExtensionForTests(/*fail=*/false);
    lease.reset();
    assert(Throws<std::overflow_error>([&] { catalog.RenameTable("t", "other", nullptr); })
               .find("version clock exhausted") != std::string::npos);
    assert(catalog.Find("t") == table && catalog.Find("other") == nullptr && catalog.Fences().empty());
    std::uint64_t recorded = 0U;
    assert(TryParseVersionClockRecord(LoadFile(record), &recorded) && recorded == max - 1U);
    assert(table->Acquire()->store().VersionClockCeilingForTests() == ceiling);
}

void SwapRefusals() {
    Swapped swapped{Source()};
    auto& catalog = swapped.catalog;
    Throws<std::invalid_argument>([&] { catalog.SwapTables("t", "t"); });
    Throws<TableNotFoundError>([&] { catalog.SwapTables("t", "absent"); });
    Throws<std::invalid_argument>([&] { catalog.SwapTables("t", "Bad.Name"); });
    {
        // Without a version floor above both clocks nothing moves and both
        // tables serve.
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_VERSION_FLOOR_WRITE_FAIL_ONCE", "1");
        assert(Throws([&] { catalog.SwapTables("t", "t_restored"); }).find("version floor") != std::string::npos);
    }
    assert(catalog.Fences().empty());
    swapped.Check(false);
#ifndef _WIN32
    {
        // Without an atomic exchange nothing moves and both tables serve.
        txn_test::ScopedEnv refuse("CHUNKDB_FAILPOINT_SWAP_TABLES_EXCHANGE_UNSUPPORTED_ONCE", "1");
        assert(Throws([&] { catalog.SwapTables("t", "t_restored"); }).find("atomic directory exchange") != std::string::npos);
    }
    assert(catalog.Fences().empty());
    swapped.Check(false);
#endif
    const auto before_sync_failure = catalog.Require("t")->Acquire()->store().GetChunkVersion(4, 0);
    {
        // An exchange that cannot be synced leaves both names fenced; a
        // recovery opens what each directory holds.
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_SWAP_TABLES_SYNC_FAIL_ONCE", "1");
        Throws([&] { catalog.SwapTables("t", "t_restored"); });
    }
    assert(catalog.Fence("t") && catalog.Fence("t_restored") && catalog.TableCount() == 0U);
    Throws<TableFencedError>([&] { catalog.WalBarrier(); });
    Throws<TableFencedError>([&] { catalog.SwapTables("t", "t_restored"); });
    catalog.RecoverTable("t");
    catalog.RecoverTable("t_restored");
    swapped.Check(true);
    {
        auto lease = catalog.Require("t")->Acquire();
        auto& store = lease->store();
        const auto result = store.UnsetBlock(8, 0, before_sync_failure);
        assert(!result.ok && result.version > before_sync_failure && result.version == store.GetChunkVersion(4, 0));
        assert(store.GetBlockBits(8, 0) == "00000011");
    }
    {
        // A name whose table cannot open is fenced; the other serves.
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_SWAP_TABLES_OPEN_FAIL_ONCE", "1");
        Throws([&] { catalog.SwapTables("t", "t_restored"); });
    }
    assert(catalog.Fence("t") && catalog.Find("t_restored") != nullptr);
    catalog.RecoverTable("t");
    swapped.Check(false);
    Verified(swapped.source.data);
}

// Whether the one slot of `table` starts its next watch without AFTER with resync.
bool Resyncs(TableCatalog& catalog, std::string_view table) {
    const auto slots = catalog.Require(table)->ListFeedSlots();
    assert(slots.size() == 1U);
    return slots[0].resync;
}

// A restored slot and both tables' slots after a swap start their next watch
// without AFTER with resync; a refused swap leaves the slots as they were.
void SwapMarksSlots() {
    Swapped swapped{Source()};
    auto& catalog = swapped.catalog;
    assert(!Resyncs(catalog, "t") && Resyncs(catalog, "t_restored"));
    for (const auto* point : {
#ifdef _WIN32
             "CHUNKDB_FAILPOINT_SWAP_TABLES_PUBLISH_FAIL_ONCE", "CHUNKDB_FAILPOINT_SWAP_TABLES_PARK_FIRST_FAIL_ONCE",
#else
             "CHUNKDB_FAILPOINT_SWAP_TABLES_EXCHANGE_UNSUPPORTED_ONCE",
#endif
             "CHUNKDB_FAILPOINT_SWAP_TABLES_SLOT_MARK_FAIL_ONCE"}) {
        txn_test::ScopedEnv refuse(point, "1");
        Throws([&] { catalog.SwapTables("t", "t_restored"); });
        assert(catalog.Fences().empty());
        swapped.Check(false);
        assert(!TableSwapPending(swapped.source.data));
        assert(!Resyncs(catalog, "t") && Resyncs(catalog, "t_restored"));
    }
    catalog.SwapTables("t", "t_restored");
    swapped.Check(true);
    assert(Resyncs(catalog, "t") && Resyncs(catalog, "t_restored"));
}

void SwapSlotSyncFailureFencesParticipant() {
    Swapped swapped{Source()};
    auto& catalog = swapped.catalog;
    assert(!Resyncs(catalog, "t"));
    {
        const auto directory = swapped.source.data / "tables/t";
        const auto swap_thread = std::this_thread::get_id();
        struct ResetObserver { ~ResetObserver() { SetDirectorySyncObserverForTests({}); } } reset;
        // Report a sync failure to SWAP after it replaces the source slot records.
        SetDirectorySyncObserverForTests([&](const auto& path) {
            if (std::this_thread::get_id() != swap_thread || path != directory) return;
            const auto slots = ReadFeedSlotRecords(directory, swapped.source.epoch);
            assert(slots && slots->slots.size() == 1U);
            if (!slots->slots.front().resync) return;
            assert(ScopedDurabilitySync::Current());
            ScopedDurabilitySync::Fail();
            throw std::runtime_error("injected slot record directory sync failure");
        });
        assert(Throws([&] { catalog.SwapTables("t", "t_restored"); }) == "injected slot record directory sync failure");
    }
    assert(catalog.Fence("t") && !catalog.Fence("t_restored"));
    assert(catalog.Require("t_restored")->store_id() == swapped.restored);
    Throws<TableFencedError>([&] { catalog.SwapTables("t", "t_restored"); });
    catalog.RecoverTable("t");
    swapped.Check(false);
}

// The marks are durable: a restart keeps them.
void SwapMarksSurviveRestart() {
    Source source;
    {
        TableCatalog catalog(source.Config());
        (void)catalog.RestoreTable(source.Request());
        catalog.SwapTables("t", "t_restored");
    }
    TableCatalog catalog(source.Config());
    assert(Resyncs(catalog, "t") && Resyncs(catalog, "t_restored"));
}

// A marked slot that outgrows its retention limit becomes lost and loses its
// mark; its records stay valid across a restart.
void MarkedSlotBecomesLost() {
    Source source;
    {
        TableCatalog catalog(source.Config());
        (void)catalog.RestoreTable(source.Request());
        auto update = TableOptionsUpdate::From(catalog.Require("t_restored")->Info().options);
        update.slot_max_bytes = 1U;
        catalog.SetOptions("t_restored", update);
        const auto table = catalog.Require("t_restored");
        {
            auto lease = table->Acquire();
            lease->store().SetBlockBits(0, 1, "00010000");
            lease->store().WalBarrier();
            lease->store().CheckpointForTests(0, 0);
        }
        FeedSlotTestAccess::Sync(*table);
        FeedSlotTestAccess::Retain(*table);
        const auto slots = table->ListFeedSlots(true);
        assert(slots.size() == 1U && slots[0].lost && !slots[0].resync);
        table->Acquire()->store().SetBlockBits(0, 1, "00100000");
    }
    TableCatalog catalog(source.Config());
    const auto slots = catalog.Require("t_restored")->ListFeedSlots(true);
    assert(slots.size() == 1U && slots[0].lost && !slots[0].resync);
    Verified(source.data);
}

// A partitioned slot keeps its partitions through BACKUP and RESTORE TABLE:
// every partition starts at the cut with resync, whatever it acknowledged
// before; SWAP TABLES marks every partition of both tables.
void PartitionedSlotRestore() {
    test::ScopedTempDir temporary("chunkdb-restore-partitions");
    const auto root = std::filesystem::canonical(temporary.path());
    CatalogConfig config;
    config.data_dir = root / "data";
    config.background_maintenance = false;
    TableCatalog catalog(config);
    GeometryConfig geometry;
    geometry.large_chunk_width_chunks = 2U; geometry.large_chunk_height_chunks = 2U;
    geometry.chunk_width_blocks = 2U; geometry.chunk_height_blocks = 2U; geometry.block_bits = 8U;
    const auto table = catalog.Create("t", geometry, catalog.default_options());
    const auto start = table->CreateFeedSlot("parts", false, {}, std::nullopt, false, 3U).position;
    {
        auto lease = table->Acquire();
        lease->store().SetBlockBits(0, 0, "00000001");
        lease->store().SetBlockBits(4, 0, "00000010");
        lease->store().WalBarrier();
    }
    FeedSlotTestAccess::Sync(*table);
    const auto frontier = table->ListFeedSlots().front().durable_watermark;
    FeedSlotTestAccess::StageAck(*table, "parts", {start.epoch, frontier}, {0U});
    (void)FeedSlotTestAccess::FlushAcks(*table, true, std::chrono::steady_clock::now());
    const auto result = catalog.BackupTo(root / "snap", {});
    assert(result.tables.size() == 1U);
    const auto cut = result.tables.front().revision;
    assert(cut >= frontier);
    (void)catalog.RestoreTable(TableRestoreRequest{.backup = root / "snap", .table = "t", .name = "t_restored"});
    const auto restored = catalog.Require("t_restored")->ListFeedSlots();
    assert(restored.size() == 1U && restored[0].partitions.size() == 3U && restored[0].resync);
    for (const auto& partition : restored[0].partitions) assert(partition.written == cut && partition.resync);
    const auto live = catalog.Require("t")->ListFeedSlots();
    assert(live[0].partitions[0].written == frontier && live[0].partitions[1].written == start.revision && !live[0].resync);
    catalog.SwapTables("t", "t_restored");
    for (const auto* name : {"t", "t_restored"}) {
        const auto slots = catalog.Require(name)->ListFeedSlots();
        assert(slots.size() == 1U && slots[0].partitions.size() == 3U && slots[0].resync);
        for (const auto& partition : slots[0].partitions) assert(partition.resync);
    }
}

#ifdef _WIN32
void GuardedSwapRequiresWriterLock() {
    test::ScopedTempDir directory("chunkdb-swap-shared-writer");
    CatalogConfig config;
    config.data_dir = directory.path();
    config.background_maintenance = false;
    config.allow_multiple_processes = true;
    TableCatalog catalog(config);
    const auto first = catalog.Create("a", GeometryConfig{}, catalog.default_options());
    const auto second = catalog.Create("b", GeometryConfig{}, catalog.default_options());
    assert(Throws<std::invalid_argument>([&] { catalog.SwapTables("a", "b"); })
               .find("exclusive writer lock") != std::string::npos);
    assert(!TableSwapPending(config.data_dir) && catalog.Find("a") == first && catalog.Find("b") == second);
}

void GuardedSwapPublicationLeavesDecision() {
    Swapped swapped{Source()};
    auto& catalog = swapped.catalog;
    {
        struct ResetObserver { ~ResetObserver() { SetDirectorySyncObserverForTests({}); } } reset;
        // Report a publication error once the guard is visible, before the
        // caller has started moving directories.
        SetDirectorySyncObserverForTests([&](const auto& directory) {
            if (directory == swapped.source.data && TableSwapPending(directory))
                throw std::runtime_error("injected error returning from guard publication");
        });
        Throws<TableFencedError>([&] { catalog.SwapTables("t", "t_restored"); });
    }
    assert(catalog.Fences().size() == 2U && ValidatePendingTableSwap(swapped.source.data));
    assert(ReadStoreManifest(swapped.source.data / "tables/t")->store_id == swapped.source.epoch);
    assert(ReadStoreManifest(swapped.source.data / "tables/t_restored")->store_id == swapped.restored);
    catalog.RecoverTable("t");
    assert(!TableSwapPending(swapped.source.data) && catalog.Fence("t_restored"));
    catalog.RecoverTable("t_restored");
    swapped.Check(true);
}

void GuardedSwapRecoversAfterFailures() {
    for (const auto* point : {"CHUNKDB_FAILPOINT_SWAP_TABLES_MOVE_SECOND_FAIL_ONCE",
             "CHUNKDB_FAILPOINT_SWAP_TABLES_MOVE_PARKED_FAIL_ONCE",
             "CHUNKDB_FAILPOINT_SWAP_TABLES_REMOVE_GUARD_FAIL_ONCE",
             "CHUNKDB_FAILPOINT_SWAP_TABLES_REMOVE_SYNC_FAIL_ONCE"}) {
        Swapped swapped{Source()};
        auto& catalog = swapped.catalog;
        {
            txn_test::ScopedEnv fail(point, "1");
            assert(Throws([&] { catalog.SwapTables("t", "t_restored"); }).find(kFenceSwapPending) != std::string::npos);
        }
        const bool guard_remains = std::string_view(point).find("REMOVE_SYNC") == std::string_view::npos;
        assert(TableSwapPending(swapped.source.data) == guard_remains);
        assert(catalog.Fences().size() == 2U && catalog.TableCount() == 0U);
        Throws<TableFencedError>([&] { (void)catalog.Create("t", GeometryConfig{}, catalog.default_options()); });
        Throws<TableFencedError>([&] { (void)catalog.RestoreTable(swapped.source.Request()); });
        Throws<TableFencedError>([&] { (void)catalog.EnableFeature("feature_activation"); });
        Throws<TableFencedError>([&] { (void)catalog.BackupTo(swapped.source.root / "fenced-copy", {}); });
        if (guard_remains) {
            (void)catalog.Create("a", GeometryConfig{}, catalog.default_options());
            (void)catalog.Create("b", GeometryConfig{}, catalog.default_options());
            Throws<TableFencedError>([&] { catalog.RenameTable("a", "t", nullptr); });
            const auto before = LoadFile(swapped.source.data / kTableSwapPendingFileName);
            assert(Throws([&] { catalog.SwapTables("a", "b"); }).find("pending swap") != std::string::npos);
            assert(LoadFile(swapped.source.data / kTableSwapPendingFileName) == before);
            catalog.Drop("a");
            catalog.Drop("b");
        }
        // Either name can finish the swap. Its partner stays fenced.
        catalog.RecoverTable("t_restored");
        assert(catalog.Require("t_restored")->store_id() == swapped.source.epoch && catalog.Fence("t"));
        assert(!TableSwapPending(swapped.source.data));
        catalog.RecoverTable("t");
        swapped.Check(true);
        assert(catalog.Fences().empty() && Entries(swapped.source.data / "tables") == 2U);
        assert(Resyncs(catalog, "t") && Resyncs(catalog, "t_restored"));
    }
}

void GuardedSwapCannotUndo() {
    for (const auto* point : {"CHUNKDB_FAILPOINT_SWAP_TABLES_REMOVE_GUARD_FAIL_ONCE",
             "CHUNKDB_FAILPOINT_SWAP_TABLES_REMOVE_SYNC_FAIL_ONCE"}) {
        Swapped swapped{Source()};
        auto& catalog = swapped.catalog;
        {
            txn_test::ScopedEnv fail_first("CHUNKDB_FAILPOINT_SWAP_TABLES_PARK_FIRST_FAIL_ONCE", "1");
            txn_test::ScopedEnv fail_undo(point, "1");
            assert(Throws([&] { catalog.SwapTables("t", "t_restored"); }).find(kFenceSwapPending) != std::string::npos);
        }
        const bool committed = TableSwapPending(swapped.source.data);
        assert(committed == (std::string_view(point).find("REMOVE_SYNC") == std::string_view::npos));
        assert(catalog.Fences().size() == 2U && catalog.TableCount() == 0U);
        catalog.RecoverTable("t");
        assert(!TableSwapPending(swapped.source.data) && catalog.Fence("t_restored"));
        catalog.RecoverTable("t_restored");
        swapped.Check(committed);
    }
}
#endif

// CANCEL, KILL or a statement timeout accepted before the decision leaves
// nothing restored or swapped; after it, a stop is refused and the statement
// reports its real outcome.
void StatementStops() {
    const auto running = [](StatementControl& control) { assert(control.Start()); };
    {
        Source source;
        TableCatalog catalog(source.Config());
        StatementControl control(StatementControl::Clock::now(), 0U);
        running(control);
        ScopedStatementControl context(&control);
        assert(control.RequestStop(StatementStopReason::kCancelled));
        (void)Throws<StatementStoppedError>([&] { (void)catalog.RestoreTable(source.Request()); });
        LeavesNothingAfterRefusal(source, catalog);
    }
    {
        Source source;
        TableCatalog catalog(source.Config());
        StatementControl control(StatementControl::Clock::now(), 0U);
        running(control);
        ScopedStatementControl context(&control);
        (void)catalog.RestoreTable(source.Request());
        assert(control.decision_entered() && !control.RequestStop(StatementStopReason::kCancelled));
        assert(catalog.Find("t_restored") != nullptr);
    }
    Swapped swapped{Source()};
    {
        StatementControl control(StatementControl::Clock::now(), 0U);
        running(control);
        ScopedStatementControl context(&control);
        assert(control.RequestStop(StatementStopReason::kKilled));
        (void)Throws<StatementStoppedError>([&] { swapped.catalog.SwapTables("t", "t_restored"); });
    }
    assert(swapped.catalog.Fences().empty());
    swapped.Check(false);
    {
        StatementControl control(StatementControl::Clock::now(), 0U);
        running(control);
        ScopedStatementControl context(&control);
        swapped.catalog.SwapTables("t", "t_restored");
        assert(control.decision_entered() && !control.RequestStop(StatementStopReason::kCancelled));
    }
    swapped.Check(true);
}

// The table `name` holds the live table of `source` with its epoch, data,
// tombstones and slot, and its slot does not resync.
void CheckLive(const Source& source, TableCatalog& catalog, std::string_view name) {
    const auto table = catalog.Require(name);
    assert(table->store_id() == source.epoch && !table->lineage());
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        assert(store.GetBlockBits(8, 0) == "11111111");
        assert(store.GetBlockBits(9, 3) == "00000101");
        const auto page = store.ScanChunkIdentities(true, {4, 0}, 1U);
        assert(page.entries.size() == 1U && page.entries.front().coord == (ChunkCoord{4, 1}) &&
            page.entries.front().version == source.wal_only);
        assert(store.RetainedTombstoneCount() == 2U);
    }
    const auto slots = table->ListFeedSlots();
    assert(slots.size() == 1U && slots[0].name == "consumer" && !slots[0].resync && slots[0].position.epoch == source.epoch);
}

// RENAME TO keeps the table's epoch, data and slots under the new name; the
// old name is free, its table object is gone and its watches end.
void RenamesTable() {
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal}) {
        Source source(mode);
        {
            TableCatalog catalog(source.Config());
            const auto old_t = catalog.Require("t");
            const auto position = old_t->ListFeedSlots().at(0).position;
            auto watch = old_t->SubscribeFeed();
            catalog.RenameTable("t", "t_old", nullptr);
            assert(catalog.Find("t") == nullptr && catalog.TableCount() == 1U && catalog.Fences().empty());
            CheckLive(source, catalog, "t_old");
            assert(catalog.Require("t_old")->ListFeedSlots().at(0).position == position);
            assert(!old_t->Acquire().has_value());
            const auto ended = watch->Next(std::chrono::seconds(5));
            assert(ended && ended->kind == FeedEntry::Kind::kEnd && ended->protocol_frame &&
                   ended->protocol_frame->find("renamed") != std::string::npos);
            watch.reset();
            // A watch of the new name continues from the last revision in the same epoch.
            FeedOptions after;
            after.after = FeedPosition{source.epoch, *catalog.Require("t_old")->Acquire()->store().CompletedRevision()};
            auto continuing = catalog.Require("t_old")->SubscribeFeed(after);
            std::uint64_t written = 0U;
            {
                auto lease = catalog.Require("t_old")->Acquire();
                lease->store().SetBlockBits(1, 3, "00010000");
                written = lease->store().GetChunkVersion(0, 1);
            }
            bool seen = false;
            for (int i = 0; i < 64 && !seen; ++i) {
                const auto entry = continuing->Next(std::chrono::seconds(5));
                assert(entry && entry->kind != FeedEntry::Kind::kResync && entry->kind != FeedEntry::Kind::kEnd);
                seen = entry->kind == FeedEntry::Kind::kChange && entry->position == (FeedPosition{source.epoch, written});
            }
            assert(seen);
            continuing.reset();
            // A new table can take the old name.
            GeometryConfig geometry;
            geometry.block_bits = 8U;
            (void)catalog.Create("t", geometry, catalog.default_options());
        }
        Verified(source.data);
        TableCatalog catalog(source.Config());
        CheckLive(source, catalog, "t_old");
        assert(catalog.Require("t_old")->Acquire()->store().GetBlockBits(1, 3) == "00010000");
        assert(catalog.Require("t")->store_id() != source.epoch);
        catalog.Drop("t");
        catalog.RenameTable("t_old", "t", nullptr);
        CheckLive(source, catalog, "t");
        assert(Entries(source.data / "tables") == 1U);
    }
}

void RenameRefusals() {
    Source source;
    TableCatalog catalog(source.Config());
    Throws<std::invalid_argument>([&] { catalog.RenameTable("t", "t", nullptr); });
    Throws<TableNotFoundError>([&] { catalog.RenameTable("absent", "other", nullptr); });
    Throws<std::invalid_argument>([&] { catalog.RenameTable("t", "Bad.Name", nullptr); });
    GeometryConfig geometry;
    geometry.block_bits = 8U;
    (void)catalog.Create("taken", geometry, catalog.default_options());
    Throws<TableExistsError>([&] { catalog.RenameTable("t", "taken", nullptr); });
    {
        // Without a version floor above its clock the table serves unchanged.
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_VERSION_FLOOR_WRITE_FAIL_ONCE", "1");
        assert(Throws([&] { catalog.RenameTable("t", "t_new", nullptr); }).find("version floor") != std::string::npos);
    }
    assert(catalog.Fences().empty() && catalog.Find("t_new") == nullptr);
    CheckLive(source, catalog, "t");
    // A directory no table of this server owns is not replaced.
    std::filesystem::create_directory(source.data / "tables" / "squatted");
    assert(Throws<TableExistsError>([&] { catalog.RenameTable("t", "squatted", nullptr); }).find("not a table this server opened") !=
           std::string::npos);
    {
        const auto users = OpenUsers(source.data);
        users->Grant("admin", "t", Right::kWrite);
        assert(Throws<TableExistsError>([&] { catalog.RenameTable("t", "squatted", users.get()); })
                   .find("not a table this server opened") != std::string::npos);
        assert(!ReadMigrationJournal(source.data));
        assert(GrantOn(source.data, "t") == Right::kWrite && !GrantOn(source.data, "squatted"));
        // REVOKE WRITE would leave a READ grant.
        users->Revoke("admin", "t", Right::kRead);
        assert(!GrantOn(source.data, "t"));
    }
    std::filesystem::remove(source.data / "tables" / "squatted");
    {
        // A rename that fails serves the table again under its name.
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_RENAME_TABLE_MOVE_FAIL_ONCE", "1");
        Throws([&] { catalog.RenameTable("t", "t_new", nullptr); });
    }
    assert(catalog.Fences().empty() && catalog.Find("t_new") == nullptr);
    CheckLive(source, catalog, "t");
    const auto before_sync_failure = catalog.Require("t")->Acquire()->store().GetChunkVersion(4, 0);
    {
        // A rename that cannot be synced fences both names, since a crash
        // could still undo it; a recovery opens what each directory holds.
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_RENAME_TABLE_SYNC_FAIL_ONCE", "1");
        Throws([&] { catalog.RenameTable("t", "t_new", nullptr); });
    }
    assert(catalog.Fence("t_new") && catalog.Fence("t") && catalog.Find("t") == nullptr && catalog.Find("t_new") == nullptr);
    Throws<TableFencedError>([&] { catalog.WalBarrier(); });
    Throws<TableFencedError>([&] { catalog.RenameTable("t", "t_new", nullptr); });
    Throws<TableFencedError>([&] { (void)catalog.Create("t", geometry, catalog.default_options()); });
    catalog.RecoverTable("t_new");
    CheckLive(source, catalog, "t_new");
    {
        auto lease = catalog.Require("t_new")->Acquire();
        auto& store = lease->store();
        const auto result = store.UnsetBlock(8, 0, before_sync_failure);
        assert(!result.ok && result.version > before_sync_failure && result.version == store.GetChunkVersion(4, 0));
        assert(store.GetBlockBits(8, 0) == "11111111");
    }
    assert(catalog.Fence("t"));
    catalog.RecoverTable("t");
    assert(catalog.Fences().empty() && catalog.Find("t") == nullptr && catalog.TableCount() == 2U);
    {
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_RENAME_TABLE_OPEN_FAIL_ONCE", "1");
        Throws([&] { catalog.RenameTable("t_new", "t", nullptr); });
    }
    assert(catalog.Fence("t") && catalog.Find("t_new") == nullptr);
    catalog.RecoverTable("t");
    CheckLive(source, catalog, "t");
    Verified(source.data);
}

// A stop accepted before the decision leaves the name as it was; after it,
// the rename reports its real outcome.
void RenameStatementStops() {
    Source source;
    TableCatalog catalog(source.Config());
    {
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        ScopedStatementControl context(&control);
        assert(control.RequestStop(StatementStopReason::kCancelled));
        (void)Throws<StatementStoppedError>([&] { catalog.RenameTable("t", "t_old", nullptr); });
    }
    assert(catalog.Fences().empty());
    CheckLive(source, catalog, "t");
    {
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        ScopedStatementControl context(&control);
        catalog.RenameTable("t", "t_old", nullptr);
        assert(control.decision_entered() && !control.RequestStop(StatementStopReason::kCancelled));
    }
    CheckLive(source, catalog, "t_old");
}

}  // namespace

int main() {
    RestoresIntoNewName();
    KeepsTheBackedUpName();
    RestoreBeforeWriteTagsActivation();
    RestoreKeepsOwnerStableDuringRewrite();
    Refusals();
    DamagedBackups();
    RefusesDamagedBackupOwner();
    InjectedFailures();
    RecoverLeavesRunningRestore();
    Cancellation();
    StatementStops();
    MarkedSlotBecomesLost();
    RenamesTable();
    RenameRefusals();
    RenameStatementStops();
    SwapsNames();
    SwapSurvivesRestart();
    FeedAfterSwap(false);
    SwapRefusals();
    SwapMarksSlots();
    SwapMarksSurviveRestart();
#ifdef _WIN32
    GuardedSwapRequiresWriterLock();
    GuardedSwapPublicationLeavesDecision();
    GuardedSwapRecoversAfterFailures();
    GuardedSwapCannotUndo();
#endif
    FailedRestoreNameFloor();
    RenameRefusesStaleVersions();
    ExhaustedNameFloor();
    ReopenedLiveWatchAtCeiling(DurabilityMode::kRelaxed, false);
    ReopenedLiveWatchAtCeiling(DurabilityMode::kFsyncWal, true);
    PrimedOpenKeepsTheCrashedCeiling();
    FailedCloseSyncRequiresLiveWatchResync();
    RefusesNameMoveAfterEarlyExtension();
    SwapRefusesStaleVersions();
    FeedAfterSwap(true);
    FeedAfterSwap(true, true);
    // Existing chunks refuse stale tokens and accept the version a fresh read returns.
    RestoreAfterDropRefusesExistingStaleVersion();
    RenameOntoDroppedRefusesExistingStaleVersion();
    SwapRefusesExistingStaleVersion();
    SwapSlotSyncFailureFencesParticipant();
    PartitionedSlotRestore();
    GrantWriteFailures();
    GrantJournalRefusals();
    RenameGrantJournalOnDirectorySyncFailure();
    RenameGrantJournalOnNameFloorFailure();
    SharedWriterRefusesGrantJournal();
    DropGrantPreparationAllocationFailure();
    RefusedDropDiscardsJournalAndKeepsDurabilityFence(false);
    RefusedDropDiscardsJournalAndKeepsDurabilityFence(true);
    RefusesShardRedirectedAfterInventoryWalk();
    std::cout << "restore table tests passed\n";
}
