#include <array>
#include <atomic>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <sstream>
#ifndef _WIN32
#include <sys/wait.h>
#endif
#include "admin.hpp"
#include "backup_restore_test_utils.hpp"
#include "chunk_store_internal.hpp"
#include "feed_test_utils.hpp"
#include "login_helpers.hpp"
#include "process_lock.hpp"
#include "txn_test_utils.hpp"
#include "wal_archive.hpp"

namespace chunkdb {
struct WalArchiveTestAccess {
    static void Stop(TableCatalog& catalog) { catalog.archiver_->Stop(false); }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using namespace chunkdb::backup_test;
std::atomic<std::uint64_t> restore_time_test_ms{1000U};
enum class RestoreLayout { kAbsent, kGuardedCopy, kGuardedTarget, kPublished };
struct RestoreCrashPoint {
    const char* name = nullptr;
    RestoreLayout layout = RestoreLayout::kAbsent;
};
constexpr std::array<RestoreCrashPoint, 12U> kRestorePoints{{
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_VERIFY_ONCE", RestoreLayout::kAbsent},
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_GUARD_ONCE", RestoreLayout::kGuardedCopy},
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_COPY_FILE_ONCE", RestoreLayout::kGuardedCopy},
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_COPY_ONCE", RestoreLayout::kGuardedCopy},
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_FILE_ONCE", RestoreLayout::kGuardedCopy},
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_FORK_CLOCK_ONCE", RestoreLayout::kGuardedCopy},
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_TABLE_ONCE", RestoreLayout::kGuardedCopy},
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_SYNC_ONCE", RestoreLayout::kGuardedCopy},
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_RENAME_ONCE", RestoreLayout::kGuardedTarget},
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_PARENT_SYNC_ONCE", RestoreLayout::kGuardedTarget},
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_GUARD_REMOVE_ONCE", RestoreLayout::kPublished},
    {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_COMPLETE_ONCE", RestoreLayout::kPublished},
}};
constexpr std::array<const char*, 4U> kBackupPoints{
    "CHUNKDB_FAILPOINT_CRASH_BACKUP_BEFORE_MARKER_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_MARKER_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_GUARD_REMOVE_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_COMPLETE_ONCE"};
std::string Quote(const std::string& argument) {
#ifdef _WIN32
    assert(argument.find('"') == std::string::npos); return "\"" + argument + "\"";
#else
    std::string result = "'";
    for (char ch : argument) result += ch == '\'' ? "'\\''" : std::string(1U, ch);
    return result + "'";
#endif
}
int Child(const std::string& executable, const std::vector<std::string>& arguments, const std::filesystem::path& output = {}) {
    std::string command = Quote(executable); for (const auto& argument : arguments) command += " " + Quote(argument);
    if (!output.empty()) command += " > " + Quote(output.string());
#ifdef _WIN32
    return std::system(("\"" + command + "\"").c_str());
#else
    const auto status = std::system(command.c_str()); return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
#endif
}
void RestoreCrashes(const std::string& executable) {
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal}) {
        for (const auto& point : kRestorePoints) {
            Fixture fixture(mode); const auto before = InspectBackupFile(fixture.backup, kBackupMarkerName);
            const auto target = fixture.root / "restored";
            assert(Child(executable, {"--restore-child", fixture.backup.string(), target.string(), point.name}) == 86);
            assert(InspectBackupFile(fixture.backup, kBackupMarkerName).crc32 == before.crc32 && Verify(fixture.backup).errors == 0U);
            std::vector<std::filesystem::path> copies;
            for (const auto& entry : std::filesystem::directory_iterator(fixture.root)) {
                if (entry.path().filename().string().starts_with(".chunkdb.restore.")) copies.push_back(entry.path());
            }
            const bool target_expected = point.layout == RestoreLayout::kGuardedTarget || point.layout == RestoreLayout::kPublished;
            assert(std::filesystem::exists(target) == target_expected);
            assert(copies.size() == (point.layout == RestoreLayout::kGuardedCopy ? 1U : 0U));
            if (point.layout == RestoreLayout::kPublished) {
                assert(!std::filesystem::exists(target / kRestoreIncompleteName));
                assert(Verify(target).errors == 0U);
                RequireNotBackupDirectory(target);
                CatalogConfig config;
                config.data_dir = target;
                TableCatalog restored(config);
                auto lease = restored.Require("default")->Acquire();
                const auto row = lease->store().GetBlock(0, 0);
                assert(row && row->size() == 2U && std::get<std::uint64_t>(row->back()) == 9U);
                assert(std::get<BitsValue>(row->front()).digits == "00010000");
                assert(lease->store().GetChunkVersion(0, 0) == 3U);
            } else if (point.layout != RestoreLayout::kAbsent) {
                const auto& guarded = target_expected ? target : copies.front();
                assert(std::filesystem::exists(guarded / kRestoreIncompleteName));
                assert(Verify(guarded).errors > 0U);
                Throws([&] { RequireNotBackupDirectory(guarded); });
                RefusesOpen(guarded);
                if (point.layout == RestoreLayout::kGuardedCopy) {
                    try {
                        RestoreBackup(fixture.backup, fixture.root / "retry");
                        assert(false && "crashed temporary copy must be identified");
                    } catch (const std::runtime_error& error) {
                        assert(std::string(error.what()).find(guarded.string()) != std::string::npos);
                    }
                }
            }
        }
    }
}
void InterruptedStreamRestore(const std::string& executable) {
    Fixture fixture;
    const auto stream = fixture.root / "snapshot.ckstream";
    const auto target = fixture.root / "stream-restore";
    auto encoder = OpenBackupStream(fixture.backup, fixture.record, {}, {});
    AtomicWriteStream(stream, [&](const AtomicFileSink& sink) {
        for (;;) {
            const auto fragment = encoder->Next();
            sink(fragment.bytes);
            if (fragment.last) break;
        }
    }, true, true);
    assert(Child(executable, {"--restore-child", stream.string(), target.string(),
        "CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_VERIFY_ONCE"}) == 86);
    std::filesystem::path scratch;
    for (const auto& entry : std::filesystem::directory_iterator(fixture.root)) {
        if (!entry.path().filename().string().starts_with(".chunkdb.backup-input.")) continue;
        assert(scratch.empty());
        scratch = entry.path();
    }
    assert(!scratch.empty());
    const auto input = scratch / "input";
    const auto owner = scratch / "owner";
    const auto original = LoadFile(owner);
    const auto marker = LoadFile(input / kBackupMarkerName);
    RestoreBackup(stream, fixture.root / "other");
    {
        ProcessLock active(scratch);
        Throws([&] { RestoreBackup(stream, target); });
        assert(!std::filesystem::exists(target) && LoadFile(input / kBackupMarkerName) == marker);
    }
    Save(owner, {'x'});
    Throws([&] { RestoreBackup(stream, target); });
    assert(LoadFile(input / kBackupMarkerName) == marker);
    Save(owner, original);
    const auto moved = fixture.root / "moved";
    std::filesystem::rename(input, moved);
    Save(input / "sentinel", {'x'});
    Throws([&] { RestoreBackup(stream, target); });
    assert(LoadFile(input / "sentinel") == Bytes{'x'});
    std::filesystem::rename(input, fixture.root / "foreign");
    std::filesystem::rename(moved, input);
    {
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_BACKUP_TEMPORARY_CLEANUP_OPEN_FAIL_ONCE", "1");
        Throws([&] { RestoreBackup(stream, target); });
        assert(LoadFile(scratch / "removing" / kBackupMarkerName) == marker);
        assert(!std::filesystem::exists(target));
    }
    RestoreBackup(stream, target);
    assert(!std::filesystem::exists(scratch) && Verify(target).errors == 0U);

    // A crash after installation still leaves the full unpacked input.
    // Reclaim it before refusing to overwrite the guarded destination.
    const auto installed = fixture.root / "installed";
    assert(Child(executable, {"--restore-child", stream.string(), installed.string(),
        "CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_RENAME_ONCE"}) == 86);
    const auto manifest = LoadFile(DataDirManifestPath(installed));
    Throws([&] { RestoreBackup(stream, installed); });
    assert(LoadFile(DataDirManifestPath(installed)) == manifest);
    assert(std::filesystem::exists(installed / kRestoreIncompleteName));
    for (const auto& entry : std::filesystem::directory_iterator(fixture.root))
        assert(!entry.path().filename().string().starts_with(".chunkdb.backup-input."));

    // An interrupted installation has its own guard. Reclaim only the
    // unpacked input and report the installation before reading a new stream.
    const auto interrupted = fixture.root / "partial";
    assert(Child(executable, {"--restore-child", stream.string(), interrupted.string(),
        "CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_COPY_ONCE"}) == 86);
    std::filesystem::path installation;
    for (const auto& entry : std::filesystem::directory_iterator(fixture.root))
        if (entry.path().filename().string().starts_with(".chunkdb.restore.")) installation = entry.path();
    assert(!installation.empty());
    const auto invalid = fixture.root / "invalid.ckstream";
    Save(invalid, {'x'});
    try {
        RestoreBackup(invalid, interrupted);
        assert(false && "expected interrupted installation to prevent extraction");
    } catch (const std::runtime_error& error) {
        assert(std::string(error.what()).find(installation.string()) != std::string::npos);
    }
    assert(std::filesystem::exists(installation / kRestoreIncompleteName));
    for (const auto& entry : std::filesystem::directory_iterator(fixture.root))
        assert(!entry.path().filename().string().starts_with(".chunkdb.backup-input."));
}

// Restore gives every coordinate log and then the inventory the new table
// identity. A crash between them leaves only a refused temporary copy; the
// backup stays intact, and a restore after removing that copy returns every
// acknowledged write, version and tombstone.
void RestoreIndexCrashes(const std::string& executable) {
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal}) {
        for (const auto* point : {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_INDEX_LOG_ONCE",
                 "CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_INDEX_ONCE"}) {
            test::ScopedTempDir temporary("chunkdb-restore-index-crash");
            const auto root = std::filesystem::canonical(temporary.path());
            CatalogConfig config; config.data_dir = root / "source"; config.background_maintenance = false;
            config.default_options.durability_mode = mode;
            StoreId epoch{};
            std::uint64_t live = 0U, cut = 0U;
            std::array<std::uint64_t, 2U> deleted{};
            {
                TableCatalog catalog(config);
                GeometryConfig geometry; geometry.large_chunk_width_chunks = 2U; geometry.large_chunk_height_chunks = 2U;
                geometry.chunk_width_blocks = 2U; geometry.chunk_height_blocks = 2U; geometry.block_bits = 8U;
                const auto table = catalog.Create("default", geometry, catalog.default_options());
                epoch = table->store_id();
                auto lease = table->Acquire();
                auto& store = lease->store();
                store.SetBlockBits(8, 0, "00000011"); live = store.GetChunkVersion(4, 0);
                // Tombstones in two large chunks give the inventory two logs.
                for (std::size_t i = 0; i < deleted.size(); ++i) {
                    const auto x = static_cast<std::int64_t>(4U * i);
                    store.SetBlockBits(x, 0, "10000000"); store.UnsetBlock(x, 0);
                    deleted[i] = store.GetChunkVersion(2 * static_cast<std::int64_t>(i), 0);
                    store.CheckpointForTests(2 * static_cast<std::int64_t>(i), 0);
                }
                assert(store.RetainedTombstoneCount() == 2U);
                store.WalBarrier();
                lease.reset();
                const auto result = catalog.BackupTo(root / "backup", {});
                assert(result.tables.size() == 1U && result.tables.front().epoch == epoch);
                cut = result.tables.front().revision;
            }
            const auto backup = root / "backup", target = root / "restored";
            const auto marker = InspectBackupFile(backup, kBackupMarkerName);
            assert(Verify(backup).errors == 0U);
            assert(Child(executable, {"--restore-child", backup.string(), target.string(), point}) == 86);
            assert(InspectBackupFile(backup, kBackupMarkerName).crc32 == marker.crc32 && Verify(backup).errors == 0U);
            assert(!std::filesystem::exists(target));
            std::vector<std::filesystem::path> copies;
            for (const auto& entry : std::filesystem::directory_iterator(root))
                if (entry.path().filename().string().rfind(".chunkdb.restore.", 0U) == 0U) copies.push_back(entry.path());
            assert(copies.size() == 1U && std::filesystem::exists(copies.front() / kRestoreIncompleteName));
            assert(Verify(copies.front()).errors > 0U);
            RefusesOpen(copies.front());
            assert(!RemoveBackupTemporaryTree(copies.front()));
            RestoreBackup(backup, target);
            assert(Verify(target).errors == 0U);
            auto restored = config; restored.data_dir = target;
            TableCatalog catalog(restored);
            const auto table = catalog.Require("default");
            assert(table->store_id() != epoch);
            auto lease = table->Acquire();
            auto& store = lease->store();
            assert(store.GetBlockBits(8, 0) == "00000011" && store.GetChunkVersion(4, 0) == live);
            assert(store.RetainedTombstoneCount() == 2U);
            const auto page = store.ScanChunkIdentities(false, {}, 10U, 0U, false);
            assert(page.entries.size() == 3U && page.position && *page.position >= cut);
            assert((page.entries[0].coord == ChunkCoord{0, 0}) && page.entries[0].version == deleted[0]);
            assert((page.entries[1].coord == ChunkCoord{2, 0}) && page.entries[1].version == deleted[1]);
            assert((page.entries[2].coord == ChunkCoord{4, 0}) && page.entries[2].version == live);
            for (std::size_t i = 0; i < deleted.size(); ++i) {
                const auto state = store.ReadChunkState(2 * static_cast<std::int64_t>(i), 0);
                assert(state.written && state.version == deleted[i]);
            }
        }
    }
}
void BackupCrashes(const std::string& executable) {
    for (const auto* point : kBackupPoints) {
        Fixture fixture; Save(fixture.backup / kBackupIncompleteName, {'C', 'K', 'B', 'I'});
        assert(Child(executable, {"--backup-child", fixture.backup.string(), point}) == 86);
        const std::string name(point);
        const bool complete = name.find("AFTER_GUARD_REMOVE") != std::string::npos || name.find("AFTER_COMPLETE") != std::string::npos;
        if (complete) assert(Verify(fixture.backup).errors == 0U);
        else {
            assert(Verify(fixture.backup).errors > 0U);
            Throws([&] { RestoreBackup(fixture.backup, fixture.root / "refused"); });
        }
        Throws([&] { RequireNotBackupDirectory(fixture.backup); });
        RefusesOpen(fixture.backup, complete);
    }
}
void CheckTool(const std::string& tool) {
    Fixture fixture;
    auto directory = ParseDataDirManifest(LoadFile(DataDirManifestPath(fixture.backup)));
    const auto group = NewStoreId();
    SetDataDirReplicationOrigin(&directory, {.group = group, .genesis = crypto::Sha256Of(Bytes{1U}),
        .position = {.term = 4U, .index = 18U}, .prefix = crypto::Sha256Of(Bytes{2U})});
    Save(DataDirManifestPath(fixture.backup), SerializeDataDirManifest(directory));
    fixture.Remark();
    const auto log = fixture.root / "check.log";
    assert(Child(tool, {"--check", fixture.backup.string()}, log) == 0);
    const auto bytes = LoadFile(log);
    const std::string output(bytes.begin(), bytes.end());
    std::uint64_t size = 0U;
    for (const auto& file : fixture.record.files) size += file.size;
    const std::vector<std::string> lines{
        "replication origin: copied from group=" + StoreIdHex(group) + " term=4 index=18",
        "table default: epoch " + StoreIdHex(fixture.manifest.store_id) + " at revision 3",
        "backup checked: tables=1 files=" + std::to_string(fixture.record.files.size()) + " bytes=" + std::to_string(size) +
            " skipped_chunks=0 created_at_ms=123"};
    for (const auto& line : lines) assert(output.find(line) != std::string::npos);
    const auto target = fixture.root / "unwanted";
    assert(Child(tool, {"--check"}) == 2);
    assert(Child(tool, {"--check", fixture.backup.string(), target.string()}) == 2);
    assert(Child(tool, {"--check", fixture.backup.string(), "--allow-split"}) == 2);
    assert(!std::filesystem::exists(target));
    Save(fixture.backup / kUsersFileName, {1U});
    assert(Child(tool, {"--check", fixture.backup.string()}) == 1);
}
void RestoreTool(const std::string& executable) {
    auto tool = std::filesystem::absolute(executable).parent_path() / "chunkdb_restore";
#ifdef _WIN32
    tool += ".exe";
#endif
    assert(Child(tool.string(), {"--help"}) == 0);
    assert(Child(tool.string(), {}) == 2);
    CheckTool(tool.string());
    Fixture fixture; const auto target = fixture.root / "tool-restored";
    assert(Child(tool.string(), {fixture.backup.string(), target.string()}) == 0);
    assert(Verify(target).errors == 0U);
    assert(Child(tool.string(), {fixture.backup.string(), target.string()}) == 1);
    const auto uncertain = fixture.root / "tool-uncertain";
    {
        txn_test::ScopedEnv sync("CHUNKDB_FAILPOINT_RESTORE_COMPLETE_SYNC_FAIL_ONCE", "1");
        txn_test::ScopedEnv reinstate("CHUNKDB_FAILPOINT_RESTORE_GUARD_REINSTATE_FAIL_ONCE", "1");
        assert(Child(tool.string(), {fixture.backup.string(), uncertain.string()}) == 3);
    }
    assert(Verify(uncertain).errors == 0U);
    Save(fixture.backup / kBackupIncompleteName, {'C', 'K', 'B', 'I'});
    const auto refused = fixture.root / "tool-refused";
    assert(Child(tool.string(), {fixture.backup.string(), refused.string()}) == 1);
    assert(!std::filesystem::exists(refused));
}

void RestoreRevisionTool(const std::string& executable) {
    auto tool = std::filesystem::absolute(executable).parent_path() / "chunkdb_restore";
#ifdef _WIN32
    tool += ".exe";
#endif
    test::ScopedTempDir temporary("chunkdb-restore-revision-crash");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto backup = root / "backup", archive = root / "archive";
    const auto granted = root / "granted", revoked = root / "revoked";
    auto config = feed_test::Config(root / "source");
    config.wal_archive.directory = archive;
    config.wal_archive.interval = std::chrono::hours(24);
    std::uint64_t revision = 0U;
    {
        TableCatalog catalog(config);
        WalArchiveTestAccess::Stop(catalog);
        const auto table = feed_test::CreateDefault(catalog);
        table->Acquire()->store().SetBlockBits(0, 0, feed_test::Bits(1U));
        catalog.RunArchivePass();
        (void)catalog.BackupTo(backup, {});
        {
            const auto lease = table->Acquire();
            lease->store().SetBlockBits(0, 0, feed_test::Bits(2U));
            revision = lease->store().GetChunkVersion(0, 0);
        }
        catalog.RunArchivePass();
        const auto users = test::MakeUsers(config.data_dir, "admin", "restore-password");
        users->Create("reader", users->Find("admin")->verifier, false);
        users->Grant("reader", "default", Right::kWrite);
        catalog.RunArchivePass();
        assert(catalog.BackupTo(granted, {}).tables.front().revision == revision);
        users->Revoke("reader", "default", Right::kWrite);
        catalog.RunArchivePass();
        assert(catalog.BackupTo(revoked, {}).tables.front().revision == revision);
    }
    const auto arguments = [&](const std::filesystem::path& target) {
        return std::vector<std::string>{backup.string(), target.string(), "--archive", archive.string(), "--until-revision",
            std::to_string(revision), "--table", "default"};
    };
    const auto invalid = root / "invalid";
    auto conflicting = arguments(invalid);
    conflicting.insert(conflicting.end(), {"--seal-ms", "1"});
    assert(Child(tool.string(), conflicting) == 2);
    assert(Child(tool.string(), {backup.string(), invalid.string(), "--until-revision", "0"}) == 2);
    assert(!std::filesystem::exists(invalid));

    const auto check_and_retry = [&](const auto& target) {
        assert(std::filesystem::exists(target / kRestoreIncompleteName));
        RefusesOpen(target);
        assert(Child(tool.string(), arguments(target)) == 0);
        assert(!std::filesystem::exists(target / kRestoreIncompleteName));
        assert(Verify(target).errors == 0U);
        TableCatalog restored(feed_test::Config(target));
        assert(restored.Require("default")->Acquire()->store().GetBlockBits(0, 0) == feed_test::Bits(2U));
    };
    for (const auto* point : {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_VERIFY_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_FORK_CLOCK_ONCE", "CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_INSTALL_ENTRY_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_PARENT_SYNC_ONCE"}) {
        const auto target = root / "retry";
        {
            txn_test::ScopedEnv crash(point, "1");
            assert(Child(tool.string(), arguments(target)) == 86);
        }
        check_and_retry(target);
        assert(Child(tool.string(), arguments(target)) == 1); // A completed directory is never replaced.
        std::filesystem::remove_all(target);
    }
    const auto resync = root / "publication-unknown";
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_RESTORE_COMPLETE_SYNC_FAIL_ONCE", "1");
        assert(Child(tool.string(), arguments(resync)) == 3);
    }
    assert(!std::filesystem::exists(resync / kRestoreIncompleteName));
    assert(Verify(resync).errors == 0U);
    assert(Child(tool.string(), arguments(resync)) == 1);

    struct Callback final : BackupTestHook {
        Callback(Point expected, std::function<void()> fn) : expected(expected), fn(std::move(fn)) {}
        Point expected;
        std::function<void()> fn;
        void Run(Point point, std::string_view, std::uint64_t) override { if (point == expected) fn(); }
    };
    const auto nested = root / "new-parent" / "restored";
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_DIR_CREATE_BEFORE_PARENT_SYNC_ONCE", "1");
        Throws<std::runtime_error>([&] { (void)RestoreArchiveRevision(backup, nested, archive, revision); });
    }
    assert(std::filesystem::is_directory(nested.parent_path()) && !std::filesystem::exists(nested));
    const auto expected_parent = CanonicalBackupPath(root);
    bool ancestor_synced = false;
    SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == expected_parent) ancestor_synced = true;
    });
    assert(RestoreArchiveRevision(backup, nested, archive, revision).revision == revision);
    SetDirectorySyncObserverForTests({});
    assert(ancestor_synced && Verify(nested).errors == 0U);

    for (const auto* operation : {"password", "clock", "quarantine"}) {
        const auto target = root / operation;
        auto args = arguments(target);
        args.front() = granted.string();
        Callback install(BackupTestHook::Point::kAfterStartupGuardCheck, [&] {
            txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_PARENT_SYNC_ONCE", "1");
            assert(Child(tool.string(), args) == 86);
        });
        SetCatalogStartupBackupHookForTests(&install);
        std::string admission_error;
        std::ostringstream findings;
        try {
            if (std::string_view(operation) == "password") ResetPassword(target, "reader", "new-password");
            else if (std::string_view(operation) == "clock") (void)RebuildVersionClock(target, findings);
            else (void)QuarantineChunk(target, "default", 2U, {0, 0}, true, findings);
        } catch (const std::runtime_error& failure) { admission_error = failure.what(); }
        SetCatalogStartupBackupHookForTests(nullptr);
        assert(admission_error.find("backup or incomplete restore directory cannot be opened") != std::string::npos);
        RefusesOpen(target);
        assert(Child(tool.string(), args) == 0);
        assert(Verify(target).errors == 0U);
    }
    const auto mismatched = root / "different-backup";
    auto original_args = arguments(mismatched);
    original_args.front() = granted.string();
    {
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_PARENT_SYNC_ONCE", "1");
        assert(Child(tool.string(), original_args) == 86);
    }
    auto wrong_args = original_args;
    wrong_args.front() = revoked.string();
    assert(Child(tool.string(), wrong_args) == 3);
    RefusesOpen(mismatched);
    const auto held_granted = root / "held-granted";
    std::filesystem::rename(granted, held_granted);
    std::filesystem::rename(revoked, granted);
    assert(Child(tool.string(), original_args) == 3); // The path stayed the same, but the marker changed.
    RefusesOpen(mismatched);
    std::filesystem::rename(granted, revoked);
    std::filesystem::rename(held_granted, granted);
    assert(Child(tool.string(), original_args) == 0);
    assert(RightOn(ReadUsersFile(mismatched)->users.at("reader"), "default") == Right::kWrite);

    for (const auto mode : {AccessMode::kReadWrite, AccessMode::kReadOnly}) {
        const auto target = root / (mode == AccessMode::kReadWrite ? "writer-race" : "reader-race");
        Callback install(BackupTestHook::Point::kAfterStartupGuardCheck, [&] {
            txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_PARENT_SYNC_ONCE", "1");
            assert(Child(tool.string(), arguments(target)) == 86);
        });
        auto opening = feed_test::Config(target);
        opening.access_mode = mode;
        SetCatalogStartupBackupHookForTests(&install);
        std::string admission_error;
        try { TableCatalog early(opening); }
        catch (const std::runtime_error& error) { admission_error = error.what(); }
        SetCatalogStartupBackupHookForTests(nullptr);
        assert(admission_error.find("backup or incomplete restore directory cannot be opened") != std::string::npos);
        check_and_retry(target);
    }
    const auto exposed = root / "opened-at-publication";
    std::unique_ptr<TableCatalog> reader;
    Callback open_reader(BackupTestHook::Point::kAfterRestoreGuardRemoval, [&] {
        auto read_only = feed_test::Config(exposed);
        read_only.access_mode = AccessMode::kReadOnly;
        reader = std::make_unique<TableCatalog>(read_only);
        assert(reader->Require("default")->Acquire()->store().GetBlockBits(0, 0) == feed_test::Bits(2U));
    });
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_RESTORE_COMPLETE_SYNC_FAIL_ONCE", "1");
        Throws<BackupPublicationUnknownError>([&] { (void)RestoreArchiveRevision(backup, exposed, archive, revision, {}, &open_reader); });
    }
    assert(reader && !std::filesystem::exists(exposed / kRestoreIncompleteName));
    const auto identity = ReadDataDirManifest(exposed)->data_dir_id;
    assert(Child(tool.string(), arguments(exposed)) == 1);
    assert(ReadDataDirManifest(exposed)->data_dir_id == identity);
    assert(reader->Require("default")->Acquire()->store().GetBlockBits(0, 0) == feed_test::Bits(2U));

    const auto backup_manifest = DataDirManifestPath(backup);
    const auto saved = LoadFile(backup_manifest);
    const auto rotated = root / "rotated-backup";
    Callback rotate(BackupTestHook::Point::kBeforeRestoreManifestRead, [&] { assert(std::filesystem::remove(backup_manifest)); });
    std::string error;
    try { (void)RestoreArchiveRevision(backup, rotated, archive, revision, {}, &rotate); }
    catch (const std::runtime_error& failure) { error = failure.what(); }
    assert(error.find("backup data-directory manifest disappeared") != std::string::npos);
    Save(backup_manifest, saved);
    check_and_retry(rotated);

    for (const bool installed : {false, true}) {
        const auto target = root / (installed ? "foreign-installed" : "foreign-staging");
        {
            txn_test::ScopedEnv crash(installed ? "CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_INSTALL_ENTRY_ONCE" :
                "CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_GUARD_ONCE", "1");
            assert(Child(tool.string(), arguments(target)) == 86);
        }
        std::filesystem::path replaced;
        for (const auto& entry : std::filesystem::directory_iterator(target)) {
            const auto name = entry.path().filename().string();
            if (name == kRestoreIncompleteName || name == kProcessLockDirName) continue;
            if (installed == name.starts_with(".chunkdb.restore.")) continue;
            replaced = entry.path();
            break;
        }
        assert(!replaced.empty());
        const auto held = root / (installed ? "held-installed" : "held-staging");
        std::filesystem::rename(replaced, held);
        Save(replaced / "sentinel", {7U});
        assert(Child(tool.string(), arguments(target)) == 1);
        assert(LoadFile(replaced / "sentinel") == Bytes{7U});
        RefusesOpen(target);
        std::filesystem::remove_all(replaced);
        std::filesystem::rename(held, replaced);
        check_and_retry(target);
    }

    const auto cleanup_race = root / "cleanup-race";
    {
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_GUARD_ONCE", "1");
        assert(Child(tool.string(), arguments(cleanup_race)) == 86);
    }
    std::filesystem::path candidate;
    for (const auto& entry : std::filesystem::directory_iterator(cleanup_race))
        if (entry.path().filename().string().starts_with(".chunkdb.restore.")) candidate = entry.path();
    assert(!candidate.empty());
    const auto held_candidate = root / "held-cleanup";
    Callback swap_candidate(BackupTestHook::Point::kBeforeRestoreCleanupMove, [&] {
        std::filesystem::rename(candidate, held_candidate);
        Save(candidate / "sentinel", {7U});
    });
    Throws<std::runtime_error>([&] {
        (void)RestoreArchiveRevision(backup, cleanup_race, archive, revision, {}, &swap_candidate);
    });
    assert(LoadFile(candidate / "sentinel") == Bytes{7U});
    RefusesOpen(cleanup_race);
    std::filesystem::remove_all(candidate);
    std::filesystem::rename(held_candidate, candidate);
    check_and_retry(cleanup_race);

    const auto ordinary = root / "ordinary-incomplete";
    Save(ordinary / kRestoreIncompleteName, {'C', 'K', 'R', 'I'});
    Save(ordinary / "sentinel", {7U});
    assert(Child(tool.string(), arguments(ordinary)) == 1);
    assert(LoadFile(ordinary / "sentinel") == Bytes{7U});
}

void RestoreTimeTool(const std::string& executable) {
    auto tool = std::filesystem::absolute(executable).parent_path() / "chunkdb_restore";
#ifdef _WIN32
    tool += ".exe";
#endif
    test::ScopedTempDir temporary("chunkdb-restore-time-crash");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto backup = root / "backup", archive = root / "archive", target = root / "restored";
    auto config = feed_test::Config(root / "source");
    config.wal_archive.directory = archive;
    config.wal_archive.interval = std::chrono::hours(24);
    SetUnixMillisClockForTests(+[] { return restore_time_test_ms.load(); });
    {
        TableCatalog catalog(feed_test::Config(config.data_dir));
        assert(catalog.EnableFeature("wal_archive_time"));
    }
    {
        TableCatalog catalog(config);
        WalArchiveTestAccess::Stop(catalog);
        const auto table = feed_test::CreateDefault(catalog);
        table->Acquire()->store().SetBlockBits(0, 0, feed_test::Bits(1U));
        catalog.RunArchivePass();
        restore_time_test_ms.store(1050U);
        (void)catalog.BackupTo(backup, {});
        restore_time_test_ms.store(1100U);
        table->Acquire()->store().SetBlockBits(0, 0, feed_test::Bits(2U));
        restore_time_test_ms.store(1200U);
        table->Acquire()->store().SetBlockBits(0, 0, feed_test::Bits(3U));
        restore_time_test_ms.store(1300U);
        catalog.RunArchivePass();
    }
    SetUnixMillisClockForTests(nullptr);
    const std::vector<std::string> args{backup.string(), target.string(), "--archive", archive.string(), "--until-time", "1100"};
    auto conflicting = args;
    conflicting.insert(conflicting.end(), {"--until-revision", "1"});
    assert(Child(tool.string(), conflicting) == 2);
    assert(Child(tool.string(), {backup.string(), target.string(), "--until-time", "1100"}) == 2);
    assert(!std::filesystem::exists(target));
    {
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_INSTALL_ENTRY_ONCE", "1");
        assert(Child(tool.string(), args) == 86);
    }
    assert(std::filesystem::exists(target / kRestoreIncompleteName));
    assert(!std::filesystem::exists(DataDirManifestPath(target)));
    RefusesOpen(target);
    assert(Child(tool.string(), args) == 0);
    assert(!std::filesystem::exists(target / kRestoreIncompleteName));
    assert(Verify(target).errors == 0U);
    TableCatalog restored(feed_test::Config(target));
    assert(restored.Require("default")->Acquire()->store().GetBlockBits(0, 0) == feed_test::Bits(2U));

    auto ready = args;
    const auto installed = root / "installed";
    ready[1] = installed.string();
    {
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_PARENT_SYNC_ONCE", "1");
        assert(Child(tool.string(), ready) == 86);
    }
    RefusesOpen(installed);
    auto different_time = ready;
    different_time.back() = "1101"; // The same data revision still belongs to a different request.
    assert(Child(tool.string(), different_time) == 3);
    RefusesOpen(installed);
    const auto marker = ReadBackupRecord(backup);
    assert(marker.archive_anchor);
    const auto seals = archive / WalArchiveDirectoryDirName(ReadDataDirManifest(backup)->data_dir_id);
    assert(std::filesystem::remove(seals / WalArchiveRecordName(marker.archive_anchor->seal)));
    assert(Child(tool.string(), ready) == 0 && Verify(installed).errors == 0U);
}

void LostPostForkMutation(const std::string& executable) {
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal}) {
        Fixture fixture(mode); const auto target = fixture.root / "lost-post-fork";
        RestoreBackup(fixture.backup, target);
        const auto manifest = *ReadStoreManifest(target / "tables/default");
        WriteFeedSlotRecords(target / "tables/default", {manifest.store_id, 3U, {}});
        assert(Child(executable, {"--lineage-lost-child", target.string()}) == 86);
        CatalogConfig config; config.data_dir = target; auto catalog = std::make_shared<TableCatalog>(config);
        auto table = catalog->Find("default"); FeedOptions options; options.after = FeedPosition{fixture.manifest.store_id, 3U};
        auto watch = table->SubscribeFeed(options); const auto resync = watch->Next(std::chrono::seconds(5));
        assert(resync && resync->kind == FeedEntry::Kind::kResync);
        assert(resync->protocol_frame && resync->protocol_frame->find("$32\r\n" + StoreIdHex(fixture.manifest.store_id) + "\r\n:3\r\n") != std::string::npos);
        assert(!table->Acquire()->store().GetBlock(0, 0));
    }
}
} // namespace
int main(int argc, char** argv) {
    if (argc == 3 && std::string_view(argv[1]) == "--lineage-lost-child") {
        CatalogConfig config; config.data_dir = argv[2]; TableCatalog catalog(config);
        auto table = catalog.Find("default"); auto lease = table->Acquire();
        lease->store().SetBlock(0, 0, {{"extra", std::uint64_t{10U}}});
        lease->store().UnsetBlock(0, 0); lease->store().CheckpointForTests(0, 0);
        lease->store().FlushSnapshotGenerationLingerForTests();
        assert(!std::filesystem::exists(ChunkDataPath(lease->store().data_dir(), lease->store().geometry(), {0, 0})));
        assert(!std::filesystem::exists(ChunkWalPath(lease->store().data_dir(), lease->store().geometry(), {0, 0})));
        ExitAbruptly(86);
    }
    if (argc == 5 && std::string_view(argv[1]) == "--restore-child") {
        txn_test::ScopedEnv point(argv[4], "1"); RestoreBackup(argv[2], argv[3]); return 3;
    }
    if (argc == 4 && std::string_view(argv[1]) == "--backup-child") {
        auto record = ReadBackupRecord(argv[2]); txn_test::ScopedEnv point(argv[3], "1"); CompleteBackup(argv[2], record); return 3;
    }
    RestoreCrashes(argv[0]); InterruptedStreamRestore(argv[0]); RestoreIndexCrashes(argv[0]); BackupCrashes(argv[0]); RestoreTool(argv[0]);
    RestoreRevisionTool(argv[0]); RestoreTimeTool(argv[0]); LostPostForkMutation(argv[0]);
    std::cout << "backup/restore crash and tool cases passed\n";
}
