// Abrupt exits at each WAL archive step: a restart ships again, the chain of
// seal records has no fork, and every acknowledged write ends up archived.
#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "chunkdb/crc32.hpp"
#include "backup.hpp"
#include "checkpoint.hpp"
#include "child_process.hpp"
#include "chunk_store_internal.hpp"
#include "feature_flags.hpp"
#include "feed_test_utils.hpp"
#include "store_manifest.hpp"
#include "txn_requests.hpp"
#include "verify.hpp"
#include "wal_archive.hpp"
#include "wal_archive_test_utils.hpp"

namespace {
using namespace chunkdb;

std::atomic<std::uint64_t> retention_clock_ms{100U};

// With `synced`, new tables have a shared durability log.
CatalogConfig ArchiveConfig(const std::filesystem::path& root, bool retention, bool synced) {
    auto config = feed_test::Config(root / "data");
    if (synced) config.default_options.durability_mode = DurabilityMode::kFsyncWal;
    config.wal_archive.directory = root / "archive";
    config.wal_archive.interval = std::chrono::hours(24);
    if (retention) config.wal_archive.retention = std::chrono::milliseconds(1);
    return config;
}

std::string Quote(const std::string& text) {
#ifdef _WIN32
    return '"' + text + '"';
#else
    std::string result = "'";
    for (const char c : text) result += c == '\'' ? "'\\''" : std::string(1, c);
    return result + "'";
#endif
}

int Child(const char* executable, const std::filesystem::path& root, const std::string& point, bool synced) {
    const auto command = Quote(std::filesystem::absolute(executable).string()) + (synced ? " --synced-child " : " --child ") + Quote(root.string()) +
        " " + Quote(point);
#ifdef _WIN32
    return std::system(("\"" + command + "\"").c_str());
#else
    const auto result = std::system(command.c_str());
    assert(result != -1 && WIFEXITED(result));
    return WEXITSTATUS(result);
#endif
}

void Write(Table& table, std::int64_t x, std::int64_t y, std::uint32_t value) {
    auto lease = table.Acquire();
    assert(lease);
    lease->store().SetBlockBits(x, y, feed_test::Bits(value));
}

std::uint64_t Version(Table& table, std::int64_t chunk_x, std::int64_t chunk_y) {
    auto lease = table.Acquire();
    assert(lease);
    return lease->store().ReadChunkState(chunk_x, chunk_y).version;
}

void AwaitFirstPass(const TableCatalog& catalog) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (catalog.ArchiveStatus()->last_seal_ms == 0U && !catalog.ArchiveStatus()->error) {
        assert(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}

std::vector<WalArchiveRecord> Records(const std::filesystem::path& archive, const StoreId& directory) {
    std::vector<std::filesystem::path> paths;
    const auto records_dir = archive / WalArchiveDirectoryDirName(directory);
    for (const auto& entry : std::filesystem::directory_iterator(records_dir))
        if (ParseWalArchiveRecordName(entry.path().filename().string())) paths.push_back(entry.path());
    std::sort(paths.begin(), paths.end());
    std::vector<WalArchiveRecord> records;
    for (const auto& path : paths) records.push_back(ParseWalArchiveRecord(LoadFile(path)));
    return records;
}

// Changes the tables `a` and `b` in one commit with an ID.
void CommitWithId(const std::shared_ptr<TableCatalog>& catalog, const std::string& id, std::uint32_t value) {
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    const auto run = [&](const std::string& line, const std::vector<std::optional<std::string>>& parameters = {}) {
        const auto reply = engine.Execute(session, line + "\r\n", parameters);
        test::RequireReply(!reply.empty() && !reply.starts_with("-"), reply, "a reply to " + line);
    };
    run("HELLO 3");
    run("BEGIN ID $1", {id});
    for (const auto* table : {"a", "b"}) run("SET BLOCK 0 0 IN " + std::string(table) + " n = " + std::to_string(value));
    run("COMMIT");
}

// The child: commits across two tables with archiving off, two writes and a commit with an ID, a first pass, a third write
// and another commit with an ID, and a pass that stops at `point`.
int RunChild(const std::filesystem::path& root, const std::string& point, bool synced) {
    const bool retention = point.find("RETENTION") != std::string::npos;
    if (retention) SetUnixMillisClockForTests(+[] { return retention_clock_ms.load(); });
    archive_test::CommitAcrossTables(root / "data", 3U);
    const auto shared = std::make_shared<TableCatalog>(ArchiveConfig(root, retention, synced));
    auto& catalog = *shared;
    AwaitFirstPass(catalog);
    const auto table = feed_test::CreateDefault(catalog);
    assert(((table->Acquire()->store().features().incompat & kFeatureSharedDurabilityLog) != 0U) == synced);
    Write(*table, 0, 0, 11U);
    Write(*table, 4, 0, 22U);
    // The last pass has to prune the seal with this ID, so with retention the
    // commit waits for the seal before the backup.
    if (!retention) CommitWithId(shared, "before", 4U);
    if (retention) retention_clock_ms.store(200U);
    catalog.RunArchivePass();
    if (retention) {
        for (std::uint32_t value = 1U; value <= 2U; ++value) {
            retention_clock_ms.fetch_add(100U);
            Write(*table, 0, 0, value);
            if (value == 1U) CommitWithId(shared, "before", 4U);
            catalog.RunArchivePass();
        }
    }
    (void)catalog.BackupTo(root / "backup", {});
    Write(*table, 0, 0, 33U);
    CommitWithId(shared, "after", 5U);
    AtomicWrite(root / "expected", SerializeVersionClockRecord(Version(*table, 0, 0)), true, true);
    txn_test::ScopedEnv crash(point.c_str(), "1");
    if (retention) retention_clock_ms.store(500U);
    catalog.RunArchivePass();
    return 2;
}

void CrashCase(const char* executable, const char* step, bool synced) {
    test::ScopedTempDir temporary("chunkdb-wal-archive-crash");
    const auto root = std::filesystem::canonical(temporary.path());
    const std::string point = "CHUNKDB_FAILPOINT_CRASH_ARCHIVE_" + std::string(step) + "_ONCE";
    const bool retention = point.find("RETENTION") != std::string::npos;
    assert(Child(executable, root, point, synced) == 86);
    const auto directory = ReadDataDirManifest(root / "data")->data_dir_id;
    const auto intent_path = root / "data" / kWalArchiveStagingName / "retention";
    std::vector<std::filesystem::path> expired_images, expired_ids;
    if (retention) {
        const auto intent = ParseBackupRecord(LoadFile(intent_path));
        for (const auto& file : intent.files) {
            if (file.relative_path.filename().string().starts_with("requests."))
                expired_ids.push_back(root / "archive" / file.relative_path);
            if (file.relative_path.extension() != ".chk") continue;
            const auto image = root / "archive" / file.relative_path;
            assert(std::filesystem::is_regular_file(image));
            expired_images.push_back(image);
        }
        assert(!expired_images.empty() && expired_ids.size() == 1U && std::filesystem::exists(expired_ids.front()));
    }
    StoreId epoch{};
    std::uint64_t first = 0U, second = 0U;
    if (std::string_view(step) == "AFTER_RECORD_STAGE") {
        auto wrong = ArchiveConfig(root, false, synced);
        wrong.wal_archive.directory = root / "other";
        try {
            TableCatalog unexpected(wrong);
            assert(false);
        } catch (const std::runtime_error& error) {
            assert(std::string_view(error.what()).find("destination changed") != std::string_view::npos);
        }
        assert(!std::filesystem::exists(wrong.wal_archive.directory));
        const auto pending_dir = root / "data" / kWalArchiveStagingName / WalArchiveDirectoryDirName(directory);
        const auto pending = Records(root / "data" / kWalArchiveStagingName, directory);
        assert(std::filesystem::is_directory(pending_dir) && pending.size() == 1U);
        bool removed = false;
        for (const auto& table : pending.front().tables) {
            for (const auto& file : table.files) {
                if (!file.name.ends_with(".wal")) continue;
                assert(std::filesystem::exists(root / "data" / kWalArchiveStagingName /
                    WalArchiveTableDirName(table.epoch) / file.name));
                assert(std::filesystem::remove(root / "archive" / WalArchiveTableDirName(table.epoch) / file.name));
                removed = true;
            }
        }
        assert(removed);
    }
    {
        TableCatalog catalog(ArchiveConfig(root, false, synced));
        AwaitFirstPass(catalog);
        const auto table = catalog.Find("default");
        assert(table);
        epoch = table->store_id();
        catalog.RunArchivePass();
        first = Version(*table, 0, 0);
        second = Version(*table, 1, 0);
        std::uint64_t expected = 0;
        assert(TryParseVersionClockRecord(LoadFile(root / "expected"), &expected) && first == expected);
        assert(!catalog.ArchiveStatus()->error);
        const auto restored_dir = root / "restored";
        assert(RestoreArchiveSeal(root / "backup", restored_dir, root / "archive",
            catalog.ArchiveStatus()->last_seal_ms).empty());
        TableCatalog restored(feed_test::Config(restored_dir));
        const auto recovered = restored.Find("default");
        assert(recovered);
        const auto lease = recovered->Acquire();
        assert(lease && lease->store().GetBlockBits(0, 0) == feed_test::Bits(33U));
        assert(((lease->store().features().incompat & kFeatureSharedDurabilityLog) != 0U) == synced);
    }
    if (!retention) {
        // Both commits and their IDs came back. With retention the clock of
        // the child is far behind, so the window has passed for them.
        const auto restored = std::make_shared<TableCatalog>(feed_test::Config(root / "restored"));
        CommandEngine engine(EngineConfig{.require_auth = false}, restored);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        std::uint64_t txn = 4U;
        for (const std::string id : {"before", "after"}) {
            const std::vector<std::optional<std::string>> parameters{id};
            const auto reply = engine.Execute(session, "SHOW COMMIT $1\r\n", parameters);
            test::RequireReply(reply.starts_with("%3\r\n$3\r\ntxn\r\n:" + std::to_string(txn++) + "\r\n"), reply, "the result of " + id);
        }
        for (const auto* table : {"a", "b"}) {
            const auto reply = engine.Execute(session, "GET BLOCK 0 0 FROM " + std::string(table) + "\r\n");
            test::RequireReply(reply == "*1\r\n:5\r\n", reply, "the last commit with an ID");
        }
    }
    // The start finished any staged record; none is left behind, and no ID file.
    const auto staged_root = root / "data" / std::string(kWalArchiveStagingName) / WalArchiveDirectoryDirName(directory);
    if (std::filesystem::exists(staged_root))
        for (const auto& entry : std::filesystem::directory_iterator(staged_root))
            assert(!ParseWalArchiveRecordName(entry.path().filename().string()) &&
                !entry.path().filename().string().starts_with("requests."));
    const auto records = Records(root / "archive", directory);
    assert(!records.empty());
    // One chain: every record names the one before it; retention may have
    // removed the first records, never one in the middle.
    for (std::size_t i = 1U; i < records.size(); ++i) assert(records[i].predecessor_ms == records[i - 1U].captured_ms);
    assert(retention || records.front().predecessor_ms == 0U);
    // Each seal, also one shipped again after the crash, names the last commit,
    // and the chain has the results of both IDs.
    std::set<std::uint64_t> results;
    std::set<std::string> listed_ids;
    for (const auto& record : records) {
        assert(record.commits.last_txn >= 3U && record.commits.last_txn <= 5U);
        for (const auto& file : record.commits.request_files) {
            listed_ids.insert(file.name);
            (void)ReadWalArchiveRequests(root / "archive" / WalArchiveDirectoryDirName(directory), file, directory,
                [&](std::vector<std::uint8_t>&&, CommitGroupDecision&& result) { results.insert(result.txn); });
        }
    }
    for (const auto& entry : std::filesystem::directory_iterator(root / "archive" / WalArchiveDirectoryDirName(directory))) {
        const auto name = entry.path().filename().string();
        assert(!name.starts_with("requests.") || listed_ids.contains(name));
    }
    assert(records.back().commits.last_txn == 5U && records.back().commits.request_txn == 5U);
    assert(results.contains(5U) && results.contains(4U) != retention);
    std::ostringstream findings;
    assert(VerifyWalArchive(root / "archive", findings).errors == 0U);
    // Every listed file is in the archive with its length and CRC, and the
    // segments of each chunk reach its last acknowledged version.
    const auto files = root / "archive" / WalArchiveTableDirName(epoch);
    std::uint64_t last_00 = 0U, last_10 = 0U;
    for (const auto& record : records) {
        for (const auto& table : record.tables) {
            if (table.epoch != epoch) continue;
            for (const auto& file : table.files) {
                const auto bytes = LoadFile(files / file.name);
                assert(bytes.size() == file.size && Crc32(bytes) == file.crc32);
                if (const auto last = WalArchiveSegmentLast(file.name)) {
                    if (file.name.starts_with("C_0_0.")) last_00 = std::max(last_00, *last);
                    if (file.name.starts_with("C_1_0.")) last_10 = std::max(last_10, *last);
                }
            }
        }
    }
    // Retention removes the only segment of chunk (1, 0) once a later record seals past it.
    assert(last_00 == first && (retention || last_10 == second));
    if (retention) {
        assert(!std::filesystem::exists(intent_path));
        for (const auto& image : expired_images) assert(!std::filesystem::exists(image));
        assert(!std::filesystem::exists(expired_ids.front()));
        for (const auto& entry : std::filesystem::directory_iterator(files))
            assert(!entry.path().filename().string().starts_with("C_1_0."));
    }
    const auto* newest = &records.back().tables.front();
    for (const auto& table : records.back().tables) if (table.epoch == epoch) newest = &table;
    assert(newest->epoch == epoch && newest->revision && *newest->revision >= first);
}

// The next append rewrites the file of the results. A crash leaves the old file
// or the new one, and both have every result that the archive does not have.
constexpr std::size_t kLedgerBound = 100U * 1024U;

int RunRewriteChild(const std::filesystem::path& file, const std::string& point) {
    TxnRequestLedger ledger(file, std::chrono::minutes(10), kLedgerBound);
    ledger.SetArchiveFloor(0U);
    const auto commit = [&](std::uint64_t txn) {
        ledger.Begin(archive_test::LargeResult(txn));
        ledger.Append();
    };
    for (std::uint64_t txn = 1U; txn <= 70U; ++txn) commit(txn);
    ledger.SetArchiveFloor(60U);
    const txn_test::ScopedEnv crash(point.c_str(), "1");
    commit(71U);
    return 2;
}

void RewriteCrashCase(const std::string& executable, const std::string& point, std::uint64_t first, std::uint64_t last) {
    test::ScopedTempDir temporary("chunkdb-id-rewrite-crash");
    const auto file = std::filesystem::canonical(temporary.path()) / kTxnRequestsFile;
    test::ChildProcess child(executable,
        {"--rewrite-child", file.string(), "CHUNKDB_FAILPOINT_CRASH_TXN_REQUEST_REWRITE_" + point + "_ONCE"});
    const auto code = child.Wait();
    test::RequireReply(code == 86, child.Output(), "a crash in the rewrite");
    CommitGroupId directory{};
    directory.fill(1U);
    auto expected = first;
    const auto extent = ReadTxnRequests(file, directory,
        [&](std::vector<std::uint8_t>&&, CommitGroupDecision&& result) { assert(result.txn == expected++); });
    assert(extent && extent->bytes == extent->file_bytes && extent->last_txn == last && expected == last + 1U);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--child") return RunChild(argv[2], argv[3], false);
    if (argc == 4 && std::string_view(argv[1]) == "--synced-child") return RunChild(argv[2], argv[3], true);
    if (argc == 4 && std::string_view(argv[1]) == "--rewrite-child") return RunRewriteChild(argv[2], argv[3]);
    const char* steps[] = {"AFTER_STAGE", "AFTER_REQUESTS_STAGE", "AFTER_SHIP", "AFTER_RECORD_STAGE", "AFTER_REQUESTS_SHIP",
        "AFTER_RECORD_SHIP", "AFTER_CHAIN", "RETENTION_AFTER_RECORD"};
    for (const bool synced : {false, true})
        for (const auto* step : steps) CrashCase(argv[0], step, synced);
    const auto executable = std::filesystem::absolute(argv[0]).string();
    RewriteCrashCase(executable, "BEFORE_REPLACE", 1U, 70U);
    RewriteCrashCase(executable, "AFTER_REPLACE", 61U, 71U);
    std::cout << "wal archive crash passed: 8 steps with and without a shared durability log, and 2 rewrites\n";
    return 0;
}
