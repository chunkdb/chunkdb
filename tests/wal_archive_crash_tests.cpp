// Abrupt exits at each WAL archive step: a restart ships again, the chain of
// seal records has no fork, and every acknowledged write ends up archived.
#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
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
#include "chunk_store_internal.hpp"
#include "feed_test_utils.hpp"
#include "store_manifest.hpp"
#include "verify.hpp"
#include "wal_archive.hpp"
#include "wal_archive_test_utils.hpp"

namespace {
using namespace chunkdb;

std::atomic<std::uint64_t> retention_clock_ms{100U};

CatalogConfig ArchiveConfig(const std::filesystem::path& root, bool retention) {
    auto config = feed_test::Config(root / "data");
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

int Child(const char* executable, const std::filesystem::path& root, const std::string& point) {
    const auto command = Quote(std::filesystem::absolute(executable).string()) + " --child " + Quote(root.string()) +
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

// The child: commits across two tables with archiving off, two writes, a first pass, a third write, and a pass that stops
// at `point`.
int RunChild(const std::filesystem::path& root, const std::string& point) {
    const bool retention = point.find("RETENTION") != std::string::npos;
    if (retention) SetUnixMillisClockForTests(+[] { return retention_clock_ms.load(); });
    archive_test::CommitAcrossTables(root / "data", 3U);
    TableCatalog catalog(ArchiveConfig(root, retention));
    AwaitFirstPass(catalog);
    const auto table = feed_test::CreateDefault(catalog);
    Write(*table, 0, 0, 11U);
    Write(*table, 4, 0, 22U);
    if (retention) retention_clock_ms.store(200U);
    catalog.RunArchivePass();
    if (retention) {
        for (std::uint32_t value = 1U; value <= 2U; ++value) {
            retention_clock_ms.fetch_add(100U);
            Write(*table, 0, 0, value);
            catalog.RunArchivePass();
        }
    }
    (void)catalog.BackupTo(root / "backup", {});
    Write(*table, 0, 0, 33U);
    AtomicWrite(root / "expected", SerializeVersionClockRecord(Version(*table, 0, 0)), true, true);
    txn_test::ScopedEnv crash(point.c_str(), "1");
    if (retention) retention_clock_ms.store(500U);
    catalog.RunArchivePass();
    return 2;
}

void CrashCase(const char* executable, const char* step) {
    test::ScopedTempDir temporary("chunkdb-wal-archive-crash");
    const auto root = std::filesystem::canonical(temporary.path());
    const std::string point = "CHUNKDB_FAILPOINT_CRASH_ARCHIVE_" + std::string(step) + "_ONCE";
    const bool retention = point.find("RETENTION") != std::string::npos;
    assert(Child(executable, root, point) == 86);
    const auto directory = ReadDataDirManifest(root / "data")->data_dir_id;
    const auto intent_path = root / "data" / kWalArchiveStagingName / "retention";
    std::vector<std::filesystem::path> expired_images;
    if (retention) {
        const auto intent = ParseBackupRecord(LoadFile(intent_path));
        for (const auto& file : intent.files) {
            if (file.relative_path.extension() != ".chk") continue;
            const auto image = root / "archive" / file.relative_path;
            assert(std::filesystem::is_regular_file(image));
            expired_images.push_back(image);
        }
        assert(!expired_images.empty());
    }
    StoreId epoch{};
    std::uint64_t first = 0U, second = 0U;
    if (std::string_view(step) == "AFTER_RECORD_STAGE") {
        auto wrong = ArchiveConfig(root, false);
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
        TableCatalog catalog(ArchiveConfig(root, false));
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
    }
    // The start finished any staged record; none is left behind.
    const auto staged_root = root / "data" / std::string(kWalArchiveStagingName) / WalArchiveDirectoryDirName(directory);
    if (std::filesystem::exists(staged_root))
        for (const auto& entry : std::filesystem::directory_iterator(staged_root))
            assert(!ParseWalArchiveRecordName(entry.path().filename().string()));
    const auto records = Records(root / "archive", directory);
    assert(!records.empty());
    // One chain: every record names the one before it; retention may have
    // removed the first records, never one in the middle.
    for (std::size_t i = 1U; i < records.size(); ++i) assert(records[i].predecessor_ms == records[i - 1U].captured_ms);
    assert(retention || records.front().predecessor_ms == 0U);
    // Each seal, also one shipped again after the crash, names the last commit.
    for (const auto& record : records) assert(record.commits.last_txn == 3U);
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
        for (const auto& entry : std::filesystem::directory_iterator(files))
            assert(!entry.path().filename().string().starts_with("C_1_0."));
    }
    const auto* newest = &records.back().tables.front();
    for (const auto& table : records.back().tables) if (table.epoch == epoch) newest = &table;
    assert(newest->epoch == epoch && newest->revision && *newest->revision >= first);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--child") return RunChild(argv[2], argv[3]);
    const char* steps[] = {"AFTER_STAGE", "AFTER_SHIP", "AFTER_RECORD_STAGE", "AFTER_RECORD_SHIP", "AFTER_CHAIN",
        "RETENTION_AFTER_RECORD"};
    for (const auto* step : steps) CrashCase(argv[0], step);
    std::cout << "wal archive crash passed: 6 steps\n";
    return 0;
}
