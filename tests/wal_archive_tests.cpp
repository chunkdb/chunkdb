#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "backup.hpp"
#include "backup_restore_test_utils.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "feed_test_utils.hpp"
#include "feature_flags.hpp"
#include "archive_base_format.hpp"
#include "login_helpers.hpp"
#include "migrations_records.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"
#include "table_stats_test_access.hpp"
#include "txn_block_allocation_guard.hpp"
#include "feed_slot_records.hpp"
#include "feed_slots.hpp"
#include "users.hpp"
#include "verify.hpp"
#include "wal_archive.hpp"
#include "wal_archive_test_utils.hpp"

using namespace chunkdb;
using namespace chunkdb::feed_test;

namespace chunkdb {
struct WalArchiveTestAccess {
    static void AgeSeals(TableCatalog& catalog, std::chrono::milliseconds age) {
        auto& archiver = *catalog.archiver_;
        std::lock_guard lock(archiver.pass_mutex_);
        archiver.last_attempt_ms_ += static_cast<std::uint64_t>(age.count());
    }
    static void Stop(TableCatalog& catalog) { catalog.archiver_->Stop(false); }
    static void SampleUsage(TableCatalog& catalog) {
        auto& archiver = *catalog.archiver_;
        std::lock_guard lock(archiver.pass_mutex_);
        archiver.SampleUsage({});
    }
    static bool CatalogOperationsLocked(TableCatalog& catalog) {
        auto& operations = catalog.operations_mutex_;
        const std::lock_guard lock(operations.mutex_);
        return operations.locked_;
    }
};
}  // namespace chunkdb

namespace {

template <typename Function>
void Throws(Function&& function) {
    bool thrown = false;
    try { function(); } catch (const std::exception&) { thrown = true; }
    assert(thrown);
}

CatalogConfig ArchiveConfig(const std::filesystem::path& data, const std::filesystem::path& archive) {
    auto config = Config(data);
    config.wal_archive.directory = archive;
    config.wal_archive.interval = std::chrono::hours(24);
    return config;
}

#ifndef _WIN32
std::string CopyArchiveCommand(const std::filesystem::path& archive) {
    const auto path = archive.string();
    return "mkdir -p \"" + path + "/$(dirname '%f')\" && cp \"%p\" \"" + path + "/%f\"";
}
#endif

CatalogConfig TimeArchiveConfig(const std::filesystem::path& data, const std::filesystem::path& archive) {
    TableCatalog catalog(Config(data));
    assert(catalog.EnableFeature("wal_archive_time"));
    return ArchiveConfig(data, archive);
}

std::vector<std::filesystem::path> Files(const std::filesystem::path& directory, std::string_view suffix) {
    std::vector<std::filesystem::path> files;
    if (!std::filesystem::exists(directory)) return files;
    for (const auto& entry : std::filesystem::directory_iterator(directory))
        if (entry.path().filename().string().ends_with(suffix)) files.push_back(entry.path());
    std::sort(files.begin(), files.end());
    return files;
}

std::uint64_t TableArchiveBytes(CommandEngine& engine, SessionState& session) {
    const auto reply = engine.Execute(session, "SHOW TABLE STATS default\r\n");
    constexpr std::string_view key = "$17\r\nwal_archive_bytes\r\n:";
    const auto at = reply.find(key);
    assert(reply.starts_with("%22\r\n") && at != std::string::npos);
    assert(reply.ends_with("$17\r\nwal_archive_state\r\n$9\r\navailable\r\n"));
    return std::stoull(reply.substr(at + key.size()));
}

std::vector<WalArchiveRecord> Records(const std::filesystem::path& archive, const StoreId& directory) {
    std::vector<WalArchiveRecord> records;
    for (const auto& path : Files(archive / WalArchiveDirectoryDirName(directory), ""))
        if (ParseWalArchiveRecordName(path.filename().string())) records.push_back(ParseWalArchiveRecord(LoadFile(path)));
    return records;
}

const WalArchiveTableEntry* Entry(const WalArchiveRecord& record, const StoreId& epoch) {
    for (const auto& table : record.tables) if (table.epoch == epoch) return &table;
    return nullptr;
}

void Write(Table& table, std::int64_t x, std::int64_t y, std::uint32_t value) {
    auto lease = table.Acquire();
    assert(lease);
    lease->store().SetBlockBits(x, y, Bits(value));
}

// The worker's first pass runs when the catalog opens; tests that count
// records start after it.
void AwaitFirstPass(const TableCatalog& catalog) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    for (;;) {
        const auto status = catalog.ArchiveStatus();
        assert(status);
        if (status->last_seal_ms != 0U || status->error) return;
        assert(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}

std::uint64_t Completed(Table& table) {
    auto lease = table.Acquire();
    assert(lease);
    return *lease->store().CompletedRevision();
}

// A seal with its body changed, and the coverage and checksum recomputed.
std::vector<std::uint8_t> Resealed(std::vector<std::uint8_t> bytes, const std::function<void(std::vector<std::uint8_t>&)>& change) {
    bytes.resize(bytes.size() - crypto::Sha256Digest{}.size() - 4U);
    change(bytes);
    const auto digest = crypto::Sha256Of(bytes);
    bytes.insert(bytes.end(), digest.begin(), digest.end());
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

std::string ParseError(const std::vector<std::uint8_t>& bytes) {
    try { (void)ParseWalArchiveRecord(bytes); }
    catch (const std::exception& error) { return error.what(); }
    return {};
}

void RecordSections() {
    WalArchiveRecord record{{1U, 2U}, 42U, 41U, "", "", {}};
    record.chain = StoreId{9U};
    record.commits = {7U, 0U, 600'000U, 1U << 26U, {}};
    SetWalArchiveCoverage(record);
    const auto bytes = SerializeWalArchiveRecord(record);
    assert(ParseWalArchiveRecord(bytes) == record);
    // No tables, so the body is the header, two empty names, the table
    // count, the section count and the commits section.
    constexpr std::size_t kSections = 56U + 2U + 4U;
    constexpr std::size_t kCommits = kSections + 4U;
    constexpr std::size_t kCommitsBytes = 8U + 36U;
    assert(bytes.size() == kCommits + kCommitsBytes + 36U && bytes[kSections] == 1U);

    const auto add = [&](std::uint16_t type, std::uint16_t flags) {
        return Resealed(bytes, [&](auto& body) {
            ++body[kSections];
            WriteLe16(body, type);
            WriteLe16(body, flags);
            WriteLe32(body, 3U);
            body.insert(body.end(), {1U, 2U, 3U});
        });
    };
    const auto optional = ParseWalArchiveRecord(add(99U, 0U));
    assert(optional.commits == record.commits && optional.coverage != record.coverage);
    assert(ParseError(add(99U, 1U)).find("unknown required WAL archive section 99") != std::string::npos);
    assert(ParseError(add(99U, 2U)).find("unknown WAL archive section flags") != std::string::npos);
    assert(ParseError(Resealed(bytes, [&](auto& body) {
        ++body[kSections];
        const std::vector<std::uint8_t> commits(body.begin() + static_cast<std::ptrdiff_t>(kCommits), body.end());
        body.insert(body.end(), commits.begin(), commits.end());
    })).find("repeats or weakens its commits section") != std::string::npos);
    assert(ParseError(Resealed(bytes, [&](auto& body) { body[kCommits + 2U] = 0U; }))
        .find("repeats or weakens its commits section") != std::string::npos);
    assert(ParseError(Resealed(bytes, [&](auto& body) {
        body[kSections] = 0U;
        body.resize(kCommits);
    })).find("has no commits section") != std::string::npos);
    assert(ParseError(Resealed(bytes, [&](auto& body) {
        ++body[kCommits + 4U];
        body.push_back(0U);
    })).find("commits section has trailing bytes") != std::string::npos);
    assert(ParseError(Resealed(bytes, [&](auto& body) { body.push_back(0U); }))
        .find("record has trailing bytes") != std::string::npos);
    assert(ParseError(Resealed(bytes, [&](auto& body) { body[kSections] = 255U; }))
        .find("section count exceeds") != std::string::npos);
    assert(ParseError(Resealed(bytes, [&](auto& body) { body[kCommits + 8U + 32U] = 255U; }))
        .find("ID file count exceeds") != std::string::npos);
    for (const std::uint8_t format : {std::uint8_t{3U}, std::uint8_t{4U}, std::uint8_t{5U}, std::uint8_t{7U}}) {
        assert(ParseError(Resealed(bytes, [&](auto& body) { body[4U] = format; })) ==
            "unknown WAL archive seal record format " + std::to_string(format));
    }
    assert(ParseError(Resealed(bytes, [](auto& body) { body[6U] = 2U; })) == "unknown WAL archive seal record flags");
    for (std::size_t size = 0U; size < bytes.size(); ++size)
        Throws([&] { (void)ParseWalArchiveRecord({bytes.begin(), bytes.begin() + static_cast<std::ptrdiff_t>(size)}); });
    for (std::size_t size = 0U; size + 36U < bytes.size(); ++size)
        assert(!ParseError(Resealed(bytes, [&](auto& body) { body.resize(size); })).empty());

    // ID files are named by content and need the transaction they reach.
    const std::vector<std::uint8_t> content{1U, 2U};
    auto listed = record;
    listed.commits.request_txn = 6U;
    listed.commits.request_files = {{WalArchiveContentName("requests", content), content.size(), Crc32(content),
        crypto::Sha256Of(content)}};
    SetWalArchiveCoverage(listed);
    assert(ParseWalArchiveRecord(SerializeWalArchiveRecord(listed)) == listed);
    auto unbound = listed;
    unbound.commits.request_txn = 0U;
    Throws([&] { SetWalArchiveCoverage(unbound); });
    auto misnamed = listed;
    misnamed.commits.request_files.front().digest.front() ^= 1U;
    Throws([&] { SetWalArchiveCoverage(misnamed); });
    auto repeated = listed;
    repeated.commits.request_files.push_back(repeated.commits.request_files.front());
    Throws([&] { SetWalArchiveCoverage(repeated); });
}

void RecordFormat() {
    WalArchiveRecord record{{1U, 2U}, 42U, 41U, WalArchiveContentName("users", {1U}), "", {}};
    record.chain = StoreId{9U};
    const auto manifest = WalArchiveContentName("table.2", {2U}) + ".manifest";
    record.tables.push_back({"world", {3U}, 9U, 40U, 2U, manifest,
        {{"C_0_0.5-9.wal", 100U, 7U}, {"C_0_0.5.base", 80U, 8U}, {manifest, 10U, 9U}},
        WalArchiveTableState::kSealed});
    record.tables.push_back({"", {4U}, std::nullopt, 0U, 0U, "", {{"C_1_0.3-4.wal", 10U, 9U}},
        WalArchiveTableState::kDetached});
    record.tables.push_back({"frozen", {5U}, 5U, 32U, 1U, WalArchiveContentName("table.1", {3U}) + ".manifest", {},
        WalArchiveTableState::kFenced, "lost durability"});
    record.tables.push_back({"busy", {6U}, std::nullopt, 0U, 0U, "", {}, WalArchiveTableState::kBusy});
    record.tables.front().deletion_floor = 3U;
    for (auto& table : record.tables) {
        for (auto& file : table.files) file.digest = crypto::Sha256Of(crypto::Bytes(file.name));
    }
    Throws([&] { (void)SerializeWalArchiveRecord(record); });
    SetWalArchiveCoverage(record);
    const auto bytes = SerializeWalArchiveRecord(record);
    assert(ParseWalArchiveRecord(bytes) == record);
    auto timed = record;
    timed.certified_time_bounds = true;
    Throws([&] { (void)ParseWalArchiveRecord(SerializeWalArchiveRecord(timed)); });
    SetWalArchiveCoverage(timed);
    assert(ParseWalArchiveRecord(SerializeWalArchiveRecord(timed)) == timed);
    auto incomplete = record;
    incomplete.tables.front().files.pop_back();
    Throws([&] { (void)ParseWalArchiveRecord(SerializeWalArchiveRecord(incomplete)); });
    auto unknown_state = bytes;
    const auto first_state = 56U + 1U + record.users.size() + 1U + record.ledger.size() + 4U;
    unknown_state.at(first_state) = 255U;
    unknown_state.resize(unknown_state.size() - 4U);
    WriteLe32(unknown_state, Crc32(unknown_state));
    Throws([&] { (void)ParseWalArchiveRecord(unknown_state); });
    auto damaged = bytes;
    damaged[damaged.size() / 2U] ^= 1U;
    Throws([&] { (void)ParseWalArchiveRecord(damaged); });
    Throws([&] { (void)ParseWalArchiveRecord({bytes.begin(), bytes.end() - 1}); });
    auto repeated = record;
    repeated.tables[1].epoch = repeated.tables[0].epoch;
    Throws([&] { (void)ParseWalArchiveRecord(SerializeWalArchiveRecord(repeated)); });
    auto path = record;
    path.tables[0].files[0].name = "../outside";
    Throws([&] { (void)SerializeWalArchiveRecord(path); });
    auto unordered = record;
    unordered.predecessor_ms = unordered.captured_ms;
    Throws([&] { (void)SerializeWalArchiveRecord(unordered); });
    // A position must be explicitly present to carry its time bound.
    auto bounded = record;
    bounded.tables[1].time_bound_ms = 5U;
    Throws([&] { (void)SerializeWalArchiveRecord(bounded); });

    const StoreId directory{7U, 8U};
    const auto chain = SerializeWalArchiveChain(directory, 42U);
    assert(chain.size() == 36U && ParseWalArchiveChain(chain, directory) == 42U);
    Throws([&] { (void)ParseWalArchiveChain(chain, StoreId{9U}); });
    auto damaged_chain = chain;
    damaged_chain[24] ^= 1U;
    Throws([&] { (void)ParseWalArchiveChain(damaged_chain, directory); });
    auto timed_chain = SerializeWalArchiveChain(directory, 42U, 100U);
    std::uint64_t certified_floor = 0U;
    assert(timed_chain.size() == 44U && ParseWalArchiveChain(timed_chain, directory, &certified_floor) == 42U &&
        certified_floor == 100U);
    timed_chain[32U] ^= 1U;
    Throws([&] { (void)ParseWalArchiveChain(timed_chain, directory); });
    assert(WalArchiveContentName("users", {1U, 2U}).starts_with("users.") && WalArchiveContentName("users", {1U, 2U}).size() == 70U);

    assert(WalArchiveRecordName(42U) == "seal.00000000000000000042");
    assert(ParseWalArchiveRecordName("seal.00000000000000000042") == 42U);
    assert(!ParseWalArchiveRecordName("seal.42") && !ParseWalArchiveRecordName(".seal.00000000000000000042.copy"));
    const StoreId epoch{0xabU, 0x01U};
    assert(ParseWalArchiveTableDirName(WalArchiveTableDirName(epoch)) == epoch);
    assert(!ParseWalArchiveTableDirName("table.AB010000000000000000000000000000"));
    assert(WalArchiveSegmentLast("C_-1_2.5-9.wal") == 9U && WalArchiveSegmentLast("C_-1_-2_3.15-27.wal") == 27U);
    assert(!WalArchiveSegmentLast("C_0_0.5.base") && !WalArchiveSegmentLast("table.1.0000abcd.manifest"));
    assert(ExpandWalArchiveCommand("cp %p dest/%f 100%%", "a b", "t/c") == "cp a b dest/t/c 100%");
}

using ArchiveTree = std::map<std::filesystem::path, std::pair<std::filesystem::file_type, std::vector<std::uint8_t>>>;

ArchiveTree SnapshotTree(const std::filesystem::path& root) {
    ArchiveTree result;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(root)) {
        const auto type = entry.symlink_status().type();
        std::vector<std::uint8_t> bytes;
        if (type == std::filesystem::file_type::regular) bytes = LoadFile(entry.path());
        if (type == std::filesystem::file_type::symlink) {
            const auto target = std::filesystem::read_symlink(entry.path()).generic_string();
            bytes.assign(target.begin(), target.end());
        }
        result.emplace(entry.path().lexically_relative(root), std::pair{type, std::move(bytes)});
    }
    return result;
}

std::vector<std::uint8_t> SealField(std::string_view value, std::size_t width) {
    assert(value.size() <= 255U && (width == 1U || width == 2U));
    std::vector<std::uint8_t> bytes{static_cast<std::uint8_t>(value.size())};
    if (width == 2U) bytes.push_back(0U);
    bytes.insert(bytes.end(), value.begin(), value.end());
    return bytes;
}

std::size_t FindSealField(const std::vector<std::uint8_t>& bytes, std::string_view value, std::size_t width) {
    const auto field = SealField(value, width);
    const auto found = std::search(bytes.begin(), bytes.end(), field.begin(), field.end());
    assert(found != bytes.end());
    return static_cast<std::size_t>(found - bytes.begin());
}

void ReplaceSealField(std::vector<std::uint8_t>& bytes, std::string_view before, std::string_view after, std::size_t width = 1U) {
    const auto offset = FindSealField(bytes, before, width);
    const auto start = bytes.begin() + static_cast<std::ptrdiff_t>(offset);
    const auto field = SealField(after, width);
    const auto at = bytes.erase(start, start + static_cast<std::ptrdiff_t>(width + before.size()));
    bytes.insert(at, field.begin(), field.end());
}

void RejectMalformedArchiveSources() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-input");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive", backup = root / "backup", target = root / "restored";
    const auto outside = root / "outside";
    EnsureDirectoryPathExists(outside, true);
    const std::vector<std::uint8_t> sentinel{1U, 2U, 3U};
    AtomicWrite(outside / "sentinel", sentinel, true, true);
    StoreId directory{};
    std::uint64_t capture = 0U;
    Users users;
    users.secret.fill(7U);
    {
        TableCatalog catalog(ArchiveConfig(data, archive));
        AwaitFirstPass(catalog);
        const auto table = CreateDefault(catalog);
        (void)catalog.Create("another", table->geometry().config(), catalog.default_options());
        directory = ReadDataDirManifest(data)->data_dir_id;
        WriteUsersFile(data, users);
        AtomicWrite(data / kMigrationsFileName, EncodeMigrationRecords(directory, {{"example", 1U, "", "CREATE TABLE default"}}), true, true);
        catalog.RunArchivePass();
        (void)catalog.BackupTo(backup, {});
        WalArchiveTestAccess::AgeSeals(catalog, std::chrono::seconds(1));
        Write(*table, 0, 0, 8U);
        catalog.RunArchivePass();
        capture = catalog.ArchiveStatus()->last_seal_ms;
    }
    const auto records = archive / WalArchiveDirectoryDirName(directory);
    const auto seal_path = records / WalArchiveRecordName(capture);
    const auto valid = LoadFile(seal_path);
    const auto seal = ParseWalArchiveRecord(valid);
    assert(seal.tables.size() == 2U && !seal.users.empty() && !seal.ledger.empty());
    const auto& table = seal.tables.back();
    const auto reject = [&](std::string_view message) {
        const auto before = SnapshotTree(root);
        std::string refusal;
        try { (void)RestoreArchiveSeal(backup, target, archive, capture); }
        catch (const std::exception& error) { refusal = error.what(); }
        assert(refusal.find(message) != std::string::npos);
        std::ostringstream findings;
        assert(VerifyWalArchive(archive, findings).errors != 0U);
        assert(findings.str().find(message) != std::string::npos);
        assert(!std::filesystem::exists(target) && LoadFile(outside / "sentinel") == sentinel);
        assert(SnapshotTree(root) == before);
    };
    const auto reject_record = [&](std::string_view message, const auto& change) {
        auto forged = valid;
        change(forged);
        forged.resize(forged.size() - 4U);
        WriteLe32(forged, Crc32(forged));
        AtomicWrite(seal_path, forged, true, true);
        reject(message);
        AtomicWrite(seal_path, valid, true, true);
    };

    reject_record("invalid WAL archive table name", [&](auto& bytes) { ReplaceSealField(bytes, table.name, "../x"); });
    reject_record("invalid WAL archive file name", [&](auto& bytes) { ReplaceSealField(bytes, table.manifest, "/absolute"); });
    reject_record("invalid WAL archive file name", [&](auto& bytes) { ReplaceSealField(bytes, seal.users, "outside/users"); });
    reject_record("invalid WAL archive file name", [&](auto& bytes) { ReplaceSealField(bytes, seal.ledger, "outside\\ledger"); });
    reject_record("invalid WAL archive metadata name", [&](auto& bytes) { ReplaceSealField(bytes, table.manifest, "table.01." + table.manifest.substr(8U)); });
    reject_record("repeats a table name", [&](auto& bytes) { ReplaceSealField(bytes, table.name, seal.tables.front().name); });
    reject_record("repeats a table epoch", [&](auto& bytes) {
        const auto offset = FindSealField(bytes, table.name, 1U) + 1U + table.name.size();
        std::copy(seal.tables.front().epoch.begin(), seal.tables.front().epoch.end(), bytes.begin() + static_cast<std::ptrdiff_t>(offset));
    });
    const auto segment = std::find_if(table.files.begin(), table.files.end(), [](const auto& file) { return file.name.ends_with(".wal"); });
    const auto descriptor = std::find_if(table.files.begin(), table.files.end(), [](const auto& file) { return file.name.ends_with(".base"); });
    assert(segment != table.files.end() && descriptor != table.files.end());
    reject_record("unknown or noncanonical WAL archive inventory name", [&](auto& bytes) {
        ReplaceSealField(bytes, segment->name, "unrecognized.txt", 2U);
    });
    reject_record("unknown or noncanonical WAL archive inventory name", [&](auto& bytes) {
        ReplaceSealField(bytes, descriptor->name, "C_00" + descriptor->name.substr(3U), 2U);
    });
    reject_record("table count exceeds remaining record bytes", [&](auto& bytes) {
        bytes.at(56U + 1U + seal.users.size() + 1U + seal.ledger.size()) = 255U;
    });
    reject_record("file count exceeds remaining record bytes", [&](auto& bytes) {
        const auto offset = FindSealField(bytes, table.name, 1U) + 1U + table.name.size() + 16U + 24U
            + 1U + table.manifest.size() + 1U + table.reason.size();
        bytes.at(offset) = 255U;
    });

    const auto users_path = records / seal.users;
    const auto encoded = EncodeUsers(users);
    users.secret.fill(8U);
    AtomicWrite(users_path, EncodeUsers(users), true, true);
    reject("WAL archive metadata digest does not match");
    AtomicWrite(users_path, encoded, true, true);

    const auto descriptor_path = archive / WalArchiveTableDirName(table.epoch) / descriptor->name;
    const auto saved_descriptor = LoadFile(descriptor_path);
    ChunkCoord coord{};
    std::uint64_t first = 0U;
    assert(ParseArchiveBaseFileName(descriptor->name, 2U, &coord, &first));
    auto swapped = ParseArchiveBaseDescriptor(saved_descriptor, 2U, table.epoch, coord, first, kMaxChunkImageFileBytes);
    swapped.epoch = NewStoreId();
    const auto replacement = SerializeArchiveBaseDescriptor(swapped, kMaxChunkImageFileBytes);
    assert(Crc32(replacement) == Crc32(saved_descriptor));
    AtomicWrite(descriptor_path, replacement, true, true);
    std::ostringstream swapped_findings;
    assert(VerifyWalArchive(archive, swapped_findings).errors != 0U);
    assert(swapped_findings.str().find("wal_archive_file_invalid") != std::string::npos);
    assert(swapped_findings.str().find("file digest does not match") != std::string::npos);
    AtomicWrite(descriptor_path, saved_descriptor, true, true);

#ifndef _WIN32
    const auto moved_users = outside / "users";
    std::filesystem::rename(users_path, moved_users);
    std::filesystem::create_symlink(moved_users, users_path);
    reject("invalid backup source file");
    std::filesystem::remove(users_path);
    std::filesystem::rename(moved_users, users_path);

    const auto table_dir = archive / WalArchiveTableDirName(table.epoch);
    const auto wal_path = table_dir / segment->name;
    const auto moved_wal = outside / "wal";
    std::filesystem::rename(wal_path, moved_wal);
    std::filesystem::create_symlink(moved_wal, wal_path);
    reject("invalid backup source file");
    std::filesystem::remove(wal_path);
    std::filesystem::rename(moved_wal, wal_path);

    const auto moved_table = outside / "table";
    std::filesystem::rename(table_dir, moved_table);
    std::filesystem::create_directory_symlink(moved_table, table_dir);
    reject("not a safe directory");
    std::filesystem::remove(table_dir);
    std::filesystem::rename(moved_table, table_dir);

    const auto moved_records = outside / "records";
    std::filesystem::rename(records, moved_records);
    std::filesystem::create_directory_symlink(moved_records, records);
    reject("not a safe directory");
    std::filesystem::remove(records);
    std::filesystem::rename(moved_records, records);

    const auto alias = root / "archive-alias";
    std::filesystem::create_directory_symlink(archive, alias);
    std::ostringstream findings;
    assert(VerifyWalArchive(alias, findings).errors == 0U);
    assert(RestoreArchiveSeal(backup, target, alias, capture).empty());
#endif
}

void Configuration() {
    WalArchiveConfig both{.directory = "a", .command = "cp %p b"};
    Throws([&] { RequireValidWalArchiveConfig(both); });
    Throws([&] { RequireValidWalArchiveConfig({.command = "cp file b/%f"}); });
    Throws([&] { RequireValidWalArchiveConfig({.command = "cp %p b/%x"}); });
    Throws([&] { RequireValidWalArchiveConfig({.command = "cp %p b/%f", .retention = std::chrono::hours(1)}); });
    Throws([&] { RequireValidWalArchiveConfig({.directory = "a", .interval = std::chrono::milliseconds(50)}); });
    RequireValidWalArchiveConfig({.directory = "a", .retention = std::chrono::hours(1)});
    RequireValidWalArchiveConfig({.command = "cp %p b/%f"});

    test::ScopedTempDir temporary("chunkdb-wal-archive-config");
    const auto root = std::filesystem::canonical(temporary.path());
    { TableCatalog catalog(Config(root / "data")); }
    auto read_only = ArchiveConfig(root / "data", root / "archive");
    read_only.access_mode = AccessMode::kReadOnly;
    Throws([&] { TableCatalog catalog(read_only); });
    Throws([&] { TableCatalog catalog(ArchiveConfig(root / "data", root / "data" / "archive")); });
}

void DirectoryArchive() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-dir");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    StoreId epoch{}, directory{};
    {
        TableCatalog catalog(ArchiveConfig(data, archive));
        AwaitFirstPass(catalog);
        const auto table = CreateDefault(catalog);
        epoch = table->store_id();
        directory = ReadDataDirManifest(data)->data_dir_id;
        Write(*table, 0, 0, 1U);
        Write(*table, 40, 40, 2U);
        const auto first = Completed(*table);
        catalog.RunArchivePass();
        const auto records = Records(archive, directory);
        assert(!records.empty());
        const auto* entry = Entry(records.back(), epoch);
        assert(entry && entry->name == "default" && entry->revision == first && entry->schema_version == 1U);
        const auto files = archive / WalArchiveTableDirName(epoch);
        for (const auto& record : records) {
            if (const auto* listed = Entry(record, epoch)) {
                for (const auto& file : listed->files) {
                    const auto bytes = LoadFile(files / file.name);
                    assert(bytes.size() == file.size && Crc32(bytes) == file.crc32);
                }
            }
        }
        // Both chunks are sealed and shipped; nothing stays staged or archived locally.
        assert(Files(files, ".wal").size() == 2U && Files(files, ".base").size() == 2U);
        assert(Files(files, ".manifest").size() == 1U);
        assert(Files(data / "tables/default" / kFeedArchiveDirName, ".wal").empty());
        assert(!std::filesystem::exists(data / std::string(kWalArchiveStagingName) / WalArchiveTableDirName(epoch)));

        catalog.ChangeColumns("default", [](const TableSchema& schema) {
            return AddColumn(schema, {.id = 0U, .name = "note", .type = {ColumnKind::kBytes, 16U},
                .nullable = true, .default_value = {}});
        });
        {
            // Bit-string writes need a table with one bits column; this one now has two.
            auto lease = table->Acquire();
            assert(lease);
            lease->store().SetBlock(0, 0, {{"note", BytesValue{{1U}}}});
        }
        const auto second = Completed(*table);
        assert(second > first);
        catalog.RunArchivePass();
        const auto latest = Records(archive, directory);
        entry = Entry(latest.back(), epoch);
        assert(entry && entry->revision == second && entry->schema_version == 2U);
        assert(Files(files, ".manifest").size() == 2U);
        // The chunk's two segments follow each other without overlap.
        std::vector<std::uint64_t> lasts;
        for (const auto& segment : Files(files, ".wal")) {
            const auto name = segment.filename().string();
            if (name.starts_with("C_0_0.")) lasts.push_back(*WalArchiveSegmentLast(name));
        }
        assert(lasts.size() == 2U && lasts[0] < lasts[1] && lasts[1] == second);
        const auto status = catalog.ArchiveStatus();
        assert(status && status->mode == "dir" && !status->error && status->tables.size() == 1U &&
            status->tables[0].name == "default" && status->tables[0].revision == second);
    }
    const auto before = Records(archive, directory).size();
    {
        // A restart stages the manifest again; equal bytes ship under the same name.
        TableCatalog catalog(ArchiveConfig(data, archive));
        catalog.RunArchivePass();
        assert(Files(archive / WalArchiveTableDirName(epoch), ".manifest").size() >= 2U);
        assert(!catalog.ArchiveStatus()->error);
    }
    assert(Records(archive, directory).size() > before);
}

void EmptyReadsDoNotAllocateWalPrefixes() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-empty-read");
    const auto root = std::filesystem::canonical(temporary.path());
    auto config = ArchiveConfig(root / "data", root / "archive");
    config.max_loaded_chunks = 4U;
    TableCatalog catalog(config);
    AwaitFirstPass(catalog);
    const auto table = CreateDefault(catalog);
    {
        const auto lease = table->Acquire();
        assert(lease);
        for (std::int64_t x = 0; x < 64; x += 4)
            (void)lease->store().GetBlockBits(x, 0);
    }
    assert(FeedSlotTestAccess::PrefixEntries(*table) == 0U);
    Write(*table, 0, 0, 1U);
    catalog.RunArchivePass();
    assert(!catalog.ArchiveStatus()->error);
    assert(Files(root / "archive" / WalArchiveTableDirName(table->store_id()), ".wal").size() == 1U);
}

void ChangedMetadata() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-metadata");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    TableCatalog catalog(ArchiveConfig(data, archive));
    AwaitFirstPass(catalog);
    const auto table = CreateDefault(catalog);
    const auto directory = ReadDataDirManifest(data)->data_dir_id;
    const auto records_dir = archive / WalArchiveDirectoryDirName(directory);
    const auto table_dir = archive / WalArchiveTableDirName(table->store_id());
    Users users;
    users.secret.fill(7U);
    WriteUsersFile(data, users);
    const auto ledger_path = data / std::string(kMigrationsFileName);
    std::vector<MigrationRecord> migrations{{"create_default", 1U, "", "CREATE TABLE default"}};
    AtomicWrite(ledger_path, EncodeMigrationRecords(directory, migrations), true, true);
    catalog.RunArchivePass();
    const auto first = Records(archive, directory).back();

    users.secret.fill(8U);
    WriteUsersFile(data, users);
    migrations[0].applied_ms = 2U;
    const auto ledger = EncodeMigrationRecords(directory, migrations);
    AtomicWrite(ledger_path, ledger, true, true);
    TableOptionsUpdate options;
    options.checkpoint_update_interval = 200U;
    catalog.SetOptions("default", options);
    catalog.RunArchivePass();
    const auto second = Records(archive, directory).back();
    assert(first.users != second.users && first.ledger != second.ledger);
    assert(LoadFile(records_dir / second.users) == EncodeUsers(users));
    assert(LoadFile(records_dir / second.ledger) == ledger);
    const auto* before = Entry(first, table->store_id());
    const auto* after = Entry(second, table->store_id());
    assert(before && after && before->schema_version == after->schema_version && before->manifest != after->manifest);
    assert(LoadFile(table_dir / after->manifest) == LoadFile(StoreManifestPath(data / "tables/default")));
}

void ExistingArchiveFileMustMatch() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-existing-file");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    StoreId directory{};
    Users users;
    users.secret.fill(7U);
    {
        TableCatalog catalog(Config(data));
        directory = ReadDataDirManifest(data)->data_dir_id;
        WriteUsersFile(data, users);
    }
    const auto expected = EncodeUsers(users);
    users.secret.fill(8U);
    const auto different = EncodeUsers(users);
    assert(expected != different && expected.size() == different.size() && Crc32(expected) == Crc32(different));
    const auto target = archive / WalArchiveDirectoryDirName(directory) / WalArchiveContentName("users", expected);
    AtomicWrite(target, different, true, true);
    TableCatalog catalog(ArchiveConfig(data, archive));
    AwaitFirstPass(catalog);
    Throws([&] { catalog.RunArchivePass(); });
    assert(Records(archive, directory).empty() && LoadFile(target) == different);
}

void RetrySyncsExistingArchiveFiles() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-retry-sync");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    TableCatalog catalog(ArchiveConfig(data, archive));
    AwaitFirstPass(catalog);
    const auto table = CreateDefault(catalog);
    const auto last = catalog.ArchiveStatus()->last_seal_ms;
    const auto target = archive / WalArchiveTableDirName(table->store_id());
    Write(*table, 0, 0, 1U);
    bool parent_failed = false;
    bool parent_resynced = false;
    bool interrupted = false;
    bool resynced = false;
    SetDirectorySyncObserverForTests([&](const auto& directory) {
        if (!parent_failed && directory == archive && std::filesystem::exists(target)) {
            parent_failed = true;
            throw std::runtime_error("interrupt archive table directory publication");
        }
        if (parent_failed && directory == archive) parent_resynced = true;
        if (directory != target || Files(target, ".wal").empty() || Files(target, ".base").empty()) return;
        if (!interrupted) {
            interrupted = true;
            throw std::runtime_error("interrupt archive publication after its final file rename");
        }
        resynced = true;
    });
    Throws([&] { catalog.RunArchivePass(); });
    assert(parent_failed && catalog.ArchiveStatus()->last_seal_ms == last);
    Throws([&] { catalog.RunArchivePass(); });
    assert(interrupted && catalog.ArchiveStatus()->last_seal_ms == last);
    assert(parent_resynced);
    assert(catalog.ArchiveStatus()->staged_bytes > 0U);
    catalog.RunArchivePass();
    SetDirectorySyncObserverForTests({});
    assert(resynced && catalog.ArchiveStatus()->last_seal_ms > last && !catalog.ArchiveStatus()->error);
    assert(catalog.ArchiveStatus()->staged_bytes == 0U);
}

void CheckRestoredHealthy(const std::filesystem::path& target, std::uint32_t value) {
    TableCatalog restored(Config(target));
    assert(!restored.Find("default"));
    const auto table = restored.Find("healthy");
    assert(table);
    const auto lease = table->Acquire();
    assert(lease && lease->store().GetBlockBits(0, 0) == Bits(value));
}

void RestoreTableCreatedAfterBackupWithOwner() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-restore-new-table");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive", backup = root / "backup", target = root / "restored";
    TableCatalog catalog(ArchiveConfig(data, archive));
    AwaitFirstPass(catalog);
    const auto table = CreateDefault(catalog);
    catalog.RunArchivePass();
    const auto manifest = ReadDataDirManifest(data);
    assert(manifest && manifest->commit_owner);
    (void)catalog.BackupTo(backup, {});

    const auto later = catalog.Create("later", table->geometry().config(), catalog.default_options());
    Write(*later, 0, 0, 5U);
    catalog.RunArchivePass();
    const auto seal = Records(archive, manifest->data_dir_id).back();
    const auto* entry = Entry(seal, later->store_id());
    assert(entry && entry->state == WalArchiveTableState::kSealed);
    const auto stream = root / "backup.ckstream";
    AtomicWrite(stream, {'C', 'K', 'S', 'T'}, true, true);
    try {
        (void)RestoreArchiveSeal(stream, target, archive, seal.captured_ms);
        assert(false);
    } catch (const std::invalid_argument& error) {
        assert(std::string_view(error.what()).find("directory backup from BACKUP TO") != std::string_view::npos);
    }
    assert(!std::filesystem::exists(target));
    assert(RestoreArchiveSeal(backup, target, archive, seal.captured_ms).empty());

    TableCatalog restored(Config(target));
    const auto restored_manifest = ReadDataDirManifest(target);
    assert(restored_manifest && restored_manifest->commit_owner &&
        restored_manifest->commit_owner->owner_id != manifest->commit_owner->owner_id);
    const auto restored_later = restored.Find("later");
    assert(restored_later && restored_later->store_id() != later->store_id());
    const auto lease = restored_later->Acquire();
    assert(lease && lease->store().GetBlockBits(0, 0) == Bits(5U));
}

void RestoreChainSelection() {
    const std::map<std::uint64_t, std::uint64_t> seals{{10U, 2U}, {20U, 10U}, {31U, 20U}};
    assert((WalArchiveRestoreChain(seals, 10U) == std::vector<std::uint64_t>{10U, 20U, 31U}));
    assert((WalArchiveRestoreChain(seals, 20U, 20U) == std::vector<std::uint64_t>{20U}));
    Throws([&] { (void)WalArchiveRestoreChain(seals, 2U); });
    Throws([&] { (void)WalArchiveRestoreChain(seals, 20U, 10U); });
    Throws([] { (void)WalArchiveRestoreChain({{10U, 0U}, {31U, 20U}}, 10U); });
    Throws([] { (void)WalArchiveRestoreChain({{10U, 0U}, {20U, 10U}, {31U, 10U}}, 10U); });
    Throws([] { (void)WalArchiveRestoreChain({{10U, 0U}, {20U, 10U}, {31U, 0U}}, 10U); });
}

void RestoreRevisionSelection() {
    const std::array positions{WalArchiveRevisionSeal{10U, 0U}, WalArchiveRevisionSeal{20U, 5U},
        WalArchiveRevisionSeal{30U, 5U}, WalArchiveRevisionSeal{60U, 9U}};
    assert(SelectWalArchiveRevision(positions, "world", 0U, 0U).captured_ms == 10U);
    assert(SelectWalArchiveRevision(positions, "world", 3U, 3U).captured_ms == 20U);
    assert(SelectWalArchiveRevision(positions, "world", 3U, 5U).captured_ms == 20U);
    assert(SelectWalArchiveRevision(positions, "world", 3U, 6U).captured_ms == 60U);
    assert(SelectWalArchiveRevision(positions, "world", 3U, 9U).captured_ms == 60U);
    Throws([&] { (void)SelectWalArchiveRevision(positions, "world", 3U, 2U); });
    Throws([&] { (void)SelectWalArchiveRevision(positions, "world", 3U, 10U); });
    Throws([&] { (void)SelectWalArchiveRevision(positions, "world", 10U, 10U); });
    Throws([] { (void)SelectWalArchiveRevision({}, "world", 0U, 0U); });
    const std::array decreasing{WalArchiveRevisionSeal{10U, 5U}, WalArchiveRevisionSeal{20U, 4U}};
    Throws([&] { (void)SelectWalArchiveRevision(decreasing, "world", 3U, 3U); });
}

struct RevisionArchiveFixture {
    test::ScopedTempDir temporary{"chunkdb-wal-archive-revision"};
    std::filesystem::path root = std::filesystem::canonical(temporary.path());
    std::filesystem::path data = root / "data", archive = root / "archive", backup = root / "backup";
    TableCatalog catalog;
    std::shared_ptr<Table> table{};
    StoreId directory{};

    explicit RevisionArchiveFixture(bool time = false)
        : catalog(time ? TimeArchiveConfig(data, archive) : ArchiveConfig(data, archive)) {
        WalArchiveTestAccess::Stop(catalog);
        table = CreateDefault(catalog);
        directory = ReadDataDirManifest(data)->data_dir_id;
        Write(*table, 0, 0, 1U);
        catalog.RunArchivePass();
    }
};

void ArchiveStagingRetryKeepsOriginalsUntilParentSync() {
    RevisionArchiveFixture fixture;
    (void)fixture.catalog.BackupTo(fixture.backup, {});
    const auto held = fixture.root / "offline-archive";
    std::filesystem::rename(fixture.archive, held);
    Write(*fixture.table, 0, 0, 2U);
    const auto staging = fixture.data / kWalArchiveStagingName;
    const auto staged_table = staging / WalArchiveTableDirName(fixture.table->store_id());
    const auto feed = fixture.data / "tables/default" / kFeedArchiveDirName;
    unsigned interrupted = 0U;
    SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == staging && std::filesystem::exists(staged_table)) {
            ++interrupted;
            throw std::runtime_error("interrupt WAL staging parent sync");
        }
    });
    for (const auto attempt : {1U, 2U}) {
        Throws([&] { fixture.catalog.RunArchivePass(); });
        assert(interrupted == attempt);
        for (const auto suffix : {".wal", ".base", ".chk"}) assert(Files(feed, suffix).size() == 1U);
    }
    SetDirectorySyncObserverForTests({});
    Throws([&] { fixture.catalog.RunArchivePass(); }); // Destination remains unavailable.
    assert(Files(feed, ".wal").empty() && Files(staged_table, ".wal").size() == 1U);
    std::filesystem::rename(held, fixture.archive);
    fixture.catalog.RunArchivePass();
    const auto target = fixture.root / "restored";
    const auto latest = Completed(*fixture.table);
    assert(RestoreArchiveRevision(fixture.backup, target, fixture.archive, latest).revision == latest);
    TableCatalog restored(Config(target));
    assert(restored.Require("default")->Acquire()->store().GetBlockBits(0, 0) == Bits(2U));
}

void ArchiveCleanupKeepsRetryRecord() {
    RevisionArchiveFixture fixture;
    Write(*fixture.table, 0, 0, 2U);
    const auto staging = fixture.data / kWalArchiveStagingName;
    const auto relative = WalArchiveTableDirName(fixture.table->store_id());
    const auto directory = staging / relative;
    const auto feed = fixture.data / "tables/default" / kFeedArchiveDirName;
    bool interrupted = false;
    SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == staging && !std::filesystem::exists(directory) && !Records(staging, fixture.directory).empty()) {
            interrupted = true;
            throw std::runtime_error("interrupt archive cleanup parent sync");
        }
    });
    Throws([&] { fixture.catalog.RunArchivePass(); });
    SetDirectorySyncObserverForTests({});
    const auto pending = Records(staging, fixture.directory);
    assert(interrupted && pending.size() == 1U && Files(feed, ".wal").empty() && Files(feed, ".base").empty());
    // Simulate only the WAL unlink rolling back. No feed copy remains
    // from which a later pass could recreate the missing descriptor.
    std::filesystem::create_directory(directory);
    for (const auto& file : pending.front().tables.front().files) {
        if (file.name.ends_with(".wal"))
            std::filesystem::copy_file(fixture.archive / relative / file.name, directory / file.name);
    }
    assert(Files(directory, ".wal").size() == 1U && Files(directory, ".base").empty());
    const auto other = directory / ".unrelated";
    AtomicWrite(other, {1U}, true, true);
    bool synced = false;
    SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == directory && Files(directory, ".wal").empty()) {
            assert(!Records(staging, fixture.directory).empty());
            synced = true;
            throw std::runtime_error("interrupt surviving epoch directory sync");
        }
    });
    Throws([&] { fixture.catalog.RunArchivePass(); });
    SetDirectorySyncObserverForTests({});
    assert(synced && Records(staging, fixture.directory).size() == 1U);
    std::filesystem::remove(other);
    fixture.catalog.RunArchivePass();
    assert(!fixture.catalog.ArchiveStatus()->error && Records(staging, fixture.directory).empty());
    assert(!std::filesystem::exists(directory));
}

void ExactSealChecksDeletionFloor() {
    RevisionArchiveFixture fixture;
    fixture.table->Acquire()->store().UnsetBlock(0, 0);
    fixture.catalog.RunArchivePass();
    const auto deletion = fixture.catalog.BackupTo(fixture.backup, {}).tables.front().revision;
    assert(fixture.catalog.CompactTombstones("default", deletion + 1U) == deletion);
    fixture.catalog.RunArchivePass();
    const auto selected = Records(fixture.archive, fixture.directory).back();
    const auto* entry = Entry(selected, fixture.table->store_id());
    assert(entry && entry->deletion_floor == deletion);
    const auto target = fixture.root / "restored";
    std::string error;
    try { (void)RestoreArchiveSeal(fixture.backup, target, fixture.archive, selected.captured_ms); }
    catch (const std::runtime_error& failure) { error = failure.what(); }
    assert(error.find("tombstone compaction boundary differs") != std::string::npos);
}

void ArchiveRejectsDamagedSegment() {
    RevisionArchiveFixture fixture;
    (void)fixture.catalog.BackupTo(fixture.backup, {});
    Write(*fixture.table, 0, 0, 2U);
    fixture.table->Acquire()->store().CheckpointForTests(0, 0);
    const auto feed = fixture.data / "tables/default" / kFeedArchiveDirName;
    const auto segments = Files(feed, ".wal");
    assert(segments.size() == 1U);
    const auto name = segments.front().filename();
    const auto directory = WalArchiveTableDirName(fixture.table->store_id());
    const auto staged = fixture.data / kWalArchiveStagingName / directory / name;
    const auto original = LoadFile(segments.front());
    auto damaged = original;
    damaged.at(damaged.size() - kWalFrameTrailerSize - 1U) ^= 1U;
    AtomicWrite(segments.front(), damaged, true, true);
    const auto prior = Records(fixture.archive, fixture.directory);
    const auto rejected = [&] {
        Throws([&] { fixture.catalog.RunArchivePass(); });
        const auto error = fixture.catalog.ArchiveStatus()->error;
        assert(error && error->find(name.string()) != std::string::npos);
        assert(Records(fixture.archive, fixture.directory) == prior);
        assert(!std::filesystem::exists(fixture.archive / directory / name));
    };
    rejected();
    assert(LoadFile(staged) == damaged);
    // Retry a staged segment with a valid frame followed by an incomplete tail.
    auto extended = original;
    extended.push_back(0U);
    AtomicWrite(staged, extended, true, true);
    rejected();
    // Intact frames and checksums still need to belong to this epoch, chunk and range.
    const auto manifest = *ReadStoreManifest(fixture.data / "tables/default");
    AtomicWrite(staged, RewriteWalStoreId(original, {0, 0}, manifest.store_id, NewStoreId(), manifest.features, 2U), true, true);
    rejected();
    auto misplaced = original;
    const auto header = BuildWalHeader({1, 0}, manifest.store_id, manifest.features);
    std::copy(header.begin(), header.end(), misplaced.begin());
    AtomicWrite(staged, misplaced, true, true);
    rejected();
    const auto previous = Files(fixture.archive / directory, ".wal");
    assert(previous.size() == 1U && previous.front().filename() != name);
    AtomicWrite(staged, LoadFile(previous.front()), true, true);
    rejected();
    AtomicWrite(staged, original, true, true);
    fixture.catalog.RunArchivePass();
    const auto latest = Completed(*fixture.table);
    assert(RestoreArchiveRevision(fixture.backup, fixture.root / "restored", fixture.archive, latest).revision == latest);
    TableCatalog restored(Config(fixture.root / "restored"));
    assert(restored.Require("default")->Acquire()->store().GetBlockBits(0, 0) == Bits(2U));
}

void ArchiveRequiresPinnedReplayImage() {
    RevisionArchiveFixture fixture;
    Write(*fixture.table, 0, 0, 2U);
    std::filesystem::path feed;
    {
        const auto lease = fixture.table->Acquire();
        lease->store().CheckpointForTests(0, 0);
        feed = lease->store().data_dir() / kFeedArchiveDirName;
    }
    const auto images = Files(feed, ".chk");
    assert(images.size() == 1U);
    const auto image = images.front(), held = fixture.root / "held-base";
    std::filesystem::rename(image, held);
    const auto prior = Records(fixture.archive, fixture.directory).back().captured_ms;
    Throws([&] { fixture.catalog.RunArchivePass(); });
    const auto failed = Records(fixture.archive, fixture.directory).back();
    const auto* failed_table = Entry(failed, fixture.table->store_id());
    assert(failed.captured_ms == prior || (failed_table && failed_table->state != WalArchiveTableState::kSealed));
    assert(Files(feed, ".wal").size() == 1U && Files(feed, ".base").size() == 1U);
    std::filesystem::rename(held, image);
    fixture.catalog.RunArchivePass();
    std::ostringstream healthy;
    assert(VerifyWalArchive(fixture.archive, healthy).errors == 0U);
    auto published = Records(fixture.archive, fixture.directory).back();
    bool removed = false;
    for (auto& table : published.tables)
        removed |= std::erase_if(table.files, [&](const auto& file) { return file.name == image.filename().string(); }) != 0U;
    assert(removed);
    SetWalArchiveCoverage(published);
    AtomicWrite(fixture.archive / WalArchiveDirectoryDirName(fixture.directory) / WalArchiveRecordName(published.captured_ms),
        SerializeWalArchiveRecord(published), true, true);
    std::ostringstream findings;
    assert(VerifyWalArchive(fixture.archive, findings).errors != 0U);
    assert(findings.str().find("archive does not list the pinned base image") != std::string::npos);
}

void ArchiveCaptureSerializesCatalogChanges() {
    RevisionArchiveFixture fixture(true);
    const auto users = test::MakeUsers(fixture.data, "admin", "archive-password");
    users->Create("reader", users->Find("admin")->verifier, false);
    const auto create_and_grant = [&] {
        fixture.catalog.Create("fresh", txn_test::Config({}).geometry, {});
        fixture.catalog.ChangeGrants([&] { users->Grant("reader", "fresh", Right::kWrite); });
    };
    struct AtTableList final : BackupTestHook {
        std::function<void()> check;
        void Run(Point point, std::string_view, std::uint64_t) override {
            if (point == Point::kAfterArchiveTableList) check();
        }
    } hook;
    bool checked = false;
    hook.check = [&] {
        checked = true;
        const auto admitted = std::async(std::launch::async, [&] {
            if (WalArchiveTestAccess::CatalogOperationsLocked(fixture.catalog)) return false;
            create_and_grant();
            return true;
        }).get();
        assert(!admitted);
    };
    fixture.catalog.SetBackupHookForTests(&hook);
    fixture.catalog.RunArchivePass();
    fixture.catalog.SetBackupHookForTests(nullptr);
    assert(checked);
    create_and_grant();
    fixture.catalog.RunArchivePass();
    const auto records = Records(fixture.archive, fixture.directory);
    const auto read_users = [&](const auto& seal) {
        return DecodeUsers(ReadWalArchiveMetadata(fixture.archive / WalArchiveDirectoryDirName(fixture.directory),
            seal.users, "users", "", kMaxUsersFileBytes));
    };
    const auto& before = records.at(records.size() - 2U);
    const auto& after = records.back();
    assert(before.certified_time_bounds && after.certified_time_bounds);
    const auto has_fresh = [](const auto& seal) {
        return std::any_of(seal.tables.begin(), seal.tables.end(), [](const auto& entry) { return entry.name == "fresh"; });
    };
    assert(!has_fresh(before) && RightOn(read_users(before).users.at("reader"), "fresh") != Right::kWrite);
    assert(has_fresh(after) && RightOn(read_users(after).users.at("reader"), "fresh") == Right::kWrite);
}

// Seals of older formats are not read, so a chain that an older build left
// ends at the next start with archiving.
void OldSessionStartsNewChain(const CatalogConfig& config, const std::filesystem::path& archive) {
    const auto staging = config.data_dir / kWalArchiveStagingName;
    const auto session = staging / "session";
    {
        TableCatalog catalog(config);
        WalArchiveTestAccess::Stop(catalog);
        (void)CreateDefault(catalog);
        catalog.RunArchivePass();
    }
    const auto directory = ReadDataDirManifest(config.data_dir)->data_dir_id;
    const auto current = LoadFile(session);
    assert(std::vector<std::uint8_t>(current.end() - 8, current.end() - 4) == (std::vector<std::uint8_t>{'C', 'K', 'A', '6'}));
    const auto old_record = Records(archive, directory).back();
    auto old_seal = Resealed(SerializeWalArchiveRecord(old_record), [](auto& body) { body[4U] = 5U; });
    for (const bool tagged : {true, false}) {
        auto old = LoadFile(session);
        old.resize(old.size() - 8U);
        if (tagged) old.insert(old.end(), {'C', 'K', 'A', '4'});
        WriteLe32(old, Crc32(old));
        AtomicWrite(session, old, true, true);
        // An interrupted pass of the older build left its seal and a link.
        const auto staged_seal = staging / WalArchiveDirectoryDirName(directory) / WalArchiveRecordName(old_record.captured_ms + 1U);
        const auto staged_table = staging / WalArchiveTableDirName(NewStoreId());
        for (const auto& parent : {staged_seal.parent_path(), staged_table}) EnsureDirectoryPathExists(parent, true);
        AtomicWrite(staged_seal, old_seal, true, true);
        AtomicWrite(staged_table / "C_0_0.1-1.wal", {1U}, true, true);
        AtomicWrite(staging / "last", old_seal, true, true);

        TableCatalog catalog(config);
        WalArchiveTestAccess::Stop(catalog);
        assert(!std::filesystem::exists(staged_seal) && !std::filesystem::exists(staged_table));
        catalog.RunArchivePass();
        assert(!catalog.ArchiveStatus()->error);
        const auto records = Records(archive, directory);
        const auto started = std::find_if(records.begin(), records.end(),
            [&](const auto& record) { return record.chain == records.back().chain; });
        const auto next = LoadFile(session);
        assert(next.size() == current.size() && std::equal(next.end() - 8, next.end() - 4, current.end() - 8));
        assert(records.back().chain != old_record.chain && started->predecessor_ms == 0U);
        assert(std::equal(records.back().chain.begin(), records.back().chain.end(), next.begin()));
    }
}

// A restore reads every seal of a directory to find its chain.
void NewChainRefusesOldSeals() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-old-seals");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    StoreId directory{};
    {
        TableCatalog catalog(Config(data));
        (void)CreateDefault(catalog);
        directory = ReadDataDirManifest(data)->data_dir_id;
    }
    WalArchiveRecord old{directory, 1U, 0U, "", "", {}};
    old.chain = NewStoreId();
    SetWalArchiveCoverage(old);
    const auto seals = archive / WalArchiveDirectoryDirName(directory);
    EnsureDirectoryPathExists(seals, true);
    const auto path = seals / WalArchiveRecordName(old.captured_ms);
    AtomicWrite(path, Resealed(SerializeWalArchiveRecord(old), [](auto& body) { body[4U] = 5U; }), true, true);
    TableCatalog catalog(ArchiveConfig(data, archive));
    WalArchiveTestAccess::Stop(catalog);
    Throws([&] { catalog.RunArchivePass(); });
    const auto error = catalog.ArchiveStatus()->error;
    assert(error && error->find("holds a seal of format 5") != std::string::npos);
    assert(Files(seals, "").size() == 1U && catalog.ArchiveStatus()->last_seal_ms == 0U);
    assert(std::filesystem::remove(path));
    catalog.RunArchivePass();
    assert(!catalog.ArchiveStatus()->error && Records(archive, directory).size() == 1U);
}

void SealRecordsLastTransaction() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-last-txn");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    archive_test::CommitAcrossTables(data, 2U);
    auto config = ArchiveConfig(data, archive);
    config.request_id_window = std::chrono::minutes(7);
    config.request_id_max_bytes = 5U << 20U;
    const WalArchiveCommits expected{2U, 0U, 420'000U, 5U << 20U, {}};
    const auto directory = ReadDataDirManifest(data)->data_dir_id;
    // The second start continues the chain from its local copy of the last seal.
    for (const auto start : {1U, 2U}) {
        TableCatalog catalog(config);
        WalArchiveTestAccess::Stop(catalog);
        catalog.RunArchivePass();
        const auto records = Records(archive, directory);
        assert(records.size() >= start && records.front().predecessor_ms == 0U);
        for (std::size_t i = 1U; i < records.size(); ++i) assert(records[i].predecessor_ms == records[i - 1U].captured_ms);
        for (const auto& record : records) assert(record.commits == expected);
        const auto last = ReadWalArchiveRecord(data / kWalArchiveStagingName / "last");
        assert(last.captured_ms == records.back().captured_ms && last.commits == expected);
    }
    std::ostringstream healthy;
    assert(VerifyWalArchive(archive, healthy).errors == 0U);
    auto fallen = Records(archive, directory).back();
    --fallen.commits.last_txn;
    SetWalArchiveCoverage(fallen);
    AtomicWrite(archive / WalArchiveDirectoryDirName(directory) / WalArchiveRecordName(fallen.captured_ms),
        SerializeWalArchiveRecord(fallen), true, true);
    std::ostringstream findings;
    assert(VerifyWalArchive(archive, findings).errors == 1U);
    assert(findings.str().find("transactions fall below the previous seal") != std::string::npos);
}

void ArchiveRecordReadLimits() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-limits");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto config = ArchiveConfig(root / "data", root / "archive");
    const auto staging = config.data_dir / kWalArchiveStagingName;
    {
        TableCatalog catalog(config);
        WalArchiveTestAccess::Stop(catalog);
        catalog.RunArchivePass();
    }
    for (const auto& path : {staging / "session", staging / kWalArchiveChainName}) {
        const auto original = LoadFile(path);
        std::filesystem::resize_file(path, 32U << 20U);
        try {
            const txn_block_allocation::Guard bounded(4U << 20U);
            TableCatalog rejected(config);
            assert(false);
        } catch (const FileSizeLimitError& error) {
            assert(std::string_view(error.what()).find(path.filename().string()) != std::string_view::npos);
        }
        AtomicWrite(path, original, true, true);
    }
    TableCatalog catalog(config);
    WalArchiveTestAccess::Stop(catalog);
    const auto ledger = config.data_dir / kMigrationsFileName;
    AtomicWrite(ledger, {0U}, true, true);
    std::filesystem::resize_file(ledger, kMaxMigrationRecordsBytes + 1U);
    try { catalog.RunArchivePass(); assert(false); }
    catch (const FileSizeLimitError&) {}
    std::filesystem::remove(ledger);
    const auto table = CreateDefault(catalog);
    const auto manifest = StoreManifestPath(table->Acquire()->store().data_dir());
    const auto bytes = LoadFile(manifest);
    std::filesystem::resize_file(manifest, kStoreManifestMaxSize + 1U);
    Throws([&] { catalog.RunArchivePass(); });
    const auto error = catalog.ArchiveStatus()->error;
    assert(error && error->find("more than " + std::to_string(kStoreManifestMaxSize)) != std::string::npos);
    AtomicWrite(manifest, bytes, true, true);
    catalog.RunArchivePass();
}

void ArchiveSessionCompatibility() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-session");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto archive = root / "archive";
    OldSessionStartsNewChain(ArchiveConfig(root / "data", archive), archive);
    // With time certificates the start reads the staged seals before the tables open.
    const auto time_archive = root / "time-archive";
    OldSessionStartsNewChain(TimeArchiveConfig(root / "time-data", time_archive), time_archive);
#ifndef _WIN32
    const auto command_archive = root / "command-archive";
    auto command = Config(root / "command-data");
    command.wal_archive.command = CopyArchiveCommand(command_archive);
    command.wal_archive.interval = std::chrono::hours(24);
    OldSessionStartsNewChain(command, command_archive);
#endif
}

void RestoreRevisionKeepsArchivedIndexActivation() {
    RevisionArchiveFixture fixture;
    (void)fixture.catalog.BackupTo(fixture.backup, {});
    const auto backup_manifest = ReadDataDirManifest(fixture.backup);
    assert(backup_manifest && (backup_manifest->features.incompat & kFeatureSecondaryIndexes) == 0U);
    assert(fixture.catalog.EnableFeature("secondary_indexes"));
    fixture.catalog.CreateIndex("default", "by_bits", "bits", false);
    const auto table = fixture.catalog.Require("default");
    Write(*table, 0, 0, 2U);
    const auto revision = table->Acquire()->store().GetChunkVersion(0, 0);
    fixture.catalog.RunArchivePass();

    const auto target = fixture.root / "restored-index";
    assert(RestoreArchiveRevision(fixture.backup, target, fixture.archive, revision).revision == revision);
    const auto manifest = ReadDataDirManifest(target);
    assert(manifest && (manifest->features.incompat & kFeatureSecondaryIndexes) != 0U);
    TableCatalog restored(Config(target));
    const auto opened = restored.Require("default");
    const auto info = opened->Info();
    assert(info.indexes.size() == 1U && info.indexes.front().name == "by_bits");
    assert(opened->Acquire()->store().GetBlockBits(0, 0) == Bits(2U));
}

void RestoreRevisionMatchesModel() {
    RevisionArchiveFixture fixture;
    const auto epoch = fixture.table->store_id();
    // The next archived segment starts before the backup cut and ends after it.
    Write(*fixture.table, 0, 0, 2U);
    const auto backup = fixture.catalog.BackupTo(fixture.backup, {}).tables.front().revision;
    std::uint64_t update = 0U, transaction = 0U, last = 0U;
    {
        const auto lease = fixture.table->Acquire();
        auto& store = lease->store();
        store.SetBlockBits(0, 0, Bits(3U));
        update = store.GetChunkVersion(0, 0);
        auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
        auto a = store.ReadChunkStateAt(*snapshot, 0, 0);
        auto b = store.ReadChunkStateAt(*snapshot, 1, 0);
        txn_test::SetCounter(&a, 4U);
        txn_test::SetCounter(&b, 5U);
        transaction = store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(a)}, {{1, 0}, std::move(b)}});
        assert(transaction > update && store.GetChunkVersion(0, 0) == transaction && store.GetChunkVersion(1, 0) == transaction);
    }
    fixture.catalog.RunArchivePass();
    {
        const auto lease = fixture.table->Acquire();
        auto& store = lease->store();
        store.SetBlockBits(0, 0, Bits(6U));
        store.SetBlockBits(8, 0, Bits(7U));
        last = store.GetChunkVersion(2, 0);
    }
    fixture.catalog.RunArchivePass();

    struct Point {
        std::uint64_t revision = 0U;
        std::array<std::uint32_t, 3U> counters{};
    };
    const std::array points{Point{backup, {2U, 0U, 0U}}, Point{update, {3U, 0U, 0U}},
        Point{transaction - 1U, {3U, 0U, 0U}}, Point{transaction, {4U, 5U, 0U}}, Point{last, {6U, 5U, 7U}}};
    for (std::size_t i = 0; i < points.size(); ++i) {
        const auto& point = points[i];
        const auto target = fixture.root / ("restored-" + std::to_string(i));
        const auto result = RestoreArchiveRevision(fixture.backup, target, fixture.archive, point.revision);
        assert(result.name == "default" && result.epoch != epoch && result.revision == point.revision);
        const auto manifest = ReadStoreManifest(target / "tables/default");
        assert(manifest && manifest->lineage && manifest->lineage->parent_epoch == epoch &&
            manifest->lineage->fork_revision == point.revision);
        assert(ReadDataDirManifest(target)->data_dir_id != fixture.directory);
        TableCatalog restored(Config(target));
        const auto lease = restored.Require("default")->Acquire();
        for (std::size_t chunk = 0; chunk < point.counters.size(); ++chunk) {
            const auto state = lease->store().ReadChunkState(static_cast<std::int64_t>(chunk), 0);
            assert(txn_test::CounterOf(state) == point.counters[chunk]);
            if (point.counters[chunk] == 0U) assert(!state.written);
        }
        lease->store().SetBlockBits(0, 0, Bits(9U));
        assert(lease->store().GetChunkVersion(0, 0) > point.revision);
    }
}

#ifdef CHUNKDB_FAILPOINTS
std::atomic<std::uint64_t> archive_test_time_ms{1000U};

struct ArchiveTestClock {
    explicit ArchiveTestClock(std::uint64_t initial) {
        Set(initial);
        SetUnixMillisClockForTests(+[] { return archive_test_time_ms.load(); });
    }
    ~ArchiveTestClock() { SetUnixMillisClockForTests(nullptr); }
    void Set(std::uint64_t time_ms) const { archive_test_time_ms.store(time_ms); }
};

void ArchiveRestoreAcrossWriteTagsActivation() {
    const ArchiveTestClock clock(1000U);
    test::ScopedTempDir temporary("chunkdb-wal-archive-write-tags");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive", backup = root / "backup";
    const auto config = TimeArchiveConfig(data, archive);
    auto legacy = *ReadDataDirManifest(data);
    legacy.features.incompat &= ~kFeatureWriteTags;
    AtomicWrite(DataDirManifestPath(data), SerializeDataDirManifest(legacy), true, true);

    TableCatalog catalog(config);
    WalArchiveTestAccess::Stop(catalog);
    const auto table = CreateDefault(catalog);
    Write(*table, 0, 0, 1U);
    catalog.RunArchivePass();
    clock.Set(1050U);
    (void)catalog.BackupTo(backup, {});
    assert((ReadDataDirManifest(backup)->features.incompat & kFeatureWriteTags) == 0U);

    clock.Set(1100U);
    assert(catalog.EnableFeature("write_tags"));
    clock.Set(1150U);
    {
        const std::string tag("tag\0bytes", 9U);
        const ScopedWriteMetadata metadata(WriteMetadata{.tag = &tag});
        Write(*table, 0, 0, 2U);
    }
    const auto revision = Completed(*table);
    clock.Set(1250U);
    catalog.RunArchivePass();

    const auto verify = [](const std::filesystem::path& target, bool tags, std::uint32_t value) {
        TableCatalog restored(Config(target));
        assert(restored.WriteTagsEnabled() == tags);
        const auto lease = restored.Require("default")->Acquire();
        assert(((lease->store().features().incompat & kFeatureWriteTags) != 0U) == tags);
        assert(lease->store().GetBlockBits(0, 0) == Bits(value));
    };
    const auto before = root / "before", after = root / "after", by_revision = root / "revision";
    assert(RestoreArchiveTime(backup, before, archive, 1149U).size() == 1U);
    verify(before, false, 1U);
    const auto included = RestoreArchiveTime(backup, after, archive, 1150U);
    assert(included.size() == 1U && included.front().revision == revision);
    verify(after, true, 2U);
    assert(RestoreArchiveRevision(backup, by_revision, archive, revision).revision == revision);
    verify(by_revision, true, 2U);
}

void RestoreTimeMatchesModel() {
    const ArchiveTestClock clock(1000U);
    RevisionArchiveFixture fixture(true);
    const auto idle = fixture.catalog.Create("idle", txn_test::Config({}).geometry, {});
    Write(*idle, 0, 0, 8U);
    clock.Set(1025U);
    fixture.catalog.RunArchivePass();
    clock.Set(1050U);
    (void)fixture.catalog.BackupTo(fixture.backup, {});
    auto backup = ReadBackupRecord(fixture.backup);
    assert(backup.archive_anchor && backup.archive_anchor->captured_through_ms == 1050U);

    clock.Set(1100U);
    Write(*fixture.table, 0, 0, 2U);
    clock.Set(1200U);
    std::uint64_t transaction = 0U;
    {
        const auto lease = fixture.table->Acquire();
        auto& store = lease->store();
        auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
        auto a = store.ReadChunkStateAt(*snapshot, 0, 0);
        auto b = store.ReadChunkStateAt(*snapshot, 1, 0);
        txn_test::SetCounter(&a, 3U);
        txn_test::SetCounter(&b, 4U);
        transaction = store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(a)}, {{1, 0}, std::move(b)}});
        assert(store.ReadChunkState(0, 0).commit_time_ms == 1200U);
    }
    clock.Set(1250U);
    fixture.catalog.RunArchivePass();
    clock.Set(1300U);
    Write(*fixture.table, 0, 0, 5U);
    clock.Set(1400U);
    fixture.catalog.RunArchivePass();

    struct Point { std::uint64_t ms; std::uint32_t a, b; };
    const std::array points{Point{1050U, 1U, 0U}, Point{1199U, 2U, 0U}, Point{1200U, 3U, 4U},
        Point{1299U, 3U, 4U}, Point{1300U, 5U, 4U}};
    for (const auto& point : points) {
        const auto target = fixture.root / ("time-" + std::to_string(point.ms));
        const auto results = RestoreArchiveTime(fixture.backup, target, fixture.archive, point.ms);
        assert(results.size() == 2U && results.front().name == "default" && results.back().name == "idle");
        if (point.ms == 1200U) assert(results.front().revision == transaction);
        assert(ReadDataDirManifest(target)->data_dir_id != fixture.directory);
        const auto manifest = ReadStoreManifest(target / "tables/default");
        assert(manifest && manifest->store_id != fixture.table->store_id() && manifest->lineage &&
            manifest->lineage->parent_epoch == fixture.table->store_id() && manifest->lineage->fork_revision == results.front().revision);
        TableCatalog restored(Config(target));
        const auto lease = restored.Require("default")->Acquire();
        assert(txn_test::CounterOf(lease->store().ReadChunkState(0, 0)) == point.a);
        assert(txn_test::CounterOf(lease->store().ReadChunkState(1, 0)) == point.b);
        assert(restored.Require("idle")->Acquire()->store().GetBlockBits(0, 0) == Bits(8U));
    }
    const auto refused = fixture.root / "refused-time";
    const auto refuse = [&](std::uint64_t time, std::string_view message) {
        try {
            (void)RestoreArchiveTime(fixture.backup, refused, fixture.archive, time);
            assert(false);
        } catch (const std::runtime_error& error) {
            assert(std::string_view(error.what()).find(message) != std::string_view::npos);
        }
        assert(std::filesystem::exists(refused / kRestoreIncompleteName));
        Throws([&] { TableCatalog unsafe(Config(refused)); });
    };
    refuse(999U, "[1050, 1399]"); // Before any seal in the backup's chain.
    refuse(1049U, "[1050, 1399]");
    refuse(1400U, "[1050, 1399]");
    const auto middle_path = fixture.archive / WalArchiveDirectoryDirName(fixture.directory) / WalArchiveRecordName(1250U);
    const auto middle = ReadWalArchiveRecord(middle_path);
    assert(std::filesystem::remove(middle_path));
    refuse(1200U, "gap");
    AtomicWrite(middle_path, SerializeWalArchiveRecord(middle), true, true);
    const auto* entry = Entry(middle, fixture.table->store_id());
    assert(entry);
    const auto wal = std::find_if(entry->files.begin(), entry->files.end(), [](const auto& file) { return file.name.ends_with(".wal"); });
    assert(wal != entry->files.end());
    const auto wal_path = fixture.archive / WalArchiveTableDirName(entry->epoch) / wal->name;
    const auto original = LoadFile(wal_path);
    auto damaged = original;
    damaged.back() ^= 1U;
    AtomicWrite(wal_path, damaged, true, true);
    refuse(1200U, "file checksum does not match its inventory");
    AtomicWrite(wal_path, original, true, true);

    clock.Set(1450U);
    fixture.catalog.RenameTable("idle", "quiet", nullptr);
    const auto fresh = fixture.catalog.Create("fresh", txn_test::Config({}).geometry, {});
    Write(*fresh, 0, 0, 9U);
    fixture.catalog.RunArchivePass();
    clock.Set(1500U);
    fixture.catalog.RunArchivePass();
    const auto renamed_target = fixture.root / "renamed-catalog";
    const auto renamed = RestoreArchiveTime(fixture.backup, renamed_target, fixture.archive, 1450U);
    assert(renamed.size() == 3U && renamed[1].name == "fresh" && renamed[2].name == "quiet");
    TableCatalog reopened(Config(renamed_target));
    assert(!reopened.Find("idle"));
    assert(reopened.Require("quiet")->Acquire()->store().GetBlockBits(0, 0) == Bits(8U));
    assert(reopened.Require("fresh")->Acquire()->store().GetBlockBits(0, 0) == Bits(9U));

    backup.archive_anchor->captured_through_ms = 0U;
    AtomicWrite(fixture.backup / kBackupMarkerName, SerializeBackupRecord(backup), true, true);
    refuse(1200U, "backup has no certified archive capture time");
}

void RestoreTimeWithAppliedSchema(bool seal_required_schema) {
    const ArchiveTestClock clock(1000U);
    RevisionArchiveFixture fixture(true);
    clock.Set(1050U);
    (void)fixture.catalog.BackupTo(fixture.backup, {});
    clock.Set(1100U);
    fixture.catalog.ChangeColumns("default", [](const TableSchema& schema) {
        return AddColumn(schema, {.id = 0U, .name = "note", .type = {ColumnKind::kBytes, 16U},
            .nullable = true, .default_value = {}});
    });
    clock.Set(1150U);
    {
        const auto lease = fixture.catalog.Require("default")->Acquire();
        const std::vector<ColumnAssignment> note{{"note", BytesValue{{7U}}}};
        const auto update = lease->store().SetBlock(0, 0, note, std::nullopt);
        assert(update.ok);
    }
    if (seal_required_schema) {
        clock.Set(1250U);
        fixture.catalog.RunArchivePass();
    }
    clock.Set(1300U);
    fixture.catalog.ChangeColumns("default", [](const TableSchema& schema) { return DropColumn(schema, "note"); });
    clock.Set(1400U);
    fixture.catalog.RunArchivePass();
    const auto target = fixture.root / "missing-timed-schema";
    if (seal_required_schema) {
        const auto results = RestoreArchiveTime(fixture.backup, target, fixture.archive, 1200U);
        assert(results.size() == 1U);
        TableCatalog restored(Config(target));
        const auto values = restored.Require("default")->Acquire()->store().GetBlock(0, 0);
        assert(values && values->size() == 2U && (*values)[1] == ColumnValue{BytesValue{{7U}}});
        return;
    }
    std::string error;
    try { (void)RestoreArchiveTime(fixture.backup, target, fixture.archive, 1200U); }
    catch (const std::runtime_error& failure) { error = failure.what(); }
    assert(error.find("no manifest for the applied schema of 'default'") != std::string::npos);
    backup_test::RefusesOpen(target);
}

void RestoreTimeWaitsForAQuietCut() {
    const ArchiveTestClock clock(1000U);
    RevisionArchiveFixture fixture(true);
    clock.Set(1050U);
    (void)fixture.catalog.BackupTo(fixture.backup, {});
    clock.Set(1100U);
    std::promise<void> stamped, release;
    auto wait_for_release = release.get_future();
    auto writer = std::async(std::launch::async, [&] {
        const auto lease = fixture.table->Acquire();
        return lease->store().WriteBlockDecided(4, 0, 0, false, {}, false,
            [&](const BlockWriteView& view, auto& assignments) {
                assert(view.commit_time_ms == 1100U);
                stamped.set_value();
                wait_for_release.wait();
                assignments.push_back({"bits", BitsValue{Bits(3U)}});
                return true;
            });
    });
    stamped.get_future().wait();
    clock.Set(1200U);
    Write(*fixture.table, 0, 0, 2U);
    struct ReleaseBeforeFlush final : FeedSlotTestHook {
        explicit ReleaseBeforeFlush(std::promise<void>& release) : release(release) {}
        void Run(Point point, std::uint64_t) override {
            if (point == Point::kBeforeFlush && std::this_thread::get_id() == pass_thread) Resume();
        }
        void Resume() {
            if (!resumed) release.set_value();
            resumed = true;
        }
        std::promise<void>& release;
        const std::thread::id pass_thread = std::this_thread::get_id();
        bool resumed = false;
    } hook(release);
    // The pass samples the seal before its sync locks the paused chunk.
    FeedSlotTestAccess::SetHook(*fixture.table, &hook);
    try {
        fixture.catalog.RunArchivePass();
    } catch (const std::exception&) {
        hook.Resume();
        FeedSlotTestAccess::SetHook(*fixture.table, nullptr);
        throw;
    }
    FeedSlotTestAccess::SetHook(*fixture.table, nullptr);
    assert(hook.resumed);
    const auto uncertified = Records(fixture.archive, fixture.directory).back();
    const auto deferred = writer.get();
    const auto* entry = Entry(uncertified, fixture.table->store_id());
    assert(uncertified.certified_time_bounds && entry && entry->state == WalArchiveTableState::kSealed &&
        entry->time_bound_ms == 0U && deferred.ok && deferred.version > *entry->revision);

    clock.Set(1300U);
    fixture.catalog.RunArchivePass();
    const auto target = fixture.root / "older-prefix";
    const auto result = RestoreArchiveTime(fixture.backup, target, fixture.archive, 1150U, "default");
    assert(result.size() == 1U && result.front().revision < *entry->revision);
    TableCatalog restored(Config(target));
    const auto lease = restored.Require("default")->Acquire();
    assert(lease->store().GetBlockBits(0, 0) == Bits(1U));
    assert(!lease->store().ReadChunkState(1, 0).written);
}

void ArchiveTimeFloorSurvivesRestart() {
    const ArchiveTestClock clock(1000U);
    test::ScopedTempDir temporary("chunkdb-wal-archive-time-floor");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    StoreId directory{};
    std::uint64_t bound = 0U;
    {
        TableCatalog catalog(ArchiveConfig(data, archive));
        WalArchiveTestAccess::Stop(catalog);
        (void)CreateDefault(catalog);
        directory = ReadDataDirManifest(data)->data_dir_id;
        catalog.RunArchivePass();
        assert(!Records(archive, directory).back().certified_time_bounds);
        assert((ReadDataDirManifest(data)->features.incompat & kFeatureWalArchiveTime) == 0U);
        assert(catalog.EnableFeature("wal_archive_time"));
        catalog.RunArchivePass();
        assert(!Records(archive, directory).back().certified_time_bounds);
        const auto legacy_backup = root / "legacy-backup";
        (void)catalog.BackupTo(legacy_backup, {});
        const auto anchor = ReadBackupRecord(legacy_backup).archive_anchor;
        assert(anchor && anchor->captured_through_ms == 0U);
    }
    {
        TableCatalog catalog(ArchiveConfig(data, archive));
        WalArchiveTestAccess::Stop(catalog);
        const auto table = catalog.Require("default");
        clock.Set(2000U);
        catalog.RunArchivePass();
        const auto record = Records(archive, directory).back();
        assert(record.certified_time_bounds);
        bound = Entry(record, table->store_id())->time_bound_ms;
        assert(bound == 2000U);
    }
    clock.Set(1000U);
    {
        TableCatalog reopened(ArchiveConfig(data, archive));
        WalArchiveTestAccess::Stop(reopened);
        const auto table = reopened.Require("default");
        Write(*table, 0, 0, 1U);
        assert(table->Acquire()->store().ReadChunkState(0, 0).commit_time_ms == bound);
    }
    const auto floor_path = data / kWalArchiveStagingName / kWalArchiveTimeFloorName;
    const auto refuse_floor = [&](std::string_view message) {
        try {
            TableCatalog damaged(ArchiveConfig(data, archive));
            assert(false);
        } catch (const std::runtime_error& error) {
            assert(std::string_view(error.what()).find(message) != std::string_view::npos);
        }
    };
    AtomicWrite(floor_path, SerializeVersionClockRecord(1000U), true, true);
    refuse_floor("below the published certificate");
    AtomicWrite(floor_path, SerializeVersionClockRecord(bound), true, true);
    auto pending = Records(archive, directory).back();
    pending.predecessor_ms = pending.captured_ms;
    ++pending.captured_ms;
    pending.tables.front().time_bound_ms = bound + 1U;
    SetWalArchiveCoverage(pending);
    const auto staged = floor_path.parent_path() / WalArchiveDirectoryDirName(directory) / WalArchiveRecordName(pending.captured_ms);
    EnsureDirectoryPathExists(staged.parent_path(), true);
    AtomicWrite(staged, SerializeWalArchiveRecord(pending), true, true);
    refuse_floor("below a staged certificate");
    assert(std::filesystem::remove(staged));
    assert(std::filesystem::remove(floor_path));
    refuse_floor("WAL archive time floor is missing");
}
#endif

void RestoreRevisionRangeAndTableSelection() {
    RevisionArchiveFixture fixture;
    auto& catalog = fixture.catalog;
    (void)catalog.Create("other", fixture.table->geometry().config(), catalog.default_options());
    const auto result = catalog.BackupTo(fixture.backup, {});
    assert(result.tables.size() == 2U && result.tables.front().name == "default");
    const auto base = result.tables.front().revision;
    catalog.RenameTable("default", "renamed", nullptr);
    const auto renamed = catalog.Require("renamed");
    Write(*renamed, 0, 0, 3U);
    catalog.RunArchivePass();
    const auto sealed = Records(fixture.archive, fixture.directory).back();
    const auto high = *Entry(sealed, renamed->store_id())->revision;
    const auto target = fixture.root / "restored";
    const auto refuse = [&](std::uint64_t revision, std::string_view table, std::string_view message) {
        std::string error;
        try { (void)RestoreArchiveRevision(fixture.backup, target, fixture.archive, revision, table); }
        catch (const std::exception& failure) { error = failure.what(); }
        assert(error.find(message) != std::string::npos);
        backup_test::RefusesOpen(target);
    };
    refuse(high, {}, "requires --table");
    refuse(high, "renamed", "the backup does not contain table 'renamed'");
    const auto range = "available range [" + std::to_string(base) + ", " + std::to_string(high) + "]";
    assert(base > 0U && high > base);
    refuse(base - 1U, "default", range);
    refuse(high + 1U, "default", range);
    auto busy = sealed;
    for (auto& entry : busy.tables) {
        if (entry.epoch == renamed->store_id()) entry.state = WalArchiveTableState::kBusy;
    }
    SetWalArchiveCoverage(busy);
    const auto seal_path = fixture.archive / WalArchiveDirectoryDirName(fixture.directory) / WalArchiveRecordName(sealed.captured_ms);
    AtomicWrite(seal_path, SerializeWalArchiveRecord(busy), true, true);
    refuse(high, "default", "available range [" + std::to_string(base) + ", " + std::to_string(base) + "]");
    AtomicWrite(seal_path, SerializeWalArchiveRecord(sealed), true, true);
    const auto restored = RestoreArchiveRevision(fixture.backup, target, fixture.archive, high, "default");
    assert(restored.name == "renamed" && restored.revision == high);
    auto config = ArchiveConfig(target, fixture.root / "new-archive");
    const auto new_backup = fixture.root / "new-backup";
    TableCatalog fork(config);
    WalArchiveTestAccess::Stop(fork);
    assert(!fork.Find("default") && !fork.Find("other"));
    assert(fork.Require("renamed")->Acquire()->store().GetBlockBits(0, 0) == Bits(3U));
    fork.RunArchivePass();
    (void)fork.BackupTo(new_backup, {});
    assert(ReadBackupRecord(new_backup).archive_anchor->chain != ReadBackupRecord(fixture.backup).archive_anchor->chain);
    const auto unrelated = fixture.root / "unrelated";
    Throws([&] { (void)RestoreArchiveRevision(new_backup, unrelated, fixture.archive, high); });
    backup_test::RefusesOpen(unrelated);
}

void RestoreRevisionRejectsBrokenChains() {
    RevisionArchiveFixture fixture;
    const auto epoch = fixture.table->store_id();
    (void)fixture.catalog.BackupTo(fixture.backup, {});
    Write(*fixture.table, 0, 0, 2U);
    fixture.catalog.RunArchivePass();
    Write(*fixture.table, 0, 0, 3U);
    fixture.catalog.RunArchivePass();
    const auto seals = Records(fixture.archive, fixture.directory);
    const auto& last = seals.back();
    const auto& prior = seals[seals.size() - 2U];
    const auto revision = *Entry(last, epoch)->revision;
    const auto root = fixture.archive / WalArchiveDirectoryDirName(fixture.directory);
    const auto prior_path = root / WalArchiveRecordName(prior.captured_ms);
    const auto last_path = root / WalArchiveRecordName(last.captured_ms);
    const auto target = fixture.root / "restored";
    const auto refuse = [&](std::string_view message) {
        std::string error;
        try { (void)RestoreArchiveRevision(fixture.backup, target, fixture.archive, revision); }
        catch (const std::exception& failure) { error = failure.what(); }
        assert(error.find(message) != std::string::npos);
        assert(!std::filesystem::exists(target / "tables"));
        backup_test::RefusesOpen(target);
    };

    assert(std::filesystem::remove(prior_path));
    refuse("seal chain has a gap");
    AtomicWrite(prior_path, SerializeWalArchiveRecord(prior), true, true);
    auto changed = last;
    changed.predecessor_ms = prior.predecessor_ms;
    SetWalArchiveCoverage(changed);
    AtomicWrite(last_path, SerializeWalArchiveRecord(changed), true, true);
    refuse("seal chain has a fork");
    auto damaged_seal = SerializeWalArchiveRecord(last);
    damaged_seal.back() ^= 1U;
    AtomicWrite(last_path, damaged_seal, true, true);
    refuse("WAL archive seal record checksum mismatch");
    AtomicWrite(last_path, SerializeWalArchiveRecord(last), true, true);

    auto unlisted = prior;
    unlisted.tables.front().files.clear();
    SetWalArchiveCoverage(unlisted);
    AtomicWrite(prior_path, SerializeWalArchiveRecord(unlisted), true, true);
    refuse("chunk chain has a gap");
    AtomicWrite(prior_path, SerializeWalArchiveRecord(prior), true, true);

    const auto wal_file = [](const auto& entry) -> const auto& {
        const auto it = std::find_if(entry.files.begin(), entry.files.end(), [](const auto& file) { return file.name.ends_with(".wal"); });
        assert(it != entry.files.end());
        return *it;
    };
    const auto table_dir = fixture.archive / WalArchiveTableDirName(epoch);
    const auto wal = table_dir / wal_file(*Entry(last, epoch)).name;
    const auto original = LoadFile(wal);
    assert(std::filesystem::remove(wal));
    refuse(wal.filename().string());
    auto damaged = original;
    damaged.back() ^= 1U;
    AtomicWrite(wal, damaged, true, true);
    refuse("file checksum does not match");

    const auto replace_wal = [&](const auto& bytes) {
        AtomicWrite(wal, bytes, true, true);
        auto record = last;
        for (auto& file : record.tables.front().files) {
            if (file.name != wal.filename().string()) continue;
            file.size = bytes.size();
            file.crc32 = Crc32(bytes);
            file.digest = crypto::Sha256Of(bytes);
        }
        SetWalArchiveCoverage(record);
        AtomicWrite(last_path, SerializeWalArchiveRecord(record), true, true);
    };
    replace_wal(LoadFile(table_dir / wal_file(*Entry(prior, epoch)).name));
    refuse("overlapping WAL archive revisions");
    const auto manifest = ReadStoreManifest(fixture.data / "tables/default");
    assert(manifest);
    replace_wal(RewriteWalStoreId(original, {0, 0}, epoch, NewStoreId(), manifest->features, 2U));
    refuse("invalid archived WAL segment " + wal.filename().string());
    auto grouped = BuildWalHeader({0, 0}, epoch, manifest->features);
    WalFrameBuilder frame(&grouped, 1U, {}, {}, false, WalGroupRef{{1U}, 2U, 0U});
    const std::uint8_t byte = 3U;
    frame.AppendSpan(0U, &byte, 1U);
    (void)frame.Finish(revision, 1U);
    replace_wal(grouped);
    refuse("WAL group frame requires directory admission");

    replace_wal(original);
    assert(RestoreArchiveRevision(fixture.backup, target, fixture.archive, revision).revision == revision);
    TableCatalog restored(Config(target));
    assert(restored.Require("default")->Acquire()->store().GetBlockBits(0, 0) == Bits(3U));
}

void RestoreRevisionRejectsMissingTransactionMember() {
    RevisionArchiveFixture fixture;
    (void)fixture.catalog.BackupTo(fixture.backup, {});
    std::uint64_t revision = 0U;
    {
        const auto lease = fixture.table->Acquire();
        auto& store = lease->store();
        auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
        auto a = store.ReadChunkStateAt(*snapshot, 0, 0);
        auto b = store.ReadChunkStateAt(*snapshot, 1, 0);
        txn_test::SetCounter(&a, 2U);
        txn_test::SetCounter(&b, 3U);
        revision = store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(a)}, {{1, 0}, std::move(b)}});
    }
    fixture.catalog.RunArchivePass();
    const auto covering = Records(fixture.archive, fixture.directory).back();
    fixture.catalog.RunArchivePass();
    auto later = Records(fixture.archive, fixture.directory).back();
    const auto seals = fixture.archive / WalArchiveDirectoryDirName(fixture.directory);
    const auto cover_path = seals / WalArchiveRecordName(covering.captured_ms);
    const auto later_path = seals / WalArchiveRecordName(later.captured_ms);
    auto incomplete = covering;
    auto& files = incomplete.tables.front().files;
    std::vector<WalArchiveFile> missing;
    for (const auto& file : files) if (file.name.starts_with("C_1_0.")) missing.push_back(file);
    assert(std::any_of(missing.begin(), missing.end(), [](const auto& file) { return file.name.ends_with(".wal"); }));
    std::erase_if(files, [](const auto& file) { return file.name.starts_with("C_1_0."); });
    // Serialization recomputes the ordinary record CRC. The coverage recorded
    // at publication still commits to both chunks of the transaction.
    AtomicWrite(cover_path, SerializeWalArchiveRecord(incomplete), true, true);
    const auto target = fixture.root / "restored";
    const auto refuse = [&](std::string_view reason, const std::filesystem::path& seal_path) {
        std::string error;
        try { (void)RestoreArchiveRevision(fixture.backup, target, fixture.archive, revision); }
        catch (const std::runtime_error& failure) { error = failure.what(); }
        assert(error.find(reason) != std::string::npos);
        assert(error.find(seal_path.filename().string()) != std::string::npos);
        backup_test::RefusesOpen(target);
    };
    refuse("seal coverage digest mismatch", cover_path);
    later.tables.front().files.insert(later.tables.front().files.end(), missing.begin(), missing.end());
    SetWalArchiveCoverage(later);
    AtomicWrite(later_path, SerializeWalArchiveRecord(later), true, true);
    refuse("seal coverage digest mismatch", cover_path);
    AtomicWrite(cover_path, SerializeWalArchiveRecord(covering), true, true);
    const auto backup_record = ReadBackupRecord(fixture.backup);
    assert(backup_record.archive_anchor);
    const auto anchor = seals / WalArchiveRecordName(backup_record.archive_anchor->seal);
    const auto valid_anchor = ReadWalArchiveRecord(anchor);
    AtomicWrite(anchor, Resealed(SerializeWalArchiveRecord(valid_anchor), [](auto& body) { body[4U] = 5U; }), true, true);
    refuse("unknown WAL archive seal record format 5", anchor);
    AtomicWrite(anchor, SerializeWalArchiveRecord(valid_anchor), true, true);
    assert(RestoreArchiveRevision(fixture.backup, target, fixture.archive, revision).revision == revision);
    TableCatalog restored(Config(target));
    const auto lease = restored.Require("default")->Acquire();
    assert(lease->store().GetBlockBits(0, 0) == Bits(2U));
    assert(lease->store().GetBlockBits(4, 0) == Bits(3U));
}

void RestoreRevisionRejectsDivergentBackupBase() {
    for (const auto mode : {0U, 1U, 2U}) {
        RevisionArchiveFixture fixture;
        const auto epoch = fixture.table->store_id();
        const auto& geometry = fixture.table->geometry();
        if (mode != 0U) Write(*fixture.table, 0, 0, 2U);
        const auto backup_cut = fixture.catalog.BackupTo(fixture.backup, {}).tables.front().revision;
        const auto original_state = fixture.table->Acquire()->store().ReadChunkState(0, 0);
        assert(original_state.written && original_state.version <= backup_cut);
        // Mode 1 crosses the backup cut inside the first segment. Mode 2
        // checkpoints the backed-up WAL before building the continuation.
        if (mode == 2U) fixture.catalog.RunArchivePass();
        Write(*fixture.table, 1, 0, 3U);
        fixture.catalog.RunArchivePass();
        const auto revision = Completed(*fixture.table);

        const auto base = ReadStoreManifest(fixture.backup / "tables/default");
        assert(base);
        const auto path = mode == 0U ? ChunkDataPath(fixture.backup / "tables/default", geometry, {0, 0}) :
            ChunkWalPath(fixture.backup / "tables/default", geometry, {0, 0});
        const auto original = LoadFile(path);
        auto changed = original_state.payload;
        changed.front() ^= 0x80U;
        if (mode == 0U) {
            AtomicWrite(path, SerializeChunkImage(geometry, {0, 0}, changed, original_state.presence_bitmap,
                CheckpointCompression::kZrle, original_state.version, original_state.commit_time_ms, epoch,
                &original_state.vars, original_state.chunk_columns.get()), true, true);
        } else {
            auto wal = BuildWalHeader({0, 0}, epoch, base->features);
            WalFrameBuilder frame(&wal, 1U);
            frame.AppendSpan(0U, changed.data(), 1U);
            (void)frame.Finish(original_state.version, original_state.commit_time_ms);
            AtomicWrite(path, wal, true, true);
        }
        const auto mark = [&] {
            auto record = ReadBackupRecord(fixture.backup);
            const auto relative = path.lexically_relative(fixture.backup);
            const auto it = std::find_if(record.files.begin(), record.files.end(), [&](const auto& file) {
                return file.relative_path == relative;
            });
            assert(it != record.files.end());
            *it = InspectBackupFile(fixture.backup, relative);
            AtomicWrite(fixture.backup / kBackupMarkerName, SerializeBackupRecord(record), true, true);
        };
        mark();
        assert(backup_test::Verify(fixture.backup).errors == 0U);
        const auto target = fixture.root / "restored";
        std::string error;
        try { (void)RestoreArchiveRevision(fixture.backup, target, fixture.archive, revision); }
        catch (const std::runtime_error& failure) { error = failure.what(); }
        assert(error.find("chunk state differs at the replay boundary") != std::string::npos);
        backup_test::RefusesOpen(target);
        AtomicWrite(path, original, true, true);
        mark();
        assert(RestoreArchiveRevision(fixture.backup, target, fixture.archive, revision).revision == revision);
    }
}

void RestoreRevisionAcceptsRewrittenSchemaImage() {
    RevisionArchiveFixture fixture;
    const auto first = fixture.table->Acquire()->store().GetChunkVersion(0, 0);
    Write(*fixture.table, 0, 0, 2U);
    assert(fixture.catalog.CompactTombstones("default", first + 1U) == first);
    fixture.catalog.RunArchivePass();
    const auto backup_cut = fixture.catalog.BackupTo(fixture.backup, {}).tables.front().revision;
    const auto table = fixture.catalog.Require("default");
    const auto coord = ChunkCoord{0, 0};
    const auto original = LoadFile(ChunkDataPath(fixture.backup / "tables/default", table->geometry(), coord));
    fixture.catalog.ChangeColumns("default", [](const TableSchema& schema) {
        return AddColumn(schema, {.id = 0U, .name = "note", .type = {ColumnKind::kBytes, 16U},
            .nullable = true, .default_value = {}});
    });
    assert(fixture.catalog.CompactTombstones("default", first + 1U) == first);
    std::vector<std::uint8_t> rewritten;
    std::uint64_t continuation = 0U;
    {
        const auto lease = table->Acquire();
        auto& store = lease->store();
        const auto& geometry = store.geometry();
        rewritten = LoadFile(ChunkDataPath(store.data_dir(), geometry, coord));
        const auto old_image = ParseChunkImage(original, geometry, coord, table->store_id(), store.features());
        const auto new_image = ParseChunkImage(rewritten, geometry, coord, table->store_id(), store.features());
        // Compaction reopens the store, so the backup cut includes reserved
        // revisions beyond the last write to this chunk.
        assert(old_image.revision < backup_cut && new_image.revision == old_image.revision);
        assert(new_image.commit_time_ms == old_image.commit_time_ms);
        assert(new_image.schema_version > old_image.schema_version && rewritten != original);
        const auto update = store.SetBlock(0, 0, {{"note", BytesValue{{7U}}}}, std::nullopt);
        assert(update.ok && update.version > backup_cut);
        continuation = update.version;
    }
    fixture.catalog.RunArchivePass();
    auto pinned = std::filesystem::path(ArchiveBaseFileName(coord, table->geometry().dims(), continuation));
    pinned.replace_extension(".chk");
    assert(LoadFile(fixture.archive / WalArchiveTableDirName(table->store_id()) / pinned) == rewritten);
    const auto target = fixture.root / "schema-rewrite";
    assert(RestoreArchiveRevision(fixture.backup, target, fixture.archive, continuation).revision == continuation);
    TableCatalog restored(Config(target));
    const auto values = restored.Require("default")->Acquire()->store().GetBlock(0, 0);
    assert(values && values->size() == 2U && (*values)[0] == ColumnValue{BitsValue{Bits(2U)}} &&
        (*values)[1] == ColumnValue{BytesValue{{7U}}});
}

void TombstoneCompactionEndsRevisionCoverage() {
    RevisionArchiveFixture fixture;
    {
        const auto lease = fixture.table->Acquire();
        lease->store().UnsetBlock(0, 0);
    }
    fixture.catalog.RunArchivePass();
    const auto deletion = fixture.catalog.BackupTo(fixture.backup, {}).tables.front().revision;
    assert(fixture.catalog.CompactTombstones("default", deletion + 1U) == deletion);
    const auto table = fixture.catalog.Require("default");
    assert(!table->Acquire()->store().ReadChunkState(0, 0).written);
    fixture.catalog.RunArchivePass();
    const auto new_backup = fixture.root / "post-compaction";
    (void)fixture.catalog.BackupTo(new_backup, {});
    Write(*table, 0, 0, 9U);
    fixture.catalog.RunArchivePass();
    const auto rewritten = Completed(*table);
    const auto target = fixture.root / "restored";
    std::string error;
    try { (void)RestoreArchiveRevision(fixture.backup, target, fixture.archive, rewritten); }
    catch (const std::runtime_error& failure) { error = failure.what(); }
    assert(error.find("tombstone compaction ended coverage; take a new backup") != std::string::npos);
    backup_test::RefusesOpen(target);
    const auto before = fixture.root / "restored-deletion";
    assert(RestoreArchiveRevision(fixture.backup, before, fixture.archive, deletion).revision == deletion);
    {
        TableCatalog old(Config(before));
        const auto state = old.Require("default")->Acquire()->store().ReadChunkState(0, 0);
        assert(state.written && txn_test::CounterOf(state) == 0U);
    }
    assert(RestoreArchiveRevision(new_backup, target, fixture.archive, rewritten).revision == rewritten);
    TableCatalog restored(Config(target));
    assert(restored.Require("default")->Acquire()->store().GetBlockBits(0, 0) == Bits(9U));
}

void ArchiveRestoreRefusesIncompleteBaseline() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-incomplete-baseline");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive", backup = root / "backup", target = root / "restored";
    TableCatalog catalog(ArchiveConfig(data, archive));
    AwaitFirstPass(catalog);
    const auto table = CreateDefault(catalog);
    Write(*table, 0, 0, 7U);
    catalog.RunArchivePass();
    const auto capture = catalog.ArchiveStatus()->last_seal_ms;
    const auto image = ChunkDataPath(data / "tables/default", table->geometry(), {0, 0});
    auto damaged = LoadFile(image);
    damaged.at(0U) ^= 1U;
    AtomicWrite(image, damaged, true, true);
    const auto result = catalog.BackupTo(backup, {.skip_damaged = true});
    assert(result.skipped.size() == 1U && result.skipped.front().table == "default");
    const auto record = ReadBackupRecord(backup);
    assert(record.archive_anchor && record.archive_anchor->seal == capture);
    try {
        (void)RestoreArchiveSeal(backup, target, archive, capture);
        assert(false && "expected archive restore to refuse the incomplete baseline");
    } catch (const std::runtime_error& error) {
        assert(std::string_view(error.what()).find("requires a complete backup of table 'default'") != std::string_view::npos);
    }
    assert(!std::filesystem::exists(target));
}

void BusyTableLeavesHealthySeals() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-busy-table");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto backup = root / "backup", archive = root / "archive", target = root / "restored";
    const auto data = root / "data";
    TableCatalog catalog(ArchiveConfig(data, archive));
    AwaitFirstPass(catalog);
    const auto table = CreateDefault(catalog);
    const auto healthy = catalog.Create("healthy", table->geometry().config(), catalog.default_options());
    const auto directory = ReadDataDirManifest(data)->data_dir_id;
    Write(*healthy, 0, 0, 7U);
    (void)catalog.BackupTo(backup, {});
    struct CaptureWhileBusy : MigrationTestHook {
        CaptureWhileBusy(TableCatalog& catalog_in, Table& healthy_in)
            : catalog(catalog_in), healthy(healthy_in) {}
        void Run(Point point, std::string_view name) override {
            if (point != Point::kBeforeCatalogAdmission) return;
            assert(name == "default");
            for (const auto value : {1U, 2U}) {
                const auto last = catalog.ArchiveStatus()->last_seal_ms;
                Write(healthy, 0, 0, value);
                catalog.RunArchivePass();
                const auto status = catalog.ArchiveStatus();
                assert(!status->error && status->last_seal_ms > last);
                assert(status->tables.size() == 1U && status->tables.front().name == "healthy");
            }
            ran = true;
        }
        TableCatalog& catalog;
        Table& healthy;
        bool ran = false;
    } hook(catalog, *healthy);
    catalog.SetMigrationTestHook(&hook);
    TableOptionsUpdate options;
    options.checkpoint_update_interval = 200U;
    catalog.SetOptions("default", options);
    catalog.SetMigrationTestHook(nullptr);
    assert(hook.ran);
    const auto seal = Records(archive, directory).back();
    const auto* busy = Entry(seal, table->store_id());
    assert(busy && busy->name == "default" && busy->state == WalArchiveTableState::kBusy);
    assert(!busy->revision && busy->manifest.empty());
    const auto skipped = RestoreArchiveSeal(backup, target, archive, seal.predecessor_ms);
    assert(skipped == std::vector<std::string>{"skipped table 'default': busy; no previous seal"});
    CheckRestoredHealthy(target, 1U);
    catalog.RunArchivePass();
    const auto available = Records(archive, directory).back();
    const auto* prior = Entry(available, table->store_id());
    assert(prior && prior->state == WalArchiveTableState::kSealed);

    catalog.SetMigrationTestHook(&hook);
    options.checkpoint_update_interval = 300U;
    catalog.SetOptions("default", options);
    catalog.SetMigrationTestHook(nullptr);
    const auto again = Records(archive, directory).back();
    const auto* stale = Entry(again, table->store_id());
    assert(stale && stale->state == WalArchiveTableState::kBusy && stale->revision == prior->revision &&
        stale->manifest == prior->manifest && stale->time_bound_ms == prior->time_bound_ms);
}

void FencedTableLeavesHealthySealsAndRetention() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-fenced-table");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive", backup = root / "backup", target = root / "restored";
    auto config = ArchiveConfig(data, archive);
    config.wal_archive.retention = std::chrono::hours(1);
    TableCatalog catalog(config);
    AwaitFirstPass(catalog);
    const auto table = CreateDefault(catalog);
    const auto healthy = catalog.Create("healthy", table->geometry().config(), catalog.default_options());
    const auto directory = ReadDataDirManifest(data)->data_dir_id;
    (void)catalog.BackupTo(backup, {});
    Write(*table, 0, 0, 9U);
    Write(*healthy, 0, 0, 1U);
    catalog.RunArchivePass();
    const auto good = Records(archive, directory).back();
    const auto* prior = Entry(good, table->store_id());
    assert(prior && prior->revision && !prior->manifest.empty());
    const auto blocked_files = archive / WalArchiveTableDirName(table->store_id());
    const auto healthy_files = archive / WalArchiveTableDirName(healthy->store_id());
    const auto old_healthy = Files(healthy_files, ".wal").front();
    const auto old_blocked = Files(blocked_files, ".wal").front();
    assert(old_healthy != old_blocked);

    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_TABLESET_REOPEN_FAIL_ONCE", "1");
        TableOptionsUpdate options;
        options.checkpoint_update_interval = 200U;
        Throws([&] { catalog.SetOptions("default", options); });
    }
    assert(!catalog.Find("default") && catalog.Fence("default"));
    for (const auto value : {2U, 3U}) {
        const auto last = catalog.ArchiveStatus()->last_seal_ms;
        Write(*healthy, 0, 0, value);
        catalog.RunArchivePass();
        assert(catalog.ArchiveStatus()->last_seal_ms > last && !catalog.ArchiveStatus()->error);
    }
    const auto seal = Records(archive, directory).back();
    const auto* fenced = Entry(seal, table->store_id());
    assert(fenced && fenced->state == WalArchiveTableState::kFenced && !fenced->reason.empty());
    assert(fenced->revision == prior->revision && fenced->time_bound_ms == prior->time_bound_ms &&
        fenced->manifest == prior->manifest);
    const auto withheld = root / "withheld.wal";
    std::filesystem::rename(old_blocked, withheld);
    std::ostringstream incomplete;
    assert(VerifyWalArchive(archive, incomplete).errors != 0U);
    const auto skipped = RestoreArchiveSeal(backup, target, archive, seal.captured_ms);
    std::filesystem::rename(withheld, old_blocked);
    assert(skipped.size() == 1U && skipped.front().starts_with("skipped table 'default': fenced") &&
        skipped.front().ends_with(std::to_string(*prior->revision)));
    CheckRestoredHealthy(target, 3U);

    WalArchiveTestAccess::AgeSeals(catalog, std::chrono::hours(2));
    Write(*healthy, 0, 0, 4U);
    catalog.RunArchivePass();
    assert(!std::filesystem::exists(old_healthy) && std::filesystem::exists(old_blocked));
    const auto kept = Records(archive, directory);
    assert(kept.size() == 2U && kept.front().captured_ms == seal.captured_ms);
    const auto* pinned = Entry(kept.back(), table->store_id());
    assert(pinned && pinned->state == WalArchiveTableState::kFenced && pinned->revision == prior->revision);
    assert(std::any_of(pinned->files.begin(), pinned->files.end(),
        [&](const auto& file) { return file.name == old_blocked.filename().string(); }));
    const auto saved = ReadWalArchiveRecord(data / kWalArchiveStagingName / "last");
    const auto* remembered = Entry(saved, table->store_id());
    assert(remembered && remembered->revision == prior->revision && remembered->files.empty());
    std::ostringstream findings;
    assert(VerifyWalArchive(archive, findings).errors == 0U);

    catalog.RecoverTable("default");
    const auto recovered = catalog.Find("default");
    assert(recovered);
    Write(*recovered, 0, 0, 10U);
    catalog.RunArchivePass();
    const auto next = Records(archive, directory).back();
    const auto* normal = Entry(next, recovered->store_id());
    assert(normal && normal->state == WalArchiveTableState::kSealed && normal->revision == Completed(*recovered));
}

void ArchiveShowStatus() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-show-status");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto catalog = std::make_shared<TableCatalog>(TimeArchiveConfig(root / "data", root / "archive"));
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    (void)engine.Execute(session, "HELLO 3\r\n");
    AwaitFirstPass(*catalog);
    const auto table = CreateDefault(*catalog);
    Write(*table, 0, 0, 1U);
    catalog->RunArchivePass();
    const auto status = catalog->ArchiveStatus();
    assert(status && status->tables.size() == 1U && status->tables.front().time_bound_ms != 0U);
    const auto reply = engine.Execute(session, "SHOW STATUS\r\n");
    assert(reply.starts_with("%9\r\n"));
    assert(reply.ends_with("$7\r\narchive\r\n%6\r\n$4\r\nmode\r\n$3\r\ndir\r\n$12\r\nlast_seal_ms\r\n:" +
        std::to_string(status->last_seal_ms) + "\r\n$8\r\nlast_txn\r\n:0\r\n$5\r\nerror\r\n_\r\n$12\r\nstaged_bytes\r\n:0\r\n" +
        "$6\r\ntables\r\n*1\r\n%3\r\n$4\r\nname\r\n$7\r\ndefault\r\n$8\r\nrevision\r\n:" +
        std::to_string(Completed(*table)) + "\r\n$13\r\ntime_bound_ms\r\n:" +
        std::to_string(status->tables.front().time_bound_ms) + "\r\n$15\r\napplied_catalog\r\n_\r\n"));
}

void ArchiveUsesCatalogFenceEpoch() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-rename");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    TableCatalog catalog(ArchiveConfig(data, archive));
    AwaitFirstPass(catalog);
    const auto table = CreateDefault(catalog);
    Write(*table, 0, 0, 1U);
    catalog.RunArchivePass();
    const auto revision = Completed(*table);
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_RENAME_TABLE_SYNC_FAIL_ONCE", "1");
        Throws([&] { catalog.RenameTable("default", "renamed", nullptr); });
    }
    assert(catalog.Fence("default") && catalog.Fence("renamed"));
    catalog.RunArchivePass();
    const auto seal = Records(archive, ReadDataDirManifest(data)->data_dir_id).back();
    const auto* known = Entry(seal, table->store_id());
    assert(known && known->name == "renamed" && known->state == WalArchiveTableState::kFenced &&
        known->revision == revision && !known->manifest.empty());
    const auto other = std::find_if(seal.tables.begin(), seal.tables.end(),
        [](const auto& entry) { return entry.name == "default"; });
    assert(other != seal.tables.end() && other->state == WalArchiveTableState::kFenced &&
        other->epoch == StoreId{} && !other->revision);
}

void FollowerSealHasNoLocalTimeBound() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-follower");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    TableCatalog catalog(TimeArchiveConfig(data, archive));
    AwaitFirstPass(catalog);
    const auto local = CreateDefault(catalog);
    const auto follower = catalog.Create("follower", [&] {
        return TableDefinition{.geometry = local->geometry().config(), .options = catalog.default_options(),
            .schema = std::nullopt, .follower_epoch = NewStoreId()};
    });
    {
        const auto lease = follower->Acquire();
        assert(lease && lease->store().ApplyReplicatedProgress(5U));
    }
    catalog.RunArchivePass();
    const auto seal = Records(archive, ReadDataDirManifest(data)->data_dir_id).back();
    const auto* entry = Entry(seal, follower->store_id());
    const auto* ordinary = Entry(seal, local->store_id());
    assert(entry && entry->state == WalArchiveTableState::kSealed && entry->revision == 5U && entry->time_bound_ms == 0U);
    assert(ordinary && ordinary->state == WalArchiveTableState::kSealed && ordinary->time_bound_ms != 0U);
}

void FollowerRestartPreservesEarlierRevisionCuts() {
    test::ScopedTempDir temporary("chunkdb-restore-follower-progress");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive", backup = root / "backup";
    StoreId directory{}, epoch{};
    std::uint64_t base = 0U;
    {
        TableCatalog catalog(ArchiveConfig(data, archive));
        WalArchiveTestAccess::Stop(catalog);
        const auto local = CreateDefault(catalog);
        const auto follower = catalog.Create("follower", [&] {
            return TableDefinition{.geometry = local->geometry().config(), .options = catalog.default_options(),
                .schema = std::nullopt, .follower_epoch = NewStoreId()};
        });
        directory = ReadDataDirManifest(data)->data_dir_id;
        epoch = follower->store_id();
        catalog.RunArchivePass();
        (void)catalog.BackupTo(backup, {});
        base = Completed(*follower);
        assert(base < 5U && follower->Acquire()->store().ApplyReplicatedProgress(5U));
        catalog.RunArchivePass();
        const auto published = Records(archive, directory).back();
        assert(Entry(published, epoch)->revision == 5U);
    }
    TableCatalog reopened(ArchiveConfig(data, archive));
    WalArchiveTestAccess::Stop(reopened);
    const auto follower = reopened.Require("follower");
    reopened.RunArchivePass();
    const auto regressed = Records(archive, directory).back();
    assert(Entry(regressed, epoch)->revision == base);
    assert(follower->Acquire()->store().ApplyReplicatedProgress(7U));
    reopened.RunArchivePass();
    const auto target = root / "restored";
    assert(RestoreArchiveRevision(backup, target, archive, 5U, "follower").revision == 5U);
    const auto refused = root / "refused";
    std::string error;
    try { (void)RestoreArchiveRevision(backup, refused, archive, 6U, "follower"); }
    catch (const std::runtime_error& failure) { error = failure.what(); }
    assert(error.find("follower progress regressed after restart; take a new backup") != std::string::npos);
    assert(error.find("available range [" + std::to_string(base) + ", 5]") != std::string::npos);
    backup_test::RefusesOpen(refused);
}

void PendingGrantStopsArchiveAndWrites() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-pending-grant");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data";
    auto config = ArchiveConfig(data, root / "archive");
    std::uint64_t before = 0U;
    {
        const auto catalog = std::make_shared<TableCatalog>(config);
        AwaitFirstPass(*catalog);
        const auto table = CreateDefault(*catalog);
        (void)catalog->Create("healthy", table->geometry().config(), catalog->default_options());
        (void)catalog->Create("other", table->geometry().config(), catalog->default_options());
        const auto users = test::MakeUsers(data, "admin", "admin-password");
        CommandEngine engine(EngineConfig{.require_auth = false, .users = users}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        catalog->RunArchivePass();
        before = catalog->ArchiveStatus()->last_seal_ms;
        {
            txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE", "1");
            assert(engine.Execute(session, "MIGRATE 'grant' GRANT WRITE ON healthy TO admin\r\n").starts_with("-ERR OUTCOME_UNKNOWN "));
        }
        assert(ReadMigrationJournal(data));
        const auto write = engine.Execute(session, "SET BLOCK 0 0 IN other bits = b'00000000000000000000000000000001'\r\n");
        assert(write.starts_with("-ERR INTERNAL ") && write.find(kMigrationRecoveryRequiredMessage) != std::string::npos);
        Throws([&] { catalog->RunArchivePass(); });
        assert(catalog->ArchiveStatus()->last_seal_ms == before);
    }
    TableCatalog recovered(config);
    AwaitFirstPass(recovered);
    assert(!ReadMigrationJournal(data) && recovered.ArchiveStatus()->last_seal_ms > before);
    Write(*recovered.Find("other"), 0, 0, 1U);
}

// Records of one chain, oldest first: each names the previous one, and only
// `starts` of them start a chain.
void CheckChain(const std::vector<WalArchiveRecord>& records, std::size_t starts) {
    std::size_t seen = 0U;
    for (std::size_t i = 0U; i < records.size(); ++i) {
        if (records[i].predecessor_ms == 0U) { ++seen; continue; }
        assert(i > 0U && records[i].predecessor_ms == records[i - 1U].captured_ms);
    }
    assert(seen == starts);
}

void ChainAndTimeBound() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-chain");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    {
        // A users file is captured and shipped by content.
        Users users;
        users.secret.fill(7U);
        std::filesystem::create_directories(data);
        TableCatalog catalog(Config(data));
        (void)CreateDefault(catalog);
        WriteUsersFile(data, users);
        assert(catalog.EnableFeature("wal_archive_time"));
    }
    StoreId directory{};
    {
        TableCatalog catalog(ArchiveConfig(data, archive));
        AwaitFirstPass(catalog);
        const auto table = catalog.Find("default");
        directory = ReadDataDirManifest(data)->data_dir_id;
        Write(*table, 0, 0, 1U);
        catalog.RunArchivePass();
        const auto record = Records(archive, directory).back();
        const auto* entry = Entry(record, table->store_id());
        assert(entry && entry->revision && entry->time_bound_ms != 0U && !entry->manifest.empty());
        assert(std::filesystem::exists(archive / WalArchiveTableDirName(table->store_id()) / entry->manifest));
        assert(!record.users.empty() && record.ledger.empty());
        assert(std::filesystem::exists(archive / WalArchiveDirectoryDirName(directory) / record.users));
        {
            auto lease = table->Acquire();
            const auto sealed = lease->store().ReadChunkState(0, 0);
            // Frames at or below the seal point took their times before the bound.
            assert(sealed.version <= *entry->revision && sealed.commit_time_ms <= entry->time_bound_ms);
        }
        Write(*table, 0, 0, 2U);
        {
            auto lease = table->Acquire();
            const auto later = lease->store().ReadChunkState(0, 0);
            // A frame above the seal point takes a time at or above the bound.
            assert(later.version > *entry->revision && later.commit_time_ms >= entry->time_bound_ms);
        }
        catalog.RunArchivePass();
    }
    {
        // A restart with archiving continues the chain.
        TableCatalog catalog(ArchiveConfig(data, archive));
        catalog.RunArchivePass();
    }
    auto records = Records(archive, directory);
    assert(records.size() >= 4U);
    CheckChain(records, 1U);
    // Unchanged users bytes ship once per process under the same name.
    assert(records.back().users == records.front().users);
    {
        // A start without archiving ends the chain.
        TableCatalog catalog(Config(data));
        assert(!std::filesystem::exists(data / std::string(kWalArchiveStagingName)));
    }
    {
        TableCatalog catalog(ArchiveConfig(data, archive));
        catalog.RunArchivePass();
    }
    records = Records(archive, directory);
    CheckChain(records, 2U);
}

void BackupCannotCrossNewChain() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-break");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive", backup = root / "backup";
    StoreId directory{};
    std::uint64_t old_capture = 0U;
    {
        TableCatalog catalog(ArchiveConfig(data, archive));
        AwaitFirstPass(catalog);
        (void)CreateDefault(catalog);
        catalog.RunArchivePass();
        const auto manifest = ReadDataDirManifest(data);
        directory = manifest->data_dir_id;
        // An older writer's known mask cannot admit this manifest.
        assert((manifest->features.incompat & ~kDefaultFeatures.incompat) == kFeatureWalArchive);
        (void)catalog.BackupTo(backup, {});
        old_capture = ReadBackupRecord(backup).created_at_ms;
        assert(ReadBackupRecord(backup).archive_anchor);
    }
    {
        TableCatalog catalog(Config(data));
        const auto table = catalog.Find("default");
        Write(*table, 0, 0, 9U);
        const auto lease = table->Acquire();
        assert(lease);
        lease->store().CheckpointForTests(0, 0);
        assert(!std::filesystem::exists(ChunkWalPath(lease->store().data_dir(), lease->store().geometry(), {0, 0})));
    }
#ifdef CHUNKDB_FAILPOINTS
    SetUnixMillisClockForTests(+[] { return std::uint64_t{1U}; });
#endif
    TableCatalog catalog(ArchiveConfig(data, archive));
    AwaitFirstPass(catalog);
#ifdef CHUNKDB_FAILPOINTS
    assert(catalog.ArchiveStatus()->last_seal_ms < old_capture);
    SetUnixMillisClockForTests(nullptr);
#endif
    catalog.RunArchivePass();
    const auto capture = catalog.ArchiveStatus()->last_seal_ms;
    const auto records = Records(archive, directory);
    assert(capture >= old_capture);
    const auto selected = std::find_if(records.begin(), records.end(),
        [&](const auto& record) { return record.captured_ms == capture; });
    assert(selected != records.end() && selected->chain != ReadBackupRecord(backup).archive_anchor->chain);
    const auto target = root / "restored";
    Throws([&] { (void)RestoreArchiveSeal(backup, target, archive, capture); });
    assert(!std::filesystem::exists(target));
}

void Retention() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-retention");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    auto config = ArchiveConfig(data, archive);
    config.wal_archive.retention = std::chrono::hours(1);
    const auto catalog = std::make_shared<TableCatalog>(config);
    WalArchiveTestAccess::Stop(*catalog);
    TableStatsTestAccess::Stop(*catalog);
    const auto table = CreateDefault(*catalog);
    const auto directory = ReadDataDirManifest(data)->data_dir_id;
    const auto files = archive / WalArchiveTableDirName(table->store_id());
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    WalArchiveTestAccess::SampleUsage(*catalog);
    assert(TableArchiveBytes(engine, session) == 0U);
    std::uint64_t before = 0U;
    for (std::uint32_t value = 1U; value <= 3U; ++value) {
        Write(*table, 0, 0, value);
        catalog->RunArchivePass();
        const auto reported = TableArchiveBytes(engine, session);
        std::uint64_t size = 0U;
        for (const auto& segment : Files(files, ".wal")) size += std::filesystem::file_size(segment);
        assert(reported > before && reported == size);
        before = reported;
    }
    WalArchiveTestAccess::AgeSeals(*catalog, std::chrono::hours(2));
    catalog->RunArchivePass();
    // The newest record older than the bound and every later one stay.
    const auto records = Records(archive, directory);
    assert(records.size() == 2U);
    for (const auto& segment : Files(files, ".wal")) {
        const auto name = segment.filename().string();
        assert(std::any_of(records.begin(), records.end(), [&](const auto& record) {
            const auto* entry = Entry(record, table->store_id());
            return entry && std::any_of(entry->files.begin(), entry->files.end(), [&](const auto& file) { return file.name == name; });
        }));
    }
    const auto segments = Files(files, ".wal");
    assert(segments.size() == 1U);
    const auto retained = TableArchiveBytes(engine, session);
    assert(retained < before && retained == std::filesystem::file_size(segments.front()));
    TableStatsTestAccess::Sample(*catalog);
    assert(engine.RenderMetrics().find("\nchunkdb_table_wal_archive_bytes{table=\"default\"} " +
        std::to_string(retained) + "\n") != std::string::npos);
}

void TableStatsWithUnavailableArchive() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-stats-unavailable");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto catalog = std::make_shared<TableCatalog>(ArchiveConfig(root / "data", root / "archive"));
    WalArchiveTestAccess::Stop(*catalog);
    TableStatsTestAccess::Stop(*catalog);
    const auto table = CreateDefault(*catalog);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    const auto path = root / "archive" / WalArchiveTableDirName(table->store_id());
    std::filesystem::create_directories(path);
    WalArchiveTestAccess::SampleUsage(*catalog);
    assert(TableArchiveBytes(engine, session) == 0U);
    Write(*table, 0, 0, 1U);
    // A regular file at the epoch directory is a portable directory-read failure.
    assert(std::filesystem::remove(path));
    AtomicWrite(path, {1U}, true, true);
    const auto unavailable = [&] {
        const auto reply = engine.Execute(session, "SHOW TABLE STATS default\r\n");
        assert(reply.starts_with("%22\r\n"));
        assert(reply.find("$14\r\npresent_blocks\r\n:1\r\n") != std::string::npos);
        assert(reply.find("$13\r\narchive_bytes\r\n:0\r\n") != std::string::npos);
        assert(reply.ends_with("$17\r\nwal_archive_bytes\r\n_\r\n$17\r\nwal_archive_state\r\n$11\r\nunavailable\r\n"));
        const auto metrics = engine.RenderMetrics();
        assert(metrics.find("\nchunkdb_table_wal_archive_bytes{table=\"default\"}") == std::string::npos);
        assert(metrics.find("\nchunkdb_table_archive_bytes{table=\"default\"} 0\n") != std::string::npos);
    };
    TableStatsTestAccess::Sample(*catalog);
    WalArchiveTestAccess::SampleUsage(*catalog);
    unavailable();
    assert(std::filesystem::remove(path));
    catalog->RunArchivePass();
    const auto retained = TableArchiveBytes(engine, session);
    assert(retained > 0U);
    const auto destination = path.parent_path();
    const auto saved = root / "removed-archive";
    std::filesystem::rename(destination, saved);
    // Both consumers keep returning the published observation until the
    // archiver observes the disappearance. Neither touches the destination.
    assert(TableArchiveBytes(engine, session) == retained);
    assert(engine.RenderMetrics().find("\nchunkdb_table_wal_archive_bytes{table=\"default\"} " +
        std::to_string(retained) + "\n") != std::string::npos);
    WalArchiveTestAccess::SampleUsage(*catalog);
    unavailable();
    std::filesystem::rename(saved, destination);
    WalArchiveTestAccess::SampleUsage(*catalog);
    assert(TableArchiveBytes(engine, session) == retained);
}

void ArchiveUsagePublishesOnlyCompleteBatches() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-stats-batches");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto catalog = std::make_shared<TableCatalog>(ArchiveConfig(root / "data", root / "archive"));
    WalArchiveTestAccess::Stop(*catalog);
    const auto table = CreateDefault(*catalog);
    const auto directory = root / "archive" / WalArchiveTableDirName(table->store_id());
    std::filesystem::create_directories(directory);
    for (std::size_t i = 1U; i <= 257U; ++i) {
        const auto revision = std::to_string(i);
        std::ofstream file(directory / ("C_0_0." + revision + "-" + revision + ".wal"), std::ios::binary);
        file.put('x');
        assert(file);
    }
    WalArchiveTestAccess::SampleUsage(*catalog);
    assert(!catalog->SampledWalArchiveUsage(table->store_id()).bytes);
    WalArchiveTestAccess::SampleUsage(*catalog);
    assert(catalog->SampledWalArchiveUsage(table->store_id()).bytes == 257U);
}

void RetentionPreservesRepeatedFiles() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-repeated-files");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    StoreId epoch{}, directory{}, chain{};
    {
        TableCatalog catalog(ArchiveConfig(data, archive));
        AwaitFirstPass(catalog);
        epoch = CreateDefault(catalog)->store_id();
        directory = ReadDataDirManifest(data)->data_dir_id;
    }
    auto chain_path = archive / WalArchiveDirectoryDirName(directory);
    const auto old_records = Records(archive, directory);
    chain = old_records.back().chain;
    for (const auto& record : old_records)
        std::filesystem::remove(chain_path / WalArchiveRecordName(record.captured_ms));
    const auto records_dir = archive / WalArchiveDirectoryDirName(directory);
    const auto table_dir = archive / WalArchiveTableDirName(epoch);
    const std::vector<std::uint8_t> bytes{1U};
    const auto digest = crypto::Sha256Of(bytes);
    const WalArchiveFile duplicate{"C_0_0.1-1.wal", 1U, Crc32(bytes), digest};
    const WalArchiveFile descriptor{"C_0_0.1.base", 1U, Crc32(bytes), digest};
    const WalArchiveFile image{"C_0_0.1.chk", 1U, Crc32(bytes), digest};
    const WalArchiveFile obsolete{"C_1_0.2-2.wal", 1U, Crc32(bytes), digest};
    const WalArchiveFile obsolete_image{"C_1_0.2.chk", 1U, Crc32(bytes), digest};
    for (const auto& file : {duplicate, descriptor, image, obsolete, obsolete_image})
        AtomicWrite(table_dir / file.name, bytes, true, true);
    // Age the records deterministically. The kept record re-lists the same
    // segment, descriptor and image, as staging can do after a restart.
    const auto manifest = WalArchiveContentName("table.1", bytes) + ".manifest";
    const WalArchiveRecord first{directory, 1U, 0U, "", "",
        {{"default", epoch, 2U, 1U, 1U, manifest, {duplicate, descriptor, image, obsolete, obsolete_image},
            WalArchiveTableState::kSealed}}, chain};
    const WalArchiveRecord kept{directory, 2U, 1U, "", "",
        {{"default", epoch, 2U, 2U, 1U, manifest, {duplicate, descriptor, image}, WalArchiveTableState::kSealed}}, chain};
    for (auto record : {first, kept}) {
        SetWalArchiveCoverage(record);
        AtomicWrite(records_dir / WalArchiveRecordName(record.captured_ms), SerializeWalArchiveRecord(record), true, true);
    }
    AtomicWrite(data / kWalArchiveStagingName / kWalArchiveChainName, SerializeWalArchiveChain(directory, kept.captured_ms), true, true);
    std::filesystem::remove(data / kWalArchiveStagingName / "last");
    auto config = ArchiveConfig(data, archive);
    config.wal_archive.retention = std::chrono::hours(1);
    TableCatalog catalog(config);
    AwaitFirstPass(catalog);
    assert(!catalog.ArchiveStatus()->error);
    assert(!std::filesystem::exists(records_dir / WalArchiveRecordName(first.captured_ms)));
    assert(std::filesystem::exists(records_dir / WalArchiveRecordName(kept.captured_ms)));
    assert(LoadFile(table_dir / duplicate.name) == bytes && LoadFile(table_dir / descriptor.name) == bytes);
    assert(LoadFile(table_dir / image.name) == bytes);
    assert(!std::filesystem::exists(table_dir / obsolete.name));
    assert(!std::filesystem::exists(table_dir / obsolete_image.name));
}

void SlotsKeepTheirSegments() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-slot");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", archive = root / "archive";
    TableCatalog catalog(ArchiveConfig(data, archive));
    const auto table = CreateDefault(catalog);
    (void)table->CreateFeedSlot("consumer");
    Write(*table, 0, 0, 1U);
    catalog.RunArchivePass();
    const auto local = data / "tables/default" / kFeedArchiveDirName;
    assert(Files(archive / WalArchiveTableDirName(table->store_id()), ".wal").size() == 1U);
    assert(Files(local, ".wal").size() == 1U);
    table->DropFeedSlot("consumer");
    catalog.RunArchivePass();
    assert(Files(local, ".wal").empty());
}

#ifndef _WIN32
void CancelStalledArchiveCommand() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-cancel");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto started = root / "started", ready = root / "ready";
    auto config = Config(root / "data");
    config.wal_archive.command = "test -f \"" + ready.string() + "\" && exit 1; touch \"" +
        started.string() + "\"; sleep 10 # %p";
    config.wal_archive.interval = std::chrono::hours(24);
    TableCatalog catalog(config);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!std::filesystem::exists(started)) {
        assert(std::chrono::steady_clock::now() < deadline);
        std::this_thread::yield();
    }
    const auto stopping = std::chrono::steady_clock::now();
    WalArchiveTestAccess::Stop(catalog);
    assert(std::chrono::steady_clock::now() - stopping < std::chrono::seconds(5));
    assert(catalog.ArchiveStatus()->error && catalog.ArchiveStatus()->staged_bytes > 0U);
    AtomicWrite(ready, {1U}, true, true);
}

void CommandArchiveRejectsChangedSegment() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-changed-command");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data", copies = root / "copies";
    const auto change = root / "change", stop_seal = root / "stop-seal";
    auto config = Config(data);
    config.wal_archive.interval = std::chrono::hours(24);
    config.wal_archive.command = "case '%f' in *.wal) if test -f '" + change.string() +
        "'; then printf x >> \"%p\"; fi;; */seal.*) if test -f '" + stop_seal.string() +
        "'; then exit 1; fi;; esac; " + CopyArchiveCommand(copies);
    TableCatalog catalog(config);
    AwaitFirstPass(catalog);
    WalArchiveTestAccess::Stop(catalog);
    const auto table = CreateDefault(catalog);
    const auto directory = ReadDataDirManifest(data)->data_dir_id;
    const auto prior = Records(copies, directory);
    Write(*table, 0, 0, 1U);
    table->Acquire()->store().CheckpointForTests(0, 0);
    const auto original = LoadFile(Files(data / "tables/default" / kFeedArchiveDirName, ".wal").at(0));
    const auto staging = data / kWalArchiveStagingName;
    AtomicWrite(change, {1U}, true, true);
    Throws([&] { catalog.RunArchivePass(); });
    assert(Records(copies, directory) == prior && Records(staging, directory).empty());
    const auto wal = Files(staging / WalArchiveTableDirName(table->store_id()), ".wal").at(0);
    const auto changed = LoadFile(wal);
    assert(changed.size() == original.size() + 1U);
    std::filesystem::remove(change);
    AtomicWrite(wal, original, true, true);
    // The next pass must also enforce the digest frozen in an outstanding seal.
    AtomicWrite(stop_seal, {1U}, true, true);
    Throws([&] { catalog.RunArchivePass(); });
    assert(Records(staging, directory).size() == 1U);
    std::filesystem::remove(stop_seal);
    const auto replaced = RewriteWalStoreId(original, {}, table->store_id(), NewStoreId(), table->Acquire()->store().features());
    assert(replaced != original && Crc32(replaced) == Crc32(original));
    AtomicWrite(wal, replaced, true, true);
    Throws([&] { catalog.RunArchivePass(); });
    assert(Records(copies, directory) == prior && Records(staging, directory).size() == 1U);
    assert(LoadFile(copies / WalArchiveTableDirName(table->store_id()) / wal.filename()) == original);
    std::filesystem::rename(wal, root / "withheld.wal");
    Throws([&] { catalog.RunArchivePass(); });
    assert(Records(copies, directory) == prior && Records(staging, directory).size() == 1U);
    AtomicWrite(wal, original, true, true);
    catalog.RunArchivePass();
    std::ostringstream findings;
    assert(VerifyWalArchive(copies, findings).errors == 0U);
}

void CommandArchiveChecksDroppedTableSegments() {
    // An activated feature keeps the schema version but changes the manifest.
    for (const bool activate : {false, true}) {
        test::ScopedTempDir temporary("chunkdb-wal-archive-dropped-command");
        const auto root = std::filesystem::canonical(temporary.path());
        const auto data = root / "data", copies = root / "copies", stop_seal = root / "stop-seal";
        auto config = Config(data);
        if (activate) {
            { TableCatalog created(config); }
            auto legacy = *ReadDataDirManifest(data);
            legacy.features.incompat &= ~kFeatureWriteTags;
            AtomicWrite(DataDirManifestPath(data), SerializeDataDirManifest(legacy), true, true);
        }
        config.wal_archive.interval = std::chrono::hours(24);
        config.wal_archive.command = "case '%f' in */seal.*) if test -f '" + stop_seal.string() +
            "'; then exit 1; fi;; esac; " + CopyArchiveCommand(copies);
        TableCatalog catalog(config);
        AwaitFirstPass(catalog);
        WalArchiveTestAccess::Stop(catalog);
        const auto table = CreateDefault(catalog);
        const auto directory = ReadDataDirManifest(data)->data_dir_id;
        const auto name = WalArchiveTableDirName(table->store_id());
        const auto staging = data / kWalArchiveStagingName;
        AtomicWrite(stop_seal, {1U}, true, true);
        Write(*table, 0, 0, 1U);
        Throws([&] { catalog.RunArchivePass(); });
        assert(Records(staging, directory).size() == 1U && Files(staging / name, ".manifest").size() == 1U);
        if (activate) assert(catalog.EnableFeature("write_tags"));
        // The outstanding seal lists the manifest but not this segment.
        Write(*table, 0, 0, 2U);
        Throws([&] { catalog.RunArchivePass(); });
        assert(Files(staging / name, ".wal").size() == 2U);
        assert(Files(staging / name, ".manifest").size() == (activate ? 2U : 1U));
        catalog.Drop("default");
        std::filesystem::remove(stop_seal);
        catalog.RunArchivePass();
        assert(!catalog.ArchiveStatus()->error && !std::filesystem::exists(staging / name));
        assert(Files(copies / name, ".wal").size() == 2U);
    }
}

void CommandArchive() {
    test::ScopedTempDir temporary("chunkdb-wal-archive-command");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto data = root / "data with spaces", copies = root / "copies";
    auto config = Config(data);
    config.wal_archive.interval = std::chrono::hours(24);
    const auto ready = root / "ready";
    config.wal_archive.command = "test -f \"" + ready.string() + "\" && " + CopyArchiveCommand(copies);
    StoreId epoch{};
    {
        const auto catalog = std::make_shared<TableCatalog>(config);
        WalArchiveTestAccess::Stop(*catalog);
        const auto table = CreateDefault(*catalog);
        epoch = table->store_id();
        Write(*table, 0, 0, 1U);
        Throws([&] { catalog->RunArchivePass(); });
        const auto status = catalog->ArchiveStatus();
        assert(status && status->mode == "command" && status->error);
        // The sealed segment waits staged for the next pass.
        const auto segments = Files(data / kWalArchiveStagingName / WalArchiveTableDirName(epoch), ".wal");
        assert(segments.size() == 1U);
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
        assert(TableArchiveBytes(engine, session) == std::filesystem::file_size(segments.front()));
        assert(Files(data / "tables/default" / kFeedArchiveDirName, ".wal").empty());
    }
    AtomicWrite(ready, {1U}, true, true);
    {
        const auto catalog = std::make_shared<TableCatalog>(config);
        catalog->RunArchivePass();
        assert(!catalog->ArchiveStatus()->error);
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
        assert(TableArchiveBytes(engine, session) == 0U);
    }
    assert(!std::filesystem::exists(data / std::string(kWalArchiveStagingName) / WalArchiveTableDirName(epoch)));
    assert(Files(copies / WalArchiveTableDirName(epoch), ".wal").size() == 1U);
    const auto directory = ReadDataDirManifest(data)->data_dir_id;
    const auto records = Records(copies, directory);
    assert(!records.empty());
    assert(std::any_of(records.begin(), records.end(), [&](const auto& record) {
        const auto* entry = Entry(record, epoch);
        return entry && std::any_of(entry->files.begin(), entry->files.end(),
            [](const auto& file) { return file.name.ends_with(".wal"); });
    }));
}
#endif

}  // namespace

int main() {
    RecordSections();
    RecordFormat();
    RejectMalformedArchiveSources();
    Configuration();
    DirectoryArchive();
    EmptyReadsDoNotAllocateWalPrefixes();
    ChangedMetadata();
    ExistingArchiveFileMustMatch();
    RetrySyncsExistingArchiveFiles();
    RestoreTableCreatedAfterBackupWithOwner();
    ArchiveRestoreRefusesIncompleteBaseline();
    BusyTableLeavesHealthySeals();
    FencedTableLeavesHealthySealsAndRetention();
    ArchiveShowStatus();
    ArchiveUsesCatalogFenceEpoch();
    FollowerSealHasNoLocalTimeBound();
    PendingGrantStopsArchiveAndWrites();
    ChainAndTimeBound();
    BackupCannotCrossNewChain();
    Retention();
    TableStatsWithUnavailableArchive();
    ArchiveUsagePublishesOnlyCompleteBatches();
    RetentionPreservesRepeatedFiles();
    SlotsKeepTheirSegments();
#ifndef _WIN32
    CommandArchive();
    CommandArchiveRejectsChangedSegment();
    CommandArchiveChecksDroppedTableSegments();
    CancelStalledArchiveCommand();
#endif
    ArchiveSessionCompatibility();
    NewChainRefusesOldSeals();
    SealRecordsLastTransaction();
    ArchiveRecordReadLimits();
    ArchiveStagingRetryKeepsOriginalsUntilParentSync();
    ArchiveCleanupKeepsRetryRecord();
    RestoreChainSelection();
    ExactSealChecksDeletionFloor();
    ArchiveRejectsDamagedSegment();
    ArchiveRequiresPinnedReplayImage();
    ArchiveCaptureSerializesCatalogChanges();
    RestoreRevisionSelection();
    RestoreRevisionKeepsArchivedIndexActivation();
    RestoreRevisionMatchesModel();
#ifdef CHUNKDB_FAILPOINTS
    RestoreTimeMatchesModel();
    ArchiveRestoreAcrossWriteTagsActivation();
    RestoreTimeWithAppliedSchema(false);
    RestoreTimeWithAppliedSchema(true);
    RestoreTimeWaitsForAQuietCut();
    ArchiveTimeFloorSurvivesRestart();
#endif
    RestoreRevisionRangeAndTableSelection();
    RestoreRevisionRejectsBrokenChains();
    RestoreRevisionRejectsMissingTransactionMember();
    RestoreRevisionRejectsDivergentBackupBase();
    RestoreRevisionAcceptsRewrittenSchemaImage();
    TombstoneCompactionEndsRevisionCoverage();
    FollowerRestartPreservesEarlierRevisionCuts();
    std::cout << "wal archive tests passed\n";
    return 0;
}
