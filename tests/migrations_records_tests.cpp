#include <cassert>
#include <fstream>
#include <iostream>
#include <sstream>

#include "chunkdb/crc32.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "feature_flags.hpp"
#include "feed_slot_records.hpp"
#include "migrations_records.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "directory_alias_test_utils.hpp"
#include "catalog_test_utils.hpp"
#include "chunk_coordinate_index.hpp"
#include "verify.hpp"
#include "scram.hpp"
#include "user_registry.hpp"
#include "users.hpp"

namespace {
using namespace chunkdb;
using Bytes = std::vector<std::uint8_t>;

void Save(const std::filesystem::path& path, const Bytes& bytes) {
    std::filesystem::create_directories(path.parent_path());
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    assert(output.good());
}
template <typename Fn> void Reject(Fn&& fn) {
    bool rejected = false;
    try { fn(); } catch (const std::exception&) { rejected = true; }
    assert(rejected);
}
void Checksum(Bytes& bytes) {
    const auto crc = Crc32(bytes.data(), bytes.size() - 4U);
    for (unsigned i = 0; i < 4U; ++i) bytes[bytes.size() - 4U + i] = static_cast<std::uint8_t>(crc >> (8U * i));
}

struct Fixture {
    test::ScopedTempDir directory{"chunkdb-migrations-records"};
    std::filesystem::path root = directory.path();
    StoreId data_id{};
    StoreManifest table;
    Bytes before;
    Bytes after;
    MigrationRecord record{"set_options", 1234U, "admin", "ALTER TABLE default SET checkpoint_updates = 512"};
    Fixture() {
        StoreConfig config;
        config.data_dir = root;
        config.geometry = {2U, 2U, 2U, 1U, 8U};
        { TableCatalog catalog(CatalogConfigFromStoreConfig(config)); (void)test::CreateBitsTable(catalog, config.geometry); }
        auto manifest = *ReadDataDirManifest(root);
        data_id = manifest.data_dir_id;
        manifest.features.incompat |= kFeatureMigrations;
        Save(DataDirManifestPath(root), SerializeDataDirManifest(manifest));
        table = *ReadStoreManifest(root / "tables/default");
        before = SerializeStoreManifest(table);
        auto next = table;
        auto options = DecodeTableOptions(next.options);
        options.checkpoint_update_interval = 512U;
        next.options = EncodeTableOptions(options);
        after = SerializeStoreManifest(next);
    }
    MigrationJournal Journal() const {
        MigrationJournal journal;
        journal.data_dir_id = data_id; journal.record = record;
        journal.table = "default"; journal.table_id = table.store_id;
        journal.files = {{"tables/default/table.manifest", before, after},
                         {std::string(kMigrationsFileName), std::nullopt, EncodeMigrationRecords(data_id, {record})}};
        return journal;
    }
    std::pair<VerifyCounters, std::string> Verify() const {
        std::ostringstream output;
        const auto counters = VerifyDataDirectory(root, output);
        return {counters, output.str()};
    }
};

void Records() {
    Fixture fixture;
    assert(ReadMigrationRecords(fixture.root).empty());
    auto second = fixture.record;
    second.name = std::string(63U, 'a'); second.user.clear(); second.applied_ms = 1U;
    second.statement = "ALTER TABLE default  SET checkpoint_updates = 512";
    const std::vector<MigrationRecord> records{fixture.record, second};
    const auto bytes = EncodeMigrationRecords(fixture.data_id, records);
    assert(DecodeMigrationRecords(bytes, fixture.data_id) == records); // Wall clock need not grow.
    Save(fixture.root / kMigrationsFileName, bytes);
    assert(ReadMigrationRecords(fixture.root) == records);
    assert(fixture.Verify().first.errors == 0U);
    auto foreign = fixture.data_id; foreign[0] ^= 1U;
    Reject([&] { (void)DecodeMigrationRecords(bytes, foreign); });
    Reject([&] { (void)EncodeMigrationRecords(fixture.data_id, {fixture.record, fixture.record}); });
    for (const auto& name : {"", "9name", "UPPER", "a/b", "a b", "a'quote"})
        Reject([&] { RequireValidMigrationName(name); });
    Reject([&] { RequireValidMigrationName(std::string(64U, 'a')); });
    auto empty = fixture.record; empty.statement.clear();
    Reject([&] { (void)EncodeMigrationRecords(fixture.data_id, {empty}); });
    auto newline = fixture.record; newline.statement += "\nPING";
    Reject([&] { (void)EncodeMigrationRecords(fixture.data_id, {newline}); });
}

void RecordTextWithoutGrammar() {
    Fixture fixture;
    auto record = fixture.record;
    record.statement = "FUTURE SCHEMA STATEMENT 'данные'";
    const auto encoded = EncodeMigrationRecords(fixture.data_id, {record});
    assert(DecodeMigrationRecords(encoded, fixture.data_id) == std::vector<MigrationRecord>{record});
    Save(fixture.root / kMigrationsFileName, encoded);
    assert(ReadMigrationRecords(fixture.root) == std::vector<MigrationRecord>{record});
    StoreConfig config; config.data_dir = fixture.root; config.geometry_fields = 0U;
    {
        auto catalog = std::make_shared<TableCatalog>(CatalogConfigFromStoreConfig(config));
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3").front() == '%');
        assert(engine.Execute(session, "MIGRATE 'set_options' ALTER TABLE default SET checkpoint_updates = 512").rfind("-ERR MIGRATION_MISMATCH ", 0U) == 0U);
        assert(engine.Execute(session, "MIGRATE 'new_step' ALTER TABLE default SET checkpoint_updates = 1024") == "+applied\r\n");
        assert(catalog->Migrations().size() == 2U && catalog->Migrations().front() == record);
    }
    assert(fixture.Verify().first.errors == 0U);
}

void RecordTextUtf8() {
    Fixture fixture;
    const std::string prefix = "ALTER TABLE default ADD COLUMN label text(128) NULL DEFAULT '";
    for (const auto& invalid : {std::string("\xc0\xaf", 2), std::string("\xed\xa0\x80", 3),
                               std::string("\xf4\x90\x80\x80", 4), std::string("\xe2\x82", 2),
                               std::string("\x80", 1)}) {
        auto bad = fixture.record; bad.statement = prefix + invalid + "'";
        Reject([&] { (void)EncodeMigrationRecords(fixture.data_id, {bad}); });
        auto good = bad; good.statement = prefix + std::string(invalid.size(), 'a') + "'";
        auto bytes = EncodeMigrationRecords(fixture.data_id, {good});
        const auto at = 28U + 20U + good.name.size() + good.user.size() + prefix.size();
        std::copy(invalid.begin(), invalid.end(), bytes.begin() + static_cast<std::ptrdiff_t>(at));
        Checksum(bytes);
        Reject([&] { (void)DecodeMigrationRecords(bytes, fixture.data_id); });
    }
    auto maximum = fixture.record; maximum.statement = std::string(65536U, 'x');
    assert(DecodeMigrationRecords(EncodeMigrationRecords(fixture.data_id, {maximum}), fixture.data_id)[0] == maximum);
    maximum.statement += 'x';
    Reject([&] { (void)EncodeMigrationRecords(fixture.data_id, {maximum}); });
    for (const char forbidden : {'\r', '\n', '\0'}) {
        auto bad = fixture.record; bad.statement += forbidden;
        Reject([&] { (void)EncodeMigrationRecords(fixture.data_id, {bad}); });
    }
}

void RecordDamage() {
    Fixture fixture;
    const auto valid = EncodeMigrationRecords(fixture.data_id, {fixture.record});
    for (std::size_t cut = 0; cut < valid.size(); ++cut) {
        Bytes short_bytes(valid.begin(), valid.begin() + static_cast<std::ptrdiff_t>(cut));
        Reject([&] { (void)DecodeMigrationRecords(short_bytes, fixture.data_id); });
    }
    for (const auto offset : {0U, 4U, 6U, 8U, 24U, 28U}) {
        auto corrupt = valid; corrupt[offset] ^= 0x80U; Checksum(corrupt);
        Reject([&] { (void)DecodeMigrationRecords(corrupt, fixture.data_id); });
    }
    auto corrupt = valid; corrupt.back() ^= 1U;
    Save(fixture.root / kMigrationsFileName, corrupt);
    assert(fixture.Verify().second.find("migration_records_invalid") != std::string::npos);
    assert(LoadFile(fixture.root / kMigrationsFileName) == corrupt);
    auto trailing = valid; trailing.insert(trailing.end() - 4, 0U); Checksum(trailing);
    Reject([&] { (void)DecodeMigrationRecords(trailing, fixture.data_id); });
    auto second = fixture.record; second.name = "set_optiooz"; // Same length as first name.
    auto duplicate = EncodeMigrationRecords(fixture.data_id, {fixture.record, second});
    const auto first_bytes = 20U + fixture.record.name.size() + fixture.record.user.size() + fixture.record.statement.size();
    std::copy(fixture.record.name.begin(), fixture.record.name.end(), duplicate.begin() + static_cast<std::ptrdiff_t>(28U + first_bytes + 4U));
    Checksum(duplicate);
    Reject([&] { (void)DecodeMigrationRecords(duplicate, fixture.data_id); });
}

void JournalAndVerification() {
    Fixture fixture;
    const auto journal = fixture.Journal();
    const auto encoded = EncodeMigrationJournal(journal);
    const auto decoded = DecodeMigrationJournal(encoded);
    assert(decoded.data_dir_id == journal.data_dir_id && decoded.record == journal.record);
    assert(decoded.files.size() == 2U && decoded.files.front().after == fixture.after);
    ValidateMigrationJournal(fixture.root, decoded);
    bool published = false;
    WriteMigrationJournal(fixture.root, journal, &published); assert(published);
    assert(ReadMigrationJournal(fixture.root)->record == fixture.record);
    const auto [counts, output] = fixture.Verify();
    assert(counts.errors == 0U && output.find("migration_recovery_pending") != std::string::npos);
    assert(LoadFile(fixture.root / "tables/default/table.manifest") == fixture.before);
    assert(LoadFile(fixture.root / kMigrationPendingFileName) == encoded); // Verifier never completes it.
    Save(fixture.root / "tables/default/table.manifest", fixture.after);
    ValidateMigrationJournal(fixture.root, journal); // Partial publication is resumable.
    Save(fixture.root / kMigrationsFileName, journal.files.back().after);
    ValidateMigrationJournal(fixture.root, journal); // Completed publication is resumable too.
}

Bytes UncheckedLedgerOnlyJournal(const StoreId& id, const MigrationRecord& record) {
    Bytes bytes{'C', 'K', 'M', 'J', 1U, 0U, 0U, 0U};
    bytes.insert(bytes.end(), id.begin(), id.end());
    const auto text = [&](std::string_view value) {
        WriteLe32(bytes, static_cast<std::uint32_t>(value.size()));
        bytes.insert(bytes.end(), value.begin(), value.end());
    };
    text(record.name); WriteLe64(bytes, record.applied_ms); text(record.user); text(record.statement);
    bytes.push_back(0U); text(""); bytes.insert(bytes.end(), 16U, 0U); text("");
    WriteLe32(bytes, 1U); text(kMigrationsFileName); bytes.push_back(0U);
    const auto ledger = EncodeMigrationRecords(id, {record});
    WriteLe32(bytes, static_cast<std::uint32_t>(ledger.size()));
    bytes.insert(bytes.end(), ledger.begin(), ledger.end());
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

void ConditionalLedgerOnlyCodec() {
    const std::vector<std::string> statements{
        "CREATE TABLE IF NOT EXISTS default (ignored i8 DEFAULT 1000) CHUNK 8 x 8",
        "ALTER TABLE default ADD COLUMN IF NOT EXISTS bits u8",
        "ALTER TABLE default DROP COLUMN IF EXISTS absent",
        "CREATE SLOT IF NOT EXISTS 'first' ON default",
        "DROP SLOT IF EXISTS 'absent' ON default",
        "DROP TABLE IF EXISTS absent"};
    for (auto statement : statements) {
        Fixture fixture;
        if (statement.find("ADD COLUMN") != std::string::npos)
            statement = "ALTER TABLE default ADD COLUMN IF NOT EXISTS " + fixture.table.schema.columns.front().name + " u8";
        fixture.table.features.incompat |= kFeatureFeedSlots;
        fixture.before = SerializeStoreManifest(fixture.table);
        Save(fixture.root / "tables/default/table.manifest", fixture.before);
        const auto slots = SerializeFeedSlotRecords({fixture.table.store_id, 0U, {{"first", 0U, false}}});
        Save(fixture.root / "tables/default/chunkdb.slots", slots);
        auto record = fixture.record; record.statement = statement;
        MigrationJournal journal;
        journal.data_dir_id = fixture.data_id; journal.record = record;
        if (!statement.starts_with("DROP TABLE")) { journal.table = "default"; journal.table_id = fixture.table.store_id; }
        journal.files = {{std::string(kMigrationsFileName), std::nullopt, EncodeMigrationRecords(fixture.data_id, {record})}};
        const auto encoded = EncodeMigrationJournal(journal);
        const auto decoded = DecodeMigrationJournal(encoded);
        assert(EncodeMigrationJournal(decoded) == encoded);
        ValidateMigrationJournal(fixture.root, decoded);
        WriteMigrationJournal(fixture.root, decoded);
        const auto pending = LoadFile(fixture.root / kMigrationPendingFileName);
        const auto verified = fixture.Verify();
        assert(verified.first.errors == 0U && verified.second.find("migration_recovery_pending") != std::string::npos);
        assert(LoadFile(fixture.root / kMigrationPendingFileName) == pending);
        assert(ReadMigrationRecords(fixture.root).empty());
        CompleteMigrationJournal(fixture.root, decoded);
        assert(!ReadMigrationJournal(fixture.root) && ReadMigrationRecords(fixture.root) == std::vector<MigrationRecord>{record});
        assert(LoadFile(fixture.root / "tables/default/table.manifest") == fixture.before);
        assert(LoadFile(fixture.root / "tables/default/chunkdb.slots") == slots);
    }
}

void SlotImageDimensions() {
    Fixture fixture;
    fixture.table.features.incompat |= kFeatureFeedSlots;
    fixture.before = SerializeStoreManifest(fixture.table);
    Save(fixture.root / "tables/default/table.manifest", fixture.before);
    FeedSlotRecords records{fixture.table.store_id, 0U, {{"first", 0U, false}}};
    const auto before = SerializeFeedSlotRecords(records);
    records.slots.clear(); records.dims = 3U;
    const auto after = SerializeFeedSlotRecords(records);
    Save(fixture.root / "tables/default/chunkdb.slots", before);
    auto record = fixture.record; record.statement = "DROP SLOT 'first' ON default";
    MigrationJournal journal;
    journal.data_dir_id = fixture.data_id; journal.record = record;
    journal.table = "default"; journal.table_id = fixture.table.store_id;
    journal.files = {{"tables/default/chunkdb.slots", before, after},
        {std::string(kMigrationsFileName), std::nullopt, EncodeMigrationRecords(fixture.data_id, {record})}};
    const auto pending = EncodeMigrationJournal(journal);
    Save(fixture.root / kMigrationPendingFileName, pending);
    Reject([&] { CompleteMigrationJournal(fixture.root, journal); });
    assert(LoadFile(fixture.root / "tables/default/chunkdb.slots") == before);
    assert(LoadFile(fixture.root / kMigrationPendingFileName) == pending);
    assert(!std::filesystem::exists(fixture.root / kMigrationsFileName));
}

void SlotImageRequiresPartitionsFeature() {
    for (const bool partitioned_before : {false, true}) {
        Fixture fixture;
        fixture.table.features.incompat &= ~kFeatureSlotPartitions;
        const auto manifest = SerializeStoreManifest(fixture.table);
        const auto manifest_path = "tables/default/table.manifest";
        const auto slots_path = "tables/default/chunkdb.slots";
        Save(fixture.root / manifest_path, manifest);
        FeedSlotRecords records{fixture.table.store_id, 0U, {{"first", 0U, false}}};
        if (partitioned_before) records.slots.front().partitions.resize(2U);
        const auto before = SerializeFeedSlotRecords(records);
        Save(fixture.root / slots_path, before);
        records.slots.front().partitions.clear();
        records.slots.push_back({"next", 0U, false});
        if (!partitioned_before) records.slots.back().partitions.resize(2U);
        const auto after = SerializeFeedSlotRecords(records);
        auto journal = fixture.Journal();
        journal.record.statement = "CREATE SLOT 'next' ON default";
        journal.files = {{manifest_path, manifest, manifest}, {slots_path, before, after},
            {std::string(kMigrationsFileName), std::nullopt, EncodeMigrationRecords(fixture.data_id, {journal.record})}};
        const auto pending = EncodeMigrationJournal(journal);
        Save(fixture.root / kMigrationPendingFileName, pending);
        Reject([&] { CompleteMigrationJournal(fixture.root, journal); });
        assert(LoadFile(fixture.root / manifest_path) == manifest);
        assert(LoadFile(fixture.root / slots_path) == before);
        assert(LoadFile(fixture.root / kMigrationPendingFileName) == pending);
        assert(!std::filesystem::exists(fixture.root / kMigrationsFileName));
    }
}

void JournalStatementRestrictions() {
    Fixture fixture;
    const auto unsupported = [](auto&& call) {
        bool rejected = false;
        try { call(); }
        catch (const std::runtime_error& error) {
            assert(std::string(error.what()).find("unsupported pending statement or parameters") != std::string::npos);
            rejected = true;
        }
        assert(rejected);
    };
    for (const auto* statement : {"PING", "CREATE USER ghost VERIFIER $1"}) {
        auto record = fixture.record; record.statement = statement;
        // Completed records may retain arbitrary historical grammar, but a
        // pending decision must describe supported DDL with no parameters.
        MigrationJournal journal;
        journal.data_dir_id = fixture.data_id; journal.record = record;
        journal.files = {{std::string(kMigrationsFileName), std::nullopt,
                          EncodeMigrationRecords(fixture.data_id, {record})}};
        unsupported([&] { (void)EncodeMigrationJournal(journal); });
        const auto bytes = UncheckedLedgerOnlyJournal(fixture.data_id, record);
        unsupported([&] { (void)DecodeMigrationJournal(bytes); });
        Save(fixture.root / kMigrationPendingFileName, bytes);
        unsupported([&] { (void)ReadMigrationJournal(fixture.root); });
        assert(fixture.Verify().second.find("migration_pending_invalid") != std::string::npos);
        assert(LoadFile(fixture.root / kMigrationPendingFileName) == bytes);
        assert(LoadFile(fixture.root / "tables/default/table.manifest") == fixture.before);
    }
}

void JournalDamage() {
    Fixture fixture;
    const auto valid = fixture.Journal();
    const auto encoded = EncodeMigrationJournal(valid);
    for (std::size_t cut = 0; cut < encoded.size(); ++cut) {
        Bytes short_bytes(encoded.begin(), encoded.begin() + static_cast<std::ptrdiff_t>(cut));
        Reject([&] { (void)DecodeMigrationJournal(short_bytes); });
    }
    for (const auto path : {"../chunkdb.users", "/chunkdb.users", "tables/other/table.manifest", "tables/default/../../chunkdb.users"}) {
        auto bad = valid; bad.files.front().path = path;
        Reject([&] { (void)EncodeMigrationJournal(bad); });
    }
    auto bad = valid; bad.files.erase(bad.files.begin()); // Ledger alone must not claim ALTER.
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = valid; std::swap(bad.files.front(), bad.files.back());
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = valid; bad.files.insert(bad.files.begin(), bad.files.front());
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = valid; bad.files.back().after = EncodeMigrationRecords(fixture.data_id, {});
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = valid; bad.table_id[0] ^= 1U;
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    auto corrupted = encoded; corrupted.back() ^= 1U;
    Save(fixture.root / kMigrationPendingFileName, corrupted);
    assert(fixture.Verify().second.find("migration_pending_invalid") != std::string::npos);
    assert(LoadFile(fixture.root / kMigrationPendingFileName) == corrupted);
}

void ParticipantPathsBeforeImages() {
    Fixture fixture;
    const auto journal = fixture.Journal();
    const auto valid = EncodeMigrationJournal(journal);
    const auto first_participant = 73U + journal.record.name.size() + journal.record.user.size() +
        journal.record.statement.size() + journal.table.size() + journal.operation_name.size();
    assert(ReadLe32(valid, first_participant - 4U) == journal.files.size());
    const auto ledger_begin = first_participant + 13U + journal.files[0].path.size() +
        journal.files[0].before->size() + journal.files[0].after.size();
    assert(ReadLe32(valid, ledger_begin) == kMigrationsFileName.size());
    const auto check = [&](std::initializer_list<std::string_view> paths, std::string_view diagnostic) {
        Bytes bytes(valid.begin(), valid.begin() + static_cast<std::ptrdiff_t>(first_participant - 4U));
        WriteLe32(bytes, static_cast<std::uint32_t>(paths.size() + 1U));
        for (const auto path : paths) {
            WriteLe32(bytes, static_cast<std::uint32_t>(path.size()));
            bytes.insert(bytes.end(), path.begin(), path.end());
            bytes.push_back(1U);
            // Bad native images deliberately precede the path-set diagnosis.
            WriteLe32(bytes, 1U); bytes.push_back(0U);
            WriteLe32(bytes, 1U); bytes.push_back(0U);
        }
        bytes.insert(bytes.end(), valid.begin() + static_cast<std::ptrdiff_t>(ledger_begin), valid.end() - 4);
        WriteLe32(bytes, Crc32(bytes));
        const auto expect_rejected = [&](const auto& read) {
            try {
                read();
            } catch (const std::runtime_error& error) {
                assert(std::string_view(error.what()).find(diagnostic) != std::string_view::npos);
                return;
            }
            assert(false && "invalid migration participant paths were admitted");
        };
        expect_rejected([&] { (void)DecodeMigrationJournal(bytes); });
        Save(fixture.root / kMigrationPendingFileName, bytes);
        expect_rejected([&] { (void)ReadMigrationJournal(fixture.root); });
    };
    check({journal.files[0].path, journal.files[0].path}, "duplicate participant");
    check({kUsersFileName, journal.files[0].path}, "missing or unrelated operation participant");
}

void DiskIdentity() {
    Fixture fixture;
    const auto journal = fixture.Journal();
    auto foreign = journal; foreign.data_dir_id[0] ^= 1U;
    Reject([&] { ValidateMigrationJournal(fixture.root, foreign); });
    auto third = fixture.table;
    auto options = DecodeTableOptions(third.options); options.checkpoint_update_interval = 1024U;
    third.options = EncodeTableOptions(options);
    Save(fixture.root / "tables/default/table.manifest", SerializeStoreManifest(third));
    Reject([&] { ValidateMigrationJournal(fixture.root, journal); });
    Save(fixture.root / "tables/default/table.manifest", fixture.before);
    auto manifest = *ReadDataDirManifest(fixture.root); manifest.features.incompat &= ~kFeatureMigrations;
    Save(DataDirManifestPath(fixture.root), SerializeDataDirManifest(manifest));
    Reject([&] { ValidateMigrationJournal(fixture.root, journal); });
}

void CompletionPreflight() {
    Fixture fixture;
    const auto journal = fixture.Journal();
    WriteMigrationJournal(fixture.root, journal);
    auto unrelated = fixture.record; unrelated.name = "other_step";
    const auto unexpected = EncodeMigrationRecords(fixture.data_id, {unrelated});
    Save(fixture.root / kMigrationsFileName, unexpected);
    const auto pending = LoadFile(fixture.root / kMigrationPendingFileName);
    Reject([&] { CompleteMigrationJournal(fixture.root, journal); });
    assert(LoadFile(fixture.root / "tables/default/table.manifest") == fixture.before);
    assert(LoadFile(fixture.root / kMigrationsFileName) == unexpected);
    assert(LoadFile(fixture.root / kMigrationPendingFileName) == pending);
}

void CrossTableDecision() {
    Fixture fixture;
    const auto first_path = fixture.root / "tables/default/table.manifest";
    const auto second_path = fixture.root / "tables/other/table.manifest";
    const auto ledger = fixture.root / kMigrationsFileName;
    const auto pending = fixture.root / kMigrationPendingFileName;
    auto second = fixture.table;
    second.store_id = NewStoreId();
    const auto before = SerializeStoreManifest(second);
    second.options = ParseStoreManifest(fixture.after).options;
    const auto after = SerializeStoreManifest(second);
    Save(second_path, before);
    auto journal = fixture.Journal();
    journal.additional_tables.emplace("other", second.store_id);
    journal.record.statement += "; ALTER TABLE other SET checkpoint_updates = 512";
    journal.files.insert(journal.files.begin() + 1, MigrationFileChange{"tables/other/table.manifest", before, after});
    const MigrationRecord prior{"prior", 42U, "", "CREATE TABLE other (v u8) CHUNK 2 x 2"};
    const auto old_ledger = EncodeMigrationRecords(fixture.data_id, {prior});
    const auto new_ledger = EncodeMigrationRecords(fixture.data_id, {prior, journal.record});
    journal.files.back().before = old_ledger;
    journal.files.back().after = new_ledger;
    Save(ledger, old_ledger);
    const auto encoded = EncodeMigrationJournal(journal);
    assert(ReadLe16(encoded, 4U) == 3U && EncodeMigrationJournal(DecodeMigrationJournal(encoded)) == encoded);
    auto bad = journal;
    bad.additional_tables.clear();
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = journal; bad.additional_tables.at("other") = journal.table_id;
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = journal; bad.additional_tables.emplace("unrelated", NewStoreId());
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = journal; bad.files.erase(bad.files.begin() + 1);
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = journal; bad.files[1].after = fixture.after;
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = journal; bad.files.back().after = EncodeMigrationRecords(fixture.data_id, {journal.record});
    Reject([&] { (void)EncodeMigrationJournal(bad); });

    // Cancellation at the ledger rename still discards a synced preparation.
    {
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        const ScopedStatementControl active(&control);
        bool entered = false, recovery_required = false, cancelled = false;
        const ScopedDecisionHook stop([&] {
            assert(LoadFile(pending) == encoded && LoadFile(ledger) == old_ledger);
            assert(control.RequestStop(StatementStopReason::kCancelled));
        }, entered);
        try { CommitMigrationUnit(fixture.root, journal, recovery_required, [] { assert(false); }); }
        catch (const StatementStoppedError&) { cancelled = true; }
        assert(cancelled && !entered && !recovery_required && !ReadMigrationJournal(fixture.root));
        assert(LoadFile(ledger) == old_ledger && LoadFile(first_path) == fixture.before && LoadFile(second_path) == before);
    }
    // If the preparation cannot be removed, the caller must keep its fence.
    {
        bool entered = false, recovery_required = false, failed = false;
        const ScopedDecisionHook stop([&] {
            std::filesystem::remove(pending);
            Save(pending / "entry", encoded); // A directory with an entry refuses removal.
            throw std::runtime_error("stopped before the ledger rename");
        }, entered);
        try { CommitMigrationUnit(fixture.root, journal, recovery_required, [] { assert(false); }); }
        catch (const std::exception&) { failed = true; }
        assert(failed && !entered && recovery_required && LoadFile(ledger) == old_ledger);
        assert(LoadFile(first_path) == fixture.before && LoadFile(second_path) == before);
        std::filesystem::remove_all(pending);
    }
    WriteMigrationJournal(fixture.root, journal);
    assert(LoadFile(pending) == encoded);
    assert(ValidateMigrationJournal(fixture.root, *ReadMigrationJournal(fixture.root)) == MigrationJournalState::kPrepared);
    Reject([&] { RecoverMigrations(fixture.root, AccessMode::kReadOnly); });
    Reject([&] { CompleteMigrationJournal(fixture.root, journal); });
    // A published member without its decision cannot be silently discarded.
    Save(second_path, after);
    Reject([&] { RecoverMigrations(fixture.root, AccessMode::kReadWrite); });
    assert(LoadFile(pending) == encoded && LoadFile(first_path) == fixture.before);
    Save(second_path, before);
    RecoverMigrations(fixture.root, AccessMode::kReadWrite);
    assert(!ReadMigrationJournal(fixture.root) && LoadFile(ledger) == old_ledger);
    assert(LoadFile(first_path) == fixture.before && LoadFile(second_path) == before);

    WriteMigrationJournal(fixture.root, journal);
    Save(ledger, EncodeMigrationRecords(fixture.data_id, {journal.record}));
    Reject([&] { RecoverMigrations(fixture.root, AccessMode::kReadWrite); });
    Save(ledger, new_ledger);
    // A foreign last member must stop redo before even the first replacement.
    Save(second_path, fixture.before);
    Reject([&] { RecoverMigrations(fixture.root, AccessMode::kReadWrite); });
    assert(LoadFile(pending) == encoded && LoadFile(first_path) == fixture.before && LoadFile(ledger) == new_ledger);
    Save(second_path, before);
    RecoverMigrations(fixture.root, AccessMode::kReadWrite);
    assert(!ReadMigrationJournal(fixture.root) && LoadFile(ledger) == new_ledger);
    assert(LoadFile(first_path) == fixture.after && LoadFile(second_path) == after);
}

// The images of a unit give the journal its bindings, its before-images and
// the order of its files.
void JournalOfImages() {
    Fixture fixture;
    const auto root = fixture.root;
    {
        UserRegistry users(root, std::make_pair(std::string("alice"),
            scram::MakeVerifier("secret", crypto::RandomBytes(16), scram::kMinIterations)), std::array<std::uint8_t, 32>{7});
    }
    const auto users_before = LoadFile(root / kUsersFileName);
    const MigrationRecord prior{"prior", 42U, "", "CREATE TABLE default (v u8) CHUNK 2 x 2"};
    const auto ledger_before = EncodeMigrationRecords(fixture.data_id, {prior});
    Save(root / kMigrationsFileName, ledger_before);

    auto world = fixture.table;
    world.store_id = NewStoreId();
    const std::string staged = "world.0123456789abcdef";
    const auto stage = root / ".chunkdb.staging" / staged;
    std::filesystem::create_directories(stage);
    const Geometry geometry(world.geometry, world.schema, *world.chunk_schema);
    assert(ChunkCoordinateIndex::InitializeEmpty(stage, geometry, world.store_id));
    const auto index = LoadFile(stage / kChunkIndexFileName);
    Save(stage / kStoreManifestFileName, SerializeStoreManifest(world));

    MigrationImages images;
    images.ledger = {prior, {"unit", 100U, "admin",
        "CREATE TABLE world (v u8) CHUNK 2 x 2; ALTER TABLE default SET checkpoint_updates = 512; "
        "CREATE SLOT 's' ON default; GRANT READ ON default TO alice"}};
    images.first_table = "world";
    images.staged = staged;
    images.tables["world"] = {.epoch = world.store_id, .manifest = world, .slots = std::nullopt, .created_index = index};
    const FeedSlotRecords slots{.epoch = fixture.table.store_id, .durable_watermark = 0U,
        .slots = {FeedSlotRecord{"s", 0U, false}}, .dims = fixture.table.geometry.dims};
    images.tables["default"] = {.epoch = fixture.table.store_id, .manifest = ParseStoreManifest(fixture.after),
        .slots = slots, .created_index = std::nullopt};
    images.users = *ReadUsersFile(root);
    images.users->users.at("alice").grants["default"] = Right::kRead;

    const auto journal = MakeMigrationJournal(root, fixture.data_id, images);
    assert(journal.record == images.ledger.back());
    assert(journal.directory_action == MigrationDirectoryAction::kCreate && journal.operation_name == staged);
    assert(journal.table == "world" && journal.table_id == world.store_id);
    assert(journal.additional_tables.size() == 1U && journal.additional_tables.at("default") == fixture.table.store_id);
    const std::vector<MigrationFileChange> expected{
        // The created table precedes a table whose name sorts before it.
        {"tables/world/table.manifest", std::nullopt, SerializeStoreManifest(world)},
        {"tables/world/" + std::string(kChunkIndexFileName), std::nullopt, index},
        {"tables/default/table.manifest", fixture.before, fixture.after},
        {"tables/default/" + std::string(kFeedSlotsFileName), std::nullopt, SerializeFeedSlotRecords(slots)},
        {kUsersFileName, users_before, EncodeUsers(*images.users)},
        {std::string(kMigrationsFileName), ledger_before, EncodeMigrationRecords(fixture.data_id, images.ledger)}};
    assert(journal.files.size() == expected.size());
    for (std::size_t i = 0; i < expected.size(); ++i)
        assert(journal.files[i].path == expected[i].path && journal.files[i].before == expected[i].before &&
               journal.files[i].after == expected[i].after);

    bool recovery_required = false;
    std::size_t decisions = 0U;
    CommitMigrationUnit(root, journal, recovery_required, [&] {
        // The decision is durable, and no other file of the unit has changed.
        assert(ReadMigrationRecords(root) == images.ledger && ReadMigrationJournal(root));
        assert(LoadFile(root / "tables/default/table.manifest") == fixture.before && std::filesystem::exists(stage));
        ++decisions;
    });
    assert(decisions == 1U && !ReadMigrationJournal(root) && !std::filesystem::exists(stage));
    for (const auto& file : expected) assert(LoadFile(root / file.path) == file.after);

    // A table that every step left as it was is bound and has no files.
    MigrationImages unchanged;
    unchanged.ledger = {images.ledger[0], images.ledger[1], {"no_op", 101U, "",
        "CREATE TABLE IF NOT EXISTS world (v u8) CHUNK 2 x 2; DROP SLOT IF EXISTS 'missing' ON default"}};
    unchanged.first_table = "world";
    unchanged.tables["world"].epoch = world.store_id;
    unchanged.tables["default"].epoch = fixture.table.store_id;
    const auto no_op = MakeMigrationJournal(root, fixture.data_id, unchanged);
    assert(no_op.directory_action == MigrationDirectoryAction::kNone && no_op.operation_name.empty());
    assert(no_op.table_id == world.store_id && no_op.additional_tables.at("default") == fixture.table.store_id);
    assert(no_op.files.size() == 1U && no_op.files.front().path == kMigrationsFileName);
    assert(ValidateMigrationJournal(root, no_op) == MigrationJournalState::kPrepared);
    unchanged.tables["default"].slots = slots;
    Reject([&] { (void)MakeMigrationJournal(root, fixture.data_id, unchanged); });
}

void DirectoryPublication() {
    Fixture fixture;
    MigrationJournal journal;
    journal.data_dir_id = fixture.data_id;
    journal.record = {"create_world", 100U, "", "CREATE TABLE world (n u8) CHUNK 2 x 2"};
    journal.directory_action = MigrationDirectoryAction::kCreate;
    journal.table = "world"; journal.table_id = NewStoreId(); journal.operation_name = "world.0123456789abcdef";
    auto manifest = fixture.table; manifest.store_id = journal.table_id;
    manifest.schema.columns.front().name = "n";
    manifest.schema.columns.front().type = {ColumnKind::kUnsigned, 8U};
    manifest.geometry.chunk_height_blocks = 2U;
    const auto image = SerializeStoreManifest(manifest);
    const auto stage = fixture.root / ".chunkdb.staging" / journal.operation_name;
    std::filesystem::create_directories(stage);
    const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
    assert(ChunkCoordinateIndex::InitializeEmpty(stage, geometry, journal.table_id));
    const auto inventory = LoadFile(stage / kChunkIndexFileName);
    Save(stage / kStoreManifestFileName, image);
    journal.files = {{"tables/world/table.manifest", std::nullopt, image},
                     {"tables/world/" + std::string(kChunkIndexFileName), std::nullopt, inventory},
                     {std::string(kMigrationsFileName), std::nullopt, EncodeMigrationRecords(fixture.data_id, {journal.record})}};
    ValidateMigrationJournal(fixture.root, journal);
    auto missing_index = journal;
    missing_index.files.erase(missing_index.files.begin() + 1U);
    Reject([&] { CompleteMigrationJournal(fixture.root, missing_index); });
    assert(std::filesystem::is_directory(stage) && !std::filesystem::exists(fixture.root / "tables/world"));
    auto corrupt_index = inventory;
    corrupt_index.back() ^= 1U;
    Save(stage / kChunkIndexFileName, corrupt_index);
    Reject([&] { CompleteMigrationJournal(fixture.root, journal); });
    assert(LoadFile(stage / kChunkIndexFileName) == corrupt_index);
    assert(LoadFile(stage / kStoreManifestFileName) == image);
    assert(!std::filesystem::exists(fixture.root / "tables/world"));
    assert(!std::filesystem::exists(fixture.root / kMigrationsFileName));
    Save(stage / kChunkIndexFileName, inventory);
    for (const bool foreign : {false, true}) {
        auto header = IndexInventoryHeader{.table_id = journal.table_id, .dims = geometry.dims()};
        if (foreign) header.table_id[0] ^= 1U;
        else header.retained_deletion_floor = 1U;
        std::ostringstream output;
        WriteIndexInventory(output, header, {});
        const auto text = output.str();
        const Bytes wrong(text.begin(), text.end());
        auto invalid = journal;
        invalid.files[1].after = wrong;
        Save(stage / kChunkIndexFileName, wrong);
        Reject([&] { CompleteMigrationJournal(fixture.root, invalid); });
        assert(std::filesystem::is_directory(stage) && !std::filesystem::exists(fixture.root / "tables/world"));
        assert(LoadFile(stage / kChunkIndexFileName) == wrong && LoadFile(stage / kStoreManifestFileName) == image);
        assert(!std::filesystem::exists(fixture.root / kMigrationsFileName));
    }
    Save(stage / kChunkIndexFileName, inventory);
    std::filesystem::rename(stage, fixture.root / "tables/world");
    ValidateMigrationJournal(fixture.root, journal);
    std::filesystem::create_directory(stage);
    Reject([&] { ValidateMigrationJournal(fixture.root, journal); }); // Both names is ambiguous.
    std::filesystem::remove(stage);
    std::filesystem::rename(fixture.root / "tables/world", stage);
    manifest.store_id = NewStoreId(); Save(stage / kStoreManifestFileName, SerializeStoreManifest(manifest));
    Reject([&] { ValidateMigrationJournal(fixture.root, journal); });
}

void PathAliases() {
    Fixture fixture;
    const auto alias = fixture.directory.path() / "alias";
    test::ScopedDirectoryAlias root_link(fixture.root, alias);
    ValidateMigrationJournal(alias, fixture.Journal()); // Trusted root itself may be an alias.
#ifndef _WIN32
    const auto real = fixture.root / "tables/default/table.manifest";
    const auto saved = fixture.root / "saved.manifest";
    std::filesystem::rename(real, saved); std::filesystem::create_symlink(saved, real);
    Reject([&] { ValidateMigrationJournal(fixture.root, fixture.Journal()); });
    std::filesystem::remove(real); std::filesystem::rename(saved, real);
#endif
    const auto journal = fixture.Journal();
    WriteMigrationJournal(fixture.root, journal);
    const auto tables = fixture.root / "tables";
    const auto moved = fixture.root / "saved-tables";
    std::filesystem::rename(tables, moved);
    test::ScopedDirectoryAlias tables_link(moved, tables);
    Reject([&] { RecoverMigrations(fixture.root, AccessMode::kReadWrite); });
    assert(LoadFile(moved / "default/table.manifest") == fixture.before);
    assert(std::filesystem::exists(fixture.root / kMigrationPendingFileName));
    assert(!std::filesystem::exists(fixture.root / kMigrationsFileName));
}

void LargeUsersParticipant() {
    Fixture fixture;
    auto record = fixture.record;
    record.statement = "GRANT READ ON default TO alice";
    MigrationJournal journal;
    journal.data_dir_id = fixture.data_id;
    journal.record = record;
    Bytes before, after;
    {
        Users users;
        auto& alice = users.users["alice"];
        alice.verifier.iterations = scram::kMinIterations;
        alice.verifier.salt.resize(scram::kMinSaltBytes);
        // Valid names with long grants keep the test just above the old
        // participant limit without creating thousands of verifiers.
        const std::string prefix(kMaxTableNameLength - 6U, 't');
        for (std::size_t i = 100000U; i < 601000U; ++i)
            alice.grants.emplace(prefix + std::to_string(i), Right::kRead);
        before = EncodeUsers(users);
        alice.grants.emplace("default", Right::kRead);
        after = EncodeUsers(users);
    }
    assert(before.size() > kMaxMigrationRecordsBytes && after.size() <= kMaxUsersFileBytes);
    Save(fixture.root / kUsersFileName, before);
    journal.files.push_back({kUsersFileName, std::move(before), std::move(after)});
    journal.files.push_back(
        {std::string(kMigrationsFileName), std::nullopt, EncodeMigrationRecords(fixture.data_id, {record})});
    WriteMigrationJournal(fixture.root, journal);
    assert(std::filesystem::file_size(fixture.root / kMigrationPendingFileName) > (64U << 20U));
    const auto expected = std::move(journal.files.front().after);
    journal.files.clear();
    RecoverMigrations(fixture.root, AccessMode::kReadWrite);
    assert(!ReadMigrationJournal(fixture.root));
    assert(ReadMigrationRecords(fixture.root) == std::vector<MigrationRecord>{record});
    assert(LoadFile(fixture.root / kUsersFileName) == expected);
}

// DROP TABLE and RENAME TO outside MIGRATE journal the grant change as format
// version 2: no record and no ledger, only the users file, with the
// directory move as the commit point. A writer start completes the journal
// once the move happened and removes it otherwise.
void CatalogOperationJournal() {
    Fixture fixture;
    {
        UserRegistry users(fixture.root, std::make_pair(std::string("admin"),
            scram::MakeVerifier("secret", crypto::RandomBytes(16), scram::kMinIterations)), std::array<std::uint8_t, 32>{7});
        users.Grant("admin", "default", Right::kWrite);
    }
    const auto users_before = LoadFile(fixture.root / std::string(kUsersFileName));
    auto next = *ReadUsersFile(fixture.root);
    next.users.at("admin").grants.erase("default");
    const auto users_after = EncodeUsers(next);
    MigrationJournal journal;
    journal.catalog_operation = true;
    journal.data_dir_id = fixture.data_id;
    journal.directory_action = MigrationDirectoryAction::kDrop;
    journal.table = "default"; journal.table_id = fixture.table.store_id;
    journal.operation_name = "default.0123456789abcdef";
    journal.files = {{std::string(kUsersFileName), users_before, users_after}};
    const auto encoded = EncodeMigrationJournal(journal);
    // Version 2: a reader of version 1 refuses it, as this one refuses any other version.
    assert(ReadLe16(encoded, 4U) == 2U);
    auto other_version = encoded; other_version[4] = 3U; Checksum(other_version);
    Reject([&] { (void)DecodeMigrationJournal(other_version); });
    const auto decoded = DecodeMigrationJournal(encoded);
    assert(decoded.catalog_operation && decoded.record == MigrationRecord{} && decoded.files.size() == 1U);
    assert(EncodeMigrationJournal(decoded) == encoded);
    ValidateMigrationJournal(fixture.root, decoded);
    assert(!CatalogOperationMoved(fixture.root, decoded));
    // Refused: another participant, a drop name that is not an operation
    // name, a rename onto its own name, and a missing users participant.
    auto bad = journal;
    bad.files.push_back({"tables/default/table.manifest", fixture.before, fixture.after});
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = journal; bad.operation_name = "default";
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = journal; bad.directory_action = MigrationDirectoryAction::kRename; bad.operation_name = "default";
    Reject([&] { (void)EncodeMigrationJournal(bad); });
    bad = journal; bad.files.clear();
    Reject([&] { ValidateMigrationJournal(fixture.root, bad); });

    // The move did not happen: the start removes the journal, and the table
    // keeps its grants.
    WriteMigrationJournal(fixture.root, journal);
    RecoverMigrations(fixture.root, AccessMode::kReadWrite);
    assert(!ReadMigrationJournal(fixture.root) && std::filesystem::exists(fixture.root / "tables/default"));
    assert(LoadFile(fixture.root / std::string(kUsersFileName)) == users_before);
    // A read-only open refuses a pending one.
    WriteMigrationJournal(fixture.root, journal);
    Reject([&] { RecoverMigrations(fixture.root, AccessMode::kReadOnly); });
    const auto tables = fixture.root / "tables";
    const auto dropped = fixture.root / ".chunkdb.dropped";
    const auto recover_moved = [&](const Bytes& before, const std::filesystem::path& target_parent) {
        bool tables_synced = false;
        bool target_synced = false;
        struct ResetObserver { ~ResetObserver() { SetDirectorySyncObserverForTests({}); } } reset;
        SetDirectorySyncObserverForTests([&](const std::filesystem::path& path) {
            if (path == tables || path == target_parent)
                assert(LoadFile(fixture.root / kUsersFileName) == before);
            if (path == tables) tables_synced = true;
            if (path == target_parent) target_synced = true;
        });
        RecoverMigrations(fixture.root, AccessMode::kReadWrite);
        assert(tables_synced && target_synced);
    };
    // The move happened: the start writes the users and removes the journal.
    std::filesystem::create_directories(dropped);
    std::filesystem::rename(fixture.root / "tables/default", dropped / journal.operation_name);
    assert(CatalogOperationMoved(fixture.root, journal));
    // Matching the moved table's identity is insufficient if it belongs to another owner.
    const auto moved_manifest = dropped / journal.operation_name / kStoreManifestFileName;
    auto foreign_owner = fixture.table;
    assert(foreign_owner.commit_owner);
    foreign_owner.commit_owner->owner_id = NewStoreId();
    Save(moved_manifest, SerializeStoreManifest(foreign_owner));
    Reject([&] { RecoverMigrations(fixture.root, AccessMode::kReadWrite); });
    assert(ReadMigrationJournal(fixture.root) && LoadFile(fixture.root / kUsersFileName) == users_before);
    assert(fixture.Verify().second.find("migration_pending_invalid") != std::string::npos);
    Save(moved_manifest, fixture.before);
    recover_moved(users_before, dropped);
    assert(!ReadMigrationJournal(fixture.root));
    assert(LoadFile(fixture.root / std::string(kUsersFileName)) == users_after);

    // A rename moves `tables/<table>` to `tables/<operation name>`.
    std::filesystem::rename(fixture.root / ".chunkdb.dropped" / journal.operation_name, fixture.root / "tables/default");
    auto rename = journal;
    rename.directory_action = MigrationDirectoryAction::kRename;
    rename.operation_name = "renamed";
    rename.files = {{std::string(kUsersFileName), users_after, users_before}};
    WriteMigrationJournal(fixture.root, rename);
    std::filesystem::rename(fixture.root / "tables/default", fixture.root / "tables/renamed");
    recover_moved(users_after, tables);
    assert(!ReadMigrationJournal(fixture.root));
    assert(LoadFile(fixture.root / std::string(kUsersFileName)) == users_before);

    // A table of another identity under the old name does not hold the
    // journal's table: the moved table decides, and the start completes it.
    std::filesystem::rename(fixture.root / "tables/renamed", fixture.root / ".chunkdb.dropped" / journal.operation_name);
    WriteMigrationJournal(fixture.root, journal);
    auto other = fixture.table;
    other.store_id = NewStoreId();
    Save(fixture.root / "tables/default" / std::string(kStoreManifestFileName), SerializeStoreManifest(other));
    assert(CatalogOperationMoved(fixture.root, journal));
    RecoverMigrations(fixture.root, AccessMode::kReadWrite);
    assert(!ReadMigrationJournal(fixture.root) && std::filesystem::exists(fixture.root / "tables/default"));
    assert(LoadFile(fixture.root / std::string(kUsersFileName)) == users_after);

    // The decoder checks both length fields before allocating. A length can
    // exceed the configured image limit or be within it and exceed the file.
    const auto before_length = 8U + 16U + 1U + 4U + journal.table.size() + 16U +
        4U + journal.operation_name.size() + 4U + 4U + journal.files.front().path.size() + 1U;
    const auto after_length = before_length + 4U + users_before.size();
    for (const auto length_at : {before_length, after_length}) {
        for (const auto length : {kMaxUsersFileBytes + 1U, kMaxUsersFileBytes}) {
            auto damaged = encoded;
            for (std::size_t byte = 0; byte < 4U; ++byte)
                damaged[length_at + byte] = static_cast<std::uint8_t>(length >> (8U * byte));
            Checksum(damaged);
            const auto pending = fixture.root / kMigrationPendingFileName;
            Save(pending, damaged);
            const std::string_view reason = length > kMaxUsersFileBytes ? "field size" : "truncated field";
            std::string recovery_error;
            try {
                RecoverMigrations(fixture.root, AccessMode::kReadWrite);
            } catch (const std::runtime_error& error) {
                recovery_error = error.what();
            }
            assert(recovery_error.find(reason) != std::string::npos);
            const auto [counters, findings] = fixture.Verify();
            assert(counters.errors != 0U && findings.find("migration_pending_invalid") != std::string::npos &&
                   findings.find(reason) != std::string::npos);
            assert(LoadFile(pending) == damaged && LoadFile(fixture.root / kUsersFileName) == users_after);
        }
    }
}
}  // namespace

int main(int argc, char** argv) {
    if (argc == 2 && std::string(argv[1]) == "--directory-publication") { DirectoryPublication(); return 0; }
    if (argc == 2 && std::string(argv[1]) == "--record-grammar") { RecordTextWithoutGrammar(); return 0; }
    if (argc == 2 && std::string(argv[1]) == "--record-utf8") { RecordTextUtf8(); return 0; }
    if (argc == 2 && std::string(argv[1]) == "--journal-statements") { JournalStatementRestrictions(); return 0; }
    if (argc == 2 && std::string(argv[1]) == "--slot-dimensions") { SlotImageDimensions(); return 0; }
    RecordTextWithoutGrammar(); RecordTextUtf8();
    Records(); RecordDamage(); JournalAndVerification(); JournalDamage(); DiskIdentity(); CompletionPreflight(); DirectoryPublication(); PathAliases();
    JournalStatementRestrictions(); ConditionalLedgerOnlyCodec(); SlotImageDimensions(); SlotImageRequiresPartitionsFeature();
    CatalogOperationJournal(); CrossTableDecision(); JournalOfImages();
    ParticipantPathsBeforeImages(); LargeUsersParticipant();
    std::cout << "19 migration codec and verification groups passed\n";
}
