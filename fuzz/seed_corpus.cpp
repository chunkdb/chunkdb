#include "fuzz_common.hpp"
#include "backup.hpp"
#include "chunk_store_internal.hpp"
#include "feed_slot_records.hpp"
#include "migrations_records.hpp"
#include "store_manifest.hpp"
#include "typed_chunk_form.hpp"
#include "wal_writer.hpp"

#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>

namespace {
using chunkdb::fuzz::Bytes;
std::filesystem::path root;
void Save(std::string_view target, const std::string& name, const Bytes& bytes) {
    const auto dir = root / target;
    std::filesystem::create_directories(dir);
    std::ofstream out(dir / name, std::ios::binary | std::ios::trunc);
    out.exceptions(std::ios::failbit | std::ios::badbit);
    if (!bytes.empty()) out.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
}
Bytes Text(std::string_view text) { return {text.begin(), text.end()}; }
void Fixture(std::string_view target, const std::string& name, const Bytes& bytes) {
    Save(target, name, bytes);
    if (bytes.size() > 1U) {
        auto partial = bytes; partial.pop_back();
        Save(target, name + "-partial", partial);
        auto corrupt = bytes; corrupt.back() ^= 1U;
        Save(target, name + "-corrupt", corrupt);
    }
}
void ModelFixture(std::string_view target, const std::string& name, unsigned model, Bytes bytes) {
    bytes.insert(bytes.begin(), static_cast<std::uint8_t>(model));
    Fixture(target, name, bytes);
}
}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) { std::cerr << "usage: chunkdb_fuzz_seeds CORPUS_DIRECTORY\n"; return 2; }
    root = argv[1];
    using namespace chunkdb;
    // Shapes and mutations used by wal_format/chunk_image/typed_columns tests.
    for (unsigned model = 0; model < fuzz::kModelCount; ++model) {
        const auto& geometry = fuzz::Model(model);
        Bytes payload(geometry.ChunkPayloadBytes(), 0U);
        Bytes presence = FullPresenceBitmap(geometry);
        const auto name = "model-" + std::to_string(model);
        for (auto compression : {CheckpointCompression::kNone, CheckpointCompression::kZrle}) {
            ModelFixture("image", name + (compression == CheckpointCompression::kNone ? "-raw" : "-zrle"),
                model, SerializeChunkImage(geometry, fuzz::kCoord, payload, presence,
                    compression, 42U, 1727786400123ULL, fuzz::kId));
        }
        auto wal = BuildWalHeader(fuzz::kCoord, fuzz::kId, kTableBaselineFeatures);
        ModelFixture("wal", name + "-header", model, wal);
        auto state = BuildChunkStateBytes(geometry, payload, presence);
        WalFrameBuilder frame(&wal, 1U, Text("fixture"), "admin");
        frame.AppendSpan(0U, state.data(), state.size());
        (void)frame.Finish(1U, 10U);
        ModelFixture("wal", name + "-span", model, wal);
        // The production encoder keeps this seed in the current SET CHUNK form.
        ChunkState form{.version = 42U, .payload = payload, .presence_bitmap = presence,
            .commit_time_ms = 1727786400123ULL, .chunk_columns = geometry.default_chunk_columns()};
        const auto& columns = geometry.layout().schema().columns;
        for (std::size_t index = 0; index < columns.size(); ++index)
            if (geometry.layout().FixedColumnAt(index) == nullptr)  // text and bytes values
                form.vars.Assign({columns[index].id, 0U}, Text(columns[index].name));
        ModelFixture("chunk_form", name, model,
            EncodeSectionedChunkState(geometry, form, kVarMaxChunkBytesLimit));
    }
    // Equivalent to manifest, slot-record and migration-record unit fixtures.
    const auto& geometry = fuzz::Model(1U);
    StoreManifest manifest{kTableBaselineFeatures, geometry.config(), fuzz::kId,
        EncodeTableOptions(TableOptions{}), geometry.layout().schema()};
    // The commit_groups bit requires the owner scope it binds.
    const CommitOwnerScope owner{fuzz::kId, {17U}, CommitOwnerRole::kCatalog};
    manifest.commit_owner = owner;
    const auto before = SerializeStoreManifest(manifest);
    Fixture("manifest", "table", before);
    Fixture("manifest", "directory", SerializeDataDirManifest({kDefaultFeatures, fuzz::kId, {}, owner}));
    auto indexed = manifest;
    indexed.features.incompat |= kFeatureSecondaryIndexes;
    indexed.indexes.push_back({.name = "by_value", .id = 1U, .column_id = manifest.schema.columns.front().id});
    Fixture("manifest", "indexed-table", SerializeStoreManifest(indexed));
    Fixture("slots", "active-lost", SerializeFeedSlotRecords(
        {fuzz::kId, 987U, {{"consumer_1", 123U, false}, {"lost", 456U, true}}}));
    Fixture("slots", "owned-filtered", SerializeFeedSlotRecords({fuzz::kId, 987U,
        {{"owned", 123U, false, {.areas = {FeedArea{{-1, -2}, {3, 4}}}, .column_ids = std::vector<std::uint32_t>{2U, 1U}}, false, "bot"},
         {"unowned", 456U, false}}}));
    Fixture("slots", "owned-space", SerializeFeedSlotRecords({fuzz::kId, 987U,
        {{"space", 123U, false, {.areas = {FeedArea{{-1, -2, -3}, {3, 4, 5}, 3U}}, .chunks = true}, false, "bot"}}, true, 3U}));
    Fixture("slots", "several-areas", SerializeFeedSlotRecords({fuzz::kId, 987U,
        {{"one", 123U, false, {.areas = {FeedArea{{5, 5}, {6, 6}}}}},
         {"several", 456U, false, {.areas = {FeedArea{{-4, -4}, {-3, -3}}, FeedArea{{0, 0}, {1, 1}}}}}}}));
    const MigrationRecord record{"set_options", 1234U, "admin", "ALTER TABLE default SET checkpoint_updates = 512"};
    const auto ledger = EncodeMigrationRecords(fuzz::kId, {record});
    Fixture("migrations", "ledger", ledger);
    manifest.options = EncodeTableOptions(TableOptions{.checkpoint_update_interval = 512U});
    MigrationJournal journal;
    journal.data_dir_id = fuzz::kId; journal.record = record;
    journal.table = "default"; journal.table_id = fuzz::kId;
    journal.files = {{"tables/default/table.manifest", before, SerializeStoreManifest(manifest)},
        {std::string(kMigrationsFileName), std::nullopt, ledger}};
    Fixture("migrations", "journal", EncodeMigrationJournal(journal));
    Fixture("backup", "marker", SerializeBackupRecord({123U,
        {{"default", fuzz::kId, 3U}}, {{"chunkdb.manifest", 44U, 0U}, {"chunkdb.users", 100U, 1U}}, {}}));
    Fixture("backup", "marker_skipped", SerializeBackupRecord({123U, {{"default", fuzz::kId, 3U}},
        {{"chunkdb.manifest", 44U, 0U}}, {{"default", 3U, ChunkCoord{-1, 2, 3}, "wal_damaged", {}, {}}}}));
    // Request examples from the parser and server's framing/login fixtures.
    unsigned index = 0U;
    // Statements from the CQL reference pages and the parser tests.
    for (std::string_view statement : {"PING", "GET BLOCK 0 0 FROM default", "SET BLOCK 0 0 IN default value = b'11111111'",
             "GET AREA 0 0 TO 3 3 FROM default", "GET AREA AROUND 0 0 RADIUS 1 FROM default", "WATCH default AREA 0 0 TO 1 1",
             "WATCH default SLOT 'consumer' AFTER 000102030405060708090a0b0c0d0e0f 2", "UNWATCH", "SHOW TABLES", "SHOW SLOTS ON default", "SHOW USERS",
             "SHOW MIGRATIONS", "DESCRIBE default", "BEGIN", "COMMIT", "ROLLBACK", "FLUSH WAL",
             "CREATE TABLE world (value u8) CHUNK 4 x 4", "CREATE TABLE IF NOT EXISTS w (kind u8, name text(16) NULL DEFAULT 'a') CHUNK 2 x 2",
             "ALTER TABLE world ADD COLUMN IF NOT EXISTS light u4 DEFAULT 15", "ALTER TABLE world ALTER COLUMN kind TYPE u16",
             "ALTER TABLE world RENAME COLUMN name TO label", "ALTER TABLE world SET var_max_chunk_bytes = 2097152",
             "DROP TABLE IF EXISTS world", "SET BLOCK 0 0 IN world kind = 1, name = 'grass' IF VERSION 3",
             "DELETE BLOCK 0 0 FROM world IF VERSION 3", "GET BLOCK 0 0 FROM world COLUMNS name",
             "SCAN CHUNKS FROM world AFTER 0 0 LIMIT 10", "CREATE SLOT 'consumer' ON world", "CREATE SLOT 'owned' ON world OWNER bot CHUNKS", "DROP SLOT IF EXISTS 'consumer' ON world",
             "CREATE USER bot VERIFIER  MANAGES USERS", "ALTER USER bot NO MANAGES USERS", "DROP USER IF EXISTS bot",
             "GRANT READ, WRITE ON world TO bot", "REVOKE WRITE ON world FROM bot",
             "MIGRATE 'label' ALTER TABLE world ADD COLUMN label text(16) NULL", "SET CHUNK 0 0 IN world $1",
             "BACKUP TO 'copy'"})
        Fixture("cql", "statement-" + std::to_string(index++), Text(statement));
    Fixture("request", "ping", Text("PING\r\n"));
    Fixture("request", "pipeline", Text("BEGIN\r\nPING\r\nROLLBACK\r\n"));
    Fixture("request", "hello", Text("HELLO 3 USER user $1\r\n$18\r\nn,,n=user,r=client\r\n"));
    Fixture("request", "proof", Text("AUTH $1\r\n$28\r\nc=biws,r=clientserver,p=AA==\r\n"));
    Fixture("request", "parameter", Text("SET BLOCK 0 0 IN default label = $1\r\n$8\r\n11111111\r\n"));
    Fixture("request", "null", Text("SET BLOCK 0 0 IN default label = $1\r\n$-1\r\n"));
    for (std::string_view target : {"cql", "request", "chunk_form", "wal", "image", "manifest", "slots", "migrations", "backup"})
        Save(target, "empty", {});
    return 0;
}
