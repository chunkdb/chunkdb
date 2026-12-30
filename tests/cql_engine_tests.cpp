// CQL (docs/CQL.md) through the engine: HELLO 3, the
// block statements with literals and parameters, typed replies, IF VERSION,
// and how parameter frames are planned.

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <barrier>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <future>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/table_catalog.hpp"
#include "login_helpers.hpp"
#include "table_stats_test_access.hpp"
#include "../src/checkpoint.hpp"
#include "../src/chunk_store_internal.hpp"
#include "../src/chunk_coordinate_index.hpp"
#include "../src/feed_slot_records.hpp"
#include "../src/populated_index_format.hpp"
#include "../src/store_manifest.hpp"
#include "../src/sectioned_chunk_form.hpp"
#include "../src/secondary_index.hpp"
#include "../src/statement_control.hpp"
#include "../src/table_stats.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"

namespace {

using chunkdb::Column;
using chunkdb::ColumnKind;
using chunkdb::ColumnType;
using chunkdb::CommandEngine;
using chunkdb::TableSchema;
using Parameters = std::vector<std::optional<std::string>>;

bool Contains(const std::string& text, const std::string& part) {
    return text.find(part) != std::string::npos;
}

void ExpectReply(const std::string& reply, const std::string& want) {
    if (reply != want) {
        std::fprintf(stderr, "expected '%s', got '%s'\n", want.c_str(), reply.c_str());
        assert(false);
    }
}

void ExpectError(const std::string& reply, const std::string& part) {
    const auto space = part.find(' ');
    const auto code = part.substr(0, space);
    constexpr std::string_view known_codes[] = {
        "PROTOCOL", "AUTH_REQUIRED", "AUTH_FAILED", "SYNTAX", "UNKNOWN_COMMAND",
        "INVALID_ARGUMENT", "OUT_OF_RANGE", "NO_TABLE", "PERMISSION_DENIED", "TABLE_EXISTS",
        "VERSION_MISMATCH", "SCHEMA_MISMATCH", "CONFLICT", "MIGRATION_MISMATCH", "SLOT_BUSY",
        "SLOT_LOST", "BUSY", "INTERNAL", "OUTCOME_UNKNOWN", "DISK_FULL", "RATE_LIMITED", "CANCELLED"};
    const bool has_code = std::find(std::begin(known_codes), std::end(known_codes), code) != std::end(known_codes);
    const bool matches = has_code
        ? reply.starts_with("-ERR " + code + " ") &&
          (space == std::string::npos || Contains(reply, part.substr(space + 1U)))
        : Contains(reply, part);
    if (reply.rfind("-ERR ", 0) != 0 || !matches) {
        std::fprintf(stderr, "expected an error with '%s', got '%s'\n", part.c_str(), reply.c_str());
        assert(false);
    }
}

Column MakeColumn(std::uint32_t id, std::string name, ColumnKind kind, std::uint32_t size, bool nullable = false) {
    Column column;
    column.id = id;
    column.name = std::move(name);
    column.type = ColumnType{.kind = kind, .size = size};
    column.nullable = nullable;
    return column;
}

TableSchema World() {
    auto id = MakeColumn(1, "id", ColumnKind::kUnsigned, 10);
    id.required = true;
    return TableSchema{
        .version = 1,
        .next_column_id = 9,
        .columns =
            {id,
             MakeColumn(2, "temp", ColumnKind::kSigned, 8, true),
             MakeColumn(3, "solid", ColumnKind::kBool, 1),
             MakeColumn(4, "h", ColumnKind::kFloat32, 32),
             MakeColumn(5, "d", ColumnKind::kFloat64, 64),
             MakeColumn(6, "mask", ColumnKind::kBits, 3, true),
             MakeColumn(7, "name", ColumnKind::kText, 16, true),
             MakeColumn(8, "blob", ColumnKind::kBytes, 4)},
    };
}

constexpr chunkdb::GeometryConfig kWorldGeometry{
    .large_chunk_width_chunks = 2,
    .large_chunk_height_chunks = 2,
    .chunk_width_blocks = 4,
    .chunk_height_blocks = 4,
    .block_bits = 10 + 8 + 1 + 32 + 64 + 3,
};

constexpr chunkdb::GeometryConfig kPlainGeometry{
    .large_chunk_width_chunks = 2,
    .large_chunk_height_chunks = 2,
    .chunk_width_blocks = 4,
    .chunk_height_blocks = 4,
    .block_bits = 12,
};

std::string LittleEndian(std::uint64_t value, std::size_t bytes) {
    std::string out;
    for (std::size_t i = 0; i < bytes; ++i) {
        out.push_back(static_cast<char>((value >> (8U * i)) & 0xffU));
    }
    return out;
}

// ":<n>\r\n" -> n.
std::uint64_t VersionOf(const std::string& reply) {
    assert(reply.size() > 3 && reply[0] == ':');
    return std::stoull(reply.substr(1));
}

struct Fixture {
    chunkdb::test::ScopedTempDir dir{"chunkdb-cql-engine"};
    std::shared_ptr<chunkdb::TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    chunkdb::SessionState session;

    explicit Fixture(std::chrono::milliseconds slot_sync_interval = chunkdb::kDefaultSlotSyncInterval,
        std::chrono::milliseconds feed_linger = std::chrono::seconds(30)) {
        chunkdb::CatalogConfig config;
        config.data_dir = dir.path();
        config.slot_sync_interval = slot_sync_interval;
        config.feed_linger = feed_linger;
        catalog = std::make_shared<chunkdb::TableCatalog>(config);
        (void)catalog->Create("world", kWorldGeometry, chunkdb::TableOptions{}, World());
        (void)catalog->Create("plain", kPlainGeometry, chunkdb::TableOptions{});
        engine = std::make_unique<CommandEngine>(
            chunkdb::EngineConfig{.require_auth = false, .server_version = "test",
                                  .txn_max_duration = chunkdb::txn_test::kTxnDuration},
            catalog);
        const std::string hello = engine->Execute(session, "HELLO 3\r\n");
        assert(hello.rfind("%15\r\n", 0) == 0);
    }

    std::string Run(const std::string& line, const Parameters& parameters = {}) {
        return engine->Execute(session, line + "\r\n", parameters);
    }
};

void TestReadMetadata() {
    Fixture f;
    ExpectReply(f.Run("GET BLOCK 0 0 FROM world WITH VERSION"), "*2\r\n_\r\n_\r\n");
    ExpectReply(f.Run("GET BLOCK 0 0 FROM world WITH SCHEMA"), "*2\r\n:1\r\n_\r\n");
    ExpectReply(f.Run("GET BLOCK 0 0 FROM world WITH VERSION WITH SCHEMA"), "*3\r\n_\r\n:1\r\n_\r\n");
    const auto version = f.Run("SET BLOCK 0 0 IN world id = 7, temp = -2");
    const auto row = f.Run("GET BLOCK 0 0 FROM world COLUMNS temp, id");
    ExpectReply(row, "*2\r\n:-2\r\n:7\r\n");
    for (const auto* clauses : {"WITH VERSION WITH SCHEMA", "WITH SCHEMA WITH VERSION"})
        ExpectReply(f.Run(std::string("GET BLOCK 0 0 FROM world COLUMNS temp, id ") + clauses),
                    "*3\r\n" + version + ":1\r\n" + row);
    ExpectReply(f.Run("GET BLOCK 1 1 FROM world WITH VERSION"), "*2\r\n" + version + "_\r\n");
    const auto area = f.Run("GET AREA 0 0 TO 1 1 FROM world COLUMNS id");
    ExpectReply(f.Run("GET AREA 0 0 TO 1 1 FROM world COLUMNS id WITH SCHEMA"), "*2\r\n:1\r\n" + area);
    ExpectReply(f.Run("ALTER TABLE world ADD COLUMN extra u8"), "+OK\r\n");
    ExpectReply(f.Run("GET BLOCK 0 0 FROM world COLUMNS extra WITH SCHEMA"), "*2\r\n:2\r\n*1\r\n:0\r\n");
}

void TestReadMetadataPairsConcurrentWrites() {
    Fixture f;
    const auto table = f.catalog->Find("world");
    auto lease = table->Acquire();
    auto& store = lease->store();
    store.SetBlock(0, 0, {{"id", std::uint64_t{0}}});
    const auto first = store.GetBlockWithVersion(0, 0);
    assert(first.version && first.values);
    std::barrier start(2);
    auto writer = std::async(std::launch::async, [&] {
        start.arrive_and_wait();
        for (std::uint64_t i = 1; i <= 256; ++i) store.SetBlock(0, 0, {{"id", i}});
    });
    start.arrive_and_wait();
    for (unsigned i = 0; i < 256; ++i) {
        const auto read = store.GetBlockWithVersion(0, 0);
        assert(read.version && read.values);
        assert(*read.version == *first.version + std::get<std::uint64_t>((*read.values)[0]));
    }
    writer.get();
    const auto last = store.GetBlockWithVersion(0, 0);
    assert(*last.version == *first.version + 256U);
}

void TestDescribeRevisionAndReadOnlyUnknown() {
    chunkdb::test::ScopedTempDir dir("chunkdb-describe-frontier");
    chunkdb::CatalogConfig config;
    config.data_dir = dir.path();
    std::string epoch;
    std::uint64_t committed = 0;
    {
        auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
        (void)catalog->Create("world", kWorldGeometry, chunkdb::TableOptions{}, World());
        CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
        chunkdb::SessionState session;
        (void)engine.Execute(session, "HELLO 3\r\n");
        const auto table = catalog->Find("world");
        auto lease = table->Acquire();
        epoch = chunkdb::StoreIdHex(lease->store().store_id());
        const auto before = *lease->store().CompletedRevision();
        committed = VersionOf(engine.Execute(session, "SET BLOCK 0 0 IN world id = 1\r\n"));
        assert(committed > before);
        const auto reply = engine.Execute(session, "DESCRIBE world\r\n");
        assert(reply.rfind("%10\r\n", 0) == 0);
        assert(Contains(reply, "$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n"));
        assert(Contains(reply, "$8\r\nrevision\r\n:" + std::to_string(committed) + "\r\n"));
        assert(Contains(reply, "$4\r\ndims\r\n:2\r\n$13\r\nchunk_columns\r\n*0\r\n"));
    }
    {
        auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
        auto lease = catalog->Find("world")->Acquire();
        // Recovered reservation gaps are terminal even before cold chunks load.
        assert(*lease->store().CompletedRevision() >= committed);
        assert(chunkdb::StoreIdHex(lease->store().store_id()) == epoch);
    }
    config.access_mode = chunkdb::AccessMode::kReadOnly;
    auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
    CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
    chunkdb::SessionState session;
    (void)engine.Execute(session, "HELLO 3\r\n");
    const auto reply = engine.Execute(session, "DESCRIBE world\r\n");
    assert(Contains(reply, "$8\r\nrevision\r\n_\r\n"));
    assert(Contains(reply, "$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n"));
    assert(Contains(engine.Execute(session, "GET BLOCK 0 0 FROM world COLUMNS id WITH VERSION\r\n"),
                    "*2\r\n:" + std::to_string(committed) + "\r\n*1\r\n:1\r\n"));
    ExpectReply(engine.Execute(session, "GET BLOCKS (0 0), (1 0) FROM world COLUMNS id\r\n"),
        "*2\r\n*1\r\n:1\r\n_\r\n");
    ExpectError(engine.Execute(session, "SET CHUNK 0 0 IN world BLOCKS (SET 0 0 id=2)\r\n"),
        "INVALID_ARGUMENT opened its data directory read-only");
}

void TestHello() {
    chunkdb::test::ScopedTempDir dir("chunkdb-cql-hello");
    chunkdb::CatalogConfig config;
    config.data_dir = dir.path();
    auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
    CommandEngine engine(
        chunkdb::EngineConfig{
            .require_auth = true,
            .users = chunkdb::test::MakeUsers(dir.path(), "admin", "secret"),
            .server_version = "test",
        },
        catalog);

    chunkdb::SessionState before;
    const auto early_payload = engine.PlanPayload(before, "SET CHUNK 0 0 IN world $1\r\n");
    assert(early_payload.plan == CommandEngine::PayloadPlan::kDiscard && early_payload.frame_count == 0U);
    assert(early_payload.reject_response == "-ERR PROTOCOL reason=hello_required expected HELLO 3\r\n");
    const auto wrong_hello = engine.PlanPayload(before, "HELLO 4 USER admin $1\r\n");
    assert(wrong_hello.plan == CommandEngine::PayloadPlan::kDiscard && wrong_hello.frame_count == 0U);
    chunkdb::SessionState retrying;
    const auto malformed_hello = engine.PlanPayload(retrying, "HELLO 3 USER admin $1 BOGUS\r\n");
    assert(malformed_hello.plan == CommandEngine::PayloadPlan::kDiscard && malformed_hello.frame_count == 1U);
    assert(engine.RejectPayload(retrying, "HELLO 3 USER admin $1 BOGUS", malformed_hello.reject_response).starts_with("-ERR SYNTAX "));
    assert(retrying.failed_auth_attempts == 1U && !retrying.close_after_reply);
    const auto duplicate_hello = engine.PlanPayload(retrying, "HELLO 3 WITH client_name=$1,CLIENT_NAME=$2\r\n");
    assert(duplicate_hello.plan == CommandEngine::PayloadPlan::kDiscard && duplicate_hello.frame_count == 2U);
    assert(engine.RejectPayload(retrying, "HELLO 3 WITH client_name=$1,CLIENT_NAME=$2", duplicate_hello.reject_response).starts_with("-ERR INVALID_ARGUMENT reason=duplicate_option "));
    assert(retrying.failed_auth_attempts == 1U && !retrying.close_after_reply);
    // Before authentication HELLO carries at most 12 parameter frames, also
    // when it is refused for its syntax; more are refused unread.
    std::string twelve = "HELLO 3 USER admin $1 WITH";
    for (unsigned i = 2U; i <= 12U; ++i) twelve += (i == 2U ? " o" : ",o") + std::to_string(i) + "=$" + std::to_string(i);
    const auto most = engine.PlanPayload(retrying, twelve + "\r\n");
    assert(most.plan == CommandEngine::PayloadPlan::kParameters && most.parameter_limits.size() == 12U);
    for (const auto& line : {twelve + ",o13=$13\r\n", twelve + ",o13=$13 BOGUS\r\n", twelve + ",o2=$13\r\n"}) {
        const auto too_many = engine.PlanPayload(retrying, line);
        assert(too_many.plan == CommandEngine::PayloadPlan::kDiscard && too_many.frame_count == 0U);
        assert(too_many.reject_response == "-ERR PROTOCOL reason=hello_parameter_limit HELLO takes at most 12 parameters\r\n");
    }
    chunkdb::SessionState refused;
    assert(engine.RejectPayload(refused, twelve, "-ERR PROTOCOL reason=hello_parameter_limit HELLO takes at most 12 parameters\r\n")
               .starts_with("-ERR PROTOCOL "));
    assert(refused.close_after_reply && refused.failed_auth_attempts == 0U);
    ExpectError(engine.Execute(before, "GET BLOCK 0 0 FROM world\r\n"), "PROTOCOL expected HELLO 3");
    assert(before.close_after_reply);

    chunkdb::SessionState other;
    ExpectError(engine.Execute(other, "HELLO 4\r\n"), "PROTOCOL expected HELLO 3");
    assert(other.close_after_reply);

    chunkdb::SessionState anonymous;
    ExpectError(
        engine.Execute(anonymous, "HELLO 3\r\n"),
        "AUTH_REQUIRED use HELLO 3 USER <name> $1 with a SCRAM-SHA-256 client-first message");

    chunkdb::SessionState with_table;
    ExpectError(
        engine.Execute(with_table, "HELLO 3 USER admin $1 TABLE world\r\n"),
        "SYNTAX column");
    chunkdb::SessionState with_token;
    ExpectError(
        engine.Execute(with_token, "HELLO 3 AUTH secret\r\n"),
        "SYNTAX column");

    chunkdb::SessionState wrong;
    ExpectError(
        chunkdb::test::LoginOnEngine(engine, wrong, "admin", "wrong"), "AUTH_FAILED invalid user or password");
    assert(!wrong.greeted);

    chunkdb::SessionState session;
    const std::string hello = chunkdb::test::LoginOnEngine(engine, session, "admin", "secret");
    assert(hello.rfind("%15\r\n$8\r\nprotocol\r\n:3\r\n$14\r\nserver_version\r\n$4\r\ntest\r\n", 0) == 0);
    assert(Contains(hello, "$14\r\nmax_parameters\r\n:65535\r\n"));
    assert(session.greeted);
    assert(Contains(hello, "$14\r\nmax_scan_limit\r\n:1024\r\n"));
    assert(Contains(hello, "$16\r\nserver_signature\r\n$"));
    // Frozen wire prefix followed by the unnumbered capabilities in name order.
    constexpr std::string_view kWireFeatures[]{
        "protocol_foundation",
        "ordered_versions",
        "read_metadata",
        "feed_progress",
        "slot_filters",
        "slot_takeover",
        "lineage",
        "connection_controls",
        "statement_timeout",
        "channel_binding",
        "area_paging",
        "area_scale",
        "read_only_transactions",
        "returning",
        "watch_catalog",
        "slot_areas",
        "scan_area",
        "watch_area_replace",
        "block_selection",
        "replication_apply",
        "messages",
        "slot_partitions",
        "replication_watch",
        "watch_channel",
        "slot_members",
        "block_batches",
        "secondary_indexes",
        "area_copy",
        "area_within",
        "area_writes",
        "block_value_lookup",
        "explain",
        "failover",
        "feed_transactions",
        "range_maps",
        "read_positions",
        "replication_apply_group",
        "replication_apply_maintenance",
        "replication_apply_tables",
        "request_ids",
        "write_tags",
    };
    constexpr std::string_view kFeaturesKey = "$8\r\nfeatures\r\n";
    const auto features_at = hello.find(kFeaturesKey);
    assert(features_at != std::string::npos);
    auto feature_bytes = std::string_view(hello).substr(features_at + kFeaturesKey.size());
    const auto take_line = [&feature_bytes] {
        const auto end = feature_bytes.find("\r\n");
        assert(end != std::string_view::npos);
        const auto line = feature_bytes.substr(0, end);
        feature_bytes.remove_prefix(end + 2U);
        return line;
    };
    const auto feature_header = take_line();
    assert(feature_header == "*" + std::to_string(std::size(kWireFeatures)));
    for (const auto expected : kWireFeatures) {
        const auto bulk_header = take_line();
        const auto name = take_line();
        assert(bulk_header == "$" + std::to_string(name.size()));
        assert(name == expected);
    }
    assert(feature_bytes.starts_with("$7\r\noptions\r\n"));
    assert(hello.ends_with("$11\r\nreplication\r\n%2\r\n$4\r\nrole\r\n$7\r\nprimary\r\n$9\r\nread_only\r\n#f\r\n"));
    assert(Contains(hello, "$6\r\nlimits\r\n%10\r\n"));
    assert(Contains(hello, "$17\r\nmax_message_bytes\r\n:16384\r\n"));
    assert(Contains(hello, "$20\r\nrequest_id_window_ms\r\n:600000\r\n$20\r\nrequest_id_max_bytes\r\n:67108864\r\n"));
    ExpectError(engine.Execute(session, "HELLO 3\r\n"), "PROTOCOL HELLO was already sent");
    ExpectReply(engine.Execute(session, "PING\r\n"), "+PONG\r\n");
    // Commands of the retired protocol 2 are not statements.
    ExpectError(engine.Execute(session, "GET 0 0\r\n"), "SYNTAX column 5: expected BLOCK, BLOCKS, CHUNK or AREA, got '0'");
    ExpectError(engine.Execute(session, "CHUNKGET 0 0\r\n"), "UNKNOWN_COMMAND column 1: unknown statement 'CHUNKGET'");
}

void TestLiteralsAndTypedReplies() {
    Fixture f;
    const std::string set = f.Run(
        "SET BLOCK 1 2 IN world id = 5, temp = -3, solid = TRUE, h = 1.5, d = 2e-3, mask = b'110', "
        "name = 'it''s', blob = x'00ff'");
    const std::uint64_t version = VersionOf(set);
    ExpectReply(
        f.Run("GET BLOCK 1 2 FROM world"),
        std::string("*8\r\n:5\r\n:-3\r\n#t\r\n,1.5\r\n,0.002\r\n$1\r\n\x03\r\n$4\r\nit's\r\n$2\r\n") +
            std::string("\x00\xff", 2) + "\r\n");
    ExpectReply(f.Run("get block 1 2 from world columns name, id"), "*2\r\n$4\r\nit's\r\n:5\r\n");
    ExpectReply(f.Run("GET BLOCK 1 3 FROM world"), "_\r\n");

    // A new block takes defaults: NULL for NULL columns, zero and empty
    // otherwise.
    (void)VersionOf(f.Run("SET BLOCK 0 0 IN world id = 1"));
    ExpectReply(f.Run("GET BLOCK 0 0 FROM world"), "*8\r\n:1\r\n_\r\n#f\r\n,0\r\n,0\r\n_\r\n_\r\n$0\r\n\r\n");
    (void)VersionOf(f.Run("SET BLOCK 0 0 IN world h = -inf, d = nan, temp = NULL"));
    ExpectReply(f.Run("GET BLOCK 0 0 FROM world COLUMNS h, d, temp"), "*3\r\n,-inf\r\n,nan\r\n_\r\n");
    (void)VersionOf(f.Run("SET BLOCK 0 0 IN world h = 3, d = -7"));
    ExpectReply(f.Run("GET BLOCK 0 0 FROM world COLUMNS h, d"), "*2\r\n,3\r\n,-7\r\n");

    // IF VERSION: the chunk version, as in every conditional write.
    ExpectError(
        f.Run("SET BLOCK 1 2 IN world id = 6 IF VERSION 1"),
        "VERSION_MISMATCH current=" + std::to_string(VersionOf(f.Run("SET BLOCK 1 2 IN world id = 5"))));
    const std::uint64_t current = VersionOf(f.Run("SET BLOCK 1 2 IN world id = 5"));
    assert(current > version);
    const std::uint64_t next = VersionOf(f.Run("SET BLOCK 1 2 IN world id = 6 IF VERSION " + std::to_string(current)));
    assert(next > current);
    ExpectReply(f.Run("GET BLOCK 1 2 FROM world COLUMNS id"), "*1\r\n:6\r\n");

    ExpectError(f.Run("DELETE BLOCK 1 2 FROM world IF VERSION " + std::to_string(current)), "VERSION_MISMATCH");
    ExpectReply(f.Run("GET BLOCK 1 2 FROM world COLUMNS id"), "*1\r\n:6\r\n");
    (void)VersionOf(f.Run("DELETE BLOCK 1 2 FROM world IF VERSION " + std::to_string(next)));
    ExpectReply(f.Run("GET BLOCK 1 2 FROM world"), "_\r\n");
    // Deleting an absent block changes nothing and still answers the version.
    (void)VersionOf(f.Run("DELETE BLOCK 1 2 FROM world"));
}

void TestParameters() {
    Fixture f;
    const double quarter = 0.25;
    const std::string set = f.Run(
        "SET BLOCK 3 3 IN world id = $1, d = $2, name = $3, temp = $4, h = $5, solid = $6, mask = $7, blob = $8",
        Parameters{
            LittleEndian(7, 8),
            LittleEndian(std::bit_cast<std::uint64_t>(quarter), 8),
            std::string("h\ri"),
            std::nullopt,
            LittleEndian(std::bit_cast<std::uint32_t>(2.5F), 4),
            std::string(1, '\x01'),
            std::string(1, '\x05'),
            std::string(),
        });
    (void)VersionOf(set);
    ExpectReply(
        f.Run("GET BLOCK 3 3 FROM world"),
        "*8\r\n:7\r\n_\r\n#t\r\n,2.5\r\n,0.25\r\n$1\r\n\x05\r\n$3\r\nh\ri\r\n$0\r\n\r\n");
    (void)VersionOf(f.Run("SET BLOCK 3 3 IN world temp = $1", Parameters{LittleEndian(static_cast<std::uint64_t>(-100), 8)}));
    ExpectReply(f.Run("GET BLOCK 3 3 FROM world COLUMNS temp"), "*1\r\n:-100\r\n");

    ExpectError(f.Run("SET BLOCK 3 3 IN world id = $1", Parameters{LittleEndian(7, 4)}), "$1 for column id (u10) must be 8 bytes, got 4");
    ExpectError(f.Run("SET BLOCK 3 3 IN world solid = $1", Parameters{std::string(1, '\x02')}), "must be 0 or 1");
    ExpectError(f.Run("SET BLOCK 3 3 IN world mask = $1", Parameters{std::string(1, '\x08')}), "has bits past its width");
    ExpectError(f.Run("SET BLOCK 3 3 IN world id = $1", Parameters{LittleEndian(1024, 8)}), "id");
    ExpectError(f.Run("SET BLOCK 3 3 IN world id = $1"), "PROTOCOL the statement takes 1 parameters, got 0");
    ExpectReply(f.Run("GET BLOCK 3 3 FROM world COLUMNS id, solid"), "*2\r\n:7\r\n#t\r\n");
}

void TestErrors() {
    Fixture f;
    ExpectError(f.Run("GET BLOCK 0 0 FROM nowhere"), "NO_TABLE table 'nowhere' does not exist");
    ExpectError(f.Run("GET BLOCK 0 0 FROM world COLUMNS nope"), "INVALID_ARGUMENT the table has no column nope");
    ExpectError(f.Run("SET BLOCK 0 0 IN world nope = 1"), "INVALID_ARGUMENT the table has no column nope");
    ExpectError(f.Run("SET BLOCK 0 0 IN world id = 'x'"), "column id (u10) does not take text");
    ExpectError(f.Run("SET BLOCK 0 0 IN world id = -1"), "does not hold a negative value");
    ExpectError(f.Run("SET BLOCK 0 0 IN world id = 1.5"), "does not take a number with a fraction");
    ExpectError(f.Run("SET BLOCK 0 0 IN world id = 1, solid = 1"), "column solid (bool) does not take an integer");
    ExpectError(f.Run("SET BLOCK 0 0 IN world id = 1, h = 1e39"), "column h (f32) does not hold this value");
    ExpectError(f.Run("SET BLOCK 0 0 IN world id = 2000"), "INVALID_ARGUMENT");
    ExpectError(f.Run("SET BLOCK 0 0 IN world id = 1, id = 2"), "given twice");
    ExpectError(f.Run("SET BLOCK 0 0 IN world temp = 1"), "REQUIRED");
    ExpectError(f.Run("SET BLOCK 0 0 IN world id = 1, name = '01234567890123456'"), "INVALID_ARGUMENT");
    ExpectError(f.Run("SET BLOCK 0 0 IN world id = 1, mask = b'1'"), "INVALID_ARGUMENT");
    ExpectError(f.Run("GET BLOCK 0 0 FROM world;"), "SYNTAX column 25: unexpected ';'");
    ExpectError(f.Run("SET BLOCK 0 0 IN world id = 1\x01"), "SYNTAX column 30: unexpected '\\x01'");
    ExpectError(f.Run("SET BLOCK 0 0 IN world id = 1\xc3\xa9"), "SYNTAX column 30: unexpected '\\xc3'");
    ExpectReply(f.Run("GET BLOCK 0 0 FROM world"), "_\r\n");
}

// A table of one bits(N) column, as protocol 2 tables are.
void TestBitStringTable() {
    Fixture f;
    const std::uint64_t version = VersionOf(f.Run("SET BLOCK 5 5 IN plain bits = b'101000000001'"));
    ExpectReply(f.Run("GET BLOCK 5 5 FROM plain"), "*1\r\n$2\r\n\x05\x08\r\n");
    ExpectError(f.Run("DELETE BLOCK 5 5 FROM plain IF VERSION " + std::to_string(version + 1)), "VERSION_MISMATCH");
    (void)VersionOf(f.Run("DELETE BLOCK 5 5 FROM plain IF VERSION " + std::to_string(version)));
    ExpectReply(f.Run("GET BLOCK 5 5 FROM plain"), "_\r\n");
}

void TestPackedBlockReadValues() {
    Fixture f;
    ExpectReply(f.Run("CREATE TABLE packed (aligned u8 DEFAULT 0, small bits(3) NULL, wide bits(65) NULL) CHUNK 2 x 2"),
        "+OK\r\n");
    const std::string wide = "1" + std::string(63U, '0') + "1";
    (void)VersionOf(f.Run("SET BLOCK 1 1 IN packed aligned=200, small=b'101', wide=b'" + wide + "'"));
    const std::string wide_bytes = "\x01" + std::string(7U, '\0') + "\x01";
    const auto small = chunkdb::Protocol::Bulk("\x05");
    const auto bulk = chunkdb::Protocol::Bulk(wide_bytes);
    ExpectReply(f.Run("GET BLOCK 1 1 FROM packed"), "*3\r\n:200\r\n" + small + bulk);
    ExpectReply(f.Run("GET BLOCK 1 1 FROM packed COLUMNS wide, small"), "*2\r\n" + bulk + small);
}

void TestPlanParameters() {
    Fixture f;
    using Plan = CommandEngine::PayloadPlan;
    auto plan = f.engine->PlanPayload(f.session, "SET BLOCK 0 0 IN world name = $2, id = $1, mask = $3\r\n");
    assert(plan.plan == Plan::kParameters);
    assert(plan.frame_count == 3U);
    assert((plan.parameter_limits == std::vector<std::size_t>{8, 16, 1}));
    assert(f.engine->PlanPayload(f.session, "GET BLOCK 0 0 FROM world\r\n").plan == Plan::kNone);
    assert(f.engine->PlanPayload(f.session, "SET BLOCK 0 0 IN world name = 'costs $1'\r\n").plan == Plan::kNone);

    plan = f.engine->PlanPayload(f.session, "SET BLOCK 0 0 IN nowhere id = $1\r\n");
    assert(plan.plan == Plan::kDiscard && Contains(plan.reject_response, "NO_TABLE"));
    plan = f.engine->PlanPayload(f.session, "SET BLOCK 0 0 IN world nope = $1\r\n");
    assert(plan.plan == Plan::kDiscard && Contains(plan.reject_response, "no column nope"));
    plan = f.engine->PlanPayload(f.session, "SET BLOCK $1\r\n");
    assert(plan.plan == Plan::kDiscard && Contains(plan.reject_response, "SYNTAX"));
    plan = f.engine->PlanPayload(f.session, "SET BLOCK 0 0 IN world id = $1, d = $3\r\n");
    assert(plan.plan == Plan::kDiscard && Contains(plan.reject_response, "without gaps"));
    assert(plan.frame_count == 2U);
    plan = f.engine->PlanPayload(f.session, "SET BLOCK 0 0 IN world id = $1, d = $1\r\n");
    assert(plan.plan == Plan::kDiscard && plan.frame_count == 2U);
}

// One statement may name the same column many times. The store refuses that
// only once every frame has been read, so without a bound on the frames'
// total size a request line of a few kilobytes made the server accept tens of
// gigabytes of parameters before answering "column b is given twice". The
// connection now applies the bound to actual declared frame lengths.
void TestPlanParametersBoundsTheirTotal() {
    Fixture f;
    using Plan = CommandEngine::PayloadPlan;
    auto wide = MakeColumn(1, "f", ColumnKind::kUnsigned, 8);
    wide.required = true;
    const TableSchema schema{
        .version = 1,
        .next_column_id = 3,
        .columns = {wide, MakeColumn(2, "b", ColumnKind::kBytes, chunkdb::kMaxVariableValueBytes, true)},
    };
    constexpr chunkdb::GeometryConfig geometry{
        .large_chunk_width_chunks = 2,
        .large_chunk_height_chunks = 2,
        .chunk_width_blocks = 4,
        .chunk_height_blocks = 4,
        .block_bits = 8,
    };
    (void)f.catalog->Create("big", geometry, chunkdb::TableOptions{}, schema);

    // One frame at the column's maximum is still planned: the bound only
    // refuses a total no block could ever store.
    auto plan = f.engine->PlanPayload(f.session, "SET BLOCK 0 0 IN big b = $1\r\n");
    assert(plan.plan == Plan::kParameters);
    assert((plan.parameter_limits == std::vector<std::size_t>{chunkdb::kMaxVariableValueBytes}));

    // Column maxima are not summed. The connection receives this ceiling
    // and checks each actual length before reading its payload.
    std::string line = "SET BLOCK 0 0 IN big b = $1";
    for (int i = 2; i <= 5; ++i) {
        line += ", b = $" + std::to_string(i);
    }
    plan = f.engine->PlanPayload(f.session, line + "\r\n");
    assert(plan.plan == Plan::kParameters);
    assert(plan.parameter_limits == std::vector<std::size_t>(5, chunkdb::kMaxVariableValueBytes));
    assert(plan.parameter_bytes_limit == chunkdb::kVarMaxChunkBytesLimit + chunkdb::kMaxColumnsPerTable * 8U);
    ExpectError(f.Run(line, Parameters{"a", "b", "c", "d", "e"}), "column b is given twice");

    const auto tagged = f.engine->PlanPayload(f.session, line + " TAG $6\r\n");
    assert(tagged.plan == Plan::kParameters && tagged.parameter_limits.size() == 6U);
    assert(tagged.parameter_limits.back() == 256U && tagged.parameter_bytes_limit == 67117312U);
    const auto publishing = f.engine->PlanPayload(f.session, line + " PUBLISH 'orders' $6 TAG $7\r\n");
    assert(publishing.plan == Plan::kParameters && publishing.parameter_limits.size() == 7U);
    assert(publishing.parameter_limits[5] == chunkdb::kMaxFeedMessageBytes && publishing.parameter_limits[6] == 256U);
    assert(publishing.parameter_bytes_limit == tagged.parameter_bytes_limit + chunkdb::kMaxFeedMessageBytes);

    // Many fixed-width parameters stay well inside it.
    assert(f.engine->PlanPayload(f.session, "SET BLOCK 0 0 IN big f = $1, b = $2\r\n").plan == Plan::kParameters);
}

void TestDistinctLargeMaximumParameters() {
    Fixture f;
    auto fixed = MakeColumn(1, "f", ColumnKind::kUnsigned, 8);
    fixed.required = true;
    TableSchema schema{.version = 1, .next_column_id = 7, .columns = {fixed}};
    for (std::uint32_t i = 1; i <= 5; ++i) {
        schema.columns.push_back(MakeColumn(i + 1, "b" + std::to_string(i),
                                          ColumnKind::kBytes, chunkdb::kMaxVariableValueBytes));
    }
    constexpr chunkdb::GeometryConfig geometry{
        .large_chunk_width_chunks = 2, .large_chunk_height_chunks = 2,
        .chunk_width_blocks = 4, .chunk_height_blocks = 4, .block_bits = 8};
    (void)f.catalog->Create("large_columns", geometry, chunkdb::TableOptions{}, schema);
    const std::string line =
        "SET BLOCK 0 0 IN large_columns f = 7, b1 = $1, b2 = $2, b3 = $3, b4 = $4, b5 = $5";
    const auto plan = f.engine->PlanPayload(f.session, line + "\r\n");
    assert(plan.plan == CommandEngine::PayloadPlan::kParameters);
    assert(plan.parameter_limits == std::vector<std::size_t>(5, chunkdb::kMaxVariableValueBytes));
    (void)VersionOf(f.Run(line, Parameters{"a", "b", "c", "d", "e"}));
    ExpectReply(f.Run("GET BLOCK 0 0 FROM large_columns"),
                "*6\r\n:7\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n$1\r\ne\r\n");
}

// Reads a bulk reply: its bytes.
std::string BulkOf(const std::string& reply) {
    assert(reply.size() >= 4 && reply[0] == '$');
    const std::size_t header_end = reply.find("\r\n");
    const std::size_t length = std::stoull(reply.substr(1, header_end - 1));
    assert(reply.size() == header_end + 2 + length + 2);
    return reply.substr(header_end + 2, length);
}

std::uint64_t LoadLittleEndian(const std::string& bytes, std::size_t offset, std::size_t size) {
    std::uint64_t value = 0;
    for (std::size_t i = 0; i < size; ++i) {
        value |= static_cast<std::uint64_t>(static_cast<std::uint8_t>(bytes[offset + i])) << (8U * i);
    }
    return value;
}

chunkdb::ChunkFormSections FormSections(const std::string& bytes) {
    return chunkdb::ParseChunkFormSections({reinterpret_cast<const std::uint8_t*>(bytes.data()), bytes.size()},
        UINT32_MAX, chunkdb::ChunkFormReadMode::kRead);
}
std::string FormSection(const std::string& bytes, chunkdb::ChunkFormSectionKind kind) {
    for (const auto& section : FormSections(bytes).sections)
        if (section.kind == static_cast<unsigned>(kind))
            return {reinterpret_cast<const char*>(section.body.data()), section.body.size()};
    return {};
}
void SetFormPresence(std::string* bytes, std::uint8_t value) {
    for (const auto& section : FormSections(*bytes).sections)
        if (section.kind == static_cast<unsigned>(chunkdb::ChunkFormSectionKind::kPresence)) {
            (*bytes)[static_cast<std::size_t>(section.body.data() - reinterpret_cast<const std::uint8_t*>(bytes->data()))] =
                static_cast<char>(value);
            return;
        }
    assert(false);
}

void TestChunkStatements() {
    Fixture f;
    const auto geometry = f.catalog->Find("world")->geometry();
    std::size_t fixed_values_bytes = 0U;
    for (const auto& column : geometry.layout().fixed_columns())
        fixed_values_bytes += (column.width * geometry.ChunkBlockCount() + 7U) / 8U;
    const std::size_t presence_bytes = 2;
    // A written chunk whose last block was deleted retains a form/version.
    (void)VersionOf(f.Run("SET BLOCK 8 8 IN world id = 1"));
    (void)VersionOf(f.Run("DELETE BLOCK 8 8 FROM world"));
    const std::string empty = BulkOf(f.Run("GET CHUNK 2 2 FROM world"));
    assert(FormSection(empty, chunkdb::ChunkFormSectionKind::kFixedValues).size() == fixed_values_bytes);
    assert(FormSections(empty).header.schema_version == 1U);
    assert(FormSection(empty, chunkdb::ChunkFormSectionKind::kPresence) == std::string(presence_bytes, '\0'));
    const std::uint64_t empty_version = FormSections(empty).header.chunk_version;
    std::string one_block = empty;
    SetFormPresence(&one_block, 1U);
    const std::uint64_t created = VersionOf(
        f.Run("SET CHUNK 2 2 IN world $1 IF VERSION " + std::to_string(empty_version), Parameters{one_block}));
    assert(created != empty_version);
    ExpectError(
        f.Run("SET CHUNK 2 2 IN world $1 IF VERSION " + std::to_string(empty_version), Parameters{one_block}),
        "VERSION_MISMATCH current=" + std::to_string(created));

    (void)VersionOf(f.Run("SET BLOCK 0 0 IN world id = 3, name = 'ab', blob = x'01'"));
    const std::uint64_t version = VersionOf(f.Run("SET BLOCK 1 0 IN world id = 4, temp = -1, mask = b'111'"));
    const std::string form = BulkOf(f.Run("GET CHUNK 0 0 FROM world"));
    // version, schema version, presence (blocks 0 and 1), payload, then the
    // VARS entries:
    // name and blob of block 0, 12 bytes of header each.
    assert(FormSection(form, chunkdb::ChunkFormSectionKind::kFixedValues).size() == fixed_values_bytes);
    assert(FormSection(form, chunkdb::ChunkFormSectionKind::kVariableValues).size() == (12U + 2U) + (12U + 1U));
    assert(FormSections(form).header.chunk_version == version);
    assert(FormSection(form, chunkdb::ChunkFormSectionKind::kPresence) == std::string("\x03\0", 2U));

    // The same state into another chunk; the version is not read.
    std::string copy = form;
    copy[8] = '\x7f';
    const std::uint64_t written = VersionOf(f.Run("SET CHUNK 1 1 IN world $1", Parameters{copy}));
    ExpectReply(f.Run("GET BLOCK 4 4 FROM world COLUMNS id, name, blob"), "*3\r\n:3\r\n$2\r\nab\r\n$1\r\n\x01\r\n");
    ExpectReply(f.Run("GET BLOCK 5 4 FROM world COLUMNS id, temp, mask, name"), "*4\r\n:4\r\n:-1\r\n$1\r\n\x07\r\n_\r\n");
    ExpectError(
        f.Run("SET CHUNK 1 1 IN world $1 IF VERSION " + std::to_string(written + 1), Parameters{copy}),
        "VERSION_MISMATCH current=" + std::to_string(written));
    // A state with no values for text and bytes removes them.
    auto bare_sections = FormSections(form);
    for (auto& section : bare_sections.sections)
        if (section.kind == static_cast<unsigned>(chunkdb::ChunkFormSectionKind::kVariableValues)) section.body = {};
    const auto bare_bytes = chunkdb::SerializeChunkFormSections(bare_sections.header, bare_sections.sections, UINT32_MAX);
    const std::string bare(bare_bytes.begin(), bare_bytes.end());
    (void)VersionOf(f.Run("SET CHUNK 1 1 IN world $1 IF VERSION " + std::to_string(written), Parameters{bare}));
    ExpectReply(f.Run("GET BLOCK 4 4 FROM world COLUMNS id, name, blob"), "*3\r\n:3\r\n_\r\n$0\r\n\r\n");

    // COLUMNS: the sections of the named columns, then their values.
    const std::string id_only = BulkOf(f.Run("GET CHUNK 0 0 FROM world COLUMNS id"));
    assert(FormSection(id_only, chunkdb::ChunkFormSectionKind::kFixedValues).size() == 20U);
    assert(FormSection(id_only, chunkdb::ChunkFormSectionKind::kFixedValues) ==
        FormSection(form, chunkdb::ChunkFormSectionKind::kFixedValues).substr(0U, 20U));
    const std::string name_only = BulkOf(f.Run("GET CHUNK 0 0 FROM world COLUMNS name"));
    assert(FormSection(name_only, chunkdb::ChunkFormSectionKind::kFixedValues).empty());
    assert(FormSection(name_only, chunkdb::ChunkFormSectionKind::kVariableValues).substr(12U) == "ab");

    ExpectError(f.Run("SET CHUNK 1 1 IN world $1", Parameters{form.substr(0, 20)}), "INVALID_ARGUMENT chunk form header is truncated");
    ExpectError(f.Run("SET CHUNK 1 1 IN world $1", Parameters{std::nullopt}), "the chunk cannot be NULL");
    std::string absent = form;
    SetFormPresence(&absent, 2U);  // block 0, which has variable values, absent
    ExpectError(f.Run("SET CHUNK 1 1 IN world $1", Parameters{absent}), "a value of an absent block");
    ExpectReply(f.Run("GET BLOCK 4 4 FROM world COLUMNS id"), "*1\r\n:3\r\n");

    auto plan = f.engine->PlanPayload(f.session, "SET CHUNK 0 0 IN world $1\r\n");
    assert(plan.plan == CommandEngine::PayloadPlan::kParameters);
    assert(plan.parameter_limits.size() == 1U && plan.parameter_limits.front() > chunkdb::kVarMaxChunkBytesLimit &&
        plan.parameter_limits.front() < chunkdb::kVarMaxChunkBytesLimit + 1048576U);

    // A form encoded for another schema version is refused: its bytes would
    // land in the wrong columns.
    ExpectReply(f.Run("ALTER TABLE world ADD COLUMN extra u8 NULL"), "+OK\r\n");
    ExpectError(
        f.Run("SET CHUNK 1 1 IN world $1", Parameters{form}),
        "SCHEMA_MISMATCH current=2 actual=1 table=world reason=schema_mismatch the chunk was encoded for schema version 1");
    ExpectError(f.Run("SET CHUNK 1 1 IN world $1", Parameters{form}),
        "use DESCRIBE world and encode the chunk again with the current columns");
    ExpectReply(f.Run("GET BLOCK 4 4 FROM world COLUMNS id"), "*1\r\n:3\r\n");
    const std::string current = BulkOf(f.Run("GET CHUNK 1 1 FROM world"));
    assert(FormSections(current).header.schema_version == 2U);
    (void)VersionOf(f.Run("SET CHUNK 1 1 IN world $1", Parameters{current}));
}

void TestUnwrittenChunk() {
    Fixture f;
    // Loading a read cache entry does not make a chunk written.
    ExpectReply(f.Run("GET CHUNK 9 9 FROM world"), "_\r\n");
    ExpectReply(f.Run("GET CHUNK 9 9 FROM world COLUMNS id"), "_\r\n");
    ExpectReply(f.Run("GET AREA 9 9 TO 9 9 FROM world"), "*0\r\n");
    assert(f.Run("SCAN CHUNKS FROM world").find("$6\r\nchunks\r\n*0\r\n$4\r\nmore\r\n#f\r\n") != std::string::npos);
    const auto table = f.catalog->Find("world");
    {
        auto lease = table->Acquire();
        assert(lease);
        const auto dir = f.dir.path() / "tables/world";
        assert(!std::filesystem::exists(chunkdb::ChunkDataPath(dir, lease->store().geometry(), {9, 9})));
        assert(!std::filesystem::exists(chunkdb::ChunkWalPath(dir, lease->store().geometry(), {9, 9})));
    }
    ExpectReply(f.Run("BEGIN"), "+OK\r\n");
    ExpectReply(f.Run("GET CHUNK 9 9 FROM world"), "_\r\n");
    chunkdb::SessionState writer;
    ExpectReply(f.engine->Execute(writer, "HELLO 3\r\n").substr(0, 5), "%15\r\n");
    assert(VersionOf(f.engine->Execute(writer, "SET BLOCK 36 36 IN world id = 7\r\n")) > 0);
    // The snapshot remembers absence even though the live chunk now exists.
    ExpectReply(f.Run("GET CHUNK 9 9 FROM world"), "_\r\n");
    ExpectReply(f.Run("ROLLBACK"), "+OK\r\n");
    const auto deleted = VersionOf(f.Run("DELETE BLOCK 36 36 FROM world"));
    const auto empty = BulkOf(f.Run("GET CHUNK 9 9 FROM world"));
    assert(FormSections(empty).header.chunk_version == deleted &&
        FormSection(empty, chunkdb::ChunkFormSectionKind::kPresence) == std::string(2U, '\0'));
    ExpectReply(f.Run("ALTER TABLE world SET checkpoint_updates = 999999"), "+OK\r\n");
    assert(BulkOf(f.Run("GET CHUNK 9 9 FROM world")) == empty);
    {
        auto lease = table->Acquire();
        lease->store().CheckpointForTests(9, 9);
    }
    // Collection removed the artifacts but the cached tombstone still exists.
    assert(BulkOf(f.Run("GET CHUNK 9 9 FROM world")) == empty);
    ExpectReply(f.Run("ALTER TABLE world SET checkpoint_updates = 999998"), "+OK\r\n");
    assert(BulkOf(f.Run("GET CHUNK 9 9 FROM world")) == empty);
    ExpectReply(f.Run("GET AREA 9 9 TO 9 9 FROM world"), "*0\r\n");
    ExpectReply(f.Run("BEGIN"), "+OK\r\n");
    ExpectReply(f.Run("GET CHUNK 10 10 FROM world"), "_\r\n");
    ExpectReply(f.Run("DELETE BLOCK 40 40 FROM world"), "_\r\n");
    ExpectReply(f.Run("GET CHUNK 10 10 FROM world"), "_\r\n");
    ExpectReply(f.Run("SET BLOCK 40 40 IN world id = 8"), "_\r\n");
    assert(FormSection(BulkOf(f.Run("GET CHUNK 10 10 FROM world")), chunkdb::ChunkFormSectionKind::kPresence)[0] == 1);
    ExpectReply(f.Run("ROLLBACK"), "+OK\r\n");
    ExpectReply(f.Run("GET CHUNK 10 10 FROM world"), "_\r\n");
}

void TestNonAsciiLiteral() {
    Fixture f;
    const std::string text = "Қазақ 🌍";
    assert(VersionOf(f.Run("SET BLOCK 0 0 IN world id = 1, name = '" + text + "'")) > 0);
    ExpectReply(f.Run("GET BLOCK 0 0 FROM world COLUMNS name"), "*1\r\n$" + std::to_string(text.size()) + "\r\n" + text + "\r\n");
}

void TestSetChunkBlockEdits() {
    Fixture f;
    ExpectReply(f.Run("CREATE TABLE p (n u8 REQUIRED, name text(8) NULL) CHUNK 2 x 2 x 2 "
        "CHUNK COLUMNS (owner u8 REQUIRED)"), "+OK\r\n");
    const std::string batch = "SET CHUNK -1 0 -1 IN p BLOCKS ";
    const std::string points = "GET BLOCKS (-2 0 -2), (-1 1 -1), (-2 1 -1) FROM p";
    ExpectError(f.Run(batch + "(SET -2 0 -2 n=1)"), "INVALID_ARGUMENT REQUIRED chunk columns");
    (void)VersionOf(f.Run("SET CHUNK -1 0 -1 IN p META owner=5"));
    (void)VersionOf(f.Run("SET BLOCK -1 1 -1 IN p n=8"));
    const auto previous = VersionOf(f.Run("SET BLOCK -2 0 -2 IN p n=9, name='keep'"));
    const auto old = f.Run(points + " WITH VERSION");
    ExpectError(f.Run(batch + "(SET -2 0 -2 n=1), (SET -2 1 -1 name='bad')"), "INVALID_ARGUMENT");
    ExpectError(f.Run(batch + "(SET -2 0 -2 n=1), (DELETE -2 0 -2)"), "INVALID_ARGUMENT appears twice");
    ExpectError(f.Run(batch + "(SET -2 0 -2 n=1), (DELETE 0 0 -2)"), "INVALID_ARGUMENT named chunk");
    ExpectError(f.Run(batch + "(SET -2 0 -2 n=1) IF ABSENT"), "VERSION_MISMATCH");
    ExpectError(f.Run(batch + "(SET -2 0 -2 n=1) IF VERSION " + std::to_string(previous - 1U)), "VERSION_MISMATCH");
    ExpectReply(f.Run(points + " WITH VERSION"), old);

    const auto changed = VersionOf(f.Run(batch + "(SET -2 0 -2 n=$2), (DELETE -1 1 -1), "
        "(SET -2 1 -1 n=3, name=$1) IF VERSION " + std::to_string(previous), {"new", LittleEndian(1U, 8U)}));
    assert(changed > previous);
    const auto applied = "*3\r\n*2\r\n:1\r\n$4\r\nkeep\r\n_\r\n*2\r\n:3\r\n$3\r\nnew\r\n";
    ExpectReply(f.Run(points), applied);
    assert(VersionOf(f.Run(batch + "(SET -2 0 -2 n=1)")) == changed);

    ExpectReply(f.Run("BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(batch + "(SET -2 0 -2 n=4), (DELETE -2 1 -1)"), "_\r\n");
    ExpectError(f.Run(batch + "(SET -2 0 -2 n=5), (SET -2 1 -1 name='bad')"), "INVALID_ARGUMENT");
    ExpectReply(f.Run(points + " COLUMNS n WITH VERSION"), "*3\r\n*2\r\n_\r\n*1\r\n:4\r\n*2\r\n_\r\n_\r\n*2\r\n_\r\n_\r\n");
    ExpectReply(f.Run("ROLLBACK"), "+OK\r\n");
    ExpectReply(f.Run(points), applied);

    ExpectReply(f.Run("BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(batch + "(SET -2 0 -2 n=4), (DELETE -2 1 -1)"), "_\r\n");
    assert(VersionOf(f.Run("COMMIT")) > changed);
    ExpectReply(f.Run(points + " COLUMNS n"), "*3\r\n*1\r\n:4\r\n_\r\n_\r\n");
}

void TestAreaStatements() {
    Fixture f;
    (void)VersionOf(f.Run("SET BLOCK 0 0 IN world id = 1, name = 'x'"));
    const std::uint64_t far = VersionOf(f.Run("SET BLOCK 9 -1 IN world id = 2"));
    const std::string box = f.Run("GET AREA -1 -1 TO 2 0 FROM world COLUMNS name");
    // Chunks (0, 0) and (2, -1), in ascending x then y.
    assert(box.rfind("*2\r\n*3\r\n:0\r\n:0\r\n$", 0) == 0);
    const auto projected = BulkOf(f.Run("GET CHUNK 2 -1 FROM world COLUMNS name"));
    const std::string second = "*3\r\n:2\r\n:-1\r\n$" + std::to_string(projected.size()) + "\r\n";
    assert(box.find(second) != std::string::npos);
    const std::size_t at = box.find(second) + second.size();
    assert(LoadLittleEndian(box, at + 8U, 8) == far);
    ExpectReply(f.Run("GET AREA 5 5 TO 6 6 FROM world"), "*0\r\n");
    const std::string around = f.Run("GET AREA AROUND 1 0 RADIUS 1 FROM world COLUMNS id");
    assert(around.rfind("*1\r\n*3\r\n:0\r\n:0\r\n$", 0) == 0);
    ExpectError(f.Run("GET AREA 0 0 TO " + std::to_string(f.catalog->query_limits().max_area_chunks) +
        " 0 FROM world"), "INVALID_ARGUMENT");
}

// Paged GET AREA in a transaction resumes AFTER a cursor at its snapshot: a
// chunk another session emptied in between is still returned as it was.
void TestPagedAreaInTransactionAfterEmptyingWrite() {
    Fixture f;
    (void)VersionOf(f.Run("SET BLOCK 0 0 IN world id = 1"));
    (void)VersionOf(f.Run("SET BLOCK 4 0 IN world id = 2"));
    const std::string kept = f.Run("GET CHUNK 1 0 FROM world");
    const std::string emptied_entry = "*3\r\n:1\r\n:0\r\n" + kept;
    ExpectReply(f.Run("BEGIN"), "+OK\r\n");
    const std::string first = f.Run("GET AREA 0 0 TO 2 0 FROM world LIMIT 1");
    assert(first.starts_with("%3\r\n$6\r\nchunks\r\n*1\r\n*3\r\n:0\r\n:0\r\n$"));
    assert(first.ends_with("$4\r\nmore\r\n#t\r\n$5\r\nafter\r\n*2\r\n:0\r\n:0\r\n"));
    chunkdb::SessionState writer;
    ExpectReply(f.engine->Execute(writer, "HELLO 3\r\n").substr(0, 5), "%15\r\n");
    assert(VersionOf(f.engine->Execute(writer, "DELETE BLOCK 4 0 FROM world\r\n")) > 0);
    ExpectReply(f.Run("GET AREA 0 0 TO 2 0 FROM world AFTER 0 0 LIMIT 2"),
        "%3\r\n$6\r\nchunks\r\n*1\r\n" + emptied_entry + "$4\r\nmore\r\n#f\r\n$5\r\nafter\r\n_\r\n");
    ExpectReply(f.Run("ROLLBACK"), "+OK\r\n");
    ExpectReply(f.Run("GET AREA 0 0 TO 2 0 FROM world AFTER 0 0 LIMIT 2"),
        "%3\r\n$6\r\nchunks\r\n*0\r\n$4\r\nmore\r\n#f\r\n$5\r\nafter\r\n_\r\n");
}

// After a restart, area reads take chunks from the files without loading
// them: the same form, version and values as a chunk read.
void TestAreaFromFiles() {
    chunkdb::test::ScopedTempDir dir("chunkdb-cql-area-files");
    chunkdb::CatalogConfig config;
    config.data_dir = dir.path();
    const chunkdb::EngineConfig engine_config{.require_auth = false, .server_version = "test"};
    {
        auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
        (void)catalog->Create("world", kWorldGeometry, chunkdb::TableOptions{}, World());
        CommandEngine engine(engine_config, catalog);
        chunkdb::SessionState session;
        (void)engine.Execute(session, "HELLO 3\r\n");
        (void)VersionOf(engine.Execute(session, "SET BLOCK 1 1 IN world id = 9, name = 'files', blob = x'0102'\r\n"));
        (void)VersionOf(engine.Execute(session, "SET BLOCK 2 1 IN world id = 8\r\n"));
    }
    auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
    CommandEngine engine(engine_config, catalog);
    chunkdb::SessionState session;
    (void)engine.Execute(session, "HELLO 3\r\n");
    const std::string area = engine.Execute(session, "GET AREA 0 0 TO 0 0 FROM world\r\n");
    const std::string chunk = engine.Execute(session, "GET CHUNK 0 0 FROM world\r\n");
    assert(area == "*1\r\n*3\r\n:0\r\n:0\r\n" + chunk);
    assert(Contains(chunk, "files"));
}

void TestTableStatements() {
    Fixture f;
    ExpectReply(
        f.Run("CREATE TABLE land (id u10 REQUIRED, light u4 DEFAULT 15, sign text(8) NULL, h f32 DEFAULT 1.5) "
              "CHUNK 4 x 4 LARGE 2 x 2 WITH var_max_chunk_bytes = 4096, durability_mode = 'fsync-wal'"),
        "+OK\r\n");
    ExpectReply(f.Run("SHOW TABLES"), "*3\r\n$4\r\nland\r\n$5\r\nplain\r\n$5\r\nworld\r\n");
    const std::string described = f.Run("DESCRIBE land");
    const std::string columns =
        "%10\r\n$5\r\ntable\r\n$4\r\nland\r\n$7\r\nversion\r\n:1\r\n$7\r\ncolumns\r\n*4\r\n"
        "%6\r\n$2\r\nid\r\n:1\r\n$4\r\nname\r\n$2\r\nid\r\n$4\r\ntype\r\n$3\r\nu10\r\n$4\r\nnull\r\n#f\r\n$8\r\nrequired\r\n#t\r\n$7\r\ndefault\r\n_\r\n"
        "%6\r\n$2\r\nid\r\n:2\r\n$4\r\nname\r\n$5\r\nlight\r\n$4\r\ntype\r\n$2\r\nu4\r\n$4\r\nnull\r\n#f\r\n$8\r\nrequired\r\n#f\r\n$7\r\ndefault\r\n:15\r\n"
        "%6\r\n$2\r\nid\r\n:3\r\n$4\r\nname\r\n$4\r\nsign\r\n$4\r\ntype\r\n$7\r\ntext(8)\r\n$4\r\nnull\r\n#t\r\n$8\r\nrequired\r\n#f\r\n$7\r\ndefault\r\n_\r\n"
        "%6\r\n$2\r\nid\r\n:4\r\n$4\r\nname\r\n$1\r\nh\r\n$4\r\ntype\r\n$3\r\nf32\r\n$4\r\nnull\r\n#f\r\n$8\r\nrequired\r\n#f\r\n$7\r\ndefault\r\n,1.5\r\n"
        "$5\r\nchunk\r\n*2\r\n:4\r\n:4\r\n$5\r\nlarge\r\n*2\r\n:2\r\n:2\r\n$7\r\noptions\r\n%8\r\n"
        "$15\r\ndurability_mode\r\n$9\r\nfsync-wal\r\n";
    if (described.rfind(columns, 0) != 0) {
        std::fprintf(stderr, "DESCRIBE: %s\n", described.c_str());
        assert(false);
    }
    assert(Contains(described, "$19\r\nvar_max_chunk_bytes\r\n:4096\r\n"));

    (void)VersionOf(f.Run("SET BLOCK 0 0 IN land id = 7, sign = 'hi'"));
    ExpectReply(f.Run("GET BLOCK 0 0 FROM land"), "*4\r\n:7\r\n:15\r\n$2\r\nhi\r\n,1.5\r\n");

    ExpectReply(f.Run("ALTER TABLE land ADD COLUMN depth i8 NULL"), "+OK\r\n");
    ExpectReply(f.Run("GET BLOCK 0 0 FROM land COLUMNS depth, id"), "*2\r\n_\r\n:7\r\n");
    ExpectError(f.Run("ALTER TABLE land ADD COLUMN must u8 REQUIRED"), "needs a DEFAULT");

    // Wider at once; narrower after checking every value, or with USING.
    ExpectReply(f.Run("ALTER TABLE land ALTER COLUMN light TYPE u8"), "+OK\r\n");
    ExpectError(f.Run("ALTER TABLE land ALTER COLUMN light TYPE u2"), "its DEFAULT does not fit u2");
    (void)VersionOf(f.Run("SET BLOCK 0 0 IN land depth = 100"));
    ExpectError(f.Run("ALTER TABLE land ALTER COLUMN depth TYPE i4"), "block (0, 0) holds 100");
    ExpectReply(f.Run("GET BLOCK 0 0 FROM land COLUMNS depth"), "*1\r\n:100\r\n");
    ExpectReply(f.Run("ALTER TABLE land ALTER COLUMN light TYPE u2 USING CLAMP"), "+OK\r\n");
    ExpectReply(f.Run("GET BLOCK 0 0 FROM land COLUMNS light"), "*1\r\n:3\r\n");
    ExpectReply(f.Run("ALTER TABLE land ALTER COLUMN id TYPE u9"), "+OK\r\n");
    ExpectError(f.Run("ALTER TABLE land ALTER COLUMN id TYPE text(4)"), "INVALID_ARGUMENT");

    ExpectReply(f.Run("ALTER TABLE land RENAME COLUMN sign TO label"), "+OK\r\n");
    ExpectReply(f.Run("GET BLOCK 0 0 FROM land COLUMNS label"), "*1\r\n$2\r\nhi\r\n");
    ExpectReply(f.Run("ALTER TABLE land DROP COLUMN label"), "+OK\r\n");
    ExpectError(f.Run("GET BLOCK 0 0 FROM land COLUMNS label"), "no column label");
    ExpectReply(f.Run("ALTER TABLE land SET checkpoint_updates = 64"), "+OK\r\n");
    assert(Contains(f.Run("DESCRIBE land"), "$18\r\ncheckpoint_updates\r\n:64\r\n"));
    assert(Contains(f.Run("DESCRIBE land"), "$7\r\nversion\r\n:7\r\n"));

    ExpectError(f.Run("CREATE TABLE land (a u8) CHUNK 4 x 4"),
                "TABLE_EXISTS table 'land' already exists; use another name, CREATE TABLE IF NOT EXISTS, or DROP TABLE land first");
    ExpectError(f.Run("GET BLOCK 0 0 0 FROM land"),
                "INVALID_ARGUMENT coordinate dimensions differ from the table: the table has 2 and the statement 3; give one coordinate per table dimension (DESCRIBE shows dims)");
    ExpectError(f.Run("CREATE TABLE t (a u8) CHUNK 4 x 4 WITH colour = 1"), "unknown table option 'colour'");
    ExpectError(f.Run("CREATE TABLE t (a u8) CHUNK 4 x 4 WITH checkpoint_updates = 1, checkpoint_updates = 2"), "given twice");
    ExpectError(f.Run("CREATE TABLE t (a u8) CHUNK 4 x 4 WITH checkpoint_updates = TRUE"), "takes a number or a quoted value");
    ExpectError(f.Run("CREATE TABLE t (a u8 DEFAULT NULL) CHUNK 4 x 4"), "cannot be NULL");
    ExpectError(f.Run("CREATE TABLE t (a u8 DEFAULT 300) CHUNK 4 x 4"), "INVALID_ARGUMENT");
    ExpectError(f.Run("CREATE TABLE t (a text(4)) CHUNK 4 x 4"), "INVALID_ARGUMENT");
    ExpectError(f.Run("ALTER TABLE nowhere DROP COLUMN a"), "NO_TABLE");
    ExpectError(f.Run("DESCRIBE nowhere"), "NO_TABLE");
    ExpectReply(f.Run("SHOW TABLES"), "*3\r\n$4\r\nland\r\n$5\r\nplain\r\n$5\r\nworld\r\n");

    ExpectReply(f.Run("FLUSH WAL"), "+OK\r\n");
    assert(f.Run("SHOW METRICS").rfind("$", 0) == 0);
    ExpectReply(f.Run("DROP TABLE land"), "+OK\r\n");
    ExpectError(f.Run("GET BLOCK 0 0 FROM land"), "NO_TABLE table 'land' does not exist");
    // A table of the same name later is another table.
    ExpectReply(f.Run("CREATE TABLE land (b bool) CHUNK 2 x 2"), "+OK\r\n");
    ExpectReply(f.Run("GET BLOCK 0 0 FROM land"), "_\r\n");
    // Frames are bounded by the table as it is now, not as this connection
    // last used it.
    auto plan = f.engine->PlanPayload(f.session, "SET CHUNK 0 0 IN land $1\r\n");
    const std::size_t small = plan.parameter_limits.at(0);
    ExpectReply(f.Run("DROP TABLE land"), "+OK\r\n");
    ExpectReply(f.Run("CREATE TABLE land (b bool) CHUNK 8 x 8"), "+OK\r\n");
    plan = f.engine->PlanPayload(f.session, "SET CHUNK 0 0 IN land $1\r\n");
    // Presence and payload of a bool table: 1 + 1 bytes for 2 x 2 blocks,
    // 8 + 8 for 8 x 8.
    assert(plan.parameter_limits.at(0) == small + 14U);
}

void TestSecondaryIndexDDL() {
    Fixture f;
    ExpectError(f.Run("CREATE INDEX by_id ON world (id)"), "feature_disabled");
    const auto manifest_path = f.dir.path() / "tables" / "world";
    assert((chunkdb::ReadDataDirManifest(f.dir.path())->features.incompat & chunkdb::kFeatureSecondaryIndexes) == 0U);
    ExpectReply(f.Run("ENABLE FEATURE 'secondary_indexes'"), "+OK\r\n");
    assert((chunkdb::ReadDataDirManifest(f.dir.path())->features.incompat & chunkdb::kFeatureSecondaryIndexes) != 0U);
    assert((chunkdb::ReadStoreManifest(manifest_path)->features.incompat & chunkdb::kFeatureSecondaryIndexes) == 0U);
    ExpectError(f.Run("CREATE INDEX by_name ON world (name)"), "require PREFIX");
    for (const auto* length : {"-1", "0", "257"})
        ExpectError(f.Run(std::string("CREATE INDEX by_name ON world (name PREFIX ") + length + ")"),
            "SYNTAX a prefix length must be between 1 and 256 bytes");
    ExpectError(f.Run("CREATE INDEX by_id ON world (id PREFIX 1)"), "PREFIX applies only to text and bytes");
    ExpectError(f.Run("CREATE INDEX bad ON world (missing)"), "unknown block column");
    ExpectReply(f.Run("CREATE INDEX by_id ON world (id)"), "+OK\r\n");
    const auto describe = f.Run("DESCRIBE world");
    assert(Contains(describe, "$7\r\nindexes\r\n*1\r\n%4\r\n"));
    assert(Contains(describe, "$6\r\ncolumn\r\n$2\r\nid\r\n"));
    ExpectError(f.Run("CREATE INDEX by_id ON world (id)"), "index_exists");
    ExpectReply(f.Run("CREATE INDEX IF NOT EXISTS by_id ON world (name)"), "+OK\r\n");
    ExpectError(f.Run("ALTER TABLE world RENAME COLUMN id TO renamed"), "drop index 'by_id'");
    ExpectError(f.Run("ALTER TABLE world DROP COLUMN id"), "drop index 'by_id'");
    ExpectError(f.Run("ALTER TABLE world ALTER COLUMN id TYPE u16"), "drop index 'by_id'");
    ExpectReply(f.Run("ALTER TABLE world ADD COLUMN extra u8 NULL"), "+OK\r\n");
    assert(Contains(f.Run("DESCRIBE world"), "$5\r\nby_id\r\n"));
    ExpectReply(f.Run("DROP INDEX by_id ON world"), "+OK\r\n");
    assert(!Contains(f.Run("DESCRIBE world"), "$7\r\nindexes\r\n"));
    assert((chunkdb::ReadStoreManifest(manifest_path)->features.incompat & chunkdb::kFeatureSecondaryIndexes) == 0U);
    assert((chunkdb::ReadDataDirManifest(f.dir.path())->features.incompat & chunkdb::kFeatureSecondaryIndexes) != 0U);
    assert(!std::filesystem::exists(f.dir.path() / "tables" / "world" / "indexes" / "1"));
    ExpectReply(f.Run("DROP INDEX IF EXISTS by_id ON world"), "+OK\r\n");
    ExpectError(f.Run("DROP INDEX by_id ON world"), "index_not_found");
    ExpectReply(f.Run("ALTER TABLE world RENAME COLUMN id TO renamed"), "+OK\r\n");
}

void TestCancelSecondaryIndexBuild() {
    Fixture f;
    ExpectReply(f.Run("ENABLE FEATURE 'secondary_indexes'"), "+OK\r\n");
    assert(VersionOf(f.Run("SET BLOCK 0 0 IN world id = 7")) != 0U);
    chunkdb::StatementControl control(chunkdb::StatementControl::Clock::time_point{}, 0U);
    assert(control.Start());
    bool stopped = false;
    chunkdb::SetDirectorySyncObserverForTests([&](const std::filesystem::path& directory) {
        if (stopped || directory.parent_path().filename() != "indexes") return;
        const auto progress = control.progress();
        // Creating the directory may sync it before the first chunk is read.
        if (!progress || progress->chunks_done != 1U) return;
        assert(progress->chunks_total == 1U);
        stopped = control.RequestStop(chunkdb::StatementStopReason::kCancelled);
    });
    {
        const chunkdb::ScopedStatementControl statement(&control);
        ExpectError(f.Run("CREATE INDEX by_id ON world (id)"), "CANCELLED");
    }
    chunkdb::SetDirectorySyncObserverForTests({});
    assert(stopped && f.catalog->Require("world")->Info().indexes.empty());
    assert(!std::filesystem::exists(f.dir.path() / "tables" / "world" / "indexes" / "1"));
    ExpectReply(f.Run("CREATE INDEX by_id ON world (id)"), "+OK\r\n");
}

// A column type is checked before its DEFAULT is read or encoded, in CREATE
// TABLE, ADD COLUMN (also within MIGRATE) and ALTER COLUMN TYPE.
void TestColumnTypeBeforeDefault() {
    Fixture f;
    const std::string u = "INVALID_ARGUMENT column a: uN takes N from 1 to 64";
    ExpectError(f.Run("CREATE TABLE t (a u0 DEFAULT 1) CHUNK 4 x 4"), u);
    ExpectError(f.Run("CREATE TABLE t (a u65 DEFAULT 1) CHUNK 4 x 4"), u);
    ExpectError(f.Run("CREATE TABLE t (a u4294967295 DEFAULT 1) CHUNK 4 x 4"), u);
    ExpectError(f.Run("CREATE TABLE t (a i65 DEFAULT -1) CHUNK 4 x 4"), "INVALID_ARGUMENT column a: iN takes N from 2 to 64");
    // Without the check first, the default would take 512 MiB.
    ExpectError(f.Run("CREATE TABLE t (a bits(4294967288) DEFAULT b'1') CHUNK 4 x 4"),
                "INVALID_ARGUMENT column a: bits(N) takes N from 1 to 65535");
    ExpectError(f.Run("MIGRATE 'wide' CREATE TABLE t (a u0 DEFAULT 1) CHUNK 4 x 4"), u);
    ExpectError(f.Run("ALTER TABLE world ADD COLUMN a u0 DEFAULT 1"), u);
    ExpectError(f.Run("MIGRATE 'wide' ALTER TABLE world ADD COLUMN a u0 DEFAULT 1"), u);
    ExpectReply(f.Run("ALTER TABLE world ADD COLUMN a u4 DEFAULT 15"), "+OK\r\n");
    ExpectError(f.Run("ALTER TABLE world ALTER COLUMN a TYPE u0 USING CLAMP"), u);
    ExpectError(f.Run("ALTER TABLE world ALTER COLUMN a TYPE u200"), u);
    ExpectError(f.Run("MIGRATE 'wide' ALTER TABLE world ALTER COLUMN a TYPE u0 USING CLAMP"), u);
    ExpectReply(f.Run("SHOW TABLES"), "*2\r\n$5\r\nplain\r\n$5\r\nworld\r\n");
    // The column count is bounded before the columns are built.
    std::string columns = "c0 u1";
    for (int i = 1; i <= 1024; ++i) columns += ", c" + std::to_string(i) + " u1 DEFAULT 1";
    ExpectError(f.Run("CREATE TABLE t (" + columns + ") CHUNK 4 x 4"), "INVALID_ARGUMENT a table has at most 1024 columns");
}

void TestConditionalObjects() {
    Fixture f;
    ExpectReply(f.Run("CREATE TABLE IF NOT EXISTS repeatable (a u8) CHUNK 4 x 4"), "+OK\r\n");
    auto original = f.catalog->Find("repeatable");
    assert(VersionOf(f.Run("SET BLOCK 0 0 IN repeatable a = 7")) > 0U);
    const auto before = f.Run("DESCRIBE repeatable");
    // Existing definitions are neither compared nor semantically evaluated.
    ExpectReply(f.Run("CREATE TABLE IF NOT EXISTS repeatable (b i8 DEFAULT 1000) CHUNK 8 x 8 WITH unknown = 1"), "+OK\r\n");
    assert(f.catalog->Find("repeatable") == original);
    ExpectReply(f.Run("DESCRIBE repeatable"), before);
    ExpectReply(f.Run("GET BLOCK 0 0 FROM repeatable"), "*1\r\n:7\r\n");
    ExpectReply(f.Run("ALTER TABLE repeatable ADD COLUMN IF NOT EXISTS a i8 DEFAULT 1000"), "+OK\r\n");
    ExpectReply(f.Run("ALTER TABLE repeatable DROP COLUMN IF EXISTS missing"), "+OK\r\n");
    ExpectReply(f.Run("DESCRIBE repeatable"), before);
    ExpectReply(f.Run("ALTER TABLE repeatable ADD COLUMN IF NOT EXISTS b i8 DEFAULT 0"), "+OK\r\n");
    const auto added = f.Run("DESCRIBE repeatable");
    assert(added != before);
    ExpectReply(f.Run("ALTER TABLE repeatable ADD COLUMN IF NOT EXISTS b u16"), "+OK\r\n");
    ExpectReply(f.Run("DESCRIBE repeatable"), added);
    ExpectReply(f.Run("ALTER TABLE repeatable DROP COLUMN IF EXISTS b"), "+OK\r\n");
    const auto dropped = f.Run("DESCRIBE repeatable");
    ExpectReply(f.Run("ALTER TABLE repeatable DROP COLUMN IF EXISTS b"), "+OK\r\n");
    ExpectReply(f.Run("DESCRIBE repeatable"), dropped);
    ExpectError(f.Run("ALTER TABLE absent DROP COLUMN IF EXISTS b"), "NO_TABLE");
    ExpectError(f.Run("ALTER TABLE repeatable ADD COLUMN b i8 DEFAULT 1000"), "INVALID_ARGUMENT");
    ExpectReply(f.Run("DROP TABLE IF EXISTS repeatable"), "+OK\r\n");
    ExpectReply(f.Run("DROP TABLE IF EXISTS repeatable"), "+OK\r\n");
    assert(!f.catalog->Find("repeatable"));
    ExpectError(f.Run("DROP TABLE repeatable"), "NO_TABLE");
}

void TestConcurrentConditionalCreate() {
    Fixture f;
    std::barrier start(3);
    const auto create = [&] {
        chunkdb::SessionState session;
        (void)f.engine->Execute(session, "HELLO 3\r\n");
        start.arrive_and_wait();
        return f.engine->Execute(session, "CREATE TABLE IF NOT EXISTS concurrent (a u8) CHUNK 4 x 4\r\n");
    };
    auto first = std::async(std::launch::async, create);
    auto second = std::async(std::launch::async, create);
    start.arrive_and_wait();
    ExpectReply(first.get(), "+OK\r\n");
    ExpectReply(second.get(), "+OK\r\n");
    assert(f.catalog->Find("concurrent"));
    const auto tables = f.catalog->List();
    assert(std::count_if(tables.begin(), tables.end(), [](const auto& t) { return t.name == "concurrent"; }) == 1);
}

// The chunk coordinates of a SCAN CHUNKS reply, and whether more follow.
std::pair<std::vector<std::pair<std::int64_t, std::int64_t>>, bool> ScanOf(const std::string& reply) {
    const std::string head = "%5\r\n$6\r\nchunks\r\n*";
    assert(reply.rfind(head, 0) == 0);
    std::size_t at = head.size();
    const auto line = [&reply, &at] {
        const std::size_t end = reply.find("\r\n", at);
        std::string text = reply.substr(at, end - at);
        at = end + 2;
        return text;
    };
    const std::size_t count = std::stoull(line());
    std::vector<std::pair<std::int64_t, std::int64_t>> chunks;
    for (std::size_t i = 0; i < count; ++i) {
        assert(line() == "*3");
        const std::int64_t x = std::stoll(line().substr(1));
        chunks.emplace_back(x, std::stoll(line().substr(1)));
        const auto version = line();
        assert(!version.empty() && (version.front() == ':' || version.front() == '('));
    }
    assert(line() == "$4" && line() == "more");
    const std::string more = line();
    assert(more == "#t" || more == "#f");
    assert(line() == "$5" && line() == "epoch" && line() == "$32" && line().size() == 32U);
    assert(line() == "$8" && line() == "position");
    const auto position = line();
    assert(!position.empty() && (position.front() == ':' || position.front() == '('));
    assert(line() == "$23" && line() == "retained_deletion_floor" && line() == ":0");
    assert(at == reply.size());
    return {chunks, more == "#t"};
}

void TestScanChunks() {
    Fixture f;
    const auto [none, none_more] = ScanOf(f.Run("SCAN CHUNKS FROM world"));
    assert(none.empty() && !none_more);
    for (const auto& [x, y] : std::vector<std::pair<int, int>>{{0, 0}, {5, 0}, {-1, 9}}) {
        (void)VersionOf(f.Run("SET BLOCK " + std::to_string(x) + " " + std::to_string(y) + " IN world id = 1"));
    }
    // Chunks (0, 0), (1, 0) and (-1, 2); pages continue AFTER the last chunk
    // of the previous one and together list each chunk once.
    const auto [all, all_more] = ScanOf(f.Run("SCAN CHUNKS FROM world"));
    assert(all.size() == 3 && !all_more);
    auto sorted = all;
    std::sort(sorted.begin(), sorted.end());
    assert((sorted == std::vector<std::pair<std::int64_t, std::int64_t>>{{-1, 2}, {0, 0}, {1, 0}}));
    const auto [first, first_more] = ScanOf(f.Run("SCAN CHUNKS FROM world LIMIT 2"));
    assert(first.size() == 2 && first_more);
    assert(first[0] == all[0] && first[1] == all[1]);
    const auto [rest, rest_more] = ScanOf(f.Run(
        "SCAN CHUNKS FROM world AFTER " + std::to_string(first[1].first) + " " + std::to_string(first[1].second) +
        " LIMIT 2"));
    assert(rest.size() == 1 && rest[0] == all[2] && !rest_more);
    ExpectError(f.Run("SCAN CHUNKS FROM world LIMIT 0"), "LIMIT must be between 1 and 1024");
    ExpectError(f.Run("SCAN CHUNKS FROM world LIMIT 1025"), "LIMIT must be between 1 and 1024");
    // An AREA or AREA AROUND keeps only the chunks inside it.
    const auto [box, box_more] = ScanOf(f.Run("SCAN CHUNKS FROM world AREA 0 0 TO 1 1"));
    assert((box == std::vector<std::pair<std::int64_t, std::int64_t>>{{0, 0}, {1, 0}}) && !box_more);
    const auto [ball, ball_more] = ScanOf(f.Run("SCAN CHUNKS FROM world AREA AROUND -1 1 RADIUS 1"));
    assert((ball == std::vector<std::pair<std::int64_t, std::int64_t>>{{-1, 2}}) && !ball_more);
    const auto [paged, paged_more] = ScanOf(f.Run("SCAN CHUNKS FROM world AREA 0 0 TO 1 1 LIMIT 1 AFTER -1 1"));
    assert((paged == std::vector<std::pair<std::int64_t, std::int64_t>>{{0, 0}}) && paged_more);
    ExpectError(f.Run("SCAN CHUNKS FROM world AREA 0 0 0 TO 1 1 1"), "coordinate dimensions differ");
    // Reversed corners are refused as GET AREA refuses them.
    for (const auto* statement : {"SCAN CHUNKS FROM world AREA 1 0 TO 0 0", "GET AREA 1 0 TO 0 0 FROM world"})
        ExpectError(f.Run(statement), "INVALID_ARGUMENT reason=invalid_argument chunk range corners are reversed");
    ExpectError(f.Run("SCAN CHUNKS FROM nowhere"), "NO_TABLE");
}

// A server that opened its data directory read-only refuses WATCH, so a slot
// without an owner stays without one there.
void TestReadOnlySlotWithoutOwner() {
    chunkdb::test::ScopedTempDir dir("chunkdb-cql-read-only-slot");
    chunkdb::CatalogConfig config;
    config.data_dir = dir.path();
    {
        chunkdb::TableCatalog catalog(config);
        (void)catalog.Create("world", kWorldGeometry, chunkdb::TableOptions{}, World());
        (void)catalog.Find("world")->CreateFeedSlot("legacy");
    }
    const auto users = chunkdb::test::MakeUsers(dir.path(), "admin", "secret");
    users->Create("reader", chunkdb::scram::MakeVerifier("pw", chunkdb::crypto::RandomBytes(16), chunkdb::scram::kMinIterations), false);
    users->Grant("reader", "world", chunkdb::Right::kRead);
    const auto slots_file = dir.path() / "tables" / "world" / "chunkdb.slots";
    const auto before = chunkdb::LoadFile(slots_file);
    config.access_mode = chunkdb::AccessMode::kReadOnly;
    auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
    CommandEngine engine(chunkdb::EngineConfig{.require_auth = true, .users = users}, catalog);
    chunkdb::SessionState session;
    assert(chunkdb::test::LoginOnEngine(engine, session, "reader", "pw").front() == '%');
    ExpectError(engine.Execute(session, "WATCH world SLOT 'legacy'\r\n"), "INVALID_ARGUMENT");
    assert(Contains(engine.Execute(session, "SHOW SLOTS ON world\r\n"), "$5\r\nowner\r\n_\r\n"));
    assert(chunkdb::LoadFile(slots_file) == before);
}

// The integer a map reply holds under `key`.
std::uint64_t MapInteger(const std::string& reply, const std::string& key) {
    const std::string marker = "$" + std::to_string(key.size()) + "\r\n" + key + "\r\n:";
    const auto at = reply.find(marker);
    assert(at != std::string::npos);
    return std::stoull(reply.substr(at + marker.size()));
}

void TestTableStats() {
    Fixture f(chunkdb::kDefaultSlotSyncInterval, std::chrono::milliseconds(0));
    chunkdb::TableStatsTestAccess::Stop(*f.catalog);
    const auto empty = f.Run("SHOW TABLE STATS plain");
    assert(empty.starts_with("%22\r\n") && MapInteger(empty, "chunks") == 0U && MapInteger(empty, "loaded_chunks") == 0U);
    assert(MapInteger(empty, "present_blocks") == 0U);
    assert(MapInteger(empty, "slots") == 0U && MapInteger(empty, "watches") == 0U);
    assert(MapInteger(empty, "files") >= 1U && MapInteger(empty, "disk_bytes") > 0U); // Its manifest at least.
    // No image, WAL, cached chunk, feed or transaction yet; the coordinate
    // index inventory exists from creation.
    assert(MapInteger(empty, "image_bytes") == 0U && MapInteger(empty, "wal_bytes") == 0U);
    assert(MapInteger(empty, "archive_bytes") == 0U);
    assert(Contains(empty, "$17\r\nwal_archive_bytes\r\n_\r\n$17\r\nwal_archive_state\r\n$8\r\ndisabled\r\n"));
    assert(MapInteger(empty, "index_bytes") > 0U && MapInteger(empty, "cache_bytes") == 0U);
    assert(MapInteger(empty, "feed_bytes") == 0U && MapInteger(empty, "history_bytes") == 0U);
    assert(MapInteger(empty, "open_transactions") == 0U);
    (void)VersionOf(f.Run("SET BLOCK 0 0 IN plain bits = b'000000000000'"));
    (void)VersionOf(f.Run("SET BLOCK 5 5 IN plain bits = b'000000000001'"));
    ExpectReply(f.Run("CREATE SLOT 'consumer' ON plain"), "+OK\r\n");
    auto subscription = f.catalog->Find("plain")->SubscribeFeed();
    const auto written = f.Run("SHOW TABLE STATS plain");
    assert(MapInteger(written, "chunks") == 2U && MapInteger(written, "loaded_chunks") == 2U);
    assert(MapInteger(written, "present_blocks") == 2U);
    assert(MapInteger(written, "slots") == 1U && MapInteger(written, "watches") == 1U);
    assert(MapInteger(written, "files") > MapInteger(empty, "files") && MapInteger(written, "disk_bytes") > MapInteger(empty, "disk_bytes"));
    assert(MapInteger(written, "cache_bytes") > 0U);
    assert(MapInteger(f.Run("SHOW TABLE STATS world"), "cache_bytes") == 0U);
    // The live feed holds a change once its reader has it.
    (void)VersionOf(f.Run("SET BLOCK 1 1 IN plain bits = b'000000000001'"));
    assert(subscription->Next(std::chrono::seconds(10)) != nullptr);
    const auto live_feed = f.Run("SHOW TABLE STATS plain");
    assert(MapInteger(live_feed, "present_blocks") == 3U);
    const auto live_bytes = MapInteger(live_feed, "feed_bytes");
    assert(live_bytes > 0U);
    assert(Contains(f.Run("SHOW METRICS"), "\nchunkdb_table_feed_bytes{table=\"plain\"} " + std::to_string(live_bytes) + "\n"));
    subscription.reset();
    assert(MapInteger(f.Run("SHOW TABLE STATS plain"), "watches") == 0U);
    ExpectReply(f.Run("DROP SLOT 'consumer' ON plain"), "+OK\r\n");
    assert(MapInteger(f.Run("SHOW TABLE STATS plain"), "feed_bytes") == 0U);
    assert(Contains(f.Run("SHOW METRICS"), "\nchunkdb_table_feed_bytes{table=\"plain\"} 0\n"));
    // The first data statement captures both snapshots, even though the
    // transaction accesses only world. A write to plain retains the old state.
    chunkdb::SessionState reader;
    ExpectReply(f.engine->Execute(reader, "HELLO 3\r\n").substr(0, 5), "%15\r\n");
    ExpectReply(f.engine->Execute(reader, "BEGIN\r\n"), "+OK\r\n");
    assert(MapInteger(f.Run("SHOW TABLE STATS plain"), "open_transactions") == 0U);
    ExpectReply(f.engine->Execute(reader, "GET BLOCK 0 0 FROM world\r\n"), "_\r\n");
    assert(MapInteger(f.Run("SHOW TABLE STATS plain"), "open_transactions") == 1U);
    assert(MapInteger(f.Run("SHOW TABLE STATS world"), "open_transactions") == 1U);
    (void)VersionOf(f.Run("SET BLOCK 0 0 IN plain bits = b'000000000011'"));
    const auto retained = f.Run("SHOW TABLE STATS plain");
    assert(MapInteger(retained, "present_blocks") == 3U);
    assert(MapInteger(retained, "history_bytes") > 0U);
    chunkdb::TableStatsTestAccess::Sample(*f.catalog);
    const auto metrics = f.Run("SHOW METRICS");
    for (const std::string field : {"present_blocks", "image_bytes", "wal_bytes", "index_bytes", "archive_bytes", "cache_bytes", "feed_bytes", "open_transactions"})
        assert(Contains(metrics, "\nchunkdb_table_" + field + "{table=\"plain\"} " + std::to_string(MapInteger(retained, field)) + "\n"));
    assert(Contains(metrics, "\nchunkdb_txn_history_bytes{table=\"plain\"} " + std::to_string(MapInteger(retained, "history_bytes")) + "\n"));
    assert(!Contains(metrics, "chunkdb_table_wal_archive_bytes{table="));
    ExpectReply(f.engine->Execute(reader, "ROLLBACK\r\n"), "+OK\r\n");
    const auto rolled_back = f.Run("SHOW TABLE STATS plain");
    assert(MapInteger(rolled_back, "open_transactions") == 0U && MapInteger(rolled_back, "history_bytes") == 0U);
    (void)VersionOf(f.Run("DELETE BLOCK 0 0 FROM plain"));
    assert(MapInteger(f.Run("SHOW TABLE STATS plain"), "present_blocks") == 2U);
    assert(MapInteger(f.Run("SHOW TABLE STATS world"), "chunks") == 0U);
    ExpectError(f.Run("SHOW TABLE STATS absent"), "NO_TABLE");
    // The listing stops when its statement is stopped.
    struct StopHook final : chunkdb::CommandEngineTestHook {
        chunkdb::StatementControl* control = nullptr;
        void Run(Point point, std::string_view) override {
            if (point == Point::kBeforeTableStatsListing) assert(control->RequestStop(chunkdb::StatementStopReason::kCancelled));
        }
    } stop;
    {
        chunkdb::StatementControl control(chunkdb::StatementControl::Clock::now(), 0U);
        assert(control.Start());
        stop.control = &control;
        chunkdb::ScopedStatementControl context(&control);
        f.engine->SetHookForTests(&stop);
        ExpectError(f.Run("SHOW TABLE STATS plain"), "CANCELLED");
        f.engine->SetHookForTests(nullptr);
    }
    // The directory is listed after the lease ends, so DROP, which waits for
    // every lease, completes before the listing, which then finds no table.
    struct DropHook final : chunkdb::CommandEngineTestHook {
        std::shared_ptr<chunkdb::TableCatalog> catalog;
        bool dropped = false;
        void Run(Point point, std::string_view table) override {
            if (point != Point::kBeforeTableStatsListing || table != "plain") return;
            auto drop = std::async(std::launch::async, [&] { catalog->Drop("plain"); });
            // Under a lease DROP would wait for this statement forever.
            assert(drop.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
            drop.get();
            dropped = true;
        }
    } hook;
    hook.catalog = f.catalog;
    f.engine->SetHookForTests(&hook);
    ExpectError(f.Run("SHOW TABLE STATS plain"), "NO_TABLE");
    assert(hook.dropped);
    f.engine->SetHookForTests(nullptr);
}

void TestTableStatsFileBytes() {
    namespace fs = std::filesystem;
    Fixture f(std::chrono::hours(1));
    chunkdb::TableStatsTestAccess::Stop(*f.catalog);
    const auto table = f.catalog->Require("plain");
    const auto root = f.dir.path() / "tables" / "plain";
    const auto geometry = table->geometry();
    // Make a retained deletion in a different shard from the live count.
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        store.SetBlockBits(0, 8, "000000000001");
        (void)store.UnsetBlock(0, 8);
        store.CheckpointForTests(0, 2);
    }
    (void)VersionOf(f.Run("SET BLOCK 0 0 IN plain bits = b'000000000001'"));
    table->Acquire()->store().WalBarrier();
    const auto first_write = f.Run("SHOW TABLE STATS plain");
    assert(MapInteger(first_write, "image_bytes") == 0U && MapInteger(first_write, "wal_bytes") > 0U);
    ExpectReply(f.Run("CREATE SLOT 'consumer' ON plain"), "+OK\r\n");
    const auto baseline = f.Run("SHOW TABLE STATS plain");
    assert(MapInteger(baseline, "image_bytes") > 0U && MapInteger(baseline, "wal_bytes") == 0U);
    assert(MapInteger(baseline, "index_bytes") > MapInteger(first_write, "index_bytes"));
    const auto archived = VersionOf(f.Run("SET BLOCK 0 0 IN plain bits = b'000000000011'"));
    (void)VersionOf(f.Run("SET BLOCK 4 0 IN plain bits = b'000000000001'"));
    table->Acquire()->store().WalBarrier();
    const auto uncheckpointed = f.Run("SHOW TABLE STATS plain");
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        store.CheckpointForTests(0, 0);
        store.WalBarrier();
    }
    const auto archive = root / chunkdb::kFeedArchiveDirName;
    const auto revision = std::to_string(archived);
    const auto base = "C_0_0." + revision;
    const auto live_image = chunkdb::ChunkDataPath(root, geometry, {0, 0});
    const auto live_wal = chunkdb::ChunkWalPath(root, geometry, {1, 0});
    const auto images = fs::file_size(live_image);
    const auto wals = fs::file_size(live_wal);
    const auto archives = fs::file_size(archive / (base + "-" + revision + ".wal")) +
        fs::file_size(archive / (base + ".chk")) + fs::file_size(archive / (base + ".base"));
    const auto live_count = chunkdb::ChunkCountPath(root, geometry, {0, 0});
    assert(fs::is_regular_file(live_count));
    const auto indexes = fs::file_size(root / "chunkdb.index") + fs::file_size(root / "L_0_1" / "chunkdb.index") +
        fs::file_size(live_count);
    const auto check_buckets = [&](const std::string& stats, std::uint64_t expected_indexes) {
        assert(MapInteger(stats, "image_bytes") == images);
        assert(MapInteger(stats, "wal_bytes") == wals);
        assert(MapInteger(stats, "archive_bytes") == archives);
        assert(Contains(stats, "$17\r\nwal_archive_bytes\r\n_\r\n"));
        assert(MapInteger(stats, "index_bytes") == expected_indexes);
        assert(MapInteger(stats, "disk_bytes") >= images + wals + archives + expected_indexes);
    };
    const auto before = f.Run("SHOW TABLE STATS plain");
    check_buckets(before, indexes);
    assert(wals < MapInteger(uncheckpointed, "wal_bytes"));

    // A valid chunk name under the wrong shard, a noncanonical shard,
    // a non-coordinate stem, and an unrelated index directory are plain files.
    const std::array unrelated{
        root / "L_0_0" / "C_2_0.wal",
        root / "L_misc" / "C_0_0.chk",
        root / "L_0_0" / u8"notes-\u00e9.chk",
        root / "indexes" / "other.index",
        root / "indexes" / "scratch" / "manifest",
        root / "indexes" / "2" / "manifest",
        root / "indexes" / "2" / "run-1.tmp",
        root / "indexes" / "2" / "run-01",
    };
    const auto write_file = [](const auto& path) {
        fs::create_directories(path.parent_path());
        std::ofstream output(path, std::ios::binary);
        output.put('x');
        output.close();
        assert(output);
    };
    for (const auto& path : unrelated) write_file(path);
    const auto after = f.Run("SHOW TABLE STATS plain");
    check_buckets(after, indexes);
    assert(MapInteger(after, "files") == MapInteger(before, "files") + unrelated.size());
    assert(MapInteger(after, "disk_bytes") == MapInteger(before, "disk_bytes") + unrelated.size());

    (void)VersionOf(f.Run("DELETE BLOCK 0 0 FROM plain"));
    table->Acquire()->store().CheckpointForTests(0, 0);
    const auto collected = f.Run("SHOW TABLE STATS plain");
    assert(MapInteger(collected, "image_bytes") == 0U && MapInteger(collected, "wal_bytes") == wals);
    assert(MapInteger(collected, "tombstones") == 2U && !fs::exists(live_count));
    (void)VersionOf(f.Run("SET BLOCK 0 0 IN plain bits = b'000000000001'"));
    assert(MapInteger(f.Run("SHOW TABLE STATS plain"), "tombstones") == 1U);

    // Index DDL reopens the store and validates chunk artifact paths.
    for (const auto& path : unrelated) {
        if (path.extension() == ".wal" || path.extension() == ".chk") assert(fs::remove(path));
    }
    assert(fs::remove(root / "L_misc"));
    ExpectReply(f.Run("ENABLE FEATURE 'secondary_indexes'"), "+OK\r\n");
    {
        const auto lease = f.catalog->Require("plain")->Acquire();
        assert(lease);
        lease->store().CheckpointForTests(0, 0);
        lease->store().CheckpointForTests(1, 0);
    }
    const auto check_index_bytes = [&](std::uint64_t expected) {
        assert(MapInteger(f.Run("SHOW TABLE STATS plain"), "index_bytes") == expected);
        chunkdb::TableStatsTestAccess::Sample(*f.catalog);
        assert(Contains(f.Run("SHOW METRICS"), "\nchunkdb_table_index_bytes{table=\"plain\"} " +
            std::to_string(expected) + "\n"));
    };
    const auto coordinate_bytes = MapInteger(f.Run("SHOW TABLE STATS plain"), "index_bytes");
    ExpectReply(f.Run("CREATE INDEX by_bits ON plain (bits)"), "+OK\r\n");
    const auto owned = root / "indexes" / "1";
    assert(fs::is_regular_file(owned / chunkdb::kIndexOwnerFile));
    const auto persisted = chunkdb::ParseIndexManifest(chunkdb::LoadFile(owned / "manifest"));
    assert(!persisted.runs.empty());
    std::uint64_t secondary = 0U;
    for (const auto& entry : fs::directory_iterator(owned)) secondary += entry.file_size();
    check_index_bytes(coordinate_bytes + secondary);
    for (const auto* directory : {"2", "scratch"}) {
        for (const auto& entry : fs::directory_iterator(owned))
            fs::copy_file(entry.path(), root / "indexes" / directory / entry.path().filename(), fs::copy_options::overwrite_existing);
    }
    check_index_bytes(coordinate_bytes + secondary);
    ExpectReply(f.Run("DROP INDEX by_bits ON plain"), "+OK\r\n");
    assert(!fs::exists(owned));
    check_index_bytes(coordinate_bytes);
}

void TestReadOnlyMetricsDuringCoordinateRefresh() {
    Fixture writer;
    (void)VersionOf(writer.Run("SET BLOCK 0 0 IN plain bits = b'000000000001'"));
    writer.catalog->Require("plain")->Acquire()->store().WalBarrier();
    chunkdb::CatalogConfig config;
    config.data_dir = writer.dir.path();
    config.access_mode = chunkdb::AccessMode::kReadOnly;
    auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
    chunkdb::TableStatsTestAccess::Stop(*catalog);
    CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
    constexpr auto gauge = "\nchunkdb_table_present_blocks{table=\"plain\"} ";
    assert(!Contains(engine.RenderMetrics(), gauge));

    struct Pause final : chunkdb::CoordinateArtifactTestHook {
        std::promise<void> entered{};
        std::promise<void> resume{};
        std::future<void> release = resume.get_future();
        bool paused = false;
        void BeforeStatus(const std::filesystem::path&) override {
            if (paused) return;
            paused = true;
            entered.set_value();
            release.wait();
        }
    } pause;
    auto entered = pause.entered.get_future();
    const auto execute = [&](const auto* statement) {
        chunkdb::SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
        return engine.Execute(session, statement);
    };
    chunkdb::SetCoordinateArtifactTestHook(&pause);
    auto sample = std::async(std::launch::async, [&] { chunkdb::TableStatsTestAccess::Sample(*catalog); });
    assert(entered.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
    auto read = std::async(std::launch::async, execute, "GET BLOCK 0 0 FROM plain\r\n");
    auto scrape = std::async(std::launch::async, [&] { return engine.RenderMetrics(); });
    const auto read_ready = read.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    const auto scrape_ready = scrape.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    pause.resume.set_value();
    sample.get();
    chunkdb::SetCoordinateArtifactTestHook(nullptr);
    assert(read_ready && read.get().starts_with("*1\r\n$2\r\n"));
    assert(scrape_ready && !Contains(scrape.get(), gauge));
    assert(Contains(engine.RenderMetrics(), std::string(gauge) + "1\n"));
    (void)VersionOf(writer.Run("SET BLOCK 1 0 IN plain bits = b'000000000001'"));
    writer.catalog->Require("plain")->Acquire()->store().WalBarrier();
    assert(Contains(engine.RenderMetrics(), std::string(gauge) + "1\n"));
    chunkdb::TableStatsTestAccess::Sample(*catalog);
    assert(Contains(engine.RenderMetrics(), std::string(gauge) + "2\n"));
}

void TestMetricsFileSamplingAcrossSwap() {
    Fixture f;
    chunkdb::TableStatsTestAccess::Stop(*f.catalog);
    chunkdb::TableStatsTestAccess::Sample(*f.catalog);
    const auto table = f.catalog->Require("plain");
    constexpr auto metric = "\nchunkdb_table_image_bytes{table=\"plain\"} ";
    const auto expect_image = [&](std::uint64_t size) {
        assert(Contains(f.engine->RenderMetrics(), std::string(metric) + std::to_string(size) + "\n"));
    };
    expect_image(0U);
    (void)VersionOf(f.Run("SET BLOCK 0 0 IN plain bits = b'000000000001'"));
    table->Acquire()->store().CheckpointForTests(0, 0);
    const auto image = MapInteger(f.Run("SHOW TABLE STATS plain"), "image_bytes");
    assert(image > 0U);
    const auto root = f.dir.path() / "tables" / "plain";
    for (std::size_t i = 0U; i < 256U; ++i) {
        std::ofstream file(root / ("note-" + std::to_string(i)));
        assert(file);
    }
    const auto during_batch = [&](const auto& operation) {
        std::promise<void> entered, resume;
        auto waiting = entered.get_future();
        auto release = resume.get_future();
        bool paused = false;
        auto sample = std::async(std::launch::async, [&] {
            chunkdb::TableStatsTestAccess::Sample(*f.catalog, [&] {
                if (paused) return;
                paused = true;
                entered.set_value();
                release.wait();
            });
        });
        assert(waiting.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
        operation();
        resume.set_value();
        sample.get();
    };
    during_batch([&] {
        // Scrapes use memory while a batch is parked and still expose live counters.
        expect_image(0U);
        assert(Contains(f.engine->RenderMetrics(), "\nchunkdb_table_present_blocks{table=\"plain\"} 1\n"));
    });
    expect_image(image);
    f.catalog->SwapTables("plain", "world");
    assert(!Contains(f.engine->RenderMetrics(), metric));
    chunkdb::TableStatsTestAccess::Sample(*f.catalog);
    expect_image(0U);

    struct SwapHook final : chunkdb::CommandEngineTestHook {
        chunkdb::TableCatalog* catalog = nullptr;
        void Run(Point point, std::string_view table_name) override {
            if (point == Point::kBeforeTableStatsListing && table_name == "plain") catalog->SwapTables("plain", "world");
        }
    } hook;
    hook.catalog = f.catalog.get();
    f.engine->SetHookForTests(&hook);
    ExpectError(f.Run("SHOW TABLE STATS plain"), "NO_TABLE");
    f.engine->SetHookForTests(nullptr);
    assert(MapInteger(f.Run("SHOW TABLE STATS plain"), "image_bytes") == image);
}

void TestTableStatsFileUsageOverflow() {
    std::uint64_t bytes = 1U;
    const auto max = std::numeric_limits<std::uint64_t>::max();
    chunkdb::AddFileUsage(bytes, max - 1U);
    assert(bytes == max);
    bool rejected = false;
    try { chunkdb::AddFileUsage(bytes, 1U); }
    catch (const std::out_of_range&) { rejected = true; }
    assert(rejected && bytes == max);
}

void TestTableStatsClearsUnreadableManifestSample() {
    Fixture f;
    chunkdb::TableStatsTestAccess::Stop(*f.catalog);
    chunkdb::TableStatsTestAccess::Sample(*f.catalog);
    constexpr auto gauge = "\nchunkdb_table_image_bytes{table=\"plain\"} ";
    assert(Contains(f.engine->RenderMetrics(), gauge));
    const auto path = chunkdb::StoreManifestPath(f.dir.path() / "tables" / "plain");
    const auto manifest = chunkdb::LoadFile(path);
    chunkdb::AtomicWrite(path, {1U}, true, true);
    ExpectError(f.Run("SHOW TABLE STATS plain"), "INTERNAL");
    chunkdb::TableStatsTestAccess::Sample(*f.catalog);
    const auto metrics = f.engine->RenderMetrics();
    assert(!Contains(metrics, gauge));
    assert(Contains(metrics, "\nchunkdb_table_present_blocks{table=\"plain\"} 0\n"));
    chunkdb::AtomicWrite(path, manifest, true, true);
    chunkdb::TableStatsTestAccess::Sample(*f.catalog);
    assert(Contains(f.engine->RenderMetrics(), gauge));
}

void TestManifestSizeChecksTheOpenedFile() {
    if (!chunkdb::kFailpointsCompiled) return;
    Fixture f;
    const auto dir = f.dir.path() / "tables" / "plain";
    const auto path = chunkdb::StoreManifestPath(dir);
    const auto bytes = chunkdb::LoadFile(path);
    const auto epoch = f.catalog->Require("plain")->store_id();
    struct Replace final : chunkdb::StoreManifestReadHook {
        void AfterOpen(const std::filesystem::path& manifest) override {
            chunkdb::SetStoreManifestReadHookForTests(nullptr);
            chunkdb::AtomicWrite(manifest, std::vector<std::uint8_t>(chunkdb::kStoreManifestMaxSize + 1U), true, true);
        }
    } replace;
    chunkdb::SetStoreManifestReadHookForTests(&replace);
    assert(chunkdb::ReadStoreManifest(dir)->store_id == epoch);
    bool refused = false;
    try { (void)chunkdb::ReadStoreManifest(dir); }
    catch (const std::runtime_error& error) { refused = Contains(error.what(), "more than"); }
    assert(refused);
    chunkdb::AtomicWrite(path, bytes, true, true);
}

void TestTableStatsSamplerStartupRetries() {
    if (!chunkdb::kFailpointsCompiled) return;
    Fixture f;
    chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_TABLE_STATS_THREAD_START_FAIL_ONCE", "1");
    assert(Contains(f.Run("SHOW METRICS"), "\nchunkdb_table_present_blocks{table=\"plain\"} 0\n"));
    assert(!chunkdb::TableStatsTestAccess::Running(*f.catalog));
    struct PollReached final : chunkdb::StoreManifestReadHook {
        std::promise<void> reached{};
        void AfterOpen(const std::filesystem::path& manifest) override {
            // The worker has already published plain when it reaches world.
            if (manifest.parent_path().filename() != "world") return;
            chunkdb::SetStoreManifestReadHookForTests(nullptr);
            reached.set_value();
        }
    } poll;
    auto ready = poll.reached.get_future();
    chunkdb::SetStoreManifestReadHookForTests(&poll);
    assert(Contains(f.Run("SHOW METRICS"), "\nchunkdb_table_present_blocks{table=\"plain\"} 0\n"));
    assert(chunkdb::TableStatsTestAccess::Running(*f.catalog));
    assert(ready.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
    assert(Contains(f.Run("SHOW METRICS"), "\nchunkdb_table_image_bytes{table=\"plain\"} 0\n"));
    chunkdb::TableStatsTestAccess::Stop(*f.catalog);
}

void TestShowStatus() {
    Fixture f;
    const auto status = f.Run("SHOW STATUS");
    assert(status.starts_with("%8\r\n$7\r\nversion\r\n$4\r\ntest\r\n$9\r\nuptime_ms\r\n:"));
    assert(Contains(status, "\r\n$9\r\nread_only\r\n#f\r\n$9\r\ndirectory\r\n%4\r\n"));
    assert(Contains(status, "$8\r\nmessages\r\n$15\r\nslot_partitions\r\n$10\r\nwrite_tags\r\n"));
    assert(Contains(status, "$6\r\ntables\r\n*2\r\n%9\r\n$4\r\nname\r\n$5\r\nplain\r\n$5\r\nstate\r\n$2\r\nok\r\n$6\r\nreason\r\n_\r\n$7\r\nenabled\r\n*"));
    assert(Contains(status, "%9\r\n$4\r\nname\r\n$5\r\nworld\r\n$5\r\nstate\r\n$2\r\nok\r\n$6\r\nreason\r\n_\r\n$7\r\nenabled\r\n*"));
    assert(status.ends_with("$6\r\nfenced\r\n*0\r\n$18\r\nactivation_pending\r\n#f\r\n$15\r\napplied_catalog\r\n_\r\n"));
}

void TestSlotStatements() {
    Fixture f;
    ExpectReply(f.Run("SHOW SLOTS"), "*0\r\n");
    ExpectReply(f.Run("CREATE SLOT 'consumer' ON world"), "+OK\r\n");
    ExpectReply(f.Run("CREATE SLOT 'other' ON plain"), "+OK\r\n");
    const auto world = f.catalog->Find("world")->ListFeedSlots().front();
    std::string expected = "*1\r\n%15\r\n$5\r\ntable\r\n$5\r\nworld\r\n$4\r\nname\r\n$8\r\nconsumer\r\n$5\r\nepoch\r\n$32\r\n";
    expected += chunkdb::StoreIdHex(world.position.epoch);
    expected += "\r\n$5\r\nacked\r\n:" + std::to_string(world.position.revision);
    expected += "\r\n$8\r\nrevision\r\n:" + std::to_string(world.durable_watermark);
    expected += "\r\n$13\r\nlag_revisions\r\n:" + std::to_string(world.durable_watermark - world.position.revision);
    expected += "\r\n$14\r\nretained_bytes\r\n:0\r\n$8\r\nattached\r\n#f\r\n$4\r\npeer\r\n_\r\n$11\r\nlast_ack_ms\r\n_\r\n$4\r\nlost\r\n#f\r\n";
    expected += "$11\r\nlost_reason\r\n_\r\n$7\r\nfilters\r\n%7\r\n$4\r\narea\r\n_\r\n$5\r\nareas\r\n_\r\n$10\r\ncolumn_ids\r\n_\r\n$7\r\ncolumns\r\n_\r\n$9\r\nno_before\r\n#f\r\n$6\r\nchunks\r\n#f\r\n$8\r\nchannels\r\n_\r\n$5\r\nowner\r\n_\r\n";
    // A slot without partitions lists its one partition.
    expected += "$10\r\npartitions\r\n*1\r\n%5\r\n$9\r\npartition\r\n:0\r\n$5\r\nacked\r\n:" + std::to_string(world.position.revision);
    expected += "\r\n$8\r\nattached\r\n#f\r\n$4\r\npeer\r\n_\r\n$11\r\nlast_ack_ms\r\n_\r\n";
    ExpectReply(f.Run("SHOW SLOTS ON world"), expected); // No user records no owner.
    ExpectReply(f.Run("CREATE SLOT 'parts' ON world PARTITIONS 3"), "+OK\r\n");
    ExpectReply(f.Run("CREATE SLOT IF NOT EXISTS 'parts' ON world PARTITIONS 3"), "+OK\r\n");
    ExpectError(f.Run("CREATE SLOT IF NOT EXISTS 'parts' ON world"), "INVALID_ARGUMENT reason=slot_filters");
    ExpectError(f.Run("CREATE SLOT IF NOT EXISTS 'consumer' ON world PARTITIONS 2"), "INVALID_ARGUMENT reason=slot_filters");
    ExpectError(f.Run("MIGRATE 'partitioned' CREATE SLOT 'migrated' ON world PARTITIONS 2"), "INVALID_ARGUMENT");
    const std::string reserved = "INVALID_ARGUMENT slot names that begin with chunkdb_ are reserved for the server";
    ExpectError(f.Run("CREATE SLOT 'chunkdb_mine' ON world"), reserved);
    ExpectError(f.Run("CREATE SLOT IF NOT EXISTS 'chunkdb_mine' ON world"), reserved);
    ExpectError(f.Run("MIGRATE 'reserved' CREATE SLOT 'chunkdb_mine' ON world"), reserved);
    ExpectError(f.Run("MIGRATE 'reserved' CREATE SLOT 'chunkdb_mine' ON world; DROP SLOT IF EXISTS 'missing' ON world"), reserved);
    const auto parts = f.Run("SHOW SLOTS ON world PREFIX 'parts'");
    assert(Contains(parts, "$10\r\npartitions\r\n*3\r\n%5\r\n$9\r\npartition\r\n:0\r\n"));
    assert(Contains(parts, "%5\r\n$9\r\npartition\r\n:2\r\n$5\r\nacked\r\n:"));
    ExpectReply(f.Run("DROP SLOT 'parts' ON world"), "+OK\r\n");
    ExpectReply(f.Run("CREATE SLOT 'owned' ON plain OWNER bot NO BEFORE"), "+OK\r\n");
    assert(f.Run("SHOW SLOTS ON plain").find("$5\r\nowner\r\n$3\r\nbot\r\n") != std::string::npos);
    ExpectError(f.Run("CREATE SLOT 'twice' ON plain OWNER bot OWNER bot"), "SYNTAX");
    ExpectError(f.Run("CREATE SLOT 'long' ON plain OWNER " + std::string(64U, 'a')), "INVALID_ARGUMENT");
    // IF NOT EXISTS keeps an existing slot only when a given OWNER matches it.
    ExpectReply(f.Run("CREATE SLOT IF NOT EXISTS 'owned' ON plain OWNER bot NO BEFORE"), "+OK\r\n");
    ExpectReply(f.Run("CREATE SLOT IF NOT EXISTS 'owned' ON plain NO BEFORE"), "+OK\r\n");
    ExpectError(f.Run("CREATE SLOT IF NOT EXISTS 'owned' ON plain OWNER other NO BEFORE"), "INVALID_ARGUMENT reason=slot_filters");
    ExpectError(f.Run("CREATE SLOT IF NOT EXISTS 'consumer' ON world OWNER bot"), "INVALID_ARGUMENT reason=slot_filters");
    ExpectReply(f.Run("CREATE SLOT IF NOT EXISTS 'consumer' ON world"), "+OK\r\n");
    assert(!f.catalog->Find("world")->ListFeedSlots().front().owner);
    assert(f.Run("SHOW SLOTS").starts_with("*3\r\n"));
    assert(f.Run("SHOW SLOTS PREFIX 'o'").starts_with("*2\r\n"));
    const auto owned = f.Run("SHOW SLOTS ON plain PREFIX 'ow'");
    assert(owned.starts_with("*1\r\n") && Contains(owned, "$4\r\nname\r\n$5\r\nowned\r\n"));
    ExpectReply(f.Run("SHOW SLOTS ON world PREFIX 'other'"), "*0\r\n");
    ExpectError(f.Run("CREATE SLOT 'consumer' ON world"), "INVALID_ARGUMENT");
    ExpectError(f.Run("DROP SLOT 'missing' ON world"), "INVALID_ARGUMENT");
    ExpectError(f.Run("ACK 0"), "INVALID_ARGUMENT no slot watch is open");
    ExpectReply(f.Run("BEGIN"), "+OK\r\n");
    ExpectError(f.Run("CREATE SLOT 'transaction' ON world"), "INVALID_ARGUMENT inside a transaction");
    ExpectReply(f.Run("ROLLBACK"), "+OK\r\n");
    ExpectReply(f.Run("DROP SLOT 'consumer' ON world"), "+OK\r\n");
    ExpectReply(f.Run("SHOW SLOTS ON world"), "*0\r\n");
    ExpectReply(f.Run("DROP TABLE plain"), "+OK\r\n");
    ExpectReply(f.Run("SHOW SLOTS"), "*0\r\n");
    ExpectError(f.Run("SHOW SLOTS ON absent"), "NO_TABLE");
}

void TestStructuredStorageErrors() {
    Fixture f;
    struct ErrorHook final : chunkdb::CommandEngineTestHook {
        std::exception_ptr error;
        void Run(Point point, std::string_view) override {
            if (point == Point::kAfterSlotTablesListed) std::rethrow_exception(error);
        }
    } hook;
    f.engine->SetHookForTests(&hook);
    hook.error = std::make_exception_ptr(std::system_error(ENOSPC, std::generic_category(), "opaque I/O failure"));
    ExpectReply(f.Run("SHOW SLOTS"), "-ERR DISK_FULL reason=disk_full storage has no free space; free space before retrying\r\n");
    // Human diagnostics never classify an I/O error as a full disk.
    hook.error = std::make_exception_ptr(std::system_error(EIO, std::generic_category(), "disk full ENOSPC"));
    ExpectReply(f.Run("SHOW SLOTS"), "-ERR INTERNAL reason=internal internal error\r\n");
    hook.error = std::make_exception_ptr(chunkdb::WriteOutcomeUnknownError(
        "disk full", chunkdb::WriteOutcomeUnknownError::Stage::kTransactionCommitSync));
    const auto unknown = f.Run("SHOW SLOTS");
    assert(unknown.starts_with("-ERR OUTCOME_UNKNOWN stage=transaction_commit_sync reason=outcome_unknown "));
    assert(unknown.find("until RECOVER TABLE or a server restart") != std::string::npos);
    hook.error = std::make_exception_ptr(chunkdb::WriteOutcomeUnknownError(
        "disk full", chunkdb::WriteOutcomeUnknownError::Stage::kFeatureActivation, /*restart_required=*/true));
    const auto restart = f.Run("SHOW SLOTS");
    assert(restart.starts_with("-ERR OUTCOME_UNKNOWN stage=feature_activation reason=outcome_unknown "));
    assert(restart.find("only a server restart") != std::string::npos && restart.find("RECOVER TABLE") == std::string::npos);
    f.engine->SetHookForTests(nullptr);
}

void TestSlotEpochGuard() {
    Fixture f;
    const auto epoch = chunkdb::StoreIdHex(f.catalog->Require("world")->store_id());
    const auto unrelated = chunkdb::StoreIdHex(f.catalog->Require("plain")->store_id());
    assert(epoch != unrelated);
    const auto guard = " IF EPOCH '" + epoch + "'";
    const auto wrong_guard = " IF EPOCH '" + unrelated + "'";

    ExpectError(f.Run("CREATE SLOT 'guarded' ON world IF EPOCH 'short'"), "SYNTAX");
    ExpectError(f.Run("CREATE SLOT 'guarded' ON world" + wrong_guard),
        "INVALID_ARGUMENT slot table epoch does not match IF EPOCH");
    ExpectReply(f.Run("SHOW SLOTS ON world"), "*0\r\n");
    ExpectReply(f.Run("CREATE SLOT 'guarded' ON world" + guard + " NO BEFORE"), "+OK\r\n");
    ExpectError(f.Run("DROP SLOT IF EXISTS 'missing' ON world" + wrong_guard),
        "INVALID_ARGUMENT slot table epoch does not match IF EPOCH");
    ExpectError(f.Run("DROP SLOT IF EXISTS 'guarded' ON world" + wrong_guard),
        "INVALID_ARGUMENT slot table epoch does not match IF EPOCH");
    assert(f.catalog->Require("world")->ListFeedSlots().size() == 1U);
    ExpectReply(f.Run("DROP SLOT 'guarded' ON world" + guard), "+OK\r\n");
    ExpectReply(f.Run("SHOW SLOTS ON world"), "*0\r\n");
}

void TestSlotListingDuringDrop() {
    for (const bool after_find : {false, true}) {
        Fixture f;
        ExpectReply(f.Run("CREATE SLOT 'consumer' ON world"), "+OK\r\n");
        struct DropHook final : chunkdb::CommandEngineTestHook {
            std::shared_ptr<chunkdb::TableCatalog> catalog;
            bool after_find = false, dropped = false;
            void Run(Point point, std::string_view table) override {
                if (dropped || (after_find ? point != Point::kBeforeSlotTableList || table != "world"
                                          : point != Point::kAfterSlotTablesListed)) return;
                // Complete DROP on another thread at the exact lookup gap.
                std::async(std::launch::async, [&] { catalog->Drop("world"); }).get();
                dropped = true;
            }
        } hook;
        hook.catalog = f.catalog;
        hook.after_find = after_find;
        f.engine->SetHookForTests(&hook);
        ExpectReply(f.Run("SHOW SLOTS"), "*0\r\n");
        assert(hook.dropped);
        f.engine->SetHookForTests(nullptr);
        ExpectError(f.Run("SHOW SLOTS ON world"), "NO_TABLE");
    }
    Fixture f;
    struct DropScopedHook final : chunkdb::CommandEngineTestHook {
        std::shared_ptr<chunkdb::TableCatalog> catalog;
        void Run(Point point, std::string_view table) override {
            if (point == Point::kBeforeSlotTableList && table == "world")
                std::async(std::launch::async, [&] { catalog->Drop("world"); }).get();
        }
    } hook;
    hook.catalog = f.catalog;
    f.engine->SetHookForTests(&hook);
    ExpectError(f.Run("SHOW SLOTS ON world"), "NO_TABLE");
    f.engine->SetHookForTests(nullptr);
}

}  // namespace

void TestTableFeedLimitOptions() {
    Fixture f;
    const auto inherited = f.Run("DESCRIBE world");
    assert(Contains(inherited, "feed_buffer_bytes\r\n:67108864\r\n"));
    assert(Contains(inherited, "slot_max_bytes\r\n:1073741824\r\n"));
    ExpectReply(f.Run("CREATE TABLE limited (v u8) WITH feed_buffer_bytes = 4096, slot_max_bytes = 8192"), "+OK\r\n");
    auto describe = f.Run("DESCRIBE limited");
    assert(Contains(describe, "$17\r\nfeed_buffer_bytes\r\n:4096\r\n"));
    assert(Contains(describe, "$14\r\nslot_max_bytes\r\n:8192\r\n"));
    ExpectReply(f.Run("ALTER TABLE limited SET feed_buffer_bytes = 2048"), "+OK\r\n");
    describe = f.Run("DESCRIBE limited");
    assert(Contains(describe, "feed_buffer_bytes\r\n:2048\r\n"));
    assert(Contains(describe, "slot_max_bytes\r\n:8192\r\n"));
    for (const auto* option : {"feed_buffer_bytes", "slot_max_bytes"}) {
        for (const auto* value : {"0", "-1", "'18446744073709551616'"}) {
            ExpectError(f.Run(std::string("ALTER TABLE limited SET ") + option + " = " + value), "INVALID_ARGUMENT");
            assert(f.Run("DESCRIBE limited") == describe);
        }
    }
    ExpectError(f.Run("CREATE TABLE invalid_limit (v u8) WITH slot_max_bytes = 0"), "INVALID_ARGUMENT");
    ExpectError(f.Run("DESCRIBE invalid_limit"), "NO_TABLE");
    ExpectReply(f.Run("MIGRATE 'limit_step' ALTER TABLE limited SET slot_max_bytes = 16384"), "+applied\r\n");
    ExpectReply(f.Run("MIGRATE 'limit_step' ALTER TABLE limited SET slot_max_bytes = 16384"), "+skipped\r\n");
    ExpectError(f.Run("MIGRATE 'limit_step' ALTER TABLE limited SET slot_max_bytes = 32768"), "MIGRATION_MISMATCH");
    assert(Contains(f.Run("DESCRIBE limited"), "slot_max_bytes\r\n:16384\r\n"));
    ExpectError(f.Run("MIGRATE 'valid_limit' ALTER TABLE limited SET feed_buffer_bytes = 0"), "INVALID_ARGUMENT");
    ExpectReply(f.Run("MIGRATE 'valid_limit' ALTER TABLE limited SET feed_buffer_bytes = 4096"), "+applied\r\n");
    ExpectReply(f.Run("MIGRATE 'create_limit' CREATE TABLE migrating (v u8) WITH feed_buffer_bytes = 8192, slot_max_bytes = 16384"), "+applied\r\n");
    assert(Contains(f.Run("DESCRIBE migrating"), "feed_buffer_bytes\r\n:8192\r\n"));
    assert(Contains(f.Run("DESCRIBE migrating"), "slot_max_bytes\r\n:16384\r\n"));
}

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--table-feed-limits") {
        TestTableFeedLimitOptions();
        return 0;
    }
    TestTableFeedLimitOptions();
    TestUnwrittenChunk();
    TestReadMetadata();
    TestReadMetadataPairsConcurrentWrites();
    TestDescribeRevisionAndReadOnlyUnknown();
    TestNonAsciiLiteral();
    TestHello();
    TestLiteralsAndTypedReplies();
    TestParameters();
    TestErrors();
    TestBitStringTable();
    TestPackedBlockReadValues();
    TestPlanParameters();
    TestPlanParametersBoundsTheirTotal();
    TestDistinctLargeMaximumParameters();
    TestChunkStatements();
    TestSetChunkBlockEdits();
    TestAreaStatements();
    TestPagedAreaInTransactionAfterEmptyingWrite();
    TestAreaFromFiles();
    TestTableStatements();
    TestSecondaryIndexDDL();
    TestCancelSecondaryIndexBuild();
    TestColumnTypeBeforeDefault();
    TestConditionalObjects();
    TestConcurrentConditionalCreate();
    TestScanChunks();
    TestTableStats();
    TestTableStatsFileBytes();
    TestReadOnlyMetricsDuringCoordinateRefresh();
    TestMetricsFileSamplingAcrossSwap();
    TestTableStatsFileUsageOverflow();
    TestTableStatsClearsUnreadableManifestSample();
    TestManifestSizeChecksTheOpenedFile();
    TestTableStatsSamplerStartupRetries();
    TestShowStatus();
    TestSlotStatements();
    TestSlotEpochGuard();
    TestReadOnlySlotWithoutOwner();
    TestSlotListingDuringDrop();
    TestStructuredStorageErrors();
    return 0;
}
