// Transactions through the engine (docs/design/TRANSACTIONS_DESIGN.md): BEGIN,
// reads and writes on private copies, COMMIT and ROLLBACK, the statements a
// transaction refuses, conflicts and limits.

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <variant>
#include <vector>

#include "chunkdb/engine.hpp"
#include "chunkdb/server_defaults.hpp"
#include "chunkdb/table_catalog.hpp"
#include "login_helpers.hpp"
#include "txn_test_utils.hpp"
#include "../src/change_feed.hpp"
#include "../src/chunk_vars_storage.hpp"
#include "../src/commit_txn.hpp"
#include "../src/feed_protocol.hpp"
#include "../src/feed_slots.hpp"
#include "../src/sectioned_chunk_form.hpp"
#include "../src/statement_control.hpp"
#include "../src/store_manifest.hpp"

namespace {

using chunkdb::CommandEngine;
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
        "SLOT_LOST", "BUSY", "INTERNAL", "OUTCOME_UNKNOWN", "DISK_FULL", "RATE_LIMITED"};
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

// ":<n>\r\n" -> n.
std::uint64_t VersionOf(const std::string& reply) {
    if (reply.size() <= 3 || reply[0] != ':') {
        std::fprintf(stderr, "expected a version, got '%s'\n", reply.c_str());
        assert(false);
    }
    return std::stoull(reply.substr(1));
}

// The value of GET BLOCK n FROM t for a one-column integer table.
std::string Value(std::int64_t n) {
    return "*1\r\n:" + std::to_string(n) + "\r\n";
}

chunkdb::ChunkFormHeader ChunkHeaderOf(const std::string& reply) {
    const auto body = reply.find("\r\n");
    assert(!reply.empty() && reply[0] == '$' && body != std::string::npos);
    const auto length = std::stoull(reply.substr(1U, body - 1U));
    assert(reply.size() == body + 2U + length + 2U && reply.ends_with("\r\n"));
    const auto bytes = std::span(reinterpret_cast<const std::uint8_t*>(reply.data() + body + 2U), length);
    return chunkdb::ParseChunkFormSections(bytes, bytes.size(), chunkdb::ChunkFormReadMode::kRead).header;
}

std::uint64_t ChunkVersionOf(const std::string& reply) {
    return ChunkHeaderOf(reply).chunk_version;
}

struct Fixture {
    chunkdb::test::ScopedTempDir dir{"chunkdb-txn-engine"};
    std::shared_ptr<chunkdb::TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    chunkdb::SessionState a;
    chunkdb::SessionState b;

    explicit Fixture(chunkdb::EngineConfig config = {.txn_max_duration = chunkdb::txn_test::kTxnDuration},
        chunkdb::QueryLimits limits = {},
        std::size_t history_bytes = chunkdb::kDefaultTxnHistoryBytes) {
        chunkdb::CatalogConfig catalog_config;
        catalog_config.data_dir = dir.path();
        catalog_config.query_limits = limits;
        catalog_config.txn_history_bytes = history_bytes;
        catalog = std::make_shared<chunkdb::TableCatalog>(catalog_config);
        config.require_auth = false;
        config.server_version = "test";
        engine = std::make_unique<CommandEngine>(config, catalog);
        for (auto* session : {&a, &b}) {
            assert(engine->Execute(*session, "HELLO 3\r\n").rfind("%15\r\n", 0) == 0);
        }
        ExpectReply(Run(a, "CREATE TABLE t (n u16 REQUIRED) CHUNK 4 x 4"), "+OK\r\n");
        ExpectReply(Run(a, "CREATE TABLE other (n u16 REQUIRED) CHUNK 4 x 4"), "+OK\r\n");
    }

    std::string Run(chunkdb::SessionState& session, const std::string& line, const Parameters& parameters = {}) {
        return engine->Execute(session, line + "\r\n", parameters);
    }

    std::size_t RegisteredSnapshots(const char* table = "t") {
        const auto lease = catalog->Find(table)->Acquire();
        return lease->store().TxnRegisteredCountForTests();
    }
};

// Writes in a transaction are seen by the transaction only, until COMMIT
// applies them together with one version.
void TestCommitAppliesTogether() {
    Fixture f;
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 9 9 IN t n = 2"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
    const auto pending = ChunkHeaderOf(f.Run(f.a, "GET CHUNK 0 0 FROM t"));
    assert(pending.flags == chunkdb::kChunkFormPrivate && pending.chunk_version == 0U &&
           pending.commit_time_ms == 0U && pending.schema_version == 1U);
    const std::uint64_t version = VersionOf(f.Run(f.a, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.b, "GET BLOCK 9 9 FROM t"), Value(2));
    assert(ChunkVersionOf(f.Run(f.b, "GET CHUNK 0 0 FROM t")) == version);
    assert(ChunkVersionOf(f.Run(f.b, "GET CHUNK 2 2 FROM t")) == version);
    const auto committed = ChunkHeaderOf(f.Run(f.b, "GET CHUNK 0 0 FROM t"));
    assert(committed.flags == 0U && committed.commit_time_ms > 0U &&
           committed.schema_version == pending.schema_version);
    // The session is out of the transaction: a write answers its version.
    (void)VersionOf(f.Run(f.a, "SET BLOCK 0 0 IN t n = 3"));
    assert(f.RegisteredSnapshots() == 0);
}

void TestNewTableWritesUseDirectoryVersionFloor() {
    Fixture f;
    const auto previous = VersionOf(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"));
    ExpectReply(f.Run(f.a, "DROP TABLE t"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "CREATE TABLE fresh (n u16) CHUNK 4 x 4"), "+OK\r\n");
    const auto initial = VersionOf(f.Run(f.a, "SET BLOCK 0 0 IN fresh n = 100"));
    assert(initial > previous);

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN fresh n = 90"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 4 0 IN fresh n = 110"), "_\r\n");
    assert(VersionOf(f.Run(f.a, "COMMIT")) > initial);
}

// Reads see the table as of the first statement, also chunks first read
// after another session changed them.
void TestSnapshotReads() {
    Fixture f;
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 9 9 IN t n = 1"));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 2"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 9 9 IN t n = 2"));
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.a, "GET BLOCK 9 9 FROM t"), Value(1));
    // GET AREA: the snapshot, with the transaction's own write on top.
    ExpectReply(f.Run(f.a, "SET BLOCK 5 5 IN t n = 7"), "_\r\n");
    const std::string area = f.Run(f.a, "GET AREA 0 0 TO 2 2 FROM t");
    assert(area.rfind("*3\r\n", 0) == 0);
    // It read chunks another session changed since, so its write cannot
    // commit.
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=chunk_changed");
    ExpectReply(f.Run(f.b, "GET BLOCK 5 5 FROM t"), "_\r\n");

    // A transaction that only read commits with nothing to answer.
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(2));
    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");
}

void TestSnapshotReadMetadata() {
    Fixture f;
    const auto first = VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    const auto wrapped = [](std::uint64_t version, const std::string& row) {
        return "*3\r\n:" + std::to_string(version) + "\r\n:1\r\n" + row;
    };
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t WITH VERSION WITH SCHEMA"), wrapped(first, Value(1)));
    const auto second = VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 2"));
    assert(second > first);
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t WITH SCHEMA WITH VERSION"), wrapped(first, Value(1)));
    ExpectReply(f.Run(f.a, "GET BLOCK 1 1 FROM t WITH VERSION WITH SCHEMA"), wrapped(first, "_\r\n"));
    ExpectReply(f.Run(f.a, "GET BLOCK 99 99 FROM t WITH VERSION"), "*2\r\n_\r\n_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 3"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t WITH VERSION WITH SCHEMA"), "*3\r\n_\r\n:1\r\n" + Value(3));
    ExpectReply(f.Run(f.a, "GET AREA 0 0 TO 0 0 FROM t WITH SCHEMA"),
                "*2\r\n:1\r\n" + f.Run(f.a, "GET AREA 0 0 TO 0 0 FROM t"));
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t WITH VERSION WITH SCHEMA"), wrapped(second, Value(2)));
}

// A block read or written that differs from its snapshot makes COMMIT
// answer CONFLICT and change nothing.
void TestConflict() {
    Fixture f;
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.a, "SET BLOCK 9 9 IN t n = 5"), "_\r\n");
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 2"));
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=chunk_changed");
    ExpectReply(f.Run(f.b, "GET BLOCK 9 9 FROM t"), "_\r\n");
    // COMMIT ended the transaction.
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    (void)VersionOf(f.Run(f.a, "SET BLOCK 9 9 IN t n = 5"));

    // Write against write: the first to commit wins.
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 1 1 IN t n = 10"), "_\r\n");
    ExpectReply(f.Run(f.b, "SET BLOCK 1 1 IN t n = 20"), "_\r\n");
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    ExpectError(f.Run(f.b, "COMMIT"), "CONFLICT reason=chunk_changed");
    ExpectReply(f.Run(f.b, "GET BLOCK 1 1 FROM t"), Value(10));
    assert(f.RegisteredSnapshots() == 0);
}

void TestBlockRebase() {
    Fixture f;
    ExpectReply(f.Run(f.a, "CREATE TABLE rows (n u16 REQUIRED, note text(12) NULL) CHUNK 4 x 4 "
        "CHUNK COLUMNS (label text(12) DEFAULT 'old')"), "+OK\r\n");
    (void)VersionOf(f.Run(f.a, "SET BLOCK 0 0 IN rows n = 1, note = 'a'"));
    (void)VersionOf(f.Run(f.a, "SET BLOCK 1 0 IN rows n = 2, note = 'b'"));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN rows n = 3, note = 'first'"), "_\r\n");
    ExpectReply(f.Run(f.b, "SET BLOCK 1 0 IN rows n = 4, note = 'second'"), "_\r\n");
    const auto first = VersionOf(f.Run(f.a, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM rows"), "*2\r\n:1\r\n$1\r\na\r\n");
    // The snapshot row above is a dependency. Roll it back and repeat with
    // only the independent edit in its next snapshot.
    ExpectError(f.Run(f.b, "COMMIT"), "CONFLICT reason=chunk_changed");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "SET BLOCK 1 0 IN rows n = 4, note = 'second'"), "_\r\n");
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN rows n = 5"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET CHUNK 0 0 IN rows META label = 'new'"), "_\r\n");
    const auto whole = VersionOf(f.Run(f.a, "COMMIT"));
    const auto second = VersionOf(f.Run(f.b, "COMMIT"));
    assert(first < whole && whole < second);
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM rows"), "*2\r\n:5\r\n$5\r\nfirst\r\n");
    ExpectReply(f.Run(f.b, "GET BLOCK 1 0 FROM rows"), "*2\r\n:4\r\n$6\r\nsecond\r\n");
    assert(Contains(f.Run(f.b, "GET CHUNK 0 0 FROM rows"), "new"));

    // Both transactions can add rows to a previously unwritten chunk.
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 4 0 IN rows n = 6"), "_\r\n");
    ExpectReply(f.Run(f.b, "SET BLOCK 5 0 IN rows n = 7"), "_\r\n");
    const auto created = VersionOf(f.Run(f.a, "COMMIT"));
    assert(VersionOf(f.Run(f.b, "COMMIT")) > created);
    ExpectReply(f.Run(f.a, "GET BLOCK 4 0 FROM rows COLUMNS n"), Value(6));
    ExpectReply(f.Run(f.a, "GET BLOCK 5 0 FROM rows COLUMNS n"), Value(7));

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET CHUNK 0 0 IN rows META label = 'refused'"), "_\r\n");
    (void)VersionOf(f.Run(f.b, "SET BLOCK 1 0 IN rows n = 8"));
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=chunk_changed");
    assert(Contains(f.Run(f.b, "GET CHUNK 0 0 FROM rows"), "new"));
}

void TestBlockRebase3D() {
    Fixture f;
    ExpectReply(f.Run(f.a, "CREATE TABLE volume (n u8) CHUNK 4 x 4 x 4"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK -1 0 0 IN volume n = 1"), "_\r\n");
    ExpectReply(f.Run(f.b, "SET BLOCK -1 0 1 IN volume n = 2"), "_\r\n");
    const auto first = VersionOf(f.Run(f.a, "COMMIT"));
    assert(VersionOf(f.Run(f.b, "COMMIT")) > first);
    ExpectReply(f.Run(f.a, "GET BLOCK -1 0 0 FROM volume"), Value(1));
    ExpectReply(f.Run(f.a, "GET BLOCK -1 0 1 FROM volume"), Value(2));
}

void TestBlockAbaAndDelete() {
    Fixture f;
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 3"), "_\r\n");
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 2"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(3));

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "DELETE BLOCK 0 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 4"), "_\r\n");
    (void)VersionOf(f.Run(f.b, "DELETE BLOCK 0 0 FROM t"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 3"));
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(4));

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "DELETE BLOCK 0 0 FROM t"), "_\r\n");
    (void)VersionOf(f.Run(f.b, "DELETE BLOCK 0 0 FROM t"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 5"));
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=chunk_changed");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(5));
}

void TestBlockNanBits() {
    Fixture f;
    ExpectReply(f.Run(f.a, "CREATE TABLE floats (n f32 REQUIRED, m u8) CHUNK 4 x 4"), "+OK\r\n");
    const Parameters nan_a{std::string("\x34\x12\xc0\x7f", 4U)};
    const Parameters nan_b{std::string("\x35\x12\xc0\x7f", 4U)};
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN floats n = $1", nan_a));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN floats m = 2"), "_\r\n");
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN floats n = $1", nan_b));
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=chunk_changed");

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN floats m = 3"), "_\r\n");
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN floats n = $1", nan_a));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN floats n = $1", nan_b));
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    const auto lease = f.catalog->Find("floats")->Acquire();
    const auto row = lease->store().GetBlock(0, 0);
    assert(row && std::bit_cast<std::uint32_t>(std::get<float>((*row)[0])) == 0x7fc01235U);
    assert(std::get<std::uint64_t>((*row)[1]) == 3U);
}

void TestChunkPromotion() {
    Fixture f;
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    for (const auto* whole : {"GET CHUNK 0 0 FROM t", "GET AREA 0 0 TO 0 0 FROM t",
                             "AGGREGATE AREA 0 0 TO 0 0 FROM t SUM(n)"}) {
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 2"), "_\r\n");
        assert(!f.Run(f.a, whole).starts_with("-ERR"));
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(2));
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 3"), "_\r\n");
        // Even whole-chunk ABA conflicts against the producing revision.
        (void)VersionOf(f.Run(f.b, "SET BLOCK 1 0 IN t n = 4"));
        (void)VersionOf(f.Run(f.b, "DELETE BLOCK 1 0 FROM t"));
        ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=chunk_changed");
        ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(1));
    }
}

void TestSparseByteBudgets() {
    for (const bool global : {false, true}) {
        constexpr std::size_t limit = 64U * 1024U;
        chunkdb::EngineConfig config{.txn_max_duration = chunkdb::txn_test::kTxnDuration};
        if (global) config.txn_total_bytes = limit;
        else config.txn_max_bytes = limit;
        Fixture f(config);
        ExpectReply(f.Run(f.a, "CREATE TABLE wide (n u16 REQUIRED, note text(131072) NULL) CHUNK 256 x 256"), "+OK\r\n");
        (void)VersionOf(f.Run(f.a, "SET BLOCK 0 0 IN wide n = 1"));
        const auto bound = global ? "--txn-total-bytes" : "--txn-max-bytes";
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN wide n = 2"), "_\r\n");
        const auto staged = f.a.transaction->bytes;
        ExpectError(f.Run(f.a, "SET BLOCK 0 0 IN wide note = $1", {std::string(limit + 1U, 'x')}),
            std::string("INVALID_ARGUMENT ") + bound);
        assert(f.a.transaction->bytes == staged);
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM wide"), "*2\r\n:2\r\n_\r\n");
        // A full history copy is wider than the transaction budget.
        ExpectReply(f.Run(f.b, "BEGIN READ ONLY"), "+OK\r\n");
        ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM wide COLUMNS n"), Value(1));
        ExpectError(f.Run(f.a, "COMMIT"), std::string("INVALID_ARGUMENT ") + bound);
        assert(!f.a.transaction);
        ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM wide COLUMNS n"), Value(1));
        ExpectReply(f.Run(f.b, "COMMIT"), "_\r\n");
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM wide COLUMNS n"), Value(1));
        // A fixed-row commit without older snapshots needs no full history copy.
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN wide n = 3"), "_\r\n");
        (void)VersionOf(f.Run(f.a, "COMMIT"));
        ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM wide COLUMNS n"), Value(3));
    }
}

void TestRebaseCombinedVariableBound() {
    Fixture f;
    ExpectReply(f.Run(f.a, "CREATE TABLE sized (n u8, note text(8) NULL) CHUNK 4 x 4 WITH var_max_chunk_bytes = 28"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN sized note = 'abc'"), "_\r\n");
    ExpectReply(f.Run(f.b, "SET BLOCK 1 0 IN sized note = 'def'"), "_\r\n");
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    ExpectError(f.Run(f.b, "COMMIT"), "INVALID_ARGUMENT variable-byte limit");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM sized COLUMNS note"), "*1\r\n$3\r\nabc\r\n");
    ExpectReply(f.Run(f.b, "GET BLOCK 1 0 FROM sized"), "_\r\n");

    ExpectReply(f.Run(f.a, "CREATE TABLE defaults (n u8) CHUNK 4 x 4 "
        "CHUNK COLUMNS (label text(20) DEFAULT 'abcdefghijklmnopqrst') WITH var_max_chunk_bytes = 28"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "DELETE BLOCK 0 0 FROM defaults PUBLISH 'audit' 'refused'"), "_\r\n");
    ExpectError(f.Run(f.a, "COMMIT"), "INVALID_ARGUMENT variable-byte limit");
    ExpectReply(f.Run(f.b, "GET CHUNK 0 0 FROM defaults"), "_\r\n");
}

void TestPromotionChargesVariableOffsets() {
    for (const bool global : {false, true}) {
        constexpr std::size_t limit = 1U << 20U;
        chunkdb::EngineConfig config{.txn_max_duration = chunkdb::txn_test::kTxnDuration};
        if (global) config.txn_total_bytes = limit;
        else config.txn_max_bytes = limit;
        Fixture f(config);
        ExpectReply(f.Run(f.a, "CREATE TABLE dense (n u8, a text(1) NULL, b text(1) NULL) CHUNK 256 x 256"), "+OK\r\n");
        {
            const auto lease = f.catalog->Find("dense")->Acquire();
            auto& store = lease->store();
            auto state = store.ReadChunkState(chunkdb::ChunkCoord{});
            constexpr std::uint32_t present = 35000U;
            std::fill_n(state.presence_bitmap.begin(), present / 8U, std::uint8_t{0xFFU});
            const std::uint8_t value[] = {'x'};
            state.vars.reserve(2U * present, 2U * present * (chunkdb::kVarEntryHeaderBytes + 1U));
            const auto& columns = store.geometry().layout().schema().columns;
            for (const auto id : {columns[1].id, columns[2].id})
                for (std::uint32_t index = 0U; index < present; ++index)
                    state.vars.Assign({id, index}, value);
            assert(state.payload.size() + state.presence_bitmap.size() + state.vars.encoded_size() < limit);
            assert(state.vars.encoded_size() + state.vars.size() * sizeof(std::uint32_t) > limit);
            (void)store.WriteChunkState({}, std::move(state), std::nullopt);
        }
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN dense n = 7"), "_\r\n");
        const auto sparse_bytes = f.a.transaction->bytes;
        ExpectError(f.Run(f.a, "GET CHUNK 0 0 FROM dense"),
            global ? "INVALID_ARGUMENT --txn-total-bytes" : "INVALID_ARGUMENT --txn-max-bytes");
        assert(f.a.transaction->bytes == sparse_bytes);
        assert(f.a.transaction->tables.at("dense").writes.empty());
        (void)VersionOf(f.Run(f.a, "COMMIT"));
        ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM dense COLUMNS n"), Value(7));

        // The whole-chunk-first path must charge the offsets as well.
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        assert(f.Run(f.a, "GET CHUNK 0 0 FROM dense").starts_with('$'));
        const auto before = f.a.transaction->bytes;
        ExpectError(f.Run(f.a, "SET BLOCK 0 0 IN dense n=8"),
            global ? "INVALID_ARGUMENT --txn-total-bytes" : "INVALID_ARGUMENT --txn-max-bytes");
        assert(f.a.transaction->bytes == before && f.a.transaction->budget->bytes.load() == before);
        assert(f.a.transaction->tables.at("dense").writes.empty());
        ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    }
}

void TestPromotionKeepsVariableCapacityCharged() {
    Fixture f;
    ExpectReply(f.Run(f.a, "CREATE TABLE capacity (n u8, note text(4096) NULL) CHUNK 4 x 4"), "+OK\r\n");
    (void)VersionOf(f.Run(f.a, "SET BLOCK 0 0 IN capacity note = $1", {std::string(4096U, 'x')}));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "DELETE BLOCK 0 0 FROM capacity"), "_\r\n");
    assert(ChunkHeaderOf(f.Run(f.a, "GET CHUNK 0 0 FROM capacity")).flags == chunkdb::kChunkFormPrivate);
    const auto& state = f.a.transaction->tables.at("capacity").writes.at(chunkdb::ChunkCoord{});
    assert(state.vars.empty() && state.vars.Encode().capacity() >= 4096U);
    assert(f.a.transaction->bytes >= state.payload.size() + state.presence_bitmap.size() + state.vars.Encode().capacity());
    auto& charged = f.a.transaction->budget->bytes;
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    assert(charged.load() == 0U);
}

void TestWholeChunkVariableBudget() {
    for (const bool global : {false, true}) {
        constexpr std::size_t limit = 32768U;
        chunkdb::EngineConfig config;
        if (global) config.txn_total_bytes = limit;
        else config.txn_max_bytes = limit;
        Fixture f(config);
        ExpectReply(f.Run(f.a, "CREATE TABLE notes (n u8, v bytes(65536) NULL) CHUNK 4 x 4"), "+OK\r\n");
        const Parameters large{std::string(65536U, 'x')};
        for (const auto x : {0, 4})
            (void)VersionOf(f.Run(f.b, "SET BLOCK " + std::to_string(x) + " 0 IN notes v=$1", large));
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        auto& txn = *f.a.transaction;
        auto& shared = txn.budget->bytes;
        // Reading the whole chunk first bypasses sparse block promotion.
        for (const auto chunk : {0, 1}) {
            assert(f.Run(f.a, "GET CHUNK " + std::to_string(chunk) + " 0 FROM notes").starts_with('$'));
            const auto before = txn.bytes;
            const auto statement = chunk == 0 ? "DELETE BLOCK 0 0 FROM notes"
                                              : "SET CHUNK 1 0 IN notes BLOCKS (DELETE 4 0)";
            ExpectReply(f.Run(f.a, statement), "_\r\n");
            const auto& state = txn.tables.at("notes").writes.at({chunk, 0});
            assert(state.vars.empty() && state.vars.Encode().capacity() == 0U);
            assert(txn.bytes == before + state.payload.size() + state.presence_bitmap.size());
            assert(shared.load() == txn.bytes && txn.bytes <= limit);
        }
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN notes v=$1", {std::string(4096U, 'a')}), "_\r\n");
        const auto staged = txn.bytes;
        ExpectError(f.Run(f.a, "SET BLOCK 0 0 IN notes v=$1", large),
            global ? "INVALID_ARGUMENT --txn-total-bytes" : "INVALID_ARGUMENT --txn-max-bytes");
        assert(txn.bytes == staged && shared.load() == staged);
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM notes COLUMNS v"), "*1\r\n$4096\r\n" + std::string(4096U, 'a') + "\r\n");
        ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
        assert(shared.load() == 0U);
    }
}

// Area writes and SET CHUNKS charge what their private chunks retain, value
// buffers and offsets included, and nothing for a refused statement.
void TestAreaWriteChunkBudget() {
    for (const bool global : {false, true}) {
        constexpr std::size_t limit = 32768U;
        chunkdb::EngineConfig config;
        config.txn_max_duration = chunkdb::txn_test::kTxnDuration;
        if (global) config.txn_total_bytes = limit;
        else config.txn_max_bytes = limit;
        Fixture f(config);
        ExpectReply(f.Run(f.b, "CREATE TABLE notes (n u8, v bytes(4096) NULL) CHUNK 4 x 4"), "+OK\r\n");
        const Parameters value{std::string(4096U, 'a')};
        (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN notes n=1, v=$1", value));
        const auto reply = f.Run(f.b, "GET CHUNK 0 0 FROM notes");
        const auto body = reply.find("\r\n") + 2U;
        const Parameters form{reply.substr(body, reply.size() - body - 2U)};
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
        auto& txn = *f.a.transaction;
        auto& shared = txn.budget->bytes;
        const auto base = txn.bytes;
        const auto& writes = txn.tables.at("notes").writes;
        const auto exact = [&](std::size_t chunks) {
            auto bytes = base;
            for (const auto& [_, state] : writes)
                bytes += state.payload.size() + state.presence_bitmap.size() +
                    chunkdb::detail::ChunkVarsStorageAccess::BufferAllocationBytes(state.vars);
            assert(writes.size() == chunks && txn.written_chunks == chunks);
            assert(txn.bytes == bytes && shared.load() == bytes && bytes <= limit);
        };
        assert(f.Run(f.a, "SET AREA 0 0 TO 0 0 IN notes n=2").starts_with("%3\r\n"));
        exact(1U);
        assert(f.Run(f.a, "SET CHUNKS IN notes (1 0 $1)", form).starts_with("%3\r\n"));
        exact(2U);
        assert(f.Run(f.a, "DELETE AREA 1 0 TO 1 0 FROM notes").starts_with("%3\r\n"));
        assert(writes.at({1, 0}).vars.Encode().capacity() == 0U);
        exact(2U);
        ExpectError(f.Run(f.a, "SET AREA 0 0 TO 1 0 IN notes n=3, v=$1 WHERE NOT EXISTS OR n=2", value),
            global ? "INVALID_ARGUMENT --txn-total-bytes" : "INVALID_ARGUMENT --txn-max-bytes");
        exact(2U);
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM notes COLUMNS n"), Value(2));
        (void)VersionOf(f.Run(f.a, "COMMIT"));
        assert(shared.load() == 0U);
        ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM notes COLUMNS n"), Value(2));
        ExpectReply(f.Run(f.b, "GET BLOCK 4 0 FROM notes"), "_\r\n");
    }
}

void TestCachedBlockChecksSnapshotRegistration() {
    Fixture f({.txn_max_duration = chunkdb::txn_test::kTxnDuration}, {}, 1U);
    for (const auto* cached_statement : {"GET BLOCK 0 0 FROM t", "SET BLOCK 0 0 IN t n = 3"}) {
        (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
        (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 2"));
        assert(f.RegisteredSnapshots() == 0U);
        ExpectError(f.Run(f.a, cached_statement), "CONFLICT reason=history_limit");
        assert(f.a.transaction->bytes == 0U);
        ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
        ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(2));
    }
}

void TestPrivateChunkChecksSnapshotRegistration() {
    Fixture f({}, {}, 1U);
    constexpr auto batch = "SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n=3)";
    for (const bool promote : {true, false}) {
        for (const auto* statement : {"GET CHUNK 0 0 FROM t", batch, "SET AREA 0 0 TO 0 0 IN t n=3",
                 "DELETE BLOCKS 0 0 TO 1 0 FROM t"}) {
            (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n=1"));
            ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
            ExpectReply(f.Run(f.a, promote ? "SET BLOCK 0 0 IN t n=3" : batch), "_\r\n");
            if (promote) assert(ChunkHeaderOf(f.Run(f.a, "GET CHUNK 0 0 FROM t")).flags == chunkdb::kChunkFormPrivate);
            assert(f.a.transaction->tables.at("t").writes.size() == 1U);
            (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n=2"));
            assert(f.RegisteredSnapshots() == 0U);
            ExpectError(f.Run(f.a, statement), "CONFLICT reason=history_limit");
            assert(f.a.transaction->bytes == 0U && f.a.transaction->budget->bytes.load() == 0U);
            ExpectError(f.Run(f.a, "PING"), "CONFLICT reason=history_limit");
            if (promote) ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=history_limit");
            else ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
            assert(!f.a.transaction);
            ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(2));
        }
    }
}

void TestFirstWriteThenDelete() {
    Fixture f;
    for (const int promotion : {0, 1, 2}) {
        const auto chunk = std::to_string(promotion);
        const auto block = std::to_string(promotion * 4);
        const auto get = "GET CHUNK " + chunk + " 0 FROM t";
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK " + block + " 0 IN t n = 1"), "_\r\n");
        if (promotion == 1) assert(ChunkHeaderOf(f.Run(f.a, get)).flags == chunkdb::kChunkFormPrivate);
        ExpectReply(f.Run(f.a, "DELETE BLOCK " + block + " 0 FROM t"), "_\r\n");
        if (promotion == 2) assert(ChunkHeaderOf(f.Run(f.a, get)).flags == chunkdb::kChunkFormPrivate);
        const auto committed = VersionOf(f.Run(f.a, "COMMIT"));
        assert(ChunkVersionOf(f.Run(f.b, get)) == committed);
        ExpectReply(f.Run(f.b, "GET BLOCK " + block + " 0 FROM t"), "_\r\n");
    }
}

void TestRollbackAndStatements() {
    Fixture f;
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    ExpectError(f.Run(f.a, "COMMIT"), "INVALID_ARGUMENT no transaction is open");
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectError(f.Run(f.a, "BEGIN"), "INVALID_ARGUMENT a transaction is already open");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.a, "DELETE BLOCK 0 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 4"), "_\r\n");

    // Refused statements leave the transaction open.
    ExpectError(f.Run(f.a, "CREATE TABLE x (n u8) CHUNK 4 x 4"), "INVALID_ARGUMENT inside a transaction");
    ExpectError(f.Run(f.a, "SCAN CHUNKS FROM t"), "INVALID_ARGUMENT inside a transaction");
    ExpectError(f.Run(f.a, "FLUSH WAL"), "INVALID_ARGUMENT inside a transaction");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), "_\r\n");
    ExpectError(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1 IF VERSION 3"), "INVALID_ARGUMENT IF VERSION is not used");
    ExpectError(f.Run(f.a, "SET BLOCK 1 1 IN t n = 70000"), "INVALID_ARGUMENT");
    ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
    assert(f.Run(f.a, "DESCRIBE t").rfind("%10\r\n", 0) == 0);
    assert(f.Run(f.a, "DESCRIBE other").rfind("%10\r\n", 0) == 0);
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(4));

    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
    assert(f.RegisteredSnapshots() == 0 && f.RegisteredSnapshots("other") == 0);

    // A closed connection rolls its transaction back.
    {
        chunkdb::SessionState c;
        assert(f.engine->Execute(c, "HELLO 3\r\n").rfind("%15\r\n", 0) == 0);
        ExpectReply(f.Run(c, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(c, "SET BLOCK 0 0 IN t n = 9"), "_\r\n");
        assert(f.RegisteredSnapshots() == 1 && f.RegisteredSnapshots("other") == 1);
    }
    assert(f.RegisteredSnapshots() == 0 && f.RegisteredSnapshots("other") == 0);
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
}

// SET CHUNK in a transaction replaces its copy; GET CHUNK reads it.
void TestChunkStatements() {
    Fixture f;
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    const std::string form = f.Run(f.b, "GET CHUNK 0 0 FROM t");
    const auto body = form.find("\r\n") + 2;
    const std::string bytes = form.substr(body, form.size() - body - 2);
    (void)VersionOf(f.Run(f.b, "SET BLOCK 1 0 IN t n = 2"));

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET CHUNK 0 0 IN t $1", Parameters{bytes}), "_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 1 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectError(f.Run(f.a, "SET CHUNK 0 0 IN t $1", Parameters{std::string("short")}), "");
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCK 1 0 FROM t"), "_\r\n");
}

// Expire only the chosen transaction, leaving time for setup and other sessions.
constexpr auto kDuration = chunkdb::txn_test::kTxnDuration;

void TestDurationLimit() {
    Fixture f(chunkdb::EngineConfig{.txn_max_duration = kDuration});
    for (const auto* begin : {"BEGIN", "BEGIN READ ONLY"}) {
        ExpectReply(f.Run(f.a, begin), "+OK\r\n");
        f.a.transaction->started -= kDuration;
        ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=duration");
        assert(!f.a.transaction && f.RegisteredSnapshots() == 0U);
        ExpectReply(f.Run(f.a, begin), "+OK\r\n");
        f.a.transaction->started -= kDuration;
        ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
        assert(!f.a.transaction);
    }
    // BEGIN alone holds no snapshot. PING is an executable statement and
    // checks the duration before capturing.
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    f.a.transaction->started -= kDuration;
    ExpectError(f.Run(f.a, "PING"), "CONFLICT reason=duration");
    ExpectError(f.Run(f.a, "BEGIN"), "CONFLICT reason=duration");
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=duration");
    // The limit counts from BEGIN.
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    f.a.transaction->started -= kDuration;
    ExpectError(f.Run(f.a, "GET BLOCK 0 0 FROM t"), "CONFLICT reason=duration");
    // Ended: every statement answers the conflict, and none runs outside
    // the transaction, until ROLLBACK or COMMIT closes it.
    ExpectError(f.Run(f.a, "SET BLOCK 0 0 IN t n = 9"), "CONFLICT reason=duration");
    ExpectError(f.Run(f.a, "PING"), "CONFLICT reason=duration");
    ExpectError(f.Run(f.a, "BEGIN"), "CONFLICT reason=duration");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
    assert(f.RegisteredSnapshots() == 0);
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    (void)VersionOf(f.Run(f.a, "SET BLOCK 0 0 IN t n = 2"));

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 3"), "_\r\n");
    f.a.transaction->started -= kDuration;
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=duration");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(2));
    assert(f.RegisteredSnapshots() == 0);

    // A session control past the limit ends the transaction but returns its
    // own reply; the statement after it gets the conflict, and controls keep
    // their own reply until ROLLBACK.
    auto controls = std::make_shared<chunkdb::SessionControlCallbacks>();
    controls->cancel = [](const auto&, auto) { return false; };
    f.a.connection_controls = controls;
    const std::string not_cancelled = "%1\r\n$9\r\ncancelled\r\n#f\r\n";
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(2));
    f.a.transaction->started -= kDuration;
    ExpectReply(f.Run(f.a, "CANCEL 999"), not_cancelled);
    assert(f.RegisteredSnapshots() == 0);
    ExpectError(f.Run(f.a, "PING"), "CONFLICT reason=duration");
    ExpectReply(f.Run(f.a, "CANCEL 999"), not_cancelled);
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
}


// --txn-total-bytes that holds one private copy of a chunk of t, not two.
chunkdb::EngineConfig OneCopyBudget(std::chrono::milliseconds duration = kDuration) {
    using chunkdb::SessionTransaction;
    constexpr auto vector_bytes = SessionTransaction::SnapshotTableBytes("t") + SessionTransaction::SnapshotTableBytes("other");
    return chunkdb::EngineConfig{.txn_max_duration = duration, .txn_total_bytes = 2U * vector_bytes + 50U};
}

// Counts the writes that found --txn-total-bytes full.
struct CountReclaims final : chunkdb::CommandEngineTestHook {
    int reclaims = 0;
    void Run(Point point, std::string_view) override {
        reclaims += point == Point::kBeforeTxnBudgetReclaim ? 1 : 0;
    }
};

// A transaction within its duration keeps its share of --txn-total-bytes,
// also with the largest duration.
void TestUnexpiredTransactionKeepsBudget() {
    Fixture f(OneCopyBudget(chunkdb::kMaxTxnDuration));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET CHUNK 0 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "GET CHUNK 1 0 FROM t"), "_\r\n");
    ExpectError(f.Run(f.b, "SET BLOCK 4 0 IN t n = 2"), "INVALID_ARGUMENT open transactions hold more than --txn-total-bytes");
    ExpectReply(f.Run(f.b, "ROLLBACK"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(1));
}

// A transaction past its duration stops holding --txn-total-bytes without
// waiting for its client.
void TestExpiredTransactionReleasesBudget() {
    Fixture f(OneCopyBudget());
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET CHUNK 0 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    // a sends nothing after its duration; b's write ends a's transaction.
    f.a.transaction->started -= kDuration;
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "GET CHUNK 1 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.b, "SET BLOCK 4 0 IN t n = 2"), "_\r\n");
    assert(f.RegisteredSnapshots() == 1);
    ExpectError(f.Run(f.a, "PING"), "CONFLICT reason=duration");
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=duration");
    ExpectReply(f.Run(f.b, "ROLLBACK"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
    assert(f.RegisteredSnapshots() == 0);

    // Any statement of the session past the duration ends its transaction,
    // before another write needs the bytes.
    CountReclaims hook;
    f.engine->SetHookForTests(&hook);
    for (const char* statement : {"PING", "DESCRIBE t", "BEGIN", "ACK 1"}) {
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "GET CHUNK 0 0 FROM t"), "_\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 3"), "_\r\n");
        f.a.transaction->started -= kDuration;
        ExpectError(f.Run(f.a, statement), "CONFLICT reason=duration");
        assert(f.RegisteredSnapshots() == 0);
        ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.b, "GET CHUNK 1 0 FROM t"), "_\r\n");
        ExpectReply(f.Run(f.b, "SET BLOCK 4 0 IN t n = 4"), "_\r\n");
        assert(hook.reclaims == 0);
        ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=duration");
        ExpectReply(f.Run(f.b, "ROLLBACK"), "+OK\r\n");
    }
    f.engine->SetHookForTests(nullptr);
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
}

void TestExpiredTransactionReleasesMessage() {
    constexpr std::chrono::seconds duration{60};
    Fixture f(OneCopyBudget(duration));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET CHUNK 0 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1 PUBLISH 'audit' 'staged'"), "_\r\n");
    assert(f.a.transaction && f.a.transaction->message);
    f.a.transaction->started -= duration;

    // The other session's write needs the private chunk budget and expires a.
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "GET CHUNK 1 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.b, "SET BLOCK 4 0 IN t n = 2"), "_\r\n");
    assert(f.a.transaction && f.a.transaction->aborted && !f.a.transaction->message);
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=duration");
    ExpectReply(f.Run(f.b, "ROLLBACK"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
}

// Chunk metadata and block writes of a three-dimensional table count toward
// --txn-total-bytes, and a transaction past its duration releases them too.
void TestExpiredDimensionalTransactionReleasesBudget() {
    using chunkdb::SessionTransaction;
    constexpr auto vector_bytes = SessionTransaction::SnapshotTableBytes("t") + SessionTransaction::SnapshotTableBytes("other") +
        SessionTransaction::SnapshotTableBytes("v");
    Fixture f(chunkdb::EngineConfig{.txn_max_duration = kDuration, .txn_total_bytes = 2U * vector_bytes + 300U});
    ExpectReply(f.Run(f.a, "CREATE TABLE v (n u8) CHUNK 2 x 2 x 2 CHUNK COLUMNS (note text(255) NULL)"), "+OK\r\n");
    const std::string note(200U, 'm');
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET CHUNK 0 0 1 IN v META note = '" + note + "'"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 2 IN v n = 1"), "_\r\n");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectError(f.Run(f.b, "SET CHUNK 1 0 1 IN v META note = '" + note + "'"),
        "INVALID_ARGUMENT open transactions hold more than --txn-total-bytes");
    ExpectReply(f.Run(f.b, "ROLLBACK"), "+OK\r\n");
    f.a.transaction->started -= kDuration;
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "SET CHUNK 1 0 1 IN v META note = '" + note + "'"), "_\r\n");
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=duration");
    (void)VersionOf(f.Run(f.b, "COMMIT"));
    const auto unwritten = f.Run(f.b, "GET CHUNK 0 0 1 FROM v");
    assert(unwritten.find(note) == std::string::npos);
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 2 FROM v"), "_\r\n");
    assert(f.Run(f.b, "GET CHUNK 1 0 1 FROM v").find(note) != std::string::npos);
}

// A session that closes, or runs a statement, while another session's write
// ends expired transactions: the write gets the bytes in every order, and
// the expired transaction applies nothing.
void TestExpiredTransactionEndsDuringSessionClose() {
    enum class Holder { kClosesFirst, kClosesConcurrently, kPingsConcurrently };
    struct OnReclaim final : chunkdb::CommandEngineTestHook {
        Holder mode{};
        CommandEngine* engine = nullptr;
        std::optional<chunkdb::SessionState>* holder = nullptr;
        std::thread other;
        std::string ping;
        void Run(Point point, std::string_view) override {
            if (point != Point::kBeforeTxnBudgetReclaim || !holder->has_value() || other.joinable()) return;
            switch (mode) {
                case Holder::kClosesFirst:
                    holder->reset();
                    break;
                case Holder::kClosesConcurrently:
                    other = std::thread([this] { holder->reset(); });
                    break;
                case Holder::kPingsConcurrently:
                    other = std::thread([this] { ping = engine->Execute(**holder, "PING\r\n"); });
                    break;
            }
        }
    };
    for (const Holder mode : {Holder::kClosesFirst, Holder::kClosesConcurrently, Holder::kPingsConcurrently}) {
        Fixture f(OneCopyBudget());
        std::optional<chunkdb::SessionState> holder(std::in_place);
        assert(f.engine->Execute(*holder, "HELLO 3\r\n").rfind("%15\r\n", 0) == 0);
        ExpectReply(f.Run(*holder, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(*holder, "GET CHUNK 0 0 FROM t"), "_\r\n");
        ExpectReply(f.Run(*holder, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
        holder->transaction->started -= kDuration;

        OnReclaim hook;
        hook.mode = mode;
        hook.engine = f.engine.get();
        hook.holder = &holder;
        f.engine->SetHookForTests(&hook);
        ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.b, "GET CHUNK 1 0 FROM t"), "_\r\n");
        ExpectReply(f.Run(f.b, "SET BLOCK 4 0 IN t n = 2"), "_\r\n");
        if (hook.other.joinable()) hook.other.join();
        f.engine->SetHookForTests(nullptr);
        if (mode == Holder::kPingsConcurrently) {
            ExpectError(hook.ping, "CONFLICT reason=duration");
            ExpectError(f.Run(*holder, "COMMIT"), "CONFLICT reason=duration");
        }
        assert(mode == Holder::kPingsConcurrently || !holder.has_value());
        ExpectReply(f.Run(f.b, "ROLLBACK"), "+OK\r\n");
        ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
        assert(f.RegisteredSnapshots() == 0);
    }
}

void TestByteAndChunkLimits() {
    // A 4x4 chunk of u16 is 32 bytes of values, 2 of validity and 2 of
    // presence: two copies fit in 100 bytes, three do not.
    using chunkdb::SessionTransaction;
    constexpr auto vector_bytes = SessionTransaction::SnapshotTableBytes("t") + SessionTransaction::SnapshotTableBytes("other");
    Fixture f(chunkdb::EngineConfig{
        .txn_max_duration = chunkdb::txn_test::kTxnDuration, .txn_max_bytes = vector_bytes + 100U});
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET CHUNK 0 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET CHUNK 1 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 4 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET CHUNK 2 0 FROM t"), "_\r\n");
    ExpectError(f.Run(f.a, "SET BLOCK 8 0 IN t n = 1"), "INVALID_ARGUMENT the transaction would take");
    // The transaction stays open, without the refused write.
    ExpectReply(f.Run(f.a, "GET BLOCK 8 0 FROM t"), "_\r\n");
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCK 4 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.b, "GET BLOCK 8 0 FROM t"), "_\r\n");

    Fixture g;
    ExpectReply(g.Run(g.a, "BEGIN"), "+OK\r\n");
    for (std::size_t i = 0; i < chunkdb::kMaxTxnWrittenChunks; ++i) {
        ExpectReply(g.Run(g.a, "SET BLOCK " + std::to_string(i * 4) + " 0 IN t n = 1"), "_\r\n");
    }
    ExpectError(
        g.Run(g.a, "SET BLOCK " + std::to_string(chunkdb::kMaxTxnWrittenChunks * 4) + " 0 IN t n = 1"),
        "INVALID_ARGUMENT a transaction writes at most");
    ExpectReply(g.Run(g.a, "SET BLOCK 1 1 IN t n = 2"), "_\r\n");
    if constexpr (!chunkdb::txn_test::kThreadSanitizer) {
        const auto version = VersionOf(g.Run(g.a, "COMMIT"));
        for (std::size_t i = 0; i < chunkdb::kMaxTxnWrittenChunks; ++i) {
            ExpectReply(g.Run(g.b, "GET BLOCK " + std::to_string(i * 4) + " 0 FROM t"), Value(1));
            assert(ChunkVersionOf(g.Run(g.b, "GET CHUNK " + std::to_string(i) + " 0 FROM t")) == version);
        }
        ExpectReply(g.Run(g.b, "GET BLOCK 1 1 FROM t"), Value(2));
        ExpectReply(
            g.Run(g.b, "GET BLOCK " + std::to_string(chunkdb::kMaxTxnWrittenChunks * 4) + " 0 FROM t"), "_\r\n");
        assert(g.RegisteredSnapshots() == 0);
        std::printf("txn engine full-size commit passed (%zu written chunks)\n", chunkdb::kMaxTxnWrittenChunks);
        return;
    }
    // Check the saturated write set through its private copies, then roll
    // it back under TSan; keep commits within its detector's lock capacity.
    for (std::size_t i = 0; i < chunkdb::kMaxTxnWrittenChunks; ++i) {
        ExpectReply(g.Run(g.a, "GET BLOCK " + std::to_string(i * 4) + " 0 FROM t"), Value(1));
        ExpectReply(g.Run(g.b, "GET BLOCK " + std::to_string(i * 4) + " 0 FROM t"), "_\r\n");
    }
    ExpectReply(g.Run(g.a, "GET BLOCK 1 1 FROM t"), Value(2));
    ExpectReply(
        g.Run(g.a, "GET BLOCK " + std::to_string(chunkdb::kMaxTxnWrittenChunks * 4) + " 0 FROM t"), "_\r\n");
    ExpectReply(g.Run(g.a, "ROLLBACK"), "+OK\r\n");
    assert(g.RegisteredSnapshots() == 0);
    ExpectReply(g.Run(g.b, "GET BLOCK 1 1 FROM t"), "_\r\n");
    // The refused statement and rollback did not retain the write budget.
    ExpectReply(g.Run(g.a, "BEGIN"), "+OK\r\n");
    ExpectReply(g.Run(g.a, "SET BLOCK 1 1 IN t n = 2"), "_\r\n");
    (void)VersionOf(g.Run(g.a, "COMMIT"));
    ExpectReply(g.Run(g.b, "GET BLOCK 1 1 FROM t"), Value(2));
    std::puts("txn engine TSan limit cases passed");
}

void TestBlockBatchPreflightsChunkBytes() {
    Fixture f(chunkdb::EngineConfig{.txn_max_duration = chunkdb::txn_test::kTxnDuration, .txn_max_bytes = 1048576U});
    ExpectReply(f.Run(f.a, "CREATE TABLE wide (n u64) CHUNK 1024 x 1024"), "+OK\r\n");
    const auto loaded = [&] {
        const auto lease = f.catalog->Require("wide")->Acquire();
        return lease->store().ApproxLoadedChunkCount();
    };
    assert(loaded() == 0U);
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
    const auto snapshot_bytes = f.a.transaction->bytes;
    ExpectError(f.Run(f.a, "SET CHUNK 0 0 IN wide BLOCKS (SET 0 0 n=1)"), "INVALID_ARGUMENT --txn-max-bytes");
    assert(loaded() == 0U && f.a.transaction->tables.at("wide").writes.empty() &&
           f.a.transaction->bytes == snapshot_bytes);
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
}

void TestBlockBatchDecidesAfterValidation() {
    using namespace chunkdb;
    Fixture f(OneCopyBudget(std::chrono::seconds(30)));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
    const auto snapshot_bytes = f.a.transaction->bytes;
    const auto& writes = f.a.transaction->tables.at("t").writes;
    {
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        const ScopedStatementControl active(&control);
        ExpectError(f.Run(f.a, "SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n=1), (SET 1 0 n=2,n=3)"), "INVALID_ARGUMENT given twice");
        // The valid first edit was applied to a working copy. The error in
        // the second edit occurred while the statement was still cancellable.
        assert(control.phase() == StatementControl::Phase::kRunning && writes.empty());
        assert(!control.Complete());
    }
    {
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        const ScopedStatementControl active(&control);
        bool decided = false;
        const ScopedDecisionHook stop([&] {
            assert(writes.empty() && !f.a.transaction->message);
            assert(control.RequestStop(StatementStopReason::kCancelled));
        }, decided);
        ExpectError(f.Run(f.a, "SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n=1), (SET 1 0 n=2) PUBLISH 'audit' 'staged'"),
            "CANCELLED applied=false");
        assert(!decided && control.Complete() == StatementStopReason::kCancelled);
    }
    assert(writes.empty() && f.a.transaction->bytes == snapshot_bytes && !f.a.transaction->message);
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n=3)"), "_\r\n");
    ExpectReply(f.Run(f.b, "ROLLBACK"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
}

void TestBlockBatchUsesStagedBlockRows() {
    Fixture f;
    ExpectReply(f.Run(f.a, "CREATE TABLE p (n u8, note text(8) NULL) CHUNK 2 x 2"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN p n=1, note='keep'"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 2 0 IN p n=2, note='read'"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCKS (2 0) FROM p WITH VERSION"), "*1\r\n*2\r\n_\r\n*2\r\n:2\r\n$4\r\nread\r\n");
    ExpectReply(f.Run(f.a, "SET CHUNK 0 0 IN p BLOCKS (SET 1 0 n=3)"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCKS (0 0), (1 0) FROM p"), "*2\r\n*2\r\n:1\r\n$4\r\nkeep\r\n*2\r\n:3\r\n_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCKS (0 0) FROM other"), "*1\r\n_\r\n");
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCKS (0 0), (1 0), (2 0) FROM p COLUMNS n"),
        "*3\r\n*1\r\n:1\r\n*1\r\n:3\r\n*1\r\n:2\r\n");
}

// ALTER TABLE or DROP TABLE during a transaction ends it with CONFLICT.
void TestTableChanged() {
    Fixture f;
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.b, "ALTER TABLE t ADD COLUMN m u8 NULL"), "+OK\r\n");
    ExpectError(f.Run(f.a, "GET BLOCK 0 0 FROM t"), "CONFLICT reason=table_changed");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
    // COMMIT of an ended transaction answers the conflict and closes it.
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=table_changed");

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.b, "DROP TABLE t"), "+OK\r\n");
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=table_changed");
}

void TestCrossTableCommit() {
    Fixture f;
    ExpectReply(f.Run(f.b, "CREATE TABLE spare (n u16) CHUNK 4 x 4"), "+OK\r\n");
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 2"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN other n = 7"));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(2));
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), Value(7));
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 9"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN other n = n + 1"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(9));
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), Value(8));
    assert(Contains(f.Run(f.a, "AGGREGATE CHUNK 0 0 FROM other SUM(n)"), "$6\r\nsum(n)\r\n:8\r\n"));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM other"), Value(7));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(2));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 4 0 IN other n = 8"));
    ExpectReply(f.Run(f.b, "DROP TABLE spare"), "+OK\r\n");
    const auto result = f.Run(f.a, "COMMIT");
    assert(result.starts_with("%2\r\n$3\r\ntxn\r\n:1\r\n$8\r\nversions\r\n%2\r\n"));
    assert(Contains(result, "$1\r\nt\r\n:" + std::to_string(ChunkVersionOf(f.Run(f.b, "GET CHUNK 0 0 FROM t"))) + "\r\n"));
    assert(Contains(result, "$5\r\nother\r\n:" + std::to_string(ChunkVersionOf(f.Run(f.b, "GET CHUNK 0 0 FROM other"))) + "\r\n"));
    assert(Contains(f.Run(f.b, "SHOW STATUS"), "$3\r\ntxn\r\n:1\r\n"));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(9));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM other"), Value(8));
    assert(f.RegisteredSnapshots() == 0 && f.RegisteredSnapshots("other") == 0);
}

void TestGroupReadDependency() {
    Fixture f;
    ExpectReply(f.Run(f.b, "CREATE TABLE source (n u8) CHUNK 1 x 1"), "+OK\r\n");
    const auto stage = [&] {
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 4 0 IN t n = 2"), "_\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN other n = 3"), "_\r\n");
        ExpectReply(f.Run(f.a, "SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n=1)"), "_\r\n");
    };
    stage();
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN source n = 7"));
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM source"), "_\r\n");
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=chunk_changed");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.b, "GET BLOCK 4 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM other"), "_\r\n");

    stage();
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM source"), Value(7));
    const auto result = f.Run(f.a, "COMMIT");
    assert(result.starts_with("%2\r\n$3\r\ntxn\r\n:1\r\n$8\r\nversions\r\n%2\r\n"));
    assert(!Contains(result, "source"));
    const auto first = ChunkVersionOf(f.Run(f.b, "GET CHUNK 0 0 FROM t"));
    assert(first == ChunkVersionOf(f.Run(f.b, "GET CHUNK 1 0 FROM t")));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM other"), Value(3));
}

void TestGroupConflictsAndRollback() {
    Fixture f;
    ExpectReply(f.Run(f.b, "ENABLE FEATURE 'secondary_indexes'"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "CREATE INDEX by_n ON t (n)"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "CREATE INDEX by_n ON other (n)"), "+OK\r\n");
    const auto stage = [&] {
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN other n = 2"), "_\r\n");
    };
    stage();
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN other n = 3"));
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=chunk_changed");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM other"), Value(3));
    stage();
    {
        chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_TXN_APPEND_FAIL_AT", "1");
        ExpectError(f.Run(f.a, "COMMIT"), "INTERNAL");
    }
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM other"), Value(3));
    stage();
    (void)VersionOf(f.Run(f.b, "SET BLOCK 1 0 IN other n = 4"));
    assert(Contains(f.Run(f.a, "COMMIT"), "$3\r\ntxn\r\n:2\r\n"));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM other"), Value(2));
    ExpectReply(f.Run(f.b, "GET BLOCK 1 0 FROM other"), Value(4));
    assert(f.Run(f.b, "GET BLOCKS FROM t WHERE n = 1").starts_with("%3\r\n$4\r\nrows\r\n*1\r\n"));
    assert(f.Run(f.b, "GET BLOCKS FROM other WHERE n = 2").starts_with("%3\r\n$4\r\nrows\r\n*1\r\n"));

    stage();
    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");
    ExpectReply(f.Run(f.a, "BEGIN TAG $1", {std::string("audit")}), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1 PUBLISH 'audit' 'update'"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN other n = 2"), "_\r\n");
    const auto published = f.Run(f.a, "COMMIT");
    assert(Contains(published, "$3\r\ntxn\r\n:3\r\n"));
    assert(Contains(published, "$1\r\nt\r\n:"));
    assert(Contains(published, "$5\r\nother\r\n_\r\n"));
}

// Staged writes hold nothing against DDL: a catalog change on any used table
// goes first, and COMMIT applies no part of the group.
void TestStagedGroupDdl() {
    struct Case { const char* statement; const char* survivor; };
    for (const auto& item : {Case{"DROP TABLE other", "t"}, Case{"SWAP TABLES spare, other", "t"},
             Case{"ALTER TABLE t RENAME TO moved", "other"}, Case{"DROP TABLE dependency", "t"}}) {
        Fixture f;
        ExpectReply(f.Run(f.b, "CREATE TABLE spare (n u16) CHUNK 4 x 4"), "+OK\r\n");
        ExpectReply(f.Run(f.b, "CREATE TABLE dependency (n u16) CHUNK 4 x 4"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM dependency"), "_\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN other n = 2"), "_\r\n");
        ExpectReply(f.Run(f.b, item.statement), "+OK\r\n");
        ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=table_changed");
        ExpectReply(f.Run(f.b, std::string("GET BLOCK 0 0 FROM ") + item.survivor), "_\r\n");
        assert(!Contains(f.Run(f.b, "SHOW STATUS"), "$3\r\ntxn\r\n"));
    }
    Fixture f({}, chunkdb::QueryLimits{.txn_max_written_chunks = 1U});
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectError(f.Run(f.a, "SET BLOCK 0 0 IN other n = 2"), "INVALID_ARGUMENT a transaction writes at most 1 chunks");
    (void)VersionOf(f.Run(f.a, "COMMIT"));
}

// The hook runs after every GROUP frame is in its WAL and before the decision
// is published. A feed reader that has not seen the new chunk and a read-only
// catalog must both start beside this commit.
void TestReadersInGroupWindow() {
    Fixture f;
    ExpectReply(f.Run(f.b, "CREATE SLOT 's' ON t"), "+OK\r\n");
    const auto table = f.catalog->Require("t");
    const auto position = chunkdb::FeedSlotTestAccess::GetStatus(*table, "s").position;
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN other n = 2"), "_\r\n");
    bool observed = false;
    bool entered = false;
    {
        chunkdb::ScopedDecisionHook window([&] {
            (void)chunkdb::FeedSlotTestAccess::CompletedPrefix(*table, "s", position);
            chunkdb::CatalogConfig config;
            config.data_dir = f.catalog->data_dir();
            config.access_mode = chunkdb::AccessMode::kReadOnly;
            const chunkdb::TableCatalog reader(config);
            observed = reader.TableCount() == 2U;
        }, entered);
        assert(f.Run(f.a, "COMMIT").starts_with("%2\r\n"));
    }
    assert(observed && entered);
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM other"), Value(2));
}

// Every push of a cross-table commit names the transaction and its changed
// tables, also when a slot reads it back from the WAL after a restart.
void TestGroupFeedIdentity() {
    using namespace std::chrono_literals;
    chunkdb::test::ScopedTempDir dir("chunkdb-txn-group-feed");
    chunkdb::CatalogConfig config;
    config.data_dir = dir.path();
    std::string live;
    chunkdb::FeedPosition start;
    chunkdb::CommitTxn expected;
    {
        const auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
        CommandEngine engine(chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = chunkdb::txn_test::kTxnDuration}, catalog);
        chunkdb::SessionState session;
        const auto run = [&](const std::string& line) { return engine.Execute(session, line + "\r\n"); };
        assert(run("HELLO 3").starts_with("%"));
        for (const auto* statement : {"CREATE TABLE b (n u8) CHUNK 2 x 2", "CREATE TABLE a (n u8) CHUNK 2 x 2",
                "CREATE TABLE c (n u8) CHUNK 2 x 2", "CREATE SLOT 's' ON a"}) ExpectReply(run(statement), "+OK\r\n");
        const auto a = catalog->Require("a");
        const auto b = catalog->Require("b");
        expected = {.id = 1U, .tables = {{"a", a->store_id()}, {"b", b->store_id()}}};
        start = chunkdb::FeedSlotTestAccess::GetStatus(*a, "s").position;
        const auto rows = a->SubscribeFeed();
        const auto forms = a->SubscribeFeed(chunkdb::FeedOptions{.chunks = true});
        const auto other = b->SubscribeFeed();
        const auto replica = b->SubscribeFeed(chunkdb::FeedOptions{.replication = true});
        ExpectReply(run("BEGIN"), "+OK\r\n");
        ExpectReply(run("GET BLOCK 0 0 FROM c"), "_\r\n");
        ExpectReply(run("SET BLOCK 0 0 IN a n = 1"), "_\r\n");
        // Several chunks: the replay below must not follow the order in which
        // the file system lists their WALs.
        for (const auto* x : {"14", "2", "10", "6", "4", "12", "8"})
            ExpectReply(run(std::string("SET BLOCK ") + x + " 0 IN a n = 2"), "_\r\n");
        ExpectReply(run("SET BLOCK 0 0 IN b n = 3"), "_\r\n");
        assert(run("COMMIT").starts_with("%2\r\n$3\r\ntxn\r\n:1\r\n"));
        std::string tables = "*2\r\n";
        for (const auto& table : expected.tables)
            tables += "*2\r\n$1\r\n" + table.name + "\r\n$32\r\n" + chunkdb::StoreIdHex(table.epoch) + "\r\n";
        const auto change = rows->Next(10s);
        assert(change && change->txn && *change->txn == expected && change->protocol_frame);
        live = *change->protocol_frame;
        assert(live.starts_with(">12\r\n$6\r\nchange\r\n") && live.ends_with("_\r\n:1\r\n*0\r\n*0\r\n" + tables));
        const auto chunks = forms->Next(10s);
        assert(chunks && chunks->protocol_frame->starts_with(">11\r\n$6\r\nchunks\r\n") &&
            chunks->protocol_frame->ends_with("_\r\n:1\r\n*0\r\n" + tables));
        const auto partner = other->Next(10s);
        assert(partner && partner->txn && *partner->txn == expected);
        const auto replicated = replica->Next(10s);
        assert(replicated && replicated->protocol_frame->starts_with(">10\r\n$11\r\nreplication\r\n") &&
            replicated->protocol_frame->ends_with("_\r\n:1\r\n" + tables));

        // A member whose writes change nothing is not waited for.
        ExpectReply(run("BEGIN"), "+OK\r\n");
        ExpectReply(run("SET BLOCK 0 0 IN a n = 4"), "_\r\n");
        ExpectReply(run("SET BLOCK 0 0 IN b n = 3"), "_\r\n");
        assert(run("COMMIT").starts_with("%2\r\n$3\r\ntxn\r\n:2\r\n"));
        const auto alone = rows->Next(10s);
        assert(alone && alone->txn && alone->txn->id == 2U && alone->txn->tables.size() == 1U &&
            alone->txn->tables.front() == expected.tables.front());
        (void)VersionOf(run("SET BLOCK 0 0 IN a n = 5"));
        const auto single = rows->Next(10s);
        assert(single && !single->txn && single->protocol_frame->starts_with(">10\r\n") &&
            single->protocol_frame->ends_with("_\r\n_\r\n*0\r\n"));
        chunkdb::FeedSlotTestAccess::Sync(*a);
    }
    const auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
    auto reader = catalog->Require("a")->ReadFeedArchive(start);
    const auto replayed = reader.Next();
    assert(replayed && replayed->txn && *replayed->txn == expected);
    ExpectReply(*replayed->protocol_frame, live);
    const auto alone = reader.Next();
    assert(alone && alone->txn && alone->txn->id == 2U);
    const auto single = reader.Next();
    assert(single && !single->txn && !reader.Next());
}

// The live feed packs the rows of one chunk with one fixed column. Its frame
// names the transaction as a typed entry and the archive do, and the budget
// holds the table list.
void TestPackedGroupFeed() {
    using namespace std::chrono_literals;
    chunkdb::test::ScopedTempDir dir("chunkdb-txn-packed-feed");
    chunkdb::CatalogConfig config;
    config.data_dir = dir.path();
    std::string live;
    chunkdb::FeedPosition start;
    {
        const auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
        CommandEngine engine(chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = chunkdb::txn_test::kTxnDuration}, catalog);
        chunkdb::SessionState session;
        const auto run = [&](const std::string& line) { return engine.Execute(session, line + "\r\n"); };
        assert(run("HELLO 3").starts_with("%"));
        for (const auto* statement : {"CREATE TABLE a (n i16) CHUNK 2 x 2", "CREATE TABLE b (n i16) CHUNK 2 x 2",
                "CREATE SLOT 's' ON a"}) ExpectReply(run(statement), "+OK\r\n");
        const auto a = catalog->Require("a");
        start = chunkdb::FeedSlotTestAccess::GetStatus(*a, "s").position;
        const auto rows = a->SubscribeFeed();
        ExpectReply(run("BEGIN"), "+OK\r\n");
        for (const auto* statement : {"SET BLOCK 0 0 IN a n = -5", "SET BLOCK 1 1 IN a n = 300", "SET BLOCK 0 0 IN b n = 7"})
            ExpectReply(run(statement), "_\r\n");
        assert(run("COMMIT").starts_with("%2\r\n"));
        const auto change = rows->Next(10s);
        assert(change && change->protocol_frame && change->txn && change->txn->tables.size() == 2U && change->blocks.size() == 2U);
        live = *change->protocol_frame;
        assert(live.starts_with(">12\r\n$6\r\nchange\r\n"));
        ExpectReply(chunkdb::EncodeFeedEntry(*change), live);

        const chunkdb::FeedEntry named = *change;
        auto unnamed = named;
        unnamed.txn.reset();
        assert(chunkdb::FeedEntryRetainedBytes(named) ==
            chunkdb::FeedEntryRetainedBytes(unnamed) + chunkdb::CommitTxnRetainedBytes(*change->txn));
        const auto typed = chunkdb::FeedEntryRetainedBytes(*change);
        assert(chunkdb::FeedTestAccess::LiveEntryBytes(*change) > typed && chunkdb::FeedTestAccess::BufferedBytes(*a) >= typed);
        chunkdb::FeedSlotTestAccess::Sync(*a);
    }
    const auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
    auto reader = catalog->Require("a")->ReadFeedArchive(start);
    const auto replayed = reader.Next();
    assert(replayed && replayed->protocol_frame);
    ExpectReply(*replayed->protocol_frame, live);
    assert(!reader.Next());
}

// An ID leaves the feed as it is: a commit over two tables names its
// transaction, and a one-table commit names none although it has a txn.
void TestGroupFeedIdentityWithId() {
    using namespace std::chrono_literals;
    chunkdb::test::ScopedTempDir dir("chunkdb-txn-id-group-feed");
    chunkdb::CatalogConfig config;
    config.data_dir = dir.path();
    chunkdb::FeedPosition start;
    std::vector<std::string> live;
    {
        const auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
        CommandEngine engine(chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = chunkdb::txn_test::kTxnDuration}, catalog);
        chunkdb::SessionState session;
        const auto run = [&](const std::string& line, const Parameters& parameters = {}) {
            return engine.Execute(session, line + "\r\n", parameters);
        };
        assert(run("HELLO 3").starts_with("%"));
        for (const auto* statement : {"CREATE TABLE b (n u8) CHUNK 2 x 2", "CREATE TABLE a (n u8) CHUNK 2 x 2",
                "CREATE SLOT 's' ON a"}) ExpectReply(run(statement), "+OK\r\n");
        const auto a = catalog->Require("a");
        const auto b = catalog->Require("b");
        const std::vector<chunkdb::CommitTxnTable> both{{"a", a->store_id()}, {"b", b->store_id()}};
        start = chunkdb::FeedSlotTestAccess::GetStatus(*a, "s").position;
        const auto rows = a->SubscribeFeed();
        const auto replica = a->SubscribeFeed(chunkdb::FeedOptions{.replication = true});
        const auto other = b->SubscribeFeed();
        const auto next = [&] {
            auto change = rows->Next(10s);
            assert(change && change->protocol_frame);
            live.push_back(*change->protocol_frame);
            return change;
        };
        const auto commit = [&](const std::string& id, const std::vector<std::string>& writes) {
            ExpectReply(run("BEGIN ID $1", {id}), "+OK\r\n");
            for (const auto& write : writes) ExpectReply(run(write), "_\r\n");
            return run("COMMIT");
        };
        const std::vector<std::string> writes{"SET BLOCK 0 0 IN a n = 1", "SET BLOCK 0 0 IN b n = 2"};
        const auto group = commit("group", writes);
        assert(group.starts_with("%2\r\n$3\r\ntxn\r\n:1\r\n"));
        const chunkdb::CommitTxn expected{.id = 1U, .tables = both};
        const auto change = next();
        const auto partner = other->Next(10s);
        assert(change->txn && *change->txn == expected && partner && partner->txn && *partner->txn == expected);
        (void)replica->Next(10s);
        // The repeat writes nothing, so the next push is the next commit's.
        ExpectReply(commit("group", writes), group);

        const auto no_transaction = [&] {
            const auto single = next();
            assert(!single->txn && single->protocol_frame->starts_with(">10\r\n") &&
                single->protocol_frame->ends_with("_\r\n_\r\n*0\r\n"));
            const auto replicated = replica->Next(10s);
            assert(replicated && replicated->position == single->position &&
                replicated->protocol_frame->ends_with("_\r\n_\r\n_\r\n"));
        };
        (void)VersionOf(run("SET BLOCK 0 0 IN a n = 3 ID $1", {"write"}));
        no_transaction();
        assert(commit("one", {"SET BLOCK 0 0 IN a n = 4"}).starts_with("%2\r\n$3\r\ntxn\r\n:3\r\n"));
        no_transaction();

        // Nothing changed: the last table in epoch order carries the commit.
        assert(commit("same", {"SET BLOCK 0 0 IN a n = 4", "SET BLOCK 0 0 IN b n = 2"}).starts_with("%2\r\n$3\r\ntxn\r\n:4\r\n"));
        const bool on_a = b->store_id() < a->store_id();
        const auto unchanged = on_a ? next() : other->Next(10s);
        assert(unchanged && unchanged->blocks.empty() && unchanged->txn && unchanged->txn->id == 4U &&
            unchanged->txn->tables == std::vector<chunkdb::CommitTxnTable>{both[on_a ? 0U : 1U]});
        chunkdb::FeedSlotTestAccess::Sync(*a);
    }
    const auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
    auto reader = catalog->Require("a")->ReadFeedArchive(start);
    for (const auto& frame : live) {
        const auto replayed = reader.Next();
        assert(replayed && *replayed->protocol_frame == frame);
    }
    assert(!reader.Next());
}

void TestGroupCommitWhileArchiving() {
    chunkdb::test::ScopedTempDir dir("chunkdb-txn-group-archive");
    chunkdb::CatalogConfig config;
    config.data_dir = dir.path() / "data";
    config.wal_archive.directory = dir.path() / "archive";
    config.wal_archive.interval = std::chrono::hours(24);
    const auto catalog = std::make_shared<chunkdb::TableCatalog>(config);
    CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
    chunkdb::SessionState session;
    const auto run = [&](const std::string& line) { return engine.Execute(session, line + "\r\n"); };
    assert(run("HELLO 3").starts_with("%"));
    ExpectReply(run("CREATE TABLE a (n u8) CHUNK 1 x 1"), "+OK\r\n");
    ExpectReply(run("CREATE TABLE b (n u8) CHUNK 1 x 1"), "+OK\r\n");
    ExpectReply(run("BEGIN"), "+OK\r\n");
    ExpectReply(run("SET BLOCK 0 0 IN a n = 1"), "_\r\n");
    ExpectReply(run("SET BLOCK 0 0 IN b n = 2"), "_\r\n");
    assert(run("COMMIT").starts_with("%2\r\n$3\r\ntxn\r\n:1\r\n"));
    ExpectReply(run("GET BLOCK 0 0 FROM a"), Value(1));
    ExpectReply(run("GET BLOCK 0 0 FROM b"), Value(2));
    catalog->RunArchivePass();
    assert(!catalog->ArchiveStatus()->error);
    ExpectReply(run("GET BLOCK 0 0 FROM b"), Value(2));

    // The archive holds the results of request IDs too.
    const Parameters id{"first"};
    ExpectReply(engine.Execute(session, "BEGIN ID $1\r\n", id), "+OK\r\n");
    ExpectReply(run("SET BLOCK 0 0 IN a n = 3"), "_\r\n");
    ExpectReply(run("SET BLOCK 0 0 IN b n = 4"), "_\r\n");
    assert(run("COMMIT").starts_with("%2\r\n$3\r\ntxn\r\n:2\r\n"));
    ExpectReply(run("GET BLOCK 0 0 FROM a"), Value(3));
    ExpectReply(run("GET BLOCK 0 0 FROM b"), Value(4));
    catalog->RunArchivePass();
    assert(!catalog->ArchiveStatus()->error && catalog->ArchiveStatus()->last_txn == 2U);
}

void TestCrossTableBlockDependencies() {
    Fixture f;
    const auto writer = f.catalog->Require("t");
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN other n = 7"));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), Value(7));
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 9"), "_\r\n");
    (void)VersionOf(f.Run(f.b, "SET BLOCK 1 0 IN other n = 8"));
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(9));
    ExpectReply(f.Run(f.b, "GET BLOCK 1 0 FROM other"), Value(8));
    assert(writer->Acquire()->store().CoordinateStats().present_blocks == 1U);

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), Value(7));
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 10"), "_\r\n");
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN other n = 11"));
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=chunk_changed");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(9));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM other"), Value(11));
    assert(writer->Acquire()->store().CoordinateStats().present_blocks == 1U);
}

void TestLateReadConflicts() {
    for (const bool describe : {false, true}) {
        Fixture f;
        (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN other n = 1"));
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        assert(f.RegisteredSnapshots("other") == 0U);
        if (describe) assert(f.Run(f.a, "DESCRIBE t").starts_with("%"));
        else ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
        assert(f.RegisteredSnapshots("other") == 1U);
        // A later first read uses the original cut, even for an absent chunk.
        (void)VersionOf(f.Run(f.b, std::string("SET BLOCK ") + (describe ? "4" : "0") + " 0 IN other n = 2"));
        if (describe) ExpectReply(f.Run(f.a, "GET AREA 1 0 TO 1 0 FROM other"), "*0\r\n");
        else ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), Value(1));
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 3"), "_\r\n");
        ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=chunk_changed");
        ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
        assert(f.RegisteredSnapshots() == 0 && f.RegisteredSnapshots("other") == 0);
    }
}

void TestCrossTableReadLimit() {
    Fixture f({.txn_max_duration = chunkdb::txn_test::kTxnDuration}, chunkdb::QueryLimits{.txn_max_read_chunks = 1U});
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), "_\r\n");
    const auto cold = f.catalog->Require("t")->Acquire();
    assert(!cold->store().IsChunkLoadedForTests(0, 0));
    assert(!cold->store().IsChunkLoadedForTests(1, 0));
    ExpectError(f.Run(f.a, "GET BLOCK 0 0 FROM t"), "INVALID_ARGUMENT a transaction reads at most 1 chunks");
    ExpectError(f.Run(f.a, "GET CHUNK 1 0 FROM t"), "INVALID_ARGUMENT a transaction reads at most 1 chunks");
    assert(!cold->store().IsChunkLoadedForTests(0, 0));
    assert(!cold->store().IsChunkLoadedForTests(1, 0));
    assert(f.a.transaction->tables.at("t").read_set.empty());
    ExpectReply(f.Run(f.a, "GET BLOCK 1 0 FROM other"), "_\r\n");
    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");
}

void TestReadRelatedChunksAtOneCut() {
    Fixture f(chunkdb::EngineConfig{.txn_max_duration = chunkdb::txn_test::kTxnDuration},
        chunkdb::QueryLimits{.txn_max_read_chunks = 1U});
    chunkdb::SessionState entities_writer;
    assert(f.Run(entities_writer, "HELLO 3").starts_with('%'));
    ExpectReply(f.Run(f.b, "CREATE TABLE terrain (height i16) CHUNK 4 x 4"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "CREATE TABLE entities (units u16) CHUNK 4 x 4"), "+OK\r\n");
    constexpr auto terrain_read = "GET CHUNK 1 -1 FROM terrain";
    constexpr auto entities_read = "GET CHUNK 1 -1 FROM entities";
    const auto set_terrain = [&](int height) {
        return VersionOf(f.Run(f.b, "SET BLOCK 4 -4 IN terrain height = " + std::to_string(height)));
    };
    const auto set_entities = [&](int units) {
        return VersionOf(f.Run(entities_writer, "SET BLOCK 4 -4 IN entities units = " + std::to_string(units)));
    };
    const auto terrain_version = set_terrain(10);
    const auto entities_version = set_entities(1);
    const auto terrain_before = f.Run(f.b, terrain_read);
    const auto entities_before = f.Run(entities_writer, entities_read);
    assert(ChunkVersionOf(terrain_before) == terrain_version);
    assert(ChunkVersionOf(entities_before) == entities_version);

    // Each pair is read while both writers run, ordered by their replies.
    // The second table's first access must use the same cut as the first.
    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    ExpectReply(f.Run(f.a, terrain_read), terrain_before);
    const auto terrain_next = set_terrain(20);
    const auto entities_next = set_entities(2);
    ExpectReply(f.Run(f.a, entities_read), entities_before);
    ExpectReply(f.Run(f.a, terrain_read), terrain_before);
    assert(f.a.transaction->tables.at("terrain").read_set.empty());
    assert(f.a.transaction->tables.at("entities").read_set.empty());
    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");

    // A cut between independent writes legitimately sees different rounds.
    const auto terrain_latest = set_terrain(30);
    assert(terrain_latest > terrain_next && entities_next > entities_version);
    const auto terrain_between = f.Run(f.b, terrain_read);
    const auto entities_between = f.Run(entities_writer, entities_read);
    assert(ChunkVersionOf(terrain_between) == terrain_latest);
    assert(ChunkVersionOf(entities_between) == entities_next);
    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    ExpectReply(f.Run(f.a, entities_read), entities_between);
    (void)set_entities(3);
    (void)set_terrain(40);
    ExpectReply(f.Run(f.a, terrain_read), terrain_between);
    ExpectReply(f.Run(f.a, entities_read), entities_between);
    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");
    assert(f.RegisteredSnapshots("terrain") == 0U && f.RegisteredSnapshots("entities") == 0U);

    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    assert(f.Run(f.a, terrain_read).starts_with('$'));
    f.a.transaction->started -= chunkdb::txn_test::kTxnDuration;
    ExpectError(f.Run(f.a, entities_read), "CONFLICT reason=duration");
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    assert(f.RegisteredSnapshots("terrain") == 0U && f.RegisteredSnapshots("entities") == 0U);
}

void TestCaptureRefusesImpossibleChunkPair() {
    Fixture f(chunkdb::EngineConfig{.txn_max_duration = chunkdb::txn_test::kTxnDuration});
    ExpectReply(f.Run(f.b, "CREATE TABLE spare (n u16 REQUIRED) CHUNK 4 x 4"), "+OK\r\n");
    std::array tables{f.catalog->Require("t"), f.catalog->Require("other"), f.catalog->Require("spare")};
    std::sort(tables.begin(), tables.end(), [](const auto& first, const auto& second) {
        return first->store_id() < second->store_id();
    });
    const auto& first = tables.front()->name();
    const auto& last = tables.back()->name();
    const auto write = [&](const std::string& table, int n) {
        return VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN " + table + " n = " + std::to_string(n)));
    };
    (void)write(first, 1);
    (void)write(last, 1);

    // The middle table pauses capture after the first sample and before the
    // last without holding either writer's history lock.
    const auto gate = tables[1]->Acquire();
    auto& store = gate->store();
    constexpr auto point = chunkdb::TxnPausePoint::kRegisterBeforePublish;
    store.ArmTxnPauseForTests(point);
    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    auto capture = std::async(std::launch::async, [&] { return f.Run(f.a, "PING"); });
    assert(store.WaitForTxnPauseForTests(point));
    // Updating the first table before the last makes (first old, last new)
    // impossible. A vector that samples independently would return that pair.
    const auto first_new = write(first, 2);
    const auto last_new = write(last, 2);
    store.ResumeTxnForTests(point);
    ExpectReply(capture.get(), "+PONG\r\n");

    const auto read_first = "GET CHUNK 0 0 FROM " + first;
    const auto read_last = "GET CHUNK 0 0 FROM " + last;
    assert(ChunkVersionOf(f.Run(f.a, read_last)) == last_new);
    ExpectError(f.Run(f.a, read_first), "CONFLICT reason=snapshot_busy");
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");

    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    assert(ChunkVersionOf(f.Run(f.a, read_first)) == first_new);
    assert(ChunkVersionOf(f.Run(f.a, read_last)) == last_new);
    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");
}

void TestDescribeRevisionIsInformational() {
    Fixture f;
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    assert(Contains(f.Run(f.a, "DESCRIBE other"), "$8\r\nrevision\r\n:0\r\n"));
    assert(Contains(f.Run(f.b, "DESCRIBE t"), "$8\r\nrevision\r\n:0\r\n"));
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.b, "SET BLOCK 0 0 IN other n = 2"), "_\r\n");
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    (void)VersionOf(f.Run(f.b, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM other"), Value(2));
}

void TestSnapshotCaptureUsesCurrentGrants() {
    using namespace chunkdb;
    test::ScopedTempDir dir("chunkdb-txn-capture-grants");
    CatalogConfig config;
    config.data_dir = dir.path();
    auto catalog = std::make_shared<TableCatalog>(config);
    const auto users = test::MakeUsers(dir.path(), "admin", "admin-password");
    CommandEngine engine(EngineConfig{.users = users, .txn_max_duration = txn_test::kTxnDuration}, catalog);
    SessionState admin, bot;
    const auto run = [&](SessionState& session, const std::string& line, const Parameters& parameters = {}) {
        return engine.Execute(session, line + "\r\n", parameters);
    };
    assert(test::LoginOnEngine(engine, admin, "admin", "admin-password").starts_with('%'));
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier(
        "bot-password", crypto::RandomBytes(16), scram::kMinIterations));
    ExpectReply(run(admin, "CREATE USER bot VERIFIER $1", {verifier}), "+OK\r\n");
    ExpectReply(run(admin, "CREATE TABLE t (n u8) CHUNK 2 x 2"), "+OK\r\n");
    ExpectReply(run(admin, "CREATE TABLE other (n u8) CHUNK 2 x 2"), "+OK\r\n");
    assert(test::LoginOnEngine(engine, bot, "bot", "bot-password").starts_with('%'));
    const auto registered = [&](const char* name) { return catalog->Require(name)->Acquire()->store().TxnRegisteredCountForTests(); };
    ExpectReply(run(bot, "BEGIN"), "+OK\r\n");
    ExpectReply(run(bot, "PING"), "+PONG\r\n");
    assert(registered("t") == 0U && registered("other") == 0U && bot.transaction->bytes == 0U);
    ExpectError(run(bot, "GET BLOCK 0 0 FROM t"), "NO_TABLE");
    ExpectReply(run(admin, "GRANT READ ON t TO bot"), "+OK\r\n");
    ExpectError(run(bot, "GET BLOCK 0 0 FROM t"), "CONFLICT reason=table_changed");
    ExpectReply(run(bot, "ROLLBACK"), "+OK\r\n");
    ExpectReply(run(bot, "BEGIN READ ONLY"), "+OK\r\n");
    ExpectReply(run(bot, "PING"), "+PONG\r\n");
    assert(registered("t") == 1U && registered("other") == 0U);
    ExpectReply(run(bot, "GET BLOCK 0 0 FROM t"), "_\r\n");
    ExpectError(run(bot, "GET BLOCK 0 0 FROM other"), "NO_TABLE");
    ExpectReply(run(bot, "COMMIT"), "_\r\n");
    assert(registered("t") == 0U);
}

void TestSnapshotCaptureReservesBudget() {
    using chunkdb::SessionTransaction;
    constexpr auto vector_bytes = SessionTransaction::SnapshotTableBytes("t") + SessionTransaction::SnapshotTableBytes("other");
    {
        Fixture f(chunkdb::EngineConfig{
            .txn_max_duration = chunkdb::txn_test::kTxnDuration, .txn_max_bytes = vector_bytes - 1U});
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectError(f.Run(f.a, "PING"), "INVALID_ARGUMENT snapshot would exceed --txn-max-bytes");
        assert(f.RegisteredSnapshots() == 0U && f.RegisteredSnapshots("other") == 0U);
        ExpectReply(f.Run(f.b, "DROP TABLE other"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
        assert(f.RegisteredSnapshots() == 1U);
    }
    Fixture f(chunkdb::EngineConfig{.txn_max_duration = chunkdb::txn_test::kTxnDuration, .txn_total_bytes = vector_bytes});
    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectError(f.Run(f.b, "PING"), "INVALID_ARGUMENT open transactions hold more than --txn-total-bytes");
    assert(f.RegisteredSnapshots() == 1U && f.RegisteredSnapshots("other") == 1U);
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    ExpectReply(f.Run(f.b, "PING"), "+PONG\r\n");
    ExpectReply(f.Run(f.b, "COMMIT"), "_\r\n");
    assert(f.RegisteredSnapshots() == 0U && f.RegisteredSnapshots("other") == 0U);
}

void TestCrossTableDdlConflict() {
    for (const char* statement : {"DROP TABLE other", "SWAP TABLES other, spare", "ALTER TABLE other RENAME TO moved"}) {
        Fixture f;
        ExpectReply(f.Run(f.b, "CREATE TABLE spare (n u16) CHUNK 4 x 4"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), "_\r\n");
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
        ExpectReply(f.Run(f.b, statement), "+OK\r\n");
        ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=table_changed");
        ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
    }
}

void TestTxnParameterTableChanged() {
    Fixture f;
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
    ExpectReply(f.Run(f.b, "DROP TABLE other"), "+OK\r\n");
    // The live parameter planner refuses the missing table. The transaction
    // still reports its snapshot conflict before returning a parameter error.
    constexpr auto line = "SET BLOCK 0 0 IN other n = $1\r\n";
    const auto plan = f.engine->PlanPayload(f.a, line);
    assert(plan.plan == CommandEngine::PayloadPlan::kDiscard);
    ExpectError(f.engine->RejectPayload(f.a, line, plan.reject_response), "CONFLICT reason=table_changed");
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=table_changed");
}

void TestEmptySnapshotVector() {
    Fixture f;
    for (const char* statement : {"DROP TABLE t", "DROP TABLE other"})
        ExpectReply(f.Run(f.b, statement), "+OK\r\n");
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
    ExpectReply(f.Run(f.b, "CREATE TABLE t (n u16 REQUIRED) CHUNK 4 x 4"), "+OK\r\n");
    ExpectError(f.Run(f.a, "GET BLOCK 0 0 FROM t"), "CONFLICT reason=table_changed");
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    assert(f.RegisteredSnapshots() == 0U);
}

void TestRefusedReadDoesNotJoinCommit() {
    Fixture f;
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectError(f.Run(f.a, "GET BLOCK 0 0 0 FROM other"), "INVALID_ARGUMENT");
    ExpectReply(f.Run(f.b, "DROP TABLE other"), "+OK\r\n");
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(1));
}

void TestFailedPointReadLeavesNoObservation() {
    using namespace chunkdb;
    Fixture f({}, QueryLimits{.txn_max_read_chunks = 1U});
    ExpectReply(f.Run(f.a, "CREATE TABLE notes (n u8, v bytes(262144) NULL) CHUNK 4 x 4"), "+OK\r\n");
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN notes n=1, v=$1", {std::string(262144U, 'x')}));
    std::string oversized = "GET BLOCK 0 0 FROM notes COLUMNS v";
    for (std::size_t i = 1U; i < 256U; ++i) oversized += ",v";
    const auto cancel = [&](const char* statement) {
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        const ScopedStatementControl active(&control);
        bool decided = false;
        const ScopedDecisionHook stop([&] {
            assert(f.a.transaction->read_chunks == 0U);
            assert(control.RequestStop(StatementStopReason::kCancelled));
        }, decided);
        ExpectError(f.Run(f.a, statement), "CANCELLED applied=false");
        assert(!decided && control.Complete() == StatementStopReason::kCancelled);
    };
    for (const bool cancelled : {false, true}) {
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(f.a, cancelled ? "SET BLOCK 0 0 IN t n=2" : "SET BLOCK 0 0 IN t n=1"), "_\r\n");
        const auto& txn = *f.a.transaction;
        const auto staged = txn.bytes;
        if (cancelled) {
            // Exercise both an existing block journal and the first observation on a table.
            cancel("GET BLOCK 4 0 FROM t");
            cancel("GET BLOCK 0 0 FROM notes WITH VERSION WITH SCHEMA");
        } else {
            ExpectError(f.Run(f.a, oversized), "OUT_OF_RANGE response exceeds");
        }
        assert(txn.read_chunks == 0U && txn.bytes == staged && txn.budget->bytes.load() == staged);
        assert(!txn.tables.at("notes").touched && !txn.tables.at("notes").blocks);
        // A successful read can still use the only slot. It makes notes a
        // participant, so a leaked observation of block 0 would fail COMMIT.
        ExpectReply(f.Run(f.a, "GET BLOCK 4 0 FROM notes"), "_\r\n");
        assert(txn.read_chunks == 1U);
        (void)VersionOf(f.Run(f.b, cancelled ? "SET BLOCK 0 0 IN notes n=3" : "SET BLOCK 0 0 IN notes n=2"));
        (void)VersionOf(f.Run(f.a, "COMMIT"));
        ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(cancelled ? 2 : 1));
    }

    // The chunk already consumes a read slot for a different block. A
    // failed read must leave that existing journal unchanged as well.
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 4 0 IN notes n=9"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 1 0 FROM notes"), "_\r\n");
    const auto retained = f.a.transaction->bytes;
    ExpectError(f.Run(f.a, oversized), "OUT_OF_RANGE response exceeds");
    assert(f.a.transaction->read_chunks == 1U && f.a.transaction->bytes == retained);
    assert(f.a.transaction->budget->bytes.load() == retained);
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN notes n=4"));
    (void)VersionOf(f.Run(f.a, "COMMIT"));
    ExpectReply(f.Run(f.b, "GET BLOCK 4 0 FROM notes COLUMNS n"), Value(9));

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n=3)"), "_\r\n");
    cancel("GET BLOCK 0 0 FROM t");
    assert(f.a.transaction->read_chunks == 0U && f.a.transaction->tables.at("t").read_set.empty());
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");

    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    cancel("GET BLOCK 0 0 FROM notes");
    assert(!f.a.transaction->tables.at("notes").touched);
    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");
}

void TestFalseConditionJoinsCommit() {
    Fixture f;
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN other n = 1"));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectError(f.Run(f.a, "SET BLOCK 0 0 IN other n = 5 IF n = 4"), "CONDITION_FAILED");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.b, "DROP TABLE other"), "+OK\r\n");
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=table_changed");
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), "_\r\n");
}

}  // namespace

int main() {
    TestCommitAppliesTogether();
    TestSnapshotReads();
    TestSnapshotReadMetadata();
    TestConflict();
    TestBlockRebase();
    TestBlockRebase3D();
    TestBlockAbaAndDelete();
    TestBlockNanBits();
    TestChunkPromotion();
    TestSparseByteBudgets();
    TestRebaseCombinedVariableBound();
    TestPromotionChargesVariableOffsets();
    TestPromotionKeepsVariableCapacityCharged();
    TestWholeChunkVariableBudget();
    TestAreaWriteChunkBudget();
    TestCachedBlockChecksSnapshotRegistration();
    TestPrivateChunkChecksSnapshotRegistration();
    TestFirstWriteThenDelete();
    TestRollbackAndStatements();
    TestChunkStatements();
    TestDurationLimit();
    TestUnexpiredTransactionKeepsBudget();
    TestExpiredTransactionReleasesBudget();
    TestExpiredTransactionReleasesMessage();
    TestExpiredDimensionalTransactionReleasesBudget();
    TestExpiredTransactionEndsDuringSessionClose();
    TestByteAndChunkLimits();
    TestTableChanged();
    TestCrossTableCommit();
    TestGroupReadDependency();
    TestGroupConflictsAndRollback();
    TestStagedGroupDdl();
    TestReadersInGroupWindow();
    TestGroupFeedIdentity();
    TestPackedGroupFeed();
    TestGroupFeedIdentityWithId();
    TestGroupCommitWhileArchiving();
    TestCrossTableBlockDependencies();
    TestLateReadConflicts();
    TestCrossTableReadLimit();
    TestDescribeRevisionIsInformational();
    TestSnapshotCaptureUsesCurrentGrants();
    TestSnapshotCaptureReservesBudget();
    TestCrossTableDdlConflict();
    TestTxnParameterTableChanged();
    TestEmptySnapshotVector();
    TestRefusedReadDoesNotJoinCommit();
    TestFailedPointReadLeavesNoObservation();
    TestFalseConditionJoinsCommit();
    TestNewTableWritesUseDirectoryVersionFloor();
    TestReadRelatedChunksAtOneCut();
    TestCaptureRefusesImpossibleChunkPair();
    TestBlockBatchPreflightsChunkBytes();
    TestBlockBatchDecidesAfterValidation();
    TestBlockBatchUsesStagedBlockRows();
    std::puts("txn engine tests passed");
    return 0;
}
