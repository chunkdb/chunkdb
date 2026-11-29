// Transactions through the engine (docs/design/TRANSACTIONS_DESIGN.md): BEGIN,
// reads and writes on private copies, COMMIT and ROLLBACK, the statements a
// transaction refuses, conflicts and limits.

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <future>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "login_helpers.hpp"
#include "txn_test_utils.hpp"
#include "../src/sectioned_chunk_form.hpp"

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

    explicit Fixture(chunkdb::EngineConfig config = {}, chunkdb::QueryLimits limits = {}) {
        chunkdb::CatalogConfig catalog_config;
        catalog_config.data_dir = dir.path();
        catalog_config.query_limits = limits;
        catalog = std::make_shared<chunkdb::TableCatalog>(catalog_config);
        config.require_auth = false;
        config.server_version = "test";
        engine = std::make_unique<CommandEngine>(config, catalog);
        for (auto* session : {&a, &b}) {
            assert(engine->Execute(*session, "HELLO 3\r\n").rfind("%14\r\n", 0) == 0);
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

// A chunk read or written that another session changed after the snapshot
// makes COMMIT answer CONFLICT and change nothing.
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
        assert(f.engine->Execute(c, "HELLO 3\r\n").rfind("%14\r\n", 0) == 0);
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

// A short --txn-max-duration-ms, and a wait well past it.
constexpr std::chrono::milliseconds kShortDuration{200};
constexpr std::chrono::milliseconds kPastShortDuration{400};

void TestDurationLimit() {
    Fixture f(chunkdb::EngineConfig{.txn_max_duration = kShortDuration});
    // BEGIN alone holds no snapshot. PING is an executable statement and
    // checks the duration before capturing.
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    std::this_thread::sleep_for(kPastShortDuration);
    ExpectError(f.Run(f.a, "PING"), "CONFLICT reason=duration");
    ExpectError(f.Run(f.a, "BEGIN"), "CONFLICT reason=duration");
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=duration");
    // The limit counts from BEGIN.
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    std::this_thread::sleep_for(kPastShortDuration);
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
    std::this_thread::sleep_for(kPastShortDuration);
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
    std::this_thread::sleep_for(kPastShortDuration);
    ExpectReply(f.Run(f.a, "CANCEL 999"), not_cancelled);
    assert(f.RegisteredSnapshots() == 0);
    ExpectError(f.Run(f.a, "PING"), "CONFLICT reason=duration");
    ExpectReply(f.Run(f.a, "CANCEL 999"), not_cancelled);
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
}


// --txn-total-bytes that holds one private copy of a chunk of t, not two.
chunkdb::EngineConfig OneCopyBudget(std::chrono::milliseconds duration = kShortDuration) {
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
    Fixture f(OneCopyBudget(std::chrono::milliseconds(std::numeric_limits<std::int64_t>::max())));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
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
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    // a sends nothing after its duration; b's write ends a's transaction.
    std::this_thread::sleep_for(kPastShortDuration);
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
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
        ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 3"), "_\r\n");
        std::this_thread::sleep_for(kPastShortDuration);
        ExpectError(f.Run(f.a, statement), "CONFLICT reason=duration");
        assert(f.RegisteredSnapshots() == 0);
        ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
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
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1 PUBLISH 'audit' 'staged'"), "_\r\n");
    assert(f.a.transaction && f.a.transaction->message);
    f.a.transaction->started -= duration;

    // The other session's write needs the private chunk budget and expires a.
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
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
    Fixture f(chunkdb::EngineConfig{.txn_max_duration = kShortDuration, .txn_total_bytes = 2U * vector_bytes + 300U});
    ExpectReply(f.Run(f.a, "CREATE TABLE v (n u8) CHUNK 2 x 2 x 2 CHUNK COLUMNS (note text(255) NULL)"), "+OK\r\n");
    const std::string note(200U, 'm');
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET CHUNK 0 0 1 IN v META note = '" + note + "'"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 2 IN v n = 1"), "_\r\n");
    ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
    ExpectError(f.Run(f.b, "SET CHUNK 1 0 1 IN v META note = '" + note + "'"),
        "INVALID_ARGUMENT open transactions hold more than --txn-total-bytes");
    ExpectReply(f.Run(f.b, "ROLLBACK"), "+OK\r\n");
    std::this_thread::sleep_for(kPastShortDuration);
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
        assert(f.engine->Execute(*holder, "HELLO 3\r\n").rfind("%14\r\n", 0) == 0);
        ExpectReply(f.Run(*holder, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(*holder, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
        std::this_thread::sleep_for(kPastShortDuration);

        OnReclaim hook;
        hook.mode = mode;
        hook.engine = f.engine.get();
        hook.holder = &holder;
        f.engine->SetHookForTests(&hook);
        ExpectReply(f.Run(f.b, "BEGIN"), "+OK\r\n");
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
    Fixture f(chunkdb::EngineConfig{.txn_max_bytes = vector_bytes + 100U});
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    ExpectReply(f.Run(f.a, "SET BLOCK 4 0 IN t n = 1"), "_\r\n");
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
    for (const char* statement : {"SET BLOCK 0 0 IN other n = 3", "DELETE BLOCK 0 0 FROM other",
            "SET BLOCK 0 0 IN other n = n + 1 RETURNING n", "SET CHUNK 0 0 IN other META m = 1"}) {
        ExpectError(f.Run(f.a, statement), "INVALID_ARGUMENT a transaction can write to at most one table");
    }
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(9));
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), Value(7));
    assert(Contains(f.Run(f.a, "AGGREGATE CHUNK 0 0 FROM other SUM(n)"), "$6\r\nsum(n)\r\n:7\r\n"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 4 0 IN other n = 8"));
    ExpectReply(f.Run(f.b, "DROP TABLE spare"), "+OK\r\n");
    const auto version = VersionOf(f.Run(f.a, "COMMIT"));
    assert(ChunkVersionOf(f.Run(f.b, "GET CHUNK 0 0 FROM t")) == version);
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(9));
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM other"), Value(7));
    assert(f.RegisteredSnapshots() == 0 && f.RegisteredSnapshots("other") == 0);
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
    Fixture f({}, chunkdb::QueryLimits{.txn_max_read_chunks = 1U});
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
    CommandEngine engine(EngineConfig{.users = users}, catalog);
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
        Fixture f(chunkdb::EngineConfig{.txn_max_bytes = vector_bytes - 1U});
        ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
        ExpectError(f.Run(f.a, "PING"), "INVALID_ARGUMENT snapshot would exceed --txn-max-bytes");
        assert(f.RegisteredSnapshots() == 0U && f.RegisteredSnapshots("other") == 0U);
        ExpectReply(f.Run(f.b, "DROP TABLE other"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
        assert(f.RegisteredSnapshots() == 1U);
    }
    Fixture f(chunkdb::EngineConfig{.txn_total_bytes = vector_bytes});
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
    TestLateReadConflicts();
    TestCrossTableReadLimit();
    TestReadRelatedChunksAtOneCut();
    TestCaptureRefusesImpossibleChunkPair();
    TestDescribeRevisionIsInformational();
    TestSnapshotCaptureUsesCurrentGrants();
    TestSnapshotCaptureReservesBudget();
    TestCrossTableDdlConflict();
    TestTxnParameterTableChanged();
    TestEmptySnapshotVector();
    TestRefusedReadDoesNotJoinCommit();
    TestFalseConditionJoinsCommit();
    std::puts("txn engine tests passed");
    return 0;
}
