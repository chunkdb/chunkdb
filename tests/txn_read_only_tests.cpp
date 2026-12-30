// BEGIN READ ONLY through the engine (docs/reference/transactions/transaction-statements.md):
// reads, SCAN CHUNKS and AGGREGATE at one snapshot, refused writes, no read
// set, the duration and history limits, the writers' copy-cost metrics, a
// snapshot that waits for the writes it includes, and readers beside
// writers.

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <future>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feed_completion_test_access.hpp"
#include "statement_control.hpp"
#include "txn_snapshot_test_access.hpp"
#include "txn_test_utils.hpp"

namespace {

using chunkdb::CommandEngine;
using chunkdb::SessionState;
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
    if (!reply.starts_with("-ERR ") || !Contains(reply, part)) {
        std::fprintf(stderr, "expected an error with '%s', got '%s'\n", part.c_str(), reply.c_str());
        assert(false);
    }
}

void ExpectContains(const std::string& reply, const std::string& part) {
    if (!Contains(reply, part)) {
        std::fprintf(stderr, "expected '%s' in '%s'\n", part.c_str(), reply.c_str());
        assert(false);
    }
}

std::uint64_t VersionOf(const std::string& reply) {
    if (reply.size() <= 3 || reply[0] != ':') {
        std::fprintf(stderr, "expected a version, got '%s'\n", reply.c_str());
        assert(false);
    }
    return std::stoull(reply.substr(1));
}

std::string Value(std::int64_t n) {
    return "*1\r\n:" + std::to_string(n) + "\r\n";
}

// One SCAN CHUNKS row of a 2D table without data.
std::string Row(std::int64_t x, std::int64_t y, std::uint64_t version) {
    return "*3\r\n:" + std::to_string(x) + "\r\n:" + std::to_string(y) + "\r\n:" + std::to_string(version) + "\r\n";
}

// A metric's value in SHOW METRICS.
// The sum of `name` over its samples, one per table.
std::uint64_t Metric(const std::string& metrics, const std::string& name) {
    std::uint64_t sum = 0;
    bool found = false;
    std::size_t begin = 0;
    while (begin < metrics.size()) {
        auto end = metrics.find('\n', begin);
        if (end == std::string::npos) end = metrics.size();
        const std::string_view line(metrics.data() + begin, end - begin);
        begin = end + 1U;
        if (!line.starts_with(name + "{")) continue;
        sum += std::stoull(std::string(line.substr(line.rfind(' ') + 1U)));
        found = true;
    }
    assert(found);
    return sum;
}

struct Fixture {
    chunkdb::test::ScopedTempDir dir{"chunkdb-txn-read-only"};
    std::shared_ptr<chunkdb::TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    SessionState a;
    SessionState b;

    explicit Fixture(chunkdb::QueryLimits limits = {}, std::size_t history_bytes = chunkdb::kDefaultTxnHistoryBytes,
        std::chrono::milliseconds duration = chunkdb::txn_test::kTxnDuration) {
        chunkdb::CatalogConfig catalog_config;
        catalog_config.data_dir = dir.path();
        catalog_config.background_maintenance = false;
        catalog_config.default_options.durability_mode = chunkdb::DurabilityMode::kRelaxed;
        catalog_config.query_limits = limits;
        catalog_config.txn_history_bytes = history_bytes;
        catalog = std::make_shared<chunkdb::TableCatalog>(catalog_config);
        chunkdb::EngineConfig config;
        config.require_auth = false;
        config.server_version = "test";
        config.txn_max_duration = duration;
        engine = std::make_unique<CommandEngine>(config, catalog);
        Hello(a);
        Hello(b);
        ExpectReply(Run(a, "CREATE TABLE t (n u16 REQUIRED) CHUNK 4 x 4"), "+OK\r\n");
        ExpectReply(Run(a, "CREATE TABLE other (n u16 REQUIRED) CHUNK 4 x 4"), "+OK\r\n");
    }

    void Hello(SessionState& session) {
        assert(engine->Execute(session, "HELLO 3\r\n").starts_with("%"));
    }

    std::string Run(SessionState& session, const std::string& line, const Parameters& parameters = {}) {
        return engine->Execute(session, line + "\r\n", parameters);
    }

    std::size_t RegisteredSnapshots() {
        const auto lease = catalog->Find("t")->Acquire();
        return lease->store().TxnRegisteredCountForTests();
    }

    std::size_t KeptBytes() {
        const auto lease = catalog->Find("t")->Acquire();
        return lease->store().TxnKeptBytesForTests();
    }

    std::string Metrics() {
        const auto reply = Run(b, "SHOW METRICS");
        assert(reply.starts_with("$"));
        return reply;
    }
};

// SCAN pages, aggregates and points use the captured revisions, including
// on a table first scanned after it changed. COMMIT checks table identity.
void TestSnapshotScanAndAggregate() {
    Fixture f;
    const auto v0 = VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    const auto v1 = VersionOf(f.Run(f.b, "SET BLOCK 4 0 IN t n = 2"));
    const auto other = VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN other n = 7"));
    const auto data_before = f.Run(f.b, "SCAN CHUNKS FROM t WITH DATA");
    const auto sum_before = f.Run(f.b, "AGGREGATE AREA 0 0 TO 3 3 FROM t COUNT(*), SUM(n)");

    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    const auto first = f.Run(f.a, "SCAN CHUNKS FROM t");
    ExpectContains(first, "$6\r\nchunks\r\n*2\r\n" + Row(0, 0, v0) + Row(1, 0, v1) + "$4\r\nmore\r\n#f\r\n");
    // The page is the snapshot's revision, so WATCH AFTER it follows on.
    ExpectContains(first, "$8\r\nposition\r\n:" + std::to_string(v1) + "\r\n");
    assert(f.RegisteredSnapshots() == 1U);

    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 5"));
    (void)VersionOf(f.Run(f.b, "DELETE BLOCK 4 0 FROM t"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 8 0 IN t n = 3"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN other n = 8"));
    assert(!Contains(f.Run(f.b, "SCAN CHUNKS FROM t"), Row(1, 0, v1)));

    ExpectReply(f.Run(f.a, "SCAN CHUNKS FROM t"), first);
    ExpectReply(f.Run(f.a, "SCAN CHUNKS FROM t WITH DATA"), data_before);
    ExpectReply(f.Run(f.a, "AGGREGATE AREA 0 0 TO 3 3 FROM t COUNT(*), SUM(n)"), sum_before);
    const auto page = f.Run(f.a, "SCAN CHUNKS FROM t LIMIT 1");
    ExpectContains(page, "*1\r\n" + Row(0, 0, v0) + "$4\r\nmore\r\n#t\r\n");
    ExpectContains(f.Run(f.a, "SCAN CHUNKS FROM t AFTER 0 0"), "*1\r\n" + Row(1, 0, v1) + "$4\r\nmore\r\n#f\r\n");
    ExpectContains(f.Run(f.a, "SCAN CHUNKS FROM t WHERE n = 2"), "*1\r\n" + Row(1, 0, v1));
    const auto area = f.Run(f.a, "SCAN CHUNKS FROM t AREA AROUND 1 0 RADIUS 0");
    ExpectContains(area, "$6\r\nchunks\r\n*1\r\n" + Row(1, 0, v1) + "$4\r\nmore\r\n#f\r\n");
    ExpectContains(area, "$8\r\nposition\r\n:" + std::to_string(v1) + "\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.a, "GET BLOCK 4 0 FROM t"), Value(2));
    ExpectReply(f.Run(f.a, "GET BLOCK 8 0 FROM t"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET CHUNK 2 0 FROM t"), "_\r\n");
    ExpectContains(f.Run(f.a, "SCAN CHUNKS FROM other"), "$6\r\nchunks\r\n*1\r\n" + Row(0, 0, other));
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), Value(7));
    assert(f.a.transaction->tables.at("t").read_set.empty());
    assert(f.a.transaction->tables.at("other").read_set.empty());

    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");
    assert(f.a.transaction == nullptr);
    assert(f.RegisteredSnapshots() == 0U && f.KeptBytes() == 0U);
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(5));
}

// Writes and statements outside the read-only list are refused and leave
// the transaction open; an ordinary transaction still refuses SCAN.
void TestRefusedStatements() {
    Fixture f;
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    const std::string form = f.Run(f.b, "GET CHUNK 0 0 FROM t");
    const auto body = form.find("\r\n") + 2U;
    const std::string bytes = form.substr(body, form.size() - body - 2U);

    ExpectError(f.Run(f.a, "BEGIN READ"), "SYNTAX");
    ExpectError(f.Run(f.a, "BEGIN READ WRITE"), "SYNTAX");
    ExpectError(f.Run(f.a, "BEGIN ONLY"), "SYNTAX");
    assert(f.a.transaction == nullptr);
    // Without a statement COMMIT has nothing to end but the transaction.
    ExpectReply(f.Run(f.a, "begin read only"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");

    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    const std::string refused = "inside a READ ONLY transaction only GET statements";
    ExpectError(f.Run(f.a, "SET BLOCK 0 0 IN t n = 2"), refused);
    ExpectError(f.Run(f.a, "DELETE BLOCK 0 0 FROM t"), refused);
    ExpectError(f.Run(f.a, "SET CHUNK 1 1 IN t $1", Parameters{bytes}), refused);
    ExpectError(f.Run(f.a, "CREATE TABLE x (n u8) CHUNK 4 x 4"), refused);
    ExpectError(f.Run(f.a, "FLUSH WAL"), refused);
    ExpectError(f.Run(f.a, "FLUSH WAL"), "PING, SHOW CONNECTIONS, CANCEL, KILL CONNECTION, COMMIT and ROLLBACK run");
    ExpectError(f.Run(f.a, "SCAN CHUNKS FROM t SINCE 0"), "SINCE does not run inside a transaction");
    ExpectContains(f.Run(f.a, "SCAN CHUNKS FROM other"), "$6\r\nchunks\r\n*0\r\n");
    ExpectError(f.Run(f.a, "BEGIN READ ONLY"), "a transaction is already open");
    ExpectReply(f.Run(f.a, "PING"), "+PONG\r\n");
    assert(f.Run(f.a, "DESCRIBE t").starts_with("%"));
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    assert(f.RegisteredSnapshots() == 0U);
    ExpectReply(f.Run(f.b, "GET BLOCK 0 0 FROM t"), Value(1));

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectError(f.Run(f.a, "SCAN CHUNKS FROM t"), "inside a transaction only GET, SET, DELETE, COPY and MOVE");
    ExpectError(f.Run(f.a, "FLUSH WAL"), "PING, SHOW CONNECTIONS, CANCEL, KILL CONNECTION, COMMIT and ROLLBACK run");
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
}

// A read-only transaction keeps no read set, so --txn-max-read-chunks does
// not bound it.
void TestNoReadSetLimit() {
    Fixture f(chunkdb::QueryLimits{.txn_max_read_chunks = 1U});
    for (const auto* write : {"SET BLOCK 0 0 IN t n = 1", "SET BLOCK 4 0 IN t n = 2", "SET BLOCK 8 8 IN t n = 3"})
        (void)VersionOf(f.Run(f.b, write));
    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectError(f.Run(f.a, "AGGREGATE AREA 0 0 TO 3 3 FROM t SUM(n)"), "reads at most 1 chunks");
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");

    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    ExpectContains(f.Run(f.a, "AGGREGATE AREA 0 0 TO 3 3 FROM t SUM(n)"), "$6\r\nsum(n)\r\n:6\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.a, "GET BLOCK 4 0 FROM t"), Value(2));
    ExpectContains(f.Run(f.a, "GET AREA 0 0 TO 3 3 FROM t"), "*3\r\n");
    ExpectContains(f.Run(f.a, "SCAN CHUNKS FROM t"), "$6\r\nchunks\r\n*3\r\n");
    assert(f.a.transaction->tables.at("t").read_set.empty());
    // Later changes to every chunk it read do not fail COMMIT.
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 9"));
    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");
}

// Past --txn-max-duration-ms the next statement ends the transaction with
// CONFLICT reason=duration and frees the states writers kept for it.
// The transaction's start is moved back instead of waiting.
void TestDurationLimit() {
    constexpr auto duration = chunkdb::txn_test::kTxnDuration;
    Fixture f({}, chunkdb::kDefaultTxnHistoryBytes, duration);
    const auto version = VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    ExpectContains(f.Run(f.a, "SCAN CHUNKS FROM t"), Row(0, 0, version));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 2"));
    assert(f.KeptBytes() > 0U);

    f.a.transaction->started -= duration;
    ExpectError(f.Run(f.a, "SCAN CHUNKS FROM t"), "CONFLICT reason=duration");
    assert(f.RegisteredSnapshots() == 0U && f.KeptBytes() == 0U);
    ExpectError(f.Run(f.a, "PING"), "CONFLICT reason=duration");
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=duration");
    assert(f.a.transaction == nullptr);

    // The limit counts from BEGIN, also before the first statement.
    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    f.a.transaction->started -= duration;
    ExpectError(f.Run(f.a, "AGGREGATE CHUNK 0 0 FROM t COUNT(*)"), "CONFLICT reason=duration");
    ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
    assert(f.RegisteredSnapshots() == 0U);

    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(2));
    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");
}

// Past --txn-history-bytes writers end the oldest snapshot: the read-only
// transaction answers CONFLICT reason=history_limit and keeps nothing.
void TestHistoryLimit() {
    Fixture f({}, 1U);
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    // The write does not fail and does not wait for the reader.
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 2"));
    assert(f.RegisteredSnapshots() == 0U && f.KeptBytes() == 0U);
    ExpectError(f.Run(f.a, "SCAN CHUNKS FROM t"), "CONFLICT reason=history_limit");
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=history_limit");
    const auto metrics = f.Metrics();
    assert(Metric(metrics, "chunkdb_txn_history_copies_total") == 1U);
    assert(Metric(metrics, "chunkdb_txn_history_bytes") == 0U);
}

void TestCommitAfterHistoryLimit() {
    Fixture f({}, 1U);
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), "_\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 2"));
    ExpectError(f.Run(f.a, "COMMIT"), "CONFLICT reason=history_limit");
    assert(f.a.transaction == nullptr && f.RegisteredSnapshots() == 0U);
}

void TestEmptyPageOnSecondTableAfterHistoryLimit() {
    Fixture f({}, 1U);
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN other n = 2"));
    int next = 2;
    for (const char* statement : {"SCAN CHUNKS FROM other AREA 1 0 TO 1 0",
            "GET AREA 1 0 TO 1 0 FROM other AFTER 1 0",
            "GET BLOCKS 4 0 TO 7 3 FROM other AFTER 1 0"}) {
        // An empty page succeeds while the second table's snapshot is valid.
        ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
        ExpectContains(f.Run(f.a, statement), "$6\r\nchunks\r\n*0\r\n");
        ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");

        ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
        (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN other n = " + std::to_string(++next)));
        // The only changed coordinate is outside the selector. Even with no
        // candidates to read, this page must report the lost snapshot.
        const auto reply = f.Run(f.a, statement);
        assert(reply.starts_with("-ERR CONFLICT reason=history_limit "));
        ExpectReply(f.Run(f.a, "COMMIT"), reply);
        assert(f.a.transaction == nullptr && f.RegisteredSnapshots() == 0U);
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), Value(next));
    }
}

void TestAreaWithStagedDeleteAfterHistoryLimit() {
    Fixture f({}, 1U);
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN other n = 2"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 4 0 IN other n = 3"));

    ExpectReply(f.Run(f.a, "BEGIN"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectReply(f.Run(f.a, "DELETE BLOCK 0 0 FROM other"), "_\r\n");
    constexpr auto area = "GET AREA 0 0 TO 0 0 FROM other";
    ExpectReply(f.Run(f.a, area), "*0\r\n");
    // The area read promotes the block delta to a staged whole chunk. Its
    // next read can use that overlay without consulting chunk history.
    assert(f.a.transaction->tables.at("other").writes.contains(chunkdb::ChunkCoord{0, 0}));

    // A write to another chunk evicts the snapshot without changing the staged deletion.
    (void)VersionOf(f.Run(f.b, "SET BLOCK 4 0 IN other n = 4"));
    const auto reply = f.Run(f.a, area);
    assert(reply.starts_with("-ERR CONFLICT reason=history_limit "));
    ExpectReply(f.Run(f.a, "COMMIT"), reply);
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM other"), Value(2));
}

// Writers copy a chunk's state only while a snapshot is registered; the
// metrics count those copies and their bytes, and the gauge drops when the
// transaction ends.
void TestCopyCostMetrics() {
    Fixture f;
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 4 0 IN t n = 1"));
    auto metrics = f.Metrics();
    assert(Metric(metrics, "chunkdb_txn_history_copies_total") == 0U);
    assert(Metric(metrics, "chunkdb_txn_history_copied_bytes_total") == 0U);

    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    // BEGIN alone registers nothing, so writes still copy nothing.
    const auto version = VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 2"));
    assert(Metric(f.Metrics(), "chunkdb_txn_history_copies_total") == 0U);
    ExpectContains(f.Run(f.a, "SCAN CHUNKS FROM t"), Row(0, 0, version));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 3"));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 4 0 IN t n = 3"));
    // A second write to a chunk already kept for the snapshot copies again.
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 4"));
    const auto kept = f.KeptBytes();
    metrics = f.Metrics();
    assert(Metric(metrics, "chunkdb_txn_history_copies_total") == 3U);
    assert(Metric(metrics, "chunkdb_txn_history_bytes") == kept);
    assert(Metric(metrics, "chunkdb_txn_history_copied_bytes_total") > kept && kept > 0U);
    const auto copied = Metric(metrics, "chunkdb_txn_history_copied_bytes_total");

    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");
    metrics = f.Metrics();
    assert(Metric(metrics, "chunkdb_txn_history_bytes") == 0U);
    assert(Metric(metrics, "chunkdb_txn_history_copies_total") == 3U);
    assert(Metric(metrics, "chunkdb_txn_history_copied_bytes_total") == copied);
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 5"));
    assert(Metric(f.Metrics(), "chunkdb_txn_history_copies_total") == 3U);
}

// A write of chunk (10, 10) held after it took its version and before it
// published the chunk, while an ordinary snapshot is open.
struct PausedWrite {
    Fixture& f;
    SessionState holder;
    std::string written;
    std::thread writer;

    explicit PausedWrite(Fixture& fixture, chunkdb::FeedTestHook* hook = nullptr) : f(fixture) {
        f.Hello(holder);
        ExpectReply(f.Run(holder, "BEGIN"), "+OK\r\n");
        ExpectReply(f.Run(holder, "GET BLOCK 0 0 FROM t"), Value(1));
        Store().ArmTxnPauseForTests(chunkdb::TxnPausePoint::kWriteAfterOpenCount);
        if (hook != nullptr) chunkdb::FeedTestAccess::SetWriteHook(*f.catalog->Require("t"), hook);
        // A new value each time: a write that changes nothing keeps nothing.
        static int value = 0;
        writer = std::thread([this, n = ++value] { written = f.Run(f.b, "SET BLOCK 40 40 IN t n = " + std::to_string(n)); });
        assert(Store().WaitForTxnPauseForTests(chunkdb::TxnPausePoint::kWriteAfterOpenCount));
    }
    chunkdb::ChunkStore& Store() { return f.catalog->Find("t")->Acquire()->store(); }
    std::uint64_t Finish() {
        Store().ResumeTxnForTests(chunkdb::TxnPausePoint::kWriteAfterOpenCount);
        writer.join();
        chunkdb::FeedTestAccess::SetWriteHook(*f.catalog->Require("t"), nullptr);
        (void)f.Run(holder, "ROLLBACK");
        return VersionOf(written);
    }
};

struct ScanWait final : chunkdb::FeedTestHook {
    std::promise<void> waiting;
    void Run(Point point, std::uint64_t) override {
        if (point == Point::kBeforeCompletionWait) waiting.set_value();
    }
    void Wait(chunkdb::ChunkStore& store) {
        assert(waiting.get_future().wait_for(std::chrono::seconds(10)) == std::future_status::ready);
        chunkdb::FeedTestAccess::SynchronizeCompletionWait(store);
    }
};

// CQL reads the completed cut it captured before the held write. A direct
// store snapshot includes the unfinished version and waits for its producer.
void TestScanWaitsForIncludedWrites() {
    ScanWait hook;
    Fixture f({}, chunkdb::kDefaultTxnHistoryBytes, std::chrono::seconds(60));
    const auto first = VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    PausedWrite paused(f, &hook);
    auto& store = paused.Store();
    ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
    ExpectContains(f.Run(f.a, "AGGREGATE AREA 0 0 TO 1 1 FROM t SUM(n)"), "$6\r\nsum(n)\r\n:1\r\n");
    const auto scanned = f.Run(f.a, "SCAN CHUNKS FROM t");
    ExpectContains(scanned, "$6\r\nchunks\r\n*1\r\n" + Row(0, 0, first));
    ExpectContains(scanned, "$8\r\nposition\r\n:" + std::to_string(first) + "\r\n");
    const auto snapshot = store.BeginTxnSnapshot(std::chrono::seconds(60));
    assert(store.GetBlockWithVersionAt(*snapshot, 0, 0).version == first);
    chunkdb::ChunkIdentityScanPage page;
    std::thread scanner([&] { page = store.ScanChunkIdentitiesAt(*snapshot, false, {}, 10U); });
    hook.Wait(store);
    const auto version = paused.Finish();
    scanner.join();
    assert(page.entries.size() == 2U && page.entries[0].version == first && page.entries[1].version == version);
    assert(page.position == version);
    ExpectReply(f.Run(f.a, "COMMIT"), "_\r\n");
}

// CQL refuses a table that missed its completed cut. A direct store scan
// waiting for an unfinished version can still be cancelled.
void TestScanWaitEnds() {
    Fixture f({}, chunkdb::kDefaultTxnHistoryBytes, std::chrono::seconds(60));
    (void)VersionOf(f.Run(f.b, "SET BLOCK 0 0 IN t n = 1"));
    {
        ExpectReply(f.Run(f.a, "BEGIN READ ONLY"), "+OK\r\n");
        ExpectReply(f.Run(f.a, "GET BLOCK 0 0 FROM t"), Value(1));
        SessionState late;
        f.Hello(late);
        ExpectReply(f.Run(late, "BEGIN READ ONLY"), "+OK\r\n");
        ExpectReply(f.Run(late, "GET BLOCK 0 0 FROM t"), Value(1));
        PausedWrite paused(f);
        auto& store = paused.Store();
        bool expired = false;
        try {
            const auto snapshot = chunkdb::TxnSnapshotTestAccess::RegisterExpired(store);
            (void)store.ScanChunkIdentitiesAt(*snapshot, false, {}, 10U);
        } catch (const chunkdb::TransactionConflictError& error) {
            expired = error.reason() == chunkdb::TxnConflictReason::kDuration;
        }
        assert(expired);

        SessionState reader;
        f.Hello(reader);
        ExpectReply(f.Run(reader, "BEGIN READ ONLY"), "+OK\r\n");
        ExpectError(f.Run(reader, "SCAN CHUNKS FROM t"), "CONFLICT reason=snapshot_busy");
        ExpectReply(f.Run(reader, "ROLLBACK"), "+OK\r\n");

        // Inject store deadlines after catalog capture to exercise SCAN's error
        // replies. An expired snapshot is refused before the wait for the held write.
        late.transaction->tables.at("t").snapshot = chunkdb::TxnSnapshotTestAccess::RegisterExpired(store);
        ExpectReply(f.Run(late, "SCAN CHUNKS FROM t"),
            "-ERR CONFLICT reason=duration the transaction was open longer than its duration limit\r\n");
        ExpectReply(f.Run(late, "ROLLBACK"), "+OK\r\n");
        // This one is still open when the statement starts and expires during the wait.
        f.a.transaction->tables.at("t").snapshot = store.BeginTxnSnapshot(std::chrono::seconds(1));
        ExpectReply(f.Run(f.a, "SCAN CHUNKS FROM t"),
            "-ERR CONFLICT reason=duration the transaction's duration limit passed while its snapshot waited for writes\r\n");
        ExpectReply(f.Run(f.a, "ROLLBACK"), "+OK\r\n");
        (void)paused.Finish();
    }
    ScanWait hook;
    PausedWrite paused(f, &hook);
    auto& store = paused.Store();
    const auto snapshot = store.BeginTxnSnapshot(std::chrono::seconds(60));
    chunkdb::StatementControl control(std::chrono::steady_clock::now(), 0U);
    assert(control.Start());
    auto scanner = std::async(std::launch::async, [&] {
        chunkdb::ScopedStatementControl scope(&control);
        try {
            (void)store.ScanChunkIdentitiesAt(*snapshot, false, {}, 10U);
        } catch (const chunkdb::StatementStoppedError& error) {
            return error.reason() == chunkdb::StatementStopReason::kCancelled;
        }
        return false;
    });
    hook.Wait(store);
    assert(control.RequestStop(chunkdb::StatementStopReason::kCancelled));
    assert(scanner.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    assert(scanner.get());
    (void)paused.Finish();
    // Once the write completed, the same snapshot scans without waiting.
    assert(store.ScanChunkIdentitiesAt(*snapshot, false, {}, 10U).entries.size() == 2U);
}

// Ordinary transactions move units between chunks while plain writes add
// and empty another chunk. AGGREGATE sees the same total in every read-only
// transaction, and SCAN WITH DATA sees one stable set of chunk coordinates.
void TestReadersBesideWriters() {
    Fixture f;
    constexpr int kChunks = 4;
    constexpr int kUnits = 1000;
    constexpr int kTransfers = 150;
    constexpr int kReads = 60;
    for (int c = 0; c < kChunks; ++c)
        (void)VersionOf(f.Run(f.b, "SET BLOCK " + std::to_string(c * 4) + " 0 IN t n = " + std::to_string(kUnits)));
    std::atomic<int> running_writers{2};
    std::vector<std::thread> threads;
    for (int w = 0; w < 2; ++w) {
        threads.emplace_back([&, w] {
            SessionState session;
            f.Hello(session);
            std::mt19937 random(static_cast<unsigned>(w + 1));
            for (int i = 0; i < kTransfers;) {
                const int from = static_cast<int>(random() % kChunks);
                const int to = (from + 1 + static_cast<int>(random() % (kChunks - 1))) % kChunks;
                const auto block = [](int c) { return std::to_string(c * 4) + " 0"; };
                ExpectReply(f.Run(session, "BEGIN"), "+OK\r\n");
                const auto source = f.Run(session, "GET BLOCK " + block(from) + " FROM t");
                const auto target = f.Run(session, "GET BLOCK " + block(to) + " FROM t");
                if (source.starts_with("-") || target.starts_with("-")) {
                    ExpectReply(f.Run(session, "ROLLBACK"), "+OK\r\n");
                    continue;
                }
                const auto value = [](const std::string& reply) { return std::stoll(reply.substr(5)); };
                (void)f.Run(session, "SET BLOCK " + block(from) + " IN t n = " + std::to_string(value(source) - 1));
                (void)f.Run(session, "SET BLOCK " + block(to) + " IN t n = " + std::to_string(value(target) + 1));
                const auto committed = f.Run(session, "COMMIT");
                if (committed.starts_with(":")) ++i;
                else ExpectError(committed, "CONFLICT");
            }
            running_writers.fetch_sub(1);
        });
    }
    threads.emplace_back([&] {
        SessionState session;
        f.Hello(session);
        for (int i = 0; i < kTransfers * 4 && running_writers.load() > 0; ++i) {
            (void)VersionOf(f.Run(session, i % 2 == 0 ? "SET BLOCK 40 0 IN t n = 1" : "DELETE BLOCK 40 0 FROM t"));
        }
    });
    const std::string total = "$6\r\nsum(n)\r\n:" + std::to_string(kChunks * kUnits) + "\r\n";
    for (int r = 0; r < 2; ++r) {
        threads.emplace_back([&] {
            SessionState session;
            f.Hello(session);
            for (int i = 0; i < kReads;) {
                ExpectReply(f.Run(session, "BEGIN READ ONLY"), "+OK\r\n");
                const auto scan = f.Run(session, "SCAN CHUNKS FROM t WITH DATA");
                if (scan.starts_with("-ERR CONFLICT reason=snapshot_busy")) {
                    ExpectReply(f.Run(session, "ROLLBACK"), "+OK\r\n");
                    continue;
                }
                assert(scan.starts_with("%5\r\n"));
                ExpectContains(f.Run(session, "AGGREGATE AREA 0 0 TO 3 0 FROM t SUM(n)"), total);
                std::string pages;
                std::string after;
                for (;;) {
                    const auto page = f.Run(session, "SCAN CHUNKS FROM t" + after + " LIMIT 1 WITH DATA");
                    const auto rows = page.find("$6\r\nchunks\r\n*1\r\n");
                    if (rows == std::string::npos) break;
                    pages += page.substr(rows + 16U, page.find("$4\r\nmore\r\n") - rows - 16U);
                    if (Contains(page, "$4\r\nmore\r\n#f\r\n")) break;
                    const auto row = page.substr(rows + 16U);
                    const auto x = std::stoll(row.substr(5U));
                    const auto y_at = row.find(':', 5U);
                    after = " AFTER " + std::to_string(x) + " " + std::to_string(std::stoll(row.substr(y_at + 1U)));
                }
                // The pages read separately join into the whole scan.
                ExpectContains(scan, "$6\r\nchunks\r\n");
                assert(scan.find(pages) != std::string::npos && !pages.empty());
                ExpectReply(f.Run(session, "COMMIT"), "_\r\n");
                ++i;
            }
        });
    }
    for (auto& thread : threads) thread.join();
    assert(f.RegisteredSnapshots() == 0U && f.KeptBytes() == 0U);
    ExpectContains(f.Run(f.a, "AGGREGATE AREA 0 0 TO 3 0 FROM t SUM(n)"), total);
}

}  // namespace

int main() {
    TestSnapshotScanAndAggregate();
    TestRefusedStatements();
    TestNoReadSetLimit();
    TestDurationLimit();
    TestHistoryLimit();
    TestCommitAfterHistoryLimit();
    TestEmptyPageOnSecondTableAfterHistoryLimit();
    TestAreaWithStagedDeleteAfterHistoryLimit();
    TestCopyCostMetrics();
    TestScanWaitsForIncludedWrites();
    TestScanWaitEnds();
    TestReadersBesideWriters();
    std::puts("txn read-only tests passed");
    return 0;
}
