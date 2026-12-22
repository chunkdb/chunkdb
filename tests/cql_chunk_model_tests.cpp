#include <cassert>
#include <charconv>
#include <future>
#include <iostream>
#include <latch>
#include <fstream>
#include <sstream>

#include "chunkdb/chunk_columns.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunk_coordinate_index.hpp"
#include "sectioned_chunk_form.hpp"
#include "typed_chunk_form.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "login_helpers.hpp"
#include "audit_log.hpp"
#include "txn_test_utils.hpp"

namespace {
using namespace chunkdb;
using Parameters = std::vector<std::optional<std::string>>;

struct Fixture {
    test::ScopedTempDir directory{"chunkdb-cql-chunk-model"};
    std::shared_ptr<TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    SessionState session;
    explicit Fixture(QueryLimits limits = {}) {
        CatalogConfig config;
        config.data_dir = directory.path();
        config.background_maintenance = false;
        config.query_limits = limits;
        catalog = std::make_shared<TableCatalog>(config);
        engine = std::make_unique<CommandEngine>(
            EngineConfig{.require_auth = false, .txn_max_duration = txn_test::kTxnDuration}, catalog);
        assert(engine->Execute(session, "HELLO 3\r\n").starts_with("%"));
    }
    std::string Run(std::string_view statement, const Parameters& parameters = {}) {
        return engine->Execute(session, std::string(statement) + "\r\n", parameters);
    }
};

void Reply(const std::string& actual, std::string_view expected) {
    if (actual != expected) {
        std::cerr << "expected " << expected << ", received " << actual << '\n';
        assert(false);
    }
}

void Error(const std::string& actual, std::string_view code) {
    if (!actual.starts_with("-ERR " + std::string(code) + " ")) {
        std::cerr << "expected " << code << ", received " << actual << '\n';
        assert(false);
    }
}

std::uint64_t Revision(const std::string& reply) {
    if (!reply.starts_with(":")) std::cerr << "expected producing revision, received " << reply << '\n';
    assert(reply.starts_with(":"));
    std::uint64_t revision = 0U;
    const auto parsed = std::from_chars(reply.data() + 1U, reply.data() + reply.size() - 2U, revision);
    assert(parsed.ec == std::errc{} && parsed.ptr == reply.data() + reply.size() - 2U && revision != 0U);
    return revision;
}

std::span<const std::uint8_t> Bulk(const std::string& reply) {
    assert(reply.starts_with("$"));
    const auto end = reply.find("\r\n");
    std::size_t count = 0U;
    const auto parsed = std::from_chars(reply.data() + 1U, reply.data() + end, count);
    assert(parsed.ec == std::errc{} && parsed.ptr == reply.data() + end && end + 4U + count == reply.size());
    assert(reply.ends_with("\r\n"));
    return {reinterpret_cast<const std::uint8_t*>(reply.data() + end + 2U), count};
}

ChunkState Read(Fixture& fixture, std::string_view command, std::string_view name = "t", bool private_state = false) {
    const auto reply = fixture.Run(command);
    const auto bytes = Bulk(reply);
    const auto header = ParseChunkFormSections(bytes, bytes.size(), ChunkFormReadMode::kRead).header;
    assert(((header.flags & kChunkFormPrivate) != 0U) == private_state);
    if (private_state) assert(header.chunk_version == 0U && header.commit_time_ms == 0U);
    else assert(header.chunk_version != 0U && header.commit_time_ms != 0U);
    const auto geometry = fixture.catalog->Require(name)->geometry();
    auto state = DecodeSectionedChunkState(geometry, bytes, kVarMaxChunkBytesLimit);
    state.version = header.chunk_version;
    state.commit_time_ms = header.commit_time_ms;
    state.written = true;
    return state;
}

std::string Form(const Geometry& geometry, const ChunkState& state, std::span<const std::size_t> projection = {}) {
    const auto bytes = EncodeSectionedChunkState(geometry, state, kVarMaxChunkBytesLimit, projection);
    return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

constexpr std::string_view kUnchanged = "%3\r\n$6\r\nchunks\r\n:0\r\n$6\r\nblocks\r\n:0\r\n$8\r\nversions\r\n*0\r\n";

void SelectionWrites() {
    Fixture f;
    Reply(f.Run("CREATE TABLE t (n u8 CHECK (n < 100), label text(8) DEFAULT 'x', stamp u64 DEFAULT COMMIT_TIME, "
        "seen u64) CHUNK 2 x 2 CHUNK COLUMNS (owner u8 DEFAULT 3)"), "+OK\r\n");
    Reply(f.Run("SET AREA -1 0 TO 1 0 IN t n=9"), kUnchanged);
    Reply(f.Run("GET CHUNK 0 0 FROM t"), "_\r\n");
    const auto inserted = f.Run("SET BLOCKS -1 0 TO 2 0 IN t n=pos_x+2, seen=NOW() WHERE NOT EXISTS RETURNING OLD *");
    assert(inserted.starts_with("%4\r\n$6\r\nchunks\r\n:3\r\n$6\r\nblocks\r\n:4\r\n"));
    assert(inserted.ends_with("$4\r\nrows\r\n*0\r\n"));
    const auto center = Read(f, "GET CHUNK 0 0 FROM t");
    for (const auto* coord : {"-1 0", "0 0", "1 0"}) {
        const auto state = Read(f, "GET CHUNK " + std::string(coord) + " FROM t");
        assert(state.version == center.version && state.commit_time_ms == center.commit_time_ms);
    }
    const auto time = ":" + std::to_string(center.commit_time_ms) + "\r\n";
    Reply(f.Run("GET BLOCK -1 0 FROM t"), "*4\r\n:1\r\n$1\r\nx\r\n" + time + time);
    Reply(f.Run("GET BLOCK 3 0 FROM t"), "_\r\n");
    const auto line = "SET BLOCKS -1 0 TO 1 0 IN t label=$2,n=n+1 WHERE chunk.owner=3 AND n>=$1 RETURNING OLD n,label";
    const auto plan = f.engine->PlanPayload(f.session, line);
    assert(plan.plan == CommandEngine::PayloadPlan::kParameters && (plan.parameter_limits == std::vector<std::size_t>{8U, 8U}));
    const auto reply = f.Run(line, {std::string(1U, 2) + std::string(7U, '\0'), "new"});
    const auto next = Read(f, "GET CHUNK 0 0 FROM t");
    assert(next.version > center.version);
    Reply(reply, "%4\r\n$6\r\nchunks\r\n:1\r\n$6\r\nblocks\r\n:2\r\n$8\r\nversions\r\n*1\r\n*3\r\n:0\r\n:0\r\n:" +
        std::to_string(next.version) + "\r\n$4\r\nrows\r\n*2\r\n*4\r\n:0\r\n:0\r\n:2\r\n$1\r\nx\r\n*4\r\n:1\r\n:0\r\n:3\r\n$1\r\nx\r\n");
    Reply(f.Run("SET AREA AROUND 0 0 RADIUS 1 IN t n=n"), kUnchanged);
    const auto before = f.Run("GET AREA -1 0 TO 1 0 FROM t");
    Error(f.Run("SET AREA -1 0 TO 1 0 IN t n=99+pos_x WHERE EXISTS"), "CHECK_FAILED");
    Error(f.Run("SET AREA -1 0 TO 1 0 IN t n=1+pos_x*pos_x*70 WHERE EXISTS"), "OUT_OF_RANGE");
    Error(f.Run("SET BLOCKS -1 0 TO 2 0 IN t n=1 WHERE EXISTS AND 1/(2-pos_x)>0"), "INVALID_ARGUMENT");
    Reply(f.Run("GET AREA -1 0 TO 1 0 FROM t"), before);
    const auto updated = f.Run("SET AREA AROUND 0 0 RADIUS 1 IN t n=n+1 WHERE label='x' RETURNING NEW n,stamp");
    const auto right = Read(f, "GET CHUNK 1 0 FROM t");
    const auto stamp = ":" + std::to_string(right.commit_time_ms) + "\r\n";
    assert(updated.ends_with("*2\r\n*4\r\n:-1\r\n:0\r\n:2\r\n" + stamp + "*4\r\n:2\r\n:0\r\n:5\r\n" + stamp));
    assert(Read(f, "GET CHUNK 0 0 FROM t").version == next.version);
    assert(f.Run("DELETE BLOCKS -1 0 TO 1 0 FROM t WHERE label='new' RETURNING n").ends_with(
        "*2\r\n*3\r\n:0\r\n:0\r\n:3\r\n*3\r\n:1\r\n:0\r\n:4\r\n"));
    Reply(f.Run("GET BLOCK 0 0 FROM t"), "_\r\n");
    Reply(f.Run("GET BLOCK 2 0 FROM t COLUMNS n"), "*1\r\n:5\r\n");
    Reply(f.Run("DELETE AREA 0 0 TO 0 0 FROM t"), kUnchanged);
    Error(f.Run("DELETE AREA 0 0 0 TO 1 1 1 FROM t"), "INVALID_ARGUMENT");
    Error(f.Run("SET BLOCKS 1 0 TO 0 0 IN t n=9"), "INVALID_ARGUMENT");
}

void ConditionalChunkBatch() {
    Fixture f;
    Reply(f.Run("CREATE TABLE t (n u8, name text(8)) CHUNK 2 x 2 CHUNK COLUMNS (owner u8 DEFAULT 0)"), "+OK\r\n");
    const auto version = Revision(f.Run("SET BLOCK 0 0 IN t n=7,name='one'"));
    const auto metadata = Revision(f.Run("SET CHUNK 1 0 IN t META owner=3"));
    const auto geometry = f.catalog->Require("t")->geometry();
    const auto data = Form(geometry, Read(f, "GET CHUNK 0 0 FROM t"));
    const auto meta = Form(geometry, Read(f, "GET CHUNK 1 0 FROM t"));
    const auto command = "SET CHUNKS IN t (-1 0 $2 IF VERSION 0), (1 0 $1 IF ABSENT)";
    const auto plan = f.engine->PlanPayload(f.session, command);
    assert(plan.plan == CommandEngine::PayloadPlan::kParameters && plan.parameter_limits.size() == 2U);
    assert(plan.parameter_limits[0] == plan.parameter_limits[1] && plan.parameter_limits[1] >= data.size());
    Reply(f.Run(command, {data, meta}), "-ERR VERSION_MISMATCH reason=if_absent chunk=1,0 current=" +
        std::to_string(metadata) + "\r\n");
    Reply(f.Run("SET CHUNKS IN t (1 0 $2 IF VERSION 0), (0 0 $1 IF VERSION 0)", {meta, data}),
        "-ERR VERSION_MISMATCH reason=if_version chunk=0,0 current=" + std::to_string(version) + "\r\n");
    Error(f.Run("SET CHUNKS IN t (-1 0 $1), (-1 0 $2)", {meta, data}), "INVALID_ARGUMENT");
    Error(f.Run(command, {std::nullopt, meta}), "INVALID_ARGUMENT");
    Error(f.Run(command, {Form(geometry, Read(f, "GET CHUNK 0 0 FROM t"), std::vector<std::size_t>{0U}), meta}),
        "INVALID_ARGUMENT");
    Reply(f.Run("GET CHUNK -1 0 FROM t"), "_\r\n");
    const auto empty = Revision(f.Run("SET CHUNK 1 0 IN t META owner=0"));
    const auto applied = f.Run(command, {data, meta});
    assert(applied.starts_with("%3\r\n$6\r\nchunks\r\n:2\r\n$6\r\nblocks\r\n:1\r\n"));
    const auto state = Read(f, "GET CHUNK 1 0 FROM t");
    assert(state.version > empty && state.version == Read(f, "GET CHUNK -1 0 FROM t").version);
    Reply(f.Run("GET BLOCK 2 0 FROM t"), "*2\r\n:7\r\n$3\r\none\r\n");
    Reply(f.Run("SET CHUNKS IN t (0 0 $1 IF VERSION " + std::to_string(version) + "), (1 0 $2)", {data, data}), kUnchanged);
    // A transaction compares its reads at COMMIT instead of these versions.
    Reply(f.Run("BEGIN"), "+OK\r\n");
    Error(f.Run("SET CHUNKS IN t (-1 0 $1 IF VERSION 0)", {data}), "INVALID_ARGUMENT");
    Error(f.Run("SET CHUNKS IN t (5 0 $1 IF ABSENT)", {data}), "INVALID_ARGUMENT");
    Reply(f.Run("ROLLBACK"), "+OK\r\n");
    Reply(f.Run("ALTER TABLE t ADD COLUMN k u8 DEFAULT 0"), "+OK\r\n");
    Error(f.Run(command, {data, meta}), "SCHEMA_MISMATCH");
}

std::string PrivateReply(unsigned chunks, unsigned blocks, bool rows = false) {
    return std::string(rows ? "%4" : "%3") + "\r\n$6\r\nchunks\r\n:" + std::to_string(chunks) +
        "\r\n$6\r\nblocks\r\n:" + std::to_string(blocks) + "\r\n$8\r\nversions\r\n_\r\n" + (rows ? "$4\r\nrows\r\n" : "");
}

// Inside a transaction the statements stage private copies: they see its
// earlier writes, a refused one stages nothing, and COMMIT publishes all.
void GroupWritesInTransactions() {
    Fixture f;
    Reply(f.Run("CREATE TABLE t (n u8 CHECK (n < 100), stamp u64 DEFAULT COMMIT_TIME) CHUNK 2 x 2"), "+OK\r\n");
    Reply(f.Run("CREATE TABLE u (n u8, name text(8)) CHUNK 2 x 2"), "+OK\r\n");
    Revision(f.Run("SET BLOCK 0 0 IN t n=1"));
    Revision(f.Run("SET BLOCK 2 0 IN t n=2"));
    Revision(f.Run("SET BLOCK 0 0 IN u n=5,name='five'"));
    const auto form = Form(f.catalog->Require("u")->geometry(), Read(f, "GET CHUNK 0 0 FROM u", "u"));

    Reply(f.Run("BEGIN READ ONLY"), "+OK\r\n");
    Error(f.Run("SET AREA 0 0 TO 1 0 IN t n=9"), "INVALID_ARGUMENT");
    Error(f.Run("SET CHUNKS IN u (0 0 $1)", {form}), "INVALID_ARGUMENT");
    Reply(f.Run("ROLLBACK"), "+OK\r\n");

    Reply(f.Run("BEGIN"), "+OK\r\n");
    Reply(f.Run("SET BLOCK 1 0 IN t n=3"), "_\r\n");
    Reply(f.Run("SET AREA 0 0 TO 1 0 IN t n=n+10 RETURNING OLD n"), PrivateReply(2U, 3U, true) +
        "*3\r\n*3\r\n:0\r\n:0\r\n:1\r\n*3\r\n:1\r\n:0\r\n:3\r\n*3\r\n:2\r\n:0\r\n:2\r\n");
    Reply(f.Run("GET BLOCK 1 0 FROM t COLUMNS n"), "*1\r\n:13\r\n");
    // The second chunk fails its check, and the first keeps its value.
    Error(f.Run("SET AREA 0 0 TO 1 0 IN t n=n+88 WHERE n<13"), "CHECK_FAILED");
    Reply(f.Run("GET BLOCK 0 0 FROM t COLUMNS n"), "*1\r\n:11\r\n");
    Error(f.Run("SET AREA 0 0 TO 1 0 IN t stamp=NOW()"), "INVALID_ARGUMENT");
    Error(f.Run("SET AREA 0 0 TO 1 0 IN t n=n+1 RETURNING NEW stamp"), "INVALID_ARGUMENT");
    Reply(f.Run("SET CHUNKS IN u (3 0 $1), (0 0 $2)", {form, form}), PrivateReply(1U, 1U));
    Reply(f.Run("DELETE BLOCKS 2 0 TO 3 0 FROM t RETURNING n"), PrivateReply(1U, 1U, true) + "*1\r\n*3\r\n:2\r\n:0\r\n:12\r\n");
    Reply(f.Run("SET AREA 0 0 TO 1 0 IN t n=n"), PrivateReply(0U, 0U));
    assert(f.Run("COMMIT").starts_with("%2\r\n$3\r\ntxn\r\n:"));
    Reply(f.Run("GET BLOCK 0 0 FROM t COLUMNS n"), "*1\r\n:11\r\n");
    Reply(f.Run("GET BLOCK 1 0 FROM t COLUMNS n"), "*1\r\n:13\r\n");
    Reply(f.Run("GET BLOCK 2 0 FROM t"), "_\r\n");
    Reply(f.Run("GET BLOCK 6 0 FROM u"), "*2\r\n:5\r\n$4\r\nfive\r\n");

    // A chunk the statement selected and left alone is a dependency too.
    SessionState other;
    assert(f.engine->Execute(other, "HELLO 3\r\n").starts_with('%'));
    Reply(f.Run("BEGIN"), "+OK\r\n");
    Reply(f.Run("SET AREA 0 0 TO 4 0 IN t n=50 WHERE n=13"), PrivateReply(1U, 1U));
    Revision(f.engine->Execute(other, "SET BLOCK 8 0 IN t n=9\r\n"));
    Error(f.Run("COMMIT"), "CONFLICT");
    Reply(f.Run("GET BLOCK 1 0 FROM t COLUMNS n"), "*1\r\n:13\r\n");

    // BEGIN ID covers the statement: the repeat answers the first commit.
    const auto repeat = [&] {
        Reply(f.Run("BEGIN ID $1", {"area"}), "+OK\r\n");
        Reply(f.Run("SET AREA 0 0 TO 0 0 IN t n=n+1"), PrivateReply(1U, 2U));
        return f.Run("COMMIT");
    };
    const auto first = repeat();
    assert(first.starts_with("%2\r\n$3\r\ntxn\r\n:"));
    Reply(repeat(), first);
    Reply(f.Run("GET BLOCK 1 0 FROM t COLUMNS n"), "*1\r\n:14\r\n");

    Fixture small(QueryLimits{.txn_max_written_chunks = 2U});
    Reply(small.Run("CREATE TABLE t (n u8) CHUNK 2 x 2"), "+OK\r\n");
    Reply(small.Run("BEGIN"), "+OK\r\n");
    Reply(small.Run("SET BLOCK 4 0 IN t n=1"), "_\r\n");
    Error(small.Run("SET AREA 0 0 TO 1 0 IN t n=1 WHERE NOT EXISTS"), "INVALID_ARGUMENT");
    Reply(small.Run("GET BLOCK 0 0 FROM t"), "_\r\n");
    Reply(small.Run("SET BLOCKS 3 0 TO 4 0 IN t n=2 WHERE NOT EXISTS OR n=1"), PrivateReply(2U, 2U));
    Revision(small.Run("COMMIT"));
    Reply(small.Run("GET BLOCK 3 0 FROM t"), "*1\r\n:2\r\n");
    Reply(small.Run("GET BLOCK 4 0 FROM t"), "*1\r\n:2\r\n");
}

// The limit on text and bytes values applies to the chunk the statement
// leaves: block 0 grows before block 1 shrinks by as much.
void SelectionVariableValues() {
    Fixture f;
    Reply(f.Run("CREATE TABLE t (n u8 DEFAULT 0, a text(8), b text(8)) CHUNK 2 x 2"), "+OK\r\n");
    Revision(f.Run("SET BLOCK 0 0 IN t a='x',b='12345678'"));
    Revision(f.Run("SET BLOCK 1 0 IN t a='12345678',b='y'"));
    // Four entries of 12 bytes and 18 bytes of values.
    Reply(f.Run("ALTER TABLE t SET var_max_chunk_bytes=66"), "+OK\r\n");
    Error(f.Run("SET AREA 0 0 TO 0 0 IN t a='12345678'"), "INVALID_ARGUMENT");
    Reply(f.Run("GET BLOCK 0 0 FROM t COLUMNS a"), "*1\r\n$1\r\nx\r\n");
    assert(f.Run("SET AREA 0 0 TO 0 0 IN t a=b").starts_with("%3\r\n$6\r\nchunks\r\n:1\r\n$6\r\nblocks\r\n:2\r\n"));
    Reply(f.Run("GET BLOCK 0 0 FROM t COLUMNS a, b"), "*2\r\n$8\r\n12345678\r\n$8\r\n12345678\r\n");
    Reply(f.Run("GET BLOCK 1 0 FROM t COLUMNS a, b"), "*2\r\n$1\r\ny\r\n$1\r\ny\r\n");
    assert(f.Run("DELETE AREA 0 0 TO 0 0 FROM t WHERE b='y'").starts_with("%3\r\n$6\r\nchunks\r\n:1\r\n$6\r\nblocks\r\n:1\r\n"));
    Reply(f.Run("GET BLOCK 1 0 FROM t"), "_\r\n");
    Reply(f.Run("GET BLOCK 0 0 FROM t COLUMNS a"), "*1\r\n$8\r\n12345678\r\n");
}

// A column named twice is returned twice, and each time counts toward the
// reply limit.
void SelectionReturnsRepeatedColumns() {
    const std::string seed = "SET BLOCK 0 0 IN t n=1,name='" + std::string(64U, 'x') + "'";
    const std::string name = "$64\r\n" + std::string(64U, 'x') + "\r\n";
    Fixture f(QueryLimits{.max_area_response_bytes = 240U});
    Reply(f.Run("CREATE TABLE t (n u8, name text(64)) CHUNK 2 x 2"), "+OK\r\n");
    Revision(f.Run(seed));
    const auto once = f.Run("SET AREA 0 0 TO 0 0 IN t n=n+1 RETURNING NEW name, n, n");
    assert(once.starts_with("%4\r\n") &&
        once.ends_with("$4\r\nrows\r\n*1\r\n*5\r\n:0\r\n:0\r\n" + name + ":2\r\n:2\r\n"));
    for (const std::string statement : {"SET AREA 0 0 TO 0 0 IN t n=n+1 RETURNING OLD name, name, name",
             "SET AREA 0 0 TO 0 0 IN t n=n+1 RETURNING NEW name, name, name",
             "DELETE AREA 0 0 TO 0 0 FROM t RETURNING name, name, name"}) {
        const auto refused = f.Run(statement);
        Error(refused, "OUT_OF_RANGE");
        assert(refused.find("reason=returning_limit") != std::string::npos);
        Reply(f.Run("GET BLOCK 0 0 FROM t COLUMNS n"), "*1\r\n:2\r\n");
    }
    Reply(f.Run("BEGIN"), "+OK\r\n");
    Reply(f.Run("DELETE AREA 0 0 TO 0 0 FROM t RETURNING n, name, n"), PrivateReply(1U, 1U, true) +
        "*1\r\n*5\r\n:0\r\n:0\r\n:2\r\n" + name + ":2\r\n");
    Reply(f.Run("ROLLBACK"), "+OK\r\n");
}

void ConcurrentChunkBatches() {
    Fixture f;
    Reply(f.Run("CREATE TABLE t (n u8) CHUNK 2 x 2"), "+OK\r\n");
    Revision(f.Run("SET BLOCK 0 0 IN t n=1"));
    Revision(f.Run("SET BLOCK 2 0 IN t n=2"));
    const auto geometry = f.catalog->Require("t")->geometry();
    const auto a = Form(geometry, Read(f, "GET CHUNK 0 0 FROM t"));
    const auto b = Form(geometry, Read(f, "GET CHUNK 1 0 FROM t"));
    SessionState other;
    assert(f.engine->Execute(other, "HELLO 3\r\n").starts_with('%'));
    // Opposite input orders must take the same lock order. Exactly one
    // writer observes both targets absent.
    std::latch start(2);
    const Parameters forms{a, b};
    auto concurrent = std::async(std::launch::async, [&] {
        start.arrive_and_wait();
        return f.engine->Execute(other, "SET CHUNKS IN t (3 0 $1 IF ABSENT), (2 0 $2 IF ABSENT)\r\n", forms);
    });
    start.arrive_and_wait();
    const auto forward = f.Run("SET CHUNKS IN t (2 0 $1 IF ABSENT), (3 0 $2 IF ABSENT)", forms);
    const auto reverse = concurrent.get();
    const bool won = forward.starts_with('%');
    assert(won != reverse.starts_with('%'));
    const auto version = Read(f, "GET CHUNK 2 0 FROM t").version;
    assert(Read(f, "GET CHUNK 3 0 FROM t").version == version);
    Reply(won ? reverse : forward, "-ERR VERSION_MISMATCH reason=if_absent chunk=2,0 current=" +
        std::to_string(version) + "\r\n");
    Reply(f.Run("GET BLOCK 4 0 FROM t"), won ? "*1\r\n:1\r\n" : "*1\r\n:2\r\n");
    Reply(f.Run("GET BLOCK 6 0 FROM t"), won ? "*1\r\n:2\r\n" : "*1\r\n:1\r\n");
}

void GroupWriteLimitsAndRollback() {
    Fixture f(QueryLimits{.max_area_chunks = 3U, .max_area_response_bytes = 100U, .txn_max_written_chunks = 2U});
    Reply(f.Run("CREATE TABLE t (n u8) CHUNK 2 x 2"), "+OK\r\n");
    Error(f.Run("SET AREA 0 0 TO 4 0 IN t n=1 WHERE NOT EXISTS"), "INVALID_ARGUMENT");
    Error(f.Run("SET AREA 0 0 TO 2 0 IN t n=1 WHERE NOT EXISTS"), "INVALID_ARGUMENT");
    const auto refused = f.Run("SET AREA 0 0 TO 1 0 IN t n=1 WHERE NOT EXISTS RETURNING *");
    Error(refused, "OUT_OF_RANGE");
    assert(refused.find("reason=returning_limit") != std::string::npos);
    Reply(f.Run("GET CHUNK 0 0 FROM t"), "_\r\n");
    Reply(f.Run("GET CHUNK 1 0 FROM t"), "_\r\n");
    Fixture tiny(QueryLimits{.max_area_response_bytes = 32U});
    Reply(tiny.Run("CREATE TABLE t (n u8) CHUNK 2 x 2"), "+OK\r\n");
    Error(tiny.Run("SET AREA 0 0 TO 1 0 IN t n=1 WHERE NOT EXISTS"), "OUT_OF_RANGE");
    Reply(tiny.Run("GET CHUNK 0 0 FROM t"), "_\r\n");
    Fixture regular;
    Reply(regular.Run("CREATE TABLE t (n u8) CHUNK 2 x 2"), "+OK\r\n");
    Reply(regular.Run("CREATE TABLE big (n u8) CHUNK 256 x 256"), "+OK\r\n");
    const auto over = regular.Run("SET AREA 0 0 TO 1 0 IN big n=1 WHERE NOT EXISTS RETURNING n");
    Error(over, "OUT_OF_RANGE");
    assert(over.find("max_returning_rows") != std::string::npos);
    Reply(regular.Run("GET CHUNK 0 0 FROM big"), "_\r\n");
    Reply(regular.Run("GET CHUNK 1 0 FROM big"), "_\r\n");
    const auto command = "SET AREA 0 0 TO 1 0 IN t n=1 WHERE NOT EXISTS RETURNING *\r\n";
    std::unique_ptr<ReplyContinuation> stream;
    {
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_TXN_APPEND_FAIL_AT", "1");
        const auto failed = regular.engine->Execute(regular.session, command, {}, &stream);
        Error(failed, "INTERNAL");
        assert(!stream);
    }
    Reply(regular.Run("GET CHUNK 0 0 FROM t"), "_\r\n");
    Reply(regular.Run("GET CHUNK 1 0 FROM t"), "_\r\n");
    Reply(regular.engine->Execute(regular.session, command, {}, &stream), "");
    assert(stream);
    std::string joined;
    while (!stream->done()) joined += stream->Next(3U);
    assert(joined.size() == stream->encoded_size() && joined.find("$4\r\nrows\r\n*8\r\n") != std::string::npos);
    const auto before = regular.Run("GET AREA 0 0 TO 1 0 FROM t");
    const std::function<void(std::size_t)> refuse = [](std::size_t) { throw ReplyAdmissionError("full"); };
    Error(regular.engine->Execute(regular.session, "DELETE AREA 0 0 TO 1 0 FROM t\r\n", {}, &stream, &refuse), "BUSY");
    Reply(regular.Run("GET AREA 0 0 TO 1 0 FROM t"), before);
    // The committed record is visible but not known to be durable: neither
    // the counts nor the rows may reach the client.
    Fixture uncertain;
    Reply(uncertain.Run("CREATE TABLE t (n u8) CHUNK 2 x 2"), "+OK\r\n");
    std::unique_ptr<ReplyContinuation> withheld;
    {
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_TXN_COMMIT_INTENT_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", "1");
        const auto unknown = uncertain.engine->Execute(uncertain.session, command, {}, &withheld);
        Error(unknown, "OUTCOME_UNKNOWN");
        assert(unknown.find("stage=transaction_commit_sync") != std::string::npos && !withheld);
    }
    Error(uncertain.Run("DELETE AREA 0 0 TO 1 0 FROM t"), "INTERNAL");
}

void MetadataProjectionAndTombstone() {
    Fixture f;
    Reply(f.Run("CREATE TABLE t (a u8 DEFAULT 7, b u16 DEFAULT 9) CHUNK 2 x 2 CHUNK COLUMNS (owner u8 DEFAULT 0, tag bytes(128) NULL)"), "+OK\r\n");
    Reply(f.Run("GET CHUNK 0 0 FROM t"), "_\r\n");
    const auto plan = f.engine->PlanPayload(f.session, "SET CHUNK 0 0 IN t META owner=$1, tag=$2\r\n");
    assert(plan.plan == CommandEngine::PayloadPlan::kParameters);
    assert((plan.parameter_limits == std::vector<std::size_t>{8U, 128U}));
    const auto first = Revision(f.Run("SET CHUNK 0 0 IN t META owner=3, tag=$1", {"abc"}));
    auto state = Read(f, "GET CHUNK 0 0 FROM t");
    assert(state.version == first && state.presence_bitmap == std::vector<std::uint8_t>{0U});
    assert(f.Run("SHOW TABLE STATS t").find("$14\r\npresent_blocks\r\n:0\r\n") != std::string::npos);
    const auto table = f.catalog->Require("t");
    auto geometry = table->geometry();
    const auto metadata = DecodeChunkColumns(geometry.chunk_schema(), state.chunk_columns->bytes);
    assert(std::get<std::uint64_t>(metadata[0]) == 3U && std::get<BytesValue>(metadata[1]).bytes.size() == 3U);
    Reply(f.Run("ALTER TABLE t SET var_max_chunk_bytes=16"), "+OK\r\n");
    const auto full_state = Form(geometry, state);
    const auto full_plan = f.engine->PlanPayload(f.session, "SET CHUNK 0 0 IN t $1\r\n");
    assert(full_plan.plan == CommandEngine::PayloadPlan::kParameters && full_plan.parameter_limits.size() == 1U);
    assert(full_plan.parameter_limits[0] >= full_state.size());
    Revision(f.Run("SET CHUNK 0 0 IN t $1", {full_state}));
    Revision(f.Run("SET BLOCK 0 0 IN t a=11, b=12"));
    state = Read(f, "GET CHUNK 0 0 FROM t");
    {
        auto lease = table->Acquire();
        lease->store().SetBlockInState(state, 0, 0, {{"a", std::uint64_t{5U}}, {"b", std::uint64_t{99U}}});
        lease->store().SetBlockInState(state, 1, 0, {{"a", std::uint64_t{6U}}});
    }
    const std::vector<std::size_t> projection{0U};
    const auto patch = Form(geometry, state, projection);
    Revision(f.Run("SET CHUNK 0 0 IN t COLUMNS a $1", {patch}));
    assert(f.Run("SHOW TABLE STATS t").find("$14\r\npresent_blocks\r\n:2\r\n") != std::string::npos);
    Reply(f.Run("GET BLOCK 0 0 FROM t"), "*2\r\n:5\r\n:12\r\n");
    Error(f.Run("SET CHUNK 0 0 IN t COLUMNS a $1 IF ABSENT", {patch}), "VERSION_MISMATCH");
    const auto described = f.Run("DESCRIBE t");
    assert(described.find("chunk_columns") != std::string::npos && described.find("owner") != std::string::npos);
    Revision(f.Run("DELETE BLOCK 0 0 FROM t"));
    Revision(f.Run("DELETE BLOCK 1 0 FROM t"));
    const auto last = Revision(f.Run("SET CHUNK 0 0 IN t META owner=0, tag=NULL"));
    {
        auto lease = table->Acquire();
        lease->store().CheckpointForTests(0, 0);
    }
    state = Read(f, "GET CHUNK 0 0 FROM t");
    assert(state.version == last && state.presence_bitmap == std::vector<std::uint8_t>{0U});
    assert(f.Run("SCAN CHUNKS FROM t").starts_with("%5\r\n$6\r\nchunks\r\n*0\r\n"));
    assert(f.Run("SCAN CHUNKS FROM t SINCE 0 WITH DATA").starts_with(
        "%5\r\n$6\r\nchunks\r\n*1\r\n*4\r\n:0\r\n:0\r\n:" + std::to_string(last) + "\r\n_\r\n"));
    Revision(f.Run("SET CHUNK 0 0 IN t COLUMNS a $1 IF ABSENT", {patch}));
    Reply(f.Run("GET BLOCK 0 0 FROM t"), "*2\r\n:5\r\n:9\r\n");
    Error(f.Run("GET BLOCK 0 0 0 FROM t"), "INVALID_ARGUMENT");
    Error(f.Run("GET CHUNK 0 0 0 FROM t"), "INVALID_ARGUMENT");
    Error(f.Run("GET AREA 0 0 0 TO 1 1 1 FROM t"), "INVALID_ARGUMENT");
}

void RequiredMetadataAndPrivateForms() {
    Fixture f;
    Reply(f.Run("CREATE TABLE t (a u8 DEFAULT 0) CHUNK 2 x 2 CHUNK COLUMNS (owner u8 REQUIRED)"), "+OK\r\n");
    const auto table = f.catalog->Require("t");
    ChunkState patch_state;
    {
        auto lease = table->Acquire();
        patch_state = lease->store().ReadChunkState(0, 0);
    }
    const std::vector<std::size_t> projection{0U};
    const auto patch = Form(table->geometry(), patch_state, projection);
    Error(f.Run("SET CHUNK 0 0 IN t COLUMNS a $1", {patch}), "INVALID_ARGUMENT");
    Reply(f.Run("BEGIN"), "+OK\r\n");
    Error(f.Run("SET CHUNK 0 0 IN t COLUMNS a $1", {patch}), "INVALID_ARGUMENT");
    Reply(f.Run("SET CHUNK 0 0 IN t META owner=0"), "_\r\n");
    const auto own = Read(f, "GET CHUNK 0 0 FROM t", "t", true);
    assert(own.chunk_columns && own.presence_bitmap == std::vector<std::uint8_t>{0U});
    Revision(f.Run("COMMIT"));
    Read(f, "GET CHUNK 0 0 FROM t");
    {
        auto current = table->Acquire();
        current->store().CheckpointForTests(0, 0);
        const auto root = f.directory.path() / "tables/t";
        assert(!std::filesystem::exists(ChunkDataPath(root, current->store().geometry(), {0, 0})));
        assert(!std::filesystem::exists(ChunkWalPath(root, current->store().geometry(), {0, 0})));
    }
    Reply(f.Run("ALTER TABLE t ADD CHUNK COLUMN extra u8 DEFAULT 4"), "+OK\r\n");
    auto state = Read(f, "GET CHUNK 0 0 FROM t");
    assert(DecodeChunkColumns(table->Info().chunk_schema, state.chunk_columns->bytes).size() == 2U);
    Error(f.Run("ALTER TABLE t ADD CHUNK COLUMN needs u8 REQUIRED"), "INVALID_ARGUMENT");
    Reply(f.Run("ALTER TABLE t RENAME CHUNK COLUMN extra TO renamed"), "+OK\r\n");
    Reply(f.Run("ALTER TABLE t DROP CHUNK COLUMN renamed"), "+OK\r\n");
}

void MigrationDomains() {
    Fixture f;
    Reply(f.Run("MIGRATE 'create' CREATE TABLE t (a u8 DEFAULT 0) CHUNK 2 x 2 CHUNK COLUMNS (owner u8 DEFAULT 0)"), "+applied\r\n");
    const auto table = f.catalog->Require("t");
    assert(std::filesystem::is_regular_file(f.directory.path() / "tables/t" / kChunkIndexFileName));
    Revision(f.Run("SET CHUNK 0 0 IN t META owner=3"));
    Reply(f.Run("MIGRATE 'add' ALTER TABLE t ADD CHUNK COLUMN extra u8 DEFAULT 4"), "+applied\r\n");
    const auto info = table->Info();
    assert(info.schema.version == 2U && info.chunk_schema.version == 2U && info.schema.columns.size() == 1U);
    Reply(f.Run("MIGRATE 'noop' ALTER TABLE t ADD CHUNK COLUMN IF NOT EXISTS extra u8 DEFAULT 99"), "+applied\r\n");
    Reply(f.Run("MIGRATE 'noop' ALTER TABLE t ADD CHUNK COLUMN IF NOT EXISTS extra u8 DEFAULT 99"), "+skipped\r\n");
    Reply(f.Run("MIGRATE 'absent' ALTER TABLE t DROP CHUNK COLUMN IF EXISTS a"), "+applied\r\n");
    assert(table->Info().schema.version == info.schema.version && table->Info().schema.columns.size() == 1U);
    Revision(f.Run("SET CHUNK 0 0 IN t META owner=0"));
    {
        auto current = table->Acquire();
        current->store().CheckpointForTests(0, 0);
        const auto root = f.directory.path() / "tables/t";
        assert(!std::filesystem::exists(ChunkDataPath(root, current->store().geometry(), {0, 0})));
        assert(!std::filesystem::exists(ChunkWalPath(root, current->store().geometry(), {0, 0})));
    }
    Error(f.Run("MIGRATE 'required' ALTER TABLE t ADD CHUNK COLUMN needs u8 REQUIRED"), "INVALID_ARGUMENT");
    Reply(f.Run("MIGRATE 'rename' ALTER TABLE t RENAME CHUNK COLUMN extra TO renamed"), "+applied\r\n");
    Reply(f.Run("MIGRATE 'drop' ALTER TABLE t DROP CHUNK COLUMN renamed"), "+applied\r\n");
}

void TransactionForms() {
    Fixture f;
    Reply(f.Run("CREATE TABLE t (a u8 DEFAULT 0, b u8 DEFAULT 9) CHUNK 2 x 2 CHUNK COLUMNS (owner u8 DEFAULT 0)"), "+OK\r\n");
    Revision(f.Run("SET BLOCK 0 0 IN t a=11, b=12"));
    Revision(f.Run("SET CHUNK 0 0 IN t META owner=3"));
    const auto table = f.catalog->Require("t");
    const auto geometry = table->geometry();
    auto replacement = Read(f, "GET CHUNK 0 0 FROM t");
    {
        auto lease = table->Acquire();
        lease->store().SetBlockInState(replacement, 0, 0, {{"a", std::uint64_t{42U}}, {"b", std::uint64_t{99U}}});
    }
    replacement.chunk_columns = std::make_shared<const ChunkColumnState>(AssignChunkColumns(
        geometry.chunk_schema(), replacement.chunk_columns.get(), {{"owner", std::uint64_t{8U}}}, false));
    const std::vector<std::size_t> projection{0U};
    const auto partial = Form(geometry, replacement, projection);
    const auto full = Form(geometry, replacement);
    Reply(f.Run("BEGIN"), "+OK\r\n");
    Reply(f.Run("SET CHUNK 0 0 IN t COLUMNS a $1", {partial}), "_\r\n");
    Reply(f.Run("GET BLOCK 0 0 FROM t"), "*2\r\n:42\r\n:12\r\n");
    auto own = Read(f, "GET CHUNK 0 0 FROM t", "t", true);
    assert(std::get<std::uint64_t>(DecodeChunkColumns(geometry.chunk_schema(), own.chunk_columns->bytes)[0]) == 3U);
    Reply(f.Run("SET CHUNK 0 0 IN t $1", {full}), "_\r\n");
    own = Read(f, "GET CHUNK 0 0 FROM t", "t", true);
    assert(std::get<std::uint64_t>(DecodeChunkColumns(geometry.chunk_schema(), own.chunk_columns->bytes)[0]) == 8U);
    Reply(f.Run("GET BLOCK 0 0 FROM t"), "*2\r\n:42\r\n:99\r\n");
    Reply(f.Run("ROLLBACK"), "+OK\r\n");
    Reply(f.Run("GET BLOCK 0 0 FROM t"), "*2\r\n:11\r\n:12\r\n");
    Reply(f.Run("BEGIN"), "+OK\r\n");
    Reply(f.Run("SET CHUNK 0 0 IN t COLUMNS a $1", {partial}), "_\r\n");
    Revision(f.Run("COMMIT"));
    const auto committed = Read(f, "GET CHUNK 0 0 FROM t");
    assert(std::get<std::uint64_t>(DecodeChunkColumns(geometry.chunk_schema(), committed.chunk_columns->bytes)[0]) == 3U);
}

void ScanHistoryLoss() {
    test::ScopedTempDir directory("chunkdb-cql-scan-history");
    CatalogConfig config;
    config.data_dir = directory.path();
    std::uint64_t floor = 0U;
    {
        auto catalog = std::make_shared<TableCatalog>(config);
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
        Reply(engine.Execute(session, "CREATE TABLE t (a u8 DEFAULT 0) CHUNK 2 x 2\r\n"), "+OK\r\n");
        Reply(engine.Execute(session, "COMPACT TOMBSTONES t BEFORE 0\r\n"), ":0\r\n");
        Revision(engine.Execute(session, "SET BLOCK 0 0 IN t a=1\r\n"));
        Revision(engine.Execute(session, "DELETE BLOCK 0 0 FROM t\r\n"));
        const auto table = catalog->Require("t");
        {
            auto lease = table->Acquire();
            lease->store().CheckpointForTests(0, 0);
        }
        floor = Revision(engine.Execute(session, "SET BLOCK 2 0 IN t a=2\r\n"));
    }
    {
        auto catalog = std::make_shared<TableCatalog>(config);
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
        assert(engine.Execute(session, "GET CHUNK 0 0 FROM t\r\n").starts_with("$"));
        assert(engine.Execute(session, "SHOW TABLE STATS t\r\n").find("$10\r\ntombstones\r\n:1\r\n") != std::string::npos);
        Reply(engine.Execute(session, "COMPACT TOMBSTONES t BEFORE " + std::to_string(floor + 1U) + "\r\n"),
            ":" + std::to_string(floor) + "\r\n");
        Reply(engine.Execute(session, "GET CHUNK 0 0 FROM t\r\n"), "_\r\n");
        assert(engine.Execute(session, "SHOW TABLE STATS t\r\n").find("$10\r\ntombstones\r\n:0\r\n") != std::string::npos);
    }
    for (const auto access : {AccessMode::kReadWrite, AccessMode::kReadOnly}) {
        config.access_mode = access;
        auto catalog = std::make_shared<TableCatalog>(config);
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
        const auto reply = engine.Execute(session, "SCAN CHUNKS FROM t SINCE 0 WITH DATA\r\n");
        Error(reply, "RESYNC_REQUIRED");
        assert(reply.find("reason=history_lost") != std::string::npos);
        assert(reply.find("floor=" + std::to_string(floor)) != std::string::npos);
        assert((reply.find("current=") != std::string::npos) == (access == AccessMode::kReadWrite));
        if (access == AccessMode::kReadOnly) {
            Error(engine.Execute(session, "COMPACT TOMBSTONES t BEFORE 0\r\n"), "INVALID_ARGUMENT");
            assert(engine.Execute(session, "SHOW TABLE STATS t\r\n").find("$8\r\nrevision\r\n_\r\n") != std::string::npos);
        }
    }
}

void RetainedIdentityPermissionsAndAudit() {
    Fixture f;
    Reply(f.Run("CREATE TABLE t (a u8 DEFAULT 0) CHUNK 2 x 2"), "+OK\r\n");
    const auto users = test::MakeUsers(f.directory.path(), "admin", "admin-password");
    users->Create("reader", test::PrepareLoginVerifier("reader-password", crypto::RandomBytes(16U),
        scram::kMinIterations), false);
    users->Grant("reader", "t", Right::kRead);
    const auto audit_path = f.directory.path() / "audit.log";
    const auto audit = std::make_shared<AuditLog>(audit_path);
    CommandEngine engine(
        EngineConfig{.require_auth = true, .users = users, .audit = audit, .txn_max_duration = txn_test::kTxnDuration},
        f.catalog);
    SessionState reader, admin;
    assert(test::LoginOnEngine(engine, reader, "reader", std::string("reader-password")).starts_with("%"));
    assert(test::LoginOnEngine(engine, admin, "admin", std::string("admin-password")).starts_with("%"));
    assert(engine.Execute(reader, "SHOW TABLE STATS t\r\n").starts_with("%22\r\n"));
    Error(engine.Execute(reader, "COMPACT TOMBSTONES t BEFORE 1\r\n"), "PERMISSION_DENIED");
    Error(engine.Execute(reader, "SET BLOCKS 0 0 TO 2 0 IN t a=3 WHERE NOT EXISTS\r\n"), "PERMISSION_DENIED");
    Error(engine.Execute(reader, "DELETE AREA 0 0 TO 1 0 FROM t\r\n"), "PERMISSION_DENIED");
    Reply(engine.Execute(admin, "BEGIN\r\n"), "+OK\r\n");
    Error(engine.Execute(admin, "COMPACT TOMBSTONES t BEFORE 1\r\n"), "INVALID_ARGUMENT");
    Reply(engine.Execute(admin, "ROLLBACK\r\n"), "+OK\r\n");
    Reply(engine.Execute(admin, "COMPACT TOMBSTONES t BEFORE 0\r\n"), ":0\r\n");
    std::ifstream input(audit_path);
    std::string line;
    bool refused = false, completed = false;
    while (std::getline(input, line)) {
        if (line.find("\"event\":\"compact_tombstones\"") == std::string::npos) continue;
        assert(line.find("\"table\":\"t\"") != std::string::npos);
        if (line.find("\"user\":\"reader\"") != std::string::npos) {
            assert(line.find("\"error_code\":\"PERMISSION_DENIED\"") != std::string::npos);
            refused = true;
        }
        if (line.find("\"user\":\"admin\"") != std::string::npos && line.find("\"ok\":true") != std::string::npos)
            completed = true;
    }
    assert(refused && completed);
}

void ThreeDimensions() {
    Fixture f;
    Reply(f.Run("CREATE TABLE defaults (a u8) CHUNK 2 x 2 x 2"), "+OK\r\n");
    assert(f.Run("DESCRIBE defaults").find("$5\r\nlarge\r\n*3\r\n:8\r\n:8\r\n:1\r\n") != std::string::npos);
    Reply(f.Run("CREATE TABLE t (a u8 DEFAULT 0) CHUNK 2 x 2 x 2 LARGE 8 x 8 x 8"), "+OK\r\n");
    assert(f.Run("DESCRIBE t").find("$5\r\nlarge\r\n*3\r\n:8\r\n:8\r\n:8\r\n") != std::string::npos);
    Revision(f.Run("SET BLOCK -1 -1 -1 IN t a=7"));
    Reply(f.Run("GET BLOCK -1 -1 -1 FROM t WITH SCHEMA"), "*2\r\n:1\r\n*1\r\n:7\r\n");
    Reply(f.Run("GET BLOCK -1 -1 0 FROM t"), "_\r\n");
    const auto state = Read(f, "GET CHUNK -1 -1 -1 FROM t");
    assert(state.presence_bitmap == std::vector<std::uint8_t>{128U});
    assert(f.Run("GET AREA -1 -1 -1 TO -1 -1 -1 FROM t").starts_with("*1\r\n*4\r\n:-1\r\n:-1\r\n:-1\r\n$"));
    Revision(f.Run("SET BLOCK -1 -1 0 IN t a=8"));
    Revision(f.Run("SET BLOCK 0 0 0 IN t a=9"));
    assert(f.Run("GET AREA AROUND -1 -1 -1 RADIUS 1 FROM t").starts_with("*2\r\n"));
    assert(f.Run("SCAN CHUNKS FROM t LIMIT 1 WITH DATA").starts_with(
        "%5\r\n$6\r\nchunks\r\n*1\r\n*5\r\n:-1\r\n:-1\r\n:-1\r\n:"));
    Error(f.Run("SCAN CHUNKS FROM t AFTER -1 -1"), "INVALID_ARGUMENT");
    Reply(f.Run("BEGIN"), "+OK\r\n");
    Reply(f.Run("SET BLOCK -1 -1 -1 IN t a=11"), "_\r\n");
    Read(f, "GET CHUNK -1 -1 -1 FROM t", "t", true);
    Revision(f.Run("COMMIT"));
    Reply(f.Run("GET BLOCK -1 -1 -1 FROM t"), "*1\r\n:11\r\n");
    Error(f.Run("GET BLOCK -1 -1 FROM t"), "INVALID_ARGUMENT");
    Error(f.Run("GET CHUNK -1 -1 FROM t"), "INVALID_ARGUMENT");
    Error(f.Run("GET AREA -1 -1 TO 0 0 FROM t"), "INVALID_ARGUMENT");
}
// The forms of a scan reply's rows, in order; null rows are std::nullopt.
std::vector<std::optional<ChunkState>> ScanForms(const Geometry& geometry, const std::string& reply) {
    std::vector<std::optional<ChunkState>> forms;
    const std::string chunks = "$6\r\nchunks\r\n*";
    auto at = reply.find(chunks);
    assert(at != std::string::npos);
    at += chunks.size();
    std::size_t rows = 0U;
    at = static_cast<std::size_t>(std::from_chars(reply.data() + at, reply.data() + reply.size(), rows).ptr - reply.data()) + 2U;
    for (std::size_t row = 0U; row < rows; ++row) {
        std::size_t items = 0U;
        assert(reply[at] == '*');
        at = static_cast<std::size_t>(std::from_chars(reply.data() + at + 1U, reply.data() + reply.size(), items).ptr - reply.data()) + 2U;
        for (std::size_t item = 0U; item + 1U < items; ++item) {
            assert(reply[at] == ':');
            at = reply.find("\r\n", at) + 2U;
        }
        if (reply.compare(at, 3U, "_\r\n") == 0) {
            forms.emplace_back();
            at += 3U;
            continue;
        }
        assert(reply[at] == '$');
        std::size_t length = 0U;
        const auto start = static_cast<std::size_t>(
            std::from_chars(reply.data() + at + 1U, reply.data() + reply.size(), length).ptr - reply.data()) + 2U;
        forms.emplace_back(DecodeSectionedChunkState(geometry,
            std::span(reinterpret_cast<const std::uint8_t*>(reply.data() + start), length), kVarMaxChunkBytesLimit));
        at = start + length + 2U;
    }
    return forms;
}

std::string U64Frame(std::uint64_t value) {
    std::string frame(8U, '\0');
    for (std::size_t i = 0U; i < 8U; ++i) frame[i] = static_cast<char>((value >> (8U * i)) & 0xFFU);
    return frame;
}

// SCAN CHUNKS WHERE keeps the matching blocks of each identity. Without
// SINCE it lists the chunks with a match; with SINCE every changed identity,
// null when no block matches. LIMIT bounds the identities a page visits and
// `after` continues past those it left out.
void ScanWhere() {
    Fixture f;
    Reply(f.Run("CREATE TABLE t (a u8 DEFAULT 0, name text(8) NULL) CHUNK 2 x 2 CHUNK COLUMNS (owner u8 DEFAULT 0)"), "+OK\r\n");
    const auto first = Revision(f.Run("SET BLOCK 0 0 IN t a=5, name='x'"));
    Revision(f.Run("SET BLOCK 1 0 IN t a=1"));
    const auto skipped = Revision(f.Run("SET BLOCK 2 0 IN t a=1"));
    const auto kept = Revision(f.Run("SET BLOCK 4 0 IN t a=9"));
    const auto meta = Revision(f.Run("SET CHUNK 3 0 IN t META owner=2"));
    const auto rows = [](std::initializer_list<std::pair<int, std::uint64_t>> chunks) {
        std::string out = "$6\r\nchunks\r\n*" + std::to_string(chunks.size()) + "\r\n";
        for (const auto& [x, version] : chunks)
            out += "*3\r\n:" + std::to_string(x) + "\r\n:0\r\n:" + std::to_string(version) + "\r\n";
        return out;
    };
    const auto zero_version = Revision(f.Run("SET BLOCK 1 1 IN t a=6"));
    const auto last = std::string("$4\r\nmore\r\n#f\r\n$5\r\nafter\r\n_\r\n");
    auto reply = f.Run("SCAN CHUNKS FROM t WHERE a > 2");
    assert(reply.starts_with("%6\r\n" + rows({{0, zero_version}, {2, kept}}) + last));
    // A page of two visits 0 0 and 1 0, keeps one and continues after 1 0.
    reply = f.Run("SCAN CHUNKS FROM t WHERE a > 2 LIMIT 2");
    assert(reply.starts_with("%6\r\n" + rows({{0, zero_version}}) + "$4\r\nmore\r\n#t\r\n$5\r\nafter\r\n*2\r\n:1\r\n:0\r\n"));
    reply = f.Run("SCAN CHUNKS FROM t AFTER 1 0 LIMIT 2 WHERE a > 2");
    assert(reply.starts_with("%6\r\n" + rows({{2, kept}}) + last));
    reply = f.Run("SCAN CHUNKS FROM t AFTER 2 0 LIMIT 1 WHERE a > 2");
    assert(reply.starts_with("%6\r\n" + rows({}) + last));
    // The area skips the matching chunk at 0 0. WHERE rejects 1 0, but it
    // still uses the first page's limit and supplies its continuation.
    reply = f.Run("SCAN CHUNKS FROM t AREA 1 0 TO 3 0 WHERE a > 2 LIMIT 1");
    assert(reply.starts_with("%6\r\n" + rows({}) + "$4\r\nmore\r\n#t\r\n$5\r\nafter\r\n*2\r\n:1\r\n:0\r\n"));
    reply = f.Run("SCAN CHUNKS FROM t AREA 1 0 TO 3 0 AFTER 1 0 WHERE a > 2");
    assert(reply.starts_with("%6\r\n" + rows({{2, kept}}) + last));
    // NULL and false skip a block; chunk columns, positions and parameters.
    assert(f.Run("SCAN CHUNKS FROM t WHERE NOT (name = 'x')").starts_with("%6\r\n" + rows({}) + last));
    assert(f.Run("SCAN CHUNKS FROM t WHERE name IS NULL").starts_with("%6\r\n" + rows({{0, zero_version}, {1, skipped}, {2, kept}}) + last));
    assert(f.Run("SCAN CHUNKS FROM t WHERE chunk.owner = 0 AND POS_X >= 2").starts_with("%6\r\n" + rows({{1, skipped}, {2, kept}}) + last));
    assert(f.Run("SCAN CHUNKS FROM t WHERE a = $1", {U64Frame(9U)}).starts_with("%6\r\n" + rows({{2, kept}}) + last));
    const auto plan = f.engine->PlanPayload(f.session, "SCAN CHUNKS FROM t WHERE a = $1 OR name = $2\r\n");
    assert(plan.plan == CommandEngine::PayloadPlan::kParameters && (plan.parameter_limits == std::vector<std::size_t>{8U, 8U}));
    // Without WHERE the reply keeps its five keys.
    assert(f.Run("SCAN CHUNKS FROM t").starts_with("%5\r\n"));

    // WITH DATA: a form of the matching blocks, with their text values only.
    const auto geometry = f.catalog->Require("t")->geometry();
    auto forms = ScanForms(geometry, f.Run("SCAN CHUNKS FROM t WHERE a = 1 OR a = 6 LIMIT 1 WITH DATA"));
    assert(forms.size() == 1U && forms[0] && forms[0]->presence_bitmap == std::vector<std::uint8_t>{0x0A});
    assert(forms[0]->vars.empty());
    forms = ScanForms(geometry, f.Run("SCAN CHUNKS FROM t WHERE name = 'x' LIMIT 1 WITH DATA"));
    assert(forms.size() == 1U && forms[0] && forms[0]->presence_bitmap == std::vector<std::uint8_t>{0x01});
    assert(forms[0]->vars.size() == 1U);

    // SINCE lists every changed identity: a chunk without a match, the
    // metadata-only chunk and a deleted chunk come with null.
    forms = ScanForms(geometry, f.Run("SCAN CHUNKS FROM t SINCE 0 WHERE a > 2 WITH DATA"));
    assert(forms.size() == 4U && forms[0] && !forms[1] && forms[2] && !forms[3]);
    assert(forms[0]->presence_bitmap == std::vector<std::uint8_t>{0x09});
    const auto deleted = Revision(f.Run("DELETE BLOCK 4 0 FROM t"));
    reply = f.Run("SCAN CHUNKS FROM t SINCE " + std::to_string(meta) + " WHERE a > 2 WITH DATA");
    assert(reply.starts_with("%6\r\n$6\r\nchunks\r\n*2\r\n*4\r\n:0\r\n:0\r\n:" + std::to_string(zero_version) + "\r\n$"));
    assert(reply.find("*4\r\n:2\r\n:0\r\n:" + std::to_string(deleted) + "\r\n_\r\n") != std::string::npos);
    // SINCE excludes the unchanged chunk at 1 0 and the area excludes 3 0.
    reply = f.Run("SCAN CHUNKS FROM t AREA 0 0 TO 2 0 SINCE " + std::to_string(skipped) + " WITH DATA");
    assert(reply.starts_with("%5\r\n$6\r\nchunks\r\n*2\r\n*4\r\n:0\r\n:0\r\n:" + std::to_string(zero_version) + "\r\n$"));
    assert(reply.find("*4\r\n:2\r\n:0\r\n:" + std::to_string(deleted) + "\r\n_\r\n$4\r\nmore\r\n#f\r\n") != std::string::npos);
    forms = ScanForms(geometry, reply);
    assert(forms.size() == 2U && forms[0] && !forms[1]);
    assert(forms[0]->presence_bitmap == std::vector<std::uint8_t>{0x0B});
    {
        auto lease = f.catalog->Require("t")->Acquire();
        lease->store().CheckpointForTests(0, 0);
    }
    reply = f.Run("SCAN CHUNKS FROM t SINCE " + std::to_string(zero_version) + " WHERE a > 2 WITH DATA");
    assert(reply.starts_with("%6\r\n$6\r\nchunks\r\n*1\r\n*4\r\n:2\r\n:0\r\n:" + std::to_string(deleted) + "\r\n_\r\n"));
    assert(first < skipped);

    // Refusals.
    const auto refused = [&f](std::string_view statement, std::string_view code) { Error(f.Run(statement), code); };
    refused("SCAN CHUNKS FROM t WHERE b = 1", "INVALID_ARGUMENT");
    refused("SCAN CHUNKS FROM t WHERE name > 1", "INVALID_ARGUMENT");
    refused("SCAN CHUNKS FROM t WHERE a / 0 = 1", "INVALID_ARGUMENT");
    refused("SCAN CHUNKS FROM t SINCE 0 WHERE a = 1", "SYNTAX");
    refused("SCAN CHUNKS FROM t WHERE a = 1 WHERE a = 2", "SYNTAX");
    Error(f.Run("SCAN CHUNKS FROM t WHERE a = $1", {std::string("a")}), "INVALID_ARGUMENT");
    Reply(f.Run("BEGIN"), "+OK\r\n");
    refused("SCAN CHUNKS FROM t WHERE a = 1", "INVALID_ARGUMENT");
    Reply(f.Run("ROLLBACK"), "+OK\r\n");

    // A server that opened its directory read-only runs WHERE reads.
    const auto directory = f.directory.path();
    f.engine.reset();
    f.catalog.reset();
    CatalogConfig config;
    config.data_dir = directory;
    config.background_maintenance = false;
    config.access_mode = AccessMode::kReadOnly;
    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    assert(engine.Execute(session, "SCAN CHUNKS FROM t WHERE a = 6\r\n").starts_with("%6\r\n" + rows({{0, zero_version}})));
    Reply(engine.Execute(session, "AGGREGATE AREA 0 0 TO 3 0 FROM t COUNT(*) WHERE a > 2\r\n"), "%1\r\n$8\r\ncount(*)\r\n:2\r\n");
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--3d") ThreeDimensions();
    else if (argc == 2 && std::string_view(argv[1]) == "--metadata") MetadataProjectionAndTombstone();
    else if (argc == 2 && std::string_view(argv[1]) == "--required") RequiredMetadataAndPrivateForms();
    else if (argc == 2 && std::string_view(argv[1]) == "--migrations") MigrationDomains();
    else if (argc == 2 && std::string_view(argv[1]) == "--transactions") TransactionForms();
    else if (argc == 2 && std::string_view(argv[1]) == "--history") ScanHistoryLoss();
    else if (argc == 2 && std::string_view(argv[1]) == "--permissions") RetainedIdentityPermissionsAndAudit();
    else if (argc == 2 && std::string_view(argv[1]) == "--scan-where") ScanWhere();
    else {
        assert(argc == 1);
        SelectionWrites();
        SelectionVariableValues();
        SelectionReturnsRepeatedColumns();
        GroupWritesInTransactions();
        ConditionalChunkBatch();
        ConcurrentChunkBatches();
        GroupWriteLimitsAndRollback();
        MetadataProjectionAndTombstone();
        RequiredMetadataAndPrivateForms();
        MigrationDomains();
        TransactionForms();
        ScanHistoryLoss();
        RetainedIdentityPermissionsAndAudit();
        ThreeDimensions();
        ScanWhere();
    }
}
