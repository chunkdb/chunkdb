// The BLOCKS selection of GET, AGGREGATE and SCAN CHUNKS, and WHERE in GET AREA
// and GET BLOCKS (#145, docs/DESIGN-2.0.md E4 and E5). Forms hold only the
// matching blocks, and scans without SINCE omit chunks with no matching blocks.

#include <algorithm>
#include <cassert>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <latch>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "block_selection.hpp"
#include "chunk_store_internal.hpp"
#include "statement_control.hpp"
#include "typed_chunk_form.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"

namespace {

using namespace chunkdb;
using Parameters = std::vector<std::optional<std::string>>;

struct Fixture {
    test::ScopedTempDir directory{"chunkdb-block-selection"};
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
        assert(engine->Execute(session, "HELLO 3 WITH block_value_lookup=true\r\n").starts_with("%"));
    }
    std::string Run(std::string_view statement, const Parameters& parameters = {}) {
        return engine->Execute(session, std::string(statement) + "\r\n", parameters);
    }
    void Ok(std::string_view statement) {
        const auto reply = Run(statement);
        if (reply.starts_with("-")) {
            std::fprintf(stderr, "%s: %s", std::string(statement).c_str(), reply.c_str());
            assert(false);
        }
    }
};

// An integer parameter: eight bytes, little-endian, whatever the column width.
std::string Le(std::uint64_t value) {
    std::string out;
    for (std::size_t i = 0; i < 8U; ++i) out.push_back(static_cast<char>((value >> (8U * i)) & 0xffU));
    return out;
}

void Error(const std::string& reply, std::string_view code, std::string_view message = {}) {
    const auto prefix = "-ERR " + std::string(code) + ' ';
    if (!reply.starts_with(prefix) || reply.find(message, prefix.size()) == std::string::npos) {
        std::fprintf(stderr, "expected error %s with '%s', got '%s'\n",
            std::string(code).c_str(), std::string(message).c_str(), reply.c_str());
        assert(false);
    }
}

// One row of an unpaged GET AREA reply: the chunk, its present blocks (local
// indexes) and the text and bytes values its form holds.
struct Row {
    ChunkCoord coord;
    std::set<std::size_t> blocks;
    std::size_t vars = 0;
};

std::size_t Number(const std::string& reply, std::size_t* at) {
    std::size_t value = 0;
    const auto parsed = std::from_chars(reply.data() + *at, reply.data() + reply.size(), value);
    assert(parsed.ec == std::errc{});
    *at = static_cast<std::size_t>(parsed.ptr - reply.data()) + 2U;
    return value;
}

std::int64_t Integer(const std::string& reply, std::size_t* at) {
    assert(reply[*at] == ':');
    std::int64_t value = 0;
    const auto parsed = std::from_chars(reply.data() + *at + 1U, reply.data() + reply.size(), value);
    assert(parsed.ec == std::errc{});
    *at = static_cast<std::size_t>(parsed.ptr - reply.data()) + 2U;
    return value;
}

using LookupRow = std::tuple<std::int64_t, std::int64_t, std::int64_t, std::int64_t>;

struct LookupPage {
    std::vector<LookupRow> rows{};
    std::optional<std::string> after{};
};

LookupPage Lookup(const std::string& reply, bool three_axes = false) {
    constexpr std::string_view prefix = "%3\r\n$4\r\nrows\r\n*";
    if (!reply.starts_with(prefix)) {
        std::fprintf(stderr, "expected lookup page, got '%s'\n", reply.c_str());
        assert(false);
    }
    std::size_t at = prefix.size();
    const auto count = Number(reply, &at);
    LookupPage page;
    for (std::size_t i = 0U; i < count; ++i) {
        assert(reply[at] == '*');
        ++at;
        assert(Number(reply, &at) == (three_axes ? 4U : 3U));
        const auto x = Integer(reply, &at);
        const auto y = Integer(reply, &at);
        const auto z = three_axes ? Integer(reply, &at) : 0;
        page.rows.emplace_back(x, y, z, Integer(reply, &at));
    }
    constexpr std::string_view more = "$4\r\nmore\r\n";
    constexpr std::string_view after = "$5\r\nafter\r\n";
    assert(std::string_view(reply).substr(at).starts_with(more));
    at += more.size();
    const bool resume = reply[at + 1U] == 't';
    assert(std::string_view(reply).substr(at, 4U) == (resume ? "#t\r\n" : "#f\r\n"));
    at += 4U;
    assert(std::string_view(reply).substr(at).starts_with(after));
    at += after.size();
    if (resume) {
        assert(reply[at++] == '$');
        const auto length = Number(reply, &at);
        page.after = reply.substr(at, length);
        at += length + 2U;
    } else {
        assert(std::string_view(reply).substr(at) == "_\r\n");
        at += 3U;
    }
    assert(at == reply.size());
    return page;
}

std::vector<LookupRow> AllLookupRows(Fixture& f, const std::string& query, const Parameters& parameters = {}) {
    std::vector<LookupRow> rows;
    std::optional<std::string> cursor;
    for (std::size_t page_num = 0U; page_num < 256U; ++page_num) {
        const auto page = Lookup(f.Run(cursor ? query + " AFTER '" + *cursor + "'" : query, parameters));
        rows.insert(rows.end(), page.rows.begin(), page.rows.end());
        if (!page.after) return rows;
        assert(page.after != cursor);
        cursor = page.after;
    }
    assert(false);
    return {};
}

std::vector<Row> Rows(Fixture& f, const std::string& reply, std::string_view table) {
    if (!reply.starts_with("*")) {
        std::fprintf(stderr, "expected area rows, got '%s'\n", reply.c_str());
        assert(false);
    }
    const auto geometry = f.catalog->Require(table)->geometry();
    std::size_t at = 1U;
    const std::size_t count = Number(reply, &at);
    std::vector<Row> rows;
    for (std::size_t i = 0; i < count; ++i) {
        assert(reply[at] == '*');
        ++at;
        (void)Number(reply, &at);
        Row row;
        row.coord.x = Integer(reply, &at);
        row.coord.y = Integer(reply, &at);
        if (geometry.dims() == 3U) row.coord.z = Integer(reply, &at);
        assert(reply[at] == '$');
        ++at;
        const std::size_t length = Number(reply, &at);
        const auto state = DecodeSectionedChunkState(geometry,
            std::span(reinterpret_cast<const std::uint8_t*>(reply.data() + at), length), kVarMaxChunkBytesLimit);
        at += length + 2U;
        for (std::size_t block = 0; block < geometry.layout().block_count(); ++block)
            if (BlockPresent(state.presence_bitmap, block)) row.blocks.insert(block);
        row.vars = state.vars.size();
        rows.push_back(std::move(row));
    }
    assert(at == reply.size());
    return rows;
}

// A 4 x 4 chunk table: blocks x 0..7, y 0..3 with n = x and a name, one
// block at (12, 0) and one at (-1, -1).
void Fill(Fixture& f) {
    f.Ok("CREATE TABLE t (n u8, name text(4) NULL) CHUNK 4 x 4");
    for (int x = 0; x < 8; ++x)
        for (int y = 0; y < 4; ++y)
            f.Ok("SET BLOCK " + std::to_string(x) + " " + std::to_string(y) + " IN t n = " + std::to_string(x) +
                 ", name = 'b'");
    f.Ok("SET BLOCK 12 0 IN t n = 12, name = 'c'");
    f.Ok("SET BLOCK -1 -1 IN t n = 1");
}

// Local index of block (x, y) of a 4 x 4 chunk.
std::size_t At(std::size_t x, std::size_t y) { return x + 4U * y; }

void TestGetBlocks() {
    Fixture f;
    Fill(f);
    auto rows = Rows(f, f.Run("GET BLOCKS 2 1 TO 5 2 FROM t"), "t");
    assert(rows.size() == 2U);
    assert(rows[0].coord == (ChunkCoord{0, 0, 0}) && rows[1].coord == (ChunkCoord{1, 0, 0}));
    assert((rows[0].blocks == std::set<std::size_t>{At(2, 1), At(3, 1), At(2, 2), At(3, 2)}));
    assert((rows[1].blocks == std::set<std::size_t>{At(0, 1), At(1, 1), At(0, 2), At(1, 2)}));
    // Only the kept blocks' text values stay in the form.
    assert(rows[0].vars == 4U && rows[1].vars == 4U);

    // A chunk with no block in the box is left out; negative coordinates.
    rows = Rows(f, f.Run("GET BLOCKS -1 -1 TO 0 0 FROM t"), "t");
    assert(rows.size() == 2U && rows[0].coord == (ChunkCoord{-1, -1, 0}));
    assert((rows[0].blocks == std::set<std::size_t>{At(3, 3)}) && (rows[1].blocks == std::set<std::size_t>{At(0, 0)}));
    assert(Rows(f, f.Run("GET BLOCKS 8 0 TO 11 3 FROM t"), "t").empty());
    assert(Rows(f, f.Run("GET BLOCKS 13 0 TO 15 3 FROM t"), "t").empty());

    // WHERE, with BLOCKS and with AREA; a parameter takes the column's type.
    rows = Rows(f, f.Run("GET BLOCKS 0 0 TO 12 0 FROM t WHERE n >= $1", {Le(6U)}), "t");
    assert(rows.size() == 2U && (rows[0].blocks == std::set<std::size_t>{At(2, 0), At(3, 0)}));
    assert(rows[1].coord == (ChunkCoord{3, 0, 0}) && (rows[1].blocks == std::set<std::size_t>{At(0, 0)}));
    rows = Rows(f, f.Run("GET AREA 0 0 TO 3 0 FROM t WHERE n = 5 OR name = 'c'"), "t");
    assert(rows.size() == 2U && rows[0].coord == (ChunkCoord{1, 0, 0}) && rows[0].blocks.size() == 4U);
    assert(rows[0].vars == 4U && rows[1].coord == (ChunkCoord{3, 0, 0}));
    assert(Rows(f, f.Run("GET AREA AROUND 0 0 RADIUS 5 FROM t WHERE n > 100"), "t").empty());
    // Without WHERE GET AREA keeps every block.
    rows = Rows(f, f.Run("GET AREA 0 0 TO 0 0 FROM t"), "t");
    assert(rows.size() == 1U && rows[0].blocks.size() == 16U);

    Error(f.Run("GET BLOCKS 5 5 TO 0 0 FROM t"), "INVALID_ARGUMENT", "block range corners are reversed");
    Error(f.Run("GET BLOCKS 0 0 0 TO 1 1 1 FROM t"), "INVALID_ARGUMENT");
    Error(f.Run("GET BLOCKS 0 0 TO 1 1 FROM t WHERE nope = 1"), "INVALID_ARGUMENT");
}

void TestBlockPoints() {
    Fixture f;
    f.Ok("CREATE TABLE p (n u8, name text(8) NULL) CHUNK 2 x 2 x 2");
    f.Ok("SET BLOCK -1 0 0 IN p n = 8, name = 'eight'");
    f.Ok("SET BLOCK 2 0 0 IN p n = 5");
    const auto versioned = f.Run("GET BLOCK -1 0 0 FROM p COLUMNS name, n WITH VERSION");
    const auto absent = f.Run("GET BLOCK -2 0 0 FROM p COLUMNS name, n WITH VERSION");
    const std::string points = "GET BLOCKS (-1 0 0), (2 0 0), (-2 0 0), (-1 0 0), (2 0 2) FROM p";
    assert(f.Run(points + " COLUMNS name, n WITH SCHEMA WITH VERSION") ==
        "*2\r\n:1\r\n*5\r\n" + versioned + f.Run("GET BLOCK 2 0 0 FROM p COLUMNS name, n WITH VERSION") +
        absent + versioned + "*2\r\n_\r\n_\r\n");
    Error(f.Run("GET BLOCKS (-1 0) FROM p"), "INVALID_ARGUMENT", "coordinate dimensions differ");
    Error(f.Run(points + " COLUMNS missing"), "INVALID_ARGUMENT", "no column missing");

    const auto rows = [](int value) {
        const auto named = "*2\r\n:" + std::to_string(value) + "\r\n$5\r\neight\r\n";
        return "*5\r\n" + named + "*2\r\n:5\r\n_\r\n_\r\n" + named + "_\r\n";
    };
    assert(f.Run(points) == rows(8));
    f.Ok("BEGIN READ ONLY");
    assert(f.Run(points) == rows(8));
    SessionState writer;
    assert(f.engine->Execute(writer, "HELLO 3\r\n").starts_with("%"));
    assert(f.engine->Execute(writer, "SET BLOCK -1 0 0 IN p n = 9\r\n").starts_with(":"));
    assert(f.Run(points) == rows(8));
    f.Ok("COMMIT");
    assert(f.Run(points) == rows(9));
}

void TestBlockPointLimits() {
    Fixture f(QueryLimits{.max_area_response_bytes = 20U, .txn_max_read_chunks = 1U});
    f.Ok("CREATE TABLE p (n u8) CHUNK 2 x 2");
    f.Ok("SET BLOCK 0 0 IN p n = 1");
    f.Ok("SET BLOCK 2 0 IN p n = 2");
    assert(f.Run("GET BLOCKS (0 0), (2 0) FROM p") == "*2\r\n*1\r\n:1\r\n*1\r\n:2\r\n");
    f.Ok("BEGIN");
    Error(f.Run("GET BLOCKS (0 0), (2 0), (0 0) FROM p"), "OUT_OF_RANGE", "reason=response_limit");
    Error(f.Run("GET BLOCKS (0 0), (2 0) FROM p"), "INVALID_ARGUMENT", "transaction reads at most 1");
    // Neither refusal records a read. Repeated points cost one read chunk.
    assert(f.Run("GET BLOCKS (4 0), (4 0) FROM p") == "*2\r\n_\r\n_\r\n");
    Error(f.Run("GET BLOCKS (0 0) FROM p"), "INVALID_ARGUMENT", "transaction reads at most 1");
    f.Ok("ROLLBACK");
}

StatementControl::Clock::time_point batch_now;

void TestStoppedBlockPointsDoNotCountAsReads() {
    Fixture f(QueryLimits{.txn_max_read_chunks = 1U});
    f.Ok("CREATE TABLE p (n u8) CHUNK 2 x 2");
    for (const bool timeout : {false, true}) {
        f.Ok("BEGIN");
        batch_now = {};
        StatementControl control(batch_now, timeout ? 1U : 0U, []() noexcept { return batch_now; });
        assert(control.Start());
        {
            const ScopedStatementControl active(&control);
            bool decided = false;
            const ScopedDecisionHook stop([&] {
                if (timeout) batch_now += std::chrono::milliseconds(1);
                else assert(control.RequestStop(StatementStopReason::kCancelled));
            }, decided);
            Error(f.Run("GET BLOCKS (0 0) FROM p"), timeout ? "TIMEOUT" : "CANCELLED", "applied=false");
            assert(!decided);
        }
        assert(control.Complete() == (timeout ? StatementStopReason::kTimeout : StatementStopReason::kCancelled));
        assert(f.Run("GET BLOCKS (2 0) FROM p") == "*1\r\n_\r\n");
        f.Ok("ROLLBACK");
    }
}

void TestAggregateBlocks() {
    Fixture f;
    Fill(f);
    auto reply = f.Run("AGGREGATE BLOCKS 2 1 TO 5 2 FROM t COUNT(*), SUM(n)");
    assert(reply == "%2\r\n$8\r\ncount(*)\r\n:8\r\n$6\r\nsum(n)\r\n:28\r\n");
    reply = f.Run("AGGREGATE BLOCKS 2 1 TO 12 2 FROM t COUNT(*) WHERE n > 4 BY CHUNK");
    assert(reply == "*1\r\n*3\r\n:1\r\n:0\r\n:6\r\n");
    reply = f.Run("AGGREGATE BLOCKS 8 0 TO 11 3 FROM t COUNT(*)");
    assert(reply == "%1\r\n$8\r\ncount(*)\r\n:0\r\n");
}

struct ScanPage {
    std::vector<ChunkCoord> coords{};
    std::vector<std::optional<std::string>> forms{};
    std::string after{};
};

// The rows, optional data fields and continuation of a selected 2D scan.
ScanPage Scan(const std::string& reply) {
    assert(reply.starts_with("%6\r\n$6\r\nchunks\r\n*"));
    std::size_t at = std::string_view("%6\r\n$6\r\nchunks\r\n*").size();
    const std::size_t count = Number(reply, &at);
    ScanPage page;
    for (std::size_t i = 0; i < count; ++i) {
        assert(reply[at] == '*');
        ++at;
        const std::size_t items = Number(reply, &at);
        assert(items == 3U || items == 4U);
        ChunkCoord coord{};
        coord.x = Integer(reply, &at);
        coord.y = Integer(reply, &at);
        (void)Integer(reply, &at);
        if (items == 4U) {
            if (std::string_view(reply).substr(at).starts_with("_\r\n")) {
                page.forms.push_back(std::nullopt);
                at += 3U;
            } else {
                assert(reply[at] == '$');
                ++at;
                const auto length = Number(reply, &at);
                page.forms.emplace_back(reply.substr(at, length));
                at += length + 2U;
            }
        }
        page.coords.push_back(coord);
    }
    constexpr std::string_view more_key = "$4\r\nmore\r\n";
    assert(std::string_view(reply).substr(at).starts_with(more_key));
    at += more_key.size();
    const auto more = std::string_view(reply).substr(at, 4U);
    assert(more == "#t\r\n" || more == "#f\r\n");
    at += more.size();
    constexpr std::string_view after_key = "$5\r\nafter\r\n";
    assert(std::string_view(reply).substr(at).starts_with(after_key));
    at += after_key.size();
    const auto epoch = reply.find("$5\r\nepoch\r\n", at);
    assert(epoch != std::string::npos);
    page.after = reply.substr(at, epoch - at);
    assert((page.after == "_\r\n") == (more == "#f\r\n"));
    return page;
}

void TestScanSelections() {
    Fixture f;
    Fill(f);
    auto page = Scan(f.Run("SCAN CHUNKS FROM t BLOCKS 4 0 TO 15 3"));
    assert((page.coords == std::vector<ChunkCoord>{{1, 0, 0}, {3, 0, 0}}) && page.after == "_\r\n");
    page = Scan(f.Run("SCAN CHUNKS FROM t AREA AROUND 0 0 RADIUS 1 WHERE EXISTS"));
    assert((page.coords == std::vector<ChunkCoord>{{0, 0, 0}, {1, 0, 0}}));
    page = Scan(f.Run("SCAN CHUNKS FROM t BLOCKS 6 0 TO 13 0"));
    assert((page.coords == std::vector<ChunkCoord>{{1, 0, 0}, {3, 0, 0}}));
    page = Scan(f.Run("SCAN CHUNKS FROM t BLOCKS 8 0 TO 11 3"));
    assert(page.coords.empty());
    // Pages: LIMIT bounds the identities visited; continue AFTER `after`.
    page = Scan(f.Run("SCAN CHUNKS FROM t BLOCKS -4 -4 TO 15 3 LIMIT 1"));
    assert((page.coords == std::vector<ChunkCoord>{{-1, -1, 0}}) && page.after == "*2\r\n:-1\r\n:-1\r\n");
    page = Scan(f.Run("SCAN CHUNKS FROM t BLOCKS -4 -4 TO 15 3 AFTER -1 -1 LIMIT 2"));
    assert((page.coords == std::vector<ChunkCoord>{{0, 0, 0}, {1, 0, 0}}) && page.after == "*2\r\n:1\r\n:0\r\n");
    page = Scan(f.Run("SCAN CHUNKS FROM t BLOCKS -4 -4 TO 15 3 AFTER 1 0 LIMIT 2"));
    assert((page.coords == std::vector<ChunkCoord>{{3, 0, 0}}) && page.after == "_\r\n");
    // The first candidate's x is in range, but its y is outside the area.
    page = Scan(f.Run("SCAN CHUNKS FROM t BLOCKS -4 0 TO 15 3 LIMIT 1"));
    assert(page.coords.empty() && page.after == "*2\r\n:-1\r\n:-1\r\n");
    page = Scan(f.Run("SCAN CHUNKS FROM t BLOCKS -4 0 TO 15 3 AFTER -1 -1 LIMIT 1"));
    assert((page.coords == std::vector<ChunkCoord>{{0, 0, 0}}) && page.after == "*2\r\n:0\r\n:0\r\n");
    // Without a selection the reply keeps its five keys.
    assert(f.Run("SCAN CHUNKS FROM t LIMIT 1").starts_with("%5\r\n"));
    Error(f.Run("SCAN CHUNKS FROM t BLOCKS 12 0 TO 4 0"), "INVALID_ARGUMENT");
    Error(f.Run("SCAN CHUNKS FROM t BLOCKS 0 0 0 TO 1 1 1"), "INVALID_ARGUMENT");
}

void TestScanBlockData() {
    Fixture f;
    Fill(f);
    const auto write = f.Run("SET BLOCK 6 0 IN t n = 6, name = 'keep'");
    std::size_t at = 0U;
    const auto revision = Integer(write, &at);
    const std::string selection = "SCAN CHUNKS FROM t BLOCKS 6 0 TO 6 0";
    auto page = Scan(f.Run("SCAN CHUNKS FROM t BLOCKS 6 0 TO 7 0 WITH DATA WHERE n = 6"));
    assert((page.coords == std::vector<ChunkCoord>{{1, 0, 0}}));
    assert(page.forms.size() == 1U && page.forms.front());
    const auto& form = *page.forms.front();
    const auto geometry = f.catalog->Require("t")->geometry();
    const auto state = DecodeSectionedChunkState(geometry,
        std::span(reinterpret_cast<const std::uint8_t*>(form.data()), form.size()), kVarMaxChunkBytesLimit);
    constexpr std::uint32_t block = 2U; // Local coordinates (2, 0).
    assert(PresentBlockCount(state.presence_bitmap) == 1U && BlockPresent(state.presence_bitmap, block));
    assert(state.vars.size() == 1U);
    const auto name = state.vars.Find({geometry.layout().schema().columns[1].id, block});
    assert(name && std::string_view(reinterpret_cast<const char*>(name->data()), name->size()) == "keep");

    f.Ok("DELETE BLOCK 6 0 FROM t");
    assert(f.Run("GET BLOCK 7 0 FROM t").starts_with("*"));
    assert(Scan(f.Run(selection + " WITH DATA")).coords.empty());
    page = Scan(f.Run(selection + " SINCE " + std::to_string(revision) + " WITH DATA"));
    assert((page.coords == std::vector<ChunkCoord>{{1, 0, 0}}));
    assert(page.forms.size() == 1U && !page.forms.front());
}

std::size_t clip_clock_reads = 0U;

StatementControl::Clock::time_point ClipNow() noexcept {
    // Start and the first poll succeed. The next poll crosses the deadline.
    return StatementControl::Clock::time_point(std::chrono::milliseconds(++clip_clock_reads < 3U ? 0 : 1));
}

void TestClipCancellation() {
    const Geometry geometry(GeometryConfig{.chunk_width_blocks = 512U, .chunk_height_blocks = 512U});
    const BlockBox box{.last = {510, 511, 0}};
    std::vector<std::uint8_t> presence((geometry.ChunkBlockCount() + 7U) / 8U, 0U);
    SetBlockPresent(&presence, geometry.ChunkBlockCount() - 1U, true);
    clip_clock_reads = 0U;
    StatementControl control(StatementControl::Clock::time_point{}, 1U, &ClipNow);
    assert(control.Start());
    const ScopedStatementControl scope(&control);
    try {
        (void)ClipToBox(geometry, box, {}, presence);
        assert(false);
    } catch (const StatementStoppedError& error) {
        assert(error.reason() == StatementStopReason::kTimeout);
    }
}

void TestIndexedLookupsAgainstScan() {
    Fixture f;
    f.Ok("ENABLE FEATURE 'secondary_indexes'");
    f.Ok("CREATE TABLE t (v i16 NULL, marker u8) CHUNK 4 x 4");
    std::mt19937 random(147U);
    std::map<ChunkCoord, std::pair<std::optional<int>, int>> expected;
    for (std::size_t i = 0U; i < 180U; ++i) {
        if (i == 70U) {
            f.Ok("CREATE INDEX by_v ON t (v)");
            f.Ok("CREATE INDEX by_marker ON t (marker)");
        }
        const auto x = static_cast<int>(random() % 53U) - 26;
        const auto y = static_cast<int>(random() % 11U) - 5;
        const auto coord = std::to_string(x) + " " + std::to_string(y);
        if (random() % 5U == 0U) {
            f.Ok("DELETE BLOCK " + coord + " FROM t");
            expected.erase({x, y});
        } else {
            const auto marker = static_cast<int>(random() % 6U);
            const std::optional<int> value = random() % 7U == 0U ? std::nullopt
                : std::optional(static_cast<int>(random() % 13U) - 6);
            f.Ok("SET BLOCK " + coord + " IN t v = " + (value ? std::to_string(*value) : "NULL") +
                ", marker = " + std::to_string(marker));
            expected[{x, y}] = {value, marker};
        }
    }
    const std::string base = "GET BLOCKS FROM t COLUMNS marker LIMIT 5 WHERE ";
    const auto equivalence = [&](const std::string& predicate, const Parameters& parameters = {}) {
        auto indexed = AllLookupRows(f, base + predicate, parameters);
        auto scanned = AllLookupRows(f, base + "NOT (NOT (" + predicate + ")) ALLOW SCAN", parameters);
        std::sort(indexed.begin(), indexed.end());
        std::sort(scanned.begin(), scanned.end());
        assert(indexed == scanned);
        assert(std::adjacent_find(indexed.begin(), indexed.end()) == indexed.end());
        return indexed;
    };
    std::vector<LookupRow> wanted;
    for (const auto& [coord, value] : expected) {
        if (value.first && *value.first >= -2 && *value.first <= 4 && value.second >= 2)
            wanted.emplace_back(coord.x, coord.y, 0, value.second);
    }
    assert(equivalence("v BETWEEN -2 AND 4 AND marker >= 2") == wanted);
    (void)equivalence("marker >= 2 AND v BETWEEN -2 AND 4");
    (void)equivalence("v = $1 AND (marker = 1 OR marker > 3)", {Le(2U)});
    (void)equivalence("3 > v AND v >= -4");
    (void)equivalence("v > -2 AND v <= 3");
    (void)equivalence("v IN (-2, 0, 4, 4, NULL)");
    (void)equivalence("v IS NOT NULL");
    assert(equivalence("v = NULL").empty());
    assert(equivalence("v = 1000000").empty());
    (void)equivalence("v > -1000000");
    (void)equivalence("v < 1.5");
    assert(equivalence("v = 1.5").empty());
    assert(equivalence("v BETWEEN 4 AND 1").empty());
    const auto ordered = AllLookupRows(f, base + "v IS NOT NULL");
    assert(std::is_sorted(ordered.begin(), ordered.end(), [&](const auto& a, const auto& b) {
        return expected.at({std::get<0>(a), std::get<1>(a)}).first <
            expected.at({std::get<0>(b), std::get<1>(b)}).first;
    }));
}

void TestPrefixLookupsAgainstScan() {
    Fixture f;
    f.Ok("ENABLE FEATURE 'secondary_indexes'");
    f.Ok("CREATE TABLE t (label text(1024) NULL, data bytes(1024), marker u8) CHUNK 4 x 4");
    const std::string accent = "\xc3\xa9";
    const std::string other = "\xc3\xaa";
    const std::vector<std::string> labels{"NULL", "''", "'a'", "'aa'", "'ab'", "'" + accent + "'",
        "'" + accent + "a'", "'" + accent + "b'", "'" + other + "'", "'\xe4\xb8\x96'"};
    const std::vector<std::string> data{"x''", "x'00'", "x'0000'", "x'000001'", "x'0000ff'", "x'0001'", "x'01'", "x'ff'"};
    std::mt19937 random(147U);
    for (std::size_t i = 0U; i < 160U; ++i) {
        if (i == 80U) {
            f.Ok("CREATE INDEX by_label ON t (label PREFIX 1)");
            f.Ok("CREATE INDEX by_data ON t (data PREFIX 2)");
        }
        const auto x = static_cast<int>(random() % 53U) - 26;
        const auto y = static_cast<int>(random() % 11U) - 5;
        const auto coord = std::to_string(x) + " " + std::to_string(y);
        if (random() % 5U == 0U) f.Ok("DELETE BLOCK " + coord + " FROM t");
        else {
            const auto& label = labels[random() % labels.size()];
            const auto& bytes = data[random() % data.size()];
            f.Ok("SET BLOCK " + coord + " IN t label = " + label + ", data = " + bytes +
                ", marker = " + std::to_string(i));
        }
    }
    f.Ok("SET BLOCK 64 0 IN t label = '" + accent + "a', data = x'000001', marker = 250");
    f.Ok("SET BLOCK 65 0 IN t label = '" + accent + "b', data = x'0000ff', marker = 251");
    f.Ok("SET BLOCK 68 0 IN t marker = 252"); // NULL text, implicit empty bytes
    const std::string base = "GET BLOCKS FROM t COLUMNS marker LIMIT 5 WHERE ";
    const auto equivalence = [&](const std::string& predicate, const Parameters& parameters = {}) {
        auto indexed = AllLookupRows(f, base + predicate, parameters);
        auto scanned = AllLookupRows(f, base + "NOT (NOT (" + predicate + ")) ALLOW SCAN", parameters);
        std::sort(indexed.begin(), indexed.end());
        std::sort(scanned.begin(), scanned.end());
        assert(indexed == scanned);
        assert(std::adjacent_find(indexed.begin(), indexed.end()) == indexed.end());
        return indexed;
    };
    assert((equivalence("label = $1 AND marker >= 250", {accent + "a"}) ==
        std::vector<LookupRow>{{64, 0, 0, 250}}));
    assert((equivalence("label > '" + accent + "a' AND label < '" + other + "' AND marker >= 250") ==
        std::vector<LookupRow>{{65, 0, 0, 251}}));
    assert((equivalence("data = $1 AND marker >= 250", {std::string("\0\0\1", 3U)}) ==
        std::vector<LookupRow>{{64, 0, 0, 250}}));
    assert((equivalence("x'000001' < data AND data < x'0001' AND marker >= 250") ==
        std::vector<LookupRow>{{65, 0, 0, 251}}));
    assert((equivalence("data = x'' AND marker >= 250") == std::vector<LookupRow>{{68, 0, 0, 252}}));
    (void)equivalence("label >= 'a' AND label < 'b'");
    (void)equivalence("data BETWEEN x'000001' AND x'0000ff'");
    (void)equivalence("data IN (x'000001', x'0000ff', x'000001', NULL)");
    (void)equivalence("data > x'00'");
    (void)equivalence("label IS NOT NULL");
    assert(equivalence("label = NULL").empty());
    assert(equivalence("data > x'01' AND data < x'0001'").empty());
    const std::string rect = "GET BLOCKS -40 -8 TO 68 7 FROM t WHERE ";
    const auto predicate = "label >= '" + accent + "' AND label < '" + other + "'";
    assert(f.Run(rect + predicate) == f.Run(rect + "NOT (NOT (" + predicate + ")) ALLOW SCAN"));
}

void TestMaxPrefixCursor() {
    Fixture f;
    f.Ok("ENABLE FEATURE 'secondary_indexes'");
    f.Ok("CREATE TABLE t (marker u8, data bytes(300)) CHUNK 32 x 16");
    std::string value(256U, '\0');
    value.front() = '\x7f';
    for (const auto* coord : {"0 0", "32 0"}) {
        const std::string statement = std::string("SET BLOCK ") + coord + " IN t data = $1";
        assert(f.Run(statement, {value}).starts_with(":"));
    }
    {
        const auto lease = f.catalog->Require("t")->Acquire();
        assert(lease);
        auto& store = lease->store();
        auto state = store.ReadChunkState(2, 0);
        // Default empty keys fill multiple run blocks before the lookup key.
        for (std::int64_t y = 0; y < 9; ++y)
            for (std::int64_t x = 64; x < 96; ++x)
                store.SetBlockInState(state, x, y, {{"marker", std::uint64_t{1U}}});
        assert(store.WriteChunkState(2, 0, std::move(state), std::nullopt).ok);
    }
    f.Ok("CREATE INDEX by_data ON t (data PREFIX 256)");
    const std::string lookup = "GET BLOCKS FROM t COLUMNS marker LIMIT 1 WHERE data = $1";
    const auto first = Lookup(f.Run(lookup, {value}));
    assert((first.after && first.rows == std::vector<LookupRow>{{0, 0, 0, 0}}));
    const auto continuation = lookup + " AFTER '" + *first.after + "'";
    assert((Lookup(f.Run(continuation, {value})).rows == std::vector<LookupRow>{{32, 0, 0, 0}}));
    f.Ok("DROP INDEX by_data ON t");
    f.Ok("CREATE INDEX by_data ON t (data PREFIX 255)");
    Error(f.Run(continuation, {value}), "INVALID_ARGUMENT", "reason=index_unavailable");
}

void TestLookupScanAdmission() {
    Fixture f;
    f.Ok("ENABLE FEATURE 'secondary_indexes'");
    f.Ok("CREATE TABLE t (v i16 NULL, marker u8) CHUNK 4 x 4");
    f.Ok("SET BLOCK 0 0 IN t v = 1, marker = 5");
    f.Ok("SET BLOCK 64 0 IN t v = 1, marker = 6");
    const std::string small = "GET BLOCKS 0 0 TO 63 0 FROM t WHERE v = 1";
    const std::string large = "GET BLOCKS 0 0 TO 64 0 FROM t WHERE v = 1";
    assert(Rows(f, f.Run(small), "t").size() == 1U);
    Error(f.Run(large), "INVALID_ARGUMENT", "reason=no_index");
    Error(f.Run(large + " LIMIT 1"), "INVALID_ARGUMENT", "reason=no_index");
    assert(f.Run("GET AREA 0 0 TO 64 0 FROM t WHERE v = 1").starts_with("*"));
    const auto scan = f.Run(large + " ALLOW SCAN");
    SessionState legacy;
    const auto hello = f.engine->Execute(legacy, "HELLO 3\r\n");
    assert(hello.find("$18\r\nblock_value_lookup\r\n") != std::string::npos);
    assert(f.engine->Execute(legacy, large + "\r\n") == scan);
    SessionState explicit_false;
    assert(f.engine->Execute(explicit_false, "HELLO 3 WITH block_value_lookup=false\r\n")
        .find("$18\r\nblock_value_lookup\r\n#f\r\n") != std::string::npos);
    assert(f.engine->Execute(explicit_false, large + "\r\n") == scan);
    // The HELLO compatibility exception covers rectangles only. Even a
    // one-row table-wide request needs explicit permission on every page.
    const std::string first = "GET BLOCKS FROM t COLUMNS marker WHERE v = 1 LIMIT 1";
    for (auto* session : {&legacy, &explicit_false, &f.session}) {
        const auto run = [&](const std::string& query) { return f.engine->Execute(*session, query + "\r\n"); };
        Error(run(first), "INVALID_ARGUMENT", "reason=no_index columns=v");
        const auto page = Lookup(run(first + " ALLOW SCAN"));
        assert((page.after && page.rows == std::vector<LookupRow>{{0, 0, 0, 5}}));
        const auto next = first + " AFTER '" + *page.after + "'";
        Error(run(next), "INVALID_ARGUMENT", "reason=no_index");
        assert((Lookup(run(next + " ALLOW SCAN")).rows == std::vector<LookupRow>{{64, 0, 0, 6}}));
    }
    SessionState parameterized;
    const std::vector<std::optional<std::string>> enabled{std::string(1U, '\1')};
    assert(f.engine->PlanPayload(parameterized, "HELLO 3 WITH block_value_lookup=$1").parameter_limits ==
        std::vector<std::size_t>{1U});
    assert(f.engine->Execute(parameterized, "HELLO 3 WITH block_value_lookup=$1\r\n", enabled)
        .find("$18\r\nblock_value_lookup\r\n#t\r\n") != std::string::npos);
    Error(f.engine->Execute(parameterized, large + "\r\n"), "INVALID_ARGUMENT", "reason=no_index");
    SessionState invalid;
    Error(f.engine->Execute(invalid, "HELLO 3 WITH block_value_lookup=1\r\n"), "INVALID_ARGUMENT", "reason=option_value");
    f.Ok("CREATE INDEX by_v ON t (v)");
    assert(f.Run(large) == scan);
    assert(f.Run(large + " LIMIT 3") ==
        f.Run("GET BLOCKS 0 0 TO 64 0 FROM t LIMIT 3 WHERE NOT (NOT (v = 1)) ALLOW SCAN"));
    assert(f.Run(large + " AFTER 15 0 LIMIT 2") ==
        f.Run("GET BLOCKS 0 0 TO 64 0 FROM t AFTER 15 0 LIMIT 2 WHERE NOT (NOT (v = 1)) ALLOW SCAN"));

    const std::string lookup = "GET BLOCKS FROM t COLUMNS marker WHERE ";
    for (const auto* condition : {"marker = 5", "v = 1 OR marker = 5", "v IS NULL", "v <> 2",
             "NOT (v = 2)", "v = 1 AND marker / 0 = 1"})
        Error(f.Run(lookup + condition), "INVALID_ARGUMENT", "reason=no_index");
    Error(f.Run(lookup + "v = 1 OR marker = 5"), "INVALID_ARGUMENT", "columns=marker,v");
    Error(f.Run(lookup + "v = 1 AND marker / 0 = 1 ALLOW SCAN"), "INVALID_ARGUMENT", "division by zero");
    Error(f.Run(lookup + "v = 1 LIMIT 0"), "INVALID_ARGUMENT", "1 and 1024");
    Error(f.Run(lookup + "v = 1 LIMIT 1025"), "INVALID_ARGUMENT");
    Error(f.Run(lookup + "v = 1 AFTER 'invalid'"), "INVALID_ARGUMENT", "cursor");

    auto page = Lookup(f.Run(lookup + "v = 1 LIMIT 1"));
    assert(page.after && page.rows.size() == 1U);
    const auto indexed_after = " AFTER '" + *page.after + "'";
    f.Ok("DROP INDEX by_v ON t");
    Error(f.Run(lookup + "v = 1"), "INVALID_ARGUMENT", "reason=no_index");
    Error(f.Run(lookup + "v = 1 ALLOW SCAN" + indexed_after), "INVALID_ARGUMENT", "reason=index_unavailable");
    assert(AllLookupRows(f, lookup + "v = 1 ALLOW SCAN LIMIT 1").size() == 2U);
    page = Lookup(f.Run(lookup + "v = 1 ALLOW SCAN LIMIT 1"));
    assert(page.after && page.rows.size() == 1U);
    f.Ok("CREATE INDEX replacement ON t (v)");
    assert((Lookup(f.Run(lookup + "v = 1" + indexed_after)).rows == std::vector<LookupRow>{{64, 0, 0, 6}}));
    Error(f.Run(lookup + "v = 1 AFTER '" + *page.after + "'"), "INVALID_ARGUMENT", "reason=no_index");
    assert((Lookup(f.Run(lookup + "v = 1 ALLOW SCAN AFTER '" + *page.after + "'")).rows ==
        std::vector<LookupRow>{{64, 0, 0, 6}}));
}

void TestLookupTransactionIndexAndScan() {
    Fixture f;
    f.Ok("ENABLE FEATURE 'secondary_indexes'");
    f.Ok("CREATE TABLE t (v u16, marker u16) CHUNK 4 x 4");
    f.Ok("SET BLOCK 0 0 IN t v = 1, marker = 10");
    f.Ok("SET BLOCK 4 0 IN t v = 1, marker = 20");
    f.Ok("SET BLOCK 5 0 IN t v = 1, marker = 30");
    f.Ok("CREATE INDEX by_v ON t (v)");
    SessionState other;
    assert(f.engine->Execute(other, "HELLO 3\r\n").starts_with("%"));
    const std::string lookup = "GET BLOCKS FROM t COLUMNS marker LIMIT 1 WHERE v = 1";
    f.Ok("BEGIN");
    f.Ok("SET BLOCK -20 0 IN t v = 1, marker = 5");
    f.Ok("DELETE BLOCK 0 0 FROM t");
    f.Ok("SET CHUNK 1 0 IN t BLOCKS (SET 4 0 v = 2), (SET 6 0 v = 1, marker = 40)");
    assert(f.engine->Execute(other, "DELETE BLOCK 5 0 FROM t\r\n").starts_with(":"));
    assert(f.engine->Execute(other, "SET BLOCK 50 0 IN t v = 1, marker = 99\r\n").starts_with(":"));
    const std::string scan = "GET BLOCKS FROM t COLUMNS marker LIMIT 1 WHERE NOT (NOT (v = 1)) ALLOW SCAN";
    const std::string rectangle = "GET BLOCKS -20 0 TO 64 0 FROM t WHERE ";
    const std::vector<LookupRow> own{{-20, 0, 0, 5}, {5, 0, 0, 30}, {6, 0, 0, 40}};
    assert(AllLookupRows(f, lookup) == own && AllLookupRows(f, scan) == own);
    assert(f.Run(rectangle + "v = 1") == f.Run(rectangle + "NOT (NOT (v = 1)) ALLOW SCAN"));
    f.Ok("ROLLBACK");
    assert((AllLookupRows(f, lookup) ==
        std::vector<LookupRow>{{0, 0, 0, 10}, {4, 0, 0, 20}, {50, 0, 0, 99}}));
    f.Ok("BEGIN READ ONLY");
    f.Ok("DESCRIBE t");
    assert(f.engine->Execute(other, "SET BLOCK 0 0 IN t v = 2\r\n").starts_with(":"));
    const std::vector<LookupRow> snapshot{{0, 0, 0, 10}, {4, 0, 0, 20}, {50, 0, 0, 99}};
    assert(AllLookupRows(f, lookup) == snapshot && AllLookupRows(f, scan) == snapshot);
    f.Ok("COMMIT");
}

void TestIndexedGroupSnapshot() {
    Fixture f;
    f.Ok("ENABLE FEATURE 'secondary_indexes'");
    f.Ok("CREATE TABLE t (v u8, marker u8) CHUNK 2 x 2");
    f.Ok("CREATE INDEX by_v ON t (v)");
    f.Ok("SET BLOCKS -1 0 TO 0 0 IN t v=1,marker=pos_x+2 WHERE NOT EXISTS");
    const std::string lookup = "GET BLOCKS FROM t COLUMNS marker WHERE v = ";
    const std::vector<LookupRow> expected{{-1, 0, 0, 1}, {0, 0, 0, 2}};
    f.Ok("BEGIN READ ONLY");
    const auto before = f.Run("GET AREA -1 0 TO 0 0 FROM t");
    assert(before.starts_with("*2\r\n"));
    SessionState other;
    assert(f.engine->Execute(other, "HELLO 3\r\n").starts_with("%"));
    assert(f.engine->Execute(other, "SET AREA -1 0 TO 0 0 IN t v=v+1 WHERE EXISTS\r\n").starts_with("%3\r\n"));
    assert(f.Run("GET AREA -1 0 TO 0 0 FROM t") == before);
    assert(AllLookupRows(f, lookup + "1") == expected && AllLookupRows(f, lookup + "2").empty());
    f.Ok("COMMIT");
    assert(AllLookupRows(f, lookup + "1").empty() && AllLookupRows(f, lookup + "2") == expected);
    // Cancel at the commit decision after staging both the frames and indexes.
    StatementControl control(StatementControl::Clock::now(), 0U);
    assert(control.Start());
    {
        const ScopedStatementControl active(&control);
        bool decided = false;
        const ScopedDecisionHook stop([&] { assert(control.RequestStop(StatementStopReason::kCancelled)); }, decided);
        Error(f.Run("DELETE AREA -1 0 TO 0 0 FROM t RETURNING *"), "CANCELLED", "applied=false");
        assert(!decided);
    }
    assert(control.Complete() == StatementStopReason::kCancelled);
    assert(AllLookupRows(f, lookup + "2") == expected);
    f.Ok("DELETE AREA AROUND 0 0 RADIUS 1 FROM t WHERE v=2");
    assert(AllLookupRows(f, lookup + "2").empty());
}

void TestIndexedLookupWithSeededConcurrentWriters() {
    for (const bool read_only : {false, true}) {
        Fixture f;
        f.Ok("ENABLE FEATURE 'secondary_indexes'");
        f.Ok("CREATE TABLE t (n u8, code text(16)) CHUNK 4 x 4");
        for (int x = 0; x < 48; x += 4)
            f.Ok("SET BLOCK " + std::to_string(x) + " 0 IN t n = " + std::to_string(x) +
                (x % 8 == 0 ? ", code = 'abc'" : ", code = 'abd'"));
        f.Ok("CREATE INDEX by_code ON t (code PREFIX 2)");
        SessionState writer;
        assert(f.engine->Execute(writer, "HELLO 3\r\n").starts_with("%"));
        f.Ok(read_only ? "BEGIN READ ONLY" : "BEGIN");
        f.Ok("PING");
        const std::string prefix = "GET BLOCKS FROM t COLUMNS n LIMIT 2 WHERE ";
        const std::string condition = "code IN ('abc', 'abf') AND n >= 8";
        Error(f.Run(prefix + "NOT (NOT (" + condition + "))"), "INVALID_ARGUMENT", "reason=no_index");
        const std::string scan_condition = "NOT (NOT (" + condition + ")) ALLOW SCAN";
        const auto before = AllLookupRows(f, prefix + scan_condition);
        assert(before.size() == 5U);
        struct Recheck final : CommandEngineTestHook {
            std::latch ready{1};
            std::latch done{1};
            bool reached = false;
            void Run(Point point, std::string_view) override {
                if (point != Point::kBeforeIndexedBlockRecheck || reached) return;
                reached = true;
                ready.count_down();
                done.wait();
            }
        } recheck;
        f.engine->SetHookForTests(&recheck);
        std::thread concurrent([&] {
            recheck.ready.wait();
            const auto run = [&](const std::string& statement) { return f.engine->Execute(writer, statement + "\r\n"); };
            assert(run("DELETE BLOCK 8 0 FROM t").starts_with(":"));
            assert(run("SET BLOCK 12 0 IN t n = 12, code = 'abc'").starts_with(":"));
            assert(run("SET BLOCK 48 0 IN t n = 48, code = 'abc'").starts_with(":"));
            std::mt19937 random(147U);
            for (std::size_t i = 0; i < 12U; ++i) {
                const auto x = std::to_string(16U + 4U * (random() % 8U));
                const std::string code = random() % 2U == 0U ? "abc" : "abz";
                assert(run("SET BLOCK " + x + " 0 IN t n = " + x + ", code = '" + code + "'").starts_with(":"));
            }
            recheck.done.count_down();
        });
        const auto first = f.Run(prefix + condition);
        if (!recheck.reached) recheck.ready.count_down();
        concurrent.join();
        f.engine->SetHookForTests(nullptr);
        assert(recheck.reached);
        const auto first_page = Lookup(first);
        assert(first_page.rows == std::vector<LookupRow>(before.begin(), before.begin() + 2) && first_page.after);
        const auto continued = Lookup(f.Run(prefix + condition + " AFTER '" + *first_page.after + "'"));
        assert(continued.rows == std::vector<LookupRow>(before.begin() + 2, before.begin() + 4));
        assert(AllLookupRows(f, prefix + condition) == before);
        assert(AllLookupRows(f, prefix + scan_condition) == before);
        const std::string rectangle = "GET BLOCKS 0 0 TO 80 0 FROM t WHERE ";
        assert(f.Run(rectangle + condition) == f.Run(rectangle + scan_condition));
        f.Ok("ROLLBACK");
        Error(f.Run(prefix + condition + " AFTER '" + *first_page.after + "'"), "INVALID_ARGUMENT", "reason=index_unavailable");
        assert(AllLookupRows(f, prefix + condition) != before);
    }
}

void TestLookupResponseBound() {
    QueryLimits limits;
    limits.max_area_response_bytes = 180U;
    Fixture f(limits);
    f.Ok("ENABLE FEATURE 'secondary_indexes'");
    f.Ok("CREATE TABLE t (v u16, marker u8, name text(200)) CHUNK 4 x 4 CHUNK COLUMNS (kind u8 DEFAULT 1)");
    for (std::size_t x = 0U; x < 4U; ++x)
        f.Ok("SET BLOCK " + std::to_string(x) + " 0 IN t v = 1, marker = 3, name = '" + std::string(100U, 'a') + "'");
    f.Ok("CREATE INDEX by_v ON t (v)");
    const std::string wide = "GET BLOCKS FROM t WHERE v = 1";
    Error(f.Run(wide), "OUT_OF_RANGE", "reason=response_limit");
    const std::string projected = "GET BLOCKS FROM t COLUMNS marker WHERE v = 1 LIMIT 2";
    const auto first = f.Run(projected);
    const auto page = Lookup(first);
    assert(first.size() <= limits.max_area_response_bytes && page.rows.size() == 2U && page.after);
    assert(AllLookupRows(f, projected).size() == 4U);
    const auto residual = "GET BLOCKS FROM t COLUMNS marker LIMIT 2 WHERE v = 1 AND chunk.kind = 1 AND name = '" +
        std::string(100U, 'a') + "'";
    assert(AllLookupRows(f, residual) == AllLookupRows(f, projected));
}

void TestLookupCaptureBudget() {
    Fixture f;
    f.Ok("CREATE TABLE wide (v u8, pad bits(248)) CHUNK 1024 x 1024");
    std::size_t requested = 0U;
    const std::function<void(std::size_t)> reserve = [&](std::size_t bytes) {
        requested = bytes;
        if (bytes > 1024U * 1024U) throw ReplyAdmissionError("test budget exceeded");
    };
    Error(f.engine->Execute(f.session,
        "GET BLOCKS FROM wide COLUMNS v WHERE v = 1 LIMIT 1 ALLOW SCAN", {}, nullptr, &reserve),
        "BUSY", "reason=reply_budget");
    assert(requested >= 32U * 1024U * 1024U);

    f.Ok("ENABLE FEATURE 'secondary_indexes'");
    f.Ok("CREATE TABLE small (v u8) CHUNK 4 x 4");
    f.Ok("SET BLOCK 0 0 IN small v = 1");
    f.Ok("CREATE INDEX by_v ON small (v)");
    requested = 0U;
    Error(f.engine->Execute(f.session,
        "GET BLOCKS FROM small COLUMNS v WHERE v = 1 LIMIT 1", {}, nullptr, &reserve),
        "BUSY", "reason=reply_budget");
    assert(requested > 1024U * 1024U);
}

void TestPrefixRangePlanCaptureBudget() {
    Fixture f;
    f.Ok("ENABLE FEATURE 'secondary_indexes'");
    f.Ok("CREATE TABLE t (marker u8, data bytes(300)) CHUNK 4 x 4");
    f.Ok("CREATE INDEX by_data ON t (data PREFIX 256)");
    std::string condition = " WHERE data IN (x''";
    for (std::size_t i = 1U; i < 250U; ++i) condition += ", x''";
    condition += ')';
    constexpr std::size_t budget = 220U * 1024U;
    for (const auto* selector : {"GET BLOCKS FROM t COLUMNS marker", "GET BLOCKS 0 0 TO 64 0 FROM t COLUMNS marker"}) {
        std::vector<std::size_t> charges;
        const std::function<void(std::size_t)> reserve = [&](std::size_t bytes) {
            charges.push_back(bytes);
            if (bytes > budget) throw ReplyAdmissionError("test budget exceeded");
        };
        Error(f.engine->Execute(f.session, selector + condition + "\r\n", {}, nullptr, &reserve),
            "BUSY", "reason=reply_budget");
        // Admit the expression first, then reject the endpoint storage. Run
        // reader and candidate admission would already exceed one MiB.
        assert(charges.size() == 2U && charges[0] < budget);
        assert(charges[1] > budget && charges[1] < 1024U * 1024U);
    }
}

void TestLookupTerminalRow() {
    QueryLimits limits;
    limits.max_area_response_bytes = 200U;
    Fixture f(limits);
    f.Ok("ENABLE FEATURE 'secondary_indexes'");
    f.Ok("CREATE TABLE t (v u8, name text(120)) CHUNK 4 x 4");
    const std::string value(120U, 'a');
    f.Ok("SET BLOCK 0 0 IN t v = 1, name = '" + value + "'");
    f.Ok("CREATE INDEX by_v ON t (v)");
    const std::string index = "GET BLOCKS FROM t COLUMNS name WHERE v = 1 LIMIT 1";
    const std::string scan = "GET BLOCKS FROM t COLUMNS name WHERE NOT (NOT (v = 1)) LIMIT 1 ALLOW SCAN";
    const std::string expected = "%3\r\n$4\r\nrows\r\n*1\r\n*3\r\n:0\r\n:0\r\n$120\r\n" +
        value + "\r\n$4\r\nmore\r\n#f\r\n$5\r\nafter\r\n_\r\n";
    assert(f.Run(index) == expected);
    assert(f.Run(scan) == expected);
    f.Ok("SET BLOCK 1 0 IN t v = 1, name = '" + value + "'");
    Error(f.Run(index), "OUT_OF_RANGE", "reason=response_limit");
    Error(f.Run(scan), "OUT_OF_RANGE", "reason=response_limit");
}

void TestLookupTypedKeys() {
    Fixture f;
    f.Ok("ENABLE FEATURE 'secondary_indexes'");
    f.Ok("CREATE TABLE t (v f32 NULL, b bits(4), marker u8) CHUNK 2 x 2 x 2");
    f.Ok("SET BLOCK -1 0 1 IN t v = 0.1, b = b'1000', marker = 1");
    f.Ok("SET BLOCK 0 0 1 IN t v = -0.0, b = b'0100', marker = 2");
    f.Ok("SET BLOCK 0 0 2 IN t v = NAN, b = b'1000', marker = 3");
    f.Ok("SET BLOCK 0 0 3 IN t v = NULL, b = b'1000', marker = 4");
    f.Ok("CREATE INDEX by_v ON t (v)");
    f.Ok("CREATE INDEX by_b ON t (b)");
    const std::string lookup = "GET BLOCKS FROM t COLUMNS marker WHERE ";
    assert((Lookup(f.Run(lookup + "v = 0.1"), true).rows == std::vector<LookupRow>{{-1, 0, 1, 1}}));
    assert((Lookup(f.Run(lookup + "v = 0.0"), true).rows == std::vector<LookupRow>{{0, 0, 1, 2}}));
    assert(Lookup(f.Run(lookup + "v = NAN"), true).rows.empty());
    Error(f.Run(lookup + "v IS NOT NULL"), "INVALID_ARGUMENT", "reason=no_index");
    assert(Lookup(f.Run(lookup + "v IS NOT NULL ALLOW SCAN"), true).rows.size() == 3U);
    assert(Lookup(f.Run(lookup + "b IN (b'1000')"), true).rows.size() == 3U);
}

void TestThreeDimensions() {
    Fixture f;
    f.Ok("CREATE TABLE c (n u8) CHUNK 2 x 2 x 2");
    f.Ok("SET BLOCK 0 0 0 IN c n = 1");
    f.Ok("SET BLOCK 0 0 1 IN c n = 2");
    f.Ok("SET BLOCK 1 1 1 IN c n = 3");
    f.Ok("SET BLOCK 0 0 2 IN c n = 4");
    auto rows = Rows(f, f.Run("GET BLOCKS 0 0 0 TO 0 0 1 FROM c"), "c");
    assert(rows.size() == 1U && (rows[0].blocks == std::set<std::size_t>{0U, 4U}));
    rows = Rows(f, f.Run("GET BLOCKS 0 0 1 TO 1 1 2 FROM c WHERE n > 2"), "c");
    assert(rows.size() == 2U && (rows[0].blocks == std::set<std::size_t>{7U}) && rows[1].coord == (ChunkCoord{0, 0, 1}));
    assert(f.Run("AGGREGATE BLOCKS 0 0 0 TO 1 1 2 FROM c SUM(n)") == "%1\r\n$6\r\nsum(n)\r\n:10\r\n");
    Error(f.Run("GET BLOCKS 0 0 TO 1 1 FROM c"), "INVALID_ARGUMENT");
}

}  // namespace

int main() {
    TestGetBlocks();
    TestBlockPoints();
    TestBlockPointLimits();
    TestStoppedBlockPointsDoNotCountAsReads();
    TestAggregateBlocks();
    TestScanSelections();
    TestScanBlockData();
    TestClipCancellation();
    TestThreeDimensions();
    TestIndexedLookupsAgainstScan();
    TestPrefixLookupsAgainstScan();
    TestMaxPrefixCursor();
    TestLookupScanAdmission();
    TestLookupTransactionIndexAndScan();
    TestIndexedGroupSnapshot();
    TestIndexedLookupWithSeededConcurrentWriters();
    TestLookupTypedKeys();
    TestLookupResponseBound();
    TestLookupCaptureBudget();
    TestPrefixRangePlanCaptureBudget();
    TestLookupTerminalRow();
    return 0;
}
