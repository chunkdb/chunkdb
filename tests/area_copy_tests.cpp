// COPY and MOVE of a selection (docs/reference/chunks/copy-area.md): overlaps,
// offsets that split chunks, tables of different shape, columns, limits,
// transactions, feeds and restarts, and random copies against a plain map.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

#include "chunkdb/change_feed.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunkdb/types.hpp"
#include "feed_test_utils.hpp"
#include "login_helpers.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"

namespace {

using namespace chunkdb;
using Parameters = std::vector<std::optional<std::string>>;

struct Fixture {
    test::ScopedTempDir directory{"chunkdb-area-copy"};
    QueryLimits limits{};
    std::size_t txn_max_bytes = 0U;
    std::shared_ptr<TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    SessionState session;
    SessionState other;

    explicit Fixture(QueryLimits query_limits = {}, std::size_t max_bytes = 0U)
        : limits(query_limits), txn_max_bytes(max_bytes) { Open(); }
    void Open() {
        session = SessionState{};
        other = SessionState{};
        engine.reset();
        catalog.reset();
        CatalogConfig config;
        config.data_dir = directory.path();
        config.background_maintenance = false;
        config.query_limits = limits;
        catalog = std::make_shared<TableCatalog>(config);
        EngineConfig engine_config{.require_auth = false, .txn_max_duration = txn_test::kTxnDuration};
        if (txn_max_bytes != 0U) engine_config.txn_max_bytes = txn_max_bytes;
        engine = std::make_unique<CommandEngine>(engine_config, catalog);
        for (auto* state : {&session, &other}) assert(engine->Execute(*state, "HELLO 3\r\n").starts_with('%'));
    }
    std::string Run(std::string_view statement, const Parameters& parameters = {}) {
        return engine->Execute(session, std::string(statement) + "\r\n", parameters);
    }
    std::string RunOther(std::string_view statement) { return engine->Execute(other, std::string(statement) + "\r\n"); }
    void Ok(std::string_view statement, const Parameters& parameters = {}) {
        const auto reply = Run(statement, parameters);
        if (!reply.starts_with('-')) return;
        std::fprintf(stderr, "%s: %s", std::string(statement).c_str(), reply.c_str());
        assert(false);
    }
};

void Expect(const std::string& reply, std::string_view wanted) {
    if (reply == wanted) return;
    std::fprintf(stderr, "expected '%s', got '%s'\n", std::string(wanted).c_str(), reply.c_str());
    assert(false);
}

void ExpectError(const std::string& reply, std::string_view code, std::string_view part = {}) {
    if (reply.starts_with("-ERR " + std::string(code) + " ") && reply.find(part) != std::string::npos) return;
    std::fprintf(stderr, "expected %s with '%s', got '%s'\n", std::string(code).c_str(), std::string(part).c_str(), reply.c_str());
    assert(false);
}

// The counts at the start of an area write's reply.
void ExpectCounts(const std::string& reply, std::size_t chunks, std::size_t blocks) {
    const auto wanted = "\r\n$6\r\nchunks\r\n:" + std::to_string(chunks) + "\r\n$6\r\nblocks\r\n:" + std::to_string(blocks) + "\r\n";
    if (reply.starts_with('%') && reply.find(wanted) == 2U) return;
    std::fprintf(stderr, "expected %zu chunks and %zu blocks, got '%s'\n", chunks, blocks, reply.c_str());
    assert(false);
}

std::string Row(std::uint64_t n) { return "*1\r\n:" + std::to_string(n) + "\r\n"; }

using Values = std::vector<ColumnValue>;
using World = std::map<ChunkCoord, Values>;

// Every present block of a box around the origin.
World ReadWorld(Fixture& f, const std::string& table, std::int64_t reach, std::int64_t depth) {
    const auto lease = f.catalog->Require(table)->Acquire();
    auto& store = lease->store();
    const bool deep = store.geometry().dims() == 3U;
    World world;
    for (std::int64_t x = -reach; x <= reach; ++x)
        for (std::int64_t y = -reach; y <= reach; ++y)
            for (std::int64_t z = deep ? -depth : 0; z <= (deep ? depth : 0); ++z)
                if (auto row = deep ? store.GetBlock3D(x, y, z) : store.GetBlock(x, y)) world[{x, y, z}] = std::move(*row);
    return world;
}

std::string Point(const ChunkCoord& at, bool deep) {
    return std::to_string(at.x) + " " + std::to_string(at.y) + (deep ? " " + std::to_string(at.z) : "");
}

struct Copy {
    ChunkCoord first{};
    ChunkCoord last{};
    ChunkCoord at{};
    bool move = false;
    bool clear_absent = false;
    // WHERE n < limit.
    std::optional<std::uint64_t> below{};
};

// What the statement does to a plain map. Every value comes from `source` as
// it was, also when both maps are one.
std::size_t Apply(const World& source, World& target, const Copy& copy) {
    const auto before = target;
    const auto old = source;
    std::vector<std::pair<ChunkCoord, Values>> placed;
    for (auto x = copy.first.x; x <= copy.last.x; ++x) {
        for (auto y = copy.first.y; y <= copy.last.y; ++y) {
            for (auto z = copy.first.z; z <= copy.last.z; ++z) {
                const ChunkCoord to{copy.at.x + (x - copy.first.x), copy.at.y + (y - copy.first.y), copy.at.z + (z - copy.first.z)};
                const auto found = old.find({x, y, z});
                if (found == old.end()) {
                    if (copy.clear_absent) target.erase(to);
                    continue;
                }
                if (copy.below && std::get<std::uint64_t>(found->second.front()) >= *copy.below) continue;
                if (copy.move) target.erase({x, y, z});
                placed.emplace_back(to, found->second);
            }
        }
    }
    for (auto& [to, row] : placed) target[to] = std::move(row);
    std::size_t changed = 0U;
    for (const auto& [at, row] : before) {
        const auto now = target.find(at);
        if (now == target.end() || now->second != row) ++changed;
    }
    for (const auto& [at, row] : target)
        if (!before.contains(at)) ++changed;
    return changed;
}

std::string Statement(const Copy& copy, const std::string& source, const std::string& target, bool deep) {
    return std::string(copy.move ? "MOVE" : "COPY") + " BLOCKS " + Point(copy.first, deep) + " TO " + Point(copy.last, deep) +
        (copy.move ? " IN " + source : " FROM " + source + " INTO " + target) + " AT " + Point(copy.at, deep) +
        (copy.clear_absent ? " CLEAR ABSENT" : "") + (copy.below ? " WHERE n < " + std::to_string(*copy.below) : "");
}

void ExpectWorld(Fixture& f, const std::string& table, const World& wanted, std::int64_t reach, std::int64_t depth,
    const std::string& statement) {
    if (ReadWorld(f, table, reach, depth) == wanted) return;
    std::fprintf(stderr, "table %s differs from the model after %s\n", table.c_str(), statement.c_str());
    assert(false);
}

void ExpectBlocks(const std::string& reply, std::size_t blocks, const std::string& statement) {
    if (reply.starts_with("%3\r\n") && reply.find("\r\n$6\r\nblocks\r\n:" + std::to_string(blocks) + "\r\n") != std::string::npos) return;
    std::fprintf(stderr, "%s: expected %zu blocks, got '%s'\n", statement.c_str(), blocks, reply.c_str());
    assert(false);
}

void RepliesAndReturning() {
    Fixture f;
    f.Ok("CREATE TABLE t (n u16) CHUNK 2 x 2");
    f.Ok("SET BLOCK 0 0 IN t n = 1");
    f.Ok("SET BLOCK 1 0 IN t n = 2");
    // Blocks 0 and 1 go to blocks -1 and 0, which two chunks hold.
    const auto copied = f.Run("COPY AREA 0 0 TO 0 0 FROM t INTO t AT -1 0 RETURNING NEW n");
    const auto version = f.catalog->Require("t")->Acquire()->store().GetChunkVersion(-1, 0);
    const auto text = std::to_string(version);
    Expect(copied, "%4\r\n$6\r\nchunks\r\n:2\r\n$6\r\nblocks\r\n:2\r\n$8\r\nversions\r\n*2\r\n*3\r\n:-1\r\n:0\r\n:" + text +
        "\r\n*3\r\n:0\r\n:0\r\n:" + text + "\r\n$4\r\nrows\r\n*2\r\n*3\r\n:-1\r\n:0\r\n:1\r\n*3\r\n:0\r\n:0\r\n:2\r\n");
    Expect(f.Run("GET BLOCK 1 0 FROM t"), Row(2U));
    // Block 0 already has the value of block 1 now.
    ExpectCounts(f.Run("COPY AREA 0 0 TO 0 0 FROM t INTO t AT -1 0"), 1U, 1U);
    // A copy onto itself changes nothing.
    Expect(f.Run("COPY AREA -1 0 TO 0 0 FROM t INTO t AT -2 0"),
        "%3\r\n$6\r\nchunks\r\n:0\r\n$6\r\nblocks\r\n:0\r\n$8\r\nversions\r\n*0\r\n");
    Expect(f.Run("MOVE AREA -1 0 TO 0 0 IN t AT -2 0"),
        "%3\r\n$6\r\nchunks\r\n:0\r\n$6\r\nblocks\r\n:0\r\n$8\r\nversions\r\n*0\r\n");
    // OLD names the blocks that were there, NEW those that are.
    const auto old = f.Run("MOVE BLOCKS 1 0 TO 1 0 IN t AT 5 1 RETURNING OLD *");
    ExpectCounts(old, 2U, 2U);
    assert(old.ends_with("$4\r\nrows\r\n*1\r\n*3\r\n:1\r\n:0\r\n:2\r\n"));
    const auto now = f.Run("MOVE BLOCKS 5 1 TO 5 1 IN t AT 1 0 RETURNING NEW *");
    assert(now.ends_with("$4\r\nrows\r\n*1\r\n*3\r\n:1\r\n:0\r\n:2\r\n"));
    // AROUND: AT takes the lowest corner of the box around the radius.
    f.Ok("CREATE TABLE ball (n u16) CHUNK 2 x 2");
    ExpectCounts(f.Run("COPY AREA AROUND 0 0 RADIUS 1 FROM t INTO ball AT 0 0"), 2U, 3U);
    Expect(f.Run("GET BLOCK 1 2 FROM ball"), f.Run("GET BLOCK -1 0 FROM t"));
    Expect(f.Run("GET BLOCK 3 2 FROM ball"), Row(2U));
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM t INTO t AT 0 0 ID $1", {"once"}), "SYNTAX", "take no ID");
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM t INTO missing AT 0 0"), "NO_TABLE", "missing");
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM missing INTO t AT 0 0"), "NO_TABLE", "missing");
    ExpectError(f.Run("COPY AREA 1 0 TO 0 0 FROM t INTO t AT 0 0"), "INVALID_ARGUMENT", "reversed");
    ExpectError(f.Run("COPY AREA 0 0 0 TO 0 0 0 FROM t INTO t AT 0 0 0"), "INVALID_ARGUMENT");
}

// Every direction, with offsets shorter and longer than a chunk.
void OverlapsTakeTheOldValues() {
    for (const bool move : {false, true}) {
        for (const bool clear_absent : {false, true}) {
            Fixture f;
            f.Ok("CREATE TABLE t (n u16) CHUNK 4 x 3");
            for (const std::int64_t dx : {-5, -1, 0, 1, 4}) {
                for (const std::int64_t dy : {-4, -1, 0, 2, 3}) {
                    f.Ok("DELETE BLOCKS -9 -7 TO 7 7 FROM t");
                    // Blocks with holes, and one value for each position.
                    f.Ok("SET BLOCKS -6 -5 TO 6 5 IN t n = (pos_x + 10) * 50 + pos_y + 10 "
                         "WHERE NOT EXISTS AND (pos_x * pos_x + pos_y * 3 + 40) % 5 <> 0");
                    auto model = ReadWorld(f, "t", 12, 0);
                    assert(model.size() > 60U && model.size() < 143U);
                    const Copy copy{.first = {-4, -3, 0}, .last = {3, 4, 0}, .at = {-4 + dx, -3 + dy, 0},
                        .move = move, .clear_absent = clear_absent};
                    const auto statement = Statement(copy, "t", "t", false);
                    const auto blocks = Apply(model, model, copy);
                    ExpectBlocks(f.Run(statement), blocks, statement);
                    ExpectWorld(f, "t", model, 12, 0, statement);
                }
            }
        }
    }
}

void RandomCopiesMatchAMap() {
    for (const bool deep : {false, true}) {
        Fixture f;
        const std::string columns = "(n u16, w text(12) NULL, plain bytes(4), mask bits(3), small i5 NULL, lit bool)";
        f.Ok("CREATE TABLE a " + columns + (deep ? " CHUNK 3 x 5 x 2" : " CHUNK 3 x 5"));
        f.Ok("CREATE TABLE b " + columns + (deep ? " CHUNK 4 x 2 x 3" : " CHUNK 4 x 2"));
        std::map<std::string, World> model{{"a", {}}, {"b", {}}};
        std::mt19937 random(deep ? 493U : 492U);
        const auto pick = [&](std::int64_t lowest, std::int64_t highest) {
            return lowest + static_cast<std::int64_t>(random() % static_cast<std::uint32_t>(highest - lowest + 1));
        };
        const std::int64_t depth = deep ? 4 : 0;
        // No statement reaches past it.
        constexpr std::int64_t reach = 16;
        const auto point = [&](std::int64_t around) {
            return ChunkCoord{pick(-around, around), pick(-around, around), deep ? pick(-2, 2) : 0};
        };
        for (int round = 0; round < (deep ? 40 : 100); ++round) {
            for (int i = 0; i < 6; ++i) {
                const std::string table = random() % 2U == 0U ? "a" : "b";
                const auto block = point(7);
                const auto at = Point(block, deep);
                const auto n = pick(0, 9);
                if (random() % 4U == 0U) f.Ok("DELETE BLOCK " + at + " FROM " + table);
                else f.Ok("SET BLOCK " + at + " IN " + table + " n = " + std::to_string(n) +
                    ", w = " + (n % 3 == 0 ? "NULL" : n % 3 == 1 ? "''" : "'word" + std::to_string(n) + "'") +
                    ", plain = " + (n % 2 == 0 ? "x''" : "x'0" + std::to_string(n) + "'") + ", mask = b'" +
                    (n % 2 == 0 ? "101" : "010") + "', small = " + (n % 4 == 0 ? "NULL" : std::to_string(n - 7)) +
                    ", lit = " + (n > 4 ? "true" : "false"));
                const auto lease = f.catalog->Require(table)->Acquire();
                auto row = deep ? lease->store().GetBlock3D(block.x, block.y, block.z) : lease->store().GetBlock(block.x, block.y);
                if (row) model[table][block] = std::move(*row);
                else model[table].erase(block);
            }
            const std::string source = random() % 2U == 0U ? "a" : "b";
            Copy copy{.first = point(7), .at = point(7), .move = random() % 3U == 0U, .clear_absent = random() % 2U == 0U};
            const std::int64_t side = deep ? 4 : 8;
            copy.last = {copy.first.x + pick(0, side), copy.first.y + pick(0, side), deep ? copy.first.z + pick(0, 2) : 0};
            if (random() % 2U == 0U) copy.below = static_cast<std::uint64_t>(pick(1, 9));
            const std::string target = copy.move || random() % 3U == 0U ? source : source == "a" ? "b" : "a";
            const auto statement = Statement(copy, source, target, deep);
            const auto blocks = Apply(model[source], model[target], copy);
            // In a transaction the same change waits for COMMIT.
            const bool transaction = random() % 3U == 0U;
            if (transaction) f.Ok("BEGIN");
            ExpectBlocks(f.Run(statement), blocks, statement);
            if (transaction) f.Ok("COMMIT");
            ExpectWorld(f, "a", model["a"], reach, depth, statement);
            ExpectWorld(f, "b", model["b"], reach, depth, statement);
        }
    }
}

void ColumnsPairByName() {
    Fixture f;
    f.Ok("CREATE TABLE plan (n u8, w text(8) NULL, stamp u64 DEFAULT COMMIT_TIME) CHUNK 4 x 4 CHUNK COLUMNS (owner u8 DEFAULT 1)");
    f.Ok("CREATE TABLE world (extra u8 DEFAULT 9, note text(8) DEFAULT 'new', w text(8) NULL, stamp u64 DEFAULT COMMIT_TIME, "
         "n u8 CHECK (n < 100)) CHUNK 3 x 3 CHUNK COLUMNS (owner u8 DEFAULT 5)");
    f.Ok("SET BLOCK 0 0 IN plan n = 1, w = 'one', stamp = 5");
    f.Ok("SET BLOCK 1 0 IN plan n = 2, stamp = 5");
    f.Ok("SET BLOCK 2 0 IN plan n = 200, stamp = 5");
    f.Ok("SET BLOCK 10 0 IN world n = 50, extra = 7, note = 'kept', w = 'old'");
    // One refused block refuses all of them.
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM plan INTO world AT 9 0"), "CHECK_FAILED");
    Expect(f.Run("GET BLOCK 9 0 FROM world"), "_\r\n");
    ExpectCounts(f.Run("COPY AREA 0 0 TO 0 0 FROM plan INTO world AT 9 0 WHERE n < 100 AND chunk.owner = 1"), 1U, 2U);
    Expect(f.Run("GET BLOCK 9 0 FROM world COLUMNS n, w, extra, note"), "*4\r\n:1\r\n$3\r\none\r\n:9\r\n$3\r\nnew\r\n");
    // A block that was there keeps the columns that the source lacks.
    Expect(f.Run("GET BLOCK 10 0 FROM world COLUMNS n, w, extra, note"), "*4\r\n:2\r\n_\r\n:7\r\n$4\r\nkept\r\n");
    // The commit stamps the copies, and the target chunk has its own columns.
    ExpectCounts(f.Run("SET BLOCKS 9 0 TO 10 0 IN world extra = 3 WHERE stamp > 5 AND chunk.owner = 5"), 1U, 2U);
    f.Ok("CREATE TABLE strict (n u8, w text(8)) CHUNK 2 x 2");
    f.Ok("CREATE TABLE loose (n u8, w text(8) NULL) CHUNK 2 x 2");
    f.Ok("CREATE TABLE wide (n u16, w text(8)) CHUNK 2 x 2");
    f.Ok("CREATE TABLE narrow (n u8) CHUNK 2 x 2");
    f.Ok("CREATE TABLE owned (n u8, w text(8), who u8 REQUIRED) CHUNK 2 x 2");
    f.Ok("CREATE TABLE deep (n u8, w text(8)) CHUNK 2 x 2 x 2");
    f.Ok("SET BLOCK 0 0 IN loose n = 1, w = 'a'");
    f.Ok("SET BLOCK 1 0 IN loose n = 2");
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM loose INTO strict AT 0 0"), "INVALID_ARGUMENT", "holds NULL in column w");
    ExpectCounts(f.Run("COPY AREA 0 0 TO 0 0 FROM loose INTO strict AT 0 0 WHERE w IS NOT NULL"), 1U, 1U);
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM strict INTO wide AT 0 0"), "INVALID_ARGUMENT", "reason=incompatible_columns");
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM strict INTO narrow AT 0 0"), "INVALID_ARGUMENT", "reason=incompatible_columns");
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM strict INTO owned AT 0 0"), "INVALID_ARGUMENT", "reason=incompatible_columns");
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM strict INTO deep AT 0 0"), "INVALID_ARGUMENT");
    ExpectCounts(f.Run("COPY AREA 0 0 TO 0 0 FROM narrow INTO strict AT 0 0"), 0U, 0U);
    // A first write must supply REQUIRED chunk columns, also here.
    f.Ok("CREATE TABLE claimed (n u8) CHUNK 2 x 2 CHUNK COLUMNS (owner u8 REQUIRED)");
    f.Ok("SET BLOCK 0 0 IN narrow n = 4");
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM narrow INTO claimed AT 0 0"), "INVALID_ARGUMENT", "REQUIRED chunk columns");
}

void RefusalsChangeNothing() {
    Fixture f(QueryLimits{.max_area_chunks = 16U, .txn_max_written_chunks = 4U, .txn_max_read_chunks = 9U});
    f.Ok("CREATE TABLE t (n u8) CHUNK 2 x 2");
    f.Ok("CREATE TABLE big (n u8) CHUNK 16 x 16");
    f.Ok("SET BLOCKS 0 0 TO 3 3 IN t n = 1 WHERE NOT EXISTS");
    const auto revision = f.Run("GET BLOCK 0 0 FROM t WITH VERSION");
    const auto refused = [&](std::string_view statement, std::string_view code, std::string_view part) {
        ExpectError(f.Run(statement), code, part);
        Expect(f.Run("AGGREGATE AREA -2 -2 TO 1 1 FROM t COUNT(*)"), "%1\r\n$8\r\ncount(*)\r\n:16\r\n");
        Expect(f.Run("GET BLOCK 0 0 FROM t WITH VERSION"), revision);
    };
    // Four chunks at an odd offset are nine targets, and four more for a move.
    refused("COPY BLOCKS 0 0 TO 3 3 FROM t INTO t AT 9 9", "INVALID_ARGUMENT", "COPY writes at most 4 chunks");
    refused("MOVE BLOCKS 0 0 TO 3 3 IN t AT 8 8", "INVALID_ARGUMENT", "MOVE writes at most 4 chunks");
    refused("COPY AREA 0 0 TO 16 0 FROM t INTO big AT 0 0", "INVALID_ARGUMENT", "area exceeds its limit of 16");
    refused("COPY AREA 0 0 TO 9 0 FROM t INTO big AT 0 0", "INVALID_ARGUMENT", "reads at most 9 chunks");
    refused("COPY BLOCKS 0 0 TO 3 3 FROM t INTO t AT 9223372036854775805 0", "OUT_OF_RANGE", "64-bit");
    refused("COPY BLOCKS -9223372036854775808 0 TO 0 0 FROM t INTO t AT 0 0", "INVALID_ARGUMENT", "area exceeds");
    ExpectCounts(f.Run("COPY BLOCKS 0 0 TO 3 3 FROM t INTO t AT 8 8"), 4U, 16U);
    // The last block that a coordinate reaches, and the first.
    ExpectCounts(f.Run("COPY BLOCKS 0 0 TO 1 1 FROM t INTO t AT 9223372036854775806 -9223372036854775808"), 1U, 4U);
    Expect(f.Run("GET BLOCK 9223372036854775807 -9223372036854775807 FROM t"), Row(1U));
    ExpectCounts(f.Run("MOVE BLOCKS 9223372036854775806 -9223372036854775808 TO 9223372036854775807 -9223372036854775807 IN t "
        "AT -9223372036854775808 9223372036854775806"), 2U, 8U);
    Expect(f.Run("GET BLOCK -9223372036854775808 9223372036854775807 FROM t"), Row(1U));

    f.Ok("BEGIN");
    ExpectError(f.Run("COPY BLOCKS 0 0 TO 3 3 FROM t INTO t AT 9 9"), "INVALID_ARGUMENT", "writes at most 4 chunks");
    f.Ok("SET BLOCK 40 0 IN t n = 3");
    ExpectError(f.Run("COPY BLOCKS 0 0 TO 3 3 FROM t INTO t AT 20 20"), "INVALID_ARGUMENT", "writes at most 4 chunks");
    // Nine chunks more would be two too many, and a refusal reads none.
    ExpectCounts(f.Run("COPY BLOCKS 0 0 TO 1 1 FROM t INTO t AT 20 20"), 1U, 4U);
    const auto read = f.session.transaction->read_chunks;
    assert(read == 2U);
    ExpectError(f.Run("COPY AREA 100 0 TO 107 0 FROM t INTO big AT 0 0"), "INVALID_ARGUMENT", "reads at most 9 chunks");
    assert(f.session.transaction->read_chunks == read);
    f.Ok("COMMIT");
    Expect(f.Run("GET BLOCK 21 21 FROM t"), Row(1U));

    // Both the chunks written and those read count against the memory limit.
    Fixture small({}, 5120U);
    small.Ok("CREATE TABLE t (n u8 NULL, v bytes(2048) NULL) CHUNK 2 x 2");
    small.Ok("SET BLOCK 0 0 IN t v = $1", {std::string(2000U, 'v')});
    small.Ok("SET BLOCK 1 0 IN t v = $1", {std::string(2000U, 'w')});
    ExpectError(small.Run("COPY AREA 0 0 TO 0 0 FROM t INTO t AT 4 0"), "INVALID_ARGUMENT", "--txn-max-bytes");
    Expect(small.Run("GET BLOCK 4 0 FROM t"), "_\r\n");
    ExpectCounts(small.Run("COPY BLOCKS 0 0 TO 0 0 FROM t INTO t AT 4 0"), 1U, 1U);
    assert(small.Run("GET BLOCK 4 0 FROM t") == small.Run("GET BLOCK 0 0 FROM t"));
}

void TransactionsCopyTheirOwnView() {
    Fixture f;
    f.Ok("CREATE TABLE plan (n u8) CHUNK 2 x 2");
    f.Ok("CREATE TABLE world (n u8) CHUNK 3 x 3");
    f.Ok("SET BLOCKS 0 0 TO 1 1 IN plan n = 1 WHERE NOT EXISTS");
    f.Ok("BEGIN");
    f.Ok("SET BLOCK 0 0 IN plan n = 7");
    f.Ok("SET BLOCK 5 5 IN world n = 9");
    // One private block of the source and one of the target.
    const auto copied = f.Run("COPY AREA 0 0 TO 0 0 FROM plan INTO world AT 4 4 RETURNING OLD n");
    ExpectCounts(copied, 1U, 4U);
    assert(copied.find("$8\r\nversions\r\n_\r\n") != std::string::npos);
    assert(copied.ends_with("$4\r\nrows\r\n*1\r\n*3\r\n:5\r\n:5\r\n:9\r\n"));
    Expect(f.Run("GET BLOCK 4 4 FROM world"), Row(7U));
    ExpectCounts(f.Run("MOVE BLOCKS 4 4 TO 5 5 IN world AT 5 5"), 4U, 7U);
    Expect(f.RunOther("GET BLOCK 5 5 FROM world"), "_\r\n");
    f.Ok("COMMIT");
    Expect(f.Run("GET BLOCK 5 5 FROM world"), Row(7U));
    Expect(f.Run("GET BLOCK 6 6 FROM world"), Row(1U));
    Expect(f.Run("GET BLOCK 4 4 FROM world"), "_\r\n");

    f.Ok("BEGIN");
    f.Ok("COPY AREA 0 0 TO 0 0 FROM plan INTO world AT 40 40");
    f.Ok("ROLLBACK");
    Expect(f.Run("GET BLOCK 40 40 FROM world"), "_\r\n");
    f.Ok("BEGIN READ ONLY");
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM plan INTO world AT 40 40"), "INVALID_ARGUMENT", "READ ONLY");
    f.Ok("ROLLBACK");

    // COMMIT depends on the source, also on a chunk without a block.
    for (const auto* change : {"SET BLOCK 1 1 IN plan n = 3", "SET BLOCK 2 0 IN plan n = 3", "SET BLOCK 60 60 IN world n = 3"}) {
        f.Ok("DELETE BLOCKS 2 0 TO 3 1 FROM plan");
        f.Ok("BEGIN");
        f.Ok("COPY AREA 0 0 TO 1 0 FROM plan INTO world AT 60 60");
        assert(f.RunOther(change).starts_with(':'));
        ExpectError(f.Run("COMMIT"), "CONFLICT");
        Expect(f.Run("GET BLOCK 61 61 FROM world"), "_\r\n");
    }
}

// A transaction that deletes a block and creates it again gives its commit time
// no value, whichever statements it uses. An explicit zero is a value.
void ABlockCreatedAgainIsStamped() {
    Fixture f;
    const std::string columns = "(n u8, updated u64 DEFAULT COMMIT_TIME CHECK (updated > 0)) CHUNK 4 x 4";
    f.Ok("CREATE TABLE plan " + columns);
    f.Ok("CREATE TABLE t " + columns);
    f.Ok("CREATE TABLE free (n u8, updated u64 DEFAULT COMMIT_TIME) CHUNK 4 x 4");
    f.Ok("SET BLOCK 0 0 IN plan n = 2, updated = 5");
    // A first write of this chunk would be a change of its own.
    f.Ok("SET BLOCK 9 0 IN t n = 1");
    f.Ok("DELETE BLOCK 9 0 FROM t");
    const auto updated = [&](const std::string& table, std::int64_t x) {
        const auto row = f.catalog->Require(table)->Acquire()->store().GetBlock(x, 0);
        return std::get<std::uint64_t>(row.value().back());
    };
    using Statements = std::vector<std::string>;
    for (const auto& body : std::vector<Statements>{
             {"DELETE BLOCKS 0 0 TO 0 0 FROM t", "COPY BLOCKS 0 0 TO 0 0 FROM plan INTO t AT 0 0"},
             {"DELETE BLOCK 0 0 FROM t", "SET BLOCK 0 0 IN t n = 2"},
             {"DELETE BLOCK 0 0 FROM t", "SET BLOCK 0 0 IN t n = 2", "GET CHUNK 0 0 FROM t"},
             {"DELETE BLOCK 0 0 FROM t", "SET BLOCK 0 0 IN t n = 3", "SET BLOCK 0 0 IN t n = 2"},
             {"DELETE BLOCK 0 0 FROM t", "SET BLOCK 0 0 IN t n = 1", "SET AREA 0 0 TO 0 0 IN t n = n + 1"},
             {"DELETE BLOCKS 0 0 TO 0 0 FROM t", "SET BLOCK 0 0 IN t n = 2"},
             {"DELETE BLOCKS 0 0 TO 0 0 FROM t", "SET BLOCKS 0 0 TO 0 0 IN t n = 2 WHERE NOT EXISTS"},
             {"SET CHUNK 0 0 IN t BLOCKS (DELETE 0 0)", "SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n = 2)"},
             {"MOVE BLOCKS 0 0 TO 0 0 IN t AT 9 0", "SET BLOCKS 9 0 TO 9 0 IN t n = 2", "MOVE BLOCKS 9 0 TO 9 0 IN t AT 0 0"}}) {
        f.Ok("SET BLOCK 0 0 IN t n = 1, updated = 7");
        assert(updated("t", 0) == 7U);
        f.Ok("BEGIN");
        for (const auto& statement : body) f.Ok(statement);
        Expect(f.Run("GET BLOCK 0 0 FROM t"), "*2\r\n:2\r\n:0\r\n");
        f.Ok("COMMIT");
        if (updated("t", 0) <= 7U) std::fprintf(stderr, "no commit time after %s\n", body.back().c_str());
        assert(updated("t", 0) > 7U);
        f.Ok("DELETE BLOCK 0 0 FROM t");
    }
    // The same block again is no change, so it keeps its time and version.
    for (const auto& body : std::vector<Statements>{
             {"DELETE BLOCK 0 0 FROM t", "SET BLOCK 0 0 IN t n = 1"},
             {"DELETE BLOCKS 0 0 TO 0 0 FROM t", "SET BLOCKS 0 0 TO 0 0 IN t n = 1 WHERE NOT EXISTS"},
             {"MOVE BLOCKS 0 0 TO 0 0 IN t AT 9 0", "MOVE BLOCKS 9 0 TO 9 0 IN t AT 0 0"}}) {
        f.Ok("SET BLOCK 0 0 IN t n = 1, updated = 7");
        f.Ok("BEGIN");
        for (const auto& statement : body) f.Ok(statement);
        Expect(f.Run("COMMIT"), "_\r\n");
        assert(updated("t", 0) == 7U);
        f.Ok("DELETE BLOCK 0 0 FROM t");
    }
    // The projected form of a block without a time, from another table.
    const auto form = [&] {
        const auto reply = f.Run("GET CHUNK 0 0 FROM plan COLUMNS n");
        const auto start = reply.find("\r\n") + 2U;
        return reply.substr(start, reply.size() - start - 2U);
    }();
    f.Ok("SET BLOCK 0 0 IN free n = 1, updated = 7");
    f.Ok("BEGIN");
    f.Ok("DELETE BLOCK 0 0 FROM free");
    f.Ok("SET CHUNK 0 0 IN free COLUMNS n $1", {form});
    f.Ok("COMMIT");
    assert(updated("free", 0) > 7U);
    // A given zero stays zero, also in a second statement that changes only it.
    for (const auto& body : std::vector<Statements>{
             {"DELETE BLOCK 0 0 FROM free", "SET BLOCK 0 0 IN free n = 2, updated = 0"},
             {"DELETE BLOCK 0 0 FROM free", "SET BLOCK 0 0 IN free n = 2", "SET BLOCK 0 0 IN free updated = 0"},
             {"DELETE BLOCKS 0 0 TO 0 0 FROM free", "SET BLOCKS 0 0 TO 0 0 IN free n = 2, updated = 0 WHERE NOT EXISTS"},
             {"DELETE BLOCKS 0 0 TO 0 0 FROM free", "SET BLOCKS 0 0 TO 0 0 IN free n = 2 WHERE NOT EXISTS",
                 "SET AREA 0 0 TO 0 0 IN free updated = 0"},
             {"COPY BLOCKS 0 0 TO 0 0 FROM plan INTO free AT 0 0", "SET BLOCK 0 0 IN free updated = 0"}}) {
        f.Ok("SET BLOCK 0 0 IN free n = 1, updated = 7");
        f.Ok("BEGIN");
        for (const auto& statement : body) f.Ok(statement);
        f.Ok("COMMIT");
        assert(updated("free", 0) == 0U);
        f.Ok("DELETE BLOCK 0 0 FROM free");
    }
}

void ATableSwapDuringTheStartConflicts() {
    Fixture f;
    f.Ok("CREATE TABLE plan (n u8) CHUNK 2 x 2");
    f.Ok("CREATE TABLE world (n u8) CHUNK 2 x 2");
    f.Ok("SET BLOCK 0 0 IN plan n = 1");
    struct Swap final : CommandEngineTestHook {
        Fixture& fixture;
        bool armed = true;
        explicit Swap(Fixture& owner) : fixture(owner) {}
        void Run(Point point, std::string_view table) override {
            // The source is resolved by now, and the target is not.
            if (point != Point::kAfterTableRightCheck || table != "world" || !std::exchange(armed, false)) return;
            std::thread([&] { Expect(fixture.RunOther("SWAP TABLES plan, world"), "+OK\r\n"); }).join();
        }
    } hook(f);
    f.engine->SetHookForTests(&hook);
    ExpectError(f.Run("COPY AREA 0 0 TO 0 0 FROM plan INTO world AT 2 0"), "CONFLICT", "reason=table_changed");
    f.engine->SetHookForTests(nullptr);
    assert(!hook.armed);
    Expect(f.Run("GET BLOCK 2 0 FROM world"), "_\r\n");
    Expect(f.Run("GET BLOCK 0 0 FROM world"), Row(1U));
    // The names stand for two tables again.
    ExpectCounts(f.Run("COPY AREA 0 0 TO 0 0 FROM world INTO plan AT 2 0"), 1U, 1U);
}

void ABallPastTheCoordinatesIsRefused() {
    Fixture f;
    // A chunk of one block, so that every chunk coordinate is a block one.
    f.Ok("CREATE TABLE flat (n u8) CHUNK 1 x 1");
    f.Ok("CREATE TABLE deep (n u8) CHUNK 1 x 1 x 1");
    const std::string lowest = "-9223372036854775808", highest = "9223372036854775807";
    for (const auto& edge : {lowest, highest}) {
        for (std::size_t axis = 0U; axis < 3U; ++axis) {
            std::array<std::string, 3> center{"0", "0", "0"};
            center[axis] = edge;
            const auto point = center[0] + " " + center[1] + " " + center[2];
            f.Ok("SET BLOCK " + point + " IN deep n = 1");
            ExpectError(f.Run("COPY AREA AROUND " + point + " RADIUS 1 FROM deep INTO deep AT 0 0 0"), "OUT_OF_RANGE", "64-bit");
            ExpectError(f.Run("MOVE AREA AROUND " + point + " RADIUS 1 IN deep AT 0 0 0"), "OUT_OF_RANGE", "64-bit");
            ExpectCounts(f.Run("COPY AREA AROUND " + point + " RADIUS 0 FROM deep INTO deep AT 5 5 5"), axis == 0U && edge == lowest, axis == 0U && edge == lowest);
            if (axis == 2U) continue;
            const auto flat = center[0] + " " + center[1];
            f.Ok("SET BLOCK " + flat + " IN flat n = 1");
            ExpectError(f.Run("COPY AREA AROUND " + flat + " RADIUS 1 FROM flat INTO flat AT 0 0"), "OUT_OF_RANGE", "64-bit");
        }
    }
    // The last ball that fits: its lowest corner is the lowest chunk.
    ExpectCounts(f.Run("COPY AREA AROUND -9223372036854775807 0 RADIUS 1 FROM flat INTO flat AT 10 10"), 1U, 1U);
    Expect(f.Run("GET BLOCK 10 11 FROM flat"), Row(1U));
}

// Outside a transaction a copy never conflicts: writers wait for it, and all
// its values are of one moment.
void CopiesSeeOneMomentUnderWriters() {
    Fixture f;
    f.Ok("CREATE TABLE plan (n u32) CHUNK 2 x 2");
    f.Ok("CREATE TABLE world (n u32) CHUNK 3 x 3");
    f.Ok("SET BLOCKS 0 0 TO 7 1 IN plan n = 0 WHERE NOT EXISTS");
    std::atomic<bool> stop{false};
    std::thread writer([&] {
        while (!stop.load()) {
            const auto reply = f.RunOther("SET AREA 0 0 TO 3 0 IN plan n = n + 1");
            assert(reply.starts_with('%'));
        }
    });
    SessionState third;
    assert(f.engine->Execute(third, "HELLO 3\r\n").starts_with('%'));
    std::thread back([&] {
        // The other order of the same two tables.
        while (!stop.load())
            assert(f.engine->Execute(third, "COPY BLOCKS 1 1 TO 8 2 FROM world INTO plan AT 20 0\r\n").starts_with('%'));
    });
    for (int i = 0; i < 40; ++i) {
        f.Ok("COPY BLOCKS 0 0 TO 7 1 FROM plan INTO world AT 1 1");
        const auto extremes = f.Run("AGGREGATE BLOCKS 1 1 TO 8 2 FROM world MIN(n), MAX(n), COUNT(*)");
        const auto lowest = extremes.find("min(n)\r\n:");
        const auto highest = extremes.find("max(n)\r\n:");
        assert(lowest != std::string::npos && highest != std::string::npos);
        const auto number = [&](std::size_t at) { return extremes.substr(at + 9U, extremes.find("\r\n", at + 9U) - at - 9U); };
        assert(number(lowest) == number(highest));
        assert(extremes.ends_with("count(*)\r\n:16\r\n"));
    }
    stop.store(true);
    writer.join();
    back.join();
}

void CopiesSurviveARestart() {
    Fixture f;
    f.Ok("CREATE TABLE plan (n u8, w text(8) NULL) CHUNK 2 x 2");
    f.Ok("CREATE TABLE world (n u8, w text(8) NULL) CHUNK 5 x 5");
    f.Ok("SET BLOCKS -3 -3 TO 3 3 IN plan n = pos_x + 10, w = 'wall' WHERE NOT EXISTS AND pos_x <> pos_y");
    f.Ok("COPY BLOCKS -3 -3 TO 3 3 FROM plan INTO world AT -4 2");
    f.Ok("MOVE BLOCKS -1 -1 TO 3 3 IN plan AT -2 -3");
    const auto plan = ReadWorld(f, "plan", 12, 0);
    const auto world = ReadWorld(f, "world", 12, 0);
    assert(world.size() == 42U && !plan.empty());
    f.Open();
    ExpectWorld(f, "plan", plan, 12, 0, "a restart");
    ExpectWorld(f, "world", world, 12, 0, "a restart");
}

void FeedsShowOneChange() {
    test::ScopedTempDir directory("chunkdb-area-copy-feed");
    auto catalog = std::make_shared<TableCatalog>(feed_test::Config(directory.path()));
    CommandEngine engine({.require_auth = false}, catalog);
    SessionState session;
    const auto run = [&](std::string_view line, const Parameters& parameters = {}) {
        const auto reply = engine.Execute(session, std::string(line) + "\r\n", parameters);
        assert(!reply.starts_with('-'));
        return reply;
    };
    run("HELLO 3");
    run("CREATE TABLE plan (n u8) CHUNK 2 x 2");
    run("CREATE TABLE world (n u8) CHUNK 2 x 2");
    run("SET BLOCKS 0 0 TO 1 0 IN plan n = pos_x + 1 WHERE NOT EXISTS");
    auto plan = catalog->Require("plan")->SubscribeFeed();
    auto world = catalog->Require("world")->SubscribeFeed();
    run("COPY AREA 0 0 TO 0 0 FROM plan INTO world AT 3 0 TAG $1", {"tower"});
    const auto copied = feed_test::Next(*world);
    assert(copied->blocks.size() == 2U && copied->tag && *copied->tag == "tower" && !copied->txn);
    for (const auto& block : copied->blocks)
        assert(!block.before && std::get<std::uint64_t>(block.after->front()) == static_cast<std::uint64_t>(*block.x - 2));
    // The source has no change of the copy, so this one is its first.
    run("MOVE AREA 0 0 TO 0 0 IN plan AT 1 0");
    const auto moved = feed_test::Next(*plan);
    assert(moved->blocks.size() == 3U && !moved->tag);
    for (const auto& block : moved->blocks) {
        assert(block.before.has_value() == (*block.x < 2) && block.after.has_value() == (*block.x > 0));
        if (block.after) assert(std::get<std::uint64_t>(block.after->front()) == static_cast<std::uint64_t>(*block.x));
    }
}

void RightsAreCheckedForBothTables() {
    test::ScopedTempDir directory("chunkdb-area-copy-rights");
    CatalogConfig config;
    config.data_dir = directory.path();
    auto catalog = std::make_shared<TableCatalog>(config);
    auto users = test::MakeUsers(directory.path(), "root", "secret");
    users->Create("bot", test::PrepareLoginVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations), false);
    CommandEngine engine(EngineConfig{.require_auth = true, .users = users}, catalog);
    SessionState root;
    SessionState bot;
    assert(test::LoginOnEngine(engine, root, "root", "secret").starts_with('%'));
    assert(test::LoginOnEngine(engine, bot, "bot", "secret").starts_with('%'));
    const auto as_root = [&](std::string_view line) {
        const auto reply = engine.Execute(root, std::string(line) + "\r\n");
        assert(!reply.starts_with('-'));
    };
    as_root("CREATE TABLE plan (n u8) CHUNK 2 x 2");
    as_root("CREATE TABLE world (n u8) CHUNK 2 x 2");
    as_root("SET BLOCK 0 0 IN plan n = 1");
    const auto copy = [&] { return engine.Execute(bot, "COPY AREA 0 0 TO 0 0 FROM plan INTO world AT 0 0\r\n"); };
    as_root("GRANT WRITE ON world TO bot");
    ExpectError(copy(), "NO_TABLE", "plan");
    as_root("GRANT READ ON plan TO bot");
    ExpectCounts(copy(), 1U, 1U);
    ExpectError(engine.Execute(bot, "MOVE AREA 0 0 TO 0 0 IN plan AT 2 0\r\n"), "PERMISSION_DENIED", "right=WRITE");
    as_root("REVOKE WRITE ON world FROM bot");
    as_root("GRANT READ ON world TO bot");
    ExpectError(copy(), "PERMISSION_DENIED", "right=WRITE");
}

}  // namespace

int main() {
    RepliesAndReturning();
    OverlapsTakeTheOldValues();
    RandomCopiesMatchAMap();
    ColumnsPairByName();
    RefusalsChangeNothing();
    TransactionsCopyTheirOwnView();
    ABlockCreatedAgainIsStamped();
    ATableSwapDuringTheStartConflicts();
    ABallPastTheCoordinatesIsRefused();
    CopiesSeeOneMomentUnderWriters();
    CopiesSurviveARestart();
    FeedsShowOneChange();
    RightsAreCheckedForBothTables();
    return 0;
}
